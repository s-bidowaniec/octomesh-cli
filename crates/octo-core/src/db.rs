use chrono::{DateTime, Duration, Utc};
use fs2::FileExt;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs::File;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use thiserror::Error;
use uuid::Uuid;

pub const WORKER_LOCK_FILE: &str = "worker.lock";

#[derive(Debug, Error)]
pub enum DbError {
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("Database lock poisoned")]
    LockPoisoned,
    #[error("Invalid timestamp stored in database: {0}")]
    TimestampParse(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerHealth {
    Ready,
    Busy,
    RateLimited,
    Dead,
}

impl PeerHealth {
    pub fn as_str(&self) -> &'static str {
        match self {
            PeerHealth::Ready => "ready",
            PeerHealth::Busy => "busy",
            PeerHealth::RateLimited => "rate_limited",
            PeerHealth::Dead => "dead",
        }
    }

    pub fn from_db(s: &str) -> Self {
        match s {
            "busy" => PeerHealth::Busy,
            "rate_limited" => PeerHealth::RateLimited,
            "dead" => PeerHealth::Dead,
            _ => PeerHealth::Ready,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerStateRow {
    pub peer_name: String,
    pub health: PeerHealth,
    pub cooldown_until: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub updated_at: DateTime<Utc>,
    pub slots_in_use: u32,
    pub queue_length: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskHistoryRow {
    pub id: String,
    pub caller: String,
    pub target: String,
    pub resolved_peer: String,
    pub depth: u32,
    pub status: String,
    pub prompt_preview: String,
    pub error_message: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandoffRecord {
    pub id: i64,
    pub author: String,
    pub task_title: String,
    pub summary: String,
    pub next_steps: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageRow {
    pub id: i64,
    pub sender: String,
    pub recipient: String,
    pub body: String,
    pub ref_task: Option<String>,
    pub created_at: DateTime<Utc>,
    pub read_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub struct InboxPage {
    pub messages: Vec<MessageRow>,
    pub unread: i64,
    pub marked_read: usize,
}

#[derive(Clone)]
pub struct Blackboard {
    conn: Arc<Mutex<Connection>>,
    job_root: Option<PathBuf>,
}

pub(crate) struct PeerLease<'a> {
    board: &'a Blackboard,
    peer: &'a str,
    stamp: String,
}

pub(crate) struct PeerWait<'a> {
    board: &'a Blackboard,
    peer: &'a str,
    job_id: &'a str,
    deadline: i64,
}

pub(crate) enum Admission<'a> {
    Granted(PeerLease<'a>),
    Busy,
    Cooldown,
    TimedOut,
}

impl PeerLease<'_> {
    pub(crate) fn renew(&self, lease_secs: u64) -> Result<bool, DbError> {
        let conn = self.board.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let now = Utc::now().timestamp_millis();
        Ok(conn.execute(
            "UPDATE peer_leases SET expires_at = ?3
             WHERE peer_name = ?1 AND stamp = ?2 AND expires_at > ?4",
            params![self.peer, self.stamp, now + lease_secs as i64 * 1000, now],
        )? != 0)
    }

    pub(crate) fn finish(
        &self,
        health: PeerHealth,
        cooldown_secs: Option<u64>,
        error: Option<&str>,
    ) -> Result<(), DbError> {
        let mut conn = self.board.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = Utc::now();
        let until = cooldown_secs.map(|secs| (now + Duration::seconds(secs as i64)).to_rfc3339());
        let released = tx.execute(
            "DELETE FROM peer_leases WHERE peer_name = ?1 AND stamp = ?2 AND expires_at > ?3",
            params![self.peer, self.stamp, now.timestamp_millis()],
        )?;
        if released != 0 {
            // A successful sibling must preserve an active cooldown. Concurrent
            // failures can extend it, and an auth failure takes precedence.
            tx.execute(
                "UPDATE peer_health SET health = ?2, cooldown_until = ?3, last_error = ?4,
                     updated_at = ?5 WHERE peer_name = ?1
                 AND (health = 'ready' OR julianday(cooldown_until) <= julianday(?5)
                      OR (?3 IS NOT NULL AND (health <> 'dead' OR ?2 = 'dead')))",
                params![self.peer, health.as_str(), until, error, now.to_rfc3339()],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}

impl Drop for PeerLease<'_> {
    fn drop(&mut self) {
        if let Ok(conn) = self.board.conn.lock() {
            let _ = conn.execute(
                "DELETE FROM peer_leases WHERE peer_name = ?1 AND stamp = ?2",
                params![self.peer, self.stamp],
            );
        }
    }
}

impl Drop for PeerWait<'_> {
    fn drop(&mut self) {
        if let Ok(conn) = self.board.conn.lock() {
            let _ = conn.execute(
                "DELETE FROM peer_queue WHERE job_id = ?1 AND peer_name = ?2",
                params![self.job_id, self.peer],
            );
        }
    }
}

impl Blackboard {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, DbError> {
        if let Some(parent) = path.as_ref().parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).ok();
            }
        }
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        let board = Self {
            conn: Arc::new(Mutex::new(conn)),
            job_root: None,
        };
        board.init_schema()?;
        Ok(board)
    }

    pub fn open_in_memory() -> Result<Self, DbError> {
        let conn = Connection::open_in_memory()?;
        let board = Self {
            conn: Arc::new(Mutex::new(conn)),
            job_root: None,
        };
        board.init_schema()?;
        Ok(board)
    }

    /// Use the detached job store's worker locks to detect abandoned queue entries.
    pub fn with_worker_locks(mut self, job_root: PathBuf) -> Self {
        self.job_root = Some(job_root);
        self
    }

    fn worker_is_gone(&self, job_id: &str) -> bool {
        let (Some(root), Ok(id)) = (&self.job_root, Uuid::parse_str(job_id)) else {
            return false;
        };
        match File::open(root.join(id.to_string()).join(WORKER_LOCK_FILE)) {
            Ok(lock) => FileExt::try_lock_shared(&lock).is_ok(),
            Err(err) => err.kind() == ErrorKind::NotFound,
        }
    }

    fn init_schema(&self) -> Result<(), DbError> {
        let mut conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS peer_health (
                peer_name TEXT PRIMARY KEY,
                health TEXT NOT NULL,
                cooldown_until TEXT,
                last_error TEXT,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS task_history (
                attempt_id INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT NOT NULL,
                caller TEXT NOT NULL,
                target TEXT NOT NULL,
                resolved_peer TEXT NOT NULL,
                depth INTEGER NOT NULL,
                status TEXT NOT NULL,
                prompt_preview TEXT NOT NULL,
                error_message TEXT,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS handoffs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                author TEXT NOT NULL,
                task_title TEXT NOT NULL,
                summary TEXT NOT NULL,
                next_steps TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sender TEXT NOT NULL,
                recipient TEXT NOT NULL,
                body TEXT NOT NULL,
                ref_task TEXT,
                created_at TEXT NOT NULL,
                read_at TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_messages_recipient
                ON messages (recipient, read_at);

            CREATE TABLE IF NOT EXISTS broadcast_reads (
                message_id INTEGER NOT NULL,
                peer TEXT NOT NULL,
                read_at TEXT NOT NULL,
                PRIMARY KEY (message_id, peer)
            );
            ",
        )?;
        let schema_version: i64 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if schema_version == 0 {
            // Draft builds stored broadcasts as 'all' and shared one read flag.
            tx.execute(
                "UPDATE messages SET recipient = '*', read_at = NULL WHERE recipient = 'all'",
                [],
            )?;
        }
        if schema_version < 2 {
            tx.execute_batch(
                "CREATE TABLE peer_leases (
                     peer_name TEXT NOT NULL,
                     stamp TEXT NOT NULL,
                     expires_at INTEGER NOT NULL,
                     PRIMARY KEY (peer_name, stamp)
                 );
                 CREATE TABLE peer_queue (
                     ticket INTEGER PRIMARY KEY,
                     job_id TEXT UNIQUE NOT NULL,
                     peer_name TEXT NOT NULL,
                     expires_at INTEGER NOT NULL
                 );
                 CREATE INDEX idx_peer_queue_order ON peer_queue (peer_name, ticket);
                 INSERT INTO peer_leases (peer_name, stamp, expires_at)
                 SELECT peer_name, updated_at,
                        CAST(ROUND((julianday(cooldown_until) - 2440587.5) * 86400000) AS INTEGER)
                 FROM peer_health
                 WHERE health = 'busy' AND julianday(cooldown_until) > julianday('now');
                 UPDATE peer_health SET health = 'ready', cooldown_until = NULL
                 WHERE health = 'busy';",
            )?;
            tx.pragma_update(None, "user_version", 2)?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn ensure_peers(&self, peer_names: &[String]) -> Result<(), DbError> {
        let conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let now = Utc::now().to_rfc3339();
        for name in peer_names {
            conn.execute(
                "INSERT OR IGNORE INTO peer_health (peer_name, health, cooldown_until, last_error, updated_at)
                 VALUES (?1, 'ready', NULL, NULL, ?2)",
                params![name, now],
            )?;
        }
        Ok(())
    }

    pub(crate) fn peer_wait<'a>(
        &'a self,
        peer: &'a str,
        job_id: &'a str,
        queue_timeout_secs: u64,
    ) -> PeerWait<'a> {
        PeerWait {
            board: self,
            peer,
            job_id,
            deadline: Utc::now().timestamp_millis() + queue_timeout_secs as i64 * 1000,
        }
    }

    pub(crate) fn claim_peer<'a>(
        &'a self,
        peer: &'a str,
        capacity: u32,
        lease_secs: u64,
        wait: Option<&PeerWait<'_>>,
    ) -> Result<Admission<'a>, DbError> {
        let mut conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = Utc::now();
        let millis = now.timestamp_millis();
        if wait.is_some_and(|wait| wait.deadline <= millis) {
            return Ok(Admission::TimedOut);
        }
        if Self::on_cooldown(&tx, peer, now)? {
            return Ok(Admission::Cooldown);
        }
        tx.execute(
            "DELETE FROM peer_leases WHERE peer_name = ?1 AND expires_at <= ?2",
            params![peer, millis],
        )?;
        tx.execute(
            "DELETE FROM peer_queue WHERE peer_name = ?1 AND expires_at <= ?2",
            params![peer, millis],
        )?;
        if let Some(wait) = wait {
            tx.execute(
                "INSERT INTO peer_queue (job_id, peer_name, expires_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT(job_id) DO NOTHING",
                params![wait.job_id, peer, wait.deadline],
            )?;
        }
        let waiting_job = wait.map(|wait| wait.job_id);
        let head = loop {
            let head: Option<String> = tx
                .query_row(
                    "SELECT job_id FROM peer_queue WHERE peer_name = ?1 ORDER BY ticket LIMIT 1",
                    [peer],
                    |row| row.get(0),
                )
                .optional()?;
            match head.as_deref() {
                Some(id) if Some(id) != waiting_job && self.worker_is_gone(id) => {
                    tx.execute("DELETE FROM peer_queue WHERE job_id = ?1", [id])?;
                }
                _ => break head,
            }
        };
        if head.as_deref() != waiting_job || Self::slots_in_use(&tx, peer, millis)? >= capacity {
            tx.commit()?;
            return Ok(Admission::Busy);
        }

        let stamp = Uuid::new_v4().to_string();
        tx.execute(
            "INSERT INTO peer_leases (peer_name, stamp, expires_at) VALUES (?1, ?2, ?3)",
            params![peer, stamp, millis + lease_secs as i64 * 1000],
        )?;
        if let Some(wait) = wait {
            tx.execute("DELETE FROM peer_queue WHERE job_id = ?1", [wait.job_id])?;
        }
        tx.execute(
            "INSERT OR IGNORE INTO peer_health (peer_name, health, updated_at)
             VALUES (?1, 'ready', ?2)",
            params![peer, now.to_rfc3339()],
        )?;
        tx.commit()?;
        Ok(Admission::Granted(PeerLease {
            board: self,
            peer,
            stamp,
        }))
    }

    fn slots_in_use(conn: &Connection, peer: &str, now: i64) -> Result<u32, DbError> {
        Ok(conn.query_row(
            "SELECT count(*) FROM peer_leases WHERE peer_name = ?1 AND expires_at > ?2",
            params![peer, now],
            |r| r.get(0),
        )?)
    }

    /// Returns availability at the default capacity, including after lease expiry.
    pub fn is_peer_available(&self, peer_name: &str) -> Result<bool, DbError> {
        let conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let now = Utc::now();
        let queued: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM peer_queue WHERE peer_name = ?1 AND expires_at > ?2)",
            params![peer_name, now.timestamp_millis()],
            |r| r.get(0),
        )?;
        Ok(!queued
            && !Self::on_cooldown(&conn, peer_name, now)?
            && Self::slots_in_use(&conn, peer_name, now.timestamp_millis())?
                < crate::config::default_max_concurrent(peer_name))
    }

    fn on_cooldown(
        conn: &Connection,
        peer_name: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, DbError> {
        let row: Option<(String, Option<String>)> = conn
            .query_row(
                "SELECT health, cooldown_until FROM peer_health WHERE peer_name = ?1",
                params![peer_name],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;

        match row {
            None => Ok(false),
            Some((health, cooldown)) => match cooldown {
                Some(cd_str) => {
                    let cd_time = DateTime::parse_from_rfc3339(&cd_str)
                        .map_err(|_| DbError::TimestampParse(cd_str.clone()))?
                        .with_timezone(&Utc);
                    Ok(cd_time > now)
                }
                None => Ok(PeerHealth::from_db(&health) != PeerHealth::Ready),
            },
        }
    }

    pub fn set_peer_health(
        &self,
        peer_name: &str,
        health: PeerHealth,
        cooldown_secs: Option<u64>,
        last_error: Option<&str>,
    ) -> Result<(), DbError> {
        let conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let now = Utc::now();
        let cooldown_until =
            cooldown_secs.map(|secs| (now + Duration::seconds(secs as i64)).to_rfc3339());
        conn.execute(
            "INSERT INTO peer_health (peer_name, health, cooldown_until, last_error, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(peer_name) DO UPDATE SET
               health = excluded.health,
               cooldown_until = excluded.cooldown_until,
               last_error = excluded.last_error,
               updated_at = excluded.updated_at",
            params![
                peer_name,
                health.as_str(),
                cooldown_until,
                last_error,
                now.to_rfc3339()
            ],
        )?;
        Ok(())
    }

    pub fn reset_peer_health(&self, peer_name: Option<&str>) -> Result<usize, DbError> {
        let conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let now = Utc::now().to_rfc3339();
        let affected = match peer_name {
            Some(name) => conn.execute(
                "UPDATE peer_health
                 SET health = 'ready', cooldown_until = NULL, last_error = NULL, updated_at = ?2
                 WHERE peer_name = ?1",
                params![name, now],
            )?,
            None => conn.execute(
                "UPDATE peer_health
                 SET health = 'ready', cooldown_until = NULL, last_error = NULL, updated_at = ?1",
                params![now],
            )?,
        };
        Ok(affected)
    }

    pub fn list_peer_states(&self) -> Result<Vec<PeerStateRow>, DbError> {
        let conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let now = Utc::now();
        let mut stmt = conn.prepare(
            "SELECT peer_name, health, cooldown_until, last_error, updated_at,
                    (SELECT count(*) FROM peer_leases l
                     WHERE l.peer_name = h.peer_name AND l.expires_at > ?1),
                    (SELECT count(*) FROM peer_queue q
                     WHERE q.peer_name = h.peer_name AND q.expires_at > ?1)
             FROM peer_health h ORDER BY peer_name ASC",
        )?;
        let rows = stmt.query_map([now.timestamp_millis()], |r| {
            let peer_name: String = r.get(0)?;
            let health_str: String = r.get(1)?;
            let cd_opt: Option<String> = r.get(2)?;
            let last_error: Option<String> = r.get(3)?;
            let updated_str: String = r.get(4)?;
            let slots_in_use: u32 = r.get(5)?;
            let queue_length: u32 = r.get(6)?;
            Ok((
                peer_name,
                health_str,
                cd_opt,
                last_error,
                updated_str,
                slots_in_use,
                queue_length,
            ))
        })?;

        let mut out = Vec::new();
        for item in rows {
            let (
                peer_name,
                health_str,
                cd_opt,
                last_error,
                updated_str,
                slots_in_use,
                queue_length,
            ) = item?;
            let mut health = PeerHealth::from_db(&health_str);
            let mut cooldown_until = None;
            if let Some(cd_str) = cd_opt {
                if let Ok(parsed) = DateTime::parse_from_rfc3339(&cd_str) {
                    let utc_dt = parsed.with_timezone(&Utc);
                    if utc_dt > now {
                        if health != PeerHealth::Busy {
                            cooldown_until = Some(utc_dt);
                        }
                    } else {
                        health = PeerHealth::Ready;
                    }
                }
            }
            let updated_at = DateTime::parse_from_rfc3339(&updated_str)
                .map(|d| d.with_timezone(&Utc))
                .unwrap_or(now);
            if health == PeerHealth::Ready && slots_in_use != 0 {
                health = PeerHealth::Busy;
            }

            out.push(PeerStateRow {
                peer_name,
                health,
                cooldown_until,
                last_error,
                updated_at,
                slots_in_use,
                queue_length,
            });
        }
        Ok(out)
    }

    pub fn record_task(&self, task: &TaskHistoryRow) -> Result<(), DbError> {
        let conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        conn.execute(
            "INSERT INTO task_history
             (id, caller, target, resolved_peer, depth, status, prompt_preview, error_message, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                task.id,
                task.caller,
                task.target,
                task.resolved_peer,
                task.depth,
                task.status,
                task.prompt_preview,
                task.error_message,
                task.created_at.to_rfc3339()
            ],
        )?;
        Ok(())
    }

    pub fn record_handoff(
        &self,
        author: &str,
        task_title: &str,
        summary: &str,
        next_steps: &str,
    ) -> Result<HandoffRecord, DbError> {
        let conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let now = Utc::now();
        conn.execute(
            "INSERT INTO handoffs (author, task_title, summary, next_steps, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![author, task_title, summary, next_steps, now.to_rfc3339()],
        )?;
        let id = conn.last_insert_rowid();
        Ok(HandoffRecord {
            id,
            author: author.to_string(),
            task_title: task_title.to_string(),
            summary: summary.to_string(),
            next_steps: next_steps.to_string(),
            created_at: now,
        })
    }

    pub fn recent_handoffs(&self, limit: usize) -> Result<Vec<HandoffRecord>, DbError> {
        let conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let mut stmt = conn.prepare(
            "SELECT id, author, task_title, summary, next_steps, created_at
             FROM handoffs ORDER BY id DESC LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit as i64], |r| {
            let created_str: String = r.get(5)?;
            let created_at = DateTime::parse_from_rfc3339(&created_str)
                .map(|d| d.with_timezone(&Utc))
                .unwrap_or_else(|_| Utc::now());
            Ok(HandoffRecord {
                id: r.get(0)?,
                author: r.get(1)?,
                task_title: r.get(2)?,
                summary: r.get(3)?,
                next_steps: r.get(4)?,
                created_at,
            })
        })?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    }

    pub fn send_messages(
        &self,
        sender: &str,
        recipients: &[String],
        body: &str,
        ref_task: Option<&str>,
    ) -> Result<Vec<i64>, DbError> {
        let mut conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let tx = conn.transaction()?;
        let now = Utc::now().to_rfc3339();
        let mut ids = Vec::new();
        let mut seen = HashSet::new();
        for recipient in recipients
            .iter()
            .filter(|recipient| seen.insert(*recipient))
        {
            tx.execute(
                "INSERT INTO messages (sender, recipient, body, ref_task, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![sender, recipient, body, ref_task, now],
            )?;
            ids.push(tx.last_insert_rowid());
        }
        tx.commit()?;
        Ok(ids)
    }

    /// Fetch the newest messages and optionally mark only this page as read.
    pub fn read_inbox(
        &self,
        for_peer: &str,
        unread_only: bool,
        limit: usize,
        mark_read: bool,
    ) -> Result<InboxPage, DbError> {
        let mut conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let behavior = if mark_read {
            TransactionBehavior::Immediate
        } else {
            TransactionBehavior::Deferred
        };
        let tx = conn.transaction_with_behavior(behavior)?;
        let mut messages = {
            let mut stmt = tx.prepare(
                "WITH inbox AS (
                    SELECT m.id, m.sender, m.recipient, m.body, m.ref_task, m.created_at,
                           CASE WHEN m.recipient = '*' THEN b.read_at ELSE m.read_at END AS read_at
                    FROM messages m
                    LEFT JOIN broadcast_reads b ON b.message_id = m.id AND b.peer = ?1
                    WHERE m.recipient IN (?1, '*')
                )
                SELECT id, sender, recipient, body, ref_task, created_at, read_at FROM inbox
                WHERE NOT ?2 OR read_at IS NULL ORDER BY id DESC LIMIT ?3",
            )?;
            let rows = stmt.query_map(
                params![
                    for_peer,
                    unread_only,
                    i64::try_from(limit).unwrap_or(i64::MAX)
                ],
                |row| {
                    Ok(MessageRow {
                        id: row.get(0)?,
                        sender: row.get(1)?,
                        recipient: row.get(2)?,
                        body: row.get(3)?,
                        ref_task: row.get(4)?,
                        created_at: row.get(5)?,
                        read_at: row.get(6)?,
                    })
                },
            )?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        let mut marked_read = 0;
        if mark_read {
            let now = Utc::now();
            let timestamp = now.to_rfc3339();
            for message in messages
                .iter_mut()
                .filter(|message| message.read_at.is_none())
            {
                if message.recipient == "*" {
                    tx.execute(
                        "INSERT INTO broadcast_reads (message_id, peer, read_at) VALUES (?1, ?2, ?3)",
                        params![message.id, for_peer, timestamp],
                    )?;
                } else {
                    tx.execute(
                        "UPDATE messages SET read_at = ?2 WHERE id = ?1",
                        params![message.id, timestamp],
                    )?;
                }
                message.read_at = Some(now);
                marked_read += 1;
            }
        }
        let unread = tx.query_row(
            "SELECT COUNT(*) FROM messages m
             WHERE (m.recipient = ?1 AND m.recipient <> '*' AND m.read_at IS NULL)
                OR (m.recipient = '*' AND NOT EXISTS (
                    SELECT 1 FROM broadcast_reads b WHERE b.message_id = m.id AND b.peer = ?1
                ))",
            params![for_peer],
            |row| row.get(0),
        )?;
        tx.commit()?;
        Ok(InboxPage {
            messages,
            unread,
            marked_read,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_busy_lease_can_be_reclaimed() {
        let board = Blackboard::open_in_memory().unwrap();
        let claim = || board.claim_peer("peer", 1, 60, None).unwrap();
        let Admission::Granted(old) = claim() else {
            panic!("expected lease")
        };
        assert!(matches!(claim(), Admission::Busy));
        board
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE peer_leases SET expires_at = 0 WHERE peer_name = 'peer'",
                [],
            )
            .unwrap();

        let Admission::Granted(current) = claim() else {
            panic!("expected reclaimed lease")
        };
        assert!(!old.renew(60).unwrap());
        old.finish(PeerHealth::Dead, Some(60), None).unwrap();
        drop(old);
        assert!(matches!(claim(), Admission::Busy));

        current.finish(PeerHealth::Ready, None, None).unwrap();
        assert!(matches!(claim(), Admission::Granted(_)));
    }

    #[test]
    fn sibling_completion_preserves_auth_cooldown() {
        let board = Blackboard::open_in_memory().unwrap();
        let claim = || board.claim_peer("peer", 2, 60, None).unwrap();
        let Admission::Granted(first) = claim() else {
            panic!("expected lease")
        };
        let Admission::Granted(second) = claim() else {
            panic!("expected sibling lease")
        };
        first
            .finish(PeerHealth::Dead, Some(60), Some("invalid API key"))
            .unwrap();
        second.finish(PeerHealth::Ready, None, None).unwrap();
        assert!(matches!(claim(), Admission::Cooldown));
        let state = board.list_peer_states().unwrap().remove(0);
        assert_eq!(state.health, PeerHealth::Dead);
        assert_eq!(state.slots_in_use, 0);
        assert_eq!(state.last_error.as_deref(), Some("invalid API key"));
    }

    #[test]
    fn migration_preserves_active_legacy_reservations_and_cooldowns() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "PRAGMA user_version = 1;
             CREATE TABLE peer_health (
                 peer_name TEXT PRIMARY KEY, health TEXT NOT NULL, cooldown_until TEXT,
                 last_error TEXT, updated_at TEXT NOT NULL
             );
             INSERT INTO peer_health VALUES
                 ('working', 'busy', datetime('now', '+120 seconds'), NULL, datetime('now')),
                 ('expired', 'busy', datetime('now', '-120 seconds'), NULL, datetime('now')),
                 ('auth', 'dead', '2099-01-01T00:00:00+00:00', 'auth failed', datetime('now'));",
        )
        .unwrap();
        let board = Blackboard {
            conn: Arc::new(Mutex::new(conn)),
            job_root: None,
        };
        board.init_schema().unwrap();
        board.init_schema().unwrap();
        assert!(matches!(
            board.claim_peer("working", 1, 60, None).unwrap(),
            Admission::Busy
        ));
        assert!(matches!(
            board.claim_peer("expired", 1, 60, None).unwrap(),
            Admission::Granted(_)
        ));
        assert!(matches!(
            board.claim_peer("auth", 1, 60, None).unwrap(),
            Admission::Cooldown
        ));
    }
}
