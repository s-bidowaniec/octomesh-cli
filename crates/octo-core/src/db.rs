use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, Mutex};
use thiserror::Error;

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
}

pub(crate) struct PeerLease<'a> {
    board: &'a Blackboard,
    peer: &'a str,
    stamp: String,
}

impl PeerLease<'_> {
    pub(crate) fn finish(
        &self,
        health: PeerHealth,
        cooldown_secs: Option<u64>,
        error: Option<&str>,
    ) -> Result<(), DbError> {
        let conn = self.board.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let now = Utc::now();
        let until = cooldown_secs.map(|secs| (now + Duration::seconds(secs as i64)).to_rfc3339());
        conn.execute(
            "UPDATE peer_health SET health = ?3, cooldown_until = ?4, last_error = ?5,
             updated_at = ?6 WHERE peer_name = ?1 AND updated_at = ?2 AND health = 'busy'",
            params![
                self.peer,
                self.stamp,
                health.as_str(),
                until,
                error,
                now.to_rfc3339()
            ],
        )?;
        Ok(())
    }
}

impl Drop for PeerLease<'_> {
    fn drop(&mut self) {
        let _ = self.finish(PeerHealth::Ready, None, None);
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
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        let board = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        board.init_schema()?;
        Ok(board)
    }

    pub fn open_in_memory() -> Result<Self, DbError> {
        let conn = Connection::open_in_memory()?;
        let board = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        board.init_schema()?;
        Ok(board)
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
            tx.pragma_update(None, "user_version", 1)?;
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

    pub(crate) fn claim_peer<'a>(
        &'a self,
        peer: &'a str,
        lease_secs: u64,
    ) -> Result<Option<PeerLease<'a>>, DbError> {
        // A busy peer uses the same expiry field as a cooldown. This lets
        // another worker claim the peer if the lease holder exits abruptly.
        let now = Utc::now();
        let stamp = now.to_rfc3339();
        let deadline = (now + Duration::seconds(lease_secs as i64)).to_rfc3339();
        let conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let claimed = conn.execute(
            "INSERT INTO peer_health (peer_name, health, cooldown_until, last_error, updated_at)
             VALUES (?1, 'busy', ?3, NULL, ?2)
             ON CONFLICT(peer_name) DO UPDATE SET health = 'busy',
                 cooldown_until = excluded.cooldown_until, last_error = NULL,
                 updated_at = excluded.updated_at
             WHERE peer_health.health = 'ready'
                 OR julianday(peer_health.cooldown_until) <= julianday(excluded.updated_at)",
            params![peer, stamp, deadline],
        )?;
        Ok((claimed != 0).then(|| PeerLease {
            board: self,
            peer,
            stamp,
        }))
    }

    /// Returns true if the peer is available right now, including after a lease expires.
    pub fn is_peer_available(&self, peer_name: &str) -> Result<bool, DbError> {
        let conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let now = Utc::now();
        let row: Option<(String, Option<String>)> = conn
            .query_row(
                "SELECT health, cooldown_until FROM peer_health WHERE peer_name = ?1",
                params![peer_name],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;

        match row {
            None => Ok(true),
            Some((health_str, cooldown_opt)) => {
                let health = PeerHealth::from_db(&health_str);
                if let Some(cd_str) = cooldown_opt {
                    let cd_time = DateTime::parse_from_rfc3339(&cd_str)
                        .map_err(|_| DbError::TimestampParse(cd_str.clone()))?
                        .with_timezone(&Utc);
                    if cd_time > now {
                        return Ok(false);
                    }
                    return Ok(true);
                }
                Ok(matches!(health, PeerHealth::Ready))
            }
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
            "SELECT peer_name, health, cooldown_until, last_error, updated_at
             FROM peer_health ORDER BY peer_name ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            let peer_name: String = r.get(0)?;
            let health_str: String = r.get(1)?;
            let cd_opt: Option<String> = r.get(2)?;
            let last_error: Option<String> = r.get(3)?;
            let updated_str: String = r.get(4)?;
            Ok((peer_name, health_str, cd_opt, last_error, updated_str))
        })?;

        let mut out = Vec::new();
        for item in rows {
            let (peer_name, health_str, cd_opt, last_error, updated_str) = item?;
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

            out.push(PeerStateRow {
                peer_name,
                health,
                cooldown_until,
                last_error,
                updated_at,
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
        let old = board.claim_peer("peer", 60).unwrap().unwrap();
        assert!(board.claim_peer("peer", 60).unwrap().is_none());
        let past = (Utc::now() - Duration::seconds(1)).to_rfc3339();
        board
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE peer_health SET cooldown_until = ?1 WHERE peer_name = 'peer'",
                params![past],
            )
            .unwrap();

        let current = board.claim_peer("peer", 60).unwrap().unwrap();
        old.finish(PeerHealth::Ready, None, None).unwrap();
        drop(old);
        assert!(board.claim_peer("peer", 60).unwrap().is_none());

        current.finish(PeerHealth::Ready, None, None).unwrap();
        assert!(board.claim_peer("peer", 60).unwrap().is_some());
    }
}
