use chrono::{DateTime, Duration, Utc};
use fs2::FileExt;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs::File;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::time::Instant;
use thiserror::Error;
use uuid::Uuid;

pub const WORKER_LOCK_FILE: &str = "worker.lock";

/// How long a connection waits for another process's write lock by default.
const DEFAULT_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
/// Lock wait for withdrawing a queue entry; a leftover entry is harmless.
const WITHDRAW_LOCK_WAIT: std::time::Duration = std::time::Duration::from_millis(250);
/// Poll interval while a deadline-bound claim waits for this process's connection.
const CONN_LOCK_POLL: std::time::Duration = std::time::Duration::from_millis(2);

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
    /// Wall-clock deadline stored with the queue entry for other processes.
    deadline: i64,
    /// The same deadline on this process's monotonic clock.
    give_up: Instant,
}

impl PeerWait<'_> {
    /// Instant after which a queued claim is never admitted.
    pub(crate) fn give_up(&self) -> Instant {
        self.give_up
    }
}

/// Why a peer cannot take work right now because of its health state.
///
/// This carries only the typed health state. The stored `last_error` can hold
/// another job's adapter output, so it is never copied into a different job's
/// result or logs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CooldownInfo {
    /// End of the cooldown, or `None` for an unhealthy peer without an expiry.
    pub(crate) until: Option<DateTime<Utc>>,
    pub(crate) health: PeerHealth,
}

/// Slot usage seen by a claim that found no free slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BusyInfo {
    pub(crate) slots_in_use: u32,
    pub(crate) capacity: u32,
    /// Live queue entries for the peer, including the caller's own entry.
    pub(crate) queued: u32,
    /// Live queue entries ahead of the caller.
    pub(crate) rank: u32,
}

pub(crate) enum Admission<'a> {
    Granted(PeerLease<'a>),
    Busy(BusyInfo),
    Cooldown(CooldownInfo),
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
            // Any other outcome ends a run of consecutive agent timeouts.
            tx.execute(
                "DELETE FROM peer_timeouts WHERE peer_name = ?1",
                [self.peer],
            )?;
            Self::merge_health(&tx, self.peer, health, until.as_deref(), error, now)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Release the lease after an agent-mode timeout.
    ///
    /// One slow run says nothing about the peer, so it does not start a
    /// cooldown. After `strikes` consecutive agent timeouts on the peer
    /// (across jobs, with no other outcome in between) the peer is rate
    /// limited for `cooldown_secs` and the count starts again. Returns whether
    /// this call started the cooldown.
    ///
    /// Each strike records the peer's `peer_health.updated_at`. Every other
    /// outcome or reset writes that column, including those of binaries that
    /// predate the strike table and cannot clear it, so a changed value means
    /// the run of timeouts was interrupted and the count starts again.
    pub(crate) fn finish_agent_timeout(
        &self,
        strikes: u32,
        cooldown_secs: u64,
        error: Option<&str>,
    ) -> Result<bool, DbError> {
        let mut conn = self.board.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = Utc::now();
        let released = tx.execute(
            "DELETE FROM peer_leases WHERE peer_name = ?1 AND stamp = ?2 AND expires_at > ?3",
            params![self.peer, self.stamp, now.timestamp_millis()],
        )?;
        let mut cooled = false;
        if released != 0 {
            let stamp: Option<String> = tx
                .query_row(
                    "SELECT updated_at FROM peer_health WHERE peer_name = ?1",
                    [self.peer],
                    |row| row.get(0),
                )
                .optional()?;
            tx.execute(
                "DELETE FROM peer_timeouts WHERE peer_name = ?1 AND health_stamp IS NOT ?2",
                params![self.peer, stamp],
            )?;
            tx.execute(
                "INSERT INTO peer_timeouts (peer_name, strikes, health_stamp) VALUES (?1, 1, ?2)
                 ON CONFLICT(peer_name) DO UPDATE SET strikes = strikes + 1",
                params![self.peer, stamp],
            )?;
            let count: u32 = tx.query_row(
                "SELECT strikes FROM peer_timeouts WHERE peer_name = ?1",
                [self.peer],
                |row| row.get(0),
            )?;
            if count >= strikes.max(1) {
                tx.execute(
                    "DELETE FROM peer_timeouts WHERE peer_name = ?1",
                    [self.peer],
                )?;
                let until = (now + Duration::seconds(cooldown_secs as i64)).to_rfc3339();
                Self::merge_health(
                    &tx,
                    self.peer,
                    PeerHealth::RateLimited,
                    Some(&until),
                    error,
                    now,
                )?;
                cooled = true;
            }
        }
        tx.commit()?;
        Ok(cooled)
    }

    /// Record a finished attempt's health without weakening an active state.
    ///
    /// An inactive state (ready, or an expired cooldown) is replaced. An
    /// active cooldown is kept against a success, and against a failure whose
    /// cooldown ends sooner. An auth failure (`dead`) replaces any non-dead
    /// cooldown, and a non-dead failure never replaces an active `dead` state.
    /// The stored error always belongs to the cooldown that is kept.
    fn merge_health(
        conn: &Connection,
        peer: &str,
        health: PeerHealth,
        until: Option<&str>,
        error: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<(), DbError> {
        conn.execute(
            "UPDATE peer_health SET health = ?2, cooldown_until = ?3, last_error = ?4,
                 updated_at = ?5 WHERE peer_name = ?1
             AND (
                 (cooldown_until IS NULL AND health = 'ready')
                 OR (cooldown_until IS NOT NULL
                     AND julianday(cooldown_until) <= julianday(?5))
                 OR (?3 IS NOT NULL AND (
                     (?2 = 'dead' AND health <> 'dead')
                     OR ((?2 = 'dead') = (health = 'dead')
                         AND cooldown_until IS NOT NULL
                         AND julianday(?3) > julianday(cooldown_until))
                 ))
             )",
            params![peer, health.as_str(), until, error, now.to_rfc3339()],
        )?;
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
        // A failed withdrawal cannot reorder the queue: the entry expires at
        // the job's deadline, admission prunes it once the job's worker is
        // gone, and the job's next queued claim on another peer moves it there
        // with a fresh ticket. So the withdrawal waits only briefly for a lock
        // held by another process instead of delaying a timeout or a cancel.
        if let Ok(conn) = self.board.conn.lock() {
            let _ = conn.busy_timeout(WITHDRAW_LOCK_WAIT);
            if let Err(err) = conn.execute(
                "DELETE FROM peer_queue WHERE job_id = ?1 AND peer_name = ?2",
                params![self.job_id, self.peer],
            ) {
                tracing::warn!(peer = %self.peer, %err, "Could not withdraw queue entry");
            }
            let _ = conn.busy_timeout(DEFAULT_LOCK_WAIT);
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
        conn.busy_timeout(DEFAULT_LOCK_WAIT)?;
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

            CREATE TABLE IF NOT EXISTS peer_timeouts (
                peer_name TEXT PRIMARY KEY,
                strikes INTEGER NOT NULL,
                health_stamp TEXT
            );
            ",
        )?;
        // Development builds created the table without the health stamp.
        let has_stamp: bool = tx.query_row(
            "SELECT count(*) FROM pragma_table_info('peer_timeouts') WHERE name = 'health_stamp'",
            [],
            |row| row.get(0),
        )?;
        if !has_stamp {
            tx.execute("ALTER TABLE peer_timeouts ADD COLUMN health_stamp TEXT", [])?;
        }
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

    /// Prepare a queue entry that expires at `deadline_millis` (Unix epoch).
    pub(crate) fn peer_wait<'a>(
        &'a self,
        peer: &'a str,
        job_id: &'a str,
        deadline_millis: i64,
    ) -> PeerWait<'a> {
        let budget = deadline_millis - Utc::now().timestamp_millis();
        PeerWait {
            board: self,
            peer,
            job_id,
            deadline: deadline_millis,
            give_up: Instant::now()
                + std::time::Duration::from_millis(u64::try_from(budget).unwrap_or(0)),
        }
    }

    /// Claim with a fixed capacity and the default lock wait.
    #[cfg(test)]
    pub(crate) fn claim_peer<'a>(
        &'a self,
        peer: &'a str,
        capacity: u32,
        lease_secs: u64,
        wait: Option<&PeerWait<'_>>,
    ) -> Result<Admission<'a>, DbError> {
        self.claim_peer_within(peer, &|| capacity, lease_secs, wait, DEFAULT_LOCK_WAIT)
    }

    /// Try to take one of `capacity()` slots on `peer`.
    ///
    /// A queued claim (`wait` set) is granted when the occupied slots plus the
    /// live queue entries ahead of it stay below the capacity. A worker that
    /// still uses an older, lower capacity therefore delays only itself, and
    /// workers with the same capacity view are admitted in FIFO order. A
    /// claim without `wait` never takes a slot that queued work could use.
    ///
    /// `capacity` is evaluated while the write lock is held, so a limit
    /// lowered while the claim waited for the lock is honoured. The claim
    /// waits at most `lock_wait` for another process's write lock and then
    /// fails with `SQLITE_BUSY`.
    ///
    /// A queued claim returns `TimedOut` instead of waiting past its
    /// deadline for this process's connection or another process's write
    /// lock, and it never grants a lease once the deadline has passed, even
    /// if the queue scan or the capacity read used up the time.
    pub(crate) fn claim_peer_within<'a>(
        &'a self,
        peer: &'a str,
        capacity: &dyn Fn() -> u32,
        lease_secs: u64,
        wait: Option<&PeerWait<'_>>,
        lock_wait: std::time::Duration,
    ) -> Result<Admission<'a>, DbError> {
        let give_up = wait.map(PeerWait::give_up);
        let Some(mut conn) = self.lock_conn_until(give_up)? else {
            return Ok(Admission::TimedOut);
        };
        let lock_wait = give_up.map_or(lock_wait, |give_up| {
            lock_wait.min(give_up.saturating_duration_since(Instant::now()))
        });
        conn.busy_timeout(lock_wait)?;
        let result = self.claim_locked(&mut conn, peer, capacity, lease_secs, wait);
        let restored = conn.busy_timeout(DEFAULT_LOCK_WAIT);
        let admission = result?;
        restored?;
        Ok(admission)
    }

    /// Lock this process's connection, or return `None` once `give_up` passes.
    fn lock_conn_until(
        &self,
        give_up: Option<Instant>,
    ) -> Result<Option<MutexGuard<'_, Connection>>, DbError> {
        let Some(give_up) = give_up else {
            return self
                .conn
                .lock()
                .map(Some)
                .map_err(|_| DbError::LockPoisoned);
        };
        loop {
            match self.conn.try_lock() {
                Ok(conn) => return Ok(Some(conn)),
                Err(TryLockError::Poisoned(_)) => return Err(DbError::LockPoisoned),
                Err(TryLockError::WouldBlock) => {
                    let left = give_up.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return Ok(None);
                    }
                    std::thread::sleep(left.min(CONN_LOCK_POLL));
                }
            }
        }
    }

    fn claim_locked<'a>(
        &'a self,
        conn: &mut Connection,
        peer: &'a str,
        capacity: &dyn Fn() -> u32,
        lease_secs: u64,
        wait: Option<&PeerWait<'_>>,
    ) -> Result<Admission<'a>, DbError> {
        let expired = || wait.is_some_and(|wait| Instant::now() >= wait.give_up);
        let tx = match conn.transaction_with_behavior(TransactionBehavior::Immediate) {
            // The lock wait was cut to the remaining time.
            Err(err)
                if expired()
                    && err.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) =>
            {
                return Ok(Admission::TimedOut);
            }
            tx => tx?,
        };
        let now = Utc::now();
        let millis = now.timestamp_millis();
        if expired() || wait.is_some_and(|wait| wait.deadline <= millis) {
            return Ok(Admission::TimedOut);
        }
        tx.execute(
            "DELETE FROM peer_leases WHERE peer_name = ?1 AND expires_at <= ?2",
            params![peer, millis],
        )?;
        tx.execute(
            "DELETE FROM peer_queue WHERE peer_name = ?1 AND expires_at <= ?2",
            params![peer, millis],
        )?;
        // Join the queue before the cooldown check so that a job waiting out a
        // short cooldown keeps its place. A leftover entry for another peer
        // (a withdrawal that failed during failover) is moved here with a
        // fresh ticket, so it neither keeps its old place nor holds the old
        // peer's capacity. A poll on the same peer keeps its ticket.
        let my_ticket: Option<i64> = match wait {
            Some(wait) => {
                tx.execute(
                    "DELETE FROM peer_queue WHERE job_id = ?1 AND peer_name <> ?2",
                    params![wait.job_id, peer],
                )?;
                tx.execute(
                    "INSERT INTO peer_queue (job_id, peer_name, expires_at) VALUES (?1, ?2, ?3)
                     ON CONFLICT(job_id) DO NOTHING",
                    params![wait.job_id, peer, wait.deadline],
                )?;
                tx.query_row(
                    "SELECT ticket FROM peer_queue WHERE job_id = ?1 AND peer_name = ?2",
                    params![wait.job_id, peer],
                    |row| row.get(0),
                )
                .optional()?
            }
            None => None,
        };
        if let Some(info) = Self::on_cooldown(&tx, peer, now)? {
            tx.commit()?;
            return Ok(Admission::Cooldown(info));
        }
        let ahead: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT job_id FROM peer_queue
                 WHERE peer_name = ?1 AND (?2 IS NULL OR ticket < ?2) ORDER BY ticket",
            )?;
            let rows = stmt.query_map(params![peer, my_ticket], |row| row.get(0))?;
            rows.collect::<Result<_, _>>()?
        };
        let mut rank = 0u32;
        for id in &ahead {
            if self.worker_is_gone(id) {
                tx.execute("DELETE FROM peer_queue WHERE job_id = ?1", [id])?;
            } else {
                rank += 1;
            }
        }
        let slots_in_use = Self::slots_in_use(&tx, peer, millis)?;
        let capacity = capacity();
        if expired() {
            // Dropping the transaction rolls back this claim's queue changes;
            // the caller withdraws its entry.
            return Ok(Admission::TimedOut);
        }
        if slots_in_use.saturating_add(rank) >= capacity {
            let queued = tx.query_row(
                "SELECT count(*) FROM peer_queue WHERE peer_name = ?1",
                [peer],
                |row| row.get(0),
            )?;
            tx.commit()?;
            return Ok(Admission::Busy(BusyInfo {
                slots_in_use,
                capacity,
                queued,
                rank,
            }));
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

    /// Whether a non-queued claim at `capacity` would get a slot now. Expired
    /// leases and queue entries do not count.
    pub fn is_peer_available(&self, peer_name: &str, capacity: u32) -> Result<bool, DbError> {
        let conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let now = Utc::now();
        let millis = now.timestamp_millis();
        let queued: u32 = conn.query_row(
            "SELECT count(*) FROM peer_queue WHERE peer_name = ?1 AND expires_at > ?2",
            params![peer_name, millis],
            |r| r.get(0),
        )?;
        Ok(Self::on_cooldown(&conn, peer_name, now)?.is_none()
            && Self::slots_in_use(&conn, peer_name, millis)?.saturating_add(queued) < capacity)
    }

    fn on_cooldown(
        conn: &Connection,
        peer_name: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<CooldownInfo>, DbError> {
        let row: Option<(String, Option<String>)> = conn
            .query_row(
                "SELECT health, cooldown_until FROM peer_health WHERE peer_name = ?1",
                params![peer_name],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;

        let Some((health, cooldown)) = row else {
            return Ok(None);
        };
        let health = PeerHealth::from_db(&health);
        let until = match cooldown {
            Some(cd_str) => {
                let cd_time = DateTime::parse_from_rfc3339(&cd_str)
                    .map_err(|_| DbError::TimestampParse(cd_str.clone()))?
                    .with_timezone(&Utc);
                if cd_time <= now {
                    return Ok(None);
                }
                Some(cd_time)
            }
            None if health == PeerHealth::Ready => return Ok(None),
            None => None,
        };
        Ok(Some(CooldownInfo { until, health }))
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

    /// Mark peers ready and clear their timeout strikes, both or neither.
    /// Returns the number of peer health rows updated.
    pub fn reset_peer_health(&self, peer_name: Option<&str>) -> Result<usize, DbError> {
        let mut conn = self.conn.lock().map_err(|_| DbError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = Utc::now().to_rfc3339();
        match peer_name {
            Some(name) => tx.execute("DELETE FROM peer_timeouts WHERE peer_name = ?1", [name])?,
            None => tx.execute("DELETE FROM peer_timeouts", [])?,
        };
        let affected = match peer_name {
            Some(name) => tx.execute(
                "UPDATE peer_health
                 SET health = 'ready', cooldown_until = NULL, last_error = NULL, updated_at = ?2
                 WHERE peer_name = ?1",
                params![name, now],
            )?,
            None => tx.execute(
                "UPDATE peer_health
                 SET health = 'ready', cooldown_until = NULL, last_error = NULL, updated_at = ?1",
                params![now],
            )?,
        };
        tx.commit()?;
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
        assert!(matches!(claim(), Admission::Busy(_)));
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
        assert!(matches!(claim(), Admission::Busy(_)));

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
        assert!(matches!(claim(), Admission::Cooldown(_)));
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
            Admission::Busy(_)
        ));
        assert!(matches!(
            board.claim_peer("expired", 1, 60, None).unwrap(),
            Admission::Granted(_)
        ));
        assert!(matches!(
            board.claim_peer("auth", 1, 60, None).unwrap(),
            Admission::Cooldown(CooldownInfo { until: Some(_), .. })
        ));
    }

    fn far_deadline() -> i64 {
        Utc::now().timestamp_millis() + 60_000
    }

    #[test]
    fn stale_capacity_head_does_not_block_later_waiter() {
        let board = Blackboard::open_in_memory().unwrap();
        let Admission::Granted(_running) = board.claim_peer("peer", 1, 60, None).unwrap() else {
            panic!("expected lease")
        };
        let wait_a = board.peer_wait("peer", "job-a", far_deadline());
        let wait_b = board.peer_wait("peer", "job-b", far_deadline());
        // Job A still sees the old capacity of 1 and stays queued.
        assert!(matches!(
            board.claim_peer("peer", 1, 60, Some(&wait_a)).unwrap(),
            Admission::Busy(_)
        ));
        // Job B sees the raised capacity and takes a free slot behind A.
        let Admission::Granted(_admitted) = board.claim_peer("peer", 3, 60, Some(&wait_b)).unwrap()
        else {
            panic!("expected job B to be admitted")
        };
        let state = board.list_peer_states().unwrap().remove(0);
        assert_eq!((state.slots_in_use, state.queue_length), (2, 1));
    }

    #[test]
    fn non_queued_claim_respects_queue_but_uses_spare_slots() {
        let board = Blackboard::open_in_memory().unwrap();
        let Admission::Granted(_running) = board.claim_peer("peer", 1, 60, None).unwrap() else {
            panic!("expected lease")
        };
        let wait = board.peer_wait("peer", "job-a", far_deadline());
        assert!(matches!(
            board.claim_peer("peer", 1, 60, Some(&wait)).unwrap(),
            Admission::Busy(_)
        ));
        // One lease plus one queued job leave one spare slot at capacity 3.
        assert!(matches!(
            board.claim_peer("peer", 3, 60, None).unwrap(),
            Admission::Granted(_)
        ));
    }

    #[test]
    fn non_queued_claim_does_not_jump_the_queue() {
        let board = Blackboard::open_in_memory().unwrap();
        let Admission::Granted(_running) = board.claim_peer("peer", 1, 60, None).unwrap() else {
            panic!("expected lease")
        };
        let wait = board.peer_wait("peer", "job-a", far_deadline());
        assert!(matches!(
            board.claim_peer("peer", 1, 60, Some(&wait)).unwrap(),
            Admission::Busy(_)
        ));
        assert!(matches!(
            board.claim_peer("peer", 2, 60, None).unwrap(),
            Admission::Busy(_)
        ));
    }

    #[test]
    fn queued_claim_keeps_its_place_through_a_cooldown() {
        let board = Blackboard::open_in_memory().unwrap();
        board
            .set_peer_health("peer", PeerHealth::RateLimited, Some(30), Some("quota"))
            .unwrap();
        let wait = board.peer_wait("peer", "job-a", far_deadline());
        let Admission::Cooldown(info) = board.claim_peer("peer", 1, 60, Some(&wait)).unwrap()
        else {
            panic!("expected cooldown")
        };
        assert!(info.until.is_some_and(|until| until > Utc::now()));
        assert_eq!(info.health, PeerHealth::RateLimited);
        assert_eq!(board.list_peer_states().unwrap()[0].queue_length, 1);
        drop(wait);
        assert_eq!(board.list_peer_states().unwrap()[0].queue_length, 0);
    }

    #[test]
    fn dead_peer_without_expiry_reports_no_until() {
        let board = Blackboard::open_in_memory().unwrap();
        board
            .set_peer_health("peer", PeerHealth::Dead, None, Some("auth"))
            .unwrap();
        assert!(matches!(
            board.claim_peer("peer", 1, 60, None).unwrap(),
            Admission::Cooldown(CooldownInfo { until: None, .. })
        ));
        assert!(!board.is_peer_available("peer", 1).unwrap());
    }

    #[test]
    fn availability_uses_the_given_capacity() {
        let board = Blackboard::open_in_memory().unwrap();
        let leases: Vec<_> = (0..2)
            .map(|_| match board.claim_peer("peer", 3, 60, None).unwrap() {
                Admission::Granted(lease) => lease,
                _ => panic!("expected lease"),
            })
            .collect();
        assert!(board.is_peer_available("peer", 3).unwrap());
        assert!(!board.is_peer_available("peer", 2).unwrap());
        drop(leases);
        assert!(board.is_peer_available("peer", 1).unwrap());
    }

    #[test]
    fn waiter_ahead_with_gone_worker_is_pruned_anywhere_in_the_queue() {
        let root = tempfile_dir();
        let board = Blackboard::open_in_memory()
            .unwrap()
            .with_worker_locks(root.clone());
        let Admission::Granted(_running) = board.claim_peer("peer", 1, 60, None).unwrap() else {
            panic!("expected lease")
        };
        let live = Uuid::new_v4().to_string();
        let gone = Uuid::new_v4().to_string();
        let me = Uuid::new_v4().to_string();
        let live_dir = root.join(&live);
        std::fs::create_dir_all(&live_dir).unwrap();
        let lock = File::create(live_dir.join(WORKER_LOCK_FILE)).unwrap();
        lock.lock_exclusive().unwrap();
        // The live job is at the head, and the job with no worker is second.
        for (ticket, id) in [(1, &live), (2, &gone)] {
            board
                .conn
                .lock()
                .unwrap()
                .execute(
                    "INSERT INTO peer_queue (ticket, job_id, peer_name, expires_at)
                     VALUES (?1, ?2, 'peer', ?3)",
                    params![ticket, id, far_deadline()],
                )
                .unwrap();
        }
        let wait = board.peer_wait("peer", &me, far_deadline());
        let Admission::Busy(info) = board.claim_peer("peer", 2, 60, Some(&wait)).unwrap() else {
            panic!("expected busy")
        };
        assert_eq!(info.rank, 1);
        assert_eq!(info.queued, 2);
        drop(lock);
        std::fs::remove_dir_all(&root).unwrap();
    }

    fn cooldown_state(board: &Blackboard) -> (PeerHealth, i64, Option<String>) {
        let state = board.list_peer_states().unwrap().remove(0);
        let remaining = (state.cooldown_until.expect("active cooldown") - Utc::now()).num_seconds();
        (state.health, remaining, state.last_error)
    }

    #[test]
    fn shorter_concurrent_cooldown_does_not_replace_a_longer_one() {
        for long_first in [true, false] {
            let board = Blackboard::open_in_memory().unwrap();
            let claim = || match board.claim_peer("peer", 2, 60, None).unwrap() {
                Admission::Granted(lease) => lease,
                _ => panic!("expected lease"),
            };
            let (long, short) = (claim(), claim());
            let finish_long = || {
                long.finish(PeerHealth::RateLimited, Some(300), Some("reset hint"))
                    .unwrap()
            };
            let finish_short = || {
                short
                    .finish(PeerHealth::RateLimited, Some(60), Some("no hint"))
                    .unwrap()
            };
            if long_first {
                finish_long();
                finish_short();
            } else {
                finish_short();
                finish_long();
            }
            let (health, remaining, error) = cooldown_state(&board);
            assert_eq!(health, PeerHealth::RateLimited);
            assert!(
                (295..=300).contains(&remaining),
                "{long_first}: {remaining}"
            );
            assert_eq!(error.as_deref(), Some("reset hint"), "{long_first}");
        }
    }

    #[test]
    fn auth_failure_overrides_a_longer_rate_limit_in_either_order() {
        for dead_first in [true, false] {
            let board = Blackboard::open_in_memory().unwrap();
            let claim = || match board.claim_peer("peer", 2, 60, None).unwrap() {
                Admission::Granted(lease) => lease,
                _ => panic!("expected lease"),
            };
            let (limited, dead) = (claim(), claim());
            let finish_limited = || {
                limited
                    .finish(PeerHealth::RateLimited, Some(600), Some("quota"))
                    .unwrap()
            };
            let finish_dead = || {
                dead.finish(PeerHealth::Dead, Some(60), Some("auth"))
                    .unwrap()
            };
            if dead_first {
                finish_dead();
                finish_limited();
            } else {
                finish_limited();
                finish_dead();
            }
            let (health, remaining, error) = cooldown_state(&board);
            assert_eq!(health, PeerHealth::Dead, "{dead_first}");
            assert!((55..=60).contains(&remaining), "{dead_first}: {remaining}");
            assert_eq!(error.as_deref(), Some("auth"), "{dead_first}");
        }
    }

    #[test]
    fn failover_claim_moves_a_surviving_queue_entry_to_the_new_peer() {
        let board = Blackboard::open_in_memory().unwrap();
        let insert = |ticket: i64, job: &str, peer: &str| {
            board
                .conn
                .lock()
                .unwrap()
                .execute(
                    "INSERT INTO peer_queue (ticket, job_id, peer_name, expires_at)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![ticket, job, peer, far_deadline()],
                )
                .unwrap();
        };
        // The job's entry on the old peer survived a failed withdrawal and has
        // an older ticket than a job already waiting on the backup.
        insert(1, "job-a", "primary");
        insert(2, "job-b", "backup");
        let wait = board.peer_wait("backup", "job-a", far_deadline());
        let Admission::Busy(info) = board.claim_peer("backup", 1, 60, Some(&wait)).unwrap() else {
            panic!("job A must not overtake the older backup waiter")
        };
        assert_eq!((info.rank, info.queued), (1, 2));
        let states = board.list_peer_states().unwrap();
        let queued = |peer: &str| {
            states
                .iter()
                .find(|state| state.peer_name == peer)
                .map_or(0, |state| state.queue_length)
        };
        assert_eq!(queued("primary"), 0);
        // Another poll on the same peer keeps the fresh ticket and its rank.
        let ticket = |board: &Blackboard| -> i64 {
            board
                .conn
                .lock()
                .unwrap()
                .query_row(
                    "SELECT ticket FROM peer_queue WHERE job_id = 'job-a'",
                    [],
                    |row| row.get(0),
                )
                .unwrap()
        };
        let first = ticket(&board);
        assert!(first > 2);
        assert!(matches!(
            board.claim_peer("backup", 1, 60, Some(&wait)).unwrap(),
            Admission::Busy(BusyInfo { rank: 1, .. })
        ));
        assert_eq!(ticket(&board), first);
    }

    /// Hold another connection's write lock on `path` until `release` fires.
    fn hold_write_lock(path: &Path) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let path = path.to_owned();
        let holder = std::thread::spawn(move || {
            let conn = Connection::open(path).unwrap();
            conn.execute_batch("BEGIN IMMEDIATE").unwrap();
            locked_tx.send(()).unwrap();
            let _ = release_rx.recv();
            conn.execute_batch("COMMIT").unwrap();
        });
        locked_rx.recv().unwrap();
        (release_tx, holder)
    }

    #[test]
    fn capacity_is_read_after_the_write_lock_is_acquired() {
        let root = tempfile_dir();
        let path = root.join("state.db");
        let board = Blackboard::open(&path).unwrap();
        let Admission::Granted(_running) = board.claim_peer("peer", 3, 60, None).unwrap() else {
            panic!("expected lease")
        };
        let capacity = std::sync::atomic::AtomicU32::new(3);
        let (release, holder) = hold_write_lock(&path);
        std::thread::scope(|scope| {
            let claim = scope.spawn(|| {
                let read = || capacity.load(std::sync::atomic::Ordering::SeqCst);
                matches!(
                    board
                        .claim_peer_within("peer", &read, 60, None, DEFAULT_LOCK_WAIT)
                        .unwrap(),
                    Admission::Busy(BusyInfo { capacity: 1, .. })
                )
            });
            // The claim is now blocked on the write lock; lower the limit.
            std::thread::sleep(std::time::Duration::from_millis(300));
            capacity.store(1, std::sync::atomic::Ordering::SeqCst);
            release.send(()).unwrap();
            assert!(claim.join().unwrap(), "claim used the stale capacity");
        });
        holder.join().unwrap();
        assert_eq!(board.list_peer_states().unwrap()[0].slots_in_use, 1);
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn claim_lock_wait_is_bounded_by_the_caller() {
        let root = tempfile_dir();
        let path = root.join("state.db");
        let board = Blackboard::open(&path).unwrap();
        let (release, holder) = hold_write_lock(&path);
        let start = std::time::Instant::now();
        let err = match board.claim_peer_within(
            "peer",
            &|| 1,
            60,
            None,
            std::time::Duration::from_millis(200),
        ) {
            Err(err) => err,
            Ok(_) => panic!("claim succeeded under a held write lock"),
        };
        assert!(start.elapsed() < std::time::Duration::from_secs(2));
        assert!(matches!(
            err,
            DbError::Sqlite(ref err) if err.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
        ));
        release.send(()).unwrap();
        holder.join().unwrap();
        // The default lock wait is restored for later statements.
        let wait: i64 = board
            .conn
            .lock()
            .unwrap()
            .pragma_query_value(None, "busy_timeout", |row| row.get(0))
            .unwrap();
        assert_eq!(wait, 5000);
        assert!(matches!(
            board.claim_peer("peer", 1, 60, None).unwrap(),
            Admission::Granted(_)
        ));
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn repeated_agent_timeouts_cool_the_peer_down_for_the_configured_time() {
        let board = Blackboard::open_in_memory().unwrap();
        let claim = || match board.claim_peer("peer", 1, 60, None).unwrap() {
            Admission::Granted(lease) => lease,
            _ => panic!("expected lease"),
        };
        // A success between timeouts resets the count.
        assert!(!claim()
            .finish_agent_timeout(3, 120, Some("timed out"))
            .unwrap());
        assert!(!claim()
            .finish_agent_timeout(3, 120, Some("timed out"))
            .unwrap());
        claim().finish(PeerHealth::Ready, None, None).unwrap();
        for _ in 0..2 {
            assert!(!claim()
                .finish_agent_timeout(3, 120, Some("timed out"))
                .unwrap());
            assert!(board.list_peer_states().unwrap()[0]
                .cooldown_until
                .is_none());
        }
        assert!(claim()
            .finish_agent_timeout(3, 120, Some("timed out"))
            .unwrap());
        let (health, remaining, _) = cooldown_state(&board);
        assert_eq!(health, PeerHealth::RateLimited);
        assert!((115..=120).contains(&remaining), "{remaining}");
        assert!(matches!(
            board.claim_peer("peer", 1, 60, None).unwrap(),
            Admission::Cooldown(CooldownInfo {
                health: PeerHealth::RateLimited,
                ..
            })
        ));
        // The count restarts after a cooldown, and a reset clears it.
        board.reset_peer_health(Some("peer")).unwrap();
        assert!(!claim().finish_agent_timeout(2, 120, None).unwrap());
        board.reset_peer_health(None).unwrap();
        assert!(!claim().finish_agent_timeout(2, 120, None).unwrap());
        assert!(claim().finish_agent_timeout(2, 120, None).unwrap());
    }

    fn strikes(board: &Blackboard) -> Option<u32> {
        board
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT strikes FROM peer_timeouts WHERE peer_name = 'peer'",
                [],
                |row| row.get(0),
            )
            .optional()
            .unwrap()
    }

    #[test]
    fn failed_reset_keeps_the_timeout_strikes() {
        let board = Blackboard::open_in_memory().unwrap();
        for _ in 0..2 {
            let Admission::Granted(lease) = board.claim_peer("peer", 1, 60, None).unwrap() else {
                panic!("expected lease")
            };
            assert!(!lease.finish_agent_timeout(3, 120, None).unwrap());
        }
        assert_eq!(strikes(&board), Some(2));
        board
            .conn
            .lock()
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER fail_health BEFORE UPDATE ON peer_health
                 BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
            )
            .unwrap();
        assert!(board.reset_peer_health(Some("peer")).is_err());
        assert!(board.reset_peer_health(None).is_err());
        assert_eq!(
            strikes(&board),
            Some(2),
            "strike deletion was not rolled back"
        );
        board
            .conn
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER fail_health")
            .unwrap();
        assert_eq!(board.reset_peer_health(Some("peer")).unwrap(), 1);
        assert_eq!(board.reset_peer_health(Some("missing")).unwrap(), 0);
        assert_eq!(strikes(&board), None);
    }

    #[test]
    fn strikes_before_an_older_binarys_health_update_are_discarded() {
        let board = Blackboard::open_in_memory().unwrap();
        let timeout = || match board.claim_peer("peer", 1, 60, None).unwrap() {
            Admission::Granted(lease) => lease.finish_agent_timeout(3, 120, None).unwrap(),
            _ => panic!("expected lease"),
        };
        // The statements an older binary runs for a success and for a reset;
        // neither knows about peer_timeouts.
        let old_binary = [
            "UPDATE peer_health SET health = 'ready', cooldown_until = NULL,
                 last_error = NULL, updated_at = ?1 WHERE peer_name = 'peer'
             AND (health = 'ready' OR julianday(cooldown_until) <= julianday(?1))",
            "UPDATE peer_health SET health = 'ready', cooldown_until = NULL,
                 last_error = NULL, updated_at = ?1 WHERE peer_name = 'peer'",
        ];
        for statement in old_binary {
            assert!(!timeout());
            assert!(!timeout());
            std::thread::sleep(std::time::Duration::from_millis(2));
            board
                .conn
                .lock()
                .unwrap()
                .execute(statement, [Utc::now().to_rfc3339()])
                .unwrap();
            assert!(!timeout(), "a stale strike started the cooldown");
            assert_eq!(strikes(&board), Some(1));
            board.reset_peer_health(None).unwrap();
        }
        // Without an intervening update the third timeout still counts.
        assert!(!timeout());
        assert!(!timeout());
        assert!(timeout());
    }

    #[test]
    fn timeout_strikes_table_gains_the_health_stamp_on_open() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE peer_timeouts (peer_name TEXT PRIMARY KEY, strikes INTEGER NOT NULL);
             INSERT INTO peer_timeouts VALUES ('peer', 2);",
        )
        .unwrap();
        let board = Blackboard {
            conn: Arc::new(Mutex::new(conn)),
            job_root: None,
        };
        board.init_schema().unwrap();
        board.init_schema().unwrap();
        // The unstamped strikes predate any health stamp and are discarded.
        let Admission::Granted(lease) = board.claim_peer("peer", 1, 60, None).unwrap() else {
            panic!("expected lease")
        };
        assert!(!lease.finish_agent_timeout(3, 120, None).unwrap());
        assert_eq!(strikes(&board), Some(1));
    }

    #[test]
    fn queued_claim_gives_up_while_this_process_holds_the_connection() {
        let board = Blackboard::open_in_memory().unwrap();
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let holder = scope.spawn(|| {
                let _conn = board.conn.lock().unwrap();
                locked_tx.send(()).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(1500));
            });
            locked_rx.recv().unwrap();
            let start = Instant::now();
            let wait = board.peer_wait("peer", "job-a", Utc::now().timestamp_millis() + 200);
            let admission = board
                .claim_peer_within("peer", &|| 1, 60, Some(&wait), DEFAULT_LOCK_WAIT)
                .unwrap();
            let elapsed = start.elapsed();
            assert!(matches!(admission, Admission::TimedOut));
            assert!(
                elapsed < std::time::Duration::from_millis(1000),
                "{elapsed:?}"
            );
            holder.join().unwrap();
        });
    }

    #[test]
    fn slow_capacity_read_past_the_deadline_grants_no_lease() {
        let board = Blackboard::open_in_memory().unwrap();
        let wait = board.peer_wait("peer", "job-a", Utc::now().timestamp_millis() + 50);
        let stalled = || {
            std::thread::sleep(std::time::Duration::from_millis(150));
            4
        };
        let admission = board
            .claim_peer_within("peer", &stalled, 60, Some(&wait), DEFAULT_LOCK_WAIT)
            .unwrap();
        assert!(matches!(admission, Admission::TimedOut));
        drop(admission);
        let state = board.list_peer_states().unwrap();
        assert!(state.iter().all(|state| state.slots_in_use == 0));
        // The same claim with time to spare is granted.
        let later = board.peer_wait("peer", "job-a", far_deadline());
        assert!(matches!(
            board
                .claim_peer_within("peer", &stalled, 60, Some(&later), DEFAULT_LOCK_WAIT)
                .unwrap(),
            Admission::Granted(_)
        ));
    }

    fn tempfile_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("octo-core-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }
}
