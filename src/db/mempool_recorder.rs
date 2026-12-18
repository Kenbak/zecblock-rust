//! Mempool arrival recorder (`mempool-record --observer <name>`).
//!
//! Records when this observer first received each mempool transaction, for
//! historical confirmation waits (migration 063). It runs as its own process,
//! separate from the block collector (`orphan-collect`), on nodes ZecBlock
//! operates only; partner (`ext-*`) observers never run it.
//!
//! Two tasks share one bounded in-memory queue:
//!
//! * the **reader** owns the Zakura gRPC streams (MempoolChange and
//!   ChainTipChange). It timestamps every message the moment it arrives,
//!   before any RPC or database work, and never waits on PostgreSQL, so a slow
//!   database cannot make Zakura drop it as a slow consumer;
//! * the **writer** drains the queue every [`FLUSH_INTERVAL`] and upserts
//!   receipts and the session heartbeat in one statement.
//!
//! A session covers the time this observer watched the mempool live, from
//! `started_at` (stream open and snapshot reconciled) to
//! `coalesce(ended_at, heartbeat_at)`. The heartbeat only advances to a reader
//! tick once every event received before that tick is durably written, and a
//! session that ends because the stream failed ends at its last received
//! message, because Zakura drops events silently before it closes a lagging
//! stream. A full queue ends the session (`overflow`) instead of dropping
//! events, and the reader waits for the writer to catch up before starting
//! a new session with a fresh snapshot.
//!
//! Transaction ids are lower-case hex of the stream's `tx_hash` bytes as sent.
//! Zakura sends `mined_id().bytes_in_display_order()`, the same order as
//! `getrawmempool` and the display txid (as the block stream sends block
//! hashes in display order).

use super::grpc::proto::{
    indexer_client::IndexerClient, mempool_change_message::ChangeType, Empty, MempoolChangeMessage,
};
use super::rpc::ZebraRpc;
use sqlx::postgres::{PgPool, PgPoolOptions};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{watch, Notify};

/// Receipt operations held in memory and not yet committed (queue plus the
/// writer's pending batch). Reaching it ends the session.
pub const MAX_PENDING_EVENTS: usize = 50_000;
/// Transactions tracked in the in-memory mempool view.
pub const MAX_VIEW: usize = 200_000;
/// The writer flushes at least this often.
pub const FLUSH_INTERVAL: Duration = Duration::from_secs(2);
/// The reader enqueues a coverage tick this often.
pub const TICK_INTERVAL: Duration = Duration::from_secs(1);
/// The view used for `mempool_count` is re-read from the node this often.
const VIEW_RESYNC_INTERVAL: Duration = Duration::from_secs(300);
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(30);
const FLUSH_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_FLUSH_TIMEOUT: Duration = Duration::from_secs(60);
/// Weight (messages plus receipt operations) of the first committed prefix.
const INITIAL_CHUNK: usize = 2_000;
const MAX_CHUNK: usize = 20_000;
/// Total time for shutdown work after the signal, under the units'
/// `TimeoutStopSec=20`.
pub const SHUTDOWN_BUDGET: Duration = Duration::from_secs(12);
/// Deadline for connecting and subscribing both streams.
const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(15);
/// Session starts not yet committed before the reader stops reconnecting,
/// so a long database outage cannot queue a session per reconnect.
pub const MAX_QUEUED_SESSIONS: usize = 4;
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// A session that lasted this long resets the reconnect backoff.
const HEALTHY_SESSION: Duration = Duration::from_secs(60);
/// Receipt rows per statement; larger batches use several in one transaction.
const ROWS_PER_STATEMENT: usize = 5_000;

pub const END_SHUTDOWN: &str = "shutdown";
pub const END_STREAM_ERROR: &str = "stream_error";
pub const END_STREAM_CLOSED: &str = "stream_closed";
pub const END_OVERFLOW: &str = "overflow";

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or_default()
}

/// The name must equal this host's block collector observer name, because
/// waits join mempool receipts to `block_capture_receipts.observer`.
/// Partner observers (`ext-*`) must never record mempool data.
pub fn validate_observer(observer: &str) -> Result<(), String> {
    if observer.is_empty()
        || observer.len() > 80
        || !observer
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_".contains(&c))
    {
        return Err("invalid mempool observer name (expected [A-Za-z0-9_-]{1,80})".into());
    }
    if observer
        .get(..4)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("ext-"))
    {
        return Err(
            "partner observers (ext-*) must not record mempool data; run mempool-record only on ZecBlock-operated nodes"
                .into(),
        );
    }
    Ok(())
}

fn session_id(started_at_ms: i64) -> String {
    let mut random = [0u8; 8];
    let filled = std::fs::File::open("/dev/urandom")
        .and_then(|mut f| std::io::Read::read_exact(&mut f, &mut random))
        .is_ok();
    if !filled {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default();
        random = (nanos as u64 ^ u64::from(std::process::id())).to_le_bytes();
    }
    format!(
        "{started_at_ms}-{}-{}",
        std::process::id(),
        hex::encode(random)
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Stream,
    Snapshot,
}

impl Source {
    pub fn as_str(self) -> &'static str {
        match self {
            Source::Stream => "stream",
            Source::Snapshot => "snapshot",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removal {
    Mined,
    Invalidated,
}

impl Removal {
    pub fn as_str(self) -> &'static str {
        match self {
            Removal::Mined => "mined",
            Removal::Invalidated => "invalidated",
        }
    }
}

/// One receipt of a transaction by this observer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Arrival {
    pub at_ms: i64,
    pub source: Source,
    pub tip_height: Option<i64>,
    pub mempool_count: Option<i32>,
}

/// Whether `new` replaces `old` as the first receipt. A receipt never moves
/// later, a snapshot never replaces a stream receipt, and a stream receipt
/// later than a snapshot keeps the snapshot (the transaction was already in
/// the mempool before the live receipt, so its arrival stays unknown).
/// Mirrored by [`UPSERT_SQL`].
pub fn arrival_wins(old: &Arrival, new: &Arrival) -> bool {
    new.at_ms < old.at_ms && (old.source == Source::Snapshot || new.source == Source::Stream)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Add(Arrival),
    Remove { at_ms: i64, removal: Removal },
}

/// Net effect of one batch's operations on one transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Summary {
    /// Earliest winning receipt in the batch; `None` when it only removed.
    pub arrival: Option<Arrival>,
    /// Removal state after the batch. A receipt after a removal clears it.
    pub removed: Option<(i64, Removal)>,
}

impl Summary {
    pub fn new(op: &Op) -> Self {
        match op {
            Op::Add(arrival) => Self {
                arrival: Some(arrival.clone()),
                removed: None,
            },
            Op::Remove { at_ms, removal } => Self {
                arrival: None,
                removed: Some((*at_ms, *removal)),
            },
        }
    }

    pub fn apply(&mut self, op: &Op) {
        match op {
            Op::Add(arrival) => {
                self.removed = None;
                match &self.arrival {
                    Some(old) if !arrival_wins(old, arrival) => {}
                    _ => self.arrival = Some(arrival.clone()),
                }
            }
            Op::Remove { at_ms, removal } => self.removed = Some((*at_ms, *removal)),
        }
    }
}

/// Messages from the reader to the writer, in receipt order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Msg {
    /// A session with its reconciled snapshot and buffered stream receipts.
    /// One message, so the session is never committed without them.
    Start {
        session_id: String,
        started_at_ms: i64,
        snapshot_count: i32,
        ops: Vec<(String, Op)>,
    },
    Op {
        txid: String,
        op: Op,
    },
    /// Every message received before `at_ms` precedes this tick.
    Tick {
        at_ms: i64,
    },
    End {
        at_ms: i64,
        reason: &'static str,
    },
}

impl Msg {
    /// Receipt operations carried, counted against the queue bound.
    pub fn ops(&self) -> usize {
        match self {
            Msg::Start { ops, .. } => ops.len(),
            Msg::Op { .. } => 1,
            Msg::Tick { .. } | Msg::End { .. } => 0,
        }
    }

    /// Size used to bound one committed prefix.
    fn weight(&self) -> usize {
        1 + self.ops()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct QueueFull;

/// Bounded hand-off between reader and writer. The lock is never held across
/// an await, so the reader never waits on database work.
pub struct Queue {
    inner: Mutex<QueueInner>,
    capacity: usize,
    drained: Notify,
}

#[derive(Default)]
struct QueueInner {
    msgs: VecDeque<Msg>,
    /// Ops enqueued and not yet committed (including the writer's batch).
    uncommitted: usize,
    /// Session starts enqueued and not yet committed.
    sessions: usize,
}

impl Queue {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new(QueueInner::default()),
            capacity,
            drained: Notify::new(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, QueueInner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Enqueue one live receipt operation.
    pub fn push_op(&self, txid: String, op: Op) -> Result<(), QueueFull> {
        let mut inner = self.lock();
        if inner.uncommitted >= self.capacity {
            return Err(QueueFull);
        }
        inner.uncommitted += 1;
        inner.msgs.push_back(Msg::Op { txid, op });
        Ok(())
    }

    /// Enqueue a session start with its reconciled operations, all-or-nothing
    /// under one lock (capacity check included).
    pub fn push_session(
        &self,
        session_id: String,
        started_at_ms: i64,
        snapshot_count: i32,
        ops: Vec<(String, Op)>,
    ) -> Result<(), QueueFull> {
        let mut inner = self.lock();
        if inner.uncommitted.saturating_add(ops.len()) > self.capacity {
            return Err(QueueFull);
        }
        inner.uncommitted += ops.len();
        inner.sessions += 1;
        inner.msgs.push_back(Msg::Start {
            session_id,
            started_at_ms,
            snapshot_count,
            ops,
        });
        Ok(())
    }

    /// Ticks and ends are not bounded by capacity; consecutive ticks coalesce.
    pub fn push_control(&self, msg: Msg) {
        debug_assert!(matches!(msg, Msg::Tick { .. } | Msg::End { .. }));
        let mut inner = self.lock();
        if let (Msg::Tick { at_ms }, Some(Msg::Tick { at_ms: last })) =
            (&msg, inner.msgs.back_mut())
        {
            *last = (*last).max(*at_ms);
            return;
        }
        inner.msgs.push_back(msg);
    }

    pub fn take(&self) -> Vec<Msg> {
        self.lock().msgs.drain(..).collect()
    }

    pub fn committed(&self, ops: usize, sessions: usize) {
        let mut inner = self.lock();
        inner.uncommitted = inner.uncommitted.saturating_sub(ops);
        inner.sessions = inner.sessions.saturating_sub(sessions);
        drop(inner);
        self.drained.notify_waiters();
    }

    pub fn uncommitted(&self) -> usize {
        self.lock().uncommitted
    }

    pub fn queued_sessions(&self) -> usize {
        self.lock().sessions
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn is_idle(&self) -> bool {
        let inner = self.lock();
        inner.msgs.is_empty() && inner.uncommitted == 0 && inner.sessions == 0
    }
}

/// Append `incoming` to `pending`, coalescing adjacent ticks so a long database
/// outage cannot grow the batch without bound.
pub fn extend_coalescing(pending: &mut Vec<Msg>, incoming: Vec<Msg>) {
    for msg in incoming {
        if let (Msg::Tick { at_ms }, Some(Msg::Tick { at_ms: last })) = (&msg, pending.last_mut()) {
            *last = (*last).max(*at_ms);
            continue;
        }
        pending.push(msg);
    }
}

/// Length of the ordered prefix of `pending` to commit next: messages up to
/// `budget` total weight, at least one (a session start is never split from
/// its reconciled operations).
pub fn prefix_len(pending: &[Msg], budget: usize) -> usize {
    let mut weight = 0usize;
    for (i, msg) in pending.iter().enumerate() {
        weight = weight.saturating_add(msg.weight());
        if weight > budget {
            return i.max(1);
        }
    }
    pending.len()
}

/// Receipts of one session in one batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Segment {
    pub session: SessionInfo,
    /// Receipt and removal summaries in first-seen order.
    pub rows: Vec<(String, Summary)>,
    pub heartbeat_ms: i64,
    pub end: Option<(i64, &'static str)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionInfo {
    pub session_id: String,
    pub started_at_ms: i64,
    pub snapshot_count: i32,
}

type OpenSegment = (Segment, HashMap<String, usize>);

fn apply_op(open: &mut Option<OpenSegment>, txid: &str, op: &Op) {
    let Some((segment, index)) = open.as_mut() else {
        tracing::warn!("mempool receipt outside a session dropped");
        return;
    };
    match index.get(txid) {
        Some(&i) => segment.rows[i].1.apply(op),
        None => {
            index.insert(txid.to_owned(), segment.rows.len());
            segment.rows.push((txid.to_owned(), Summary::new(op)));
        }
    }
}

/// Group a batch into per-session segments. `current` is the open session
/// carried over from earlier batches and is updated to the batch's last
/// open session (or `None` after an `End`).
pub fn build_segments(msgs: &[Msg], current: &mut Option<SessionInfo>) -> Vec<Segment> {
    let mut segments: Vec<Segment> = Vec::new();
    let mut open: Option<OpenSegment> = current.clone().map(|session| {
        (
            Segment {
                heartbeat_ms: session.started_at_ms,
                session,
                rows: Vec::new(),
                end: None,
            },
            HashMap::new(),
        )
    });
    for msg in msgs {
        match msg {
            Msg::Start {
                session_id,
                started_at_ms,
                snapshot_count,
                ops,
            } => {
                if let Some((segment, _)) = open.take() {
                    segments.push(segment);
                }
                open = Some((
                    Segment {
                        session: SessionInfo {
                            session_id: session_id.clone(),
                            started_at_ms: *started_at_ms,
                            snapshot_count: *snapshot_count,
                        },
                        rows: Vec::new(),
                        heartbeat_ms: *started_at_ms,
                        end: None,
                    },
                    HashMap::new(),
                ));
                for (txid, op) in ops {
                    apply_op(&mut open, txid, op);
                }
            }
            Msg::Op { txid, op } => apply_op(&mut open, txid, op),
            Msg::Tick { at_ms } => {
                if let Some((segment, _)) = open.as_mut() {
                    segment.heartbeat_ms = segment.heartbeat_ms.max(*at_ms);
                }
            }
            Msg::End { at_ms, reason } => {
                if let Some((mut segment, _)) = open.take() {
                    let ended = (*at_ms).max(segment.session.started_at_ms);
                    segment.end = Some((ended, reason));
                    segments.push(segment);
                }
            }
        }
    }
    *current = open.as_ref().map(|(segment, _)| segment.session.clone());
    if let Some((segment, _)) = open.take() {
        segments.push(segment);
    }
    segments
}

/// One statement: the session row, receipt upserts and removal updates.
/// `$11..$15` describe the session; heartbeat and end only ever move the
/// row forward (`GREATEST`/`COALESCE`). Every clause is idempotent, so a
/// batch whose commit acknowledgement was lost can be written again.
pub const UPSERT_SQL: &str = r#"
WITH u AS (
    SELECT * FROM UNNEST($4::text[], $5::bigint[], $6::text[], $7::bigint[], $8::int4[],
                         $9::bigint[], $10::text[])
        AS u(txid, first_ms, source, tip, cnt, removed_ms, removal)
),
sess AS (
    INSERT INTO mempool_observer_sessions AS s
        (observer, session_id, network, started_at, heartbeat_at, ended_at, end_reason, snapshot_count)
    VALUES ($1, $3, $2,
            timestamptz 'epoch' + $11::bigint * interval '1 millisecond',
            timestamptz 'epoch' + $12::bigint * interval '1 millisecond',
            timestamptz 'epoch' + $13::bigint * interval '1 millisecond',
            $14::text, $15::int4)
    ON CONFLICT (observer, session_id) DO UPDATE SET
        heartbeat_at = GREATEST(s.heartbeat_at, EXCLUDED.heartbeat_at),
        ended_at = COALESCE(s.ended_at, EXCLUDED.ended_at),
        end_reason = COALESCE(s.end_reason, EXCLUDED.end_reason)
    RETURNING 1
),
upserted AS (
    INSERT INTO mempool_receipts AS r
        (observer, txid, network, session_id, first_received_at, source, arrival_tip_height,
         mempool_count, removed_at, removal)
    SELECT $1, u.txid, $2, $3,
           timestamptz 'epoch' + u.first_ms * interval '1 millisecond',
           u.source, u.tip, u.cnt,
           timestamptz 'epoch' + u.removed_ms * interval '1 millisecond',
           u.removal
    FROM u
    WHERE u.first_ms IS NOT NULL
    ON CONFLICT (observer, txid) DO UPDATE SET
        first_received_at = CASE WHEN EXCLUDED.first_received_at < r.first_received_at
                                  AND (r.source = 'snapshot' OR EXCLUDED.source = 'stream')
                                 THEN EXCLUDED.first_received_at ELSE r.first_received_at END,
        source = CASE WHEN EXCLUDED.first_received_at < r.first_received_at
                       AND (r.source = 'snapshot' OR EXCLUDED.source = 'stream')
                      THEN EXCLUDED.source ELSE r.source END,
        session_id = CASE WHEN EXCLUDED.first_received_at < r.first_received_at
                           AND (r.source = 'snapshot' OR EXCLUDED.source = 'stream')
                          THEN EXCLUDED.session_id ELSE r.session_id END,
        arrival_tip_height = CASE WHEN EXCLUDED.first_received_at < r.first_received_at
                                   AND (r.source = 'snapshot' OR EXCLUDED.source = 'stream')
                                  THEN EXCLUDED.arrival_tip_height ELSE r.arrival_tip_height END,
        mempool_count = CASE WHEN EXCLUDED.first_received_at < r.first_received_at
                              AND (r.source = 'snapshot' OR EXCLUDED.source = 'stream')
                             THEN EXCLUDED.mempool_count ELSE r.mempool_count END,
        removed_at = EXCLUDED.removed_at,
        removal = EXCLUDED.removal
    RETURNING 1
),
removed AS (
    UPDATE mempool_receipts r
    SET removed_at = timestamptz 'epoch' + u.removed_ms * interval '1 millisecond',
        removal = u.removal
    FROM u
    WHERE u.first_ms IS NULL AND r.observer = $1 AND r.txid = u.txid
    RETURNING 1
)
SELECT (SELECT count(*) FROM sess), (SELECT count(*) FROM upserted), (SELECT count(*) FROM removed)
"#;

/// Bind values of one [`UPSERT_SQL`] statement.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatementParams {
    pub session_id: String,
    pub txids: Vec<String>,
    pub first_ms: Vec<Option<i64>>,
    pub sources: Vec<Option<String>>,
    pub tips: Vec<Option<i64>>,
    pub counts: Vec<Option<i32>>,
    pub removed_ms: Vec<Option<i64>>,
    pub removals: Vec<Option<String>>,
    pub started_at_ms: i64,
    pub heartbeat_ms: i64,
    pub ended_ms: Option<i64>,
    pub end_reason: Option<String>,
    pub snapshot_count: i32,
}

/// Split a segment into statements. Only the last one advances the
/// heartbeat or ends the session, so a partial batch never claims coverage.
pub fn segment_statements(segment: &Segment) -> Vec<StatementParams> {
    let session = &segment.session;
    let chunks: Vec<&[(String, Summary)]> = if segment.rows.is_empty() {
        vec![&[]]
    } else {
        segment.rows.chunks(ROWS_PER_STATEMENT).collect()
    };
    let last = chunks.len() - 1;
    chunks
        .into_iter()
        .enumerate()
        .map(|(i, rows)| {
            let mut params = StatementParams {
                session_id: session.session_id.clone(),
                started_at_ms: session.started_at_ms,
                heartbeat_ms: session.started_at_ms,
                snapshot_count: session.snapshot_count,
                ..Default::default()
            };
            if i == last {
                params.heartbeat_ms = segment.heartbeat_ms.max(session.started_at_ms);
                if let Some((at, reason)) = segment.end {
                    params.ended_ms = Some(at.max(session.started_at_ms));
                    params.end_reason = Some(reason.to_string());
                }
            }
            for (txid, summary) in rows {
                let arrival = summary.arrival.as_ref();
                params.txids.push(txid.clone());
                params.first_ms.push(arrival.map(|a| a.at_ms));
                params
                    .sources
                    .push(arrival.map(|a| a.source.as_str().to_string()));
                params.tips.push(arrival.and_then(|a| a.tip_height));
                params.counts.push(arrival.and_then(|a| a.mempool_count));
                params.removed_ms.push(summary.removed.map(|(at, _)| at));
                params
                    .removals
                    .push(summary.removed.map(|(_, r)| r.as_str().to_string()));
            }
            params
        })
        .collect()
}

/// Deadline for one committed prefix: a fixed allowance plus one per
/// statement, so a large indivisible session start is not retried forever.
pub fn prefix_timeout(statements: usize) -> Duration {
    let per_statement = Duration::from_secs(2).saturating_mul(statements as u32);
    FLUSH_TIMEOUT
        .saturating_add(per_statement)
        .min(MAX_FLUSH_TIMEOUT)
}

pub struct Sink {
    pub pool: PgPool,
    pub observer: String,
    pub network: String,
}

impl Sink {
    pub fn new(url: &str, observer: &str, network: &str) -> Result<Self, String> {
        validate_observer(observer)?;
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(3))
            // A liveness ping costs a distant observer one more round trip.
            .test_before_acquire(false)
            .after_connect(|conn, _| {
                Box::pin(async move {
                    sqlx::Executor::execute(
                        conn,
                        "SET statement_timeout = '8s'; SET lock_timeout = '2s'",
                    )
                    .await
                    .map(|_| ())
                })
            })
            .connect_lazy(url)
            .map_err(|_| "invalid mempool recorder database configuration")?;
        Ok(Self {
            pool,
            observer: observer.into(),
            network: network.into(),
        })
    }

    async fn execute<'c, E>(&self, executor: E, p: &StatementParams) -> Result<(), sqlx::Error>
    where
        E: sqlx::Executor<'c, Database = sqlx::Postgres>,
    {
        sqlx::query(UPSERT_SQL)
            .bind(&self.observer)
            .bind(&self.network)
            .bind(&p.session_id)
            .bind(&p.txids)
            .bind(&p.first_ms)
            .bind(&p.sources)
            .bind(&p.tips)
            .bind(&p.counts)
            .bind(&p.removed_ms)
            .bind(&p.removals)
            .bind(p.started_at_ms)
            .bind(p.heartbeat_ms)
            .bind(p.ended_ms)
            .bind(&p.end_reason)
            .bind(p.snapshot_count)
            .execute(executor)
            .await
            .map(|_| ())
    }

    /// Write every statement atomically (one statement needs no transaction).
    pub async fn write(&self, statements: &[StatementParams]) -> Result<(), String> {
        match statements {
            [] => Ok(()),
            [single] => self
                .execute(&self.pool, single)
                .await
                .map_err(|e| format!("mempool receipt write failed: {e}")),
            many => {
                let mut tx = self
                    .pool
                    .begin()
                    .await
                    .map_err(|e| format!("mempool receipt transaction failed: {e}"))?;
                for p in many {
                    self.execute(&mut *tx, p)
                        .await
                        .map_err(|e| format!("mempool receipt write failed: {e}"))?;
                }
                tx.commit()
                    .await
                    .map_err(|e| format!("mempool receipt commit failed: {e}"))
            }
        }
    }
}

/// Writer state across flushes.
pub struct Writer {
    sink: Sink,
    queue: Arc<Queue>,
    pending: Vec<Msg>,
    current: Option<SessionInfo>,
    /// Weight of the next committed prefix; halves after a timeout.
    chunk: usize,
}

impl Writer {
    pub fn new(sink: Sink, queue: Arc<Queue>) -> Self {
        Self {
            sink,
            queue,
            pending: Vec::new(),
            current: None,
            chunk: INITIAL_CHUNK,
        }
    }

    /// Drain the queue into the backlog and commit it as ordered prefixes of
    /// bounded size. Each prefix is one transaction; only the uncommitted
    /// suffix is kept after a failure. Cancelling this future is safe: a
    /// prefix whose commit was not acknowledged is written again, and every
    /// write is idempotent.
    pub async fn flush(&mut self) -> Result<(), String> {
        extend_coalescing(&mut self.pending, self.queue.take());
        while !self.pending.is_empty() {
            let n = prefix_len(&self.pending, self.chunk);
            let prefix = &self.pending[..n];
            let weight: usize = prefix.iter().map(Msg::weight).sum();
            let mut next = self.current.clone();
            let segments = build_segments(prefix, &mut next);
            let statements: Vec<StatementParams> =
                segments.iter().flat_map(segment_statements).collect();
            let timeout = prefix_timeout(statements.len());
            match tokio::time::timeout(timeout, self.sink.write(&statements)).await {
                Ok(Ok(())) => {
                    let ops = prefix.iter().map(Msg::ops).sum();
                    let sessions = prefix
                        .iter()
                        .filter(|m| matches!(m, Msg::Start { .. }))
                        .count();
                    self.pending.drain(..n);
                    self.current = next;
                    self.queue.committed(ops, sessions);
                    if weight >= self.chunk {
                        self.chunk = self.chunk.saturating_mul(2).min(MAX_CHUNK);
                    }
                }
                Ok(Err(error)) => {
                    // Smaller prefixes commit whatever precedes a message that
                    // keeps failing, and recover sooner on a slow link.
                    self.chunk = (self.chunk / 2).max(1);
                    return Err(error);
                }
                Err(_) => {
                    self.chunk = (self.chunk / 2).max(1);
                    return Err(format!(
                        "mempool receipt write timed out after {timeout:?}; next prefix weight {}",
                        self.chunk
                    ));
                }
            }
        }
        Ok(())
    }

    /// Flush every [`FLUSH_INTERVAL`] until `stop` carries a deadline, then
    /// flush what is left before that deadline. An in-flight flush is
    /// cancelled when the stop arrives, and all shutdown work shares the one
    /// deadline.
    pub async fn run(mut self, mut stop: watch::Receiver<Option<tokio::time::Instant>>) {
        let mut failures = 0u32;
        loop {
            if stop.borrow().is_some() {
                break;
            }
            tokio::select! {
                _ = tokio::time::sleep(FLUSH_INTERVAL) => {}
                changed = stop.changed() => if changed.is_err() { break } else { continue },
            }
            let result = tokio::select! {
                result = self.flush() => result,
                changed = stop.changed() => if changed.is_err() { break } else { continue },
            };
            match result {
                Ok(()) => {
                    if failures > 0 {
                        tracing::info!(failures, "mempool receipt writes recovered");
                    }
                    failures = 0;
                }
                Err(error) => {
                    failures = failures.saturating_add(1);
                    tracing::warn!(
                        %error,
                        failures,
                        uncommitted = self.queue.uncommitted(),
                        "mempool receipt flush failed; keeping the uncommitted suffix"
                    );
                }
            }
        }
        let deadline = stop
            .borrow()
            .unwrap_or_else(|| tokio::time::Instant::now() + SHUTDOWN_BUDGET);
        let drained = tokio::time::timeout_at(deadline, async {
            loop {
                match self.flush().await {
                    Ok(()) if self.pending.is_empty() && self.queue.is_idle() => return,
                    Ok(()) => {}
                    Err(error) => {
                        tracing::warn!(%error, "mempool receipt shutdown flush failed");
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                }
            }
        })
        .await;
        if drained.is_err() {
            tracing::warn!(
                uncommitted = self.queue.uncommitted(),
                "mempool receipts not written before the shutdown deadline"
            );
        }
    }
}

/// In-memory mempool view of the current session.
#[derive(Default, Debug)]
pub struct View {
    txids: HashSet<String>,
    pub tip: Option<i64>,
}

impl View {
    pub fn len(&self) -> usize {
        self.txids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.txids.is_empty()
    }

    fn count_excluding(&self, txid: &str) -> i32 {
        let n = self.txids.len() - usize::from(self.txids.contains(txid));
        i32::try_from(n).unwrap_or(i32::MAX)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum EventError {
    Malformed(String),
    ViewFull,
}

/// A stream message received at `at_ms`, before the session's view exists.
#[derive(Clone, Debug)]
pub struct Buffered {
    pub message: MempoolChangeMessage,
    pub at_ms: i64,
    pub tip: Option<i64>,
}

fn change_txid(message: &MempoolChangeMessage) -> Result<String, EventError> {
    if message.tx_hash.len() != 32 {
        return Err(EventError::Malformed(format!(
            "mempool change with a {}-byte transaction hash",
            message.tx_hash.len()
        )));
    }
    Ok(hex::encode(&message.tx_hash))
}

fn change_kind(message: &MempoolChangeMessage) -> Result<ChangeType, EventError> {
    ChangeType::try_from(message.change_type).map_err(|_| {
        EventError::Malformed(format!(
            "unknown mempool change type {}",
            message.change_type
        ))
    })
}

/// Turn a live stream message into a receipt operation and update the view.
pub fn live_op(
    message: &MempoolChangeMessage,
    at_ms: i64,
    view: &mut View,
) -> Result<(String, Op), EventError> {
    let txid = change_txid(message)?;
    let op = match change_kind(message)? {
        ChangeType::Added => {
            let count = view.count_excluding(&txid);
            if !view.txids.contains(&txid) {
                if view.txids.len() >= MAX_VIEW {
                    return Err(EventError::ViewFull);
                }
                view.txids.insert(txid.clone());
            }
            Op::Add(Arrival {
                at_ms,
                source: Source::Stream,
                tip_height: view.tip,
                mempool_count: Some(count),
            })
        }
        kind => {
            view.txids.remove(&txid);
            Op::Remove {
                at_ms,
                removal: if kind == ChangeType::Mined {
                    Removal::Mined
                } else {
                    Removal::Invalidated
                },
            }
        }
    };
    Ok((txid, op))
}

/// Normalize `getrawmempool` txids, dropping malformed entries.
pub fn normalize_snapshot(txids: Vec<String>) -> (Vec<String>, usize) {
    let mut seen = HashSet::with_capacity(txids.len());
    let mut malformed = 0;
    let mut out = Vec::with_capacity(txids.len());
    for txid in txids {
        let txid = txid.to_ascii_lowercase();
        if txid.len() != 64 || !txid.bytes().all(|b| b.is_ascii_hexdigit()) {
            malformed += 1;
            continue;
        }
        if seen.insert(txid.clone()) {
            out.push(txid);
        }
    }
    (out, malformed)
}

/// Seed the view from the snapshot and order the session's first operations:
/// snapshot receipts at the reconcile time (their arrival is unknown), except
/// for transactions the stream already delivered, then buffered stream events
/// with their own receipt times. Buffered receipts arrived before the view
/// existed, so their `mempool_count` is unknown.
pub fn reconcile(
    snapshot: Vec<String>,
    buffered: Vec<Buffered>,
    reconcile_ms: i64,
    tip: Option<i64>,
) -> Result<(View, Vec<(String, Op)>), EventError> {
    let live_added: HashSet<String> = buffered
        .iter()
        .filter(|b| change_kind(&b.message) == Ok(ChangeType::Added))
        .filter_map(|b| change_txid(&b.message).ok())
        .collect();
    if snapshot.len() > MAX_VIEW {
        return Err(EventError::ViewFull);
    }
    let mut view = View {
        txids: snapshot.iter().cloned().collect(),
        tip,
    };
    let count = i32::try_from(view.len().saturating_sub(1)).unwrap_or(i32::MAX);
    let mut ops: Vec<(String, Op)> = snapshot
        .into_iter()
        .filter(|txid| !live_added.contains(txid))
        .map(|txid| {
            (
                txid,
                Op::Add(Arrival {
                    at_ms: reconcile_ms,
                    source: Source::Snapshot,
                    tip_height: tip,
                    mempool_count: Some(count),
                }),
            )
        })
        .collect();
    for b in buffered {
        let saved_tip = view.tip;
        view.tip = b.tip;
        let result = live_op(&b.message, b.at_ms, &mut view);
        view.tip = saved_tip;
        match result {
            Ok((txid, mut op)) => {
                if let Op::Add(arrival) = &mut op {
                    arrival.mempool_count = None;
                }
                ops.push((txid, op));
            }
            Err(EventError::Malformed(error)) => {
                tracing::warn!(%error, "skipping malformed mempool change");
            }
            Err(EventError::ViewFull) => return Err(EventError::ViewFull),
        }
    }
    Ok((view, ops))
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Node RPC used to reconcile a session (a trait so tests need no node).
pub trait Snapshotter: Send + Sync {
    fn mempool_txids(&self) -> BoxFuture<'_, Result<Vec<String>, String>>;
    fn block_count(&self) -> BoxFuture<'_, Result<u64, String>>;
}

impl Snapshotter for ZebraRpc {
    fn mempool_txids(&self) -> BoxFuture<'_, Result<Vec<String>, String>> {
        Box::pin(self.get_raw_mempool_txids())
    }
    fn block_count(&self) -> BoxFuture<'_, Result<u64, String>> {
        Box::pin(self.get_block_count())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum SessionOutcome {
    /// Shut down on request (any open session was ended).
    Shutdown,
    /// The session ended or never started; reconnect after backoff.
    Ended(String),
    /// The queue was full; wait for the writer before reconnecting.
    Overflow,
}

async fn connect(url: &str) -> Result<IndexerClient<tonic::transport::Channel>, String> {
    let channel = super::grpc_tls::GrpcTls::from_env()
        .endpoint(url)?
        .connect_timeout(Duration::from_secs(10))
        .tcp_keepalive(Some(Duration::from_secs(30)))
        // A silently dead connection would otherwise keep claiming coverage.
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_timeout(Duration::from_secs(10))
        .keep_alive_while_idle(true)
        .connect()
        .await
        .map_err(|e| format!("mempool gRPC connect failed: {e}"))?;
    Ok(IndexerClient::new(channel))
}

type Streams = (
    tonic::Streaming<MempoolChangeMessage>,
    tonic::Streaming<super::grpc::proto::BlockHashAndHeight>,
);

async fn subscribe(url: &str) -> Result<Streams, String> {
    let mut client = connect(url).await?;
    let mempool = client
        .mempool_change(Empty {})
        .await
        .map_err(|e| format!("MempoolChange subscribe failed: {e}"))?
        .into_inner();
    let tips = client
        .chain_tip_change(Empty {})
        .await
        .map_err(|e| format!("ChainTipChange subscribe failed: {e}"))?
        .into_inner();
    Ok((mempool, tips))
}

fn tip_of(message: &super::grpc::proto::BlockHashAndHeight) -> Option<i64> {
    (message.hash.len() == 32).then_some(i64::from(message.height))
}

/// One session: open the streams, reconcile with a snapshot, then record
/// until the stream ends, the queue fills or shutdown is requested.
pub async fn run_session<S: Snapshotter + ?Sized>(
    url: &str,
    rpc: &S,
    queue: &Queue,
    shutdown: &mut watch::Receiver<bool>,
) -> SessionOutcome {
    if *shutdown.borrow() {
        return SessionOutcome::Shutdown;
    }
    // Streams first, so nothing that changes during the snapshot is missed.
    // Establishing them is bounded and yields to shutdown.
    let subscribed = tokio::select! {
        biased;
        _ = shutdown.changed() => return SessionOutcome::Shutdown,
        result = tokio::time::timeout(SUBSCRIBE_TIMEOUT, subscribe(url)) => result,
    };
    let (mut mempool, mut tips) = match subscribed {
        Ok(Ok(streams)) => streams,
        Ok(Err(error)) => return SessionOutcome::Ended(error),
        Err(_) => return SessionOutcome::Ended("mempool stream subscription timed out".into()),
    };

    let mut tip: Option<i64> = None;
    let mut buffered: Vec<Buffered> = Vec::new();
    let snapshot = async {
        let txids = rpc.mempool_txids().await?;
        let count = rpc.block_count().await?;
        Ok::<_, String>((txids, count))
    };
    let snapshot = tokio::time::timeout(SNAPSHOT_TIMEOUT, snapshot);
    tokio::pin!(snapshot);
    let (txids, rpc_tip) = loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => return SessionOutcome::Shutdown,
            message = mempool.message() => {
                let at_ms = now_ms();
                match message {
                    Ok(Some(message)) => {
                        if buffered.len() >= queue.capacity() {
                            return SessionOutcome::Overflow;
                        }
                        buffered.push(Buffered { message, at_ms, tip });
                    }
                    Ok(None) => return SessionOutcome::Ended("mempool stream closed during snapshot".into()),
                    Err(e) => return SessionOutcome::Ended(format!("mempool stream failed during snapshot: {e}")),
                }
            }
            message = tips.message() => match message {
                Ok(Some(message)) => tip = tip_of(&message).or(tip),
                Ok(None) => return SessionOutcome::Ended("tip stream closed during snapshot".into()),
                Err(e) => return SessionOutcome::Ended(format!("tip stream failed during snapshot: {e}")),
            },
            result = &mut snapshot => match result {
                Ok(Ok(result)) => break result,
                Ok(Err(error)) => return SessionOutcome::Ended(format!("mempool snapshot failed: {error}")),
                Err(_) => return SessionOutcome::Ended("mempool snapshot timed out".into()),
            },
        }
    };
    let reconcile_ms = now_ms();
    let tip = tip.or(i64::try_from(rpc_tip).ok());
    let (txids, malformed) = normalize_snapshot(txids);
    if malformed > 0 {
        tracing::warn!(malformed, "skipping malformed getrawmempool txids");
    }
    let snapshot_count = i32::try_from(txids.len()).unwrap_or(i32::MAX);
    let buffered_count = buffered.len();
    let (mut view, ops) = match reconcile(txids, buffered, reconcile_ms, tip) {
        Ok(result) => result,
        Err(_) => return SessionOutcome::Overflow,
    };
    let session_id = session_id(reconcile_ms);
    if queue
        .push_session(session_id.clone(), reconcile_ms, snapshot_count, ops)
        .is_err()
    {
        return SessionOutcome::Overflow;
    }
    tracing::info!(
        snapshot = snapshot_count,
        buffered = buffered_count,
        tip,
        "mempool recording session started"
    );
    tracing::debug!(%session_id, "mempool session id");

    // Times are only ever enqueued in order, so this is also the time up to
    // which every received event is in the queue.
    let mut last_enqueued_ms = reconcile_ms;
    let mut last_stream_ms = reconcile_ms;
    let mut ticks = tokio::time::interval(TICK_INTERVAL);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut resync_at = tokio::time::Instant::now() + VIEW_RESYNC_INTERVAL;
    let mut resync: Option<BoxFuture<'_, Result<Vec<String>, String>>> = None;
    let mut resync_changes: HashMap<String, bool> = HashMap::new();
    let end = |queue: &Queue, at_ms: i64, reason: &'static str| {
        queue.push_control(Msg::End { at_ms, reason });
        tracing::info!(reason, "mempool recording session ended");
    };
    loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => {
                end(queue, now_ms().max(last_enqueued_ms), END_SHUTDOWN);
                return SessionOutcome::Shutdown;
            }
            message = mempool.message() => {
                let at_ms = now_ms();
                match message {
                    Ok(Some(message)) => {
                        last_stream_ms = at_ms;
                        match live_op(&message, at_ms, &mut view) {
                            Ok((txid, op)) => {
                                tracing::debug!(%txid, ?op, "mempool change");
                                if resync.is_some() {
                                    resync_changes.insert(txid.clone(), matches!(op, Op::Add(_)));
                                }
                                if queue.push_op(txid, op).is_err() {
                                    tracing::warn!(
                                        capacity = queue.capacity(),
                                        "mempool receipt queue full; ending the session"
                                    );
                                    end(queue, last_enqueued_ms, END_OVERFLOW);
                                    return SessionOutcome::Overflow;
                                }
                                last_enqueued_ms = at_ms;
                            }
                            Err(EventError::Malformed(error)) => {
                                tracing::warn!(%error, "skipping malformed mempool change");
                            }
                            Err(EventError::ViewFull) => {
                                tracing::warn!(max = MAX_VIEW, "mempool view full; ending the session");
                                end(queue, last_enqueued_ms, END_OVERFLOW);
                                return SessionOutcome::Overflow;
                            }
                        }
                    }
                    Ok(None) => {
                        end(queue, last_stream_ms, END_STREAM_CLOSED);
                        return SessionOutcome::Ended("mempool stream closed".into());
                    }
                    Err(e) => {
                        end(queue, last_stream_ms, END_STREAM_ERROR);
                        return SessionOutcome::Ended(format!("mempool stream failed: {e}"));
                    }
                }
            }
            message = tips.message() => match message {
                Ok(Some(message)) => view.tip = tip_of(&message).or(view.tip),
                Ok(None) => {
                    end(queue, last_stream_ms, END_STREAM_CLOSED);
                    return SessionOutcome::Ended("tip stream closed".into());
                }
                Err(e) => {
                    end(queue, last_stream_ms, END_STREAM_ERROR);
                    return SessionOutcome::Ended(format!("tip stream failed: {e}"));
                }
            },
            _ = ticks.tick() => {
                let at_ms = now_ms().max(last_enqueued_ms);
                queue.push_control(Msg::Tick { at_ms });
                last_enqueued_ms = at_ms;
            }
            _ = tokio::time::sleep_until(resync_at), if resync.is_none() => {
                resync_changes.clear();
                resync = Some(Box::pin(async {
                    match tokio::time::timeout(SNAPSHOT_TIMEOUT, rpc.mempool_txids()).await {
                        Ok(result) => result,
                        Err(_) => Err("timed out".to_string()),
                    }
                }));
            }
            result = async {
                match resync.as_mut() {
                    Some(pending) => pending.await,
                    None => std::future::pending().await,
                }
            }, if resync.is_some() => {
                resync = None;
                resync_at = tokio::time::Instant::now() + VIEW_RESYNC_INTERVAL;
                match result {
                    Ok(txids) => {
                        let (txids, _) = normalize_snapshot(txids);
                        let mut fresh: HashSet<String> = txids.into_iter().collect();
                        for (txid, added) in resync_changes.drain() {
                            if added { fresh.insert(txid); } else { fresh.remove(&txid); }
                        }
                        if fresh.len() <= MAX_VIEW {
                            let unseen = fresh.difference(&view.txids).count();
                            let stale = view.txids.difference(&fresh).count();
                            if unseen > 0 || stale > 0 {
                                tracing::warn!(unseen, stale, "mempool view drifted from the node; corrected");
                            }
                            view.txids = fresh;
                        }
                    }
                    Err(error) => tracing::warn!(%error, "mempool view resync failed"),
                }
            }
        }
    }
}

/// Reconnect sessions with backoff until shutdown.
pub async fn run_reader<S: Snapshotter + ?Sized>(
    url: &str,
    rpc: &S,
    queue: &Queue,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut backoff = Duration::from_secs(1);
    loop {
        // Do not queue more sessions while the writer cannot commit them.
        loop {
            let drained = queue.drained.notified();
            if queue.queued_sessions() < MAX_QUEUED_SESSIONS {
                break;
            }
            tokio::select! {
                _ = drained => {}
                _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                _ = shutdown.changed() => return,
            }
        }
        let started = tokio::time::Instant::now();
        let outcome = run_session(url, rpc, queue, &mut shutdown).await;
        if started.elapsed() >= HEALTHY_SESSION {
            backoff = Duration::from_secs(1);
        }
        match outcome {
            SessionOutcome::Shutdown => return,
            SessionOutcome::Ended(reason) => {
                tracing::warn!(%reason, retry_in = ?backoff, "mempool recording interrupted");
            }
            SessionOutcome::Overflow => {
                // Let the writer drain to half capacity before a fresh snapshot.
                loop {
                    let drained = queue.drained.notified();
                    if queue.uncommitted() <= queue.capacity() / 2 {
                        break;
                    }
                    tokio::select! {
                        _ = drained => {}
                        _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                        _ = shutdown.changed() => return,
                    }
                }
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = shutdown.changed() => return,
        }
        backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(term) => term,
                Err(_) => {
                    let _ = tokio::signal::ctrl_c().await;
                    return;
                }
            };
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Entry point of `mempool-record`.
pub async fn run(
    grpc_url: &str,
    network: &str,
    database_url: &str,
    observer: &str,
) -> Result<(), String> {
    validate_observer(observer)?;
    let rpc = ZebraRpc::from_env()?;
    let info = rpc.get_blockchain_info().await?;
    if info.get("chain").and_then(|v| v.as_str())
        != Some(if network == "mainnet" { "main" } else { "test" })
    {
        return Err("mempool recorder RPC network mismatch".into());
    }
    let sink = Sink::new(database_url, observer, network)?;
    let queue = Arc::new(Queue::new(MAX_PENDING_EVENTS));
    let (stop_writer, writer_stop) = watch::channel(None);
    let writer = tokio::spawn(Writer::new(sink, queue.clone()).run(writer_stop));
    let (stop_reader, reader_stop) = watch::channel(false);
    // One absolute deadline for all shutdown work, set when the signal arrives.
    let signal = tokio::spawn(async move {
        shutdown_signal().await;
        let deadline = tokio::time::Instant::now() + SHUTDOWN_BUDGET;
        tracing::info!("mempool recorder shutting down");
        let _ = stop_reader.send(true);
        deadline
    });
    tracing::info!(observer, network, "mempool recorder starting");
    // The reader returns only on shutdown, after enqueuing the session end.
    run_reader(grpc_url, &rpc, &queue, reader_stop).await;
    let deadline = signal
        .await
        .unwrap_or_else(|_| tokio::time::Instant::now() + SHUTDOWN_BUDGET);
    let _ = stop_writer.send(Some(deadline));
    writer
        .await
        .map_err(|_| "mempool receipt writer failed".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn arrival(at_ms: i64, source: Source) -> Arrival {
        Arrival {
            at_ms,
            source,
            tip_height: Some(at_ms / 100),
            mempool_count: Some(1),
        }
    }

    fn add(at_ms: i64, source: Source) -> Op {
        Op::Add(arrival(at_ms, source))
    }

    fn mined(at_ms: i64) -> Op {
        Op::Remove {
            at_ms,
            removal: Removal::Mined,
        }
    }

    fn message(kind: ChangeType, byte: u8) -> MempoolChangeMessage {
        MempoolChangeMessage {
            change_type: kind as i32,
            tx_hash: vec![byte; 32],
            auth_digest: vec![],
        }
    }

    fn txid(byte: u8) -> String {
        hex::encode([byte; 32])
    }

    #[test]
    fn observer_guard_rejects_partner_and_malformed_names() {
        for good in ["local-node", "do-nyc3", "do-sgp1", "do-syd1", "external-1"] {
            assert!(validate_observer(good).is_ok(), "{good}");
        }
        for bad in [
            "ext-op1-node1",
            "EXT-op1",
            "Ext-x",
            "",
            "bad name",
            "a/b",
            &"x".repeat(81),
        ] {
            assert!(validate_observer(bad).is_err(), "{bad}");
        }
        assert!(validate_observer("ext-a")
            .unwrap_err()
            .contains("partner observers"));
    }

    #[test]
    fn first_receipt_never_moves_later_and_stream_beats_snapshot() {
        let snap = arrival(1_000, Source::Snapshot);
        let stream = arrival(2_000, Source::Stream);
        // Later receipts never win.
        assert!(!arrival_wins(&stream, &arrival(3_000, Source::Stream)));
        assert!(!arrival_wins(&snap, &arrival(1_500, Source::Snapshot)));
        // A later stream receipt keeps the earlier snapshot (arrival unknown).
        assert!(!arrival_wins(&snap, &stream));
        // An earlier stream receipt replaces a snapshot.
        assert!(arrival_wins(&stream, &arrival(1_500, Source::Stream)));
        assert!(arrival_wins(&snap, &arrival(900, Source::Stream)));
        // A snapshot never replaces a stream receipt, even an earlier one
        // (only possible after a clock step).
        assert!(!arrival_wins(&stream, &arrival(10, Source::Snapshot)));
        // An earlier snapshot replaces a later snapshot.
        assert!(arrival_wins(&snap, &arrival(500, Source::Snapshot)));
    }

    #[test]
    fn summaries_clear_removal_on_readmission() {
        let mut s = Summary::new(&add(1_000, Source::Stream));
        s.apply(&add(1_100, Source::Stream)); // duplicate ADDED
        assert_eq!(s.removed, None);
        s.apply(&mined(2_000));
        assert_eq!(s.removed, Some((2_000, Removal::Mined)));
        s.apply(&add(3_000, Source::Stream)); // reorg: back in the mempool
        assert_eq!(s.removed, None);
        assert_eq!(s.arrival.as_ref().unwrap().at_ms, 1_000);
        s.apply(&Op::Remove {
            at_ms: 4_000,
            removal: Removal::Invalidated,
        });
        assert_eq!(s.removed, Some((4_000, Removal::Invalidated)));

        let mut r = Summary::new(&mined(5_000));
        assert!(r.arrival.is_none());
        r.apply(&add(6_000, Source::Stream));
        assert_eq!(r.removed, None);
        assert_eq!(r.arrival.as_ref().unwrap().source, Source::Stream);
    }

    #[test]
    fn live_events_fill_count_and_tip_at_receipt() {
        let mut view = View {
            tip: Some(100),
            ..Default::default()
        };
        let (a, op) = live_op(&message(ChangeType::Added, 1), 10, &mut view).unwrap();
        assert_eq!(a, txid(1));
        assert_eq!(
            op,
            Op::Add(Arrival {
                at_ms: 10,
                source: Source::Stream,
                tip_height: Some(100),
                mempool_count: Some(0)
            })
        );
        live_op(&message(ChangeType::Added, 2), 11, &mut view).unwrap();
        // A repeated ADDED excludes itself from the count.
        let (_, op) = live_op(&message(ChangeType::Added, 1), 12, &mut view).unwrap();
        assert!(matches!(
            op,
            Op::Add(Arrival {
                mempool_count: Some(1),
                ..
            })
        ));
        view.tip = Some(101);
        let (_, op) = live_op(&message(ChangeType::Mined, 1), 13, &mut view).unwrap();
        assert_eq!(
            op,
            Op::Remove {
                at_ms: 13,
                removal: Removal::Mined
            }
        );
        let (_, op) = live_op(&message(ChangeType::Invalidated, 2), 14, &mut view).unwrap();
        assert!(matches!(
            op,
            Op::Remove {
                removal: Removal::Invalidated,
                ..
            }
        ));
        assert!(view.is_empty());
        let (_, op) = live_op(&message(ChangeType::Added, 3), 15, &mut view).unwrap();
        assert!(matches!(
            op,
            Op::Add(Arrival {
                tip_height: Some(101),
                mempool_count: Some(0),
                ..
            })
        ));
    }

    #[test]
    fn malformed_stream_messages_are_rejected() {
        let mut view = View::default();
        let mut short = message(ChangeType::Added, 1);
        short.tx_hash.truncate(31);
        assert!(matches!(
            live_op(&short, 1, &mut view),
            Err(EventError::Malformed(_))
        ));
        let mut unknown = message(ChangeType::Added, 1);
        unknown.change_type = 9;
        assert!(matches!(
            live_op(&unknown, 1, &mut view),
            Err(EventError::Malformed(_))
        ));
        assert!(view.is_empty());
    }

    #[test]
    fn txid_is_hex_of_the_bytes_as_sent() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0xab;
        bytes[31] = 0x01;
        let msg = MempoolChangeMessage {
            change_type: ChangeType::Added as i32,
            tx_hash: bytes.to_vec(),
            auth_digest: vec![],
        };
        let (txid, _) = live_op(&msg, 1, &mut View::default()).unwrap();
        assert!(txid.starts_with("ab") && txid.ends_with("01"));
    }

    #[test]
    fn reconcile_prefers_stream_receipts_and_buffers_in_order() {
        let snapshot = vec![txid(1), txid(2), txid(3)];
        let buffered = vec![
            Buffered {
                message: message(ChangeType::Added, 2),
                at_ms: 900,
                tip: Some(7),
            },
            Buffered {
                message: message(ChangeType::Added, 4),
                at_ms: 950,
                tip: None,
            },
            Buffered {
                message: message(ChangeType::Mined, 3),
                at_ms: 960,
                tip: Some(8),
            },
        ];
        let (view, ops) = reconcile(snapshot, buffered, 1_000, Some(8)).unwrap();
        assert_eq!(
            ops,
            vec![
                (
                    txid(1),
                    Op::Add(Arrival {
                        at_ms: 1_000,
                        source: Source::Snapshot,
                        tip_height: Some(8),
                        mempool_count: Some(2)
                    })
                ),
                (
                    txid(3),
                    Op::Add(Arrival {
                        at_ms: 1_000,
                        source: Source::Snapshot,
                        tip_height: Some(8),
                        mempool_count: Some(2)
                    })
                ),
                (
                    txid(2),
                    Op::Add(Arrival {
                        at_ms: 900,
                        source: Source::Stream,
                        tip_height: Some(7),
                        mempool_count: None
                    })
                ),
                (
                    txid(4),
                    Op::Add(Arrival {
                        at_ms: 950,
                        source: Source::Stream,
                        tip_height: None,
                        mempool_count: None
                    })
                ),
                (txid(3), mined(960)),
            ]
        );
        assert_eq!(view.len(), 3); // 1, 2, 4
        assert_eq!(view.tip, Some(8));
    }

    #[test]
    fn snapshot_normalization_drops_malformed_and_duplicates() {
        let upper = "AB".repeat(32);
        let (txids, malformed) = normalize_snapshot(vec![
            upper.clone(),
            upper.to_lowercase(),
            "zz".repeat(32),
            "ab".into(),
        ]);
        assert_eq!(txids, vec!["ab".repeat(32)]);
        assert_eq!(malformed, 2);
    }

    #[test]
    fn queue_bounds_ops_but_not_control_and_coalesces_ticks() {
        let q = Queue::new(2);
        q.push_control(Msg::Tick { at_ms: 1 });
        q.push_control(Msg::Tick { at_ms: 3 });
        q.push_control(Msg::Tick { at_ms: 2 });
        q.push_op(txid(1), add(1, Source::Stream)).unwrap();
        q.push_op(txid(1), add(1, Source::Stream)).unwrap();
        assert_eq!(q.push_op(txid(2), add(2, Source::Stream)), Err(QueueFull));
        let msgs = q.take();
        assert_eq!(msgs.len(), 3);
        assert_eq!(msgs[0], Msg::Tick { at_ms: 3 });
        // Taken but uncommitted ops still count against the bound.
        assert!(q.push_op(txid(2), add(2, Source::Stream)).is_err());
        q.committed(2, 0);
        assert!(q.push_op(txid(2), add(2, Source::Stream)).is_ok());

        let mut pending = vec![Msg::Tick { at_ms: 5 }];
        extend_coalescing(
            &mut pending,
            vec![Msg::Tick { at_ms: 6 }, Msg::Tick { at_ms: 4 }],
        );
        assert_eq!(pending, vec![Msg::Tick { at_ms: 6 }]);
    }

    #[test]
    fn session_start_and_reconciled_ops_are_enqueued_atomically() {
        let q = Queue::new(3);
        q.push_op(txid(9), add(1, Source::Stream)).unwrap();
        // Three more would exceed the bound: nothing at all is enqueued.
        let ops = vec![
            (txid(1), add(10, Source::Snapshot)),
            (txid(2), add(5, Source::Stream)),
            (txid(3), add(10, Source::Snapshot)),
        ];
        assert_eq!(
            q.push_session("s".into(), 10, 2, ops.clone()),
            Err(QueueFull)
        );
        assert_eq!((q.uncommitted(), q.queued_sessions()), (1, 0));
        assert_eq!(q.take().len(), 1);
        q.committed(1, 0);
        q.push_session("s".into(), 10, 2, ops.clone()).unwrap();
        assert_eq!((q.uncommitted(), q.queued_sessions()), (3, 1));
        let msgs = q.take();
        assert_eq!(msgs.len(), 1, "start and its ops are one message");
        assert_eq!(msgs[0].ops(), 3);
        // Even a prefix budget of one keeps the start with all of its ops.
        assert_eq!(prefix_len(&msgs, 1), 1);
        let mut current = None;
        let segments = build_segments(&msgs, &mut current);
        assert_eq!(segments[0].rows.len(), 3);
        assert_eq!(segments[0].heartbeat_ms, 10);
        q.committed(3, 1);
        assert!(q.is_idle());
    }

    #[test]
    fn prefixes_are_bounded_ordered_and_never_empty() {
        let msgs = vec![
            start("a", 1),
            Msg::Op {
                txid: txid(1),
                op: add(2, Source::Stream),
            },
            Msg::Tick { at_ms: 3 },
            Msg::End {
                at_ms: 4,
                reason: END_STREAM_ERROR,
            },
        ];
        // Weights: empty start 1, op 2 (message + receipt), tick 1, end 1.
        assert_eq!(prefix_len(&msgs, 0), 1);
        assert_eq!(prefix_len(&msgs, 2), 1);
        assert_eq!(prefix_len(&msgs, 3), 2);
        assert_eq!(prefix_len(&msgs, 4), 3);
        assert_eq!(prefix_len(&msgs, 5), 4);
        assert_eq!(prefix_len(&msgs, 100), 4);
        assert_eq!(prefix_len(&[], 10), 0);
        assert_eq!(prefix_timeout(0), FLUSH_TIMEOUT);
        assert_eq!(prefix_timeout(1), Duration::from_secs(12));
        assert_eq!(prefix_timeout(1_000), MAX_FLUSH_TIMEOUT);
    }

    fn start(id: &str, at: i64) -> Msg {
        Msg::Start {
            session_id: id.into(),
            started_at_ms: at,
            snapshot_count: 0,
            ops: Vec::new(),
        }
    }

    #[test]
    fn segments_follow_sessions_and_heartbeat_only_covers_ticks() {
        let mut current = None;
        let msgs = vec![
            start("a", 1_000),
            Msg::Op {
                txid: txid(1),
                op: add(1_100, Source::Stream),
            },
            Msg::Tick { at_ms: 1_200 },
            Msg::Op {
                txid: txid(1),
                op: mined(1_300),
            },
            // Received after the last tick: written, but not yet covered.
            Msg::Op {
                txid: txid(2),
                op: add(1_400, Source::Stream),
            },
        ];
        let segments = build_segments(&msgs, &mut current);
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].heartbeat_ms, 1_200);
        assert_eq!(segments[0].rows.len(), 2);
        assert_eq!(segments[0].rows[0].1.removed, Some((1_300, Removal::Mined)));
        assert_eq!(current.as_ref().unwrap().session_id, "a");

        // The next batch continues session a, ends it and starts b.
        let msgs = vec![
            Msg::End {
                at_ms: 900, // before started_at: clamped
                reason: END_STREAM_ERROR,
            },
            start("b", 2_000),
            Msg::Tick { at_ms: 1_900 }, // never below started_at
        ];
        let segments = build_segments(&msgs, &mut current);
        assert_eq!(segments.len(), 2);
        assert_eq!(segments[0].session.session_id, "a");
        assert_eq!(segments[0].end, Some((1_000, END_STREAM_ERROR)));
        assert_eq!(segments[0].heartbeat_ms, 1_000);
        assert_eq!(segments[1].session.session_id, "b");
        assert_eq!(segments[1].heartbeat_ms, 2_000);
        assert_eq!(segments[1].end, None);
        assert_eq!(current.as_ref().unwrap().session_id, "b");

        let segments = build_segments(
            &[Msg::End {
                at_ms: 3_000,
                reason: END_SHUTDOWN,
            }],
            &mut current,
        );
        assert_eq!(segments[0].end, Some((3_000, END_SHUTDOWN)));
        assert!(current.is_none());
        // Receipts without a session are dropped, not attributed.
        assert!(build_segments(
            &[Msg::Op {
                txid: txid(1),
                op: add(1, Source::Stream)
            }],
            &mut current
        )
        .is_empty());
    }

    #[test]
    fn only_the_last_statement_advances_heartbeat_or_ends() {
        let session = SessionInfo {
            session_id: "s".into(),
            started_at_ms: 1_000,
            snapshot_count: 3,
        };
        let rows: Vec<(String, Summary)> = (0..(ROWS_PER_STATEMENT + 1))
            .map(|i| {
                (
                    format!("{i:064x}"),
                    Summary::new(&add(1_000 + i as i64, Source::Stream)),
                )
            })
            .collect();
        let segment = Segment {
            session,
            rows,
            heartbeat_ms: 9_000,
            end: Some((9_500, END_SHUTDOWN)),
        };
        let statements = segment_statements(&segment);
        assert_eq!(statements.len(), 2);
        assert_eq!(statements[0].heartbeat_ms, 1_000);
        assert_eq!(statements[0].ended_ms, None);
        assert_eq!(statements[0].txids.len(), ROWS_PER_STATEMENT);
        assert_eq!(statements[1].heartbeat_ms, 9_000);
        assert_eq!(statements[1].ended_ms, Some(9_500));
        assert_eq!(statements[1].end_reason.as_deref(), Some(END_SHUTDOWN));
        assert_eq!(statements[1].txids.len(), 1);

        // An idle segment still writes its heartbeat.
        let idle = Segment {
            rows: Vec::new(),
            end: None,
            ..segment
        };
        let statements = segment_statements(&idle);
        assert_eq!(statements.len(), 1);
        assert!(statements[0].txids.is_empty());
        assert_eq!(statements[0].heartbeat_ms, 9_000);
    }

    #[test]
    fn session_ids_are_unique() {
        let a = session_id(1);
        let b = session_id(1);
        assert_ne!(a, b);
        assert!(a.starts_with("1-"));
    }

    // ---- Reader against a mock Zakura indexer --------------------------------

    use super::super::grpc::proto::{
        indexer_server::{Indexer, IndexerServer},
        BlockAndHash, BlockHashAndHeight, NonFinalizedStateChangeRequest,
    };
    use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
    use tonic::{Request, Response, Status};

    type Reply<T> = Pin<Box<dyn tokio_stream::Stream<Item = Result<T, Status>> + Send>>;

    struct MockNode {
        mempool: std::sync::Mutex<
            Option<tokio::sync::mpsc::Receiver<Result<MempoolChangeMessage, Status>>>,
        >,
    }

    #[tonic::async_trait]
    impl Indexer for MockNode {
        type ChainTipChangeStream = Reply<BlockHashAndHeight>;
        type NonFinalizedStateChangeStream = Reply<BlockAndHash>;
        type MempoolChangeStream = Reply<MempoolChangeMessage>;

        async fn chain_tip_change(
            &self,
            _: Request<Empty>,
        ) -> Result<Response<Self::ChainTipChangeStream>, Status> {
            let tip = BlockHashAndHeight {
                hash: vec![7; 32],
                height: 42,
            };
            let stream = tokio_stream::StreamExt::chain(
                tokio_stream::iter([Ok(tip)]),
                tokio_stream::pending(),
            );
            Ok(Response::new(Box::pin(stream)))
        }
        async fn non_finalized_state_change(
            &self,
            _: Request<NonFinalizedStateChangeRequest>,
        ) -> Result<Response<Self::NonFinalizedStateChangeStream>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn mempool_change(
            &self,
            _: Request<Empty>,
        ) -> Result<Response<Self::MempoolChangeStream>, Status> {
            let rx = self
                .mempool
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| Status::unavailable("one subscription only"))?;
            Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
        }
    }

    /// The snapshot is only answered after the stream has delivered an event,
    /// proving the stream was subscribed first and read during the snapshot.
    struct GatedSnapshot {
        sent: Arc<Notify>,
        txids: Vec<String>,
    }

    impl Snapshotter for GatedSnapshot {
        fn mempool_txids(&self) -> BoxFuture<'_, Result<Vec<String>, String>> {
            Box::pin(async move {
                self.sent.notified().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok(self.txids.clone())
            })
        }
        fn block_count(&self) -> BoxFuture<'_, Result<u64, String>> {
            Box::pin(async { Ok(41) })
        }
    }

    #[tokio::test]
    async fn reader_buffers_stream_during_snapshot_and_ends_at_last_message_on_error() {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let node = MockNode {
            mempool: std::sync::Mutex::new(Some(rx)),
        };
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(IndexerServer::new(node))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        let sent = Arc::new(Notify::new());
        let rpc = GatedSnapshot {
            sent: sent.clone(),
            txids: vec![txid(1), txid(2)],
        };
        let queue = Queue::new(100);
        let (_stop, mut shutdown) = watch::channel(false);
        let feeder = {
            let sent = sent.clone();
            tokio::spawn(async move {
                // Delivered while the snapshot is still pending.
                tx.send(Ok(message(ChangeType::Added, 2))).await.unwrap();
                tokio::time::sleep(Duration::from_millis(20)).await;
                sent.notify_one();
                tokio::time::sleep(Duration::from_millis(300)).await;
                tx.send(Ok(message(ChangeType::Added, 3))).await.unwrap();
                tokio::time::sleep(Duration::from_millis(1_200)).await;
                tx.send(Err(Status::unavailable("slow consumer")))
                    .await
                    .unwrap();
            })
        };
        let outcome = run_session(&url, &rpc, &queue, &mut shutdown).await;
        assert!(matches!(outcome, SessionOutcome::Ended(_)), "{outcome:?}");
        feeder.await.unwrap();
        server.abort();

        let msgs = queue.take();
        let Msg::Start {
            started_at_ms,
            snapshot_count,
            ..
        } = msgs[0].clone()
        else {
            panic!("session must start first: {msgs:?}");
        };
        assert_eq!(snapshot_count, 2);
        let ops: Vec<(String, Op)> = msgs
            .iter()
            .flat_map(|m| match m {
                Msg::Start { ops, .. } => ops.clone(),
                Msg::Op { txid, op } => vec![(txid.clone(), op.clone())],
                _ => Vec::new(),
            })
            .collect();
        assert_eq!(ops.len(), 3);
        assert_eq!(msgs[0].ops(), 2, "reconciled ops travel inside the start");
        // Snapshot-only tx 1 at the reconcile time; tx 2 from the stream before it.
        assert_eq!(ops[0].0, txid(1));
        assert!(
            matches!(&ops[0].1, Op::Add(a) if a.source == Source::Snapshot
            && a.at_ms == started_at_ms && a.tip_height == Some(42) && a.mempool_count == Some(1))
        );
        assert_eq!(ops[1].0, txid(2));
        assert!(matches!(&ops[1].1, Op::Add(a) if a.source == Source::Stream
            && a.at_ms < started_at_ms && a.mempool_count.is_none()));
        // A live receipt carries the view count (1 and 2 in the mempool).
        assert_eq!(ops[2].0, txid(3));
        let Op::Add(live) = &ops[2].1 else {
            panic!("expected a receipt")
        };
        assert_eq!(live.source, Source::Stream);
        assert_eq!(live.mempool_count, Some(2));
        assert_eq!(live.tip_height, Some(42));
        // Ticks advanced while idle, but the failed session ends at its last
        // stream message, not at the failure.
        assert!(msgs.iter().any(|m| matches!(m, Msg::Tick { .. })));
        let Some(Msg::End { at_ms, reason }) = msgs.last().cloned() else {
            panic!("session must end: {msgs:?}");
        };
        assert_eq!(reason, END_STREAM_ERROR);
        assert_eq!(at_ms, live.at_ms);
    }

    async fn mock_server(
        mempool: tokio::sync::mpsc::Receiver<Result<MempoolChangeMessage, Status>>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let node = MockNode {
            mempool: std::sync::Mutex::new(Some(mempool)),
        };
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(IndexerServer::new(node))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        (url, server)
    }

    struct ImmediateSnapshot;

    impl Snapshotter for ImmediateSnapshot {
        fn mempool_txids(&self) -> BoxFuture<'_, Result<Vec<String>, String>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn block_count(&self) -> BoxFuture<'_, Result<u64, String>> {
            Box::pin(async { Ok(1) })
        }
    }

    #[tokio::test]
    async fn reader_does_not_queue_sessions_beyond_the_cap() {
        let (_tx, rx) = tokio::sync::mpsc::channel(1);
        let (url, server) = mock_server(rx).await;
        let queue = Arc::new(Queue::new(100));
        for i in 0..MAX_QUEUED_SESSIONS {
            queue
                .push_session(format!("q{i}"), i as i64, 0, Vec::new())
                .unwrap();
            queue.push_control(Msg::End {
                at_ms: i as i64,
                reason: END_STREAM_ERROR,
            });
        }
        let (stop, shutdown) = watch::channel(false);
        let reader = {
            let queue = queue.clone();
            tokio::spawn(
                async move { run_reader(&url, &ImmediateSnapshot, &queue, shutdown).await },
            )
        };
        tokio::time::sleep(Duration::from_millis(500)).await;
        // A reachable node would have started a session; the cap holds it back.
        assert_eq!(queue.take().len(), 2 * MAX_QUEUED_SESSIONS);
        // Once the writer commits them, the reader starts a session.
        queue.committed(0, MAX_QUEUED_SESSIONS);
        tokio::time::sleep(Duration::from_millis(500)).await;
        let started = queue.take();
        assert!(
            matches!(started.first(), Some(Msg::Start { .. })),
            "{started:?}"
        );
        stop.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), reader)
            .await
            .expect("reader stops on shutdown")
            .unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn a_node_that_never_answers_the_subscription_does_not_block_shutdown() {
        // Accepts TCP but never speaks HTTP/2.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let hold = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let queue = Queue::new(10);
        let (stop, mut shutdown) = watch::channel(false);
        let session = tokio::spawn(async move {
            let outcome = run_session(&url, &ImmediateSnapshot, &queue, &mut shutdown).await;
            (outcome, queue.take())
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        let started = tokio::time::Instant::now();
        stop.send(true).unwrap();
        let (outcome, msgs) = tokio::time::timeout(Duration::from_secs(2), session)
            .await
            .expect("subscription wait yields to shutdown")
            .unwrap();
        assert_eq!(outcome, SessionOutcome::Shutdown);
        assert!(msgs.is_empty());
        assert!(started.elapsed() < Duration::from_secs(1));
        hold.abort();
    }

    #[tokio::test]
    async fn writer_shutdown_respects_one_absolute_deadline() {
        // Nothing listens on port 9: every write waits for the 3 s acquire timeout.
        let sink = Sink::new("postgres://u@127.0.0.1:9/x", "local-node", "mainnet").unwrap();
        let queue = Arc::new(Queue::new(10));
        queue.push_session("d".into(), T0, 0, Vec::new()).unwrap();
        queue.push_control(Msg::Tick { at_ms: T0 + 1 });
        let (stop, stop_rx) = watch::channel(None);
        let started = tokio::time::Instant::now();
        let writer = tokio::spawn(Writer::new(sink, queue.clone()).run(stop_rx));
        // Let the periodic flush begin, then stop with a deadline 300 ms away.
        tokio::time::sleep(FLUSH_INTERVAL + Duration::from_millis(300)).await;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(300);
        stop.send(Some(deadline)).unwrap();
        tokio::time::timeout(Duration::from_secs(2), writer)
            .await
            .expect("writer stops by its deadline")
            .unwrap();
        let finished = tokio::time::Instant::now();
        assert!(finished < deadline + Duration::from_millis(200));
        assert!(finished - started < FLUSH_INTERVAL + Duration::from_secs(1));
        assert_eq!(queue.queued_sessions(), 1, "nothing was committed");
    }

    // ---- SQL against a disposable PostgreSQL ---------------------------------

    /// Session-local copies of the two recorder tables, with migration 063's
    /// exact definitions and constraints.
    fn temp_tables_sql() -> String {
        let migration = include_str!("../../schema/migrations/063_mempool_waits.sql");
        migration
            .split(";\n")
            .map(str::trim)
            .filter(|s| {
                s.starts_with("CREATE TABLE IF NOT EXISTS public.mempool_observer_sessions")
                    || s.starts_with("CREATE TABLE IF NOT EXISTS public.mempool_receipts")
            })
            .map(|s| format!("{};", s.replacen("public.", "pg_temp.", 1)))
            .collect::<Vec<_>>()
            .join("\n")
    }

    async fn test_sink(observer: &str) -> Sink {
        let url = std::env::var("DATABASE_URL").expect("disposable DATABASE_URL required");
        let tables = temp_tables_sql();
        assert_eq!(tables.matches("CREATE TABLE").count(), 2);
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .after_connect(move |conn, _| {
                let tables = tables.clone();
                Box::pin(async move {
                    sqlx::Executor::execute(conn, tables.as_str())
                        .await
                        .map(|_| ())
                })
            })
            .connect(&url)
            .await
            .unwrap();
        Sink {
            pool,
            observer: observer.into(),
            network: "mainnet".into(),
        }
    }

    #[derive(Debug, PartialEq)]
    struct Row {
        first_ms: i64,
        source: String,
        session_id: String,
        tip: Option<i64>,
        count: Option<i32>,
        removed_ms: Option<i64>,
        removal: Option<String>,
    }

    type RowTuple = (
        i64,
        String,
        String,
        Option<i64>,
        Option<i32>,
        Option<i64>,
        Option<String>,
    );

    async fn row(sink: &Sink, txid: &str) -> Option<Row> {
        sqlx::query_as::<_, RowTuple>(
            "SELECT (extract(epoch FROM first_received_at) * 1000)::bigint, source, session_id, arrival_tip_height, mempool_count, (extract(epoch FROM removed_at) * 1000)::bigint, removal FROM mempool_receipts WHERE observer = $1 AND txid = $2",
        )
        .bind(&sink.observer)
        .bind(txid)
        .fetch_optional(&sink.pool)
        .await
        .unwrap()
        .map(|r| Row {
            first_ms: r.0,
            source: r.1,
            session_id: r.2,
            tip: r.3,
            count: r.4,
            removed_ms: r.5,
            removal: r.6,
        })
    }

    async fn session_row(sink: &Sink, id: &str) -> (i64, i64, Option<i64>, Option<String>, i32) {
        sqlx::query_as(
            "SELECT (extract(epoch FROM started_at) * 1000)::bigint, (extract(epoch FROM heartbeat_at) * 1000)::bigint, (extract(epoch FROM ended_at) * 1000)::bigint, end_reason, snapshot_count FROM mempool_observer_sessions WHERE observer = $1 AND session_id = $2",
        )
        .bind(&sink.observer)
        .bind(id)
        .fetch_one(&sink.pool)
        .await
        .unwrap()
    }

    async fn session_count(sink: &Sink) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM mempool_observer_sessions WHERE observer = $1")
            .bind(&sink.observer)
            .fetch_one(&sink.pool)
            .await
            .unwrap()
    }

    fn push(queue: &Queue, ops: Vec<(String, Op)>) {
        for (txid, op) in ops {
            queue.push_op(txid, op).unwrap();
        }
    }

    const T0: i64 = 1_800_000_000_000;

    #[tokio::test]
    async fn upsert_sql_applies_the_merge_rules() {
        let sink = test_sink("local-node").await;
        let queue = Arc::new(Queue::new(1_000));
        let mut writer = Writer::new(sink, queue.clone());
        let (a, b, c, d, e) = (txid(0xa), txid(0xb), txid(0xc), txid(0xd), txid(0xe));

        // Session 1: snapshot a, stream b, c; c mined; d removal for an unknown tx.
        queue
            .push_session(
                "s1".into(),
                T0,
                1,
                vec![(a.clone(), add(T0, Source::Snapshot))],
            )
            .unwrap();
        push(
            &queue,
            vec![
                (b.clone(), add(T0 + 10, Source::Stream)),
                (c.clone(), add(T0 + 20, Source::Stream)),
                (c.clone(), mined(T0 + 30)),
                (d.clone(), mined(T0 + 40)),
            ],
        );
        queue.push_control(Msg::Tick { at_ms: T0 + 50 });
        writer.flush().await.unwrap();
        assert!(queue.is_idle());
        assert_eq!(row(&writer.sink, &d).await, None);
        let rc = row(&writer.sink, &c).await.unwrap();
        assert_eq!(
            (rc.first_ms, rc.removed_ms, rc.removal.as_deref()),
            (T0 + 20, Some(T0 + 30), Some("mined"))
        );
        assert_eq!(
            session_row(&writer.sink, "s1").await,
            (T0, T0 + 50, None, None, 1)
        );

        // Session 1 continues: a later stream ADDED for snapshot tx a keeps the
        // snapshot; c is back after a reorg; a later batch's removal of b.
        push(
            &queue,
            vec![
                (a.clone(), add(T0 + 60, Source::Stream)),
                (c.clone(), add(T0 + 70, Source::Stream)),
                (b.clone(), mined(T0 + 80)),
            ],
        );
        queue.push_control(Msg::Tick { at_ms: T0 + 90 });
        queue.push_control(Msg::End {
            at_ms: T0 + 85,
            reason: END_STREAM_ERROR,
        });
        // Session 2 reconnects: snapshot of b (removed) and c, stream e.
        queue
            .push_session(
                "s2".into(),
                T0 + 1_000,
                2,
                vec![
                    (b.clone(), add(T0 + 1_000, Source::Snapshot)),
                    (c.clone(), add(T0 + 1_000, Source::Snapshot)),
                ],
            )
            .unwrap();
        push(&queue, vec![(e.clone(), add(T0 + 1_010, Source::Stream))]);
        writer.flush().await.unwrap();

        let ra = row(&writer.sink, &a).await.unwrap();
        assert_eq!((ra.first_ms, ra.source.as_str()), (T0, "snapshot"));
        assert_eq!(ra.session_id, "s1");
        let rb = row(&writer.sink, &b).await.unwrap();
        // A snapshot never downgrades a stream receipt or moves it later, and
        // its reappearance after a removal clears the removal.
        assert_eq!((rb.first_ms, rb.source.as_str()), (T0 + 10, "stream"));
        assert_eq!((rb.removed_ms, rb.removal), (None, None));
        let rc = row(&writer.sink, &c).await.unwrap();
        assert_eq!((rc.first_ms, rc.source.as_str()), (T0 + 20, "stream"));
        assert_eq!((rc.removed_ms, rc.removal), (None, None));
        let re = row(&writer.sink, &e).await.unwrap();
        assert_eq!((re.session_id.as_str(), re.count), ("s2", Some(1)));
        assert_eq!(
            session_row(&writer.sink, "s1").await,
            (T0, T0 + 90, Some(T0 + 85), Some(END_STREAM_ERROR.into()), 1)
        );
        assert_eq!(
            session_row(&writer.sink, "s2").await,
            (T0 + 1_000, T0 + 1_000, None, None, 2)
        );

        // An earlier stream receipt (e.g. after a clock correction) replaces a
        // snapshot with all of its arrival fields.
        let earlier = Arrival {
            at_ms: T0 - 5,
            source: Source::Stream,
            tip_height: Some(99),
            mempool_count: Some(4),
        };
        push(&queue, vec![(a.clone(), Op::Add(earlier))]);
        // Idle flushes still advance the heartbeat.
        queue.push_control(Msg::Tick { at_ms: T0 + 3_000 });
        writer.flush().await.unwrap();
        let ra = row(&writer.sink, &a).await.unwrap();
        assert_eq!(
            ra,
            Row {
                first_ms: T0 - 5,
                source: "stream".into(),
                session_id: "s2".into(),
                tip: Some(99),
                count: Some(4),
                removed_ms: None,
                removal: None,
            }
        );
        assert_eq!(session_row(&writer.sink, "s2").await.1, T0 + 3_000);

        // Shutdown ends the session; a repeated end never moves it.
        queue.push_control(Msg::End {
            at_ms: T0 + 4_000,
            reason: END_SHUTDOWN,
        });
        writer.flush().await.unwrap();
        assert!(writer.current.is_none());
        let s2 = session_row(&writer.sink, "s2").await;
        assert_eq!(
            (s2.2, s2.3.as_deref()),
            (Some(T0 + 4_000), Some(END_SHUTDOWN))
        );
    }

    #[tokio::test]
    async fn rewriting_a_batch_after_a_lost_acknowledgement_changes_nothing() {
        let sink = test_sink("local-node").await;
        let msgs = vec![
            Msg::Start {
                session_id: "r".into(),
                started_at_ms: T0,
                snapshot_count: 1,
                ops: vec![(txid(1), add(T0, Source::Snapshot))],
            },
            Msg::Op {
                txid: txid(2),
                op: add(T0 + 1, Source::Stream),
            },
            Msg::Op {
                txid: txid(2),
                op: mined(T0 + 2),
            },
            Msg::Op {
                txid: txid(2),
                op: add(T0 + 3, Source::Stream),
            },
            Msg::Op {
                txid: txid(1),
                op: mined(T0 + 4),
            },
            Msg::Tick { at_ms: T0 + 5 },
        ];
        let statements: Vec<StatementParams> = build_segments(&msgs, &mut None)
            .iter()
            .flat_map(segment_statements)
            .collect();
        sink.write(&statements).await.unwrap();
        let before = (
            row(&sink, &txid(1)).await,
            row(&sink, &txid(2)).await,
            session_row(&sink, "r").await,
        );
        sink.write(&statements).await.unwrap();
        let after = (
            row(&sink, &txid(1)).await,
            row(&sink, &txid(2)).await,
            session_row(&sink, "r").await,
        );
        assert_eq!(before, after);
        let r2 = after.1.unwrap();
        assert_eq!((r2.first_ms, r2.removed_ms), (T0 + 1, None));
        assert_eq!(after.0.unwrap().removal.as_deref(), Some("mined"));
    }

    #[tokio::test]
    async fn failed_writes_keep_the_batch_and_never_advance_the_heartbeat() {
        let sink = test_sink("local-node").await;
        let queue = Arc::new(Queue::new(10));
        let mut writer = Writer::new(sink, queue.clone());
        queue.push_session("f".into(), T0, 0, Vec::new()).unwrap();
        queue.push_control(Msg::Tick { at_ms: T0 + 1 });
        writer.flush().await.unwrap();
        // A receipt with a malformed txid violates the table's CHECK: the
        // whole statement, heartbeat included, must roll back.
        queue
            .push_op("not-a-txid".into(), add(T0 + 2, Source::Stream))
            .unwrap();
        queue.push_control(Msg::Tick { at_ms: T0 + 3 });
        assert!(writer.flush().await.is_err());
        assert_eq!(queue.uncommitted(), 1);
        assert_eq!(writer.pending.len(), 2);
        assert_eq!(session_row(&writer.sink, "f").await.1, T0 + 1);
    }

    #[tokio::test]
    async fn a_backlog_commits_in_ordered_prefixes_and_keeps_only_the_failed_suffix() {
        let sink = test_sink("backlog").await;
        let queue = Arc::new(Queue::new(1_000));
        let mut writer = Writer::new(sink, queue.clone());
        writer.chunk = 3;
        // Many short reconnect sessions queued during an outage.
        for i in 0..20i64 {
            let at = T0 + i * 1_000;
            queue
                .push_session(
                    format!("b{i}"),
                    at,
                    1,
                    vec![(txid(i as u8), add(at, Source::Snapshot))],
                )
                .unwrap();
            queue.push_control(Msg::Tick { at_ms: at + 500 });
            queue.push_control(Msg::End {
                at_ms: at + 600,
                reason: END_STREAM_ERROR,
            });
        }
        // Session 20 holds a receipt that can never be written.
        let bad_at = T0 + 20_000;
        queue
            .push_session("b20".into(), bad_at, 0, Vec::new())
            .unwrap();
        queue.push_control(Msg::Tick { at_ms: bad_at + 1 });
        queue
            .push_op("not-a-txid".into(), add(bad_at + 2, Source::Stream))
            .unwrap();
        queue.push_control(Msg::Tick { at_ms: bad_at + 3 });
        assert_eq!(queue.queued_sessions(), 21);

        // Retries shrink the prefix until only the failing receipt is left.
        for _ in 0..20 {
            assert!(writer.flush().await.is_err());
        }
        assert_eq!(writer.chunk, 1);
        // Every earlier session committed with its own heartbeat and end.
        assert_eq!(session_count(&writer.sink).await, 21);
        for i in [0i64, 7, 19] {
            let at = T0 + i * 1_000;
            assert_eq!(
                session_row(&writer.sink, &format!("b{i}")).await,
                (
                    at,
                    at + 500,
                    Some(at + 600),
                    Some(END_STREAM_ERROR.into()),
                    1
                )
            );
            assert!(row(&writer.sink, &txid(i as u8)).await.is_some());
        }
        // The failing session's start and first tick committed; its heartbeat
        // never passes the receipt that failed.
        assert_eq!(session_row(&writer.sink, "b20").await.1, bad_at + 1);
        assert_eq!(queue.queued_sessions(), 0);
        assert_eq!(queue.uncommitted(), 1);
        assert_eq!(
            writer.pending,
            vec![
                Msg::Op {
                    txid: "not-a-txid".into(),
                    op: add(bad_at + 2, Source::Stream)
                },
                Msg::Tick { at_ms: bad_at + 3 }
            ]
        );
        assert_eq!(writer.current.as_ref().unwrap().session_id, "b20");
    }
}
