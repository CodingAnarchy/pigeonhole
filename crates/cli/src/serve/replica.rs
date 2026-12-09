//! Replication between servers (#1436, ICR 0112's amendment).
//!
//! **The primary's side** is `Replication.Follow`: the primary's durable feed of every table
//! from a replica's token, as batches of encoded events (`pigeonhole`'s hidden
//! `ReplicatedEvent` encoding, opaque here). Each follower reads on a thread of its own, under
//! a `--max-streams` slot, so a replica catching up never holds a runtime worker.
//!
//! **The replica's side** is `phdb serve --replica-of`: a task that bootstraps the database
//! from the primary's `Admin.BackupDownload` (with `replica`), then follows it. Events are
//! applied in runs: a run is applied when a catalog change arrives (it applies on its own,
//! between runs), when it reaches `--replica-run` events or [`RUN_BYTES`], or when no further
//! message is ready, so a caught-up replica applies each message at once and a loaded one
//! amortizes one `GroupSync` over a run. Each apply stores the primary's token with what it
//! applied, so a reconnect, a restart or an apply error resumes exactly where the last apply
//! ended. A token the primary no longer keeps, or another database at the URL, bootstraps
//! again into a side file while the old copy keeps serving, then swaps it in.

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures_core::Stream;
use pigeonhole::replication::ReplicatedEvent;
use pigeonhole::{FeedToken, Pigeonhole};
use sha2::Digest;
use tokio::sync::{OwnedSemaphorePermit, mpsc, watch};

use super::Shared;
use super::errors::ApiError;
use super::proto;
use super::service::{FOLLOW, Metrics, Service};

/// A `Follow` message's events, at most.
const FOLLOW_EVENTS: usize = 256;

/// A `Follow` message's bytes, about: a message is cut once its events pass this.
const FOLLOW_BYTES: usize = 1 << 20;

/// How long a quiet `Follow` waits before it sends a message with no events, so the replica
/// sees the primary's frontier move and knows it is caught up.
const QUIET: Duration = Duration::from_secs(1);

/// A replica's run, in bytes at most (with `--replica-run` events at most).
pub(crate) const RUN_BYTES: usize = 8 << 20;

/// The default `--replica-run`.
pub(crate) const RUN_EVENTS: usize = 256;

/// At `replica_acks` 0, the events a cluster replica copy gathers before it applies a run
/// with no further message ready, unless the run's first event is [`COALESCE_WAIT`] old.
/// Each apply is a cross-shard `GroupSync` on the shard threads the copy shares with the
/// node's own partitions: applied as each message arrived, a loaded copy made thousands of
/// small applies a second, whose thread hops and syncs were the owner's p99 at a fixed load
/// (cli692's item 3 on #2267: about 3 → 10 ms at l k0). 128 and [`COALESCE_WAIT`]'s 2 ms
/// were the box A/B's best: l k0's p99 back to about 3 ms and t256 k0 within 1% of before
/// #2293 (64 and 1 ms got about half the p99 back).
const COALESCE_EVENTS: usize = 128;

thread_local! {
    /// Set on a replica loop's own thread ([`Replica::start`]): its applies run inline.
    static OWN_THREAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// At `replica_acks` 0, the longest a cluster replica copy holds a run for more events (see
/// [`COALESCE_EVENTS`]): how much staler the copy may be than it would have been.
const COALESCE_WAIT: Duration = Duration::from_millis(2);

/// [`COALESCE_EVENTS`] and [`COALESCE_WAIT`] (or the tests' [`COALESCE`]) for a copy on
/// `node`.
fn coalesce(node: &super::cluster::Node) -> (usize, Duration) {
    #[cfg(test)]
    if let Some((_, most, wait)) = COALESCE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .find(|(d, _, _)| node.dir() == d)
    {
        return (*most, *wait);
    }
    #[cfg(not(test))]
    let _ = node;
    (COALESCE_EVENTS, COALESCE_WAIT)
}

/// Until when a run of `events` events, the first of which arrived `since`, is held for more
/// at `now`, given `most` events and a `wait`: `None` applies it now.
fn held_until(
    events: usize,
    since: Instant,
    now: Instant,
    most: usize,
    wait: Duration,
) -> Option<Instant> {
    let until = since + wait;
    (events < most && now < until).then_some(until)
}

/// At `replica_acks` ≥ 1 (D335 C1), a run is held for more only while it pays: the copy's
/// last run was smaller than [`SMALL_RUN`] (so its applies and acknowledgements are many
/// and small, each a cross-shard commit and an ack frame on a CPU-bound node), and this
/// message came within `wait` of the one before it (writes arrive faster than the hold).
/// Then as [`held_until`]: up to `most` events or `wait` from the run's first. A copy at low
/// load, or one already applying large runs, applies at once, as before C1 (simp724's
/// amendment 3 on the joint note: a rate guard, not an idle one).
fn ack_held_until(
    last_run: usize,
    gap: Option<Duration>,
    events: usize,
    since: Instant,
    now: Instant,
    most: usize,
    wait: Duration,
) -> Option<Instant> {
    if wait.is_zero() || last_run >= SMALL_RUN || gap.is_none_or(|g| g >= wait) {
        return None;
    }
    held_until(events, since, now, most, wait)
}

/// The run below which a copy at `replica_acks` ≥ 1 counts its applies as small
/// ([`ack_held_until`]).
const SMALL_RUN: usize = 16;

/// The request header a client sends with a read on a replica to see its own writes (#1577):
/// the seqno of its commit on the primary (`CommitInfo.seqno`, decimal). The replica waits,
/// up to the request's deadline, until it has applied the primary's commits through it. A
/// server that isn't a replica ignores it.
pub(crate) const MIN_PRIMARY_SEQNO: &str = "x-pigeonhole-min-primary-seqno";

/// When a read's wait for its primary seqno ends: one instant for the whole request, from
/// its arrival, so the budget wait and this one share a bound (cli692's R1 on #1594).
#[derive(Clone, Copy, Debug)]
pub(crate) struct ReadDeadline {
    pub(crate) at: Instant,
    /// The client's own deadline set it (gRPC's `grpc-timeout`, shorter than the server's
    /// request timeout): its end answers `DeadlineExceeded`, as the budget wait does.
    pub(crate) client: bool,
}

impl ReadDeadline {
    /// From a request that arrived at `arrived`, with the server's `limit` and the client's
    /// own deadline, if it set one.
    pub(crate) fn new(arrived: Instant, limit: Duration, client: Option<Duration>) -> Self {
        match client {
            Some(d) if d <= limit => Self {
                at: arrived + d,
                client: true,
            },
            _ => Self {
                at: arrived + limit,
                client: false,
            },
        }
    }
}

/// [`MIN_PRIMARY_SEQNO`]'s value: none without the header, `InvalidArgument` unless it's a
/// decimal `u64`.
pub(crate) fn min_primary_seqno(value: Option<&[u8]>) -> Result<Option<u64>, ApiError> {
    let Some(value) = value else {
        return Ok(None);
    };
    std::str::from_utf8(value)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(Some)
        .ok_or_else(|| {
            ApiError::invalid(format!(
                "{MIN_PRIMARY_SEQNO} is a primary commit's seqno, a decimal number"
            ))
        })
}

/// The request header a client sends with a read on a cluster node to let a replica of the
/// partition serve it (D328): the most staleness it accepts, in milliseconds (decimal). A
/// replica serves it only if it heard from the owner, and had applied everything the owner
/// had then made durable, at most that long ago on its own clock; otherwise the next
/// replica or the owner does. Without it, every read is the owner's.
pub(crate) const READ_REPLICA_MAX_LAG_MS: &str = "x-pigeonhole-read-replica-max-lag-ms";

/// The response header naming what served a read sent with [`READ_REPLICA_MAX_LAG_MS`]:
/// `owner` or `replica` (D328's Q7).
pub(crate) const SERVED_BY: &str = "x-pigeonhole-served-by";

/// The response header with the seqno such a read was served at, in the owner's numbering:
/// a replica's applied seqno after the read, or the owner's visible seqno after it. Sent
/// back as [`MIN_PRIMARY_SEQNO`], it makes the next read at least as new (monotonic reads,
/// D328's Q7).
pub(crate) const SERVED_SEQNO: &str = "x-pigeonhole-served-seqno";

/// [`READ_REPLICA_MAX_LAG_MS`]'s value: none without the header, `InvalidArgument` unless
/// it's a decimal `u64`.
pub(crate) fn read_replica_max_lag(value: Option<&[u8]>) -> Result<Option<u64>, ApiError> {
    let Some(value) = value else {
        return Ok(None);
    };
    std::str::from_utf8(value)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(Some)
        .ok_or_else(|| {
            ApiError::invalid(format!(
                "{READ_REPLICA_MAX_LAG_MS} is the staleness a read accepts, in milliseconds"
            ))
        })
}

/// What served a read that a replica could have (D328): the response's [`SERVED_BY`] and
/// [`SERVED_SEQNO`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Served {
    pub(crate) replica: bool,
    pub(crate) seqno: u64,
}

impl Served {
    /// The two response headers' values.
    pub(crate) fn headers(self) -> [(&'static str, String); 2] {
        [
            (
                SERVED_BY,
                if self.replica { "replica" } else { "owner" }.to_owned(),
            ),
            (SERVED_SEQNO, self.seqno.to_string()),
        ]
    }
}

/// The longest pause between a replica's attempts after an error.
const MAX_BACKOFF: Duration = Duration::from_secs(10);

/// How long a follow must run before the pause after the next error starts short again.
const STEADY: Duration = Duration::from_secs(30);

/// The least a bootstrap waits for the primary's first answer, and between its heartbeats
/// while it writes its copy (#1611): three of the heartbeats it sends every second, however
/// short the stream idle limit (which bounds the waits for the copy's data).
const BEAT_WAIT: Duration = Duration::from_secs(3);

/// Whether an apply's refusal says the replica's tables aren't its primary's (#1853): a
/// commit to a table or family it doesn't have, or a catalog change to one it lacks or
/// already has under another id. Retrying from the stored token refuses again, for ever:
/// only a new bootstrap brings the two back together. The primary's feed delivers every
/// catalog change, so this follows a change its history never recorded: a 1.1.x session's,
/// after a rollback of the primary.
fn diverged(e: &pigeonhole::Error) -> bool {
    matches!(
        e.code(),
        pigeonhole::ErrorCode::TableNotFound
            | pigeonhole::ErrorCode::FamilyNotFound
            | pigeonhole::ErrorCode::TableExists
            | pigeonhole::ErrorCode::FamilyExists
    )
}

/// An apply's refusal as the loop's halt: [`diverged`] bootstraps again, anything else
/// retries.
fn applying(what: &str, e: &pigeonhole::Error) -> Halt {
    if diverged(e) {
        Halt::Expired(format!(
            "{what}: {e}; the replica's tables are no longer its primary's (a schema change \
             the primary's feed didn't record, such as one made while it ran 1.1.x), so it \
             bootstraps again"
        ))
    } else {
        Halt::Failed(format!("{what}: {e}"))
    }
}

// ---- The primary's side: `Replication.Follow` ----

/// A `Follow` stream: batches as the follower's thread reads them, then its error if it
/// failed.
pub(crate) struct FollowBatches {
    rx: mpsc::Receiver<Result<proto::ReplicationBatch, ApiError>>,
    /// A cluster partition's: delivered only while it holds its lease (D328's M1, D326), so
    /// a deposed owner, cut off from the cluster but not from its replica, stops feeding it.
    lease: Option<super::lease::DeliveryLease>,
    /// D335 PR 4b: a `FollowAcked` stream's prepares, which its entry in the partition's
    /// acknowledgements takes ([`ReplicaAcks::attach`](super::acks::ReplicaAcks::attach)).
    prepares: Option<Arc<super::acks::PrepareStream>>,
}

impl std::fmt::Debug for FollowBatches {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FollowBatches")
            .field("leased", &self.lease.is_some())
            .finish_non_exhaustive()
    }
}

impl FollowBatches {
    /// These batches, delivered only while cluster partition `gate`'s lease holds (D328's
    /// M1): they wait while it has had none since it opened, and end with
    /// `PartitionUnavailable` once it lapses or the node can't reach a majority (refused at
    /// once then), as a feed component's events do. The replica takes that as a break: it
    /// reads the map again, and follows P's owner then.
    pub(crate) fn leased(mut self, gate: Arc<super::gate::WriteGate>) -> Result<Self, ApiError> {
        self.lease = Some(super::lease::DeliveryLease::new(gate)?);
        Ok(self)
    }

    /// D335 PR 4b: the stream's prepares, if its feed delivers them.
    pub(crate) fn prepares(&self) -> Option<&super::acks::PrepareStream> {
        self.prepares.as_deref()
    }
}

/// The follower's thread ends the stream itself (its error is its last item), so the lease
/// check has no separate end to wait for, and no take clock: the thread's own idle limit
/// counts from the replica's last take of a message.
struct NoHooks;

impl super::lease::LeaseHooks for NoHooks {
    fn poll_own_end(&mut self, _: &mut Context<'_>) -> Poll<Option<ApiError>> {
        Poll::Pending
    }

    fn took(&self) {}
}

impl Stream for FollowBatches {
    type Item = Result<proto::ReplicationBatch, ApiError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(lease) = self.lease.as_mut()
            && let Some(answer) = lease.before(cx, &mut NoHooks)
        {
            return answer;
        }
        let next = self.rx.poll_recv(cx);
        if let Some(lease) = self.lease.as_mut() {
            lease.after(next.is_pending(), cx);
        }
        next
    }
}

/// Opens the primary's durable feed of every table from `token` and starts its follower's
/// thread. The thread holds `slot` until the stream ends: the replica went away, took no
/// message for `idle`, or the feed failed (its error is the stream's last item).
///
/// Nothing joins the thread. At shutdown it may still hold its feed and a database handle
/// when the server closes the database: that's safe, since the feed then fails (`Closed`)
/// and the thread ends, its send failing or its error unsent (cli692's F1 on #1583).
///
/// D335 PR 4b: with `prepares` (a `FollowAcked` stream, once the cluster adopted
/// `replicated_prepares`), the feed delivers external prepares and aborts too (ICR 0149), and
/// each batch numbers its events (`event_n`). A `FollowAcked` stream opened before that
/// (`adopting`, its partition's table) ends once the cluster adopts it: its copy follows
/// again, with prepares, or no vote could count it.
#[allow(clippy::too_many_arguments)]
pub(crate) fn follow(
    db: &Pigeonhole,
    token: Vec<u8>,
    slot: OwnedSemaphorePermit,
    idle: Duration,
    metrics: Arc<Metrics>,
    placement: Option<Arc<super::placement::Placement>>,
    prepares: Option<Arc<super::acks::PrepareStream>>,
    adopting: Option<Arc<super::acks::ReplicaAcks>>,
) -> Result<FollowBatches, ApiError> {
    if token.is_empty() {
        return Err(ApiError::invalid(
            "Follow needs the token of a replica's bootstrap or of its last apply",
        ));
    }
    let mut feed = db
        .feed()
        .resume(&FeedToken::from_bytes(token))
        .open()
        .map_err(|e| ApiError::from_engine(&e).for_read())?;
    // A replica follows every commit, a range move's feed-silent copy and cleanup too (D331,
    // ICR 0141): always, since only a replica's follower calls Follow. Each crosses as a
    // version 2 event, which a replica built before D331 refuses (its halt is the backstop
    // behind the writer's `range_moves` gate, never something an operator should meet).
    feed.include_silent();
    if prepares.is_some() {
        feed.include_prepares()
            .map_err(|e| ApiError::from_engine(&e).for_read())?;
    }
    let (tx, rx) = mpsc::channel(2);
    let db = db.clone();
    let pumped = prepares.clone();
    std::thread::Builder::new()
        .name("phdb-serve-follow".into())
        .spawn(move || {
            // Off the shards' cores, as the runtime's threads: a replica catching up reads
            // and encodes at full speed (cli692's F1 on #1583).
            if let Some(p) = &placement {
                p.enter();
            }
            let started = Instant::now();
            let outcome = pump(&db, feed, &tx, idle, pumped.as_deref(), adopting.as_deref());
            metrics.count(
                FOLLOW,
                outcome.as_ref().err().map(|e| e.code.as_str()),
                started.elapsed(),
            );
            if let Err(e) = outcome {
                let _ = tx.try_send(Err(e));
            }
            drop(slot);
        })
        .map_err(|e| ApiError::internal(format!("starting a follower's thread: {e}")))?;
    Ok(FollowBatches {
        rx,
        lease: None,
        prepares,
    })
}

/// D335 PR 4b: a prepares stream's numbering (ICR 0149's amendment): the position of each
/// event it delivers, `(s, n)`, with `s` the feed's position after the event and `n` the
/// prepares delivered since `s` was reached. Only a prepare moves `n`; any other event keeps
/// it, or resets it once its `s` moved, so positions only rise and no two prepares share one.
#[derive(Debug, Default)]
struct Numbering {
    s: u64,
    n: u32,
}

impl Numbering {
    /// The `n` of `event`, recording a prepare's position on `stream` and forgetting a
    /// decided or aborted share.
    fn next(&mut self, event: &ReplicatedEvent, stream: &super::acks::PrepareStream) -> u32 {
        let s = event.primary_seqno();
        if s != self.s {
            self.s = s;
            self.n = 0;
        }
        if let Some(p) = event.prepared() {
            self.n += 1;
            stream.assigned(
                p.xid(),
                super::acks::Pos {
                    seqno: s,
                    n: self.n,
                },
            );
        } else if let Some(x) = event.xid() {
            stream.resolved(x);
        } else if let Some(a) = event.aborted() {
            stream.resolved(a.xid());
        }
        self.n
    }
}

/// The follower's loop: a message per batch of events, or per [`QUIET`] with none.
fn pump(
    db: &Pigeonhole,
    mut feed: pigeonhole::Feed,
    tx: &mpsc::Sender<Result<proto::ReplicationBatch, ApiError>>,
    idle: Duration,
    prepares: Option<&super::acks::PrepareStream>,
    adopting: Option<&super::acks::ReplicaAcks>,
) -> Result<(), ApiError> {
    let engine = |e: pigeonhole::Error| ApiError::from_engine(&e).for_read();
    // From the stream's start: the token's position, with no prepare delivered yet.
    let mut numbering = Numbering {
        s: feed.position().seqno(),
        n: 0,
    };
    loop {
        if adopting.is_some_and(super::acks::ReplicaAcks::prepares) {
            return Err(ApiError::unavailable(
                "the cluster adopted replicated_prepares: follow again, to be sent prepares",
            ));
        }
        let mut events = Vec::new();
        let mut event_n = Vec::new();
        let mut bytes = 0;
        let mut caught_up = false;
        if feed.next_event(QUIET).map_err(engine)?.is_some() {
            loop {
                let replicated = feed.replicated().ok_or_else(|| {
                    ApiError::internal("a delivered event has no replicated form")
                })?;
                if let Some(stream) = prepares {
                    event_n.push(numbering.next(&replicated, stream));
                }
                let event = replicated.encode();
                bytes += event.len();
                events.push(event.into());
                if events.len() >= FOLLOW_EVENTS || bytes >= FOLLOW_BYTES {
                    break;
                }
                if feed.try_next_event().map_err(engine)?.is_none() {
                    caught_up = true;
                    break;
                }
            }
        } else {
            caught_up = true;
        }
        // #2385: the stamp is read before the frontier, so every commit durable at the
        // stamp is at or below it. Not at the send: a batch `send_within` holds for room
        // would read fresher by the hold (cli692's read).
        let frontier_cut_us = stamp_now_us(db);
        let batch = proto::ReplicationBatch {
            events,
            // The durable frontier, which this feed can deliver up to, not the visible
            // seqno, which runs ahead of it under `Buffered` (cli692's F5 on #1583).
            primary_seqno: db.replication_frontier(),
            caught_up,
            // The catalog at the feed's position, after these events (#1853 part C2).
            catalog_digest: feed.catalog_digest(),
            event_n,
            frontier_cut_us,
        };
        // #2385 (cli692's (1) on #2392): a batch held for room is cut again before it goes,
        // the stamp first as at the cut, so no stamp counts a hold.
        let recut = |b: &mut proto::ReplicationBatch| {
            b.frontier_cut_us = stamp_now_us(db);
            b.primary_seqno = db.replication_frontier();
        };
        if !send_within(tx, batch, idle, recut)? {
            // The replica went away.
            return Ok(());
        }
    }
}

/// The owner's wall clock in microseconds since the Unix epoch, for a batch's
/// `frontier_cut_us` (#2385); at least 1, as 0 means an owner that doesn't stamp. Under
/// `cfg(test)`, shifted by the step [`STAMP_SKEW`] holds for `db`'s path (an owner whose
/// clock stepped), or 0 under a path in [`UNSTAMPED`].
fn stamp_now_us(db: &Pigeonhole) -> u64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX));
    #[cfg(test)]
    if UNSTAMPED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|d| db.path().starts_with(d))
    {
        return 0;
    }
    #[cfg(test)]
    let now = {
        let skew = STAMP_SKEW
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(d, _)| db.path().starts_with(d))
            .map_or(0, |&(_, s)| s);
        now.saturating_add_signed(skew)
    };
    #[cfg(not(test))]
    let _ = db;
    now.max(1)
}

/// Fault seam (#2385): owners whose database is under a path here stamp their batches
/// shifted by its microseconds, as a wall clock stepped forward (positive) or back.
#[cfg(test)]
pub(crate) static STAMP_SKEW: Mutex<Vec<(PathBuf, i64)>> = Mutex::new(Vec::new());

/// Fault seam (#2385): owners whose database is under a path here send no stamp, as a
/// 1.3.x owner doesn't.
#[cfg(test)]
pub(crate) static UNSTAMPED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// The longest a follower waits between tries while its replica's buffer is full.
const SEND_RETRY: Duration = Duration::from_millis(5);

/// The first wait while the replica's buffer is full; each later one doubles, up to
/// [`SEND_RETRY`]. A replica that keeps up frees room within microseconds, and with
/// acknowledgements (D335) every write in the batch waits out the sleep: a fixed
/// `SEND_RETRY` was most of t256's p99 at `replica_acks` 1 (cli692's k1 profile, #2256).
const SEND_RETRY_FIRST: Duration = Duration::from_micros(50);

/// The wait after `retry`: twice as long, at most [`SEND_RETRY`].
fn next_retry(retry: Duration) -> Duration {
    (retry * 2).min(SEND_RETRY)
}

/// Sends `batch`, waiting at most `idle` for room: `false` if the replica went away,
/// `DeadlineExceeded` if it took nothing for `idle`. On this thread alone, with no runtime
/// call, so it holds while the runtime shuts down (cli692 on #1583: a tokio timer from
/// `Handle::block_on` panics then). It polls only while the replica is slower than the feed.
fn send_within(
    tx: &mpsc::Sender<Result<proto::ReplicationBatch, ApiError>>,
    batch: proto::ReplicationBatch,
    idle: Duration,
    mut recut: impl FnMut(&mut proto::ReplicationBatch),
) -> Result<bool, ApiError> {
    let deadline = Instant::now() + idle;
    let mut item = Ok(batch);
    let mut retry = SEND_RETRY_FIRST;
    loop {
        match tx.try_send(item) {
            Ok(()) => return Ok(true),
            Err(mpsc::error::TrySendError::Closed(_)) => return Ok(false),
            Err(mpsc::error::TrySendError::Full(back)) => {
                if Instant::now() >= deadline {
                    return Err(ApiError::deadline(
                        "the replica took no message for --stream-idle-ms; it resumes from its \
                         token",
                    ));
                }
                item = back;
                std::thread::sleep(retry);
                retry = next_retry(retry);
                if let Ok(b) = &mut item {
                    recut(b);
                }
            }
        }
    }
}

// ---- The replica's side: `phdb serve --replica-of` ----

/// `--replica-of` and its settings.
#[derive(Clone)]
pub(crate) struct ReplicaConfig {
    /// The primary's URL, `http://` or `https://`.
    pub primary: String,
    /// The bearer token the replica sends the primary (feed and admin scope there).
    pub token: Option<String>,
    /// A run's events, at most (`--replica-run`).
    pub run_events: usize,
    /// At `replica_acks` ≥ 1, a cluster copy's hold for more events (D335 C1,
    /// `--cluster-replica-ack-coalesce-us`; [`ack_held_until`]). Zero never holds.
    pub ack_coalesce: Duration,
}

/// Without the token: only whether one is set, so no log or panic message can carry it.
impl std::fmt::Debug for ReplicaConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicaConfig")
            .field("primary", &self.primary)
            .field("token", &self.token.as_ref().map(|_| "<set>"))
            .field("run_events", &self.run_events)
            .field("ack_coalesce", &self.ack_coalesce)
            .finish()
    }
}

/// Where a replica follows from.
#[derive(Debug)]
enum Upstream {
    /// A single node's `--replica-of` URL, with its token ([`ReplicaConfig`]).
    Url,
    /// A cluster partition's owner, as the node's map names it (D328).
    Owner {
        node: std::sync::Weak<super::cluster::Node>,
        partition: String,
    },
}

/// Where a replica's loop is, as `ReplicaInfo.state` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Starting,
    Bootstrapping,
    Following,
    ReBootstrapping,
    /// After an error, which `last_error` gives.
    Retrying,
    /// A promote failed after it stopped the loop.
    Stopped,
    /// A primary now: `Admin.Info` reports no replica.
    Promoted,
}

impl State {
    fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Bootstrapping => "bootstrapping",
            Self::Following => "following",
            Self::ReBootstrapping => "re-bootstrapping",
            Self::Retrying => "retrying",
            Self::Stopped => "stopped",
            Self::Promoted => "promoted",
        }
    }

    /// Whether the replica's copy is still arriving or being swapped in.
    fn copying(self) -> bool {
        matches!(self, Self::Bootstrapping | Self::ReBootstrapping)
    }
}

/// What `Admin.Info` and `/metrics` report.
#[derive(Debug)]
struct Status {
    state: State,
    applied: u64,
    /// D335 PR 4b: the `n` of the last event applied, in the current stream's numbering
    /// (`ReplicationBatch.event_n`): what an acknowledgement's position carries beside
    /// `applied`. 0 at each stream's start, whose numbering is its own.
    applied_n: u32,
    primary_seqno: u64,
    caught_up: bool,
    /// Since when the replica hasn't been caught up (when not).
    behind_since: Instant,
    last_error: String,
    /// While a bootstrap runs, its step and the copy's bytes received (#1595: a bootstrap
    /// that stops says where).
    bootstrap_phase: &'static str,
    bootstrap_bytes: u64,
    /// A cluster replica copy's freshness (D328), on its own clock: when the owner's
    /// frontier was current for the newest message whose `primary_seqno` (the owner's
    /// durable frontier at its send) the copy has applied through, never later than that
    /// message's arrival (its owner's stamp on the stream's [`OwnerClock`], #2385). So the copy then held every commit the owner had made
    /// durable when that message left, whether or not it said `caught_up`, and under
    /// sustained writes it keeps moving (simp724's note on #1974, D330's M2). The owner
    /// sends a message at least once a second while idle, so it ages from the moment the
    /// stream stops.
    fresh_at: Option<Instant>,
    /// Messages not yet applied through: each one's `primary_seqno` and arrival, oldest
    /// first, at most [`PENDING_FRESH`] (an older one dropped only makes `fresh_at` later).
    pending_fresh: std::collections::VecDeque<(u64, Instant)>,
}

/// How many messages' frontiers [`Status::pending_fresh`] keeps.
const PENDING_FRESH: usize = 1024;

impl Status {
    /// A message with the owner's durable frontier `primary_seqno` arrived at `at`.
    fn heard(&mut self, primary_seqno: u64, at: Instant) {
        match self.pending_fresh.back_mut() {
            // The same frontier again (an idle owner's heartbeat): once applied through, the
            // copy is fresh as of this later message (simp724's M1 on #1989).
            Some((seqno, arrived)) if *seqno == primary_seqno => *arrived = at,
            Some(&mut (seqno, _)) if primary_seqno < seqno => {}
            _ => {
                if self.pending_fresh.len() == PENDING_FRESH {
                    self.pending_fresh.pop_front();
                }
                self.pending_fresh.push_back((primary_seqno, at));
            }
        }
        self.settle_fresh();
    }

    /// Moves `fresh_at` to the newest message the copy has applied through.
    fn settle_fresh(&mut self) {
        while let Some(&(seqno, at)) = self.pending_fresh.front() {
            if self.applied < seqno {
                break;
            }
            self.fresh_at = Some(self.fresh_at.map_or(at, |f| f.max(at)));
            self.pending_fresh.pop_front();
        }
    }
}

/// How long [`OwnerClock`]'s samples count toward its offset (#2385).
const OFFSET_WINDOW: Duration = Duration::from_secs(30);

/// How fast [`OwnerClock`]'s offset may rise, in parts per million of the time since it was
/// last set: NTP's maximum slew, so no real offset between two clocks rises faster (#2385).
const OFFSET_RISE_PPM: u64 = 500;

/// A follow stream's estimate of when, on this replica's clock, its owner's stamps
/// (`ReplicationBatch.frontier_cut_us`) were made (#2385, ICR 0112's amendment).
///
/// A batch is fresh as of `stamp + offset`. Each sample is `arrival - stamp`, its arrival
/// taken when the loop gets to the batch, so any delay, in the network, in the replica's
/// runtime or behind an apply, only raises it. The offset is the smallest sample of the
/// last [`OFFSET_WINDOW`], with the batch's own sample counted first, and it rises no faster
/// than [`OFFSET_RISE_PPM`], so a replica starved for a whole window can't raise it either.
/// That makes `stamp + offset` no later than the arrival of the batch, or of any earlier one
/// on the stream, moved forward by its time since at no more than the drift bound: a stall
/// never makes the copy look fresher than its fastest sample says (the ICR's argument).
///
/// One per stream: the owner's clock means nothing across a reconnect, a restart or a
/// failover.
#[derive(Debug)]
struct OwnerClock {
    /// This clock's zero: arrivals and offsets are in microseconds since it.
    base: Instant,
    /// The window's samples that could still be its smallest: `(arrival, sample)`,
    /// arrivals and samples both rising.
    window: std::collections::VecDeque<(Instant, i64)>,
    /// The offset last used, and when.
    offset: Option<(i64, Instant)>,
}

impl OwnerClock {
    fn new(base: Instant) -> Self {
        Self {
            base,
            window: std::collections::VecDeque::new(),
            offset: None,
        }
    }

    /// When the owner's frontier, stamped `stamp` (its wall clock's microseconds), was
    /// current, on this replica's clock, for a batch that arrived at `arrival`: never later
    /// than `arrival`. `None` if that's before this clock's zero by more than an `Instant`
    /// can say.
    fn fresh_at(&mut self, stamp: u64, arrival: Instant) -> Option<Instant> {
        let stamp = i64::try_from(stamp).unwrap_or(i64::MAX);
        let since = arrival.saturating_duration_since(self.base);
        let arrived = i64::try_from(since.as_micros()).unwrap_or(i64::MAX);
        let sample = arrived.saturating_sub(stamp);
        while self.window.back().is_some_and(|&(_, s)| s >= sample) {
            self.window.pop_back();
        }
        self.window.push_back((arrival, sample));
        while self
            .window
            .front()
            .is_some_and(|&(at, _)| arrival.saturating_duration_since(at) > OFFSET_WINDOW)
        {
            self.window.pop_front();
        }
        // This batch's own sample is in the window, so the minimum is at most it.
        let smallest = self.window.front().map_or(sample, |&(_, s)| s);
        let offset = match self.offset {
            Some((last, at)) => {
                let elapsed = arrival.saturating_duration_since(at).as_micros();
                let rise = u64::try_from(elapsed)
                    .unwrap_or(u64::MAX)
                    .saturating_mul(OFFSET_RISE_PPM)
                    / 1_000_000;
                smallest.min(last.saturating_add(i64::try_from(rise).unwrap_or(i64::MAX)))
            }
            None => smallest,
        };
        self.offset = Some((offset, arrival));
        let at = stamp.saturating_add(offset);
        match u64::try_from(at) {
            Ok(after) => self.base.checked_add(Duration::from_micros(after)),
            Err(_) => self
                .base
                .checked_sub(Duration::from_micros(at.unsigned_abs())),
        }
    }
}

/// A cluster node's replica copy's follower, as `Cluster.Status` reports it (D328).
#[derive(Debug, Clone)]
pub(crate) struct CopyStatus {
    pub(crate) state: proto::ReplicaState,
    /// The owner it follows, as last dialled ("" before the first).
    pub(crate) owner: String,
    pub(crate) applied: u64,
    pub(crate) primary_seqno: u64,
    /// Since `fresh_at`; since the follower started before its first.
    pub(crate) lag_ms: u64,
    pub(crate) last_error: String,
}

/// What a replica copy's last error says when its owner's feed is off (S1).
pub(crate) const OWNER_FEED_OFF: &str = "change feed is off";

/// How long a replica copy follows through its owner's `address` once the owner's
/// replication listener failed it (D335), before it tries the listener again.
const LISTENER_RETRY: Duration = Duration::from_secs(30);

/// A replica copy's use of its owner's replication listener (D335).
#[derive(Debug, Default)]
struct ListenerUse {
    /// The listener the last dial went through, until it served: one that never did is put
    /// aside at the next dial, as one that failed is.
    unproven: Option<String>,
    /// The listener put aside, and until when: dials go to the owner's address meanwhile,
    /// at no dial timeout's cost each.
    aside: Option<(String, Instant)>,
    /// The listener a fall back was logged for, until it serves again: logged once.
    logged: Option<String>,
}

impl ListenerUse {
    /// Puts `listener` aside until [`LISTENER_RETRY`] past `now`: whether to log it (the
    /// first time since it last served).
    fn put_aside(&mut self, listener: &str, now: Instant) -> bool {
        self.aside = Some((listener.to_owned(), now + LISTENER_RETRY));
        let log = self.logged.as_deref() != Some(listener);
        if log {
            self.logged = Some(listener.to_owned());
        }
        log
    }

    /// Before a dial at `now`: whether to dial `listener`, and whether it was just put
    /// aside for serving nothing on the last dial through it (to log). Not while it's
    /// aside.
    fn usable(&mut self, listener: &str, now: Instant) -> (bool, bool) {
        let unserved =
            self.unproven.take().as_deref() == Some(listener) && self.put_aside(listener, now);
        let aside = matches!(&self.aside, Some((l, until)) if l == listener && now < *until);
        (!aside, unserved)
    }

    /// A dial went through `listener` (`None`: the owner's address).
    fn dialed(&mut self, listener: Option<&str>) {
        self.unproven = listener.map(str::to_owned);
    }

    /// The last dial served the copy: the listener it went through, if a fall back from it
    /// was logged (to log its end).
    fn served(&mut self) -> Option<String> {
        let listener = self.unproven.take()?;
        if self.logged.as_deref() == Some(listener.as_str()) {
            self.logged = None;
            self.aside = None;
            return Some(listener);
        }
        None
    }
}

/// A replica server's loop and its state.
#[derive(Debug)]
pub(crate) struct Replica {
    config: ReplicaConfig,
    /// Where it follows from.
    upstream: Upstream,
    /// A replica copy's owner as last dialled, its id and address (empty before the first).
    now: Mutex<(String, String)>,
    /// How this copy uses its owner's replication listener (D335).
    listener: Mutex<ListenerUse>,
    /// When it was made: a copy's lag counts from here until it's first fresh.
    started: Instant,
    status: Mutex<Status>,
    /// Set once `Admin.Promote` made the database a primary: writes are taken, and the
    /// replica reports nothing.
    promoted: AtomicBool,
    /// Set while an `Admin.Promote` runs: a second one is refused rather than racing it to
    /// `promote` (cli692's F4 on #1583).
    promoting: AtomicBool,
    stop: watch::Sender<bool>,
    /// Set as the runtime that started the loop shuts down ([`start`](Self::start)): unlike
    /// [`stop`](Self::stop)'s promote or close, nothing that arrived is applied after it, so
    /// no apply starts against a database the server's shutdown is closing (feed1248's Q1 on
    /// #2319). The copy resumes from what it stored, as after any stop.
    shut_down: AtomicBool,
    /// Cuts the loop's pause after a failed follow short (D330 amendment 2): a map that
    /// changes the partition's owner, epoch or history wakes a cluster copy, so it finds the
    /// new owner at once rather than after up to [`MAX_BACKOFF`]. A wake while it follows
    /// skips the next pause.
    wake: tokio::sync::Notify,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// The primary's seqno applied through, as `Status::applied`, for reads waiting on it
    /// (#1577). It goes back to 0 only when a bootstrap swaps another copy in.
    applied: watch::Sender<u64>,
    /// Set when a bootstrap swaps a copy in, cleared by the first catalog digest that
    /// matches the primary's (#1853 part C2). A mismatch while set can't be a schema change
    /// the primary's feed missed (no 1.1.x session runs under a serving primary between a
    /// copy and its batches), so another copy wouldn't fix it: the loop retries instead of
    /// downloading the database again (cli692's S1 on #1878).
    unconfirmed: AtomicBool,
    /// A cluster replica copy's range gate (D331 PR 3): the ranges a move gates on the
    /// partition it copies, from the node's map and the rows its file holds. Never set on a
    /// single node's replica.
    ranges: super::ranges::RangeGate,
}

/// A copy's range rows and its file's visible seqno ([`Replica::arm_ranges`]).
type RangeRows = (Vec<super::ranges::Moved>, Vec<super::ranges::Moved>, u64);

/// The range rows in `db` (D331 PR 3). **Blocking.**
fn range_rows(db: &Pigeonhole) -> Result<RangeRows, String> {
    let rows = (
        super::ranges::read_moved(db)?,
        super::ranges::read_serving(db)?,
        db.visible_seqno(),
    );
    #[cfg(test)]
    ARMED.lock().unwrap_or_else(PoisonError::into_inner).push((
        db.path().to_path_buf(),
        rows.0.len(),
        rows.1.len(),
    ));
    Ok(rows)
}

/// The fault seam: in the tests, a promote of the database at this path fails after the
/// loop stopped, as a failed `Pigeonhole::promote` would.
#[cfg(test)]
pub(crate) static FAIL_PROMOTE: Mutex<Option<PathBuf>> = Mutex::new(None);

/// The tests' seam (simp724's S1 on #2001): a replica copy whose database is under one of
/// these directories applies nothing while it's listed, though it still hears its owner,
/// as a copy that fell behind would: still fresh as of its last apply, until the bound. A
/// promote while it's listed drops what it held unapplied.
#[cfg(test)]
pub(crate) static HOLD_APPLIES: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// The tests' fault seam (D335 PR 4b-2): a replica copy over one of these directories drops
/// every replicated prepare it's sent, as a copy that the share went out to only after a
/// later commit, and whose owner died first, never got it. Its other events apply as ever (a
/// prepare's position is the one before it, so the run still chains).
#[cfg(test)]
pub(crate) static DROP_PREPARES: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// The tests' hold seam (#2281): a replica copy whose database is under one of these
/// directories takes this much longer over each apply, its thread blocked as a slow inline
/// apply blocks it: a copy that applies more slowly than its owner's messages arrive.
#[cfg(test)]
pub(crate) static SLOW_APPLIES: Mutex<Vec<(PathBuf, Duration)>> = Mutex::new(Vec::new());

/// The tests' fault seam: a replica copy on the node over one of these directories finds
/// its owner's stream ended while it waits for the next message, as when the owner's
/// connection drops (the owner died or was cut off). A test rig's stopped node keeps its
/// served streams open while its process lives, so nothing else ends one there.
#[cfg(test)]
pub(crate) static END_STREAM: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// The tests' hold seam (#2379): a replica copy on the node over one of these directories
/// opens no follow while it's listed, each try failing as an unreachable owner's would, so
/// it hears nothing more from its owner (no commit, no durable seqno) until the test lets
/// go. With [`END_STREAM`], a test knows the copy's last-heard position stays put.
#[cfg(test)]
pub(crate) static HOLD_FOLLOWS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// What a held follow's try fails with ([`HOLD_FOLLOWS`]), for a test to wait on.
#[cfg(test)]
pub(crate) const HELD_FOLLOW: &str = "the test's hold on follows";

/// The tests' fault seam (#2358): a replica copy on the node over one of these directories
/// finds its owner's stream ended at the peek after a message's events joined its run, as
/// when the owner's connection drops right after it sent them. [`END_STREAM`] ends it only
/// while the copy waits, when nothing is gathered.
#[cfg(test)]
pub(crate) static END_AT_PEEK: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// The tests' seam: a replica copy on the node over one of these directories gathers runs
/// at `replica_acks` 0 with these events and wait in place of [`COALESCE_EVENTS`] and
/// [`COALESCE_WAIT`].
#[cfg(test)]
pub(crate) static COALESCE: Mutex<Vec<(PathBuf, usize, Duration)>> = Mutex::new(Vec::new());

/// The tests' inspection seam (D335): for each node directory a test lists, what its
/// cluster replica copies did. Only a listed directory records, until the test removes it.
#[cfg(test)]
pub(crate) static WATCHED: Mutex<Vec<Watched>> = Mutex::new(Vec::new());

/// What [`WATCHED`] holds for one node directory.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct Watched {
    pub dir: PathBuf,
    /// Each run applied, by how many events it held: a queued backlog applied as one run.
    pub runs: Vec<usize>,
    /// Each acknowledgement noted, and the seqno of the token the copy's file had stored
    /// when it was (`replicated_seqno`, read from the database, not the loop's status): an
    /// acknowledgement past it would be of writes that aren't durable here (#2342).
    pub acks: Vec<(u64, u64)>,
    /// Whether each run applied inline, on the loop's own thread ([`Replica::start`]).
    pub inline: Vec<bool>,
    /// Whether each run applied on a thread placed as a network worker, by the server's
    /// placement (feed1248's S1 on #2319).
    pub network: Vec<bool>,
    /// Set when the loop on its own thread returned.
    pub ended: bool,
}

/// Records into [`WATCHED`]'s entry for node dir `dir`, if a test listed it.
#[cfg(test)]
fn watched_at(dir: &Path, record: impl FnOnce(&mut Watched)) {
    let mut watched = WATCHED.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(w) = watched.iter_mut().find(|w| w.dir == dir) {
        record(w);
    }
}

/// The tests' inspection seam: the served database's path for each bootstrap that swapped
/// its copy in (a failed attempt isn't one), so a test can tell a follower that resumed from
/// one that bootstrapped again (D328).
#[cfg(test)]
pub(crate) static BOOTSTRAPS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// The tests' inspection seam (#2368): each break a bootstrap's download went on from, with
/// its side file's path and the words `last_error` got. Info shows only the latest, and a
/// later break or the bootstrap's end replaces it between two reads.
#[cfg(test)]
pub(crate) static BOOTSTRAP_BREAKS: Mutex<Vec<(PathBuf, String)>> = Mutex::new(Vec::new());

/// Each dial of a replica copy's follower (D335): its node's cluster directory and the
/// address it followed through, so a test can tell the replication listener from the main
/// one.
#[cfg(test)]
pub(crate) static DIALS: Mutex<Vec<(PathBuf, String)>> = Mutex::new(Vec::new());

/// Each replica copy's range rows as its gate last read them (D331 PR 3): its file's path
/// and how many moved-away and serving rows it held, so a test can tell the rows reached a
/// copy through its follower.
#[cfg(test)]
pub(crate) static ARMED: Mutex<Vec<(PathBuf, usize, usize)>> = Mutex::new(Vec::new());

/// `Admin.Promote`'s answer before the first bootstrap has finished.
fn not_bootstrapped() -> ApiError {
    ApiError::failed_precondition(
        "the replica hasn't finished its bootstrap: there is nothing to promote",
    )
}

/// What a replica's loop serves through: the service whose database it follows into (a
/// single node's, or a cluster node's replica copy, D328), and the idle limit its streams
/// take (`--stream-idle-ms`).
struct On<'a> {
    service: &'a Service,
    idle: Duration,
}

/// Why following stopped.
enum Halt {
    /// `Admin.Promote` or shutdown.
    Stopped,
    /// The primary no longer keeps the replica's position, or is another database: bootstrap
    /// again.
    Expired(String),
    /// Anything else: retry from the stored token after a pause.
    Failed(String),
}

impl Replica {
    pub(crate) fn new(config: ReplicaConfig) -> Arc<Self> {
        Self::with_upstream(config, Upstream::Url)
    }

    /// A cluster node's replica copy of `partition` (D328): it follows the partition's owner
    /// as `node`'s map names it, with the node's cluster token.
    pub(crate) fn of_partition(
        node: &Arc<super::cluster::Node>,
        partition: &str,
        run_events: usize,
        ack_coalesce: Duration,
    ) -> Arc<Self> {
        let config = ReplicaConfig {
            primary: String::new(),
            token: None,
            run_events,
            ack_coalesce,
        };
        Self::with_upstream(
            config,
            Upstream::Owner {
                node: Arc::downgrade(node),
                partition: partition.to_owned(),
            },
        )
    }

    fn with_upstream(config: ReplicaConfig, upstream: Upstream) -> Arc<Self> {
        Arc::new(Self {
            config,
            upstream,
            now: Mutex::new((String::new(), String::new())),
            listener: Mutex::new(ListenerUse::default()),
            started: Instant::now(),
            status: Mutex::new(Status {
                state: State::Starting,
                applied: 0,
                applied_n: 0,
                primary_seqno: 0,
                caught_up: false,
                behind_since: Instant::now(),
                last_error: String::new(),
                bootstrap_phase: "",
                bootstrap_bytes: 0,
                fresh_at: None,
                pending_fresh: std::collections::VecDeque::new(),
            }),
            promoted: AtomicBool::new(false),
            promoting: AtomicBool::new(false),
            unconfirmed: AtomicBool::new(false),
            ranges: super::ranges::RangeGate::default(),
            stop: watch::channel(false).0,
            shut_down: AtomicBool::new(false),
            wake: tokio::sync::Notify::new(),
            task: Mutex::new(None),
            applied: watch::channel(0).0,
        })
    }

    /// The primary's URL.
    pub(crate) fn primary(&self) -> String {
        match &self.upstream {
            Upstream::Url => self.config.primary.clone(),
            Upstream::Owner { partition, .. } => {
                let now = self.now.lock().unwrap_or_else(PoisonError::into_inner);
                if now.0.is_empty() {
                    format!("partition {partition}'s owner")
                } else {
                    format!("node {} at {}", now.0, now.1)
                }
            }
        }
    }

    /// The replica's state while its copy is still arriving or being swapped
    /// (`starting`, `bootstrapping`, `re-bootstrapping`), else `None`: a memory store it
    /// lacks then is `ReplicaBehind`, not `Unavailable` (#1618).
    pub(crate) fn settling(&self) -> Option<&'static str> {
        let state = self.status().state;
        (state == State::Starting || state.copying()).then_some(state.as_str())
    }

    /// Records `error` as the replica's last error (`Admin.Info`), its state as it is: for a
    /// failure after a promote that doesn't fail it (#1618's memory store).
    pub(crate) fn note_error(&self, error: String) {
        self.status().last_error = error;
    }

    /// Whether the server refuses writes: a replica until it is promoted.
    pub(crate) fn refuses_writes(&self) -> bool {
        !self.promoted.load(Ordering::Acquire)
    }

    fn status(&self) -> std::sync::MutexGuard<'_, Status> {
        self.status.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set_state(&self, state: State) {
        self.status().state = state;
    }

    /// A bootstrap's step, and the copy's bytes received so far ("" and 0 once it ends).
    fn set_bootstrap(&self, phase: &'static str, bytes: u64) {
        let mut s = self.status();
        s.bootstrap_phase = phase;
        s.bootstrap_bytes = bytes;
    }

    /// A bootstrap's step, its bytes as they are.
    fn set_bootstrap_phase(&self, phase: &'static str) {
        self.status().bootstrap_phase = phase;
    }

    fn fail(&self, state: State, error: String) {
        let mut s = self.status();
        s.state = state;
        s.last_error = error;
    }

    /// The primary seqno the served engine has applied through: a run's last event's, or a
    /// catalog change's. A read's `x-pigeonhole-min-primary-seqno` is a `CommitInfo.seqno`,
    /// and every one of those names a commit the primary's feed of every table delivers,
    /// a `None` commit's and a cross-shard transaction's included (cli692's Q1 on #1594;
    /// the server tests check both), so the value reaches it without a later commit.
    fn set_applied(&self, applied: u64) {
        let mut s = self.status();
        s.applied = applied;
        s.settle_fresh();
        drop(s);
        self.applied.send_replace(applied);
    }

    /// Waits until the replica has applied the primary's commits through `seqno`, at most
    /// until `deadline` (#1577: read-your-writes on a replica). At the deadline,
    /// `ReplicaBehind` (retry-safe), or `DeadlineExceeded` when the client's own deadline
    /// was the bound, as the budget wait answers (cli692's R1 on #1594); `ReplicaBehind` at
    /// once while a bootstrap runs: a copy being swapped in has nothing to wait on.
    /// Immediate once promoted, a wait already running included: the promotion sends
    /// `u64::MAX` (cli692's R2 and simp724's N2 on #1594).
    pub(crate) async fn wait_applied(
        &self,
        seqno: u64,
        deadline: ReadDeadline,
    ) -> Result<(), ApiError> {
        if !self.refuses_writes() {
            return Ok(());
        }
        let mut rx = self.applied.subscribe();
        if *rx.borrow() >= seqno {
            return Ok(());
        }
        let state = self.status().state;
        if state.copying() {
            return Err(ApiError::replica_behind(format!(
                "this replica is {}: it can't wait for the primary's seqno {seqno}",
                state.as_str()
            )));
        }
        let wait = tokio::time::timeout_at(deadline.at.into(), rx.wait_for(|&a| a >= seqno));
        match wait.await {
            Ok(Ok(_)) => Ok(()),
            _ if deadline.client => Err(ApiError::deadline_exceeded()),
            _ => Err(ApiError::replica_behind(format!(
                "this replica has applied the primary's commits through seqno {}, and was \
                 waiting for {seqno} when the request timed out: retry, or read from the \
                 primary",
                *self.applied.borrow()
            ))),
        }
    }

    /// `Admin.Info`'s section: `None` once promoted.
    pub(crate) fn info(&self) -> Option<proto::ReplicaInfo> {
        if !self.refuses_writes() {
            return None;
        }
        let s = self.status();
        Some(proto::ReplicaInfo {
            primary: self.primary(),
            state: s.state.as_str().to_owned(),
            applied_primary_seqno: s.applied,
            primary_seqno: s.primary_seqno,
            lag_commits: s.primary_seqno.saturating_sub(s.applied),
            lag_ms: self.lag_ms(&s),
            last_error: s.last_error.clone(),
            bootstrap_phase: s.bootstrap_phase.to_owned(),
            bootstrap_bytes: s.bootstrap_bytes,
        })
    }

    /// How far behind it is, in milliseconds. A single node's replica: since it was last
    /// caught up, 0 while it is. A cluster replica copy (D328): since its owner last said it
    /// was caught up (`fresh_at`, since the follower started before the first), so it ages
    /// from the moment its stream stops, as a read's bound needs.
    fn lag_ms(&self, s: &Status) -> u64 {
        let since = match self.upstream {
            Upstream::Owner { .. } => s.fresh_at.unwrap_or(self.started),
            Upstream::Url => {
                if s.caught_up {
                    return 0;
                }
                s.behind_since
            }
        };
        u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// A cluster node's replica copies' `/metrics` gauges (D328), as a single node's replica
    /// reports them, each labelled by its partition.
    pub(crate) fn render_copies(copies: &[(&str, &Self)], out: &mut String) {
        use std::fmt::Write;
        let infos: Vec<(&str, proto::ReplicaInfo)> = copies
            .iter()
            .filter_map(|(id, r)| r.info().map(|i| (*id, i)))
            .collect();
        if infos.is_empty() {
            return;
        }
        type Gauge = fn(&proto::ReplicaInfo) -> String;
        let gauges: [(&str, Gauge); 4] = [
            ("pigeonhole_replica_following", |i| {
                u8::from(i.state == "following").to_string()
            }),
            ("pigeonhole_replica_applied_primary_seqno", |i| {
                i.applied_primary_seqno.to_string()
            }),
            ("pigeonhole_replica_lag_commits", |i| {
                i.lag_commits.to_string()
            }),
            ("pigeonhole_replica_lag_seconds", |i| {
                (i.lag_ms as f64 / 1000.0).to_string()
            }),
        ];
        for (name, value) in gauges {
            let _ = writeln!(out, "# TYPE {name} gauge");
            for (id, info) in &infos {
                let _ = writeln!(
                    out,
                    "{name}{{pigeonhole_partition=\"{id}\"}} {}",
                    value(info)
                );
            }
        }
    }

    /// A cluster replica copy's check of a read's bound (D328): `ReplicaBehind` unless the
    /// copy is fresh within `max_lag_ms` on its own clock, and is following (a copy that
    /// stopped, or is bootstrapping a first copy, serves nothing).
    pub(crate) fn within(&self, max_lag_ms: u64) -> Result<(), ApiError> {
        let s = self.status();
        let lag = self.lag_ms(&s);
        // Not while it bootstraps again: after a new history (a relocate without copy, a
        // restore) the old copy may hold writes the new owner never had, so it isn't a
        // stale prefix of P's history (simp724's M2 on #1989).
        let serves = matches!(s.state, State::Following | State::Retrying) && s.fresh_at.is_some();
        if serves && lag <= max_lag_ms {
            return Ok(());
        }
        Err(ApiError::replica_behind(format!(
            "this replica of partition {} is {lag} ms behind its owner ({}), more than the \
             {max_lag_ms} ms the read allows: the next replica or the owner serves it",
            self.partition().unwrap_or_default(),
            s.state.as_str()
        )))
    }

    /// The copy's range gate (D331 PR 3).
    pub(crate) fn ranges(&self) -> &super::ranges::RangeGate {
        &self.ranges
    }

    /// Derives the copy's range gate again from the node's map and the rows in `db`, the
    /// copy's file: at its open, at each map install, and after a run it applied while the
    /// gate waited for a row. **Blocking.**
    pub(crate) fn arm_ranges(&self, db: &Pigeonhole) -> Result<(), String> {
        self.take_rows(range_rows(db)?);
        Ok(())
    }

    /// [`arm_ranges`](Self::arm_ranges) with the rows read: the moved-away and serving rows
    /// and the file's visible seqno.
    fn take_rows(&self, (moved, serving, visible): RangeRows) {
        let Upstream::Owner { node, partition } = &self.upstream else {
            return;
        };
        let Some(node) = node.upgrade() else {
            return;
        };
        // An older read than the one loaded already changes nothing (simp724's N1).
        if !self.ranges.load_rows_at(moved, serving, visible) {
            return;
        }
        if let Ok(map) = node.get_map() {
            self.ranges.update(&map, partition, visible);
        }
    }

    /// The owner's seqno this copy has applied through, for [`SERVED_SEQNO`].
    pub(crate) fn applied_seqno(&self) -> u64 {
        *self.applied.borrow()
    }

    /// The partition a cluster replica copy follows, `None` for a single node's replica.
    fn partition(&self) -> Option<&str> {
        match &self.upstream {
            Upstream::Owner { partition, .. } => Some(partition),
            Upstream::Url => None,
        }
    }

    /// A cluster replica copy's follower for `Cluster.Status` (D328).
    pub(crate) fn copy_status(&self) -> CopyStatus {
        let s = self.status();
        let state = match s.state {
            State::Starting | State::Bootstrapping | State::ReBootstrapping => {
                proto::ReplicaState::Bootstrapping
            }
            State::Following => proto::ReplicaState::Following,
            State::Retrying if s.last_error.contains(OWNER_FEED_OFF) => {
                proto::ReplicaState::OwnerFeedOff
            }
            State::Retrying => proto::ReplicaState::Behind,
            State::Stopped | State::Promoted => proto::ReplicaState::Stopped,
        };
        CopyStatus {
            state,
            owner: self
                .now
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .0
                .clone(),
            applied: s.applied,
            primary_seqno: s.primary_seqno,
            lag_ms: self.lag_ms(&s),
            last_error: s.last_error.clone(),
        }
    }

    /// The `/metrics` gauges.
    pub(crate) fn render(&self, out: &mut String) {
        use std::fmt::Write;
        let Some(info) = self.info() else { return };
        let following = u8::from(info.state == "following");
        let _ = writeln!(out, "# TYPE pigeonhole_replica_following gauge");
        let _ = writeln!(out, "pigeonhole_replica_following {following}");
        let _ = writeln!(out, "# TYPE pigeonhole_replica_applied_primary_seqno gauge");
        let _ = writeln!(
            out,
            "pigeonhole_replica_applied_primary_seqno {}",
            info.applied_primary_seqno
        );
        let _ = writeln!(out, "# TYPE pigeonhole_replica_lag_commits gauge");
        let _ = writeln!(out, "pigeonhole_replica_lag_commits {}", info.lag_commits);
        let _ = writeln!(out, "# TYPE pigeonhole_replica_lag_seconds gauge");
        let _ = writeln!(
            out,
            "pigeonhole_replica_lag_seconds {}",
            info.lag_ms as f64 / 1000.0
        );
    }

    /// Starts the loop ([`start`](Self::start)), its thread placed as a network worker by
    /// `placement` (the server's, `None` in tests).
    pub(crate) fn spawn(
        self: &Arc<Self>,
        shared: Arc<Shared>,
        placement: Option<Arc<super::placement::Placement>>,
    ) {
        self.start(placement, move |me| async move {
            let on = On {
                service: &shared.router.service,
                idle: shared.limits.stream_idle,
            };
            me.run(&on).await;
        });
    }

    /// Starts the loop ([`start`](Self::start)) for a cluster node's replica copy (D328):
    /// `service` is the copy's, and `idle` the node's `--stream-idle-ms`.
    pub(crate) fn spawn_on(
        self: &Arc<Self>,
        service: Arc<Service>,
        idle: Duration,
        placement: Option<Arc<super::placement::Placement>>,
    ) {
        self.start(placement, move |me| async move {
            let on = On {
                service: &service,
                idle,
            };
            me.run(&on).await;
        });
    }

    /// Runs the loop on a thread of its own with a single-threaded runtime, where each
    /// apply runs inline (D335 item 3 (b)): on the request runtime, an apply's return waited
    /// about 52 µs for a busy worker to take the loop up again (spawn_blocking's wake),
    /// once per apply.
    ///
    /// - **CPUs:** with the server's `placement`, the thread is placed as a request runtime
    ///   worker is, and takes a newer mask a partition's open or close publishes (D317
    ///   ticket 6) as it parks and unparks (feed1248's S1 on #2319). Without one (tests),
    ///   it keeps its creator's.
    /// - **Its connection waits out an apply:** the follow stream's HTTP/2 connection runs on
    ///   this thread, so its frames, window updates and pings aren't read while an apply
    ///   runs. An apply stalled past the owner's keepalive (20 s ping, 20 s timeout) drops
    ///   the stream, and the copy follows again from what it stored.
    /// - **Stopping:** a task on the current runtime stands for the thread. [`stop`] awaits
    ///   that task. That runtime's shutdown drops it, which stops the loop as it did when the
    ///   loop was the task: an apply in flight finishes, and no other starts.
    /// - **Fallback:** a thread that can't start, or a runtime it can't build, leaves the loop
    ///   on the current runtime, applying through its blocking pool.
    /// - **Cost:** one thread per copy, each with its own I/O driver.
    ///
    /// [`stop`]: Self::stop
    fn start<F, Fut>(self: &Arc<Self>, placement: Option<Arc<super::placement::Placement>>, run: F)
    where
        F: FnOnce(Arc<Self>) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        struct StopOnDrop(Arc<Replica>);
        impl Drop for StopOnDrop {
            fn drop(&mut self) {
                self.0.shut_down.store(true, Ordering::Release);
                self.0.stop.send_replace(true);
            }
        }
        // `true` once the loop ran on the thread; `false` hands `run` back to the fallback.
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<bool>();
        let me = Arc::clone(self);
        let run = Arc::new(Mutex::new(Some(run)));
        let on_thread = Arc::clone(&run);
        // The copy's node's dir, read while the node is alive: the loop's end is recorded
        // by it, since the shutdown that ends the loop can drop the node first (#2319's CI).
        #[cfg(test)]
        let watch_dir = self.node_dir();
        let spawned = std::thread::Builder::new()
            .name("phdb-serve-replica".into())
            .spawn(move || {
                let Some(run) = on_thread
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                else {
                    return;
                };
                let mut builder = tokio::runtime::Builder::new_current_thread();
                if let Some(p) = placement {
                    p.enter_network();
                    builder
                        .on_thread_park(super::placement::refresh)
                        .on_thread_unpark(move || p.unpark_network());
                }
                match builder.enable_all().build() {
                    Ok(rt) => {
                        OWN_THREAD.set(true);
                        rt.block_on(run(Arc::clone(&me)));
                        rt.shutdown_background();
                        #[cfg(test)]
                        if let Some(dir) = &watch_dir {
                            watched_at(dir, |w| w.ended = true);
                        }
                        let _ = done_tx.send(true);
                    }
                    Err(e) => {
                        me.status().last_error = format!("starting the replica's runtime: {e}");
                        *on_thread.lock().unwrap_or_else(PoisonError::into_inner) = Some(run);
                        let _ = done_tx.send(false);
                    }
                }
            });
        let task = match spawned {
            Ok(_) => {
                let guard = StopOnDrop(Arc::clone(self));
                let me = Arc::clone(self);
                tokio::spawn(async move {
                    let _guard = guard;
                    if let Ok(false) = done_rx.await {
                        let run = run.lock().unwrap_or_else(PoisonError::into_inner).take();
                        if let Some(run) = run {
                            run(me).await;
                        }
                    }
                })
            }
            Err(e) => {
                self.status().last_error = format!("starting the replica's thread: {e}");
                let me = Arc::clone(self);
                let run = run.lock().unwrap_or_else(PoisonError::into_inner).take();
                tokio::spawn(async move {
                    if let Some(run) = run {
                        run(me).await;
                    }
                })
            }
        };
        *self.task.lock().unwrap_or_else(PoisonError::into_inner) = Some(task);
    }

    /// Cuts a failed follow's pause short and resets its backoff (D330 amendment 2): the
    /// node's map changed the partition's owner, epoch or history.
    pub(crate) fn wake(&self) {
        self.wake.notify_one();
    }

    /// Stops the loop and waits for it: an apply in flight finishes, and what arrived before
    /// the stop is applied.
    pub(crate) async fn stop(&self) {
        self.stop.send_replace(true);
        let task = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            let _ = task.await;
        }
    }

    /// `Admin.Promote`: stops the loop (an apply in flight finishes first), then makes the
    /// database a primary at the last event applied. Returns the primary's token stored with
    /// it.
    pub(crate) async fn promote(&self, db: &Pigeonhole) -> Result<Vec<u8>, ApiError> {
        if !self.refuses_writes() {
            return Err(ApiError::failed_precondition(
                "this server was already promoted",
            ));
        }
        if self.promoting.swap(true, Ordering::AcqRel) {
            return Err(ApiError::failed_precondition(
                "this server is already being promoted",
            ));
        }
        let promoted = self.promote_once(db).await;
        if promoted.is_err() {
            // Another Promote may try again.
            self.promoting.store(false, Ordering::Release);
        }
        promoted
    }

    async fn promote_once(&self, db: &Pigeonhole) -> Result<Vec<u8>, ApiError> {
        // Refused before the loop stops: during the first bootstrap there is nothing to
        // promote, and a stopped loop would leave the replica bootstrapping until a restart
        // (audit120). Once a bootstrap has stored a position, every later copy has one too.
        let check = db.clone();
        let bootstrapped = tokio::task::spawn_blocking(move || check.replicated_seqno())
            .await
            .map_err(|e| ApiError::internal(format!("promote: {e}")))??
            .is_some();
        if !bootstrapped {
            return Err(not_bootstrapped());
        }
        self.stop().await;
        let db = db.clone();
        let token = tokio::task::spawn_blocking(move || -> Result<_, ApiError> {
            if db.replicated_seqno()?.is_none() {
                return Ok(None);
            }
            #[cfg(test)]
            if FAIL_PROMOTE
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_deref()
                == Some(db.path())
            {
                return Err(ApiError::internal("the test's fault in the promote"));
            }
            Ok(Some(db.promote()?))
        })
        .await
        .map_err(|e| ApiError::internal(format!("promote: {e}")))
        .flatten()
        .and_then(|t| t.ok_or_else(not_bootstrapped));
        let token = match token {
            Ok(token) => token,
            Err(e) => {
                // Past the stop, a failed promote leaves a replica that follows nothing:
                // Info and the `following` gauge say so (audit120's S1 on #1801).
                self.fail(State::Stopped, format!("promote failed: {}", e.message));
                return Err(e);
            }
        };
        self.promoted.store(true, Ordering::Release);
        // A primary now: every read waiting for a seqno passes (the loop is stopped, so
        // nothing sets the value again).
        self.applied.send_replace(u64::MAX);
        self.set_state(State::Promoted);
        Ok(token.map(|t| t.as_bytes().to_vec()).unwrap_or_default())
    }

    /// The loop: follow; after an error, pause (doubling, up to [`MAX_BACKOFF`]) and go on
    /// from the stored token; on an expiry, bootstrap again. The pause resets once a follow
    /// has run for [`STEADY`], so an expiry right after a bootstrap (a primary that can't
    /// serve the token it just gave) pauses too rather than downloading back to back.
    async fn run(&self, on: &On<'_>) {
        let mut stop = self.stop.subscribe();
        let mut backoff = Duration::from_millis(100);
        // A side copy a process left when it died mid-bootstrap goes now (#1752): a replica
        // that restarts with a stored token follows from it, so no bootstrap would clear it
        // until the next one. Its failure only leaves the files (every bootstrap clears
        // them first, #1748): Info says why.
        if let Ok(part) = on.service.part()
            && let Err(e) = clear_side(&side_path(part.db.path())).await
        {
            self.status().last_error = e;
        }
        loop {
            if *stop.borrow() {
                return;
            }
            let began = Instant::now();
            let halt = self.follow(on, &mut stop).await;
            if began.elapsed() >= STEADY {
                backoff = Duration::from_millis(100);
            }
            let failed = match halt {
                Halt::Stopped => return,
                // Defensive (#2162 item 3): a stop seen before a bootstrap or a pause ends here.
                // Nothing between follow's selects and here consumes one today, so their own
                // `changed()` would fire; this keeps a stop from being waited out if that
                // changes.
                _ if *stop.borrow() => return,
                Halt::Expired(why) => {
                    self.fail(State::ReBootstrapping, why);
                    match self.bootstrap(on, &mut stop).await {
                        Ok(()) => None,
                        Err(Halt::Stopped) => return,
                        Err(Halt::Expired(e) | Halt::Failed(e)) => Some(e),
                    }
                }
                Halt::Failed(e) => Some(e),
            };
            if let Some(e) = failed {
                self.fail(State::Retrying, e);
            }
            // The same before the pause (defensive, as above).
            if *stop.borrow() {
                return;
            }
            let woken = tokio::select! {
                () = tokio::time::sleep(backoff) => false,
                () = self.wake.notified() => true,
                _ = stop.changed() => return,
            };
            backoff = if woken {
                Duration::from_millis(100)
            } else {
                (backoff * 2).min(MAX_BACKOFF)
            };
        }
    }

    /// A channel to the primary. A cluster node's replica copy (D328) looks its partition's
    /// owner up in the node's map each time, so a break after a move or relocate finds the
    /// new owner, and dials it as the node dials its peers: at its replication listener when
    /// the map names one (D335), and at its address when that can't be reached, which serves
    /// replication too.
    async fn connect(&self) -> Result<tonic::transport::Channel, String> {
        if let Upstream::Owner { node, partition } = &self.upstream {
            let node = node
                .upgrade()
                .ok_or_else(|| "the node is stopping".to_owned())?;
            let (owner, address, replication) = node.owner_dial(partition)?;
            if let Some(listener) = replication
                && self.listener_usable(&owner, &listener, &address)
            {
                match node.peer_channel(&listener).await {
                    Ok(channel) => {
                        self.dialed(&node, &owner, &listener, true);
                        return Ok(channel);
                    }
                    Err(e) => self.listener_failed(&owner, &listener, &address, &e),
                }
            }
            self.dialed(&node, &owner, &address, false);
            return node.peer_channel(&address).await;
        }
        let mut endpoint = tonic::transport::Endpoint::from_shared(self.config.primary.clone())
            .map_err(|e| format!("--replica-of {}: {e}", self.config.primary))?
            .connect_timeout(Duration::from_secs(10))
            .http2_keep_alive_interval(Duration::from_secs(30));
        if self.config.primary.starts_with("https://") {
            endpoint = endpoint
                .tls_config(tonic::transport::ClientTlsConfig::new().with_native_roots())
                .map_err(|e| format!("TLS to {}: {e}", self.config.primary))?;
        }
        endpoint
            .connect()
            .await
            .map_err(|e| format!("connecting to {}: {e}", self.config.primary))
    }

    /// This copy's partition, for a line in the log (empty for `--replica-of`).
    fn partition_name(&self) -> &str {
        match &self.upstream {
            Upstream::Owner { partition, .. } => partition,
            Upstream::Url => "",
        }
    }

    /// Notes the owner a replica copy dials and where: through its replication listener
    /// (`via_listener`, D335) or its address.
    fn dialed(&self, node: &super::cluster::Node, owner: &str, at: &str, via_listener: bool) {
        *self.now.lock().unwrap_or_else(PoisonError::into_inner) =
            (owner.to_owned(), at.to_owned());
        self.listener
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .dialed(via_listener.then_some(at));
        #[cfg(test)]
        DIALS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((node.dir().to_path_buf(), at.to_owned()));
        #[cfg(not(test))]
        let _ = node;
    }

    /// Whether to dial the owner's replication `listener` now (D335): not while it's put
    /// aside. A last dial through it that never served (its follow or download never
    /// answered: a listener at its connection cap, a port another server took) puts it
    /// aside now, as a failed dial does (feed1248 on #2352).
    fn listener_usable(&self, owner: &str, listener: &str, address: &str) -> bool {
        let (usable, unserved) = self
            .listener
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .usable(listener, Instant::now());
        if unserved {
            self.log_fallback(
                owner,
                listener,
                address,
                "it served nothing on the last dial",
            );
        }
        usable
    }

    /// A dial of the owner's replication `listener` failed with `why` (D335): it's put aside,
    /// and this dial and the next ones go to `address`.
    fn listener_failed(&self, owner: &str, listener: &str, address: &str, why: &str) {
        let log = self
            .listener
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .put_aside(listener, Instant::now());
        if log {
            self.log_fallback(owner, listener, address, why);
        }
    }

    /// Logs a fall back from the owner's replication `listener` to its `address`.
    fn log_fallback(&self, owner: &str, listener: &str, address: &str, why: &str) {
        eprintln!(
            "phdb serve: the replica copy of {}: node {owner}'s replication listener at \
             {listener} failed it ({why}): following through its address {address}, and \
             trying the listener again every {} s",
            self.partition_name(),
            LISTENER_RETRY.as_secs()
        );
    }

    /// The dial since served the copy (its follow opened, or its download sent data): a
    /// listener it went through is proven, and a fall back logged for it is over.
    fn listener_served(&self) {
        let ended = self
            .listener
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .served();
        if let Some(listener) = ended {
            let owner = self
                .now
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .0
                .clone();
            eprintln!(
                "phdb serve: the replica copy of {}: following through node {owner}'s \
                 replication listener at {listener} again",
                self.partition_name()
            );
        }
    }

    /// For a replica copy (D328): why its token can't resume, when the map says partition P's
    /// history began after the copy's bootstrap. The copy's identity row is the owner's at
    /// the bootstrap snapshot, at epoch `e_b`, and a feed token taken at `e_b` resumes only
    /// while P's `history_epoch <= e_b` (D317 ticket 6). A copy move keeps `history_epoch`;
    /// a relocate without copy, a restore or a promotion sets it to the new epoch. `None`
    /// for a single node's replica, or when either can't be read (the follow then tries).
    async fn history_moved(&self, db: &pigeonhole::Pigeonhole) -> Option<String> {
        let Upstream::Owner { node, partition } = &self.upstream else {
            return None;
        };
        let history = node.upgrade()?.history_epoch(partition)?;
        let db = db.clone();
        let copy = tokio::task::spawn_blocking(move || crate::serve::cluster::identity::read(&db))
            .await
            .ok()?
            .ok()??
            .epoch;
        (history > copy).then(|| {
            format!(
                "partition {partition}'s history began again at epoch {history}, after this \
                 copy's bootstrap at epoch {copy} (a relocate without copy, or a restore): it \
                 bootstraps again"
            )
        })
    }

    /// `req` with the replica's bearer token: a cluster node's own (its cluster token, id and
    /// map version) for a replica copy (D328).
    fn request<T>(&self, message: T) -> Result<tonic::Request<T>, String> {
        if let Upstream::Owner { node, .. } = &self.upstream {
            let node = node
                .upgrade()
                .ok_or_else(|| "the node is stopping".to_owned())?;
            return node.request(message);
        }
        let mut req = tonic::Request::new(message);
        if let Some(token) = &self.config.token {
            let value = format!("Bearer {token}")
                .parse()
                .map_err(|_| "the replica's token isn't a valid header value".to_owned())?;
            req.metadata_mut().insert("authorization", value);
        }
        Ok(req)
    }

    /// Follows the primary from the stored token (bootstrapping first if there is none)
    /// until it stops.
    async fn follow(&self, on: &On<'_>, stop: &mut watch::Receiver<bool>) -> Halt {
        // The replica's service (a single node's, or a cluster node's replica copy) always
        // serves its database.
        let db = match on.service.part() {
            Ok(p) => p.db.clone(),
            Err(e) => return Halt::Failed(e.message),
        };
        let token = loop {
            let stored = {
                let db = db.clone();
                tokio::task::spawn_blocking(move || {
                    Ok::<_, pigeonhole::Error>((db.replicated_seqno()?, db.replicated_token()?))
                })
                .await
            };
            match stored {
                Ok(Ok((Some(applied), Some(token)))) => {
                    self.set_applied(applied);
                    break token;
                }
                // Not a replica yet: the first bootstrap, then follow from its token. (A
                // replica with no token can't come from `--replica-of`: its bootstrap stores
                // one.)
                // `phdb serve` checked at start that the file was empty or a replica's.
                Ok(Ok(_)) => {
                    self.set_state(State::Bootstrapping);
                    if let Err(halt) = self.bootstrap(on, stop).await {
                        return halt;
                    }
                }
                Ok(Err(e)) => return Halt::Failed(format!("reading the replica's state: {e}")),
                Err(e) => return Halt::Failed(format!("reading the replica's state: {e}")),
            }
        };
        // A replica copy whose partition began another history since its bootstrap (a
        // relocate without copy, a restore): its token can't resume there, and the owner
        // can't say so, as it can't tell which partition another database's token was for.
        if let Some(why) = self.history_moved(&db).await {
            // Its freshness was of the old history's: none until the new copy is followed.
            let mut s = self.status();
            s.fresh_at = None;
            s.pending_fresh.clear();
            drop(s);
            return Halt::Expired(why);
        }
        // A dial to an owner that doesn't answer may take its whole connect timeout: a stop
        // ends it (#2162 item 3). Nothing has happened yet to finish first.
        let connected = tokio::select! {
            c = self.connect() => c,
            _ = stop.changed() => return Halt::Stopped,
        };
        let channel = match connected {
            Ok(c) => c,
            Err(e) => return Halt::Failed(e),
        };
        let mut client = proto::replication_client::ReplicationClient::new(channel)
            .max_decoding_message_size(usize::MAX);
        let request = proto::FollowRequest {
            token: token.as_bytes().to_vec().into(),
        };
        let opened = tokio::select! {
            r = self.open(&mut client, request) => r,
            _ = stop.changed() => return Halt::Stopped,
        };
        let (mut stream, mut acker) = match opened {
            Ok(o) => o,
            Err(halt) => return halt,
        };
        self.listener_served();
        self.set_state(State::Following);
        // D335 PR 4b: this stream numbers its events from its start (ICR 0149's amendment):
        // what the copy holds is acknowledged at the token's position, `n` 0.
        self.status().applied_n = 0;
        // D335 PR 2b: what the copy already holds, at once (its stored token's position,
        // durable), so an owner that reopened, with nothing new to apply here, still learns
        // this replica covers it and can end a fallback without waiting for a write
        // (simp724 on #2256).
        self.ack(&mut acker, &db);
        let mut run = Run::default();
        let mut peeked = None;
        // A run ready to apply, held for more until this instant ([`Replica::hold_until`]), with
        // what the last message said of the owner's frontier, checked once it's applied.
        let mut held: Option<Held> = None;
        // When a read last had to wait: the queue was empty then, so a message read without
        // waiting was made after the one read then. It's stamped with that time, not when
        // the loop got to it after an apply or a stall (#2162 item 1: a stall of D made a
        // copy look D fresher than it was).
        let mut waited_at = Instant::now();
        // #2385: what the copy's freshness takes from a batch. Its owner's stamp, on this
        // stream's estimate of the owner's clock; or, from an owner that doesn't stamp
        // (1.3.x), the end of the wait before the last one. Whatever reaches the copy while
        // it applies is read at the next wait's end, the connection being a task on this
        // thread's runtime, so `waited_at` can be later than it arrived; it can't have been
        // waiting when the wait before ended, or it would have been read then.
        let mut owner_clock = OwnerClock::new(waited_at);
        let mut before_wait = waited_at;
        // Whether the stream has had a batch read after a wait. Until then every sample may
        // be late, by a backlog in the socket, and so may the wait before: the copy's
        // freshness stays where it was (cli692's should-fix on #2392). A batch the owner held
        // for room is cut again before it goes (`send_within`), so no sample counts that
        // hold; at a stream's start the copy waits on an empty pipeline, so its first batch
        // opens this. `caught_up` isn't asked for: under sustained writes it can stay false,
        // which would hold a reconnected copy stale while it's milliseconds behind.
        let mut prompt = false;
        // The stamp (`at`) of the last message with events: D335 C1's hold reads the gap from
        // it to the next one's. A message read after a wait is stamped at that wait's end; one
        // already queued, at the previous wait's end, so its gap reads 0, as fast as it gets:
        // it was sent while the copy was busy, which is the sustained load the hold is for.
        let mut last_at: Option<Instant> = None;
        'follow: loop {
            let queued = peeked.take().or_else(|| ready(&mut stream));
            let waited = queued.is_none();
            let (next, at) = match queued {
                Some(m) => (m, waited_at),
                None => {
                    let m = loop {
                        // D335: an acknowledgement the queue had no room for goes as soon
                        // as it has, while the loop waits for the owner.
                        let room = acker
                            .as_ref()
                            .filter(|a| a.pending.is_some())
                            .map(|a| a.tx.clone());
                        let waiting = room.is_some();
                        let until = held.as_ref().map_or_else(Instant::now, |h| h.until);
                        tokio::select! {
                            m = self.message(&mut stream) => break m,
                            () = tokio::time::sleep_until(until.into()), if held.is_some() => {
                                // Nothing more came in time: the held run applies now.
                                let Some(h) = held.take() else { continue };
                                if let Err(halt) = self.apply_run(&db, &mut run).await {
                                    return halt;
                                }
                                self.ack(&mut acker, &db);
                                if let Err(halt) = self.applied_through(&db, h.caught_up, h.digest)
                                {
                                    return halt;
                                }
                                continue 'follow;
                            }
                            permit = async { room?.reserve_owned().await.ok() }, if waiting => {
                                if let (Some(permit), Some(a)) = (permit, acker.as_mut()) {
                                    a.send(permit);
                                } else if let Some(a) = acker.as_mut() {
                                    // The owner's side ended: the stream's end says why.
                                    a.pending = None;
                                }
                            }
                            _ = stop.changed() => {
                                // Promote or shutdown: what arrived is applied first.
                                return match self.apply_run(&db, &mut run).await {
                                    Ok(()) => Halt::Stopped,
                                    Err(halt) => halt,
                                };
                            }
                        }
                    };
                    before_wait = waited_at;
                    waited_at = Instant::now();
                    (m, waited_at)
                }
            };
            let batch = match next {
                Ok(Some(b)) => b,
                end => {
                    let halt = match end {
                        Err(status) => halt_of(&status),
                        _ => Halt::Failed(format!("{} ended the stream", self.primary())),
                    };
                    // What the copy gathered applies before the stream's end returns: an
                    // owner that died or was fenced leaves this copy, promoted say, with
                    // every write it had received (feed1248's S1 on #2313). Held for more,
                    // or not held because the peek after it found this end (#2358).
                    if !run.events.is_empty() {
                        if let Err(halt) = self.apply_run(&db, &mut run).await {
                            return halt;
                        }
                        self.ack(&mut acker, &db);
                    }
                    return halt;
                }
            };
            prompt |= waited;
            let fresh = if batch.frontier_cut_us == 0 {
                Some(before_wait)
            } else {
                owner_clock.fresh_at(batch.frontier_cut_us, Instant::now())
            }
            .filter(|_| prompt);
            {
                let mut s = self.status();
                s.primary_seqno = s.primary_seqno.max(batch.primary_seqno);
                // None: no prompt batch on the stream yet, or a stamp too far back for an
                // `Instant`. The frontier is left unheard, so the copy only looks staler.
                if let Some(fresh) = fresh {
                    s.heard(batch.primary_seqno, fresh);
                }
            }
            let quiet = batch.events.is_empty();
            let gap = if quiet {
                None
            } else {
                let gap = last_at.map(|l| at.saturating_duration_since(l));
                last_at = Some(at);
                gap
            };
            for (i, bytes) in batch.events.iter().enumerate() {
                // D335 PR 4b: its `n`, 0 on a stream without prepares.
                let n = batch.event_n.get(i).copied().unwrap_or(0);
                let event = match ReplicatedEvent::decode(bytes) {
                    Ok(e) => e,
                    Err(e) => return Halt::Failed(format!("a replicated event: {e}")),
                };
                #[cfg(test)]
                if event.prepared().is_some()
                    && DROP_PREPARES
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .iter()
                        .any(|d| db.path().starts_with(d))
                {
                    continue;
                }
                if event.is_catalog() {
                    // D315: a catalog change applies on its own, between runs.
                    if let Err(halt) = self.apply_run(&db, &mut run).await {
                        return halt;
                    }
                    if let Err(halt) = self.apply_catalog(on, event).await {
                        return halt;
                    }
                    self.status().applied_n = n;
                    self.ack(&mut acker, &db);
                    continue;
                }
                if event.is_range_drop() {
                    // D331: a range drop too, in feed order: every commit before it applied
                    // first, none after it until it's done (perf2's condition).
                    if let Err(halt) = self.apply_run(&db, &mut run).await {
                        return halt;
                    }
                    if let Err(halt) = self.apply_range_drop(on, event).await {
                        return halt;
                    }
                    self.status().applied_n = n;
                    self.ack(&mut acker, &db);
                    continue;
                }
                run.bytes += bytes.len();
                if run.events.is_empty() {
                    run.since = Some(at);
                }
                run.events.push(event);
                run.last_n = n;
                if run.events.len() >= self.config.run_events.max(1) || run.bytes >= RUN_BYTES {
                    if let Err(halt) = self.apply_run(&db, &mut run).await {
                        return halt;
                    }
                    self.ack(&mut acker, &db);
                }
            }
            // The latency bound: no further message ready, so what arrived is applied now.
            // A message already queued joins the run, past the end of an owner's sync group
            // too (D335): a copy behind its owner syncs once for every group queued, not
            // once for each, while nothing waits for a message that hasn't arrived and each
            // acknowledgement still follows the apply that stored it. Cut at each group's
            // end (feed1248's A3), a copy behind applied one group at a time and fell further
            // behind: t256 at `replica_acks` 1 ran at 0.21x its k0 (cli692's k1 profile, #2256).
            // At `replica_acks` 0, a cluster copy holds the run for more, up to
            // `COALESCE_EVENTS` events or `COALESCE_WAIT` (item 3 on #2267).
            held = None;
            if !run.events.is_empty() {
                peeked = self.peek_after_run(&mut stream);
                if peeked.is_none() {
                    match self.hold_until(&run, gap) {
                        Some(until) => {
                            held = Some(Held {
                                until,
                                caught_up: batch.caught_up,
                                digest: batch.catalog_digest,
                            });
                        }
                        None => {
                            if let Err(halt) = self.apply_run(&db, &mut run).await {
                                return halt;
                            }
                            self.ack(&mut acker, &db);
                        }
                    }
                }
            }
            if run.events.is_empty() && peeked.is_none() {
                if let Err(halt) = self.applied_through(&db, batch.caught_up, batch.catalog_digest)
                {
                    return halt;
                }
            } else if held.is_none() && !quiet {
                // More is queued: behind. (A run held for more isn't: it waits on nothing
                // that has arrived.)
                let mut s = self.status();
                if s.caught_up {
                    s.caught_up = false;
                    s.behind_since = Instant::now();
                }
            }
            let mut s = self.status();
            if !s.last_error.is_empty() && s.state == State::Following {
                s.last_error.clear();
            }
        }
    }

    /// Once every event up to a message's end is applied (#1853 part C2): the replica's
    /// catalog must now be its primary's at the same position. A different one is a schema
    /// change the primary's feed never delivered (one made under 1.1.x after a rollback: a
    /// drop, or a create nothing has written to, which no apply refuses), so the replica
    /// bootstraps again. A primary that sends no digest (1.2.x) isn't checked. Then the copy
    /// is caught up if the message said its owner had nothing more, and behind if not.
    fn applied_through(
        &self,
        db: &Pigeonhole,
        caught_up: bool,
        digest: Option<u64>,
    ) -> Result<(), Halt> {
        if let Some(want) = digest {
            let have = db.replication_catalog_digest();
            if have == want {
                self.unconfirmed.store(false, Ordering::Relaxed);
            } else if self.unconfirmed.load(Ordering::Relaxed) {
                // A fresh copy that doesn't match: the two sides' digests disagree for
                // another reason, which a copy won't change (cli692's S1 on #1878). The
                // one exception, a primary rolled back between the copy and its first
                // match, can't be told apart here: a restart starts confirmed, so the
                // message names that way out.
                return Err(Halt::Failed(format!(
                    "the replica's catalog digest {have:016x} isn't its primary's \
                     {want:016x} right after a bootstrap: a copy won't fix it, so it \
                     retries (report this); if the primary was rolled back since this \
                     copy, restart the replica to take a new copy"
                )));
            } else {
                return Err(Halt::Expired(
                    "the replica's tables are no longer its primary's at the same position \
                     (a schema change the primary's feed didn't record, such as one made \
                     while it ran 1.1.x), so it bootstraps again"
                        .to_owned(),
                ));
            }
        }
        let mut s = self.status();
        if caught_up {
            s.caught_up = true;
        } else if s.caught_up {
            s.caught_up = false;
            s.behind_since = Instant::now();
        }
        Ok(())
    }

    /// Opens the follow: `FollowAcked` for a cluster replica copy (D335), with its node id and
    /// partition, then `Follow` if its owner answers UNIMPLEMENTED (an older build). Tried on
    /// every open, never remembered: an owner upgraded at the same address (a rolling
    /// upgrade) takes acknowledgements from its next follow on (feed1248's 2 on #2236). An
    /// older owner costs one refused call per open.
    async fn open(
        &self,
        client: &mut proto::replication_client::ReplicationClient<tonic::transport::Channel>,
        request: proto::FollowRequest,
    ) -> Result<(tonic::Streaming<proto::ReplicationBatch>, Option<Acker>), Halt> {
        #[cfg(test)]
        if let Some(dir) = self.node_dir()
            && HOLD_FOLLOWS
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(&dir)
        {
            return Err(Halt::Failed(HELD_FOLLOW.to_owned()));
        }
        if let Upstream::Owner { node, partition } = &self.upstream
            && let Some(node) = node.upgrade()
        {
            let (tx, rx) = mpsc::channel(ACKS_QUEUED);
            let start = proto::FollowMessage {
                kind: Some(proto::follow_message::Kind::Start(proto::FollowStart {
                    request: Some(request.clone()),
                    node: node.id().to_owned(),
                    partition: partition.clone(),
                })),
            };
            if tx.try_send(start).is_ok() {
                let req = self.request(AckStream(rx)).map_err(Halt::Failed)?;
                match client.follow_acked(req).await {
                    Ok(r) => {
                        let acker = Acker {
                            tx,
                            pending: None,
                            sent: None,
                        };
                        return Ok((r.into_inner(), Some(acker)));
                    }
                    Err(s) if s.code() == tonic::Code::Unimplemented => {}
                    Err(s) => return Err(halt_of(&s)),
                }
            }
        }
        let req = self.request(request).map_err(Halt::Failed)?;
        match client.follow(req).await {
            Ok(r) => Ok((r.into_inner(), None)),
            Err(s) => Err(halt_of(&s)),
        }
    }

    /// D335: acknowledges what the copy applied through, once an apply that stored its
    /// token returned (each is a `GroupSync` commit, so it's durable). Never past it.
    fn ack(&self, acker: &mut Option<Acker>, db: &Pigeonhole) {
        #[cfg(not(test))]
        let _ = db;
        if let Some(a) = acker {
            let applied = self.status().applied;
            if applied > 0 {
                // What the file holds, from the file (#2342): the status's `applied` is the
                // value being checked, so it can't be its own witness.
                #[cfg(test)]
                {
                    let stored = db.replicated_seqno().ok().flatten().unwrap_or(0);
                    self.watched(|w| w.acks.push((applied, stored)));
                }
                let n = self.status().applied_n;
                a.note(super::acks::Pos { seqno: applied, n });
            }
        }
    }

    /// Until when a run ready to apply is held for more, only on a cluster replica copy,
    /// which shares its node's shard threads with the partitions the node owns (item 3 on
    /// #2267); a single node's replica applies at once. At `replica_acks` 0, by
    /// [`COALESCE_EVENTS`] and [`COALESCE_WAIT`]. With acknowledgements, a write waits for
    /// the copy's apply, so only [`ack_held_until`]'s short, load-gated hold (D335 C1). The
    /// map read here may lag the owner's: a change of `replica_acks` costs at most one
    /// [`COALESCE_WAIT`] of acknowledgement delay, never an early one.
    fn hold_until(&self, run: &Run, gap: Option<Duration>) -> Option<Instant> {
        let Upstream::Owner { node, partition } = &self.upstream else {
            return None;
        };
        let node = node.upgrade()?;
        let (most, wait) = coalesce(&node);
        if node.replica_acks(partition)? > 0 {
            // D335 C1: held only while writes come fast and runs are small, for
            // `--cluster-replica-ack-coalesce-us` at most; acknowledged once applied.
            return ack_held_until(
                run.last_applied,
                gap,
                run.events.len(),
                run.since?,
                Instant::now(),
                most,
                self.config.ack_coalesce,
            );
        }
        held_until(run.events.len(), run.since?, Instant::now(), most, wait)
    }

    /// The owner's next message, or the stream's end. In tests, also its end once the
    /// copy's node is listed in [`END_STREAM`].
    async fn message(
        &self,
        stream: &mut tonic::Streaming<proto::ReplicationBatch>,
    ) -> Result<Option<proto::ReplicationBatch>, tonic::Status> {
        #[cfg(test)]
        loop {
            let ended = match &self.upstream {
                Upstream::Owner { node, .. } => node.upgrade().is_some_and(|n| {
                    END_STREAM
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .iter()
                        .any(|d| n.dir() == d)
                }),
                Upstream::Url => false,
            };
            if ended {
                return Ok(None);
            }
            tokio::select! {
                m = stream.message() => return m,
                () = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        }
        #[cfg(not(test))]
        stream.message().await
    }

    /// The peek at the latency bound, with a run gathered: the owner's next message if one is
    /// ready now. In tests, the stream's end once the copy's node is listed in
    /// [`END_AT_PEEK`].
    fn peek_after_run(
        &self,
        stream: &mut tonic::Streaming<proto::ReplicationBatch>,
    ) -> Option<Result<Option<proto::ReplicationBatch>, tonic::Status>> {
        #[cfg(test)]
        if let Upstream::Owner { node, .. } = &self.upstream
            && node.upgrade().is_some_and(|n| {
                END_AT_PEEK
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .iter()
                    .any(|d| n.dir() == d)
            })
        {
            return Some(Ok(None));
        }
        ready(stream)
    }

    /// Records into [`WATCHED`]'s entry for this copy's node, if a test listed it.
    #[cfg(test)]
    fn watched(&self, record: impl FnOnce(&mut Watched)) {
        if let Some(dir) = self.node_dir() {
            watched_at(&dir, record);
        }
    }

    /// The copy's node's dir, while the node is alive (a cluster replica copy only).
    #[cfg(test)]
    fn node_dir(&self) -> Option<PathBuf> {
        let Upstream::Owner { node, .. } = &self.upstream else {
            return None;
        };
        Some(node.upgrade()?.dir().to_owned())
    }

    /// Applies `run` (if any) in one call, with its last event's token. A refusal that says
    /// the replica's tables aren't its primary's ([`diverged`]) bootstraps again.
    async fn apply_run(&self, db: &Pigeonhole, run: &mut Run) -> Result<(), Halt> {
        let Some(last) = run.events.last() else {
            return Ok(());
        };
        #[cfg(test)]
        while HOLD_APPLIES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .any(|d| db.path().starts_with(d))
        {
            // A promote or shutdown while held finds the copy as far as it had applied, as
            // one that fell behind would be (D336: an old owner's tail).
            if *self.stop.borrow() {
                run.events.clear();
                run.bytes = 0;
                run.since = None;
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if self.shut_down.load(Ordering::Acquire) {
            // The starting runtime shut down ([`start`](Self::start)): the server is closing
            // its databases, and this run waits for the copy's next follow.
            run.events.clear();
            run.bytes = 0;
            run.since = None;
            return Ok(());
        }
        let applied = last.primary_seqno();
        let events = std::mem::take(&mut run.events);
        run.bytes = 0;
        run.since = None;
        run.last_applied = events.len();
        #[cfg(test)]
        let seen = events.len();
        let db = db.clone();
        let rearm = self.ranges.pending().then(|| db.clone());
        #[cfg(test)]
        let slow = SLOW_APPLIES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(d, _)| db.path().starts_with(d))
            .map(|(_, d)| *d);
        let apply = move || {
            #[cfg(test)]
            if let Some(d) = slow {
                std::thread::sleep(d);
            }
            let token = events.last().map(|e| e.token().clone());
            match token {
                Some(t) => db.apply_replicated(&events, &t),
                None => Ok(()),
            }
        };
        // On the loop's own thread, inline ([`start`](Self::start)).
        let applied_run = if OWN_THREAD.get() {
            apply()
        } else {
            tokio::task::spawn_blocking(apply)
                .await
                .map_err(|e| Halt::Failed(format!("applying a run: {e}")))?
        };
        applied_run.map_err(|e| applying("applying a run", &e))?;
        // Recorded before the applied seqno is published, so a test that sees the copy
        // applied (`Cluster.Status`, `wait_applied`) also sees the run (#2395's race).
        #[cfg(test)]
        self.watched(|w| {
            w.runs.push(seen);
            w.inline.push(OWN_THREAD.get());
            w.network.push(super::placement::placed_as_network());
        });
        self.status().applied_n = run.last_n;
        self.set_applied(applied);
        // D331 PR 3: a gate waiting for a row (a target's serving row, a source's moved-away
        // one) looks again once the run that may have brought it is in.
        if let Some(db) = rearm {
            let rows = tokio::task::spawn_blocking(move || range_rows(&db))
                .await
                .map_err(|e| Halt::Failed(format!("re-arming the range gate: {e}")))?;
            match rows {
                Ok(rows) => self.take_rows(rows),
                Err(e) => {
                    eprintln!("phdb serve: a replica copy's range gate: {e}; it keeps the last");
                }
            }
        }
        Ok(())
    }

    /// Applies a catalog change, then drops the service's cached table handles: a table
    /// dropped (or dropped and made again) on the primary must not serve from its old one.
    async fn apply_catalog(&self, on: &On<'_>, event: ReplicatedEvent) -> Result<(), Halt> {
        let applied = event.primary_seqno();
        let db = on
            .service
            .part()
            .map_err(|e| Halt::Failed(e.message))?
            .db
            .clone();
        let outcome = tokio::task::spawn_blocking(move || db.apply_catalog(&event, event.token()))
            .await
            .map_err(|e| Halt::Failed(format!("applying a catalog change: {e}")));
        on.service.tables_changed();
        outcome?.map_err(|e| applying("applying a catalog change", &e))?;
        let applied = applied.max(self.status().applied);
        self.set_applied(applied);
        Ok(())
    }

    /// Applies a range drop (D331): the primary's dropped rows go from this copy too, so a
    /// later move of the range back finds nothing of them here.
    async fn apply_range_drop(&self, on: &On<'_>, event: ReplicatedEvent) -> Result<(), Halt> {
        let applied = event.primary_seqno();
        let db = on
            .service
            .part()
            .map_err(|e| Halt::Failed(e.message))?
            .db
            .clone();
        tokio::task::spawn_blocking(move || db.apply_range_drop(&event, event.token()))
            .await
            .map_err(|e| Halt::Failed(format!("applying a range drop: {e}")))?
            .map_err(|e| applying("applying a range drop", &e))?;
        let applied = applied.max(self.status().applied);
        self.set_applied(applied);
        Ok(())
    }

    /// Downloads a bootstrap copy into a side file, makes it a replica at the copy's token,
    /// and swaps it in for the served database. The old copy serves until the swap.
    async fn bootstrap(&self, on: &On<'_>, stop: &mut watch::Receiver<bool>) -> Result<(), Halt> {
        let service = on.service;
        let db = service
            .part()
            .map_err(|e| Halt::Failed(e.message))?
            .db
            .clone();
        let side = side_path(db.path());
        // Every file of an earlier side copy goes first: a bootstrap that failed after its
        // copy's clean close, or a process that died mid-bootstrap, leaves the copy's WAL and
        // feed sidecars (a feed's clean close keeps its WAL), and a fresh copy opened beside
        // them fails, every time, with "WAL segment belongs to another database" (#1748). A
        // stop mid-download leaves a partial side file, which this removes too.
        clear_side(&side).await.map_err(Halt::Failed)?;
        let token = tokio::select! {
            r = self.download(&side, on.idle) => r.map_err(Halt::Failed)?,
            _ = stop.changed() => return Err(Halt::Stopped),
        };
        // From here the served engine may be the new copy, whose applied seqno can be below
        // the old copy's (a primary that itself replaced its file from an older backup), so
        // the value never exceeds what the served engine applied (simp724's N1 on #1594).
        // The follow after the swap reads the copy's own from its stored state.
        self.set_applied(0);
        // Another copy, maybe of another history: the old frontiers name its seqnos.
        self.status().pending_fresh.clear();
        let swap_side = side.clone();
        self.set_bootstrap_phase("opening the copy");
        let opened = tokio::task::spawn_blocking(move || {
            // A small memtable budget: this open only records the token, and the copy has no
            // log to replay (a backup copy is one file). The shared-memory check is then
            // 8 MiB a shard, not the default 64 (#1752): a node short of `/dev/shm` still
            // bootstraps, as the served engine's own region is already held. The shard
            // count stays the copy's (another would end its feed's history), and the swap
            // opens it with the server's own options.
            let copy = Pigeonhole::open(
                &swap_side,
                pigeonhole::Options::default().memtable_budget(8 << 20),
            )?;
            copy.begin_replication(&FeedToken::from_bytes(token))?;
            copy.close()
        })
        .await
        .map_err(|e| e.to_string())
        .and_then(|r| r.map_err(|e| e.to_string()));
        if let Err(e) = opened {
            let _ = clear_side(&side).await;
            return Err(Halt::Failed(format!("bootstrap: {e}")));
        }
        self.set_bootstrap_phase("swapping");
        let swap_side = side.clone();
        // A panic in the swap is a failed swap (#1752): its side files go and the served
        // handle drops what it cached, as for an error, since the swap may have got as far as
        // replacing or closing the engine.
        let swapped = tokio::task::spawn_blocking(move || db.replace_with(&swap_side))
            .await
            .map_err(|e| e.to_string())
            .and_then(|r| r.map_err(|e| e.to_string()));
        // The side file is the database now, or the bootstrap failed: either way its files go
        // (after a failure, its WAL and feed sidecars too: #1748).
        let _ = clear_side(&side).await;
        // The served handle is on the new engine (or closed, if the swap failed late):
        // nothing cached of the old one may serve again.
        service.engine_replaced();
        swapped.map_err(|e| Halt::Failed(format!("bootstrap: {e}")))?;
        #[cfg(test)]
        BOOTSTRAPS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(
                service
                    .part()
                    .map_or_else(|_| PathBuf::new(), |p| p.db.path().to_path_buf()),
            );
        self.unconfirmed.store(true, Ordering::Relaxed);
        let mut s = self.status();
        s.caught_up = false;
        s.behind_since = Instant::now();
        s.last_error.clear();
        // Done: Info shows no bootstrap step. A failed one keeps its last, for the error.
        s.bootstrap_phase = "";
        s.bootstrap_bytes = 0;
        Ok(())
    }

    /// `Admin.BackupDownload` with `replica` into `side`, resumed after a broken stream
    /// ([`download`](super::download::download)), checked against its SHA-256. Returns the
    /// copy's feed token.
    async fn download(&self, side: &Path, idle: Duration) -> Result<Vec<u8>, String> {
        use super::download::{Break, Failed, Step, Waits, admin, download};
        let primary = &self.primary();
        self.set_bootstrap("connecting", 0);
        let first = admin(self.connect().await?);
        let mut sink = SideFile::create(side).await?;
        // The primary answers at once and sends a heartbeat (a chunk with no data) every
        // second while it writes its copy (#1611), so every wait is bounded however long
        // the copy takes: `BEAT_WAIT` (or the idle limit, if longer) for the answer and
        // between heartbeats, the stream idle limit for the copy's data (#1595: a stalled
        // stream used to hold the bootstrap for ever, with nothing in Info).
        let waits = Waits {
            answer: idle.max(BEAT_WAIT),
            data: idle,
        };
        let say = |b: Break<'_>| match b {
            Break::Connect(e) => e.to_owned(),
            Break::NoAnswer(wait) => format!(
                "{primary} sent no bootstrap copy within {} ms",
                wait.as_millis()
            ),
            Break::NoChunk(wait) => format!(
                "no chunk of the bootstrap copy from {primary} within {} ms",
                wait.as_millis()
            ),
            Break::Ended => "the stream ended before the last chunk".to_owned(),
            Break::Status(status) => status.message().to_owned(),
        };
        // A break the download goes on from: `last_error` says why until the next one, or
        // until the bootstrap is done.
        let broke_with = |error: String| {
            #[cfg(test)]
            BOOTSTRAP_BREAKS
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((side.to_path_buf(), error.clone()));
            self.status().last_error = error;
        };
        // Info says where the bootstrap is, and why it's resuming (#1595), while the state
        // stays `bootstrapping`.
        let step = |s: Step<'_>| match s {
            Step::Waiting => self.set_bootstrap("waiting for the primary's copy", 0),
            Step::Data(bytes) => {
                self.listener_served();
                self.set_bootstrap("downloading", bytes);
            }
            Step::Resuming(broke) => {
                broke_with(format!("downloading the bootstrap copy: {broke}"));
            }
            Step::Fresh(why) => broke_with(format!(
                "downloading the bootstrap copy: {why}; starting a fresh copy"
            )),
        };
        let copy = download(
            first,
            || async { self.connect().await.map(admin) },
            |message| self.request(message),
            proto::BackupDownloadRequest {
                fenced_file: None,
                durable: true,
                backup_id: String::new(),
                offset: 0,
                replica: true,
                // A replica copy's: the partition, at its owner (D328).
                partition: match &self.upstream {
                    Upstream::Url => String::new(),
                    Upstream::Owner { partition, .. } => partition.clone(),
                },
            },
            &mut sink,
            waits,
            say,
            step,
        )
        .await
        .map_err(|e| match e {
            Failed::Request(e) => e,
            Failed::Refused(status) => format!("bootstrap from {primary}: {}", status.message()),
            Failed::GaveUp(why) => format!("downloading the bootstrap copy: {why}"),
            Failed::Sink(e) => format!("writing {}: {e}", side.display()),
            Failed::Offset { got, expected } => {
                format!("the bootstrap copy's chunk is at {got}, expected {expected}")
            }
            Failed::TooLong(why) => format!(
                "{primary} sent a chunk of its bootstrap copy over this replica's limit: {why}"
            ),
        })?;
        if sink.hash.finalize().as_slice() != copy.last.sha256.as_ref() {
            return Err("the bootstrap copy's SHA-256 doesn't match".to_owned());
        }
        sink.file
            .sync_all()
            .await
            .map_err(|e| format!("syncing {}: {e}", side.display()))?;
        if copy.feed_token.is_empty() {
            return Err(format!(
                "{primary} sent no feed token with its bootstrap copy"
            ));
        }
        Ok(copy.feed_token.to_vec())
    }
}

/// A bootstrap copy's side file, hashed as it is written.
struct SideFile {
    path: PathBuf,
    file: tokio::fs::File,
    hash: sha2::Sha256,
}

impl SideFile {
    async fn create(path: &Path) -> Result<Self, String> {
        let file = tokio::fs::File::create(path)
            .await
            .map_err(|e| format!("creating {}: {e}", path.display()))?;
        Ok(Self {
            path: path.to_owned(),
            file,
            hash: sha2::Sha256::new(),
        })
    }
}

impl super::download::Sink for SideFile {
    async fn write(&mut self, data: &prost::bytes::Bytes) -> std::io::Result<()> {
        use tokio::io::AsyncWriteExt;
        self.file.write_all(data).await?;
        self.hash.update(data);
        Ok(())
    }

    async fn restart(&mut self) -> std::io::Result<()> {
        self.file = tokio::fs::File::create(&self.path).await?;
        self.hash = sha2::Sha256::new();
        Ok(())
    }
}

/// A run being gathered.
#[derive(Default)]
struct Run {
    events: Vec<ReplicatedEvent>,
    /// D335 PR 4b: the last event's `n` in its stream's numbering.
    last_n: u32,
    bytes: usize,
    /// When its first event arrived.
    since: Option<Instant>,
    /// The events of the run applied last (D335 C1's [`ack_held_until`]).
    last_applied: usize,
}

/// A run ready to apply, held for more: at `replica_acks` 0 by [`COALESCE_EVENTS`] and
/// [`COALESCE_WAIT`], at 1 or more by [`ack_held_until`] (D335 C1).
struct Held {
    /// When it applies if nothing more came.
    until: Instant,
    /// The last message's `caught_up` and `catalog_digest`, for
    /// [`Replica::applied_through`] once it's applied.
    caught_up: bool,
    digest: Option<u64>,
}

/// How many acknowledgements may wait to be sent (D335). A full queue keeps only the
/// newest, sent once there's room: each covers every earlier one.
const ACKS_QUEUED: usize = 64;

/// A `FollowAcked` stream's sending side (D335): the replica's acknowledgements.
struct Acker {
    tx: mpsc::Sender<proto::FollowMessage>,
    /// The newest position not sent yet, for want of room.
    pending: Option<super::acks::Pos>,
    /// The last position sent: the next must be past it.
    sent: Option<super::acks::Pos>,
}

impl Acker {
    fn message(p: super::acks::Pos) -> proto::FollowMessage {
        proto::FollowMessage {
            kind: Some(proto::follow_message::Kind::Ack(proto::Ack {
                position: Some(p.into()),
            })),
        }
    }

    /// Acknowledges `p` now if there's room, else once there is.
    fn note(&mut self, p: super::acks::Pos) {
        if self.sent.is_some_and(|s| s >= p) {
            return;
        }
        match self.tx.try_send(Self::message(p)) {
            Ok(()) => {
                self.sent = Some(p);
                self.pending = None;
            }
            Err(mpsc::error::TrySendError::Full(_)) => self.pending = Some(p),
            // The owner's side ended: the stream's end says why.
            Err(mpsc::error::TrySendError::Closed(_)) => self.pending = None,
        }
    }

    /// Sends the pending acknowledgement into `permit`'s room.
    fn send(&mut self, permit: mpsc::OwnedPermit<proto::FollowMessage>) {
        if let Some(p) = self.pending.take() {
            permit.send(Self::message(p));
            self.sent = Some(p);
        }
    }
}

/// `FollowAcked`'s request stream: the `FollowStart`, then the acknowledgements.
struct AckStream(mpsc::Receiver<proto::FollowMessage>);

impl Stream for AckStream {
    type Item = proto::FollowMessage;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

/// The next message if one is ready now, without waiting.
fn ready(
    stream: &mut tonic::Streaming<proto::ReplicationBatch>,
) -> Option<Result<Option<proto::ReplicationBatch>, tonic::Status>> {
    let waker = std::task::Waker::noop();
    let mut cx = Context::from_waker(waker);
    match Pin::new(stream).poll_next(&mut cx) {
        Poll::Ready(Some(Ok(b))) => Some(Ok(Some(b))),
        Poll::Ready(Some(Err(e))) => Some(Err(e)),
        Poll::Ready(None) => Some(Ok(None)),
        Poll::Pending => None,
    }
}

/// What a `Follow` error means for the replica.
fn halt_of(status: &tonic::Status) -> Halt {
    match status.code() {
        // FeedExpired; or the token is another database's (the primary at the URL changed).
        tonic::Code::OutOfRange | tonic::Code::InvalidArgument => {
            Halt::Expired(status.message().to_owned())
        }
        _ => Halt::Failed(status.message().to_owned()),
    }
}

/// Removes every file of the side copy at `side` (its main file, WAL streams and feed
/// sidecar, as `Pigeonhole::database_files` lists them, ICR 0135), on a blocking thread.
/// Only `<db>.bootstrap`'s set: never the served database's.
async fn clear_side(side: &Path) -> Result<(), String> {
    let side = side.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let files = Pigeonhole::database_files(&side)
            .map_err(|e| format!("listing {}'s files: {e}", side.display()))?;
        for f in files {
            match std::fs::remove_file(&f) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("removing {}: {e}", f.display())),
            }
        }
        Ok(())
    })
    .await
    .map_err(|e| format!("clearing the bootstrap's side copy: {e}"))?
}

/// The bootstrap copy's side file, beside the database.
fn side_path(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".bootstrap");
    path.with_file_name(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// D335 PR 4b (cli692's should-fix on #2375): a stream's numbering, over a real feed of
    /// prepares. Two prepares at one position are (s, 1) and (s, 2); a commit that moves the
    /// position resets n; a share passed over by a later commit is numbered at that commit's
    /// position, never at its own reserved seqno below it; positions only rise; and a
    /// decided commit or an abort forgets the share's position.
    #[test]
    fn a_streams_numbering_counts_prepares_per_position_and_forgets_resolved_shares() {
        use pigeonhole::{Durability, Family, FeedRetention, Options};
        let dir = tempfile::tempdir().unwrap();
        let db = Pigeonhole::open(
            dir.path().join("p.phdb"),
            Options::default()
                .memtable_budget(8 << 20)
                .change_feed(FeedRetention::bytes(1 << 20)),
        )
        .unwrap();
        db.table("t")
            .unwrap()
            .family("f", Family::default())
            .create()
            .unwrap();
        let mut feed = db.feed().open().unwrap();
        feed.include_prepares().unwrap();
        let t = db.table("t").unwrap().open().unwrap();
        let put = |row: &[u8]| {
            let mut txn = db.transaction().unwrap();
            txn.put(&t, row, "f", b"q", b"v");
            txn.commit().unwrap()
        };
        let prepare = |xid: &[u8], row: &[u8]| {
            let mut txn = db.transaction().unwrap();
            txn.put(&t, row, "f", b"q", xid);
            txn.prepare(xid, Durability::GroupSync).unwrap()
        };
        let acks = Arc::new(super::super::acks::ReplicaAcks::default());
        acks.configure(
            super::super::acks::AckConfig {
                k: 1,
                replicas: vec!["r".into()],
                history: 1,
                version: 1,
                timeout: Duration::from_secs(1),
                fallback: false,
                nodes: Vec::new(),
                prepares: true,
            },
            super::super::acks::Head::default,
        );
        let stream = acks.prepare_stream().unwrap();
        let mut numbering = Numbering {
            s: feed.position().seqno(),
            n: 0,
        };
        let mut last = super::super::acks::Pos::default();
        let mut seen = Vec::new();
        // Everything the feed has now, numbered: positions only rise in delivery order, so a
        // copy never acks a position before one the stream gives a prepare it sent later.
        let mut drain = |feed: &mut pigeonhole::Feed| {
            while feed
                .next_event(Duration::from_millis(200))
                .unwrap()
                .is_some()
            {
                let event = feed.replicated().unwrap();
                let n = numbering.next(&event, &stream);
                let pos = super::super::acks::Pos {
                    seqno: event.primary_seqno(),
                    n,
                };
                assert!(pos >= last, "positions only rise: {pos:?} after {last:?}");
                last = pos;
                if let Some(p) = event.prepared() {
                    assert_eq!(stream.position_of(p.xid()), Some(pos));
                    seen.push((p.xid().to_vec(), pos));
                }
            }
        };
        let c1 = put(b"a");
        drain(&mut feed);
        prepare(b"x1", b"b");
        prepare(b"x2", b"c");
        drain(&mut feed);
        // x3's reserved seqno is passed over by c2's commit.
        prepare(b"x3", b"d");
        let c2 = put(b"e");
        drain(&mut feed);
        db.decide(b"x1", true).unwrap().unwrap();
        db.decide(b"x2", false).unwrap().unwrap();
        drain(&mut feed);
        let at = |x: &[u8]| seen.iter().find(|(y, _)| y == x).map(|(_, p)| *p);
        let (p1, p2, p3) = (at(b"x1").unwrap(), at(b"x2").unwrap(), at(b"x3").unwrap());
        // x1 and x2 after c1, at its position, numbered 1 and 2 (each a first send).
        assert_eq!(
            (p1.seqno, p1.n, p2.seqno, p2.n),
            (c1.seqno, 1, c1.seqno, 2),
            "{seen:?}"
        );
        // x3 after them, at c1's position or c2's, whichever went out first.
        assert!(p3 > p2, "{seen:?}");
        assert!(p3.seqno <= c2.seqno, "{seen:?}");
        // x1's decided commit and x2's abort forgot them; x3 is still held.
        assert_eq!(stream.position_of(b"x1"), None);
        assert_eq!(stream.position_of(b"x2"), None);
        assert_eq!(stream.position_of(b"x3"), Some(p3));
    }

    /// D335 (feed1248 and simp724 on #2352): a replication listener that fails a copy is put
    /// aside for [`LISTENER_RETRY`], whether its dial failed or it accepted the connection
    /// and served nothing (a listener at its cap, a port another server took). Logged once
    /// until it serves again, and once when it does.
    #[test]
    fn a_listener_that_failed_the_copy_is_put_aside_and_tried_again_later() {
        let t0 = Instant::now();
        let (l, other) = ("h:1", "h:2");
        let mut u = ListenerUse::default();
        // A dial that served: nothing put aside, nothing logged.
        assert_eq!(u.usable(l, t0), (true, false));
        u.dialed(Some(l));
        assert_eq!(u.served(), None);
        assert_eq!(u.usable(l, t0), (true, false));
        // Accepted, but served nothing before the next dial: aside, logged once.
        u.dialed(Some(l));
        assert_eq!(u.usable(l, t0), (false, true));
        u.dialed(None);
        assert_eq!(u.usable(l, t0 + LISTENER_RETRY / 2), (false, false));
        // Tried again once the wait is over; a failed dial puts it aside again, unlogged.
        let later = t0 + LISTENER_RETRY;
        assert_eq!(u.usable(l, later), (true, false));
        assert!(!u.put_aside(l, later));
        assert_eq!(u.usable(l, later), (false, false));
        // Another listener (the map named a new one): dialed at once.
        assert_eq!(u.usable(other, later), (true, false));
        // Served again: the fall back's end is logged, and a later failure logs again.
        let again = later + LISTENER_RETRY;
        assert_eq!(u.usable(l, again), (true, false));
        u.dialed(Some(l));
        assert_eq!(u.served().as_deref(), Some(l));
        assert_eq!(u.usable(l, again), (true, false));
        assert!(u.put_aside(l, again));
        // A dial through the address proves nothing of the listener.
        let mut fresh = ListenerUse::default();
        fresh.dialed(None);
        assert_eq!(fresh.served(), None);
    }

    #[test]
    fn a_ready_run_is_held_until_its_event_count_or_its_first_events_wait() {
        let t0 = Instant::now();
        let ms = Duration::from_millis;
        let us = Duration::from_micros;
        assert_eq!(held_until(1, t0, t0, 64, ms(1)), Some(t0 + ms(1)));
        // The bound is the first event's: later arrivals don't extend it.
        assert_eq!(
            held_until(63, t0, t0 + us(999), 64, ms(1)),
            Some(t0 + ms(1))
        );
        assert_eq!(held_until(64, t0, t0, 64, ms(1)), None);
        assert_eq!(held_until(200, t0, t0, 64, ms(1)), None);
        assert_eq!(held_until(1, t0, t0 + ms(1), 64, ms(1)), None);
        assert_eq!(held_until(1, t0, t0 + ms(5), 64, ms(1)), None);
        // No wait: never held.
        assert_eq!(held_until(1, t0, t0, 64, Duration::ZERO), None);
    }

    /// D335 C1: at `replica_acks` ≥ 1 a run is held only while the copy's last run was small
    /// and writes come faster than the hold; then for at most the hold from its first event,
    /// or until it has `most` events. Otherwise (a quiet stream, large runs, a first message,
    /// or no hold configured) it applies at once.
    #[test]
    fn an_acked_run_is_held_only_while_runs_are_small_and_writes_come_fast() {
        let t0 = Instant::now();
        let us = Duration::from_micros;
        let w = us(200);
        // Small last run, a message 50 µs after the one before: held until 200 µs past
        // the run's first event.
        assert_eq!(
            ack_held_until(3, Some(us(50)), 2, t0, t0, 128, w),
            Some(t0 + w)
        );
        // Writes slower than the hold: applied at once (no wait for one that won't come).
        assert_eq!(ack_held_until(3, Some(us(300)), 2, t0, t0, 128, w), None);
        // The first message of a stream: no rate seen yet.
        assert_eq!(ack_held_until(3, None, 2, t0, t0, 128, w), None);
        // The last run was large: applies are already amortised.
        assert_eq!(
            ack_held_until(SMALL_RUN, Some(us(50)), 2, t0, t0, 128, w),
            None
        );
        // Full, or its first event's hold passed.
        assert_eq!(ack_held_until(3, Some(us(50)), 128, t0, t0, 128, w), None);
        assert_eq!(ack_held_until(3, Some(us(50)), 2, t0, t0 + w, 128, w), None);
        // No hold configured: never.
        assert_eq!(
            ack_held_until(3, Some(Duration::ZERO), 2, t0, t0, 128, Duration::ZERO),
            None
        );
    }

    #[test]
    fn a_full_buffers_retries_start_short_and_never_wait_past_send_retry() {
        let mut retry = SEND_RETRY_FIRST;
        let mut waits = Vec::new();
        for _ in 0..16 {
            waits.push(retry);
            retry = next_retry(retry);
        }
        assert_eq!(waits[0], Duration::from_micros(50));
        assert!(waits.windows(2).all(|w| w[0] <= w[1]), "{waits:?}");
        assert!(waits.iter().all(|w| *w <= SEND_RETRY), "{waits:?}");
        assert_eq!(waits.last(), Some(&SEND_RETRY), "{waits:?}");

        // A buffer that stays full: the follower gives up at its idle limit, no more than
        // one SEND_RETRY late (plus a busy CI runner's slack).
        let (tx, _rx) = mpsc::channel(1);
        tx.try_send(Ok(proto::ReplicationBatch::default())).unwrap();
        let idle = Duration::from_millis(40);
        let t = Instant::now();
        let e = send_within(&tx, proto::ReplicationBatch::default(), idle, |_| {}).unwrap_err();
        let took = t.elapsed();
        assert_eq!(e.code, "DeadlineExceeded", "{e:?}");
        assert!(took >= idle, "{took:?}");
        assert!(
            took < idle + SEND_RETRY + Duration::from_millis(250),
            "{took:?}"
        );

        // Room made while it waits: the batch goes, cut again after the hold (#2385,
        // cli692's (1) on #2392): its stamp and frontier are from when it went, so no
        // replica's sample counts the hold.
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(Ok(proto::ReplicationBatch::default())).unwrap();
        let begun = Instant::now();
        let taker = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            let first = rx.blocking_recv();
            (first, rx)
        });
        let batch = proto::ReplicationBatch {
            primary_seqno: 7,
            frontier_cut_us: 1,
            caught_up: true,
            ..Default::default()
        };
        let recut = |b: &mut proto::ReplicationBatch| {
            b.frontier_cut_us = u64::try_from(begun.elapsed().as_micros()).unwrap();
            b.primary_seqno = 8;
        };
        let sent = send_within(&tx, batch.clone(), Duration::from_secs(10), recut).unwrap();
        assert!(sent);
        let (first, mut rx) = taker.join().unwrap();
        assert!(first.is_some());
        let went = rx.blocking_recv().unwrap().unwrap();
        assert_eq!(went.primary_seqno, 8);
        assert!(went.frontier_cut_us >= 20_000, "{}", went.frontier_cut_us);
        // What the cut said of the feed stays.
        assert!(went.caught_up);

        // Room at once: sent as cut.
        let mut recuts = 0;
        assert!(send_within(&tx, batch, Duration::from_secs(10), |_| recuts += 1).unwrap());
        assert_eq!(recuts, 0);
        let went = rx.blocking_recv().unwrap().unwrap();
        assert_eq!((went.primary_seqno, went.frontier_cut_us), (7, 1));
    }

    /// An owner's wall clock at the copy's `t` microseconds since `base`, as
    /// [`OwnerClock`]'s tests stamp: an epoch well past 2026.
    const WALL: u64 = 1_800_000_000_000_000;

    fn us(us: u64) -> Duration {
        Duration::from_micros(us)
    }

    /// #2385 (cli692's note 1): a batch's own sample counts before its freshness is taken,
    /// so `stamp + offset` is never past its arrival, an owner's clock stepping forward
    /// included: the old offset with the stepped stamp would read a second fresher.
    #[test]
    fn an_owner_clocks_freshness_is_never_past_the_batchs_arrival() {
        let base = Instant::now();
        let mut clock = OwnerClock::new(base);
        for i in 0..100u64 {
            let cut = i * 10_000;
            let step = if i >= 50 { 1_000_000 } else { 0 };
            let arrival = base + us(cut + 100);
            let fresh = clock.fresh_at(WALL + cut + step, arrival).unwrap();
            assert!(fresh <= arrival, "batch {i}: {fresh:?} past {arrival:?}");
            assert!(
                arrival - fresh <= us(100),
                "batch {i}: {:?}",
                arrival - fresh
            );
        }
    }

    /// #2385: a copy whose reads are all late, for longer than the window, can't raise its
    /// offset faster than the drift bound: it stays as fresh as its last prompt read said,
    /// not as its late reads would (a plain window minimum would rise to them after 30 s).
    #[test]
    fn an_owner_clocks_offset_rises_no_faster_than_drift_however_late_the_reads() {
        let base = Instant::now();
        let mut clock = OwnerClock::new(base);
        // A prompt read: 100 µs after the cut.
        clock.fresh_at(WALL, base + us(100)).unwrap();
        for i in 1..=600u64 {
            let cut = i * 100_000;
            // Every read 200 ms late, for 60 s.
            let fresh = clock
                .fresh_at(WALL + cut, base + us(cut + 200_000))
                .unwrap();
            let past_cut = fresh.saturating_duration_since(base + us(cut + 100));
            // The rise since the prompt read, at most.
            let allowed = us((cut + 200_000) * OFFSET_RISE_PPM / 1_000_000 + 1);
            assert!(past_cut <= allowed, "batch {i}: {past_cut:?} > {allowed:?}");
        }
    }

    /// #2385 (cli692's note 2): an owner's clock stepped back makes its stamps earlier while
    /// the offset rises only at the drift bound: the copy reads staler by the step, the safe
    /// direction, until the window has dropped the samples before it and the offset has
    /// risen by it (30 s and 2000 s for a second), then as fresh as before.
    #[test]
    fn an_owner_clock_stepped_back_reads_staler_until_the_offset_catches_up() {
        let base = Instant::now();
        let mut clock = OwnerClock::new(base);
        let stale = |clock: &mut OwnerClock, t: u64, step: u64| {
            let arrival = base + us(t + 100);
            arrival - clock.fresh_at(WALL + t - step, arrival).unwrap()
        };
        assert!(stale(&mut clock, 1_000_000, 0) <= us(100));
        let step = 1_000_000;
        for s in 2..=2_200u64 {
            let lag = stale(&mut clock, s * 1_000_000, step);
            // The pre-step sample (at 1 s) holds the window's minimum for 30 s; the rise
            // starts once it ages out, at 32 s.
            let risen = s.saturating_sub(31) * 1_000_000 * OFFSET_RISE_PPM / 1_000_000;
            if risen + 1_000 < step {
                assert!(lag >= us(step - risen - 1_000), "at {s} s: {lag:?}");
            } else if risen > step + 1_000 {
                assert!(lag <= us(1_000), "at {s} s: {lag:?}");
            }
        }
    }

    /// #2385: an owner's clock that drifts within the bound is followed: running slow (the
    /// offset rising) the copy reads staler by at most the window's drift, and running fast
    /// as fresh as each batch's arrival.
    #[test]
    fn an_owner_clock_drifting_within_the_bound_is_followed() {
        for ppm in [400i64, -400] {
            let base = Instant::now();
            let mut clock = OwnerClock::new(base);
            for s in 0..3_600u64 {
                let t = s * 1_000_000;
                let drift = i64::try_from(t).unwrap() * ppm / 1_000_000;
                let stamp = (WALL + t).checked_add_signed(-drift).unwrap();
                let arrival = base + us(t + 100);
                let fresh = clock.fresh_at(stamp, arrival).unwrap();
                assert!(fresh <= arrival, "{ppm} ppm at {s} s");
                // A window's worth of 400 ppm: 12 ms.
                assert!(
                    arrival - fresh <= us(13_000),
                    "{ppm} ppm at {s} s: {:?}",
                    arrival - fresh
                );
            }
        }
    }

    fn status() -> Status {
        Status {
            state: State::Following,
            applied: 0,
            applied_n: 0,
            primary_seqno: 0,
            caught_up: false,
            behind_since: Instant::now(),
            last_error: String::new(),
            bootstrap_phase: "",
            bootstrap_bytes: 0,
            fresh_at: None,
            pending_fresh: std::collections::VecDeque::new(),
        }
    }

    #[test]
    fn a_copy_under_sustained_writes_is_fresh_as_of_the_message_it_applied_through() {
        // D330's M2 (simp724's note on #1974): an owner under load rarely sends
        // `caught_up`, but each message names its durable frontier. Once the copy has
        // applied through a message's frontier, it's fresh as of that message's arrival.
        let t0 = Instant::now();
        let at = |ms| t0 + Duration::from_millis(ms);
        let mut s = status();
        s.heard(100, at(0));
        s.heard(250, at(10));
        assert_eq!(s.fresh_at, None, "nothing applied yet");
        s.applied = 120;
        s.settle_fresh();
        assert_eq!(
            s.fresh_at,
            Some(at(0)),
            "through the first message's frontier"
        );
        s.heard(400, at(20));
        s.applied = 260;
        s.settle_fresh();
        assert_eq!(s.fresh_at, Some(at(10)));
        // The same frontier again moves the pending message's arrival to the later one, and
        // an idle owner's message, whose frontier the copy already holds, makes it fresh as
        // of that message's arrival at once (simp724's M1 on #1989).
        s.heard(400, at(25));
        assert_eq!(s.pending_fresh.len(), 1);
        s.applied = 400;
        s.heard(400, at(30));
        assert_eq!(s.fresh_at, Some(at(30)), "the latest message naming 400");
        s.heard(400, at(35));
        assert_eq!(s.fresh_at, Some(at(35)), "an idle owner's heartbeat");
        s.heard(401, at(40));
        s.applied = 401;
        s.settle_fresh();
        assert_eq!(s.fresh_at, Some(at(40)));
        assert!(s.pending_fresh.is_empty());
    }

    #[test]
    fn a_replica_config_never_formats_its_token() {
        let c = super::ReplicaConfig {
            primary: "https://primary:7448".into(),
            token: Some("s3cret-token".into()),
            run_events: 256,
            ack_coalesce: Duration::ZERO,
        };
        let text = format!("{c:?}");
        assert!(!text.contains("s3cret"), "{text}");
        assert!(
            text.contains("<set>") && text.contains("primary:7448"),
            "{text}"
        );
    }
}
