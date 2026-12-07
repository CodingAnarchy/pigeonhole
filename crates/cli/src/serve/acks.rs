//! A partition owner's table of its replicas' acknowledgements, and the wait on them
//! (D335, ICR 0146).
//!
//! A cluster partition's map replica that follows through `Replication.FollowAcked` sends an
//! `Ack` after each apply that stored its token: everything at or before the position is
//! applied and durable in its copy. The owner keeps the last position per replica node.
//!
//! **The wait (PR 2):** with the map's `Partition.replica_acks` (k) at 1 or more, a write
//! is answered only once k of the map's replicas acknowledged its commit's position
//! ([`ReplicaAcks::wait`]), or answers `OutcomeUnknown` at `--cluster-replica-ack-timeout-ms`
//! or when the partition's lease ends first. While fewer than k replicas are healthy (§7),
//! writes are refused at admission ([`ReplicaAcks::admit`], the map's REFUSE). Whether a
//! write waits follows the map's k ([`ReplicaAcks::configure`], at open and on every map
//! install), never whether a stream is attached at that instant (simp724 on #2236).
//!
//! **The fallback (PR 2b, §7's ASYNC):** with the map's `replica_ack_policy` at ASYNC, a
//! short partition takes writes instead, and its owner enters [`Degraded`] from the position
//! just past the frontier. It answers a write without its k acknowledgements only once a
//! majority of the lease's grantors durably recorded that position (`LeasePart.
//! degraded_from`, echoed once synced: [`ReplicaAcks::marked`]), and only while still short.
//! It leaves once k replicas are healthy and acknowledged every write answered uncovered,
//! through a recorded clear (`LeasePart.degraded_clear`); in between, writes wait for their
//! acknowledgements as usual.
//!
//! **Who counts:** only the map's replicas of the partition. An install that drops a node
//! from `replicas`, or changes the partition's history, uncounts its stream (feed1248's A1):
//! the stream's later acks are ignored until the node follows again.
//!
//! The table lives in the serve layer, never in the engine: a partition at k = 0 with no
//! `FollowAcked` stream pays two relaxed loads per write.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, oneshot};

use super::errors::ApiError;
use super::gate::WriteGate;
use super::proto;

/// A position in a partition's replicated feed (`pigeonhole.v1.Position`): the last commit
/// at or below `seqno`, then `n` more events that aren't commits. Ordered as `(seqno, n)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub(crate) struct Pos {
    pub(crate) seqno: u64,
    pub(crate) n: u32,
}

impl Pos {
    /// A commit's position.
    pub(crate) fn commit(seqno: u64) -> Self {
        Self { seqno, n: 0 }
    }
}

/// The head of a partition's replicated feed: the last commit's position, the settle
/// target's commit half ([`ReplicaAcks::configure`], feed1248's S1 on #2312). D335 PR 4b
/// replicates prepares at `(seqno, n > 0)`, but each stream numbers them its own way (ICR
/// 0149's amendment), so no position of one can be compared with another stream's
/// acknowledgements: the shares in doubt settle by [`in_doubt`] and per-stream coverage
/// instead, and the head stays the last commit's.
pub(crate) fn feed_head(db: &pigeonhole::Pigeonhole) -> Pos {
    Pos::commit(db.visible_seqno())
}

/// The settle target ([`ReplicaAcks::configure`]): the xids in doubt on the owner, then
/// [`feed_head`], read in that order, so a share decided between the two reads has its
/// decided commit at or below the head.
///
/// A share's prepare reserves its commit's seqno, and nothing is delivered at it while the
/// share is in doubt, though later commits pass over it (D335 PR 4b, found by MUST 3's test).
/// So no replica reaches a head that is such a seqno: the head drops below each one at its
/// top. Those shares are among `in_doubt`, held by
/// coverage instead, or, once decided, swapped for a head past their commits.
pub(crate) fn settle_head(db: &pigeonhole::Pigeonhole) -> Head {
    let held = db.in_doubt_seqnos();
    let mut pos = feed_head(db);
    while pos.seqno > 0 && held.iter().any(|(_, s)| *s == pos.seqno) {
        pos.seqno -= 1;
    }
    Head {
        pos,
        in_doubt: held.into_iter().map(|(x, _)| x.into()).collect(),
    }
}

/// What a change of replicas or k must reach before it settles: every commit up to `pos`,
/// and each of `in_doubt`, the external shares in doubt on the owner then, held by k of the
/// new replicas (D335 PR 4b: a share's coverage is per stream).
#[derive(Debug, Clone, Default)]
pub(crate) struct Head {
    pub(crate) pos: Pos,
    pub(crate) in_doubt: Vec<Box<[u8]>>,
}

impl From<Pos> for Head {
    fn from(pos: Pos) -> Self {
        Self {
            pos,
            in_doubt: Vec::new(),
        }
    }
}

impl From<&proto::Position> for Pos {
    fn from(p: &proto::Position) -> Self {
        Self {
            seqno: p.seqno,
            n: p.n,
        }
    }
}

impl From<Pos> for proto::Position {
    fn from(p: Pos) -> Self {
        Self {
            seqno: p.seqno,
            n: p.n,
        }
    }
}

/// The header (HTTP, or gRPC metadata) a write opts down with: `async` answers without
/// waiting for the partition's replica acks, as `ReplicationMode::Async` in the request
/// does. `default` is the map's k, as no header is.
pub(crate) const REPLICATION_HEADER: &str = "x-pigeonhole-replication";

/// Whether [`REPLICATION_HEADER`]'s value `v` asks for no wait. `InvalidArgument` for a
/// value other than `async` or `default` (in any case), so a typo never silently waits.
pub(crate) fn replication_async(v: Option<&[u8]>) -> Result<bool, ApiError> {
    match v {
        None => Ok(false),
        Some(v) if v.eq_ignore_ascii_case(b"async") => Ok(true),
        Some(v) if v.eq_ignore_ascii_case(b"default") => Ok(false),
        Some(v) => Err(ApiError::invalid(format!(
            "{REPLICATION_HEADER} is async or default, not {:?}",
            String::from_utf8_lossy(v)
        ))),
    }
}

/// The wait histogram's bucket bounds, in microseconds: 100 µs to 10 s, as the request
/// durations'.
const BUCKETS_US: [u64; 16] = [
    100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000,
    1_000_000, 2_500_000, 5_000_000, 10_000_000,
];

/// At most this many commits are timed while unacknowledged; a commit past it isn't
/// timed (a replica far behind, or none acknowledging, would otherwise grow this without
/// bound). Counted in `untimed`.
const PENDING_CAP: usize = 1 << 16;

/// §7: a counted replica is unhealthy once a write has waited this long and the replica
/// has neither acknowledged it nor acknowledged anything for as long: twice a replica
/// follow's heartbeat (1 s). An idle partition's replicas stay healthy on their stream.
const STALL: Duration = Duration::from_secs(2);

/// What the map says of one partition's acknowledgements: [`ReplicaAcks::configure`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct AckConfig {
    /// `Partition.replica_acks`: how many replicas a write waits for (0: none).
    pub(crate) k: u32,
    /// `Partition.replicas`: the only nodes whose acknowledgements count.
    pub(crate) replicas: Vec<String>,
    /// `Partition.history_epoch`: a change ends every stream's count.
    pub(crate) history: u64,
    /// The map's version: an older one never replaces a newer.
    pub(crate) version: u64,
    /// `--cluster-replica-ack-timeout-ms`: how long a write waits.
    pub(crate) timeout: Duration,
    /// `Partition.replica_ack_policy` is ASYNC (PR 2b): a short partition falls back rather
    /// than refusing writes.
    pub(crate) fallback: bool,
    /// The map's node ids, sorted: the set a fallback's record is counted against
    /// (simp724's P2 on the 2b plan).
    pub(crate) nodes: Vec<String>,
    /// D335 PR 4b: the cluster adopted map feature `replicated_prepares`, so every node's
    /// copy applies a replicated prepare: a `FollowAcked` stream asks its feed for them.
    pub(crate) prepares: bool,
}

impl AckConfig {
    /// Partition `id`'s, as `map` has it, with the node's `timeout`: k = 0 and no
    /// replicas when `map` doesn't name it.
    pub(crate) fn of(map: &proto::ClusterMap, id: &str, timeout: Duration) -> Self {
        let nodes = node_set(map);
        let prepares = map
            .adopted_features
            .iter()
            .any(|f| f == super::cluster::REPLICATED_PREPARES_FEATURE);
        match map.partitions.iter().find(|p| p.id == id) {
            Some(p) => Self {
                k: p.replica_acks,
                replicas: p.replicas.clone(),
                history: p.history_epoch,
                version: map.map_version,
                timeout,
                fallback: p.replica_ack_policy == proto::ReplicaAckPolicy::Async as i32,
                nodes,
                prepares,
            },
            None => Self {
                version: map.map_version,
                timeout,
                nodes,
                prepares,
                ..Self::default()
            },
        }
    }
}

/// `map`'s node ids, sorted: what a lease round's majority is counted over.
pub(crate) fn node_set(map: &proto::ClusterMap) -> Vec<String> {
    let mut nodes: Vec<String> = map.nodes.iter().map(|n| n.id.clone()).collect();
    nodes.sort_unstable();
    nodes
}

/// What a lease round carries for a degraded partition (PR 2b): the position its fallback
/// starts at, or that it ended. A start also carries how many clears the fallback had
/// handed to rounds when it was taken ([`Degraded::clears`]): its echoes count only while
/// no clear was handed out since (#2332).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mark {
    From(Pos, u64),
    Clear,
}

/// A partition's fallback on its owner (§7's ASYNC), from entering until a majority
/// recorded its end.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Degraded {
    /// The first position that may be answered without k acknowledgements: just past the
    /// frontier when it began, so every write not covered then is at or past it.
    from: Pos,
    /// The node set a majority of whose grantors echoed `from` (synced), if one has: writes
    /// are answered uncovered only while it's the map's (P2).
    recorded: Option<Vec<String>>,
    /// The highest position answered uncovered, or at a reopen every position up to the
    /// partition's visible seqno (simp724's P1): the frontier must pass it before the clear.
    last_uncovered: Option<Pos>,
    /// Leaving: the rounds carry the clear, and writes wait for their acknowledgements.
    clearing: bool,
    /// How many rounds this fallback's clear was handed to. A grantor that answered one
    /// recorded CLEAR, which overwrites the start it recorded before, so the start must be
    /// recorded again by a later round: an echo of a start taken before the last clear
    /// counts for nothing (#2332).
    clears: u64,
}

/// One partition's acknowledgements, on its owner.
#[derive(Debug, Default)]
pub(crate) struct ReplicaAcks {
    /// `FollowAcked` streams counted now. Commits are timed only while one is.
    streams: AtomicUsize,
    /// The map's k, for a write's check without the lock.
    k: AtomicU32,
    inner: Mutex<Inner>,
    /// The node's lease rounds' kick (PR 2b): entering the fallback asks for a round now
    /// rather than at the next third of a lease. Set once at open.
    kick: std::sync::OnceLock<Arc<Notify>>,
    /// The partition's one sweeper ([`sweep`], C3): it answers the waiting writes whose
    /// timeout passed, or all of them at the lease's end, so a write arms no timer of its
    /// own. Started by the first write that waits.
    sweeping: AtomicBool,
    /// The gate the sweeper watches, the first waiting write's: the partition's own, as this
    /// table and its gate are made together at each open (feed1248's nit on #2386). Checked
    /// against every later write's in debug builds.
    #[cfg(debug_assertions)]
    sweep_gate: std::sync::OnceLock<usize>,
    /// Wakes the sweeper: a waiter with an earlier deadline than it sleeps for, the close,
    /// and the drop. Its own `Arc`, so the sleeping sweeper holds no [`ReplicaAcks`].
    sweep_kick: Arc<Notify>,
    /// D335 PR 4b: the map's [`AckConfig::prepares`], for a follow's start without the lock.
    prepares: AtomicBool,
}

impl Drop for ReplicaAcks {
    fn drop(&mut self) {
        // The sweeper holds only a `Weak`: woken, it finds nothing to sweep and ends.
        self.sweep_kick.notify_one();
    }
}

/// What a waiting write is answered with ([`ReplicaAcks::wait`]): its acknowledgement
/// count, or why it ended without k. A closed partition drops the sender instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    Acked(u32),
    Timeout,
    Lease,
}

/// A write waiting for the frontier ([`Inner::waiters`]).
#[derive(Debug)]
struct Waiter {
    pos: Pos,
    /// When the timeout answers it, on the runtime's clock.
    deadline: tokio::time::Instant,
    tx: oneshot::Sender<Answer>,
}

/// [`Inner::uncovered`]: one entry per position, sorted, with when the first write at it
/// began to wait. Writes arrive almost in position order, so an insert lands at or near
/// the back, and the frontier removes a prefix.
#[derive(Debug, Default)]
struct Uncovered(VecDeque<(Pos, Instant)>);

impl Uncovered {
    /// Notes a write at `pos` that began at `now` (the earliest at a position is kept), up
    /// to [`PENDING_CAP`] positions: past it a write isn't added, which only keeps the
    /// lowest positions, the ones health reads.
    fn note(&mut self, pos: Pos, now: Instant) {
        if self.0.len() >= PENDING_CAP {
            return;
        }
        let at = self.0.partition_point(|&(p, _)| p < pos);
        if self.0.get(at).is_none_or(|&(p, _)| p != pos) {
            self.0.insert(at, (pos, now));
        }
    }

    /// The lowest uncovered position, and when its first write began.
    fn first(&self) -> Option<(Pos, Instant)> {
        self.0.front().copied()
    }

    /// The frontier reached `f`: every position at or below it is covered.
    fn covered_to(&mut self, f: Pos) {
        let n = self.0.partition_point(|&(p, _)| p <= f);
        self.0.drain(..n);
    }

    fn clear(&mut self) {
        self.0.clear();
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    #[cfg(test)]
    fn positions(&self) -> Vec<Pos> {
        self.0.iter().map(|&(p, _)| p).collect()
    }
}

#[derive(Debug, Default)]
struct Inner {
    /// What the map says now.
    config: AckConfig,
    /// Per counted replica node: its live stream's generation, its last acknowledgement
    /// (none before the stream's first), and when it last moved. At most one stream per
    /// node counts: a new one replaces the old one's entry.
    nodes: HashMap<String, Entry>,
    next_generation: u64,
    /// Commits returned and not yet acknowledged, by seqno, with when each returned: the
    /// wait histogram's.
    pending: VecDeque<(u64, Instant)>,
    /// The k-th highest position the counted replicas acknowledged (the highest at
    /// k = 0, for the metrics): every write at or below it is covered.
    frontier: Option<Pos>,
    /// Writes waiting for the frontier, sorted by position (in arrival order at one
    /// position). Each holds only its answer's sender and its deadline: the one sweeper
    /// times them out (C3), and the frontier answers a prefix.
    waiters: VecDeque<Waiter>,
    /// The earliest deadline the sweeper must wake for: at most every waiter's (a waiter
    /// answered since may have set it, which costs the sweeper one look). `None` with none
    /// waiting.
    next_deadline: Option<tokio::time::Instant>,
    /// Every write that waited and isn't covered yet, by position, with when it began to
    /// wait (the earliest at a position). One that timed out or was answered otherwise
    /// stays here until the frontier passes it, so a replica that stopped acknowledging
    /// reads as unhealthy (§7) though no write waits on it any more (simp724's N1 on
    /// #2238). At most [`PENDING_CAP`]: past it a write isn't added, which only keeps the
    /// lowest positions, the ones health reads.
    uncovered: Uncovered,
    /// The partition closed here: no write waits any more.
    closed: bool,
    /// The partition's visible seqno when it opened here ([`ReplicaAcks::opened_at`]): an
    /// earlier run of this owner may have answered any write up to it uncovered, and a
    /// grantor's record of that fallback may not reach this owner before it enters a new
    /// one, so every fallback it enters takes them as possibly uncovered (#2334).
    opened: Option<Pos>,
    /// The fallback (PR 2b), while in it.
    degraded: Option<Degraded>,
    /// Times the fallback began: `/metrics`' `_degraded_total`.
    degraded_total: u64,
    /// The wait histogram: per bucket (not cumulative; the last is past the last bound),
    /// the sum in microseconds, and the commits not timed for `PENDING_CAP`.
    waits: [u64; BUCKETS_US.len() + 1],
    wait_sum_us: u64,
    untimed: u64,
    /// The counters `/metrics` shows: writes answered `OutcomeUnknown` at the timeout or
    /// for the lease's end, and refused while short.
    timeouts: u64,
    lease_lost: u64,
    refused: u64,
    /// Time with fewer than k healthy replicas: the total of past spells, and when the
    /// current one began.
    short_total: Duration,
    short_since: Option<Instant>,
    /// D335 PR 3b: the highest position a write waited at, whatever its answer: every write
    /// answered acknowledged is at or below it.
    waited: Pos,
    /// D335 PR 3b's `LocalPartition.acks_settled_version`: the newest map version under
    /// whose replicas and k every write answered here is held.
    settled_version: u64,
    /// A change of replicas or k not settled yet: the frontier must reach this position
    /// (every write answered before the change), under the new configuration.
    settle_to: Option<Pos>,
    /// D335 PR 4b (MUST 2): the external shares in doubt on the owner when a change not
    /// settled yet was configured (only once the cluster replicates prepares). Each must be
    /// held by k of the new replicas ([`Inner::covered`]), or, once it's no longer in doubt,
    /// it's swapped for a commit target at the head read after that
    /// ([`ReplicaAcks::settled_version`]).
    settle_xids: Vec<Box<[u8]>>,
    /// Bumped each time `settle_xids` is captured again, so a swap read before a newer
    /// capture never prunes it.
    settle_capture: u64,
    /// D335 PR 4b: per prepares stream (by its generation), each xid it delivered as a
    /// prepare, at the position it gave it, its first send (ICR 0149's amendment: positions
    /// are per stream). An xid leaves when the stream delivers its decided commit or abort,
    /// and the whole map when the stream ends ([`PrepareStream`]'s drop).
    assigned: HashMap<u64, HashMap<Box<[u8]>, Pos>>,
    /// Branch votes waiting for k of the counted replicas to hold their share
    /// ([`ReplicaAcks::wait_prepared`]), by xid.
    voters: HashMap<Box<[u8]>, Vec<oneshot::Sender<u32>>>,
}

#[derive(Debug)]
struct Entry {
    generation: u64,
    acked: Option<Pos>,
    /// When it attached or last acknowledged something new.
    moved: Instant,
}

impl ReplicaAcks {
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes what the map says of the partition, at open and on every install (each
    /// under the node's install lock, so the newest wins; an older version is ignored);
    /// waiters the new frontier covers wake.
    ///
    /// A node no longer among `replicas` stops counting (feed1248's A1) by the count's
    /// filter ([`Inner::counted`]), not by dropping its stream's entry: nothing makes that
    /// stream end at the install, and a node removed and added again by two quick installs
    /// may keep the same live stream, whose acknowledgements stay true of its copy. When
    /// the partition's history changed, every entry's acknowledgement is forgotten (its
    /// positions were the old history's) but the streams stay attached, so each counts
    /// again from its next acknowledgement, without a reconnect (feed1248's Q1 and Q2 on
    /// #2238). The waiters, the uncovered writes and a fallback are kept across that
    /// change: a swap of P's file reopens it here, with a new table, so a history change on
    /// the same table keeps the owner's feed numbering, and their positions stay true
    /// (simp724's note 2 on #2238).
    ///
    /// D335 PR 3b: `visible` is the partition's visible seqno now. A change of the replicas
    /// or k, or the first configuration at open, settles once the frontier under the new one
    /// reaches every write answered before it (`visible`'s commit, or the highest a write
    /// waited at): [`ReplicaAcks::settled_version`] then reports the map's version.
    ///
    /// `head` is read after the new k is stored, behind a fence that [`ReplicaAcks::wait`]
    /// pairs (feed1248's S2 on #2312): a write that read the old k, and so was answered
    /// without waiting, committed before that read, so its commit is in the target. (A raise
    /// from 0 is the case: at k = 0 a write never waits, so `waited` misses it.)
    ///
    /// `head` is [`settle_head`]: the last commit's position, and the shares in doubt on the
    /// owner (D335 PR 4b's MUST 2), each of which must be held by k of the new replicas too.
    /// It's read under this table's lock, which a branch's vote answers under
    /// ([`ReplicaAcks::wait_prepared`]): a vote either counts under the new configuration, or
    /// its share was in doubt before the read, and so is in it (simp724's I2). The shares are
    /// counted only once the cluster replicates prepares ([`AckConfig::prepares`]): before,
    /// no replica could hold one.
    pub(crate) fn configure(&self, config: AckConfig, head: impl FnOnce() -> Head) {
        let mut inner = self.lock();
        if config.version < inner.config.version {
            return;
        }
        let first = inner.config.version == 0;
        let changed = first
            || inner.config.k != config.k
            || inner.config.history != config.history
            || sorted(&inner.config.replicas) != sorted(&config.replicas);
        if inner.config.version > 0 && inner.config.history != config.history {
            let now = Instant::now();
            for e in inner.nodes.values_mut() {
                e.acked = None;
                e.moved = now;
            }
        }
        // A record counted over another node set may share no node with a majority of
        // this one (3 nodes to 5): it's counted again (simp724's P2).
        if let Some(d) = inner.degraded.as_mut()
            && d.recorded.as_ref().is_some_and(|set| *set != config.nodes)
        {
            d.recorded = None;
        }
        self.k.store(config.k, Ordering::Relaxed);
        self.prepares.store(config.prepares, Ordering::Relaxed);
        // Pairs with `wait`'s fence: a store-load order on both sides, so either a write's
        // read of k sees the new one (and it waits, raising `waited`), or the visible seqno
        // read below includes its commit.
        std::sync::atomic::fence(Ordering::SeqCst);
        if changed {
            let head = head();
            let to = inner.waited.max(head.pos);
            inner.settle_to = Some(inner.settle_to.map_or(to, |t| t.max(to)));
            if config.prepares {
                for x in head.in_doubt {
                    if !inner.settle_xids.contains(&x) {
                        inner.settle_xids.push(x);
                    }
                }
                inner.settle_capture += 1;
            }
        }
        inner.config = config;
        inner.refresh(Instant::now());
    }

    /// D335 PR 3b's `LocalPartition.acks_settled_version`. D335 PR 4b: while the change
    /// waits on shares that were in doubt, `head` ([`settle_head`], read without the lock)
    /// says which still are: one no longer in doubt was decided or aborted, at or below the
    /// head read after, so it's swapped for that commit target.
    pub(crate) fn settled_version(&self, head: impl FnOnce() -> Head) -> u64 {
        let capture = {
            let inner = self.lock();
            if inner.settle_xids.is_empty() {
                return inner.settled_version;
            }
            inner.settle_capture
        };
        let head = head();
        let mut inner = self.lock();
        // A newer capture may name shares in doubt only after this read: it's left whole.
        if inner.settle_capture == capture {
            let before = inner.settle_xids.len();
            inner.settle_xids.retain(|x| head.in_doubt.contains(x));
            if inner.settle_xids.len() < before
                && let Some(to) = inner.settle_to.as_mut()
            {
                *to = (*to).max(head.pos);
            }
            inner.settle();
        }
        inner.settled_version
    }

    /// D335 PR 4b: whether the cluster replicates prepares ([`AckConfig::prepares`]): a
    /// `FollowAcked` stream opened before that carries none, so it ends once it is, and its
    /// copy follows again with them.
    pub(crate) fn prepares(&self) -> bool {
        self.prepares.load(Ordering::Relaxed)
    }

    /// D335 PR 4b: a prepares stream for a `FollowAcked` follow that's starting, once the
    /// cluster replicates prepares ([`AckConfig::prepares`]); `None` before, and the follow
    /// asks its feed for none. Its generation is the stream's [`attach`](Self::attach)ed
    /// entry's, so the positions its pump gives count only with that entry's
    /// acknowledgements.
    pub(crate) fn prepare_stream(self: &Arc<Self>) -> Option<Arc<PrepareStream>> {
        if !self.prepares.load(Ordering::Relaxed) {
            return None;
        }
        let mut inner = self.lock();
        inner.next_generation += 1;
        let generation = inner.next_generation;
        inner.assigned.insert(generation, HashMap::new());
        Some(Arc::new(PrepareStream {
            acks: Arc::clone(self),
            generation,
        }))
    }

    /// D335 PR 4b, a covered branch's vote (ICR 0149's amendment): waits until k of the
    /// map's replicas hold `xid`'s prepared share, each by an acknowledgement at or past the
    /// position its own stream gave the share; a stream that gave it none doesn't count yet
    /// (its pump's assignment wakes this). As [`wait`](Self::wait) otherwise: 0 at once at
    /// k = 0, `OutcomeUnknown` at the timeout, the lease's end or the partition's close. Never
    /// judged by the frontier, which compares positions across streams.
    pub(crate) async fn wait_prepared(
        &self,
        xid: &[u8],
        gate: &WriteGate,
    ) -> Result<u32, ApiError> {
        let k = self.k();
        if k == 0 {
            return Ok(0);
        }
        let partition = gate.partition();
        let (mut rx, timeout) = {
            let mut inner = self.lock();
            if inner.closed {
                return Err(closed(partition));
            }
            let n = inner.covered(xid);
            if n >= inner.config.k {
                return Ok(n);
            }
            let (tx, rx) = oneshot::channel();
            inner.voters.entry(xid.into()).or_default().push(tx);
            (rx, inner.config.timeout)
        };
        let deadline = tokio::time::Instant::now() + timeout;
        let lost = loop {
            let ended = gate.ended();
            tokio::pin!(ended);
            ended.as_mut().enable();
            if !gate.leased() {
                break Lost::Lease;
            }
            let left = gate.lease_remaining();
            tokio::select! {
                woke = &mut rx => {
                    return woke.map_err(|_| closed(partition));
                }
                () = tokio::time::sleep_until(deadline) => break Lost::Timeout,
                () = tokio::time::sleep(left) => {}
                () = &mut ended => {}
            }
        };
        // A wake sent as the timeout or the lease's end won the race answers still: the
        // share is held (cli692's nit on #2375).
        if let Ok(n) = rx.try_recv() {
            return Ok(n);
        }
        drop(rx);
        let mut inner = self.lock();
        if let Some(vs) = inner.voters.get_mut(xid) {
            vs.retain(|tx| !tx.is_closed());
            if vs.is_empty() {
                inner.voters.remove(xid);
            }
        }
        Err(match lost {
            Lost::Timeout => {
                inner.timeouts += 1;
                ApiError::outcome_unknown(format!(
                    "partition {partition:?}: the transaction's share is prepared on its owner, \
                     but {k} of its replicas didn't acknowledge holding it within {timeout:?} \
                     (--cluster-replica-ack-timeout-ms): the vote isn't given"
                ))
            }
            Lost::Lease => {
                inner.lease_lost += 1;
                ApiError::outcome_unknown(format!(
                    "partition {partition:?}'s lease on this node ended while the \
                     transaction's prepared share waited for {k} replicas to hold it: the vote \
                     isn't given"
                ))
            }
        })
    }

    /// The node's lease rounds' kick, at open (PR 2b).
    pub(crate) fn set_kick(&self, kick: Arc<Notify>) {
        let _ = self.kick.set(kick);
    }

    fn kick(&self) {
        // `notify_one` keeps a permit, so a kick while a round runs sends the next one at
        // once (simp724).
        if let Some(n) = self.kick.get() {
            n.notify_one();
        }
    }

    /// The map's k: whether a write here waits for replicas (0: it doesn't).
    #[inline]
    pub(crate) fn k(&self) -> u32 {
        self.k.load(Ordering::Relaxed)
    }

    /// A `FollowAcked` stream from replica `node` begins: it replaces the node's earlier
    /// stream, if any, whose acknowledgements stop counting. The entry goes when the
    /// returned [`Attached`] is dropped (the stream ended). Its acknowledgements count only
    /// while the map lists the node among the partition's replicas: the follow checked the
    /// node's map, and this table may take that map a moment later (its install configures
    /// it after storing it), so the entry is kept and filtered, not refused.
    ///
    /// D335 PR 4b: a prepares stream's entry takes `stream`'s generation (its follow's,
    /// [`prepare_stream`](Self::prepare_stream)), so the positions its pump gives count with
    /// this entry's acknowledgements alone. A stream of another table is ignored.
    pub(crate) fn attach(self: &Arc<Self>, node: &str, stream: Option<&PrepareStream>) -> Attached {
        let mut inner = self.lock();
        let generation = match stream {
            Some(s) if Arc::ptr_eq(&s.acks, self) => s.generation,
            _ => {
                inner.next_generation += 1;
                inner.next_generation
            }
        };
        if inner.closed {
            return Attached {
                acks: Arc::clone(self),
                node: node.to_owned(),
                generation,
            };
        }
        let entry = Entry {
            generation,
            acked: None,
            moved: Instant::now(),
        };
        if inner.nodes.insert(node.to_owned(), entry).is_none() {
            self.streams.fetch_add(1, Ordering::Relaxed);
        }
        inner.refresh(Instant::now());
        Attached {
            acks: Arc::clone(self),
            node: node.to_owned(),
            generation,
        }
    }

    /// A write's admission (§7, REFUSE): `Unavailable` while fewer than k of the map's
    /// replicas are healthy, retry-safe. Nothing to check at k = 0.
    #[inline]
    pub(crate) fn admit(&self, partition: &str) -> Result<(), ApiError> {
        if self.k() == 0 {
            return Ok(());
        }
        let now = Instant::now();
        let mut inner = self.lock();
        inner.track_short(now);
        let healthy = inner.healthy(now);
        if healthy >= inner.config.k {
            return Ok(());
        }
        if inner.config.fallback {
            // §7's ASYNC: taken, and answered once the fallback is recorded.
            let kick = inner.enter();
            drop(inner);
            if kick {
                self.kick();
            }
            return Ok(());
        }
        inner.refused += 1;
        Err(ApiError::unavailable(format!(
            "partition {partition:?} has {healthy} healthy replicas, and its writes wait for \
             {} (replica_acks): the write is refused, and nothing was written. Try again \
             once its replicas catch up",
            inner.config.k
        )))
    }

    /// A write on this partition returned committed: `seqno` (or a later seqno, read after
    /// the commit) is timed until the frontier covers it. One relaxed load while no stream
    /// is counted; `seqno` is read only when one is.
    #[inline]
    pub(crate) fn committed(&self, seqno: impl FnOnce() -> u64) {
        if self.streams.load(Ordering::Relaxed) == 0 {
            return;
        }
        let seqno = seqno();
        let now = Instant::now();
        let mut inner = self.lock();
        if inner.frontier.is_some_and(|f| f >= Pos::commit(seqno)) {
            // Already acknowledged (the commit was visible, and shipped, before it returned).
            inner.observe(0);
            return;
        }
        if inner.pending.len() >= PENDING_CAP {
            inner.untimed += 1;
            return;
        }
        // Commits return out of seqno order: kept sorted, so an acknowledgement drains a
        // prefix. Most arrive in order, so this inserts at the back.
        let at = inner.pending.partition_point(|&(s, _)| s <= seqno);
        inner.pending.insert(at, (seqno, now));
    }

    /// Waits until k of the map's replicas acknowledged `pos`, a write's commit (its own
    /// position, never one past it: a later one would only wait longer). How many had
    /// when it woke; 0 at once at k = 0. `OutcomeUnknown` when the timeout passes first,
    /// when `gate`'s lease ends first, or when the partition closes: the commit is durable
    /// and visible here, but a failover may lose it until replicas hold it.
    pub(crate) async fn wait(
        self: &Arc<Self>,
        pos: Pos,
        gate: &Arc<WriteGate>,
    ) -> Result<u32, ApiError> {
        // D335 PR 3b: pairs with `configure`'s fence (feed1248's S2 on #2312). The commit is
        // visible by now, so a configure that stores a new k after this read of the old one
        // reads a visible seqno that includes it.
        std::sync::atomic::fence(Ordering::SeqCst);
        let k = self.k();
        if k == 0 {
            return Ok(0);
        }
        let partition = gate.partition();
        let (rx, timeout, kick) = {
            let mut inner = self.lock();
            let timeout = inner.config.timeout;
            if inner.closed {
                return Err(closed(partition));
            }
            inner.waited = inner.waited.max(pos);
            if inner.frontier.is_some_and(|f| f >= pos) {
                return Ok(inner.acked_at(pos));
            }
            let now = Instant::now();
            if inner.fallback_now(pos, now) {
                return Ok(inner.answer_uncovered(pos, now));
            }
            inner.uncovered.note(pos, now);
            // Its lease already over: answered as the sweeper answers a lease's end.
            if !gate.leased() {
                inner.lease_lost += 1;
                return Err(lease_lost(partition, k));
            }
            let deadline = tokio::time::Instant::now() + timeout;
            let (tx, rx) = oneshot::channel();
            let kick = inner.register(Waiter { pos, deadline, tx });
            (rx, timeout, kick)
        };
        self.start_sweeper(gate);
        if kick {
            self.sweep_kick.notify_one();
        }
        match rx.await {
            Ok(Answer::Acked(n)) => Ok(n),
            Ok(Answer::Timeout) => Err(ApiError::outcome_unknown(format!(
                "partition {partition:?}: the write committed on its owner, but {k} of its \
                 replicas didn't acknowledge it within {timeout:?} \
                 (--cluster-replica-ack-timeout-ms): it may be lost to a failover until \
                 they do. Read it back before you retry"
            ))),
            Ok(Answer::Lease) => Err(lease_lost(partition, k)),
            Err(_) => Err(closed(partition)),
        }
    }

    /// Starts the partition's sweeper ([`sweep`]) once, on the first write that waits,
    /// with that write's gate: the partition's own, which lives as long as this table.
    fn start_sweeper(self: &Arc<Self>, gate: &Arc<WriteGate>) {
        #[cfg(debug_assertions)]
        {
            let at = Arc::as_ptr(gate) as usize;
            debug_assert_eq!(
                *self.sweep_gate.get_or_init(|| at),
                at,
                "one partition's writes wait under one gate"
            );
        }
        if self.sweeping.load(Ordering::Relaxed) || self.sweeping.swap(true, Ordering::AcqRel) {
            return;
        }
        let acks = Arc::downgrade(self);
        let kick = Arc::clone(&self.sweep_kick);
        let gate = Arc::clone(gate);
        tokio::spawn(sweep(acks, kick, gate));
    }

    /// The partition closes here: every waiting write answers `OutcomeUnknown`, and no
    /// later one waits.
    pub(crate) fn close(&self) {
        let mut inner = self.lock();
        inner.closed = true;
        inner.waiters.clear();
        inner.voters.clear();
        inner.next_deadline = None;
        drop(inner);
        // The sweeper sees the close and ends.
        self.sweep_kick.notify_one();
    }

    /// `Cluster.Status`'s `acked_position` (the frontier) and `healthy_replicas` (§7),
    /// counting only the streams of `replicas` (the partition's map replicas now).
    pub(crate) fn status(&self, replicas: &[String]) -> (Option<Pos>, u32) {
        let now = Instant::now();
        let inner = self.lock();
        let healthy = inner
            .nodes
            .iter()
            .filter(|(node, e)| {
                replicas.iter().any(|r| r == *node)
                    && inner.config.replicas.iter().any(|r| r == *node)
                    && inner.is_healthy(e, now)
            })
            .count();
        (inner.frontier, u32::try_from(healthy).unwrap_or(u32::MAX))
    }

    /// `LocalPartition.degraded_from`: where the fallback began, while in it.
    pub(crate) fn degraded_from(&self) -> Option<Pos> {
        self.lock().degraded.as_ref().map(|d| d.from)
    }

    /// What this lease round carries for the partition (PR 2b), if it's in the fallback:
    /// its start, or once k replicas are healthy and the frontier passed every write
    /// answered uncovered, its end.
    pub(crate) fn lease_mark(&self) -> Option<Mark> {
        let now = Instant::now();
        let mut inner = self.lock();
        let healthy = inner.healthy(now) >= inner.config.k;
        let frontier = inner.frontier;
        let d = inner.degraded.as_mut()?;
        if !d.clearing
            && healthy
            && d.last_uncovered
                .is_none_or(|l| frontier.is_some_and(|f| f >= l))
        {
            d.clearing = true;
        }
        Some(if d.clearing {
            d.clears += 1;
            Mark::Clear
        } else {
            Mark::From(d.from, d.clears)
        })
    }

    /// A lease round over `nodes` (the round's map's, sorted) carried `mark`, and a majority
    /// of them echoed it, synced. A start: writes at or past it are answered uncovered from
    /// now while short, those waiting first. An end: the fallback is over. Ignored when the
    /// partition has moved on since (another start, or no longer leaving), or when `nodes`
    /// isn't the map's node set now (P2).
    pub(crate) fn marked(&self, mark: Mark, nodes: &[String]) {
        let now = Instant::now();
        let mut inner = self.lock();
        if inner.config.nodes != nodes {
            return;
        }
        let Some(d) = inner.degraded.as_mut() else {
            return;
        };
        match mark {
            Mark::From(from, clears) if from == d.from && clears == d.clears && !d.clearing => {
                d.recorded = Some(nodes.to_vec());
                inner.wake_uncovered(now);
            }
            Mark::Clear if d.clearing => inner.degraded = None,
            _ => {}
        }
    }

    /// A grantor echoed a recorded start below this owner's (one it recorded before: a
    /// restart here lost it): this owner starts there instead, which only covers more, and
    /// counts the record again.
    pub(crate) fn lower_from(&self, from: Pos) {
        let mut inner = self.lock();
        if let Some(d) = inner.degraded.as_mut()
            && !d.clearing
            && from < d.from
        {
            d.from = from;
            d.recorded = None;
        }
    }

    /// The partition opened here with `visible` its visible seqno (once per open; later
    /// calls change nothing). Every fallback it enters from now takes the writes up to it as
    /// possibly answered uncovered, so it ends only once the replicas hold them: an earlier
    /// run of this owner may have answered them uncovered without its own record saying so
    /// (#2334).
    pub(crate) fn opened_at(&self, visible: u64) {
        let mut inner = self.lock();
        if inner.opened.is_none() && visible > 0 {
            inner.opened = Some(Pos::commit(visible));
        }
    }

    /// The partition reopened here while its own grantor record says FLAGGED from `from`
    /// (simp724's P1): the fallback resumes, with every position up to `visible` (its
    /// visible seqno at open) taken as possibly answered uncovered, so it ends only once
    /// the replicas hold them all. Recorded again by the next round, which is asked now.
    /// Whether it resumed (not already in it, k ≥ 1, open).
    pub(crate) fn resume(&self, from: Pos, visible: u64) -> bool {
        let mut inner = self.lock();
        if inner.config.k == 0 || inner.degraded.is_some() || inner.closed {
            return false;
        }
        inner.degraded = Some(Degraded {
            from,
            recorded: None,
            last_uncovered: Some(Pos::commit(visible)),
            clearing: false,
            clears: 0,
        });
        drop(inner);
        self.kick();
        true
    }

    /// Partition `partition`'s lines of the metrics [`render_all`](Self::render_all) heads:
    /// `waits` the histogram, `acked` the per-replica gauge, and `counters` the four
    /// counters (only for a partition at k ≥ 1, or one that counted something).
    pub(crate) fn render(&self, partition: &str, out: &mut Rendered) {
        use std::fmt::Write as _;
        let now = Instant::now();
        let mut inner = self.lock();
        inner.track_short(now);
        let timed: u64 = inner.waits.iter().sum();
        if timed > 0 {
            let waits = &mut out.waits;
            let mut seen = 0;
            for (i, n) in inner.waits.iter().enumerate() {
                seen += n;
                let le = BUCKETS_US
                    .get(i)
                    .map_or_else(|| "+Inf".to_owned(), |&b| (b as f64 / 1e6).to_string());
                let _ = writeln!(
                    waits,
                    "pigeonhole_cluster_replica_ack_wait_seconds_bucket{{partition=\"{partition}\",le=\"{le}\"}} {seen}"
                );
            }
            let _ = writeln!(
                waits,
                "pigeonhole_cluster_replica_ack_wait_seconds_sum{{partition=\"{partition}\"}} {}",
                inner.wait_sum_us as f64 / 1e6
            );
            let _ = writeln!(
                waits,
                "pigeonhole_cluster_replica_ack_wait_seconds_count{{partition=\"{partition}\"}} {seen}"
            );
        }
        let mut nodes: Vec<_> = inner
            .nodes
            .iter()
            .filter(|(n, _)| inner.config.replicas.iter().any(|r| r == *n))
            .filter_map(|(n, e)| e.acked.map(|p| (n, p)))
            .collect();
        nodes.sort();
        for (node, p) in nodes {
            let _ = writeln!(
                out.acked,
                "pigeonhole_cluster_replica_acked_seqno{{partition=\"{partition}\",replica=\"{node}\"}} {}",
                p.seqno
            );
        }
        let short = inner.short_total.as_secs_f64();
        if inner.config.k > 0
            || inner.timeouts + inner.lease_lost + inner.refused + inner.degraded_total > 0
            || short > 0.0
        {
            let degraded = u8::from(inner.degraded.is_some());
            for (lines, value) in [
                (&mut out.timeouts, inner.timeouts.to_string()),
                (&mut out.lease_lost, inner.lease_lost.to_string()),
                (&mut out.short, short.to_string()),
                (&mut out.refused, inner.refused.to_string()),
                (&mut out.degraded, degraded.to_string()),
                (&mut out.degraded_total, inner.degraded_total.to_string()),
            ] {
                let _ = writeln!(lines, "{{partition=\"{partition}\"}} {value}");
            }
        }
    }

    /// The `HELP` and `TYPE` lines for [`render`](Self::render)'s metrics, followed by what
    /// each partition rendered. Nothing for a metric no partition rendered.
    pub(crate) fn render_all(text: &mut String, out: &Rendered) {
        if !out.waits.is_empty() {
            text.push_str(
                "# HELP pigeonhole_cluster_replica_ack_wait_seconds From a write's commit on \
                 the partition's owner until the map's replica_acks replicas acknowledged it \
                 (D335; the first replica's at replica_acks 0).\n# TYPE \
                 pigeonhole_cluster_replica_ack_wait_seconds histogram\n",
            );
            text.push_str(&out.waits);
        }
        if !out.acked.is_empty() {
            text.push_str(
                "# HELP pigeonhole_cluster_replica_acked_seqno The seqno of each replica's \
                 last acknowledgement to the partition's owner (D335).\n# TYPE \
                 pigeonhole_cluster_replica_acked_seqno gauge\n",
            );
            text.push_str(&out.acked);
        }
        for (lines, name, help) in [
            (
                &out.timeouts,
                "pigeonhole_cluster_replica_ack_timeouts_total",
                "Writes answered OutcomeUnknown because replica_acks replicas didn't \
                 acknowledge them within --cluster-replica-ack-timeout-ms (D335). Most are \
                 covered later.",
            ),
            (
                &out.lease_lost,
                "pigeonhole_cluster_replica_ack_lease_lost_total",
                "Writes answered OutcomeUnknown because the partition's lease ended while \
                 they waited for replica acknowledgements (D335).",
            ),
            (
                &out.short,
                "pigeonhole_cluster_replica_ack_short_seconds_total",
                "Time the partition had fewer healthy replicas than replica_acks (D335).",
            ),
            (
                &out.refused,
                "pigeonhole_cluster_replica_ack_refused_total",
                "Writes refused because the partition had fewer healthy replicas than \
                 replica_acks (D335).",
            ),
            (
                &out.degraded,
                "pigeonhole_cluster_replica_ack_degraded",
                "1 while the partition's owner is in its replica_ack_policy ASYNC fallback, \
                 and may answer writes without replica_acks acknowledgements (D335).",
            ),
            (
                &out.degraded_total,
                "pigeonhole_cluster_replica_ack_degraded_total",
                "Times the partition's owner entered its replica_ack_policy ASYNC fallback \
                 (D335).",
            ),
        ] {
            if lines.is_empty() {
                continue;
            }
            let kind = if name.ends_with("_degraded") {
                "gauge"
            } else {
                "counter"
            };
            text.push_str(&format!("# HELP {name} {help}\n# TYPE {name} {kind}\n"));
            for line in lines.lines() {
                text.push_str(name);
                text.push_str(line);
                text.push('\n');
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn untimed(&self) -> u64 {
        self.lock().untimed
    }

    #[cfg(test)]
    pub(crate) fn timed(&self) -> u64 {
        self.lock().waits.iter().sum()
    }
}

/// What [`ReplicaAcks::render`] collects across partitions, per metric.
#[derive(Debug, Default)]
pub(crate) struct Rendered {
    waits: String,
    acked: String,
    timeouts: String,
    lease_lost: String,
    short: String,
    refused: String,
    degraded: String,
    degraded_total: String,
}

/// Why a vote's wait ([`ReplicaAcks::wait_prepared`]) ended without its k holders. A vote
/// keeps its own timers: it waits only on a spanning transaction's prepare, rarely next to
/// the writes the sweeper serves (C3).
enum Lost {
    Timeout,
    Lease,
}

/// The answer of a write whose partition's lease ended while it waited, or before.
fn lease_lost(partition: &str, k: u32) -> ApiError {
    ApiError::outcome_unknown(format!(
        "partition {partition:?}'s lease on this node ended while the write \
         waited for {k} replicas to acknowledge it: it may or may not be kept \
         after a failover. Read it back from the partition's node before you retry"
    ))
}

/// The partition's sweeper (C3): one task per partition in place of two timers per waiting
/// write. It sleeps until the earliest deadline among the waiters, the lease's end on the
/// clock, the gate's end, or a kick; then, under the table's lock, it answers every waiter
/// whose timeout passed, or every waiter if the lease is over. The frontier answers
/// waiters under the same lock, so a write gets exactly one answer, as with a `select!`
/// per write. It holds the table only while it looks, and ends once the table is closed or
/// dropped.
async fn sweep(acks: Weak<ReplicaAcks>, kick: Arc<Notify>, gate: Arc<WriteGate>) {
    loop {
        let ended = gate.ended();
        tokio::pin!(ended);
        ended.as_mut().enable();
        let (deadline, waiting) = {
            let Some(acks) = acks.upgrade() else { return };
            let mut inner = acks.lock();
            if inner.closed {
                return;
            }
            inner.look(tokio::time::Instant::now(), gate.leased())
        };
        if !waiting {
            // Nothing to time out, and a lease's end answers nothing: only a new waiter
            // (or the close, or the drop) wakes it.
            kick.notified().await;
            continue;
        }
        let left = gate.lease_remaining();
        tokio::select! {
            () = async {
                match deadline {
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending().await,
                }
            } => {}
            // The lease's end on the clock: looked at again, as a renewal may have moved it.
            () = tokio::time::sleep(left) => {}
            () = &mut ended => {}
            () = kick.notified() => {}
        }
    }
}

fn closed(partition: &str) -> ApiError {
    ApiError::outcome_unknown(format!(
        "partition {partition:?} closed on this node while the write waited for its replicas \
         to acknowledge it: it may or may not be kept after a failover. Read it back from \
         the partition's node before you retry"
    ))
}

impl Inner {
    /// Enters the fallback, or stays in it. Short again while leaving: the clear is given
    /// up, and so is the start's record (#2332). Once a round carried the clear, the
    /// grantors that answered it may hold CLEAR, so nothing is answered uncovered until a
    /// majority records the start again, and a round goes at once to ask it. Whether a
    /// lease round should go now.
    fn enter(&mut self) -> bool {
        match self.degraded.as_mut() {
            Some(d) => {
                if d.clearing {
                    d.clearing = false;
                    d.recorded = None;
                }
                d.recorded.is_none()
            }
            None => {
                let from = self.frontier.map_or(Pos::default(), |f| Pos {
                    seqno: f.seqno,
                    n: f.n.saturating_add(1),
                });
                self.degraded = Some(Degraded {
                    from,
                    recorded: None,
                    last_uncovered: self.opened,
                    clearing: false,
                    clears: 0,
                });
                self.degraded_total += 1;
                true
            }
        }
    }

    /// Whether a write at `pos` may be answered without its acknowledgements now: the
    /// policy is ASYNC, the partition is short, and a majority of this map's node set
    /// recorded a start at or below `pos`. Never while leaving, so the frontier can catch
    /// up with the last write answered uncovered.
    fn fallback_now(&self, pos: Pos, now: Instant) -> bool {
        self.config.fallback
            && self.degraded.as_ref().is_some_and(|d| {
                !d.clearing && pos >= d.from && d.recorded.as_ref() == Some(&self.config.nodes)
            })
            && self.healthy(now) < self.config.k
    }

    /// Answers a write at `pos` without its acknowledgements: the count it has. It stays
    /// uncovered for health (N1) until the frontier passes it.
    fn answer_uncovered(&mut self, pos: Pos, now: Instant) -> u32 {
        if let Some(d) = self.degraded.as_mut() {
            d.last_uncovered = Some(d.last_uncovered.map_or(pos, |l| l.max(pos)));
        }
        self.uncovered.note(pos, now);
        self.acked_at(pos)
    }

    /// Adds a waiting write, kept in position order (arrival order at one position;
    /// positions arrive almost in order, so this lands at or near the back). Whether the
    /// sweeper must be kicked: it sleeps for the earliest deadline it knows, so only one
    /// earlier than that (the first waiter's, or a timeout an install lowered) wakes it.
    fn register(&mut self, w: Waiter) -> bool {
        let deadline = w.deadline;
        let at = self.waiters.partition_point(|x| x.pos <= w.pos);
        self.waiters.insert(at, w);
        let kick = self.next_deadline.is_none_or(|d| deadline < d);
        if kick {
            self.next_deadline = Some(deadline);
        }
        kick
    }

    /// The sweeper's look at `now`, under the lock: the waiters past their deadline answer
    /// the timeout, or all of them the lease's end (`leased` false). Then what it sleeps
    /// for: the earliest deadline left, and whether anything waits. With nothing waiting it
    /// forgets the deadline it knew, so the next waiter's, however late, kicks it: a stale
    /// one kept would leave that waiter unswept.
    fn look(
        &mut self,
        now: tokio::time::Instant,
        leased: bool,
    ) -> (Option<tokio::time::Instant>, bool) {
        if leased {
            self.expire(now);
        } else {
            self.lease_ended();
        }
        if self.waiters.is_empty() {
            self.next_deadline = None;
        }
        (self.next_deadline, !self.waiters.is_empty())
    }

    /// The sweeper's look at `now`: every waiter whose deadline passed answers the timeout,
    /// counted unless its write stopped waiting (its call ended first, as a dropped
    /// `select!` never counted it); then the earliest deadline left.
    fn expire(&mut self, now: tokio::time::Instant) {
        if self.next_deadline.is_none_or(|d| d > now) {
            return;
        }
        let mut next: Option<tokio::time::Instant> = None;
        let mut i = 0;
        while i < self.waiters.len() {
            if self.waiters[i].deadline <= now {
                let w = self.waiters.remove(i).expect("in range");
                if !w.tx.is_closed() {
                    self.timeouts += 1;
                }
                let _ = w.tx.send(Answer::Timeout);
            } else {
                let d = self.waiters[i].deadline;
                next = Some(next.map_or(d, |n| n.min(d)));
                i += 1;
            }
        }
        self.next_deadline = next;
    }

    /// The lease ended: every waiter answers so, counted as [`expire`](Self::expire) counts.
    fn lease_ended(&mut self) {
        for w in std::mem::take(&mut self.waiters) {
            if !w.tx.is_closed() {
                self.lease_lost += 1;
            }
            let _ = w.tx.send(Answer::Lease);
        }
        self.next_deadline = None;
    }

    /// The start just recorded: every write waiting at or past it is answered uncovered,
    /// if the partition is still short.
    fn wake_uncovered(&mut self, now: Instant) {
        let Some(from) = self.degraded.as_ref().map(|d| d.from) else {
            return;
        };
        if !self.fallback_now(from, now) {
            return;
        }
        let at = self.waiters.partition_point(|w| w.pos < from);
        let waiting = self.waiters.split_off(at);
        for w in waiting {
            let n = self.answer_uncovered(w.pos, now);
            let _ = w.tx.send(Answer::Acked(n));
        }
    }

    /// The entries that count: those of the map's replicas now.
    fn counted(&self) -> impl Iterator<Item = &Entry> {
        self.nodes
            .iter()
            .filter(|(node, _)| self.config.replicas.iter().any(|r| r == *node))
            .map(|(_, e)| e)
    }

    /// D335 PR 3b: the change of replicas or k settled once the frontier, under it, reached
    /// every write answered before it; at k = 0 nothing is claimed, so it settles at once.
    /// D335 PR 4b: and each share captured in doubt is held by k of the counted replicas.
    fn settle(&mut self) {
        let done = match self.settle_to {
            None => true,
            Some(to) => {
                self.config.k == 0
                    || (self.frontier.is_some_and(|f| f >= to)
                        && self
                            .settle_xids
                            .iter()
                            .all(|x| self.covered(x) >= self.config.k))
            }
        };
        if done {
            self.settle_to = None;
            self.settle_xids.clear();
            self.settled_version = self.config.version;
        }
    }

    /// D335 PR 4b: how many counted replicas hold `xid`'s prepared share, each by an
    /// acknowledgement at or past the position its own live stream gave it.
    fn covered(&self, xid: &[u8]) -> u32 {
        let n = self
            .counted()
            .filter(|e| {
                self.assigned
                    .get(&e.generation)
                    .and_then(|m| m.get(xid))
                    .is_some_and(|p| e.acked.is_some_and(|a| a >= *p))
            })
            .count();
        u32::try_from(n).unwrap_or(u32::MAX)
    }

    /// D335 PR 4b: the votes whose shares k of the counted replicas now hold, answered.
    fn wake_voters(&mut self) {
        if self.voters.is_empty() || self.config.k == 0 {
            return;
        }
        let k = self.config.k;
        let ready: Vec<(Box<[u8]>, u32)> = self
            .voters
            .keys()
            .map(|x| (x.clone(), self.covered(x)))
            .filter(|(_, n)| *n >= k)
            .collect();
        for (x, n) in ready {
            for tx in self.voters.remove(&x).unwrap_or_default() {
                let _ = tx.send(n);
            }
        }
    }

    /// The frontier again, after an acknowledgement or a change of the counted streams,
    /// and the waiters it covers woken. With fewer than k acknowledgements it's none: the
    /// frontier can then fall (a stream ended), but a write answered stays answered, as
    /// the replicas that acknowledged it still hold it.
    fn refresh(&mut self, now: Instant) {
        let need = self.config.k.max(1) as usize;
        let mut acked: Vec<Pos> = self.counted().filter_map(|e| e.acked).collect();
        self.frontier = if acked.len() >= need {
            acked.sort_unstable_by(|a, b| b.cmp(a));
            Some(acked[need - 1])
        } else {
            None
        };
        if let Some(f) = self.frontier
            && self.config.k > 0
        {
            // One count per position: the writes at one position wait in a row.
            let mut last: Option<(Pos, u32)> = None;
            while self.waiters.front().is_some_and(|w| w.pos <= f) {
                let w = self.waiters.pop_front().expect("just checked");
                let n = match last {
                    Some((p, n)) if p == w.pos => n,
                    _ => self.acked_at(w.pos),
                };
                last = Some((w.pos, n));
                let _ = w.tx.send(Answer::Acked(n));
            }
            self.uncovered.covered_to(f);
        }
        if self.config.k == 0 {
            self.uncovered.clear();
            // Nothing waits at k = 0: a vote that waited under a higher k is answered.
            for (_, vs) in self.voters.drain() {
                for tx in vs {
                    let _ = tx.send(0);
                }
            }
        }
        self.wake_voters();
        self.track_short(now);
        self.settle();
    }

    /// How many counted replicas acknowledged `pos` or past it.
    fn acked_at(&self, pos: Pos) -> u32 {
        let n = self
            .counted()
            .filter(|e| e.acked.is_some_and(|a| a >= pos))
            .count();
        u32::try_from(n).unwrap_or(u32::MAX)
    }

    /// §7's healthy: a counted replica, unless the lowest uncovered write began waiting
    /// [`STALL`] ago for a position past its last acknowledgement, and it acknowledged
    /// nothing new in that time.
    fn is_healthy(&self, e: &Entry, now: Instant) -> bool {
        let Some((pos, since)) = self.uncovered.first() else {
            return true;
        };
        let stalled = now.saturating_duration_since(since) >= STALL
            && e.acked.is_none_or(|a| a < pos)
            && now.saturating_duration_since(e.moved) >= STALL;
        !stalled
    }

    fn healthy(&self, now: Instant) -> u32 {
        let n = self.counted().filter(|e| self.is_healthy(e, now)).count();
        u32::try_from(n).unwrap_or(u32::MAX)
    }

    /// Adds the short spell's time so far: k ≥ 1 and fewer than k healthy replicas.
    fn track_short(&mut self, now: Instant) {
        let short = self.config.k > 0 && !self.closed && self.healthy(now) < self.config.k;
        match (short, self.short_since) {
            (true, None) => self.short_since = Some(now),
            (true, Some(since)) => {
                self.short_total += now.saturating_duration_since(since);
                self.short_since = Some(now);
            }
            (false, Some(since)) => {
                self.short_total += now.saturating_duration_since(since);
                self.short_since = None;
            }
            (false, None) => {}
        }
    }

    fn observe(&mut self, us: u64) {
        let bucket = BUCKETS_US.partition_point(|&b| b < us);
        self.waits[bucket] += 1;
        self.wait_sum_us += us;
    }
}

/// D335 PR 4b: a `FollowAcked` stream's prepares, as its pump delivers them (ICR 0149's
/// amendment): each xid at the position this stream gave it, `(s, n)` with `s` the last
/// position the stream delivered and `n` counting the prepares since. Another stream may
/// give the same share another position, so a share's coverage is counted per stream
/// ([`ReplicaAcks::wait_prepared`]). Its positions go when the stream ends (the last holder,
/// the pump or the stream, drops this).
#[derive(Debug)]
pub(crate) struct PrepareStream {
    acks: Arc<ReplicaAcks>,
    generation: u64,
}

impl PrepareStream {
    /// The stream delivered `xid`'s prepare at `pos`: its first send counts, a repeat
    /// doesn't move it. Wakes the votes it may complete.
    pub(crate) fn assigned(&self, xid: &[u8], pos: Pos) {
        let mut inner = self.acks.lock();
        let Some(m) = inner.assigned.get_mut(&self.generation) else {
            return;
        };
        if m.contains_key(xid) {
            return;
        }
        m.insert(xid.into(), pos);
        inner.wake_voters();
        inner.settle();
    }

    /// The position this stream gave `xid`, while it holds it (an inspection helper for
    /// tests).
    #[cfg(test)]
    pub(crate) fn position_of(&self, xid: &[u8]) -> Option<Pos> {
        self.acks
            .lock()
            .assigned
            .get(&self.generation)
            .and_then(|m| m.get(xid).copied())
    }

    /// The stream delivered `xid`'s decided commit or its abort: no longer held as a prepare.
    pub(crate) fn resolved(&self, xid: &[u8]) {
        let mut inner = self.acks.lock();
        if let Some(m) = inner.assigned.get_mut(&self.generation) {
            m.remove(xid);
        }
    }
}

impl Drop for PrepareStream {
    fn drop(&mut self) {
        self.acks.lock().assigned.remove(&self.generation);
    }
}

/// A `FollowAcked` stream's place in its partition's [`ReplicaAcks`], while it lives.
#[derive(Debug)]
pub(crate) struct Attached {
    acks: Arc<ReplicaAcks>,
    node: String,
    generation: u64,
}

impl Attached {
    /// The stream's acknowledgement of `pos`. Its first replaces the node's entry, even
    /// with a lower position (a re-bootstrapped copy starts from its snapshot); after that
    /// a lower one is ignored, so the entry only rises while the stream lives. Ignored once
    /// a newer stream from the node replaced this one, or an install uncounted it.
    pub(crate) fn ack(&self, pos: Pos) {
        let now = Instant::now();
        let mut inner = self.acks.lock();
        let Some(e) = inner.nodes.get_mut(&self.node) else {
            return;
        };
        if e.generation != self.generation {
            return;
        }
        if e.acked.is_some_and(|a| a >= pos) {
            return;
        }
        e.acked = Some(pos);
        e.moved = now;
        inner.refresh(now);
        let Some(frontier) = inner.frontier else {
            return;
        };
        while let Some(&(seqno, at)) = inner.pending.front() {
            if Pos::commit(seqno) > frontier {
                break;
            }
            inner.pending.pop_front();
            let us =
                u64::try_from(now.saturating_duration_since(at).as_micros()).unwrap_or(u64::MAX);
            inner.observe(us);
        }
    }
}

impl Drop for Attached {
    fn drop(&mut self) {
        let mut inner = self.acks.lock();
        if inner
            .nodes
            .get(&self.node)
            .is_some_and(|e| e.generation == self.generation)
        {
            inner.nodes.remove(&self.node);
            self.acks.streams.fetch_sub(1, Ordering::Relaxed);
            inner.refresh(Instant::now());
            if inner.nodes.is_empty() {
                // Nothing will acknowledge them: not timed.
                let left = inner.pending.len() as u64;
                inner.untimed += left;
                inner.pending.clear();
            }
        }
    }
}

/// `v`'s ids, sorted: a configuration's replicas compared as a set.
fn sorted(v: &[String]) -> Vec<&str> {
    let mut v: Vec<&str> = v.iter().map(String::as_str).collect();
    v.sort_unstable();
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    fn configured(k: u32, of: &[&str]) -> Arc<ReplicaAcks> {
        let acks = Arc::new(ReplicaAcks::default());
        acks.configure(config(k, of, 1), || Pos::commit(0).into());
        acks
    }

    /// D335 PR 3b: a change of the replicas or k (or the first configuration, at open)
    /// reports its map version settled only once the frontier under it reaches every write
    /// answered before; a version that changes neither settles with it at once.
    #[test]
    fn a_change_of_replicas_or_k_settles_once_the_new_ones_hold_every_answered_write() {
        let acks = Arc::new(ReplicaAcks::default());
        let a = acks.attach("a", None);
        let b = acks.attach("b", None);
        acks.configure(config(1, &["a", "b"], 1), || Pos::commit(10).into());
        assert_eq!(
            acks.settled_version(Head::default),
            0,
            "at open, before an ack reaches seqno 10"
        );
        a.ack(Pos::commit(10));
        assert_eq!(acks.settled_version(Head::default), 1);
        acks.configure(config(1, &["a", "b"], 2), || Pos::commit(11).into());
        assert_eq!(
            acks.settled_version(Head::default),
            2,
            "nothing changed: settled at once"
        );
        // a leaves: b alone must hold everything answered before.
        acks.configure(config(1, &["b"], 3), || Pos::commit(12).into());
        assert_eq!(acks.settled_version(Head::default), 2);
        a.ack(Pos::commit(12));
        assert_eq!(acks.settled_version(Head::default), 2, "a no longer counts");
        b.ack(Pos::commit(11));
        assert_eq!(acks.settled_version(Head::default), 2);
        b.ack(Pos::commit(12));
        assert_eq!(acks.settled_version(Head::default), 3);
        // A raise of k: two acknowledgements now, and a later map while it settles keeps
        // the target.
        acks.configure(config(2, &["a", "b"], 4), || Pos::commit(13).into());
        acks.configure(config(2, &["a", "b"], 5), || Pos::commit(14).into());
        assert_eq!(acks.settled_version(Head::default), 3);
        a.ack(Pos::commit(13));
        b.ack(Pos::commit(13));
        assert_eq!(acks.settled_version(Head::default), 5);
        // At k = 0 nothing is claimed: settled at once.
        acks.configure(config(0, &["a"], 6), || Pos::commit(20).into());
        assert_eq!(acks.settled_version(Head::default), 6);
    }

    /// feed1248's S2 on #2312: a raise from k = 0 can't miss a write answered during the
    /// install. A write at k = 0 never waits, so only the feed's head covers it, and the head
    /// is read after the new k is stored: a write that read the old k committed before that
    /// read (its commit is in the head), and one that reads k after it sees the raise and
    /// waits. The head's closure is where the two meet, so it checks the order there.
    #[test]
    fn a_raise_from_zero_reads_the_feeds_head_only_after_the_new_k_is_stored() {
        let acks = Arc::new(ReplicaAcks::default());
        let a = acks.attach("a", None);
        acks.configure(config(0, &["a"], 1), || Pos::commit(4).into());
        assert_eq!(acks.k(), 0);
        // A write committed at 5 and read k = 0 before the install: answered uncovered.
        let mut read_k = None;
        acks.configure(config(1, &["a"], 2), || {
            // Any write that reads k from here on sees the raise.
            read_k = Some(acks.k());
            Pos::commit(5).into()
        });
        assert_eq!(
            read_k,
            Some(1),
            "the head was read before the new k was stored"
        );
        assert_eq!(
            acks.settled_version(Head::default),
            1,
            "the write at 5 isn't held yet"
        );
        a.ack(Pos::commit(4));
        assert_eq!(acks.settled_version(Head::default), 1);
        a.ack(Pos::commit(5));
        assert_eq!(acks.settled_version(Head::default), 2);
    }

    fn config(k: u32, of: &[&str], version: u64) -> AckConfig {
        AckConfig {
            fallback: false,
            nodes: Vec::new(),
            prepares: false,
            k,
            replicas: replicas(of),
            history: 1,
            version,
            timeout: Duration::from_secs(30),
        }
    }

    fn replicas(of: &[&str]) -> Vec<String> {
        of.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn a_nodes_first_ack_replaces_its_entry_and_later_ones_only_rise() {
        let acks = configured(0, &["a"]);
        let a = acks.attach("a", None);
        a.ack(Pos::commit(10));
        a.ack(Pos::commit(7));
        assert_eq!(acks.status(&replicas(&["a"])), (Some(Pos::commit(10)), 1));
        // A new stream from the same node: its first ack replaces the entry, even lower
        // (simp724's M2), and the old stream's acks no longer count.
        let a2 = acks.attach("a", None);
        a2.ack(Pos::commit(5));
        a.ack(Pos::commit(20));
        assert_eq!(acks.status(&replicas(&["a"])), (Some(Pos::commit(5)), 1));
        // The old stream's end leaves the new one's entry.
        drop(a);
        assert_eq!(acks.status(&replicas(&["a"])), (Some(Pos::commit(5)), 1));
        drop(a2);
        assert_eq!(acks.status(&replicas(&["a"])), (None, 0));
    }

    #[test]
    fn only_the_maps_replicas_count() {
        let acks = configured(0, &["a", "b"]);
        let a = acks.attach("a", None);
        let b = acks.attach("b", None);
        // Not a map replica: never counted.
        let c = acks.attach("c", None);
        a.ack(Pos::commit(3));
        b.ack(Pos { seqno: 3, n: 1 });
        c.ack(Pos::commit(9));
        assert_eq!(
            acks.status(&replicas(&["a", "b"])),
            (Some(Pos { seqno: 3, n: 1 }), 2)
        );
        // An install that drops b uncounts its stream (A1): its later acks are ignored.
        acks.configure(config(0, &["a"], 2), || Pos::commit(0).into());
        b.ack(Pos::commit(8));
        assert_eq!(
            acks.status(&replicas(&["a", "b"])),
            (Some(Pos::commit(3)), 1)
        );
        // An older map never replaces a newer.
        acks.configure(config(0, &["a", "b"], 1), || Pos::commit(0).into());
        assert_eq!(
            acks.status(&replicas(&["a", "b"])),
            (Some(Pos::commit(3)), 1)
        );
        // A new history forgets every acknowledgement, but the streams stay attached: the
        // next acknowledgement counts without a reconnect (feed1248's Q1 on #2238).
        acks.configure(
            AckConfig {
                history: 2,
                ..config(0, &["a"], 3)
            },
            || Pos::commit(0).into(),
        );
        assert_eq!(acks.status(&replicas(&["a"])), (None, 1));
        a.ack(Pos::commit(2));
        assert_eq!(acks.status(&replicas(&["a"])), (Some(Pos::commit(2)), 1));
        // b, added again while its stream lived: counted again (feed1248's Q2).
        acks.configure(
            AckConfig {
                history: 2,
                ..config(0, &["a", "b"], 4)
            },
            || Pos::commit(0).into(),
        );
        b.ack(Pos::commit(9));
        assert_eq!(acks.status(&replicas(&["a", "b"])).1, 2);
    }

    #[test]
    fn a_commit_is_timed_to_the_first_ack_at_or_past_it() {
        let acks = configured(0, &["a", "b"]);
        // No stream: nothing timed, and the seqno isn't even read.
        acks.committed(|| unreachable!("no stream is attached"));
        let a = acks.attach("a", None);
        let b = acks.attach("b", None);
        acks.committed(|| 5);
        acks.committed(|| 3);
        acks.committed(|| 8);
        a.ack(Pos::commit(4));
        assert_eq!(acks.timed(), 1, "3 only");
        b.ack(Pos::commit(5));
        assert_eq!(acks.timed(), 2, "5 too");
        // Already past the frontier when it returned: a zero wait.
        acks.committed(|| 2);
        assert_eq!(acks.timed(), 3);
        // The last stream's end: what's left can't be timed.
        drop(a);
        drop(b);
        assert_eq!((acks.timed(), acks.untimed()), (3, 1));
        let mut out = Rendered::default();
        acks.render("p1", &mut out);
        assert!(
            out.waits
                .contains("pigeonhole_cluster_replica_ack_wait_seconds_count{partition=\"p1\"} 3"),
            "{out:?}"
        );
        assert!(out.acked.is_empty(), "no stream now: {out:?}");
        assert!(out.timeouts.is_empty(), "k = 0 counts nothing: {out:?}");
    }

    #[test]
    fn the_frontier_is_the_kth_highest_ack() {
        let acks = configured(2, &["a", "b", "c"]);
        let a = acks.attach("a", None);
        let b = acks.attach("b", None);
        let c = acks.attach("c", None);
        a.ack(Pos::commit(9));
        assert_eq!(
            acks.status(&replicas(&["a", "b", "c"])).0,
            None,
            "one of two"
        );
        b.ack(Pos::commit(4));
        c.ack(Pos::commit(6));
        assert_eq!(
            acks.status(&replicas(&["a", "b", "c"])).0,
            Some(Pos::commit(6))
        );
    }

    #[test]
    fn the_gauge_names_each_acknowledging_replica() {
        let acks = configured(0, &["a", "b"]);
        let a = acks.attach("a", None);
        let _b = acks.attach("b", None);
        a.ack(Pos::commit(42));
        let mut out = Rendered::default();
        acks.render("p1", &mut out);
        assert_eq!(
            out.acked,
            "pigeonhole_cluster_replica_acked_seqno{partition=\"p1\",replica=\"a\"} 42\n"
        );
        let mut text = String::new();
        ReplicaAcks::render_all(&mut text, &out);
        assert!(text.contains("# TYPE pigeonhole_cluster_replica_acked_seqno gauge"));
        assert!(!text.contains("ack_wait_seconds"), "nothing timed: {text}");
    }

    fn leased_gate() -> Arc<WriteGate> {
        let clock = Arc::new(crate::serve::gate::LeaseClock::default());
        let gate = WriteGate::opened("p1", false, clock);
        gate.renew(u64::MAX);
        gate
    }

    #[tokio::test]
    async fn a_write_waits_for_k_acks_of_its_own_position() {
        let acks = configured(2, &["a", "b"]);
        let gate = leased_gate();
        let a = acks.attach("a", None);
        let b = acks.attach("b", None);
        let waiting = {
            let acks = Arc::clone(&acks);
            let gate = Arc::clone(&gate);
            tokio::spawn(async move { acks.wait(Pos::commit(5), &gate).await })
        };
        tokio::task::yield_now().await;
        a.ack(Pos::commit(7));
        // A prepare's position at the same seqno sorts after the commit's (n > 0); one
        // replica alone doesn't cover it at k = 2.
        b.ack(Pos::commit(4));
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        b.ack(Pos::commit(5));
        assert_eq!(waiting.await.unwrap().unwrap(), 2);
        // Already covered: answered at once.
        assert_eq!(acks.wait(Pos::commit(5), &gate).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn a_wait_ends_unknown_at_its_timeout_or_the_leases_end() {
        let acks = configured(1, &["a"]);
        let gate = leased_gate();
        let _a = acks.attach("a", None);
        acks.configure(
            AckConfig {
                timeout: Duration::from_millis(20),
                ..config(1, &["a"], 2)
            },
            || Pos::commit(0).into(),
        );
        let e = acks.wait(Pos::commit(1), &gate).await.unwrap_err();
        assert_eq!(e.code, "OutcomeUnknown", "{e:?}");
        assert!(e.message.contains("didn't acknowledge"), "{e:?}");
        acks.configure(config(1, &["a"], 3), || Pos::commit(0).into());
        let waiting = {
            let acks = Arc::clone(&acks);
            let gate = Arc::clone(&gate);
            tokio::spawn(async move { acks.wait(Pos::commit(2), &gate).await })
        };
        tokio::task::yield_now().await;
        gate.lapse();
        let e = waiting.await.unwrap().unwrap_err();
        assert!(e.message.contains("lease"), "{e:?}");
        assert!(acks.lock().waiters.is_empty(), "both pruned");
        let mut out = Rendered::default();
        acks.render("p1", &mut out);
        assert_eq!(out.timeouts, "{partition=\"p1\"} 1\n");
        assert_eq!(out.lease_lost, "{partition=\"p1\"} 1\n");
    }

    /// C3: the partition's one sweeper answers every waiter whose timeout passed, each
    /// counted once, and leaves none behind; a write at a position the frontier reaches
    /// before its deadline is answered by the frontier, not the sweeper.
    #[tokio::test]
    async fn one_sweeper_times_out_every_waiter_and_counts_each_once() {
        let acks = configured(1, &["a"]);
        let gate = leased_gate();
        let a = acks.attach("a", None);
        acks.configure(
            AckConfig {
                timeout: Duration::from_millis(30),
                ..config(1, &["a"], 2)
            },
            || Pos::commit(0).into(),
        );
        let spawn = |seqno: u64| {
            let acks = Arc::clone(&acks);
            let gate = Arc::clone(&gate);
            tokio::spawn(async move { acks.wait(Pos::commit(seqno), &gate).await })
        };
        let waiting: Vec<_> = [3, 1, 2, 4].into_iter().map(spawn).collect();
        tokio::task::yield_now().await;
        // 1 is covered before its deadline: answered by the frontier.
        a.ack(Pos::commit(1));
        let mut answers = Vec::new();
        for w in waiting {
            answers.push(w.await.unwrap().map_err(|e| e.code));
        }
        assert_eq!(
            answers,
            [
                Err("OutcomeUnknown".to_owned()),
                Ok(1),
                Err("OutcomeUnknown".to_owned()),
                Err("OutcomeUnknown".to_owned()),
            ]
        );
        assert!(acks.lock().waiters.is_empty());
        let mut out = Rendered::default();
        acks.render("p1", &mut out);
        assert_eq!(out.timeouts, "{partition=\"p1\"} 3\n");
    }

    /// C3: a timeout an install lowers applies to the writes that wait from then on, and
    /// the sweeper, sleeping for an earlier waiter's longer deadline, is woken for it; the
    /// earlier waiter keeps its own deadline and is still answered by the frontier.
    #[tokio::test]
    async fn a_lowered_timeout_wakes_the_sweeper_for_the_earlier_deadline() {
        let acks = configured(1, &["a"]);
        let gate = leased_gate();
        let a = acks.attach("a", None);
        let long = {
            let acks = Arc::clone(&acks);
            let gate = Arc::clone(&gate);
            tokio::spawn(async move { acks.wait(Pos::commit(1), &gate).await })
        };
        tokio::task::yield_now().await;
        acks.configure(
            AckConfig {
                timeout: Duration::from_millis(20),
                ..config(1, &["a"], 2)
            },
            || Pos::commit(0).into(),
        );
        let started = tokio::time::Instant::now();
        let e = tokio::time::timeout(Duration::from_secs(5), acks.wait(Pos::commit(2), &gate))
            .await
            .expect("the sweeper woke for the lowered timeout")
            .unwrap_err();
        assert_eq!(e.code, "OutcomeUnknown", "{e:?}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        assert!(
            !long.is_finished(),
            "the first write keeps its own deadline"
        );
        a.ack(Pos::commit(1));
        assert_eq!(long.await.unwrap().unwrap(), 1);
    }

    /// C3: writes answered by the frontier, a lowered timeout's earlier deadline among them,
    /// leave the sweeper ready for the next write, which is still swept at its timeout. (The
    /// idle look's own rule is pinned without the scheduler by
    /// `an_idle_look_forgets_its_deadline_so_the_next_waiter_kicks`.)
    #[tokio::test]
    async fn a_write_after_the_sweeper_went_idle_still_times_out() {
        let acks = configured(1, &["a"]);
        let gate = leased_gate();
        let a = acks.attach("a", None);
        let spawn = |seqno: u64| {
            let acks = Arc::clone(&acks);
            let gate = Arc::clone(&gate);
            tokio::spawn(async move { acks.wait(Pos::commit(seqno), &gate).await })
        };
        // A first write at the 30 s timeout: the sweeper starts and sleeps for its deadline.
        let first = spawn(1);
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        a.ack(Pos::commit(1));
        assert_eq!(first.await.unwrap().unwrap(), 1);
        // A shorter timeout: the next write's earlier deadline kicks the sweeper, and the
        // frontier answers it before the sweeper runs.
        acks.configure(
            AckConfig {
                timeout: Duration::from_millis(30),
                ..config(1, &["a"], 2)
            },
            || Pos::commit(0).into(),
        );
        let kicked = spawn(2);
        tokio::task::yield_now().await;
        a.ack(Pos::commit(2));
        assert_eq!(kicked.await.unwrap().unwrap(), 1);
        tokio::time::sleep(Duration::from_millis(5)).await;
        // Its deadline is later than the kicked write's.
        let e = tokio::time::timeout(Duration::from_secs(2), acks.wait(Pos::commit(3), &gate))
            .await
            .expect("swept, not left waiting")
            .unwrap_err();
        assert_eq!(e.code, "OutcomeUnknown", "{e:?}");
    }

    /// C3: a write whose call ended before its timeout (the caller went away) isn't counted
    /// as timed out, as a dropped `select!` never counted it; nor at the lease's end.
    #[tokio::test]
    async fn a_wait_its_caller_dropped_isnt_counted() {
        let acks = configured(1, &["a"]);
        let gate = leased_gate();
        let _a = acks.attach("a", None);
        acks.configure(
            AckConfig {
                timeout: Duration::from_millis(20),
                ..config(1, &["a"], 2)
            },
            || Pos::commit(0).into(),
        );
        let dropped = {
            let acks = Arc::clone(&acks);
            let gate = Arc::clone(&gate);
            tokio::spawn(async move { acks.wait(Pos::commit(1), &gate).await })
        };
        tokio::task::yield_now().await;
        dropped.abort();
        let _ = dropped.await;
        tokio::time::sleep(Duration::from_millis(60)).await;
        // A second, still waiting, at the lease's end: counted; the first never is.
        let waiting = {
            let acks = Arc::clone(&acks);
            let gate = Arc::clone(&gate);
            tokio::spawn(async move { acks.wait(Pos::commit(2), &gate).await })
        };
        tokio::task::yield_now().await;
        gate.lapse();
        let e = waiting.await.unwrap().unwrap_err();
        assert!(e.message.contains("lease"), "{e:?}");
        assert!(acks.lock().waiters.is_empty());
        let mut out = Rendered::default();
        acks.render("p1", &mut out);
        assert_eq!(out.timeouts, "{partition=\"p1\"} 0\n");
        assert_eq!(out.lease_lost, "{partition=\"p1\"} 1\n");
    }

    /// C3: the lease's end answers every waiting write at once, through the one sweeper;
    /// a write that comes after it is answered so at once, without waiting.
    #[tokio::test]
    async fn the_leases_end_answers_every_waiter() {
        let acks = configured(1, &["a"]);
        let gate = leased_gate();
        let _a = acks.attach("a", None);
        let waiting: Vec<_> = (1..=3)
            .map(|seqno| {
                let acks = Arc::clone(&acks);
                let gate = Arc::clone(&gate);
                tokio::spawn(async move { acks.wait(Pos::commit(seqno), &gate).await })
            })
            .collect();
        tokio::task::yield_now().await;
        gate.lapse();
        for w in waiting {
            let e = w.await.unwrap().unwrap_err();
            assert!(e.message.contains("lease"), "{e:?}");
        }
        let e = acks.wait(Pos::commit(4), &gate).await.unwrap_err();
        assert!(e.message.contains("lease"), "{e:?}");
        let mut out = Rendered::default();
        acks.render("p1", &mut out);
        assert_eq!(out.lease_lost, "{partition=\"p1\"} 4\n");
        // Each waiting write was uncovered for health as it began, as before.
        assert_eq!(
            acks.lock().uncovered.positions(),
            (1..=4).map(Pos::commit).collect::<Vec<_>>()
        );
    }

    /// C3: a look that finds nothing waiting forgets the deadline the sweeper knew, so the
    /// next waiter kicks it even with a later deadline. Kept, that stale deadline (still
    /// ahead) would let the waiter go unkicked, and the idle sweeper, waiting only for a
    /// kick, would never time it out.
    #[test]
    fn an_idle_look_forgets_its_deadline_so_the_next_waiter_kicks() {
        let mut inner = Inner::default();
        let t0 = tokio::time::Instant::now();
        let waiter = |seqno: u64, after: u64| {
            let (tx, rx) = oneshot::channel();
            (
                Waiter {
                    pos: Pos::commit(seqno),
                    deadline: t0 + Duration::from_millis(after),
                    tx,
                },
                rx,
            )
        };
        let (w, _rx1) = waiter(1, 1000);
        assert!(inner.register(w), "the first waiter kicks");
        let (w, _rx2) = waiter(2, 2000);
        assert!(!inner.register(w), "a later deadline doesn't");
        // The frontier answered both before the sweeper looked.
        inner.waiters.clear();
        assert_eq!(inner.look(t0, true), (None, false));
        let (w, _rx3) = waiter(3, 3000);
        assert!(
            inner.register(w),
            "after an idle look, the next waiter kicks"
        );
        assert_eq!(
            inner.look(t0, true),
            (Some(t0 + Duration::from_millis(3000)), true)
        );
    }

    #[tokio::test]
    async fn a_close_answers_every_waiter() {
        let acks = configured(1, &["a"]);
        let gate = leased_gate();
        let _a = acks.attach("a", None);
        let waiting = {
            let acks = Arc::clone(&acks);
            let gate = Arc::clone(&gate);
            tokio::spawn(async move { acks.wait(Pos::commit(2), &gate).await })
        };
        tokio::task::yield_now().await;
        acks.close();
        let e = waiting.await.unwrap().unwrap_err();
        assert!(e.message.contains("closed"), "{e:?}");
    }

    /// D335 PR 4b: a configuration of a cluster that replicates prepares.
    fn prepares_config(k: u32, of: &[&str], version: u64) -> AckConfig {
        AckConfig {
            prepares: true,
            ..config(k, of, version)
        }
    }

    /// A prepare's position on one stream.
    fn at(seqno: u64, n: u32) -> Pos {
        Pos { seqno, n }
    }

    /// D335 PR 4b (ICR 0149's amendment): a vote counts a replica only by an acknowledgement
    /// at or past the position its own stream gave the share. Another stream's position of
    /// the same share, or an acknowledgement past it on a stream that never sent it, doesn't
    /// count.
    #[tokio::test]
    async fn a_vote_counts_each_replica_at_its_own_streams_position() {
        let acks = Arc::new(ReplicaAcks::default());
        acks.configure(prepares_config(2, &["a", "b", "c"], 1), Head::default);
        let gate = leased_gate();
        let (sa, sb, sc) = (
            acks.prepare_stream().unwrap(),
            acks.prepare_stream().unwrap(),
            acks.prepare_stream().unwrap(),
        );
        let a = acks.attach("a", Some(&sa));
        let b = acks.attach("b", Some(&sb));
        let c = acks.attach("c", Some(&sc));
        // a's stream sent X after commit 5, b's after commit 6 (it went out after a later
        // commit there); c's stream never sent it.
        sa.assigned(b"x", at(5, 1));
        sb.assigned(b"x", at(6, 1));
        // A repeat on a stream doesn't move its position.
        sa.assigned(b"x", at(9, 1));
        let vote = {
            let acks = Arc::clone(&acks);
            let gate = Arc::clone(&gate);
            tokio::spawn(async move { acks.wait_prepared(b"x", &gate).await })
        };
        tokio::task::yield_now().await;
        a.ack(at(5, 1));
        c.ack(Pos::commit(100));
        b.ack(at(5, 9));
        tokio::task::yield_now().await;
        assert!(
            !vote.is_finished(),
            "c never held it, and b is short of (6, 1)"
        );
        b.ack(at(6, 1));
        assert_eq!(vote.await.unwrap().unwrap(), 2);
        // Already held: answered at once. The frontier plays no part.
        assert_eq!(acks.wait_prepared(b"x", &gate).await.unwrap(), 2);
    }

    /// D335 PR 4b (I1): a share's positions die with their stream. A new stream from the
    /// same node counts only once it sends the share again (#2189's resume re-delivers one
    /// in doubt) and acknowledges that.
    #[tokio::test]
    async fn a_reopened_stream_holds_a_share_only_once_it_sends_it_again() {
        let acks = Arc::new(ReplicaAcks::default());
        acks.configure(prepares_config(1, &["a"], 1), Head::default);
        let gate = leased_gate();
        let s1 = acks.prepare_stream().unwrap();
        let a1 = acks.attach("a", Some(&s1));
        s1.assigned(b"x", at(3, 1));
        a1.ack(at(3, 1));
        assert_eq!(acks.wait_prepared(b"x", &gate).await.unwrap(), 1);
        drop(a1);
        drop(s1);
        let s2 = acks.prepare_stream().unwrap();
        let a2 = acks.attach("a", Some(&s2));
        a2.ack(Pos::commit(50));
        let vote = {
            let acks = Arc::clone(&acks);
            let gate = Arc::clone(&gate);
            tokio::spawn(async move { acks.wait_prepared(b"x", &gate).await })
        };
        tokio::task::yield_now().await;
        assert!(!vote.is_finished(), "the new stream never sent x");
        s2.assigned(b"x", at(50, 1));
        tokio::task::yield_now().await;
        assert!(!vote.is_finished(), "sent, not yet acknowledged");
        a2.ack(at(50, 1));
        assert_eq!(vote.await.unwrap().unwrap(), 1);
        // Its decided commit or abort delivered, the stream no longer holds it.
        s2.resolved(b"x");
        let vote = {
            let acks = Arc::clone(&acks);
            let gate = Arc::clone(&gate);
            tokio::spawn(async move { acks.wait_prepared(b"x", &gate).await })
        };
        tokio::task::yield_now().await;
        assert!(!vote.is_finished());
        acks.close();
        assert!(vote.await.unwrap().is_err());
    }

    /// D335 PR 4b (MUST 2, I2): a change of replicas captures the owner's shares in doubt
    /// under the lock a vote answers under. It settles only once the frontier reaches the
    /// commit head AND k of the new replicas hold each captured share. A captured share no
    /// longer in doubt is swapped for the head read after it.
    #[test]
    fn a_change_settles_only_once_the_new_replicas_hold_every_share_in_doubt() {
        let acks = Arc::new(ReplicaAcks::default());
        let sa = acks.prepare_stream();
        assert!(
            sa.is_none(),
            "no prepares before the cluster replicates them"
        );
        acks.configure(prepares_config(1, &["a"], 1), Head::default);
        let sa = acks.prepare_stream().unwrap();
        let a = acks.attach("a", Some(&sa));
        let sb = acks.prepare_stream().unwrap();
        let b = acks.attach("b", Some(&sb));
        sa.assigned(b"x", at(10, 1));
        sa.assigned(b"y", at(10, 2));
        a.ack(at(10, 2));
        let in_doubt = |xs: &[&[u8]], seqno: u64| Head {
            pos: Pos::commit(seqno),
            in_doubt: xs.iter().map(|x| Box::<[u8]>::from(*x)).collect(),
        };
        assert_eq!(acks.settled_version(|| in_doubt(&[b"x", b"y"], 10)), 1);
        // b replaces a: x and y were in doubt when the change was read.
        acks.configure(prepares_config(1, &["b"], 2), || {
            in_doubt(&[b"x", b"y"], 10)
        });
        b.ack(Pos::commit(10));
        assert_eq!(
            acks.settled_version(|| in_doubt(&[b"x", b"y"], 10)),
            1,
            "b is at the commit head, but holds neither share"
        );
        // b's stream sends x, and b acknowledges it.
        sb.assigned(b"x", at(10, 1));
        b.ack(at(10, 1));
        assert_eq!(acks.settled_version(|| in_doubt(&[b"x", b"y"], 10)), 1);
        // y was decided since (its commit at 12): swapped for a commit target at the head.
        assert_eq!(
            acks.settled_version(|| in_doubt(&[b"x"], 12)),
            1,
            "b hasn't applied y's commit"
        );
        b.ack(Pos::commit(12));
        assert_eq!(acks.settled_version(|| in_doubt(&[b"x"], 12)), 2);
    }

    #[test]
    fn too_few_healthy_replicas_refuse_a_write() {
        let acks = configured(2, &["a", "b"]);
        let _a = acks.attach("a", None);
        assert_eq!(acks.admit("p1").unwrap_err().code, "Unavailable");
        let _b = acks.attach("b", None);
        acks.admit("p1").unwrap();
        // At k = 0 nothing is checked.
        acks.configure(config(0, &["a", "b"], 2), || Pos::commit(0).into());
        acks.admit("p1").unwrap();
        let mut out = Rendered::default();
        acks.render("p1", &mut out);
        assert_eq!(out.refused, "{partition=\"p1\"} 1\n");
    }

    #[test]
    fn a_replica_that_stops_acknowledging_a_waiting_write_is_unhealthy() {
        let acks = configured(1, &["a"]);
        let a = acks.attach("a", None);
        a.ack(Pos::commit(1));
        let long_ago = Instant::now() - STALL - Duration::from_millis(1);
        let mut inner = acks.lock();
        inner.nodes.get_mut("a").unwrap().moved = long_ago;
        assert_eq!(
            inner.healthy(Instant::now()),
            1,
            "idle: healthy on its stream"
        );
        // A write that waited past STALL, and timed out: still uncovered.
        inner.uncovered.note(Pos::commit(2), long_ago);
        assert_eq!(
            inner.healthy(Instant::now()),
            0,
            "a write waited past STALL"
        );
        // Its acknowledgement covers it: healthy again.
        drop(inner);
        a.ack(Pos::commit(2));
        assert_eq!(acks.lock().healthy(Instant::now()), 1);
        assert!(acks.lock().uncovered.is_empty());
    }

    /// simp724's N1 on #2238: two writes timed out, and one replica covers only the first.
    /// The second stays uncovered, so the replica that acknowledged neither stays unhealthy
    /// (with a single "oldest", the first's cover forgot it).
    #[test]
    fn every_timed_out_write_stays_uncovered_until_the_frontier_passes_it() {
        let acks = configured(1, &["a", "b"]);
        let a = acks.attach("a", None);
        let b = acks.attach("b", None);
        a.ack(Pos::commit(1));
        b.ack(Pos::commit(1));
        let long_ago = Instant::now() - STALL - Duration::from_millis(1);
        {
            let mut inner = acks.lock();
            for e in inner.nodes.values_mut() {
                e.moved = long_ago;
            }
            inner.uncovered.note(Pos::commit(2), long_ago);
            inner.uncovered.note(Pos::commit(3), long_ago);
            assert_eq!(inner.healthy(Instant::now()), 0);
        }
        // a covers 2 (the frontier at k = 1): a moved, b didn't, and 3 is still uncovered.
        a.ack(Pos::commit(2));
        let inner = acks.lock();
        assert_eq!(inner.uncovered.positions(), [Pos::commit(3)]);
        assert_eq!(inner.healthy(Instant::now()), 1, "a alone: b still stalled");
        drop(inner);
        drop(b);
    }

    fn nodes(of: &[&str]) -> Vec<String> {
        replicas(of)
    }

    /// An ASYNC partition at k = 1 of replica `a`, in a map of nodes n1..n3.
    fn fallback(k: u32) -> Arc<ReplicaAcks> {
        let acks = Arc::new(ReplicaAcks::default());
        acks.configure(
            AckConfig {
                fallback: true,
                nodes: nodes(&["n1", "n2", "n3"]),
                ..config(k, &["a"], 1)
            },
            || Pos::commit(0).into(),
        );
        acks
    }

    async fn pending(acks: &Arc<ReplicaAcks>, gate: &Arc<WriteGate>, pos: Pos) -> bool {
        tokio::time::timeout(Duration::from_millis(50), acks.wait(pos, gate))
            .await
            .is_err()
    }

    /// PR 2b: a short ASYNC partition takes the write, and answers it without its
    /// acknowledgement only once a round's majority recorded the start, of this map's node
    /// set (simp724's P2); then it leaves through a recorded clear.
    #[tokio::test]
    async fn an_async_partition_answers_uncovered_only_once_its_start_is_recorded() {
        let acks = fallback(1);
        let gate = leased_gate();
        acks.admit("p1").unwrap();
        assert_eq!(acks.degraded_from(), Some(Pos::default()));
        assert_eq!(acks.lease_mark(), Some(Mark::From(Pos::default(), 0)));
        // Not recorded: the write waits.
        assert!(pending(&acks, &gate, Pos::commit(5)).await);
        // Recorded over another node set: still not.
        acks.marked(Mark::From(Pos::default(), 0), &nodes(&["n1", "n2"]));
        assert!(pending(&acks, &gate, Pos::commit(5)).await);
        // A waiting write is answered the moment the record lands.
        let waiting = {
            let (acks, gate) = (Arc::clone(&acks), Arc::clone(&gate));
            tokio::spawn(async move { acks.wait(Pos::commit(5), &gate).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        acks.marked(Mark::From(Pos::default(), 0), &nodes(&["n1", "n2", "n3"]));
        assert_eq!(waiting.await.unwrap().unwrap(), 0);
        // And a later one at once.
        assert_eq!(acks.wait(Pos::commit(6), &gate).await.unwrap(), 0);
        // A node-set change: counted again before anything else is answered uncovered.
        acks.configure(
            AckConfig {
                fallback: true,
                nodes: nodes(&["n1", "n2", "n3", "n4", "n5"]),
                ..config(1, &["a"], 2)
            },
            || Pos::commit(0).into(),
        );
        assert!(pending(&acks, &gate, Pos::commit(7)).await);
        // The replica is back, but hasn't acknowledged 6: no clear yet, and a write waits
        // for its acknowledgement as usual.
        let a = acks.attach("a", None);
        a.ack(Pos::commit(4));
        assert_eq!(acks.lease_mark(), Some(Mark::From(Pos::default(), 0)));
        a.ack(Pos::commit(6));
        assert_eq!(acks.lease_mark(), Some(Mark::Clear));
        assert!(pending(&acks, &gate, Pos::commit(8)).await);
        // The clear recorded: out of the fallback.
        acks.marked(Mark::Clear, &nodes(&["n1", "n2", "n3", "n4", "n5"]));
        assert_eq!(acks.degraded_from(), None);
        assert_eq!(acks.lease_mark(), None);
        let mut out = Rendered::default();
        acks.render("p1", &mut out);
        assert_eq!(out.degraded, "{partition=\"p1\"} 0\n");
        assert_eq!(out.degraded_total, "{partition=\"p1\"} 1\n");
    }

    /// Short again once its clear went out (#2332): the grantors that answered that round
    /// may hold CLEAR, so the start's record is given up with the clear. Nothing is answered
    /// uncovered until a round taken after the clear records the start again: not on the
    /// clear's own echo counted late, and not on an echo of a start taken before the clear
    /// (rounds can overlap).
    #[tokio::test]
    async fn short_again_after_its_clear_went_out_waits_for_the_start_to_be_recorded_again() {
        let acks = fallback(1);
        let gate = leased_gate();
        let a = acks.attach("a", None);
        a.ack(Pos::commit(3));
        // a stalls: a write waited past STALL for a position it never acknowledged.
        {
            let long_ago = Instant::now() - STALL - Duration::from_millis(1);
            let mut inner = acks.lock();
            inner.nodes.get_mut("a").unwrap().moved = long_ago;
            inner.uncovered.note(Pos::commit(4), long_ago);
        }
        acks.admit("p1").unwrap();
        let from = Pos { seqno: 3, n: 1 };
        assert_eq!(acks.degraded_from(), Some(from), "just past the frontier");
        // A start taken before any clear, as a round in flight across it would carry.
        assert_eq!(acks.lease_mark(), Some(Mark::From(from, 0)));
        acks.marked(Mark::From(from, 0), &nodes(&["n1", "n2", "n3"]));
        assert_eq!(acks.wait(Pos::commit(4), &gate).await.unwrap(), 0);
        a.ack(Pos::commit(4));
        // The clear goes out: from here the grantors that answer it record CLEAR.
        assert_eq!(acks.lease_mark(), Some(Mark::Clear));
        // Short again before its echoes are counted: a round is asked for at once.
        let kick = Arc::new(Notify::new());
        acks.set_kick(Arc::clone(&kick));
        drop(a);
        acks.admit("p1").unwrap();
        tokio::time::timeout(Duration::from_millis(50), kick.notified())
            .await
            .expect("a round asked to record the start again");
        assert_eq!(acks.degraded_from(), Some(from), "the start kept");
        // A write now waits: the record was given up with the clear.
        assert!(pending(&acks, &gate, Pos::commit(5)).await);
        // The clear's own echo, counted late: ignored, still in the fallback.
        acks.marked(Mark::Clear, &nodes(&["n1", "n2", "n3"]));
        assert_eq!(acks.degraded_from(), Some(from));
        assert!(pending(&acks, &gate, Pos::commit(5)).await);
        // An echo of the start taken before the clear, from a round that overlapped it:
        // ignored too.
        acks.marked(Mark::From(from, 0), &nodes(&["n1", "n2", "n3"]));
        assert!(pending(&acks, &gate, Pos::commit(5)).await);
        // A round taken now carries the start again, and its echo records it.
        assert_eq!(acks.lease_mark(), Some(Mark::From(from, 1)));
        let waiting = {
            let (acks, gate) = (Arc::clone(&acks), Arc::clone(&gate));
            tokio::spawn(async move { acks.wait(Pos::commit(5), &gate).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        acks.marked(Mark::From(from, 1), &nodes(&["n1", "n2", "n3"]));
        assert_eq!(waiting.await.unwrap().unwrap(), 0);
        let mut out = Rendered::default();
        acks.render("p1", &mut out);
        assert_eq!(out.degraded_total, "{partition=\"p1\"} 1\n", "one entry");
    }

    /// #2334 (audit120): an owner reopened without its own record of an earlier fallback
    /// that enters a new one before any round tells it of the old: every write up to its
    /// visible seqno at open may have been answered uncovered, so the new fallback ends
    /// only once the replicas hold them, whatever the new start. One that opened with
    /// nothing written ends as soon as a replica is healthy.
    #[tokio::test]
    async fn a_fallback_entered_after_a_reopen_covers_what_came_before_it() {
        let acks = fallback(1);
        acks.opened_at(10);
        // Later calls in the same open change nothing.
        acks.opened_at(20);
        // Short at once (no replica yet): a fresh fallback at (0, 0).
        acks.admit("p1").unwrap();
        assert_eq!(acks.degraded_from(), Some(Pos::default()));
        assert_eq!(acks.lease_mark(), Some(Mark::From(Pos::default(), 0)));
        // The replica attaches and acknowledges its stored token, below what the earlier
        // run may have answered: no clear.
        let a = acks.attach("a", None);
        a.ack(Pos::commit(9));
        assert_eq!(acks.lease_mark(), Some(Mark::From(Pos::default(), 0)));
        // Once it holds the writes up to the visible seqno at open: the clear.
        a.ack(Pos::commit(10));
        assert_eq!(acks.lease_mark(), Some(Mark::Clear));

        // Opened with nothing written: nothing earlier to cover.
        let fresh = fallback(1);
        fresh.opened_at(0);
        fresh.admit("p1").unwrap();
        let a = fresh.attach("a", None);
        a.ack(Pos::commit(1));
        assert_eq!(fresh.lease_mark(), Some(Mark::Clear));
    }

    /// A grantor's earlier start lowers the owner's (it lost its own); a reopen resumes
    /// the fallback until the replicas hold every write up to the visible seqno (P1).
    #[tokio::test]
    async fn a_lower_echo_and_a_reopen_cover_more() {
        let acks = fallback(1);
        acks.admit("p1").unwrap();
        let a = acks.attach("a", None);
        a.ack(Pos::commit(9));
        drop(a);
        // Entered at (0, 0) before the ack; a lower echo can't go below it.
        acks.lower_from(Pos::default());
        assert_eq!(acks.degraded_from(), Some(Pos::default()));

        let reopened = fallback(1);
        reopened.resume(Pos::commit(3), 10);
        assert_eq!(reopened.lease_mark(), Some(Mark::From(Pos::commit(3), 0)));
        reopened.lower_from(Pos::commit(2));
        assert_eq!(reopened.degraded_from(), Some(Pos::commit(2)));
        let a = reopened.attach("a", None);
        a.ack(Pos::commit(9));
        assert_eq!(reopened.lease_mark(), Some(Mark::From(Pos::commit(2), 0)));
        a.ack(Pos::commit(10));
        assert_eq!(reopened.lease_mark(), Some(Mark::Clear));
        // REFUSE (no fallback) never resumes at k = 0.
        let plain = configured(0, &["a"]);
        plain.resume(Pos::commit(3), 10);
        assert_eq!(plain.lease_mark(), None);
    }
}
