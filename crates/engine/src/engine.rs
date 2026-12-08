#[cfg(feature = "test-hooks")]
pub(crate) mod hooks;
mod info;

pub use info::{DbInfo, FamilyStorage, FeedStorage, LevelStorage, TableStorage};

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arc_swap::ArcSwap;
use pigeonhole_cache::BlockCache;
use pigeonhole_compaction::MergeRegistry;
use pigeonhole_format::key::compare;
use pigeonhole_format::manifest::{Edit, FamilyKind, FamilyOptions};
use pigeonhole_format::shm::ViewRecord;
use pigeonhole_format::value::ValueTag;
use pigeonhole_format::wal::{BatchBuilder, Mutation, WalRecord};
use pigeonhole_format::{
    Durability, FamilyId, Kind, Lsn, ManifestVersion, Seqno, StreamId, TableId, TabletId, Timestamp,
};
use pigeonhole_io::{ErrorKind, FileRef, Locality, OpenOptions, VfsRef};
use pigeonhole_memtable::{ArenaRegion, MemtableReader, ShardArena};
use pigeonhole_pager::Pager;
use pigeonhole_runtime::{
    PoolDriver, Runtime, RuntimeConfig, ShardDriver, ShardId, Submitter, Waiter, WorkerPool,
    completion,
};
use pigeonhole_shm::{Presence, Role as ShmRole, ShmConfig, ShmRegion, WriterLock};
use pigeonhole_sst::SstWriterOptions;
use pigeonhole_wal::{Recovery, SpareSegments, Wal, WalStream, discover_streams, stream_path};
use smallvec::SmallVec;

use crate::catalog::{Catalog, FamilyMeta, MergeKind};
use crate::flush::{SstSink, write_memtable};
use crate::manifest::{self, ManifestWriter, ReqKind};
use crate::read::{self, get_in};
use crate::shard::{
    BalanceConfig, COLD_PASSES, CloseState, CommitReq, CoordinateReq, CrossRefusal, LoadSlot,
    Locks, MaintenanceGuard, Padded, ReplayedKind, Reply, ShardMetrics, ShardMsg, ShardState,
    Shared, VisibilityCounts, WatermarkWaiters, bucket_floor, split_by_shard,
};
use crate::snapshot::{
    LiveSeqnos, LiveSnapshot, LiveViews, MemSet, SeqnoPin, ShardMems, SstSet, TabletEntry,
    TabletMap, View, ViewPin,
};
use crate::write::{COUNTER_TS, Submission, Validate};

/// The shards a commit writes to: inline for up to four (no allocation per commit, #320).
pub(crate) type Shards = smallvec::SmallVec<[ShardId; 4]>;
use crate::{
    CellData, CellVisitor, EngineOptions, Error, PendingCheck, PendingCommit, Predicate, ReadSpec,
    ReduceSpec, Reduced, Reducer, Result, RowCacheStats, RowData, ScanCursor, ScanSpec, Snapshot,
    Txn, WriteBatch,
};

/// Whether this handle may write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// The one writer process.
    Writer,
    /// A read-only process: no shard threads, no WAL, reads the writer's memtables through
    /// shared memory.
    Reader,
}

/// A family as the catalog knows it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FamilyInfo {
    /// Id.
    pub id: FamilyId,
    /// Name.
    pub name: String,
    /// Persisted policy.
    pub options: FamilyOptions,
}

/// One tablet as [`Engine::tablets`] reports it (D332, ICR 0142). Not part of the stable API.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct TabletStats {
    /// Its table's name.
    pub table: String,
    /// Inclusive start row; empty is unbounded.
    pub start: Vec<u8>,
    /// Exclusive end row; `None` is unbounded.
    pub end: Option<Vec<u8>>,
    /// Bytes of the SSTs it references, a shared SST's divided among its tablets.
    pub bytes: u64,
    /// Its shard's moving average of rows written to it per balancer interval.
    pub write_load: f64,
}

/// A table as the catalog knows it. Immutable; adding a family publishes a new `TableInfo`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TableInfo {
    /// Id.
    pub id: TableId,
    /// Name.
    pub name: String,
    /// Families in creation order.
    pub families: Vec<FamilyInfo>,
}

impl TableInfo {
    /// Looks up a family by name.
    pub fn family(&self, name: &str) -> Option<&FamilyInfo> {
        self.families.iter().find(|f| f.name == name)
    }
}

/// The outcome of a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitInfo {
    /// The commit's seqno.
    pub seqno: Seqno,
    /// The durability level actually applied.
    pub durability: Durability,
}

/// One durability level's commit latency histogram ([`Metrics::commit_latency_buckets`]):
/// commits per half-power-of-two bucket, bucket `b` starting at
/// [`Engine::commit_latency_floor(b)`](Engine::commit_latency_floor) nanoseconds. A newtype
/// because the standard library has no `Default` for arrays this long.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LatencyBuckets(pub [u64; 64]);

impl Default for LatencyBuckets {
    fn default() -> Self {
        Self([0; 64])
    }
}

/// Counters and latencies.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct Metrics {
    /// Commits per durability level, indexed by `Durability as usize`.
    pub commits: [u64; 4],
    /// Commit latency in nanoseconds (p50, p99, p99.9) per durability level.
    pub commit_latency_nanos: [[u64; 3]; 4],
    /// The commit latency histograms those percentiles come from, per durability level,
    /// summed over shards since open: [`Engine::commit_latency_buckets`]'s buckets, read in
    /// the same pass (ICR 0115).
    pub commit_latency_buckets: [LatencyBuckets; 4],
    /// Flushes completed.
    pub flushes: u64,
    /// Compactions completed.
    pub compactions: u64,
    /// Flushes that failed (retried on a backoff; the WAL keeps their data).
    pub flush_failures: u64,
    /// Compactions that failed or could not start (their slot backs off, then retries).
    pub compaction_failures: u64,
    /// Compactions an application's background worker held when the shard took them back
    /// (the close, or a dropped worker; D284), dropped before their commit: not failures,
    /// their slots compact again.
    pub compactions_reclaimed: u64,
    /// Application-owned background workers (D284), summed over shards: tasks a shard took
    /// back from the workers' queue because no worker made a pass for 10 ms (workers
    /// configured but not driven), and flushes a wait for memtable room took back from a
    /// worker that held them without running them. Both stay 0 while the workers are driven.
    pub background_take_backs: (u64, u64),
    /// Write stalls and total stalled nanoseconds: the sum of `room_stalls` and
    /// `pacing_stalls`, kept as it was before the split (ICR 0054).
    pub stalls: (u64, u64),
    /// Waits for memtable arena room (D124): commits held until a flush frees room. A count
    /// of waits begun and the nanoseconds spent in them, summed over shards.
    pub room_stalls: (u64, u64),
    /// L0 pacing (D119): commits held by the token bucket while L0 is too deep, until
    /// compaction catches up. A count of pacing spans begun and the nanoseconds spent in
    /// them, summed over shards.
    pub pacing_stalls: (u64, u64),
    /// Block cache lookups that hit and that missed since open (#57). A miss is a block read
    /// from the file; with the cache disabled (`block_cache_bytes` 0) nothing is counted.
    pub block_cache: (u64, u64),
    /// Bytes of SST top indexes and filters pinned in the block cache by open SST readers
    /// (D215). They count against the capacity and are never evicted: past about half of it,
    /// index partitions and data blocks no longer stay cached and a cold get costs two reads
    /// rather than one. Size `block_cache_bytes` to at least twice this.
    pub block_cache_pinned: u64,
    /// The block cache's capacity in bytes (`EngineOptions::block_cache_bytes`).
    pub block_cache_capacity: u64,
    /// Times `block_cache_pinned` rose past half of `block_cache_capacity` since open: a
    /// warning that the cache is too small for the open SSTs' metadata (D215). Counted at
    /// most once until the pinned bytes fall below 40% of the capacity again.
    pub block_cache_pinned_warnings: u64,
    /// Eviction passes in the block cache and the row cache that stopped early, leaving a
    /// shard over capacity until its next insert, because one insert would have freed more
    /// than a stack buffer holds (#1559 A: what an insert takes out is freed after the shard's
    /// lock). A statistic for benchmarks.
    pub cache_deferred_evictions: (u64, u64),
    /// Passes that flushed slots pinning a WAL checkpoint (a shard's own, past
    /// `EngineOptions::wal_pin_bytes`, or at another shard's request), and the memtables
    /// they froze below the size threshold (#137). Flushes per pass is the cost of the
    /// bound: many small L0 SSTs per pass mean cold slots spread over many shards.
    pub unpin: (u64, u64),
    /// WAL rollovers that synced the full segment on a shard thread because no spare slot
    /// was ready (decision D30's exception, #19).
    pub wal_inline_syncs: u64,
    /// Times a shard held a group back because its WAL stream's segment was nearly full
    /// while that segment's header still waited for the previous segment's sync (#19).
    /// Expected to stay near 0.
    pub wal_rollover_blocks: u64,
    /// File growths and the nanoseconds they held the page allocator across a `fallocate`
    /// and a `sync_all` (#28, #182).
    pub file_growths: (u64, u64),
    /// File growths ahead of need (64 MiB each, outside the allocator lock, the sync
    /// submitted to the I/O backend), and the nanoseconds their `fallocate`s took on the
    /// allocating thread.
    pub file_growths_ahead: (u64, u64),
    /// Free blocks punched (given back to the filesystem, D333) since open, and the
    /// nanoseconds the punches took on the background worker.
    pub file_punches: (u64, u64),
    /// Bytes those punches gave back.
    pub file_punch_bytes: u64,
    /// Gauge: free bytes that are holes now. The file's length less this is about what it
    /// occupies on disk.
    pub file_punched_bytes: u64,
    /// Punch passes started, and punches that failed. A filesystem that cannot punch fails
    /// once, and punching stops until the next open; any other failure ends its pass, and the
    /// next waits for new free space, or for the first manifest commit (a flush, compaction or
    /// catalog change, say) 10 s after the failure.
    pub file_punch_passes: (u64, u64),
    /// File reads made synchronously inside async reads: a separated value too large to
    /// cache (D196, #398), a block the cache could not keep, or a read that missed too
    /// often. Zero when async reads never block their executor thread.
    pub async_sync_reads: u64,
    /// Idle parks of the shards' engine-owned threads (after their idle spin, D198), and
    /// submits or notifications that found a shard asleep and woke it, summed over shards
    /// (ICR 0027). Per commit, they show how often a commit pays a shard wakeup. An
    /// application-owned shard sleeps in the application's loop: only its wakes count.
    pub shard_idle: (u64, u64),
    /// Nanoseconds the shards' engine-owned threads spent in work turns (handling messages,
    /// running their tasks; not spinning or parked), summed over shards (D217, ICR 0033).
    /// Its rise over an interval, divided by the interval, is how many shards' worth of
    /// work the store did. Application-owned shards count nothing.
    pub shard_busy_nanos: u64,
    /// Bytes of the shards' memtable arenas taken by memtables, in whole chunks, as of the
    /// arenas' last chunk taken or given back, summed over shards (D316 A2, ICR 0116).
    pub memtable_bytes: u64,
    /// The shards' memtable arenas' size, summed over shards (D316 A2).
    pub memtable_limit: u64,
    /// Group syncs' in-flight time, summed over shards (D248's `sync_busy_nanos`): each
    /// sync in flight adds its own time, so over the group syncs finished it's the mean sync
    /// time even with several in flight. Group syncs only, those of groups with a
    /// `GroupSync` member: a `Sync` commit's own sync isn't in it. Published at each group
    /// sync's start and finish (D316 A3, ICR 0116).
    pub group_sync_nanos: u64,
    /// Bytes this database's files read since open, at their size on disk, readahead
    /// included (D332, ICR 0142). The engine's own estimate of its device reads: reads the
    /// OS page cache served count too, and metadata such as the manifest is included.
    pub device_read_bytes: u64,
    /// Bytes this database's files wrote since open: the WAL's, flushes' and compactions'
    /// (D332, ICR 0142). Syncs, writeback hints and punches count nothing.
    pub device_write_bytes: u64,
    /// Nanoseconds the compaction pool's threads spent in slices of the shards' flushes and
    /// compactions, summed over shards (D256). Its rise over an interval, divided by the
    /// interval, is how many threads' worth of pool work the store did; zero with the pool
    /// off (that work is inside `shard_busy_nanos` then).
    pub shard_pool_busy_nanos: u64,
    /// Nanoseconds the shards' engine-owned threads spent in their spin before parking
    /// (D198), summed over shards (D256); not in `shard_busy_nanos`. Its rise over an
    /// interval, divided by the interval, is how many threads' worth of polling the store
    /// did: awake time its clients caused without work behind it.
    pub shard_spin_time_nanos: u64,
    /// Caller-runs (#1176): turns committing clients ran on the shards that handled a
    /// message, summed over shards; 0 with it off.
    pub caller_turns: u64,
    /// Caller-runs (#1176): lost wakes the drivers' 100 ms park backstop recovered, summed
    /// over shards: a shard had work when its driver's park ran out and no notify had
    /// signalled it (#1502). Should stay 0; 0 with caller-runs off.
    pub caller_backstop_wakes: u64,
    /// Nanoseconds client commits spent in flight, from submit to reply, summed over the
    /// commits every shard completed (D257), plus each cross-shard commit's time from
    /// submit to the decision at every participant (D262). Its rise over an interval,
    /// divided by the interval, is the mean number of commit rounds in flight (Little's
    /// law): the concurrency packing sizes the active shards by, at most the clients with
    /// a commit outstanding times the shards a commit occupies.
    pub shard_commit_inflight_nanos: u64,
    /// Blocking waits for a commit's reply (`PendingCommit::wait`, `Engine::commit`) that
    /// parked their thread after the D198 spin (ICR 0027). Async waits never park.
    pub commit_parks: u64,
    /// Reader slots in use and the slot count, `(active, total)` (#693 D1). Both 0 in a
    /// reader process.
    pub reader_slots: (u64, u64),
    /// Reader slots the writer freed because their process was gone (#833).
    pub reader_slots_reclaimed: u64,
    /// How far behind the current view and visible seqno the oldest reader pin is, `(views,
    /// seqnos)`: `(0, 0)` with no pin. A pin that keeps falling behind holds the writer's
    /// memtables and extents, and eventually stalls commits into `Busy` (#693 D1).
    pub reader_pin_lag: (u64, u64),
    /// How many of the threads an engine-owned open started are pinned to a CPU of their
    /// own (D235), and how many it started (shards and compaction threads): `(pinned,
    /// started)`. Both 0 for an application-owned or closed engine.
    pub pinned_threads: (u64, u64),
    /// Of the threads an engine-owned open started, the compaction threads confined to
    /// `EngineOptions::compaction_cpu_set` rather than pinned (ICR 0134).
    pub confined_threads: u64,
    /// Why threads are unpinned although `pin_threads` asked for them: the platform has no
    /// hard thread affinity (macOS), a CPU quota is narrower than the affinity set, too few
    /// free CPUs in the affinity set (other pinned databases in this process hold the rest;
    /// with room for the shards but not the compaction threads, only the compaction threads
    /// are unpinned, D252), or the OS refused (some threads unpinned). `None` when every
    /// thread is pinned or pinning is off (D235).
    pub unpinned: Option<&'static str>,
    /// Commit waits (blocking and async) that found their seqno not yet visible and
    /// registered as waiters on the global watermark (D19, D227, ICR 0023), and the waiters already listed in the
    /// registry part each registration joined (a queue depth: registration no longer scans
    /// for a duplicate). Waits per commit near 0 mean the watermark is not what commits
    /// wait on (#154).
    pub visibility_waits: (u64, u64),
    /// Wake passes over that list (a watermark publish that reached a registered seqno), and
    /// the async commits they woke.
    pub visibility_wakes: (u64, u64),
    /// Registrations and wake passes that found the list's lock held by another thread.
    pub visibility_contended: u64,
    /// Cross-shard commits' two-phase rounds and the PREPAREs participants refused, by
    /// reason (ICR 0043).
    pub cross_shard: CrossShardMetrics,
    /// Transactions across partitions (D329, ICR 0148): the rounds of shares prepared and
    /// logged here, each in doubt until decided.
    pub external_prepares: u64,
    /// The decides taken on those rounds, `(commit, abort)`, the resolver's included.
    pub external_decides: (u64, u64),
    /// Change-feed readers' external shares (D329, ICR 0148), `(held, evicted)`: shares a
    /// reader held, each from its PREPARE until the reader reads its decision (one read
    /// again after a rewind counts again), and held shares evicted past a reader's
    /// read-ahead cutoff (#2185), to be read again later.
    pub feed_external: (u64, u64),
    /// The drift gauge (D271, ICR 0064): how far the largest default timestamp handed out is
    /// ahead of the clock now, and the largest such lead at any reservation since open, in
    /// µs. Both 0 while the clock leads.
    pub default_ts_lead_micros: (u64, u64),
}

/// Cross-shard commits' two-phase rounds and refusals since open, summed over shards
/// (ICR 0043; [`Metrics::cross_shard`]).
///
/// A participant that refuses a PREPARE makes the round abort everywhere, and the commit
/// runs again in a new round (or fails with [`Error::Busy`] at the write-stall timeout,
/// D241). `refused_rounds` over the cross-shard commits in an interval is the wasted rounds
/// per commit; `rounds - refused_rounds` counts the rounds that committed or failed for
/// another reason (a conflict, an I/O error). One refused round can hold several refusals,
/// one per refusing participant.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CrossShardMetrics {
    /// Two-phase rounds decided, by every coordinator.
    pub rounds: u64,
    /// Rounds that a participant refused.
    pub refused_rounds: u64,
    /// PREPAREs refused because a row's tablet was being split, merged or moved, or had
    /// moved to another shard (D145).
    pub refused_moved: u64,
    /// PREPAREs refused because the participant had no arena room for the share (ICR 0042).
    pub refused_room: u64,
    /// PREPAREs refused because they overlapped a row of an undecided share another commit
    /// prepared there (D249, ICR 0045). Retried once it is decided; not a conflict.
    pub refused_pending_overlap: u64,
    /// Commits so refused that read a row the overlapping share then committed a write to,
    /// after their snapshot: they fail with [`Error::Conflict`] at once instead of retrying
    /// into a validation failure (D276, ICR 0066). Once per commit, by its coordinator,
    /// however many participants found it doomed.
    pub failed_fast: u64,
    /// Singles held back behind an undecided share (D263), once per group
    /// that held them.
    pub share_waits: u64,
    /// The time shards had at least one single held back behind an
    /// undecided share (D263), summed over shards.
    pub share_wait_nanos: u64,
    /// Always 0 since D271: a blind write over an undecided share's write is admitted, so no
    /// PREPARE is chained (D267's chaining went). Kept for the API (ICR 0056).
    pub chained: u64,
    /// Always 0 since D271: nothing chains, so nothing is wounded (D267). Kept for the API.
    pub wounds: u64,
    /// The most attempts (two-phase rounds) one committed cross-shard commit that only
    /// writes took, over every coordinator since open (ICR 0056). Only commits that
    /// committed count: one that gave up with `Busy` at the write-stall timeout never shows
    /// here, so read it together with the `Busy` failures.
    pub max_attempts_blind: u64,
    /// The same for commits that read (validated reads): with no hard bound on their
    /// refusals (D249, D263, D267), the worst case seen. Committed commits only, as above.
    pub max_attempts_reading: u64,
}

/// One shard's share of the work, for benchmarks that check writes spread over shards
/// (issue #51). Counters are cumulative since open; take two and subtract for a phase.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShardStats {
    /// Commits the shard applied, summed over durability levels.
    pub commits: u64,
    /// Tablets the shard owns in the current view, over every table.
    pub tablets: u64,
    /// Splits, merges and moves the shard completed.
    pub splits: u64,
    /// See [`ShardStats::splits`].
    pub merges: u64,
    /// See [`ShardStats::splits`].
    pub moves: u64,
    /// Nanoseconds the shard's engine-owned thread spent in work turns, not spinning or
    /// parked (D217, ICR 0033); zero for an application-owned shard. Its rise over a phase,
    /// divided by the phase's length, is the fraction of the time the shard was busy.
    pub busy_nanos: u64,
    /// Nanoseconds of group-sync in-flight time: the integral over time of the shard's group
    /// syncs in flight (D248), as of the last sync submitted or completed. Its rise over an
    /// interval, divided by the interval (capped at 1), is the sync utilization packing
    /// counts as busy. Zero for `Buffered` and `None` commits.
    pub sync_busy_nanos: u64,
    /// Nanoseconds the compaction pool's threads spent in slices of this shard's flushes
    /// and compactions (D256); zero with the pool off (they run inside the shard's turns
    /// and count in `busy_nanos`). Its rise over an interval, divided by the interval, is
    /// the pool term packing adds to the shard's turn busy.
    pub pool_busy_nanos: u64,
    /// Nanoseconds the shard's engine-owned thread spent in its spin before parking (D198:
    /// polling for the next message after handling one), not in `busy_nanos` (D256; the
    /// spin window is `EngineOptions::shard_spin_nanos`). Its rise over an interval, divided
    /// by the interval, is how much of the time the shard was awake without work: since
    /// D257 reported, not a packing term. Zero for an application-owned shard.
    pub spin_time_nanos: u64,
    /// Nanoseconds the client commits this shard completed spent in flight, from submit to
    /// reply (D257), plus the cross-shard shares it decided, from submit to the decision
    /// (D262). Its rise over an interval, divided by the interval, is the mean number of
    /// commit rounds in flight at the shard: summed over shards, the concurrency packing
    /// sizes the active shards by.
    pub commit_inflight_nanos: u64,
    /// WAL rollovers of the shard's stream that reused the oldest change-feed-retained
    /// segment because no free or prepared segment was ready (D310,
    /// [`WalCounters::retained_taken`](pigeonhole_wal::WalCounters::retained_taken)): each
    /// cut the feed's history by a segment early instead of making the writer wait. A count
    /// of rollovers; expected to stay 0, and 0 with the feed off.
    pub feed_retained_taken: u64,
}

/// The lock-page byte range of the superblock-less file check (decision D59).
const INTERRUPTED_CREATE_MAX: u64 = 64 * 1024;

/// A reader process's attachment to the writer's shared memory.
struct ReaderState {
    file: FileRef,
    presence: Mutex<Option<Presence>>,
    shm: Mutex<Attachment>,
    /// `(manifest version, catalog, the file the manifest was read from)` as last loaded.
    catalog: Mutex<(ManifestVersion, Arc<Catalog>, FileRef)>,
    /// The last view built from the region, by view version.
    view: Mutex<Option<Arc<View>>>,
    shards: usize,
    registry: Arc<MergeRegistry>,
}

/// What a reader used in a process other than the one that opened it fails with
/// (`Unsupported`, perf287's review of #898, F1). A forked child inherits the reader's file
/// handle, which on Linux shares the parent's open file description: a slot it claimed
/// through it would share locks with the parent's, so each could release the other's and
/// the child's slot would outlive it.
pub(crate) const FORKED_READER: &str =
    "this reader was opened in another process (fork); open a new reader here";

/// What a writer engine used in a process other than the one that opened it fails with
/// (`Unsupported`, #901): a forked child has none of its shard, compaction or I/O threads,
/// shares its descriptors (on Linux its open file descriptions) and its shared-memory
/// arenas, which the parent keeps writing and reclaiming. Any operation there would hang
/// or read memory the parent reuses.
pub(crate) const FORKED_ENGINE: &str =
    "this database was opened in another process (fork); open it again here";

/// The error a writer-process handle (an engine, a snapshot) fails with in a forked child.
#[cold]
pub(crate) fn forked() -> Error {
    Error::Unsupported(FORKED_ENGINE)
}

/// Claims a reader slot through `file`, its liveness lock taken through that handle (#693
/// PR 3). Refused in a process other than `opened_in` (a forked child, [`FORKED_READER`]).
/// The reader abandons its previous slot before every re-claim, so `file` holds no slot's
/// liveness byte here: the claim would skip such a byte, costing a slot (perf287's review
/// of #898, S2).
fn claim_slot(
    shm: &ShmRegion,
    process: pigeonhole_io::ProcessId,
    file: &FileRef,
    opened_in: u32,
) -> Result<pigeonhole_shm::ReaderSlot> {
    if pigeonhole_io::sys::process_id() != opened_in {
        return Err(Error::Unsupported(FORKED_READER));
    }
    debug_assert!(
        (0..u64::from(shm.reader_slot_usage().1)).all(|i| {
            file.holds(pigeonhole_format::superblock::READER_LOCK_BASE + i)
                .is_none()
        }),
        "a reader claims a slot through a handle that holds another slot's liveness byte"
    );
    Ok(shm.claim_reader_slot_locked(process, file)?)
}

/// A reader process's attachment to one region generation.
struct Attachment {
    shm: ShmRegion,
    /// This generation's slot and the pins its live snapshots hold there (#693 PR 2).
    pins: Arc<crate::snapshot::ReaderPins>,
    /// This generation's row cache (D281): built at each attach, so a re-attach (a writer
    /// restart, a recovery, a handover) starts empty and never compares against another
    /// generation's watermarks. `None` when the reader's row cache is off.
    row_cache: Option<Arc<crate::row_cache::RowCaches>>,
}

/// A reader process's row cache over `shm`'s watermarks (D281), `None` when `options` turn
/// it off.
fn reader_row_cache(
    options: &EngineOptions,
    shm: &ShmRegion,
) -> Option<Arc<crate::row_cache::RowCaches>> {
    let epochs = crate::row_cache::RowEpochs::new(shm.row_epochs());
    // A writer that does not raise the slots (its row cache off): no cache here, never one
    // keyed on slots that stay 0.
    if !epochs.maintained() {
        return None;
    }
    crate::row_cache::RowCaches::new(
        options.row_cache_bytes,
        options.row_cache_max_row,
        options.row_cache_families.clone(),
        Arc::new(epochs),
    )
    .map(Arc::new)
}

/// Everything behind an [`Engine`] (and the handle a [`Txn`] keeps).
pub(crate) struct Inner {
    pub(crate) shared: Arc<Shared>,
    /// One handle on `shared` per shard, for pending commits (D236).
    shard_refs: Box<[Arc<ShardRef>]>,
    role: Role,
    /// Refuses writes, catalog changes and maintenance with `ReadOnly`: a reader process, or
    /// a writer opened read-only by `read_only_fallback` (ICR 0059), which writes nothing.
    read_only: bool,
    /// Whether this database is a replica (D315 PR 3; simp724's R6): its state table exists.
    /// Then only a primary's changes apply (logged batches, `apply_catalog`); local writes
    /// and catalog changes are refused with `ReadOnly`, since they'd take the ids the
    /// primary assigns next, or silently diverge the mirror. Set at open, and by the first
    /// apply; promotion to a primary (a later change) clears it.
    replica: AtomicBool,
    /// Set by `promote` (#1436, ICR 0125; simp724's P1), under the manifest exclusion, in the
    /// catalog change that drops the state table: one way, it refuses every apply, state
    /// store and `begin_replication` after it, so an apply racing the promote can't bring the
    /// table, the bit or the gate back. In memory only: after a reopen the missing table
    /// refuses them ("not a replica").
    promoted: Arc<AtomicBool>,
    /// D338: a promote is converting the replica's inert prepares (its `promoting` row is
    /// durable): applies and decides are refused until it ends. Loaded at open from the row,
    /// as a writable open finishes the promote (ICR 0149).
    promoting: AtomicBool,
    /// D338 (perf2's should-fix on #2337): every apply holds it read from its `promoting`
    /// check through its commit, and a promote's conversion holds it write to set the flag,
    /// so no apply that passed the check commits after the conversion read the rows.
    promote_gate: std::sync::RwLock<()>,
    options: EngineOptions,
    path: PathBuf,
    runtime: Mutex<Option<Runtime<ShardState>>>,
    application_owned: bool,
    /// Application-owned mode's background workers (D284): closed first by the close, which
    /// takes what they hold back to the shards; and, until the open hands them out, the
    /// workers themselves.
    workers: std::sync::OnceLock<WorkerPool>,
    unclaimed_workers: Mutex<Vec<PoolDriver>>,
    closing: AtomicBool,
    reader: Option<ReaderState>,
    /// Longest stored value a WAL record and a memtable entry carry (decision D16): a
    /// longer put is separated into a blob file when it is routed (#230). Atomic so a test
    /// can shrink it (`Engine::set_inline_value_limit`).
    max_value: AtomicUsize,
    /// Async commits' backpressure (D210); writer only.
    admission: Option<Arc<crate::admission::Admission>>,
    /// The process that opened it ([`pigeonhole_io::sys::process_id`]). In any other process
    /// (a forked child's copy) every entry point fails with `Unsupported` and close and drop
    /// do nothing (#901, and #898 for a reader).
    opened_in: u32,
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inner")
            .field("role", &self.role)
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// Unpinned tries of `Engine::get_latest` before it takes a pinned snapshot.
const GET_LATEST_TRIES: u32 = 4;

/// An open database. `Send + Sync`; share it with `Arc`.
///
/// ```
/// use pigeonhole_engine::{Engine, EngineOptions, FamilyOptions, ReadSpec, ValueRef, WriteBatch};
/// use pigeonhole_io::sim::SimVfs;
///
/// # fn main() -> pigeonhole_engine::Result<()> {
/// let mut options = EngineOptions::new(SimVfs::new(1));
/// options.create_if_missing = true;
/// options.shards = 2;
/// options.memtable_budget = 4 << 20;
/// let db = Engine::open("/db/data.phdb".as_ref(), options)?;
///
/// let pages = db.create_table("pages", &[("meta".into(), FamilyOptions::default())])?;
/// let meta = pages.family("meta").unwrap().id;
/// let mut wb = WriteBatch::new();
/// wb.put(pages.id, meta, b"com.example/a", b"status", None, ValueRef::Bytes(b"200"))?;
/// let info = db.commit(wb, None)?;
///
/// let snap = db.snapshot()?;
/// assert!(snap.seqno() >= info.seqno);
/// let cell = db.get(&snap, pages.id, meta, b"com.example/a", b"status")?.unwrap();
/// assert_eq!(cell.value(), ValueRef::Bytes(b"200"));
/// let row = db.read_row(&snap, pages.id, b"com.example/a", &ReadSpec::default())?.unwrap();
/// assert_eq!(row.cells.len(), 1);
/// // Flush to an SST; the same reads now come from the page file.
/// db.flush()?;
/// let snap = db.snapshot()?;
/// let cell = db.get(&snap, pages.id, meta, b"com.example/a", b"status")?.unwrap();
/// assert_eq!(cell.value(), ValueRef::Bytes(b"200"));
/// db.close()?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Engine {
    inner: Arc<Inner>,
}

/// [`Inner::fast_admit`]'s outcome: a charge (none when unbounded) to submit with, or the
/// admission to wait on.
/// The engine's shared state as one shard's commits reach it (D236): one handle per shard,
/// each in its own cache lines, so the reference count a pending commit takes is its shard's
/// alone rather than one every committing thread writes.
#[derive(Debug)]
#[repr(align(128))]
pub(crate) struct ShardRef(Arc<Shared>);

impl std::ops::Deref for ShardRef {
    type Target = Shared;
    fn deref(&self) -> &Shared {
        &self.0
    }
}

/// What [`Inner::route_and_send`] did with a commit's request.
pub(crate) enum Routed<C> {
    /// Sent to `target`; the commit's waiter, whether a wait may spin, and the admission
    /// charge it took (`()` for a commit that takes none).
    Sent {
        target: ShardId,
        waiter: Waiter<Result<crate::write::Settled>>,
        spins: bool,
        charge: C,
    },
    /// Built and held back, to send once admitted.
    Held(Prepared),
}

/// How [`Inner::route_and_send`] admits a request once it knows its shard (D236): a
/// blocking commit takes no admission ([`NoAdmission`]); an async one charges its shard's
/// count (`(&Admission, bytes)`). Generic, so the blocking path compiles to no admission
/// code at all.
pub(crate) trait Admitter {
    type Charge;
    /// The charge on `target`, or `None` to hold the request back.
    fn admit(self, target: ShardId) -> Option<Self::Charge>;
}

/// No admission: every request is sent.
pub(crate) struct NoAdmission;

impl Admitter for NoAdmission {
    type Charge = ();
    #[inline(always)]
    fn admit(self, _: ShardId) -> Option<()> {
        Some(())
    }
}

impl Admitter for (&crate::admission::Admission, u64) {
    type Charge = crate::admission::Charge;
    #[inline(always)]
    fn admit(self, target: ShardId) -> Option<crate::admission::Charge> {
        self.0.try_fast(usize::from(target.0), self.1)
    }
}

/// A routed commit request not yet sent ([`Inner::route_and_send`]).
pub(crate) struct Prepared {
    /// The shard it goes to: its only shard, or a cross-shard commit's coordinator.
    pub(crate) target: ShardId,
    msg: ShardMsg,
    waiter: Waiter<Result<crate::write::Settled>>,
    spins: bool,
}

pub(crate) enum FastAdmit {
    Charged(crate::admission::Charge),
    Wait(crate::Admit),
}

/// Which embedding mode an open uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    EngineOwned,
    ApplicationOwned,
}

/// The seqno ceiling the shared-memory counter starts from after recovery.
fn first_seqno(ceiling: Seqno, max_replayed: Seqno) -> Seqno {
    ceiling.max(max_replayed + 1).max(1)
}

/// Chunks per arena by default (#1212, D302; 256 before).
const ARENA_CHUNKS: usize = 1024;

/// Chunks of an arena per slot it serves (#1212, D302; 4 before): a slot written to takes a
/// chunk, usually two before it freezes, and frozen memtables keep theirs until flushed (the
/// first four), and each snapshot held across a flush pins a generation of memtables, at
/// least a chunk per slot (the rest).
const CHUNKS_PER_SLOT: usize = 16;

/// Most `(tablet, family)` slots an arena of `arena_len` bytes in `chunk` chunks serves: one
/// per [`CHUNKS_PER_SLOT`] chunks, 64 at the default chunk count, as before D302.
pub(crate) fn max_slots(arena_len: usize, chunk: usize) -> usize {
    arena_len / chunk.max(1) / CHUNKS_PER_SLOT
}

/// The arena chunk size (D136, #104, #283, D302): at least 1024 chunks per arena, so every
/// shard serves 64 slots whatever the budget with 16 chunks each, and smaller still when
/// the tablets placed at open need more (a reopen with fewer shards after splits, or many
/// tables and families with tablet changes off). Never below 1 KiB.
///
/// A memtable holds at least one chunk however little it holds, and each held snapshot pins
/// the memtables of its generation, so snapshots held across flushes pin `snapshots ×
/// slots` chunks. 256 chunks of 4 per slot let 8 of them take a 32-slot shard's whole
/// arena (#1212).
fn arena_chunk_size(arena_len: usize, placed_slots: usize) -> usize {
    let mut chunk = (arena_len / ARENA_CHUNKS).clamp(1024, ShardArena::DEFAULT_CHUNK);
    if max_slots(arena_len, chunk) < placed_slots {
        chunk = arena_len / (CHUNKS_PER_SLOT * placed_slots);
    }
    chunk.max(1024) & !63
}

fn block_cache(bytes: usize, _shards: usize) -> Arc<BlockCache> {
    Arc::new(if bytes == 0 {
        BlockCache::disabled()
    } else {
        // The cache's own default (up to 64 shards of at least 256 KiB), not one per engine
        // shard: every reader thread reads through it, so one engine shard meant one lock
        // for all of them (#18).
        BlockCache::new(bytes, 0)
    })
}

/// The `(tablet, family)` slots one record writes on one shard.
type Slots = Vec<(TabletId, FamilyId)>;

/// An external PREPARE's fields at replay (D329): what reinstalling it needs beside its batch.
struct ExternalStash {
    xid: Arc<[u8]>,
    participants: Vec<StreamId>,
    /// The rows it read on its shard, for its read holds.
    read: Vec<(TableId, Vec<u8>)>,
}

/// The tablets in-doubt external shares hold, each with the shard whose stream logged the
/// share (D329, perf2's M1 on #2000). Tablet owners aren't persisted: a reopen places every
/// tablet again, so a tablet that moved before a prepare would land on another shard than
/// the share's holds, and its writes would pass them. Open pins these tablets to the
/// logging shard before it places the rest. A read-only pre-pass over the WAL with
/// recovery's own in-doubt rule, run only when tablet changes are on and the file has
/// `incompat` bit 2. `Unsupported` if two in-doubt shares from different streams touch one
/// tablet, which no run of this build leaves (a tablet change touching an in-doubt share
/// is given up).
fn external_pins(
    vfs: &VfsRef,
    path: &Path,
    db_id: [u8; 16],
    catalog: &Catalog,
    shards: usize,
    silent_ok: bool,
) -> Result<HashMap<TabletId, ShardId>> {
    // Each external PREPARE: (stream, id) -> (coordinator, participants, rows).
    #[allow(clippy::type_complexity)]
    let mut shares: HashMap<
        (StreamId, Seqno),
        (StreamId, Vec<StreamId>, Vec<(TableId, Vec<u8>)>),
    > = HashMap::new();
    let mut prepared: HashSet<(StreamId, Seqno)> = HashSet::new();
    let mut decided: HashMap<(StreamId, Seqno), Vec<StreamId>> = HashMap::new();
    let mut aborted: HashSet<(StreamId, Seqno)> = HashSet::new();
    for stream in discover_streams(vfs, path)? {
        let checkpoint = catalog
            .checkpoints
            .get(&stream)
            .copied()
            .unwrap_or_default();
        let mut rec = Recovery::open_read_only(vfs, path, stream, db_id, checkpoint)?;
        rec.accept_silent(silent_ok);
        // Tagged batches only behind `incompat` bit 2 (D329 2b): this pass runs only with it.
        rec.accept_xid(true);
        while let Some((_, record)) = rec.next_record()? {
            match record {
                WalRecord::Prepare { seqno, .. } => {
                    prepared.insert((stream, seqno));
                }
                WalRecord::ExternalPrepare {
                    seqno,
                    coordinator,
                    share,
                } => {
                    prepared.insert((stream, seqno));
                    let mut rows = Vec::new();
                    if let Some(batch) = share.batch() {
                        for m in batch.iter() {
                            let m = m?;
                            rows.push((m.table, m.row.to_vec()));
                        }
                    }
                    for r in share.reads() {
                        let r = r?;
                        rows.push((r.table, r.row.to_vec()));
                    }
                    shares.insert(
                        (stream, seqno),
                        (coordinator, share.participants().iter().collect(), rows),
                    );
                }
                WalRecord::Commit {
                    seqno,
                    participants,
                }
                | WalRecord::Decision {
                    seqno,
                    participants,
                    ..
                } => {
                    decided.insert((stream, seqno), participants.iter().collect());
                }
                WalRecord::ExternalAbort { seqno, share, .. } => {
                    aborted.insert((stream, seqno));
                    // Its shares are settled: drop the rows of those read already (perf2's
                    // nit), so the pass keeps rows of undecided shares only.
                    for p in share.participants().iter() {
                        shares.remove(&(p, seqno));
                    }
                }
                _ => {}
            }
        }
    }
    let map = TabletMap::build(1, &catalog.tablets());
    let mut pins: HashMap<TabletId, ShardId> = HashMap::new();
    for ((stream, seqno), (coordinator, participants, rows)) in &shares {
        // Recovery's rule: in doubt when every participant's PREPARE is here and neither a
        // complete decision nor an abort is.
        let complete = decided
            .get(&(*coordinator, *seqno))
            .is_some_and(|ps| ps.iter().all(|p| prepared.contains(&(*p, *seqno))));
        let in_doubt = !complete
            && !aborted.contains(&(*coordinator, *seqno))
            && participants
                .iter()
                .all(|p| prepared.contains(&(*p, *seqno)));
        // A stream past the shard count is a layout change, which open refuses later.
        if !in_doubt || stream.0 as usize >= shards {
            continue;
        }
        let shard = ShardId(stream.0 as u16);
        for (table, row) in rows {
            let Some((tablet, _)) = map.route(*table, row) else {
                continue;
            };
            match pins.insert(tablet, shard) {
                Some(other) if other != shard => {
                    return Err(Error::Unsupported(
                        "in-doubt external transactions logged by two shards touch one tablet, \
                         which this build never leaves: decide them with the build that \
                         prepared them",
                    ));
                }
                _ => {}
            }
        }
    }
    Ok(pins)
}

/// A replayed record of one stream, kept until every stream is read and the cross-shard
/// decisions are resolved.
struct ReplayedRecord {
    end: Lsn,
    seqno: Seqno,
    kind: ReplayedRecordKind,
}

enum ReplayedRecordKind {
    Single { slots: Vec<(TabletId, FamilyId)> },
    Prepare { coordinator: StreamId },
    Commit,
}

/// The rounds of a full compaction with tablet changes on (issue #94). A tablet that moves
/// during a round can leave a shard before its round reached it and reach one whose round
/// is over, so a round during which a tablet change finished is followed by another; the
/// balancer starts no change while one runs (`Shared::full_compactions`), so the rounds end
/// once the changes in flight at the start have finished.
#[derive(Debug)]
struct CompactRounds {
    shared: Arc<Shared>,
    table: Option<TableId>,
    /// `Shared::tablet_epoch` when the current round was sent.
    epoch: u64,
}

impl CompactRounds {
    fn new(shared: &Arc<Shared>, table: Option<TableId>) -> Option<Self> {
        if !shared.balance.enabled {
            return None;
        }
        shared.full_compactions.fetch_add(1, Ordering::AcqRel);
        Some(Self {
            shared: Arc::clone(shared),
            table,
            epoch: shared.tablet_epoch.load(Ordering::Acquire),
        })
    }

    /// The next round's replies, if a tablet change finished during the last one.
    fn again(&mut self) -> Option<Result<Vec<Waiter<Result<()>>>>> {
        let epoch = self.shared.tablet_epoch.load(Ordering::Acquire);
        if epoch == self.epoch {
            return None;
        }
        self.epoch = epoch;
        Some(compact_round(&self.shared, self.table))
    }
}

impl Drop for CompactRounds {
    fn drop(&mut self) {
        self.shared.full_compactions.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Asks every shard to compact its slots (of `table`) into the last level.
fn compact_round(shared: &Shared, table: Option<TableId>) -> Result<Vec<Waiter<Result<()>>>> {
    let mut waiters = Vec::with_capacity(shared.shards);
    for i in 0..shared.shards {
        let (tx, rx) = completion();
        shared
            .submitter(ShardId(i as u16))
            .submit(ShardMsg::CompactAll { table, reply: tx })?;
        waiters.push(rx);
    }
    Ok(waiters)
}

impl Engine {
    /// Opens (or creates) the database as the writer: takes the writer lock, reads the
    /// superblock and manifest, sets up shared memory, replays every WAL stream, resolves
    /// prepared cross-shard commits, and starts the shards (in engine-owned mode).
    pub fn open(path: &Path, options: EngineOptions) -> Result<Arc<Engine>> {
        let (engine, _) =
            Self::open_writer(path, options, Mode::EngineOwned, None).map_err(|(e, _)| e)?;
        engine.finish_promote();
        Ok(engine)
    }

    /// Opens the database an engine closed with [`Engine::close_for_reopen`] left, on the
    /// writer lock and presence that close kept (D265): as [`Engine::open`], without taking
    /// them, so no other writer could open the file in between and no reader removed its
    /// shared memory. The WAL is replayed as after a crashed writer. `path` must be the
    /// handover's file (`InvalidArgument` otherwise). On an error the handover comes back
    /// with it, the locks still held, so the caller can try again without opening the window
    /// (D265's budget: an `Io` at reopen retries). For `pigeonhole`'s automatic recovery
    /// (#620); not a stable API.
    #[doc(hidden)]
    pub fn open_with(
        path: &Path,
        options: EngineOptions,
        handover: Handover,
    ) -> std::result::Result<Arc<Engine>, (Error, Handover)> {
        match Self::open_writer(path, options, Mode::EngineOwned, Some(handover)) {
            Ok((engine, _)) => {
                engine.finish_promote();
                Ok(engine)
            }
            // A failed open always gives the handover back (the locks move into the engine
            // as its last step); the `None` arm is unreachable by construction.
            Err((e, handover)) => Err((
                e,
                handover.unwrap_or_else(|| Handover {
                    locks: None,
                    path: path.to_path_buf(),
                }),
            )),
        }
    }

    /// Opens in application-owned mode: as [`Engine::open`], but returns one [`EngineShard`]
    /// per shard for the application to drive instead of starting threads. Starts no
    /// shard or compaction threads (the Vfs may still run its own I/O threads; the default
    /// `PreadVfs` runs 2-16), so a nonzero `options.compaction_threads` fails with
    /// `InvalidArgument` before anything is opened (decision D40).
    ///
    /// After [`Engine::close`], keep driving each shard until [`EngineShard::closed`]
    /// returns `Some`, then drop it: the shards finish their in-flight work, flush,
    /// checkpoint and sync their streams as part of the close, and `run_once` returns
    /// `false` while that I/O is in flight (the wakeup fires when it completes).
    ///
    /// A thread that drives a shard (it last ran [`EngineShard::run_once`]) must not block
    /// on shard work, and the engine refuses rather than deadlock (decision D88): `commit`,
    /// `check_and_mutate`, `Txn::commit`, `flush` and `compact` fail there with
    /// [`Error::InvalidArgument`] before submitting anything, and [`PendingCommit::wait`]
    /// on an already-submitted commit fails with [`Error::WouldDeadlock`] (the commit will
    /// apply; await its future from the event loop). A thread holding a shard it has never
    /// run is not detected: run the shard before committing from that thread. Catalog
    /// changes (`create_table`, `add_family`, `drop_table`) and `shrink` only wait for the
    /// manifest writer and may be called from any thread.
    pub fn open_application_owned(
        path: &Path,
        options: EngineOptions,
    ) -> Result<(Arc<Engine>, Vec<EngineShard>)> {
        if options.background_workers != 0 {
            return Err(Error::InvalidArgument(
                "background_workers needs Engine::open_application_owned_with, which hands \
                 the workers out (D284)"
                    .to_owned(),
            ));
        }
        let owned = Self::open_application_owned_with(path, options)?;
        Ok((owned.engine, owned.shards))
    }

    /// As [`Engine::open_application_owned`], also handing out `options.background_workers`
    /// background workers (D284) for the application to drive from threads it owns, as it
    /// drives the shards: flush and compaction then run on them, not in slices on the
    /// shards. Still starts no threads (decision D40).
    ///
    /// The engine's close never waits for the application to drive a worker: it takes
    /// what the workers hold back to the shards (flushes finish there; compactions are
    /// dropped and run again after the next open), waiting only for a slice a worker is
    /// running at that moment. A worker that is never driven delays its tasks until the
    /// shards take them back (10 ms after a pass by any worker, or 2 ms into a wait for
    /// memtable room), which `Submitter`-level counters record.
    pub fn open_application_owned_with(path: &Path, options: EngineOptions) -> Result<AppOwned> {
        if options.compaction_threads != 0 {
            return Err(Error::InvalidArgument(
                "compaction_cores must be 0 in application-owned mode (decision D40)".to_owned(),
            ));
        }
        let (engine, shards) =
            Self::open_writer(path, options, Mode::ApplicationOwned, None).map_err(|(e, _)| e)?;
        // D338 (perf2's should-fix on #2337): a mid-promote file's flag is set here too, so no
        // decide runs before the caller's `promote` finishes it.
        engine.finish_promote();
        let workers = std::mem::take(
            &mut *engine
                .inner
                .unclaimed_workers
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
        .into_iter()
        .map(|driver| BackgroundWorker {
            driver,
            engine: Arc::clone(&engine.inner),
        })
        .collect();
        Ok(AppOwned {
            engine,
            shards: shards.unwrap_or_default(),
            workers,
        })
    }

    /// `open_writer_inner`, keeping the locks out of the engine until it is fully open: on an
    /// error they come back (with a handover, the one that came in), so a reopen can retry
    /// without releasing them (D265).
    #[allow(clippy::type_complexity)]
    fn open_writer(
        path: &Path,
        options: EngineOptions,
        mode: Mode,
        handover: Option<Handover>,
    ) -> std::result::Result<(Arc<Engine>, Option<Vec<EngineShard>>), (Error, Option<Handover>)>
    {
        let handed_over = handover.is_some();
        let mut held = match handover {
            Some(Handover { locks, path: from }) => {
                if from != path {
                    return Err((
                        Error::InvalidArgument(format!(
                            "open_with: {} is not the handover's file {}",
                            path.display(),
                            from.display()
                        )),
                        Some(Handover { locks, path: from }),
                    ));
                }
                locks.map(|l| *l)
            }
            None => None,
        };
        match Self::open_writer_inner(path, options, mode, &mut held) {
            Ok(opened) => Ok(opened),
            Err(e) => Err((
                e,
                handed_over.then(|| Handover {
                    locks: held.map(Box::new),
                    path: path.to_path_buf(),
                }),
            )),
        }
    }

    /// `held`: the locks of a handover (D265), or `None` to take them; filled at step 3 and
    /// moved into the engine as the last step, so an error leaves them in `held`.
    fn open_writer_inner(
        path: &Path,
        options: EngineOptions,
        mode: Mode,
        held: &mut Option<Locks>,
    ) -> Result<(Arc<Engine>, Option<Vec<EngineShard>>)> {
        if options.shards.max(options.default_shards) > 1 << 16 {
            return Err(Error::InvalidArgument("at most 65536 shards".to_owned()));
        }
        if options.memtable_budget < 2 * ShardArena::DEFAULT_CHUNK as u64 / 4 {
            return Err(Error::InvalidArgument(
                "memtable_budget must be at least 128 KiB".to_owned(),
            ));
        }
        // Every file of the database counts its bytes (D332, ICR 0142).
        let io = Arc::new(pigeonhole_io::IoCounters::new());
        let mut options = options;
        // The backend itself, for the clock reads on the commit path and the runtime's: only
        // opens need the counting wrapper, and a clock read through it costs an extra call
        // (#2063's callgrind: about 40 instructions a commit).
        let clock_vfs = Arc::clone(&options.vfs);
        options.vfs = crate::io_count::CountingVfs::wrap(Arc::clone(&options.vfs), Arc::clone(&io));
        let vfs = Arc::clone(&options.vfs);
        let registry = Arc::new(options.merge_operators.clone());

        // Create first, then open through the normal path (the writer lock comes first).
        if !vfs.exists(path)? {
            // A read-only open (ICR 0109) never creates the file.
            if !options.create_if_missing || options.read_only {
                return Err(Error::Io(pigeonhole_io::Error::new(
                    ErrorKind::NotFound,
                    "open database",
                )));
            }
            match Pager::create(&vfs, path) {
                Ok(pager) => drop(pager),
                Err(pigeonhole_pager::Error::Io(e)) if e.kind == ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e.into()),
            }
        }

        // 1. The lock handle: the local-filesystem check, then the writer byte. The check
        //    comes first (#147): it only reads (`fstatfs`), and on a network filesystem
        //    without lock support taking the lock fails with a bare I/O error instead.
        //    A handover (D265) brings the handle with both locks held: nothing to take.
        //    A true read-only open (#1348, ICR 0109 amendment) opens the handle read-only
        //    and takes the writer byte shared: it works on read-only media, read-only opens
        //    run beside one another, and a writer can't start under one, nor one under a
        //    running writer.
        let (file, writer_lock) = match held.as_ref() {
            // The handover's lock must be the one this open takes: a shared one for a
            // read-only open, an exclusive one otherwise (simp724's G1 on #1570).
            Some(locks) if locks.shared != options.read_only => {
                return Err(Error::InvalidArgument(format!(
                    "a handover holds the writer lock {}, but the open is {}",
                    if locks.shared { "shared" } else { "exclusive" },
                    if options.read_only {
                        "read-only"
                    } else {
                        "writable"
                    },
                )));
            }
            Some(locks) => (locks.file.clone(), None),
            None => {
                let mut open_opts = OpenOptions::read();
                open_opts.write = !options.read_only;
                let file = vfs.open(path, open_opts)?;
                check_local(&file, options.allow_fuse)?;
                let writer_lock = if options.read_only {
                    WriterLock::acquire_shared(&file)?
                } else {
                    WriterLock::acquire(&file)?
                };
                (file, Some(writer_lock))
            }
        };
        let identity = file.identity()?;

        // 2. The page file and the manifest. A file this build may read but not write (a
        //    read-only-compatible feature bit it does not know, D269) opens read-only under
        //    `read_only_fallback` (ICR 0059): `no_writes`, and nothing below writes to it.
        // `read_only` (ICR 0109) asks for that open whatever the file needs.
        let mut no_writes = options.read_only;
        let opened = match Pager::open(&vfs, path, !no_writes) {
            Ok(o) => o,
            Err(pigeonhole_pager::Error::Format(
                pigeonhole_format::Error::UnsupportedFeature { .. },
            )) if options.read_only_fallback => {
                no_writes = true;
                Pager::open(&vfs, path, false)?
            }
            // A newer build's file is intact: say so, not "no valid superblock".
            Err(pigeonhole_pager::Error::Format(
                e @ (pigeonhole_format::Error::UnsupportedFeature { .. }
                | pigeonhole_format::Error::UnsupportedVersion { .. }),
            )) => return Err(e.into()),
            Err(pigeonhole_pager::Error::Format(e)) => {
                return Err(interrupted_create(path, &file, e)?);
            }
            Err(e) => return Err(e.into()),
        };
        let db_id = opened.db_id();
        // What the change feed's last session recorded (D310's amendment): an unset shard
        // count takes its stream count, and an open that doesn't mention the feed its
        // settings, so neither ends the feed's history by accident.
        // With the feed set, it's read too, but only for its retention: reported beside this
        // session's (`FeedStorage::previous_retention_bytes`) and kept by `feed_keep_last`
        // (#1786). A failed read there means no previous retention, never a failed open
        // (simp724's S1 on #1917): `open_session` reads the sidecar itself. Not on a
        // read-only open, which writes no session (feed1248's N2).
        let last_session =
            if options.shards == 0 || (options.feed.is_none() && options.feed_inherit) {
                crate::feed::last_session(&vfs, path, db_id)?
            } else if options.feed.is_some() && !options.read_only {
                crate::feed::last_session(&vfs, path, db_id).unwrap_or(None)
            } else {
                None
            };
        let shards = match (options.shards, &last_session) {
            (0, Some(last)) if last.streams > 0 => last.streams as usize,
            // The application's default, else one per physical core (ICR 0132).
            (0, _) if options.default_shards > 0 => options.default_shards,
            (0, _) => pigeonhole_io::sys::default_shards(),
            (n, _) => n,
        };
        // The change feed's sequence check (D310 §2.2): the superblock's sequence before any
        // root commit of this open.
        let opened_at = opened.sequence();
        // And its checksum: a trailing RootIntent of the last session is decided by both
        // (D315 amendment, #1504).
        let opened_root = crate::feed::OpenedRoot {
            sequence: opened_at,
            checksum: opened.checksum(),
        };
        // The clean flag is informational only: WAL replay is never skipped (decision D57).
        let _clean = opened.clean_shutdown();
        let (mut catalog, manifest_extents) =
            manifest::load(&opened, shards, Arc::clone(&registry))?;
        // With tablet changes on, owners are placed within the arenas' slot budgets below.
        catalog.reassign(shards);
        // Refuse what will be refused before `finish`, which may upgrade the file's
        // superblocks: a refused open must leave an older file as it was (#496). An
        // unregistered merge operator opens read-only under `read_only_fallback`.
        if catalog.has_unknown_merge && !options.read_only_fallback && !options.read_only {
            let name = catalog
                .tables()
                .flat_map(|t| t.families.iter())
                .map(|f| f.options.merge_operator.clone())
                .find(|n| !n.is_empty() && registry.get(n).is_none())
                .unwrap_or_default();
            return Err(Error::UnknownMergeOperator(name));
        }
        no_writes |= catalog.has_unknown_merge;
        let opened = if no_writes {
            opened.into_read_only()
        } else {
            opened
        };
        let mut live = manifest_extents;
        live.extend(catalog.data_extents());
        // `finish` upgrades an older file's superblocks before anything below writes
        // (current-version bytes behind older superblocks are what an older build skips as
        // torn, #774). A read-only pager neither syncs nor upgrades: a `no_writes` open
        // leaves the file exactly as it was.
        let pager = Arc::new(opened.finish(live)?);
        open_data_file(&vfs, path, &pager, options.direct_io, !no_writes)?;
        if let Some((block, from)) = options.grow_ahead
            && !no_writes
        {
            pager.set_grow_ahead(block, from)?;
        }
        let read_only = no_writes;
        // The change feed (D310): the session's sidecar entry, written and synced before any
        // WAL segment; then every root commit of this open appends its sequence.
        // An open that doesn't mention the feed takes the last session's settings.
        let mut options = options;
        if options.feed.is_none()
            && options.feed_inherit
            && let Some(last) = &last_session
        {
            // Every table the last session fed dropped since: nothing to feed, so the open
            // records the feed off rather than a session that feeds no table (cli692).
            let inherited = last.feed_options(&catalog);
            if inherited.tables.as_ref().is_none_or(|t| !t.is_empty()) {
                options.feed = Some(inherited);
            }
        }
        if options.feed_keep_last
            && let Some(f) = options.feed.as_mut()
            && let Some(last) = &last_session
        {
            f.retention_bytes = f.retention_bytes.max(last.retention_bytes);
        }
        let feed = if no_writes {
            None
        } else {
            crate::feed::open_session(
                &vfs,
                path,
                db_id,
                &catalog,
                &options,
                shards,
                opened_root,
                last_session.as_ref().map(|l| l.retention_bytes),
            )?
        };
        if let Some(f) = &feed {
            let weak = Arc::downgrade(f);
            pager.on_root_commit(Box::new(move |sequence| {
                if let Some(f) = weak.upgrade() {
                    f.note_root(sequence);
                }
            }));
            // Before each root commit writes: its intent, so a process crash between the
            // superblock and its Root entry is told from a gap (D315 amendment, #1504).
            let weak = Arc::downgrade(f);
            pager.on_root_intent(Box::new(move |sequence, checksum| {
                if let Some(f) = weak.upgrade() {
                    f.note_intent(sequence, checksum);
                }
            }));
            // Root commits of this open before the observer: only `finish`'s upgrade of an
            // older file's superblocks. They are this session's, so record them; replay,
            // recovery's checkpoint edits and repairs all come after (simp724's Q1, #1316).
            for sequence in opened_at + 1..=pager.sequence() {
                f.note_root(sequence);
            }
        }
        let mut wal_opts = options.wal;
        wal_opts.retain_segments = feed.as_ref().map_or(0, |f| f.retain_segments);
        wal_opts.feed_session = feed.as_ref().map_or(0, |f| f.session);

        // 3. Shared memory under a new generation, then presence (D37). On a handover the
        //    presence is already held on this handle: the region's `present(file)` is a
        //    no-op re-take (shared to shared, same owner), and D37's "not already present"
        //    constraint is not hit, since a handover's old region has the current layout
        //    version (`alone()` is reached only for another version).
        let mut shm_config = ShmConfig::new(shards as u32);
        shm_config.arena_bytes = options.memtable_budget;
        shm_config.reader_slots = options.reader_slots.max(1);
        shm_config.dir = options.shm_dir.clone();
        shm_config.first_seqno = first_seqno(catalog.counters.seqno_ceiling, 0);
        shm_config.row_epoch_slots = crate::row_cache::table_slots(options.row_cache_bytes);
        // The slots are raised only with the writer's own row cache on, and the header says
        // so: readers cache only then (D281; a raise on every commit cost the cache-off
        // commit shapes 1.5%).
        shm_config.row_epochs_maintained = options.row_cache_bytes > 0;
        // A true read-only open (#1348) serves only its own process: its arenas and words go
        // in a private region with the same layout, and no region is created for readers.
        let shm = if options.read_only {
            ShmRegion::in_memory(db_id, &shm_config)
        } else {
            ShmRegion::open(&vfs, &file, identity, db_id, ShmRole::Writer, &shm_config)?
        };
        // Where the session publishes a stop of its sidecar appends for reader processes,
        // and a stop this open's own root commits already made (D315 amendment, #1869).
        if let Some(f) = &feed {
            f.publish_to(shm.clone());
        }
        // A new generation, so new zero slots: reader processes re-attach, which clears their
        // caches (D281; every writer open, a recovery's and a handover's too, builds one).
        let row_epochs = Arc::new(crate::row_cache::RowEpochs::new(shm.row_epochs()));
        if held.is_none() {
            // No presence for a true read-only open: there's no region to clean up, and it
            // mustn't count as another process with the database open.
            let presence = if options.read_only {
                None
            } else {
                Some(Presence::acquire(&file)?)
            };
            *held = Some(Locks {
                _writer: writer_lock.expect("taken at step 1 when there is no handover"),
                presence,
                shared: options.read_only,
                file: file.clone(),
            });
        }

        // 4. Shard states over the arenas. With tablet changes on, every tablet is placed so
        //    no shard holds more slots than its arena serves where the tablets allow, and the
        //    chunk size shrinks when they do not (#104). Off, tablets stay where `shard_for`
        //    puts them, and the chunks are sized the same way for the slots that gives (#283).
        let arena_len = shm.arena(0).2;
        // In-doubt external shares hold their tablets on the shard that logged them (D329,
        // perf2's M1 on #2000). Whether tablet changes are on is this open's choice, and an
        // earlier open's may have moved a tablet, so the pre-pass runs whenever the file may
        // hold external PREPAREs; a read-only open holds nothing, and skips it.
        // Whether the WAL may hold feed-silent batches (D331, ICR 0141): their mark is taken
        // only with `incompat` bit 3, set before the first was appended.
        let silent_ok =
            pager.features().incompat & pigeonhole_format::wal::INCOMPAT_FEED_SILENT != 0;
        let pins = if !no_writes
            && pager.features().incompat & pigeonhole_format::wal::INCOMPAT_EXTERNAL_PREPARE != 0
        {
            external_pins(&vfs, path, db_id, &catalog, shards, silent_ok)?
        } else {
            HashMap::new()
        };
        if !options.tablet_changes
            && pins
                .iter()
                .any(|(&tablet, &shard)| crate::catalog::shard_for(tablet, shards) != shard)
        {
            // Off, every tablet goes to `shard_for`'s shard: one an in-doubt share holds
            // elsewhere (moved by an earlier open) can't be placed there.
            return Err(Error::Unsupported(
                "an in-doubt external transaction holds a tablet a tablet change moved: open \
                 with tablet changes on, and decide it first",
            ));
        }
        // D339: a replica copy's database places every tablet on shard 0.
        let one_shard = options.tablet_changes && options.tablets_on_one_shard;
        let chunk = if options.tablet_changes {
            let base = arena_chunk_size(arena_len, 0);
            let placed = catalog.place(shards, max_slots(arena_len, base), &pins, one_shard);
            arena_chunk_size(arena_len, placed)
        } else {
            arena_chunk_size(arena_len, catalog.max_slots_per_shard(shards))
        };
        let chunk = options.arena_chunk_bytes.unwrap_or(chunk);
        let tablets = Arc::new(TabletMap::build(1, &catalog.tablets()));
        let manifest_version = pager.root().manifest_version;
        let cache = block_cache(options.block_cache_bytes, shards);
        let live_views = Arc::new(LiveViews::default());
        // A memtable's allocation grows a chunk at a time: a threshold at or below one chunk
        // would freeze it at its first insert.
        let freeze_bytes = options.memtable_freeze_bytes.max(2 * chunk as u64);
        let empty_view = View::empty(manifest_version, shards, &registry, &pager, &cache);
        let shared = Arc::new(Shared {
            row_cache: crate::row_cache::RowCaches::new(
                options.row_cache_bytes,
                options.row_cache_max_row,
                options.row_cache_families.clone(),
                Arc::clone(&row_epochs),
            )
            .map(|mut rc| {
                rc.get_fill = options.row_cache_get_fill;
                rc
            }),
            row_epochs: row_epochs.maintained().then_some(row_epochs),
            sst_ids: Arc::new(AtomicU64::new(catalog.counters.next_sst.max(1))),
            blob_ids: Arc::new(AtomicU32::new(catalog.counters.next_blob_file.max(1))),
            live_views: Arc::clone(&live_views),
            tail_index: options.memtable_tail_index,
            application_owned: mode == Mode::ApplicationOwned,
            no_writes,
            lock_file: Some(file.clone()),
            close: CloseState::new(shards),
            metrics: (0..shards).map(|_| ShardMetrics::default()).collect(),
            flushed_through: (0..shards).map(|_| Padded(AtomicU64::new(0))).collect(),
            loads: (0..shards).map(|_| LoadSlot::default()).collect(),
            tablet_loads: (0..shards).map(|_| ArcSwap::default()).collect(),
            io: Arc::clone(&io),
            balance: BalanceConfig {
                enabled: options.tablet_changes,
                interval_nanos: options.balance_interval_nanos,
                min_writes: options.balance_min_writes,
                skew: options.balance_skew,
                split_bytes: options.tablet_split_bytes.max(1),
                // Application-owned shards report no busy time, so packing never acts on
                // them (D217): D213's pinned placement stays.
                pack: options.balance_pack,
                cold_passes: options.balance_cold_passes.unwrap_or(COLD_PASSES),
                one_shard,
            },
            drivers: if mode == Mode::ApplicationOwned {
                crate::waker::Drivers::new(shards)
            } else {
                Default::default()
            },
            memtable_freeze_bytes: freeze_bytes,
            wal_pin_bytes: match options.wal_pin_bytes {
                0 => options.memtable_budget.saturating_mul(2),
                n => n,
            },
            feed: feed.clone(),
            clock_vfs: Arc::clone(&clock_vfs),
            ..Shared::base(
                &vfs,
                &shm,
                shards,
                empty_view,
                &pager,
                &cache,
                &options,
                shm_config.view_buffer_bytes as usize,
                identity,
                path,
            )
        });
        // Both come from `row_cache_bytes > 0`: a shard's apply follows the epochs only with
        // the cache (`follow`).
        debug_assert_eq!(shared.row_epochs.is_some(), shared.row_cache.is_some());
        // D290: the write-through overlays only puts newer than every delete the file holds.
        if let Some(rc) = &shared.row_cache {
            rc.note_delete(
                catalog
                    .ssts
                    .values()
                    .flat_map(|list| list.iter())
                    .filter(|(_, m)| m.deletes > 0)
                    .map(|(_, m)| m.ts_range.1)
                    .max()
                    .unwrap_or(0),
            );
        }
        // Extents the oldest live in-process view alone kept retired are reclaimed as soon
        // as it goes, not at the next manifest commit (a shard's momentary view would
        // otherwise leave them retired on an idle database). Never blocking: it runs on the
        // thread dropping the view. A reader process's unpin still waits for the next
        // commit. Weak: the registry lives in `Shared`.
        let weak = Arc::downgrade(&shared);
        live_views.on_oldest_released(Box::new(move || {
            if let Some(shared) = weak.upgrade() {
                shared.try_reclaim();
            }
        }));
        // A closed instance whose last view outlived its close releases its memory once the
        // view goes (D265): the arena pages are discarded only under the registry's lock, when
        // no view can read them.
        let weak = Arc::downgrade(&shared);
        live_views.on_all_released(Box::new(move || {
            if let Some(shared) = weak.upgrade() {
                shared.release_memory();
            }
        }));
        // Counter checkpoints (D291): a get through one of this writer's views hands its
        // result to the row's shard. Best effort: before the runtime starts, or once the
        // engine is gone or its inbox closed, the checkpoint is dropped.
        if options.counter_checkpoint_steps > 0 {
            pigeonhole_compaction::COUNTER_FOLD_MIN.fetch_min(
                options.counter_checkpoint_steps,
                std::sync::atomic::Ordering::Relaxed,
            );
            let weak = Arc::downgrade(&shared);
            live_views.on_counter_checkpoint(
                options.counter_checkpoint_steps,
                Box::new(move |c: crate::read::CounterCheckpoint| {
                    if let Some(shared) = weak.upgrade()
                        && let Some(submitters) = shared.submitters.get()
                    {
                        let shard = usize::from(c.shard.0);
                        let _ = submitters[shard].submit(ShardMsg::CounterCheckpoint(Box::new(c)));
                    }
                }),
            );
        }
        let mut states: Vec<ShardState> = Vec::with_capacity(shards);
        let flushed: HashMap<(TabletId, FamilyId), Seqno> =
            catalog.flushed.iter().map(|(k, v)| (*k, *v)).collect();
        for i in 0..shards {
            let (region, offset, len) = shm.arena(i as u32);
            let arena = ArenaRegion::new(region, offset, len)?;
            let mut state = ShardState::new(
                ShardId(i as u16),
                Arc::clone(&shared),
                arena,
                chunk,
                Arc::clone(&tablets),
                catalog.counters.ts_floor,
            );
            let stream = StreamId(i as u32);
            state.set_recovery_state(
                flushed.clone(),
                catalog
                    .checkpoints
                    .get(&stream)
                    .copied()
                    .unwrap_or_default(),
                None,
            );
            states.push(state);
        }

        // 5. Replay every WAL stream (whatever the shard count was), then resolve PREPAREs.
        let mut max_seqno = 0;
        let mut recoveries: Vec<(StreamId, Recovery)> = Vec::new();
        let mut stashed: Vec<(StreamId, Seqno, u64, StreamId, Vec<u8>)> = Vec::new();
        // D329: each external PREPARE's xid, participant streams and logged reads, by
        // `(stream, id)` (its batch is in `stashed`), and each external abort's
        // `(coordinator stream, id)`.
        let mut external: HashMap<(StreamId, Seqno), ExternalStash> = HashMap::new();
        let mut external_aborts: HashSet<(StreamId, Seqno)> = HashSet::new();
        // `(coordinator stream, seqno) -> participant streams` of every COMMIT decision.
        // With the seqno and timestamp a DECISION applies the commit at (D263);
        // `None` for a 0.3.0 COMMIT, whose PREPAREs apply at their own.
        #[allow(clippy::type_complexity)]
        let mut commits: HashMap<(StreamId, Seqno), (Vec<StreamId>, Option<(Seqno, u64)>)> =
            HashMap::new();
        let mut replayed: Vec<(StreamId, Vec<ReplayedRecord>)> = Vec::new();
        // Recovered memtables written to SSTs mid-replay when an arena ran short (#143).
        let mut spill = Spilled::new(Arc::clone(&pager));
        spill.refuse = no_writes;
        let streams = discover_streams(&vfs, path)?;
        for &stream in &streams {
            let checkpoint = catalog
                .checkpoints
                .get(&stream)
                .copied()
                .unwrap_or_default();
            let mut rec = if no_writes {
                Recovery::open_read_only(&vfs, path, stream, db_id, checkpoint)?
            } else {
                Recovery::open(&vfs, path, stream, db_id, checkpoint)?
            };
            rec.accept_silent(silent_ok);
            rec.accept_xid(
                pager.features().incompat & pigeonhole_format::wal::INCOMPAT_EXTERNAL_PREPARE != 0,
            );
            let mut records = Vec::new();
            while let Some((end, record)) = rec.next_record()? {
                match record {
                    WalRecord::Batch {
                        seqno,
                        commit_ts,
                        batch,
                    } => {
                        make_room(&shared, &catalog, &mut states, batch.as_bytes(), &mut spill)?;
                        let mut slots = Vec::new();
                        for s in &mut states {
                            slots.extend(
                                s.replay(batch.as_bytes(), seqno, commit_ts)
                                    .map_err(replay_error)?,
                            );
                        }
                        records.push(ReplayedRecord {
                            end,
                            seqno,
                            kind: ReplayedRecordKind::Single { slots },
                        });
                    }
                    WalRecord::Prepare {
                        seqno,
                        commit_ts,
                        coordinator,
                        batch,
                    } => {
                        stashed.push((
                            stream,
                            seqno,
                            commit_ts,
                            coordinator,
                            batch.as_bytes().to_vec(),
                        ));
                        records.push(ReplayedRecord {
                            end,
                            seqno,
                            kind: ReplayedRecordKind::Prepare { coordinator },
                        });
                    }
                    WalRecord::Commit {
                        seqno,
                        participants,
                    } => {
                        let list: Vec<StreamId> = participants.iter().collect();
                        commits.insert((stream, seqno), (list, None));
                        records.push(ReplayedRecord {
                            end,
                            seqno,
                            kind: ReplayedRecordKind::Commit,
                        });
                    }
                    WalRecord::Decision {
                        seqno,
                        apply_seqno,
                        commit_ts,
                        participants,
                    } => {
                        let list: Vec<StreamId> = participants.iter().collect();
                        commits.insert((stream, seqno), (list, Some((apply_seqno, commit_ts))));
                        records.push(ReplayedRecord {
                            end,
                            seqno,
                            kind: ReplayedRecordKind::Commit,
                        });
                    }
                    WalRecord::ExternalPrepare {
                        seqno,
                        coordinator,
                        share,
                    } => {
                        let Some(batch) = share.batch() else {
                            return Err(Error::Corruption(
                                "an external PREPARE without its batch".into(),
                            ));
                        };
                        // What recovery relies on (perf2's N1 on #2000): the xid that encode
                        // never writes empty, and this stream and the coordinator among the
                        // participants (else the share would be held with no `Coord` and no
                        // registry entry, for good).
                        let participants: Vec<StreamId> = share.participants().iter().collect();
                        if share.xid().is_empty()
                            || !participants.contains(&stream)
                            || !participants.contains(&coordinator)
                        {
                            return Err(Error::Corruption(
                                "an external PREPARE whose xid is empty, or whose stream or \
                                 coordinator isn't among its participants"
                                    .into(),
                            ));
                        }
                        let mut read = Vec::new();
                        for r in share.reads() {
                            let r = r?;
                            read.push((r.table, r.row.to_vec()));
                        }
                        stashed.push((stream, seqno, 0, coordinator, batch.as_bytes().to_vec()));
                        external.insert(
                            (stream, seqno),
                            ExternalStash {
                                xid: share.xid().into(),
                                participants,
                                read,
                            },
                        );
                        records.push(ReplayedRecord {
                            end,
                            seqno,
                            kind: ReplayedRecordKind::Prepare { coordinator },
                        });
                    }
                    WalRecord::ExternalAbort { seqno, .. } => {
                        external_aborts.insert((stream, seqno));
                        // An abort's record: its id is aborted (`log_replayed`, no apply).
                        records.push(ReplayedRecord {
                            end,
                            seqno,
                            kind: ReplayedRecordKind::Commit,
                        });
                    }
                    // A range drop (D331): nothing to apply. A drop whose manifest commit is
                    // durable put a fresh tablet over the range, flushed through its seqno,
                    // so the range's earlier writes replay into nothing: every write of the
                    // range has a lower seqno, since its caller keeps the range unserved
                    // while it drops, so none can be in flight below the seqno and land
                    // after it (simp724). One whose commit isn't durable is run again by its
                    // caller, which keeps the range unserved and its drop-pending row until
                    // the drop completes. Never needed past a checkpoint: the re-run writes
                    // its own record.
                    WalRecord::RangeDrop { seqno, .. } => {
                        records.push(ReplayedRecord {
                            end,
                            seqno,
                            kind: ReplayedRecordKind::Commit,
                        });
                    }
                    // `WalRecord::decode` returns no other type in this build.
                    _ => return Err(Error::Corruption("wal record type".into())),
                }
            }
            max_seqno = max_seqno.max(rec.max_seqno());
            recoveries.push((stream, rec));
            replayed.push((stream, records));
        }
        // A decided commit is applied only if every participant its COMMIT names still
        // holds its PREPARE: all or nothing. A `GroupSync`/`Sync` commit's prepares were
        // durable before the COMMIT was written, so this never discards one; a `Buffered`
        // commit whose prepare a power loss took is dropped whole rather than in part.
        let prepared: HashSet<(StreamId, Seqno)> = stashed
            .iter()
            .map(|(stream, seqno, ..)| (*stream, *seqno))
            .collect();
        let complete = |coordinator: StreamId, seqno: Seqno| -> bool {
            commits
                .get(&(coordinator, seqno))
                .is_some_and(|(ps, _)| ps.iter().all(|p| prepared.contains(&(*p, seqno))))
        };
        // `(participant stream, seqno) -> slots written on each shard` of applied prepares.
        let mut applied_slots: HashMap<(StreamId, Seqno), (Seqno, Vec<Slots>)> = HashMap::new();
        for (stream, seqno, commit_ts, coordinator, bytes) in &stashed {
            crate::shard::trace!(
                "replay prepare stream {} seqno {seqno} coordinator {} complete={} decision={:?}",
                stream.0,
                coordinator.0,
                complete(*coordinator, *seqno),
                commits.get(&(*coordinator, *seqno))
            );
            if !complete(*coordinator, *seqno) {
                continue;
            }
            make_room(&shared, &catalog, &mut states, bytes, &mut spill)?;
            let (apply_seqno, apply_ts) = commits
                .get(&(*coordinator, *seqno))
                .and_then(|(_, at)| *at)
                .unwrap_or((*seqno, *commit_ts));
            let mut per_shard = Vec::with_capacity(states.len());
            for s in &mut states {
                per_shard.push(
                    s.replay(bytes, apply_seqno, apply_ts)
                        .map_err(replay_error)?,
                );
            }
            applied_slots.insert((*stream, *seqno), (apply_seqno, per_shard));
        }
        // D329: an external PREPARE with no decision and no abort, whose every participant's
        // PREPARE is here, is in doubt: kept, held again, and decided by the caller. One
        // with a participant's record missing (a torn tail below its durability) is dropped
        // as aborted, as a D263 PREPARE is.
        let in_doubt: Vec<(StreamId, Seqno, StreamId)> = stashed
            .iter()
            .filter(|(stream, seqno, _, coordinator, _)| {
                external.get(&(*stream, *seqno)).is_some_and(|e| {
                    !complete(*coordinator, *seqno)
                        && !external_aborts.contains(&(*coordinator, *seqno))
                        && e.participants
                            .iter()
                            .all(|p| prepared.contains(&(*p, *seqno)))
                })
            })
            .map(|(stream, seqno, _, coordinator, _)| (*stream, *seqno, *coordinator))
            .collect();
        let in_doubt_ids: HashSet<(StreamId, Seqno)> =
            in_doubt.iter().map(|(s, id, _)| (*s, *id)).collect();
        let next = first_seqno(catalog.counters.seqno_ceiling, max_seqno);
        // The allocator starts above every recovered seqno, and shm mirrors it (D271); its
        // timestamp is seeded once replay has raised the floors (below).
        shm.advance_next_seqno(next);
        shared.clock.seed_seqno(shm.next_seqno());

        // 6. Streams. With the same layout as before, every stream's unflushed records are
        // logged on its shard for checkpointing. Otherwise (D20), or when replay already
        // spilled recovered memtables to SSTs, everything recovered is flushed now, every
        // stream checkpointed to its end, and the extra streams removed.
        let same_layout = !spill.spilled
            && streams.len() == shards
            && streams.iter().enumerate().all(|(i, s)| s.0 as usize == i);
        let mut have_wal = vec![false; shards];
        // Streams to pre-size before the shards start (`wal_preallocate`).
        let mut presize: Vec<(SpareSegments, u32)> = Vec::new();
        // The shards the replay applied a commit's shares to: its records' holders (D266),
        // whichever shards held them before (a reopen places tablets again).
        let holders_of = |coordinator: StreamId, seqno: Seqno| -> crate::shard::Holders {
            let mut on = std::collections::BTreeSet::new();
            if let Some((ps, _)) = commits.get(&(coordinator, seqno)) {
                for p in ps.iter() {
                    if let Some((_, per)) = applied_slots.get(&(*p, seqno)) {
                        on.extend(
                            per.iter()
                                .enumerate()
                                .filter(|(_, slots)| !slots.is_empty())
                                .map(|(i, _)| ShardId(i as u16)),
                        );
                    }
                }
            }
            on.into_iter().collect()
        };
        // D329: an in-doubt share's records must stay in their streams, which a changed layout
        // or a spilled replay checkpoints past (`flush_recovered`). Refused rather than
        // losing it: open with the shard count it was written with, and decide it.
        if !no_writes && !same_layout && !in_doubt.is_empty() {
            return Err(Error::Unsupported(
                "this database has externally prepared transactions in doubt: open it with \
                 the shard count and memory it was written with, and decide them first",
            ));
        }
        if no_writes {
            // A read-only open (ICR 0059) keeps what it replayed in its memtables, whatever
            // the layout (replay routes each record to the shard owning its rows), and
            // writes no stream: no new segment, no flush, no checkpoint. The WAL files stay
            // as they are for the next writable open to replay.
            drop(replayed);
            drop(recoveries);
            // D329: its shares in doubt are listed (`in_doubt`), for an operator to see; no
            // share is held, and `decide` is refused (`ReadOnly`), so nothing else is.
            let now = shared.clock_vfs.monotonic_nanos();
            for (stream, seqno, coordinator) in &in_doubt {
                if stream != coordinator {
                    continue;
                }
                if let (Some(e), Some((.., bytes))) = (
                    external.get(&(*stream, *seqno)),
                    stashed
                        .iter()
                        .find(|(s, id, ..)| s == stream && id == seqno),
                ) {
                    shared.external.install(
                        &e.xid,
                        crate::shard::ExternalEntry {
                            id: *seqno,
                            coordinator: ShardId(coordinator.0 as u16),
                            prepared_at: now,
                            bytes: bytes.len() as u64,
                        },
                    );
                }
            }
        } else if same_layout {
            for ((stream, records), (_, rec)) in replayed.into_iter().zip(&recoveries) {
                let i = stream.0 as usize;
                let state = &mut states[i];
                let end = rec.end();
                state.set_recovery_state(
                    flushed.clone(),
                    catalog
                        .checkpoints
                        .get(&stream)
                        .copied()
                        .unwrap_or_default(),
                    Some(end),
                );
                for r in records {
                    let kind = match r.kind {
                        ReplayedRecordKind::Single { slots } => ReplayedKind::Single { slots },
                        ReplayedRecordKind::Prepare { coordinator } => {
                            // With tablet changes on, every shard's slots: tablets owned
                            // elsewhere since a move are flushed by their owner, and the
                            // checkpoint waits for that. Off, only this shard's.
                            let applied = applied_slots.get(&(stream, r.seqno));
                            let slots = if options.tablet_changes {
                                applied.map(|(_, per)| per.concat()).unwrap_or_default()
                            } else {
                                applied
                                    .map(|(_, per)| per.get(i).cloned().unwrap_or_default())
                                    .unwrap_or_default()
                            };
                            ReplayedKind::Prepare {
                                slots,
                                applied: applied
                                    .map(|(s, _)| (*s, holders_of(coordinator, r.seqno))),
                                in_doubt: in_doubt_ids.contains(&(stream, r.seqno)),
                            }
                        }
                        ReplayedRecordKind::Commit => ReplayedKind::Commit {
                            holders: holders_of(stream, r.seqno),
                            apply: complete(stream, r.seqno).then(|| {
                                commits
                                    .get(&(stream, r.seqno))
                                    .and_then(|(_, at)| *at)
                                    .map_or(r.seqno, |(s, _)| s)
                            }),
                        },
                    };
                    state.log_replayed(r.end, r.seqno, kind);
                }
            }
            for (stream, rec) in recoveries {
                let i = stream.0 as usize;
                let opts = stream_wal_opts(&shared, wal_opts, &rec);
                let wal = rec.into_stream(opts)?;
                if options.wal_preallocate {
                    presize.push((wal.spares(), opts.retain_segments));
                }
                let _ = shared.metrics[i].wal.set(wal.counters());
                // A feed's start on a stream holding a share in doubt begins at or before
                // it (#2189).
                let held = in_doubt.iter().any(|(s, ..)| *s == stream).then(|| {
                    catalog
                        .checkpoints
                        .get(&stream)
                        .copied()
                        .unwrap_or_default()
                });
                note_feed_marks(&shared, i, &wal, held);
                states[i].set_wal(Box::new(wal));
                have_wal[i] = true;
            }
            // D329: each in-doubt share is held again on its shard, and its coordinator
            // awaits `decide`, before any shard admits a write.
            let now = shared.clock_vfs.monotonic_nanos();
            for (stream, seqno, coordinator) in &in_doubt {
                let (Some(e), Some((.., bytes))) = (
                    external.get(&(*stream, *seqno)),
                    stashed
                        .iter()
                        .find(|(s, id, ..)| s == stream && id == seqno),
                ) else {
                    continue;
                };
                let participants: Vec<ShardId> =
                    e.participants.iter().map(|p| ShardId(p.0 as u16)).collect();
                let batch = BatchBuilder::from_batch(pigeonhole_format::wal::BatchRef::new(bytes)?);
                states[stream.0 as usize].reinstall_external_share(
                    *seqno,
                    batch,
                    &e.read,
                    participants.clone(),
                    Arc::clone(&e.xid),
                );
                if stream == coordinator {
                    states[stream.0 as usize].reinstall_external_coord(
                        *seqno,
                        participants,
                        Arc::clone(&e.xid),
                    );
                    shared.external.install(
                        &e.xid,
                        crate::shard::ExternalEntry {
                            id: *seqno,
                            coordinator: ShardId(coordinator.0 as u16),
                            prepared_at: now,
                            bytes: bytes.len() as u64,
                        },
                    );
                }
            }
        } else {
            flush_recovered(
                &shared,
                &mut catalog,
                &mut states,
                &recoveries,
                shards,
                spill,
            )?;
            let extra: Vec<StreamId> = streams
                .iter()
                .copied()
                .filter(|s| s.0 as usize >= shards)
                .collect();
            for (stream, rec) in recoveries {
                let i = stream.0 as usize;
                if i < shards {
                    let end = rec.end();
                    let opts = stream_wal_opts(&shared, wal_opts, &rec);
                    let mut wal = rec.into_stream(opts)?;
                    wal.checkpoint(end)?;
                    if options.wal_preallocate {
                        presize.push((wal.spares(), opts.retain_segments));
                    }
                    let _ = shared.metrics[i].wal.set(wal.counters());
                    note_feed_marks(&shared, i, &wal, None);
                    states[i].set_wal(Box::new(wal));
                    states[i].set_recovery_state(
                        catalog.flushed.iter().map(|(k, v)| (*k, *v)).collect(),
                        end,
                        Some(end),
                    );
                    have_wal[i] = true;
                }
            }
            for stream in extra {
                vfs.remove(&stream_path(path, stream))?;
            }
            if !streams.is_empty() {
                let dir = match path.parent() {
                    Some(d) if !d.as_os_str().is_empty() => d,
                    _ => Path::new("."),
                };
                vfs.sync_dir(dir)?;
            }
        }
        let missing: Vec<StreamId> = (0..shards)
            .filter(|&i| !have_wal[i] && !no_writes)
            .map(|i| StreamId(i as u32))
            .collect();
        for (stream, wal) in missing.iter().zip(WalStream::create_all(
            &vfs, path, &missing, db_id, wal_opts,
        )?) {
            if options.wal_preallocate {
                presize.push((wal.spares(), wal_opts.retain_segments));
            }
            let _ = shared.metrics[stream.0 as usize].wal.set(wal.counters());
            note_feed_marks(&shared, stream.0 as usize, &wal, None);
            states[stream.0 as usize].set_wal(Box::new(wal));
        }
        // Before any shard takes a write (D157 amendment, ICR 0130).
        preallocate_wal(&presize, shared.wal_pin_bytes)?;
        for s in &mut states {
            s.finish_replay();
        }
        if !no_writes {
            // A promoted replica whose open came between its state table's drop and its bit's
            // clearing (a crash): clear the bit now. Writer opens only, and never fatal
            // (simp724 on #1436, ICR 0125).
            let repaired = shared
                .manifest
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clear_stale_replica_bit(&catalog, true);
            if let Err(e) = repaired {
                crate::shard::trace!("the stale replica bit's repair failed ({e}); next open");
            }
        }
        if !no_writes {
            // Blob files a horizon held when the last session ended (no live bytes): held
            // again, against this session's heads, which is later than needed but never
            // earlier (D310).
            if let Some(f) = &shared.feed {
                for (id, b) in catalog.blob_files.iter() {
                    if b.live_bytes == 0 {
                        f.hold(*id, b.total_bytes);
                    }
                }
            }
            sweep_unreferenced_blobs(&shared, &mut catalog, &states, shards)?;
        }

        // D271: the allocator's `H` is the largest default timestamp handed out: the
        // manifest's floor and every replayed timestamp (§5), each shard's last stamp once
        // replay raised it. Not the clock: stamps take `max(now, ..)` themselves, and a
        // decision must only be above `H`.
        let h = states
            .iter()
            .map(|s| s.last_stamp())
            .max()
            .unwrap_or(0)
            .max(catalog.counters.ts_floor);
        shared.clock.seed_ts(h);

        // 7. The first view: tablets, recovered memtables, the manifest version and its SSTs.
        let mems: Vec<Arc<ShardMems>> = states
            .iter()
            .map(|s| {
                Arc::new(ShardMems {
                    map: s.mem_sets().into_iter().collect(),
                })
            })
            .collect();
        let manifest_version = pager.root().manifest_version;
        let catalog = Arc::new(catalog);
        let mut no_readers = HashMap::new();
        let ssts = Arc::new(SstSet::build(
            &catalog,
            None,
            &mut no_readers,
            pager.data_file().clone(),
            Arc::clone(&cache),
        ));
        let first_view = Arc::new(View {
            version: 1,
            manifest_version,
            tablets: Arc::clone(&tablets),
            catalog: Arc::clone(&catalog),
            mems,
            ssts,
            _pin: Some(ViewPin::new(&live_views, manifest_version)),
            released: false,
        });
        shm.publish_view(&first_view.to_record())?;
        shm.set_manifest_version(manifest_version);
        shared
            .view_versions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(1, manifest_version);
        shared.view.store(Arc::clone(&first_view));
        *shared
            .view_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = 1;

        // 8. The runtime.
        let max_value = (options.wal.segment_size as usize)
            .saturating_sub(64 * 1024)
            .min(64 << 20)
            .min((options.memtable_budget / 2) as usize);
        // The runtime opens no file: it reads the clock, through the backend itself.
        let mut config = RuntimeConfig::new(Arc::clone(&shared.clock_vfs));
        config.shards = shards;
        config.pin_threads = options.pin_threads;
        config.compaction_threads = options.compaction_threads;
        config.compaction_cpu_set = options
            .compaction_cpu_set
            .as_ref()
            .map(|set| set.as_slice().into());
        config.shard_threads = options.shard_threads;
        config.adaptive_drivers = options.adaptive_drivers;
        config.idle_spin = std::time::Duration::from_nanos(options.shard_spin_nanos);
        config.idle_spin_cap = std::time::Duration::from_nanos(options.shard_spin_cap_nanos);
        config.caller_runs = options.caller_runs;
        let bound = match options.async_commit_bound {
            0 => options.memtable_budget / 2,
            b => b,
        };
        let admission = Some(Arc::new(crate::admission::Admission::new(shards, bound)));
        let inner = Arc::new(Inner {
            shared: Arc::clone(&shared),
            shard_refs: (0..shards.max(1))
                .map(|_| Arc::new(ShardRef(Arc::clone(&shared))))
                .collect(),
            role: Role::Writer,
            read_only,
            replica: AtomicBool::new(
                catalog
                    .table(pigeonhole_format::manifest::REPLICA_TABLE)
                    .is_some(),
            ),
            promoted: Arc::new(AtomicBool::new(false)),
            promoting: AtomicBool::new(false),
            promote_gate: std::sync::RwLock::new(()),
            options,
            path: path.to_path_buf(),
            runtime: Mutex::new(None),
            workers: std::sync::OnceLock::new(),
            unclaimed_workers: Mutex::new(Vec::new()),
            application_owned: mode == Mode::ApplicationOwned,
            closing: AtomicBool::new(false),
            reader: None,
            max_value: AtomicUsize::new(max_value),
            admission,
            opened_in: pigeonhole_io::sys::process_id(),
        });
        let engine = Arc::new(Engine {
            inner: Arc::clone(&inner),
        });
        let drivers = match mode {
            Mode::EngineOwned => {
                let rt = Runtime::start(config, states)?;
                let submitters: Vec<Submitter<ShardMsg>> = (0..shards)
                    .map(|i| rt.submitter(ShardId(i as u16)))
                    .collect();
                let _ = shared.submitters.set(submitters);
                if !rt.callers().is_empty() {
                    let _ = shared.callers.set(rt.callers().into());
                }
                *inner.runtime.lock().unwrap_or_else(PoisonError::into_inner) = Some(rt);
                None
            }
            Mode::ApplicationOwned => {
                config.compaction_threads = inner.options.background_workers;
                let owned = Runtime::application_owned_with_workers(config, states)?;
                if let Some(pool) = owned.pool {
                    let _ = inner.workers.set(pool);
                }
                *inner
                    .unclaimed_workers
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = owned.workers;
                let drivers = owned.shards;
                let submitters: Vec<Submitter<ShardMsg>> = (0..shards)
                    .map(|i| drivers[0].submitter(ShardId(i as u16)))
                    .collect();
                let _ = shared.submitters.set(submitters);
                Some(
                    drivers
                        .into_iter()
                        .map(|driver| EngineShard {
                            driver: Some(driver),
                            engine: Arc::clone(&inner),
                        })
                        .collect(),
                )
            }
        };
        // The locks move in last: an error above leaves them with the caller (a handover
        // retries on them, D265).
        *shared.locks.lock().unwrap_or_else(PoisonError::into_inner) = held.take();
        for i in 0..shards {
            let _ = shared.submitter(ShardId(i as u16)).submit(ShardMsg::Start);
        }
        Ok((engine, drivers))
    }

    /// Opens a read-only handle in another process (Phase 4): attaches to the live region,
    /// claims a reader slot, loads the manifest named in the region header, under a pin of
    /// that slot (#2085). [`Error::Busy`] if the writer restarted while it loaded: open again.
    ///
    /// The handle is read-only, but the process opens the database file **read-write**
    /// (decision D36): the shm-init and last-one-out presence locks are exclusive byte-range
    /// locks, which POSIX grants only on a writable descriptor. A reader writes nothing to
    /// the file. As with SQLite in WAL mode, a reader therefore needs write permission on
    /// the file and cannot open it on read-only media.
    pub fn open_reader(path: &Path, options: EngineOptions) -> Result<Arc<Engine>> {
        let vfs = Arc::clone(&options.vfs);
        let registry = Arc::new(options.merge_operators.clone());
        let mut open_opts = OpenOptions::read();
        open_opts.write = true;
        let file = vfs.open(path, open_opts)?;
        check_local(&file, options.allow_fuse)?;
        let presence = Presence::acquire(&file)?;
        let identity = file.identity()?;
        let opened = match Pager::open(&vfs, path, false) {
            Ok(o) => o,
            Err(pigeonhole_pager::Error::Format(e)) => {
                return Err(interrupted_create(path, &file, e)?);
            }
            Err(e) => return Err(e.into()),
        };
        let db_id = opened.db_id();
        let mut shm_config = ShmConfig::new(1);
        shm_config.dir = options.shm_dir.clone();
        let shm = ShmRegion::open(&vfs, &file, identity, db_id, ShmRole::Reader, &shm_config)?;
        let shards = shm.shard_count() as usize;
        let opened_in = pigeonhole_io::sys::process_id();
        let slot = claim_slot(&shm, vfs.current_process(), &file, opened_in)?;
        let pins = crate::snapshot::ReaderPins::new(slot);
        // The manifest is read under a pin, as a snapshot reads one (#2085): the root
        // `Pager::open` read named extents a writer committing since could already have
        // retired, freed and written over. Pinned first, the root read again is at or above
        // the pinned view's manifest version, so the writer keeps its extents until the
        // release below.
        let (_, key) = pins.take(&shm, false);
        let loaded = (|| -> Result<_> {
            let pager = Arc::new(opened.finish([])?);
            pager.reload_root()?;
            let root = pager.root();
            #[cfg(feature = "test-hooks")]
            hooks::run_reader_open(&vfs);
            let (catalog, _) = manifest::load_root(
                pager.file(),
                &root,
                pager.features().incompat,
                shards,
                Arc::clone(&registry),
            )?;
            Ok((pager, catalog, root.manifest_version))
        })();
        pins.release(key);
        // A writer that restarted meanwhile (a new region generation) doesn't see this
        // generation's pin and may have reused the extents anyway: retryable, as a reader
        // snapshot that finds its writer gone re-attaches, never `Corruption` (#2085).
        let (pager, catalog, manifest_version) =
            loaded.map_err(|e| if shm.is_stale() { Error::Busy } else { e })?;
        let manifest_file = pager.file().clone();
        open_data_file(&vfs, path, &pager, options.direct_io, false)?;
        let cache = block_cache(options.block_cache_bytes, shards);
        // The read-only pager is kept by the manifest writer (which never commits here).
        let empty_view = View::empty(manifest_version, shards, &registry, &pager, &cache);
        // Reader processes have no write watermarks, so no row cache (D201).
        let shared = Arc::new(Shared::base(
            &vfs,
            &shm,
            shards,
            empty_view,
            &pager,
            &cache,
            &options,
            shm_config.view_buffer_bytes as usize,
            identity,
            path,
        ));
        let reader = ReaderState {
            file,
            presence: Mutex::new(Some(presence)),
            shm: Mutex::new(Attachment {
                row_cache: reader_row_cache(&options, &shm),
                shm,
                pins,
            }),
            catalog: Mutex::new((manifest_version, Arc::new(catalog), manifest_file)),
            view: Mutex::new(None),
            shards,
            registry,
        };
        let inner = Arc::new(Inner {
            // A reader commits nothing; one handle keeps `shard_ref` total.
            shard_refs: Box::new([Arc::new(ShardRef(Arc::clone(&shared)))]),
            shared,
            role: Role::Reader,
            read_only: true,
            replica: AtomicBool::new(false),
            promoted: Arc::new(AtomicBool::new(false)),
            promoting: AtomicBool::new(false),
            promote_gate: std::sync::RwLock::new(()),
            options,
            path: path.to_path_buf(),
            runtime: Mutex::new(None),
            workers: std::sync::OnceLock::new(),
            unclaimed_workers: Mutex::new(Vec::new()),
            application_owned: false,
            closing: AtomicBool::new(false),
            reader: Some(reader),
            max_value: AtomicUsize::new(0),
            admission: None,
            opened_in,
        });
        Ok(Arc::new(Engine { inner }))
    }

    // ---- catalog ----

    /// Turns committing threads ran on the shards themselves, summed over shards (the
    /// caller-runs, D321; 0 with it off). Relaxed.
    #[doc(hidden)]
    pub fn caller_turns(&self) -> u64 {
        self.inner
            .shared
            .callers
            .get()
            .map_or(0, |callers| callers.iter().map(|c| c.turns()).sum())
    }

    /// Creates a table with its families (a manifest commit).
    pub fn create_table(
        &self,
        name: &str,
        families: &[(String, FamilyOptions)],
    ) -> Result<Arc<TableInfo>> {
        self.inner.refuse_on_replica()?;
        self.inner.create_table(name, families)
    }

    /// Adds a family to a table.
    pub fn add_family(
        &self,
        table: TableId,
        name: &str,
        options: FamilyOptions,
    ) -> Result<Arc<TableInfo>> {
        self.inner.refuse_on_replica()?;
        self.inner.add_family(table, name, options)
    }

    /// Looks up a table by name. A replica's state table (D315 PR 3) isn't found.
    pub fn table(&self, name: &str) -> Option<Arc<TableInfo>> {
        if self.inner.forked() {
            return None;
        }
        // In a writer, looked up under the view's guard: a row read checks its table's entry
        // on every call, and cloning the catalog's `Arc` was a reference count every reader
        // thread wrote (#709). The state table is told by its id after the lookup, not by
        // its name's prefix before it: an id compare is all a hit pays (a prefix check cost
        // `wide-row-pages` 1.3%).
        let found = if self.inner.is_reader() {
            self.inner.catalog().table_by_name(name).cloned()
        } else {
            self.inner
                .shared
                .view
                .load()
                .catalog
                .table_by_name(name)
                .cloned()
        };
        found.filter(|t| !is_reserved_table(t.id))
    }

    /// The table with id `id` (ICR 0092): [`Engine::table`] by id, for a handle that knows
    /// its table's id and wants its current entry without hashing its name on every call.
    /// `None` once the table is dropped (a table created again under the name has a new id).
    pub fn table_by_id(&self, id: TableId) -> Option<Arc<TableInfo>> {
        if self.inner.forked() {
            return None;
        }
        // In a writer, under the view's guard, as `table` (#709).
        if !self.inner.is_reader() {
            return self.inner.shared.view.load().catalog.table(id).cloned();
        }
        self.inner.catalog().table(id).cloned()
    }

    /// Every table, but a replica's state table (D315 PR 3).
    pub fn tables(&self) -> Vec<Arc<TableInfo>> {
        if self.inner.forked() {
            return Vec::new();
        }
        self.inner
            .catalog()
            .tables()
            .filter(|t| !is_reserved_table(t.id))
            .cloned()
            .collect()
    }

    /// Drops a table and all its data. A replica's state table (D315 PR 3) is refused.
    pub fn drop_table(&self, table: TableId) -> Result<()> {
        if is_reserved_table(table) {
            return Err(Error::InvalidArgument(
                "a replica's state table can't be dropped".to_owned(),
            ));
        }
        self.inner.refuse_on_replica()?;
        self.inner.drop_table(table)
    }

    /// Drops rows `[start, end)` of `table` (`end` `None`: to the table's end) outright, with
    /// no delete markers (D331, ICR 0141): a range move's source at its cleanup, its target
    /// at an abort. A later write of the range at an older timestamp is visible, as if the
    /// rows had never been there; a live snapshot still reads them. The range must be
    /// unserved while this runs, **with no write of it in flight**: the caller stops and
    /// joins every writer of the range first (a source's range fence; a target's copy and
    /// catch-up, at an abort), since a write landing around the drop's seqno would apply
    /// live into the fresh tablet but be skipped on replay (simp724's M2 on #2089). The
    /// caller runs it again after a crash until it returns: each step does nothing once
    /// done. Feed-silent; a replica's follower runs it too.
    ///
    /// `ReadOnly` on a replica; `Busy` (retry) while an externally prepared transaction is
    /// in doubt or the balancer keeps changing the range's tablets; `Unsupported` with
    /// tablet changes off; `InvalidArgument` for an end at or before the start.
    pub fn drop_range(&self, table: TableId, start: &[u8], end: Option<&[u8]>) -> Result<()> {
        if is_reserved_table(table) {
            return Err(Error::InvalidArgument(
                "a replica's state table can't be dropped".to_owned(),
            ));
        }
        self.inner.refuse_on_replica()?;
        self.inner.drop_range(table, start, end)
    }

    /// One chunk of rows `[after, end)` of `table` (`end` `None`: to the table's end) at
    /// `snapshot`, for a range move's copy (D331 PR 4a, ICR 0141): exactly what a
    /// compaction would write for them at the snapshot, every version and marker a reader
    /// there could need, a counter or aggregate family's operands folded into their base.
    /// The chunk ends at a row boundary once it holds `max_bytes`; its `next` is the row to
    /// ask for next, `None` once the range is done. Reads without filling the block cache.
    /// A target writes it back with [`WriteBatch::push_logged`] in one commit.
    pub fn copy_range(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        after: &[u8],
        end: Option<&[u8]>,
        max_bytes: usize,
    ) -> Result<crate::RangeChunk> {
        self.inner.check_open()?;
        let now = self.inner.shared.clock_vfs.now_micros();
        crate::range_copy::copy_range(snapshot, now, table, after, end, max_bytes)
    }

    /// [`drop_range`](Self::drop_range) on a replica (D331): its primary's drop, which its
    /// follower applies in feed order. `InvalidArgument` on a primary.
    pub fn apply_range_drop(&self, table: TableId, start: &[u8], end: Option<&[u8]>) -> Result<()> {
        if !self.inner.replica.load(Ordering::Relaxed) {
            return Err(Error::InvalidArgument(
                "only a replica applies its primary's range drop".to_owned(),
            ));
        }
        let _gate = self.inner.apply_gate();
        self.inner.refuse_promoting_apply()?;
        self.inner.drop_range(table, start, end)
    }

    /// Applies one catalog change a primary's feed delivered (D315 PR 3), **with the
    /// primary's ids**, so a replica's tables and families keep them: a table created with
    /// its families, a family added, or a table dropped, as the change's `edits` hold them. A
    /// created table gets a tablet of this database's own. The counters are raised past
    /// every id applied, so this database never allocates one of them itself.
    ///
    /// Refused (`InvalidArgument`) when an id or name is already in use, a family's table is
    /// missing, an id is reserved, or the edits mix a drop with anything else (a primary's
    /// catalog change is one create, one family added, or one drop).
    pub fn apply_catalog(&self, edits: &[pigeonhole_format::manifest::Edit]) -> Result<()> {
        let _gate = self.inner.apply_gate();
        self.inner.refuse_promoting_apply()?;
        self.inner.apply_catalog(edits)
    }

    /// Commits a run of a primary's changes (D315 PR 3): `batch` holds them as logged
    /// ([`WriteBatch::push_logged`]), and `state` (the primary's feed token and position after
    /// them) goes in the replica's state cell in the same commit, so the two are durable
    /// together or not at all. One atomic `GroupSync` commit, cross-shard if it has to be.
    ///
    /// The first apply creates the reserved state table ([`REPLICA_TABLE`]), which flags
    /// the file `ro_compat` bit 0 (builds that don't know it open it read-only). The
    /// timestamp floor is raised to `max_ts`, the largest timestamp applied, so a later
    /// default timestamp here sorts after every replicated one.
    ///
    /// [`REPLICA_TABLE`]: pigeonhole_format::manifest::REPLICA_TABLE
    pub fn apply_replicated(
        &self,
        batch: WriteBatch,
        state: &[u8],
        max_ts: Timestamp,
    ) -> Result<CommitInfo> {
        self.apply_replicated_with(batch, state, max_ts, None)
    }

    /// [`apply_replicated`](Self::apply_replicated) for a run of one spanning commit's share
    /// (D329 2b): committed tagged with `xid`, so this replica's own feed delivers it as
    /// the primary's does. Not part of the stable API.
    #[doc(hidden)]
    pub fn apply_replicated_with(
        &self,
        mut batch: WriteBatch,
        state: &[u8],
        max_ts: Timestamp,
        xid: Option<&[u8]>,
    ) -> Result<CommitInfo> {
        if batch.is_empty() || !batch.logged() || !batch.row_deletes.is_empty() {
            return Err(Error::InvalidArgument(
                "a replicated run is a non-empty batch of logged mutations".to_owned(),
            ));
        }
        let _gate = self.inner.apply_gate();
        self.push_replication_state(&mut batch, state)?;
        // D338: a spanning share's decided apply deletes its inert prepared row in the same
        // commit (simp724's must: a promote never revives an applied share). A replica that
        // never held one writes a tombstone its compaction drops.
        if let Some(xid) = xid {
            push_prepared_row(&mut batch, xid, None)?;
        }
        self.inner.shared.clock.seed_ts(max_ts);
        self.inner.shared.refuse_blocking_on_driver("commit")?;
        self.inner
            .commit_blocking_with(batch, Some(Durability::GroupSync), xid)
    }

    /// Appends a replicated prepare's inert row, or with `None` its delete, to a replicated
    /// run's `batch` (D335 PR 4a, D338, ICR 0149): it commits with the run's part through
    /// [`apply_replicated_with`](Self::apply_replicated_with), under its gate and its
    /// `promoting` check (cli692's Q1 on #2337: no commit of its own). Not part of the
    /// stable API.
    #[doc(hidden)]
    pub fn push_replicated_share(
        &self,
        batch: &mut WriteBatch,
        xid: &[u8],
        shares: Option<&[u8]>,
    ) -> Result<()> {
        push_prepared_row(batch, xid, shares)
    }

    /// Writes prepared shares a replica never got as its own inert prepares, durably, in one
    /// commit (D335 PR 4b-2, ICR 0149's amendment): a covered failover's transfer from another
    /// replica's answer, before this replica's promote converts every inert prepare into a
    /// share in doubt, its locks held before any write. Each entry is an xid, the commit seqno
    /// its prepare reserved, and each participant's share body, every one an `ExternalShare`
    /// of that xid (`Corruption` otherwise; nothing is written). Refused unless this is a
    /// replica and once a promote has begun converting. ICR 0149's I3 rule is rechecked on one
    /// snapshot, with every apply held off from the check through the commit: the whole call
    /// is refused for an xid this replica holds, one whose outcome it applied (its resolved
    /// row), or one reserved below its record's floor (`resolved_complete_above`), since it
    /// may have applied that one. A transfer the survey chose before such an apply then never
    /// commits a share twice. Not part of the stable API.
    #[doc(hidden)]
    pub fn hold_transferred_prepares(&self, prepares: &[TransferredPrepare]) -> Result<()> {
        if prepares.is_empty() {
            return Ok(());
        }
        if self
            .inner
            .catalog()
            .table(pigeonhole_format::manifest::REPLICA_TABLE)
            .is_none()
        {
            return Err(Error::InvalidArgument(
                "a transferred prepare needs a replica".to_owned(),
            ));
        }
        let mut batch = WriteBatch::new();
        for (i, (xid, id, shares)) in prepares.iter().enumerate() {
            if prepares[..i].iter().any(|(x, _, _)| x == xid) {
                return Err(Error::InvalidArgument(format!(
                    "{} is transferred twice",
                    String::from_utf8_lossy(xid)
                )));
            }
            if shares.is_empty() {
                return Err(Error::Corruption(format!(
                    "a transferred prepare of {} has no share",
                    String::from_utf8_lossy(xid)
                )));
            }
            for body in shares {
                let share = pigeonhole_format::wal::ExternalShare::decode(body, true)
                    .map_err(|e| Error::Corruption(format!("a transferred prepared share: {e}")))?;
                if share.xid() != &xid[..] {
                    return Err(Error::Corruption(
                        "a transferred prepared share of another xid".to_owned(),
                    ));
                }
            }
            push_prepared_row(&mut batch, xid, Some(&encode_prepared_row(*id, shares)))?;
        }
        self.inner
            .shared
            .refuse_blocking_on_driver("hold_transferred_prepares")?;
        // The gate exclusively, from the check through the commit: no apply commits in
        // between (each holds it shared from its own check through its commit), so the check
        // reads what the commit lands on. An apply between the promoter's survey and here,
        // of a share's decided commit or abort, deleted its inert row and wrote its resolved
        // row: holding it again would let the promote convert it and commit it twice
        // (simp724's blocker on #2387).
        let _gate = self
            .inner
            .promote_gate
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        self.inner.refuse_promoted()?;
        self.inner.refuse_promoting_apply()?;
        let Some(here) = self.replica_holdings()? else {
            return Err(Error::InvalidArgument(
                "a transferred prepare needs a replica".to_owned(),
            ));
        };
        // ICR 0149's I3, again, on this one snapshot: only a share this replica provably
        // never got (not held, not resolved, reserved at or above its record's floor).
        for (xid, id, _) in prepares {
            let name = String::from_utf8_lossy(xid);
            if here.held.iter().any(|h| h.xid == *xid) {
                return Err(Error::InvalidArgument(format!(
                    "{name} is already held here"
                )));
            }
            if here.resolved.iter().any(|r| r.xid == *xid) {
                return Err(Error::InvalidArgument(format!(
                    "{name}'s outcome is already applied here"
                )));
            }
            if *id < here.complete_above {
                return Err(Error::InvalidArgument(format!(
                    "{name} is reserved at {id}, below {}, where this replica's record of \
                     applied outcomes begins: it may have applied it",
                    here.complete_above
                )));
            }
        }
        self.inner
            .commit_blocking_with(batch, Some(Durability::GroupSync), None)?;
        Ok(())
    }

    /// Appends to a replicated run's `batch` the record that the replica applied `xid`'s
    /// decided commit or abort, at applied position `applied_at`, `micros` since the epoch
    /// (D335 PR 4b, #2375), or with `micros` `None` its sweep. It rides the part that deletes
    /// the inert row, as [`push_replicated_share`](Self::push_replicated_share) does. Not
    /// part of the stable API.
    #[doc(hidden)]
    pub fn push_replicated_resolved(
        &self,
        batch: &mut WriteBatch,
        xid: &[u8],
        applied_at: Seqno,
        micros: Option<u64>,
    ) -> Result<()> {
        let mut row = Vec::with_capacity(REPLICA_RESOLVED_PREFIX.len() + 8 + xid.len());
        row.extend_from_slice(REPLICA_RESOLVED_PREFIX);
        row.extend_from_slice(&applied_at.to_be_bytes());
        row.extend_from_slice(xid);
        let (kind, stored) = match micros {
            Some(m) => {
                let mut stored = vec![pigeonhole_format::value::ValueTag::Bytes as u8];
                stored.extend_from_slice(&m.to_le_bytes());
                (Kind::Put, stored)
            }
            None => (Kind::CellDelete, Vec::new()),
        };
        batch.push_logged(
            pigeonhole_format::manifest::REPLICA_TABLE,
            pigeonhole_format::manifest::REPLICA_FAMILY,
            kind,
            &row,
            REPLICA_RESOLVED_QUALIFIER,
            REPLICA_STATE_TS,
            &stored,
        )
    }

    /// Appends to a replicated run's `batch` the resolved rows' completeness floor (D335 PR
    /// 4b, #2375): one past the highest `applied_at` a sweep removed. Not part of the stable
    /// API.
    #[doc(hidden)]
    pub fn push_replicated_resolved_floor(
        &self,
        batch: &mut WriteBatch,
        floor: Seqno,
    ) -> Result<()> {
        let mut stored = vec![pigeonhole_format::value::ValueTag::Bytes as u8];
        stored.extend_from_slice(&floor.to_le_bytes());
        batch.push_logged(
            pigeonhole_format::manifest::REPLICA_TABLE,
            pigeonhole_format::manifest::REPLICA_FAMILY,
            Kind::Put,
            REPLICA_RESOLVED_FLOOR_ROW,
            REPLICA_STATE_QUALIFIER,
            REPLICA_STATE_TS,
            &stored,
        )
    }

    /// Commits `batch`, every mutation [`push_logged`](WriteBatch::push_logged), on a
    /// primary (D331 PR 4, ICR 0141): a range move's target writes the source's changes
    /// exactly as the source logged them, with the source's kinds, timestamps and stored
    /// values, in its own ids. The timestamp floor isn't raised: the target raises it once,
    /// before it serves the range ([`raise_ts_floor`](Self::raise_ts_floor)). Refused on a
    /// replica (`ReadOnly`), which takes logged mutations only through
    /// [`apply_replicated`](Self::apply_replicated), and, `InvalidArgument`, for a batch that
    /// is empty, isn't logged or deletes rows.
    pub fn commit_logged(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
    ) -> Result<CommitInfo> {
        self.commit_logged_with(batch, durability, None)
    }

    /// [`commit_logged`](Self::commit_logged), tagged with `xid` (D336, ICR 0147): an old
    /// owner's tail commit replayed into a partition's new owner names its origin there, so
    /// its change-feed events deliver it and a later replay of the same commit skips it. The
    /// tag is a spanning commit's trailer (D329 2b), behind `incompat` bit 2 as there; 1–255
    /// bytes, checked when the commit is routed. `None` is `commit_logged`. Not part of the
    /// stable API.
    #[doc(hidden)]
    pub fn commit_logged_with(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
        xid: Option<&[u8]>,
    ) -> Result<CommitInfo> {
        if self.inner.replica.load(Ordering::Relaxed) {
            return Err(replica_refusal());
        }
        if batch.is_empty() || !batch.logged() || !batch.row_deletes.is_empty() {
            return Err(Error::InvalidArgument(
                "a logged commit is a non-empty batch of logged mutations".to_owned(),
            ));
        }
        self.inner.shared.refuse_blocking_on_driver("commit")?;
        self.inner.commit_blocking_with(batch, durability, xid)
    }

    /// Holds the change feed's retained history from now on (D331, ICR 0141): a feed token
    /// from now, or of a snapshot opened after it (not one opened before), resumes until the
    /// hold is dropped, or until the database retains more than `cap_bytes` of history, when
    /// the hold lapses ([`FeedRetentionHold::lapsed`]) and retention trims as before. It
    /// keeps each WAL stream from its checkpoint, where a snapshot's token starts reading. A
    /// range move takes one before its copy's first snapshot, so its catch-up from that
    /// snapshot's token finds the history there however long the copy takes, or the move
    /// learns it can't. The WAL grows by the writes made while it holds. `InvalidArgument`
    /// without the change feed; `Busy` before every stream has opened. Not part of the stable
    /// API.
    #[doc(hidden)]
    pub fn hold_feed_retention(&self, cap_bytes: u64) -> Result<FeedRetentionHold> {
        let shared = &self.inner.shared;
        let Some(feed) = &shared.feed else {
            return Err(Error::InvalidArgument(
                "a retention hold needs the change feed".to_owned(),
            ));
        };
        // Every stream opens with the database; one not open yet is a moment's wait
        // (simp724's N1 on #2055).
        let hold = feed.hold_retention(cap_bytes).ok_or(Error::Busy)?;
        Ok(FeedRetentionHold {
            shared: Arc::clone(shared),
            hold,
        })
    }

    /// Raises the timestamp floor (D271's `H`) to at least `ts`, durably (D331, ICR 0141): a
    /// range move's target, before it serves the range, raises it past every timestamp it
    /// copied from the source, so a default timestamp it hands out later sorts after them all,
    /// whatever the two nodes' clocks. The floor is committed to the manifest before this
    /// returns: replay recovers only commit timestamps, not a copy's explicit ones. Refused
    /// on a replica, whose floor follows its primary's applies. Not part of the stable API.
    #[doc(hidden)]
    pub fn raise_ts_floor(&self, ts: Timestamp) -> Result<()> {
        self.inner.refuse_on_replica()?;
        self.inner.shared.clock.seed_ts(ts);
        self.inner.catalog_change(move |catalog| {
            catalog.counters.ts_floor = catalog.counters.ts_floor.max(ts);
            Ok(vec![catalog.counters_edit()])
        })?;
        Ok(())
    }

    /// The most bytes of logged changes one replicated commit should carry (D315 PR 3;
    /// simp724's S1): a quarter of one shard's share of the memtable budget, at least 64 KiB,
    /// so a large catch-up run splits into commits a shard's arena takes without stalling.
    pub fn max_replicated_part_bytes(&self) -> usize {
        let share = self.inner.options.memtable_budget / self.inner.shared.shards.max(1) as u64;
        usize::try_from(share / 4)
            .unwrap_or(usize::MAX)
            .max(64 << 10)
    }

    /// Commits only the replica's state cell (D315 PR 3): after an applied catalog change,
    /// whose own commit is the manifest's.
    pub fn store_replication_state(&self, state: &[u8]) -> Result<CommitInfo> {
        let _gate = self.inner.apply_gate();
        let mut batch = WriteBatch::new();
        self.push_replication_state(&mut batch, state)?;
        self.commit(batch, Some(Durability::GroupSync))
    }

    /// Makes this database a replica (#1436, ICR 0125): creates the reserved state table
    /// (flagging the file `ro_compat` bit 0, and refusing local writes from here, R6) and
    /// stores `state` in it. `own_tables`: whether the database may already hold tables, as a
    /// bootstrap copy of the primary does; the from-nothing first apply passes `false`, and a
    /// table of the database's own then refuses it. Refused on a replica, and after `promote`.
    ///
    /// It stores no resolved-rows floor (0), as before D335 PR 4b: for a caller whose replica
    /// doesn't replicate prepares. [`begin_replication_with`](Self::begin_replication_with) is
    /// the form that sets one, which `pigeonhole`'s replication uses.
    /// Don't use this one for a replica that applies replicated prepares: with floor 0, the
    /// copy would claim a resolved list complete below its bootstrap snapshot, which it
    /// isn't (ICR 0149's bootstrap floor).
    pub fn begin_replication(&self, state: &[u8], own_tables: bool) -> Result<CommitInfo> {
        self.begin_replication_with(state, own_tables, 0)
    }

    /// [`begin_replication`](Self::begin_replication), with `resolved_floor` (D335 PR 4b,
    /// simp724's and cli692's finding on #2375): the replica's resolved rows
    /// ([`push_replicated_resolved`](Self::push_replicated_resolved)) are complete only from
    /// here up, stored in the same commit. A bootstrap at T passes T + 1: every outcome at or
    /// below T came in its copy, with no row, so a failover reads a share reserved there as
    /// unknown, never as one the replica never got. 0 stores none. Not part of the stable API.
    #[doc(hidden)]
    pub fn begin_replication_with(
        &self,
        state: &[u8],
        own_tables: bool,
        resolved_floor: Seqno,
    ) -> Result<CommitInfo> {
        self.inner.refuse_promoted()?;
        if self
            .inner
            .catalog()
            .table(pigeonhole_format::manifest::REPLICA_TABLE)
            .is_some()
        {
            return Err(Error::InvalidArgument(
                "already a replica: it has replication state".to_owned(),
            ));
        }
        self.inner.ensure_replica_table(own_tables)?;
        let _gate = self.inner.apply_gate();
        let mut batch = WriteBatch::new();
        self.push_replication_state(&mut batch, state)?;
        if resolved_floor > 0 {
            self.push_replicated_resolved_floor(&mut batch, resolved_floor)?;
        }
        self.commit(batch, Some(Durability::GroupSync))
    }

    /// Turns a replica into a primary (#1436, ICR 0125) at what it applied last: drops the
    /// state table and sets the one-way promoted state in one catalog change (an apply
    /// racing it fails), then a second commit clears `ro_compat` bit 0 once the drop is
    /// durable (FORMAT §8.2), then lifts R6's refusal. If that second commit fails (or a crash
    /// comes between them), the database is a primary already, its bit stale: reopen to
    /// finish, since a writable open clears it (`clear_stale_replica_bit`). `InvalidArgument`
    /// unless it is a replica.
    pub fn promote(&self) -> Result<()> {
        // D338 (ICR 0149): the replica's inert prepares become real ones first.
        self.convert_prepared()?;
        #[cfg(feature = "test-hooks")]
        promote_stop(PromoteStop::BeforeDrop)?;
        self.inner.promote()?;
        self.inner.promoting.store(false, Ordering::Release);
        Ok(())
    }

    /// D338's conversion, the steps before `promote`'s drop (ICR 0149): the `promoting` row,
    /// written durably once (the flag first, so no apply or decide gets in between), then a
    /// real external PREPARE for each `prepared/<xid>` row not already in doubt (a redo after
    /// a crash finds some already reinstalled), then every row deleted. Idempotent, so a
    /// writable open with the row present runs it again. Nothing on a database with no state
    /// table.
    fn convert_prepared(&self) -> Result<()> {
        use pigeonhole_format::manifest::{REPLICA_FAMILY, REPLICA_TABLE};
        if self.inner.catalog().table(REPLICA_TABLE).is_none() {
            return Ok(());
        }
        // Every apply that passed its check has committed once the gate is ours, and none
        // after it passes (perf2's should-fix on #2337).
        let first = {
            let _gate = self
                .inner
                .promote_gate
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            !self.inner.promoting.swap(true, Ordering::AcqRel)
        };
        if first {
            let marked = self
                .get_latest(
                    REPLICA_TABLE,
                    REPLICA_FAMILY,
                    REPLICA_PROMOTING_ROW,
                    REPLICA_STATE_QUALIFIER,
                )?
                .is_some();
            if !marked {
                let mut batch = WriteBatch::new();
                let stored = [pigeonhole_format::value::ValueTag::Bytes as u8];
                batch.push_logged(
                    REPLICA_TABLE,
                    REPLICA_FAMILY,
                    Kind::Put,
                    REPLICA_PROMOTING_ROW,
                    REPLICA_STATE_QUALIFIER,
                    REPLICA_STATE_TS,
                    &stored,
                )?;
                if let Err(e) =
                    self.inner
                        .commit_blocking_with(batch, Some(Durability::GroupSync), None)
                {
                    self.inner.promoting.store(false, Ordering::Release);
                    return Err(e);
                }
            }
        }
        #[cfg(feature = "test-hooks")]
        promote_stop(PromoteStop::AfterMark)?;
        let rows = self.replicated_prepares()?;
        for (xid, shares) in &rows {
            match self.inner.shared.external.lookup(xid) {
                // Reinstalled at open: converted before the crash.
                crate::external_registry::Lookup::InDoubt(_) => {}
                _ => {
                    self.prepare_replicated(xid, shares)?;
                    #[cfg(feature = "test-hooks")]
                    promote_stop(PromoteStop::AfterFirstConversion)?;
                }
            }
        }
        if !rows.is_empty() {
            let mut batch = WriteBatch::new();
            for (xid, _) in &rows {
                push_prepared_row(&mut batch, xid, None)?;
            }
            self.inner
                .commit_blocking_with(batch, Some(Durability::GroupSync), None)?;
        }
        Ok(())
    }

    /// Every `prepared/<xid>` row of the replica state table, with its encoded shares (D338;
    /// [`prepare_replicated`](Self::prepare_replicated)'s input): the prepares a replica holds
    /// inert, which a promote converts. Empty on a database that never replicated. Not part
    /// of the stable API.
    #[doc(hidden)]
    pub fn replicated_prepares(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if self
            .inner
            .catalog()
            .table(pigeonhole_format::manifest::REPLICA_TABLE)
            .is_none()
        {
            return Ok(Vec::new());
        }
        let snapshot = self.inner.snapshot()?;
        Ok(self
            .held_rows_at(&snapshot)?
            .into_iter()
            .map(|h| (h.xid, h.shares))
            .collect())
    }

    /// What a replica holds, read from one snapshot (D335 PR 4b, simp724's and cli692's
    /// findings on #2375): its state cell, its inert prepares, the shares whose outcome it
    /// applied, and from where that list is complete. An apply writes all of them in one
    /// commit, so they always agree: a cluster replica copy reports them in one `Status`
    /// answer, which a covered failover reads. `None` on a database that isn't a replica (no
    /// state table, or no state yet). Not part of the stable API.
    #[doc(hidden)]
    pub fn replica_holdings(&self) -> Result<Option<ReplicaHoldings>> {
        use pigeonhole_format::manifest::{REPLICA_FAMILY, REPLICA_TABLE};
        if self.inner.catalog().table(REPLICA_TABLE).is_none() {
            return Ok(None);
        }
        let snapshot = self.inner.snapshot()?;
        #[cfg(feature = "test-hooks")]
        if let Some(hook) = HOLDINGS_HOOK.with(std::cell::Cell::take) {
            hook();
        }
        let Some(state) = self.get(
            &snapshot,
            REPLICA_TABLE,
            REPLICA_FAMILY,
            REPLICA_STATE_ROW,
            REPLICA_STATE_QUALIFIER,
        )?
        else {
            return Ok(None);
        };
        let state = state.stored().get(1..).unwrap_or_default().to_vec();
        let held = self.held_rows_at(&snapshot)?;
        let bad = || Error::Corruption("a replica's resolved row".to_owned());
        let mut resolved = Vec::new();
        for (row, value) in self.rows_at(
            &snapshot,
            REPLICA_RESOLVED_PREFIX,
            REPLICA_RESOLVED_QUALIFIER,
        )? {
            let (at, xid) = row.split_first_chunk::<8>().ok_or_else(bad)?;
            let micros = value.first_chunk::<8>().ok_or_else(bad)?;
            resolved.push(ResolvedRow {
                xid: xid.to_vec(),
                applied_at: u64::from_be_bytes(*at),
                micros: u64::from_le_bytes(*micros),
            });
        }
        let complete_above = match self.get(
            &snapshot,
            REPLICA_TABLE,
            REPLICA_FAMILY,
            REPLICA_RESOLVED_FLOOR_ROW,
            REPLICA_STATE_QUALIFIER,
        )? {
            Some(c) => u64::from_le_bytes(
                *c.stored()
                    .get(1..)
                    .and_then(<[u8]>::first_chunk::<8>)
                    .ok_or_else(bad)?,
            ),
            None => 0,
        };
        Ok(Some(ReplicaHoldings {
            state,
            held,
            resolved,
            complete_above,
        }))
    }

    /// The `prepared/<xid>` rows `snapshot` sees (D338).
    fn held_rows_at(&self, snapshot: &Snapshot) -> Result<Vec<HeldRow>> {
        let mut held = Vec::new();
        for (xid, value) in self.rows_at(
            snapshot,
            REPLICA_PREPARED_PREFIX,
            REPLICA_PREPARED_QUALIFIER,
        )? {
            let (id, shares) = split_prepared_row(&value)?;
            held.push(HeldRow {
                xid,
                id,
                shares: shares.to_vec(),
            });
        }
        Ok(held)
    }

    /// The replica state table's rows under `prefix` that `snapshot` sees, each as the rest
    /// of its key and its `qualifier` cell's value (its tag byte dropped).
    fn rows_at(
        &self,
        snapshot: &Snapshot,
        prefix: &[u8],
        qualifier: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        use pigeonhole_format::manifest::{REPLICA_FAMILY, REPLICA_TABLE};
        use std::ops::Bound;
        let mut end = prefix.to_vec();
        *end.last_mut().expect("non-empty") += 1;
        let mut cursor = self.scan(
            snapshot,
            REPLICA_TABLE,
            crate::read::ScanSpec::new(Bound::Included(prefix.to_vec()), Bound::Excluded(end)),
        )?;
        let mut keys = Vec::new();
        while cursor.next_row()? {
            keys.push(cursor.row().to_vec());
        }
        let mut rows = Vec::new();
        for row in keys {
            let Some(cell) = self.get(snapshot, REPLICA_TABLE, REPLICA_FAMILY, &row, qualifier)?
            else {
                continue;
            };
            rows.push((
                row[prefix.len()..].to_vec(),
                cell.stored().get(1..).unwrap_or_default().to_vec(),
            ));
        }
        Ok(rows)
    }

    /// D338 (ICR 0149): a promote that was converting when the database closed finishes at
    /// a writable open, before any caller can start a resolver or a gate. Best effort: if it
    /// fails, the `promoting` flag stays set (applies and decides refused) and the next
    /// `promote` call finishes it. Application-owned mode skips it (its shards don't run
    /// yet); its caller's `promote` finishes it.
    pub(crate) fn finish_promote(&self) {
        if self.inner.read_only || self.inner.application_owned {
            if self.promote_started().unwrap_or(false) {
                self.inner.promoting.store(true, Ordering::Release);
            }
            return;
        }
        match self.promote_started() {
            Ok(true) => {
                self.inner.promoting.store(true, Ordering::Release);
                if let Err(e) = self.promote() {
                    crate::shard::trace!("finishing a promote at open failed ({e}); promote again");
                }
            }
            Ok(false) => {}
            Err(e) => crate::shard::trace!("reading a promote's mark at open failed ({e})"),
        }
    }

    /// Whether a promote was converting when this database last closed (its `promoting` row
    /// is there): a writable open finishes it (ICR 0149).
    fn promote_started(&self) -> Result<bool> {
        use pigeonhole_format::manifest::{REPLICA_FAMILY, REPLICA_TABLE};
        if self.inner.catalog().table(REPLICA_TABLE).is_none() {
            return Ok(false);
        }
        Ok(self
            .get_latest(
                REPLICA_TABLE,
                REPLICA_FAMILY,
                REPLICA_PROMOTING_ROW,
                REPLICA_STATE_QUALIFIER,
            )?
            .is_some())
    }

    /// Logs an external PREPARE from a replica's replicated shares (D338's conversion, ICR
    /// 0149). Refused unless a promote is converting. Not part of the stable API.
    #[doc(hidden)]
    pub fn prepare_replicated(&self, xid: &[u8], shares: &[u8]) -> Result<CommitInfo> {
        if !self.inner.promoting.load(Ordering::Acquire) {
            return Err(Error::InvalidArgument(
                "prepare_replicated outside a promote's conversion".to_owned(),
            ));
        }
        let shares = decode_prepared_shares(shares)?;
        let mut builder = BatchBuilder::with_capacity(shares.iter().map(Vec::len).sum());
        let mut reads = Vec::new();
        let mut max_ts = 0;
        for body in &shares {
            let share = pigeonhole_format::wal::ExternalShare::decode(body, true)
                .map_err(|e| Error::Corruption(format!("a replicated prepared share: {e}")))?;
            if share.xid() != xid {
                return Err(Error::Corruption(
                    "a replicated prepared share of another xid".to_owned(),
                ));
            }
            // Every mutation as the primary logged it: routed values never converted again,
            // a `None` timestamp left for the decide (perf2).
            if let Some(batch) = share.batch() {
                for m in batch.iter() {
                    let m = m.map_err(|e| {
                        Error::Corruption(format!("a replicated prepared mutation: {e}"))
                    })?;
                    if let Some(ts) = m.ts {
                        max_ts = max_ts.max(ts);
                    }
                    builder.push(m.table, m.family, m.kind, m.row, m.qualifier, m.ts, m.value)?;
                }
            }
            for r in share.reads() {
                let r = r.map_err(|e| Error::Corruption(format!("a replicated read: {e}")))?;
                reads.push(crate::write::ReadKey {
                    table: r.table,
                    row: r.row.to_vec(),
                    family: r.family,
                    qualifier: r.qualifier.map(<[u8]>::to_vec),
                });
            }
        }
        // Past every explicit timestamp the primary's clock had passed: a local write
        // stamped after the promote sorts above them (perf2).
        self.inner.shared.clock.seed_ts(max_ts);
        let snapshot = self.inner.snapshot()?;
        self.inner
            .prepare_external(
                crate::write::WriteBatch::from_logged(builder),
                Durability::Sync,
                Some(crate::write::Validate::new(snapshot, reads)),
                xid,
            )
            .map_err(|e| match e {
                // The replica's own in-doubt limits (perf2's should-consider on #2337): its
                // primary held these shares under its, so they fit there, not here.
                Error::Busy => Error::InvalidArgument(
                    "converting a replicated prepare hit this database's in-doubt limits: \
                     raise them (in_doubt_limits) to at least its primary's and promote again"
                        .to_owned(),
                ),
                e => e,
            })
    }

    /// The digest of this database's catalog (#1853 part C2): its table ids, but a replica's
    /// state table, and its id counters, as a feed of every table's
    /// [`FeedReader::catalog_digest`](crate::FeedReader::catalog_digest) reports them at its
    /// position. A replica that applied everything its primary's feed delivered has the
    /// digest that feed reports; a different one means a schema change the feed never
    /// delivered.
    pub fn catalog_digest(&self) -> u64 {
        crate::feed_reader::catalog_digest_of(&self.inner.catalog())
    }

    /// The replica's state cell, as the last apply stored it; `None` before the first.
    pub fn replication_state(&self) -> Result<Option<Vec<u8>>> {
        if self
            .inner
            .catalog()
            .table(pigeonhole_format::manifest::REPLICA_TABLE)
            .is_none()
        {
            return Ok(None);
        }
        let cell = self.get_latest(
            pigeonhole_format::manifest::REPLICA_TABLE,
            pigeonhole_format::manifest::REPLICA_FAMILY,
            REPLICA_STATE_ROW,
            REPLICA_STATE_QUALIFIER,
        )?;
        Ok(cell.map(|c| c.stored().get(1..).unwrap_or_default().to_vec()))
    }

    /// Appends the state cell to `batch`. Only `begin_replication` creates the state table
    /// (simp724's P1 on #1436): an apply on a database that isn't a replica, or was promoted,
    /// is refused.
    fn push_replication_state(&self, batch: &mut WriteBatch, state: &[u8]) -> Result<()> {
        self.inner.refuse_promoted()?;
        // D338: once a promote has started converting, no apply.
        self.inner.refuse_promoting_apply()?;
        if self
            .inner
            .catalog()
            .table(pigeonhole_format::manifest::REPLICA_TABLE)
            .is_none()
        {
            return Err(Error::InvalidArgument(
                "not a replica: no replication state (begin_replication starts one)".to_owned(),
            ));
        }
        let mut stored = Vec::with_capacity(1 + state.len());
        stored.push(pigeonhole_format::value::ValueTag::Bytes as u8);
        stored.extend_from_slice(state);
        batch.push_logged(
            pigeonhole_format::manifest::REPLICA_TABLE,
            pigeonhole_format::manifest::REPLICA_FAMILY,
            Kind::Put,
            REPLICA_STATE_ROW,
            REPLICA_STATE_QUALIFIER,
            REPLICA_STATE_TS,
            &stored,
        )
    }

    /// The highest seqno a new snapshot may include now: every commit at or below it is
    /// applied on every shard (D316 A4, ICR 0116). One Acquire load per shard plus two.
    pub fn visible_seqno(&self) -> Seqno {
        self.inner.shared.shm.visible_seqno()
    }

    // ---- writes ----

    /// The writer default durability.
    pub fn default_durability(&self) -> Durability {
        self.inner.shared.default_durability()
    }

    /// Changes the writer default; applies to commits that start afterwards.
    pub fn set_default_durability(&self, durability: Durability) {
        if self.inner.forked() {
            return;
        }
        self.inner
            .shared
            .default_durability
            .store(durability as u8, Ordering::Relaxed);
    }

    /// An async commit's admission for `batch` (D210): charged to the shard of its first row
    /// (a cross-shard batch's coordinator) at once when that shard has room and no earlier
    /// async commit waits, otherwise queued. Submit once [`Admit::poll_admit`](crate::Admit::poll_admit) is ready,
    /// then [`Admit::attach`](crate::Admit::attach) it to the submitted commit, which returns the charge when the
    /// commit resolves. Blocking commits take no admission.
    pub fn admit(&self, batch: &WriteBatch) -> crate::Admit {
        if self.inner.forked() {
            return crate::Admit::new(None, 0, 0);
        }
        self.inner.admit(batch)
    }

    /// Bytes of async commits charged to `shard` and not yet resolved (D210; tests and
    /// benches).
    #[doc(hidden)]
    pub fn admission_inflight(&self, shard: usize) -> u64 {
        if self.inner.forked() {
            return 0;
        }
        self.inner
            .admission
            .as_ref()
            .map_or(0, |a| a.inflight(shard))
    }

    /// Submits a batch: routes each row to its shard, single-shard fast path or two-phase
    /// commit. `None` uses the writer default.
    ///
    /// **Order.** A commit submitted after an earlier one was acknowledged is applied after
    /// it. Commits still in flight together have no order between them, even from one
    /// thread: with `EngineOptions::tablet_changes` on, a commit that reached a tablet's old
    /// owner during a move is applied after a later one that reached the new owner directly
    /// (D132). To order two writes to one row, wait for the first before submitting the
    /// second.
    pub fn submit(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
    ) -> Result<PendingCommit> {
        self.inner
            .submit(batch, durability, None, None)
            .map(PendingCommit::from)
    }

    /// Submits and waits. Returns once the commit meets its durability level **and** is
    /// visible (`visible_seqno >= seqno`), so the caller reads its own write (D19). A
    /// cross-shard commit becomes visible only when every participant has applied, so its
    /// latency includes the slowest participant's group.
    ///
    /// A `Durability::None` commit writes no log record: it is visible at once and lost by
    /// any crash unless a flush persisted it first. The same holds for a commit whose WAL
    /// sync fails after its records were written and applied: the caller gets an `Io`
    /// error, the shard refuses further writes until the database is reopened, and the
    /// data stays visible until then (it may or may not survive the reopen).
    ///
    /// A commit waits (inside the engine) while the memtable arena is full until a flush
    /// frees room, and while L0 is deep for the token bucket's next slot; it fails with
    /// [`Error::Busy`] only when no flush could ever make it fit.
    ///
    /// In application-owned mode, on a thread that drives a shard this fails with
    /// [`Error::InvalidArgument`] before submitting anything, since waiting there could
    /// deadlock (D88): use [`submit`](Engine::submit) and await the future from the event
    /// loop.
    pub fn commit(&self, batch: WriteBatch, durability: Option<Durability>) -> Result<CommitInfo> {
        self.inner.shared.refuse_blocking_on_driver("commit")?;
        self.inner.commit_blocking(batch, durability)
    }

    /// Decides the externally prepared transaction `xid` (D329, ICR 0140; [`Txn::prepare`]):
    /// `commit` applies its shares and answers the commit's seqno, an abort drops them and
    /// answers its id; `None` when `xid` isn't in doubt here (decided already, or never
    /// prepared). Idempotent.
    pub fn decide(&self, xid: &[u8], commit: bool) -> Result<Option<CommitInfo>> {
        self.inner.shared.refuse_blocking_on_driver("decide")?;
        self.inner.decide(xid, commit)
    }

    /// [`decide`](Self::decide) without waiting (D329): `None` when `xid` isn't in doubt
    /// here; otherwise the [`PendingCommit`] resolves as `decide` returns, except that a
    /// decide another call won meanwhile resolves with seqno 0. It never blocks, so a thread
    /// that drives a shard may call it (D88).
    pub fn submit_decide(&self, xid: &[u8], commit: bool) -> Result<Option<PendingCommit>> {
        Ok(self
            .inner
            .submit_decide(xid, commit)?
            .map(PendingCommit::from))
    }

    /// The externally prepared transactions in doubt here (D329): each xid, with how long
    /// ago it was prepared, in nanoseconds.
    pub fn in_doubt(&self) -> Vec<(Vec<u8>, u64)> {
        self.inner.in_doubt()
    }

    /// The externally prepared transactions in doubt here, each with its commit's seqno,
    /// which its prepare reserved (D335 PR 4b): the change feed delivers nothing at it until
    /// it's decided, though later commits pass over it. Not part of the stable API.
    #[doc(hidden)]
    pub fn in_doubt_seqnos(&self) -> Vec<(Vec<u8>, Seqno)> {
        self.inner
            .shared
            .external
            .in_doubt()
            .into_iter()
            .map(|(xid, e)| (xid, e.id))
            .collect()
    }

    /// [`in_doubt`](Self::in_doubt), with each share's batch bytes (what it keeps in the
    /// WAL, as the in-doubt limit counts it): `(xid, nanoseconds since prepared, bytes)`.
    pub fn in_doubt_shares(&self) -> Vec<(Vec<u8>, u64, u64)> {
        let now = self.inner.shared.vfs.monotonic_nanos();
        self.inner
            .shared
            .external
            .in_doubt()
            .into_iter()
            .map(|(xid, e)| (xid, now.saturating_sub(e.prepared_at), e.bytes))
            .collect()
    }

    /// [`commit`](Self::commit), returning each counter cell `batch` incremented or set,
    /// after this commit (D314): its value as a read at the commit's seqno sees it, with a TTL judged at
    /// the commit's timestamp, in the order the batch first wrote each cell. `batch`
    /// must touch one row. A cell whose value could not be read after the commit applied
    /// holds that error; the commit itself succeeded.
    pub fn commit_returning(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
    ) -> Result<(CommitInfo, Vec<Returned>)> {
        self.inner.shared.refuse_blocking_on_driver("commit")?;
        one_row(&batch)?;
        let out = crate::shard::ReturnSlot::default();
        let inner = &self.inner;
        let info = match inner.route_and_send_with(
            batch,
            durability,
            None,
            None,
            Some(Arc::clone(&out)),
            None,
            NoAdmission,
        )? {
            Routed::Sent {
                mut waiter, spins, ..
            } => crate::write::wait_blocking(&inner.shared, &mut waiter, spins),
            Routed::Held(p) => inner.send(p)?.wait(),
        }?;
        Ok((info, returned_cells(&out)))
    }

    /// [`commit_returning`](Self::commit_returning), also returning each column of
    /// `previous_of` (of `batch`'s one row) as it was just before this commit (D314
    /// amendment 1): its newest visible version at the seqno below the commit's, with a TTL
    /// judged at the commit's timestamp, in `previous_of`'s order. Concurrent commits that
    /// write one cell and ask for its previous value each get the one before (a swap
    /// chain). Each column costs a point read on the row's shard. `batch` must write its
    /// row when `previous_of` is not empty, and each family must be in the row's table.
    pub fn commit_returning_previous(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
        previous_of: Vec<(FamilyId, Vec<u8>)>,
    ) -> Result<(CommitInfo, Vec<Returned>, Vec<Previous>)> {
        self.inner.shared.refuse_blocking_on_driver("commit")?;
        let out = self.previous_slot(&batch, previous_of)?;
        let inner = &self.inner;
        let info = match inner.route_and_send_with(
            batch,
            durability,
            None,
            None,
            Some(Arc::clone(&out)),
            None,
            NoAdmission,
        )? {
            Routed::Sent {
                mut waiter, spins, ..
            } => crate::write::wait_blocking(&inner.shared, &mut waiter, spins),
            Routed::Held(p) => inner.send(p)?.wait(),
        }?;
        Ok((info, returned_cells(&out), taken_previous(&out)))
    }

    /// The slot a returning commit asking for `previous_of` gives its shard, once `batch`
    /// is checked to touch one row whose table holds each requested family. Without a
    /// request it is a plain returning commit's slot: the request is boxed, so commits that
    /// make none pay nothing for it (#1517).
    fn previous_slot(
        &self,
        batch: &WriteBatch,
        previous_of: Vec<(FamilyId, Vec<u8>)>,
    ) -> Result<crate::shard::ReturnSlot> {
        one_row(batch)?;
        if previous_of.is_empty() {
            return Ok(crate::shard::ReturnSlot::default());
        }
        let Some(table) = row_table(batch) else {
            return Err(Error::InvalidArgument(
                "a commit returning previous values writes its row".to_owned(),
            ));
        };
        let view = self.inner.shared.view.load();
        for (family, _) in &previous_of {
            if view
                .catalog
                .family(*family)
                .is_none_or(|f| f.table != table)
            {
                return Err(Error::FamilyNotFound(format!(
                    "family {} is not in table {}",
                    family.0, table.0
                )));
            }
        }
        Ok(Arc::new(Mutex::new(crate::shard::ReturnState {
            cells: None,
            previous: Some(Box::new(crate::shard::PreviousState {
                of: previous_of,
                values: Vec::new(),
            })),
        })))
    }

    /// [`commit_returning`](Self::commit_returning) without waiting, as
    /// [`submit_async`](Self::submit_async) submits (D210): the [`PendingReturning`]
    /// resolves as `commit_returning` returns.
    pub fn submit_returning(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
    ) -> Result<PendingReturning> {
        one_row(&batch)?;
        let out = crate::shard::ReturnSlot::default();
        let pending = self.submit_async_with(batch, durability, Some(Arc::clone(&out)))?;
        Ok(PendingReturning {
            pending,
            out,
            asked: false,
        })
    }

    /// [`commit_returning_previous`](Self::commit_returning_previous) without waiting, as
    /// [`submit_returning`](Self::submit_returning) submits: once the [`PendingReturning`]
    /// resolves, [`PendingReturning::take_previous`] hands over the previous values.
    pub fn submit_returning_previous(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
        previous_of: Vec<(FamilyId, Vec<u8>)>,
    ) -> Result<PendingReturning> {
        let asked = !previous_of.is_empty();
        let out = self.previous_slot(&batch, previous_of)?;
        let pending = self.submit_async_with(batch, durability, Some(Arc::clone(&out)))?;
        Ok(PendingReturning {
            pending,
            out,
            asked,
        })
    }

    /// Applies `batch` (which must touch only `row`) if `predicate` holds, atomically on the
    /// owning shard. Returns whether it applied (Phase 2).
    pub fn check_and_mutate(
        &self,
        table: TableId,
        row: &[u8],
        predicate: &Predicate,
        batch: WriteBatch,
        durability: Option<Durability>,
    ) -> Result<(bool, Option<CommitInfo>)> {
        self.inner
            .shared
            .refuse_blocking_on_driver("check_and_mutate")?;
        self.inner
            .submit_check_and_mutate(table, row, predicate, batch, durability)?
            .wait()
    }

    /// Submits [`check_and_mutate`](Engine::check_and_mutate) without waiting: the
    /// [`PendingCheck`] resolves as `check_and_mutate` returns (an async caller polls it).
    /// It never blocks, so a thread that drives a shard may call it (D88).
    pub fn submit_check_and_mutate(
        &self,
        table: TableId,
        row: &[u8],
        predicate: &Predicate,
        batch: WriteBatch,
        durability: Option<Durability>,
    ) -> Result<PendingCheck> {
        self.inner
            .submit_check_and_mutate(table, row, predicate, batch, durability)
    }

    /// [`check_and_mutate`](Engine::check_and_mutate) that returns the row's state either
    /// way (D314 amendment 2, #1446): when the condition holds, the batch's incremented
    /// counters (as [`commit_returning`](Self::commit_returning)), each of `previous_of` as
    /// it was just before the commit, and each of `current_of` as of the commit; when it
    /// fails, each of `current_of` as the condition saw it (the applied state). The
    /// condition's own column is always reported, first.
    /// Every family must be in `table`.
    #[allow(clippy::too_many_arguments)]
    pub fn check_and_mutate_returning(
        &self,
        table: TableId,
        row: &[u8],
        predicate: &Predicate,
        batch: WriteBatch,
        durability: Option<Durability>,
        previous_of: Vec<(FamilyId, Vec<u8>)>,
        current_of: Vec<(FamilyId, Vec<u8>)>,
    ) -> Result<CheckReturned> {
        self.inner
            .shared
            .refuse_blocking_on_driver("check_and_mutate")?;
        self.submit_check_and_mutate_returning(
            table,
            row,
            predicate,
            batch,
            durability,
            previous_of,
            current_of,
        )?
        .wait()
    }

    /// [`check_and_mutate_returning`](Self::check_and_mutate_returning) without waiting, as
    /// [`submit_check_and_mutate`](Self::submit_check_and_mutate) submits.
    #[allow(clippy::too_many_arguments)]
    pub fn submit_check_and_mutate_returning(
        &self,
        table: TableId,
        row: &[u8],
        predicate: &Predicate,
        batch: WriteBatch,
        durability: Option<Durability>,
        previous_of: Vec<(FamilyId, Vec<u8>)>,
        current_of: Vec<(FamilyId, Vec<u8>)>,
    ) -> Result<PendingCheckReturning> {
        let out = self.check_slot(table, predicate, previous_of, current_of)?;
        let reply = check_reply(&out);
        let pending = self
            .inner
            .submit_check_with(table, row, predicate, batch, durability, reply)?;
        Ok(PendingCheckReturning { pending, out })
    }

    /// [`submit_check_and_mutate_returning`](Self::submit_check_and_mutate_returning) for an
    /// async check, admitted as
    /// [`submit_check_and_mutate_async`](Self::submit_check_and_mutate_async) is (D210).
    #[allow(clippy::too_many_arguments)]
    pub fn submit_check_and_mutate_returning_async(
        &self,
        table: TableId,
        row: &[u8],
        predicate: &Predicate,
        batch: WriteBatch,
        durability: Option<Durability>,
        previous_of: Vec<(FamilyId, Vec<u8>)>,
        current_of: Vec<(FamilyId, Vec<u8>)>,
    ) -> Result<PendingCheckReturning> {
        let out = self.check_slot(table, predicate, previous_of, current_of)?;
        let mut charge = match self.inner.fast_admit(Some((table, row)), &batch) {
            FastAdmit::Wait(admit) => {
                let inner = Arc::clone(&self.inner);
                let (row, predicate) = (row.to_vec(), predicate.clone());
                let slot = Arc::clone(&out);
                let pending = PendingCheck::waiting(
                    self.inner.shard_ref(ShardId(admit.shard() as u16)),
                    admit,
                    Box::new(move || {
                        let reply = check_reply(&slot);
                        inner.submit_check_with(table, &row, &predicate, batch, durability, reply)
                    }),
                );
                return Ok(PendingCheckReturning { pending, out });
            }
            FastAdmit::Charged(charge) => charge,
        };
        let reply = check_reply(&out);
        let pending = self
            .inner
            .submit_check_with(table, row, predicate, batch, durability, reply)?;
        charge.attach(&pending.waiter);
        Ok(PendingCheckReturning { pending, out })
    }

    /// A returning check's slot: its `previous_of` request, and its `current_of` with the
    /// condition's own column first (deduped), once every family is checked to be `table`'s.
    fn check_slot(
        &self,
        table: TableId,
        predicate: &Predicate,
        previous_of: Vec<(FamilyId, Vec<u8>)>,
        mut current_of: Vec<(FamilyId, Vec<u8>)>,
    ) -> Result<crate::shard::CheckSlot> {
        let (family, qualifier) = match predicate {
            Predicate::Exists { family, qualifier }
            | Predicate::Absent { family, qualifier }
            | Predicate::Value {
                family, qualifier, ..
            } => (*family, qualifier),
        };
        current_of.retain(|(f, q)| (*f, q) != (family, qualifier));
        current_of.insert(0, (family, qualifier.clone()));
        let view = self.inner.shared.view.load();
        for (f, _) in previous_of.iter().chain(&current_of) {
            if view.catalog.family(*f).is_none_or(|m| m.table != table) {
                return Err(Error::FamilyNotFound(format!(
                    "family {} is not in table {}",
                    f.0, table.0
                )));
            }
        }
        Ok(Arc::new(Mutex::new(crate::shard::CheckState {
            previous_of,
            current_of,
            ..Default::default()
        })))
    }

    /// [`submit`](Self::submit) for an async commit (D210): submitted at once while the
    /// shards' async commits in flight leave room, with its charge returned when it
    /// resolves; otherwise the pending commit holds the batch and its place in its shard's
    /// queue, and submits it when polled once admitted. Dropped before then, it writes
    /// nothing.
    pub fn submit_async(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
    ) -> Result<PendingCommit> {
        self.submit_async_with(batch, durability, None)
    }

    /// [`submit_async`](Self::submit_async), for a commit that may return its incremented
    /// counters (D314; `None` everywhere else, folded away).
    #[inline(always)]
    fn submit_async_with(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
        returning: Option<crate::shard::ReturnSlot>,
    ) -> Result<PendingCommit> {
        let inner = &self.inner;
        let Some(a) = &inner.admission else {
            return inner
                .route_and_send_with(batch, durability, None, None, returning, None, NoAdmission)
                .and_then(|routed| inner.submission(routed))
                .map(PendingCommit::from);
        };
        // D236: routed once; the charge goes to the shard the request is sent to (a
        // cross-shard commit's coordinator), on that shard's own count.
        let bytes = crate::admission::batch_bytes(&batch);
        match inner.route_and_send_with(
            batch,
            durability,
            None,
            None,
            returning,
            None,
            (&**a, bytes),
        )? {
            Routed::Held(prepared) => {
                let shard = usize::from(prepared.target.0);
                let admit = crate::Admit::new(Some(a), shard, bytes);
                let engine = Arc::clone(inner);
                // Sent once admitted; the `Mutex` only makes the closure `Sync`.
                let prepared = Mutex::new(Some(prepared));
                Ok(PendingCommit::waiting(
                    inner.shard_ref(ShardId(shard as u16)),
                    admit,
                    Box::new(move || {
                        let prepared = prepared
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .take()
                            .ok_or(Error::Closed)?;
                        engine.send(prepared).map(PendingCommit::from)
                    }),
                ))
            }
            Routed::Sent {
                target,
                waiter,
                spins,
                charge,
            } => {
                let pending = PendingCommit::from(Submission {
                    waiter,
                    shared: inner.shard_ref(target),
                    spins,
                });
                let mut charge = charge;
                charge.attach(&pending.sub.waiter);
                Ok(pending)
            }
        }
    }

    /// [`submit_check_and_mutate`](Self::submit_check_and_mutate) for an async commit, as
    /// [`submit_async`](Self::submit_async).
    pub fn submit_check_and_mutate_async(
        &self,
        table: TableId,
        row: &[u8],
        predicate: &Predicate,
        batch: WriteBatch,
        durability: Option<Durability>,
    ) -> Result<PendingCheck> {
        let mut charge = match self.inner.fast_admit(Some((table, row)), &batch) {
            FastAdmit::Wait(admit) => {
                let inner = Arc::clone(&self.inner);
                let (row, predicate) = (row.to_vec(), predicate.clone());
                return Ok(PendingCheck::waiting(
                    self.inner.shard_ref(ShardId(admit.shard() as u16)),
                    admit,
                    Box::new(move || {
                        inner.submit_check_and_mutate(table, &row, &predicate, batch, durability)
                    }),
                ));
            }
            FastAdmit::Charged(charge) => charge,
        };
        // A failed submission drops the charge, which returns it.
        let pending = self
            .inner
            .submit_check_and_mutate(table, row, predicate, batch, durability)?;
        charge.attach(&pending.waiter);
        Ok(pending)
    }

    /// Starts an optimistic transaction (Phase 4).
    pub fn begin(&self) -> Result<Txn> {
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        let snapshot = self.snapshot()?;
        Ok(Txn {
            engine: Arc::clone(&self.inner),
            snapshot,
            reads: Vec::new(),
            batch: WriteBatch::new(),
            xid: None,
        })
    }

    // ---- reads ----

    /// A snapshot of everything committed and applied so far. In a reader process this may
    /// do I/O: re-attach after a writer restart (`ShmRegion::is_stale`) and reload the
    /// manifest when its version changed (`Pager::reload_root`).
    pub fn snapshot(&self) -> Result<Snapshot> {
        self.inner.snapshot()
    }

    /// A snapshot that sees a commit only once it is durable at its level on its shard (D227,
    /// ICR 0037): what [`Engine::snapshot`] saw before D227. Every commit it reads is durable
    /// at its level: `GroupSync` and `Sync` commits survive a power loss, `Buffered` ones a
    /// process crash, `None` ones nothing. It may lag the visible state by the syncs in
    /// flight. In a reader process it may do I/O, as `snapshot` does.
    pub fn durable_snapshot(&self) -> Result<Snapshot> {
        self.inner.snapshot_of(true)
    }

    /// The newest visible version of one cell.
    pub fn get(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
    ) -> Result<Option<CellData>> {
        self.inner.get(snapshot, table, family, row, qualifier)
    }

    /// The newest visible version of one cell as of now, without creating a snapshot: loads
    /// the view through an `arc-swap` guard (no reference-count traffic) and pins only what
    /// the returned value needs.
    pub fn get_latest(
        &self,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
    ) -> Result<Option<CellData>> {
        let inner = &self.inner;
        if inner.role == Role::Reader {
            // The caller holds no snapshot, so one that a writer restart expired between
            // taking it and reading is retried with a fresh one (re-attached).
            let mut tries = 0;
            loop {
                let snapshot = inner.snapshot()?;
                // The generation's row cache first (D281); a hit is owned data.
                if let Some(rc) = snapshot.reader_row_cache()
                    && let Some(hit) = crate::row_cache::get_cached(
                        rc,
                        &snapshot.view,
                        snapshot.seqno,
                        inner.shared.clock_vfs.now_micros(),
                        table,
                        family,
                        row,
                        qualifier,
                    )
                {
                    return Ok(hit);
                }
                match inner.get(&snapshot, table, family, row, qualifier) {
                    Err(Error::SnapshotExpired) if tries < READER_EXPIRED_RETRIES => tries += 1,
                    other => return other,
                }
            }
        }
        // The seqno first, then the view: a seqno is only visible once the view holding its
        // memtables is published. Unpinned, the seqno must still be current after the view
        // loads: then no flush in between had inputs above it, so its GC kept what a read at
        // it sees (#315 review). Otherwise read again; under a steady stream of commits, fall
        // back to a pinned snapshot. (The loop of `Inner::latest_view`, written out: through
        // the helper, a point get measured a few instructions more, #287.)
        inner.check_process()?;
        for _ in 0..GET_LATEST_TRIES {
            let seqno = inner.shared.shm.visible_seqno();
            #[cfg(feature = "test-hooks")]
            inner
                .shared
                .hooks
                .sites
                .run(hooks::HookSite::LatestViewLoad);
            let view = inner.shared.view.load();
            if inner.shared.shm.visible_seqno() != seqno {
                continue;
            }
            if view.released {
                return Err(Error::Closed);
            }
            let clock = || inner.shared.clock_vfs.now_micros();
            if let Some(rc) = &inner.shared.row_cache
                && let Some(got) = crate::row_cache::get_through(
                    rc,
                    &view,
                    seqno,
                    clock(),
                    table,
                    family,
                    row,
                    qualifier,
                )
            {
                return got;
            }
            return get_in::<false>(&view, seqno, clock, table, family, row, qualifier, || {
                Arc::clone(&view)
            });
        }
        let snapshot = inner.snapshot()?;
        inner.get(&snapshot, table, family, row, qualifier)
    }

    /// Reads one row, projected by `spec`. `None` if the row has no visible cell.
    pub fn read_row(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        row: &[u8],
        spec: &ReadSpec,
    ) -> Result<Option<RowData>> {
        snapshot.check_process()?;
        let families = families_in_order(&snapshot.view, table, &spec.families)?;
        let now = self.inner.shared.clock_vfs.now_micros();
        snapshot.checked(read::read_row(snapshot, table, row, &families, spec, now))
    }

    /// Reads one row, projected by `spec`, into `sink`: the cells go straight into the
    /// caller's buffer, with no intermediate [`RowData`]. Reads `families` (empty: every
    /// family of the table) instead of `spec.families`, so a caller with the ids at hand need
    /// not build a `Vec` for them. Returns whether the row has a visible cell.
    pub fn read_row_into_families(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        row: &[u8],
        families: &[FamilyId],
        spec: &ReadSpec,
        sink: &mut impl read::RowSink,
    ) -> Result<bool> {
        snapshot.check_process()?;
        let families = families_in_order(&snapshot.view, table, families)?;
        let now = self.inner.shared.clock_vfs.now_micros();
        snapshot.checked(read::read_row_into(
            &snapshot.view,
            snapshot.seqno,
            table,
            row,
            &families,
            spec,
            now,
            false,
            sink,
        ))
    }

    /// A reader process's latest row read through its generation's row cache (D281): served
    /// or read at `snapshot`, a fill stored only while the snapshot still protects what it
    /// read, and the result checked as any snapshot read.
    #[allow(clippy::too_many_arguments)]
    fn read_row_cached_at(
        &self,
        rc: &crate::row_cache::RowCaches,
        snapshot: &Snapshot,
        table: TableId,
        row: &[u8],
        families: &[FamilyId],
        spec: &ReadSpec,
        sink: &mut impl read::RowSink,
    ) -> Result<bool> {
        snapshot.check_process()?;
        let families = families_in_order(&snapshot.view, table, families)?;
        let now = self.inner.shared.clock_vfs.now_micros();
        snapshot.checked(crate::row_cache::read_row_cached(
            rc,
            &snapshot.view,
            snapshot.seqno,
            table,
            row,
            &families,
            spec,
            now,
            false,
            sink,
            || snapshot.check_current().is_ok(),
        ))
    }

    /// [`Engine::get_latest`] as a future that never blocks on a block the cache does not
    /// hold: it fetches what it misses through the VFS's asynchronous reads and reads again
    /// (D196, ICR 0014). In a writer process the get runs at the call first, as the sync one
    /// does: a memtable or cache hit resolves there, as of the call, and the future holds
    /// only its result (#709). Otherwise the read point is taken on the first poll.
    pub fn get_latest_async(
        &self,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
    ) -> crate::GetFuture {
        crate::GetFuture::new(&self.inner, None, table, family, row, qualifier)
    }

    /// [`Engine::get`] (at `snapshot`) as a future, as [`Engine::get_latest_async`].
    pub fn get_async(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
    ) -> crate::GetFuture {
        crate::GetFuture::new(
            &self.inner,
            Some(snapshot.clone()),
            table,
            family,
            row,
            qualifier,
        )
    }

    /// [`Engine::read_row_latest_into`] that never blocks: the read runs now in cache-only
    /// mode, through the row cache. A memtable or cache hit is the async read's fast path: no
    /// future, no reference counted (#709). When the read would need a block the cache does
    /// not hold (and in a reader process), `Err` carries the block it missed on, with the
    /// read the cursor submitted for it, for [`Engine::read_row_latest_async_after`] to resume
    /// instead of submitting again; `sink` may then hold some of the row's cells. Dropping
    /// the miss is safe: a dropped `Completion` leaves the buffer with the backend until the
    /// device is done with it (pigeonhole-io's completion contract, #976).
    pub fn try_read_row_latest(
        &self,
        table: TableId,
        row: &[u8],
        families: &[FamilyId],
        spec: &ReadSpec,
        sink: &mut impl read::RowSink,
    ) -> std::result::Result<Result<bool>, crate::MissedRead> {
        crate::nonblocking::try_latest_now(&self.inner, |view, seqno, now, rc| {
            let families = families_in_order(view, table, families)?;
            if let Some(rc) = rc
                && crate::row_cache::serves_spec(spec)
            {
                return crate::row_cache::read_row_cached(
                    rc,
                    view,
                    seqno,
                    table,
                    row,
                    &families,
                    spec,
                    now,
                    true,
                    sink,
                    || true,
                );
            }
            read::read_row_into(view, seqno, table, row, &families, spec, now, true, sink)
        })
    }

    /// [`Engine::read_row_latest_into`] as a future, as [`Engine::get_latest_async`]: it
    /// resolves to `sink` holding the row, or `None` if the row has no visible cell.
    pub fn read_row_latest_async<S: read::RowSink + Clone + Unpin>(
        &self,
        table: TableId,
        row: &[u8],
        families: &[FamilyId],
        spec: &ReadSpec,
        sink: S,
    ) -> crate::RowFuture<S> {
        self.read_row_latest_async_after(
            crate::MissedRead::default(),
            table,
            row,
            families,
            spec,
            sink,
        )
    }

    /// [`Engine::read_row_latest_async`] after [`Engine::try_read_row_latest`] missed: the
    /// future starts by waiting on the read the call submitted (#709).
    pub fn read_row_latest_async_after<S: read::RowSink + Clone + Unpin>(
        &self,
        missed: crate::MissedRead,
        table: TableId,
        row: &[u8],
        families: &[FamilyId],
        spec: &ReadSpec,
        sink: S,
    ) -> crate::RowFuture<S> {
        crate::RowFuture::new(
            Arc::clone(&self.inner),
            None,
            missed,
            table,
            row,
            families,
            spec,
            sink,
        )
    }

    /// [`Engine::read_row_into_families`] (at `snapshot`) as a future, as
    /// [`Engine::read_row_latest_async`].
    pub fn read_row_async<S: read::RowSink + Clone + Unpin>(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        row: &[u8],
        families: &[FamilyId],
        spec: &ReadSpec,
        sink: S,
    ) -> crate::RowFuture<S> {
        crate::RowFuture::new(
            Arc::clone(&self.inner),
            Some(snapshot.clone()),
            crate::MissedRead::default(),
            table,
            row,
            families,
            spec,
            sink,
        )
    }

    /// As [`Engine::read_row_into_families`], as of now and without creating a snapshot:
    /// the view is read as [`Engine::get_latest`] reads it (the visible seqno, the view
    /// through an `arc-swap` guard, the seqno again), and a value the sink pins rather than
    /// copies pins only that view.
    pub fn read_row_latest_into(
        &self,
        table: TableId,
        row: &[u8],
        families: &[FamilyId],
        spec: &ReadSpec,
        sink: &mut impl read::RowSink,
    ) -> Result<bool> {
        let inner = &self.inner;
        if inner.role == Role::Reader {
            // As in `get_latest`: a snapshot a writer restart expired is retried.
            let mut tries = 0;
            loop {
                let snapshot = inner.snapshot()?;
                let read = match snapshot.reader_row_cache() {
                    Some(rc) if crate::row_cache::serves_spec(spec) => {
                        self.read_row_cached_at(rc, &snapshot, table, row, families, spec, sink)
                    }
                    _ => self.read_row_into_families(&snapshot, table, row, families, spec, sink),
                };
                match read {
                    Err(Error::SnapshotExpired) if tries < READER_EXPIRED_RETRIES => tries += 1,
                    other => return other,
                }
            }
        }
        if let Some((view, seqno)) = inner.latest_view()? {
            let families = families_in_order(&view, table, families)?;
            let now = inner.shared.clock_vfs.now_micros();
            if let Some(rc) = &inner.shared.row_cache
                && crate::row_cache::serves_spec(spec)
            {
                return crate::row_cache::read_row_cached(
                    rc,
                    &view,
                    seqno,
                    table,
                    row,
                    &families,
                    spec,
                    now,
                    false,
                    sink,
                    || true,
                );
            }
            return read::read_row_into(
                &view, seqno, table, row, &families, spec, now, false, sink,
            );
        }
        let snapshot = inner.snapshot()?;
        self.read_row_into_families(&snapshot, table, row, families, spec, sink)
    }

    /// Starts an ordered scan.
    pub fn scan(&self, snapshot: &Snapshot, table: TableId, spec: ScanSpec) -> Result<ScanCursor> {
        snapshot.check_process()?;
        let families = families_in_order(&snapshot.view, table, &spec.read.families)?;
        let now = self.inner.shared.clock_vfs.now_micros();
        Ok(ScanCursor::new(
            snapshot.clone(),
            table,
            spec,
            families.into_vec(),
            now,
        ))
    }

    /// A bounded-result read (D296): runs a visitor from `visitor` on every resolved cell of
    /// `spec.input`, where a scan would hand it out, and keeps what reducers from `reducer`
    /// keep (the k best, the first n, one per key). Each tablet group gets its own visitor
    /// and reducer and stops only on its own account; their results merge into exactly the
    /// sequential result at any `spec.parallelism`. Fan-out uses scoped threads owned by the
    /// call, and only on a thread that does not drive a shard (D88).
    pub fn reduce<V, R>(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        spec: &ReduceSpec,
        visitor: impl Fn() -> V + Sync,
        reducer: impl Fn() -> R + Sync,
    ) -> Result<Reduced<R::Item>>
    where
        V: CellVisitor<Item = R::Item>,
        R: Reducer,
    {
        snapshot.check_process()?;
        let families = families_in_order(&snapshot.view, table, &spec.read.families)?;
        let now = self.inner.shared.clock_vfs.now_micros();
        let may_fan_out = self
            .inner
            .shared
            .refuse_blocking_on_driver("reduce")
            .is_ok();
        read::reduce::reduce(
            snapshot,
            table,
            &families,
            spec,
            (now, may_fan_out, &self.inner.shared),
            &visitor,
            &reducer,
        )
    }

    /// [`Engine::reduce`], with the merged reducer handed back unfinished, for a caller that
    /// takes the result in another form (D308's [`ByteBudget::into_page`](crate::ByteBudget),
    /// with the cut and its overflow).
    pub fn reduce_into<V, R>(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        spec: &ReduceSpec,
        visitor: impl Fn() -> V + Sync,
        reducer: impl Fn() -> R + Sync,
    ) -> Result<(R, crate::ReduceStats)>
    where
        V: CellVisitor<Item = R::Item>,
        R: Reducer,
    {
        snapshot.check_process()?;
        let families = families_in_order(&snapshot.view, table, &spec.read.families)?;
        let now = self.inner.shared.clock_vfs.now_micros();
        let may_fan_out = self
            .inner
            .shared
            .refuse_blocking_on_driver("reduce")
            .is_ok();
        read::reduce::reduce_into(
            snapshot,
            table,
            &families,
            spec,
            (now, may_fan_out, &self.inner.shared),
            &visitor,
            &reducer,
        )
    }

    /// A multi-get (D299): the rows of `keys` under `snapshot`, in key order, with `read`'s
    /// selection applied to each. Each tablet's reads are set up once for all of its keys,
    /// and a row's sources move forward from the previous key's. Keys whose row has no cell
    /// the selection keeps are skipped ([`crate::KeyCursor::next_key`]). The row cache is not
    /// consulted.
    pub fn multi_get(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        keys: crate::KeySet,
        read: ReadSpec,
    ) -> Result<crate::KeyCursor> {
        snapshot.check_process()?;
        let families = families_in_order(&snapshot.view, table, &read.families)?;
        let now = self.inner.shared.clock_vfs.now_micros();
        crate::KeyCursor::new(
            snapshot.clone(),
            table,
            families.into_vec(),
            read,
            now,
            keys,
            Arc::clone(&self.inner.shared),
        )
    }

    /// A breadth-first traversal (D304): from `seeds`, `spec.hops` hops over the edge family
    /// `spec.family`, whose qualifiers name the destination rows. Each hop is one bounded
    /// read of the frontier ([`Engine::reduce`] over a key-set input) that keeps each
    /// destination not yet visited once, ranked by the first edge that reached it, within
    /// the per-node, per-hop and total limits. One snapshot covers every hop.
    pub fn traverse(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        seeds: Arc<crate::KeySet>,
        spec: &crate::TraverseSpec,
    ) -> Result<crate::Traversal> {
        snapshot.check_process()?;
        let now = self.inner.shared.clock_vfs.now_micros();
        let may_fan_out = self
            .inner
            .shared
            .refuse_blocking_on_driver("traverse")
            .is_ok();
        read::traverse::traverse(
            snapshot,
            table,
            seeds,
            spec,
            (now, may_fan_out, &self.inner.shared),
        )
    }

    /// [`Engine::traverse`] as a future that never blocks on a block it can fetch (D304 PR
    /// 2): each hop is read on the polling task through the multi-get cursor's async path,
    /// a poll yields after [`TRAVERSE_POLL_CELLS`](crate::TRAVERSE_POLL_CELLS) cells, and the
    /// result equals `traverse`'s. `spec.parallelism` is ignored.
    pub fn traverse_async(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        seeds: Arc<crate::KeySet>,
        spec: crate::TraverseSpec,
    ) -> Result<crate::PendingTraversal> {
        snapshot.check_process()?;
        Ok(read::traverse::PendingTraversal::new(
            snapshot.clone(),
            table,
            seeds,
            spec,
            self.inner.shared.clock_vfs.now_micros(),
            Arc::clone(&self.inner.shared),
        ))
    }

    /// An async exact nearest-neighbour search (D296): the `k` nearest vectors to `query`
    /// (prepared for the family, `Params::prepare`) in the one vector family `spec.read`
    /// names, over `spec.input` (one range, or a key set), as a future read on the polling
    /// task ([`crate::PendingNearest`]). Its result equals [`Engine::reduce`] with a typed
    /// [`crate::KnnVisitor`] and a `TopK` over the same input; `spec.parallelism` is
    /// ignored.
    pub fn nearest_async(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        spec: &crate::ReduceSpec,
        query: pigeonhole_format::vector::Prepared,
        k: usize,
    ) -> Result<crate::PendingNearest> {
        snapshot.check_process()?;
        let families = families_in_order(&snapshot.view, table, &spec.read.families)?;
        if families.len() != 1 {
            return Err(Error::InvalidArgument(
                "a nearest-neighbour search reads exactly one family".into(),
            ));
        }
        // With one version per cell, the read's value predicate tests the version the visitor
        // sees (D22), so the search tests it itself, before the visitor, where its misses
        // count toward the poll budget (#1237's rule).
        let mut read = spec.read.clone();
        read.versions = 1;
        let filter = read
            .value
            .take()
            .map(|p| (p, Arc::clone(&snapshot.view.ssts)));
        // The read's column limit counts only the columns that pass the predicate (the
        // resolver counts a column when its newest version passes), so it leaves the read
        // with the predicate, and the search counts the passing columns itself (simp724's A1
        // on #1286).
        let column_limit = if filter.is_some() {
            std::mem::take(&mut read.columns_per_row)
        } else {
            0
        };
        Ok(match &spec.input {
            crate::ReadInput::Ranges(ranges) => {
                let [(lo, hi)] = ranges.as_slice() else {
                    return Err(Error::InvalidArgument(
                        "an async nearest-neighbour search reads one range".into(),
                    ));
                };
                let mut scan = ScanSpec::new(lo.clone(), hi.clone());
                scan.read = read;
                let cursor = self.scan_async(snapshot, table, scan)?;
                read::knn::PendingNearest::scan(cursor, query, k, filter, column_limit)
            }
            crate::ReadInput::Keys(keys) => {
                let cursor = crate::KeyCursor::over(
                    snapshot.clone(),
                    table,
                    families.into_vec(),
                    read,
                    self.inner.shared.clock_vfs.now_micros(),
                    Arc::clone(keys),
                    Arc::clone(&self.inner.shared),
                )?;
                read::knn::PendingNearest::keys(
                    cursor,
                    Arc::clone(keys),
                    query,
                    k,
                    filter,
                    column_limit,
                )
            }
        })
    }

    /// [`reduce_into`](Self::reduce_into) as a future that never blocks on a block it can
    /// fetch (#1286, ICR 0122): `visitor` and `reducer` driven over one range or a key set on
    /// the polling task, as [`nearest_async`](Self::nearest_async) drives its search, in one
    /// pass in cell order (no fan-out: D296 rev 1.2 makes that the merged result). It
    /// resolves to the reducer, unfinished (a byte budget's
    /// [`into_page`](crate::ByteBudget::into_page)). A poll yields after
    /// [`REDUCE_POLL_CELLS`](crate::REDUCE_POLL_CELLS) cells or
    /// [`REDUCE_POLL_BYTES`](crate::REDUCE_POLL_BYTES) value bytes; the read's value
    /// predicate is tested by the read itself, so its misses count, and the column limit with
    /// it. A row's cells past its first block that miss the cache, and separated values, are
    /// read synchronously (counted in `async_sync_reads`).
    pub fn reduce_async<V, R>(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        spec: &crate::ReduceSpec,
        visitor: V,
        reducer: R,
    ) -> Result<crate::PendingReduce<V, R>>
    where
        V: CellVisitor<Item = R::Item>,
        R: Reducer,
    {
        snapshot.check_process()?;
        let families = families_in_order(&snapshot.view, table, &spec.read.families)?;
        read::reduce::refuse_excluded_resume(spec)?;
        // The predicate is tested in the driver, so its misses count toward a poll's bound
        // (#1237's rule), and the column limit leaves the read with it: the resolver counts
        // only the columns that pass (simp724's A1 on #1286).
        let mut read = spec.read.clone();
        let predicate = read
            .value
            .take()
            .map(|p| (p, std::mem::take(&mut read.columns_per_row)));
        let parts = read::reduce_async::Read {
            visitor,
            reducer,
            families: families.iter().copied().collect(),
            predicate,
            table,
            resume: spec.resume.clone(),
        };
        match &spec.input {
            crate::ReadInput::Ranges(ranges) => {
                let [(lo, hi)] = ranges.as_slice() else {
                    return Err(Error::InvalidArgument(
                        "an async bounded read reads one range".into(),
                    ));
                };
                let mut scan = ScanSpec::new(lo.clone(), hi.clone());
                scan.read = read;
                let cursor = self.scan_async(snapshot, table, scan)?;
                crate::PendingReduce::scan(cursor, parts)
            }
            crate::ReadInput::Keys(keys) => {
                let cursor = crate::KeyCursor::over(
                    snapshot.clone(),
                    table,
                    families.into_vec(),
                    read,
                    self.inner.shared.clock_vfs.now_micros(),
                    Arc::clone(keys),
                    Arc::clone(&self.inner.shared),
                )?;
                crate::PendingReduce::keys(cursor, Arc::clone(keys), parts)
            }
        }
    }

    /// [`Engine::scan`] for an async scan: its rows are polled with
    /// [`ScanCursor::poll_next_row`], which never blocks on a block it could predict (D196).
    pub fn scan_async(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        spec: ScanSpec,
    ) -> Result<ScanCursor> {
        Ok(self
            .scan(snapshot, table, spec)?
            .into_async(Arc::clone(&self.inner.shared)))
    }

    /// `cursor` as an async scan ([`Engine::scan_async`]) from where it stands: a sync scan
    /// already on a row can read that row's cells with [`ScanCursor::poll_next_cell`] (a
    /// lending walk that starts sync and goes on async, #1560). An async cursor is returned
    /// as it is.
    pub fn async_scan_from(&self, cursor: ScanCursor) -> ScanCursor {
        if cursor.is_async() {
            cursor
        } else {
            cursor.into_async(Arc::clone(&self.inner.shared))
        }
    }

    // ---- maintenance ----

    /// Freezes and flushes every memtable; returns when the SSTs are in the manifest. A
    /// memtable the arena has no chunk to replace (snapshots pin the retired ones) waits as
    /// a write stall does, and the flush fails with [`Error::Busy`] when no chunk frees up
    /// in time (D124, D126; issue #116).
    pub fn flush(&self) -> Result<()> {
        self.inner.shared.refuse_blocking_on_driver("flush")?;
        self.inner.flush_pending()?.wait()
    }

    /// Compacts every family of `table` (or all tables) fully: flushes, then merges every
    /// level into the last one.
    pub fn compact(&self, table: Option<TableId>) -> Result<()> {
        self.inner.shared.refuse_blocking_on_driver("compact")?;
        self.inner.compact_pending(table)?.wait()
    }

    /// Submits [`flush`](Engine::flush) without waiting: the [`PendingMaintenance`] resolves
    /// as `flush` returns (an async caller polls it). It never blocks, so a thread that
    /// drives a shard may call it (D88).
    pub fn submit_flush(&self) -> Result<PendingMaintenance> {
        self.inner.flush_pending()
    }

    /// Submits [`compact`](Engine::compact) without waiting, as
    /// [`submit_flush`](Engine::submit_flush). Each further round of a full compaction is
    /// submitted when the future sees the previous one done.
    pub fn submit_compact(&self, table: Option<TableId>) -> Result<PendingMaintenance> {
        self.inner.compact_pending(table)
    }

    /// Writes a consistent single-file copy to `dest` while writers run: everything visible
    /// at a snapshot taken now, as a clean database that opens without WAL replay. Visible is
    /// not durable (D227): the copy can hold commits whose sync had not finished, which a
    /// power loss then removes from this database.
    ///
    /// A reader process can back up too (ICR 0049). Its snapshot's pin in shared memory pins
    /// the whole view, memtables included, so the writer frees none of that view's memtables
    /// until the copy is done (the writer itself releases them after copying them, #262): a
    /// long backup from a reader of a write-heavy database can fill the writer's memtable
    /// arenas and make its commits wait. A writer restart while the copy runs fails it with
    /// `SnapshotExpired`, removing the partial copy, even one during the copy's own manifest
    /// commit, after every read (the data was complete; the check is conservative).
    pub fn backup(&self, dest: &Path) -> Result<()> {
        self.backup_of(dest, false)
    }

    /// As [`Engine::backup`], at a durable snapshot ([`Engine::durable_snapshot`], D227, ICR
    /// 0037): the copy holds only commits durable here at their level (a `GroupSync` or
    /// `Sync` one survives a power loss here; a `Buffered` or `None` one may not).
    pub fn backup_durable(&self, dest: &Path) -> Result<()> {
        self.backup_of(dest, true)
    }

    /// As [`Engine::backup`], of `snapshot` (#1436, ICR 0125): the copy holds exactly what the
    /// snapshot sees, so a feed opened `from_snapshot` on the same snapshot starts where the
    /// copy ends (a replica's bootstrap).
    pub fn backup_at(&self, snapshot: &Snapshot, dest: &Path) -> Result<()> {
        let _guard = self.inner.enter_maintenance()?;
        crate::maintenance::backup(&self.inner.shared, snapshot.clone(), dest)
    }

    fn backup_of(&self, dest: &Path, durable: bool) -> Result<()> {
        let inner = &self.inner;
        let _guard = inner.enter_maintenance()?;
        let snapshot = inner.snapshot_of(durable)?;
        crate::maintenance::backup(&inner.shared, snapshot, dest)
    }

    /// Truncates the free tail, relocates tail extents the manifest names and truncates the
    /// file again (decision D60). Returns the bytes the file shrank by. An extent with no
    /// free extent of its size below it stays; `NoSpace` means the disk filled while the
    /// manifest was being moved.
    pub fn shrink(&self) -> Result<u64> {
        let inner = &self.inner;
        if inner.read_only {
            return Err(Error::ReadOnly);
        }
        let _guard = inner.enter_maintenance()?;
        crate::maintenance::shrink(&inner.shared)
    }

    /// Counter checkpoints (D291) the shards kept, and those they dropped, since open. For
    /// tests and benchmarks.
    #[doc(hidden)]
    pub fn counter_checkpoints(&self) -> (u64, u64) {
        self.inner.shared.metrics.iter().fold((0, 0), |(k, d), m| {
            (
                k + m.checkpoints.load(Ordering::Relaxed),
                d + m.checkpoints_dropped.load(Ordering::Relaxed),
            )
        })
    }

    /// Returning commits' cells (D314) folded from the active memtable, and those that took
    /// the full read, since open. For tests and benchmarks.
    #[doc(hidden)]
    pub fn returning_folds(&self) -> (u64, u64) {
        self.inner.shared.metrics.iter().fold((0, 0), |(f, r), m| {
            (
                f + m.returning_fast.load(Ordering::Relaxed),
                r + m.returning_full.load(Ordering::Relaxed),
            )
        })
    }

    /// Whether a power loss now may leave a root commit without its change-feed Root entry,
    /// expiring every token at the next open: a manifest root commit in flight (its entry
    /// is appended once it completes), or a sidecar sync not yet landed (D310 fix A's
    /// window; an inspection helper for tests).
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn feed_sidecar_sync_pending(&self) -> bool {
        let shared = &self.inner.shared;
        shared
            .feed
            .as_ref()
            .is_some_and(|f| f.sidecar_sync_pending() || shared.manifest_flight.in_flight())
    }

    /// The change feed's sidecar syncs (D310 call 4, fix A): each makes the session's Root
    /// entries since the last durable, coalesced to one in flight. About one per root commit
    /// (manifest commits), never one per data commit. 0 with the feed off.
    pub fn feed_sidecar_syncs(&self) -> u64 {
        self.inner
            .shared
            .feed
            .as_ref()
            .map_or(0, |f| f.sidecar_syncs())
    }

    /// The change feed's background syncs since open (D310, *T_sync*): syncs submitted
    /// because fed `Buffered` or `None` records waited for one longer than the interval and
    /// no other sync covered them. 0 with the feed off.
    pub fn feed_background_syncs(&self) -> u64 {
        self.inner
            .shared
            .metrics
            .iter()
            .map(|m| m.feed_syncs.load(Ordering::Relaxed))
            .sum()
    }

    /// Group syncs finished since open, a failed one included (D310 PR 5b): one per sync
    /// covering `GroupSync` commits, however many groups it covered, with the feed on or
    /// off. Set against [`Engine::feed_background_syncs`] to see how often the feed's
    /// background sync runs beside the commits' own.
    pub fn group_syncs(&self) -> u64 {
        self.inner
            .shared
            .metrics
            .iter()
            .map(|m| m.group_syncs.load(Ordering::Relaxed))
            .sum()
    }

    /// Resizes this database's block cache to `block_bytes` and its row cache to `row_bytes`
    /// (#1761: `phdb serve` re-splitting a node's `--engine-memory` as partitions open and
    /// close). A shrink evicts unpinned entries down to the new size before returning, a few
    /// at a time with each cache shard's lock released between them; pinned blocks (open
    /// readers, SSTs' top indexes and filters) stay until released, so usage can stay over
    /// the new size by what is pinned. A grow evicts nothing. A cache that was off at open (0
    /// bytes) stays off: the row cache's watermarks exist only when it was on. In a reader
    /// process it resizes only that process's block cache (its row cache is its attachment's).
    /// Synchronous: call it off async workers.
    pub fn set_cache_capacities(&self, block_bytes: usize, row_bytes: usize) {
        self.inner.shared.cache.set_capacity(block_bytes);
        if let Some(rc) = &self.inner.shared.row_cache {
            rc.set_capacity(row_bytes);
        }
    }

    /// The block and row caches' configured capacities in bytes. A row cache that is off
    /// reports 0, and so does a reader process's: its row cache is its attachment's (D281),
    /// which this neither reports nor resizes (perf2's N1 on #1890).
    pub fn cache_capacities(&self) -> (usize, usize) {
        (
            self.inner.shared.cache.capacity(),
            self.inner
                .shared
                .row_cache
                .as_ref()
                .map_or(0, |rc| rc.capacity()),
        )
    }

    /// What the row cache did since open (D201); all zero when it is off. In a reader process,
    /// its cache since the last attach to a writer generation (D281). A method rather than [`Metrics`] fields, which would break struct literals.
    pub fn row_cache_stats(&self) -> RowCacheStats {
        if self.inner.forked() {
            return RowCacheStats::default();
        }
        if let Some(r) = &self.inner.reader {
            // A reader process: its current generation's cache (D281), from 0 at each
            // re-attach.
            let a = r.shm.lock().unwrap_or_else(PoisonError::into_inner);
            return a
                .row_cache
                .as_ref()
                .map(|rc| rc.stats())
                .unwrap_or_default();
        }
        self.inner
            .shared
            .row_cache
            .as_ref()
            .map(|rc| rc.stats())
            .unwrap_or_default()
    }

    /// Cached family rows a commit moved forward since open (D290's write-through, ICR
    /// 0082): 0 with the row cache off and in a reader process. A method of its own: a
    /// [`RowCacheStats`] field would break struct literals.
    pub fn row_cache_write_throughs(&self) -> u64 {
        if self.inner.forked() {
            return 0;
        }
        self.inner
            .shared
            .row_cache
            .as_ref()
            .map_or(0, |rc| rc.patches())
    }

    /// The shard that owns `row` of `table` in the current tablet map, or `None` if the
    /// table does not exist (ICR 0022). A routing hint for application-owned mode: it may
    /// change after a split, merge or move, and a commit from any thread is correct whatever
    /// shard owns its rows.
    pub fn shard_of(&self, table: TableId, row: &[u8]) -> Option<usize> {
        if self.inner.forked() {
            return None;
        }
        let view = self.inner.shared.view.load();
        view.tablets()
            .route(table, row)
            .map(|(_, shard)| usize::from(shard.0))
    }

    /// Splits the tablet of `table` holding `keys[0]` at `keys` (sorted, all inside that
    /// tablet), handing child `i` to shard `owners[i]`, and waits until the change is done.
    /// A bench hook (D213): a gate workload's table spread over every shard before it is
    /// measured, instead of waiting for the balancer to split and move it. Fails as a
    /// tablet change does (`InvalidArgument` for keys or owners that do not fit,
    /// `Unsupported` past a shard's slot budget).
    #[doc(hidden)]
    pub fn split_table(&self, table: TableId, keys: Vec<Vec<u8>>, owners: &[u16]) -> Result<()> {
        self.inner.shared.refuse_blocking_on_driver("split_table")?;
        let first = keys
            .first()
            .ok_or_else(|| Error::InvalidArgument("no split keys".to_owned()))?;
        let (tablet, shard) = self.inner.tablet_at(table, first)?;
        let owners = owners.iter().map(|&s| ShardId(s)).collect();
        self.inner
            .tablet_op(
                shard,
                crate::shard::TabletOpKind::Split {
                    tablet,
                    keys,
                    owners,
                },
            )?
            .wait()
    }

    /// Commit latency histograms per durability level (indexed by `Durability as usize`),
    /// summed over shards since open: half-power-of-two buckets of the time from a commit's
    /// submission to its resolution on its shard, bucket `b` starting at
    /// [`commit_latency_floor(b)`](Self::commit_latency_floor). A bench hook (D213): two
    /// readings, subtracted, give a phase's engine-side commit latency, which
    /// [`Metrics::commit_latency_nanos`] (since open) cannot.
    #[doc(hidden)]
    pub fn commit_latency_buckets(&self) -> [[u64; 64]; 4] {
        if self.inner.forked() {
            return [[0; 64]; 4];
        }
        let mut out = [[0u64; 64]; 4];
        for s in &self.inner.shared.metrics {
            for (d, hist) in out.iter_mut().enumerate() {
                for (b, h) in hist.iter_mut().enumerate() {
                    *h += s.latency[d][b].load(Ordering::Relaxed);
                }
            }
        }
        out
    }

    /// The lower bound in nanoseconds of [`commit_latency_buckets`](Self::commit_latency_buckets)'
    /// bucket `b`.
    #[doc(hidden)]
    pub fn commit_latency_floor(b: usize) -> u64 {
        bucket_floor(b)
    }

    /// Tablet changes refused for lack of room, summed over shards since open, as
    /// `(slot budget, view size)`: splits and moves a shard's memtable slots could not take
    /// (a size split the balancer found due but skipped counts once per balancer pass), and
    /// splits refused because the tablet map would not fit the shared-memory view buffer
    /// (D28). A rising first count means tablets that should split cannot: raise
    /// `memtable_budget` (#122). A method rather than a [`Metrics`] field, which would
    /// break struct literals.
    pub fn tablet_refusals(&self) -> (u64, u64) {
        if self.inner.forked() {
            return (0, 0);
        }
        self.inner.shared.metrics.iter().fold((0, 0), |(s, v), m| {
            (
                s + m.refused_slots.load(Ordering::Relaxed),
                v + m.refused_view.load(Ordering::Relaxed),
            )
        })
    }

    /// The active shard count shard 0's balancer published at its last pass and the count it
    /// is heading for: the same unless a growth is accruing its passes, then the count that
    /// growth reaches (D217's `k`, D242's amendment of 2026-10-19), or the store reads light
    /// enough for its first pack from all its shards, then the count that pack reaches
    /// (#983). `None` before its first decision (packing off, one shard, or no pass yet). A
    /// bench hook: the warm-up does not end while the two differ, so a measured phase never
    /// starts inside a regrow after a packed load or before the store's first pack.
    #[doc(hidden)]
    pub fn pack_target(&self) -> Option<(usize, usize)> {
        if self.inner.forked() {
            return None;
        }
        let target = self.inner.shared.pack_target.load(Ordering::Acquire);
        (target > 0).then(|| (self.inner.shared.pack_k.load(Ordering::Acquire), target))
    }

    /// The driver threads the shards run on now and whether every shard is on its driver
    /// (D289 PR 2), `None` without engine-owned threads. A bench hook: the warm-up does not end
    /// while the controller is still resizing or moving shards.
    #[doc(hidden)]
    pub fn driver_target(&self) -> Option<(usize, bool)> {
        let rt = self
            .inner
            .runtime
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        rt.as_ref()
            .map(|rt| (rt.driver_target(), rt.drivers_settled()))
    }

    /// Fixes the driver target at `k`, or with `None` gives it back to the controller (D289
    /// PR 2). For tests that move shards between drivers under load.
    #[doc(hidden)]
    pub fn force_driver_target(&self, k: Option<usize>) {
        let rt = self
            .inner
            .runtime
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(rt) = rt.as_ref() {
            rt.force_driver_target(k);
        }
    }

    /// The load controller's windows since the last call, one JSON object each (D289,
    /// #1015); empty in application-owned mode. The first call starts the log, and without
    /// the controller an observe-only one that never resizes. A bench hook.
    #[doc(hidden)]
    pub fn driver_trace(&self) -> Vec<String> {
        let rt = self
            .inner
            .runtime
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        rt.as_ref().map(|rt| rt.driver_trace()).unwrap_or_default()
    }

    /// Every tablet's row range, SST bytes and write load (D332, ICR 0142): for a cluster
    /// balancer choosing a split key. The bytes of an SST two tablets share (after a split,
    /// until compaction rewrites it) count once, divided between them. The write load is
    /// each tablet's moving average of rows written per balancer interval, as the shard that
    /// holds it now last published it: 0 until it has, after a move between shards too (the
    /// source shard's entry, stale, is never read), or with `tablet_changes` off. Not part
    /// of the stable API.
    #[doc(hidden)]
    pub fn tablets(&self) -> Vec<TabletStats> {
        let shared = &self.inner.shared;
        let view = shared.view.load();
        let loads: Vec<HashMap<TabletId, f64>> = shared
            .tablet_loads
            .iter()
            .map(|l| l.load().iter().copied().collect())
            .collect();
        let refs = view.catalog.sst_refs();
        view.tablets
            .iter()
            .map(|t| TabletStats {
                table: view
                    .catalog
                    .table(t.table)
                    .map(|i| i.name.clone())
                    .unwrap_or_default(),
                start: t.start.clone(),
                end: t.end.clone(),
                bytes: crate::shard::shared_bytes(&view, t, &refs),
                write_load: loads
                    .get(usize::from(t.shard.0))
                    .and_then(|l| l.get(&t.id))
                    .copied()
                    .unwrap_or(0.0),
            })
            .collect()
    }

    /// Bytes this database's files have read and written since open, as its `CountingVfs`
    /// counts them (D332, ICR 0142): `Metrics::device_read_bytes` and `device_write_bytes`
    /// without the rest of [`Engine::metrics`]. Not part of the stable API.
    #[doc(hidden)]
    pub fn device_bytes(&self) -> (u64, u64) {
        self.inner.shared.io.totals()
    }

    /// Per-shard commits, tablets and tablet changes, indexed by shard (a bench hook,
    /// issue #51).
    #[doc(hidden)]
    pub fn shard_stats(&self) -> Vec<ShardStats> {
        if self.inner.forked() {
            return Vec::new();
        }
        let shared = &self.inner.shared;
        let mut out: Vec<ShardStats> = shared
            .metrics
            .iter()
            .map(|m| ShardStats {
                commits: m.commits.iter().map(|c| c.load(Ordering::Relaxed)).sum(),
                tablets: 0,
                splits: m.splits.load(Ordering::Relaxed),
                merges: m.merges.load(Ordering::Relaxed),
                moves: m.moves.load(Ordering::Relaxed),
                busy_nanos: 0,
                sync_busy_nanos: m.sync_busy_nanos.load(Ordering::Relaxed),
                pool_busy_nanos: 0,
                spin_time_nanos: 0,
                commit_inflight_nanos: m.commit_inflight_nanos.load(Ordering::Relaxed),
                feed_retained_taken: m.wal.get().map_or(0, |c| c.retained_taken()),
            })
            .collect();
        if let Some(subs) = shared.submitters.get() {
            for (s, sub) in out.iter_mut().zip(subs.iter()) {
                s.busy_nanos = sub.busy_nanos();
                s.pool_busy_nanos = sub.pool_busy_nanos();
                s.spin_time_nanos = sub.spin_nanos();
            }
        }
        for t in shared.view.load().tablets().iter() {
            if let Some(s) = out.get_mut(usize::from(t.shard.0)) {
                s.tablets += 1;
            }
        }
        out
    }

    /// Whether this instance has failed (ICR 0040): a shard died (its thread panicked, or
    /// its application-owned driver was dropped before the close finished) or poisoned
    /// itself (a WAL write or sync failed, or its state could not be updated), or a manifest
    /// commit to the main file failed. A failed instance refuses some or all commits until
    /// it is closed and reopened; [`Engine::failure`] says which shard and why. Cheap: one
    /// atomic load.
    pub fn is_failed(&self) -> bool {
        if self.inner.forked() {
            return false;
        }
        self.inner.shared.failure.get().is_some()
    }

    /// The instance's first failure, if any (see [`Engine::is_failed`]). Later failures do
    /// not replace it.
    pub fn failure(&self) -> Option<crate::Failure> {
        if self.inner.forked() {
            return None;
        }
        self.inner.shared.failure.get()
    }

    /// The CPUs this engine pinned its compaction threads to (D235, ICR 0134), one per
    /// pinned compaction thread. Empty when none is pinned: no compaction threads,
    /// application-owned mode, `pin_threads` off, a platform or CPU set where pinning is
    /// unsafe, too few free CPUs (D252: the shards are pinned first), or every pin refused.
    pub fn pinned_compaction_cpus(&self) -> Vec<usize> {
        self.inner
            .runtime
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map_or_else(Vec::new, |rt| rt.pinned_compaction_cpus().to_vec())
    }

    /// The CPUs this engine pinned its shard threads to (D235, ICR 0101), one per pinned
    /// shard driver thread. Empty when none is pinned: application-owned mode, `pin_threads`
    /// off, a platform or CPU set where pinning is unsafe, or every pin refused.
    pub fn pinned_shard_cpus(&self) -> Vec<usize> {
        self.inner
            .runtime
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map_or_else(Vec::new, |rt| rt.pinned_driver_cpus().to_vec())
    }

    /// Current metrics.
    pub fn metrics(&self) -> Metrics {
        if self.inner.forked() {
            return Metrics::default();
        }
        let shared = &self.inner.shared;
        let mut m = Metrics::default();
        if let Some(rt) = self
            .inner
            .runtime
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            let p = rt.pinning();
            m.pinned_threads = (p.pinned as u64, p.threads as u64);
            m.confined_threads = p.confined as u64;
            m.unpinned = match (p.unpinned, p.failed) {
                (Some(why), _) => Some(why.as_str()),
                (None, 0) => None,
                (None, _) => Some("the OS refused some pins"),
            };
        }
        for d in 0..4 {
            let mut hist = [0u64; 64];
            for s in &shared.metrics {
                m.commits[d] += s.commits[d].load(Ordering::Relaxed);
                for (b, h) in hist.iter_mut().enumerate() {
                    *h += s.latency[d][b].load(Ordering::Relaxed);
                }
            }
            m.commit_latency_buckets[d] = LatencyBuckets(hist);
            let total: u64 = hist.iter().sum();
            if total > 0 {
                for (i, q) in [0.5, 0.99, 0.999].into_iter().enumerate() {
                    let target = ((total as f64 * q).ceil() as u64).max(1);
                    let mut seen = 0;
                    for (b, h) in hist.iter().enumerate() {
                        seen += h;
                        if seen >= target {
                            m.commit_latency_nanos[d][i] = bucket_floor(b);
                            break;
                        }
                    }
                }
            }
        }
        (m.device_read_bytes, m.device_write_bytes) = shared.io.totals();
        for s in &shared.metrics {
            let limit = s.memtable_limit.load(Ordering::Relaxed);
            m.memtable_limit += limit;
            m.memtable_bytes += limit.saturating_sub(s.memtable_free.load(Ordering::Relaxed));
            m.group_sync_nanos += s.sync_busy_nanos.load(Ordering::Relaxed);
            m.flushes += s.flushes.load(Ordering::Relaxed);
            m.compactions += s.compactions.load(Ordering::Relaxed);
            m.flush_failures += s.flush_failures.load(Ordering::Relaxed);
            m.compaction_failures += s.compaction_failures.load(Ordering::Relaxed);
            m.compactions_reclaimed += s.compactions_reclaimed.load(Ordering::Relaxed);
            m.room_stalls.0 += s.room_stalls.load(Ordering::Relaxed);
            m.room_stalls.1 += s.room_stall_nanos.load(Ordering::Relaxed);
            m.pacing_stalls.0 += s.pacing_stalls.load(Ordering::Relaxed);
            m.pacing_stalls.1 += s.pacing_stall_nanos.load(Ordering::Relaxed);
            m.unpin.0 += s.unpin_passes.load(Ordering::Relaxed);
            m.unpin.1 += s.unpin_flushes.load(Ordering::Relaxed);
            m.wal_inline_syncs += s.wal.get().map_or(0, |c| c.inline_rollover_syncs());
            m.wal_rollover_blocks += s.wal.get().map_or(0, |c| c.rollover_blocks());
            let x = &mut m.cross_shard;
            x.rounds += s.cross.rounds.load(Ordering::Relaxed);
            x.refused_rounds += s.cross.refused_rounds.load(Ordering::Relaxed);
            let refused = |r: CrossRefusal| s.cross.refused[r as usize].load(Ordering::Relaxed);
            x.refused_moved += refused(CrossRefusal::Moved);
            x.refused_room += refused(CrossRefusal::Room);
            x.refused_pending_overlap += refused(CrossRefusal::PendingOverlap);
            x.failed_fast += s.cross.failed_fast.load(Ordering::Relaxed);
            x.share_waits += s.cross.share_waits.load(Ordering::Relaxed);
            x.share_wait_nanos += s.cross.share_wait_nanos.load(Ordering::Relaxed);
            let most = |i: usize| s.cross.max_attempts[i].load(Ordering::Relaxed);
            x.max_attempts_blind = x.max_attempts_blind.max(most(0));
            x.max_attempts_reading = x.max_attempts_reading.max(most(1));
            m.external_prepares += s.external_prepares.load(Ordering::Relaxed);
            m.external_decides.0 += s.external_commits.load(Ordering::Relaxed);
            m.external_decides.1 += s.external_aborts.load(Ordering::Relaxed);
        }
        m.feed_external = (
            shared.feed_external_holds.load(Ordering::Relaxed),
            shared.feed_external_evictions.load(Ordering::Relaxed),
        );
        let pager = shared.pager.stats();
        m.stalls = (
            m.room_stalls.0 + m.pacing_stalls.0,
            m.room_stalls.1 + m.pacing_stalls.1,
        );
        m.file_growths = (pager.growths, pager.growth_nanos);
        m.file_growths_ahead = (pager.growths_ahead, pager.ahead_nanos);
        m.file_punches = (pager.punches, pager.punch_nanos);
        m.file_punch_bytes = pager.punch_bytes;
        m.file_punched_bytes = pager.punched_bytes;
        if let Some(p) = &shared.punch {
            m.file_punch_passes = (
                p.passes.load(Ordering::Relaxed),
                p.refusals.load(Ordering::Relaxed),
            );
        }
        m.async_sync_reads = shared.async_sync_reads.load(Ordering::Relaxed);
        m.default_ts_lead_micros = shared.clock.lead(shared.clock_vfs.now_micros());
        m.block_cache = shared.cache.hits_and_misses();
        m.block_cache_pinned = shared.cache.pinned() as u64;
        m.block_cache_capacity = shared.cache.capacity() as u64;
        m.block_cache_pinned_warnings = shared.cache.pinned_warnings();
        m.cache_deferred_evictions = (
            shared.cache.deferred_evictions(),
            shared
                .row_cache
                .as_ref()
                .map_or(0, crate::row_cache::RowCaches::deferred_evictions),
        );
        m.commit_parks = shared.commit_parks.load(Ordering::Relaxed);
        if self.inner.reader.is_none() {
            let (active, total) = shared.shm.reader_slot_usage();
            m.reader_slots = (u64::from(active), u64::from(total));
            m.reader_slots_reclaimed = shared.reader_slots_reclaimed.load(Ordering::Relaxed);
            if let Some((seqno, view)) = shared.shm.oldest_reader_pin() {
                let views = if view == 0 {
                    0
                } else {
                    shared.shm.view_version().saturating_sub(view)
                };
                let seqnos = if seqno == 0 {
                    0
                } else {
                    shared.shm.visible_seqno().saturating_sub(seqno)
                };
                m.reader_pin_lag = (views, seqnos);
            }
        }
        m.shard_commit_inflight_nanos = shared
            .metrics
            .iter()
            .map(|m| m.commit_inflight_nanos.load(Ordering::Relaxed))
            .sum();
        if let Some(subs) = shared.submitters.get() {
            for sub in subs.iter() {
                let (parks, wakes) = sub.idle_counts();
                m.shard_idle.0 += parks;
                m.shard_idle.1 += wakes;
                m.shard_busy_nanos += sub.busy_nanos();
                m.shard_pool_busy_nanos += sub.pool_busy_nanos();
                m.shard_spin_time_nanos += sub.spin_nanos();
                let (fallbacks, room) = sub.background_take_backs();
                m.background_take_backs.0 += fallbacks;
                m.background_take_backs.1 += room;
            }
        }
        if let Some(callers) = shared.callers.get() {
            for c in callers.iter() {
                m.caller_turns += c.turns();
                m.caller_backstop_wakes += c.backstop_wakes();
            }
        }
        let w = &shared.visibility;
        m.visibility_waits = (
            w.waits.load(Ordering::Relaxed),
            w.scanned.load(Ordering::Relaxed),
        );
        m.visibility_wakes = (
            w.passes.load(Ordering::Relaxed),
            w.woken.load(Ordering::Relaxed),
        );
        m.visibility_contended = shared.waiters.contended();
        m
    }

    /// Stops the shards: every shard finishes its in-flight groups and cross-shard commits,
    /// flushes its memtables, checkpoints and syncs its stream; the last one records the
    /// clean close and, if no reader is attached, removes the WAL files and the
    /// shared-memory region, leaving one file at rest.
    ///
    /// In engine-owned mode this waits for the shards and returns the final result (a shard
    /// thread that panicked is reported as an error).
    ///
    /// In application-owned mode the application keeps driving every shard as usual until
    /// [`EngineShard::closed`] returns `Some`, then drops it. Called on a thread that drives
    /// no shard, once every shard has been run, `close` waits for that and returns the final
    /// result.
    ///
    /// Called on a thread that drives a shard, or before every shard has been run at least
    /// once, `close` cannot wait: it returns `Ok(())` as soon as it has told the shards to
    /// close. That `Ok` says nothing about the outcome: a failed or unclean close is then
    /// reported **only** by [`EngineShard::closed`].
    ///
    /// The close returns, and releases the writer lock, only once every WAL write the
    /// instance submitted to the I/O backend has landed (#824), so no opener can reuse a
    /// segment slot under a write that lands later. On a device that never answers it
    /// blocks, as a blocking sync would; so does dropping the last `Engine` handle, on
    /// whatever thread does it, and a second `close` made meanwhile. In application-owned
    /// mode that wait runs inside the final close, on the application thread driving the
    /// last shard, before [`EngineShard::closed`] reports.
    pub fn close(&self) -> Result<()> {
        // A forked child's copy does nothing (#901, #898): no flush, WAL, root commit,
        // cleanup or lock release.
        if pigeonhole_io::sys::process_id() != self.inner.opened_in {
            return Ok(());
        }
        self.inner.close(true)
    }

    /// Closes as [`Engine::close`] does, keeping the writer lock and presence for an
    /// [`Engine::open_with`] of the same path (D265): the close's result, and the handover,
    /// or `None` when this call did not start the close (a `close`, or another
    /// `close_for_reopen`, was already under way: this call waits for it, and that close
    /// releases the locks, or hands them over if it is a `close_for_reopen` itself) or when
    /// the final close had already released them (every shard
    /// was dead and the close ran before this call); the caller then falls back to
    /// [`Engine::open`]. Dropping the handover releases the locks, but runs no last-one-out
    /// cleanup: the WAL files and the shm region stay, as after a crashed writer, and the
    /// next open replays and rebuilds. Engine-owned writers only: an application-owned
    /// engine's close cannot wait, and a reader holds no writer lock. For `pigeonhole`'s
    /// automatic recovery (#620); not a stable API.
    /// Releases `held`, a handover this engine's [`close_for_reopen`](Self::close_for_reopen)
    /// gave, once nothing will reopen its file (#1436: a replica's re-bootstrap renamed a new
    /// copy over the path, simp724's A3 on #1583). It runs the last-one-out cleanup the
    /// handover skipped: if no reader process is still attached, the old file's shm region
    /// goes. A reader that is attached removes it at its own close. The old file's WAL files
    /// are the caller's (`remove_side_files` before the rename).
    #[doc(hidden)]
    pub fn retire(&self, mut held: Handover) -> Result<()> {
        let Some(locks) = held.locks.take() else {
            return Ok(());
        };
        let last = match &locks.presence {
            Some(presence) if pigeonhole_io::sys::process_id() == self.inner.opened_in => {
                presence.try_become_last()?
            }
            _ => false,
        };
        if last {
            let shared = &self.inner.shared;
            ShmRegion::remove(&shared.vfs, shared.identity, shared.shm_dir.as_deref())?;
        }
        drop(locks);
        Ok(())
    }

    #[doc(hidden)]
    pub fn close_for_reopen(&self) -> (Result<()>, Option<Handover>) {
        if let Err(e) = self.inner.check_process() {
            return (Err(e), None);
        }
        if self.inner.role != Role::Writer || self.inner.application_owned {
            return (
                Err(Error::InvalidArgument(
                    "close_for_reopen needs an engine-owned writer".to_owned(),
                )),
                None,
            );
        }
        let (result, started_here) = self.inner.close_with(true, true);
        // The instance is closed either way: release what it holds (the view, the caches;
        // the arenas once the reopen supersedes the region and no view lives).
        self.inner.shared.release_memory();
        if !started_here {
            return (result, None);
        }
        let locks = self
            .inner
            .shared
            .locks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        (
            result,
            locks.map(|locks| Handover {
                locks: Some(Box::new(locks)),
                path: self.inner.path.clone(),
            }),
        )
    }

    /// Releases what a closed writer still holds that is large, so a handle that keeps it
    /// alive keeps only a light shell (D265): the last view (its frozen memtables, open SSTs
    /// and the blocks they pin), the block and row caches, and the memtable arenas' pages.
    /// [`Engine::close_for_reopen`] runs it; call it again once the reopen ([`Engine::open_with`])
    /// succeeded, since the arenas are freed only when no other process can take the region
    /// for current (the reopen's new generation supersedes it) and no in-process view lives
    /// (a snapshot from before the close holds one: then the release runs when the last
    /// goes). Linux frees the arena pages; macOS and Windows cannot (they stay until the
    /// last handle and snapshot drop). A no-op on an open instance, on a reader and on an
    /// application-owned engine (the application drives its close); a plain [`Engine::close`]
    /// releases nothing, unless a `close_for_reopen` raced it (that call releases after the
    /// close it waited for). For `pigeonhole`'s
    /// automatic recovery (#620); not a stable API.
    #[doc(hidden)]
    pub fn release_memory(&self) {
        if self.inner.forked() {
            return;
        }
        if self.inner.role == Role::Writer && !self.inner.application_owned {
            self.inner.shared.release_memory();
        }
    }

    /// Waits until this instance records a failure ([`Engine::is_failed`]; `true`, at once if
    /// it already has), or until `deadline` passes or the instance's close finishes
    /// (`false`). Blocks on a condition variable: no polling. For `pigeonhole`'s automatic
    /// recovery (#620, D265); not a stable API.
    #[doc(hidden)]
    pub fn wait_failed(&self, deadline: std::time::Instant) -> bool {
        if self.inner.forked() {
            return false;
        }
        let shared = &self.inner.shared;
        let failed = shared
            .failure
            .wait(deadline, || shared.closed.load(Ordering::Acquire));
        #[cfg(feature = "test-hooks")]
        if failed {
            shared.hooks.sites.run(hooks::HookSite::FailureWake);
        }
        failed
    }

    /// How many threads are blocked waiting for this instance's failure or close
    /// ([`Engine::wait_failed`], and a write's wait for a reply its shard dropped): an
    /// inspection helper for tests, so one can fail or close the instance under a waiter
    /// that is already waiting.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn failure_waiters(&self) -> usize {
        self.inner.shared.failure.waiting()
    }
}

/// A change-feed retention hold ([`Engine::hold_feed_retention`], D331): released when
/// dropped. Not part of the stable API.
#[doc(hidden)]
#[derive(Debug)]
pub struct FeedRetentionHold {
    shared: Arc<Shared>,
    hold: Arc<crate::feed::RetentionHold>,
}

impl FeedRetentionHold {
    /// Whether it lapsed at its cap: retention trims again, and a reader that relied on it
    /// may find its position gone (its feed then expires).
    pub fn lapsed(&self) -> bool {
        self.hold.lapsed()
    }
}

impl Drop for FeedRetentionHold {
    fn drop(&mut self) {
        if let Some(feed) = &self.shared.feed {
            feed.release_retention(&self.hold);
        }
    }
}

/// What [`Engine::close_for_reopen`] keeps for [`Engine::open_with`]: the writer lock, the
/// presence and the handle they live on, and the path they belong to (D265). Dropping it
/// releases the locks but runs no last-one-out cleanup: the WAL files and the shm region
/// stay, as after a crashed writer.
#[doc(hidden)]
#[derive(Debug)]
pub struct Handover {
    /// `None` only in the handover `open_with` returns when it lost the locks (never
    /// expected: they move into the engine as the open's last step). Boxed: it rides in
    /// `open_with`'s error, which clippy keeps small.
    locks: Option<Box<Locks>>,
    path: PathBuf,
}

impl Handover {
    /// The locks of the file at `side`, for an [`Engine::open_with`] of `target` once `side`
    /// has been renamed over it (#1436: a replica's re-bootstrap, simp724's sequence). Opens
    /// `side` and takes its writer byte and presence on that handle, so the inode that becomes
    /// `target` is locked from before the rename until the new engine holds it; a second
    /// writer is refused throughout. Fails with `WriterLocked` if another holds `side`.
    ///
    /// `side` must have been closed cleanly (simp724's A1 on #1583): its WAL streams are named
    /// after `side`, so once it's renamed nothing would replay them, and a commit only they
    /// held (a replica's state, written just before) would be lost without a word. A side
    /// file whose last writer didn't close cleanly is refused (`InvalidArgument`); reopen
    /// and close it first. A side file that was only ever created clean (a backup) passes.
    pub fn adopt(vfs: &VfsRef, side: &Path, target: &Path, allow_fuse: bool) -> Result<Handover> {
        let mut open_opts = OpenOptions::read();
        open_opts.write = true;
        let file = vfs.open(side, open_opts)?;
        check_local(&file, allow_fuse)?;
        let writer = WriterLock::acquire(&file)?;
        let presence = Presence::acquire(&file)?;
        // Under the writer byte: no writer can open `side` and clear the flag after this.
        if !Pager::open(vfs, side, false)?.clean_shutdown() {
            return Err(Error::InvalidArgument(format!(
                "{} wasn't closed cleanly: its WAL would be left behind by the replace; \
                 open and close it first",
                side.display()
            )));
        }
        Ok(Handover {
            locks: Some(Box::new(Locks {
                _writer: writer,
                presence: Some(presence),
                shared: false,
                file,
            })),
            path: target.to_path_buf(),
        })
    }
}

/// Closes as [`Engine::close`] does (an application-owned engine's drop cannot wait). It
/// can block on a device that never answers, as `close` does (#824).
impl Drop for Engine {
    fn drop(&mut self) {
        // In a forked child nothing of the engine may be torn down: its threads run only in
        // the parent (joining them would wait for ever) and its descriptors and arenas are
        // the parent's. Leak the instance (#901).
        if pigeonhole_io::sys::process_id() != self.inner.opened_in {
            std::mem::forget(Arc::clone(&self.inner));
            return;
        }
        if self.inner.role == Role::Writer {
            let _ = self.inner.close(!self.inner.application_owned);
        } else {
            let _ = self.inner.close_reader();
        }
    }
}

/// Flushes every recovered memtable synchronously at open (the shard count changed, so the
/// streams' records no longer map to shards; decision D20): one SST per non-empty memtable,
/// `SetFlushed` per slot, every stream checkpointed to its end (extra streams to zero, since
/// they are removed afterwards).
/// Recovered memtables already written to SSTs at open, committed with the rest by
/// `flush_recovered` (#143). Until that commit succeeds the SSTs' extents are pending
/// output: dropping this (the open failed anywhere after a spill) gives them back.
struct Spilled {
    pager: Arc<Pager>,
    /// Replay ran short of arena room at least once.
    spilled: bool,
    /// A read-only open (ICR 0059): running short fails with `ReadOnlyOpen` instead.
    refuse: bool,
    /// The edits to commit: the `AddSst` of every SST written so far, then (in
    /// `flush_recovered`) the rest of the open-time flush.
    edits: Vec<Edit>,
    /// The largest seqno written to SSTs per slot.
    flushed: BTreeMap<(TabletId, FamilyId), Seqno>,
}

impl Spilled {
    fn new(pager: Arc<Pager>) -> Self {
        Self {
            pager,
            spilled: false,
            refuse: false,
            edits: Vec::new(),
            flushed: BTreeMap::new(),
        }
    }
}

impl Drop for Spilled {
    fn drop(&mut self) {
        for e in self.edits.drain(..) {
            if let Edit::AddSst { meta, .. } = e {
                self.pager.abandon(meta.extent);
            }
        }
    }
}

/// Before replaying `bytes`: if some shard's arena may not hold its share, writes every
/// recovered memtable to SSTs first. Replay cannot flush the way a running shard does (it
/// may not move a checkpoint past records whose prepares are still being resolved), so it
/// spills everything and finishes as a layout change does (D121): the edits commit with
/// the flush of what is left, which checkpoints every stream to its end. Without this, a
/// database reopened with fewer shards or a smaller budget than it crashed with could not
/// open at all (#143).
fn make_room(
    shared: &Shared,
    catalog: &Catalog,
    states: &mut [ShardState],
    bytes: &[u8],
    spill: &mut Spilled,
) -> Result<()> {
    if states.iter().all(|s| s.replay_fits(bytes)) || !states.iter().any(|s| s.has_recovered()) {
        return Ok(());
    }
    if spill.refuse {
        return Err(Error::ReadOnlyOpen(
            "the WAL to replay does not fit the memtable budget, and replay would have to \
             flush it to SSTs; raise memtable_budget to open read-only"
                .to_owned(),
        ));
    }
    crate::shard::trace!("replay: an arena is short, spilling recovered memtables");
    spill.spilled = true;
    spill_recovered(shared, catalog, states, spill)
}

/// Writes every recovered memtable of `states` to L0 SSTs, adding to `spill`.
fn spill_recovered(
    shared: &Shared,
    catalog: &Catalog,
    states: &mut [ShardState],
    spill: &mut Spilled,
) -> Result<()> {
    let created = shared.clock_vfs.now_micros();
    for state in states.iter_mut() {
        for ((tablet, family), reader, bytes, max_seqno) in state.take_memtables() {
            let Some(meta) = catalog.family(family) else {
                continue;
            };
            let mut opts = SstWriterOptions::for_family(&meta.options, meta.table, family, tablet);
            opts.created_micros = created;
            let mut sink = SstSink::new(
                Arc::clone(&shared.pager),
                Arc::clone(&shared.sst_ids),
                opts,
                bytes,
            );
            if let Err(e) = write_memtable(&mut sink, &reader) {
                sink.abandon();
                return Err(e);
            }
            spill.edits.extend(sink.take_edits(tablet, family, 0));
            let f = spill.flushed.entry((tablet, family)).or_insert(max_seqno);
            *f = (*f).max(max_seqno);
        }
        state.release_taken();
    }
    Ok(())
}

/// After replay (#230): drops every blob file that nothing points into, neither an SST's
/// recorded references (#240), nor an SST of its family without a record, nor a recovered
/// memtable entry. Flushes, compactions, blob GC and backups commit a blob file in the same
/// manifest commit as the SSTs that point into it, so only a value separated at commit time
/// can leave one: its commit never became durable, or was refused and its release did not
/// run before the process ended.
/// The WAL options for a stream recovery reopens: with the feed on, its retention counted in
/// the file's own slot size, which the file keeps whatever `wal.segment_size` the open asks
/// for (#1471). Before the stream adopts its slots, since retention sets its floor there and
/// the floor never goes down.
fn stream_wal_opts(
    shared: &Shared,
    mut opts: pigeonhole_wal::WalOptions,
    rec: &Recovery,
) -> pigeonhole_wal::WalOptions {
    // Without a segment (`slot_size` is `None`) `into_stream` starts the file afresh at
    // `opts.segment_size`, the configured size, which `retain_segments` (set from the feed
    // at open) is already counted in.
    if let (Some(feed), Some(slot)) = (&shared.feed, rec.slot_size()) {
        opts.retain_segments = feed.retain_for(slot);
    }
    opts
}

/// [`EngineOptions::wal_preallocate`] (D157 amendment, #1621, ICR 0130): sizes each stream's
/// ring to what it holds in steady state, zero-filled and synced, one thread per stream. The
/// ring is the slot in use, ⌈`pin_bytes` / slot⌉ of unflushed log (the checkpoint's lag,
/// D229), the spares and the change feed's retention. `streams` pairs each stream's spares
/// with its retention in segments. A reopened stream's slots count, so a ring already that
/// size gets nothing.
fn preallocate_wal(streams: &[(SpareSegments, u32)], pin_bytes: u64) -> Result<()> {
    let slots = |spares: &SpareSegments, retain: u32| {
        let pinned = pin_bytes.div_ceil(spares.segment_size().max(1));
        u32::try_from(pinned)
            .unwrap_or(u32::MAX)
            .saturating_add(1)
            .saturating_add(spares.target())
            .saturating_add(retain)
    };
    std::thread::scope(|scope| {
        let jobs: Vec<_> = streams
            .iter()
            .map(|(spares, retain)| {
                let n = slots(spares, *retain);
                std::thread::Builder::new()
                    .name("pigeonhole-wal-presize".into())
                    .spawn_scoped(scope, move || spares.prepare_ring(n))
            })
            .collect();
        // Every thread is joined before an error returns (the scope joins the rest).
        let mut out = Ok(());
        for job in jobs {
            let r = match job {
                Ok(t) => t.join().unwrap_or_else(|p| std::panic::resume_unwind(p)),
                Err(e) => Err(pigeonhole_io::Error::os("spawn a WAL pre-size thread", e).into()),
            };
            if out.is_ok() {
                out = r.map(|_| ()).map_err(Error::from);
            }
        }
        out
    })
}

/// Registers a stream's feed marks with the change feed (D310), when it is on. `in_doubt`:
/// the checkpoint the stream recovered from, when it holds a share in doubt (D329).
fn note_feed_marks(shared: &Shared, stream: usize, wal: &WalStream, in_doubt: Option<Lsn>) {
    if let (Some(feed), Some(marks)) = (&shared.feed, wal.feed_marks()) {
        // The start of the stream's first segment of this open: every record before it has
        // a key below the allocator's start (the reader's start bound, D310 PR 3). For a new
        // stream that is the start of its only segment, so nothing counts as dropped.
        //
        // Not with a share in doubt from an earlier session (#2189): its PREPARE is before
        // that segment, and its key, its Decision's apply seqno, will be above the start. A
        // start past it would hold no share when the Decision comes, and expire as a gap.
        // From the checkpoint the stream recovered from instead: every record before it was
        // applied in an earlier session, so its key is below the start too, and the share is
        // after it (the checkpoint never passes a record still needed, simp724 on #2189). The
        // share is logged on its shard again, so no checkpoint of this open passes it either
        // until it's decided, as in the session that prepared it.
        let key = shared.shm.next_seqno().saturating_sub(1);
        let at = in_doubt.unwrap_or(Lsn::new(marks.head(), 0));
        feed.note_checkpoint(stream, at, key);
        // Published in shared memory too, for change feeds in any process (layout version
        // 8, D310 PR 4). Before the shard runs, so the first publication races no store.
        marks.set_mirror(Box::new(ShmMarks {
            shm: shared.shm.clone(),
            shard: stream as u32,
            feed: Arc::downgrade(feed),
        }));
        feed.set_marks(stream, marks);
    }
}

/// A stream's feed marks in the shared-memory region (D310 PR 4). `feed` is weak: the feed
/// holds the stream's `FeedMarks`, which hold this.
#[derive(Debug)]
struct ShmMarks {
    shm: ShmRegion,
    shard: u32,
    feed: std::sync::Weak<crate::feed::Feed>,
}

impl ShmMarks {
    /// The lost bound for `floor` (`FEED_BOUND`, simp724's B1): what the checkpoint
    /// history says records below the floor may have as keys.
    fn publish_bound(&self, floor: u32) {
        if let Some(feed) = self.feed.upgrade() {
            self.shm
                .publish_feed_bound(self.shard, feed.oldest_bound(self.shard as usize, floor));
        }
    }
}

impl pigeonhole_wal::MarkMirror for ShmMarks {
    fn floor(&self, epoch: u32) {
        // The bound before its floor: a reader that loads the floor and then the bound gets
        // one at least that floor's.
        self.publish_bound(epoch);
        self.shm.publish_feed_floor(self.shard, epoch);
    }
    fn checkpoint(&self, lsn: Lsn) {
        // A new checkpoint-history entry can raise the bound for the current floor.
        self.publish_bound(self.shm.feed_marks(self.shard).floor);
        self.shm.publish_feed_checkpoint(self.shard, lsn.0);
    }
}

fn sweep_unreferenced_blobs(
    shared: &Shared,
    catalog: &mut Catalog,
    states: &[ShardState],
    shards: usize,
) -> Result<()> {
    if catalog.blob_files.is_empty() {
        return Ok(());
    }
    use pigeonhole_format::superblock::ExtentRef;
    use pigeonhole_format::{BlobFileId, Cursor};

    let mut keep: HashSet<BlobFileId> = HashSet::new();
    let mut unrecorded: HashSet<FamilyId> = HashSet::new();
    for ((_, family), list) in catalog.ssts.iter() {
        for (_, meta) in list.iter() {
            match catalog.blob_refs.get(&meta.id) {
                Some(refs) => keep.extend(refs.iter().map(|(id, _)| *id)),
                None => {
                    unrecorded.insert(*family);
                }
            }
        }
    }
    for state in states {
        for (_, set) in state.mem_sets() {
            for reader in &set.readers {
                let mut it = reader.iter();
                it.seek_to_first()?;
                while it.valid() {
                    if let Some(p) = pigeonhole_compaction::blob_pointer(it.value()) {
                        keep.insert(p.blob_file);
                    }
                    it.next()?;
                }
            }
        }
    }
    // With the feed on, a file with no live bytes is held for the horizon (D310), not swept.
    let held = shared.feed.is_some();
    let dropped: Vec<(BlobFileId, Vec<ExtentRef>)> = catalog
        .blob_files
        .iter()
        .filter(|(id, b)| !keep.contains(id) && !unrecorded.contains(&b.family))
        .filter(|(_, b)| !(held && b.live_bytes == 0))
        .map(|(id, b)| (*id, b.extents.to_vec()))
        .collect();
    if dropped.is_empty() {
        return Ok(());
    }
    crate::shard::trace!(
        "open: dropping blob files nothing points into: {:?}",
        dropped.iter().map(|(id, _)| id.0).collect::<Vec<_>>()
    );
    let edits: Vec<Edit> = dropped
        .iter()
        .map(|(id, _)| Edit::DropBlobFile { blob_file: *id })
        .collect();
    for e in &edits {
        catalog.apply(e, shards)?;
    }
    let version = shared
        .manifest
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .commit(catalog, &edits)?;
    for (_, extents) in dropped {
        for e in extents {
            shared.pager.retire(e, version);
        }
    }
    Ok(())
}

fn flush_recovered(
    shared: &Shared,
    catalog: &mut Catalog,
    states: &mut [ShardState],
    recoveries: &[(StreamId, Recovery)],
    shards: usize,
    mut spill: Spilled,
) -> Result<()> {
    // On any error below, dropping `spill` gives back every SST's extent.
    spill_recovered(shared, catalog, states, &mut spill)?;
    let flushed = std::mem::take(&mut spill.flushed);
    let before = catalog.counters;
    let nothing_recovered = flushed.is_empty() && spill.edits.is_empty() && recoveries.is_empty();
    let edits = &mut spill.edits;
    for ((tablet, family), seqno) in flushed {
        edits.push(Edit::SetFlushed {
            tablet,
            family,
            seqno,
        });
    }
    for (stream, rec) in recoveries {
        let lsn = if (stream.0 as usize) < shards {
            rec.end()
        } else {
            Lsn::default()
        };
        edits.push(Edit::WalCheckpoint {
            stream: *stream,
            lsn,
        });
    }
    catalog.counters.next_sst = shared.sst_ids.load(Ordering::Relaxed);
    catalog.counters.seqno_ceiling = shared.clock.next_seqno();
    // The streams are checkpointed past every replayed record, so their timestamps now live
    // only in SSTs: the floor must carry them, or a crash before the next manifest commit
    // reopens with a lower `H` and nothing to replay, and a clock behind them stamps below
    // existing versions (#653, D11). Replay raised each shard's last stamp (perf287, #899).
    catalog.counters.ts_floor = catalog
        .counters
        .ts_floor
        .max(states.iter().map(ShardState::last_stamp).max().unwrap_or(0));
    if nothing_recovered && catalog.counters == before {
        // A clean reopen (#158, D203): no stream to replay, nothing spilled, and the
        // counters are what the manifest holds. The commit would publish nothing; skipping
        // it saves the open two flushes. The clean flag stays set until the next commit
        // (informational only, D57).
        return Ok(());
    }
    edits.push(catalog.counters_edit());
    for e in edits.iter() {
        catalog.apply(e, shards)?;
    }
    let mut writer = shared
        .manifest
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    writer.commit(catalog, edits)?;
    // Published: nothing to give back.
    edits.clear();
    Ok(())
}

/// Decision D59: a file without a valid superblock that is at most 64 KiB long looks like an
/// interrupted create. It is never removed or changed.
fn interrupted_create(path: &Path, file: &FileRef, e: pigeonhole_format::Error) -> Result<Error> {
    let len = file.len()?;
    Ok(if len <= INTERRUPTED_CREATE_MAX {
        Error::Corruption(format!(
            "{} has no valid superblock and is only {len} bytes long: it appears to be an \
             interrupted create and holds no data; delete it and open again (decision D59)",
            path.display()
        ))
    } else {
        Error::Corruption(format!("{} has no valid superblock ({e})", path.display()))
    })
}

fn replay_error(e: Error) -> Error {
    match e {
        Error::Busy => Error::InvalidArgument(
            "a WAL record is larger than a shard's memtable arena; reopen with a larger \
             memtable_budget"
                .to_owned(),
        ),
        e => e,
    }
}

/// The families of `table` to read: in creation order, or as listed (duplicates and unknown
/// ids dropped), decision D39.
/// Inline for up to four families, so a row read allocates nothing for them (#287).
pub(crate) fn families_in_order(
    view: &View,
    table: TableId,
    listed: &[FamilyId],
) -> Result<SmallVec<[FamilyId; 4]>> {
    let info = view
        .catalog
        .table(table)
        .ok_or_else(|| Error::TableNotFound(format!("table {}", table.0)))?;
    if listed.is_empty() {
        return Ok(info.families.iter().map(|f| f.id).collect());
    }
    let mut out = SmallVec::with_capacity(listed.len());
    for &f in listed {
        if !out.contains(&f) && info.families.iter().any(|x| x.id == f) {
            out.push(f);
        }
    }
    Ok(out)
}

/// A maintenance operation in flight ([`Engine::submit_flush`], [`Engine::submit_compact`]):
/// the replies of every shard. `flush` and `compact` block on it; an async caller polls it
/// as a `Future`, woken by the shards' replies. It resolves only once every shard replied
/// (to every round of a full compaction), with the last failure if any. Dropping it does
/// not stop the operation.
#[derive(Debug)]
#[must_use = "dropping a pending flush or compaction does not stop it, but its result is lost"]
pub struct PendingMaintenance {
    waiters: Vec<Waiter<Result<()>>>,
    rounds: Option<CompactRounds>,
    /// A failed reply of the current round, reported once every shard has replied (the
    /// future; the blocking `wait` keeps its own).
    pub(crate) failed: Option<Error>,
    /// The process that submitted it: polled or waited on in a forked child, it fails
    /// `Unsupported` at once (#901, perf287's M2).
    owner: u32,
}

impl PendingMaintenance {
    /// Blocks until every shard replied (to every round of a full compaction).
    pub(crate) fn wait(mut self) -> Result<()> {
        if self.owner != pigeonhole_io::sys::process_id() {
            return Err(forked());
        }
        loop {
            let mut result = Ok(());
            for w in std::mem::take(&mut self.waiters) {
                match w.wait().unwrap_or(Err(Error::Closed)) {
                    Ok(()) => {}
                    Err(e) => result = Err(e),
                }
            }
            result?;
            match self.rounds.as_mut().and_then(CompactRounds::again) {
                Some(round) => self.waiters = round?,
                None => return Ok(()),
            }
        }
    }
}

impl std::future::Future for PendingMaintenance {
    type Output = Result<()>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let _poll = pigeonhole_io::async_poll_scope();
        if self.owner != pigeonhole_io::sys::process_id() {
            return std::task::Poll::Ready(Err(forked()));
        }
        loop {
            match self.poll_round(cx) {
                std::task::Poll::Ready(Ok(())) => {}
                other => return other,
            }
            let this = &mut *self;
            match this.rounds.as_mut().map(CompactRounds::again) {
                Some(Some(round)) => this.waiters = round?,
                _ => return std::task::Poll::Ready(Ok(())),
            }
        }
    }
}

impl PendingMaintenance {
    /// Polls the current round's replies. Like the blocking `wait` (#148, review 1-2 F10),
    /// it resolves only once every shard has replied, with the last failure if any, so the
    /// caller never sees a result while other shards still work.
    fn poll_round(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<Result<()>> {
        let mut i = 0;
        while i < self.waiters.len() {
            match std::pin::Pin::new(&mut self.waiters[i]).poll(cx) {
                std::task::Poll::Ready(Some(Ok(()))) => {
                    self.waiters.swap_remove(i);
                }
                std::task::Poll::Ready(Some(Err(e))) => {
                    self.waiters.swap_remove(i);
                    self.failed = Some(e);
                }
                std::task::Poll::Ready(None) => {
                    self.waiters.swap_remove(i);
                    self.failed = Some(Error::Closed);
                }
                std::task::Poll::Pending => i += 1,
            }
        }
        if !self.waiters.is_empty() {
            return std::task::Poll::Pending;
        }
        match self.failed.take() {
            Some(e) => std::task::Poll::Ready(Err(e)),
            None => std::task::Poll::Ready(Ok(())),
        }
    }
}

impl Inner {
    /// The tablet of `table` holding `row` and its owner.
    fn tablet_at(&self, table: TableId, row: &[u8]) -> Result<(TabletId, ShardId)> {
        self.check_open()?;
        self.shared
            .view
            .load()
            .tablets()
            .route(table, row)
            .ok_or_else(|| Error::TableNotFound(format!("table {}", table.0)))
    }

    /// Sends a tablet change to `shard`, the tablets' owner.
    fn tablet_op(
        &self,
        shard: ShardId,
        op: crate::shard::TabletOpKind,
    ) -> Result<PendingMaintenance> {
        // A reader, or a writer opened read-only (ICR 0059): nothing may write.
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        self.check_open()?;
        let (tx, rx) = completion();
        self.shared.submitter(shard).submit(ShardMsg::TabletOp {
            op,
            reply: Some(tx),
        })?;
        Ok(PendingMaintenance {
            waiters: vec![rx],
            rounds: None,
            failed: None,
            owner: pigeonhole_io::sys::process_id(),
        })
    }

    pub(crate) fn admit(&self, batch: &WriteBatch) -> crate::Admit {
        self.admit_routed(None, batch)
    }

    /// The async fast path (D210, D236): a charge on its shard's count when it fits and no
    /// one waits there, else the admission to wait on.
    #[inline]
    pub(crate) fn fast_admit(
        &self,
        row: Option<(TableId, &[u8])>,
        batch: &WriteBatch,
    ) -> FastAdmit {
        let Some(a) = &self.admission else {
            return FastAdmit::Charged(crate::admission::Charge::none());
        };
        let shard = self.admission_shard(a, row, batch);
        let bytes = crate::admission::batch_bytes(batch);
        match a.try_fast(shard, bytes) {
            Some(charge) => FastAdmit::Charged(charge),
            None => FastAdmit::Wait(crate::Admit::new(Some(a), shard, bytes)),
        }
    }

    /// Admits `batch` on the shard of `row` when given, else of the batch's first row.
    pub(crate) fn admit_routed(
        &self,
        row: Option<(TableId, &[u8])>,
        batch: &WriteBatch,
    ) -> crate::Admit {
        let shard = self
            .admission
            .as_ref()
            .map_or(0, |a| self.admission_shard(a, row, batch));
        crate::Admit::new(
            self.admission.as_ref(),
            shard,
            crate::admission::batch_bytes(batch),
        )
    }

    /// The shard an async commit of `batch` is charged to: that of `row` when given, else
    /// of the batch's first row (a cross-shard batch's coordinator). With one shard, no
    /// routing.
    /// The handle on the shared state for commits to `shard` (D236).
    pub(crate) fn shard_ref(&self, shard: ShardId) -> Arc<ShardRef> {
        // Routing only names shards that exist; a reader commits nothing.
        Arc::clone(&self.shard_refs[usize::from(shard.0)])
    }

    fn admission_shard(
        &self,
        a: &crate::admission::Admission,
        row: Option<(TableId, &[u8])>,
        batch: &WriteBatch,
    ) -> usize {
        if !a.sharded() {
            return 0;
        }
        let view = self.shared.view.load();
        let route = |t: TableId, r: &[u8]| view.tablets().route(t, r);
        let routed = match row {
            Some((t, r)) => route(t, r),
            None => match batch.builder.batch().iter().next().and_then(|m| m.ok()) {
                Some(m) => route(m.table, m.row),
                None => match batch.row_deletes.first() {
                    Some(d) => route(d.table, &d.row),
                    // D336: a batch of changes pushed as logged alone (simp724 on #2235).
                    None => batch.logged_beside.as_ref().and_then(|b| {
                        let m = b.batch().iter().next()?.ok()?;
                        route(m.table, m.row)
                    }),
                },
            },
        };
        routed.map_or(0, |(_, s)| usize::from(s.0))
    }

    /// Enters application-thread maintenance: refused once the engine is closing, and the
    /// final close waits until the guard is dropped (7 F7-4).
    fn enter_maintenance(&self) -> Result<MaintenanceGuard<'_>> {
        MaintenanceGuard::enter(&self.shared, || self.check_open())
    }

    /// `check_open` for a new commit: also refused once a shard died (a panic, a dropped
    /// application-owned shard, a failed WAL sync or a failed cross-shard apply). Its writes
    /// could never become durable or visible here (the durable watermark is stuck, or the
    /// dead shard's watermark is), so it fails fast with `Closed`: nothing was written, so
    /// not committed (D227, ICR 0038).
    fn check_writable(&self) -> Result<()> {
        self.check_open()?;
        if self.shared.shard_died.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        Ok(())
    }

    /// In a forked child of the process that opened the engine (#901): the rule there is
    /// that a handle may only be dropped or closed; every other entry point fails
    /// `Unsupported` ([`Inner::check_process`]) or is inert (an accessor returns its empty or
    /// default value without taking any lock, which a parent thread may have held at the
    /// fork). ICR 0067.
    #[inline]
    pub(crate) fn forked(&self) -> bool {
        pigeonhole_io::sys::process_id() != self.opened_in
    }

    /// `Unsupported` in a process other than the one that opened the engine (a forked
    /// child, #901): before anything touches a shard, a queue, a ring or the shared arenas.
    /// One compare with the cached process id.
    #[inline]
    pub(crate) fn check_process(&self) -> Result<()> {
        if pigeonhole_io::sys::process_id() != self.opened_in {
            return Err(if self.reader.is_some() {
                Error::Unsupported(FORKED_READER)
            } else {
                forked()
            });
        }
        Ok(())
    }

    pub(crate) fn check_open(&self) -> Result<()> {
        self.check_process()?;
        if self.closing.load(Ordering::Acquire) || self.shared.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        if self.shared.pager_poisoned.load(Ordering::Acquire) {
            return Err(ManifestWriter::poisoned_error());
        }
        Ok(())
    }

    /// The current catalog (the one the current view carries).
    fn catalog(&self) -> Arc<Catalog> {
        if let Some(r) = &self.reader {
            // Table metadata only (no view is built from it): the newest version the
            // region names is good enough, and the cached catalog when the root moved on.
            let version = r
                .shm
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .shm
                .manifest_version();
            let _ = self.reader_catalog(version);
            return Arc::clone(&r.catalog.lock().unwrap_or_else(PoisonError::into_inner).1);
        }
        Arc::clone(&self.shared.view.load().catalog)
    }

    /// Runs a catalog change: `f` edits a copy of the catalog (under the manifest writer's
    /// exclusion) and returns the edits, which are committed to the manifest and published
    /// in a new view.
    fn catalog_change(
        &self,
        f: impl FnOnce(&mut Catalog) -> Result<Vec<Edit>> + Send + 'static,
    ) -> Result<Arc<View>> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let _guard = self.enter_maintenance()?;
        let version = manifest::commit_from_thread(&self.shared, ReqKind::Catalog(Box::new(f)))?;
        let view = self.shared.view.load_full();
        debug_assert!(view.manifest_version >= version);
        Ok(view)
    }

    fn create_table(
        &self,
        name: &str,
        families: &[(String, FamilyOptions)],
    ) -> Result<Arc<TableInfo>> {
        if name.is_empty() {
            return Err(Error::InvalidArgument("empty table name".to_owned()));
        }
        if is_reserved_name(name) {
            return Err(Error::InvalidArgument(format!(
                "table names starting with {} are reserved",
                pigeonhole_format::manifest::RESERVED_PREFIX
            )));
        }
        let mut seen = HashSet::new();
        for (fname, options) in families {
            if fname.is_empty() {
                return Err(Error::InvalidArgument("empty family name".to_owned()));
            }
            if !seen.insert(fname.as_str()) {
                return Err(Error::FamilyExists(fname.clone()));
            }
            check_merge_operator(options, &self.options.merge_operators)?;
        }
        let name_owned = name.to_owned();
        let families = families.to_vec();
        let view = self.catalog_change(move |catalog| {
            // Again under the manifest's exclusion (simp724's note (a) on #1562): a create
            // racing a replica's first apply.
            if catalog
                .table(pigeonhole_format::manifest::REPLICA_TABLE)
                .is_some()
            {
                return Err(replica_refusal());
            }
            if catalog.table_by_name(&name_owned).is_some() {
                return Err(Error::TableExists(name_owned.clone()));
            }
            let table = catalog.alloc_table();
            let mut edits = vec![Edit::CreateTable {
                table,
                name: name_owned.clone(),
            }];
            for (fname, options) in &families {
                let family = catalog.alloc_family();
                edits.push(Edit::PutFamily {
                    table,
                    family,
                    name: fname.clone(),
                    options: options.clone(),
                });
            }
            let tablet = catalog.alloc_tablet();
            edits.push(Edit::PutTablet {
                tablet,
                table,
                start: Vec::new(),
                end: None,
            });
            Ok(edits)
        })?;
        view.catalog
            .table_by_name(name)
            .cloned()
            .ok_or_else(|| Error::TableNotFound(name.to_owned()))
    }

    /// Creates a replica's reserved state table if it isn't there (D315 PR 3): its one family
    /// keeps one version, and its one tablet is reserved too. `flag_features` sets
    /// `ro_compat` bit 0 before the commit that creates it.
    fn ensure_replica_table(&self, own_tables: bool) -> Result<()> {
        use pigeonhole_format::manifest::{
            REPLICA_FAMILY, REPLICA_FAMILY_NAME, REPLICA_TABLE, REPLICA_TABLE_NAME, REPLICA_TABLET,
        };
        if self.catalog().table(REPLICA_TABLE).is_some() {
            return Ok(());
        }
        // Before the table exists, so no local write gets in after it.
        self.replica.store(true, Ordering::Relaxed);
        let mut options = FamilyOptions::default();
        options.max_versions = 1;
        let created = self.catalog_change(move |catalog| {
            if catalog.table(REPLICA_TABLE).is_some() {
                return Ok(Vec::new());
            }
            // A table of the database's own made since the first apply's check (a local
            // create racing it): no replica here (simp724's note (a) on #1562). A bootstrap
            // copy (`own_tables`) holds the primary's tables.
            if !own_tables && catalog.tables().any(|t| !is_reserved_table(t.id)) {
                return Err(Error::InvalidArgument(
                    "a replica's first apply needs a database with no tables of its own".to_owned(),
                ));
            }
            Ok(vec![
                Edit::CreateTable {
                    table: REPLICA_TABLE,
                    name: REPLICA_TABLE_NAME.to_owned(),
                },
                Edit::PutFamily {
                    table: REPLICA_TABLE,
                    family: REPLICA_FAMILY,
                    name: REPLICA_FAMILY_NAME.to_owned(),
                    options: options.clone(),
                },
                Edit::PutTablet {
                    tablet: REPLICA_TABLET,
                    table: REPLICA_TABLE,
                    start: Vec::new(),
                    end: None,
                },
            ])
        });
        if created.is_err() && self.catalog().table(REPLICA_TABLE).is_none() {
            // Refused or failed: not a replica after all.
            self.replica.store(false, Ordering::Relaxed);
        }
        created.map(drop)
    }

    /// `ReadOnly` once promoted (simp724's P1 on #1436).
    /// `Busy` while a promote converts the replica's inert prepares (D338): a decide, which
    /// its caller (the resolver) retries once the promote has finished.
    fn refuse_promoting(&self) -> Result<()> {
        if self.promoting.load(Ordering::Acquire) {
            return Err(Error::Busy);
        }
        Ok(())
    }

    /// An apply while a promote converts the replica's inert prepares (D338): refused for
    /// good, naming what finishes it (perf2's should-consider on #2337).
    fn refuse_promoting_apply(&self) -> Result<()> {
        if self.promoting.load(Ordering::Acquire) {
            return Err(Error::InvalidArgument(
                "a promote is converting this replica's prepares: no apply now; call promote to \
                 finish it"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    /// The gate an apply holds from its `promoting` check through its commit (D338).
    fn apply_gate(&self) -> std::sync::RwLockReadGuard<'_, ()> {
        self.promote_gate
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn refuse_promoted(&self) -> Result<()> {
        if self.promoted.load(Ordering::Relaxed) {
            return Err(Error::InvalidArgument(
                "promoted: this database is no longer a replica".to_owned(),
            ));
        }
        Ok(())
    }

    fn promote(&self) -> Result<()> {
        use pigeonhole_format::manifest::REPLICA_TABLE;
        let tablets = self.catalog().tablet_ids_of(REPLICA_TABLE);
        let promoted = Arc::clone(&self.promoted);
        self.catalog_change(move |catalog| {
            if catalog.table(REPLICA_TABLE).is_none() {
                return Err(Error::InvalidArgument(
                    "not a replica: nothing to promote".to_owned(),
                ));
            }
            // Under the manifest exclusion, with the drop: an apply after this is refused,
            // and one committed before it is the drop's to remove.
            promoted.store(true, Ordering::Relaxed);
            Ok(vec![Edit::DropTable {
                table: REPLICA_TABLE,
            }])
        })?;
        self.shared.broadcast(|| ShardMsg::DropTablets {
            tablets: tablets.clone(),
        });
        // A commit after the durable drop: its `flag_features` clears the stale bit.
        self.catalog_change(|catalog| Ok(vec![catalog.counters_edit()]))?;
        self.replica.store(false, Ordering::Relaxed);
        Ok(())
    }

    /// `ReadOnly` on a replica (simp724's R6).
    fn refuse_on_replica(&self) -> Result<()> {
        if self.replica.load(Ordering::Relaxed) {
            return Err(replica_refusal());
        }
        Ok(())
    }

    fn apply_catalog(&self, edits: &[Edit]) -> Result<()> {
        self.refuse_promoted()?;
        let bad =
            |what: String| Error::InvalidArgument(format!("a replicated catalog change: {what}"));
        // A drop: as `drop_table` does it (its blob files, the shards' tablets).
        if let [Edit::DropTable { table }] = edits {
            if is_reserved_table(*table) {
                return Err(bad(format!("table id {} is reserved", table.0)));
            }
            // Already dropped: a replica's retry after a crash between the change and its
            // token (D315 PR 3).
            if self.catalog().table(*table).is_none() {
                return Ok(());
            }
            return self.drop_table(*table);
        }
        if edits.is_empty()
            || edits
                .iter()
                .any(|e| !matches!(e, Edit::CreateTable { .. } | Edit::PutFamily { .. }))
        {
            return Err(bad(format!(
                "only one create (with its families), one family added, or one drop: {edits:?}"
            )));
        }
        for e in edits {
            if let Edit::PutFamily { options, .. } = e {
                check_merge_operator(options, &self.options.merge_operators)?;
            }
        }
        // Already applied as it stands: a replica's retry after a crash between the change
        // and its token (D315 PR 3).
        let catalog = self.catalog();
        let applied = edits.iter().all(|e| match e {
            Edit::CreateTable { table, name } => {
                catalog.table(*table).is_some_and(|t| t.name == *name)
            }
            Edit::PutFamily {
                table,
                family,
                name,
                ..
            } => catalog
                .table(*table)
                .and_then(|t| t.family(name))
                .is_some_and(|f| f.id == *family),
            _ => false,
        });
        drop(catalog);
        if applied {
            return Ok(());
        }
        let edits = edits.to_vec();
        self.catalog_change(move |catalog| {
            let mut out = Vec::with_capacity(edits.len() + 1);
            let mut created: Vec<TableId> = Vec::new();
            let mut families: HashSet<FamilyId> = HashSet::new();
            for e in &edits {
                match e {
                    Edit::CreateTable { table, name } => {
                        if is_reserved_table(*table) || is_reserved_name(name) {
                            return Err(bad(format!("table {name} (id {}) is reserved", table.0)));
                        }
                        if catalog.table(*table).is_some() || created.contains(table) {
                            return Err(bad(format!("table id {} is in use", table.0)));
                        }
                        if catalog.table_by_name(name).is_some() {
                            return Err(Error::TableExists(name.clone()));
                        }
                        created.push(*table);
                        catalog.counters.next_table = catalog.counters.next_table.max(table.0 + 1);
                        out.push(e.clone());
                    }
                    Edit::PutFamily {
                        table,
                        family,
                        name,
                        ..
                    } => {
                        if is_reserved_family(*family) {
                            return Err(bad(format!("family id {} is reserved", family.0)));
                        }
                        if catalog.table(*table).is_none() && !created.contains(table) {
                            return Err(Error::TableNotFound(format!("table {}", table.0)));
                        }
                        if catalog.family(*family).is_some() || !families.insert(*family) {
                            return Err(bad(format!("family id {} is in use", family.0)));
                        }
                        if catalog
                            .table(*table)
                            .is_some_and(|t| t.family(name).is_some())
                        {
                            return Err(Error::FamilyExists(name.clone()));
                        }
                        catalog.counters.next_family =
                            catalog.counters.next_family.max(family.0 + 1);
                        out.push(e.clone());
                    }
                    _ => unreachable!("checked above"),
                }
            }
            // Each created table's own tablet, as `create_table` makes one: tablets are this
            // database's, never replicated.
            for table in created {
                let tablet = catalog.alloc_tablet();
                out.push(Edit::PutTablet {
                    tablet,
                    table,
                    start: Vec::new(),
                    end: None,
                });
            }
            debug_assert!(
                !is_reserved_table(TableId(catalog.counters.next_table))
                    && !is_reserved_family(FamilyId(catalog.counters.next_family)),
                "a counter reached a reserved id"
            );
            Ok(out)
        })?;
        Ok(())
    }

    fn add_family(
        &self,
        table: TableId,
        name: &str,
        options: FamilyOptions,
    ) -> Result<Arc<TableInfo>> {
        if name.is_empty() {
            return Err(Error::InvalidArgument("empty family name".to_owned()));
        }
        check_merge_operator(&options, &self.options.merge_operators)?;
        let name_owned = name.to_owned();
        let view = self.catalog_change(move |catalog| {
            // As `create_table`: again under the manifest's exclusion.
            if catalog
                .table(pigeonhole_format::manifest::REPLICA_TABLE)
                .is_some()
            {
                return Err(replica_refusal());
            }
            let info = catalog
                .table(table)
                .ok_or_else(|| Error::TableNotFound(format!("table {}", table.0)))?;
            if info.family(&name_owned).is_some() {
                return Err(Error::FamilyExists(name_owned.clone()));
            }
            let family = catalog.alloc_family();
            Ok(vec![Edit::PutFamily {
                table,
                family,
                name: name_owned.clone(),
                options,
            }])
        })?;
        view.catalog
            .table(table)
            .cloned()
            .ok_or_else(|| Error::TableNotFound(format!("table {}", table.0)))
    }

    /// Drops `[start, end)` of `table` (D331, ICR 0141; FORMAT §10.3's Range Drop): every
    /// entry of the range goes, with no delete markers, so a later write of the range at an
    /// older timestamp is visible. The caller keeps the range unserved until this returns
    /// and runs it again after a crash until it does: each step does nothing once done.
    ///
    /// 1. Splits the table's tablets at `start` and `end`, through the shards' tablet
    ///    changes (which freeze and flush the tablets they split, so nothing outside the
    ///    range is lost).
    /// 2. Writes a Range Drop on every stream at one seqno, held from readers until every
    ///    stream has it, then released with nothing applied.
    /// 3. One manifest commit drops the tablets inside the range and puts one fresh tablet
    ///    over it, flushed through that seqno in every family: replay never brings an
    ///    earlier write of the range back, and a later one routes to the fresh tablet. The
    ///    shards then retire the dropped tablets' memtables. A live snapshot keeps its view,
    ///    and with it the dropped tablets' SSTs and memtables.
    /// 4. Raises every row-cache slot to the seqno, so no cached row of the range is served.
    ///
    /// `Busy` (retry) while an externally prepared transaction is in doubt (D329: one may
    /// hold rows of the range), or when the balancer changed the range's tablets between
    /// the split and the drop three times running; `Unsupported` with tablet changes off.
    fn drop_range(&self, table: TableId, start: &[u8], end: Option<&[u8]>) -> Result<()> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        self.check_open()?;
        let mut range = Vec::new();
        pigeonhole_format::wal::DroppedRange::encode(&mut range, table, start, end)
            .map_err(|e| Error::InvalidArgument(e.to_string()))?;
        if !self.shared.balance.enabled {
            return Err(Error::Unsupported("a range drop needs tablet changes"));
        }
        if self.shared.view.load().catalog.table(table).is_none() {
            return Err(Error::TableNotFound(format!("table {}", table.0)));
        }
        // D329 (simp724): a share in doubt may hold rows of the range, and its commit would
        // write them back. Tablet-granular checks exist only on the shards; the coarse
        // refusal is retryable and rare.
        // A read hold (D329 2b) on rows of the range would lose its continuity: wait for it
        // as for a share in doubt (simp724's S1 on #2089).
        if !self.in_doubt().is_empty() || self.shared.external.holds() > 0 {
            return Err(Error::Busy);
        }
        self.flag_silent()?;
        for _ in 0..3 {
            self.split_at(table, start)?;
            if let Some(end) = end {
                self.split_at(table, end)?;
            }
            let seqno = self.log_range_drop(&range)?;
            match self.drop_inside(table, start, end, seqno) {
                Err(Error::Busy) => continue,
                r => r?,
            }
            if let Some(epochs) = &self.shared.row_epochs {
                epochs.raise_all(seqno);
            }
            return Ok(());
        }
        // The range's tablets kept changing under the drop: the caller drops it again.
        Err(Error::Busy)
    }

    /// Splits `table`'s tablet holding `key` at `key`, unless `key` already starts one.
    fn split_at(&self, table: TableId, key: &[u8]) -> Result<()> {
        if key.is_empty() {
            return Ok(());
        }
        let view = self.shared.view.load_full();
        let Some(t) = view
            .tablets()
            .tablets_of(table)
            .iter()
            .find(|t| t.start.as_slice() <= key && t.end.as_deref().is_none_or(|e| key < e))
        else {
            return Err(Error::TableNotFound(format!("table {}", table.0)));
        };
        if t.start == key {
            return Ok(());
        }
        let op = crate::shard::TabletOpKind::Split {
            tablet: t.id,
            keys: vec![key.to_vec()],
            owners: vec![t.shard, t.shard],
        };
        self.tablet_op(t.shard, op)?.wait()
    }

    /// Writes a Range Drop of `range` (encoded) on every stream at one seqno, held from
    /// readers until every stream has it written, then released.
    fn log_range_drop(&self, range: &[u8]) -> Result<Seqno> {
        let now = self.shared.clock_vfs.now_micros();
        let (seqno, _) = self.shared.clock.reserve_decision(now, &self.shared.shm);
        let mut waits = Vec::new();
        let mut sent = Ok(());
        for i in 0..self.shared.shards {
            let (tx, rx) = completion();
            match self
                .shared
                .submitter(ShardId(i as u16))
                .submit(ShardMsg::RangeDrop {
                    seqno,
                    range: range.to_vec(),
                    reply: tx,
                }) {
                Ok(()) => waits.push(rx),
                Err(e) => {
                    sent = Err(Error::from(e));
                    break;
                }
            }
        }
        let written = sent.and_then(|()| {
            waits
                .into_iter()
                .try_for_each(|rx| rx.wait().unwrap_or(Err(Error::Closed)))
        });
        self.shared.clock.release(seqno, &self.shared.shm);
        self.shared.wake_visible();
        written.map(|()| seqno)
    }

    /// Drops the tablets inside `[start, end)` and puts one fresh tablet over the range,
    /// flushed through `seqno` in every family. `Busy` if a tablet of the table straddles
    /// a bound (the balancer merged or split since `split_at`).
    fn drop_inside(
        &self,
        table: TableId,
        start: &[u8],
        end: Option<&[u8]>,
        seqno: Seqno,
    ) -> Result<()> {
        let (lo, hi) = (start.to_vec(), end.map(<[u8]>::to_vec));
        let inside = Arc::new(Mutex::new(Vec::new()));
        let out = Arc::clone(&inside);
        self.catalog_change(move |catalog| {
            let overlaps = |s: &[u8], e: Option<&[u8]>| {
                hi.as_deref().is_none_or(|h| s < h) && e.is_none_or(|e| lo.as_slice() < e)
            };
            let mut dropped = Vec::new();
            for t in catalog.tablets().into_iter().filter(|t| t.table == table) {
                if !overlaps(&t.start, t.end.as_deref()) {
                    continue;
                }
                let within = t.start.as_slice() >= lo.as_slice()
                    && match (&hi, &t.end) {
                        (None, _) => true,
                        (Some(h), Some(e)) => e <= h,
                        (Some(_), None) => false,
                    };
                if !within {
                    // A tablet straddles a bound: the balancer changed them since the split.
                    return Err(Error::Busy);
                }
                dropped.push(t.id);
            }
            let fresh = catalog.alloc_tablet();
            let mut edits: Vec<Edit> = dropped
                .iter()
                .map(|&tablet| Edit::DropTablet { tablet })
                .collect();
            edits.push(Edit::PutTablet {
                tablet: fresh,
                table,
                start: lo.clone(),
                end: hi.clone(),
            });
            edits.extend(
                catalog
                    .family_ids_of(table)
                    .into_iter()
                    .map(|family| Edit::SetFlushed {
                        tablet: fresh,
                        family,
                        seqno,
                    }),
            );
            // A flush already holding one of their memtables skips its edits at its commit
            // (the range's rows are dropped), rather than be refused as for a split's.
            catalog.note_range_dropped(&dropped);
            *out.lock().unwrap_or_else(PoisonError::into_inner) = dropped;
            Ok(edits)
        })?;
        let tablets = std::mem::take(&mut *inside.lock().unwrap_or_else(PoisonError::into_inner));
        self.shared.broadcast(|| ShardMsg::DropTablets {
            tablets: tablets.clone(),
        });
        Ok(())
    }

    fn drop_table(&self, table: TableId) -> Result<()> {
        let dropped = self.catalog().tablet_ids_of(table);
        self.catalog_change(move |catalog| {
            let Some(info) = catalog.table(table) else {
                return Err(Error::TableNotFound(format!("table {}", table.0)));
            };
            // The table's blob files go with it (their extents are retired at this version).
            let families: Vec<FamilyId> = info.families.iter().map(|f| f.id).collect();
            let mut edits = vec![Edit::DropTable { table }];
            edits.extend(
                catalog
                    .blob_files
                    .iter()
                    .filter(|(_, b)| families.contains(&b.family))
                    .map(|(id, _)| Edit::DropBlobFile { blob_file: *id }),
            );
            Ok(edits)
        })?;
        self.shared.broadcast(|| ShardMsg::DropTablets {
            tablets: dropped.clone(),
        });
        Ok(())
    }

    /// The longest stored value a batch carries inline (D16; longer puts are separated).
    pub(crate) fn inline_limit(&self) -> usize {
        self.max_value.load(Ordering::Relaxed) + 1
    }

    /// Separates the puts of `builder` above the inline limit into blob files (#230). Waits
    /// for a manifest commit when there is one; the waiting thread drives that commit
    /// itself (`manifest::commit_from_thread`, as `shrink` does), so it may drive a shard.
    /// Tags routed batch `builder` with `xid`, a spanning commit's (D329 2b), as its last
    /// step, behind `incompat` bit 2. Rebuilds after it (large values, the split into
    /// shares, a retry) carry it; the counter pass in `route` runs before it, on a batch with
    /// no trailer yet. Nothing for an untagged batch.
    #[inline]
    fn tag_routed(&self, xid: Option<&[u8]>, builder: &mut BatchBuilder) -> Result<()> {
        if let Some(xid) = xid {
            self.flag_external()?;
            builder.tag_xid(xid)?;
        }
        Ok(())
    }

    fn separate_large(
        &self,
        builder: BatchBuilder,
    ) -> Result<(BatchBuilder, Option<crate::large::LargeValues>)> {
        crate::large::separate(&self.shared, builder, self.inline_limit())
    }

    /// Validates and routes a batch: per-shard parts in first-appearance order.
    fn route(&self, mut batch: WriteBatch, view: &View) -> Result<(BatchBuilder, Shards)> {
        if batch.logged() {
            if batch.logged_beside.is_some() {
                return Err(Error::InvalidArgument(
                    "a logged batch takes its changes with push_logged alone".to_owned(),
                ));
            }
            if batch.builder.is_silent() {
                self.flag_silent()?;
            }
            return route_logged(batch, view);
        }
        // A replica refuses its own writes before a silent one's bit is set.
        if self.replica.load(Ordering::Relaxed) {
            return Err(replica_refusal());
        }
        if batch.builder.is_silent() {
            self.flag_silent()?;
        }
        let catalog = &view.catalog;
        for rd in std::mem::take(&mut batch.row_deletes) {
            let info = catalog
                .table(rd.table)
                .ok_or_else(|| Error::TableNotFound(format!("table {}", rd.table.0)))?;
            for f in &info.families {
                batch
                    .builder
                    .push(rd.table, f.id, Kind::FamilyDelete, &rd.row, &[], rd.ts, &[])?;
            }
        }
        let mut shards = Shards::new();
        // Whether a counter-family put or operand takes the fixed timestamp (D179), and how
        // many counter puts and operands there are (two may combine, #295).
        let mut fixed_ts = false;
        let mut counter_writes = 0usize;
        // Whether a write must be rewritten before the WAL: an HLL or bloom input (an element,
        // written as its one-element state; D294, D298), or an `f64` put into a state kind
        // (the state of that one input, D298), whatever its timestamp.
        let mut converts = false;
        // The shard of the last row routed: a batch's writes to one row route once.
        let mut last: Option<(TableId, &[u8], ShardId)> = None;
        for m in batch.batch().iter() {
            let m = m?;
            let Some(meta) = catalog.family(m.family) else {
                return Err(Error::FamilyNotFound(format!("family {}", m.family.0)));
            };
            if meta.table != m.table {
                return Err(Error::FamilyNotFound(format!(
                    "family {} is not in table {}",
                    m.family.0, m.table.0
                )));
            }
            if meta.options.kind.is_aggregate() {
                fixed_ts |= check_counter_write(&m, meta, catalog)?;
                counter_writes += usize::from(matches!(m.kind, Kind::Put | Kind::Merge));
                converts |= counter_write_converts(meta.options.kind, &m);
            } else if m.kind == Kind::Put
                && (meta.options.kind == FamilyKind::Vector
                    || m.value.first() == Some(&(ValueTag::Vector as u8)))
            {
                check_vector_put(&m, meta, catalog)?;
            } else if m.kind == Kind::Merge && m.ts.is_some() {
                return Err(Error::InvalidArgument(format!(
                    "{} is not a counter family: only a counter family takes increments at a \
                     chosen timestamp",
                    family_name(catalog, m.table, m.family)
                )));
            }
            if m.kind == Kind::Merge {
                match meta.merge {
                    MergeKind::None => {
                        return Err(Error::InvalidArgument(format!(
                            "{} has no merge operator: increments need a counter family",
                            family_name(catalog, m.table, m.family)
                        )));
                    }
                    MergeKind::Unknown => {
                        return Err(Error::UnknownMergeOperator(
                            meta.options.merge_operator.clone(),
                        ));
                    }
                    MergeKind::Builtin | MergeKind::Registered => {}
                }
            }
            let shard = match last {
                Some((table, row, shard)) if table == m.table && compare(row, m.row).is_eq() => {
                    shard
                }
                _ => {
                    let Some((_, shard)) = view.tablets().route(m.table, m.row) else {
                        return Err(Error::TableNotFound(format!("table {}", m.table.0)));
                    };
                    last = Some((m.table, m.row, shard));
                    shard
                }
            };
            if !shards.contains(&shard) {
                shards.push(shard);
            }
        }
        // A commit with nothing logged beside it returns as before D336, on either branch
        // (perf2 on #2235: +29 instructions on commit-incr, +15 on commit-one).
        let out = if fixed_ts || counter_writes > 1 || converts {
            let combines = counter_writes > 1 || converts;
            let out = prepare_counter_writes(&batch.builder, catalog, combines)?;
            if batch.logged_beside.is_none() {
                return Ok((out, shards));
            }
            out
        } else if batch.logged_beside.is_none() {
            return Ok((batch.builder, shards));
        } else {
            batch.builder
        };
        match batch.logged_beside {
            // D336: changes as their primary logged them, after the ordinary part's rewrite,
            // so none of it touches them.
            Some(logged) => with_logged(out, &logged, view, shards),
            None => Ok((out, shards)),
        }
    }

    pub(crate) fn submit(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
        validate: Option<Arc<Validate>>,
        predicate: Option<(TableId, Vec<u8>, Predicate)>,
    ) -> Result<Submission> {
        self.submit_with(batch, durability, validate, predicate, None)
    }

    /// [`submit`](Self::submit) for a transaction that may be a spanning commit's share
    /// (D329 2b, `xid`). Inlined, so `submit`'s constant `None` folds away (perf2 on #2076).
    #[inline(always)]
    pub(crate) fn submit_with(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
        validate: Option<Arc<Validate>>,
        predicate: Option<(TableId, Vec<u8>, Predicate)>,
        xid: Option<&[u8]>,
    ) -> Result<Submission> {
        let routed =
            self.route_and_send(batch, durability, validate, predicate, xid, NoAdmission)?;
        self.submission(routed)
    }

    /// Submits `batch` (validated by `validate`) for preparing as transaction `xid` of an
    /// external coordinator (D329, ICR 0140), without waiting: every share is logged as an
    /// external PREPARE and holds its rows, and the commit's decision waits for
    /// [`Engine::decide`], across a close and a reopen. It always takes the cross-shard path,
    /// even for one shard. Off the commit paths: nothing on them changes. Also the
    /// reservation's token, for the blocking form's prompt release.
    pub(crate) fn submit_prepare_external(
        &self,
        batch: WriteBatch,
        durability: Durability,
        validate: Option<Arc<Validate>>,
        xid: &[u8],
    ) -> Result<(Submission, u64)> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        self.check_writable()?;
        if xid.is_empty() || xid.len() > pigeonhole_format::key::MAX_KEY_PART {
            return Err(Error::InvalidArgument(
                "an external xid is 1 byte to 64 KiB".to_owned(),
            ));
        }
        // A share in doubt is logged, but a `None` decision writes no record: its abort or
        // commit would be lost to any crash, and the share come back in doubt after the
        // caller heard its outcome (found by the model-check harness).
        if durability == Durability::None {
            return Err(Error::InvalidArgument(
                "an external prepare and its decision are logged: Buffered at least".to_owned(),
            ));
        }
        let view = self.shared.view.load();
        let (builder, mut shards) = self.route(batch, &view)?;
        let (builder, large) = self.separate_large(builder)?;
        if large.is_some() {
            // A large value's blob file is kept only by its commit's success; an in-doubt
            // share would need it kept across a reopen too (not in ICR 0140's first part).
            return Err(Error::InvalidArgument(
                "a prepared transaction can't hold a value over the inline limit".to_owned(),
            ));
        }
        if let Some(reads) = validate.as_ref().map(|v| &v.reads) {
            for r in reads {
                if let Some((_, shard)) = view.tablets().route(r.table, &r.row)
                    && !shards.contains(&shard)
                {
                    shards.push(shard);
                }
            }
        }
        // A branch that only read (D329 2a) logs its read set with an empty batch, and holds
        // those rows until decided, as any share does: its shards are the reads' shards.
        if shards.is_empty() {
            return Err(Error::InvalidArgument(
                "an external prepare needs reads or writes".to_owned(),
            ));
        }
        // Reserved under the lock that checks the xid and the limits (ICR 0140): two prepares of
        // one xid can't both log, nor concurrent ones pass a limit together. The request
        // holds the reservation from here: any error below drops it, and with it the
        // reservation (`ExternalReq`'s drop).
        let token = self
            .shared
            .external
            .reserve(xid, builder.batch().as_bytes().len() as u64)?;
        let ext = Arc::new(crate::shard::ExternalReq {
            xid: xid.into(),
            reservation: Some((Arc::downgrade(&self.shared.external), token)),
        });
        self.flag_external()?;
        let parts = split_by_shard(&view, &builder, &shards)?;
        let target = shards[0];
        let (tx, waiter) = crate::write::commit_completion();
        let msg = ShardMsg::Coordinate(Box::new(CoordinateReq {
            external: Some(ext),
            parts,
            durability,
            reply: tx,
            submitted_at: self.shared.clock_vfs.monotonic_nanos(),
            validate,
            map_version: view.tablets.version(),
            epoch: 0,
            first_seqno: 0,
            prev_shards: Vec::new(),
            attempts: 0,
            wait: None,
        }));
        self.shared.submitter(target).submit(msg)?;
        Ok((
            Submission {
                waiter,
                shared: self.shard_ref(target),
                spins: false,
            },
            token,
        ))
    }

    /// Validates and holds a read-only transaction's `validate.reads` in memory (ICR 0140
    /// amendment 1, D329 PR 2a): each shard owning some checks them against the snapshot
    /// and holds them; nothing is logged. The answer's token and shards are for
    /// [`release_reads`](Self::release_reads). `Conflict` if a read changed since the
    /// snapshot or overlaps an undecided write; `Busy` past the in-doubt share limit (live
    /// holds count), or for a read whose tablet is moving. Refused on a replica, and on a
    /// read-only open (`ReadOnly`).
    pub(crate) fn hold_reads(&self, validate: Arc<Validate>) -> Result<(u64, Vec<ShardId>)> {
        let mut sub = self.submit_hold_reads(validate)?;
        let answers: Vec<_> = sub
            .waiting
            .iter_mut()
            .map(|(shard, rx)| (*shard, rx.take().expect("not yet answered").wait()))
            .collect();
        for (shard, answer) in answers {
            sub.answered(shard, answer);
        }
        self.finish_hold(sub)
    }

    /// [`hold_reads`](Self::hold_reads) without waiting (#2059): sends each shard its reads
    /// and returns the answers to come. [`finish_hold`](Self::finish_hold) turns them into
    /// the hold, or releases what was held and returns the refusal.
    pub(crate) fn submit_hold_reads(&self, validate: Arc<Validate>) -> Result<HoldSubmission> {
        if self.read_only || self.replica.load(Ordering::Relaxed) {
            return Err(Error::ReadOnly);
        }
        self.check_writable()?;
        if validate.reads.is_empty() {
            return Err(Error::InvalidArgument("a read hold needs reads".to_owned()));
        }
        let view = self.shared.view.load();
        type Routed = (Vec<crate::write::ReadKey>, Vec<TabletId>);
        let mut by_shard: BTreeMap<ShardId, Routed> = BTreeMap::new();
        for r in &validate.reads {
            // A read the view can't route is of a table dropped since it was read: changed,
            // so nothing can hold it (perf2's nit on #2062).
            let Some((tablet, shard)) = view.tablets().route(r.table, &r.row) else {
                return Err(Error::Conflict);
            };
            let (reads, tablets) = by_shard.entry(shard).or_default();
            reads.push(r.clone());
            tablets.push(tablet);
        }
        drop(view);
        let token = self.shared.external.reserve_hold()?;
        let mut sub = HoldSubmission {
            token,
            waiting: Vec::with_capacity(by_shard.len()),
            held: Vec::with_capacity(by_shard.len()),
            failed: None,
        };
        for (shard, (reads, tablets)) in by_shard {
            let (tx, rx) = completion();
            let msg = ShardMsg::HoldReads(Box::new(crate::shard::HoldReadsReq {
                token,
                validate: Arc::clone(&validate),
                reads,
                tablets,
                reply: tx,
            }));
            match self.shared.submitter(shard).submit(msg) {
                Ok(()) => sub.waiting.push((shard, Some(rx))),
                Err(e) => {
                    sub.failed = Some(Error::from(e));
                    break;
                }
            }
        }
        Ok(sub)
    }

    /// The hold `sub` built once every shard answered: its token and shards, or the refusal,
    /// with what any shard held released (without waiting, so a shard's driver may call it).
    pub(crate) fn finish_hold(&self, sub: HoldSubmission) -> Result<(u64, Vec<ShardId>)> {
        debug_assert!(sub.waiting.iter().all(|(_, rx)| rx.is_none()));
        match sub.failed {
            None => Ok((sub.token, sub.held)),
            Some(e) => {
                self.release_reads(sub.token, &sub.held, false);
                Err(e)
            }
        }
    }

    /// Ends read hold `token` on `shards` (ICR 0140 amendment 1); with `wait`, answers
    /// whether every shard still held it (`false` once the hold was lost to a close or a
    /// recovery). With `wait`, never called on a thread that drives a shard
    /// ([`ReadHold::release`](crate::ReadHold::release) refuses that first). Without it (a
    /// dropped hold), it doesn't wait, and its answer means nothing. The hold stops counting
    /// against the limit either way.
    pub(crate) fn release_reads(&self, token: u64, shards: &[ShardId], wait: bool) -> bool {
        debug_assert!(!wait || !self.shared.drivers.current_drives());
        let (mut held, waiting) = self.submit_release_reads(token, shards, wait);
        for rx in waiting {
            held &= rx.wait() == Some(true);
        }
        held && wait
    }

    /// Sends [`release_reads`](Self::release_reads)'s messages without waiting (#2059):
    /// whether every shard took its message, and, with `answers`, the shards' answers to
    /// come (each `true` if that shard still held it). The hold stops counting against the
    /// limit here.
    pub(crate) fn submit_release_reads(
        &self,
        token: u64,
        shards: &[ShardId],
        answers: bool,
    ) -> (bool, Vec<Waiter<bool>>) {
        self.shared.external.release_hold();
        let mut sent = true;
        let mut waiting = Vec::new();
        for &shard in shards {
            let (reply, rx) = if answers {
                let (tx, rx) = completion();
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };
            if self
                .shared
                .submitter(shard)
                .submit(ShardMsg::ReleaseReads(Box::new((token, reply))))
                .is_err()
            {
                sent = false;
            } else if let Some(rx) = rx {
                waiting.push(rx);
            }
        }
        (sent, waiting)
    }

    /// [`submit_prepare_external`](Self::submit_prepare_external), waited for. The answer in,
    /// this prepare's reservation goes at once, so the caller may prepare the xid again
    /// straight after a refusal, without waiting for the coordination's last handle.
    pub(crate) fn prepare_external(
        &self,
        batch: WriteBatch,
        durability: Durability,
        validate: Option<Arc<Validate>>,
        xid: &[u8],
    ) -> Result<CommitInfo> {
        let (mut sub, token) = self.submit_prepare_external(batch, durability, validate, xid)?;
        let prepared = crate::write::wait_blocking(&self.shared, &mut sub.waiter, false);
        // Unless every share was logged (the coordinator replaced the reservation with the
        // xid's entry before it answered), this prepare's reservation goes; a later
        // prepare's of the same xid has its own token and stays (perf2's S3).
        self.shared.external.unreserve(xid, token);
        prepared
    }

    /// Decides the externally prepared transaction `xid` (D329, ICR 0140): `commit` applies
    /// its shares (`Some` with the commit's seqno once applied), and otherwise they are
    /// dropped (`Some` with its id). `None` when `xid` isn't in doubt here: decided already,
    /// or never prepared. Idempotent.
    pub(crate) fn decide(&self, xid: &[u8], commit: bool) -> Result<Option<CommitInfo>> {
        let Some(mut sub) = self.submit_decide(xid, commit)? else {
            return Ok(None);
        };
        let info = crate::write::wait_blocking(&self.shared, &mut sub.waiter, false)?;
        Ok((info.seqno != 0).then_some(info))
    }

    /// [`decide`](Self::decide) without waiting: `None` when `xid` isn't in doubt here.
    /// The submission resolves with seqno 0 if another decide of it won meanwhile.
    pub(crate) fn submit_decide(&self, xid: &[u8], commit: bool) -> Result<Option<Submission>> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        self.check_writable()?;
        // D338 (simp724's M1): no decide while a promote converts the replica's prepares; a
        // share decided before its row is deleted would be prepared again by the redo.
        self.refuse_promoting()?;
        let entry = match self.shared.external.lookup(xid) {
            crate::external_registry::Lookup::InDoubt(e) => e,
            crate::external_registry::Lookup::Absent => return Ok(None),
            // A prepare of it is still in flight: not in doubt yet, nor decided. The caller
            // asks again once the prepare has answered.
            crate::external_registry::Lookup::Reserved => return Err(Error::Busy),
        };
        let (tx, waiter) = crate::write::commit_completion();
        self.shared
            .submitter(entry.coordinator)
            .submit(ShardMsg::ExternalDecide {
                id: entry.id,
                commit,
                reply: tx,
            })?;
        Ok(Some(Submission {
            waiter,
            shared: self.shard_ref(entry.coordinator),
            spins: false,
        }))
    }

    /// The externally prepared transactions in doubt here (D329): each one's xid, and how
    /// long ago (the engine's monotonic clock) it was prepared, in nanoseconds.
    pub(crate) fn in_doubt(&self) -> Vec<(Vec<u8>, u64)> {
        let now = self.shared.clock_vfs.monotonic_nanos();
        self.shared
            .external
            .in_doubt()
            .into_iter()
            .map(|(xid, e)| (xid, now.saturating_sub(e.prepared_at)))
            .collect()
    }

    /// Sets `incompat` bit 2 in both superblock pages before the first external PREPARE
    /// (D329): once per database, under the manifest writer's lock.
    fn flag_external(&self) -> Result<()> {
        if self.shared.external_flagged.load(Ordering::Acquire) {
            return Ok(());
        }
        // Through the writer, under its exclusion: never beside a root commit in flight
        // (the race #2089's crash sweep found for bit 3).
        manifest::commit_from_thread(
            &self.shared,
            manifest::ReqKind::Incompat(pigeonhole_format::wal::INCOMPAT_EXTERNAL_PREPARE),
        )?;
        self.shared.external_flagged.store(true, Ordering::Release);
        Ok(())
    }

    /// Sets `incompat` bit 3 in both superblock pages before the first feed-silent batch is
    /// routed (D331, ICR 0141), so every record carrying the mark is behind it: once per
    /// database, under the manifest writer's lock. Sticky (FORMAT §8.2).
    #[cold]
    #[inline(never)]
    fn flag_silent(&self) -> Result<()> {
        if self.shared.silent_flagged.load(Ordering::Acquire) {
            return Ok(());
        }
        // Through the writer, under its exclusion: never beside a root commit in flight.
        manifest::commit_from_thread(
            &self.shared,
            manifest::ReqKind::Incompat(pigeonhole_format::wal::INCOMPAT_FEED_SILENT),
        )?;
        self.shared.silent_flagged.store(true, Ordering::Release);
        Ok(())
    }

    /// Routes `batch` and sends its request to its shard (a cross-shard commit's
    /// coordinator). With `admit` (an async commit's admission and bytes), it first charges
    /// that shard (D236), so the commit is routed once; without room it builds the request
    /// and hands it back to send later ([`send`](Self::send)). A request sent later than it was routed is still
    /// correct: a shard that handed a tablet away re-routes commits routed with an older
    /// tablet map. The request is built inside the `submit` call that sends it, never moved
    /// through a struct or a closure on the way: that cost the commit shapes 60–90
    /// instructions each.
    #[inline(always)]
    pub(crate) fn route_and_send<A: Admitter>(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
        validate: Option<Arc<Validate>>,
        predicate: Option<(TableId, Vec<u8>, Predicate)>,
        xid: Option<&[u8]>,
        admit: A,
    ) -> Result<Routed<A::Charge>> {
        self.route_and_send_with(batch, durability, validate, predicate, None, xid, admit)
    }

    /// [`route_and_send`](Self::route_and_send), for a commit that may return its
    /// incremented counters (D314): `returning` is `None` on every other path, a constant the
    /// inlined body folds away.
    #[inline(always)]
    #[expect(
        clippy::too_many_arguments,
        reason = "each is a constant at its inlined call sites, which fold away (returning, xid)"
    )]
    pub(crate) fn route_and_send_with<A: Admitter>(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
        validate: Option<Arc<Validate>>,
        predicate: Option<(TableId, Vec<u8>, Predicate)>,
        returning: Option<crate::shard::ReturnSlot>,
        xid: Option<&[u8]>,
        admit: A,
    ) -> Result<Routed<A::Charge>> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        self.check_writable()?;
        let durability = durability.unwrap_or_else(|| self.shared.default_durability());
        // One tablet map for the whole routing: its version goes with a cross-shard commit,
        // which a participant moving a tablet refuses and the coordinator retries.
        let view = self.shared.view.load();
        let (mut builder, mut shards) = self.route(batch, &view)?;
        // A spanning commit's share (D329 2b): `xid` comes with the commit, not on the
        // batch, so a `WriteBatch` moved through every commit carries nothing for it; `None`
        // on every other path, a constant the inlined body folds away (perf2's N1 on #2076).
        self.tag_routed(xid, &mut builder)?;
        let (builder, large) = self.separate_large(builder)?;
        // Every shard that owns a row the transaction read validates it at PREPARE, so two
        // transactions cannot each read what the other writes (write skew).
        if let Some(reads) = validate.as_ref().map(|v| &v.reads) {
            for r in reads {
                if let Some((_, shard)) = view.tablets().route(r.table, &r.row)
                    && !shards.contains(&shard)
                {
                    shards.push(shard);
                }
            }
        }
        let submitted_at = self.shared.clock_vfs.monotonic_nanos();
        let (tx, waiter) = crate::write::commit_completion();
        if let Some(large) = large {
            large.settle_on(&tx, crate::large::commit_succeeded);
        }
        // A durable commit waits for a sync: polling for it would only burn the CPU.
        let spins = matches!(durability, Durability::None | Durability::Buffered);
        if shards.len() <= 1 {
            let target = shards.first().copied().unwrap_or(ShardId(0));
            macro_rules! request {
                () => {
                    ShardMsg::Commit(CommitReq {
                        bytes: builder,
                        durability,
                        reply: match returning {
                            None => Reply::Commit(tx),
                            Some(out) => Reply::Returning(Box::new(crate::shard::Returning {
                                notifier: tx,
                                out,
                            })),
                        },
                        submitted_at,
                        validate,
                        predicate: predicate.map(Box::new),
                        retry: None,
                        map_version: view.tablets().version(),
                    })
                };
            }
            let Some(charge) = admit.admit(target) else {
                return Ok(Routed::Held(Prepared {
                    target,
                    msg: request!(),
                    waiter,
                    spins,
                }));
            };
            // A failed submit drops the charge, which returns it.
            self.shared.submitter(target).submit(request!())?;
            return Ok(Routed::Sent {
                target,
                waiter,
                spins,
                charge,
            });
        }
        if predicate.is_some() {
            return Err(Error::InvalidArgument(
                "check_and_mutate touches one row".to_owned(),
            ));
        }
        if returning.is_some() {
            return Err(Error::InvalidArgument(
                "a returning commit touches one row".to_owned(),
            ));
        }
        let parts = split_by_shard(&view, &builder, &shards)?;
        let target = shards[0];
        let msg = ShardMsg::Coordinate(Box::new(CoordinateReq {
            external: None,
            parts,
            durability,
            reply: tx,
            submitted_at,
            validate,
            map_version: view.tablets.version(),
            epoch: 0,
            first_seqno: 0,
            prev_shards: Vec::new(),
            attempts: 0,
            wait: None,
        }));
        let Some(charge) = admit.admit(target) else {
            return Ok(Routed::Held(Prepared {
                target,
                msg,
                waiter,
                spins,
            }));
        };
        // A failed submit drops the charge, which returns it.
        self.shared.submitter(target).submit(msg)?;
        Ok(Routed::Sent {
            target,
            waiter,
            spins,
            charge,
        })
    }

    /// Submits and waits on the engine's borrowed state (D236): a blocking commit takes no
    /// reference on the engine.
    fn commit_blocking(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
    ) -> Result<CommitInfo> {
        self.commit_blocking_with(batch, durability, None)
    }

    /// [`commit_blocking`](Self::commit_blocking) for a replica's run of a spanning commit's
    /// share (D329 2b, `xid`). Inlined, so `commit_blocking`'s constant `None` folds away.
    #[inline(always)]
    fn commit_blocking_with(
        &self,
        batch: WriteBatch,
        durability: Option<Durability>,
        xid: Option<&[u8]>,
    ) -> Result<CommitInfo> {
        match self.route_and_send(batch, durability, None, None, xid, NoAdmission)? {
            // Caller-runs (D321): the commit's shard, which this thread may run itself while
            // its spinning wait goes on. A cross-shard commit's coordinator refuses it (only
            // single-shard commits are a caller's to run).
            Routed::Sent {
                mut waiter,
                spins,
                target,
                ..
            } => crate::write::wait_blocking_on(&self.shared, &mut waiter, spins, target),
            Routed::Held(p) => self.send(p)?.wait(),
        }
    }

    /// The pending commit for a request [`route_and_send`](Self::route_and_send) sent.
    #[inline(always)]
    pub(crate) fn submission(&self, routed: Routed<()>) -> Result<Submission> {
        match routed {
            Routed::Sent {
                target,
                waiter,
                spins,
                ..
            } => Ok(Submission {
                waiter,
                shared: self.shard_ref(target),
                spins,
            }),
            Routed::Held(p) => self.send(p),
        }
    }

    /// Sends a request [`route_and_send`](Self::route_and_send) held back (an async commit
    /// that waited for room).
    pub(crate) fn send(&self, prepared: Prepared) -> Result<Submission> {
        let Prepared {
            target,
            msg,
            waiter,
            spins,
        } = prepared;
        self.shared.submitter(target).submit(msg)?;
        Ok(Submission {
            waiter,
            shared: self.shard_ref(target),
            spins,
        })
    }

    fn submit_check_and_mutate(
        &self,
        table: TableId,
        row: &[u8],
        predicate: &Predicate,
        batch: WriteBatch,
        durability: Option<Durability>,
    ) -> Result<PendingCheck> {
        self.submit_check_with(table, row, predicate, batch, durability, Reply::Check)
    }

    /// [`submit_check_and_mutate`](Self::submit_check_and_mutate) with the reply `reply`
    /// makes of the check's notifier: `Check`, or a returning check's (D314 amendment 2).
    #[inline(always)]
    fn submit_check_with(
        &self,
        table: TableId,
        row: &[u8],
        predicate: &Predicate,
        batch: WriteBatch,
        durability: Option<Durability>,
        reply: impl FnOnce(CheckNotifier) -> Reply,
    ) -> Result<PendingCheck> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        self.check_writable()?;
        // D336: changes pushed as logged beside a batch go only through a transaction or a
        // plain commit, whose routing appends them (simp724's P1 on #2235).
        if batch.logged_beside.is_some() {
            return Err(Error::InvalidArgument(
                "check_and_mutate takes no changes pushed as logged".to_owned(),
            ));
        }
        for rd in &batch.row_deletes {
            if rd.table != table || rd.row != row {
                return Err(Error::InvalidArgument(
                    "check_and_mutate batch must touch only the checked row".to_owned(),
                ));
            }
        }
        for m in batch.batch().iter() {
            let m = m?;
            if m.table != table || m.row != row {
                return Err(Error::InvalidArgument(
                    "check_and_mutate batch must touch only the checked row".to_owned(),
                ));
            }
        }
        let durability = durability.unwrap_or_else(|| self.shared.default_durability());
        let view = self.shared.view.load();
        let (builder, shards) = self.route(batch, &view)?;
        let (builder, large) = self.separate_large(builder)?;
        let shard = match shards.as_slice() {
            [] => view
                .tablets()
                .route(table, row)
                .map(|(_, s)| s)
                .ok_or_else(|| Error::TableNotFound(format!("table {}", table.0)))?,
            [s] => *s,
            _ => unreachable!("one row routes to one shard"),
        };
        let submitted_at = self.shared.clock_vfs.monotonic_nanos();
        let (tx, rx) = completion();
        if let Some(large) = large {
            large.settle_on(&tx, crate::large::check_succeeded);
        }
        self.shared
            .submitter(shard)
            .submit(ShardMsg::Commit(CommitReq {
                bytes: builder,
                durability,
                reply: reply(tx),
                submitted_at,
                validate: None,
                predicate: Some(Box::new((table, row.to_vec(), predicate.clone()))),
                retry: None,
                map_version: view.tablets().version(),
            }))?;
        Ok(PendingCheck {
            waiter: rx,
            shared: self.shard_ref(shard),
            resolved: None,
            deferred: None,
        })
    }

    /// The view and a seqno it covers, for an unpinned read as of now (writer process). The
    /// seqno first, then the view: a seqno is only visible once the view holding its
    /// memtables is published (and with them any blob pointers they hold, D188). Unpinned,
    /// the seqno must still be current after the view loads: then no flush in between had
    /// inputs above it, so its GC kept what a read at it sees (#315 review). Otherwise read
    /// again; under a steady stream of commits, `None` after [`GET_LATEST_TRIES`], and the
    /// caller falls back to a pinned snapshot.
    /// `Engine::get_latest` writes the same loop out (see there).
    // Inlined: called out of line, a row read paid for the call and the returned guard.
    #[inline(always)]
    pub(crate) fn is_reader(&self) -> bool {
        self.role == Role::Reader
    }

    pub(crate) fn latest_view(&self) -> Result<Option<(arc_swap::Guard<Arc<View>>, Seqno)>> {
        self.check_process()?;
        for _ in 0..GET_LATEST_TRIES {
            let seqno = self.shared.shm.visible_seqno();
            #[cfg(feature = "test-hooks")]
            self.shared.hooks.sites.run(hooks::HookSite::LatestViewLoad);
            let view = self.shared.view.load();
            if self.shared.shm.visible_seqno() == seqno {
                if view.released {
                    return Err(Error::Closed);
                }
                return Ok(Some((view, seqno)));
            }
        }
        Ok(None)
    }

    pub(crate) fn snapshot(&self) -> Result<Snapshot> {
        self.snapshot_of(false)
    }

    /// A snapshot at the visible seqno, or (`durable`) at the durable one (D227, ICR 0037).
    pub(crate) fn snapshot_of(&self, durable: bool) -> Result<Snapshot> {
        if self.reader.is_some() {
            return self.reader_snapshot(durable);
        }
        self.check_process()?;
        // The seqno is pinned before the view loads (and read under the pin's lock), so a
        // flush GC that publishes in between keeps what it reads; still seqno before view: a
        // seqno is only visible once the view holding its memtables is published.
        let pin = SeqnoPin::pin_visible(&self.shared.live_seqnos, || {
            if durable {
                self.shared.shm.durable_seqno()
            } else {
                self.shared.shm.visible_seqno()
            }
        });
        let seqno = pin.seqno();
        #[cfg(feature = "test-hooks")]
        self.shared
            .hooks
            .sites
            .run(hooks::HookSite::SnapshotViewLoad);
        let view = self.shared.view.load_full();
        if view.released {
            return Err(Error::Closed);
        }
        Ok(Snapshot {
            seqno,
            view,
            _live: None,
            _pin: Some(Arc::new(pin)),
            taken_in: self.opened_in,
        })
    }

    pub(crate) fn get(
        &self,
        snapshot: &Snapshot,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
    ) -> Result<Option<CellData>> {
        snapshot.check_process()?;
        // D290: a snapshot's (and so a transaction's) gets go through the writer's row cache
        // at the snapshot's seqno, as latest gets do at theirs.
        if let Some(rc) = &self.shared.row_cache
            && let Some(got) = crate::row_cache::get_through(
                rc,
                &snapshot.view,
                snapshot.seqno,
                self.shared.clock_vfs.now_micros(),
                table,
                family,
                row,
                qualifier,
            )
        {
            return snapshot.checked(got);
        }
        snapshot.checked(get_in::<false>(
            &snapshot.view,
            snapshot.seqno,
            || self.shared.clock_vfs.now_micros(),
            table,
            family,
            row,
            qualifier,
            || Arc::clone(&snapshot.view),
        ))
    }

    fn flush_pending(&self) -> Result<PendingMaintenance> {
        // A reader, or a writer opened read-only (ICR 0059): nothing may write.
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        self.check_open()?;
        let mut waiters = Vec::with_capacity(self.shared.shards);
        for i in 0..self.shared.shards {
            let (tx, rx) = completion();
            self.shared
                .submitter(ShardId(i as u16))
                .submit(ShardMsg::FlushAll { reply: tx })?;
            waiters.push(rx);
        }
        Ok(PendingMaintenance {
            waiters,
            rounds: None,
            failed: None,
            owner: pigeonhole_io::sys::process_id(),
        })
    }

    fn compact_pending(&self, table: Option<TableId>) -> Result<PendingMaintenance> {
        // A reader, or a writer opened read-only (ICR 0059): nothing may write.
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        self.check_open()?;
        let rounds = CompactRounds::new(&self.shared, table);
        let waiters = compact_round(&self.shared, table)?;
        Ok(PendingMaintenance {
            waiters,
            rounds,
            failed: None,
            owner: pigeonhole_io::sys::process_id(),
        })
    }

    // ---- close ----

    fn close(&self, wait: bool) -> Result<()> {
        self.close_with(wait, false).0
    }

    /// `close`, and whether this call is the one that started the close. With `keep_locks`
    /// (a `close_for_reopen`, D265) the final close leaves the locks in place, but only when
    /// this call started it: a call that finds the close under way sets nothing (the close
    /// that started first releases the locks when it ends, or hands them over if it is a
    /// `close_for_reopen`) and, since its caller wants the outcome, waits for that close to
    /// finish and returns its result.
    fn close_with(&self, wait: bool, keep_locks: bool) -> (Result<()>, bool) {
        if self.role != Role::Writer {
            return (self.close_reader(), false);
        }
        if self.closing.swap(true, Ordering::AcqRel) {
            // The close under way ends with the streams' submitted I/O landed and the locks
            // released (or handed over): wait for that whole close, not just for `closed`,
            // so an open this caller makes next cannot race a write of this instance (#824).
            // Not on a thread that may have to drive it (application-owned, not driven
            // elsewhere): the winner does not wait there either.
            let shared = &self.shared;
            if wait && (!self.application_owned || shared.drivers.driven_elsewhere()) {
                shared
                    .failure
                    .wait_for(|| shared.close_done.load(Ordering::Acquire));
            }
            if keep_locks {
                let outcome = shared
                    .close
                    .outcome(|o| o.as_ref().copied().map_err(Error::duplicate));
                return (outcome.unwrap_or(Ok(())), false);
            }
            return (Ok(()), false);
        }
        if keep_locks {
            self.shared.keep_locks.store(true, Ordering::Release);
        }
        if let Some(a) = &self.admission {
            a.close();
        }
        // Application-owned background workers (D284): everything they hold or have queued
        // goes back to the shards, which finish the flushes as part of this close; it waits
        // only for a slice running right now, never for the application to drive a worker.
        // Nothing is held here that a slice could take.
        if let Some(workers) = self.workers.get() {
            workers.close();
        }
        let (tx, rx) = completion();
        // Every shard may have reported already (dropped, or its thread panicked) and the
        // final close run before this: then it is answered at once (`close_gate`).
        if let Some((tx, outcome)) = self
            .shared
            .close
            .register(tx, |o| o.as_ref().copied().map_err(Error::duplicate))
        {
            tx.notify(outcome);
        }
        if let Some(submitters) = self.shared.submitters.get() {
            for s in submitters {
                let _ = s.submit(ShardMsg::Close);
            }
        }
        // Application-owned shards are driven by the application's threads, possibly the
        // caller's own: the close waits only when every shard is run by another thread (or
        // already dropped); otherwise the shards finish as they are run and report the
        // outcome through `EngineShard::closed`.
        let result = if wait && (!self.application_owned || self.shared.drivers.driven_elsewhere())
        {
            rx.wait().unwrap_or(Err(Error::Closed))
        } else {
            drop(rx);
            Ok(())
        };
        if !self.application_owned {
            let rt = self
                .runtime
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(rt) = rt {
                // A shard thread that panicked resumes its panic here: report it instead
                // (this also runs from `Drop for Engine`).
                let shutdown = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    rt.shutdown()
                })) {
                    Ok(Ok(_)) => Ok(()),
                    Ok(Err(e)) => Err(e.into()),
                    Err(panic) => Err(shard_panicked(&*panic)),
                };
                // Every thread is joined, so nothing submits more: wait for what the streams
                // still have in flight on the I/O backend's own threads (a poisoned shard's
                // final sync waited for nothing; a spare preparation's zero-fill writes and a
                // held header's chain are never waited for), whatever the shutdown's outcome
                // and the shards' state, and only then release the writer lock (#824): any
                // opener, in this process (the handover, D265, or the recovery guide's close
                // and reopen) or another, could otherwise reuse a WAL slot under a write
                // that lands later.
                self.shared.release_after_io();
                if let Err(e) = shutdown {
                    return (Err(e), true);
                }
            } else {
                self.shared.release_after_io();
            }
        }
        (result, true)
    }

    fn close_reader(&self) -> Result<()> {
        let Some(r) = &self.reader else {
            return Ok(());
        };
        if self.closing.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        {
            let shm = r.shm.lock().unwrap_or_else(PoisonError::into_inner);
            shm.pins.close();
        }
        let presence = r
            .presence
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        // In a forked child the presence handle is the parent's (`Presence` releases nothing
        // there, and `try_become_last` is false): no last-one-out cleanup.
        if let Some(presence) = presence
            && pigeonhole_io::sys::process_id() == self.opened_in
            && presence.try_become_last()?
        {
            // Last one out (issue #20): only if no writer holds or is taking the writer byte,
            // which a writer keeps from before it is present until it is.
            if let Ok(lock) = WriterLock::acquire(&r.file) {
                // The WAL files are found by path, and the path may name another file now: a
                // replace (#1436's re-bootstrap, `Pigeonhole::replace_with`) renamed a new copy
                // over it while this reader held the old one, whose writer byte nobody holds
                // any more. Those are the running engine's live streams, never this reader's
                // to remove (simp724's B1 on #1583). Only the region, named by this file's
                // identity, is ours then.
                //
                // No replace can land between this check and the removal below: this runs
                // only while this reader holds the writer byte on its (old) inode, and a
                // replace holds that byte, through the running engine and then its handover,
                // until after the rename. So either the rename came first, and the check sees
                // the new file, or no engine runs on the old file and no replace is in flight.
                // A new writer of the path meanwhile gets `WriterLocked` (simp724 on #1583).
                let still_ours = self
                    .shared
                    .vfs
                    .open(&self.path, OpenOptions::read())
                    .and_then(|f| f.identity())
                    .is_ok_and(|id| id == self.shared.identity);
                // The writer closed cleanly (its streams are checkpointed to their ends): the
                // WAL files are not needed. After a writer crash they are, so they stay.
                if still_ours
                    && Pager::open(&self.shared.vfs, &self.path, false)
                        .map(|o| o.clean_shutdown())
                        .unwrap_or(false)
                {
                    crate::shard::remove_wal_files(&self.shared.vfs, &self.path)?;
                }
                ShmRegion::remove(
                    &self.shared.vfs,
                    self.shared.identity,
                    self.shared.shm_dir.as_deref(),
                )?;
                drop(lock);
            }
        }
        self.shared.closed.store(true, Ordering::Release);
        // A `wait_failed` on a reader handle ends at its close, as on a writer (D265).
        self.shared.failure.notify();
        Ok(())
    }

    // ---- reader process ----

    /// The catalog of manifest `version` and the file it was read from: the cached one, or
    /// the durable root's when that is `version`. `None` when the durable root is another
    /// version: the writer committed a newer root and has not published its view yet (or
    /// published one since the record was read). A view must pair a record with the catalog
    /// of the record's own manifest version (issue #140): a memtable the record lists is in
    /// a newer catalog as an SST too, and a newer record no longer lists a memtable whose
    /// SST an older catalog lacks.
    fn reader_catalog(&self, version: ManifestVersion) -> Result<Option<(Arc<Catalog>, FileRef)>> {
        let r = self.reader.as_ref().expect("reader");
        let mut cached = r.catalog.lock().unwrap_or_else(PoisonError::into_inner);
        if cached.0 != version {
            // The reader's own read-only pager: re-reads the superblocks, nothing more.
            let pager = &self.shared.pager;
            pager.reload_root()?;
            let root = pager.root();
            if root.manifest_version != version {
                return Ok(None);
            }
            #[cfg(feature = "test-hooks")]
            self.shared
                .hooks
                .sites
                .run(hooks::HookSite::ReaderManifestLoad);
            let (catalog, _) = manifest::load_root(
                pager.file(),
                &root,
                pager.features().incompat,
                r.shards,
                Arc::clone(&r.registry),
            )?;
            *cached = (version, Arc::new(catalog), pager.data_file().clone());
        }
        Ok(Some((Arc::clone(&cached.1), cached.2.clone())))
    }

    /// The view of the record currently published in `shm`, or `None` while the durable
    /// root names another manifest version (see [`Inner::reader_catalog`]).
    fn reader_view(&self, shm: &ShmRegion) -> Result<Option<Arc<View>>> {
        let r = self.reader.as_ref().expect("reader");
        let record = shm.read_view()?;
        #[cfg(feature = "test-hooks")]
        self.shared
            .hooks
            .sites
            .run(hooks::HookSite::ReaderViewRecord);
        let Some((catalog, file)) = self.reader_catalog(record.manifest_version)? else {
            return Ok(None);
        };
        let mut cached = r.view.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(v) = &*cached
            && v.version == record.view_version
            && Arc::ptr_eq(&v.catalog, &catalog)
        {
            return Ok(Some(Arc::clone(v)));
        }
        let prev = cached.as_ref().map(|v| Arc::clone(&v.ssts));
        let view = Arc::new(view_from_record(
            shm,
            &record,
            catalog,
            prev.as_deref(),
            file,
            Arc::clone(&self.shared.cache),
        )?);
        *cached = Some(Arc::clone(&view));
        Ok(Some(view))
    }

    /// A reader process's attachment, current: re-attached to the new writer's generation
    /// when the writer it was attached to is gone, with a fresh slot; or with a fresh slot
    /// when its slot was freed under it. Callers hold `r.shm`'s lock.
    fn refresh_attachment(&self, a: &mut Attachment) -> Result<()> {
        let r = self.reader.as_ref().expect("reader");
        if a.shm.is_stale() {
            let shm = a.shm.reattach(&self.shared.vfs, &r.file)?;
            // The old slot's liveness byte is on this same file handle: give it up before
            // claiming in the new generation (`ReaderSlot::abandon`).
            a.pins.abandon();
            let slot = claim_slot(
                &shm,
                self.shared.vfs.current_process(),
                &r.file,
                self.opened_in,
            )?;
            // Snapshots of the old generation leave the abandoned slot alone: they can no
            // longer be read, so they must not hold this generation's pin back.
            *a = Attachment {
                row_cache: reader_row_cache(&self.options, &shm),
                shm,
                pins: crate::snapshot::ReaderPins::new(slot),
            };
            *r.view.lock().unwrap_or_else(PoisonError::into_inner) = None;
            // Start the new generation from the new writer's root.
            r.catalog.lock().unwrap_or_else(PoisonError::into_inner).0 = NO_MANIFEST_VERSION;
        } else if !a.pins.slot().is_owned() {
            // The slot was freed under this process (#834 review). Defensive since #693
            // PR 3: the writer frees a slot only once it holds the slot's liveness lock,
            // which this process holds until it drops the slot. If it happened anyway,
            // the snapshots fail as expired and pinning there could overwrite another
            // reader's pins: abandon it and claim a fresh slot.
            a.pins.abandon();
            a.pins = crate::snapshot::ReaderPins::new(claim_slot(
                &a.shm,
                self.shared.vfs.current_process(),
                &r.file,
                self.opened_in,
            )?);
        }
        Ok(())
    }

    /// Where a change feed in this reader process reads from (D310 PR 4): the current
    /// attachment (re-attached first if its writer is gone), and its views for blob values.
    pub(crate) fn reader_feed_origin(self: &Arc<Self>) -> Result<crate::feed_reader::Origin> {
        let r = self.reader.as_ref().expect("reader");
        if pigeonhole_io::sys::process_id() != self.opened_in {
            return Err(Error::Unsupported(FORKED_READER));
        }
        let shm = {
            let mut guard = r.shm.lock().unwrap_or_else(PoisonError::into_inner);
            self.refresh_attachment(&mut guard)?;
            guard.shm.clone()
        };
        let inner = Arc::clone(self);
        let at = shm.clone();
        Ok(crate::feed_reader::Origin {
            shm,
            writer: None,
            view: Box::new(move || {
                // `None` while the durable root names another manifest version: the record
                // is being republished. Wait for it as a snapshot does.
                let deadline = std::time::Instant::now() + READER_VIEW_WAIT;
                loop {
                    if at.is_stale() {
                        return Err(Error::SnapshotExpired);
                    }
                    if let Some(view) = inner.reader_view(&at)? {
                        return Ok(view);
                    }
                    if std::time::Instant::now() >= deadline {
                        return Err(Error::Busy);
                    }
                    std::thread::sleep(std::time::Duration::from_micros(100));
                }
            }),
        })
    }

    fn reader_snapshot(&self, durable: bool) -> Result<Snapshot> {
        let r = self.reader.as_ref().expect("reader");
        // A forked child's copy of the reader takes no snapshot (and so claims no slot).
        if pigeonhole_io::sys::process_id() != self.opened_in {
            return Err(Error::Unsupported(FORKED_READER));
        }
        let deadline = std::time::Instant::now() + READER_VIEW_WAIT;
        let mut waits = 0u32;
        loop {
            let mut guard = r.shm.lock().unwrap_or_else(PoisonError::into_inner);
            let a = &mut *guard;
            self.refresh_attachment(a)?;
            // The slot pins exactly what this reader's live snapshots need: this one's seqno
            // and view join them here, before the view is read (#693 PR 2).
            let (seqno, key) = a.pins.take(&a.shm, durable);
            let live = Arc::new(LiveSnapshot {
                pins: Arc::clone(&a.pins),
                key,
                shm: a.shm.clone(),
                slot: a.pins.slot().ownership(),
                row_cache: a.row_cache.clone(),
            });
            let shm = a.shm.clone();
            drop(guard);
            // The record is read after the pin, so the pin covers it.
            match self.reader_view(&shm) {
                // A writer restarted while the view was built (whatever the build read, a
                // failure included): re-attach and start over.
                Ok(Some(_)) | Err(_) if live.check_current().is_err() => continue,
                Ok(Some(view)) => {
                    return Ok(Snapshot {
                        seqno,
                        view,
                        _live: Some(live),
                        _pin: None,
                        taken_in: self.opened_in,
                    });
                }
                Err(e) => return Err(e),
                Ok(None) => {
                    // Dropping `live` releases this attempt's count; the pin stays valid for
                    // the next attempt, which reads a newer record.
                    drop(live);
                    if std::time::Instant::now() >= deadline {
                        // The durable root stayed ahead of the published view: the writer
                        // died between its root commit and its publish, or is stalled there.
                        // A new writer republishes.
                        return Err(Error::Busy);
                    }
                    if waits < 16 {
                        std::thread::yield_now();
                    } else {
                        // 50 µs doubling to 1.6 ms.
                        let micros = 50u64 << (waits - 16).min(5);
                        std::thread::sleep(std::time::Duration::from_micros(micros));
                    }
                    waits += 1;
                }
            }
        }
    }
}

/// How long a reader waits for the writer to publish the view of a root it already
/// committed before `snapshot()` gives up with [`Error::Busy`].
const READER_VIEW_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

/// How often `get_latest` in a reader process retries a read a writer restart expired.
const READER_EXPIRED_RETRIES: u32 = 8;

/// Names no manifest version: a reader's catalog cache after a re-attach.
const NO_MANIFEST_VERSION: ManifestVersion = ManifestVersion::MAX;

/// Builds a reader's view from the record published in shared memory.
fn view_from_record(
    shm: &ShmRegion,
    record: &ViewRecord,
    catalog: Arc<Catalog>,
    prev: Option<&SstSet>,
    file: FileRef,
    cache: Arc<BlockCache>,
) -> Result<View> {
    let tablets: Vec<TabletEntry> = record
        .tablets
        .iter()
        .map(|t| TabletEntry {
            id: t.tablet,
            table: t.table,
            start: t.start.clone(),
            end: t.end.clone(),
            shard: ShardId(t.shard),
        })
        .collect();
    let mut arenas: HashMap<u16, ArenaRegion> = HashMap::new();
    type Listed = (ShardId, Vec<(u8, MemtableReader, u32)>);
    let mut sets: HashMap<(TabletId, FamilyId), Listed> = HashMap::new();
    for m in &record.memtables {
        let arena = match arenas.get(&m.shard) {
            Some(a) => a.clone(),
            None => {
                let (region, offset, len) = shm.arena(u32::from(m.shard));
                let a = ArenaRegion::new(region, offset, len)?;
                arenas.insert(m.shard, a.clone());
                a
            }
        };
        let reader = MemtableReader::open(arena, m.root)?;
        sets.entry((m.tablet, m.family))
            .or_insert_with(|| (ShardId(m.shard), Vec::new()))
            .1
            .push((m.age, reader, m.root));
    }
    let mut pieces: Vec<pigeonhole_format::hash::FastMap<(TabletId, FamilyId), Arc<MemSet>>> =
        (0..shm.shard_count()).map(|_| Default::default()).collect();
    for (k, (shard, mut list)) in sets {
        list.sort_by_key(|(age, ..)| *age);
        let roots = list.iter().map(|(_, _, r)| *r).collect();
        let readers = list.into_iter().map(|(_, r, _)| r).collect();
        if let Some(piece) = pieces.get_mut(usize::from(shard.0)) {
            piece.insert(
                k,
                Arc::new(MemSet {
                    shard,
                    readers,
                    roots,
                }),
            );
        }
    }
    let mut no_readers = HashMap::new();
    let ssts = Arc::new(SstSet::build(&catalog, prev, &mut no_readers, file, cache));
    Ok(View {
        version: record.view_version,
        manifest_version: record.manifest_version,
        tablets: Arc::new(TabletMap::build(record.view_version, &tablets)),
        catalog,
        mems: pieces
            .into_iter()
            .map(|map| Arc::new(ShardMems { map }))
            .collect(),
        ssts,
        _pin: None,
        released: false,
    })
}

/// Checks a put or operand into an aggregate family (D179, D294): its value must be a
/// stored `i64`, and one without a timestamp takes the fixed counter timestamp, which a
/// family with a TTL refuses (it would expire at once). Returns whether the mutation needs
/// that timestamp.
fn check_counter_write(m: &Mutation<'_>, meta: &FamilyMeta, catalog: &Catalog) -> Result<bool> {
    if !matches!(m.kind, Kind::Put | Kind::Merge) {
        return Ok(false);
    }
    let i64_value = m.value.len() == 9 && m.value[0] == ValueTag::I64 as u8;
    let bytes_value = m.value.first() == Some(&(ValueTag::Bytes as u8));
    if matches!(meta.options.kind, FamilyKind::Hll | FamilyKind::Bloom) {
        // Inputs are `i64` or bytes elements (D294, D298's `aggregate_bytes`); a put sets a
        // bucket to a sketch or filter (as `phdb load` writes one back), which must be
        // well-formed, and for a bloom filter of the family's parameters (its operator
        // judges: the state must come back unchanged).
        let ok = match m.kind {
            Kind::Merge => i64_value || bytes_value,
            _ if meta.options.kind == FamilyKind::Hll => {
                bytes_value && pigeonhole_format::hll::validate(&m.value[1..]).is_ok()
            }
            _ => {
                bytes_value
                    && meta.merge_op.as_ref().is_some_and(|op| {
                        let mut v = m.value.to_vec();
                        op.finish(None, &mut v).is_ok() && v == m.value
                    })
            }
        };
        if !ok {
            let (family, what) = if meta.options.kind == FamilyKind::Hll {
                ("an hll", "a well-formed sketch")
            } else {
                ("a bloom", "a well-formed filter of the family's parameters")
            };
            return Err(Error::InvalidArgument(format!(
                "{} is {family} family: it takes i64 or bytes elements (aggregate / \
                 aggregate_bytes) and puts of {what}",
                family_name(catalog, m.table, m.family)
            )));
        }
    } else if matches!(meta.options.kind, FamilyKind::MinF64 | FamilyKind::MaxF64) {
        // `f64` inputs and puts, never NaN (D298: ordered by `total_cmp`).
        let f64_value = m.value.len() == 9
            && m.value[0] == ValueTag::F64 as u8
            && !f64::from_le_bytes(m.value[1..9].try_into().expect("9 bytes")).is_nan();
        if !f64_value {
            return Err(Error::InvalidArgument(format!(
                "{} is a {} family: it holds only f64 values, never NaN (put_f64 / \
                 aggregate_f64)",
                family_name(catalog, m.table, m.family),
                kind_name(meta.options.kind)
            )));
        }
    } else if matches!(
        meta.options.kind,
        FamilyKind::SumF64 | FamilyKind::MeanVar | FamilyKind::Histogram | FamilyKind::Quantiles
    ) {
        // `f64` inputs and puts (finite, or for a histogram anything but NaN); a put may also
        // set a bucket to a well-formed state of the family, as `phdb load` writes one back
        // (D298). Only the family's operator knows its parameters, so it judges a state.
        let x = (m.value.len() == 9 && m.value[0] == ValueTag::F64 as u8)
            .then(|| f64::from_le_bytes(m.value[1..9].try_into().expect("9 bytes")));
        let input_ok = x.is_some_and(|x| {
            if meta.options.kind == FamilyKind::Histogram {
                !x.is_nan()
            } else {
                x.is_finite()
            }
        });
        let state = || {
            m.value.first() == Some(&(ValueTag::Bytes as u8))
                && meta.merge_op.as_ref().is_some_and(|op| {
                    let mut v = m.value.to_vec();
                    op.finish(None, &mut v).is_ok() && v == m.value
                })
        };
        if !(input_ok || (m.kind == Kind::Put && state())) {
            let what = if meta.options.kind == FamilyKind::Histogram {
                "f64 inputs, never NaN,"
            } else {
                "finite f64 inputs"
            };
            return Err(Error::InvalidArgument(format!(
                "{} is a {} family: it takes {what} (aggregate_f64) and puts of such an f64 \
                 or a well-formed state of the family",
                family_name(catalog, m.table, m.family),
                kind_name(meta.options.kind)
            )));
        }
    } else if meta.options.kind == FamilyKind::Set {
        // Inputs are `(adds, removes)` operands (`set_add` / `set_remove`); a put sets a
        // bucket to a canonical roaring set, as `phdb load` writes one back (D298).
        let ok = bytes_value
            && match m.kind {
                Kind::Merge => pigeonhole_format::roaring::parse_operand(&m.value[1..]).is_ok(),
                _ => pigeonhole_format::roaring::SetRef::parse(&m.value[1..]).is_ok(),
            };
        if !ok {
            return Err(Error::InvalidArgument(format!(
                "{} is a set family: it takes set_add / set_remove inputs and puts of a \
                 canonical roaring set",
                family_name(catalog, m.table, m.family)
            )));
        }
    } else if !i64_value {
        let hint = match meta.options.kind {
            FamilyKind::Counter => "put_i64 / incr",
            FamilyKind::BitOr | FamilyKind::BitAnd | FamilyKind::BitXor => {
                "put_i64 / aggregate_u64, a u64's bits"
            }
            _ => "put_i64 / aggregate",
        };
        return Err(Error::InvalidArgument(format!(
            "{} is a {} family: it holds only i64 values ({hint})",
            family_name(catalog, m.table, m.family),
            kind_name(meta.options.kind)
        )));
    }
    if m.ts.is_some() {
        return Ok(false);
    }
    if meta.options.ttl_micros != 0 {
        return Err(Error::InvalidArgument(format!(
            "counter {} has a TTL, so its fixed-timestamp counter would expire at once: \
             write a bucket with an explicit timestamp (incr_at / put_i64_at)",
            family_name(catalog, m.table, m.family)
        )));
    }
    Ok(true)
}

/// An aggregate kind's name in messages.
fn kind_name(kind: FamilyKind) -> &'static str {
    match kind {
        FamilyKind::Counter => "counter",
        FamilyKind::Min => "min",
        FamilyKind::Max => "max",
        FamilyKind::Hll => "hll",
        FamilyKind::BitOr => "bit_or",
        FamilyKind::BitAnd => "bit_and",
        FamilyKind::BitXor => "bit_xor",
        FamilyKind::MinF64 => "min_f64",
        FamilyKind::MaxF64 => "max_f64",
        FamilyKind::SumF64 => "sum_f64",
        FamilyKind::MeanVar => "mean_var",
        FamilyKind::Histogram => "histogram",
        FamilyKind::Quantiles => "quantiles",
        FamilyKind::Bloom => "bloom",
        FamilyKind::Set => "set",
        FamilyKind::Vector => "vector",
        FamilyKind::Standard => "standard",
    }
}

/// `family "name" of table "name"` for messages (ids if the catalog does not know them).
fn family_name(catalog: &Catalog, table: TableId, family: FamilyId) -> String {
    match catalog.table(table) {
        Some(t) => match t.families.iter().find(|f| f.id == family) {
            Some(f) => format!("family {:?} of table {:?}", f.name, t.name),
            None => format!("family {} of table {:?}", family.0, t.name),
        },
        None => format!("family {} of table {}", family.0, table.0),
    }
}

/// Whether a counter-family write is rewritten before the WAL (D294, D298): an HLL or bloom
/// input (an element, written as its one-element state), or an `f64` put into a state kind
/// (the state of that one input). [`prepare_counter_writes`]' pass-through path relies on
/// there being none.
fn counter_write_converts(kind: FamilyKind, m: &Mutation<'_>) -> bool {
    match (kind, m.kind) {
        (FamilyKind::Hll | FamilyKind::Bloom, Kind::Merge) => true,
        (
            FamilyKind::SumF64
            | FamilyKind::MeanVar
            | FamilyKind::Histogram
            | FamilyKind::Quantiles,
            Kind::Put,
        ) => m.value.first() == Some(&(ValueTag::F64 as u8)),
        _ => false,
    }
}

/// `(table, family, row, qualifier, timestamp)` of a cell in a batch.
type CellKey<'a> = (TableId, FamilyId, &'a [u8], &'a [u8], Timestamp);

/// `batch` with its aggregate-family writes prepared (D179, #295, D294): a put or operand
/// without a timestamp moves to the fixed counter timestamp, [`COUNTER_TS`], and an operand
/// of a cell (column and timestamp) that an earlier put or operand of this batch wrote
/// combines into that write with the family's aggregation (a sum, min or max), in write
/// order. Deletes do not stop a combination; D34 then collapses what is left of one cell to
/// the last write.
///
/// Tags `to`, a batch rebuilt from `from`, with `from`'s xid if it has one (D329 2b): the
/// rebuild's last step, so its pushes never meet the trailer. One bit test for an untagged
/// batch.
#[inline]
pub(crate) fn carry_xid(from: &BatchBuilder, to: &mut BatchBuilder) -> Result<()> {
    // One byte's test for an untagged batch (perf2's N1 on #2076); the copy out of line.
    if from.is_tagged() {
        return carry_xid_cold(from, to);
    }
    Ok(())
}

#[cold]
#[inline(never)]
fn carry_xid_cold(from: &BatchBuilder, to: &mut BatchBuilder) -> Result<()> {
    match from.batch().xid() {
        Some(xid) => Ok(to.tag_xid(xid)?),
        None => Ok(()),
    }
}

/// `combines`: the batch has two or more counter puts or operands, or a write to convert. Without
/// one, the only change is the fixed timestamp, and the batch is copied straight through: no
/// map, no list of writes, and the copy sized once (#1795: a lone `incr`'s rebuilt batch grew
/// from `BatchBuilder::new`'s 4 bytes, a calloc and a realloc per commit that glibc 2.43 served
/// at a cost varying run to run with the heap's state).
fn prepare_counter_writes(
    batch: &BatchBuilder,
    catalog: &Catalog,
    combines: bool,
) -> Result<BatchBuilder> {
    // Runs inside `route`, before `tag_routed`: the batch has no xid trailer to carry yet.
    debug_assert!(!batch.is_tagged(), "a tagged batch before routing");
    // Each write may gain an 8-byte timestamp.
    let mut out = BatchBuilder::with_capacity(batch.batch().as_bytes().len() + 8 * batch.len());
    if batch.is_silent() {
        out.mark_silent();
    }
    if !combines {
        for m in batch.batch().iter() {
            let mut m = m?;
            let aggregate = catalog
                .family(m.family)
                .is_some_and(|f| f.options.kind.is_aggregate());
            if aggregate && matches!(m.kind, Kind::Put | Kind::Merge) {
                m.ts.get_or_insert(COUNTER_TS);
            }
            debug_assert!(
                !catalog
                    .family(m.family)
                    .is_some_and(|f| counter_write_converts(f.options.kind, &m)),
                "a write to convert reached the pass-through path"
            );
            out.push(m.table, m.family, m.kind, m.row, m.qualifier, m.ts, m.value)?;
        }
        return Ok(out);
    }
    struct Write<'a> {
        m: Mutation<'a>,
        /// The value of a combined write, replacing `m.value`.
        value: Option<Vec<u8>>,
    }
    let mut writes: Vec<Write<'_>> = Vec::new();
    // The latest counter put or operand of each cell.
    let mut latest: HashMap<CellKey<'_>, usize> = HashMap::new();
    for m in batch.batch().iter() {
        let mut m = m?;
        let kind = catalog
            .family(m.family)
            .map_or(FamilyKind::Standard, |f| f.options.kind);
        if !(kind.is_aggregate() && matches!(m.kind, Kind::Put | Kind::Merge)) {
            writes.push(Write { m, value: None });
            continue;
        }
        let ts = *m.ts.get_or_insert(COUNTER_TS);
        let key = (m.table, m.family, m.row, m.qualifier, ts);
        // An HLL input's stored operand is the sketch of its element (D294); an exact sum's
        // or mean-variance put of an `f64` is the state of that one input (D298), so every
        // value a bucket holds is a state (inputs stay `f64` operands until a fold).
        let own = match (kind, m.kind) {
            (FamilyKind::Hll | FamilyKind::Bloom, Kind::Merge) => {
                // An element: an `i64`'s 8 bytes, or bytes behind their domain tag (D298).
                let h = if m.value.first() == Some(&(ValueTag::Bytes as u8)) {
                    pigeonhole_format::hll::hash_bytes(&m.value[1..])
                } else {
                    pigeonhole_format::hll::hash_i64(stored_i64(m.value))
                };
                let mut v = Vec::with_capacity(16);
                v.push(ValueTag::Bytes as u8);
                if kind == FamilyKind::Hll {
                    pigeonhole_format::hll::append_hashed(&mut v, h);
                } else {
                    let params = catalog
                        .family(m.family)
                        .and_then(|f| {
                            pigeonhole_format::bloom::BloomParams::parse(&f.options.kind_params)
                                .ok()
                        })
                        .ok_or_else(|| Error::Corruption("a bloom family's parameters".into()))?;
                    pigeonhole_format::bloom::append_element(&mut v, params, h);
                }
                Some(v)
            }
            (
                FamilyKind::SumF64
                | FamilyKind::MeanVar
                | FamilyKind::Histogram
                | FamilyKind::Quantiles,
                Kind::Put,
            ) if m.value.first() == Some(&(ValueTag::F64 as u8)) => {
                // The family's operator makes the one-input state (it holds the parameters).
                let op = catalog
                    .family(m.family)
                    .and_then(|f| f.merge_op.clone())
                    .expect("an aggregate family binds its built-in operator");
                let mut v = m.value.to_vec();
                op.finish(None, &mut v)
                    .expect("check_counter_write admitted the f64");
                Some(v)
            }
            _ => None,
        };
        if m.kind == Kind::Merge
            && let Some(&i) = latest.get(&key)
        {
            // The family's built-in operator combines them, as a read would (D298): this
            // newer operand onto the earlier operand, or onto the earlier put as its base.
            // Both were validated (`check_counter_write`).
            let op = catalog
                .family(m.family)
                .and_then(|f| f.merge_op.clone())
                .expect("an aggregate family binds its built-in operator");
            let w = &mut writes[i];
            let earlier = w.value.take().unwrap_or_else(|| w.m.value.to_vec());
            let mut acc = own.unwrap_or_else(|| m.value.to_vec());
            let combined = if w.m.kind == Kind::Put {
                op.finish(Some(&earlier), &mut acc)
            } else {
                // A combined operand goes to the WAL as one (D298: settled, never a set
                // fold's working form).
                op.merge(&mut acc, &earlier)
                    .and_then(|()| op.settle(&mut acc))
            };
            combined.map_err(|e| Error::InvalidArgument(e.to_string()))?;
            debug_assert_ne!(
                acc.first(),
                Some(&pigeonhole_format::value::TRANSIENT_TAG),
                "a working accumulator reached a commit"
            );
            w.value = Some(acc);
            continue;
        }
        latest.insert(key, writes.len());
        writes.push(Write { m, value: own });
    }
    for w in &writes {
        let m = &w.m;
        let value = w.value.as_deref().unwrap_or(m.value);
        out.push(m.table, m.family, m.kind, m.row, m.qualifier, m.ts, value)?;
    }
    Ok(out)
}

/// Refuses a file on a network filesystem, and on FUSE unless `allow_fuse` (D173, #299).
pub(crate) fn check_local(file: &FileRef, allow_fuse: bool) -> Result<()> {
    match file.locality()? {
        Locality::Local => Ok(()),
        Locality::Fuse if allow_fuse => Ok(()),
        _ => Err(Error::NetworkFilesystem),
    }
}

/// The `i64` in a stored counter value (`check_counter_write` admitted only those).
fn stored_i64(v: &[u8]) -> i64 {
    v.get(1..9)
        .and_then(|b| <[u8; 8]>::try_from(b).ok())
        .map_or(0, i64::from_le_bytes)
}

/// A put into a vector family, or of a vector (D303): a vector of the family's element type
/// and dimension, with components the format allows (finite, at most 2^56, a nonzero norm
/// under cosine), only ever into a vector family. That keeps tag 0x04 inside vector
/// families, whose creation set `incompat` bit 0. The public API refuses the same when a
/// write is built; this is the engine's gate.
fn check_vector_put(m: &Mutation<'_>, meta: &FamilyMeta, catalog: &Catalog) -> Result<()> {
    use pigeonhole_format::vector::Params;
    let refuse = |why: String| {
        Err(Error::InvalidArgument(format!(
            "{}: {why}",
            family_name(catalog, m.table, m.family)
        )))
    };
    if meta.options.kind != FamilyKind::Vector {
        return refuse("not a vector family: a vector goes only into a vector family".into());
    }
    let params = Params::parse(&meta.options.kind_params)
        .map_err(|e| Error::Corruption(format!("a vector family's parameters: {e}")))?;
    let Ok(pigeonhole_format::value::ValueRef::Vector(v)) =
        pigeonhole_format::value::decode_value(m.value)
    else {
        return refuse(format!(
            "a vector family takes vectors of {} {:?}, not this value",
            params.dim, params.element
        ));
    };
    if !params.accepts(&v) {
        return refuse(format!(
            "a vector family of {} {:?} takes no vector of {} {:?}",
            params.dim,
            params.element,
            v.dim(),
            v.element()
        ));
    }
    v.check_components(params.metric)
        .or_else(|e| refuse(e.to_string()))
}

/// A replica refuses local writes and catalog changes (D315 PR 3; simp724's R6).
#[cold]
fn replica_refusal() -> Error {
    Error::ReadOnly
}

/// A replica's state cell (D315 PR 3): its row and qualifier in [`REPLICA_TABLE`], at one
/// fixed timestamp in a family that keeps one version, so the newest apply's is the one read.
///
/// [`REPLICA_TABLE`]: pigeonhole_format::manifest::REPLICA_TABLE
const REPLICA_STATE_ROW: &[u8] = b"replication";
/// See [`REPLICA_STATE_ROW`].
const REPLICA_STATE_QUALIFIER: &[u8] = b"state";
/// See [`REPLICA_STATE_ROW`].
const REPLICA_STATE_TS: Timestamp = 1;
/// D338: a replicated prepare's inert row in the replica state table is this prefix and the
/// xid; its one cell, at [`REPLICA_STATE_TS`], holds the encoded participant shares (FORMAT
/// §8.2).
const REPLICA_PREPARED_PREFIX: &[u8] = b"prepared/";
/// See [`REPLICA_PREPARED_PREFIX`].
const REPLICA_PREPARED_QUALIFIER: &[u8] = b"shares";
/// D335 PR 4b (#2375): a share whose decided commit or abort the replica applied, as the row
/// `resolved/<applied_at, u64 BE><xid>`, with the time it was applied (micros since the
/// epoch, u64 LE) under qualifier `at`. Written in the commit that deletes its inert row.
const REPLICA_RESOLVED_PREFIX: &[u8] = b"resolved/";
/// See [`REPLICA_RESOLVED_PREFIX`].
const REPLICA_RESOLVED_QUALIFIER: &[u8] = b"at";
/// D335 PR 4b: the resolved rows are complete from this applied position up (u64 LE, under
/// the state qualifier): one past the highest swept.
const REPLICA_RESOLVED_FLOOR_ROW: &[u8] = b"resolved_complete_above";
/// D338: the replica state table's row a promote writes before it converts the inert
/// prepares (its cell at [`REPLICA_STATE_TS`], qualifier [`REPLICA_STATE_QUALIFIER`]): from
/// it, applies and decides are refused, and a writable open finishes the promote.
const REPLICA_PROMOTING_ROW: &[u8] = b"promoting";

/// Where a test stops the next `promote` on this thread, as a crash there would (D338's
/// crash tests, ICR 0149). Test hooks only.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromoteStop {
    /// After the `promoting` row, before any conversion.
    AfterMark,
    /// After the first share's conversion.
    AfterFirstConversion,
    /// After the rows' deletes, before the state table's drop.
    BeforeDrop,
}

#[cfg(feature = "test-hooks")]
thread_local! {
    static PROMOTE_STOP: std::cell::Cell<Option<PromoteStop>> = const { std::cell::Cell::new(None) };
}

/// Arms the next `promote` on this thread to stop at `at` (one shot). Test hooks only.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn stop_next_promote(at: PromoteStop) {
    PROMOTE_STOP.with(|s| s.set(Some(at)));
}

#[cfg(feature = "test-hooks")]
fn promote_stop(here: PromoteStop) -> Result<()> {
    if PROMOTE_STOP.with(|s| s.get()) == Some(here) {
        PROMOTE_STOP.with(|s| s.set(None));
        return Err(Error::InvalidArgument(format!(
            "injected: a promote stopped {here:?}"
        )));
    }
    Ok(())
}

/// A prepared share transferred to a replica that never got it (D335 PR 4b-2,
/// [`Engine::hold_transferred_prepares`]): its xid, the commit seqno its prepare reserved, and
/// each participant's share body. Not part of the stable API.
#[doc(hidden)]
pub type TransferredPrepare = (Vec<u8>, Seqno, Vec<Vec<u8>>);

/// What a replica holds ([`Engine::replica_holdings`], D335 PR 4b), from one snapshot. Not
/// part of the stable API.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaHoldings {
    /// The replica's state cell.
    pub state: Vec<u8>,
    /// Its inert prepares.
    pub held: Vec<HeldRow>,
    /// The shares whose decided commit or abort it applied, oldest `applied_at` first.
    pub resolved: Vec<ResolvedRow>,
    /// `resolved` is complete from this applied position up (0 before any sweep).
    pub complete_above: Seqno,
}

/// An inert prepare a replica holds (D338). Not part of the stable API.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldRow {
    /// The share's xid.
    pub xid: Vec<u8>,
    /// The seqno its prepare reserved for its commit.
    pub id: Seqno,
    /// Its encoded shares, as [`Engine::prepare_replicated`] takes them.
    pub shares: Vec<u8>,
}

/// A share whose decided commit or abort a replica applied (D335 PR 4b). Not part of the
/// stable API.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRow {
    /// The share's xid.
    pub xid: Vec<u8>,
    /// The replica's applied position after that apply.
    pub applied_at: Seqno,
    /// When it was applied, in micros since the epoch.
    pub micros: u64,
}

#[cfg(feature = "test-hooks")]
thread_local! {
    static HOLDINGS_HOOK: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

/// Runs `f` inside the next [`Engine::replica_holdings`] on this thread, once its snapshot is
/// taken and before it reads (one shot): an apply there must not show in its answer (D335
/// PR 4b, simp724's I3 finding on #2375). Test hooks only.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn during_next_replica_holdings(f: impl FnOnce() + 'static) {
    HOLDINGS_HOOK.with(|h| h.set(Some(Box::new(f))));
}

/// Encodes a replicated prepare's inert row's value (D338, ICR 0149): the seqno its prepare
/// reserved for its commit (u64, D335 PR 4b, #2375), then a u32 count, then each share as a
/// u32 length and its bytes, little-endian. Not part of the stable API.
#[doc(hidden)]
pub fn encode_prepared_row(id: Seqno, shares: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::with_capacity(12 + shares.iter().map(|s| 4 + s.len()).sum::<usize>());
    out.extend_from_slice(&id.to_le_bytes());
    out.extend_from_slice(&(shares.len() as u32).to_le_bytes());
    for s in shares {
        out.extend_from_slice(&(s.len() as u32).to_le_bytes());
        out.extend_from_slice(s);
    }
    out
}

/// An inert row's value ([`encode_prepared_row`]) split into its reserved seqno and its
/// encoded shares ([`decode_prepared_shares`]'s input).
fn split_prepared_row(value: &[u8]) -> Result<(Seqno, &[u8])> {
    let (id, rest) = value
        .split_first_chunk::<8>()
        .ok_or_else(|| Error::Corruption("a replicated prepare's inert row".to_owned()))?;
    Ok((u64::from_le_bytes(*id), rest))
}

/// [`encode_prepared_row`]'s shares back, from the part after its seqno (a
/// [`HeldRow::shares`]). Not part of the stable API.
#[doc(hidden)]
pub fn decode_prepared_shares(mut bytes: &[u8]) -> Result<Vec<Vec<u8>>> {
    let bad = || Error::Corruption("a replicated prepare's inert row".to_owned());
    let u32_of = |b: &mut &[u8]| -> Result<usize> {
        let (h, t) = b.split_first_chunk::<4>().ok_or_else(bad)?;
        *b = t;
        Ok(u32::from_le_bytes(*h) as usize)
    };
    let n = u32_of(&mut bytes)?;
    let mut shares = Vec::with_capacity(n.min(1 << 10));
    for _ in 0..n {
        let len = u32_of(&mut bytes)?;
        let (s, t) = bytes.split_at_checked(len).ok_or_else(bad)?;
        shares.push(s.to_vec());
        bytes = t;
    }
    if !bytes.is_empty() || shares.is_empty() {
        return Err(bad());
    }
    Ok(shares)
}

/// Appends `xid`'s inert prepared row to `batch` (D338): a put of `shares`, or with `None`
/// its delete.
fn push_prepared_row(batch: &mut WriteBatch, xid: &[u8], shares: Option<&[u8]>) -> Result<()> {
    let mut row = Vec::with_capacity(REPLICA_PREPARED_PREFIX.len() + xid.len());
    row.extend_from_slice(REPLICA_PREPARED_PREFIX);
    row.extend_from_slice(xid);
    let (kind, stored) = match shares {
        Some(s) => {
            let mut stored = Vec::with_capacity(1 + s.len());
            stored.push(pigeonhole_format::value::ValueTag::Bytes as u8);
            stored.extend_from_slice(s);
            (Kind::Put, stored)
        }
        None => (Kind::CellDelete, Vec::new()),
    };
    batch.push_logged(
        pigeonhole_format::manifest::REPLICA_TABLE,
        pigeonhole_format::manifest::REPLICA_FAMILY,
        kind,
        &row,
        REPLICA_PREPARED_QUALIFIER,
        REPLICA_STATE_TS,
        &stored,
    )
}

/// Routes a replica's batch of a primary's logged mutations (D315 PR 3,
/// [`WriteBatch::push_logged`]): each family must exist in its table here, with its merge
/// operator registered for a merge; nothing is converted, prepared or checked as a new write
/// would be, since the primary did that before it logged them. Out of line: `route` calls it
/// only for such a batch.
#[inline(never)]
fn route_logged(batch: WriteBatch, view: &View) -> Result<(BatchBuilder, Shards)> {
    let mut shards = Shards::new();
    check_logged(&batch.builder, view, &mut shards)?;
    Ok((batch.builder, shards))
}

/// [`append_logged`], out of `route`'s line (perf2 on #2235: the common commit has none).
#[cold]
#[inline(never)]
fn with_logged(
    mut out: BatchBuilder,
    logged: &BatchBuilder,
    view: &View,
    mut shards: Shards,
) -> Result<(BatchBuilder, Shards)> {
    append_logged(&mut out, logged, view, &mut shards)?;
    Ok((out, shards))
}

/// Appends `logged`'s changes to the routed `out` as they are (D336,
/// [`WriteBatch::push_logged_beside`]), checked as a logged batch's, their shards added.
fn append_logged(
    out: &mut BatchBuilder,
    logged: &BatchBuilder,
    view: &View,
    shards: &mut Shards,
) -> Result<()> {
    check_logged(logged, view, shards)?;
    for m in logged.batch().iter() {
        let m = m?;
        out.push(m.table, m.family, m.kind, m.row, m.qualifier, m.ts, m.value)?;
    }
    Ok(())
}

/// Checks logged changes as a logged batch's are routed (each family in its table, a merge's
/// operator known, the table's tablets there), adding their shards to `shards`.
fn check_logged(builder: &BatchBuilder, view: &View, shards: &mut Shards) -> Result<()> {
    let catalog = &view.catalog;
    for m in builder.batch().iter() {
        let m = m?;
        let Some(meta) = catalog.family(m.family) else {
            return Err(Error::FamilyNotFound(format!("family {}", m.family.0)));
        };
        if meta.table != m.table {
            return Err(Error::FamilyNotFound(format!(
                "family {} is not in table {}",
                m.family.0, m.table.0
            )));
        }
        if m.kind == Kind::Merge && meta.merge == MergeKind::Unknown {
            return Err(Error::UnknownMergeOperator(
                meta.options.merge_operator.clone(),
            ));
        }
        let Some((_, shard)) = view.tablets().route(m.table, m.row) else {
            return Err(Error::TableNotFound(format!("table {}", m.table.0)));
        };
        if !shards.contains(&shard) {
            shards.push(shard);
        }
    }
    Ok(())
}

/// The ids reserved for a replica's own state (D315 PR 3; simp724's R1): never allocated (the
/// counters count up from 1 and never reach them), never applied from a primary.
pub(crate) fn is_reserved_table(table: TableId) -> bool {
    table == pigeonhole_format::manifest::REPLICA_TABLE
}

/// See [`is_reserved_table`].
fn is_reserved_family(family: FamilyId) -> bool {
    family == pigeonhole_format::manifest::REPLICA_FAMILY
}

/// A table name the engine keeps for itself (D315 PR 3): refused at creation, not found by
/// name.
fn is_reserved_name(name: &str) -> bool {
    name.starts_with(pigeonhole_format::manifest::RESERVED_PREFIX)
}

fn check_merge_operator(options: &FamilyOptions, registry: &MergeRegistry) -> Result<()> {
    let name = options.merge_operator.as_str();
    if let Some(op) = crate::catalog::aggregate_operator(options.kind)
        && name != op
    {
        return Err(Error::InvalidArgument(format!(
            "a {} family folds i64s with {op}, not {name:?}",
            kind_name(options.kind)
        )));
    }
    // The min and max operators belong to their kinds (D294): a standard family naming one
    // would fold across timestamps with no feature bit, so 1.0.x would open it and fail its
    // reads instead of refusing the file (perf287's S1 on #1194). `pigeonhole.i64_add` keeps
    // its 0.1.0 meaning on a standard family (D41).
    if options.kind == FamilyKind::Standard
        && let Some(kind) = crate::catalog::builtin_kind(name)
        && kind != FamilyKind::Counter
    {
        return Err(Error::InvalidArgument(format!(
            "{name} is the operator of a {} family: create it with that kind",
            kind_name(kind)
        )));
    }
    // `kind_params` (D298): only the tags the kind defines (a histogram's bounds, a quantile
    // sketch's mantissa bits and bucket limit), with values in range.
    if !options.kind_params.is_empty() {
        let defined = crate::catalog::kind_param_tags(options.kind);
        let entries = pigeonhole_format::kind_params::parse(&options.kind_params)
            .map_err(|_| Error::InvalidArgument("kind_params is not a canonical list".into()))?;
        if let Some((tag, _)) = entries.iter().find(|(t, _)| !defined.contains(t)) {
            return Err(Error::InvalidArgument(format!(
                "a {} family takes no parameter tag {tag}",
                kind_name(options.kind)
            )));
        }
    }
    crate::catalog::builtin_operator(options).map_err(|why| {
        Error::InvalidArgument(format!(
            "a {} family's parameters: {why}",
            kind_name(options.kind)
        ))
    })?;
    // A vector family takes puts of its vectors only (D303): no operator, so no merge can
    // fold its values.
    if options.kind == FamilyKind::Vector && !options.merge_operator.is_empty() {
        return Err(Error::InvalidArgument(format!(
            "a vector family takes no merge operator, not {:?}",
            options.merge_operator
        )));
    }
    // An HLL family's sketches, and an exact sum's or mean-variance state, are never
    // separated into blob files (D294, D298): a payload longer than the threshold is, so the
    // threshold must reach the largest one (3076, 274 or 821 bytes).
    let largest = match options.kind {
        FamilyKind::Hll => Some((
            "an hll family keeps its sketches",
            pigeonhole_format::hll::MAX_LEN,
        )),
        FamilyKind::SumF64 => Some((
            "a sum_f64 family keeps its states",
            pigeonhole_format::exact::SUM_MAX_LEN,
        )),
        FamilyKind::MeanVar => Some((
            "a mean_var family keeps its states",
            pigeonhole_format::exact::MEAN_VAR_MAX_LEN,
        )),
        _ => None,
    };
    if let Some((what, largest)) = largest
        && u64::from(options.blob_threshold) < largest as u64
    {
        return Err(Error::InvalidArgument(format!(
            "{what} inline: blob_threshold must be at least {largest}, not {}",
            options.blob_threshold
        )));
    }
    if name.is_empty() || registry.get(name).is_some() {
        Ok(())
    } else {
        Err(Error::UnknownMergeOperator(name.to_owned()))
    }
}

/// What [`Engine::open_application_owned_with`] hands the application (D284).
#[derive(Debug)]
#[non_exhaustive]
pub struct AppOwned {
    /// The engine.
    pub engine: Arc<Engine>,
    /// One per shard, in shard order: drive each from a thread you own.
    pub shards: Vec<EngineShard>,
    /// The background workers (`EngineOptions::background_workers` of them): drive each
    /// from a thread you own too, or flush and compaction wait for the shards to take them
    /// back.
    pub workers: Vec<BackgroundWorker>,
}

/// One application-owned background worker (D284): runs flushes and compactions the shards
/// hand off. Drive it like an [`EngineShard`]: call [`run_once`](Self::run_once) until it
/// returns `false`, then [`wait`](Self::wait) (or wait for the
/// [`set_wakeup`](Self::set_wakeup) callback or [`next_deadline`](Self::next_deadline)).
/// Each slice runs its I/O inline on the calling thread, so the thread may stop driving it at
/// any time: the engine's close and a shard waiting for memtable room take its work back.
/// After the close, [`closed`](Self::closed) is `true` and it can be dropped; dropping it
/// earlier hands what it holds back to the shards.
#[derive(Debug)]
pub struct BackgroundWorker {
    driver: PoolDriver,
    engine: Arc<Inner>,
}

impl BackgroundWorker {
    fn forked(&self) -> bool {
        pigeonhole_io::sys::process_id() != self.engine.opened_in
    }

    /// Runs the worker's tasks until `deadline_nanos` (VFS monotonic clock) or until none is
    /// runnable. Returns whether work remains. Does nothing once the engine closed, and in a
    /// forked child (#901).
    pub fn run_once(&mut self, deadline_nanos: u64) -> bool {
        if self.forked() {
            return false;
        }
        self.driver.run_once(deadline_nanos)
    }

    /// Waits until the worker has work again, the next deadline, or `timeout`. It may return
    /// early: loop on [`run_once`](Self::run_once).
    pub fn wait(&mut self, timeout: std::time::Duration) {
        if !self.forked() {
            self.driver.wait(timeout);
        }
    }

    /// A waker that ends this worker's [`wait`](Self::wait) from any thread.
    pub fn waker(&self) -> std::task::Waker {
        self.driver.waker()
    }

    /// Registers a callback for when the worker has work again (called once right away).
    pub fn set_wakeup(&mut self, wake: Box<dyn Fn() + Send + Sync>) {
        self.driver.set_wakeup(wake);
    }

    /// The earliest deadline (VFS monotonic clock) of a task sleeping on this worker.
    pub fn next_deadline(&self) -> Option<u64> {
        if self.forked() {
            return None;
        }
        self.driver.next_deadline()
    }

    /// Whether the engine closed the workers: nothing more to run, drop it.
    pub fn closed(&self) -> bool {
        self.driver.closed()
    }
}

/// One shard in application-owned mode. Move it to the thread that should run it.
///
/// ```no_run
/// use pigeonhole_engine::{Engine, EngineOptions};
/// use pigeonhole_io::sim::SimVfs;
///
/// # fn main() -> pigeonhole_engine::Result<()> {
/// let mut options = EngineOptions::new(SimVfs::new(1));
/// options.create_if_missing = true;
/// options.shards = 1;
/// let (db, mut shards) = Engine::open_application_owned("/db/data.phdb".as_ref(), options)?;
/// // The application's event loop drives each shard from its own core thread.
/// while shards[0].run_once(u64::MAX) {}
/// db.close()?;
/// // This thread drives the shard, so `close` cannot wait: drive it until it has closed.
/// while shards[0].closed().is_none() {
///     shards[0].run_once(u64::MAX);
/// }
/// assert!(shards[0].closed().unwrap().is_ok());
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct EngineShard {
    driver: Option<ShardDriver<ShardState>>,
    engine: Arc<Inner>,
}

impl EngineShard {
    /// In a forked child (#901): the shard is the parent's, and every driving method does
    /// nothing (`run_once` returns `false`).
    fn forked(&self) -> bool {
        pigeonhole_io::sys::process_id() != self.engine.opened_in
    }

    /// Shard index.
    pub fn index(&self) -> u16 {
        self.driver.as_ref().map_or(0, |d| d.shard().0)
    }

    /// Runs queued writes, the group commit, and background work until `deadline_nanos`.
    /// Returns whether work remains. Work blocked on I/O in flight does not count: the
    /// wakeup fires when it completes.
    ///
    /// A turn that resolved a commit (or another future) the application polls with this
    /// shard's [`waker`](Self::waker) returns once its queued work is done, before the
    /// background work, so the caller sees the result sooner; the background work runs on the
    /// next call, and at the latest every ninth (D237).
    ///
    /// The calling thread counts as this shard's driver from now on (until another thread
    /// runs it or it is dropped), so its blocking calls fail rather than deadlock (see
    /// [`Engine::open_application_owned`]). Until a thread first runs the shard, nobody
    /// counts as its driver: a thread holding a shard it has not run yet is not protected,
    /// and must not block on a commit (run the shard first).
    pub fn run_once(&mut self, deadline_nanos: u64) -> bool {
        // A forked child's copy runs nothing: its state machine would append to the
        // parent's log and apply into the parent's arenas (#901, perf287's M1).
        if self.forked() {
            return false;
        }
        let Some(d) = self.driver.as_mut() else {
            return false;
        };
        self.engine.shared.drivers.enter(usize::from(d.shard().0));
        d.run_once(deadline_nanos)
    }

    /// Caller-runs' sim seam (#1176): one committing client's turn of this shard, the same
    /// turn an engine-owned client runs, for a seeded harness to reach that path on one
    /// thread (`PIGEONHOLE_CALLER_TURNS`). Returns whether it handled a message (test hook).
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn run_caller_turn(&mut self) -> bool {
        if self.forked() {
            return false;
        }
        let Some(d) = self.driver.as_mut() else {
            return false;
        };
        d.run_caller_turn()
    }

    /// Whether this shard's WAL segment header is held back behind its predecessor's sync
    /// (an inspection helper for tests, D310 PR 4: a change feed polled in that window must
    /// wait for the segment, not take the stream's readable end for its head).
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn wal_header_held(&mut self) -> bool {
        self.driver
            .as_mut()
            .is_some_and(|d| d.with_handler(|s, _| s.wal.as_ref().is_some_and(|w| w.header_held())))
    }

    /// How many messages this shard has handled and background slices it has run, in all
    /// (`ShardDriver::work_count`): for tests that drive shards by hand and run them until
    /// nothing is queued and nothing remains (a pass in which no `run_once` returned `true`
    /// and no count moved). 0 in a forked child.
    #[doc(hidden)]
    pub fn work_count(&self) -> u64 {
        self.driver.as_ref().map_or(0, |d| d.work_count())
    }

    /// Before handing this shard to another thread: drives it until the calling thread has
    /// none of its I/O in flight (#492, ICR 0029). With io_uring in application-owned mode
    /// each driving thread has its own ring, and only that thread can complete what was
    /// submitted to it: a shard moved with I/O still on the old thread's ring waits on it
    /// for ever once that thread stops running turns. Call it on the old thread, then move
    /// the shard. A no-op on the pread and synchronous backends (no per-thread rings), and
    /// in engine-owned mode (shards never move). Debug builds panic when a shard turns up on
    /// another thread with I/O left on the old one unreleased.
    pub fn release(&mut self) {
        if self.forked() {
            return;
        }
        if let Some(d) = self.driver.as_mut() {
            d.release();
        }
    }

    /// The outcome of the database's close once it has finished (every shard closed and
    /// the last one recorded the clean close), or `None` before. After [`Engine::close`],
    /// keep driving the shard until this is `Some`, then drop it. Every shard reports the
    /// same outcome; an `Err` means the close was not clean or failed (the next open
    /// replays the WAL).
    pub fn closed(&self) -> Option<Result<()>> {
        if self.forked() {
            return None;
        }
        self.engine
            .shared
            .close
            .outcome(|r| r.as_ref().copied().map_err(Error::duplicate))
    }

    /// Waits until this shard has work again (#553, ICR 0035): a commit or message arrives,
    /// a [`waker`](EngineShard::waker) fires, the calling thread's own I/O completes, the
    /// next background deadline passes, or `timeout` passes. Call it after
    /// [`run_once`](EngineShard::run_once) returns `false`, on the thread that runs the
    /// shard. It may return early: loop on `run_once`. It needs no completion fd: with
    /// io_uring it waits in the thread's ring while its own I/O is in flight.
    pub fn wait(&mut self, timeout: std::time::Duration) {
        if self.forked() {
            return;
        }
        if let Some(d) = self.driver.as_mut() {
            d.wait(timeout);
        }
    }

    /// A waker that ends this shard's [`wait`](EngineShard::wait) from any thread, for
    /// futures the driving thread polls itself (a commit's future, resolved on another
    /// shard's thread).
    pub fn waker(&self) -> std::task::Waker {
        if self.forked() {
            return std::task::Waker::noop().clone();
        }
        self.driver
            .as_ref()
            .map_or_else(|| std::task::Waker::noop().clone(), |d| d.waker())
    }

    /// The earliest deadline (VFS `monotonic_nanos`) of background work sleeping on this
    /// shard (a write stall's refill, a wait for arena room's timeout, a failed compaction's
    /// backoff), or `None`. After [`run_once`](EngineShard::run_once) returns `false`, call
    /// it again when the wakeup fires or this deadline passes, whichever comes first.
    pub fn next_deadline(&self) -> Option<u64> {
        if self.forked() {
            return None;
        }
        self.driver.as_ref().and_then(ShardDriver::next_deadline)
    }

    /// Registers a callback the engine calls when work arrives for this shard.
    pub fn set_wakeup(&mut self, wake: Box<dyn Fn() + Send + Sync>) {
        if self.forked() {
            return;
        }
        if let Some(d) = self.driver.as_mut() {
            d.set_wakeup(wake);
        }
    }
}

impl Drop for EngineShard {
    fn drop(&mut self) {
        // As `Engine`'s drop: a forked child's copy shuts nothing down (#901).
        if pigeonhole_io::sys::process_id() != self.engine.opened_in {
            std::mem::forget(self.driver.take());
            return;
        }
        if let Some(driver) = self.driver.take() {
            self.engine
                .shared
                .drivers
                .dropped(usize::from(driver.shard().0));
            let mut state = driver.shutdown();
            state.abandon(&self.engine.shared);
        }
    }
}

/// The error for a shard thread that panicked (issue #135).
fn shard_panicked(panic: &(dyn std::any::Any + Send)) -> Error {
    let msg = panic
        .downcast_ref::<&str>()
        .map(|s| (*s).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_owned());
    crate::error::io_other("shard thread panicked", msg)
}

/// With `direct`, opens `path` again for direct I/O (#403) as the pager's handle for SST and
/// blob extents. A file system that refuses direct I/O keeps the buffered handle.
fn open_data_file(
    vfs: &pigeonhole_io::VfsRef,
    path: &Path,
    pager: &Pager,
    direct: bool,
    write: bool,
) -> Result<()> {
    if !direct {
        return Ok(());
    }
    let mut opts = OpenOptions::read();
    opts.write = write;
    opts.direct = true;
    match vfs.open(path, opts) {
        Ok(f) => {
            pager.set_data_file(f);
            Ok(())
        }
        Err(e) if e.kind == ErrorKind::Unsupported => {
            crate::shard::trace!("direct I/O unavailable here ({e}); SSTs stay buffered");
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}

impl Shared {
    /// What the writer's open and a reader process's build alike, as a reader process has
    /// it: no row cache, no shard state, no lock file. The writer's open replaces its own
    /// fields with struct update syntax.
    #[allow(clippy::too_many_arguments)]
    fn base(
        vfs: &VfsRef,
        shm: &ShmRegion,
        shards: usize,
        view: Arc<View>,
        pager: &Arc<Pager>,
        cache: &Arc<BlockCache>,
        options: &EngineOptions,
        view_capacity: usize,
        identity: pigeonhole_io::FileIdentity,
        path: &Path,
    ) -> Self {
        Shared {
            vfs: Arc::clone(vfs),
            clock_vfs: Arc::clone(vfs),
            shm: shm.clone(),
            reader_reclaim_at: AtomicU64::new(0),
            reader_slots_reclaimed: AtomicU64::new(0),
            shards,
            view: ArcSwap::new(view),
            async_sync_reads: AtomicU64::new(0),
            feed_external_holds: AtomicU64::new(0),
            feed_external_evictions: AtomicU64::new(0),
            commit_parks: AtomicU64::new(0),
            view_lock: Mutex::new(0),
            view_record: Mutex::default(),
            manifest: Mutex::new(ManifestWriter::new(Arc::clone(pager))),
            manifest_queue: Default::default(),
            manifest_busy: AtomicBool::new(false),
            pager: Arc::clone(pager),
            punch: options.punch_freed.then(|| {
                crate::punch::Punch::new(
                    options.punch_tuning.unwrap_or_default(),
                    options.memtable_budget,
                    shards,
                )
            }),
            cache: Arc::clone(cache),
            row_cache: None,
            row_epochs: None,
            sst_ids: Arc::new(AtomicU64::new(0)),
            blob_ids: Arc::new(AtomicU32::new(0)),
            live_views: Arc::new(LiveViews::default()),
            live_seqnos: Arc::new(LiveSeqnos::default()),
            flushed_roots: Default::default(),
            busy_ssts: Mutex::new(HashSet::new()),
            large: Default::default(),
            large_open: AtomicUsize::new(0),
            view_versions: Mutex::new(BTreeMap::new()),
            #[cfg(feature = "test-hooks")]
            hooks: Default::default(),
            picker: options.compaction.clone(),
            write_stall_timeout_nanos: options.write_stall_timeout_nanos,
            compaction_backoff_nanos: options.compaction_backoff_nanos.max(1),
            flush_backoff_nanos: options.flush_backoff_nanos.max(1),
            commit_spin_nanos: options.commit_spin_nanos,
            tail_index: false,
            // The writer's open fills it as its last step (`held`).
            locks: Mutex::new(None),
            keep_locks: AtomicBool::new(false),
            external_flagged: AtomicBool::new(false),
            silent_flagged: AtomicBool::new(
                pager.features().incompat & pigeonhole_format::wal::INCOMPAT_FEED_SILENT != 0,
            ),
            external: Arc::new(crate::external_registry::ExternalRegistry::new(
                options.in_doubt_limits,
            )),
            arena_discard: AtomicU8::new(crate::shard::ARENAS_PENDING),
            close_done: AtomicBool::new(false),
            application_owned: false,
            no_writes: true,
            lock_file: None,
            opened_in: pigeonhole_io::sys::process_id(),
            default_durability: AtomicU8::new(options.durability as u8),
            closed: AtomicBool::new(false),
            closing: AtomicBool::new(false),
            pager_poisoned: AtomicBool::new(false),
            failure: Default::default(),
            close: CloseState::new(0),
            metrics: Vec::new(),
            clock: Default::default(),
            flushed_through: Vec::new(),
            loads: Vec::new(),
            tablet_loads: Vec::new(),
            io: Arc::default(),
            balance: BalanceConfig::default(),
            view_capacity,
            tablet_epoch: AtomicU64::new(0),
            full_compactions: AtomicUsize::new(0),
            pack_k: AtomicUsize::new(0),
            pack_target: AtomicUsize::new(0),
            waiters: WatermarkWaiters::new(shards),
            durable_waiters: WatermarkWaiters::new(shards),
            visibility: VisibilityCounts::default(),
            shard_died: AtomicBool::new(false),
            manifest_flight: Default::default(),
            drivers: Default::default(),
            memtable_freeze_bytes: options.memtable_freeze_bytes.max(1),
            wal_pin_bytes: 0,
            feed: None,
            submitters: std::sync::OnceLock::new(),
            callers: std::sync::OnceLock::new(),
            wal_io: (0..shards).map(|_| std::sync::OnceLock::new()).collect(),
            shm_dir: options.shm_dir.clone(),
            identity,
            path: path.to_path_buf(),
        }
    }
}

impl View {
    /// The view an open starts from, before the first publish: no tablets, an empty catalog,
    /// empty memtables for each of `shards` and no SSTs.
    fn empty(
        manifest_version: u64,
        shards: usize,
        registry: &Arc<MergeRegistry>,
        pager: &Pager,
        cache: &Arc<BlockCache>,
    ) -> Arc<View> {
        Arc::new(View {
            version: 0,
            manifest_version,
            tablets: Arc::new(TabletMap::default()),
            catalog: Arc::new(Catalog::with_registry(Arc::clone(registry))),
            mems: (0..shards)
                .map(|_| Arc::new(ShardMems::default()))
                .collect(),
            ssts: Arc::new(SstSet::empty(pager.data_file().clone(), Arc::clone(cache))),
            _pin: None,
            released: false,
        })
    }
}

/// One counter cell a returning commit incremented, after the commit (D314).
#[derive(Debug)]
#[non_exhaustive]
pub struct Returned {
    /// Its family.
    pub family: FamilyId,
    /// Its qualifier.
    pub qualifier: Vec<u8>,
    /// Its timestamp: 0 for a plain counter (`incr`), else its bucket's.
    pub ts: Timestamp,
    /// Its value after the commit (`None`: absent, as a bucket past its TTL is), or the error
    /// that kept the shard from reading it once the commit had applied.
    pub value: Result<Option<i64>>,
}

/// One column a returning commit asked for, as it was just before the commit (D314
/// amendment 1).
#[derive(Debug)]
#[non_exhaustive]
pub struct Previous {
    /// Its family.
    pub family: FamilyId,
    /// Its qualifier.
    pub qualifier: Vec<u8>,
    /// Its newest visible version just before the commit (`None`: none, as after a delete
    /// or past the family's TTL at the commit's timestamp), or the error that kept the shard
    /// from reading it once the commit had applied.
    pub value: Result<Option<crate::read::CellData>>,
}

/// A returning check's outcome (D314 amendment 2): whether its condition held, and the
/// row's state either way.
#[derive(Debug)]
#[non_exhaustive]
pub struct CheckReturned {
    /// Whether the condition held and the batch applied.
    pub applied: bool,
    /// The commit, when it applied.
    pub info: Option<CommitInfo>,
    /// When it applied: the counters it incremented, as [`Engine::commit_returning`] returns.
    pub cells: Vec<Returned>,
    /// When it applied: each `previous_of` column as it was just before the commit.
    pub previous: Vec<Previous>,
    /// Each `current_of` column, the condition's own first: as of the commit when it
    /// applied, as the condition saw it otherwise.
    pub current: Vec<Previous>,
}

/// A submitted [`Engine::submit_check_and_mutate_returning`].
#[derive(Debug)]
pub struct PendingCheckReturning {
    pending: PendingCheck,
    out: crate::shard::CheckSlot,
}

impl PendingCheckReturning {
    /// Waits for the check, as [`PendingCheck::wait`] does.
    pub fn wait(self) -> Result<CheckReturned> {
        let (applied, info) = self.pending.wait()?;
        Ok(check_returned(&self.out, applied, info))
    }
}

impl std::future::Future for PendingCheckReturning {
    type Output = Result<CheckReturned>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        match std::pin::Pin::new(&mut this.pending).poll(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(r) => std::task::Poll::Ready(
                r.map(|(applied, info)| check_returned(&this.out, applied, info)),
            ),
        }
    }
}

/// A check's notifier: whether it applied, and its commit when it did.
type CheckNotifier = pigeonhole_runtime::Notifier<Result<(bool, Option<CommitInfo>)>>;

/// The reply a returning check's shard fills `out` for (D314 amendment 2).
fn check_reply(out: &crate::shard::CheckSlot) -> impl FnOnce(CheckNotifier) -> Reply + use<> {
    let out = Arc::clone(out);
    move |notifier| Reply::CheckReturning(Box::new(crate::shard::CheckReturning { notifier, out }))
}

/// What the shard left in a returning check's slot (set before its reply).
fn check_returned(
    out: &crate::shard::CheckSlot,
    applied: bool,
    info: Option<CommitInfo>,
) -> CheckReturned {
    let mut out = out.lock().unwrap_or_else(PoisonError::into_inner);
    CheckReturned {
        applied,
        info,
        cells: out.cells.take().unwrap_or_default(),
        previous: std::mem::take(&mut out.previous),
        current: std::mem::take(&mut out.current),
    }
}

/// A returning commit's batch touches one row (D314; simp724's B1 on #1453): the shard
/// returns its cells by family, qualifier and timestamp, which say nothing of the row.
#[inline(always)]
fn one_row(batch: &WriteBatch) -> Result<()> {
    let mut first: Option<(TableId, &[u8])> = None;
    let rows = batch
        .builder
        .batch()
        .iter()
        .flatten()
        .map(|m| (m.table, m.row))
        .chain(
            batch
                .row_deletes
                .iter()
                .map(|d| (d.table, d.row.as_slice())),
        );
    for (t, r) in rows {
        match first {
            None => first = Some((t, r)),
            Some((ft, fr)) if ft == t && fr == r => {}
            Some(_) => {
                return Err(Error::InvalidArgument(
                    "a returning commit touches one row".to_owned(),
                ));
            }
        }
    }
    Ok(())
}

/// The table of the one row `batch` touches (`None` for an empty batch). Out of line, and
/// apart from [`one_row`], so plain returning commits keep `one_row` inlined (#1517).
#[cold]
fn row_table(batch: &WriteBatch) -> Option<TableId> {
    batch
        .builder
        .batch()
        .iter()
        .flatten()
        .map(|m| m.table)
        .next()
        .or_else(|| batch.row_deletes.first().map(|d| d.table))
}

/// The counter cells the shard left in `out`, leaving its previous values for
/// [`PendingReturning::take_previous`].
fn returned_cells(out: &crate::shard::ReturnSlot) -> Vec<Returned> {
    out.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .cells
        .take()
        .unwrap_or_default()
}

/// The previous values the shard left in `out` (set before the commit's reply, which
/// orders it); empty for a commit that asked for none.
fn taken_previous(out: &crate::shard::ReturnSlot) -> Vec<Previous> {
    out.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .previous
        .take()
        .map(|p| p.values)
        .unwrap_or_default()
}

/// A submitted [`Engine::submit_returning`]: resolves to the commit and its values.
#[derive(Debug)]
pub struct PendingReturning {
    pending: PendingCommit,
    out: crate::shard::ReturnSlot,
    /// Whether the commit asked for previous values (so `take_previous` without them
    /// takes no lock).
    asked: bool,
}

impl PendingReturning {
    /// Waits for the commit, as [`PendingCommit::wait`] does.
    pub fn wait(self) -> Result<(CommitInfo, Vec<Returned>)> {
        let info = self.pending.wait()?;
        Ok((info, returned_cells(&self.out)))
    }

    /// The previous values a [`Engine::submit_returning_previous`] asked for, once it has
    /// resolved (empty before, and after the first call).
    pub fn take_previous(&mut self) -> Vec<Previous> {
        if !self.asked {
            return Vec::new();
        }
        taken_previous(&self.out)
    }
}

impl std::future::Future for PendingReturning {
    type Output = Result<(CommitInfo, Vec<Returned>)>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = &mut *self;
        match std::pin::Pin::new(&mut this.pending).poll(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(r) => {
                std::task::Poll::Ready(r.map(|info| (info, returned_cells(&this.out))))
            }
        }
    }
}

/// A read hold's requests in flight (#2059, [`Inner::submit_hold_reads`]): the hold's token,
/// each asked shard with its answer to come (`None` once answered), the shards that hold it,
/// and the refusal so far. A conflict wins over another shard's transient refusal, since
/// retrying can't help.
#[derive(Debug)]
pub(crate) struct HoldSubmission {
    pub(crate) token: u64,
    pub(crate) waiting: Vec<(ShardId, Option<Waiter<Result<()>>>)>,
    pub(crate) held: Vec<ShardId>,
    pub(crate) failed: Option<Error>,
}

impl HoldSubmission {
    /// Notes `shard`'s answer (`None`: its notifier went unanswered, a closing shard).
    pub(crate) fn answered(&mut self, shard: ShardId, answer: Option<Result<()>>) {
        match answer {
            Some(Ok(())) => self.held.push(shard),
            Some(Err(e)) => {
                if !matches!(self.failed, Some(Error::Conflict)) {
                    self.failed = Some(e);
                }
            }
            None => {
                self.failed.get_or_insert(Error::Closed);
            }
        }
    }

    /// Every shard asked: the ones answered and the ones still to answer.
    pub(crate) fn asked(&self) -> Vec<ShardId> {
        self.waiting.iter().map(|(s, _)| *s).collect()
    }
}
