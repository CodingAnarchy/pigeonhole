//! The per-shard state and the shard loop body: the group commit on the shard's WAL stream,
//! memtable application with same-commit collapse (D34), the two-phase commit protocol for
//! cross-shard batches, freezing and flushing, WAL checkpoints (D24), compaction scheduling,
//! write stalls, and the close handshake.
//!
//! One `ShardState` per shard, owned by its thread (or its `EngineShard` driver). Shards
//! share nothing mutable except the documented queues, the shared-memory watermarks and the
//! engine-wide [`Shared`] state (lock-free view publication behind a publish mutex, the
//! manifest queue, and the registries flush and compaction consult).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Poll, Waker};

use arc_swap::ArcSwap;
use pigeonhole_cache::BlockCache;
use pigeonhole_compaction::{
    CompactionPicker, Levels, MergingCursor, PickerOptions, ResolveOptions,
};
use pigeonhole_format::hash::{FastBuildHasher, FastMap, FastSet};
use pigeonhole_format::key::{
    MARKER_QUALIFIER, SUFFIX_LEN, compare, encode_column_prefix, encode_key_after_row,
    encode_marker_after_row, encode_marker_prefix, encode_row_prefix, split_suffix,
};
use pigeonhole_format::manifest::{CompactionStyle, Edit};
use pigeonhole_format::scan::ScanFilter;
use pigeonhole_format::wal::{BatchBuilder, BatchRef, StreamList, WalRecord};
use pigeonhole_format::{
    Cursor, Durability, FamilyId, Kind, Lsn, ManifestVersion, Seqno, SstId, StreamId, TableId,
    TabletId, Timestamp,
};
use pigeonhole_io::{ErrorKind, VfsRef};
use pigeonhole_memtable::{ArenaRegion, Memtable, MemtableReader, Retired, ShardArena};
use pigeonhole_pager::Pager;
use pigeonhole_runtime::{
    Notifier, ShardContext, ShardHandler, ShardId, Submitter, Task, TaskPoll, TaskWaker,
};
use pigeonhole_shm::{Presence, ShmRegion, WriterLock};
use pigeonhole_wal::{CommitTicket, SpareSegments, Wal};

mod tablets;
pub(crate) use tablets::shared_bytes;

use tablets::{ActiveOp, TabletLoad};
pub(crate) use tablets::{BalanceConfig, COLD_PASSES, LoadSlot, TabletOpKind, split_by_shard};

use crate::catalog::{Catalog, FamilyMeta, MergeKind};
use crate::compact::{self, CompactionRecord, CompactionWork};
use crate::flush::{FlushItem, FlushTask, FlushedItem};
use crate::manifest::{self, ManifestPump, ManifestQueue, ManifestReq, ManifestWriter};
use crate::purge_guard::PurgeGuard;
use crate::snapshot::{FamilySsts, LiveSeqnos, LiveViews, MemSet, ShardMems, TabletMap, View};
use crate::source::{ColumnKey, Probe, Resolver, Source, mem_sources_from, sst_sources_point};
use crate::timer_state::TimerState;
use crate::waker::StdWaker;
use crate::write::{ReadKey, Settled, Validate};
use crate::{CommitInfo, Error, Predicate, Result};

/// Worst-case memtable overhead per entry: node header and a full tower, plus alignment.
const ENTRY_OVERHEAD: usize = 12 + 4 * 16 + 8;
/// Fixed bytes of an internal key beyond the escaped row and qualifier.
const KEY_FIXED: usize = 2 + 2 + 17;
/// Token-bucket capacity (groups) and refill rate at an L0 score of 1 (groups per second).
const STALL_CAPACITY: f64 = 8.0;
/// Bytes a logged record counts for on top of its payload (framing and record header),
/// for the WAL pin limit (#137).
const LOGGED_OVERHEAD: u64 = 64;
const STALL_RATE: f64 = 4000.0;
/// Polls in a row that see the clock unchanged before a stall timer gives up: the clock is
/// frozen (the simulator) or coarse, and the stall ends on a background event instead.
const STALL_TIMER_FROZEN_POLLS: u32 = 1024;
/// Failed flushes in a row after which a wait for arena room ends with `Busy` on a frozen
/// clock (a moving one waits for `write_stall_timeout_nanos`).
const ROOM_FLUSH_ATTEMPTS: u32 = 4;
/// A backoff that starts at `base` and doubles with each failure in a row (`failures`, at
/// least one), up to `cap` times `base`. The bases are `EngineOptions` fields: a failed
/// compaction's (1 s, capped at 60 s), a failed flush's (10 ms, capped at 1 s) and a room
/// wait's re-check (1 ms, capped at 100 ms).
fn backoff_nanos(base: u64, cap: u64, failures: u32) -> u64 {
    // 2^32 times the base is far past any cap; saturate rather than overflow.
    let doublings = failures.saturating_sub(1).min(32);
    base.saturating_mul(1 << doublings)
        .min(base.saturating_mul(cap))
        .max(base)
}

/// Caps of the backoffs, as multiples of their bases.
const COMPACTION_BACKOFF_CAP: u64 = 60;
const FLUSH_BACKOFF_CAP: u64 = 100;
const ROOM_RECHECK_CAP: u64 = 100;

/// How soon a wait for memtable arena room on a moving clock first looks again for room
/// that nothing announced (a snapshot dropped on another thread, a reader process's unpin):
/// 1 ms, doubling up to `ROOM_RECHECK_CAP` times this.
const ROOM_RECHECK_NANOS: u64 = 1_000_000;

/// Stamps run 1 to `u32::MAX` (0 means "not waiting"), so they count milliseconds modulo
/// this.
const ROOM_STAMPS: u64 = u32::MAX as u64;

/// A member's `room_since`: the shard clock in milliseconds (wrapping after 49 days, never
/// 0) when it first waited for arena room. No two milliseconds in a row share a stamp, even
/// at the wrap (#1235: `max(1)` once folded two into 1).
fn room_stamp(now: u64) -> u32 {
    ((now / 1_000_000) % ROOM_STAMPS) as u32 + 1
}

/// When (in nanoseconds on the clock that reads `now`) the member stamped `stamp` began
/// waiting, never earlier than it did (#1235). Stamps `d` milliseconds apart span a wait of
/// more than `d − 1` ms and less than `d + 1`, so counting `d − 1` is a strict lower bound:
/// a member is refused at `write_stall_timeout_nanos` of its own wait or up to 2 ms after,
/// never before (D124, D240).
fn room_since(stamp: u32, now: u64) -> u64 {
    let stamps = (u64::from(room_stamp(now)) + ROOM_STAMPS - u64::from(stamp)) % ROOM_STAMPS;
    let waited = stamps.saturating_sub(1) * 1_000_000;
    now.saturating_sub(waited)
}

/// Whether a cross-shard commit some participant refused (`Moved`, `Room`, an overlap with
/// an undecided share, or a timestamp below a floor), `waited` nanoseconds after it was
/// submitted, fails with `Busy` instead of retrying: only once the write-stall timeout has
/// passed (D241). A commit that keeps being refused still gives up, but never sooner,
/// however often it was refused.
fn refusal_gives_up(waited: u64, timeout: u64) -> bool {
    waited >= timeout
}

// ---------------------------------------------------------------------------------------
// Engine-wide state shared with the shards
// ---------------------------------------------------------------------------------------

/// How many unneeded records `advance_checkpoint` pops from the log's front in one batch
/// while the shard is open (#763). A peer's flushed-through seqno passing a run of cross
/// records, or a flush install, can free thousands at once; at about a microsecond each (the catalog and index lookups per
/// record), popping them all held a turn, and the shard's pending watermark, for 3-5 ms. The
/// rest follows on the next batches, one budget each; a closing shard pops everything.
/// Every batch that pops a budget delays the commits behind it by that long: on the AX102's
/// regrown cross-shard row 256 cut the p99.9 from 2.0-2.5 ms to about 1 ms and raised the
/// p99 by 40%, and 64 cut it to 0.65-0.8 ms for 5% (2026-10-20, #764).
const CHECKPOINT_POP_BUDGET: usize = 64;

/// Handler work left for the next batch (#763): a handler that stops at its budget sets its
/// bit, `end_batch` sends one `Kick` for all of them, and the kick's batch runs each set bit's
/// work after the batches in between ran their groups. One kick in the queue at a time.
#[derive(Debug, Default)]
struct Continuations {
    /// The bits of the work left (`Continuations::CHECKPOINT`, ...).
    due: u8,
    /// A kick that runs it is in the queue (other kicks leave `due` alone).
    kicked: bool,
}

impl Continuations {
    /// `advance_checkpoint` stopped at `CHECKPOINT_POP_BUDGET` with more to pop.
    const CHECKPOINT: u8 = 1;

    fn set(&mut self, bit: u8) {
        self.due |= bit;
    }

    /// At `end_batch`: whether to send the kick (work is due and no kick is queued).
    fn kick_due(&mut self) -> bool {
        let due = self.due != 0 && !self.kicked;
        self.kicked |= due;
        due
    }

    /// At the kick: the work to run now, if this is the kick `kick_due` sent.
    fn take_on_kick(&mut self) -> u8 {
        if !std::mem::take(&mut self.kicked) {
            return 0;
        }
        std::mem::take(&mut self.due)
    }
}

/// Counters and a log-scale latency histogram for one shard, updated only by that shard.
#[derive(Debug)]
pub(crate) struct ShardMetrics {
    pub commits: [AtomicU64; 4],
    /// Bucket `b` holds latencies from `bucket_floor(b)` nanoseconds up to the next floor.
    pub latency: [[AtomicU64; 64]; 4],
    /// Waits for arena room (D124) begun, and nanoseconds spent in them.
    pub room_stalls: AtomicU64,
    pub room_stall_nanos: AtomicU64,
    /// Counter checkpoints kept, and those dropped (D291).
    pub checkpoints: AtomicU64,
    pub checkpoints_dropped: AtomicU64,
    /// Returning commits' cells folded from the active memtable, and those that took the
    /// full read (D314).
    pub returning_fast: AtomicU64,
    pub returning_full: AtomicU64,
    /// The change feed's background syncs submitted (D310, *T_sync*).
    pub feed_syncs: AtomicU64,
    /// Group syncs finished, a failed one included (D310 PR 5b): what the feed's background
    /// syncs are measured against.
    pub group_syncs: AtomicU64,
    /// L0 pacing spans (D119) begun, and nanoseconds spent in them.
    pub pacing_stalls: AtomicU64,
    pub pacing_stall_nanos: AtomicU64,
    pub flushes: AtomicU64,
    pub flush_nanos: AtomicU64,
    pub compactions: AtomicU64,
    pub compaction_nanos: AtomicU64,
    /// Flushes and background compactions that failed (issue #141: they are retried on a
    /// backoff, and nothing else reports them).
    pub flush_failures: AtomicU64,
    pub compaction_failures: AtomicU64,
    /// Compactions taken back from a background worker and dropped before their commit
    /// (D284); their slots compact again.
    pub compactions_reclaimed: AtomicU64,
    pub splits: AtomicU64,
    pub merges: AtomicU64,
    pub moves: AtomicU64,
    /// WAL unpin passes (#137) and the memtables they froze below the size threshold.
    pub unpin_passes: AtomicU64,
    pub unpin_flushes: AtomicU64,
    /// Tablet changes refused (or a due size split skipped) for lack of memtable slots, and
    /// splits refused because the tablet map would outgrow the shared-memory view (D28).
    pub refused_slots: AtomicU64,
    pub refused_view: AtomicU64,
    /// Group syncs' in-flight time (D248): the integral of the group syncs in flight over
    /// time, in nanoseconds, as of the last change in their number.
    pub sync_busy_nanos: AtomicU64,
    /// The shard's memtable arena's free bytes, which the arena stores itself whenever a
    /// memtable takes chunks or a retired one gives them back (`ShardArena::set_free_sink`,
    /// D316 A2, ICR 0116): never per commit. `Engine::metrics` reads it.
    pub memtable_free: Arc<AtomicU64>,
    /// The arena's size, stored once when the shard starts (D316 A2).
    pub memtable_limit: AtomicU64,
    /// Client commits' in-flight time (D257, D262): the sum over the commits this shard
    /// completed (singles and the cross-shard commits it coordinated, committed or failed)
    /// of the nanoseconds from the client's submit to the reply, plus, over the cross-shard
    /// shares it prepared and decided for another shard's coordination (committed or
    /// aborted; its own share is inside its reply span), the nanoseconds from the client's
    /// submit to the decision's application here. Its rise over an interval,
    /// divided by the interval, is the mean number of commit rounds in flight at this shard
    /// (Little's law), the concurrency packing sizes the active shards by.
    pub commit_inflight_nanos: AtomicU64,
    /// The shard's WAL stream stall counters (ICR 0015), once the stream is open.
    pub wal: std::sync::OnceLock<Arc<pigeonhole_wal::WalCounters>>,
    /// Cross-shard two-phase commit counters (ICR 0043).
    pub cross: CrossShardCounters,
    /// Transactions across partitions (D329, ICR 0148), counted by the shard that
    /// coordinates each one's shares: rounds prepared and logged (in doubt from then), and
    /// decides taken, to commit and to abort (`Engine::decide`, the resolver's included).
    pub external_prepares: AtomicU64,
    pub external_commits: AtomicU64,
    pub external_aborts: AtomicU64,
    /// Test-hook counters (`engine::hooks::ShardCounters`).
    #[cfg(feature = "test-hooks")]
    pub hooks: crate::engine::hooks::ShardCounters,
}

impl Default for ShardMetrics {
    fn default() -> Self {
        Self {
            commits: Default::default(),
            latency: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            room_stalls: AtomicU64::new(0),
            room_stall_nanos: AtomicU64::new(0),
            checkpoints: AtomicU64::new(0),
            checkpoints_dropped: AtomicU64::new(0),
            returning_fast: AtomicU64::new(0),
            returning_full: AtomicU64::new(0),
            feed_syncs: AtomicU64::new(0),
            group_syncs: AtomicU64::new(0),
            pacing_stalls: AtomicU64::new(0),
            pacing_stall_nanos: AtomicU64::new(0),
            flushes: AtomicU64::new(0),
            flush_nanos: AtomicU64::new(0),
            compactions: AtomicU64::new(0),
            compaction_nanos: AtomicU64::new(0),
            flush_failures: AtomicU64::new(0),
            compaction_failures: AtomicU64::new(0),
            compactions_reclaimed: AtomicU64::new(0),
            splits: AtomicU64::new(0),
            merges: AtomicU64::new(0),
            moves: AtomicU64::new(0),
            unpin_passes: AtomicU64::new(0),
            unpin_flushes: AtomicU64::new(0),
            refused_slots: AtomicU64::new(0),
            refused_view: AtomicU64::new(0),
            sync_busy_nanos: AtomicU64::new(0),
            memtable_free: Arc::new(AtomicU64::new(0)),
            memtable_limit: AtomicU64::new(0),
            commit_inflight_nanos: AtomicU64::new(0),
            wal: std::sync::OnceLock::new(),
            cross: CrossShardCounters::default(),
            external_prepares: AtomicU64::new(0),
            external_commits: AtomicU64::new(0),
            external_aborts: AtomicU64::new(0),
            #[cfg(feature = "test-hooks")]
            hooks: Default::default(),
        }
    }
}

/// One shard's cross-shard two-phase commit counters (ICR 0043), on cache lines of their
/// own: only this shard's thread writes them (`Relaxed`, off the single-shard commit path),
/// and `Engine::metrics` sums them.
#[derive(Debug, Default)]
#[repr(align(128))]
pub(crate) struct CrossShardCounters {
    /// Two-phase rounds this shard coordinated and decided.
    pub rounds: AtomicU64,
    /// Of those, rounds a participant refused (so the commit was retried or gave up).
    pub refused_rounds: AtomicU64,
    /// Commits refused over an overlap that failed with `Conflict` without another round
    /// (D276).
    pub failed_fast: AtomicU64,
    /// PREPAREs this shard refused, by reason (see `CrossRefusal`).
    pub refused: [AtomicU64; CrossRefusal::COUNT],
    /// Singles held back behind an undecided share (D263), once per group
    /// that held them.
    pub share_waits: AtomicU64,
    /// The time this shard had at least one single held back behind an
    /// undecided share (D263).
    pub share_wait_nanos: AtomicU64,
    /// The most attempts a commit this shard coordinated took to commit: blind commits,
    /// then commits that read (validated reads).
    pub max_attempts: [AtomicU64; 2],
}

/// Why a participant refused a PREPARE (ICR 0043).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CrossRefusal {
    /// A row's tablet is being split, merged or moved, or now lives elsewhere (`Moved`).
    Moved = 0,
    /// The share had to wait for arena room (ICR 0042).
    Room = 1,
    /// The share overlapped an undecided share or an earlier member's rows (D249, ICR 0045).
    PendingOverlap = 2,
}

impl CrossRefusal {
    const COUNT: usize = 3;
}

impl ShardMetrics {
    /// Counts a PREPARE this shard refused.
    #[cold]
    pub(crate) fn count_refusal(&self, why: CrossRefusal) {
        self.cross.refused[why as usize].fetch_add(1, Ordering::Relaxed);
    }

    fn record(&self, durability: Durability, nanos: u64) {
        let d = durability as usize;
        self.commits[d].fetch_add(1, Ordering::Relaxed);
        self.latency[d][bucket(nanos)].fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a client commit's time in flight, from its submit to its reply, committed or
    /// failed (D257's concurrency measure). Only the part inside the balancer's current
    /// window ([`inflight_in_window`]), so the rise over a window is Little's law over that
    /// window.
    fn count_inflight(&self, nanos: u64) {
        self.commit_inflight_nanos
            .fetch_add(nanos, Ordering::Relaxed);
        #[cfg(feature = "test-hooks")]
        self.hooks.inflight_counts.fetch_add(1, Ordering::Relaxed);
    }
}

/// The part of a commit round of `span` nanoseconds ending at `now` that falls inside the
/// balancer window opened at `window_start` (its last pass, `BusyMark::at`; `None` before
/// the first pass): what [`ShardMetrics::count_inflight`] adds, so the published commits in
/// flight (the counter's rise over the window, divided by its length) never exceed the
/// rounds actually in flight. Counting whole spans at their end put a round that outlasted
/// the window entirely into the window it ended in: one stalled round of a single blocking
/// client read as 4.56 commits in flight on a Linux runner (#922). The part before the
/// window belongs to windows that already published, and is dropped: a round that spans
/// several windows is under-counted in the earlier ones, never over-counted.
pub(crate) fn inflight_in_window(span: u64, now: u64, window_start: Option<u64>) -> u64 {
    match window_start {
        Some(start) if now >= start => span.min(now - start),
        _ => span,
    }
}

/// Half-power-of-two buckets: 64 buckets cover up to 2^32 ns.
pub(crate) fn bucket(nanos: u64) -> usize {
    if nanos < 2 {
        return 0;
    }
    let log2 = 63 - nanos.leading_zeros() as usize;
    let half = ((nanos >> (log2 - 1)) & 1) as usize;
    (log2 * 2 + half).min(63)
}

/// The lower edge of a bucket in nanoseconds.
pub(crate) fn bucket_floor(b: usize) -> u64 {
    let log2 = b / 2;
    let base = 1u64 << log2;
    if b % 2 == 1 { base + base / 2 } else { base }
}

/// The locks a writer holds for its lifetime, released at the final close, or handed to
/// the reopen that replaces this engine in place (`Engine::close_for_reopen`, D265) with the
/// handle they live on.
#[derive(Debug)]
pub(crate) struct Locks {
    /// Exclusive, or shared for a true read-only open (#1348).
    pub _writer: WriterLock,
    /// `None` for a true read-only open, which takes no presence (#1348).
    pub presence: Option<Presence>,
    /// Whether `_writer` is the writer byte taken shared (a true read-only open, #1348): a
    /// handover's reopen must ask for the same open (simp724's G1 on #1570).
    pub shared: bool,
    /// The handle the locks were taken on; a reopen takes its shm region and presence on it.
    pub file: pigeonhole_io::FileRef,
}

/// The close handshake (`close_gate`): each shard reports when its WAL is checkpointed,
/// synced and dropped; once all have, whoever finds maintenance empty and the manifest
/// writer's exclusion free runs the final close and answers the `Engine::close` caller.
pub(crate) type CloseState = crate::close_gate::CloseGate<Result<()>, Notifier<Result<()>>>;

/// One cache line per shard, so shards never share a line through these counters.
#[derive(Debug, Default)]
#[repr(align(64))]
pub(crate) struct Padded(pub AtomicU64);

/// What a watermark waiter is: a commit waiting for its seqno to become visible (its
/// future's waker, or a blocking wait's thread), a change feed reader waiting for the
/// frontier (D310), or a shard whose freeze is deferred until the watermark passes its
/// memtable (kicked). Only commits count as `VisibilityCounts::woken`, as only they count
/// as `waits`.
#[derive(Debug)]
pub(crate) enum Wake {
    Task(Waker),
    Feed(Waker),
    Shard(u16),
}

/// Everything waiting for the watermark (`watermark_waiters`).
pub(crate) type WatermarkWaiters = crate::watermark_waiters::WatermarkWaiters<Wake>;

/// Counters of async commits' visibility waits (ICR 0023, #154): registrations that found
/// their seqno not yet visible, the waiters already listed in their registry part, wake
/// passes that took a lock, and commits woken. Contention is the registry's (`WatermarkWaiters::contended`).
#[derive(Debug, Default)]
pub(crate) struct VisibilityCounts {
    pub waits: AtomicU64,
    pub scanned: AtomicU64,
    pub passes: AtomicU64,
    pub woken: AtomicU64,
}

/// Memtable jumps taken by reads (test hook).
#[cfg(feature = "test-hooks")]
pub(crate) static TAIL_SKIPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// SST column skips taken by reads (ICR 0041; test hook).
#[cfg(feature = "test-hooks")]
pub(crate) static SST_SKIPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// A slot's new active memtable, with a stale-tail index if `tail_index` (D194, D199).
fn new_memtable(
    arena: &mut ShardArena,
    tail_index: bool,
) -> std::result::Result<Memtable, pigeonhole_memtable::Error> {
    let m = Memtable::create(arena)?;
    Ok(if tail_index { m.with_tail_index() } else { m })
}

/// Engine-wide state every shard and every caller shares.
///
/// Built by `Shared::base` as a reader process has it; the writer's open
/// (`open_writer_inner`) overrides its own fields. A new field whose writer value differs
/// from a reader's must be added to that override list too.
pub(crate) struct Shared {
    /// The database's VFS: for opens and file-system calls. On a writer it's the device-byte
    /// counting wrapper (D332), so read the clock through [`Shared::clock_vfs`].
    pub vfs: VfsRef,
    /// The same backend unwrapped, for clock reads (`monotonic_nanos`, `now_micros`): they
    /// run on every commit, and through the wrapper each cost an extra call (#2063).
    pub clock_vfs: VfsRef,
    pub shm: ShmRegion,
    /// When the writer next frees the slots of reader processes that are gone (monotonic
    /// nanoseconds; [`Shared::reclaim_dead_readers`], #833).
    pub reader_reclaim_at: AtomicU64,
    /// Reader slots freed because their process was gone (#833; `Metrics`).
    pub reader_slots_reclaimed: AtomicU64,
    pub shards: usize,
    pub view: ArcSwap<View>,
    /// Reads inside async calls that went to the file synchronously (D196; `Metrics`).
    pub async_sync_reads: AtomicU64,
    /// Change-feed readers' external shares (D329, ICR 0148; `Metrics`): shares a reader
    /// held until it read their decision (one read again after a rewind counts again), and
    /// held shares evicted past a reader's read-ahead cutoff (#2185). Any reader thread adds
    /// to them, `Relaxed`: counters only, nothing orders by them.
    pub feed_external_holds: AtomicU64,
    pub feed_external_evictions: AtomicU64,
    /// Blocking waits for a commit's reply that parked their thread (ICR 0027; `Metrics`).
    pub commit_parks: AtomicU64,
    /// Serializes view publishers (shards creating memtables, manifest commits) and holds
    /// the last published version.
    pub view_lock: Mutex<u64>,
    /// The record last published in shared memory, refilled in place by the next publish
    /// (under `view_lock`; #499).
    pub view_record: Mutex<crate::snapshot::RecordCache>,
    pub manifest: Mutex<ManifestWriter>,
    pub manifest_queue: ManifestQueue,
    /// Held by whoever is committing a manifest batch.
    pub manifest_busy: AtomicBool,
    pub pager: Arc<Pager>,
    /// Punching free space (D333): `None` when `EngineOptions::punch_freed` is off.
    pub punch: Option<crate::punch::Punch>,
    pub cache: Arc<BlockCache>,
    /// The row cache (D201): writer process only, `None` when off.
    pub row_cache: Option<crate::row_cache::RowCaches>,
    /// The region's row-epoch table (D281): raised for every written row, whether or not
    /// `row_cache` is on, so reader processes' row caches can trust it. `None` in a reader
    /// process (its cache is per generation, `ReaderState`).
    pub row_epochs: Option<Arc<crate::row_cache::RowEpochs>>,
    pub sst_ids: Arc<AtomicU64>,
    pub blob_ids: Arc<AtomicU32>,
    pub live_views: Arc<LiveViews>,
    pub live_seqnos: Arc<LiveSeqnos>,
    /// Memtables `(shard, root)` whose SSTs are in the manifest, excluded from every view
    /// until their shard retires them. Extended only together with storing the view that
    /// adds their SSTs (`publish_view`): a shard building its memtable piece (under
    /// `view_lock`) or reading its memtables beside the view's SSTs (loading the view while
    /// holding this lock) sees both or neither.
    pub flushed_roots: crate::flushed_roots::FlushedRoots<(u16, u32)>,
    /// SSTs a running compaction or relocation reads or replaces.
    pub busy_ssts: Mutex<HashSet<SstId>>,
    /// Commit-time blob files until their commits settle: pending, logged and dropped
    /// (`large_settle`, #230).
    pub large: crate::large_settle::LargeSettlement,
    /// How many `LargeValues` guards are alive: while it is zero, shards skip looking for
    /// pointers in the batches they log.
    pub large_open: AtomicUsize,
    /// Published view version -> manifest version, to map reader-slot pins to extents.
    pub view_versions: Mutex<BTreeMap<u64, ManifestVersion>>,
    /// Test hooks (`engine::hooks`); none of them is set or read unless a test asks.
    #[cfg(feature = "test-hooks")]
    pub hooks: crate::engine::hooks::Hooks,
    pub picker: PickerOptions,
    /// How long a commit waits for arena room before `Busy`.
    pub write_stall_timeout_nanos: u64,
    /// Backoff bases (`EngineOptions`; issue #141).
    pub compaction_backoff_nanos: u64,
    pub flush_backoff_nanos: u64,
    /// `EngineOptions::commit_spin_nanos` (D198).
    pub commit_spin_nanos: u64,
    /// The writer keeps a stale-tail index beside each memtable (D194, D199).
    pub tail_index: bool,
    pub locks: Mutex<Option<Locks>>,
    /// `Engine::close_for_reopen` ran: the final close leaves `locks` in place for the reopen
    /// (D265) instead of releasing them, and removes neither the WAL files nor the region.
    pub keep_locks: AtomicBool,
    /// `incompat` bit 2 is set in both superblock pages (D329): an external PREPARE may be
    /// logged. Set once, under the manifest writer's lock, after `flag_incompat` returned;
    /// read (Acquire) by `Engine::prepare_external` to skip the lock.
    pub external_flagged: AtomicBool,
    /// `incompat` bit 3 is set in both superblock pages (D331, ICR 0141): a feed-silent
    /// batch may be logged, and a WAL reader takes its mark. Seeded at open from the
    /// superblock; set once by `Engine::flag_silent`, under the manifest writer's lock, after
    /// `flag_incompat` returned and before the first silent batch is routed; read (Acquire)
    /// by the commit path to skip the lock and by feed cursors that meet a silent batch.
    pub silent_flagged: AtomicBool,
    /// Externally prepared transactions in doubt (D329, ICR 0140), by xid: each one's id and
    /// coordinator shard. A leaf lock: inserted by the coordinator once every share is
    /// prepared (before it answers the caller, so a `decide` after `prepare` returned
    /// always finds it), removed by the coordinator once decided, read by `Engine::decide`
    /// and `Engine::in_doubt`.
    pub external: Arc<crate::external_registry::ExternalRegistry>,
    /// What became of the closed instance's memtable arenas (`release_memory`, D265):
    /// `ARENAS_PENDING` until the discard ran (`ARENAS_DISCARDED`) or the OS refused it
    /// (`ARENAS_REFUSED`: the pages stay until the last mapping goes).
    pub arena_discard: AtomicU8,
    pub default_durability: AtomicU8,
    pub closed: AtomicBool,
    /// `Engine::close` has started: background compaction stops.
    pub closing: AtomicBool,
    /// A manifest (root) commit failed: the pager is poisoned (decision D58) and every later
    /// write fails until the database is reopened.
    pub pager_poisoned: AtomicBool,
    /// The instance's first failure: a shard's death or poisoning, or the pager's (ICR 0040).
    pub failure: crate::health::FailureRecord,
    pub close: CloseState,
    pub metrics: Vec<ShardMetrics>,
    /// The one seqno allocator (D271): every reservation goes through it, and shm
    /// `NEXT_SEQNO` mirrors it.
    pub clock: crate::clock::Reservation,
    /// Per shard, the largest seqno `F` such that every write that shard will ever hold at
    /// a seqno at or below `F` is in a durable SST (#724): below its oldest unflushed
    /// memtable entry and at most the visible watermark. Published (Release) by the shard
    /// after a flush's root commit, at `Start`, and when an unpin finds nothing to flush;
    /// never decreases. 0 until the shard's first publish.
    pub flushed_through: Vec<Padded>,
    /// Per-shard load as of its last balancer interval.
    pub loads: Vec<LoadSlot>,
    /// Per shard, each tablet's write load as of its last balancer pass (D332, ICR 0142): the
    /// tablet and its moving average of rows written per interval. Stored whole by the
    /// owning shard (`ArcSwap`), loaded by [`Engine::tablets`](crate::Engine::tablets).
    pub tablet_loads: Vec<ArcSwap<Vec<(TabletId, f64)>>>,
    /// The database's device bytes (D332): every file it opens counts into it.
    pub io: Arc<pigeonhole_io::IoCounters>,
    pub balance: BalanceConfig,
    /// Bytes of a shared-memory view buffer (a split that would outgrow it is refused, D28).
    pub view_capacity: usize,
    /// Bumped whenever a tablet change finishes or is given up (see `CoordinateReq::epoch`).
    pub tablet_epoch: AtomicU64,
    /// Full compactions (`Engine::compact`) in progress: the balancer starts no change
    /// meanwhile, so a tablet does not move past the shards' rounds (issue #94).
    pub full_compactions: AtomicUsize,
    /// How many shards stay active under packing (`0..pack_k`, D217; 0 before shard 0's
    /// first decision): shard 0's balancer decides it for every shard.
    pub pack_k: AtomicUsize,
    /// The active count shard 0's balancer is heading for (D242's amendment, 2026-10-19):
    /// `pack_k` unless a growth is accruing its passes, then the count that growth reaches,
    /// or the store reads light enough for its first pack from all `n` shards, then the
    /// count that pack reaches (#983). 0 before the first decision. Read by
    /// `Engine::pack_target` only (a bench hook: the warm-up does not end while either is
    /// pending).
    pub pack_target: AtomicUsize,
    /// Commits (blocking and async) waiting for the visible watermark, and checkpoint fronts
    /// waiting for a cross-shard record's seqno to become visible (D266). Deferred freezes
    /// wait in `durable_waiters` (D227).
    pub waiters: WatermarkWaiters,
    /// Shards whose deferred freeze waits for the durable seqno (D227, ICR 0037): a frozen
    /// memtable holds only durable entries, so flush and compaction GC never collapse a
    /// version a durable snapshot may still read. Woken from `publish_watermark` beside
    /// `waiters`, against `ShmRegion::durable_seqno`.
    pub durable_waiters: WatermarkWaiters,
    pub visibility: VisibilityCounts,
    /// A shard died (`Shared::shard_died`).
    pub shard_died: AtomicBool,
    /// The manifest pump's root commit in flight, which a blocked thread may finish.
    pub manifest_flight: manifest::Flight,
    /// Which thread drives each application-owned shard (empty in engine-owned mode).
    pub drivers: crate::waker::Drivers,
    pub memtable_freeze_bytes: u64,
    /// Bytes a stream may hold past its oldest needed record before the slots pinning it
    /// are flushed (`EngineOptions::wal_pin_bytes`, resolved; #137).
    pub wal_pin_bytes: u64,
    /// The change feed's writer-side state (D310), `None` with the feed off.
    pub feed: Option<Arc<crate::feed::Feed>>,
    /// Submitters for every shard, set once the runtime is built.
    pub submitters: std::sync::OnceLock<Vec<Submitter<ShardMsg>>>,
    /// Each shard's caller-run entry, in shard order: set at an engine-owned open with
    /// `EngineOptions::caller_runs` (D321), never otherwise. A waiting committer may run its
    /// shard's turn through it.
    pub callers: std::sync::OnceLock<Box<[pigeonhole_runtime::CallerEntry]>>,
    /// Per shard, a handle on its WAL stream's count of submitted, unfinished I/O
    /// (`IoTracker`), set when the stream is attached at open (`ShardState::set_wal`); the
    /// close waits on them after the runtime's threads are joined (#824), so a reopen in
    /// this process never finds a write of the closed instance still in flight on the I/O
    /// backend's own threads. Empty in a reader process.
    pub wal_io: Vec<std::sync::OnceLock<pigeonhole_wal::IoTracker>>,
    /// The close ended: the streams' submitted I/O landed and the locks are released (or
    /// left for a handover). Set after `closed`, by the thread that ran the wait
    /// (`release_after_io`); a `close` that lost the race to start the close waits for it,
    /// so "close returned" means nothing of the instance is in flight, for every caller
    /// (#824, perf287's review of #828).
    pub close_done: AtomicBool,
    /// Application-owned mode: no runtime, so the final close waits for the streams' I/O
    /// and releases the locks on the application thread that runs it.
    pub application_owned: bool,
    /// Nothing may write the database's files (a reader process, or a writer opened
    /// read-only by `read_only_fallback`, ICR 0059): no flush, compaction, checkpoint,
    /// tablet change or clean-close commit. Set at open, never changed.
    pub no_writes: bool,
    /// The writer's lock handle on the database file, through which it probes reader slots'
    /// liveness locks (`reclaim_dead_readers`, layout 3, #693 PR 3); `None` in a reader
    /// process, which reclaims nothing. Set at open, never changed.
    pub lock_file: Option<pigeonhole_io::FileRef>,
    /// The process that opened the engine ([`pigeonhole_io::sys::process_id`]): commits,
    /// checks and maintenance waited on in a forked child fail `Unsupported` at once instead
    /// of waiting for a shard thread that only runs in the parent (#901, perf287's M2).
    pub opened_in: u32,
    pub shm_dir: Option<std::path::PathBuf>,
    pub identity: pigeonhole_io::FileIdentity,
    pub path: std::path::PathBuf,
}

/// `Shared::arena_discard`: the discard has not run.
pub(crate) const ARENAS_PENDING: u8 = 0;
/// `Shared::arena_discard`: the arena pages are freed.
pub(crate) const ARENAS_DISCARDED: u8 = 1;
/// `Shared::arena_discard`: the OS refused the discard (`Unsupported` on macOS and Windows,
/// `EOPNOTSUPP` on a `shm_dir` file system without hole punching, …): the pages stay
/// resident until the last mapping goes.
pub(crate) const ARENAS_REFUSED: u8 = 2;

impl std::fmt::Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shared")
            .field("shards", &self.shards)
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// How often the writer looks for reader slots whose process is gone (#833): a liveness
/// check per active slot, so rare enough to cost nothing, and soon enough that a killed
/// reader's pin does not hold arenas while commits wait for room.
const READER_RECLAIM_NANOS: u64 = 250_000_000;

impl Shared {
    /// Frees the slots of reader processes that are gone (#833), at most every
    /// [`READER_RECLAIM_NANOS`] over all shards: the first caller past the deadline moves it
    /// and runs the check. Called only on a shard thread holding no lock, and only at rare
    /// points: when a flush or a compaction completes (`on_flushed`, `on_compaction_done`,
    /// which also covers a writer gone idle while compactions finish) and when a commit finds
    /// no arena room (`reserve_room`, again on every room recheck), so a commit stalled
    /// behind a dead reader's pin gets in within one interval. Never per commit or per read:
    /// even the deadline's clock read showed up in the callgrind counts there. The liveness
    /// check (a non-blocking lock probe per claimed slot,
    /// `ShmRegion::reclaim_dead_slots_locked`) stays off `view_lock` and off application
    /// threads; every other bound reads the pins as they are, and a slot freed here lowers
    /// all of them (#834 review).
    pub(crate) fn reclaim_dead_readers(&self) {
        // A reader process frees no slots; nor does anything by pid (#693 PR 3): a reader's
        // slot is freed only by a handle that holds its liveness lock, which is what makes
        // every store a reader makes to its slot a store to its own slot.
        let Some(file) = &self.lock_file else {
            return;
        };
        let now = self.clock_vfs.monotonic_nanos();
        let at = self.reader_reclaim_at.load(Ordering::Relaxed);
        if now >= at
            && self
                .reader_reclaim_at
                .compare_exchange(
                    at,
                    now.saturating_add(READER_RECLAIM_NANOS),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                )
                .is_ok()
        {
            // By each slot's liveness lock (#693 PR 3), not its pid.
            let freed = self.shm.reclaim_dead_slots_locked(file);
            self.reader_slots_reclaimed
                .fetch_add(freed as u64, Ordering::Relaxed);
            if freed > 0 {
                trace!("reclaimed {freed} reader slots whose process is gone");
            }
        }
    }

    /// Always inlined: every commit asks, and a call here showed in the commit shapes once
    /// routing grew (#2076; `#[inline]` alone left it out of line in commit-one).
    #[inline(always)]
    pub(crate) fn submitter(&self, shard: ShardId) -> &Submitter<ShardMsg> {
        &self.submitters.get().expect("runtime started")[usize::from(shard.0)]
    }

    /// Marks the close unclean. The first time, every shard is kicked: one waiting at close
    /// for its peers' flushed-through seqnos (`FlushedThrough`) stops waiting, since a shard
    /// that gave up will never raise its own (5-6 5.1).
    pub(crate) fn fail_close(&self) {
        if self.close.fail() {
            self.broadcast(|| ShardMsg::Kick);
        }
    }

    /// Sends `f()` to every shard (nothing before the runtime exists).
    pub(crate) fn broadcast(&self, f: impl Fn() -> ShardMsg) {
        if let Some(subs) = self.submitters.get() {
            for s in subs {
                let _ = s.submit(f());
            }
        }
    }

    /// Registers an async waiter for `seqno` to become visible; returns true if it already is
    /// (the caller then proceeds without waiting). `seqno` is a commit's, which has one
    /// waiter: registering again (a spurious wake, a new waker) replaces its wake in place.
    pub(crate) fn wait_visible(&self, seqno: Seqno, waker: &Waker) -> bool {
        if self.shm.visible_seqno() >= seqno {
            return true;
        }
        self.visibility.waits.fetch_add(1, Ordering::Relaxed);
        let scanned = self.waiters.register(
            crate::watermark_waiters::commit_key(seqno),
            seqno,
            Wake::Task(waker.clone()),
        );
        self.visibility
            .scanned
            .fetch_add(scanned as u64, Ordering::Relaxed);
        // A publish that missed the registration is seen here (`watermark_waiters`). The
        // entry is taken back then: left listed, a later publish would wake it, and count
        // it as `woken`, after this commit moved on (#1581's smoke run: a warmup commit's
        // wake counted in the measured phase, 20 woken over 19 waits).
        if self.shm.visible_seqno() >= seqno {
            self.waiters
                .forget(crate::watermark_waiters::commit_key(seqno), seqno);
            return true;
        }
        false
    }

    /// Whether visibility can no longer advance: the close finished, or a shard died (its
    /// thread panicked, or its `EngineShard` was dropped, which also fails the close). A
    /// visibility wait then ends with `OutcomeUnknown`.
    pub(crate) fn visibility_ended(&self) -> bool {
        self.closed.load(Ordering::SeqCst) || self.close.failed()
    }

    /// Wakes every visibility waiter whatever its seqno, after `visibility_ended` became
    /// true: each re-checks and ends.
    pub(crate) fn wake_all_visible(&self) {
        self.waiters.wake_all(|w| self.wake(w));
        self.durable_waiters.wake_all(|w| self.wake(w));
        // Async change feeds waiting on a feed hold, too: each re-polls and ends (or, in
        // pigeonhole, follows a recovery).
        if let Some(feed) = &self.feed {
            feed.wake_hold_waiters();
            feed.wake_catalog_waiters();
        }
    }

    /// Runs a watermark waiter's wake.
    fn wake(&self, w: Wake) {
        match w {
            Wake::Task(w) | Wake::Feed(w) => w.wake(),
            Wake::Shard(s) => {
                let _ = self.submitter(ShardId(s)).submit(ShardMsg::Kick);
            }
        }
    }

    /// A shard died (its thread panicked, or its `EngineShard` was dropped before it
    /// closed): its pending watermark never moves again. The close becomes unclean, waits
    /// for visibility end, and the other shards are kicked so a close in progress stops
    /// waiting on it (they give up flushing).
    pub(crate) fn shard_died(&self) {
        self.shard_died.store(true, Ordering::SeqCst);
        self.fail_close();
        self.wake_all_visible();
        // `fail_close` kicks only the first time the close fails: kick again, the death is news.
        self.broadcast(|| ShardMsg::Kick);
    }

    /// In application-owned mode, refuses a call that submits work and blocks for it when
    /// the calling thread drives a shard (it could deadlock): nothing is submitted (D88).
    pub(crate) fn refuse_blocking_on_driver(&self, what: &str) -> Result<()> {
        if self.drivers.current_drives() {
            return Err(Error::InvalidArgument(format!(
                "{what} blocks, and this thread drives a shard (application-owned mode), so \
                 it could deadlock; nothing was submitted: submit and await the future from \
                 the event loop, or call it from another thread"
            )));
        }
        Ok(())
    }

    /// Wakes, outside the lock, every watermark waiter whose seqno is visible now. Called by
    /// shards after a watermark publish (one fence and one load when nobody waits).
    pub(crate) fn wake_visible(&self) {
        // One fence for both registries: it pairs with the fence in each one's `register`.
        std::sync::atomic::fence(Ordering::SeqCst);
        let passed = self.waiters.wake_ready_fenced(
            || self.shm.visible_seqno(),
            |w| {
                if matches!(w, Wake::Task(_)) {
                    self.visibility.woken.fetch_add(1, Ordering::Relaxed);
                }
                self.wake(w);
            },
        );
        if passed {
            self.visibility.passes.fetch_add(1, Ordering::Relaxed);
        }
        // Deferred freezes wait for the durable seqno (D227).
        self.durable_waiters
            .wake_ready_fenced(|| self.shm.durable_seqno(), |w| self.wake(w));
    }

    /// Publishes a new view built by `f` from the current one, in shared memory too. The
    /// view version is bumped under the publish lock.
    ///
    /// `flushed` names the memtables `(shard, root)` whose SSTs the new view adds: they join
    /// `flushed_roots` under that lock and in the same step as the view is stored, so no
    /// view, and no shard reading its own memtables beside the view's SSTs, ever sees a
    /// memtable together with its SST (issue #131: a merge operand counted twice).
    pub(crate) fn publish_view(
        &self,
        flushed: &[(u16, u32)],
        f: impl FnOnce(&View, u64) -> View,
    ) -> Result<Arc<View>> {
        #[cfg(feature = "test-hooks")]
        self.hooks
            .sites
            .run(crate::engine::hooks::HookSite::ViewPublish);
        let mut last = self
            .view_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let current = self.view.load_full();
        let version = *last + 1;
        let view = Arc::new(f(&current, version));
        debug_assert_eq!(view.version, version);
        {
            let mut cache = self
                .view_record
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            view.fill_record(&mut cache);
            self.shm.publish_view(&cache.record)?;
        }
        self.shm.set_manifest_version(view.manifest_version);
        {
            let mut vv = self
                .view_versions
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            vv.insert(version, view.manifest_version);
            // Keep what reader pins can still name: the oldest pinned view and newer.
            let floor = self.shm.oldest_reader_pin().map_or(version, |(_, v)| {
                if v == 0 { version } else { v.min(version) }
            });
            let keep: BTreeMap<u64, ManifestVersion> = vv.split_off(&floor);
            let last_below = vv.iter().next_back().map(|(k, v)| (*k, *v));
            *vv = keep;
            if let Some((k, v)) = last_below {
                vv.insert(k, v);
            }
        }
        self.flushed_roots
            .publish(flushed, || self.view.store(Arc::clone(&view)));
        *last = version;
        Ok(view)
    }

    /// The oldest manifest version any view uses: live in-process views and the view a
    /// reader slot pins (a pin protects its version and newer).
    pub(crate) fn oldest_live_manifest(&self) -> ManifestVersion {
        let current = self.view.load().manifest_version;
        let mut oldest = self.live_views.oldest().unwrap_or(current).min(current);
        if let Some((_, view_version)) = self.shm.oldest_reader_pin()
            && view_version != 0
        {
            let vv = self
                .view_versions
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let pinned = vv.range(..=view_version).next_back().map_or(0, |(_, m)| *m);
            oldest = oldest.min(pinned);
        }
        oldest
    }

    /// Frees extents no view can reach any more (decision D61 clamps to the durable root).
    pub(crate) fn reclaim(&self) {
        self.pager.reclaim(self.oldest_live_manifest());
        self.maybe_punch();
    }

    /// Starts a punch pass (D333) if punching is on, none is running and enough free space
    /// past the reserve is not yet a hole. On the first shard: the pass is offloaded to a
    /// background worker when there is one.
    pub(crate) fn maybe_punch(&self) {
        let Some(punch) = &self.punch else { return };
        if !punch.should_start(self) {
            return;
        }
        let sent = self
            .submitters
            .get()
            .and_then(|s| s.first())
            .is_some_and(|s| s.submit(ShardMsg::Punch).is_ok());
        if !sent {
            punch.finished();
        }
    }

    /// As [`Shared::reclaim`], skipped if the pager is busy (it may be mid-`fsync`): for the
    /// reclaim when an old view goes, on whatever thread drops it (a user's snapshot, a
    /// scan's end, a shard). The busy holder's commit or shrink reclaims anyway.
    pub(crate) fn try_reclaim(&self) {
        let _ = self.pager.try_reclaim(self.oldest_live_manifest());
    }

    /// Releases what a closed instance still holds that is large, so a handle that keeps it
    /// alive after a recovery keeps only a light shell (D265, #620): publishes an empty view
    /// (the last one's frozen memtables, open SSTs and the blocks they pin go with it, unless
    /// a live view still holds them), empties the block and row caches, and frees the arena
    /// pages once nothing can read them (`try_discard_arenas`). Only once the close finished
    /// (`closed`): every publisher is stopped, so the empty view is the last one. Idempotent;
    /// run by `Engine::close_for_reopen`, `Engine::release_memory` (after the reopen, when
    /// the region is superseded) and, while a view outlives the close, when the last one
    /// goes (`LiveViews::on_all_released`). Each step is safe under a straggler still using
    /// the instance: the caches are concurrent and a reader keeps its own handle, the view
    /// store leaves a loaded view intact, and the discard waits for the views, and for the
    /// tasks whose result can no longer be committed: a dead shard's flush task holds its
    /// memtable readers without a view pin, but it runs only on a thread the close joined
    /// (a slice in progress ends before `rt.shutdown()` returns, and one not started is
    /// dropped with the queue), its reads go through the checked reader (`Corrupt` or an
    /// early end on zeroed pages, never a fault), and its manifest commit is refused by the
    /// closed instance, so nothing commits what it wrote. What stays: the
    /// mapping's header pages, the pager's descriptors and extent maps, the caches' tables,
    /// the per-shard metrics and slots, the options and the manifest writer.
    pub(crate) fn release_memory(&self) {
        if !self.closed.load(Ordering::Acquire) {
            return;
        }
        // The old view drops after `view_lock` is released: if it was the last live view,
        // its pin's `on_all_released` runs this again (and that re-entry takes the lock).
        let old = {
            let _publishing = self
                .view_lock
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let current = self.view.load();
            if current.mems.iter().all(|m| m.map.is_empty()) && current.ssts.map.is_empty() {
                None
            } else {
                Some(
                    self.view.swap(Arc::new(crate::snapshot::View {
                        version: current.version,
                        manifest_version: current.manifest_version,
                        tablets: Arc::clone(&current.tablets),
                        catalog: Arc::clone(&current.catalog),
                        mems: (0..self.shards)
                            .map(|_| Arc::new(crate::snapshot::ShardMems::default()))
                            .collect(),
                        ssts: Arc::new(crate::snapshot::SstSet::empty(
                            self.pager.data_file().clone(),
                            Arc::clone(&self.cache),
                        )),
                        _pin: None,
                        released: true,
                    })),
                )
            }
        };
        drop(old);
        // After the view store: the SSTs it held pinned their index and filter blocks, which
        // are unpinned now unless a live view keeps the SST set.
        self.cache.clear();
        if let Some(rows) = &self.row_cache {
            rows.clear();
        }
        self.try_discard_arenas();
    }

    /// Frees a closed instance's arena pages (`ShmRegion::discard_arenas`) once nothing can
    /// read them as data: no live in-process view (a frozen memtable's reader walks the
    /// arena; the check and the discard run under the registry's lock, and while a view
    /// lives the discard waits for `LiveViews::on_all_released`), and no reader process can
    /// take the region for current (`ShmRegion::is_superseded`: after the reopen built the
    /// next generation; a reader still attached fails its reads with `SnapshotExpired` after
    /// reading, and the memtable reader never faults on zeroed pages). Records the outcome in
    /// `arena_discard`; an OS that refuses records `ARENAS_REFUSED` (and, with test hooks,
    /// the error in `Hooks::arena_discard_error`).
    pub(crate) fn try_discard_arenas(&self) {
        if !self.closed.load(Ordering::Acquire)
            || self.arena_discard.load(Ordering::Acquire) != ARENAS_PENDING
            || !self.shm.is_superseded()
        {
            return;
        }
        self.live_views.if_none_live(|| {
            if self.arena_discard.load(Ordering::Acquire) != ARENAS_PENDING {
                return;
            }
            let state = match self.shm.discard_arenas() {
                Ok(()) => ARENAS_DISCARDED,
                Err(e) => {
                    #[cfg(feature = "test-hooks")]
                    {
                        *self
                            .hooks
                            .arena_discard_error
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner) = Some(e.to_string());
                    }
                    #[cfg(not(feature = "test-hooks"))]
                    let _ = e;
                    ARENAS_REFUSED
                }
            };
            self.arena_discard.store(state, Ordering::Release);
        });
    }

    pub(crate) fn default_durability(&self) -> Durability {
        match self.default_durability.load(Ordering::Relaxed) {
            0 => Durability::None,
            1 => Durability::Buffered,
            3 => Durability::Sync,
            _ => Durability::GroupSync,
        }
    }

    /// The final close, run by the last shard to finish: records a clean close and, if this
    /// is the last process, removes the WAL files (every stream is checkpointed to its end
    /// by now; with the change feed on they stay, D310) and the shared-memory region, so the
    /// database is one file at rest.
    pub(crate) fn final_close(&self, failed: bool) -> Result<()> {
        let result = self.final_close_steps(failed);
        if self.application_owned {
            // No runtime to shut down and no thread of ours to join: the application's own
            // threads drive the shards, and this is its close, so the wait is fair here. On
            // every exit of the steps, an error's included (#824 R3): the locks must go
            // and `close_done` be set, or a second close waits for ever.
            self.release_after_io();
        }
        result
    }

    /// `final_close` up to the release.
    fn final_close_steps(&self, failed: bool) -> Result<()> {
        // A failed final sync means the close is not clean: the flag stays clear so the next
        // open replays, and the caller learns about it.
        let mut clean = if failed {
            Err(Error::Io(pigeonhole_io::Error::new(
                ErrorKind::Other,
                "a shard's final flush, checkpoint or WAL sync failed; the close is not clean",
            )))
        } else {
            Ok(())
        };
        // A handover (`Engine::close_for_reopen`, D265) leaves the locks where they are: the
        // reopen takes them, so no other writer gets in between and no reader's last-one-out
        // cleanup runs. The WAL files and the region stay, as after a crashed writer; the
        // reopen replays the files and builds the region's next generation. A plain close
        // leaves them here too: `release_after_io` releases them once the streams' submitted
        // I/O landed (#824), not this thread.
        let keep = self.keep_locks.load(Ordering::Acquire);
        // Our writer byte is held (so no opening writer can be mid-open); the presence
        // upgrade tells whether any reader is still attached.
        let last = if keep {
            false
        } else {
            let locks = self.locks.lock().unwrap_or_else(PoisonError::into_inner);
            match &*locks {
                Some(Locks {
                    presence: Some(presence),
                    ..
                }) => presence.try_become_last()?,
                // No presence (a true read-only open, #1348): no region to remove.
                _ => false,
            }
        };
        if self.no_writes {
            // A read-only open (ICR 0059) leaves the file as it found it: no checkpoint
            // reset, no clean mark, and the WAL files stay (they may hold unflushed commits).
            if last {
                ShmRegion::remove(&self.vfs, self.identity, self.shm_dir.as_deref())?;
            }
            return clean;
        }
        // With the change feed on, a clean close keeps the WAL files and their checkpoints
        // (at their ends): the next open adopts the retained segments as history and replays
        // nothing (D310 §2.1).
        // External shares in doubt (D329): their PREPAREs stay in the WAL, which no
        // checkpoint passed, so the files stay and the close isn't marked clean (a clean mark
        // would let a reader's last-one-out remove them); the next open replays and
        // reinstalls them.
        let in_doubt = self.external.any_in_doubt();
        let keep_wal = self.feed.is_some() || in_doubt;
        if clean.is_ok() && last && !keep_wal {
            // The WAL files go away with this close: the streams the next open creates
            // start over at epoch 1, so their checkpoints must not point into the old
            // files (recovery would skip everything below them).
            clean = self.forget_checkpoints();
        }
        if clean.is_ok() && !in_doubt {
            // Under the exclusion (see `try_final_close`): no commit is in flight, and the
            // queue is drained first, so nothing commits after the clean mark and clears it.
            manifest::drain_sync(self);
            let mut manifest = self.manifest.lock().unwrap_or_else(PoisonError::into_inner);
            clean = manifest.mark_clean();
        }
        if last {
            // Under the locks (still held): no other process is in the file. A write of
            // this instance still in flight lands in the unlinked inode, harmlessly.
            if clean.is_ok() && !keep_wal {
                remove_wal_files(&self.vfs, &self.path)?;
            }
            ShmRegion::remove(&self.vfs, self.identity, self.shm_dir.as_deref())?;
        }
        clean
    }

    /// Ends the close: waits until every stream's submitted I/O landed (#824; a device that
    /// never answers blocks here, as a sync would), releases the locks unless a handover
    /// keeps them (`Engine::close_for_reopen` takes them afterwards), and records
    /// `close_done` for the closers waiting on it. Engine-owned: from `Inner::close_with`
    /// after the runtime's threads are joined; application-owned: from `final_close`.
    pub(crate) fn release_after_io(&self) {
        for tracker in self.wal_io.iter().filter_map(|t| t.get()) {
            tracker.wait_idle();
        }
        // No punch lands once the locks go (#2181): another writer's allocator may then
        // hand out the block a pass took. Waits for a punch in flight.
        if let Some(p) = &self.punch {
            p.stop();
        }
        if !self.keep_locks.load(Ordering::Acquire) {
            let locks = self
                .locks
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            drop(locks);
        }
        self.close_done.store(true, Ordering::Release);
        self.failure.notify();
    }

    /// Commits a manifest delta resetting every stream's checkpoint to the start. Called
    /// with the manifest writer's exclusion held: the delta goes through the queue, after
    /// every commit still queued, and is computed against the catalog they leave.
    fn forget_checkpoints(&self) -> Result<()> {
        // What is queued may move checkpoints: commit it first, then look.
        manifest::drain_sync(self);
        if self.view.load().catalog.checkpoints.is_empty() {
            return Ok(());
        }
        let change = |catalog: &mut crate::catalog::Catalog| {
            Ok(catalog
                .checkpoints
                .keys()
                .map(|stream| Edit::WalCheckpoint {
                    stream: *stream,
                    lsn: Lsn::default(),
                })
                .collect())
        };
        manifest::commit_held(self, manifest::ReqKind::Catalog(Box::new(change))).map(|_| ())
    }

    /// This shard's part of the close is done (a second report of a shard is a no-op).
    fn report_closed(&self) {
        if self.close.report() {
            self.try_final_close();
        }
    }

    /// Runs the final close if it is pending, no application thread is inside maintenance
    /// (`MaintenanceGuard`), and the manifest writer's exclusion is free (`close_gate`).
    /// A background commit (a compaction's, say) may hold it with its root commit in
    /// flight; the final close's own commits must not interleave with it, or both would be
    /// prepared from the same writer state (issue #78). Its holder calls this again from
    /// `manifest::release`, as the last thread out of maintenance does. Never blocks, so it
    /// is safe on the shard thread that runs the holder's pump.
    pub(crate) fn try_final_close(&self) {
        let Some(failed) = self.close.try_start(|| manifest::claim(self)) else {
            return;
        };
        let result = self.final_close(failed);
        let waiter = self
            .close
            .finish(result.as_ref().copied().map_err(Error::duplicate));
        manifest::release(self);
        self.closed.store(true, Ordering::Release);
        // A blocking waiter whose reply the close dropped answers `Closed` now (#646).
        self.failure.notify();
        if let Some(n) = waiter {
            n.notify(result);
        }
        // Application-owned shards that finished their part are idle, and their drivers
        // sleep until the wakeup: wake them to see `EngineShard::closed`. Visibility waits
        // still pending now never complete: end them.
        self.broadcast(|| ShardMsg::Kick);
        self.wake_all_visible();
    }
}

impl Drop for ShardState {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.report_panicked();
        }
    }
}

/// An application thread inside `shrink`, `backup` or a catalog change (`Shared::maintenance`).
/// Dropping it runs the final close if that waited for it.
pub(crate) struct MaintenanceGuard<'a>(&'a Shared);

impl<'a> MaintenanceGuard<'a> {
    /// Enters maintenance; `check_open` runs after the count is raised, so either it sees
    /// the close or the final close sees the count (both under the close's lock).
    pub(crate) fn enter(
        shared: &'a Shared,
        check_open: impl FnOnce() -> Result<()>,
    ) -> Result<Self> {
        shared.close.enter_maintenance();
        let guard = Self(shared);
        check_open()?;
        Ok(guard)
    }
}

impl Drop for MaintenanceGuard<'_> {
    fn drop(&mut self) {
        self.0.close.leave_maintenance();
        self.0.try_final_close();
    }
}

/// Removes every WAL stream file of `path` (after a clean close checkpointed them all).
/// Removes the files beside the database at `path` that belong to its current contents: the
/// WAL streams and the change feed's sidecar (#1436: a replica's re-bootstrap removes the old
/// copy's before its new file is renamed in, under the locks). The directory is synced.
pub fn remove_side_files(vfs: &VfsRef, path: &std::path::Path) -> Result<()> {
    let sidecar = crate::feed::sidecar_path(path);
    if vfs.exists(&sidecar)? {
        vfs.remove(&sidecar)?;
    }
    remove_wal_files(vfs, path)
}

pub(crate) fn remove_wal_files(vfs: &VfsRef, path: &std::path::Path) -> Result<()> {
    for stream in pigeonhole_wal::discover_streams(vfs, path)? {
        vfs.remove(&pigeonhole_wal::stream_path(path, stream))?;
    }
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => std::path::Path::new("."),
    };
    vfs.sync_dir(dir)?;
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------------------

/// What a committer wants back.
#[derive(Debug)]
pub(crate) enum Reply {
    Commit(Notifier<Result<Settled>>),
    Check(Notifier<Result<(bool, Option<CommitInfo>)>>),
    /// A single-row commit that returns its incremented counters (D314): `Commit`'s reply,
    /// plus the cells to fold after its apply. Boxed: rare, and `Reply` rides every member.
    Returning(Box<Returning>),
    /// A `check_and_mutate` that returns the row's state either way (D314 amendment 2,
    /// #1446): `Check`'s reply, plus the slot the shard fills before it, at the check when the
    /// condition fails or after the apply when it holds. Boxed, as `Returning` is.
    CheckReturning(Box<CheckReturning>),
    /// Internal (2PC records): nothing to notify directly.
    None,
}

/// A returning check's reply (D314 amendment 2): `Check`'s notifier and the slot.
#[derive(Debug)]
pub(crate) struct CheckReturning {
    pub notifier: Notifier<Result<(bool, Option<CommitInfo>)>>,
    pub out: CheckSlot,
}

/// Where a returning check's values go (D314 amendment 2). Its own type, so a returning
/// commit's [`ReturnState`] and [`PreviousState`] stay as small as before it (#1566: their
/// extra fields cost `commit-put-previous` on x86).
pub(crate) type CheckSlot = Arc<Mutex<CheckState>>;

/// A returning check's request and results (D314 amendment 2).
#[derive(Debug, Default)]
pub(crate) struct CheckState {
    /// Each counter cell an applied check incremented, as [`ReturnState::cells`].
    pub cells: Option<Vec<crate::engine::Returned>>,
    /// The columns whose values just before an applied check to read.
    pub previous_of: Vec<(FamilyId, Vec<u8>)>,
    /// Each column of `previous_of`, in its order, when the check applied.
    pub previous: Vec<crate::engine::Previous>,
    /// The columns to report as they are: the condition's own column first. As of the
    /// commit when the check applies, or as the condition saw them when it fails.
    pub current_of: Vec<(FamilyId, Vec<u8>)>,
    /// Each column of `current_of`, in its order.
    pub current: Vec<crate::engine::Previous>,
}

/// A returning commit's reply (D314): `Commit`'s notifier, and the slot the shard fills with
/// the counters the commit incremented, after its apply and before the notify (which orders
/// the fill before the committer's read).
#[derive(Debug)]
pub(crate) struct Returning {
    pub notifier: Notifier<Result<Settled>>,
    pub out: ReturnSlot,
}

/// Where a returning commit's values go (D314): the committer's request, and what the
/// shard leaves for it after the commit's apply.
pub(crate) type ReturnSlot = Arc<Mutex<ReturnState>>;

/// A returning commit's request and results (D314).
#[derive(Debug, Default)]
pub(crate) struct ReturnState {
    /// Each counter cell the commit incremented, in the order the batch first wrote it;
    /// `None` until the shard folds them.
    pub cells: Option<Vec<crate::engine::Returned>>,
    /// The commit's request for previous values (D314 amendment 1), boxed so a commit that
    /// makes none carries one null pointer (#1517).
    pub previous: Option<Box<PreviousState>>,
}

/// A returning commit's request for previous values, and the shard's answer.
#[derive(Debug)]
pub(crate) struct PreviousState {
    /// The columns of the commit's row whose values just before the commit to read: the
    /// committer's, taken by the shard.
    pub of: Vec<(FamilyId, Vec<u8>)>,
    /// Each column of `of`, in its order, as it was just before the commit.
    pub values: Vec<crate::engine::Previous>,
}

/// One counter cell a returning commit incremented, as the shard reads it from the batch.
#[derive(Debug)]
pub(crate) struct ReturnCell<'a> {
    pub table: TableId,
    pub family: FamilyId,
    pub row: &'a [u8],
    pub qualifier: &'a [u8],
    pub ts: Timestamp,
    /// The family's TTL (µs, 0: none) and `max_versions` (0: all), from the one lookup.
    pub ttl: u64,
    pub max_versions: u32,
}

/// The counter cells `batch` writes (`Merge`s, `Put`s and cell deletes in a `Counter`
/// family), in batch order, repeats included (D314, simp724 on #1440). Not only
/// increments: by now an increment after a `put_i64` of the same cell is one `Put` (D186's
/// combining), and an increment before a `delete_cell` of it is gone (D34). A column, family
/// or row delete writes no one cell, so it adds none.
fn return_cells<'a>(
    batch: BatchRef<'a>,
    view: &'a View,
) -> impl Iterator<Item = ReturnCell<'a>> + 'a {
    batch.iter().flatten().filter_map(move |m| {
        if !matches!(m.kind, Kind::Merge | Kind::Put | Kind::CellDelete) {
            return None;
        }
        let f = view.catalog.family(m.family)?;
        (f.options.kind == pigeonhole_format::manifest::FamilyKind::Counter).then(|| ReturnCell {
            table: m.table,
            family: m.family,
            row: m.row,
            qualifier: m.qualifier,
            ts: m.ts.unwrap_or(crate::write::COUNTER_TS),
            ttl: f.options.ttl_micros,
            max_versions: f.options.max_versions,
        })
    })
}

impl Reply {
    fn resolve(self, outcome: Result<CommitInfo>) {
        self.resolve_returning(outcome, None);
    }

    /// Resolves, handing a commit's batch buffer back to its committer for reuse (#320):
    /// freed here, it would be freed on another thread than the one that allocated it.
    fn resolve_returning(self, outcome: Result<CommitInfo>, batch: Option<BatchBuilder>) {
        match self {
            Reply::Commit(n) => n.notify(outcome.map(|info| Settled { info, batch })),
            Reply::Returning(r) => r
                .notifier
                .notify(outcome.map(|info| Settled { info, batch })),
            Reply::Check(n) => n.notify(outcome.map(|i| (true, Some(i)))),
            Reply::CheckReturning(r) => r.notifier.notify(outcome.map(|i| (true, Some(i)))),
            Reply::None => {}
        }
    }
}

/// A single-shard commit request.
/// A `check_and_mutate`'s table, row and predicate.
pub(crate) type RowPredicate = Box<(TableId, Vec<u8>, Predicate)>;

#[derive(Debug)]
pub(crate) struct CommitReq {
    /// The encoded batch, moved out of the `WriteBatch` (never re-encoded).
    pub bytes: BatchBuilder,
    pub durability: Durability,
    pub reply: Reply,
    pub submitted_at: u64,
    /// Optimistic validation: the snapshot seqno and the reads to check.
    pub validate: Option<Arc<Validate>>,
    /// `check_and_mutate`: the row and predicate to test first. Boxed: rare, and the
    /// largest part of the request, which every queued message is sized for.
    pub predicate: Option<RowPredicate>,
    /// What a retried cross-shard commit carries into its next attempt (its first timestamp
    /// when kept, its priority, its last participants). Boxed: only retries carry one, and
    /// this request is the largest message every queued commit is sized for.
    pub retry: Option<Box<Retried>>,
    /// Version of the tablet map the commit was routed with (0: unknown): a shard that
    /// handed a tablet away checks the routing of commits routed with an older map.
    pub map_version: u64,
}

/// A cross-shard commit's priority (D249): when it was submitted, then the seqno its first
/// attempt reserved, unique per commit. The same across its retries; the smaller is older.
pub(crate) type CommitPriority = (u64, Seqno);

/// What a retried cross-shard commit carries into its next attempt.
#[derive(Debug, Clone, Default)]
pub(crate) struct Retried {
    /// The seqno its first attempt reserved: with `submitted_at`, its `CommitPriority`
    /// (D249).
    pub first_seqno: Seqno,
    /// The participants of the attempt it retries: those the next route leaves out hear
    /// `ShardMsg::Released`, so a commit waiting behind it there stops waiting (D249).
    pub prev_shards: Vec<ShardId>,
    /// The attempts it has run.
    pub attempts: u32,
}

/// A cross-shard commit request, sent to the coordinator (the shard owning the first row).
#[derive(Debug)]
pub(crate) struct CoordinateReq {
    /// A transaction prepared for an external coordinator (D329, ICR 0140): its decision
    /// waits for `Engine::decide`, across a reopen. `None` for every other commit.
    pub external: Option<Arc<ExternalReq>>,
    pub parts: Vec<(ShardId, Arc<BatchBuilder>)>,
    pub durability: Durability,
    pub reply: Notifier<Result<Settled>>,
    pub submitted_at: u64,
    pub validate: Option<Arc<Validate>>,
    /// Version of the tablet map the parts were routed with: a commit a participant refused
    /// because it is moving a tablet is retried once the map is newer.
    pub map_version: u64,
    /// `Shared::tablet_epoch` when the commit was coordinated: a refused commit is also
    /// retried once a tablet change has finished since (it may have failed, leaving the map
    /// as it was).
    pub epoch: u64,
    /// The seqno this commit's first attempt reserved (0: this is the first attempt), for
    /// its `CommitPriority` (D249).
    pub first_seqno: Seqno,
    /// The participants of the attempt this one retries (D249, `Retried::prev_shards`).
    pub prev_shards: Vec<ShardId>,
    /// The attempts this commit ran before this one (0: this is the first).
    pub attempts: u32,
    /// What this retry waits for before it runs (`None`: nothing, or not a retry).
    pub wait: Option<RetryWait>,
}

/// What a refused cross-shard commit's retry waits for: one thing, chosen from the round's
/// refusals by `RetryWait::rank` (the first refusal of each kind). A retry refused again
/// waits for what refused it then.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetryWait {
    /// A newer tablet map or tablet epoch than the attempt's (`Moved`, D145, D241).
    Tablets,
    /// `from` reporting room in a later room generation than `generation` (D245, ICR 0042).
    Room { from: ShardId, generation: u64 },
    /// `from`'s overlap wake for this commit (`PendingOverlap`, D249, ICR 0045).
    Overlap { from: ShardId },
}

impl RetryWait {
    /// An overlap wait goes before a room wait, and either before a tablet change: a wake
    /// names this commit or this shard, while a tablet change may not concern it.
    fn rank(self) -> u8 {
        match self {
            RetryWait::Tablets => 0,
            RetryWait::Room { .. } => 1,
            RetryWait::Overlap { .. } => 2,
        }
    }

    /// Notes a refusal of kind `w` in `wait`, the round's: the first of the highest rank.
    fn note(wait: &mut Option<RetryWait>, w: RetryWait) {
        if wait.is_none_or(|cur| w.rank() > cur.rank()) {
            *wait = Some(w);
        }
    }

    /// Whether `reason`, from `from`, wakes a retry of priority `priority` waiting on this.
    fn woken_by(self, from: ShardId, reason: WakeReason, priority: CommitPriority) -> bool {
        match (self, reason) {
            (
                RetryWait::Room {
                    from: p,
                    generation: g,
                },
                WakeReason::Room { generation } | WakeReason::RoomGone { generation },
            ) => p == from && g < generation,
            (RetryWait::Overlap { from: p }, WakeReason::Overlap { priority: woken }) => {
                p == from && woken == priority
            }
            _ => false,
        }
    }
}

/// A participant's share of a cross-shard commit.
#[derive(Debug)]
pub(crate) struct PrepareReq {
    /// Version of the tablet map the share was routed with.
    pub map_version: u64,
    pub seqno: Seqno,
    pub coordinator: ShardId,
    pub bytes: Arc<BatchBuilder>,
    pub durability: Durability,
    pub validate: Option<Arc<Validate>>,
    /// Every shard the commit was routed to: a share routed with an older tablet map runs
    /// again only when one of its rows now lives outside them (#102).
    pub participants: Vec<ShardId>,
    /// The commit's priority (D249).
    pub priority: CommitPriority,
    /// The client's submit time, as the coordinator keeps it across retries: the participant
    /// counts the round's time in flight from it at the decision (D262).
    pub submitted_at: u64,
}

pub(crate) use crate::external_registry::ExternalEntry;

/// A transaction prepared for an external coordinator (D329, ICR 0140).
#[derive(Debug)]
pub(crate) struct ExternalReq {
    /// The caller's transaction id.
    pub xid: Arc<[u8]>,
    /// The prepare's reservation of `xid` in `Shared::external` and its token, released
    /// when the last handle on this request drops: its message, its coordinator's entry and
    /// its shares hold one, so however the coordination ends (an answer, a refusal, a
    /// dropped reply, a close) the reservation goes with it. A no-op once the coordinator
    /// installed the xid's entry, or once a later prepare reserved the xid (its token
    /// differs). `None` for a share recovery reinstalled. A handle on the registry alone,
    /// not on `Shared`: `Shared`'s inboxes carry this request, and that cycle overflowed the
    /// `Send` check of crates awaiting the engine's futures (pigeonhole-memory).
    pub reservation: Option<(
        std::sync::Weak<crate::external_registry::ExternalRegistry>,
        u64,
    )>,
}

impl Drop for ExternalReq {
    /// Frees the prepare's reservation if it is still one. A reservation is freed without
    /// an install while every share was logged only on the `OutcomeUnknown` paths (the close
    /// gave up, or a shard died), when the database admits no prepare, so the xid can't be
    /// prepared again beside shares that will come back in doubt; a future `OutcomeUnknown`
    /// on a live database would need to keep the slot (perf2 on #2000).
    fn drop(&mut self) {
        if let Some((registry, token)) = &self.reservation
            && let Some(registry) = registry.upgrade()
        {
            registry.unreserve(&self.xid, *token);
        }
    }
}

/// Why a participant could not prepare.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrepareError {
    Conflict,
    /// A row's tablet is being split, merged or moved, or now lives on another shard: the
    /// coordinator retries through the new tablet map.
    Moved,
    /// The PREPARE would wait for arena room (D245, ICR 0042): refused instead (before D263
    /// its held seqno kept the memtables it waited on from freezing, D227; kept unchanged);
    /// the coordinator retries once the participant reports room freed in a later
    /// generation than this one.
    Room(u64),
    /// The share overlaps a row of an undecided share another commit prepared here, or the
    /// commit's own earlier member (D249, ICR 0045): refused instead of waiting, which could
    /// deadlock two coordinators, and retried once this participant reports the overlap gone.
    PendingOverlap,
    Busy,
    Closed,
    TooLarge,
    /// The share can never fit the participant's arena (issue #141).
    NeverFits,
    Io,
}

impl From<PrepareError> for Error {
    fn from(e: PrepareError) -> Self {
        match e {
            PrepareError::Conflict => Error::Conflict,
            PrepareError::Moved
            | PrepareError::Room(_)
            | PrepareError::PendingOverlap
            | PrepareError::Busy => Error::Busy,
            PrepareError::Closed => Error::Closed,
            PrepareError::TooLarge => Error::RecordTooLarge,
            PrepareError::NeverFits => Error::BatchTooLarge,
            PrepareError::Io => Error::ShardFailed,
        }
    }
}

/// The SSTs and metadata of slot `key` in `view`, or `None` for a slot gone from it or of a
/// family whose merge operator is not registered (it is never compacted).
fn slot_family(view: &View, key: (TabletId, FamilyId)) -> Option<(&Arc<FamilySsts>, &FamilyMeta)> {
    let fam = view.ssts.family(key.0, key.1)?;
    let meta = view.catalog.family(key.1)?;
    (meta.merge != MergeKind::Unknown).then_some((fam, meta))
}

/// A failed shard's error for work that is not a commit (maintenance, a durability wait). A
/// commit it refuses, never logged, gets [`Error::ShardFailed`] instead (#921).
fn poisoned_error() -> Error {
    Error::Io(pigeonhole_io::Error::new(
        ErrorKind::Other,
        "the shard's WAL stream failed earlier; reopen the database",
    ))
}

fn prepare_error_of(e: &Error) -> PrepareError {
    match e {
        Error::Conflict => PrepareError::Conflict,
        Error::Busy => PrepareError::Busy,
        Error::Closed => PrepareError::Closed,
        Error::RecordTooLarge => PrepareError::TooLarge,
        Error::BatchTooLarge => PrepareError::NeverFits,
        _ => PrepareError::Io,
    }
}

/// Why a participant wakes a coordinator whose PREPARE it refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WakeReason {
    /// It has room again, in room generation `generation` (D245).
    Room { generation: u64 },
    /// Its room will not free: it waits for room on a frozen clock with nothing in flight,
    /// the condition on which it refuses a waiting single (#70). The retries waiting on its
    /// room from before generation `generation` give up with `Busy` (D301).
    RoomGone { generation: u64 },
    /// The undecided shares the commit of `priority` overlapped are decided, or the older
    /// commit it waited behind has run its next attempt here (D249).
    Overlap { priority: CommitPriority },
    /// A share writing a row the commit of `priority` reads committed here, after its
    /// snapshot: its retry would fail validation, so it fails with `Conflict` now (D276).
    Doomed { priority: CommitPriority },
}

/// A decision as a participant applies it: the seqno and timestamp, the holders and the
/// completion (D263, D266, D278; all empty for an abort).
type Decided = (Seqno, Timestamp, Option<Holders>, Option<Arc<Completion>>);

/// Messages a shard handles. An engine enum, so the queue hot path has no boxing.
#[derive(Debug)]
pub(crate) enum ShardMsg {
    Commit(CommitReq),
    /// Boxed, so a queued message is sized for a single-shard commit.
    Coordinate(Box<CoordinateReq>),
    Prepare(PrepareReq),
    /// An external share (D329, [`CoordinateReq::external`]), logged as an external PREPARE
    /// (type 5). Boxed, and apart from `Prepare`: a field on `PrepareReq` grew every message
    /// by 8 bytes, which every commit paid in its inbox (#2000's callgrind).
    PrepareExternal(Box<(PrepareReq, Arc<ExternalReq>)>),
    /// `Engine::decide` of an externally prepared transaction (D329), to its coordinator:
    /// commit or abort the commit with id `id`. `reply` answers the commit's outcome; seqno
    /// 0 (never a commit's) when it isn't awaiting a decision here (decided already, or
    /// unknown), which the engine reports as not in doubt.
    ExternalDecide {
        id: Seqno,
        commit: bool,
        reply: Notifier<Result<Settled>>,
    },
    /// A read-only transaction's reads this shard owns, to validate and hold in memory
    /// (`Engine::hold_reads`, ICR 0140 amendment 1, D329 PR 2a). Boxed for the message size.
    HoldReads(Box<HoldReadsReq>),
    /// Ends read hold `.0` here; `.1` answers whether it was still held.
    ReleaseReads(Box<(u64, Option<Notifier<bool>>)>),
    Prepared {
        seqno: Seqno,
        from: ShardId,
        error: Option<PrepareError>,
    },
    /// A participant that refused a coordinator's PREPAREs tells it the refusal's cause is
    /// gone (D245, D249).
    Wake {
        from: ShardId,
        reason: WakeReason,
    },
    /// The commit of `priority` retries without this shard among its participants (D249):
    /// commits waiting here behind it stop waiting.
    Released {
        priority: CommitPriority,
    },
    Decide {
        seqno: Seqno,
        commit: bool,
        /// The seqno and timestamp a committed share applies at, picked at the decision
        /// (D263); 0 for an abort.
        apply_seqno: Seqno,
        commit_ts: Timestamp,
        coordinator: ShardId,
        /// The commit's priority (D249).
        priority: CommitPriority,
        /// The commit runs no further attempt (committed, failed, or given up): commits
        /// waiting behind it stop waiting (D249).
        last: bool,
        /// A commit's participants, the shards holding its writes at `apply_seqno`: the
        /// share's PREPARE leaves the log once each one's flushed-through seqno passes it
        /// (D266). `None` for an abort.
        participants: Option<Holders>,
        /// A commit's completion (D278): the participant that applies last releases the
        /// seqno and answers the client. `None` for an abort.
        completion: Option<Arc<Completion>>,
    },
    Applied {
        seqno: Seqno,
        from: ShardId,
        /// The participant could not apply its share (the data may be half applied there;
        /// the shard poisons itself) or had dropped it: the coordinator never acks `Ok`.
        error: Option<PrepareError>,
    },
    /// A WAL sync covering groups up to `group` finished.
    SyncDone {
        group: u64,
        result: std::result::Result<Lsn, pigeonhole_io::Error>,
        /// A group sync (D207): the one in flight, behind which later groups batch.
        group_sync: bool,
    },
    /// Freeze every non-empty active memtable and reply once everything frozen so far is
    /// in the manifest (`Engine::flush`).
    FlushAll {
        reply: Notifier<Result<()>>,
    },
    /// A flush task finished (its manifest commit succeeded, or it failed).
    Flushed {
        items: Vec<FlushedItem>,
        result: Result<ManifestVersion>,
        nanos: u64,
    },
    /// Sync the stream (a flush's durability barrier) and reply when done. `from` is the
    /// flushing shard: its own stream must be durable through everything appended, a peer's
    /// only through its cross-shard records (#847).
    SyncBarrier {
        reply: Notifier<Result<()>>,
        from: ShardId,
    },
    /// `from`'s checkpoint waits for this shard's flushed-through seqno to reach `through`
    /// (D266): answered with `FlushedThrough` once it does (at once if it has).
    AwaitFlushed {
        from: ShardId,
        through: Seqno,
    },
    /// The flushed-through seqno of shard `from` reached `through` (D266), the answer to an
    /// `AwaitFlushed`: cross records waiting for it may leave the log.
    FlushedThrough {
        from: ShardId,
        through: Seqno,
    },
    /// This shard's WAL stream's creation settled (D211): a checkpoint held back for it may
    /// be submitted.
    Created,
    /// Another shard's checkpoint is pinned by cross-shard commits up to `through`: flush
    /// whatever this shard holds of them (#137).
    Unpin {
        through: Seqno,
    },
    /// A `WalCheckpoint` edit for this stream is durable (or failed). `key` bounds the
    /// commits it passed, for the change feed (`ShardState::ckpt_key`; 0 with the feed off).
    Checkpointed {
        lsn: Lsn,
        key: Seqno,
        result: Result<ManifestVersion>,
    },
    /// The manifest changed: score the shard's slots for compaction, refresh stalls.
    Maintain,
    /// The running compaction submitted its commit: its output is the manifest request's
    /// now, so a close no longer waits for it (#991). `epoch` names the job (its
    /// `CompactionWork::epoch`): a stale message for an earlier job is ignored.
    CompactionCommitting {
        epoch: u64,
    },
    /// A compaction task finished.
    CompactionDone {
        inputs: Vec<SstId>,
        result: Result<ManifestVersion>,
        nanos: u64,
        /// Taken back from a background worker and dropped before its commit (D284): not
        /// a failure; the slot compacts again.
        reclaimed: bool,
    },
    /// Compact every slot of `table` (or all tables) into the last level (`Engine::compact`).
    CompactAll {
        table: Option<TableId>,
        reply: Notifier<Result<()>>,
    },
    /// Run a manifest pump (a request was queued).
    PumpManifest,
    /// Run a punch pass (D333; `Shared::maybe_punch` marked one running).
    Punch,
    /// A table was dropped: forget its tablets' memtables.
    DropTablets {
        tablets: Vec<TabletId>,
    },
    /// D331: write a Range Drop (type 7) at `seqno`, synced, on this shard's stream, and
    /// answer once it's written. The engine holds `seqno` and releases it once every stream
    /// has.
    RangeDrop {
        seqno: Seqno,
        range: Vec<u8>,
        reply: Notifier<Result<()>>,
    },
    /// Start-up work (spare WAL segments).
    Start,
    /// Nothing: forces a drain so deferred members form a group.
    Kick,
    /// A counter get's result to keep as a base in the active memtable (D291).
    CounterCheckpoint(Box<crate::read::CounterCheckpoint>),
    /// Run the next slice of WAL pin work: the pass in progress, or background indexing
    /// (D206, #474).
    PinSlice,
    /// A failed background compaction's backoff passed (on a moving clock): retry.
    RetryCompaction,
    /// A refused checkpoint's backoff passed (on a moving clock): retry.
    RetryCheckpoint,
    /// A failed flush's backoff passed: retry (issue #141).
    RetryFlush,
    /// The change feed's lazy flush is due (D310): write the buffered `None` records.
    FeedFlush,
    /// The change feed's background sync is due (D310, *T_sync*): sync what its synced
    /// hold covers.
    FeedSync,
    /// That sync finished.
    FeedSynced {
        ok: bool,
    },
    /// Split, merge or move tablets this shard owns (replies when done, if asked). Sent by
    /// `Engine::split_table` (benches presplit a table) and the test hooks; the balancer
    /// starts its own changes.
    TabletOp {
        op: TabletOpKind,
        reply: Option<Notifier<Result<()>>>,
    },
    /// A tablet change's manifest commit finished.
    TabletOpDone {
        result: Result<ManifestVersion>,
    },
    /// Run the balancer now (a test hook); replies once whatever it started is done.
    #[cfg_attr(not(feature = "test-hooks"), allow(dead_code))]
    Balance {
        reply: Option<Notifier<Result<()>>>,
    },
    /// Stop accepting writes, finish in-flight work, flush, checkpoint, sync, report.
    Close,
}

// ---------------------------------------------------------------------------------------
// Groups and two-phase commit state
// ---------------------------------------------------------------------------------------

#[derive(Debug)]
enum MemberKind {
    Single,
    Prepare {
        coordinator: ShardId,
        /// An external PREPARE's encoded share (D329: xid, participants, reads, then the
        /// batch, FORMAT §10.3), its record's body; `None` for a D263 PREPARE. Boxed, so the
        /// variant (and every member) keeps its size.
        #[allow(
            clippy::box_collection,
            reason = "one pointer, not a slice's two words: every member keeps its size"
        )]
        external: Option<Box<Vec<u8>>>,
    },
    /// `apply_seqno`: the seqno reserved at the decision, which the commit applies at
    /// (D263); the member's own `seqno` is the commit's id.
    CommitRecord {
        participants: Holders,
        apply_seqno: Seqno,
        /// D329: an External Abort (type 6), its `bytes` the encoded share (in
        /// `Bytes::Streams`), its `apply_seqno` the abort's own seqno, held until it is
        /// written and then released with nothing applied (ICR 0140's E1). A flag in the
        /// variant's padding, not a `Bytes` variant of its own: a fourth variant there made
        /// every match on a member's bytes dearer (#2000's callgrind on x86).
        external_abort: bool,
        /// D331: a Range Drop (type 7), its `bytes` the encoded range (in `Bytes::Streams`),
        /// its `seqno` and `apply_seqno` the drop's one seqno, which the engine holds and
        /// releases once every stream has written it. A flag beside `external_abort`, for
        /// the same reason.
        range_drop: bool,
    },
}

/// One record of a group: a commit, a participant's PREPARE, or a coordinator's COMMIT.
/// Group syncs a shard keeps in flight per stream before later groups batch behind them
/// (D207, decided by D221 from the reference machine's gate run). macOS: 1, since
/// `F_FULLFSYNC` serializes on the device, so a second sync in flight only queues. Elsewhere:
/// 2, since Linux file systems fold concurrent `fdatasync`s of one file into one journal
/// commit, so a second one in flight keeps the device busy; on the AX102 it came within 2% of
/// unlimited at 16 clients (p99 191 against 188 µs), and 1 lost 6% (p99 248 µs).
const GROUP_SYNC_DEPTH: u32 = if cfg!(target_os = "macos") { 1 } else { 2 };

/// The group syncs a shard keeps in flight per stream: 2, or 1 on macOS (D207, D221).
pub fn group_sync_depth() -> u32 {
    GROUP_SYNC_DEPTH
}

// Every member of every group is moved through the group commit: a field that grows it
// costs each commit (#2000's callgrind: 8 bytes were 55 instructions a commit). A growth
// fails the build here instead; to take one deliberately, measure the commit shapes.
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<Member>() == 232);
// Every commit is moved through a shard's inbox as a `ShardMsg`, sized for its largest
// variant: the same holds for it (#2000's callgrind: 8 bytes were about 75 instructions a
// commit on x86).
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<ShardMsg>() == 96);

#[derive(Debug)]
struct Member {
    kind: MemberKind,
    durability: Durability,
    seqno: Seqno,
    commit_ts: Timestamp,
    bytes: Bytes,
    reply: Reply,
    submitted_at: u64,
    validate: Option<Arc<Validate>>,
    predicate: Option<RowPredicate>,
    ticket: Option<CommitTicket>,
    /// Failed before being logged (not applied, resolved with this error).
    failed: Option<Error>,
    /// Arena bytes reserved for it until it is applied or dropped.
    reserved: usize,
    /// A PREPARE: the tablet map version its share was routed with (0 otherwise).
    map_version: u64,
    /// A retried cross-shard commit's carried-over state (`Retried`), back to its
    /// coordinator through routing.
    retry: Option<Box<Retried>>,
    /// When it first waited for arena room, as a `room_stamp` (0: it has not): it is refused
    /// with `Busy` once it has waited `write_stall_timeout_nanos` itself (D240), whatever
    /// room the shard freed for the members ahead of it meanwhile. Four bytes, in padding
    /// `Member` already had: every member is moved several times per group.
    room_since: u32,
    /// The token of admission's decode of its batch (`Dedup::decode`), which its apply
    /// reuses when nothing was decoded since (#1206); 0: none.
    decoded: u32,
    /// A single waiting for undecided shares: its id in `ShardState::waiting_singles` (0:
    /// it is not waiting). It waits only for the shares undecided on its rows when it
    /// started; shares that come after wait for it (D267).
    share_wait: u32,
    /// A single's rank in its group (D271 §1.4), from `touch_rows`: it is stamped
    /// `T0 + rank`. Kept apart from `commit_ts`, which stays 0 until the stamp, because
    /// `admit_against_guards` reads `commit_ts` as a timestamp when `wait_for_room` checks the
    /// group's admitted members again (#900).
    rank: u32,
    /// A PREPARE whose `Prepared` went out once it was appended, before its group's write
    /// (D279): its `settle` sends no second one.
    voted: bool,
}

#[derive(Debug)]
enum Bytes {
    Own(BatchBuilder),
    Shared(Arc<BatchBuilder>),
    /// A COMMIT record's encoded participant list.
    Streams(Vec<u8>),
}

impl Bytes {
    /// The batch: a builder's as it stands (it checked every mutation it took, so it needs
    /// no validating decode), anything else decoded as `BatchRef::new` does.
    fn batch(&self) -> pigeonhole_format::Result<BatchRef<'_>> {
        let built = match self {
            Bytes::Own(b) => b.batch(),
            Bytes::Shared(b) => b.batch(),
            Bytes::Streams(v) => return BatchRef::new(v),
        };
        debug_assert!(
            BatchRef::new(built.as_bytes()).is_ok(),
            "a builder holds only mutations it checked"
        );
        Ok(built)
    }

    fn as_slice(&self) -> &[u8] {
        match self {
            Bytes::Own(b) => b.batch().as_bytes(),
            Bytes::Shared(b) => b.batch().as_bytes(),
            Bytes::Streams(v) => v,
        }
    }
}

impl Member {
    fn single(req: CommitReq) -> Self {
        Member {
            kind: MemberKind::Single,
            durability: req.durability,
            seqno: 0,
            commit_ts: 0,
            retry: req.retry,
            bytes: Bytes::Own(req.bytes),
            reply: req.reply,
            submitted_at: req.submitted_at,
            validate: req.validate,
            predicate: req.predicate,
            ticket: None,
            failed: None,
            reserved: 0,
            map_version: req.map_version,
            room_since: 0,
            decoded: 0,
            share_wait: 0,
            rank: 0,
            voted: false,
        }
    }

    fn record(&self) -> Result<WalRecord<'_>> {
        Ok(match &self.kind {
            MemberKind::Single => WalRecord::Batch {
                seqno: self.seqno,
                commit_ts: self.commit_ts,
                batch: self.bytes.batch()?,
            },
            MemberKind::Prepare {
                coordinator,
                external: None,
            } => WalRecord::Prepare {
                seqno: self.seqno,
                commit_ts: self.commit_ts,
                coordinator: StreamId(u32::from(coordinator.0)),
                batch: self.bytes.batch()?,
            },
            MemberKind::Prepare {
                coordinator,
                external: Some(share),
            } => WalRecord::ExternalPrepare {
                seqno: self.seqno,
                coordinator: StreamId(u32::from(coordinator.0)),
                share: pigeonhole_format::wal::ExternalShare::decode(share, true)?,
            },
            MemberKind::CommitRecord {
                range_drop: true, ..
            } => WalRecord::RangeDrop {
                seqno: self.seqno,
                range: pigeonhole_format::wal::DroppedRange::decode(self.bytes.as_slice())?,
            },
            MemberKind::CommitRecord {
                apply_seqno,
                external_abort: true,
                ..
            } => WalRecord::ExternalAbort {
                seqno: self.seqno,
                abort_seqno: *apply_seqno,
                share: pigeonhole_format::wal::ExternalShare::decode(self.bytes.as_slice(), false)?,
            },
            MemberKind::CommitRecord { apply_seqno, .. } => WalRecord::Decision {
                seqno: self.seqno,
                apply_seqno: *apply_seqno,
                commit_ts: self.commit_ts,
                participants: StreamList::new(self.bytes.as_slice())?,
            },
        })
    }

    /// Whether the member needs a conditional check against the applied state.
    fn conditional(&self) -> bool {
        self.predicate.is_some() || self.validate.is_some()
    }
}

/// The column a predicate tests.
fn predicate_column(predicate: &Predicate) -> (FamilyId, &[u8]) {
    match predicate {
        Predicate::Exists { family, qualifier }
        | Predicate::Absent { family, qualifier }
        | Predicate::Value {
            family, qualifier, ..
        } => (*family, qualifier.as_slice()),
    }
}

/// Whether a member of `members` writes the cell `(family, qualifier)` of `row`: any mutation
/// of its column, or a delete of its family (a row delete is one per family, D10).
fn writes_cell<'a>(
    members: impl Iterator<Item = &'a Member>,
    table: TableId,
    row: &[u8],
    family: FamilyId,
    qualifier: &[u8],
) -> bool {
    // Every kind of mutation of the column writes the cell: a put, a merge operand (a counter
    // increment, at any bucket), a cell delete and a column delete all carry its qualifier. A
    // family marker (a family delete, or one of a row delete's, expanded per family before
    // routing, D10) writes every cell of its family.
    members
        .filter(|m| !matches!(m.kind, MemberKind::CommitRecord { .. }))
        .filter_map(|m| m.bytes.batch().ok())
        .any(|batch| {
            batch.iter().flatten().any(|mu| {
                mu.table == table
                    && mu.family == family
                    && mu.row == row
                    && (mu.kind == Kind::FamilyDelete || mu.qualifier == qualifier)
            })
        })
}

/// A group whose WAL sync is in flight.
#[derive(Debug)]
struct Group {
    id: u64,
    /// Lowest seqno the group reserved (its watermark), if any.
    first: Option<Seqno>,
    members: Vec<Member>,
    /// Some record of the group is past what the stream has written where a crash
    /// recovers it ([`pigeonhole_wal::Wal::written`]): its segment's header still waits for
    /// the previous rollover's sync (#19, D200). Such a group holds the watermark until it
    /// resolves; any other group is visible once applied (D227).
    unwritten: bool,
}

/// A cross-shard commit this shard coordinates.
#[derive(Debug)]
struct Coord {
    /// [`CoordinateReq::external`] (D329): once every participant prepared, the decision
    /// waits for `Engine::decide` instead of being taken here (`awaiting`).
    external: Option<Arc<ExternalReq>>,
    /// External and fully prepared: the caller was answered, and the `Coord` waits for its
    /// decide.
    awaiting: bool,
    participants: usize,
    durability: Durability,
    reply: Option<Notifier<Result<Settled>>>,
    submitted_at: u64,
    prepared: usize,
    applied: usize,
    failed: Option<Error>,
    decided: bool,
    /// Decided to commit: its COMMIT record is pending or logged.
    committing: bool,
    /// A participant answered a commit decision without applying its share (its close
    /// gave up, or its apply failed): the seqno stays held, so the commit is never
    /// visible half applied, and the caller gets `OutcomeUnknown` (D227, ICR 0038).
    not_applied: bool,
    shards: Vec<ShardId>,
    /// The request, kept for a retry when a participant refused with `Moved`.
    parts: Vec<(ShardId, Arc<BatchBuilder>)>,
    validate: Option<Arc<Validate>>,
    map_version: u64,
    /// Some participant refused this round, and what its retry waits for (`RetryWait`).
    refused: Option<RetryWait>,
    commit_ts: Timestamp,
    /// The seqno reserved and held at the decision (D263), 0 before.
    apply_seqno: Seqno,
    /// Once the DECISION is written to commit: the reply moved here (D278).
    completion: Option<Arc<Completion>>,
    epoch: u64,
    /// The commit's priority, the same across its retries (D249).
    priority: CommitPriority,
    /// Decided with the abort (D249): the commit gives up rather than retry (D241's
    /// timeout passed), so the `Decide` says it is the last attempt and the retry agrees.
    gives_up: bool,
    /// This attempt's number, from 1.
    attempt: u32,
    /// D286: a Buffered commit's `Decide`s went out at the decision, before its DECISION
    /// was written. Its `Completion` counts the DECISION as one more count-down, and the
    /// DECISION's settle must not send an abort after it.
    decide_sent: bool,
    /// D286: the DECISION settled (written or not). With `decide_sent`, every `Applied` can
    /// arrive first: the entry stays until both have happened (`finish_applied`).
    decision_settled: bool,
}

/// A cross-shard commit decided to commit, shared by its participants (D278): each one
/// counts down once its share is applied and in its published view, and the one that
/// reaches zero releases the seqno (`Reservation::release`) and answers the client, without
/// a hop back to the coordinator. A participant that cannot apply never counts down, so
/// the seqno stays held for good, and the coordinator answers `OutcomeUnknown` from its
/// `Applied` (`on_applied`), as for a shard's death.
#[derive(Debug)]
pub(crate) struct Completion {
    /// Participants yet to apply.
    remaining: AtomicU32,
    /// The seqno the commit applies at, held until `remaining` reaches zero.
    apply_seqno: Seqno,
    /// The coordinator, whose metrics count the commit.
    coordinator: ShardId,
    /// The answer: taken once, by the last participant or by the coordinator when the
    /// commit cannot finish.
    done: Mutex<Option<Done>>,
}

/// What a [`Completion`] answers the client with.
#[derive(Debug)]
struct Done {
    reply: Notifier<Result<Settled>>,
    durability: Durability,
    submitted_at: u64,
    /// The DECISION was written but its sync failed: committed, durability not promised.
    failed: Option<Error>,
}

impl Completion {
    /// Takes the answer, if nobody has yet.
    fn take(&self) -> Option<Done> {
        self.done
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

/// A PREPARE this shard refused because it overlapped an undecided share (D249).
#[derive(Debug)]
pub(crate) struct OverlapRefusal {
    /// Its coordinator, woken when the overlap clears.
    pub coordinator: ShardId,
    /// The refused commit's priority, which the wake names.
    pub priority: CommitPriority,
    /// The rows it reads and writes (`hash_row`): it may retry once no undecided share here
    /// holds any of them.
    pub rows: Vec<u64>,
    /// An older commit one of whose shares it overlapped, and that share's seqno: it waits
    /// for that commit's next attempt here to commit, or its last, or for it to retry
    /// elsewhere (`Released`), so the older one goes first (older-first, D249, D263).
    pub behind: Option<(CommitPriority, Seqno)>,
    /// Refused because it reads a row this waiting single writes (D267): woken when the
    /// single is logged (`end_single_wait`), not when the shares clear (0: not so refused).
    pub single: u32,
    /// Its validated reads (`None`: it reads nothing): once a share writing one of them
    /// commits here and the read is stale, it fails rather than retries (D276). A clone of
    /// the commit's shared reads (D275).
    pub validate: Option<Arc<Validate>>,
}

/// What a PREPARE refused over an overlap waits for (D249, D267).
#[derive(Debug, Clone, Copy)]
pub(crate) enum OverlapWait {
    /// The undecided shares it overlaps (older-first, D249).
    Shares,
    /// The refused reading commit of this priority that fences one of its rows: woken as
    /// behind that commit (its next attempt committing here, its last, or `Released`).
    Fence(CommitPriority),
    /// The waiting single that writes a row it reads.
    Single(u32),
}

/// A single waiting for undecided shares (D267, `ShardState::waiting_singles`).
#[derive(Debug)]
pub(crate) struct WaitingSingle {
    /// The undecided shares on its rows when it started waiting: it waits for these only.
    pub ahead: Vec<Seqno>,
    /// The rows it writes.
    pub writes: Vec<u64>,
    /// The rows it reads (its predicate row, its validated reads), sorted.
    pub reads: Vec<u64>,
    /// The rows it writes or reads.
    pub rows: Vec<u64>,
}

/// A share this shard prepared and holds until the decision.
#[derive(Debug)]
struct PreparedShare {
    /// An external transaction's share (D329): kept in doubt across a close and a reopen,
    /// and decided only by `Engine::decide`.
    external: Option<Arc<ExternalReq>>,
    bytes: Arc<BatchBuilder>,
    commit_ts: Timestamp,
    /// Arena bytes reserved until the decision.
    reserved: usize,
    /// Its rows are counted in `pending_rows` (from admission until the decision).
    tracked: bool,
    /// The rows its commit reads here (`hash_row`), counted in `pending_reads` while
    /// tracked (D263).
    reads: Vec<u64>,
    /// The tablets of this shard its commit reads (#2050), sorted: a tablet change touching
    /// one waits for the decision, as for a row it writes (`shares_touch_moving`). Hashes
    /// can't be routed to a tablet, so the reads are routed at admission (or reinstall).
    read_tablets: Vec<TabletId>,
    /// `PrepareReq::participants`.
    participants: Vec<ShardId>,
    /// `PrepareReq::priority` (D249).
    priority: CommitPriority,
    /// `PrepareReq::submitted_at` (D262).
    submitted_at: u64,
    /// Its PREPARE's group resolved: written, and past any segment header a sync still had
    /// to write (D200). Until then a decision parks in `parked` (D279).
    settled: bool,
    /// A decision that arrived before its PREPARE settled (D279: only a Buffered PREPARE that
    /// voted early, in a group resolved through a sync). `settle` runs it.
    parked: Option<Box<ParkedDecide>>,
    /// The change feed (D310): the end of this share's PREPARE record when it is a
    /// `Durability::None` or `Buffered` record the feed needs (its group syncs nothing), and
    /// whether it is `None` (written by no write of its own). A commit decision holds the
    /// feed's watermarks at its apply seqno until a write and a sync pass it.
    feed_end: Option<(Lsn, bool)>,
}

/// [`ShardMsg::HoldReads`]: hold `token`'s `reads` (the ones this shard owned when the
/// engine routed them), validated against `validate`'s snapshot.
#[derive(Debug)]
pub(crate) struct HoldReadsReq {
    pub token: u64,
    /// The snapshot's seqno, and its pin, which keeps the writes above it from being purged
    /// before they are looked for.
    pub validate: Arc<crate::write::Validate>,
    pub reads: Vec<crate::write::ReadKey>,
    /// Each read's tablet in the engine's view when it routed them, for a read of a table
    /// this shard's map doesn't have yet.
    pub tablets: Vec<TabletId>,
    pub reply: Notifier<Result<()>>,
}

/// A read hold this shard keeps (ICR 0140 amendment 1): its rows, counted in
/// `pending_reads`, and their tablets, which a tablet change gives up for.
#[derive(Debug)]
struct ReadHoldHere {
    /// `hash_row`, sorted.
    rows: Vec<u64>,
    tablets: Vec<TabletId>,
}

/// A `Decide` waiting for its share's PREPARE to settle (D279).
#[derive(Debug)]
struct ParkedDecide {
    commit: bool,
    at: Decided,
    coordinator: ShardId,
    priority: CommitPriority,
    last: bool,
}

/// A memtable with what flush and compaction need to know about it: the smallest user
/// timestamp written to it (a compaction's `GcPolicy::min_ts_above`, decision D70) and
/// whether it holds applied shares of cross-shard commits (a flush then syncs every stream
/// before it persists them).
#[derive(Debug)]
struct MemEntry {
    table: Memtable,
    min_ts: Timestamp,
    has_shares: bool,
    /// Holds a delete of any kind (the flush GC guard, #287).
    deletes: bool,
    /// Holds a cell whose versions may not follow seqno order (D273): one with an explicit
    /// timestamp, or one replayed (written before this open, possibly by a build before
    /// D271). Without it, every cell's first version holds its largest seqno, so read
    /// validation reads only that version (`conflicts`). The invariant this rests on: every
    /// write path that stamps a *default* timestamp goes through D271's allocator
    /// (`reserve_stamps`, `reserve_decision`), and anything else sets this flag. Counter
    /// families are the standing example: their writes carry D186's fixed timestamp as an
    /// explicit one. A future ingest or import path writing memtables directly must set it.
    explicit_ts: bool,
}

impl MemEntry {
    fn new(table: Memtable) -> Self {
        Self {
            table,
            min_ts: u64::MAX,
            has_shares: false,
            deletes: false,
            explicit_ts: false,
        }
    }

    fn max_seqno(&self) -> Seqno {
        self.table.seqno_range().map_or(0, |(_, max)| max)
    }
}

/// The flush GC guard (#287, see `docs/design/questions/engine.md`): whether no source of
/// slot `key` other than its memtable with root `root` can hold a delete, judged now on the
/// shard thread as the memtable is queued. The slot's other memtables (the active one
/// included: an applied cross-shard share can carry a seqno below the flushed memtable's),
/// every prepared share writing `key`'s family (it lands later, possibly under a lower
/// seqno; a share that does not decode counts), and every SST of the slot in `view`. Whatever
/// commits here afterwards has a seqno above the visible watermark, so above every entry of
/// the flushed memtable (it froze only once all of them were visible).
fn flush_guard(
    slot: &MemSlot,
    root: u32,
    prepared: &HashMap<Seqno, PreparedShare>,
    view: &View,
    key: (TabletId, FamilyId),
) -> bool {
    let mems = std::iter::once(&slot.active)
        .chain(&slot.frozen)
        .filter(|m| m.table.root() != root)
        .all(|m| !m.deletes);
    let shares = !prepared.values().any(|share| {
        share
            .bytes
            .batch()
            .iter()
            .any(|m| m.is_err() || m.is_ok_and(|m| m.family == key.1))
    });
    let ssts = view
        .ssts
        .family(key.0, key.1)
        .is_none_or(|fam| fam.iter().all(|s| s.meta.deletes == 0));
    mems && shares && ssts
}

/// A fresh purge guard (`purge_guard`, #287) for the flush of memtable `root` of `family`,
/// tracked in `guarded`.
fn guard_state(
    guarded: &mut Vec<(u32, FamilyId, Arc<PurgeGuard>)>,
    root: u32,
    family: FamilyId,
) -> Arc<PurgeGuard> {
    let state = Arc::new(PurgeGuard::new());
    guarded.retain(|g| g.0 != root);
    guarded.push((root, family, Arc::clone(&state)));
    state
}

/// Consecutive voided purges after which a slot compacts without one (#316). The purge
/// is left to a later compaction.
const PURGE_VOID_LIMIT: u32 = 3;

/// A bottommost compaction's purge guard (#316). Its purge assumed that nothing outside
/// its inputs has a timestamp below `min_ts_above`; a write in `family` with a timestamp
/// below that bound and at most `max_ts` (the newest input timestamp: a write above every
/// input changes nothing the purge drops) breaks that assumption.
#[derive(Debug)]
struct CompactionGuard {
    family: FamilyId,
    min_ts_above: Timestamp,
    max_ts: Timestamp,
    state: Arc<PurgeGuard>,
}

/// The memtables of one `(tablet, family)` on this shard.
#[derive(Debug)]
struct MemSlot {
    active: MemEntry,
    /// Newest first.
    frozen: Vec<MemEntry>,
    seal: Seal,
}

/// A closing shard flushes an active memtable in place when the arena has no chunk for its
/// replacement (snapshots may pin every retired memtable until the close returns, issue
/// #111): nothing writes to it any more, and the slot goes once its SST is in the manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Seal {
    /// The active memtable takes writes (or is empty).
    Open,
    /// The active memtable is frozen and queued for flushing, or being flushed.
    Flushing,
    /// Its SST is in the manifest: no view lists it again, and the slot is dropped once
    /// its older frozen memtables are flushed too.
    Flushed,
}

impl MemSlot {
    fn set(&self, shard: ShardId, flushed: &HashSet<(u16, u32)>) -> Arc<MemSet> {
        let mut readers = Vec::with_capacity(1 + self.frozen.len());
        let mut roots = Vec::with_capacity(1 + self.frozen.len());
        for m in self.unflushed(shard, flushed) {
            readers.push(m.table.reader());
            roots.push(m.table.root());
        }
        Arc::new(MemSet {
            shard,
            readers,
            roots,
        })
    }

    /// [`MemSlot::set`] for a view publish (#1228): `current`, the slot's set in the view
    /// being replaced, if it still lists exactly the slot's unflushed memtables, in order
    /// (the same memtables, compared by their pins, under the same #131 filter), else a new
    /// set. A reader is a live handle on its memtable, so an unchanged set reads exactly as
    /// a rebuilt one would. Taking it from the view, not a copy the slot keeps, leaves every
    /// pin to the views alone: a memtable a manifest commit dropped from the view
    /// (`ShardMems::without`) is released as before.
    fn published_set(
        &self,
        shard: ShardId,
        flushed: &HashSet<(u16, u32)>,
        current: Option<&Arc<MemSet>>,
    ) -> Arc<MemSet> {
        if let Some(c) = current {
            let mut now = self.unflushed(shard, flushed);
            let same = c
                .readers
                .iter()
                .all(|r| now.next().is_some_and(|m| r.reads(&m.table)))
                && now.next().is_none();
            if same {
                return Arc::clone(c);
            }
        }
        self.set(shard, flushed)
    }

    /// The readers of the memtables not yet in SSTs, active first.
    fn readers(&self, shard: ShardId, flushed: &HashSet<(u16, u32)>) -> Vec<MemtableReader> {
        self.unflushed(shard, flushed)
            .map(|m| m.table.reader())
            .collect()
    }

    /// The memtables not yet in SSTs, active first.
    fn unflushed<'a>(
        &'a self,
        shard: ShardId,
        flushed: &'a HashSet<(u16, u32)>,
    ) -> impl Iterator<Item = &'a MemEntry> {
        let active = (self.seal != Seal::Flushed).then_some(&self.active);
        active
            .into_iter()
            .chain(&self.frozen)
            .filter(move |m| !flushed.contains(&(shard.0, m.table.root())))
    }

    /// The smallest user timestamp and the smallest seqno (`None` when all are empty) in the
    /// memtables not yet in SSTs ([`unflushed`](Self::unflushed)).
    fn unflushed_mins(
        &self,
        shard: ShardId,
        flushed: &HashSet<(u16, u32)>,
    ) -> (Timestamp, Option<Seqno>) {
        self.unflushed(shard, flushed)
            .fold((Timestamp::MAX, None), |(ts, seqno), m| {
                let lo = m.table.seqno_range().map(|(lo, _)| lo);
                (ts.min(m.min_ts), seqno.into_iter().chain(lo).min())
            })
    }
}

/// The other sources of a counter family's slot when `target` is queued for flushing
/// (D287), as compaction lists them (D186's `GcPolicy::other_sources`): the slot's SSTs, with
/// their key and seqno ranges, and its other memtables (`others`; `target` itself is
/// skipped), any key. Frozen memtables are immutable, so their exact ranges; the active one
/// takes seqnos above its smallest from now on. Sources entirely above `target` are left
/// out, as compaction leaves out those above its inputs.
///
/// Every source lies entirely below or above `target`'s seqnos, so a flush combines all of
/// its operands within a stripe:
/// - older ones (the slot's SSTs, older frozen memtables) are below: a memtable freezes only
///   once all it holds is durable (D227), so no lower seqno lands in a newer one; a moved or
///   merged tablet's SSTs were flushed before the change;
/// - newer memtables are above, by the same rule;
/// - a cross-shard share not applied here yet lands above too: once decided, its apply
///   seqno is held (`CROSS_HELD`, D278) and `durable_seqno` stays below it, and `target`
///   froze at or below `durable_seqno`; undecided, its apply seqno is not reserved yet. So
///   prepared shares are not listed (their commit id, D263, is never applied).
///
/// Debug builds check the first two. Were one ever false, the GC would simply not combine
/// across the overlap. `None` for an empty memtable.
fn counter_sources<'a>(
    fam: Option<&FamilySsts>,
    target: &MemEntry,
    others: impl Iterator<Item = &'a MemEntry>,
) -> Option<Vec<pigeonhole_compaction::OtherSource>> {
    let (lo, hi) = target.table.seqno_range()?;
    let root = target.table.root();
    let ssts = fam
        .into_iter()
        .flat_map(|f| f.iter())
        .map(|s| pigeonhole_compaction::OtherSource {
            keys: Some((s.meta.smallest_key.clone(), s.meta.largest_key.clone())),
            seqnos: s.meta.seqno_range,
        });
    let mems = others.filter(|m| m.table.root() != root).filter_map(|m| {
        let (a, b) = m.table.seqno_range()?;
        let b = if m.table.is_frozen() { b } else { Seqno::MAX };
        Some(pigeonhole_compaction::OtherSource {
            keys: None,
            seqnos: (a, b),
        })
    });
    let sources: Vec<_> = ssts.chain(mems).filter(|o| o.seqnos.0 <= hi).collect();
    debug_assert!(
        sources.iter().all(|o| o.seqnos.1 < lo),
        "a source of the slot overlaps the flushed memtable's seqnos {lo}..={hi}: {:?}",
        sources
            .iter()
            .filter(|o| o.seqnos.1 >= lo)
            .map(|o| o.seqnos)
            .collect::<Vec<_>>()
    );
    Some(sources)
}

/// Finds or creates the slot of `(tablet, family)`; a split borrow so the arena stays usable.
fn slot_of<'a>(
    memtables: &'a mut BTreeMap<(TabletId, FamilyId), MemSlot>,
    arena: &mut ShardArena,
    view_dirty: &mut bool,
    key: (TabletId, FamilyId),
    tail_index: bool,
) -> Result<&'a mut MemSlot> {
    match memtables.entry(key) {
        std::collections::btree_map::Entry::Occupied(e) => Ok(e.into_mut()),
        std::collections::btree_map::Entry::Vacant(e) => {
            let active = MemEntry::new(new_memtable(arena, tail_index)?);
            *view_dirty = true;
            Ok(e.insert(MemSlot {
                active,
                frozen: Vec::new(),
                seal: Seal::Open,
            }))
        }
    }
}

/// Same-commit collapse scratch (decision D34): the last mutation per
/// `(table, family, row, qualifier, timestamp)` wins. Mutations are compared exactly (by the
/// bytes of their key parts, located by offset within the batch), with reusable buffers and
/// no per-cell allocation. The decode is the batch's only one on the shard (#1206): admission
/// (`reserve_room`) decodes a single into `keys`, and its apply reads them back when nothing
/// was decoded in between (`decoded`, the token the member carries); `apply` decodes again
/// otherwise.
#[derive(Debug, Default)]
struct Dedup {
    keys: Vec<MutKey>,
    /// The token of the decode `keys` holds, unresolved and unscanned (0: none).
    held: u32,
    /// The last token handed out.
    tokens: u32,
    order: Vec<u32>,
    loser: Vec<bool>,
    /// The batch failed to decode after `keys.len()` mutations.
    error: Option<pigeonhole_format::Error>,
    /// Some mutation of the batch carries its own timestamp, not the commit's (D273).
    explicit: bool,
}

/// A mutation of the batch, its parts located within the batch bytes.
#[derive(Debug, Clone, Copy)]
struct MutKey {
    table: u32,
    family: u32,
    kind: Kind,
    /// The timestamp it applies at (its own, or the commit's once `scan` resolves it).
    ts: Timestamp,
    /// It carries its own timestamp (D273), not the commit's.
    own_ts: bool,
    /// Its run of mutations to one row of one table: equal to the previous key's run
    /// exactly when its table and row bytes are the previous key's (#1206). The dedup's
    /// order check and apply's route and row-prefix reuse test it instead of the row bytes.
    run: u32,
    row: (u32, u32),
    qualifier: (u32, u32),
    value: (u32, u32),
}

impl MutKey {
    fn marker(&self) -> bool {
        self.kind == Kind::FamilyDelete
    }
}

/// `part` of the batch `bytes` (a `MutKey` span).
fn span(bytes: &[u8], (off, len): (u32, u32)) -> &[u8] {
    &bytes[off as usize..(off + len) as usize]
}

impl Dedup {
    /// Decodes `batch` (whose bytes are `bytes`) into `keys`, with the commit's timestamp
    /// not yet filled in, and returns the token naming this decode: a later `scan` given it
    /// reuses the keys if nothing was decoded since. Out of line: inlined into admission and
    /// apply, it grew `run_group`'s hot code, and ycsb-e on the box showed about 40% more
    /// instruction cache misses per cycle with 2-3% less throughput (#1287).
    #[inline(never)]
    fn decode(&mut self, batch: BatchRef<'_>, bytes: &[u8]) -> u32 {
        self.keys.clear();
        self.error = None;
        let base = bytes.as_ptr() as usize;
        let at = |part: &[u8]| -> (u32, u32) {
            let off = (part.as_ptr() as usize).wrapping_sub(base);
            (off as u32, part.len() as u32)
        };
        let mut explicit = false;
        let mut run = 0u32;
        let mut prev: Option<(u32, &[u8])> = None;
        for m in batch.iter() {
            let m = match m {
                Ok(m) => m,
                Err(e) => {
                    self.error = Some(e);
                    break;
                }
            };
            explicit |= m.ts.is_some();
            if prev.is_some_and(|(t, r)| t != m.table.0 || r != m.row) {
                run += 1;
            }
            prev = Some((m.table.0, m.row));
            self.keys.push(MutKey {
                table: m.table.0,
                family: m.family.0,
                kind: m.kind,
                ts: m.ts.unwrap_or(0),
                own_ts: m.ts.is_some(),
                run,
                row: at(m.row),
                qualifier: at(m.qualifier),
                value: at(m.value),
            });
        }
        self.explicit = explicit;
        self.tokens = self.tokens.wrapping_add(1).max(1);
        self.held = self.tokens;
        self.held
    }

    /// Fills the tables for `batch` (whose bytes are `bytes`), reusing the decode named by
    /// `token` if `keys` still holds it, at `commit_ts`. Returns whether any duplicate
    /// exists.
    fn scan(
        &mut self,
        batch: BatchRef<'_>,
        bytes: &[u8],
        commit_ts: Timestamp,
        token: u32,
    ) -> bool {
        if token == 0 || token != self.held {
            self.decode(batch, bytes);
        }
        self.held = 0;
        if !self.explicit {
            for k in &mut self.keys {
                k.ts = commit_ts;
            }
        } else {
            for k in self.keys.iter_mut().filter(|k| !k.own_ts) {
                k.ts = commit_ts;
            }
        }
        let n = self.keys.len();
        self.loser.clear();
        self.loser.resize(n, false);
        if n < 2 {
            return false;
        }
        let keys = &self.keys;
        let part = |at: (u32, u32)| span(bytes, at);
        let cmp = |a: &MutKey, b: &MutKey| {
            (a.table, a.family, a.marker())
                .cmp(&(b.table, b.family, b.marker()))
                .then_with(|| compare(part(a.row), part(b.row)))
                .then_with(|| compare(part(a.qualifier), part(b.qualifier)))
                .then_with(|| a.ts.cmp(&b.ts))
        };
        // Already strictly increasing (a row's cells in qualifier order, a sorted batch): no
        // two are equal, so nothing collapses and the sort is skipped. Within a run the
        // table and row are equal, so only the rest is compared.
        let next = |a: &MutKey, b: &MutKey| {
            if a.run == b.run {
                (a.family, a.marker())
                    .cmp(&(b.family, b.marker()))
                    .then_with(|| compare(part(a.qualifier), part(b.qualifier)))
                    .then_with(|| a.ts.cmp(&b.ts))
            } else {
                cmp(a, b)
            }
        };
        if keys.windows(2).all(|w| next(&w[0], &w[1]).is_lt()) {
            return false;
        }
        self.order.clear();
        self.order.extend(0..n as u32);
        self.order
            .sort_unstable_by(|a, b| cmp(&keys[*a as usize], &keys[*b as usize]).then(a.cmp(b)));
        let mut dup = false;
        let order = &self.order;
        for w in order.windows(2) {
            let (a, b) = (w[0] as usize, w[1] as usize);
            if cmp(&keys[a], &keys[b]).is_eq() {
                // Equal keys sort by index, so the earlier one loses to the later one.
                self.loser[a] = true;
                dup = true;
            }
        }
        dup
    }

    fn wins(&self, i: usize) -> bool {
        !self.loser.get(i).copied().unwrap_or(false)
    }
}

/// A row's hash for the admission sets (`touched`, `pending_rows`, `parked_rows`): one seeded
/// fast hasher for the process, so every shard hashes a row alike, and user row bytes cannot
/// be chosen to collide.
fn hash_row(table: TableId, row: &[u8]) -> u64 {
    static ROWS: std::sync::LazyLock<FastBuildHasher> =
        std::sync::LazyLock::new(FastBuildHasher::default);
    ROWS.hash_one((table.0, row))
}

/// Prepares spare WAL segments off the foreground loop (decision D35), in steps: the
/// zero-fill and the sync go to the I/O backend, and no step allocates more than one slot
/// or submits more than a few megabytes, so the task never holds its shard for long.
struct SpareTask {
    prep: pigeonhole_wal::SparePrep,
    waker: StdWaker,
    running: Arc<AtomicBool>,
}

impl Task for SpareTask {
    fn run(&mut self, _deadline_nanos: u64, waker: &TaskWaker) -> TaskPoll {
        match self.waker.poll(waker, &mut self.prep) {
            // A failed sync poisons the stream, and its next append or sync fails; a failed
            // allocation or write leaves the slots blank for a later attempt.
            Poll::Ready(_) => {
                self.running.store(false, Ordering::Release);
                TaskPoll::Done
            }
            // Woken by a write or the sync completing, or at once by the preparation itself
            // when it yields between steps.
            Poll::Pending => TaskPoll::Blocked,
        }
    }

    fn name(&self) -> &'static str {
        "wal-spares"
    }

    /// A segment rollover waits for its spare (D284): taken ahead of compactions on a
    /// worker.
    fn commit_path(&self) -> bool {
        true
    }
}

/// Sends its message to the shard once a deadline on the VFS clock passes (unless
/// cancelled).
///
/// On a real clock (`Vfs::clock_is_simulated` false) the timer sleeps until the deadline
/// at once and never gives up (#263). On a simulated clock it first polls the clock. Once
/// it sees the clock move it sleeps until the deadline
/// (`TaskPoll::SleepUntil`: the shard parks rather than spins, issue #89). The runtime runs a
/// sleeping task early when the clock has not moved since the shard went idle, and the timer
/// then polls again. After `STALL_TIMER_FROZEN_POLLS` polls in a row that see the clock
/// unchanged it gives up, records the reading and kicks the shard, which then applies its
/// frozen-clock fallback while the clock still reads the same (issue #70, D126): on a
/// frozen clock a polling timer would spin for ever, since the shard loop never reaches its
/// slice deadline either.
struct ClockTimer {
    vfs: VfsRef,
    release_at: u64,
    state: Arc<TimerState>,
    submitter: Submitter<ShardMsg>,
    /// Sent when the deadline passes.
    fire: Option<ShardMsg>,
    last_now: u64,
    frozen_polls: u32,
}

impl ClockTimer {
    fn new(
        vfs: &VfsRef,
        release_at: u64,
        state: Arc<TimerState>,
        submitter: Submitter<ShardMsg>,
        fire: ShardMsg,
    ) -> Self {
        Self {
            vfs: Arc::clone(vfs),
            release_at,
            state,
            submitter,
            fire: Some(fire),
            last_now: u64::MAX,
            frozen_polls: 0,
        }
    }
}

impl Task for ClockTimer {
    fn run(&mut self, _deadline_nanos: u64, waker: &TaskWaker) -> TaskPoll {
        if self.state.cancelled() {
            return TaskPoll::Done;
        }
        let now = self.vfs.monotonic_nanos();
        if now < self.release_at && !self.vfs.clock_is_simulated() {
            // A real clock always moves on, however coarse its ticks: sleep until the
            // deadline, never taking it as stopped (#263).
            if !self.state.sleep_with(waker.clone()) {
                return TaskPoll::Done;
            }
            return TaskPoll::SleepUntil(self.release_at);
        }
        if now < self.release_at {
            if now != self.last_now {
                let moved = self.last_now != u64::MAX;
                self.last_now = now;
                self.frozen_polls = 0;
                if !moved {
                    return TaskPoll::Pending;
                }
                // The clock moves on its own: sleep until the deadline.
                if !self.state.sleep_with(waker.clone()) {
                    return TaskPoll::Done;
                }
                return TaskPoll::SleepUntil(self.release_at);
            }
            self.frozen_polls += 1;
            if self.frozen_polls < STALL_TIMER_FROZEN_POLLS {
                return TaskPoll::Pending;
            }
            self.state.give_up(now);
            let _ = self.submitter.submit(ShardMsg::Kick);
            return TaskPoll::Done;
        }
        self.state.fire();
        if let Some(msg) = self.fire.take() {
            let _ = self.submitter.submit(msg);
        }
        TaskPoll::Done
    }

    fn name(&self) -> &'static str {
        "timer"
    }

    /// A timer stays on its shard (D284): it has nothing to offload, and it must fire
    /// whether or not any background worker is driven.
    fn offload(&self) -> bool {
        false
    }
}

/// Arena room a batch needs (`ShardState::arena_needed`).
#[derive(Debug, Clone, Copy)]
struct ArenaNeed {
    /// Worst-case bytes of free chunks it uses, on its own (in a group, `reserve_room` takes
    /// off the chunks an earlier single reserved, #749).
    bytes: usize,
    /// Chunks its largest entry takes (contiguous).
    run_chunks: usize,
    /// Chunks its smallest entry larger than a chunk takes (0 without one).
    min_large: usize,
    /// Chunks its allocations can take in all, for the run check (#141, #1403): 0 when no
    /// entry spans chunks (`run_chunks` 1), the only case where it isn't read.
    alloc_chunks: usize,
}

/// The memtable slots a group's singles have reserved chunks for (#749). The group's first
/// single reserves as a member on its own (every slot's run tail, a new slot's first chunk,
/// and the fresh-memtable and freeze chunks); a later one reserves its entries and the
/// chunks of slots no earlier single of the group touched, not the rest again. Every member
/// of a group is applied before anything else allocates from the arena or is admitted (the
/// freeze after the group comes last; `wait_for_room`'s freeze, before the applies, reads
/// only the total), and a member that fails once admitted fails the group or poisons the
/// shard: so the group needs its entries' bytes plus these chunks once in total, whichever
/// member carries them, and the arena bound holds for any sequence of entries into the same
/// memtables, whatever batches they came in (the memtable crate's
/// `a_batch_stays_within_the_engine_bound`). A PREPARE allocates nothing when its group
/// applies, and a DECISION applies its share (on a participant that is also the
/// coordinator) into room the share's PREPARE reserved in full on its own.
#[derive(Default)]
struct GroupRoom {
    /// The slots reserved for: the first single's, then any later single's new ones.
    slots: smallvec::SmallVec<[(TabletId, FamilyId); 4]>,
    /// Whether a single of the group reserved (and with it the fixed two chunks).
    fixed: bool,
}

/// A wait for a flush to free memtable arena room, with its timers: a commit's (a write
/// stall, counted in the metrics, from the first member that waits until none does,
/// `ShardState::room_wait`) or a `flush` or `compact` caller's while a freeze of every
/// memtable is starved of chunks (`ShardState::starve_wait`). Each waiter is refused with
/// `Busy` once it has waited `write_stall_timeout_nanos` itself (D124, D240). On a frozen
/// clock every waiter is also refused at once when nothing in flight can free room
/// (`ShardState::nothing_in_flight`, issues #70 and #116), and a commit after
/// `ROOM_FLUSH_ATTEMPTS` failed flushes in a row.
#[derive(Debug)]
struct StallWait {
    since: u64,
    /// The timeout timer, armed for the oldest waiter's deadline.
    timer: Arc<TimerState>,
    failed_flushes: u32,
    /// On a moving clock, kicks the shard to look for room again: room freed by a snapshot
    /// dropped on another thread or a reader process's unpin is not announced (issue #141).
    recheck: Option<Arc<TimerState>>,
    /// The re-check timer's last interval (the base doubling up to 100 times it).
    recheck_nanos: u64,
}

/// Spawns a timer that kicks shard `me` at `at`.
fn arm_kick(
    vfs: &VfsRef,
    at: u64,
    ctx: &mut ShardContext<'_, ShardMsg>,
    me: ShardId,
) -> Arc<TimerState> {
    let state = TimerState::new();
    ctx.spawn(Box::new(ClockTimer::new(
        vfs,
        at,
        Arc::clone(&state),
        ctx.submitter(me).clone(),
        ShardMsg::Kick,
    )));
    state
}

impl StallWait {
    fn new(since: u64, timer: Arc<TimerState>) -> Self {
        Self {
            since,
            timer,
            failed_flushes: 0,
            recheck: None,
            recheck_nanos: 0,
        }
    }

    /// A wait beginning at `now`, its timeout timer armed for `deadline`.
    fn start(
        now: u64,
        deadline: u64,
        vfs: &VfsRef,
        ctx: &mut ShardContext<'_, ShardMsg>,
        me: ShardId,
    ) -> Self {
        Self::new(now, arm_kick(vfs, deadline, ctx, me))
    }

    /// Arms the timeout timer for `deadline` in place of the current one.
    fn arm_timeout(
        &mut self,
        deadline: u64,
        vfs: &VfsRef,
        ctx: &mut ShardContext<'_, ShardMsg>,
        me: ShardId,
    ) {
        self.timer.cancel();
        self.timer = arm_kick(vfs, deadline, ctx, me);
    }

    /// The timeout timer fired for an earlier waiter's deadline, or gave up on a clock that
    /// has moved since (`frozen` false): it is armed again for the oldest waiter's, which
    /// began at `oldest`, unless that has passed too (the caller refuses its waiter).
    #[allow(clippy::too_many_arguments)]
    fn rearm_if_fired(
        &mut self,
        frozen: bool,
        now: u64,
        oldest: u64,
        timeout: u64,
        vfs: &VfsRef,
        ctx: &mut ShardContext<'_, ShardMsg>,
        me: ShardId,
    ) {
        if self.timer.finished() && !frozen && now.saturating_sub(oldest) < timeout {
            self.timer = arm_kick(vfs, oldest.saturating_add(timeout), ctx, me);
        }
    }

    /// Arms the re-check timer unless one is pending: it kicks the shard after 1 ms
    /// (`ROOM_RECHECK_NANOS`), then twice as long each time up to 100 times that, so freed
    /// room is seen within about 100 ms.
    fn arm_recheck(&mut self, vfs: &VfsRef, ctx: &mut ShardContext<'_, ShardMsg>, me: ShardId) {
        if self.recheck.as_ref().is_some_and(|t| !t.finished()) {
            return;
        }
        self.recheck_nanos = if self.recheck_nanos == 0 {
            ROOM_RECHECK_NANOS
        } else {
            self.recheck_nanos
                .saturating_mul(2)
                .min(ROOM_RECHECK_NANOS * ROOM_RECHECK_CAP)
        };
        let at = ctx.now_nanos().saturating_add(self.recheck_nanos);
        self.recheck = Some(arm_kick(vfs, at, ctx, me));
    }

    /// Whether the clock stopped at `now`: the timeout or the re-check timer gave up on this
    /// reading. The re-check timer counts too (#244): the timeout timer may have seen the
    /// clock move and be asleep towards a deadline the clock never reaches, and a shard
    /// kicked by each re-check never goes idle for it to be polled and notice.
    fn stopped(&self, now: u64) -> bool {
        self.timer.frozen(now) || self.recheck.as_ref().is_some_and(|t| t.frozen(now))
    }

    /// The wait is over: stops both timers.
    fn cancel(&self) {
        self.timer.cancel();
        if let Some(t) = &self.recheck {
            t.cancel();
        }
    }
}

/// A record of this stream the checkpoint cannot pass yet.
#[derive(Debug)]
struct Logged {
    /// Position just past the record.
    end: Lsn,
    /// Bytes logged on this shard before the record (`ShardState::log_bytes` when it was
    /// appended; records replayed at open count as none).
    pos: u64,
    seqno: Seqno,
    kind: LoggedKind,
}

/// The slots a logged single-shard commit wrote: inline for up to two (most commits write
/// one tablet's family), so logging a commit allocates nothing (#320).
type LoggedSlots = smallvec::SmallVec<[(TabletId, FamilyId); 2]>;

#[derive(Debug)]
enum LoggedKind {
    /// A single-shard commit writing to these slots.
    Single { slots: LoggedSlots },
    /// A participant's PREPARE writing to these slots.
    Prepare { slots: Vec<(TabletId, FamilyId)> },
    /// A coordinator's COMMIT decision: the shards holding the commit's writes, and the
    /// seqno they landed at (`None` for an incomplete commit found at replay, never needed).
    Commit {
        holders: Holders,
        apply: Option<Seqno>,
        /// Replayed at open (see `cross_wait`).
        replayed: bool,
    },
}

/// The shards holding a cross-shard commit's writes (D266): its participants, or, for a
/// record replayed at open, the shards the replay applied its shares to.
pub(crate) type Holders = Arc<[ShardId]>;

/// A slot's single-shard records in the checkpoint log (#175): their log indices in log
/// order (the records that left `log`, or whose writes to the slot are in SSTs, are dropped
/// from the front when a pass looks).
#[derive(Debug, Default)]
struct SlotLog {
    at: VecDeque<u64>,
}

/// Work units one WAL pin slice does per shard turn (D206, #474): records indexed, slots
/// examined, cross-shard records examined and ask pairs processed, each one unit. About
/// 40-60 µs on an Apple M5; a count rather than a clock, so runs stay deterministic.
const PIN_SLICE: usize = 1024;

/// A WAL pin pass in progress (D206): it selects the needed records logged before it
/// started (`end`) and below WAL position `below`, and works through them a slice per
/// shard turn.
#[derive(Debug)]
struct PinPass {
    below: u64,
    /// The log index of the first record logged after the pass started.
    end: u64,
    stage: PinStage,
    /// The highest seqno to ask each shard about.
    asks: BTreeMap<ShardId, Seqno>,
    /// Debug builds: what a scan of the whole log found when the pass started, and what
    /// the pass forced and saw (`check_pin_pass`); empty otherwise.
    check: PinCheck,
}

#[cfg(not(debug_assertions))]
#[derive(Debug, Default)]
struct PinCheck;

/// Slots, (shard, record seqno) asks, and the undecided PREPAREs, as sets (the debug
/// cross-check's). A PREPARE decided during a pass may ask peers the start's scan did not:
/// the check leaves those out.
#[cfg(debug_assertions)]
type PinSets = (
    BTreeSet<(TabletId, FamilyId)>,
    BTreeSet<(ShardId, Seqno)>,
    BTreeSet<Seqno>,
);

#[cfg(debug_assertions)]
#[derive(Debug, Default)]
struct PinCheck {
    start: PinSets,
    forced: BTreeSet<(TabletId, FamilyId)>,
    seen: BTreeSet<(ShardId, Seqno)>,
}

#[derive(Debug)]
enum PinStage {
    /// Indexing the records logged before the pass started.
    Index,
    /// Examining the slots of `slot_log` (listed when the stage began) from `at`.
    Slots {
        keys: Vec<(TabletId, FamilyId)>,
        at: usize,
    },
    /// Examining the selected cross-shard records past log index `after`.
    Cross { after: Option<u64> },
}

/// The per-shard token bucket on L0 depth (spec: Write path).
#[derive(Debug)]
struct Stall {
    /// Highest L0 score over the shard's slots (`CompactionPicker::score`).
    score: f64,
    tokens: f64,
    last_refill: u64,
    /// The timer that kicks the shard once a token is due.
    timer: Option<Arc<TimerState>>,
    /// When that timer's token is due (0 = no timer armed since the last refill after one).
    due: u64,
    /// When the current stall started (0 = none).
    since: u64,
}

impl Default for Stall {
    fn default() -> Self {
        Self {
            score: 0.0,
            tokens: STALL_CAPACITY,
            last_refill: 0,
            timer: None,
            due: 0,
            since: 0,
        }
    }
}

impl Stall {
    fn cancel_timer(&mut self) {
        if let Some(t) = self.timer.take() {
            t.cancel();
        }
        self.due = 0;
    }

    /// Adds the tokens the time since the last refill paid for at `rate` (groups per
    /// second), up to the capacity, and takes one if there is one.
    ///
    /// A timed wait can end late: a park's timeout rounds up to the platform's timer tick,
    /// about 15.6 ms on Windows, against the 250 µs a token takes at score 1. The refill
    /// after a late wake may then hold every token the wait paid for (one, plus the
    /// lateness at `rate`), and those stay until taken, so a stall admits at its designed
    /// rate whatever the tick (#149). A capacity of 8 alone admitted 8 groups a tick there,
    /// about a fifth of the designed rate. A wake on time changes nothing.
    fn refill_and_take(&mut self, now: u64, rate: f64) -> bool {
        let elapsed = now.saturating_sub(self.last_refill) as f64 / 1e9;
        self.last_refill = now;
        let mut cap = STALL_CAPACITY.max(self.tokens);
        if self.due != 0 && now >= self.due {
            let late = (now - self.due) as f64 / 1e9;
            cap = cap.max(1.0 + late * rate);
            self.due = 0;
        }
        self.tokens = (self.tokens + elapsed * rate).min(cap);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            return true;
        }
        false
    }

    /// When the next token is due at `rate`, from `now` (at least 1 µs ahead); recorded
    /// as the armed timer's deadline.
    fn arm(&mut self, now: u64, rate: f64) -> u64 {
        let wait = ((1.0 - self.tokens) / rate * 1e9) as u64;
        self.due = now + wait.max(1_000);
        self.due
    }
}

/// Where a shard is in its close sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CloseStage {
    Open,
    /// Writes refused; waiting for in-flight groups and cross-shard commits.
    Draining,
    /// Everything frozen; waiting for the flushes and the checkpoint exchange.
    Flushing,
    /// The final checkpoint edit is in flight.
    Checkpointing,
    Reported,
}

// ---------------------------------------------------------------------------------------
// The shard
// ---------------------------------------------------------------------------------------

/// The counters packing's measures difference between two balancer passes
/// (D217, D248, D256, D257), and the clock at the pass they were read.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BusyMark {
    /// `Submitter::busy_nanos`: the thread's turns.
    turns: u64,
    /// `Submitter::spin_nanos`: the thread's spin before parking (D198; traced, not a term
    /// since D257).
    spin: u64,
    /// `Submitter::pool_busy_nanos`: the pool's slices for this shard's tasks.
    pool: u64,
    /// `sync_busy_nanos`: the group syncs' in-flight time (D248).
    sync: u64,
    /// `commit_inflight_nanos`: the client commits' in-flight time (D257).
    inflight: u64,
    /// The clock at the pass.
    at: u64,
}

/// Everything one shard owns.
pub(crate) struct ShardState {
    pub(crate) id: ShardId,
    shared: Arc<Shared>,
    pub(crate) wal: Option<Box<dyn Wal>>,
    /// A wake is registered with the WAL stream for a hold-back (#19): it kicks the shard
    /// when the stream's wait ends, and clears this first. A stream can be blocked for two
    /// reasons (its header waits for a sync, or no spare is ready), and its wake covers the
    /// one it found. So a shard still held back once the wake has run registers again,
    /// and never waits on a wake already spent (#1403).
    wal_wake_armed: Arc<AtomicBool>,
    /// A write or sync failed: the stream is poisoned until reopen.
    poisoned: bool,
    /// End of the newest PREPARE or COMMIT record given a ticket since open. Other shards' flushes
    /// of cross-shard shares need the stream durable only through here, so a poisoned
    /// stream's barrier still holds for them once it is (5-6 5.1).
    cross_end: Lsn,
    /// After the close: whether the stream was durable through `cross_end` when dropped.
    cross_durable_at_close: bool,
    /// End of the newest record of any kind given a ticket since open. This shard's own
    /// flushes need the stream durable through here: a memtable may hold a `None` record
    /// still in the stream's buffer, or a written one not yet synced, and an SST must not
    /// make such a record durable in some of its slots while the log loses it (#847).
    stream_end: Lsn,
    /// After the close: whether the stream was durable through `stream_end` when dropped.
    stream_durable_at_close: bool,
    arena: ShardArena,
    chunk_size: usize,
    /// Ordered, so freezes and flushes visit slots in the same order on every run (#61).
    memtables: BTreeMap<(TabletId, FamilyId), MemSlot>,
    /// Retired memtables waiting for reader processes to release their views:
    /// `(view version that dropped them, token)`.
    retired: Vec<(u64, Retired)>,
    /// Routing, refreshed when the view's tablet map changes.
    tablets: Arc<TabletMap>,
    /// Members drained since the last group.
    pending: Vec<Member>,
    /// Emptied member vectors kept for the next group and `pending` (#320): a commit then
    /// allocates none for the group's bookkeeping.
    member_bufs: Vec<Vec<Member>>,
    /// Groups whose sync is in flight, oldest first.
    unresolved: VecDeque<Group>,
    /// Group syncs in flight (D207). Once there are `group_sync_depth` of them, a group that
    /// needs one batches behind them instead of starting its own, and the next sync covers
    /// every such group.
    group_syncs_in_flight: u32,
    /// [`group_sync_depth`], read once.
    group_sync_depth: u32,
    /// Groups batched behind the in-flight group sync wait in `unresolved` for the next.
    sync_wanted: bool,
    /// Group syncs' in-flight time (D248): the integral of `group_syncs_in_flight` over the
    /// shard's clock up to `sync_since`, when their number last changed.
    sync_nanos: u64,
    sync_since: u64,
    next_group: u64,
    /// The lowest seqno of a group whose WAL sync failed (D85): never durable, so the
    /// durable watermark stays below it for good (D227, ICR 0037).
    sync_failed_floor: Seqno,
    /// The durable watermark this shard last published: a publish that would store the
    /// same value skips the store (the commit path publishes after every group).
    published_durable: std::cell::Cell<Seqno>,
    /// The change feed's written hold (D310, shm `WRITTEN`): the lowest seqno whose fed
    /// `Durability::None` record this shard holds unwritten, `u64::MAX` for none (always,
    /// with the feed off), and the end of the last such record.
    feed_low: std::cell::Cell<Seqno>,
    feed_end: std::cell::Cell<Lsn>,
    /// The synced hold (shm `SYNCED`): the lowest seqno whose fed record this shard holds
    /// unsynced, `u64::MAX` for none. A durable feed stays below it until a sync covers it.
    feed_sync_low: std::cell::Cell<Seqno>,
    /// The records held since the shard last submitted a sync (#1415): their lowest seqno
    /// (`u64::MAX` for none) and the end of the last. A sync submission closes this bucket
    /// into `feed_sync_closed`, since that sync covers it.
    feed_sync_open_low: std::cell::Cell<Seqno>,
    feed_sync_end: std::cell::Cell<Lsn>,
    /// Closed buckets, oldest first, as `(lowest seqno, end)`: at most one per sync in
    /// flight. A completion drops those whose end it passed, and the hold moves up to the
    /// lowest seqno left, so it never waits for records that arrived during the sync.
    feed_sync_closed: std::cell::RefCell<std::collections::VecDeque<(Seqno, Lsn)>>,
    /// The lazy flush's timer (D310), armed only while `feed_low` holds something.
    feed_timer: Option<Arc<TimerState>>,
    /// The feed's background sync's timer (D310, *T_sync*), armed only while
    /// `feed_sync_low` holds something, and whether that sync is in flight.
    feed_sync_timer: Option<Arc<TimerState>>,
    feed_sync_inflight: bool,
    coord: HashMap<Seqno, Coord>,
    prepared: HashMap<Seqno, PreparedShare>,
    /// Queued or running flushes that may purge versions under the guard (#287), as
    /// `(memtable root, family, state)`: a delete in the family voids one before it installs,
    /// and waits while one installs.
    guarded: Vec<(u32, FamilyId, Arc<PurgeGuard>)>,
    /// Roots whose guarded flush a delete voided: flushed again without the guard.
    voided_roots: HashSet<u32>,
    /// The running compaction's purge guard (#316), when it is bottommost and purges
    /// below a `min_ts_above` it sampled at its plan: a write in the family that could
    /// land below that bound, among the inputs' timestamps, voids it before it installs and
    /// waits while it installs.
    compaction_guard: Option<CompactionGuard>,
    /// The running compaction submitted its commit (`CompactionCommitting`).
    compaction_committing: bool,
    /// Compactions started on this shard: the running one's tag for `CompactionCommitting`.
    compaction_epoch: u64,
    /// Consecutive voided compactions per slot: at `PURGE_VOID_LIMIT` the slot compacts
    /// without the purge below `min_ts_above` (and so without a guard), so a backfill
    /// written newest to oldest cannot keep it from installing.
    purge_voids: HashMap<(TabletId, FamilyId), u32>,
    /// Rows (hashed with their table) of prepared, undecided shares, with a count per row.
    pending_rows: FastMap<u64, u32>,
    /// Rows (hashed) undecided shares' commits read here, with a count per row (D263):
    /// a write to one waits for (or a PREPARE is refused until) the decision,
    /// since the share's seqno, reserved at the decision, would otherwise land above a write
    /// its validation never saw.
    pending_reads: FastMap<u64, u32>,
    /// The seqno each applied share (by its commit's id) landed at (D263), and the shards
    /// holding its commit's writes (D266), for the checks of its PREPARE record; dropped
    /// when the record leaves the log.
    /// A replayed record's holders may include this shard for another participant's share
    /// (`replayed`, see `cross_wait`).
    share_seqnos: FastMap<Seqno, (Seqno, Holders, bool)>,
    /// Since when a single has been held back behind an undecided share
    /// (`share_wait_nanos`, D263).
    share_wait_since: Option<u64>,
    /// Arena bytes reserved by admitted-but-unapplied members and undecided shares.
    reserved: usize,
    /// `(tablet, family)` slots whose active memtable crossed the freeze threshold.
    to_freeze: Vec<(TabletId, FamilyId)>,
    /// This shard's last default timestamp: its stamps strictly increase (D271's variant B,
    /// the reservation's `last`). Seeded from the manifest's `ts_floor` and raised by every
    /// replayed or applied record, so a cell's next stamp is above every earlier one here.
    last_stamp: Timestamp,
    key_buf: Vec<u8>,
    /// A cell's key past its last version, for read validation's seek (D273).
    seek_buf: Vec<u8>,
    dedup: Dedup,
    /// The row hashes of the member `reserve_room` sized last, for `touch_rows`.
    admit_rows: Vec<u64>,
    touched: FastMap<u64, u32>,
    /// The current group's distinct default timestamps (D271): one more than the largest rank
    /// `touch_rows` gave a single.
    group_k: u32,
    /// The rank `touch_rows` gave the group's last single (D271): the next is no lower.
    group_rank: u32,
    /// Rows of members this group held back for the next one (`run_group`).
    held_rows: FastSet<u64>,
    /// Slots the last `apply` wrote (deduplicated).
    touched_slots: Vec<(TabletId, FamilyId)>,
    /// A returning fold's seek key, kept between folds (D314).
    return_key: Vec<u8>,
    /// D290, with the row cache on: the rows the last `apply` wrote first in this commit
    /// (table, row within the batch) with their slot's value before it (`p < seqno`), for
    /// the write-through once the apply succeeded.
    cache_rows: Vec<(u32, (u32, u32), Seqno)>,
    /// D290: rows the last `apply` wrote after a commit with a higher seqno (`p > seqno`):
    /// their cached families go, applied or not.
    cache_stale: Vec<(u32, (u32, u32))>,
    closing: bool,
    close_stage: CloseStage,
    spares: Option<SpareSegments>,
    spares_running: Arc<AtomicBool>,
    /// The epoch of the segment the stream started at open: spares are prepared only once
    /// the stream is past half of it (#143).
    open_epoch: u32,
    /// A memtable was created or frozen since the last view publish.
    view_dirty: bool,
    /// Replaying the WAL at open: mutations at or below a slot's flushed seqno are skipped.
    replaying: bool,

    // ---- flush ----
    /// Every write to `(tablet, family)` with a seqno at or below this is in SSTs.
    flushed: HashMap<(TabletId, FamilyId), Seqno>,
    /// Frozen memtables not yet handed to a flush task.
    flush_queue: Vec<FlushItem>,
    /// Roots handed to the running flush task.
    flushing: Vec<u32>,
    flush_running: bool,
    /// `Engine::flush` callers waiting for every frozen memtable to reach the manifest, with
    /// when each asked (its own write-stall deadline in a starved freeze, D240).
    flush_waiters: Vec<(u64, Notifier<Result<()>>)>,
    /// A group is deferred until a flush frees arena room.
    wait_room: bool,
    /// The wait for arena room in progress: when it began and its timeout timer.
    room_wait: Option<StallWait>,
    /// A freeze waits for the watermark to pass the memtable (registered in `Shared`).
    freeze_deferred: bool,
    /// A freeze of every memtable (`flush`, `compact`, close) is still owed: some memtable
    /// held a seqno the watermark had not reached yet.
    freeze_all_pending: bool,
    /// The last freeze of every memtable left a non-empty one active: the arena had no
    /// chunk for its replacement (snapshots may pin the retired ones). `flush` and
    /// `compact` callers wait for it, and the freeze is tried again (issue #116).
    starved_all: bool,
    /// The wait of `flush` and `compact` callers for a chunk (`starved_all`): when it
    /// began and its timeout timer. It ends with `Busy` as a write stall does (D124, D126).
    starve_wait: Option<StallWait>,
    /// A flush failed while closing: the close gives up on flushing (the WAL keeps the data)
    /// and is not clean.
    flush_failed: bool,
    /// Flushes failed in a row (reset by one that succeeds).
    flush_failures: u32,
    /// After a failed flush, none starts until this timer fires (`RetryFlush`), so a device
    /// that keeps failing is not rewritten back to back (issue #141). On a frozen clock the
    /// timer gives up and the next flush trigger retries: retrying at once when it gives up
    /// would loop (it gives up within microseconds when the shard is driven in a loop).
    flush_retry: Option<Arc<TimerState>>,
    /// Tablets dropped since open: their records need no flush before a checkpoint.
    dropped: FastSet<TabletId>,

    // ---- checkpoints ----
    /// Records the checkpoint cannot pass, in log order.
    log: VecDeque<Logged>,
    /// The cross-shard records (PREPAREs and COMMITs) in `log`, by seqno, with how many
    /// there are (a coordinator logs both for its own share): `mark_aborted` asks it instead
    /// of scanning `log`, which holds every single-shard record too: a storm of refused
    /// rounds scanned it whole once per abort.
    log_cross: FastMap<Seqno, u8>,
    /// Bytes logged since open (record payloads plus a fixed overhead each): positions for
    /// the WAL pin limit (#137).
    log_bytes: u64,
    /// The log index of `log`'s front: records popped or cleared since open. A record keeps
    /// its index for as long as it is in `log`.
    log_base: u64,
    /// Per slot, the single-shard records that wrote it, so a WAL pin pass finds the slots
    /// pinning the checkpoint without scanning `log` (#175). Built lazily: a pass first
    /// indexes the records logged since the last one (`index_tail`), so logging a commit
    /// costs nothing more.
    slot_log: FastMap<(TabletId, FamilyId), SlotLog>,
    /// The log index up to which `slot_log` and `cross_log` are built.
    indexed_upto: u64,
    /// The WAL pin pass in progress (D206), and the position of the one asked for meanwhile.
    pin_pass: Option<PinPass>,
    pin_queued_own: Option<u64>,
    /// A `PinSlice` is queued to this shard.
    pin_slice_queued: bool,
    /// `log_bytes` below which background indexing cannot be due yet: one comparison per
    /// group until then.
    index_check_at: u64,
    /// The log indices of the cross-shard records (PREPAREs and COMMITs) still needed when
    /// a pass last looked, in log order. A record no longer needed never is again, so a pass
    /// drops it.
    cross_log: BTreeSet<u64>,
    /// Slots flushed because their records pinned the checkpoint, whatever their size,
    /// until their active memtable freezes.
    unpin: BTreeSet<(TabletId, FamilyId)>,
    /// More than one shard: cross-shard commits can run, and their timestamps are kept in
    /// seqno order with each participant's writes (D244).
    cross: bool,
    /// Coordinators whose PREPAREs this shard refused for arena room, told when room frees
    /// (D245), and the room free then (free bytes less reservations) at the latest such
    /// refusal: the refused share needed more.
    room_refused: Vec<ShardId>,
    room_refused_free: usize,
    /// This shard's room generation: a PREPARE refused for room carries it, and each
    /// room `Wake` this shard sends carries the next (D245).
    room_generation: u64,
    /// Per shard, the latest room generation its room `Wake` reported: a room retry waits
    /// for a later one than its refusal's.
    room_freed: Vec<u64>,
    /// Per shard, the latest room generation its `RoomGone` wake reported (D301): a room
    /// retry refused in an earlier generation gives up with `Busy`.
    room_gone: Vec<u64>,
    /// Coordinators whose PREPAREs this shard refused because they overlapped an undecided
    /// share (D249), told when the overlap clears.
    overlap_refused: Vec<OverlapRefusal>,
    /// Singles waiting for undecided shares, by `Member::share_wait` (D267).
    waiting_singles: FastMap<u32, WaitingSingle>,
    /// A row's waiting singles (any row they write or read).
    single_rows: FastMap<u64, Vec<u32>>,
    /// Read holds by token (ICR 0140 amendment 1, D329 PR 2a): a write to a held row is
    /// refused at once, as over an external share in doubt.
    read_holds: FastMap<u64, ReadHoldHere>,
    next_share_wait: u32,
    /// Refused commits that read, each older than every undecided share on its rows: while
    /// one is listed, a younger blind PREPARE on its rows is refused, not chained, so the
    /// row's chain drains and the refused commit gets in (D267). By priority, with its rows.
    reader_fences: Vec<(CommitPriority, Vec<u64>)>,
    /// Overlap wakes this coordinator heard before the refused round was decided (D249):
    /// `(participant, priority)`, consumed when its retry is queued.
    overlap_released: Vec<(ShardId, CommitPriority)>,
    /// Commits a participant found doomed (`WakeReason::Doomed`) while their round was
    /// undecided or aborting: they fail at the round's end instead of retrying (D276).
    doomed: Vec<CommitPriority>,
    /// DECISION members set aside while `Fault::HoldDecisionRecords` is on (D286's tests);
    /// they rejoin the end of `pending` at the first group after it is off.
    #[cfg(feature = "test-hooks")]
    held_decisions: Vec<Member>,
    /// Slots a wait for arena room picked to freeze, whatever their size, until their active
    /// memtable freezes: the largest ones, holding about half the arena (D124).
    room_freezes: BTreeSet<(TabletId, FamilyId)>,
    /// The last unpin pass forced every record below this position, at `log_bytes` equal
    /// to `unpin_at`.
    unpin_upto: u64,
    unpin_at: u64,
    /// End of the newest record ever appended to the stream.
    last_end: Option<Lsn>,
    /// The checkpoint the manifest holds.
    checkpoint: Lsn,
    /// The checkpoint the next edit should record (end of the longest unneeded prefix).
    checkpoint_candidate: Lsn,
    checkpoint_inflight: bool,
    checkpoint_dirty: bool,
    /// Records `advance_checkpoint` popped in this batch (against `CHECKPOINT_POP_BUDGET`;
    /// `end_batch` resets it).
    checkpoint_pops: usize,
    /// Handler work left for the next batch, and its kick (#763).
    continuations: Continuations,
    /// A wake is armed for the stream's creation to settle (D211, `advance_checkpoint`).
    creation_wake: bool,
    /// Prepares and commits of aborted or incomplete cross-shard commits (never needed).
    aborted: HashSet<Seqno>,
    /// D331: the Range Drops this shard is writing, each answered once its record is.
    range_drops: HashMap<Seqno, Notifier<Result<()>>>,
    /// The highest seqno this shard asked each peer to answer for (`AwaitFlushed`, D266),
    /// until the peer's `FlushedThrough` covers it.
    awaiting: BTreeMap<ShardId, Seqno>,
    /// The peers waiting for this shard's flushed-through seqno, each with the highest seqno
    /// it asked for (D266): answered by every publish that reaches it.
    f_waiters: BTreeMap<ShardId, Seqno>,
    /// The checkpoint's front is a cross record whose seqno is not visible yet: a
    /// visibility wake (`Wake::Shard`) is registered for it, and the kick looks again.
    ckpt_vis_wait: Option<Seqno>,
    /// The change feed's bound on what the checkpoint passed (D310 PR 3): the largest key
    /// (a single's seqno, a decided cross-shard commit's apply seqno) of any record popped
    /// from `log`. Every record before the checkpoint was popped, so none has a larger key.
    /// Kept only with the feed on.
    ckpt_key: Seqno,

    // ---- compaction and stalls ----
    /// Pickers by `CompactionStyle`: each family compacts by its own style.
    leveled: CompactionPicker,
    tiered: CompactionPicker,
    fifo: CompactionPicker,
    /// The slot a compaction task is running for.
    compaction: Option<(TabletId, FamilyId)>,
    /// The balancer chose a change that waits on the running compaction (its tablets'): it
    /// decides again as soon as that ends, before the next compaction is picked (#102).
    change_waits: bool,
    /// `Engine::compact` callers: `(table filter, reply, when it asked)`, served in order.
    compact_all: VecDeque<(Option<TableId>, Notifier<Result<()>>, u64)>,
    /// Slots the front `compact_all` request has rewritten (#805). A full compaction
    /// rewrites a lone SST or a last-level run that may hold purgeable entries (#820), but
    /// not in a slot this request already rewrote: that rewrite was its bottommost purge, and
    /// doing it again at once would meet the same bounds (snapshots, memtables, a voided
    /// purge), while an output that still looks purgeable (markers a snapshot needs, rows of
    /// several columns written while one lived) would loop. Cleared whenever a request leaves
    /// `compact_all`.
    full_purged: HashSet<(TabletId, FamilyId)>,
    /// The running compaction was started for the `compact_all` caller at the front: its
    /// failure is that caller's. A background compaction's failure is nobody's: it backs
    /// off (issue #141).
    compaction_full: bool,
    /// Blob GC planning (issues #33, #240).
    blob_gc: compact::BlobGc,
    /// Every slot due for a compaction is backing off after a failure, so no compaction can
    /// relieve an L0 stall now (set by `maintain`; D119, issue #141).
    due_backing_off: bool,
    /// Fires (`RetryCompaction`) at its deadline, the earliest end of a slot's backoff.
    backoff_timer: Option<(Arc<TimerState>, u64)>,
    /// Slots whose compaction failed: failures in a row and the time (VFS monotonic
    /// nanoseconds) before which no background compaction picks them again, so one slot
    /// that keeps failing does not stop compaction for the rest of the shard (issue #141).
    slot_backoff: FastMap<(TabletId, FamilyId), (u32, u64)>,
    /// The slots `maintain` scans, kept from one scan to the next so the scan does not
    /// allocate its list each time (#499).
    scan_slots: Vec<(TabletId, FamilyId)>,
    /// Each slot's levels for the pickers, refilled per slot by `maintain` (#499).
    scan_levels: Levels,
    /// Checkpoints refused in a row (a full disk), and the timer that retries the last one
    /// on a moving clock (an idle shard has no other event to retry it on).
    checkpoint_failures: u32,
    checkpoint_timer: Option<Arc<TimerState>>,
    stall: Stall,

    // ---- tablet changes and the balancer ----
    /// Tablets the running change splits, merges or moves.
    moving: FastSet<TabletId>,
    op: Option<ActiveOp>,
    op_queue: VecDeque<(TabletOpKind, Option<Notifier<Result<()>>>)>,
    /// Single-shard commits touching `moving` tablets, held (unlogged) until the change is
    /// done and then routed again.
    parked: Vec<Member>,
    parked_rows: FastSet<u64>,
    /// Fires when the oldest parked commit or retry reaches `write_stall_timeout_nanos`
    /// (its deadline, its state); both then fail with `Busy` (#102).
    tablet_timer: Option<(u64, Arc<TimerState>)>,
    /// The tablet map version as of the last change that handed a tablet to another shard
    /// (0: none). Commits routed with an older map may arrive for rows this shard no longer
    /// owns, so admission checks their routing; newer ones skip the check (#102).
    lost_version: u64,
    /// Cross-shard commits to retry once the tablet map changes.
    retries: Vec<CoordinateReq>,
    /// Slots whose SSTs, inherited from a split's parent, still hold a sibling's rows and so
    /// block a merge the balancer wants: rewritten when no other compaction is due (#95).
    cleanups: Vec<(TabletId, FamilyId)>,
    /// The next background compaction goes to a queued cleanup (they alternate with due
    /// compactions, so a busy shard never starves them).
    cleanup_turn: bool,
    /// Writes per tablet in the current balancer interval.
    loads: FastMap<TabletId, TabletLoad>,
    window_writes: u64,
    next_balance: u64,
    rng: u64,
    /// Moving average of `window_writes` over balancer intervals (#103).
    load_ewma: f64,
    /// Balancer passes run so far.
    balance_pass: u64,
    /// The pass at which each owned tablet arrived on this shard (0: held at the first pass).
    arrived: FastMap<TabletId, u64>,
    /// The clock when each owned tablet arrived on this shard (0: held at the first pass).
    arrived_at: FastMap<TabletId, u64>,
    /// The pass at which the balancer last started a move or a split over shards.
    skew_pass: Option<u64>,
    /// Consecutive balancer passes this shard's load was skewed (D214).
    skew_run: u64,
    /// Whether this shard acts on write skew: from `SKEW_PERSIST` skewed passes until its
    /// load falls below the stop ratio (D214).
    skew_active: bool,
    /// Shard 0's packing state as the balance log last printed it, and when (#1188): it
    /// prints on a change, else once a second. Untouched while the log is off.
    balance_logged: Option<(String, std::time::Instant)>,
    /// A slow moving average of the mean write load over the active shards, and whether the
    /// mean now is falling below it: then skewed passes don't count and no skew change is
    /// made (D224).
    mean_slow: f64,
    mean_falling: bool,
    /// The slow skew path (D224): a slow moving average of `window_writes`, the consecutive
    /// passes it was skewed, the pass of its last change, and whether this pass's decision
    /// came from it.
    load_slow: f64,
    slow_run: u64,
    slow_pass: Option<u64>,
    chose_slow: std::cell::Cell<bool>,
    /// Packing (D217): this shard's counters and clock at its last pass
    /// ([`BusyMark`]), the moving average of how busy it was, and, on shard 0 only
    /// (which decides for every shard and publishes it as `Shared::pack_k`), how many shards
    /// stay active (`0..pack_k`; 0 before the first decision) and the consecutive passes
    /// calling for more or fewer of them.
    busy_mark: Option<BusyMark>,
    busy_ewma: f64,
    /// The moving average of the mean number of client commits in flight at this shard
    /// (D257): the rise of `commit_inflight_nanos` over the interval, by Little's law.
    inflight_ewma: f64,
    /// The moving average of the thread's turn busy fraction, without the pool or sync terms
    /// (D251's hot test, which takes the larger of it and the stall term, D255).
    turn_ewma: f64,
    /// A hot-triggered growth of the active shards (D251): the hot shard and its turn busy
    /// fraction then (millionths). Another one needs that shard to have cooled since (what
    /// it shed helped), or another shard to be hot, so a hot spot more shards cannot cool
    /// grows `k` only once.
    hot_grew: Option<(usize, u64)>,
    /// The writers' stall term at the last pass, 0 or 1 (D255).
    stall_term: f64,
    /// The shard's stall count (`ShardMetrics::stalls`) at the last balancer pass, and which
    /// of the last 32 passes its writers stalled on (a stall began, or a wait was open; bit 0
    /// the last pass): the shard reads stalled on at least `PACK_STALL_PASSES` of the last
    /// `PACK_STALL_WINDOW` (D255).
    stall_events_mark: u64,
    stall_history: u32,
    /// A stall-driven growth's active shard count and the store's write rate then (D255):
    /// no shrink below that count while the store still writes at least half that rate,
    /// since the shards it spread to read idle once their writers stop stalling, and the
    /// stalls would return with the shrink.
    stall_floor: Option<(usize, u64)>,
    /// Consecutive balancer passes with no active shard stalling, and how many release the
    /// floor (D255): the stall's cause may go away with the load unchanged (a snapshot
    /// released, the pool caught up), and then the floor expires. Each release doubles the
    /// next window, up to `PACK_FLOOR_QUIET_MAX`.
    floor_quiet: u64,
    floor_quiet_needed: u64,
    /// The balancer pass at which the floor last expired on a quiet window (0: none since
    /// a release by a write drop): a stall-driven floor set within one window of it is the
    /// same cause coming back, and doubles the window; one set later starts from the base.
    floor_expired_pass: u64,
    /// Consecutive balancer passes the load has read as ramping: past `PACK_RAMP_MAX` the
    /// shrink counter runs again, so a load that only ever grows still packs.
    ramp_passes: u64,
    /// Balancer passes on which the store wrote (D255): the first shrink from the unpacked
    /// start waits for `PACK_FIRST_SHRINK_PASSES` of them, a slow-average window, since a
    /// load's phases dip between them for a few seconds and a pack on a dip moves every
    /// tablet twice (#734).
    writing_passes: u64,
    /// Shard 0's slow moving average (`SLOW_ALPHA`) of the store's commits in flight
    /// (D257): a first shrink from the unpacked start skips the window above when the slow
    /// and the fast concurrency call for the same active shards, since a concurrency that
    /// has held for the slow window is no dip between phases.
    inflight_slow: f64,
    /// Consecutive passes on which the slow and the fast concurrency called for the same
    /// active shards (D257): the window is skipped once they have agreed for a shrink
    /// count, not at the instant the fast average crosses the slow one after a dip.
    settled_passes: u64,
    /// The active shard count before the last shrink, the pass of that shrink and the
    /// store's write rate then (D255): a stall-driven growth within `PACK_SHRINK_UNDO` passes
    /// of it, with the store writing at least twice that rate, says the shrink was wrong,
    /// and goes straight back to that count rather than one shard per ten passes.
    shrunk_from: Option<(usize, u64, u64)>,
    pack_k: usize,
    /// Shard 0 only: `pack_k`, or the count a growth whose passes are accruing would reach,
    /// or the count a first pack from all `n` shards would reach (published as
    /// `Shared::pack_target`).
    pack_target: usize,
    pack_up: u64,
    pack_down: u64,
    /// Wakes the shard for its next balancer pass (#103).
    balance_timer: Option<Arc<TimerState>>,
    /// The current balancer interval: the base `balance_interval_nanos`, doubled after each
    /// idle pass up to 10 s (0 before the first pass).
    balance_interval: u64,
    /// `Shared::tablet_epoch` at the last balancer pass: a change since then ends the
    /// idle backoff.
    balance_epoch: u64,
}

impl std::fmt::Debug for ShardState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardState")
            .field("id", &self.id)
            .field("memtables", &self.memtables.len())
            .field("pending", &self.pending.len())
            .field("unresolved", &self.unresolved.len())
            .field("log", &self.log.len())
            .finish_non_exhaustive()
    }
}

impl ShardState {
    /// Where the balancer's current window opened (its last pass): commit rounds count in
    /// flight only from here ([`inflight_in_window`], #922).
    #[inline]
    fn window_start(&self) -> Option<u64> {
        self.busy_mark.as_ref().map(|m| m.at)
    }

    pub(crate) fn new(
        id: ShardId,
        shared: Arc<Shared>,
        region: ArenaRegion,
        chunk_size: usize,
        tablets: Arc<TabletMap>,
        last_stamp: Timestamp,
    ) -> Self {
        let leveled = CompactionPicker::new(CompactionStyle::Leveled, shared.picker.clone());
        let tiered = CompactionPicker::new(CompactionStyle::Tiered, shared.picker.clone());
        let fifo = CompactionPicker::new(CompactionStyle::FifoByTime, shared.picker.clone());
        let shards = shared.shards;
        let cross = shards > 1;
        // The arena keeps the shard's metrics' free bytes current itself, only as chunks
        // are taken and given back (D316 A2): nothing per commit or per batch.
        let mut arena = ShardArena::new(region, chunk_size);
        let metrics = &shared.metrics[usize::from(id.0)];
        metrics
            .memtable_limit
            .store(arena.region().len() as u64, Ordering::Relaxed);
        arena.set_free_sink(Arc::clone(&metrics.memtable_free));
        let shard = Self {
            cross,
            id,
            shared,
            wal: None,
            wal_wake_armed: Arc::new(AtomicBool::new(false)),
            poisoned: false,
            cross_end: Lsn::default(),
            cross_durable_at_close: false,
            stream_end: Lsn::default(),
            stream_durable_at_close: false,
            arena,
            chunk_size,
            memtables: BTreeMap::new(),
            retired: Vec::new(),
            tablets,
            pending: Vec::new(),
            member_bufs: Vec::new(),
            unresolved: VecDeque::new(),
            group_syncs_in_flight: 0,
            group_sync_depth: group_sync_depth(),
            sync_wanted: false,
            sync_nanos: 0,
            sync_since: 0,
            next_group: 1,
            sync_failed_floor: u64::MAX,
            published_durable: std::cell::Cell::new(u64::MAX),
            feed_low: std::cell::Cell::new(u64::MAX),
            feed_end: std::cell::Cell::new(Lsn::default()),
            feed_sync_low: std::cell::Cell::new(u64::MAX),
            feed_sync_open_low: std::cell::Cell::new(u64::MAX),
            feed_sync_end: std::cell::Cell::new(Lsn::default()),
            feed_sync_closed: std::cell::RefCell::default(),
            feed_timer: None,
            feed_sync_timer: None,
            feed_sync_inflight: false,
            coord: HashMap::new(),
            prepared: HashMap::new(),
            guarded: Vec::new(),
            voided_roots: HashSet::new(),
            compaction_guard: None,
            compaction_committing: false,
            compaction_epoch: 0,
            purge_voids: HashMap::new(),
            pending_rows: FastMap::default(),
            pending_reads: FastMap::default(),
            share_seqnos: FastMap::default(),
            share_wait_since: None,
            reserved: 0,
            to_freeze: Vec::new(),
            last_stamp,
            key_buf: Vec::new(),
            seek_buf: Vec::new(),
            dedup: Dedup::default(),
            admit_rows: Vec::new(),
            touched: FastMap::default(),
            group_k: 1,
            group_rank: 0,
            held_rows: FastSet::default(),
            touched_slots: Vec::new(),
            return_key: Vec::new(),
            cache_rows: Vec::new(),
            cache_stale: Vec::new(),
            closing: false,
            close_stage: CloseStage::Open,
            spares: None,
            spares_running: Arc::new(AtomicBool::new(false)),
            open_epoch: 0,
            view_dirty: false,
            replaying: true,
            flushed: HashMap::new(),
            flush_queue: Vec::new(),
            flushing: Vec::new(),
            flush_running: false,
            flush_waiters: Vec::new(),
            wait_room: false,
            room_wait: None,
            freeze_deferred: false,
            freeze_all_pending: false,
            starved_all: false,
            starve_wait: None,
            flush_failed: false,
            flush_failures: 0,
            flush_retry: None,
            dropped: FastSet::default(),
            log: VecDeque::new(),
            log_cross: FastMap::default(),
            log_bytes: 0,
            log_base: 0,
            slot_log: FastMap::default(),
            indexed_upto: 0,
            pin_pass: None,
            pin_queued_own: None,
            pin_slice_queued: false,
            index_check_at: 0,
            cross_log: BTreeSet::new(),
            unpin: BTreeSet::new(),
            room_freezes: BTreeSet::new(),
            room_refused: Vec::new(),
            room_refused_free: 0,
            room_generation: 0,
            room_freed: vec![0; shards],
            room_gone: vec![0; shards],
            overlap_refused: Vec::new(),
            waiting_singles: FastMap::default(),
            single_rows: FastMap::default(),
            read_holds: FastMap::default(),
            next_share_wait: 0,
            reader_fences: Vec::new(),
            overlap_released: Vec::new(),
            doomed: Vec::new(),
            #[cfg(feature = "test-hooks")]
            held_decisions: Vec::new(),
            unpin_upto: 0,
            unpin_at: 0,
            last_end: None,
            checkpoint: Lsn::default(),
            checkpoint_candidate: Lsn::default(),
            checkpoint_inflight: false,
            checkpoint_dirty: false,
            checkpoint_pops: 0,
            continuations: Continuations::default(),
            creation_wake: false,
            aborted: HashSet::new(),
            range_drops: HashMap::new(),
            awaiting: BTreeMap::new(),
            f_waiters: BTreeMap::new(),
            ckpt_vis_wait: None,
            ckpt_key: 0,
            leveled,
            tiered,
            fifo,
            compaction: None,
            change_waits: false,
            compact_all: VecDeque::new(),
            full_purged: HashSet::new(),
            compaction_full: false,
            blob_gc: compact::BlobGc,
            due_backing_off: false,
            backoff_timer: None,
            slot_backoff: FastMap::default(),
            scan_slots: Vec::new(),
            scan_levels: Levels::default(),
            checkpoint_failures: 0,
            checkpoint_timer: None,
            stall: Stall::default(),
            moving: FastSet::default(),
            op: None,
            op_queue: VecDeque::new(),
            parked: Vec::new(),
            parked_rows: FastSet::default(),
            tablet_timer: None,
            lost_version: 0,
            retries: Vec::new(),
            cleanups: Vec::new(),
            cleanup_turn: false,
            loads: FastMap::default(),
            window_writes: 0,
            next_balance: 0,
            rng: 0x9E37_79B9_7F4A_7C15 ^ (u64::from(id.0) + 1),
            load_ewma: 0.0,
            balance_pass: 0,
            arrived: FastMap::default(),
            arrived_at: FastMap::default(),
            skew_pass: None,
            skew_run: 0,
            skew_active: false,
            balance_logged: None,
            mean_slow: 0.0,
            mean_falling: false,
            load_slow: 0.0,
            slow_run: 0,
            slow_pass: None,
            chose_slow: std::cell::Cell::new(false),
            busy_mark: None,
            busy_ewma: 0.0,
            inflight_ewma: 0.0,
            turn_ewma: 0.0,
            hot_grew: None,
            stall_term: 0.0,
            stall_events_mark: 0,
            stall_history: 0,
            stall_floor: None,
            floor_quiet: 0,
            floor_quiet_needed: 0,
            floor_expired_pass: 0,
            ramp_passes: 0,
            writing_passes: 0,
            inflight_slow: 0.0,
            settled_passes: 0,
            shrunk_from: None,
            pack_k: 0,
            pack_target: 0,
            pack_up: 0,
            pack_down: 0,
            balance_timer: None,
            balance_interval: 0,
            balance_epoch: 0,
        };
        shard.publish_arena();
        shard
    }

    /// Test hook: the arena's free bytes, largest free run, size and reserved room, as one
    /// snapshot (`Engine::arena_free`, `Engine::arena_reserved`), from the shard's
    /// construction on. Nothing without test hooks.
    fn publish_arena(&self) {
        #[cfg(feature = "test-hooks")]
        {
            *self.shared.metrics[usize::from(self.id.0)]
                .hooks
                .arena
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = (
                self.arena.free_bytes() as u64,
                self.arena.largest_free_run() as u64,
                self.arena.region().len() as u64,
                self.reserved as u64,
                self.flush_running || !self.flush_queue.is_empty(),
            );
        }
    }

    pub(crate) fn set_wal(&mut self, wal: Box<dyn Wal>) {
        if let Some(tracker) = wal.io_tracker()
            && let Some(slot) = self.shared.wal_io.get(usize::from(self.id.0))
        {
            let _ = slot.set(tracker);
        }
        self.spares = wal.spares();
        self.open_epoch = wal.written().epoch();
        self.wal = Some(wal);
    }

    /// The per-slot flushed seqnos and this stream's checkpoint, from the manifest at open.
    pub(crate) fn set_recovery_state(
        &mut self,
        flushed: HashMap<(TabletId, FamilyId), Seqno>,
        checkpoint: Lsn,
        end: Option<Lsn>,
    ) {
        self.flushed = flushed;
        self.checkpoint = checkpoint;
        self.checkpoint_candidate = checkpoint;
        self.last_end = end;
    }

    /// Replay is over: later applies are live.
    pub(crate) fn finish_replay(&mut self) {
        self.replaying = false;
    }

    /// Whether tablets may split, merge and move (`EngineOptions::tablet_changes`). Off, a
    /// table is one tablet on shard `tablet % shards` for ever.
    pub(crate) fn tablets_on(&self) -> bool {
        self.shared.balance.enabled
    }

    /// The largest seqno at or below which every write this shard will hold is in a
    /// durable SST (`Shared::flushed_through`): one below the oldest entry of its unflushed
    /// memtables (`MemSlot::unflushed`: an active memtable whose SST is in the manifest, or
    /// a frozen one listed in `flushed_roots`, does not count), and at most the visible
    /// watermark. A write at or below the visible watermark can no longer reach this shard's
    /// memtables: a cross-shard share's seqno stays held by its coordinator until every
    /// participant has applied it, a single's is behind this shard's pending watermark from
    /// its reservation, and a tablet changes shard only once its memtables are flushed.
    fn flushed_through(&self, oldest_unflushed: Option<Seqno>) -> Seqno {
        let vis = self.shared.shm.visible_seqno();
        oldest_unflushed.map_or(vis, |o| o.saturating_sub(1).min(vis))
    }

    /// The oldest entry of this shard's unflushed memtables (`MemSlot::unflushed`), if any.
    fn oldest_unflushed(&self) -> Option<Seqno> {
        self.shared.flushed_roots.read(|flushed| {
            self.memtables
                .values()
                .flat_map(|slot| slot.unflushed(self.id, flushed))
                .filter_map(|m| m.table.seqno_range().map(|(min, _)| min))
                .min()
        })
    }

    /// The oldest entry of this shard's unflushed memtables, and the slots whose open active
    /// memtable holds an entry at or below `through`: freezing those lets the flushed-through
    /// seqno pass `through` once their flushes land (frozen memtables are flushing already).
    fn unflushed_through(&self, through: Seqno) -> (Option<Seqno>, Vec<(TabletId, FamilyId)>) {
        let mut forced = Vec::new();
        let oldest = self.shared.flushed_roots.read(|flushed| {
            let mut oldest: Option<Seqno> = None;
            for (key, slot) in &self.memtables {
                for m in slot.unflushed(self.id, flushed) {
                    let Some((min, _)) = m.table.seqno_range() else {
                        continue;
                    };
                    oldest = Some(oldest.map_or(min, |o| o.min(min)));
                    if min <= through
                        && slot.seal == Seal::Open
                        && std::ptr::eq(m, &slot.active)
                        && !forced.contains(key)
                    {
                        forced.push(*key);
                    }
                }
            }
            oldest
        });
        (oldest, forced)
    }

    /// This shard's last published flushed-through seqno.
    fn published_flushed_through(&self) -> Seqno {
        self.shared
            .flushed_through
            .get(usize::from(self.id.0))
            .map_or(0, |f| f.0.load(Ordering::Relaxed))
    }

    /// Publishes `flushed_through` (Release) and answers the peers waiting for it. It never
    /// decreases; a lower value would break the bound itself, so it is asserted, not clamped.
    fn publish_flushed_through(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        self.publish_flushed_through_from(self.oldest_unflushed(), ctx);
    }

    /// `publish_flushed_through` with this shard's oldest unflushed entry already found.
    /// Returns the value published (0 on a reader's state, which publishes nothing).
    fn publish_flushed_through_from(
        &mut self,
        oldest_unflushed: Option<Seqno>,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) -> Seqno {
        let f = self.store_flushed_through(oldest_unflushed);
        self.answer_flushed_waiters(f, ctx);
        f
    }

    /// Answers each peer waiting for this shard's flushed-through seqno that `f` reaches.
    fn answer_flushed_waiters(&mut self, f: Seqno, ctx: &mut ShardContext<'_, ShardMsg>) {
        if self.f_waiters.is_empty() {
            return;
        }
        let due: smallvec::SmallVec<[ShardId; 4]> = self
            .f_waiters
            .iter()
            .filter(|&(_, &through)| through <= f)
            .map(|(&q, _)| q)
            .collect();
        for q in due {
            self.f_waiters.remove(&q);
            self.send(
                q,
                ShardMsg::FlushedThrough {
                    from: self.id,
                    through: f,
                },
                ctx,
            );
        }
    }

    /// `from`'s checkpoint waits for this shard's flushed-through seqno to reach `through`
    /// (D266). With nothing unflushed at or below `through`, only the visible watermark
    /// capped the last publish (`from` asks only for visible seqnos): publish again, rather
    /// than flush. Otherwise the answer waits for the flushes that are due anyway; an `Unpin`
    /// forces them.
    fn on_await_flushed(
        &mut self,
        from: ShardId,
        through: Seqno,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        let w = self.f_waiters.entry(from).or_insert(through);
        *w = (*w).max(through);
        let f = self.published_flushed_through();
        if f >= through {
            self.answer_flushed_waiters(f, ctx);
            return;
        }
        let oldest = self.oldest_unflushed();
        if oldest.is_none_or(|o| o > through) {
            self.publish_flushed_through_from(oldest, ctx);
        }
    }

    /// The checkpoint stopped at a cross record whose other holders' flushed-through seqnos
    /// are behind (D266): ask each such peer to answer once its seqno passes the record's
    /// (`AwaitFlushed`), once per peer and seqno. A peer's bound never passes the visible
    /// watermark, so a seqno not yet visible is waited for first: a visibility wake
    /// (`Wake::Shard`) looks again.
    fn await_front(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        let Some(front) = self.log.front() else {
            return;
        };
        let Some((at, holders, _)) = self.cross_wait(front) else {
            return;
        };
        let behind: smallvec::SmallVec<[ShardId; 4]> = self
            .peers_behind(holders, at)
            .filter(|q| self.awaiting.get(q).is_none_or(|&asked| asked < at))
            .collect();
        if behind.is_empty() {
            return;
        }
        if self.shared.shm.visible_seqno() < at {
            if self.ckpt_vis_wait != Some(at) {
                self.ckpt_vis_wait = Some(at);
                let id = self.id.0;
                self.shared.waiters.register(
                    crate::watermark_waiters::shard_key(id),
                    at,
                    Wake::Shard(id),
                );
                // A publish that missed the registration is seen here.
                if self.shared.shm.visible_seqno() >= at {
                    let _ = ctx.submitter(self.id).submit(ShardMsg::Kick);
                }
            }
            return;
        }
        for q in behind {
            self.awaiting.insert(q, at);
            self.send(
                q,
                ShardMsg::AwaitFlushed {
                    from: self.id,
                    through: at,
                },
                ctx,
            );
        }
    }

    /// Stores `flushed_through` from this shard's oldest unflushed entry; returns it.
    fn store_flushed_through(&mut self, oldest_unflushed: Option<Seqno>) -> Seqno {
        let f = self.flushed_through(oldest_unflushed);
        let Some(slot) = self.shared.flushed_through.get(usize::from(self.id.0)) else {
            return 0;
        };
        let was = slot.0.load(Ordering::Relaxed);
        debug_assert!(
            f >= was,
            "shard {}: flushed-through seqno went back from {was} to {f}",
            self.id.0
        );
        trace!("shard {} flushed through {f}", self.id.0);
        slot.0.store(f, Ordering::Release);
        f
    }

    /// This shard's last default timestamp (seeded from replay): open seeds the allocator's
    /// `H` from every shard's (D271).
    pub(crate) fn last_stamp(&self) -> Timestamp {
        self.last_stamp
    }

    /// The memtable sets of this shard, for a view.
    pub(crate) fn mem_sets(&self) -> Vec<((TabletId, FamilyId), Arc<MemSet>)> {
        self.shared.flushed_roots.read(|flushed| {
            self.memtables
                .iter()
                .map(|(k, slot)| (*k, slot.set(self.id, flushed)))
                .collect()
        })
    }

    /// Applies a replayed record at open (before the shards run).
    pub(crate) fn replay(
        &mut self,
        bytes: &[u8],
        seqno: Seqno,
        commit_ts: Timestamp,
    ) -> Result<Vec<(TabletId, FamilyId)>> {
        self.note_stamped(commit_ts);
        self.apply(BatchRef::new(bytes)?, seqno, commit_ts, 0)?;
        Ok(self.touched_slots.clone())
    }

    /// Whether the arena has room to replay `bytes` without a flush: the rows this shard
    /// owns, as `arena_needed` counts them, plus a chunk for every slot the record creates.
    /// Replay cannot flush on its own; the caller spills every recovered memtable to SSTs
    /// first when this is false (#143).
    pub(crate) fn replay_fits(&self, bytes: &[u8]) -> bool {
        let Ok(batch) = BatchRef::new(bytes) else {
            return true;
        };
        let mut total = 0usize;
        let mut new_slots: Vec<(TabletId, FamilyId)> = Vec::new();
        for m in batch.iter().flatten() {
            let Some((tablet, owner)) = self.tablets.route(m.table, m.row) else {
                continue;
            };
            if owner != self.id {
                continue;
            }
            let key = 2 * (m.row.len() + m.qualifier.len()) + KEY_FIXED;
            total += ENTRY_OVERHEAD + key + m.value.len();
            if !self.memtables.contains_key(&(tablet, m.family))
                && !new_slots.contains(&(tablet, m.family))
            {
                new_slots.push((tablet, m.family));
            }
        }
        total == 0 || self.arena.free_bytes() >= 2 * total + (new_slots.len() + 2) * self.chunk_size
    }

    /// Whether any memtable holds recovered data.
    pub(crate) fn has_recovered(&self) -> bool {
        self.memtables
            .values()
            .any(|s| !s.active.table.is_empty() || !s.frozen.is_empty())
    }

    /// The memtables `take_memtables` returned are written out and their readers dropped:
    /// give their chunks back to the arena.
    pub(crate) fn release_taken(&mut self) {
        self.refresh_free();
    }

    /// Records a replayed record of this stream for checkpointing: a single commit, an
    /// applied prepare (`coordinator`), an aborted or incomplete one (`needed == false`), or
    /// a COMMIT decision.
    pub(crate) fn log_replayed(&mut self, end: Lsn, seqno: Seqno, kind: ReplayedKind) {
        self.last_end = Some(self.last_end.map_or(end, |l| l.max(end)));
        match kind {
            ReplayedKind::Single { slots } => self.push_logged(Logged {
                end,
                pos: self.log_bytes,
                seqno,
                kind: LoggedKind::Single {
                    slots: slots.into_iter().collect(),
                },
            }),
            ReplayedKind::Prepare {
                slots,
                applied,
                in_doubt,
            } => {
                if let Some((at, holders)) = applied {
                    self.share_seqnos.insert(seqno, (at, holders, true));
                } else if !in_doubt {
                    // An external share in doubt (D329) stays undecided, so needed until its
                    // decision; anything else undecided was aborted.
                    self.aborted.insert(seqno);
                }
                self.push_logged(Logged {
                    end,
                    pos: self.log_bytes,
                    seqno,
                    kind: LoggedKind::Prepare { slots },
                });
                self.log_cross_record(seqno);
            }
            ReplayedKind::Commit { holders, apply } => {
                if apply.is_none() {
                    self.aborted.insert(seqno);
                }
                self.push_logged(Logged {
                    end,
                    pos: self.log_bytes,
                    seqno,
                    kind: LoggedKind::Commit {
                        holders,
                        apply,
                        replayed: true,
                    },
                });
                self.log_cross_record(seqno);
            }
        }
    }

    /// Reinstalls an external share a reopen found in doubt (D329, ICR 0140), before the
    /// shard admits anything: its PREPARE (`seqno`, coordinated by `coordinator`, over
    /// `participants`) holds the rows it writes and the rows it `read` again, as at its
    /// admission, and waits for its decision. Its record was logged by `log_replayed` as
    /// undecided, so the checkpoint keeps it.
    pub(crate) fn reinstall_external_share(
        &mut self,
        seqno: Seqno,
        batch: BatchBuilder,
        read: &[(TableId, Vec<u8>)],
        participants: Vec<ShardId>,
        xid: Arc<[u8]>,
    ) {
        let reads: Vec<u64> = read.iter().map(|(t, row)| hash_row(*t, row)).collect();
        let read_tablets = self.read_tablets(read.iter().map(|(t, row)| (*t, row.as_slice())));
        let bytes = Arc::new(batch);
        // Its replayed PREPARE was logged with no slots (replay applied nothing of it): the
        // slots it writes here, as an appended PREPARE logs them, so once it is decided its
        // record stays needed until they're flushed at the decision's seqno. Without them a
        // checkpoint could pass the record with its writes still in memtables, and a crash
        // then lose an acknowledged commit (found by the model-check harness). Before any
        // checkpoint pass has indexed the log.
        //
        // `needed()` also keeps a decided share with no slots until this shard's own flushes
        // pass its decision (its `slots.is_empty()` arm, ICR 0140 amendment 1), which covers
        // this case too: that is the general rule, this the exact one. With these slots left
        // out, `a_reinstalled_shares_commit_survives_a_crash_after_another_slots_flush`
        // still passes; it fails only with that arm removed as well (#2315).
        let slots = self.slots_of(bytes.batch());
        let (base, upto) = (self.log_base, self.indexed_upto);
        if let Some((k, l)) = self
            .log
            .iter_mut()
            .enumerate()
            .rev()
            .find(|(_, l)| l.seqno == seqno && matches!(l.kind, LoggedKind::Prepare { .. }))
        {
            debug_assert!(base + k as u64 >= upto, "a share reinstalled after a pass");
            if let LoggedKind::Prepare { slots: s } = &mut l.kind
                && s.is_empty()
            {
                *s = slots;
            }
        }
        self.track_share_rows(bytes.batch(), true);
        self.track_share_reads(&reads, true);
        self.prepared.insert(
            seqno,
            PreparedShare {
                external: Some(Arc::new(ExternalReq {
                    xid,
                    reservation: None,
                })),
                bytes,
                commit_ts: self.last_stamp + 1,
                reserved: 0,
                tracked: true,
                reads,
                read_tablets,
                participants,
                priority: (0, seqno),
                submitted_at: 0,
                settled: true,
                parked: None,
                feed_end: None,
            },
        );
    }

    /// Reinstalls the coordinator's side of an external commit a reopen found in doubt
    /// (D329): every share prepared, awaiting `Engine::decide`, which then commits it as
    /// any cross-shard commit (`commit_round`) or aborts it (`abort_external`).
    pub(crate) fn reinstall_external_coord(
        &mut self,
        seqno: Seqno,
        participants: Vec<ShardId>,
        xid: Arc<[u8]>,
    ) {
        self.coord.insert(
            seqno,
            Coord {
                external: Some(Arc::new(ExternalReq {
                    xid,
                    reservation: None,
                })),
                awaiting: true,
                participants: participants.len(),
                // D329 prepares at GroupSync at least; its decision is logged so too.
                durability: Durability::GroupSync,
                reply: None,
                submitted_at: 0,
                prepared: participants.len(),
                applied: 0,
                failed: None,
                decided: true,
                committing: false,
                not_applied: false,
                shards: participants,
                parts: Vec::new(),
                validate: None,
                map_version: 0,
                refused: None,
                commit_ts: 0,
                apply_seqno: 0,
                completion: None,
                epoch: 0,
                priority: (0, seqno),
                gives_up: false,
                attempt: 1,
                decide_sent: false,
                decision_settled: false,
            },
        );
    }

    /// Takes every memtable (open-time flush when the shard count changed, decision D20).
    pub(crate) fn take_memtables(
        &mut self,
    ) -> Vec<((TabletId, FamilyId), MemtableReader, u64, Seqno)> {
        let mut out = Vec::new();
        let keys: Vec<_> = self.memtables.keys().copied().collect();
        for key in keys {
            let slot = self.memtables.remove(&key).expect("listed");
            for m in std::iter::once(slot.active).chain(slot.frozen) {
                if !m.table.is_empty() {
                    out.push((
                        key,
                        m.table.reader(),
                        m.table.allocated_bytes() as u64,
                        m.max_seqno(),
                    ));
                }
                let retired = m.table.retire();
                self.arena.reclaim(retired);
            }
        }
        self.log_base += self.log.len() as u64;
        self.indexed_upto = self.log_base;
        self.pin_pass = None;
        self.pin_queued_own = None;
        self.log.clear();
        self.log_cross.clear();
        self.slot_log.clear();
        self.cross_log.clear();
        self.share_seqnos.clear();
        self.awaiting.clear();
        self.ckpt_vis_wait = None;
        self.aborted.clear();
        out
    }

    /// The slots `bytes` writes on this shard (routing only, no apply).
    fn slots_of(&mut self, batch: BatchRef<'_>) -> Vec<(TabletId, FamilyId)> {
        let mut out: Vec<(TabletId, FamilyId)> = Vec::new();
        let tablets = Arc::clone(&self.tablets);
        for m in batch.iter().flatten() {
            let Some((tablet, owner)) = tablets.route(m.table, m.row) else {
                continue;
            };
            if owner != self.id {
                continue;
            }
            let key = (tablet, m.family);
            if !out.contains(&key) {
                out.push(key);
            }
        }
        out
    }

    // ---- memtables and views ----

    /// Publishes this shard's memtable sets into a new view: only this shard's piece is
    /// rebuilt; the other shards' pieces are shared by reference.
    fn publish_memtables(&mut self) -> Result<()> {
        self.view_dirty = false;
        let i = usize::from(self.id.0);
        let (shared, id, memtables) = (&self.shared, self.id, &self.memtables);
        shared.publish_view(&[], |current, version| {
            // Built under the publish lock: built before it, the piece could miss a manifest
            // commit that published the SST of one of these memtables in between, and put
            // the memtable back beside its SST (issue #131). A slot whose memtables are
            // unchanged keeps the current view's set (#1228).
            let prev = current.mems.get(i);
            let map = shared.flushed_roots.read(|flushed| {
                memtables
                    .iter()
                    .map(|(k, slot)| {
                        let cur = prev.and_then(|p| p.map.get(k));
                        (*k, slot.published_set(id, flushed, cur))
                    })
                    .collect()
            });
            let piece = Arc::new(ShardMems { map });
            let mut mems = current.mems.clone();
            if i < mems.len() {
                mems[i] = piece;
            }
            View {
                version,
                manifest_version: current.manifest_version,
                tablets: Arc::clone(&current.tablets),
                catalog: Arc::clone(&current.catalog),
                mems,
                ssts: Arc::clone(&current.ssts),
                _pin: Some(crate::snapshot::ViewPin::new(
                    &shared.live_views,
                    current.manifest_version,
                )),
                released: false,
            }
        })?;
        Ok(())
    }

    /// Worst-case arena bytes `batch` needs, so a commit waits for room (or is refused with
    /// `BatchTooLarge` when it could never fit) before its record is logged rather than
    /// half-applied.
    ///
    /// A memtable bump-allocates entries in runs of whole chunks. An entry that does not fit
    /// the rest of the current run takes a new run, rounded up to whole chunks, and the
    /// rest of the old run is lost. That lost tail is shorter than both the entry that did
    /// not fit and one chunk. So every entry costs at most its size plus `min(size,
    /// chunk)`, and a single large value costs about its size, not twice it (issue #141).
    /// Each memtable the batch writes to may also leave its last run's tail unused: one
    /// chunk more per slot touched. The bound is checked by the memtable crate's property
    /// test `a_batch_stays_within_the_engine_bound`.
    ///
    /// An entry larger than a chunk needs contiguous free chunks, which free bytes scattered
    /// across the arena do not provide. So this also returns the largest and smallest such
    /// entry's size in chunks, and how many chunks the batch's allocations can take in all:
    /// each large entry its own run, each slot it creates one, and the small entries (within
    /// a chunk) at most one each, but also at most what their bytes can fill (#1403). Small
    /// entries pack into a memtable's current run, and one takes a new chunk only when it
    /// doesn't fit the rest, losing a tail shorter than itself. So in each memtable every
    /// chunk small entries took but its last is filled by their bytes and tails, or was left
    /// by a large entry starting a run of its own. That bounds their chunks by `⌊(their bytes
    /// + their waste) / chunk⌋`, plus one per slot touched and one per large entry, plus one
    /// for the arena's first chunk (its 64-byte prefix). Charging them one chunk each made a
    /// batch of thousands of small entries (a long memory's postings) need more chunks than
    /// the arena has, so it was refused room even on an empty arena.
    /// Also leaves in `rows` the hash of each row the batch writes (once per run of writes
    /// to one row), which `touch_rows` records if the member is admitted.
    ///
    /// With `group` (a single in a group, #749), a slot an earlier single of the group already
    /// reserved for costs no chunk, nor do the fixed two once one did; the slots it touches are
    /// added to the group's (the caller truncates them again if the member is not admitted).
    fn arena_needed(&self, keys: &[MutKey], bytes: &[u8], rows: &mut Vec<u64>) -> ArenaNeed {
        rows.clear();
        let mut total = 0usize;
        let mut waste = 0usize;
        let mut largest = 0usize;
        // Entries spanning chunks: rare, so only they are counted here, and the small ones'
        // count and bytes follow from the totals (the commit shapes pay no more per entry).
        let (mut large_chunks, mut large_entries, mut large_bytes) = (0usize, 0usize, 0usize);
        let mut min_large = usize::MAX;
        // `(tablet, family)` slots the batch writes to, and those it would create (each a
        // memtable with a chunk of its own; a table split into many tablets has many slots).
        // Inline for a few: admission computes this for every commit (#320).
        let mut touched: smallvec::SmallVec<[(TabletId, FamilyId); 4]> = smallvec::SmallVec::new();
        let mut unrouted = 0usize;
        let mut new_slots = 0usize;
        // The run (`MutKey::run`) of the previous write and its tablet: a run of writes to
        // one row routes and hashes it once.
        let mut last: Option<(u32, Option<TabletId>)> = None;
        // The batch as `reserve_room` just decoded it (#1206): its apply reads the same keys.
        for k in keys {
            let (table, family) = (TableId(k.table), FamilyId(k.family));
            let key = 2 * (k.row.1 as usize + k.qualifier.1 as usize) + KEY_FIXED;
            let entry = ENTRY_OVERHEAD + key + k.value.1 as usize;
            total += entry;
            waste += entry.min(self.chunk_size);
            largest = largest.max(entry);
            // The arena's first chunk loses a 64-byte prefix.
            let chunks = (entry + 64).div_ceil(self.chunk_size);
            if chunks > 1 {
                large_chunks += chunks;
                large_entries += 1;
                large_bytes += entry;
                min_large = min_large.min(chunks);
            }
            let tablet = match last {
                Some((run, tablet)) if run == k.run => tablet,
                _ => {
                    let row = span(bytes, k.row);
                    let tablet = self.tablets.route(table, row).map(|(t, _)| t);
                    rows.push(hash_row(table, row));
                    last = Some((k.run, tablet));
                    tablet
                }
            };
            match tablet {
                Some(tablet) if !touched.contains(&(tablet, family)) => {
                    touched.push((tablet, family));
                    if self.tablets_on() && !self.memtables.contains_key(&(tablet, family)) {
                        new_slots += 1;
                    }
                }
                Some(_) => {}
                None => unrouted += 1,
            }
        }
        // A new memtable needs a chunk of its own, and a freeze needs one more.
        let chunks = touched.len() + unrouted + new_slots + 2;
        // Read only by the run check, which only an entry spanning chunks needs: a batch of
        // small entries skips the arithmetic.
        let alloc_chunks = if large_entries == 0 {
            0
        } else {
            // The small entries' bytes and the most they can waste (a tail shorter than each).
            let small_bytes = 2 * (total - large_bytes);
            let small_chunks = (keys.len() - large_entries)
                .min(small_bytes / self.chunk_size + touched.len() + unrouted + large_entries + 1);
            large_chunks + small_chunks + new_slots
        };
        ArenaNeed {
            bytes: total + waste + chunks * self.chunk_size,
            run_chunks: (largest + 64).div_ceil(self.chunk_size).max(1),
            min_large: if min_large == usize::MAX {
                0
            } else {
                min_large
            },
            alloc_chunks,
        }
    }

    /// Records the memtable slots `batch` (a single of a group of several) writes to in the
    /// group's `GroupRoom`, and returns the chunks of its `arena_needed` the group already
    /// reserved (#749): every slot an earlier single touched (its run tail, and a new slot's
    /// first chunk), and the fresh-memtable and freeze chunks, once a single reserved. Writes
    /// no tablet routes keep their chunk per member: they have no slot to share it by, and
    /// they are rare, so the conservative charge costs nothing that matters. Out of line, and
    /// called only for groups of several: a group of one shares nothing, and its commits are
    /// the hot path (#985's instructions, x86 codegen).
    #[inline(never)]
    fn group_saved(&self, batch: BatchRef<'_>, g: &mut GroupRoom) -> usize {
        let mut touched: smallvec::SmallVec<[(TabletId, FamilyId); 4]> = smallvec::SmallVec::new();
        let mut shared = 0usize;
        for m in batch.iter().flatten() {
            let Some((tablet, _)) = self.tablets.route(m.table, m.row) else {
                continue;
            };
            let slot = (tablet, m.family);
            if touched.contains(&slot) {
                continue;
            }
            touched.push(slot);
            if g.fixed && g.slots.contains(&slot) {
                let new = self.tablets_on() && !self.memtables.contains_key(&slot);
                shared += 1 + usize::from(new);
            } else {
                g.slots.push(slot);
            }
        }
        if g.fixed { shared + 2 } else { 0 }
    }

    /// Retires the memtables of slots that hold nothing (an empty active memtable, nothing
    /// frozen): each pins a whole arena chunk, and a shard with many tablets would otherwise
    /// fill its arena with empty memtables. A later write creates the slot again. Called only
    /// when a commit waits for arena room (#104).
    fn retire_idle_slots(&mut self) -> Result<()> {
        if !self.tablets_on() {
            return Ok(());
        }
        let idle: Vec<(TabletId, FamilyId)> = self
            .memtables
            .iter()
            .filter(|(k, slot)| {
                slot.active.table.is_empty()
                    && slot.frozen.is_empty()
                    && !self.to_freeze.contains(k)
            })
            .map(|(k, _)| *k)
            .collect();
        if idle.is_empty() {
            return Ok(());
        }
        let mut retired = Vec::with_capacity(idle.len());
        for key in idle {
            if let Some(slot) = self.memtables.remove(&key) {
                retired.push(slot.active.table.retire());
            }
        }
        self.publish_retired(retired)
    }

    /// Publishes a view without memtables just removed from the slots, then hands their
    /// chunks to `retired` until no reader can still see them. They are kept even when the
    /// publish fails (the shard is then poisoned, and the still-current view names them
    /// until reopen): dropping the tokens would leak the chunks for the rest of the run
    /// (review 5-6 5.8, #148).
    fn publish_retired(&mut self, retired: Vec<Retired>) -> Result<()> {
        self.view_dirty = true;
        let published = self.publish_memtables();
        let current = self.shared.view.load().version;
        // A failed publish leaves the old view current: the chunks free once readers move
        // past it, to the version that would have dropped them.
        let version = if published.is_ok() {
            current
        } else {
            current + 1
        };
        self.retired
            .extend(retired.into_iter().map(|r| (version, r)));
        self.reclaim_retired();
        published
    }

    /// Forces the arena to account for retired memtables whose last in-process handle has
    /// dropped since (the arena releases them on its next allocation).
    fn refresh_free(&mut self) {
        if let Ok(m) = Memtable::create(&mut self.arena) {
            self.arena.reclaim(m.retire());
        }
    }

    /// Reserves arena room for `bytes` (on top of everything already reserved by members of
    /// this group and undecided shares), or returns `Err(Room::Wait)` when it does not fit
    /// now and `Err(Room::Never)` when it never could. Returns the room the member itself
    /// releases when applied.
    ///
    /// With `group` (a single), the per-slot chunks are the group's (#749): the first single
    /// reserves them all, as a member on its own; a later one adds only those of slots no
    /// earlier single touched (`GroupRoom`). Without it (a PREPARE, whose share keeps its
    /// room until the decision, past the group) the member reserves every chunk it could need
    /// on its own.
    fn reserve_room(
        &mut self,
        batch: Option<BatchRef<'_>>,
        group: Option<&mut GroupRoom>,
    ) -> std::result::Result<usize, Room> {
        let mut rows = std::mem::take(&mut self.admit_rows);
        rows.clear();
        let need = match batch {
            Some(batch) => {
                self.dedup.decode(batch, batch.as_bytes());
                self.arena_needed(&self.dedup.keys, batch.as_bytes(), &mut rows)
            }
            None => ArenaNeed {
                bytes: 0,
                run_chunks: 1,
                min_large: 0,
                alloc_chunks: 0,
            },
        };
        self.admit_rows = rows;
        let mut needed = need.bytes;
        let mut group = group;
        let mark = match (group.as_deref_mut(), batch) {
            (Some(g), Some(batch)) => {
                let mark = g.slots.len();
                needed -= self.group_saved(batch, g) * self.chunk_size;
                Some(mark)
            }
            _ => None,
        };
        // Entries within a chunk fit any free chunk. A larger entry must also find a long
        // enough run (issue #141: a run too short for it, with enough free chunks elsewhere,
        // used to poison the shard at apply). Before any large entry allocates, at most the
        // batch's other allocations and those reserved for this group's earlier members have
        // taken chunks: if a block of the largest entry's size is sure to be left after
        // that many (`ShardArena::blocks_left`), every large entry finds a run.
        let chunk = self.chunk_size;
        let reserved = self.reserved;
        // One chunk beyond every reservation stays free for a freeze's fresh memtable
        // (#1497): a wait for room freezes open memtables (D124), and a freeze that finds no
        // chunk keeps writing in place, so with no flush in flight nothing would free room
        // until the stall timeout. Every chunk a commit or a share takes is reserved here
        // first (apply's new slots included), and replay keeps its own two chunks
        // (`replay_fits`), so after any admission one freeze can start. A batch that could
        // never fit is still refused as `Room::Never` below (more than the arena less two
        // chunks), so the kept chunk never makes a batch wait for room that can't come.
        let bytes_fit = |arena: &ShardArena| {
            arena.free_bytes() >= reserved.saturating_add(needed).saturating_add(chunk)
        };
        let run_fits = |arena: &ShardArena| {
            need.run_chunks <= 1
                || arena.blocks_left(
                    need.run_chunks,
                    (need.alloc_chunks - need.min_large) + reserved.div_ceil(chunk),
                ) >= 1
        };
        let fits = |arena: &ShardArena| bytes_fit(arena) && run_fits(arena);
        if !fits(&self.arena) {
            // Memtables whose readers left since the last reclaim count too, and those a
            // reader process that is gone still pins (#833): a commit stalled for room gets in
            // within one liveness interval of a later recheck.
            self.shared.reclaim_dead_readers();
            self.reclaim_retired();
            self.refresh_free();
        }
        trace!(
            "shard {} reserve: needed={needed} run={} of {} chunks free={} largest={} reserved={} total={}",
            self.id.0,
            need.run_chunks,
            need.alloc_chunks,
            self.arena.free_bytes(),
            self.arena.largest_free_run(),
            self.reserved,
            self.arena.region().len()
        );
        if !fits(&self.arena) {
            #[cfg(feature = "test-hooks")]
            if bytes_fit(&self.arena) {
                self.shared.metrics[usize::from(self.id.0)]
                    .hooks
                    .run_waits
                    .fetch_add(1, Ordering::Relaxed);
            }
            let total = self.arena.region().len();
            // Not admitted: the slots it added are not the group's.
            if let (Some(g), Some(mark)) = (group, mark) {
                g.slots.truncate(mark);
            }
            // Whether it could ever fit is judged on its own, as if first in its group, and
            // on both counts: its bytes, and its largest entry's run in an empty arena. One
            // that only the run check refuses would otherwise wait for room that freeing
            // everything wouldn't give, and fail `Busy` at every stall timeout (#1403).
            let never_run = need.run_chunks > 1
                && self
                    .arena
                    .blocks_left_when_empty(need.run_chunks, need.alloc_chunks - need.min_large)
                    == 0;
            return Err(if need.bytes + 2 * self.chunk_size > total || never_run {
                Room::Never
            } else {
                Room::Wait
            });
        }
        self.reserved += needed;
        if let Some(g) = group {
            g.fixed = true;
        }
        Ok(needed)
    }

    /// Whether the shard's writers are stalled now: a wait for room or L0 pacing is open
    /// (D255's stall term).
    pub(super) fn stall_open(&self) -> bool {
        self.room_wait.is_some() || self.stall.since != 0
    }

    /// L0 pacing is over with no writer left to pace (the waiting commits were parked or
    /// forwarded by a tablet change): closes its span and its timer, as `stalled` would for
    /// an admitted group. Left open, the shard would read stalled, and so hot, with no
    /// writers at all (ctr274's review of #730).
    fn end_pacing(&mut self, now: u64) {
        if self.stall.since == 0 {
            return;
        }
        trace!("shard {} pacing ends with no writer left", self.id.0);
        self.stall.cancel_timer();
        self.shared.metrics[usize::from(self.id.0)]
            .pacing_stall_nanos
            .fetch_add(now.saturating_sub(self.stall.since), Ordering::Relaxed);
        self.stall.since = 0;
    }

    /// The wait for arena room is over: account the stall and cancel its timer.
    fn end_room_wait(&mut self, now: u64) {
        if let Some(w) = self.room_wait.take() {
            w.cancel();
            self.shared.metrics[usize::from(self.id.0)]
                .room_stall_nanos
                .fetch_add(now.saturating_sub(w.since), Ordering::Relaxed);
            // A member still pending (behind a conditional one, say) starts a fresh wait if
            // room runs out again (D240).
            for m in &mut self.pending {
                m.room_since = 0;
            }
        }
    }

    fn release_room(&mut self, bytes: usize) {
        self.reserved = self.reserved.saturating_sub(bytes);
    }

    /// Picks the slots a wait for arena room freezes when no flush is in flight (D124): the
    /// open memtables, largest first, until those picked hold half the arena (all of them if
    /// they hold less). At least one is picked while any holds data.
    #[cold]
    #[inline(never)]
    fn pick_room_freezes(&mut self) {
        let mut open: Vec<(usize, (TabletId, FamilyId))> = self
            .memtables
            .iter()
            .filter(|(_, s)| s.seal == Seal::Open && !s.active.table.is_empty())
            .map(|(k, s)| (s.active.table.allocated_bytes(), *k))
            .collect();
        open.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        let half = self.arena.region().len() / 2;
        let mut picked = 0;
        for (bytes, key) in open {
            if picked >= half {
                break;
            }
            picked += bytes;
            self.room_freezes.insert(key);
        }
    }

    /// Freezes the active memtables that crossed the threshold during `apply` (or every
    /// non-empty one when `all`), and queues them for flushing. A memtable freezes only
    /// once every seqno it holds is durable (D227), so also visible: then its largest seqno is exact as the slot's
    /// flushed-through seqno (no lower seqno can land in a newer memtable), so replay skips
    /// exactly what the SST holds.
    fn freeze(&mut self, all: bool) -> Result<()> {
        // The commit path calls this after every group: slots a wait for room picked (D124)
        // take a cold copy, so the usual one checks nothing more.
        if !self.room_freezes.is_empty() {
            return self.freeze_for_room(all);
        }
        self.freeze_with::<false>(all)
    }

    #[cold]
    #[inline(never)]
    fn freeze_for_room(&mut self, all: bool) -> Result<()> {
        self.freeze_with::<true>(all)
    }

    /// [`Self::freeze`], with the slots in `room_freezes` forced when `ROOM`.
    #[inline(always)]
    fn freeze_with<const ROOM: bool>(&mut self, all: bool) -> Result<()> {
        let all = all || self.freeze_all_pending;
        let threshold = self.shared.memtable_freeze_bytes as usize;
        let keys: Vec<(TabletId, FamilyId)> = if all {
            self.to_freeze.clear();
            self.memtables.keys().copied().collect()
        } else {
            let mut keys = std::mem::take(&mut self.to_freeze);
            // A tablet being split, merged or moved freezes whatever it holds, and so does a
            // slot pinning the WAL checkpoint (#137) or picked by a wait for room (D124).
            for key in self.memtables.keys() {
                if (self.moving.contains(&key.0)
                    || self.unpin.contains(key)
                    || (ROOM && self.room_freezes.contains(key)))
                    && !keys.contains(key)
                {
                    keys.push(*key);
                }
            }
            keys
        };
        let tablets_on = self.tablets_on();
        // A memtable freezes once everything in it is durable, not only visible (D227):
        // flush GC then never collapses versions a durable snapshot may still read, and
        // compaction's inputs inherit the bound (ICR 0037). Read once, and only when a
        // memtable is due: the commit path calls this after every group, usually with none.
        let mut durable: Option<Seqno> = None;
        let view = self.shared.view.load();
        let mut deferred = false;
        let mut starved = false;
        // The seqno that must be durable before every deferred memtable can freeze.
        let mut needed: Seqno = 0;
        for key in keys {
            let Some(slot) = self.memtables.get_mut(&key) else {
                continue;
            };
            if slot.seal != Seal::Open {
                continue;
            }
            let big = slot.active.table.allocated_bytes() >= threshold;
            let forced = self.moving.contains(&key.0)
                || self.unpin.contains(&key)
                || (ROOM && self.room_freezes.contains(&key));
            if slot.active.table.is_empty() || !(all || big || forced) {
                continue;
            }
            let durable = *durable.get_or_insert_with(|| self.shared.shm.durable_seqno());
            trace!(
                "shard {} freeze {:?}: all={all} big={big} forced={forced} max_seqno={} durable={durable}",
                self.id.0,
                key,
                slot.active.max_seqno()
            );
            if slot.active.max_seqno() > durable {
                deferred = true;
                needed = needed.max(slot.active.max_seqno());
                if !self.to_freeze.contains(&key) {
                    self.to_freeze.push(key);
                }
                continue;
            }
            let Some(meta) = view.catalog.family(key.1) else {
                continue;
            };
            let counter = meta.options.kind.is_aggregate();
            // Only a counter family's flush lists the slot's SSTs (D287).
            let fam = counter
                .then(|| view.ssts.family(key.0, key.1).cloned())
                .flatten();
            let item =
                |m: &MemEntry,
                 guard: Option<Arc<PurgeGuard>>,
                 counter_sources: Option<Vec<pigeonhole_compaction::OtherSource>>| {
                    FlushItem {
                        table: meta.table,
                        tablet: key.0,
                        family: key.1,
                        root: m.table.root(),
                        reader: m.table.reader(),
                        bytes: m.table.allocated_bytes() as u64,
                        max_seqno: m.max_seqno(),
                        has_shares: m.has_shares,
                        guard,
                        options: meta.options.clone(),
                        counter_sources,
                    }
                };
            // The fresh active memtable takes a chunk: never one admitted commits reserved.
            if tablets_on
                && self.arena.free_bytes() < self.reserved.saturating_add(self.chunk_size)
                && let Ok(m) = Memtable::create(&mut self.arena)
            {
                // As `refresh_free`: the arena accounts for memtables released since.
                self.arena.reclaim(m.retire());
            }
            let reserved = tablets_on
                && self.arena.free_bytes() < self.reserved.saturating_add(self.chunk_size);
            #[cfg(feature = "test-hooks")]
            let reserved = reserved
                || self
                    .shared
                    .hooks
                    .faults
                    .take(crate::engine::hooks::Fault::NextFreezeStarved);
            let fresh = if reserved {
                // `reserved` is often 0 here: the arena is simply full (#845).
                trace!(
                    "shard {} freeze {:?}: no chunk for a fresh memtable: free {} < reserved {} + chunk {}",
                    self.id.0,
                    key,
                    self.arena.free_bytes(),
                    self.reserved,
                    self.chunk_size
                );
                None
            } else {
                new_memtable(&mut self.arena, self.shared.tail_index).ok()
            };
            let Some(fresh) = fresh else {
                trace!(
                    "shard {} freeze {:?}: no chunk for a fresh memtable",
                    self.id.0, key
                );
                if self.close_stage == CloseStage::Flushing {
                    // Nothing commits on a closing shard any more: flush this one in place
                    // rather than wait for a chunk that live snapshots may hold until the
                    // close returns (issue #111).
                    slot.active.table.freeze();
                    let root = slot.active.table.root();
                    let guard = (!self.replaying
                        && !self.voided_roots.contains(&root)
                        && flush_guard(slot, root, &self.prepared, &view, key))
                    .then(|| guard_state(&mut self.guarded, root, key.1));
                    let sources = counter
                        .then(|| counter_sources(fam.as_deref(), &slot.active, slot.frozen.iter()))
                        .flatten();
                    self.flush_queue.push(item(&slot.active, guard, sources));
                    slot.seal = Seal::Flushing;
                }
                // Otherwise keep writing into this one; the arena-room check defers later
                // commits until a flush frees space, and a `flush` or `compact` caller
                // waits until this one freezes too.
                starved = true;
                continue;
            };
            if !(all || big) && self.unpin.contains(&key) {
                self.shared.metrics[usize::from(self.id.0)]
                    .unpin_flushes
                    .fetch_add(1, Ordering::Relaxed);
            }
            let mut old = std::mem::replace(&mut slot.active, MemEntry::new(fresh));
            old.table.freeze();
            let root = old.table.root();
            let guard = (!self.replaying
                && !self.voided_roots.contains(&root)
                && flush_guard(slot, root, &self.prepared, &view, key))
            .then(|| guard_state(&mut self.guarded, root, key.1));
            // The slot's other memtables: the older frozen ones and the fresh active one.
            let sources = counter
                .then(|| {
                    counter_sources(
                        fam.as_deref(),
                        &old,
                        slot.frozen.iter().chain(std::iter::once(&slot.active)),
                    )
                })
                .flatten();
            self.flush_queue.push(item(&old, guard, sources));
            slot.frozen.insert(0, old);
            self.view_dirty = true;
        }
        // A forced slot is done once its active memtable froze (or is empty, or gone).
        let memtables = &self.memtables;
        self.unpin.retain(|k| {
            memtables
                .get(k)
                .is_some_and(|s| s.seal == Seal::Open && !s.active.table.is_empty())
        });
        if ROOM {
            self.room_freezes.retain(|k| {
                memtables
                    .get(k)
                    .is_some_and(|s| s.seal == Seal::Open && !s.active.table.is_empty())
            });
        }
        self.freeze_all_pending = all && deferred;
        if all {
            self.starved_all = starved;
        }
        if deferred {
            // Register for the watermark kick every time the freeze defers, with the seqno it
            // waits for: a publish wakes this shard only once that seqno is visible (main's
            // flag-guarded registration was lost after the first wake, and a tablet change
            // waits on the freeze with every write to its tablet parked, so nothing else
            // would wake it). A watermark published since the durable seqno was read may have missed
            // the registration: look again.
            self.freeze_deferred = true;
            let id = self.id.0;
            self.shared.durable_waiters.register(
                crate::watermark_waiters::shard_key(id),
                needed,
                Wake::Shard(id),
            );
            if self.shared.shm.durable_seqno() >= needed
                && let Some(subs) = self.shared.submitters.get()
            {
                let _ = subs[usize::from(self.id.0)].submit(ShardMsg::Kick);
            }
        } else {
            self.freeze_deferred = false;
        }
        if self.view_dirty {
            self.publish_memtables()?;
        }
        Ok(())
    }

    /// Starts a flush task over everything queued, if none is running.
    fn spawn_flush(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        // A read-only open writes no SST (ICR 0059): its memtables hold what it replayed.
        if self.flush_running || self.flush_queue.is_empty() || self.shared.no_writes {
            return;
        }
        // The close gave up flushing after a failure (the WAL keeps the data; the close is
        // unclean). A failure while closing sets no backoff, so without this a deferred
        // freeze's kick restarted the flush before the close could give up, rewriting the
        // same SST for ever (a poisoned stream fails every flush at its WAL barrier).
        if self.closing && self.flush_failed {
            // Whoever waits for a flush hears now that none will run (a `flush` or
            // `compact` that passed its open check just before the close began: its message
            // comes after the close's), rather than when the close ends.
            for (_, w) in self.flush_waiters.drain(..) {
                w.notify(Err(Error::Closed));
            }
            for (_, w, _) in self.compact_all.drain(..) {
                w.notify(Err(Error::Closed));
            }
            self.full_purged.clear();
            return;
        }
        if self.shared.pager_poisoned.load(Ordering::Acquire) {
            for (_, w) in self.flush_waiters.drain(..) {
                w.notify(Err(ManifestWriter::poisoned_error()));
            }
            return;
        }
        // A failed flush waits out its backoff (the timer's `RetryFlush` comes back here),
        // unless a `flush` or `compact` caller or a tablet change waits for it: a failure
        // answers those callers and gives the change up at once, so each retries at most
        // once and never loops.
        if self.flush_waiters.is_empty()
            && self.compact_all.is_empty()
            && self.op.is_none()
            && self.flush_retry.as_ref().is_some_and(|t| !t.finished())
        {
            return;
        }
        let items = std::mem::take(&mut self.flush_queue);
        self.flushing = items.iter().map(|i| i.root).collect();
        self.flush_running = true;
        ctx.spawn(Box::new(FlushTask::new(
            Arc::clone(&self.shared),
            self.id,
            items,
        )));
    }

    /// Whether every frozen memtable has reached the manifest.
    fn flush_idle(&self) -> bool {
        !self.flush_running
            && self.flush_queue.is_empty()
            && self.memtables.values().all(|s| s.frozen.is_empty())
    }

    /// Nothing in flight that this shard will hear of can free arena room: no flush running
    /// or queued, no deferred freeze, no undecided share (its decision may abort it and free
    /// its reservation), no group whose sync is in flight, and no retired memtable a reader
    /// process still pins. On a frozen clock a stall wait refuses its waiters then (issues
    /// #70 and #116): in-process snapshots, which only they can drop, hold the rest.
    /// Whether the checkpoint stops at an external share in doubt (D329): the log's front is
    /// its PREPARE, which only its decision makes unneeded. A close then ends with the log
    /// as it is; everything after the front is flushed, so a replay skips it.
    fn log_held_by_in_doubt(&self) -> bool {
        self.log.front().is_some_and(|f| {
            matches!(f.kind, LoggedKind::Prepare { .. })
                && self
                    .prepared
                    .get(&f.seqno)
                    .is_some_and(|p| p.external.is_some())
        })
    }

    fn nothing_in_flight(&self) -> bool {
        !self.flush_running
            && self.flush_queue.is_empty()
            && !self.freeze_deferred
            && self
                .prepared
                .values()
                .all(|p| p.external.is_some() && p.settled)
            && self.unresolved.is_empty()
            && self.retired.is_empty()
    }

    fn check_flush_waiters(&mut self) {
        if self.freeze_all_pending || self.starved_all || !self.to_freeze.is_empty() {
            return;
        }
        if self.flush_idle() {
            for (_, w) in self.flush_waiters.drain(..) {
                w.notify(Ok(()));
            }
        }
    }

    /// While a freeze of every memtable is starved of chunks and `flush` or `compact`
    /// callers wait for it, tries it again (a flush or a reclaim may have freed one), and
    /// refuses them with `Busy` once nothing frees one in time, as a write stall is (D124,
    /// D126): after `write_stall_timeout_nanos` on a moving clock, and at once on a frozen
    /// clock with nothing in flight that could free a chunk (in-process snapshots, which
    /// only the waiting callers can drop, hold the rest; issue #116).
    fn retry_starved_freeze(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        let waiting = !self.flush_waiters.is_empty() || !self.compact_all.is_empty();
        if !self.starved_all || !waiting || self.closing {
            if let Some(w) = self.starve_wait.take() {
                w.cancel();
            }
            if !waiting {
                self.starved_all = false;
            }
            return;
        }
        self.reclaim_retired();
        if self.freeze(true).is_ok() {
            self.spawn_flush(ctx);
        }
        if !self.starved_all {
            if let Some(w) = self.starve_wait.take() {
                w.cancel();
            }
            self.check_flush_waiters();
            return;
        }
        let now = ctx.now_nanos();
        let timeout = self.shared.write_stall_timeout_nanos;
        let me = self.id;
        let (since, frozen) = match &self.starve_wait {
            None => {
                let w =
                    StallWait::start(now, now.saturating_add(timeout), &self.shared.vfs, ctx, me);
                self.starve_wait = Some(w);
                (now, false)
            }
            Some(w) => (w.since, w.stopped(now)),
        };
        // Each caller waits `timeout` itself (D240): from when it asked, or from when the
        // freeze starved if it asked before that.
        let oldest = self.starved_oldest(since);
        let idle = frozen && self.nothing_in_flight();
        if let Some(w) = &mut self.starve_wait {
            w.rearm_if_fired(frozen, now, oldest, timeout, &self.shared.vfs, ctx, me);
            if !frozen {
                // As for a room wait: freed chunks are announced to nobody (issue #141).
                w.arm_recheck(&self.shared.vfs, ctx, me);
            }
        }
        if idle {
            trace!(
                "shard {} starved freeze: refusing {} flush and {} compact callers \
                 (frozen clock, nothing in flight)",
                self.id.0,
                self.flush_waiters.len(),
                self.compact_all.len(),
            );
            if let Some(w) = self.starve_wait.take() {
                w.cancel();
            }
            self.starved_all = false;
            for (_, w) in self.flush_waiters.drain(..) {
                w.notify(Err(Error::Busy));
            }
            for (_, w, _) in self.compact_all.drain(..) {
                w.notify(Err(Error::Busy));
            }
            self.full_purged.clear();
        } else if now.saturating_sub(oldest) >= timeout {
            // The callers that waited the whole timeout themselves are refused; the rest
            // keep waiting (D240).
            let late = |at: u64| now.saturating_sub(at.max(since)) >= timeout;
            trace!(
                "shard {} starved freeze: refusing the callers waiting since {oldest}",
                self.id.0
            );
            let (refused, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.flush_waiters)
                .into_iter()
                .partition(|(at, _)| late(*at));
            self.flush_waiters = kept;
            for (_, w) in refused {
                w.notify(Err(Error::Busy));
            }
            let (refused, kept): (VecDeque<_>, VecDeque<_>) = std::mem::take(&mut self.compact_all)
                .into_iter()
                .partition(|(_, _, at)| late(*at));
            self.compact_all = kept;
            // The slots the front request rewrote are not the next one's (#805): a refused
            // front leaves its successor to rewrite them again.
            if !refused.is_empty() {
                self.full_purged.clear();
            }
            for (_, w, _) in refused {
                w.notify(Err(Error::Busy));
            }
            if self.flush_waiters.is_empty() && self.compact_all.is_empty() {
                if let Some(w) = self.starve_wait.take() {
                    w.cancel();
                }
                self.starved_all = false;
            } else {
                // The next caller's deadline, as a room wait arms its next member's.
                let next = self.starved_oldest(since).saturating_add(timeout);
                if let Some(w) = &mut self.starve_wait {
                    w.arm_timeout(next, &self.shared.vfs, ctx, me);
                }
            }
        }
    }

    /// When the longest-waiting `flush` or `compact` caller began waiting for a starved
    /// freeze that began at `since`.
    fn starved_oldest(&self, since: u64) -> u64 {
        self.flush_waiters
            .iter()
            .map(|(at, _)| *at)
            .chain(self.compact_all.iter().map(|(_, _, at)| *at))
            .min()
            .map_or(since, |at| at.max(since))
    }

    /// A flush task finished.
    fn on_flushed(
        &mut self,
        items: Vec<FlushedItem>,
        result: Result<ManifestVersion>,
        nanos: u64,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        self.flush_running = false;
        self.flushing.clear();
        // A flush retires memtables: free the slots of reader processes that are gone first
        // (#833), so their pins hold neither these nor the extents compaction frees next.
        self.shared.reclaim_dead_readers();
        // The guarded flushes this one carried are settled either way (#287). One a delete
        // voided was refused at its commit: flush those memtables again without the guard,
        // at once (not a failure). Members that waited on an install run again at the end of
        // this batch (`end_batch`).
        let mut voided = false;
        self.guarded.retain(|(root, _, state)| {
            if !items.iter().any(|i| i.root == *root) {
                return true;
            }
            if state.voided() {
                voided = true;
                self.voided_roots.insert(*root);
            }
            false
        });
        let result = match result {
            // The refusal itself (`Busy` from the commit's closure): not a failure. Any
            // other error with a guard voided is a failure as without one (an I/O error
            // while closing makes the close give up, #838).
            Err(Error::Busy) if voided => {
                trace!(
                    "shard {} guarded flush voided by a delete; flushing again",
                    self.id.0
                );
                #[cfg(feature = "test-hooks")]
                self.shared.metrics[usize::from(self.id.0)]
                    .hooks
                    .voided_flushes
                    .fetch_add(1, Ordering::Relaxed);
                self.requeue_frozen();
                self.spawn_flush(ctx);
                return;
            }
            r => r,
        };
        match result {
            Ok(_) => {
                self.flush_failures = 0;
                for item in &items {
                    self.voided_roots.remove(&item.root);
                }
                if let Some(t) = self.flush_retry.take() {
                    t.cancel();
                }
                let metrics = &self.shared.metrics[usize::from(self.id.0)];
                metrics.flushes.fetch_add(1, Ordering::Relaxed);
                metrics.flush_nanos.fetch_add(nanos, Ordering::Relaxed);
                let version = self.shared.view.load().version;
                self.shared
                    .flushed_roots
                    .retire(items.iter().map(|item| (self.id.0, item.root)));
                let landed: Vec<(TabletId, FamilyId)> =
                    items.iter().map(|i| (i.tablet, i.family)).collect();
                for item in items {
                    let key = (item.tablet, item.family);
                    let e = self.flushed.entry(key).or_insert(0);
                    *e = (*e).max(item.max_seqno);
                    let Some(slot) = self.memtables.get_mut(&key) else {
                        continue;
                    };
                    if let Some(pos) = slot.frozen.iter().position(|m| m.table.root() == item.root)
                    {
                        let m = slot.frozen.remove(pos);
                        self.retired.push((version, m.table.retire()));
                    } else if slot.seal == Seal::Flushing && slot.active.table.root() == item.root {
                        slot.seal = Seal::Flushed;
                    }
                    if slot.seal == Seal::Flushed && slot.frozen.is_empty() {
                        let slot = self.memtables.remove(&key).expect("present");
                        self.retired.push((version, slot.active.table.retire()));
                    }
                }
                // Idle slots keep their memtables here: retiring them after every flush
                // would churn a fresh chunk per slot each cycle, and a reader process's pin
                // keeps every retired chunk (#104). They retire under arena pressure only.
                self.reclaim_retired();
                self.prune_flushed_slots(&landed);
                // After the root commit that made these SSTs durable (#724).
                self.publish_flushed_through(ctx);
                self.advance_checkpoint(ctx);
            }
            Err(e) => {
                // The frozen memtables stay (the WAL keeps their data) and are queued again;
                // no flush starts until a backoff (10 ms doubling to 1 s) passes, so a
                // device that keeps failing is not rewritten back to back, even while a
                // writer waits for room (issue #141). A poisoned pager stops flushing until
                // reopen; a failure while closing makes the close unclean.
                trace!("shard {} flush failed: {e}", self.id.0);
                self.shared.metrics[usize::from(self.id.0)]
                    .flush_failures
                    .fetch_add(1, Ordering::Relaxed);
                self.requeue_frozen();
                if !self.closing {
                    self.flush_failures = self.flush_failures.saturating_add(1);
                    if let Some(t) = self.flush_retry.take() {
                        t.cancel();
                    }
                    let state = TimerState::new();
                    self.flush_retry = Some(Arc::clone(&state));
                    ctx.spawn(Box::new(ClockTimer::new(
                        &self.shared.clock_vfs,
                        ctx.now_nanos().saturating_add(backoff_nanos(
                            self.shared.flush_backoff_nanos,
                            FLUSH_BACKOFF_CAP,
                            self.flush_failures,
                        )),
                        state,
                        ctx.submitter(self.id).clone(),
                        ShardMsg::RetryFlush,
                    )));
                }
                // A tablet change waiting for this flush gives up (its tablets stay put).
                self.abort_op(crate::error::relay("flush", &e), ctx);
                // Whoever asked for this flush hears about the failure now rather than
                // waiting for a retry that may never come (a dead device).
                for (_, w) in self.flush_waiters.drain(..) {
                    w.notify(Err(crate::error::relay("flush", &e)));
                }
                // A full compaction starts with a flush: it fails with it.
                for (_, w, _) in self.compact_all.drain(..) {
                    w.notify(Err(crate::error::relay("flush", &e)));
                }
                self.full_purged.clear();
                if self.closing {
                    self.flush_failed = true;
                    self.shared.fail_close();
                }
                if self.wait_room && !self.closing {
                    // The waiting members try the flush again (until their stall timeout or
                    // `ROOM_FLUSH_ATTEMPTS` failures).
                    if let Some(w) = &mut self.room_wait {
                        w.failed_flushes += 1;
                    }
                    self.wait_room = false;
                    let _ = ctx.submitter(self.id).submit(ShardMsg::Kick);
                }
                self.try_finish_close(ctx);
                return;
            }
        }
        if self.wait_room {
            self.wait_room = false;
            let _ = ctx.submitter(self.id).submit(ShardMsg::Kick);
        }
        if self.pending.is_empty() && self.room_wait.is_some() {
            // No group waits any more: the wait (and its timeout timer) ends here rather
            // than at the next group, which may never come (issue #88).
            self.end_room_wait(ctx.now_nanos());
        }
        self.end_backoff_on_event(ctx);
        self.check_flush_waiters();
        self.spawn_flush(ctx);
        self.maintain(ctx);
        self.progress_op(ctx);
        self.try_finish_close(ctx);
    }

    /// Queues every frozen memtable that is not in the manifest (after a failed flush).
    fn requeue_frozen(&mut self) {
        let view = self.shared.view.load();
        let mut items = Vec::new();
        for (&key, slot) in &self.memtables {
            let Some(meta) = view.catalog.family(key.1) else {
                continue;
            };
            // The frozen memtables, and an active one a close flushes in place (#111,
            // `Seal::Flushing`): it was in the refused flush too, and nothing else would
            // queue it again (`freeze` skips a sealed slot), so the close waited for ever
            // (#838).
            let in_place = (slot.seal == Seal::Flushing).then_some(&slot.active);
            for m in slot.frozen.iter().chain(in_place) {
                if self.flush_queue.iter().any(|i| i.root == m.table.root()) {
                    continue;
                }
                items.push(FlushItem {
                    table: meta.table,
                    tablet: key.0,
                    family: key.1,
                    root: m.table.root(),
                    reader: m.table.reader(),
                    bytes: m.table.allocated_bytes() as u64,
                    max_seqno: m.max_seqno(),
                    has_shares: m.has_shares,
                    guard: (!self.replaying
                        && !self.voided_roots.contains(&m.table.root())
                        && flush_guard(slot, m.table.root(), &self.prepared, &view, key))
                    .then(|| guard_state(&mut self.guarded, m.table.root(), key.1)),
                    options: meta.options.clone(),
                    // As when first queued (D287): only other flushes and compactions of the
                    // slot's older SSTs (below) and writes (above) changed the slot since.
                    counter_sources: meta
                        .options
                        .kind
                        .is_aggregate()
                        .then(|| {
                            counter_sources(
                                view.ssts.family(key.0, key.1).map(|f| &**f),
                                m,
                                slot.frozen.iter().chain(std::iter::once(&slot.active)),
                            )
                        })
                        .flatten(),
                });
            }
        }
        self.flush_queue.extend(items);
    }

    /// Reclaims retired memtables no reader slot pins any more.
    fn reclaim_retired(&mut self) {
        if self.retired.is_empty() {
            return;
        }
        let oldest_pinned_view = self.shared.shm.oldest_reader_pin().map(|(_, v)| v);
        let mut keep = Vec::new();
        for (dropped_at, retired) in self.retired.drain(..) {
            match oldest_pinned_view {
                Some(v) if v != 0 && v < dropped_at => keep.push((dropped_at, retired)),
                _ => self.arena.reclaim(retired),
            }
        }
        self.retired = keep;
    }

    fn drop_tablets(&mut self, tablets: &[TabletId]) -> Result<()> {
        let keys: Vec<(TabletId, FamilyId)> = self
            .memtables
            .keys()
            .filter(|k| tablets.contains(&k.0))
            .copied()
            .collect();
        self.flushed.retain(|k, _| !tablets.contains(&k.0));
        self.flush_queue.retain(|i| !tablets.contains(&i.tablet));
        self.dropped.extend(tablets.iter().copied());
        // The balancer's samples and arrival passes of the dropped tablets go too (review
        // 5-6 6.4, #148): nothing else removes them.
        for t in tablets {
            self.loads.remove(t);
            self.arrived.remove(t);
        }
        if keys.is_empty() {
            return Ok(());
        }
        let mut retired = Vec::new();
        for key in keys {
            let slot = self.memtables.remove(&key).expect("listed");
            retired.push(slot.active.table.retire());
            retired.extend(slot.frozen.into_iter().map(|m| m.table.retire()));
        }
        self.publish_retired(retired)
    }

    fn refresh_tablets(&mut self) {
        let view = self.shared.view.load();
        if view.tablets.version() != self.tablets.version() {
            self.tablets = Arc::clone(&view.tablets);
        }
    }

    // ---- the change feed's written hold (D310) ----

    /// The change feed's lazy records of one appended group (D310): each `None` or
    /// `Buffered` record the feed needs, which no sync of this group covers (and, for
    /// `None`, no write). A single is held at its seqno (held by this group's pending), a
    /// decision at its apply seqno (held by `cross_held` until every participant applied),
    /// and a PREPARE once decided, at its apply seqno (`decide_share`): the commit's id is
    /// never held, so a hold there could lower the frontier.
    #[inline(never)]
    fn note_feed_group(&mut self, members: &[Member], ctx: &mut ShardContext<'_, ShardMsg>) {
        let Some(feed) = self.shared.feed.clone() else {
            return;
        };
        for m in members {
            if !matches!(m.durability, Durability::None | Durability::Buffered) {
                continue;
            }
            let Some(t) = &m.ticket else { continue };
            // Not `m.record()`: a second caller would take it out of line in `run_group`.
            let needed = feed.needs(|| match m.kind {
                MemberKind::CommitRecord { .. } => None,
                MemberKind::Single | MemberKind::Prepare { .. } => Some(m.bytes.batch()),
            });
            if !needed {
                continue;
            }
            let none = m.durability == Durability::None;
            match m.kind {
                MemberKind::Prepare { .. } => {
                    if let Some(share) = self.prepared.get_mut(&m.seqno) {
                        share.feed_end = Some((t.end, none));
                    }
                }
                MemberKind::CommitRecord { apply_seqno, .. } => {
                    self.note_feed_unwritten(apply_seqno, t.end, none, ctx);
                }
                MemberKind::Single => self.note_feed_unwritten(m.seqno, t.end, none, ctx),
            }
        }
    }

    /// Holds the feed's watermarks at `seqno` (still held by this group's pending, or by
    /// `cross_held`) for a fed record ending at `end` that no sync of its group covers: the
    /// synced hold always, and the written hold too when `unwritten` (a `None` record),
    /// each stored at once (Release). Arms the lazy flush and the background sync when
    /// their hold goes from empty to held.
    fn note_feed_unwritten(
        &mut self,
        seqno: Seqno,
        end: Lsn,
        unwritten: bool,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        let shard = u32::from(self.id.0);
        let sync_low = self.feed_sync_low.get();
        if seqno < sync_low {
            self.feed_sync_low.set(seqno);
            self.shared.shm.publish_synced(shard, seqno);
        }
        if seqno < self.feed_sync_open_low.get() {
            self.feed_sync_open_low.set(seqno);
        }
        self.feed_sync_end.set(self.feed_sync_end.get().max(end));
        if sync_low == u64::MAX {
            self.arm_feed_sync(ctx);
        }
        if !unwritten {
            return;
        }
        let low = self.feed_low.get();
        if seqno < low {
            self.feed_low.set(seqno);
            self.shared.shm.publish_written(shard, seqno);
        }
        self.feed_end.set(self.feed_end.get().max(end));
        if low == u64::MAX {
            self.arm_feed_flush(ctx);
        }
    }

    /// Arms the background sync's timer (*T_sync*), unless one not yet fired is armed.
    fn arm_feed_sync(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        let Some(feed) = &self.shared.feed else {
            return;
        };
        if self.feed_sync_timer.as_ref().is_some_and(|t| !t.finished()) {
            return;
        }
        let state = TimerState::new();
        self.feed_sync_timer = Some(Arc::clone(&state));
        ctx.spawn(Box::new(ClockTimer::new(
            &self.shared.clock_vfs,
            ctx.now_nanos().saturating_add(feed.sync_interval_nanos),
            state,
            ctx.submitter(self.id).clone(),
            ShardMsg::FeedSync,
        )));
    }

    /// The feed's background sync (D310, simp724's M1 on #1297): submits a sync (which
    /// writes what is buffered first) when the synced hold is still held, never waited on.
    /// Its completion lets the hold go (`FeedSynced`), so a durable feed advances on fed
    /// `Buffered` and `None` tables that nothing else syncs.
    fn feed_sync(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        if self.feed_sync_low.get() == u64::MAX || self.feed_sync_inflight || self.poisoned {
            return;
        }
        // A group sync since the hold was set may already have covered it.
        self.settle_feed_written();
        if self.feed_sync_low.get() == u64::MAX {
            return;
        }
        let Some(wal) = self.wal.as_mut() else {
            return;
        };
        match wal.submit_sync() {
            Ok(c) => {
                self.feed_sync_inflight = true;
                self.close_feed_sync_bucket();
                self.shared.metrics[usize::from(self.id.0)]
                    .feed_syncs
                    .fetch_add(1, Ordering::Relaxed);
                let submitter = ctx.submitter(self.id).clone();
                drop(c.map(move |r| {
                    let _ = submitter.submit(ShardMsg::FeedSynced { ok: r.is_ok() });
                    Ok(())
                }));
            }
            Err(_) => self.poison(crate::health::FailureCause::Io),
        }
    }

    /// A sync was just submitted: it covers the synced hold's records held so far, so they
    /// close into a bucket of their own, and the hold can move past them once it completes
    /// even if more records arrive meanwhile (#1415). Out of line: the group-sync paths call
    /// it only when the feed holds something.
    #[inline(never)]
    fn close_feed_sync_bucket(&self) {
        let low = self.feed_sync_open_low.replace(u64::MAX);
        if low != u64::MAX {
            let end = self.feed_sync_end.replace(Lsn::default());
            self.feed_sync_closed.borrow_mut().push_back((low, end));
        }
    }

    /// The background sync finished: the holds it covered go, and the timer re-arms for
    /// what was held since.
    fn on_feed_synced(&mut self, ok: bool, ctx: &mut ShardContext<'_, ShardMsg>) {
        self.feed_sync_inflight = false;
        if !ok {
            self.poison(crate::health::FailureCause::Io);
            return;
        }
        self.settle_feed_written();
        self.shared.wake_visible();
        if self.feed_sync_low.get() != u64::MAX {
            self.arm_feed_sync(ctx);
        }
    }

    /// Arms the lazy flush's timer, unless one not yet fired is armed (an earlier deadline
    /// only flushes sooner).
    fn arm_feed_flush(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        let Some(feed) = &self.shared.feed else {
            return;
        };
        if self.feed_timer.as_ref().is_some_and(|t| !t.finished()) {
            return;
        }
        let state = TimerState::new();
        self.feed_timer = Some(Arc::clone(&state));
        ctx.spawn(Box::new(ClockTimer::new(
            &self.shared.clock_vfs,
            ctx.now_nanos().saturating_add(feed.flush_interval_nanos),
            state,
            ctx.submitter(self.id).clone(),
            ShardMsg::FeedFlush,
        )));
    }

    /// Lets the written hold go once a write passed every record it covers, and the synced
    /// hold once a sync did. The synced one outlives the written one: the lazy flush never
    /// syncs, so a durable feed passes a `None` change only once a later sync covers it.
    fn settle_feed_written(&self) {
        let shard = u32::from(self.id.0);
        let (written, durable) = self
            .wal
            .as_ref()
            .map_or((Lsn::default(), Lsn::default()), |w| {
                (w.written(), w.durable())
            });
        let mut released = false;
        if self.feed_low.get() != u64::MAX && written >= self.feed_end.get() {
            self.feed_low.set(u64::MAX);
            self.shared.shm.publish_written(shard, u64::MAX);
            released = true;
        }
        let held = self.feed_sync_low.get();
        if held != u64::MAX {
            // Drop what the syncs so far covered; the hold moves up to what's left (#1415).
            let mut closed = self.feed_sync_closed.borrow_mut();
            while closed.front().is_some_and(|&(_, end)| end <= durable) {
                closed.pop_front();
            }
            if self.feed_sync_end.get() <= durable {
                self.feed_sync_open_low.set(u64::MAX);
            }
            let low = closed
                .iter()
                .map(|&(low, _)| low)
                .fold(self.feed_sync_open_low.get(), Seqno::min);
            debug_assert!(low >= held, "a settle never lowers the synced hold");
            if low != held {
                self.feed_sync_low.set(low);
                self.shared.shm.publish_synced(shard, low);
                // Any rise, not just a release to MAX, can let a hold waiter through.
                released = true;
            }
        }
        // An async feed waiting on one of these holds (D310 PR 5a): after the publish.
        if released && let Some(feed) = &self.shared.feed {
            feed.wake_hold_waiters();
        }
    }

    /// The lazy flush (D310): writes the buffered records (no sync) so the change feed's
    /// frontier passes them, then lets the hold go. Off the commit path; a no-op once a
    /// stronger write carried them.
    fn feed_flush(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        if self.feed_low.get() == u64::MAX || self.poisoned {
            return;
        }
        let Some(wal) = self.wal.as_mut() else {
            return;
        };
        if wal.write().is_err() {
            self.poison(crate::health::FailureCause::Io);
            return;
        }
        self.settle_feed_written();
        if self.feed_low.get() != u64::MAX {
            // A record behind a segment header that still waits for the previous segment's
            // sync (#19): try again after another interval.
            self.arm_feed_flush(ctx);
        } else {
            self.shared.wake_visible();
        }
    }

    // ---- watermarks and timestamps ----

    /// The lowest seqno this shard holds back from readers: a group whose records are not
    /// yet where a crash recovers them (`Group::unwritten`). A group waiting only for its
    /// sync does not hold it: a commit is visible once written and applied, and its future
    /// still resolves only when its durability is met (D227, amending D19). A decided
    /// cross-shard seqno is held by the allocator instead, until its last participant
    /// applied (shm `CROSS_HELD`, D278).
    fn watermark(&self) -> Seqno {
        self.unresolved
            .iter()
            .filter(|g| g.unwritten)
            .filter_map(|g| g.first)
            .min()
            .unwrap_or(u64::MAX)
    }

    /// `watermark()`, and the durable watermark, in one pass over `unresolved`. The durable
    /// one is the lowest seqno this shard holds that is not yet durable at its level: every
    /// unresolved group (its sync has not returned: D19's rule, which durable snapshots
    /// keep; D227, ICR 0037), and a group whose sync failed (`sync_failed_floor`).
    #[inline]
    fn watermarks(&self) -> (Seqno, Seqno) {
        let (mut pending, mut durable) = (u64::MAX, self.sync_failed_floor);
        for g in &self.unresolved {
            if let Some(first) = g.first {
                durable = durable.min(first);
                if g.unwritten {
                    pending = pending.min(first);
                }
            }
        }
        (pending, durable)
    }

    fn publish_watermark(&self) {
        // The change feed's written hold goes once a write passed its records (D310). Never
        // held with the feed off: one compare.
        if self.feed_sync_low.get() != u64::MAX {
            self.settle_feed_written();
        }
        let shard = u32::from(self.id.0);
        let (pending, durable) = self.watermarks();
        debug_assert_eq!(pending, self.watermark());
        // Durable first: a reader that sees the raised pending watermark (Acquire) then sees
        // the durable one covering what is applied but not yet synced. An unchanged value is
        // already published.
        if durable != self.published_durable.get() {
            self.shared.shm.publish_durable(shard, durable);
            self.published_durable.set(durable);
        }
        self.shared.shm.publish_pending(shard, pending);
        self.shared.wake_visible();
    }

    /// Reserves a group's `n` seqnos and `k` default timestamps per FORMAT §11.3 from the one
    /// allocator (D271), which stores the group's hold in this shard's pending watermark under
    /// its lock (D300). Returns the first seqno and the first timestamp.
    fn reserve_stamps(&mut self, n: u64, k: u64) -> (Seqno, Timestamp) {
        let shm = &self.shared.shm;
        let shard = u32::from(self.id.0);
        let now = self.shared.clock_vfs.now_micros();
        let (first, t0) = self.shared.clock.reserve_group(
            n,
            k,
            now,
            self.last_stamp,
            shm,
            shard,
            self.watermark(),
        );
        trace!(
            "shard {} reserves {first}+{n} at {t0}+{k} (now {now}, last {})",
            self.id.0, self.last_stamp
        );
        self.note_stamped(t0 + k.max(1) - 1);
        (first, t0)
    }

    /// This shard stamped up to `ts`, or applied or replayed a record at `ts`: its last stamp
    /// (D271's `last_X`), local to the shard thread.
    fn note_stamped(&mut self, ts: Timestamp) {
        self.last_stamp = self.last_stamp.max(ts);
    }

    // ---- reads on the shard (predicates, validation) ----

    /// The sources of `(tablet, family)` for a point read at the applied state: `mems`
    /// (this shard's memtables not yet in SSTs) and the view's SSTs.
    fn point_sources(
        &self,
        view: &View,
        mems: &[MemtableReader],
        tablet: TabletId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
    ) -> Result<Vec<Source>> {
        let mut out = Vec::new();
        self.point_sources_into(view, mems, tablet, family, row, qualifier, &mut out)?;
        Ok(out)
    }

    /// [`point_sources`](Self::point_sources) into `out` (a reused resolver's own list).
    #[allow(clippy::too_many_arguments)]
    fn point_sources_into(
        &self,
        view: &View,
        mems: &[MemtableReader],
        tablet: TabletId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
        out: &mut Vec<Source>,
    ) -> Result<()> {
        mem_sources_from(mems, &ScanFilter::all(), out);
        let l = view.locate(self.id, tablet, family);
        if let Some(fam) = l.ssts
            && !fam.is_empty()
        {
            let mut key = ColumnKey::new(row, qualifier);
            sst_sources_point::<false>(fam, &view.ssts, &mut key, l.priority, out)?;
        }
        Ok(())
    }

    /// Resolves the newest version of one column at the latest state (everything applied).
    fn read_latest(
        &self,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        // The view is loaded and the memtables picked while `flushed_roots` is held: a
        // manifest commit adds a flushed memtable's root and stores the view with its SST
        // under that lock (issue #131), so the two never both hold its data, nor both miss it.
        let (view, mems) = self.shared.flushed_roots.read(|flushed| {
            let view = self.shared.view.load_full();
            let mems = view
                .tablets()
                .route(table, row)
                .and_then(|(tablet, _)| self.memtables.get(&(tablet, family)))
                .map(|slot| slot.readers(self.id, flushed))
                .unwrap_or_default();
            (view, mems)
        });
        let Some((tablet, _)) = view.tablets().route(table, row) else {
            return Ok(None);
        };
        let Some(meta) = view.catalog.family(family) else {
            return Ok(None);
        };
        let sources = self.point_sources(&view, &mems, tablet, family, row, qualifier)?;
        if sources.is_empty() {
            return Ok(None);
        }
        let mut opts = ResolveOptions::new(u64::MAX, self.shared.clock_vfs.now_micros());
        opts.ttl_micros = meta.options.ttl_micros;
        opts.versions = 1;
        opts.merge = meta.merge_op.clone();
        opts.counter = meta.options.kind.is_aggregate();
        let resolver_blobs = crate::read::ResolverBlobs::attach(&mut opts, &view.ssts);
        let mut resolver = Resolver::new(MergingCursor::new(sources), opts);
        resolver.seek_column(row, qualifier)?;
        let next = resolver.next_cell();
        crate::read::ResolverBlobs::check(resolver_blobs.as_ref())?;
        let Some(cell) = next.map_err(|e| crate::read::read_error(e, meta))? else {
            return Ok(None);
        };
        // A separated value is compared as the value, not its pointer.
        Ok(Some(match view.ssts.read_blob(cell.value)? {
            Some(v) => v.to_vec(),
            None => cell.value.to_vec(),
        }))
    }

    fn evaluate(&self, table: TableId, row: &[u8], predicate: &Predicate) -> Result<bool> {
        Ok(match predicate {
            Predicate::Exists { family, qualifier } => {
                self.read_latest(table, *family, row, qualifier)?.is_some()
            }
            Predicate::Absent { family, qualifier } => {
                self.read_latest(table, *family, row, qualifier)?.is_none()
            }
            Predicate::Value {
                family,
                qualifier,
                predicate,
            } => self
                .read_latest(table, *family, row, qualifier)?
                .is_some_and(|v| crate::read::predicate_matches(predicate, &v)),
        })
    }

    /// A returning check that applied (D314 amendment 2): its counters folded, its previous
    /// values at the seqno below it, and its reported columns as of the commit (at its seqno,
    /// with TTL at its timestamp), all under one lock of the slot. The row is the check's,
    /// so a check that writes nothing still reads it.
    #[cold]
    #[inline(never)]
    fn fill_applied_check(
        &mut self,
        slot: &CheckSlot,
        bytes: &Bytes,
        table: TableId,
        row: &[u8],
        seqno: Seqno,
        commit_ts: Timestamp,
    ) {
        let mut out = slot.lock().unwrap_or_else(PoisonError::into_inner);
        out.cells = Some(self.fold_returning(bytes, seqno, commit_ts));
        let of = std::mem::take(&mut out.previous_of);
        out.previous = self.column_values(table, row, of, seqno.saturating_sub(1), commit_ts);
        let of = std::mem::take(&mut out.current_of);
        out.current = self.column_values(table, row, of, seqno, commit_ts);
    }

    /// Each of `columns` of `row`, its newest visible version at `seqno` with TTL judged at
    /// `now`.
    fn column_values(
        &self,
        table: TableId,
        row: &[u8],
        columns: Vec<(FamilyId, Vec<u8>)>,
        seqno: Seqno,
        now: Timestamp,
    ) -> Vec<crate::engine::Previous> {
        columns
            .into_iter()
            .map(|(family, qualifier)| crate::engine::Previous {
                value: self.read_before::<true>(table, family, row, &qualifier, seqno, now),
                family,
                qualifier,
            })
            .collect()
    }

    /// [`evaluate`](Self::evaluate) for a returning check (D314 amendment 2): the condition's
    /// column read once, as a cell, both matched and reported (simp724's S2 on #1446), so a
    /// blob, a counter's fold or a TTL can't make them disagree. When the condition fails,
    /// the slot gets every reported column as the check saw it, read with the same view and
    /// the same `now`, before the reply (the second place the slot is filled, S3).
    #[cold]
    #[inline(never)]
    fn check_returning(
        &self,
        table: TableId,
        row: &[u8],
        predicate: &Predicate,
        out: &CheckSlot,
    ) -> Result<bool> {
        let (family, qualifier) = predicate_column(predicate);
        let now = self.shared.clock_vfs.now_micros();
        let cell = self.read_before::<true>(table, family, row, qualifier, u64::MAX, now)?;
        let holds = match predicate {
            Predicate::Exists { .. } => cell.is_some(),
            Predicate::Absent { .. } => cell.is_none(),
            Predicate::Value { predicate, .. } => cell
                .as_ref()
                .is_some_and(|c| crate::read::predicate_matches(predicate, c.stored())),
        };
        if holds {
            return Ok(true);
        }
        let mut out = out.lock().unwrap_or_else(PoisonError::into_inner);
        let of = std::mem::take(&mut out.current_of);
        out.current = of
            .into_iter()
            .map(|(f, q)| {
                let value = if f == family && q == qualifier {
                    Ok(cell.clone())
                } else {
                    self.read_before::<true>(table, f, row, &q, u64::MAX, now)
                };
                crate::engine::Previous {
                    family: f,
                    qualifier: q,
                    value,
                }
            })
            .collect();
        Ok(false)
    }

    /// Whether a write above `snapshot` on this shard could change what `read` read
    /// (optimistic validation): for a family read, any entry of `(table, row, family)`; for a
    /// cell read, `cell_conflicts`. Reads of rows other shards own are theirs to check.
    fn conflicts(&mut self, snapshot: Seqno, read: &ReadKey) -> Result<bool> {
        let Some((tablet, shard)) = self.tablets.route(read.table, &read.row) else {
            return Ok(false);
        };
        if shard != self.id {
            return Ok(false);
        }
        if let Some(qualifier) = &read.qualifier {
            return self.cell_conflicts(snapshot, read, tablet, qualifier);
        }
        self.key_buf.clear();
        encode_row_prefix(&mut self.key_buf, &read.row)?;
        let prefix = std::mem::take(&mut self.key_buf);
        let mut found = false;
        if let Some(slot) = self.memtables.get(&(tablet, read.family)) {
            let mut past_cell = std::mem::take(&mut self.seek_buf);
            let scanned = self.shared.flushed_roots.read(|flushed| -> Result<bool> {
                for entry in slot.unflushed(self.id, flushed) {
                    let reader = entry.table.reader();
                    let mut it = reader.iter();
                    it.seek(&prefix)?;
                    while it.valid() && it.key().starts_with(&prefix) {
                        #[cfg(feature = "test-hooks")]
                        self.shared.metrics[usize::from(self.id.0)]
                            .hooks
                            .validate_entries
                            .fetch_add(1, Ordering::Relaxed);
                        let (_, _, seqno, _) = split_suffix(it.key())?;
                        if seqno > snapshot {
                            return Ok(true);
                        }
                        if entry.explicit_ts {
                            it.next()?;
                            continue;
                        }
                        // D273: every timestamp here came from D271's allocator, monotone in
                        // seqno, and a cell's versions sort newest timestamp first (newest
                        // seqno first among equal ones): its first version holds its largest
                        // seqno, so its older versions cannot be above the snapshot. Step to
                        // the next entry; past the cell's versions with one seek if it is an
                        // older one.
                        let key = it.key();
                        let body = &key[..key.len() - SUFFIX_LEN];
                        past_cell.clear();
                        past_cell.extend_from_slice(body);
                        it.next()?;
                        if it.valid() && it.key().starts_with(&past_cell) {
                            past_cell.extend_from_slice(&[0xFF; SUFFIX_LEN]);
                            it.seek(&past_cell)?;
                        }
                    }
                }
                Ok(false)
            });
            self.seek_buf = past_cell;
            found = scanned?;
        }
        if !found {
            let view = self.shared.view.load();
            let l = view.locate(self.id, tablet, read.family);
            if let Some(fam) = l.ssts {
                'ssts: for sst in fam.iter() {
                    if sst.meta.seqno_range.1 <= snapshot {
                        continue;
                    }
                    let mut past = Vec::new();
                    crate::read::past_row(&prefix, &mut past);
                    if sst.first_row() >= past.as_slice() || sst.last_row() < prefix.as_slice() {
                        continue;
                    }
                    let reader = sst.reader(&view.ssts, l.priority)?;
                    let mut it =
                        reader.iter(ScanFilter::all(), pigeonhole_sst::ReadOptions::default());
                    it.seek(&prefix)?;
                    while it.valid() && it.key().starts_with(&prefix) {
                        let (_, _, seqno, _) = split_suffix(it.key())?;
                        if seqno > snapshot {
                            found = true;
                            break 'ssts;
                        }
                        it.next()?;
                    }
                }
            }
        }
        self.key_buf = prefix;
        Ok(found)
    }

    /// D275: whether an entry above `snapshot` could change the one cell `read` names: an
    /// entry of its column (a put, merge operand, counter increment, cell or column delete), or
    /// a family marker of its row (a family delete, or a row delete's marker in this family).
    /// Writes to other qualifiers leave the cell as read. Every marker version of the row is
    /// read whatever the memtable's `explicit_ts` flag: a marker may carry an explicit
    /// timestamp, so the row's markers need not follow seqno order, and they are few. Of the
    /// column, the first version only where D273's order holds, else all of its versions.
    fn cell_conflicts(
        &mut self,
        snapshot: Seqno,
        read: &ReadKey,
        tablet: TabletId,
        qualifier: &[u8],
    ) -> Result<bool> {
        let mut marker = std::mem::take(&mut self.key_buf);
        let mut column = std::mem::take(&mut self.seek_buf);
        marker.clear();
        column.clear();
        let found = match encode_marker_prefix(&mut marker, &read.row)
            .and_then(|()| encode_column_prefix(&mut column, &read.row, qualifier))
        {
            // A row or qualifier no key may hold: nothing was written there.
            Err(_) => Ok(false),
            Ok(()) => self.cell_entries_above(snapshot, read, tablet, qualifier, &marker, &column),
        };
        self.key_buf = marker;
        self.seek_buf = column;
        found
    }

    /// [`cell_conflicts`](Self::cell_conflicts)' walk, with the row's marker prefix and the
    /// column prefix built: the unflushed memtables, then the SSTs holding anything above
    /// `snapshot` whose filters admit the column or the row's markers.
    fn cell_entries_above(
        &self,
        snapshot: Seqno,
        read: &ReadKey,
        tablet: TabletId,
        qualifier: &[u8],
        marker: &[u8],
        column: &[u8],
    ) -> Result<bool> {
        #[cfg(feature = "test-hooks")]
        let hooks = &self.shared.metrics[usize::from(self.id.0)].hooks;
        if let Some(slot) = self.memtables.get(&(tablet, read.family)) {
            let found = self.shared.flushed_roots.read(|flushed| -> Result<bool> {
                for entry in slot.unflushed(self.id, flushed) {
                    let reader = entry.table.reader();
                    let mut it = reader.iter();
                    it.seek(marker)?;
                    while it.valid() && it.key().starts_with(marker) {
                        #[cfg(feature = "test-hooks")]
                        hooks.validate_entries.fetch_add(1, Ordering::Relaxed);
                        if split_suffix(it.key())?.2 > snapshot {
                            return Ok(true);
                        }
                        it.next()?;
                    }
                    it.seek(column)?;
                    while it.valid() && it.key().starts_with(column) {
                        #[cfg(feature = "test-hooks")]
                        hooks.validate_entries.fetch_add(1, Ordering::Relaxed);
                        if split_suffix(it.key())?.2 > snapshot {
                            return Ok(true);
                        }
                        if !entry.explicit_ts {
                            // D273: the column's first version holds its largest seqno.
                            break;
                        }
                        it.next()?;
                    }
                }
                Ok(false)
            })?;
            if found {
                return Ok(true);
            }
        }
        let view = self.shared.view.load();
        let l = view.locate(self.id, tablet, read.family);
        let Some(fam) = l.ssts else {
            return Ok(false);
        };
        let row = &marker[..marker.len() - MARKER_QUALIFIER.len()];
        let mut past = Vec::new();
        crate::read::past_row(row, &mut past);
        let mut probe = None;
        for sst in fam.iter() {
            if sst.meta.seqno_range.1 <= snapshot
                || sst.first_row() >= past.as_slice()
                || sst.last_row() < row
            {
                continue;
            }
            let reader = sst.reader(&view.ssts, l.priority)?;
            // The point read's filter probe: the column filter is keyed per column, so a miss
            // on the column and on the row's markers rules the SST out.
            let probe =
                probe.get_or_insert_with(|| Probe::new(&mut ColumnKey::new(&read.row, qualifier)));
            if !probe.admits(&reader) {
                continue;
            }
            // SSTs carry no `explicit_ts` flag (D273): every version is read.
            let mut it = reader.iter(ScanFilter::all(), pigeonhole_sst::ReadOptions::default());
            for prefix in [marker, column] {
                it.seek(prefix)?;
                while it.valid() && it.key().starts_with(prefix) {
                    if split_suffix(it.key())?.2 > snapshot {
                        return Ok(true);
                    }
                    it.next()?;
                }
            }
        }
        Ok(false)
    }

    // ---- apply ----

    /// Applies `bytes` at `seqno`/`commit_ts` to this shard's memtables, last write winning
    /// per `(column, timestamp)` (decision D34). Records the slots written in
    /// `touched_slots`.
    fn apply(
        &mut self,
        batch: BatchRef<'_>,
        seqno: Seqno,
        commit_ts: Timestamp,
        decoded: u32,
    ) -> Result<()> {
        // Nothing is applied once the close reported: no flush would persist it (a late
        // cross-shard decision is left to the WAL, `on_decide`).
        debug_assert_ne!(
            self.close_stage,
            CloseStage::Reported,
            "shard {} applied {seqno} after its close reported",
            self.id.0
        );
        let bytes = batch.as_bytes();
        let dups = self.dedup.scan(batch, bytes, commit_ts, decoded);
        let threshold = self.shared.memtable_freeze_bytes as usize;
        let tablets = Arc::clone(&self.tablets);
        // The run (`MutKey::run`: one table and row) last routed, and its tablet.
        let mut last_route: Option<(u32, TabletId)> = None;
        // The run whose escaped row `key_buf` starts with, and the prefix's length.
        let mut row_prefix: Option<(u32, usize)> = None;
        // The slot the last write went to: a run of writes to it records it once.
        let mut last_slot: Option<(TabletId, FamilyId)> = None;
        let mut key_buf = std::mem::take(&mut self.key_buf);
        let mut result = Ok(());
        self.touched_slots.clear();
        let track = !self.replaying
            && self.shared.balance.enabled
            && self.shared.balance.interval_nanos > 0;
        // D290: the row cache follows the commit (decided once per apply, so the cache-off
        // loop keeps its one branch on `follow`).
        let follow = !self.replaying && self.shared.row_cache.is_some();

        // The mutations as the scan decoded them (the batch is decoded once).
        let keys = std::mem::take(&mut self.dedup.keys);
        // D273: a batch with an explicit timestamp, or a replayed record (possibly from before
        // D271), may write versions out of seqno order: the memtables it writes are validated
        // whole.
        let unordered = self.dedup.explicit || self.replaying;
        for (i, k) in keys.iter().enumerate() {
            let m = pigeonhole_format::wal::Mutation {
                table: TableId(k.table),
                family: FamilyId(k.family),
                kind: k.kind,
                row: span(bytes, k.row),
                qualifier: span(bytes, k.qualifier),
                ts: Some(k.ts),
                value: span(bytes, k.value),
            };
            if dups && !self.dedup.wins(i) {
                // A value separated at commit time that loses the collapse: its blob file
                // (its own, `large::separate`) holds nothing live; the commit's settle hook
                // releases it (#230). At replay the open sweep does.
                if !self.replaying
                    && m.kind == Kind::Put
                    && let Some(p) = pigeonhole_compaction::blob_pointer(m.value)
                {
                    self.shared.large.note_dropped(p.blob_file);
                }
                continue;
            }
            let tablet = match last_route {
                Some((run, id)) if run == k.run => id,
                _ => {
                    // A row of a dropped table, or one another shard owns (replay of a
                    // stream written under a different shard count), is not ours.
                    let Some((id, owner)) = tablets.route(m.table, m.row) else {
                        continue;
                    };
                    if owner != self.id {
                        continue;
                    }
                    last_route = Some((k.run, id));
                    if track {
                        self.note_write(id, m.row);
                    }
                    // Before the write is inserted, so before it can be visible (D201), whatever
                    // the write's kind: every cache in every process keys on it (D281).
                    // The epochs exist exactly when the row cache does (both from
                    // `row_cache_bytes > 0`), so outside replay `follow` covers them.
                    if follow && let Some(epochs) = &self.shared.row_epochs {
                        // D290: the slot's value before this commit. `seqno` itself is a
                        // later run of this commit's writes to the row (A, B, A).
                        let p = epochs.note_write_prev(m.table, m.row, seqno);
                        if p < seqno {
                            self.cache_rows.push((k.table, k.row, p));
                        } else if p > seqno {
                            self.cache_stale.push((k.table, k.row));
                        }
                    }
                    id
                }
            };
            if self.replaying
                && self
                    .flushed
                    .get(&(tablet, m.family))
                    .is_some_and(|f| seqno <= *f)
            {
                // Already in an SST (decision: replay applies only seqnos above SetFlushed).
                continue;
            }
            let ts = m.ts.unwrap_or(commit_ts);
            // The escaped row stays in `key_buf` across a run of writes to one row: only the
            // qualifier and suffix are encoded for each.
            let row_len = match row_prefix {
                Some((run, len)) if run == k.run => len,
                _ => {
                    key_buf.clear();
                    if let Err(e) = encode_row_prefix(&mut key_buf, m.row) {
                        result = Err(e.into());
                        break;
                    }
                    row_prefix = Some((k.run, key_buf.len()));
                    key_buf.len()
                }
            };
            key_buf.truncate(row_len);
            if m.kind == Kind::FamilyDelete {
                encode_marker_after_row(&mut key_buf, ts, seqno);
            } else if let Err(e) =
                encode_key_after_row(&mut key_buf, m.qualifier, ts, seqno, m.kind)
            {
                result = Err(e.into());
                break;
            }
            let slot = match slot_of(
                &mut self.memtables,
                &mut self.arena,
                &mut self.view_dirty,
                (tablet, m.family),
                self.shared.tail_index,
            ) {
                Ok(s) => s,
                Err(e) => {
                    result = Err(e);
                    break;
                }
            };
            if m.kind == Kind::FamilyDelete {
                // Before the marker is linked, so a read that can see it knows to look for
                // markers (ICR 0020).
                slot.active.table.note_marker();
            }
            if let Err(e) = slot.active.table.insert(&mut self.arena, &key_buf, m.value) {
                result = Err(e.into());
                break;
            }
            slot.active.min_ts = slot.active.min_ts.min(ts);
            slot.active.explicit_ts |= unordered;
            if !matches!(m.kind, Kind::Put | Kind::Merge) {
                slot.active.deletes = true;
                // D290: before it can be visible, and before a later write to the row.
                // Replay too (not gated on `replaying`): a delete recovered from the WAL is in
                // no SST yet, so only this raises the ceiling over it.
                if let Some(rc) = &self.shared.row_cache {
                    rc.note_delete(ts);
                }
            }
            if last_slot != Some((tablet, m.family)) {
                last_slot = Some((tablet, m.family));
                if !self.touched_slots.contains(&(tablet, m.family)) {
                    self.touched_slots.push((tablet, m.family));
                }
            }
            if slot.active.table.allocated_bytes() >= threshold
                && !self.to_freeze.contains(&(tablet, m.family))
            {
                self.to_freeze.push((tablet, m.family));
            }
        }
        self.dedup.keys = keys;
        if result.is_ok()
            && let Some(e) = self.dedup.error.take()
        {
            // Mutations before the undecodable one were applied, as they always were.
            result = Err(e.into());
        }
        self.key_buf = key_buf;
        if follow && !(self.cache_rows.is_empty() && self.cache_stale.is_empty()) {
            self.follow_commit(bytes, seqno, dups, result.is_ok());
        }
        result
    }

    // ---- counter checkpoints (D291) ----

    /// Keeps a counter get's result as a `Put` base at the seqno of the newest entry its fold
    /// read, so later reads of the counter stop there instead of folding every operand. No
    /// read at any seqno can tell: the value is the column's value at that seqno, and `Put`
    /// sorts before the same seqno's operands (FORMAT §2), so a read at or above it folds
    /// what is newer onto it and a read below it never sees it. Counter families only: their
    /// deletes hide only older entries, so a base below a delete is hidden with the rest.
    /// Their operator is always the built-in `i64` add, associative, and its result is a
    /// valid base; a counter family with another operator would need both properties.
    ///
    /// Kept only while that entry is still in the active memtable, so the memtable's seqno
    /// range does not change (D287's disjoint ranges, D227's freeze point) and a rotated or
    /// moved column drops it. Not logged (replay rebuilds the operands it stands for), no row
    /// epoch raised (no value changes), no room reserved or waited for, and no write load
    /// counted: a checkpoint that does not fit with room to spare is dropped.
    fn counter_checkpoint(&mut self, c: &crate::read::CounterCheckpoint) {
        let kept = self.try_counter_checkpoint(c);
        let m = &self.shared.metrics[usize::from(self.id.0)];
        if kept {
            m.checkpoints.fetch_add(1, Ordering::Relaxed);
        } else {
            m.checkpoints_dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// D314: each returning cell's value at `seqno`, just after its commit's apply. Every
    /// seqno below it that writes the row has been applied here (a returning member waits
    /// for undecided shares on its row, as a predicate does), so this read at the applied
    /// state is the read at `seqno`. A bucket's TTL is judged at the commit's own timestamp.
    /// Fast path: the active memtable, newest first, down to a `Put` base; otherwise a full
    /// point read. A fold of `RETURN_CHECKPOINT_STEPS` operands or more, or one that took
    /// the full read, leaves its value as a D291 checkpoint; a `None` never does.
    #[cold]
    #[inline(never)]
    fn fold_returning(
        &mut self,
        bytes: &Bytes,
        seqno: Seqno,
        commit_ts: Timestamp,
    ) -> Vec<crate::engine::Returned> {
        let view = self.shared.view.load_full();
        let Ok(batch) = bytes.batch() else {
            return Vec::new();
        };
        let mut out: Vec<crate::engine::Returned> = Vec::new();
        for c in return_cells(batch, &view) {
            // Each cell once, in the order the batch first writes it. The scan is bounded by
            // one row's mutations: a returning batch is one row (`Engine::commit_returning`
            // refuses any other), so family, qualifier and timestamp name a cell.
            if out
                .iter()
                .any(|r| r.family == c.family && r.ts == c.ts && r.qualifier == c.qualifier)
            {
                continue;
            }
            let value = self.fold_cell(&c, seqno, commit_ts);
            out.push(crate::engine::Returned {
                family: c.family,
                qualifier: c.qualifier.to_vec(),
                ts: c.ts,
                value,
            });
        }
        out
    }

    /// One cell's value for [`fold_returning`](Self::fold_returning), leaving a checkpoint as
    /// it describes.
    fn fold_cell(
        &mut self,
        c: &ReturnCell<'_>,
        seqno: Seqno,
        commit_ts: Timestamp,
    ) -> Result<Option<i64>> {
        if c.ttl != 0 && c.ts.saturating_add(c.ttl) <= commit_ts {
            // Expired at the commit's own time: what a read then returns.
            return Ok(None);
        }
        // A family that keeps `max_versions` hides this version once that many newer
        // ones exist, as a read does: only the full read counts them.
        let fast = if c.max_versions == 0 {
            let mut key = std::mem::take(&mut self.return_key);
            let fast = self.fold_fast(c, seqno, &mut key);
            self.return_key = key;
            fast
        } else {
            None
        };
        let metrics = &self.shared.metrics[usize::from(self.id.0)];
        if fast.is_some() {
            metrics.returning_fast.fetch_add(1, Ordering::Relaxed);
        } else {
            metrics.returning_full.fetch_add(1, Ordering::Relaxed);
        }
        let (value, steps, slow) = match fast {
            Some((v, steps)) => (Ok(v), steps, false),
            None => (
                self.read_cell(c, seqno, c.ttl, c.max_versions, commit_ts),
                0,
                true,
            ),
        };
        if let Ok(Some(v)) = value
            && (slow || steps >= RETURN_CHECKPOINT_STEPS)
            && let Some((tablet, _)) = self.tablets.route(c.table, c.row)
        {
            let mut stored = Vec::with_capacity(9);
            pigeonhole_format::value::encode_value(
                &mut stored,
                pigeonhole_format::value::ValueRef::I64(v),
            );
            let cp = crate::read::CounterCheckpoint {
                shard: self.id,
                table: c.table,
                tablet,
                family: c.family,
                row: c.row.to_vec(),
                qualifier: c.qualifier.to_vec(),
                ts: c.ts,
                seqno,
                stored,
            };
            self.counter_checkpoint(&cp);
        }
        value
    }

    /// The slow path: `c`'s value at `seqno` through the view (its memtables and SSTs), for
    /// its own timestamp, with the TTL judged at `now` and the family's `max_versions` (0:
    /// all) applied as a read applies them. At `seqno`, not at the applied state: a
    /// cross-shard share decided after this member's stamp may already have applied here
    /// above it.
    fn read_cell(
        &self,
        c: &ReturnCell<'_>,
        seqno: Seqno,
        ttl: u64,
        max_versions: u32,
        now: Timestamp,
    ) -> Result<Option<i64>> {
        let (view, mems) = self.shared.flushed_roots.read(|flushed| {
            let view = self.shared.view.load_full();
            let mems = view
                .tablets()
                .route(c.table, c.row)
                .and_then(|(tablet, _)| self.memtables.get(&(tablet, c.family)))
                .map(|slot| slot.readers(self.id, flushed))
                .unwrap_or_default();
            (view, mems)
        });
        let Some((tablet, _)) = view.tablets().route(c.table, c.row) else {
            return Ok(None);
        };
        let Some(meta) = view.catalog.family(c.family) else {
            return Ok(None);
        };
        // A resolver of this thread's pool (the read path's), so the full read allocates no
        // resolver, cursor or source list of its own.
        let mut resolver = crate::read::take_scan_resolver();
        let filled = self.point_sources_into(
            &view,
            &mems,
            tablet,
            c.family,
            c.row,
            c.qualifier,
            resolver.cursor_mut().sources_mut(),
        );
        if filled.is_err() || resolver.cursor_mut().sources().is_empty() {
            crate::read::give_back(resolver);
            return filled.map(|()| None);
        }
        let mut opts = ResolveOptions::new(seqno, now);
        opts.ttl_micros = ttl;
        opts.merge = meta.merge_op.clone();
        opts.counter = meta.options.kind.is_aggregate();
        if max_versions == 0 {
            // Just this version.
            opts.versions = 1;
            opts.time_range = Some((c.ts, c.ts.saturating_add(1)));
        } else {
            // The versions a read returns, newest first; this one only if among them.
            opts.versions = max_versions;
        }
        let mut col = Vec::with_capacity(c.row.len() + c.qualifier.len() + 24);
        encode_row_prefix(&mut col, c.row)?;
        encode_key_after_row(&mut col, c.qualifier, 0, 0, Kind::Put)?;
        col.truncate(col.len() - SUFFIX_LEN);
        let blobs = crate::read::ResolverBlobs::attach(&mut opts, &view.ssts);
        resolver.cursor_mut().reset();
        resolver.reset(opts);
        let found = (|| -> Result<Option<Vec<u8>>> {
            resolver.seek_column(c.row, c.qualifier)?;
            loop {
                let next = resolver.next_cell();
                let Some(cell) = next.map_err(|e| crate::read::read_error(e, meta))? else {
                    return Ok(None);
                };
                if !cell.key.starts_with(&col) || cell.key.len() != col.len() + SUFFIX_LEN {
                    return Ok(None);
                }
                match cell.ts.cmp(&c.ts) {
                    std::cmp::Ordering::Greater => {}
                    std::cmp::Ordering::Equal => return Ok(Some(cell.value.to_vec())),
                    std::cmp::Ordering::Less => return Ok(None),
                }
            }
        })();
        crate::read::give_back(resolver);
        let found = found?;
        crate::read::ResolverBlobs::check(blobs.as_ref())?;
        let Some(value) = found else {
            return Ok(None);
        };
        let stored = match view.ssts.read_blob(&value)? {
            Some(v) => v.to_vec(),
            None => value,
        };
        decode_i64(&stored)
            .map(Some)
            .ok_or_else(|| Error::Corruption("a counter cell is not an i64".into()))
    }

    /// D314 amendment 1: each column of `previous_of` (of the commit's one row) as it was
    /// just before the commit at `seqno`: its newest visible version at `seqno - 1`, with a
    /// TTL judged at the commit's own timestamp. Every seqno below `seqno` that writes the
    /// row has been applied here (the returning member waited for undecided shares on its
    /// row), so concurrent swaps of one cell each see the one before. A point read through
    /// the view, as [`read_cell`](Self::read_cell): with explicit timestamps an older source
    /// can hold a newer version than the active memtable, so there is no memtable walk.
    #[cold]
    #[inline(never)]
    fn previous_values(
        &self,
        bytes: &Bytes,
        previous_of: Vec<(FamilyId, Vec<u8>)>,
        seqno: Seqno,
        commit_ts: Timestamp,
    ) -> Vec<crate::engine::Previous> {
        let row = bytes
            .batch()
            .ok()
            .and_then(|b| b.iter().flatten().next().map(|m| (m.table, m.row.to_vec())));
        previous_of
            .into_iter()
            .map(|(family, qualifier)| {
                let value = match &row {
                    Some((table, row)) => self.read_before::<false>(
                        *table,
                        family,
                        row,
                        &qualifier,
                        seqno.saturating_sub(1),
                        commit_ts,
                    ),
                    None => Ok(None),
                };
                crate::engine::Previous {
                    family,
                    qualifier,
                    value,
                }
            })
            .collect()
    }

    /// The newest visible version of one column at `seqno`, with the family's TTL judged at
    /// `now`, as a get at that snapshot returns it (a separated value read out).
    ///
    /// `COLD` changes nothing in the read: it makes the returning check's callers
    /// (`::<true>`) their own instance, closures included, so `previous_values` (`::<false>`)
    /// stays its only caller, as before #1566. Shared by three callers, LTO outlined it and
    /// the generic `FlushedRoots::read` it calls, which cost `commit-put-previous` on x86
    /// (the zero-cost-by-type pattern of #1284).
    fn read_before<const COLD: bool>(
        &self,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
        seqno: Seqno,
        now: Timestamp,
    ) -> Result<Option<crate::read::CellData>> {
        let (view, mems) = self.shared.flushed_roots.read(|flushed| {
            let view = self.shared.view.load_full();
            let mems = view
                .tablets()
                .route(table, row)
                .and_then(|(tablet, _)| self.memtables.get(&(tablet, family)))
                .map(|slot| slot.readers(self.id, flushed))
                .unwrap_or_default();
            (view, mems)
        });
        let Some((tablet, _)) = view.tablets().route(table, row) else {
            return Ok(None);
        };
        let Some(meta) = view.catalog.family(family) else {
            return Ok(None);
        };
        let mut resolver = crate::read::take_scan_resolver();
        let filled = self.point_sources_into(
            &view,
            &mems,
            tablet,
            family,
            row,
            qualifier,
            resolver.cursor_mut().sources_mut(),
        );
        if filled.is_err() || resolver.cursor_mut().sources().is_empty() {
            crate::read::give_back(resolver);
            return filled.map(|()| None);
        }
        let mut opts = ResolveOptions::new(seqno, now);
        opts.ttl_micros = meta.options.ttl_micros;
        opts.versions = 1;
        opts.merge = meta.merge_op.clone();
        opts.counter = meta.options.kind.is_aggregate();
        let mut col = Vec::with_capacity(row.len() + qualifier.len() + 24);
        encode_row_prefix(&mut col, row)?;
        encode_key_after_row(&mut col, qualifier, 0, 0, Kind::Put)?;
        col.truncate(col.len() - SUFFIX_LEN);
        let blobs = crate::read::ResolverBlobs::attach(&mut opts, &view.ssts);
        resolver.cursor_mut().reset();
        resolver.reset(opts);
        let found = (|| -> Result<Option<(Timestamp, Vec<u8>)>> {
            resolver.seek_column(row, qualifier)?;
            let next = resolver.next_cell();
            let Some(cell) = next.map_err(|e| crate::read::read_error(e, meta))? else {
                return Ok(None);
            };
            if !cell.key.starts_with(&col) || cell.key.len() != col.len() + SUFFIX_LEN {
                return Ok(None);
            }
            Ok(Some((cell.ts, cell.value.to_vec())))
        })();
        crate::read::give_back(resolver);
        let found = found?;
        crate::read::ResolverBlobs::check(blobs.as_ref())?;
        let Some((ts, value)) = found else {
            return Ok(None);
        };
        let stored = match view.ssts.read_blob(&value)? {
            Some(v) => v.to_vec(),
            None => value,
        };
        Ok(Some(crate::read::CellData::from_stored(ts, stored)))
    }

    /// The fold of `c` at `seqno` from the active memtable alone, and the operands it folded:
    /// `None` unless the walk reaches a `Put` base or a delete of the column before leaving
    /// the memtable, and no family marker of the row (a row or family delete) lies between
    /// that entry and `seqno`, which the walk of the column alone would miss. The full read
    /// resolves markers.
    fn fold_fast(
        &self,
        c: &ReturnCell<'_>,
        seqno: Seqno,
        key: &mut Vec<u8>,
    ) -> Option<(Option<i64>, u64)> {
        let (tablet, _) = self.tablets.route(c.table, c.row)?;
        let slot = self.memtables.get(&(tablet, c.family))?;
        key.clear();
        encode_row_prefix(key, c.row).ok()?;
        let row_len = key.len();
        // From the column's first key: its newer timestamps come first, then this one's
        // entries newest first.
        encode_key_after_row(key, c.qualifier, Timestamp::MAX, Seqno::MAX, Kind::Put).ok()?;
        let col_len = key.len() - SUFFIX_LEN;
        let reader = slot.active.table.reader();
        let mut it = reader.iter();
        it.seek(key).ok()?;
        let mut acc = 0i64;
        let mut steps = 0u64;
        // The newest column delete at or below `seqno` among the newer timestamps: it covers
        // this timestamp too (a delete takes its commit's timestamp, and covers every version
        // at or below it), which the walk of this timestamp alone would miss.
        let mut col_delete: Option<Seqno> = None;
        let mut newer = 0u64;
        let (value, low) = loop {
            if !it.valid() {
                return None;
            }
            let k = it.key();
            if k.len() != key.len() || k[..col_len] != key[..col_len] {
                return None;
            }
            let (_, ts, s, kind) = split_suffix(k).ok()?;
            if ts > c.ts {
                // The newer timestamps' entries (buckets above a ts-0 counter, say) are stepped
                // over, not folded: past a few K of them the full read is cheaper (simp724).
                newer += 1;
                if newer > 4 * RETURN_CHECKPOINT_STEPS {
                    return None;
                }
                if kind == Kind::ColumnDelete && s <= seqno {
                    col_delete = col_delete.max(Some(s));
                }
                it.next().ok()?;
                continue;
            }
            if ts < c.ts {
                return None;
            }
            if s > seqno {
                // Applied here after this member's stamp (a later share): not in its fold.
                it.next().ok()?;
                continue;
            }
            match kind {
                // K counts the operands folded (perf287 on #1440), not the base.
                Kind::Merge => {
                    steps += 1;
                    acc = acc.wrapping_add(decode_i64(it.value())?);
                }
                Kind::Put => break (Some(acc.wrapping_add(decode_i64(it.value())?)), s),
                // A delete hides what is older: the operands above it are the value, and
                // none at all (this commit deleted the cell last) reads as absent.
                Kind::CellDelete | Kind::ColumnDelete => break ((steps > 0).then_some(acc), s),
                _ => return None,
            }
            it.next().ok()?;
        };
        if col_delete.is_some_and(|d| d >= low) {
            return None;
        }
        // A row or family delete between the fold's last entry and `seqno`: the full read.
        // A memtable that has never held a delete has no marker to look for.
        // Only the active memtable can hold one. The walk's last entry is in it (the walk
        // never leaves it), and every other source of the slot lies wholly below the active
        // memtable's seqnos (D287: a memtable freezes only once all below it is durable, and
        // a decided share not applied yet holds `CROSS_HELD`, so it lands above). No SST holds
        // anything above the walk's base. A tablet change freezes the slot first, and the
        // changed tablet gets a slot of its own.
        if !slot.active.deletes {
            return Some((value, steps));
        }
        key.truncate(row_len);
        key.extend_from_slice(&MARKER_QUALIFIER);
        let prefix = key.len();
        let mut m = reader.iter();
        m.seek(key).ok()?;
        while m.valid() && m.key().len() > prefix && m.key()[..prefix] == key[..prefix] {
            let (_, _, s, _) = split_suffix(m.key()).ok()?;
            if s <= seqno && s >= low {
                return None;
            }
            m.next().ok()?;
        }
        Some((value, steps))
    }

    fn try_counter_checkpoint(&mut self, c: &crate::read::CounterCheckpoint) -> bool {
        if self.replaying || self.poisoned || self.close_stage != CloseStage::Open {
            return false;
        }
        // Still this shard's row in the same tablet, not being drained for a tablet change,
        // and still the same counter family.
        if self.tablets.route(c.table, &c.row) != Some((c.tablet, self.id))
            || self.moving.contains(&c.tablet)
        {
            return false;
        }
        let counter = self
            .shared
            .view
            .load()
            .catalog
            .family(c.family)
            .is_some_and(|m| m.table == c.table && m.options.kind.is_aggregate());
        if !counter {
            return false;
        }
        // Room to spare beyond what admitted writes reserved: a checkpoint never makes one
        // wait, and never pushes the memtable over its freeze threshold.
        let spare = self.arena.free_bytes().saturating_sub(self.reserved);
        if spare < 2 * self.chunk_size {
            return false;
        }
        let threshold = self.shared.memtable_freeze_bytes as usize;
        let Some(slot) = self.memtables.get_mut(&(c.tablet, c.family)) else {
            return false;
        };
        if slot.seal != Seal::Open || slot.active.table.allocated_bytes() >= threshold {
            return false;
        }
        let mut key = Vec::with_capacity(c.row.len() + c.qualifier.len() + 24);
        if encode_row_prefix(&mut key, &c.row).is_err()
            || encode_key_after_row(&mut key, &c.qualifier, c.ts, c.seqno, Kind::Put).is_err()
        {
            return false;
        }
        // The entry the fold read at `seqno` must be in the active memtable, and no `Put`
        // there yet: the first entry at or after the `Put`'s key is the column's at
        // `(ts, seqno)` of another kind.
        {
            let mut it = slot.active.table.reader().iter();
            if it.seek(&key).is_err() || !it.valid() {
                return false;
            }
            let found = it.key();
            let prefix = key.len() - 1;
            if found.len() != key.len()
                || found[..prefix] != key[..prefix]
                || found[prefix] == key[prefix]
            {
                return false;
            }
        }
        slot.active
            .table
            .insert(&mut self.arena, &key, &c.stored)
            .is_ok()
    }

    /// D290: the row cache follows the commit `apply` just applied at `seqno`, before the
    /// commit can be visible (its count-down and view publish come after `apply` returns).
    ///
    /// - Rows written after a commit with a higher seqno lose their cached families, applied
    ///   or not: a write-through by that commit lacks this write.
    /// - Only if the apply succeeded (a failed one poisons the shard, and the cache must never
    ///   be ahead of the memtables): each family of a row this commit wrote first, with only
    ///   plain puts, moves its cached entry forward (`RowCaches::write_through`). Other
    ///   families of the row stay at the old epoch and miss (D290 accepts the miss).
    ///
    /// Relies on one applier per row: a row's writes all apply on the shard that owns its
    /// tablet, one at a time, and a tablet changes owner only once no share touching it is in
    /// flight (`shares_touch_moving`, `progress_op`). `apply` skips rows it doesn't own.
    fn follow_commit(&mut self, bytes: &[u8], seqno: Seqno, dups: bool, applied: bool) {
        /// More rows than this in one commit: no write-through (a bulk write's rows miss).
        const WRITE_THROUGH_ROWS: usize = 16;
        /// More mutations than this in one commit: no write-through either. The family and
        /// cell scans below go over the commit's mutations once per mutation of a row, so
        /// this bounds the shard thread's work at 64 x 64 comparisons (simp724's review).
        const WRITE_THROUGH_KEYS: usize = 64;
        let rows = std::mem::take(&mut self.cache_rows);
        let stale = std::mem::take(&mut self.cache_stale);
        if let Some(rc) = &self.shared.row_cache {
            let view = self.shared.view.load();
            for &(table, row) in &stale {
                if let Some(info) = view.catalog.table(TableId(table)) {
                    rc.invalidate(span(bytes, row), info.families.iter().map(|f| f.id));
                }
            }
            if applied
                && rows.len() <= WRITE_THROUGH_ROWS
                && self.dedup.keys.len() <= WRITE_THROUGH_KEYS
            {
                let keys = &self.dedup.keys;
                let wins = |i: usize| !dups || self.dedup.wins(i);
                for &(table, row_span, p) in &rows {
                    let row = span(bytes, row_span);
                    debug_assert!(
                        self.tablets
                            .route(TableId(table), row)
                            .is_some_and(|(_, owner)| owner == self.id),
                        "shard {} wrote through a row it does not own (D290 needs one applier \
                         per row)",
                        self.id.0
                    );
                    let of_row = |k: &MutKey| k.table == table && span(bytes, k.row) == row;
                    for (i, k) in keys.iter().enumerate() {
                        // Each family of the row once, at its first winning write.
                        if !wins(i)
                            || !of_row(k)
                            || keys[..i]
                                .iter()
                                .enumerate()
                                .any(|(j, e)| wins(j) && of_row(e) && e.family == k.family)
                        {
                            continue;
                        }
                        let family = k.family;
                        let cells = || {
                            keys.iter()
                                .enumerate()
                                .filter(move |&(j, e)| wins(j) && of_row(e) && e.family == family)
                                .map(|(_, e)| e)
                        };
                        // Plain puts only: a delete, a counter or a separated value can't be
                        // overlaid on the cached cells.
                        if !cells().all(|e| {
                            e.kind == Kind::Put
                                && span(bytes, e.value).first()
                                    != Some(&(pigeonhole_format::value::ValueTag::Blob as u8))
                        }) {
                            continue;
                        }
                        let Some(meta) = view.catalog.family(FamilyId(family)) else {
                            continue;
                        };
                        rc.write_through(
                            TableId(table),
                            FamilyId(family),
                            row,
                            p,
                            seqno,
                            meta.options.ttl_micros,
                            cells().map(|e| (span(bytes, e.qualifier), e.ts, span(bytes, e.value))),
                        );
                    }
                }
            }
        }
        // The buffers go back for the next apply.
        self.cache_rows = rows;
        self.cache_rows.clear();
        self.cache_stale = stale;
        self.cache_stale.clear();
    }

    // ---- stalls ----

    /// Whether the group must wait for the WAL stream (#19): its segment is nearly full while
    /// the segment's header still waits for the previous one's rollover sync, so appending
    /// on would wait for that sync on this thread. The stream kicks the shard once it can
    /// take more.
    fn wal_held_back(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) -> bool {
        let Some(wal) = self.wal.as_ref() else {
            return false;
        };
        if !wal.blocked() {
            return false;
        }
        // Not once per hold: the wake registered for a header's sync can run while no spare
        // is ready yet, and the kick it sends finds the stream still blocked. Nothing would
        // kick the shard again (#1403), so register a new wake whenever none is pending.
        if !self.wal_wake_armed.swap(true, Ordering::AcqRel) {
            let submitter = ctx.submitter(self.id).clone();
            let armed = Arc::clone(&self.wal_wake_armed);
            wal.notify_unblocked(Box::new(move || {
                // Cleared before the kick, so the turn it starts can register again.
                armed.store(false, Ordering::Release);
                let _ = submitter.submit(ShardMsg::Kick);
            }));
            // Held back for want of a spare: prepare one now.
            self.maybe_prepare_spares(ctx);
        }
        true
    }

    /// Whether the group must wait for the token bucket (L0 too deep). Spawns the timer
    /// that re-kicks the shard once a token is due.
    fn stalled(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) -> bool {
        let now = ctx.now_nanos();
        let frozen = self.stall.timer.as_ref().is_some_and(|t| t.frozen(now));
        // A stall lets compaction catch up; when none can run (the last one failed, the
        // pager or this shard is poisoned) holding writers would hold them for ever.
        let mut hopeless = self.due_backing_off
            || self.poisoned
            || self.shared.pager_poisoned.load(Ordering::Acquire);
        if !hopeless && self.stall.score >= 1.0 && self.compaction.is_none() {
            self.maintain(ctx);
            // On a frozen clock the bucket never refills: only a compaction's completion
            // can end the stall, so with none running writers are admitted (issue #70). A
            // moving clock keeps pacing them (D119).
            hopeless = self.due_backing_off || (frozen && self.compaction.is_none());
        }
        if self.stall.score < 1.0 || hopeless {
            self.stall.cancel_timer();
            self.stall.tokens = STALL_CAPACITY;
            self.stall.last_refill = now;
            if self.stall.since != 0 {
                self.shared.metrics[usize::from(self.id.0)]
                    .pacing_stall_nanos
                    .fetch_add(now.saturating_sub(self.stall.since), Ordering::Relaxed);
                self.stall.since = 0;
            }
            return false;
        }
        let rate = STALL_RATE / self.stall.score;
        if self.stall.refill_and_take(now, rate) {
            self.stall.cancel_timer();
            if self.stall.since != 0 {
                self.shared.metrics[usize::from(self.id.0)]
                    .pacing_stall_nanos
                    .fetch_add(now.saturating_sub(self.stall.since), Ordering::Relaxed);
                self.stall.since = 0;
            }
            return false;
        }
        if self.stall.since == 0 {
            self.stall.since = now;
            self.shared.metrics[usize::from(self.id.0)]
                .pacing_stalls
                .fetch_add(1, Ordering::Relaxed);
        }
        // A timer that gave up on a clock that has not moved since is not armed again: the
        // running compaction's completion kicks the shard.
        if self.stall.timer.as_ref().is_none_or(|t| !t.holds(now)) {
            let state = TimerState::new();
            self.stall.timer = Some(Arc::clone(&state));
            let due = self.stall.arm(now, rate);
            ctx.spawn(Box::new(ClockTimer::new(
                &self.shared.clock_vfs,
                due,
                state,
                ctx.submitter(self.id).clone(),
                ShardMsg::Kick,
            )));
        }
        true
    }

    // ---- the group commit ----

    /// Fails every member of a group that could not be logged. `written`: the failure came
    /// at or after the group's `write()`, which may have put some or all of its records in
    /// the file, so the next open may replay them: `OutcomeUnknown` (ICR 0038, ICR 0040).
    /// Otherwise it is decided per member: one appended (it has a ticket) may be in the file
    /// all the same (a `Sync` member's write and sync, a rollover's write of the buffer, an
    /// earlier COMMIT record), so `OutcomeUnknown`; only one never appended is
    /// `ShardFailed`, not committed (#921, perf287's review of #925).
    fn fail_all(
        &mut self,
        members: Vec<Member>,
        written: bool,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        for mut m in members {
            if m.failed.is_none() {
                m.failed = Some(if written || m.ticket.is_some() {
                    Error::OutcomeUnknown
                } else {
                    Error::ShardFailed
                });
            }
            self.settle(m, Ok(()), ctx);
        }
        self.publish_watermark();
    }

    /// A group found no arena room for some members (now in `pending`): starts or continues
    /// the write stall, refuses the members whose own wait reached the timeout (D124,
    /// D240), and frees room. Out of line: only stalled groups get here, and keeping it out
    /// of `run_group` keeps the per-member admission loop's code tight.
    #[cold]
    #[inline(never)]
    fn wait_for_room(&mut self, admitted: &[Member], ctx: &mut ShardContext<'_, ShardMsg>) {
        self.wait_room = true;
        // A flush an application's background worker holds without running it comes back
        // to run here (D284; never waits for one that runs). The runtime looks again by
        // itself while one is not yet idle long enough.
        ctx.reclaim_room();
        let now = ctx.now_nanos();
        let timeout = self.shared.write_stall_timeout_nanos;
        // Each member's own wait starts the first time it waits (D240); the members cut
        // after it wait behind it from now on too.
        for m in &mut self.pending {
            if m.room_since == 0 {
                m.room_since = room_stamp(now);
            }
        }
        // The oldest waiter's deadline: the pending queue keeps submission order, so the
        // oldest waiter is also the first to be admitted once room frees.
        let oldest = self.oldest_room_wait(now);
        // The clock has stopped if either of the wait's timers gave up on this reading.
        let frozen = self.room_wait.as_ref().is_some_and(|w| w.stopped(now));
        let me = self.id;
        let mut refuse = false;
        match &mut self.room_wait {
            None => {
                // The stall begins: count it, and arm the timeout.
                let metrics = &self.shared.metrics[usize::from(self.id.0)];
                metrics.room_stalls.fetch_add(1, Ordering::Relaxed);
                let deadline = oldest.saturating_add(timeout);
                self.room_wait = Some(StallWait::start(now, deadline, &self.shared.vfs, ctx, me));
            }
            Some(w) if frozen && w.failed_flushes >= ROOM_FLUSH_ATTEMPTS => {
                // On a frozen clock, which never reaches the timeout, the flushes keep
                // failing (issue #70): every waiting member is refused.
                refuse = true;
            }
            Some(w) => w.rearm_if_fired(frozen, now, oldest, timeout, &self.shared.vfs, ctx, me),
        }
        // A flush frees room (one that failed is tried again), and so do empty slots.
        if self.retire_idle_slots().is_err() {
            self.poison(crate::health::FailureCause::Internal);
        }
        // A freeze frees room only when no flush will: while a frozen memtable is queued or
        // flushing, its flush frees room and the wait looks again then. With none, the
        // largest memtables freeze, about half the arena, not every one: on a shard with many
        // slots, each wait froze them all (many small flushes and L0 SSTs, D124).
        if self.flush_idle() {
            self.pick_room_freezes();
        }
        let _ = self.freeze(false);
        // That freeze may have queued guarded flushes after this group's members were
        // admitted but before they are applied (below, into the fresh active memtables):
        // their deletes void those guards now. Nothing claims a fresh guard before the
        // flush task runs, after this call.
        for m in admitted {
            if !matches!(m.kind, MemberKind::CommitRecord { .. }) {
                let admitted_again = self.admit_against_guards(m);
                debug_assert!(admitted_again, "a fresh guard is never installing");
            }
        }
        self.spawn_flush(ctx);
        // On a frozen clock with nothing in flight, nothing the shard will hear of can free
        // room (in-process snapshots hold what is left) and the timeout never comes: refuse
        // now (issue #70). A moving clock waits for the timeout (D124), since a reader may
        // release room meanwhile.
        let mut idle = frozen && self.nothing_in_flight();
        if idle && self.reserved > 0 {
            // This group's admitted members still hold their room reservations, which can
            // starve the freeze for a fresh memtable's chunk until they apply (below): look
            // again once they have, rather than refuse a wait their apply may end (D245: a
            // PREPARE short of room no longer waits in `prepared` to keep this from idling).
            idle = false;
            let _ = ctx.submitter(self.id).submit(ShardMsg::Kick);
        }
        trace!(
            "shard {} room wait: frozen={frozen} idle={idle} refuse={refuse}",
            self.id.0
        );
        if !refuse && !idle && !frozen {
            // Room freed by a snapshot dropped on another thread or a reader process's
            // unpin is announced to nobody: look again soon (issue #141).
            if let Some(w) = &mut self.room_wait {
                w.arm_recheck(&self.shared.vfs, ctx, self.id);
            }
        }
        if refuse || idle {
            // Refuse the waiting members; this group's admitted ones still apply. The
            // coordinators of PREPAREs refused for room give up too: nothing will free it
            // (D301).
            self.end_room_wait(now);
            self.wait_room = false;
            self.refuse_room_waiters(now, None, ctx);
            if !self.room_refused.is_empty() {
                self.notify_room_gone(ctx);
            }
        } else if now.saturating_sub(oldest) >= timeout {
            // The members that waited the whole timeout themselves are refused (D124,
            // D240); the rest keep their place, and the wait goes on for them.
            self.refuse_room_waiters(now, Some(timeout), ctx);
            if !self
                .pending
                .iter()
                .any(|m| !matches!(m.kind, MemberKind::CommitRecord { .. }))
            {
                self.end_room_wait(now);
                self.wait_room = false;
            } else {
                // The next deadline: the timer that fired for this one is done.
                let next = self.oldest_room_wait(now);
                if let Some(w) = &mut self.room_wait {
                    w.arm_timeout(next.saturating_add(timeout), &self.shared.vfs, ctx, me);
                }
            }
        }
    }

    /// When the oldest member waiting for room began to wait (`now` if none waits).
    fn oldest_room_wait(&self, now: u64) -> u64 {
        self.pending
            .iter()
            .filter(|m| m.room_since > 0)
            .map(|m| room_since(m.room_since, now))
            .min()
            .unwrap_or(now)
    }

    /// Refuses (`Busy`) the members waiting for room, all of them or, with `timeout`, those
    /// whose own wait reached it. A `CommitRecord` is never refused: it keeps its place, as
    /// the members not refused do, in order.
    fn refuse_room_waiters(
        &mut self,
        now: u64,
        timeout: Option<u64>,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        for mut m in std::mem::take(&mut self.pending) {
            let refused = !matches!(m.kind, MemberKind::CommitRecord { .. })
                && timeout.is_none_or(|t| {
                    m.room_since > 0 && now.saturating_sub(room_since(m.room_since, now)) >= t
                });
            if refused {
                m.failed = Some(Error::Busy);
                self.settle(m, Ok(()), ctx);
            } else {
                self.pending.push(m);
            }
        }
    }

    /// Parks single `m` behind the undecided shares on its rows (D263, D267), starting its
    /// wait if `start`, unless its wait has ended: then it is settled now. True if parked.
    #[cold]
    #[inline(never)]
    fn wait_for_shares(
        &mut self,
        mut m: Member,
        start: bool,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) -> bool {
        if self.end_share_wait(&mut m) {
            self.settle(m, Ok(()), ctx);
            return false;
        }
        if start {
            trace!(
                "shard {} single waits for an undecided share (pending {})",
                self.id.0,
                self.prepared.len()
            );
            self.start_share_wait(&mut m);
        }
        self.hold_rows(&m);
        self.pending.push(m);
        true
    }

    /// Runs the group commit over everything drained since the last one.
    fn run_group(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        #[cfg(feature = "test-hooks")]
        if !self.held_decisions.is_empty()
            && !self
                .shared
                .hooks
                .faults
                .on(crate::engine::hooks::Fault::HoldDecisionRecords)
        {
            let held = std::mem::take(&mut self.held_decisions);
            self.pending.extend(held);
        }
        if self.pending.is_empty() {
            let now = ctx.now_nanos();
            // A room wait whose only waiters were PREPAREs it refused (D245) has no member
            // to bring it back here, but its coordinators wait on it: on a frozen clock,
            // where its timers gave up, it looks again, so it reaches #70's frozen-and-idle
            // refusal and tells them (D301).
            if self.wait_room
                && !self.room_refused.is_empty()
                && self.room_wait.as_ref().is_some_and(|w| w.stopped(now))
            {
                self.wait_for_room(&[], ctx);
            }
            // Nothing waits for room any more (the waiting commits were parked or
            // forwarded by a tablet change): the stall is over and its timer goes, and so
            // does L0 pacing's (D255 counts both as busy; left open they read as a stall
            // with no writer).
            if self.tablets_on() && self.room_wait.is_some() && !self.wait_room {
                self.end_room_wait(now);
            }
            self.end_pacing(now);
            return;
        }
        trace!(
            "shard {} run_group pending={} stall={}",
            self.id.0,
            self.pending.len(),
            self.stall.score
        );
        // The group commit's WAL calls never block on a sync (#19, D200); debug builds check.
        let _strict = pigeonhole_wal::StrictForeground::enter();
        if self.wal_held_back(ctx) || self.stalled(ctx) {
            return;
        }
        self.refresh_tablets();
        self.end_backoff_on_event(ctx);
        let spare = self.member_buf();
        let mut members = std::mem::replace(&mut self.pending, spare);

        // Admission, in order. A conditional member whose predicate cell or read rows an
        // earlier member of this group already wrote runs in the next group instead, so
        // conditions see the applied state; later singles on its rows wait with it, so
        // submission order holds per row. Singles on other rows go on: commits in flight
        // together have no order (D143).
        let mut admitted = self.member_buf();
        admitted.reserve(members.len());
        // The per-slot chunks the group's singles reserve between them (#749). A group of one
        // has nothing to share: its single reserves alone, as a first single always does, and
        // skips the bookkeeping (about 74 instructions a commit on x86).
        let mut group_room: Option<GroupRoom> = None;
        let shares_room = members.len() > 1;
        self.touched.clear();
        self.group_k = 1;
        self.group_rank = 0;
        self.held_rows.clear();
        // Once a member waits for room or a guarded flush's install, every later single
        // waits with it (the room wait's queue keeps submission order); two-phase-commit
        // records never wait, since the share the member waits for may need them to be
        // decided.
        let mut cut = false;
        let mut need_room = false;
        // A member waits for a guarded flush's install: the shard wakes on its outcome.
        let mut guard_wait = false;
        // Members held back behind an undecided share (or behind one so held): a decision
        // kicks the shard, so they need no kick of their own (D263).
        let mut share_waits = 0usize;
        for mut m in members.drain(..) {
            // A share is decided only once every participant answered its PREPARE, and a
            // participant answers only once its group ran the member (logged or refused), so
            // a PREPARE member's share is still here. An early decision came only from a
            // wound, which went with D271 (#724 area 7).
            debug_assert!(
                !matches!(m.kind, MemberKind::Prepare { .. })
                    || self.prepared.contains_key(&m.seqno),
                "a PREPARE member {} whose share is gone",
                m.seqno
            );
            if cut && matches!(m.kind, MemberKind::Single) {
                self.pending.push(m);
                continue;
            }
            // A single on a row a held-back member writes or reads waits with it.
            if !self.held_rows.is_empty()
                && matches!(m.kind, MemberKind::Single)
                && self.hold_if_overlapping(&m)
            {
                self.pending.push(m);
                share_waits += 1;
                continue;
            }
            if self.closing && matches!(m.kind, MemberKind::Single) {
                m.failed = Some(Error::Closed);
                self.settle(m, Ok(()), ctx);
                continue;
            }
            #[cfg(feature = "test-hooks")]
            if matches!(m.kind, MemberKind::CommitRecord { .. })
                && self
                    .shared
                    .hooks
                    .faults
                    .on(crate::engine::hooks::Fault::HoldDecisionRecords)
            {
                self.held_decisions.push(m);
                continue;
            }
            if self.poisoned {
                m.failed = Some(Error::ShardFailed);
                self.settle(m, Ok(()), ctx);
                continue;
            }
            // Rows in a tablet being split, merged or moved wait for the change (a PREPARE is
            // refused and retried); rows another shard owns now go there.
            let share_wait = m.share_wait;
            let Some(mut m) = self.route_member(m, ctx) else {
                if share_wait != 0 {
                    // Parked for a tablet change or forwarded: it no longer orders the
                    // shares chained behind it here (D267); back, it starts again.
                    self.end_single_wait(share_wait, ctx);
                }
                continue;
            };
            // D263: a share's seqno is reserved at its decision, so a write to
            // its rows (or to rows its commit read) admitted now would land below it while
            // ordered after it. A single waits for the decision; a PREPARE is refused and
            // retried once the overlap clears (D249's refusal, for every PREPARE now).
            // A waiting single whose shares ahead are decided: the shares undecided on its
            // rows now came after it and wait for it (D267).
            let mut waited = false;
            if m.share_wait != 0 {
                if !self.waiting_singles.contains_key(&m.share_wait) {
                    m.share_wait = 0;
                } else if self.single_ahead_undecided(&m) {
                    share_waits += usize::from(self.wait_for_shares(m, false, ctx));
                    continue;
                } else {
                    waited = true;
                }
            }
            if !waited
                && !matches!(m.kind, MemberKind::CommitRecord { .. })
                && self.overlaps_undecided(&m)
            {
                // D329: over an external share in doubt, whose decision may take as long as
                // its caller does, nothing waits or retries: a transaction's PREPARE (one
                // that validates reads) fails `Conflict`, and any other write `Busy` (a plain
                // cross-shard commit read nothing to conflict on), at once, both retry-safe.
                if self.overlaps_external(&m) {
                    m.failed = Some(
                        if matches!(m.kind, MemberKind::Single) || m.validate.is_none() {
                            Error::Busy
                        } else {
                            Error::Conflict
                        },
                    );
                    self.settle(m, Ok(()), ctx);
                    continue;
                }
                if matches!(m.kind, MemberKind::Single) {
                    share_waits += usize::from(self.wait_for_shares(m, true, ctx));
                    continue;
                }
                // D271: what overlaps now is an optimistic conflict, refused as D263 did
                // (D249's wake); a blind write over a write no longer overlaps.
                self.refuse_for_overlap(m, ctx);
                continue;
            }
            // D267: a PREPARE reading a row a waiting single writes would read below the
            // single while landing above it, and a blind one writing a row an older refused
            // reading commit fences would keep that row from draining: refused, as over an
            // undecided share. D271 (perf287's M1): a PREPARE writing a row a waiting single
            // reads is refused too. The single, once its shares are decided, is admitted
            // without checking newer undecided shares (`waited`), so it would read the row
            // without that write while the write's decision may take the lower seqno; D267
            // held such a PREPARE's `Prepared` behind the single instead.
            if matches!(m.kind, MemberKind::Prepare { .. }) {
                let wait = match (self.overlaps_waiting_single(&m), self.fenced(&m)) {
                    (Some(id), _) => Some(OverlapWait::Single(id)),
                    (None, Some(reader)) => Some(OverlapWait::Fence(reader)),
                    (None, None) => None,
                };
                if let Some(wait) = wait {
                    self.refuse_waiting(m, wait, ctx);
                    continue;
                }
            }
            // A conditional member reads the applied state: its predicate cell and its read
            // rows must not be written by an earlier member of this group (it then waits
            // for the next group, with the later singles on its rows, so per-row submission
            // order holds), and none of its rows by a prepared, undecided share (a single
            // member waits for the decision; a PREPARE aborts instead, since waiting on
            // another commit's decision could deadlock two coordinators). An earlier write
            // to another cell of its predicate row cannot change the predicate.
            // Overlapping an undecided share (its predicate row, or a row it reads) it was
            // held or refused above by `overlaps_undecided` (D271), unless it had waited.
            if m.conditional() && self.conflicts_with_group(&m, &admitted) {
                // Overlapping an earlier member of this group, a conditional member waits for
                // the next group: that is this shard's own write, waiting on no other
                // coordinator (D249).
                self.hold_rows(&m);
                self.pending.push(m);
                continue;
            }
            if let Some((table, row, predicate)) = m.predicate.as_deref() {
                let evaluated = match &m.reply {
                    Reply::CheckReturning(r) => {
                        self.check_returning(*table, row, predicate, &r.out)
                    }
                    _ => self.evaluate(*table, row, predicate),
                };
                match evaluated {
                    Ok(true) => {}
                    Ok(false) => {
                        if m.share_wait != 0 {
                            // Writes nothing: the shares chained behind it go on (D267).
                            self.end_single_wait(m.share_wait, ctx);
                        }
                        match m.reply {
                            Reply::Check(n) => n.notify(Ok((false, None))),
                            Reply::CheckReturning(r) => r.notifier.notify(Ok((false, None))),
                            _ => {}
                        }
                        continue;
                    }
                    Err(e) => {
                        m.failed = Some(e);
                        self.settle(m, Ok(()), ctx);
                        continue;
                    }
                }
            }
            if let Some((snapshot, reads)) = m.validate.as_ref().map(|v| (&v.seqno, &v.reads)) {
                let mut conflict = false;
                for r in reads {
                    match self.conflicts(*snapshot, r) {
                        Ok(true) => {
                            conflict = true;
                            break;
                        }
                        Ok(false) => {}
                        Err(e) => {
                            m.failed = Some(e);
                            break;
                        }
                    }
                }
                if conflict {
                    m.failed = Some(Error::Conflict);
                }
                if m.failed.is_some() {
                    self.settle(m, Ok(()), ctx);
                    continue;
                }
            }
            // A delete in a family whose memtable is being flushed under the guard (#287),
            // or a write below a running bottommost compaction's bound (#316), voids that
            // purge, or waits while its commit installs it.
            if (!self.guarded.is_empty() || self.compaction_guard.is_some())
                && !matches!(m.kind, MemberKind::CommitRecord { .. })
                && !self.admit_against_guards(&m)
            {
                // It waits for the install's outcome (`on_flushed`), a PREPARE too: the
                // install never waits on any commit's decision, so this cannot deadlock two
                // coordinators the way waiting on another share could (and a refusal would
                // park the coordinator until the tablet map changes).
                if matches!(m.kind, MemberKind::Single) {
                    cut = true;
                }
                guard_wait = true;
                self.pending.push(m);
                continue;
            }
            #[cfg(feature = "test-hooks")]
            if matches!(m.kind, MemberKind::Single)
                && ((!admitted.is_empty()
                    && self
                        .shared
                        .hooks
                        .faults
                        .take(crate::engine::hooks::Fault::NextRoomWait))
                    || (admitted.len() >= 2
                        && self
                            .shared
                            .hooks
                            .faults
                            .take(crate::engine::hooks::Fault::ThirdRoomWait)))
            {
                cut = true;
                need_room = true;
                self.pending.push(m);
                continue;
            }
            if !matches!(m.kind, MemberKind::CommitRecord { .. }) {
                let group = (shares_room && matches!(m.kind, MemberKind::Single))
                    .then(|| group_room.get_or_insert_with(GroupRoom::default));
                match self.reserve_room(m.bytes.batch().ok(), group) {
                    Ok(bytes) => {
                        m.reserved = bytes;
                        m.decoded = self.dedup.held;
                    }
                    Err(Room::Never) => {
                        // Not a stall: no flush could ever make room. The caller must split
                        // the batch or raise `memtable_budget` (issue #141).
                        m.failed = Some(Error::BatchTooLarge);
                        self.settle(m, Ok(()), ctx);
                        continue;
                    }
                    Err(Room::Wait) => {
                        if self.shared.pager_poisoned.load(Ordering::Acquire) {
                            // No flush can ever free anything: refuse now.
                            m.failed = Some(Error::ShardFailed);
                            self.settle(m, Ok(()), ctx);
                            continue;
                        }
                        // Wait for a flush to free room (a write stall): this member and
                        // everything after it run in a later group. A PREPARE is refused
                        // instead (D245, ICR 0042): its seqno, held by its coordinator,
                        // keeps the durable watermark below the memtables a freeze needs
                        // durable (D227), so waiting could deadlock (#655).
                        need_room = true;
                        if let MemberKind::Prepare { coordinator, .. } = m.kind {
                            self.refuse_for_room(m, coordinator, ctx);
                            continue;
                        }
                        cut = true;
                        self.pending.push(m);
                        continue;
                    }
                }
            }
            self.touch_rows(&mut m);
            if let MemberKind::Prepare { .. } = m.kind {
                // D263: no timestamp yet (it is picked at the decision), so
                // nothing to raise here (D244's (i)).
                // Only a single-row `check_and_mutate` carries a predicate, and one row routes
                // to one shard: never a PREPARE.
                debug_assert!(m.predicate.is_none(), "a PREPARE with a predicate");
                let reads: Vec<u64> = m
                    .validate
                    .as_ref()
                    .map(|v| v.reads.iter().map(|r| hash_row(r.table, &r.row)).collect())
                    .unwrap_or_default();
                let read_tablets = m.validate.as_ref().map_or_else(Vec::new, |v| {
                    self.read_tablets(v.reads.iter().map(|r| (r.table, r.row.as_slice())))
                });
                // The share lands at its decision's timestamp, above every stamp handed out
                // before it (D271), so above this shard's last: a lower bound for
                // compaction's and flush's GC.
                let floor = self.last_stamp + 1;
                if let Some(share) = self.prepared.get_mut(&m.seqno)
                    && !share.tracked
                {
                    share.tracked = true;
                    #[cfg(feature = "test-hooks")]
                    self.shared.metrics[usize::from(self.id.0)]
                        .hooks
                        .shares_tracked
                        .fetch_add(1, Ordering::Relaxed);
                    share.commit_ts = floor;
                    share.reads = reads;
                    share.read_tablets = read_tablets;
                    let bytes = Arc::clone(&share.bytes);
                    let reads = share.reads.clone();
                    self.track_share_rows(bytes.batch(), true);
                    self.track_share_reads(&reads, true);
                }
                // An external share's record body (D329, FORMAT §10.3): the xid, every
                // participant's stream, the reads this shard validates, then the batch. Built
                // here, with the tablet map this group validated by.
                if let MemberKind::Prepare { external, .. } = &m.kind
                    && external.is_none()
                    && let Some(share) = self.prepared.get(&m.seqno)
                    && let Some(ext) = &share.external
                {
                    match self.external_share(
                        &ext.xid,
                        &share.participants,
                        m.validate.as_deref(),
                        share.bytes.batch(),
                    ) {
                        Ok(body) => {
                            if let MemberKind::Prepare { external, .. } = &mut m.kind {
                                *external = Some(Box::new(body));
                            }
                        }
                        Err(e) => {
                            trace!(
                                "shard {} external prepare {} refused: {e}",
                                self.id.0, m.seqno
                            );
                            m.failed = Some(e);
                            self.settle(m, Ok(()), ctx);
                            continue;
                        }
                    }
                }
            }
            admitted.push(m);
        }
        self.return_member_buf(members);
        if share_waits > 0 || self.share_wait_since.is_some() {
            self.count_share_waits(share_waits, ctx.now_nanos());
        }
        if need_room {
            self.wait_for_room(&admitted, ctx);
        } else {
            if self.room_wait.is_some() && !self.wait_room {
                self.end_room_wait(ctx.now_nanos());
            }
            // A member waiting for a guarded flush's install is woken by its outcome
            // (`on_flushed`, then `end_batch`), not by kicking the shard round the loop for
            // the whole commit.
            if self.pending.len() > share_waits && !guard_wait {
                let _ = ctx.submitter(self.id).submit(ShardMsg::Kick);
            }
        }
        if admitted.is_empty() {
            self.return_member_buf(admitted);
            self.publish_watermark();
            return;
        }

        // Seqnos (one reservation per group) and timestamps.
        let singles = admitted
            .iter()
            .filter(|m| matches!(m.kind, MemberKind::Single))
            .count() as u64;
        // D271: one reservation per group gives its seqnos and its default timestamps, so a
        // later seqno never carries an earlier default timestamp on any shard. A single's
        // timestamp is the group's first plus its rank among the group's singles on its rows
        // (`touch_rows`): two on one cell never share a timestamp.
        let reserved = (singles > 0).then(|| self.reserve_stamps(singles, u64::from(self.group_k)));
        let first = reserved.map(|(s, _)| s);
        let (mut next, t0) = reserved.unwrap_or((0, 0));
        for m in &mut admitted {
            match m.kind {
                MemberKind::Single => {
                    m.seqno = next;
                    next += 1;
                    // `touch_rows` left the rank in `rank` (#900: not in `commit_ts`).
                    m.commit_ts = t0 + u64::from(m.rank);
                }
                MemberKind::Prepare { .. } | MemberKind::CommitRecord { .. } => {
                    self.note_stamped(m.commit_ts);
                }
            }
        }

        // The log: append every record, one write, one submitted sync.
        let mut group = Group {
            id: self.next_group,
            first,
            members: admitted,
            unwritten: false,
        };
        self.next_group += 1;
        let mut need_group_sync = false;
        // A `None` member's record only enters the buffer (decision #50): no write() or sync
        // of its own; the next stronger member's carries it.
        let mut appended = false;
        let mut unsynced = false;
        let mut last_sync: Option<pigeonhole_io::Completion<Lsn>> = None;
        // The group's sync is a group sync (D207), or the group batches behind one.
        let (mut group_sync, mut batched) = (false, false);
        // The end of the last Buffered record: `write` may not cover it while a segment
        // header is held back (#19).
        let mut buffered_end: Option<Lsn> = None;
        // The end of the group's last written record (any level but `None`), for D227.
        let mut group_end: Option<Lsn> = None;
        #[cfg(feature = "test-hooks")]
        let mut appends = 0usize;
        for m in &mut group.members {
            if m.failed.is_some() {
                continue;
            }
            let Some(wal) = self.wal.as_mut() else {
                m.failed = Some(Error::Unsupported("no WAL stream"));
                continue;
            };
            let record = match m.record() {
                Ok(r) => r,
                Err(e) => {
                    m.failed = Some(e);
                    continue;
                }
            };
            #[cfg(feature = "test-hooks")]
            let inject = {
                appends += 1;
                appends == 2
                    && self
                        .shared
                        .hooks
                        .faults
                        .take(crate::engine::hooks::Fault::SecondAppend)
            };
            #[cfg(not(feature = "test-hooks"))]
            let inject = false;
            let result = if inject {
                Err(pigeonhole_wal::Error::Io(pigeonhole_io::Error::new(
                    ErrorKind::Other,
                    "injected append failure (Fault::SecondAppend)",
                )))
            } else {
                wal.append(&record, m.durability)
            };
            // The commit point of a value separated at commit time: a record the stream
            // accepted (even one whose write then fails: it may have landed) may be applied
            // or replayed, so its blob files must stay (#230).
            if self.shared.large_open.load(Ordering::Acquire) > 0
                && accepted(&result)
                && let WalRecord::Batch { batch, .. } | WalRecord::Prepare { batch, .. } = &record
            {
                crate::large::note_logged(&self.shared, *batch);
            }
            // Test hook: the append order. A failed write may still have landed (a crash
            // or an I/O error mid-write), so every attempt the stream accepted counts.
            #[cfg(feature = "test-hooks")]
            if self.shared.hooks.record.load(Ordering::Acquire) && accepted(&result) {
                use crate::engine::hooks::{AppendedKind, AppendedRecord};
                self.shared
                    .hooks
                    .appended
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(AppendedRecord {
                        stream: self.id.0,
                        seqno: m.seqno,
                        kind: match &m.kind {
                            MemberKind::Single => AppendedKind::Batch,
                            MemberKind::Prepare { .. } => AppendedKind::Prepare,
                            MemberKind::CommitRecord {
                                range_drop: true, ..
                            } => AppendedKind::RangeDrop,
                            MemberKind::CommitRecord {
                                external_abort: true,
                                ..
                            } => AppendedKind::Abort,
                            MemberKind::CommitRecord { .. } => AppendedKind::Commit,
                        },
                        durability: m.durability,
                        commit_ts: m.commit_ts,
                        apply_seqno: match &m.kind {
                            MemberKind::CommitRecord { apply_seqno, .. } => *apply_seqno,
                            _ => 0,
                        },
                    });
            }
            match result {
                Ok(t) => {
                    m.ticket = Some(t);
                    self.stream_end = self.stream_end.max(t.end);
                    if m.durability == Durability::Buffered {
                        buffered_end = Some(t.end);
                    }
                    // Every ticketed PREPARE or COMMIT counts, even one whose group fails
                    // below (`fail_all`): a COMMIT with a ticket still decides commit, so
                    // peers' barriers must wait for it to be durable.
                    if !matches!(m.kind, MemberKind::Single) {
                        self.cross_end = self.cross_end.max(t.end);
                    }
                    if m.durability != Durability::None {
                        appended = true;
                        unsynced = true;
                        group_end = Some(group_end.map_or(t.end, |e| e.max(t.end)));
                    }
                }
                Err(pigeonhole_wal::Error::RecordTooLarge) => {
                    m.failed = Some(Error::RecordTooLarge);
                    continue;
                }
                Err(pigeonhole_wal::Error::InvalidArgument { what }) => {
                    m.failed = Some(Error::InvalidArgument(what.to_owned()));
                    continue;
                }
                Err(e) => {
                    trace!("shard {} append failed: {e}", self.id.0);
                    self.poison(crate::health::FailureCause::Io);
                    // This member was never appended; earlier ones were and may be in the
                    // file (`fail_all` decides by ticket).
                    self.fail_all(group.members, false, ctx);
                    return;
                }
            }
            match m.durability {
                Durability::Sync => {
                    let synced = wal.write().and_then(|_| wal.submit_sync());
                    match synced {
                        Ok(c) => {
                            last_sync = Some(c);
                            unsynced = false;
                        }
                        Err(_) => {
                            self.poison(crate::health::FailureCause::Io);
                            // Submitting the sync writes what is buffered first.
                            self.fail_all(group.members, true, ctx);
                            return;
                        }
                    }
                }
                Durability::GroupSync => need_group_sync = true,
                Durability::Buffered | Durability::None => {}
            }
        }
        // The change feed (D310), out of line: the append loop above stays as it is with
        // the feed off.
        if self.shared.feed.is_some() {
            self.note_feed_group(&group.members, ctx);
        }
        // D279: a Buffered PREPARE votes once its record is appended, when its group has no
        // sync of its own, so its coordinator decides while this shard writes and applies.
        // Every member is appended by now (a failed append returned above). A failure from
        // here on (the write, the view publish, a held header's sync) settles it `Err`: the
        // shard is poisoned, it votes no second time, and its share is not applied, so a
        // decided commit ends `OutcomeUnknown` (`on_applied`). It counts down only once it
        // settled (`ParkedDecide`).
        if !need_group_sync && last_sync.is_none() {
            for m in &mut group.members {
                if let MemberKind::Prepare { coordinator, .. } = m.kind
                    && m.durability == Durability::Buffered
                    && m.ticket.is_some()
                    && m.failed.is_none()
                {
                    self.send_vote(m.seqno, coordinator, &mut m.voted, None, ctx);
                }
            }
        }
        if appended {
            let wal = self.wal.as_mut().expect("appended through it");
            if wal.write().is_err() {
                self.poison(crate::health::FailureCause::Io);
                // A partial write may leave whole records in the file.
                self.fail_all(group.members, true, ctx);
                return;
            }
            // Visible once applied (D227), unless a record is not yet where a crash
            // recovers it: then the group stays hidden until a sync resolves it, which
            // writes the held header first (D200).
            group.unwritten = group_end.is_some_and(|end| end > wal.written());
            // A Buffered ticket `write` did not cover: its record is in a segment whose
            // header still waits for the previous rollover's sync (#19). Resolve the group
            // through a sync then, which writes that header first.
            // Only a group with Buffered records and no sync of its own asks (one call).
            let held = last_sync.is_none()
                && !(need_group_sync && unsynced)
                && buffered_end.is_some_and(|end| end > wal.written());
            if (need_group_sync && unsynced) || held {
                if last_sync.is_none()
                    && self.group_sync_depth != 0
                    && self.group_syncs_in_flight >= self.group_sync_depth
                {
                    // D207: as many group syncs as allowed are in flight. Another one would
                    // contend on the file (D58 counts a sync once every older one finished),
                    // so this group waits for the next sync, which covers every group
                    // batched by then. A group with a `Sync` member's own sync does not
                    // batch: that sync covers only the records before it.
                    batched = true;
                    self.sync_wanted = true;
                } else {
                    match wal.submit_sync() {
                        Ok(c) => {
                            last_sync = Some(c);
                            group_sync = true;
                        }
                        Err(_) => {
                            self.poison(crate::health::FailureCause::Io);
                            // Submitting the sync writes what is buffered first.
                            self.fail_all(group.members, true, ctx);
                            return;
                        }
                    }
                }
            }
        }

        // Apply. Every member is logged (or failed): a mid-batch failure here is a bug or an
        // arena miscount; the shard poisons itself so nothing half-applied is extended.
        for m in &mut group.members {
            if m.failed.is_some() {
                continue;
            }
            match &m.kind {
                MemberKind::Single => {
                    let applied = if fault!(self, NextApply) || fault!(self, NextSingleApply) {
                        Err(Error::Busy)
                    } else {
                        m.bytes
                            .batch()
                            .map_err(Error::from)
                            .and_then(|batch| self.apply(batch, m.seqno, m.commit_ts, m.decoded))
                    };
                    if applied.is_ok()
                        && let Reply::Returning(r) = &m.reply
                    {
                        // One lock scope (simp724's N1 on #1517): the committer locks the
                        // slot only at its reply, so holding it across the reads contends
                        // with nothing.
                        let mut out = r.out.lock().unwrap_or_else(PoisonError::into_inner);
                        out.cells = Some(self.fold_returning(&m.bytes, m.seqno, m.commit_ts));
                        if let Some(p) = out.previous.as_deref_mut() {
                            let of = std::mem::take(&mut p.of);
                            p.values = self.previous_values(&m.bytes, of, m.seqno, m.commit_ts);
                        }
                    } else if applied.is_ok()
                        && let Reply::CheckReturning(r) = &m.reply
                        && let Some((table, row, _)) = m.predicate.as_deref()
                    {
                        self.fill_applied_check(
                            &r.out,
                            &m.bytes,
                            *table,
                            row,
                            m.seqno,
                            m.commit_ts,
                        );
                    }
                    if let Err(e) = applied {
                        trace!("shard {} apply of {} failed: {e}", self.id.0, m.seqno);
                        self.poison(crate::health::FailureCause::Internal);
                        // The record is in the log: the next open replays it, so the commit
                        // may land after all. `OutcomeUnknown`, not the apply's own error,
                        // which reads as "not committed" (ICR 0038, ICR 0040).
                        let _ = e;
                        m.failed = Some(Error::OutcomeUnknown);
                    }
                    self.release_room(m.reserved);
                    m.reserved = 0;
                    if let Some(t) = m.ticket {
                        let kind = LoggedKind::Single {
                            slots: self.touched_slots.iter().copied().collect(),
                        };
                        self.log_record(t.end, m.seqno, m.bytes.as_slice().len(), kind);
                    }
                }
                MemberKind::Prepare { .. } => {
                    // The share keeps its reservation until the decision.
                    if let Some(share) = self.prepared.get_mut(&m.seqno) {
                        share.reserved = m.reserved;
                        m.reserved = 0;
                    }
                    if let Some(t) = m.ticket {
                        let slots = m
                            .bytes
                            .batch()
                            .map(|batch| self.slots_of(batch))
                            .unwrap_or_default();
                        let kind = LoggedKind::Prepare { slots };
                        self.log_record(t.end, m.seqno, m.bytes.as_slice().len(), kind);
                        self.log_cross_record(m.seqno);
                    }
                }
                // D331: a Range Drop is never needed past a checkpoint (perf2's condition 3).
                // Once its drop's manifest commit is durable, the fresh tablet is flushed
                // through its seqno, so replay needs nothing from it. Before that commit, a
                // checkpoint past it loses nothing: the range's writes are all below it and
                // still in place (the drop removed none of them yet), and the drop's caller
                // runs it again, with a record of its own. Nor is its seqno handed out
                // again: every manifest commit, the checkpoint's own, stores a
                // `seqno_ceiling` from the allocator, which reserved it before.
                MemberKind::CommitRecord {
                    participants,
                    range_drop: true,
                    ..
                } => {
                    if let Some(t) = m.ticket {
                        let kind = LoggedKind::Commit {
                            holders: Arc::clone(participants),
                            apply: None,
                            replayed: false,
                        };
                        self.log_record(t.end, m.seqno, 0, kind);
                    }
                }
                MemberKind::CommitRecord {
                    participants,
                    apply_seqno,
                    ..
                } => {
                    if let Some(t) = m.ticket {
                        // A coordinator is always a participant (the first shard of its
                        // commit's split; a retry re-splits and re-routes), and it logs its
                        // own PREPARE, a validation-only one too, before it decides. That
                        // PREPARE is still in the log: it precedes the COMMIT and waits on
                        // every other holder, so the COMMIT's own check (`needed`) is defence
                        // in depth. Undecided until the `Decide` this record's resolution
                        // sends, except after an early `Decide` (D286): then its share is
                        // already applied (`share_seqnos`), but its seqno is still held, so no
                        // holder can have flushed through it (D266) and the PREPARE cannot
                        // have left the log before this COMMIT is written.
                        let early = self.coord.get(&m.seqno).is_some_and(|c| c.decide_sent);
                        debug_assert!(
                            self.log_cross.contains_key(&m.seqno)
                                && (early || !self.share_seqnos.contains_key(&m.seqno)),
                            "shard {}: COMMIT {} logged without its own PREPARE in the log (or \
                             with it applied before an ordinary decision)",
                            self.id.0,
                            m.seqno
                        );
                        // What makes the early case safe, checked directly (perf287's form):
                        // the share's apply seqno is still held, so not yet durable.
                        debug_assert!(
                            !early || self.shared.shm.durable_seqno() < *apply_seqno,
                            "shard {}: COMMIT {} logged after an early Decide with its apply \
                             seqno {} already durable",
                            self.id.0,
                            m.seqno,
                            apply_seqno
                        );
                        let kind = LoggedKind::Commit {
                            holders: Arc::clone(participants),
                            apply: Some(*apply_seqno),
                            replayed: false,
                        };
                        self.log_record(t.end, m.seqno, 0, kind);
                        self.log_cross_record(m.seqno);
                    }
                }
            }
        }
        let published = if self.view_dirty && fault!(self, NextGroupPublish) {
            Err(Error::Corruption(
                "injected view publish failure (Fault::NextGroupPublish)".into(),
            ))
        } else if self.view_dirty {
            self.publish_memtables()
        } else {
            Ok(())
        };
        if let Err(e) = published {
            self.poison(crate::health::FailureCause::Internal);
            for m in &mut group.members {
                if m.failed.is_none() {
                    m.failed = Some(Error::Corruption(format!("view publish failed: {e}")));
                }
            }
        }
        self.limit_wal_pin(ctx);
        self.maybe_index(ctx);
        if self.freeze(false).is_err() {
            self.poison(crate::health::FailureCause::Internal);
        }
        self.spawn_flush(ctx);

        // Resolution: now, when its sync completes, or (batched) when the next one does.
        match last_sync {
            None if batched => {
                self.unresolved.push_back(group);
                self.publish_watermark();
            }
            None => {
                self.publish_watermark();
                self.resolve_group(group, Ok(()), ctx);
            }
            Some(completion) => {
                let id = group.id;
                self.unresolved.push_back(group);
                self.publish_watermark();
                // The sync covers the feed's records held so far (#1415). A `Sync` member's
                // own sync covers only the records before it in its group, yet this closes
                // after the whole group: safe, since a bucket goes only once `durable`
                // passes its end, so a later sync drops it.
                if self.feed_sync_open_low.get() != u64::MAX {
                    self.close_feed_sync_bucket();
                }
                if group_sync {
                    self.syncs_in_flight_change(ctx.now_nanos());
                    self.group_syncs_in_flight += 1;
                }
                self.on_sync_done(completion, id, group_sync, ctx);
            }
        }
        self.reclaim_retired();
        self.maybe_prepare_spares(ctx);
    }

    /// Appends a logged record of `len` payload bytes to `log`.
    fn log_record(&mut self, end: Lsn, seqno: Seqno, len: usize, kind: LoggedKind) {
        self.last_end = Some(end);
        let pos = self.log_bytes;
        self.log_bytes += len as u64 + LOGGED_OVERHEAD;
        self.push_logged(Logged {
            end,
            pos,
            seqno,
            kind,
        });
    }

    /// Appends `l` to `log` (indexed by the next pass, `index_tail`).
    fn push_logged(&mut self, l: Logged) {
        self.log.push_back(l);
    }

    /// Drops the record just popped from `log`'s front from the indexes: it is the oldest
    /// record of each of its slots, and of `cross_log`, unless a pass dropped it already.
    fn unindex_front(&mut self, l: &Logged) {
        let i = self.log_base;
        self.log_base += 1;
        if matches!(l.kind, LoggedKind::Prepare { .. }) && !self.share_seqnos.is_empty() {
            self.share_seqnos.remove(&l.seqno);
        }
        if i >= self.indexed_upto {
            return;
        }
        match &l.kind {
            LoggedKind::Single { slots } => {
                for s in slots {
                    if let Some(sl) = self.slot_log.get_mut(s) {
                        if sl.at.front() == Some(&i) {
                            sl.at.pop_front();
                        }
                        if sl.at.is_empty() {
                            self.slot_log.remove(s);
                        }
                    }
                }
            }
            LoggedKind::Prepare { .. } | LoggedKind::Commit { .. } => {
                self.cross_log.remove(&i);
            }
        }
    }

    /// The record at log index `i`, if it is still in `log`.
    fn logged(&self, i: u64) -> Option<&Logged> {
        let k = usize::try_from(i.checked_sub(self.log_base)?).ok()?;
        self.log.get(k)
    }

    /// Bounds the bytes the checkpoint cannot pass (#137). A slot written once and never
    /// again neither reaches the freeze threshold nor, while other slots flush and free the
    /// arena, gets frozen by a full arena, so its records would keep the checkpoint (and the
    /// WAL, `log` and the next open's replay) growing for the life of the process. Once the
    /// log holds more than `wal_pin_bytes` past its oldest needed record, every slot the
    /// records in the oldest half of that span wrote is flushed whatever its size, and the
    /// other shards holding shares of its cross-shard commits are asked to do the same. One
    /// pass per limit's worth of new bytes, unless the checkpoint moves past the last pass.
    fn limit_wal_pin(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        let limit = self.shared.wal_pin_bytes;
        let Some(front) = self.log.front() else {
            return;
        };
        if limit == 0 || self.closing || self.log_bytes - front.pos <= limit {
            return;
        }
        if front.pos < self.unpin_upto && self.log_bytes < self.unpin_at.saturating_add(limit) {
            // The last pass is still flushing.
            return;
        }
        let upto = self.log_bytes - limit / 2;
        trace!(
            "shard {} unpin: front at {} of {} bytes, forcing below {upto}",
            self.id.0, front.pos, self.log_bytes
        );
        self.unpin_upto = upto;
        self.unpin_at = self.log_bytes;
        self.shared.metrics[usize::from(self.id.0)]
            .unpin_passes
            .fetch_add(1, Ordering::Relaxed);
        self.start_pin_pass(upto, ctx);
    }

    /// Starts a pass over the needed records logged below WAL position `below`: their slots
    /// are marked for flushing, and `Unpin` goes to the other holders of their cross-shard
    /// commits whose flushed-through seqnos are behind (D266). The pass runs a slice of at
    /// most `PIN_SLICE` units per shard turn (D206, #474); one asked for while another runs
    /// waits.
    fn start_pin_pass(&mut self, below: u64, ctx: &mut ShardContext<'_, ShardMsg>) {
        if self.pin_pass.is_some() {
            self.pin_queued_own = Some(below);
            return;
        }
        let end = self.log_base + self.log.len() as u64;
        self.pin_pass = Some(PinPass {
            below,
            end,
            stage: PinStage::Index,
            asks: BTreeMap::new(),
            #[cfg(debug_assertions)]
            check: PinCheck {
                start: self.scan_pinning(below, end),
                ..PinCheck::default()
            },
            #[cfg(not(debug_assertions))]
            check: PinCheck,
        });
        self.pin_slice(ctx);
    }

    /// One slice of WAL pin work: the pass in progress (starting a waiting one when it
    /// ends), or else background indexing while the unindexed log is over an eighth of
    /// the limit. Queues the next slice if work remains.
    fn pin_slice(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        if self.closing {
            self.pin_pass = None;
            return;
        }
        let Some(mut pass) = self.pin_pass.take() else {
            if self.index_due() {
                let end = self.log_base + self.log.len() as u64;
                self.index_tail(end, PIN_SLICE);
                self.queue_pin_slice(ctx);
            }
            return;
        };
        let Ok(view) = self.checkpoint_view() else {
            self.pin_pass = Some(pass);
            self.queue_pin_slice(ctx);
            return;
        };
        let catalog = view.as_ref().map(|v| &*v.catalog);
        let forced_before = self.unpin.len();
        let done = self.advance_pin_pass(&mut pass, catalog, PIN_SLICE);
        if self.unpin.len() != forced_before {
            if self.freeze(false).is_err() {
                self.poison(crate::health::FailureCause::Internal);
            }
            self.spawn_flush(ctx);
        }
        if !done {
            self.pin_pass = Some(pass);
            self.queue_pin_slice(ctx);
            return;
        }
        #[cfg(debug_assertions)]
        self.check_pin_pass(&pass);
        for (shard, through) in std::mem::take(&mut pass.asks) {
            self.send(shard, ShardMsg::Unpin { through }, ctx);
        }
        if let Some(pos) = self.pin_queued_own.take() {
            self.start_pin_pass(pos, ctx);
        }
    }

    fn queue_pin_slice(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        if !self.pin_slice_queued {
            self.pin_slice_queued = true;
            let _ = ctx.submitter(self.id).submit(ShardMsg::PinSlice);
        }
    }

    /// Whether the records not yet indexed span more than an eighth of `wal_pin_bytes`:
    /// then the shard indexes them in background slices, so no pass has a long catch-up.
    /// A log that never comes near the limit is never indexed (D206).
    fn index_due(&self) -> bool {
        let limit = self.shared.wal_pin_bytes;
        let from = self.indexed_upto.max(self.log_base);
        limit != 0
            && self
                .logged(from)
                .is_some_and(|l| self.log_bytes - l.pos > limit / 8)
    }

    /// Queues background indexing if it is due (called after each group).
    fn maybe_index(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        if self.log_bytes < self.index_check_at {
            return;
        }
        if self.pin_pass.is_none() && !self.pin_slice_queued && self.index_due() {
            self.queue_pin_slice(ctx);
            return;
        }
        // Not due before the oldest unindexed record lies an eighth of the limit back.
        let from = self.indexed_upto.max(self.log_base);
        self.index_check_at = match self.logged(from) {
            Some(l) => l.pos + self.shared.wal_pin_bytes / 8 + 1,
            None => self.log_bytes + self.shared.wal_pin_bytes / 8 + 1,
        };
    }

    /// Runs up to `budget` units of `pass`; true when it is done.
    fn advance_pin_pass(
        &mut self,
        pass: &mut PinPass,
        catalog: Option<&Catalog>,
        mut budget: usize,
    ) -> bool {
        loop {
            match &mut pass.stage {
                PinStage::Index => {
                    budget -= self.index_tail(pass.end, budget);
                    if self.indexed_upto < pass.end {
                        return false;
                    }
                    pass.stage = PinStage::Slots {
                        keys: self.slot_log.keys().copied().collect(),
                        at: 0,
                    };
                }
                PinStage::Slots { keys, at } => {
                    while *at < keys.len() {
                        if budget == 0 {
                            return false;
                        }
                        budget -= 1;
                        let s = keys[*at];
                        let (pinned, used) =
                            self.slot_pinned(catalog, &s, pass.below, pass.end, budget);
                        budget -= used;
                        let Some(pinned) = pinned else {
                            return false;
                        };
                        *at += 1;
                        if pinned {
                            self.unpin.insert(s);
                            #[cfg(debug_assertions)]
                            pass.check.forced.insert(s);
                        }
                    }
                    pass.stage = PinStage::Cross { after: None };
                }
                PinStage::Cross { after } => {
                    let (done, used) = self.pin_cross(
                        catalog,
                        pass.below,
                        pass.end,
                        after,
                        &mut pass.asks,
                        budget,
                        &mut pass.check,
                    );
                    let _ = used;
                    return done;
                }
            }
        }
    }

    /// Indexes up to `budget` records logged before log index `end` that are not indexed
    /// yet: by slot for a single-shard record, by log index and seqno for a cross-shard one
    /// (#175). Returns the records indexed.
    fn index_tail(&mut self, end: u64, budget: usize) -> usize {
        let from = self.indexed_upto.max(self.log_base);
        let to = end.min(from + budget as u64);
        for i in from..to {
            let l = &self.log[(i - self.log_base) as usize];
            match &l.kind {
                LoggedKind::Single { slots } => {
                    for s in slots {
                        let sl = self.slot_log.entry(*s).or_default();
                        if sl.at.back() != Some(&i) {
                            sl.at.push_back(i);
                        }
                    }
                }
                LoggedKind::Prepare { .. } | LoggedKind::Commit { .. } => {
                    self.cross_log.insert(i);
                }
            }
        }
        self.indexed_upto = self.indexed_upto.max(to);
        (to.saturating_sub(from)) as usize
    }

    /// Whether slot `s` has an unflushed single-shard record logged before `end` and below
    /// WAL position `below`. Prunes the slot's front first (`prune_slot_log`).
    /// `None` when `budget` ran out while pruning (look at the slot again next slice);
    /// the units used either way.
    fn slot_pinned(
        &mut self,
        catalog: Option<&Catalog>,
        s: &(TabletId, FamilyId),
        below: u64,
        end: u64,
        budget: usize,
    ) -> (Option<bool>, usize) {
        let Some(mut sl) = self.slot_log.remove(s) else {
            return (Some(false), 0);
        };
        let (pruned, used) = self.prune_slot_log(catalog, s, &mut sl, budget);
        if !pruned {
            self.slot_log.insert(*s, sl);
            return (None, used);
        }
        let pinned = match sl.at.front().copied() {
            None => false,
            Some(i) if i >= end => false,
            // Log order is position order.
            Some(i) => self.logged(i).expect("pruned").pos < below,
        };
        if !sl.at.is_empty() {
            self.slot_log.insert(*s, sl);
        }
        (Some(pinned), used)
    }

    /// Examines up to `budget` units of the cross-shard records logged before `end` and
    /// below WAL position `below`, past log index `after`: a needed PREPARE's unflushed
    /// slots are marked, and the other holders behind a needed record's seqno go into
    /// `asks` (D266). A record no longer needed never is again, so it leaves the index.
    /// Returns whether the stage is done and the units used.
    #[allow(clippy::too_many_arguments)]
    fn pin_cross(
        &mut self,
        catalog: Option<&Catalog>,
        below: u64,
        end: u64,
        after: &mut Option<u64>,
        asks: &mut BTreeMap<ShardId, Seqno>,
        budget: usize,
        check: &mut PinCheck,
    ) -> (bool, usize) {
        use std::ops::Bound::{Excluded, Unbounded};
        let mut used = 0;
        let mut finished = true;
        // The next batch of candidates, in order (`after` resumes it).
        let lo = after.map_or(Unbounded, Excluded);
        let mut candidates = Vec::new();
        for &i in self.cross_log.range((lo, Unbounded)) {
            let Some(l) = self.logged(i) else { continue };
            if i >= end || l.pos >= below {
                break;
            }
            if candidates.len() == budget {
                finished = false;
                break;
            }
            candidates.push(i);
        }
        let mut done = Vec::new();
        for i in candidates {
            *after = Some(i);
            used += 1;
            let Some(l) = self.logged(i) else {
                continue;
            };
            if !self.needed(catalog, l) {
                done.push(i);
                continue;
            }
            let id = l.seqno;
            // The other holders behind the record's seqno are asked to flush through it
            // (D266); an undecided PREPARE waits for its decision, which no flush hastens.
            let mut pairs: smallvec::SmallVec<[(ShardId, Seqno); 4]> = smallvec::SmallVec::new();
            // A replayed record waiting on this shard's own bound: its flushes are forced
            // here, as an `Unpin` would.
            let mut own_through = None;
            if let Some((at, holders, replayed)) = self.cross_wait(l) {
                pairs.extend(self.peers_behind(holders, at).map(|q| (q, at)));
                if replayed && self.own_behind(at) {
                    own_through = Some(at);
                }
            }
            let mut forced: smallvec::SmallVec<[(TabletId, FamilyId); 4]> =
                smallvec::SmallVec::new();
            if let LoggedKind::Prepare { slots, .. } = &l.kind {
                forced.extend(
                    slots
                        .iter()
                        .filter(|s| !self.slot_flushed(catalog, s, self.share_seqno(l.seqno)))
                        .copied(),
                );
            }
            used += pairs.len();
            #[cfg(not(debug_assertions))]
            let _ = &check;
            for s in forced {
                self.unpin.insert(s);
                #[cfg(debug_assertions)]
                check.forced.insert(s);
            }
            if let Some(at) = own_through {
                let (_, own) = self.unflushed_through(at);
                self.unpin.extend(own);
            }
            #[cfg(not(debug_assertions))]
            let _ = id;
            for (shard, seqno) in pairs {
                #[cfg(debug_assertions)]
                check.seen.insert((shard, id));
                let through = asks.entry(shard).or_insert(seqno);
                *through = (*through).max(seqno);
            }
        }
        for i in done {
            self.cross_log.remove(&i);
        }
        (finished, used)
    }

    /// What a scan of the whole log selects below WAL position `below` among the records
    /// before `end`:
    /// the unflushed slots of needed records, and the (shard, seqno) pairs their
    /// cross-shard commits wait for. Debug builds check passes against it.
    #[cfg(debug_assertions)]
    fn scan_pinning(&self, below: u64, end: u64) -> PinSets {
        let mut slots = BTreeSet::new();
        let mut pairs = BTreeSet::new();
        let mut undecided = BTreeSet::new();
        let Ok(view) = self.checkpoint_view() else {
            return (slots, pairs, undecided);
        };
        let catalog = view.as_ref().map(|v| &*v.catalog);
        for (k, l) in self.log.iter().enumerate() {
            if self.log_base + k as u64 >= end || l.pos >= below || !self.needed(catalog, l) {
                continue;
            }
            let unflushed = |s: &&(TabletId, FamilyId)| !self.slot_flushed(catalog, s, l.seqno);
            match &l.kind {
                LoggedKind::Single { slots: s } => slots.extend(s.iter().filter(unflushed)),
                LoggedKind::Prepare { slots: s, .. } => {
                    slots.extend(s.iter().filter(unflushed));
                    if !self.share_seqnos.contains_key(&l.seqno) {
                        undecided.insert(l.seqno);
                    }
                }
                LoggedKind::Commit { .. } => {}
            }
            if let Some((at, holders, _)) = self.cross_wait(l) {
                pairs.extend(self.peers_behind(holders, at).map(|q| (q, l.seqno)));
            }
        }
        (slots, pairs, undecided)
    }

    /// Debug builds: a finished pass forced only slots a full scan found pinning when it
    /// started, and every slot a full scan finds pinning now; likewise for the pairs it saw.
    /// (Slots stop pinning as their flushes land, never the other way round.)
    #[cfg(debug_assertions)]
    fn check_pin_pass(&self, pass: &PinPass) {
        let (now_slots, now_pairs, _) = self.scan_pinning(pass.below, pass.end);
        let c = &pass.check;
        // Records decided during the pass ask peers the start's scan could not name.
        let decided_since = |&&(_, seqno): &&(ShardId, Seqno)| !c.start.2.contains(&seqno);
        let seen: BTreeSet<(ShardId, Seqno)> =
            c.seen.iter().filter(decided_since).copied().collect();
        let now_pairs: BTreeSet<(ShardId, Seqno)> =
            now_pairs.iter().filter(decided_since).copied().collect();
        let id = self.id.0;
        let which = pass.below;
        assert!(
            c.forced.is_subset(&c.start.0),
            "shard {id} below {which}: forced {:?} not pinning at the start",
            c.forced.difference(&c.start.0).collect::<Vec<_>>()
        );
        assert!(
            now_slots.is_subset(&c.forced),
            "shard {id} below {which}: {:?} still pinning, not forced",
            now_slots.difference(&c.forced).collect::<Vec<_>>()
        );
        assert!(
            seen.is_subset(&c.start.1),
            "shard {id} below {which}: asked {:?} not waiting at the start",
            seen.difference(&c.start.1).collect::<Vec<_>>()
        );
        assert!(
            now_pairs.is_subset(&seen),
            "shard {id} below {which}: {:?} still waiting, not asked",
            now_pairs.difference(&seen).collect::<Vec<_>>()
        );
    }

    /// Drops up to `max` records from the front of `sl` that left `log` or whose writes
    /// to slot `s` are in SSTs: they never pin the slot again, and once this returns
    /// `true` the front is the oldest record that still does. Returns whether it got
    /// there, and the records dropped.
    fn prune_slot_log(
        &self,
        catalog: Option<&Catalog>,
        s: &(TabletId, FamilyId),
        sl: &mut SlotLog,
        max: usize,
    ) -> (bool, usize) {
        let mut dropped = 0;
        while let Some(&i) = sl.at.front() {
            match self.logged(i) {
                Some(l) if !self.slot_flushed(catalog, s, l.seqno) => return (true, dropped),
                _ if dropped == max => return (false, dropped),
                _ => {
                    sl.at.pop_front();
                    dropped += 1;
                }
            }
        }
        (true, dropped)
    }

    /// Prunes the slots a flush just put in SSTs (`prune_slot_log`), so a later pass finds
    /// their fronts without first dropping every record the flush covered.
    fn prune_flushed_slots(&mut self, slots: &[(TabletId, FamilyId)]) {
        let Ok(view) = self.checkpoint_view() else {
            return;
        };
        let catalog = view.as_ref().map(|v| &*v.catalog);
        let mut slot_log = std::mem::take(&mut self.slot_log);
        for s in slots {
            if let Some(sl) = slot_log.get_mut(s) {
                // Bounded like a slice; a pass drops the rest.
                self.prune_slot_log(catalog, s, sl, PIN_SLICE);
                if sl.at.is_empty() {
                    slot_log.remove(s);
                }
            }
        }
        self.slot_log = slot_log;
    }

    /// Another shard's checkpoint waits for cross-shard commits up to `through`: freeze
    /// every slot holding an unflushed entry at or below it, so this shard's flushed-through
    /// seqno passes it once those flushes land (D266). Every request is served (requests
    /// carry no order: a commit decided later may have a lower seqno). The asker learns of
    /// the new seqno from its own `AwaitFlushed`.
    fn on_unpin(&mut self, through: Seqno, ctx: &mut ShardContext<'_, ShardMsg>) {
        if self.closing {
            return;
        }
        self.shared.metrics[usize::from(self.id.0)]
            .unpin_passes
            .fetch_add(1, Ordering::Relaxed);
        let (oldest, forced) = self.unflushed_through(through);
        self.unpin.extend(forced);
        // Nothing unflushed at or below `through`: no flush will publish a higher
        // flushed-through seqno, so publish it now (#724, perf287's review).
        if oldest.is_none_or(|o| o > through) {
            let _f = self.publish_flushed_through_from(oldest, ctx);
            #[cfg(feature = "test-hooks")]
            self.shared.metrics[usize::from(self.id.0)]
                .hooks
                .unpin_published
                .store(_f, Ordering::Relaxed);
        }
        if self.freeze(false).is_err() {
            self.poison(crate::health::FailureCause::Internal);
        }
        self.spawn_flush(ctx);
    }

    fn maybe_prepare_spares(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        let Some(spares) = &self.spares else {
            return;
        };
        // Not before the stream is half way through the segment it opened in: a small
        // database never pays for spares, and a busy one has half a segment of writes to
        // prepare them in before the first rollover needs one (#143).
        // A stream holding groups back for want of a spare (#19) needs one now.
        let due = self.wal.as_ref().is_some_and(|w| {
            let at = w.written();
            at.epoch() != self.open_epoch
                || 2 * u64::from(at.offset()) >= spares.segment_size()
                || w.blocked()
        });
        if !due
            || spares.ready() >= spares.target()
            || self.spares_running.swap(true, Ordering::AcqRel)
        {
            return;
        }
        ctx.spawn(Box::new(SpareTask {
            prep: spares.start(spares.target()),
            waker: StdWaker::default(),
            running: Arc::clone(&self.spares_running),
        }));
    }

    /// Resolves every unresolved group up to `through` (syncs cover everything before them).
    /// Sends `SyncDone` for groups up to `through` when `completion` resolves (on the
    /// resolving thread: the I/O backend, or inline under the simulator; the dropped
    /// completion keeps the closure installed).
    fn on_sync_done(
        &self,
        completion: pigeonhole_io::Completion<Lsn>,
        through: u64,
        group_sync: bool,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        let submitter = ctx.submitter(self.id).clone();
        drop(completion.map(move |r| {
            let _ = submitter.submit(ShardMsg::SyncDone {
                group: through,
                result: r,
                group_sync,
            });
            Ok(())
        }));
    }

    /// Group syncs' in-flight time up to `now` (D248): the integral of the syncs in flight.
    pub(crate) fn sync_busy_nanos(&self, now: u64) -> u64 {
        self.sync_nanos
            + u64::from(self.group_syncs_in_flight) * now.saturating_sub(self.sync_since)
    }

    /// Before `group_syncs_in_flight` changes: closes the integral at `now` and publishes it
    /// (`ShardStats::sync_busy_nanos`). Only durable groups get here, never a `Buffered` or
    /// `None` commit.
    fn syncs_in_flight_change(&mut self, now: u64) {
        self.sync_nanos = self.sync_busy_nanos(now);
        self.sync_since = now;
        self.shared.metrics[usize::from(self.id.0)]
            .sync_busy_nanos
            .store(self.sync_nanos, Ordering::Relaxed);
    }

    /// The group sync for the groups batched behind the one that just finished (D207): one
    /// sync covering every unresolved group, whose records are all written.
    fn submit_batched_sync(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        self.sync_wanted = false;
        // A later sync may already have resolved them.
        let Some(through) = self.unresolved.back().map(|g| g.id) else {
            return;
        };
        let Some(wal) = self.wal.as_mut() else {
            return;
        };
        match wal.submit_sync() {
            Ok(c) => {
                if self.feed_sync_open_low.get() != u64::MAX {
                    self.close_feed_sync_bucket();
                }
                self.syncs_in_flight_change(ctx.now_nanos());
                self.group_syncs_in_flight += 1;
                self.on_sync_done(c, through, true, ctx);
            }
            Err(e) => {
                trace!("shard {} batched sync failed: {e}", self.id.0);
                self.poison(crate::health::FailureCause::Io);
                self.resolve_through(
                    through,
                    Err(pigeonhole_io::Error::new(
                        ErrorKind::Other,
                        "wal sync failed",
                    )),
                    ctx,
                );
            }
        }
    }

    fn resolve_through(
        &mut self,
        through: u64,
        result: std::result::Result<Lsn, pigeonhole_io::Error>,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        let failed = result.is_err();
        if failed {
            self.poison(crate::health::FailureCause::Io);
            // The durable watermark stays below the failed group for good, so every shard's
            // freezes (which wait for the durable seqno) would stall behind it: treat the
            // failure as a shard's death. Visibility ends (waiters get `OutcomeUnknown`), the
            // close is unclean, and the next open replays only what reached the disk. A
            // poisoned stream already means the database needs reopening. Before the groups
            // are answered (#1358): a caller that commits again once it hears
            // `OutcomeUnknown` is refused with `Closed`, not admitted behind the dead stream.
            self.shared.shard_died();
        }
        while self.unresolved.front().is_some_and(|g| g.id <= through) {
            let group = self.unresolved.pop_front().expect("checked");
            if failed && let Some(first) = group.first {
                self.sync_failed_floor = self.sync_failed_floor.min(first);
            }
            self.publish_watermark();
            // The group's records were written (and applied, D227): a reopen without a power
            // loss replays them, so the outcome is the WAL's (ICR 0038, ICR 0040).
            let outcome = if failed {
                Err(Error::OutcomeUnknown)
            } else {
                Ok(())
            };
            self.resolve_group(group, outcome, ctx);
        }
        self.try_finish_close(ctx);
    }

    /// Settles every member of a resolved group.
    fn resolve_group(
        &mut self,
        group: Group,
        outcome: Result<()>,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        let failed = outcome.is_err();
        let mut members = group.members;
        for m in members.drain(..) {
            let outcome = if failed {
                Err(Error::OutcomeUnknown)
            } else {
                Ok(())
            };
            self.settle(m, outcome, ctx);
        }
        self.return_member_buf(members);
        self.try_finish_close(ctx);
    }

    /// An empty member vector, from the spares if one is kept.
    fn member_buf(&mut self) -> Vec<Member> {
        self.member_bufs.pop().unwrap_or_default()
    }

    /// Keeps an emptied member vector for reuse (a few, none oversized).
    fn return_member_buf(&mut self, buf: Vec<Member>) {
        debug_assert!(buf.is_empty());
        if self.member_bufs.len() < 4 && buf.capacity() <= 256 {
            self.member_bufs.push(buf);
        }
    }

    /// Whether conditional `m` reads what an earlier member of this group (`admitted`)
    /// wrote: its predicate cell or a cell it read (a write to that column, or a delete of
    /// its family or row), or a row it read whole. Its reads and predicate row against an
    /// undecided share are `overlaps_undecided`'s, checked before (D271).
    fn conflicts_with_group(&self, m: &Member, admitted: &[Member]) -> bool {
        let mut same = false;
        // D271: its writes over an undecided share's writes are ordered by the one allocator;
        // over its reads, `overlaps_undecided` refused them already. What it reads counts.
        if let Some(reads) = m.validate.as_ref().map(|v| &v.reads) {
            for r in reads {
                let h = hash_row(r.table, &r.row);
                // The row hash first: only a row an earlier member touched is looked at.
                if same || !self.touched.contains_key(&h) {
                    continue;
                }
                same = match &r.qualifier {
                    // D275: a cell read waits only for an earlier single's write of that
                    // cell. A share admitted earlier in the group is undecided, so it is
                    // left to the overlap sets: its rows are in `pending_rows`.
                    Some(qualifier) => writes_cell(
                        admitted
                            .iter()
                            .filter(|a| matches!(a.kind, MemberKind::Single)),
                        r.table,
                        &r.row,
                        r.family,
                        qualifier,
                    ),
                    None => true,
                };
            }
        }
        if let Some((table, row, predicate)) = m.predicate.as_deref() {
            let h = hash_row(*table, row);
            // The row hash first: only a row an earlier member touched is looked at cell
            // by cell.
            if !same && self.touched.contains_key(&h) {
                let (family, qualifier) = predicate_column(predicate);
                same = writes_cell(admitted.iter(), *table, row, family, qualifier);
                // A returning check reports its columns as the condition saw them, so they
                // count as read: an earlier member's write to one waits it for the next
                // group, or it would report a state the row never had (simp724's S1 on #1446).
                if !same && let Reply::CheckReturning(r) = &m.reply {
                    let out = r.out.lock().unwrap_or_else(PoisonError::into_inner);
                    same = out
                        .current_of
                        .iter()
                        .any(|(f, q)| writes_cell(admitted.iter(), *table, row, *f, q));
                }
            }
        }
        same
    }

    /// Holds `m`'s rows (written, read, and its predicate row) back for the next group:
    /// later singles on them wait too (`hold_if_overlapping`).
    fn hold_rows(&mut self, m: &Member) {
        if let Ok(batch) = m.bytes.batch() {
            for mu in batch.iter().flatten() {
                self.held_rows.insert(hash_row(mu.table, mu.row));
            }
        }
        if let Some(reads) = m.validate.as_ref().map(|v| &v.reads) {
            for r in reads {
                self.held_rows.insert(hash_row(r.table, &r.row));
            }
        }
        if let Some((table, row, _)) = m.predicate.as_deref() {
            self.held_rows.insert(hash_row(*table, row));
        }
    }

    /// Whether `m` touches a row held back for the next group; if so, its own rows are
    /// held too, so a still later single on one of them waits behind it.
    fn hold_if_overlapping(&mut self, m: &Member) -> bool {
        let mut overlaps = false;
        if let Ok(batch) = m.bytes.batch() {
            for mu in batch.iter().flatten() {
                overlaps |= self.held_rows.contains(&hash_row(mu.table, mu.row));
            }
        }
        if let Some(reads) = m.validate.as_ref().map(|v| &v.reads) {
            for r in reads {
                overlaps |= self.held_rows.contains(&hash_row(r.table, &r.row));
            }
        }
        if let Some((table, row, _)) = m.predicate.as_deref() {
            overlaps |= self.held_rows.contains(&hash_row(*table, row));
        }
        if overlaps {
            self.hold_rows(m);
        }
        overlaps
    }

    /// Records `m`'s written rows as touched by this group.
    /// Uses the row hashes `reserve_room` left for `m`, which admission sizes just before.
    fn touch_rows(&mut self, m: &mut Member) {
        match m.kind {
            MemberKind::CommitRecord { .. } => {}
            MemberKind::Prepare { .. } => {
                for h in &self.admit_rows {
                    self.touched.entry(*h).or_insert(0);
                }
            }
            MemberKind::Single => {
                // D271 §1.4: the group stamps a single at its first timestamp plus a rank: above
                // every earlier single of the group on one of its rows (two on one cell never
                // share a timestamp), and never below the single before it (a shard's
                // timestamps follow its seqnos). Kept in `rank` until the stamp.
                let floor = self.group_rank;
                let rank = if let [h] = self.admit_rows[..] {
                    let c = self.touched.entry(h).or_insert(0);
                    let r = (*c).max(floor);
                    *c = r + 1;
                    r
                } else {
                    let rank = self
                        .admit_rows
                        .iter()
                        .map(|h| self.touched.get(h).copied().unwrap_or(0))
                        .max()
                        .unwrap_or(0)
                        .max(floor);
                    for h in &self.admit_rows {
                        self.touched.insert(*h, rank + 1);
                    }
                    rank
                };
                self.group_rank = rank;
                if rank >= self.group_k {
                    self.group_k = rank + 1;
                }
                m.rank = rank;
            }
        }
    }

    /// Counts or releases the rows of a prepared share.
    /// Checks a member against the guarded flushes (#287) and the running compaction's
    /// guard (#316): voids every guard it touches that has not started installing, and
    /// returns false (wait) if one has. A flush's guard is touched by a delete in its family;
    /// the compaction's by any write in its family whose timestamp may land below the
    /// guard's bound and at most its newest input timestamp. The member's seqno is above every
    /// entry the purge read, and it becomes visible only after admission, so it either voids
    /// the purge or lands after the install.
    fn admit_against_guards(&self, m: &Member) -> bool {
        #[cfg(feature = "test-hooks")]
        if self.shared.hooks.flush_gc_mutation.load(Ordering::Acquire) == 3 {
            return true;
        }
        let Ok(batch) = m.bytes.batch() else {
            // An undecodable batch fails its apply; it writes nothing.
            return true;
        };
        // The least timestamp a mutation without one gets: for a single commit its default
        // timestamp, above this shard's last stamp; a share's, above it too (below).
        let default_ts = match m.kind {
            MemberKind::Single if m.commit_ts == 0 => self.last_stamp + 1,
            MemberKind::Single => m.commit_ts.min(self.last_stamp + 1),
            // Its timestamp is picked at the decision, above every stamp handed out before it
            // (D271), so above this shard's last.
            MemberKind::Prepare { .. } => self.last_stamp + 1,
            _ => m.commit_ts,
        };
        let mut families: Vec<FamilyId> = Vec::new();
        let mut below = false;
        for mu in batch.iter().flatten() {
            if !matches!(mu.kind, Kind::Put | Kind::Merge) && !families.contains(&mu.family) {
                families.push(mu.family);
            }
            if let Some(g) = &self.compaction_guard
                && mu.family == g.family
            {
                // The purge drops only input entries below `min_ts_above` (a column's versions
                // only when its newest input is below it), so a write at or above that bound
                // is one it allowed for. A write above every input is a newer version, a
                // delete hiding no input, or one hiding them all, the same with or without
                // the purge.
                let ts = mu.ts.unwrap_or(default_ts);
                below |= ts < g.min_ts_above && ts <= g.max_ts;
            }
        }
        let flushes = self
            .guarded
            .iter()
            .filter(|(_, family, _)| families.contains(family))
            .map(|(_, _, state)| state);
        let compaction = self
            .compaction_guard
            .as_ref()
            .filter(|_| below)
            .map(|g| &g.state);
        for state in flushes.chain(compaction) {
            if !state.void() {
                return false;
            }
        }
        true
    }

    /// D263: counts the singles a group held back behind undecided shares, and
    /// the span with any held.
    #[cold]
    #[inline(never)]
    fn count_share_waits(&mut self, held: usize, now: u64) {
        let cross = &self.shared.metrics[usize::from(self.id.0)].cross;
        cross.share_waits.fetch_add(held as u64, Ordering::Relaxed);
        match (held > 0, self.share_wait_since) {
            (true, None) => self.share_wait_since = Some(now),
            (false, Some(since)) => {
                cross
                    .share_wait_nanos
                    .fetch_add(now.saturating_sub(since), Ordering::Relaxed);
                self.share_wait_since = None;
            }
            _ => {}
        }
    }

    /// The seqno a PREPARE record's share was applied at: its id until it is applied.
    fn share_seqno(&self, id: Seqno) -> Seqno {
        self.share_seqnos.get(&id).map_or(id, |s| s.0)
    }

    /// [`ShardMsg::HoldReads`] (ICR 0140 amendment 1): validates the reads this shard owns
    /// against the snapshot, then holds them. Handled between groups: every member admitted
    /// so far is in its memtable, so `conflicts` sees it (perf2's Q3 on the design).
    /// `Conflict` for a write above the snapshot, a row an undecided share writes (its seqno
    /// lands above the snapshot at its decision), or a row a waiting single writes (it is
    /// admitted later without checking holds, D267). `Busy` for a read whose tablet moved
    /// here or is being changed: the caller tries again.
    #[cold]
    #[inline(never)]
    fn on_hold_reads(&mut self, req: HoldReadsReq) {
        let HoldReadsReq {
            token,
            validate,
            reads,
            tablets: routed,
            reply,
        } = req;
        if self.closing || self.poisoned {
            reply.notify(Err(Error::Closed));
            return;
        }
        let mut rows = Vec::with_capacity(reads.len());
        let mut tablets = Vec::with_capacity(reads.len());
        for (r, routed) in reads.iter().zip(routed) {
            // `None`: a table created since this shard's map (the engine routed it here with
            // its newer view), on which no tablet change can be running yet: the engine's
            // tablet is kept, so a later change of it gives up for the hold.
            match self.tablets.route(r.table, &r.row) {
                None => tablets.push(routed),
                Some((tablet, shard)) if shard == self.id && !self.moving.contains(&tablet) => {
                    tablets.push(tablet);
                }
                Some(_) => {
                    reply.notify(Err(Error::Busy));
                    return;
                }
            }
            let h = hash_row(r.table, &r.row);
            let single_writes = self.single_rows.get(&h).is_some_and(|ids| {
                ids.iter().any(|id| {
                    self.waiting_singles
                        .get(id)
                        .is_some_and(|w| w.writes.binary_search(&h).is_ok())
                })
            });
            if self.pending_rows.contains_key(&h) || single_writes {
                reply.notify(Err(Error::Conflict));
                return;
            }
            match self.conflicts(validate.seqno, r) {
                Ok(false) => {}
                Ok(true) => {
                    reply.notify(Err(Error::Conflict));
                    return;
                }
                Err(e) => {
                    reply.notify(Err(e));
                    return;
                }
            }
            rows.push(h);
        }
        rows.sort_unstable();
        rows.dedup();
        tablets.sort_unstable();
        tablets.dedup();
        self.track_share_reads(&rows, true);
        self.read_holds
            .insert(token, ReadHoldHere { rows, tablets });
        reply.notify(Ok(()));
    }

    /// The tablets of this shard `reads` route to, sorted and deduplicated (#2050).
    fn read_tablets<'r>(&self, reads: impl Iterator<Item = (TableId, &'r [u8])>) -> Vec<TabletId> {
        let mut tablets: Vec<TabletId> = reads
            .filter_map(|(table, row)| self.tablets.route(table, row))
            .filter(|(_, shard)| *shard == self.id)
            .map(|(tablet, _)| tablet)
            .collect();
        tablets.sort_unstable();
        tablets.dedup();
        tablets
    }

    fn track_share_reads(&mut self, reads: &[u64], add: bool) {
        for h in reads {
            if add {
                *self.pending_reads.entry(*h).or_insert(0) += 1;
            } else if let Some(n) = self.pending_reads.get_mut(h) {
                *n -= 1;
                if *n == 0 {
                    self.pending_reads.remove(h);
                }
            }
        }
    }

    /// Whether a single about to wait for an undecided share's decision ends instead, with
    /// `Closed` (set in `m.failed`): after a shard's death no commit is accepted (D227), and
    /// the share's coordinator may be the dead shard, so the decision may never come, as
    /// `run_retries` ends room and overlap waits (D245, D249). The single was never
    /// written, so `Closed` (not committed) is exact. Conditional singles too.
    fn end_share_wait(&self, m: &mut Member) -> bool {
        if !self.shared.shard_died.load(Ordering::Acquire) {
            return false;
        }
        trace!("shard {} ends a share-held single: a shard died", self.id.0);
        m.failed = Some(Error::Closed);
        true
    }

    /// D263: whether `m` (a single or a PREPARE) writes a row an undecided
    /// share writes or reads here, or (a PREPARE or a conditional single) reads one an
    /// undecided share writes. The share's seqno is reserved only at its decision, so such a
    /// write admitted now would land below it while ordered after it.
    /// Whether `m` overlaps an external share in doubt (D329), as `overlaps_undecided`
    /// judges overlaps: a write to a row it read, or a read of (or predicate on) a row it
    /// writes. Called only once an overlap was found, so it may walk the shares.
    #[cold]
    #[inline(never)]
    fn overlaps_external(&self, m: &Member) -> bool {
        let writes: Vec<u64> = m
            .bytes
            .batch()
            .map(|b| {
                b.iter()
                    .flatten()
                    .map(|mu| hash_row(mu.table, mu.row))
                    .collect()
            })
            .unwrap_or_default();
        let mut reads: Vec<u64> = m
            .validate
            .as_ref()
            .map(|v| v.reads.iter().map(|r| hash_row(r.table, &r.row)).collect())
            .unwrap_or_default();
        if let Some((table, row, _)) = m.predicate.as_deref() {
            reads.push(hash_row(*table, row));
        }
        // A read hold (ICR 0140 amendment 1) is refused over as a share in doubt is, for a
        // write to a row it holds (perf2's T1 on the 2a design: waiting instead would admit
        // the write later with `waited`, past the hold).
        self.read_holds
            .values()
            .any(|h| writes.iter().any(|w| h.rows.binary_search(w).is_ok()))
            || self
                .prepared
                .values()
                .filter(|p| p.external.is_some() && p.tracked)
                .any(|p| {
                    writes.iter().any(|w| p.reads.contains(w))
                        || p.bytes
                            .batch()
                            .iter()
                            .flatten()
                            .any(|mu| reads.contains(&hash_row(mu.table, mu.row)))
                })
    }

    fn overlaps_undecided(&self, m: &Member) -> bool {
        if self.pending_rows.is_empty() && self.pending_reads.is_empty() {
            return false;
        }
        // D271: a write over an undecided share's write is ordered by the one allocator (its
        // seqno and timestamp against the share's decision), so only the optimistic checks
        // remain: a write to a row the share read, and a read of a row it writes.
        if !self.pending_reads.is_empty()
            && let Ok(batch) = m.bytes.batch()
        {
            for mu in batch.iter().flatten() {
                if self.pending_reads.contains_key(&hash_row(mu.table, mu.row)) {
                    return true;
                }
            }
        }
        if let Some(reads) = m.validate.as_ref().map(|v| &v.reads) {
            for r in reads {
                if self.pending_rows.contains_key(&hash_row(r.table, &r.row)) {
                    return true;
                }
            }
        }
        if let Some((table, row, _)) = m.predicate.as_deref()
            && self.pending_rows.contains_key(&hash_row(*table, row))
        {
            return true;
        }
        // D314 (simp724's Q2 on #1440): a returning member reads its row at apply, so it waits
        // for an undecided share writing that row, as a predicate does: the share's seqno,
        // reserved at its decision, would otherwise land below the member's after its fold.
        if let Reply::Returning(_) = &m.reply
            && let Ok(batch) = m.bytes.batch()
            && batch
                .iter()
                .flatten()
                .any(|mu| self.pending_rows.contains_key(&hash_row(mu.table, mu.row)))
        {
            return true;
        }
        false
    }

    fn track_share_rows(&mut self, batch: BatchRef<'_>, add: bool) {
        for mu in batch.iter().flatten() {
            let h = hash_row(mu.table, mu.row);
            if add {
                *self.pending_rows.entry(h).or_insert(0) += 1;
            } else if let Some(n) = self.pending_rows.get_mut(&h) {
                *n -= 1;
                if *n == 0 {
                    self.pending_rows.remove(&h);
                }
            }
        }
    }

    /// Delivers one member's outcome: a reply, a PREPARED, or the COMMIT decision.
    fn settle(&mut self, mut m: Member, outcome: Result<()>, ctx: &mut ShardContext<'_, ShardMsg>) {
        if m.share_wait != 0 {
            // Logged (or failed): the shares chained behind it may answer (D267).
            self.end_single_wait(m.share_wait, ctx);
            m.share_wait = 0;
        }
        let never_logged = m.ticket.is_none() && m.durability != Durability::None;
        if m.failed.is_some() {
            // Not applied: its reservation is free again.
            self.release_room(m.reserved);
            m.reserved = 0;
        }
        let result: Result<CommitInfo> = match (m.failed.take(), outcome) {
            (Some(e), _) => Err(e),
            (None, Err(e)) => Err(e),
            (None, Ok(())) => Ok(CommitInfo {
                seqno: m.seqno,
                durability: m.durability,
            }),
        };
        match m.kind {
            MemberKind::Single => {
                let now = ctx.now_nanos();
                let in_flight = now.saturating_sub(m.submitted_at);
                let metrics = &self.shared.metrics[usize::from(self.id.0)];
                metrics.count_inflight(inflight_in_window(in_flight, now, self.window_start()));
                if result.is_ok() {
                    metrics.record(m.durability, in_flight);
                }
                let batch = match std::mem::replace(&mut m.bytes, Bytes::Streams(Vec::new())) {
                    Bytes::Own(b) => Some(b),
                    _ => None,
                };
                m.reply.resolve_returning(result, batch);
            }
            MemberKind::Prepare { coordinator, .. } => {
                if let Err(e) = &result {
                    trace!("shard {} prepare {} failed: {e}", self.id.0, m.seqno);
                }
                let error = result.as_ref().err().map(prepare_error_of);
                let mut parked = None;
                if error.is_some() {
                    if let Some(mut share) = self.prepared.remove(&m.seqno) {
                        if share.tracked {
                            self.track_share_rows(share.bytes.batch(), false);
                            self.track_share_reads(&share.reads, false);
                        }
                        self.release_room(share.reserved);
                        if m.voted {
                            // D279: its coordinator may have decided commit, and a partly
                            // written record may hold the PREPARE, so the log keeps it
                            // undecided. The shard is poisoned; the next open decides it by
                            // its COMMIT, all or nothing. A parked decision finds the share
                            // gone and answers not applied.
                            parked = share.parked.take();
                        } else {
                            // A failed prepare's record (if any) is never needed.
                            self.mark_aborted(m.seqno);
                        }
                    }
                } else if let Some(share) = self.prepared.get_mut(&m.seqno) {
                    share.settled = true;
                    parked = share.parked.take();
                }
                if !m.voted {
                    self.send_vote(m.seqno, coordinator, &mut m.voted, error, ctx);
                }
                // Groups settle in order, and members in their group's order, so parked
                // decisions run in seqno order.
                if let Some(p) = parked {
                    self.on_decide(
                        m.seqno,
                        p.commit,
                        p.at,
                        p.coordinator,
                        p.priority,
                        p.last,
                        ctx,
                    );
                }
            }
            MemberKind::CommitRecord {
                range_drop: true, ..
            } => {
                // The engine releases the seqno once every stream has written it.
                if let Some(reply) = self.range_drops.remove(&m.seqno) {
                    reply.notify(result.map(|_| ()));
                }
            }
            MemberKind::CommitRecord {
                participants,
                apply_seqno,
                external_abort: true,
                ..
            } => self.settle_external_abort(
                m.seqno,
                apply_seqno,
                &participants,
                result.map(|_| ()),
                ctx,
            ),
            MemberKind::CommitRecord {
                participants,
                apply_seqno,
                external_abort: false,
                ..
            } => {
                // D286: a Buffered commit's `Decide`s went out at its decision.
                if self.coord.get(&m.seqno).is_some_and(|c| c.decide_sent) {
                    self.settle_early_decision(m.seqno, result, never_logged, ctx);
                    return;
                }
                // The decision stands once the record is written (a failed sync only means
                // the caller cannot be promised durability); a record that was never logged
                // decides abort, since recovery could never find it.
                let commit = match (&result, never_logged) {
                    (Ok(_), _) => true,
                    (Err(_), true) => false,
                    (Err(_), false) => true,
                };
                let mut completion = None;
                // Without its entry no `Completion` is made and nobody would release the
                // seqno: every later commit's visibility would stall (perf287's note 1 on
                // D278). Entries leave only in `on_applied`, after every `Decide`.
                debug_assert!(
                    self.coord.contains_key(&m.seqno),
                    "a DECISION for {} settled with no coordinator entry",
                    m.seqno
                );
                if let Some(c) = self.coord.get_mut(&m.seqno) {
                    c.committing = commit;
                    if let Err(e) = result {
                        c.failed = Some(e);
                    }
                    // The answer moves to the participants: the last to apply gives it
                    // (D278). A written DECISION whose sync failed is committed, but answered
                    // with that error, as before.
                    if commit && let Some(reply) = c.reply.take() {
                        let done = Arc::new(Completion {
                            remaining: AtomicU32::new(
                                u32::try_from(participants.len()).expect("few participants"),
                            ),
                            apply_seqno,
                            coordinator: self.id,
                            done: Mutex::new(Some(Done {
                                reply,
                                durability: c.durability,
                                submitted_at: c.submitted_at,
                                failed: c.failed.take(),
                            })),
                        });
                        c.completion = Some(Arc::clone(&done));
                        completion = Some(done);
                    }
                }
                if !commit {
                    self.mark_aborted(m.seqno);
                }
                let priority = self.coord.get(&m.seqno).map_or((0, 0), |c| c.priority);
                for &p in participants.iter() {
                    self.send(
                        p,
                        ShardMsg::Decide {
                            seqno: m.seqno,
                            commit,
                            apply_seqno,
                            commit_ts: m.commit_ts,
                            coordinator: self.id,
                            priority,
                            last: true,
                            participants: commit.then(|| Arc::clone(&participants)),
                            completion: completion.clone(),
                        },
                        ctx,
                    );
                }
            }
        }
    }

    /// Sends a message to `shard`, handling our own inline.
    fn send(&mut self, shard: ShardId, msg: ShardMsg, ctx: &mut ShardContext<'_, ShardMsg>) {
        #[cfg(feature = "test-hooks")]
        if matches!(msg, ShardMsg::Decide { commit: false, .. }) {
            self.shared.metrics[usize::from(self.id.0)]
                .hooks
                .abort_decides
                .fetch_add(1, Ordering::Relaxed);
        }
        #[cfg(feature = "test-hooks")]
        if shard != self.id
            && matches!(msg, ShardMsg::Decide { commit: true, .. })
            && self.shared.hooks.faults.on(crate::Fault::HoldDecides)
        {
            self.shared
                .hooks
                .held_decides
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((shard, msg));
            return;
        }
        if shard == self.id {
            self.handle_msg(msg, ctx);
        } else if let Err(pigeonhole_runtime::Error::Closed) = ctx.submitter(shard).submit(msg) {
            // The peer is gone (shutdown): nothing more can happen for that commit.
        }
    }

    // ---- two-phase commit ----

    fn start_coordination(&mut self, req: CoordinateReq, ctx: &mut ShardContext<'_, ShardMsg>) {
        if self.closing || self.poisoned {
            // A retry ending here runs no further two-phase attempt: commits refused behind
            // it at its earlier participants (this shard among them) stop waiting (D249,
            // #772).
            if !req.prev_shards.is_empty() {
                let priority = (req.submitted_at, req.first_seqno);
                for p in &req.prev_shards {
                    self.send(*p, ShardMsg::Released { priority }, ctx);
                }
            }
            req.reply.notify(Err(if self.closing {
                Error::Closed
            } else {
                Error::ShardFailed
            }));
            return;
        }
        let shards: Vec<ShardId> = req.parts.iter().map(|(s, _)| *s).collect();
        // D263: the commit's id is a seqno reserved from `NEXT_SEQNO` but never
        // held or applied (nothing is ever written at it, so a snapshot may pass it at once).
        // It stays unique for the database's life as D26's seqno id did: recovery raises
        // `next_seqno` above every replayed PREPARE's. The seqno the commit applies at, and
        // its timestamp, are picked at the decision (`decide_commit`).
        let seqno = self.shared.clock.reserve_id(&self.shared.shm);
        let priority = (
            req.submitted_at,
            if req.first_seqno == 0 {
                seqno
            } else {
                req.first_seqno
            },
        );
        trace!(
            "shard {} coordinates {seqno} {priority:?} over {shards:?} routed with map v{}",
            self.id.0, req.map_version
        );
        self.coord.insert(
            seqno,
            Coord {
                external: req.external.clone(),
                awaiting: false,
                participants: req.parts.len(),
                durability: req.durability,
                reply: Some(req.reply),
                submitted_at: req.submitted_at,
                prepared: 0,
                applied: 0,
                failed: None,
                decided: false,
                committing: false,
                not_applied: false,
                shards: shards.clone(),
                // Kept for a retry: a participant may refuse with `Moved`, `Room` or
                // `PendingOverlap`.
                parts: req.parts.clone(),
                validate: req.validate.clone(),
                map_version: req.map_version,
                refused: None,
                // Picked at the decision (`decide_commit`, D263, D271).
                commit_ts: 0,
                apply_seqno: 0,
                completion: None,
                epoch: self.shared.tablet_epoch.load(Ordering::Acquire),
                priority,
                gives_up: false,
                attempt: req.attempts + 1,
                decide_sent: false,
                decision_settled: false,
            },
        );
        // A retry that left a shard of its last attempt behind tells it, so commits waiting
        // there behind this one stop waiting (D249).
        for p in &req.prev_shards {
            if !shards.contains(p) {
                self.send(*p, ShardMsg::Released { priority }, ctx);
            }
        }
        for (shard, bytes) in req.parts {
            let share = PrepareReq {
                map_version: req.map_version,
                seqno,
                coordinator: self.id,
                bytes,
                durability: req.durability,
                validate: req.validate.clone(),
                participants: shards.clone(),
                priority,
                submitted_at: req.submitted_at,
            };
            let msg = match &req.external {
                None => ShardMsg::Prepare(share),
                Some(ext) => ShardMsg::PrepareExternal(Box::new((share, Arc::clone(ext)))),
            };
            #[cfg(feature = "test-hooks")]
            if shard != self.id && self.shared.hooks.faults.on(crate::Fault::HoldPrepares) {
                self.shared
                    .hooks
                    .held_prepares
                    .lock()
                    .unwrap()
                    .push((shard, msg));
                continue;
            }
            if shard == self.id {
                self.handle_msg(msg, ctx);
            } else if ctx.submitter(shard).submit(msg).is_err() {
                self.on_prepared(seqno, shard, Some(PrepareError::Closed), ctx);
            }
        }
    }

    /// Answers a PREPARE member's coordinator, once: `voted` is the member's flag (D279).
    /// The coordinator decides once every participant answered, so a second answer would
    /// be counted against another participant's.
    fn send_vote(
        &mut self,
        seqno: Seqno,
        coordinator: ShardId,
        voted: &mut bool,
        error: Option<PrepareError>,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        debug_assert!(!*voted, "shard {}: a second vote for {seqno}", self.id.0);
        *voted = true;
        self.send(
            coordinator,
            ShardMsg::Prepared {
                seqno,
                from: self.id,
                error,
            },
            ctx,
        );
    }

    /// An external PREPARE's record body (D329): `xid`, the streams of the `participants`,
    /// the reads this shard owns (as [`conflicts`](Self::conflicts) filters them, so the
    /// logged reads are the ones it validates), and the batch. Built at the member's
    /// admission, with the tablet map the group's validation routes by: at the message's
    /// arrival that map may not have a new table or a moved tablet yet, and the record would
    /// lose the reads its reopen holds (#2000).
    fn external_share(
        &self,
        xid: &[u8],
        participants: &[ShardId],
        validate: Option<&Validate>,
        batch: BatchRef<'_>,
    ) -> Result<Vec<u8>> {
        use pigeonhole_format::wal::{ExternalRead, ExternalShare};
        let streams: Vec<StreamId> = participants
            .iter()
            .map(|s| StreamId(u32::from(s.0)))
            .collect();
        let reads: Vec<ExternalRead<'_>> = validate
            .into_iter()
            .flat_map(|v| v.reads.iter())
            .filter(|r| {
                self.tablets
                    .route(r.table, &r.row)
                    .is_some_and(|(_, shard)| shard == self.id)
            })
            .map(|r| ExternalRead {
                table: r.table,
                family: r.family,
                row: &r.row,
                qualifier: r.qualifier.as_deref(),
            })
            .collect();
        let mut body = Vec::new();
        ExternalShare::encode(xid, &streams, reads.into_iter(), Some(batch), &mut body)?;
        Ok(body)
    }

    /// A participant's share, with its external transaction (D329) when it is one.
    fn on_prepare(
        &mut self,
        req: PrepareReq,
        external: Option<Arc<ExternalReq>>,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        if self.closing || self.poisoned {
            let error = Some(if self.closing {
                PrepareError::Closed
            } else {
                PrepareError::Io
            });
            self.send(
                req.coordinator,
                ShardMsg::Prepared {
                    seqno: req.seqno,
                    from: self.id,
                    error,
                },
                ctx,
            );
            return;
        }
        self.prepared.insert(
            req.seqno,
            PreparedShare {
                external,
                bytes: Arc::clone(&req.bytes),
                // A lower bound set at admission; the decision's timestamp lands later.
                commit_ts: 0,
                reserved: 0,
                tracked: false,
                reads: Vec::new(),
                read_tablets: Vec::new(),
                participants: req.participants,
                priority: req.priority,
                submitted_at: req.submitted_at,
                settled: false,
                parked: None,
                feed_end: None,
            },
        );
        self.pending.push(Member {
            // An external share's record body is built at its admission (`run_group`).
            kind: MemberKind::Prepare {
                coordinator: req.coordinator,
                external: None,
            },
            durability: req.durability,
            seqno: req.seqno,
            // A PREPARE carries no timestamp (D263): the decision picks it.
            commit_ts: 0,
            bytes: Bytes::Shared(req.bytes),
            reply: Reply::None,
            submitted_at: 0,
            validate: req.validate,
            predicate: None,
            ticket: None,
            failed: None,
            reserved: 0,
            map_version: req.map_version,
            retry: None,
            room_since: 0,
            decoded: 0,
            share_wait: 0,
            rank: 0,
            voted: false,
        });
    }

    /// D263, D271: the decision's seqno and timestamp, from the one allocator: the timestamp
    /// strictly above every default timestamp handed out before it, on any shard, and the
    /// allocator's flag puts every later one strictly above it. The allocator holds the
    /// seqno from readers until the last participant applied (D278), or the coordinator
    /// releases it after an abort (`on_applied`).
    fn decide_commit(&mut self) -> (Seqno, Timestamp) {
        let now = self.shared.clock_vfs.now_micros();
        let (apply_seqno, commit_ts) = self.shared.clock.reserve_decision(now, &self.shared.shm);
        self.note_stamped(commit_ts);
        (apply_seqno, commit_ts)
    }

    fn on_prepared(
        &mut self,
        seqno: Seqno,
        from: ShardId,
        error: Option<PrepareError>,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        trace!(
            "shard {} on_prepared {seqno} from {} {error:?}",
            self.id.0, from.0
        );
        let gave_up = self.close_gave_up();
        let Some(c) = self.coord.get_mut(&seqno) else {
            return;
        };
        // Each participant answers once, and the decision waits for every answer, so no
        // answer arrives after it. A late answer came only after a wound decided the attempt
        // early, which went with D271 (#724 area 7).
        debug_assert!(
            !c.decided,
            "a Prepared answer for {seqno} after its decision"
        );
        match error {
            Some(PrepareError::Moved) => RetryWait::note(&mut c.refused, RetryWait::Tablets),
            // Not timestamp refusals: the retry waits for that participant's wake. Only the
            // first such participant is waited on: another one may refuse the retry again,
            // which then waits for that one (bounded by D241).
            Some(PrepareError::Room(generation)) => {
                RetryWait::note(&mut c.refused, RetryWait::Room { from, generation })
            }
            Some(PrepareError::PendingOverlap) => {
                RetryWait::note(&mut c.refused, RetryWait::Overlap { from });
            }
            Some(e) if c.failed.is_none() => c.failed = Some(e.into()),
            Some(_) => {}
            None => {}
        }
        c.prepared += 1;
        if c.prepared < c.participants {
            return;
        }
        c.decided = true;
        let cross = &self.shared.metrics[usize::from(self.id.0)].cross;
        cross.rounds.fetch_add(1, Ordering::Relaxed);
        if c.refused.is_some() {
            cross.refused_rounds.fetch_add(1, Ordering::Relaxed);
        }
        if gave_up && c.failed.is_none() && c.refused.is_none() && c.external.is_some() {
            // An external transaction whose every share logged its PREPARE (D329), as the
            // close gives up: it is in doubt, and the next open finds it so. An abort here
            // would write no type 6 (the instance is going), so the caller would hear `Closed`
            // for a share that comes back in doubt (perf2's S4 on #2000). The caller hears
            // `OutcomeUnknown` instead, and decides it after the reopen; nothing is sent, and
            // the coordination ends here.
            if let Some(reply) = c.reply.take() {
                reply.notify(Err(Error::OutcomeUnknown));
            }
            self.coord.remove(&seqno);
            return;
        }
        if gave_up && c.failed.is_none() {
            // The close gave up (a shard died) or reported: decide abort, so a commit whose
            // caller hears `Closed` from such a close is never committed (no COMMIT record is
            // logged after the close stopped waiting for it).
            c.failed = Some(Error::Closed);
        }
        if c.failed.is_some() || c.refused.is_some() {
            // Whether it retries is decided now, with the abort (D249): the `Decide` tells
            // the participants whether this was its last attempt, and the retry (once every
            // participant has answered, `on_applied`) follows the same decision.
            let waited = ctx.now_nanos().saturating_sub(c.submitted_at);
            // An external round (D329) never retries: a retry runs as a plain commit
            // (`retry`), which would commit it without its decision. Refused, it gives up,
            // and its caller hears `Busy` and prepares again (found by the model-check
            // harness: a refused external prepare committed on its retry).
            c.gives_up = c.failed.is_none()
                && (c.external.is_some()
                    || refusal_gives_up(waited, self.shared.write_stall_timeout_nanos));
            let last = c.failed.is_some() || c.gives_up;
            let priority = c.priority;
            let shards = c.shards.clone();
            self.mark_aborted(seqno);
            for p in shards {
                self.send(
                    p,
                    ShardMsg::Decide {
                        seqno,
                        commit: false,
                        apply_seqno: 0,
                        commit_ts: 0,
                        coordinator: self.id,
                        priority,
                        last,
                        participants: None,
                        completion: None,
                    },
                    ctx,
                );
            }
            return;
        }
        // An external transaction (D329): every share is prepared and logged, so the caller
        // hears so, and the decision waits for `Engine::decide` (`on_external_decide`).
        if let Some(ext) = &c.external {
            c.awaiting = true;
            self.shared.metrics[usize::from(self.id.0)]
                .external_prepares
                .fetch_add(1, Ordering::Relaxed);
            #[cfg(feature = "test-hooks")]
            self.shared
                .hooks
                .sites
                .run(crate::engine::hooks::HookSite::ExternalInstall);
            self.shared.external.install(
                &ext.xid,
                ExternalEntry {
                    id: seqno,
                    coordinator: self.id,
                    prepared_at: ctx.now_nanos(),
                    bytes: c
                        .parts
                        .iter()
                        .map(|(_, b)| b.batch().as_bytes().len() as u64)
                        .sum(),
                },
            );
            // ICR 0149: feeds that include prepares deliver it now, in doubt; it moves no
            // seqno. After the install, which a feed reader looks for (simp724 on #2337).
            if let Some(feed) = &self.shared.feed {
                feed.note_prepare_logged();
            }
            let info = CommitInfo {
                seqno,
                durability: c.durability,
            };
            if let Some(reply) = c.reply.take() {
                reply.notify(Ok(info.into()));
            }
            return;
        }
        self.commit_round(seqno, ctx);
    }

    /// `Engine::decide` (D329): the external commit `id`, awaiting its decision here, is
    /// committed (its DECISION logged as any cross-shard commit's, and `reply` answers once
    /// applied) or aborted (`abort_external`). Its registry entry goes now: a later decide of
    /// the same xid answers `NotFound`, which the engine reports as "not in doubt".
    fn on_external_decide(
        &mut self,
        id: Seqno,
        commit: bool,
        reply: Notifier<Result<Settled>>,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        let Some(c) = self.coord.get_mut(&id).filter(|c| c.awaiting) else {
            reply.notify(Ok(CommitInfo {
                seqno: 0,
                durability: Durability::None,
            }
            .into()));
            return;
        };
        c.awaiting = false;
        // The xid leaves the registry now, before its decision's record is written: a second
        // `decide` from here answers "not in doubt" (`None`) while the record is unwritten, a
        // window of this one message's group. If the record then fails, the shard dies
        // (`settle_external_abort`, a failed decision's group), so no process goes on with a
        // share that `decide` can't reach; the next open finds it in doubt or decided from
        // what reached the disk (perf2's S1 on #2000).
        if let Some(ext) = &c.external {
            self.shared.external.remove(&ext.xid);
        }
        let c = self.coord.get_mut(&id).expect("present");
        c.reply = Some(reply);
        let m = &self.shared.metrics[usize::from(self.id.0)];
        if commit {
            m.external_commits.fetch_add(1, Ordering::Relaxed);
        } else {
            m.external_aborts.fetch_add(1, Ordering::Relaxed);
        }
        if commit {
            self.commit_round(id, ctx);
        } else {
            self.abort_external(id, ctx);
        }
    }

    /// Aborts the external commit `id` (D329): its External Abort record (type 6) is logged
    /// on this stream at a seqno of its own (ICR 0140's E1), then its participants drop their
    /// shares (`Decide { commit: false }`), and the decide's reply answers.
    fn abort_external(&mut self, id: Seqno, ctx: &mut ShardContext<'_, ShardMsg>) {
        let c = self.coord.get_mut(&id).expect("present");
        c.decided = true;
        // Not a failure the caller hears: the abort is its own decision. No retry follows,
        // and the `Coord` goes once every participant answered (`on_applied`).
        c.failed = Some(Error::Conflict);
        let durability = c.durability;
        let shards = c.shards.clone();
        let xid = c.external.as_ref().map(|e| Arc::clone(&e.xid));
        let streams: Vec<StreamId> = shards.iter().map(|s| StreamId(u32::from(s.0))).collect();
        let mut body = Vec::new();
        let encoded = xid
            .ok_or(Error::Corruption(
                "an external abort without its xid".into(),
            ))
            .and_then(|xid| {
                pigeonhole_format::wal::ExternalShare::encode(
                    &xid,
                    &streams,
                    std::iter::empty(),
                    None,
                    &mut body,
                )
                .map_err(Error::from)
            });
        if let Err(e) = encoded {
            // Unreachable for an xid its prepare encoded; the caller hears it, and the
            // shares stay prepared (a reopen finds them in doubt).
            if let Some(reply) = self.coord.get_mut(&id).and_then(|c| c.reply.take()) {
                reply.notify(Err(e));
            }
            return;
        }
        // The abort's own seqno (ICR 0140's E1): held from here until its record is written,
        // so a reader's frontier passes it only then, and released with nothing applied.
        let (abort_seqno, commit_ts) = self.decide_commit();
        self.pending.push(Member {
            kind: MemberKind::CommitRecord {
                participants: shards.into(),
                apply_seqno: abort_seqno,
                external_abort: true,
                range_drop: false,
            },
            durability,
            seqno: id,
            commit_ts,
            bytes: Bytes::Streams(body),
            reply: Reply::None,
            submitted_at: 0,
            validate: None,
            predicate: None,
            ticket: None,
            failed: None,
            reserved: 0,
            map_version: 0,
            retry: None,
            room_since: 0,
            decoded: 0,
            share_wait: 0,
            rank: 0,
            voted: false,
        });
        let _ = ctx.submitter(self.id).submit(ShardMsg::Kick);
    }

    /// Queues a Range Drop's record (D331) at `seqno`, synced; `reply` hears once it's
    /// written. Nothing applies at the seqno: the engine holds it from readers and releases
    /// it once every stream has the record.
    fn log_range_drop(
        &mut self,
        seqno: Seqno,
        range: Vec<u8>,
        reply: Notifier<Result<()>>,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        if self.closing {
            reply.notify(Err(Error::Closed));
            return;
        }
        self.range_drops.insert(seqno, reply);
        self.pending.push(Member {
            kind: MemberKind::CommitRecord {
                participants: vec![self.id].into(),
                apply_seqno: seqno,
                external_abort: false,
                range_drop: true,
            },
            durability: Durability::Sync,
            seqno,
            commit_ts: 0,
            bytes: Bytes::Streams(range),
            reply: Reply::None,
            submitted_at: 0,
            validate: None,
            predicate: None,
            ticket: None,
            failed: None,
            reserved: 0,
            map_version: 0,
            retry: None,
            room_since: 0,
            decoded: 0,
            share_wait: 0,
            rank: 0,
            voted: false,
        });
        let _ = ctx.submitter(self.id).submit(ShardMsg::Kick);
    }

    /// An External Abort's record settled (D329): its seqno is released with nothing
    /// applied, the participants drop their shares, and the decide answers. A record that
    /// failed to write is the decide's error, the shares still prepared: a reopen finds them
    /// in doubt, and the caller decides again.
    fn settle_external_abort(
        &mut self,
        id: Seqno,
        abort_seqno: Seqno,
        participants: &Holders,
        result: Result<()>,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        self.shared.clock.release(abort_seqno, &self.shared.shm);
        // As every release site does (`complete`, `finish_applied`): a commit right behind
        // the abort waits for this seqno to pass, and on an idle database nothing else
        // would wake it (perf2's M2 on #2000; E1's condition 3).
        self.shared.wake_visible();
        let Some(c) = self.coord.get_mut(&id) else {
            return;
        };
        let reply = c.reply.take();
        let info = CommitInfo {
            seqno: id,
            durability: c.durability,
        };
        let priority = c.priority;
        if let Err(e) = result {
            // The type 6's fate is unknown and the registry entry is gone: treat it as a
            // failed group's write, a shard's death (perf2's S1 on #2000). The close is
            // unclean, and the next open finds the share in doubt or aborted from what
            // reached the disk; a retried `decide` in this process gets `Closed`.
            self.poison(crate::health::FailureCause::Io);
            self.shared.shard_died();
            if let Some(reply) = reply {
                reply.notify(Err(e));
            }
            return;
        }
        self.mark_aborted(id);
        for &p in participants.iter() {
            self.send(
                p,
                ShardMsg::Decide {
                    seqno: id,
                    commit: false,
                    apply_seqno: 0,
                    commit_ts: 0,
                    coordinator: self.id,
                    priority,
                    last: true,
                    participants: None,
                    completion: None,
                },
                ctx,
            );
        }
        if let Some(reply) = reply {
            reply.notify(Ok(info.into()));
        }
    }

    /// Commits a cross-shard commit every participant prepared (`seqno` is its id): the
    /// decision's seqno and timestamp, then its DECISION record, whose settle sends the
    /// `Decide`s (D263, D278).
    fn commit_round(&mut self, seqno: Seqno, ctx: &mut ShardContext<'_, ShardMsg>) {
        let c = self.coord.get_mut(&seqno).expect("present");
        c.committing = true;
        let reads = c.validate.as_ref().is_some_and(|v| !v.reads.is_empty());
        self.shared.metrics[usize::from(self.id.0)]
            .cross
            .max_attempts[usize::from(reads)]
        .fetch_max(u64::from(c.attempt), Ordering::Relaxed);
        let streams: Vec<StreamId> = c.shards.iter().map(|s| StreamId(u32::from(s.0))).collect();
        let (durability, shards) = (c.durability, c.shards.clone());
        let (apply_seqno, commit_ts) = self.decide_commit();
        let c = self.coord.get_mut(&seqno).expect("present");
        c.apply_seqno = apply_seqno;
        c.commit_ts = commit_ts;
        let mut encoded = Vec::new();
        if let Err(e) = StreamList::encode(&streams, &mut encoded) {
            c.failed = Some(e.into());
            c.committing = false;
            let priority = c.priority;
            self.mark_aborted(seqno);
            for p in shards {
                self.send(
                    p,
                    ShardMsg::Decide {
                        seqno,
                        commit: false,
                        apply_seqno: 0,
                        commit_ts: 0,
                        coordinator: self.id,
                        priority,
                        last: true,
                        participants: None,
                        completion: None,
                    },
                    ctx,
                );
            }
            return;
        }
        let holders: Holders = shards.into();
        if durability == Durability::Buffered {
            self.decide_early(seqno, apply_seqno, commit_ts, &holders, ctx);
        }
        self.pending.push(Member {
            kind: MemberKind::CommitRecord {
                participants: holders,
                apply_seqno,
                external_abort: false,
                range_drop: false,
            },
            durability,
            seqno,
            commit_ts,
            bytes: Bytes::Streams(encoded),
            reply: Reply::None,
            submitted_at: 0,
            validate: None,
            predicate: None,
            ticket: None,
            failed: None,
            reserved: 0,
            map_version: 0,
            retry: None,
            room_since: 0,
            decoded: 0,
            share_wait: 0,
            rank: 0,
            voted: false,
        });
        let _ = ctx.submitter(self.id).submit(ShardMsg::Kick);
    }

    /// D286: a Buffered commit decision is sent to the participants at once, before its
    /// DECISION is written. Its `Completion` counts the DECISION as one more count-down, so
    /// the seqno stays held (`CROSS_HELD`) and the client unanswered until the record is
    /// written (`settle_early_decision`) and every share is applied, whichever is last: a
    /// commit visible or answered always has its DECISION in the file, as before.
    fn decide_early(
        &mut self,
        seqno: Seqno,
        apply_seqno: Seqno,
        commit_ts: Timestamp,
        holders: &Holders,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        let Some(c) = self.coord.get_mut(&seqno) else {
            return;
        };
        let Some(reply) = c.reply.take() else {
            return;
        };
        let done = Arc::new(Completion {
            remaining: AtomicU32::new(u32::try_from(holders.len()).expect("few participants") + 1),
            apply_seqno,
            coordinator: self.id,
            done: Mutex::new(Some(Done {
                reply,
                durability: c.durability,
                submitted_at: c.submitted_at,
                failed: None,
            })),
        });
        c.completion = Some(Arc::clone(&done));
        c.decide_sent = true;
        let priority = c.priority;
        for &p in holders.iter() {
            self.send(
                p,
                ShardMsg::Decide {
                    seqno,
                    commit: true,
                    apply_seqno,
                    commit_ts,
                    coordinator: self.id,
                    priority,
                    last: true,
                    participants: Some(Arc::clone(holders)),
                    completion: Some(Arc::clone(&done)),
                },
                ctx,
            );
        }
    }

    /// D286: the DECISION of a commit whose `Decide`s went out early settled.
    /// - Written (it has a ticket; a failed write after the append included, which commits
    ///   answered in error, as before): it counts down its one, after the group's write and
    ///   view publish, and after a held header's sync (D200). Not at the append: the hold
    ///   must outlast a header that could still keep the record out of the file (perf287).
    /// - Never logged (the coordinator was poisoned before the group admitted it, or an
    ///   earlier member's append failed, `fail_all`): no abort `Decide` after the commit one
    ///   and no `mark_aborted`. The count stays, so the seqno stays held and the commit is
    ///   never visible; the client hears `OutcomeUnknown`, and `finish_applied` treats it as
    ///   a shard's death (the poisoned instance's recovery, D265, ends the hold). On reopen
    ///   no COMMIT is found, so the PREPAREs are dropped, consistent with `OutcomeUnknown`.
    ///   Overlaps released and commits doomed by the early `Decide` (D249, D276) only retry
    ///   against a write that never lands: liveness, not correctness.
    fn settle_early_decision(
        &mut self,
        seqno: Seqno,
        result: Result<CommitInfo>,
        never_logged: bool,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        let Some(c) = self.coord.get_mut(&seqno) else {
            debug_assert!(false, "an early DECISION for {seqno} settled with no entry");
            return;
        };
        c.decision_settled = true;
        let done = c
            .completion
            .clone()
            .expect("an early decision has its completion");
        if never_logged {
            c.not_applied = true;
            if let Err(e) = result
                && c.failed.is_none()
            {
                c.failed = Some(e);
            }
            if let Some(d) = done.take() {
                d.reply.notify(Err(Error::OutcomeUnknown));
            }
            // Both ways a Buffered DECISION goes unlogged (a poison before its group admits
            // it, `fail_all` after another member's append error) have poisoned this shard,
            // so this instance can never release the held seqno: end the store's visibility
            // waits now rather than at the last `Applied`, which a participant parked on a
            // held header may send late (perf287's review of #989). Idempotent. A third
            // never-logged path that leaves the shard healthy would hold the seqno for ever.
            debug_assert!(
                self.poisoned,
                "an early DECISION for {seqno} went unlogged on a healthy shard"
            );
            self.shared.shard_died();
        } else {
            if let Err(e) = result
                && let Some(d) = done
                    .done
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .as_mut()
            {
                d.failed = Some(e);
            }
            if done.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
                self.complete(&done, ctx);
            }
        }
        let all_applied = self
            .coord
            .get(&seqno)
            .is_some_and(|c| c.applied == c.participants);
        if all_applied {
            self.finish_applied(seqno, ctx);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn on_decide(
        &mut self,
        seqno: Seqno,
        commit: bool,
        at: Decided,
        coordinator: ShardId,
        priority: CommitPriority,
        last: bool,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        // D279: a share whose PREPARE voted before its group resolved waits for it, commit or
        // abort alike, so `settle` stays the one place a voted share leaves `prepared`.
        if let Some(share) = self.prepared.get_mut(&seqno)
            && !share.settled
        {
            debug_assert!(share.parked.is_none(), "a second decision for {seqno}");
            #[cfg(feature = "test-hooks")]
            self.shared.metrics[usize::from(self.id.0)]
                .hooks
                .parked_decisions
                .fetch_add(1, Ordering::Relaxed);
            share.parked = Some(Box::new(ParkedDecide {
                commit,
                at,
                coordinator,
                priority,
                last,
            }));
            return;
        }
        // The rows the share writes, if a commit refused here reads (D276).
        let written = if commit && self.overlap_refused.iter().any(|r| r.validate.is_some()) {
            self.prepared
                .get(&seqno)
                .filter(|share| share.tracked)
                .map(|share| {
                    let mut rows: Vec<u64> = share
                        .bytes
                        .batch()
                        .iter()
                        .flatten()
                        .map(|mu| hash_row(mu.table, mu.row))
                        .collect();
                    rows.sort_unstable();
                    rows.dedup();
                    rows
                })
        } else {
            None
        };
        self.decide_share(seqno, commit, at, coordinator, ctx);
        // A commit refused here that reads a row the share wrote, and is now stale, fails
        // instead of retrying (D276): before the release below, which would wake it.
        if let Some(written) = written
            && !self.poisoned
        {
            self.doom_overlaps(priority, &written, ctx);
        }
        // Commits refused here over an overlap may retry now (D249), and a fence this
        // commit set here ends with its last attempt (D267).
        if !self.overlap_refused.is_empty() || !self.reader_fences.is_empty() {
            self.release_overlaps(seqno, priority, commit, last, ctx);
        }
    }

    fn decide_share(
        &mut self,
        seqno: Seqno,
        commit: bool,
        (apply_seqno, commit_ts, holders, completion): Decided,
        coordinator: ShardId,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        // Every decision is answered, even for a share this shard never held or already
        // dropped (a refused or failed PREPARE): the coordinator waits for every participant.
        let mut error = None;
        if self.close_gave_up() {
            // The close reported, or gave up flushing (a shard died): apply nothing more.
            // The share's PREPARE stays in the WAL, and the next open decides it by its
            // COMMIT (D83, D116).
            if let Some(share) = self.prepared.remove(&seqno) {
                if share.tracked {
                    self.track_share_rows(share.bytes.batch(), false);
                    self.track_share_reads(&share.reads, false);
                }
                self.release_room(share.reserved);
            }
            // Answered as not applied: a commit decision then keeps its seqno held at the
            // coordinator (`on_applied`), never visible with only the other shares.
            self.send(
                coordinator,
                ShardMsg::Applied {
                    seqno,
                    from: self.id,
                    error: Some(PrepareError::Closed),
                },
                ctx,
            );
            return;
        }
        if let Some(share) = self.prepared.remove(&seqno) {
            if share.tracked {
                self.track_share_rows(share.bytes.batch(), false);
                self.track_share_reads(&share.reads, false);
            }
            self.release_room(share.reserved);
            // The round occupied this shard from the client's submit to here (D262): count
            // it as the coordinator counts its own span at the reply, decided either way.
            // The coordinator prepares its own share the same way, and its reply span
            // already covers that: it counts nothing here.
            if coordinator != self.id {
                let now = ctx.now_nanos();
                self.shared.metrics[usize::from(self.id.0)].count_inflight(inflight_in_window(
                    now.saturating_sub(share.submitted_at),
                    now,
                    self.window_start(),
                ));
            }
            if commit {
                // The change feed (D310): a PREPARE still unwritten holds the written
                // watermark at the apply seqno, before this share reports applied and
                // `cross_held` lets it go.
                if let Some((end, none)) = share.feed_end
                    && self.wal.as_ref().is_some_and(|w| w.durable() < end)
                {
                    let unwritten = none && self.wal.as_ref().is_some_and(|w| w.written() < end);
                    self.note_feed_unwritten(apply_seqno, end, unwritten, ctx);
                }
                self.refresh_tablets();
                // D263: the share lands at the decision's seqno and timestamp, this
                // shard's last stamp from now on (D271: later ones are above it anyway).
                self.note_stamped(commit_ts);
                let holders = holders.unwrap_or_else(|| Arc::from([self.id]));
                self.share_seqnos
                    .insert(seqno, (apply_seqno, holders, false));
                #[cfg(feature = "test-hooks")]
                let applied = if self
                    .shared
                    .hooks
                    .faults
                    .take(crate::engine::hooks::Fault::NextApply)
                {
                    Err(Error::Busy)
                } else {
                    self.apply(share.bytes.batch(), apply_seqno, commit_ts, 0)
                };
                #[cfg(not(feature = "test-hooks"))]
                let applied = self.apply(share.bytes.batch(), apply_seqno, commit_ts, 0);
                match applied {
                    Ok(()) => {
                        for key in &self.touched_slots {
                            if let Some(slot) = self.memtables.get_mut(key) {
                                slot.active.has_shares = true;
                            }
                        }
                    }
                    Err(e) => {
                        // Possibly half applied: this shard extends nothing further.
                        self.poison(crate::health::FailureCause::Internal);
                        error = Some(prepare_error_of(&e));
                    }
                }
                if self.view_dirty && self.publish_memtables().is_err() {
                    self.poison(crate::health::FailureCause::Internal);
                    error = error.or(Some(PrepareError::Io));
                }
                // Applied and in the published view: count down (D278). The decrement is
                // AcqRel, so the last one sees every other share applied. A share not applied
                // never counts down, and the seqno stays held.
                if error.is_none()
                    && let Some(done) = completion
                    && done.remaining.fetch_sub(1, Ordering::AcqRel) == 1
                {
                    self.complete(&done, ctx);
                }
                if self.freeze(false).is_err() {
                    self.poison(crate::health::FailureCause::Internal);
                }
                self.spawn_flush(ctx);
                // A decided PREPARE at the checkpoint's front waits for its holders' flushes
                // now: ask the ones behind (`await_front`, D266). Nothing else looks until a
                // flush of this shard's own.
                if self.log.front().is_some_and(|f| f.seqno == seqno) {
                    self.advance_checkpoint(ctx);
                }
            } else {
                self.mark_aborted(seqno);
                // Only the front record can let the checkpoint move, and the abort changes
                // only the records of `seqno`: a refused round (a timestamp below the floor,
                // a room wait) otherwise paid a checkpoint pass for nothing, about 500 per
                // shard per second on the AX102's cross-shard row (#763).
                if self.log.front().is_some_and(|f| f.seqno == seqno) {
                    self.advance_checkpoint(ctx);
                }
            }
            // A conditional member deferred behind this share may run now.
            if !self.pending.is_empty() {
                let _ = ctx.submitter(self.id).submit(ShardMsg::Kick);
            }
            self.progress_op(ctx);
        } else if commit {
            // Decided commit, share gone: it was never prepared here (refused) or failed.
            error = Some(PrepareError::Io);
        }
        self.send(
            coordinator,
            ShardMsg::Applied {
                seqno,
                from: self.id,
                error,
            },
            ctx,
        );
    }

    /// Every participant of a commit applied its share, this one last (D278): readers may
    /// see it, and the client hears its outcome, before the coordinator hears `Applied`.
    fn complete(&self, done: &Completion, ctx: &mut ShardContext<'_, ShardMsg>) {
        self.shared
            .clock
            .release(done.apply_seqno, &self.shared.shm);
        self.shared.wake_visible();
        let Some(Done {
            reply,
            durability,
            submitted_at,
            failed,
        }) = done.take()
        else {
            // The coordinator's shard stopped and answered it already.
            return;
        };
        let outcome = match failed {
            Some(e) => Err(e),
            None => {
                let in_flight = ctx.now_nanos().saturating_sub(submitted_at);
                self.shared.metrics[usize::from(done.coordinator.0)].record(durability, in_flight);
                Ok(CommitInfo {
                    seqno: done.apply_seqno,
                    durability,
                })
            }
        };
        reply.notify(outcome.map(Settled::from));
    }

    /// Whether this shard's close has reported, or gave up flushing because a shard died: it
    /// applies no further cross-shard decision.
    fn close_gave_up(&self) -> bool {
        self.close_stage == CloseStage::Reported
            || (self.flush_failed
                && matches!(
                    self.close_stage,
                    CloseStage::Flushing | CloseStage::Checkpointing
                )
                && self.shared.shard_died.load(Ordering::Acquire))
    }

    fn on_applied(
        &mut self,
        seqno: Seqno,
        _from: ShardId,
        error: Option<PrepareError>,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        let Some(c) = self.coord.get_mut(&seqno) else {
            return;
        };
        if error.is_some() && c.committing {
            c.not_applied = true;
        }
        if let Some(e) = error
            && c.failed.is_none()
        {
            c.failed = Some(e.into());
        }
        c.applied += 1;
        trace!(
            "shard {} on_applied {seqno}: {}/{} refused={:?}",
            self.id.0, c.applied, c.participants, c.refused
        );
        if c.applied < c.participants {
            return;
        }
        // D286: every share applied before the early-decided DECISION settled; its settle
        // finishes the commit (`settle_early_decision`).
        if c.decide_sent && !c.decision_settled {
            return;
        }
        self.finish_applied(seqno, ctx);
    }

    /// Every participant answered `Applied` (and, for an early-decided commit, its DECISION
    /// settled, D286): the coordinator's entry goes, and the commit is answered or retried.
    fn finish_applied(&mut self, seqno: Seqno, ctx: &mut ShardContext<'_, ShardMsg>) {
        let mut c = self.coord.remove(&seqno).expect("present");
        // A participant found it doomed while this round ran (D276).
        let doomed = !self.doomed.is_empty() && {
            let before = self.doomed.len();
            self.doomed.retain(|p| *p != c.priority);
            self.doomed.len() < before
        };
        if !self.overlap_released.is_empty()
            && !(c.refused.is_some() && c.failed.is_none() && !c.gives_up && !doomed)
        {
            // It runs no further attempt: an early overlap wake for it is stale (D249).
            self.overlap_released.retain(|(_, p)| *p != c.priority);
        }
        if c.not_applied {
            // Decided to commit, but a share was not applied (its shard's close gave up, or
            // its apply failed): the seqno stays held, so no reader sees the commit half
            // applied in this process, and the next open decides it from the WAL. Held for
            // good, it would stall every later commit's visibility wait and the close's
            // deferred freezes: treat it as a shard's death (visibility ends, waiters get
            // `OutcomeUnknown`, the close gives up flushing and is unclean). A poisoned shard
            // already means the database needs reopening. No participant counted the commit
            // down to zero (D278), so its answer is still here.
            //
            // The death first, then the answer (#1358): a caller that commits again as soon as
            // it hears `OutcomeUnknown` must be refused with `Closed`, never admitted, written
            // and then left undecidable when visibility ends.
            self.shared.shard_died();
            let reply = c.reply.take().or_else(|| {
                c.completion
                    .as_ref()
                    .and_then(|done| done.take())
                    .map(|d| d.reply)
            });
            if let Some(reply) = reply {
                reply.notify(Err(Error::OutcomeUnknown));
            }
            #[cfg(feature = "test-hooks")]
            self.shared
                .hooks
                .sites
                .run(crate::engine::hooks::HookSite::FailedShareAnswered);
            self.try_finish_close(ctx);
            return;
        }
        if c.apply_seqno != 0 && c.completion.is_none() {
            // Reserved, then aborted (its DECISION was never logged, or could not be encoded):
            // nothing of it is anywhere, so readers may pass it. A commit's last participant
            // releases its seqno itself (D278).
            self.shared.clock.release(c.apply_seqno, &self.shared.shm);
            self.shared.wake_visible();
        }
        if c.refused.is_some()
            && c.failed.is_none()
            && let Some(reply) = c.reply.take()
        {
            // A participant was splitting, merging or moving a tablet: the commit was
            // aborted everywhere and runs again once the tablet map has changed, or once the
            // participant that refused it for room or an overlap wakes it. It gives up once
            // it has waited the write-stall timeout (D241).
            #[cfg(feature = "test-hooks")]
            if self.recording() {
                self.shared
                    .hooks
                    .refused
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(seqno);
            }
            if doomed {
                self.fail_doomed(c.submitted_at, c.priority.1, &c.shards, reply, ctx);
                return;
            }
            let waited = ctx.now_nanos().saturating_sub(c.submitted_at);
            // Decided with the abort, so the participants heard the same (D249).
            if c.gives_up {
                trace!("shard {} gives up on {seqno} after {waited} ns", self.id.0);
                reply.notify(Err(Error::Busy));
                self.try_finish_close(ctx);
                return;
            }
            let req = CoordinateReq {
                external: c.external.clone(),
                parts: std::mem::take(&mut c.parts),
                durability: c.durability,
                reply,
                submitted_at: c.submitted_at,
                validate: c.validate.take(),
                map_version: c.map_version,
                epoch: c.epoch,
                first_seqno: c.priority.1,
                prev_shards: c.shards.clone(),
                attempts: c.attempt,
                wait: c.refused,
            };
            // Room reported gone in a later generation than the refusal's, during the abort
            // round: it will not free (D301).
            if let Some(RetryWait::Room { from, generation }) = req.wait
                && self.room_gone[usize::from(from.0)] > generation
            {
                trace!(
                    "shard {} gives up on {seqno}: room gone on {}",
                    self.id.0, from.0
                );
                req.reply.notify(Err(Error::Busy));
                self.try_finish_close(ctx);
                return;
            }
            // A wake that came first (during the abort round) counts: an overlap wake for
            // this commit, or room reported in a later generation than the refusal's.
            let woken = match req.wait {
                Some(RetryWait::Overlap { from }) => {
                    let key = (from, c.priority);
                    let i = self.overlap_released.iter().position(|k| *k == key);
                    i.map(|i| self.overlap_released.swap_remove(i)).is_some()
                }
                Some(RetryWait::Room { from, generation }) => {
                    self.room_freed[usize::from(from.0)] > generation
                }
                _ => false,
            };
            if woken {
                let mut req = req;
                req.wait = None;
                self.retry(req, ctx);
            } else if req.wait == Some(RetryWait::Tablets) {
                self.retries.push(req);
                self.run_retries(ctx);
            } else {
                // Not in a loop while a flush frees room: each attempt logs a PREPARE.
                self.retries.push(req);
                self.arm_tablet_timer(ctx);
            }
            self.try_finish_close(ctx);
            return;
        }
        let now = ctx.now_nanos();
        let in_flight = now.saturating_sub(c.submitted_at);
        let metrics = &self.shared.metrics[usize::from(self.id.0)];
        metrics.count_inflight(inflight_in_window(in_flight, now, self.window_start()));
        if c.completion.is_some() {
            // The last participant to apply answered it (D278).
            self.try_finish_close(ctx);
            return;
        }
        let outcome = match c.failed.take() {
            Some(e) => Err(e),
            None => {
                metrics.record(c.durability, in_flight);
                Ok(CommitInfo {
                    seqno: c.apply_seqno,
                    durability: c.durability,
                })
            }
        };
        if let Some(reply) = c.reply.take() {
            reply.notify(outcome.map(Settled::from));
        }
        self.try_finish_close(ctx);
    }

    // ---- checkpoints ----

    /// Whether the checkpoint may not pass `l` yet. Slots are checked against the catalog's
    /// flushed seqnos, not this shard's: after a move or a reopen a slot's records may sit
    /// in this stream while another shard owns and flushes it. A slot whose tablet is gone
    /// (its table dropped, or retired by a split or merge once everything in it was flushed)
    /// needs nothing.
    ///
    /// A cross-shard commit's records are needed until every share is in SSTs (D24): replay
    /// applies a commit only with all of them. Since D266 that is read off the holders'
    /// flushed-through seqnos, not reported share by share: a PREPARE is unneeded once its
    /// own slots are flushed through the share's seqno and every other holder's
    /// flushed-through seqno has passed it, a COMMIT once every other holder's has. The
    /// coordinator's own share is its own PREPARE's, which precedes its COMMIT in this log.
    fn needed(&self, catalog: Option<&Catalog>, l: &Logged) -> bool {
        let unflushed = |slots: &[(TabletId, FamilyId)], seqno: Seqno| {
            slots.iter().any(|s| !self.slot_flushed(catalog, s, seqno))
        };
        match &l.kind {
            LoggedKind::Single { slots } => unflushed(slots, l.seqno),
            LoggedKind::Prepare { slots, .. } => {
                if self.aborted.contains(&l.seqno) {
                    return false;
                }
                // Undecided: needed until the decision.
                let Some((at, holders, replayed)) = self.share_seqnos.get(&l.seqno) else {
                    return true;
                };
                // A share with nothing to flush (a reads-only external one, ICR 0140
                // amendment 1) has no slot to keep it: this shard's own flushed-through stands
                // in, as for a replayed one. Its apply seqno is held until the COMMIT is
                // written (D266), so a sole participant's own PREPARE stays until then
                // (asserted where the COMMIT is logged).
                unflushed(slots, *at)
                    || self.peers_behind(holders, *at).next().is_some()
                    || ((*replayed || slots.is_empty()) && self.own_behind(*at))
            }
            // Never the record that decides a live commit: its own PREPARE precedes it and
            // waits on the same holders (asserted where the COMMIT is logged). A replayed one
            // may have lost that PREPARE to an earlier checkpoint, and waits on its own.
            LoggedKind::Commit {
                holders,
                apply,
                replayed,
            } => match apply {
                Some(at) if !self.aborted.contains(&l.seqno) => {
                    self.peers_behind(holders, *at).next().is_some()
                        || (*replayed && self.own_behind(*at))
                }
                _ => false,
            },
        }
    }

    /// Raises `ckpt_key` to a popped record's change-feed key: the seqno a reader orders it
    /// by (an undecided or aborted PREPARE has none, 0). Out of line, called only with the
    /// feed on (`advance_checkpoint`).
    #[inline(never)]
    fn note_ckpt_key(&mut self, l: &Logged) {
        let key = match &l.kind {
            LoggedKind::Single { .. } => l.seqno,
            LoggedKind::Prepare { .. } => self.share_seqnos.get(&l.seqno).map_or(0, |s| s.0),
            LoggedKind::Commit { apply, .. } => apply.unwrap_or(0),
        };
        self.ckpt_key = self.ckpt_key.max(key);
    }

    /// The other shards among `holders` whose flushed-through seqno is below `seqno` (D266).
    fn peers_behind<'a>(
        &'a self,
        holders: &'a [ShardId],
        seqno: Seqno,
    ) -> impl Iterator<Item = ShardId> + 'a {
        holders.iter().copied().filter(move |&q| {
            q != self.id
                && self
                    .shared
                    .flushed_through
                    .get(usize::from(q.0))
                    .is_none_or(|f| f.0.load(Ordering::Acquire) < seqno)
        })
    }

    /// Whether this shard's own flushed-through seqno is below `seqno`.
    fn own_behind(&self, seqno: Seqno) -> bool {
        self.published_flushed_through() < seqno
    }

    /// The cross record `l`'s seqno and holders, if it is a decided PREPARE or a COMMIT,
    /// and whether it was replayed at open. A live record's own share is its own PREPARE's
    /// slots (a coordinator's precedes its COMMIT in this log). A replayed one's holders are
    /// where the replay put the shares, and a reopen places tablets again: another
    /// participant's share may sit in this shard's memtables, so this shard's own
    /// flushed-through seqno must pass it too.
    fn cross_wait<'a>(&'a self, l: &'a Logged) -> Option<(Seqno, &'a Holders, bool)> {
        match &l.kind {
            LoggedKind::Prepare { .. } => self
                .share_seqnos
                .get(&l.seqno)
                .map(|(at, h, replayed)| (*at, h, *replayed)),
            LoggedKind::Commit {
                holders,
                apply: Some(at),
                replayed,
            } => Some((*at, holders, *replayed)),
            _ => None,
        }
    }

    /// Whether every write to `slot` up to `seqno` is in SSTs, or the slot is gone. With
    /// tablet changes on, `catalog` is the published catalog: after a move or a reopen a
    /// slot's records may sit in this stream while another shard owns and flushes it, and a
    /// tablet retired by a split or merge (or dropped) needs nothing. Otherwise this shard's
    /// own flushed seqnos decide.
    fn slot_flushed(
        &self,
        catalog: Option<&Catalog>,
        s: &(TabletId, FamilyId),
        seqno: Seqno,
    ) -> bool {
        match catalog {
            Some(c) => c.flushed_through(s.0, s.1).is_none_or(|f| f >= seqno),
            None => {
                self.dropped.contains(&s.0) || self.flushed.get(s).copied().unwrap_or(0) >= seqno
            }
        }
    }

    /// The published view when tablet changes are on (see `slot_flushed`), `Err` while still
    /// opening (the catalog is not published yet).
    fn checkpoint_view(&self) -> std::result::Result<Option<Arc<View>>, ()> {
        if !self.tablets_on() {
            return Ok(None);
        }
        let view = self.shared.view.load_full();
        if view.version == 0 {
            Err(())
        } else {
            Ok(Some(view))
        }
    }

    /// Counts a handled `AwaitFlushed` or `FlushedThrough` (test hook).
    #[cfg(feature = "test-hooks")]
    fn count_flushed_msg(&self) {
        self.shared.metrics[usize::from(self.id.0)]
            .hooks
            .flushed_msgs
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Pops the unneeded records from the front of the log, at most
    /// [`CHECKPOINT_POP_BUDGET`] per batch while the shard is open (the rest on the following
    /// batches, #763), and, if the checkpoint moved, submits a `WalCheckpoint` edit (one in
    /// flight at a time).
    fn advance_checkpoint(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        // A read-only open has no stream and commits nothing (ICR 0059).
        if self.shared.no_writes {
            return;
        }
        let Ok(view) = self.checkpoint_view() else {
            return;
        };
        let catalog = view.as_ref().map(|v| &*v.catalog);
        let mut more = false;
        // Tested once, not per record; the key's update is out of line (perf287 on #1316:
        // feed code inlined into a per-record loop costs the feed-off shapes, as on #1297).
        let feed_on = self.shared.feed.is_some();
        while let Some(front) = self.log.front() {
            if self.needed(catalog, front) {
                break;
            }
            if self.checkpoint_pops >= CHECKPOINT_POP_BUDGET && !self.closing {
                more = true;
                // A settle or a flush can free thousands of records at once; popping them
                // all held the turn for milliseconds (#763: 3-5 ms, and the shard's pending
                // watermark with it). The next turn continues from here.
                self.continuations.set(Continuations::CHECKPOINT);
                break;
            }
            self.checkpoint_pops += 1;
            let l = self.log.pop_front().expect("checked");
            if feed_on {
                self.note_ckpt_key(&l);
            }
            self.unindex_front(&l);
            self.checkpoint_candidate = self.checkpoint_candidate.max(l.end);
            match l.kind {
                LoggedKind::Commit { .. } => {
                    self.unlog_cross(l.seqno);
                    self.aborted.remove(&l.seqno);
                }
                LoggedKind::Prepare { .. } => {
                    // A coordinator logs its own PREPARE before its COMMIT, under the same
                    // seqno. A COMMIT still in the log needs no `aborted` entry: one found
                    // incomplete at replay has no seqno (`apply: None`) and is never needed
                    // (#591).
                    self.unlog_cross(l.seqno);
                    self.aborted.remove(&l.seqno);
                }
                LoggedKind::Single { .. } => {
                    self.aborted.remove(&l.seqno);
                }
            }
        }
        if !more {
            self.await_front(ctx);
        }
        if self.log.is_empty() {
            // No record left names a dropped tablet (a table created again gets new ones):
            // `dropped` has nothing more to answer (review 5-6 6.4, #148).
            self.dropped.clear();
            if let Some(end) = self.last_end {
                self.checkpoint_candidate = self.checkpoint_candidate.max(end);
            }
        }
        // Never name bytes the kernel has not seen (a `None` record still in the buffer).
        if let Some(wal) = self.wal.as_ref() {
            self.checkpoint_candidate = self
                .checkpoint_candidate
                .min(wal.written())
                .max(self.checkpoint);
        }
        // A run cut short by the budget submits its edit once it ends: an edit per budget
        // was a manifest commit per 64 records (a flush of 4,000 made about 60, #763).
        if more || self.checkpoint_candidate <= self.checkpoint {
            return;
        }
        // D211: no checkpoint may name a stream whose file creation is not durable. A new
        // stream's file and directory syncs are not waited for at open (D203); a power loss
        // before they finish could take the file's name and leave the checkpoint to the
        // stream the reopen creates afresh, skipping its records (#520). Held back until they
        // finish (a wake retries it); never if they failed (the stream is poisoned).
        if let Some(wal) = self.wal.as_ref() {
            match wal.created_durable() {
                Some(true) => {}
                Some(false) => return,
                None => {
                    if !self.creation_wake {
                        self.creation_wake = true;
                        let submitter = ctx.submitter(self.id).clone();
                        wal.notify_created(Box::new(move || {
                            let _ = submitter.submit(ShardMsg::Created);
                        }));
                    }
                    return;
                }
            }
        }
        if self.checkpoint_inflight {
            self.checkpoint_dirty = true;
            return;
        }
        if self.shared.pager_poisoned.load(Ordering::Acquire) {
            return;
        }
        self.checkpoint_inflight = true;
        self.checkpoint_dirty = false;
        let lsn = self.checkpoint_candidate;
        let key = self.ckpt_key;
        let submitter = ctx.submitter(self.id).clone();
        let stream = StreamId(u32::from(self.id.0));
        debug_assert!(
            self.wal
                .as_ref()
                .is_none_or(|w| w.created_durable() == Some(true)),
            "D211: a checkpoint for stream {} before its creation is durable",
            stream.0
        );
        let req = ManifestReq::edits(vec![Edit::WalCheckpoint { stream, lsn }], move |result| {
            let _ = submitter.submit(ShardMsg::Checkpointed { lsn, key, result });
        });
        manifest::submit(&self.shared, self.id, req);
    }

    fn on_checkpointed(
        &mut self,
        lsn: Lsn,
        key: Seqno,
        result: Result<ManifestVersion>,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        self.checkpoint_inflight = false;
        let failed = result.is_err();
        match result {
            Ok(_) => {
                self.checkpoint_failures = 0;
                if let Some(t) = self.checkpoint_timer.take() {
                    t.cancel();
                }
                self.checkpoint = self.checkpoint.max(lsn);
                // Before the stream's own checkpoint mark: a feed reader that loads the mark
                // then finds a bound at least this new (`Feed::note_checkpoint`).
                if let Some(feed) = &self.shared.feed {
                    feed.note_checkpoint(usize::from(self.id.0), lsn, key);
                }
                if let Some(wal) = self.wal.as_mut()
                    && !self.poisoned
                    && wal.checkpoint(lsn).is_err()
                {
                    self.poison(crate::health::FailureCause::Io);
                }
                self.feed_maintain();
            }
            Err(e) => {
                // Retry at the next checkpoint event, or once a backoff passes.
                trace!("shard {} checkpoint failed: {e}", self.id.0);
                self.checkpoint_dirty = true;
                if self.closing {
                    self.shared.fail_close();
                } else if !self.shared.pager_poisoned.load(Ordering::Acquire) {
                    self.back_off_checkpoint(ctx);
                }
            }
        }
        // A refused checkpoint (a full disk) is not retried at once, which would spin while
        // the disk stays full; the next checkpoint event or the backoff timer retries it.
        if self.checkpoint_dirty && !failed && !self.shared.pager_poisoned.load(Ordering::Acquire) {
            self.checkpoint_dirty = false;
            self.advance_checkpoint(ctx);
        }
        self.try_finish_close(ctx);
    }

    /// A checkpoint was refused (the manifest found no space): retry after the compaction
    /// backoff for as many refusals in a row (1 s doubling to 60 s), so an idle shard
    /// recycles its WAL segments once space is freed, without spinning while it is not.
    fn back_off_checkpoint(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        self.checkpoint_failures = self.checkpoint_failures.saturating_add(1);
        if let Some(t) = self.checkpoint_timer.take() {
            t.cancel();
        }
        let state = TimerState::new();
        self.checkpoint_timer = Some(Arc::clone(&state));
        ctx.spawn(Box::new(ClockTimer::new(
            &self.shared.clock_vfs,
            ctx.now_nanos().saturating_add(backoff_nanos(
                self.shared.compaction_backoff_nanos,
                COMPACTION_BACKOFF_CAP,
                self.checkpoint_failures,
            )),
            state,
            ctx.submitter(self.id).clone(),
            ShardMsg::RetryCheckpoint,
        )));
    }

    // ---- compaction ----

    /// The families of the tablets this shard owns, with their SSTs in `view`.
    fn owned_slots(&self, view: &View) -> Vec<(TabletId, FamilyId)> {
        let mut out = Vec::new();
        self.owned_slots_into(view, &mut out);
        out
    }

    /// [`ShardState::owned_slots`] into `out` (cleared first), reusing its buffer (#499).
    fn owned_slots_into(&self, view: &View, out: &mut Vec<(TabletId, FamilyId)>) {
        out.clear();
        for t in view.tablets.iter() {
            // A tablet being split, merged or moved starts no compaction.
            if t.shard != self.id || self.moving.contains(&t.id) {
                continue;
            }
            out.extend(view.catalog.families_of(t.table).map(|f| (t.id, f)));
        }
    }

    /// Whether the test hooks record history (`Engine::record_history`; never without the
    /// `test-hooks` feature).
    fn recording(&self) -> bool {
        #[cfg(feature = "test-hooks")]
        {
            self.shared.hooks.record.load(Ordering::Acquire)
        }
        #[cfg(not(feature = "test-hooks"))]
        {
            false
        }
    }

    /// The picker for a family compacting by `style`.
    fn picker(&self, style: CompactionStyle) -> &CompactionPicker {
        match style {
            CompactionStyle::Leveled => &self.leveled,
            CompactionStyle::Tiered => &self.tiered,
            CompactionStyle::FifoByTime => &self.fifo,
        }
    }

    /// The change feed's maintenance (D310): ages out retained WAL history and drops the
    /// held blob files the history has passed. Off the commit path; nothing without the
    /// feed.
    fn feed_maintain(&mut self) {
        let Some(feed) = &self.shared.feed else {
            return;
        };
        // A retention hold past its cap lapses first (D331), so this pass trims again.
        feed.enforce_retention_caps();
        if let Some(wal) = self.wal.as_mut()
            && !self.poisoned
        {
            wal.trim_retained(self.shared.clock_vfs.now_micros(), feed.age_micros);
        }
        let stream = usize::from(self.id.0);
        if let Some(marks) = feed.marks(stream) {
            feed.prune_checkpoints(stream, marks.floor());
        }
        crate::feed::release_held(&self.shared, self.id);
    }

    /// Scores the shard's slots, refreshes the stall score (L0 depth only, D119) and starts
    /// the most urgent compaction (or the next step of a full compaction) if none is running.
    fn maintain(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        // No compaction, cleanup or blob GC in a read-only open (ICR 0059, D-e).
        if self.replaying || self.shared.no_writes {
            return;
        }
        self.feed_maintain();
        let view = self.shared.view.load_full();
        let now = self.shared.clock_vfs.now_micros();
        // The write stall's score: the highest L0 depth over its trigger among the slots.
        let mut score = 0.0f64;
        // Slots that need a compaction, most urgent first.
        let mut due: Vec<(f64, (TabletId, FamilyId))> = Vec::new();
        // The earliest future expiry of a FIFO-by-time slot's SST (#232).
        let mut next_expiry: Option<Timestamp> = None;
        // The slot list is the shard's, reused from scan to scan (#499).
        let mut slots = std::mem::take(&mut self.scan_slots);
        let mut levels = std::mem::take(&mut self.scan_levels);
        self.owned_slots_into(&view, &mut slots);
        for &key in &slots {
            let Some((fam, meta)) = slot_family(&view, key) else {
                continue;
            };
            let picker = self.picker(meta.options.compaction);
            fam.levels_meta_into(&mut levels);
            let s = picker.score_at(&levels, now, meta.options.ttl_micros);
            score = score.max(picker.stall_score(&levels));
            if let Some(at) = picker.next_expiry(&levels, meta.options.ttl_micros)
                && at > now
            {
                next_expiry = Some(next_expiry.map_or(at, |e: Timestamp| e.min(at)));
            }
            if s >= 1.0 {
                due.push((s, key));
            }
        }
        self.scan_slots = slots;
        // Keep the buffers, not the SSTs: a dropped SST's metadata is not held until the next
        // scan.
        levels.levels.iter_mut().for_each(Vec::clear);
        self.scan_levels = levels;
        due.sort_by(|a, b| b.0.total_cmp(&a.0));
        let now_nanos = ctx.now_nanos();
        // Backoffs of slots this shard no longer has (a dropped table, a tablet merged away
        // or moved off) go (issue #141).
        if !self.slot_backoff.is_empty() {
            let id = self.id;
            self.slot_backoff.retain(|k, _| {
                view.tablets.entry(k.0).is_some_and(|t| t.shard == id)
                    && view.catalog.family(k.1).is_some()
            });
        }
        // A stall waits for compaction only while some due slot may compact (D119).
        self.due_backing_off = !due.is_empty()
            && due.iter().all(|(_, k)| {
                self.slot_backoff
                    .get(k)
                    .is_some_and(|&(_, until)| until > now_nanos)
            });
        trace!(
            "shard {} maintain: score={score:.2} best={:?} compaction={:?} full_waiters={}",
            self.id.0,
            due.first(),
            self.compaction,
            self.compact_all.len()
        );
        let was_stalled = self.stall.score >= 1.0;
        self.stall.score = score;
        if was_stalled && score < 1.0 {
            self.stall.cancel_timer();
            if !self.pending.is_empty() {
                let _ = ctx.submitter(self.id).submit(ShardMsg::Kick);
            }
        }
        if self.compaction.is_some() || self.closing || self.shared.closing.load(Ordering::Acquire)
        {
            return;
        }
        if self.shared.pager_poisoned.load(Ordering::Acquire) {
            for (_, w, _) in self.compact_all.drain(..) {
                w.notify(Err(poisoned_error()));
            }
            self.full_purged.clear();
            return;
        }
        // An idle FIFO-by-time family drops an SST when it expires, not at its next flush
        // (#232): the compaction retry timer fires then. On a stopped clock that timer gave
        // up and is not armed again until the clock moves (D126, D161).
        if let Some(at) = next_expiry
            && !self
                .backoff_timer
                .as_ref()
                .is_some_and(|(t, _)| t.frozen(now_nanos))
        {
            let wait = at.saturating_sub(now).saturating_mul(1000);
            self.arm_compaction_retry(now_nanos.saturating_add(wait), ctx);
        }
        // Full compactions first (a caller waits), one slot at a time.
        if self.run_full_compactions(&view, now, ctx) {
            return;
        }
        // A slot whose compaction failed is not picked again until its backoff ends (or,
        // on a frozen clock, a flush completes or a group is admitted), so a dead device
        // does not loop, and one bad slot does not stop the others (issues #70, #79, #141).
        // A poisoned shard starts none: it is dead until reopen.
        if self.poisoned {
            return;
        }
        if due.is_empty() && self.cleanups.is_empty() {
            self.start_blob_gc(&view, ctx);
            return;
        }
        let busy = self.busy_snapshot();
        // A queued cleanup takes every other compaction, so writes elsewhere on the shard
        // never starve it (and the merge waiting on it); not while writers stall on L0.
        if self.cleanup_turn && self.stall.since == 0 && !self.cleanups.is_empty() {
            self.start_cleanup(&view, &busy, ctx);
            if self.compaction.is_some() {
                self.cleanup_turn = false;
                return;
            }
        }
        // The earliest end of a quarantine that kept a due slot from being picked.
        let mut quarantined: Option<u64> = None;
        // The most urgent slot the picker finds work in (another one's inputs may be busy,
        // or its compactions keep failing: it waits out its own backoff, issue #141).
        for (_, key) in due {
            if let Some(&(_, until)) = self.slot_backoff.get(&key)
                && until > now_nanos
            {
                quarantined = Some(quarantined.map_or(until, |q: u64| q.min(until)));
                continue;
            }
            let Some((fam, meta)) = slot_family(&view, key) else {
                continue;
            };
            let Some(task) = self.picker(meta.options.compaction).pick(
                key.0,
                key.1,
                &fam.levels_meta(),
                &busy,
                now,
                meta.options.ttl_micros,
            ) else {
                continue;
            };
            if let Err(e) = self.start_compaction(&view, key, task, ctx) {
                trace!("shard {} compaction start failed: {e}", self.id.0);
                self.back_off_compaction(key, ctx);
            }
            self.cleanup_turn = true;
            return;
        }
        // Nothing urgent: rewrite an inherited SST that blocks a merge (#95), or empty blob
        // files that are mostly garbage.
        self.start_cleanup(&view, &busy, ctx);
        if self.compaction.is_none() {
            self.start_blob_gc(&view, ctx);
        }
        // A slot passed over for its backoff is retried when the backoff ends, even if
        // nothing else happens on the shard by then.
        if let Some(until) = quarantined {
            self.arm_compaction_retry(until, ctx);
        }
    }

    /// Runs the queued full compactions (`compact_all`), one slot at a time: starts the next
    /// slot's, or answers the front request once no slot needs one. True when `maintain`
    /// stops here: a compaction started, or a flush has to come first.
    fn run_full_compactions(
        &mut self,
        view: &Arc<View>,
        now: Timestamp,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) -> bool {
        while let Some((filter, _, _)) = self.compact_all.front() {
            if !self.flush_idle() || self.freeze_all_pending || self.starved_all {
                self.spawn_flush(ctx);
                return true;
            }
            let filter = *filter;
            let last = self.shared.picker.max_levels.max(2) - 1;
            let busy = self.busy_snapshot();
            let mut task = None;
            for key in self.owned_slots(view) {
                let Some((fam, meta)) = slot_family(view, key) else {
                    continue;
                };
                if filter.is_some_and(|t| t != meta.table) {
                    continue;
                }
                let Some(tablet) = view.tablets.entry(key.0) else {
                    continue;
                };
                let rewrite = self.tablets_on();
                // A lone SST or a last-level run that may hold purgeable entries is rewritten
                // (#805, #820); its properties are read through the open-SST cache, and only
                // when the cheaper checks miss. A slot this request already rewrote
                // (`full_purged`) is not rewritten again once it is one run at the last level,
                // for any reason (#1313: `plan_full`).
                let rewritten = self.full_purged.contains(&key);
                let purgeable = |sst: &pigeonhole_format::manifest::SstMeta| {
                    compact::may_hold_purgeable(sst, &meta.options, now, || {
                        let (_, open) = fam.find(sst.id)?;
                        let priority =
                            crate::snapshot::SstSet::priority(meta.options.cache_priority);
                        let reader = open.reader(&view.ssts, priority).ok()?;
                        let props = reader.properties();
                        Some(compact::PurgeProps {
                            rows: props.rows,
                            fully_purged: props.fully_purged,
                        })
                    })
                };
                if let Some(mut t) = compact::plan_full(
                    tablet,
                    key.1,
                    &fam.levels_meta(),
                    last,
                    &busy,
                    rewrite,
                    rewritten,
                    self.shared.picker.target_sst_bytes,
                    purgeable,
                ) {
                    if t.kind == pigeonhole_compaction::TaskKind::Rewrite {
                        self.full_purged.insert(key);
                    }
                    self.blob_gc.full(&view.catalog, &mut t);
                    task = Some((key, t));
                    break;
                }
            }
            match task {
                Some((key, task)) => match self.start_compaction(view, key, task, ctx) {
                    Ok(()) => {
                        self.compaction_full = true;
                        return true;
                    }
                    Err(e) => self.finish_full(Err(e)),
                },
                // Every slot is fully compacted. A background failure meanwhile is not this
                // caller's (issue #141): its own failures were reported at once.
                None => self.finish_full(Ok(())),
            }
        }
        false
    }

    /// Answers the front full-compaction request with `result`.
    fn finish_full(&mut self, result: Result<()>) {
        let (_, reply, _) = self.compact_all.pop_front().expect("front");
        self.full_purged.clear();
        reply.notify(result);
    }

    /// The SSTs running compactions hold now.
    fn busy_snapshot(&self) -> Vec<SstId> {
        self.shared
            .busy_ssts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .copied()
            .collect()
    }

    /// Starts a blob GC of a slot that may point into a blob file that is mostly garbage
    /// (issue #33), if there is one and no compaction runs.
    fn start_blob_gc(&mut self, view: &Arc<View>, ctx: &mut ShardContext<'_, ShardMsg>) {
        if self.compaction.is_some() {
            return;
        }
        let now_nanos = ctx.now_nanos();
        let slots: Vec<(TabletId, FamilyId)> = self
            .owned_slots(view)
            .into_iter()
            .filter(|k| {
                view.catalog
                    .family(k.1)
                    .is_some_and(|m| m.merge != MergeKind::Unknown)
                    && !self
                        .slot_backoff
                        .get(k)
                        .is_some_and(|&(_, until)| until > now_nanos)
            })
            .collect();
        let busy = self.busy_snapshot();
        let last = self.shared.picker.max_levels.max(2) - 1;
        let min_garbage = self.shared.picker.target_sst_bytes / 16;
        let Some((key, task)) = self.blob_gc.plan(view, &slots, last, &busy, min_garbage) else {
            return;
        };
        if let Err(e) = self.start_compaction(view, key, task, ctx) {
            trace!("shard {} blob GC start failed: {e}", self.id.0);
            self.back_off_compaction(key, ctx);
        }
    }

    /// Makes sure a `RetryCompaction` fires by `deadline`.
    fn arm_compaction_retry(&mut self, deadline: u64, ctx: &mut ShardContext<'_, ShardMsg>) {
        if let Some((t, at)) = &self.backoff_timer
            && !t.finished()
            && *at <= deadline
        {
            return;
        }
        if let Some((t, _)) = self.backoff_timer.take() {
            t.cancel();
        }
        let state = TimerState::new();
        self.backoff_timer = Some((Arc::clone(&state), deadline));
        ctx.spawn(Box::new(ClockTimer::new(
            &self.shared.clock_vfs,
            deadline,
            state,
            ctx.submitter(self.id).clone(),
            ShardMsg::RetryCompaction,
        )));
    }

    /// A flush completed or a group was admitted. On a frozen clock the backoff timer never
    /// fires, so these events end a compaction backoff (and every slot's quarantine) there
    /// (D126). On a moving clock only the timer does: otherwise under steady writes every
    /// group would restart a compaction that keeps failing (issue #141).
    fn end_backoff_on_event(&mut self, ctx: &ShardContext<'_, ShardMsg>) {
        // The clock is read only with a timer to test: every group and batch end comes here,
        // and an uncontended commit read it twice for nothing (#1206).
        let frozen = self
            .backoff_timer
            .as_ref()
            .is_some_and(|(t, _)| t.frozen(ctx.now_nanos()));
        if frozen {
            self.slot_backoff.clear();
            self.due_backing_off = false;
        }
    }

    /// `key`'s compaction failed (or could not start): no background compaction picks that
    /// slot again until `compaction_backoff_nanos` of its failures in a row pass, or, on a
    /// frozen clock only, a flush completes or a group is admitted (D119, D126; issues #70,
    /// #79, #141). Other slots go on compacting.
    fn back_off_compaction(
        &mut self,
        key: (TabletId, FamilyId),
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        self.shared.metrics[usize::from(self.id.0)]
            .compaction_failures
            .fetch_add(1, Ordering::Relaxed);
        let e = self.slot_backoff.entry(key).or_insert((0, 0));
        e.0 = e.0.saturating_add(1);
        e.1 = ctx.now_nanos().saturating_add(backoff_nanos(
            self.shared.compaction_backoff_nanos,
            COMPACTION_BACKOFF_CAP,
            e.0,
        ));
        let until = e.1;
        self.arm_compaction_retry(until, ctx);
    }

    /// The smallest user timestamp `family` gets from the shares this shard prepared and
    /// holds until the decision: a committed share lands in the memtables under its own,
    /// possibly lower, seqno, so a compaction counts it as above its inputs (D70; issue
    /// #132). Every tablet of the family counts, since routing may change before the
    /// decision; `u64::MAX` when there is none.
    fn prepared_min_ts(&self, family: FamilyId) -> Timestamp {
        let mut min = u64::MAX;
        for share in self.prepared.values() {
            for m in share.bytes.batch().iter() {
                // A share that does not decode fails its apply; it adds nothing.
                if let Ok(m) = m
                    && m.family == family
                {
                    min = min.min(m.ts.unwrap_or(share.commit_ts));
                }
            }
        }
        min
    }

    fn start_compaction(
        &mut self,
        view: &Arc<View>,
        key: (TabletId, FamilyId),
        mut task: pigeonhole_compaction::CompactionTask,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) -> Result<()> {
        let tablet = view
            .tablets
            .entry(key.0)
            .cloned()
            .ok_or_else(|| Error::TableNotFound(format!("tablet {}", key.0.0)))?;
        let fam = view
            .ssts
            .family(key.0, key.1)
            .ok_or_else(|| Error::Corruption("no SSTs".to_owned()))?;
        let meta = view
            .catalog
            .family(key.1)
            .cloned()
            .ok_or_else(|| Error::FamilyNotFound(format!("family {}", key.1.0)))?;
        compact::narrow(&mut task, &tablet, &view.catalog)?;
        trace!(
            "shard {} compaction start {:?}: inputs {:?} -> level {} ({:?})",
            self.id.0, key, task.inputs, task.output_level, task.kind
        );
        // The slot's memtables not yet in SSTs (#805): one whose flush the view holds is in
        // the inputs or the slot's other SSTs, though this shard has not yet handled its
        // `Flushed`. `flushed_roots` matches the current view only; with an older one, every
        // frozen memtable counts. An active memtable sealed `Flushed` is still left out: the
        // seal comes after the view with its SST is published, and `maintain` loads its view
        // afresh, so that view holds the SST.
        let (mem_min_ts, mem_min_seqno) = self.shared.flushed_roots.read(|flushed| {
            let none = HashSet::new();
            let current = self.shared.view.load().version == view.version;
            self.memtables.get(&key).map_or((u64::MAX, None), |slot| {
                slot.unflushed_mins(self.id, if current { flushed } else { &none })
            })
        });
        let mem_min_ts = mem_min_ts.min(self.prepared_min_ts(key.1));
        let now = self.shared.clock_vfs.now_micros();
        let mut gc = compact::gc_policy(
            &self.shared,
            fam,
            &task,
            (mem_min_ts, mem_min_seqno),
            self.prepared.keys().copied(),
            meta.options.kind.is_aggregate(),
            now,
        );
        // A slot whose purge writes kept voiding compacts once without it (#316).
        if self
            .purge_voids
            .get(&key)
            .is_some_and(|n| *n >= PURGE_VOID_LIMIT)
        {
            gc.min_ts_above = 0;
        }
        // A test hook's record: production builds keep none (5-6 6.2), and test builds only
        // while a test records (`Engine::record_history`).
        let record = (self.recording()
            && matches!(
                task.kind,
                pigeonhole_compaction::TaskKind::Rewrite
                    | pigeonhole_compaction::TaskKind::BlobGc { .. }
            ))
        .then(|| CompactionRecord {
            manifest_version: 0,
            table: meta.table,
            tablet: key.0,
            family: key.1,
            bottommost: gc.bottommost,
            snapshots: gc.snapshots.clone(),
            now: gc.now,
            min_ts_above: gc.min_ts_above,
            max_seqno: compact::max_input_seqno(
                fam,
                &task,
                mem_min_seqno,
                self.shared.shm.visible_seqno(),
            ),
            rows: (
                (!tablet.start.is_empty()).then(|| tablet.start.clone()),
                tablet.end.clone(),
            ),
            flush: false,
            versions_purge: false,
            input_seqnos: None,
            install_seqno: Default::default(),
        });
        // Claim the inputs under one lock: a shrink may have claimed one since the plan
        // was made against the busy set (then this round is skipped; `maintain` retries).
        let ids: Vec<SstId> = task
            .inputs
            .iter()
            .flat_map(|(_, ids)| ids.iter().copied())
            .collect();
        {
            let mut busy = self
                .shared
                .busy_ssts
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if ids.iter().any(|id| busy.contains(id)) {
                return Ok(());
            }
            busy.extend(ids.iter().copied());
        }
        // A bottommost purge below `min_ts_above` runs under a guard (#316): a write that
        // could land among its inputs below that bound before it installs voids it.
        let guard = (gc.bottommost
            && gc.min_ts_above > 0
            && !meta.options.kind.is_aggregate()
            && matches!(
                task.kind,
                pigeonhole_compaction::TaskKind::Rewrite
                    | pigeonhole_compaction::TaskKind::BlobGc { .. }
            ))
        .then(|| CompactionGuard {
            family: key.1,
            min_ts_above: gc.min_ts_above,
            max_ts: fam
                .iter()
                .filter(|s| ids.contains(&s.meta.id))
                .map(|s| s.meta.ts_range.1)
                .max()
                .unwrap_or(u64::MAX),
            state: Arc::new(PurgeGuard::new()),
        });
        let work = match CompactionWork::new(
            Arc::clone(&self.shared),
            self.id,
            Arc::clone(view),
            fam,
            meta,
            task,
            gc,
            record,
        ) {
            Ok(mut w) => {
                w.guard = guard.as_ref().map(|g| Arc::clone(&g.state));
                self.compaction_epoch += 1;
                w.epoch = self.compaction_epoch;
                w
            }
            Err(e) => {
                let mut busy = self
                    .shared
                    .busy_ssts
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                for id in &ids {
                    busy.remove(id);
                }
                return Err(e);
            }
        };
        self.compaction = Some(key);
        self.compaction_committing = false;
        self.compaction_guard = guard;
        ctx.spawn(Box::new(work));
        Ok(())
    }

    fn on_compaction_done(
        &mut self,
        inputs: Vec<SstId>,
        result: Result<ManifestVersion>,
        nanos: u64,
        reclaimed: bool,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        // Background compactions keep running after the writes stop: they free a dead
        // reader's slot even when no flush or room stall comes (#833, perf287's review).
        self.shared.reclaim_dead_readers();
        {
            let mut busy = self
                .shared
                .busy_ssts
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for id in &inputs {
                busy.remove(id);
            }
        }
        let key = self.compaction.take();
        self.compaction_committing = false;
        let full = std::mem::take(&mut self.compaction_full);
        // A write voided the purge before its commit (#316): the commit was refused, and
        // the slot compacts again at once with a fresh bound (not a failure).
        let voided = self
            .compaction_guard
            .take()
            .is_some_and(|g| g.state.voided());
        trace!(
            "shard {} compaction done: {:?} ({nanos} ns)",
            self.id.0,
            result.as_ref().map(|_| ())
        );
        match result {
            Ok(_) => {
                let metrics = &self.shared.metrics[usize::from(self.id.0)];
                metrics.compactions.fetch_add(1, Ordering::Relaxed);
                metrics.compaction_nanos.fetch_add(nanos, Ordering::Relaxed);
                if let Some(key) = key {
                    self.slot_backoff.remove(&key);
                    self.purge_voids.remove(&key);
                }
                // On a frozen clock the bucket never refills: compaction progress paces a
                // stall instead (issue #70).
                let now = ctx.now_nanos();
                if self.stall.timer.as_ref().is_some_and(|t| t.frozen(now)) {
                    self.stall.tokens = (self.stall.tokens + 1.0).min(STALL_CAPACITY);
                }
            }
            // The table was dropped while this compaction ran: its output was abandoned and
            // its inputs are retired with the table. Nothing failed; a full compaction goes
            // on with the remaining tables.
            Err(Error::TableNotFound(_)) => {}
            // Taken back from a background worker before its commit and dropped (D284):
            // its inputs are free again (above) and the slot compacts again, as after a
            // voided purge. A full compaction goes on (or ends `Closed` with the close).
            Err(_) if reclaimed => {
                self.shared.metrics[usize::from(self.id.0)]
                    .compactions_reclaimed
                    .fetch_add(1, Ordering::Relaxed);
                trace!(
                    "shard {} compaction taken back from a worker; compacting again",
                    self.id.0
                );
            }
            Err(Error::Busy) if voided => {
                if let Some(key) = key {
                    *self.purge_voids.entry(key).or_insert(0) += 1;
                }
                #[cfg(feature = "test-hooks")]
                self.shared.metrics[usize::from(self.id.0)]
                    .hooks
                    .purge_voids
                    .fetch_add(1, Ordering::Relaxed);
                trace!(
                    "shard {} compaction purge voided by a write; compacting again",
                    self.id.0
                );
            }
            // Stopped by the close before its commit, its output freed (#991): not a
            // failure, and nothing compacts again.
            Err(Error::Closed) if self.closing => {
                if full && let Some((_, reply, _)) = self.compact_all.pop_front() {
                    self.full_purged.clear();
                    reply.notify(Err(Error::Closed));
                }
                trace!("shard {} compaction stopped by the close", self.id.0);
            }
            Err(e) => {
                // A full compaction reports the failure to its caller. A background one is
                // nobody's (a later `compact` must not inherit it, issue #141): it backs off,
                // and its slot waits out a backoff of its own so the other slots still
                // compact.
                if full && let Some((_, reply, _)) = self.compact_all.pop_front() {
                    self.full_purged.clear();
                    reply.notify(Err(e));
                }
                if let Some(key) = key {
                    self.back_off_compaction(key, ctx);
                }
            }
        }
        // A stalled group waits on this compaction: it runs again whatever the outcome.
        if !self.pending.is_empty() {
            let _ = ctx.submitter(self.id).submit(ShardMsg::Kick);
        }
        // A change waited on this compaction: it starts before the next one is picked.
        if self.change_waits {
            self.start_waiting_change(ctx);
        }
        self.maintain(ctx);
        self.progress_op(ctx);
        // A close waits for the running compaction (#991).
        self.try_finish_close(ctx);
    }

    // ---- close ----

    /// Poisons the shard: it commits nothing more, and the instance records its first
    /// failure (ICR 0040).
    fn poison(&mut self, cause: crate::health::FailureCause) {
        self.poisoned = true;
        self.shared.failure.record(u32::from(self.id.0), cause);
    }

    fn try_finish_close(&mut self, ctx: &mut ShardContext<'_, ShardMsg>) {
        if !self.closing || self.close_stage == CloseStage::Reported {
            return;
        }
        trace!(
            "shard {} close: stage {:?} unresolved={} coord={} prepared={} pending={} flush_idle={} \
             flush_running={} queue={} frozen={} to_freeze={:?} deferred={} log={} ckpt_inflight={} \
             dirty={} failed={} op={} parked={} retries={} awaiting={:?} \
             f_waiters={:?} aborted={:?}",
            self.id.0,
            self.close_stage,
            self.unresolved.len(),
            self.coord.len(),
            self.prepared.len(),
            self.pending.len(),
            self.flush_idle(),
            self.flush_running,
            self.flush_queue.len(),
            self.memtables
                .values()
                .map(|s| s.frozen.len())
                .sum::<usize>(),
            self.to_freeze,
            self.freeze_deferred,
            self.log.len(),
            self.checkpoint_inflight,
            self.checkpoint_dirty,
            self.flush_failed,
            self.op.is_some(),
            self.parked.len(),
            self.retries.len(),
            self.awaiting,
            self.f_waiters,
            self.aborted,
        );
        if tracing() {
            let view = self.checkpoint_view().ok().flatten();
            for l in &self.log {
                trace!(
                    "  shard {} log: seqno {} {:?} needed={}",
                    self.id.0,
                    l.seqno,
                    l.kind,
                    self.needed(view.as_ref().map(|v| &*v.catalog), l)
                );
            }
        }
        // With a shard dead the close is unclean, and a cross-shard commit it took part in
        // may never be decided or answered here: a share prepared for a dead coordinator, or
        // a commit this shard coordinates waiting on a dead participant's `Applied`. Their
        // records stay in the WAL and the next open decides them by their COMMIT (D83,
        // D116); waiting would hang the close. A coordinated commit still undecided is
        // decided abort now (a late `Prepared` finds it failed, `on_prepared`), and its
        // caller is told `Closed`: such a `Closed` always means not committed. One already
        // decided keeps its reply, which resolves as usual, or ends `OutcomeUnknown` when
        // the shard reports without a participant's answer (`answer_unsettled`, ICR 0038:
        // its outcome is then the WAL's).
        // Either way its seqno stays held, so nothing of it becomes visible half applied.
        // A decision arriving later is answered without applying (`on_decide`). Found by
        // D227's tests, whose visibility pin is such a commit.
        let died = self.shared.shard_died.load(Ordering::Acquire);
        if died {
            for c in self.coord.values_mut().filter(|c| !c.decided) {
                c.failed.get_or_insert(Error::Closed);
                if let Some(reply) = c.reply.take() {
                    // An external round (D329) may have every share logged already, which
                    // the next open finds in doubt: its caller hears `OutcomeUnknown`, never
                    // `Closed`, and decides it after the reopen (perf2's S4 on #2000).
                    reply.notify(Err(if c.external.is_some() {
                        Error::OutcomeUnknown
                    } else {
                        Error::Closed
                    }));
                }
            }
            // No commit here retries now: a doom kept for one (D276) is moot, and a decided
            // round still waiting ends `Closed` through the closing retry path.
            self.doomed.clear();
        }
        // External shares in doubt, and their coordinators awaiting `decide` (D329), don't
        // hold the close: their records stay in the WAL and the next open reinstalls them.
        let coord_live = self.coord.values().any(|c| !c.awaiting);
        let shares_live = self
            .prepared
            .values()
            .any(|p| p.external.is_none() || !p.settled);
        if !self.unresolved.is_empty()
            || (coord_live && !died)
            || (shares_live && !died)
            || !self.pending.is_empty()
            || self.op.is_some()
            || !self.parked.is_empty()
            || !self.retries.is_empty()
        {
            return;
        }
        if tracing() && self.close_stage == CloseStage::Flushing {
            // Every slot's memtables (#838): what `freeze` skips and `unflushed` counts.
            let oldest = self.oldest_unflushed();
            trace!(
                "  shard {} close slots: oldest_unflushed={oldest:?} moving={:?} unpin={:?} \
                 to_freeze={:?} retired={} free={} reserved={}",
                self.id.0,
                self.moving,
                self.unpin,
                self.to_freeze,
                self.retired.len(),
                self.arena.free_bytes(),
                self.reserved
            );
            self.shared.flushed_roots.read(|flushed| {
                for (key, slot) in &self.memtables {
                    let a = &slot.active.table;
                    trace!(
                        "    slot {key:?}: seal={:?} active(root={} empty={} seqnos={:?} \
                         bytes={} flushed={}) frozen={:?}",
                        slot.seal,
                        a.root(),
                        a.is_empty(),
                        a.seqno_range(),
                        a.allocated_bytes(),
                        flushed.contains(&(self.id.0, a.root())),
                        slot.frozen
                            .iter()
                            .map(|m| (
                                m.table.root(),
                                m.table.seqno_range(),
                                flushed.contains(&(self.id.0, m.table.root()))
                            ))
                            .collect::<Vec<_>>()
                    );
                }
            });
        }
        if self.close_stage == CloseStage::Flushing {
            // Every memtable a close flushes in place is queued or flushing: a refused
            // flush re-queues it (`requeue_frozen`, #838).
            debug_assert!(
                self.memtables.values().all(|slot| {
                    slot.seal != Seal::Flushing || {
                        let root = slot.active.table.root();
                        self.flushing.contains(&root)
                            || self.flush_queue.iter().any(|i| i.root == root)
                    }
                }),
                "shard {}: a memtable flushed in place is neither queued nor flushing",
                self.id.0
            );
        }
        if self.close_stage == CloseStage::Draining && self.shared.no_writes {
            // A read-only open (ICR 0059) has nothing to flush or checkpoint: what it
            // replayed is still in the WAL, which stays for the next writable open.
            self.close_stage = CloseStage::Checkpointing;
        }
        if self.close_stage == CloseStage::Draining {
            // Every admitted member applied or was settled, each releasing its room; what
            // stays reserved is the undecided shares' (a share prepared for a coordinator
            // that died keeps its room, its outcome the WAL's: D83, D116), which the close
            // leaves listed once a shard died (#845, perf287's review of #857).
            debug_assert_eq!(
                self.reserved,
                self.prepared.values().map(|s| s.reserved).sum::<usize>(),
                "shard {}: room reserved beyond the undecided shares after the queue drained",
                self.id.0
            );
            self.close_stage = CloseStage::Flushing;
            // Abandon the stalls: nothing is admitted any more (issue #88).
            self.stall.score = 0.0;
            self.stall.cancel_timer();
            self.end_room_wait(ctx.now_nanos());
            self.wait_room = false;
            // No compaction starts while closing: its backoff timer has nothing to retry.
            if let Some((t, _)) = self.backoff_timer.take() {
                t.cancel();
            }
            // Close's own flush advances the checkpoint; a refused one makes it unclean.
            if let Some(t) = self.checkpoint_timer.take() {
                t.cancel();
            }
            // The close's flush goes at once; one that fails gives up flushing.
            if let Some(t) = self.flush_retry.take() {
                t.cancel();
            }
            if self.freeze(true).is_err() {
                self.shared.fail_close();
            }
            self.spawn_flush(ctx);
        }
        if self.close_stage == CloseStage::Flushing
            && !self.flush_running
            && (self.flush_failed
                || self.poisoned
                || self.shared.pager_poisoned.load(Ordering::Acquire)
                || self.shared.shard_died.load(Ordering::Acquire))
        {
            self.flush_failed = true;
            self.shared.fail_close();
            // Give up on flushing: the WAL keeps everything, the next open replays it, and
            // the close is reported unclean. A dead shard (issue #135) can pin the global
            // watermark (a cross-shard commit it holds, or a group under a held segment
            // header, D227), so a deferred freeze could wait for it for ever. A poisoned
            // shard may hold a logged record it never applied (a failed apply), which no
            // flush can pass: its checkpoint would wait for it for ever (ICR 0040).
            self.close_stage = CloseStage::Checkpointing;
            self.checkpoint_inflight = false;
        }
        if self.close_stage == CloseStage::Flushing {
            if self.freeze_all_pending || self.freeze_deferred {
                // A freeze waited for visibility; try again (the watermark moves once the
                // other shards finish their groups, and they kick us).
                if self.freeze(true).is_err() {
                    self.shared.fail_close();
                }
                self.spawn_flush(ctx);
            }
            if !self.flush_idle() || self.freeze_all_pending || !self.to_freeze.is_empty() {
                return;
            }
            // Buffered `None` records reach the file now, so the final checkpoint can name
            // the end of the stream.
            if let Some(wal) = self.wal.as_mut()
                && !self.poisoned
                && wal.write().is_err()
            {
                self.poison(crate::health::FailureCause::Io);
            }
            // Everything is flushed: publish, so peers waiting on this shard hear (D266).
            self.publish_flushed_through(ctx);
            self.advance_checkpoint(ctx);
            if self.checkpoint_inflight {
                // Waiting for our own edit.
                return;
            }
            if ((!self.log.is_empty() && !self.log_held_by_in_doubt()) || self.checkpoint_dirty)
                && !self.shared.close.failed()
            {
                // Waiting for the other shards' flushes and checkpoints (`FlushedThrough`
                // arrives as a message). Once the close is unclean, a shard that gave up
                // flushing never raises its flushed-through seqno: stop waiting (the WAL
                // keeps whatever the checkpoint did not pass, and the next open replays it).
                return;
            }
            self.close_stage = CloseStage::Checkpointing;
        }
        if self.close_stage == CloseStage::Checkpointing {
            // A running compaction stops at its next slice and frees its output (#991): the
            // close reports after it, so a closed instance's file holds no extents of a job
            // that never installed. One that submitted its commit is not waited for here: its
            // output is the manifest request's, which the final close waits for.
            if self.checkpoint_inflight
                || (self.compaction.is_some() && !self.compaction_committing)
            {
                return;
            }
            self.close_stage = CloseStage::Reported;
            self.final_sync();
            // The stream is checkpointed to its end: the last process removes the files.
            self.wal = None;
            self.answer_unsettled();
            self.shared.report_closed();
        }
    }

    /// The final sync of the stream at close; a failure (or an earlier poisoning) makes the
    /// close unclean.
    fn final_sync(&mut self) {
        let failed = match self.wal.as_mut() {
            Some(wal) if !self.poisoned => wal.sync().is_err(),
            Some(_) => true,
            None => false,
        };
        self.cross_durable_at_close = if self.wal.is_some() {
            self.cross_records_durable()
        } else {
            !self.poisoned
        };
        self.stream_durable_at_close = if self.wal.is_some() {
            self.stream_durable()
        } else {
            !self.poisoned
        };
        trace!(
            "shard {} final sync failed={failed} poisoned={}",
            self.id.0, self.poisoned
        );
        if failed {
            self.shared.fail_close();
        }
    }

    /// Records that cross-shard commit `seqno` aborted, so its PREPARE or COMMIT record in
    /// `log` is never needed. A seqno with no record there (refused before it was logged,
    /// or already passed by the checkpoint) is not kept: only the removal of its record
    /// would ever drop it from the set (5-6 6.3). A PREPARE is logged before its shard
    /// replies `Prepared`, and a decision follows every reply, so the record is there by
    /// the time a decision names it.
    fn mark_aborted(&mut self, seqno: Seqno) {
        // A lookup, not a scan of `log`: under a storm of refused rounds the scan ran once
        // per abort over every record since the checkpoint, single-shard ones included, and
        // saturated the shard (application-owned cross-shard batches, 2026-10-13).
        let logged = self.log_cross.contains_key(&seqno);
        // Checked against the scan it replaces while the log is small (every model test), so
        // a debug build's long logs keep the lookup's cost.
        debug_assert!(
            self.log.len() > 4096 || logged == self.log.iter().any(|l| l.seqno == seqno),
            "log_cross disagrees with log for {seqno}"
        );
        if logged {
            self.aborted.insert(seqno);
        }
    }

    /// A cross-shard record (PREPARE or COMMIT) of `seqno` joined `log` (`log_cross`).
    fn log_cross_record(&mut self, seqno: Seqno) {
        *self.log_cross.entry(seqno).or_insert(0) += 1;
    }

    /// A cross-shard record of `seqno` left `log` (`log_cross`).
    fn unlog_cross(&mut self, seqno: Seqno) {
        if let std::collections::hash_map::Entry::Occupied(mut e) = self.log_cross.entry(seqno) {
            *e.get_mut() -= 1;
            if *e.get() == 0 {
                e.remove();
            }
        }
    }

    /// Whether every PREPARE and COMMIT record appended since open is durable.
    fn cross_records_durable(&self) -> bool {
        self.wal
            .as_ref()
            .is_some_and(|w| w.durable() >= self.cross_end)
    }

    /// Whether every record appended since open is durable (#847).
    fn stream_durable(&self) -> bool {
        self.wal
            .as_ref()
            .is_some_and(|w| w.durable() >= self.stream_end)
    }

    /// Finishes a shard whose driver is dropped before the close handshake completed: the
    /// stream is synced and the close reported, so `Engine::close` never waits forever. The
    /// WAL files stay (the close is not clean).
    pub(crate) fn abandon(&mut self, shared: &Shared) {
        if self.close_stage == CloseStage::Reported {
            return;
        }
        shared.failure.record(
            u32::from(self.id.0),
            crate::health::FailureCause::DriverDropped,
        );
        self.closing = true;
        self.close_stage = CloseStage::Reported;
        self.final_sync();
        self.answer_unsettled();
        shared.shard_died();
        shared.report_closed();
    }

    /// The shard's thread is unwinding from a panic: report the shard closed (and the close
    /// unclean), so a close waiting for every shard ends instead of hanging (issue #135). No
    /// final sync: the shard's state is not trusted.
    fn report_panicked(&mut self) {
        if self.close_stage == CloseStage::Reported {
            return;
        }
        self.shared
            .failure
            .record(u32::from(self.id.0), crate::health::FailureCause::Panic);
        self.closing = true;
        self.close_stage = CloseStage::Reported;
        self.answer_unsettled();
        self.shared.shard_died();
        self.shared.report_closed();
    }

    /// The shard stops (its close reported, or it died) with commits still unsettled:
    /// answers each now rather than leaving its dropped reply to read as `Closed`, which
    /// means not committed (D227, ICR 0038). A group whose records were written but whose
    /// sync never resolved here, and a cross-shard commit decided to commit but not
    /// answered by every participant, may be in the WAL: `OutcomeUnknown`. A coordinated
    /// commit not decided to commit was not: `Closed`. Members not yet written are dropped
    /// (their replies read as `Closed`, rightly). Runs in `report_panicked` while the thread
    /// unwinds, so it only notifies (a slot store and a wake), which must stay panic-free: a
    /// panic here would abort the process.
    fn answer_unsettled(&mut self) {
        for group in &mut self.unresolved {
            for m in &mut group.members {
                std::mem::replace(&mut m.reply, Reply::None).resolve(Err(Error::OutcomeUnknown));
            }
        }
        for c in self.coord.values_mut() {
            if let Some(reply) = c.reply.take() {
                reply.notify(Err(if c.committing {
                    Error::OutcomeUnknown
                } else {
                    Error::Closed
                }));
            }
            // A commit's answer moved to its participants (D278): answered here unless the
            // last of them got to it first (then it is applied everywhere, and `Ok` stands).
            if let Some(done) = c.completion.as_ref().and_then(|done| done.take()) {
                done.reply.notify(Err(Error::OutcomeUnknown));
            }
        }
        // Every coordinated commit is answered: no doom (D276) is left to act on. Panic-free
        // (no allocation).
        self.doomed.clear();
    }

    fn on_sync_barrier(
        &mut self,
        reply: Notifier<Result<()>>,
        from: ShardId,
        ctx: &mut ShardContext<'_, ShardMsg>,
    ) {
        let _ = ctx;
        let own = from == self.id;
        trace!(
            "shard {} barrier: from={} poisoned={} wal={}",
            self.id.0,
            from.0,
            self.poisoned,
            self.wal.is_some()
        );
        if self.poisoned {
            // Nothing more reaches the file: the barrier holds only for what already is.
            // This shard's own flush holds memtables of every record of the stream, so the
            // stream must be durable to its end: a `None` record may still sit in the
            // buffer (written with the next group's records, which failed), and an SST that
            // persisted its cells in some slots while the log holds none of it would make
            // the commit durable in part (#847). A peer's flush holds only shares of this
            // shard's cross-shard commits: its stream's PREPAREs and COMMITs. Durable ones
            // keep holding after the failure, so one shard's WAL error does not fail every
            // peer's flush (5-6 5.1).
            let holds = if own {
                self.stream_durable()
            } else {
                self.cross_records_durable()
            };
            if holds {
                reply.notify(Ok(()));
            } else {
                reply.notify(Err(poisoned_error()));
            }
            return;
        }
        match self.wal.as_mut() {
            Some(wal) => match wal.submit_sync() {
                Ok(c) => {
                    // A flush's or checkpoint's barrier sync covers the feed's held records
                    // too: the next settle drops them (#1415, simp724's C1).
                    if self.feed_sync_open_low.get() != u64::MAX {
                        self.close_feed_sync_bucket();
                    }
                    drop(c.map(move |r| {
                        reply.notify(r.map(|_| ()).map_err(Error::from));
                        Ok(())
                    }));
                }
                Err(e) => {
                    self.poison(crate::health::FailureCause::Io);
                    reply.notify(Err(e.into()));
                }
            },
            // Closed: the stream was synced before it was dropped, or (after a failure) the
            // records the flush depends on were durable by then.
            None if self.close_stage == CloseStage::Reported
                && if own {
                    self.stream_durable_at_close
                } else {
                    self.cross_durable_at_close
                } =>
            {
                reply.notify(Ok(()))
            }
            None => reply.notify(Err(Error::Unsupported("no WAL stream"))),
        }
    }

    fn handle_msg(&mut self, msg: ShardMsg, ctx: &mut ShardContext<'_, ShardMsg>) {
        match msg {
            ShardMsg::Commit(req) => {
                if self.closing {
                    req.reply.resolve(Err(Error::Closed));
                } else {
                    self.pending.push(Member::single(req));
                }
            }
            ShardMsg::Coordinate(req) => self.start_coordination(*req, ctx),
            ShardMsg::Prepare(req) => self.on_prepare(req, None, ctx),
            ShardMsg::PrepareExternal(b) => {
                let (req, ext) = *b;
                self.on_prepare(req, Some(ext), ctx);
            }
            ShardMsg::ExternalDecide { id, commit, reply } => {
                // Refused while closing, as a commit is (perf2's S2 on #2000): the decision
                // would remove the registry entry with no record written, and the close
                // could then drop the WAL holding the share's PREPAREs.
                if self.closing {
                    reply.notify(Err(Error::Closed));
                } else {
                    self.on_external_decide(id, commit, reply, ctx);
                }
            }
            ShardMsg::HoldReads(req) => self.on_hold_reads(*req),
            ShardMsg::ReleaseReads(b) => {
                let (token, reply) = *b;
                let held = self.read_holds.remove(&token);
                if let Some(h) = &held {
                    self.track_share_reads(&h.rows, false);
                    // A commit refused over a row the hold also read may now go.
                    if !self.overlap_refused.is_empty() {
                        self.release_overlaps_cleared(ctx);
                    }
                }
                if let Some(reply) = reply {
                    reply.notify(held.is_some());
                }
            }
            ShardMsg::Prepared { seqno, from, error } => self.on_prepared(seqno, from, error, ctx),
            ShardMsg::Wake { from, reason } => self.on_wake(from, reason, ctx),
            ShardMsg::Released { priority } => self.release_overlaps_behind(priority, ctx),
            ShardMsg::Decide {
                seqno,
                commit,
                apply_seqno,
                commit_ts,
                coordinator,
                priority,
                last,
                participants,
                completion,
            } => self.on_decide(
                seqno,
                commit,
                (apply_seqno, commit_ts, participants, completion),
                coordinator,
                priority,
                last,
                ctx,
            ),
            ShardMsg::Applied { seqno, from, error } => self.on_applied(seqno, from, error, ctx),
            ShardMsg::SyncDone {
                group,
                result,
                group_sync,
            } => {
                if group_sync {
                    self.syncs_in_flight_change(ctx.now_nanos());
                    self.group_syncs_in_flight = self.group_syncs_in_flight.saturating_sub(1);
                    self.shared.metrics[usize::from(self.id.0)]
                        .group_syncs
                        .fetch_add(1, Ordering::Relaxed);
                }
                self.resolve_through(group, result, ctx);
                if group_sync && self.sync_wanted {
                    self.submit_batched_sync(ctx);
                }
            }
            ShardMsg::FlushAll { reply } => {
                if let Err(e) = self.freeze(true) {
                    reply.notify(Err(e));
                    return;
                }
                self.flush_waiters.push((ctx.now_nanos(), reply));
                self.spawn_flush(ctx);
                self.check_flush_waiters();
            }
            ShardMsg::Flushed {
                items,
                result,
                nanos,
            } => self.on_flushed(items, result, nanos, ctx),
            ShardMsg::SyncBarrier { reply, from } => self.on_sync_barrier(reply, from, ctx),
            ShardMsg::AwaitFlushed { from, through } => {
                #[cfg(feature = "test-hooks")]
                self.count_flushed_msg();
                self.on_await_flushed(from, through, ctx);
            }
            ShardMsg::FlushedThrough { from, through } => {
                #[cfg(feature = "test-hooks")]
                self.count_flushed_msg();
                if self
                    .awaiting
                    .get(&from)
                    .is_some_and(|&asked| asked <= through)
                {
                    self.awaiting.remove(&from);
                }
                self.advance_checkpoint(ctx);
                self.try_finish_close(ctx);
            }
            ShardMsg::Created => {
                self.creation_wake = false;
                self.advance_checkpoint(ctx);
                self.try_finish_close(ctx);
            }
            ShardMsg::Unpin { through } => self.on_unpin(through, ctx),
            ShardMsg::Checkpointed { lsn, key, result } => {
                self.on_checkpointed(lsn, key, result, ctx)
            }
            ShardMsg::Maintain => {
                self.maintain(ctx);
                if self.freeze_deferred || !self.to_freeze.is_empty() {
                    let _ = self.freeze(false);
                    self.spawn_flush(ctx);
                }
                if !self.flush_queue.is_empty() {
                    self.spawn_flush(ctx);
                }
                self.reclaim_retired();
                if !self.replaying && self.tablets_on() {
                    // Another shard's flush may cover slots logged in this stream (moved
                    // tablets, a reopen), and the tablet map may have changed.
                    self.advance_checkpoint(ctx);
                    self.progress_op(ctx);
                    self.run_retries(ctx);
                    self.try_finish_close(ctx);
                }
            }
            ShardMsg::CompactionCommitting { epoch } => {
                if self.compaction.is_some() && epoch == self.compaction_epoch {
                    self.compaction_committing = true;
                    self.try_finish_close(ctx);
                }
            }
            ShardMsg::CompactionDone {
                inputs,
                result,
                nanos,
                reclaimed,
            } => self.on_compaction_done(inputs, result, nanos, reclaimed, ctx),
            ShardMsg::CompactAll { table, reply } => {
                if self.closing {
                    reply.notify(Err(Error::Closed));
                    return;
                }
                if let Err(e) = self.freeze(true) {
                    reply.notify(Err(e));
                    return;
                }
                self.compact_all.push_back((table, reply, ctx.now_nanos()));
                self.spawn_flush(ctx);
                self.maintain(ctx);
            }
            ShardMsg::PumpManifest => {
                ctx.spawn(Box::new(ManifestPump::new(Arc::clone(&self.shared))));
            }
            ShardMsg::Punch => {
                ctx.spawn(Box::new(crate::punch::PunchPass::new(Arc::clone(
                    &self.shared,
                ))));
            }
            ShardMsg::DropTablets { tablets } => {
                if self.drop_tablets(&tablets).is_err() {
                    self.poison(crate::health::FailureCause::Internal);
                }
            }
            ShardMsg::RangeDrop {
                seqno,
                range,
                reply,
            } => self.log_range_drop(seqno, range, reply, ctx),
            ShardMsg::Start => {
                self.replaying = false;
                // After replay: a shard with nothing to flush never publishes otherwise.
                self.publish_flushed_through(ctx);
                self.maybe_prepare_spares(ctx);
                self.advance_checkpoint(ctx);
                self.spawn_flush(ctx);
                self.maintain(ctx);
            }
            ShardMsg::CounterCheckpoint(c) => self.counter_checkpoint(&c),
            ShardMsg::FeedFlush => self.feed_flush(ctx),
            ShardMsg::FeedSync => self.feed_sync(ctx),
            ShardMsg::FeedSynced { ok } => self.on_feed_synced(ok, ctx),
            ShardMsg::Kick => {
                // A lazy flush whose timer gave up on a frozen clock (the simulator) runs now.
                if self.feed_low.get() != u64::MAX
                    && self.feed_timer.as_ref().is_some_and(|t| t.finished())
                {
                    self.feed_flush(ctx);
                }
                if self.feed_sync_low.get() != u64::MAX
                    && self.feed_sync_timer.as_ref().is_some_and(|t| t.finished())
                {
                    self.feed_sync(ctx);
                }
                let due = self.continuations.take_on_kick();
                // The cross record at the checkpoint's front became visible (`await_front`).
                let visible = self
                    .ckpt_vis_wait
                    .is_some_and(|at| self.shared.shm.visible_seqno() >= at);
                if visible {
                    self.ckpt_vis_wait = None;
                }
                if visible || due & Continuations::CHECKPOINT != 0 {
                    self.advance_checkpoint(ctx);
                }
                if visible {
                    self.try_finish_close(ctx);
                }
            }
            ShardMsg::PinSlice => {
                self.pin_slice_queued = false;
                self.pin_slice(ctx);
            }
            ShardMsg::RetryFlush => {
                // Only the current backoff timer's firing ends the backoff.
                if self.flush_retry.as_ref().is_some_and(|t| t.fired()) {
                    self.flush_retry = None;
                    self.spawn_flush(ctx);
                }
            }
            ShardMsg::RetryCompaction => {
                // Only the current backoff timer's firing ends the backoff.
                if self.backoff_timer.as_ref().is_some_and(|(t, _)| t.fired()) {
                    self.backoff_timer = None;
                    self.maintain(ctx);
                }
            }
            ShardMsg::RetryCheckpoint => {
                // Only the current timer's firing retries.
                if self.checkpoint_timer.as_ref().is_some_and(|t| t.fired()) {
                    self.checkpoint_timer = None;
                    self.advance_checkpoint(ctx);
                }
            }
            ShardMsg::TabletOp { op, reply } => self.request_tablet_op(op, reply, ctx),
            ShardMsg::TabletOpDone { result } => self.on_tablet_op_done(result, ctx),
            ShardMsg::Balance { reply } => self.maybe_balance(true, reply, ctx),
            ShardMsg::Close => {
                // What the close took back from application-owned background workers
                // (D284) runs here from now on: flushes resume, compactions are dropped.
                ctx.take_back();
                if !self.closing {
                    self.closing = true;
                    self.close_stage = CloseStage::Draining;
                    self.shared.closing.store(true, Ordering::Release);
                    // Held compactions (test hook) run again: they see the close and stop,
                    // which the close waits for (#991). Woken outside the lock.
                    #[cfg(feature = "test-hooks")]
                    {
                        let held = std::mem::take(
                            &mut *self
                                .shared
                                .hooks
                                .compaction_held
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner),
                        );
                        for (_, w) in held {
                            w.wake();
                        }
                    }
                    // Queued tablet changes never start; the running one finishes if it is
                    // committing and is given up otherwise, so close never waits on the
                    // drain of a change (or the commits parked behind it, #102).
                    for (_, reply) in self.op_queue.drain(..) {
                        if let Some(r) = reply {
                            r.notify(Err(Error::Closed));
                        }
                    }
                    self.abort_op(Error::Closed, ctx);
                    self.cancel_balance_timer();
                    self.run_retries(ctx);
                }
                self.try_finish_close(ctx);
            }
        }
    }
}

/// Whether `PIGEONHOLE_TRACE` is set: the close and checkpoint protocol logs its steps.
pub(crate) fn tracing() -> bool {
    match TRACING.load(Ordering::Relaxed) {
        TRACE_UNSET => {
            let on = std::env::var_os("PIGEONHOLE_TRACE").is_some();
            let _ = TRACING.compare_exchange(
                TRACE_UNSET,
                if on { TRACE_ON } else { TRACE_OFF },
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
            TRACING.load(Ordering::Relaxed) == TRACE_ON
        }
        state => state == TRACE_ON,
    }
}

/// `tracing`'s state: not read from the environment yet, off, or on.
static TRACING: AtomicU8 = AtomicU8::new(TRACE_UNSET);
const TRACE_UNSET: u8 = 0;
const TRACE_OFF: u8 = 1;
const TRACE_ON: u8 = 2;

/// Turns the engine's `PIGEONHOLE_TRACE` logging on or off for the whole process (test
/// hook: a model suite's watchdog turns it on once a seed hangs, to see what the shards
/// are doing then without tracing the whole run, #244).
#[doc(hidden)]
pub fn set_tracing(on: bool) {
    TRACING.store(if on { TRACE_ON } else { TRACE_OFF }, Ordering::Relaxed);
}

/// Whether test fault `Fault::$fault` fires here (a one-shot fault switches itself off);
/// always false without the `test-hooks` feature, so the branch it guards compiles away.
macro_rules! fault {
    ($self:ident, $fault:ident) => {{
        #[cfg(feature = "test-hooks")]
        let on = $self
            .shared
            .hooks
            .faults
            .take(crate::engine::hooks::Fault::$fault);
        #[cfg(not(feature = "test-hooks"))]
        let on = false;
        on
    }};
}
use fault;

/// Whether the stream accepted a record its append returned `result` for: anything but a
/// record refused before it was written (too large, or invalid). An accepted record may be
/// in the file even if its write failed.
#[inline(always)]
fn accepted<T>(result: &std::result::Result<T, pigeonhole_wal::Error>) -> bool {
    !matches!(
        result,
        Err(pigeonhole_wal::Error::RecordTooLarge | pigeonhole_wal::Error::InvalidArgument { .. })
    )
}

/// Logs to stderr when `PIGEONHOLE_TRACE` is set (CONTRIBUTING.md, "Test environment variables"):
/// the only output the engine library writes. It writes to the stderr handle itself, not
/// through `eprintln!`, so a test harness's output capture (which shard threads spawned by
/// a test inherit) cannot swallow it when a hung test aborts the process.
macro_rules! trace {
    ($($arg:tt)*) => {
        if $crate::shard::tracing() {
            use std::io::Write as _;
            let _ = writeln!(std::io::stderr(), $($arg)*);
        }
    };
}
pub(crate) use trace;

/// Whether `PIGEONHOLE_BALANCE_LOG` is set (CONTRIBUTING.md, "Test environment variables"):
/// the balancer logs its decisions, tablet changes, write skew and shard 0's packing state
/// (#1188). Read once, as `tracing` is; separate from it because a full trace of a bench run
/// is gigabytes, and this log is a few hundred lines.
pub(crate) fn balance_logging() -> bool {
    match BALANCE_LOGGING.load(Ordering::Relaxed) {
        TRACE_UNSET => {
            let on = std::env::var_os("PIGEONHOLE_BALANCE_LOG").is_some();
            let _ = BALANCE_LOGGING.compare_exchange(
                TRACE_UNSET,
                if on { TRACE_ON } else { TRACE_OFF },
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
            BALANCE_LOGGING.load(Ordering::Relaxed) == TRACE_ON
        }
        state => state == TRACE_ON,
    }
}

/// `balance_logging`'s state, as `TRACING`'s.
static BALANCE_LOGGING: AtomicU8 = AtomicU8::new(TRACE_UNSET);

/// Seconds since the Unix epoch, for the balance log's lines: wall-clock time lines them up
/// with the bench's phase marks and with system samplers (`mpstat`) in another process.
pub(crate) fn balance_log_secs() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

/// Logs a balancer line to stderr when `PIGEONHOLE_BALANCE_LOG` or `PIGEONHOLE_TRACE` is set,
/// prefixed `balance <unix seconds>`, as [`trace!`] writes (#1188).
macro_rules! balance {
    ($($arg:tt)*) => {
        if $crate::shard::balance_logging() || $crate::shard::tracing() {
            use std::io::Write as _;
            let _ = writeln!(
                std::io::stderr(),
                "balance {:.3} {}",
                $crate::shard::balance_log_secs(),
                format_args!($($arg)*)
            );
        }
    };
}
pub(crate) use balance;

/// Why a member could not reserve arena room.
enum Room {
    /// It can never fit, even in an empty arena.
    Never,
    /// A flush may free enough.
    Wait,
}

/// A replayed record, for the checkpoint log.
#[derive(Debug)]
pub(crate) enum ReplayedKind {
    Single {
        slots: Vec<(TabletId, FamilyId)>,
    },
    Prepare {
        slots: Vec<(TabletId, FamilyId)>,
        /// The seqno it was applied at, if its commit was decided (D263), and the shards
        /// the replay applied the commit's shares to (D266).
        applied: Option<(Seqno, Holders)>,
        /// An external share undecided at the crash (D329): kept, not aborted.
        in_doubt: bool,
    },
    Commit {
        /// The shards the replay applied the commit's shares to (D266).
        holders: Holders,
        /// The seqno its shares were applied at; `None` if the commit is incomplete (a
        /// participant's PREPARE is gone), so nothing was applied.
        apply: Option<Seqno>,
    },
}

impl ShardHandler for ShardState {
    type Msg = ShardMsg;

    fn handle(&mut self, ctx: &mut ShardContext<'_, Self::Msg>, msg: Self::Msg) {
        self.handle_msg(msg, ctx);
    }

    /// Caller-runs (#1176): a client's turn takes a single-shard commit that waits for no
    /// sync and reads nothing at apply (no `check_and_mutate` predicate, no transaction's
    /// validation, no `commit_returning`), and kicks. Everything else (cross-shard rounds,
    /// flushes, maintenance, durable commits) stays the driver's.
    fn caller_may_take(&self, msg: &ShardMsg) -> bool {
        match msg {
            ShardMsg::Commit(req) => {
                matches!(req.durability, Durability::None | Durability::Buffered)
                    && req.predicate.is_none()
                    && req.validate.is_none()
                    && req.retry.is_none()
                    && matches!(req.reply, Reply::Commit(_))
            }
            ShardMsg::Kick => true,
            _ => false,
        }
    }

    /// Caller-runs: a batch runs on a client's thread only while nothing in it can wait
    /// there: no close, no room wait or stall (their timers are the driver's), and a WAL
    /// stream that can take the append without waiting for a rollover sync.
    fn caller_may_run(&self) -> bool {
        !self.closing
            && !self.wait_room
            && !self.stall_open()
            && !self.wal.as_ref().is_some_and(|w| w.blocked())
    }

    fn end_batch(&mut self, ctx: &mut ShardContext<'_, Self::Msg>) {
        self.run_group(ctx);
        // Coordinators refused for room hear once the room wait has ended, or once no single
        // waits, no flush is in flight and more room is free than at the refusal: their
        // retry may fit then. Never while nothing has freed room, so never a loop (D245).
        if self.cross && !self.room_refused.is_empty() && self.room_freed_since_refusal() {
            self.notify_room_freed(ctx);
        }
        if self.op.is_some() {
            self.progress_op(ctx);
        }
        self.run_retries(ctx);
        if self.continuations.kick_due() {
            // Continue on the next batch, not this one: the budgets bound a batch's work.
            let _ = ctx.submitter(self.id).submit(ShardMsg::Kick);
        }
        self.expire_tablet_waits(ctx);
        self.maybe_balance(false, None, ctx);
        if (self.freeze_all_pending
            || (!self.to_freeze.is_empty() && self.freeze_deferred)
            || self.wait_room)
            && self.freeze(false).is_ok()
        {
            self.spawn_flush(ctx);
            self.check_flush_waiters();
        }
        self.retry_starved_freeze(ctx);
        self.try_finish_close(ctx);
        #[cfg(feature = "test-hooks")]
        {
            let m = &self.shared.metrics[usize::from(self.id.0)].hooks;
            m.aborted
                .store(self.aborted.len() as u64, Ordering::Relaxed);
            m.logged.store(self.log.len() as u64, Ordering::Relaxed);
            m.checkpoint_pops_max
                .fetch_max(self.checkpoint_pops as u64, Ordering::Relaxed);
        }
        self.checkpoint_pops = 0;
        self.publish_arena();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_room_wait_is_never_counted_longer_than_it_lasted() {
        // #1235: the millisecond stamps made a member's wait up to 1 ms longer than it was,
        // so a 200 ms timeout refused it after 199.51 ms. Every start offset within a
        // millisecond, and every wait from 0 to 3 ms past the timeout, across a stamp wrap.
        let timeout = 200_000_000u64;
        for base in [1_000_000_000u64, (u64::from(u32::MAX) - 5) * 1_000_000] {
            for offset in (0..1_000_000).step_by(37_013) {
                let start = base + offset;
                let stamp = room_stamp(start);
                for wait in (0..=timeout + 3_000_000).step_by(499_979) {
                    let now = start + wait;
                    let counted = now - room_since(stamp, now);
                    assert!(
                        counted <= wait,
                        "start {start}: counted {counted} of {wait}"
                    );
                    assert!(
                        wait - counted < 2_000_000,
                        "start {start}: {counted} of {wait}"
                    );
                }
            }
        }
    }

    /// One committer against a stalled shard for two simulated seconds: it commits while
    /// the bucket has a token, else waits for the timer, whose wake `wake` delays as the
    /// platform's timed park does. Returns admissions per second.
    fn stall_rate(score: f64, wake: impl Fn(u64) -> u64) -> f64 {
        let rate = STALL_RATE / score;
        let mut stall = Stall {
            score,
            ..Stall::default()
        };
        let (mut now, mut admitted) = (1_000_000_000u64, 0u64);
        stall.last_refill = now;
        let end = now + 2_000_000_000;
        while now < end {
            if stall.refill_and_take(now, rate) {
                admitted += 1;
                now += 2_000; // the commit itself
            } else {
                now = wake(stall.arm(now, rate));
            }
        }
        admitted as f64 / 2.0
    }

    /// #149: a stall admits at its designed rate whether the timed park wakes on time
    /// (Linux), a couple of milliseconds late (macOS timer coalescing) or on a 15.6 ms tick
    /// (Windows), where a capacity of 8 alone admitted about a fifth of it.
    #[test]
    fn a_stall_admits_its_designed_rate_whatever_the_timer_tick() {
        const TICK: u64 = 15_625_000;
        let platforms: [(&str, &dyn Fn(u64) -> u64); 3] = [
            ("linux", &|due| due + 70_000),
            ("macos", &|due| due + 2_000_000),
            ("windows", &|due| due.div_ceil(TICK) * TICK),
        ];
        for score in [1.0, 2.0, 4.0] {
            let designed = STALL_RATE / score;
            for (name, wake) in platforms {
                let got = stall_rate(score, wake);
                assert!(
                    (got - designed).abs() <= designed * 0.1,
                    "{name} at score {score}: {got:.0} admissions/s against {designed:.0}"
                );
            }
        }
    }

    /// The lateness allowance applies only to the refill after a late timer: a bucket
    /// left alone for seconds still holds at most its capacity.
    #[test]
    fn an_idle_stall_bucket_holds_at_most_its_capacity() {
        let mut stall = Stall {
            score: 1.0,
            tokens: 0.0,
            last_refill: 1_000,
            ..Stall::default()
        };
        assert!(stall.refill_and_take(10_000_000_000, STALL_RATE));
        assert_eq!(stall.tokens, STALL_CAPACITY - 1.0);
        // A timer that fired 10 ms late: the wait paid for one token plus 40 at score 1.
        stall.tokens = 0.0;
        let due = stall.arm(20_000_000_000, STALL_RATE);
        stall.last_refill = 20_000_000_000;
        assert!(stall.refill_and_take(due + 10_000_000, STALL_RATE));
        assert!((stall.tokens - 40.0).abs() < 0.01, "{}", stall.tokens);
        // Kept until taken, not cut back to the capacity by the next refill.
        assert!(stall.refill_and_take(due + 10_000_100, STALL_RATE));
        assert!(stall.tokens > STALL_CAPACITY, "{}", stall.tokens);
    }

    /// The D34 collapse finds the same losers whether a batch arrives strictly increasing
    /// (the sort is skipped), out of order, or with repeats inside an increasing run.
    #[test]
    fn dedup_finds_the_losers_in_any_order() {
        let (t, f) = (TableId(1), FamilyId(1));
        let scan = |cells: &[(&[u8], &[u8], Option<u64>)]| {
            let mut b = BatchBuilder::new();
            for (row, q, ts) in cells {
                b.push(t, f, Kind::Put, row, q, *ts, b"v").unwrap();
            }
            let batch = b.batch();
            let mut d = Dedup::default();
            let dup = d.scan(batch, batch.as_bytes(), 9, 0);
            let wins = (0..cells.len()).map(|i| d.wins(i)).collect::<Vec<_>>();
            // Admission's decode reused by the apply (#1206), the commit's timestamp filled in
            // afterwards: the same losers.
            let token = d.decode(batch, batch.as_bytes());
            assert_eq!(d.scan(batch, batch.as_bytes(), 9, token), dup);
            assert_eq!(
                (0..cells.len()).map(|i| d.wins(i)).collect::<Vec<_>>(),
                wins
            );
            // A token another decode has replaced since decodes afresh.
            let mut other = BatchBuilder::new();
            other.push(t, f, Kind::Put, b"x", b"y", None, b"w").unwrap();
            let stale = d.decode(batch, batch.as_bytes());
            d.decode(other.batch(), other.batch().as_bytes());
            assert_eq!(d.scan(batch, batch.as_bytes(), 9, stale), dup);
            assert_eq!(
                (0..cells.len()).map(|i| d.wins(i)).collect::<Vec<_>>(),
                wins
            );
            assert_eq!(d.keys.len(), cells.len());
            (dup, wins)
        };
        // A row's cells in order: nothing collapses.
        assert_eq!(
            scan(&[(b"r", b"a", None), (b"r", b"b", None), (b"s", b"a", None)]),
            (false, vec![true, true, true])
        );
        // Out of order with one repeat: the earlier copy loses.
        assert_eq!(
            scan(&[(b"r", b"b", None), (b"r", b"a", None), (b"r", b"b", None)]),
            (true, vec![false, true, true])
        );
        // Increasing but for a repeat next to its first copy (a default timestamp equals the
        // commit's, 9): the sort runs and the first copy loses.
        assert_eq!(
            scan(&[
                (b"r", b"a", None),
                (b"r", b"b", Some(9)),
                (b"r", b"b", None)
            ]),
            (true, vec![true, false, true])
        );
        // Same column at two timestamps is two cells.
        assert_eq!(
            scan(&[(b"r", b"a", Some(3)), (b"r", b"a", Some(4))]),
            (false, vec![true, true])
        );
        // A row written again after another (A, B, A) is a new run, and its repeat of the
        // first run's cell still loses.
        assert_eq!(
            scan(&[(b"r", b"a", None), (b"s", b"a", None), (b"r", b"a", None)]),
            (true, vec![false, true, true])
        );
        // Runs: one per stretch of one table's row; the same row bytes in another table, or
        // the row again after another, start a new one.
        let mut b = BatchBuilder::new();
        for (table, row) in [
            (1, b"r"),
            (1, b"r"),
            (2, b"r"),
            (2, b"s"),
            (2, b"r"),
            (2, b"r"),
        ] {
            b.push(TableId(table), f, Kind::Put, row, b"q", None, b"v")
                .unwrap();
        }
        let mut d = Dedup::default();
        d.decode(b.batch(), b.batch().as_bytes());
        assert_eq!(
            d.keys.iter().map(|k| k.run).collect::<Vec<_>>(),
            [0, 0, 1, 2, 3, 3]
        );
    }

    /// Issue #244: a room wait whose timeout timer saw the clock move sleeps towards a
    /// deadline a stopped clock never reaches, and a shard kicked by each re-check never goes
    /// idle for that timer to be polled again. A re-check timer that gave up on this reading
    /// must be enough to call the clock stopped, or the wait never takes the frozen-clock
    /// path (refused with `Busy`, issue #70) and the shard spins (seen in the public model
    /// suite, seed 53).
    #[test]
    fn a_room_wait_sees_a_stopped_clock_through_its_recheck_timer() {
        let mut wait = StallWait::new(10, TimerState::new());
        assert!(!wait.stopped(50));
        // The timeout timer sleeps; the re-check timer gave up with the clock at 50.
        let recheck = TimerState::new();
        recheck.give_up(50);
        wait.recheck = Some(recheck);
        assert!(wait.stopped(50));
        // Once the clock moves on, it is not stopped any more.
        assert!(!wait.stopped(51));
        // The timeout timer giving up counts as before.
        let wait = StallWait::new(10, TimerState::new());
        wait.timer.give_up(60);
        assert!(wait.stopped(60));
    }

    #[test]
    fn a_retry_waits_for_the_first_refusal_of_the_highest_rank_and_only_its_wake() {
        let (a, b) = (ShardId(0), ShardId(1));
        let mut wait = None;
        RetryWait::note(&mut wait, RetryWait::Tablets);
        assert_eq!(wait, Some(RetryWait::Tablets));
        RetryWait::note(
            &mut wait,
            RetryWait::Room {
                from: a,
                generation: 3,
            },
        );
        // The first room refusal stays; a tablet change never displaces it.
        RetryWait::note(
            &mut wait,
            RetryWait::Room {
                from: b,
                generation: 9,
            },
        );
        RetryWait::note(&mut wait, RetryWait::Tablets);
        let room = RetryWait::Room {
            from: a,
            generation: 3,
        };
        assert_eq!(wait, Some(room));
        // An overlap wait goes before it.
        RetryWait::note(&mut wait, RetryWait::Overlap { from: b });
        RetryWait::note(&mut wait, RetryWait::Overlap { from: a });
        assert_eq!(wait, Some(RetryWait::Overlap { from: b }));
        // Room in a later generation from the same shard wakes a room wait; nothing else does.
        let prio = (7, 11);
        assert!(room.woken_by(a, WakeReason::Room { generation: 4 }, prio));
        assert!(!room.woken_by(a, WakeReason::Room { generation: 3 }, prio));
        assert!(!room.woken_by(b, WakeReason::Room { generation: 4 }, prio));
        // D301: room gone in a later generation wakes it too (to give up), from that shard only.
        assert!(room.woken_by(a, WakeReason::RoomGone { generation: 4 }, prio));
        assert!(!room.woken_by(a, WakeReason::RoomGone { generation: 3 }, prio));
        assert!(!room.woken_by(b, WakeReason::RoomGone { generation: 4 }, prio));
        assert!(!room.woken_by(a, WakeReason::Overlap { priority: prio }, prio));
        // An overlap wait wakes only on that shard's wake for this commit.
        let overlap = RetryWait::Overlap { from: b };
        assert!(overlap.woken_by(b, WakeReason::Overlap { priority: prio }, prio));
        assert!(!overlap.woken_by(b, WakeReason::Overlap { priority: (7, 12) }, prio));
        assert!(!overlap.woken_by(a, WakeReason::Overlap { priority: prio }, prio));
        assert!(!overlap.woken_by(b, WakeReason::Room { generation: 99 }, prio));
        assert!(!RetryWait::Tablets.woken_by(a, WakeReason::Room { generation: 99 }, prio));
    }

    #[test]
    fn a_refused_commit_gives_up_only_at_the_timeout() {
        let timeout = 30_000_000_000;
        assert!(!refusal_gives_up(0, timeout));
        assert!(!refusal_gives_up(timeout - 1, timeout));
        assert!(refusal_gives_up(timeout, timeout));
    }

    #[test]
    fn compaction_backoff_doubles_from_one_second_up_to_a_minute() {
        let base = 1_000_000_000;
        let backoff = |f| backoff_nanos(base, COMPACTION_BACKOFF_CAP, f);
        let secs: Vec<u64> = (1..=9).map(|f| backoff(f) / base).collect();
        assert_eq!(secs, [1, 2, 4, 8, 16, 32, 60, 60, 60]);
        // Never shorter than the first wait, never longer than the cap, at any count.
        assert_eq!(backoff(0), base);
        for f in [64, 65, 1_000, u32::MAX] {
            assert_eq!(backoff(f), 60 * base);
        }
        // A flush's: 10 ms doubling up to 1 s.
        let ms: Vec<u64> = (1..=9)
            .map(|f| backoff_nanos(10_000_000, FLUSH_BACKOFF_CAP, f) / 1_000_000)
            .collect();
        assert_eq!(ms, [10, 20, 40, 80, 160, 320, 640, 1000, 1000]);
    }

    /// #922: a round counts only its part inside the window it ends in.
    #[test]
    fn a_round_counts_its_part_inside_the_window() {
        // Inside the window: all of it.
        assert_eq!(inflight_in_window(3, 100, Some(90)), 3);
        // Begun before the window: from the window's start.
        assert_eq!(inflight_in_window(300, 100, Some(90)), 10);
        // No window yet, or a clock behind the start: the span as is.
        assert_eq!(inflight_in_window(300, 100, None), 300);
        assert_eq!(inflight_in_window(300, 80, Some(90)), 300);
    }
}

#[cfg(test)]
mod message_size {
    /// Every queued message takes the size of the largest `ShardMsg` variant, and the
    /// channel zeroes and copies whole slots (#64: 264 bytes cost about 270 instructions of
    /// `memset` per commit). Keep a single-shard commit the largest variant, and small:
    /// box rare, large fields instead of growing it.
    #[test]
    fn a_shard_message_stays_small() {
        assert!(
            std::mem::size_of::<super::ShardMsg>() <= 144,
            "ShardMsg grew to {} bytes",
            std::mem::size_of::<super::ShardMsg>()
        );
    }
}

/// A stored counter value's `i64`: `ValueTag::I64` and 8 little-endian bytes, as the `i64`
/// add operator reads its operands and base (D314).
fn decode_i64(stored: &[u8]) -> Option<i64> {
    match stored {
        [tag, rest @ ..] if *tag == pigeonhole_format::value::ValueTag::I64 as u8 => {
            <[u8; 8]>::try_from(rest).ok().map(i64::from_le_bytes)
        }
        _ => None,
    }
}

/// The operands a returning fold reads before it leaves its value as a checkpoint (D314):
/// perf287's sweep on #1440 found 8 cheapest on a hot cell (4: +1.2%, 16: +1.9%).
const RETURN_CHECKPOINT_STEPS: u64 = 8;
