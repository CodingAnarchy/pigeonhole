//! The index (D306): writes, inline split and merge, search, and verification.

use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use pigeonhole::{
    Element, ErrorCode, Family, KeySet, KeysRead, Pigeonhole, PigeonholeReader, ReadTable,
    RetryPolicy, Scan, Snapshot, Table, Transaction, Vector, VectorSpec,
};

use crate::layout::{
    CEN, CNT, GLOBAL, LAYOUT, LIST, MAP, MARK, META, NEXT, OPTS, VEC, VERSION, centroid_row,
    count_row, list_of, list_row, map_row, queue_row, scramble,
};
use crate::point::{Input, Plan, Point, Stored, distance, two_means, unit};
use crate::rebalancer::{Rebalancer, Signal};
use crate::{Error, Result};

/// A list row stays at most this large (D306 §1): the target list length is scaled down
/// for large vectors so `2 × target` vectors fit.
const MAX_LIST_BYTES: u64 = 4 << 20;
/// Attempts of one split or merge before it leaves the list for the next trigger (rev 3 S1).
const ATTEMPTS: usize = 4;
/// Centroid reloads an insert or delete makes before it gives up with `Conflict`.
const RELOADS: usize = 32;
/// Splits and merges one insert or delete runs after its commit, at most; the rest stay
/// queued for the next call.
const MAINTENANCE_PER_CALL: usize = 16;
/// A split reads its list whole while the list holds at most this many list rows' worth of
/// vectors: as many as the split holds in [`MAX_LIST_BYTES`] each, or its split length
/// ([`Index::max_list_len`]) if that is more. A longer list (a skewed bulk load, or a list that outgrew a background rebalancer)
/// is split from a sample of that many vectors and moved a page of one split length at a
/// time (#1824); phase 2 reads a neighbour that many vectors at a time. Counted in bytes,
/// not split lengths, so an index with a short target still splits a long but small list,
/// and moves a neighbour's vectors, in one transaction (#1879).
const SPLIT_WHOLE_LISTS: u64 = 4;
/// What a split holds per vector beyond its point's elements: the `Point` and the id's `Vec`
/// headers, their two allocations, and a short id (perf287's S1 on #1881).
const HELD_PER_VECTOR: u64 = 96;

/// An index's options, fixed when it is created ([`Index::create`]) and stored with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexOptions {
    target: u32,
    nprobe: u32,
    reassign: u32,
    rebalance: Rebalance,
}

/// Who splits and merges an index's lists (D306 §3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum Rebalance {
    /// Inside the insert or delete that took the list out of its bounds, before the call
    /// returns: the writer pays for the split.
    #[default]
    Inline,
    /// In a [`Rebalancer`]: a write marks the list and returns, and the rebalancer splits or
    /// merges it soon after. [`Index::open`] runs one on a thread of the crate's own;
    /// [`Index::open_with_rebalancer`] hands it to the application instead. Until it runs,
    /// a list may hold more than [`Index::max_list_len`] vectors, which costs searches that
    /// probe it, never their correctness.
    Background,
}

impl Default for IndexOptions {
    fn default() -> Self {
        Self {
            target: 1000,
            nprobe: 24,
            reassign: 2,
            rebalance: Rebalance::Inline,
        }
    }
}

impl IndexOptions {
    /// The defaults: lists of about 1,000 vectors, 24 lists probed per search (95.8%
    /// recall@10 on SIFT1M, D306 PR 3), and 2
    /// neighbouring lists reassigned after a split.
    pub fn new() -> Self {
        Self::default()
    }

    /// The length a list is kept near (at least 4): a list splits above twice this, and
    /// merges into its nearest neighbour below a quarter of it. Scaled down for large
    /// vectors, so a list row stays within 4 MiB.
    pub fn target_list_len(mut self, n: u32) -> Self {
        self.target = n;
        self
    }

    /// Lists a search probes unless it says otherwise ([`Search::nprobe`]; at least 1).
    /// Fixed when the index is created, like every option here. The default, 24, gave
    /// 95.8% recall@10 on SIFT1M; recall depends on the data, so measure your own.
    pub fn nprobe(mut self, n: u32) -> Self {
        self.nprobe = n;
        self
    }

    /// Neighbouring lists a split re-examines for vectors now nearer one of its two new
    /// centroids (SPFresh's LIRE; 0 turns it off). It improves clustering, not correctness.
    pub fn reassign_neighbours(mut self, r: u32) -> Self {
        self.reassign = r;
        self
    }

    /// Who splits and merges the lists ([`Rebalance::Inline`] by default).
    pub fn rebalance(mut self, r: Rebalance) -> Self {
        self.rebalance = r;
        self
    }

    /// Who splits and merges the lists.
    pub fn rebalance_mode(&self) -> Rebalance {
        self.rebalance
    }

    fn checked(mut self, spec: &VectorSpec) -> Result<Self> {
        if self.target < 4 || self.nprobe == 0 {
            return Err(Error::InvalidArgument(format!(
                "index options: the target list length must be at least 4 and nprobe at least \
                 1, not {} and {}",
                self.target, self.nprobe
            )));
        }
        // A vector's stored bytes: halves are two bytes a dimension (#1882: they were
        // counted at one, so a half index's lists could reach twice the row bound). The
        // target is stored with the index, so an index created before keeps its own; its
        // rows can reach 8 MiB, which is a larger read, not a refusal.
        let dim = u64::from(spec.dim());
        let bytes = match spec.element() {
            Element::F32 => 4 * dim,
            Element::F16 | Element::BF16 => 2 * dim,
            Element::I8 => dim,
            Element::Bit => dim / 8,
            // A later element type: counted at `f32`'s size until it's sized here.
            _ => 4 * dim,
        };
        let cap = (MAX_LIST_BYTES / (2 * bytes.max(1))).max(4);
        self.target = self.target.min(u32::try_from(cap).unwrap_or(u32::MAX));
        Ok(self)
    }

    /// Version 2: version 1's three `u32`s, then the rebalance mode (0 inline, 1
    /// background). Version 1 (PR 1) decodes as inline.
    fn encode(&self) -> Vec<u8> {
        let mut out = vec![2];
        for v in [self.target, self.nprobe, self.reassign] {
            out.extend_from_slice(&v.to_le_bytes());
        }
        out.push(match self.rebalance {
            Rebalance::Inline => 0,
            Rebalance::Background => 1,
        });
        out
    }

    fn decode(b: &[u8]) -> Option<Self> {
        let (rest, rebalance) = match b {
            [1, rest @ ..] => (rest, Rebalance::Inline),
            [2, rest @ .., 0] => (rest, Rebalance::Inline),
            [2, rest @ .., 1] => (rest, Rebalance::Background),
            _ => return None,
        };
        let (words, []) = rest.as_chunks::<4>() else {
            return None;
        };
        let [target, nprobe, reassign] = words else {
            return None;
        };
        Some(Self {
            target: u32::from_le_bytes(*target),
            nprobe: u32::from_le_bytes(*nprobe),
            reassign: u32::from_le_bytes(*reassign),
            rebalance,
        })
    }
}

/// One result of a [`Search`]: the id given at insert, and its distance to the query under
/// the index's metric (smaller is nearer), as [`VectorSpec`]'s `distance_*` give it.
///
/// Hits at an equal distance come back in the order of the lists that hold them, then by
/// id, as `nearest_*` orders a list's row then its qualifiers. That order is fixed at a
/// snapshot, but a split can move a tied id to another list, so which of several tied ids
/// makes the cut at `k` can change from one layout to the next.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Hit {
    /// The vector's id.
    pub id: Vec<u8>,
    /// Its distance to the query.
    pub distance: f64,
}

/// What a cell of a vector index's table is to a tail replay
/// ([`Index::tail_cell`]). Hidden: not part of the API, outside the semver promise.
#[cfg(feature = "__unstable-tail-replay")]
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TailCell<'a> {
    /// `L{list}:vec:{id}`: a list's vector of `id`.
    Vector(&'a [u8]),
    /// `M{id}:map:l`: `id`'s mapping.
    Mapping(&'a [u8]),
    /// A cell the index's own writes make.
    Other,
}

/// What [`Index::replay_in`] came to. Hidden: not part of the API, outside the semver
/// promise.
#[cfg(feature = "__unstable-tail-replay")]
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TailReplayed {
    /// Written through the index's path.
    Applied,
    /// `M{id}` here has something newer: nothing written.
    Superseded,
}

/// One transaction's writes to an index ([`Index::insert_f32_in`] and its forms,
/// [`Index::delete_in`]): make one per transaction with [`Placed::new`], pass it to each
/// write, and to [`Index::after_commit`] once the transaction commits.
///
/// A transaction's reads don't see its own writes, so the index remembers here where it
/// put each id: a second write of an id in the same transaction (an upsert, a delete after
/// an insert, an insert after a delete) acts on that, not on the snapshot (cli692's B1 on
/// #1412). Writes of one transaction through two `Placed` lose that, so use one.
///
/// **Make it inside the transaction's body** (the closure
/// [`Pigeonhole::transact`](pigeonhole::Pigeonhole::transact) runs), so a retried attempt
/// starts with a fresh one: one made outside would carry an aborted attempt's record into
/// the retry. A `Placed` belongs to the index its first write used; using it with another
/// index is [`Error::InvalidArgument`] (cli692's C1 and C2).
#[derive(Debug, Clone, Default)]
#[must_use = "pass it to Index::after_commit once the transaction commits; dropping it only delays a split or merge until the next write to its lists"]
pub struct Placed {
    lists: Vec<u32>,
    /// Each id this transaction wrote: the list it's in now, or `None` once deleted.
    ids: HashMap<Vec<u8>, Option<u32>>,
    /// This transaction created list 0 (the index was empty at its snapshot).
    bootstrapped: bool,
    /// The index it belongs to, set by its first write. A `Weak` keeps the shared state's
    /// allocation reserved, so another index can't reuse its address while this lives
    /// (cli692 on #1412).
    index: Option<std::sync::Weak<Inner>>,
}

impl PartialEq for Placed {
    fn eq(&self, other: &Self) -> bool {
        self.lists == other.lists
            && self.ids == other.ids
            && self.bootstrapped == other.bootstrapped
            && match (&self.index, &other.index) {
                (None, None) => true,
                (Some(a), Some(b)) => a.ptr_eq(b),
                _ => false,
            }
    }
}

impl Eq for Placed {}

// A `Placed` crosses threads with the transaction it records (cli692 on #1412).
const _: fn() = || {
    fn send<T: Send + Sync>() {}
    send::<Placed>();
};

impl Placed {
    /// No writes yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Binds this record to `index` on first use; another index is `InvalidArgument`.
    fn bind(&mut self, index: &Index) -> Result<()> {
        match &self.index {
            None => {
                self.index = Some(Arc::downgrade(&index.inner));
                Ok(())
            }
            Some(i) if std::ptr::eq(i.as_ptr(), Arc::as_ptr(&index.inner)) => Ok(()),
            Some(_) => Err(Error::InvalidArgument(
                "a Placed records one index's writes: make one per index and transaction".into(),
            )),
        }
    }

    fn wrote(&mut self, id: &[u8], now: Option<u32>, lists: impl IntoIterator<Item = u32>) {
        for l in lists {
            if !self.lists.contains(&l) {
                self.lists.push(l);
            }
        }
        self.ids.insert(id.to_vec(), now);
    }
}

/// What a bulk load did ([`Index::bulk_load_f32`] and its forms).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct BulkStats {
    /// Vectors written (a repeated id counts once per occurrence).
    pub vectors: u64,
    /// Lists k-means made before the load (splits and merges may change the count after).
    pub lists: u32,
}

/// Vectors a bulk load clusters to choose its lists: the first this many it reads.
const BULK_SAMPLE: usize = 50_000;
/// Vectors per transaction when a bulk load writes a list.
const BULK_BATCH: usize = 256;
/// Lloyd iterations of a bulk load's k-means.
const KMEANS_ITERATIONS: usize = 10;

/// Counts from [`Index::verify`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct IndexStats {
    /// Each list's length, in list order.
    pub list_lens: Vec<u64>,
    /// Vectors in the index.
    pub vectors: u64,
}

/// An IVF index over one table (D306). Cheap to clone; clones share the centroid cache.
///
/// ```
/// use pigeonhole::{Element, Metric, Options, Pigeonhole, VectorSpec};
/// use pigeonhole_vector::{Index, IndexOptions};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let dir = pigeonhole::doc_support::temp_dir();
/// let db = Pigeonhole::open(dir.join("app.phdb"), Options::default())?;
/// let spec = VectorSpec::new(2, Element::F32, Metric::L2)?;
/// let index = Index::create(&db, "points", spec, IndexOptions::new().target_list_len(4))?;
/// for i in 0..40u32 {
///     let x = i as f32;
///     index.insert_f32(&i.to_be_bytes(), &[x, -x])?;
/// }
/// let hits = index.search_f32(&[10.2, -10.2], 3).nprobe(2).run()?;
/// assert_eq!(hits[0].id, 10u32.to_be_bytes());
///
/// assert!(index.delete(&10u32.to_be_bytes())?);
/// let stats = index.verify()?;
/// assert_eq!(stats.vectors, 39);
/// # db.close()?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Index {
    inner: Arc<Inner>,
    /// Counts the application's handles: a rebalancer's own temporary handle has a token of
    /// its own, so it can tell when every application handle is gone (simp724's R1 on
    /// #1271).
    user: Arc<()>,
}

impl std::fmt::Debug for Index {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Index")
            .field("table", &self.inner.table.name())
            .field("spec", &self.inner.spec)
            .field("options", &self.inner.opts)
            .finish_non_exhaustive()
    }
}

pub(crate) struct Inner {
    db: Pigeonhole,
    table: Table,
    spec: VectorSpec,
    /// The centroid family's spec: `f32` of the index's dimension and metric, or the
    /// index's own for bits (rev 2 S1).
    cen: VectorSpec,
    opts: IndexOptions,
    /// The centroids as last loaded at the current layout (rev 3 S4).
    layout: RwLock<Arc<Layout>>,
    /// Lists with a split or merge running in this process (rev 4).
    in_flight: Mutex<HashSet<u32>>,
    /// Lists to check against their bounds: after writes, and found by `open` (rev 3 M3).
    pending: Mutex<VecDeque<u32>>,
    /// Wakes the background rebalancer, and tells it when the last handle is gone.
    signal: Arc<Signal>,
    /// The crate's rebalancing thread was started for this index ([`Index::open`] in
    /// background mode): one per index, however many opens share it (#1268 item 8).
    thread: AtomicBool,
}

impl Inner {
    /// Whether the crate's rebalancing thread was started for this index (an inspection
    /// helper for `hooks`).
    #[cfg(feature = "__unstable-hooks")]
    pub(crate) fn thread_started(&self) -> bool {
        self.thread.load(Ordering::Acquire)
    }

    pub(crate) fn db(&self) -> &Pigeonhole {
        &self.db
    }

    /// Whether this is still the index its table name names: its options row reads through
    /// its own table handle. A dropped table (perhaps created again since) or a closed
    /// database refuses the read (the registry's stale-entry check, #1268 item 8).
    pub(crate) fn is_live(&self) -> bool {
        matches!(self.table.get(GLOBAL, META, OPTS), Ok(Some(_)))
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.signal.close();
    }
}

/// The centroids at one snapshot.
#[derive(Debug)]
struct Layout {
    seqno: u64,
    /// `G:layout`: centroids change only with it.
    version: u64,
    /// By list id.
    lists: Vec<List>,
}

#[derive(Debug)]
struct List {
    id: u32,
    version: u64,
    centroid: Vector,
    point: Point,
}

impl Layout {
    fn list(&self, id: u32) -> Option<&List> {
        self.lists
            .binary_search_by_key(&id, |l| l.id)
            .ok()
            .map(|i| &self.lists[i])
    }

    /// The `n` lists nearest `p`, nearest first, ties by list id, leaving out `skip`.
    fn nearest(&self, cen: &VectorSpec, p: &Point, n: usize, skip: &[u32]) -> Result<Vec<u32>> {
        let mut all = Vec::with_capacity(self.lists.len());
        for l in self.lists.iter().filter(|l| !skip.contains(&l.id)) {
            all.push((distance(cen, p, &l.centroid)?, l.id));
        }
        all.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        Ok(all.into_iter().take(n).map(|(_, id)| id).collect())
    }
}

/// How a transaction body ends besides committing.
enum Tx {
    Db(pigeonhole::Error),
    /// The layout it acted on is gone: reload the centroids and try again, or stop.
    Stale,
    Fail(Error),
}

impl From<pigeonhole::Error> for Tx {
    fn from(e: pigeonhole::Error) -> Self {
        Tx::Db(e)
    }
}

impl From<Error> for Tx {
    fn from(e: Error) -> Self {
        Tx::Fail(e)
    }
}

impl From<Tx> for Error {
    fn from(t: Tx) -> Self {
        match t {
            Tx::Db(e) => Error::Db(e),
            Tx::Stale => Error::Conflict("the index's layout changed".into()),
            Tx::Fail(e) => e,
        }
    }
}

/// A retry's pause: 5 µs doubling, at most 1 ms.
fn backoff(attempt: usize) -> Duration {
    Duration::from_micros(5u64 << attempt.min(8)).min(Duration::from_millis(1))
}

fn is_conflict(t: &Tx) -> bool {
    matches!(t, Tx::Db(e) if e.code() == ErrorCode::Conflict)
}

/// The engine refused the transaction as more than a shard's memtable arena takes (about
/// half of `Options::memtable_budget`): a split or phase 2 that moved a whole list in one
/// then moves it a page at a time (audit120's S1 on #1881).
fn is_too_large(t: &Tx) -> bool {
    matches!(t, Tx::Db(e) if e.code() == ErrorCode::BatchTooLarge)
}

/// A transaction's snapshot shows `M{id}` naming a list with no centroid. A merge moves a
/// list's vectors and mappings and deletes its centroid in one transaction that reads the
/// list's whole row, so no consistent snapshot shows this: it's what `verify` reports as
/// corruption (cli692's B2 on #1412).
fn unmapped() -> Error {
    corrupt("a mapping names a list with no centroid")
}

fn corrupt(what: &str) -> Error {
    Error::Corruption(what.to_owned())
}

/// The centroid family's spec for an index of `spec` (rev 2 S1).
fn centroid_spec(spec: &VectorSpec) -> Result<VectorSpec> {
    match spec.element() {
        Element::Bit => Ok(*spec),
        // Half indexes keep `f32` centroids too (#1268 item 7): a mean of halves isn't a half.
        Element::F32 | Element::I8 | Element::F16 | Element::BF16 => {
            Ok(VectorSpec::new(spec.dim(), Element::F32, spec.metric())?)
        }
        other => Err(Error::InvalidArgument(format!(
            "an index of {other:?} vectors is not supported"
        ))),
    }
}

fn read_u64(
    tx: &mut Transaction,
    t: &Table,
    row: &[u8],
    family: &str,
    q: &[u8],
) -> std::result::Result<Option<u64>, Tx> {
    match tx.get(t, row, family, q)? {
        None => Ok(None),
        Some(c) => c
            .as_u64()
            .map(Some)
            .ok_or_else(|| Tx::Fail(corrupt("an index counter or version is not an integer"))),
    }
}

/// `C{list}:meta:v`, or `None` when the list doesn't exist (merged away, rev 3 M1).
fn read_version(
    tx: &mut Transaction,
    t: &Table,
    list: u32,
) -> std::result::Result<Option<u64>, Tx> {
    read_u64(tx, t, &centroid_row(list), META, VERSION)
}

/// `M{id}`: the list holding `id`.
fn read_list_of(
    tx: &mut Transaction,
    t: &Table,
    id: &[u8],
) -> std::result::Result<Option<u32>, Tx> {
    read_u64(tx, t, &map_row(id), MAP, LIST)?
        .map(|l| u32::try_from(l).map_err(|_| Tx::Fail(corrupt("a mapping names no list"))))
        .transpose()
}

/// The vector `id` holds in the list row `row`, read in the transaction (rev 4 N1).
fn read_stored(
    tx: &mut Transaction,
    t: &Table,
    row: &[u8],
    id: &[u8],
) -> std::result::Result<Option<Stored>, Tx> {
    match tx.get(t, row, VEC, id)? {
        None => Ok(None),
        Some(c) => {
            let v = c
                .as_vector()
                .ok_or_else(|| Tx::Fail(corrupt("a list column is not a vector")))?;
            Ok(Some(Stored::of(v)?))
        }
    }
}

/// The timestamp of `id`'s mapping `M{id}:map:l`, read in the transaction; `None` when `id`
/// has none.
///
/// A move (a split, a phase 2 reassign, a merge) rewrites the mapping at this timestamp,
/// not its own (D336 Amendment 3, V1). So `M{id}`'s newest version is always the id's last
/// client insert, upsert or delete, which a tail replay's "nothing newer" check reads.
/// The moved vector itself takes the move's timestamp: its old list keeps a delete marker,
/// and a marker hides every version at or below its timestamp whatever the commit order
/// (FORMAT.md §2), so a vector moved back into that list at its old timestamp would stay
/// hidden. The mapping takes no marker but a client's delete, and a live id's mapping
/// is always newer than that.
fn read_map_ts(tx: &mut Transaction, t: &Table, id: &[u8]) -> std::result::Result<Option<u64>, Tx> {
    Ok(tx.get(t, &map_row(id), MAP, LIST)?.map(|c| c.timestamp()))
}

/// `id`'s mapping to `list`, at `at`, or at the commit's timestamp with `None`.
///
/// - A move writes it at the mapping's stored timestamp ([`read_map_ts`]). A vector with no
///   mapping (none in a well-formed index; [`Index::verify`] reports one) still moves, and
///   gets one at the move's own timestamp, as every move wrote it before D336 V1: a move
///   heals it, in split, reassign and merge alike (feed1248's nit on #2277).
/// - A client's write writes it at the commit's timestamp, and a tail replay of one
///   ([`Index::replay_in`]) at the tail write's: it is that client's write, so `M{id}`
///   keeps saying when the id was last written (ai1249 on D336 PR 3b).
fn put_map(tx: &mut Transaction, t: &Table, id: &[u8], at: Option<u64>, list: u32) {
    match at {
        Some(at) => tx.put_u64_at(t, &map_row(id), MAP, LIST, at, u64::from(list)),
        None => tx.put_u64(t, &map_row(id), MAP, LIST, u64::from(list)),
    };
}

/// Writes `id`'s vector into list `l`, moving it out of `old` (the list `id` is in) when
/// that's another list. The caller has read `l`'s version in `tx`. With `check_old` (`old`
/// came from `M{id}` at `tx`'s snapshot) this reads `old`'s version, and a mapping to a
/// list with no centroid is `Stale`; without it, `old` is the list this transaction itself
/// wrote `id` to. The mapping is written at `map_at` ([`put_map`]): `None`, the commit's
/// timestamp, but for a tail replay's.
#[allow(clippy::too_many_arguments)]
fn write_into(
    tx: &mut Transaction,
    t: &Table,
    l: u32,
    old: Option<u32>,
    check_old: bool,
    id: &[u8],
    v: Input<'_>,
    map_at: Option<u64>,
) -> std::result::Result<(), Tx> {
    match old {
        // An upsert within its list (M2): the vector, and the mapping again at this
        // commit's timestamp, so `M{id}`'s newest version is this write ([`read_map_ts`]).
        Some(o) if o == l => {
            v.put(tx, t, &list_row(l), id);
            put_map(tx, t, id, map_at, l);
        }
        Some(o) => {
            if check_old && read_version(tx, t, o)?.is_none() {
                return Err(Tx::Stale);
            }
            tx.delete_column(t, &list_row(o), VEC, id);
            v.put(tx, t, &list_row(l), id);
            put_map(tx, t, id, map_at, l);
            tx.incr(t, &count_row(o), CNT, b"", -1)
                .incr(t, &count_row(l), CNT, b"", 1);
        }
        None => {
            v.put(tx, t, &list_row(l), id);
            put_map(tx, t, id, map_at, l);
            tx.incr(t, &count_row(l), CNT, b"", 1);
        }
    }
    Ok(())
}

/// The bootstrap's writes: list 0, centred on `centroid`, holding `id`. The caller has read
/// `G:meta:next` as 0 in `tx`. The mapping is written at `map_at`, as in [`write_into`].
fn write_bootstrap(
    tx: &mut Transaction,
    t: &Table,
    centroid: &Point,
    id: &[u8],
    v: Input<'_>,
    map_at: Option<u64>,
) {
    put_centroid(tx, t, 0, centroid);
    tx.put_u64(t, &centroid_row(0), META, VERSION, 1)
        .put_u64(t, GLOBAL, META, NEXT, 1)
        .put_u64(t, GLOBAL, META, LAYOUT, 1);
    v.put(tx, t, &list_row(0), id);
    put_map(tx, t, id, map_at, 0);
    tx.incr(t, &count_row(0), CNT, b"", 1);
}

fn put_centroid(tx: &mut Transaction, t: &Table, list: u32, c: &Point) {
    let row = centroid_row(list);
    match c {
        Point::F32(x) => tx.put_vector_f32(t, &row, CEN, b"", x),
        Point::Bits(b) => tx.put_vector_bits(t, &row, CEN, b"", b),
    };
}

/// The centroids at `s`.
/// The reads a search and a centroid load make, from the writer's table or a reader
/// process's (#1268 item 5, [`ReadIndex`]).
pub(crate) trait Rows: Sync {
    /// `G:layout` at `s`.
    fn layout_version(&self, s: &Snapshot) -> Result<u64>;
    /// [`layout_version`](Self::layout_version), without blocking on the device.
    #[cfg(feature = "async")]
    fn layout_version_async(&self, s: &Snapshot) -> pigeonhole::nonblocking::GetFuture;
    /// Every `C{list}` row's centroid and metadata.
    fn centroids(&self) -> Scan<'_>;
    /// The rows of `keys`.
    fn rows_of<'t>(&'t self, keys: &KeySet) -> KeysRead<'t>;
}

impl Rows for Table {
    fn layout_version(&self, s: &Snapshot) -> Result<u64> {
        Ok(self
            .get_at(s, GLOBAL, META, LAYOUT)?
            .and_then(|c| c.as_u64())
            .unwrap_or(0))
    }
    #[cfg(feature = "async")]
    fn layout_version_async(&self, s: &Snapshot) -> pigeonhole::nonblocking::GetFuture {
        self.get_at_async(s, GLOBAL, META, LAYOUT)
    }
    fn centroids(&self) -> Scan<'_> {
        self.scan_prefix(b"C").families([CEN, META])
    }
    fn rows_of<'t>(&'t self, keys: &KeySet) -> KeysRead<'t> {
        self.keys(keys)
    }
}

impl Rows for ReadTable {
    fn layout_version(&self, s: &Snapshot) -> Result<u64> {
        Ok(self
            .get_at(s, GLOBAL, META, LAYOUT)?
            .and_then(|c| c.as_u64())
            .unwrap_or(0))
    }
    #[cfg(feature = "async")]
    fn layout_version_async(&self, s: &Snapshot) -> pigeonhole::nonblocking::GetFuture {
        self.get_at_async(s, GLOBAL, META, LAYOUT)
    }
    fn centroids(&self) -> Scan<'_> {
        self.scan_prefix(b"C").families([CEN, META])
    }
    fn rows_of<'t>(&'t self, keys: &KeySet) -> KeysRead<'t> {
        self.keys(keys)
    }
}

fn load(t: &impl Rows, cen: &VectorSpec, s: &Snapshot) -> Result<Layout> {
    let version = t.layout_version(s)?;
    let mut lists = Vec::new();
    for row in t.centroids().snapshot(s).iter()? {
        lists.push(list_of_row(&row?, cen)?);
    }
    Ok(Layout {
        seqno: s.seqno(),
        version,
        lists,
    })
}

/// The centroids at `s`, as [`load`] reads them, without blocking on the device.
#[cfg(feature = "async")]
async fn load_async(t: &impl Rows, cen: &VectorSpec, s: &Snapshot) -> Result<Layout> {
    use futures_core::Stream;
    let version = t
        .layout_version_async(s)
        .await?
        .and_then(|c| c.as_u64())
        .unwrap_or(0);
    let mut rows = std::pin::pin!(t.centroids().snapshot(s).stream());
    let mut lists = Vec::new();
    while let Some(row) = std::future::poll_fn(|cx| rows.as_mut().poll_next(cx)).await {
        lists.push(list_of_row(&row?, cen)?);
    }
    Ok(Layout {
        seqno: s.seqno(),
        version,
        lists,
    })
}

/// The layout at `s` for a search: the shared cache when `G:layout` still matches it, else
/// a fresh load, which replaces the cache when the search is at the current snapshot and the
/// cache is older (rev 3 S4).
fn layout_at(
    t: &impl Rows,
    cen: &VectorSpec,
    cache: &RwLock<Arc<Layout>>,
    s: &Snapshot,
    current: Option<&dyn Fn() -> Option<u64>>,
) -> Result<Arc<Layout>> {
    let shared = cached(cache);
    if t.layout_version(s)? == shared.version {
        return Ok(shared);
    }
    Ok(adopt(cache, load(t, cen, s)?, current))
}

/// [`layout_at`], without blocking on the device.
#[cfg(feature = "async")]
async fn layout_at_async(
    t: &impl Rows,
    cen: &VectorSpec,
    cache: &RwLock<Arc<Layout>>,
    s: &Snapshot,
    current: Option<&(dyn Fn() -> Option<u64> + Sync)>,
) -> Result<Arc<Layout>> {
    let shared = cached(cache);
    let version = t
        .layout_version_async(s)
        .await?
        .and_then(|c| c.as_u64())
        .unwrap_or(0);
    if version == shared.version {
        return Ok(shared);
    }
    // Converted after the await: the future holds only the `Sync` reference across it.
    let fresh = load_async(t, cen, s).await?;
    Ok(adopt(
        cache,
        fresh,
        current.map(|f| f as &dyn Fn() -> Option<u64>),
    ))
}

fn cached(cache: &RwLock<Arc<Layout>>) -> Arc<Layout> {
    Arc::clone(&cache.read().unwrap_or_else(PoisonError::into_inner))
}

/// A layout a search loaded replaces the shared cache when the search is at the current
/// snapshot (`latest` given: the latest visible seqno now) and the cache is older (rev 3
/// S4), so a slower search at an earlier snapshot never overwrites a newer layout. Or when
/// the cache is from **beyond** the latest visible seqno: commits the writer lost (a
/// restart after a power loss took a visible tail, perf287 on #1385). The cache then can't
/// be current, and without this every search would reload the centroids until the writer
/// passed the lost seqno again.
fn adopt(
    cache: &RwLock<Arc<Layout>>,
    fresh: Layout,
    latest: Option<&dyn Fn() -> Option<u64>>,
) -> Arc<Layout> {
    let fresh = Arc::new(fresh);
    if let Some(latest) = latest {
        let mut w = cache.write().unwrap_or_else(PoisonError::into_inner);
        if fresh.seqno >= w.seqno || latest().is_some_and(|now| w.seqno > now) {
            *w = Arc::clone(&fresh);
        }
    }
    fresh
}

/// One `C{list}` row's list.
fn list_of_row(row: &pigeonhole::Row, cen: &VectorSpec) -> Result<List> {
    let id = list_of(row.key()).ok_or_else(|| corrupt("a centroid row key"))?;
    let v = row
        .get(CEN, b"")
        .and_then(|c| c.as_vector())
        .ok_or_else(|| corrupt("a list has no centroid"))?;
    let point = Point::of(v);
    let version = row
        .get(META, VERSION)
        .and_then(|c| c.as_u64())
        .ok_or_else(|| corrupt("a list has no version"))?;
    Ok(List {
        id,
        version,
        centroid: point.to_vector(cen.dim())?,
        point,
    })
}

/// `k` centroids of `points` by Lloyd's k-means (D306 §5), seeded deterministically with
/// evenly spaced points; a cluster that empties keeps its centroid.
fn kmeans(cen: &VectorSpec, points: &[Point], k: usize) -> Result<Vec<Point>> {
    let metric = cen.metric();
    let dim = cen.dim();
    let mut centroids: Vec<Point> = (0..k)
        .map(|i| crate::point::unit(metric, points[i * points.len() / k].clone()))
        .collect();
    let mut owner = vec![0usize; points.len()];
    for _ in 0..KMEANS_ITERATIONS {
        let vectors = centroids
            .iter()
            .map(|c| c.to_vector(dim))
            .collect::<Result<Vec<_>>>()?;
        let mut changed = false;
        for (p, o) in points.iter().zip(owner.iter_mut()) {
            let mut best = (f64::INFINITY, 0);
            for (j, c) in vectors.iter().enumerate() {
                let d = distance(cen, p, c)?;
                if d < best.0 {
                    best = (d, j);
                }
            }
            changed |= *o != best.1;
            *o = best.1;
        }
        for (j, c) in centroids.iter_mut().enumerate() {
            let members = points
                .iter()
                .zip(&owner)
                .filter(|(_, o)| **o == j)
                .map(|(p, _)| p);
            if let Some(m) = crate::point::mean(metric, members) {
                *c = m;
            }
        }
        if !changed {
            break;
        }
    }
    Ok(centroids)
}

/// What a split read of its list ([`Index::split_read`]).
enum SplitRead {
    /// The list whole: its ids and points, in id order.
    Whole(Vec<Vec<u8>>, Vec<Point>),
    /// A uniform sample of the `seen` vectors the list held.
    Sample { points: Vec<Point>, seen: u64 },
}

/// Which vectors a split from a sample moves to the new list ([`Index::split_paged`]): those
/// nearer `go` than `stay` by more than the sample's cut, the cut that moves the share of
/// the sample `two_means` moved (with its bound on each side). Or, where `two_means` fell
/// back to splitting by order (no two centroids, or too few to keep both sides in bounds),
/// the second half of the list in id order.
enum Rule {
    /// `tied`: when the sample's margins tie at the cut (duplicate vectors, from which
    /// `two_means` filled a short side by index), the share of those at the cut that move,
    /// spread evenly over them in id order (audit120's N1 on #1861, and #1868: counted
    /// among the tied vectors, not the whole list, so duplicates at a regular stride in id
    /// order can't all move or all stay).
    Margin {
        stay: Vector,
        go: Vector,
        cut: f64,
        tied: Option<f64>,
    },
    Order {
        half: u64,
    },
}

impl Rule {
    fn of(cen: &VectorSpec, sample: &[Point], plan: &Plan, seen: u64) -> Result<Rule> {
        let k = plan.moving.len();
        if plan.stay == plan.go || k == 0 || k >= sample.len() {
            return Ok(Rule::Order { half: seen / 2 });
        }
        let dim = cen.dim();
        let (stay, go) = (plan.stay.to_vector(dim)?, plan.go.to_vector(dim)?);
        let mut margins = sample
            .iter()
            .map(|p| Ok(distance(cen, p, &go)? - distance(cen, p, &stay)?))
            .collect::<Result<Vec<f64>>>()?;
        margins.sort_by(f64::total_cmp);
        if margins[k - 1] == margins[k] {
            let cut = margins[k];
            let below = margins.partition_point(|m| *m < cut);
            let at = margins[below..].partition_point(|m| *m == cut);
            return Ok(Rule::Margin {
                stay,
                go,
                cut,
                tied: Some((k - below) as f64 / at as f64),
            });
        }
        let cut = (margins[k - 1] + margins[k]) / 2.0;
        Ok(Rule::Margin {
            stay,
            go,
            cut,
            tied: None,
        })
    }

    /// Whether `p`, the next vector of the list in id order after `place`, moves; `place`
    /// then counts it.
    fn moves(&self, cen: &VectorSpec, p: &Point, place: &mut Place) -> Result<bool> {
        let position = place.position;
        place.position += 1;
        Ok(match self {
            Rule::Margin {
                stay,
                go,
                cut,
                tied,
            } => {
                let m = distance(cen, p, go)? - distance(cen, p, stay)?;
                match tied {
                    // Every vector at the cut whose index among them steps `share × index`
                    // up a whole number: that share of them, evenly.
                    Some(share) if m == *cut => {
                        let i = place.tied;
                        place.tied += 1;
                        let at = |i: u64| (i as f64 * share).floor();
                        at(i + 1) > at(i)
                    }
                    _ => m < *cut,
                }
            }
            Rule::Order { half } => position >= *half,
        })
    }
}

/// How far a paged split's pass is through its list ([`Rule::moves`]): the vectors seen in id
/// order, and how many of them were at a tied cut.
#[derive(Debug, Clone, Copy, Default)]
struct Place {
    position: u64,
    tied: u64,
}

/// SplitMix64: the reservoir sample's generator, deterministic per list.
fn splitmix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Removes its list from the in-flight set when the split or merge ends, however it ends.
struct Claim<'a> {
    set: &'a Mutex<HashSet<u32>>,
    list: u32,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.set
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.list);
    }
}

impl Index {
    /// Creates the index `name`, a new table, for vectors of `spec`, and opens it as
    /// [`open`](Self::open) does.
    ///
    /// The table holds the index's rows only; don't write to it directly. Fails with
    /// `TableExists` if a table of that name exists.
    pub fn create(
        db: &Pigeonhole,
        name: &str,
        spec: VectorSpec,
        options: IndexOptions,
    ) -> Result<Index> {
        Self::create_table(db, name, spec, options)?;
        Self::open(db, name)
    }

    /// [`create`](Self::create), opened as
    /// [`open_with_rebalancer`](Self::open_with_rebalancer) is.
    pub fn create_with_rebalancer(
        db: &Pigeonhole,
        name: &str,
        spec: VectorSpec,
        options: IndexOptions,
    ) -> Result<(Index, Rebalancer)> {
        Self::create_table(db, name, spec, options)?;
        Self::open_with_rebalancer(db, name)
    }

    fn create_table(
        db: &Pigeonhole,
        name: &str,
        spec: VectorSpec,
        options: IndexOptions,
    ) -> Result<()> {
        let opts = options.checked(&spec)?;
        let cen = centroid_spec(&spec)?;
        let table = db
            .table(name)?
            .family(VEC, Family::vector(spec).max_versions(1))
            .family(CEN, Family::vector(cen).max_versions(1))
            .family(META, Family::default().max_versions(1))
            .family(MAP, Family::default().max_versions(1))
            .family(CNT, Family::counter())
            .create()?;
        table
            .mutate(GLOBAL)
            .put(META, OPTS, &opts.encode())
            .put_u64(META, LAYOUT, 0)
            .put_u64(META, NEXT, 0)
            .commit()?;
        Ok(())
    }

    /// Opens the index `name`. Lists a crash left outside their bounds (a write committed,
    /// and its split or merge never ran) are queued, and the next insert or delete
    /// rebalances them, or with [`Rebalance::Background`] the crate's rebalancing thread
    /// does: it starts here, and stops when the last handle to this index drops. An
    /// application that runs its own threads opens with
    /// [`open_with_rebalancer`](Self::open_with_rebalancer) instead: in an
    /// application-owned database (D284) the crate shouldn't start threads of its own.
    ///
    /// An index already open in this process (an application handle to it still alive) is
    /// not opened again: `open` returns a clone of that handle, sharing its centroid cache,
    /// its queue of lists to rebalance and its one rebalancing thread (#1268 item 8). "The
    /// same index" is the same table name in the same open database
    /// ([`Pigeonhole::same_database`]), and a table that was dropped since (and perhaps
    /// created again) is opened afresh.
    ///
    /// The rebalancing thread holds the index, and with it a database handle, until it sees
    /// the last [`Index`] handle drop, at most one split later. To reopen the database in
    /// the same process, [`close`](Pigeonhole::close) it first: a closed database refuses
    /// the thread's next write, and the thread ends.
    pub fn open(db: &Pigeonhole, name: &str) -> Result<Index> {
        let index = Self::registered(db, name)?;
        if index.inner.opts.rebalance == Rebalance::Background
            && !index.inner.thread.swap(true, Ordering::AcqRel)
        {
            let started =
                crate::rebalancer::spawn(Rebalancer::new(&index, Arc::clone(&index.inner.signal)));
            if let Err(e) = started {
                // A later open tries again.
                index.inner.thread.store(false, Ordering::Release);
                return Err(Error::InvalidArgument(format!(
                    "starting the rebalancer: {e}"
                )));
            }
        }
        Ok(index)
    }

    /// Opens the index `name` with its [`Rebalancer`] handed to the caller, and no thread of
    /// the crate's own: for an application that runs its threads itself (an
    /// application-owned database, D284). With [`Rebalance::Background`] the application
    /// runs the rebalancer; with [`Rebalance::Inline`] the writes rebalance, and the
    /// rebalancer only finds what `open` queued.
    ///
    /// As with [`open`](Self::open), an index already open in this process shares its state:
    /// the handle is a clone of the open one, and the rebalancer takes from the same queue as
    /// any other (each list is split or merged by one of them at a time). They share one
    /// [`set_wakeup`](Rebalancer::set_wakeup): the last one set is called. A later
    /// [`open`](Self::open) of the index in background mode starts the crate's thread too,
    /// which takes from the same queue: in an application-owned database, open with this
    /// function only.
    pub fn open_with_rebalancer(db: &Pigeonhole, name: &str) -> Result<(Index, Rebalancer)> {
        let index = Self::registered(db, name)?;
        let rebalancer = Rebalancer::new(&index, Arc::clone(&index.inner.signal));
        Ok((index, rebalancer))
    }

    /// Opens the index `name` from a reader process ([`PigeonholeReader`], #1268 item 5): a
    /// [`ReadIndex`] that searches, at the reader's snapshots, and never writes. The
    /// centroids load with reads only; the writer process inserts, deletes and rebalances.
    /// The same checks as [`open`](Self::open) refuse a table that isn't a vector index.
    pub fn open_reader(reader: &PigeonholeReader, name: &str) -> Result<ReadIndex> {
        let table = reader.table(name)?;
        let not = |why: &str| {
            Error::InvalidArgument(format!("table {name:?} is not a vector index: {why}"))
        };
        let spec = table
            .family_info(VEC)
            .and_then(|f| f.vector)
            .ok_or_else(|| not("it has no vector family `vec`"))?;
        let cen = centroid_spec(&spec)?;
        if table.family_info(CEN).and_then(|f| f.vector) != Some(cen) {
            return Err(not("its centroid family doesn't match"));
        }
        let opts = table
            .get(GLOBAL, META, OPTS)?
            .and_then(|c| IndexOptions::decode(c.value()))
            .ok_or_else(|| not("it has no options"))?;
        let s = reader.snapshot()?;
        let layout = load(&table, &cen, &s)?;
        Ok(ReadIndex {
            inner: Arc::new(ReadInner {
                db: reader.clone(),
                table,
                spec,
                cen,
                opts,
                layout: RwLock::new(Arc::new(layout)),
            }),
        })
    }

    /// A rebalancer's temporary handle: not one of the application's.
    pub(crate) fn from_inner(inner: Arc<Inner>) -> Self {
        Index {
            inner,
            user: Arc::new(()),
        }
    }

    pub(crate) fn inner(&self) -> &Arc<Inner> {
        &self.inner
    }

    pub(crate) fn user(&self) -> &Arc<()> {
        &self.user
    }

    /// The index from this process's registry, or opened and registered (#1268 item 8).
    fn registered(db: &Pigeonhole, name: &str) -> Result<Index> {
        let (inner, user) = crate::registry::open(db, name, || {
            let index = Self::open_inner(db, name)?;
            Ok((index.inner, index.user))
        })?;
        Ok(Index { inner, user })
    }

    fn open_inner(db: &Pigeonhole, name: &str) -> Result<Index> {
        let table = db.table(name)?.open()?;
        let not = |why: &str| {
            Error::InvalidArgument(format!("table {name:?} is not a vector index: {why}"))
        };
        let spec = table
            .family_info(VEC)
            .and_then(|f| f.vector)
            .ok_or_else(|| not("it has no vector family `vec`"))?;
        let cen = centroid_spec(&spec)?;
        if table.family_info(CEN).and_then(|f| f.vector) != Some(cen) {
            return Err(not("its centroid family doesn't match"));
        }
        let opts = table
            .get(GLOBAL, META, OPTS)?
            .and_then(|c| IndexOptions::decode(c.value()))
            .ok_or_else(|| not("it has no options"))?;
        let s = db.snapshot()?;
        let layout = load(&table, &cen, &s)?;
        let index = Index {
            user: Arc::new(()),
            inner: Arc::new(Inner {
                db: db.clone(),
                table,
                spec,
                cen,
                opts,
                layout: RwLock::new(Arc::new(layout)),
                in_flight: Mutex::new(HashSet::new()),
                pending: Mutex::new(VecDeque::new()),
                signal: Arc::new(Signal::default()),
                thread: AtomicBool::new(false),
            }),
        };
        index.queue_out_of_bounds(&s)?;
        Ok(index)
    }

    /// The vectors' spec.
    pub fn spec(&self) -> VectorSpec {
        self.inner.spec
    }

    /// The options it was created with (the target list length as scaled).
    pub fn options(&self) -> IndexOptions {
        self.inner.opts
    }

    /// A list splits when it holds more than this many vectors.
    pub fn max_list_len(&self) -> u64 {
        2 * u64::from(self.inner.opts.target)
    }

    /// A list merges into its nearest neighbour when it holds fewer than this many
    /// vectors, unless it is the only list.
    pub fn min_list_len(&self) -> u64 {
        u64::from(self.inner.opts.target) / 4
    }

    /// Inserts the `f32` vector `vector` as `id`, or replaces `id`'s vector (an upsert).
    /// One transaction, retried on conflicts; a list that grows past its bound is split
    /// before the call returns. An error after the commit (from that split) leaves the
    /// insert committed, and retrying it is safe.
    pub fn insert_f32(&self, id: &[u8], vector: &[f32]) -> Result<()> {
        self.insert(id, Input::F32(vector))
    }

    /// [`insert_f32`](Self::insert_f32) for an `i8` index.
    pub fn insert_i8(&self, id: &[u8], vector: &[i8]) -> Result<()> {
        self.insert(id, Input::I8(vector))
    }

    /// [`insert_f32`](Self::insert_f32) for a bit index (bits packed eight to a byte, least
    /// significant first).
    pub fn insert_bits(&self, id: &[u8], vector: &[u8]) -> Result<()> {
        self.insert(id, Input::Bits(vector))
    }

    /// [`insert_f32`](Self::insert_f32) for an `f16` index: `vector` is IEEE binary16 bit
    /// patterns, stored bit for bit (#1268 item 7). An `f16` or `bf16` index also takes
    /// [`insert_f32`](Self::insert_f32), rounding each component to the element.
    pub fn insert_f16(&self, id: &[u8], vector: &[u16]) -> Result<()> {
        self.insert(id, Input::F16(vector))
    }

    /// [`insert_f16`](Self::insert_f16) for a `bf16` index (bfloat16 bit patterns).
    pub fn insert_bf16(&self, id: &[u8], vector: &[u16]) -> Result<()> {
        self.insert(id, Input::BF16(vector))
    }

    /// Deletes `id`'s vector; `false` if there was none. A list that shrinks below its
    /// bound is merged into its nearest neighbour before the call returns.
    pub fn delete(&self, id: &[u8]) -> Result<bool> {
        let inn = &*self.inner;
        let t = &inn.table;
        for attempt in 0..RELOADS {
            let r = inn.db.transact(&RetryPolicy::default(), |tx| {
                let Some(l) = read_list_of(tx, t, id)? else {
                    return Ok(None);
                };
                // A mapping to a list with no centroid can only be seen mid-merge: retry.
                if read_version(tx, t, l)?.is_none() {
                    return Err(Tx::Stale);
                }
                #[cfg(feature = "__unstable-hooks")]
                crate::hooks::hold(crate::hooks::Hold::DeleteBeforeCommit);
                tx.delete_column(t, &list_row(l), VEC, id)
                    .delete_column(t, &map_row(id), MAP, LIST)
                    .incr(t, &count_row(l), CNT, b"", -1);
                Ok(Some(l))
            });
            match r {
                Ok((None, _)) => return Ok(false),
                Ok((Some(l), _)) => {
                    self.after_write([l])?;
                    return Ok(true);
                }
                // Only a merge in flight shows a mapping to a list with no centroid: back off
                // (capped, as `RetryPolicy`'s pauses) rather than spin against it (#1268).
                Err(Tx::Stale) => std::thread::sleep(backoff(attempt)),
                Err(e) => return Err(e.into()),
            }
        }
        Err(Error::Conflict(
            "a delete kept finding its list mid-merge".into(),
        ))
    }

    /// [`insert_f32`](Self::insert_f32) inside the caller's transaction `tx`, so the vector
    /// commits or rolls back with the caller's other writes (D311 T8). `placed` records the
    /// transaction's writes to this index: one [`Placed`] per transaction, passed to every
    /// `*_in` write of it, so writing an id twice in one transaction acts on the first write
    /// (a transaction's reads don't see its own writes). It neither retries nor splits:
    /// pass `placed` to [`after_commit`](Self::after_commit) once `tx` commits, so a list
    /// that grew past its bound is split (or, with [`Rebalance::Background`], marked for
    /// the rebalancer).
    ///
    /// ```
    /// use pigeonhole::{Element, Family, Metric, Options, Pigeonhole, RetryPolicy, VectorSpec};
    /// use pigeonhole_vector::{Index, IndexOptions, Placed};
    ///
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let dir = pigeonhole::doc_support::temp_dir();
    /// let db = Pigeonhole::open(dir.join("app.phdb"), Options::default())?;
    /// let spec = VectorSpec::new(2, Element::F32, Metric::L2)?;
    /// let index = Index::create(&db, "points", spec, IndexOptions::new())?;
    /// let docs = db.table("docs")?.family("f", Family::default()).create_if_missing()?;
    /// let (placed, _) = db.transact(&RetryPolicy::default(), |tx| {
    ///     let mut placed = Placed::new();
    ///     tx.put(&docs, b"d1", "f", b"", b"text");
    ///     index.insert_f32_in(tx, &mut placed, b"d1", &[1.0, 2.0])?;
    ///     index.insert_f32_in(tx, &mut placed, b"d1", &[3.0, 4.0])?; // an upsert of it
    ///     Ok::<_, pigeonhole_vector::Error>(placed)
    /// })?;
    /// index.after_commit(placed)?;
    /// assert_eq!(index.verify()?.vectors, 1);
    /// # db.close()?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// It places against the centroids the index has cached, reloaded once if the list's
    /// version read in `tx` differs. If it still differs, `tx`'s snapshot predates a split
    /// or a merge: the vector is written anyway, and the commit fails with `Conflict`
    /// (retried by [`Pigeonhole::transact`](pigeonhole::Pigeonhole::transact)), because the
    /// version `tx` read has been rewritten since. A snapshot showing `id` mapped to a list
    /// with no centroid is [`Error::Corruption`], as [`verify`](Self::verify) reports it: a
    /// merge is one transaction, so no consistent snapshot shows that.
    pub fn insert_f32_in(
        &self,
        tx: &mut Transaction,
        placed: &mut Placed,
        id: &[u8],
        vector: &[f32],
    ) -> Result<()> {
        self.insert_in(tx, placed, id, Input::F32(vector), None)
    }

    /// [`insert_f32_in`](Self::insert_f32_in) for an `i8` index.
    pub fn insert_i8_in(
        &self,
        tx: &mut Transaction,
        placed: &mut Placed,
        id: &[u8],
        vector: &[i8],
    ) -> Result<()> {
        self.insert_in(tx, placed, id, Input::I8(vector), None)
    }

    /// [`insert_f32_in`](Self::insert_f32_in) for a bit index.
    pub fn insert_bits_in(
        &self,
        tx: &mut Transaction,
        placed: &mut Placed,
        id: &[u8],
        vector: &[u8],
    ) -> Result<()> {
        self.insert_in(tx, placed, id, Input::Bits(vector), None)
    }

    /// [`insert_f32_in`](Self::insert_f32_in) for an `f16` index (bit patterns).
    pub fn insert_f16_in(
        &self,
        tx: &mut Transaction,
        placed: &mut Placed,
        id: &[u8],
        vector: &[u16],
    ) -> Result<()> {
        self.insert_in(tx, placed, id, Input::F16(vector), None)
    }

    /// [`insert_f32_in`](Self::insert_f32_in) for a `bf16` index (bit patterns).
    pub fn insert_bf16_in(
        &self,
        tx: &mut Transaction,
        placed: &mut Placed,
        id: &[u8],
        vector: &[u16],
    ) -> Result<()> {
        self.insert_in(tx, placed, id, Input::BF16(vector), None)
    }

    /// [`delete`](Self::delete) inside the caller's transaction `tx`, recorded in `placed`
    /// as [`insert_f32_in`](Self::insert_f32_in) records: `false` (and nothing written)
    /// when there's no vector for `id`, as of this transaction's own earlier writes, else
    /// as of its snapshot. Pass `placed` to [`after_commit`](Self::after_commit) once `tx`
    /// commits, so a list that shrank below its bound is merged.
    pub fn delete_in(&self, tx: &mut Transaction, placed: &mut Placed, id: &[u8]) -> Result<bool> {
        self.delete_with(tx, placed, id, |tx, t, id| {
            tx.delete_column(t, &map_row(id), MAP, LIST);
        })
    }

    /// `delete_in`'s body, with the mapping's delete made by `delete_map` (`tx`, the table,
    /// `id`): at the commit's timestamp, or a tail replay's ([`replay_in`](Self::replay_in)).
    fn delete_with(
        &self,
        tx: &mut Transaction,
        placed: &mut Placed,
        id: &[u8],
        delete_map: impl FnOnce(&mut Transaction, &Table, &[u8]),
    ) -> Result<bool> {
        placed.bind(self)?;
        let t = &self.inner.table;
        let l = match placed.ids.get(id).copied() {
            Some(Some(l)) => l,
            Some(None) => return Ok(false),
            None => {
                let Some(l) = read_list_of(tx, t, id)? else {
                    return Ok(false);
                };
                if read_version(tx, t, l)?.is_none() {
                    return Err(unmapped());
                }
                l
            }
        };
        tx.delete_column(t, &list_row(l), VEC, id)
            .incr(t, &count_row(l), CNT, b"", -1);
        delete_map(tx, t, id);
        placed.wrote(id, None, [l]);
        Ok(true)
    }

    /// After the transaction `placed` recorded has committed: splits or merges the lists
    /// its writes left out of bounds, as [`insert_f32`](Self::insert_f32) and
    /// [`delete`](Self::delete) do after theirs. It reads the lists' current lengths, so
    /// calling it after a rollback, twice, or late is harmless, and never calling it only
    /// delays a rebalance until the next write to those lists. A `Placed` of another index is
    /// [`Error::InvalidArgument`].
    pub fn after_commit(&self, mut placed: Placed) -> Result<()> {
        placed.bind(self)?;
        self.after_write(placed.lists)
    }

    /// What the cell `row`/`family`/`qualifier` of a vector index's table is, to a
    /// partition's new owner replaying an old owner's tail (D336 PR 3b, ICR 0147): a list's
    /// vector of an id, an id's mapping, or anything else (centroids, versions, counts, the
    /// global row, markers), which the index's own writes make. Hidden: not part of the
    /// API, outside the semver promise.
    #[cfg(feature = "__unstable-tail-replay")]
    #[doc(hidden)]
    pub fn tail_cell<'a>(row: &'a [u8], family: &str, qualifier: &'a [u8]) -> TailCell<'a> {
        match row.first() {
            Some(b'L') if row.len() == 5 && family == VEC => TailCell::Vector(qualifier),
            Some(b'M') if family == MAP && qualifier == LIST => TailCell::Mapping(&row[1..]),
            _ => TailCell::Other,
        }
    }

    /// A client's write of `id` from an old owner's tail at `ts`, replayed in `tx` (D336
    /// PR 3b, ICR 0147): its vector, or its delete (`None`), through
    /// [`insert_f32_in`](Self::insert_f32_in)'s and [`delete_in`](Self::delete_in)'s paths,
    /// recorded in `placed` for [`after_commit`](Self::after_commit). Unless anything of
    /// `M{id}` here is newer than `ts`, read raw (a version, the row's or the column's delete
    /// marker): a move rewrites the mapping at its stored timestamp, never above it (V1), so
    /// that is a client's write or delete since, and the tail's is superseded. The read is
    /// in `tx`'s read set, so a write to the id racing the replay conflicts its commit.
    ///
    /// The mapping is written, or its column deleted, at `ts`: the replay is that client's
    /// write, so a later tail write of the id (above `ts`, below this node's clock) still
    /// replays. The vector takes this commit's timestamp, as a move's does (V1 rule 3).
    /// Hidden: not part of the API, outside the semver promise.
    #[cfg(feature = "__unstable-tail-replay")]
    #[doc(hidden)]
    pub fn replay_in(
        &self,
        tx: &mut Transaction,
        placed: &mut Placed,
        id: &[u8],
        ts: u64,
        vector: Option<pigeonhole::VectorRef<'_>>,
    ) -> Result<TailReplayed> {
        placed.bind(self)?;
        let t = &self.inner.table;
        if tx
            .read_row_logged(t, &map_row(id))?
            .iter()
            .any(|c| c.ts > ts)
        {
            return Ok(TailReplayed::Superseded);
        }
        // The mapping at the tail write's timestamp, not this commit's (ai1249's B1 on
        // #2294): this is that client's write, and a later tail write of the id, below this
        // node's clock, must still find nothing newer. The vector itself takes this commit's
        // timestamp, as a move's does (V1 rule 3).
        match vector {
            Some(v) => {
                let stored = Stored::of(v)?;
                self.insert_in(tx, placed, id, stored.input(), Some(ts))?;
            }
            None => {
                self.delete_with(tx, placed, id, |tx, t, id| {
                    tx.push_logged(
                        t,
                        &map_row(id),
                        MAP,
                        pigeonhole::ChangeKind::DeleteColumn,
                        LIST,
                        ts,
                        &[],
                    );
                })?;
            }
        }
        Ok(TailReplayed::Applied)
    }

    /// The `k` vectors nearest the `f32` vector `query`, as a [`Search`] to run.
    pub fn search_f32<'a>(&'a self, query: &'a [f32], k: usize) -> Search<'a> {
        Search::new(Of::W(self), Input::F32(query), k)
    }

    /// [`search_f32`](Self::search_f32) for an `i8` index.
    pub fn search_i8<'a>(&'a self, query: &'a [i8], k: usize) -> Search<'a> {
        Search::new(Of::W(self), Input::I8(query), k)
    }

    /// [`search_f32`](Self::search_f32) for a bit index.
    pub fn search_bits<'a>(&'a self, query: &'a [u8], k: usize) -> Search<'a> {
        Search::new(Of::W(self), Input::Bits(query), k)
    }

    /// [`search_f32`](Self::search_f32) with an `f16` query (bit patterns), for an `f16`
    /// index. The query widens to `f32` exactly, and the search compares in `f32`, as
    /// `nearest_f32` does over a half family; [`search_f32`](Self::search_f32) works too.
    pub fn search_f16<'a>(&'a self, query: &'a [u16], k: usize) -> Search<'a> {
        Search::new(Of::W(self), Input::F16(query), k)
    }

    /// [`search_f16`](Self::search_f16) for a `bf16` index (a bfloat16 query).
    pub fn search_bf16<'a>(&'a self, query: &'a [u16], k: usize) -> Search<'a> {
        Search::new(Of::W(self), Input::BF16(query), k)
    }

    /// Loads many vectors into an **empty** index faster than inserting them one by one: it
    /// clusters the first 50,000 vectors (or more if `expected` needs more lists) with
    /// k-means into about `expected / target` lists, writes those centroids, then streams
    /// every vector to its nearest list, a list's vectors written a batch per transaction.
    /// Lists left out of bounds are then split or merged as the index rebalances
    /// ([`Rebalance`]).
    ///
    /// `expected` is about how many vectors you're about to load. It only chooses how many
    /// lists k-means starts with (`expected / target`, at least one); a wrong estimate costs
    /// time, not correctness, since the lists then split or merge to their bounds after the
    /// load. The sample is the input's first vectors, so shuffle an input that is sorted by
    /// cluster. A repeated id keeps its last vector, and [`BulkStats::vectors`] counts every
    /// occurrence.
    ///
    /// Fails with `InvalidArgument` if the index already holds a list, or on the first
    /// vector of another shape; the vectors before that are loaded.
    pub fn bulk_load_f32<K, V>(
        &self,
        expected: u64,
        vectors: impl IntoIterator<Item = (K, V)>,
    ) -> Result<BulkStats>
    where
        K: AsRef<[u8]>,
        V: AsRef<[f32]>,
    {
        self.bulk(expected, vectors, |v: &V| Input::F32(v.as_ref()))
    }

    /// [`bulk_load_f32`](Self::bulk_load_f32) for an `i8` index.
    pub fn bulk_load_i8<K, V>(
        &self,
        expected: u64,
        vectors: impl IntoIterator<Item = (K, V)>,
    ) -> Result<BulkStats>
    where
        K: AsRef<[u8]>,
        V: AsRef<[i8]>,
    {
        self.bulk(expected, vectors, |v: &V| Input::I8(v.as_ref()))
    }

    /// [`bulk_load_f32`](Self::bulk_load_f32) for a bit index.
    pub fn bulk_load_bits<K, V>(
        &self,
        expected: u64,
        vectors: impl IntoIterator<Item = (K, V)>,
    ) -> Result<BulkStats>
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        self.bulk(expected, vectors, |v: &V| Input::Bits(v.as_ref()))
    }

    /// [`bulk_load_f32`](Self::bulk_load_f32) for an `f16` index: each vector is IEEE
    /// binary16 bit patterns, stored bit for bit, as [`insert_f16`](Self::insert_f16)
    /// stores them. ([`bulk_load_f32`](Self::bulk_load_f32) also loads a half index,
    /// rounding each component to the element.)
    pub fn bulk_load_f16<K, V>(
        &self,
        expected: u64,
        vectors: impl IntoIterator<Item = (K, V)>,
    ) -> Result<BulkStats>
    where
        K: AsRef<[u8]>,
        V: AsRef<[u16]>,
    {
        self.bulk(expected, vectors, |v: &V| Input::F16(v.as_ref()))
    }

    /// [`bulk_load_f16`](Self::bulk_load_f16) for a `bf16` index (bfloat16 bit patterns).
    pub fn bulk_load_bf16<K, V>(
        &self,
        expected: u64,
        vectors: impl IntoIterator<Item = (K, V)>,
    ) -> Result<BulkStats>
    where
        K: AsRef<[u8]>,
        V: AsRef<[u16]>,
    {
        self.bulk(expected, vectors, |v: &V| Input::BF16(v.as_ref()))
    }

    fn bulk<K: AsRef<[u8]>, V>(
        &self,
        expected: u64,
        vectors: impl IntoIterator<Item = (K, V)>,
        input: for<'v> fn(&'v V) -> Input<'v>,
    ) -> Result<BulkStats> {
        let inn = &*self.inner;
        let t = &inn.table;
        let empty = || Error::InvalidArgument("bulk_load needs an empty index".into());
        if t.get(GLOBAL, META, NEXT)?.and_then(|c| c.as_u64()) != Some(0) {
            return Err(empty());
        }
        let target = u64::from(inn.opts.target);
        let want = usize::try_from(expected.div_ceil(target).max(1)).unwrap_or(usize::MAX);
        let mut it = vectors.into_iter();
        let sample: Vec<(K, V)> = it.by_ref().take(BULK_SAMPLE.max(want)).collect();
        if sample.is_empty() {
            return Ok(BulkStats {
                vectors: 0,
                lists: 0,
            });
        }
        let mut points = Vec::with_capacity(sample.len());
        for (_, v) in &sample {
            let v = input(v);
            v.check(&inn.spec)?;
            points.push(v.placed(&inn.spec));
        }
        let centroids = kmeans(&inn.cen, &points, want.min(sample.len()))?;
        drop(points);
        let lists = u32::try_from(centroids.len()).map_err(|_| corrupt("too many lists"))?;
        inn.db.transact(&RetryPolicy::default(), |tx| {
            if read_u64(tx, t, GLOBAL, META, NEXT)? != Some(0) {
                return Err(Tx::Fail(empty()));
            }
            for (i, c) in (0u32..).zip(&centroids) {
                put_centroid(tx, t, i, c);
                tx.put_u64(t, &centroid_row(i), META, VERSION, 1);
            }
            tx.put_u64(t, GLOBAL, META, NEXT, u64::from(lists))
                .put_u64(t, GLOBAL, META, LAYOUT, 1);
            Ok(())
        })?;
        let layout = self.reload()?;
        // Each list's unwritten batch, and which batch holds an id (a repeat replaces it).
        let mut batches: HashMap<u32, Vec<(K, V)>> = HashMap::new();
        let mut waiting: HashMap<Vec<u8>, u32> = HashMap::new();
        let mut loaded = 0u64;
        // One point, refilled per vector: a half or `i8` vector widens into its buffer.
        let mut point = Point::F32(Vec::new());
        for (id, v) in sample.into_iter().chain(it) {
            let vi = input(&v);
            vi.check(&inn.spec)?;
            vi.placed_into(&inn.spec, &mut point);
            let l = layout.nearest(&inn.cen, &point, 1, &[])?[0];
            if let Some(prev) = waiting.insert(id.as_ref().to_vec(), l) {
                let b = batches.get_mut(&prev).expect("a waiting id's batch");
                b.retain(|(k, _)| k.as_ref() != id.as_ref());
            }
            let batch = batches.entry(l).or_default();
            batch.push((id, v));
            loaded += 1;
            if batch.len() >= BULK_BATCH {
                let full = std::mem::take(batch);
                for (k, _) in &full {
                    waiting.remove(k.as_ref());
                }
                self.write_batch(l, &full, input)?;
            }
        }
        for (l, batch) in batches {
            if !batch.is_empty() {
                self.write_batch(l, &batch, input)?;
            }
        }
        let all: Vec<u32> = layout.lists.iter().map(|l| l.id).collect();
        match inn.opts.rebalance {
            Rebalance::Inline => {
                self.queue(all);
                while self.maintain_one()?.is_some() {}
            }
            _ => self.after_write(all)?,
        }
        Ok(BulkStats {
            vectors: loaded,
            lists,
        })
    }

    /// One transaction writing `batch` into list `l`, each vector as an upsert would.
    fn write_batch<K: AsRef<[u8]>, V>(
        &self,
        l: u32,
        batch: &[(K, V)],
        input: for<'v> fn(&'v V) -> Input<'v>,
    ) -> Result<()> {
        let inn = &*self.inner;
        let t = &inn.table;
        let row = list_row(l);
        inn.db.transact(&RetryPolicy::default(), |tx| {
            if read_version(tx, t, l)?.is_none() {
                return Err(Tx::Fail(Error::Conflict(
                    "a list merged away during a bulk load".into(),
                )));
            }
            let mut added = 0i64;
            for (id, v) in batch {
                let id = id.as_ref();
                let old = read_list_of(tx, t, id)?;
                match old {
                    // As `write_into`'s upsert within a list: the mapping too.
                    Some(o) if o == l => {
                        input(v).put(tx, t, &row, id);
                        tx.put_u64(t, &map_row(id), MAP, LIST, u64::from(l));
                    }
                    Some(o) => {
                        tx.delete_column(t, &list_row(o), VEC, id)
                            .incr(t, &count_row(o), CNT, b"", -1)
                            .put_u64(t, &map_row(id), MAP, LIST, u64::from(l));
                        input(v).put(tx, t, &row, id);
                        added += 1;
                    }
                    None => {
                        tx.put_u64(t, &map_row(id), MAP, LIST, u64::from(l));
                        input(v).put(tx, t, &row, id);
                        added += 1;
                    }
                }
            }
            tx.incr(t, &count_row(l), CNT, b"", added);
            Ok(())
        })?;
        Ok(())
    }

    /// Checks the index's rows against each other at one snapshot: every id in exactly one
    /// list, its mapping naming that list, every list with a centroid, and every list's
    /// length counter equal to its vectors. Reads the whole index; for tests and repair
    /// tooling. A contradiction is `Corruption`.
    pub fn verify(&self) -> Result<IndexStats> {
        self.verify_at(&self.inner.db.snapshot()?)
    }

    /// [`verify`](Self::verify) at `snapshot`, a snapshot of the index's database: so a
    /// caller can check the index against its own rows at one point in time (#1427). A
    /// snapshot of another database is refused (`InvalidArgument`, as any read at a foreign
    /// snapshot is).
    pub fn verify_at(&self, snapshot: &Snapshot) -> Result<IndexStats> {
        let inn = &*self.inner;
        let t = &inn.table;
        let s = snapshot;
        let layout = load(t, &inn.cen, s)?;
        let by_row: HashMap<u32, u32> = layout
            .lists
            .iter()
            .map(|l| (scramble(l.id), l.id))
            .collect();
        let mut lens: HashMap<u32, u64> = layout.lists.iter().map(|l| (l.id, 0)).collect();
        let mut home: HashMap<Vec<u8>, u32> = HashMap::new();
        let mut cells = t.scan_prefix(b"L").family(VEC).snapshot(s).cells()?;
        while let Some((row, e)) = cells.next()? {
            let list = list_of(row)
                .and_then(|r| by_row.get(&r))
                .copied()
                .ok_or_else(|| corrupt("vectors in a list with no centroid"))?;
            if home.insert(e.qualifier.to_vec(), list).is_some() {
                return Err(Error::Corruption(format!(
                    "id {:?} is in two lists",
                    e.qualifier
                )));
            }
            *lens.get_mut(&list).expect("listed") += 1;
        }
        let mut mapped = 0usize;
        for row in t.scan_prefix(b"M").family(MAP).snapshot(s).iter()? {
            let row = row?;
            let id = &row.key()[1..];
            let list = row.get(MAP, LIST).and_then(|c| c.as_u64());
            if list != home.get(id).map(|l| u64::from(*l)) {
                return Err(Error::Corruption(format!(
                    "id {id:?} maps to {list:?} but is in {:?}",
                    home.get(id)
                )));
            }
            mapped += 1;
        }
        if mapped != home.len() {
            return Err(corrupt("a vector has no mapping"));
        }
        for row in t.scan_prefix(b"N").family(CNT).snapshot(s).iter()? {
            let row = row?;
            let list = list_of(row.key()).ok_or_else(|| corrupt("a count row key"))?;
            let n = row.get(CNT, b"").and_then(|c| c.as_i64()).unwrap_or(0);
            let want = lens.get(&list).copied();
            if want != Some(n.max(0) as u64) || n < 0 {
                return Err(Error::Corruption(format!(
                    "list {list} counts {n} but holds {want:?}"
                )));
            }
        }
        for l in &layout.lists {
            if lens[&l.id] > 0 && t.get_at(s, &count_row(l.id), CNT, b"")?.is_none() {
                return Err(Error::Corruption(format!("list {} has no count", l.id)));
            }
        }
        Ok(IndexStats {
            list_lens: layout.lists.iter().map(|l| lens[&l.id]).collect(),
            vectors: home.len() as u64,
        })
    }

    /// Calls `each` with the id of every vector in the index at `snapshot` (a snapshot of the
    /// index's database), in ascending byte order, once each: for checking the index's
    /// membership against the rows it indexes, as a memory store's `verify` does (#1427).
    ///
    /// It reads the index's id mappings, not the vectors, so it costs a scan of the ids
    /// alone. [`verify_at`](Self::verify_at) checks that the mappings and the lists agree
    /// (every vector mapped once, at the list that holds it): run it too for the lists'
    /// own membership. A snapshot of another database is refused (`InvalidArgument`, as any
    /// read at a foreign snapshot is).
    pub fn ids_at(&self, snapshot: &Snapshot, mut each: impl FnMut(&[u8])) -> Result<()> {
        for row in self
            .inner
            .table
            .scan_prefix(b"M")
            .family(MAP)
            .snapshot(snapshot)
            .iter()?
        {
            let row = row?;
            each(&row.key()[1..]);
        }
        Ok(())
    }

    fn insert(&self, id: &[u8], v: Input<'_>) -> Result<()> {
        v.check(&self.inner.spec)?;
        let point = v.placed(&self.inner.spec);
        let mut layout = self.layout();
        for _ in 0..RELOADS {
            let r = if layout.lists.is_empty() {
                self.bootstrap(id, v, &point)
            } else {
                self.place(&layout, id, v, &point)
            };
            match r {
                Ok(touched) => return self.after_write(touched),
                Err(Tx::Stale) => layout = self.reload()?,
                Err(e) => return Err(e.into()),
            }
        }
        Err(Error::Conflict(
            "the index's layout changed under every attempt of an insert".into(),
        ))
    }

    /// `insert_*_in`'s body: see [`insert_f32_in`](Self::insert_f32_in). The mapping is
    /// written at `map_at` ([`put_map`]): `None` but for a tail replay.
    fn insert_in(
        &self,
        tx: &mut Transaction,
        placed: &mut Placed,
        id: &[u8],
        v: Input<'_>,
        map_at: Option<u64>,
    ) -> Result<()> {
        let inn = &*self.inner;
        v.check(&inn.spec)?;
        placed.bind(self)?;
        let point = v.placed(&inn.spec);
        let t = &inn.table;
        // Where `id` is: as this transaction left it, else as its snapshot shows it.
        let tracked = placed.ids.get(id).copied();
        let l = if placed.bootstrapped {
            // This transaction created list 0, the only one its snapshot can have.
            0
        } else {
            let mut layout = self.layout();
            let mut reloaded = false;
            loop {
                if layout.lists.is_empty() {
                    if read_u64(tx, t, GLOBAL, META, NEXT)? == Some(0) {
                        write_bootstrap(
                            tx,
                            t,
                            &unit(inn.cen.metric(), point.clone()),
                            id,
                            v,
                            map_at,
                        );
                        placed.bootstrapped = true;
                        placed.wrote(id, Some(0), [0]);
                        return Ok(());
                    }
                    if reloaded {
                        // `G:meta:next` isn't 0 in `tx` though the fresh layout has no
                        // lists: the layout and `tx` disagree (a lost tail, say). A `tx`
                        // older than a racing first insert reads 0 and bootstraps, and its
                        // commit conflicts.
                        return Err(Error::Conflict(
                            "the index's layout is newer in the transaction than in the database"
                                .into(),
                        ));
                    }
                    layout = self.reload()?;
                    reloaded = true;
                    continue;
                }
                let l = layout.nearest(&inn.cen, &point, 1, &[])?[0];
                let want = layout.list(l).expect("a listed list").version;
                if read_version(tx, t, l)? != Some(want) && !reloaded {
                    layout = self.reload()?;
                    reloaded = true;
                    continue;
                }
                // The version `tx` read is `want`, or was rewritten after `tx`'s snapshot (the
                // reload's snapshot is newer than it): then the commit fails with `Conflict`.
                break l;
            }
        };
        let old = match tracked {
            Some(now) => now,
            None => read_list_of(tx, t, id)?,
        };
        match write_into(tx, t, l, old, tracked.is_none(), id, v, map_at) {
            Ok(()) => {
                placed.wrote(id, Some(l), std::iter::once(l).chain(old));
                Ok(())
            }
            Err(Tx::Stale) => Err(unmapped()),
            Err(e) => Err(e.into()),
        }
    }

    /// The first insert into an empty index: list 0, centred on the vector.
    fn bootstrap(
        &self,
        id: &[u8],
        v: Input<'_>,
        point: &Point,
    ) -> std::result::Result<Vec<u32>, Tx> {
        let inn = &*self.inner;
        let t = &inn.table;
        let centroid = unit(inn.cen.metric(), point.clone());
        inn.db.transact(&RetryPolicy::default(), |tx| {
            // Any list ever made means this cache is stale.
            if read_u64(tx, t, GLOBAL, META, NEXT)? != Some(0) {
                return Err(Tx::Stale);
            }
            write_bootstrap(tx, t, &centroid, id, v, None);
            Ok(())
        })?;
        Ok(vec![0])
    }

    /// An insert or upsert into the list nearest `point` (D306 §2, rev 3's read sets): it
    /// reads `M{id}` and the versions of the lists it writes, never `N` or `G`.
    fn place(
        &self,
        layout: &Layout,
        id: &[u8],
        v: Input<'_>,
        point: &Point,
    ) -> std::result::Result<Vec<u32>, Tx> {
        let inn = &*self.inner;
        let t = &inn.table;
        let l = layout.nearest(&inn.cen, point, 1, &[])?[0];
        let want = layout.list(l).expect("a listed list").version;
        let (old, _) = inn.db.transact(&RetryPolicy::default(), |tx| {
            let old = read_list_of(tx, t, id)?;
            // Absent: merged away (M1). Another version: the cache predates a split or a
            // reassignment, so place against the current centroids (rev 2 nit 3).
            if read_version(tx, t, l)? != Some(want) {
                return Err(Tx::Stale);
            }
            write_into(tx, t, l, old, true, id, v, None)?;
            #[cfg(feature = "__unstable-hooks")]
            crate::hooks::hold(crate::hooks::Hold::PlaceBeforeCommit);
            Ok(old)
        })?;
        Ok(match old {
            Some(o) if o != l => vec![l, o],
            _ => vec![l],
        })
    }

    fn layout(&self) -> Arc<Layout> {
        Arc::clone(
            &self
                .inner
                .layout
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    /// Loads the centroids at a fresh snapshot into the shared cache.
    fn reload(&self) -> Result<Arc<Layout>> {
        let inn = &*self.inner;
        let s = inn.db.snapshot()?;
        let fresh = Arc::new(load(&inn.table, &inn.cen, &s)?);
        let mut shared = inn.layout.write().unwrap_or_else(PoisonError::into_inner);
        if fresh.seqno >= shared.seqno {
            *shared = Arc::clone(&fresh);
        }
        Ok(fresh)
    }

    /// The centroids at `s`: the shared cache when it holds `s`'s layout, else loaded. Only
    /// a search at the current snapshot replaces the shared cache (rev 3 S4).
    fn layout_at(&self, s: &Snapshot, current: bool) -> Result<Arc<Layout>> {
        let inn = &*self.inner;
        let latest = || inn.db.snapshot().ok().map(|s| s.seqno());
        let latest: &dyn Fn() -> Option<u64> = &latest;
        layout_at(
            &inn.table,
            &inn.cen,
            &inn.layout,
            s,
            current.then_some(latest),
        )
    }

    fn count(&self, list: u32) -> Result<u64> {
        let n = self
            .inner
            .table
            .get(&count_row(list), CNT, b"")?
            .and_then(|c| c.as_i64())
            .unwrap_or(0);
        Ok(n.max(0) as u64)
    }

    fn queue(&self, lists: impl IntoIterator<Item = u32>) {
        let mut q = self
            .inner
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for l in lists {
            if !q.contains(&l) {
                q.push_back(l);
            }
        }
    }

    /// Queues every list outside its bounds at `s` (`open`'s scan, rev 3 M3).
    fn queue_out_of_bounds(&self, s: &Snapshot) -> Result<()> {
        let t = &self.inner.table;
        let lists = self.layout().lists.len();
        let mut out = Vec::new();
        for row in t.scan_prefix(b"N").family(CNT).snapshot(s).iter()? {
            let row = row?;
            let list = list_of(row.key()).ok_or_else(|| corrupt("a count row key"))?;
            let n = row
                .get(CNT, b"")
                .and_then(|c| c.as_i64())
                .unwrap_or(0)
                .max(0) as u64;
            if n > self.max_list_len() || (n < self.min_list_len() && lists > 1) {
                out.push(list);
            }
        }
        // Background markers: a hint, re-checked before any work (rev 3 M3).
        for row in t.scan_prefix(b"Q").family(META).snapshot(s).iter()? {
            let row = row?;
            out.push(list_of(row.key()).ok_or_else(|| corrupt("a marker row key"))?);
        }
        self.queue(out);
        Ok(())
    }

    /// Splits or merges queued lists that are outside their bounds, a bounded number per
    /// call (a bound check, never an edge: rev 3 M3).
    fn maintain(&self) -> Result<()> {
        for _ in 0..MAINTENANCE_PER_CALL {
            if self.maintain_one()?.is_none() {
                break;
            }
        }
        Ok(())
    }

    /// Whether lists are queued for a bound check.
    pub(crate) fn has_pending(&self) -> bool {
        !self
            .inner
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    /// Checks the next queued list against its bounds, and splits or merges it: `None` when
    /// nothing is queued, else whether it was out of bounds. In background mode a list found
    /// within its bounds has its stale marker removed. An error puts the list back.
    pub(crate) fn maintain_one(&self) -> Result<Option<bool>> {
        let next = self
            .inner
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front();
        let Some(l) = next else {
            return Ok(None);
        };
        let r = (|| {
            let n = self.count(l)?;
            if n > self.max_list_len() {
                self.split(l)?;
                Ok(true)
            } else if n < self.min_list_len() && self.layout().lists.len() > 1 {
                self.merge(l)?;
                Ok(true)
            } else {
                if self.inner.opts.rebalance == Rebalance::Background {
                    self.inner
                        .table
                        .mutate(&queue_row(l))
                        .delete_row()
                        .commit()?;
                }
                Ok(false)
            }
        })();
        if r.is_err() {
            self.queue([l]);
        }
        r.map(Some)
    }

    /// After a write committed into `lists`: rebalance them now ([`Rebalance::Inline`]), or
    /// mark those out of bounds for the rebalancer ([`Rebalance::Background`]): a `Q` row in
    /// its own transaction (rev 4 N2) and the in-process queue. A list already queued here
    /// isn't marked again.
    fn after_write(&self, lists: impl IntoIterator<Item = u32>) -> Result<()> {
        #[cfg(feature = "__unstable-hooks")]
        if crate::hooks::skipping_rebalance() {
            return Ok(());
        }
        if self.inner.opts.rebalance == Rebalance::Inline {
            self.queue(lists);
            return self.maintain();
        }
        let mut marked = false;
        for l in lists {
            let queued = self
                .inner
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(&l);
            if queued {
                continue;
            }
            let n = self.count(l)?;
            let several = self.layout().lists.len() > 1;
            if n > self.max_list_len() || (n < self.min_list_len() && several) {
                self.inner
                    .table
                    .mutate(&queue_row(l))
                    .put_u64(META, MARK, 1)
                    .commit()?;
                self.queue([l]);
                marked = true;
            }
        }
        if marked {
            self.inner.signal.notify();
        }
        Ok(())
    }

    /// Marks `list` in flight in this process, or `None` if it already is (rev 4).
    fn claim(&self, list: u32) -> Option<Claim<'_>> {
        let set = &self.inner.in_flight;
        // The lock is released before a `Claim` exists: its drop takes the lock again.
        let fresh = set
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(list);
        fresh.then(|| Claim { set, list })
    }

    /// The most vectors a split or its phase 2 reads at once ([`SPLIT_WHOLE_LISTS`]): a list
    /// or neighbour within it is read whole.
    fn split_cap(&self) -> u64 {
        SPLIT_WHOLE_LISTS.saturating_mul(self.max_list_len().max(self.row_vectors()))
    }

    /// How many of this index's vectors a split holds in [`MAX_LIST_BYTES`]: each as a
    /// [`Point`] (`f32`, whatever the element, but for bits) and its id ([`HELD_PER_VECTOR`]),
    /// so the bound is the memory it states at any element and dimension (perf287's S1 on
    /// #1881).
    fn row_vectors(&self) -> u64 {
        let spec = self.spec();
        let dim = u64::from(spec.dim());
        let point = match spec.element() {
            Element::Bit => dim.div_ceil(8),
            _ => 4 * dim,
        };
        let bytes = point + HELD_PER_VECTOR;
        #[cfg(feature = "__unstable-hooks")]
        if let Some(row) = crate::hooks::split_row_bytes_set() {
            return row / bytes.max(1);
        }
        MAX_LIST_BYTES / bytes.max(1)
    }

    /// Reads `list` for its split, at a snapshot dropped before anything commits (#1497):
    /// whole while it holds at most `cap` vectors, else a uniform sample of `cap` of them
    /// (reservoir sampling, seeded by the list id and `version`, so a split that moved
    /// nothing draws another sample next time), so a split never holds more than `cap`
    /// vectors however long the list has grown (#1824).
    fn split_read(&self, list: u32, version: u64, cap: u64) -> Result<SplitRead> {
        let s = self.inner.db.snapshot()?;
        let mut cells = self
            .inner
            .table
            .row(&list_row(list))
            .family(VEC)
            .snapshot(&s)
            .cells()?;
        let (mut ids, mut points) = (Vec::new(), Vec::new());
        let mut seen = 0u64;
        let mut rng = u64::from(list) ^ version.rotate_left(32);
        while let Some(e) = cells.next()? {
            let v = e
                .cell
                .as_vector()
                .ok_or_else(|| corrupt("a list column is not a vector"))?;
            seen += 1;
            if seen <= cap {
                ids.push(e.qualifier.to_vec());
                points.push(Point::of(v));
                continue;
            }
            if seen == cap + 1 {
                ids = Vec::new();
            }
            // Algorithm R: the `seen`th vector replaces a sampled one with chance cap / seen.
            let j = splitmix(&mut rng) % seen;
            if j < cap {
                points[j as usize] = Point::of(v);
            }
        }
        #[cfg(feature = "__unstable-hooks")]
        crate::hooks::note_split_held(points.len());
        Ok(if seen <= cap {
            SplitRead::Whole(ids, points)
        } else {
            SplitRead::Sample { points, seen }
        })
    }

    /// Up to `n` of `list`'s ids and points after the id `after`, in id order, read at a
    /// snapshot dropped before the caller commits (#1497, as in `split_read`).
    fn page(
        &self,
        list: u32,
        after: Option<&[u8]>,
        n: usize,
    ) -> Result<(Vec<Vec<u8>>, Vec<Point>)> {
        let s = self.inner.db.snapshot()?;
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut cells = self
            .inner
            .table
            .row(&list_row(list))
            .family(VEC)
            .qualifier_bounds(start, Bound::Unbounded)
            .snapshot(&s)
            .cells()?;
        let (mut ids, mut points) = (Vec::new(), Vec::new());
        while ids.len() < n {
            let Some(e) = cells.next()? else {
                break;
            };
            let v = e
                .cell
                .as_vector()
                .ok_or_else(|| corrupt("a list column is not a vector"))?;
            ids.push(e.qualifier.to_vec());
            points.push(Point::of(v));
        }
        #[cfg(feature = "__unstable-hooks")]
        crate::hooks::note_split_held(points.len());
        Ok((ids, points))
    }

    /// Splits `list` (D306 §3): 2-means on a snapshot read, then one transaction moving
    /// what it reads itself (rev 3 S1, rev 4 N1); then phase 2 over its neighbours.
    /// A list longer than [`SPLIT_WHOLE_LISTS`] split lengths is split from a sample, a page
    /// at a time ([`split_paged`](Self::split_paged), #1824).
    fn split(&self, list: u32) -> Result<()> {
        let Some(_claim) = self.claim(list) else {
            return Ok(());
        };
        let cap = self.split_cap();
        for _ in 0..ATTEMPTS {
            // The loser of a duplicate split re-checks the length before splitting the
            // fresh half (rev 3 S2).
            if self.count(list)? <= self.max_list_len() {
                return Ok(());
            }
            let mut layout = self.layout();
            if layout.list(list).is_none() {
                layout = self.reload()?;
            }
            let Some(current) = layout.list(list) else {
                return Ok(());
            };
            // The 2-means input, read at a snapshot that is dropped before anything commits
            // (#1497): `split_read` copies the ids and points out (owned), so nothing below
            // reads through it. A snapshot held across this thread's own commits pins the
            // memtables it saw, so a commit waiting for arena room would wait on room only
            // its own snapshot keeps, until the stall timeout. The commits validate on their
            // own reads (the list's version row and each moved vector, D306), not on it.
            let (ids, points) = match self.split_read(list, current.version, cap)? {
                SplitRead::Whole(ids, points) => (ids, points),
                SplitRead::Sample { points, seen } => {
                    return self.split_paged(list, &current.point, points, seen);
                }
            };
            if ids.len() as u64 <= self.max_list_len() {
                return Ok(());
            }
            #[cfg(feature = "__unstable-hooks")]
            crate::hooks::hold(crate::hooks::Hold::SplitBeforeCommit);
            let min = usize::try_from(self.min_list_len()).unwrap_or(usize::MAX);
            let plan = two_means(&self.inner.cen, &points, &current.point, min)?;
            let moving: Vec<&[u8]> = plan.moving.iter().map(|i| ids[*i].as_slice()).collect();
            match self.split_commit(list, &plan, &moving) {
                Ok(new) => {
                    let layout = self.reload()?;
                    self.queue([list, new]);
                    #[cfg(feature = "__unstable-hooks")]
                    if crate::hooks::failing_after_split() {
                        // A crash between the split's commit and its phase 2.
                        return Ok(());
                    }
                    return self.reassign(&layout, list, new, &plan);
                }
                Err(Tx::Stale) => return Ok(()),
                Err(e) if is_conflict(&e) => {}
                // Too many vectors move for one transaction (small vectors, or a small
                // memtable budget): the same split a page at a time, from the whole read as
                // its sample.
                Err(e) if is_too_large(&e) => {
                    let seen = ids.len() as u64;
                    return self.split_paged(list, &current.point, points, seen);
                }
                Err(e) => return Err(e.into()),
            }
        }
        // Lost every attempt: the next write into the list triggers it again.
        Ok(())
    }

    /// Splits a list too long to read whole (#1824): 2-means on `sample` (drawn from the
    /// `seen` vectors the list held), then one pass over the list a page at a time, at a
    /// fresh snapshot per page. A page's vectors on the new side ([`Rule`]) move in a
    /// transaction of the page's own that reads each of them itself (rev 4 N1): the first
    /// page with any commits the split ([`split_commit`](Self::split_commit): both
    /// centroids and the new list), and each later page moves its own into the new list as
    /// phase 2 moves a neighbour's ([`move_out`](Self::move_out)). So the split holds at
    /// most a sample or a page, and no transaction moves more than a page.
    ///
    /// Until the pass ends, the list still holds vectors nearer the new centroid: searches
    /// lose some recall meanwhile, not correctness. A page that loses every attempt to
    /// conflicts stays where it is, as a phase 2 neighbour does. The two lists are queued
    /// afterwards, so a half still too long splits again.
    fn split_paged(&self, list: u32, current: &Point, sample: Vec<Point>, seen: u64) -> Result<()> {
        let inn = &*self.inner;
        // The bound on each side, scaled to the sample.
        let min = self
            .min_list_len()
            .saturating_mul(sample.len() as u64)
            .div_ceil(seen.max(1));
        let plan = two_means(
            &inn.cen,
            &sample,
            current,
            usize::try_from(min).unwrap_or(usize::MAX),
        )?;
        let rule = Rule::of(&inn.cen, &sample, &plan, seen)?;
        // The pass holds a page, not the sample as well.
        drop(sample);
        let page = usize::try_from(self.max_list_len()).unwrap_or(usize::MAX);
        let mut new = None;
        // The new list is claimed for the pass (audit120's S1 on #1861): it may hold only
        // the first page's few movers, and a writer's inline merge of it would undo the pass.
        let mut new_claim = None;
        let pass = (|| -> Result<()> {
            let (mut after, mut place) = (None::<Vec<u8>>, Place::default());
            loop {
                let start = place;
                let mut attempt = 0;
                let last = loop {
                    place = start;
                    let (ids, points) = self.page(list, after.as_deref(), page)?;
                    let Some(last) = ids.last().cloned() else {
                        return Ok(());
                    };
                    let mut moving = Vec::new();
                    for (id, p) in ids.iter().zip(&points) {
                        if rule.moves(&inn.cen, p, &mut place)? {
                            moving.push(id.as_slice());
                        }
                    }
                    let r = match (moving.is_empty(), new) {
                        (true, _) => Ok(()),
                        (false, None) => {
                            #[cfg(feature = "__unstable-hooks")]
                            crate::hooks::hold(crate::hooks::Hold::SplitBeforeCommit);
                            self.split_commit(list, &plan, &moving).map(|n| {
                                new = Some(n);
                                new_claim = self.claim(n);
                            })
                        }
                        (false, Some(n)) => {
                            let moves: Vec<(&[u8], u32)> =
                                moving.iter().map(|id| (*id, n)).collect();
                            self.move_out(list, &moves, &[n])
                        }
                    };
                    match r {
                        // Stale: nothing on this page was left to move, or a list is gone
                        // (the next page then reads nothing, or moves nothing).
                        Ok(()) | Err(Tx::Stale) => break last,
                        Err(e) if is_conflict(&e) => {
                            attempt += 1;
                            if attempt == ATTEMPTS {
                                break last;
                            }
                        }
                        Err(e) => return Err(e.into()),
                    }
                };
                after = Some(last);
            }
        })();
        drop(new_claim);
        let Some(new) = new else {
            return pass;
        };
        self.queue([list, new]);
        pass?;
        let layout = self.reload()?;
        #[cfg(feature = "__unstable-hooks")]
        if crate::hooks::failing_after_split() {
            return Ok(());
        }
        self.reassign(&layout, list, new, &plan)
    }

    fn split_commit(
        &self,
        list: u32,
        plan: &Plan,
        moving: &[&[u8]],
    ) -> std::result::Result<u32, Tx> {
        let inn = &*self.inner;
        let t = &inn.table;
        let (new, _) = inn
            .db
            .transact(&RetryPolicy::default().max_attempts(1), |tx| {
                let Some(version) = read_version(tx, t, list)? else {
                    return Err(Tx::Stale);
                };
                let next = read_u64(tx, t, GLOBAL, META, NEXT)?
                    .ok_or_else(|| corrupt("no next list id"))?;
                let layout = read_u64(tx, t, GLOBAL, META, LAYOUT)?.unwrap_or(0);
                let new = u32::try_from(next).map_err(|_| corrupt("list ids exhausted"))?;
                let (from, to) = (list_row(list), list_row(new));
                let mut moved = 0i64;
                for id in moving {
                    // Deleted or moved away since the 2-means snapshot: skip it (rev 4 N1).
                    let Some(stored) = read_stored(tx, t, &from, id)? else {
                        continue;
                    };
                    let at = read_map_ts(tx, t, id)?;
                    stored.input().put(tx, t, &to, id);
                    tx.delete_column(t, &from, VEC, id);
                    put_map(tx, t, id, at, new);
                    moved += 1;
                }
                if moved == 0 {
                    return Err(Tx::Stale);
                }
                put_centroid(tx, t, list, &plan.stay);
                put_centroid(tx, t, new, &plan.go);
                tx.put_u64(t, &centroid_row(list), META, VERSION, version + 1)
                    .put_u64(t, &centroid_row(new), META, VERSION, 1)
                    .incr(t, &count_row(list), CNT, b"", -moved)
                    .incr(t, &count_row(new), CNT, b"", moved)
                    .put_u64(t, GLOBAL, META, NEXT, next + 1)
                    .put_u64(t, GLOBAL, META, LAYOUT, layout + 1);
                // A paged split's list may still be long after this, its first page: the
                // pass queues both lists in the process when it ends or fails, and `open`
                // queues by the count rows, not the markers.
                if inn.opts.rebalance == Rebalance::Background {
                    tx.delete_row(t, &queue_row(list));
                }
                Ok(new)
            })?;
        Ok(new)
    }

    /// Phase 2 (SPFresh's LIRE): each of the split's nearest neighbour lists gives up the
    /// vectors now nearer one of the two new centroids, one transaction per neighbour that
    /// bumps the neighbour's version (rev 3 S3). A conflict skips that neighbour: this is
    /// clustering, not correctness.
    fn reassign(&self, layout: &Layout, list: u32, new: u32, plan: &Plan) -> Result<()> {
        let inn = &*self.inner;
        let r = inn.opts.reassign as usize;
        if r == 0 {
            return Ok(());
        }
        let dim = inn.cen.dim();
        let (stay, go) = (plan.stay.to_vector(dim)?, plan.go.to_vector(dim)?);
        let whole = usize::try_from(self.split_cap()).unwrap_or(usize::MAX);
        let small = usize::try_from(self.max_list_len()).unwrap_or(usize::MAX);
        for nbr in layout.nearest(&inn.cen, &plan.stay, r, &[list, new])? {
            let Some(n) = layout.list(nbr) else {
                continue;
            };
            let mut page = whole;
            // Whole, in one transaction, while it's within a split's bound; a page of that
            // bound at a time past it, so a neighbour that outgrew its bound is never read
            // whole (#1824, #1879); a split length at a time if that is too many moves for
            // one transaction. Each read at a snapshot dropped before its transaction
            // commits (#1497, as in `split`): the transaction validates on its own reads.
            let mut after = None::<Vec<u8>>;
            loop {
                let (ids, points) = self.page(nbr, after.as_deref(), page)?;
                let Some(last) = ids.last().cloned() else {
                    break;
                };
                let mut moves: Vec<(&[u8], u32)> = Vec::new();
                for (id, p) in ids.iter().zip(&points) {
                    let here = distance(&inn.cen, p, &n.centroid)?;
                    let (ds, dg) = (distance(&inn.cen, p, &stay)?, distance(&inn.cen, p, &go)?);
                    let (d, dest) = if dg < ds { (dg, new) } else { (ds, list) };
                    if d < here {
                        moves.push((id, dest));
                    }
                }
                if !moves.is_empty() {
                    match self.move_out(nbr, &moves, &[list, new]) {
                        Ok(()) => self.queue([nbr, list, new]),
                        Err(Tx::Stale) => {}
                        Err(e) if is_conflict(&e) => {}
                        // Too many moves for one transaction: read the same range again
                        // a split length at a time (audit120's S1 on #1881).
                        Err(e) if is_too_large(&e) && page > small => {
                            page = small;
                            continue;
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
                if ids.len() < page {
                    break;
                }
                after = Some(last);
            }
        }
        Ok(())
    }

    /// Moves `moves` (each an id and the list it goes to) out of the list `from`, in one
    /// transaction that bumps `from`'s version (rev 3 S3) and reads each vector itself,
    /// skipping one deleted or moved away since the caller's read (rev 4 N1). `Stale` when
    /// `from` or one of `dests` (every destination) is gone, or nothing was left to move.
    /// Phase 2 moves a page of a neighbour with it, and a long list's split each page after
    /// its first ([`split_paged`](Self::split_paged)).
    fn move_out(
        &self,
        from: u32,
        moves: &[(&[u8], u32)],
        dests: &[u32],
    ) -> std::result::Result<(), Tx> {
        let inn = &*self.inner;
        let t = &inn.table;
        inn.db
            .transact(&RetryPolicy::default().max_attempts(1), |tx| {
                let Some(version) = read_version(tx, t, from)? else {
                    return Err(Tx::Stale);
                };
                for d in dests {
                    if read_version(tx, t, *d)?.is_none() {
                        return Err(Tx::Stale);
                    }
                }
                let row = list_row(from);
                let mut gained: HashMap<u32, i64> = HashMap::new();
                for (id, dest) in moves {
                    let Some(stored) = read_stored(tx, t, &row, id)? else {
                        continue;
                    };
                    let at = read_map_ts(tx, t, id)?;
                    stored.input().put(tx, t, &list_row(*dest), id);
                    tx.delete_column(t, &row, VEC, id);
                    put_map(tx, t, id, at, *dest);
                    *gained.entry(*dest).or_default() += 1;
                }
                let lost: i64 = gained.values().sum();
                if lost == 0 {
                    return Err(Tx::Stale);
                }
                tx.incr(t, &count_row(from), CNT, b"", -lost).put_u64(
                    t,
                    &centroid_row(from),
                    META,
                    VERSION,
                    version + 1,
                );
                for (dest, n) in &gained {
                    tx.incr(t, &count_row(*dest), CNT, b"", *n);
                }
                #[cfg(feature = "__unstable-hooks")]
                crate::hooks::hold(crate::hooks::Hold::ReassignBeforeCommit);
                Ok(())
            })
            .map(|_| ())
    }

    /// Merges `list` into its nearest neighbour (D306 §3): one transaction that reads the
    /// list row whole and moves every vector (rev 3's table).
    fn merge(&self, list: u32) -> Result<()> {
        let Some(_claim) = self.claim(list) else {
            return Ok(());
        };
        let inn = &*self.inner;
        let t = &inn.table;
        for _ in 0..ATTEMPTS {
            let mut layout = self.layout();
            if layout.list(list).is_none() {
                layout = self.reload()?;
            }
            let Some(src) = layout.list(list) else {
                return Ok(());
            };
            if layout.lists.len() <= 1 || self.count(list)? >= self.min_list_len() {
                return Ok(());
            }
            let Some(&dst) = layout.nearest(&inn.cen, &src.point, 1, &[list])?.first() else {
                return Ok(());
            };
            let r = inn
                .db
                .transact(&RetryPolicy::default().max_attempts(1), |tx| {
                    if read_version(tx, t, list)?.is_none() {
                        return Ok(false);
                    }
                    // A destination merged away meanwhile: reload and choose again (M1).
                    let Some(version) = read_version(tx, t, dst)? else {
                        return Err(Tx::Stale);
                    };
                    let from = list_row(list);
                    let moving: Vec<(Vec<u8>, Stored)> = match tx.get_row(t, &from, &[VEC])? {
                        None => Vec::new(),
                        Some(row) => row
                            .iter()
                            .map(|e| {
                                let v = e
                                    .cell
                                    .as_vector()
                                    .ok_or_else(|| corrupt("a list column is not a vector"))?;
                                Ok((e.qualifier.to_vec(), Stored::of(v)?))
                            })
                            .collect::<Result<_>>()?,
                    };
                    let to = list_row(dst);
                    for (id, stored) in &moving {
                        stored.input().put(tx, t, &to, id);
                        let at = read_map_ts(tx, t, id)?;
                        put_map(tx, t, id, at, dst);
                    }
                    let layout = read_u64(tx, t, GLOBAL, META, LAYOUT)?.unwrap_or(0);
                    tx.delete_family(t, &from, VEC)
                        .delete_row(t, &centroid_row(list))
                        .delete_row(t, &count_row(list))
                        .incr(t, &count_row(dst), CNT, b"", moving.len() as i64)
                        .put_u64(t, &centroid_row(dst), META, VERSION, version + 1)
                        .put_u64(t, GLOBAL, META, LAYOUT, layout + 1);
                    if inn.opts.rebalance == Rebalance::Background {
                        tx.delete_row(t, &queue_row(list));
                    }
                    Ok(true)
                });
            match r {
                Ok((merged, _)) => {
                    if merged {
                        #[cfg(feature = "__unstable-hooks")]
                        crate::hooks::hold(crate::hooks::Hold::MergeBeforeReload);
                        self.reload()?;
                        self.queue([dst]);
                    }
                    return Ok(());
                }
                Err(Tx::Stale) => {
                    self.reload()?;
                }
                Err(e) if is_conflict(&e) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
}

/// The rows of `lists`, for one multi-get.
fn rows(lists: &[u32]) -> KeySet {
    KeySet::from_unsorted(lists.iter().map(|l| list_row(*l)))
}

fn hits(near: Vec<pigeonhole::Neighbour>) -> Vec<Hit> {
    near.into_iter()
        .map(|n| Hit {
            id: n.qualifier,
            distance: n.distance,
        })
        .collect()
}

/// An index opened from a reader process ([`Index::open_reader`], #1268 item 5): searches
/// only, at the reader's snapshots, with the same results as the writer's
/// [`Index`] at the same snapshot. It holds its own centroid cache, reloaded when a search
/// sees the layout changed. If the writer restarts, a search fails with `NoWriter` or
/// `SnapshotExpired` (`Error::Db`) until the reader attaches to the new writer; searching
/// again is enough. A reader process has its own block cache: size it as the writer's.
#[derive(Clone)]
pub struct ReadIndex {
    inner: Arc<ReadInner>,
}

struct ReadInner {
    db: PigeonholeReader,
    table: ReadTable,
    spec: VectorSpec,
    cen: VectorSpec,
    opts: IndexOptions,
    layout: RwLock<Arc<Layout>>,
}

impl std::fmt::Debug for ReadIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadIndex")
            .field("table", &self.inner.table.name())
            .field("spec", &self.inner.spec)
            .field("options", &self.inner.opts)
            .finish_non_exhaustive()
    }
}

impl ReadIndex {
    /// The vectors' spec.
    pub fn spec(&self) -> VectorSpec {
        self.inner.spec
    }

    /// The options it was created with (the target list length as scaled).
    pub fn options(&self) -> IndexOptions {
        self.inner.opts
    }

    /// The `k` vectors nearest the `f32` vector `query`, as a [`Search`] to run.
    pub fn search_f32<'a>(&'a self, query: &'a [f32], k: usize) -> Search<'a> {
        Search::new(Of::R(self), Input::F32(query), k)
    }

    /// [`search_f32`](Self::search_f32) for an `i8` index.
    pub fn search_i8<'a>(&'a self, query: &'a [i8], k: usize) -> Search<'a> {
        Search::new(Of::R(self), Input::I8(query), k)
    }

    /// [`search_f32`](Self::search_f32) for a bit index.
    pub fn search_bits<'a>(&'a self, query: &'a [u8], k: usize) -> Search<'a> {
        Search::new(Of::R(self), Input::Bits(query), k)
    }

    /// [`Index::search_f16`] from a reader process.
    pub fn search_f16<'a>(&'a self, query: &'a [u16], k: usize) -> Search<'a> {
        Search::new(Of::R(self), Input::F16(query), k)
    }

    /// [`Index::search_bf16`] from a reader process.
    pub fn search_bf16<'a>(&'a self, query: &'a [u16], k: usize) -> Search<'a> {
        Search::new(Of::R(self), Input::BF16(query), k)
    }
}

/// A nearest-neighbour search under construction ([`Index::search_f32`],
/// [`ReadIndex::search_f32`] and their `i8` and bit forms). Finish with
/// [`run`](Search::run).
#[derive(Debug)]
#[must_use = "a search does nothing until .run()"]
pub struct Search<'a> {
    index: Of<'a>,
    query: Input<'a>,
    k: usize,
    nprobe: Option<u32>,
    snapshot: Option<&'a Snapshot>,
    parallel: usize,
    id_prefix: Option<&'a [u8]>,
    max_probe: Option<u32>,
}

/// What a [`Search`] read ([`Search::run_with_stats`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct SearchStats {
    /// Lists probed: `nprobe` (at most every list), or more for a search with an
    /// [`id_prefix`](Search::id_prefix) that widened to find `k` hits.
    pub lists_probed: u32,
    /// Lists in the index at the search's snapshot.
    pub lists: u32,
}

/// The index a [`Search`] reads: the writer's, or a reader process's.
#[derive(Debug, Clone, Copy)]
enum Of<'a> {
    W(&'a Index),
    R(&'a ReadIndex),
}

impl<'a> Of<'a> {
    fn spec(&self) -> &'a VectorSpec {
        match *self {
            Of::W(i) => &i.inner.spec,
            Of::R(i) => &i.inner.spec,
        }
    }

    fn cen(&self) -> &'a VectorSpec {
        match *self {
            Of::W(i) => &i.inner.cen,
            Of::R(i) => &i.inner.cen,
        }
    }

    fn nprobe(&self) -> u32 {
        match *self {
            Of::W(i) => i.inner.opts.nprobe,
            Of::R(i) => i.inner.opts.nprobe,
        }
    }

    fn snapshot(&self) -> pigeonhole::Result<Snapshot> {
        match *self {
            Of::W(i) => i.inner.db.snapshot(),
            Of::R(i) => i.inner.db.snapshot(),
        }
    }

    fn layout_at(&self, s: &Snapshot, current: bool) -> Result<Arc<Layout>> {
        match *self {
            Of::W(i) => i.layout_at(s, current),
            Of::R(i) => {
                let inn = &*i.inner;
                let latest = || inn.db.snapshot().ok().map(|s| s.seqno());
                let latest: &dyn Fn() -> Option<u64> = &latest;
                layout_at(
                    &inn.table,
                    &inn.cen,
                    &inn.layout,
                    s,
                    current.then_some(latest),
                )
            }
        }
    }

    #[cfg(feature = "async")]
    async fn layout_at_async(&self, s: &Snapshot, current: bool) -> Result<Arc<Layout>> {
        match *self {
            Of::W(i) => {
                let inn = &*i.inner;
                let latest = || inn.db.snapshot().ok().map(|s| s.seqno());
                let latest: &(dyn Fn() -> Option<u64> + Sync) = &latest;
                layout_at_async(
                    &inn.table,
                    &inn.cen,
                    &inn.layout,
                    s,
                    current.then_some(latest),
                )
                .await
            }
            Of::R(i) => {
                let inn = &*i.inner;
                let latest = || inn.db.snapshot().ok().map(|s| s.seqno());
                let latest: &(dyn Fn() -> Option<u64> + Sync) = &latest;
                layout_at_async(
                    &inn.table,
                    &inn.cen,
                    &inn.layout,
                    s,
                    current.then_some(latest),
                )
                .await
            }
        }
    }

    fn rows_of(&self, keys: &KeySet) -> KeysRead<'a> {
        match *self {
            Of::W(i) => i.inner.table.rows_of(keys),
            Of::R(i) => i.inner.table.rows_of(keys),
        }
    }
}

impl<'a> Search<'a> {
    fn new(index: Of<'a>, query: Input<'a>, k: usize) -> Self {
        Self {
            index,
            query,
            k,
            nprobe: None,
            snapshot: None,
            parallel: 1,
            id_prefix: None,
            max_probe: None,
        }
    }

    /// Only ids starting with `prefix`. The probed lists hold every id near the query, so a
    /// prefix that's rare among them can leave fewer than `k` hits at `nprobe`: the search
    /// then doubles the lists it probes (nearest first) until `k` hits pass, every list is
    /// probed, or [`max_probe`](Self::max_probe) lists are. Each round reads only its new
    /// lists, each list once: a round widens only when the earlier ones found fewer than
    /// `k`, so it already holds every prefixed vector of the lists they read. A prefixed
    /// search that probes every list is exact for the prefix.
    ///
    /// Ties among the hits come back by probe round, then by list, then by id.
    ///
    /// **Cost:** a seek into each probed list, then the prefix's own cells there: the list's
    /// other cells aren't read (the prefix becomes the read's qualifier seek). On one 100,000
    /// cell row, 100 cells under a prefix took 0.01 ms against 5.14 ms for the whole row
    /// (#1342, R1).
    pub fn id_prefix(mut self, prefix: &'a [u8]) -> Self {
        self.id_prefix = Some(prefix);
        self
    }

    /// With an [`id_prefix`](Self::id_prefix), widen to at most `n` lists (default: every
    /// list). Never fewer than `nprobe`. Without a prefix it has no effect.
    pub fn max_probe(mut self, n: u32) -> Self {
        self.max_probe = Some(n);
        self
    }

    /// Probe the `n` lists whose centroids are nearest the query (at least 1; the index's
    /// [`IndexOptions::nprobe`] by default). More lists, better recall, more work; with
    /// every list probed the search is exact.
    pub fn nprobe(mut self, n: u32) -> Self {
        self.nprobe = Some(n);
        self
    }

    /// Search at `snapshot`: the centroids, the lists and their vectors as of it.
    pub fn snapshot(mut self, snapshot: &'a Snapshot) -> Self {
        self.snapshot = Some(snapshot);
        self
    }

    /// Read the probed lists on up to `n` threads owned by the call (default 1). The
    /// result is the same at any `n`.
    pub fn parallel(mut self, n: usize) -> Self {
        self.parallel = n;
        self
    }

    /// Runs the search: at most `k` hits, nearest first. One snapshot covers the centroids
    /// and the lists, so a concurrent split never shows a vector twice or hides it.
    ///
    /// Hits at an equal distance come back by the list that holds them, then by id (for a
    /// widened [`id_prefix`](Self::id_prefix) search, by probe round first). A split
    /// can move a tied id to another list, so which of several ids tied at the `k`-th
    /// distance makes the cut can differ between layouts; at one snapshot it's fixed.
    pub fn run(self) -> Result<Vec<Hit>> {
        Ok(self.run_with_stats()?.0)
    }

    /// [`run`](Self::run), with what it read. A prefixed search that stopped at
    /// [`max_probe`](Self::max_probe) shows fewer hits than `k` with `lists_probed` below
    /// `lists`. [`run_async_with_stats`](Self::run_async_with_stats) is its async form.
    pub fn run_with_stats(self) -> Result<(Vec<Hit>, SearchStats)> {
        let index = self.index;
        self.query.check(index.spec())?;
        let taken;
        let s = match self.snapshot {
            Some(s) => s,
            None => {
                taken = index.snapshot()?;
                &taken
            }
        };
        let layout = index.layout_at(s, self.snapshot.is_none())?;
        let Some(order) = self.order(&layout)? else {
            return Ok((Vec::new(), self.stats(&layout, 0)));
        };
        let (mut done, mut probe) = (0, self.first_probe(&layout));
        let mut found = Vec::new();
        loop {
            let keys = rows(&order[done..probe]);
            let near = self.nearest(&keys, s).parallel(self.parallel).run()?;
            self.union(&mut found, near);
            match self.widen(&layout, probe, found.len()) {
                Some(next) => (done, probe) = (probe, next),
                None => return Ok((hits(found), self.stats(&layout, probe))),
            }
        }
    }

    /// The lists this search may probe, nearest the query first: `nprobe` of them, or, with
    /// an [`id_prefix`](Self::id_prefix), as many as it may widen to. `None` when there's
    /// nothing to read.
    fn order(&self, layout: &Layout) -> Result<Option<Vec<u32>>> {
        if layout.lists.is_empty() || self.k == 0 {
            return Ok(None);
        }
        let first = self.first_probe(layout);
        let n = if self.id_prefix.is_some() {
            self.cap(layout, first)
        } else {
            first
        };
        Ok(Some(layout.nearest(
            self.index.cen(),
            &self.query.point(),
            n,
            &[],
        )?))
    }

    /// Adds a round's hits to the earlier rounds'. A round widens only when the earlier
    /// ones found fewer than `k`, so `found` then holds every prefixed vector of the lists
    /// they read, and the nearest `k` of the union are the nearest of every list probed.
    /// The sort is stable: ties keep the earlier round's hits first, then each round's own
    /// order (list, then id).
    fn union(&self, found: &mut Vec<pigeonhole::Neighbour>, near: Vec<pigeonhole::Neighbour>) {
        if found.is_empty() {
            *found = near;
            return;
        }
        found.extend(near);
        found.sort_by(|a, b| a.distance.total_cmp(&b.distance));
        found.truncate(self.k);
    }

    /// Lists to probe first: `nprobe`, at least 1, at most every list.
    fn first_probe(&self, layout: &Layout) -> usize {
        let probe = self.nprobe.unwrap_or(self.index.nprobe()).max(1) as usize;
        probe.min(layout.lists.len().max(1))
    }

    /// After probing `probe` lists for `found` hits: how many to probe next, or `None` to
    /// stop. Only a prefixed search short of `k` widens, doubling up to `max_probe`.
    fn widen(&self, layout: &Layout, probe: usize, found: usize) -> Option<usize> {
        self.id_prefix?;
        let cap = self.cap(layout, probe);
        (found < self.k && probe < cap).then(|| probe.saturating_mul(2).min(cap))
    }

    /// The most lists a prefixed search widens to: `max_probe` (default every list), at
    /// least `first`.
    fn cap(&self, layout: &Layout, first: usize) -> usize {
        let all = layout.lists.len();
        self.max_probe
            .map_or(all, |m| (m as usize).min(all))
            .max(first)
    }

    fn stats(&self, layout: &Layout, probed: usize) -> SearchStats {
        let n = |x: usize| u32::try_from(x).unwrap_or(u32::MAX);
        SearchStats {
            lists_probed: n(probed),
            lists: n(layout.lists.len()),
        }
    }

    /// [`run`](Self::run) as a future that never blocks on the device (D296 PR 5): the
    /// layout version is read with `get_at_async`, a layout that changed is reloaded through
    /// an async scan, and the probed lists are read with `Nearest::run_async`, which yields
    /// within a wide list. Its result equals `run`'s. It never fans out:
    /// [`parallel`](Self::parallel) is ignored. The future is `Send`.
    #[cfg(feature = "async")]
    pub async fn run_async(self) -> Result<Vec<Hit>> {
        Ok(self.run_async_with_stats().await?.0)
    }

    /// [`run_async`](Self::run_async), with what it read, as
    /// [`run_with_stats`](Self::run_with_stats) reports it. The future is `Send`.
    ///
    /// `pigeonhole`, `pigeonhole-text` and `pigeonhole-memory` name this
    /// `run_with_stats_async`, which finds it in the docs' search (#1560).
    #[cfg(feature = "async")]
    #[doc(alias = "run_with_stats_async")]
    pub async fn run_async_with_stats(self) -> Result<(Vec<Hit>, SearchStats)> {
        let index = self.index;
        self.query.check(index.spec())?;
        let taken;
        let s = match self.snapshot {
            Some(s) => s,
            None => {
                taken = index.snapshot()?;
                &taken
            }
        };
        let layout = index.layout_at_async(s, self.snapshot.is_none()).await?;
        let Some(order) = self.order(&layout)? else {
            return Ok((Vec::new(), self.stats(&layout, 0)));
        };
        let (mut done, mut probe) = (0, self.first_probe(&layout));
        let mut found = Vec::new();
        loop {
            let keys = rows(&order[done..probe]);
            let near = self.nearest(&keys, s).run_async().await?;
            self.union(&mut found, near);
            match self.widen(&layout, probe, found.len()) {
                Some(next) => (done, probe) = (probe, next),
                None => return Ok((hits(found), self.stats(&layout, probe))),
            }
        }
    }

    fn nearest(&self, keys: &KeySet, s: &Snapshot) -> pigeonhole::Nearest<'a> {
        let mut read = self.index.rows_of(keys).family(VEC).snapshot(s);
        if let Some(p) = self.id_prefix {
            read = read.qualifier_prefix(p);
        }
        match self.query {
            Input::F32(q) => read.nearest_f32(q, self.k),
            Input::I8(q) => read.nearest_i8(q, self.k),
            Input::Bits(q) => read.nearest_bits(q, self.k),
            // A half query widens exactly and searches as `f32` (`nearest_f32` takes a half
            // family; there's no `nearest_f16`). The search keeps its own copy.
            q @ (Input::F16(_) | Input::BF16(_)) => {
                let mut widened = Vec::new();
                q.widen_into(&mut widened);
                read.nearest_f32(&widened, self.k)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// audit120's N1 on #1861: a sample whose short side `two_means` filled from duplicates
    /// ties its margins at the cut. The rule then moves the plan's share of the vectors at
    /// the cut, not none of them; and (#1868) that share of them however they fall in id
    /// order, here at every fifth position, where a share stepped by the list position moved
    /// none.
    #[test]
    fn a_rule_cut_at_tied_duplicates_moves_the_plans_share_of_them() {
        let cen = VectorSpec::new(2, Element::F32, pigeonhole::Metric::L2).unwrap();
        let mut sample = vec![Point::F32(vec![0.0, 0.0]); 30];
        sample.extend([Point::F32(vec![10.0, 0.0]), Point::F32(vec![10.0, 0.0])]);
        let plan = two_means(&cen, &sample, &Point::F32(vec![0.0, 0.0]), 8).unwrap();
        // The far pair stays, and is filled to 8 from the duplicates: 24 of 30 move.
        assert_eq!(plan.moving.len(), 24);
        let rule = Rule::of(&cen, &sample, &plan, 32_000).unwrap();
        let (dup, far) = (&sample[0], &sample[30]);
        let mut place = Place::default();
        let moved = (0..1000)
            .filter(|_| rule.moves(&cen, dup, &mut place).unwrap())
            .count();
        assert_eq!(moved, 800, "24 / 30 of the duplicates");
        let mut place = Place::default();
        assert!((0..1000).all(|_| !rule.moves(&cen, far, &mut place).unwrap()));
        // The duplicates at every fifth position, the far pair's copies between them.
        let mut place = Place::default();
        let moved = (0..5000)
            .filter(|i| {
                let p = if i % 5 == 0 { dup } else { far };
                rule.moves(&cen, p, &mut place).unwrap() && i % 5 == 0
            })
            .count();
        assert_eq!(moved, 800, "24 / 30 of the duplicates at a stride");
    }

    fn layout(seqno: u64, version: u64) -> Layout {
        Layout {
            seqno,
            version,
            lists: Vec::new(),
        }
    }

    /// The shared layout cache (rev 3 S4, perf287 on #1385): a search at the current snapshot
    /// adopts a newer layout, never an older one a slower search loaded, and does adopt one
    /// when the cache is from beyond the latest visible seqno (commits a restarted writer
    /// lost). A search at an older snapshot never adopts.
    #[test]
    fn the_layout_cache_adopts_newer_layouts_and_drops_a_lost_tails() {
        let cache = RwLock::new(Arc::new(layout(100, 5)));
        let at = |c: &RwLock<Arc<Layout>>| (c.read().unwrap().seqno, c.read().unwrap().version);
        let now_120 = || Some(120);
        let now: &dyn Fn() -> Option<u64> = &now_120;
        // A slower search's older layout, the cache still visible: kept.
        adopt(&cache, layout(90, 4), Some(now));
        assert_eq!(at(&cache), (100, 5));
        // A newer one: adopted.
        adopt(&cache, layout(110, 6), Some(now));
        assert_eq!(at(&cache), (110, 6));
        // Not at the current snapshot: never adopted.
        adopt(&cache, layout(115, 7), None);
        assert_eq!(at(&cache), (110, 6));
        // The writer lost its tail: the latest visible seqno is 60, below the cache's 110.
        // The fresh layout (seqno 55) replaces it, and later loads adopt as usual.
        let now_60 = || Some(60);
        let lost: &dyn Fn() -> Option<u64> = &now_60;
        adopt(&cache, layout(55, 3), Some(lost));
        assert_eq!(at(&cache), (55, 3));
        adopt(&cache, layout(58, 4), Some(lost));
        assert_eq!(at(&cache), (58, 4));
        // The latest seqno unknown (the snapshot failed): an older layout is kept.
        let unknown = || None;
        let unknown: &dyn Fn() -> Option<u64> = &unknown;
        adopt(&cache, layout(50, 2), Some(unknown));
        assert_eq!(at(&cache), (58, 4));
    }

    #[test]
    fn options_round_trip_and_scale_for_large_vectors() {
        let o = IndexOptions::new()
            .target_list_len(7)
            .nprobe(3)
            .reassign_neighbours(0);
        assert_eq!(IndexOptions::decode(&o.encode()), Some(o));
        assert_eq!(IndexOptions::decode(&[2]), None);
        let wide = VectorSpec::new(4096, Element::F32, pigeonhole::Metric::L2).unwrap();
        // 2 × target × 16 KiB ≤ 4 MiB.
        assert_eq!(IndexOptions::new().checked(&wide).unwrap().target, 128);
        // #1882: halves at two bytes a dimension, `i8` at one. 2,048-dim halves: 2 × 512 ×
        // 4 KiB = 4 MiB (they were counted at one byte, so kept the default 1,000, and a
        // list at its split length was 8 MiB). 2,048-dim `i8` allows 1,024, so it keeps the
        // default 1,000; `f32` 256. At 4,096 (the most), `i8` 512 and halves 256.
        for (element, target) in [
            (Element::F16, 512),
            (Element::BF16, 512),
            (Element::I8, 1_000),
            (Element::F32, 256),
        ] {
            let spec = VectorSpec::new(2048, element, pigeonhole::Metric::L2).unwrap();
            assert_eq!(
                IndexOptions::new().checked(&spec).unwrap().target,
                target,
                "{element:?}"
            );
        }
        let spec = VectorSpec::new(4096, Element::I8, pigeonhole::Metric::L2).unwrap();
        assert_eq!(IndexOptions::new().checked(&spec).unwrap().target, 512);
        let spec = VectorSpec::new(4096, Element::F16, pigeonhole::Metric::L2).unwrap();
        assert_eq!(IndexOptions::new().checked(&spec).unwrap().target, 256);
        assert!(
            IndexOptions::new()
                .target_list_len(3)
                .checked(&wide)
                .is_err()
        );
    }
}

/// D336 Amendment 3, V1 (option A): a move keeps `M{id}:map:l`'s timestamp, a client write
/// advances it, and a vector moved back into a list it left is still there ([`read_map_ts`]).
#[cfg(test)]
mod move_stamps {
    use std::collections::BTreeMap;

    use pigeonhole::Options;
    use pigeonhole::doc_support::{TempDir, temp_dir};

    use super::*;

    /// Dropped in field order: the index and its rebalancer before the database.
    struct Fixture {
        ix: Index,
        _rebalancer: Rebalancer,
        db: Pigeonhole,
        _dir: TempDir,
    }

    /// A 2-dim `f32` index whose rebalancer never runs, so only the test moves vectors.
    fn fixture(target: u32, reassign: u32) -> Fixture {
        let dir = temp_dir();
        let db = Pigeonhole::open(dir.join("v.phdb"), Options::default()).unwrap();
        let spec = VectorSpec::new(2, Element::F32, pigeonhole::Metric::L2).unwrap();
        let opts = IndexOptions::new()
            .target_list_len(target)
            .reassign_neighbours(reassign)
            .rebalance(Rebalance::Background);
        let (ix, rebalancer) = Index::create_with_rebalancer(&db, "v", spec, opts).unwrap();
        Fixture {
            ix,
            _rebalancer: rebalancer,
            db,
            _dir: dir,
        }
    }

    /// Each id's list and its mapping's timestamp.
    fn stamps(ix: &Index) -> BTreeMap<Vec<u8>, (u32, u64)> {
        let s = ix.inner.db.snapshot().unwrap();
        let mut out = BTreeMap::new();
        for row in ix
            .inner
            .table
            .scan_prefix(b"M")
            .family(MAP)
            .snapshot(&s)
            .iter()
            .unwrap()
        {
            let row = row.unwrap();
            let c = row.get(MAP, LIST).unwrap();
            let list = u32::try_from(c.as_u64().unwrap()).unwrap();
            out.insert(row.key()[1..].to_vec(), (list, c.timestamp()));
        }
        out
    }

    /// So a commit after it takes a clock timestamp above every one before it.
    fn tick() {
        std::thread::sleep(Duration::from_millis(2));
    }

    /// Every id of `before` keeps its mapping's timestamp; at least one changed list.
    fn kept(before: &BTreeMap<Vec<u8>, (u32, u64)>, ix: &Index, what: &str) {
        let after = stamps(ix);
        let mut moved = 0;
        for (id, (list, ts)) in before {
            let (l, t) = after[id];
            assert_eq!(t, *ts, "{what}: {id:?}'s mapping timestamp");
            moved += usize::from(l != *list);
        }
        assert!(moved > 0, "{what} moved nothing");
        ix.verify()
            .unwrap_or_else(|e| panic!("{what}: verify: {e}"));
    }

    fn insert(ix: &Index, prefix: &str, x0: f32) {
        for i in 0..10u8 {
            let id = format!("{prefix}{i}");
            ix.insert_f32(id.as_bytes(), &[x0 + f32::from(i) * 0.1, 0.0])
                .unwrap();
        }
    }

    fn list_of(ix: &Index, id: &str) -> u32 {
        stamps(ix)[id.as_bytes()].0
    }

    #[test]
    fn each_move_keeps_an_ids_mapping_timestamp() {
        // Lists split above 16 vectors and merge below 2.
        let f = fixture(8, 1);
        let ix = &f.ix;
        insert(ix, "a", 0.0);
        insert(ix, "b", 100.0);
        // split: 20 vectors in list 0, read whole.
        let before = stamps(ix);
        tick();
        ix.split(0).unwrap();
        kept(&before, ix, "split");
        assert_ne!(list_of(ix, "a0"), list_of(ix, "b0"));

        // split_paged: 20 vectors in b's list, 16 to a page.
        insert(ix, "c", 200.0);
        let bl = list_of(ix, "b0");
        assert_eq!(list_of(ix, "c0"), bl);
        let layout = ix.reload().unwrap();
        let current = layout.list(bl).unwrap().point.clone();
        let (_, sample) = ix.page(bl, None, usize::MAX).unwrap();
        let seen = sample.len() as u64;
        let before = stamps(ix);
        tick();
        ix.split_paged(bl, &current, sample, seen).unwrap();
        kept(&before, ix, "split_paged");
        assert_ne!(list_of(ix, "b0"), list_of(ix, "c0"));

        // reassign: b's list splits off a centroid at a9, so a's list (its neighbour)
        // gives up the a vectors now nearer it.
        let (al, bl, cl) = (list_of(ix, "a0"), list_of(ix, "b0"), list_of(ix, "c0"));
        let layout = ix.reload().unwrap();
        let plan = Plan {
            stay: layout.list(bl).unwrap().point.clone(),
            go: Point::F32(vec![0.9, 0.0]),
            moving: Vec::new(),
        };
        let before = stamps(ix);
        tick();
        ix.reassign(&layout, bl, cl, &plan).unwrap();
        kept(&before, ix, "reassign");
        assert_eq!(list_of(ix, "a9"), cl);

        // merge: a's list down to one vector.
        for i in 1..10 {
            ix.delete(format!("a{i}").as_bytes()).unwrap();
        }
        assert_eq!(list_of(ix, "a0"), al);
        let before = stamps(ix);
        tick();
        ix.merge(al).unwrap();
        kept(&before, ix, "merge");
    }

    #[test]
    fn a_client_upsert_moves_the_mapping_timestamp_forward() {
        let f = fixture(8, 0);
        let ix = &f.ix;
        ix.insert_f32(b"x", &[1.0, 0.0]).unwrap();
        ix.insert_f32(b"y", &[2.0, 0.0]).unwrap();
        // An upsert within x's list (the only one), alone and in a caller's transaction.
        let s0 = stamps(ix);
        tick();
        ix.insert_f32(b"x", &[1.5, 0.0]).unwrap();
        let s1 = stamps(ix);
        assert_eq!(s1[&b"x"[..]].0, s0[&b"x"[..]].0, "x stays in its list");
        assert!(s1[&b"x"[..]].1 > s0[&b"x"[..]].1, "insert_f32");
        assert_eq!(s1[&b"y"[..]], s0[&b"y"[..]], "y untouched");
        tick();
        let (placed, _) =
            f.db.transact(&RetryPolicy::default(), |tx| {
                let mut placed = Placed::new();
                ix.insert_f32_in(tx, &mut placed, b"x", &[1.25, 0.0])?;
                Ok::<_, Error>(placed)
            })
            .unwrap();
        ix.after_commit(placed).unwrap();
        let s2 = stamps(ix);
        assert!(s2[&b"x"[..]].1 > s1[&b"x"[..]].1, "insert_f32_in");

        // A bulk load's repeat of an id after its first batch was written: the mapping
        // takes the repeat's timestamp, as its vector does.
        let g = fixture(1000, 0);
        let mut vectors = vec![(b"x".to_vec(), [0.0f32, 0.0])];
        for i in 0..BULK_BATCH as u32 - 1 {
            vectors.push((format!("p{i:04}").into_bytes(), [1.0, i as f32]));
        }
        vectors.push((b"x".to_vec(), [0.5, 0.0]));
        g.ix.bulk_load_f32(vectors.len() as u64, vectors).unwrap();
        let (l, ts) = stamps(&g.ix)[&b"x"[..]];
        let v =
            g.ix.inner
                .table
                .get(&list_row(l), VEC, b"x")
                .unwrap()
                .unwrap();
        assert_eq!(v.as_vector().unwrap().to_f32_vec().unwrap(), vec![0.5, 0.0]);
        assert_eq!(ts, v.timestamp(), "bulk load");
    }

    /// A vector with no mapping (a broken index, as `verify` reports it) gets one when a move
    /// takes it, at the move's timestamp, in a reassign's move and a merge alike
    /// ([`put_map`]).
    #[test]
    fn a_vector_without_a_mapping_gets_one_when_moved() {
        let f = fixture(8, 0);
        let ix = &f.ix;
        insert(ix, "a", 0.0);
        insert(ix, "b", 100.0);
        ix.split(0).unwrap();
        let (al, bl) = (list_of(ix, "a0"), list_of(ix, "b0"));
        let unmap = |id: &[u8]| {
            f.db.transact(&RetryPolicy::default(), |tx| {
                tx.delete_column(&ix.inner.table, &map_row(id), MAP, LIST);
                Ok::<_, pigeonhole::Error>(())
            })
            .unwrap();
        };
        unmap(b"a0");
        unmap(b"a1");
        assert!(ix.verify().is_err(), "a0 and a1 have no mapping");
        assert!(ix.move_out(al, &[(b"a0", bl)], &[bl]).is_ok());
        assert_eq!(list_of(ix, "a0"), bl, "the reassign's move");
        // a's list down to a1 alone, which a merge then moves.
        for i in 2..10 {
            assert!(ix.delete(format!("a{i}").as_bytes()).unwrap());
        }
        ix.merge(al).unwrap();
        assert_eq!(list_of(ix, "a1"), bl, "the merge");
        ix.verify().unwrap();
    }

    /// A move's delete marker in the list it leaves hides every version at or below its
    /// timestamp (FORMAT.md §2), so a vector moved back must not take its old timestamp.
    #[test]
    fn an_id_moved_back_into_a_list_it_left_keeps_its_vector() {
        let f = fixture(8, 0);
        let ix = &f.ix;
        insert(ix, "a", 0.0);
        insert(ix, "b", 100.0);
        ix.split(0).unwrap();
        let (al, bl) = (list_of(ix, "a0"), list_of(ix, "b0"));
        assert_ne!(al, bl);
        tick();
        assert!(ix.move_out(al, &[(b"a0", bl)], &[bl]).is_ok());
        assert_eq!(list_of(ix, "a0"), bl);
        tick();
        assert!(ix.move_out(bl, &[(b"a0", al)], &[al]).is_ok());
        assert_eq!(list_of(ix, "a0"), al);
        let back = ix.inner.table.get(&list_row(al), VEC, b"a0").unwrap();
        assert!(back.is_some(), "a0 is hidden in the list it came back to");
        ix.verify().unwrap();
    }
}
