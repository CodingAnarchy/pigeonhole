//! The single manifest writer: a snapshot block plus a delta log in the page file (decision
//! D7, FORMAT §9). Reads at open, appends a delta per commit, rewrites the snapshot when the
//! log is full or outgrows it.
//!
//! Every manifest change (catalog edits from application threads, flush and compaction
//! outputs from background tasks, checkpoints from shards) is a [`ManifestReq`] on one
//! queue. Whoever processes the queue takes the `busy` flag, applies every queued request to
//! a copy of the catalog, writes one delta block (or a new snapshot), commits the root, and
//! then publishes a new view, retires the extents no tablet references any more and resolves
//! each request's reply. A background [`ManifestPump`] task does this with
//! `Pager::submit_commit_root` and blocks on the completion (no fsync on a shard's foreground
//! loop, decision D30); an application thread making a catalog change does the same inline
//! with the blocking `Pager::commit_root`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;

use pigeonhole_format::manifest::{
    Edit, LOG_EXTENT_LEN, MANIFEST_HEADER_LEN, ManifestBlockKind, ManifestHeader, decode_block,
    encode_block,
};
use pigeonhole_format::superblock::{ExtentRef, Features};
use pigeonhole_format::{BlobFileId, FormatVersion, ManifestVersion, SstId, TableId, TabletId};
use pigeonhole_io::{Completion, FileRef};
use pigeonhole_pager::{Extent, OpenedPager, Pager, Root};
use pigeonhole_runtime::{Notifier, ShardId, Task, TaskPoll, TaskWaker, Waiter, completion};
use pigeonhole_sst::SstReader;

use crate::catalog::Catalog;
use crate::compact::CompactionRecord;
use crate::shard::{ShardMsg, Shared};
use crate::snapshot::{ShardMems, SstSet, TabletMap, View, ViewPin};
use crate::waker::StdWaker;
use crate::{Error, Result};

/// Reads the manifest named by `opened`'s root and rebuilds the catalog from it. Returns the
/// catalog and the live manifest extents (snapshot and log).
pub(crate) fn load(
    opened: &OpenedPager,
    shards: usize,
    registry: Arc<pigeonhole_compaction::MergeRegistry>,
) -> Result<(Catalog, Vec<Extent>)> {
    let incompat = opened.features().incompat;
    load_root(opened.file(), &opened.root(), incompat, shards, registry)
}

/// [`load`] from `root` read through `file` (a reader process's own pager handle), in a
/// file whose superblock carries the `incompat` feature bits `incompat`.
pub(crate) fn load_root(
    file: &FileRef,
    root: &Root,
    incompat: u64,
    shards: usize,
    registry: Arc<pigeonhole_compaction::MergeRegistry>,
) -> Result<(Catalog, Vec<Extent>)> {
    let mut catalog = Catalog::with_registry(registry);
    let mut live = Vec::new();
    if let Some(snapshot) = root.snapshot {
        live.push(snapshot);
        let bytes = read(file, snapshot, 0, root.snapshot_len as usize)?;
        let (header, edits, used) = decode_block(&bytes)?;
        if header.kind != ManifestBlockKind::Snapshot || used != bytes.len() {
            return Err(Error::Corruption("manifest snapshot block".to_owned()));
        }
        for e in &edits {
            catalog.apply(e, shards)?;
        }
        let mut version = header.manifest_version;
        if let Some(log) = root.log {
            live.push(log);
            let log_bytes = read(file, log, 0, root.log_len as usize)?;
            let mut at = 0;
            while at < log_bytes.len() {
                let (header, edits, used) = decode_block(&log_bytes[at..])?;
                if header.kind != ManifestBlockKind::Delta || header.manifest_version != version + 1
                {
                    return Err(Error::Corruption("manifest delta log".to_owned()));
                }
                version = header.manifest_version;
                for e in &edits {
                    catalog.apply(e, shards)?;
                }
                at += used;
            }
        }
        if version != root.manifest_version {
            return Err(Error::Corruption(
                "manifest version does not match the superblock".to_owned(),
            ));
        }
    } else if root.manifest_version != 0 || root.log.is_some() {
        return Err(Error::Corruption(
            "superblock names a manifest version without a snapshot".to_owned(),
        ));
    }
    // A family of a kind that needs a feature bit the superblock lacks: a writer flags the
    // file before it writes such a family (D294), so only a bug or a forged file gets here.
    for table in catalog.tables() {
        for f in &table.families {
            let missing = f.options.kind.required_incompat() & !incompat;
            if missing != 0 {
                return Err(Error::Corruption(format!(
                    "manifest: family {:?} of table {:?} is of kind {:?}, but the superblock \
                     lacks its incompat feature bits {missing:#x}",
                    f.name, table.name, f.options.kind
                )));
            }
        }
    }
    catalog.prune_blob_refs();
    Ok((catalog, live))
}

fn read(file: &FileRef, extent: Extent, offset: u64, len: usize) -> Result<Vec<u8>> {
    if offset + len as u64 > extent.len() {
        return Err(Error::Corruption(
            "manifest block extends past its extent".to_owned(),
        ));
    }
    let mut buf = vec![0u8; len];
    file.read_at(&mut buf, extent.offset() + offset)?;
    Ok(buf)
}

/// A manifest write in flight: the root to commit and what to do once it is durable.
#[derive(Debug)]
pub(crate) struct Prepared {
    pub root: Root,
    /// Manifest extents a snapshot rewrite replaces (retired once the root is durable).
    retire: Vec<Extent>,
    /// Extents the rewrite allocated (abandoned if the commit fails).
    fresh: Vec<Extent>,
}

/// The writer's manifest state: the current root and the pager that commits it.
#[derive(Debug)]
pub(crate) struct ManifestWriter {
    pager: Arc<Pager>,
    root: Root,
    /// Length of the live snapshot block (for the "log outgrows the snapshot" rule).
    snapshot_len: u32,
    /// Set once a root commit or a manifest write failed: the pager is poisoned (decision
    /// D58) and the engine requires a reopen. A snapshot rewrite that finds no space for its
    /// extents writes nothing and leaves it clear.
    poisoned: bool,
    /// The buffer blocks are encoded into, kept between commits (#499) unless it grew past
    /// [`KEEP_BLOCK_BUFFER`].
    block: Vec<u8>,
}

/// The largest block buffer a [`ManifestWriter`] keeps for the next commit: deltas and small
/// snapshots reuse it; a large catalog's snapshot is not held on to.
const KEEP_BLOCK_BUFFER: usize = 1 << 20;

impl ManifestWriter {
    pub(crate) fn new(pager: Arc<Pager>) -> Self {
        let root = pager.root();
        Self {
            pager,
            snapshot_len: root.snapshot_len,
            root,
            poisoned: false,
            block: Vec::new(),
        }
    }

    pub(crate) fn poisoned_error() -> Error {
        Error::Io(pigeonhole_io::Error::new(
            pigeonhole_io::ErrorKind::Other,
            "an earlier manifest commit failed; reopen the database (decision D58)",
        ))
    }

    /// Whether the writer refuses every commit until reopen. A failed [`prepare`] that leaves
    /// it clear wrote nothing: the batch is refused and the writer stays usable.
    ///
    /// [`prepare`]: ManifestWriter::prepare
    pub(crate) fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Refuses every commit until reopen: a thread panicked while it held the exclusion
    /// (`UnwindRelease`), so what it left of the writer's state is not trusted.
    fn poison(&mut self) {
        self.poisoned = true;
    }

    /// The version the next commit gets.
    pub(crate) fn next_version(&self) -> ManifestVersion {
        self.root.manifest_version + 1
    }

    /// The current root.
    pub(crate) fn root(&self) -> Root {
        self.root
    }

    /// Writes `edits` as manifest version `current + 1` (a delta, or a new snapshot when the
    /// delta does not fit the log, outgrows the snapshot, or `rewrite` asks for one) and
    /// returns the root to commit. `catalog` is the state *after* `edits`. A failure poisons the writer, except a snapshot rewrite
    /// that could not allocate its extents (a full disk): nothing was written, so the
    /// caller refuses the batch and later commits may succeed once space is freed.
    pub(crate) fn prepare(
        &mut self,
        catalog: &Catalog,
        edits: &[Edit],
        rewrite: Rewrite,
    ) -> Result<Prepared> {
        if self.poisoned {
            return Err(Self::poisoned_error());
        }
        let version = self.next_version();
        let mut delta = std::mem::take(&mut self.block);
        delta.clear();
        encode_block(
            &ManifestHeader {
                version: FormatVersion::CURRENT,
                kind: ManifestBlockKind::Delta,
                manifest_version: version,
                edit_count: 0,
                body_len: 0,
            },
            edits,
            &mut delta,
        );
        let moved = match rewrite {
            Rewrite::NoGrowth(Some(limit)) => {
                let mut block = Vec::new();
                match self.write_snapshot(catalog, version, &mut block, Some(limit)) {
                    Err(Error::NoSpace) => None,
                    r => Some(r),
                }
            }
            _ => None,
        };
        let fits_log = rewrite != Rewrite::Lowest
            && match self.root.log {
                Some(_) if self.root.snapshot.is_some() => {
                    let end = self.root.log_len as usize + delta.len();
                    end <= LOG_EXTENT_LEN
                        && (matches!(rewrite, Rewrite::NoGrowth(_))
                            || end <= self.snapshot_len.max(MANIFEST_HEADER_LEN as u32) as usize)
                }
                _ => false,
            };
        let prepared = if let Some(moved) = moved {
            moved
        } else if fits_log {
            self.append_delta(&delta, version)
                .inspect_err(|_| self.poisoned = true)
        } else {
            delta.clear();
            self.write_snapshot(catalog, version, &mut delta, None)
        };
        if delta.capacity() <= KEEP_BLOCK_BUFFER {
            self.block = delta;
        }
        prepared
    }

    fn append_delta(&mut self, delta: &[u8], version: ManifestVersion) -> Result<Prepared> {
        let log = self.root.log.expect("checked by caller");
        self.pager.write(log, u64::from(self.root.log_len), delta)?;
        Ok(Prepared {
            root: Root {
                log_len: self.root.log_len + delta.len() as u32,
                manifest_version: version,
                ..self.root
            },
            retire: Vec::new(),
            fresh: Vec::new(),
        })
    }

    /// Writes a snapshot of `catalog`, encoded into `block` (empty). With `below`, only into
    /// free space below that extent: [`Error::NoSpace`], with nothing written, if there is
    /// none.
    fn write_snapshot(
        &mut self,
        catalog: &Catalog,
        version: ManifestVersion,
        block: &mut Vec<u8>,
        below: Option<ExtentRef>,
    ) -> Result<Prepared> {
        encode_block(
            &ManifestHeader {
                version: FormatVersion::CURRENT,
                kind: ManifestBlockKind::Snapshot,
                manifest_version: version,
                edit_count: 0,
                body_len: 0,
            },
            &catalog.snapshot_edits(),
            block,
        );
        // Running out of space here leaves the writer usable; any other allocation failure
        // (a failed growth sync poisoned the pager) or a failed write poisons it. Lowest
        // first: the manifest settles low in the file, and `shrink` counts on a rewrite to
        // move it into the lowest hole that fits (#314).
        let allocate = |bytes: u64| match below {
            Some(limit) => self.pager.allocate_lowest_below(bytes, limit),
            None => self.pager.allocate_lowest(bytes),
        };
        let allocated = allocate(block.len() as u64).and_then(|snapshot| {
            match allocate(LOG_EXTENT_LEN as u64) {
                Ok(log) => Ok((snapshot, log)),
                Err(e) => {
                    self.pager.abandon(snapshot);
                    Err(e)
                }
            }
        });
        let (snapshot, log) = match allocated {
            Ok(extents) => extents,
            Err(e) => {
                let e = Error::from(e);
                self.poisoned |= !matches!(e, Error::NoSpace);
                return Err(e);
            }
        };
        if let Err(e) = self.pager.write(snapshot, 0, block) {
            self.poisoned = true;
            self.pager.abandon(snapshot);
            self.pager.abandon(log);
            return Err(e.into());
        }
        Ok(Prepared {
            root: Root {
                snapshot: Some(snapshot),
                snapshot_len: block.len() as u32,
                log: Some(log),
                log_len: 0,
                manifest_version: version,
            },
            retire: [self.root.snapshot, self.root.log]
                .into_iter()
                .flatten()
                .collect(),
            fresh: vec![snapshot, log],
        })
    }

    /// Finishes a prepared commit with the root commit's outcome. On success the old
    /// manifest extents a rewrite replaced are retired at the new version (decision D61
    /// clamps reclaim to the durable root, so a later `reclaim` frees them).
    pub(crate) fn complete(
        &mut self,
        p: Prepared,
        result: std::result::Result<(), pigeonhole_io::Error>,
    ) -> Result<ManifestVersion> {
        match result {
            Ok(()) => {
                self.root = p.root;
                self.snapshot_len = p.root.snapshot_len;
                for e in p.retire {
                    self.pager.retire(e, p.root.manifest_version);
                }
                Ok(p.root.manifest_version)
            }
            Err(e) => {
                self.poisoned = true;
                for e in p.fresh {
                    self.pager.abandon(e);
                }
                Err(e.into())
            }
        }
    }

    /// Sets the `incompat` (and `ro_compat`) feature bits `edits` need in both superblock pages, before the
    /// commit that writes them (D294; FORMAT §8.2): a family of a kind added after 1.0 needs
    /// its kind's bit, so a build that does not know the kind refuses the file at open
    /// instead of meeting the family. Called under the writer's exclusion with no root commit
    /// in flight, once every request of the batch is validated and applied, so a refused
    /// request never flags the file (perf287's S1 on D294). `Pager::set_features` keeps ICR
    /// 0089's constraints: two commits, each naming the root current when it starts, the sets
    /// current only once durable. The bits are sticky: nothing clears them (D294).
    ///
    /// **It blocks**, once in the file's life: two root commits, each a sync, a superblock
    /// write and a sync. The caller of `begin` may be a background commit's pump on a shard
    /// thread (a creation that found the exclusion held may be drained there), whose turn
    /// then waits on four syncs, against D30's rule for that loop: accepted for a one-time step
    /// (perf287's S2 on #1194; `a_creation_queued_behind_a_background_commit_flags_the_file`).
    pub(crate) fn flag_features(&mut self, catalog: &Catalog, edits: &[Edit]) -> Result<()> {
        if self.poisoned {
            return Err(Self::poisoned_error());
        }
        // A promoted replica's bit, once its state table's drop is durable (an earlier commit,
        // never this batch's): cleared before this commit (#1436, ICR 0125).
        let dropping = edits.iter().any(|e| {
            matches!(e, Edit::DropTable { table } if *table == pigeonhole_format::manifest::REPLICA_TABLE)
        });
        if !dropping {
            self.clear_stale_replica_bit(catalog, false)?;
        }
        let needed = edits.iter().fold(0, |bits, e| match e {
            Edit::PutFamily { options, .. } => bits | options.kind.required_incompat(),
            _ => bits,
        });
        // A replica's state table (D315 PR 3): builds that don't know it open the file
        // read-only.
        let needed_ro = if edits.iter().any(|e| {
            matches!(e, Edit::CreateTable { table, .. } if *table == pigeonhole_format::manifest::REPLICA_TABLE)
        }) {
            pigeonhole_format::manifest::RO_COMPAT_REPLICA
        } else {
            0
        };
        let features = self.pager.features();
        if needed & !features.incompat == 0 && needed_ro & !features.ro_compat == 0 {
            return Ok(());
        }
        let flagged = Features {
            incompat: features.incompat | needed,
            ro_compat: features.ro_compat | needed_ro,
            ..features
        };
        self.pager.set_features(flagged).map_err(|e| {
            self.poisoned = true;
            e.into()
        })
    }

    /// Sets `incompat` `bits` in both superblock pages if the file lacks any of them: D329's
    /// bit 2, before the first external PREPARE is logged (ICR 0140). Sticky: nothing clears
    /// it. Blocking (four syncs), once per database.
    pub(crate) fn flag_incompat(&mut self, bits: u64) -> Result<()> {
        if self.poisoned {
            return Err(Self::poisoned_error());
        }
        let features = self.pager.features();
        if bits & !features.incompat == 0 {
            return Ok(());
        }
        let flagged = Features {
            incompat: features.incompat | bits,
            ..features
        };
        self.pager.set_features(flagged).map_err(|e| {
            self.poisoned = true;
            e.into()
        })
    }

    /// Clears `ro_compat` bit 0 when the file carries it but has no replica state table (#1436,
    /// ICR 0125): a promoted replica's last step, and the open-time repair when a crash came
    /// between its state table's drop and this. Under the writer's exclusion, as
    /// [`flag_features`](Self::flag_features); a no-op when the bit isn't set or the table is
    /// there. `repair` (the open-time repair, simp724's note on #1436): a failure is returned
    /// without poisoning the writer, so it never fails the open; the next writable open tries
    /// again.
    pub(crate) fn clear_stale_replica_bit(
        &mut self,
        catalog: &Catalog,
        repair: bool,
    ) -> Result<()> {
        use pigeonhole_format::manifest::{REPLICA_TABLE, RO_COMPAT_REPLICA};
        let features = self.pager.features();
        if features.ro_compat & RO_COMPAT_REPLICA == 0 || catalog.table(REPLICA_TABLE).is_some() {
            return Ok(());
        }
        let cleared = Features {
            ro_compat: features.ro_compat & !RO_COMPAT_REPLICA,
            ..features
        };
        self.pager.set_features(cleared).map_err(|e| {
            self.poisoned |= !repair;
            e.into()
        })
    }

    /// Commits synchronously (open-time flushes, before the shards run).
    pub(crate) fn commit(&mut self, catalog: &Catalog, edits: &[Edit]) -> Result<ManifestVersion> {
        self.flag_features(catalog, edits)?;
        let p = self.prepare(catalog, edits, Rewrite::AsNeeded)?;
        let r = self.pager.commit_root(p.root).map_err(pager_io);
        self.complete(p, r)
    }

    /// Records a clean close (one more root commit).
    pub(crate) fn mark_clean(&mut self) -> Result<()> {
        if self.poisoned {
            return Err(Self::poisoned_error());
        }
        self.pager.mark_clean().map_err(|e| {
            self.poisoned = true;
            e.into()
        })
    }
}

/// A catalog change computed against the current catalog under the writer's exclusion.
pub(crate) type CatalogChange = Box<dyn FnOnce(&mut Catalog) -> Result<Vec<Edit>> + Send>;

/// A tablet split, merge or move computed against the current catalog: its edits, then the
/// owners to give tablets once the edits are applied (owners are not persisted).
pub(crate) type TabletChange = Box<dyn FnOnce(&mut Catalog) -> Result<TabletEdits> + Send>;

/// A tablet change's edits and the owners it hands out.
pub(crate) type TabletEdits = (Vec<Edit>, Vec<(TabletId, ShardId)>);

/// What a request changes.
pub(crate) enum ReqKind {
    /// Edits computed by the caller (flush and compaction outputs, checkpoints).
    Edits(Vec<Edit>),
    /// A catalog change (table and family creation allocate ids).
    Catalog(CatalogChange),
    /// A tablet split, merge or move: publishes a new tablet map.
    Tablets(TabletChange),
    /// Sets `incompat` bits in both superblock pages if the file lacks any (D329's bit 2,
    /// D331's bit 3), here under the writer's exclusion: a superblock write overlapping a
    /// pump's root commit in flight fails ("root commits overlap"), as #2089's crash sweep
    /// found on macOS.
    Incompat(u64),
}

/// One queued manifest change.
pub(crate) struct ManifestReq {
    pub kind: ReqKind,
    /// Readers of the SSTs the edits add, opened by whoever wrote them.
    pub readers: Vec<(SstId, Arc<SstReader>)>,
    /// Memtables the edits flush, as `(shard, root)`: dropped from the published view.
    pub flushed_roots: Vec<(u16, u32)>,
    /// Compactions (and flushes that purged versions, #287) to record (test hook; the
    /// version is filled in at commit). Always empty without the `test-hooks` feature, which
    /// records nothing (5-6 6.2).
    #[cfg_attr(not(feature = "test-hooks"), allow(dead_code))]
    pub compactions: Vec<CompactionRecord>,
    /// When to rewrite the manifest snapshot (shrink relocates the manifest's extents).
    pub rewrite_snapshot: Rewrite,
    /// The table of each tablet the edits touch, for a request whose slots are independent
    /// (a flush): the edits of a tablet whose table was dropped meanwhile are skipped and
    /// the rest commit, instead of the whole request being refused. Empty: refuse.
    pub dropped_ok: Vec<(TabletId, TableId)>,
    /// The outputs a `ReqKind::Catalog` request adds (its `AddSst`s and new blob files'
    /// `PutBlobFile`s), freed if its closure refuses: the writer never sees a refused
    /// closure's edits, and the caller has handed the outputs over.
    pub on_refusal: Vec<Edit>,
    /// Called with the outcome once the commit is durable (or failed).
    pub reply: Box<dyn FnOnce(Result<ManifestVersion>) + Send>,
}

/// When a commit rewrites the manifest snapshot (and starts a new log).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Rewrite {
    /// When the delta does not fit the log or the log outgrows the snapshot.
    AsNeeded,
    /// Now, into the lowest free space, growing the file if there is none: `shrink` moving
    /// the manifest's extents when the old ones are reclaimed within the call, so a
    /// growth is given back.
    Lowest,
    /// Without growing the file: `shrink` while a view pins what it retires, so space it
    /// grew into stays past the end (#1098). With an extent, rewrite into free space below
    /// it if there is any; otherwise (or without one) the delta goes into the log if the
    /// extent has room, even past the snapshot's length (a later commit rewrites).
    NoGrowth(Option<ExtentRef>),
}

impl Rewrite {
    /// Both requests' rewrites, for a batch: not growing wins, then the higher limit.
    fn and(self, other: Self) -> Self {
        use Rewrite::*;
        match (self, other) {
            (NoGrowth(Some(a)), NoGrowth(Some(b))) => {
                NoGrowth(Some(if b.page > a.page { b } else { a }))
            }
            (NoGrowth(a), NoGrowth(b)) => NoGrowth(a.or(b)),
            (NoGrowth(a), _) | (_, NoGrowth(a)) => NoGrowth(a),
            (Lowest, _) | (_, Lowest) => Lowest,
            (AsNeeded, AsNeeded) => AsNeeded,
        }
    }
}

impl std::fmt::Debug for ManifestReq {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManifestReq")
            .field("readers", &self.readers.len())
            .field("flushed_roots", &self.flushed_roots)
            .finish_non_exhaustive()
    }
}

impl ManifestReq {
    /// A request with precomputed edits and a reply closure.
    pub(crate) fn edits(
        edits: Vec<Edit>,
        reply: impl FnOnce(Result<ManifestVersion>) + Send + 'static,
    ) -> Self {
        Self {
            kind: ReqKind::Edits(edits),
            readers: Vec::new(),
            flushed_roots: Vec::new(),
            compactions: Vec::new(),
            rewrite_snapshot: Rewrite::AsNeeded,
            dropped_ok: Vec::new(),
            on_refusal: Vec::new(),
            reply: Box::new(reply),
        }
    }

    /// A request answered through a [`Waiter`].
    pub(crate) fn with_waiter(kind: ReqKind) -> (Self, Waiter<Result<ManifestVersion>>) {
        let (tx, rx) = completion();
        let req = Self {
            kind,
            readers: Vec::new(),
            flushed_roots: Vec::new(),
            compactions: Vec::new(),
            rewrite_snapshot: Rewrite::AsNeeded,
            dropped_ok: Vec::new(),
            on_refusal: Vec::new(),
            reply: Box::new(move |r| tx.notify(r)),
        };
        (req, rx)
    }
}

/// The queue of pending requests.
#[derive(Default)]
pub(crate) struct ManifestQueue {
    reqs: Mutex<Vec<ManifestReq>>,
}

impl std::fmt::Debug for ManifestQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManifestQueue").finish_non_exhaustive()
    }
}

impl ManifestQueue {
    pub(crate) fn push(&self, req: ManifestReq) {
        self.reqs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(req);
    }

    fn take(&self) -> Vec<ManifestReq> {
        std::mem::take(&mut *self.reqs.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Requests waiting (test hook).
    #[cfg(feature = "test-hooks")]
    pub(crate) fn len(&self) -> usize {
        self.reqs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.reqs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }
}

/// A commit in flight: the root is being written; everything else waits for its outcome.
pub(crate) struct Commit {
    reqs: Vec<(ManifestReq, Result<()>)>,
    old: Arc<Catalog>,
    catalog: Arc<Catalog>,
    prepared: Prepared,
    readers: HashMap<SstId, Arc<SstReader>>,
    flushed_roots: Vec<(u16, u32)>,
    changes: Changes,
    /// Whether it changed the catalog with the change feed on (D315): its edits are staged
    /// in the feed and the catalog hold is up until `end`.
    catalog_held: bool,
}

/// What a commit's edits changed, for what `end` rebuilds and tells the shards.
#[derive(Debug, Default, Clone, Copy)]
struct Changes {
    /// Tables or tablets were added or dropped: the view needs a new tablet map.
    tablets: bool,
    /// A split, merge or move (`ReqKind::Tablets`) committed: shards re-check what waited on
    /// the tablet map.
    tablet_change: bool,
    /// SSTs were added or removed (a dropped table's with it).
    ssts: bool,
    checkpoints: bool,
    /// A slot's flushed-through seqno moved without an SST (`SetFlushed`): shards waiting to
    /// report a share it covers re-check (#597).
    flushed: bool,
}

impl Changes {
    /// Notes an edit applied to the catalog.
    fn note(&mut self, edit: &Edit) {
        match edit {
            Edit::DropTable { .. } => {
                self.tablets = true;
                self.ssts = true;
            }
            Edit::CreateTable { .. } | Edit::PutTablet { .. } | Edit::DropTablet { .. } => {
                self.tablets = true;
            }
            Edit::AddSst { .. } | Edit::RemoveSst { .. } => self.ssts = true,
            Edit::WalCheckpoint { .. } => self.checkpoints = true,
            Edit::SetFlushed { .. } => self.flushed = true,
            _ => {}
        }
    }

    /// Whether what is flushed may have changed (an SST or not): another shard's flush may
    /// cover a share a shard waits to report (moved tablets).
    fn flushed_may_move(&self) -> bool {
        self.ssts || self.checkpoints || self.tablet_change || self.flushed
    }
}

impl std::fmt::Debug for Commit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Commit")
            .field("version", &self.prepared.root.manifest_version)
            .field("requests", &self.reqs.len())
            .finish_non_exhaustive()
    }
}

impl Commit {
    pub(crate) fn root(&self) -> Root {
        self.prepared.root
    }
}

/// Whether `edit` names a tablet that no longer exists (an output of a flush or compaction
/// that raced a table drop).
fn orphaned(catalog: &Catalog, edit: &Edit, created: &[TabletId]) -> bool {
    match edit {
        Edit::AddSst { tablet, .. } | Edit::SetFlushed { tablet, .. } => {
            catalog.tablet(*tablet).is_none() && !created.contains(tablet)
        }
        _ => false,
    }
}

/// SSTs an edit list newly adds (to abandon if the request is refused). An SST the same
/// list also removes is moved (a trivial move re-adds it at another level), not new: its
/// extent is not this request's to free. Each SST once, though one that tablets share
/// (after a split) is added to each of them.
fn added_ssts(edits: &[Edit]) -> Vec<(SstId, ExtentRef)> {
    let moved: Vec<SstId> = edits
        .iter()
        .filter_map(|e| match e {
            Edit::RemoveSst { sst, .. } => Some(*sst),
            _ => None,
        })
        .collect();
    let mut added: Vec<(SstId, ExtentRef)> = Vec::new();
    for e in edits {
        if let Edit::AddSst { meta, .. } = e
            && !moved.contains(&meta.id)
            && !added.iter().any(|(id, _)| *id == meta.id)
        {
            added.push((meta.id, meta.extent));
        }
    }
    added
}

/// Blob extents an edit list newly references: those of `PutBlobFile`s that `catalog`
/// (before the edits) does not list for that file (a new file, or a shrink's copies,
/// #231). Freed with [`abandon_blobs`] if the request is refused.
fn added_blobs(catalog: &Catalog, edits: &[Edit]) -> Vec<(BlobFileId, Vec<ExtentRef>)> {
    edits
        .iter()
        .filter_map(|e| match e {
            Edit::PutBlobFile {
                blob_file, extents, ..
            } => {
                let known = catalog.blob_files.get(blob_file).map(|b| &b.extents);
                // Sized once: a separated value's file lists one extent per 64 KiB (#499).
                let mut new = Vec::with_capacity(extents.len());
                new.extend(
                    extents
                        .iter()
                        .filter(|x| known.is_none_or(|k| !k.contains(x)))
                        .copied(),
                );
                (!new.is_empty()).then_some((*blob_file, new))
            }
            _ => None,
        })
        .collect()
}

/// Frees blob files that will never be published, and anything cached under their ids.
fn abandon_blobs(shared: &Shared, blobs: &[(BlobFileId, Vec<ExtentRef>)]) {
    for (_, extents) in blobs {
        for e in extents {
            shared.pager.abandon(*e);
        }
    }
    let files: Vec<u64> = blobs
        .iter()
        .map(|(id, _)| pigeonhole_sst::blob_cache_file(*id))
        .collect();
    if !files.is_empty() {
        shared.cache.erase_files(&files);
    }
}

/// Frees SSTs that will never be published: their extents, and the blocks their readers
/// put in the block cache (an opened reader caches its top index under the SST's id and
/// pins it while it lives: drop the readers first, or their entries stay).
fn abandon_ssts(shared: &Shared, ssts: &[(SstId, ExtentRef)]) {
    for (_, extent) in ssts {
        shared.pager.abandon(*extent);
    }
    let files: Vec<u64> = ssts
        .iter()
        .map(|(id, _)| pigeonhole_sst::sst_cache_file(*id))
        .collect();
    if !files.is_empty() {
        shared.cache.erase_files(&files);
    }
}

/// Takes the queued requests and prepares one commit for them. Returns `None` if the queue
/// was empty. Requests that cannot be applied are answered at once with their error; a
/// poisoned pager answers every request with the poison error.
///
/// Must be called with the `manifest_busy` flag held.
pub(crate) fn begin(shared: &Shared) -> Option<Commit> {
    let reqs = shared.manifest_queue.take();
    if reqs.is_empty() {
        return None;
    }
    crate::shard::trace!("manifest: begin with {} requests", reqs.len());
    let mut writer = shared
        .manifest
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    // Fault injection (#2129): a panic here, with the exclusion and the writer held, as a
    // failed assertion below would.
    #[cfg(feature = "test-hooks")]
    if shared
        .hooks
        .faults
        .take(crate::engine::hooks::Fault::NextManifestBeginPanic)
    {
        panic!("injected panic in manifest::begin (test hook)");
    }
    let current = shared.view.load_full();
    let old = Arc::clone(&current.catalog);
    let mut catalog = (*old).clone();
    let mut edits: Vec<Edit> = Vec::new();
    let mut outcomes: Vec<(ManifestReq, Result<()>)> = Vec::with_capacity(reqs.len());
    let mut readers = HashMap::new();
    let mut flushed_roots = Vec::new();
    let mut changes = Changes::default();
    let mut rewrite = Rewrite::AsNeeded;
    // What the accepted requests wrote (freed if the whole batch is refused), and the
    // compactions they record (kept only once the batch is prepared).
    let mut added = Vec::new();
    let mut added_blob_files = Vec::new();
    #[cfg(feature = "test-hooks")]
    let mut records = Vec::new();
    // Owners handed out by tablet changes, re-applied whenever the catalog is rebuilt.
    let mut retargets: Vec<(TabletId, ShardId)> = Vec::new();
    for mut req in reqs {
        let kind = std::mem::replace(&mut req.kind, ReqKind::Edits(Vec::new()));
        let mut owners = Vec::new();
        let is_tablets = matches!(kind, ReqKind::Tablets(_));
        let own: Result<Vec<Edit>> = match kind {
            ReqKind::Edits(e) => Ok(e),
            ReqKind::Incompat(bits) => writer.flag_incompat(bits).map(|()| Vec::new()),
            ReqKind::Catalog(f) => f(&mut catalog),
            ReqKind::Tablets(f) => f(&mut catalog).map(|(edits, o)| {
                owners = o;
                changes.tablets = true;
                changes.tablet_change = true;
                edits
            }),
        };
        let own = own.map(|own| {
            if req.dropped_ok.is_empty() {
                return own;
            }
            // A flush covers every slot of its shard: a table dropped while it ran loses
            // its outputs only, and the other slots' commit goes ahead (F7-3). So does a
            // tablet a range drop retired (D331): its rows are the drop's, written below
            // its seqno, since the drop's caller joins every writer of the range first.
            // Only those: a tablet a split or merge retired keeps its data in the flushed
            // memtable, so its edits must not vanish while the checkpoint passes them (the
            // request is refused below instead).
            let table_gone = |e: &Edit| {
                let tablet = match e {
                    Edit::AddSst { tablet, .. } | Edit::SetFlushed { tablet, .. } => *tablet,
                    // A blob file the flush separated values of a dropped table into.
                    Edit::PutBlobFile { family, .. } => return catalog.family(*family).is_none(),
                    _ => return false,
                };
                let gone = req
                    .dropped_ok
                    .iter()
                    .find(|(t, _)| *t == tablet)
                    .is_some_and(|(_, table)| {
                        catalog.table(*table).is_none() || catalog.range_dropped(tablet)
                    });
                debug_assert!(
                    gone || !orphaned(&catalog, e, &[]),
                    "a flush names tablet {tablet:?}, retired by a split or merge while its \
                     table lives"
                );
                gone && orphaned(&catalog, e, &[])
            };
            let (gone, kept): (Vec<Edit>, Vec<Edit>) = own.into_iter().partition(table_gone);
            if !gone.is_empty() {
                let ids: Vec<SstId> = gone
                    .iter()
                    .filter_map(|e| match e {
                        Edit::AddSst { meta, .. } => Some(meta.id),
                        _ => None,
                    })
                    .collect();
                req.readers.retain(|(id, _)| !ids.contains(id));
                abandon_ssts(shared, &added_ssts(&gone));
                abandon_blobs(shared, &added_blobs(&catalog, &gone));
                // Freed now, so no longer the request's to free if it is refused later
                // (simp724's N1 on #1056: the refusal arm frees `on_refusal`).
                let blob_files: Vec<BlobFileId> = gone
                    .iter()
                    .filter_map(|e| match e {
                        Edit::PutBlobFile { blob_file, .. } => Some(*blob_file),
                        _ => None,
                    })
                    .collect();
                req.on_refusal.retain(|e| match e {
                    Edit::AddSst { meta, .. } => !ids.contains(&meta.id),
                    Edit::PutBlobFile { blob_file, .. } => !blob_files.contains(blob_file),
                    _ => true,
                });
            }
            kept
        });
        if let Ok(own) = &own {
            // A reader for an SST the edits do not add (a shrink copy whose SST went away;
            // its extent is already abandoned) is dropped here, which unpins its top index,
            // and its cached blocks are erased.
            let unused: Vec<u64> = req
                .readers
                .iter()
                .filter(|(id, _)| {
                    !own.iter()
                        .any(|e| matches!(e, Edit::AddSst { meta, .. } if meta.id == *id))
                })
                .map(|(id, _)| pigeonhole_sst::sst_cache_file(*id))
                .collect();
            if !unused.is_empty() {
                req.readers
                    .retain(|(id, _)| !unused.contains(&pigeonhole_sst::sst_cache_file(*id)));
                shared.cache.erase_files(&unused);
            }
        }
        let readers_of_req = &mut req.readers;
        // A closure request names what to free if it is refused (`on_refusal`); the refusal
        // below frees that, so the orphan check must not free the same output too (#1056:
        // the second free could hand back another task's output allocated meanwhile).
        let refusal_frees = !req.on_refusal.is_empty();
        let own = own.and_then(|own| {
            // Tablets the request itself creates (a split's or merge's outputs) are not
            // orphans.
            let created: Vec<TabletId> = own
                .iter()
                .filter_map(|e| match e {
                    Edit::PutTablet { tablet, .. } => Some(*tablet),
                    _ => None,
                })
                .collect();
            if own.iter().any(|e| orphaned(&catalog, e, &created)) {
                // Output for a dropped table is never published: free it now. A tablet
                // change only re-references SSTs it does not own, so it frees nothing.
                if !is_tablets && !refusal_frees {
                    readers_of_req.clear();
                    abandon_ssts(shared, &added_ssts(&own));
                    abandon_blobs(shared, &added_blobs(&catalog, &own));
                }
                return Err(Error::TableNotFound("the table was dropped".to_owned()));
            }
            Ok(own)
        });
        // The change feed's blob horizon (D310): a drop of a file a retained WAL record may
        // still point into is held instead.
        let own = match &shared.feed {
            Some(feed) => own.map(|own| feed.hold_drops(&catalog, own)),
            None => own,
        };
        match own {
            Ok(own) => {
                let new_blobs = added_blobs(&catalog, &own);
                let mut applied = Ok(());
                // D339: a new tablet (a table created now) goes to shard 0 while every tablet
                // stays on one; a split's or move's tablets take their owners below.
                let shards = new_tablet_shards(shared);
                for e in &own {
                    if let Err(err) = catalog.apply(e, shards) {
                        applied = Err(err);
                        break;
                    }
                    changes.note(e);
                }
                match applied {
                    Ok(()) => {
                        for (t, shard) in &owners {
                            catalog.set_shard(*t, *shard);
                        }
                        retargets.extend(owners);
                        if !is_tablets {
                            added.extend(added_ssts(&own));
                            added_blob_files.extend(new_blobs);
                        }
                        edits.extend(own);
                        for (id, r) in req.readers.drain(..) {
                            readers.insert(id, r);
                        }
                        flushed_roots.append(&mut req.flushed_roots);
                        rewrite = rewrite.and(req.rewrite_snapshot);
                        #[cfg(feature = "test-hooks")]
                        for mut c in std::mem::take(&mut req.compactions) {
                            c.manifest_version = writer.next_version();
                            records.push(c);
                        }
                        outcomes.push((req, Ok(())));
                    }
                    Err(e) => {
                        req.readers.clear();
                        abandon_ssts(shared, &added_ssts(&own));
                        abandon_blobs(shared, &new_blobs);
                        // A half-applied request: start over from the old catalog.
                        catalog = (*old).clone();
                        for e in &edits {
                            let _ = catalog.apply(e, shards);
                        }
                        for (t, shard) in &retargets {
                            catalog.set_shard(*t, *shard);
                        }
                        outcomes.push((req, Err(e)));
                    }
                }
            }
            Err(e) => {
                // A refused closure: free the outputs it would have added (readers first, so
                // their cached blocks go too).
                req.readers.clear();
                let refused = std::mem::take(&mut req.on_refusal);
                abandon_ssts(shared, &added_ssts(&refused));
                abandon_blobs(shared, &added_blobs(&catalog, &refused));
                outcomes.push((req, Err(e)));
            }
        }
    }
    if outcomes.iter().all(|(_, r)| r.is_err()) {
        drop(writer);
        for (req, r) in outcomes {
            (req.reply)(r.map(|()| 0));
        }
        return None;
    }
    // Counters go with every commit: ids, the seqno ceiling and the timestamp floor.
    catalog.counters.next_sst = shared.sst_ids.load(Ordering::Relaxed);
    catalog.counters.next_blob_file = shared.blob_ids.load(Ordering::Relaxed);
    // A catalog change with the change feed on (D315): its ceiling is held from the feed's
    // frontier, under the allocator's lock, until its `Catalog` sidecar entry is appended
    // (in the root-commit observer, before the Root entry), and its edits are staged for it.
    // A replica's state table (D315 PR 3) is no feed's: its creation is never an event.
    let catalog_edits: Vec<Edit> = edits
        .iter()
        .filter(|e| match e {
            Edit::CreateTable { table, .. }
            | Edit::PutFamily { table, .. }
            | Edit::DropTable { table } => *table != pigeonhole_format::manifest::REPLICA_TABLE,
            _ => false,
        })
        .cloned()
        .collect();
    // Once the session's sidecar appends stopped (D315; simp724 on #1493), no catalog change
    // can get an entry: the first change after takes its hold as usual, and
    // `release_catalog` freezes it there for the rest of the session, so no feed passes a
    // change it can't deliver. Later changes take none of their own: a larger ceiling would
    // let the frontier pass the frozen one.
    let catalog_held = shared
        .feed
        .as_ref()
        .is_some_and(|f| !f.catalog_hold_frozen())
        && !catalog_edits.is_empty();
    catalog.counters.seqno_ceiling = if catalog_held {
        shared.clock.hold_catalog(&shared.shm)
    } else {
        shared.clock.next_seqno()
    };
    // D271: every default timestamp comes from the one allocator, at or below its `H`.
    catalog.counters.ts_floor = shared.clock.last_ts().max(catalog.counters.ts_floor);
    let staged = catalog_held.then(|| crate::feed::StagedCatalog {
        ceiling: catalog.counters.seqno_ceiling,
        timestamp: catalog.counters.ts_floor,
        names: catalog_names(&old, &catalog_edits),
        edits: catalog_edits,
    });
    let counters = catalog.counters_edit();
    let _ = catalog.apply(&counters, shared.shards);
    edits.push(counters);
    catalog.prune_blob_refs_since(&old);
    #[cfg(feature = "test-hooks")]
    if shared
        .hooks
        .faults
        .on(crate::engine::hooks::Fault::OmitBlobRefs)
    {
        edits.retain(|e| !matches!(e, Edit::SstBlobRefs { .. }));
        std::sync::Arc::make_mut(&mut catalog.blob_refs).clear();
    }
    #[cfg(feature = "test-hooks")]
    let refused = shared
        .hooks
        .faults
        .on(crate::engine::hooks::Fault::RefuseCheckpoints)
        && edits
            .iter()
            .all(|e| matches!(e, Edit::WalCheckpoint { .. } | Edit::Counters { .. }));
    #[cfg(not(feature = "test-hooks"))]
    let refused = false;
    let prepared = if refused {
        Err(Error::NoSpace)
    } else {
        writer
            .flag_features(&catalog, &edits)
            .and_then(|()| writer.prepare(&catalog, &edits, rewrite))
    };
    match prepared {
        Ok(prepared) => {
            drop(writer);
            // Staged only now, for this commit's own root commit, the next one (simp724's B1
            // on #1493): `flag_features` may have made root commits of its own above (a new
            // incompat bit), and their observer calls must not take the entry, nor may a
            // failed prepare leave one for a change that never committed.
            if let (Some(feed), Some(change)) = (&shared.feed, staged) {
                feed.stage_catalog(change);
            }
            #[cfg(feature = "test-hooks")]
            shared
                .hooks
                .compactions
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend(records);
            Some(Commit {
                reqs: outcomes,
                old,
                catalog: Arc::new(catalog),
                prepared,
                readers,
                flushed_roots,
                changes,
                catalog_held,
            })
        }
        Err(e) => {
            let poisoned = writer.is_poisoned();
            drop(writer);
            if catalog_held {
                release_catalog(shared);
            }
            if poisoned {
                shared.pager_poisoned.store(true, Ordering::Release);
                shared.failure.record(
                    crate::health::Failure::MAIN_FILE,
                    crate::health::FailureCause::Io,
                );
            } else {
                // Nothing was written (a snapshot rewrite found no space): refuse the batch
                // as a whole and free what its requests wrote, as for a refused request.
                // The writer stays usable, so a commit after space is freed succeeds.
                readers.clear();
                abandon_ssts(shared, &added);
                abandon_blobs(shared, &added_blob_files);
            }
            for (req, r) in outcomes {
                (req.reply)(r.and_then(|()| Err(crate::error::relay("manifest commit", &e))));
            }
            None
        }
    }
}

/// The name of each table a `PutFamily` or `DropTable` in `edits` names without its
/// `CreateTable` in `edits`, once per table, from `old`, the catalog before the batch applied
/// (a dropped table is gone after): the `Catalog` sidecar entry carries them (D315), so a feed
/// resumed after a table older than the feed was dropped still names it (simp724).
fn catalog_names(old: &Catalog, edits: &[Edit]) -> Vec<(TableId, String)> {
    let created: HashSet<TableId> = edits
        .iter()
        .filter_map(|e| match e {
            Edit::CreateTable { table, .. } => Some(*table),
            _ => None,
        })
        .collect();
    let mut names: Vec<(TableId, String)> = Vec::new();
    for e in edits {
        let (Edit::PutFamily { table, .. } | Edit::DropTable { table }) = e else {
            continue;
        };
        if created.contains(table) || names.iter().any(|(t, _)| t == table) {
            continue;
        }
        if let Some(info) = old.table(*table) {
            names.push((*table, info.name.clone()));
        }
    }
    names
}

/// Drops a catalog change's staged edits, if its root-commit observer didn't append them (a
/// failed or refused commit), and releases its hold on the change feed (D315).
fn release_catalog(shared: &Shared) {
    let Some(feed) = &shared.feed else {
        shared.shm.publish_catalog_hold(u64::MAX);
        return;
    };
    feed.unstage_catalog();
    // This commit's own append failed (or an earlier one did): the hold, at this change's
    // ceiling, stays up for the rest of the session, so no feed passes it (simp724).
    if feed.appends_stopped() {
        feed.freeze_catalog_hold();
    } else {
        shared.shm.publish_catalog_hold(u64::MAX);
    }
    // A feed of every table the hold kept back waits on the feed's hold list, as for the
    // shard's WRITTEN/SYNCED holds: woken after the release is stored (its fence pairs with
    // `wait_for_hold`'s), so the release is never missed (#1417). And when the hold froze:
    // that feed re-polls and expires, as the stopped appends say (simp724's W1 on #1533).
    feed.wake_hold_waiters();
    // And the idle feeds of every table waiting for a catalog change (simp724's P1 on #1539).
    feed.wake_catalog_waiters();
}

/// Finishes a commit whose root commit returned `result`: publishes the view, retires what
/// the new catalog no longer references, reclaims, and answers every request.
///
/// Must be called with the `manifest_busy` flag held.
pub(crate) fn end(
    shared: &Shared,
    commit: Commit,
    result: std::result::Result<(), pigeonhole_io::Error>,
) {
    let Commit {
        reqs,
        old,
        catalog,
        prepared,
        mut readers,
        flushed_roots,
        changes,
        catalog_held,
    } = commit;
    // The catalog change's entry was appended by the root-commit observer if the root
    // commit succeeded (it runs only then, before this); otherwise its staged edits go.
    if catalog_held {
        release_catalog(shared);
    }
    let version = {
        let mut writer = shared
            .manifest
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        writer.complete(prepared, result)
    };
    crate::shard::trace!("manifest: end -> {version:?}");
    let version = match version {
        Ok(v) => v,
        Err(e) => {
            shared.pager_poisoned.store(true, Ordering::Release);
            shared.failure.record(
                crate::health::Failure::MAIN_FILE,
                crate::health::FailureCause::Io,
            );
            let msg = e.to_string();
            for (req, r) in reqs {
                (req.reply)(
                    r.and_then(|()| Err(crate::error::io_other("manifest commit", msg.clone()))),
                );
            }
            return;
        }
    };
    // Only a commit that changed tablets needs a new tablet map (#499: no list built for
    // the others).
    let tablets = changes.tablets.then(|| catalog.tablets());
    // Memtables whose SSTs this commit adds leave this view and, through
    // `Shared::flushed_roots`, every later one until their shards retire them. The roots join
    // `flushed_roots` only with the view stored: a failed publish keeps the old view, which
    // still needs them.
    // The SSTs this commit dropped from every tablet: the new view's SST set drops them, and
    // their extents retire below.
    let removed = catalog.removed_since(&old);
    let published = shared.publish_view(&flushed_roots, |cur, view_version| {
        let mems = cur
            .mems
            .iter()
            .enumerate()
            .map(|(i, piece)| {
                let shard = i as u16;
                let dropped = |root: u32| flushed_roots.contains(&(shard, root));
                let piece = piece.without(&dropped).unwrap_or_else(|| Arc::clone(piece));
                // Memtables of a tablet that is gone leave the view (a lookup per slot, no set).
                let live = |t: TabletId| catalog.tablet(t).is_some();
                if piece.map.keys().all(|k| live(k.0)) {
                    piece
                } else {
                    Arc::new(ShardMems {
                        map: piece
                            .map
                            .iter()
                            .filter(|(k, _)| live(k.0))
                            .map(|(k, v)| (*k, Arc::clone(v)))
                            .collect(),
                    })
                }
            })
            .collect();
        let ssts = Arc::new(SstSet::rebuild(
            &catalog,
            &old,
            &cur.ssts,
            &removed,
            &mut readers,
            shared.pager.data_file().clone(),
            Arc::clone(&shared.cache),
        ));
        View {
            version: view_version,
            manifest_version: version,
            tablets: match &tablets {
                Some(tablets) => Arc::new(TabletMap::build(cur.tablets.version() + 1, tablets)),
                None => Arc::clone(&cur.tablets),
            },
            catalog: Arc::clone(&catalog),
            mems,
            ssts,
            _pin: Some(ViewPin::new(&shared.live_views, version)),
            released: false,
        }
    });
    if let Err(e) = &published {
        // The manifest is durable but the view could not be published (an oversized view,
        // decision D28). The published view now lags the durable catalog, and the next
        // commit would retire what this one already retired: no further commits (the
        // pager is poisoned until reopen), and the requesters must not touch their extents.
        shared.pager_poisoned.store(true, Ordering::Release);
        shared.failure.record(
            crate::health::Failure::MAIN_FILE,
            crate::health::FailureCause::Io,
        );
        let msg = e.to_string();
        for (req, r) in reqs {
            (req.reply)(r.and_then(|()| Err(Error::Corruption(msg.clone()))));
        }
        return;
    }
    // Extents no tablet references any more are reclaimable once no view older than this
    // version lives (decision D61).
    for meta in removed {
        shared.pager.retire(meta.extent, version);
        shared
            .cache
            .erase_files(&[pigeonhole_sst::sst_cache_file(meta.id)]);
    }
    for (id, blob) in old.blob_files.iter() {
        match catalog.blob_files.get(id) {
            None => {
                for e in blob.extents.iter() {
                    shared.pager.retire(*e, version);
                }
                shared
                    .cache
                    .erase_files(&[pigeonhole_sst::blob_cache_file(*id)]);
            }
            // Extents a shrink replaced (#231): the copies hold the same records at the same
            // logical offsets, so cached records stay valid.
            Some(now) => {
                for e in blob.extents.iter().filter(|e| !now.extents.contains(e)) {
                    shared.pager.retire(*e, version);
                }
            }
        }
    }
    shared.reclaim();
    for (req, r) in reqs {
        (req.reply)(r.map(|()| version));
    }
    // Any change to what is flushed tells every shard, an SST or not.
    if changes.flushed_may_move() {
        shared.broadcast(|| ShardMsg::Maintain);
    }
}

/// Claims the writer's exclusion; `false` if someone else holds it.
pub(crate) fn claim(shared: &Shared) -> bool {
    !shared.manifest_busy.swap(true, Ordering::AcqRel)
}

/// Releases the exclusion, then runs the close's final step if it was waiting for it, and
/// wakes the threads waiting to claim it.
pub(crate) fn release(shared: &Shared) {
    // Stored before `try_final_close` takes the close's lock: a reporter that took it
    // first and found the exclusion held is seen pending here (`close_gate`).
    shared.manifest_busy.store(false, Ordering::Release);
    shared.try_final_close();
    shared.manifest_flight.wake_threads();
}

/// Releases the exclusion if the thread holding it panics (#2129): armed from a `claim`
/// until the holder releases or hands the exclusion to an in-flight commit (whose pump's
/// drop finishes it). A panic in between (in `begin` or `end`, say) would otherwise leave
/// the exclusion held for ever, and the final close, which runs only once it is free,
/// with it: `Engine::close` and the drop of the last handle would wait for ever.
///
/// Before it releases, it poisons the writer and the pager and records the failure
/// ([`Failure::MAIN_FILE`](crate::health::Failure::MAIN_FILE), `Panic`), as a failed
/// manifest commit does: no commit goes ahead on whatever state the panic left, and
/// `check_open`, maintenance and health see it at once, not at the next commit's attempt.
/// That matters most on an application thread, where no shard dies with the panic.
///
/// `release` may run the final close on the unwinding thread (`try_final_close`), when
/// every shard has already reported: it must stay panic-free there, as `report_panicked`'s
/// own final close must (a panic while unwinding aborts the process).
///
/// Not armed across `ManifestPump::start`: its commit is in flight (`inflight` is set)
/// before `submit_commit_root` is called, and the pump's drop finishes and releases it. The
/// unwind runs that drop: the runtime's scheduler takes a task out of its slot to run it
/// (`Scheduler::begin_one`), so the running pump is owned by the frame that unwinds.
#[must_use]
pub(crate) struct UnwindRelease<'a>(Option<&'a Shared>);

impl<'a> UnwindRelease<'a> {
    pub(crate) fn arm(shared: &'a Shared) -> Self {
        Self(Some(shared))
    }

    /// The holder releases or hands over the exclusion itself.
    pub(crate) fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for UnwindRelease<'_> {
    fn drop(&mut self) {
        let Some(shared) = self.0.take() else {
            return;
        };
        // Armed and dropped without `disarm`: only an unwind gets here.
        debug_assert!(std::thread::panicking(), "an armed UnwindRelease dropped");
        shared
            .manifest
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .poison();
        shared.pager_poisoned.store(true, Ordering::Release);
        shared.failure.record(
            crate::health::Failure::MAIN_FILE,
            crate::health::FailureCause::Panic,
        );
        release(shared);
    }
}

/// Outcome of a pump's root commit (`Pager::submit_commit_root`).
type RootResult = std::result::Result<(), pigeonhole_io::Error>;

mod flight;

use flight::Stage;

/// The pump's manifest commit in flight and the threads blocked on the exclusion
/// (`flight`).
pub(crate) type Flight = flight::Flight<Commit, RootResult>;

/// Commits `kind` on a thread that already holds the exclusion: drains the queue (what is
/// queued commits first, ahead of or with `kind`) and returns `kind`'s outcome.
pub(crate) fn commit_held(shared: &Shared, kind: ReqKind) -> Result<ManifestVersion> {
    let (req, mut waiter) = ManifestReq::with_waiter(kind);
    shared.manifest_queue.push(req);
    drain_sync(shared);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    match std::pin::Pin::new(&mut waiter).poll(&mut cx) {
        Poll::Ready(Some(r)) => r,
        Poll::Ready(None) | Poll::Pending => Err(Error::Closed),
    }
}

/// Processes the queue on the calling (application) thread until it is empty, blocking on
/// each root commit. Must hold the exclusion.
pub(crate) fn drain_sync(shared: &Shared) {
    while let Some(commit) = begin(shared) {
        let r = shared.pager.commit_root(commit.root()).map_err(pager_io);
        end(shared, commit, r);
    }
}

pub(crate) fn pager_io(e: pigeonhole_pager::Error) -> pigeonhole_io::Error {
    match e {
        pigeonhole_pager::Error::Io(e) => e,
        other => pigeonhole_io::Error::os("root commit", std::io::Error::other(other.to_string())),
    }
}

/// Submits `req` from an application thread and waits for its outcome: processes the queue
/// inline when the writer is free, otherwise waits for whoever holds it (a background pump
/// re-checks the queue before it lets go).
pub(crate) fn commit_from_thread(shared: &Shared, kind: ReqKind) -> Result<ManifestVersion> {
    let (req, waiter) = ManifestReq::with_waiter(kind);
    commit_req_from_thread(shared, req, waiter)
}

/// How long a thread with I/O only it completes waits on that I/O before it looks at the
/// manifest writer again (#207).
const OWN_IO_SLICE: std::time::Duration = std::time::Duration::from_millis(1);

/// As [`commit_from_thread`], for a request built with [`ManifestReq::with_waiter`].
///
/// While another holds the exclusion the thread parks: it is woken when the holder
/// releases, when a pump's root commit completes (the thread then finishes that commit
/// itself, so a pump whose shard this thread drives never holds it up), and when its own
/// request is answered.
pub(crate) fn commit_req_from_thread(
    shared: &Shared,
    req: ManifestReq,
    mut waiter: Waiter<Result<ManifestVersion>>,
) -> Result<ManifestVersion> {
    shared.manifest_queue.push(req);
    let waker = crate::waker::thread_waker();
    let mut cx = std::task::Context::from_waker(&waker);
    loop {
        if claim(shared) {
            // Release, then re-check: a request pushed after the last `begin` returned
            // `None` found the exclusion held, and its pump left; nobody else will run it.
            loop {
                let held = UnwindRelease::arm(shared);
                drain_sync(shared);
                #[cfg(feature = "test-hooks")]
                race_window(shared);
                held.disarm();
                release(shared);
                if shared.manifest_queue.is_empty() || !claim(shared) {
                    break;
                }
            }
        } else if let Some((commit, result)) = shared
            .manifest_flight
            .take_done(|c| held_by_hook(shared, c))
        {
            // A pump's root commit completed and its shard has not run since: finish it
            // here (taking it hands its exclusion over), then look again.
            let held = UnwindRelease::arm(shared);
            end(shared, commit, result);
            held.disarm();
            release(shared);
            continue;
        }
        match std::pin::Pin::new(&mut waiter).poll(&mut cx) {
            Poll::Ready(Some(r)) => return r,
            Poll::Ready(None) => return Err(Error::Closed),
            Poll::Pending => {}
        }
        shared.manifest_flight.register(&waker);
        // A release or completion between the checks above and the registration is caught
        // here; one after it unparks us.
        if !shared.manifest_busy.load(Ordering::SeqCst) || shared.manifest_flight.ready() {
            continue;
        }
        // I/O only this thread completes (a shard driver's ring, #207), such as the root
        // commit of the pump that holds the writer: reap it rather than park, or nothing
        // ever would.
        if pigeonhole_io::own_io_in_flight() {
            pigeonhole_io::reap_own_io(Some(OWN_IO_SLICE));
            continue;
        }
        // Else I/O no thread reaps (application-owned rings with no reaper, a simulator's
        // deferred device; ICR 0028), as the WAL's blocked waits do.
        if pigeonhole_io::reap_orphan_io(OWN_IO_SLICE).is_some() {
            continue;
        }
        #[cfg(feature = "test-hooks")]
        shared
            .hooks
            .manifest_thread_parks
            .fetch_add(1, Ordering::AcqRel);
        debug_assert!(
            !pigeonhole_io::in_async_poll(),
            "the manifest thread parks inside an async poll (a lost wake, #1226)"
        );
        std::thread::park();
    }
}

/// Test hook: when armed, pushes a request into the queue inside the window between the
/// last `begin` of a drain and the release of the exclusion (as a shard's submit would,
/// whose pump then finds the exclusion held and leaves), and keeps its waiter.
#[cfg(feature = "test-hooks")]
fn race_window(shared: &Shared) {
    if shared.hooks.manifest_race.swap(false, Ordering::AcqRel) {
        let (req, waiter) = ManifestReq::with_waiter(ReqKind::Edits(Vec::new()));
        shared.manifest_queue.push(req);
        *shared
            .hooks
            .manifest_race_waiter
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(waiter);
    }
}

/// Test hook: while `Shared::manifest_park` is set, a pump whose compaction commit (SSTs
/// changed, no memtable flushed) completed waits before `end` (the window in which a close
/// once committed over it, issue #78).
#[cfg(feature = "test-hooks")]
fn parked(shared: &Shared, generation: u64, waker: &TaskWaker) -> bool {
    let parks = shared
        .manifest_flight
        .completed(generation, |c| parks(shared, c));
    if parks {
        *shared
            .hooks
            .manifest_parked
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(waker.clone());
    }
    parks
}

/// Whether the park hook holds `commit` (a compaction's: SSTs changed, nothing flushed).
#[cfg(feature = "test-hooks")]
fn parks(shared: &Shared, commit: &Commit) -> bool {
    shared.hooks.manifest_park.load(Ordering::Acquire)
        && commit.changes.ssts
        && commit.flushed_roots.is_empty()
}

/// Whether a test hook holds `commit` back from a blocked thread's `take_done` (`parks`).
fn held_by_hook(shared: &Shared, commit: &Commit) -> bool {
    #[cfg(feature = "test-hooks")]
    return parks(shared, commit);
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = (shared, commit);
        false
    }
}

/// Submits `req` from a shard or task: queues it and makes sure a pump runs on `shard`.
pub(crate) fn submit(shared: &Shared, shard: pigeonhole_runtime::ShardId, req: ManifestReq) {
    shared.manifest_queue.push(req);
    let _ = shared.submitter(shard).submit(ShardMsg::PumpManifest);
}

/// A cooperative task that processes the manifest queue: one commit at a time, blocked on
/// the root commit's completion between slices.
pub(crate) struct ManifestPump {
    shared: Arc<Shared>,
    /// The generation of this pump's commit in `Shared::manifest_flight`.
    inflight: Option<u64>,
    waker: StdWaker,
}

impl ManifestPump {
    pub(crate) fn new(shared: Arc<Shared>) -> Self {
        Self {
            shared,
            inflight: None,
            waker: StdWaker::default(),
        }
    }

    fn start(&mut self, commit: Commit, task: &TaskWaker) {
        let root = commit.root();
        let generation = self.shared.manifest_flight.start(commit);
        self.inflight = Some(generation);
        let completion: Completion<()> = self.shared.pager.submit_commit_root(root);
        let (s, w) = (Arc::clone(&self.shared), task.clone());
        let _ = self.waker.get(task);
        drop(completion.map(move |r| {
            s.manifest_flight.complete(generation, r);
            w.wake();
            Ok(())
        }));
    }
}

impl Drop for ManifestPump {
    /// A pump dropped with its commit in flight (an application-owned shard dropped before
    /// the commit finished) still holds the exclusion. Finish the commit with its root
    /// commit's outcome, or as failed if that has not arrived (the outcome is unknown, so
    /// the pager is poisoned as for any failed commit), then release, which runs a pending
    /// final close.
    fn drop(&mut self) {
        let Some((commit, result)) = self
            .inflight
            .take()
            .and_then(|g| self.shared.manifest_flight.abandon(g))
        else {
            return;
        };
        let result = result.unwrap_or_else(|| {
            Err(pigeonhole_io::Error::new(
                pigeonhole_io::ErrorKind::Other,
                "the shard running the manifest commit was dropped",
            ))
        });
        end(&self.shared, commit, result);
        release(&self.shared);
    }
}

impl Task for ManifestPump {
    fn run(&mut self, _deadline_nanos: u64, waker: &TaskWaker) -> TaskPoll {
        loop {
            if let Some(generation) = self.inflight {
                #[cfg(feature = "test-hooks")]
                if parked(&self.shared, generation, waker) {
                    return TaskPoll::Blocked;
                }
                match self.shared.manifest_flight.stage(generation) {
                    Stage::Pending => return TaskPoll::Blocked,
                    Stage::Done(commit, result) => {
                        self.inflight = None;
                        // Taking the finished commit hands its exclusion to this thread.
                        let held = UnwindRelease::arm(&self.shared);
                        end(&self.shared, *commit, result);
                        held.disarm();
                        release(&self.shared);
                    }
                    // A thread blocked on the exclusion finished it (and released).
                    Stage::Gone => self.inflight = None,
                }
                if self.shared.manifest_queue.is_empty() {
                    return TaskPoll::Done;
                }
            }
            if !claim(&self.shared) {
                // Someone else is committing and re-checks the queue before letting go.
                crate::shard::trace!("manifest pump: busy, leaving");
                return TaskPoll::Done;
            }
            let held = UnwindRelease::arm(&self.shared);
            let begun = begin(&self.shared);
            held.disarm();
            match begun {
                Some(commit) => {
                    // From here the exclusion is the in-flight commit's: this pump's drop
                    // finishes and releases it if the shard goes away first.
                    self.start(commit, waker);
                    return TaskPoll::Blocked;
                }
                None => {
                    release(&self.shared);
                    if self.shared.manifest_queue.is_empty() {
                        return TaskPoll::Done;
                    }
                }
            }
        }
    }

    fn name(&self) -> &'static str {
        "manifest"
    }

    /// Every flush's commit waits for it (D284): taken ahead of compactions on a worker.
    fn commit_path(&self) -> bool {
        true
    }
}

/// A reply closure resolving a [`Notifier`].
pub(crate) fn notify(
    tx: Notifier<Result<ManifestVersion>>,
) -> impl FnOnce(Result<ManifestVersion>) {
    move |r| tx.notify(r)
}

/// D339: the shard count a new tablet's place is derived from (`Catalog::apply`'s
/// `PutTablet`): 1 while every tablet stays on shard 0 (`BalanceConfig::one_shard`), so it
/// goes there.
fn new_tablet_shards(shared: &Shared) -> usize {
    if shared.balance.one_shard {
        1
    } else {
        shared.shards
    }
}
