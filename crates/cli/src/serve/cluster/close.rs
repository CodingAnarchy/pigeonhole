//! `phdb cluster close P --node N` (D317 amendment 2): a fenced partition closed on its
//! node, its files final, so a relocation can copy them.
//!
//! Close answers `CLOSED` at once and hashes the files in the background (perf287's S6):
//! `Status` shows them once hashed, a failed hash sets the partition's `error`, and `close`
//! again retries it. Every file's pages are dropped from the page cache as it's hashed, so
//! a closed partition's files don't hold memory the open ones use.
//!
//! What still holds the partition when it closes: its feed hubs fail (their clients
//! resume from their tokens elsewhere), its bulk load, text rebuilds and vector index
//! threads end, and a call already running on it answers `PartitionUnavailable`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use super::Node;
use crate::serve::errors::ApiError;
use crate::serve::proto::{LocalPartition, LocalPartitionState, PartitionFile};

/// How long a close waits for the writes a fence admitted to finish.
const DRAIN: Duration = Duration::from_secs(30);

/// A partition closed here: its file's epoch, and its files' hashes.
#[derive(Debug, Clone)]
pub(crate) struct Closed {
    /// The file's epoch when it closed.
    pub(super) epoch: u64,
    files: Hashing,
    /// Which close this is: a hash started for an earlier close of the same partition
    /// (reopened, written, closed again) never lands on this one (cli692's S2 on #1755).
    generation: u64,
    /// The database's own close error, if it reported one (cli692's N4).
    error: Option<String>,
    /// Its database is still closing: until then a read of the file is refused by the
    /// writer lock, which isn't a finding (cli692's N1 and S1 on #1769).
    db_open: bool,
}

/// A hold seam (tests): the next close in this cluster directory waits, after the partition
/// left the parts and before its database closes, until the sender is dropped or sends.
#[cfg(test)]
pub(crate) static HOLD_BEFORE_DB_CLOSE: std::sync::Mutex<
    Option<(std::path::PathBuf, std::sync::mpsc::Receiver<()>)>,
> = std::sync::Mutex::new(None);

/// A fault seam (tests): the next close in each listed cluster directory finds its drain
/// failed, as one whose writes admitted before the fence still ran after [`DRAIN`] would.
/// One entry per directory, so tests running at once don't take each other's.
#[cfg(test)]
pub(crate) static FAIL_DRAIN: std::sync::Mutex<Vec<std::path::PathBuf>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
fn fail_drain(dir: &std::path::Path) -> bool {
    let mut armed = FAIL_DRAIN
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let at = armed.iter().position(|d| d == dir);
    at.map(|i| armed.swap_remove(i)).is_some()
}

/// Each close's [`Closed::generation`].
static CLOSES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[derive(Debug, Clone)]
enum Hashing {
    Running,
    Done(Vec<PartitionFile>),
    Failed(String),
}

impl Closed {
    /// File `name` of partition `id` (a suffix after its database path, ICR 0135: `""` the
    /// main file, `-wal-<n>`, `-feed`) as hashed at this close: what a relocation by copy
    /// downloads (D317 ticket 6). Only once the hash is done; a name it didn't list is
    /// `NotFound`.
    pub(crate) fn file(&self, id: &str, name: &str) -> Result<&PartitionFile, ApiError> {
        match &self.files {
            Hashing::Running => Err(ApiError::failed_precondition(format!(
                "partition {id:?} is closed, and its files are still being hashed: wait for \
                 `phdb cluster status` to list them"
            ))),
            Hashing::Failed(e) => Err(ApiError::failed_precondition(format!(
                "partition {id:?}'s files' hash failed (close it again to retry): {e}"
            ))),
            Hashing::Done(files) => files.iter().find(|f| f.name == name).ok_or_else(|| {
                let names: Vec<&str> = files.iter().map(|f| f.name.as_str()).collect();
                ApiError::not_found(format!(
                    "partition {id:?} closed here has no file {name:?}: its files are {names:?}"
                ))
            }),
        }
    }

    /// Its line in `Status`.
    pub(crate) fn describe(&self, lp: &mut LocalPartition) {
        lp.set_state(LocalPartitionState::Closed);
        lp.epoch = self.epoch;
        // Between the close's swap and its database's close, a read of the file is still
        // refused by the writer lock: transient, and the partition's identity was the map's
        // while it served (cli692's N1 on #1769). Once it has closed, the file's own read
        // stands: a finding there is real (S1).
        if self.db_open {
            lp.ok = true;
            lp.error.clear();
        }
        if let Some(e) = &self.error {
            lp.ok = false;
            lp.error = format!("its database's close reported: {e}");
        }
        match &self.files {
            Hashing::Running => {}
            Hashing::Done(files) => lp.files.clone_from(files),
            Hashing::Failed(e) => {
                lp.ok = false;
                if !lp.error.is_empty() {
                    lp.error.push_str("; ");
                }
                lp.error.push_str(&format!(
                    "its files' hash failed (close it again to retry): {e}"
                ));
            }
        }
    }
}

impl Node {
    /// Closes partition `id`, which must be fenced: once the writes its fence admitted have
    /// finished, it stops being served (its calls answer `PartitionUnavailable`), its users
    /// end, and its database closes. Its files are hashed in the background. Closed already:
    /// a failed hash is retried, and nothing else is done.
    pub(crate) async fn close(self: &Arc<Self>, id: &str) -> Result<(), ApiError> {
        let _one = self.fences.changing.lock().await;
        let _open = self.opening.lock().await;
        // Read in a statement of its own, so the lock is released before `hash_soon` takes
        // it: held through an `if let`'s body, the second lock never returned.
        let failed = self
            .fences
            .closed(id, |closed| matches!(closed.files, Hashing::Failed(_)));
        if let Some(failed) = failed {
            if failed {
                self.hash_soon(id);
            }
            return Ok(());
        }
        let (gate, epoch) = self
            .fences
            .gate(id)
            .ok_or_else(|| super::fence::not_here(id))?;
        if gate.fenced().is_none() {
            return Err(ApiError::failed_precondition(format!(
                "partition {id:?} is serving writes: fence it first (phdb cluster fence)"
            )));
        }
        // Its fence is the operator's from here, and persisted, as `fence`'s is (simp724's S1
        // on #1800): a fence since the node started is kept nowhere, and a closed partition
        // reopens at a restart while the map still names this node. A peer's map would then
        // lift that fence, in the middle of a move that copied the closed files.
        gate.fence();
        let mut fenced = self.fences.operator().clone();
        if fenced.insert(id.to_owned()) {
            self.persist_fences(fenced).await?;
        }
        let drained = gate.drained(DRAIN).await;
        #[cfg(test)]
        let drained = if fail_drain(&self.dir) {
            Err(1)
        } else {
            drained
        };
        drained.map_err(|n| {
            ApiError::failed_precondition(format!(
                "partition {id:?}: {n} writes admitted before its fence still run after {}s; \
                 close it again once they finish",
                DRAIN.as_secs()
            ))
        })?;
        let shared = self
            .server
            .get()
            .and_then(|o| o.shared.upgrade())
            .ok_or_else(|| {
                ApiError::unsupported(
                    "this node can't close a partition: it wasn't started to open and close \
                     partitions while it serves",
                )
            })?;
        let cluster = shared
            .router
            .cluster
            .as_ref()
            .ok_or_else(|| ApiError::internal("not a cluster node"))?;
        // Out of the parts first: no new call reaches it from here.
        let mut parts = (*cluster.parts.load_full()).clone();
        let service = parts.remove(id).ok_or_else(|| super::fence::not_here(id))?;
        cluster.parts.store(Arc::new(parts.clone()));
        self.fences.close(
            id,
            Closed {
                epoch,
                files: Hashing::Running,
                generation: CLOSES.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                error: None,
                db_open: true,
            },
        );
        // Its users end and its database closes, off the async threads.
        let id_for_feeds = id.to_owned();
        #[cfg(test)]
        let dir = self.dir.clone();
        let closed = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            {
                let mut armed = HOLD_BEFORE_DB_CLOSE
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if armed.as_ref().is_some_and(|(d, _)| *d == dir) {
                    let (_, wait) = armed.take().expect("armed");
                    drop(armed);
                    let _ = wait.recv();
                }
            }
            let Some(part) = service.part_opt() else {
                return Ok(());
            };
            // Its cluster feed components end as a partition that went away, which a
            // subscription with `allow_partial` waits out and opens again where the map
            // then puts it; not with the engine's `Closed` from the close below, which ends
            // every subscription (audit120's S-C5).
            part.feeds
                .end_parts(ApiError::partition_unavailable(format!(
                    "partition {id_for_feeds:?} closed on this node"
                )));
            part.feeds.fail_all();
            part.bulk.stop();
            part.close_users();
            part.db.clone().close()
        })
        .await;
        // The database's close is over either way, its task's join failing included: the
        // record stops saying it's still closing, so Status shows its error rather than
        // waiting on it for ever (cli692's nit on #1769).
        let joined = closed.as_ref().err().map(ToString::to_string);
        self.fences.closed(id, |c| {
            c.db_open = false;
            match (&closed, &joined) {
                (_, Some(e)) => c.error = Some(format!("the close's task failed: {e}")),
                (Ok(Err(e)), None) => c.error = Some(e.to_string()),
                _ => {}
            }
        });
        let closed = closed?;
        if let Err(e) = closed {
            eprintln!("phdb serve: partition {id} closed, and its close reported: {e}");
        }
        // Its shards' CPUs are free now: the server's threads take them back.
        if let Some(server) = self.server.get() {
            super::open::remask_off_async(
                &server.placement,
                &parts,
                format!("partition {id} closed"),
            )
            .await;
            // Its memory is free now too: the partitions left take their shares of
            // --engine-memory back (#1761), grown after the engine closed, never before.
            if let Some(total) = server.engine_memory {
                super::open::resplit_after_close(self, total, &parts, id).await;
            }
        }
        eprintln!("phdb serve: partition {id} closed: hashing its files");
        self.hash_soon(id);
        // It serves nothing now: its grants go, so a planned move's new node needn't wait
        // them out (D326 PR 2).
        self.release_soon(id, epoch);
        Ok(())
    }

    /// File `name` of partition `id`, closed here ([`Closed::file`]), and its path: what
    /// `Admin.BackupDownload`'s `fenced_file` streams (D317 ticket 6). The name is one the
    /// close's hash listed, so the path is one of the partition's own files.
    ///
    /// Refused while the partition is being reopened. Its close record, and the hashes it
    /// kept, last until the reopen serves it (#2113), but its engine is open and writing
    /// before then. The stream reads the file directly, so no writer lock would refuse it
    /// (perf287 on #2168).
    pub(crate) fn closed_file(
        &self,
        id: &str,
        name: &str,
    ) -> Result<(PathBuf, PartitionFile), ApiError> {
        if self.fences.is_opening(id) {
            return Err(ApiError::failed_precondition(format!(
                "partition {id:?} is being reopened on this node, so its files are changing: \
                 close it again to copy them"
            )));
        }
        let file = self
            .fences
            .closed(id, |closed| closed.file(id, name).cloned())
            .ok_or_else(|| {
                ApiError::failed_precondition(format!(
                    "partition {id:?} isn't closed on this node: fence and close it first"
                ))
            })??;
        let mut path = self.dir.join(format!("{id}.phdb")).into_os_string();
        path.push(&file.name);
        Ok((PathBuf::from(path), file))
    }

    /// Hashes closed partition `id`'s files in a blocking task, keeping the outcome for
    /// `Status`.
    fn hash_soon(&self, id: &str) {
        let Some(node) = self.me.upgrade() else {
            return;
        };
        let Some(generation) = self.fences.closed(id, |c| {
            c.files = Hashing::Running;
            c.generation
        }) else {
            return;
        };
        let id = id.to_owned();
        let path = self.dir.join(format!("{id}.phdb"));
        tokio::task::spawn_blocking(move || {
            let files = match hash_files(&path) {
                Ok(files) => Hashing::Done(files),
                Err(e) => {
                    eprintln!("phdb serve: partition {id}: hashing its closed files: {e}");
                    Hashing::Failed(e)
                }
            };
            // Still this close: a reopen meanwhile dropped it, and a later close of the same
            // partition has its own hash (cli692's S2).
            node.fences.closed(&id, |c| {
                if c.generation == generation {
                    c.files = files;
                }
            });
        });
    }
}

/// Every file of the database at `path`, by its suffix, with its size and SHA-256.
fn hash_files(path: &Path) -> Result<Vec<PartitionFile>, String> {
    let files: Vec<PathBuf> = pigeonhole::Pigeonhole::database_files(path)
        .map_err(|e| format!("list {}'s files: {e}", path.display()))?;
    files
        .iter()
        .map(|file| {
            let name = pigeonhole::Pigeonhole::database_file_suffix(path, file)
                .ok_or_else(|| format!("{} isn't one of its files", file.display()))?;
            let (bytes, sha256) = hash_file(file)?;
            Ok(PartitionFile {
                name: name.to_owned(),
                bytes,
                sha256: sha256.to_vec().into(),
            })
        })
        .collect()
}

/// `file`'s size and SHA-256, read through once; its pages are dropped from the page cache
/// as it goes (Linux), since nothing reads a closed partition's files soon.
fn hash_file(file: &Path) -> Result<(u64, [u8; 32]), String> {
    let failed = |e: std::io::Error| format!("read {}: {e}", file.display());
    let mut f = std::fs::File::open(file).map_err(failed)?;
    let (bytes, sha256) = crate::serve::backup::sha256_of(&mut f).map_err(failed)?;
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd as _;
        // Advice only: a failure leaves the pages to the kernel.
        let _ = nix::fcntl::posix_fadvise(
            f.as_raw_fd(),
            0,
            0,
            nix::fcntl::PosixFadviseAdvice::POSIX_FADV_DONTNEED,
        );
    }
    Ok((bytes, sha256))
}

/// Where `drop-partition` moves a partition's files: inside the cluster directory, so the
/// move is a rename, and never deleted by the node.
pub(crate) const DROPPED: &str = ".phdb-dropped";

impl Node {
    /// `phdb cluster drop-partition P --node N` (D317 ticket 6): moves partition `id`'s files
    /// (and any `.replaced` ones an install moved aside) to
    /// `.phdb-dropped/<P>-<epoch>-<unix time>/`, deleting nothing: the operator deletes that
    /// directory once the move is checked. Refused while the map names this node for it,
    /// or it's open here. The reply's `file` is the directory, relative to the cluster's.
    pub(crate) async fn drop_partition(
        self: &Arc<Self>,
        id: &str,
    ) -> Result<LocalPartition, ApiError> {
        let _one = self.fences.changing.lock().await;
        let _open = self.opening.lock().await;
        if !super::map::id_ok(id) {
            return Err(ApiError::invalid(format!("{id:?} isn't a partition id")));
        }
        if let Ok(map) = self.get_map()
            && map
                .partitions
                .iter()
                .any(|p| p.id == id && p.node == self.id)
        {
            return Err(ApiError::failed_precondition(format!(
                "the cluster map (version {}) still places partition {id:?} on this node: move \
                 it first (phdb cluster relocate)",
                map.map_version
            )));
        }
        if self.part_state(id).is_some() {
            return Err(ApiError::failed_precondition(format!(
                "partition {id:?} is open here: close it first (phdb cluster close)"
            )));
        }
        // D336 PR 3a: an old owner's file open as a tail source is being read.
        if self.tail_sources.holds(id) {
            return Err(ApiError::failed_precondition(format!(
                "partition {id:?}'s file here is open as the source of a tail replay: it closes {}s after the replay's last read",
                super::tail_source::TAIL_SOURCE_IDLE.as_secs()
            )));
        }
        // D336 §9 (cli692's Amendment 2, #2335): this node's file is an old owner's tail
        // while a PENDING event names it, between replays as well as during one. Moved aside,
        // the replay finds no file and can only discard the tail.
        if let Some(e) = self.pending_tail_of_file(id).await {
            return Err(ApiError::failed_precondition(format!(
                "this node's file of partition {id:?} (epoch {}) holds its old owner's tail, \
                 PENDING since the failover to node {:?} at epoch {}: replay it or discard it \
                 (phdb cluster replay-tail {id} [--discard]) before dropping it",
                e.from_epoch, e.to, e.to_epoch
            )));
        }
        // D331 PR 6 (audit120's S1): a node the map still lists among the partition's
        // replicas keeps its copy, open or not (seeding, a failed open), now that a merge
        // drops files with no operator looking. One exception (R1): a copy an unfinished
        // promote stamped, at an epoch a failover event names for this node, which failover
        // tells the operator to drop here (#2087).
        if let Ok(map) = self.get_map()
            && let Some(p) = map
                .partitions
                .iter()
                .find(|p| p.id == id && super::map::holds_copy(p, &self.id))
        {
            let path = self.dir.join(format!("{id}.phdb"));
            let epoch = tokio::task::spawn_blocking(move || {
                super::identity::read_file(&path)
                    .ok()
                    .flatten()
                    .map(|i| i.epoch)
            })
            .await
            .ok()
            .flatten();
            let orphan = epoch.is_some_and(|e| {
                e != p.epoch
                    && map.failovers.iter().any(|f| {
                        f.kind() == crate::serve::proto::FailoverKind::Partition
                            && f.partition == id
                            && f.to == self.id
                            && f.to_epoch == e
                    })
            });
            if !orphan {
                return Err(ApiError::failed_precondition(format!(
                    "the cluster map (version {}) lists this node among partition {id:?}'s \
                     replicas: set a map without it there first (phdb cluster set-map)",
                    map.map_version
                )));
            }
        }
        // A replica copy (D328) closes when a map drops it here.
        if self.replica_open(id) {
            return Err(ApiError::failed_precondition(format!(
                "this node holds a replica of partition {id:?}, still open: set a map without \
                 this node in its replicas first (phdb cluster set-map)"
            )));
        }
        let dir = self.dir.clone();
        let part = id.to_owned();
        let moved = tokio::task::spawn_blocking(move || move_aside(&dir, &part)).await?;
        // Its operator fence goes with its files, moved now or before (a reconcile's
        // move-aside): a later partition of the name (a split run again with the same --id)
        // isn't fenced by it (audit120's S3, cli692's S2 on #2130).
        // Only once its files are gone: a move that failed part way may leave the main file
        // (audit120's nit).
        let gone = match &moved {
            Ok(_) => true,
            Err(e) => e
                .message
                .contains(&format!("has no files of partition {id}")),
        };
        if gone {
            self.forget_operator_fence(id).await?;
        }
        let lp = moved?;
        self.fences.forget_closed(id);
        eprintln!(
            "phdb serve: partition {id}'s files moved to {}: delete it once checked",
            lp.file
        );
        Ok(lp)
    }

    /// The PENDING failover event of partition `id` whose tail is this node's file of it (the
    /// event names this node, and the file's epoch is the event's `from_epoch`), if any. A
    /// file whose identity can't be read is taken as the tail's while any PENDING event
    /// names this node: refusing a drop is the safe side (#2335).
    async fn pending_tail_of_file(&self, id: &str) -> Option<crate::serve::proto::FailoverEvent> {
        let map = self.get_map().ok()?;
        let pending: Vec<_> = map
            .failovers
            .into_iter()
            .filter(|e| {
                e.kind() == crate::serve::proto::FailoverKind::Partition
                    && e.partition == id
                    && e.from == self.id
                    && e.tail_state() == crate::serve::proto::TailState::Pending
            })
            .collect();
        if pending.is_empty() {
            return None;
        }
        let path = self.dir.join(format!("{id}.phdb"));
        let epoch = tokio::task::spawn_blocking(move || {
            if !path.exists() {
                return Ok(None);
            }
            super::identity::read_file(&path).map(|i| i.map(|i| i.epoch))
        })
        .await
        // A read that didn't finish is one that couldn't tell: refused, as below
        // (feed1248 on #2349).
        .unwrap_or_else(|e| Err(e.to_string()));
        match epoch {
            // No file here: nothing to drop, nor to keep.
            Ok(None) => None,
            Ok(Some(epoch)) => pending.into_iter().find(|e| e.from_epoch == epoch),
            Err(_) => pending.into_iter().next(),
        }
    }
}

/// [`Node::drop_partition`]'s move, on a blocking thread.
pub(super) fn move_aside(dir: &Path, id: &str) -> Result<LocalPartition, ApiError> {
    let main = dir.join(format!("{id}.phdb"));
    let mut files = pigeonhole::Pigeonhole::database_files(&main)
        .map_err(|e| ApiError::internal(format!("list {}'s files: {e}", main.display())))?;
    let prefix = format!("{id}.phdb");
    if let Ok(entries) = std::fs::read_dir(dir) {
        for e in entries.flatten() {
            let n = e.file_name().to_string_lossy().into_owned();
            if n.starts_with(&prefix) && n.contains(".replaced") {
                files.push(e.path());
            }
        }
        // A stopped promote's intent (#2156), and its fork token (D336), go with the file
        // they were for.
        for side in [
            super::stamp::promote_intent(dir, id),
            super::stamp::promote_fork(dir, id),
            super::stamp::promote_converted(dir, id),
            super::stamp::promote_transferred(dir, id),
        ] {
            if side.exists() {
                files.push(side);
            }
        }
    }
    if files.is_empty() {
        return Err(ApiError::not_found(format!(
            "this node has no files of partition {id}"
        )));
    }
    // The epoch from the file's identity, read without opening it for writes; 0 when a
    // drop that stopped part way already moved the main file.
    let epoch = if main.exists() {
        super::identity::read_file(&main)
            .map_err(ApiError::internal)?
            .map_or(0, |i| i.epoch)
    } else {
        0
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let name = format!("{id}-{epoch}-{now}");
    let to = dir.join(DROPPED).join(&name);
    if to.exists() {
        return Err(ApiError::failed_precondition(format!(
            "{} exists already: try again in a second",
            to.display()
        )));
    }
    std::fs::create_dir_all(&to)
        .map_err(|e| ApiError::internal(format!("create {}: {e}", to.display())))?;
    // The main file last (cli692's N6 on #1755): a drop that stops part way leaves it, or
    // only sidecars, and a retry lists what's left and finishes.
    files.sort_by_key(|f| *f == main);
    for f in &files {
        let Some(n) = f.file_name() else { continue };
        std::fs::rename(f, to.join(n))
            .map_err(|e| ApiError::internal(format!("move {}: {e}", f.display())))?;
    }
    super::upload::sync_dir(&to);
    super::upload::sync_dir(dir);
    let mut lp = LocalPartition {
        id: id.to_owned(),
        epoch,
        file: format!("{DROPPED}/{name}"),
        ok: true,
        ..Default::default()
    };
    lp.set_state(LocalPartitionState::Unspecified);
    Ok(lp)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn closed(files: Hashing) -> Closed {
        Closed {
            epoch: 3,
            files,
            generation: 0,
            error: None,
            db_open: false,
        }
    }

    #[test]
    fn a_partition_is_one_thing_at_a_time_here_and_gone_when_it_is_nothing() {
        use crate::serve::proto::LocalPartitionState::{
            Closed as IsClosed, Fenced, Opening, Unspecified,
        };
        let dir = pigeonhole::doc_support::temp_dir();
        let n = super::super::tests::node(&dir, "a");
        let state = || n.local_state("p1").0;
        let closed = |epoch| Closed {
            epoch,
            ..closed(Hashing::Running)
        };
        assert_eq!(state(), Unspecified);
        // An open: marked, served (with no lease yet), and the mark lifted.
        n.fences.set_opening("p1", true);
        assert_eq!(state(), Opening);
        n.serve_gate("p1", &n.new_gate("p1"), 1);
        assert_eq!(state(), Fenced);
        assert!(n.fences.is_opening("p1"), "until the open ends");
        n.fences.set_opening("p1", false);
        assert_eq!(state(), Fenced);
        // A served partition isn't closed, and forgetting a close leaves it served.
        assert!(n.fences.closed("p1", |_| ()).is_none());
        n.fences.forget_closed("p1");
        assert!(n.fences.gate("p1").is_some());
        // A close: closed and no longer served, in one step.
        n.fences.close("p1", closed(1));
        assert_eq!(state(), IsClosed);
        assert!(n.fences.gate("p1").is_none());
        assert_eq!(n.fences.closed("p1", |c| c.epoch), Some(1));
        // A reopen that fails leaves it closed; one that succeeds makes it served.
        n.fences.set_opening("p1", true);
        assert_eq!(state(), IsClosed);
        n.fences.set_opening("p1", false);
        assert_eq!(state(), IsClosed);
        n.serve_gate("p1", &n.new_gate("p1"), 2);
        assert!(n.fences.closed("p1", |_| ()).is_none());
        assert_eq!(n.fences.gate("p1").map(|(_, epoch)| epoch), Some(2));
        // Closed again, then its close forgotten (stamped over, or dropped): nothing.
        n.fences.close("p1", closed(2));
        n.fences.forget_closed("p1");
        assert_eq!(state(), Unspecified);
        assert!(n.fences.entries() == 0);
        // A mark alone goes with the open that set it.
        n.fences.set_opening("p2", true);
        n.fences.set_opening("p2", false);
        assert!(n.fences.entries() == 0);
    }

    #[test]
    fn a_closed_file_is_given_only_once_its_hash_listed_it() {
        let file = |name: &str| PartitionFile {
            name: name.into(),
            bytes: 7,
            sha256: vec![1; 32].into(),
        };
        let e = closed(Hashing::Running).file("p1", "").unwrap_err();
        assert_eq!(e.code, "FailedPrecondition");
        assert!(e.message.contains("still being hashed"), "{}", e.message);
        let e = closed(Hashing::Failed("disk".into()))
            .file("p1", "")
            .unwrap_err();
        assert_eq!(e.code, "FailedPrecondition");
        assert!(e.message.contains("close it again"), "{}", e.message);
        assert!(e.message.contains("disk"), "{}", e.message);
        let done = closed(Hashing::Done(vec![file(""), file("-wal-0"), file("-feed")]));
        assert_eq!(done.file("p1", "").unwrap(), &file(""));
        assert_eq!(done.file("p1", "-feed").unwrap(), &file("-feed"));
        let e = done.file("p1", "-wal-1").unwrap_err();
        assert_eq!(e.code, "NotFound");
        assert!(
            e.message.contains("-wal-0"),
            "names the files it has: {}",
            e.message
        );
    }
}
