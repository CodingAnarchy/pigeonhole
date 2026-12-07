use super::*;

/// A fault seam (tests): nodes cut off from their peers. A cut node's dials of its peers
/// fail, and so do its peers' dials of it, for maps, pushes and leases; its process runs on
/// and answers its own clients (D326's cut-off owner). Set through [`cut_node`].
#[cfg(test)]
static CUT_OFF: Mutex<Vec<Cut>> = Mutex::new(Vec::new());

/// One cut node: its directory, its address, and its cluster's node directories. Its
/// address matches only a dial from one of those directories, so an entry a finished or
/// panicked test left can't cut a later test's node that took the same port (#2095).
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
struct Cut {
    dir: PathBuf,
    address: String,
    cluster: Vec<PathBuf>,
}

/// Cuts the node in `dir` at `address` off from its peers in `cluster` (its cluster's node
/// directories) both ways, or joins it again (`off` false).
#[cfg(test)]
pub(crate) fn cut_node(dir: &Path, address: &str, cluster: &[PathBuf], off: bool) {
    let mut cut = CUT_OFF.lock().unwrap_or_else(PoisonError::into_inner);
    cut.retain(|c| !(c.dir == dir && c.address == address));
    if off {
        cut.push(Cut {
            dir: dir.to_owned(),
            address: address.to_owned(),
            cluster: cluster.to_vec(),
        });
    }
}

/// A fault seam (tests): the node in each directory can't reach the paired address, one way
/// (D330 PR 2's test 7: an owner cut off from the writer alone). List both ways to cut a
/// pair.
#[cfg(test)]
pub(crate) static CUT_BETWEEN: Mutex<Vec<(PathBuf, String)>> = Mutex::new(Vec::new());

/// A fault seam (tests): nodes acting as a build before `nearest_qualifiers` (#1915 PR 3),
/// by cluster directory. `status`: its `Status` leaves the feature out. `parts`: its
/// partitions' nearest searches rank every qualifier, as such a build's would (with
/// `status` false, a peer that changed build within the entry node's features cache).
#[cfg(test)]
pub(crate) static OLD_NEAREST: Mutex<Vec<(PathBuf, OldNearest)>> = Mutex::new(Vec::new());

/// A fault seam (tests): nodes acting as a build before `memory_tool_fields` (#1915 PR 3b),
/// by cluster directory: their `Status` leaves the feature out.
#[cfg(test)]
pub(crate) static OLD_MEMORY: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// A fault seam (tests): nodes acting as a build before `ForwardBulkLoad` (#1722 PR 3), by
/// cluster directory: their `Status` leaves `index_bulk_load` out.
#[cfg(test)]
pub(crate) static OLD_BULK_LOAD: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// A fault seam (tests): nodes acting as a build before `replica_acks` (D335 PR 1), by
/// cluster directory: their `Replication.FollowAcked` answers UNIMPLEMENTED, as an older
/// build's tonic router would.
#[cfg(test)]
pub(crate) static OLD_FOLLOW: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// A fault seam (tests): nodes acting as a build before #2330, by cluster directory: a
/// range move's source reports no `MoveStatus.source_head_seqno`.
#[cfg(test)]
pub(crate) static OLD_MOVE_HEAD: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// A hold seam (tests): owners, by cluster directory, that hold back the acknowledgements
/// their replicas send (D335 PR 2), as a replica that stopped acknowledging would. While
/// listed, a stream keeps only its latest; once lifted, that one counts within a tick.
#[cfg(test)]
pub(crate) static HOLD_ACKS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// A fault seam (tests): nodes acting as a build before `ClusterMap.indexes` (#1722), by
/// cluster directory: their `Status` leaves `indexes` out.
#[cfg(test)]
pub(crate) static OLD_INDEXES: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// A fault seam (tests): nodes acting as a build without the named map feature (the
/// adopted features' tests, #2237), by cluster directory: their `Status` leaves it out, and
/// they refuse a map that adopted it.
#[cfg(test)]
pub(crate) static OLD_FEATURE: Mutex<Vec<(PathBuf, &'static str)>> = Mutex::new(Vec::new());

/// A hold seam (tests): nodes whose `Status` doesn't answer while their cluster directory
/// is listed, as a stalled peer's wouldn't.
#[cfg(test)]
pub(crate) static HOLD_STATUS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// A fault seam (tests, #2073): nodes that hold no election while their cluster directory is
/// listed.
#[cfg(test)]
pub(crate) static NO_ELECTION: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// A fault seam (tests, #2073): candidates whose real vote requests reach no peer, past a
/// pre-vote that did: an election lost between the two rounds. Its own vote is recorded.
#[cfg(test)]
pub(crate) static DROP_VOTES: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// A fault seam (tests, #2073): writers that don't adopt a stranded node's term, so a test
/// can watch the cluster with the node still stranded.
#[cfg(test)]
pub(crate) static NO_ADOPT: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// A hold seam (tests, #2159): an install on a node whose cluster directory is listed waits
/// after its term fence, before it persists the map, until the directory is unlisted. It
/// lists the directory in [`INSTALL_HELD`] once it waits.
#[cfg(test)]
pub(crate) static HOLD_INSTALL: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// The nodes whose install [`HOLD_INSTALL`] holds or held, by cluster directory.
#[cfg(test)]
pub(crate) static INSTALL_HELD: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// [`HOLD_INSTALL`]'s wait, in an install.
#[cfg(test)]
pub(crate) fn hold_install(dir: &Path) {
    if !seam(&HOLD_INSTALL, dir) {
        return;
    }
    INSTALL_HELD
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(dir.to_owned());
    while seam(&HOLD_INSTALL, dir) {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

/// A fault seam (tests): the node in each listed directory follows as a build before D335's
/// replication listener does: its replica copies dial their owner's `address`, whatever the
/// map's `replication_address` says.
#[cfg(test)]
pub(crate) static IGNORE_REPLICATION_ADDRESS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// Whether the seam `list` names this node's directory `dir`.
#[cfg(test)]
pub(crate) fn seam(list: &Mutex<Vec<PathBuf>>, dir: &Path) -> bool {
    list.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|d| d == dir)
}

/// How [`OLD_NEAREST`] has a node act.
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum OldNearest {
    /// `Status` leaves `nearest_qualifiers` out.
    Status,
    /// The node's partitions ignore `NearestRequest.qualifiers`.
    Parts,
}

/// Whether [`OLD_NEAREST`] has the node or partition at `path` act as `how`.
#[cfg(test)]
pub(crate) fn old_nearest(path: &Path, how: OldNearest) -> bool {
    OLD_NEAREST
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|(d, h)| *h == how && path.starts_with(d))
}

/// Whether [`CUT_OFF`] cuts the node in `dir` and the peer at `address` apart, both ways: a
/// call's receiver asks it of its sender (#2259), where [`CUT_BETWEEN`]'s one-way entries,
/// keyed by the dialing side's directory, don't apply.
#[cfg(test)]
pub(super) fn cut_apart(dir: &Path, address: &str) -> bool {
    CUT_OFF
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|c| c.dir == dir || (c.address == address && c.cluster.iter().any(|d| d == dir)))
}

/// Whether the node in `dir` can't reach the peer at `address`. Checked before a dial, again
/// once it connected, and when a fetched map arrives; a pushed map's receiver checks
/// [`cut_apart`]. So a call that began before a cut delivers nothing after it (#2259).
#[cfg(test)]
pub(super) fn cut_off(dir: &Path, address: &str) -> bool {
    cut_apart(dir, address)
        || CUT_BETWEEN
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .any(|(d, a)| d == dir && a == address)
}

/// A fault seam (tests, D335 PR 2b): the grantor in each directory fails its writes of
/// `cluster-degraded.json`, so it echoes no record.
#[cfg(test)]
pub(crate) static FAIL_DEGRADED_WRITES: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// A fault seam (tests): owners, by cluster directory, that count none of the echoes of a
/// round carrying a partition's clear (D335 PR 2b), as if every one were lost: the
/// grantors record CLEAR, and the owner is still leaving (#2332).
#[cfg(test)]
pub(crate) static LOSE_CLEAR_ECHOES: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

#[cfg(test)]
pub(crate) fn fail_degraded_writes(dir: &Path) -> bool {
    FAIL_DEGRADED_WRITES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|d| d == dir)
}

/// A hold seam (tests, #2271): the node in each listed directory runs none of its own
/// rounds in the background while it's listed. Its start sync
/// ([`Node::sync_on_start`](super::Node::sync_on_start)) and each of its lease renewals
/// ([`Node::renew_leases`](super::Node::renew_leases)) wait before they begin, so the node
/// learns no peer's newer map by itself, and a test can show its map is behind right up to
/// the call that must find that out (an unfence's own round isn't held). A round already
/// begun isn't stopped. What its peers send it still arrives.
#[cfg(test)]
pub(crate) static HOLD_ROUNDS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// Waits while [`HOLD_ROUNDS`] lists `dir`.
#[cfg(test)]
pub(crate) async fn hold_rounds(dir: &Path) {
    while HOLD_ROUNDS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|d| d == dir)
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A hold seam (tests): the node in each listed directory holds every `Forward` it serves,
/// once past the caller check, until its directory leaves the list, as a forward does
/// behind a slow branch (#2258). Each held call is in [`HELD_FORWARDS`] while it waits.
#[cfg(test)]
pub(crate) static HOLD_FORWARDS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// The node directory of each `Forward` that [`HOLD_FORWARDS`] holds now.
#[cfg(test)]
pub(crate) static HELD_FORWARDS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// Waits while [`HOLD_FORWARDS`] lists `dir`.
#[cfg(test)]
pub(crate) async fn hold_forward(dir: &Path) {
    let held = || {
        HOLD_FORWARDS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .any(|d| d == dir)
    };
    if !held() {
        return;
    }
    HELD_FORWARDS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(dir.to_owned());
    while held() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut h = HELD_FORWARDS.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(i) = h.iter().position(|d| d == dir) {
        h.remove(i);
    }
}
