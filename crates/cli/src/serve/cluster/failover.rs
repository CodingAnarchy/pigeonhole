//! Partition failover by the map's writer (D330 PR 2, design §4–6, ICR 0117's D330 section).
//!
//! While the map has `failover` on, the writer checks after each lease round
//! ([`Node::maybe_fail_over`], one of its duties, off the round's task):
//! - **Down:** its own grant of P to P's owner ran out unrenewed at least the failover margin
//!   A (`--cluster-failover-after-ms`, 2·L by default) ago. A writer that took office after
//!   the grant counts from its first renewal seen, or from L after it took office (simp724's
//!   S3 on the plan): its own missing grants aren't an owner's silence.
//! - **Not failed over, and why** (`NodeStatus.failover_blocked`): the partition opts out
//!   (`Partition.failover` OFF), it has no replicas, its owner answers and serves it or the
//!   operator fenced or closed it there, or no replica qualifies.
//! - **The replica:** of P's replicas, those following, at the writer's own map and term
//!   (simp724's S2 on the design), whose copy is inside P's history and fresh as of the
//!   owner's last renewal plus one heartbeat (and within `--cluster-failover-max-lag-ms` if
//!   set); the one with the highest applied seqno, then map order. A copy stamped by a
//!   pending promote of P is taken first, to finish it (finish only: the plan's F4).
//! - **A partition with `replica_acks` k ≥ 1 (D335 PR 3a, design §8):** while a majority of
//!   the map's nodes durably know P's epoch clear of a fallback ([`coverage`]), the writer
//!   waits for `R − k + 1` of P's replicas to answer with a copy in P's history, and takes
//!   only one at the highest applied position among them, M ([`covered_choice`]). Every
//!   acknowledged write is on `k` replicas, so one of those answers holds it, and the copy
//!   at M holds them all. Freshness and `--cluster-failover-max-lag-ms` don't apply then. A
//!   degraded partition, or one no majority knows clear, takes the rule above.
//! - **The promote** is `phdb cluster promote`'s ([`promote::run`]) over the writer's peers:
//!   the map records it pending before the stamp and done with the move, with the in-doubt
//!   shares the old owner sent with its last renewal (F7), and P's `failover_count` rises.
//!   One at a time: the next waits for a later round.
//!
//! The new owner serves P only once a majority grants its lease, which they do only after
//! their grants to the old one ran out (D326): the survey here only saves a promote that
//! couldn't serve.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use super::promote::{self, How, Promoter};
use super::proto::{
    self, ClusterMap, DegradedState, FailoverKind, FailoverMode, FailoverState, LocalPartition,
    LocalPartitionState, NodeStatus, PartitionRole, ReplicaState, SetMapRequest, StampRequest,
    StatusRequest,
};
use super::{Node, schema};
use crate::exit::Failure;
use crate::serve::acks::Pos;

/// What a promote's `StampRequest` carries beside its transferred shares (D335 PR 4b-2): the
/// cluster, the partition, the epochs and the flags. Well under this, so a transfer bounded
/// by the target's limit less it always fits (#2387).
const STAMP_OVERHEAD: usize = 4 << 10;

/// How often an owner's change feed tells its replicas its durable frontier when idle: a
/// copy's freshness is as of its last message, at most this before the owner's last renewal.
const HEARTBEAT: Duration = Duration::from_secs(1);

/// How long the writer waits for a promoted copy to close, then to serve.
const STEP_WAIT: Duration = Duration::from_secs(60);

/// A test's fault seam: the next failover by a node in each listed cluster directory stops
/// after its stamp, before its map, as the writer dying there would leave it.
#[cfg(test)]
pub(crate) static STOP_AFTER_STAMP: Mutex<Vec<std::path::PathBuf>> = Mutex::new(Vec::new());

/// A test's hold seam: every failover by a node in each listed cluster directory stops after
/// its stamp, before its map, for as long as the directory is listed. A rerun that resumes
/// a stamped promote stops there too, so the test decides when the promote may go on
/// (#2184's CI: with [`STOP_AFTER_STAMP`], the next pass could finish it first).
#[cfg(test)]
pub(crate) static HOLD_AFTER_STAMP: Mutex<Vec<std::path::PathBuf>> = Mutex::new(Vec::new());

/// The writer's failover state.
#[derive(Debug, Default)]
pub(crate) struct Failovers {
    /// The writer term this node last found itself writer at, and when, on its lease clock:
    /// a partition's silence counts from there at the earliest (S3).
    office: Mutex<(u64, u64)>,
    /// Each down partition not failed over, and why, as the last check found them.
    blocked: Mutex<BTreeMap<String, String>>,
    /// When each blocked partition that went through the last survey is due another, on the
    /// lease clock, and the map version it was surveyed at (perf287's S1 on #2069): after
    /// the failover margin, or when the grant it waits on ends (simp724's nit), or on a map
    /// change, not every lease round.
    surveyed: Mutex<HashMap<String, (u64, u64)>>,
    /// When the blocked partitions with a pending promote are next due a look at their
    /// owners, on the lease clock (#2152): once per failover margin, with failover off too.
    waiting_due: Mutex<u64>,
}

/// A test's count: the failover surveys each node (by cluster directory) has run (perf287's
/// S1 on #2069).
#[cfg(test)]
pub(crate) static SURVEYS: Mutex<Vec<(std::path::PathBuf, u64)>> = Mutex::new(Vec::new());

impl Failovers {
    /// When this node took office at `term`, recording `now` if it's a new term.
    pub(super) fn office(&self, term: u64, now: u64) -> u64 {
        let mut o = self.office.lock().unwrap_or_else(PoisonError::into_inner);
        if o.0 != term || o.1 == 0 {
            *o = (term, now);
        }
        o.1
    }

    /// `NodeStatus.failover_blocked`.
    pub(crate) fn blocked(&self) -> HashMap<String, String> {
        self.blocked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    /// The writer's check found `blocked`: each down partition not failed over, and why.
    /// A partition that starts being blocked, or whose reason changes kind, or that stops
    /// being blocked is logged, once per change (#2324): `status` alone showed them.
    fn set_blocked(&self, blocked: BTreeMap<String, String>) {
        let lines = {
            let mut now = self.blocked.lock().unwrap_or_else(PoisonError::into_inner);
            let lines = blocked_changes(&now, &blocked);
            *now = blocked;
            lines
        };
        for line in lines {
            eprintln!("phdb serve: {line}");
        }
    }

    /// This node is no longer the writer: its blocked reasons go, unlogged (they weren't
    /// resolved, only no longer this node's to report).
    fn clear_blocked(&self) {
        self.blocked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    /// Partition `id`'s last blocked reason, if any.
    fn blocked_reason(&self, id: &str) -> Option<String> {
        self.blocked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(id)
            .cloned()
    }

    /// Whether blocked partition `id` is due a survey at `now` under map `version`: never
    /// surveyed, or its due time passed, or the map changed since.
    fn survey_due(&self, id: &str, now: u64, version: u64) -> bool {
        self.surveyed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(id)
            .is_none_or(|(due, v)| *v != version || now >= *due)
    }

    /// The partitions a survey left blocked, each with when it's due again. Only those that
    /// went through it (perf2's S2 on #2069): one that wasn't keeps no stale stamp.
    fn note_surveyed(&self, due: Vec<(String, u64)>, version: u64) {
        let mut s = self.surveyed.lock().unwrap_or_else(PoisonError::into_inner);
        s.clear();
        s.extend(due.into_iter().map(|(id, at)| (id, (at, version))));
    }
}

fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

fn millis(ns: u64) -> u64 {
    ns / 1_000_000
}

/// Another node that still grants down partition `p`'s lease to its owner, and that grant,
/// from the survey's `statuses`. The owner's own grant to itself isn't a majority's: it
/// renews that one even cut off from every grantor, so only the others' count.
fn still_granted<'a>(
    p: &proto::Partition,
    statuses: &'a HashMap<String, NodeStatus>,
) -> Option<(&'a String, &'a proto::LeaseWithheld)> {
    statuses
        .iter()
        .filter(|(id, _)| **id != p.node)
        .find_map(|(id, st)| {
            st.grants
                .iter()
                .find(|g| g.partition == p.id && g.holder == p.node && g.remaining_ms > 0)
                .map(|g| (id, g))
        })
}

/// Partition `p` as the writer sees it before any survey (the module doc's Down): the pure
/// part of [`Node::maybe_fail_over`], which the seeded model calls too (simp724 on #2070).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Check {
    /// Not down: its owner's grant here ran out less than the margin ago, or still runs.
    Up,
    /// Down, and not failed over, for this reason.
    Blocked(String),
    /// Down, for the survey and [`qualify`]: when its owner last renewed it here, on the
    /// writer's lease clock (`None`: not since this node started).
    Survey(Option<u64>),
    /// Not down, with a promote of it left pending: its owner renewed it here since this
    /// node took office, so it came back. Once the survey finds it serving P at its epoch,
    /// the promote is abandoned ([`abandoned`]): it can't safely finish while the old owner
    /// holds a lease, and left pending it would never clear (#2070, simp724).
    Abandon,
}

/// What an abandoned promote of `p` left, while it pins the floor: the copy it stamped,
/// for the operator to drop.
fn orphaned(map: &ClusterMap, p: &proto::Partition) -> Option<String> {
    map.failovers
        .iter()
        .filter(|e| {
            e.kind() == FailoverKind::Partition
                && e.partition == p.id
                && e.state() == FailoverState::Abandoned
                && e.to_epoch > p.epoch
        })
        .max_by_key(|e| e.to_epoch)
        .map(|e| {
            format!(
                "an unfinished promote stamped node {} at epoch {}: drop that copy (phdb cluster \
                 drop-partition {} on node {})",
                e.to, e.to_epoch, p.id, e.to
            )
        })
}

/// Whether `st`, partition `p`'s owner's status, has it serving `p` at its epoch.
pub(crate) fn serves(p: &proto::Partition, st: Option<&NodeStatus>) -> bool {
    st.is_some_and(|st| {
        st.partitions.iter().any(|lp| {
            lp.id == p.id
                && lp.role() != PartitionRole::Replica
                && lp.epoch == p.epoch
                && lp.state() == LocalPartitionState::Serving
        })
    })
}

/// `map` with the live pending promotes of `ids` abandoned, its version raised: the
/// writer's change once each one's owner serves it again (#2070).
pub(crate) fn abandoned(map: &ClusterMap, ids: &[String]) -> ClusterMap {
    let mut m = map.clone();
    m.map_version += 1;
    let epochs: HashMap<&str, u64> = map
        .partitions
        .iter()
        .map(|p| (p.id.as_str(), p.epoch))
        .collect();
    for e in m.failovers.iter_mut().filter(|e| {
        e.kind() == FailoverKind::Partition
            && e.state() == FailoverState::Pending
            && ids.contains(&e.partition)
            && epochs
                .get(e.partition.as_str())
                .is_some_and(|ep| *ep < e.to_epoch)
    }) {
        e.set_state(FailoverState::Abandoned);
    }
    m
}

/// Whether partition `p`'s pending promote is to be abandoned for its owner (#2152). That
/// promote's first map keeps P's lease from the owner ([`promote::pending_promote`]), so an
/// owner that came back can't renew it, and [`check`]'s renewal test never sees it. Its
/// place: `asked`, the owner asked this node for P's lease within the last lease (withheld
/// here, `Grants::asked_withheld_since`), so it runs its rounds and can send; and it answers
/// with P open at its epoch, fenced only for want of its lease (or serving). As with a
/// renewal (#2070), this wins over finishing a stamped copy: the promote never got its final
/// map, which marks it done in the same change, so its copy took no write and the owner holds
/// everything (simp724's Q2 on the plan).
pub(crate) fn owner_ready(
    map: &ClusterMap,
    p: &proto::Partition,
    statuses: &HashMap<String, NodeStatus>,
    asked: bool,
) -> bool {
    if !asked || promote::pending_promote(map, p).is_none() {
        return false;
    }
    statuses.get(&p.node).is_some_and(|st| {
        st.partitions.iter().any(|lp| {
            lp.id == p.id
                && lp.role() != PartitionRole::Replica
                && lp.epoch == p.epoch
                && match lp.state() {
                    LocalPartitionState::Serving => true,
                    LocalPartitionState::Fenced => {
                        lp.fence_reason() != proto::FenceReason::Operator
                    }
                    _ => false,
                }
        })
    })
}

/// `map` with the pending promotes of `ready` (each [`owner_ready`]) abandoned, its version
/// raised, and each promote's copy back in its partition's replicas when its node answers
/// with it below the promote's epoch, unstamped (#2152). A copy that doesn't answer may be
/// stamped: an orphan for the operator to drop, as the guide says.
pub(crate) fn abandoned_for_owner(
    map: &ClusterMap,
    ready: &[proto::Partition],
    statuses: &HashMap<String, NodeStatus>,
) -> ClusterMap {
    let ids: Vec<String> = ready.iter().map(|p| p.id.clone()).collect();
    let mut m = abandoned(map, &ids);
    for p in ready {
        let Some(e) = promote::pending_promote(map, p) else {
            continue;
        };
        let unstamped = statuses.get(&e.to).is_some_and(|st| {
            st.partitions
                .iter()
                .any(|lp| lp.id == p.id && lp.epoch < e.to_epoch)
        });
        if !unstamped {
            continue;
        }
        for q in m.partitions.iter_mut().filter(|q| q.id == p.id) {
            if q.node != e.to && !super::map::holds_copy(q, &e.to) {
                q.replicas.push(e.to.clone());
            }
        }
    }
    m
}

/// [`Check`] for `p` in `map` at `now`: `until` is the end of the owner's last grant of `p`
/// here at its epoch, `office` when this node took office at the map's term, `lease` and
/// `margin` (A) in ns.
pub(crate) fn check(
    map: &ClusterMap,
    p: &proto::Partition,
    until: Option<u64>,
    office: u64,
    now: u64,
    lease: u64,
    margin: u64,
) -> Check {
    let pending = map.failovers.iter().any(|e| {
        e.kind() == FailoverKind::Partition
            && e.partition == p.id
            && e.state() == FailoverState::Pending
            && e.to_epoch > p.epoch
    });
    // Its owner renewed it here in office, and that grant runs: it came back (#2070).
    if pending && until.is_some_and(|u| u > office && now < u) {
        return Check::Abandon;
    }
    // From the owner's last grant here if this node saw it renewed in office, else from a
    // lease after taking office (S3: when P counts as down, only).
    let lapsed_at = match until {
        Some(u) if u > office => u,
        _ => office.saturating_add(lease),
    };
    if now < lapsed_at.saturating_add(margin) {
        return Check::Up;
    }
    // With the map's failover off, a down partition is only reported (§6).
    if !map.failover {
        return Check::Blocked("failover off".to_owned());
    }
    if p.failover() == FailoverMode::Off {
        return Check::Blocked("failover off for this partition".to_owned());
    }
    // A promote left pending has already taken its copy out of the replicas: it's finished
    // from its event (F4), so an empty list doesn't stop it.
    if super::map::failover_replicas(p).next().is_none() && !pending {
        return Check::Blocked("no replicas".to_owned());
    }
    Check::Survey(until.map(|u| u.saturating_sub(lease)))
}

/// The down partitions a pass surveys (perf2's S2 on #2069): every one once any is due, since
/// the survey is the cost, so none keeps a stale reason through another's survey; or, if
/// none is due, none, each keeping its last reason (`Err`).
fn survey_or_keep(down: Vec<Down>) -> Result<Vec<Down>, Vec<(String, String)>> {
    if !down.is_empty() && down.iter().all(|d| d.kept.is_some()) {
        return Err(down
            .into_iter()
            .map(|d| (d.p.id, d.kept.unwrap_or_default()))
            .collect());
    }
    Ok(down)
}

/// What a failover of a partition can claim about the writes its owner acknowledged (D335
/// PR 3a, design §8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Coverage {
    /// `replica_acks` 0: D330's rule, and nothing is claimed.
    Unspecified,
    /// No acknowledged write is lost.
    Covered,
    /// The owner fell back to answering writes without replica acks (`ASYNC`): those
    /// acknowledged from this position may be lost.
    NotCovered(Pos),
    /// No grantor answered flagged, but no majority answered clear either.
    Unknown,
    /// `phdb cluster promote --allow-loss` went ahead where the rule refused: writes
    /// acknowledged from this position may be lost, when it's known (feed1248's S1 on #2305).
    ForcedLoss(Option<Pos>),
}

impl From<Coverage> for proto::FailoverCoverage {
    fn from(c: Coverage) -> Self {
        match c {
            Coverage::Unspecified => Self::Unspecified,
            Coverage::Covered => Self::Covered,
            Coverage::NotCovered(_) => Self::NotCovered,
            Coverage::Unknown => Self::Unknown,
            Coverage::ForcedLoss(_) => Self::ForcedLoss,
        }
    }
}

impl Coverage {
    /// For a report.
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Unspecified => "unspecified: replica_acks 0".into(),
            Self::Covered => "covered: no acknowledged write is lost".into(),
            Self::NotCovered(from) => {
                format!(
                    "not covered: writes acknowledged from {} may be lost",
                    shown(*from)
                )
            }
            Self::Unknown => "unknown: no majority knew the partition clear of a fallback".into(),
            Self::ForcedLoss(None) => {
                "forced: --allow-loss, acknowledged writes may be lost".into()
            }
            Self::ForcedLoss(Some(from)) => format!(
                "forced: --allow-loss, writes acknowledged from {} may be lost",
                shown(*from)
            ),
        }
    }

    /// What failover event `e` recorded (#2390): the coverage a promote reports when another
    /// map finished it.
    pub(crate) fn of_event(e: &proto::FailoverEvent) -> Self {
        use proto::FailoverCoverage as C;
        let from = e.lost_from.as_ref().map(Pos::from);
        match e.coverage() {
            C::Unspecified => Self::Unspecified,
            C::Covered => Self::Covered,
            C::NotCovered => Self::NotCovered(from.unwrap_or_default()),
            C::Unknown => Self::Unknown,
            C::ForcedLoss => Self::ForcedLoss(from),
        }
    }

    /// The event's `lost_from`: where acknowledged writes may be lost from, when known. A
    /// flag recorded without its position is from an unknown start, not from (0, 0)
    /// (feed1248's N1 on #2305).
    pub(crate) fn lost_from(&self) -> Option<Pos> {
        match self {
            Self::NotCovered(from) => known(*from),
            Self::ForcedLoss(from) => *from,
            Self::Unspecified | Self::Covered | Self::Unknown => None,
        }
    }
}

/// The replica a down partition fails over to, and what the failover can claim.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Choice {
    pub(crate) to: String,
    /// [`Coverage::Unspecified`] when it finishes a pending promote: that promote's event
    /// already says.
    pub(crate) coverage: Coverage,
    /// D335 PR 4b-2: the shares `to` never got, as a counted copy's survey answer holds
    /// them, which its stamp transfers before the promote.
    pub(crate) transfers: Vec<proto::HeldPrepare>,
}

/// What a failover of `p` can claim, from the survey's records of its fallback at its epoch
/// (`NodeStatus.degraded`, PR 2b): covered once a majority of the map's nodes answer clear
/// and none answers flagged. Before the owner's first write without replica acks, a
/// majority recorded where that began, and a clear majority meets it in a node that would
/// have answered flagged (simp724's M1). While the map changes its node set
/// (`previous_nodes`), the start may have been recorded by a majority of either set, so a
/// clear majority of each is needed, and a flag from a node of either counts (simp724's S1
/// on #2305).
///
/// A record names the epoch alone, though a partition dropped and created again may reuse
/// one (simp724's Q2 on #2305). A grantor keeps one record per partition, and a newer
/// history's replaces an older's (`degraded::apply`), so a stale record of the dropped one
/// lasts only on a node that recorded nothing of the new one, outside the majority that
/// recorded any fallback of it. A clear majority meets that majority (of each node set, as
/// above) in a node that answers the new one's flag, or the clear that ended it. So a stale
/// clear counts only where nothing was answered uncovered, and a stale flag only understates.
pub(crate) fn coverage(
    map: &ClusterMap,
    p: &proto::Partition,
    statuses: &HashMap<String, NodeStatus>,
) -> Coverage {
    if super::map::failover_acks(p) == 0 {
        return Coverage::Unspecified;
    }
    let state = |id: &str| {
        statuses.get(id).and_then(|st| {
            st.degraded
                .iter()
                .find(|r| r.partition == p.id && r.epoch == p.epoch)
        })
    };
    let mut flagged: Option<Pos> = None;
    for n in map.nodes.iter().chain(&map.previous_nodes) {
        if let Some(r) = state(&n.id)
            && r.state() == DegradedState::Flagged
        {
            // A flag without its position: from the start, as far as anyone can say.
            let from = r.degraded_from.as_ref().map(Pos::from).unwrap_or_default();
            flagged = Some(flagged.map_or(from, |f| f.min(from)));
        }
    }
    let clear_majority = |nodes: &[proto::Node]| {
        let clear = nodes
            .iter()
            .filter(|n| state(&n.id).is_some_and(|r| r.state() == DegradedState::Clear))
            .count();
        clear * 2 > nodes.len()
    };
    match flagged {
        Some(from) => Coverage::NotCovered(from),
        None if clear_majority(&map.nodes)
            && (map.previous_nodes.is_empty() || clear_majority(&map.previous_nodes)) =>
        {
            Coverage::Covered
        }
        None => Coverage::Unknown,
    }
}

/// `p`, unless it's the unknown start (a flag recorded without its position).
pub(crate) fn known(p: Pos) -> Option<Pos> {
    (p != Pos::default()).then_some(p)
}

/// The first position past `p`: everything after what a copy at `p` applied.
pub(crate) fn past(p: Pos) -> Pos {
    Pos {
        seqno: p.seqno,
        n: p.n.saturating_add(1),
    }
}

/// `(seqno, n)`, for a reason.
pub(crate) fn shown(p: Pos) -> String {
    format!("({}, {})", p.seqno, p.n)
}

/// Design §8's candidate rule for a covered partition: the replicas at M that can take it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AtM {
    /// The highest applied position among the counted answers.
    pub(crate) m: Pos,
    /// The replicas at M that pass D330's other checks, in map order.
    pub(crate) eligible: Vec<String>,
    /// D335 PR 4b-2: per eligible replica that never got some union shares, those shares as
    /// a counted copy answered them, to transfer at its stamp.
    pub(crate) transfers: Vec<(String, Vec<proto::HeldPrepare>)>,
    /// Why none does, when `eligible` is empty.
    pub(crate) why: String,
}

impl AtM {
    /// The shares eligible replica `to` takes by transfer at its stamp (none for most).
    pub(crate) fn transfers_to(&self, to: &str) -> Vec<proto::HeldPrepare> {
        self.transfers
            .iter()
            .find(|(r, _)| r == to)
            .map(|(_, t)| t.clone())
            .unwrap_or_default()
    }
}

/// Why the candidate rule has too few answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Short {
    pub(crate) why: String,
    /// D335 PR 3b: too few of the replicas a failover counts are still in the map to ever
    /// reach `R − k + 1` (a forced removal kept a node in `replicas_leaving`): the partition
    /// can't be failed over covered, only by D330's rule, not covered.
    pub(crate) uncoverable: bool,
}

/// The target of P's latest PENDING promote (at an epoch above P's), if any (#2387, u2).
pub(crate) fn pending_target<'m>(map: &'m ClusterMap, p: &proto::Partition) -> Option<&'m String> {
    map.failovers
        .iter()
        .filter(|e| {
            e.kind() == FailoverKind::Partition
                && e.partition == p.id
                && e.state() == FailoverState::Pending
                && e.to_epoch > p.epoch
        })
        .max_by_key(|e| e.to_epoch)
        .map(|e| &e.to)
}

/// Design §8's candidate rule (the writer's failover and `promote --old-unreachable`): at
/// least `R − k + 1` of P's replicas answer with a copy in P's history (simp724's M2: a copy
/// left from an older history could answer high), following or behind, or `Err` with why
/// not. Of them, only those at M, the highest applied position, can take P, if they pass
/// D330's other checks. Below M a failover would lose acknowledged writes. A copy in any
/// other state doesn't count: one bootstrapping again answers below what it acknowledged,
/// and counted, it could leave M under a write only it held (simp724's B1 on #2305).
pub(crate) fn candidates(
    map: &ClusterMap,
    p: &proto::Partition,
    statuses: &HashMap<String, NodeStatus>,
) -> Result<AtM, Short> {
    // D335 PR 3b: the replicas leaving under a two-step change count too, and the
    // `replica_acks` the change keeps for failover.
    let k = super::map::failover_acks(p) as usize;
    // #2387 (u2): a promote of P left pending took its target out of P's replicas and closed
    // its copy, unstamped. That copy still counts, as the replica it was: without it, `need`
    // would shrink and the others could be called covered without writes only it
    // acknowledged (#2391). Its node reports it closed, from one snapshot as an open copy's.
    let pending_to = pending_target(map, p);
    let mut all: Vec<&String> = super::map::failover_replicas(p).collect();
    if let Some(t) = pending_to
        && !all.contains(&t)
    {
        all.push(t);
    }
    let need = (all.len() + 1).saturating_sub(k).max(1);
    let mut counted: Vec<(&String, &LocalPartition, &NodeStatus)> = Vec::new();
    let mut why = Vec::new();
    // A leaving node the map dropped (a forced removal) never answers: with too few of the
    // rest to reach `need`, the partition can't be covered (`Short::uncoverable`).
    // (A listed replica is always a map node: the map's validation says so.)
    let removed =
        |r: &str| p.replicas_leaving.iter().any(|l| l == r) && !map.nodes.iter().any(|n| n.id == r);
    let gone = all.iter().filter(|r| removed(r)).count();
    for r in all.iter().copied() {
        if removed(r) {
            why.push(format!("{r}: removed from the map"));
            continue;
        }
        let Some(st) = statuses.get(r) else {
            why.push(format!("{r}: didn't answer"));
            continue;
        };
        if Some(r) == pending_to {
            // Its closed copy, unstamped, with the position and holdings its node read.
            match st.partitions.iter().find(|lp| {
                lp.id == p.id
                    && lp.role() != PartitionRole::Replica
                    && p.history_epoch <= lp.epoch
                    && lp.epoch <= p.epoch
                    && lp.replica_applied_position.is_some()
            }) {
                Some(lp) => counted.push((r, lp, st)),
                None => why.push(format!(
                    "{r}: the pending promote's copy, closed, didn't answer with its position"
                )),
            }
            continue;
        }
        let Some(lp) = st
            .partitions
            .iter()
            .find(|lp| lp.id == p.id && lp.role() == PartitionRole::Replica)
        else {
            why.push(format!("{r}: no replica copy open"));
            continue;
        };
        if !(p.history_epoch <= lp.epoch && lp.epoch <= p.epoch) {
            why.push(format!(
                "{r}: its copy is at epoch {}, outside P's history",
                lp.epoch
            ));
            continue;
        }
        if !matches!(
            lp.replica_state(),
            ReplicaState::Following | ReplicaState::Behind
        ) {
            why.push(format!("{r}: {:?}", lp.replica_state()));
            continue;
        }
        counted.push((r, lp, st));
    }
    if counted.len() < need {
        return Err(Short {
            why: format!(
                "waiting: {} of {} replicas answered in {}'s history, {need} needed \
                 (replica_acks {k}; {})",
                counted.len(),
                all.len(),
                p.id,
                why.join("; ")
            ),
            uncoverable: all.len() - gone < need,
        });
    }
    let applied = |lp: &LocalPartition| {
        lp.replica_applied_position
            .as_ref()
            .map(Pos::from)
            .unwrap_or_default()
    };
    let m = counted
        .iter()
        .map(|(_, lp, _)| applied(lp))
        .max()
        .unwrap_or_default();
    // D335 PR 4b (ICR 0149's I3): the prepares the counted copies hold, each with its
    // reserved seqno s_X and the first copy that holds it. A share k replicas held when its
    // branch voted is on one of any `R − k + 1` of them, so the copy promoted must hold every
    // one, or have applied its outcome: one at M can lack a share another holds, which went
    // out to it after a later commit.
    let mut held: Vec<(&str, u64, &str)> = Vec::new();
    for (r, lp, _) in &counted {
        for x in &lp.held_prepares {
            if !held.iter().any(|(h, _, _)| *h == x.xid) {
                held.push((x.xid.as_str(), x.seqno, r.as_str()));
            }
        }
    }
    let mut at_m = Vec::new();
    let mut eligible = Vec::new();
    let mut transfers = Vec::new();
    let mut why = Vec::new();
    for (r, lp, st) in counted.iter().filter(|(_, lp, _)| applied(lp) == m) {
        at_m.push(r.as_str());
        if (st.writer_term, st.map_version) != (map.writer_term, map.map_version) {
            why.push(format!(
                "{r}: holds map version {} at term {}, not the writer's",
                st.map_version, st.writer_term
            ));
            continue;
        }
        // #2154: a range move into P past its commit point needs a copy that holds the range.
        if let Err(no) = super::promote::target_copy_holds(map, &p.id, lp) {
            why.push(format!("{r}: {no}"));
            continue;
        }
        // #2375 (cli692, simp724): a copy that resolved X applied its outcome, at an applied
        // position at or past s_X (a stream's position never goes backwards). Its resolved
        // list is complete from `resolved_complete_above` up, so if s_X is there and X isn't
        // listed, the copy never got X; below it, a swept row may have named X: unknown.
        let (mut lacks, mut unknown) = (Vec::new(), Vec::new());
        for (x, s, h) in &held {
            if lp.held_prepares.iter().any(|y| y.xid == *x)
                || lp.resolved_prepares.iter().any(|y| y.xid == *x)
            {
                continue;
            }
            if *s >= lp.resolved_complete_above {
                lacks.push((*x, *s, *h));
            } else {
                unknown.push(format!("{x:?} (held by {h})"));
            }
        }
        // Unknown first: a share M may have applied is never transferred (it could commit
        // twice).
        if unknown.is_empty() && !lacks.is_empty() {
            // D335 PR 4b-2: a share M never got moves with the promote, from a counted copy's
            // answer in this survey (the answer's history and epoch counted it), if its
            // checksum holds. A share no answer carries (past the holder's in-doubt byte cap,
            // or a node before 1.4.0) keeps P down, named.
            let mut moved = Vec::new();
            let mut missing = Vec::new();
            for (x, s, h) in &lacks {
                let answer = counted
                    .iter()
                    .flat_map(|(_, lp, _)| &lp.held_prepare_shares)
                    .find(|hp| {
                        hp.xid == *x
                            && hp.seqno == *s
                            && super::prepare_transfer::verified(hp).is_ok()
                    });
                match answer {
                    Some(hp) => moved.push(hp.clone()),
                    None => missing.push(format!("{x:?} (held by {h})")),
                }
            }
            if !missing.is_empty() {
                why.push(format!(
                    "{r}: never got prepared transaction share(s) {} that another replica \
                     holds, and no surveyed replica answered their shares to transfer (past its \
                     --txn-max-in-doubt-wal-bytes, or a node before 1.4.0), so promoting it would \
                     drop them though their transactions may commit",
                    missing.join(", ")
                ));
                continue;
            }
            // The stamp carries them to r, which decodes a request up to its
            // `--max-request-bytes` plus a forward's envelope: over that, the stamp would fail
            // every time, so P stays down, named (cli692's SHOULD 3 on #2387). A node that
            // doesn't say its limit (0) is unknown, and blocks.
            let bytes: usize = moved
                .iter()
                .map(|hp| {
                    let n = prost::Message::encoded_len(hp);
                    1 + prost::length_delimiter_len(n) + n
                })
                .sum();
            let room = usize::try_from(st.max_request_bytes)
                .unwrap_or(usize::MAX)
                .saturating_add(super::forward::FORWARD_ENVELOPE)
                .saturating_sub(STAMP_OVERHEAD);
            if st.max_request_bytes == 0 || bytes > room {
                let names: Vec<String> = lacks
                    .iter()
                    .map(|(x, _, h)| format!("{x:?} (held by {h})"))
                    .collect();
                why.push(format!(
                    "{r}: never got prepared transaction share(s) {} that another replica \
                     holds, and their {bytes} bytes don't fit in a stamp to it (its \
                     --max-request-bytes is {}), so promoting it would drop them though their \
                     transactions may commit",
                    names.join(", "),
                    if st.max_request_bytes == 0 {
                        "unknown".to_owned()
                    } else {
                        st.max_request_bytes.to_string()
                    }
                ));
                continue;
            }
            transfers.push(((*r).clone(), moved));
            eligible.push((*r).clone());
            continue;
        }
        if !unknown.is_empty() {
            why.push(format!(
                "{r}: can't show it applied the outcome of prepared transaction share(s) {} \
                 that another replica holds: its record of applied outcomes no longer reaches \
                 back to them (swept past --txn-outcome-retention or its 1 MiB cap, or it \
                 bootstrapped after them), so promoting it might drop them",
                unknown.join(", ")
            ));
            continue;
        }
        eligible.push((*r).clone());
    }
    Ok(AtM {
        m,
        eligible,
        transfers,
        why: format!(
            "replica {} holds the newest writes, at {}, but {}",
            at_m.join(" and "),
            shown(m),
            why.join("; ")
        ),
    })
}

/// The replica down partition `p` fails over to, or why none: the module doc's rules, the
/// pure part of [`Node::maybe_fail_over`], which the seeded model calls too (simp724 on
/// #2070). `unknown_until`: with `replica_acks`, while no majority answers whether P is
/// clear of a fallback ([`Coverage::Unknown`]), it waits until then, on the lease clock, for
/// one to (a grantor restarting), before it takes D330's rule (simp724's S2 on #2305). `renewed` is [`Check::Survey`]'s, `statuses` the survey's (the writer's own
/// included), `now` the writer's lease clock, and `max_lag` `--cluster-failover-max-lag-ms`.
pub(crate) fn qualify(
    map: &ClusterMap,
    p: &proto::Partition,
    renewed: Option<u64>,
    statuses: &HashMap<String, NodeStatus>,
    now: u64,
    max_lag: Option<Duration>,
    unknown_until: u64,
) -> Result<Choice, String> {
    if let Some(st) = statuses.get(&p.node)
        && let Some(lp) = st.partitions.iter().find(|lp| lp.id == p.id)
        && lp.role() != PartitionRole::Replica
    {
        match lp.state() {
            LocalPartitionState::Serving => {
                return Err(format!("waiting: node {} answers and serves it", p.node));
            }
            // An operator's fence or close only: an owner that answers but has lost its
            // lease reports Fenced too (awaiting its peers), and is down for this.
            LocalPartitionState::Closed => {
                return Err(format!("closed by the operator on node {}", p.node));
            }
            LocalPartitionState::Fenced if lp.fence_reason() == proto::FenceReason::Operator => {
                return Err(format!("fenced by the operator on node {}", p.node));
            }
            _ => {}
        }
    }
    // A whole-partition move of P past its commit point (D332 PR 2): P is on the move's
    // target, and only finishing the move serves it.
    if let Some(m) = map.moves.iter().find(|m| {
        super::map::node_move(m) && m.from == p.id && super::map::committed(super::map::phase(m))
    }) {
        return Err(format!(
            "move {} (relocating it to node {}) is past its commit point: let it finish, or \
             use a forced map",
            m.id, m.to
        ));
    }
    // A range move naming P at its hand-over or past it (D331): it only goes on.
    if let Some(why) = super::promote::range_move_holds(map, &p.id) {
        return Err(why);
    }
    // A promote of P left pending (its writer stopped after the stamp): finished on the
    // copy it stamped, if that node answers with it (finish only, F4).
    if let Some(e) = map
        .failovers
        .iter()
        .filter(|e| {
            e.kind() == FailoverKind::Partition
                && e.partition == p.id
                && e.state() == FailoverState::Pending
                && e.to_epoch > p.epoch
        })
        .max_by_key(|e| e.to_epoch)
    {
        // Its copy, closed (out of the replicas since the pending map), at the promote's
        // epoch if stamped, or still at its bootstrap epoch inside P's history if the
        // promote stopped before its stamp or between the copy's promote and its identity
        // (#2156). Both are finished from here: the stamp writes only what's left.
        // The range can also match an old owner's closed file of the same history on that
        // node: the stamp's exact match on the promote's intent is what admits a file, so
        // that one is refused, the promote stays pending, and abandon handles it (simp724).
        let closed = statuses.get(&e.to).and_then(|st| {
            st.partitions.iter().find(|lp| {
                lp.id == p.id
                    && lp.role() != PartitionRole::Replica
                    && (lp.epoch == e.to_epoch
                        || (p.history_epoch <= lp.epoch && lp.epoch <= p.epoch))
            })
        });
        // #2387 (option (b)): a promote that transfers prepared shares is finished from here
        // only once its copy is stamped. The shares travel in its starter's stamp, which
        // this can't redo, and stamping the copy without them would drop them.
        // Stamped, or a primary already: its own stamp promoted it and stopped before its
        // identity (simp724's and cli692's MUST on #2387). Only that stamp promotes a copy
        // with shares to transfer, having held them first; the finishing stamp checks them
        // in doubt against its record (option (ii)), and holdings aren't rebuilt from it.
        let stamped =
            closed.is_some_and(|lp| lp.epoch == e.to_epoch || lp.role() == PartitionRole::Owner);
        if stamped || (closed.is_some() && e.transfers == 0) {
            return Ok(Choice {
                to: e.to.clone(),
                coverage: Coverage::Unspecified,
                transfers: Vec::new(),
            });
        }
        // Not finished from here. Under `replica_acks`, nothing else either (#2391): the
        // pending map took its target out of P's replicas, so a failover to another copy
        // could be called covered without writes only the target acknowledged. At 0 no
        // failover claims coverage, and D330's rule below may supersede it with a promote
        // to another copy (Amendment 1's S2). A promote with transfers is always under it.
        if super::map::failover_acks(p) > 0 || e.transfers > 0 {
            let why = match closed {
                Some(_) => format!(
                    "its copy isn't stamped, and the promote transfers {} prepared share(s) only \
                 its own run can carry",
                    e.transfers
                ),
                None => "it didn't answer with its copy".to_owned(),
            };
            return Err(format!(
                "a promote of it to node {} (epoch {}) is pending and can't be finished from \
             here: {why}. Run it again (phdb cluster promote {} --to {} --old-unreachable), \
             or promote another copy, which abandons it",
                e.to, e.to_epoch, p.id, e.to
            ));
        }
    }
    // Any other node still granting P's lease to its owner (design §4, simp724's B2 on
    // the plan): the owner is alive and leased there, cut off from this node alone (§8
    // test 7). The grant round would keep a promoted copy from serving until those grants
    // end anyway; this saves moving P off an owner that serves. A node that didn't
    // answer the survey is unknown, not granting (simp724): the writer goes on, since
    // waiting on silence would never fail over a partition whose grantors are down too,
    // and the grant round still keeps two owners from serving at once.
    if let Some((id, g)) = still_granted(p, statuses) {
        return Err(format!(
            "waiting: node {id} still grants its lease to node {} ({} ms left)",
            p.node, g.remaining_ms
        ));
    }
    // D335 PR 3a: a covered partition takes the candidate rule. It needs no renewal seen
    // here: freshness isn't what bounds its loss.
    let mut coverage = coverage(map, p, statuses);
    if coverage == Coverage::Covered {
        match candidates(map, p, statuses) {
            Ok(at) => {
                return at
                    .eligible
                    .first()
                    .map(|to| Choice {
                        to: to.clone(),
                        coverage,
                        transfers: at.transfers_to(to),
                    })
                    .ok_or(at.why);
            }
            // D335 PR 3b: a forced removal left too few replicas ever to answer: not
            // covered, from where nobody can say, and D330's rule below.
            Err(short) if short.uncoverable => coverage = Coverage::NotCovered(Pos::default()),
            Err(short) => return Err(short.why),
        }
    }
    if coverage == Coverage::Unknown && now < unknown_until {
        return Err(format!(
            "waiting: no majority of the map's nodes knows {} clear of a replica-ack fallback \
             yet ({} ms before the failover takes the rule without acks)",
            p.id,
            millis(unknown_until - now)
        ));
    }
    // Freshness as of the owner's last renewal: its grant here began a lease before it
    // ended. `replica_lag_ms` is the replica's own monotonic clock since its last fresh
    // message, and `now - renewed` the writer's lease clock since that renewal: two clocks,
    // compared only to within the heartbeat and drift (simp724's N1).
    // From the owner's real last renewal here (simp724's B1): this node is one of P's
    // grantors, so it has it whenever it ran while the owner renewed. Without one there's
    // no baseline to bound what a failover loses, so the writer doesn't guess.
    let Some(renewed) = renewed else {
        return Err(format!(
            "no renewal of {}'s owner (node {}) seen here since this node started: promote \
             by hand (phdb cluster promote {} --to <replica> --old-unreachable)",
            p.id, p.node, p.id
        ));
    };
    let since_renewal = millis(now.saturating_sub(renewed));
    let mut best: Option<(u64, String)> = None;
    let mut why = Vec::new();
    // D335 PR 3b: a replica leaving under a two-step change still holds its copy.
    for r in super::map::failover_replicas(p) {
        let Some(st) = statuses.get(r) else {
            why.push(format!("{r}: didn't answer"));
            continue;
        };
        let Some(lp) = st
            .partitions
            .iter()
            .find(|lp| lp.id == p.id && lp.role() == PartitionRole::Replica)
        else {
            // A copy an unfinished promote stamped (Amendment 1's S2): it serves no
            // history now, and only the operator should drop it (simp724's N1 on #2069).
            let orphan = st.partitions.iter().find(|lp| {
                lp.id == p.id
                    && lp.role() != PartitionRole::Replica
                    && lp.epoch != p.epoch
                    && map.failovers.iter().any(|e| {
                        e.kind() == FailoverKind::Partition
                            && e.partition == p.id
                            && e.to == *r
                            && e.to_epoch == lp.epoch
                    })
            });
            why.push(match orphan {
                Some(lp) => format!(
                    "{r}: its copy was stamped at epoch {} by an unfinished promote: drop it \
                     there (phdb cluster drop-partition {} on node {r})",
                    lp.epoch, p.id
                ),
                None => format!("{r}: no replica copy open"),
            });
            continue;
        };
        if !matches!(
            lp.replica_state(),
            ReplicaState::Following | ReplicaState::Behind
        ) {
            why.push(format!("{r}: {:?}", lp.replica_state()));
            continue;
        }
        if (st.writer_term, st.map_version) != (map.writer_term, map.map_version) {
            why.push(format!(
                "{r}: holds map version {} at term {}, not the writer's",
                st.map_version, st.writer_term
            ));
            continue;
        }
        if !(p.history_epoch <= lp.epoch && lp.epoch <= p.epoch) {
            why.push(format!(
                "{r}: its copy is at epoch {}, outside P's history",
                lp.epoch
            ));
            continue;
        }
        // #2154: a range move into P past its commit point needs a copy that holds the range.
        if let Err(no) = super::promote::target_copy_holds(map, &p.id, lp) {
            why.push(format!("{r}: {no}"));
            continue;
        }
        let stale_by = lp.replica_lag_ms.saturating_sub(since_renewal);
        if stale_by > millis(nanos(HEARTBEAT)) {
            why.push(format!(
                "{r}: {stale_by} ms staler than the owner's last renewal"
            ));
            continue;
        }
        if let Some(max) = max_lag
            && Duration::from_millis(stale_by) > max
        {
            why.push(format!(
                "{r}: {stale_by} ms behind, over --cluster-failover-max-lag-ms"
            ));
            continue;
        }
        // Highest applied, then map order (the first such).
        if best
            .as_ref()
            .is_none_or(|(applied, _)| lp.replica_applied_seqno > *applied)
        {
            best = Some((lp.replica_applied_seqno, r.clone()));
        }
    }
    best.map(|(_, to)| Choice {
        to,
        coverage,
        transfers: Vec::new(),
    })
    .ok_or_else(|| format!("no fresh replica ({})", why.join("; ")))
}

/// A partition the writer finds down: its map entry, and when its owner's grant here ran
/// out (on the writer's lease clock), with the in-doubt shares the owner last sent.
struct Down {
    p: proto::Partition,
    /// When the owner last renewed P with this node, on its lease clock: its last grant's
    /// end less a lease, whatever this node's office time (simp724's B1 on #2069). `None`
    /// when this node has seen no renewal (it started since).
    renewed: Option<u64>,
    in_doubt_xids: Vec<String>,
    in_doubt_count: u64,
    /// Its last blocked reason while it isn't due a survey: kept unless another down
    /// partition's survey runs anyway.
    kept: Option<String>,
}

impl Node {
    /// Abandons the pending promotes of `back`, partitions whose owner came back
    /// ([`Check::Abandon`]), once the survey finds each serving at its epoch (#2070); and of
    /// `waiting`, blocked partitions with a pending promote, once their owner answers
    /// waiting for the lease that promote withholds ([`owner_ready`], #2152).
    async fn abandon_pending(
        self: &Arc<Self>,
        map: &ClusterMap,
        back: &[proto::Partition],
        waiting: &[proto::Partition],
    ) {
        let mut statuses: HashMap<String, NodeStatus> = self
            .survey(map)
            .await
            .into_iter()
            .filter_map(|(id, st)| st.map(|st| (id, st)))
            .collect();
        // This node's own, for a promote's copy here.
        let node = Arc::clone(self);
        if let Ok(mine) = tokio::task::spawn_blocking(move || node.status()).await {
            statuses.insert(self.id.clone(), mine);
        }
        let ps: Vec<proto::Partition> = back
            .iter()
            .filter(|p| serves(p, statuses.get(&p.node)))
            .chain(waiting.iter().filter(|p| {
                let now = self.grants.clock().now();
                let since = now.saturating_sub(nanos(self.grants.lease()));
                let asked = self
                    .grants
                    .asked_withheld_since(&p.id, &p.node, p.epoch, since);
                owner_ready(map, p, &statuses, asked)
            }))
            .cloned()
            .collect();
        if ps.is_empty() {
            return;
        }
        let ids: Vec<String> = ps.iter().map(|p| p.id.clone()).collect();
        // Still the writer, with its lease, at the same map, or a later round decides.
        let Ok(current) = self.get_map() else { return };
        if (current.writer_term, current.map_version) != (map.writer_term, map.map_version)
            || self.writer_may_change(&current).is_err()
        {
            return;
        }
        let ops = NodeOps {
            node: Arc::downgrade(self),
        };
        match ops
            .set_map(abandoned_for_owner(map, &ps, &statuses))
            .await
            .map(|s| s.version)
        {
            Ok(v) => eprintln!(
                "phdb serve: abandoned the pending promote of {} at map version {v}: the owner \
                 came back and serves it (#2070). A copy that promote stamped must be dropped",
                ids.join(", ")
            ),
            Err(f) => eprintln!(
                "phdb serve: abandoning the pending promote of {}: {}",
                ids.join(", "),
                f.message()
            ),
        }
    }

    /// The failover check (the module doc). Runs on the writer's duty task.
    pub(crate) async fn maybe_fail_over(self: &Arc<Self>) {
        let Ok(map) = self.get_map() else { return };
        if schema::writer(&map) != self.id || self.writer_may_change(&map).is_err() {
            self.failovers.clear_blocked();
            return;
        }
        let now = self.grants.clock().now();
        let lease = nanos(self.grants.lease());
        let margin = nanos(self.peers.failover_after);
        let office = self.failovers.office(map.writer_term, now);
        let mut blocked = BTreeMap::new();
        let mut down = Vec::new();
        let mut back = Vec::new();
        let mut waiting = Vec::new();
        for p in map.partitions.iter().filter(|p| p.node != self.id) {
            let until = self.grants.last_grant_until(&p.id, &p.node, p.epoch);
            let renewed = match check(&map, p, until, office, now, lease, margin) {
                Check::Up => {
                    // An abandoned promote's copy is an orphan until the operator drops it
                    // (#2070, simp724's point 4).
                    if let Some(why) = orphaned(&map, p) {
                        blocked.insert(p.id.clone(), why);
                    }
                    continue;
                }
                Check::Abandon => {
                    back.push(p.clone());
                    continue;
                }
                Check::Blocked(why) => {
                    // A pending promote's owner may be back and waiting for the lease that
                    // promote withholds, with failover off too (#2152): abandoned below once
                    // it answers so.
                    if promote::pending_promote(&map, p).is_some() {
                        waiting.push(p.clone());
                    }
                    blocked.insert(p.id.clone(), why);
                    continue;
                }
                Check::Survey(renewed) => renewed,
            };
            // Not due a survey (perf287's S1): its last reason stands, unless another down
            // partition's survey runs anyway (perf2's S2 on #2069).
            let kept = if self.failovers.survey_due(&p.id, now, map.map_version) {
                None
            } else {
                self.failovers.blocked_reason(&p.id)
            };
            let (in_doubt_xids, in_doubt_count) = self
                .grants
                .last_grant(&p.id)
                .filter(|g| g.holder == p.node && g.epoch == p.epoch)
                .map(|g| (g.in_doubt_xids, g.in_doubt_count))
                .unwrap_or_default();
            down.push(Down {
                p: p.clone(),
                renewed,
                in_doubt_xids,
                in_doubt_count,
                kept,
            });
        }
        if !waiting.is_empty() {
            let mut due = self
                .failovers
                .waiting_due
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if now < *due {
                waiting.clear();
            } else {
                *due = now.saturating_add(margin);
            }
        }
        if !back.is_empty() || !waiting.is_empty() {
            self.abandon_pending(&map, &back, &waiting).await;
        }
        let down = match survey_or_keep(down) {
            Ok(down) => down,
            Err(kept) => {
                blocked.extend(kept);
                Vec::new()
            }
        };
        if down.is_empty() {
            self.failovers.set_blocked(blocked);
            return;
        }
        #[cfg(test)]
        {
            let mut s = SURVEYS.lock().unwrap_or_else(PoisonError::into_inner);
            match s.iter_mut().find(|(d, _)| *d == self.dir) {
                Some((_, n)) => *n += 1,
                None => s.push((self.dir.clone(), 1)),
            }
        }
        // D335 PR 4b-2: with the replica copies' held prepares' shares, for a transfer.
        let mut statuses: HashMap<String, NodeStatus> = self
            .survey_shares(&map)
            .await
            .into_iter()
            .filter_map(|(id, st)| st.map(|st| (id, st)))
            .collect();
        let node = Arc::clone(self);
        if let Ok(mine) = tokio::task::spawn_blocking(move || node.status_with_shares()).await {
            statuses.insert(self.id.clone(), mine);
        }
        // The survey took time: still the writer, with its lease, at the same map (simp724's
        // (a) on the stall fix), or a later round decides.
        let Ok(current) = self.get_map() else { return };
        if (current.writer_term, current.map_version) != (map.writer_term, map.map_version)
            || self.writer_may_change(&current).is_err()
        {
            return;
        }
        // #2152: a pending promote whose owner came back, and waits for the lease that
        // promote withholds, is abandoned so the owner serves again. The map changed, so a
        // later round decides the rest.
        let since = now.saturating_sub(lease);
        let asked = |p: &proto::Partition| {
            self.grants
                .asked_withheld_since(&p.id, &p.node, p.epoch, since)
        };
        let (ready, down): (Vec<Down>, Vec<Down>) = down
            .into_iter()
            .partition(|d| owner_ready(&map, &d.p, &statuses, asked(&d.p)));
        if !ready.is_empty() {
            let ps: Vec<proto::Partition> = ready.iter().map(|d| d.p.clone()).collect();
            let ids: Vec<&str> = ps.iter().map(|p| p.id.as_str()).collect();
            let ops = NodeOps {
                node: Arc::downgrade(self),
            };
            match ops.set_map(abandoned_for_owner(&map, &ps, &statuses)).await {
                Ok(s) => eprintln!(
                    "phdb serve: abandoned the pending promote of {} at map version {}: the \
                     owner came back and waits for its lease (#2152)",
                    ids.join(", "),
                    s.version
                ),
                Err(f) => eprintln!(
                    "phdb serve: abandoning the pending promote of {}: {}",
                    ids.join(", "),
                    f.message()
                ),
            }
            self.failovers.set_blocked(blocked);
            return;
        }
        let now = self.grants.clock().now();
        let mut chosen = None;
        let mut due = Vec::new();
        for d in down {
            // Due again once the grant it may wait on ends (simp724's nit on #2069), else
            // after the margin.
            let again = still_granted(&d.p, &statuses).map_or(margin, |(_, g)| {
                nanos(Duration::from_millis(g.remaining_ms))
            });
            due.push((d.p.id.clone(), now.saturating_add(again)));
            // With `replica_acks` and no majority's answer on its fallback: until a lease
            // and a heartbeat past the owner's last renewal seen here (else this node's
            // start), about one heartbeat past when its lease lapsed (simp724's S2 on #2305).
            let unknown_until = d
                .renewed
                .unwrap_or_else(|| self.grants.started())
                .saturating_add(lease)
                .saturating_add(nanos(HEARTBEAT));
            match qualify(
                &map,
                &d.p,
                d.renewed,
                &statuses,
                now,
                self.peers.failover_max_lag,
                unknown_until,
            ) {
                Ok(c) if chosen.is_none() => chosen = Some((d, c)),
                // One promote at a time: the others wait for a later round.
                Ok(c) => {
                    blocked.insert(
                        d.p.id.clone(),
                        format!(
                            "waiting: another failover runs first (replica on node {})",
                            c.to
                        ),
                    );
                }
                Err(why) => {
                    blocked.insert(d.p.id.clone(), why);
                }
            }
        }
        // The ones the survey left blocked are due again as above, or on a map change.
        due.retain(|(id, _)| blocked.contains_key(id));
        self.failovers.note_surveyed(due, map.map_version);
        let Some((
            d,
            Choice {
                to,
                coverage,
                transfers,
            },
        )) = chosen
        else {
            self.failovers.set_blocked(blocked);
            return;
        };
        self.failovers.set_blocked(blocked.clone());
        let ops = NodeOps {
            node: Arc::downgrade(self),
        };
        let how = How::Failover {
            in_doubt_xids: d.in_doubt_xids,
            in_doubt_count: d.in_doubt_count,
            coverage,
            transfers,
        };
        match promote::run(&ops, &map, &d.p.id, &to, &how).await {
            Ok(done) => {
                for w in &done.warnings {
                    eprintln!("phdb serve: failing partition {} over: {w}", d.p.id);
                }
                eprintln!(
                    "phdb serve: failed partition {} over from node {} to node {to} at epoch {} \
                     (applied seqno {}, the owner's durable seqno {} as the copy last heard it; \
                     map version {}, writer term {})",
                    d.p.id,
                    d.p.node,
                    done.epoch,
                    done.applied,
                    done.primary,
                    done.map_version,
                    map.writer_term
                );
            }
            Err(f) => {
                eprintln!(
                    "phdb serve: failing partition {} over to node {to}: {}",
                    d.p.id,
                    f.message()
                );
                blocked.insert(
                    d.p.id.clone(),
                    format!("the promote to node {to} stopped: {}", f.message()),
                );
                self.failovers.set_blocked(blocked);
            }
        }
    }

    /// `pigeonhole_cluster_failovers_total` and `pigeonhole_cluster_writer_term`, from the
    /// map this node holds: every node shows the same counts (simp724's N2).
    pub(crate) fn render_failover_metrics(&self, text: &mut String) {
        use std::fmt::Write as _;
        let Ok(map) = self.get_map() else { return };
        let _ = writeln!(
            text,
            "# HELP pigeonhole_cluster_failovers_total Failovers of each partition to a \
             replica, by the map's writer (D330).\n# TYPE pigeonhole_cluster_failovers_total \
             counter"
        );
        for p in &map.partitions {
            let _ = writeln!(
                text,
                "pigeonhole_cluster_failovers_total{{partition=\"{}\"}} {}",
                p.id, p.failover_count
            );
        }
        let _ = writeln!(
            text,
            "# HELP pigeonhole_cluster_writer_term The map's writer term (D330).\n# TYPE \
             pigeonhole_cluster_writer_term gauge\npigeonhole_cluster_writer_term {}",
            map.writer_term
        );
        // D336: each partition's old owners' tails the map holds, by state. A discarded one
        // (an operator's, or past the cap of 4 pending) is acknowledged writes given up.
        let _ = writeln!(
            text,
            "# HELP pigeonhole_cluster_old_owner_tails Old owners' tails of each partition the \
             map holds, by state: pending (kept for a replay) or discarded (given up) (D336).\n\
             # TYPE pigeonhole_cluster_old_owner_tails gauge"
        );
        for p in &map.partitions {
            for (state, label) in [
                (crate::serve::proto::TailState::Pending, "pending"),
                (crate::serve::proto::TailState::Discarded, "discarded"),
            ] {
                let n = map
                    .failovers
                    .iter()
                    .filter(|e| e.partition == p.id && e.tail_state() == state)
                    .count();
                let _ = writeln!(
                    text,
                    "pigeonhole_cluster_old_owner_tails{{partition=\"{}\",state=\"{label}\"}} {n}",
                    p.id
                );
            }
        }
    }

    /// Node `id`'s address in this node's map.
    pub(super) fn address_of(&self, id: &str) -> Result<String, Failure> {
        let map = self.get_map().map_err(|e| Failure::usage(&e.message))?;
        map.nodes
            .iter()
            .find(|n| n.id == id)
            .map(|n| n.address.clone())
            .ok_or_else(|| Failure::usage(&format!("the map has no node {id:?}")))
    }
}

/// [`Promoter`] over the writer's peers. It holds the node weakly (simp724's N2 on #2069): a
/// node closed during a promote ends it at its next step, rather than the close waiting out
/// the promote's waits.
struct NodeOps {
    node: std::sync::Weak<Node>,
}

impl NodeOps {
    /// The node, while it's open and still the writer with its lease (perf287's N1 on
    /// #2069): a promote stops at its next step otherwise.
    fn node(&self) -> Result<Arc<Node>, Failure> {
        let node = self
            .node
            .upgrade()
            .ok_or_else(|| Failure::usage("this node closed during the failover"))?;
        let map = node.get_map().map_err(|e| Failure::usage(&e.message))?;
        if schema::writer(&map) != node.id {
            return Err(Failure::usage(
                "this node is no longer the map's writer: the failover stopped",
            ));
        }
        node.writer_may_change(&map)
            .map_err(|e| Failure::usage(&format!("the failover stopped: {}", e.message)))?;
        Ok(node)
    }

    /// Polls node `id`'s row for `partition` until `done`, for [`STEP_WAIT`].
    async fn wait_for(
        &self,
        id: &str,
        partition: &str,
        what: &str,
        done: impl Fn(Option<&proto::LocalPartition>) -> bool,
    ) -> Result<(), Failure> {
        let deadline = tokio::time::Instant::now() + STEP_WAIT;
        loop {
            // Stops at once if this node closed or lost its writer lease meanwhile.
            self.node()?;
            if let Ok(row) = self.row(id, partition).await
                && done(row.as_ref())
            {
                return Ok(());
            }
            if tokio::time::Instant::now() > deadline {
                return Err(Failure::usage(&format!(
                    "node {id:?} didn't {what} {partition} within {}s",
                    STEP_WAIT.as_secs()
                )));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

impl Promoter for NodeOps {
    async fn row(
        &self,
        id: &str,
        partition: &str,
    ) -> Result<Option<proto::LocalPartition>, Failure> {
        let node = self.node()?;
        let st = if id == node.id {
            let node = Arc::clone(&node);
            tokio::task::spawn_blocking(move || node.status())
                .await
                .map_err(|e| Failure::usage(&e.to_string()))?
        } else {
            let address = node.address_of(id)?;
            let timeout = node.peers.push_timeout;
            tokio::time::timeout(timeout, async {
                let mut c = node.client(&address).await?;
                c.status(node.request(StatusRequest::default())?)
                    .await
                    .map(tonic::Response::into_inner)
                    .map_err(|s| s.message().to_owned())
            })
            .await
            .map_err(|_| Failure::usage(&format!("node {id:?}: timed out")))?
            .map_err(|e| Failure::usage(&format!("node {id:?}: {e}")))?
        };
        Ok(st.partitions.into_iter().find(|lp| lp.id == partition))
    }

    async fn map(&self) -> Result<ClusterMap, Failure> {
        self.node()?
            .get_map()
            .map_err(|e| Failure::usage(&e.message))
    }

    async fn set_map(&self, m: ClusterMap) -> Result<promote::Set, Failure> {
        let expected = m.map_version.saturating_sub(1);
        self.node()?
            .set_map(SetMapRequest {
                copies: Vec::new(),
                expected_map_version: expected,
                map: Some(m),
                force: false,
            })
            .await
            // This node, the writer, holds it, and the pushes say who else does.
            .map(|r| promote::Set {
                version: r.map_version,
                held: 1 + r.pushed.iter().filter(|p| p.ok).count(),
            })
            // A compare-and-set refusal stays one (#2399), so promote's first step says its
            // map lost a race rather than that it was refused; this pass then ends, and the
            // next starts from the new map.
            .map_err(|e| {
                if e.code_num == pigeonhole::ErrorCode::Conflict as u32 {
                    Failure::conflict(&e.message)
                } else {
                    Failure::usage(&e.message)
                }
            })
    }

    fn now(&self) -> u64 {
        self.node
            .upgrade()
            .map_or_else(pigeonhole_io::sys::boot_clock_ns, |n| {
                n.grants.clock().now()
            })
    }

    async fn survey(
        &self,
        _wait: Duration,
    ) -> Result<HashMap<String, Option<NodeStatus>>, Failure> {
        // The writer's survey waits `--cluster-push-timeout-ms`, at most a sixth of the
        // lease, for each node already.
        let node = self.node()?;
        let map = node.get_map().map_err(|e| Failure::usage(&e.message))?;
        let mut statuses: HashMap<String, Option<NodeStatus>> =
            node.survey_shares(&map).await.into_iter().collect();
        let own = Arc::clone(&node);
        let mine = tokio::task::spawn_blocking(move || own.status_with_shares())
            .await
            .map_err(|e| Failure::usage(&e.to_string()))?;
        statuses.insert(node.id.clone(), Some(mine));
        Ok(statuses)
    }

    async fn stamp(&self, id: &str, req: StampRequest) -> Result<Vec<u8>, Failure> {
        let node = self.node()?;
        if id == node.id {
            return node
                .stamp(req)
                .await
                .map(|(_, fork)| fork)
                .map_err(|e| Failure::usage(&format!("stamp: {}", e.message)));
        }
        let address = node.address_of(id)?;
        let mut c = node
            .client(&address)
            .await
            .map_err(|e| Failure::usage(&e))?;
        let lp = c
            .stamp(node.request(req).map_err(|e| Failure::usage(&e))?)
            .await
            .map_err(|s| Failure::usage(&format!("node {id:?}: stamp: {}", s.message())))?
            .into_inner();
        Ok(lp.fork_token.to_vec())
    }

    async fn wait_closed(&self, id: &str, partition: &str) -> Result<(), Failure> {
        self.wait_for(id, partition, "close its replica copy of", |row| {
            row.is_none_or(|lp| lp.role() != PartitionRole::Replica)
        })
        .await
    }

    async fn wait_serving(&self, id: &str, partition: &str, epoch: u64) -> Result<(), Failure> {
        self.wait_for(id, partition, "serve", |row| {
            row.is_some_and(|lp| lp.state() == LocalPartitionState::Serving && lp.epoch == epoch)
        })
        .await
    }

    fn after_stamp(&self) -> Result<(), Failure> {
        #[cfg(test)]
        {
            let mut armed = STOP_AFTER_STAMP
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let dir = self.node.upgrade().map(|n| n.dir.clone());
            if let Some(i) = armed.iter().position(|d| Some(d) == dir.as_ref()) {
                armed.swap_remove(i);
                return Err(Failure::usage(
                    "the test's fault after the failover's stamp",
                ));
            }
            drop(armed);
            let held = HOLD_AFTER_STAMP
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if held.iter().any(|d| Some(d) == dir.as_ref()) {
                return Err(Failure::usage("the test's hold after the failover's stamp"));
            }
        }
        Ok(())
    }
}

/// The log lines for the writer's blocked partitions going from `old` to `new` (#2324): one
/// for each partition newly blocked, blocked for a different kind of reason, or no longer
/// blocked. Reasons are compared by [`reason_kind`], so one whose numbers move each round
/// (how stale a copy is, a seqno) logs once.
fn blocked_changes(old: &BTreeMap<String, String>, new: &BTreeMap<String, String>) -> Vec<String> {
    let mut lines = Vec::new();
    for (id, why) in new {
        match old.get(id) {
            Some(was) if reason_kind(was) == reason_kind(why) => {}
            _ => lines.push(format!("partition {id} can't fail over: {why}")),
        }
    }
    for id in old.keys().filter(|id| !new.contains_key(*id)) {
        lines.push(format!(
            "partition {id} is no longer blocked from failing over"
        ));
    }
    lines
}

/// `why` with each number that stands alone masked: a blocked reason's kind. A number
/// right after a letter, digit, `_`, `-` or `.` is part of a name (`n1`, `p3-12`,
/// `node-1`) and stays (cli692's N2 on #2328).
fn reason_kind(why: &str) -> String {
    let mut out = String::with_capacity(why.len());
    let mut prev: Option<char> = None;
    let mut masking = false;
    for c in why.chars() {
        if c.is_ascii_digit() {
            if masking {
                prev = Some(c);
                continue;
            }
            if !prev.is_some_and(|p| p.is_alphanumeric() || matches!(p, '_' | '-' | '.')) {
                out.push('#');
                masking = true;
                prev = Some(c);
                continue;
            }
        } else {
            masking = false;
        }
        out.push(c);
        prev = Some(c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #2324: a blocked partition logs when it blocks, when its reason changes kind and when
    /// it clears, not each round its numbers move.
    #[test]
    fn a_blocked_reason_logs_once_per_change_of_kind() {
        let map = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect()
        };
        let stale =
            |ms: u64| format!("no fresh replica (b: {ms} ms staler than the owner's last renewal)");
        let none = map(&[]);
        let first = map(&[("p3", &stale(2012))]);
        assert_eq!(
            blocked_changes(&none, &first),
            [format!("partition p3 can't fail over: {}", stale(2012))]
        );
        // The same kind, its number moved: nothing.
        assert!(blocked_changes(&first, &map(&[("p3", &stale(2513))])).is_empty());
        // Another kind: a line.
        let other = map(&[("p3", "no fresh replica (b: didn't answer)")]);
        assert_eq!(blocked_changes(&first, &other).len(), 1);
        // A name's digits are part of the kind: n1 → n2 is a change.
        let n1 = map(&[("p3", "no fresh replica (n1: didn't answer)")]);
        let n2 = map(&[("p3", "no fresh replica (n2: didn't answer)")]);
        assert_eq!(blocked_changes(&n1, &n2).len(), 1);
        // Cleared: a line.
        assert_eq!(
            blocked_changes(&other, &none),
            ["partition p3 is no longer blocked from failing over"]
        );
        assert_eq!(
            reason_kind("epoch 12, seqno 7 at n3"),
            "epoch #, seqno # at n3"
        );
        // Split partitions and dashed node ids keep their numbers (cli692's N2 on #2328).
        assert_eq!(
            reason_kind("p3-12 on node-1: 40 ms"),
            "p3-12 on node-1: # ms"
        );
    }

    fn down(id: &str, kept: Option<&str>) -> Down {
        Down {
            p: proto::Partition {
                id: id.into(),
                node: "c".into(),
                ..Default::default()
            },
            renewed: None,
            in_doubt_xids: Vec::new(),
            in_doubt_count: 0,
            kept: kept.map(str::to_owned),
        }
    }

    /// perf2's S2 on #2069: P1, blocked and not due, goes through the survey that P2, newly
    /// down, brings, so its reason is refreshed; with neither due, both keep theirs.
    #[test]
    fn a_survey_any_partition_is_due_takes_every_down_partition() {
        let both = survey_or_keep(vec![down("p1", Some("waiting")), down("p2", None)])
            .map(|d| d.into_iter().map(|d| d.p.id).collect::<Vec<_>>());
        assert_eq!(both, Ok(vec!["p1".to_owned(), "p2".to_owned()]));
        let kept =
            survey_or_keep(vec![down("p1", Some("a")), down("p2", Some("b"))]).map(|d| d.len());
        assert_eq!(
            kept,
            Err(vec![
                ("p1".to_owned(), "a".to_owned()),
                ("p2".to_owned(), "b".to_owned())
            ])
        );
        assert_eq!(survey_or_keep(Vec::new()).map(|d| d.len()), Ok(0));
    }

    /// A partition is due again at its own time (simp724's nit: a grant's end, else the
    /// margin), or on a map change; one the last survey didn't take is due at once.
    #[test]
    fn a_blocked_partition_is_due_at_its_own_time_or_on_a_map_change() {
        let f = Failovers::default();
        f.note_surveyed(vec![("p1".into(), 500), ("p2".into(), 2_000)], 7);
        assert!(!f.survey_due("p1", 499, 7));
        assert!(f.survey_due("p1", 500, 7));
        assert!(!f.survey_due("p2", 500, 7));
        assert!(f.survey_due("p2", 500, 8), "a map change");
        assert!(f.survey_due("p3", 0, 7), "not in the last survey");
        // The next survey's stamps replace them: one it didn't take keeps none.
        f.note_surveyed(vec![("p2".into(), 3_000)], 7);
        assert!(f.survey_due("p1", 0, 7));
    }

    /// D331, with #2154's ruling: a range move at its hand-over (HANDING_OVER) blocks failover
    /// of both its partitions, with the move named. Before it the move aborts on the epoch
    /// change instead, and past the commit point it doesn't block the partition as a whole:
    /// the source may go, and the target only to a copy holding the range, which the
    /// candidate loop checks (`promote::target_copy_holds`).
    #[test]
    fn a_range_move_at_its_hand_over_blocks_failover_of_its_source_and_target() {
        use proto::{MoveKind, MovePhase, RangeMove};
        let d = down("p1", None);
        let at = |phase: MovePhase, from: &str, to: &str| {
            let mut r = RangeMove {
                id: "mv1".into(),
                kind: MoveKind::Range as i32,
                table: "t".into(),
                from: from.into(),
                to: to.into(),
                ..Default::default()
            };
            r.set_phase(phase);
            ClusterMap {
                partitions: vec![d.p.clone()],
                moves: vec![r],
                ..Default::default()
            }
        };
        let none = HashMap::new();
        for (from, to) in [("p1", "p2"), ("p2", "p1")] {
            let why = qualify(
                &at(MovePhase::HandingOver, from, to),
                &d.p,
                None,
                &none,
                0,
                None,
                0,
            )
            .unwrap_err();
            assert!(why.contains("range move mv1"), "{why}");
            for phase in [
                MovePhase::Copying,
                MovePhase::HandedOver,
                MovePhase::Cleaning,
            ] {
                let why = qualify(&at(phase, from, to), &d.p, None, &none, 0, None, 0)
                    .err()
                    .unwrap_or_default();
                assert!(!why.contains("at its hand-over"), "{phase:?}: {why}");
            }
        }
    }

    /// #2152: a pending promote withholds P's lease from its owner, so an owner that came
    /// back waits fenced; the writer abandons the promote once the owner asked it for the
    /// lease and answers waiting, and puts an unstamped copy back among P's replicas.
    #[test]
    fn a_pending_promote_is_abandoned_once_its_owner_waits_for_the_lease() {
        let mut map = ClusterMap {
            map_version: 7,
            partitions: vec![proto::Partition {
                id: "p1".into(),
                node: "c".into(),
                epoch: 3,
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut e = proto::FailoverEvent {
            partition: "p1".into(),
            from: "c".into(),
            to: "b".into(),
            to_epoch: 4,
            ..Default::default()
        };
        e.set_kind(FailoverKind::Partition);
        e.set_state(FailoverState::Pending);
        map.failovers.push(e);
        let row = |epoch, state: LocalPartitionState, reason: proto::FenceReason| {
            let mut lp = proto::LocalPartition {
                id: "p1".into(),
                epoch,
                ..Default::default()
            };
            lp.set_role(PartitionRole::Owner);
            lp.set_state(state);
            lp.set_fence_reason(reason);
            NodeStatus {
                partitions: vec![lp],
                ..Default::default()
            }
        };
        let waits = row(
            3,
            LocalPartitionState::Fenced,
            proto::FenceReason::AwaitingPeerMap,
        );
        let unstamped = row(
            3,
            LocalPartitionState::Closed,
            proto::FenceReason::Unspecified,
        );
        let statuses: HashMap<String, NodeStatus> =
            [("c".into(), waits.clone()), ("b".into(), unstamped)].into();
        let p = map.partitions[0].clone();
        assert!(owner_ready(&map, &p, &statuses, true));
        let m = abandoned_for_owner(&map, std::slice::from_ref(&p), &statuses);
        assert_eq!(m.map_version, 8);
        assert_eq!(m.failovers[0].state(), FailoverState::Abandoned);
        assert_eq!(m.partitions[0].replicas, ["b"]);
        // An owner that answers but hasn't asked for the lease (it can't send: a one-way
        // cut) may not be able to renew: the promote goes on.
        assert!(!owner_ready(&map, &p, &statuses, false));
        // A stamped copy that answers is abandoned too, as on a renewal (#2070): it never
        // served. It stays out of the replicas, an orphan for the operator.
        let stamped = row(
            4,
            LocalPartitionState::Closed,
            proto::FenceReason::Unspecified,
        );
        let s: HashMap<String, NodeStatus> =
            [("c".into(), waits.clone()), ("b".into(), stamped)].into();
        assert!(owner_ready(&map, &p, &s, true));
        assert!(
            abandoned_for_owner(&map, std::slice::from_ref(&p), &s).partitions[0]
                .replicas
                .is_empty()
        );
        // An owner the operator fenced isn't waiting for the lease.
        let fenced = row(3, LocalPartitionState::Fenced, proto::FenceReason::Operator);
        let s: HashMap<String, NodeStatus> = [("c".into(), fenced)].into();
        assert!(!owner_ready(&map, &p, &s, true));
        // A copy that doesn't answer may be stamped: abandoned, but not put back.
        let s: HashMap<String, NodeStatus> = [("c".into(), waits)].into();
        assert!(owner_ready(&map, &p, &s, true));
        let m = abandoned_for_owner(&map, &[p], &s);
        assert_eq!(m.failovers[0].state(), FailoverState::Abandoned);
        assert!(m.partitions[0].replicas.is_empty());
    }

    /// The still-granting grant comes from another node only: the owner's own grant to
    /// itself isn't a majority's.
    #[test]
    fn only_another_nodes_grant_to_the_owner_holds_a_partition() {
        let grant = |ms| proto::LeaseWithheld {
            partition: "p1".into(),
            holder: "c".into(),
            remaining_ms: ms,
        };
        let st = |grants| NodeStatus {
            grants,
            ..Default::default()
        };
        let d = down("p1", None);
        let own: HashMap<String, NodeStatus> = [("c".to_owned(), st(vec![grant(900)]))].into();
        assert!(still_granted(&d.p, &own).is_none());
        let other: HashMap<String, NodeStatus> = [
            ("b".to_owned(), st(vec![grant(400)])),
            ("c".to_owned(), st(vec![grant(900)])),
        ]
        .into();
        let (id, g) = still_granted(&d.p, &other).unwrap();
        assert_eq!((id.as_str(), g.remaining_ms), ("b", 400));
    }

    /// D335 PR 3a: a map of nodes a..e, P owned by c at epoch 5 in a history from 3, with
    /// replicas r1..r3 and `replica_acks` 2.
    fn covered_map() -> (ClusterMap, proto::Partition) {
        let p = proto::Partition {
            id: "p1".into(),
            node: "c".into(),
            epoch: 5,
            history_epoch: 3,
            replicas: vec!["r1".into(), "r2".into(), "r3".into()],
            replica_acks: 2,
            ..Default::default()
        };
        let map = ClusterMap {
            map_version: 9,
            writer_term: 2,
            nodes: ["a", "b", "c", "d", "e"]
                .into_iter()
                .map(|id| proto::Node {
                    id: id.into(),
                    ..Default::default()
                })
                .collect(),
            partitions: vec![p.clone()],
            ..Default::default()
        };
        (map, p)
    }

    /// A grantor's record of p1's fallback at `epoch`.
    fn record(epoch: u64, state: DegradedState, from: Option<Pos>) -> proto::DegradedRecord {
        let mut r = proto::DegradedRecord {
            partition: "p1".into(),
            epoch,
            degraded_from: from.map(Into::into),
            ..Default::default()
        };
        r.set_state(state);
        r
    }

    /// A replica copy of p1 at `epoch`, applied through `at`, lagging by a minute (stale by
    /// D330's test, which a covered partition doesn't apply).
    fn copy(epoch: u64, at: Pos) -> LocalPartition {
        let mut lp = LocalPartition {
            id: "p1".into(),
            epoch,
            replica_applied_position: Some(at.into()),
            replica_applied_seqno: at.seqno,
            replica_lag_ms: 60_000,
            ..Default::default()
        };
        lp.set_role(PartitionRole::Replica);
        lp.set_replica_state(ReplicaState::Following);
        lp
    }

    /// Statuses: the grantors' records of p1, and each replica's copy, at the writer's map.
    fn survey(
        records: &[(&str, proto::DegradedRecord)],
        copies: &[(&str, LocalPartition)],
    ) -> HashMap<String, NodeStatus> {
        let mut out: HashMap<String, NodeStatus> = HashMap::new();
        for (id, r) in records {
            out.entry((*id).into())
                .or_default()
                .degraded
                .push(r.clone());
        }
        for (id, lp) in copies {
            let st = out.entry((*id).into()).or_default();
            st.partitions.push(lp.clone());
            (st.map_version, st.writer_term) = (9, 2);
            // The default `--max-request-bytes`, which bounds a transfer to it (#2387).
            st.max_request_bytes = 16 << 20;
        }
        out
    }

    /// Covered needs a clear majority of the map's nodes at P's epoch and no flag; a flag
    /// names the lowest position flagged; a record of another epoch, or none, is unknown.
    #[test]
    fn a_failover_is_covered_only_by_a_clear_majority_and_no_flag() {
        use DegradedState::{Clear, Flagged};
        let (map, p) = covered_map();
        let clear = |ids: &[&'static str]| -> Vec<(&'static str, proto::DegradedRecord)> {
            ids.iter().map(|id| (*id, record(5, Clear, None))).collect()
        };
        let at =
            |ids: &[(&'static str, proto::DegradedRecord)]| coverage(&map, &p, &survey(ids, &[]));
        assert_eq!(at(&clear(&["a", "b", "d"])), Coverage::Covered);
        assert_eq!(at(&clear(&["a", "b"])), Coverage::Unknown);
        let mut old = clear(&["a", "b"]);
        old.push(("d", record(4, Clear, None)));
        assert_eq!(at(&old), Coverage::Unknown, "a record of an older epoch");
        let mut flagged = clear(&["a", "b", "d"]);
        flagged.push(("e", record(5, Flagged, Some(Pos { seqno: 40, n: 1 }))));
        flagged.push(("c", record(5, Flagged, Some(Pos::commit(30)))));
        assert_eq!(at(&flagged), Coverage::NotCovered(Pos::commit(30)));
        let mut bare = clear(&["a", "b", "d"]);
        bare.push(("e", record(5, Flagged, None)));
        assert_eq!(at(&bare), Coverage::NotCovered(Pos::default()));
        // A map changing its node set: a clear majority of each set, and a flag from a
        // node of either counts (simp724's S1 on #2305).
        let mut moving = map.clone();
        moving.previous_nodes = ["a", "b", "f", "g", "h"]
            .into_iter()
            .map(|id| proto::Node {
                id: id.into(),
                ..Default::default()
            })
            .collect();
        let during = |ids: &[(&'static str, proto::DegradedRecord)]| {
            coverage(&moving, &p, &survey(ids, &[]))
        };
        assert_eq!(during(&clear(&["a", "b", "d"])), Coverage::Unknown);
        assert_eq!(during(&clear(&["a", "b", "d", "f"])), Coverage::Covered);
        let mut old_flag = clear(&["a", "b", "d", "f"]);
        old_flag.push(("g", record(5, Flagged, Some(Pos::commit(12)))));
        assert_eq!(during(&old_flag), Coverage::NotCovered(Pos::commit(12)));
        let mut k0 = p.clone();
        k0.replica_acks = 0;
        assert_eq!(
            coverage(&map, &k0, &survey(&clear(&["a", "b", "d"]), &[])),
            Coverage::Unspecified
        );
    }

    /// D335 PR 3b (the coordinator's ruling): a forced removal kept the removed node among
    /// P's replicas leaving, where it never answers. With enough of the rest to reach
    /// `R − k + 1` the failover is covered, at M; with too few it can't be, and takes D330's
    /// rule as not covered rather than wait for a node that's gone.
    #[test]
    fn a_forced_removal_of_a_gone_node_fails_over_not_covered_unless_the_rest_reach_m() {
        use DegradedState::Clear;
        let (mut map, mut p) = covered_map();
        p.replicas = vec!["r1".into(), "r2".into()];
        p.replicas_leaving = vec!["gone".into()];
        map.partitions = vec![p.clone()];
        let records = ["a", "b", "d"].map(|id| (id, record(5, Clear, None)));
        let pick = |p: &proto::Partition, copies: &[(&str, LocalPartition)]| {
            qualify(
                &map,
                p,
                Some(0),
                &survey(&records, copies),
                0,
                Some(Duration::from_secs(600)),
                0,
            )
        };
        // Fresh, for D330's rule below.
        let fresh = |at| {
            let mut lp = copy(5, at);
            lp.replica_lag_ms = 0;
            lp
        };
        let both = [
            ("r1", fresh(Pos::commit(40))),
            ("r2", fresh(Pos::commit(50))),
        ];
        // k = 2, R = 3: R − k + 1 = 2 of the rest answer, so it's covered, at M.
        let c = pick(&p, &both).unwrap();
        assert_eq!((c.to.as_str(), c.coverage), ("r2", Coverage::Covered));
        // One of them silent: still coverable, so it waits.
        let why = pick(&p, &both[..1]).unwrap_err();
        assert!(why.contains("gone: removed from the map"), "{why}");
        assert!(why.starts_with("waiting:"), "{why}");
        // k = 1: R − k + 1 = 3, more than the two left: not covered, by D330's rule.
        let mut k1 = p.clone();
        (k1.replica_acks, k1.replica_acks_failover) = (1, None);
        let c = pick(&k1, &both).unwrap();
        assert_eq!(c.to, "r2");
        assert_eq!(c.coverage, Coverage::NotCovered(Pos::default()));
        assert_eq!(c.coverage.lost_from(), None, "from where nobody can say");
    }

    /// D335 PR 4b (ICR 0149's I3, #2375): the copy promoted must hold every prepare a counted
    /// copy holds, or have applied its outcome. A k-covered share is on one of any `R − k + 1`;
    /// one at M can lack it (it went out to M after a later commit), and then P waits, naming
    /// the shares, rather than drop a share whose transaction may commit. A copy at M that
    /// resolved it is eligible (cli692's blocker: a lagging copy still holds what M applied);
    /// one whose resolved list no longer reaches back to the share's reserved seqno is
    /// unknown, and P waits too.
    #[test]
    fn a_covered_failover_promotes_only_a_copy_holding_or_resolving_every_counted_share() {
        use DegradedState::Clear;
        let (map, p) = covered_map();
        let records = ["a", "b", "d"].map(|id| (id, record(5, Clear, None)));
        let refs = |xs: &[(&str, u64)]| -> Vec<proto::PrepareRef> {
            xs.iter()
                .map(|(x, s)| proto::PrepareRef {
                    xid: (*x).to_owned(),
                    seqno: *s,
                })
                .collect()
        };
        // A copy at `at`, holding `held` (xid, reserved seqno) and having resolved `resolved`
        // (xid, applied position), complete from `floor` up.
        let copy_at = |at: u64, held: &[(&str, u64)], resolved: &[(&str, u64)], floor: u64| {
            let mut lp = copy(5, Pos::commit(at));
            lp.held_prepares = refs(held);
            lp.resolved_prepares = refs(resolved);
            lp.resolved_complete_above = floor;
            lp
        };
        let pick =
            |copies: &[(&str, LocalPartition)]| candidates(&map, &p, &survey(&records, copies));
        // k = 2, R = 3: two answers. r2 at M holds x (reserved at 30), which r1 holds too.
        let at = pick(&[
            ("r1", copy_at(40, &[("x", 30)], &[], 0)),
            ("r2", copy_at(50, &[("x", 30)], &[], 0)),
        ])
        .unwrap();
        assert_eq!(at.eligible, ["r2"]);
        // r2 at M applied x's decide (at 45) while r1, at 40, still holds x: eligible. The feed
        // passed over x's reserved seqno, so r1's position (40) is past it.
        let at = pick(&[
            ("r1", copy_at(40, &[("x", 30)], &[], 0)),
            ("r2", copy_at(50, &[], &[("x", 45)], 0)),
        ])
        .unwrap();
        assert_eq!(at.eligible, ["r2"], "{}", at.why);
        // An abort applied on M (at its own later seqno) counts the same (simp724).
        let at = pick(&[
            ("r1", copy_at(40, &[("x", 30)], &[], 0)),
            ("r2", copy_at(50, &[], &[("x", 48)], 31)),
        ])
        .unwrap();
        assert_eq!(at.eligible, ["r2"], "{}", at.why);
        // r2 at M neither holds nor resolved x, and its list is complete from 0: it never
        // got x. None eligible, x named with its holder.
        let at = pick(&[
            ("r1", copy_at(40, &[("x", 30)], &[], 0)),
            ("r2", copy_at(50, &[], &[], 0)),
        ])
        .unwrap();
        assert!(at.eligible.is_empty(), "{at:?}");
        assert!(at.why.contains(r#"never got"#), "{}", at.why);
        assert!(at.why.contains(r#""x" (held by r1)"#), "{}", at.why);
        // Its list was swept past x's reserved seqno (complete from 47 up): unknown, so P
        // waits rather than guess.
        let at = pick(&[
            ("r1", copy_at(40, &[("x", 30)], &[], 0)),
            ("r2", copy_at(50, &[], &[], 47)),
        ])
        .unwrap();
        assert!(at.eligible.is_empty(), "{at:?}");
        assert!(at.why.contains("no longer reaches back"), "{}", at.why);
        // r2 re-bootstrapped at 40, after x's decide: its list is complete from 41 up, with no
        // row for x, which came in its copy (simp724's and cli692's finding): unknown, never
        // "never got", so 4b-2 won't transfer it.
        let at = pick(&[
            ("r1", copy_at(35, &[("x", 30)], &[], 0)),
            ("r2", copy_at(50, &[], &[], 41)),
        ])
        .unwrap();
        assert!(at.eligible.is_empty(), "{at:?}");
        assert!(!at.why.contains("never got"), "{}", at.why);
        assert!(at.why.contains("no longer reaches back"), "{}", at.why);
        // Of two at M, the one holding or resolving the union.
        let at = pick(&[
            ("r1", copy_at(50, &[("x", 30), ("y", 33)], &[], 0)),
            ("r2", copy_at(50, &[("y", 33)], &[], 0)),
            ("r3", copy_at(40, &[("x", 30)], &[], 0)),
        ])
        .unwrap();
        assert_eq!(at.eligible, ["r1"]);
        // A share no counted copy holds (decided everywhere) plays no part.
        let at = pick(&[
            ("r1", copy_at(40, &[], &[], 0)),
            ("r2", copy_at(50, &[], &[], 0)),
        ])
        .unwrap();
        assert_eq!(at.eligible, ["r2"]);
    }

    /// D335 PR 4b-2 (ICR 0149's amendment): a copy at M that never got a share another
    /// counted copy holds takes it by transfer, from that copy's answer in this survey, when
    /// its checksum holds. Without a valid answer (past the holder's cap, an older node, a
    /// corrupted share) P waits, naming the share. An unknown share is never transferred.
    #[test]
    fn a_copy_at_m_that_never_got_a_share_takes_it_from_a_counted_copys_answer() {
        use DegradedState::Clear;
        let (map, p) = covered_map();
        let records = ["a", "b", "d"].map(|id| (id, record(5, Clear, None)));
        let refs = |xs: &[(&str, u64)]| -> Vec<proto::PrepareRef> {
            xs.iter()
                .map(|(x, s)| proto::PrepareRef {
                    xid: (*x).to_owned(),
                    seqno: *s,
                })
                .collect()
        };
        let copy_at = |at: u64, held: &[(&str, u64)], floor: u64, answer: bool| {
            let mut lp = copy(5, Pos::commit(at));
            lp.held_prepares = refs(held);
            lp.resolved_complete_above = floor;
            if answer {
                lp.held_prepare_shares = held
                    .iter()
                    .map(|(x, s)| {
                        super::super::prepare_transfer::held(
                            x.as_bytes(),
                            *s,
                            vec![format!("share of {x}").into_bytes()],
                        )
                    })
                    .collect();
            }
            lp
        };
        let pick =
            |copies: &[(&str, LocalPartition)]| candidates(&map, &p, &survey(&records, copies));
        // r1 (at 40) holds x and answered its shares; r2 at M never got it: r2 takes it.
        let at = pick(&[
            ("r1", copy_at(40, &[("x", 30)], 0, true)),
            ("r2", copy_at(50, &[], 0, false)),
        ])
        .unwrap();
        assert_eq!(at.eligible, ["r2"], "{}", at.why);
        let moved = at.transfers_to("r2");
        assert_eq!(moved.len(), 1);
        assert_eq!((moved[0].xid.as_str(), moved[0].seqno), ("x", 30));
        assert!(super::super::prepare_transfer::verified(&moved[0]).is_ok());
        // A copy holding everything moves nothing.
        assert!(at.transfers_to("r1").is_empty());
        // The holder didn't answer (over its cap, or an older node): r2 waits, x named.
        let at = pick(&[
            ("r1", copy_at(40, &[("x", 30)], 0, false)),
            ("r2", copy_at(50, &[], 0, false)),
        ])
        .unwrap();
        assert!(at.eligible.is_empty(), "{at:?}");
        assert!(
            at.why.contains("no surveyed replica answered"),
            "{}",
            at.why
        );
        // An answer whose checksum fails doesn't count.
        let mut bad = copy_at(40, &[("x", 30)], 0, true);
        bad.held_prepare_shares[0].shares[0] = b"tampered".to_vec().into();
        let at = pick(&[("r1", bad), ("r2", copy_at(50, &[], 0, false))]).unwrap();
        assert!(at.eligible.is_empty(), "{at:?}");
        // An answer for another reserved seqno doesn't count either.
        let mut other = copy_at(40, &[("x", 30)], 0, true);
        other.held_prepare_shares[0] =
            super::super::prepare_transfer::held(b"x", 31, vec![b"share of x".to_vec()]);
        let at = pick(&[("r1", other), ("r2", copy_at(50, &[], 0, false))]).unwrap();
        assert!(at.eligible.is_empty(), "{at:?}");
        // Unknown on r2 (its record starts at 41): never transferred, though r1 answered.
        let at = pick(&[
            ("r1", copy_at(40, &[("x", 30)], 0, true)),
            ("r2", copy_at(50, &[], 41, false)),
        ])
        .unwrap();
        assert!(at.eligible.is_empty(), "{at:?}");
        assert!(at.transfers.is_empty(), "{at:?}");
        // cli692's SHOULD 3 on #2387: shares that don't fit in a stamp to r2 (its
        // --max-request-bytes plus the envelope, less the stamp's own fields), or a limit r2
        // doesn't say (0): r2 waits, x named, and nothing is stamped.
        let big = |limit: u64| {
            let mut holder = copy_at(40, &[("x", 30)], 0, true);
            holder.held_prepare_shares[0] =
                super::super::prepare_transfer::held(b"x", 30, vec![vec![7; 100 << 10]]);
            let copies = [("r1", holder), ("r2", copy_at(50, &[], 0, false))];
            let mut st = survey(&records, &copies);
            st.get_mut("r2").unwrap().max_request_bytes = limit;
            candidates(&map, &p, &st).unwrap()
        };
        for limit in [16 << 10, 0] {
            let at = big(limit);
            assert!(at.eligible.is_empty(), "{limit}: {at:?}");
            assert!(at.transfers.is_empty(), "{limit}: {at:?}");
            assert!(at.why.contains("don't fit in a stamp"), "{}", at.why);
            assert!(at.why.contains("\"x\""), "{}", at.why);
        }
        // Room for it: moved.
        let at = big(1 << 20);
        assert_eq!(at.eligible, ["r2"], "{}", at.why);
    }

    /// #2387 (option (b), u2) and #2391: a promote of P left pending is finished from here
    /// only when that's safe. With transferred shares it waits for its copy's stamp, which
    /// only its own run makes; a target that doesn't answer blocks P too. Either way P is
    /// blocked, named, never failed over to another copy that the pending map's departure of
    /// the target would let look covered.
    #[test]
    fn a_pending_promote_is_finished_only_when_safe_and_otherwise_blocks() {
        let pending = |transfers: u32| {
            let mut map = ClusterMap {
                map_version: 7,
                partitions: vec![proto::Partition {
                    id: "p1".into(),
                    node: "c".into(),
                    epoch: 3,
                    history_epoch: 1,
                    replicas: vec!["a".into()],
                    replica_acks: 1,
                    ..Default::default()
                }],
                ..Default::default()
            };
            let mut e = proto::FailoverEvent {
                partition: "p1".into(),
                from: "c".into(),
                to: "b".into(),
                to_epoch: 4,
                transfers,
                ..Default::default()
            };
            e.set_kind(FailoverKind::Partition);
            e.set_state(FailoverState::Pending);
            map.failovers.push(e);
            map
        };
        // b's copy, closed by the pending map: at its bootstrap epoch, or stamped at 4.
        let closed = |epoch| {
            let mut lp = proto::LocalPartition {
                id: "p1".into(),
                epoch,
                ..Default::default()
            };
            lp.set_state(LocalPartitionState::Closed);
            NodeStatus {
                partitions: vec![lp],
                ..Default::default()
            }
        };
        // a, a replica that a fall-through would count alone at k = 1.
        let a = NodeStatus {
            partitions: vec![copy(3, Pos::commit(40))],
            ..Default::default()
        };
        let pick = |map: &ClusterMap, b: Option<NodeStatus>| {
            let mut st: HashMap<String, NodeStatus> = [("a".into(), a.clone())].into();
            if let Some(b) = b {
                st.insert("b".into(), b);
            }
            let p = map.partitions[0].clone();
            qualify(map, &p, None, &st, 0, None, 0)
        };
        // No transfers: an unstamped copy is finished from here, as before.
        assert_eq!(pick(&pending(0), Some(closed(3))).unwrap().to, "b");
        // Transfers: unstamped, blocked, named; stamped, finished.
        let e = pick(&pending(2), Some(closed(3))).unwrap_err();
        assert!(e.contains("transfers 2 prepared share(s)"), "{e}");
        assert!(e.contains("phdb cluster promote p1 --to b"), "{e}");
        assert_eq!(pick(&pending(2), Some(closed(4))).unwrap().to, "b");
        // A primary already at its bootstrap epoch: its own stamp promoted it and stopped
        // before its identity, having held the shares first (simp724's and cli692's MUST):
        // finished from here, the finishing stamp checking them against its record.
        let mut promoted = closed(3);
        promoted.partitions[0].set_role(PartitionRole::Owner);
        assert_eq!(pick(&pending(2), Some(promoted)).unwrap().to, "b");
        // #2391: under replica_acks the target down blocks P too, whatever it transfers.
        for transfers in [0, 2] {
            let e = pick(&pending(transfers), None).unwrap_err();
            assert!(e.contains("didn't answer with its copy"), "{e}");
        }
        // At replica_acks 0 nothing claims coverage: D330's rule may supersede it, as before
        // (Amendment 1's S2), so it isn't blocked here.
        let mut zero = pending(0);
        zero.partitions[0].replica_acks = 0;
        let e = pick(&zero, None).unwrap_err();
        assert!(!e.contains("is pending"), "{e}");
    }

    /// #2387 (u2): a rerun of a promote left pending counts its target's closed copy as the
    /// replica it was, from the position and holdings its node reads from the file. So it's
    /// at M again, and takes the share it never got from another copy's answer.
    #[test]
    fn a_pending_promotes_closed_copy_counts_as_its_replica() {
        use DegradedState::Clear;
        let (mut map, mut p) = covered_map();
        p.replicas.retain(|r| r != "r2");
        let mut e = proto::FailoverEvent {
            partition: "p1".into(),
            to: "r2".into(),
            to_epoch: 6,
            transfers: 1,
            ..Default::default()
        };
        e.set_kind(FailoverKind::Partition);
        e.set_state(FailoverState::Pending);
        map.failovers.push(e);
        map.partitions = vec![p.clone()];
        let records = ["a", "b", "d"].map(|id| (id, record(5, Clear, None)));
        let mut holder = copy(5, Pos::commit(40));
        holder.held_prepares = vec![proto::PrepareRef {
            xid: "x".into(),
            seqno: 30,
        }];
        holder.held_prepare_shares = vec![super::super::prepare_transfer::held(
            b"x",
            30,
            vec![b"share of x".to_vec()],
        )];
        let mut closed = copy(5, Pos::commit(50));
        closed.set_role(PartitionRole::Unspecified);
        closed.set_replica_state(ReplicaState::Unspecified);
        let copies = [
            ("r1", holder),
            ("r2", closed),
            ("r3", copy(5, Pos::commit(45))),
        ];
        let at = candidates(&map, &p, &survey(&records, &copies)).unwrap();
        assert_eq!(at.eligible, ["r2"], "{}", at.why);
        let moved = at.transfers_to("r2");
        assert_eq!(moved.len(), 1);
        assert_eq!(moved[0].xid, "x");
        // Without its position (its node couldn't read the file), it isn't counted.
        let mut blind = copy(5, Pos::commit(50));
        blind.set_role(PartitionRole::Unspecified);
        blind.replica_applied_position = None;
        let copies = [
            ("r1", copy(5, Pos::commit(40))),
            ("r2", blind),
            ("r3", copy(5, Pos::commit(45))),
        ];
        let at = candidates(&map, &p, &survey(&records, &copies)).unwrap();
        assert!(!at.eligible.contains(&"r2".to_owned()), "{at:?}");
    }

    /// Design §8's candidate rule: `R − k + 1` replicas answer in P's history, and only the
    /// one at the highest applied position is chosen, stale or not and with no renewal seen;
    /// if it fails D330's other checks, P waits rather than lose its newest writes.
    #[test]
    fn a_covered_partition_fails_over_only_to_the_replica_at_the_highest_acked_position() {
        use DegradedState::Clear;
        let (map, p) = covered_map();
        let records = ["a", "b", "d"].map(|id| (id, record(5, Clear, None)));
        let pick = |copies: &[(&str, LocalPartition)]| {
            qualify(
                &map,
                &p,
                None,
                &survey(&records, copies),
                0,
                Some(Duration::ZERO),
                0,
            )
        };
        // R − k + 1 = 2: one answer isn't enough, even with the highest position.
        let why = pick(&[("r2", copy(5, Pos::commit(50)))]).unwrap_err();
        assert!(
            why.contains("waiting: 1 of 3 replicas answered in p1's history, 2 needed"),
            "{why}"
        );
        // A copy outside P's history doesn't count, however high.
        let why = pick(&[
            ("r1", copy(2, Pos::commit(90))),
            ("r2", copy(5, Pos::commit(50))),
        ])
        .unwrap_err();
        assert!(
            why.contains("1 of 3") && why.contains("outside P's history"),
            "{why}"
        );
        // Two answers: the higher position wins, a prepare's `n` included.
        let c = pick(&[
            ("r1", copy(5, Pos { seqno: 50, n: 1 })),
            ("r3", copy(4, Pos::commit(50))),
        ])
        .unwrap();
        assert_eq!((c.to.as_str(), c.coverage), ("r1", Coverage::Covered));
        // The copy at M at another map: P waits, never taking the lower copy.
        let mut stale = survey(
            &records,
            &[
                ("r1", copy(5, Pos::commit(60))),
                ("r3", copy(5, Pos::commit(50))),
            ],
        );
        stale.get_mut("r1").unwrap().map_version = 8;
        let why = qualify(&map, &p, None, &stale, 0, None, 0).unwrap_err();
        assert!(
            why.contains(
                "replica r1 holds the newest writes, at (60, 0), but r1: holds map version 8"
            ),
            "{why}"
        );
        // A copy bootstrapping again doesn't count (simp724's B1 on #2305): r2 acknowledged
        // the writes through 50, but mid-bootstrap reports 10, so with it counted M would be
        // r3's 20 and the failover would lose 21..50. P waits for another answer instead.
        let mut boot = copy(5, Pos::commit(10));
        boot.set_replica_state(ReplicaState::Bootstrapping);
        let why = pick(&[("r2", boot.clone()), ("r3", copy(5, Pos::commit(20)))]).unwrap_err();
        assert!(
            why.contains("1 of 3") && why.contains("r2: Bootstrapping"),
            "{why}"
        );
        // Once it follows again, it answers its real position, and it's chosen.
        let c = pick(&[
            ("r2", copy(5, Pos::commit(50))),
            ("r3", copy(5, Pos::commit(20))),
        ])
        .unwrap();
        assert_eq!(c.to, "r2");
        // A copy behind still counts: it answers what it applied, at least what it acked.
        let mut behind = copy(5, Pos::commit(20));
        behind.set_replica_state(ReplicaState::Behind);
        let c = pick(&[("r1", behind), ("r3", copy(5, Pos::commit(10)))]).unwrap();
        assert_eq!(c.to, "r1");
    }

    /// A partition no majority knows clear takes D330's rule: the freshest replica within
    /// the lag, with the coverage it can claim.
    #[test]
    fn an_uncertain_or_degraded_partition_takes_d330s_rule_and_says_so() {
        use DegradedState::{Clear, Flagged};
        let (map, p) = covered_map();
        let mut fresh = copy(5, Pos::commit(20));
        fresh.replica_lag_ms = 0;
        let copies = [("r1", copy(5, Pos::commit(60))), ("r3", fresh)];
        let records = [("a", record(5, Clear, None))];
        // Unknown: it waits until `unknown_until` for a majority to answer (simp724's S2 on
        // #2305), then takes D330's rule.
        let why = qualify(
            &map,
            &p,
            Some(0),
            &survey(&records, &copies),
            0,
            None,
            2_000_000,
        )
        .unwrap_err();
        assert!(
            why.contains("waiting: no majority of the map's nodes knows p1 clear")
                && why.contains("2 ms"),
            "{why}"
        );
        let c = qualify(
            &map,
            &p,
            Some(0),
            &survey(&records, &copies),
            2_000_000,
            None,
            2_000_000,
        )
        .unwrap();
        assert_eq!((c.to.as_str(), c.coverage), ("r3", Coverage::Unknown));
        let records = [
            ("a", record(5, Clear, None)),
            ("b", record(5, Flagged, Some(Pos::commit(15)))),
        ];
        let c = qualify(&map, &p, Some(0), &survey(&records, &copies), 0, None, 0).unwrap();
        assert_eq!(c.coverage, Coverage::NotCovered(Pos::commit(15)));
        // And it still needs a renewal seen here.
        assert!(qualify(&map, &p, None, &survey(&records, &copies), 0, None, 0).is_err());
    }
}
