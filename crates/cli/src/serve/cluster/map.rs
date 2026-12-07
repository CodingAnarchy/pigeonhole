//! The partition map (D317 §1, ICR 0117): what makes a map valid, which changes one map may
//! make to another, and its canonical form.
//!
//! **Two layers with different rules.** Which partition holds a key range (`tables`) is
//! fixed once the range holds data: a change may add placements, never alter one. Which node
//! serves a partition (`partitions`) changes by relocation, and only with a higher epoch.
//! Everything here is pure, so the server, `phdb cluster` and the tests share it.

use std::collections::{HashMap, HashSet};
use std::net::ToSocketAddrs;

use crate::serve::proto::{ClusterMap, MovePhase, RangeMove, SplitKey, TablePlacement, split_key};

/// The reserved table-name prefix: the cluster's own tables (`__phdb_cluster`), hidden from
/// and refused to user calls.
pub(crate) const RESERVED_PREFIX: &str = "__phdb_";

/// Why a map, or a change from one map to another, is refused: the operator reads it.
pub(crate) type Refusal = String;

/// A split key's bytes: `text` and `raw` forms of one key compare equal.
pub(crate) fn split_key_bytes(k: &SplitKey) -> Result<Vec<u8>, Refusal> {
    match &k.key {
        Some(split_key::Key::Text(t)) => Ok(t.as_bytes().to_vec()),
        Some(split_key::Key::Raw(b)) => Ok(b.to_vec()),
        None => Err("a split key has neither `text` nor `raw`".into()),
    }
}

/// Whether `m` places anything on partition `p`: a range of a table, an index or the memory
/// store. One that places nothing is emptied: its moved-away rows go after
/// [`super::range_prune::EMPTIED_GRACE`], and D331 PR 6's merge removes it.
pub(crate) fn placed(m: &ClusterMap, p: &str) -> bool {
    m.tables.iter().any(|t| t.partitions.iter().any(|q| q == p))
        || m.indexes
            .iter()
            .any(|i| i.partitions.iter().any(|q| q == p))
        || m.memory
            .as_ref()
            .is_some_and(|s| s.partitions.iter().any(|q| q == p))
}

/// Whether `id` may name a node or a partition: a partition id is also its file's name
/// (`<id>.phdb`), so ids are `[a-z0-9_-]`, 1 to 64 characters, not starting with `.` (which
/// the set excludes) or `-`.
pub(crate) fn id_ok(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && !id.starts_with('-')
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

/// Checks `map` on its own. `loopback_only`: the node dials its peers without TLS, so every
/// node it would dial must be on loopback, or its cluster token would cross a network in
/// the clear (cli692's M2 and R3 on D317 ticket 1).
pub(crate) fn validate(map: &ClusterMap, loopback_only: bool) -> Result<(), Refusal> {
    if !id_ok(&map.cluster_id) {
        return Err(format!(
            "cluster_id {:?} must be 1-64 of [a-z0-9_-]",
            map.cluster_id
        ));
    }
    if map.map_version == 0 {
        return Err("map_version must be at least 1".into());
    }
    validate_failover_fields(map)?;
    let mut nodes = HashSet::new();
    for n in &map.nodes {
        if !id_ok(&n.id) {
            return Err(format!("node id {:?} must be 1-64 of [a-z0-9_-]", n.id));
        }
        if !nodes.insert(n.id.as_str()) {
            return Err(format!("node {:?} is listed twice", n.id));
        }
        if n.address.is_empty() {
            return Err(format!("node {:?} has no address", n.id));
        }
        if loopback_only && !loopback(&n.address) {
            return Err(format!(
                "node {:?}'s address {} isn't loopback: a node without TLS dials only nodes \
                 on this machine (add --tls-cert and --tls-key)",
                n.id, n.address
            ));
        }
        // D335: a replication listener is dialed as `address` is.
        if !n.replication_address.is_empty() && loopback_only && !loopback(&n.replication_address) {
            return Err(format!(
                "node {:?}'s replication_address {} isn't loopback: a node without TLS dials \
                 only nodes on this machine (add --tls-cert and --tls-key)",
                n.id, n.replication_address
            ));
        }
    }
    // D330: a named writer is one of the map's nodes, and only an elected map (term 1 on)
    // names one.
    if (map.writer_term == 0) != map.writer.is_empty() {
        return Err(format!(
            "writer {:?} at writer_term {}: a map names its writer from term 1 on, and only \
             then",
            map.writer, map.writer_term
        ));
    }
    if !map.writer.is_empty() && !nodes.contains(map.writer.as_str()) {
        return Err(format!(
            "the map's writer {:?} isn't one of its nodes",
            map.writer
        ));
    }
    let mut partitions = HashMap::new();
    for p in &map.partitions {
        if !id_ok(&p.id) {
            return Err(format!(
                "partition id {:?} must be 1-64 of [a-z0-9_-]",
                p.id
            ));
        }
        if p.id == super::lease::WRITER_LEASE {
            return Err(format!(
                "partition id {:?} is reserved: it names the map writer's lease (D330)",
                p.id
            ));
        }
        if !nodes.contains(p.node.as_str()) {
            return Err(format!(
                "partition {:?} is on node {:?}, which the map doesn't list",
                p.id, p.node
            ));
        }
        if p.epoch == 0 {
            return Err(format!("partition {:?}'s epoch must be at least 1", p.id));
        }
        if p.history_epoch > p.epoch {
            return Err(format!(
                "partition {:?}'s history_epoch {} is past its epoch {}",
                p.id, p.history_epoch, p.epoch
            ));
        }
        if partitions.insert(p.id.as_str(), p).is_some() {
            return Err(format!("partition {:?} is listed twice", p.id));
        }
        // D328: its replicas are other nodes of the map, each once. A map that drops a node
        // must drop it from every partition's replicas too.
        let mut replicas = HashSet::new();
        for r in &p.replicas {
            if !nodes.contains(r.as_str()) {
                return Err(format!(
                    "partition {:?} has a replica on node {:?}, which the map doesn't list \
                     (a map that drops a node drops its replicas too)",
                    p.id, r
                ));
            }
            if *r == p.node {
                return Err(format!(
                    "partition {:?}'s owner, node {:?}, is listed as its replica too",
                    p.id, r
                ));
            }
            if !replicas.insert(r.as_str()) {
                return Err(format!(
                    "partition {:?} lists node {:?} as its replica twice",
                    p.id, r
                ));
            }
        }
        // D335 PR 3b: replicas leaving under a two-step change. Not P's replicas (the owner
        // no longer counts them) nor its owner, each once; a node the map dropped may stay
        // listed, as a forced removal leaves it (it never answers a failover's survey).
        let mut leaving = HashSet::new();
        for r in &p.replicas_leaving {
            if replicas.contains(r.as_str()) {
                return Err(format!(
                    "partition {:?} lists node {:?} both as a replica and as leaving",
                    p.id, r
                ));
            }
            if *r == p.node {
                return Err(format!(
                    "partition {:?}'s owner, node {:?}, is listed as a replica leaving it",
                    p.id, r
                ));
            }
            if !leaving.insert(r.as_str()) {
                return Err(format!(
                    "partition {:?} lists node {:?} as leaving twice",
                    p.id, r
                ));
            }
        }
        if let Some(k) = p.replica_acks_failover
            && k as usize > p.replicas.len() + p.replicas_leaving.len()
        {
            return Err(format!(
                "partition {:?}'s replica_acks_failover {k} is more than its replicas and those \
                 leaving, {}",
                p.id,
                p.replicas.len() + p.replicas_leaving.len()
            ));
        }
        // #2341: the failover value is the lower k of a raise's first step, the one the
        // writes answered so far were acknowledged under. Above `replica_acks`, a failover
        // would count fewer answers (R − k + 1) than the writes being answered now need, and
        // claim COVERED without a write acknowledged by too few. A lowering takes one step.
        if let Some(k) = p.replica_acks_failover
            && k > p.replica_acks
        {
            return Err(format!(
                "partition {:?}'s replica_acks_failover {k} is above its replica_acks {}: it's \
                 the lower k of a raise's first step, and a lowering takes effect at once \
                 (no replica_acks_failover)",
                p.id, p.replica_acks
            ));
        }
        // D335: a write waits for at most every replica.
        if p.replica_acks as usize > p.replicas.len() {
            return Err(format!(
                "partition {:?}'s replica_acks {} is more than its replica count, {}: a write \
                 would wait for more acknowledgements than there are replicas",
                p.id,
                p.replica_acks,
                p.replicas.len()
            ));
        }
        // D335 PR 2b: a policy this build knows (an unknown one is refused, never read as
        // REFUSE or ASYNC by guess).
        if super::proto::ReplicaAckPolicy::try_from(p.replica_ack_policy).is_err() {
            return Err(format!(
                "partition {:?}'s replica_ack_policy {} isn't one this node knows (REFUSE or \
                 ASYNC)",
                p.id, p.replica_ack_policy
            ));
        }
    }
    let mut tables = HashSet::new();
    // A co-location group's single partition, and the table that set it.
    let mut groups: HashMap<&str, (&str, &str)> = HashMap::new();
    for t in &map.tables {
        if t.name.is_empty() {
            return Err("a table placement has no name".into());
        }
        if t.name.starts_with(RESERVED_PREFIX) {
            return Err(format!(
                "table {:?}: the {RESERVED_PREFIX} prefix is reserved",
                t.name
            ));
        }
        if !tables.insert(t.name.as_str()) {
            return Err(format!("table {:?} is placed twice", t.name));
        }
        let mut last: Option<Vec<u8>> = None;
        for k in &t.splits {
            let k = split_key_bytes(k).map_err(|e| format!("table {:?}: {e}", t.name))?;
            if k.is_empty() {
                return Err(format!(
                    "table {:?}: a split key is empty (the first range starts there already)",
                    t.name
                ));
            }
            if last.as_ref().is_some_and(|l| *l >= k) {
                return Err(format!(
                    "table {:?}: split keys must be distinct and in increasing order",
                    t.name
                ));
            }
            last = Some(k);
        }
        if t.partitions.len() != t.splits.len() + 1 {
            return Err(format!(
                "table {:?}: {} split key(s) make {} ranges, but {} partition(s) are given",
                t.name,
                t.splits.len(),
                t.splits.len() + 1,
                t.partitions.len()
            ));
        }
        for p in &t.partitions {
            if !partitions.contains_key(p.as_str()) {
                return Err(format!(
                    "table {:?} is placed on partition {:?}, which the map doesn't list",
                    t.name, p
                ));
            }
        }
        if !t.group.is_empty() {
            if !t.splits.is_empty() {
                return Err(format!(
                    "table {:?} is in co-location group {:?}, so it can't be split",
                    t.name, t.group
                ));
            }
            let p = t.partitions[0].as_str();
            match groups.get(t.group.as_str()) {
                Some(&(q, first)) if q != p => {
                    return Err(format!(
                        "co-location group {:?}: table {:?} is on partition {:?}, but {:?} is on {:?}",
                        t.group, t.name, p, first, q
                    ));
                }
                Some(_) => {}
                None => {
                    groups.insert(t.group.as_str(), (p, t.name.as_str()));
                }
            }
        }
        for f in &t.families {
            crate::serve::convert::family_in(f)
                .map_err(|e| format!("table {:?}, family {:?}: {}", t.name, f.name, e.message))?;
        }
    }
    if let Some(m) = &map.memory {
        validate_memory(m, &partitions, &tables)?;
    }
    validate_indexes(map, &partitions, &tables)?;
    validate_moves(map)?;
    validate_balancer(map)?;
    Ok(())
}

/// A move's phase, `Unspecified` for a value this build doesn't know.
pub(crate) fn phase(m: &RangeMove) -> MovePhase {
    MovePhase::try_from(m.phase).unwrap_or(MovePhase::Unspecified)
}

// D331 PR 5: the phases' order, for every comparison of phases. MOVE_PHASE_ABORTING (7) is
// out of the order: PR 6's AWAITING_OUTCOMES (6) comes after CLEANING in it, and ABORTING
// leaves the order from any phase before the commit point. So no phase is compared by
// number but in these, and each places ABORTING explicitly. An aborting move is before its
// commit point and inactive: its source holds and serves the range, unfenced; its target
// serves and follows none of it.

/// Whether `new` starts a range move (not a whole-partition one) that `old` lacks, or holds
/// an aborting record `old` doesn't (D331 PR 5): each needs every node to know
/// `MOVE_PHASE_ABORTING` (`MOVE_ABORTING_FEATURE`).
pub(crate) fn starts_range_move(old: &ClusterMap, new: &ClusterMap) -> bool {
    new.moves.iter().any(|m| {
        !node_move(m)
            && !old
                .moves
                .iter()
                .any(|o| o.id == m.id && (phase(o) == phase(m) || phase(m) != MovePhase::Aborting))
    })
}

/// Past the commit point: HANDED_OVER and every phase after it in the order. Never ABORTING.
pub(crate) fn committed(p: MovePhase) -> bool {
    p != MovePhase::Aborting && p >= MovePhase::HandedOver
}

/// The target serves the range: CLEANING and every phase after it in the order. Never
/// ABORTING.
pub(crate) fn target_serves(p: MovePhase) -> bool {
    p != MovePhase::Aborting && p >= MovePhase::Cleaning
}

/// Live before the commit point: COPYING, CATCHING_UP or HANDING_OVER. Never ABORTING (an
/// abort under way), whose record is before the commit point too but runs nothing of the
/// move.
pub(crate) fn before_commit(p: MovePhase) -> bool {
    matches!(
        p,
        MovePhase::Copying | MovePhase::CatchingUp | MovePhase::HandingOver
    )
}

/// The target follows the range from the source, and the source serves its copy and feed:
/// COPYING through HANDED_OVER. Never ABORTING.
pub(crate) fn follows(p: MovePhase) -> bool {
    before_commit(p) || p == MovePhase::HandedOver
}

/// D331: a move's range as bytes, `[start, end)`: an absent start is the table's first key
/// (the empty key), an absent end the table's end.
pub(crate) fn move_range(m: &RangeMove) -> Result<(Vec<u8>, Option<Vec<u8>>), Refusal> {
    let start = m.start.as_ref().map(split_key_bytes).transpose()?;
    let end = m.end.as_ref().map(split_key_bytes).transpose()?;
    Ok((start.unwrap_or_default(), end))
}

/// One range of a table, `(start, end, partition)`: `end` `None` for the last.
pub(crate) type PlacedRange<'t> = (Vec<u8>, Option<Vec<u8>>, &'t str);

/// A table's ranges in key order.
pub(crate) fn table_ranges(t: &TablePlacement) -> Vec<PlacedRange<'_>> {
    let keys: Vec<Vec<u8>> = t
        .splits
        .iter()
        .map(|k| split_key_bytes(k).unwrap_or_default())
        .collect();
    t.partitions
        .iter()
        .enumerate()
        .map(|(i, p)| {
            let start = if i == 0 {
                Vec::new()
            } else {
                keys[i - 1].clone()
            };
            (start, keys.get(i).cloned(), p.as_str())
        })
        .collect()
}

/// Whether `[start, end)` lies inside one range of `t` that partition `p` holds.
pub(crate) fn inside(t: &TablePlacement, start: &[u8], end: Option<&[u8]>, p: &str) -> bool {
    table_ranges(t).iter().any(|(lo, hi, q)| {
        *q == p
            && lo.as_slice() <= start
            && match (end, hi) {
                (_, None) => true,
                (None, Some(_)) => false,
                (Some(e), Some(h)) => e <= h.as_slice(),
            }
    })
}

/// The indexes that follow `table` (#1722): a range of such a table can't move by key (a
/// text index's postings and a vector index's lists hold ids from both sides of any range),
/// so D331 refuses to move it in 1.3.0 (the coordinator, 2026-11-18; #2066 lifts it).
pub(crate) fn followed_by<'m>(map: &'m ClusterMap, table: &str) -> Vec<&'m str> {
    map.indexes
        .iter()
        .filter(|i| i.follows == table)
        .map(|i| i.name.as_str())
        .collect()
}

/// Whether range move `m`'s source, at `epoch` in a map, is still the history its copy
/// began on (cli692 on #2107): `from_epoch` before HANDED_OVER; from HANDED_OVER on, above
/// it, since the hand-over raises the source's epoch (to `max(from_epoch, floor) + 1`, as
/// [`validate_move_steps`] checks), and failover is blocked past the commit point, so the
/// hand-over's is the only raise there. The exact value isn't recomputed: a promote's floor
/// may leave the map once the epoch passed it. A record from before `from_epoch` (0) isn't
/// compared.
pub(crate) fn source_epoch_holds(m: &RangeMove, epoch: u64) -> bool {
    if m.from_epoch == 0 {
        return true;
    }
    if committed(phase(m)) {
        epoch > m.from_epoch
    } else {
        epoch == m.from_epoch
    }
}

/// Whether `map` uses any of D332's fields: the balancer on or paused, bounds, events, a
/// pin, a history or a weight.
pub(crate) fn uses_balancer(map: &ClusterMap) -> bool {
    use crate::serve::proto::BalancerMode;
    !matches!(
        map.balancer(),
        BalancerMode::Unspecified | BalancerMode::Off
    ) || map.balance.is_some()
        || !map.balancer_events.is_empty()
        || map.nodes.iter().any(|n| n.weight != 0)
        || map
            .partitions
            .iter()
            .any(|p| p.pinned || !p.moves_history.is_empty())
        || map.tables.iter().any(|t| !t.pinned_ranges.is_empty())
}

/// How many balancer events a map keeps (D332), and how many history entries a partition.
pub(crate) const BALANCER_EVENTS: usize = 32;
pub(crate) const MOVES_HISTORY: usize = 8;

/// Checks D332's fields: bounds in range, events and histories within their caps, and each
/// table's pinned ranges non-empty, sorted and disjoint.
fn validate_balancer(map: &ClusterMap) -> Result<(), Refusal> {
    if let Some(b) = &map.balance {
        for (name, r) in [("size_ratio", b.size_ratio), ("load_ratio", b.load_ratio)] {
            if r != 0.0 && !(r > 1.0 && r.is_finite()) {
                return Err(format!(
                    "balance.{name} is {r}: above 1, or 0 for its default"
                ));
            }
        }
        if b.partition_max_load != 0.0
            && !(b.partition_max_load > 0.0 && b.partition_max_load <= 1.0)
        {
            return Err(format!(
                "balance.partition_max_load is {}: a share of a node, in (0, 1], or 0",
                b.partition_max_load
            ));
        }
        if b.partition_min_bytes != 0
            && b.partition_max_bytes != 0
            && b.partition_min_bytes * 4 > b.partition_max_bytes
        {
            return Err(
                "balance.partition_min_bytes must stay under a quarter of partition_max_bytes, \
                 so a merge never sets up a split"
                    .into(),
            );
        }
    }
    if map.balancer_events.len() > BALANCER_EVENTS {
        return Err(format!(
            "the map records {} balancer events: it keeps the last {BALANCER_EVENTS}",
            map.balancer_events.len()
        ));
    }
    for p in &map.partitions {
        if p.moves_history.len() > MOVES_HISTORY {
            return Err(format!(
                "partition {:?} records {} balancer history entries: it keeps the last \
                 {MOVES_HISTORY}",
                p.id,
                p.moves_history.len()
            ));
        }
    }
    for t in &map.tables {
        // The end of the range before (`Some(None)`: it ran to the table's end).
        let mut last: Option<Option<Vec<u8>>> = None;
        for r in &t.pinned_ranges {
            let start = r
                .start
                .as_ref()
                .map(split_key_bytes)
                .transpose()
                .map_err(|e| format!("table {:?}'s pinned range: {e}", t.name))?
                .unwrap_or_default();
            let end = r
                .end
                .as_ref()
                .map(split_key_bytes)
                .transpose()
                .map_err(|e| format!("table {:?}'s pinned range: {e}", t.name))?;
            if end.as_ref().is_some_and(|e| *e <= start) {
                return Err(format!("table {:?} pins an empty range", t.name));
            }
            if last
                .as_ref()
                .is_some_and(|l| l.as_ref().is_none_or(|l| start < *l))
            {
                return Err(format!(
                    "table {:?}'s pinned ranges must be sorted and not overlap",
                    t.name
                ));
            }
            last = Some(end);
        }
    }
    Ok(())
}

/// Whether `m` is a whole partition's relocation (D332 PR 2's `MOVE_KIND_NODE`), not a
/// range move: it gates no range, sends no barrier and hands nothing over, so every reader
/// of the map's moves that acts on a range skips it.
pub(crate) fn node_move(m: &RangeMove) -> bool {
    m.kind == crate::serve::proto::MoveKind::Node as i32
}

/// Checks a NODE move (D332 PR 2): no table or range; a listed partition, relocating to
/// another of the map's nodes; never at CATCHING_UP (nothing to catch up: P is closed on
/// its node while it copies, simp724's Q1). Before HANDED_OVER P is still on its node at
/// `from_epoch`; from it, on `to` past it. So any map that moves P otherwise drops the
/// record (simp724's M2), a failover's included.
fn validate_node_move(map: &ClusterMap, m: &RangeMove) -> Result<(), Refusal> {
    let id = &m.id;
    if !m.table.is_empty() || m.start.is_some() || m.end.is_some() {
        return Err(format!(
            "move {id:?} relocates a whole partition: it names no table or range"
        ));
    }
    let Some(p) = map.partitions.iter().find(|p| p.id == m.from) else {
        return Err(format!(
            "move {id:?} names partition {:?}, which the map doesn't list",
            m.from
        ));
    };
    if !map.nodes.iter().any(|n| n.id == m.to) {
        return Err(format!(
            "move {id:?} relocates {:?} to node {:?}, which the map doesn't list",
            m.from, m.to
        ));
    }
    let phase = phase(m);
    if phase == MovePhase::CatchingUp {
        return Err(format!(
            "move {id:?} relocates a whole partition, which has no CATCHING_UP phase"
        ));
    }
    // D331 PR 5's ABORTING is a range move's: a whole-partition move is aborted by removing
    // its record (D332 PR 2).
    if phase == MovePhase::Aborting {
        return Err(format!(
            "move {id:?} relocates a whole partition, which is aborted by removing it, not \
             through ABORTING"
        ));
    }
    if m.from_epoch == 0 || m.snapshot_seqno != 0 || m.final_seqno != 0 {
        return Err(format!(
            "move {id:?} relocates a whole partition: it records its epoch at COPYING \
             (from_epoch), and no seqnos"
        ));
    }
    let handed = committed(phase);
    let at = if handed {
        p.node == m.to && p.epoch > m.from_epoch
    } else {
        p.node != m.to && p.epoch == m.from_epoch
    };
    if !at {
        return Err(format!(
            "move {id:?} relocates {:?} from epoch {} to node {:?}, but the map has it on node \
             {:?} at epoch {}: {} (a map that moves the partition otherwise drops the record)",
            m.from,
            m.from_epoch,
            m.to,
            p.node,
            p.epoch,
            if handed {
                "from HANDED_OVER it's on the target past that epoch"
            } else {
                "before HANDED_OVER it's on its node at that epoch"
            }
        ));
    }
    let pair = (m.handed_over_term, m.handed_over_version);
    if handed != (pair != (0, 0)) || pair > (map.writer_term, map.map_version) {
        return Err(format!(
            "move {id:?}'s handed-over map (term {}, version {}) must be set from HANDED_OVER \
             on, only then, and not after this map",
            m.handed_over_term, m.handed_over_version
        ));
    }
    Ok(())
}

/// Checks the range moves (D331): each well formed, on a placed, ungrouped table no index
/// follows, between two listed partitions, inside a range of its source before the
/// hand-over and of its target from it; and each partition in at most one move, a NODE
/// move's included ([`validate_node_move`]).
fn validate_moves(map: &ClusterMap) -> Result<(), Refusal> {
    let tables: HashMap<&str, &TablePlacement> =
        map.tables.iter().map(|t| (t.name.as_str(), t)).collect();
    let partitions: HashSet<&str> = map.partitions.iter().map(|p| p.id.as_str()).collect();
    let mut ids = HashSet::new();
    let mut busy: HashMap<&str, &str> = HashMap::new();
    for m in &map.moves {
        if !id_ok(&m.id) {
            return Err(format!("move id {:?} must be 1-64 of [a-z0-9_-]", m.id));
        }
        if !ids.insert(m.id.as_str()) {
            return Err(format!("move {:?} is listed twice", m.id));
        }
        let id = &m.id;
        let phase = phase(m);
        if phase == MovePhase::Unspecified {
            return Err(format!("move {id:?} has no phase this build knows"));
        }
        if node_move(m) {
            validate_node_move(map, m)?;
            if let Some(other) = busy.insert(m.from.as_str(), id.as_str()) {
                return Err(format!(
                    "partition {:?} is in moves {other:?} and {id:?}: a partition is in one \
                     move at a time",
                    m.from
                ));
            }
            continue;
        }
        if !matches!(
            crate::serve::proto::MoveKind::try_from(m.kind),
            Ok(crate::serve::proto::MoveKind::Range | crate::serve::proto::MoveKind::Partition)
        ) {
            return Err(format!("move {id:?} has no kind this build knows"));
        }
        let Some(t) = tables.get(m.table.as_str()) else {
            return Err(format!(
                "move {id:?} is of table {:?}, which the map doesn't place",
                m.table
            ));
        };
        if !t.group.is_empty() {
            return Err(format!(
                "move {id:?}: table {:?} is in co-location group {:?}, which moves only whole \
                 (relocate its partition instead)",
                m.table, t.group
            ));
        }
        if let Some(i) = followed_by(map, &m.table).first() {
            return Err(format!(
                "move {id:?}: index {i:?} follows table {:?}, and a range of a table an index \
                 follows can't move in this version (#2066): drop the index, or move the \
                 whole partition",
                m.table
            ));
        }
        if m.from == m.to {
            return Err(format!(
                "move {id:?} is from partition {:?} to itself",
                m.from
            ));
        }
        for p in [&m.from, &m.to] {
            if !partitions.contains(p.as_str()) {
                return Err(format!(
                    "move {id:?} names partition {p:?}, which the map doesn't list"
                ));
            }
            if let Some(other) = busy.insert(p.as_str(), id.as_str()) {
                return Err(format!(
                    "partition {p:?} is in moves {other:?} and {id:?}: a partition is in one \
                     move at a time"
                ));
            }
        }
        let (start, end) = move_range(m).map_err(|e| format!("move {id:?}: {e}"))?;
        if end.as_ref().is_some_and(|e| *e <= start) {
            return Err(format!(
                "move {id:?}'s range is empty: its end isn't after its start"
            ));
        }
        let handed = committed(phase);
        let holder = if handed { &m.to } else { &m.from };
        if !inside(t, &start, end.as_deref(), holder) {
            return Err(format!(
                "move {id:?}'s range of table {:?} isn't inside one range partition {holder:?} \
                 holds{}",
                m.table,
                if handed {
                    " (from HANDED_OVER, the target holds it)"
                } else {
                    " (before HANDED_OVER, the source holds it)"
                }
            ));
        }
        // An abort from HANDING_OVER keeps the final_seqno it had.
        if m.final_seqno != 0
            && !(phase == MovePhase::HandingOver
                || committed(phase)
                || phase == MovePhase::Aborting)
        {
            return Err(format!("move {id:?} has a final_seqno before HANDING_OVER"));
        }
        let pair = (m.handed_over_term, m.handed_over_version);
        if handed != (pair != (0, 0)) || pair > (map.writer_term, map.map_version) {
            return Err(format!(
                "move {id:?}'s handed-over map (term {}, version {}) must be set from \
                 HANDED_OVER on, only then, and not after this map",
                m.handed_over_term, m.handed_over_version
            ));
        }
    }
    Ok(())
}

/// `t` with `[start, end)` given to partition `to` (D331's hand-over): the range's ends
/// become split keys where they aren't, every range inside it goes to `to`, and
/// neighbouring ranges left on one partition join (D331 PR 6).
pub(crate) fn handed_over(
    t: &TablePlacement,
    start: &[u8],
    end: Option<&[u8]>,
    to: &str,
) -> TablePlacement {
    // Each range's start: its split key as the table has it (none for the first), the
    // move's new ones in canonical form (cli692's N3).
    let mut cuts: Vec<(Vec<u8>, Option<SplitKey>, String)> = Vec::new();
    for (i, (lo, hi, p)) in table_ranges(t).into_iter().enumerate() {
        let own = i.checked_sub(1).map(|j| t.splits[j].clone());
        let mut points = vec![(lo.clone(), own)];
        // Cut this range at the move's ends where they fall strictly inside it.
        for k in [Some(start), end].into_iter().flatten() {
            if k > lo.as_slice() && hi.as_deref().is_none_or(|h| k < h) {
                points.push((k.to_vec(), Some(canonical_key(k))));
            }
        }
        points.sort_by(|x, y| x.0.cmp(&y.0));
        for (pt, key) in points {
            let moved = pt.as_slice() >= start && end.is_none_or(|e| pt.as_slice() < e);
            cuts.push((pt, key, if moved { to.to_owned() } else { p.to_owned() }));
        }
    }
    // Neighbours left on one partition at the moved range's ends are one range (D331
    // Amendment 3, PR 6): a range moved next to its target's own, as each range of a merge
    // is, drops the split key between them, so merges don't leave the table layer longer.
    // Only at `start` and `end`: a same-partition pre-split elsewhere in the table stays
    // (ai1249's S3 on #2131). Nothing keys on those split keys: a move's gates and
    // moved-away rows use its record's `[start, end)` (ai1249).
    cuts.dedup_by(|later, earlier| {
        later.2 == earlier.2 && (later.0 == start || end.is_some_and(|e| later.0 == e))
    });
    let mut out = t.clone();
    out.splits = cuts
        .iter()
        .skip(1)
        .filter_map(|(_, k, _)| k.clone())
        .collect();
    out.partitions = cuts.into_iter().map(|(_, _, p)| p).collect();
    out
}

/// A split key for `bytes` in canonical form: `text` when they're UTF-8, else `raw`.
pub(crate) fn canonical_key(bytes: &[u8]) -> SplitKey {
    SplitKey {
        key: Some(match std::str::from_utf8(bytes) {
            Ok(s) => split_key::Key::Text(s.to_owned()),
            Err(_) => split_key::Key::Raw(bytes.to_vec().into()),
        }),
    }
}

/// Checks the indexes' placements (#1722, ICR 0138): each a unique name that no table or
/// memory store table takes, its create request, and either a placed table it follows or
/// its own split keys and partitions (a vector index only: a text index always follows its
/// source table, whose rows `Text.Put` writes beside the postings).
fn validate_indexes(
    map: &ClusterMap,
    partitions: &HashMap<&str, &crate::serve::proto::Partition>,
    tables: &HashSet<&str>,
) -> Result<(), Refusal> {
    use crate::serve::proto::index_placement::Kind;
    let store_tables = map
        .memory
        .as_ref()
        .map(|m| pigeonhole_memory::Store::table_names(&m.store))
        .unwrap_or_default();
    let mut names = HashSet::new();
    for i in &map.indexes {
        let name = i.name.as_str();
        if name.is_empty() {
            return Err("an index placement has no name".into());
        }
        if name.starts_with(RESERVED_PREFIX) {
            return Err(format!(
                "index {name:?}: the {RESERVED_PREFIX} prefix is reserved"
            ));
        }
        if tables.contains(name) || store_tables.iter().any(|t| t == name) {
            return Err(format!(
                "index {name:?} has the name of a table the map places: an index is a table \
                 of its own"
            ));
        }
        if !names.insert(name) {
            return Err(format!("index {name:?} is placed twice"));
        }
        match &i.kind {
            None => return Err(format!("index {name:?} has no create request")),
            Some(Kind::Vector(r)) if r.name != name => {
                return Err(format!(
                    "index {name:?}'s create request names index {:?}",
                    r.name
                ));
            }
            Some(Kind::Text(r)) if r.name != name => {
                return Err(format!(
                    "index {name:?}'s create request names index {:?}",
                    r.name
                ));
            }
            Some(Kind::Text(r)) if i.follows != r.source_table => {
                return Err(format!(
                    "text index {name:?} must follow its source table {:?}: a document's \
                     postings are written beside its source row",
                    r.source_table
                ));
            }
            Some(_) => {}
        }
        if !i.follows.is_empty() {
            if !i.splits.is_empty() || !i.partitions.is_empty() {
                return Err(format!(
                    "index {name:?} follows table {:?}, so it takes that table's ranges and \
                     names no split keys or partitions of its own",
                    i.follows
                ));
            }
            if !tables.contains(i.follows.as_str()) {
                return Err(format!(
                    "index {name:?} follows table {:?}, which the map doesn't place",
                    i.follows
                ));
            }
            continue;
        }
        let mut last: Option<Vec<u8>> = None;
        for k in &i.splits {
            let k = split_key_bytes(k).map_err(|e| format!("index {name:?}: {e}"))?;
            if k.is_empty() {
                return Err(format!(
                    "index {name:?}: a split key is empty (the first range starts there already)"
                ));
            }
            if last.as_ref().is_some_and(|l| *l >= k) {
                return Err(format!(
                    "index {name:?}: split keys must be distinct and in increasing order"
                ));
            }
            last = Some(k);
        }
        if i.partitions.len() != i.splits.len() + 1 {
            return Err(format!(
                "index {name:?}: {} split key(s) make {} ranges, but {} partition(s) are given",
                i.splits.len(),
                i.splits.len() + 1,
                i.partitions.len()
            ));
        }
        if let Some(p) = i
            .partitions
            .iter()
            .find(|p| !partitions.contains_key(p.as_str()))
        {
            return Err(format!(
                "index {name:?} is placed on partition {p:?}, which the map doesn't list"
            ));
        }
    }
    Ok(())
}

/// Checks the memory store's placement (#1915): a store name whose tables no table placement
/// takes, and namespace split keys that, without `\0`, never fall inside a namespace's rows
/// (`{ns}\0…`): for such a key `k`, `k <= ns` exactly when `k <= ns\0…`.
fn validate_memory(
    m: &crate::serve::proto::MemoryPlacement,
    partitions: &HashMap<&str, &crate::serve::proto::Partition>,
    tables: &HashSet<&str>,
) -> Result<(), Refusal> {
    if m.store.is_empty() {
        return Err("the memory placement names no store".into());
    }
    if let Some(t) = pigeonhole_memory::Store::table_names(&m.store)
        .into_iter()
        .find(|t| tables.contains(t.as_str()))
    {
        return Err(format!(
            "table {t:?} is placed as a table, but it's memory store {:?}'s own",
            m.store
        ));
    }
    let mut last: Option<Vec<u8>> = None;
    for k in &m.splits {
        let k = split_key_bytes(k).map_err(|e| format!("memory store {:?}: {e}", m.store))?;
        if k.is_empty() {
            return Err(format!(
                "memory store {:?}: a split key is empty (the first range starts there already)",
                m.store
            ));
        }
        if k.contains(&0) {
            return Err(format!(
                "memory store {:?}: a split key contains \\0, so a namespace's rows could \
                 straddle it (namespaces can't contain \\0)",
                m.store
            ));
        }
        if last.as_ref().is_some_and(|l| *l >= k) {
            return Err(format!(
                "memory store {:?}: split keys must be distinct and in increasing order",
                m.store
            ));
        }
        last = Some(k);
    }
    if m.partitions.len() != m.splits.len() + 1 {
        return Err(format!(
            "memory store {:?}: {} split key(s) make {} ranges, but {} partition(s) are given",
            m.store,
            m.splits.len(),
            m.splits.len() + 1,
            m.partitions.len()
        ));
    }
    if let Some(p) = m
        .partitions
        .iter()
        .find(|p| !partitions.contains_key(p.as_str()))
    {
        return Err(format!(
            "memory store {:?} is placed on partition {p:?}, which the map doesn't list",
            m.store
        ));
    }
    Ok(())
}

/// Checks that a node at `old` may take `new` (valid) from a peer, whatever happened in the
/// versions between them: the same cluster and a newer version, nothing more. The change
/// rules ([`validate_change`]) hold one step at a time, not across a jump: a table dropped
/// in one version and created again with other splits in a later one, or a partition
/// dropped and added back at a lower epoch, would refuse a node that missed both steps,
/// for good (cli692's R1). They're enforced where a map is set (`SetMap`), against the
/// setter's current map; a pushed or pulled map is one that passed them there.
pub(crate) fn validate_catch_up(old: &ClusterMap, new: &ClusterMap) -> Result<(), Refusal> {
    if new.cluster_id != old.cluster_id {
        return Err(format!(
            "the map is for cluster {:?}, but this node is in cluster {:?}",
            new.cluster_id, old.cluster_id
        ));
    }
    // D330: ordered by `(writer_term, map_version)`. A higher term is taken whatever its
    // version: an elected writer's map replaces one the old writer pushed to a minority.
    if (new.writer_term, new.map_version) <= (old.writer_term, old.map_version) {
        return Err(if new.writer_term < old.writer_term {
            format!(
                "the map is at writer term {}, below this node's {}: it's from a writer that \
                 has since been replaced (D330)",
                new.writer_term, old.writer_term
            )
        } else {
            format!(
                "map_version {} isn't newer than this node's {}",
                new.map_version, old.map_version
            )
        });
    }
    validate_pending_failovers(old, new)
}

/// How many done or abandoned failover events a map keeps (D330 §6); pending ones are
/// kept besides, however many.
pub(crate) const FAILOVER_EVENTS: usize = 16;

/// The most bytes of in-doubt xids an event or a lease part carries (simp724 on the D330
/// PR 2 plan's F7); the count stays exact.
pub(crate) const IN_DOUBT_BYTES: usize = 4096;

/// The features `map` adopted that `build` (a node's [`super::status::build_features`])
/// lacks: a node with any refuses the map, at start or when it takes one.
pub(crate) fn lacked_adopted(map: &ClusterMap, build: &[String]) -> Vec<String> {
    map.adopted_features
        .iter()
        .filter(|f| !build.contains(f))
        .cloned()
        .collect()
}

/// The refusal for a node whose build lacks `lacked`, features the cluster adopted.
pub(crate) fn below_adopted(lacked: &[String]) -> String {
    format!(
        "this node's build lacks {lacked:?}, which the cluster adopted \
         (ClusterMap.adopted_features): every node of the cluster has run a build with them, \
         and running one below them is unsupported. Start this node on a build that has them"
    )
}

/// Whether `m` uses any of D336's fields (#2148): the failover events' tail fields, and PR
/// 4's `replay_tails`, `Partition.replay_tail` and `failover_rejoin`. What needs
/// `tail_replay` on every node.
pub(crate) fn uses_tail_replay(m: &ClusterMap) -> bool {
    m.replay_tails
        || m.failover_rejoin
        || m.partitions.iter().any(|p| p.replay_tail.is_some())
        || m.failovers.iter().any(|e| {
            !e.fork_token.is_empty()
                || e.tail_state() != crate::serve::proto::TailState::Unspecified
                || e.from_history_epoch != 0
                || e.from_epoch != 0
                || e.replayed_through != 0
        })
}

/// D336 PR 4: whether the map's writer replays partition `p`'s old owners' tails on its own:
/// its `replay_tail`, else the map's `replay_tails`.
pub(crate) fn replays_tails(m: &ClusterMap, p: &crate::serve::proto::Partition) -> bool {
    p.replay_tail.unwrap_or(m.replay_tails)
}

/// Whether `m` uses any of D330's failover fields: what needs `writer_terms` on every node.
pub(crate) fn uses_failover(m: &ClusterMap) -> bool {
    m.failover
        || !m.failovers.is_empty()
        || m.partitions.iter().any(|p| {
            p.failover() != crate::serve::proto::FailoverMode::Unspecified || p.failover_count > 0
        })
}

/// D330's failover fields in one map: at most [`FAILOVER_EVENTS`] finished events, at most
/// one pending promote per partition and copy epoch, and in-doubt lists within
/// [`IN_DOUBT_BYTES`]. (`failover_rejoin`, D330's reserved flag, is D336 PR 4's rejoin after
/// the tail: allowed, gated on `tail_replay` like the tail's other fields.)
fn validate_failover_fields(map: &ClusterMap) -> Result<(), Refusal> {
    use crate::serve::proto::{FailoverKind as K, FailoverState as S};
    let finished = map
        .failovers
        .iter()
        .filter(|e| !super::promote::pinned(map, e))
        .count();
    if finished > FAILOVER_EVENTS {
        return Err(format!(
            "the map records {finished} finished failovers: it keeps the last \
             {FAILOVER_EVENTS}"
        ));
    }
    let mut pending = HashSet::new();
    for e in &map.failovers {
        let bytes: usize = e.in_doubt_xids.iter().map(String::len).sum();
        if bytes > IN_DOUBT_BYTES || (e.in_doubt_xids.len() as u64) > e.in_doubt_count {
            return Err(format!(
                "a failover event of partition {:?} lists {} in-doubt xids ({bytes} bytes) \
                 for a count of {}: at most {IN_DOUBT_BYTES} bytes, and no more than the count",
                e.partition,
                e.in_doubt_xids.len(),
                e.in_doubt_count
            ));
        }
        // D335 PR 3a: a promote's claim about acknowledged writes is a partition's, made
        // under `replica_acks`, and names where a loss begins only for a loss.
        {
            use crate::serve::proto::FailoverCoverage as C;
            let claims = e.coverage() != C::Unspecified || e.replica_acks > 0;
            if claims && e.kind() != K::Partition {
                return Err(format!(
                    "a failover event of kind {:?} can't carry replica_acks or a coverage",
                    e.kind()
                ));
            }
            if e.coverage() != C::Unspecified && e.replica_acks == 0 {
                return Err(format!(
                    "a failover event of partition {:?} claims coverage {:?} with replica_acks 0",
                    e.partition,
                    e.coverage()
                ));
            }
            if e.lost_from.is_some() && !matches!(e.coverage(), C::NotCovered | C::ForcedLoss) {
                return Err(format!(
                    "a failover event of partition {:?} names lost_from with coverage {:?}: \
                     only NOT_COVERED or FORCED_LOSS loses writes",
                    e.partition,
                    e.coverage()
                ));
            }
        }
        match (e.kind(), e.state()) {
            (K::Partition, S::Pending) => {
                if !pending.insert((e.partition.as_str(), e.to_epoch)) {
                    return Err(format!(
                        "two pending failovers of partition {:?} to epoch {}",
                        e.partition, e.to_epoch
                    ));
                }
            }
            (K::Partition, S::Done | S::Abandoned) | (K::Writer, S::Done) => {}
            (k, st) => {
                return Err(format!(
                    "a failover event of kind {k:?} can't be in state {st:?}"
                ));
            }
        }
    }
    Ok(())
}

/// The pending promotes of `old` still live (their partition's epoch below their
/// `to_epoch`) must reach `new` unchanged, finished or abandoned, never dropped or altered
/// (simp724's S2 follow-ups on the D330 PR 2 plan): their `to_epoch` is the floor every
/// later promote of the partition stamps above, so a copy a half-done promote stamped is
/// never taken for a new history. Finished means the map gives the partition the event's
/// node at its `to_epoch`; abandoned, that a later promote of it is recorded above it.
fn validate_pending_failovers(old: &ClusterMap, new: &ClusterMap) -> Result<(), Refusal> {
    use crate::serve::proto::{FailoverKind as K, FailoverState as S};
    let epoch_of = |m: &ClusterMap, id: &str| {
        m.partitions
            .iter()
            .find(|p| p.id == id)
            .map(|p| (p.node.clone(), p.epoch))
    };
    for e in old.failovers.iter().filter(|e| {
        e.kind() == K::Partition
            && e.state() == S::Pending
            && epoch_of(old, &e.partition).is_some_and(|(_, ep)| ep < e.to_epoch)
    }) {
        // A map that takes P past the pending epoch keeps its floor, so it may drop or close
        // the event (a restore stamps above every recorded promote's epoch).
        if epoch_of(new, &e.partition).is_some_and(|(_, ep)| ep > e.to_epoch) {
            continue;
        }
        let now = new.failovers.iter().find(|n| {
            n.kind() == K::Partition && n.partition == e.partition && n.to_epoch == e.to_epoch
        });
        let same = |n: &crate::serve::proto::FailoverEvent| {
            let mut a = n.clone();
            a.state = e.state;
            // D336: the map that finishes a promote records its old owner's tail in its
            // event (the fork token and the old file's epochs), so those may be set then.
            if n.state() == S::Done {
                a.fork_token = e.fork_token.clone();
                a.tail_state = e.tail_state;
                a.from_history_epoch = e.from_history_epoch;
                a.from_epoch = e.from_epoch;
            }
            a == *e
        };
        let ok = match now {
            None => false,
            Some(n) if !same(n) => false,
            Some(n) => match n.state() {
                S::Pending => true,
                S::Done => epoch_of(new, &e.partition) == Some((e.to.clone(), e.to_epoch)),
                // Abandoned: a later promote of P recorded above it, or (#2070, simp724) P
                // kept by the owner it would have replaced, at its epoch, which came back
                // and serves. Either way the event stays, pinned, and keeps its floor.
                S::Abandoned => {
                    new.failovers.iter().any(|l| {
                        l.kind() == K::Partition
                            && l.partition == e.partition
                            && l.to_epoch > e.to_epoch
                    }) || epoch_of(new, &e.partition) == epoch_of(old, &e.partition)
                        && epoch_of(old, &e.partition).is_some_and(|(node, _)| node == e.from)
                }
                S::Unspecified => false,
            },
        };
        if !ok {
            return Err(format!(
                "the map drops or changes the pending failover of partition {:?} to node {:?} \
                 at epoch {}: keep `failovers` as `phdb cluster get-map` shows them (a promote \
                 may have stamped a copy at that epoch, D330)",
                e.partition, e.to, e.to_epoch
            ));
        }
        // No other move takes P to an epoch at or below the pending one's: a copy stamped
        // there would pass for the new history. Only the promote's own map gives P that
        // epoch (finished, above).
        let finished = now.is_some_and(|n| n.state() == S::Done);
        let (old_at, new_at) = (
            epoch_of(old, &e.partition).map(|(_, ep)| ep),
            epoch_of(new, &e.partition).map(|(_, ep)| ep),
        );
        if !finished
            && let Some(at) = new_at
            && Some(at) != old_at
            && at <= e.to_epoch
        {
            return Err(format!(
                "partition {:?} has a promote to node {:?} pending at epoch {}: a move must take \
                 it above that epoch, or finish the promote first (phdb cluster promote {} --to \
                 {}) (D330)",
                e.partition, e.to, e.to_epoch, e.partition, e.to
            ));
        }
    }
    // The floor binds every epoch change of P (#2070, simp724): a promote's `to_epoch`, in
    // any state, may have a copy stamped at it, so no map gives P that epoch or one below
    // it except that promote finishing. A hand-over, a relocation or a move takes
    // `max(epoch, floor) + 1` ([`super::promote::next_epoch`]).
    for p in &new.partitions {
        let Some((_, was)) = epoch_of(old, &p.id) else {
            continue;
        };
        let floor = super::promote::promote_floor(old, &p.id);
        if p.epoch == was || p.epoch > floor {
            continue;
        }
        let finishing = new.failovers.iter().any(|e| {
            e.kind() == K::Partition
                && e.partition == p.id
                && e.state() == S::Done
                && e.to == p.node
                && e.to_epoch == p.epoch
        });
        if !finishing {
            return Err(format!(
                "partition {:?} goes to epoch {}, at or below epoch {floor}, which a promote of \
                 it recorded: a copy may be stamped there. Take it to epoch {} (D330, #2070)",
                p.id,
                p.epoch,
                was.max(floor) + 1
            ));
        }
    }
    Ok(())
}

/// Whether `a` sorts after `b`: `(writer_term, map_version)` (D330).
pub(crate) fn newer(a: &ClusterMap, b: &ClusterMap) -> bool {
    (a.writer_term, a.map_version) > (b.writer_term, b.map_version)
}

/// Checks that `new` may replace `old` (both valid) as one step, where a map is set: the
/// same cluster, a newer version, and only the changes D317 §1 allows. Placements are fixed
/// once written (re-splitting a range that holds data needs range moves, #1499); a
/// partition moves only with a higher epoch.
pub(crate) fn validate_change(old: &ClusterMap, new: &ClusterMap) -> Result<(), Refusal> {
    validate_catch_up(old, new)?;
    let new_tables: HashMap<&str, _> = new.tables.iter().map(|t| (t.name.as_str(), t)).collect();
    let mut used = HashSet::new();
    for t in &old.tables {
        let Some(n) = new_tables.get(t.name.as_str()) else {
            // Dropping a table is a schema change (ticket 5); its partitions stay.
            continue;
        };
        let keys = |t: &crate::serve::proto::TablePlacement| -> Vec<Vec<u8>> {
            t.splits
                .iter()
                .map(|k| split_key_bytes(k).unwrap_or_default())
                .collect()
        };
        if keys(t) != keys(n) || t.partitions != n.partitions {
            // D331: the one change a placement takes, a move's hand-over.
            let handover = new.moves.iter().find(|m| {
                !node_move(m)
                    && m.table == t.name
                    && phase(m) == MovePhase::HandedOver
                    && old
                        .moves
                        .iter()
                        .any(|o| o.id == m.id && phase(o) == MovePhase::HandingOver)
            });
            let expected = handover.and_then(|m| {
                let (start, end) = move_range(m).ok()?;
                Some(handed_over(t, &start, end.as_deref(), &m.to))
            });
            if !expected.is_some_and(|e| keys(&e) == keys(n) && e.partitions == n.partitions) {
                return Err(format!(
                    "table {:?}'s split keys or partitions changed: a placement is fixed once \
                     written, except by a range move's hand-over (D331), which gives exactly \
                     the move's range to its target",
                    t.name
                ));
            }
        }
        if t.group != n.group {
            return Err(format!("table {:?}'s co-location group changed", t.name));
        }
        // D317 ticket 5: a table's incarnation and its families are fixed; families may only
        // be added (options are fixed at creation).
        if t.created != n.created {
            return Err(format!(
                "table {:?}'s created version changed: drop the table, then create it again",
                t.name
            ));
        }
        for f in &t.families {
            match n.families.iter().find(|g| g.name == f.name) {
                None => {
                    return Err(format!(
                        "table {:?}'s family {:?} went away: families are only added",
                        t.name, f.name
                    ));
                }
                Some(g) if g != f => {
                    return Err(format!(
                        "table {:?}'s family {:?} changed: a family's options are fixed at creation",
                        t.name, f.name
                    ));
                }
                Some(_) => {}
            }
        }
        used.extend(t.partitions.iter().map(String::as_str));
    }
    // The memory placement is fixed once written, as a table's is (#1915): its namespaces'
    // memories and index entries are in its partitions' stores.
    if let Some(m) = &old.memory {
        // Split keys compare as bytes: `text` and `raw` forms of one key are the same key.
        let same = |n: &crate::serve::proto::MemoryPlacement| {
            let keys = |p: &crate::serve::proto::MemoryPlacement| -> Vec<Vec<u8>> {
                p.splits
                    .iter()
                    .map(|k| split_key_bytes(k).unwrap_or_default())
                    .collect()
            };
            n.store == m.store && n.partitions == m.partitions && keys(n) == keys(m)
        };
        if !new.memory.as_ref().is_some_and(same) {
            return Err(format!(
                "memory store {:?}'s placement changed or went away: it's fixed once written \
                 (moving namespaces is later work, #1499)",
                m.store
            ));
        }
        used.extend(m.partitions.iter().map(String::as_str));
    }
    // An index's placement is fixed once written, as a table's is (#1722): its partitions
    // hold whole indexes of their ranges. Dropping it (`DropTable` of its name) is a schema
    // change.
    let new_indexes: HashMap<&str, _> = new.indexes.iter().map(|i| (i.name.as_str(), i)).collect();
    for i in &old.indexes {
        let Some(n) = new_indexes.get(i.name.as_str()) else {
            continue;
        };
        let keys = |p: &crate::serve::proto::IndexPlacement| -> Vec<Vec<u8>> {
            p.splits
                .iter()
                .map(|k| split_key_bytes(k).unwrap_or_default())
                .collect()
        };
        if i.kind != n.kind
            || i.follows != n.follows
            || keys(i) != keys(n)
            || i.partitions != n.partitions
            || i.created != n.created
        {
            return Err(format!(
                "index {:?}'s placement or options changed: an index is fixed once written \
                 (drop it, then create it again)",
                i.name
            ));
        }
        used.extend(i.partitions.iter().map(String::as_str));
    }
    validate_move_steps(old, new)?;
    validate_tail_holds(old, new)?;
    validate_tail_events(old, new)?;
    let new_partitions: HashMap<&str, _> =
        new.partitions.iter().map(|p| (p.id.as_str(), p)).collect();
    for p in &old.partitions {
        if !new_partitions.contains_key(p.id.as_str()) && used.contains(p.id.as_str()) {
            return Err(format!(
                "partition {:?} holds a table, index or memory placement and can't be dropped",
                p.id
            ));
        }
    }
    validate_epochs(old, new)
}

/// D330's pending promote of partition `p` in `map`, if one is live: a PARTITION event
/// still PENDING whose `to_epoch` is above the partition's epoch.
fn pending_promote<'m>(
    map: &'m ClusterMap,
    p: &str,
) -> Option<&'m crate::serve::proto::FailoverEvent> {
    use crate::serve::proto::{FailoverKind, FailoverState};
    let epoch = map.partitions.iter().find(|q| q.id == p)?.epoch;
    map.failovers.iter().find(|e| {
        e.kind() == FailoverKind::Partition
            && e.partition == p
            && e.state() == FailoverState::Pending
            && e.to_epoch > epoch
    })
}

/// D331: each move takes one step per map. A forced map (a recovery) skips these steps,
/// so it may drop a move at any phase, HANDED_OVER included (cli692's N2): the table layer
/// it carries says who holds the range then, and `validate` still holds it to a range its
/// holder holds. One appears at COPYING; one kept keeps its
/// range, partitions and kind and stays in its phase or goes to the next; one goes away
/// before HANDED_OVER (an abort) or from CLEANING (done), never in HANDED_OVER. The step to
/// HANDED_OVER names this map as the hand-over and raises the source's epoch (by one, or past a promote's floor: [`super::promote::next_epoch`]), on
/// the same node (S1).
/// D336 (#2148), the owner's Q4: a partition with an old owner's tail PENDING keeps its
/// node, history and ranges until the tail is replayed or discarded (simp724's P1 on #2239:
/// the replay writes P's rows where they are now). Its epoch is raised only by a promote's
/// own map (the event that map finishes is its); a relocate, a restore, and the hand-over
/// of a range move naming P (as its source or its target) are refused. No move naming P
/// starts either ([`validate_move_steps`]).
fn validate_tail_holds(old: &ClusterMap, new: &ClusterMap) -> Result<(), Refusal> {
    use crate::serve::proto::{FailoverKind as K, FailoverState as St};
    for o in &old.partitions {
        let Some(e) = pending_tail(old, &o.id) else {
            continue;
        };
        let refused = |what: &str| {
            format!(
                "partition {:?} has an old owner's tail pending (node {:?}'s, from its failover \
                 to node {:?} at epoch {}): {what} until the tail is replayed or discarded",
                o.id, e.from, e.to, e.to_epoch
            )
        };
        // A hand-over naming P moves rows into or out of it under the replay.
        if new.moves.iter().any(|m| {
            !node_move(m)
                && (m.from == o.id || m.to == o.id)
                && phase(m) == MovePhase::HandedOver
                && old
                    .moves
                    .iter()
                    .any(|q| q.id == m.id && phase(q) == MovePhase::HandingOver)
        }) {
            return Err(refused("no range move naming it hands over"));
        }
        let Some(n) = new.partitions.iter().find(|p| p.id == o.id) else {
            continue;
        };
        // Amendment 2's M1: nothing places P on the old node while its tail is pending, as
        // owner or replica: an install there would move the kept file aside.
        for t in new.failovers.iter().filter(|t| {
            t.partition == o.id && t.tail_state() == crate::serve::proto::TailState::Pending
        }) {
            if n.node == t.from || n.replicas.contains(&t.from) {
                return Err(format!(
                    "partition {:?} has an old owner's tail pending on node {:?} (its failover \
                     to node {:?} at epoch {}): the map can't place it on that node, as owner \
                     or replica, until the tail is replayed or discarded",
                    o.id, t.from, t.to, t.to_epoch
                ));
            }
        }
        if n.epoch == o.epoch && n.node == o.node {
            continue;
        }
        let promote = new.failovers.iter().any(|f| {
            f.kind() == K::Partition
                && f.partition == o.id
                && f.to == n.node
                && f.to_epoch == n.epoch
                && f.state() == St::Done
                && old.failovers.iter().any(|g| {
                    g.partition == f.partition
                        && g.to == f.to
                        && g.to_epoch == f.to_epoch
                        && g.state() == St::Pending
                })
        });
        if !promote {
            return Err(refused("it keeps its node and history"));
        }
    }
    Ok(())
}

/// D336 (cli692's S1 on #2239): an old owner's recorded tail is the map writer's, as its term
/// is, so no map loses or rewrites one. Matched by partition, node and `to_epoch`:
/// - a PENDING tail's event stays, with its fork token and the old file's epochs; its state
///   only leaves PENDING, for DONE or DISCARDED (a replay, a discard or the cap of 4), when
///   its token may be cleared;
/// - a tail out of PENDING never changes again (its event may go, past the ring);
/// - a new event carries no tail: only the map that finishes a pending promote records one
///   ([`validate_failover_fields`]' finishing map).
fn validate_tail_events(old: &ClusterMap, new: &ClusterMap) -> Result<(), Refusal> {
    use crate::serve::proto::TailState as T;
    let key = |e: &crate::serve::proto::FailoverEvent| {
        (e.kind, e.partition.clone(), e.to.clone(), e.to_epoch)
    };
    let tailless = |e: &crate::serve::proto::FailoverEvent| {
        e.tail_state() == T::Unspecified
            && e.replayed_through == 0
            && e.fork_token.is_empty()
            && e.from_history_epoch == 0
            && e.from_epoch == 0
    };
    for e in &old.failovers {
        let now = new.failovers.iter().find(|n| key(n) == key(e));
        if e.tail_state() == T::Pending
            && let Some(n) = now
            && n.tail_state() == T::Done
            && n.replayed_through == 0
        {
            return Err(format!(
                "the map sets partition {:?}'s old owner's tail (its failover to node {:?} at \
                 epoch {}) DONE without a replay's mark (replayed_through): only a replay sets \
                 it DONE (phdb cluster replay-tail {}); give it up with replay-tail --discard",
                e.partition, e.to, e.to_epoch, e.partition
            ));
        }
        let ok = match (e.tail_state(), now) {
            (T::Unspecified, _) => true,
            (T::Pending, None) => false,
            (T::Pending, Some(n)) => {
                n.from_history_epoch == e.from_history_epoch
                    && n.from_epoch == e.from_epoch
                    && match n.tail_state() {
                        T::Pending => n.fork_token == e.fork_token && n.replayed_through == 0,
                        // DONE only with the replay's mark (D336 PR 3a): the writer sets it
                        // from the owner's report, so no hand-made map claims a replay.
                        T::Done => {
                            (n.fork_token.is_empty() || n.fork_token == e.fork_token)
                                && n.replayed_through != 0
                        }
                        T::Discarded => {
                            (n.fork_token.is_empty() || n.fork_token == e.fork_token)
                                && n.replayed_through == 0
                        }
                        _ => false,
                    }
            }
            (_, None) => true,
            (_, Some(n)) => {
                n.tail_state == e.tail_state
                    && n.replayed_through == e.replayed_through
                    && n.fork_token == e.fork_token
                    && n.from_history_epoch == e.from_history_epoch
                    && n.from_epoch == e.from_epoch
            }
        };
        if !ok {
            return Err(format!(
                "the map drops or rewrites partition {:?}'s old owner's tail (its failover to \
                 node {:?} at epoch {}): a tail is the map's writer's to keep; it only leaves \
                 PENDING, by a replay or a discard",
                e.partition, e.to, e.to_epoch
            ));
        }
    }
    for n in &new.failovers {
        if !tailless(n) && !old.failovers.iter().any(|e| key(e) == key(n)) {
            return Err(format!(
                "a new failover event of partition {:?} carries an old owner's tail: only the \
                 map that finishes a pending promote records one",
                n.partition
            ));
        }
    }
    Ok(())
}

/// The oldest failover event of `partition` in `m` whose old owner's tail is PENDING (D336).
pub(crate) fn pending_tail<'a>(
    m: &'a ClusterMap,
    partition: &str,
) -> Option<&'a crate::serve::proto::FailoverEvent> {
    m.failovers.iter().find(|e| {
        e.partition == partition && e.tail_state() == crate::serve::proto::TailState::Pending
    })
}

fn validate_move_steps(old: &ClusterMap, new: &ClusterMap) -> Result<(), Refusal> {
    let before: HashMap<&str, &RangeMove> = old.moves.iter().map(|m| (m.id.as_str(), m)).collect();
    let after: HashSet<&str> = new.moves.iter().map(|m| m.id.as_str()).collect();
    for o in &old.moves {
        if !after.contains(o.id.as_str()) && phase(o) == MovePhase::HandedOver {
            return Err(format!(
                "move {:?} is past its commit point (HANDED_OVER): it goes on to CLEANING, \
                 and can't be removed",
                o.id
            ));
        }
    }
    for m in &new.moves {
        let id = &m.id;
        let Some(o) = before.get(id.as_str()) else {
            if phase(m) != MovePhase::Copying {
                return Err(format!("move {id:?} must start at COPYING"));
            }
            // Not while a promote of its source or target is pending (cli692's N1 on PR 2):
            // the promote's map moves the partition to another node and epoch under the
            // copy, and the move's hand-over raises the same epoch.
            // A NODE move's `to` is a node, not a partition.
            let parts = if node_move(m) { 1 } else { 2 };
            for p in [&m.from, &m.to].into_iter().take(parts) {
                if let Some(e) = pending_promote(new, p) {
                    return Err(format!(
                        "move {id:?} can't start while partition {p:?} has a pending promote \
                         (to node {:?} at epoch {}): finish or abandon it first",
                        e.to, e.to_epoch
                    ));
                }
                // Nor while an old owner's tail of it is pending (D336, the owner's Q4): the
                // replay writes P's rows where the map has them now.
                if let Some(e) = pending_tail(new, p) {
                    return Err(format!(
                        "move {id:?} can't start while partition {p:?} has an old owner's tail \
                         pending (node {:?}'s, from its failover to node {:?} at epoch {}): \
                         replay it or discard it first",
                        e.from, e.to, e.to_epoch
                    ));
                }
            }
            continue;
        };
        if (o.kind, &o.table, &o.from, &o.to, o.from_epoch)
            != (m.kind, &m.table, &m.from, &m.to, m.from_epoch)
            || move_range(o)? != move_range(m)?
        {
            return Err(format!(
                "move {id:?}'s table, range, partitions or kind changed: a move keeps them"
            ));
        }
        // D331 PR 5: an abort goes to ABORTING from before the commit point, and an aborting
        // move stays so until it's removed. ABORTING is out of the phases' order, so this
        // comes before the step by number.
        match (phase(o), phase(m)) {
            (MovePhase::Aborting, MovePhase::Aborting) => continue,
            (MovePhase::Aborting, p) => {
                return Err(format!(
                    "move {id:?} is aborting: it can't go on to {p:?}, only stay ABORTING \
                     until it's removed"
                ));
            }
            (p, MovePhase::Aborting) if !before_commit(p) => {
                return Err(format!(
                    "move {id:?} is at {p:?}: only a move before its commit point (COPYING, \
                     CATCHING_UP or HANDING_OVER) can abort"
                ));
            }
            (_, MovePhase::Aborting) => continue,
            _ => {}
        }
        let (was, now) = (phase(o) as i32, phase(m) as i32);
        // A NODE move has no CATCHING_UP: it goes from COPYING to HANDING_OVER (D332 PR 2).
        let skip =
            node_move(m) && phase(o) == MovePhase::Copying && phase(m) == MovePhase::HandingOver;
        if now != was && now != was + 1 && !skip {
            return Err(format!(
                "move {id:?} went from phase {:?} to {:?}: a move goes forward one phase per map",
                phase(o),
                phase(m)
            ));
        }
        if phase(m) == MovePhase::HandedOver && phase(o) == MovePhase::HandingOver {
            if (m.handed_over_term, m.handed_over_version) != (new.writer_term, new.map_version) {
                return Err(format!(
                    "move {id:?}'s hand-over map must be this map (term {}, version {})",
                    new.writer_term, new.map_version
                ));
            }
            // Nor the commit point while a promote of its source or target is pending
            // (cli692's Q1 on #2209): a promote begun before it would resume after it with
            // a copy that stopped following at the promote's first map, never checked
            // against the range (`promote::target_copy_holds` checks only a copy still a
            // replica). Refused, the move waits at HANDING_OVER, bounded (#2160), or the
            // promote's epoch aborts it.
            let parts = if node_move(m) { 1 } else { 2 };
            for p in [&m.from, &m.to].into_iter().take(parts) {
                if let Some(e) = pending_promote(new, p) {
                    return Err(format!(
                        "move {id:?} can't commit its hand-over while partition {p:?} has a \
                         pending promote (to node {:?} at epoch {}): finish or abandon it first",
                        e.to, e.to_epoch
                    ));
                }
            }
            // A NODE move's commit point is P's relocation (D332 PR 2): to `to`, at its next
            // epoch past any promote's floor, from the epoch it started at.
            if node_move(m) {
                let of = |map: &ClusterMap| {
                    map.partitions
                        .iter()
                        .find(|p| p.id == m.from)
                        .map(|p| (p.node.clone(), p.epoch))
                };
                let floor = super::promote::promote_floor(old, &m.from);
                match (of(old), of(new)) {
                    (Some((a, e)), Some((b, f)))
                        if a != m.to && e == m.from_epoch && b == m.to && f == e.max(floor) + 1 => {
                    }
                    _ => {
                        return Err(format!(
                            "move {id:?}'s HANDED_OVER map relocates partition {:?} from epoch \
                             {} to node {:?} at its next epoch (D332 PR 2)",
                            m.from, m.from_epoch, m.to
                        ));
                    }
                }
                continue;
            }
            let epoch = |map: &ClusterMap| {
                map.partitions
                    .iter()
                    .find(|p| p.id == m.from)
                    .map(|p| (p.node.clone(), p.epoch))
            };
            // By one, or past the epoch a promote of it recorded (#2070, simp724): never onto
            // a copy an abandoned promote stamped.
            let floor = super::promote::promote_floor(old, &m.from);
            match (epoch(old), epoch(new)) {
                (Some((a, e)), Some((b, f))) if a == b && f == e.max(floor) + 1 => {}
                _ => {
                    return Err(format!(
                        "move {id:?}'s hand-over raises its source {:?}'s epoch to one above \
                         both its epoch and every epoch a promote of it recorded, on the same \
                         node (D331's S1, #2070)",
                        m.from
                    ));
                }
            }
        } else if (o.handed_over_term, o.handed_over_version)
            != (m.handed_over_term, m.handed_over_version)
        {
            return Err(format!("move {id:?}'s hand-over map changed"));
        }
    }
    Ok(())
}

/// Whether `a` and `b` list the same node ids (in any order).
pub(crate) fn same_nodes(a: &ClusterMap, b: &ClusterMap) -> bool {
    fn ids(m: &ClusterMap) -> std::collections::BTreeSet<&str> {
        m.nodes.iter().map(|n| n.id.as_str()).collect()
    }
    ids(a) == ids(b)
}

/// A map set through the writer that changes the cluster's nodes may not also move a
/// partition or raise its epoch (D317 rule 3, as amended for #1760): a partition's owner
/// changes only in a map with the same nodes as the one before it, so a majority of those
/// nodes confirms one owner at a time. The refusal, naming the first such partition, or
/// `None`. Forced maps aren't held to it (a recovery's), nor maps a peer pushes.
pub(crate) fn moves_with_node_change(old: &ClusterMap, new: &ClusterMap) -> Option<String> {
    if same_nodes(old, new) {
        return None;
    }
    let old_parts: HashMap<&str, _> = old.partitions.iter().map(|p| (p.id.as_str(), p)).collect();
    let moved = new.partitions.iter().find(|p| {
        old_parts
            .get(p.id.as_str())
            .is_some_and(|o| o.node != p.node || o.epoch != p.epoch)
    })?;
    Some(format!(
        "a map that changes the cluster's nodes can't also move or re-epoch a partition \
         (partition {:?}): set the node change, then the move, as two maps (D317 rule 3: a \
         majority of one set of nodes confirms a partition's owner)",
        moved.id
    ))
}

/// Checks each partition `old` and `new` both have: its epoch never goes back, and it moves
/// to another node only with a higher epoch (D317 §2). So no epoch, and no history begun at
/// one (ticket 6), is used twice. Part of [`validate_change`]; a forced map (amendment 1)
/// passes it too, against the receiving node's map, and `phdb cluster set-map --force`
/// against every node's it reaches.
pub(crate) fn validate_epochs(old: &ClusterMap, new: &ClusterMap) -> Result<(), Refusal> {
    let new_partitions: HashMap<&str, _> =
        new.partitions.iter().map(|p| (p.id.as_str(), p)).collect();
    for p in &old.partitions {
        let Some(n) = new_partitions.get(p.id.as_str()) else {
            continue;
        };
        if n.epoch < p.epoch {
            return Err(format!(
                "partition {:?}'s epoch went back from {} to {}",
                p.id, p.epoch, n.epoch
            ));
        }
        if n.node != p.node && n.epoch == p.epoch {
            return Err(format!(
                "partition {:?} moved from node {:?} to {:?} without a new epoch \
                 (relocate it: D317 §2)",
                p.id, p.node, n.node
            ));
        }
    }
    Ok(())
}

/// `new`, a map being set over `old`, with each partition's `history_epoch` derived (D317
/// ticket 6): the one place it's decided, so a map built by hand or from an older one can't
/// carry a history across a relocation that broke it.
/// - **An epoch kept:** `old`'s, whatever `new` says.
/// - **An epoch raised:** the new epoch (a promotion or a restore starts another history),
///   unless `copies` names the partition (`relocate --copy`): then `old`'s, since its files
///   were copied whole. A copy must move to another node at exactly `old`'s next epoch
///   ([`super::promote::next_epoch`]).
/// - **A new partition:** its epoch. So a first map, derived over an empty `old`, starts
///   every history at its epoch.
///
/// Run after [`validate_change`] has passed the step, or, for a forced map, after
/// [`validate_epochs`].
pub(crate) fn with_history(
    old: &ClusterMap,
    new: &ClusterMap,
    copies: &[String],
) -> Result<ClusterMap, Refusal> {
    let before: HashMap<&str, _> = old.partitions.iter().map(|p| (p.id.as_str(), p)).collect();
    for c in copies {
        let moved = new.partitions.iter().find(|p| &p.id == c);
        match (before.get(c.as_str()), moved) {
            (Some(o), Some(n))
                if n.epoch == o.epoch.max(super::promote::promote_floor(old, c)) + 1
                    && n.node != o.node => {}
            _ => {
                return Err(format!(
                    "partition {c:?} is marked as copied, but this change doesn't move it to \
                     another node at its next epoch (D330's floor included)"
                ));
            }
        }
    }
    // D331's S1: a hand-over raises its source's epoch with its files in place, open on the
    // same node, so the partition's history goes on.
    let handing: HashSet<&str> = new
        .moves
        .iter()
        .filter(|m| {
            !node_move(m)
                && phase(m) == MovePhase::HandedOver
                && old
                    .moves
                    .iter()
                    .any(|o| o.id == m.id && phase(o) == MovePhase::HandingOver)
        })
        .map(|m| m.from.as_str())
        .collect();
    let mut out = new.clone();
    for p in &mut out.partitions {
        p.history_epoch = match before.get(p.id.as_str()) {
            Some(o) if p.epoch == o.epoch => o.history_epoch,
            Some(o) if copies.contains(&p.id) => o.history_epoch,
            Some(o) if handing.contains(p.id.as_str()) && o.node == p.node => o.history_epoch,
            _ => p.epoch,
        };
    }
    Ok(out)
}

/// The map with each split key in its canonical form: `text` when the bytes are UTF-8,
/// else `raw`. Two maps that say the same thing are equal after it.
pub(crate) fn canonical(map: &ClusterMap) -> ClusterMap {
    let mut m = map.clone();
    let memory = m.memory.iter_mut().flat_map(|p| p.splits.iter_mut());
    let indexes = m.indexes.iter_mut().flat_map(|i| i.splits.iter_mut());
    let moves = m
        .moves
        .iter_mut()
        .flat_map(|r| r.start.iter_mut().chain(r.end.iter_mut()));
    for k in m
        .tables
        .iter_mut()
        .flat_map(|t| t.splits.iter_mut())
        .chain(memory)
        .chain(indexes)
        .chain(moves)
    {
        if let Ok(b) = split_key_bytes(k) {
            k.key = Some(match String::from_utf8(b) {
                Ok(s) => split_key::Key::Text(s),
                Err(e) => split_key::Key::Raw(e.into_bytes().into()),
            });
        }
    }
    m
}

/// The map's canonical JSON: the map file's contents, `Cluster.GetMap`'s HTTP answer, and
/// what an equal-version comparison compares (cli692's M3).
pub(crate) fn canonical_json(map: &ClusterMap) -> String {
    let mut s = serde_json::to_string_pretty(&canonical(map)).expect("a map serializes");
    s.push('\n');
    s
}

/// Reads a map file's JSON (either split-key form).
pub(crate) fn parse_json(json: &str) -> Result<ClusterMap, Refusal> {
    serde_json::from_str(json).map_err(|e| format!("not a cluster map: {e}"))
}

/// Whether `address` (`host:port`) resolves only to loopback addresses.
pub(crate) fn loopback(address: &str) -> bool {
    match address.to_socket_addrs() {
        Ok(addrs) => {
            let addrs: Vec<_> = addrs.collect();
            !addrs.is_empty() && addrs.iter().all(|a| a.ip().is_loopback())
        }
        Err(_) => false,
    }
}

/// D335 PR 3b: the replicas a failover of `p` counts: its replicas, then those leaving
/// under a two-step change.
pub(crate) fn failover_replicas(p: &super::proto::Partition) -> impl Iterator<Item = &String> {
    p.replicas.iter().chain(&p.replicas_leaving)
}

/// D335 PR 3b: whether node `id` holds a replica copy of `p`: one of its replicas, or one
/// leaving (its copy stays open, and followed, until the writer drops it).
pub(crate) fn holds_copy(p: &super::proto::Partition, id: &str) -> bool {
    failover_replicas(p).any(|r| r == id)
}

/// D335 PR 3b: the `replica_acks` a failover of `p` uses: the old value while a raise
/// settles (`replica_acks_failover`), else the map's.
pub(crate) fn failover_acks(p: &super::proto::Partition) -> u32 {
    p.replica_acks_failover.unwrap_or(p.replica_acks)
}

/// D335 PR 3c: the `replica_acks` that a failover of `p` guarantees: the lower of the map's
/// and a settling raise's old one, so a partition mid-way through a raise counts at its old k.
pub(crate) fn cover(p: &super::proto::Partition) -> u32 {
    p.replica_acks.min(failover_acks(p))
}

/// D335 PR 3c: how `p` covers what it acknowledges, compared one way as a range move's
/// source and the other as its target, and whether it refuses writes below that many healthy
/// replicas rather than fall back to `ASYNC`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Cover {
    /// As a source: the k its owner answers writes at, the map's `replica_acks`. From a
    /// raise's first step that is the new k (simp724 on #2353), so a source mid-way through a
    /// raise counts at its new k.
    pub(crate) acked: u32,
    /// As a target: the k its failover guarantees ([`cover`]), the old one mid-raise.
    pub(crate) k: u32,
    pub(crate) refuses: bool,
}

impl Cover {
    pub(crate) fn of(p: &super::proto::Partition) -> Self {
        Self {
            acked: p.replica_acks,
            k: cover(p),
            refuses: p.replica_ack_policy() != super::proto::ReplicaAckPolicy::Async,
        }
    }

    /// Whether a range moved from a partition covering as `self` into one covering as `t`
    /// would lose its guarantee (§8b): `t` guarantees fewer replicas than `self` acknowledges
    /// on, or as many under `ASYNC` where `self` refuses. Never when `self` acknowledges on
    /// none.
    pub(crate) fn lost_into(self, t: Self) -> bool {
        self.acked > 0 && (t.k < self.acked || (t.k == self.acked && self.refuses && !t.refuses))
    }
}

/// D335 PR 3c: why a range moved from `s` into `t` would lose its guarantee (§8b), if it
/// would ([`Cover::lost_into`]).
pub(crate) fn less_covered(
    s: &super::proto::Partition,
    t: &super::proto::Partition,
) -> Option<String> {
    let (cs, ct) = (Cover::of(s), Cover::of(t));
    if !cs.lost_into(ct) {
        return None;
    }
    Some(if ct.k < cs.acked {
        format!(
            "partition {:?} covers its writes on {} replica(s) (replica_acks), fewer than \
             {:?}'s {}: the moved range's acknowledged writes would lose that cover",
            t.id, ct.k, s.id, cs.acked
        )
    } else {
        format!(
            "partition {:?} falls back to ASYNC below {} healthy replicas, where {:?} refuses \
             writes: the moved range's writes could be acknowledged uncovered",
            t.id, ct.k, s.id
        )
    })
}

/// D335 PR 3b: whether `p` is mid-way through a two-step change, waiting for its owner to
/// settle before the writer finishes it.
pub(crate) fn settling(p: &super::proto::Partition) -> bool {
    !p.replicas_leaving.is_empty() || p.replica_acks_failover.is_some()
}

/// D335 PR 3b's rule for a change of a partition's replicas or `replica_acks` within one
/// history and epoch: a failover's set (its replicas and those leaving) may only grow and
/// its `replica_acks` only fall, at once. Every write the owner acknowledged is then still
/// on `k` of the replicas a failover counts, so its candidate rule still finds it. A
/// removal, or a raise, takes two steps: the first keeps the old for failover
/// (`replicas_leaving`, `replica_acks_failover`) while the owner acknowledges by the new;
/// the writer takes the second once the owner reports `acks_settled_version` at or past the
/// map's. A new epoch or history (a promote, a move, a restore) starts the partition's
/// count over, so it isn't checked. `Err` names each change and its two-step form.
pub(crate) fn config_transition(current: &ClusterMap, next: &ClusterMap) -> Result<(), String> {
    let mut why = Vec::new();
    for p in &next.partitions {
        let Some(q) = current.partitions.iter().find(|q| q.id == p.id) else {
            continue;
        };
        if (q.epoch, q.history_epoch) != (p.epoch, p.history_epoch) {
            continue;
        }
        // At `replica_acks` 0 a failover claims nothing, so a removal there is safe; a
        // raise from 0 isn't (the writes answered unacknowledged would be claimed covered).
        // A promote takes its copy out of the replicas in the map that records it pending:
        // it already found that copy at M (the candidate rule), so it loses nothing.
        let promoting = super::promote::pending_promote(next, p).map(|e| e.to.clone());
        let gone: Vec<&String> = failover_replicas(q)
            .filter(|r| failover_acks(q) > 0 && !holds_copy(p, r) && promoting.as_ref() != Some(*r))
            .collect();
        if !gone.is_empty() {
            why.push(format!(
                "partition {}: replica {} would leave at once, which a failover counts \
                 (replica_acks {}). Remove it in two steps: list it in replicas_leaving instead; \
                 the map's writer drops it once the owner holds every acknowledged write \
                 without it",
                p.id,
                gone.iter()
                    .map(|r| r.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
                failover_acks(q)
            ));
        }
        if failover_acks(p) > failover_acks(q) {
            why.push(format!(
                "partition {}: replica_acks would rise from {} to {} at once. Raise it in two \
                 steps: set replica_acks_failover to {} with it; the map's writer clears that \
                 once the owner holds every acknowledged write on {} replicas",
                p.id,
                failover_acks(q),
                failover_acks(p),
                failover_acks(q),
                failover_acks(p)
            ));
        }
    }
    if why.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "{}; or pass --force, which makes that first step itself",
            why.join("; ")
        ))
    }
}

/// D335 PR 3b, a forced map (`set-map --force`): an unsafe change is made the first step of
/// its two-step form, never applied at once. Each replica dropped from a partition a failover
/// counts goes into `replicas_leaving`, even one whose node the map drops too (it then never
/// answers, so a failover is covered only if `R − k + 1` of the rest answer at M), and a
/// raise keeps the old `replica_acks` in `replica_acks_failover`. The writer takes the
/// second step once the owner settles. So a forced change never makes a failover claim
/// `COVERED` falsely. Returns what it kept, for the log.
pub(crate) fn force_first_step(current: &ClusterMap, next: &mut ClusterMap) -> Vec<String> {
    let mut kept = Vec::new();
    let snapshot = next.clone();
    let next_ref = &snapshot;
    for p in &mut next.partitions {
        let Some(q) = current.partitions.iter().find(|q| q.id == p.id) else {
            continue;
        };
        if (q.epoch, q.history_epoch) != (p.epoch, p.history_epoch) {
            continue;
        }
        let promoting = super::promote::pending_promote(next_ref, p).map(|e| e.to.clone());
        let gone: Vec<String> = failover_replicas(q)
            .filter(|r| {
                failover_acks(q) > 0
                    && !holds_copy(p, r)
                    && **r != p.node
                    && promoting.as_ref() != Some(*r)
            })
            .cloned()
            .collect();
        for r in gone {
            kept.push(format!("partition {}: replica {r} kept as leaving", p.id));
            p.replicas_leaving.push(r);
        }
        let k = failover_acks(q);
        if failover_acks(p) > k {
            kept.push(format!(
                "partition {}: failover keeps replica_acks {k} until the owner settles",
                p.id
            ));
            p.replica_acks_failover = Some(k);
        }
    }
    kept
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::proto::{Node, Partition, TablePlacement};

    #[test]
    fn a_range_loses_its_cover_into_fewer_replicas_or_async_at_the_same_k() {
        // D335 PR 3c (§8b).
        use crate::serve::proto::ReplicaAckPolicy as Policy;
        let p = |id: &str, k: u32, failover: Option<u32>, policy: Policy| Partition {
            id: id.into(),
            replica_acks: k,
            replica_acks_failover: failover,
            replica_ack_policy: policy as i32,
            ..Partition::default()
        };
        let s = p("s", 2, None, Policy::Refuse);
        assert!(less_covered(&s, &p("t", 2, None, Policy::Unspecified)).is_none());
        assert!(less_covered(&s, &p("t", 3, None, Policy::Async)).is_none());
        assert!(less_covered(&s, &p("t", 1, None, Policy::Refuse)).is_some());
        assert!(less_covered(&s, &p("t", 2, None, Policy::Async)).is_some());
        // A T mid-way through a raise to 2 counts at its old 1.
        assert!(less_covered(&s, &p("t", 2, Some(1), Policy::Refuse)).is_some());
        // An S mid-way through a raise counts at its new k: its owner answers writes at it
        // from the raise's first step (simp724 on #2353).
        assert!(
            less_covered(
                &p("s", 2, Some(1), Policy::Refuse),
                &p("t", 1, None, Policy::Refuse)
            )
            .is_some()
        );
        assert!(
            less_covered(
                &p("s", 2, Some(1), Policy::Refuse),
                &p("t", 2, None, Policy::Refuse)
            )
            .is_none()
        );
        // An ASYNC S loses nothing into an ASYNC T at its k.
        assert!(
            less_covered(
                &p("s", 1, None, Policy::Async),
                &p("t", 1, None, Policy::Async)
            )
            .is_none()
        );
        // An S covering nothing loses nothing.
        assert!(
            less_covered(
                &p("s", 0, None, Policy::Refuse),
                &p("t", 0, None, Policy::Async)
            )
            .is_none()
        );
    }

    fn text(s: &str) -> SplitKey {
        SplitKey {
            key: Some(split_key::Key::Text(s.into())),
        }
    }

    fn raw(b: &[u8]) -> SplitKey {
        SplitKey {
            key: Some(split_key::Key::Raw(b.to_vec().into())),
        }
    }

    /// Two nodes, three partitions; `users` split at "m" over p1 and p2, `orders` and its
    /// index table co-located on p3.
    fn map() -> ClusterMap {
        let node = |id: &str, port: u16| Node {
            weight: Default::default(),
            replication_address: Default::default(),
            id: id.into(),
            address: format!("127.0.0.1:{port}"),
        };
        let part = |id: &str, node: &str| Partition {
            replay_tail: None,
            replica_ack_policy: 0,
            replicas_leaving: Vec::new(),
            replica_acks_failover: None,
            replica_acks: 0,
            moves_history: Default::default(),
            pinned: Default::default(),
            history_epoch: 0,
            id: id.into(),
            node: node.into(),
            epoch: 1,
            memory_bytes: 0,
            replicas: Vec::new(),
            failover: 0,
            failover_count: 0,
        };
        let table =
            |name: &str, group: &str, splits: Vec<SplitKey>, parts: &[&str]| TablePlacement {
                pinned_ranges: Default::default(),
                name: name.into(),
                group: group.into(),
                families: Vec::new(),
                splits,
                partitions: parts.iter().map(|p| (*p).into()).collect(),
                created: 0,
            };
        ClusterMap {
            balance: Default::default(),
            balancer: Default::default(),
            balancer_events: Default::default(),
            replay_tails: false,
            adopted_features: Vec::new(),
            cluster_id: "c1".into(),
            map_version: 1,
            previous_nodes: Vec::new(),
            indexes: Vec::new(),
            memory: None,
            nodes: vec![node("a", 7001), node("b", 7002)],
            partitions: vec![part("p1", "a"), part("p2", "b"), part("p3", "b")],
            tables: vec![
                table("users", "", vec![text("m")], &["p1", "p2"]),
                table("orders", "o", vec![], &["p3"]),
                table("orders_idx", "o", vec![], &["p3"]),
            ],
            writer: String::new(),
            writer_term: 0,
            failover: false,
            failover_rejoin: false,
            failovers: Vec::new(),
            moves: Vec::new(),
        }
    }

    fn refused(r: Result<(), Refusal>, says: &str) {
        let e = r.expect_err("refused");
        assert!(e.contains(says), "{e:?} doesn't say {says:?}");
    }

    #[test]
    fn a_valid_map_passes_and_its_json_round_trips() {
        let m = map();
        validate(&m, true).unwrap();
        let back = parse_json(&canonical_json(&m)).unwrap();
        assert_eq!(back, canonical(&m));
    }

    #[test]
    fn ids_are_file_name_safe() {
        for ok in ["p1", "a", "east_2-b", &"x".repeat(64)] {
            assert!(id_ok(ok), "{ok}");
        }
        for bad in [
            "",
            "P1",
            "../x",
            ".p",
            "-p",
            "p.1",
            "p 1",
            "con:",
            &"x".repeat(65),
        ] {
            assert!(!id_ok(bad), "{bad}");
        }
        let mut m = map();
        m.partitions[0].id = "../x".into();
        refused(validate(&m, true), "partition id");
        let mut m = map();
        m.nodes[0].id = "A".into();
        refused(validate(&m, true), "node id");
    }

    #[test]
    fn references_versions_and_epochs_are_checked() {
        let mut m = map();
        m.partitions[0].node = "zz".into();
        refused(validate(&m, true), "doesn't list");
        let mut m = map();
        m.tables[0].partitions[1] = "p9".into();
        refused(validate(&m, true), "doesn't list");
        let mut m = map();
        m.map_version = 0;
        refused(validate(&m, true), "map_version");
        let mut m = map();
        m.partitions[1].epoch = 0;
        refused(validate(&m, true), "epoch");
        let mut m = map();
        m.nodes.push(m.nodes[0].clone());
        refused(validate(&m, true), "twice");
        let mut m = map();
        m.tables.push(m.tables[0].clone());
        refused(validate(&m, true), "placed twice");
    }

    #[test]
    fn split_keys_are_increasing_and_match_the_partitions() {
        let mut m = map();
        m.tables[0].splits = vec![text("m"), text("c")];
        m.tables[0].partitions.push("p1".into());
        refused(validate(&m, true), "increasing");
        let mut m = map();
        // "m" as text and as raw bytes is one key twice.
        m.tables[0].splits = vec![text("m"), raw(b"m")];
        m.tables[0].partitions.push("p1".into());
        refused(validate(&m, true), "distinct");
        let mut m = map();
        m.tables[0].splits = vec![text("")];
        refused(validate(&m, true), "empty");
        let mut m = map();
        m.tables[0].partitions.pop();
        refused(validate(&m, true), "ranges");
        let mut m = map();
        m.tables[0].splits = vec![SplitKey { key: None }];
        refused(validate(&m, true), "neither");
        // Non-UTF-8 raw keys are fine, and the same partition may hold several ranges.
        let mut m = map();
        m.tables[0].splits = vec![raw(&[0xff, 0x00]), raw(&[0xff, 0x01])];
        m.tables[0].partitions = vec!["p1".into(), "p2".into(), "p1".into()];
        validate(&m, true).unwrap();
    }

    #[test]
    fn groups_are_unsplit_and_on_one_partition_and_the_prefix_is_reserved() {
        let mut m = map();
        m.tables[2].partitions = vec!["p1".into()];
        refused(validate(&m, true), "co-location group");
        let mut m = map();
        m.tables[1].splits = vec![text("k")];
        m.tables[1].partitions.push("p3".into());
        refused(validate(&m, true), "can't be split");
        let mut m = map();
        m.tables[0].name = "__phdb_cluster".into();
        refused(validate(&m, true), "reserved");
    }

    /// The memory store `notes`: namespaces below "m" on p1, the rest on p2.
    fn with_memory() -> ClusterMap {
        let mut m = map();
        m.memory = Some(crate::serve::proto::MemoryPlacement {
            store: "notes".into(),
            splits: vec![text("m")],
            partitions: vec!["p1".into(), "p2".into()],
        });
        m
    }

    #[test]
    fn a_memory_placement_takes_no_table_and_no_split_inside_a_namespace() {
        validate(&with_memory(), true).unwrap();
        let set = |f: &dyn Fn(&mut crate::serve::proto::MemoryPlacement)| {
            let mut m = with_memory();
            f(m.memory.as_mut().unwrap());
            m
        };
        refused(validate(&set(&|p| p.store.clear()), true), "names no store");
        // `{ns}\0…` rows: a key with `\0` could fall inside one namespace's.
        refused(
            validate(&set(&|p| p.splits = vec![raw(b"m\0x")]), true),
            "contains \\0",
        );
        refused(
            validate(&set(&|p| p.splits = vec![text("m"), text("c")]), true),
            "increasing order",
        );
        refused(
            validate(&set(&|p| p.splits = vec![text("")]), true),
            "split key is empty",
        );
        refused(
            validate(&set(&|p| p.partitions.push("p3".into())), true),
            "2 ranges, but 3",
        );
        refused(
            validate(&set(&|p| p.partitions[1] = "p9".into()), true),
            "doesn't list",
        );
        // The store's own tables can't be placed as tables.
        for t in ["mem_notes", "mem_notes_text", "mem_notes_ivf"] {
            let mut m = with_memory();
            m.tables[0].name = t.into();
            refused(validate(&m, true), "memory store \"notes\"'s own");
        }
    }

    /// Indexes (#1722): a vector and a text index following `users`, and a vector index of
    /// its own ids, split at "k" over p1 and p3.
    fn with_indexes() -> ClusterMap {
        use crate::serve::proto::{
            CreateTextIndexRequest, CreateVectorIndexRequest, IndexPlacement, index_placement,
        };
        let mut m = map();
        let vector = |name: &str| {
            Some(index_placement::Kind::Vector(CreateVectorIndexRequest {
                name: name.into(),
                ..Default::default()
            }))
        };
        m.indexes = vec![
            IndexPlacement {
                name: "users_vec".into(),
                kind: vector("users_vec"),
                follows: "users".into(),
                ..Default::default()
            },
            IndexPlacement {
                name: "users_text".into(),
                kind: Some(index_placement::Kind::Text(CreateTextIndexRequest {
                    name: "users_text".into(),
                    source_table: "users".into(),
                    ..Default::default()
                })),
                follows: "users".into(),
                ..Default::default()
            },
            IndexPlacement {
                name: "own_vec".into(),
                kind: vector("own_vec"),
                splits: vec![text("k")],
                partitions: vec!["p1".into(), "p3".into()],
                ..Default::default()
            },
        ];
        m
    }

    #[test]
    fn an_index_follows_a_placed_table_or_has_its_own_ranges() {
        use crate::serve::proto::index_placement::Kind;
        validate(&with_indexes(), true).unwrap();
        let set = |i: usize, f: &dyn Fn(&mut crate::serve::proto::IndexPlacement)| {
            let mut m = with_indexes();
            f(&mut m.indexes[i]);
            m
        };
        for (m, says) in [
            (set(0, &|i| i.name = String::new()), "no name"),
            (
                set(0, &|i| i.name = "users".into()),
                "has the name of a table",
            ),
            (set(0, &|i| i.name = "__phdb_x".into()), "reserved"),
            (set(1, &|i| i.name = "other".into()), "names index"),
            (set(0, &|i| i.kind = None), "no create request"),
            (set(0, &|i| i.follows = "nope".into()), "doesn't place"),
            (
                set(0, &|i| i.partitions = vec!["p1".into()]),
                "names no split keys or partitions",
            ),
            (
                set(1, &|i| i.follows = String::new()),
                "must follow its source",
            ),
            (
                set(2, &|i| i.partitions = vec!["p1".into()]),
                "partition(s) are given",
            ),
            (
                set(2, &|i| i.partitions = vec!["p1".into(), "p9".into()]),
                "doesn't list",
            ),
            (set(2, &|i| i.splits = vec![text("")]), "empty"),
        ] {
            refused(validate(&m, true), says);
        }
        // Two placements of one name.
        let mut m = with_indexes();
        let again = m.indexes[0].clone();
        m.indexes.push(again);
        refused(validate(&m, true), "placed twice");
        // A memory store's tables are taken too.
        let mut m = with_indexes();
        m.memory = Some(crate::serve::proto::MemoryPlacement {
            store: "notes".into(),
            splits: Vec::new(),
            partitions: vec!["p1".into()],
        });
        m.indexes[0].name = "mem_notes".into();
        if let Some(Kind::Vector(r)) = &mut m.indexes[0].kind {
            r.name = "mem_notes".into();
        }
        refused(validate(&m, true), "has the name of a table");
    }

    #[test]
    fn an_index_is_fixed_once_written_and_its_table_stays_while_it_follows() {
        let old = with_indexes();
        let next = |f: &dyn Fn(&mut ClusterMap)| {
            let mut m = with_indexes();
            m.map_version = 2;
            f(&mut m);
            m
        };
        validate_change(&old, &next(&|_| {})).unwrap();
        // A key in its other form is the same key.
        validate_change(&old, &next(&|m| m.indexes[2].splits = vec![raw(b"k")])).unwrap();
        // Dropping an index is a schema change.
        validate_change(&old, &next(&|m| m.indexes.remove(2).name.clear())).unwrap();
        for (why, change) in [
            (
                "re-split",
                &(|m: &mut ClusterMap| m.indexes[2].splits = vec![text("j")])
                    as &dyn Fn(&mut ClusterMap),
            ),
            ("moved", &|m: &mut ClusterMap| {
                m.indexes[2].partitions = vec!["p2".into(), "p3".into()];
            }),
            ("recreated", &|m: &mut ClusterMap| m.indexes[0].created = 9),
            ("other options", &|m: &mut ClusterMap| {
                m.indexes[0].kind = m.indexes[2].kind.clone();
            }),
        ] {
            let e = validate_change(&old, &next(change)).expect_err(why);
            assert!(e.contains("fixed once written"), "{why}: {e}");
        }
        // A table an index follows can't go while the index does (#1916's rule).
        refused(
            validate(&next(&|m| m.tables.retain(|t| t.name != "users")), true),
            "doesn't place",
        );
        // An index of its own ranges keeps its partitions in the map.
        let mut m = next(&|_| {});
        m.tables.retain(|t| t.group != "o");
        m.partitions.retain(|p| p.id != "p3");
        refused(
            validate_change(&old, &m),
            "holds a table, index or memory placement",
        );
    }

    #[test]
    fn a_memory_placement_is_fixed_once_written_and_holds_its_partitions() {
        let old = with_memory();
        let next = |f: &dyn Fn(&mut ClusterMap)| {
            let mut m = with_memory();
            m.map_version = 2;
            f(&mut m);
            m
        };
        // The same placement, a key in its other form included: allowed.
        validate_change(&old, &next(&|_| {})).unwrap();
        validate_change(
            &old,
            &next(&|m| m.memory.as_mut().unwrap().splits = vec![raw(b"m")]),
        )
        .unwrap();
        for (why, change) in [
            (
                "dropped",
                &(|m: &mut ClusterMap| m.memory = None) as &dyn Fn(&mut ClusterMap),
            ),
            ("re-split", &|m: &mut ClusterMap| {
                m.memory.as_mut().unwrap().splits = vec![text("k")];
            }),
            ("moved", &|m: &mut ClusterMap| {
                m.memory.as_mut().unwrap().partitions = vec!["p1".into(), "p3".into()];
            }),
            ("renamed", &|m: &mut ClusterMap| {
                m.memory.as_mut().unwrap().store = "x".into()
            }),
        ] {
            let e = validate_change(&old, &next(change)).expect_err(why);
            assert!(e.contains("fixed once written"), "{why}: {e}");
        }
        // A store placed on a partition keeps it in the map, as a table does.
        let mut m = next(&|_| {});
        m.tables.retain(|t| t.name != "users");
        m.partitions.retain(|p| p.id != "p1");
        refused(
            validate_change(&old, &m),
            "holds a table, index or memory placement",
        );
        // A first placement is a change like any other.
        validate_change(&map(), &next(&|_| {})).unwrap();
        // Both forms of a key print as one.
        let mut raw_form = with_memory();
        raw_form.memory.as_mut().unwrap().splits = vec![raw(b"m")];
        assert_eq!(canonical_json(&raw_form), canonical_json(&with_memory()));
    }

    #[test]
    fn plaintext_clusters_dial_only_loopback() {
        let mut m = map();
        m.nodes[1].address = "192.0.2.7:7002".into();
        refused(validate(&m, true), "isn't loopback");
        validate(&m, false).unwrap();
        m.nodes[1].address = "localhost:7002".into();
        validate(&m, true).unwrap();
    }

    /// D331: `users` `[c, f)` from p1 to p2, at `phase`.
    fn moving(phase: MovePhase) -> ClusterMap {
        let mut m = map();
        m.moves.push(RangeMove {
            id: "mv1".into(),
            kind: crate::serve::proto::MoveKind::Range as i32,
            table: "users".into(),
            start: Some(text("c")),
            end: Some(text("f")),
            from: "p1".into(),
            to: "p2".into(),
            phase: phase as i32,
            ..Default::default()
        });
        m
    }

    #[test]
    fn a_move_names_a_movable_range_its_source_holds() {
        validate(&moving(MovePhase::Copying), true).unwrap();
        let bad = |f: &dyn Fn(&mut ClusterMap), says: &str| {
            let mut m = moving(MovePhase::Copying);
            f(&mut m);
            refused(validate(&m, true), says);
        };
        bad(&|m| m.moves[0].id = "Bad Id".into(), "move id");
        bad(&|m| m.moves[0].phase = 0, "no phase");
        bad(&|m| m.moves[0].kind = 0, "no kind");
        bad(&|m| m.moves[0].table = "nope".into(), "doesn't place");
        bad(
            &|m| {
                m.moves[0].table = "orders".into();
                m.moves[0].from = "p3".into();
            },
            "co-location group",
        );
        bad(&|m| m.moves[0].to = "p9".into(), "doesn't list");
        bad(&|m| m.moves[0].to = "p1".into(), "to itself");
        bad(&|m| m.moves[0].end = Some(text("c")), "range is empty");
        // Across p1's range's end (`m`), and a range p1 doesn't hold.
        bad(&|m| m.moves[0].end = Some(text("n")), "isn't inside");
        bad(&|m| m.moves[0].end = None, "isn't inside");
        bad(
            &|m| {
                m.moves[0].start = Some(text("p"));
                m.moves[0].end = None;
            },
            "isn't inside",
        );
        // Across two adjacent ranges that p1 holds both of (simp724's nit): still not inside
        // one.
        let mut both = moving(MovePhase::Copying);
        both.tables[0].partitions = vec!["p1".into(), "p1".into()];
        both.moves[0].end = Some(text("p"));
        refused(validate(&both, true), "isn't inside");
        bad(&|m| m.moves[0].final_seqno = 7, "final_seqno");
        bad(&|m| m.moves[0].handed_over_version = 1, "handed-over map");
        // One move per partition, as source or target.
        bad(
            &|m| {
                let mut two = m.moves[0].clone();
                two.id = "mv2".into();
                two.start = Some(text("g"));
                two.end = Some(text("h"));
                two.to = "p3".into();
                m.moves.push(two);
            },
            "one move at a time",
        );
        bad(&|m| m.moves.push(m.moves[0].clone()), "listed twice");
        // From HANDED_OVER the target holds the range, and the hand-over map is named.
        let mut m = moving(MovePhase::HandedOver);
        m.moves[0].handed_over_version = 1;
        refused(validate(&m, true), "inside one range partition \"p2\"");
        m.tables[0] = handed_over(&m.tables[0], b"c", Some(b"f"), "p2");
        validate(&m, true).unwrap();
        m.moves[0].handed_over_version = 2;
        refused(validate(&m, true), "not after this map");
    }

    #[test]
    fn a_table_an_index_follows_never_moves_even_in_a_forced_map() {
        // The coordinator, 2026-11-18: a text index's postings and a vector index's lists
        // hold ids from both sides of any range (#2066).
        let mut m = with_indexes();
        m.moves = moving(MovePhase::Copying).moves;
        refused(
            validate(&m, true),
            "index \"users_vec\" follows table \"users\"",
        );
    }

    #[test]
    fn a_hand_over_cuts_the_range_out_and_gives_it_to_the_target() {
        let t = &map().tables[0];
        let keys = |t: &TablePlacement| -> Vec<Vec<u8>> {
            t.splits
                .iter()
                .map(|k| split_key_bytes(k).unwrap())
                .collect()
        };
        // Inside p1's range: two new split keys.
        let h = handed_over(t, b"c", Some(b"f"), "p2");
        assert_eq!(keys(&h), [b"c".to_vec(), b"f".to_vec(), b"m".to_vec()]);
        assert_eq!(h.partitions, ["p1", "p2", "p1", "p2"]);
        // To the table's end from inside p2's range: one.
        let h = handed_over(t, b"p", None, "p1");
        assert_eq!(keys(&h), [b"m".to_vec(), b"p".to_vec()]);
        assert_eq!(h.partitions, ["p1", "p2", "p1"]);
        // A whole range: none.
        let h = handed_over(t, b"m", None, "p3");
        assert_eq!(keys(&h), [b"m".to_vec()]);
        assert_eq!(h.partitions, ["p1", "p3"]);
        // D331 PR 6: neighbours left on one partition join, so the key between them goes.
        // The end of p1's range onto p2, next to p2's own: one range of p2 from f.
        let h = handed_over(t, b"f", Some(b"m"), "p2");
        assert_eq!(keys(&h), [b"f".to_vec()]);
        assert_eq!(h.partitions, ["p1", "p2"]);
        // p2's whole range onto p1 (a merge's last move): the table is p1's alone.
        let h = handed_over(t, b"m", None, "p1");
        assert!(keys(&h).is_empty(), "{:?}", keys(&h));
        assert_eq!(h.partitions, ["p1"]);
        // Only at the moved range's ends (ai1249's S3 on #2131): p1's own pre-split at c
        // stays, though both its sides are p1's.
        let mut pre = t.clone();
        pre.splits = vec![
            canonical_key(b"c"),
            canonical_key(b"m"),
            canonical_key(b"t"),
        ];
        pre.partitions = ["p1", "p1", "p2", "p3"].map(String::from).to_vec();
        let h = handed_over(&pre, b"t", None, "p2");
        assert_eq!(keys(&h), [b"c".to_vec(), b"m".to_vec()]);
        assert_eq!(h.partitions, ["p1", "p1", "p2"]);
        // The table's own keys keep their form; new ones are canonical (cli692's N3).
        let mut raw_m = t.clone();
        raw_m.splits = vec![raw(b"m")];
        let h = handed_over(&raw_m, b"c", Some(b"f"), "p2");
        assert_eq!(h.splits, [text("c"), text("f"), raw(b"m")]);
        let h = handed_over(&raw_m, b"\xfe", Some(b"\xff"), "p1");
        assert_eq!(h.splits, [raw(b"m"), raw(b"\xfe"), raw(b"\xff")]);
    }

    #[test]
    fn a_forced_map_may_drop_a_handed_over_move_and_keeps_the_targets_placement() {
        // cli692's N2: a recovery's forced map skips the step rules, so it can drop a move
        // past its commit point; the placement it carries still names who holds the range,
        // and `validate` still holds it to that.
        let mut handed = moving(MovePhase::HandedOver);
        handed.map_version = 5;
        handed.moves[0].handed_over_version = 5;
        handed.tables[0] = handed_over(&handed.tables[0], b"c", Some(b"f"), "p2");
        handed.partitions[0].epoch = 2;
        validate(&handed, true).unwrap();
        let mut forced = handed.clone();
        forced.map_version = 6;
        forced.moves.clear();
        validate(&forced, true).unwrap();
        validate_catch_up(&handed, &forced).unwrap();
        validate_epochs(&handed, &forced).unwrap();
        assert_eq!(forced.tables[0].partitions, ["p1", "p2", "p1", "p2"]);
        // A change through the writer couldn't.
        refused(validate_change(&handed, &forced), "past its commit point");
    }

    /// cli692's N1 on PR 2: a move doesn't start while its source or target has a pending
    /// promote (D330); one already finished (its partition at the promote's epoch) is no bar.
    #[test]
    fn a_move_doesnt_start_while_its_source_or_target_has_a_pending_promote() {
        for p in ["p1", "p2"] {
            let epoch = map().partitions.iter().find(|q| q.id == p).unwrap().epoch;
            let mut old = map();
            old.failovers.push(pending(p, "c", epoch + 1));
            let mut new = moving(MovePhase::Copying);
            new.map_version = old.map_version + 1;
            new.failovers = old.failovers.clone();
            refused(validate_change(&old, &new), "pending promote");
            // Finished: the partition is at the promote's epoch.
            let mut old = map();
            old.failovers.push(pending(p, "c", epoch));
            new.failovers = old.failovers.clone();
            validate_change(&old, &new).unwrap();
        }
    }

    /// cli692's Q1 on #2209: nor does its hand-over commit while a promote of its source or
    /// target is pending (one begun before the commit point would resume after it with a copy
    /// never checked against the range); one finished is no bar.
    #[test]
    fn a_move_doesnt_commit_while_its_source_or_target_has_a_pending_promote() {
        let at = |phase: MovePhase, version: u64| {
            let mut m = moving(phase);
            m.map_version = version;
            m
        };
        for p in ["p1", "p2"] {
            let epoch = map().partitions.iter().find(|q| q.id == p).unwrap().epoch;
            let mut before = at(MovePhase::HandingOver, 4);
            before.failovers.push(pending(p, "c", epoch + 1));
            let mut after = at(MovePhase::HandedOver, 5);
            after.moves[0].handed_over_version = 5;
            after.tables[0] = handed_over(&after.tables[0], b"c", Some(b"f"), "p2");
            after.partitions[0].epoch = 2;
            after.failovers = before.failovers.clone();
            // p1's hand-over raises its epoch to the promote's, which D330's epoch rule
            // already refuses; p2's is refused by the new rule alone.
            refused(validate_change(&before, &after), "promote");
            if p == "p2" {
                refused(
                    validate_change(&before, &after),
                    "can't commit its hand-over",
                );
            }
        }
    }

    #[test]
    fn a_move_goes_one_phase_per_map_and_its_hand_over_is_the_one_reshape() {
        let at = |phase: MovePhase, version: u64| {
            let mut m = moving(phase);
            m.map_version = version;
            m
        };
        // It appears at COPYING, and only there.
        validate_change(&map(), &at(MovePhase::Copying, 2)).unwrap();
        refused(
            validate_change(&map(), &at(MovePhase::CatchingUp, 2)),
            "start at COPYING",
        );
        // Forward one phase at a time, or staying.
        validate_change(&at(MovePhase::Copying, 1), &at(MovePhase::Copying, 2)).unwrap();
        validate_change(&at(MovePhase::Copying, 1), &at(MovePhase::CatchingUp, 2)).unwrap();
        refused(
            validate_change(&at(MovePhase::Copying, 1), &at(MovePhase::HandingOver, 2)),
            "one phase per map",
        );
        refused(
            validate_change(&at(MovePhase::CatchingUp, 1), &at(MovePhase::Copying, 2)),
            "one phase per map",
        );
        // Its range, partitions and kind are fixed.
        let mut other = at(MovePhase::Copying, 2);
        other.moves[0].end = Some(text("e"));
        refused(
            validate_change(&at(MovePhase::Copying, 1), &other),
            "keeps them",
        );
        // Removed before the commit point (an abort), not at it.
        let mut gone = map();
        gone.map_version = 2;
        validate_change(&at(MovePhase::HandingOver, 1), &gone).unwrap();

        // The hand-over: this map named, the range given to p2, p1's epoch up by one.
        let before = at(MovePhase::HandingOver, 4);
        let mut after = at(MovePhase::HandedOver, 5);
        after.moves[0].handed_over_version = 5;
        after.tables[0] = handed_over(&after.tables[0], b"c", Some(b"f"), "p2");
        after.partitions[0].epoch = 2;
        validate_change(&before, &after).unwrap();
        // It keeps p1's history (cli692's M2), and p1 stays on its node.
        let derived = with_history(&before, &after, &[]).unwrap();
        assert_eq!(derived.partitions[0].history_epoch, 0);
        let mut wrong = after.clone();
        wrong.moves[0].handed_over_version = 4;
        refused(validate_change(&before, &wrong), "must be this map");
        let mut wrong = after.clone();
        wrong.partitions[0].epoch = 1;
        refused(validate_change(&before, &wrong), "raises its source");
        let mut wrong = after.clone();
        wrong.tables[0] = handed_over(&map().tables[0], b"c", Some(b"g"), "p2");
        refused(
            validate_change(&before, &wrong),
            "except by a range move's hand-over",
        );
        // The same reshape with no hand-over step is refused.
        let mut reshaped = map();
        reshaped.map_version = 2;
        reshaped.tables[0] = handed_over(&map().tables[0], b"c", Some(b"f"), "p2");
        refused(
            validate_change(&map(), &reshaped),
            "except by a range move's hand-over",
        );
        // Past the commit point it only goes on: never removed in HANDED_OVER; from CLEANING
        // it's done.
        let mut handed = after.clone();
        handed.map_version = 6;
        let mut gone = handed.clone();
        gone.map_version = 7;
        gone.moves.clear();
        refused(validate_change(&handed, &gone), "past its commit point");
        let mut cleaning = handed.clone();
        cleaning.map_version = 7;
        cleaning.moves[0].phase = MovePhase::Cleaning as i32;
        validate_change(&handed, &cleaning).unwrap();
        gone.map_version = 8;
        validate_change(&cleaning, &gone).unwrap();
        // A later step keeps the hand-over's map.
        let mut moved = cleaning.clone();
        moved.map_version = 8;
        moved.moves[0].handed_over_version = 7;
        refused(validate_change(&cleaning, &moved), "hand-over map changed");
    }

    #[test]
    fn a_change_may_add_and_relocate_but_not_reshape() {
        let old = map();
        let next = || {
            let mut m = map();
            m.map_version = 2;
            m
        };
        // Adding a node, a partition and a table placement; relocating with a new epoch.
        let mut ok = next();
        ok.nodes.push(Node {
            weight: Default::default(),
            replication_address: Default::default(),
            id: "c".into(),
            address: "127.0.0.1:7003".into(),
        });
        ok.partitions.push(Partition {
            replay_tail: None,
            replica_ack_policy: 0,
            replicas_leaving: Vec::new(),
            replica_acks_failover: None,
            replica_acks: 0,
            moves_history: Default::default(),
            pinned: Default::default(),
            history_epoch: 0,
            id: "p4".into(),
            node: "c".into(),
            epoch: 1,
            memory_bytes: 0,
            replicas: Vec::new(),
            failover: 0,
            failover_count: 0,
        });
        ok.partitions[0].node = "c".into();
        ok.partitions[0].epoch = 2;
        ok.tables.push(TablePlacement {
            pinned_ranges: Default::default(),
            name: "events".into(),
            group: String::new(),
            families: Vec::new(),
            splits: Vec::new(),
            partitions: vec!["p4".into()],
            created: 0,
        });
        validate(&ok, true).unwrap();
        validate_change(&old, &ok).unwrap();
        // A split key in the other form is the same placement.
        let mut same = next();
        same.tables[0].splits = vec![raw(b"m")];
        validate_change(&old, &same).unwrap();

        refused(validate_change(&old, &map()), "isn't newer");
        let mut m = next();
        m.cluster_id = "c2".into();
        refused(validate_change(&old, &m), "cluster");
        let mut m = next();
        m.tables[0].splits = vec![text("n")];
        refused(validate_change(&old, &m), "fixed once written");
        let mut m = next();
        m.tables[0].partitions = vec!["p2".into(), "p1".into()];
        refused(validate_change(&old, &m), "fixed once written");
        let mut m = next();
        m.tables[2].group = String::new();
        refused(validate_change(&old, &m), "group");
        let mut m = next();
        m.partitions[0].node = "b".into();
        refused(validate_change(&old, &m), "without a new epoch");
        let mut m = next();
        let mut old2 = map();
        old2.partitions[0].epoch = 3;
        m.partitions[0].epoch = 2;
        refused(validate_change(&old2, &m), "went back");
        let mut m = next();
        m.partitions.retain(|p| p.id != "p3");
        refused(validate_change(&old, &m), "can't be dropped");
    }

    #[test]
    fn a_node_catching_up_checks_only_the_cluster_and_the_order() {
        // v2 dropped `users` and p3, v3 created `users` again with other splits and added
        // p3 back at a lower epoch: each step was a valid change, the jump isn't one, and a
        // node at v1 must still reach v3 (cli692's R1).
        let mut old = map();
        old.partitions[2].epoch = 5;
        let mut v3 = map();
        v3.map_version = 3;
        v3.tables[0].splits = vec![text("q")];
        validate(&v3, true).unwrap();
        refused(validate_change(&old, &v3), "fixed once written");
        validate_catch_up(&old, &v3).unwrap();
        refused(validate_catch_up(&old, &map()), "isn't newer");
        let mut other = v3.clone();
        other.cluster_id = "c2".into();
        refused(validate_catch_up(&old, &other), "cluster");
    }

    #[test]
    fn a_partitions_history_is_kept_by_a_copy_and_restarted_by_any_other_relocation() {
        // D317 ticket 6: `history_epoch` is derived where a map is set, never taken from it.
        let mut old = map();
        old.partitions[0].epoch = 3;
        old.partitions[0].history_epoch = 2;
        let history = |m: &ClusterMap, id: &str| {
            m.partitions
                .iter()
                .find(|p| p.id == id)
                .map(|p| (p.epoch, p.history_epoch))
                .unwrap()
        };
        let mut next = old.clone();
        next.map_version = 2;
        // Whatever the new map says, an unchanged epoch keeps the old history.
        next.partitions[0].history_epoch = 0;
        next.partitions[1].history_epoch = 1;
        let kept = with_history(&old, &next, &[]).unwrap();
        assert_eq!(history(&kept, "p1"), (3, 2));
        assert_eq!(history(&kept, "p2"), (1, 0));

        // A relocation by copy to another node at epoch + 1 keeps it.
        let mut moved = next.clone();
        moved.partitions[0].node = "b".into();
        moved.partitions[0].epoch = 4;
        let copied = with_history(&old, &moved, &["p1".to_owned()]).unwrap();
        assert_eq!(history(&copied, "p1"), (4, 2));
        // The same move unmarked (a promotion, a restore) starts another history, even if
        // the map it came from claims the old one.
        moved.partitions[0].history_epoch = 2;
        let promoted = with_history(&old, &moved, &[]).unwrap();
        assert_eq!(history(&promoted, "p1"), (4, 4));
        // A new partition's history starts at its epoch.
        moved.partitions.push(Partition {
            replay_tail: None,
            replica_ack_policy: 0,
            replicas_leaving: Vec::new(),
            replica_acks_failover: None,
            replica_acks: 0,
            moves_history: Default::default(),
            pinned: Default::default(),
            id: "p4".into(),
            node: "a".into(),
            epoch: 5,
            memory_bytes: 0,
            history_epoch: 0,
            replicas: Vec::new(),
            failover: 0,
            failover_count: 0,
        });
        assert_eq!(
            history(&with_history(&old, &moved, &[]).unwrap(), "p4"),
            (5, 5)
        );

        // The copy mark applies only to a move to another node at exactly epoch + 1.
        let mut far = next.clone();
        far.partitions[0].node = "b".into();
        far.partitions[0].epoch = 5;
        let mut same_node = next.clone();
        same_node.partitions[0].epoch = 4;
        for (bad, id) in [
            (&far, "p1"),
            (&same_node, "p1"),
            (&next, "p1"),
            (&next, "p9"),
        ] {
            let e = with_history(&old, bad, &[id.to_owned()]).unwrap_err();
            assert!(e.contains("marked as copied"), "{e}");
        }
    }

    #[test]
    fn a_history_can_t_begin_after_its_epoch() {
        let mut m = map();
        m.partitions[0].history_epoch = 2;
        refused(validate(&m, true), "past its epoch");
        m.partitions[0].epoch = 2;
        validate(&m, true).unwrap();
    }

    #[test]
    fn canonical_json_prints_text_keys_and_raw_bytes() {
        let mut m = map();
        m.tables[0].splits = vec![raw(b"m")];
        let json = canonical_json(&m);
        assert!(json.contains("\"text\": \"m\""), "{json}");
        m.tables[0].splits = vec![raw(&[0xff])];
        let json = canonical_json(&m);
        assert!(json.contains("\"raw\""), "{json}");
        // Equal maps in either form have equal canonical JSON.
        let mut a = map();
        a.tables[0].splits = vec![raw(b"m")];
        assert_eq!(canonical_json(&a), canonical_json(&map()));
    }

    /// A pending promote of `p` to `to` at `to_epoch` (D330 PR 2).
    /// A finished promote of `p` to `to` at `to_epoch` whose old owner's tail is PENDING
    /// (D336).
    fn tail(p: &str, to: &str, to_epoch: u64) -> crate::serve::proto::FailoverEvent {
        let mut e = pending(p, to, to_epoch);
        e.set_state(crate::serve::proto::FailoverState::Done);
        e.set_tail_state(crate::serve::proto::TailState::Pending);
        e.fork_token = b"fork".to_vec().into();
        e
    }

    /// D336, the owner's Q4: no move of a partition starts while an old owner's tail of it
    /// is pending; a replayed or discarded one is no bar.
    #[test]
    fn a_move_doesnt_start_while_an_old_owners_tail_is_pending() {
        for p in ["p1", "p2"] {
            let epoch = map().partitions.iter().find(|q| q.id == p).unwrap().epoch;
            let mut old = map();
            old.failovers.push(tail(p, "a", epoch));
            let mut new = moving(MovePhase::Copying);
            new.map_version = old.map_version + 1;
            new.failovers = old.failovers.clone();
            refused(validate_change(&old, &new), "old owner's tail");
            for done in [
                crate::serve::proto::TailState::Done,
                crate::serve::proto::TailState::Discarded,
            ] {
                old.failovers[0].set_tail_state(done);
                new.failovers = old.failovers.clone();
                validate_change(&old, &new).unwrap();
            }
        }
    }

    /// D336, the owner's Q4: nor does it change node or history (a relocate) while one is.
    #[test]
    fn a_partition_with_a_pending_tail_keeps_its_node_and_history() {
        let mut old = map();
        old.failovers.push(tail("p3", "b", 1));
        let mut new = old.clone();
        new.map_version += 1;
        let p3 = new.partitions.iter_mut().find(|q| q.id == "p3").unwrap();
        p3.node = "a".into();
        p3.epoch = 2;
        refused(validate_change(&old, &new), "keeps its node and history");
        old.failovers[0].set_tail_state(crate::serve::proto::TailState::Discarded);
        new.failovers = old.failovers.clone();
        validate_change(&old, &new).unwrap();
    }

    /// cli692's S1 on #2239: no map drops or rewrites a recorded tail. A PENDING one only
    /// leaves PENDING (for DONE or DISCARDED, its token cleared or kept), one out of PENDING
    /// never changes, and a new event carries none.
    #[test]
    fn a_recorded_tail_is_neither_dropped_nor_rewritten() {
        use crate::serve::proto::TailState as T;
        let mut old = map();
        // b's tail, p3 failed over to a (M1: no map places p3 on b while it's pending).
        p3(&mut old).node = "a".into();
        old.failovers.push(tail("p3", "a", 1));
        fn change(old: &ClusterMap, f: &dyn Fn(&mut ClusterMap)) -> Result<(), Refusal> {
            let mut new = old.clone();
            new.map_version += 1;
            f(&mut new);
            validate_change(old, &new)
        }
        refused(change(&old, &|m| m.failovers.clear()), "drops or rewrites");
        refused(
            change(&old, &|m| {
                m.failovers[0].fork_token = b"other".to_vec().into()
            }),
            "drops or rewrites",
        );
        refused(
            change(&old, &|m| m.failovers[0].set_tail_state(T::None)),
            "drops or rewrites",
        );
        refused(
            change(&old, &|m| m.failovers[0].from_epoch = 9),
            "drops or rewrites",
        );
        change(&old, &|m| {
            m.failovers[0].set_tail_state(T::Discarded);
            m.failovers[0].fork_token = Default::default();
        })
        .unwrap();
        // DONE only with the replay's mark (D336 PR 3a).
        refused(
            change(&old, &|m| m.failovers[0].set_tail_state(T::Done)),
            "without a replay's mark",
        );
        change(&old, &|m| {
            m.failovers[0].set_tail_state(T::Done);
            m.failovers[0].replayed_through = 7;
        })
        .unwrap();
        // Out of PENDING: it never changes again.
        old.failovers[0].set_tail_state(T::Discarded);
        refused(
            change(&old, &|m| m.failovers[0].set_tail_state(T::Pending)),
            "drops or rewrites",
        );
        // A new event with a tail.
        let mut fresh = map();
        let mut new = fresh.clone();
        new.map_version += 1;
        new.failovers.push(tail("p3", "b", 1));
        refused(validate_change(&fresh, &new), "carries an old owner's tail");
        fresh.failovers.push(pending("p3", "b", 2));
        validate_change(&fresh, &fresh.clone()).ok();
    }

    /// simp724's P1 on #2239: a range move naming a partition with a pending tail doesn't hand
    /// over, as its source or its target.
    #[test]
    fn no_hand_over_names_a_partition_with_a_pending_tail() {
        for p in ["p1", "p2"] {
            let mut before = moving(MovePhase::HandingOver);
            before.map_version = 4;
            let epoch = before.partitions.iter().find(|q| q.id == p).unwrap().epoch;
            before.failovers.push(tail(p, "a", epoch));
            let mut after = moving(MovePhase::HandedOver);
            after.map_version = 5;
            after.moves[0].handed_over_version = 5;
            after.tables[0] = handed_over(&after.tables[0], b"c", Some(b"f"), "p2");
            after.partitions[0].epoch = 2;
            after.failovers = before.failovers.clone();
            refused(validate_change(&before, &after), "hands over");
        }
    }

    #[test]
    fn uses_tail_replay_sees_every_tail_field() {
        let mut m = map();
        m.failovers.push(pending("p1", "a", 2));
        assert!(!uses_tail_replay(&m));
        m.failovers[0].set_tail_state(crate::serve::proto::TailState::None);
        assert!(uses_tail_replay(&m));
        let mut m = map();
        m.failovers.push(pending("p1", "a", 2));
        m.failovers[0].from_epoch = 1;
        assert!(uses_tail_replay(&m));
        // D336 PR 4's switches.
        for set in [
            (|m: &mut ClusterMap| m.replay_tails = true) as fn(&mut ClusterMap),
            |m| m.failover_rejoin = true,
            |m| m.partitions[0].replay_tail = Some(false),
        ] {
            let mut m = map();
            assert!(!uses_tail_replay(&m));
            set(&mut m);
            assert!(uses_tail_replay(&m));
        }
    }

    #[test]
    fn a_partitions_replay_tail_overrides_the_maps_replay_tails() {
        let mut m = map();
        let p = m.partitions[0].clone();
        assert!(!replays_tails(&m, &p));
        m.replay_tails = true;
        assert!(replays_tails(&m, &p));
        let mut off = p.clone();
        off.replay_tail = Some(false);
        assert!(!replays_tails(&m, &off));
        m.replay_tails = false;
        let mut on = p;
        on.replay_tail = Some(true);
        assert!(replays_tails(&m, &on));
    }

    fn pending(p: &str, to: &str, to_epoch: u64) -> crate::serve::proto::FailoverEvent {
        let mut e = crate::serve::proto::FailoverEvent {
            partition: p.into(),
            from: "b".into(),
            to: to.into(),
            to_epoch,
            ..Default::default()
        };
        e.set_kind(crate::serve::proto::FailoverKind::Partition);
        e.set_state(crate::serve::proto::FailoverState::Pending);
        e
    }

    /// `m` one version on, with `f` applied.
    fn next(m: &ClusterMap, f: impl FnOnce(&mut ClusterMap)) -> ClusterMap {
        let mut n = m.clone();
        n.map_version += 1;
        f(&mut n);
        n
    }

    fn p3(m: &mut ClusterMap) -> &mut Partition {
        m.partitions.iter_mut().find(|p| p.id == "p3").unwrap()
    }

    #[test]
    fn a_pending_promote_is_kept_until_it_finishes_or_a_later_one_takes_over() {
        // simp724's S2 follow-ups on the D330 PR 2 plan: p3 (on b at epoch 1) has a promote
        // to a pending at epoch 2.
        use crate::serve::proto::FailoverState as S;
        let mut old = map();
        old.writer_term = 1;
        old.failovers.push(pending("p3", "a", 2));
        let says = "drops or changes the pending failover";
        refused(
            validate_catch_up(&old, &next(&old, |n| n.failovers.clear())),
            says,
        );
        refused(
            validate_catch_up(&old, &next(&old, |n| n.failovers[0].to_epoch = 3)),
            says,
        );
        // Done only with the move it names.
        refused(
            validate_catch_up(&old, &next(&old, |n| n.failovers[0].set_state(S::Done))),
            says,
        );
        let done = next(&old, |n| {
            n.failovers[0].set_state(S::Done);
            p3(n).node = "a".into();
            p3(n).epoch = 2;
        });
        validate_catch_up(&old, &done).unwrap();
        // No other move takes p3 to the pending epoch, or below it.
        refused(
            validate_catch_up(
                &old,
                &next(&old, |n| {
                    p3(n).node = "a".into();
                    p3(n).epoch = 2;
                }),
            ),
            "has a promote to node \"a\" pending at epoch 2",
        );
        // Abandoned for a later promote of p3, recorded above it; or (#2070, simp724) with p3
        // kept by the owner it would have replaced (b), at its epoch: it came back.
        validate_catch_up(
            &old,
            &next(&old, |n| n.failovers[0].set_state(S::Abandoned)),
        )
        .unwrap();
        let mut elsewhere = old.clone();
        elsewhere.failovers[0].from = "c".into();
        refused(
            validate_catch_up(
                &elsewhere,
                &next(&elsewhere, |n| n.failovers[0].set_state(S::Abandoned)),
            ),
            says,
        );
        validate_catch_up(
            &old,
            &next(&old, |n| {
                n.failovers[0].set_state(S::Abandoned);
                n.failovers.push(pending("p3", "b", 3));
            }),
        )
        .unwrap();
        // A map that takes p3 past the pending epoch (a restore's stamp) may drop it.
        validate_catch_up(
            &old,
            &next(&old, |n| {
                n.failovers.clear();
                p3(n).epoch = 3;
            }),
        )
        .unwrap();
        // Once p3's epoch passed it, the event is no floor: a map may drop it.
        let mut moved = old.clone();
        p3(&mut moved).epoch = 2;
        validate_catch_up(&moved, &next(&moved, |n| n.failovers.clear())).unwrap();
    }

    /// #2070 (simp724): a promote's `to_epoch`, in any state, is a floor for every epoch
    /// change of its partition: an abandoned promote's orphan copy, stamped there, never
    /// passes for a later history.
    #[test]
    fn an_abandoned_promotes_epoch_stays_a_floor_for_every_epoch_change() {
        use crate::serve::proto::FailoverState as S;
        // p3 on b at epoch 1; a promote to a at epoch 2 abandoned (b came back).
        let mut old = map();
        old.writer_term = 1;
        old.writer = "a".into();
        let mut e = pending("p3", "a", 2);
        e.set_state(S::Abandoned);
        old.failovers.push(e);
        assert_eq!(
            super::super::promote::next_epoch(&old, p3(&mut old.clone())),
            3
        );
        // A relocation onto the orphan's epoch is refused; one above it isn't.
        let says = "at or below epoch 2, which a promote of it recorded";
        refused(
            validate_catch_up(
                &old,
                &next(&old, |n| {
                    p3(n).node = "c".into();
                    p3(n).epoch = 2;
                }),
            ),
            says,
        );
        validate_catch_up(
            &old,
            &next(&old, |n| {
                p3(n).node = "c".into();
                p3(n).epoch = 3;
            }),
        )
        .unwrap();
        // A relocation by copy goes to the next epoch past the floor (with_history).
        let copied = next(&old, |n| {
            p3(n).node = "c".into();
            p3(n).epoch = 3;
        });
        with_history(&old, &copied, &["p3".into()]).unwrap();
        let onto = next(&old, |n| {
            p3(n).node = "c".into();
            p3(n).epoch = 2;
        });
        assert!(with_history(&old, &onto, &["p3".into()]).is_err());
        // The event stays pinned while p3's epoch is at or below it, whatever the count; past
        // it, it's an ordinary finished event.
        let mut m = old.clone();
        for i in 0..FAILOVER_EVENTS {
            let mut d = pending("p1", "a", 2 + i as u64);
            d.set_state(S::Done);
            super::super::promote::push_event(&mut m, d);
        }
        assert!(m.failovers.iter().any(|e| e.partition == "p3"), "pinned");
        validate(&m, true).unwrap();
        p3(&mut m).epoch = 3;
        let mut d = pending("p1", "a", 99);
        d.set_state(S::Done);
        super::super::promote::push_event(&mut m, d);
        assert!(!m.failovers.iter().any(|e| e.partition == "p3"), "pruned");
    }

    /// #2070 (ai1249's review): an abandoned promote's event stays pinned while a hand-over
    /// of its partition is in flight, though the hand-over took the partition past it: a
    /// source that crashed before its stamp checks its file against that floor when it opens.
    #[test]
    fn an_abandoned_promote_stays_pinned_while_a_hand_over_of_its_partition_is_in_flight() {
        use crate::serve::proto::FailoverState as S;
        let mut m = moving(MovePhase::HandedOver);
        m.partitions[0].epoch = 3;
        let mut e = pending("p1", "c", 2);
        e.set_state(S::Abandoned);
        m.failovers.push(e);
        let done = |i: u64| {
            let mut d = pending("p2", "a", 10 + i);
            d.set_state(S::Done);
            d
        };
        for i in 0..=FAILOVER_EVENTS as u64 {
            super::super::promote::push_event(&mut m, done(i));
        }
        assert!(
            m.failovers.iter().any(|e| e.partition == "p1"),
            "pinned while p1's hand-over is in flight"
        );
        // The move done (PR 5 removes it once the source stamped): the floor is p1's epoch.
        m.moves.clear();
        super::super::promote::push_event(&mut m, done(99));
        assert!(
            !m.failovers.iter().any(|e| e.partition == "p1"),
            "pruned once the hand-over is done"
        );
    }

    /// #2070: a hand-over after an abandoned promote never lands on the orphan's stamped
    /// epoch; it takes the source past it.
    #[test]
    fn a_hand_over_after_an_abandoned_promote_goes_past_its_epoch() {
        use crate::serve::proto::FailoverState as S;
        let at = |phase: MovePhase, version: u64| {
            let mut m = moving(phase);
            m.map_version = version;
            let mut e = pending("p1", "c", 2);
            e.set_state(S::Abandoned);
            m.failovers.push(e);
            m
        };
        let before = at(MovePhase::HandingOver, 4);
        let mut after = at(MovePhase::HandedOver, 5);
        after.moves[0].handed_over_version = 5;
        after.tables[0] = handed_over(&after.tables[0], b"c", Some(b"f"), "p2");
        // One above p1's epoch (1) is the orphan's: refused.
        after.partitions[0].epoch = 2;
        refused(
            validate_change(&before, &after),
            "at or below epoch 2, which a promote of it recorded",
        );
        // Past it: max(epoch, floor) + 1.
        after.partitions[0].epoch = 3;
        validate_change(&before, &after).unwrap();
        let derived = with_history(&before, &after, &[]).unwrap();
        assert_eq!(
            derived.partitions[0].history_epoch, 0,
            "the history goes on"
        );
    }

    /// D332 PR 2: a NODE move's record, `phdb cluster move`'s: p3 (on b at epoch 1)
    /// relocating to node a.
    fn node_move(phase: MovePhase, version: u64) -> ClusterMap {
        let mut m = map();
        m.map_version = version;
        let mut r = RangeMove {
            id: "node-1".into(),
            kind: crate::serve::proto::MoveKind::Node as i32,
            from: "p3".into(),
            to: "a".into(),
            from_epoch: 1,
            ..Default::default()
        };
        r.set_phase(phase);
        m.moves.push(r);
        m
    }

    #[test]
    fn a_node_moves_record_is_checked_and_goes_forward_with_the_relocation() {
        validate(&node_move(MovePhase::Copying, 2), true).unwrap();
        let bad = |f: &dyn Fn(&mut ClusterMap), says: &str| {
            let mut m = node_move(MovePhase::Copying, 2);
            f(&mut m);
            refused(validate(&m, true), says);
        };
        bad(
            &|m| m.moves[0].table = "users".into(),
            "names no table or range",
        );
        bad(
            &|m| m.moves[0].to = "z".into(),
            "which the map doesn't list",
        );
        bad(
            &|m| m.moves[0].from = "p9".into(),
            "which the map doesn't list",
        );
        bad(
            &|m| m.moves[0].set_phase(MovePhase::CatchingUp),
            "no CATCHING_UP phase",
        );
        bad(&|m| m.moves[0].from_epoch = 0, "from_epoch");
        // A map that moves p3 elsewhere with the record left (a failover's promote) drops it
        // instead (simp724's M2).
        bad(
            &|m| {
                p3(m).node = "b".into();
                p3(m).epoch = 2;
            },
            "drops the record",
        );
        // One move per partition, whatever the kind.
        bad(
            &|m| {
                let mut r = m.moves[0].clone();
                r.id = "node-2".into();
                m.moves.push(r);
            },
            "one move at a time",
        );

        // COPYING to HANDING_OVER directly: no CATCHING_UP.
        validate_change(&map(), &node_move(MovePhase::Copying, 2)).unwrap();
        validate_change(
            &node_move(MovePhase::Copying, 2),
            &node_move(MovePhase::HandingOver, 3),
        )
        .unwrap();
        // The commit point: the map relocating p3 to a at its next epoch, naming itself.
        let before = node_move(MovePhase::HandingOver, 3);
        let mut after = node_move(MovePhase::HandedOver, 4);
        after.moves[0].handed_over_version = 4;
        p3(&mut after).node = "a".into();
        p3(&mut after).epoch = 2;
        validate_change(&before, &after).unwrap();
        let mut wrong = after.clone();
        p3(&mut wrong).epoch = 3;
        refused(validate_change(&before, &wrong), "at its next epoch");
        // Removed before the commit point (an abort, or a failover's map), not at it.
        let mut gone = map();
        gone.map_version = 4;
        validate_change(&before, &gone).unwrap();
        let mut gone = after.clone();
        gone.map_version = 5;
        gone.moves.clear();
        refused(validate_change(&after, &gone), "past its commit point");
        // A NODE record gates no range and hands no table over.
        assert!(super::node_move(&after.moves[0]));
    }

    #[test]
    fn a_maps_failover_fields_are_checked() {
        let mut m = map();
        m.failover_rejoin = true;
        validate(&m, true).unwrap();
        let mut m = map();
        m.failovers = vec![pending("p3", "a", 2), pending("p3", "a", 2)];
        refused(validate(&m, true), "two pending failovers");
        let mut m = map();
        for i in 0..=FAILOVER_EVENTS {
            let mut e = pending("p3", "a", 2 + i as u64);
            e.set_state(crate::serve::proto::FailoverState::Done);
            m.failovers.push(e);
        }
        refused(validate(&m, true), "finished failovers");
        m.failovers.remove(0);
        validate(&m, true).unwrap();
        let mut m = map();
        let mut e = pending("p3", "a", 2);
        e.in_doubt_xids = vec!["ab".repeat(IN_DOUBT_BYTES)];
        e.in_doubt_count = 1;
        m.failovers.push(e);
        refused(validate(&m, true), "in-doubt xids");

        // D335 PR 3a's coverage fields.
        use crate::serve::proto::{FailoverCoverage as C, FailoverKind, Position};
        let with = |f: &dyn Fn(&mut crate::serve::proto::FailoverEvent)| {
            let mut m = map();
            let mut e = pending("p3", "a", 2);
            f(&mut e);
            m.failovers.push(e);
            validate(&m, true)
        };
        with(&|e| {
            e.replica_acks = 1;
            e.set_coverage(C::NotCovered);
            e.lost_from = Some(Position { seqno: 7, n: 0 });
        })
        .unwrap();
        with(&|e| {
            e.replica_acks = 1;
            e.set_coverage(C::Covered);
        })
        .unwrap();
        refused(
            with(&|e| e.set_coverage(C::Covered)),
            "claims coverage Covered with replica_acks 0",
        );
        refused(
            with(&|e| {
                e.replica_acks = 1;
                e.set_coverage(C::Covered);
                e.lost_from = Some(Position { seqno: 7, n: 0 });
            }),
            "names lost_from",
        );
        refused(
            with(&|e| {
                e.set_kind(FailoverKind::Writer);
                e.set_state(crate::serve::proto::FailoverState::Done);
                e.replica_acks = 1;
            }),
            "can't carry replica_acks",
        );
    }

    #[test]
    fn uses_failover_sees_every_failover_field() {
        assert!(!uses_failover(&map()));
        let mut m = map();
        m.failovers.push(pending("p3", "a", 2));
        assert!(uses_failover(&m));
        let mut m = map();
        p3(&mut m).set_failover(crate::serve::proto::FailoverMode::Off);
        assert!(uses_failover(&m));
        let mut m = map();
        p3(&mut m).failover_count = 1;
        assert!(uses_failover(&m));
    }

    // D331 PR 5: MOVE_PHASE_ABORTING is out of the phases' order (above CLEANING and PR 6's
    // AWAITING_OUTCOMES in number), so each predicate places it explicitly: before the
    // commit point and inactive.
    #[test]
    fn aborting_is_before_the_commit_point_and_inactive_in_every_phase_predicate() {
        use MovePhase::*;
        assert!(Aborting as i32 > Cleaning as i32);
        // (phase, committed, target_serves, before_commit, follows)
        for (p, c, t, b, f) in [
            (Unspecified, false, false, false, false),
            (Copying, false, false, true, true),
            (CatchingUp, false, false, true, true),
            (HandingOver, false, false, true, true),
            (HandedOver, true, false, false, true),
            (Cleaning, true, true, false, false),
            (Aborting, false, false, false, false),
        ] {
            assert_eq!(committed(p), c, "committed({p:?})");
            assert_eq!(target_serves(p), t, "target_serves({p:?})");
            assert_eq!(before_commit(p), b, "before_commit({p:?})");
            assert_eq!(follows(p), f, "follows({p:?})");
        }
    }

    // map.rs's sites: the holder check, the handed-over pair, `final_seqno` and
    // `source_epoch_holds` read an aborting record as its source still holding the range.
    #[test]
    fn an_aborting_move_is_checked_as_its_source_holding_the_range() {
        let mut m = moving(MovePhase::Aborting);
        validate(&m, true).unwrap();
        // An abort from HANDING_OVER keeps its final_seqno.
        m.moves[0].final_seqno = 9;
        validate(&m, true).unwrap();
        let mut handed = m.clone();
        handed.tables[0] = handed_over(&handed.tables[0], b"c", Some(b"f"), "p2");
        refused(validate(&handed, true), "the source holds it");
        let mut pair = m.clone();
        pair.moves[0].handed_over_version = 1;
        refused(validate(&pair, true), "from HANDED_OVER on, only then");
        let mut r = m.moves[0].clone();
        r.from_epoch = 3;
        assert!(source_epoch_holds(&r, 3));
        assert!(!source_epoch_holds(&r, 4));
        // A whole-partition move is aborted by removing it.
        refused(
            validate(&node_move(MovePhase::Aborting, 2), true),
            "not through ABORTING",
        );
    }

    #[test]
    fn a_move_aborts_from_before_its_commit_point_and_stays_aborting_until_removed() {
        let at = |phase: MovePhase, version: u64| {
            let mut m = moving(phase);
            m.map_version = version;
            m
        };
        for p in [
            MovePhase::Copying,
            MovePhase::CatchingUp,
            MovePhase::HandingOver,
        ] {
            validate_change(&at(p, 1), &at(MovePhase::Aborting, 2)).unwrap();
        }
        // It stays, or goes; never on, or back.
        validate_change(&at(MovePhase::Aborting, 1), &at(MovePhase::Aborting, 2)).unwrap();
        let mut gone = map();
        gone.map_version = 2;
        validate_change(&at(MovePhase::Aborting, 1), &gone).unwrap();
        for p in [
            MovePhase::Copying,
            MovePhase::CatchingUp,
            MovePhase::HandingOver,
            MovePhase::HandedOver,
            MovePhase::Cleaning,
        ] {
            refused(
                validate_change(&at(MovePhase::Aborting, 1), &at(p, 2)),
                "only stay ABORTING",
            );
        }
        // Not from the commit point on.
        let mut handed = at(MovePhase::HandedOver, 5);
        handed.moves[0].handed_over_version = 5;
        handed.tables[0] = handed_over(&handed.tables[0], b"c", Some(b"f"), "p2");
        handed.partitions[0].epoch = 2;
        let mut aborting = handed.clone();
        aborting.map_version = 6;
        aborting.moves[0].phase = MovePhase::Aborting as i32;
        refused(
            validate_change(&handed, &aborting),
            "only a move before its commit point",
        );
        // It never starts aborting.
        refused(
            validate_change(&map(), &at(MovePhase::Aborting, 2)),
            "start at COPYING",
        );
    }

    #[test]
    fn every_range_moves_start_and_abort_needs_the_aborting_feature() {
        let at = |phase: MovePhase| moving(phase);
        assert!(starts_range_move(&map(), &at(MovePhase::Copying)));
        assert!(!starts_range_move(
            &at(MovePhase::Copying),
            &at(MovePhase::CatchingUp)
        ));
        assert!(starts_range_move(
            &at(MovePhase::CatchingUp),
            &at(MovePhase::Aborting)
        ));
        assert!(!starts_range_move(
            &at(MovePhase::Aborting),
            &at(MovePhase::Aborting)
        ));
        assert!(!starts_range_move(
            &map(),
            &node_move(MovePhase::Copying, 2)
        ));
    }
}

#[cfg(test)]
mod two_steps {
    use super::super::proto::{FailoverEvent, FailoverKind, FailoverState, Partition};
    use super::*;

    fn with(replicas: &[&str], k: u32) -> ClusterMap {
        ClusterMap {
            map_version: 4,
            partitions: vec![Partition {
                id: "p1".into(),
                node: "c".into(),
                epoch: 2,
                history_epoch: 1,
                replicas: replicas.iter().map(|r| (*r).into()).collect(),
                replica_acks: k,
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    /// D335 PR 3b: adding a replica or lowering k is safe at once; removing one, or raising
    /// k (from 0 too), is refused, naming its two-step form; the two-step form passes, and a
    /// new epoch isn't checked.
    #[test]
    fn a_removal_or_a_raise_takes_two_steps_and_an_addition_or_a_cut_doesnt() {
        let now = with(&["a", "b"], 1);
        assert!(config_transition(&now, &with(&["a", "b", "d"], 1)).is_ok());
        assert!(config_transition(&now, &with(&["a", "b"], 0)).is_ok());
        let why = config_transition(&now, &with(&["b"], 1)).unwrap_err();
        assert!(why.contains("replica a would leave at once"), "{why}");
        assert!(why.contains("list it in replicas_leaving"), "{why}");
        assert!(why.contains("--force"), "{why}");
        let why = config_transition(&now, &with(&["a", "b"], 2)).unwrap_err();
        assert!(why.contains("set replica_acks_failover to 1"), "{why}");
        let why = config_transition(&with(&["a"], 0), &with(&["a"], 1)).unwrap_err();
        assert!(why.contains("from 0 to 1"), "{why}");
        // At k = 0 a failover claims nothing: a removal is safe.
        assert!(config_transition(&with(&["a", "b"], 0), &with(&["b"], 0)).is_ok());
        // The two-step forms.
        let mut leaving = with(&["b"], 1);
        leaving.partitions[0].replicas_leaving = vec!["a".into()];
        assert!(config_transition(&now, &leaving).is_ok());
        let mut raising = with(&["a", "b"], 2);
        raising.partitions[0].replica_acks_failover = Some(1);
        assert!(config_transition(&now, &raising).is_ok());
        // Ending the first step by hand is refused too: the writer ends it, once settled.
        assert!(config_transition(&leaving, &with(&["b"], 1)).is_err());
        assert!(config_transition(&raising, &with(&["a", "b"], 2)).is_err());
        // A new epoch (a move) starts the count over.
        let mut moved = with(&["b"], 1);
        moved.partitions[0].epoch = 3;
        assert!(config_transition(&now, &moved).is_ok());
        // A promote takes its copy out in the map that records it pending.
        let mut promoting = with(&["b"], 1);
        let mut e = FailoverEvent {
            partition: "p1".into(),
            from: "c".into(),
            to: "a".into(),
            to_epoch: 3,
            ..Default::default()
        };
        e.set_kind(FailoverKind::Partition);
        e.set_state(FailoverState::Pending);
        promoting.failovers.push(e);
        assert!(config_transition(&now, &promoting).is_ok());
    }

    /// D335 PR 3b: a forced map's unsafe change is made the first step: each dropped
    /// replica leaves (a node the map drops too included), and a raise keeps the old k for
    /// failover.
    #[test]
    fn a_forced_unsafe_change_becomes_its_first_step() {
        let now = with(&["a", "b"], 1);
        let mut next = with(&["b"], 2);
        let kept = force_first_step(&now, &mut next);
        assert_eq!(kept.len(), 2, "{kept:?}");
        assert_eq!(next.partitions[0].replicas_leaving, ["a"]);
        assert_eq!(next.partitions[0].replica_acks_failover, Some(1));
        assert!(config_transition(&now, &next).is_ok());
        // A safe change is left as it is.
        let mut safe = with(&["a", "b", "d"], 1);
        assert!(force_first_step(&now, &mut safe).is_empty());
        assert!(safe.partitions[0].replicas_leaving.is_empty());
    }

    /// The map refuses a leaving replica that is also a replica, P's owner, or listed twice,
    /// and a failover k above the replicas and those leaving; it keeps one whose node the map
    /// dropped (a forced removal).
    #[test]
    fn replicas_leaving_are_checked_and_may_name_a_dropped_node() {
        let base = |leaving: &[&str], kf: Option<u32>| {
            let mut m = ClusterMap {
                cluster_id: "c1".into(),
                map_version: 1,
                nodes: ["a", "b", "c"]
                    .into_iter()
                    .map(|id| super::super::proto::Node {
                        id: id.into(),
                        address: format!("127.0.0.1:{}", 7000 + id.as_bytes()[0] as u16),
                        ..Default::default()
                    })
                    .collect(),
                ..with(&["b"], 1)
            };
            m.partitions[0].replicas_leaving = leaving.iter().map(|r| (*r).into()).collect();
            m.partitions[0].replica_acks_failover = kf;
            m
        };
        let err = |m: &ClusterMap| validate(m, true).err().unwrap_or_default();
        assert!(err(&base(&["b"], None)).contains("both as a replica and as leaving"));
        assert!(err(&base(&["c"], None)).contains("listed as a replica leaving it"));
        assert!(err(&base(&["a", "a"], None)).contains("as leaving twice"));
        assert!(err(&base(&["a"], Some(3))).contains("replica_acks_failover 3"));
        assert!(
            !err(&base(&["gone"], Some(1))).contains("leaving"),
            "{}",
            err(&base(&["gone"], Some(1)))
        );
        // #2341: the failover value is a raise's lower k, never above `replica_acks` (1
        // here): a failover would count fewer answers than the writes answered now need.
        assert_eq!(err(&base(&["a"], Some(1))), "");
        assert_eq!(err(&base(&["a"], Some(0))), "");
        let why = err(&base(&["a"], Some(2)));
        assert!(
            why.contains("replica_acks_failover 2 is above its replica_acks 1"),
            "{why}"
        );
    }
}
