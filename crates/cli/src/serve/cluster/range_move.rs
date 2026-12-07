//! D331 PR 5: the range move's driver, `phdb cluster move-range` (the design note,
//! `.coord/ai1249-d331-pr5-design.md`). It moves the phases; what each phase runs on the
//! nodes is PR 2–4b's and this PR's node side (the fence's seqno, the drops):
//!
//! 0. **Plan:** the partitions, the range inside one of S's, no move naming either, no
//!    co-location group or following index.
//! 1. **COPYING:** one map change adds the record, with S's and T's epochs.
//! 2. **The copy:** until T reports it done.
//! 3. **CATCHING_UP:** until T's catch-up lags S by a second at most, and S holds no share
//!    in doubt (the partition's count, simp724's pre-check).
//! 4. **HANDING_OVER:** S fences the range; once it reports its fence's seqno (its drain
//!    and range-scoped in-doubt wait), the record takes it as `final_seqno`, and T applies
//!    through it. A fence that doesn't report within [`FENCE_BOUND`] aborts the move, so
//!    writes aren't held by a stuck share (simp724).
//! 5. **HANDED_OVER**, the commit point: the placement gives the range to T, and S's epoch
//!    rises past any promote's floor.
//! 6. **Never both** (D331): CLEANING only once S took that map (its node holds it, and S
//!    is at the raised epoch), or S's old lease has provably ended: a majority holds the map
//!    (whose nodes refuse S's renewals at its old epoch) and a majority of the nodes grant
//!    S's partition to S's node no more.
//! 7. **CLEANING:** T serves; S drops its copy and says so (`dropped`); the record goes.
//!
//! Before the commit point a move aborts on S's or T's epoch moving (a failover), T's
//! follower stopping, or S's hold lapsing: the record goes to ABORTING, T drops its copy
//! (its reconcile), and the record goes. Each step reads the record's phase, so a rerun goes
//! on from where the map is. Every map change is the writer's own (`set_map` in process
//! when run by the writer).

use std::time::Duration;

use super::cli::NodeArgs;
use super::map;
use super::moving::{At, Start, Waiting, map_now, set_record};
use crate::exit::Failure;
use crate::output::Report;
use crate::serve::proto::{
    ClusterMap, LocalPartition, MoveKind, MovePhase, MoveStatus, NodeStatus, RangeMove,
};

/// The most a source's fence may take to report its seqno (its drain, and the shares in
/// doubt on the range) before the move aborts and lifts it (simp724's bounded wait).
pub(super) const FENCE_BOUND: Duration = Duration::from_secs(30);

/// The most the whole of HANDING_OVER may take on a running driver, its fence's drain
/// included, before the move aborts and lifts the fence (#2160): with the catch-up within
/// [`CATCH_UP_LAG_MS`] at its start, the target applies through the fence's seqno in
/// moments, so a wait this long is a target that can't (its node down, its follower
/// stopped) and the range's writes shouldn't stay refused for it.
pub(super) const HANDING_OVER_BOUND: Duration = Duration::from_secs(60);

/// How long the map's writer lets a record sit at HANDING_OVER, since it first saw it there,
/// before it aborts it as orphaned (#2160): no driver bounds it any more (its command was
/// killed or timed out), and nothing on the nodes lifts the fence. Above a running driver's
/// [`HANDING_OVER_BOUND`], so it never races one that's still within its own.
pub(super) const ORPHANED_HAND_OVER: Duration = Duration::from_secs(120);

/// The catch-up's lag at which the source fences the range: the fence stalls the range's
/// writes about this long while the target closes the gap (simp724's bound).
const CATCH_UP_LAG_MS: u64 = 1_000;

/// The CATCHING_UP gate's measure (#2330), on the driver's clock alone: each poll notes
/// when it asked S and the head S reported. Once T's applied seqno reaches a head S had at
/// `t`, T is at most `now - t` behind it. No node's clock is compared with another's.
#[derive(Debug, Default)]
pub(super) struct CatchUp {
    /// (when the driver asked S, S's head), oldest first: the latest at or below T's
    /// applied seqno, and every one after it.
    samples: std::collections::VecDeque<(tokio::time::Instant, u64)>,
}

/// The most samples [`CatchUp`] keeps, about two minutes of polls: a target further behind
/// reads as behind by more than the window.
const CATCH_UP_SAMPLES: usize = 600;

impl CatchUp {
    /// S reported `head` when asked at `asked` (0 from an older S: nothing noted).
    pub(super) fn note(&mut self, asked: tokio::time::Instant, head: u64) {
        if head == 0 {
            return;
        }
        self.samples.push_back((asked, head));
        if self.samples.len() > CATCH_UP_SAMPLES {
            self.samples.pop_front();
        }
    }

    /// Whether the window is full: a target that has reached no sample is then further
    /// behind than the window, not merely behind the heads noted so far.
    pub(super) fn full(&self) -> bool {
        self.samples.len() >= CATCH_UP_SAMPLES
    }

    /// How far T, at `applied`, is behind S at most: since the latest sample whose head it
    /// has reached. `None` while it has reached none.
    pub(super) fn lag(
        &mut self,
        applied: u64,
        now: tokio::time::Instant,
    ) -> Option<std::time::Duration> {
        let reached = self.samples.iter().rposition(|(_, h)| *h <= applied)?;
        self.samples.drain(..reached);
        Some(now.saturating_duration_since(self.samples[0].0))
    }
}

/// D335 PR 3c: the replica-ack wait of a move into `r.to`, from T's line and its status.
pub(super) struct AckWait {
    /// T has replica acks (`replica_acks >= 1`).
    covered: bool,
    /// T's acked frontier (`LocalPartition.acked_position`).
    acked: Option<crate::serve::acks::Pos>,
    /// T's `MoveStatus.acks_target`.
    target: Option<crate::serve::acks::Pos>,
}

impl AckWait {
    pub(super) fn of(
        m: &ClusterMap,
        r: &RangeMove,
        t_lp: Option<&LocalPartition>,
        t: Option<&MoveStatus>,
    ) -> Self {
        Self {
            covered: m
                .partitions
                .iter()
                .any(|p| p.id == r.to && p.replica_acks >= 1),
            acked: t_lp
                .and_then(|lp| lp.acked_position.as_ref())
                .map(Into::into),
            target: t.and_then(|t| t.acks_target.as_ref()).map(Into::into),
        }
    }

    /// `None` when T has no replica acks (no wait); else T's target, if it reports one (an
    /// older T, or one not there yet, reports none: not reached).
    pub(super) fn covered(&self) -> Option<Option<crate::serve::acks::Pos>> {
        self.covered.then_some(self.target)
    }

    /// T's replicas acknowledged `p`.
    pub(super) fn acked_through(&self, p: crate::serve::acks::Pos) -> bool {
        self.acked.is_some_and(|a| a >= p)
    }

    fn acked_text(&self) -> String {
        self.acked.map_or_else(|| "nothing".to_owned(), pos_text)
    }

    fn target_text(&self) -> String {
        self.target.map_or_else(
            || "a position the target hasn't reported".to_owned(),
            pos_text,
        )
    }
}

/// A feed position as the wait lines show it.
fn pos_text(p: crate::serve::acks::Pos) -> String {
    if p.n == 0 {
        format!("seqno {}", p.seqno)
    } else {
        format!("seqno {} + {}", p.seqno, p.n)
    }
}

/// D335 PR 3c: why the move `r` would lose its range's cover in `m` (§8b), if it would.
fn less_covered_in(m: &ClusterMap, r: &RangeMove) -> Option<String> {
    let part = |id: &str| m.partitions.iter().find(|p| p.id == id);
    map::less_covered(part(&r.from)?, part(&r.to)?)
}

/// #2340: where partition `p`'s `ASYNC` fallback began, if its owner's line `lp` says it's in
/// one and `m` still gives it replica acks for failover (at 0 it claims no cover, so a move
/// loses nothing, and the writer's check passes it too).
pub(super) fn degraded(
    m: &ClusterMap,
    p: &str,
    lp: Option<&LocalPartition>,
) -> Option<crate::serve::acks::Pos> {
    m.partitions
        .iter()
        .find(|q| q.id == p)
        .filter(|q| map::failover_acks(q) >= 1)?;
    lp.and_then(|lp| lp.degraded_from.as_ref()).map(Into::into)
}

/// #2340: a move's wait line while its partition `p` is in its `ASYNC` fallback.
pub(super) fn fallback_wait(p: &str, from: crate::serve::acks::Pos) -> String {
    format!(
        "{p} is in its ASYNC fallback, answering writes without replica acks from position \
         {}: the move waits until its replicas are back and it's clear, as a move would \
         otherwise lose the record of what it acknowledged uncovered (phdb cluster status \
         shows degraded_from)",
        super::failover::shown(from)
    )
}

/// What to move: `[start, end)` of `table` from partition `from` to partition `to`.
#[derive(Debug, Clone)]
pub(super) struct Spec {
    pub table: String,
    pub from: String,
    pub to: String,
    /// The range's ends as the command gave them (`None`: the end of `from`'s range).
    pub start: Option<Vec<u8>>,
    pub end: Option<Vec<u8>>,
}

/// A move's plan ([`plan`]): what it would copy, and for how long.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Plan {
    /// The bytes it copies: the caller's estimate, else S's whole file ([`Bound`]).
    pub bytes: u64,
    pub bound: Bound,
    /// The copy's time at S's node's `--move-rate-bytes`.
    pub copy: Duration,
    /// S's writes over the copy, which its change-feed hold keeps (its device bytes written
    /// a second, flushes and compactions included: an over-estimate).
    pub retained: u64,
}

/// What a plan's bytes are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Bound {
    /// The caller's estimate of the range's own bytes (the balancer's tablets survey).
    Estimate,
    /// S's whole file, an upper bound: nothing reports one range's bytes (the coordinator's
    /// ruling for 1.3.0).
    WholePartition,
}

/// Why a move isn't started now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Skip {
    /// S's node is at its `--max-move-followers`: retry-safe, later.
    Busy(String),
    /// The copy would outrun S's `--move-retention-cap`.
    Fit(String),
    /// S, its node or its numbers aren't known (no status, an older node).
    Unknown(String),
}

/// Step 0's plan for a move (or a split) out of partition `from` (design §1): pure. The copy
/// time from `bytes` (else S's whole file) at S's node's `--move-rate-bytes`, and S's writes
/// over it (`write_bytes_rate`: absent is unknown, 0 idle) against `--move-retention-cap`;
/// a `Busy` past `--max-move-followers`, counting the moves the map has copying from S's
/// node.
pub(super) fn plan(
    m: &ClusterMap,
    statuses: &std::collections::HashMap<String, NodeStatus>,
    from: &str,
    bytes: Option<u64>,
) -> Result<Plan, Skip> {
    let node = m
        .partitions
        .iter()
        .find(|p| p.id == from)
        .map(|p| p.node.as_str())
        .ok_or_else(|| Skip::Unknown(format!("the map has no partition {from:?}")))?;
    // D336: a partition with an old owner's tail pending keeps its ranges until the tail is
    // replayed or discarded, which the map's change rules enforce; the balancer waits.
    if let Some(e) = map::pending_tail(m, from) {
        return Err(Skip::Busy(format!(
            "{from} has an old owner's tail pending (node {:?}'s, from its failover at epoch \
             {}): replay or discard it first",
            e.from, e.to_epoch
        )));
    }
    let st = statuses
        .get(node)
        .ok_or_else(|| Skip::Unknown(format!("node {node:?}, {from}'s, gave no status")))?;
    let lp = st
        .partitions
        .iter()
        .find(|lp| lp.id == from)
        .ok_or_else(|| Skip::Unknown(format!("node {node:?} doesn't list {from}")))?;
    if st.move_rate_bytes == 0 {
        return Err(Skip::Unknown(format!(
            "node {node:?} doesn't report its range-move limits (an older build)"
        )));
    }
    let on_node = |p: &str| m.partitions.iter().any(|q| q.id == p && q.node == node);
    let copying = m
        .moves
        .iter()
        .filter(|r| !map::node_move(r) && map::follows(map::phase(r)) && on_node(&r.from))
        .count();
    let max = st.max_move_followers as usize;
    if max > 0 && copying >= max {
        return Err(Skip::Busy(format!(
            "node {node:?} copies {copying} range moves already, its --max-move-followers"
        )));
    }
    let (bytes, bound) = match bytes {
        Some(b) => (b, Bound::Estimate),
        None => (lp.file_bytes, Bound::WholePartition),
    };
    let Some(writes) = lp.write_bytes_rate else {
        return Err(Skip::Unknown(format!(
            "node {node:?} doesn't report {from}'s write rate yet (its first load interval, \
             or an older build)"
        )));
    };
    // Capped: a size past a day's copy is refused anyway, and `from_secs_f64` must not
    // overflow (cli692's nit).
    let secs = (bytes as f64 / st.move_rate_bytes as f64).min(u32::MAX as f64);
    let copy = Duration::from_secs_f64(secs);
    let retained = (writes as f64 * secs) as u64;
    let cap = st.move_retention_cap;
    if cap > 0 && retained > cap {
        let of = match bound {
            Bound::Estimate => format!("the range's estimated {bytes} bytes"),
            Bound::WholePartition => format!(
                "{from}'s whole file, {bytes} bytes (an upper bound: nothing reports one \
                 range's bytes)"
            ),
        };
        return Err(Skip::Fit(format!(
            "copying {of} at {} bytes/s takes {}s, over which {from} writes about {retained} \
             bytes: past node {node:?}'s --move-retention-cap of {cap}",
            st.move_rate_bytes,
            copy.as_secs()
        )));
    }
    Ok(Plan {
        bytes,
        bound,
        copy,
        retained,
    })
}

/// The CLI's plan for a move out of `from` not yet recorded: S's node's status, then
/// [`plan`] with the whole-partition bound. A `Busy` is retry-safe; a fit names
/// `--skip-fit-check`, which `fit: false` (the operator's) skips.
async fn cli_plan(args: &NodeArgs, m: &ClusterMap, from: &str, fit: bool) -> Result<(), Failure> {
    let (node, address) = node_of(m, from)?;
    let at = At::new(args, node, address).await?;
    // S's write rate is reported once its first load interval ends (30 s at most, from its
    // open): wait for it rather than refuse a move just after a start.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(35);
    let st = loop {
        let st = at.status().await?;
        let rated = st
            .partitions
            .iter()
            .any(|lp| lp.id == from && lp.write_bytes_rate.is_some());
        if rated || tokio::time::Instant::now() >= deadline {
            break st;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let statuses = [(node.to_owned(), st)].into();
    match plan(m, &statuses, from, None) {
        Ok(_) => Ok(()),
        Err(Skip::Busy(why)) => Err(Failure::coded(
            pigeonhole::ErrorCode::Busy,
            format!("{why}: run it again once one finishes"),
        )),
        Err(Skip::Fit(_)) if !fit => Ok(()),
        Err(Skip::Fit(why)) => Err(Failure::usage(&format!(
            "{why}. A small range in a big partition fits: move it with --skip-fit-check"
        ))),
        Err(Skip::Unknown(why)) => Err(Failure::usage(&why)),
    }
}

/// `phdb cluster move-range`, the CLI's (record ids `range-<ms>`): [`plan`]ned first
/// (`fit: false` skips its fit check) unless the map records the move already.
/// With `allow_uncovered` (`--allow-uncovered`, D335 PR 3c), into a partition that covers
/// the range's writes on fewer replicas too.
pub(super) async fn run(
    args: &NodeArgs,
    spec: &Spec,
    timeout: Option<Duration>,
    fit: bool,
    allow_uncovered: bool,
) -> Result<Report, Failure> {
    let m = map_now(args).await?;
    if let Ok(range) = resolve(&m, spec)
        && record_for(&m, spec, &range).is_ok_and(|r| r.is_none())
    {
        cli_plan(args, &m, &spec.from, fit).await?;
    }
    run_as(
        args,
        spec,
        timeout,
        &Start {
            prefix: "range",
            allow_uncovered,
            ..Start::default()
        },
    )
    .await
}

/// `S`'s range of `spec.table` holding `spec`'s range, as `[start, end)` bytes: the
/// command's ends, or that range's own where it gave none. A usage error when the range
/// isn't inside one of `S`'s ranges, or is empty.
pub(super) fn resolve(m: &ClusterMap, spec: &Spec) -> Result<(Vec<u8>, Option<Vec<u8>>), Failure> {
    let t = m
        .tables
        .iter()
        .find(|t| t.name == spec.table)
        .ok_or_else(|| Failure::usage(&format!("the map places no table {:?}", spec.table)))?;
    let ranges = map::table_ranges(t);
    let start = spec.start.clone();
    let holding = ranges.iter().find(|(lo, hi, p)| {
        *p == spec.from
            && start
                .as_deref()
                .is_none_or(|s| s >= lo.as_slice() && hi.as_deref().is_none_or(|h| s < h))
    });
    let Some((lo, hi, _)) = holding else {
        return Err(Failure::usage(&format!(
            "partition {:?} holds no range of table {:?}{}",
            spec.from,
            spec.table,
            start
                .as_ref()
                .map(|s| format!(" at {:?}", String::from_utf8_lossy(s)))
                .unwrap_or_default()
        )));
    };
    let start = start.unwrap_or_else(|| lo.clone());
    let end = spec.end.clone().or_else(|| hi.clone());
    if end.as_deref().is_some_and(|e| e <= start.as_slice()) {
        return Err(Failure::usage(
            "the range is empty: its end isn't after its start",
        ));
    }
    if !map::inside(t, &start, end.as_deref(), &spec.from) {
        return Err(Failure::usage(&format!(
            "the range isn't inside one range of table {:?} that partition {:?} holds",
            spec.table, spec.from
        )));
    }
    Ok((start, end))
}

/// The record of a range move of `spec`'s partitions in `m`, if any: ours when its table,
/// partitions and range are `spec`'s (a rerun goes on with it), else another move in flight.
fn record_for<'m>(
    m: &'m ClusterMap,
    spec: &Spec,
    range: &(Vec<u8>, Option<Vec<u8>>),
) -> Result<Option<&'m RangeMove>, Failure> {
    let Some(r) = m.moves.iter().find(|r| {
        [&r.from, &r.to]
            .iter()
            .any(|p| **p == spec.from || **p == spec.to)
    }) else {
        return Ok(None);
    };
    let ours = !map::node_move(r)
        && r.table == spec.table
        && r.from == spec.from
        && r.to == spec.to
        && map::move_range(r).ok().as_ref() == Some(range)
        && map::phase(r) != MovePhase::Aborting;
    if ours {
        return Ok(Some(r));
    }
    Err(in_flight(r, "move"))
}

/// Move `r` is in flight, so `then` (a move, a split) waits for it: the error naming it.
pub(super) fn in_flight(r: &RangeMove, then: &str) -> Failure {
    Failure::usage(&format!(
        "move {:?} is in flight ({} of table {:?}, {:?} to {:?}, at {:?}): finish it (run it \
         again), or abort it before its commit point (phdb cluster move-range --abort {}), \
         then {then}",
        r.id,
        if map::node_move(r) {
            "a whole-partition move"
        } else {
            "a range move"
        },
        r.table,
        r.from,
        r.to,
        map::phase(r),
        r.id
    ))
}

/// The checks before a move starts (step 0), on the map as it is.
fn check(m: &ClusterMap, spec: &Spec) -> Result<(), Failure> {
    for p in [&spec.from, &spec.to] {
        if !m.partitions.iter().any(|q| q.id == *p) {
            return Err(Failure::usage(&format!("the map has no partition {p:?}")));
        }
    }
    if spec.from == spec.to {
        return Err(Failure::usage("a range moves to another partition"));
    }
    check_table(m, &spec.table)
}

/// Whether `table`'s ranges can move: the map places it, in no co-location group, and no
/// index follows it.
pub(super) fn check_table(m: &ClusterMap, table: &str) -> Result<(), Failure> {
    let t = m
        .tables
        .iter()
        .find(|t| t.name == table)
        .ok_or_else(|| Failure::usage(&format!("the map places no table {table:?}")))?;
    if !t.group.is_empty() {
        return Err(Failure::usage(&format!(
            "table {table:?} is in co-location group {:?}: its ranges move with the group's, \
             which range moves don't do",
            t.group
        )));
    }
    if m.indexes.iter().any(|i| i.follows == table) {
        return Err(Failure::usage(&format!(
            "an index follows table {table:?}: its ranges don't move"
        )));
    }
    Ok(())
}

/// Node `id`'s address, as `m` gives it.
fn node_of_id<'m>(m: &'m ClusterMap, id: &str) -> Result<(&'m str, &'m str), Failure> {
    m.nodes
        .iter()
        .find(|n| n.id == id)
        .map(|n| (n.id.as_str(), n.address.as_str()))
        .ok_or_else(|| Failure::usage(&format!("the map has no node {id:?}")))
}

/// A partition's node, as `m` gives it.
pub(super) fn node_of<'m>(m: &'m ClusterMap, p: &str) -> Result<(&'m str, &'m str), Failure> {
    let node = m
        .partitions
        .iter()
        .find(|q| q.id == p)
        .map(|q| q.node.as_str())
        .ok_or_else(|| Failure::usage(&format!("the map has no partition {p:?}")))?;
    let address = m
        .nodes
        .iter()
        .find(|n| n.id == node)
        .map(|n| n.address.as_str())
        .ok_or_else(|| Failure::usage(&format!("the map has no node {node:?}")))?;
    Ok((node, address))
}

/// Partition `p`'s line on its node, and move `id`'s status there, if it lists them.
pub(super) async fn side(
    args: &NodeArgs,
    m: &ClusterMap,
    p: &str,
    id: &str,
) -> Result<(Option<LocalPartition>, Option<MoveStatus>), Failure> {
    let (node, address) = node_of(m, p)?;
    let lp = At::new(args, node, address).await?.local(p).await?;
    let ms = lp
        .as_ref()
        .and_then(|lp| lp.moves.iter().find(|s| s.id == id).cloned());
    Ok((lp, ms))
}

/// [`run`], started as `start` says.
pub(super) async fn run_as(
    args: &NodeArgs,
    spec: &Spec,
    timeout: Option<Duration>,
    start: &Start<'_>,
) -> Result<Report, Failure> {
    let m = map_now(args).await?;
    check(&m, spec)?;
    let range = resolve(&m, spec)?;
    let id = match record_for(&m, spec, &range)? {
        Some(r) => r.id.clone(),
        None => {
            // D335 PR 3c (§8b): not into a partition that covers the range's writes on
            // fewer replicas, unless forced.
            let part = |id: &str| m.partitions.iter().find(|p| p.id == id);
            if !start.allow_uncovered
                && let (Some(s), Some(t)) = (part(&spec.from), part(&spec.to))
                && let Some(why) = map::less_covered(s, t)
            {
                return Err(Failure::usage(&format!(
                    "{why}. Move it with --allow-uncovered to go ahead anyway"
                )));
            }
            begin(args, &m, spec, &range, start).await?
        }
    };
    drive(args, &id, timeout, start.allow_uncovered).await?;
    Ok(super::cli::report(
        "cluster move-range",
        vec![
            ("move", id.into()),
            ("table", spec.table.clone().into()),
            ("from", spec.from.clone().into()),
            ("to", spec.to.clone().into()),
        ],
        serde_json::json!({}),
    ))
}

/// Step 1: the record at COPYING, with S's and T's epochs and `start`'s change.
async fn begin(
    args: &NodeArgs,
    m: &ClusterMap,
    spec: &Spec,
    range: &(Vec<u8>, Option<Vec<u8>>),
    how: &Start<'_>,
) -> Result<String, Failure> {
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());
    let id = format!("{}-{ms}", how.prefix);
    let epoch = |m: &ClusterMap, p: &str| {
        m.partitions
            .iter()
            .find(|q| q.id == p)
            .map_or(0, |q| q.epoch)
    };
    let (from_epoch, to_epoch) = (epoch(m, &spec.from), epoch(m, &spec.to));
    let start = |now: &ClusterMap| {
        // The partitions where this run read them, or nothing changes.
        if epoch(now, &spec.from) != from_epoch || epoch(now, &spec.to) != to_epoch {
            return Err(Failure::usage(
                "the map changed under the move's start (a partition's epoch moved): check \
                 the map, then run the move again",
            ));
        }
        record_for(now, spec, range)?;
        let mut next = now.clone();
        let mut r = RangeMove {
            id: id.clone(),
            kind: MoveKind::Range as i32,
            table: spec.table.clone(),
            start: Some(map::canonical_key(&range.0)),
            end: range.1.as_deref().map(map::canonical_key),
            from: spec.from.clone(),
            to: spec.to.clone(),
            from_epoch,
            to_epoch,
            ..RangeMove::default()
        };
        r.set_phase(MovePhase::Copying);
        next.moves.push(r);
        if let Some(with) = how.with {
            with(&mut next)?;
        }
        Ok(next)
    };
    set_record(args, start).await?;
    if let Some(on) = how.on_started {
        on(&id);
    }
    eprintln!("phdb cluster move-range: move {id}: COPYING");
    Ok(id)
}

/// Drivers to stop, each by the `--node` URL it runs with and the phase it stops at, once
/// it reads the record there (a fault seam: each test's nodes have ports of their own).
#[cfg(test)]
pub(super) static STOP: std::sync::Mutex<Vec<(String, MovePhase)>> =
    std::sync::Mutex::new(Vec::new());

/// Each phase a driver read its record at, by the `--node` URL it runs with, when it first
/// read it there (an inspection seam, #2380): a test times a phase from these instead of
/// sampling the map, which can miss a short one.
#[cfg(test)]
pub(super) static PHASES: std::sync::Mutex<Vec<(String, MovePhase, tokio::time::Instant)>> =
    std::sync::Mutex::new(Vec::new());

/// The fault seam: in the tests, a driver listed in [`STOP`] ends here, as if killed, with
/// the record left at `phase` for a later run (or [`resume`]) to go on with.
fn stop_at(args: &NodeArgs, phase: MovePhase) -> Result<(), Failure> {
    #[cfg(test)]
    {
        let mut stops = STOP
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(i) = stops
            .iter()
            .position(|(n, p)| *n == args.node && *p == phase)
        {
            stops.remove(i);
            return Err(Failure::usage(&format!("stopped at {phase:?} (test)")));
        }
    }
    let _ = (args, phase);
    Ok(())
}

/// Sets record `id` by `f` in the next map: `Err` naming it when the map no longer has it.
async fn change(
    args: &NodeArgs,
    id: &str,
    f: impl Fn(&ClusterMap, &mut RangeMove) -> Result<(), Failure>,
) -> Result<(), Failure> {
    set_record(args, |now: &ClusterMap| {
        let mut next = now.clone();
        let i = next
            .moves
            .iter()
            .position(|r| r.id == id)
            .ok_or_else(|| gone(id))?;
        let mut r = next.moves[i].clone();
        f(now, &mut r)?;
        next.moves[i] = r;
        Ok(next)
    })
    .await
}

/// An abort of move `id` that found it past its commit point: it goes on to CLEANING, so
/// the range is the target's, and nothing is undone.
fn past_commit(id: &str) -> Failure {
    Failure::usage(&format!(
        "move {id} is past its commit point (its hand-over committed): it can't be aborted, \
         and it goes on to CLEANING; run phdb cluster move-range --resume {id} to drive it"
    ))
}

/// Removes record `id` in the next map (done, or an abort finished).
async fn remove(args: &NodeArgs, id: &str) -> Result<(), Failure> {
    set_record(args, |now: &ClusterMap| {
        let mut next = now.clone();
        next.moves.retain(|r| r.id != id);
        Ok(next)
    })
    .await
}

fn gone(id: &str) -> Failure {
    Failure::usage(&format!(
        "move {id}'s record is gone from the map (an abort, a restore or an operator's \
         change ended it): check the map"
    ))
}

/// Why the move must abort, if it must (before its commit point): S's or T's epoch moved,
/// T's follower stopped, or S's hold lapsed.
fn abort_reason(
    m: &ClusterMap,
    r: &RangeMove,
    s: Option<&MoveStatus>,
    t: Option<&MoveStatus>,
) -> Option<String> {
    let epoch = |p: &str| m.partitions.iter().find(|q| q.id == p).map(|q| q.epoch);
    if r.from_epoch != 0 && epoch(&r.from) != Some(r.from_epoch) {
        return Some(format!("its source {} failed over", r.from));
    }
    if r.to_epoch != 0 && epoch(&r.to) != Some(r.to_epoch) {
        return Some(format!("its target {} failed over", r.to));
    }
    if let Some(t) = t
        && !t.follower_error.is_empty()
    {
        return Some(format!(
            "its target's follower stopped: {}",
            t.follower_error
        ));
    }
    if s.is_some_and(|s| s.retention_lapsed) {
        return Some(format!(
            "its source {}'s change-feed hold lapsed (--move-retention-cap)",
            r.from
        ));
    }
    None
}

/// Runs move `id` from the phase its record is at to its end.
async fn drive(
    args: &NodeArgs,
    id: &str,
    timeout: Option<Duration>,
    allow_uncovered: bool,
) -> Result<(), Failure> {
    let mut fenced_since: Option<tokio::time::Instant> = None;
    // #2340: the writer's last refusal of the hand-over, while S's fallback held it.
    let mut writer_refused: Option<String> = None;
    let mut catch_up = CatchUp::default();
    // D335 PR 3c: T's feed head when the catch-up was first within the gate, which T's
    // replicas acknowledge before S fences (the wait before the fence).
    let mut pre_fence_acks: Option<crate::serve::acks::Pos> = None;
    // D335 PR 3c: whether this driver has passed CATCHING_UP's less-covered check once.
    let mut cover_checked = false;
    let mut wait = Waiting::new(
        format!("moving the range (move {id})"),
        timeout,
        format!(
            "The move goes on where the map records it: run the command again, or abort it \
             before its commit point (phdb cluster move-range --abort {id})"
        ),
    );
    let mut said = MovePhase::Unspecified;
    loop {
        let m = map_now(args).await?;
        let Some(r) = m.moves.iter().find(|r| r.id == id).cloned() else {
            // Done (or ended by someone else): done is CLEANING's removal.
            return Ok(());
        };
        let phase = map::phase(&r);
        if phase != said {
            eprintln!("phdb cluster move-range: move {id}: {phase:?}");
            said = phase;
            #[cfg(test)]
            PHASES
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((args.node.clone(), phase, tokio::time::Instant::now()));
            stop_at(args, phase)?;
        }
        // Past the commit point a side whose node doesn't answer is no answer, not a stop
        // (#2154, the coordinator's ruling): HANDED_OVER takes `never_both`'s majority path
        // without S, and CLEANING doesn't need T. Before it, the move still needs both.
        let past = map::committed(phase);
        // Before the ask: S's head at this moment is at most the one it reports (#2330).
        let s_asked = tokio::time::Instant::now();
        let (s_lp, s) = answered(wait.ask(side(args, &m, &r.from, id)).await?, past)?;
        let (t_lp, t) = answered(wait.ask(side(args, &m, &r.to, id)).await?, past)?;
        // D335 PR 3c (§8b): into a T with replica acks, T's replicas acknowledge the range's
        // copy before the fence, and its last writes before the hand-over.
        let acks = AckWait::of(&m, &r, t_lp.as_ref(), t.as_ref());
        if map::before_commit(phase)
            && let Some(why) = abort_reason(&m, &r, s.as_ref(), t.as_ref())
        {
            abort_record(args, &r, timeout).await?;
            return Err(Failure::usage(&format!(
                "move {id} aborted: {why}. The range stays on {}; run the move again to retry",
                r.from
            )));
        }
        match phase {
            MovePhase::Copying => {
                if let Some(t) = &t
                    && t.copy_done
                {
                    let snap = t.source_applied_seqno;
                    change(args, id, |_, r| {
                        r.set_phase(MovePhase::CatchingUp);
                        r.snapshot_seqno = snap;
                        Ok(())
                    })
                    .await?;
                    continue;
                }
                let copied = t.as_ref().map_or(0, |t| t.copied_bytes);
                let waiting = t
                    .as_ref()
                    .map(|t| t.follower_waiting.clone())
                    .filter(|w| !w.is_empty());
                wait.tick(&waiting.unwrap_or_else(|| format!("{copied} bytes copied")))
                    .await?;
            }
            MovePhase::CatchingUp => {
                // #2330: T's catch-up against S's head, on this driver's clock. An S from
                // before #2330 reports no head: no wait, as 1.3.0 to 1.3.2 didn't.
                let head = s.as_ref().map_or(0, |s| s.source_head_seqno);
                let old_source = s.is_some() && head == 0;
                catch_up.note(s_asked, head);
                let applied = t.as_ref().map_or(0, |t| t.source_applied_seqno);
                let lag = catch_up.lag(applied, tokio::time::Instant::now());
                let caught_up =
                    old_source || lag.is_some_and(|l| l <= Duration::from_millis(CATCH_UP_LAG_MS));
                // S not listed is not ready, never "no shares in doubt" (cli692's S4).
                let clear = s_lp.as_ref().is_some_and(|lp| lp.in_doubt == 0);
                // D335 PR 3c: a T that covers the range's writes on fewer replicas than S,
                // checked again before the fence (T's k may have dropped since the start).
                // On this driver's first pass it refuses and keeps the record: a resume or
                // rerun of a forced move without --allow-uncovered (cli692's Q1 on #2353).
                // Once past it, T's k dropped under this driver, and the move aborts.
                let first = !std::mem::replace(&mut cover_checked, true);
                if !allow_uncovered && let Some(why) = less_covered_in(&m, &r) {
                    if first {
                        return Err(Failure::usage(&format!(
                            "move {id}: {why}. The move stays at CATCHING_UP, unfenced: run it \
                             again with --allow-uncovered to go ahead, or abort it (phdb \
                             cluster move-range --abort {id})"
                        )));
                    }
                    abort_record(args, &r, timeout).await?;
                    return Err(Failure::usage(&format!(
                        "move {id} aborted: {why}. The range stays on {}; move it with \
                         --allow-uncovered to go ahead anyway",
                        r.from
                    )));
                }
                // #2340: not while S is in its ASYNC fallback. The hand-over raises S's epoch.
                // S's fallback carries over in process, but an S that reopens before its first
                // round at the new epoch starts it clear, and a later failover of S would
                // claim covered what S acknowledged without replica acks
                // (`check_no_fallback_lost`). Unfenced meanwhile; the writer refuses the
                // hand-over anyway.
                if let Some(from) = degraded(&m, &r.from, s_lp.as_ref()) {
                    wait.tick(&fallback_wait(&r.from, from)).await?;
                    continue;
                }
                if caught_up
                    && clear
                    && let Some(target) = acks.covered()
                {
                    // The wait before the fence: T's head when first caught up (an older T
                    // reports none: it waits, failing closed), then its replicas' acks.
                    if pre_fence_acks.is_none() {
                        pre_fence_acks = target;
                    }
                    if !pre_fence_acks.is_some_and(|p| acks.acked_through(p)) {
                        let of = pre_fence_acks.map_or_else(
                            || "a position the target hasn't reported".to_owned(),
                            pos_text,
                        );
                        wait.tick(&format!(
                            "the target's replicas acknowledge its copy: through {} of {of}",
                            acks.acked_text()
                        ))
                        .await?;
                        continue;
                    }
                }
                if caught_up && clear {
                    change(args, id, |_, r| {
                        r.set_phase(MovePhase::HandingOver);
                        Ok(())
                    })
                    .await?;
                    fenced_since = Some(tokio::time::Instant::now());
                    continue;
                }
                let doubt = s_lp.as_ref().map_or_else(
                    || "the source unlisted".to_owned(),
                    |lp| format!("{} shares in doubt on the source", lp.in_doubt),
                );
                let behind = match lag {
                    _ if old_source => "the source reports no head (an older build)".to_owned(),
                    Some(l) => format!("the catch-up is within {} ms of the source", l.as_millis()),
                    None if catch_up.full() => format!(
                        "the catch-up is more than the last {CATCH_UP_SAMPLES} polls behind the \
                         source (it's at seqno {applied}, the source at {head})"
                    ),
                    None => format!(
                        "the catch-up hasn't reached the source's seqno {head} yet (it's at {applied})"
                    ),
                };
                wait.tick(&format!("{behind}; {doubt}")).await?;
            }
            MovePhase::HandingOver => {
                let since = *fenced_since.get_or_insert_with(tokio::time::Instant::now);
                if r.final_seqno == 0 {
                    let fence = s.as_ref().map_or(0, |s| s.fence_seqno);
                    if fence != 0 {
                        change(args, id, |_, r| {
                            if r.final_seqno == 0 {
                                r.final_seqno = fence;
                            }
                            Ok(())
                        })
                        .await?;
                        continue;
                    }
                    if since.elapsed() >= FENCE_BOUND {
                        abort_record(args, &r, timeout).await?;
                        return Err(Failure::usage(&format!(
                            "move {id} aborted: its source {}'s fence didn't drain within {:?} \
                             (a write still running, or a transaction share in doubt on the \
                             range: phdb cluster status shows them). The range takes writes \
                             again; run the move again to retry",
                            r.from, FENCE_BOUND
                        )));
                    }
                    wait.tick("the source's fence drains").await?;
                    continue;
                }
                let applied = t.as_ref().map_or(0, |t| t.source_applied_seqno);
                // D335 PR 3c: and, into a T with replica acks, its replicas acknowledged T's
                // head once it applied through `final_seqno` (the writer checks it too).
                let acked = match acks.covered() {
                    None => true,
                    Some(target) => target.is_some_and(|p| acks.acked_through(p)),
                };
                // #2340: S fell back since the fence (its other ranges take writes): wait,
                // under the bound below, rather than have the writer refuse the hand-over.
                let fell_back = degraded(&m, &r.from, s_lp.as_ref());
                if applied >= r.final_seqno && acked && fell_back.is_none() {
                    match hand_over(args, id).await {
                        Ok(()) => continue,
                        // The writer can't tell S clear (no majority of the nodes answers it
                        // so, say just after an epoch raise or with nodes down), or saw a
                        // fallback S's line didn't show yet: wait under the bound below, as
                        // for S's own line, rather than end fenced (cli692's N2 on #2350).
                        Err(f) if f.message().contains(super::degraded::FALLBACK_REFUSAL) => {
                            writer_refused = Some(f.message().to_owned());
                        }
                        Err(f) => return Err(f),
                    }
                }
                // #2160: the whole phase is bounded, not the drain alone, so a target that
                // can't apply through the fence's seqno doesn't keep the range's writes refused.
                if since.elapsed() >= HANDING_OVER_BOUND {
                    abort_record(args, &r, timeout).await?;
                    let what = match (&fell_back, &writer_refused) {
                        _ if applied < r.final_seqno => format!(
                            "its target {} didn't apply through the fence's seqno {} (it applied \
                             through {applied})",
                            r.to, r.final_seqno
                        ),
                        (Some(from), _) => format!(
                            "its source {} stayed in its ASYNC fallback (from position {})",
                            r.from,
                            super::failover::shown(*from)
                        ),
                        _ if !acked => format!(
                            "its target {}'s replicas didn't acknowledge its last writes (through \
                             {} of {})",
                            r.to,
                            acks.acked_text(),
                            acks.target_text()
                        ),
                        (None, Some(why)) => format!("the writer refused its hand-over ({why})"),
                        (None, None) => format!("its source {} didn't hand over", r.from),
                    };
                    return Err(Failure::usage(&format!(
                        "move {id} aborted: {what} within {:?}. The range takes writes again on \
                         {}; run the move again to retry",
                        HANDING_OVER_BOUND, r.from
                    )));
                }
                if let Some(from) = fell_back.filter(|_| applied >= r.final_seqno) {
                    wait.tick(&fallback_wait(&r.from, from)).await?;
                    continue;
                }
                if let Some(why) = writer_refused
                    .as_ref()
                    .filter(|_| acked && applied >= r.final_seqno)
                {
                    wait.tick(&format!("the writer refuses the hand-over: {why}"))
                        .await?;
                    continue;
                }
                if applied >= r.final_seqno {
                    // A wait, not a stall: under #2160's bound like the rest of the phase.
                    wait.tick(&format!(
                        "the target's replicas acknowledge its last writes: through {} of {}",
                        acks.acked_text(),
                        acks.target_text()
                    ))
                    .await?;
                    continue;
                }
                wait.tick(&format!(
                    "the target applied through {applied} of {}",
                    r.final_seqno
                ))
                .await?;
            }
            MovePhase::HandedOver => {
                if never_both(args, &m, &r).await? {
                    change(args, id, |_, r| {
                        r.set_phase(MovePhase::Cleaning);
                        Ok(())
                    })
                    .await?;
                    continue;
                }
                wait.tick("waiting for the source to take the hand-over, or its old lease to end")
                    .await?;
            }
            MovePhase::Cleaning => {
                if s.as_ref().is_some_and(|s| s.dropped) {
                    remove(args, id).await?;
                    return Ok(());
                }
                wait.tick(if s_lp.is_some() {
                    "the source drops its copy"
                } else {
                    "the source's node doesn't answer: its copy is dropped once it's back"
                })
                .await?;
            }
            MovePhase::Aborting => {
                abort_record(args, &r, timeout).await?;
                return Err(Failure::usage(&format!("move {id} was aborted")));
            }
            MovePhase::Unspecified => {
                return Err(Failure::usage(&format!(
                    "move {id}'s phase isn't one this build knows"
                )));
            }
        }
    }
}

/// A side's answer in [`drive`]: past the commit point (`past`), a node that doesn't answer
/// counts as no line and no status, and the phase goes on with the nodes that answer.
type Side = (Option<LocalPartition>, Option<MoveStatus>);
fn answered(r: Result<Side, Failure>, past: bool) -> Result<Side, Failure> {
    match r {
        Err(_) if past => Ok((None, None)),
        r => r,
    }
}

/// Step 5: the commit point, in one map change.
async fn hand_over(args: &NodeArgs, id: &str) -> Result<(), Failure> {
    set_record(args, |now: &ClusterMap| {
        let mut next = now.clone();
        let i = next
            .moves
            .iter()
            .position(|r| r.id == id)
            .ok_or_else(|| gone(id))?;
        let r = next.moves[i].clone();
        if map::phase(&r) != MovePhase::HandingOver {
            return Ok(next);
        }
        let (start, end) = map::move_range(&r).map_err(|e| Failure::usage(&e))?;
        for t in next.tables.iter_mut().filter(|t| t.name == r.table) {
            *t = map::handed_over(t, &start, end.as_deref(), &r.to);
        }
        let floor = super::promote::promote_floor(now, &r.from);
        for p in next.partitions.iter_mut().filter(|p| p.id == r.from) {
            p.epoch = p.epoch.max(floor) + 1;
        }
        let m = &mut next.moves[i];
        m.set_phase(MovePhase::HandedOver);
        m.handed_over_term = now.writer_term;
        m.handed_over_version = now.map_version + 1;
        Ok(next)
    })
    .await
}

/// Step 6's rule: S took the hand-over map (its node holds it, S at the raised epoch), or
/// a majority holds the map and a majority of the nodes no longer grant S's partition to
/// S's node (each of them refuses a renewal at S's old epoch).
async fn never_both(args: &NodeArgs, m: &ClusterMap, r: &RangeMove) -> Result<bool, Failure> {
    let (s_node, _) = node_of(m, &r.from)?;
    let raised = m
        .partitions
        .iter()
        .find(|p| p.id == r.from)
        .map_or(0, |p| p.epoch);
    let majority = m.nodes.len() / 2 + 1;
    let (mut holding, mut not_granting) = (0, 0);
    for n in &m.nodes {
        let Ok(at) = At::new(args, &n.id, &n.address).await else {
            continue;
        };
        let Ok(st) = at.status().await else {
            continue;
        };
        if n.id == s_node
            && st.map_version >= r.handed_over_version
            && st
                .partitions
                .iter()
                .any(|lp| lp.id == r.from && lp.epoch >= raised)
        {
            return Ok(true);
        }
        if st.map_version >= r.handed_over_version {
            holding += 1;
        }
        if n.id != s_node
            && !st
                .grants
                .iter()
                .any(|g| g.partition == r.from && g.holder == s_node && g.remaining_ms > 0)
        {
            not_granting += 1;
        }
    }
    Ok(holding >= majority && not_granting >= majority)
}

/// An abort before the commit point: the record to ABORTING, then gone once T has dropped
/// its copy (its reconcile, which also runs at T's next open if T is down: so the record
/// goes after `timeout` anyway, and T cleans up when it's back).
pub(super) async fn abort_record(
    args: &NodeArgs,
    r: &RangeMove,
    timeout: Option<Duration>,
) -> Result<(), Failure> {
    if map::before_commit(map::phase(r)) {
        // The record as the map has it now: a driver may have committed the hand-over since
        // the caller read it (audit120's point 2 on #2218, with the writer's duty an automatic
        // caller). Past the commit point the move can't be aborted, and nothing below runs.
        change(args, &r.id, |_, now| {
            if map::committed(map::phase(now)) {
                return Err(past_commit(&r.id));
            }
            if map::before_commit(map::phase(now)) {
                now.set_phase(MovePhase::Aborting);
            }
            Ok(())
        })
        .await?;
    }
    let split = is_split(r);
    let mut wait = Waiting::new(
        format!("waiting for {} to drop move {}'s copy", r.to, r.id),
        Some(timeout.unwrap_or(Duration::from_secs(60))),
        format!(
            "The record stays ABORTING, and the split's partition {} with it, until {} drops \
             what it copied: run phdb cluster move-range --abort {} again once its node is up",
            r.to, r.to, r.id
        ),
    );
    loop {
        let m = map_now(args).await?;
        if !m.moves.iter().any(|x| x.id == r.id) {
            return Ok(());
        }
        // A split's partition closed here was closed by this tail, past its drop: a rerun
        // after a stop there goes on (audit120's M1 on #2130), whatever its range drop got
        // to. Status reports the move's state on a closed partition too, from the map, and a
        // drop the close cut short stays undone there (main's Windows red on 0285e076f).
        // Before the commit point a split's partition holds only the move's copy (T serves
        // none of the range), and the tail below moves its whole file aside.
        let dropped = match side(args, &m, &r.to, &r.id).await {
            Ok((Some(lp), _))
                if split && lp.state() == crate::serve::proto::LocalPartitionState::Closed =>
            {
                true
            }
            Ok((_, Some(t))) => t.dropped,
            _ => false,
        };
        if dropped {
            break;
        }
        match wait.tick("the target drops its copy").await {
            Ok(()) => {}
            // A range move's target drops its copy at its next open if it's down (its
            // reconcile), so the record goes anyway. A split's partition goes with its
            // record, and only once it holds nothing (cli692's Must 5): the record stays.
            Err(e) if split => return Err(e),
            Err(_) => break,
        }
    }
    if !split {
        // Only a record still ABORTING goes (or one already gone): never one past its commit
        // point, whatever this caller read (audit120's point 2 on #2218).
        return set_record(args, |now: &ClusterMap| {
            if let Some(x) = now.moves.iter().find(|x| x.id == r.id)
                && map::committed(map::phase(x))
            {
                return Err(past_commit(&r.id));
            }
            let mut next = now.clone();
            next.moves.retain(|x| x.id != r.id);
            Ok(next)
        })
        .await;
    }
    // The split's partition: fenced and closed on its node, then the map drops it with the
    // record, then its file is moved aside. A stop between the map and the drop leaves a
    // marked, empty, unmapped file, which the node's reconcile moves aside.
    let m = map_now(args).await?;
    let (node, address) = node_of(&m, &r.to)?;
    let at = At::new(args, node, address).await?;
    // D335 PR 3c: the split's replica copies (§8b, simp724): its partition's replicas.
    let replicas: Vec<String> = m
        .partitions
        .iter()
        .find(|p| p.id == r.to)
        .map(|p| map::failover_replicas(p).cloned().collect())
        .unwrap_or_default();
    // A rerun after a stop past the close: a closed partition takes no fence, and needs
    // none (audit120's M1 on #2130). Close is Ok on a closed one.
    let closed = at
        .local(&r.to)
        .await?
        .is_some_and(|lp| lp.state() == crate::serve::proto::LocalPartitionState::Closed);
    if !closed {
        at.call(&r.to, "fence").await?;
    }
    at.call(&r.to, "close").await?;
    set_record(args, |now: &ClusterMap| {
        let mut next = now.clone();
        next.moves.retain(|x| x.id != r.id);
        next.partitions.retain(|p| p.id != r.to);
        Ok(next)
    })
    .await?;
    drop_unmapped(&at, &r.to).await?;
    // Then its replica copies, which closed with that map (D328). Nothing else moves an
    // unmapped copy aside: a node doesn't open it, and the split-file reconcile leaves a file
    // holding rows. So a replica node that doesn't answer, or a stop between the map and
    // these drops (a rerun finds no record), leaves its copy on that node, unserved, for
    // drop-partition (cli692's Q3 on #2353; the guide says so).
    for n in replicas {
        let Ok((_, address)) = node_of_id(&m, &n) else {
            continue;
        };
        match At::new(args, &n, address).await {
            Ok(at) => {
                if let Err(f) = drop_unmapped(&at, &r.to).await {
                    eprintln!(
                        "phdb cluster move-range: split {} aborted, but node {n:?} didn't move \
                         its replica copy of {} aside: {}. Run phdb cluster drop-partition {} \
                         --node <its URL> once it's back",
                        r.id,
                        r.to,
                        f.message(),
                        r.to
                    );
                }
            }
            Err(f) => eprintln!(
                "phdb cluster move-range: split {} aborted; node {n:?} doesn't answer ({}), \
                 so its replica copy of {} stays there, unserved. Run phdb cluster \
                 drop-partition {} --node <its URL> once it's back",
                r.id,
                f.message(),
                r.to,
                r.to
            ),
        }
    }
    Ok(())
}

/// Moves partition `p`'s files aside on `at`'s node once its map no longer places it there.
/// The node's reconcile on that map may have moved them aside first: no files is done. A
/// node that hasn't installed that map yet refuses the drop while its map still places the
/// partition: tried again until it has (audit120's S4, cli692's S1 on #2130).
async fn drop_unmapped(at: &At, p: &str) -> Result<(), Failure> {
    let until = tokio::time::Instant::now() + FENCE_BOUND;
    loop {
        match at.call(p, "drop").await {
            Ok(_) => return Ok(()),
            Err(f)
                if f.message()
                    .contains(&format!("has no files of partition {p}")) =>
            {
                return Ok(());
            }
            Err(f)
                if f.message().contains("still places partition")
                    && tokio::time::Instant::now() < until =>
            {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(f) => return Err(f),
        }
    }
}

/// Whether `r` is a split's move, whose target partition it created: its kind,
/// `MOVE_KIND_PARTITION`, set by the change that first records it (never the id or T's
/// shape). Every RANGE path takes it too: they test `map::node_move` only.
pub(super) fn is_split(r: &RangeMove) -> bool {
    r.kind == MoveKind::Partition as i32
}

/// What to split: `from`'s range of `table` holding `key`, from `key` to that range's end,
/// into a new partition `id` on node `node`.
#[derive(Debug, Clone)]
pub(super) struct SplitSpec {
    pub table: String,
    pub from: String,
    pub key: Vec<u8>,
    pub node: String,
    /// The new partition's id: without it, `<from>-<v>`, v the map version of the change
    /// that first records the split (see [`split_name`]).
    pub id: Option<String>,
    /// D335 PR 3c: the new partition's replica nodes (`--replica-nodes`). Without it, those
    /// of `from` where `from` has replica acks (none where it hasn't).
    pub replica_nodes: Option<Vec<String>>,
}

/// The new partition's epoch: its first.
const SPLIT_EPOCH: u64 = 1;

/// `phdb cluster split` (D331 PR 5): a range move of `[key, end)` of `from`'s range into a
/// new, empty partition on `--to`, created there before the map change that adds it,
/// [`plan`]ned first as [`run`]'s. Run again, it goes on with the split's record (record ids
/// `split-<ms>`).
pub(super) async fn split(
    args: &NodeArgs,
    spec: &SplitSpec,
    timeout: Option<Duration>,
    fit: bool,
) -> Result<Report, Failure> {
    let m = map_now(args).await?;
    if split_record(&m, spec).is_ok_and(|r| r.is_none()) {
        cli_plan(args, &m, &spec.from, fit).await?;
    }
    split_as(
        args,
        spec,
        timeout,
        &Start {
            prefix: "split",
            ..Start::default()
        },
    )
    .await
}

/// [`split`], started as `start` says (the balancer's: `bal-` ids, its event and history in
/// the change that records the split, `on_started` once it has).
pub(super) async fn split_as(
    args: &NodeArgs,
    spec: &SplitSpec,
    timeout: Option<Duration>,
    start: &Start<'_>,
) -> Result<Report, Failure> {
    let m = map_now(args).await?;
    let (id, new) = match split_record(&m, spec)? {
        Some(r) => (r.id.clone(), r.to.clone()),
        None => {
            split_check(&m, spec, &split_name(&m, spec))?;
            begin_split(args, spec, start).await?
        }
    };
    drive(args, &id, timeout, false).await?;
    Ok(super::cli::report(
        "cluster split",
        vec![
            ("move", id.into()),
            ("table", spec.table.clone().into()),
            ("from", spec.from.clone().into()),
            ("partition", new.into()),
            ("node", spec.node.clone().into()),
        ],
        serde_json::json!({}),
    ))
}

/// Runs the recorded range move or split `id` from its record's phase to its end: a new
/// writer finishing a move it has only the id of.
pub(super) async fn resume(
    args: &NodeArgs,
    id: &str,
    timeout: Option<Duration>,
) -> Result<(), Failure> {
    resume_with(args, id, timeout, false).await
}

/// [`resume`], with `--allow-uncovered` (D335 PR 3c) when `allow_uncovered`.
pub(super) async fn resume_with(
    args: &NodeArgs,
    id: &str,
    timeout: Option<Duration>,
    allow_uncovered: bool,
) -> Result<(), Failure> {
    // A typo, or a move that ended, isn't "done" (cli692's S3 on #2130).
    let m = map_now(args).await?;
    if !m.moves.iter().any(|r| r.id == id && !map::node_move(r)) {
        return Err(Failure::usage(&format!(
            "the map (version {}) records no range move {id:?}: it finished, was aborted, or \
             never started",
            m.map_version
        )));
    }
    drive(args, id, timeout, allow_uncovered).await
}

/// The new partition's id if the change recording the split lands next on `m`: the
/// command's, else `<from>-<v>` with v = `m`'s version + 1 (the coordinator's rule: fixed
/// once recorded, never reused, as map versions only grow).
fn split_name(m: &ClusterMap, spec: &SplitSpec) -> String {
    spec.id
        .clone()
        .unwrap_or_else(|| format!("{}-{}", spec.from, m.map_version + 1))
}

/// The split's own record in `m`, if a run of it started (a rerun goes on with it): a
/// split of `from`'s `table` from `key`, to a partition on `node`, not aborting.
fn split_record<'m>(m: &'m ClusterMap, spec: &SplitSpec) -> Result<Option<&'m RangeMove>, Failure> {
    let key = map::canonical_key(&spec.key);
    Ok(m.moves.iter().find(|r| {
        is_split(r)
            && r.from == spec.from
            && r.table == spec.table
            && r.start.as_ref() == Some(&key)
            && spec.id.as_ref().is_none_or(|id| *id == r.to)
            && m.partitions
                .iter()
                .any(|p| p.id == r.to && p.node == spec.node)
            && map::phase(r) != MovePhase::Aborting
    }))
}

/// Step 0 for a split: S, N and the new id `new`, not T (cli692's nit); the key strictly
/// inside one of S's ranges (at its start it would be a whole-range move).
/// D335 PR 3c (§8b): what the new partition of a split starts with, so the moved range keeps
/// its cover: its replica nodes, `replica_acks` and policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SplitCover {
    pub replicas: Vec<String>,
    pub replica_acks: u32,
    pub policy: i32,
}

/// The split's [`SplitCover`] on `m`: `--replica-nodes` if given, else, where `from` has
/// replica acks, its replica nodes less the new partition's own node (never one leaving,
/// D335 PR 3b); with `from`'s `replica_acks` and policy. Refused when fewer nodes than
/// `replica_acks` are left: the range would lose its cover.
pub(super) fn split_cover(m: &ClusterMap, spec: &SplitSpec) -> Result<SplitCover, Failure> {
    let p = m
        .partitions
        .iter()
        .find(|p| p.id == spec.from)
        .ok_or_else(|| Failure::usage(&format!("the map has no partition {:?}", spec.from)))?;
    let k = p.replica_acks;
    let replicas = match &spec.replica_nodes {
        Some(list) => {
            for (i, n) in list.iter().enumerate() {
                if !m.nodes.iter().any(|x| x.id == *n) {
                    return Err(Failure::usage(&format!(
                        "--replica-nodes: the map has no node {n:?}"
                    )));
                }
                if *n == spec.node {
                    return Err(Failure::usage(&format!(
                        "--replica-nodes: {n:?} is the node the new partition goes on (--to), \
                         which holds no replica of its own partition"
                    )));
                }
                if list[..i].contains(n) {
                    return Err(Failure::usage(&format!(
                        "--replica-nodes names {n:?} twice"
                    )));
                }
            }
            list.clone()
        }
        None if k >= 1 => p
            .replicas
            .iter()
            .filter(|r| **r != spec.node)
            .cloned()
            .collect(),
        None => Vec::new(),
    };
    if replicas.len() < k as usize {
        let why = if spec.replica_nodes.is_some() {
            format!("--replica-nodes names {}", replicas.len())
        } else {
            format!(
                "{:?} is one of {:?}'s replicas, leaving {}",
                spec.node,
                spec.from,
                replicas.len()
            )
        };
        return Err(Failure::usage(&format!(
            "partition {:?} has replica_acks {k}, and the split's new partition takes the same \
             to keep the moved range covered, so it needs at least {k} replica nodes: {why}. \
             Name them with --replica-nodes (D335)",
            spec.from
        )));
    }
    Ok(SplitCover {
        replicas,
        replica_acks: k,
        policy: p.replica_ack_policy,
    })
}

fn split_check(m: &ClusterMap, spec: &SplitSpec, new: &str) -> Result<(), Failure> {
    if !m.partitions.iter().any(|p| p.id == spec.from) {
        return Err(Failure::usage(&format!(
            "the map has no partition {:?}",
            spec.from
        )));
    }
    if !m.nodes.iter().any(|n| n.id == spec.node) {
        return Err(Failure::usage(&format!(
            "the map has no node {:?}",
            spec.node
        )));
    }
    check_table(m, &spec.table)?;
    split_cover(m, spec)?;
    if let Some(r) = m
        .moves
        .iter()
        .find(|r| r.from == spec.from || r.to == spec.from)
    {
        return Err(in_flight(r, "split"));
    }
    let named = if spec.id.is_some() {
        ""
    } else {
        ": give the new partition's id with --id"
    };
    if !map::id_ok(new) {
        return Err(Failure::usage(&format!(
            "{new:?} isn't a partition id: 1-64 of [a-z0-9_-], not starting with -{named}"
        )));
    }
    if m.partitions.iter().any(|p| p.id == new) {
        return Err(Failure::usage(&format!(
            "the map has a partition {new:?} already: a split makes a new one{named}"
        )));
    }
    let t = m
        .tables
        .iter()
        .find(|t| t.name == spec.table)
        .ok_or_else(|| Failure::usage(&format!("the map places no table {:?}", spec.table)))?;
    let holding = map::table_ranges(t).into_iter().find(|(lo, hi, p)| {
        *p == spec.from
            && spec.key.as_slice() >= lo.as_slice()
            && hi.as_deref().is_none_or(|h| spec.key.as_slice() < h)
    });
    match holding {
        None => Err(Failure::usage(&format!(
            "partition {:?} holds no range of table {:?} at {:?}",
            spec.from,
            spec.table,
            String::from_utf8_lossy(&spec.key)
        ))),
        Some((lo, _, _)) if lo == spec.key => Err(Failure::usage(&format!(
            "{:?} is where {:?}'s range of table {:?} starts: a split there moves the whole \
             range (phdb cluster move-range)",
            String::from_utf8_lossy(&spec.key),
            spec.from,
            spec.table
        ))),
        Some(_) => Ok(()),
    }
}

/// Step 1 for a split: N creates the new partition's file, marked with the record's id and
/// the map version v the change will carry, then one change, landing at exactly v, adds the
/// partition (on N, at [`SPLIT_EPOCH`]) and the record at COPYING, of kind PARTITION, with
/// `how`'s change. Each attempt names the partition for its own v ([`split_name`]); one the
/// map moved under records nothing, and N's reconcile moves its file aside once the map is
/// past v (audit120's point 1: never a file a landed change places). The record's id and
/// the new partition's.
pub(super) async fn begin_split(
    args: &NodeArgs,
    spec: &SplitSpec,
    how: &Start<'_>,
) -> Result<(String, String), Failure> {
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());
    let id = format!("{}-{ms}", how.prefix);
    for _ in 0..10 {
        let m = map_now(args).await?;
        let version = m.map_version + 1;
        let new = split_name(&m, spec);
        let new = new.as_str();
        split_check(&m, spec, new)?;
        let address = m
            .nodes
            .iter()
            .find(|n| n.id == spec.node)
            .map(|n| n.address.clone())
            .ok_or_else(|| Failure::usage(&format!("the map has no node {:?}", spec.node)))?;
        // D335 PR 3c: each of the new partition's replica nodes answers, to take its copy
        // (no node reports a budget for copies: only that it's up, as the coordinator ruled).
        for n in split_cover(&m, spec)?.replicas {
            let (_, at) = node_of_id(&m, &n)?;
            let up = At::new(args, &n, at).await;
            if let Err(f) = match up {
                Ok(at) => at.status().await.map(|_| ()),
                Err(f) => Err(f),
            } {
                return Err(Failure::usage(&format!(
                    "the split's new partition takes replica node {n:?}, which doesn't answer \
                     ({}): it couldn't take its copy. Bring it back, or name other nodes \
                     with --replica-nodes",
                    f.message()
                )));
            }
        }
        At::new(args, &spec.node, &address)
            .await?
            .create(&m.cluster_id, new, SPLIT_EPOCH, &id, version)
            .await?;
        let moved = std::sync::atomic::AtomicBool::new(false);
        let range = {
            let t = m.tables.iter().find(|t| t.name == spec.table);
            let end = t.and_then(|t| {
                map::table_ranges(t)
                    .into_iter()
                    .find(|(lo, hi, p)| {
                        *p == spec.from
                            && spec.key.as_slice() >= lo.as_slice()
                            && hi.as_deref().is_none_or(|h| spec.key.as_slice() < h)
                    })
                    .and_then(|(_, hi, _)| hi)
            });
            (spec.key.clone(), end)
        };
        let from_epoch = m
            .partitions
            .iter()
            .find(|p| p.id == spec.from)
            .map_or(0, |p| p.epoch);
        let landed = set_record(args, |now: &ClusterMap| {
            if now.map_version + 1 != version {
                moved.store(true, std::sync::atomic::Ordering::Relaxed);
                return Err(Failure::usage("the map moved under the split's start"));
            }
            split_check(now, spec, new)?;
            let cover = split_cover(now, spec)?;
            let mut next = now.clone();
            // D335 PR 3c (§8b): with its source's replica nodes, k and policy, in the change
            // that records the split; its copies bootstrap from it, empty.
            next.partitions.push(crate::serve::proto::Partition {
                id: new.to_owned(),
                node: spec.node.clone(),
                epoch: SPLIT_EPOCH,
                replicas: cover.replicas,
                replica_acks: cover.replica_acks,
                replica_ack_policy: cover.policy,
                ..Default::default()
            });
            let mut r = RangeMove {
                id: id.clone(),
                kind: MoveKind::Partition as i32,
                table: spec.table.clone(),
                start: Some(map::canonical_key(&range.0)),
                end: range.1.as_deref().map(map::canonical_key),
                from: spec.from.clone(),
                to: new.to_owned(),
                from_epoch,
                to_epoch: SPLIT_EPOCH,
                ..RangeMove::default()
            };
            r.set_phase(MovePhase::Copying);
            next.moves.push(r);
            if let Some(with) = how.with {
                with(&mut next)?;
            }
            Ok(next)
        })
        .await;
        match landed {
            Ok(()) => {
                if let Some(on) = how.on_started {
                    on(&id);
                }
                eprintln!(
                    "phdb cluster split: move {id}: COPYING, into {new} on {}",
                    spec.node
                );
                return Ok((id, new.to_owned()));
            }
            Err(_) if moved.load(std::sync::atomic::Ordering::Relaxed) => continue,
            Err(e) => return Err(e),
        }
    }
    Err(Failure::usage(
        "the map kept changing under the split's start: run the split again",
    ))
}

/// `phdb cluster move-range --abort ID`: move `id` stops before its commit point. Refused
/// from HANDED_OVER on, which only goes forward.
pub(super) async fn abort(
    args: &NodeArgs,
    id: &str,
    timeout: Option<Duration>,
) -> Result<Report, Failure> {
    let m = map_now(args).await?;
    let r = m
        .moves
        .iter()
        .find(|r| r.id == id && !map::node_move(r))
        .cloned()
        .ok_or_else(|| {
            Failure::usage(&format!(
                "the map (version {}) records no range move {id:?}",
                m.map_version
            ))
        })?;
    let phase = map::phase(&r);
    if map::committed(phase) {
        return Err(Failure::usage(&format!(
            "move {id} is at {phase:?}, past its commit point: the map already gives the range \
             to {}. Let it finish: run phdb cluster move-range again",
            r.to
        )));
    }
    abort_record(args, &r, timeout).await?;
    Ok(super::cli::report(
        "cluster move-range --abort",
        vec![
            ("move", id.into()),
            ("table", r.table.clone().into()),
            ("from", r.from.clone().into()),
            ("to", r.to.clone().into()),
        ],
        serde_json::json!({}),
    ))
}

/// Notes, in `seen`, when each range move now at HANDING_OVER (`at`) was first seen there,
/// forgetting the rest, and returns those at it for `bound` or longer at `now` whose abort
/// doesn't run already (#2160).
fn orphaned(
    seen: &mut std::collections::HashMap<String, (tokio::time::Instant, bool)>,
    at: &[String],
    now: tokio::time::Instant,
    bound: Duration,
) -> Vec<String> {
    seen.retain(|id, _| at.contains(id));
    for id in at {
        seen.entry(id.clone()).or_insert((now, false));
    }
    let mut due: Vec<String> = seen
        .iter()
        .filter(|(_, (since, aborting))| !aborting && now.duration_since(*since) >= bound)
        .map(|(id, _)| id.clone())
        .collect();
    due.sort();
    due
}

impl super::Node {
    /// D335 PR 3c (§8b), the writer's check of a map that hands a range move over: into a
    /// partition with replica acks, its owner must report that its replicas acknowledged its
    /// head as it applied the source through `final_seqno` (its `MoveStatus.acks_target`),
    /// whichever driver asks, an older `phdb` included. Otherwise a failover of the target
    /// right after the hand-over could lose the range's acknowledged writes while reporting
    /// them covered.
    pub(super) async fn check_hand_over_acks(
        &self,
        current: &ClusterMap,
        new: &ClusterMap,
    ) -> Result<(), crate::serve::errors::ApiError> {
        use crate::serve::acks::Pos;
        for r in new.moves.iter().filter(|r| {
            !map::node_move(r)
                && map::phase(r) == MovePhase::HandedOver
                && current
                    .moves
                    .iter()
                    .any(|c| c.id == r.id && map::phase(c) == MovePhase::HandingOver)
        }) {
            let Some(t) = current
                .partitions
                .iter()
                .find(|p| p.id == r.to && p.replica_acks >= 1)
            else {
                continue;
            };
            let lp = self.row_of(&t.node, &t.id).await?;
            let (acked, target) =
                lp.as_ref()
                    .filter(|lp| lp.epoch == t.epoch)
                    .map_or((None, None), |lp| {
                        (
                            lp.acked_position.as_ref().map(Pos::from),
                            lp.moves
                                .iter()
                                .find(|s| s.id == r.id)
                                .and_then(|s| s.acks_target.as_ref())
                                .map(Pos::from),
                        )
                    });
            if !target.is_some_and(|t| acked.is_some_and(|a| a >= t)) {
                return Err(crate::serve::errors::ApiError::failed_precondition(
                    format!(
                        "range move {:?} can't be handed over yet: partition {:?} has replica_acks \
                     {}, and its owner {:?} reports its replicas acknowledged {} of {} (its head \
                     once it applied the source through seqno {}). The move's driver waits \
                     for it (D335)",
                        r.id,
                        t.id,
                        t.replica_acks,
                        t.node,
                        acked.map_or_else(|| "nothing".to_owned(), pos_text),
                        target.map_or_else(|| "a position it hasn't reported".to_owned(), pos_text),
                        r.final_seqno
                    ),
                ));
            }
        }
        Ok(())
    }

    /// The map's writer's duty (#2160): a range move left at HANDING_OVER past
    /// [`ORPHANED_HAND_OVER`] since this node first saw it there is aborted, which lifts its
    /// fence: its driver stopped (its command killed or past `--timeout`), and nothing else
    /// would. Every node notes when it first saw each such record, so a new writer goes on
    /// from its own sighting rather than from zero. The abort runs on a task of its own, so
    /// the other duties don't wait on it.
    pub(crate) fn abort_orphaned_hand_overs(self: &std::sync::Arc<Self>) {
        let Ok(map) = self.get_map() else { return };
        let at: Vec<String> = map
            .moves
            .iter()
            .filter(|r| !map::node_move(r) && map::phase(r) == MovePhase::HandingOver)
            .map(|r| r.id.clone())
            .collect();
        let now = tokio::time::Instant::now();
        let due: Vec<String> = {
            let mut seen = self
                .hand_overs_seen
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let due = orphaned(&mut seen, &at, now, self.peers.orphaned_hand_over);
            if super::schema::writer(&map) != self.id || self.writer_may_change(&map).is_err() {
                return;
            }
            for id in &due {
                if let Some(e) = seen.get_mut(id) {
                    e.1 = true;
                }
            }
            due
        };
        let Some(args) = self.own_args(&map) else {
            return;
        };
        let node = std::sync::Arc::downgrade(self);
        let bound = self.peers.orphaned_hand_over;
        for id in due {
            let (args, node) = (args.clone(), node.clone());
            tokio::spawn(async move {
                eprintln!(
                    "phdb serve: aborting range move {id}, left at HANDING_OVER for over {bound:?}: \
                     its range takes writes again (#2160)"
                );
                if let Err(f) = abort(&args, &id, Some(Duration::from_secs(60))).await {
                    eprintln!(
                        "phdb serve: aborting range move {id} left at HANDING_OVER: {}",
                        f.message()
                    );
                }
                if let Some(node) = node.upgrade()
                    && let Some(e) = node
                        .hand_overs_seen
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .get_mut(&id)
                {
                    e.1 = false;
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::proto::{Partition, SplitKey, TablePlacement, split_key};

    #[test]
    fn a_split_of_a_partition_with_replica_acks_keeps_its_cover() {
        // D335 PR 3c (§8b): P on a, replicas b and c, replica_acks 2, ASYNC.
        use crate::serve::proto::{Node, ReplicaAckPolicy};
        let mut m = ClusterMap::default();
        for n in ["a", "b", "c", "d"] {
            m.nodes.push(Node {
                id: n.into(),
                ..Node::default()
            });
        }
        m.partitions.push(Partition {
            id: "p".into(),
            node: "a".into(),
            replicas: vec!["b".into(), "c".into()],
            replicas_leaving: vec!["d".into()],
            replica_acks: 2,
            replica_ack_policy: ReplicaAckPolicy::Async as i32,
            ..Partition::default()
        });
        let spec = |node: &str, nodes: Option<&[&str]>| SplitSpec {
            table: "t".into(),
            from: "p".into(),
            key: b"k".to_vec(),
            node: node.into(),
            id: None,
            replica_nodes: nodes.map(|n| n.iter().map(|s| (*s).to_owned()).collect()),
        };
        // P's replicas (never one leaving), its k and its policy.
        let cover = split_cover(&m, &spec("d", None)).unwrap();
        assert_eq!(cover.replicas, ["b", "c"]);
        assert_eq!(cover.replica_acks, 2);
        assert_eq!(cover.policy, ReplicaAckPolicy::Async as i32);
        // On one of P's replicas: one left for k 2, refused, naming --replica-nodes.
        let e = split_cover(&m, &spec("b", None)).unwrap_err();
        assert!(e.message().contains("--replica-nodes"), "{}", e.message());
        assert_eq!(
            split_cover(&m, &spec("b", Some(&["c", "d"])))
                .unwrap()
                .replicas,
            ["c", "d"]
        );
        for (nodes, why) in [
            (&["c"][..], "names 1"),
            (&["c", "x"][..], "no node \"x\""),
            (&["c", "c"][..], "twice"),
            (&["b", "c"][..], "the node the new partition goes on"),
        ] {
            let e = split_cover(&m, &spec("b", Some(nodes))).unwrap_err();
            assert!(e.message().contains(why), "{nodes:?}: {}", e.message());
        }
        // A P without replica acks: no replicas unless named, as before D335.
        m.partitions[0].replica_acks = 0;
        assert!(
            split_cover(&m, &spec("d", None))
                .unwrap()
                .replicas
                .is_empty()
        );
        assert_eq!(
            split_cover(&m, &spec("d", Some(&["b"]))).unwrap().replicas,
            ["b"]
        );
    }

    #[test]
    fn the_catch_up_gate_times_the_target_against_the_sources_heads_on_one_clock() {
        let t0 = tokio::time::Instant::now();
        let at = |ms: u64| t0 + Duration::from_millis(ms);
        let mut c = CatchUp::default();
        // Nothing noted, or nothing reached: no measure.
        assert_eq!(c.lag(100, at(0)), None);
        c.note(at(0), 100);
        c.note(at(200), 150);
        c.note(at(400), 220);
        assert_eq!(c.lag(99, at(400)), None, "behind every head noted");
        // At the first head: behind by at most the time since it was asked.
        assert_eq!(c.lag(120, at(1500)), Some(Duration::from_millis(1500)));
        // Past the second: measured from it, and the first is dropped.
        assert_eq!(c.lag(160, at(1000)), Some(Duration::from_millis(800)));
        assert_eq!(c.samples.len(), 2);
        // At the newest: the latest sample reached wins.
        assert_eq!(c.lag(220, at(500)), Some(Duration::from_millis(100)));
        assert_eq!(c.samples.len(), 1);
        // An older source reports 0: nothing noted.
        c.note(at(600), 0);
        assert_eq!(c.samples.len(), 1);
        // Bounded: the oldest go first.
        for i in 0..(CATCH_UP_SAMPLES as u64 + 10) {
            c.note(at(1000 + i), 1000 + i);
        }
        assert_eq!(c.samples.len(), CATCH_UP_SAMPLES);
        assert!(c.full());
        assert_eq!(
            c.lag(220, at(5000)),
            None,
            "the reached sample fell out of the window"
        );
    }

    #[test]
    fn the_writer_aborts_a_hand_over_only_once_its_record_sat_there_for_the_bound() {
        // #2160: a record at HANDING_OVER is due once this node has seen it there for the
        // bound; seen again it keeps its first time; one that left the phase is forgotten
        // (so a later HANDING_OVER of the same id starts over); one whose abort runs isn't
        // due twice.
        let bound = Duration::from_secs(120);
        let t0 = tokio::time::Instant::now();
        let mut seen = std::collections::HashMap::new();
        let ids = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        assert!(orphaned(&mut seen, &ids(&["mv1"]), t0, bound).is_empty());
        let later = t0 + Duration::from_secs(60);
        assert!(orphaned(&mut seen, &ids(&["mv1", "mv2"]), later, bound).is_empty());
        let due = t0 + bound;
        assert_eq!(
            orphaned(&mut seen, &ids(&["mv1", "mv2"]), due, bound),
            ids(&["mv1"])
        );
        seen.get_mut("mv1").unwrap().1 = true;
        assert!(orphaned(&mut seen, &ids(&["mv1", "mv2"]), due, bound).is_empty());
        // mv1 left HANDING_OVER (aborted, or handed over): forgotten.
        assert_eq!(
            orphaned(&mut seen, &ids(&["mv2"]), later + bound, bound),
            ids(&["mv2"])
        );
        assert!(!seen.contains_key("mv1"));
        assert!(orphaned(&mut seen, &ids(&["mv1"]), due + bound, bound).is_empty());
    }

    fn text(s: &str) -> SplitKey {
        SplitKey {
            key: Some(split_key::Key::Text(s.into())),
        }
    }

    /// `users` split at "m" over p1 and p2.
    fn map() -> ClusterMap {
        let part = |id: &str| Partition {
            id: id.into(),
            node: "a".into(),
            epoch: 1,
            ..Default::default()
        };
        ClusterMap {
            map_version: 1,
            partitions: vec![part("p1"), part("p2")],
            tables: vec![TablePlacement {
                name: "users".into(),
                splits: vec![text("m")],
                partitions: vec!["p1".into(), "p2".into()],
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn spec(start: Option<&str>, end: Option<&str>) -> Spec {
        Spec {
            table: "users".into(),
            from: "p1".into(),
            to: "p2".into(),
            start: start.map(|s| s.as_bytes().to_vec()),
            end: end.map(|s| s.as_bytes().to_vec()),
        }
    }

    #[test]
    fn a_range_resolves_inside_one_of_the_sources_ranges() {
        let m = map();
        assert_eq!(
            resolve(&m, &spec(Some("c"), Some("f"))).unwrap(),
            (b"c".to_vec(), Some(b"f".to_vec()))
        );
        // Ends default to the source's range's.
        assert_eq!(
            resolve(&m, &spec(Some("c"), None)).unwrap(),
            (b"c".to_vec(), Some(b"m".to_vec()))
        );
        assert_eq!(
            resolve(&m, &spec(None, None)).unwrap(),
            (Vec::new(), Some(b"m".to_vec()))
        );
        // Past the source's range, empty, or a range p1 doesn't hold.
        assert!(resolve(&m, &spec(Some("c"), Some("z"))).is_err());
        assert!(resolve(&m, &spec(Some("f"), Some("c"))).is_err());
        assert!(resolve(&m, &spec(Some("n"), None)).is_err());
    }

    #[test]
    fn a_rerun_finds_its_record_and_another_move_in_flight_refuses() {
        let mut m = map();
        let range = (b"c".to_vec(), Some(b"f".to_vec()));
        assert!(
            record_for(&m, &spec(Some("c"), Some("f")), &range)
                .unwrap()
                .is_none()
        );
        let mut r = RangeMove {
            id: "range-1".into(),
            kind: MoveKind::Range as i32,
            table: "users".into(),
            start: Some(text("c")),
            end: Some(text("f")),
            from: "p1".into(),
            to: "p2".into(),
            ..Default::default()
        };
        r.set_phase(MovePhase::CatchingUp);
        m.moves.push(r);
        let found = record_for(&m, &spec(Some("c"), Some("f")), &range).unwrap();
        assert_eq!(found.map(|r| r.id.as_str()), Some("range-1"));
        let other = (b"c".to_vec(), Some(b"e".to_vec()));
        let e = record_for(&m, &spec(Some("c"), Some("e")), &other).unwrap_err();
        assert!(
            e.message().contains("move \"range-1\" is in flight"),
            "{}",
            e.message()
        );
        // An aborting record is never resumed.
        m.moves[0].set_phase(MovePhase::Aborting);
        assert!(record_for(&m, &spec(Some("c"), Some("f")), &range).is_err());
    }

    #[test]
    fn a_move_aborts_on_a_failover_a_stopped_follower_or_a_lapsed_hold() {
        let m = map();
        let r = RangeMove {
            from: "p1".into(),
            to: "p2".into(),
            from_epoch: 1,
            to_epoch: 1,
            ..Default::default()
        };
        assert_eq!(abort_reason(&m, &r, None, None), None);
        let mut moved = m.clone();
        moved.partitions[1].epoch = 2;
        assert!(
            abort_reason(&moved, &r, None, None)
                .unwrap()
                .contains("target p2 failed over")
        );
        moved.partitions[0].epoch = 2;
        assert!(
            abort_reason(&moved, &r, None, None)
                .unwrap()
                .contains("source p1 failed over")
        );
        let t = MoveStatus {
            follower_error: "the source's history expired".into(),
            ..Default::default()
        };
        assert!(
            abort_reason(&m, &r, None, Some(&t))
                .unwrap()
                .contains("history expired")
        );
        let s = MoveStatus {
            retention_lapsed: true,
            ..Default::default()
        };
        assert!(
            abort_reason(&m, &r, Some(&s), None)
                .unwrap()
                .contains("hold lapsed")
        );
        // A record from before to_epoch isn't compared on it.
        let old = RangeMove { to_epoch: 0, ..r };
        let mut moved = m;
        moved.partitions[1].epoch = 2;
        assert_eq!(abort_reason(&moved, &old, None, None), None);
    }

    /// D331 PR 5's plan: the copy time at S's node's rate, S's writes over it against its
    /// retention cap, by the caller's estimate or else S's whole file (and a fit skip says
    /// which); a full `--max-move-followers` is Busy, counting only moves still copying from
    /// S's node; no status or an older node's is Unknown.
    #[test]
    fn a_plan_reckons_the_copy_at_the_sources_rate_and_its_writes_against_its_cap() {
        const GIB: u64 = 1 << 30;
        let status = |file_bytes: u64, max: u32| {
            let lp = LocalPartition {
                id: "p1".into(),
                file_bytes,
                write_bytes_rate: Some(10 << 20),
                ..Default::default()
            };
            let st = NodeStatus {
                partitions: vec![lp],
                move_rate_bytes: 64 << 20,
                move_retention_cap: 4 * GIB,
                max_move_followers: max,
                ..Default::default()
            };
            std::collections::HashMap::from([("a".to_owned(), st)])
        };
        let m = map();
        let p = plan(&m, &status(GIB, 2), "p1", None).unwrap();
        assert_eq!(p.bound, Bound::WholePartition);
        assert_eq!((p.bytes, p.copy.as_secs()), (GIB, 16));
        assert_eq!(p.retained, 160 << 20);
        // A 100 GiB file reckons a copy of 1600 s and 16000 MiB of writes: past 4 GiB.
        let big = status(100 * GIB, 2);
        match plan(&m, &big, "p1", None) {
            Err(Skip::Fit(why)) => assert!(why.contains("whole file"), "{why}"),
            other => panic!("{other:?}"),
        }
        // The balancer's estimate of the range's own bytes fits.
        let p = plan(&m, &big, "p1", Some(GIB)).unwrap();
        assert_eq!((p.bound, p.copy.as_secs()), (Bound::Estimate, 16));
        match plan(&m, &big, "p1", Some(50 * GIB)) {
            Err(Skip::Fit(why)) => assert!(why.contains("estimated"), "{why}"),
            other => panic!("{other:?}"),
        }
        // Followers: a move copying from a's p2 fills a cap of 1; an aborting one doesn't.
        let mut busy = m.clone();
        let mut r = RangeMove {
            id: "mv1".into(),
            kind: MoveKind::Range as i32,
            from: "p2".into(),
            to: "p9".into(),
            ..Default::default()
        };
        r.set_phase(MovePhase::Aborting);
        busy.moves.push(r.clone());
        assert!(plan(&busy, &status(GIB, 1), "p1", None).is_ok());
        busy.moves[0].set_phase(MovePhase::Copying);
        assert!(matches!(
            plan(&busy, &status(GIB, 1), "p1", None),
            Err(Skip::Busy(_))
        ));
        assert!(plan(&busy, &status(GIB, 2), "p1", None).is_ok());
        // Unknown: no status from S's node, or an older node's (no limits).
        let none = std::collections::HashMap::new();
        assert!(matches!(plan(&m, &none, "p1", None), Err(Skip::Unknown(_))));
        let mut old = status(GIB, 2);
        old.get_mut("a").unwrap().move_rate_bytes = 0;
        assert!(matches!(plan(&m, &old, "p1", None), Err(Skip::Unknown(_))));
        // cli692's M3: the write rate is bytes a second. Absent (its first interval, or an
        // older node) is unknown; a present 0 is idle, and any size fits.
        let mut unknown = status(GIB, 2);
        unknown.get_mut("a").unwrap().partitions[0].write_bytes_rate = None;
        assert!(matches!(
            plan(&m, &unknown, "p1", None),
            Err(Skip::Unknown(_))
        ));
        let mut idle = status(1000 * GIB, 2);
        idle.get_mut("a").unwrap().partitions[0].write_bytes_rate = Some(0);
        assert_eq!(plan(&m, &idle, "p1", None).map(|p| p.retained), Ok(0));
        assert!(matches!(
            plan(&m, &status(GIB, 2), "p7", None),
            Err(Skip::Unknown(_))
        ));
    }
}
