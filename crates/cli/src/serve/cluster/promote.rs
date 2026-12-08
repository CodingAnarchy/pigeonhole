//! `phdb cluster promote P --to ID` (D328 PR 3): make the node holding one of P's replica
//! copies P's owner. The copy is closed (a map without ID in P's replicas), promoted to a
//! primary at the last commit it applied and stamped at the next epoch on ID, then the map
//! gives ID the partition at that epoch, with a new history. The old owner must be fenced
//! or closed, or unreachable (`--old-unreachable`), and D326's leases keep it from serving
//! once the new owner does. Run again, it finishes a promote that stopped.
//!
//! The steps after the old owner's checks ([`run`]) are shared with the map's writer, which
//! fails a down partition over the same way (D330 PR 2, `failover.rs`). With writer terms,
//! the map records each promote pending at its epoch before the stamp, and the next epoch
//! is above every one a promote of P recorded ([`target_epoch`]), not always the map's
//! + 1: a copy stamped by a promote that never finished is never taken for a new history.

use std::collections::HashMap;
use std::time::Duration;

use serde_json::{Value, json};

use super::cli::{NodeArgs, connect, report, request, set_map, url_of};
use super::failover::{self, Coverage};
use super::moving::{At, serving};
use crate::exit::Failure;
use crate::output::Report;
use crate::serve::acks::Pos;
use crate::serve::proto::{self, GetMapRequest, StatusRequest};

/// A test's fault seam: the next promote through each of these `--node` URLs stops after
/// its stamp, before its map, as a crash there would leave it. Keyed by the URL, so tests
/// running at once don't take each other's.
#[cfg(test)]
pub(crate) static STOP_AFTER_STAMP: std::sync::Mutex<Vec<String>> =
    std::sync::Mutex::new(Vec::new());

/// A test's fault seam (#2387): the next promote through each of these `--node` URLs stops
/// before its stamp, after its first map recorded it pending, as a crash there would leave
/// it. Keyed by the URL, as [`STOP_AFTER_STAMP`].
#[cfg(test)]
pub(crate) static STOP_BEFORE_STAMP: std::sync::Mutex<Vec<String>> =
    std::sync::Mutex::new(Vec::new());

/// How long the CLI's survey of a node's `Status` waits (#2152).
const SURVEY_WAIT: Duration = Duration::from_secs(3);

/// Past the longest grant's time left, before the promote looks again (#2152): the grantors'
/// clocks and the survey's own delay.
const GRANT_SLACK: Duration = Duration::from_millis(500);

/// How long the promote waits for ID to close its copy after the map dropped it.
const CLOSE_WAIT: Duration = Duration::from_secs(60);

/// How long a planned promote waits for the copy to hear its fenced owner (#2162 item 4):
/// the owner sends at least once a second while idle.
const SETTLE_WAIT: Duration = Duration::from_secs(3);

/// Past the copy's own reading, before a message counts as heard after the fence: the two
/// clocks run at the same rate, and this covers the copy's apply of it. Not the call's
/// latency: [`settle`] measures from when it sent the call, before the copy's reading
/// (feed1248's N2 on #2184).
const SETTLE_SLACK: Duration = Duration::from_millis(200);

/// How long a promote of a `replica_acks` partition waits, without `--timeout`, for its copy
/// to apply through what the fenced owner acknowledged (D335 PR 3a).
const ACK_WAIT: Duration = Duration::from_secs(60);

/// Fences `partition` again on its owner at `url`, within [`SETTLE_WAIT`]: the answer
/// comes once its feed's durable frontier has reached its last commit (feed1248's S1 on
/// #2184), so what it sends from then on is final. Only for an operator's fence, which this
/// repeats and adds nothing to. Whether it answered so.
async fn fence_again(args: &NodeArgs, url: &str, partition: &str) -> bool {
    let call = async {
        let (mut c, token) = connect(args, url).await.ok()?;
        let req = request(
            proto::PartitionRequest {
                partition: partition.to_owned(),
                force: false,
            },
            token.as_deref(),
        )
        .ok()?;
        c.fence(req).await.ok()
    };
    matches!(tokio::time::timeout(SETTLE_WAIT, call).await, Ok(Some(_)))
}

/// Waits up to [`SETTLE_WAIT`] for node `to`'s copy of `partition` (at `url`) to have heard
/// its owner since this call and applied through the durable seqno it heard (#2162 item 4).
/// The owner's frontier is final ([`fence_again`]), so that is the last one. Whether it did.
async fn settle(args: &NodeArgs, url: &str, partition: &str) -> bool {
    let since = tokio::time::Instant::now();
    loop {
        // The copy reads its lag after this: heard at least that long before `sent`.
        let sent = tokio::time::Instant::now();
        if let Ok(Some(lp)) = row_on(args, url, partition).await
            && lp.role() == proto::PartitionRole::Replica
            && Duration::from_millis(lp.replica_lag_ms) + SETTLE_SLACK < sent - since
            && lp.replica_applied_seqno >= lp.replica_primary_seqno
        {
            return true;
        }
        if since.elapsed() > SETTLE_WAIT {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// ID's row for `partition` in its `Status`.
async fn row_on(
    args: &NodeArgs,
    url: &str,
    partition: &str,
) -> Result<Option<proto::LocalPartition>, Failure> {
    let (mut c, token) = connect(args, url).await?;
    c.status(request(StatusRequest::default(), token.as_deref())?)
        .await
        .map(|r| {
            r.into_inner()
                .partitions
                .into_iter()
                .find(|lp| lp.id == partition)
        })
        .map_err(|s| Failure::usage(&format!("{url}: {}", s.message())))
}

/// Takes node `to` out of `partition`'s replicas in `m`, through the writer, and waits for
/// it to close its replica copy (D328): what a promotion does first, and what a move,
/// relocate or restore to a node holding P's replica does before its stamp (S4). Nothing if
/// `to` isn't one of P's replicas. Whether it was.
pub(crate) async fn leave_replicas(
    args: &NodeArgs,
    m: &proto::ClusterMap,
    partition: &str,
    to: &str,
) -> Result<bool, Failure> {
    let Some(p) = m.partitions.iter().find(|p| p.id == partition) else {
        return Ok(false);
    };
    let leaving = p.replicas_leaving.iter().any(|r| r == to);
    if !p.replicas.iter().any(|r| r == to) && !leaving {
        return Ok(false);
    }
    let Some(url) = m
        .nodes
        .iter()
        .find(|n| n.id == to)
        .map(|n| url_of(args, &n.address))
    else {
        return Err(Failure::usage(&format!("the map has no node {to:?}")));
    };
    // D335 PR 3b: already leaving (cli692's S1 on #2312): its removal's first step is in
    // the map, so only the wait for the writer's second is left.
    if leaving {
        wait_closed(args, &url, partition, to).await?;
        return Ok(true);
    }
    let mut m1 = m.clone();
    m1.map_version += 1;
    for q in m1.partitions.iter_mut().filter(|q| q.id == partition) {
        q.replicas.retain(|r| r != to);
        // D335 PR 3b: with `replica_acks`, its removal takes two steps. It leaves, and the
        // map's writer drops it, closing the copy, once P's owner holds every acknowledged
        // write without it.
        if super::map::failover_acks(q) > 0 {
            q.replicas_leaving.push(to.to_owned());
        }
    }
    set_map(args, m1, false, Vec::new()).await?;
    wait_closed(args, &url, partition, to).await?;
    Ok(true)
}

/// Waits for node `to` (at `url`) to close its replica copy of `partition`, which a map
/// without it in P's replicas closes.
async fn wait_closed(args: &NodeArgs, url: &str, partition: &str, to: &str) -> Result<(), Failure> {
    let deadline = tokio::time::Instant::now() + CLOSE_WAIT;
    loop {
        let now = row_on(args, url, partition).await?;
        if now.is_none_or(|lp| lp.role() != proto::PartitionRole::Replica) {
            return Ok(());
        }
        if tokio::time::Instant::now() > deadline {
            return Err(Failure::usage(&format!(
                "node {to:?} hasn't closed its replica copy of {partition} within {}s of the map \
                 that took it out of {partition}'s replicas: run this again",
                CLOSE_WAIT.as_secs()
            )));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The map as `--node` has it.
async fn map_of(args: &NodeArgs) -> Result<proto::ClusterMap, Failure> {
    let (mut c, token) = connect(args, &args.node).await?;
    Ok(c.get_map(request(GetMapRequest {}, token.as_deref())?)
        .await
        .map_err(|s| Failure::usage(&format!("{}: {}", args.node, s.message())))?
        .into_inner())
}

/// How many times `phdb cluster promote` runs its checks and steps when its first map loses
/// a race with another change of the map (#2399).
const PROMOTE_PASSES: usize = 2;

/// `phdb cluster promote`. A pass whose first map lost a race with another change of the
/// map ([`Failure::map_changed`], #2399: the writer's own duties set maps at any time) is
/// run once more from the new map, every check and survey again, so nothing it decided from
/// the old map (the coverage claim, the transfers, the target) is reused ([`in_passes`]).
pub(crate) async fn promote(
    args: &NodeArgs,
    partition: &str,
    to: &str,
    old_unreachable: bool,
    allow_loss: bool,
    timeout: Option<Duration>,
) -> Result<Report, Failure> {
    let first = std::cell::RefCell::new(None);
    in_passes(|| {
        promote_pass(
            args,
            partition,
            to,
            old_unreachable,
            allow_loss,
            timeout,
            &first,
        )
    })
    .await
}

/// Runs `pass` up to [`PROMOTE_PASSES`] times while it fails with `MapChanged`, its first
/// map having lost a race (#2399). That code stays internal: when the last pass loses too,
/// the failure is the map's `Conflict`, one of the codes `phdb` reports (cli692's S2 on
/// #2400). A third race means the map is churning, for an operator to look at.
async fn in_passes<T, F, Fut>(mut pass: F) -> Result<T, Failure>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, Failure>>,
{
    let mut n = 1;
    loop {
        match pass().await {
            Err(f) if f.code() == "MapChanged" => {
                if n == PROMOTE_PASSES {
                    return Err(Failure::conflict(f.message()));
                }
                eprintln!(
                    "phdb cluster promote: {}; running it again from the new map",
                    f.message()
                );
                n += 1;
            }
            r => return r,
        }
    }
}

/// Why a later pass of a promote of `partition` to `to` stops: a promote of it to another
/// node pending in `m` that the first pass's map (`before`, [`others_pending`]) didn't
/// hold, which this pass's first map would abandon (feed1248's point 4 on #2399). A pending
/// promote to `to` itself is joined, as a rerun joins it: its target is `to`'s.
fn begun_since(
    before: &[(String, u64)],
    m: &proto::ClusterMap,
    partition: &str,
    to: &str,
) -> Option<String> {
    let others = others_pending(m, partition, to);
    let (node, epoch) = others.iter().find(|o| !before.contains(o))?;
    Some(format!(
        "a promote of {partition} to node {node:?} (epoch {epoch}) began while this one's \
         first map was refused: this promote stops rather than take it over. Check phdb \
         cluster status, then run it again if it's still wanted"
    ))
}

/// The promotes of `partition` pending in `m`, to other nodes than `to`: `(to, to_epoch)`.
fn others_pending(m: &proto::ClusterMap, partition: &str, to: &str) -> Vec<(String, u64)> {
    use proto::{FailoverKind as K, FailoverState as St};
    let mut v: Vec<(String, u64)> = m
        .failovers
        .iter()
        .filter(|e| {
            e.kind() == K::Partition
                && e.partition == partition
                && e.state() == St::Pending
                && e.to != to
        })
        .map(|e| (e.to.clone(), e.to_epoch))
        .collect();
    v.sort();
    v
}

/// One pass of [`promote`]. `first` holds the first pass's other pending promotes of the
/// partition: a later pass that finds another one begun since stops ([`begun_since`]).
async fn promote_pass(
    args: &NodeArgs,
    partition: &str,
    to: &str,
    old_unreachable: bool,
    allow_loss: bool,
    timeout: Option<Duration>,
    first: &std::cell::RefCell<Option<Vec<(String, u64)>>>,
) -> Result<Report, Failure> {
    let m = map_of(args).await?;
    let before = first.borrow().clone();
    match before {
        None => *first.borrow_mut() = Some(others_pending(&m, partition, to)),
        Some(before) => {
            if let Some(why) = begun_since(&before, &m, partition, to) {
                return Err(Failure::usage(&why));
            }
        }
    }
    let Some(p) = m.partitions.iter().find(|p| p.id == partition).cloned() else {
        return Err(Failure::usage(&format!(
            "the map (version {}) has no partition {partition:?}",
            m.map_version
        )));
    };
    // D335 (the coordinator's ruling on #2333's finding): under `replica_acks` a promote's
    // first map takes its copy out of P's replicas, which 3b's two-step rule allows only in
    // the map that records the promote pending, and only writer terms record it. Without
    // them the copy would leave the failover's count at once, so the promote is refused here,
    // saying how to turn them on, rather than by the map's two-step check.
    if super::map::failover_acks(&p) > 0 && !(m.writer_term > 0 || m.failover) {
        return Err(Failure::usage(&format!(
            "partition {partition} has replica_acks {}: a promote under replica_acks needs \
             writer terms (D330), so the map records it pending while its copy leaves the \
             replicas. Turn them on by setting the map's \"failover\": true (phdb cluster \
             set-map; every node must keep the writer_terms map feature); to keep automatic \
             failover off for a partition, set its \"failover\": \"FAILOVER_MODE_OFF\" in \
             the same map",
            super::map::failover_acks(&p)
        )));
    }
    let url = |id: &str| {
        m.nodes
            .iter()
            .find(|n| n.id == id)
            .map(|n| url_of(args, &n.address))
    };
    if url(to).is_none() {
        return Err(Failure::usage(&format!("the map has no node {to:?}")));
    }
    let new_address = m
        .nodes
        .iter()
        .find(|n| n.id == to)
        .map(|n| n.address.clone())
        .unwrap_or_default();
    if p.node == to {
        // Done by an earlier run: still waited for, so the report means it serves (#2035).
        let new = At::new(args, to, &new_address).await?;
        serving(&new, partition, p.epoch, timeout).await?;
        let mut r = report(
            "cluster promote",
            vec![
                ("partition", json!(partition)),
                ("node", json!(to)),
                ("epoch", json!(p.epoch)),
                ("done", json!("the map already gives it this node")),
            ],
            Value::Null,
        );
        r.status = crate::ExitStatus::SUCCESS;
        return Ok(r);
    }
    let old_url = url(&p.node).unwrap_or_default();
    // The owner: fenced or closed, or unreachable (relocate's check, D317's S7 and S3).
    use proto::LocalPartitionState as S;
    let owner = if old_unreachable {
        if let Ok(Ok(Some(lp))) =
            tokio::time::timeout(Duration::from_secs(3), row_on(args, &old_url, partition)).await
            && lp.state() == S::Serving
        {
            return Err(Failure::usage(&format!(
                "--old-unreachable, but node {:?} answers and serves partition {partition}: \
                 fence it there first (phdb cluster fence), or stop its process",
                p.node
            )));
        }
        None
    } else {
        let lp = row_on(args, &old_url, partition).await?;
        if !lp
            .as_ref()
            .is_some_and(|lp| matches!(lp.state(), S::Fenced | S::Closed))
        {
            return Err(Failure::usage(&format!(
                "partition {partition} isn't fenced or closed on its owner, node {:?}: fence it \
                 there first (phdb cluster fence), or pass --old-unreachable if that node's \
                 process is stopped",
                p.node
            )));
        }
        lp
    };
    // D335 PR 3a: a partition with `replica_acks` loses no write its owner acknowledged.
    let checked = if super::map::failover_acks(&p) > 0 {
        let to_url = url(to).unwrap_or_default();
        covered(
            args,
            &m,
            &p,
            (to, &to_url),
            owner.as_ref(),
            allow_loss,
            timeout,
        )
        .await?
    } else {
        Checked::of(Coverage::Unspecified)
    };
    let coverage = checked.coverage;
    // A fenced owner takes no commit and still streams its feed (Follow is lease-gated,
    // not fence-gated, D328's M1). The operator's fence, once more, answers when the owner's
    // durable frontier is final (feed1248's S1 on #2184: a fed `Buffered` commit passes it
    // only at the owner's background sync); then wait, bounded, for the copy to hear it and
    // apply through it, so the loss counted below is exact (#2162 item 4: a promote right
    // after the fence counted from a frontier up to a heartbeat old). A closed owner doesn't
    // stream, and another fence (a lapsed lease, a start) isn't the operator's to set again:
    // their counts are lower bounds.
    let operator_fenced = owner.as_ref().is_some_and(|lp| {
        lp.state() == S::Fenced && lp.fence_reason() == proto::FenceReason::Operator
    });
    // Whether the fence again answered, and then whether the copy settled: each failure
    // says which step fell short (feed1248's N4 on #2184).
    let refenced =
        operator_fenced && url(to).is_some() && fence_again(args, &old_url, partition).await;
    let settled = match url(to) {
        Some(to_url) if refenced => settle(args, &to_url, partition).await,
        _ => false,
    };
    let ops = CliOps {
        args,
        map: &m,
        timeout,
    };
    let how = How::Manual {
        old_unreachable,
        count_exact: settled,
        coverage,
        in_doubt_xids: checked.in_doubt_xids,
        in_doubt_count: checked.in_doubt_count,
        transfers: checked.transfers,
    };
    let done = run(&ops, &m, partition, to, &how).await?;
    for w in &done.warnings {
        eprintln!("phdb cluster promote: warning: {w}");
    }
    let (applied, primary, replica) = (done.applied, done.primary, done.replica);
    let lost = if old_unreachable {
        json!(
            "unknown: the old owner couldn't be asked, so commits it acknowledged after the \
             copy's last one may be lost, however many"
        )
    } else if replica {
        json!(primary.saturating_sub(applied))
    } else {
        Value::Null
    };
    let mut r = report(
        "cluster promote",
        vec![
            ("partition", json!(partition)),
            ("from", json!(p.node)),
            ("node", json!(to)),
            ("epoch", json!(done.epoch)),
            ("applied_seqno", json!(applied)),
            ("owner_durable_seqno", json!(primary)),
            ("lost_commits", lost),
            (
                "lost_commits_counted",
                json!(if old_unreachable {
                    "not counted: the old owner couldn't be asked"
                } else if settled {
                    "exact: the owner's fence found its durable seqno final, and the copy \
                     heard it after that and applied through it"
                } else if owner.as_ref().is_some_and(|lp| lp.state() == S::Closed) {
                    "a lower bound: the owner was closed, so the copy last heard its durable \
                     seqno before that, and commits it made durable since aren't counted"
                } else if !operator_fenced {
                    "a lower bound: the owner's fence isn't the operator's (its lease lapsed, \
                     or it awaits its peers' map), so commits it made durable after the \
                     copy's last message aren't counted"
                } else if !refenced {
                    "a lower bound: fencing the owner again didn't answer within 3 s, so its \
                     durable seqno may not be final, and commits it made durable after the \
                     copy's last message aren't counted"
                } else {
                    "a lower bound: the fenced owner's final durable seqno didn't reach the \
                     copy within 3 s, so commits it made durable after the copy's last \
                     message aren't counted"
                }),
            ),
            ("map_version", json!(done.map_version)),
        ],
        Value::Null,
    );
    // #2390: found finished (the writer's map at step 3's read, or a re-read after this
    // run's own set errored): the coverage its event records, which is what this promote
    // recorded in it unless it resumed another's.
    let coverage = done.found_finished.map_or(coverage, |(_, c)| c);
    if coverage != Coverage::Unspecified {
        r.document
            .insert("coverage".into(), json!(coverage.describe()));
    }
    if let Some((found, _)) = done.found_finished {
        r.document.insert(
            "finished_by".into(),
            json!(match found {
                Found::AtRead => {
                    "the map's writer: it finished this pending promote first, as its duties \
                     do, so this run's last map wasn't needed"
                }
                Found::AfterSet => {
                    "the map's writer, or this run's last map: its set reported an error, and \
                     the map read after it shows the promote finished"
                }
            }),
        );
    }
    if !done.warnings.is_empty() {
        r.document.insert("warnings".into(), json!(done.warnings));
    }
    if owner.is_some_and(|lp| lp.state() == S::Fenced) {
        r.document.insert(
            "old_owner".into(),
            json!(
                "still holds its files, fenced: drop them there once checked (phdb cluster \
                 drop-partition)"
            ),
        );
    }
    Ok(r)
}

/// D335 PR 3a (design §8): whether promoting `p`'s copy on `to` (its id and URL) keeps every
/// write `p`'s owner acknowledged, or why not, which refuses it unless `allow_loss`.
/// - **An owner the operator fenced** answers its feed head, which its fence keeps from
///   moving: the copy is waited for (`timeout`, else [`ACK_WAIT`]) until it applied through
///   it. Not its acked position (#2333): that's the frontier of the streams attached now,
///   which falls when the replica that acknowledged the newest writes detaches, so a copy
///   behind it would pass as COVERED. A share it holds in doubt that the copy doesn't hold
///   (`held_prepares`, D335 PR 4b) refuses it: the promote would drop it (simp724's S3).
///   So does a fallback it answered writes in without their acks.
/// - **Otherwise** (the owner unreachable, closed, or fenced for its lease: what it
///   acknowledged isn't known or isn't final), the candidate rule decides, as the writer's
///   failover does: `to` must be a replica at M, and a majority must know P clear.
///
/// A copy that isn't a following replica was closed or stamped by an earlier run of this
/// promote, and checked then.
async fn covered(
    args: &NodeArgs,
    m: &proto::ClusterMap,
    p: &proto::Partition,
    (to, to_url): (&str, &str),
    owner: Option<&proto::LocalPartition>,
    allow_loss: bool,
    timeout: Option<Duration>,
) -> Result<Checked, Failure> {
    use proto::LocalPartitionState as S;
    let ok = |coverage: Coverage| Ok(Checked::of(coverage));
    // `lost`: the first position whose acknowledged writes the copy may not hold, when known
    // (feed1248's S1 on #2305).
    let refuse = |why: String, lost: Option<Pos>| {
        if allow_loss {
            eprintln!("phdb cluster promote: warning: --allow-loss: {why}");
            Ok(Checked::of(Coverage::ForcedLoss(lost)))
        } else {
            Err(Failure::usage(&format!(
                "{why}. --allow-loss promotes it anyway, recording that acknowledged writes \
                 may be lost"
            )))
        }
    };
    let copy = row_on(args, to_url, &p.id).await?;
    // A copy that isn't a following replica, closed or stamped by an earlier run of this
    // promote, was checked then, and that run's pending event keeps what it claimed. Without
    // one, it's checked as any copy (feed1248's S2 on #2305): the rule below finds it isn't a
    // replica at M. One whose event transfers shares and whose copy is still a replica is
    // checked again (#2387, u2): this run's stamp must carry them, so the candidate rule
    // counts the closed copy as the replica it was and finds them again. Once its file is a
    // primary (its node reports it so: stamped, or promoted by a stamp that stopped before
    // its identity), the earlier run's stamp carried them: only that run's stamp promotes a
    // copy with shares to transfer, since a resumer leaves such a promote pending, and it
    // holds them durably before it promotes (simp724's MUST on #2387).
    if !copy
        .as_ref()
        .is_some_and(|lp| lp.role() == proto::PartitionRole::Replica)
        && m.failovers.iter().any(|e| {
            e.kind() == proto::FailoverKind::Partition
                && e.partition == p.id
                && e.state() == proto::FailoverState::Pending
                && e.to == to
                && (e.transfers == 0
                    || copy.as_ref().is_some_and(|lp| {
                        lp.epoch == e.to_epoch || lp.role() == proto::PartitionRole::Owner
                    }))
        })
    {
        return ok(Coverage::Unspecified);
    }
    if let Some(lp) = owner
        .filter(|lp| lp.state() == S::Fenced && lp.fence_reason() == proto::FenceReason::Operator)
    {
        if let Some(from) = &lp.degraded_from {
            let from = Pos::from(from);
            return refuse(
                format!(
                    "node {:?} answered writes of {} without replica acks from {} (its ASYNC \
                     fallback), so the copy may lack them",
                    p.node,
                    p.id,
                    failover::shown(from)
                ),
                Some(from),
            );
        }
        // #2333: everything the fenced owner holds, every acknowledged write among it. An
        // owner on a build before it reports none, and nothing here can tell what it
        // acknowledged: refused, never COVERED.
        let Some(target) = lp.feed_head.as_ref().map(Pos::from) else {
            return refuse(
                format!(
                    "node {:?} doesn't report {}'s feed head (a build before 1.4.0), so what \
                     it acknowledged can't be checked: upgrade it first",
                    p.node, p.id
                ),
                None,
            );
        };
        let wait = timeout.unwrap_or(ACK_WAIT);
        let since = tokio::time::Instant::now();
        loop {
            let row = row_on(args, to_url, &p.id).await?;
            let at = row
                .as_ref()
                .and_then(|lp| lp.replica_applied_position.as_ref())
                .map(Pos::from)
                .unwrap_or_default();
            // D335 PR 4b: the owner's shares in doubt the copy doesn't hold, read in the same
            // answer as its position. The owner's in-doubt list is from an earlier read, so a
            // share decided since may show here as lacking though the copy applied its
            // commit: the promote then refuses, the safe outcome, and its owner (fenced, alive)
            // still holds it (cli692 on #2375). Its fence keeps the owner from preparing more.
            // Forced, the event names them, as a failover's does (feed1248's N2 on #2305).
            let held = row.map(|lp| lp.held_prepares).unwrap_or_default();
            let lacks: Vec<String> = lp
                .in_doubt_shares
                .iter()
                .filter(|s| !held.iter().any(|h| h.xid == s.xid))
                .map(|s| s.xid.clone())
                .collect();
            let naming = |c: Checked| Checked {
                in_doubt_count: lacks.len() as u64,
                in_doubt_xids: lacks.clone(),
                ..c
            };
            if at >= target {
                if lacks.is_empty() {
                    return ok(Coverage::Covered);
                }
                return refuse(
                    format!(
                        "node {:?} holds {} transaction share(s) of {} in doubt that node \
                         {to:?}'s copy doesn't hold (first {}), so the promote would drop \
                         them. Decide them first (phdb cluster txn-decide)",
                        p.node,
                        lacks.len(),
                        p.id,
                        lacks[0]
                    ),
                    None,
                )
                .map(naming);
            }
            if since.elapsed() > wait {
                return refuse(
                    format!(
                        "node {to:?}'s copy of {} applied through {} in {wait:?}, short of {}, \
                         its fenced owner's feed head, which holds every write it acknowledged",
                        p.id,
                        failover::shown(at),
                        failover::shown(target)
                    ),
                    Some(failover::past(at)),
                )
                .map(naming);
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    let ops = CliOps {
        args,
        map: m,
        timeout,
    };
    let statuses: HashMap<String, proto::NodeStatus> = ops
        .survey(SURVEY_WAIT)
        .await?
        .into_iter()
        .filter_map(|(id, st)| st.map(|st| (id, st)))
        .collect();
    // What `to`'s copy applied, as the survey has it: past it, a forced promote may lose
    // acknowledged writes.
    let past_to = statuses
        .get(to)
        .and_then(|st| st.partitions.iter().find(|lp| lp.id == p.id))
        .and_then(|lp| lp.replica_applied_position.as_ref())
        .map(|at| failover::past(Pos::from(at)));
    match failover::coverage(m, p, &statuses) {
        Coverage::Covered => match failover::candidates(m, p, &statuses) {
            Ok(at) if at.eligible.iter().any(|r| r == to) => Ok(Checked {
                transfers: at.transfers_to(to),
                ..Checked::of(Coverage::Covered)
            }),
            Ok(at) if at.eligible.is_empty() => refuse(at.why, None),
            Ok(at) => refuse(
                format!(
                    "node {to:?} isn't at the newest acknowledged writes of {}, {}: promote {} \
                     instead",
                    p.id,
                    failover::shown(at.m),
                    at.eligible.join(" or ")
                ),
                past_to,
            ),
            Err(short) if short.uncoverable => refuse(
                format!(
                    "too few of {}'s replicas are still in the map to show that no acknowledged \
                     write is lost ({}): a forced removal took the others",
                    p.id, short.why
                ),
                None,
            ),
            Err(short) => refuse(short.why, None),
        },
        Coverage::NotCovered(from) => refuse(
            format!(
                "{}'s owner answered writes without replica acks from {} (its ASYNC fallback), \
                 so they may be lost",
                p.id,
                failover::shown(from)
            ),
            failover::known(from),
        ),
        _ => refuse(
            format!(
                "no majority of the map's nodes knows {} clear of a fallback at epoch {}, so \
                 the promote can't tell that no acknowledged write is lost",
                p.id, p.epoch
            ),
            None,
        ),
    }
}

/// What [`covered`] found: the coverage, and, forced over in-doubt shares, those shares.
#[derive(Debug, Clone, PartialEq)]
struct Checked {
    coverage: Coverage,
    in_doubt_xids: Vec<String>,
    in_doubt_count: u64,
    /// D335 PR 4b-2: the shares the target never got, to transfer at its stamp.
    transfers: Vec<proto::HeldPrepare>,
}

impl Checked {
    fn of(coverage: Coverage) -> Self {
        Self {
            coverage,
            in_doubt_xids: Vec::new(),
            in_doubt_count: 0,
            transfers: Vec::new(),
        }
    }
}

/// How a promote was asked for.
pub(crate) enum How {
    /// `phdb cluster promote`: the operator's checks of the old owner were made. With
    /// `old_unreachable` the owner couldn't be asked, so it may come back while the promote
    /// runs (#2152).
    Manual {
        old_unreachable: bool,
        /// Whether the owner's durable seqno the copy heard is exact (the promote settled:
        /// the operator's fence answered again and the copy heard the owner after it). Every
        /// other case counts a lower bound, and the tail stays PENDING (#2339).
        count_exact: bool,
        /// What the promote claims about acknowledged writes (D335 PR 3a), for the event.
        coverage: Coverage,
        /// With `--allow-loss` over an owner's in-doubt shares: those shares, for the event
        /// (feed1248's N2 on #2305). Empty otherwise.
        in_doubt_xids: Vec<String>,
        in_doubt_count: u64,
        /// D335 PR 4b-2: the shares the target never got, from the survey, for its stamp.
        transfers: Vec<proto::HeldPrepare>,
    },
    /// The map's writer failing a down partition over (D330 PR 2): the in-doubt shares the
    /// old owner last reported, for the event, and the partition's failover count rises.
    Failover {
        in_doubt_xids: Vec<String>,
        in_doubt_count: u64,
        /// What the failover claims about acknowledged writes (D335 PR 3a), for the event.
        coverage: Coverage,
        /// D335 PR 4b-2: the shares the target never got, from the survey, for its stamp.
        transfers: Vec<proto::HeldPrepare>,
    },
}

impl How {
    /// What the promote claims about acknowledged writes (D335 PR 3a).
    pub(crate) fn coverage(&self) -> Coverage {
        match self {
            Self::Manual { coverage, .. } | Self::Failover { coverage, .. } => *coverage,
        }
    }

    /// D335 PR 4b-2: the prepared shares the stamp transfers to the target.
    pub(crate) fn transfers(&self) -> &[proto::HeldPrepare] {
        match self {
            Self::Manual { transfers, .. } | Self::Failover { transfers, .. } => transfers,
        }
    }
}

/// What a promote did.
#[derive(Debug)]
pub(crate) struct Promoted {
    /// The partition's epoch on its new node.
    pub(crate) epoch: u64,
    /// The copy's applied seqno and the owner's durable seqno as it last heard it.
    pub(crate) applied: u64,
    pub(crate) primary: u64,
    /// Whether the copy was still a replica when this run found it (not stamped by an
    /// earlier run).
    pub(crate) replica: bool,
    pub(crate) map_version: u64,
    /// What the promote couldn't check, for the caller to report (#2152: no node reported
    /// its lease, so the time between the surveys of the old owner's grants went unbounded).
    pub(crate) warnings: Vec<String>,
    /// #2390: the map this run found finished, rather than the one it set: where, and the
    /// coverage the promote's event records.
    pub(crate) found_finished: Option<(Found, Coverage)>,
}

/// Where a promote found the map that finished it (#2390).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Found {
    /// At step 3's read: another map (the writer's duties finish a pending promote too).
    AtRead,
    /// On a re-read after step 3's set failed: another's map, or this run's own set that
    /// reached the node and then errored (a timeout, a lost reply), cli692's nit on #2393.
    AfterSet,
}

/// A planned map change: its version, and how many of its nodes hold it, the writer
/// included.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Set {
    pub(crate) version: u64,
    pub(crate) held: usize,
}

/// What a promote does to the cluster (D330 PR 2's F1), so `phdb cluster promote` and the
/// map's writer failing a partition over run one path: over the CLI's clients
/// ([`CliOps`]), or over the writer's peers (`failover.rs`).
pub(crate) trait Promoter {
    /// Node `id`'s `Status` row for `partition`.
    async fn row(
        &self,
        id: &str,
        partition: &str,
    ) -> Result<Option<proto::LocalPartition>, Failure>;
    /// The map as the writer has it.
    async fn map(&self) -> Result<proto::ClusterMap, Failure>;
    /// Sets `m` (its version already raised) as a planned change.
    async fn set_map(&self, m: proto::ClusterMap) -> Result<Set, Failure>;
    /// Now, in nanoseconds, on a clock that counts a suspend (the lease clock's).
    fn now(&self) -> u64;
    /// Every node of the map's `Status`, by id: `None` for one that didn't answer (#2152),
    /// each waited for `wait` at most (the writer's own survey waits less still).
    async fn survey(
        &self,
        wait: Duration,
    ) -> Result<HashMap<String, Option<proto::NodeStatus>>, Failure>;
    /// Waits `d` (#2152: for an unreachable owner's grants to run out).
    async fn sleep(&self, d: Duration) {
        tokio::time::sleep(d).await;
    }
    /// Stamps node `id`'s copy: its fork token, for a promote (D336; empty when unknown).
    async fn stamp(&self, id: &str, req: proto::StampRequest) -> Result<Vec<u8>, Failure>;
    /// Waits for node `id` to close its replica copy of `partition`.
    async fn wait_closed(&self, id: &str, partition: &str) -> Result<(), Failure>;
    /// Waits for node `id` to serve `partition` at `epoch`.
    async fn wait_serving(&self, id: &str, partition: &str, epoch: u64) -> Result<(), Failure>;
    /// A test's fault seam after the stamp, before the map.
    fn after_stamp(&self) -> Result<(), Failure> {
        Ok(())
    }
}

/// The epoch a promote of `p` to node `to` stamps its copy at (simp724's S2 on the D330
/// PR 2 plan), and whether it resumes a pending promote: the latest pending promote's
/// `to_epoch` when it's to `to`; otherwise one above P's epoch and every epoch a promote of
/// P has recorded, so a copy an unfinished promote stamped never matches a new history.
pub(crate) fn target_epoch(m: &proto::ClusterMap, p: &proto::Partition, to: &str) -> (u64, bool) {
    use proto::{FailoverKind as K, FailoverState as St};
    let of_p = || {
        m.failovers
            .iter()
            .filter(|e| e.kind() == K::Partition && e.partition == p.id && e.to_epoch > p.epoch)
    };
    if let Some(latest) = of_p()
        .filter(|e| e.state() == St::Pending)
        .max_by_key(|e| e.to_epoch)
        && latest.to == to
    {
        return (latest.to_epoch, true);
    }
    let floor = of_p().map(|e| e.to_epoch).max().unwrap_or(0).max(p.epoch);
    (floor + 1, false)
}

/// The highest epoch any promote of `partition` recorded in `m` (0: none): a restore, or any
/// other move of it, stamps above it, so a copy an unfinished promote stamped never matches
/// the new history (simp724's S2; found reviewing D331 PR 3a).
pub(crate) fn promote_floor(m: &proto::ClusterMap, partition: &str) -> u64 {
    m.failovers
        .iter()
        .filter(|e| e.kind() == proto::FailoverKind::Partition && e.partition == partition)
        .map(|e| e.to_epoch)
        .max()
        .unwrap_or(0)
}

/// P's next epoch for any change that raises it (a relocation, a move, a hand-over): one
/// above both its epoch and every epoch a promote of it recorded, so it never lands on a
/// copy an unfinished or abandoned promote stamped (#2070, simp724).
pub(crate) fn next_epoch(m: &proto::ClusterMap, p: &proto::Partition) -> u64 {
    p.epoch.max(promote_floor(m, &p.id)) + 1
}

/// Whether `e` is kept in `m` whatever the event count: pending, or abandoned while its
/// partition's epoch is at or below its `to_epoch`, where it's the floor (#2070,
/// simp724), or while a hand-over of the partition is in flight. Past that, P's epoch is
/// the floor itself. A done promote whose old owner's tail is still PENDING too (D336): the
/// event is the tail's record.
pub(crate) fn pinned(m: &proto::ClusterMap, e: &proto::FailoverEvent) -> bool {
    use proto::{FailoverKind as K, FailoverState as St};
    if e.tail_state() == proto::TailState::Pending {
        return true;
    }
    match e.state() {
        St::Pending => true,
        // While a hand-over of its partition is in flight, too: a source that crashed before
        // its stamp checks its file against the floor when it opens (ai1249's review).
        St::Abandoned => {
            e.kind() == K::Partition
                && (m
                    .partitions
                    .iter()
                    .any(|p| p.id == e.partition && p.epoch <= e.to_epoch)
                    || super::moves::handing_over(m, &e.partition).is_some())
        }
        _ => false,
    }
}

/// Appends `e` to `m`'s failover events, then drops the oldest finished ones past
/// [`super::map::FAILOVER_EVENTS`]; [`pinned`] ones are never dropped.
pub(crate) fn push_event(m: &mut proto::ClusterMap, e: proto::FailoverEvent) {
    m.failovers.push(e);
    let keep: Vec<bool> = m.failovers.iter().map(|e| pinned(m, e)).collect();
    let mut finished = keep.iter().filter(|k| !**k).count();
    let mut i = 0;
    m.failovers.retain(|_| {
        let pin = keep[i];
        i += 1;
        if finished > super::map::FAILOVER_EVENTS && !pin {
            finished -= 1;
            false
        } else {
            true
        }
    });
}

/// The wall clock in ms since the Unix epoch, for an event's `at_ms`.
fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Why `partition` can't fail over or be promoted in `m` at all now, if a range move (D331)
/// naming it, as its source or its target, is at HANDING_OVER: its fence and hand-over
/// run on the epochs it recorded, and #2160 bounds the phase. Past the commit point it no
/// longer holds the source (the coordinator's ruling on #2154): a promoted copy of S takes
/// the record with it, serves none of the handed-over range by the map, and drops its copy
/// at CLEANING. The target, past it, may move only to a copy that holds the copied range
/// ([`target_copy_holds`]).
pub(crate) fn range_move_holds(m: &proto::ClusterMap, partition: &str) -> Option<String> {
    let r = m.moves.iter().find(|r| {
        !super::map::node_move(r)
            && (r.from == partition || r.to == partition)
            && super::map::phase(r) == proto::MovePhase::HandingOver
    })?;
    Some(format!(
        "range move {} of table {:?} ({} to {}) is at its hand-over (HANDING_OVER): let it \
         finish or abort (phdb cluster move-range, or --abort {}), then promote",
        r.id, r.table, r.from, r.to, r.id
    ))
}

/// Whether replica copy `row` of `partition` may be promoted, or taken by a failover, under
/// `m`'s range moves into it past their commit point (#2154, the coordinator's ruling):
/// the range is the target's from HANDED_OVER, and the copy must provably hold all of it.
/// It does when its file shows the move's copy done and its catch-up past the source's
/// `final_seqno` (`Status` reads both from the copy's own progress rows, which the
/// target's commits carry with the copied data, so a replica that applied them holds the
/// data too). Otherwise the target stays where it is until the move ends.
pub(crate) fn target_copy_holds(
    m: &proto::ClusterMap,
    partition: &str,
    row: &proto::LocalPartition,
) -> Result<(), String> {
    for r in m.moves.iter().filter(|r| {
        !super::map::node_move(r)
            && r.to == partition
            && super::map::committed(super::map::phase(r))
    }) {
        let shown = row.moves.iter().find(|s| s.id == r.id);
        if !shown.is_some_and(|s| s.copy_done && s.source_applied_seqno >= r.final_seqno) {
            return Err(format!(
                "range move {} gave {partition} a range of table {:?} (past its hand-over), \
                 and this copy can't be shown to hold all of it (copy done: {}, caught up \
                 through {} of {}): {partition} stays on its owner until the move ends",
                r.id,
                r.table,
                shown.is_some_and(|s| s.copy_done),
                shown.map_or(0, |s| s.source_applied_seqno),
                r.final_seqno
            ));
        }
    }
    Ok(())
}

/// The pending promote of `p` in `m` that keeps `p`'s lease from its owner (#2152): the
/// latest PENDING partition event of it above its epoch, from its owner. Grantors give P's
/// owner no lease while it's there (`lease.rs`), so an owner that comes back mid-promote
/// can't take writes the promoted copy would lose.
pub(crate) fn pending_promote<'a>(
    m: &'a proto::ClusterMap,
    p: &proto::Partition,
) -> Option<&'a proto::FailoverEvent> {
    use proto::{FailoverKind as K, FailoverState as St};
    m.failovers
        .iter()
        .filter(|e| {
            e.kind() == K::Partition
                && e.partition == p.id
                && e.from == p.node
                && e.state() == St::Pending
                && e.to_epoch > p.epoch
        })
        .max_by_key(|e| e.to_epoch)
}

/// Why a promote of `p` must stop for its owner, by a survey of every node of `m` (#2152):
/// the owner serves P, or another node still grants it P's lease, or too few of the other
/// nodes can be asked to tell. An owner's lease needs a majority, at most one grant of it its
/// own, so a survey that hears all but `majority − 2` of the others (none restarted, since a
/// restart forgets its grants: D326's start grace) sees at least one grant of any lease it
/// holds. `None`: it holds none.
pub(crate) fn owner_back(
    m: &proto::ClusterMap,
    p: &proto::Partition,
    statuses: &HashMap<String, Option<proto::NodeStatus>>,
) -> Option<String> {
    let owner = statuses.get(&p.node).and_then(Option::as_ref);
    if super::failover::serves(p, owner) {
        return Some(format!(
            "node {:?}, {}'s owner, answers and serves it",
            p.node, p.id
        ));
    }
    // An owner that answers and holds no lease of P says so itself: a lease it took between
    // two surveys within a lease of each other would still run at the second, so the other
    // nodes needn't all be asked (only grants they do report count, below).
    let unleased = owner.is_some_and(|st| {
        !st.partitions.iter().any(|lp| {
            lp.id == p.id
                && lp.role() != proto::PartitionRole::Replica
                && lp.epoch == p.epoch
                && lp.lease_remaining_ms > 0
        })
    });
    let mut unknown = Vec::new();
    for n in m.nodes.iter().filter(|n| n.id != p.node) {
        let Some(Some(st)) = statuses.get(&n.id) else {
            unknown.push(format!("{} didn't answer", n.id));
            continue;
        };
        if let Some(g) = st
            .grants
            .iter()
            .find(|g| g.partition == p.id && g.holder == p.node && g.remaining_ms > 0)
        {
            return Some(format!(
                "node {} grants {}'s lease to its owner, node {:?} ({} ms left): the owner \
                 holds it or renewed it",
                n.id, p.id, p.node, g.remaining_ms
            ));
        }
        if st.grace_remaining_ms > 0 {
            unknown.push(format!("{} restarted", n.id));
        }
    }
    let majority = m.nodes.len() / 2 + 1;
    (!unleased && unknown.len() + 2 > majority).then(|| {
        format!(
            "can't tell whether {}'s owner, node {:?}, took its lease back: {} ({} of the \
             other nodes can't be asked, and a lease needs only {} of them)",
            p.id,
            p.node,
            unknown.join(", "),
            unknown.len(),
            majority - 1
        )
    })
}

/// The longest time left on another node's grant of `p`'s lease to its owner, in
/// `statuses` (#2152): `None` when none is live.
fn owner_grant_left(
    p: &proto::Partition,
    statuses: &HashMap<String, Option<proto::NodeStatus>>,
) -> Option<Duration> {
    statuses
        .iter()
        .filter(|(id, _)| **id != p.node)
        .filter_map(|(_, st)| st.as_ref())
        .flat_map(|st| &st.grants)
        .filter(|g| g.partition == p.id && g.holder == p.node && g.remaining_ms > 0)
        .map(|g| Duration::from_millis(g.remaining_ms))
        .max()
}

/// The cluster's lease as `statuses` report it (D326: every node runs with one), the
/// smallest reported; `None` when no node reports it (an older build). With the node ids
/// that didn't.
pub(crate) fn surveyed_lease(
    statuses: &HashMap<String, Option<proto::NodeStatus>>,
) -> (Option<Duration>, Vec<String>) {
    let mut lease = None;
    let mut silent = Vec::new();
    for (id, st) in statuses {
        match st.as_ref().map(|st| st.lease_ms) {
            Some(0) => silent.push(id.clone()),
            Some(ms) => {
                let d = Duration::from_millis(ms);
                lease = Some(lease.map_or(d, |l: Duration| l.min(d)));
            }
            None => {}
        }
    }
    silent.sort();
    (lease, silent)
}

/// Abandons the pending promote of `partition` to `to` at `target` before its stamp
/// (#2152): the event ABANDONED, and `to` back in P's replicas, since its copy is still
/// unstamped. Waits for that copy to close first, so the node opens it again from the new
/// map rather than finishing a close begun on the old one. Adding a replica needs every
/// node to answer (D328's map-feature check), so with one down the promote is abandoned
/// without it (#2171). The map version, and whether `to` is back among the replicas.
async fn abandon_unstamped(
    ops: &impl Promoter,
    partition: &str,
    to: &str,
    target: u64,
) -> Result<(u64, bool), Failure> {
    use proto::{FailoverKind as K, FailoverState as St};
    let _ = ops.wait_closed(to, partition).await;
    let base = ops.map().await?;
    let mut m = base.clone();
    m.map_version += 1;
    let mut abandoned = false;
    for e in m.failovers.iter_mut().filter(|e| {
        e.kind() == K::Partition
            && e.partition == partition
            && e.to == to
            && e.to_epoch == target
            && e.state() == St::Pending
    }) {
        e.set_state(St::Abandoned);
        abandoned = true;
    }
    let mut back = m.clone();
    let mut readd = false;
    for q in back.partitions.iter_mut().filter(|q| q.id == partition) {
        // A copy still leaving stays so (cli692's Q2 on #2312): its node holds it open.
        if q.node != to && !super::map::holds_copy(q, to) {
            q.replicas.push(to.to_owned());
            readd = true;
        }
    }
    if readd {
        if let Ok(set) = ops.set_map(back).await {
            return Ok((set.version, true));
        }
    } else if !abandoned {
        return Ok((base.map_version, true));
    }
    if !abandoned {
        return Ok((base.map_version, false));
    }
    Ok((ops.set_map(m).await?.version, false))
}

/// How long each survey after the first waits for a node (#2171): a sixth of the lease the
/// first one learned, so two surveys and the first map between them (each push within
/// `--cluster-push-timeout-ms`, at most a third of it) fit inside the bound with a node
/// down. A connect to a stopped node took about 2 s on Windows, past a short lease.
fn survey_wait(statuses: &HashMap<String, Option<proto::NodeStatus>>) -> Duration {
    surveyed_lease(statuses)
        .0
        .map_or(SURVEY_WAIT, |l| (l / 6).min(SURVEY_WAIT))
}

/// Promotes node `to`'s copy of `partition` in `m` (D328 PR 3, with D330 PR 2's pending
/// events): the steps after the caller's checks of the old owner.
/// 1. `to` leaves P's replicas, so it closes its copy; with writer terms the same map
///    records the promote pending at its epoch ([`target_epoch`]), before any stamp. When
///    the old owner couldn't be asked (a failover, or `--old-unreachable`), that map must
///    reach a majority, and surveys of P's grants before and after it must find none to the
///    owner, within a lease of each other (#2152); else the promote stops, abandoned.
/// 2. The copy is promoted and stamped at that epoch.
/// 3. The map gives P to `to` there, with a new history, and marks the promote done.
/// 4. It waits for `to` to serve P.
///
/// Run again, it finishes one that stopped.
pub(crate) async fn run(
    ops: &impl Promoter,
    m: &proto::ClusterMap,
    partition: &str,
    to: &str,
    how: &How,
) -> Result<Promoted, Failure> {
    use proto::{FailoverKind as K, FailoverState as St};
    let Some(p) = m.partitions.iter().find(|p| p.id == partition).cloned() else {
        return Err(Failure::usage(&format!(
            "the map (version {}) has no partition {partition:?}",
            m.map_version
        )));
    };
    if let Some(why) = range_move_holds(m, partition) {
        return Err(Failure::usage(&why));
    }
    // ID's copy: open and following (its row a replica's), or closed by an earlier run (its
    // file's own row), or stamped by one (at the target epoch).
    let row = ops.row(to, partition).await?.ok_or_else(|| {
        Failure::usage(&format!(
            "node {to:?} has no copy of partition {partition}: add it to {partition}'s \
             replicas (phdb cluster set-map) and let it follow first"
        ))
    })?;
    // Every node keeps the failover fields once the map has a writer term or failover on
    // (each is set only then): the promote is recorded pending, at an epoch above every
    // pending one's. Otherwise, as before D330, at the map's epoch + 1.
    let terms = m.writer_term > 0 || m.failover;
    let (target, resumes) = if terms {
        target_epoch(m, &p, to)
    } else {
        (p.epoch + 1, false)
    };
    let replica = row.role() == proto::PartitionRole::Replica;
    let stamped = !replica && row.epoch == target;
    // #2154: a copy taking over a range move's target must hold the copied range. A copy
    // past this check (closed or stamped by an earlier run) was checked then, and no move
    // can commit its hand-over while this promote is pending (map.rs's move steps, cli692's
    // Q1 on #2209), so no range moved into P since.
    if replica && let Err(why) = target_copy_holds(m, partition, &row) {
        return Err(Failure::usage(&why));
    }
    // The copy's identity epoch, the owner's at its bootstrap (`e_b`, D328's amendment): its
    // history began at or before it, and the map's epoch is at or past it.
    let e_b = row.epoch;
    if !stamped && !(p.history_epoch <= e_b && e_b <= p.epoch) {
        return Err(Failure::usage(&format!(
            "node {to:?}'s copy of {partition} is at epoch {e_b}, outside its history \
             ({} to the map's {}): it's from before a relocate without copy or a restore, so it \
             bootstraps again first; promote it once it follows",
            p.history_epoch, p.epoch
        )));
    }
    let (applied, primary) = (row.replica_applied_seqno, row.replica_primary_seqno);
    // #2152: an owner that couldn't be asked may come back while this runs, renew its lease
    // and take writes the copy would never have. Until the copy is stamped, P's grants are
    // surveyed before step 1's map and again once that map, whose pending promote stops
    // every grant of P to its owner, is on a majority.
    let guard = !stamped
        && match how {
            How::Manual {
                old_unreachable, ..
            } => *old_unreachable,
            How::Failover { .. } => true,
        };
    let mut warnings = Vec::new();
    let first = if guard {
        let mut t0 = ops.now();
        let mut statuses = ops.survey(SURVEY_WAIT).await?;
        // A first survey that waited longer on a node that's down than the later ones
        // will is taken again, at their wait, to start the clock (#2171).
        let wait = survey_wait(&statuses);
        if Duration::from_nanos(ops.now().saturating_sub(t0)) > wait {
            t0 = ops.now();
            statuses = ops.survey(wait).await?;
        }
        // `--old-unreachable` right after the owner stopped: the others' grants to it end
        // within their time left, so the promote waits them out, two leases at most (a
        // stopping owner may renew once more on its way down). Grants still live after that
        // are an owner that renews: alive, so the promote doesn't start.
        if matches!(how, How::Manual { .. }) {
            let began = t0;
            while let Some(left) = owner_grant_left(&p, &statuses) {
                let lease = surveyed_lease(&statuses).0.unwrap_or(left);
                let waited = Duration::from_nanos(ops.now().saturating_sub(began));
                if waited >= lease * 2 {
                    break;
                }
                ops.sleep(left + GRANT_SLACK).await;
                t0 = ops.now();
                statuses = ops.survey(wait).await?;
            }
        }
        if let Some(why) = owner_back(m, &p, &statuses) {
            return Err(Failure::usage(&format!(
                "{why}: the promote of {partition} to node {to:?} didn't start"
            )));
        }
        Some((t0, surveyed_lease(&statuses).0, wait))
    } else {
        None
    };
    // 1. ID leaves P's replicas, so it closes its copy (D328 PR 1's sync); with writer terms
    // the same map records the promote pending at `target`, before the stamp (S2). A copy
    // still open while `to` is out of P's replicas is an earlier run's, closing (simp724's
    // S1 on #2007): it's waited for, not left again.
    // Only a copy still a replica leaves the replicas here: a stamped one whose node is back
    // in them was put there since (a set-map), which step 3 refuses rather than undoes
    // (simp724's M1 on #2007).
    let leave = replica && p.replicas.iter().any(|r| r == to);
    let record = terms && !resumes && !stamped;
    // With the guard, a map is set even with nothing to change (a rerun's), so the pending
    // promote is known to be on a majority before the stamp (#2159's item 2).
    if leave || record || guard {
        let mut m1 = m.clone();
        m1.map_version += 1;
        if leave {
            for q in m1.partitions.iter_mut().filter(|q| q.id == partition) {
                q.replicas.retain(|r| r != to);
            }
        }
        if record {
            for e in m1.failovers.iter_mut().filter(|e| {
                e.kind() == K::Partition && e.partition == partition && e.state() == St::Pending
            }) {
                e.set_state(St::Abandoned);
            }
            let (in_doubt_xids, in_doubt_count) = match how {
                How::Manual {
                    in_doubt_xids,
                    in_doubt_count,
                    ..
                }
                | How::Failover {
                    in_doubt_xids,
                    in_doubt_count,
                    ..
                } => (in_doubt_xids.clone(), *in_doubt_count),
            };
            let mut e = proto::FailoverEvent {
                partition: partition.to_owned(),
                from: p.node.clone(),
                to: to.to_owned(),
                at_ms: wall_ms(),
                writer: super::schema::writer(m).to_owned(),
                writer_term: m.writer_term,
                applied_seqno: applied,
                primary_seqno: primary,
                in_doubt_xids,
                in_doubt_count,
                to_epoch: target,
                replica_acks: super::map::failover_acks(&p),
                lost_from: how.coverage().lost_from().map(Into::into),
                // #2387: a resumer finishes it only once stamped (option (b)).
                transfers: u32::try_from(how.transfers().len()).unwrap_or(u32::MAX),
                ..proto::FailoverEvent::default()
            };
            e.set_kind(K::Partition);
            e.set_state(St::Pending);
            e.set_coverage(how.coverage().into());
            push_event(&mut m1, e);
        }
        // #2399: a map set since `m` (the writer's own duties set maps at any time: a D335
        // second step, an adoption) refuses this one as built on an older map. This map
        // wasn't set, and what the run decided from `m` (its target, the copy's leaving, the
        // caller's coverage and transfers) may no longer hold, so it's reported as such, for
        // the caller to start again from the new map rather than reuse any of it.
        let set = ops.set_map(m1).await.map_err(|f| {
            if f.code() == "Conflict" {
                Failure::map_changed(&format!(
                    "the cluster map changed during the promote's first step ({}): this \
                     run's first map for the promote of {partition} to node {to:?} wasn't \
                     set. Run it again",
                    f.message()
                ))
            } else {
                f
            }
        })?;
        let majority = m.nodes.len() / 2 + 1;
        if guard && set.held < majority {
            return Err(Failure::usage(&format!(
                "map version {} reached {} of the map's {} nodes, not a majority: the promote \
                 of {partition} to node {to:?} stays pending, unstamped, for a later run",
                set.version,
                set.held,
                m.nodes.len()
            )));
        }
    }
    if let Some((t0, lease, wait)) = first {
        let statuses = ops.survey(wait).await?;
        let now = ops.now();
        let (reported, silent) = surveyed_lease(&statuses);
        let why = owner_back(m, &p, &statuses).or_else(|| match lease.or(reported) {
            // A grant the owner took after the first survey runs a lease on its grantor's
            // clock, so the second survey still sees it if it ends within L·(1−ρ)/(1+ρ) on
            // this one (D326's holder bound).
            Some(l) if now > super::lease::holder_end(t0, l) => Some(format!(
                "the two surveys of {partition}'s grants took {} ms, more than a lease of {} \
                 ms allows: a grant its owner took between them may have run out unseen",
                (now - t0) / 1_000_000,
                l.as_millis()
            )),
            Some(_) => None,
            None => {
                warnings.push(format!(
                    "no node reported its lease (an older build: {}), so the time between \
                     the surveys of {partition}'s grants to its owner wasn't bounded",
                    silent.join(", ")
                ));
                None
            }
        });
        if let Some(why) = why {
            let (v, back) = abandon_unstamped(ops, partition, to, target).await?;
            let replicas = if back {
                format!("node {to:?} is one of its replicas again")
            } else {
                format!(
                    "add node {to:?} back to {partition}'s replicas (phdb cluster set-map) once \
                     every node answers"
                )
            };
            return Err(Failure::usage(&format!(
                "{why}. The promote of {partition} to node {to:?} is abandoned at map version \
                 {v}, before its stamp: {replicas}"
            )));
        }
    }
    if replica {
        ops.wait_closed(to, partition).await?;
    }
    // 2. The copy, promoted and stamped at the target epoch. A copy an earlier run stamped
    // is stamped again, which does nothing but answer its fork token (D336, Amendment 4: an
    // earlier run's reply may have been lost). That's reached only while the event is still
    // PENDING, so before the map gives `to` the partition: a stamp is refused while P is open
    // on `to` (cli692's Q1 on #2239).
    let fork = {
        ops.stamp(
            to,
            proto::StampRequest {
                cluster_id: m.cluster_id.clone(),
                partition: partition.to_owned(),
                from_epoch: p.epoch,
                to_epoch: target,
                restore: false,
                restore_from_cluster_id: String::new(),
                promote: true,
                replica_epoch: e_b,
                create: false,
                create_move: String::new(),
                create_version: 0,
                transfer_prepares: how.transfers().to_vec(),
            },
        )
        .await?
    };
    ops.after_stamp()?;
    // 3. The map: P on ID at the target epoch, with a new history (no `copies`), from the
    // map as it is now (step 1 changed it). The map as this promote read it: P still on its
    // owner at its epoch, and `to` not back in its replicas. Anything else (a set-map,
    // relocate or promote since) is not overwritten (simp724's M1 on #2007).
    let mut m2 = ops.map().await?;
    // #2390 (feed1248's WIP): the writer's duties finish a pending promote too, and may have
    // done so since step 1. Done, as the map says, rather than "the map changed".
    if let Some((map_version, coverage)) = finished_in(&m2, partition, to, target) {
        ops.wait_serving(to, partition, target).await?;
        return Ok(Promoted {
            epoch: target,
            applied,
            primary,
            replica,
            map_version,
            warnings,
            found_finished: Some((Found::AtRead, coverage)),
        });
    }
    let Some(now) = m2.partitions.iter().find(|q| q.id == partition) else {
        return Err(Failure::usage(&format!(
            "the map (version {}) no longer has partition {partition}",
            m2.map_version
        )));
    };
    // The writer abandoned this promote since step 1: P's owner came back and serves
    // (#2070, simp724). The stamped copy is an orphan to drop.
    if m2.failovers.iter().any(|e| {
        e.kind() == K::Partition
            && e.partition == partition
            && e.to == to
            && e.to_epoch == target
            && e.state() == St::Abandoned
    }) {
        return Err(Failure::usage(&format!(
            "the promote of {partition} to node {to:?} at epoch {target} was abandoned: its \
             owner, node {:?}, came back and serves it. Node {to:?}'s copy stamped at epoch \
             {target} must be dropped there (phdb cluster drop-partition {partition} on node \
             {to:?})",
            p.node
        )));
    }
    // A range move that reached its hand-over since step 1 keeps P's epoch: the promote
    // stays pending, for a run after the move.
    if let Some(why) = range_move_holds(&m2, partition) {
        return Err(Failure::usage(&why));
    }
    if now.node != p.node || now.epoch != p.epoch || now.replicas.iter().any(|r| r == to) {
        return Err(Failure::usage(&format!(
            "the map changed during the promote: {partition} is on node {:?} at epoch {} in \
             map version {} (this promote read node {:?} at epoch {}), and node {to:?}'s copy is \
             stamped at epoch {target}. Check the map, then run the promote again or move that \
             file aside (phdb cluster drop-partition {partition} on node {to:?})",
            now.node, now.epoch, m2.map_version, p.node, p.epoch
        )));
    }
    m2.map_version += 1;
    // A whole-partition move of P not yet at its commit point stops here (D332 PR 2,
    // simp724's M2): this map gives P another node and epoch, so its copy on the target is
    // stale. Its record goes in the same map.
    m2.moves.retain(|r| {
        !(super::map::node_move(r)
            && r.from == partition
            && !super::map::committed(super::map::phase(r)))
    });
    for q in m2.partitions.iter_mut().filter(|q| q.id == partition) {
        q.node = to.to_owned();
        q.epoch = target;
        q.replicas.retain(|r| r != to);
        // D335 PR 3b: a new history starts P's count over, so a two-step change it was in
        // the middle of ends here: the leaving copies close, and k is the map's.
        q.replicas_leaving.clear();
        q.replica_acks_failover = None;
        if matches!(how, How::Failover { .. }) {
            q.failover_count += 1;
        }
    }
    for e in m2.failovers.iter_mut().filter(|e| {
        e.kind() == K::Partition
            && e.partition == partition
            && e.to == to
            && e.to_epoch == target
            && e.state() == St::Pending
    }) {
        e.set_state(St::Done);
    }
    // D336: the old owner's tail, from the fork on, in the event this map finishes. Without
    // a fork token the event keeps none of its fields (UNSPECIFIED, which reads as NONE).
    // A map with them needs every node to keep them (`tail_replay`): when one doesn't, the
    // map is set without them, since the promote must go on either way.
    let plain = m2.clone();
    if fork.is_empty() {
        warnings.push(format!(
            "node {to:?}'s copy of {partition} reported no fork token (its promote ran on an \
             older build, or its token was lost): the old owner's tail can't be replayed"
        ));
    } else {
        for e in m2.failovers.iter_mut().filter(|e| {
            e.kind() == K::Partition
                && e.partition == partition
                && e.to == to
                && e.to_epoch == target
                && e.state() == St::Done
        }) {
            let tail = tail_state(how, e);
            e.set_tail_state(tail);
            if tail == proto::TailState::Pending {
                e.fork_token = fork.clone().into();
                e.from_history_epoch = p.history_epoch;
                e.from_epoch = p.epoch;
            }
        }
        discard_past_cap(&mut m2, partition);
    }
    let set = match ops.set_map(m2).await {
        // The install's `tail_replay` gate, by its whole refusal (cli692's Q2 on #2239): a
        // map set's error reaches here as text alone (both paths make it a usage failure).
        Err(f) if !fork.is_empty() && f.message().contains(&super::tail_replay_refusal()) => {
            warnings.push(format!(
                "the cluster hasn't adopted map feature {:?} (ClusterMap.adopted_features), \
                 and not every node answered with it now: {partition}'s old owner's tail isn't \
                 recorded. Once every node runs a build with it, set any map while they all \
                 answer (phdb cluster set-map), so a later promote records its tail",
                super::TAIL_REPLAY_FEATURE
            ));
            ops.set_map(plain).await
        }
        r => r,
    };
    let mut found_finished = None;
    let map_version = match set {
        Ok(set) => set.version,
        // #2390: the writer finishes a pending promote too, and may have set its finishing
        // map between this run's read and its set, which then fails ("map_version N isn't
        // newer than this node's N"). The promote happened if the map now gives P to `to`
        // at the target epoch with this promote's event DONE: that's reported as done, with
        // the event's coverage. Anything else is the failure it was.
        Err(f) => match ops
            .map()
            .await
            .ok()
            .and_then(|m| finished_in(&m, partition, to, target))
        {
            Some((version, coverage)) => {
                found_finished = Some((Found::AfterSet, coverage));
                version
            }
            None => return Err(f),
        },
    };
    // 4. Serving on ID, as a move waits for its new node (#2035): done means P takes reads
    // and writes there.
    ops.wait_serving(to, partition, target).await?;
    Ok(Promoted {
        epoch: target,
        applied,
        primary,
        replica,
        map_version,
        warnings,
        found_finished,
    })
}

/// #2390: whether map `m`, set by another (the writer's duties finish a pending promote
/// too), finished the promote of `partition` to `to` at `target`: it gives the partition to
/// `to` at `target`, with the promote's event DONE. Its map version and the event's
/// coverage; `None` otherwise.
fn finished_in(
    m: &proto::ClusterMap,
    partition: &str,
    to: &str,
    target: u64,
) -> Option<(u64, Coverage)> {
    use proto::{FailoverKind as K, FailoverState as St};
    let p = m.partitions.iter().find(|q| q.id == partition)?;
    if p.node != to || p.epoch != target {
        return None;
    }
    let e = m.failovers.iter().find(|e| {
        e.kind() == K::Partition
            && e.partition == partition
            && e.to == to
            && e.to_epoch == target
            && e.state() == St::Done
    })?;
    Some((m.map_version, Coverage::of_event(e)))
}

/// The most old owners' tails one partition keeps PENDING (D336, the owner's Q5).
pub(crate) const PENDING_TAILS: usize = 4;

/// D336: past [`PENDING_TAILS`] PENDING tails of `partition` in `m`, the oldest are
/// DISCARDED, their fork tokens cleared: the cap bounds the map, and a partition that failed
/// over that often without a replay has bigger problems. Status shows each discarded one.
pub(crate) fn discard_past_cap(m: &mut proto::ClusterMap, partition: &str) {
    let pending = m
        .failovers
        .iter()
        .filter(|e| e.partition == partition && e.tail_state() == proto::TailState::Pending)
        .count();
    let mut over = pending.saturating_sub(PENDING_TAILS);
    // The map's events are in the order they were recorded: the oldest come first.
    for e in m.failovers.iter_mut() {
        if over == 0 {
            break;
        }
        if e.partition == partition && e.tail_state() == proto::TailState::Pending {
            e.set_tail_state(proto::TailState::Discarded);
            e.fork_token = Default::default();
            over -= 1;
        }
    }
}

/// D336 (#2148): whether a promote leaves an old owner's tail to replay. Kept (PENDING)
/// when the old owner may hold commits the copy lacks: a writer failover, a promote with the
/// old owner unreachable, or a reachable one whose durable seqno, as the copy last heard it,
/// is past what the copy applied, unknown, or only a lower bound (#2339: the owner closed,
/// fenced by its lease or awaiting its peers, or a settle that didn't finish in 3 s). NONE
/// only when that count is exact and shows nothing past the copy. Called only with a fork
/// token: without one there's nothing a replay could start from, and the event records no
/// tail.
fn tail_state(how: &How, e: &proto::FailoverEvent) -> proto::TailState {
    let may_hold = match how {
        How::Failover { .. }
        | How::Manual {
            old_unreachable: true,
            ..
        } => true,
        How::Manual {
            old_unreachable: false,
            count_exact,
            ..
        } => !count_exact || e.primary_seqno == 0 || e.primary_seqno > e.applied_seqno,
    };
    if may_hold {
        proto::TailState::Pending
    } else {
        proto::TailState::None
    }
}

/// [`Promoter`] over the CLI's clients (`phdb cluster promote`).
struct CliOps<'a> {
    args: &'a NodeArgs,
    map: &'a proto::ClusterMap,
    timeout: Option<Duration>,
}

impl CliOps<'_> {
    fn address(&self, id: &str) -> Result<String, Failure> {
        self.map
            .nodes
            .iter()
            .find(|n| n.id == id)
            .map(|n| n.address.clone())
            .ok_or_else(|| Failure::usage(&format!("the map has no node {id:?}")))
    }
}

impl Promoter for CliOps<'_> {
    async fn row(
        &self,
        id: &str,
        partition: &str,
    ) -> Result<Option<proto::LocalPartition>, Failure> {
        row_on(self.args, &url_of(self.args, &self.address(id)?), partition).await
    }

    async fn map(&self) -> Result<proto::ClusterMap, Failure> {
        map_of(self.args).await
    }

    async fn set_map(&self, m: proto::ClusterMap) -> Result<Set, Failure> {
        let set = set_map(self.args, m, false, Vec::new()).await?;
        let version = set
            .document
            .get("map_version")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        // The writer's pushes to the others; it holds the map itself.
        let pushed = set
            .document
            .get("pushed")
            .and_then(Value::as_array)
            .map_or(0, |a| {
                a.iter()
                    .filter(|p| p.get("ok").and_then(Value::as_bool) == Some(true))
                    .count()
            });
        Ok(Set {
            version,
            held: pushed + 1,
        })
    }

    fn now(&self) -> u64 {
        pigeonhole_io::sys::boot_clock_ns()
    }

    async fn survey(
        &self,
        wait: Duration,
    ) -> Result<HashMap<String, Option<proto::NodeStatus>>, Failure> {
        // In parallel, so a node that doesn't answer costs one wait, not one each: the
        // time between the two surveys is bounded.
        let wait = wait.min(SURVEY_WAIT);
        let mut asks = tokio::task::JoinSet::new();
        for n in &self.map.nodes {
            let (args, id) = (self.args.clone(), n.id.clone());
            let url = url_of(self.args, &n.address);
            asks.spawn(async move {
                let st = tokio::time::timeout(wait, async {
                    let (c, token) = connect(&args, &url).await.ok()?;
                    // D335 PR 4b-2: with the replica copies' held prepares' shares, which
                    // a covered promote may transfer to its target. A copy answers up to
                    // `--txn-max-in-doubt-wal-bytes` (16 MiB by default) of them, past
                    // tonic's 4 MiB default, which would read as no answer (cli692's
                    // SHOULD 2 on #2387); the writer's own survey decodes unbounded too.
                    let mut c = c.max_decoding_message_size(usize::MAX);
                    let req = StatusRequest {
                        held_prepare_shares: true,
                        ..Default::default()
                    };
                    c.status(request(req, token.as_deref()).ok()?)
                        .await
                        .ok()
                        .map(tonic::Response::into_inner)
                })
                .await
                .ok()
                .flatten();
                (id, st)
            });
        }
        Ok(asks.join_all().await.into_iter().collect())
    }

    async fn stamp(&self, id: &str, req: proto::StampRequest) -> Result<Vec<u8>, Failure> {
        #[cfg(test)]
        {
            let mut armed = STOP_BEFORE_STAMP
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(i) = armed.iter().position(|n| *n == self.args.node) {
                armed.swap_remove(i);
                return Err(Failure::usage(
                    "the test's fault before the promote's stamp",
                ));
            }
        }
        let url = url_of(self.args, &self.address(id)?);
        let (mut c, token) = connect(self.args, &url).await?;
        let lp = c
            .stamp(request(req, token.as_deref())?)
            .await
            .map_err(|s| Failure::usage(&format!("{url}: stamp: {}", s.message())))?
            .into_inner();
        Ok(lp.fork_token.to_vec())
    }

    async fn wait_closed(&self, id: &str, partition: &str) -> Result<(), Failure> {
        wait_closed(
            self.args,
            &url_of(self.args, &self.address(id)?),
            partition,
            id,
        )
        .await
    }

    async fn wait_serving(&self, id: &str, partition: &str, epoch: u64) -> Result<(), Failure> {
        let new = At::new(self.args, id, &self.address(id)?).await?;
        serving(&new, partition, epoch, self.timeout).await
    }

    fn after_stamp(&self) -> Result<(), Failure> {
        #[cfg(test)]
        {
            let mut armed = STOP_AFTER_STAMP
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(i) = armed.iter().position(|n| *n == self.args.node) {
                armed.swap_remove(i);
                return Err(Failure::usage("the test's fault after the promote's stamp"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::{ClusterMap, FailoverEvent, FailoverKind, FailoverState as S, Partition};

    fn ev(p: &str, to: &str, to_epoch: u64, state: S) -> FailoverEvent {
        let mut e = FailoverEvent {
            partition: p.into(),
            to: to.into(),
            to_epoch,
            ..Default::default()
        };
        e.set_kind(FailoverKind::Partition);
        e.set_state(state);
        e
    }

    fn with_p3(epoch: u64) -> ClusterMap {
        ClusterMap {
            partitions: vec![Partition {
                id: "p3".into(),
                node: "c".into(),
                epoch,
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn a_promote_stamps_above_every_epoch_a_promote_of_its_partition_recorded() {
        // simp724's S2: a copy an unfinished promote stamped is never at the new epoch.
        let mut m = with_p3(5);
        let at = |m: &ClusterMap, to: &str| target_epoch(m, &m.partitions[0].clone(), to);
        assert_eq!(at(&m, "b"), (6, false));
        // Pending to b: b resumes it; another node goes above it.
        m.failovers.push(ev("p3", "b", 6, S::Pending));
        assert_eq!(at(&m, "b"), (6, true));
        assert_eq!(at(&m, "a"), (7, false));
        // A later promote to a took over: b's is abandoned, its epoch still a floor.
        m.failovers[0].set_state(S::Abandoned);
        m.failovers.push(ev("p3", "a", 7, S::Pending));
        assert_eq!(at(&m, "a"), (7, true));
        assert_eq!(at(&m, "b"), (8, false));
        // Another partition's events, and those at or below p3's epoch, don't count.
        let mut m = with_p3(5);
        m.failovers.push(ev("p9", "b", 9, S::Pending));
        m.failovers.push(ev("p3", "b", 5, S::Done));
        assert_eq!(at(&m, "b"), (6, false));
    }

    #[test]
    fn a_restore_stamps_above_every_epoch_a_promote_of_its_partition_recorded() {
        // Found reviewing D331 PR 3a: a restore's new epoch takes the same floor.
        let mut m = with_p3(5);
        assert_eq!(promote_floor(&m, "p3"), 0);
        m.failovers.push(ev("p3", "b", 6, S::Abandoned));
        m.failovers.push(ev("p3", "a", 8, S::Pending));
        m.failovers.push(ev("p9", "a", 20, S::Pending));
        assert_eq!(promote_floor(&m, "p3"), 8);
    }

    // ---- #2152: an owner back between a promote's first map and its last ----

    use proto::{LeaseWithheld, LocalPartition, NodeStatus};
    use std::cell::{Cell, RefCell};

    type Survey = HashMap<String, Option<NodeStatus>>;

    /// Another's change to the map a promote was about to set (#2390).
    type Theirs = fn(&mut ClusterMap);

    /// A scripted [`Promoter`]: each survey answers the next of `surveys`, each `set_map`
    /// reaches `held` nodes, and each clock read moves `step` ns on. Nothing waits.
    struct Fake {
        map: RefCell<ClusterMap>,
        surveys: RefCell<Vec<Survey>>,
        held: usize,
        clock: Cell<u64>,
        step: u64,
        stamped: Cell<bool>,
        /// The next run stops after its stamp, before its map (as `STOP_AFTER_STAMP`).
        stop_after_stamp: Cell<bool>,
        /// #2390: another's map got in first. The map that finishes a promote isn't set;
        /// this one's change to it is, at the same version, and the set fails as a node
        /// refuses a map no newer than its own.
        first: Cell<Option<Theirs>>,
        /// #2390: the writer finished the promote before step 3 read the map: the first
        /// read after the stamp finds its finishing map.
        finished_before_read: Cell<bool>,
        /// #2399: the writer set a map of its own (its change to the map as it stands, one
        /// version on) just before step 1's set, which the writer then refuses as built on
        /// an older map (`Conflict`); with `refused`, refused another way instead.
        landed_before_first: Cell<Option<Theirs>>,
        refused: Cell<bool>,
    }

    impl Promoter for Fake {
        async fn row(&self, _id: &str, partition: &str) -> Result<Option<LocalPartition>, Failure> {
            // b's copy: a replica from its bootstrap at epoch 3, until it's stamped at 4.
            let mut lp = LocalPartition {
                id: partition.into(),
                epoch: 3,
                replica_applied_seqno: 7,
                ..Default::default()
            };
            if self.stamped.get() {
                lp.epoch = 4;
                lp.set_role(proto::PartitionRole::Owner);
            } else {
                lp.set_role(proto::PartitionRole::Replica);
            }
            Ok(Some(lp))
        }

        async fn map(&self) -> Result<ClusterMap, Failure> {
            if self.stamped.get() && self.finished_before_read.replace(false) {
                let mut m = self.map.borrow_mut();
                m.map_version += 1;
                m.partitions[0].node = "b".into();
                m.partitions[0].epoch = 4;
                m.partitions[0].replicas.clear();
                for e in &mut m.failovers {
                    e.set_state(S::Done);
                }
            }
            Ok(self.map.borrow().clone())
        }

        async fn set_map(&self, m: ClusterMap) -> Result<Set, Failure> {
            let version = m.map_version;
            if let Some(theirs) = self.landed_before_first.take() {
                if self.refused.get() {
                    return Err(Failure::usage("http://a: the test's other refusal"));
                }
                let mut now = self.map.borrow_mut();
                now.map_version += 1;
                theirs(&mut now);
                return Err(Failure::conflict(&format!(
                    "http://a: the cluster map is at version {}, and this map's version \
                     {version} doesn't follow it: it was built on an older map. Re-read it and \
                     set it again",
                    now.map_version
                )));
            }
            if m.failovers.iter().any(|e| e.state() == S::Done)
                && let Some(theirs) = self.first.take()
            {
                let mut m = m;
                theirs(&mut m);
                *self.map.borrow_mut() = m;
                return Err(Failure::usage(&format!(
                    "http://a: map_version {version} isn't newer than this node's {version}"
                )));
            }
            *self.map.borrow_mut() = m;
            Ok(Set {
                version,
                held: self.held,
            })
        }

        fn now(&self) -> u64 {
            let t = self.clock.get() + self.step;
            self.clock.set(t);
            t
        }

        async fn sleep(&self, d: Duration) {
            self.clock
                .set(self.clock.get() + u64::try_from(d.as_nanos()).unwrap());
        }

        async fn survey(&self, _wait: Duration) -> Result<Survey, Failure> {
            let mut s = self.surveys.borrow_mut();
            assert!(!s.is_empty(), "a survey the test didn't expect");
            Ok(s.remove(0))
        }

        async fn stamp(&self, _id: &str, _req: proto::StampRequest) -> Result<Vec<u8>, Failure> {
            self.stamped.set(true);
            Ok(b"fork".to_vec())
        }

        async fn wait_closed(&self, _id: &str, _partition: &str) -> Result<(), Failure> {
            Ok(())
        }

        async fn wait_serving(&self, _id: &str, _p: &str, _epoch: u64) -> Result<(), Failure> {
            Ok(())
        }

        fn after_stamp(&self) -> Result<(), Failure> {
            if self.stop_after_stamp.replace(false) {
                return Err(Failure::usage("the test's stop after the stamp"));
            }
            Ok(())
        }
    }

    /// Runs `f` to its end: the fake never waits, so it's ready at once.
    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        let mut f = std::pin::pin!(f);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        match f.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(v) => v,
            std::task::Poll::Pending => panic!("the fake promote waited"),
        }
    }

    /// Three nodes with writer terms; p3 on c at epoch 3, b its replica.
    fn three() -> ClusterMap {
        ClusterMap {
            writer_term: 1,
            map_version: 10,
            nodes: ["a", "b", "c"]
                .map(|id| proto::Node {
                    id: id.into(),
                    ..Default::default()
                })
                .to_vec(),
            partitions: vec![Partition {
                id: "p3".into(),
                node: "c".into(),
                epoch: 3,
                history_epoch: 1,
                replicas: vec!["b".into()],
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    /// a and b answer with no grant and `lease_ms`; c, the owner, doesn't answer.
    fn quiet(lease_ms: u64) -> Survey {
        let mut s: Survey = ["a", "b"]
            .map(|id| {
                let st = NodeStatus {
                    node_id: id.into(),
                    lease_ms,
                    ..Default::default()
                };
                (id.to_owned(), Some(st))
            })
            .into_iter()
            .collect();
        s.insert("c".into(), None);
        s
    }

    fn fake(surveys: Vec<Survey>, held: usize, step: Duration) -> Fake {
        Fake {
            map: RefCell::new(three()),
            surveys: RefCell::new(surveys),
            held,
            clock: Cell::new(0),
            step: u64::try_from(step.as_nanos()).unwrap(),
            stamped: Cell::new(false),
            stop_after_stamp: Cell::new(false),
            first: Cell::new(None),
            finished_before_read: Cell::new(false),
            landed_before_first: Cell::new(None),
            refused: Cell::new(false),
        }
    }

    /// #2399: the writer's own map (a D335 second step: P's leaving replica settled) landed
    /// between the promote's read and its first map. That map isn't set: the run reports
    /// `MapChanged`, with nothing of its own in the map, and a run from the new map, as the
    /// CLI's next pass makes, finishes the promote on top of the writer's change.
    #[test]
    fn a_first_map_that_lost_to_the_writers_own_change_reports_map_changed_and_a_rerun_finishes() {
        let f = fake(
            vec![quiet(10_000), quiet(10_000), quiet(10_000), quiet(10_000)],
            2,
            Duration::from_millis(10),
        );
        let mut leaving = three();
        leaving.partitions[0].replicas_leaving = vec!["d".into()];
        *f.map.borrow_mut() = leaving.clone();
        f.landed_before_first
            .set(Some(|m| m.partitions[0].replicas_leaving.clear()));
        let err = block_on(run(&f, &leaving, "p3", "b", &failover())).unwrap_err();
        assert_eq!(err.code(), "MapChanged", "{}", err.message());
        assert!(err.message().contains("Run it again"), "{}", err.message());
        // Only the writer's change is in: no pending promote, b still a replica, unstamped.
        {
            let m = f.map.borrow();
            assert_eq!(m.map_version, 11);
            assert!(m.partitions[0].replicas_leaving.is_empty());
            assert!(m.failovers.is_empty());
            assert_eq!(m.partitions[0].replicas, ["b"]);
        }
        assert!(!f.stamped.get());
        // The next pass, from the new map.
        let m = f.map.borrow().clone();
        let done = block_on(run(&f, &m, "p3", "b", &failover())).unwrap();
        let m = f.map.borrow();
        assert_eq!((done.epoch, m.partitions[0].node.as_str()), (4, "b"));
        assert_eq!(m.failovers[0].state(), S::Done);
        assert!(
            m.partitions[0].replicas_leaving.is_empty(),
            "the writer's change kept"
        );
    }

    /// #2399: only a `Conflict` is a lost race. Step 1's set refused any other way fails the
    /// run with that refusal, as before.
    #[test]
    fn a_first_map_refused_otherwise_fails_with_its_refusal() {
        let f = fake(
            vec![quiet(10_000), quiet(10_000)],
            2,
            Duration::from_millis(10),
        );
        f.landed_before_first.set(Some(|_| {}));
        f.refused.set(true);
        let err = block_on(run(&f, &three(), "p3", "b", &failover())).unwrap_err();
        assert_eq!(err.code(), "Usage");
        assert_eq!(err.message(), "http://a: the test's other refusal");
    }

    /// #2399 (feed1248's point 4): the promotes of P pending to other nodes, which the CLI's
    /// next pass compares with its first pass's, so it never takes over one begun since.
    #[test]
    fn others_pending_lists_ps_pending_promotes_to_other_nodes() {
        use proto::FailoverKind as K;
        let event = |partition: &str, to: &str, epoch: u64, state: S| {
            let mut e = proto::FailoverEvent {
                partition: partition.into(),
                to: to.into(),
                to_epoch: epoch,
                ..Default::default()
            };
            e.set_kind(K::Partition);
            e.set_state(state);
            e
        };
        let mut m = three();
        m.failovers = vec![
            event("p3", "c", 5, S::Pending),
            event("p3", "b", 6, S::Pending),
            event("p3", "a", 4, S::Abandoned),
            event("p1", "a", 7, S::Pending),
        ];
        assert_eq!(others_pending(&m, "p3", "b"), [("c".to_owned(), 5)]);
        assert!(others_pending(&three(), "p3", "b").is_empty());
        // A later pass stops on one begun since, naming it; one there before, or one to b
        // itself (joined, as a rerun joins it), doesn't stop it.
        let before = others_pending(&three(), "p3", "b");
        assert_eq!(
            begun_since(&before, &m, "p3", "b").as_deref(),
            Some(
                "a promote of p3 to node \"c\" (epoch 5) began while this one's first map was \
                 refused: this promote stops rather than take it over. Check phdb cluster \
                 status, then run it again if it's still wanted"
            )
        );
        assert_eq!(
            begun_since(&others_pending(&m, "p3", "b"), &m, "p3", "b"),
            None
        );
        let mut joins = three();
        joins.failovers = vec![event("p3", "b", 6, S::Pending)];
        assert_eq!(begun_since(&before, &joins, "p3", "b"), None);
    }

    /// #2399: the CLI's passes. A pass that lost its first map's race runs again; one that
    /// succeeds, or fails otherwise, ends them; and when the last pass loses too, the failure
    /// is the map's `Conflict`, never the internal `MapChanged` (cli692's S2 on #2400).
    #[test]
    fn promote_passes_run_again_once_and_end_on_conflict() {
        let lost =
            || Failure::map_changed("the cluster map changed during the promote's first step");
        let script = |answers: Vec<Result<u8, Failure>>| {
            let answers = RefCell::new(answers);
            let calls = Cell::new(0);
            let out = block_on(in_passes(|| {
                calls.set(calls.get() + 1);
                let next = answers.borrow_mut().remove(0);
                async move { next }
            }));
            (out, calls.get())
        };
        let (out, calls) = script(vec![Err(lost()), Ok(7)]);
        assert_eq!((out.unwrap(), calls), (7, 2));
        let (out, calls) = script(vec![Ok(7)]);
        assert_eq!((out.unwrap(), calls), (7, 1));
        let (out, calls) = script(vec![Err(Failure::usage("refused")), Ok(7)]);
        let e = out.unwrap_err();
        assert_eq!((e.code(), e.message(), calls), ("Usage", "refused", 1));
        let (out, calls) = script(vec![Err(lost()), Err(lost()), Ok(7)]);
        let e = out.unwrap_err();
        assert_eq!((e.code(), calls), ("Conflict", PROMOTE_PASSES));
        assert!(e.message().contains("first step"), "{}", e.message());
    }

    /// D336 (cli692's Q1 on #2239): a promote stopped after its stamp, before its map, is run
    /// again. The rerun finds the copy stamped, stamps it again (which only answers its fork
    /// token), and records the token and a PENDING tail in the event its map finishes.
    #[test]
    fn a_promote_rerun_after_its_stamp_records_the_fork_token() {
        let f = fake(
            vec![quiet(10_000), quiet(10_000)],
            2,
            Duration::from_secs(1),
        );
        f.stop_after_stamp.set(true);
        block_on(run(&f, &three(), "p3", "b", &failover())).unwrap_err();
        assert!(f.stamped.get());
        assert_eq!(f.map.borrow().failovers[0].state(), S::Pending);
        let m = f.map.borrow().clone();
        block_on(run(&f, &m, "p3", "b", &failover())).unwrap();
        let m = f.map.borrow();
        let e = &m.failovers[0];
        assert_eq!(e.state(), S::Done);
        assert_eq!(e.tail_state(), proto::TailState::Pending);
        assert_eq!(&e.fork_token[..], b"fork");
        assert_eq!((e.from_history_epoch, e.from_epoch), (1, 3));
    }

    /// #2390: the writer set the map that finishes a pending promote between this run's read
    /// and its set. The run reports the promote done, as the writer finished it, with the
    /// coverage its event records, at the writer's map version; then it waits for the
    /// partition to serve, as any completion does.
    #[test]
    fn a_promote_the_writer_finished_first_reports_done_with_its_events_coverage() {
        let how = How::Manual {
            old_unreachable: true,
            count_exact: false,
            coverage: Coverage::Covered,
            in_doubt_xids: Vec::new(),
            in_doubt_count: 0,
            transfers: Vec::new(),
        };
        let f = fake(
            vec![quiet(10_000), quiet(10_000)],
            2,
            Duration::from_millis(10),
        );
        // The writer's finishing map: the same change (its duties finish a pending promote
        // as step 3 does), without this run's tail fields.
        f.first.set(Some(|m| {
            for e in &mut m.failovers {
                e.fork_token = Default::default();
                e.set_tail_state(proto::TailState::Unspecified);
            }
        }));
        let done = block_on(run(&f, &three(), "p3", "b", &how)).unwrap();
        assert_eq!(
            done.found_finished,
            Some((Found::AfterSet, Coverage::Covered))
        );
        let m = f.map.borrow();
        assert_eq!(done.map_version, m.map_version);
        assert_eq!((done.epoch, m.partitions[0].node.as_str()), (4, "b"));
        assert_eq!(m.failovers[0].state(), S::Done);
        // Finished before step 3's read (feed1248's case): done, at the writer's version,
        // where it was "the map changed during the promote".
        let f = fake(
            vec![quiet(10_000), quiet(10_000)],
            2,
            Duration::from_millis(10),
        );
        f.finished_before_read.set(true);
        let done = block_on(run(&f, &three(), "p3", "b", &how)).unwrap();
        assert_eq!(
            done.found_finished,
            Some((Found::AtRead, Coverage::Covered))
        );
        assert_eq!(done.map_version, f.map.borrow().map_version);
        // A promote that set its own last map says nothing of another's.
        let f = fake(
            vec![quiet(10_000), quiet(10_000)],
            2,
            Duration::from_millis(10),
        );
        let done = block_on(run(&f, &three(), "p3", "b", &how)).unwrap();
        assert_eq!(done.found_finished, None);
    }

    /// #2390: any other map in first still fails the promote with its conflict: one that
    /// abandoned it, one that left it pending, or one that finished it somewhere else.
    #[test]
    fn a_promote_whose_last_map_lost_to_any_other_change_still_fails() {
        let cases: [(&str, Theirs); 3] = [
            ("abandoned", |m| {
                m.failovers[0].set_state(S::Abandoned);
                m.partitions[0].node = "c".into();
                m.partitions[0].epoch = 3;
            }),
            ("still pending", |m| {
                m.failovers[0].set_state(S::Pending);
                m.partitions[0].node = "c".into();
                m.partitions[0].epoch = 3;
            }),
            ("done at another epoch", |m| {
                m.partitions[0].epoch = 5;
                m.failovers[0].to_epoch = 5;
            }),
        ];
        for (case, theirs) in cases {
            let f = fake(
                vec![quiet(10_000), quiet(10_000)],
                2,
                Duration::from_millis(10),
            );
            f.first.set(Some(theirs));
            let e = block_on(run(&f, &three(), "p3", "b", &failover())).unwrap_err();
            assert!(e.message().contains("isn't newer than"), "{case}: {e:?}");
        }
    }

    fn failover() -> How {
        How::Failover {
            in_doubt_xids: Vec::new(),
            in_doubt_count: 0,
            coverage: Coverage::Unspecified,
            transfers: Vec::new(),
        }
    }

    #[test]
    fn a_failover_finishes_when_both_surveys_find_no_grant_to_the_owner() {
        let f = fake(
            vec![quiet(10_000), quiet(10_000)],
            2,
            Duration::from_secs(1),
        );
        let done = block_on(run(&f, &three(), "p3", "b", &failover())).unwrap();
        assert!(done.warnings.is_empty(), "{:?}", done.warnings);
        assert!(f.stamped.get());
        let m = f.map.borrow();
        assert_eq!(
            (m.partitions[0].node.as_str(), m.partitions[0].epoch),
            ("b", 4)
        );
        assert_eq!(m.failovers[0].state(), S::Done);
    }

    #[test]
    fn a_failover_whose_owner_took_a_grant_before_its_first_map_landed_is_abandoned_unstamped() {
        // The issue's race: the owner renewed at the old map before the pending promote
        // reached the grantors. The second survey sees the grant, and the promote stops
        // before its stamp, with b back among p3's replicas.
        let mut back = quiet(10_000);
        back.get_mut("a")
            .unwrap()
            .as_mut()
            .unwrap()
            .grants
            .push(LeaseWithheld {
                partition: "p3".into(),
                holder: "c".into(),
                remaining_ms: 4_000,
            });
        let f = fake(vec![quiet(10_000), back], 2, Duration::from_secs(1));
        let e = block_on(run(&f, &three(), "p3", "b", &failover())).unwrap_err();
        assert!(
            e.message().contains("grants p3's lease to its owner"),
            "{}",
            e.message()
        );
        assert!(!f.stamped.get());
        let m = f.map.borrow();
        assert_eq!(m.failovers[0].state(), S::Abandoned);
        assert_eq!(
            (m.partitions[0].node.as_str(), m.partitions[0].epoch),
            ("c", 3)
        );
        assert_eq!(m.partitions[0].replicas, ["b"]);
    }

    #[test]
    fn a_failover_whose_first_map_misses_a_majority_stays_pending_unstamped() {
        let f = fake(vec![quiet(10_000)], 1, Duration::from_secs(1));
        let e = block_on(run(&f, &three(), "p3", "b", &failover())).unwrap_err();
        assert!(e.message().contains("not a majority"), "{}", e.message());
        assert!(!f.stamped.get());
        assert_eq!(f.map.borrow().failovers[0].state(), S::Pending);
    }

    #[test]
    fn surveys_more_than_a_lease_apart_abandon_the_promote() {
        // 11 s between the clock reads, with 10 s leases: a grant taken after the first
        // survey could have run out before the second (L·0.99/1.01 is 9.8 s).
        // The first survey, slower than a sixth of the lease, is taken again (#2171).
        let f = fake(
            vec![quiet(10_000), quiet(10_000), quiet(10_000)],
            2,
            Duration::from_secs(11),
        );
        let e = block_on(run(&f, &three(), "p3", "b", &failover())).unwrap_err();
        assert!(e.message().contains("more than a lease"), "{}", e.message());
        assert!(!f.stamped.get());
        assert_eq!(f.map.borrow().failovers[0].state(), S::Abandoned);
    }

    #[test]
    fn with_no_lease_reported_the_promote_goes_on_with_a_warning_naming_the_nodes() {
        // The coordinator's ruling: older nodes (lease_ms 0) don't stop it.
        let f = fake(
            vec![quiet(0), quiet(0), quiet(0)],
            2,
            Duration::from_secs(30),
        );
        let done = block_on(run(&f, &three(), "p3", "b", &failover())).unwrap();
        assert_eq!(done.warnings.len(), 1, "{:?}", done.warnings);
        assert!(done.warnings[0].contains("a, b"), "{}", done.warnings[0]);
        assert!(f.stamped.get());
    }

    /// The owner just stopped: `--old-unreachable` waits its grants out, then goes on;
    /// grants still live after two leases mean the owner renews, so it doesn't start.
    #[test]
    fn an_unreachable_owners_grants_are_waited_out() {
        let granted = |ms| {
            let mut s = quiet(10_000);
            s.get_mut("a")
                .unwrap()
                .as_mut()
                .unwrap()
                .grants
                .push(LeaseWithheld {
                    partition: "p3".into(),
                    holder: "c".into(),
                    remaining_ms: ms,
                });
            s
        };
        let how = How::Manual {
            old_unreachable: true,
            count_exact: false,
            coverage: Coverage::Unspecified,
            in_doubt_xids: Vec::new(),
            in_doubt_count: 0,
            transfers: Vec::new(),
        };
        let f = fake(
            vec![granted(4_000), quiet(10_000), quiet(10_000)],
            2,
            Duration::from_millis(10),
        );
        block_on(run(&f, &three(), "p3", "b", &how)).unwrap();
        assert!(f.stamped.get());
        // A renewal on its way down is waited out too.
        let f = fake(
            vec![granted(4_000), granted(9_000), quiet(10_000), quiet(10_000)],
            2,
            Duration::from_millis(10),
        );
        block_on(run(&f, &three(), "p3", "b", &how)).unwrap();
        assert!(f.stamped.get());
        // 4.5 + 9.5 + 9.5 s of grants: past two 10 s leases, the owner renews.
        let f = fake(
            vec![
                granted(4_000),
                granted(9_000),
                granted(9_000),
                granted(9_000),
            ],
            2,
            Duration::from_millis(10),
        );
        let e = block_on(run(&f, &three(), "p3", "b", &how)).unwrap_err();
        assert!(e.message().contains("didn't start"), "{}", e.message());
        assert!(!f.stamped.get());
        assert!(f.map.borrow().failovers.is_empty());
    }

    #[test]
    fn a_promote_of_a_fenced_reachable_owner_doesnt_survey() {
        // The operator fenced or closed it, so it can't take writes: no survey (the fake
        // panics on one), and its first map needn't reach a majority (held 1 of 3).
        let f = fake(Vec::new(), 1, Duration::from_secs(1));
        let how = How::Manual {
            old_unreachable: false,
            count_exact: false,
            coverage: Coverage::Unspecified,
            in_doubt_xids: Vec::new(),
            in_doubt_count: 0,
            transfers: Vec::new(),
        };
        block_on(run(&f, &three(), "p3", "b", &how)).unwrap();
        assert!(f.stamped.get());
    }

    /// D335 PR 3a: the event records the partition's `replica_acks` and what the promote
    /// claims about acknowledged writes, with where a loss may begin.
    #[test]
    fn a_promotes_event_records_its_replica_acks_and_coverage() {
        for (coverage, want, lost) in [
            (Coverage::Covered, proto::FailoverCoverage::Covered, None),
            (
                Coverage::NotCovered(Pos { seqno: 7, n: 2 }),
                proto::FailoverCoverage::NotCovered,
                Some(proto::Position { seqno: 7, n: 2 }),
            ),
            // A flag recorded without its position: no `lost_from`, not (0, 0) (feed1248's
            // N1 on #2305).
            (
                Coverage::NotCovered(Pos::default()),
                proto::FailoverCoverage::NotCovered,
                None,
            ),
            // Forced, with where the loss may begin when the check knew it (feed1248's S1).
            (
                Coverage::ForcedLoss(Some(Pos { seqno: 9, n: 1 })),
                proto::FailoverCoverage::ForcedLoss,
                Some(proto::Position { seqno: 9, n: 1 }),
            ),
            (
                Coverage::ForcedLoss(None),
                proto::FailoverCoverage::ForcedLoss,
                None,
            ),
        ] {
            let f = fake(Vec::new(), 1, Duration::from_secs(1));
            let mut m = three();
            for q in m.partitions.iter_mut().filter(|q| q.id == "p3") {
                q.replica_acks = 1;
            }
            *f.map.borrow_mut() = m.clone();
            // Forced over an owner's in-doubt shares, the event names them (feed1248's N2).
            let forced = matches!(coverage, Coverage::ForcedLoss(None));
            let how = How::Manual {
                old_unreachable: false,
                count_exact: false,
                coverage,
                in_doubt_xids: if forced {
                    vec!["x1".into()]
                } else {
                    Vec::new()
                },
                in_doubt_count: u64::from(forced),
                transfers: Vec::new(),
            };
            block_on(run(&f, &m, "p3", "b", &how)).unwrap();
            let map = f.map.borrow();
            let e = map
                .failovers
                .iter()
                .find(|e| e.partition == "p3")
                .expect("the promote's event");
            assert_eq!(
                (e.replica_acks, e.coverage(), e.lost_from),
                (1, want, lost),
                "{e:?}"
            );
            assert_eq!(e.in_doubt_count, u64::from(forced), "{e:?}");
            assert_eq!(e.in_doubt_xids.len(), usize::from(forced), "{e:?}");
        }
    }

    /// #2171: with a node down, putting the copy back among the replicas is refused (every
    /// node must answer to add one), so the abandon goes ahead without it and says so.
    #[test]
    fn an_abandon_whose_re_add_is_refused_abandons_without_it() {
        struct Refusing(Fake);
        impl Promoter for Refusing {
            async fn row(&self, id: &str, p: &str) -> Result<Option<LocalPartition>, Failure> {
                self.0.row(id, p).await
            }
            async fn map(&self) -> Result<ClusterMap, Failure> {
                self.0.map().await
            }
            async fn set_map(&self, m: ClusterMap) -> Result<Set, Failure> {
                let readds = m.partitions[0].replicas.iter().any(|r| r == "b")
                    && m.failovers.iter().any(|e| e.state() == S::Abandoned);
                if readds {
                    return Err(Failure::usage("the map can't add a read replica"));
                }
                self.0.set_map(m).await
            }
            fn now(&self) -> u64 {
                self.0.now()
            }
            async fn survey(&self, wait: Duration) -> Result<Survey, Failure> {
                self.0.survey(wait).await
            }
            async fn sleep(&self, d: Duration) {
                self.0.sleep(d).await;
            }
            async fn stamp(&self, id: &str, req: proto::StampRequest) -> Result<Vec<u8>, Failure> {
                self.0.stamp(id, req).await
            }
            async fn wait_closed(&self, id: &str, p: &str) -> Result<(), Failure> {
                self.0.wait_closed(id, p).await
            }
            async fn wait_serving(&self, id: &str, p: &str, e: u64) -> Result<(), Failure> {
                self.0.wait_serving(id, p, e).await
            }
        }
        let mut back = quiet(10_000);
        back.get_mut("a")
            .unwrap()
            .as_mut()
            .unwrap()
            .grants
            .push(LeaseWithheld {
                partition: "p3".into(),
                holder: "c".into(),
                remaining_ms: 4_000,
            });
        let f = Refusing(fake(vec![quiet(10_000), back], 2, Duration::from_secs(1)));
        let e = block_on(run(&f, &three(), "p3", "b", &failover())).unwrap_err();
        assert!(
            e.message().contains("once every node answers"),
            "{}",
            e.message()
        );
        let m = f.0.map.borrow();
        assert_eq!(m.failovers[0].state(), S::Abandoned);
        assert!(m.partitions[0].replicas.is_empty());
    }

    #[test]
    fn the_owner_back_test_needs_all_but_majority_minus_two_of_the_others() {
        let m = three();
        let p = &m.partitions[0];
        assert_eq!(owner_back(&m, p, &quiet(10_000)), None);
        // Three nodes: a lease needs one other grant, so both others must be asked.
        let mut s = quiet(10_000);
        s.insert("a".into(), None);
        assert!(owner_back(&m, p, &s).unwrap().contains("a didn't answer"));
        let mut s = quiet(10_000);
        s.get_mut("b").unwrap().as_mut().unwrap().grace_remaining_ms = 500;
        assert!(owner_back(&m, p, &s).unwrap().contains("b restarted"));
        // The owner answers with no lease of p3: the others' silence doesn't matter.
        let mut s = quiet(10_000);
        s.insert("a".into(), None);
        let mut lp = LocalPartition {
            id: "p3".into(),
            epoch: 3,
            ..Default::default()
        };
        lp.set_role(proto::PartitionRole::Owner);
        lp.set_state(proto::LocalPartitionState::Fenced);
        let owner = NodeStatus {
            node_id: "c".into(),
            partitions: vec![lp.clone()],
            ..Default::default()
        };
        s.insert("c".into(), Some(owner.clone()));
        assert_eq!(owner_back(&m, p, &s), None);
        // With a lease running there, it does.
        lp.lease_remaining_ms = 700;
        s.insert(
            "c".into(),
            Some(NodeStatus {
                partitions: vec![lp],
                ..owner
            }),
        );
        assert!(owner_back(&m, p, &s).unwrap().contains("a didn't answer"));
        // Five nodes: a lease needs two other grants, so one of four may be missing.
        let mut m5 = three();
        for id in ["d", "e"] {
            m5.nodes.push(proto::Node {
                id: id.into(),
                ..Default::default()
            });
        }
        let mut s = quiet(10_000);
        s.insert(
            "d".into(),
            Some(NodeStatus {
                node_id: "d".into(),
                ..Default::default()
            }),
        );
        s.insert("e".into(), None);
        assert_eq!(owner_back(&m5, &m5.partitions[0], &s), None);
        s.insert("d".into(), None);
        assert!(owner_back(&m5, &m5.partitions[0], &s).is_some());
    }

    /// D331 (the coordinator's ruling): from HANDING_OVER through CLEANING a range move
    /// holds both its partitions against a promote or a failover, the one site both take
    /// ([`run`] checks it first and again before its map). Before it (and ABORTING) the move
    /// aborts on an epoch change instead; a NODE move and another partition's don't count.
    #[test]
    fn a_range_move_holds_both_its_partitions_only_at_its_hand_over() {
        // #2154 (the coordinator's ruling): HANDING_OVER holds both. Past the commit point the
        // source may go, and the target only to a copy holding the range
        // (`target_copy_holds`). Before it, the move aborts on an epoch change instead. A
        // NODE move and another partition's don't count.
        use proto::{MoveKind, MovePhase as P, MoveStatus, RangeMove};
        let with = |phase: P, kind: MoveKind| {
            let mut m = with_p3(5);
            let mut r = RangeMove {
                id: "mv1".into(),
                kind: kind as i32,
                table: "t".into(),
                from: "p3".into(),
                to: "p4".into(),
                final_seqno: 40,
                ..Default::default()
            };
            r.set_phase(phase);
            m.moves.push(r);
            m
        };
        let m = with(P::HandingOver, MoveKind::Range);
        for p in ["p3", "p4"] {
            let why = range_move_holds(&m, p).unwrap_or_else(|| panic!("{p}"));
            assert!(why.contains("range move mv1"), "{why}");
        }
        assert_eq!(range_move_holds(&m, "p9"), None);
        assert_eq!(
            range_move_holds(&with(P::HandingOver, MoveKind::Node), "p3"),
            None
        );
        for phase in [
            P::Copying,
            P::CatchingUp,
            P::Aborting,
            P::HandedOver,
            P::Cleaning,
        ] {
            let m = with(phase, MoveKind::Range);
            assert_eq!(range_move_holds(&m, "p3"), None, "{phase:?}");
            assert_eq!(range_move_holds(&m, "p4"), None, "{phase:?}");
        }
        // The target past the commit point: only a copy whose own rows show the copy done
        // and caught up through `final_seqno`.
        let row = |done: bool, applied: u64| proto::LocalPartition {
            id: "p4".into(),
            moves: vec![MoveStatus {
                id: "mv1".into(),
                copy_done: done,
                source_applied_seqno: applied,
                ..Default::default()
            }],
            ..Default::default()
        };
        for phase in [P::HandedOver, P::Cleaning] {
            let m = with(phase, MoveKind::Range);
            assert!(
                target_copy_holds(&m, "p4", &row(true, 40)).is_ok(),
                "{phase:?}"
            );
            assert!(target_copy_holds(&m, "p4", &row(true, 39)).is_err());
            assert!(target_copy_holds(&m, "p4", &row(false, 40)).is_err());
            assert!(target_copy_holds(&m, "p4", &proto::LocalPartition::default()).is_err());
            // The source's copies, and another partition's, need nothing.
            assert!(target_copy_holds(&m, "p3", &proto::LocalPartition::default()).is_ok());
        }
        for phase in [P::Copying, P::CatchingUp, P::HandingOver, P::Aborting] {
            let m = with(phase, MoveKind::Range);
            assert!(
                target_copy_holds(&m, "p4", &proto::LocalPartition::default()).is_ok(),
                "{phase:?}: before the commit point the target's copy isn't the range's"
            );
        }
    }

    #[test]
    fn the_window_keeps_sixteen_finished_events_and_every_pending_one() {
        let mut m = with_p3(1);
        push_event(&mut m, ev("p3", "b", 100, S::Pending));
        for i in 0..20 {
            push_event(&mut m, ev("p1", "a", i, S::Done));
        }
        assert_eq!(m.failovers.len(), super::super::map::FAILOVER_EVENTS + 1);
        assert_eq!(m.failovers[0].to_epoch, 100, "the pending one stays");
        assert_eq!(m.failovers[1].to_epoch, 4, "the oldest finished ones went");
        assert_eq!(m.failovers.last().unwrap().to_epoch, 19);
    }
}

#[cfg(test)]
mod tail_tests {
    use super::*;

    fn done_tail(p: &str, epoch: u64, tail: proto::TailState) -> proto::FailoverEvent {
        let mut e = proto::FailoverEvent {
            partition: p.into(),
            from: "a".into(),
            to: "b".into(),
            to_epoch: epoch,
            fork_token: format!("fork{epoch}").into_bytes().into(),
            ..Default::default()
        };
        e.set_kind(proto::FailoverKind::Partition);
        e.set_state(proto::FailoverState::Done);
        e.set_tail_state(tail);
        e
    }

    /// D336, the owner's Q5: past 4 PENDING tails of a partition, the oldest are DISCARDED
    /// and their tokens cleared; another partition's are untouched.
    #[test]
    fn past_four_pending_tails_the_oldest_are_discarded() {
        let mut m = proto::ClusterMap::default();
        for epoch in 1..=6 {
            m.failovers
                .push(done_tail("p1", epoch, proto::TailState::Pending));
        }
        m.failovers
            .push(done_tail("p2", 1, proto::TailState::Pending));
        discard_past_cap(&mut m, "p1");
        let states: Vec<_> = m.failovers.iter().map(|e| e.tail_state()).collect();
        use proto::TailState::{Discarded, Pending};
        assert_eq!(
            states,
            [
                Discarded, Discarded, Pending, Pending, Pending, Pending, Pending
            ]
        );
        assert!(m.failovers[0].fork_token.is_empty());
        assert!(!m.failovers[2].fork_token.is_empty());
    }

    /// D336: a finished event whose tail is PENDING is kept past the ring of finished events.
    #[test]
    fn a_pending_tail_is_kept_past_the_event_ring() {
        let mut m = proto::ClusterMap::default();
        m.failovers
            .push(done_tail("p1", 1, proto::TailState::Pending));
        for epoch in 2..=(super::super::map::FAILOVER_EVENTS as u64 + 3) {
            push_event(&mut m, done_tail("p2", epoch, proto::TailState::None));
        }
        assert_eq!(m.failovers[0].partition, "p1");
        assert_eq!(m.failovers[0].tail_state(), proto::TailState::Pending);
    }

    /// D336: which promotes leave a tail to replay.
    #[test]
    fn a_tail_is_pending_when_the_old_owner_may_hold_commits() {
        let mut e = proto::FailoverEvent::default();
        let failover = How::Failover {
            in_doubt_xids: Vec::new(),
            in_doubt_count: 0,
            coverage: Coverage::Unspecified,
            transfers: Vec::new(),
        };
        let unreachable = How::Manual {
            old_unreachable: true,
            count_exact: false,
            coverage: Coverage::Unspecified,
            in_doubt_xids: Vec::new(),
            in_doubt_count: 0,
            transfers: Vec::new(),
        };
        let reachable = How::Manual {
            old_unreachable: false,
            count_exact: false,
            coverage: Coverage::Unspecified,
            in_doubt_xids: Vec::new(),
            in_doubt_count: 0,
            transfers: Vec::new(),
        };
        let exact = How::Manual {
            old_unreachable: false,
            count_exact: true,
            coverage: Coverage::Unspecified,
            in_doubt_xids: Vec::new(),
            in_doubt_count: 0,
            transfers: Vec::new(),
        };
        assert_eq!(tail_state(&failover, &e), proto::TailState::Pending);
        assert_eq!(tail_state(&unreachable, &e), proto::TailState::Pending);
        // The owner's durable seqno unknown: it may.
        assert_eq!(tail_state(&exact, &e), proto::TailState::Pending);
        (e.applied_seqno, e.primary_seqno) = (10, 10);
        assert_eq!(tail_state(&exact, &e), proto::TailState::None);
        // #2339: the same count, only a lower bound (the owner closed, fenced by its lease,
        // or a settle that didn't finish): the owner may hold more.
        assert_eq!(tail_state(&reachable, &e), proto::TailState::Pending);
        e.primary_seqno = 11;
        assert_eq!(tail_state(&exact, &e), proto::TailState::Pending);
        assert_eq!(tail_state(&reachable, &e), proto::TailState::Pending);
    }
}
