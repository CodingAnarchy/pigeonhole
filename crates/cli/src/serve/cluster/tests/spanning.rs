//! Transactions across partitions (D329 PR 2a): a transaction begun with `spans_partitions`
//! reads and writes rows of any partition, and commits them atomically. `Three::start`:
//! node a serves p1 (users < "m"), b serves p2 (users >= "m"), c only routes.

use super::*;

pub(super) async fn begin_spanning(port: u16, row: &str) -> Result<String, tonic::Status> {
    let r = super::super::proto::BeginRequest {
        durability: 0,
        route: route_row(row),
        spans_partitions: true,
    };
    Ok(txns(port).await.begin(r).await?.into_inner().txn_id)
}

pub(super) async fn commit_parts(
    port: u16,
    id: &str,
    rows: Vec<super::super::proto::RowWrites>,
) -> Result<super::super::proto::TxnCommitResponse, tonic::Status> {
    let r = super::super::proto::TxnCommitRequest {
        replication: 0,
        txn_id: id.into(),
        rows,
    };
    Ok(txns(port).await.commit(r).await?.into_inner())
}

async fn channel(port: u16) -> tonic::transport::Channel {
    tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap()
}

pub(super) async fn abort(port: u16, id: &str) -> Result<(), tonic::Status> {
    let r = super::super::proto::TxnAbortRequest { txn_id: id.into() };
    txns(port).await.abort(r).await.map(drop)
}

#[test]
fn a_spanning_transaction_commits_rows_of_two_partitions_atomically() {
    let t = Three::start(["", "", ""]);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        // Home p2 (by "zed"), begun through c: its id is p2's, with the history epoch.
        let id = begin_spanning(c, "zed").await.unwrap();
        assert!(id.starts_with("p2:h"), "{id}");
        // A row of p1 (a branch) and one of p2 (the home), through different nodes.
        txn_write(a, &id, vec![put_row("alice", "1")], None)
            .await
            .unwrap();
        txn_write(b, &id, vec![put_row("yan", "1")], None)
            .await
            .unwrap();
        // Nothing is visible before the commit.
        assert_eq!(get_row(c, "alice").await.unwrap(), None);
        // The transaction reads its own branch's row... at its snapshot (a write isn't read
        // back before commit, as in-process), and a row through another node.
        assert_eq!(txn_get(c, &id, "bob").await.unwrap(), None);
        let reply = commit_parts(a, &id, vec![put_row("bob", "2")])
            .await
            .unwrap();
        let parts: Vec<(&str, bool)> = reply
            .parts
            .iter()
            .map(|p| (p.partition.as_str(), p.applied))
            .collect();
        assert_eq!(parts, [("p2", true), ("p1", true)], "{reply:?}");
        assert!(reply.parts.iter().all(|p| p.seqno > 0), "{reply:?}");
        assert_eq!(
            reply.commit.as_ref().map(|c| c.seqno),
            Some(reply.parts[0].seqno)
        );
        for (row, v) in [("alice", "1"), ("bob", "2"), ("yan", "1")] {
            assert_eq!(get_row(c, row).await.unwrap(), Some(v.as_bytes().to_vec()));
        }
        // A Commit sent again answers the first outcome, parts and all.
        let again = commit_parts(b, &id, Vec::new()).await.unwrap();
        assert_eq!(again, reply);
        // The branch's rows are free again: a plain write to them commits at once.
        put(c, "alice", "3").await;
    });
}

#[test]
fn without_the_opt_in_a_row_of_another_partition_is_still_cross_partition() {
    let t = Three::start(["", "", ""]);
    let [_, _, c] = t.ports;
    t.rt.block_on(async {
        let id = begin(c, "zed", None).await.unwrap();
        assert!(!id.contains(":h"), "{id}");
        let e = txn_write(c, &id, vec![put_row("alice", "1")], None)
            .await
            .unwrap_err();
        assert_eq!(code(&e), "CrossPartition", "{e}");
    });
}

#[test]
fn a_read_only_spanning_transaction_commits_with_no_writes_and_no_parts() {
    let t = Three::start(["", "", ""]);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        put(c, "alice", "1").await;
        put(c, "zed", "1").await;
        let id = begin_spanning(a, "zed").await.unwrap();
        assert_eq!(txn_get(b, &id, "alice").await.unwrap(), Some(b"1".to_vec()));
        assert_eq!(txn_get(c, &id, "zed").await.unwrap(), Some(b"1".to_vec()));
        let reply = commit_parts(c, &id, Vec::new()).await.unwrap();
        assert!(reply.parts.is_empty(), "{reply:?}");
        // Its holds are gone: both rows take writes at once.
        put(c, "alice", "2").await;
        put(c, "zed", "2").await;
    });
}

#[test]
fn a_read_changed_on_a_branch_or_at_home_fails_the_commit_and_writes_nothing() {
    let t = Three::start(["", "", ""]);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        put(c, "alice", "0").await;
        put(c, "zed", "0").await;
        // A branch's read changed: its prepare refuses, so the commit is a Conflict.
        let id = begin_spanning(c, "zed").await.unwrap();
        assert_eq!(txn_get(c, &id, "alice").await.unwrap(), Some(b"0".to_vec()));
        txn_write(c, &id, vec![put_row("yan", "1")], None)
            .await
            .unwrap();
        put(a, "alice", "changed").await;
        let e = commit_parts(b, &id, Vec::new()).await.unwrap_err();
        assert_eq!(code(&e), "Conflict", "{e}");
        assert_eq!(get_row(c, "yan").await.unwrap(), None);
        // The home's read changed: the commit point refuses, and the branch that prepared
        // is aborted, its row free.
        let id = begin_spanning(c, "zed").await.unwrap();
        assert_eq!(txn_get(c, &id, "zed").await.unwrap(), Some(b"0".to_vec()));
        txn_write(c, &id, vec![put_row("bob", "1")], None)
            .await
            .unwrap();
        put(b, "zed", "changed").await;
        let e = commit_parts(a, &id, Vec::new()).await.unwrap_err();
        assert_eq!(code(&e), "Conflict", "{e}");
        assert_eq!(get_row(c, "bob").await.unwrap(), None);
        put(c, "bob", "free").await;
    });
}

#[test]
fn an_aborted_spanning_transaction_leaves_its_branches_free() {
    let t = Three::start(["", "", ""]);
    let [a, _, c] = t.ports;
    t.rt.block_on(async {
        let id = begin_spanning(c, "zed").await.unwrap();
        txn_write(
            a,
            &id,
            vec![put_row("alice", "1"), put_row("zed", "1")],
            None,
        )
        .await
        .unwrap();
        abort(c, &id).await.unwrap();
        assert_eq!(get_row(c, "alice").await.unwrap(), None);
        assert_eq!(get_row(c, "zed").await.unwrap(), None);
        put(c, "alice", "2").await;
        // The aborted transaction is gone.
        let e = commit_parts(c, &id, Vec::new()).await.unwrap_err();
        assert_eq!(code(&e), "NotFound", "{e}");
    });
}

/// Whether node a's p1 holds spanning transaction `id`'s share in doubt.
fn in_doubt(t: &Three, id: &str) -> bool {
    t.dbs[0]
        .in_doubt()
        .iter()
        .any(|(xid, _)| xid.as_slice() == id.as_bytes())
}

async fn set_fence(port: u16, p: &str, on: bool) {
    let r = super::super::proto::PartitionRequest {
        partition: p.into(),
        ..Default::default()
    };
    let mut c = client(port).await;
    if on {
        c.fence(r).await.unwrap();
    } else {
        c.unfence(r).await.unwrap();
    }
}

/// Commits `id` through `port` in a task of its own, paused at `step` until the test lets
/// it go (`abandon`: as if the home died there).
async fn paused_commit(
    port: u16,
    id: &str,
    step: crate::serve::cluster::spanning::seams::Step,
) -> (
    crate::serve::cluster::spanning::seams::Pause,
    tokio::task::JoinHandle<Result<super::super::proto::TxnCommitResponse, tonic::Status>>,
) {
    let pause = crate::serve::cluster::spanning::seams::pause(id, step);
    let id = id.to_owned();
    let task = tokio::spawn(async move { commit_parts(port, &id, Vec::new()).await });
    pause.reached.notified().await;
    (pause, task)
}

#[test]
fn a_read_only_commit_whose_branch_changed_lease_term_before_its_release_is_a_conflict() {
    // audit120's condition 2: the release answers only under the term the hold was taken in.
    // A fence and unfence between them leaves p1 serving, at a new term: the hold's
    // continuity is gone, so the commit is a Conflict.
    use crate::serve::cluster::spanning::seams::Step;
    let t = Three::start(["", "", ""]);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        put(c, "alice", "1").await;
        put(c, "zed", "1").await;
        let id = begin_spanning(b, "zed").await.unwrap();
        txn_get(c, &id, "alice").await.unwrap();
        txn_get(c, &id, "zed").await.unwrap();
        let (pause, commit) = paused_commit(c, &id, Step::Release).await;
        set_fence(a, "p1", true).await;
        set_fence(a, "p1", false).await;
        pause.go.send(false).unwrap();
        let e = commit.await.unwrap().unwrap_err();
        assert_eq!(code(&e), "Conflict", "{e}");
        // Unchanged, the same transaction shape commits.
        let id = begin_spanning(b, "zed").await.unwrap();
        txn_get(c, &id, "alice").await.unwrap();
        commit_parts(c, &id, Vec::new()).await.unwrap();
    });
}

#[test]
fn a_home_lost_before_its_commit_point_leaves_nothing_written_and_its_branch_in_doubt() {
    use crate::serve::cluster::spanning::seams::Step;
    let t = Three::start(["", "", ""]);
    let [_, _, c] = t.ports;
    t.rt.block_on(async {
        let id = begin_spanning(c, "zed").await.unwrap();
        txn_write(
            c,
            &id,
            vec![put_row("alice", "1"), put_row("zed", "1")],
            None,
        )
        .await
        .unwrap();
        let (pause, commit) = paused_commit(c, &id, Step::CommitPoint).await;
        pause.go.send(true).unwrap();
        let e = commit.await.unwrap().unwrap_err();
        assert_eq!(code(&e), "OutcomeUnknown", "{e}");
        // The home wrote nothing; p1's share is prepared and in doubt (no decision row:
        // 2b's resolver aborts it), its write not applied.
        assert_eq!(get_row(c, "zed").await.unwrap(), None);
        assert_eq!(get_row(c, "alice").await.unwrap(), None);
        assert!(in_doubt(&t, &id), "p1's share isn't in doubt");
    });
}

#[test]
fn a_home_lost_after_its_commit_point_has_committed_and_leaves_its_branch_in_doubt() {
    use crate::serve::cluster::spanning::seams::Step;
    let t = Three::start(["", "", ""]);
    let [_, _, c] = t.ports;
    t.rt.block_on(async {
        let id = begin_spanning(c, "zed").await.unwrap();
        txn_write(
            c,
            &id,
            vec![put_row("alice", "1"), put_row("zed", "1")],
            None,
        )
        .await
        .unwrap();
        let (pause, commit) = paused_commit(c, &id, Step::Decide).await;
        pause.go.send(true).unwrap();
        let e = commit.await.unwrap().unwrap_err();
        assert_eq!(code(&e), "OutcomeUnknown", "{e}");
        // The commit point committed: the home's row is there. p1's share waits in doubt
        // for 2b's resolver, which finds the decision row and commits it.
        assert_eq!(get_row(c, "zed").await.unwrap(), Some(b"1".to_vec()));
        assert_eq!(get_row(c, "alice").await.unwrap(), None);
        assert!(in_doubt(&t, &id), "p1's share isn't in doubt");
    });
}

#[test]
fn a_spanning_transaction_is_its_tokens_and_a_client_cant_call_the_branch_arms() {
    // cli692's S1 on the design: branch calls carry the client, so a branch is bound to its
    // token too; the prepare and decide arms are the nodes' own (cluster scope only).
    use super::super::proto::{BranchDecide, BranchPrepare, ForwardRequest, forward_request};
    let all = format!("write t0ken-a\nwrite t0ken-b\ncluster {NODE_TOKEN}\n");
    let t = Three::start([&all, &all, &all]);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        let r = super::super::proto::BeginRequest {
            durability: 0,
            route: route_row("zed"),
            spans_partitions: true,
        };
        let id = txns(c)
            .await
            .begin(with(r, Some("t0ken-a")))
            .await
            .unwrap()
            .into_inner()
            .txn_id;
        txn_write(a, &id, vec![put_row("alice", "1")], Some("t0ken-a"))
            .await
            .unwrap();
        // Another token: not found, home or branch.
        for row in ["alice", "yan"] {
            let e = txn_write(b, &id, vec![put_row(row, "2")], Some("t0ken-b"))
                .await
                .unwrap_err();
            assert_eq!(code(&e), "NotFound", "{row}: {e}");
        }
        // Another token's Abort finds nothing, and changes nothing (audit120's M1).
        let r = super::super::proto::TxnAbortRequest { txn_id: id.clone() };
        let e = txns(b)
            .await
            .abort(with(r, Some("t0ken-b")))
            .await
            .unwrap_err();
        assert_eq!(code(&e), "NotFound", "{e}");
        // A client token can't prepare or decide a branch itself.
        for op in [
            forward_request::Op::BranchPrepare(BranchPrepare {
                replication: 0,
                xid: id.clone(),
                read_only: false,
            }),
            forward_request::Op::BranchDecide(BranchDecide {
                xid: id.clone(),
                commit: true,
                hold: 0,
                term: 0,
            }),
        ] {
            let req = ForwardRequest {
                partition: "p1".into(),
                op: Some(op),
                ..Default::default()
            };
            let e = super::super::proto::cluster_client::ClusterClient::new(channel(a).await)
                .forward(with(req, Some("t0ken-a")))
                .await
                .unwrap_err();
            assert_eq!(code(&e), "PermissionDenied", "{e}");
        }
        let r = super::super::proto::TxnCommitRequest {
            replication: 0,
            txn_id: id.clone(),
            rows: Vec::new(),
        };
        let reply = txns(b)
            .await
            .commit(with(r, Some("t0ken-a")))
            .await
            .unwrap()
            .into_inner();
        // The branch's write is in: the other token's Abort didn't touch it.
        let parts: Vec<&str> = reply.parts.iter().map(|p| p.partition.as_str()).collect();
        assert_eq!(parts, ["p2", "p1"], "{reply:?}");
        assert_eq!(cell(&t.dbs[0], "alice"), Some(b"1".to_vec()));
    });
}

/// `row`'s value in partition database `db`, read directly.
fn cell(db: &pigeonhole::Pigeonhole, row: &str) -> Option<Vec<u8>> {
    db.table("users")
        .unwrap()
        .open()
        .unwrap()
        .get(row.as_bytes(), "f", b"q")
        .unwrap()
        .map(|c| c.value().to_vec())
}

#[test]
fn a_repeated_commit_with_branch_rows_answers_its_first_outcome_and_writes_them_once() {
    // audit120's M3: the home's session is taken before a Commit's rows go anywhere, so a
    // repeat finds the tombstone and sends nothing to the branch.
    let t = Three::start(["", "", ""]);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        let id = begin_spanning(c, "zed").await.unwrap();
        let first = commit_parts(a, &id, vec![put_row("alice", "1"), put_row("zed", "1")])
            .await
            .unwrap();
        let again = commit_parts(b, &id, vec![put_row("alice", "2"), put_row("zed", "2")])
            .await
            .unwrap();
        assert_eq!(again, first);
        assert_eq!(get_row(c, "alice").await.unwrap(), Some(b"1".to_vec()));
        assert_eq!(get_row(c, "zed").await.unwrap(), Some(b"1".to_vec()));
        // The decision table stays hidden from the schema (audit120's S5).
        let mut s = super::super::proto::schema_client::SchemaClient::new(channel(c).await);
        let tables = s
            .list_tables(super::super::proto::ListTablesRequest {})
            .await
            .unwrap()
            .into_inner()
            .tables;
        assert!(
            tables.iter().all(|t| !t.starts_with("__phdb_")),
            "{tables:?}"
        );
    });
}

/// Spanning transaction `id`'s decision row in home partition file `db`.
fn decision_row(db: &pigeonhole::Pigeonhole, id: &str) -> Option<Vec<u8>> {
    use crate::serve::cluster::spanning::{DECISION_FAMILY, DECISION_QUALIFIER, DECISIONS};
    let t = db.table(DECISIONS).ok()?.open().ok()?;
    t.get(id.as_bytes(), DECISION_FAMILY, DECISION_QUALIFIER)
        .ok()
        .flatten()
        .map(|c| c.value().to_vec())
}

/// Limits whose resolver asks about a share in doubt after 200 ms (D329 2b).
fn resolving() -> crate::serve::config::Limits {
    let mut l = crate::serve::server_tests::limits();
    l.txn_resolve_delay = Duration::from_millis(200);
    l
}

/// `Transactions.Outcome` of `id` through `port`.
pub(super) async fn outcome(
    port: u16,
    id: &str,
) -> Result<super::super::proto::TxnOutcomeResponse, tonic::Status> {
    txns(port)
        .await
        .outcome(super::super::proto::TxnOutcomeRequest {
            txn_id: id.to_owned(),
        })
        .await
        .map(tonic::Response::into_inner)
}

/// `id` with its begin time set to `ms` (the first 48 bits of its hex) and, with `epoch`, its
/// home's history epoch replaced: an id the home never gave out.
fn forged(id: &str, ms: u64, epoch: Option<u64>) -> String {
    let (prefix, hex) = id.rsplit_once('-').unwrap();
    let prefix = match epoch {
        Some(e) => format!("{}h{e}", prefix.rsplit_once('h').unwrap().0),
        None => prefix.to_owned(),
    };
    format!("{prefix}-{:012x}{}", ms & ((1 << 48) - 1), &hex[12..])
}

#[test]
fn the_resolver_commits_a_branch_whose_home_reached_its_commit_point() {
    // D329 2b: the home died after its decision row committed. p1's share, in doubt, asks
    // the home (ResolveTxn), finds the row and commits; Outcome says so, with the parts.
    use crate::serve::cluster::spanning::seams::Step;
    use crate::serve::proto::TxnOutcomeState as St;
    let t = Three::start_limits(["", "", ""], resolving());
    let [_, _, c] = t.ports;
    t.rt.block_on(async {
        let id = begin_spanning(c, "zed").await.unwrap();
        txn_write(
            c,
            &id,
            vec![put_row("alice", "1"), put_row("zed", "1")],
            None,
        )
        .await
        .unwrap();
        let (pause, commit) = paused_commit(c, &id, Step::Decide).await;
        pause.go.send(true).unwrap();
        assert_eq!(code(&commit.await.unwrap().unwrap_err()), "OutcomeUnknown");
        // Out of doubt once its decision is logged, and visible once applied just after.
        eventually("the resolver to commit p1's share", async || {
            !in_doubt(&t, &id) && get_row(c, "alice").await.unwrap() == Some(b"1".to_vec())
        })
        .await;
        let o = outcome(c, &id).await.unwrap();
        assert_eq!(o.state(), St::Committed, "{o:?}");
        // p1 acked the commit it applied: the home's record marks it, for the GC.
        eventually("p1's ack on the home's decision row", async || {
            decision_row(&t.dbs[1], &id).is_some_and(|v| v.ends_with(b"\n+p1"))
        })
        .await;
    });
}

#[test]
fn the_resolver_aborts_a_branch_whose_home_never_reached_its_commit_point() {
    // D329 2b: no decision row, the home's history unchanged: the home writes an abort
    // marker (OCC), so a late commit can't follow, and p1's share aborts.
    use crate::serve::cluster::spanning::seams::Step;
    use crate::serve::proto::TxnOutcomeState as St;
    let t = Three::start_limits(["", "", ""], resolving());
    let [_, _, c] = t.ports;
    t.rt.block_on(async {
        let id = begin_spanning(c, "zed").await.unwrap();
        txn_write(
            c,
            &id,
            vec![put_row("alice", "1"), put_row("zed", "1")],
            None,
        )
        .await
        .unwrap();
        let (pause, commit) = paused_commit(c, &id, Step::CommitPoint).await;
        pause.go.send(true).unwrap();
        assert_eq!(code(&commit.await.unwrap().unwrap_err()), "OutcomeUnknown");
        eventually("the resolver to abort p1's share", async || {
            !in_doubt(&t, &id)
        })
        .await;
        assert_eq!(get_row(c, "alice").await.unwrap(), None);
        assert_eq!(get_row(c, "zed").await.unwrap(), None);
        let o = outcome(c, &id).await.unwrap();
        assert_eq!(o.state(), St::Aborted, "{o:?}");
        // p1 takes a plain write of alice at once: its share is gone.
        put(c, "alice", "2").await;
    });
}

#[test]
fn outcome_answers_in_progress_unknown_and_not_found() {
    // D329 2b's Outcome: a live transaction is in progress (nothing written); an id from
    // another history of its home is unknown; one begun before the retention horizon,
    // with no record, is not found (never presumed aborted: its record may have been GC'd).
    use crate::serve::proto::TxnOutcomeState as St;
    let t = Three::start(["", "", ""]);
    let [_, _, c] = t.ports;
    t.rt.block_on(async {
        let id = begin_spanning(c, "zed").await.unwrap();
        txn_write(c, &id, vec![put_row("zed", "1")], None)
            .await
            .unwrap();
        let o = outcome(c, &id).await.unwrap();
        assert_eq!(o.state(), St::InProgress, "{o:?}");
        // Asking wrote nothing: the transaction still commits.
        commit_parts(c, &id, Vec::new()).await.unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let other = forged(&id, now, Some(999));
        let o = outcome(c, &other).await.unwrap();
        assert_eq!(o.state(), St::Unknown, "{o:?}");
        let old = forged(&id, 1, None);
        let e = outcome(c, &old).await.unwrap_err();
        assert_eq!(code(&e), "NotFound", "{e}");
    });
}

#[test]
fn an_absent_record_is_presumed_aborted_only_within_retention_of_the_begin() {
    // audit120's M1 on #2076: a committed, acked record can be collected from its commit
    // time plus retention, just after the begin plus retention. From then on an absent
    // record answers NotFound and writes nothing, so a collected commit is never
    // re-recorded as aborted; just inside, an absent one is presumed aborted, with a marker.
    use crate::serve::proto::TxnOutcomeState as St;
    let t = Three::start(["", "", ""]);
    let [_, _, c] = t.ports;
    t.rt.block_on(async {
        let id = begin_spanning(c, "zed").await.unwrap();
        commit_parts(c, &id, vec![put_row("zed", "1")])
            .await
            .unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let retention = 86_400_000;
        let past = forged(&id, now - retention - 1_000, None);
        let e = outcome(c, &past).await.unwrap_err();
        assert_eq!(code(&e), "NotFound", "{e}");
        assert_eq!(decision_row(&t.dbs[1], &past), None, "nothing written");
        let inside = forged(&id, now - retention + 60_000, None);
        let o = outcome(c, &inside).await.unwrap();
        assert_eq!(o.state(), St::Aborted, "{o:?}");
        assert!(
            decision_row(&t.dbs[1], &inside).is_some_and(|v| v.starts_with(b"aborted ")),
            "the abort marker"
        );
    });
}

/// `phdb cluster txn decide`'s call: decides `id`'s share on partition `p` through `port`.
async fn decide(
    port: u16,
    p: &str,
    id: &str,
    commit: bool,
    force: bool,
) -> Result<super::super::proto::LocalPartition, tonic::Status> {
    client(port)
        .await
        .decide_txn(super::super::proto::DecideTxnRequest {
            partition: p.into(),
            xid: id.into(),
            commit,
            force,
        })
        .await
        .map(tonic::Response::into_inner)
}

/// Node `port`'s status line for partition `p`.
async fn line(port: u16, p: &str) -> super::super::proto::LocalPartition {
    client(port)
        .await
        .status(StatusRequest {
            open_only: Default::default(),
            held_prepare_shares: false,
        })
        .await
        .unwrap()
        .into_inner()
        .partitions
        .into_iter()
        .find(|lp| lp.id == p)
        .unwrap()
}

/// The value of the `/metrics` sample of node `port` whose line starts with `series` and
/// holds `label` (one sample expected), through `Admin.Metrics`.
async fn sample(port: u16, series: &str, label: &str) -> Option<u64> {
    let text = super::super::proto::admin_client::AdminClient::new(channel(port).await)
        .metrics(super::super::proto::Empty {})
        .await
        .unwrap()
        .into_inner()
        .text;
    let mut found = text
        .lines()
        .filter(|l| l.starts_with(series) && l.contains(label))
        .map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap());
    let v = found.next();
    assert!(found.next().is_none(), "{series} twice:\n{text}");
    v
}

#[test]
fn a_share_in_doubt_shows_in_status_and_is_decided_by_hand_only_when_its_home_cant_answer() {
    // D329 2b: p1's status line lists the share in doubt. The operator's decide is refused
    // while the home answers (its resolver settles the share) unless forced; once the home
    // can't answer (its node down), it decides. A fence doesn't silence a home: it still
    // reads its decision rows.
    use crate::serve::cluster::spanning::seams::Step;
    let mut t = Three::start(["", "", ""]);
    let [a, b, c] = t.ports;
    let bob = t.rt.block_on(async {
        let lost = async |row: &str| {
            let id = begin_spanning(c, "zed").await.unwrap();
            txn_write(c, &id, vec![put_row(row, "1"), put_row("zed", "1")], None)
                .await
                .unwrap();
            let (pause, commit) = paused_commit(c, &id, Step::CommitPoint).await;
            pause.go.send(true).unwrap();
            assert_eq!(code(&commit.await.unwrap().unwrap_err()), "OutcomeUnknown");
            id
        };
        let id = lost("alice").await;
        let lp = line(a, "p1").await;
        assert_eq!(lp.in_doubt, 1, "{lp:?}");
        assert_eq!(lp.in_doubt_oldest_xid, id);
        assert_eq!(lp.in_doubt_shares[0].xid, id, "{lp:?}");
        // On /metrics too (ICR 0148): the gauges, and the engine's count of the prepare.
        let gauge = "pigeonhole_cluster_txn_in_doubt_shares{partition=\"p1\"}";
        let bytes = "pigeonhole_cluster_txn_in_doubt_wal_bytes{partition=\"p1\"}";
        assert_eq!(sample(a, gauge, "").await, Some(1));
        assert!(sample(a, bytes, "").await.unwrap() > 0);
        // The engine's counters are read at most once per 100 ms.
        eventually("the prepare on /metrics", async || {
            sample(a, "pigeonhole_txn_external_prepares_total{", "").await == Some(1)
        })
        .await;
        let e = decide(a, "p1", &id, true, false).await.unwrap_err();
        assert_eq!(code(&e), "FailedPrecondition", "{e}");
        assert!(in_doubt(&t, &id), "a refused decide leaves it");
        set_fence(b, "p2", true).await;
        let e = decide(a, "p1", &id, true, false).await.unwrap_err();
        assert_eq!(
            code(&e),
            "FailedPrecondition",
            "a fenced home still answers: {e}"
        );
        set_fence(b, "p2", false).await;
        // With the home answering, `force` decides (here: commit, the operator's call).
        decide(a, "p1", &id, true, true).await.unwrap();
        assert!(!in_doubt(&t, &id));
        assert_eq!(sample(a, gauge, "").await, Some(0));
        assert_eq!(sample(a, bytes, "").await, Some(0));
        let decided = "pigeonhole_txn_external_decides_total{";
        let committed = "pigeonhole_outcome=\"committed\"";
        let aborted = "pigeonhole_outcome=\"aborted\"";
        eventually("the decide on /metrics", async || {
            sample(a, decided, committed).await == Some(1)
        })
        .await;
        assert_eq!(sample(a, decided, aborted).await, Some(0));
        assert_eq!(get_row(a, "alice").await.unwrap(), Some(b"1".to_vec()));
        lost("bob").await
    });
    // The home's node down: it can't answer, so the decide goes ahead unforced.
    drop(std::mem::replace(
        &mut t.stops[1],
        tokio::sync::oneshot::channel().0,
    ));
    // Stopped for good first: a b still in its shutdown grace would answer the decide's
    // ask, and the unforced decide would be refused (#2306).
    t.rt.block_on(stopped(b));
    t.rt.block_on(async {
        assert!(in_doubt(&t, &bob));
        let lp = decide(a, "p1", &bob, false, false).await.unwrap();
        assert_eq!(lp.in_doubt, 0, "{lp:?}");
        assert_eq!(get_row(a, "bob").await.unwrap(), None);
    });
}

#[test]
fn a_cluster_partition_refuses_a_follower_outside_its_map_replicas() {
    // D329 2b (the coordinator's option a): a cluster node serves `Replication.Follow` only
    // to a cluster-scope caller whose node id is one of the partition's map replicas. An
    // outside follower (`--replica-of` a cluster node), with or without a node id, is
    // refused with the reason, not served the partition's raw history.
    use crate::serve::proto::FollowRequest;
    use crate::serve::proto::replication_client::ReplicationClient;
    let t = Three::start(["", "", ""]);
    let [a, _, _] = t.ports;
    t.rt.block_on(async {
        for node_id in [None, Some("c"), Some("zz")] {
            let mut req = tonic::Request::new(FollowRequest::default());
            if let Some(id) = node_id {
                req.metadata_mut()
                    .insert(super::super::NODE_ID_HEADER, id.parse().unwrap());
            }
            let mut c = ReplicationClient::new(channel(a).await);
            let e = match c.follow(req).await {
                Err(e) => e,
                Ok(stream) => stream
                    .into_inner()
                    .message()
                    .await
                    .expect_err("a follower outside the map's replicas is served"),
            };
            assert_eq!(code(&e), "FailedPrecondition", "{node_id:?}: {e}");
            assert!(e.message().contains("map replicas"), "{e}");
        }
    });
}

/// `Transactions.Outcome` of `id` through `port`, as `token`.
async fn outcome_as(
    port: u16,
    id: &str,
    token: &str,
) -> Result<super::super::proto::TxnOutcomeResponse, tonic::Status> {
    let r = super::super::proto::TxnOutcomeRequest {
        txn_id: id.to_owned(),
    };
    txns(port)
        .await
        .outcome(with(r, Some(token)))
        .await
        .map(tonic::Response::into_inner)
}

#[test]
fn a_spanning_transactions_outcome_is_its_tokens_alone_while_its_session_lasts() {
    // #2077 (audit120's S5 on #2076, and their P1–P3 on the plan): another token's
    // `Outcome` on a live spanning transaction is NotFound and writes nothing, on the home
    // and through any other node, so it can't learn the outcome nor make the home record an
    // abort over it; the owner then commits. While the tombstone lasts, the owner reads the
    // outcome and the other token still gets NotFound, though the decision row exists. A
    // client's id dated in the future is NotFound with nothing written, and a client can't
    // send the resolver's ResolveTxn itself.
    use super::super::proto::{ForwardRequest, ResolveTxn, TxnOutcomeState as St, forward_request};
    let all = format!("write t0ken-a\nwrite t0ken-b\ncluster {NODE_TOKEN}\n");
    let t = Three::start([&all, &all, &all]);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        let r = super::super::proto::BeginRequest {
            durability: 0,
            route: route_row("zed"),
            spans_partitions: true,
        };
        let id = txns(c)
            .await
            .begin(with(r, Some("t0ken-a")))
            .await
            .unwrap()
            .into_inner()
            .txn_id;
        txn_write(
            c,
            &id,
            vec![put_row("alice", "1"), put_row("zed", "1")],
            Some("t0ken-a"),
        )
        .await
        .unwrap();
        // The home (b) answers locally; a and c forward to it.
        for port in [b, a, c] {
            let e = outcome_as(port, &id, "t0ken-b").await.unwrap_err();
            assert_eq!(code(&e), "NotFound", "through {port}: {e}");
            assert_eq!(decision_row(&t.dbs[1], &id), None, "nothing written");
        }
        let o = outcome_as(c, &id, "t0ken-a").await.unwrap();
        assert_eq!(o.state(), St::InProgress, "{o:?}");
        // The other token's asks changed nothing: the owner commits both partitions.
        let r = super::super::proto::TxnCommitRequest {
            replication: 0,
            txn_id: id.clone(),
            rows: Vec::new(),
        };
        let reply = txns(c)
            .await
            .commit(with(r, Some("t0ken-a")))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.parts.len(), 2, "{reply:?}");
        assert_eq!(cell(&t.dbs[0], "alice"), Some(b"1".to_vec()));
        assert!(decision_row(&t.dbs[1], &id).is_some_and(|v| v.starts_with(b"committed ")));
        // The tombstone: the owner's outcome; the other token's NotFound, the row unread.
        let o = outcome_as(c, &id, "t0ken-a").await.unwrap();
        assert_eq!(o.state(), St::Committed, "{o:?}");
        assert_eq!(o.parts.len(), 2, "{o:?}");
        for port in [b, c] {
            let e = outcome_as(port, &id, "t0ken-b").await.unwrap_err();
            assert_eq!(code(&e), "NotFound", "through {port}: {e}");
        }
        // An id dated an hour ahead: no transaction, and nothing recorded for it.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let ahead = forged(&id, now + 3_600_000, None);
        let e = outcome_as(c, &ahead, "t0ken-b").await.unwrap_err();
        assert_eq!(code(&e), "NotFound", "{e}");
        assert_eq!(decision_row(&t.dbs[1], &ahead), None, "nothing written");
        // The resolver's call is the nodes' own: a client's token can't forward it.
        let req = ForwardRequest {
            partition: "p2".into(),
            op: Some(forward_request::Op::ResolveTxn(ResolveTxn {
                xid: id.clone(),
                acked: String::new(),
                read_only: false,
            })),
            ..Default::default()
        };
        let e = super::super::proto::cluster_client::ClusterClient::new(channel(b).await)
            .forward(with(req, Some("t0ken-b")))
            .await
            .unwrap_err();
        assert_eq!(code(&e), "PermissionDenied", "{e}");
    });
}

/// A call of transaction `id` that pauses at `Step::Forwarded` (its branch rows sent) and
/// is cancelled there, as a client that goes away or whose deadline passes: the pause is
/// never released, so the call can only end by being dropped where it waits. Then `again`
/// is tried until the session answers for itself (the cancel has to reach the home's node
/// first), and its answer is returned.
async fn cancelled_after_forwarding<T, F, R, G, S>(
    id: &str,
    call: F,
    again: G,
) -> Result<R, tonic::Status>
where
    T: Send + 'static,
    F: std::future::Future<Output = T> + Send + 'static,
    G: Fn() -> S,
    S: std::future::Future<Output = Result<R, tonic::Status>>,
    R: std::fmt::Debug,
{
    use crate::serve::cluster::spanning::seams::{self, Step};
    let pause = seams::pause(id, Step::Forwarded);
    let first = tokio::spawn(call);
    pause.reached.notified().await;
    first.abort();
    let _ = first.await;
    let mut second = again().await;
    let mut tries = 0;
    while let Err(e) = &second {
        if !matches!(code(e).as_str(), "SessionBusy" | "InProgress") || tries == 200 {
            break;
        }
        tries += 1;
        tokio::time::sleep(Duration::from_millis(50)).await;
        second = again().await;
    }
    assert!(
        !matches!(&second, Err(e) if matches!(code(e).as_str(), "SessionBusy" | "InProgress")),
        "the cancelled call never let go of the session: {second:?}"
    );
    drop(pause);
    second
}

#[test]
fn a_call_cancelled_after_its_branch_rows_went_out_ends_the_transaction() {
    // #2157: a `Commit` carries a counter's increment for a branch (p1) and a row for its
    // home (p2). The client goes away once the increment has reached the branch and before
    // the commit's round starts, then sends the same `Commit` again, as a client with no
    // answer does. Before the fix the session was put back open, the second `Commit` sent
    // the increment again and committed, and the counter read 2. Now the cancelled call
    // ends the transaction: the second `Commit` is told so (`Conflict`, retry the
    // transaction) and nothing was applied. The same for a `TxnWrite` cut short.
    let t = Three::start(["", "", ""]);
    let [_, _, c] = t.ports;
    t.rt.block_on(async {
        use super::several::{add_counter, counter, incr_row};
        add_counter(&t.ports, c).await;
        let rows = || vec![incr_row("alice", 1), put_row("zed", "1")];

        let id = begin_spanning(c, "zed").await.unwrap();
        let first = {
            let (id, rows) = (id.clone(), rows());
            async move { commit_parts(c, &id, rows).await }
        };
        let second = cancelled_after_forwarding(&id, first, || commit_parts(c, &id, rows())).await;
        let e = second.expect_err("the cancelled Commit ended the transaction");
        assert_eq!(code(&e), "Conflict", "{e}");
        assert!(e.message().contains("cancelled part-way"), "{e}");
        assert_eq!(counter(c, "alice").await, 0);
        assert_eq!(get_row(c, "zed").await.unwrap(), None);

        // A `TxnWrite` cut short the same way: its retry finds the transaction ended, and
        // so does a `Commit`.
        let id = begin_spanning(c, "zed").await.unwrap();
        let first = {
            let (id, rows) = (id.clone(), rows());
            async move { txn_write(c, &id, rows, None).await }
        };
        let second =
            cancelled_after_forwarding(&id, first, || txn_write(c, &id, rows(), None)).await;
        assert!(second.is_err(), "{second:?}");
        let e = commit_parts(c, &id, Vec::new()).await.unwrap_err();
        assert_eq!(code(&e), "Conflict", "{e}");
        assert_eq!(counter(c, "alice").await, 0);

        // A whole transaction after that applies the increment once.
        let id = begin_spanning(c, "zed").await.unwrap();
        commit_parts(c, &id, rows()).await.unwrap();
        assert_eq!(counter(c, "alice").await, 1);
    });
}

#[test]
fn a_transaction_ended_by_a_lost_branch_write_answer_says_it_didnt_commit() {
    // #2161: a home's write to a branch is taken there, but its answer is lost, which is
    // `OutcomeUnknown` for that one write. The home ends the transaction for it, before any
    // commit point, so nothing of it can commit: the write's caller, and then `Commit`, are
    // told so (`Conflict`, retry the transaction), not `OutcomeUnknown`, which sent a
    // client to `Outcome` for what was already certain. In a `TxnWrite` and in the rows a
    // `Commit` carries alike.
    use crate::serve::cluster::spanning::seams;
    let t = Three::start(["", "", ""]);
    let [a, _, c] = t.ports;
    t.rt.block_on(async {
        let id = begin_spanning(c, "zed").await.unwrap();
        txn_write(c, &id, vec![put_row("zed", "1")], None)
            .await
            .unwrap();
        seams::lose_write_reply(&id);
        let e = txn_write(c, &id, vec![put_row("alice", "1")], None)
            .await
            .unwrap_err();
        assert_eq!(code(&e), "Conflict", "{e}");
        assert!(e.message().contains("nothing of it was committed"), "{e}");
        // The session's record says the same to its `Commit`.
        let e = commit_parts(c, &id, Vec::new()).await.unwrap_err();
        assert_eq!(code(&e), "Conflict", "{e}");
        assert_eq!(get_row(a, "alice").await.unwrap(), None);
        assert_eq!(get_row(c, "zed").await.unwrap(), None);
        assert!(!in_doubt(&t, &id));

        // The same loss on a row the `Commit` itself carries.
        let id = begin_spanning(c, "zed").await.unwrap();
        seams::lose_write_reply(&id);
        let e = commit_parts(c, &id, vec![put_row("alice", "2"), put_row("zed", "2")])
            .await
            .unwrap_err();
        assert_eq!(code(&e), "Conflict", "{e}");
        assert_eq!(get_row(a, "alice").await.unwrap(), None);
        assert_eq!(get_row(c, "zed").await.unwrap(), None);
    });
}

#[test]
fn a_commit_decided_by_hand_acks_its_home_so_its_record_can_be_collected() {
    // #2078 (audit120's nit on #2076, Q3 on the plan): the home is lost after its commit
    // point, so its row is COMMITTED and p1's share waits in doubt. The resolver waits an
    // hour here, so the operator decides it by hand (`--force`: the home still answers).
    // The decide returns at once; the resolver's next pass sends the ack it owes, and the
    // home's row then holds p1's ack line, so GC can collect it.
    use crate::serve::cluster::spanning::seams::Step;
    let mut limits = crate::serve::server_tests::limits();
    limits.txn_resolve_delay = Duration::from_secs(3600);
    let t = Three::start_limits(["", "", ""], limits);
    let [a, _, c] = t.ports;
    t.rt.block_on(async {
        let id = begin_spanning(c, "zed").await.unwrap();
        txn_write(
            c,
            &id,
            vec![put_row("alice", "1"), put_row("zed", "1")],
            None,
        )
        .await
        .unwrap();
        let (pause, commit) = paused_commit(c, &id, Step::Decide).await;
        pause.go.send(true).unwrap();
        assert_eq!(code(&commit.await.unwrap().unwrap_err()), "OutcomeUnknown");
        assert!(in_doubt(&t, &id));
        let row = decision_row(&t.dbs[1], &id).unwrap();
        assert!(!row.ends_with(b"\n+p1"), "not acked yet: {row:?}");
        decide(a, "p1", &id, true, true).await.unwrap();
        assert!(!in_doubt(&t, &id));
        assert_eq!(get_row(a, "alice").await.unwrap(), Some(b"1".to_vec()));
        // Sent by the resolver's next pass (every five seconds with this delay).
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let row = decision_row(&t.dbs[1], &id).unwrap();
            if row.ends_with(b"\n+p1") {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the home's row never took p1's ack: {}",
                String::from_utf8_lossy(&row)
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
}

#[test]
fn a_commit_whose_ack_was_lost_is_asked_again_and_collected_past_retention() {
    // #2098: as in the test above, p1's share is decided by hand, but its ack is lost (a
    // restart of node a loses the queue it's owed from), so the home's row never takes it.
    // Once the row is past retention, the home's sweep sends p1 the commit's decide again;
    // p1 holds nothing in doubt, so it answers at once, its ack is recorded, and the same
    // sweep collects the row. p1 applied the commit once.
    use crate::serve::cluster::spanning::seams::{self, Step};
    use crate::serve::cluster::spanning::{DECISION_FAMILY, DECISION_QUALIFIER, DECISIONS};
    let mut limits = crate::serve::server_tests::limits();
    limits.txn_resolve_delay = Duration::from_secs(3600);
    let retention = limits.txn_outcome_retention;
    let t = Three::start_limits(["", "", ""], limits);
    let [a, _, c] = t.ports;
    t.rt.block_on(async {
        use super::several::{add_counter, counter, incr_row};
        add_counter(&t.ports, c).await;
        let id = begin_spanning(c, "zed").await.unwrap();
        txn_write(
            c,
            &id,
            vec![incr_row("alice", 1), put_row("zed", "1")],
            None,
        )
        .await
        .unwrap();
        let (pause, commit) = paused_commit(c, &id, Step::Decide).await;
        pause.go.send(true).unwrap();
        assert_eq!(code(&commit.await.unwrap().unwrap_err()), "OutcomeUnknown");
        assert!(in_doubt(&t, &id));
        seams::lose_ack(&id);
        decide(a, "p1", &id, true, true).await.unwrap();
        assert!(!in_doubt(&t, &id));
        assert_eq!(counter(c, "alice").await, 1);
        // The row as the commit left it, aged past retention: nothing acked it.
        let row = decision_row(&t.dbs[1], &id).unwrap();
        let text = String::from_utf8(row).unwrap();
        assert!(text.ends_with("\np1"), "{text:?}");
        let (head, branches) = text.split_once('\n').unwrap();
        let old = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            - retention.as_millis() as u64
            - 1_000;
        let aged: Vec<&str> = head
            .split(' ')
            .map(|w| if w.starts_with("at") { "AT" } else { w })
            .collect();
        let aged = format!("{}\n{branches}", aged.join(" ")).replace("AT", &format!("at{old}"));
        t.dbs[1]
            .table(DECISIONS)
            .unwrap()
            .open()
            .unwrap()
            .mutate(id.as_bytes())
            .put(DECISION_FAMILY, DECISION_QUALIFIER, aged.as_bytes())
            .commit()
            .unwrap();
        eventually_within(
            Duration::from_secs(30),
            "the home's sweep collects the row",
            async || decision_row(&t.dbs[1], &id).is_none(),
        )
        .await;
        assert_eq!(counter(c, "alice").await, 1, "applied once");
    });
}

/// On a cluster with tokens (audit120's M1 on #2164): a spanning transaction homed on p2
/// (node b) whose home dies before its decides leaves p1's share (node a) in doubt. Node a's
/// resolver asks the home on another node, as the cluster itself, and decides it. With
/// `lose`, p1 is instead decided by hand with its ack lost, and the home's sweep (#2098) asks
/// p1 again on node a and collects the row. Either way the node's own calls are let through
/// on a cluster whose nodes hold tokens.
fn a_token_cluster_settles_a_share_across_nodes(lose: bool) {
    use crate::serve::cluster::spanning::seams::{self, Step};
    use crate::serve::cluster::spanning::{DECISION_FAMILY, DECISION_QUALIFIER, DECISIONS};
    use crate::serve::proto::{BeginRequest, DecideTxnRequest, TxnCommitRequest};
    let tok = "t0ken-a";
    let all = format!("write {tok}\ncluster {NODE_TOKEN}\n");
    let mut limits = crate::serve::server_tests::limits();
    limits.txn_resolve_delay = if lose {
        Duration::from_secs(3600)
    } else {
        Duration::from_millis(500)
    };
    let retention = limits.txn_outcome_retention;
    let t = Three::start_limits([&all, &all, &all], limits);
    let [a, _, c] = t.ports;
    t.rt.block_on(async {
        let r = BeginRequest {
            durability: 0,
            route: route_row("zed"),
            spans_partitions: true,
        };
        let id = txns(c)
            .await
            .begin(with(r, Some(tok)))
            .await
            .unwrap()
            .into_inner()
            .txn_id;
        txn_write(
            c,
            &id,
            vec![put_row("alice", "1"), put_row("zed", "1")],
            Some(tok),
        )
        .await
        .unwrap();
        let pause = seams::pause(&id, Step::Decide);
        let commit = {
            let id = id.clone();
            tokio::spawn(async move {
                txns(c)
                    .await
                    .commit(with(
                        TxnCommitRequest {
                            replication: 0,
                            txn_id: id,
                            rows: Vec::new(),
                        },
                        Some(tok),
                    ))
                    .await
            })
        };
        pause.reached.notified().await;
        pause.go.send(true).unwrap();
        assert_eq!(code(&commit.await.unwrap().unwrap_err()), "OutcomeUnknown");
        assert!(in_doubt(&t, &id));
        if !lose {
            eventually_within(
                Duration::from_secs(30),
                "node a's resolver settles p1's share with the home on node b",
                async || !in_doubt(&t, &id),
            )
            .await;
            // The share leaves the in-doubt registry before its decision is written and
            // applied (the engine's `on_external_decide`), so its row shows a moment later.
            let users = t.dbs[0].table("users").unwrap().open().unwrap();
            eventually_within(
                Duration::from_secs(30),
                "p1 applied the commit",
                async || users.get(b"alice", "f", b"q").unwrap().is_some(),
            )
            .await;
            return;
        }
        seams::lose_ack(&id);
        client(a)
            .await
            .decide_txn(with(
                DecideTxnRequest {
                    partition: "p1".into(),
                    xid: id.clone(),
                    commit: true,
                    force: true,
                },
                Some(NODE_TOKEN),
            ))
            .await
            .unwrap();
        assert!(!in_doubt(&t, &id));
        let text = String::from_utf8(decision_row(&t.dbs[1], &id).unwrap()).unwrap();
        assert!(text.ends_with("\np1"), "{text:?}");
        let (head, branches) = text.split_once('\n').unwrap();
        let old = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            - retention.as_millis() as u64
            - 1_000;
        let head: Vec<String> = head
            .split(' ')
            .map(|w| {
                if w.starts_with("at") {
                    format!("at{old}")
                } else {
                    w.to_owned()
                }
            })
            .collect();
        t.dbs[1]
            .table(DECISIONS)
            .unwrap()
            .open()
            .unwrap()
            .mutate(id.as_bytes())
            .put(
                DECISION_FAMILY,
                DECISION_QUALIFIER,
                format!("{}\n{branches}", head.join(" ")).as_bytes(),
            )
            .commit()
            .unwrap();
        eventually_within(
            Duration::from_secs(30),
            "the home's sweep asks p1 on node a and collects the row",
            async || decision_row(&t.dbs[1], &id).is_none(),
        )
        .await;
    });
}

#[test]
fn on_a_token_cluster_the_resolver_asks_a_home_on_another_node() {
    a_token_cluster_settles_a_share_across_nodes(false);
}

#[test]
fn on_a_token_cluster_the_sweep_asks_a_branch_on_another_node() {
    a_token_cluster_settles_a_share_across_nodes(true);
}

/// D331 PR 5 (simp724's M1 on the design, and the range-scoped in-doubt rule): a spanning
/// transaction's branch on the moving range is prepared before the move, and its home is
/// paused before the commit point, so the share stays in doubt on the source. The move
/// waits before the hand-over (no fence, no `fence_seqno`) for as long as it's in doubt.
/// Released, the transaction commits, the move goes on, and the target holds the decided
/// write.
#[test]
fn a_share_prepared_before_a_move_holds_it_until_the_home_decides() {
    use crate::serve::cluster::spanning::seams::Step;
    use crate::serve::proto::{GetMapRequest, MovePhase};
    let t = Three::start(["", "", ""]);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        // Home p2 (by "zed"); its branch on p1 writes "d05", inside the moving [c, f).
        let id = begin_spanning(c, "zed").await.unwrap();
        txn_write(c, &id, vec![put_row("d05", "1"), put_row("zed", "1")], None)
            .await
            .unwrap();
        // At the home's own node: a forward would time out while the home is paused.
        let (pause, commit) = paused_commit(b, &id, Step::CommitPoint).await;
        let args = super::backup::args(a);
        let moving = tokio::spawn(async move {
            let spec = super::super::range_move::Spec {
                table: "users".into(),
                from: "p1".into(),
                to: "p2".into(),
                start: Some(b"c".to_vec()),
                end: Some(b"f".to_vec()),
            };
            super::super::range_move::run(&args, &spec, Some(Duration::from_secs(120)), true, false)
                .await
                .map(drop)
        });
        let phase = async || {
            client(a)
                .await
                .get_map(GetMapRequest {})
                .await
                .unwrap()
                .into_inner()
                .moves
                .first()
                .map(super::super::map::phase)
        };
        eventually("the move reaches CATCHING_UP", async || {
            phase().await == Some(MovePhase::CatchingUp)
        })
        .await;
        // Held there while the share is in doubt.
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert_eq!(phase().await, Some(MovePhase::CatchingUp));
        assert!(!moving.is_finished(), "the move ran past a share in doubt");
        pause.go.send(false).unwrap();
        commit.await.unwrap().unwrap();
        moving.await.unwrap().unwrap();
        assert_eq!(phase().await, None, "the move ended");
        // Read through the map, which gives "d05" to p2 now.
        assert_eq!(get_row(c, "d05").await.unwrap(), Some(b"1".to_vec()));
    });
}

/// D335 PR 4b (flips PR 2a's refusal, simp724's P1 on #2238): once the cluster adopts
/// `replicated_prepares`, a spanning transaction that writes a partition whose map sets
/// `replica_acks` commits covered. Its branch there votes yes only once the replica holds its
/// prepare, and its home's decision row waits for its own acks. The replica's inert prepare
/// goes with the decided commit's apply.
#[test]
fn a_spanning_transaction_on_a_partition_with_replica_acks_commits_covered() {
    let t = Three::start(["", "", ""]);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        // p2 (b's) gets a replica on c, and waits for one acknowledgement.
        super::replicas::set_replicas(a, "p2", &["c"]).await;
        super::replicas::set_acks(a, "p2", 1).await.unwrap();
        eventually_within(
            Duration::from_secs(30),
            "replicated_prepares to be adopted",
            async || {
                client(a)
                    .await
                    .get_map(super::super::proto::GetMapRequest {})
                    .await
                    .is_ok_and(|m| {
                        m.into_inner()
                            .adopted_features
                            .iter()
                            .any(|f| f == crate::serve::cluster::REPLICATED_PREPARES_FEATURE)
                    })
            },
        )
        .await;
        // A write on p2 alone waits for c's copy: acknowledged once the copy follows.
        eventually_within(
            Duration::from_secs(30),
            "a write on p2 to be acknowledged by its replica",
            async || {
                data(b)
                    .await
                    .mutate(super::super::proto::MutateRequest {
                        writes: Some(put_row("yan", "1")),
                        durability: 0,
                        replication: 0,
                    })
                    .await
                    .is_ok_and(|r| r.into_inner().commit.is_some_and(|c| c.replica_acks == 1))
            },
        )
        .await;
        // A spanning transaction homed on p2, writing p1 and p2: committed, covered.
        let id = begin_spanning(c, "zed").await.unwrap();
        txn_write(a, &id, vec![put_row("alice", "1")], None)
            .await
            .unwrap();
        let commit = commit_parts(b, &id, vec![put_row("zoe", "2")])
            .await
            .unwrap()
            .commit
            .unwrap();
        assert!(commit.seqno > 0, "{commit:?}");
        assert_eq!(commit.replica_acks, 1, "{commit:?}");
        for (row, v) in [("alice", "1"), ("zoe", "2")] {
            assert_eq!(get_row(c, row).await.unwrap(), Some(v.as_bytes().to_vec()));
        }
        // c's copy of p2 held the prepare, and drops it with the decided commit.
        eventually_within(
            Duration::from_secs(30),
            "c's copy of p2 to hold no prepare",
            async || {
                client(c)
                    .await
                    .status(super::super::proto::StatusRequest::default())
                    .await
                    .is_ok_and(|st| {
                        st.into_inner().partitions.iter().any(|lp| {
                            lp.id == "p2"
                                && lp.role() == super::super::proto::PartitionRole::Replica
                                && lp.held_prepares.is_empty()
                        })
                    })
            },
        )
        .await;
    });
}

/// D335 PR 4b (simp724's test, ICR 0149's amendment): a covered branch's share is on its
/// replica before the branch votes, so a promote after the home's commit point keeps it.
/// p2 (b's) has replicas on a and c at `replica_acks` 1; a transaction homed on p1 writes
/// p1 and p2 and stops before its decides. The operator fences b and promotes c: b's share in doubt
/// is one c holds, so the promote is COVERED. The home's decide then reaches c, whose
/// promote made the held prepare a share in doubt, and c commits it.
#[test]
fn a_promoted_copy_completes_a_share_its_fenced_owner_held_in_doubt() {
    promoted_copy_completes(false);
}

/// D335 PR 4b's MUST 3: as [`a_promoted_copy_completes_a_share_its_fenced_owner_held_in_doubt`],
/// with the share prepared at `replica_acks` 0 (no vote waited for it) and still in doubt
/// across a raise to 1. The raise settles only once c holds it (MUST 2's capture), and the
/// covered promote then keeps it.
#[test]
fn a_share_prepared_at_k0_and_in_doubt_across_a_raise_survives_a_covered_promote() {
    promoted_copy_completes(true);
}

/// Node `port`'s replica copy of p2.
async fn copy_of(port: u16) -> Option<super::super::proto::LocalPartition> {
    client(port)
        .await
        .status(super::super::proto::StatusRequest::default())
        .await
        .ok()?
        .into_inner()
        .partitions
        .into_iter()
        .find(|lp| lp.id == "p2" && lp.role() == super::super::proto::PartitionRole::Replica)
}

/// Node `port`'s own p2.
async fn owned_p2(port: u16) -> Option<super::super::proto::LocalPartition> {
    client(port)
        .await
        .status(super::super::proto::StatusRequest::default())
        .await
        .ok()?
        .into_inner()
        .partitions
        .into_iter()
        .find(|lp| lp.id == "p2" && lp.role() != super::super::proto::PartitionRole::Replica)
}

/// The two tests above; `raise`: prepared at k = 0, raised to 1 while in doubt. On leased
/// nodes over [`three_way`](super::three_way) (p1 on a below "g", p2 on b to "m"), whose
/// map's writer (a) takes a raise's second step, which a promote's coverage reads.
fn promoted_copy_completes(raise: bool) {
    use crate::serve::cluster::spanning::seams::Step;
    use crate::serve::proto::{GetMapRequest, SetMapRequest};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dirs = [test_dir(), test_dir(), test_dir()];
    // No resolver pass before the test is done: the decide reaches p2 from its home.
    let limits = crate::serve::config::Limits {
        txn_resolve_delay: Duration::from_secs(3600),
        ..crate::serve::server_tests::limits()
    };
    // Every node keeps a feed: the new owner's is read across the converted share's decide.
    let (_stops, ports) =
        super::replicas::three_leased_with([&rt, &rt, &rt], &dirs, limits, Some(16 << 20));
    let [a, b, c] = [ports[0], ports[1], ports[2]];
    // Raised and settled: the writer took the second step.
    let settled = async |k: u32| {
        eventually_why(
            Duration::from_secs(30),
            "the writer to finish setting replica_acks",
            async || {
                let m = client(a)
                    .await
                    .get_map(GetMapRequest {})
                    .await
                    .map_err(|e| format!("{e:?}"))?
                    .into_inner();
                let p = m.partitions.iter().find(|p| p.id == "p2");
                if p.is_some_and(|p| p.replica_acks == k && p.replica_acks_failover.is_none()) {
                    return Ok(());
                }
                let owner = owned_p2(b).await;
                Err(format!(
                    "map v{} {p:?}; b's p2: head {:?} settled {:?} in doubt {:?} acked {:?}",
                    m.map_version,
                    owner.as_ref().map(|lp| lp.feed_head),
                    owner.as_ref().map(|lp| lp.acks_settled_version),
                    owner.as_ref().map(|lp| lp.in_doubt_shares.clone()),
                    owner.as_ref().map(|lp| lp.acked_position),
                ))
            },
        )
        .await;
    };
    rt.block_on(async {
        // Writer terms, which a promote under replica_acks needs; retried while the nodes
        // still take their peers' maps after starting.
        eventually_why(Duration::from_secs(30), "writer terms on", async || {
            let mut m = client(a)
                .await
                .get_map(GetMapRequest {})
                .await
                .map_err(|e| format!("{e:?}"))?
                .into_inner();
            let expected = m.map_version;
            m.map_version += 1;
            m.failover = true;
            client(a)
                .await
                .set_map(SetMapRequest {
                    force: false,
                    expected_map_version: expected,
                    map: Some(m),
                    copies: Vec::new(),
                })
                .await
                .map(|_| ())
                .map_err(|e| format!("{e:?}"))
        })
        .await;
        // Two replicas, so the promote leaves one for k = 1.
        super::replicas::set_replicas(a, "p2", &["a", "c"]).await;
        let k = u32::from(!raise);
        super::replicas::set_acks(a, "p2", k).await.unwrap();
        eventually_within(
            Duration::from_secs(30),
            "a write on p2 to reach its replicas, with prepares adopted",
            async || {
                let adopted = client(a)
                    .await
                    .get_map(GetMapRequest {})
                    .await
                    .is_ok_and(|m| {
                        m.into_inner()
                            .adopted_features
                            .iter()
                            .any(|f| f == crate::serve::cluster::REPLICATED_PREPARES_FEATURE)
                    });
                adopted
                    && data(b)
                        .await
                        .mutate(super::super::proto::MutateRequest {
                            writes: Some(put_row("hal", "1")),
                            durability: 0,
                            replication: 0,
                        })
                        .await
                        .is_ok_and(|r| r.into_inner().commit.is_some_and(|c| c.replica_acks == k))
                    && copy_of(a).await.is_some_and(|lp| {
                        lp.replica_state() == super::super::proto::ReplicaState::Following
                    })
                    && copy_of(c).await.is_some_and(|lp| {
                        lp.replica_state() == super::super::proto::ReplicaState::Following
                    })
            },
        )
        .await;
        settled(k).await;
        // Retried while p1's lease is still being granted after the start (Windows CI on
        // #2375 began before it).
        let mut id = String::new();
        eventually_why(
            Duration::from_secs(30),
            "a spanning transaction to begin",
            async || {
                id = begin_spanning(a, "alice")
                    .await
                    .map_err(|e| format!("{e:?}"))?;
                Ok(())
            },
        )
        .await;
        txn_write(
            a,
            &id,
            vec![put_row("alice", "1"), put_row("hank", "2")],
            None,
        )
        .await
        .unwrap();
        // Every branch voted (at k = 1, p2's once a replica held its share), the home's row
        // committed.
        let (pause, commit) = paused_commit(a, &id, Step::Decide).await;
        if raise {
            // The raise captures the share in doubt: it settles once a replica holds it.
            super::replicas::set_acks(a, "p2", 1).await.unwrap();
            settled(1).await;
        }
        // c holds the share (at k = 1 the vote needed one of a and c).
        eventually_why(
            Duration::from_secs(30),
            "c's copy to hold the share",
            async || {
                let copy = copy_of(c).await;
                if copy
                    .as_ref()
                    .is_some_and(|lp| lp.held_prepares.iter().any(|h| h.xid == id))
                {
                    return Ok(());
                }
                Err(format!("{copy:?}"))
            },
        )
        .await;
        let owner = owned_p2(b).await;
        assert!(
            owner
                .as_ref()
                .is_some_and(|lp| lp.in_doubt_shares.iter().any(|s| s.xid == id)),
            "p2's share isn't in doubt on b: {owner:?}"
        );
        set_fence(b, "p2", true).await;
        let r = super::super::promote::promote(
            &super::replicas::args_at(a),
            "p2",
            "c",
            false,
            false,
            None,
        )
        .await
        .unwrap();
        assert!(
            r.document
                .get("coverage")
                .and_then(|v| v.as_str())
                .is_some_and(|s| s.starts_with("covered")),
            "{:?}",
            r.document
        );
        // #2375: a feed of the new owner from here delivers the converted share's decided
        // commit once. The stamp's open logged its prepare with the feed on; without it, the
        // feed found the commit's share missing and expired.
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{c}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut sub = crate::serve::proto::feed_client::FeedClient::new(channel)
            .subscribe(crate::serve::proto::SubscribeRequest {
                tables: vec!["users".into()],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        // The decides go on, p2's now to c.
        pause.go.send(false).unwrap();
        let _ = commit.await.unwrap();
        eventually_within(
            Duration::from_secs(30),
            "the share to be committed on c",
            async || get_row(a, "hank").await.ok().flatten() == Some(b"2".to_vec()),
        )
        .await;
        assert_eq!(get_row(a, "alice").await.unwrap(), Some(b"1".to_vec()));
        let mut mine = 0;
        loop {
            match tokio::time::timeout(Duration::from_secs(2), sub.message()).await {
                Ok(Ok(Some(ev))) => mine += usize::from(ev.xid == id.as_bytes()),
                Ok(Err(e)) => panic!("the new owner's feed across the decide: {e:?}"),
                _ => break,
            }
        }
        assert_eq!(
            mine, 1,
            "the converted share's commit in the new owner's feed"
        );
        let owned = owned_p2(c).await;
        assert!(
            owned
                .as_ref()
                .is_some_and(|lp| lp.in_doubt_shares.is_empty()),
            "{owned:?}"
        );
    });
}

/// D335 PR 4b-2 (ICR 0149's amendment, the coordinator's k1/R2 case): p2 (b's) has replicas a
/// and c at `replica_acks` 1, and c never gets the share's prepare (the tests' seam: as a copy
/// the share went out to only after a later commit). a's holding it passes the vote; a later
/// write reaches both. b dies, and `promote --old-unreachable` to c is COVERED: c never got
/// the share, a's survey answer carries it, and c's stamp makes it durable before the promote,
/// which makes it a share in doubt there. Decided either way, its rows follow.
#[test]
fn a_promoted_copy_that_never_got_a_share_takes_it_from_another_copy_and_commits_it() {
    transfer_case(1, true, Stop::None);
}

/// [`a_promoted_copy_that_never_got_a_share_takes_it_from_another_copy_and_commits_it`], the
/// share aborted: its home never reached its commit point, and it's decided abort there.
#[test]
fn a_promoted_copy_that_never_got_a_share_takes_it_from_another_copy_and_aborts_it() {
    transfer_case(1, false, Stop::None);
}

/// The coordinator's k2/R3 case: a fourth node, d, joins; p2's replicas are a, c and d at
/// `replica_acks` 2, and d never gets the share, which a and c hold for the vote. d is
/// promoted with it, and it commits.
#[test]
fn at_k2_of_3_a_promoted_copy_that_never_got_a_share_takes_it_and_commits_it() {
    transfer_case(2, true, Stop::None);
}

/// [`at_k2_of_3_a_promoted_copy_that_never_got_a_share_takes_it_and_commits_it`], aborted.
#[test]
fn at_k2_of_3_a_promoted_copy_that_never_got_a_share_takes_it_and_aborts_it() {
    transfer_case(2, false, Stop::None);
}

/// `k` 1: replicas a and c, and c never gets the share. `k` 2: a fourth node d joins, replicas
/// a, c and d, and d never gets it. The copy that never got it is promoted.
/// #2387 (u2): the promote's starter stops after its first map recorded it pending with a
/// transfer, before its stamp. The writer doesn't finish it (it can't carry the share), so
/// p2 stays down; the operator's rerun counts c's closed copy as the replica it was, takes
/// the share from a's answer again, and finishes it.
#[test]
fn a_promote_with_a_transfer_whose_starter_stopped_before_its_stamp_is_rerun() {
    transfer_case(1, true, Stop::BeforeStamp);
}

/// #2387 (option (ii)): the starter's stamp stops between the copy's promote and its
/// identity, the shares held and converted, so c's file is a primary at its bootstrap epoch.
/// Its node reports it so, and the promote counts as started: the writer or the operator's
/// rerun finishes it, the finishing stamp checking the recorded share in doubt in the file.
/// The share is in doubt on c exactly once.
#[test]
fn a_promote_with_a_transfer_whose_stamp_stopped_after_the_copys_promote_is_finished() {
    transfer_case(1, true, Stop::AfterPromote);
}

/// Where the first promote of [`transfer_case`] stops, before a run that finishes it.
#[derive(Clone, Copy, PartialEq)]
enum Stop {
    None,
    /// Before its stamp, after its first map recorded it pending (#2387, u2).
    BeforeStamp,
    /// Inside its stamp, between the copy's promote and its identity (#2387, option (ii)).
    AfterPromote,
}

/// `stop`: where the first promote stops, if it does, before it's run again.
fn transfer_case(k: u32, commit: bool, stop: Stop) {
    use crate::serve::cluster::spanning::seams::Step;
    use crate::serve::proto::{GetMapRequest, SetMapRequest};
    struct Restore(PathBuf);
    impl Drop for Restore {
        fn drop(&mut self) {
            crate::serve::replica::DROP_PREPARES
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .retain(|d| *d != self.0);
        }
    }
    let rt = tokio::runtime::Runtime::new().unwrap();
    // b on a runtime of its own, shut down as its process would stop.
    let b_rt = tokio::runtime::Runtime::new().unwrap();
    let dirs = [test_dir(), test_dir(), test_dir()];
    let limits = crate::serve::config::Limits {
        txn_resolve_delay: Duration::from_secs(3600),
        ..crate::serve::server_tests::limits()
    };
    // Every node keeps a feed, so the promoted copy's is read after the decide.
    let feed = Some(16 << 20);
    let (_stops, ports) =
        super::replicas::three_leased_with([&rt, &b_rt, &rt], &dirs, limits, feed);
    let [a, b, c] = [ports[0], ports[1], ports[2]];
    // k = 2: a fourth node, with no map yet (the writer's push gives it its first).
    let d_dir = test_dir();
    let d_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let d = d_listener.local_addr().unwrap().port();
    let _d_stop = (k == 2).then(|| {
        data_node_feed(
            &rt, &d_dir, "d", None, d_listener, "", limits, None, false, feed,
        )
        .0
    });
    // The copy that never gets the share, and is promoted; and those that hold it.
    let (m_id, m_port, m_dir) = if k == 2 {
        ("d", d, d_dir.clone())
    } else {
        ("c", c, dirs[2].clone())
    };
    let holders = if k == 2 { vec![a, c] } else { vec![a] };
    let copies = if k == 2 { vec![a, c, d] } else { vec![a, c] };
    let _restore = Restore(m_dir.clone());
    let stamp_dir = m_dir.clone();
    crate::serve::replica::DROP_PREPARES
        .lock()
        .unwrap()
        .push(m_dir);
    let set_map = async |m: ClusterMap, expected: u64| {
        client(a)
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: expected,
                map: Some(m),
                copies: Vec::new(),
            })
            .await
            .map(|_| ())
            .map_err(|e| format!("{e:?}"))
    };
    let map = async || {
        client(a)
            .await
            .get_map(GetMapRequest {})
            .await
            .map(tonic::Response::into_inner)
            .map_err(|e| format!("{e:?}"))
    };
    let set_p2_failover = async |mode: crate::serve::proto::FailoverMode| {
        eventually_why(
            Duration::from_secs(30),
            "p2's failover mode set",
            async || {
                let mut m = map().await?;
                let p2 = m
                    .partitions
                    .iter_mut()
                    .find(|p| p.id == "p2")
                    .ok_or("no p2")?;
                if p2.failover() == mode {
                    return Ok(());
                }
                p2.set_failover(mode);
                let expected = m.map_version;
                m.map_version += 1;
                set_map(m, expected).await
            },
        )
        .await;
    };
    let (pause, committing, id) = rt.block_on(async {
        // Writer terms, which a promote under replica_acks needs; retried while the nodes
        // still take their peers' maps after starting.
        eventually_why(Duration::from_secs(30), "writer terms on", async || {
            let mut m = map().await?;
            let expected = m.map_version;
            m.map_version += 1;
            m.failover = true;
            set_map(m, expected).await
        })
        .await;
        if k == 2 {
            eventually_why(Duration::from_secs(30), "d to join the map", async || {
                let mut m = map().await?;
                if m.nodes.iter().any(|n| n.id == "d") {
                    return Ok(());
                }
                let expected = m.map_version;
                m.map_version += 1;
                m.nodes.push(MapNode {
                    weight: Default::default(),
                    replication_address: Default::default(),
                    id: "d".into(),
                    address: format!("127.0.0.1:{d}"),
                });
                set_map(m, expected).await
            })
            .await;
            super::replicas::set_replicas(a, "p2", &["a", "c", "d"]).await;
        } else {
            super::replicas::set_replicas(a, "p2", &["a", "c"]).await;
        }
        super::replicas::set_acks(a, "p2", k).await.unwrap();
        let following = super::super::proto::ReplicaState::Following;
        eventually_why(
            Duration::from_secs(30),
            "p2's replica_acks settled, prepares adopted, every copy following",
            async || {
                let m = map().await?;
                let adopted = m
                    .adopted_features
                    .iter()
                    .any(|f| f == crate::serve::cluster::REPLICATED_PREPARES_FEATURE);
                let settled = m.partitions.iter().any(|p| {
                    // Settled through its second step too (replicas_leaving cleared), so no
                    // map of the writer's own lands during the promote below (#2387's Windows
                    // CI, #2399).
                    p.id == "p2"
                        && p.replica_acks == k
                        && p.replica_acks_failover.is_none()
                        && p.replicas_leaving.is_empty()
                });
                let mut why = Vec::new();
                for &port in &copies {
                    let lp = copy_of(port).await;
                    if !lp
                        .as_ref()
                        .is_some_and(|lp| lp.replica_state() == following)
                    {
                        why.push(format!("{port}: {lp:?}"));
                    }
                }
                if adopted && settled && why.is_empty() {
                    return Ok(());
                }
                Err(format!(
                    "adopted {adopted} settled {settled}; {}",
                    why.join("; ")
                ))
            },
        )
        .await;
        // Retried while p1's lease (the begin) or p2's (the write: "no lease on this node
        // yet", #2387's macOS CI) is still being granted after the start. Each try begins a
        // new transaction: a write whose branch fails ends its spanning transaction, so a
        // retry on the same id would only answer TransactionFinished (#2407's Linux CI).
        let mut id = String::new();
        eventually_why(
            Duration::from_secs(30),
            "a spanning transaction to begin and write",
            async || {
                id = begin_spanning(a, "alice")
                    .await
                    .map_err(|e| format!("the begin: {e:?}"))?;
                match txn_write(
                    a,
                    &id,
                    vec![put_row("alice", "1"), put_row("hank", "2")],
                    None,
                )
                .await
                {
                    Ok(_) => Ok(()),
                    Err(e) if e.message().contains("no lease on this node yet") => {
                        Err(e.message().to_owned())
                    }
                    Err(e) => panic!("the spanning write: {e:?}"),
                }
            },
        )
        .await;
        // Committed: stopped before the decides, the home's row written. Aborted: stopped
        // before the commit point, the home never commits.
        let step = if commit {
            Step::Decide
        } else {
            Step::CommitPoint
        };
        let (pause, committing) = paused_commit(a, &id, step).await;
        for &holder in &holders {
            assert!(
                copy_of(holder)
                    .await
                    .is_some_and(|lp| lp.held_prepares.iter().any(|h| h.xid == id)),
                "{holder} held the share for the vote"
            );
        }
        // A write after the share reaches every copy, so the one that never got it is at M.
        let w = data(b)
            .await
            .mutate(super::super::proto::MutateRequest {
                writes: Some(put_row("hb", "1")),
                durability: 0,
                replication: 0,
            })
            .await
            .unwrap()
            .into_inner()
            .commit
            .unwrap();
        eventually_why(
            Duration::from_secs(30),
            "every copy to apply the later write",
            async || {
                let mut behind = Vec::new();
                for &port in &copies {
                    let lp = copy_of(port).await;
                    if lp.as_ref().map_or(0, |lp| lp.replica_applied_seqno) < w.seqno {
                        behind.push(format!("{lp:?}"));
                    }
                }
                if behind.is_empty() {
                    return Ok(());
                }
                Err(behind.join(" "))
            },
        )
        .await;
        let lacking = copy_of(m_port).await.unwrap();
        assert!(
            lacking.held_prepares.is_empty() && lacking.resolved_prepares.is_empty(),
            "{m_id} never got the share: {lacking:?}"
        );
        // A majority of the map's nodes know p2 clear of a fallback at its epoch (each
        // records it at its first grant since k rose), so the failover can be covered.
        for &port in &copies {
            eventually_why(
                Duration::from_secs(30),
                "the copies' nodes to record p2 clear",
                async || {
                    let st = client(port)
                        .await
                        .status(super::super::proto::StatusRequest::default())
                        .await
                        .map_err(|e| format!("{e:?}"))?
                        .into_inner();
                    match st.degraded.iter().find(|r| r.partition == "p2") {
                        Some(r)
                            if r.state() == super::super::proto::DegradedState::Clear
                                && r.degraded_from.is_none() =>
                        {
                            Ok(())
                        }
                        other => Err(format!("{other:?}")),
                    }
                },
            )
            .await;
        }
        // p2 opts out of automatic failover while b dies and the promote below takes its
        // first step: otherwise the writer may promote p2 itself, to a copy holding the share,
        // and the promote, finding another promote begun, stops (#2387's Windows CI, after
        // #2400). Writer terms stay on, which a promote under replica_acks needs.
        set_p2_failover(crate::serve::proto::FailoverMode::Off).await;
        (pause, committing, id)
    });
    // b dies.
    b_rt.shutdown_background();
    rt.block_on(async {
        // The promote records itself pending, stamps M, then sets the map giving P to M. The
        // writer's duties finish a pending promote too: then the promote reports it done as
        // the map's event says (#2390), so either way it succeeds, covered.
        if stop == Stop::AfterPromote {
            super::super::stamp::STOP_AFTER_PROMOTE
                .lock()
                .unwrap()
                .push(stamp_dir.clone());
            let e = super::super::promote::promote(
                &super::replicas::args_at(a),
                "p2",
                m_id,
                true,
                false,
                Some(Duration::from_secs(30)),
            )
            .await
            .err()
            .expect("the stamp stopped");
            assert!(e.message().contains("between the copy's promote"), "{e:?}");
        }
        if stop == Stop::BeforeStamp {
            let args = super::replicas::args_at(a);
            super::super::promote::STOP_BEFORE_STAMP
                .lock()
                .unwrap()
                .push(args.node.clone());
            let e = super::super::promote::promote(
                &args,
                "p2",
                m_id,
                true,
                false,
                Some(Duration::from_secs(30)),
            )
            .await
            .err()
            .expect("the starter stopped");
            assert!(e.message().contains("before the promote's stamp"), "{e:?}");
            let m = map().await.unwrap();
            let e = m
                .failovers
                .iter()
                .rev()
                .find(|e| e.partition == "p2" && e.to == m_id)
                .expect("the pending promote");
            assert_eq!(
                (e.state(), e.transfers),
                (super::super::proto::FailoverState::Pending, 1),
                "{e:?}"
            );
            // Nothing finishes it meanwhile: not the writer, which can't carry the share. (Its
            // closed copy still answers, with the position its node reads from the file.) p2's
            // failover back on, so the writer surveys it and must block it, not skip it: its
            // status names the block (cli692's nit on #2387).
            set_p2_failover(crate::serve::proto::FailoverMode::Inherit).await;
            eventually_why(
                Duration::from_secs(30),
                "the writer to survey p2 and block its pending promote",
                async || {
                    let st = client(a)
                        .await
                        .status(super::super::proto::StatusRequest::default())
                        .await
                        .map_err(|e| format!("{e:?}"))?
                        .into_inner();
                    match st.failover_blocked.get("p2") {
                        Some(why)
                            if why.contains("is pending and can't be finished from here")
                                && why.contains("transfers 1 prepared share(s)") =>
                        {
                            Ok(())
                        }
                        other => Err(format!("{other:?}")),
                    }
                },
            )
            .await;
            let m = map().await.unwrap();
            let p2 = m.partitions.iter().find(|q| q.id == "p2").unwrap();
            assert_eq!(p2.node, "b", "the pending promote was finished: {m:?}");
            assert!(
                m.failovers.iter().any(|e| e.partition == "p2"
                    && e.to == m_id
                    && e.state() == super::super::proto::FailoverState::Pending),
                "{:?}",
                m.failovers
            );
        }
        let promoted = super::super::promote::promote(
            &super::replicas::args_at(a),
            "p2",
            m_id,
            true,
            false,
            Some(Duration::from_secs(30)),
        )
        .await;
        let r = promoted.unwrap_or_else(|e| panic!("the promote: {e:?}"));
        // A run after a stopped one keeps the first run's claim, or finds the map already
        // giving P to M (reported done, with no coverage): the map's event is checked below.
        if stop == Stop::None {
            assert!(
                r.document
                    .get("coverage")
                    .and_then(|v| v.as_str())
                    .is_some_and(|s| s.starts_with("covered")),
                "{:?}",
                r.document
            );
        }
        eventually_why(
            Duration::from_secs(30),
            "the map to record the promote done, covered, to M",
            async || {
                let m = map().await?;
                let owner = m.partitions.iter().find(|q| q.id == "p2").map(|q| &q.node);
                let event = m
                    .failovers
                    .iter()
                    .rev()
                    .find(|e| e.partition == "p2" && e.to == m_id);
                match (owner, event) {
                    (Some(o), Some(e))
                        if o == m_id
                            && e.state() == super::super::proto::FailoverState::Done
                            && e.coverage() == super::super::proto::FailoverCoverage::Covered =>
                    {
                        Ok(())
                    }
                    other => Err(format!("{other:?}")),
                }
            },
        )
        .await;
        // The promoted copy holds the transferred share in doubt.
        eventually_why(
            Duration::from_secs(30),
            "the share in doubt on M",
            async || {
                let lp = owned_p2(m_port).await;
                if lp
                    .as_ref()
                    .is_some_and(|lp| lp.in_doubt_shares.iter().any(|s| s.xid == id))
                {
                    return Ok(());
                }
                Err(format!("{lp:?}"))
            },
        )
        .await;
        // Exactly once: never held twice, whichever run finished it.
        let lp = owned_p2(m_port).await.expect("M's copy");
        assert_eq!(
            lp.in_doubt_shares.iter().filter(|s| s.xid == id).count(),
            1,
            "{lp:?}"
        );
        // The users table's feed from here, through the promoted copy's node: the share's
        // decided commit is delivered once, with its xid, and an abort delivers nothing.
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{m_port}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut sub = crate::serve::proto::feed_client::FeedClient::new(channel)
            .subscribe(crate::serve::proto::SubscribeRequest {
                tables: vec!["users".into()],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        if commit {
            // The home's decides go on, p2's now to the promoted copy.
            pause.go.send(false).unwrap();
            let _ = committing.await.unwrap();
            eventually_within(
                Duration::from_secs(30),
                "the share committed on the promoted copy",
                async || get_row(a, "hank").await.ok().flatten() == Some(b"2".to_vec()),
            )
            .await;
            assert_eq!(get_row(a, "alice").await.unwrap(), Some(b"1".to_vec()));
        } else {
            // The home never commits: the share is decided abort there.
            pause.go.send(true).unwrap();
            let _ = committing.await.unwrap();
            decide(m_port, "p2", &id, false, true).await.unwrap();
            assert_eq!(get_row(a, "hank").await.unwrap(), None);
        }
        // The later write, applied before the share, is there either way.
        assert_eq!(get_row(a, "hb").await.unwrap(), Some(b"1".to_vec()));
        let mut mine = 0;
        while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(2), sub.message())
            .await
            .map(Result::unwrap)
        {
            if ev.xid == id.as_bytes() {
                mine += 1;
            }
        }
        assert_eq!(mine, usize::from(commit), "the share's events in the feed");
        let lp = owned_p2(m_port).await;
        assert!(
            lp.as_ref().is_some_and(|lp| lp.in_doubt_shares.is_empty()),
            "{lp:?}"
        );
    });
}

#[test]
fn a_read_only_resolve_of_an_absent_decision_row_answers_unknown_and_records_nothing() {
    // D336 PR 3a (Amendment 5's (a), the coordinator's test): an old owner's tail replay asks
    // the home with `read_only`, which reads the decision row alone. For an id with no row,
    // no session, and the home's history unchanged, the resolver's own ask records an abort;
    // the read-only ask answers UNKNOWN and writes no marker, before and after.
    use super::super::proto::{
        ForwardRequest, ResolveTxn, TxnOutcomeState as St, forward_request, forward_response,
    };
    let all = format!("write t0ken-a\ncluster {NODE_TOKEN}\n");
    let t = Three::start([&all, &all, &all]);
    let [_, b, c] = t.ports;
    t.rt.block_on(async {
        let r = super::super::proto::BeginRequest {
            durability: 0,
            route: route_row("zed"),
            spans_partitions: true,
        };
        let live = txns(c)
            .await
            .begin(with(r, Some("t0ken-a")))
            .await
            .unwrap()
            .into_inner()
            .txn_id;
        // An id the home gave no session: begun a second ago, at the home's history epoch.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let id = forged(&live, now - 1_000, None);
        let resolve = |read_only: bool| {
            let id = id.clone();
            async move {
                let req = ForwardRequest {
                    partition: "p2".into(),
                    op: Some(forward_request::Op::ResolveTxn(ResolveTxn {
                        xid: id,
                        acked: String::new(),
                        read_only,
                    })),
                    ..Default::default()
                };
                let reply =
                    super::super::proto::cluster_client::ClusterClient::new(channel(b).await)
                        .forward(with(req, Some(NODE_TOKEN)))
                        .await
                        .unwrap()
                        .into_inner();
                match reply.reply {
                    Some(forward_response::Reply::ResolveTxn(r)) => r,
                    other => panic!("{other:?}"),
                }
            }
        };
        for _ in 0..2 {
            let r = resolve(true).await;
            assert_eq!(r.state(), St::Unknown, "{r:?}");
            assert_eq!(decision_row(&t.dbs[1], &id), None, "nothing recorded");
        }
        // The resolver's own ask, by contrast, records the abort the read-only one doesn't.
        let r = resolve(false).await;
        assert_eq!(r.state(), St::Aborted, "{r:?}");
        assert!(
            decision_row(&t.dbs[1], &id).is_some_and(|v| v.starts_with(b"aborted ")),
            "{:?}",
            decision_row(&t.dbs[1], &id)
        );
        // And the read-only ask then reads it.
        assert_eq!(resolve(true).await.state(), St::Aborted);
    });
}

/// #2401: a traced call's reply carries each hop's stamps, nested, on one clock: a `Mutate`
/// through a node that forwards it, and a spanning commit whose home prepares and decides a
/// branch on another node.
#[cfg(feature = "__unstable-op-trace")]
#[test]
fn a_traced_call_answers_every_hops_stamps_nested_in_order() {
    use crate::serve::optrace::{REPLY, REQUEST};
    fn traced<T>(m: T) -> tonic::Request<T> {
        let mut r = tonic::Request::new(m);
        r.metadata_mut().insert(REQUEST, "1".parse().unwrap());
        r
    }
    fn tree(md: &tonic::metadata::MetadataMap) -> serde_json::Value {
        serde_json::from_str(md.get(REPLY).expect("a trace").to_str().unwrap()).unwrap()
    }
    fn at(hop: &serde_json::Value, stage: &str) -> u64 {
        hop["s"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s[0] == stage)
            .unwrap_or_else(|| panic!("no {stage} in {hop}"))[1]
            .as_u64()
            .unwrap()
    }
    let t = Three::start(["", "", ""]);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        // A row of p1 (a's), through c: c forwards it to a.
        let r = data(c)
            .await
            .mutate(traced(super::super::proto::MutateRequest {
                replication: 0,
                writes: Some(put_row("alice", "1")),
                durability: 0,
            }))
            .await
            .unwrap();
        let hop = tree(r.metadata());
        assert_eq!(hop["n"], "c", "{hop}");
        let call = &hop["c"][0];
        assert_eq!(call["r"]["n"], "a", "{hop}");
        let order = [
            at(&hop, "in"),
            call["t0"].as_u64().unwrap(),
            at(&call["r"], "in"),
            at(&call["r"], "eng<"),
            at(&call["r"], "eng>"),
            at(&call["r"], "out"),
            call["t1"].as_u64().unwrap(),
            at(&hop, "out"),
        ];
        assert!(order.is_sorted(), "{order:?}: {hop}");
        // An untraced call carries none.
        let r = data(c)
            .await
            .mutate(super::super::proto::MutateRequest {
                replication: 0,
                writes: Some(put_row("alice", "2")),
                durability: 0,
            })
            .await
            .unwrap();
        assert!(r.metadata().get(REPLY).is_none());

        // Home p2 (b), a branch on p1 (a), committed through b.
        let id = begin_spanning(b, "zed").await.unwrap();
        txn_write(a, &id, vec![put_row("alice", "3")], None)
            .await
            .unwrap();
        let r = txns(b)
            .await
            .commit(traced(super::super::proto::TxnCommitRequest {
                replication: 0,
                txn_id: id.clone(),
                rows: vec![put_row("yan", "3")],
            }))
            .await
            .unwrap();
        let hop = tree(r.metadata());
        assert_eq!(hop["n"], "b", "{hop}");
        let order = [
            at(&hop, "in"),
            at(&hop, "prep<"),
            at(&hop, "prep>"),
            at(&hop, "cpt<"),
            at(&hop, "cpt>"),
            at(&hop, "dec<"),
            at(&hop, "dec>"),
            at(&hop, "out"),
        ];
        assert!(order.is_sorted(), "{order:?}: {hop}");
        // The branch's prepare and decide, each a call to a with a's own stamps inside it.
        let calls = hop["c"].as_array().unwrap();
        assert_eq!(calls.len(), 2, "{hop}");
        for call in calls {
            assert_eq!(call["r"]["n"], "a", "{hop}");
            let (t0, t1) = (call["t0"].as_u64().unwrap(), call["t1"].as_u64().unwrap());
            assert!(
                t0 <= at(&call["r"], "in") && at(&call["r"], "out") <= t1,
                "{hop}"
            );
        }
        assert_eq!(hop["x"], 0, "{hop}");
    });
}
