//! Read replicas of a cluster partition (D328, #1851), PR 1: the map lists them, a node
//! holds a replica copy that bootstraps from the owner and follows its feed under the
//! owner's lease, and a map that drops it closes it.

use super::*;
use crate::serve::proto::{
    CreateTableRequest, FamilySpec, LocalPartition, PartitionRole, ReplicaState,
    TablePlacementRequest, schema_client::SchemaClient,
};

/// Node `port`'s status entry for its replica copy of `p`, if it reports one.
pub(super) async fn copy_of(port: u16, p: &str) -> Option<LocalPartition> {
    client(port)
        .await
        .status(StatusRequest::default())
        .await
        .unwrap()
        .into_inner()
        .partitions
        .into_iter()
        .find(|lp| lp.id == p && lp.role == PartitionRole::Replica as i32)
}

/// Sets the writer's (a's) map with `p`'s replicas as `replicas`, retried while a node that
/// just started is still taking its peers' maps.
pub(super) async fn set_replicas(a: u16, p: &str, replicas: &[&str]) {
    let mut last = None;
    for _ in 0..100 {
        let mut m = client(a)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        let expected = m.map_version;
        m.map_version += 1;
        for q in m.partitions.iter_mut().filter(|q| q.id == p) {
            q.replicas = replicas.iter().map(|r| (*r).into()).collect();
        }
        match client(a)
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: expected,
                map: Some(m),
                copies: Vec::new(),
            })
            .await
        {
            Ok(_) => return,
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("set the map: {last:?}");
}

/// Table `r` on p3 alone, through the writer at `ports[0]`: retried while a node that just
/// started is still taking its peers' maps (the restarted-node rig). It returns once every
/// node in `ports` holds a map with `r`: the writer answers once the map is set, and a write
/// through a node still on the older map finds no table `r` (#2322's Windows run).
pub(super) async fn table_on_p3(ports: &[u16]) {
    let mut created = false;
    for _ in 0..100 {
        match try_table_on_p3(ports[0]).await {
            Ok(()) => {
                created = true;
                break;
            }
            Err(e) if e.code() == tonic::Code::Unavailable => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("{e:?}"),
        }
    }
    assert!(created, "table r was never created on p3");
    for &port in ports {
        eventually_why(FOLLOW, "every node to hold table r", async || {
            let tables = client(port)
                .await
                .get_map(GetMapRequest {})
                .await
                .map(|r| r.into_inner().tables);
            match tables {
                Ok(t) if t.iter().any(|t| t.name == "r") => Ok(()),
                other => Err(format!("node at port {port}: {other:?}")),
            }
        })
        .await;
    }
}

async fn try_table_on_p3(port: u16) -> Result<(), tonic::Status> {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    SchemaClient::new(channel)
        .create_table(CreateTableRequest {
            name: "r".into(),
            families: vec![FamilySpec {
                name: "f".into(),
                ..Default::default()
            }],
            if_missing: false,
            placement: Some(TablePlacementRequest {
                group: String::new(),
                splits: Vec::new(),
                partitions: vec!["p3".into()],
            }),
        })
        .await
        .map(|_| ())
}

/// How many bootstraps the follower of the replica copy in `dir` has finished.
fn bootstraps_in(dir: &Path) -> usize {
    crate::serve::replica::BOOTSTRAPS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .filter(|p| p.starts_with(dir))
        .count()
}

/// How long a new replica copy may take to reach Following after its bootstrap (#2219's
/// Windows CI: 5 s wasn't enough on a loaded runner). A dial to a port that isn't listening
/// yet takes about 2 s on Windows' runners, and a follow that fails pauses before its next
/// try, doubling up to the follower's MAX_BACKOFF (10 s).
pub(super) const FOLLOW: Duration = Duration::from_secs(30);

/// A replica copy's row as a wait's reason: its state, owner, progress and last error.
pub(super) fn copy_why(lp: Option<&LocalPartition>) -> String {
    lp.map_or_else(
        || "no copy row".to_owned(),
        |lp| {
            format!(
                "{:?} of {:?}, applied {} of {}, lag {} ms, error {:?}",
                lp.replica_state(),
                lp.replica_of,
                lp.replica_applied_seqno,
                lp.replica_primary_seqno,
                lp.replica_lag_ms,
                lp.error
            )
        },
    )
}

/// Three nodes in fresh directories, with `r` on p3 (c's), a row in it, and a's replica
/// copy of p3 following c past that row: the directories, ports and stop handles.
pub(super) fn following(
    rt: &tokio::runtime::Runtime,
) -> (
    [PathBuf; 3],
    Vec<u16>,
    Vec<tokio::sync::oneshot::Sender<()>>,
    Vec<pigeonhole::Pigeonhole>,
) {
    following_on(rt, rt)
}

/// [`following`] with c, p3's owner, on `owner`: a test that stops c shuts that runtime
/// down too, so c's tasks and connections end as a stopped process's do. On the shared
/// runtime, c would go on serving the `Follow` stream a's copy holds (#2308).
pub(super) fn following_on(
    rt: &tokio::runtime::Runtime,
    owner: &tokio::runtime::Runtime,
) -> (
    [PathBuf; 3],
    Vec<u16>,
    Vec<tokio::sync::oneshot::Sender<()>>,
    Vec<pigeonhole::Pigeonhole>,
) {
    following_in(rt, owner, [test_dir(), test_dir(), test_dir()])
}

/// [`following_on`] over `dirs`, for a test that sets something for a node before it starts.
pub(super) fn following_in(
    rt: &tokio::runtime::Runtime,
    owner: &tokio::runtime::Runtime,
    dirs: [PathBuf; 3],
) -> (
    [PathBuf; 3],
    Vec<u16>,
    Vec<tokio::sync::oneshot::Sender<()>>,
    Vec<pigeonhole::Pigeonhole>,
) {
    let (stops, ports, dbs) = three_nodes_on([rt, rt, owner], 256 << 20, false, &dirs, None);
    rt.block_on(async {
        table_on_p3(&ports).await;
        let first = put_in(ports[1], "r", "k1").await;
        set_replicas(ports[0], "p3", &["a"]).await;
        eventually_why(FOLLOW, "a's replica of p3 to follow c", async || {
            let lp = copy_of(ports[0], "p3").await;
            if lp.as_ref().is_some_and(|lp| {
                lp.replica_state() == ReplicaState::Following
                    && lp.replica_of == "c"
                    && lp.replica_applied_seqno >= first
            }) {
                return Ok(());
            }
            Err(format!("past {first}: {}", copy_why(lp.as_ref())))
        })
        .await;
    });
    (dirs, ports, stops, dbs)
}

/// The node args of a `phdb cluster` command through node `port`.
pub(super) fn args_at(port: u16) -> super::super::cli::NodeArgs {
    super::super::cli::NodeArgs {
        own: None,
        node: format!("http://127.0.0.1:{port}"),
        token_file: None,
        ca: None,
    }
}

/// [`put_in`], retried while the partition's new node may still be opening it after a move,
/// or holds it fenced until its lease, for up to 30 s, as the fencing tests' writes are.
async fn put_after_move(port: u16, table: &str, row: &str) -> u64 {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let mut w = put_row(row, "v");
        w.row.as_mut().unwrap().table = table.into();
        match data(port)
            .await
            .mutate(crate::serve::proto::MutateRequest {
                replication: 0,
                writes: Some(w),
                durability: 0,
            })
            .await
        {
            Ok(r) => return r.into_inner().commit.map_or(0, |c| c.seqno),
            // Still opening there, or fenced until its lease: the same put again (one row,
            // one value, so a retry of an unknown outcome is the same write).
            Err(e) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the moved partition never took a write: {e:?}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

pub(super) async fn put_in(port: u16, table: &str, row: &str) -> u64 {
    let mut w = put_row(row, "v");
    w.row.as_mut().unwrap().table = table.into();
    data(port)
        .await
        .mutate(crate::serve::proto::MutateRequest {
            replication: 0,
            writes: Some(w),
            durability: 0,
        })
        .await
        .unwrap()
        .into_inner()
        .commit
        .map_or(0, |c| c.seqno)
}

#[test]
fn a_replica_copy_bootstraps_follows_and_closes_when_the_map_drops_it() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_stops, ports, _dbs) = three_nodes(&rt);
    rt.block_on(async {
        // `r` on p3 alone (node c), with a row before any replica exists.
        table_on_p3(&ports).await;
        let first = put_in(ports[1], "r", "k1").await;
        // a holds p3's replica: it bootstraps from c and follows.
        set_replicas(ports[0], "p3", &["a"]).await;
        eventually(
            "a's replica of p3 to follow c past the first write",
            async || {
                copy_of(ports[0], "p3").await.is_some_and(|lp| {
                    lp.replica_state() == ReplicaState::Following
                        && lp.replica_of == "c"
                        && lp.replica_applied_seqno >= first
                })
            },
        )
        .await;
        // A write after it: the copy applies it.
        let second = put_in(ports[2], "r", "k2").await;
        eventually("a's replica of p3 to apply the second write", async || {
            copy_of(ports[0], "p3")
                .await
                .is_some_and(|lp| lp.replica_applied_seqno >= second && lp.ok)
        })
        .await;
        // Admin.Info lists the copy beside a's own p1, with its follower; /metrics labels
        // the follower's gauges with p3, each family's `# TYPE` once.
        let channel =
            tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", ports[0]))
                .unwrap()
                .connect()
                .await
                .unwrap();
        let mut admin = crate::serve::proto::admin_client::AdminClient::new(channel);
        let info = admin
            .info(crate::serve::proto::Empty {})
            .await
            .unwrap()
            .into_inner();
        let p3 = info.partitions.iter().find(|p| p.id == "p3").unwrap();
        let replica = p3.replica.as_ref().expect("the copy's follower");
        assert_eq!(replica.state, "following", "{p3:?}");
        assert!(replica.applied_primary_seqno >= second, "{p3:?}");
        assert!(p3.tables.iter().any(|t| t == "r"), "{p3:?}");
        let p1 = info.partitions.iter().find(|p| p.id == "p1").unwrap();
        assert!(p1.replica.is_none(), "{p1:?}");
        let text = admin
            .metrics(crate::serve::proto::Empty {})
            .await
            .unwrap()
            .into_inner()
            .text;
        assert!(
            text.contains("pigeonhole_replica_following{pigeonhole_partition=\"p3\"} 1"),
            "{text}"
        );
        assert_eq!(
            text.matches("# TYPE pigeonhole_replica_lag_seconds gauge")
                .count(),
            1,
            "{text}"
        );
        // The owner and the others report their roles; no other node holds a copy.
        assert!(copy_of(ports[1], "p3").await.is_none());
        let c = client(ports[2])
            .await
            .status(StatusRequest::default())
            .await
            .unwrap()
            .into_inner();
        let p3 = c.partitions.iter().find(|lp| lp.id == "p3").unwrap();
        assert_eq!(p3.role(), PartitionRole::Owner, "{p3:?}");
        // The map drops it: a closes its copy (its file stays).
        set_replicas(ports[0], "p3", &[]).await;
        eventually("a's replica of p3 to close", async || {
            copy_of(ports[0], "p3").await.is_none()
        })
        .await;
    });
}

#[test]
fn the_map_checks_each_partitions_replicas() {
    let ports = [1, 2, 3];
    let with = |replicas: &[&str]| {
        let mut m = the_map(1, &ports);
        m.partitions[2].replicas = replicas.iter().map(|r| (*r).into()).collect();
        super::super::map::validate(&m, false)
    };
    with(&["a", "b"]).unwrap();
    let e = with(&["z"]).unwrap_err();
    assert!(e.contains("doesn't list"), "{e}");
    let e = with(&["c"]).unwrap_err();
    assert!(e.contains("owner"), "{e}");
    let e = with(&["a", "a"]).unwrap_err();
    assert!(e.contains("twice"), "{e}");
}

#[test]
fn a_stamp_onto_a_node_holding_the_partitions_replica_is_refused() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_stops, ports, _dbs) = three_nodes(&rt);
    rt.block_on(async {
        set_replicas(ports[0], "p3", &["a"]).await;
        eventually("a's replica of p3 to open", async || {
            copy_of(ports[0], "p3").await.is_some()
        })
        .await;
        // As a move of p3 to a would stamp it there, whatever map the caller read.
        let e = client(ports[0])
            .await
            .stamp(crate::serve::proto::StampRequest {
                cluster_id: "c1".into(),
                partition: "p3".into(),
                from_epoch: 1,
                to_epoch: 2,
                restore: false,
                restore_from_cluster_id: String::new(),
                promote: false,
                replica_epoch: 0,
                create: false,
                create_move: String::new(),
                create_version: 0,
                transfer_prepares: Vec::new(),
            })
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::FailedPrecondition, "{e:?}");
        assert!(e.message().contains("replica copy"), "{e:?}");
    });
}

/// Three nodes as [`three_nodes_in`] makes them, each started as a restarted node (D326), so
/// their partitions hold real leases of [`TEST_LEASE`], renewed by their rounds, rather than
/// a standing one.
pub(super) fn three_leased(
    rt: &tokio::runtime::Runtime,
    dirs: &[PathBuf; 3],
) -> (Vec<tokio::sync::oneshot::Sender<()>>, Vec<u16>) {
    three_leased_on([rt, rt, rt], dirs)
}

/// [`three_leased`] with a's, b's and c's nodes on `rts`, for a test that stops one as a
/// process stops: by shutting its runtime down.
fn three_leased_on(
    rts: [&tokio::runtime::Runtime; 3],
    dirs: &[PathBuf; 3],
) -> (Vec<tokio::sync::oneshot::Sender<()>>, Vec<u16>) {
    three_leased_with(rts, dirs, crate::serve::server_tests::limits(), None)
}

/// [`three_leased_on`], each node under `limits`, with `--change-feed` `change_feed`.
pub(super) fn three_leased_with(
    rts: [&tokio::runtime::Runtime; 3],
    dirs: &[PathBuf; 3],
    limits: crate::serve::config::Limits,
    change_feed: Option<u64>,
) -> (Vec<tokio::sync::oneshot::Sender<()>>, Vec<u16>) {
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: Vec<u16> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().port())
        .collect();
    let map = three_way(&[ports[0], ports[1], ports[2]]);
    let mut stops = Vec::new();
    for ((((l, id), p), dir), rt) in listeners
        .into_iter()
        .zip(["a", "b", "c"])
        .zip(["p1", "p2", "p3"])
        .zip(dirs)
        .zip(rts)
    {
        super::super::write_map(dir, &super::super::map::canonical_json(&map)).unwrap();
        let (stop, _) =
            data_node_feed(rt, dir, id, Some(p), l, "", limits, None, true, change_feed);
        stops.push(stop);
    }
    (stops, ports)
}

/// A runtime for one node, so the node can be stopped with it.
pub(super) fn node_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// simp724's M1: the owner serves `Follow` only under P's lease. Cut off from the other
/// nodes (its clients' connections up, and the replica's stream already open), c loses p3's
/// lease, and that ends the stream: the copy stops following and its lag grows past a
/// lease, rather than a deposed owner feeding it on.
#[test]
fn a_cut_off_owners_follow_stream_ends_with_its_lease() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dirs = [test_dir(), test_dir(), test_dir()];
    let (_stops, ports) = three_leased(&rt, &dirs);
    let c_at = format!("127.0.0.1:{}", ports[2]);
    rt.block_on(async {
        set_replicas(ports[0], "p3", &["a"]).await;
        eventually_why(FOLLOW, "a's replica of p3 to follow c", async || {
            let lp = copy_of(ports[0], "p3").await;
            if lp.as_ref().is_some_and(|lp| {
                lp.replica_state() == ReplicaState::Following && lp.replica_lag_ms < 1000
            }) {
                return Ok(());
            }
            Err(copy_why(lp.as_ref()))
        })
        .await;
        super::super::cut_node(&dirs[2], &c_at, &dirs, true);
        let lease = u64::try_from(TEST_LEASE.as_millis()).unwrap();
        eventually("c's stream to end with p3's lease", async || {
            copy_of(ports[0], "p3").await.is_some_and(|lp| {
                lp.replica_state() != ReplicaState::Following && lp.replica_lag_ms > lease
            })
        })
        .await;
    });
    super::super::cut_node(&dirs[2], &c_at, &dirs, false);
}

/// #2162 item 4, feed1248's point 2 on #2184: a planned promote fences its owner again only
/// when the operator fenced it. c, cut off from its peers, is fenced without its lease (as
/// awaiting its peers' map, or for its lapsed lease): the promote goes on, and says its
/// count is a lower bound for that reason.
#[test]
fn a_planned_promotion_from_an_owner_fenced_without_its_lease_counts_a_lower_bound() {
    use crate::serve::proto::{FenceReason, LocalPartitionState, StatusRequest};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dirs = [test_dir(), test_dir(), test_dir()];
    let (_stops, ports) = three_leased(&rt, &dirs);
    let c_at = format!("127.0.0.1:{}", ports[2]);
    rt.block_on(async {
        set_replicas(ports[0], "p3", &["a"]).await;
        eventually_why(FOLLOW, "a's replica of p3 to follow c", async || {
            let lp = copy_of(ports[0], "p3").await;
            if lp.as_ref().is_some_and(|lp| {
                lp.replica_state() == ReplicaState::Following && lp.replica_lag_ms < 1000
            }) {
                return Ok(());
            }
            Err(copy_why(lp.as_ref()))
        })
        .await;
        super::super::cut_node(&dirs[2], &c_at, &dirs, true);
        eventually_why(
            Duration::from_secs(10),
            "c's p3 to be fenced without its lease, not by the operator",
            async || {
                let r = client(ports[2])
                    .await
                    .status(StatusRequest::default())
                    .await
                    .map_err(|s| format!("c's status: {s:?}"))?;
                let lp = r
                    .into_inner()
                    .partitions
                    .into_iter()
                    .find(|lp| lp.id == "p3");
                match lp {
                    Some(lp)
                        if lp.state() == LocalPartitionState::Fenced
                            && lp.fence_reason() != FenceReason::Operator =>
                    {
                        Ok(())
                    }
                    other => Err(format!("c's p3: {other:?}")),
                }
            },
        )
        .await;
        let r = within(super::super::promote::promote(
            &args_at(ports[0]),
            "p3",
            "a",
            false,
            false,
            None,
        ))
        .await
        .unwrap();
        assert!(
            r.document["lost_commits_counted"].as_str().is_some_and(
                |s| s.starts_with("a lower bound: the owner's fence isn't the operator's")
            ),
            "{:?}",
            r.document
        );
    });
    super::super::cut_node(&dirs[2], &c_at, &dirs, false);
}

/// Design test 2: a move of p3 with its files (`phdb cluster move`) keeps its history, so
/// a's follower resumes from its token on the new owner, b, with no second bootstrap, and
/// applies the writes made there.
#[test]
fn a_replica_copy_follows_a_moved_owner_without_bootstrapping_again() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    assert_eq!(bootstraps_in(&dirs[0]), 1, "the first bootstrap");
    rt.block_on(async {
        within(super::super::moving::run(
            &args_at(ports[0]),
            "p3",
            "b",
            true,
            None,
        ))
        .await
        .unwrap();
        let after = put_after_move(ports[0], "r", "k2").await;
        // The copy retried its old owner while the partition moved, its pause doubling up
        // to the follower's MAX_BACKOFF (10 s); the map that moved it wakes the copy (D330
        // amendment 2), so `eventually`'s 5 s, not a wait past that pause (#2015).
        eventually(
            "a's replica of p3 to follow b past a write there",
            async || {
                copy_of(ports[0], "p3").await.is_some_and(|lp| {
                    lp.replica_state() == ReplicaState::Following
                        && lp.replica_of == "b"
                        && lp.replica_applied_seqno >= after
                })
            },
        )
        .await;
    });
    assert_eq!(bootstraps_in(&dirs[0]), 1, "it resumed: no bootstrap since");
}

/// Design test 3: a relocate without copy gives p3 another history (`history_epoch` moves
/// to the new epoch), so a's follower bootstraps again from the new owner rather than
/// resuming, though the files are the same database, and then follows it.
#[test]
fn a_replica_copy_bootstraps_again_after_a_relocate_without_copy() {
    use crate::serve::proto::PartitionRequest;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    let [_, b, c] = [ports[0], ports[1], ports[2]];
    rt.block_on(async {
        let req = || PartitionRequest {
            partition: "p3".into(),
            ..Default::default()
        };
        client(c).await.fence(req()).await.unwrap();
        client(c).await.close(req()).await.unwrap();
        super::stamp::upload_set(b, "p3", &dirs[2].join("p3.phdb"), 2).await;
        let r = within(super::super::cli::relocate(
            &args_at(ports[0]),
            "p3",
            "b",
            false,
            false,
        ))
        .await
        .unwrap();
        assert_eq!(r.document["epoch"], 2, "{:?}", r.document);
        let after = put_after_move(ports[0], "r", "k2").await;
        // The copy retried its old owner while the partition moved, its pause doubling up
        // to the follower's MAX_BACKOFF (10 s); the map that moved it wakes the copy (D330
        // amendment 2), so `eventually`'s 5 s, not a wait past that pause (#2015).
        eventually(
            "a's replica of p3 to follow b past a write there",
            async || {
                copy_of(ports[0], "p3").await.is_some_and(|lp| {
                    lp.replica_state() == ReplicaState::Following
                        && lp.replica_of == "b"
                        && lp.replica_applied_seqno >= after
                })
            },
        )
        .await;
    });
    assert_eq!(bootstraps_in(&dirs[0]), 2, "it bootstrapped again from b");
}

/// Three nodes as [`three_way`] places them, c's p3 without a change feed (`phdb serve`
/// without `--change-feed`): its directories, ports, stop handles and databases.
fn feedless_p3(
    rt: &tokio::runtime::Runtime,
) -> (
    [PathBuf; 3],
    Vec<u16>,
    Vec<tokio::sync::oneshot::Sender<()>>,
    Vec<pigeonhole::Pigeonhole>,
) {
    let dirs = [test_dir(), test_dir(), test_dir()];
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: Vec<u16> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().port())
        .collect();
    let map = three_way(&[ports[0], ports[1], ports[2]]);
    // c's p3 without a change feed: `phdb serve` without --change-feed.
    let p3 = pigeonhole::Pigeonhole::open(
        dirs[2].join("p3.phdb"),
        pigeonhole::Options::default()
            .create_if_missing(true)
            .wal_segment_size(1 << 20),
    )
    .unwrap();
    super::super::identity::write(
        &p3,
        &super::super::identity::Identity {
            cluster_id: "c1".into(),
            partition_id: "p3".into(),
            epoch: 1,
        },
    )
    .unwrap();
    let mut p3 = Some(p3);
    let mut stops = Vec::new();
    let mut dbs = Vec::new();
    for (((l, id), p), dir) in listeners
        .into_iter()
        .zip(["a", "b", "c"])
        .zip(["p1", "p2", "p3"])
        .zip(&dirs)
    {
        super::super::write_map(dir, &super::super::map::canonical_json(&map)).unwrap();
        let db = if id == "c" { p3.take() } else { None };
        let (stop, db) = data_node_full(
            rt,
            dir,
            id,
            Some(p),
            l,
            "",
            crate::serve::server_tests::limits(),
            db,
            false,
        );
        stops.push(stop);
        dbs.extend(db);
    }
    (dirs, ports, stops, dbs)
}

/// S1: a replica follows its owner's change feed, so an owner started without one answers
/// its bootstrap with why, and the copy reports `OWNER_FEED_OFF` (not merely behind) with
/// that reason, rather than a bare engine error.
#[test]
fn a_replica_copy_of_a_partition_whose_owner_has_no_feed_says_so() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, stops, dbs) = feedless_p3(&rt);
    rt.block_on(async {
        set_replicas(ports[0], "p3", &["a"]).await;
        let mut last = None;
        for _ in 0..100 {
            last = copy_of(ports[0], "p3").await;
            if last.as_ref().is_some_and(|lp| {
                lp.replica_state() == ReplicaState::OwnerFeedOff
                    && lp.error.contains("--change-feed")
            }) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("a's replica of p3 never said c's feed is off: {last:?}");
    });
    drop(stops);
    for db in dbs {
        let _ = db.close();
    }
}

/// The owner tries a replica's opaque token against each partition it owns (simp724's S2 on
/// #1974): with p2 and p3 both on b, a's replica of p3 is tried against p2 first (in id
/// order), whose "the token is another database's" moves on to p3. So this follows only
/// while `follow_owned`'s match still finds the engine's wording, and pins it.
#[test]
fn a_replica_copy_follows_an_owner_holding_several_partitions() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dirs = [test_dir(), test_dir(), test_dir()];
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: Vec<u16> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().port())
        .collect();
    let mut map = three_way(&[ports[0], ports[1], ports[2]]);
    for p in map.partitions.iter_mut().filter(|p| p.id == "p3") {
        p.node = "b".into();
    }
    let mut stops = Vec::new();
    let mut dbs = Vec::new();
    for ((l, id), dir) in listeners.into_iter().zip(["a", "b", "c"]).zip(&dirs) {
        super::super::write_map(dir, &super::super::map::canonical_json(&map)).unwrap();
        let locals: Vec<(&str, Option<pigeonhole::Pigeonhole>)> = match id {
            "a" => vec![("p1", None)],
            "b" => vec![("p2", None), ("p3", None)],
            _ => Vec::new(),
        };
        let (stop, db) = data_node_many(
            &rt,
            dir,
            id,
            locals,
            l,
            "",
            crate::serve::server_tests::limits(),
            false,
        );
        stops.push(stop);
        dbs.extend(db);
    }
    rt.block_on(async {
        table_on_p3(&ports).await;
        let first = put_in(ports[2], "r", "k1").await;
        set_replicas(ports[0], "p3", &["a"]).await;
        eventually("a's replica of p3 to follow b past a write", async || {
            copy_of(ports[0], "p3").await.is_some_and(|lp| {
                lp.replica_state() == ReplicaState::Following
                    && lp.replica_of == "b"
                    && lp.replica_applied_seqno >= first
            })
        })
        .await;
    });
    assert_eq!(
        bootstraps_in(&dirs[0]),
        1,
        "one bootstrap, then it followed"
    );
    drop(stops);
    for db in dbs {
        let _ = db.close();
    }
}

/// A `Get` of `row` in `r` through node `port`, with the replica headers: the bound
/// (`max_lag_ms`) and, if given, the read-your-writes seqno. Returns the value read and the
/// `served-by` and `served-seqno` response headers.
async fn read_through(
    port: u16,
    row: &str,
    max_lag_ms: Option<u64>,
    min_seqno: Option<u64>,
) -> Result<(Option<Vec<u8>>, Option<String>, Option<u64>), tonic::Status> {
    let mut req = tonic::Request::new(crate::serve::proto::GetRequest {
        table: "r".into(),
        row: row.as_bytes().to_vec().into(),
        family: "f".into(),
        qualifier: b"q".to_vec().into(),
        ..Default::default()
    });
    if let Some(n) = max_lag_ms {
        req.metadata_mut().insert(
            crate::serve::replica::READ_REPLICA_MAX_LAG_MS,
            n.to_string().parse().unwrap(),
        );
    }
    if let Some(s) = min_seqno {
        req.metadata_mut().insert(
            crate::serve::replica::MIN_PRIMARY_SEQNO,
            s.to_string().parse().unwrap(),
        );
    }
    let resp = data(port).await.get(req).await?;
    let header = |name| {
        resp.metadata()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    let by = header(crate::serve::replica::SERVED_BY);
    let seqno = header(crate::serve::replica::SERVED_SEQNO).and_then(|v| v.parse().ok());
    let value = resp.into_inner().cell.map(|c| c.value.to_vec());
    Ok((value, by, seqno))
}

/// D328 PR 2a: a read that allows staleness is served by p3's replica on a, whichever node
/// it enters by (a holds the copy; b and c forward to it), and says so; without the header,
/// it's the owner's, as before, with no served headers.
#[test]
fn a_bounded_read_is_served_by_a_replica_and_says_so() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let first = put_in(ports[1], "r", "k1").await;
        eventually("a's copy to apply the write", async || {
            copy_of(ports[0], "p3")
                .await
                .is_some_and(|lp| lp.replica_applied_seqno >= first)
        })
        .await;
        for port in ports.iter().copied() {
            let (value, by, seqno) = read_through(port, "k1", Some(60_000), None).await.unwrap();
            assert_eq!(value.as_deref(), Some(&b"v"[..]), "through {port}");
            assert_eq!(by.as_deref(), Some("replica"), "through {port}");
            assert!(
                seqno.is_some_and(|s| s >= first),
                "through {port}: {seqno:?}"
            );
        }
        let (value, by, seqno) = read_through(ports[1], "k1", None, None).await.unwrap();
        assert_eq!(value.as_deref(), Some(&b"v"[..]));
        assert_eq!((by, seqno), (None, None), "no header, no replica");
        // Read-your-writes: a write, then a read through b with its seqno sees it, from
        // the replica once it has applied it (or the owner, if the wait ran out).
        let second = put_in(ports[1], "r", "k2").await;
        let (value, _, seqno) = read_through(ports[1], "k2", Some(60_000), Some(second))
            .await
            .unwrap();
        assert_eq!(value.as_deref(), Some(&b"v"[..]));
        assert!(seqno.is_some_and(|s| s >= second), "{seqno:?}");
    });
}

/// cli692 on #2276: a replica whose forwarded calls' lane is full refuses a read with
/// `Overloaded`, which sends it on to the owner, as a replica that's behind does, rather
/// than failing it.
#[test]
fn a_replica_with_its_lane_full_leaves_the_read_to_the_owner() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    let a = dirs[0].clone();
    let max = crate::serve::server_tests::limits().max_concurrent;
    struct LetGo(PathBuf);
    impl Drop for LetGo {
        fn drop(&mut self) {
            super::super::HOLD_FORWARDS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .retain(|d| *d != self.0);
        }
    }
    let held_on_a = || {
        super::super::HELD_FORWARDS
            .lock()
            .unwrap()
            .iter()
            .filter(|d| **d == a)
            .count()
    };
    rt.block_on(async {
        eventually("a's copy to serve the read first", async || {
            read_through(ports[1], "k1", Some(60_000), None)
                .await
                .is_ok_and(|(_, by, _)| by.as_deref() == Some("replica"))
        })
        .await;
        super::super::HOLD_FORWARDS.lock().unwrap().push(a.clone());
        let let_go = LetGo(a.clone());
        let c = client(ports[0]).await;
        let held: Vec<_> = (0..max)
            .map(|_| {
                let mut c = c.clone();
                tokio::spawn(async move {
                    c.forward(crate::serve::proto::ForwardRequest {
                        partition: "p3".into(),
                        ..Default::default()
                    })
                    .await
                })
            })
            .collect();
        eventually("a's clients' lane to be full", async || held_on_a() == max).await;
        let (value, by, _) = tokio::time::timeout(
            Duration::from_secs(5),
            read_through(ports[1], "k1", Some(60_000), None),
        )
        .await
        .expect("the read answers within 5 s")
        .unwrap();
        assert_eq!(value.as_deref(), Some(&b"v"[..]));
        assert_eq!(
            by.as_deref(),
            Some("owner"),
            "the replica's refusal falls back"
        );
        drop(let_go);
        for h in held {
            let _ = tokio::time::timeout(Duration::from_secs(5), h)
                .await
                .expect("a forward let go answers within 5 s")
                .unwrap();
        }
    });
}

/// A replica that isn't fresh (its owner has no change feed, so it never follows) leaves a
/// bounded read to the owner, which says so; the next read skips it for its back-off.
#[test]
fn a_replica_that_isnt_fresh_leaves_the_read_to_the_owner() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, stops, dbs) = feedless_p3(&rt);
    rt.block_on(async {
        table_on_p3(&ports).await;
        let first = put_in(ports[1], "r", "k1").await;
        set_replicas(ports[0], "p3", &["a"]).await;
        eventually("a's copy of p3 to open", async || {
            copy_of(ports[0], "p3").await.is_some()
        })
        .await;
        for _ in 0..2 {
            let (value, by, seqno) = read_through(ports[1], "k1", Some(60_000), None)
                .await
                .unwrap();
            assert_eq!(value.as_deref(), Some(&b"v"[..]));
            assert_eq!(by.as_deref(), Some("owner"));
            assert!(seqno.is_some_and(|s| s >= first), "{seqno:?}");
        }
    });
    drop(stops);
    for db in dbs {
        let _ = db.close();
    }
}

/// A read across partitions can't take one partition's read-your-writes seqno (D328 §3).
#[test]
fn a_read_across_partitions_with_a_seqno_is_refused() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let mut req = tonic::Request::new(crate::serve::proto::MultiGetRequest {
            table: "r".into(),
            keys: vec![b"a".to_vec().into(), b"z".to_vec().into()],
            ..Default::default()
        });
        req.metadata_mut().insert(
            crate::serve::replica::READ_REPLICA_MAX_LAG_MS,
            "1000".parse().unwrap(),
        );
        req.metadata_mut().insert(
            crate::serve::replica::MIN_PRIMARY_SEQNO,
            "1".parse().unwrap(),
        );
        let e = data(ports[1]).await.multi_get(req).await.unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument, "{e:?}");
    });
}

/// simp724's M1 on #1989: an idle owner's heartbeats name the same durable frontier, and
/// each keeps its copy fresh. After 3 s with no writes, a read allowing 1.5 s is still the
/// replica's.
#[test]
fn an_idle_owners_replica_stays_fresh() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        let (value, by, _) = read_through(ports[1], "k1", Some(1500), None)
            .await
            .unwrap();
        assert_eq!(value.as_deref(), Some(&b"v"[..]));
        assert_eq!(by.as_deref(), Some("replica"));
    });
}

/// The map as node `port` has it: P's node, epoch, history epoch and replicas.
async fn placed(port: u16, p: &str) -> (String, u64, u64, Vec<String>) {
    let m = client(port)
        .await
        .get_map(GetMapRequest {})
        .await
        .unwrap()
        .into_inner();
    let q = m.partitions.into_iter().find(|q| q.id == p).unwrap();
    (q.node, q.epoch, q.history_epoch, q.replicas)
}

/// D328 PR 3: a planned promotion. With p3 closed on its owner c (which releases its
/// lease), `phdb cluster promote p3 --to a` makes a's replica the owner at the next epoch
/// with a new history: the rows c had are there, writes land on a, and nothing is lost.
#[test]
fn a_planned_promotion_makes_the_replica_the_owner() {
    use crate::serve::proto::PartitionRequest;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let last = put_in(ports[1], "r", "k2").await;
        eventually("a's copy to apply k2", async || {
            copy_of(ports[0], "p3")
                .await
                .is_some_and(|lp| lp.replica_applied_seqno >= last)
        })
        .await;
        let req = || PartitionRequest {
            partition: "p3".into(),
            ..Default::default()
        };
        client(ports[2]).await.fence(req()).await.unwrap();
        client(ports[2]).await.close(req()).await.unwrap();
        let r = within(super::super::promote::promote(
            &args_at(ports[0]),
            "p3",
            "a",
            false,
            false,
            None,
        ))
        .await
        .unwrap();
        assert_eq!(r.document["epoch"], 2, "{:?}", r.document);
        assert_eq!(r.document["lost_commits"], 0, "{:?}", r.document);
        // A closed owner streams nothing, so the count is a lower bound (#2162 item 4).
        assert!(
            r.document["lost_commits_counted"]
                .as_str()
                .is_some_and(|s| s.starts_with("a lower bound: the owner was closed")),
            "{:?}",
            r.document
        );
        // The promote waited for a to serve p3 (#2035): a read on a at once, no retry.
        let (value, _, _) = read_through(ports[1], "k2", None, None).await.unwrap();
        assert_eq!(value.as_deref(), Some(&b"v"[..]));
        let (node, epoch, history, replicas) = placed(ports[1], "p3").await;
        assert_eq!((node.as_str(), epoch, history), ("a", 2, 2));
        assert!(replicas.is_empty(), "{replicas:?}");
        // The rows the owner had, and a write after it, on a.
        let after = put_after_move(ports[1], "r", "k3").await;
        assert!(after > 0);
        for row in ["k1", "k2", "k3"] {
            let (value, _, _) = read_through(ports[1], row, None, None).await.unwrap();
            assert_eq!(value.as_deref(), Some(&b"v"[..]), "{row}");
        }
        // Run again: done.
        let again = within(super::super::promote::promote(
            &args_at(ports[0]),
            "p3",
            "a",
            false,
            false,
            None,
        ))
        .await
        .unwrap();
        assert!(again.document.contains_key("done"), "{:?}", again.document);
    });
}

/// #2162 item 4: with the owner fenced (not closed) it still streams, so the promote waits
/// for the copy to hear it after the fence. A write just before the fence, which the copy
/// may not have had when the promote began, is applied, and the loss is counted exactly.
/// The write is `Buffered` (feed1248's S1 on #2184): the owner's feed reports it durable
/// only at its background sync, which the fence waits for, so its durable frontier is
/// final once the fence answers.
#[test]
fn a_planned_promotion_from_a_fenced_owner_counts_the_loss_exactly() {
    use crate::serve::proto::{Durability, MutateRequest, PartitionRequest};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, _stops, dbs) = following(&rt);
    rt.block_on(async {
        let mut w = put_row("k2", "v");
        w.row.as_mut().unwrap().table = "r".into();
        data(ports[1])
            .await
            .mutate(MutateRequest {
                replication: 0,
                writes: Some(w),
                durability: Durability::Buffered as i32,
            })
            .await
            .unwrap();
        let req = PartitionRequest {
            partition: "p3".into(),
            ..Default::default()
        };
        client(ports[2]).await.fence(req).await.unwrap();
        // c's p3 (`dbs[2]`): nothing it answered is still held from its feed.
        let (frontier, visible) = (dbs[2].replication_frontier(), dbs[2].visible_seqno());
        assert!(frontier >= visible, "{frontier} < {visible}");
        let r = within(super::super::promote::promote(
            &args_at(ports[0]),
            "p3",
            "a",
            false,
            false,
            None,
        ))
        .await
        .unwrap();
        assert!(
            r.document["lost_commits_counted"]
                .as_str()
                .is_some_and(|s| s.starts_with("exact")),
            "{:?}",
            r.document
        );
        assert_eq!(r.document["lost_commits"], 0, "{:?}", r.document);
        let (value, _, _) = read_through(ports[1], "k2", None, None).await.unwrap();
        assert_eq!(value.as_deref(), Some(&b"v"[..]));
    });
}

/// A promotion to a node that holds no replica of the partition is refused, and so is one
/// whose owner still serves it.
#[test]
fn a_promotion_needs_a_replica_and_an_owner_that_stopped_serving() {
    use crate::serve::proto::PartitionRequest;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let e = within(super::super::promote::promote(
            &args_at(ports[0]),
            "p3",
            "a",
            false,
            false,
            None,
        ))
        .await
        .err()
        .expect("the owner still serves p3");
        assert!(
            e.message().contains("isn't fenced or closed"),
            "{}",
            e.message()
        );
        // `--old-unreachable` with the owner serving is refused for that, whoever the
        // target is.
        let e = within(super::super::promote::promote(
            &args_at(ports[0]),
            "p3",
            "b",
            true,
            false,
            None,
        ))
        .await
        .err()
        .expect("the owner answers and serves p3");
        assert!(
            e.message().contains("answers and serves"),
            "{}",
            e.message()
        );
        // The owner fenced, so only the target stands in the way (#2271: the refusal above
        // comes before the copy is looked for, and either message was accepted, so the
        // rule for a node with no copy never ran).
        client(ports[2])
            .await
            .fence(PartitionRequest {
                partition: "p3".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let e = within(super::super::promote::promote(
            &args_at(ports[0]),
            "p3",
            "b",
            false,
            false,
            None,
        ))
        .await
        .err()
        .expect("b holds no replica of p3");
        assert!(e.message().contains("no copy"), "{}", e.message());
    });
}

/// `--old-unreachable`: c, p3's owner, stops (real 1.5 s leases here). The promotion goes
/// ahead, reports the loss as unknown, and a serves p3 once c's lease has run out.
#[test]
fn a_promotion_with_the_owner_unreachable_reports_the_loss_as_unknown() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    // c on a runtime of its own, to stop with it.
    let owner = node_runtime();
    let dirs = [test_dir(), test_dir(), test_dir()];
    let (mut stops, ports) = three_leased_on([&rt, &rt, &owner], &dirs);
    rt.block_on(async {
        table_on_p3(&ports).await;
        let first = put_after_move(ports[1], "r", "k1").await;
        set_replicas(ports[0], "p3", &["a"]).await;
        eventually("a's copy to apply k1", async || {
            copy_of(ports[0], "p3")
                .await
                .is_some_and(|lp| lp.replica_applied_seqno >= first)
        })
        .await;
    });
    // c stops as a process does: its server, then every task it had, which ends the
    // `Follow` stream a's copy holds on it (#2308).
    let _ = stops.remove(2).send(());
    owner.shutdown_background();
    rt.block_on(stopped(ports[2]));
    // A stopped process renews nothing, and c's lease task went with its runtime: the
    // promote waits out the others' grants to it, which a renewing owner would keep live
    // (#2152).
    rt.block_on(async {
        let r = within(super::super::promote::promote(
            &args_at(ports[0]),
            "p3",
            "a",
            true,
            false,
            None,
        ))
        .await
        .unwrap();
        assert!(
            r.document["lost_commits"]
                .as_str()
                .is_some_and(|s| s.starts_with("unknown")),
            "{:?}",
            r.document
        );
        let after = put_after_move(ports[1], "r", "k2").await;
        assert!(after > 0);
        let (value, _, _) = read_through(ports[1], "k1", None, None).await.unwrap();
        assert_eq!(value.as_deref(), Some(&b"v"[..]));
    });
}

/// S4 (D328 PR 3): a move of p3 onto a, which holds p3's replica, takes a out of p3's
/// replicas and closes its copy first, then moves p3 there as any move does: its rows and
/// history come along, and the copy's file went aside.
#[test]
fn a_move_onto_a_replicas_node_takes_it_out_of_the_replicas_first() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let (_, _, history_before, _) = placed(ports[1], "p3").await;
        within(super::super::moving::run(
            &args_at(ports[0]),
            "p3",
            "a",
            true,
            None,
        ))
        .await
        .unwrap();
        let (node, epoch, history, replicas) = placed(ports[1], "p3").await;
        assert_eq!((node.as_str(), epoch), ("a", 2));
        assert_eq!(history, history_before, "a move keeps p3's history");
        assert!(replicas.is_empty(), "{replicas:?}");
        let after = put_after_move(ports[1], "r", "k2").await;
        assert!(after > 0);
        let (value, _, _) = read_through(ports[1], "k1", None, None).await.unwrap();
        assert_eq!(value.as_deref(), Some(&b"v"[..]));
    });
}

/// A promotion that stopped after its stamp, before its map (a crash there): a's file is
/// at the next epoch, a primary, out of p3's replicas, and the map still gives p3 to c.
/// Run again, it finishes: no second stamp, and the map gives a the partition.
#[test]
fn a_promotion_stopped_after_its_stamp_finishes_when_run_again() {
    use crate::serve::proto::PartitionRequest;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let req = || PartitionRequest {
            partition: "p3".into(),
            ..Default::default()
        };
        client(ports[2]).await.fence(req()).await.unwrap();
        client(ports[2]).await.close(req()).await.unwrap();
        let args = args_at(ports[0]);
        super::super::promote::STOP_AFTER_STAMP
            .lock()
            .unwrap()
            .push(args.node.clone());
        let e = within(super::super::promote::promote(
            &args, "p3", "a", false, false, None,
        ))
        .await
        .err()
        .expect("stopped");
        assert!(
            e.message().contains("after the promote's stamp"),
            "{}",
            e.message()
        );
        let (node, epoch, _, replicas) = placed(ports[1], "p3").await;
        assert_eq!((node.as_str(), epoch), ("c", 1), "the map didn't move");
        assert!(replicas.is_empty(), "{replicas:?}");
        let r = within(super::super::promote::promote(
            &args, "p3", "a", false, false, None,
        ))
        .await
        .unwrap();
        assert_eq!(r.document["epoch"], 2, "{:?}", r.document);
        let (node, epoch, history, _) = placed(ports[1], "p3").await;
        assert_eq!((node.as_str(), epoch, history), ("a", 2, 2));
        // The promote waited for a to serve p3 (#2035): read at once, no retry.
        let (value, _, _) = read_through(ports[1], "k1", None, None).await.unwrap();
        assert_eq!(value.as_deref(), Some(&b"v"[..]));
    });
}

/// #2156: a promotion that stopped between the copy's promote and its identity (a crash
/// there) leaves a primary at the copy's bootstrap epoch, with the promote's intent beside
/// it. Without that intent the file is refused, as one the map moved past; with it, the
/// rerun writes the identity and finishes.
#[test]
fn a_promotion_stopped_between_its_promote_and_its_identity_finishes_when_run_again() {
    use crate::serve::proto::PartitionRequest;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let req = || PartitionRequest {
            partition: "p3".into(),
            ..Default::default()
        };
        client(ports[2]).await.fence(req()).await.unwrap();
        client(ports[2]).await.close(req()).await.unwrap();
        let args = args_at(ports[0]);
        super::super::stamp::STOP_AFTER_PROMOTE
            .lock()
            .unwrap()
            .push(dirs[0].clone());
        let e = within(super::super::promote::promote(
            &args, "p3", "a", false, false, None,
        ))
        .await
        .err()
        .expect("stopped");
        assert!(
            e.message()
                .contains("between the copy's promote and its identity"),
            "{}",
            e.message()
        );
        let (node, epoch, _, _) = placed(ports[1], "p3").await;
        assert_eq!((node.as_str(), epoch), ("c", 1), "the map didn't move");
        let intent = super::super::stamp::promote_intent(&dirs[0], "p3");
        assert!(intent.exists(), "{}", intent.display());
        // Without its intent, the primary at the bootstrap epoch is refused.
        let aside = intent.with_extension("aside");
        std::fs::rename(&intent, &aside).unwrap();
        let e = within(super::super::promote::promote(
            &args, "p3", "a", false, false, None,
        ))
        .await
        .err()
        .expect("refused");
        assert!(e.message().contains("already a primary"), "{}", e.message());
        std::fs::rename(&aside, &intent).unwrap();
        let r = within(super::super::promote::promote(
            &args, "p3", "a", false, false, None,
        ))
        .await
        .unwrap();
        assert_eq!(r.document["epoch"], 2, "{:?}", r.document);
        let (node, epoch, history, _) = placed(ports[1], "p3").await;
        assert_eq!((node.as_str(), epoch, history), ("a", 2, 2));
        assert!(!intent.exists(), "the intent is removed once done");
        let (value, _, _) = read_through(ports[1], "k1", None, None).await.unwrap();
        assert_eq!(value.as_deref(), Some(&b"v"[..]));
    });
}

/// simp724's M1 on #2007: a promote that stopped after its stamp doesn't overwrite a map
/// someone changed since. Here a set-map put a back in p3's replicas: the rerun refuses,
/// says what it found, and the map stays as that set-map left it.
#[test]
fn a_promotion_doesnt_overwrite_a_map_changed_since_its_stamp() {
    use crate::serve::proto::PartitionRequest;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let req = || PartitionRequest {
            partition: "p3".into(),
            ..Default::default()
        };
        client(ports[2]).await.fence(req()).await.unwrap();
        client(ports[2]).await.close(req()).await.unwrap();
        let args = args_at(ports[0]);
        super::super::promote::STOP_AFTER_STAMP
            .lock()
            .unwrap()
            .push(args.node.clone());
        let e = within(super::super::promote::promote(
            &args, "p3", "a", false, false, None,
        ))
        .await
        .err()
        .expect("stopped");
        assert!(
            e.message().contains("after the promote's stamp"),
            "{}",
            e.message()
        );
        set_replicas(ports[0], "p3", &["a"]).await;
        let e = within(super::super::promote::promote(
            &args, "p3", "a", false, false, None,
        ))
        .await
        .err()
        .expect("the map changed");
        assert!(e.message().contains("the map changed"), "{}", e.message());
        let (node, epoch, _, replicas) = placed(ports[1], "p3").await;
        assert_eq!((node.as_str(), epoch), ("c", 1));
        assert_eq!(replicas, vec!["a".to_owned()]);
    });
}

/// simp724's M1 on #2007, the rerun's side: a promote stopped after its stamp, then a
/// set-map moved p3's epoch on (p3 still on c). The rerun reads the new epoch, so a's file
/// looks like an unstamped copy at it; the stamp refuses a file that's already a primary, and
/// the map stays as the set-map left it.
#[test]
fn a_promotion_rerun_refuses_once_the_map_moved_past_its_stamp() {
    use crate::serve::proto::PartitionRequest;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let req = || PartitionRequest {
            partition: "p3".into(),
            ..Default::default()
        };
        client(ports[2]).await.fence(req()).await.unwrap();
        client(ports[2]).await.close(req()).await.unwrap();
        let args = args_at(ports[0]);
        super::super::promote::STOP_AFTER_STAMP
            .lock()
            .unwrap()
            .push(args.node.clone());
        let e = within(super::super::promote::promote(
            &args, "p3", "a", false, false, None,
        ))
        .await
        .err()
        .expect("stopped");
        assert!(
            e.message().contains("after the promote's stamp"),
            "{}",
            e.message()
        );
        // A set-map: p3's epoch 1 -> 2, still on c.
        let mut m = client(ports[0])
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        let expected = m.map_version;
        m.map_version += 1;
        for q in m.partitions.iter_mut().filter(|q| q.id == "p3") {
            q.epoch += 1;
        }
        client(ports[0])
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: expected,
                map: Some(m),
                copies: Vec::new(),
            })
            .await
            .unwrap();
        eventually("a to hold p3 at epoch 2 in its map", async || {
            placed(ports[1], "p3").await.1 == 2
        })
        .await;
        let e = within(super::super::promote::promote(
            &args, "p3", "a", false, false, None,
        ))
        .await
        .err()
        .expect("a's file is already a primary");
        assert!(e.message().contains("already a primary"), "{}", e.message());
        let (node, epoch, _, replicas) = placed(ports[1], "p3").await;
        assert_eq!((node.as_str(), epoch), ("c", 2), "the set-map's map stays");
        assert!(replicas.is_empty(), "{replicas:?}");
    });
}

/// #2035: a promote returns only once the promoted node serves the partition, as a move
/// does. a's open of p3 is held for a second (the seam): the promote is still waiting when
/// the hold is let go, and a read on a right after it returns needs no retry.
#[test]
fn a_promotion_returns_once_the_new_owner_serves() {
    use crate::serve::proto::PartitionRequest;
    use std::sync::atomic::{AtomicBool, Ordering};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    let released = std::sync::Arc::new(AtomicBool::new(false));
    rt.block_on(async {
        let req = || PartitionRequest {
            partition: "p3".into(),
            ..Default::default()
        };
        client(ports[2]).await.fence(req()).await.unwrap();
        client(ports[2]).await.close(req()).await.unwrap();
        let (release, wait) = std::sync::mpsc::channel::<()>();
        super::super::open::HOLD_OPEN
            .lock()
            .unwrap()
            .push((dirs[0].clone(), wait));
        let flag = released.clone();
        let holder = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(1));
            flag.store(true, Ordering::SeqCst);
            let _ = release.send(());
        });
        let r = within(super::super::promote::promote(
            &args_at(ports[0]),
            "p3",
            "a",
            false,
            false,
            None,
        ))
        .await
        .unwrap();
        assert!(
            released.load(Ordering::SeqCst),
            "the promote returned while a's open of p3 was held: {:?}",
            r.document
        );
        holder.join().unwrap();
        let (value, _, _) = read_through(ports[0], "k1", None, None).await.unwrap();
        assert_eq!(value.as_deref(), Some(&b"v"[..]));
    });
}

/// #2035: with `--timeout`, a promote whose node doesn't serve in time gives up, says what
/// it waited for, and leaves the map giving that node the partition (as a move's wait does).
#[test]
fn a_promotion_gives_up_waiting_at_its_timeout() {
    use crate::serve::proto::PartitionRequest;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let req = || PartitionRequest {
            partition: "p3".into(),
            ..Default::default()
        };
        client(ports[2]).await.fence(req()).await.unwrap();
        client(ports[2]).await.close(req()).await.unwrap();
        let (release, wait) = std::sync::mpsc::channel::<()>();
        super::super::open::HOLD_OPEN
            .lock()
            .unwrap()
            .push((dirs[0].clone(), wait));
        let e = within(super::super::promote::promote(
            &args_at(ports[0]),
            "p3",
            "a",
            false,
            false,
            Some(Duration::from_secs(1)),
        ))
        .await
        .err()
        .expect("a's open of p3 is held past the timeout");
        assert!(
            e.message()
                .contains("gave up waiting for node \"a\" to serve p3 at epoch 2"),
            "{}",
            e.message()
        );
        let (node, epoch, _, _) = placed(ports[1], "p3").await;
        assert_eq!((node.as_str(), epoch), ("a", 2), "the map gives a p3");
        drop(release);
        eventually("a to serve p3 once the hold is let go", async || {
            read_through(ports[0], "k1", None, None)
                .await
                .is_ok_and(|(value, _, _)| value.as_deref() == Some(&b"v"[..]))
        })
        .await;
    });
}

/// The pages the `BEHIND_AFTER_PAGES` seam still lets the replica copy under `dir` read.
fn behind_pages_left(dir: &Path) -> Option<usize> {
    crate::serve::service::BEHIND_AFTER_PAGES
        .lock()
        .unwrap()
        .iter()
        .find(|(d, _)| d == dir)
        .map(|(_, left)| *left)
}

/// Every row of a scan of `r` through node `port`, with the staleness bound, a page at most
/// `page_bytes`: the rows' keys in order, and each page's `served_seqno`.
async fn scan_through(port: u16, max_lag_ms: u64, page_bytes: u64) -> (Vec<Vec<u8>>, Vec<u64>) {
    let mut req = tonic::Request::new(crate::serve::proto::ScanRequest {
        table: "r".into(),
        page_bytes,
        ..Default::default()
    });
    req.metadata_mut().insert(
        crate::serve::replica::READ_REPLICA_MAX_LAG_MS,
        max_lag_ms.to_string().parse().unwrap(),
    );
    let mut stream = data(port).await.scan(req).await.unwrap().into_inner();
    let (mut keys, mut served) = (Vec::new(), Vec::new());
    while let Some(page) = stream.message().await.unwrap() {
        served.push(page.served_seqno);
        for row in page.rows {
            if keys.last() != Some(&row.key.to_vec()) {
                keys.push(row.key.to_vec());
            }
        }
    }
    (keys, served)
}

/// D328 PR 2b: a scan sent with the bound reads p3's pages from its replica, each page
/// with the seqno it was read at; and when the replica falls behind partway (the seam),
/// the rest of p3 comes from the owner, from the last page's position: every row once, in
/// order.
#[test]
fn a_bounded_scan_reads_a_replica_and_goes_on_at_the_owner_if_it_falls_behind() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let mut last = 0;
        for i in 0..40 {
            last = put_in(ports[1], "r", &format!("k{i:03}")).await;
        }
        eventually("a's copy to apply the rows", async || {
            copy_of(ports[0], "p3")
                .await
                .is_some_and(|lp| lp.replica_applied_seqno >= last)
        })
        .await;
        let want: Vec<Vec<u8>> = (0..40).map(|i| format!("k{i:03}").into_bytes()).collect();
        // k1 from `following` sorts first.
        let want = std::iter::once(b"k1".to_vec())
            .chain(want)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let (keys, served) = scan_through(ports[1], 60_000, 256).await;
        assert_eq!(keys, want);
        assert!(served.iter().any(|&s| s >= last), "{served:?}");
        // The replica falls behind after 2 pages: the rest is the owner's.
        crate::serve::service::BEHIND_AFTER_PAGES
            .lock()
            .unwrap()
            .push((dirs[0].clone(), 2));
        let (keys, served) = scan_through(ports[1], 60_000, 256).await;
        assert_eq!(keys, want, "every row once, in order");
        // The source did change: the replica read its two pages (the seam's count ran
        // out), and the scan had more. Without this, a scan the owner served alone would
        // pass (#2306).
        assert_eq!(behind_pages_left(&dirs[0]), Some(0));
        assert!(served.len() > 2, "{served:?}");
    });
    crate::serve::service::BEHIND_AFTER_PAGES
        .lock()
        .unwrap()
        .retain(|(d, _)| *d != dirs[0]);
}

/// D328 PR 2b: with p3's owner (c) stopped, reads that allow staleness still answer from
/// p3's replica on a (fresh within the bound for a while yet): a multi-get's part, a scan's
/// pages and a get. The same multi-get without the header can't be served.
#[test]
fn bounded_reads_answer_from_the_replica_while_the_owner_is_down() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    // c on a runtime of its own, to stop with it.
    let owner = node_runtime();
    let (_dirs, ports, mut stops, _dbs) = following_on(&rt, &owner);
    // Fresh first (a bounded read is the replica's), then the owner goes.
    rt.block_on(eventually("a's copy to be fresh", async || {
        read_through(ports[1], "k1", Some(60_000), None)
            .await
            .is_ok_and(|(_, by, _)| by.as_deref() == Some("replica"))
    }));
    // c stops as a process does: its server, then every task it had, which ends the
    // `Follow` stream a's copy holds on it (#2308).
    let _ = stops.remove(2).send(());
    owner.shutdown_background();
    rt.block_on(stopped(ports[2]));
    rt.block_on(async {
        let multi_get = |bound: bool| {
            let mut req = tonic::Request::new(crate::serve::proto::MultiGetRequest {
                table: "r".into(),
                keys: vec![b"k1".to_vec().into()],
                ..Default::default()
            });
            if bound {
                req.metadata_mut().insert(
                    crate::serve::replica::READ_REPLICA_MAX_LAG_MS,
                    "60000".parse().unwrap(),
                );
            }
            req
        };
        let got = data(ports[1])
            .await
            .multi_get(multi_get(true))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(got.rows.len(), 1, "{got:?}");
        let (keys, _) = scan_through(ports[1], 60_000, 4096).await;
        assert_eq!(keys, vec![b"k1".to_vec()]);
        let (value, by, _) = read_through(ports[1], "k1", Some(60_000), None)
            .await
            .unwrap();
        assert_eq!(
            (value.as_deref(), by.as_deref()),
            (Some(&b"v"[..]), Some("replica"))
        );
        assert!(
            data(ports[1])
                .await
                .multi_get(multi_get(false))
                .await
                .is_err(),
            "without the header it's the stopped owner's"
        );
    });
}

/// simp724's S1 on #2001: a scan never goes back in time across a source change. a and b
/// both hold p3's replica; b's copy stops applying (a seam: still fresh within the read's
/// bound), and rows written then are a's only. a falls behind
/// after 2 pages (the seam): b's first page would be older than what a sent, so b is left
/// too, and the owner finishes. Every row once, in order, and no page older than one before.
#[test]
fn a_scan_never_goes_back_in_time_across_a_source_change() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        set_replicas(ports[0], "p3", &["a", "b"]).await;
        let first = put_in(ports[2], "r", "k0").await;
        eventually("b's copy to apply k0", async || {
            copy_of(ports[1], "p3")
                .await
                .is_some_and(|lp| lp.replica_applied_seqno >= first)
        })
        .await;
        // Fresh first: an idle owner's heartbeats name the frontier b has applied through.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        // b's copy applies nothing from here: rows after it are a's (and c's) only.
        crate::serve::replica::HOLD_APPLIES
            .lock()
            .unwrap()
            .push(dirs[1].clone());
        let mut last = 0;
        for i in 0..40 {
            last = put_in(ports[2], "r", &format!("k{i:03}")).await;
        }
        eventually("a's copy to apply the rows", async || {
            copy_of(ports[0], "p3")
                .await
                .is_some_and(|lp| lp.replica_applied_seqno >= last)
        })
        .await;
        crate::serve::service::BEHIND_AFTER_PAGES
            .lock()
            .unwrap()
            .push((dirs[0].clone(), 2));
        let (keys, served) = scan_through(ports[2], 60_000, 256).await;
        let want: std::collections::BTreeSet<Vec<u8>> = std::iter::once(b"k0".to_vec())
            .chain(std::iter::once(b"k1".to_vec()))
            .chain((0..40).map(|i| format!("k{i:03}").into_bytes()))
            .collect();
        assert_eq!(keys, want.into_iter().collect::<Vec<_>>());
        assert!(
            served.windows(2).all(|w| w[0] <= w[1] || w[1] == 0),
            "a page older than one before it: {served:?}"
        );
        // The source did change: a read its two pages, and the scan had more (#2306).
        assert_eq!(behind_pages_left(&dirs[0]), Some(0));
        assert!(served.len() > 2, "{served:?}");
    });
    crate::serve::replica::HOLD_APPLIES
        .lock()
        .unwrap()
        .retain(|d| *d != dirs[1]);
    crate::serve::service::BEHIND_AFTER_PAGES
        .lock()
        .unwrap()
        .retain(|(d, _)| *d != dirs[0]);
}

/// D331 (cli692's M2): a range move's hand-over raises its source's epoch on the same node
/// and keeps its history, so the source's replica copy keeps following it, with no second
/// bootstrap. Each step through the writer's `SetMap`, which checks it as a change.
#[test]
fn a_hand_over_keeps_the_sources_replica_following_without_a_bootstrap() {
    use crate::serve::proto::{MoveKind, MovePhase, RangeMove, SplitKey, split_key};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    assert_eq!(bootstraps_in(&dirs[0]), 1, "the first bootstrap");
    let key = |s: &str| SplitKey {
        key: Some(split_key::Key::Text(s.into())),
    };
    rt.block_on(async {
        let a = ports[0];
        // `r`'s range from "m" on, from p3 (c's) to p2 (b's).
        step(a, &|m, _| {
            m.moves.push(RangeMove {
                id: "mv1".into(),
                kind: MoveKind::Range as i32,
                table: "r".into(),
                start: Some(key("m")),
                end: None,
                from: "p3".into(),
                to: "p2".into(),
                phase: MovePhase::Copying as i32,
                ..Default::default()
            });
        })
        .await;
        for phase in [MovePhase::CatchingUp, MovePhase::HandingOver] {
            step(a, &|m, _| m.moves[0].phase = phase as i32).await;
        }
        step(a, &|m, version| {
            let t = m.tables.iter_mut().find(|t| t.name == "r").unwrap();
            *t = super::super::map::handed_over(t, b"m", None, "p2");
            let p3 = m.partitions.iter_mut().find(|p| p.id == "p3").unwrap();
            p3.epoch += 1;
            m.moves[0].phase = MovePhase::HandedOver as i32;
            m.moves[0].handed_over_term = m.writer_term;
            m.moves[0].handed_over_version = version;
        })
        .await;
        // p3 is at its new epoch on c, its history kept, and takes writes again.
        let after = put_after_move(a, "r", "k2").await;
        eventually_within(
            Duration::from_secs(30),
            "a's replica of p3 to follow c past a write at its new epoch",
            async || {
                copy_of(a, "p3").await.is_some_and(|lp| {
                    lp.replica_state() == ReplicaState::Following
                        && lp.replica_of == "c"
                        && lp.replica_applied_seqno >= after
                })
            },
        )
        .await;
        let m = client(a)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        let p3 = m.partitions.iter().find(|p| p.id == "p3").unwrap();
        assert!(
            p3.epoch > p3.history_epoch,
            "{p3:?}: history kept across the raise"
        );
    });
    assert_eq!(
        bootstraps_in(&dirs[0]),
        1,
        "it went on following: no bootstrap since"
    );
}

/// Sets the writer's map, changed by `f` (given the new version), retried while a node
/// is still taking its peers' maps.
async fn step(a: u16, f: &dyn Fn(&mut ClusterMap, u64)) {
    let mut last = None;
    for _ in 0..100 {
        let mut m = client(a)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        let expected = m.map_version;
        m.map_version += 1;
        f(&mut m, expected + 1);
        match client(a)
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: expected,
                map: Some(m),
                copies: Vec::new(),
            })
            .await
        {
            Ok(_) => return,
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("set the map: {last:?}");
}

/// D331 PR 3 (simp724's S4, cli692's M1): a move's rows reach the replica copies of both its
/// sides through their followers. A copy of the source gets its moved-away row (and keeps
/// the range's span from the map until it does), and a copy of the target its serving row,
/// which it serves the range from.
#[test]
fn a_moves_rows_reach_the_copies_of_both_its_sides() {
    use crate::serve::proto::{MoveKind, MovePhase, RangeMove, SplitKey, split_key};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    let key = |s: &str| SplitKey {
        key: Some(split_key::Key::Text(s.into())),
    };
    let rows_in = |dir: &Path| {
        crate::serve::replica::ARMED
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .rev()
            .find(|(p, _, _)| p.starts_with(dir))
            .map(|(_, moved, serving)| (*moved, *serving))
    };
    rt.block_on(async {
        let (a, c) = (ports[0], ports[2]);
        // c holds a copy of p2 (b's): the target's.
        set_replicas(a, "p2", &["c"]).await;
        eventually_within(
            Duration::from_secs(30),
            "c's replica of p2 to follow b",
            async || {
                copy_of(c, "p2")
                    .await
                    .is_some_and(|lp| lp.replica_state() == ReplicaState::Following)
            },
        )
        .await;
        // `r` from "m" on, from p3 (c's; a holds its copy) to p2.
        step(a, &|m, _| {
            m.moves.push(RangeMove {
                id: "mv1".into(),
                kind: MoveKind::Range as i32,
                table: "r".into(),
                start: Some(key("m")),
                end: None,
                from: "p3".into(),
                to: "p2".into(),
                phase: MovePhase::Copying as i32,
                ..Default::default()
            });
        })
        .await;
        for phase in [MovePhase::CatchingUp, MovePhase::HandingOver] {
            step(a, &|m, _| m.moves[0].phase = phase as i32).await;
        }
        step(a, &|m, version| {
            let t = m.tables.iter_mut().find(|t| t.name == "r").unwrap();
            *t = super::super::map::handed_over(t, b"m", None, "p2");
            let p3 = m.partitions.iter_mut().find(|p| p.id == "p3").unwrap();
            p3.epoch += 1;
            m.moves[0].phase = MovePhase::HandedOver as i32;
            m.moves[0].handed_over_term = m.writer_term;
            m.moves[0].handed_over_version = version;
        })
        .await;
        step(a, &|m, _| m.moves[0].phase = MovePhase::Cleaning as i32).await;
        step(a, &|m, _| m.moves.clear()).await;
        // Writes on both owners move their copies' followers past the rows.
        put_after_move(a, "r", "k2").await;
        put_after_move(a, "r", "zz").await;
        eventually_within(
            Duration::from_secs(30),
            "a's copy of p3 to hold the moved-away row, c's of p2 the serving row",
            async || {
                rows_in(&dirs[0]).is_some_and(|(moved, _)| moved == 1)
                    && rows_in(&dirs[2]).is_some_and(|(_, serving)| serving == 1)
            },
        )
        .await;
    });
}

/// #2154 (the coordinator's ruling): a target's failover past its move's commit point goes
/// only to a replica copy that provably holds the copied range. A copy of the target reports,
/// in `Status`, what its own progress rows show: the copy done, and the source's seqno the
/// catch-up passed. The target writes those rows in the commits that carry the data, so
/// `target_copy_holds` accepts a copy caught up through the move's `final_seqno`, and
/// refuses one short of it.
#[test]
fn a_targets_copy_reports_its_moves_progress_from_its_own_rows() {
    use crate::serve::proto::{MoveKind, MovePhase, RangeMove, SplitKey, split_key};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, _stops, _dbs) = following(&rt);
    let key = |s: &str| SplitKey {
        key: Some(split_key::Key::Text(s.into())),
    };
    rt.block_on(async {
        let (a, c) = (ports[0], ports[2]);
        // c holds a copy of p2 (b's), the move's target.
        set_replicas(a, "p2", &["c"]).await;
        eventually_within(
            Duration::from_secs(30),
            "c's replica of p2 to follow b",
            async || {
                copy_of(c, "p2")
                    .await
                    .is_some_and(|lp| lp.replica_state() == ReplicaState::Following)
            },
        )
        .await;
        put_after_move(a, "r", "zz").await;
        // `r` from "m" on, from p3 (c's) into p2: copied, then caught up.
        step(a, &|m, _| {
            m.moves.push(RangeMove {
                id: "mv1".into(),
                kind: MoveKind::Range as i32,
                table: "r".into(),
                start: Some(key("m")),
                end: None,
                from: "p3".into(),
                to: "p2".into(),
                phase: MovePhase::Copying as i32,
                ..Default::default()
            });
        })
        .await;
        put_after_move(a, "r", "zy").await;
        // The owner's follower first: b copies and catches up past the write.
        let owner = async || {
            client(ports[1])
                .await
                .status(StatusRequest::default())
                .await
                .unwrap()
                .into_inner()
                .partitions
                .into_iter()
                .find(|lp| {
                    lp.id == "p2" && lp.role() != crate::serve::proto::PartitionRole::Replica
                })
                .and_then(|lp| lp.moves.into_iter().find(|s| s.id == "mv1"))
        };
        eventually_within(
            Duration::from_secs(60),
            "b's follower to copy mv1",
            async || owner().await.is_some_and(|s| s.copy_done),
        )
        .await;
        // A write in the range past the copy: its seqno is past every chunk's snapshot, so the
        // catch-up commits it, with its token row (#2209's linux red: a write the copy's
        // snapshot already held left the catch-up nothing to commit, and its row is stored
        // only with a commit, so the replica's row stayed behind the owner's in-memory count).
        let source = put_after_move(a, "r", "zx").await;
        eventually_within(
            Duration::from_secs(60),
            "b's follower to catch up past the write",
            async || {
                owner()
                    .await
                    .is_some_and(|s| s.copy_done && s.source_applied_seqno >= source)
            },
        )
        .await;
        let shown = async || {
            copy_of(c, "p2")
                .await
                .and_then(|lp| lp.moves.into_iter().find(|s| s.id == "mv1"))
        };
        eventually_within(
            Duration::from_secs(60),
            "c's copy of p2 to show mv1's copy done and caught up past the write",
            async || {
                shown()
                    .await
                    .is_some_and(|s| s.copy_done && s.source_applied_seqno >= source)
            },
        )
        .await;
        let row = copy_of(c, "p2").await.unwrap();
        let mut m = client(a)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        let mv1 = m.moves.iter().position(|r| r.id == "mv1").unwrap();
        m.moves[mv1].phase = MovePhase::HandedOver as i32;
        m.moves[mv1].final_seqno = source;
        assert_eq!(
            super::super::promote::target_copy_holds(&m, "p2", &row),
            Ok(())
        );
        // A final seqno the copy hasn't passed: no.
        m.moves[mv1].final_seqno = shown().await.unwrap().source_applied_seqno + 1_000;
        assert!(super::super::promote::target_copy_holds(&m, "p2", &row).is_err());
        step(a, &|m, _| m.moves.clear()).await;
    });
}

/// Node `port`'s own row for `p` (not a replica copy's), if it reports one.
pub(super) async fn owned_row(port: u16, p: &str) -> Option<LocalPartition> {
    client(port)
        .await
        .status(StatusRequest::default())
        .await
        .unwrap()
        .into_inner()
        .partitions
        .into_iter()
        .find(|lp| lp.id == p && lp.role == PartitionRole::Owner as i32)
}

/// Node `port`'s `/metrics` text, through `Admin.Metrics`.
pub(super) async fn metrics_at(port: u16) -> String {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    crate::serve::proto::admin_client::AdminClient::new(channel)
        .metrics(crate::serve::proto::Empty {})
        .await
        .unwrap()
        .into_inner()
        .text
}

#[test]
fn a_replica_copy_acknowledges_what_it_applied_to_its_owner() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        // A write on c's p3 after the copy follows: the copy applies it and acknowledges it
        // (D335 PR 1), and c's row says so.
        let second = put_in(ports[2], "r", "k2").await;
        eventually_why(
            FOLLOW,
            "c to hold a's acknowledgement of the write",
            async || {
                let owner = owned_row(ports[2], "p3").await;
                let copy = copy_of(ports[0], "p3").await;
                let acked = owner
                    .as_ref()
                    .and_then(|lp| lp.acked_position)
                    .map_or(0, |p| p.seqno);
                let applied = copy
                    .as_ref()
                    .and_then(|lp| lp.replica_applied_position)
                    .map_or(0, |p| p.seqno);
                let healthy = owner.as_ref().map_or(0, |lp| lp.healthy_replicas);
                if healthy == 1 && acked >= second && applied >= second {
                    return Ok(());
                }
                Err(format!(
                    "past {second}: c's acked {acked} with {healthy} healthy; the copy's \
                 position {applied}, {}",
                    copy_why(copy.as_ref())
                ))
            },
        )
        .await;
        // Never past what the copy stored.
        let owner = owned_row(ports[2], "p3").await.unwrap();
        let copy = copy_of(ports[0], "p3").await.unwrap();
        assert!(
            owner.acked_position.unwrap().seqno <= copy.replica_applied_seqno,
            "{owner:?} {copy:?}"
        );
        // /metrics on the owner: the replica's gauge, and the write timed to its ack.
        let text = metrics_at(ports[2]).await;
        assert!(
            text.contains("pigeonhole_cluster_replica_acked_seqno{partition=\"p3\",replica=\"a\"}"),
            "{text}"
        );
        assert!(
            text.contains("pigeonhole_cluster_replica_ack_wait_seconds_count{partition=\"p3\"}"),
            "{text}"
        );
        // The map drops the copy: its stream ends, and nothing counts.
        set_replicas(ports[0], "p3", &[]).await;
        eventually_why(FOLLOW, "c to count no replica of p3", async || {
            let owner = owned_row(ports[2], "p3").await;
            match owner {
                Some(lp) if lp.healthy_replicas == 0 && lp.acked_position.is_none() => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
    });
}

#[test]
fn a_replica_copy_of_an_owner_without_acknowledgements_follows_as_before() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dirs = [test_dir(), test_dir(), test_dir()];
    // c, p3's owner, acts as a build before D335: FollowAcked is UNIMPLEMENTED there.
    super::super::OLD_FOLLOW
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(dirs[2].clone());
    let (_stops, ports, _dbs) = three_nodes_in(&rt, &dirs);
    rt.block_on(async {
        table_on_p3(&ports).await;
        set_replicas(ports[0], "p3", &["a"]).await;
        let first = put_in(ports[1], "r", "k1").await;
        eventually_why(
            FOLLOW,
            "a's replica of p3 to follow c with Follow",
            async || {
                let lp = copy_of(ports[0], "p3").await;
                if lp.as_ref().is_some_and(|lp| {
                    lp.replica_state() == ReplicaState::Following
                        && lp.replica_applied_seqno >= first
                }) {
                    return Ok(());
                }
                Err(format!("past {first}: {}", copy_why(lp.as_ref())))
            },
        )
        .await;
        // It applies, but acknowledges nothing: c counts no replica.
        let owner = owned_row(ports[2], "p3").await.unwrap();
        assert_eq!(
            (owner.healthy_replicas, owner.acked_position),
            (0, None),
            "{owner:?}"
        );
    });
    super::super::OLD_FOLLOW
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|d| *d != dirs[2]);
}

/// Sets `p`'s `replica_acks` to `k` through the writer at `a` (D335 PR 2), retried while a
/// node that just started is still taking its peers' maps. `InvalidArgument` is the map's
/// refusal, answered at once. A raise is D335 PR 3b's first step: the map keeps the old k
/// for failover (`replica_acks_failover`) until the writer takes the second, which the
/// owner's acknowledgements don't wait for (they take the new k at once).
pub(super) async fn set_acks(a: u16, p: &str, k: u32) -> Result<(), tonic::Status> {
    let mut last = None;
    for _ in 0..100 {
        let mut m = client(a)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        let expected = m.map_version;
        m.map_version += 1;
        for q in m.partitions.iter_mut().filter(|q| q.id == p) {
            let old = crate::serve::cluster::map::failover_acks(q);
            q.replica_acks = k;
            if k > old {
                q.replica_acks_failover = Some(old);
            }
        }
        match client(a)
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: expected,
                map: Some(m),
                copies: Vec::new(),
            })
            .await
        {
            Ok(_) => return Ok(()),
            Err(e) if e.code() == tonic::Code::InvalidArgument => return Err(e),
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err(last.unwrap())
}

/// A write of row `row` in table `r` through node `port`, with the request's `replication`
/// and `durability`, and `x-pigeonhole-replication` set to `header` if any: its commit.
pub(super) async fn write_acked(
    port: u16,
    row: &str,
    replication: crate::serve::proto::ReplicationMode,
    durability: crate::serve::proto::Durability,
    header: Option<&str>,
) -> Result<crate::serve::proto::CommitInfo, tonic::Status> {
    let mut w = put_row(row, "v");
    w.row.as_mut().unwrap().table = "r".into();
    let mut req = tonic::Request::new(crate::serve::proto::MutateRequest {
        writes: Some(w),
        durability: durability as i32,
        replication: replication as i32,
    });
    if let Some(h) = header {
        req.metadata_mut()
            .insert(crate::serve::acks::REPLICATION_HEADER, h.parse().unwrap());
    }
    data(port)
        .await
        .mutate(req)
        .await
        .map(|r| r.into_inner().commit.unwrap())
}

/// The API error code a status carries.
pub(super) fn code_of(s: &tonic::Status) -> String {
    crate::serve::errors::ApiError::from_status(s).map_or_else(|| format!("{s:?}"), |e| e.code)
}

/// D335 (cli692's k1 profile on #2256): a replica copy behind its owner applies the groups
/// already queued as one run, not one apply and sync each, and still acknowledges a write
/// only once the apply that stored it returned. a's copy of p3 holds its applies (the seam)
/// while five writes, each its own group, wait for it; it has heard them, but the owner
/// counts none acknowledged. Let go, the backlog applies in fewer runs than writes, and
/// every write is answered as acknowledged, none timed out.
#[test]
fn a_copy_behind_applies_its_queued_groups_as_one_run_and_acks_each_write_once_applied() {
    use crate::serve::proto::{Durability, ReplicationMode};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        set_acks(ports[0], "p3", 1).await.unwrap();
        let c = write_acked(
            ports[2],
            "k0",
            ReplicationMode::Default,
            Durability::Unspecified,
            None,
        )
        .await
        .unwrap();
        assert_eq!(c.replica_acks, 1, "{c:?}");
        let before = owned_row(ports[2], "p3").await.unwrap();
        let acked_before = before.acked_position.unwrap().seqno;
        watch(&dirs[0]);
        crate::serve::replica::HOLD_APPLIES
            .lock()
            .unwrap()
            .push(dirs[0].clone());
        let mut writes = Vec::new();
        for i in 1..=5 {
            let port = ports[2];
            writes.push(tokio::spawn(async move {
                write_acked(
                    port,
                    &format!("k{i}"),
                    ReplicationMode::Default,
                    Durability::Unspecified,
                    None,
                )
                .await
            }));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        // Heard but not applied: nothing acknowledged past what the copy stored.
        let copy = copy_of(ports[0], "p3").await.unwrap();
        let owner = owned_row(ports[2], "p3").await.unwrap();
        assert!(
            copy.replica_primary_seqno > copy.replica_applied_seqno,
            "{copy:?}"
        );
        assert_eq!(
            owner.acked_position.unwrap().seqno,
            acked_before,
            "{owner:?} {copy:?}"
        );
        assert!(
            writes.iter().all(|w| !w.is_finished()),
            "a write answered early"
        );
        crate::serve::replica::HOLD_APPLIES
            .lock()
            .unwrap()
            .retain(|d| *d != dirs[0]);
        let mut last = 0;
        for w in writes {
            let c = w.await.unwrap().unwrap();
            assert_eq!(c.replica_acks, 1, "{c:?}");
            last = last.max(c.seqno);
        }
        let w = unwatch(&dirs[0]);
        let runs = w.runs;
        assert_eq!(runs.iter().sum::<usize>(), 5, "{runs:?}");
        // Each acknowledgement against the token the copy's file held then (#2342).
        assert!(
            w.acks.iter().all(|(noted, stored)| noted <= stored),
            "an acknowledgement past what the copy stored: {:?}",
            w.acks
        );
        assert!(
            runs.len() < 5 && runs.iter().any(|n| *n >= 2),
            "the queued groups applied one at a time: {runs:?}"
        );
        let owner = owned_row(ports[2], "p3").await.unwrap();
        let copy = copy_of(ports[0], "p3").await.unwrap();
        let acked = owner.acked_position.unwrap().seqno;
        assert!(acked >= last, "{owner:?}");
        assert!(acked <= copy.replica_applied_seqno, "{owner:?} {copy:?}");
        let text = metrics_at(ports[2]).await;
        assert!(
            text.contains("pigeonhole_cluster_replica_ack_timeouts_total{partition=\"p3\"} 0"),
            "{text}"
        );
    });
    crate::serve::replica::HOLD_APPLIES
        .lock()
        .unwrap()
        .retain(|d| *d != dirs[0]);
    unwatch(&dirs[0]);
}

/// D335 item 3 (b): a copy's loop runs on a thread of its own, and the runtime that started
/// it stands for it: that runtime's shutdown stops the loop, as it did when the loop was its
/// task. Here the owner goes with the same runtime, so without the stop the loop would retry
/// it for as long as the process lives.
#[test]
fn a_copys_loop_on_its_own_thread_stops_with_the_runtime_that_started_it() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, _ports, _stops, _dbs) = following(&rt);
    watch(&dirs[0]);
    let ended = || {
        crate::serve::replica::WATCHED
            .lock()
            .unwrap()
            .iter()
            .find(|w| w.dir == dirs[0])
            .is_some_and(|w| w.ended)
    };
    assert!(!ended());
    rt.shutdown_timeout(Duration::from_secs(5));
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !ended() {
        assert!(
            std::time::Instant::now() < deadline,
            "a's copy of p3 still runs its loop"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    unwatch(&dirs[0]);
}

/// Item 3 on #2267: at `replica_acks` 0 a cluster replica copy holds a run that's ready to
/// apply for more, until it has `COALESCE_EVENTS` events or its first is `COALESCE_WAIT` old,
/// so a loaded copy makes fewer, larger applies on the shard threads it shares with its
/// node's own partitions. The seam sets a's copy of p3 to 4 events or a minute: three writes
/// are heard and held, the fourth applies all four as one run. At `replica_acks` 1 a write
/// waits for the copy's apply, so it isn't held: the next write is acknowledged at once.
#[test]
fn a_copy_at_replica_acks_0_holds_a_ready_run_for_more_and_at_1_applies_it_at_once() {
    use crate::serve::proto::{Durability, ReplicationMode};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    crate::serve::replica::COALESCE.lock().unwrap().push((
        dirs[0].clone(),
        4,
        Duration::from_secs(60),
    ));
    watch(&dirs[0]);
    let runs = || {
        crate::serve::replica::WATCHED
            .lock()
            .unwrap()
            .iter()
            .find(|w| w.dir == dirs[0])
            .map(|w| w.runs.clone())
            .unwrap_or_default()
    };
    rt.block_on(async {
        let before = copy_of(ports[0], "p3").await.unwrap().replica_applied_seqno;
        let mut last = 0;
        for i in 1..=3 {
            last = put_in(ports[2], "r", &format!("h{i}")).await;
        }
        eventually_why(
            FOLLOW,
            "a's copy of p3 to hear the three writes",
            async || {
                let copy = copy_of(ports[0], "p3").await;
                if copy
                    .as_ref()
                    .is_some_and(|c| c.replica_primary_seqno >= last)
                {
                    return Ok(());
                }
                Err(format!("{copy:?}"))
            },
        )
        .await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let copy = copy_of(ports[0], "p3").await.unwrap();
        assert_eq!(copy.replica_applied_seqno, before, "{copy:?}");
        assert_eq!(runs(), Vec::<usize>::new());
        let fourth = put_in(ports[2], "r", "h4").await;
        eventually_why(
            FOLLOW,
            "a's copy of p3 to apply the four writes",
            async || {
                let copy = copy_of(ports[0], "p3").await;
                if copy
                    .as_ref()
                    .is_some_and(|c| c.replica_applied_seqno >= fourth)
                {
                    return Ok(());
                }
                Err(format!("{copy:?}"))
            },
        )
        .await;
        assert_eq!(runs(), vec![4]);
        // D335 item 3 (b): on the loop's own thread, inline, and that thread placed as a
        // network worker by the node's placement (feed1248's S1 on #2319).
        let (inline, network) = crate::serve::replica::WATCHED
            .lock()
            .unwrap()
            .iter()
            .find(|w| w.dir == dirs[0])
            .map(|w| (w.inline.clone(), w.network.clone()))
            .unwrap_or_default();
        assert_eq!(inline, vec![true]);
        assert_eq!(network, vec![true]);

        set_acks(ports[0], "p3", 1).await.unwrap();
        for port in [ports[0], ports[2]] {
            eventually_why(
                FOLLOW,
                "the nodes' maps to set replica_acks 1",
                async || {
                    let m = client(port)
                        .await
                        .get_map(GetMapRequest {})
                        .await
                        .unwrap()
                        .into_inner();
                    let k = m
                        .partitions
                        .iter()
                        .find(|p| p.id == "p3")
                        .map(|p| p.replica_acks);
                    if k == Some(1) {
                        return Ok(());
                    }
                    Err(format!("{k:?}"))
                },
            )
            .await;
        }
        let t = std::time::Instant::now();
        let c = write_acked(
            ports[2],
            "h5",
            ReplicationMode::Default,
            Durability::Unspecified,
            None,
        )
        .await
        .unwrap();
        assert_eq!(c.replica_acks, 1, "{c:?}");
        assert!(t.elapsed() < Duration::from_secs(30), "{:?}", t.elapsed());
        assert_eq!(runs(), vec![4, 1]);
    });
    crate::serve::replica::COALESCE
        .lock()
        .unwrap()
        .retain(|(d, _, _)| *d != dirs[0]);
    unwatch(&dirs[0]);
}

/// Item 3 (f) on #2267: three writes `a`'s copy of p3 heard, held for more at
/// `replica_acks` 0 under the tests' seam of `most` events and `wait`, with its applies
/// watched: the copy's applied seqno before them, and the last write's seqno.
fn three_held(
    rt: &tokio::runtime::Runtime,
    dirs: &[PathBuf; 3],
    ports: &[u16],
    most: usize,
    wait: Duration,
) -> (u64, u64) {
    crate::serve::replica::COALESCE
        .lock()
        .unwrap()
        .push((dirs[0].clone(), most, wait));
    watch(&dirs[0]);
    rt.block_on(async {
        let before = copy_of(ports[0], "p3").await.unwrap().replica_applied_seqno;
        let mut last = 0;
        for i in 1..=3 {
            last = put_in(ports[2], "r", &format!("h{i}")).await;
        }
        eventually_why(
            FOLLOW,
            "a's copy of p3 to hear the three writes",
            async || {
                let copy = copy_of(ports[0], "p3").await;
                if copy
                    .as_ref()
                    .is_some_and(|c| c.replica_primary_seqno >= last)
                {
                    return Ok(());
                }
                Err(format!("{copy:?}"))
            },
        )
        .await;
        (before, last)
    })
}

/// The runs the watched copies on the node over `dir` applied, by events each.
fn runs_of(dir: &Path) -> Vec<usize> {
    crate::serve::replica::WATCHED
        .lock()
        .unwrap()
        .iter()
        .find(|w| w.dir == dir)
        .map(|w| w.runs.clone())
        .unwrap_or_default()
}

/// Item 3 (f) on #2267 (feed1248's N3 on #2313): a run held for more applies once its first
/// event is the wait old, with nothing more arriving. One write, so no later write can miss
/// the wait on a slow runner (three in a row took longer than a 50 ms wait on Windows, and
/// applied as [1, 2]). The run's wait starts when the copy reads the write, after it was
/// sent, so the copy can't have applied it before `wait` has passed since: a copy that
/// applied at once would, on any runner fast enough to notice.
#[test]
fn a_held_run_applies_once_its_first_event_is_the_wait_old() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    let wait = Duration::from_millis(300);
    crate::serve::replica::COALESCE
        .lock()
        .unwrap()
        .push((dirs[0].clone(), 100, wait));
    watch(&dirs[0]);
    let took = rt.block_on(async {
        let sent = std::time::Instant::now();
        let write = put_in(ports[2], "r", "h1").await;
        eventually_why(FOLLOW, "a's copy of p3 to apply the write", async || {
            let copy = copy_of(ports[0], "p3").await;
            if copy.as_ref().is_some_and(|c| {
                c.replica_applied_seqno >= write
                    && c.replica_state() == crate::serve::proto::ReplicaState::Following
            }) {
                return Ok(());
            }
            Err(format!("{copy:?}"))
        })
        .await;
        sent.elapsed()
    });
    assert!(
        took >= wait,
        "applied {took:?} after the write was sent, within its {wait:?} hold"
    );
    // One run of the one write: held until its wait.
    assert_eq!(runs_of(&dirs[0]), vec![1]);
    crate::serve::replica::COALESCE
        .lock()
        .unwrap()
        .retain(|(d, _, _)| *d != dirs[0]);
    unwatch(&dirs[0]);
}

/// Item 3 (f) on #2267 (feed1248's S1 on #2313): a run held for more applies when the
/// owner's stream ends (the fault seam's dropped connection), so a copy whose owner died
/// or was cut off still has every write it had received, as it did before holding.
#[test]
fn a_held_run_applies_when_the_owners_stream_ends() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    let (before, last) = three_held(&rt, &dirs, &ports, 4, Duration::from_secs(60));
    rt.block_on(async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let copy = copy_of(ports[0], "p3").await.unwrap();
        assert_eq!(copy.replica_applied_seqno, before, "held: {copy:?}");
        // c's stream to a's copy ends.
        crate::serve::replica::END_STREAM
            .lock()
            .unwrap()
            .push(dirs[0].clone());
        eventually_why(
            FOLLOW,
            "a's copy of p3 to apply the three writes it held",
            async || {
                let copy = copy_of(ports[0], "p3").await;
                if copy
                    .as_ref()
                    .is_some_and(|c| c.replica_applied_seqno >= last)
                {
                    return Ok(());
                }
                Err(format!("{copy:?}"))
            },
        )
        .await;
    });
    assert_eq!(runs_of(&dirs[0]), vec![3]);
    crate::serve::replica::END_STREAM
        .lock()
        .unwrap()
        .retain(|d| *d != dirs[0]);
    crate::serve::replica::COALESCE
        .lock()
        .unwrap()
        .retain(|(d, _, _)| *d != dirs[0]);
    unwatch(&dirs[0]);
}

/// #2358: a run gathered when the peek after it finds the owner's stream ended (so it
/// wasn't held) applies before the follow returns, as a held run does. While the seam is
/// listed, every follow of a's copy gathers the write and finds the end at that peek, so
/// the copy applies it only if the stream's end applies what was gathered.
#[test]
fn a_run_gathered_when_the_peek_finds_the_streams_end_applies() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    crate::serve::replica::END_AT_PEEK
        .lock()
        .unwrap()
        .push(dirs[0].clone());
    rt.block_on(async {
        let write = put_in(ports[2], "r", "e1").await;
        eventually_why(
            FOLLOW,
            "a's copy of p3 to apply the write its owner's stream ended after",
            async || {
                let copy = copy_of(ports[0], "p3").await;
                if copy
                    .as_ref()
                    .is_some_and(|c| c.replica_applied_seqno >= write)
                {
                    return Ok(());
                }
                Err(format!("{copy:?}"))
            },
        )
        .await;
    });
    crate::serve::replica::END_AT_PEEK
        .lock()
        .unwrap()
        .retain(|d| *d != dirs[0]);
}

/// #2385: writes into p3 (on c, one about every 10 ms) for `secs`, while a's copy of p3 is
/// sampled, with `mid` called halfway. Checks that the copy never reads fresher than what it
/// applied: every write that returned, durable on c at the default group sync, before a
/// sample's freshness (`sampled - lag`, less 1 ms for `lag_ms`'s rounding and 2 ms for the
/// owner's stamp, its frontier and the fastest transit) is at or below the seqno the copy
/// had applied through. Freshness and applied come from one lock, so they agree.
fn never_reads_fresher(
    rt: &tokio::runtime::Runtime,
    ports: &[u16],
    secs: u64,
    mid: impl FnOnce() + Send,
) {
    let run = Duration::from_secs(secs);
    let (writes, samples) = rt.block_on(async {
        let begun = std::time::Instant::now();
        let writer = async {
            let mut writes = Vec::new();
            let mut i = 0;
            while begun.elapsed() < run {
                let seqno = put_in(ports[2], "r", &format!("f{i}")).await;
                writes.push((std::time::Instant::now(), seqno));
                i += 1;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            writes
        };
        let sampler = async {
            let mut samples = Vec::new();
            let mut mid = Some(mid);
            while begun.elapsed() < run {
                if begun.elapsed() > run / 2
                    && let Some(mid) = mid.take()
                {
                    mid();
                }
                let sampled = std::time::Instant::now();
                if let Some(c) = copy_of(ports[0], "p3").await {
                    samples.push((sampled, c.replica_lag_ms, c.replica_applied_seqno));
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            samples
        };
        tokio::join!(writer, sampler)
    });
    assert!(samples.len() > 50, "{} samples", samples.len());
    let mut checked = 0;
    for &(sampled, lag, applied) in &samples {
        let Some(fresh) = sampled.checked_sub(Duration::from_millis(lag + 3)) else {
            continue;
        };
        let owed = writes
            .iter()
            .filter(|(returned, _)| *returned <= fresh)
            .map(|&(_, seqno)| seqno)
            .max();
        if let Some(owed) = owed {
            checked += 1;
            assert!(
                owed <= applied,
                "a's copy of p3 read {lag} ms behind with seqno {applied} applied, but seqno \
                 {owed} was durable on c {:?} before that",
                fresh.saturating_duration_since(
                    writes.iter().find(|w| w.1 == owed).map_or(fresh, |w| w.0)
                )
            );
        }
    }
    assert!(
        checked > 50,
        "only {checked} samples had a write before their freshness"
    );
}

/// Applies on a's copy of p3 slowed to `slow` each while `f` runs.
fn with_slow_applies(dir: &Path, slow: Duration, f: impl FnOnce()) {
    crate::serve::replica::SLOW_APPLIES
        .lock()
        .unwrap()
        .push((dir.to_owned(), slow));
    f();
    crate::serve::replica::SLOW_APPLIES
        .lock()
        .unwrap()
        .retain(|(d, _)| d != dir);
}

/// #2385: a copy that falls behind its owner (runs of 2 events, 150 ms each, against a
/// write about every 10 ms) reads what has arrived only between applies, its stream's
/// connection being a task on the copy's own runtime, and works through it over many runs
/// while its owner's later batches wait for room. It stamps each message with its owner's
/// stamp, when the owner cut its frontier, so it never reads fresher than what it applied.
/// Before, a message read after a wait was stamped at the wake: the backlog's first run made
/// the copy as fresh as the wake, with the rest of the backlog, and everything its owner
/// held back, not applied.
#[test]
fn a_copy_behind_its_owner_never_reads_fresher_than_what_it_applied() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dirs = [test_dir(), test_dir(), test_dir()];
    super::REPLICA_RUN
        .lock()
        .unwrap()
        .push((dirs[0].clone(), 2));
    let (dirs, ports, _stops, _dbs) = following_in(&rt, &rt, dirs);
    with_slow_applies(&dirs[0], Duration::from_millis(150), || {
        never_reads_fresher(&rt, &ports, 6, || {});
    });
    super::REPLICA_RUN
        .lock()
        .unwrap()
        .retain(|(d, _)| *d != dirs[0]);
}

/// #2385 (cli692's should-fix on #2392): a copy behind its owner whose stream ends and
/// reconnects, 1.5 s of writes later, into the backlog. A batch queued in the socket before
/// the copy first waits on the new stream may be late, and the owner cuts a batch it held
/// for room again before sending it, so the copy's freshness takes nothing before a batch
/// read after a wait. It never reads fresher than what it applied, from the new stream's
/// first batch on.
#[test]
fn a_copy_reconnecting_into_a_backlog_never_reads_fresher_than_what_it_applied() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dirs = [test_dir(), test_dir(), test_dir()];
    super::REPLICA_RUN
        .lock()
        .unwrap()
        .push((dirs[0].clone(), 2));
    let (dirs, ports, _stops, _dbs) = following_in(&rt, &rt, dirs);
    let a = dirs[0].clone();
    let mut released = None;
    with_slow_applies(&dirs[0], Duration::from_millis(150), || {
        never_reads_fresher(&rt, &ports, 10, || {
            crate::serve::replica::HOLD_FOLLOWS
                .lock()
                .unwrap()
                .push(a.clone());
            crate::serve::replica::END_STREAM
                .lock()
                .unwrap()
                .push(a.clone());
            released = Some(std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(1500));
                crate::serve::replica::END_STREAM
                    .lock()
                    .unwrap()
                    .retain(|d| *d != a);
                crate::serve::replica::HOLD_FOLLOWS
                    .lock()
                    .unwrap()
                    .retain(|d| *d != a);
            }));
        });
    });
    released.take().unwrap().join().unwrap();
    super::REPLICA_RUN
        .lock()
        .unwrap()
        .retain(|(d, _)| *d != dirs[0]);
    // It did follow again: it catches up with the last write.
    rt.block_on(async {
        let last = put_in(ports[2], "r", "last").await;
        eventually_why(FOLLOW, "a's copy of p3 to follow c again", async || {
            let lp = copy_of(ports[0], "p3").await;
            if lp
                .as_ref()
                .is_some_and(|lp| lp.replica_applied_seqno >= last)
            {
                return Ok(());
            }
            Err(format!("past {last}: {}", copy_why(lp.as_ref())))
        })
        .await;
    });
}

/// #2385's fallback: from an owner that doesn't stamp (1.3.x), a copy busy applying (but
/// keeping up) stamps each message with the end of the wait before the one it was read at,
/// so it too never reads fresher than what it applied. A copy behind its owner is the
/// stamp's case: what an owner holds back for room arrives after the copy's last wait with
/// a frontier from before it.
#[test]
fn a_busy_copy_of_an_owner_that_doesnt_stamp_never_reads_fresher() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    crate::serve::replica::UNSTAMPED
        .lock()
        .unwrap()
        .push(dirs[2].clone());
    with_slow_applies(&dirs[0], Duration::from_millis(150), || {
        never_reads_fresher(&rt, &ports, 6, || {});
    });
    crate::serve::replica::UNSTAMPED
        .lock()
        .unwrap()
        .retain(|d| *d != dirs[2]);
}

/// #2385 (cli692's note 1): the owner's wall clock stepping 5 s forward halfway makes its
/// stamps later at once; the copy counts each message's own sample before using the offset,
/// so it doesn't read 5 s fresher.
#[test]
fn a_copy_whose_owners_clock_steps_forward_never_reads_fresher() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    let owner = dirs[2].clone();
    with_slow_applies(&dirs[0], Duration::from_millis(50), || {
        never_reads_fresher(&rt, &ports, 6, || {
            crate::serve::replica::STAMP_SKEW
                .lock()
                .unwrap()
                .push((owner.clone(), 5_000_000));
        });
    });
    crate::serve::replica::STAMP_SKEW
        .lock()
        .unwrap()
        .retain(|(d, _)| *d != dirs[2]);
}

/// #2385 (cli692's note 2): the owner's wall clock stepping 3 s back makes its stamps
/// earlier, and the copy's offset rises only as fast as clocks drift, so the copy reads
/// staler from the step on: the safe direction, a bounded read refused.
#[test]
fn a_copy_whose_owners_clock_steps_back_reads_staler() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    let lags = rt.block_on(async {
        // Batches before the step, so the stream's offset is the clock's before it: a copy
        // that bootstrapped may have had none yet.
        for i in 0..3 {
            put_in(ports[2], "r", &format!("a{i}")).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        crate::serve::replica::STAMP_SKEW
            .lock()
            .unwrap()
            .push((dirs[2].clone(), -3_000_000));
        // About 6 s of writes: well past the plateau (about 3 s), well inside the 30 s.
        let mut lags = Vec::new();
        for i in 0..20 {
            put_in(ports[2], "r", &format!("b{i}")).await;
            tokio::time::sleep(Duration::from_millis(300)).await;
            lags.push(
                copy_of(ports[0], "p3")
                    .await
                    .map_or(0, |c| c.replica_lag_ms),
            );
        }
        lags
    });
    crate::serve::replica::STAMP_SKEW
        .lock()
        .unwrap()
        .retain(|(d, _)| *d != dirs[2]);
    // From the step on its freshness holds where it was, so its lag climbs; once it's the
    // step (3 s) plus the copy's real lag, it stays there, inside the 30 s before the window
    // drops the samples from before the step (ICR 0112's #2385 amendment). The samples run
    // past that plateau, where the reads jitter (#2405: Windows read 3290, 3307, 3312, 3309),
    // so the climb is checked as never falling back, not as strict: the slack is the copy's
    // real lag on a slow runner, well under the 3 s a snap-back would show (cli692's nit).
    let what = "a's copy of p3, its owner's clock stepped back 3 s, read lags";
    assert!(
        lags.windows(2).all(|w| w[1] + 500 >= w[0]),
        "{what} {lags:?} ms: one fell"
    );
    let last = lags[lags.len() - 1];
    // Staler by the step.
    assert!(last >= 2500, "{what} {lags:?} ms: not staler by the step");
    // By the step and no more, about 6 s after it: the step, plus the copy's real lag, a
    // heartbeat and a slow runner. A copy whose freshness stopped following its owner's
    // stamps would read the whole 6 s here (cli692's should-fix: 10 samples ended about 3 s
    // after the step, where such a copy reads the same as a working one).
    assert!(last < 3000 + 1500, "{what} {lags:?} ms: past the step");
}

/// #2385's fallback: an idle copy of an owner that doesn't stamp is stamped with the wait
/// before each heartbeat's, so it reads staler than it is by up to a heartbeat (1 s), never
/// more.
#[test]
fn an_idle_copy_of_an_owner_that_doesnt_stamp_reads_at_most_a_heartbeat_staler() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    crate::serve::replica::UNSTAMPED
        .lock()
        .unwrap()
        .push(dirs[2].clone());
    let lags = rt.block_on(async {
        // Past the first heartbeat after the seam took effect.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let mut lags = Vec::new();
        for _ in 0..60 {
            lags.push(
                copy_of(ports[0], "p3")
                    .await
                    .map_or(u64::MAX, |c| c.replica_lag_ms),
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        lags
    });
    crate::serve::replica::UNSTAMPED
        .lock()
        .unwrap()
        .retain(|d| *d != dirs[2]);
    let worst = lags.iter().copied().max().unwrap_or(u64::MAX);
    // Two heartbeats at most, and 500 ms for a loaded runner.
    assert!(worst < 2500, "a's idle copy of p3 read lags {lags:?} ms");
    // Staler than a stamped copy's, which reads about 0 just after each heartbeat: each
    // heartbeat is stamped with the one before's arrival, so about a heartbeat at least.
    let least = lags.iter().copied().min().unwrap_or(0);
    assert!(least >= 800, "a's idle copy of p3 read lags {lags:?} ms");
}

/// #2281 (cli692's 1 on its design): a copy's freshness moves to a message's only once it
/// has applied through it. With its applies held, its lag goes on growing while its owner's
/// messages, writes and heartbeats, still arrive.
#[test]
fn a_copys_lag_grows_while_its_applies_are_held() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    crate::serve::replica::HOLD_APPLIES
        .lock()
        .unwrap()
        .push(dirs[0].clone());
    let lags = rt.block_on(async {
        let mut lags = Vec::new();
        for i in 0..6 {
            put_in(ports[1], "r", &format!("h{i}")).await;
            tokio::time::sleep(Duration::from_millis(300)).await;
            lags.push(
                copy_of(ports[0], "p3")
                    .await
                    .map_or(0, |c| c.replica_lag_ms),
            );
        }
        lags
    });
    crate::serve::replica::HOLD_APPLIES
        .lock()
        .unwrap()
        .retain(|d| *d != dirs[0]);
    assert!(
        lags.windows(2).all(|w| w[1] > w[0]) && lags[5] >= 1500,
        "a's copy of p3, held, read lags {lags:?} ms"
    );
}

/// Starts recording what the replica copies of the node over `dir` apply and acknowledge.
fn watch(dir: &Path) {
    crate::serve::replica::WATCHED
        .lock()
        .unwrap()
        .push(crate::serve::replica::Watched {
            dir: dir.to_path_buf(),
            ..Default::default()
        });
}

/// Stops recording for `dir`, with what it recorded.
fn unwatch(dir: &Path) -> crate::serve::replica::Watched {
    let mut watched = crate::serve::replica::WATCHED.lock().unwrap();
    let i = watched.iter().position(|w| w.dir == dir);
    i.map(|i| watched.remove(i)).unwrap_or_default()
}

/// simp724's S1 on #2293: a copy whose run is cut partway through a message (`--replica-run`
/// 2 here) acknowledges what it applied, never the message's frontier, which it has heard
/// but not yet stored. a's copy of p3 holds its applies while large writes fill the stream
/// to it, so the owner's follower stops sending and later writes gather in its feed: let go,
/// they arrive as one message, which the copy applies two events at a time. Every
/// acknowledgement it noted was at most what it had applied, and every write is answered.
#[test]
fn a_copy_cut_partway_through_a_message_never_acknowledges_past_what_it_applied() {
    use crate::serve::proto::{Durability, ReplicationMode};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dirs = [test_dir(), test_dir(), test_dir()];
    super::REPLICA_RUN
        .lock()
        .unwrap()
        .push((dirs[0].clone(), 2));
    let (_stops, ports, _dbs) = three_nodes_in(&rt, &dirs);
    let write = async |port: u16, row: String, value: String| {
        let mut w = put_row(&row, &value);
        w.row.as_mut().unwrap().table = "r".into();
        data(port)
            .await
            .mutate(tonic::Request::new(crate::serve::proto::MutateRequest {
                writes: Some(w),
                durability: Durability::Unspecified as i32,
                replication: ReplicationMode::Default as i32,
            }))
            .await
            .map(|r| r.into_inner().commit.unwrap())
    };
    rt.block_on(async {
        table_on_p3(&ports).await;
        let first = put_in(ports[1], "r", "k1").await;
        set_replicas(ports[0], "p3", &["a"]).await;
        eventually_why(FOLLOW, "a's replica of p3 to follow c", async || {
            let lp = copy_of(ports[0], "p3").await;
            if lp.as_ref().is_some_and(|lp| {
                lp.replica_state() == ReplicaState::Following && lp.replica_applied_seqno >= first
            }) {
                return Ok(());
            }
            Err(format!("past {first}: {}", copy_why(lp.as_ref())))
        })
        .await;
        set_acks(ports[0], "p3", 1).await.unwrap();
        watch(&dirs[0]);
        crate::serve::replica::HOLD_APPLIES
            .lock()
            .unwrap()
            .push(dirs[0].clone());
        let mut writes = Vec::new();
        // About 3.6 MB the held copy doesn't read (each value under the 1 MiB message
        // limit): past the stream's window and the follower's queue, so the follower waits
        // to send.
        for i in 0..4 {
            let port = ports[2];
            let big = "x".repeat(900_000);
            writes.push(tokio::spawn(write(port, format!("big{i}"), big)));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        // These gather in the owner's feed meanwhile.
        for i in 0..8 {
            writes.push(tokio::spawn(write(ports[2], format!("s{i}"), "v".into())));
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        crate::serve::replica::HOLD_APPLIES
            .lock()
            .unwrap()
            .retain(|d| *d != dirs[0]);
        for w in writes {
            let c = w.await.unwrap().unwrap();
            assert_eq!(c.replica_acks, 1, "{c:?}");
        }
        let w = unwatch(&dirs[0]);
        assert!(!w.acks.is_empty());
        // Each acknowledgement against the token the copy's file held then (#2342).
        assert!(
            w.acks.iter().all(|(noted, stored)| noted <= stored),
            "an acknowledgement past what the copy stored: {:?}",
            w.acks
        );
        assert!(w.runs.iter().all(|n| *n <= 2), "{:?}", w.runs);
        assert_eq!(w.runs.iter().sum::<usize>(), 12, "{:?}", w.runs);
    });
    crate::serve::replica::HOLD_APPLIES
        .lock()
        .unwrap()
        .retain(|d| *d != dirs[0]);
    unwatch(&dirs[0]);
    super::REPLICA_RUN
        .lock()
        .unwrap()
        .retain(|(d, _)| *d != dirs[0]);
}

#[test]
fn a_write_on_a_partition_with_replica_acks_answers_once_its_replica_acknowledged_it() {
    use crate::serve::proto::{Durability, ReplicationMode};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        // More acknowledgements than p3 has replicas: the map is refused.
        let e = set_acks(ports[0], "p3", 2).await.unwrap_err();
        assert!(e.message().contains("replica count, 1"), "{e:?}");
        set_acks(ports[0], "p3", 1).await.unwrap();
        // Through b, which forwards it to c: answered once a acknowledged it, so c's
        // frontier is already past it. `None` is raised to `GroupSync`.
        let c = write_acked(
            ports[1],
            "k2",
            ReplicationMode::Default,
            Durability::None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(c.replica_acks, 1, "{c:?}");
        assert_eq!(c.durability, Durability::GroupSync as i32, "{c:?}");
        let owner = owned_row(ports[2], "p3").await.unwrap();
        assert!(
            owner.acked_position.unwrap().seqno >= c.seqno,
            "{owner:?} {c:?}"
        );
        assert_eq!(owner.healthy_replicas, 1, "{owner:?}");
        // Opted down, by the request's field or by the header through b's forward: answered
        // without the wait, its durability as asked.
        let c = write_acked(
            ports[1],
            "k3",
            ReplicationMode::Async,
            Durability::None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            (c.replica_acks, c.durability),
            (0, Durability::None as i32),
            "{c:?}"
        );
        let c = write_acked(
            ports[1],
            "k4",
            ReplicationMode::Default,
            Durability::Unspecified,
            Some("ASYNC"),
        )
        .await
        .unwrap();
        assert_eq!(c.replica_acks, 0, "{c:?}");
        let e = write_acked(
            ports[1],
            "k5",
            ReplicationMode::Default,
            Durability::Unspecified,
            Some("sometimes"),
        )
        .await
        .unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument, "{e:?}");
        // A transaction's commit waits too, before its outcome is recorded; one that opted
        // down doesn't.
        for (row, replication, want) in [
            ("t1", ReplicationMode::Default, 1),
            ("t2", ReplicationMode::Async, 0),
        ] {
            let id = txns(ports[1])
                .await
                .begin(crate::serve::proto::BeginRequest {
                    durability: 0,
                    route: Some(crate::serve::proto::RoutingKey {
                        key: Some(crate::serve::proto::routing_key::Key::Row(
                            crate::serve::proto::RowKey {
                                table: "r".into(),
                                row: row.as_bytes().to_vec().into(),
                            },
                        )),
                    }),
                    spans_partitions: false,
                })
                .await
                .unwrap()
                .into_inner()
                .txn_id;
            let mut w = put_row(row, "v");
            w.row.as_mut().unwrap().table = "r".into();
            let c = txns(ports[1])
                .await
                .commit(crate::serve::proto::TxnCommitRequest {
                    txn_id: id,
                    rows: vec![w],
                    replication: replication as i32,
                })
                .await
                .unwrap()
                .into_inner()
                .commit
                .unwrap();
            assert_eq!(c.replica_acks, want, "{row}: {c:?}");
        }
        // A map install that doesn't touch p3's replicas leaves a's stream counted (A1):
        // the next write is acknowledged without a's follow starting again.
        set_acks(ports[0], "p3", 1).await.unwrap();
        let c = write_acked(
            ports[2],
            "k6",
            ReplicationMode::Default,
            Durability::Unspecified,
            None,
        )
        .await
        .unwrap();
        assert_eq!(c.replica_acks, 1, "{c:?}");
        let text = metrics_at(ports[2]).await;
        for counter in [
            "pigeonhole_cluster_replica_ack_timeouts_total{partition=\"p3\"} 0",
            "pigeonhole_cluster_replica_ack_refused_total{partition=\"p3\"} 0",
        ] {
            assert!(text.contains(counter), "{counter}: {text}");
        }
    });
}

#[test]
fn a_write_whose_replica_stops_acknowledging_answers_unknown_and_later_ones_are_refused() {
    use crate::serve::proto::{Durability, ReplicationMode};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    let write = async |row: &str| {
        write_acked(
            ports[2],
            row,
            ReplicationMode::Default,
            Durability::Unspecified,
            None,
        )
        .await
    };
    let hold = |on: bool| {
        let mut held = super::super::HOLD_ACKS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        held.retain(|d| *d != dirs[2]);
        if on {
            held.push(dirs[2].clone());
        }
    };
    rt.block_on(async {
        set_acks(ports[0], "p3", 1).await.unwrap();
        assert_eq!(write("k2").await.unwrap().replica_acks, 1);
        // c stops counting a's acknowledgements: a write waits for the timeout, then
        // answers `OutcomeUnknown` (it's committed on c).
        hold(true);
        let started = std::time::Instant::now();
        let e = write("k3").await.unwrap_err();
        assert_eq!(code_of(&e), "OutcomeUnknown", "{e:?}");
        assert!(
            started.elapsed() >= super::TEST_REPLICA_ACK_TIMEOUT,
            "{e:?}"
        );
        // That write stays uncovered: once it has waited past the stall window with no
        // acknowledgement, a is unhealthy and c refuses writes (REFUSE), retry-safe.
        eventually_why(FOLLOW, "c to refuse writes on p3", async || {
            match write("k4").await {
                Err(e) if code_of(&e) == "Unavailable" => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
        let owner = owned_row(ports[2], "p3").await.unwrap();
        assert_eq!(owner.healthy_replicas, 0, "{owner:?}");
        let text = metrics_at(ports[2]).await;
        assert!(
            text.contains("pigeonhole_cluster_replica_ack_timeouts_total{partition=\"p3\"} "),
            "{text}"
        );
        assert!(
            !text.contains("pigeonhole_cluster_replica_ack_refused_total{partition=\"p3\"} 0"),
            "{text}"
        );
        // a's acknowledgements count again: the held one covers the unknown write, a is
        // healthy, and writes are acknowledged.
        hold(false);
        eventually_why(
            FOLLOW,
            "c to take writes on p3 again",
            async || match write("k5").await {
                Ok(c) if c.replica_acks == 1 => Ok(()),
                other => Err(format!("{other:?}")),
            },
        )
        .await;
    });
    hold(false);
}

/// D335 PR 3b (the coordinator's ruling (A)): with `replica_acks`, removing a replica takes
/// two steps.
/// - **Not forced:** `set-map` refuses the removal, naming the two-step form.
/// - **Forced:** it becomes the first step. a stays in `replicas_leaving`, its copy open,
///   while b, the only replica the owner counts now, holds its applies, so the owner can't
///   settle.
/// - **Released:** b catches up, the owner settles, and the writer drops a, closing its copy.
#[test]
fn a_forced_removal_of_a_live_replica_closes_its_copy_only_once_the_owner_settled() {
    use crate::serve::proto::{Durability, ReplicationMode};
    struct LetGo(PathBuf);
    impl Drop for LetGo {
        fn drop(&mut self) {
            crate::serve::replica::HOLD_APPLIES
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .retain(|d| *d != self.0);
        }
    }
    let rt = tokio::runtime::Runtime::new().unwrap();
    // Leased nodes, so the map's writer runs its duties each lease round, the second step
    // among them.
    let dirs = [test_dir(), test_dir(), test_dir()];
    let (_stops, ports) = three_leased(&rt, &dirs);
    let map_now = async |port: u16| {
        client(port)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner()
    };
    let leaving = async |port: u16| {
        map_now(port)
            .await
            .partitions
            .into_iter()
            .find(|q| q.id == "p3")
            .unwrap()
            .replicas_leaving
    };
    rt.block_on(async {
        table_on_p3(&ports).await;
        set_replicas(ports[0], "p3", &["a", "b"]).await;
        for (i, who) in [(0, "a"), (1, "b")] {
            eventually_why(
                FOLLOW,
                &format!("{who}'s copy of p3 to follow c"),
                async || {
                    let lp = copy_of(ports[i], "p3").await;
                    if lp
                        .as_ref()
                        .is_some_and(|lp| lp.replica_state() == ReplicaState::Following)
                    {
                        return Ok(());
                    }
                    Err(copy_why(lp.as_ref()))
                },
            )
            .await;
        }
        // The raise is two steps too: the writer takes the second once c settled.
        set_acks(ports[0], "p3", 1).await.unwrap();
        eventually("the writer to finish raising replica_acks", async || {
            map_now(ports[0])
                .await
                .partitions
                .iter()
                .any(|q| q.id == "p3" && q.replica_acks_failover.is_none())
        })
        .await;
        // Not forced: refused, naming the two-step form.
        let mut m = map_now(ports[0]).await;
        let expected = m.map_version;
        m.map_version += 1;
        for q in m.partitions.iter_mut().filter(|q| q.id == "p3") {
            q.replicas = vec!["b".into()];
        }
        let e = client(ports[0])
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: expected,
                map: Some(m.clone()),
                copies: Vec::new(),
            })
            .await
            .unwrap_err();
        assert_eq!(code_of(&e), "FailedPrecondition", "{e:?}");
        assert!(e.message().contains("list it in replicas_leaving"), "{e:?}");
        // b holds its applies; a write is acknowledged by a.
        crate::serve::replica::HOLD_APPLIES
            .lock()
            .unwrap()
            .push(dirs[1].clone());
        let _let_go = LetGo(dirs[1].clone());
        // c may not hold p3's lease yet on a slow runner (it opened there since its peers
        // last granted it): the same put again until it does (one row, one value).
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let c = loop {
            match write_acked(
                ports[2],
                "k1",
                ReplicationMode::Default,
                Durability::Unspecified,
                None,
            )
            .await
            {
                Ok(c) => break c,
                Err(e)
                    if e.message().contains("has no lease on this node yet")
                        && std::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("{e:?}"),
            }
        };
        assert_eq!(c.replica_acks, 1, "{c:?}");
        // Forced: the first step. a leaves, and its copy stays open while b holds.
        client(ports[0])
            .await
            .set_map(SetMapRequest {
                force: true,
                expected_map_version: 0,
                map: Some(m),
                copies: Vec::new(),
            })
            .await
            .unwrap();
        eventually("the owner to take the forced map", async || {
            leaving(ports[2]).await == ["a"]
        })
        .await;
        // Two lease rounds of the writer's duties: nothing settles while b holds.
        tokio::time::sleep(2 * TEST_LEASE).await;
        assert_eq!(
            leaving(ports[0]).await,
            ["a"],
            "dropped before the owner settled"
        );
        assert!(
            copy_of(ports[0], "p3").await.is_some(),
            "a's copy closed before the owner settled"
        );
        let owner = owned_row(ports[2], "p3").await.unwrap();
        assert!(
            owner.acks_settled_version < map_now(ports[2]).await.map_version,
            "{owner:?}"
        );
        // Released: b catches up, the owner settles, and the writer takes the second step.
        drop(_let_go);
        eventually("the writer to drop a once the owner settled", async || {
            leaving(ports[0]).await.is_empty() && copy_of(ports[0], "p3").await.is_none()
        })
        .await;
        let m = map_now(ports[0]).await;
        let q = m.partitions.iter().find(|q| q.id == "p3").unwrap();
        assert_eq!(
            (q.replicas.as_slice(), q.replica_acks),
            (&["b".to_owned()][..], 1)
        );
    });
}

/// Node `port`'s map.
async fn the_map_at(port: u16) -> ClusterMap {
    client(port)
        .await
        .get_map(GetMapRequest {})
        .await
        .unwrap()
        .into_inner()
}

use crate::serve::proto::MovePhase;

/// D335 PR 3c: node `port`'s status of move `id` on partition `p`, if it lists one.
async fn move_on(port: u16, p: &str, id: &str) -> Option<crate::serve::proto::MoveStatus> {
    client(port)
        .await
        .status(StatusRequest::default())
        .await
        .ok()?
        .into_inner()
        .partitions
        .into_iter()
        .find(|lp| lp.id == p && lp.role() != PartitionRole::Replica)?
        .moves
        .into_iter()
        .find(|m| m.id == id)
}

/// D335 PR 3c: [`following`], with c's copy of p2 (b's) following and p2 at `replica_acks`
/// 1: a range move from p3 into p2 is a move into a partition with replica acks.
async fn p2_acked_by_c(ports: &[u16]) {
    let (a, c) = (ports[0], ports[2]);
    set_replicas(a, "p2", &["c"]).await;
    eventually_within(FOLLOW, "c's replica of p2 to follow b", async || {
        copy_of(c, "p2")
            .await
            .is_some_and(|lp| lp.replica_state() == ReplicaState::Following)
    })
    .await;
    set_acks(a, "p2", 1).await.unwrap();
}

/// The `phdb cluster move-range` of `r` from "m" on, p3 to p2, in a task of its own.
fn move_r_to_p2(
    a: u16,
    allow_uncovered: bool,
) -> tokio::task::JoinHandle<Result<crate::output::Report, crate::exit::Failure>> {
    let spec = super::super::range_move::Spec {
        table: "r".into(),
        from: "p3".into(),
        to: "p2".into(),
        start: Some(b"m".to_vec()),
        end: None,
    };
    let args = args_at(a);
    tokio::spawn(async move {
        super::super::range_move::run(
            &args,
            &spec,
            Some(Duration::from_secs(120)),
            true,
            allow_uncovered,
        )
        .await
    })
}

/// D335 PR 3c (§8b, simp724's M5): a range move into a partition with replica acks waits
/// for them. With b holding back its replicas' acknowledgements, the move into p2 stays at
/// CATCHING_UP, unfenced, and b reports the position its replicas must acknowledge: the
/// range's copy isn't handed over until a copy of p2 holds it, so a failover of p2 right
/// after the hand-over can't lose the range's acknowledged writes. Once b counts acks again,
/// the move finishes.
#[test]
fn a_move_into_a_partition_with_replica_acks_waits_for_its_replicas_before_the_fence() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let a = ports[0];
        p2_acked_by_c(&ports).await;
        for row in ["m1", "m2", "n1"] {
            put_in(ports[1], "r", row).await;
        }
        super::super::seams::HOLD_ACKS
            .lock()
            .unwrap()
            .push(dirs[1].clone());
        let driver = move_r_to_p2(a, false);
        let catching_up = || async {
            the_map_at(a)
                .await
                .moves
                .first()
                .map(super::super::map::phase)
        };
        eventually_within(FOLLOW, "the move to reach CATCHING_UP", async || {
            catching_up().await == Some(MovePhase::CatchingUp)
        })
        .await;
        let id = the_map_at(a).await.moves[0].id.clone();
        eventually_within(FOLLOW, "b to report its replicas' target", async || {
            move_on(ports[1], "p2", &id)
                .await
                .is_some_and(|s| s.acks_target.is_some())
        })
        .await;
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(
                catching_up().await,
                Some(MovePhase::CatchingUp),
                "fenced before p2's replicas acknowledged the copy"
            );
        }
        super::super::seams::HOLD_ACKS
            .lock()
            .unwrap()
            .retain(|d| *d != dirs[1]);
        driver.await.unwrap().unwrap();
        assert!(the_map_at(a).await.moves.is_empty());
    });
}

/// D335 PR 3c: the writer refuses a map that hands a move over into a partition with replica
/// acks before the target's replicas acknowledged its head (its `acks_target`), whichever
/// driver sets it, then takes it once they have.
#[test]
fn the_writer_refuses_a_hand_over_into_a_partition_whose_replicas_havent_acknowledged_it() {
    use crate::serve::proto::{MoveKind, RangeMove, SplitKey, split_key};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let (a, b, c) = (ports[0], ports[1], ports[2]);
        p2_acked_by_c(&ports).await;
        put_in(b, "r", "m1").await;
        super::super::seams::HOLD_ACKS
            .lock()
            .unwrap()
            .push(dirs[1].clone());
        step(a, &|m, _| {
            m.moves.push(RangeMove {
                id: "mv1".into(),
                kind: MoveKind::Range as i32,
                table: "r".into(),
                start: Some(SplitKey {
                    key: Some(split_key::Key::Text("m".into())),
                }),
                end: None,
                from: "p3".into(),
                to: "p2".into(),
                phase: MovePhase::Copying as i32,
                ..Default::default()
            });
        })
        .await;
        eventually_within(FOLLOW, "b to copy the range", async || {
            move_on(b, "p2", "mv1").await.is_some_and(|s| s.copy_done)
        })
        .await;
        for phase in [MovePhase::CatchingUp, MovePhase::HandingOver] {
            step(a, &|m, _| m.moves[0].phase = phase as i32).await;
        }
        let mut fence = 0;
        eventually_within(FOLLOW, "c's fence to report its seqno", async || {
            fence = move_on(c, "p3", "mv1").await.map_or(0, |s| s.fence_seqno);
            fence != 0
        })
        .await;
        step(a, &|m, _| m.moves[0].final_seqno = fence).await;
        eventually_within(FOLLOW, "b to apply through the fence", async || {
            move_on(b, "p2", "mv1")
                .await
                .is_some_and(|s| s.acks_target.is_some())
        })
        .await;
        let hand_over = |m: &mut ClusterMap, version: u64| {
            let t = m.tables.iter_mut().find(|t| t.name == "r").unwrap();
            *t = super::super::map::handed_over(t, b"m", None, "p2");
            let p3 = m.partitions.iter_mut().find(|p| p.id == "p3").unwrap();
            p3.epoch += 1;
            m.moves[0].phase = MovePhase::HandedOver as i32;
            m.moves[0].handed_over_term = m.writer_term;
            m.moves[0].handed_over_version = version;
        };
        let try_hand_over = || async {
            let mut m = the_map_at(a).await;
            let expected = m.map_version;
            m.map_version += 1;
            hand_over(&mut m, expected + 1);
            client(a)
                .await
                .set_map(SetMapRequest {
                    force: false,
                    expected_map_version: expected,
                    map: Some(m),
                    copies: Vec::new(),
                })
                .await
        };
        let refused = try_hand_over().await.unwrap_err();
        assert_eq!(
            refused.code(),
            tonic::Code::FailedPrecondition,
            "{refused:?}"
        );
        assert!(
            refused.message().contains("can't be handed over yet"),
            "{refused:?}"
        );
        super::super::seams::HOLD_ACKS
            .lock()
            .unwrap()
            .retain(|d| *d != dirs[1]);
        eventually_within(FOLLOW, "the hand-over to land", async || {
            try_hand_over().await.is_ok()
        })
        .await;
    });
}

/// D335 PR 3c (§8b): a range of a partition with replica acks moves into one covering fewer
/// replicas only with `--allow-uncovered`.
#[test]
fn a_move_into_a_partition_covering_fewer_replicas_needs_allow_uncovered() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    // Leased nodes, so the writer takes the raise's second step: until then p3 counts at
    // its old k, 0, and has nothing to lose.
    let dirs = [test_dir(), test_dir(), test_dir()];
    let (_stops, ports) = three_leased(&rt, &dirs);
    rt.block_on(async {
        let a = ports[0];
        table_on_p3(&ports).await;
        set_replicas(a, "p3", &["a"]).await;
        eventually_within(FOLLOW, "a's copy of p3 to follow c", async || {
            copy_of(a, "p3")
                .await
                .is_some_and(|lp| lp.replica_state() == ReplicaState::Following)
        })
        .await;
        // p3 (c's) at k 1; p2 at k 0.
        set_acks(a, "p3", 1).await.unwrap();
        eventually_within(FOLLOW, "the raise's second step", async || {
            the_map_at(a)
                .await
                .partitions
                .iter()
                .any(|p| p.id == "p3" && p.replica_acks == 1 && p.replica_acks_failover.is_none())
        })
        .await;
        // p3 takes writes once its lease is granted at the raised map's epoch.
        eventually_within(FOLLOW, "p3 to take a write", async || {
            let mut w = put_row("m1", "v");
            w.row.as_mut().unwrap().table = "r".into();
            data(ports[1])
                .await
                .mutate(crate::serve::proto::MutateRequest {
                    replication: 0,
                    writes: Some(w),
                    durability: 0,
                })
                .await
                .is_ok()
        })
        .await;
        // Refused at the start, before any record: not a move started and then aborted.
        let Err(refused) = move_r_to_p2(a, false).await.unwrap() else {
            panic!("the move into a less-covered p2 went ahead");
        };
        assert!(
            !refused.message().contains("aborted"),
            "{}",
            refused.message()
        );
        assert!(
            refused.message().contains("--allow-uncovered")
                && refused.message().contains("fewer than"),
            "{}",
            refused.message()
        );
        assert!(the_map_at(a).await.moves.is_empty());
        // cli692's Q1 and Q2 on #2353: a forced move stopped at CATCHING_UP, resumed without
        // --allow-uncovered, is refused there and keeps its record; with it, it goes on.
        use crate::serve::proto::MovePhase;
        let args = args_at(a);
        super::super::range_move::STOP
            .lock()
            .unwrap()
            .push((args.node.clone(), MovePhase::CatchingUp));
        let Err(stopped) = move_r_to_p2(a, true).await.unwrap() else {
            panic!("the forced move ran past CATCHING_UP");
        };
        assert!(stopped.message().contains("stopped at"), "{stopped:?}");
        let id = the_map_at(a).await.moves[0].id.clone();
        let timeout = Some(Duration::from_secs(120));
        let Err(refused) = super::super::range_move::resume_with(&args, &id, timeout, false).await
        else {
            panic!("the forced move resumed without --allow-uncovered");
        };
        assert!(
            refused.message().contains("stays at CATCHING_UP")
                && !refused.message().contains("aborted"),
            "{}",
            refused.message()
        );
        let m = the_map_at(a).await;
        assert_eq!(m.moves.len(), 1, "{:?}", m.moves);
        assert_eq!(super::super::map::phase(&m.moves[0]), MovePhase::CatchingUp);
        super::super::range_move::resume_with(&args, &id, timeout, true)
            .await
            .unwrap();
        assert!(the_map_at(a).await.moves.is_empty());
    });
}

/// D335 PR 3c (§8b): a split of a partition with replica acks creates its new partition with
/// the source's replica nodes, `replica_acks` and policy, in the change that records it, and
/// its copy follows; an abort drops the copy with the partition.
#[test]
fn a_split_of_a_partition_with_replica_acks_keeps_its_cover_and_its_abort_drops_the_copies() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops, _dbs) = following(&rt);
    rt.block_on(async {
        let a = ports[0];
        // p3 (c's) at k 1, its copy on a.
        set_acks(a, "p3", 1).await.unwrap();
        put_in(ports[1], "r", "m1").await;
        let args = args_at(a);
        let spec = super::super::range_move::SplitSpec {
            table: "r".into(),
            from: "p3".into(),
            key: b"m".to_vec(),
            node: "b".into(),
            id: None,
            replica_nodes: None,
        };
        let (id, new) = super::super::range_move::begin_split(
            &args,
            &spec,
            &super::super::moving::Start {
                prefix: "split",
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let m = the_map_at(a).await;
        let p = m.partitions.iter().find(|p| p.id == new).unwrap();
        let p3 = m.partitions.iter().find(|p| p.id == "p3").unwrap();
        assert_eq!(p.replicas, ["a"]);
        assert_eq!(p.replica_acks, 1);
        assert_eq!(p.replica_ack_policy, p3.replica_ack_policy);
        eventually_within(FOLLOW, "a's copy of the new partition", async || {
            copy_of(a, &new).await.is_some()
        })
        .await;
        super::super::range_move::abort(&args, &id, Some(Duration::from_secs(60)))
            .await
            .unwrap();
        let m = the_map_at(a).await;
        assert!(!m.partitions.iter().any(|p| p.id == new));
        eventually_within(FOLLOW, "a to move its copy aside", async || {
            copy_of(a, &new).await.is_none()
                && super::range_moves::dropped_files(&dirs[0], &new).len() == 1
        })
        .await;
    });
}

/// #2333: a planned promote of an operator-fenced owner checks the copy against the owner's
/// feed head, which the fence keeps still, not its live ack frontier. At `replica_acks` 1
/// with replicas a and b: a holds its applies, so a write is acknowledged by b alone; then b
/// stops, and its stream with it, so c's frontier falls to a's own last acknowledgement.
/// Fenced, c's feed head still holds the write: `promote --to a` is refused while a is held,
/// and goes through as COVERED once a applied it. (a, the map's writer, stays up.)
#[test]
fn a_planned_promote_checks_the_fenced_owners_feed_head_not_its_live_frontier() {
    use crate::serve::proto::{Durability, PartitionRequest, ReplicationMode};
    struct LetGo(PathBuf);
    impl Drop for LetGo {
        fn drop(&mut self) {
            crate::serve::replica::HOLD_APPLIES
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .retain(|d| *d != self.0);
        }
    }
    let rt = tokio::runtime::Runtime::new().unwrap();
    // b on a runtime of its own, shut down as its process would stop: its streams end with
    // it (a stopped node in the rig keeps its served streams open).
    let b_rt = tokio::runtime::Runtime::new().unwrap();
    let dirs = [test_dir(), test_dir(), test_dir()];
    let (_stops, ports) = three_leased_on([&rt, &b_rt, &rt], &dirs);
    let p3 = async |port: u16| {
        client(port)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner()
            .partitions
            .into_iter()
            .find(|q| q.id == "p3")
            .unwrap()
    };
    let (w, let_go) = rt.block_on(async {
        table_on_p3(&ports).await;
        // Writer terms (D330's `failover`): the promote records itself pending in the map
        // that takes a out of p3's replicas, which 3b's two-step rule allows.
        let mut m = client(ports[0])
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        let expected = m.map_version;
        m.map_version += 1;
        m.failover = true;
        client(ports[0])
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: expected,
                map: Some(m),
                copies: Vec::new(),
            })
            .await
            .unwrap();
        set_replicas(ports[0], "p3", &["a", "b"]).await;
        for (i, who) in [(0, "a"), (1, "b")] {
            eventually_why(
                FOLLOW,
                &format!("{who}'s copy of p3 to follow c"),
                async || {
                    let lp = copy_of(ports[i], "p3").await;
                    if lp
                        .as_ref()
                        .is_some_and(|lp| lp.replica_state() == ReplicaState::Following)
                    {
                        return Ok(());
                    }
                    Err(copy_why(lp.as_ref()))
                },
            )
            .await;
        }
        set_acks(ports[0], "p3", 1).await.unwrap();
        eventually("the writer to finish raising replica_acks", async || {
            p3(ports[0]).await.replica_acks_failover.is_none()
        })
        .await;
        // a holds its applies; a write is acknowledged by b.
        crate::serve::replica::HOLD_APPLIES
            .lock()
            .unwrap()
            .push(dirs[0].clone());
        let let_go = LetGo(dirs[0].clone());
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let w = loop {
            match write_acked(
                ports[2],
                "k1",
                ReplicationMode::Default,
                Durability::Unspecified,
                None,
            )
            .await
            {
                Ok(c) => break c,
                Err(e)
                    if e.message().contains("has no lease on this node yet")
                        && std::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("{e:?}"),
            }
        };
        assert_eq!(w.replica_acks, 1, "{w:?}");
        (w, let_go)
    });
    // b stops: c's frontier is a's alone now, below the write.
    b_rt.shutdown_background();
    rt.block_on(async {
        eventually_why(FOLLOW, "c's frontier to fall below the write", async || {
            let lp = owned_row(ports[2], "p3").await;
            match lp.as_ref().and_then(|lp| lp.acked_position.as_ref()) {
                Some(at) if at.seqno >= w.seqno => Err(format!("{lp:?}")),
                _ => Ok(()),
            }
        })
        .await;
        client(ports[2])
            .await
            .fence(PartitionRequest {
                partition: "p3".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let head = owned_row(ports[2], "p3")
            .await
            .and_then(|lp| lp.feed_head)
            .expect("c reports its feed head");
        assert!(head.seqno >= w.seqno, "{head:?}");
        let e = within(super::super::promote::promote(
            &args_at(ports[0]),
            "p3",
            "a",
            false,
            false,
            Some(Duration::from_secs(2)),
        ))
        .await
        .err()
        .expect("a's held copy lacks the write b acknowledged");
        assert!(e.message().contains("feed head"), "{}", e.message());
        assert!(e.message().contains("--allow-loss"), "{}", e.message());
        // Released, a's copy catches up from the fenced owner, and the promote is COVERED.
        drop(let_go);
        let r = within(super::super::promote::promote(
            &args_at(ports[0]),
            "p3",
            "a",
            false,
            false,
            None,
        ))
        .await
        .unwrap();
        assert!(
            r.document["coverage"]
                .as_str()
                .is_some_and(|s| s.starts_with("covered")),
            "{:?}",
            r.document
        );
    });
}

/// D335, the coordinator's ruling on #2333's finding: a promote under `replica_acks` needs
/// writer terms, so the map that takes its copy out of the replicas records it pending.
/// Without them (`failover` off, no term) it's refused up front, saying how to turn them
/// on, rather than by the map's two-step check with a message about `replicas_leaving`.
#[test]
fn a_promote_under_replica_acks_needs_writer_terms() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dirs = [test_dir(), test_dir(), test_dir()];
    let (_stops, ports) = three_leased(&rt, &dirs);
    let p3 = async |port: u16| {
        client(port)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner()
    };
    rt.block_on(async {
        table_on_p3(&ports).await;
        set_replicas(ports[0], "p3", &["a"]).await;
        set_acks(ports[0], "p3", 1).await.unwrap();
        eventually("the writer to finish raising replica_acks", async || {
            p3(ports[0])
                .await
                .partitions
                .iter()
                .any(|q| q.id == "p3" && q.replica_acks_failover.is_none())
        })
        .await;
        let m = p3(ports[0]).await;
        assert!(!m.failover && m.writer_term == 0, "no writer terms: {m:?}");
        let e = within(super::super::promote::promote(
            &args_at(ports[0]),
            "p3",
            "a",
            false,
            false,
            None,
        ))
        .await
        .err()
        .expect("refused without writer terms");
        assert!(
            e.message().contains("needs writer terms")
                && e.message().contains("\"failover\": true"),
            "{}",
            e.message()
        );
        // Nothing changed: no map was set.
        assert_eq!(p3(ports[0]).await.map_version, m.map_version);
    });
}

/// Polls the writer at `a` until `p`'s raise to `k` took its second step: the map keeps no
/// `replica_acks_failover` (D335 PR 3b), which only the writer's duties write.
async fn second_step(a: u16, p: &str, k: u32) {
    eventually_within(
        Duration::from_secs(30),
        &format!("{p}'s raise to {k} to take its second step"),
        async || {
            client(a)
                .await
                .get_map(GetMapRequest {})
                .await
                .unwrap()
                .into_inner()
                .partitions
                .iter()
                .any(|q| q.id == p && q.replica_acks == k && q.replica_acks_failover.is_none())
        },
    )
    .await;
}

/// #2376: a raise of `replica_acks` on the `Three` rig (fresh nodes, each with the map at
/// its start) takes its second step: its nodes run their lease rounds as `run` starts them,
/// and the writer's duties with them. It stayed at `replica_acks_failover: Some(0)`, since
/// nothing started the writer's rounds.
#[test]
fn a_raise_takes_its_second_step_on_the_three_rig() {
    let t = Three::start(["", "", ""]);
    let a = t.ports[0];
    t.rt.block_on(async {
        set_replicas(a, "p2", &["a", "c"]).await;
        set_acks(a, "p2", 1).await.unwrap();
        second_step(a, "p2", 1).await;
    });
}

/// #2376, the production case: a node that starts without a map, and that its first map
/// (set while it serves) gives no partition, runs its lease rounds once that map installs,
/// and so its writer's duties: here the writer `a`, whose raise of p2's `replica_acks` takes
/// its second step. Before, only a start with a map, a partition's open or a hand-over
/// started them, so such a writer ran no duty until it restarted.
#[test]
fn a_writer_given_its_first_map_while_serving_runs_its_duties_with_no_partition() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: [u16; 3] = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
    // a (the writer, the smallest id) holds no partition: p1 on c, p2 on b.
    let mut map = the_map(1, &ports);
    map.partitions.retain(|p| p.id != "p3");
    for p in map.partitions.iter_mut().filter(|p| p.id == "p1") {
        p.node = "c".into();
    }
    let mut stops = Vec::new();
    let mut dbs = Vec::new();
    for (l, (id, local)) in
        listeners
            .into_iter()
            .zip([("a", None), ("b", Some("p2")), ("c", Some("p1"))])
    {
        // No map in its directory: the node starts without one.
        let dir = test_dir();
        let (stop, db) = data_node_limits(
            &rt,
            &dir,
            id,
            local,
            l,
            "",
            crate::serve::server_tests::limits(),
        );
        stops.push(stop);
        dbs.extend(db);
    }
    rt.block_on(async {
        client(ports[0])
            .await
            .set_map(SetMapRequest {
                copies: Vec::new(),
                force: false,
                expected_map_version: 0,
                map: Some(map),
            })
            .await
            .unwrap();
        set_replicas(ports[0], "p2", &["c"]).await;
        set_acks(ports[0], "p2", 1).await.unwrap();
        second_step(ports[0], "p2", 1).await;
    });
    drop(dbs);
    drop(stops);
}
