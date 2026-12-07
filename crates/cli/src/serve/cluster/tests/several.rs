//! A node holding several partitions (D317 ticket 8a): each served by its own service,
//! sharing the node's; every call kind through every entry node; session caps per node;
//! the open's checks (the node's budget split, a partition that fails to open).

use super::*;
use crate::serve::proto::{
    FeedEvent, KeyRange, MultiGetRequest, OpenSnapshotRequest, RoutingKey, ScanRequest, Selection,
    SubscribeRequest, feed_client::FeedClient, feed_event, key_range, routing_key,
};

/// The map: `users` split at "g" and "m" over p1, p2 and p3, with node a holding p1 and p3
/// (not adjacent) and b holding p2; c only routes.
fn two_on_a(ports: &[u16; 3]) -> ClusterMap {
    let mut m = three_way(ports);
    for p in &mut m.partitions {
        if p.id == "p3" {
            p.node = "a".into();
        }
    }
    m
}

/// The three nodes over [`two_on_a`], with `limits`: their runtime, ports, stops and
/// partition databases (a's p1 and p3, then b's p2).
struct Several {
    rt: tokio::runtime::Runtime,
    ports: [u16; 3],
    stops: Vec<tokio::sync::oneshot::Sender<()>>,
    dbs: Vec<pigeonhole::Pigeonhole>,
}

impl Several {
    fn start(limits: crate::serve::config::Limits) -> Self {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let ports: Vec<u16> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().port())
            .collect();
        let ports = [ports[0], ports[1], ports[2]];
        let map = two_on_a(&ports);
        let mut stops = Vec::new();
        let mut dbs = Vec::new();
        for (l, (id, locals)) in
            listeners
                .into_iter()
                .zip([("a", vec!["p1", "p3"]), ("b", vec!["p2"]), ("c", vec![])])
        {
            let dir = test_dir();
            super::super::write_map(&dir, &super::super::map::canonical_json(&map)).unwrap();
            let locals = locals.into_iter().map(|p| (p, None)).collect();
            let (stop, opened) = data_node_many(&rt, &dir, id, locals, l, "", limits, false);
            stops.push(stop);
            dbs.extend(opened);
        }
        Self {
            rt,
            ports,
            stops,
            dbs,
        }
    }
}

impl Drop for Several {
    fn drop(&mut self) {
        self.stops.clear();
        for db in self.dbs.drain(..) {
            let _ = db.close();
        }
    }
}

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
fn a_node_serves_each_of_its_partitions_through_any_entry_node() {
    let t = Several::start(crate::serve::server_tests::limits());
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        // One row in each partition, written through each node, read through each.
        for (entry, row) in [(c, "alice"), (a, "hank"), (b, "zed")] {
            put(entry, row, row).await;
        }
        for entry in [a, b, c] {
            for row in ["alice", "hank", "zed"] {
                assert_eq!(
                    get_row(entry, row).await.unwrap(),
                    Some(row.into()),
                    "{row}"
                );
            }
        }
        // p1 and p3 are both a's, but two partitions: a batch across them is refused.
        let e = data(c)
            .await
            .batch(crate::serve::proto::BatchRequest {
                replication: 0,
                rows: vec![put_row("bob", "x"), put_row("yan", "y")],
                durability: 0,
            })
            .await
            .unwrap_err();
        assert_eq!(code(&e), "CrossPartition", "{e}");
        // A fan-out scan and multi-get read all three, in key order.
        let mut pages = data(c)
            .await
            .scan(ScanRequest {
                table: "users".into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let mut keys = Vec::new();
        while let Some(page) = pages.message().await.unwrap() {
            keys.extend(page.rows.iter().map(|r| r.key.to_vec()));
        }
        assert_eq!(keys, [b"alice".to_vec(), b"hank".to_vec(), b"zed".to_vec()]);
        let got = data(b)
            .await
            .multi_get(MultiGetRequest {
                table: "users".into(),
                keys: vec![b"zed".to_vec().into(), b"alice".to_vec().into()],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let keys: Vec<_> = got.rows.iter().map(|r| r.key.to_vec()).collect();
        assert_eq!(keys, [b"alice".to_vec(), b"zed".to_vec()]);
    });
    // Each row is in its own partition's file only, a's two included.
    let (p1, p3, p2) = (&t.dbs[0], &t.dbs[1], &t.dbs[2]);
    assert_eq!(cell(p1, "alice"), Some(b"alice".to_vec()));
    assert_eq!(cell(p3, "zed"), Some(b"zed".to_vec()));
    assert_eq!(cell(p2, "hank"), Some(b"hank".to_vec()));
    for (db, other) in [(p1, "zed"), (p3, "alice"), (p1, "hank"), (p3, "hank")] {
        assert_eq!(cell(db, other), None, "{other}");
    }
}

#[test]
fn sessions_and_snapshots_live_on_their_own_partition_of_a_node() {
    // Three sessions per token on a node, across its partitions.
    let mut limits = crate::serve::server_tests::limits();
    limits.leases.max_per_token = 3;
    let t = Several::start(limits);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        put(c, "zed", "1").await;
        put(c, "alice", "1").await;
        // A transaction on p3, a's second partition, through every node.
        let id = begin(b, "zed", None).await.unwrap();
        assert!(id.starts_with("p3:"), "{id}");
        txn_write(c, &id, vec![put_row("zoe", "2")], None)
            .await
            .unwrap();
        // The same id under a's other partition is no session: each has its own table.
        let as_p1 = id.replacen("p3:", "p1:", 1);
        let e = commit(a, &as_p1, None).await.unwrap_err();
        assert_eq!(code(&e), "NotFound", "{e}");
        commit(a, &id, None).await.unwrap();
        assert_eq!(get_row(b, "zoe").await.unwrap(), Some(b"2".to_vec()));
        // A snapshot on p1, read through a scan at it from another node (a's p1 pinned for
        // the stream), after a write it mustn't see.
        let snap = snapshots(c)
            .await
            .open(OpenSnapshotRequest {
                durable: false,
                route: Some(RoutingKey {
                    key: Some(routing_key::Key::Partition("p1".into())),
                }),
            })
            .await
            .unwrap()
            .into_inner()
            .snapshot_id;
        put(a, "alice", "2").await;
        let mut pages = data(b)
            .await
            .scan(ScanRequest {
                table: "users".into(),
                range: Some(KeyRange {
                    range: Some(key_range::Range::Prefix(b"al".to_vec().into())),
                }),
                selection: Some(Selection {
                    snapshot_id: snap.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let mut values = Vec::new();
        while let Some(page) = pages.message().await.unwrap() {
            values.extend(
                page.rows
                    .iter()
                    .flat_map(|r| r.cells.iter().map(|c| c.value.to_vec())),
            );
        }
        assert_eq!(values, [b"1".to_vec()]);
        // a holds, for this token: p1's snapshot, and now a transaction on p1, then one on
        // p3. p3's committed transaction's record no longer counts (#2253), so that's a's cap
        // of 3, across both partitions, and another on p3 is refused; b's p2 counts on its
        // own.
        let _p1 = begin(c, "alice", None).await.unwrap();
        let _p3 = begin(b, "zed", None).await.unwrap();
        let e = begin(b, "zoe", None).await.unwrap_err();
        assert_eq!(code(&e), "Overloaded", "{e}");
        assert!(e.message().contains("per-token"), "{e}");
        begin(c, "hank", None).await.unwrap();
    });
}

#[test]
fn a_feed_through_any_node_follows_every_partition_of_a_node() {
    let t = Several::start(crate::serve::server_tests::limits());
    let [a, _, c] = t.ports;
    t.rt.block_on(async {
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{c}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut events = FeedClient::new(channel)
            .subscribe(SubscribeRequest {
                tables: vec!["users".into()],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        for row in ["alice", "hank", "zed"] {
            put(a, row, "1").await;
        }
        let mut seen = std::collections::BTreeSet::new();
        while seen.len() < 3 {
            let e: FeedEvent = tokio::time::timeout(Duration::from_secs(10), events.message())
                .await
                .expect("a commit within 10 s")
                .unwrap()
                .unwrap();
            if let Some(feed_event::Event::Commit(_)) = e.event {
                seen.insert(e.partition);
            }
        }
        assert_eq!(seen.into_iter().collect::<Vec<_>>(), ["p1", "p2", "p3"]);
    });
}

#[test]
fn a_nodes_metrics_label_each_of_its_partitions() {
    let t = Several::start(crate::serve::server_tests::limits());
    let text = t.rt.block_on(async {
        let channel =
            tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", t.ports[0]))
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
    });
    for p in ["p1", "p3"] {
        let label = format!("pigeonhole_partition=\"{p}\"");
        for family in [
            "pigeonhole_serve_partition_unpinned_shard_threads",
            "pigeonhole_serve_partition_unpinned_compaction_threads",
            "pigeonhole_serve_partition_memtable_bytes",
            "pigeonhole_serve_partition_block_cache_bytes",
            "pigeonhole_serve_partition_row_cache_bytes",
        ] {
            assert!(
                text.lines()
                    .any(|l| l.starts_with(family) && l.contains(&label)),
                "{family} for {p}:\n{text}"
            );
        }
    }
    assert!(!text.contains("pigeonhole_partition=\"p2\""), "{text}");
}

#[test]
fn a_partition_that_fails_to_open_fails_the_node_and_closes_the_others() {
    // cli692's M2: p1 opens, p3's file is missing; the node refuses to start, naming p3,
    // and p1 is closed again (so it opens once more, where an open handle would hold it).
    let dir = test_dir();
    test_partition(&dir, "p1").close().unwrap();
    let mine = [("p1".to_owned(), 1), ("p3".to_owned(), 1)];
    let shares = crate::serve::placement::split(2, 2, 2);
    let mut log = Vec::new();
    let Err(e) = super::super::open_partitions(
        &dir,
        Some("c1"),
        &mine,
        false,
        super::super::Budget {
            shares: &shares,
            reserved: None,
            memories: None,
        },
        |_, _| pigeonhole::Options::default(),
        &mut log,
    ) else {
        panic!("a missing partition opened");
    };
    let e = format!("{e:?}");
    assert!(e.contains("p3"), "{e}");
    pigeonhole::Pigeonhole::open(dir.join("p1.phdb"), pigeonhole::Options::default())
        .unwrap()
        .close()
        .unwrap();
}

#[test]
fn a_partition_stamped_past_the_maps_epoch_is_left_unopened_and_the_node_starts() {
    // audit120's P2-C4: an in-place restore stamped p3 to epoch 2 here and stopped before
    // its map was set (the map still says 1). The node starts with p1, leaves p3 unopened
    // and says so, so the restore's rerun can reach it. A file behind the map's epoch still
    // fails the node (cli692's M2): that copy was moved past.
    let dir = test_dir();
    test_partition(&dir, "p1").close().unwrap();
    let p3 = test_partition(&dir, "p3");
    super::super::identity::write(
        &p3,
        &super::super::identity::Identity {
            cluster_id: "c1".into(),
            partition_id: "p3".into(),
            epoch: 2,
        },
    )
    .unwrap();
    p3.close().unwrap();
    let shares = crate::serve::placement::split(2, 2, 2);
    let open = |mine: &[(String, u64)], log: &mut Vec<u8>| {
        super::super::open_partitions(
            &dir,
            Some("c1"),
            mine,
            false,
            super::super::Budget {
                shares: &shares,
                reserved: None,
                memories: None,
            },
            |_, _| pigeonhole::Options::default(),
            log,
        )
    };
    let mut log = Vec::new();
    let opened = open(&[("p1".to_owned(), 1), ("p3".to_owned(), 1)], &mut log)
        .unwrap_or_else(|e| panic!("the node failed to start: {e:?}"));
    let ids: Vec<&str> = opened.iter().map(|o| o.id.as_str()).collect();
    assert_eq!(ids, ["p1"]);
    let log = String::from_utf8(log).unwrap();
    assert!(
        log.contains("partition p3: its file is stamped at an epoch above the map's 1"),
        "{log}"
    );
    for o in opened {
        o.db.close().unwrap();
    }
    // Behind the map (it says 3): still a failure.
    let mut log = Vec::new();
    let Err(e) = open(&[("p1".to_owned(), 1), ("p3".to_owned(), 3)], &mut log) else {
        panic!("a file behind the map's epoch opened");
    };
    assert!(format!("{e:?}").contains("p3"), "{e:?}");
}

#[test]
fn a_partitions_share_of_the_budget_keeps_its_feeds_shard_count() {
    // ICR 0132 through 8a's split: a partition whose change feed recorded 3 shards keeps
    // them under a share of 1, rather than being resharded and its feed's history ended.
    let dir = test_dir();
    let db = pigeonhole::Pigeonhole::open(
        dir.join("p1.phdb"),
        pigeonhole::Options::default()
            .create_if_missing(true)
            .shards(3)
            .change_feed(pigeonhole::FeedRetention::bytes(1 << 20)),
    )
    .unwrap();
    identity::write(
        &db,
        &identity::Identity {
            cluster_id: "c1".into(),
            partition_id: "p1".into(),
            epoch: 1,
        },
    )
    .unwrap();
    db.close().unwrap();
    let share = crate::serve::placement::split(1, 1, 1)[0];
    assert_eq!(share.shards, 1);
    let mine = [("p1".to_owned(), 1)];
    let mut log = Vec::new();
    let opened = super::super::open_partitions(
        &dir,
        Some("c1"),
        &mine,
        false,
        super::super::Budget {
            shares: &[share],
            reserved: None,
            // 1 GiB planned for the share's 1 shard (cli692's F2 on #1718).
            memories: Some(&[crate::serve::placement::Memory::of(1 << 30, 1).unwrap()]),
        },
        |share, memory| {
            let o = super::super::partition_options(
                crate::serve::config::ShardSpin::Micros(0).apply(pigeonhole::Options::default()),
                share,
            );
            memory.map_or(o.clone(), |m| m.apply(o))
        },
        &mut log,
    )
    .unwrap();
    assert_eq!(opened[0].db.info().unwrap().shards, 3);
    // Its memory was resized for the 3 shards it kept, within the same 1 GiB: the memtables
    // at 64 MiB for each of the 3, not for 1 (cli692's F2 on #1718).
    let m = opened[0].memory;
    assert_eq!(m.shards, 3);
    assert_eq!(m.bytes(), 1 << 30);
    assert_eq!(
        m.memtables(),
        3 * crate::serve::placement::MEMTABLE_PER_SHARD
    );
    // The startup line reports its threads.
    let log = String::from_utf8(log).unwrap();
    assert!(log.contains("phdb serve: partition p1: "), "{log}");
    assert!(log.contains("201326592 bytes of memtables"), "{log}");
    for o in opened {
        o.db.close().unwrap();
    }
}

#[test]
fn a_nodes_session_gauges_count_every_partitions_sessions() {
    // cli692's F1 on #1718: a's sessions live in its partitions' tables, and its gauges
    // count them all.
    let t = Several::start(crate::serve::server_tests::limits());
    let [a, b, c] = t.ports;
    let text = t.rt.block_on(async {
        // A transaction on p3 and one on p1, both a's; one on p2, b's.
        begin(c, "zed", None).await.unwrap();
        begin(b, "alice", None).await.unwrap();
        begin(a, "hank", None).await.unwrap();
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{a}"))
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
    });
    assert!(
        text.lines()
            .any(|l| l == "pigeonhole_serve_sessions{kind=\"transaction\"} 2"),
        "{text}"
    );
}

#[test]
fn a_nodes_feed_limits_are_the_nodes_across_its_partitions() {
    // The coordinator's call on cli692's S1 on #1718: --max-feed-hubs (like
    // --feed-ring-bytes and --max-catch-up) is the node's. A feed through c needs a hub on
    // each of a's two partitions; with one hub allowed per node, the second is refused,
    // where per-partition limits would have let both open.
    let mut limits = crate::serve::server_tests::limits();
    limits.max_feed_hubs = 1;
    let t = Several::start(limits);
    let c = t.ports[2];
    let refused = t.rt.block_on(async {
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{c}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        // The refusal comes at the call, or (a part joining its hub in its own task) as the
        // stream's end: either way, never a working stream.
        match FeedClient::new(channel)
            .subscribe(SubscribeRequest {
                tables: vec!["users".into()],
                ..Default::default()
            })
            .await
        {
            Err(e) => e,
            Ok(stream) => {
                let mut stream = stream.into_inner();
                loop {
                    match tokio::time::timeout(Duration::from_secs(10), stream.message())
                        .await
                        .expect("the stream ends within 10 s")
                    {
                        Ok(Some(_)) => {}
                        Ok(None) => panic!("the stream ended without an error"),
                        Err(e) => break e,
                    }
                }
            }
        }
    });
    assert!(refused.message().contains("--max-feed-hubs"), "{refused}");
}

/// perf287's g75 on #1482: with several partitions, every partition's shards are pinned
/// before any compaction thread, so they take the first CPUs of the pin order together, and
/// the node's compaction CPUs (reserved after them) hold every partition's compaction
/// threads, confined. Opened one after another without the reservation, the second
/// partition's shard would pin after the first's compaction thread. Linux only: elsewhere
/// nothing pins.
///
/// Pin plans are claimed process-wide, so in the lib test binary every other test that
/// opens a pinned database (any number of them) moves the pin order under this one, or
/// leaves too few free CPUs for its shards, and an engine whose shards can't pin runs its
/// compaction threads unconfined (cli692's F3 on #1718). So the test runs in a child
/// process of the test binary filtered to it alone, where its claims are the only ones
/// (#1741).
#[cfg(target_os = "linux")]
#[test]
fn a_nodes_shards_pin_together_before_its_compaction_threads() {
    run_alone(
        module_path!(),
        "a_nodes_shards_pin_together_before_its_compaction_threads",
        shards_pin_together_alone,
    );
}

/// The test's body, run in a process where no other test claims CPUs.
#[cfg(target_os = "linux")]
fn shards_pin_together_alone() {
    let dir = test_dir();
    // One shard each, as their shares plan: a change feed keeps the count it was made with.
    for p in ["p1", "p3"] {
        test_partition_with(&dir, p, pigeonhole::Options::default().shards(1))
            .close()
            .unwrap();
    }
    // The pin order's first three free CPUs, as the node would plan them, released before
    // the node plans: a plan holds its CPUs until it's dropped.
    let order: Vec<usize> = match pigeonhole_io::sys::pin_plan(3) {
        Ok(plan) => (0..3).filter_map(|i| plan.cpu(i)).collect(),
        // No hard affinity, a quota, or too few CPUs: nothing pins.
        Err(_) => return,
    };
    // Two partitions of one shard each, and the node's one compaction thread.
    let shares = crate::serve::placement::split(2, 1, 2);
    let reserved = crate::serve::placement::compaction_reserve(&shares, 1)
        .expect("the CPUs a plan of three just had are free");
    assert_eq!(reserved, [order[2]]);
    let mine = [("p1".to_owned(), 1), ("p3".to_owned(), 1)];
    let mut log = Vec::new();
    let opened = super::super::open_partitions(
        &dir,
        Some("c1"),
        &mine,
        false,
        super::super::Budget {
            shares: &shares,
            reserved: Some(&reserved),
            memories: None,
        },
        |share, _| {
            pigeonhole::Options::default()
                .default_shards(share.shards)
                .compaction_cores(share.compaction)
        },
        &mut log,
    )
    .unwrap();
    let mut shards: Vec<usize> = opened
        .iter()
        .flat_map(|o| o.db.pinned_shard_cpus())
        .collect();
    shards.sort_unstable();
    let mut first_two = order[..2].to_vec();
    first_two.sort_unstable();
    let confined: Vec<(Vec<usize>, u64)> = opened
        .iter()
        .map(|o| {
            (
                o.db.pinned_compaction_cpus(),
                o.db.engine_metrics().threads_confined,
            )
        })
        .collect();
    for o in opened {
        o.db.close().unwrap();
    }
    let log = String::from_utf8_lossy(&log);
    assert_eq!(shards, first_two, "{log}");
    assert_eq!(confined, [(vec![], 1), (vec![], 1)], "{log}");
}

/// A schema change through the map reaches every partition a node holds, each through its
/// own service (simp724's N1 on #1720): a table placed over a's p1 and p3 is made in both
/// files, and dropped from both, and a's `Status` reports each one's reconcile.
#[test]
fn a_schema_change_reconciles_every_partition_on_a_node() {
    use crate::serve::proto::{
        CreateTableRequest, DropTableRequest, FamilySpec, TablePlacementRequest,
        schema_client::SchemaClient,
    };
    let several = Several::start(crate::serve::server_tests::limits());
    let (ports, dbs) = (several.ports, &several.dbs);
    let has = |db: &pigeonhole::Pigeonhole, t: &str| db.tables().iter().any(|n| n == t);
    several.rt.block_on(async {
        let schema = |port: u16| async move {
            let channel =
                tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
                    .unwrap()
                    .connect()
                    .await
                    .unwrap();
            SchemaClient::new(channel)
        };
        // Through b, which holds neither: `orders` split at "k" over a's p1 and p3.
        let made = schema(ports[1])
            .await
            .create_table(CreateTableRequest {
                name: "orders".into(),
                families: vec![FamilySpec {
                    name: "f".into(),
                    ..Default::default()
                }],
                if_missing: false,
                placement: Some(TablePlacementRequest {
                    group: String::new(),
                    splits: vec![b"k".to_vec().into()],
                    partitions: vec!["p1".into(), "p3".into()],
                }),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(made.unreconciled.is_empty(), "{made:?}");
        // dbs: a's p1 and p3, then b's p2.
        assert!(has(&dbs[0], "orders"), "p1 on a");
        assert!(has(&dbs[1], "orders"), "p3 on a");
        assert!(!has(&dbs[2], "orders"), "p2 on b");
        let status = client(ports[0])
            .await
            .status(StatusRequest::default())
            .await
            .unwrap()
            .into_inner();
        for p in ["p1", "p3"] {
            let lp = status.partitions.iter().find(|lp| lp.id == p).unwrap();
            assert_eq!(lp.reconciled_version, status.map_version, "{lp:?}");
            assert!(lp.reconcile_errors.is_empty(), "{lp:?}");
        }
        // Dropped through c, which only routes: gone from both of a's files.
        schema(ports[2])
            .await
            .drop_table(DropTableRequest {
                name: "orders".into(),
            })
            .await
            .unwrap();
        assert!(!has(&dbs[0], "orders") && !has(&dbs[1], "orders"));
    });
}

/// cli692's N6 on #1718: with `--shards` below the partition count, `split` gives every
/// partition one shard anyway, so the node's compaction CPUs are reserved after that sum,
/// not after `--shards`: one CPU after three shards for `--shards 2` over three partitions,
/// never one the third partition's shard pins on. Linux only, alone in its process (pin
/// plans are process-wide, #1741).
#[cfg(target_os = "linux")]
#[test]
fn the_compaction_reserve_follows_the_shards_the_partitions_get() {
    run_alone(
        module_path!(),
        "the_compaction_reserve_follows_the_shards_the_partitions_get",
        reserve_after_the_shares_alone,
    );
}

#[cfg(target_os = "linux")]
fn reserve_after_the_shares_alone() {
    // The pin order's first four free CPUs, released before the reserve plans.
    let order: Vec<usize> = match pigeonhole_io::sys::pin_plan(4) {
        Ok(plan) => (0..4).filter_map(|i| plan.cpu(i)).collect(),
        Err(why) => {
            println!("skipped: nothing pins here ({})", why.as_str());
            return;
        }
    };
    let shares = crate::serve::placement::split(2, 1, 3);
    assert_eq!(shares.iter().map(|s| s.shards).sum::<usize>(), 3);
    let reserved = crate::serve::placement::compaction_reserve(&shares, 1)
        .expect("the CPUs a plan of four just had are free");
    assert_eq!(
        reserved,
        [order[3]],
        "after the three shards {:?}",
        &order[..3]
    );
}

#[test]
fn a_spanning_transactions_branch_on_its_homes_node_is_a_local_call() {
    // D329: home p3 on node a, with a branch on p1 (node a too: a local call) and one on p2
    // (node b), committed together; then a node-limited --txn-max-branches is refused at
    // the branch past it, the transaction still usable.
    let mut limits = crate::serve::server_tests::limits();
    limits.txn_max_branches = 1;
    let settle = settle_bound(&limits);
    let t = Several::start(limits);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        let begin = |port: u16| async move {
            txns(port)
                .await
                .begin(crate::serve::proto::BeginRequest {
                    durability: 0,
                    route: route_row("zed"),
                    spans_partitions: true,
                })
                .await
                .unwrap()
                .into_inner()
                .txn_id
        };
        let id = begin(b).await;
        assert!(id.starts_with("p3:h"), "{id}");
        // p1's row (a local branch on a) is fine; p2's would be the second branch.
        txn_write(
            c,
            &id,
            vec![put_row("alice", "1"), put_row("zed", "1")],
            None,
        )
        .await
        .unwrap();
        let e = txn_write(c, &id, vec![put_row("hank", "1")], None)
            .await
            .unwrap_err();
        assert_eq!(code(&e), "FailedPrecondition", "{e}");
        let reply = txns(a)
            .await
            .commit(crate::serve::proto::TxnCommitRequest {
                replication: 0,
                txn_id: id.clone(),
                rows: Vec::new(),
            })
            .await
            .unwrap()
            .into_inner();
        let parts: Vec<(&str, bool)> = reply
            .parts
            .iter()
            .map(|p| (p.partition.as_str(), p.applied))
            .collect();
        // The reply waits for p1's decide only until the request deadline: on a slow runner
        // p1 reads `applied: false`, still committed, and the decide task or the resolver
        // applies it (#2147). The home's share is applied either way.
        assert!(matches!(parts[..], [("p3", true), ("p1", _)]), "{reply:?}");
        eventually_within(settle, "p1's share to apply", async || {
            get_row(c, "alice").await.unwrap() == Some(b"1".to_vec())
        })
        .await;
        assert_eq!(get_row(c, "zed").await.unwrap(), Some(b"1".to_vec()));
        assert_eq!(get_row(c, "hank").await.unwrap(), None);
    });
}

/// How long a spanning commit's branch may take to settle after its commit answered: the
/// decide round runs to the request deadline, then the resolver asks after its delay; plus
/// a margin for a stalled runner (#2147).
fn settle_bound(limits: &crate::serve::config::Limits) -> std::time::Duration {
    limits.request_timeout + limits.txn_resolve_delay + std::time::Duration::from_secs(10)
}

/// A spanning transaction begun through `port` with its home at "zed" (p3, node a).
async fn begin_spanning(port: u16) -> String {
    txns(port)
        .await
        .begin(crate::serve::proto::BeginRequest {
            durability: 0,
            route: route_row("zed"),
            spans_partitions: true,
        })
        .await
        .unwrap()
        .into_inner()
        .txn_id
}

#[test]
fn a_spanning_transactions_branches_are_renewed_by_its_other_calls() {
    // audit120's M2 and the design's S4: a branch idle past --txn-idle-ms while the
    // transaction works elsewhere is renewed by those calls, so the commit has its write;
    // without it the branch would expire and its write be lost.
    let mut limits = crate::serve::server_tests::limits();
    limits.leases.txn_idle = std::time::Duration::from_millis(800);
    let t = Several::start(limits);
    let [_, b, c] = t.ports;
    t.rt.block_on(async {
        let id = begin_spanning(b).await;
        txn_write(
            c,
            &id,
            vec![put_row("hank", "1"), put_row("alice", "1")],
            None,
        )
        .await
        .unwrap();
        // Two and a half idle leases of calls on the home alone.
        for _ in 0..10 {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            txn_get(c, &id, "zed").await.unwrap();
        }
        let reply = txns(c)
            .await
            .commit(crate::serve::proto::TxnCommitRequest {
                replication: 0,
                txn_id: id.clone(),
                rows: vec![put_row("zed", "1")],
            })
            .await
            .unwrap()
            .into_inner();
        assert!(reply.parts.iter().all(|p| p.applied), "{reply:?}");
        assert_eq!(get_row(c, "hank").await.unwrap(), Some(b"1".to_vec()));
        assert_eq!(get_row(c, "alice").await.unwrap(), Some(b"1".to_vec()));
    });
}

#[test]
fn a_read_only_branchs_hold_whose_release_never_comes_expires() {
    // audit120's M4: a home lost in its release round leaves its branches' holds; each goes
    // at twice the request timeout, and its row takes writes again.
    use crate::serve::cluster::spanning::seams;
    let mut limits = crate::serve::server_tests::limits();
    limits.request_timeout = std::time::Duration::from_millis(800);
    // The hold's lifetime, plus a margin for a stalled runner (#2147).
    let expiry = 2 * limits.request_timeout + std::time::Duration::from_secs(10);
    let t = Several::start(limits);
    let [_, b, c] = t.ports;
    t.rt.block_on(async {
        put(c, "hank", "0").await;
        let id = begin_spanning(b).await;
        txn_get(c, &id, "hank").await.unwrap();
        let pause = seams::pause(&id, seams::Step::Release);
        let task = {
            let id = id.clone();
            tokio::spawn(async move {
                txns(c)
                    .await
                    .commit(crate::serve::proto::TxnCommitRequest {
                        replication: 0,
                        txn_id: id,
                        rows: Vec::new(),
                    })
                    .await
            })
        };
        pause.reached.notified().await;
        // p2 holds hank now: a write is refused.
        let e = data(c)
            .await
            .mutate(crate::serve::proto::MutateRequest {
                replication: 0,
                writes: Some(put_row("hank", "1")),
                durability: 0,
            })
            .await
            .unwrap_err();
        assert_eq!(code(&e), "Busy", "{e}");
        // The home abandons its round: the hold is never released, so it expires.
        pause.go.send(true).unwrap();
        let e = task.await.unwrap().unwrap_err();
        assert_eq!(code(&e), "Conflict", "{e}");
        eventually_within(expiry, "the hold to expire", async || {
            data(c)
                .await
                .mutate(crate::serve::proto::MutateRequest {
                    replication: 0,
                    writes: Some(put_row("hank", "1")),
                    durability: 0,
                })
                .await
                .is_ok()
        })
        .await;
    });
}

/// `row`'s writes with one that carries no operation: refused where it's decoded.
fn bad_row(row: &str) -> crate::serve::proto::RowWrites {
    let mut w = put_row(row, "x");
    w.writes.push(crate::serve::proto::Write { op: None });
    w
}

/// `row`'s increment of the counter `n:c` by `delta`.
pub(super) fn incr_row(row: &str, delta: i64) -> crate::serve::proto::RowWrites {
    use crate::serve::proto::{Incr, RowKey, RowWrites, Write, write};
    RowWrites {
        row: Some(RowKey {
            table: "users".into(),
            row: row.as_bytes().to_vec().into(),
        }),
        writes: vec![Write {
            op: Some(write::Op::Incr(Incr {
                family: "n".into(),
                qualifier: b"c".to_vec().into(),
                timestamp: None,
                delta,
            })),
        }],
    }
}

/// `row`'s counter `n:c` through `port` (0 when absent).
pub(super) async fn counter(port: u16, row: &str) -> i64 {
    let reply = data(port)
        .await
        .get(crate::serve::proto::GetRequest {
            table: "users".into(),
            row: row.as_bytes().to_vec().into(),
            family: "n".into(),
            qualifier: b"c".to_vec().into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    reply.cell.map_or(0, |c| {
        i64::from_le_bytes(c.value[..8].try_into().expect("a counter's 8 bytes"))
    })
}

/// Adds the counter family `n` to `users` through `port`, then waits until every node's
/// partitions have taken that map.
pub(super) async fn add_counter(ports: &[u16], port: u16) {
    use crate::serve::proto::schema_client::SchemaClient;
    use crate::serve::proto::{
        Aggregation, AggregationKind, CreateTableRequest, FamilySpec, family_spec,
    };
    let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    SchemaClient::new(channel)
        .create_table(CreateTableRequest {
            name: "users".into(),
            families: vec![FamilySpec {
                name: "n".into(),
                kind: Some(family_spec::Kind::Aggregate(Aggregation {
                    kind: AggregationKind::Sum as i32,
                    ..Default::default()
                })),
                ..Default::default()
            }],
            if_missing: true,
            placement: None,
        })
        .await
        .unwrap();
    let want = version(port).await;
    for &p in ports {
        eventually("every partition to take the map with n", async || {
            client(p)
                .await
                .status(StatusRequest {
                    open_only: Default::default(),
                    held_prepare_shares: false,
                })
                .await
                .unwrap()
                .into_inner()
                .partitions
                .iter()
                .all(|lp| lp.reconciled_version >= want)
        })
        .await;
    }
}

#[test]
fn a_spanning_call_is_all_or_nothing_like_one_nodes() {
    // audit120's M3b: rows a call already sent to a branch can't be applied twice by a
    // retry. What the home could refuse is checked before any row goes out; a failure after
    // that ends the transaction.
    let limits = crate::serve::server_tests::limits();
    let settle = settle_bound(&limits);
    let t = Several::start(limits);
    let [_, b, c] = t.ports;
    let commit = |id: String, rows| async move {
        txns(c)
            .await
            .commit(crate::serve::proto::TxnCommitRequest {
                txn_id: id,
                rows,
                replication: 0,
            })
            .await
    };
    t.rt.block_on(async {
        // An increment, so applying alice's row twice would show (audit120's note on #2062).
        add_counter(&t.ports, c).await;
        // A bad home row: refused before alice's row went to p1; the transaction goes on,
        // and its corrected commit counts alice's increment once.
        let id = begin_spanning(b).await;
        let e = commit(id.clone(), vec![incr_row("alice", 1), bad_row("zed")])
            .await
            .unwrap_err();
        assert_eq!(code(&e), "InvalidArgument", "{e}");
        // A forward that times out on a slow runner answers `OutcomeUnknown` ("the write may
        // have been applied"): the transaction's outcome then says what was decided (#2147).
        match commit(id.clone(), vec![incr_row("alice", 1), put_row("zed", "1")]).await {
            Ok(_) => {}
            Err(e) if code(&e) == "OutcomeUnknown" => committed_after(c, &id, settle, &e).await,
            Err(e) => panic!("the corrected commit: {e}"),
        }
        eventually_within(settle, "alice's increment to apply", async || {
            counter(c, "alice").await != 0
        })
        .await;
        assert_eq!(counter(c, "alice").await, 1, "counted once");
        assert_eq!(get_row(c, "zed").await.unwrap(), Some(b"1".to_vec()));
        // A bad row for the second branch (p2), after p1 took its rows: the transaction
        // ends, its retry answers that outcome, and p1's row is never committed.
        let id = begin_spanning(b).await;
        let e = commit(id.clone(), vec![put_row("bob", "1"), bad_row("hank")])
            .await
            .unwrap_err();
        assert_eq!(code(&e), "InvalidArgument", "{e}");
        let e = commit(id.clone(), vec![put_row("bob", "1"), put_row("hank", "1")])
            .await
            .unwrap_err();
        assert_eq!(code(&e), "InvalidArgument", "the recorded outcome: {e}");
        assert_eq!(get_row(c, "bob").await.unwrap(), None);
        assert_eq!(get_row(c, "hank").await.unwrap(), None);
        // p1's branch was aborted: bob takes a plain write at once.
        put(c, "bob", "2").await;
        assert_eq!(counter(c, "alice").await, 1, "still counted once");
    });
}

/// Waits up to `limit` for `id`'s outcome, through `port`, to be decided, and requires it
/// committed: `first` (a commit's ambiguous answer) is in the panic. An `Outcome` call that
/// fails (it crosses the hop that just timed out) counts as not decided yet; the last
/// answer is in the panic (perf287 on #2175).
async fn committed_after(port: u16, id: &str, limit: std::time::Duration, first: &tonic::Status) {
    use crate::serve::proto::TxnOutcomeState as St;
    let until = tokio::time::Instant::now() + limit;
    let mut last = String::from("no answer yet");
    while tokio::time::Instant::now() < until {
        match super::spanning::outcome(port, id).await {
            Ok(r) if r.state() == St::InProgress => last = "IN_PROGRESS".into(),
            Ok(r) => {
                assert_eq!(r.state(), St::Committed, "after {first}: {r:?}");
                return;
            }
            Err(e) => last = format!("Outcome failed: {e}"),
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("the outcome after {first} was never decided within {limit:?}; last: {last}");
}
