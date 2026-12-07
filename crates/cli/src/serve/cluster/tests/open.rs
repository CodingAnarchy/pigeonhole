//! Opening a partition on a running node (D317 ticket 6, §3): a map that gives a node a
//! partition it doesn't have open opens it, fenced, and that map, naming the node at the
//! file's epoch, unfences it: the node serves it at once, its schema the map's.

use super::*;
use crate::serve::proto::{
    CreateTableRequest, FamilySpec, LocalPartitionState, TablePlacementRequest,
    schema_client::SchemaClient,
};

#[test]
fn a_map_that_gives_a_node_a_partition_opens_it_and_it_serves() {
    // a serves p1, b p2; c only routes, with p3's file in its directory.
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: [u16; 3] = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
    let mut map = the_map(1, &ports);
    map.partitions.retain(|p| p.id != "p3");
    let dirs = [test_dir(), test_dir(), test_dir()];
    // One shard: a light open, so the wait below measures the open path, not a slow
    // engine under the whole module's load.
    test_partition_with(&dirs[2], "p3", pigeonhole::Options::default().shards(1))
        .close()
        .unwrap();
    let mut stops = Vec::new();
    let mut dbs = Vec::new();
    for ((l, dir), (id, local)) in
        listeners
            .into_iter()
            .zip(&dirs)
            .zip([("a", Some("p1")), ("b", Some("p2")), ("c", None)])
    {
        super::super::write_map(dir, &super::super::map::canonical_json(&map)).unwrap();
        let (stop, db) = data_node_tokens(&rt, dir, id, local, l, "");
        stops.push(stop);
        dbs.extend(db);
    }
    let [a, b, c] = ports;
    rt.block_on(async {
        // Version 2 gives c partition p3, through a, the writer.
        client(a)
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: 1,
                map: Some(the_map(2, &ports)),
                copies: Vec::new(),
            })
            .await
            .unwrap();
        eventually("c to open p3 and serve it", async || {
            client(c)
                .await
                .status(StatusRequest::default())
                .await
                .unwrap()
                .into_inner()
                .partitions
                .iter()
                .any(|lp| lp.id == "p3" && lp.state() == LocalPartitionState::Serving)
        })
        .await;
        // A table placed on p3 alone, through b: c's p3 takes it, and its rows.
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{b}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        SchemaClient::new(channel)
            .create_table(CreateTableRequest {
                name: "items".into(),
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
            .unwrap();
        // c holds p3: a write through a goes to c, which answers for the table only once
        // it has reconciled to the writer's map (the call answers before then, #1778).
        let want = client(a)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner()
            .map_version;
        eventually("c's p3 to reconcile to the map with items", async || {
            client(c)
                .await
                .status(StatusRequest::default())
                .await
                .unwrap()
                .into_inner()
                .partitions
                .iter()
                .any(|lp| lp.id == "p3" && lp.reconciled_version == want)
        })
        .await;
        let mut w = put_row("pen", "1");
        w.row.as_mut().unwrap().table = "items".into();
        data(a)
            .await
            .mutate(crate::serve::proto::MutateRequest {
                replication: 0,
                writes: Some(w),
                durability: 0,
            })
            .await
            .unwrap();
        let got = data(b)
            .await
            .get(crate::serve::proto::GetRequest {
                table: "items".into(),
                row: b"pen".to_vec().into(),
                family: "f".into(),
                qualifier: b"q".to_vec().into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(got.cell.map(|c| c.value.to_vec()), Some(b"1".to_vec()));
    });
    drop(stops);
    for db in dbs {
        let _ = db.close();
    }
}

/// A partition opened while the node serves pins its shards on the free cores (the
/// coordinator's mask directive): never on an open partition's shard CPU or its SMT
/// sibling. One whose shards don't fit there is refused, not pinned onto a sibling or left
/// unpinned. Linux only (elsewhere nothing pins); alone in its process, since pin claims
/// are process-wide (#1741).
#[cfg(target_os = "linux")]
#[test]
fn a_partition_opened_while_serving_pins_off_the_others_cores_or_is_refused() {
    run_alone(
        module_path!(),
        "a_partition_opened_while_serving_pins_off_the_others_cores_or_is_refused",
        opened_off_the_others_cores_alone,
    );
}

/// #1762: the sweep after a reapply moves every thread that doesn't refresh itself onto the
/// blocking mask, and leaves alone the threads that do (registered as they enter) and the
/// engine's own pins. Linux only; alone in its process, as pin claims are process-wide.
#[cfg(target_os = "linux")]
#[test]
fn the_mask_sweep_moves_other_threads_and_leaves_the_engines_pins() {
    run_alone(
        module_path!(),
        "the_mask_sweep_moves_other_threads_and_leaves_the_engines_pins",
        mask_sweep_alone,
    );
}

#[cfg(target_os = "linux")]
fn mask_sweep_alone() {
    use crate::serve::placement::Placement;
    use std::sync::mpsc;
    let affinity = || -> Vec<usize> {
        let set = nix::sched::sched_getaffinity(nix::unistd::Pid::from_raw(0)).unwrap();
        (0..nix::sched::CpuSet::count())
            .filter(|&c| set.is_set(c).unwrap_or(false))
            .collect()
    };
    let set_mine = |cpus: &[usize]| {
        let mut m = nix::sched::CpuSet::new();
        for &c in cpus {
            m.set(c).unwrap();
        }
        nix::sched::sched_setaffinity(nix::unistd::Pid::from_raw(0), &m).unwrap();
    };
    let all = affinity();
    let dir = test_dir();
    let p1 = test_partition_with(&dir, "p1", pigeonhole::Options::default().shards(1));
    let shards = p1.pinned_shard_cpus();
    if shards.is_empty() {
        println!("skipped: nothing pins here");
        return;
    }
    let placement = Placement::plan(&[&p1], Some(2), Some(2), None, None, true);
    let Some(blocking) = placement.masks.blocking.clone() else {
        println!("skipped: too few free cores for a mask");
        return;
    };
    let mut engine_pins = shards.clone();
    engine_pins.extend(p1.pinned_compaction_cpus());
    // Every thread's affinity now, by id: the engine's pinned threads among them.
    let before: Vec<(i32, Vec<usize>)> = std::fs::read_dir("/proc/self/task")
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().to_str()?.parse().ok())
        .filter_map(|tid: i32| {
            let set = nix::sched::sched_getaffinity(nix::unistd::Pid::from_raw(tid)).ok()?;
            let cpus = (0..nix::sched::CpuSet::count())
                .filter(|&c| set.is_set(c).unwrap_or(false))
                .collect();
            Some((tid, cpus))
        })
        .collect();

    // Three threads, each set up, then held until the sweep has run:
    // - `other`, of ours, that never entered (a backup's, say), on every CPU: moved;
    // - `entered`, which entered as a blocking thread, then widened by hand: left to its
    //   own refresh();
    // - `pinned`, on the shard's CPU, as an engine's pin: left alone;
    // - `stale`, on a mask in force before the reapply that the engine pins now cover whole
    //   (a narrow host, #1762's own case): moved, though it looks like a pin (perf287's S1
    //   on #1871). The sweep is told the pins cover one more CPU, `x`, to make that so.
    let shard = shards[0];
    let Some(x) = all.iter().copied().find(|c| !engine_pins.contains(c)) else {
        println!("skipped: no CPU off the engine's pins");
        return;
    };
    let mut stale_mask = vec![shard, x];
    stale_mask.sort_unstable();
    let previous = crate::serve::placement::RuntimeMasks {
        blocking: Some(stale_mask.clone()),
        ..Default::default()
    };
    let mut covering = engine_pins.clone();
    covering.push(x);
    let (entered_tid, entered_tid_rx) = mpsc::channel();
    // Each sets up, waits until all three have, then holds until the sweep has run.
    let ready = std::sync::Barrier::new(5);
    let go = std::sync::Barrier::new(5);
    let (other, entered, pinned, stale, moved) = std::thread::scope(|scope| {
        let (ready, go, all, placement) = (&ready, &go, &all, &placement);
        let held = move |setup: &dyn Fn()| {
            setup();
            ready.wait();
            go.wait();
            affinity()
        };
        let other = scope.spawn(move || held(&|| set_mine(all)));
        let entered_tid = &entered_tid;
        let entered = scope.spawn(move || {
            held(&|| {
                placement.enter();
                entered_tid.send(nix::unistd::gettid().as_raw()).unwrap();
                set_mine(all);
            })
        });
        let pinned = scope.spawn(move || held(&|| set_mine(&[shard])));
        let stale_mask = &stale_mask;
        let stale = scope.spawn(move || held(&|| set_mine(stale_mask)));
        ready.wait();
        let moved = placement.sweep(&covering, &previous);
        go.wait();
        (
            other.join().unwrap(),
            entered.join().unwrap(),
            pinned.join().unwrap(),
            stale.join().unwrap(),
            moved,
        )
    });
    assert!(
        moved >= 2,
        "the unregistered and stale threads moved: {moved}"
    );
    assert_eq!(
        other, blocking,
        "a thread that doesn't refresh is moved to the blocking mask"
    );
    assert_eq!(entered, all, "a thread that refreshes itself is left to it");
    assert_eq!(pinned, [shard], "an engine-style pin stays");
    assert_eq!(
        stale, blocking,
        "a thread on an old mask the pins now cover is moved, not taken for a pin"
    );
    // Once a registered thread exits its ID is forgotten, since Linux reuses IDs.
    let tid = entered_tid_rx.recv().unwrap();
    assert!(
        !placement.is_registered(tid),
        "an exited thread's ID {tid} is no longer registered"
    );
    // The engine's own pinned threads (D235) are as they were.
    for (tid, cpus) in before
        .iter()
        .filter(|(_, c)| c.iter().all(|x| engine_pins.contains(x)))
    {
        if let Ok(set) = nix::sched::sched_getaffinity(nix::unistd::Pid::from_raw(*tid)) {
            let now: Vec<usize> = (0..nix::sched::CpuSet::count())
                .filter(|&c| set.is_set(c).unwrap_or(false))
                .collect();
            assert_eq!(&now, cpus, "engine thread {tid}'s pin is unchanged");
        }
    }
    p1.close().unwrap();
}

#[cfg(target_os = "linux")]
fn opened_off_the_others_cores_alone() {
    use crate::serve::placement::{Placement, siblings};
    let dir = test_dir();
    let one = || pigeonhole::Options::default().shards(1);
    let p1 = test_partition_with(&dir, "p1", one());
    let held = p1.pinned_shard_cpus();
    if held.is_empty() {
        println!("skipped: nothing pins here");
        return;
    }
    // The node's placement as `run` plans it around p1's shard.
    let placement = Placement::plan(&[&p1], Some(2), Some(2), None, None, true);
    let Some(free) = placement.masks.blocking.clone() else {
        println!("skipped: too few free cores for a mask");
        return;
    };
    // p3 fits on the free cores; p4 has as many shards as they hold, one of which p3 takes.
    test_partition_with(&dir, "p3", one()).close().unwrap();
    test_partition_with(
        &dir,
        "p4",
        pigeonhole::Options::default().shards(free.len()),
    )
    .close()
    .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let part = |id: &str| Partition {
        replica_acks: 0,
        replay_tail: None,
        replica_ack_policy: 0,
        replicas_leaving: Vec::new(),
        replica_acks_failover: None,
        id: id.into(),
        node: "a".into(),
        epoch: 1,
        memory_bytes: 0,
        history_epoch: 0,
        replicas: Vec::new(),
        failover: 0,
        failover_count: 0,
        pinned: Default::default(),
        moves_history: Default::default(),
    };
    let mut map = ClusterMap {
        cluster_id: "c1".into(),
        map_version: 1,
        previous_nodes: Vec::new(),
        nodes: vec![MapNode {
            id: "a".into(),
            address: format!("127.0.0.1:{port}"),
            weight: Default::default(),
            replication_address: Default::default(),
        }],
        partitions: vec![part("p1")],
        tables: vec![TablePlacement {
            name: "users".into(),
            group: String::new(),
            families: Vec::new(),
            splits: Vec::new(),
            partitions: vec!["p1".into()],
            created: 0,
            pinned_ranges: Default::default(),
        }],
        indexes: Vec::new(),
        memory: None,
        writer: String::new(),
        writer_term: 0,
        failover: false,
        failover_rejoin: false,
        failovers: Vec::new(),
        moves: Vec::new(),
        balancer: Default::default(),
        balance: Default::default(),
        balancer_events: Default::default(),
        replay_tails: false,
        adopted_features: Vec::new(),
    };
    super::super::write_map(&dir, &super::super::map::canonical_json(&map)).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (stop, dbs, node) = data_node_placed(
        &rt,
        &dir,
        "a",
        vec![("p1", Some(p1))],
        listener,
        "",
        crate::serve::server_tests::limits(),
        false,
        placement,
        None,
        None,
    );
    map.map_version = 2;
    map.partitions.extend([part("p3"), part("p4")]);
    let shared = node.server.get().unwrap().shared.upgrade().unwrap();
    // p1's feed side on runtimes of its own, entered as the server's are but with no park or
    // unpark hooks, so only the hub's and delivery's own refreshes can move them (perf287's
    // P1 on #1755: a busy hub may never park).
    let feed_rt = {
        let p = Arc::clone(&node.server.get().unwrap().placement);
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("phdb-test-feed")
            .on_thread_start(move || p.enter_feed())
            .enable_all()
            .build()
            .unwrap()
    };
    let hub_rt = {
        let p = Arc::clone(&node.server.get().unwrap().placement);
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("phdb-test-hub")
            .on_thread_start(move || p.enter_hub())
            .enable_all()
            .build()
            .unwrap()
    };
    for part in shared.router.parts() {
        part.feeds
            .run_on(feed_rt.handle().clone(), hub_rt.handle().clone());
    }
    // A subscriber to p1's `users`, and writes to it, so the hub reads and delivers.
    let busy = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let _subscriber = rt.spawn(async move {
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut s = crate::serve::proto::feed_client::FeedClient::new(channel)
            .subscribe(crate::serve::proto::SubscribeRequest {
                tables: vec!["users".into()],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        while let Ok(Some(_)) = s.message().await {}
    });
    let writer = {
        let busy = Arc::clone(&busy);
        rt.spawn(async move {
            let mut i = 0u64;
            while busy.load(std::sync::atomic::Ordering::Relaxed) {
                let _ = data(port)
                    .await
                    .mutate(crate::serve::proto::MutateRequest {
                        replication: 0,
                        writes: Some(put_row(&format!("a{i}"), "1")),
                        durability: 0,
                    })
                    .await;
                i += 1;
            }
        })
    };
    // The process's CPUs, which an unmasked thread gets back.
    let process: Vec<usize> = {
        let set = nix::sched::sched_getaffinity(nix::unistd::Pid::from_raw(0)).unwrap();
        (0..nix::sched::CpuSet::count())
            .filter(|&c| set.is_set(c).unwrap_or(false))
            .collect()
    };
    // A thread's CPUs, by its name.
    let cpus_of = |name: &str| -> Option<Vec<usize>> {
        for task in std::fs::read_dir("/proc/self/task").ok()?.flatten() {
            let comm = std::fs::read_to_string(task.path().join("comm")).unwrap_or_default();
            if comm.trim() == name {
                let tid: i32 = task.file_name().to_string_lossy().parse().ok()?;
                let set = nix::sched::sched_getaffinity(nix::unistd::Pid::from_raw(tid)).ok()?;
                return Some(
                    (0..nix::sched::CpuSet::count())
                        .filter(|&c| set.is_set(c).unwrap_or(false))
                        .collect(),
                );
            }
        }
        None
    };
    // A thread of the server's own, on the free cores before p3 opens: it takes the mask
    // the open reapplies at its next refresh.
    let placement = Arc::clone(&node.server.get().unwrap().placement);
    let (go, wait) = std::sync::mpsc::channel::<()>();
    let worker = {
        let placement = Arc::clone(&placement);
        std::thread::spawn(move || {
            placement.enter();
            wait.recv().unwrap();
            crate::serve::placement::refresh();
            let set = nix::sched::sched_getaffinity(nix::unistd::Pid::from_raw(0)).unwrap();
            (0..nix::sched::CpuSet::count())
                .filter(|&c| set.is_set(c).unwrap_or(false))
                .collect::<Vec<usize>>()
        })
    };
    // Every thread's CPUs, by thread ID.
    let tasks = || -> Vec<(i32, Vec<usize>)> {
        std::fs::read_dir("/proc/self/task")
            .unwrap()
            .filter_map(|e| e.ok()?.file_name().to_str()?.parse().ok())
            .filter_map(|tid: i32| {
                let set = nix::sched::sched_getaffinity(nix::unistd::Pid::from_raw(tid)).ok()?;
                let cpus = (0..nix::sched::CpuSet::count())
                    .filter(|&c| set.is_set(c).unwrap_or(false))
                    .collect();
                Some((tid, cpus))
            })
            .collect()
    };
    // The open's mask sweep, through the open path (simp724's S2 on #1871): a plain thread
    // that never entered, on the process's CPUs, is moved to the new blocking mask, while
    // p1's shard threads and p3's own keep their pins.
    let (plain_go, plain_wait) = std::sync::mpsc::channel::<()>();
    let (plain_ready, plain_readied) = std::sync::mpsc::channel::<()>();
    let plain = {
        let process = process.clone();
        std::thread::spawn(move || {
            let mut m = nix::sched::CpuSet::new();
            for &c in &process {
                m.set(c).unwrap();
            }
            nix::sched::sched_setaffinity(nix::unistd::Pid::from_raw(0), &m).unwrap();
            plain_ready.send(()).unwrap();
            plain_wait.recv().unwrap();
            let set = nix::sched::sched_getaffinity(nix::unistd::Pid::from_raw(0)).unwrap();
            (0..nix::sched::CpuSet::count())
                .filter(|&c| set.is_set(c).unwrap_or(false))
                .collect::<Vec<usize>>()
        })
    };
    plain_readied.recv().unwrap();
    let p1_shards: Vec<(i32, Vec<usize>)> = tasks()
        .into_iter()
        .filter(|(_, cpus)| cpus.len() == 1 && held.contains(&cpus[0]))
        .collect();
    assert!(
        !p1_shards.is_empty(),
        "p1's shard thread pinned to {held:?}"
    );
    rt.block_on(async {
        client(port)
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: 1,
                map: Some(map),
                copies: Vec::new(),
            })
            .await
            .unwrap();
        eventually("p3 to open", async || shared.router.partition("p3").is_ok()).await;
        let mut taken: Vec<usize> = held.iter().flat_map(|&c| siblings(c)).collect();
        taken.extend(&held);
        let new = shared
            .router
            .partition("p3")
            .unwrap()
            .db
            .pinned_shard_cpus();
        assert_eq!(new.len(), 1, "p3's shard pinned");
        for c in &new {
            assert!(
                !taken.contains(c),
                "p3's shard on {c}: p1's {held:?} with siblings {taken:?}"
            );
            assert!(
                free.contains(c),
                "p3's shard on {c}, off the free cores {free:?}"
            );
        }
        // The masks were reapplied without p3's shard and its siblings, and a thread of
        // ours takes them.
        // Where p3's shard and its siblings leave fewer than two free cores (a 4-CPU
        // runner with SMT), the masks fall back to none, and the threads get the process's
        // CPUs back, as at start.
        let now = placement.current();
        let blocking = match &now.blocking {
            Some(free) => {
                let mut off: Vec<usize> = new.iter().flat_map(|&c| siblings(c)).collect();
                off.extend(&new);
                assert!(
                    free.iter().all(|c| !off.contains(c) && !taken.contains(c)),
                    "the free cores {free:?} after p3's shard {new:?}"
                );
                free.clone()
            }
            None => process.clone(),
        };
        go.send(()).unwrap();
        assert_eq!(worker.join().unwrap(), blocking);
        // The sweep ran before p3 became visible: the plain thread is on the blocking mask
        // already, and every engine pin stayed.
        plain_go.send(()).unwrap();
        assert_eq!(
            plain.join().unwrap(),
            blocking,
            "a thread that never entered moves to the new blocking mask at the open"
        );
        let after = tasks();
        for (tid, cpus) in &p1_shards {
            if let Some((_, now)) = after.iter().find(|(t, _)| t == tid) {
                assert_eq!(now, cpus, "p1's shard thread {tid} keeps its pin");
            }
        }
        assert!(
            after.iter().any(|(_, cpus)| *cpus == new),
            "p3's shard thread keeps its pin on {new:?}"
        );
        // The feed side's thread, busy delivering p1's commits (with one client the hub
        // reads on the feed runtime too, #1689), takes the new mask by its own refresh.
        let feed = now.feed.clone().unwrap_or_else(|| process.clone());
        eventually("the busy feed thread to take the new mask", async || {
            cpus_of("phdb-test-feed").as_ref() == Some(&feed)
        })
        .await;
        busy.store(false, std::sync::atomic::Ordering::Relaxed);
        let _ = writer.await;
        let e = node.open_part("p4").await.unwrap_err();
        assert_eq!(e.code, "FailedPrecondition", "{}", e.message);
        assert!(
            e.message.contains("don't fit on this node's free cores"),
            "{}",
            e.message
        );
        assert!(shared.router.partition("p4").is_err());
    });
    drop(shared);
    drop(stop);
    for db in dbs {
        let _ = db.close();
    }
}

/// #1888: a partition opened while serving confines its compaction to the node's compaction
/// CPUs: the start's reserved set; else the open partitions' own; else nothing to confine
/// to (a node that held none, or no pinning), and it's placed as a start would.
#[test]
fn a_run_time_open_confines_its_compaction_to_the_nodes_compaction_cpus() {
    use super::super::open::confine_compaction;
    // Several partitions at start: their reserved set, whatever the open ones pin.
    assert_eq!(
        confine_compaction(Some(&[16, 17]), [vec![16], vec![17]].into_iter()),
        Some(vec![16, 17])
    );
    // One at start: its pinned compaction CPUs.
    assert_eq!(
        confine_compaction(None, [vec![9, 8], vec![]].into_iter()),
        Some(vec![8, 9])
    );
    // None open, or nothing pinned (or `--compaction-threads 0`, simp724's case: no
    // compaction CPUs to confine to, and the share gives the new partition no threads).
    assert_eq!(confine_compaction(None, std::iter::empty()), None);
    assert_eq!(confine_compaction(None, [vec![], vec![]].into_iter()), None);
    // `--compaction-threads 0` splits no threads to the new partition, so it has none to
    // place, confined or not.
    let shares = crate::serve::placement::split(4, 0, 3);
    assert!(shares.iter().all(|s| s.compaction == 0));
}

/// #1761: a run-time open on a node started with `--engine-memory` and room for caches
/// succeeds. The open partition's caches shrink to the two-way share, and its memtables stay
/// as opened. A failed open puts them back, and a close grows them back to the start's split.
#[test]
fn a_run_time_open_resplits_the_engine_memory_and_a_close_gives_it_back() {
    use crate::serve::placement::{Memory, resplit};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dir = test_dir();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let part = |id: &str| Partition {
        replay_tail: None,
        replica_ack_policy: 0,
        replicas_leaving: Vec::new(),
        replica_acks_failover: None,
        replica_acks: 0,
        moves_history: Default::default(),
        pinned: Default::default(),
        id: id.into(),
        node: "a".into(),
        epoch: 1,
        memory_bytes: 0,
        history_epoch: 0,
        replicas: Vec::new(),
        failover: 0,
        failover_count: 0,
    };
    let mut map = ClusterMap {
        balance: Default::default(),
        balancer: Default::default(),
        balancer_events: Default::default(),
        replay_tails: false,
        adopted_features: Vec::new(),
        cluster_id: "c1".into(),
        map_version: 1,
        nodes: vec![MapNode {
            weight: Default::default(),
            replication_address: Default::default(),
            id: "a".into(),
            address: format!("127.0.0.1:{port}"),
        }],
        partitions: vec![part("p1")],
        tables: vec![TablePlacement {
            pinned_ranges: Default::default(),
            name: "users".into(),
            group: String::new(),
            families: Vec::new(),
            splits: Vec::new(),
            partitions: vec!["p1".into()],
            created: 0,
        }],
        indexes: Vec::new(),
        memory: None,
        previous_nodes: Vec::new(),
        writer: String::new(),
        writer_term: 0,
        failover: false,
        failover_rejoin: false,
        failovers: Vec::new(),
        moves: Vec::new(),
    };
    super::super::write_map(&dir, &super::super::map::canonical_json(&map)).unwrap();
    // One 1-shard partition: 64 MiB of memtables and 448 MiB of caches.
    const BUDGET: u64 = 512 << 20;
    let p1 = test_partition_with(&dir, "p1", pigeonhole::Options::default().shards(1));
    let (stop, dbs, node) = data_node_placed(
        &rt,
        &dir,
        "a",
        vec![("p1", Some(p1.clone()))],
        listener,
        "",
        crate::serve::server_tests::limits(),
        false,
        crate::serve::placement::Placement::routes_only(Some(2), Some(2)),
        Some(BUDGET),
        None,
    );
    let shared = node.server.get().unwrap().shared.upgrade().unwrap();
    let memory_of = |id: &str| {
        shared
            .router
            .partition(id)
            .unwrap()
            .engine_memory()
            .unwrap()
    };
    let start = memory_of("p1");
    assert_eq!((start.memtables(), start.bytes()), (64 << 20, BUDGET));
    let (kept, new) = resplit(BUDGET, &[(start, 0)], Some((1, 0))).unwrap();
    let (kept, new): (Memory, Memory) = (kept[0], new.unwrap());
    map.map_version = 2;
    map.partitions.push(part("p3"));
    // The passes before the install, so the wait below is for the pass it starts.
    let before = super::super::open::missing_passes(&dir);
    rt.block_on(async {
        client(port)
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: 1,
                map: Some(map),
                copies: Vec::new(),
            })
            .await
            .unwrap();
        // The install opens p3 in the background, and it fails: wait it out, or it opens
        // p3 just after the open below and shrinks p1 again before the asserts (#1928).
        eventually("the install's background open to run", async || {
            super::super::open::missing_passes(&dir) > before
        })
        .await;
        // p3's file isn't here yet: the open fails after p1's caches shrank, and they're
        // put back.
        let e = node.open_part("p3").await.unwrap_err();
        assert_ne!(e.code, "Ok", "{}", e.message);
        assert_eq!(memory_of("p1"), start, "a failed open restores the caches");
        assert_eq!(
            p1.cache_capacities().0,
            usize::try_from(start.block_cache).unwrap()
        );
        // With its file, the open succeeds: p1 shrinks to the two-way share.
        test_partition_with(&dir, "p3", pigeonhole::Options::default().shards(1))
            .close()
            .unwrap();
        node.open_part("p3").await.unwrap();
        assert_eq!(memory_of("p1"), kept);
        assert_eq!(kept.memtables(), start.memtables(), "memtables as opened");
        assert!(kept.caches() < start.caches());
        assert_eq!(
            p1.cache_capacities().0,
            usize::try_from(kept.block_cache).unwrap()
        );
        assert_eq!(memory_of("p3"), new);
        assert!(memory_of("p1").bytes() + memory_of("p3").bytes() <= BUDGET);
        // A close of p3 (fenced since its open: nothing confirmed it) gives p1 its share
        // back.
        node.close("p3").await.unwrap();
        assert_eq!(memory_of("p1"), start, "the start's split again");
        assert_eq!(
            p1.cache_capacities().0,
            usize::try_from(start.block_cache).unwrap()
        );
    });
    drop(shared);
    drop(node);
    let _ = stop.send(());
    for db in dbs {
        let _ = db.close();
    }
}

/// A run-time open gets what the open partitions leave of `--engine-memory` (perf287's P2 on
/// #1755). At start they split all of it, so the open is refused, saying to restart the
/// node; restarting that node alone re-splits it across both, and the partition serves (the
/// coordinator's recovery requirement).
#[test]
fn an_open_past_the_engine_memory_is_refused_and_a_restart_serves_it() {
    use crate::serve::proto::LocalPartitionState;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dir = test_dir();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let part = |id: &str| Partition {
        replay_tail: None,
        replica_ack_policy: 0,
        replicas_leaving: Vec::new(),
        replica_acks_failover: None,
        replica_acks: 0,
        moves_history: Default::default(),
        pinned: Default::default(),
        id: id.into(),
        node: "a".into(),
        epoch: 1,
        memory_bytes: 0,
        history_epoch: 0,
        replicas: Vec::new(),
        failover: 0,
        failover_count: 0,
    };
    let mut map = ClusterMap {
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
        nodes: vec![MapNode {
            weight: Default::default(),
            replication_address: Default::default(),
            id: "a".into(),
            address: format!("127.0.0.1:{port}"),
        }],
        partitions: vec![part("p1")],
        tables: vec![TablePlacement {
            pinned_ranges: Default::default(),
            name: "users".into(),
            group: String::new(),
            families: Vec::new(),
            splits: Vec::new(),
            partitions: vec!["p1".into()],
            created: 0,
        }],
        writer: String::new(),
        writer_term: 0,
        failover: false,
        failover_rejoin: false,
        failovers: Vec::new(),
        moves: Vec::new(),
    };
    super::super::write_map(&dir, &super::super::map::canonical_json(&map)).unwrap();
    const BUDGET: u64 = 4 << 20;
    let start = |listener, locals, restart| {
        data_node_placed(
            &rt,
            &dir,
            "a",
            locals,
            listener,
            "",
            crate::serve::server_tests::limits(),
            restart,
            crate::serve::placement::Placement::routes_only(Some(2), Some(2)),
            Some(BUDGET),
            None,
        )
    };
    let p1 = test_partition_with(&dir, "p1", pigeonhole::Options::default().shards(1));
    let (stop, _, node) = start(listener, vec![("p1", Some(p1.clone()))], false);
    test_partition_with(&dir, "p3", pigeonhole::Options::default().shards(1))
        .close()
        .unwrap();
    map.map_version = 2;
    map.partitions.push(part("p3"));
    rt.block_on(async {
        client(port)
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: 1,
                map: Some(map),
                copies: Vec::new(),
            })
            .await
            .unwrap();
        let e = node.open_part("p3").await.unwrap_err();
        assert_eq!(e.code, "FailedPrecondition", "{}", e.message);
        assert!(
            e.message
                .contains("Restart this node to re-split --engine-memory"),
            "{}",
            e.message
        );
    });
    // The node restarts alone: the map already gives it p3.
    drop(node);
    let _ = stop.send(());
    rt.block_on(async {
        stopped(port).await;
    });
    let listener = HeldPort::take(port).listen();
    let (_stop, dbs, _node) = start(listener, vec![("p1", Some(p1)), ("p3", None)], true);
    rt.block_on(async {
        eventually("p3 to serve after the restart", async || {
            client(port)
                .await
                .status(StatusRequest::default())
                .await
                .unwrap()
                .into_inner()
                .partitions
                .iter()
                .any(|lp| lp.id == "p3" && lp.state() == LocalPartitionState::Serving)
        })
        .await;
    });
    // Each took half of the budget, as `run` splits it.
    let (_, memories) = super::super::start_budget(
        None,
        &[("p1".into(), 1), ("p3".into(), 1)],
        2,
        0,
        Some(BUDGET),
    )
    .unwrap_or_else(|f| panic!("{}", f.message()));
    let total: u64 = memories.unwrap().iter().map(|m| m.bytes()).sum();
    assert!(total <= BUDGET, "{total}");
    for db in dbs {
        let _ = db.close();
    }
}

/// Three nodes (a: p1, b: p2, c routes only) with p3's one-shard file in c's directory.
struct P3OnC {
    rt: tokio::runtime::Runtime,
    ports: [u16; 3],
    stops: Vec<tokio::sync::oneshot::Sender<()>>,
    dbs: Vec<pigeonhole::Pigeonhole>,
    dirs: [PathBuf; 3],
}

fn three_with_p3_on_c() -> P3OnC {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: [u16; 3] = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
    let mut map = the_map(1, &ports);
    map.partitions.retain(|p| p.id != "p3");
    let dirs = [test_dir(), test_dir(), test_dir()];
    test_partition_with(&dirs[2], "p3", pigeonhole::Options::default().shards(1))
        .close()
        .unwrap();
    let mut stops = Vec::new();
    let mut dbs = Vec::new();
    for ((l, dir), (id, local)) in
        listeners
            .into_iter()
            .zip(&dirs)
            .zip([("a", Some("p1")), ("b", Some("p2")), ("c", None)])
    {
        super::super::write_map(dir, &super::super::map::canonical_json(&map)).unwrap();
        let (stop, db) = data_node_tokens(&rt, dir, id, local, l, "");
        stops.push(stop);
        dbs.extend(db);
    }
    P3OnC {
        rt,
        ports,
        stops,
        dbs,
        dirs,
    }
}

async fn give_c_p3(ports: &[u16; 3]) {
    client(ports[0])
        .await
        .set_map(SetMapRequest {
            force: false,
            expected_map_version: 1,
            map: Some(the_map(2, ports)),
            copies: Vec::new(),
        })
        .await
        .unwrap();
}

async fn p3_on_c(c: u16) -> Option<crate::serve::proto::LocalPartition> {
    client(c)
        .await
        .status(StatusRequest::default())
        .await
        .unwrap()
        .into_inner()
        .partitions
        .into_iter()
        .find(|lp| lp.id == "p3")
}

/// #1770: a partition being opened shows as opening in Status, which doesn't read its file:
/// a read-only open there would refuse the node's own open.
#[test]
fn a_partition_being_opened_shows_opening_and_status_leaves_its_file_alone() {
    use crate::serve::proto::LocalPartitionState;
    let P3OnC {
        rt,
        ports,
        stops,
        dbs,
        dirs,
    } = three_with_p3_on_c();
    let c = ports[2];
    let (release, wait) = std::sync::mpsc::channel::<()>();
    super::super::open::HOLD_OPEN
        .lock()
        .unwrap()
        .push((dirs[2].clone(), wait));
    rt.block_on(async {
        give_c_p3(&ports).await;
        eventually("p3 to be opening", async || {
            p3_on_c(c)
                .await
                .is_some_and(|lp| lp.state() == LocalPartitionState::Opening)
        })
        .await;
        let lp = p3_on_c(c).await.unwrap();
        assert!(lp.ok && lp.error.is_empty(), "{lp:?}");
        release.send(()).unwrap();
        eventually("p3 to serve", async || {
            p3_on_c(c)
                .await
                .is_some_and(|lp| lp.state() == LocalPartitionState::Serving)
        })
        .await;
    });
    drop(stops);
    for db in dbs {
        let _ = db.close();
    }
}

/// #1770: an open the map drives retries a moment when a read-only open of the file holds
/// its lock (an operator's `phdb info`, a Status from before #1770), rather than leaving the
/// partition unopened until the next map.
#[test]
fn an_open_retries_while_a_read_only_open_holds_the_file() {
    use crate::serve::proto::LocalPartitionState;
    let P3OnC {
        rt,
        ports,
        stops,
        dbs,
        dirs,
    } = three_with_p3_on_c();
    let c = ports[2];
    let reader = pigeonhole::Pigeonhole::open(
        dirs[2].join("p3.phdb"),
        pigeonhole::Options::default().read_only(true),
    )
    .unwrap();
    rt.block_on(async {
        give_c_p3(&ports).await;
        // The open is under way before the reader goes, then meets its lock for a while:
        // a sleep alone could end before c had started the open at all, and the open would
        // then succeed with no retry (#2306).
        eventually("p3 to be opening", async || {
            p3_on_c(c)
                .await
                .is_some_and(|lp| lp.state() == LocalPartitionState::Opening)
        })
        .await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        drop(reader);
        eventually("p3 to serve once the reader is gone", async || {
            p3_on_c(c)
                .await
                .is_some_and(|lp| lp.state() == LocalPartitionState::Serving)
        })
        .await;
    });
    drop(stops);
    for db in dbs {
        let _ = db.close();
    }
}

/// Creates table `items` (family `f`) placed on partition `p` alone, through node `port`.
async fn create_items_on(port: u16, p: &str) {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    SchemaClient::new(channel)
        .create_table(CreateTableRequest {
            name: "items".into(),
            families: vec![FamilySpec {
                name: "f".into(),
                ..Default::default()
            }],
            if_missing: false,
            placement: Some(TablePlacementRequest {
                group: String::new(),
                splits: Vec::new(),
                partitions: vec![p.into()],
            }),
        })
        .await
        .unwrap();
}

/// Partition `p`'s line in node `port`'s Status, if it has one.
async fn part_on(port: u16, p: &str) -> Option<crate::serve::proto::LocalPartition> {
    client(port)
        .await
        .status(StatusRequest::default())
        .await
        .unwrap()
        .into_inner()
        .partitions
        .into_iter()
        .find(|lp| lp.id == p)
}

/// audit120's F6: a partition's open reconciled every open partition of its node to the
/// map it began with, so a table created on another of them while the engine opened was
/// dropped, with its acknowledged rows. b serves p2 and opens p3 (held); `items` is made on
/// p2 and written meanwhile; the row is still there once p3 serves.
#[test]
fn a_table_created_while_another_partition_opens_keeps_its_rows() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: [u16; 3] = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
    let mut map = the_map(1, &ports);
    map.partitions.retain(|p| p.id != "p3");
    let dirs = [test_dir(), test_dir(), test_dir()];
    test_partition_with(&dirs[1], "p3", pigeonhole::Options::default().shards(1))
        .close()
        .unwrap();
    let mut stops = Vec::new();
    let mut dbs = Vec::new();
    for ((l, dir), (id, local)) in
        listeners
            .into_iter()
            .zip(&dirs)
            .zip([("a", Some("p1")), ("b", Some("p2")), ("c", None)])
    {
        super::super::write_map(dir, &super::super::map::canonical_json(&map)).unwrap();
        let (stop, db) = data_node_tokens(&rt, dir, id, local, l, "");
        stops.push(stop);
        dbs.extend(db);
    }
    let [a, b, _] = ports;
    let (release, wait) = std::sync::mpsc::channel::<()>();
    super::super::open::HOLD_OPEN
        .lock()
        .unwrap()
        .push((dirs[1].clone(), wait));
    rt.block_on(async {
        // Version 2 gives b partition p3; its open holds.
        let mut v2 = the_map(2, &ports);
        for p in &mut v2.partitions {
            if p.id == "p3" {
                p.node = "b".into();
            }
        }
        client(a)
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: 1,
                map: Some(v2),
                copies: Vec::new(),
            })
            .await
            .unwrap();
        eventually("b's p3 to be opening", async || {
            part_on(b, "p3")
                .await
                .is_some_and(|lp| lp.state() == LocalPartitionState::Opening)
        })
        .await;
        // Meanwhile, `items` on p2, and a row in it.
        create_items_on(a, "p2").await;
        let want = version(a).await;
        eventually("b's p2 to reconcile to the map with items", async || {
            part_on(b, "p2")
                .await
                .is_some_and(|lp| lp.reconciled_version == want)
        })
        .await;
        let mut w = put_row("pen", "1");
        w.row.as_mut().unwrap().table = "items".into();
        data(a)
            .await
            .mutate(crate::serve::proto::MutateRequest {
                replication: 0,
                writes: Some(w),
                durability: 0,
            })
            .await
            .unwrap();
        release.send(()).unwrap();
        eventually("b's p3 to serve", async || {
            part_on(b, "p3")
                .await
                .is_some_and(|lp| lp.state() == LocalPartitionState::Serving)
        })
        .await;
        // Serving: the open, its reconcile included, has returned, and the map confirmed it.
        for p in ["p2", "p3"] {
            let lp = part_on(b, p).await.unwrap();
            assert_eq!(lp.reconciled_version, want, "{lp:?}");
        }
        let got = data(b)
            .await
            .get(crate::serve::proto::GetRequest {
                table: "items".into(),
                row: b"pen".to_vec().into(),
                family: "f".into(),
                qualifier: b"q".to_vec().into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(got.cell.map(|c| c.value.to_vec()), Some(b"1".to_vec()));
    });
    drop(stops);
    for db in dbs {
        let _ = db.close();
    }
}

/// audit120's P2-C2: a partition opened on the map's writer was confirmed with the map its
/// open began with. A map set at the writer meanwhile (here a plain version step) made that
/// one older than the node's, so the confirm did nothing, and the newer map's own pass
/// skipped the partition as already open: it stayed fenced "awaiting peer map" with no peer
/// to push one. a is the writer; it opens p3 (held before its confirm) while version 3
/// lands, and must serve p3 once released.
#[test]
fn a_partition_opened_on_the_writer_serves_though_another_map_lands_before_its_confirm() {
    // Bounded (#1865): it hung on CI when its hold stopped a runtime worker, and `eventually`
    // bounds only how often it asks, not a call that never answers.
    bounded(Duration::from_secs(120), || {
        let rt = tokio::runtime::Runtime::new().unwrap();
        another_map_lands_before_the_confirm(&rt);
    });
}

fn another_map_lands_before_the_confirm(rt: &tokio::runtime::Runtime) {
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: [u16; 3] = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
    let mut map = the_map(1, &ports);
    map.partitions.retain(|p| p.id != "p3");
    let dirs = [test_dir(), test_dir(), test_dir()];
    test_partition_with(&dirs[0], "p3", pigeonhole::Options::default().shards(1))
        .close()
        .unwrap();
    let mut stops = Vec::new();
    let mut dbs = Vec::new();
    for ((l, dir), (id, local)) in
        listeners
            .into_iter()
            .zip(&dirs)
            .zip([("a", Some("p1")), ("b", Some("p2")), ("c", None)])
    {
        super::super::write_map(dir, &super::super::map::canonical_json(&map)).unwrap();
        let (stop, db) = data_node_tokens(rt, dir, id, local, l, "");
        stops.push(stop);
        dbs.extend(db);
    }
    let a = ports[0];
    let (release, wait) = std::sync::mpsc::channel::<()>();
    super::super::open::HOLD_CONFIRM
        .lock()
        .unwrap()
        .push((dirs[0].clone(), wait));
    let with_p3_on_a = |version: u64| {
        let mut m = the_map(version, &ports);
        for p in &mut m.partitions {
            if p.id == "p3" {
                p.node = "a".into();
            }
        }
        m
    };
    rt.block_on(async {
        // Version 2 gives a (the writer) partition p3: it opens, and holds before its confirm.
        client(a)
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: 1,
                map: Some(with_p3_on_a(2)),
                copies: Vec::new(),
            })
            .await
            .unwrap();
        eventually("a's p3 to be open, fenced since it opened", async || {
            part_on(a, "p3")
                .await
                .is_some_and(|lp| lp.state() == LocalPartitionState::Fenced)
        })
        .await;
        // Version 3 lands at a meanwhile.
        client(a)
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: 2,
                map: Some(with_p3_on_a(3)),
                copies: Vec::new(),
            })
            .await
            .unwrap();
        assert_eq!(version(a).await, 3);
        release.send(()).unwrap();
        eventually("a's p3 to serve", async || {
            part_on(a, "p3")
                .await
                .is_some_and(|lp| lp.state() == LocalPartitionState::Serving)
        })
        .await;
    });
    drop(stops);
    for db in dbs {
        let _ = db.close();
    }
}

/// #1786, simp724's R1: a partition opened while the node serves takes its share of the
/// node's `--change-feed`, but keeps at least the history its feed's last session kept, so a
/// partition moved here with its history (`move`, `relocate --copy`) keeps it until the node
/// restarts. Here p3 arrives with 16 MiB of history, and its share of the node's 4 MiB over
/// two 1-shard partitions is 2 MiB.
#[test]
fn a_run_time_open_keeps_the_feed_history_its_partition_came_with() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dir = test_dir();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let part = |id: &str| Partition {
        replay_tail: None,
        replica_ack_policy: 0,
        replicas_leaving: Vec::new(),
        replica_acks_failover: None,
        replica_acks: 0,
        moves_history: Default::default(),
        pinned: Default::default(),
        id: id.into(),
        node: "a".into(),
        epoch: 1,
        memory_bytes: 0,
        history_epoch: 0,
        replicas: Vec::new(),
        failover: 0,
        failover_count: 0,
    };
    let mut map = ClusterMap {
        balance: Default::default(),
        balancer: Default::default(),
        balancer_events: Default::default(),
        replay_tails: false,
        adopted_features: Vec::new(),
        cluster_id: "c1".into(),
        map_version: 1,
        nodes: vec![MapNode {
            weight: Default::default(),
            replication_address: Default::default(),
            id: "a".into(),
            address: format!("127.0.0.1:{port}"),
        }],
        partitions: vec![part("p1")],
        tables: vec![TablePlacement {
            pinned_ranges: Default::default(),
            name: "users".into(),
            group: String::new(),
            families: Vec::new(),
            splits: Vec::new(),
            partitions: vec!["p1".into()],
            created: 0,
        }],
        previous_nodes: Vec::new(),
        indexes: Vec::new(),
        memory: None,
        writer: String::new(),
        writer_term: 0,
        failover: false,
        failover_rejoin: false,
        failovers: Vec::new(),
        moves: Vec::new(),
    };
    super::super::write_map(&dir, &super::super::map::canonical_json(&map)).unwrap();
    let p1 = test_partition_with(&dir, "p1", pigeonhole::Options::default().shards(1));
    // p3's file, with a 16 MiB feed (1 MiB segments), as a move leaves it here.
    test_partition_with(&dir, "p3", pigeonhole::Options::default().shards(1))
        .close()
        .unwrap();
    let (stop, dbs, node) = data_node_placed(
        &rt,
        &dir,
        "a",
        vec![("p1", Some(p1))],
        listener,
        "",
        crate::serve::server_tests::limits(),
        false,
        crate::serve::placement::Placement::routes_only(Some(2), Some(2)),
        None,
        Some(4 << 20),
    );
    let shared = node.server.get().unwrap().shared.upgrade().unwrap();
    map.map_version = 2;
    map.partitions.push(part("p3"));
    rt.block_on(async {
        client(port)
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: 1,
                map: Some(map),
                copies: Vec::new(),
            })
            .await
            .unwrap();
        node.open_part("p3").await.unwrap();
    });
    let p3 = shared.router.partition("p3").unwrap();
    assert_eq!(p3.db.feed_previous_retention().unwrap(), Some(16 << 20));
    assert_eq!(
        p3.db.info().unwrap().feed.unwrap().retention_bytes,
        16 << 20,
        "its 16 MiB kept, not its 2 MiB share"
    );
    drop(p3);
    drop(shared);
    drop(node);
    let _ = stop.send(());
    for db in dbs {
        let _ = db.close();
    }
}
