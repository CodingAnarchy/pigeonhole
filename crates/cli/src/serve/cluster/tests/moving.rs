//! `phdb cluster move` stopped after each step, as a killed process would be, then run
//! again: the rerun finishes the move from where it was. Up to the map, it copies and
//! compares the old node's closed set itself, whatever an earlier run left on the new node,
//! and then drops the old node's files. After the map, it says where they are and how to
//! drop them.

use super::*;
use crate::serve::cluster::moving::{STOP, Step};

/// Three nodes: a serves p1, b p2, c nothing. A row of p1's, through b.
struct Cluster {
    rt: tokio::runtime::Runtime,
    ports: [u16; 3],
    dirs: [PathBuf; 3],
    stops: Vec<tokio::sync::oneshot::Sender<()>>,
    dbs: Vec<pigeonhole::Pigeonhole>,
    args: super::super::cli::NodeArgs,
}

impl Cluster {
    fn start() -> Self {
        let t = Self::start_with(1, false);
        t.rt.block_on(put(t.ports[1], "alice", "1"));
        t
    }

    /// The cluster with p1 at `p1_epoch` in the map (its file is at 1), and a's p1 fenced
    /// as a node's start leaves it (`restarted`), else serving. No row.
    fn start_with(p1_epoch: u64, restarted: bool) -> Self {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let ports: [u16; 3] = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
        let mut map = the_map(1, &ports);
        map.partitions.retain(|p| p.id != "p3");
        map.partitions[0].epoch = p1_epoch;
        let dirs = [test_dir(), test_dir(), test_dir()];
        let mut stops = Vec::new();
        let mut dbs = Vec::new();
        for ((l, dir), (id, local)) in listeners.into_iter().zip(&dirs).zip([
            ("a", Some("p1")),
            ("b", Some("p2")),
            ("c", None),
        ]) {
            super::super::write_map(dir, &super::super::map::canonical_json(&map)).unwrap();
            let limits = crate::serve::server_tests::limits();
            let restart = restarted && id == "a";
            let (stop, db) = data_node_full(&rt, dir, id, local, l, "", limits, None, restart);
            stops.push(stop);
            dbs.extend(db);
        }
        let args = super::super::cli::NodeArgs {
            own: None,
            node: format!("http://127.0.0.1:{}", ports[1]),
            token_file: None,
            ca: None,
        };
        Self {
            rt,
            ports,
            dirs,
            stops,
            dbs,
            args,
        }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for stop in self.stops.drain(..) {
            let _ = stop.send(());
        }
        for db in self.dbs.drain(..) {
            let _ = db.close();
        }
    }
}

#[test]
fn a_move_stopped_after_any_step_finishes_when_run_again() {
    for step in [
        Step::Closed,
        Step::Copied,
        Step::Stamped,
        Step::Mapped,
        Step::Serving,
    ] {
        let t = Cluster::start();
        let [a, b, _] = t.ports;
        t.rt.block_on(async {
            STOP.lock().unwrap().push((t.args.node.clone(), step));
            let e = within(super::super::moving::run(&t.args, "p1", "c", true, None))
                .await
                .err()
                .unwrap_or_else(|| panic!("{step:?}: not stopped"));
            assert!(
                e.message().contains("stopped after"),
                "{step:?}: {}",
                e.message()
            );
            // The map records the move where it stopped (D332 PR 2).
            let at = match step {
                Step::Closed | Step::Copied => MovePhase::Copying,
                Step::Stamped => MovePhase::HandingOver,
                Step::Mapped => MovePhase::HandedOver,
                Step::Serving => MovePhase::Cleaning,
            };
            phase_at(b, Some(at), &format!("{step:?}")).await;

            let r = within(super::super::moving::run(&t.args, "p1", "c", true, None))
                .await
                .unwrap_or_else(|e| panic!("{step:?}: the rerun failed: {}", e.message()));
            let doc = &r.document;
            let a_kept = t.dirs[0].join("p1.phdb").exists();
            match step {
                // Up to the map: the rerun copies (what's left to send, or all of it
                // again once the stamp installed the set), stamps and checks the copy
                // itself, so it drops a's files.
                Step::Closed | Step::Copied | Step::Stamped => {
                    assert_eq!(doc["verified"], true, "{step:?}: {doc:?}");
                    let source = doc["source"].as_str().unwrap();
                    assert!(source.starts_with("moved aside"), "{step:?}: {source}");
                    assert!(!a_kept, "{step:?}: a's files went aside");
                    for f in doc["copied"].as_array().unwrap() {
                        match step {
                            // Every upload was complete and still staged: nothing sent.
                            Step::Copied => assert_eq!(f["sent"], 0, "{step:?}: {f}"),
                            // The earlier stamp installed the set: all of it again.
                            Step::Stamped => assert_eq!(f["sent"], f["bytes"], "{step:?}: {f}"),
                            _ => {}
                        }
                    }
                }
                // After the map: done, and the advice names a's closed copy and its drop.
                Step::Mapped | Step::Serving => {
                    let done = doc["done"].as_str().unwrap();
                    assert!(done.contains("nothing was dropped"), "{step:?}: {done}");
                    assert!(
                        done.contains(&format!(
                            "phdb cluster drop-partition p1 --node http://127.0.0.1:{a}"
                        )),
                        "{step:?}: {done}"
                    );
                    assert!(a_kept, "{step:?}: a's files stay");
                }
            }
            // Whatever the step: c serves p1, with its rows and its history.
            eventually("c to serve p1", async || {
                get_row(b, "alice").await.ok().flatten() == Some(b"1".to_vec())
            })
            .await;
            let m = client(b)
                .await
                .get_map(crate::serve::proto::GetMapRequest {})
                .await
                .unwrap()
                .into_inner();
            let p1 = m.partitions.iter().find(|p| p.id == "p1").unwrap();
            assert_eq!(
                (p1.node.as_str(), p1.epoch, p1.history_epoch),
                ("c", 2, 0),
                "{step:?}"
            );
            assert!(
                m.moves.is_empty(),
                "{step:?}: the record went: {:?}",
                m.moves
            );
        });
    }
}

use crate::serve::proto::MovePhase;

/// Waits until `port`'s map shows p1's move at `want` (`None`: no move). `b` isn't the
/// writer: the writer's `push_all` returns once its pushes finish or time out, so b's map can
/// lag the call that changed it (#2350's Windows run).
async fn phase_at(port: u16, want: Option<MovePhase>, what: &str) {
    eventually_why(Duration::from_secs(5), what, async || {
        match record(port).await.map(|r| r.1) {
            got if got == want => Ok(()),
            got => Err(format!("{got:?}, waiting for {want:?}")),
        }
    })
    .await;
}

/// p1's move record in the map node `port` holds (D332 PR 2): its id and phase.
async fn record(port: u16) -> Option<(String, MovePhase)> {
    let m = client(port)
        .await
        .get_map(crate::serve::proto::GetMapRequest {})
        .await
        .unwrap()
        .into_inner();
    super::super::moving::record_of(&m, "p1").map(|r| (r.id.clone(), super::super::map::phase(r)))
}

#[test]
fn an_aborted_moves_copy_is_never_taken_by_a_later_one() {
    // simp724's M1 on the D332 PR 2 plan: a move stamps c's copy and stops before the map.
    // `--abort` removes its record and moves c's copy aside; the operator unfences a, which
    // takes a write. A later move is a new attempt with a new record: it copies a's closed
    // set again, so the write is on c once c serves p1.
    let t = Cluster::start();
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        STOP.lock()
            .unwrap()
            .push((t.args.node.clone(), Step::Stamped));
        within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .err()
            .expect("stopped after the stamp");
        phase_at(b, Some(MovePhase::HandingOver), "recorded").await;
        let (first, _) = record(b).await.expect("recorded");
        let r = within(super::super::moving::abort(&t.args, "p1"))
            .await
            .unwrap_or_else(|e| panic!("the abort: {}", e.message()));
        phase_at(b, None, &format!("{:?}", r.document)).await;
        assert!(
            r.document["target_copy_aside"].as_str().is_some(),
            "{:?}",
            r.document
        );
        assert!(!t.dirs[2].join("p1.phdb").exists(), "c's copy went aside");
        client(a)
            .await
            .unfence(crate::serve::proto::PartitionRequest {
                partition: "p1".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        put(b, "bob", "2").await;
        let r = within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .unwrap_or_else(|e| panic!("the later move: {}", e.message()));
        assert_ne!(
            r.document["recorded"],
            serde_json::json!(first),
            "a fresh record"
        );
        assert_eq!(get_row(b, "bob").await.unwrap(), Some(b"2".to_vec()));
        let _ = c;
    });
}

/// #2249: a move through a node one map behind the writer (its install of the writer's
/// last push held) reads its base map from the writer, so its record changes and its map
/// are set there. Before, it built each change on the node's older map, and the writer
/// refused it as not newer: `map_version N isn't newer than this node's N` (#2238's
/// Windows run, where a push to the node was slow).
#[test]
fn a_move_through_a_node_one_map_behind_the_writer_sets_its_changes_at_the_writer() {
    let t = Cluster::start();
    let b = t.ports[1];
    let b_dir = t.dirs[1].clone();
    t.rt.block_on(async {
        let map_at = |port: u16| async move {
            client(port)
                .await
                .get_map(crate::serve::proto::GetMapRequest {})
                .await
                .unwrap()
                .into_inner()
                .map_version
        };
        let behind = map_at(b).await;
        super::super::HOLD_INSTALL
            .lock()
            .unwrap()
            .push(b_dir.clone());
        // A change at the writer, a: its push to b is held, so b stays one map behind.
        let mut m = client(t.ports[0])
            .await
            .get_map(crate::serve::proto::GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        m.map_version += 1;
        m.nodes[2].weight = 2;
        super::super::cli::set_map(&t.args, m, false, Vec::new())
            .await
            .unwrap();
        eventually("b's install of the push to hold", async || {
            super::super::INSTALL_HELD.lock().unwrap().contains(&b_dir)
        })
        .await;
        assert_eq!(map_at(b).await, behind, "b is one map behind");
        // b is held until the writer's map gives p1 to c: every change up to the move's
        // commit point is set while b is behind. Then it's let go, since c serves p1 only
        // once its peers hold that map (D317 rule 3).
        let done = std::sync::atomic::AtomicBool::new(false);
        let release = async {
            eventually_within(
                Duration::from_secs(60),
                "the writer's map to give p1 to c, or the move to end",
                async || {
                    done.load(std::sync::atomic::Ordering::Acquire)
                        || client(t.ports[0])
                            .await
                            .get_map(crate::serve::proto::GetMapRequest {})
                            .await
                            .is_ok_and(|m| {
                                m.into_inner()
                                    .partitions
                                    .iter()
                                    .any(|p| p.id == "p1" && p.node == "c")
                            })
                },
            )
            .await;
            let still = map_at(b).await;
            super::super::HOLD_INSTALL
                .lock()
                .unwrap()
                .retain(|d| *d != b_dir);
            super::super::INSTALL_HELD
                .lock()
                .unwrap()
                .retain(|d| *d != b_dir);
            still
        };
        let moving = async {
            let r = within(super::super::moving::run(&t.args, "p1", "c", false, None)).await;
            done.store(true, std::sync::atomic::Ordering::Release);
            r
        };
        let (moved, still) = tokio::join!(moving, release);
        if let Err(e) = moved {
            panic!("the move through b: {}", e.message());
        }
        assert_eq!(still, behind, "b was behind up to the move's commit point");
        let m = client(t.ports[0])
            .await
            .get_map(crate::serve::proto::GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        let p1 = m.partitions.iter().find(|p| p.id == "p1").unwrap();
        assert_eq!(p1.node, "c", "the writer's map gives p1 to c");
        assert!(m.moves.is_empty(), "the record went: {:?}", m.moves);
        eventually("c to serve p1, through b once it caught up", async || {
            get_row(b, "alice").await.ok().flatten() == Some(b"1".to_vec())
        })
        .await;
    });
}

#[test]
fn an_abort_past_the_moves_commit_point_is_refused() {
    let t = Cluster::start();
    let b = t.ports[1];
    t.rt.block_on(async {
        STOP.lock()
            .unwrap()
            .push((t.args.node.clone(), Step::Mapped));
        within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .err()
            .expect("stopped after the map");
        let e = within(super::super::moving::abort(&t.args, "p1"))
            .await
            .err()
            .expect("refused");
        assert!(
            e.message().contains("past its commit point")
                && e.message()
                    .contains("run phdb cluster move p1 --to c again"),
            "{}",
            e.message()
        );
        phase_at(b, Some(MovePhase::HandedOver), "stopped after the map").await;
        within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .unwrap_or_else(|e| panic!("the rerun: {}", e.message()));
        phase_at(b, None, "finished").await;
    });
}

#[test]
fn a_promote_before_a_moves_commit_point_ends_the_move_in_its_map() {
    // simp724's M2 on the D332 PR 2 plan: a move of p1 to c stops after its stamp
    // (HANDING_OVER). The operator promotes b's replica copy instead: the promote's map,
    // which gives p1 another node and epoch, removes the move's record, and a rerun of the
    // move doesn't take up the old one.
    let t = Cluster::start();
    let [a, b, _] = t.ports;
    t.rt.block_on(async {
        let mut m = client(b)
            .await
            .get_map(crate::serve::proto::GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        m.map_version += 1;
        m.partitions[0].replicas = vec!["b".into()];
        super::super::cli::set_map(&t.args, m, false, Vec::new())
            .await
            .unwrap();
        eventually("b's copy of p1 to follow a", async || {
            client(b)
                .await
                .status(crate::serve::proto::StatusRequest::default())
                .await
                .is_ok_and(|s| {
                    s.into_inner().partitions.iter().any(|lp| {
                        lp.id == "p1"
                            && lp.role() == crate::serve::proto::PartitionRole::Replica
                            && lp.replica_state() == crate::serve::proto::ReplicaState::Following
                            && lp.replica_applied_seqno > 0
                    })
                })
        })
        .await;
        STOP.lock()
            .unwrap()
            .push((t.args.node.clone(), Step::Stamped));
        within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .err()
            .expect("stopped after the stamp");
        phase_at(b, Some(MovePhase::HandingOver), "stopped after the stamp").await;
        within(super::super::promote::promote(
            &t.args, "p1", "b", false, false, None,
        ))
        .await
        .unwrap_or_else(|e| panic!("the promote: {}", e.message()));
        phase_at(b, None, "the promote's map removed the record").await;
        eventually("b to serve p1", async || {
            get_row(b, "alice").await.ok().flatten() == Some(b"1".to_vec())
        })
        .await;
        let _ = a;
    });
}

#[test]
fn a_move_s_wait_for_the_new_node_gives_up_at_its_timeout() {
    // c holds no p1 and never will: the wait for it to serve p1 ends at the limit, with the
    // step, c's last answer and where the move leaves p1 (#1784).
    let t = Cluster::start();
    let c = t.ports[2];
    t.rt.block_on(async {
        let at = super::super::moving::At::new(&t.args, "c", &format!("127.0.0.1:{c}"))
            .await
            .unwrap();
        let start = std::time::Instant::now();
        let e = within(super::super::moving::serving(
            &at,
            "p1",
            2,
            Some(Duration::from_secs(3)),
        ))
        .await
        .expect_err("c never serves p1");
        let took = start.elapsed();
        assert!(took >= Duration::from_secs(3), "{took:?}");
        assert!(took < Duration::from_secs(30), "{took:?}");
        assert_eq!(e.status(), crate::ExitStatus::ERROR);
        let m = e.message();
        assert!(
            m.starts_with(
                "gave up waiting for node \"c\" to serve p1 at epoch 2 after 3s (--timeout): \
                 not listed yet. The map already gives p1 to node \"c\""
            ),
            "{m}"
        );
        assert!(
            m.contains(&format!("phdb cluster status --node http://127.0.0.1:{c}")),
            "{m}"
        );
    });
}

#[test]
fn a_node_serving_an_older_epoch_isnt_taken_for_the_move_done() {
    // a serves p1 at epoch 1: a wait for it at epoch 2 goes on, and says so when it gives up
    // (simp724's N1 on #1787).
    let t = Cluster::start();
    let a = t.ports[0];
    t.rt.block_on(async {
        let at = super::super::moving::At::new(&t.args, "a", &format!("127.0.0.1:{a}"))
            .await
            .unwrap();
        let e = within(super::super::moving::serving(
            &at,
            "p1",
            2,
            Some(Duration::from_secs(3)),
        ))
        .await
        .expect_err("a serves epoch 1, not 2");
        assert!(
            e.message()
                .contains("to serve p1 at epoch 2 after 3s (--timeout): serving at epoch 1."),
            "{}",
            e.message()
        );
    });
}

#[test]
fn a_rerun_after_an_unfence_serves_the_writes_made_since_the_first_copy() {
    // audit120's F1: a move dies after its stamp, c holding a copy at epoch 2. The operator
    // backs out (unfence on a, which the map still names), and a takes a write. A later
    // move must not take c's earlier copy for this one's: it copies a's closed set again,
    // so the write is there once c serves p1.
    let t = Cluster::start();
    let [a, b, _] = t.ports;
    t.rt.block_on(async {
        STOP.lock()
            .unwrap()
            .push((t.args.node.clone(), Step::Stamped));
        let e = within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .err()
            .expect("stopped after the stamp");
        assert!(e.message().contains("stopped after"), "{}", e.message());

        client(a)
            .await
            .unfence(crate::serve::proto::PartitionRequest {
                partition: "p1".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        put(b, "bob", "2").await;

        let r = within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .unwrap_or_else(|e| panic!("the rerun failed: {}", e.message()));
        assert_eq!(r.document["node"], "c", "{:?}", r.document);
        assert_eq!(
            get_row(b, "bob").await.unwrap(),
            Some(b"2".to_vec()),
            "the write a acknowledged between the runs"
        );
        assert_eq!(r.document["verified"], true, "{:?}", r.document);
        assert_eq!(get_row(b, "alice").await.unwrap(), Some(b"1".to_vec()));
    });
}

#[test]
fn a_partition_moved_back_to_a_node_that_held_it_takes_writes_there() {
    // audit120's F2: the move away fenced p1 on a, in a's fenced.json. Moved back, p1 is a
    // new copy at a new epoch: that fence isn't its own, and it serves writes once a peer's
    // map confirms it, with no unfence by hand.
    let t = Cluster::start();
    let [a, b, _] = t.ports;
    let wait = Some(Duration::from_secs(20));
    t.rt.block_on(async {
        within(super::super::moving::run(&t.args, "p1", "c", false, wait))
            .await
            .unwrap_or_else(|e| panic!("the move to c failed: {}", e.message()));
        put(b, "bob", "2").await;
        let r = within(super::super::moving::run(&t.args, "p1", "a", false, wait))
            .await
            .unwrap_or_else(|e| panic!("the move back to a failed: {}", e.message()));
        assert_eq!(r.document["epoch"], 3, "{:?}", r.document);
        put(b, "carol", "3").await;
        for (row, value) in [("alice", "1"), ("bob", "2"), ("carol", "3")] {
            assert_eq!(
                get_row(a, row).await.unwrap(),
                Some(value.as_bytes().to_vec()),
                "{row}"
            );
        }
        assert!(
            !super::super::fence::read_fenced(&t.dirs[0])
                .unwrap()
                .contains("p1"),
            "the earlier move's fence went with its copy"
        );
    });
}

#[test]
fn a_move_persists_its_fence_on_a_partition_fenced_since_its_node_started() {
    // audit120's F3: p1 is fenced on a since a started, which nothing persists (here no
    // peer's map confirms it: the map has p1 at epoch 2, a's file at 1). The move fences
    // it itself, so a restart of a mid-move can't lift the fence on a peer's map, which
    // names a until the move's last step.
    let t = Cluster::start_with(2, true);
    t.rt.block_on(async {
        // The move ends at the close's report of that epoch; its fence came first.
        let e = within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .err()
            .expect("the close reports the file's epoch");
        assert!(
            e.message().contains("the map has it at epoch 2"),
            "{}",
            e.message()
        );
        assert_eq!(
            super::super::fence::read_fenced(&t.dirs[0]).unwrap(),
            ["p1".to_owned()].into()
        );
    });
}

#[test]
fn a_close_by_hand_persists_the_fence_of_a_partition_fenced_since_its_node_started() {
    // simp724's S1 on #1800: p1, fenced on a since a started, is closed by hand, so a move
    // finds it closed and fences nothing itself. The close persisted the fence: a restart
    // of a mid-move reopens p1 under it, and no peer's map lifts it.
    let t = Cluster::start_with(2, true);
    let a = t.ports[0];
    t.rt.block_on(async {
        client(a)
            .await
            .close(crate::serve::proto::PartitionRequest {
                partition: "p1".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            super::super::fence::read_fenced(&t.dirs[0]).unwrap(),
            ["p1".to_owned()].into()
        );
    });
}

/// audit120's S-C5: a relocation that leaves the partition open on its old node (fenced,
/// not closed) must not leave a live subscription following that copy. The old node's
/// component ends with `WrongPartition` once it takes the map, and the subscription opens
/// the partition where the map puts it, from its position, waiting for the new node to
/// finish opening it (held here) rather than ending with `PartitionUnavailable`. Before
/// the fix the subscriptions went on with progress events from the old copy, which takes
/// no more writes.
///
/// c's copy is of a's files as the move closed them; a then opened p1 again, a session the
/// copy doesn't hold, and took a write in it (the stale copy `relocate --copy` trusts). So a
/// subscription whose position is still before that session carries on at c, and one whose
/// position is in it ends with `FeedExpired`.
#[test]
fn a_relocation_that_leaves_the_old_copy_open_moves_its_subscriptions_along() {
    use crate::serve::proto::feed_client::FeedClient;
    use crate::serve::proto::{FeedEvent, PartitionRequest, SubscribeRequest, feed_event::Event};
    let t = Cluster::start();
    let [a, b, c] = t.ports;
    let p1 = || PartitionRequest {
        partition: "p1".into(),
        ..Default::default()
    };
    let subscribe = async |allow_partial: bool, prefix: &[u8]| {
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{c}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        FeedClient::new(channel)
            .subscribe(SubscribeRequest {
                tables: vec!["users".into()],
                allow_partial,
                prefix: prefix.to_vec().into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
    };
    // The commit of `row`, or the error that ended the stream.
    let commit_of = async |s: &mut tonic::Streaming<FeedEvent>, row: &str| loop {
        let e = match s.message().await {
            Ok(e) => e.expect("the stream ended without an error"),
            Err(e) => return Err(e),
        };
        if let Some(Event::Commit(c)) = &e.event
            && c.changes.iter().any(|ch| ch.row.as_ref() == row.as_bytes())
        {
            return Ok(());
        }
    };
    let ten = Duration::from_secs(10);
    t.rt.block_on(async {
        // Before the move: a subscription that sees a commit of p1's on a. With
        // `allow_partial`, the move's close of p1 on a leaves it waiting, not ended. Rows
        // under "a" only, so a's later write in its new session isn't delivered to it, and
        // its position stays before that session (a progress event would move it, after the
        // 10 s quiet interval, longer than this test).
        let mut before = subscribe(true, b"a").await;
        put(b, "amy", "1").await;
        tokio::time::timeout(ten, commit_of(&mut before, "amy"))
            .await
            .expect("amy's commit arrives")
            .unwrap();

        // c holds a checked copy of p1 at the next epoch: a move that stopped after its
        // stamp. Then p1 opens on a again (a new session), takes a write, and is fenced
        // there, open.
        STOP.lock()
            .unwrap()
            .push((t.args.node.clone(), Step::Stamped));
        let stopped = within(super::super::moving::run(&t.args, "p1", "c", false, None)).await;
        assert!(stopped.is_err(), "the move stops after its stamp");
        client(a).await.unfence(p1()).await.unwrap();
        // One that starts now, and sees the write in a's new session.
        let mut after = subscribe(false, b"").await;
        put(b, "bob", "1").await;
        tokio::time::timeout(ten, commit_of(&mut after, "bob"))
            .await
            .expect("bob's commit arrives")
            .unwrap();
        client(a).await.fence(p1()).await.unwrap();

        // The map moves p1 to c, keeping its history; a never closed it. c's open of p1 is
        // held a while, so the subscriptions find it opening.
        let (release, wait) = std::sync::mpsc::channel::<()>();
        super::super::open::HOLD_OPEN
            .lock()
            .unwrap()
            .push((t.dirs[2].clone(), wait));
        // Set at the writer (a) by hand, marked as copied: `relocate --copy` now refuses a
        // copy that isn't a's closed set, so this test sets the map a careless relocation
        // used to (the coordinator's call on `relocate --copy` after audit120's F1).
        let mut m = client(a)
            .await
            .get_map(crate::serve::proto::GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        let version = m.map_version;
        for q in m.partitions.iter_mut().filter(|q| q.id == "p1") {
            q.node = "c".into();
            q.epoch += 1;
        }
        m.map_version += 1;
        // A map set by hand in place of the move's own drops its record (D332 PR 2).
        m.moves.clear();
        client(a)
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: version,
                map: Some(m),
                copies: vec!["p1".into()],
            })
            .await
            .unwrap();
        let status = client(a)
            .await
            .status(StatusRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert!(
            status.partitions.iter().any(|lp| lp.id == "p1"),
            "p1 stays open on a: {status:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
        release.send(()).unwrap();

        // p1's next write, on c.
        eventually("c takes p1's writes", async || {
            data(b)
                .await
                .mutate(crate::serve::proto::MutateRequest {
                    replication: 0,
                    writes: Some(put_row("ann", "2")),
                    durability: 0,
                })
                .await
                .is_ok()
        })
        .await;
        // The one from before carries on at c.
        tokio::time::timeout(Duration::from_secs(20), commit_of(&mut before, "ann"))
            .await
            .expect("the subscription from before still follows p1's old copy on a")
            .expect("the subscription from before carries on at c");
        // The one in a's new session ends: c's copy doesn't hold it. Not with
        // `PartitionUnavailable` from c's open, which it waited out.
        let ended = tokio::time::timeout(Duration::from_secs(20), commit_of(&mut after, "ann"))
            .await
            .expect("the subscription from a's new session still follows p1's old copy on a")
            .expect_err("its position is past c's copy");
        assert_eq!(code(&ended), "FeedExpired", "{ended}");
    });
}

#[test]
fn a_moves_map_step_refuses_once_the_old_node_was_reopened_since_its_check() {
    // audit120's P2-C3: a move compared its copy with a's closed set, then stalled before
    // its map step. Meanwhile a was unfenced, took a write, and was fenced and closed again.
    // The map step, resumed with the set it checked, finds a's closed files changed and
    // leaves the map as it was, rather than serving the copy without the write.
    let t = Cluster::start();
    let [a, b, _] = t.ports;
    let p1 = || crate::serve::proto::PartitionRequest {
        partition: "p1".into(),
        ..Default::default()
    };
    t.rt.block_on(async {
        STOP.lock()
            .unwrap()
            .push((t.args.node.clone(), Step::Stamped));
        let stopped = within(super::super::moving::run(&t.args, "p1", "c", false, None)).await;
        assert!(
            stopped.is_err(),
            "the move stops after its stamp and compare"
        );
        let checked = client(a)
            .await
            .status(StatusRequest::default())
            .await
            .unwrap()
            .into_inner()
            .partitions
            .into_iter()
            .find(|lp| lp.id == "p1")
            .unwrap()
            .files;
        assert!(!checked.is_empty(), "a's closed set, hashed");

        client(a).await.unfence(p1()).await.unwrap();
        put(b, "bob", "2").await;
        client(a).await.fence(p1()).await.unwrap();
        client(a).await.close(p1()).await.unwrap();

        let e = within(super::super::cli::relocate_as(
            &t.args,
            "p1",
            "c",
            false,
            super::super::cli::CopyCheck::Checked(checked),
            None,
            None,
        ))
        .await
        .err()
        .expect("refused");
        assert!(e.message().contains("reopened since"), "{}", e.message());
        let m = client(b)
            .await
            .get_map(crate::serve::proto::GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        let p = m.partitions.iter().find(|p| p.id == "p1").unwrap();
        assert_eq!((p.node.as_str(), p.epoch), ("a", 1), "the map is unchanged");
        // The move, run again, copies a's closed files again: bob is there.
        within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .unwrap_or_else(|e| panic!("the move: {}", e.message()));
        eventually("c to serve p1 with bob", async || {
            get_row(b, "bob").await.ok().flatten() == Some(b"2".to_vec())
        })
        .await;
    });
}

#[test]
fn a_move_run_again_over_an_interrupted_install_finishes_it() {
    // audit120's B1 on #1872: c's install of p1's set stopped after its first rename, its
    // marker left, as a crash there leaves it. A rerun of the move sends nothing (c says the
    // install is in progress) and goes on to the stamp, which finishes the install; the move
    // then checks the set as usual. Before `installing`, the renamed file had no staged copy
    // to say complete, its upload was refused while the marker was there, and the move never
    // reached its stamp.
    let t = Cluster::start();
    let b = t.ports[1];
    let marker = t.dirs[2].join(".phdb-incoming/p1.installing");
    t.rt.block_on(async {
        super::super::stamp::FAIL_AFTER_FIRST_RENAME
            .lock()
            .unwrap()
            .push(t.dirs[2].clone());
        let e = within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .err()
            .expect("c's install fails after its first rename");
        assert!(
            e.message().contains("after the first rename"),
            "{}",
            e.message()
        );
        assert!(marker.exists(), "the install's marker is left");

        let r = within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .unwrap_or_else(|e| panic!("the rerun failed: {}", e.message()));
        let doc = &r.document;
        for f in doc["copied"].as_array().unwrap() {
            assert_eq!(f["sent"], 0, "the install in progress takes no upload: {f}");
        }
        assert_eq!(doc["epoch"], 2, "{doc:?}");
        assert!(!marker.exists(), "the stamp finished the install");
        eventually("c to serve p1", async || {
            get_row(b, "alice").await.ok().flatten() == Some(b"1".to_vec())
        })
        .await;
    });
}

#[test]
fn another_partitions_install_in_progress_doesnt_skip_a_moves_copy() {
    // The coordinator's case on #1872: `installing` is the asked partition's. c holds p2's
    // interrupted install (its marker); a move of p1 to c meanwhile still uploads p1's set
    // and stamps it, and p2's move, run again, then finishes its own install.
    let t = Cluster::start();
    let b = t.ports[1];
    t.rt.block_on(async {
        put(b, "zed", "2").await;
        super::super::stamp::FAIL_AFTER_FIRST_RENAME
            .lock()
            .unwrap()
            .push(t.dirs[2].clone());
        let e = within(super::super::moving::run(&t.args, "p2", "c", false, None))
            .await
            .err()
            .expect("c's install of p2 fails after its first rename");
        assert!(
            e.message().contains("after the first rename"),
            "{}",
            e.message()
        );
        assert!(t.dirs[2].join(".phdb-incoming/p2.installing").exists());

        let r = within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .unwrap_or_else(|e| panic!("p1's move failed: {}", e.message()));
        for f in r.document["copied"].as_array().unwrap() {
            assert_eq!(f["sent"], f["bytes"], "p1's files are sent: {f}");
        }
        let r = within(super::super::moving::run(&t.args, "p2", "c", false, None))
            .await
            .unwrap_or_else(|e| panic!("p2's rerun failed: {}", e.message()));
        for f in r.document["copied"].as_array().unwrap() {
            assert_eq!(
                f["sent"], 0,
                "p2's install in progress takes no upload: {f}"
            );
        }
        assert!(!t.dirs[2].join(".phdb-incoming/p2.installing").exists());
        for (row, value) in [("alice", "1"), ("zed", "2")] {
            eventually(&format!("c to serve {row}"), async || {
                get_row(b, row).await.ok().flatten() == Some(value.as_bytes().to_vec())
            })
            .await;
        }
    });
}

/// Sets the map at the writer (`writer`) to give p1 to `node` at its next epoch, marked as
/// copied: what a move's map step sets.
async fn give_p1_to(writer: u16, node: &str) {
    let mut m = client(writer)
        .await
        .get_map(crate::serve::proto::GetMapRequest {})
        .await
        .unwrap()
        .into_inner();
    let version = m.map_version;
    for q in m.partitions.iter_mut().filter(|q| q.id == "p1") {
        q.node = node.into();
        q.epoch += 1;
    }
    m.map_version += 1;
    // A map set by hand in place of the move's own drops its record (D332 PR 2).
    m.moves.clear();
    client(writer)
        .await
        .set_map(SetMapRequest {
            force: false,
            expected_map_version: version,
            map: Some(m),
            copies: vec!["p1".into()],
        })
        .await
        .unwrap();
}

/// Whether node `port` lists p1 in `state`.
async fn p1_is(port: u16, state: crate::serve::proto::LocalPartitionState) -> bool {
    client(port)
        .await
        .status(StatusRequest::default())
        .await
        .is_ok_and(|s| {
            s.into_inner()
                .partitions
                .iter()
                .any(|lp| lp.id == "p1" && lp.state() == state)
        })
}

#[test]
fn a_move_off_a_node_still_opening_the_partition_is_refused() {
    // #1848: the move's `Opening` refusal. c holds a checked copy of p1 at the next epoch
    // (a move stopped after its stamp), and the map then gives c p1: c's open is held, and
    // a move of p1 off c meanwhile is refused, not run against a partition mid-open.
    use crate::serve::proto::LocalPartitionState;
    let t = Cluster::start();
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        STOP.lock()
            .unwrap()
            .push((t.args.node.clone(), Step::Stamped));
        let stopped = within(super::super::moving::run(&t.args, "p1", "c", false, None)).await;
        assert!(stopped.is_err(), "the move stops after its stamp");
        let (release, wait) = std::sync::mpsc::channel::<()>();
        super::super::open::HOLD_OPEN
            .lock()
            .unwrap()
            .push((t.dirs[2].clone(), wait));
        give_p1_to(a, "c").await;
        eventually("c to be opening p1", async || {
            p1_is(c, LocalPartitionState::Opening).await
        })
        .await;
        let e = within(super::super::moving::run(&t.args, "p1", "b", false, None))
            .await
            .err()
            .expect("a move of p1 off c while c opens it is refused");
        assert!(
            e.message()
                .starts_with("partition p1 is still opening on node \"c\": run the move again"),
            "{}",
            e.message()
        );
        release.send(()).unwrap();
        // Then c's open goes on, and c serves p1 with its rows.
        eventually("c to serve p1", async || {
            get_row(b, "alice").await.ok().flatten() == Some(b"1".to_vec())
        })
        .await;
    });
}

#[test]
fn a_move_whose_set_another_moves_stamp_took_says_so_and_a_rerun_finishes() {
    // #1848: two moves of p1 at once, and the move's "installed nothing" error. The first
    // is held before its stamp; a second finds p1 closed and the set staged, and its stamp
    // installs that set (it stops there, as if killed). The first's stamp then finds no set:
    // it says another move is running, and changes nothing. Run again, the move finishes.
    let t = Cluster::start();
    let b = t.ports[1];
    t.rt.block_on(async {
        let (reached_tx, reached) = tokio::sync::oneshot::channel();
        let (release, held) = tokio::sync::oneshot::channel();
        super::super::moving::HOLD_BEFORE_STAMP
            .lock()
            .unwrap()
            .push((t.args.node.clone(), reached_tx, held));
        let args = t.args.clone();
        let first =
            tokio::spawn(
                async move { super::super::moving::run(&args, "p1", "c", false, None).await },
            );
        within(reached)
            .await
            .expect("the first move reaches its stamp");

        STOP.lock()
            .unwrap()
            .push((t.args.node.clone(), Step::Stamped));
        let e = within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .err()
            .expect("the second move stops after its stamp");
        assert!(e.message().contains("stopped after"), "{}", e.message());

        release.send(()).unwrap();
        let e = within(first)
            .await
            .unwrap()
            .err()
            .expect("the first move's stamp installs nothing");
        assert!(
            e.message().starts_with(
                "node \"c\" installed nothing at the stamp: another move of p1 is running. The \
                 map still gives p1 to \"a\" at epoch 1"
            ),
            "{}",
            e.message()
        );

        let r = within(super::super::moving::run(&t.args, "p1", "c", false, None))
            .await
            .unwrap_or_else(|e| panic!("the rerun failed: {}", e.message()));
        assert_eq!(r.document["epoch"], 2, "{:?}", r.document);
        eventually("c to serve p1", async || {
            get_row(b, "alice").await.ok().flatten() == Some(b"1".to_vec())
        })
        .await;
    });
}

#[test]
fn a_stamp_that_installs_nothing_or_restores_keeps_the_operators_fence() {
    // #1848: the stamp's two negatives beside the clear `a_partition_moved_back_...` tests.
    // A stamp that installs nothing leaves the copy the operator fenced, and its fence
    // (serve.md's promise); a restore's stamp leaves the fence for the restore to lift once
    // its map is set.
    use crate::serve::proto::{PartitionRequest, StampRequest};
    let t = Cluster::start();
    let a = t.ports[0];
    let p1 = || PartitionRequest {
        partition: "p1".into(),
        ..Default::default()
    };
    let fenced = || {
        super::super::fence::read_fenced(&t.dirs[0])
            .unwrap()
            .contains("p1")
    };
    let stamp = async |from: u64, restore: bool| {
        client(a)
            .await
            .stamp(StampRequest {
                cluster_id: "c1".into(),
                partition: "p1".into(),
                from_epoch: from,
                to_epoch: from + 1,
                restore,
                restore_from_cluster_id: String::new(),
                promote: false,
                replica_epoch: 0,
                create: false,
                create_move: String::new(),
                create_version: 0,
                transfer_prepares: Vec::new(),
            })
            .await
            .unwrap()
            .into_inner()
    };
    t.rt.block_on(async {
        client(a).await.fence(p1()).await.unwrap();
        client(a).await.close(p1()).await.unwrap();
        assert!(fenced(), "the close persists the operator's fence");

        // Nothing staged: a's own copy goes to epoch 2, nothing is installed, and its
        // fence stays.
        let lp = stamp(1, false).await;
        assert!(lp.files.is_empty(), "{lp:?}");
        assert!(fenced(), "a stamp that installs nothing keeps the fence");

        // A set staged and installed by a restore's stamp: the fence stays too.
        let manifest = super::stamp::upload_set(a, "p1", &t.dirs[0].join("p1.phdb"), 7).await;
        let lp = stamp(2, true).await;
        assert_eq!(lp.files, manifest, "the restore's stamp installs the set");
        assert!(fenced(), "a restore's stamp keeps the fence");
    });
}

#[test]
fn a_close_whose_drain_fails_leaves_the_partition_open_under_the_operators_fence() {
    // #1848: a close whose drain fails (writes admitted before the fence still running after
    // 30 s; the fault seam here). p1 is fenced on a since a started (no peer's map confirms
    // it: the map has p1 at epoch 2, a's file at 1). The close made that fence the
    // operator's and persisted it before the drain, so p1 stays open, fenced by the
    // operator, and `fenced.json` lists it: what a restart of a reads, so no peer's map lifts
    // it then (simp724's S1 on #1800).
    use crate::serve::proto::{FenceReason, LocalPartitionState, PartitionRequest};
    let t = Cluster::start_with(2, true);
    let a = t.ports[0];
    t.rt.block_on(async {
        super::super::close::FAIL_DRAIN
            .lock()
            .unwrap()
            .push(t.dirs[0].clone());
        let e = client(a)
            .await
            .close(PartitionRequest {
                partition: "p1".into(),
                ..Default::default()
            })
            .await
            .expect_err("the drain fails");
        assert_eq!(code(&e), "FailedPrecondition", "{e}");
        assert!(
            e.message()
                .contains("writes admitted before its fence still run"),
            "{e}"
        );
        assert_eq!(
            super::super::fence::read_fenced(&t.dirs[0]).unwrap(),
            ["p1".to_owned()].into(),
            "the operator's fence is persisted"
        );
        let lp = client(a)
            .await
            .status(StatusRequest::default())
            .await
            .unwrap()
            .into_inner()
            .partitions
            .into_iter()
            .find(|lp| lp.id == "p1")
            .unwrap();
        assert_ne!(
            lp.state(),
            LocalPartitionState::Closed,
            "still open: {lp:?}"
        );
        assert_eq!(lp.fence_reason(), FenceReason::Operator, "{lp:?}");
    });
}

#[test]
fn a_moves_wait_for_a_majority_to_take_its_map_gives_up_at_its_timeout() {
    // #1760 (the coordinator's call on Q4): after its map step, a move waits until a
    // majority of the map's nodes hold the map. With two of three nodes down, only one
    // does: the wait ends at its limit, saying how many hold it.
    let mut t = Cluster::start();
    let a = t.ports[0];
    let map = t.rt.block_on(async {
        client(a)
            .await
            .get_map(crate::serve::proto::GetMapRequest {})
            .await
            .unwrap()
            .into_inner()
    });
    // Each stopped node's port is held by this test once the node lets it go (#2074): a
    // parallel test's node can't then bind it and answer this test's dials at its own map
    // version. A dial here connects and never gets an answer, so it counts as missing.
    let mut held = Vec::new();
    for i in [1, 2] {
        let _ = t.stops.remove(1);
        let port = t.ports[i];
        let until = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            match std::net::TcpListener::bind(("127.0.0.1", port)) {
                Ok(l) => {
                    held.push(l);
                    break;
                }
                Err(e) => {
                    assert!(
                        std::time::Instant::now() < until,
                        "node {i}'s port {port} wasn't freed: {e}"
                    );
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }
    t.rt.block_on(async {
        let args = super::super::cli::NodeArgs {
            own: None,
            node: format!("http://127.0.0.1:{a}"),
            token_file: None,
            ca: None,
        };
        // All three nodes up a moment ago: a majority held the map then.
        let e = within(super::super::moving::majority_holds(
            &args,
            &map,
            map.map_version,
            Some(Duration::from_secs(2)),
        ))
        .await
        .expect_err("one node of three holds it");
        assert!(
            e.message().starts_with(&format!(
                "gave up waiting for a majority of the 3 nodes to take map version {} after \
                 2s (--timeout): 1 of 3 nodes hold it",
                map.map_version
            )),
            "{}",
            e.message()
        );
    });
}

#[test]
fn a_feed_on_a_new_owner_not_yet_confirmed_subscribes_and_gets_the_first_write_after_the_confirm() {
    // feed1248's test on the #1760 design: the fence guards writes only. c holds a checked
    // copy of p1 at the next epoch; a and b are down, and the map giving c p1 reaches c
    // alone, so c opens p1 and can't confirm it (one of three nodes holds the map). A feed
    // through c subscribes all the same, and writes there answer `Fenced`. When a and b come
    // back, c's rounds give them the map and confirm p1, and the first write after that
    // reaches the feed.
    use crate::serve::proto::feed_client::FeedClient;
    use crate::serve::proto::{
        LocalPartitionState, MutateRequest, PushMapRequest, SubscribeRequest, feed_event::Event,
    };
    let mut t = Cluster::start();
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        STOP.lock()
            .unwrap()
            .push((t.args.node.clone(), Step::Stamped));
        let stopped = within(super::super::moving::run(&t.args, "p1", "c", false, None)).await;
        assert!(stopped.is_err(), "the move stops after its stamp");
    });
    let v2 = t.rt.block_on(async {
        let mut m = client(a)
            .await
            .get_map(crate::serve::proto::GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        m.map_version += 1;
        for p in m.partitions.iter_mut().filter(|p| p.id == "p1") {
            p.node = "c".into();
            p.epoch += 1;
        }
        // A map made by hand in place of the move's own drops its record (D332 PR 2).
        m.moves.clear();
        m
    });
    // Each port held for its node's restart, so a parallel test can't take it meanwhile
    // (#2309).
    let mut held = Vec::new();
    for i in [0, 1] {
        let _ = t.stops.remove(0);
        let port = t.ports[i];
        t.rt.block_on(stopped(port));
        held.push(HeldPort::take(port));
    }
    let mut held = held.into_iter();
    let mut feed = t.rt.block_on(async {
        client(c)
            .await
            .push_map(PushMapRequest { map: Some(v2) })
            .await
            .unwrap();
        eventually("c to open p1, unconfirmed", async || {
            client(c)
                .await
                .status(StatusRequest::default())
                .await
                .is_ok_and(|s| {
                    s.into_inner().partitions.iter().any(|lp| {
                        lp.id == "p1"
                            && lp.state() == LocalPartitionState::Fenced
                            && lp.awaiting_peers
                    })
                })
        })
        .await;
        // Status shows p1 open only once c's router has it (#2113; #2072 waited for that
        // here): a write reaches its gate at once.
        let e = data(c)
            .await
            .mutate(MutateRequest {
                replication: 0,
                writes: Some(put_row("amy", "0")),
                durability: 0,
            })
            .await
            .expect_err("an unconfirmed partition takes no write");
        assert_eq!(code(&e), "Fenced", "{e}");
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{c}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let feed = FeedClient::new(channel)
            .subscribe(SubscribeRequest {
                tables: vec!["users".into()],
                allow_partial: true,
                ..Default::default()
            })
            .await
            .expect("a feed on an unconfirmed partition subscribes")
            .into_inner();
        let e = data(c)
            .await
            .mutate(MutateRequest {
                replication: 0,
                writes: Some(put_row("amy", "1")),
                durability: 0,
            })
            .await
            .unwrap_err();
        assert_eq!(code(&e), "Fenced", "{e}");
        feed
    });
    // a and b come back, each with the map c alone held.
    for (i, (id, p)) in [(0, ("a", "p1")), (1, ("b", "p2"))] {
        let l = held.next().unwrap().listen();
        let (stop, _) = data_node_full(
            &t.rt,
            &t.dirs[i],
            id,
            Some(p),
            l,
            "",
            crate::serve::server_tests::limits(),
            // a's p1 was closed by the move: it opens again from its file. b's is still open.
            (i == 1).then(|| t.dbs[1].clone()),
            true,
        );
        t.stops.push(stop);
    }
    t.rt.block_on(async {
        eventually("c's rounds to confirm p1", async || {
            p1_is(c, LocalPartitionState::Serving).await
        })
        .await;
        put(b, "amy", "2").await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let e = tokio::time::timeout_at(deadline, feed.message())
                .await
                .expect("amy's commit within 10 s")
                .unwrap()
                .expect("the stream ended");
            if let Some(Event::Commit(cm)) = &e.event
                && cm.changes.iter().any(|ch| ch.row.as_ref() == b"amy")
            {
                break;
            }
        }
        let _ = a;
    });
}

#[test]
fn a_node_the_newest_map_removed_doesnt_count_toward_its_majority() {
    // audit120's F1 on #1899: a round counts holders only among the nodes of the map it
    // ends with. v2 removes c, which serves nothing (nodes a and b); c alone took it. p1 is
    // fenced on a by the operator, a is still on v1, and b is down. An unfence of p1 runs a
    // round from v1: c answers with v2, which a installs, and a and c hold it, but c isn't
    // one of v2's nodes, so it's 1 of 2 and the unfence is refused. With b back, it lifts.
    use crate::serve::proto::{GetMapRequest, PartitionRequest, PushMapRequest};
    let mut t = Cluster::start();
    let [a, b, c] = t.ports;
    let p1 = || PartitionRequest {
        partition: "p1".into(),
        ..Default::default()
    };
    let v2 = t.rt.block_on(async {
        client(a).await.fence(p1()).await.unwrap();
        let mut m = client(a)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        m.map_version += 1;
        m.nodes.retain(|n| n.id != "c");
        m
    });
    // b stops; c takes v2 alone.
    let _ = t.stops.remove(1);
    t.rt.block_on(stopped(b));
    // Held for b's restart, so a parallel test's node can't take it meanwhile (#2309).
    let held = HeldPort::take(b);
    t.rt.block_on(async {
        client(c)
            .await
            .push_map(PushMapRequest { map: Some(v2) })
            .await
            .unwrap();
        let e = client(a).await.unfence(p1()).await.unwrap_err();
        assert_eq!(code(&e), "FailedPrecondition", "{e}");
        assert!(
            e.message().contains("1 of 2 nodes hold map version 2"),
            "c, removed by v2, isn't counted: {e}"
        );
        let m = client(a)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(m.map_version, 2, "the round took c's newer map");
    });
    let l = held.listen();
    let (stop, _) = data_node_full(
        &t.rt,
        &t.dirs[1],
        "b",
        Some("p2"),
        l,
        "",
        crate::serve::server_tests::limits(),
        Some(t.dbs[1].clone()),
        true,
    );
    t.stops.push(stop);
    t.rt.block_on(async {
        eventually("the unfence to be confirmed once b holds v2", async || {
            client(a).await.unfence(p1()).await.is_ok()
        })
        .await;
    });
}

/// A TCP proxy in front of a node, for a node that keeps its connection up and stops
/// reading or sending (#1950): each direction forwards until its flag is set.
struct Proxy {
    /// `host:port`, as a map's address.
    address: String,
    /// Set: nothing more reaches the node.
    to_node: Arc<std::sync::atomic::AtomicBool>,
    /// Set: nothing more comes back from the node.
    from_node: Arc<std::sync::atomic::AtomicBool>,
    /// Not 0: `from_node` is set once this many bytes have gone to the node, before the
    /// byte that reaches it is forwarded. So a reply the node gives only after it took
    /// more than this never comes back.
    mute_after: Arc<std::sync::atomic::AtomicU64>,
    stop: Arc<std::sync::atomic::AtomicBool>,
}

impl Proxy {
    fn to(port: u16) -> Self {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        listener.set_nonblocking(true).unwrap();
        let flags: [Arc<std::sync::atomic::AtomicBool>; 3] = Default::default();
        let [to_node, from_node, stop] = flags.clone();
        let mute_after = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mute = (Arc::clone(&mute_after), Arc::clone(&from_node));
        std::thread::spawn(move || {
            let [to_node, from_node, stop] = flags;
            // `mute`: the count that sets a flag (`mute_after`), on the way to the node.
            type Mute = Option<(
                Arc<std::sync::atomic::AtomicU64>,
                Arc<std::sync::atomic::AtomicBool>,
            )>;
            let pump = |mut from: std::net::TcpStream,
                        mut to: std::net::TcpStream,
                        stalled: Arc<std::sync::atomic::AtomicBool>,
                        stop: Arc<std::sync::atomic::AtomicBool>,
                        mute: Mute| {
                from.set_read_timeout(Some(Duration::from_millis(20)))
                    .unwrap();
                std::thread::spawn(move || {
                    let mut buf = [0u8; 16 << 10];
                    let mut forwarded = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        if stalled.load(Ordering::Relaxed) {
                            std::thread::sleep(Duration::from_millis(5));
                            continue;
                        }
                        let read = from.read(&mut buf);
                        // Held, not dropped, when the flag was set during the read: what
                        // was read before it goes on only once the flag clears.
                        while stalled.load(Ordering::Relaxed) && !stop.load(Ordering::Relaxed) {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        if let (Ok(n), Some((after, flag))) = (&read, &mute) {
                            forwarded += *n as u64;
                            let after = after.load(Ordering::Relaxed);
                            if after != 0 && forwarded >= after {
                                flag.store(true, Ordering::Relaxed);
                            }
                        }
                        match read {
                            Ok(0) => break,
                            Ok(n) if to.write_all(&buf[..n]).is_err() => break,
                            Ok(_) => {}
                            Err(e)
                                if matches!(
                                    e.kind(),
                                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                                ) => {}
                            Err(_) => break,
                        }
                    }
                });
            };
            while !stop.load(Ordering::Relaxed) {
                let Ok((client, _)) = listener.accept() else {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                };
                client.set_nonblocking(false).unwrap();
                let node = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
                pump(
                    client.try_clone().unwrap(),
                    node.try_clone().unwrap(),
                    Arc::clone(&to_node),
                    Arc::clone(&stop),
                    Some(mute.clone()),
                );
                pump(
                    node,
                    client,
                    Arc::clone(&from_node),
                    Arc::clone(&stop),
                    None,
                );
            }
        });
        Self {
            address,
            to_node,
            from_node,
            mute_after,
            stop,
        }
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// Fences and closes p1 on a by hand, as a move's first step does, and returns its closed
/// set once hashed.
async fn close_p1(t: &Cluster) -> Vec<crate::serve::proto::PartitionFile> {
    let a = t.ports[0];
    let p1 = || crate::serve::proto::PartitionRequest {
        partition: "p1".into(),
        ..Default::default()
    };
    client(a).await.fence(p1()).await.unwrap();
    client(a).await.close(p1()).await.unwrap();
    let old = at(t, "a", &format!("127.0.0.1:{a}")).await;
    super::super::moving::closed_files(&old, "p1", Some(Duration::from_secs(20)))
        .await
        .unwrap_or_else(|e| panic!("{}", e.message()))
}

/// The move's channel to node `id` at `address` (`host:port`).
async fn at(t: &Cluster, id: &str, address: &str) -> super::super::moving::At {
    super::super::moving::At::new(&t.args, id, address)
        .await
        .unwrap_or_else(|e| panic!("{}", e.message()))
}

/// Text that doesn't compress to nothing, `bytes` long.
fn noise(seed: u64, bytes: usize) -> String {
    let mut x = seed | 1;
    (0..bytes)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            char::from(b'a' + (x % 26) as u8)
        })
        .collect()
}

#[test]
fn a_copy_the_new_node_refuses_part_way_fails_with_the_nodes_reason() {
    // #1950, 1: the new node ends the upload while the old one still sends. The download
    // stops, and the move's error is the new node's answer, not the download's. The refusal
    // here: the set claims the file is 1 byte long, so c refuses its first chunk, with
    // megabytes of it still to come from a.
    use super::super::moving::{Set, copy_file};
    let t = Cluster::start();
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        for i in 0..40 {
            put(b, &format!("big{i:02}"), &noise(i, 400 << 10)).await;
        }
        let files = close_p1(&t).await;
        let f = files.iter().max_by_key(|f| f.bytes).unwrap();
        assert!(
            f.bytes > 12 << 20,
            "the test needs a file many chunks long: {files:?}"
        );
        let short = crate::serve::proto::PartitionFile {
            bytes: 1,
            ..f.clone()
        };
        let lied: Vec<_> = files
            .iter()
            .map(|g| if g.name == f.name { &short } else { g }.clone())
            .collect();
        let set = Set {
            cluster: "c1",
            p: "p1",
            e: 1,
            files: &lied,
        };
        let (old, new) = (
            at(&t, "a", &format!("127.0.0.1:{a}")).await,
            at(&t, "c", &format!("127.0.0.1:{c}")).await,
        );
        let stall = crate::serve::download::STALL;
        let e = within(copy_file(&old, &new, &set, &short, stall))
            .await
            .expect_err("c takes 1 byte of it at most");
        assert!(
            e.message().contains("more bytes than the file's 1"),
            "{}",
            e.message()
        );
    });
}

#[test]
fn a_copy_gives_up_on_a_node_that_goes_quiet_and_a_rerun_finishes_the_move() {
    // #1950, 2 and 4: either node of a copy can keep its connection up and stop. The old
    // one sending nothing was bounded (60 s in a move, 300 ms here); the new one taking
    // nothing wasn't, and the move waited for ever. Both now fail the copy, saying which
    // node and to run the move again, and the rerun finishes it.
    use super::super::moving::{Set, copy_file};
    let t = Cluster::start();
    let [a, b, c] = t.ports;
    let wait = Some(Duration::from_secs(20));
    t.rt.block_on(async {
        let files = close_p1(&t).await;
        let set = Set {
            cluster: "c1",
            p: "p1",
            e: 1,
            files: &files,
        };
        let stall = Duration::from_millis(300);
        let direct = |port: u16| format!("127.0.0.1:{port}");

        let quiet_a = Proxy::to(a);
        let (old, new) = (
            at(&t, "a", &quiet_a.address).await,
            at(&t, "c", &direct(c)).await,
        );
        quiet_a.from_node.store(true, Ordering::Relaxed);
        let e = within(copy_file(&old, &new, &set, &files[0], stall))
            .await
            .expect_err("a sends nothing");
        assert!(
            e.message().contains("node \"a\" sent nothing of")
                && e.message().contains("run the move again to resume"),
            "{}",
            e.message()
        );

        let deaf_c = Proxy::to(c);
        let (old, new) = (
            at(&t, "a", &direct(a)).await,
            at(&t, "c", &deaf_c.address).await,
        );
        deaf_c.to_node.store(true, Ordering::Relaxed);
        let e = within(copy_file(&old, &new, &set, &files[0], stall))
            .await
            .expect_err("c takes nothing");
        assert!(
            e.message().contains("node \"c\" took nothing of")
                && e.message().contains("run the move again to resume"),
            "{}",
            e.message()
        );

        within(super::super::moving::run(&t.args, "p1", "c", false, wait))
            .await
            .unwrap_or_else(|e| panic!("the rerun failed: {}", e.message()));
        assert_eq!(get_row(b, "alice").await.unwrap(), Some(b"1".to_vec()));
    });
}

#[test]
fn an_upload_whose_node_stops_reading_mid_file_ends_stalled_without_its_answer() {
    // #1950, 4: the node answers the status call, then takes nothing more with the
    // connection up. The feed's messages fill what the connection buffers, one then waits
    // the stall bound, and the pass ends there: it doesn't wait for an answer the node
    // may never give.
    use super::super::transfer::{Stopped, upload_file};
    let t = Cluster::start();
    let c = t.ports[2];
    t.rt.block_on(async {
        let files = close_p1(&t).await;
        let deaf_c = Proxy::to(c);
        let url = format!("http://{}", deaf_c.address);
        let (channel, token) = super::super::cli::channel(&t.args, &url)
            .await
            .unwrap_or_else(|e| panic!("{}", e.message()));
        let mut admin = crate::serve::proto::admin_client::AdminClient::new(channel);
        let header = crate::serve::proto::PartitionUploadHeader {
            partition: "p1".into(),
            cluster_id: "c1".into(),
            epoch: 1,
            upload_id: "00112233445566778899aabbccddeeff".into(),
            purpose: crate::serve::proto::PartitionUploadPurpose::Relocate as i32,
            file: Some(files[0].clone()),
            manifest: files.clone(),
        };
        let stops = Arc::clone(&deaf_c.to_node);
        let pass = within(upload_file(
            &mut admin,
            token.as_deref(),
            header,
            Duration::from_millis(300),
            |_, mut feed| async move {
                stops.store(true, Ordering::Relaxed);
                let chunk = prost::bytes::Bytes::from(vec![0u8; feed.max()]);
                while feed.send(chunk.clone()).await.is_ok() {}
                Ok::<(), std::convert::Infallible>(())
            },
        ))
        .await;
        assert!(matches!(pass, Err(Stopped::Stalled)));
    });
}

#[test]
fn an_upload_whose_node_never_answers_after_the_last_byte_ends_unanswered() {
    // #1983: the node answers the status call and takes what is sent, then nothing comes
    // back from it with the connection up. The source is done, so only the wait for the
    // node's reply is left, and it ends at its bound: the stall, plus the file's size at
    // the floor rate.
    use super::super::transfer::{Stopped, upload_file};
    let t = Cluster::start();
    let c = t.ports[2];
    t.rt.block_on(async {
        let files = close_p1(&t).await;
        let mute_c = Proxy::to(c);
        let url = format!("http://{}", mute_c.address);
        let (channel, token) = super::super::cli::channel(&t.args, &url)
            .await
            .unwrap_or_else(|e| panic!("{}", e.message()));
        let mut admin = crate::serve::proto::admin_client::AdminClient::new(channel);
        let header = crate::serve::proto::PartitionUploadHeader {
            partition: "p1".into(),
            cluster_id: "c1".into(),
            epoch: 1,
            upload_id: "ffeeddccbbaa99887766554433221100".into(),
            purpose: crate::serve::proto::PartitionUploadPurpose::Relocate as i32,
            file: Some(files[0].clone()),
            manifest: files.clone(),
        };
        let stops = Arc::clone(&mute_c.from_node);
        let pass = within(upload_file(
            &mut admin,
            token.as_deref(),
            header,
            Duration::from_millis(300),
            |_, mut feed| async move {
                stops.store(true, Ordering::Relaxed);
                // One small chunk: it fits what the connection buffers, so the feed
                // itself never stalls.
                let chunk = prost::bytes::Bytes::from(vec![0u8; 1 << 10]);
                assert!(feed.send(chunk).await.is_ok());
                Ok::<(), std::convert::Infallible>(())
            },
        ))
        .await;
        // 300 ms, plus the file's size at the floor rate.
        let Err(Stopped::Unanswered(bound)) = pass else {
            panic!("the pass didn't end unanswered");
        };
        assert!(bound >= Duration::from_millis(300), "{bound:?}");
    });
}

#[test]
fn a_restores_upload_a_node_never_answers_fails_once_and_says_to_run_it_again() {
    // #1983, in a restore: the node takes the whole copy and never answers. That is
    // final, after one bound: a resume would send nothing and wait as long again. A dead
    // node is another case (it fails the status call); this is a hung hash or sync.
    use super::super::restore::{Copy, Job, upload};
    use sha2::Digest;
    let t = Cluster::start();
    let c = t.ports[2];
    t.rt.block_on(async {
        // 32 KiB: more than the status call's bytes by far, and within what a connection
        // takes with nothing coming back. So the proxy's count is passed in the upload,
        // after the status call's answer and before the upload's.
        let data = noise(7, 32 << 10);
        let path = t.dirs[0].join("a-copy");
        std::fs::write(&path, &data).unwrap();
        let mute_c = Proxy::to(c);
        mute_c.mute_after.store(8 << 10, Ordering::Relaxed);
        let job = Job {
            copy: Copy {
                partition: "p1".into(),
                path,
                epoch: 1,
                bytes: data.len() as u64,
                sha256: sha2::Sha256::digest(data.as_bytes()).into(),
            },
            node: "c".into(),
            url: format!("http://{}", mute_c.address),
            epoch: 2,
            earlier: false,
        };
        let e = within(upload(
            &t.args,
            None,
            "c1",
            &job,
            Duration::from_millis(300),
        ))
        .await
        .expect_err("c never answers");
        assert!(
            e.message()
                .contains("the node took the file and gave no answer for")
                && e.message().contains("run the restore again"),
            "final after one bound, where a break would resume and end without this text: {}",
            e.message()
        );
    });
}

#[test]
fn a_move_copies_a_closed_set_that_holds_an_empty_file() {
    // #1950, 3: a crash can leave a 0-byte WAL stream file in a set. Its only chunk
    // carries the hash and no data, the new node finishes it from a header alone, and the
    // move goes through.
    let t = Cluster::start();
    let [a, b, _] = t.ports;
    let wait = Some(Duration::from_secs(20));
    t.rt.block_on(async {
        let p1 = || crate::serve::proto::PartitionRequest {
            partition: "p1".into(),
            ..Default::default()
        };
        client(a).await.fence(p1()).await.unwrap();
        let next = std::fs::read_dir(&t.dirs[0])
            .unwrap()
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                name.strip_prefix("p1.phdb-wal-")?.parse::<u64>().ok()
            })
            .max()
            .map_or(0, |n| n + 1);
        std::fs::write(t.dirs[0].join(format!("p1.phdb-wal-{next}")), b"").unwrap();
        let files = close_p1(&t).await;
        assert!(
            files.iter().any(|f| f.bytes == 0),
            "the closed set lists the empty file: {files:?}"
        );
        within(super::super::moving::run(&t.args, "p1", "c", false, wait))
            .await
            .unwrap_or_else(|e| panic!("the move failed: {}", e.message()));
        assert_eq!(get_row(b, "alice").await.unwrap(), Some(b"1".to_vec()));
    });
}

/// #2399: a map built on an older one, set after another change landed, is refused as a
/// compare-and-set conflict (`Conflict`, retry-safe), not as an invalid map. `phdb cluster`
/// reads the version it expects again just before it sends (#2249), so the stale map's
/// expected version matches the writer's; before this, the writer then refused it later,
/// "map_version N isn't newer than this node's N", which every caller read as a refused
/// change rather than a lost race.
#[test]
fn a_map_built_on_an_older_one_is_refused_as_a_conflict() {
    let t = Cluster::start();
    t.rt.block_on(async {
        let read = async || {
            client(t.ports[0])
                .await
                .get_map(crate::serve::proto::GetMapRequest {})
                .await
                .unwrap()
                .into_inner()
        };
        let base = read().await;
        // Built on `base`, but set only after another change.
        let mut stale = base.clone();
        stale.map_version += 1;
        stale.nodes[1].weight = 3;
        let mut theirs = base.clone();
        theirs.map_version += 1;
        theirs.nodes[2].weight = 2;
        super::super::cli::set_map(&t.args, theirs, false, Vec::new())
            .await
            .unwrap();
        let now = read().await;
        assert_eq!(now.map_version, base.map_version + 1);
        // Straight to the writer, expecting its current version, as `phdb cluster` sends.
        let refused = client(t.ports[0])
            .await
            .set_map(SetMapRequest {
                force: false,
                expected_map_version: now.map_version,
                map: Some(stale.clone()),
                copies: Vec::new(),
            })
            .await
            .unwrap_err();
        assert_eq!(
            super::replicas::code_of(&refused),
            "Conflict",
            "{refused:?}"
        );
        assert!(
            refused.message().contains("built on an older map"),
            "{}",
            refused.message()
        );
        // Through `phdb cluster`'s set, the failure keeps the code.
        let Err(f) = super::super::cli::set_map(&t.args, stale, false, Vec::new()).await else {
            panic!("the stale map was set");
        };
        assert_eq!(f.code(), "Conflict", "{}", f.message());
        // Nothing of it landed.
        let after = read().await;
        assert_eq!(after.map_version, now.map_version);
        assert_eq!(after.nodes[1].weight, now.nodes[1].weight);
    });
}
