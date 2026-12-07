//! D336 PR 3a: an old owner's tail, replayed into its partition's new owner. c owns p3 with
//! b's copy following it; b's copy stops applying (the `HOLD_APPLIES` seam, still hearing
//! c), so what c commits then is c's alone; c is cut off and failed over to b, and the
//! event records c's tail PENDING. Once c is back, `phdb cluster replay-tail p3` replays
//! it on b from c's file (`Cluster.ReadTail`) and sets the tail DONE.

use super::*;
use crate::serve::proto::{
    CreateTableRequest, DropTableRequest, FamilySpec, TablePlacementRequest, TailState,
    schema_client::SchemaClient,
};

/// A schema client of the node at `port`.
async fn schema(port: u16) -> SchemaClient<tonic::transport::Channel> {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    SchemaClient::new(channel)
}

/// Creates table `name` (family `f`) wholly on p3, through the writer at `port`.
async fn create_on_p3(port: u16, name: &str) {
    schema(port)
        .await
        .create_table(CreateTableRequest {
            name: name.into(),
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
}

/// Drops table `name` through the writer at `port`.
async fn drop_table(port: u16, name: &str) {
    schema(port)
        .await
        .drop_table(DropTableRequest { name: name.into() })
        .await
        .unwrap();
}

/// Puts `value` in `table`'s row `row` (`f:q`) through `port`, retried while a node that
/// just took a map still reconciles it: the commit's seqno.
async fn put_in(port: u16, table: &str, row: &str, value: &str) -> u64 {
    let mut w = put_row(row, value);
    w.row.as_mut().unwrap().table = table.into();
    let mut last = None;
    for _ in 0..100 {
        match data(port)
            .await
            .mutate(crate::serve::proto::MutateRequest {
                replication: 0,
                writes: Some(w.clone()),
                durability: 0,
            })
            .await
        {
            Ok(r) => return r.into_inner().commit.map_or(0, |c| c.seqno),
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("put {table}/{row}: {last:?}");
}

/// `table`'s row `row` (`f:q`) through `port`.
async fn get_in(port: u16, table: &str, row: &str) -> Result<Option<Vec<u8>>, tonic::Status> {
    let reply = data(port)
        .await
        .get(crate::serve::proto::GetRequest {
            table: table.into(),
            row: row.as_bytes().to_vec().into(),
            family: "f".into(),
            qualifier: b"q".to_vec().into(),
            ..Default::default()
        })
        .await?;
    Ok(reply.into_inner().cell.map(|c| c.value.to_vec()))
}

/// p3's partition failover event in `m`.
fn p3_event(m: &crate::serve::proto::ClusterMap) -> Option<crate::serve::proto::FailoverEvent> {
    m.failovers
        .iter()
        .rfind(|e| e.kind() == crate::serve::proto::FailoverKind::Partition && e.partition == "p3")
        .cloned()
}

/// The rig with `tail_replay` adopted, tables `names` made on p3, and b's copy caught up
/// with c and then holding its applies: whatever c commits from here is its tail.
fn tail_rig(names: &[&str]) -> Rig {
    tail_rig_with(names, async |_| {})
}

/// [`tail_rig`], running `setup` with a's port once the tables are made, before b's copy
/// catches up and holds.
fn tail_rig_with(names: &[&str], setup: impl AsyncFnOnce(u16)) -> Rig {
    // Every node keeps a feed: a promoted copy too, which the crash tests subscribe to.
    tail_rig_on(Rig::start_feed(16 << 20), names, setup)
}

/// [`tail_rig_with`] from the rig `t` as started.
fn tail_rig_on(t: Rig, names: &[&str], setup: impl AsyncFnOnce(u16)) -> Rig {
    let t = failover_rig_from(t, true, &["b"]);
    let [a, b, _] = t.ports;
    t.rt.block_on(async {
        eventually("tail_replay to be adopted", async || {
            map_of(a)
                .await
                .adopted_features
                .iter()
                .any(|f| f == crate::serve::cluster::TAIL_REPLAY_FEATURE)
        })
        .await;
        let mut last = 0;
        for name in names {
            create_on_p3(a, name).await;
            last = put_in(a, name, "base", "v0").await;
        }
        setup(a).await;
        if let Some(name) = names.first() {
            last = put_in(a, name, "synced", "v0").await;
        }
        // Caught up: b's copy has applied the last of them (with the tables' schema before).
        eventually_within(
            Duration::from_secs(15),
            "b's copy to catch up with c",
            async || {
                replica_row(b, "p3")
                    .await
                    .is_some_and(|lp| lp.replica_applied_seqno >= last)
            },
        )
        .await;
    });
    crate::serve::replica::HOLD_APPLIES
        .lock()
        .unwrap()
        .push(t.dirs[1].clone());
    t
}

/// Cuts c off and promotes p3 to b by hand (`promote --old-unreachable`), with c's tail
/// PENDING; then lifts b's hold, joins c again and closes c's p3 there. Returns the event.
///
/// #2320: by hand, not by the writer's failover. b's held copy stops being fresh at the
/// tail's first commit, and c renews until the cut. A tail written over more than a
/// heartbeat (a slow runner's table drops, a spanning transaction) leaves b staler than c's
/// last renewal, which D330's rule refuses ("no fresh replica"), as it should. At
/// `replica_acks` 0, `--old-unreachable` takes no freshness check and records the same
/// PENDING tail. The writer's failover stays on: if it wins the race, its event is taken.
/// fence.rs's own tests cover the automatic failover.
fn fail_over_to_b(t: &Rig) -> crate::serve::proto::FailoverEvent {
    let a = t.ports[0];
    cut(t, 2, true);
    let e = t.rt.block_on(async {
        let args = super::super::super::cli::NodeArgs {
            own: None,
            node: format!("http://127.0.0.1:{a}"),
            token_file: None,
            ca: None,
        };
        eventually_why(FAILOVER_WINDOW * 2, "p3 to be promoted to b", async || {
            let on_b = |m: &crate::serve::proto::ClusterMap| {
                m.partitions.iter().any(|p| p.id == "p3" && p.node == "b")
            };
            if on_b(&map_of(a).await) {
                return Ok(());
            }
            let promoted = super::super::super::promote::promote(
                &args,
                "p3",
                "b",
                true,
                false,
                Some(Duration::from_secs(10)),
            )
            .await;
            if on_b(&map_of(a).await) {
                return Ok(());
            }
            let why = match promoted {
                Ok(_) => "the promote returned with p3 not on b".to_owned(),
                Err(f) => f.message().to_owned(),
            };
            Err(format!(
                "{why}; the writer's failover_blocked: {:?}",
                status_of(a).await.failover_blocked
            ))
        })
        .await;
        p3_event(&map_of(a).await).expect("p3's event")
    });
    crate::serve::replica::HOLD_APPLIES
        .lock()
        .unwrap()
        .retain(|d| *d != t.dirs[1]);
    cut(t, 2, false);
    // c, back, keeps p3 open as a fenced owner until it's closed: its file is the tail's
    // source only once closed (M2), and a replay until then stops on that, naming the close.
    let c = t.ports[2];
    t.rt.block_on(eventually_within(
        Duration::from_secs(20),
        "a replay to stop on c's open p3",
        async || {
            replay_tail(a, false).await.is_ok_and(|r| {
                r["note"]
                    .as_str()
                    .unwrap()
                    .contains("phdb cluster close p3")
            })
        },
    ));
    t.rt.block_on(eventually_within(
        Duration::from_secs(20),
        "c to close its p3",
        async || {
            client(c)
                .await
                .close(crate::serve::proto::PartitionRequest {
                    partition: "p3".into(),
                    ..Default::default()
                })
                .await
                .is_ok()
        },
    ));
    assert_eq!(e.tail_state(), TailState::Pending, "{e:?}");
    assert_eq!(e.from, "c", "{e:?}");
    assert!(!e.fork_token.is_empty(), "{e:?}");
    e
}

/// A replay report's JSON document: its summary's fields, and `replay` (the progress, with
/// its named `skips`).
type ReplayReport = std::collections::BTreeMap<String, serde_json::Value>;

/// `phdb cluster replay-tail p3` through a, with `dry_run`: the report.
async fn replay_tail(a: u16, dry_run: bool) -> Result<ReplayReport, String> {
    let args = super::super::super::cli::NodeArgs {
        own: None,
        node: format!("http://127.0.0.1:{a}"),
        token_file: None,
        ca: None,
    };
    super::super::super::replay_cli::run(
        &args,
        "p3",
        None,
        dry_run,
        false,
        Some(Duration::from_secs(20)),
    )
    .await
    .map(|r| r.document.into_iter().collect())
    .map_err(|f| format!("{f:?}"))
}

/// Replays p3's tail through a until the command sets it DONE (c's file may take a moment
/// to close once c is back): the last report.
async fn replay_until_done(a: u16) -> ReplayReport {
    let mut last = None;
    for _ in 0..60 {
        match replay_tail(a, false).await {
            Ok(r) if r["tail_state"] == "DONE" => return r,
            other => last = Some(other),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("the tail never reached DONE: {last:?}");
}

/// The coordinator's test (both ways): a table dropped and made again inside the tail, and
/// one dropped and made again after the failover. The old owner's commits to the first
/// table before its drop are skipped as dropped (the source's pre-scan gives them
/// `created` 0); its commit after the table was made again is replayed; every commit to the
/// second is skipped, since the new owner's table isn't the one they wrote. A table dropped
/// after the failover and not made again (cli692's third case) is skipped too, and stops
/// nothing. A plain table's tail commit is replayed; a dry run first applies nothing and
/// leaves the tail PENDING.
#[test]
fn a_tail_replays_into_the_new_owner_and_skips_tables_dropped_inside_or_after_it() {
    let t = tail_rig(&["t0", "inside", "after", "gone"]);
    let a = t.ports[0];
    t.rt.block_on(async {
        put_in(a, "t0", "k1", "v1").await;
        put_in(a, "inside", "gone", "x").await;
        drop_table(a, "inside").await;
        create_on_p3(a, "inside").await;
        put_in(a, "inside", "again", "y").await;
        put_in(a, "after", "late", "z").await;
        put_in(a, "gone", "late", "w").await;
    });
    let e = fail_over_to_b(&t);
    t.rt.block_on(async {
        drop_table(a, "after").await;
        create_on_p3(a, "after").await;
        // cli692's third case: dropped after the failover and not made again.
        drop_table(a, "gone").await;
        // Not on b: the tail is c's alone.
        assert_eq!(get_in(a, "t0", "k1").await.unwrap(), None);
        // A dry run judges the tail and changes nothing.
        let mut dry = None;
        for _ in 0..60 {
            match replay_tail(a, true).await {
                Ok(r) if r["running"] == false && r["note"] == "" => {
                    dry = Some(r);
                    break;
                }
                _ => tokio::time::sleep(Duration::from_millis(250)).await,
            }
        }
        let dry = dry.expect("a dry run to finish");
        assert_eq!(dry["tail_state"], "PENDING", "{dry:?}");
        assert!(dry["applied"].as_u64().unwrap() >= 2, "{dry:?}");
        assert_eq!(
            get_in(a, "t0", "k1").await.unwrap(),
            None,
            "a dry run applies nothing"
        );
        // A dry run reports its durable mark, not the end it read to, so it never looks
        // finished: a DONE made by hand at its end is refused (C4).
        let end = dry["source_end"].as_u64().unwrap();
        assert!(end > 0 && dry["mark"] == 0, "{dry:?}");
        let err = edited(a, &|m: &mut crate::serve::proto::ClusterMap| {
            for f in m.failovers.iter_mut().filter(|f| f.partition == "p3") {
                f.set_tail_state(TailState::Done);
                f.fork_token = Default::default();
                f.replayed_through = end;
            }
        })
        .await
        .unwrap_err();
        assert!(
            err.message().contains("reports no finished replay"),
            "{err:?}"
        );
        let r = replay_until_done(a).await;
        assert_eq!(r["refused"], 0, "{r:?}");
        assert_eq!(get_in(a, "t0", "k1").await.unwrap(), Some(b"v1".to_vec()));
        assert_eq!(
            get_in(a, "inside", "again").await.unwrap(),
            Some(b"y".to_vec())
        );
        assert_eq!(
            get_in(a, "inside", "gone").await.unwrap(),
            None,
            "written before its table's drop in the tail"
        );
        assert_eq!(
            get_in(a, "after", "late").await.unwrap(),
            None,
            "written to a table dropped after the failover"
        );
        assert_eq!(get_in(a, "t0", "base").await.unwrap(), Some(b"v0".to_vec()));
        let done = p3_event(&map_of(a).await).unwrap();
        assert_eq!(
            (done.to_epoch, done.tail_state()),
            (e.to_epoch, TailState::Done),
            "{done:?}"
        );
        assert!(done.replayed_through > 0, "{done:?}");
        assert!(done.fork_token.is_empty(), "{done:?}");
        // c's tail source closes once the tail isn't PENDING, not 60 s after its last read
        // (cli692's S-b on #2265): p3's file there is the node's again at once.
        let c = t.ports[2];
        eventually_within(
            Duration::from_secs(5),
            "c to close p3's tail source",
            async || {
                status_of(c).await.partitions.iter().all(|lp| {
                    !(lp.id == "p3" && lp.role() == crate::serve::proto::PartitionRole::TailSource)
                })
            },
        )
        .await;
        // The owner's fork row for the event goes once no PENDING tail names it.
        let b_dir = t.dirs[1].clone();
        eventually("b to prune p3's fork row", async || {
            crate::serve::cluster::tail_replay::seams::PRUNED
                .lock()
                .unwrap()
                .iter()
                .any(|(d, p, gone)| *d == b_dir && p == "p3" && gone.contains(&e.to_epoch))
        })
        .await;
        // Nothing PENDING is left to replay.
        let again = replay_tail(a, false).await.unwrap_err();
        assert!(again.contains("no PENDING"), "{again}");
    });
}

/// #2300: the replay's end reaches the new owner before c's source thread gives the source
/// back, so c can take the DONE map while its source is still busy, and that install's close
/// passes a busy source by. Held between the two until c has the DONE map, the source still
/// closes as soon as it's given back, not [`TAIL_SOURCE_IDLE`] later.
///
/// [`TAIL_SOURCE_IDLE`]: crate::serve::cluster::tail_source::TAIL_SOURCE_IDLE
#[test]
fn a_tail_source_given_back_after_its_tail_settled_closes_at_once() {
    use crate::serve::cluster::tail_source::seams::{HELD, HOLD_GIVE_BACK};
    let t = tail_rig(&["t0"]);
    let (a, c, c_dir) = (t.ports[0], t.ports[2], t.dirs[2].clone());
    t.rt.block_on(async {
        put_in(a, "t0", "k1", "v1").await;
    });
    let e = fail_over_to_b(&t);
    // A run reads the tail twice: each decision row's last value, then the replay. The
    // first stream's source goes back as ever; the replay's is held.
    HOLD_GIVE_BACK.lock().unwrap().push((c_dir.clone(), 1));
    let source_open =
        async || {
            status_of(c).await.partitions.iter().any(|lp| {
                lp.id == "p3" && lp.role() == crate::serve::proto::PartitionRole::TailSource
            })
        };
    t.rt.block_on(async {
        let r = replay_until_done(a).await;
        assert_eq!(r["refused"], 0, "{r:?}");
        assert_eq!(get_in(a, "t0", "k1").await.unwrap(), Some(b"v1".to_vec()));
        eventually("c to take the map with p3's tail DONE", async || {
            p3_event(&map_of(c).await)
                .is_some_and(|d| d.to_epoch == e.to_epoch && d.tail_state() == TailState::Done)
        })
        .await;
        assert!(
            HELD.lock().unwrap().contains(&c_dir),
            "c's source thread to be held before giving the source back"
        );
        assert!(
            source_open().await,
            "the held source is still c's tail source"
        );
        HOLD_GIVE_BACK.lock().unwrap().retain(|(d, _)| *d != c_dir);
        eventually_within(
            Duration::from_secs(5),
            "c to close p3's tail source once given back",
            async || !source_open().await,
        )
        .await;
    });
    HOLD_GIVE_BACK.lock().unwrap().retain(|(d, _)| *d != c_dir);
}

/// Where [`share_tail`] stops the first replay run (a seam): as a crash there would.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum StopAt {
    /// Between (b)'s drop of the copy's prepare and the apply.
    AfterDrop,
    /// Right after a tail commit's apply, with its mark.
    AfterApply,
}

/// The home's (p1, on a) spanning transaction whose p3 share is in c's tail: committed
/// whole before the failover, so its home's decision row says COMMITTED. With `in_doubt`,
/// b's copy held the share's replicated prepare (D335 PR 4b) and not its decided commit, so
/// b's promote leaves the share in doubt there (Amendment 5's (b)); the resolver defers it
/// while the tail is PENDING (MUST 4, option A), and the replay decides it. Without, the
/// replay asks the home (a). The first replay run stops at `stop`; the rerun finishes the
/// tail.
fn share_tail(in_doubt: bool, stop: StopAt) {
    use crate::serve::cluster::spanning::seams::{self as spanning_seams, Step};
    use crate::serve::cluster::tail_replay::seams;
    use crate::serve::proto::{SubscribeRequest, feed_event::Event};
    let t = tail_rig(&["t0"]);
    let [a, b, c] = t.ports;
    let b_dir = t.dirs[1].clone();
    let xid = t.rt.block_on(async {
        let r = crate::serve::proto::BeginRequest {
            durability: 0,
            route: route_row("alice"),
            spans_partitions: true,
        };
        let xid = txns(a).await.begin(r).await.unwrap().into_inner().txn_id;
        let mut share = put_row("kx", "vx");
        share.row.as_mut().unwrap().table = "t0".into();
        txn_write(a, &xid, vec![put_row("alice", "home"), share], None)
            .await
            .unwrap();
        if !in_doubt {
            commit(a, &xid, None).await.unwrap();
            return xid;
        }
        // b's copy applies the share's prepare, then holds again before its decided commit.
        crate::serve::replica::HOLD_APPLIES
            .lock()
            .unwrap()
            .retain(|d| *d != b_dir);
        let pause = spanning_seams::pause(&xid, Step::Decide);
        let committing = {
            let xid = xid.clone();
            tokio::spawn(async move { commit(a, &xid, None).await })
        };
        pause.reached.notified().await;
        eventually_why(
            Duration::from_secs(20),
            "b's copy to hold the share's prepare",
            async || {
                let lp = replica_row(b, "p3").await;
                if lp
                    .as_ref()
                    .is_some_and(|lp| lp.held_prepares.iter().any(|h| h.xid == xid))
                {
                    return Ok(());
                }
                Err(format!("{lp:?}"))
            },
        )
        .await;
        crate::serve::replica::HOLD_APPLIES
            .lock()
            .unwrap()
            .push(b_dir.clone());
        pause.go.send(false).unwrap();
        committing.await.unwrap().unwrap();
        xid
    });
    let e = fail_over_to_b(&t);
    let asked = |dir: &PathBuf| {
        seams::ASKED_HOME
            .lock()
            .unwrap()
            .iter()
            .filter(|(d, _)| d == dir)
            .count()
    };
    t.rt.block_on(async {
        // c's file, closed, is the tail's source.
        eventually_within(Duration::from_secs(20), "c to keep p3's tail", async || {
            status_of(c)
                .await
                .partitions
                .iter()
                .any(|lp| lp.id == "p3" && lp.tail_kept.is_some())
        })
        .await;
        // Every commit from here on t0, through a: the replayed share's must be the only
        // event of the xid (the coordinator's condition (1): the drop reaches no one).
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{a}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut sub = crate::serve::proto::feed_client::FeedClient::new(channel)
            .subscribe(SubscribeRequest {
                tables: vec!["t0".into()],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        if in_doubt {
            // b's promote made its held prepare a share in doubt, which the resolver leaves
            // to the replay while the tail is PENDING.
            eventually_why(
                Duration::from_secs(20),
                "b's p3 to hold the share in doubt, deferred",
                async || {
                    let lp = status_of(b)
                        .await
                        .partitions
                        .into_iter()
                        .find(|lp| lp.id == "p3");
                    if lp.as_ref().is_some_and(|lp| {
                        lp.in_doubt_shares
                            .iter()
                            .any(|s| s.xid == xid && s.reason.starts_with("deferred"))
                    }) {
                        return Ok(());
                    }
                    Err(format!("{lp:?}"))
                },
            )
            .await;
        }
        let armed = match stop {
            StopAt::AfterDrop => &seams::STOP_AFTER_DROP,
            StopAt::AfterApply => &seams::STOP_AFTER_APPLY,
        };
        armed.lock().unwrap().push(b_dir.clone());
        // The first run: retried until it reaches the seam (c's source may not answer yet).
        let mut first = None;
        for _ in 0..60 {
            let r = replay_tail(a, false).await;
            if !armed.lock().unwrap().contains(&b_dir) {
                first = Some(r.unwrap());
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        let first = first.expect("the first run to reach the seam");
        assert_eq!(first["tail_state"], "PENDING", "{first:?}");
        assert!(
            first["note"].as_str().unwrap().contains("the test's stop"),
            "{first:?}"
        );
        let lp = status_of(b)
            .await
            .partitions
            .into_iter()
            .find(|lp| lp.id == "p3");
        assert!(
            lp.as_ref()
                .is_some_and(|lp| lp.in_doubt_shares.iter().all(|s| s.xid != xid)),
            "the drop leaves nothing in doubt: {lp:?}"
        );
        let applied_first = get_in(a, "t0", "kx").await.unwrap();
        match stop {
            StopAt::AfterDrop => assert_eq!(applied_first, None, "dropped, not yet applied"),
            StopAt::AfterApply => {
                let lp = status_of(b)
                    .await
                    .partitions
                    .into_iter()
                    .find(|lp| lp.id == "p3");
                assert_eq!(
                    applied_first,
                    Some(b"vx".to_vec()),
                    "{first:?} {:?}",
                    lp.and_then(|lp| lp.replay)
                );
            }
        }
        let before = asked(&b_dir);
        if in_doubt {
            assert_eq!(before, 0, "(b) asks no home");
        } else {
            assert_eq!(before, 1, "(a) asks the home");
        }
        let r = replay_until_done(a).await;
        assert_eq!(r["refused"], 0, "{r:?}");
        assert_eq!(get_in(a, "t0", "kx").await.unwrap(), Some(b"vx".to_vec()));
        match stop {
            // The rerun finds the share no longer in doubt and the mark unmoved: (a).
            StopAt::AfterDrop => assert_eq!(asked(&b_dir), before + 1),
            // The mark passed it: the rerun asks the home nothing.
            StopAt::AfterApply => assert_eq!(asked(&b_dir), before, "the rerun asked the home"),
        }
        let done = p3_event(&map_of(a).await).unwrap();
        assert_eq!(
            (done.to_epoch, done.tail_state()),
            (e.to_epoch, TailState::Done),
            "{done:?}"
        );
        // The xid's events on t0: the replayed share alone, once, with its origin.
        let mut mine = Vec::new();
        while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(2), sub.message())
            .await
            .map(Result::unwrap)
        {
            if ev.xid == xid.as_bytes() {
                mine.push(ev);
            }
        }
        assert_eq!(mine.len(), 1, "{mine:?}");
        assert!(
            matches!(mine[0].event, Some(Event::Commit(_))) && mine[0].replayed.is_some(),
            "{mine:?}"
        );
    });
    seams::ASKED_HOME
        .lock()
        .unwrap()
        .retain(|(d, _)| *d != b_dir);
}

/// Amendment 5's (b), the coordinator's crash-between test: a crash between the drop of
/// the copy's prepare and the apply leaves the share decided nowhere here and the mark
/// unmoved; the rerun asks the home (a) and applies it once. The drop reaches no feed
/// subscriber (condition (1)) and writes no decision row a resolver could read.
#[test]
fn a_crash_between_the_drop_of_a_prepare_in_doubt_and_its_apply_applies_the_share_once() {
    share_tail(true, StopAt::AfterDrop);
}

/// Amendment 5's (b): a crash after the drop-then-apply's commit; the rerun asks no home.
#[test]
fn a_crash_after_a_dropped_prepares_apply_reruns_without_asking_the_home() {
    share_tail(true, StopAt::AfterApply);
}

/// Amendment 5's (a): a share asked of its home, applied, then a crash; the rerun asks no
/// home again and applies nothing twice.
#[test]
fn a_crash_after_a_homes_share_applies_reruns_without_asking_the_home_again() {
    share_tail(false, StopAt::AfterApply);
}

/// The map at the writer (`a`), a version on and changed by `f`, set there.
async fn edited(
    a: u16,
    f: &dyn Fn(&mut crate::serve::proto::ClusterMap),
) -> Result<u64, tonic::Status> {
    let mut m = map_of(a).await;
    m.map_version += 1;
    f(&mut m);
    set_at(a, m).await
}

/// The writer's checks while c's tail is PENDING: a hand-made DONE is refused, with no mark
/// (map validation) or with one the owner never reported (C4); a map placing p3 on c, as
/// replica or owner, is refused (M1); a map dropping c is refused (C3). Once the replay sets
/// it DONE, c may hold a copy of p3 again.
#[test]
fn a_pending_tail_refuses_a_hand_made_done_and_maps_that_place_its_partition_on_the_old_node() {
    use crate::serve::proto::ClusterMap;
    let t = tail_rig(&["t0"]);
    let a = t.ports[0];
    t.rt.block_on(async {
        put_in(a, "t0", "k1", "v1").await;
    });
    let e = fail_over_to_b(&t);
    t.rt.block_on(async {
        let done = |through: u64| {
            move |m: &mut ClusterMap| {
                for f in m
                    .failovers
                    .iter_mut()
                    .filter(|f| f.partition == "p3" && f.to_epoch == e.to_epoch)
                {
                    f.set_tail_state(TailState::Done);
                    f.fork_token = Default::default();
                    f.replayed_through = through;
                }
            }
        };
        let err = edited(a, &done(0)).await.unwrap_err();
        assert!(err.message().contains("without a replay's mark"), "{err:?}");
        let err = edited(a, &done(1_000)).await.unwrap_err();
        assert!(
            err.message().contains("reports no finished replay"),
            "{err:?}"
        );
        let on_c = |replica: bool| {
            move |m: &mut ClusterMap| {
                for p in m.partitions.iter_mut().filter(|p| p.id == "p3") {
                    if replica {
                        p.replicas.push("c".into());
                    } else {
                        p.node = "c".into();
                        p.epoch += 1;
                    }
                }
            }
        };
        for replica in [true, false] {
            let err = edited(a, &on_c(replica)).await.unwrap_err();
            assert!(
                err.message().contains("old owner's tail pending"),
                "replica {replica}: {err:?}"
            );
        }
        let err = edited(a, &|m: &mut ClusterMap| {
            m.nodes.retain(|n| n.id != "c");
            for p in &mut m.partitions {
                p.replicas.retain(|r| r != "c");
            }
        })
        .await
        .unwrap_err();
        assert!(
            err.message()
                .contains("holds partition \"p3\"'s old owner's tail"),
            "{err:?}"
        );
        // The node's own net (M1): a stamp sent to c over its kept file, as a move's or a
        // restore's would be, is refused there whatever map its sender read.
        let err = client(t.ports[2])
            .await
            .stamp(crate::serve::proto::StampRequest {
                cluster_id: map_of(a).await.cluster_id,
                partition: "p3".into(),
                from_epoch: e.from_epoch,
                to_epoch: e.to_epoch + 10,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(
            err.message().contains("holds its old owner's tail"),
            "{err:?}"
        );
        let still = p3_event(&map_of(a).await).unwrap();
        assert_eq!(still.tail_state(), TailState::Pending, "{still:?}");
        // The replay's DONE lifts M1.
        replay_until_done(a).await;
        assert_eq!(get_in(a, "t0", "k1").await.unwrap(), Some(b"v1".to_vec()));
        edited(a, &on_c(true)).await.unwrap();
    });
}

/// simp724's S1 on #2265: a home's commit point in the tail (c) needs each unacked branch
/// in doubt on its owner. An owner the replay can't ask stops the run with the mark
/// unmoved, rather than counting as "not in doubt" and refusing the commit point for good;
/// once it answers, a rerun applies it. p3 (on c) is the home, p1 (on a) the branch, and
/// the commit stops after its commit point (the spanning seam), so p1's share stays in
/// doubt on a.
#[test]
fn a_commit_point_whose_branch_owner_cant_be_asked_stops_the_replay_with_its_mark_unmoved() {
    use crate::serve::cluster::spanning::seams::{Step, pause};
    let t = tail_rig(&["t0"]);
    let [a, b, _] = t.ports;
    t.rt.block_on(async {
        let r = crate::serve::proto::BeginRequest {
            durability: 0,
            route: route_row("zed"),
            spans_partitions: true,
        };
        let xid = txns(a).await.begin(r).await.unwrap().into_inner().txn_id;
        let mut home = put_row("kx", "vx");
        home.row.as_mut().unwrap().table = "t0".into();
        txn_write(a, &xid, vec![put_row("alice", "branch"), home], None)
            .await
            .unwrap();
        let p = pause(&xid, Step::Decide);
        let commit = {
            let xid = xid.clone();
            tokio::spawn(async move { commit(a, &xid, None).await })
        };
        p.reached.notified().await;
        p.go.send(true).unwrap();
        let _ = commit.await;
    });
    fail_over_to_b(&t);
    // b can't reach a's Status: p1's owner can't be asked.
    let pair = (t.dirs[1].clone(), format!("127.0.0.1:{a}"));
    super::super::super::CUT_BETWEEN
        .lock()
        .unwrap()
        .push(pair.clone());
    t.rt.block_on(async {
        let mut stopped = None;
        for _ in 0..60 {
            match replay_tail(a, false).await {
                Ok(r) if r["note"].as_str().unwrap().contains("couldn't be asked") => {
                    stopped = Some(r);
                    break;
                }
                _ => tokio::time::sleep(Duration::from_millis(250)).await,
            }
        }
        let r = stopped.expect("the replay to stop on p1's owner");
        assert_eq!(
            (r["tail_state"].as_str(), r["refused"].as_u64()),
            (Some("PENDING"), Some(0)),
            "{r:?}"
        );
        // Stopped before the source's end, with nothing applied past the commit point.
        assert_eq!(
            (r["source_end"].as_u64(), r["applied"].as_u64()),
            (Some(0), Some(0)),
            "{r:?}"
        );
        assert_eq!(get_in(b, "t0", "kx").await.unwrap(), None, "{r:?}");
    });
    super::super::super::CUT_BETWEEN
        .lock()
        .unwrap()
        .retain(|e| *e != pair);
    t.rt.block_on(async {
        let r = replay_until_done(a).await;
        assert_eq!(r["refused"], 0, "{r:?}");
        assert_eq!(get_in(b, "t0", "kx").await.unwrap(), Some(b"vx".to_vec()));
    });
}

/// A channel to the node at `port`.
async fn channel(port: u16) -> tonic::transport::Channel {
    tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap()
}

/// A text client of the node at `port`.
async fn text(
    port: u16,
) -> crate::serve::proto::text_client::TextClient<tonic::transport::Channel> {
    crate::serve::proto::text_client::TextClient::new(channel(port).await)
}

/// Puts document `id` in index `dt` through `port`, retried while the node reconciles.
async fn put_doc(port: u16, id: &str, body: &str) {
    let put = crate::serve::proto::TextPutRequest {
        index: "dt".into(),
        id: id.as_bytes().to_vec().into(),
        text: body.into(),
    };
    let mut last = None;
    for _ in 0..100 {
        match text(port).await.put(put.clone()).await {
            Ok(_) => return,
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("put {id}: {last:?}");
}

/// Deletes document `id` from index `dt` through `port`, retried as [`put_doc`].
async fn delete_doc(port: u16, id: &str) {
    let delete = crate::serve::proto::TextDeleteRequest {
        index: "dt".into(),
        id: id.as_bytes().to_vec().into(),
    };
    let mut last = None;
    for _ in 0..100 {
        match text(port).await.delete(delete.clone()).await {
            Ok(_) => return,
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("delete {id}: {last:?}");
}

/// The ids index `dt` finds for `query` through `port`, sorted; an error while the index
/// isn't searchable yet (still filling, or a node reconciling).
async fn hits(port: u16, query: &str) -> Result<Vec<String>, tonic::Status> {
    let reply = text(port)
        .await
        .search(crate::serve::proto::TextSearchRequest {
            index: "dt".into(),
            k: 10,
            query: Some(crate::serve::proto::text_search_request::Query::Syntax(
                query.into(),
            )),
            ..Default::default()
        })
        .await?
        .into_inner();
    let mut ids: Vec<String> = reply
        .hits
        .iter()
        .map(|h| String::from_utf8(h.id.to_vec()).unwrap())
        .collect();
    ids.sort();
    Ok(ids)
}

/// The named reasons in a replay report, in order.
fn reasons(r: &ReplayReport) -> Vec<String> {
    r["replay"]["skips"]
        .as_array()
        .map(|s| {
            s.iter()
                .map(|k| k["reason"].as_str().unwrap_or_default().to_owned())
                .collect()
        })
        .unwrap_or_default()
}

/// D336 Amendment 3 §4 (text), simp724's and ai1249's additions: a tail commit to a text
/// index replays through the index on the new owner, as one transaction, unless the
/// document's source cell changed there since (T1). A tail put of a document nobody
/// touched since is searchable for its terms; one rewritten since keeps the new terms
/// only; one deleted since stays deleted; a tail delete of a document rewritten since
/// leaves it. A write to the source cell without the index (D309's bypass) replays raw,
/// unindexed as on the old owner, and is named `text_bypass`.
#[test]
fn a_text_tail_replays_through_the_index_unless_the_document_changed_since() {
    let t = tail_rig_with(&["docs"], async |a| {
        text(a)
            .await
            .create_index(crate::serve::proto::CreateTextIndexRequest {
                name: "dt".into(),
                source_table: "docs".into(),
                source_family: "f".into(),
                source_qualifier: b"q".to_vec().into(),
                ..Default::default()
            })
            .await
            .unwrap();
        put_doc(a, "rewritten", "first words").await;
        put_doc(a, "deleted_since", "zeta words").await;
        put_doc(a, "tail_deleted", "delta words").await;
        eventually_within(Duration::from_secs(20), "dt to answer", async || {
            hits(a, "zeta").await.is_ok_and(|h| h == ["deleted_since"])
        })
        .await;
    });
    let a = t.ports[0];
    // c's tail.
    t.rt.block_on(async {
        put_doc(a, "fresh", "alpha tailone").await;
        put_doc(a, "rewritten", "beta tailtwo").await;
        put_doc(a, "deleted_since", "eta tailthree").await;
        delete_doc(a, "tail_deleted").await;
        // The bypass: the source cell written as a plain cell.
        put_in(a, "docs", "bypassed", "bypassword").await;
    });
    fail_over_to_b(&t);
    t.rt.block_on(async {
        // The new owner, since the fork.
        put_doc(a, "rewritten", "gamma newer").await;
        delete_doc(a, "deleted_since").await;
        put_doc(a, "tail_deleted", "epsilon back").await;
        // A dry run runs the checks and writes nothing (simp724's S1 on #2294).
        let mut dry = None;
        for _ in 0..60 {
            match replay_tail(a, true).await {
                Ok(r) if r["running"] == false && r["note"] == "" => {
                    dry = Some(r);
                    break;
                }
                _ => tokio::time::sleep(Duration::from_millis(250)).await,
            }
        }
        let dry = dry.expect("a dry run to finish");
        assert_eq!(dry["tail_state"], "PENDING", "{dry:?}");
        let named = reasons(&dry);
        assert_eq!(
            named.iter().filter(|n| *n == "superseded").count(),
            3,
            "{dry:?}"
        );
        assert!(named.iter().any(|n| n == "text_bypass"), "{dry:?}");
        assert!(
            hits(a, "tailone").await.unwrap().is_empty(),
            "a dry run writes nothing"
        );
        let r = replay_until_done(a).await;
        assert_eq!(r["refused"], 0, "{r:?}");
        let named = reasons(&r);
        assert_eq!(
            named.iter().filter(|n| *n == "superseded").count(),
            3,
            "{r:?}"
        );
        assert_eq!(
            named.iter().filter(|n| *n == "text_bypass").count(),
            1,
            "{r:?}"
        );
        let found = async |q: &str| hits(a, q).await.unwrap();
        assert_eq!(
            found("tailone").await,
            ["fresh"],
            "untouched since: replayed"
        );
        assert_eq!(found("alpha").await, ["fresh"]);
        assert!(found("tailtwo").await.is_empty(), "rewritten since");
        assert_eq!(found("newer").await, ["rewritten"]);
        assert!(found("tailthree").await.is_empty(), "deleted since");
        assert!(found("zeta").await.is_empty(), "deleted since");
        assert_eq!(found("epsilon").await, ["tail_deleted"], "rewritten since");
        // Raw, as the old owner wrote it: the cell is there, and the index doesn't have it.
        assert_eq!(
            get_in(a, "docs", "bypassed").await.unwrap(),
            Some(b"bypassword".to_vec())
        );
        assert!(found("bypassword").await.is_empty());
        let checked = text(a)
            .await
            .verify(crate::serve::proto::TextIndexRequest { index: "dt".into() })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(checked.forward_mismatch, 0, "{checked:?}");
    });
}

/// `--memory notes`, no embedder or model: memories are recalled by keyword.
fn notes() -> crate::serve::memslot::Recipe {
    crate::serve::memslot::Recipe {
        name: "notes".into(),
        embedder: None,
        create: Arc::new(|_| Ok(pigeonhole_memory::StoreOptions::new())),
        budget: (1 << 20, 8 << 20),
        args: crate::args::MemoryArgs::default(),
    }
}

/// Remembers `text` in namespace `ns` through `port`, linked to `links`: its id. Retried
/// while the node reconciles its store.
async fn remember(port: u16, ns: &str, text: &str, links: &[&[u8]]) -> Vec<u8> {
    use crate::serve::proto::{LinkType, MemoryLink, NewMemory, RememberRequest, link_type};
    let request = RememberRequest {
        namespace: ns.into(),
        memory: Some(NewMemory {
            text: text.into(),
            links: links
                .iter()
                .map(|to| MemoryLink {
                    to: to.to_vec().into(),
                    link_type: Some(LinkType {
                        kind: Some(link_type::Kind::Builtin(
                            crate::serve::proto::BuiltinLink::DerivedFrom as i32,
                        )),
                    }),
                    weight: 1.0,
                })
                .collect(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut last = None;
    for _ in 0..100 {
        let mut client = crate::serve::proto::memory_client::MemoryClient::new(channel(port).await);
        match client.remember(request.clone()).await {
            Ok(r) => return r.into_inner().id.to_vec(),
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("remember {text}: {last:?}");
}

/// D336 Amendment 3 §4 (memory), with ai1249's M1–M4: a tail commit to the memory store
/// replays whole, with its original ids, or is refused and named. A `remember` linked to a
/// memory untouched since replays, with the link both ways; one linked to a memory written
/// since (a link to it from a memory made here) is refused (`memory_newer`); one whose text
/// was remembered here since is refused (`memory_dedup_taken`). The store verifies after.
#[test]
fn a_memory_tail_replays_whole_or_is_refused_and_named() {
    let ids = std::sync::Mutex::new(Vec::new());
    let t = tail_rig_on(Rig::start_memory(16 << 20, notes), &["t0"], async |a| {
        let kept = remember(a, "ns", "alpha kept target", &[]).await;
        let touched = remember(a, "ns", "beta touched target", &[]).await;
        ids.lock().unwrap().extend([kept, touched]);
    });
    let [kept, touched]: [Vec<u8>; 2] = ids.into_inner().unwrap().try_into().unwrap();
    let a = t.ports[0];
    // c's tail.
    let (linked, refused) = t.rt.block_on(async {
        let linked = remember(a, "ns", "gamma links the kept one", &[&kept]).await;
        let refused = remember(a, "ns", "delta links the touched one", &[&touched]).await;
        remember(a, "ns", "epsilon said twice", &[]).await;
        (linked, refused)
    });
    fail_over_to_b(&t);
    let r = t.rt.block_on(async {
        // The new owner, since the fork: a link to `touched` writes its row; the same text.
        remember(a, "ns", "zeta links the touched one too", &[&touched]).await;
        remember(a, "ns", "epsilon said twice", &[]).await;
        replay_until_done(a).await
    });
    assert_eq!(r["refused"], 2, "{r:?}");
    let named = reasons(&r);
    assert!(named.iter().any(|n| n.starts_with("memory_newer")), "{r:?}");
    assert!(
        named.iter().any(|n| n.starts_with("memory_dedup_taken")),
        "{r:?}"
    );
    // b's file, read directly once b is stopped.
    let mut t = t;
    t.stop(1);
    // Its partitions close as the stopped server winds down: the file's lock goes then.
    let path = t.dirs[1].join("p3.phdb");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let db = loop {
        match pigeonhole::Pigeonhole::open(&path, pigeonhole::Options::default()) {
            Ok(db) => break db,
            Err(e) if e.code() == pigeonhole::ErrorCode::WriterLocked => {
                assert!(std::time::Instant::now() < deadline, "{e}");
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(e) => panic!("{e}"),
        }
    };
    let store = pigeonhole_memory::Store::open_without_embeddings(&db, "notes").unwrap();
    let id = |b: &[u8]| pigeonhole_memory::MemoryId::from_bytes(b).unwrap();
    let got = store
        .get(&id(&linked))
        .unwrap()
        .expect("replayed with its id");
    assert_eq!(got.text, "gamma links the kept one");
    assert!(got.links.iter().any(|l| l.id == id(&kept)), "{got:?}");
    let target = store.get(&id(&kept)).unwrap().unwrap();
    assert!(
        target.backlinks.iter().any(|l| l.id == id(&linked)),
        "{target:?}"
    );
    assert!(store.get(&id(&refused)).unwrap().is_none(), "refused whole");
    store.verify().unwrap();
}

/// A vectors client of the node at `port`.
async fn vectors(
    port: u16,
) -> crate::serve::proto::vectors_client::VectorsClient<tonic::transport::Channel> {
    crate::serve::proto::vectors_client::VectorsClient::new(channel(port).await)
}

/// Inserts `id` at `v` into index `vi` through `port`, retried while the node reconciles.
async fn insert_vector(port: u16, id: &str, v: [f32; 2]) {
    let insert = crate::serve::proto::VectorInsertRequest {
        index: "vi".into(),
        id: id.as_bytes().to_vec().into(),
        vector: Some(crate::serve::proto::Vector {
            element: crate::serve::proto::Element::F32 as i32,
            dim: 2,
            data: v
                .iter()
                .flat_map(|x| x.to_le_bytes())
                .collect::<Vec<u8>>()
                .into(),
        }),
    };
    let mut last = None;
    for _ in 0..100 {
        match vectors(port).await.insert(insert.clone()).await {
            Ok(_) => return,
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("insert {id}: {last:?}");
}

/// The id index `vi` finds nearest `v` through `port`.
async fn nearest(port: u16, v: [f32; 2]) -> Result<String, tonic::Status> {
    let hits = vectors(port)
        .await
        .search(crate::serve::proto::VectorSearchRequest {
            index: "vi".into(),
            query: Some(crate::serve::proto::Vector {
                element: crate::serve::proto::Element::F32 as i32,
                dim: 2,
                data: v
                    .iter()
                    .flat_map(|x| x.to_le_bytes())
                    .collect::<Vec<u8>>()
                    .into(),
            }),
            k: 1,
            nprobe: 64,
            ..Default::default()
        })
        .await?
        .into_inner()
        .hits;
    Ok(hits
        .first()
        .map(|h| String::from_utf8(h.id.to_vec()).unwrap())
        .unwrap_or_default())
}

/// D336 Amendment 3 §4 (vector), with ai1249's V1 and the pairing rule: a tail's client
/// write of a vector id replays through the index on the new owner. Tail inserts nobody
/// touched since are found by `nearest`; the tail's rebalances (its lists' splits) are the
/// index's own and skipped as derived; an id inserted again here since keeps the new
/// vector, the tail's superseded. The index verifies after.
#[test]
fn a_vector_tail_replays_its_client_writes_and_skips_its_rebalances() {
    let t = tail_rig_with(&["t0"], async |a| {
        vectors(a)
            .await
            .create_index(crate::serve::proto::CreateVectorIndexRequest {
                name: "vi".into(),
                spec: Some(crate::serve::proto::VectorSpec {
                    dim: 2,
                    element: crate::serve::proto::Element::F32 as i32,
                    metric: crate::serve::proto::Metric::L2 as i32,
                }),
                target_list_len: Some(4),
                follows: "t0".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        insert_vector(a, "base", [-100.0, -100.0]).await;
        eventually_within(Duration::from_secs(20), "vi to answer", async || {
            nearest(a, [-100.0, -100.0])
                .await
                .is_ok_and(|id| id == "base")
        })
        .await;
    });
    let a = t.ports[0];
    // c's tail: enough inserts to split lists of 4.
    t.rt.block_on(async {
        for i in 0..20u32 {
            insert_vector(a, &format!("t{i}"), [i as f32 * 3.0, 7.0]).await;
        }
        insert_vector(a, "again", [50.0, 50.0]).await;
    });
    fail_over_to_b(&t);
    t.rt.block_on(async {
        // The new owner, since the fork: `again` inserted at another place.
        insert_vector(a, "again", [-50.0, -50.0]).await;
        let r = replay_until_done(a).await;
        assert_eq!(r["refused"], 0, "{r:?}");
        let named = reasons(&r);
        assert!(named.iter().any(|n| n == "derived_only"), "{r:?}");
        assert!(named.iter().any(|n| n == "superseded"), "{r:?}");
        assert_eq!(nearest(a, [27.0, 7.0]).await.unwrap(), "t9");
        assert_eq!(nearest(a, [0.0, 7.0]).await.unwrap(), "t0");
        assert_eq!(nearest(a, [-50.0, -50.0]).await.unwrap(), "again");
        assert_ne!(nearest(a, [50.0, 50.0]).await.unwrap(), "again");
        let checked = vectors(a)
            .await
            .verify(crate::serve::proto::VectorVerifyRequest { index: "vi".into() })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(checked.vectors, 1 + 20 + 1, "{checked:?}");
    });
}

/// The id `id` deleted from index `vi` through `port`.
async fn delete_vector(port: u16, id: &str) {
    vectors(port)
        .await
        .delete(crate::serve::proto::VectorDeleteRequest {
            index: "vi".into(),
            id: id.as_bytes().to_vec().into(),
        })
        .await
        .unwrap();
}

/// ai1249's B1 on #2294, option 1: a replayed vector write's `M{id}` keeps the tail write's
/// timestamp, so the replay raises the floor above it first. With the old owner's clock an
/// hour ahead of the new owner's, a client upsert and a client delete through the new owner
/// after the replay still sort above the replayed mappings: the upserted id is found where
/// the client put it, the deleted one is gone, and the index verifies.
#[test]
fn a_client_vector_write_after_the_replay_sorts_above_it_when_the_old_owners_clock_is_ahead() {
    let t = tail_rig_with(&["t0"], async |a| {
        vectors(a)
            .await
            .create_index(crate::serve::proto::CreateVectorIndexRequest {
                name: "vi".into(),
                spec: Some(crate::serve::proto::VectorSpec {
                    dim: 2,
                    element: crate::serve::proto::Element::F32 as i32,
                    metric: crate::serve::proto::Metric::L2 as i32,
                }),
                follows: "t0".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        insert_vector(a, "base", [-100.0, -100.0]).await;
        eventually_within(Duration::from_secs(20), "vi to answer", async || {
            nearest(a, [-100.0, -100.0])
                .await
                .is_ok_and(|id| id == "base")
        })
        .await;
    });
    let a = t.ports[0];
    fail_over_to_b(&t);
    // c's tail, written an hour ahead of every other clock here: its p3 is closed now, so
    // its file opens here, its floor goes up an hour, and two inserts land in the tail.
    {
        let path = t.dirs[2].join("p3.phdb");
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        let db = loop {
            match pigeonhole::Pigeonhole::open(&path, pigeonhole::Options::default()) {
                Ok(db) => break db,
                Err(e) if e.code() == pigeonhole::ErrorCode::WriterLocked => {
                    assert!(std::time::Instant::now() < deadline, "{e}");
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => panic!("{e}"),
            }
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64;
        db.raise_ts_floor(now + 3_600_000_000).unwrap();
        let vi = pigeonhole_vector::Index::open(&db, "vi").unwrap();
        vi.insert_f32(b"moved", &[10.0, 10.0]).unwrap();
        vi.insert_f32(b"gone", &[20.0, 20.0]).unwrap();
        drop(vi);
        db.close().unwrap();
    }
    t.rt.block_on(async {
        let r = replay_until_done(a).await;
        assert_eq!(r["refused"], 0, "{r:?}");
        assert_eq!(nearest(a, [10.0, 10.0]).await.unwrap(), "moved");
        assert_eq!(nearest(a, [20.0, 20.0]).await.unwrap(), "gone");
        // Through a, which forwards to p3's owner b, whose clock is an hour behind the
        // replayed mappings.
        insert_vector(a, "moved", [-30.0, -30.0]).await;
        delete_vector(a, "gone").await;
        assert_eq!(nearest(a, [-30.0, -30.0]).await.unwrap(), "moved");
        assert_ne!(nearest(a, [20.0, 20.0]).await.unwrap(), "gone");
        let checked = vectors(a)
            .await
            .verify(crate::serve::proto::VectorVerifyRequest { index: "vi".into() })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(checked.vectors, 2, "base and moved: {checked:?}");
    });
}

/// D336 PR 4: cuts c off until p3 fails over to b, then lifts b's hold and joins c again,
/// leaving c's p3 open there, fenced, as c comes back (no close by hand, no replay): what
/// the writer's own steps start from. Returns the event.
fn fail_over_to_b_and_back(t: &Rig) -> crate::serve::proto::FailoverEvent {
    let a = t.ports[0];
    cut(t, 2, true);
    let e = t.rt.block_on(async {
        eventually_within(FAILOVER_WINDOW * 2, "p3 to fail over to b", async || {
            map_of(a)
                .await
                .partitions
                .iter()
                .any(|p| p.id == "p3" && p.node == "b")
        })
        .await;
        p3_event(&map_of(a).await).expect("p3's event")
    });
    crate::serve::replica::HOLD_APPLIES
        .lock()
        .unwrap()
        .retain(|d| *d != t.dirs[1]);
    cut(t, 2, false);
    assert_eq!(e.tail_state(), TailState::Pending, "{e:?}");
    e
}

/// p3's last event once it isn't PENDING, within `limit`.
async fn settled(a: u16, limit: Duration) -> crate::serve::proto::FailoverEvent {
    eventually_within(limit, "p3's tail to leave PENDING", async || {
        p3_event(&map_of(a).await).is_some_and(|e| e.tail_state() != TailState::Pending)
    })
    .await;
    p3_event(&map_of(a).await).unwrap()
}

/// `pigeonhole_cluster_tail_auto_total{partition="p3",action}` on node `port`: 0 if absent.
async fn auto_steps(port: u16, action: &str) -> u64 {
    let text = super::super::replicas::metrics_at(port).await;
    let name =
        format!("pigeonhole_cluster_tail_auto_total{{partition=\"p3\",action=\"{action}\"}} ");
    text.lines()
        .find_map(|l| l.strip_prefix(name.as_str())?.parse().ok())
        .unwrap_or(0)
}

/// `phdb cluster replay-tail p3 --discard` through a.
async fn discard_tail(a: u16) {
    let args = super::super::super::cli::NodeArgs {
        own: None,
        node: format!("http://127.0.0.1:{a}"),
        token_file: None,
        ca: None,
    };
    super::super::super::replay_cli::run(&args, "p3", None, false, true, None)
        .await
        .unwrap();
}

/// Sets p3's `replay_tail` in the map at a.
async fn p3_replay_tail(a: u16, on: Option<bool>) {
    edited(a, &|m: &mut crate::serve::proto::ClusterMap| {
        for p in m.partitions.iter_mut().filter(|p| p.id == "p3") {
            p.replay_tail = on;
        }
    })
    .await
    .unwrap();
}

/// D336 PR 4 (the owner's Q1): with `replay_tails` on, the writer replays an old owner's tail
/// on its own. It closes c's p3, still open there fenced as c comes back; starts the replay
/// on b; and sets the tail DONE, with no `replay-tail`. A partition's `replay_tail` off
/// overrides the map's on: its tail stays PENDING, and c's p3 open, until the override goes.
#[test]
fn an_old_owners_tail_replays_on_its_own_where_replay_tails_is_on() {
    use crate::serve::proto::LocalPartitionState;
    let t = tail_rig(&["t0"]);
    let [a, _, c] = t.ports;
    t.rt.block_on(async {
        edited(a, &|m: &mut crate::serve::proto::ClusterMap| {
            m.replay_tails = true
        })
        .await
        .unwrap();
        p3_replay_tail(a, Some(false)).await;
        put_in(a, "t0", "k1", "v1").await;
    });
    let e = fail_over_to_b_and_back(&t);
    t.rt.block_on(async {
        // Off for p3: the writer does nothing, though its first step for an event is due at
        // once.
        eventually_within(Duration::from_secs(20), "c to show p3 fenced", async || {
            status_of(c)
                .await
                .partitions
                .iter()
                .any(|lp| lp.id == "p3" && lp.state() == LocalPartitionState::Fenced)
        })
        .await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        let still = p3_event(&map_of(a).await).unwrap();
        assert_eq!(still.tail_state(), TailState::Pending, "{still:?}");
        assert_eq!(get_in(a, "t0", "k1").await.unwrap(), None);
        assert!(
            status_of(c)
                .await
                .partitions
                .iter()
                .any(|lp| lp.id == "p3" && lp.state() == LocalPartitionState::Fenced),
            "c's p3 closed with p3's replay off"
        );
        assert_eq!(auto_steps(a, "started").await, 0);
        // The override goes: the map's on applies.
        p3_replay_tail(a, None).await;
        let done = settled(a, Duration::from_secs(45)).await;
        assert_eq!(
            (done.to_epoch, done.tail_state()),
            (e.to_epoch, TailState::Done),
            "{done:?}"
        );
        assert!(done.replayed_through > 0, "{done:?}");
        assert_eq!(get_in(a, "t0", "k1").await.unwrap(), Some(b"v1".to_vec()));
        // Counted once each step returns, which can be a moment after the map shows it.
        for action in ["closed", "started", "done"] {
            eventually(&format!("a's {action} step counted"), async || {
                auto_steps(a, action).await >= 1
            })
            .await;
        }
        // With failover_rejoin off, c isn't added back.
        let p3 = map_of(a)
            .await
            .partitions
            .into_iter()
            .find(|p| p.id == "p3")
            .unwrap();
        assert!(!p3.replicas.iter().any(|r| r == "c"), "{p3:?}");
    });
}

/// A crash part way through an automatic replay (the stop-after-apply seam on b): the run
/// stops after its first apply, with its mark there. The writer starts it again a failover
/// window later; it resumes from the mark and the tail goes DONE. Each tail commit is
/// applied once: b counts three applies in all, across the two runs.
#[test]
fn an_automatic_replay_stopped_part_way_resumes_on_its_own_and_applies_each_commit_once() {
    let t = tail_rig(&["t0"]);
    let [a, b, _] = t.ports;
    t.rt.block_on(async {
        edited(a, &|m: &mut crate::serve::proto::ClusterMap| {
            m.replay_tails = true
        })
        .await
        .unwrap();
        for i in 1..=3 {
            put_in(a, "t0", &format!("k{i}"), "v").await;
        }
    });
    let stop = &crate::serve::cluster::tail_replay::seams::STOP_AFTER_APPLY;
    stop.lock().unwrap().push(t.dirs[1].clone());
    fail_over_to_b_and_back(&t);
    t.rt.block_on(async {
        let done = settled(a, Duration::from_secs(60)).await;
        assert_eq!(done.tail_state(), TailState::Done, "{done:?}");
        assert!(
            !stop.lock().unwrap().contains(&t.dirs[1]),
            "the stop never fired"
        );
        for i in 1..=3 {
            assert_eq!(
                get_in(a, "t0", &format!("k{i}")).await.unwrap(),
                Some(b"v".to_vec()),
                "k{i}"
            );
        }
        let text = super::super::replicas::metrics_at(b).await;
        assert!(
            text.contains(
                "pigeonhole_cluster_tail_replay_commits_total{partition=\"p3\",outcome=\"applied\"} 3\n"
            ),
            "{text}"
        );
        eventually("a's start and resume counted", async || {
            auto_steps(a, "started").await >= 2
        })
        .await;
    });
}

/// D336 PR 4 (the owner's Q3): with `failover_rejoin` on, the old owner rejoins its
/// partition as a replica only once its tail is DONE: not while it's PENDING, though c is
/// back with its p3 closed. Once `replay-tail` sets it DONE, c's tail source closes. Then the
/// writer adds c to p3's replicas and moves c's old file aside, and c's copy bootstraps and
/// follows b.
#[test]
fn an_old_owner_rejoins_as_a_replica_once_its_tail_is_done_and_its_source_closed() {
    use crate::serve::proto::PartitionRole;
    let t = tail_rig(&["t0"]);
    let [a, _, c] = t.ports;
    t.rt.block_on(async {
        edited(a, &|m: &mut crate::serve::proto::ClusterMap| {
            m.failover_rejoin = true
        })
        .await
        .unwrap();
        put_in(a, "t0", "k1", "v1").await;
    });
    let e = fail_over_to_b(&t);
    t.rt.block_on(async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        let p3 = map_of(a)
            .await
            .partitions
            .into_iter()
            .find(|p| p.id == "p3")
            .unwrap();
        assert!(
            !p3.replicas.iter().any(|r| r == "c"),
            "c rejoined while its tail is PENDING: {p3:?}"
        );
        assert_eq!(auto_steps(a, "rejoined").await, 0);
        replay_until_done(a).await;
        eventually_within(
            Duration::from_secs(45),
            "c to rejoin p3 as a replica, its tail source closed",
            async || {
                let listed = map_of(a)
                    .await
                    .partitions
                    .iter()
                    .any(|p| p.id == "p3" && p.replicas.iter().any(|r| r == "c"));
                let rows = status_of(c).await.partitions;
                listed
                    && rows
                        .iter()
                        .any(|lp| lp.id == "p3" && lp.role() == PartitionRole::Replica)
                    && !rows.iter().any(|lp| lp.role() == PartitionRole::TailSource)
            },
        )
        .await;
        let last = put_in(a, "t0", "k2", "v2").await;
        eventually_within(
            Duration::from_secs(20),
            "c's copy to follow b",
            async || {
                replica_row(c, "p3")
                    .await
                    .is_some_and(|lp| lp.replica_applied_seqno >= last)
            },
        )
        .await;
        for action in ["rejoined", "dropped"] {
            eventually(&format!("a's {action} step counted"), async || {
                auto_steps(a, action).await == 1
            })
            .await;
        }
        // c's old file is moved aside, at the epoch the event names, not deleted.
        let aside = std::fs::read_dir(t.dirs[2].join(crate::serve::cluster::close::DROPPED))
            .unwrap()
            .filter_map(Result::ok)
            .any(|f| {
                f.file_name()
                    .to_string_lossy()
                    .starts_with(&format!("p3-{}-", e.from_epoch))
            });
        assert!(aside, "c's old p3 file wasn't moved aside");
        // Once only: an operator who drops c from p3's replicas isn't overridden. c's file is
        // its copy's now, at p3's epoch, which the event doesn't name.
        edited(a, &|m: &mut crate::serve::proto::ClusterMap| {
            for p in m.partitions.iter_mut().filter(|p| p.id == "p3") {
                p.replicas.retain(|r| r != "c");
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_secs(8)).await;
        let p3 = map_of(a)
            .await
            .partitions
            .into_iter()
            .find(|p| p.id == "p3")
            .unwrap();
        assert!(
            !p3.replicas.iter().any(|r| r == "c"),
            "c added back: {p3:?}"
        );
        assert_eq!(auto_steps(a, "rejoined").await, 1);
    });
}

/// ... and once its tail is DISCARDED, with no replay: the old owner rejoins just the same,
/// without its tail's writes.
#[test]
fn an_old_owner_rejoins_as_a_replica_once_its_tail_is_discarded() {
    let t = tail_rig(&["t0"]);
    let [a, _, c] = t.ports;
    t.rt.block_on(async {
        edited(a, &|m: &mut crate::serve::proto::ClusterMap| {
            m.failover_rejoin = true
        })
        .await
        .unwrap();
        put_in(a, "t0", "k1", "v1").await;
    });
    fail_over_to_b(&t);
    t.rt.block_on(async {
        discard_tail(a).await;
        let last = put_in(a, "t0", "k2", "v2").await;
        eventually_within(
            Duration::from_secs(45),
            "c's copy of p3 to follow b",
            async || {
                replica_row(c, "p3")
                    .await
                    .is_some_and(|lp| lp.replica_applied_seqno >= last)
            },
        )
        .await;
        assert_eq!(get_in(a, "t0", "k1").await.unwrap(), None, "discarded");
        eventually("a's rejoined step counted", async || {
            auto_steps(a, "rejoined").await == 1
        })
        .await;
    });
}

/// D336 PR 4 on D335 PR 3b (the coordinator's ruling): a node in P's `replicas_leaving`
/// still holds a copy, so rejoin leaves it alone. c's tail is DISCARDED with c listed as
/// leaving p3 (the writer's second step held). Over two failover windows the writer neither
/// adds c to the replicas nor moves its old file aside.
#[test]
fn a_node_leaving_its_partitions_replicas_is_neither_rejoined_nor_dropped() {
    let t = tail_rig(&["t0"]);
    let [a, _, c] = t.ports;
    t.rt.block_on(async {
        put_in(a, "t0", "k1", "v1").await;
    });
    let e = fail_over_to_b(&t);
    let hold = &crate::serve::cluster::settle::HOLD_SETTLE;
    hold.lock().unwrap().push(t.dirs[0].clone());
    t.rt.block_on(async {
        discard_tail(a).await;
        edited(a, &|m: &mut crate::serve::proto::ClusterMap| {
            for p in m.partitions.iter_mut().filter(|p| p.id == "p3") {
                p.replicas_leaving.push("c".into());
            }
        })
        .await
        .unwrap();
        edited(a, &|m: &mut crate::serve::proto::ClusterMap| {
            m.failover_rejoin = true
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_secs(8)).await;
        let p3 = map_of(a)
            .await
            .partitions
            .into_iter()
            .find(|p| p.id == "p3")
            .unwrap();
        assert!(!p3.replicas.iter().any(|r| r == "c"), "c re-added: {p3:?}");
        assert_eq!(p3.replicas_leaving, ["c"], "{p3:?}");
        assert_eq!(auto_steps(a, "rejoined").await, 0);
        assert_eq!(auto_steps(a, "dropped").await, 0);
        // c's old file is still there, at the epoch the event names.
        assert!(
            status_of(c)
                .await
                .partitions
                .iter()
                .any(|lp| lp.id == "p3" && lp.epoch == e.from_epoch),
            "c's old p3 file moved"
        );
    });
    hold.lock().unwrap().retain(|d| *d != t.dirs[0]);
}

/// #2335 (D336 §9, cli692's Amendment 2): `drop-partition p3` on the old node is refused
/// while its tail is PENDING, between replays as well as during one, and names the way out.
/// Once the tail settles, DONE by a replay or DISCARDED, the same drop goes through.
#[test]
fn drop_partition_on_the_old_owner_waits_for_its_tail_to_settle() {
    for discard in [false, true] {
        let t = tail_rig(&["t0"]);
        let (a, c) = (t.ports[0], t.ports[2]);
        t.rt.block_on(async {
            put_in(a, "t0", "k1", "v1").await;
        });
        fail_over_to_b(&t);
        t.rt.block_on(async {
            let drop = async || {
                client(c)
                    .await
                    .drop_partition(crate::serve::proto::PartitionRequest {
                        partition: "p3".into(),
                        ..Default::default()
                    })
                    .await
            };
            let e = drop().await.unwrap_err();
            assert_eq!(e.code(), tonic::Code::FailedPrecondition, "{e:?}");
            assert!(
                e.message().contains("PENDING") && e.message().contains("replay-tail p3"),
                "{e:?}"
            );
            assert!(
                c_file_kept(&t.dirs[2]),
                "the refused drop left c's file in place"
            );
            if discard {
                discard_tail(a).await;
            } else {
                replay_until_done(a).await;
            }
            // c takes the settled map, and gives back a replay's source, before it drops.
            eventually_within(
                Duration::from_secs(30),
                "c to drop p3's old file once its tail settled",
                async || drop().await.is_ok(),
            )
            .await;
            assert!(!c_file_kept(&t.dirs[2]), "c's file moved aside");
        });
    }
}

/// Whether c's old file of p3 is still in place.
fn c_file_kept(dir: &std::path::Path) -> bool {
    dir.join("p3.phdb").exists()
}

/// #2339: a planned promote with the old owner reachable, after commits the copy never
/// heard of. b's stream from c ends, and its follows are held (the seams, #2379), once b has
/// applied all it heard, so
/// c's next commit is durable there and b's last-heard durable seqno equals what it applied.
/// c is then fenced by the operator, and closed too where `close`. The copy can't settle (it
/// hears nothing after the fence), or the owner is closed, so the promote's count is only a
/// lower bound: it reports 0 lost, and the tail stays PENDING (it was NONE), so a replay
/// recovers the commit.
fn a_lower_bound_promote_keeps_the_tail(close: bool) {
    let t = tail_rig(&["t0"]);
    let [a, b, c] = t.ports;
    let b_dir = t.dirs[1].clone();
    crate::serve::replica::HOLD_APPLIES
        .lock()
        .unwrap()
        .retain(|d| *d != b_dir);
    // #2379: b's stream ends, and no follow opens again while the test holds them, so b hears
    // nothing past what it applied: not the commit below, nor the fenced owner's final
    // durable seqno. Before, a 300 ms sleep stood in for that, and on a slow runner b could
    // follow again, hear both, and settle the promote exact.
    for seam in [
        &crate::serve::replica::END_STREAM,
        &crate::serve::replica::HOLD_FOLLOWS,
    ] {
        seam.lock().unwrap().push(b_dir.clone());
    }
    let req = || crate::serve::proto::PartitionRequest {
        partition: "p3".into(),
        ..Default::default()
    };
    let r = t.rt.block_on(async {
        // b's follow has ended and a new one was refused: it's no longer following.
        eventually_why(
            Duration::from_secs(20),
            "b's follow to be held",
            async || {
                let lp = replica_row(b, "p3").await;
                if lp
                    .as_ref()
                    .is_some_and(|lp| lp.error.contains(crate::serve::replica::HELD_FOLLOW))
                {
                    return Ok(());
                }
                Err(format!("{lp:?}"))
            },
        )
        .await;
        put_in(a, "t0", "k1", "v1").await;
        client(c).await.fence(req()).await.unwrap();
        if close {
            client(c).await.close(req()).await.unwrap();
        }
        let args = super::super::super::cli::NodeArgs {
            own: None,
            node: format!("http://127.0.0.1:{a}"),
            token_file: None,
            ca: None,
        };
        super::super::super::promote::promote(
            &args,
            "p3",
            "b",
            false,
            false,
            Some(Duration::from_secs(10)),
        )
        .await
        .unwrap()
    });
    for seam in [
        &crate::serve::replica::END_STREAM,
        &crate::serve::replica::HOLD_FOLLOWS,
    ] {
        seam.lock().unwrap().retain(|d| *d != b_dir);
    }
    let doc = &r.document;
    assert!(
        doc["lost_commits_counted"]
            .as_str()
            .is_some_and(|s| s.starts_with("a lower bound")),
        "{doc:?}"
    );
    // The case #2339 names: by the copy's count, nothing is past it.
    assert_eq!(doc["lost_commits"], 0, "{doc:?}");
    t.rt.block_on(async {
        let e = p3_event(&map_of(a).await).expect("p3's event");
        assert_eq!(e.tail_state(), TailState::Pending, "{e:?}");
        assert_eq!(
            get_in(a, "t0", "k1").await.unwrap(),
            None,
            "c's commit alone"
        );
        if !close {
            client(c).await.close(req()).await.unwrap();
        }
        let r = replay_until_done(a).await;
        assert_eq!(r["refused"], 0, "{r:?}");
        assert_eq!(get_in(a, "t0", "k1").await.unwrap(), Some(b"v1".to_vec()));
    });
}

/// [`a_lower_bound_promote_keeps_the_tail`], with the owner closed.
#[test]
fn a_planned_promote_from_a_closed_owner_keeps_the_tail() {
    a_lower_bound_promote_keeps_the_tail(true);
}

/// [`a_lower_bound_promote_keeps_the_tail`], with the owner fenced and the copy unsettled.
#[test]
fn a_planned_promote_whose_copy_never_settles_keeps_the_tail() {
    a_lower_bound_promote_keeps_the_tail(false);
}
