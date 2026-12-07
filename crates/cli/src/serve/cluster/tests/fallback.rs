//! D335 PR 2b: a `replica_acks` partition's ASYNC fallback (§7), through three nodes: c
//! owns p3, a follows it as its replica, and b only grants.

use super::replicas::{
    FOLLOW, code_of, copy_of, copy_why, metrics_at, node_runtime, owned_row, put_in, set_replicas,
    table_on_p3, three_leased, write_acked,
};
use super::*;
use crate::serve::proto::{
    DegradedState, Durability, GetMapRequest, ReplicaAckPolicy, ReplicationMode, SetMapRequest,
    StatusRequest,
};

/// The replicas tests' `following`, on [`three_leased`] nodes: real lease rounds, which
/// the fallback's records ride on (a standing test lease runs none). c owns p3, a follows
/// it as its replica, and b only grants.
fn following(
    rt: &tokio::runtime::Runtime,
) -> (
    [PathBuf; 3],
    Vec<u16>,
    Vec<tokio::sync::oneshot::Sender<()>>,
) {
    let dirs = [test_dir(), test_dir(), test_dir()];
    let (stops, ports) = three_leased(rt, &dirs);
    follow_p3(rt, &ports);
    (dirs, ports, stops)
}

/// p3 on its lease at c, and a's replica of it following.
pub(super) fn follow_p3(rt: &tokio::runtime::Runtime, ports: &[u16]) {
    rt.block_on(async {
        eventually_why(
            FOLLOW,
            "c to serve p3 on its lease",
            async || match owned_row(ports[2], "p3").await {
                Some(lp) if lp.lease_remaining_ms > 0 => Ok(()),
                other => Err(format!("{other:?}")),
            },
        )
        .await;
        table_on_p3(ports).await;
        let first = put_in(ports[1], "r", "k1").await;
        set_replicas(ports[0], "p3", &["a"]).await;
        eventually_why(FOLLOW, "a's replica of p3 to follow c", async || {
            let lp = copy_of(ports[0], "p3").await;
            if lp.as_ref().is_some_and(|lp| {
                lp.replica_state() == crate::serve::proto::ReplicaState::Following
                    && lp.replica_of == "c"
                    && lp.replica_applied_seqno >= first
            }) {
                return Ok(());
            }
            Err(format!("past {first}: {}", copy_why(lp.as_ref())))
        })
        .await;
    });
}

/// Three leased nodes, each on its own runtime and keeping its database, so one can be
/// stopped and started again on its port as a restarted node.
pub(super) struct Restartable {
    pub(super) dirs: [PathBuf; 3],
    pub(super) ports: Vec<u16>,
    runtimes: Vec<Option<tokio::runtime::Runtime>>,
    stops: Vec<Option<tokio::sync::oneshot::Sender<()>>>,
    dbs: Vec<Option<pigeonhole::Pigeonhole>>,
}

impl Restartable {
    const IDS: [&str; 3] = ["a", "b", "c"];
    const PARTS: [&str; 3] = ["p1", "p2", "p3"];

    pub(super) fn start() -> Self {
        Self::start_then(|_| {})
    }

    /// [`Self::start`], with `before` run on the nodes' directories before any starts.
    pub(super) fn start_then(before: impl FnOnce(&[PathBuf; 3])) -> Self {
        let dirs = [test_dir(), test_dir(), test_dir()];
        before(&dirs);
        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let ports: Vec<u16> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().port())
            .collect();
        let map = three_way(&[ports[0], ports[1], ports[2]]);
        let mut me = Self {
            dirs,
            ports,
            runtimes: Vec::new(),
            stops: Vec::new(),
            dbs: Vec::new(),
        };
        for (i, l) in listeners.into_iter().enumerate() {
            super::super::write_map(&me.dirs[i], &super::super::map::canonical_json(&map)).unwrap();
            let rt = node_runtime();
            let (stop, db) = data_node_full(
                &rt,
                &me.dirs[i],
                Self::IDS[i],
                Some(Self::PARTS[i]),
                l,
                "",
                crate::serve::server_tests::limits(),
                None,
                true,
            );
            me.runtimes.push(Some(rt));
            me.stops.push(Some(stop));
            me.dbs.push(db);
        }
        me
    }

    /// Stops node `i` (its server and its tasks), then starts it again on its port with
    /// its database, as a restarted node.
    pub(super) fn restart(&mut self, i: usize, client: &tokio::runtime::Runtime) {
        self.stop(i, client);
        self.start_again(i);
    }

    /// Stops node `i` (its server and its tasks), and waits until its port is closed.
    pub(super) fn stop(&mut self, i: usize, client: &tokio::runtime::Runtime) {
        let _ = self.stops[i].take().expect("running").send(());
        self.runtimes[i]
            .take()
            .expect("running")
            .shutdown_background();
        client.block_on(stopped(self.ports[i]));
    }

    /// Starts node `i`, stopped, again on its port with its database, as a restarted node.
    pub(super) fn start_again(&mut self, i: usize) {
        let port = self.ports[i];
        let listener = HeldPort::take(port).listen();
        listener.set_nonblocking(true).unwrap();
        let rt = node_runtime();
        let (stop, _) = data_node_full(
            &rt,
            &self.dirs[i],
            Self::IDS[i],
            Some(Self::PARTS[i]),
            listener,
            "",
            crate::serve::server_tests::limits(),
            self.dbs[i].clone(),
            true,
        );
        self.runtimes[i] = Some(rt);
        self.stops[i] = Some(stop);
    }
}

/// Sets partition `p`'s `replica_acks` and `replica_ack_policy` through node `a`, retrying
/// a map that moved meanwhile. It returns once every node in `ports` holds that map: the
/// writer, `ports[0]`, answers once it's set, and an owner still on the older map would
/// answer a write by its old `replica_acks` (#2256's Windows run).
async fn set_policy(
    ports: &[u16],
    p: &str,
    k: u32,
    policy: ReplicaAckPolicy,
) -> Result<(), tonic::Status> {
    let a = ports[0];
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
            // D335 PR 3b: a raise is its first step, the old k kept for failover.
            let old = crate::serve::cluster::map::failover_acks(q);
            q.replica_acks = k;
            if k > old {
                q.replica_acks_failover = Some(old);
            }
            q.replica_ack_policy = policy as i32;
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
            Ok(_) => {
                for &port in ports {
                    eventually_why(FOLLOW, "every node to hold the new map", async || {
                        let held = client(port)
                            .await
                            .get_map(GetMapRequest {})
                            .await
                            .map(|r| r.into_inner().map_version);
                        match held {
                            Ok(v) if v > expected => Ok(()),
                            other => Err(format!("node at port {port}: {other:?}")),
                        }
                    })
                    .await;
                }
                return Ok(());
            }
            Err(e) if e.code() == tonic::Code::InvalidArgument => return Err(e),
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err(last.unwrap())
}

/// Node `port`'s record of `p`'s fallback, as a grantor: its state, and where it began.
async fn record_at(port: u16, p: &str) -> (DegradedState, Option<u64>) {
    let status = client(port)
        .await
        .status(StatusRequest::default())
        .await
        .unwrap()
        .into_inner();
    status
        .degraded
        .into_iter()
        .find(|r| r.partition == p)
        .map_or((DegradedState::Unknown, None), |r| {
            (r.state(), r.degraded_from.map(|f| f.seqno))
        })
}

/// Holds (or lets go) the owner's count of its replicas' acknowledgements, as if they
/// stopped.
fn hold(dir: &Path, on: bool) {
    let mut held = super::super::HOLD_ACKS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    held.retain(|d| d != dir);
    if on {
        held.push(dir.to_owned());
    }
}

/// Fails (or lets go) the grantor's writes of its fallback records: it echoes none.
fn fail_records(dir: &Path, on: bool) {
    let mut failing = super::super::seams::FAIL_DEGRADED_WRITES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    failing.retain(|d| d != dir);
    if on {
        failing.push(dir.to_owned());
    }
}

/// §7's ASYNC, end to end: with p3's replica stopped, c answers writes without its
/// acknowledgement only once a majority of the lease's grantors durably recorded where the
/// fallback began. With a and b failing their record writes, c's own record alone isn't a
/// majority, and writes answer `OutcomeUnknown`. Once a's acknowledgements count again, the
/// fallback ends through a recorded clear, and writes are covered again.
#[test]
fn an_async_partition_answers_uncovered_only_once_a_majority_recorded_its_fallback() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops) = following(&rt);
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
    rt.block_on(async {
        set_policy(&ports, "p3", 1, ReplicaAckPolicy::Async)
            .await
            .unwrap();
        assert_eq!(write("k2").await.unwrap().replica_acks, 1);
        // The write that waited is timed to its ack, from before its wait: not zero (perf287
        // on #2256, the histogram timed it after the wait).
        let text = metrics_at(ports[2]).await;
        let sum: f64 = text
            .lines()
            .find_map(|l| {
                l.strip_prefix("pigeonhole_cluster_replica_ack_wait_seconds_sum{partition=\"p3\"} ")
            })
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or_else(|| panic!("no ack-wait sum for p3: {text}"));
        assert!(sum > 0.0, "a waited write timed at zero: {text}");
        // Every grantor recorded p3 CLEAR at its epoch, on its first grant since k = 1.
        for &port in &ports {
            eventually_why(
                FOLLOW,
                "every node to record p3 clear",
                async || match record_at(port, "p3").await {
                    (DegradedState::Clear, None) => Ok(()),
                    other => Err(format!("{other:?}")),
                },
            )
            .await;
        }
        // a and b can't record: c's record alone is no majority, so a write past the
        // stall answers OutcomeUnknown, never uncovered.
        fail_records(&dirs[0], true);
        fail_records(&dirs[1], true);
        hold(&dirs[2], true);
        let e = write("k3").await.unwrap_err();
        assert_eq!(code_of(&e), "OutcomeUnknown", "{e:?}");
        // Once a is unhealthy, the next write enters the fallback: taken, never refused,
        // and never answered uncovered while no majority recorded it.
        eventually_why(FOLLOW, "c to enter the fallback", async || {
            let w = write("k4").await;
            match &w {
                Ok(c) => panic!("answered with no majority's record: {c:?}"),
                Err(e) if code_of(e) != "OutcomeUnknown" => panic!("{e:?}"),
                Err(_) => {}
            }
            match owned_row(ports[2], "p3").await {
                Some(lp) if lp.degraded_from.is_some() => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
        let e = write("k4b").await.unwrap_err();
        assert_eq!(code_of(&e), "OutcomeUnknown", "no majority yet: {e:?}");
        assert_eq!(record_at(ports[0], "p3").await.0, DegradedState::Clear);
        // They record again: the next round's majority echoes it, and writes are answered
        // without the replica's acknowledgement.
        fail_records(&dirs[0], false);
        fail_records(&dirs[1], false);
        eventually_why(
            FOLLOW,
            "c to answer writes uncovered",
            async || match write("k5").await {
                Ok(c) if c.replica_acks == 0 => Ok(()),
                other => Err(format!("{other:?}")),
            },
        )
        .await;
        let from = owned_row(ports[2], "p3")
            .await
            .and_then(|lp| lp.degraded_from)
            .unwrap()
            .seqno;
        // A majority recorded it before writes went uncovered (`ReplicaAcks::marked` needs a
        // majority's synced echo), so at least 2 of the 3 hold it already (audit120's S1 on
        // #2326). The third grantor records it on its own grant, which may come in a later
        // round.
        let mut recorded = Vec::new();
        for &port in &ports {
            recorded.push(record_at(port, "p3").await);
        }
        let flagged = recorded
            .iter()
            .filter(|&&r| r == (DegradedState::Flagged, Some(from)))
            .count();
        assert!(flagged >= 2, "no majority's record at {from}: {recorded:?}");
        for &port in &ports {
            eventually_why(
                FOLLOW,
                "every node to record p3's fallback",
                async || match record_at(port, "p3").await {
                    r if r == (DegradedState::Flagged, Some(from)) => Ok(()),
                    other => Err(format!("node at {port}: {other:?}")),
                },
            )
            .await;
        }
        let text = metrics_at(ports[2]).await;
        assert!(
            text.contains("pigeonhole_cluster_replica_ack_degraded{partition=\"p3\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("pigeonhole_cluster_replica_ack_degraded_total{partition=\"p3\"} 1"),
            "{text}"
        );
        // a counts again: the frontier passes every write answered uncovered, the clear is
        // recorded, and writes are covered again.
        hold(&dirs[2], false);
        eventually_why(
            FOLLOW,
            "c to leave the fallback",
            async || match owned_row(ports[2], "p3").await {
                Some(lp) if lp.degraded_from.is_none() => Ok(()),
                other => Err(format!("{other:?}")),
            },
        )
        .await;
        for &port in &ports {
            eventually_why(
                FOLLOW,
                "every node to record p3 clear again",
                async || match record_at(port, "p3").await {
                    (DegradedState::Clear, None) => Ok(()),
                    other => Err(format!("{other:?}")),
                },
            )
            .await;
        }
        assert_eq!(write("k6").await.unwrap().replica_acks, 1);
    });
    hold(&dirs[2], false);
    fail_records(&dirs[0], false);
    fail_records(&dirs[1], false);
}

/// Loses (or stops losing) the echoes of the owner's rounds that carry a clear.
fn lose_clear_echoes(dir: &Path, on: bool) {
    let mut lost = super::super::seams::LOSE_CLEAR_ECHOES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    lost.retain(|d| d != dir);
    if on {
        lost.push(dir.to_owned());
    }
}

/// #2332 (audit120): an owner short again after its clear went out answers nothing
/// uncovered on its old record. Here the clear rounds' echoes are lost on c, so every
/// grantor records CLEAR while c is still leaving; then a and b can't record anything new,
/// and a's acknowledgements stop again. c's record of the start was given up with the
/// clear, so with only its own record no majority can record it again: writes answer
/// `OutcomeUnknown`, never uncovered. Before the fix c kept the record and answered at once
/// with `replica_acks` 0 while a majority durably held CLEAR, which a failover reads as
/// COVERED.
#[test]
fn an_owner_short_again_after_its_clear_went_out_answers_nothing_uncovered_on_its_old_record() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops) = following(&rt);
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
    let degraded = async || {
        owned_row(ports[2], "p3")
            .await
            .and_then(|lp| lp.degraded_from)
    };
    rt.block_on(async {
        set_policy(&ports, "p3", 1, ReplicaAckPolicy::Async)
            .await
            .unwrap();
        assert_eq!(write("k2").await.unwrap().replica_acks, 1);
        // In the fallback, recorded by a majority: writes answered uncovered.
        hold(&dirs[2], true);
        eventually_why(
            FOLLOW,
            "c to answer writes uncovered",
            async || match write("k3").await {
                Ok(c) if c.replica_acks == 0 => Ok(()),
                other => Err(format!("{other:?}")),
            },
        )
        .await;
        // a counts again, and c's clear goes out, but c never counts its echoes: every
        // grantor records CLEAR, and c is still leaving.
        lose_clear_echoes(&dirs[2], true);
        hold(&dirs[2], false);
        for &port in &ports {
            eventually_why(
                FOLLOW,
                "every node to record p3 clear",
                async || match record_at(port, "p3").await {
                    (DegradedState::Clear, None) => Ok(()),
                    other => Err(format!("node at {port}: {other:?}")),
                },
            )
            .await;
        }
        assert!(
            degraded().await.is_some(),
            "c counted no clear, so it's still leaving"
        );
        // a and b keep CLEAR from here: they can't record the start again.
        fail_records(&dirs[0], true);
        fail_records(&dirs[1], true);
        // a's acknowledgements stop again: a write waits out the stall, and a is short.
        hold(&dirs[2], true);
        let e = write("k4").await.unwrap_err();
        assert_eq!(code_of(&e), "OutcomeUnknown", "{e:?}");
        // Short again: never answered uncovered while a majority records CLEAR.
        for row in ["k5", "k6", "k7"] {
            match write(row).await {
                Ok(c) => panic!(
                    "{row} answered with {} acknowledgements while a and b record CLEAR: {:?} {:?}",
                    c.replica_acks,
                    record_at(ports[0], "p3").await,
                    record_at(ports[1], "p3").await,
                ),
                Err(e) => assert_eq!(code_of(&e), "OutcomeUnknown", "{row}: {e:?}"),
            }
        }
        assert_eq!(record_at(ports[0], "p3").await.0, DegradedState::Clear);
        assert_eq!(record_at(ports[1], "p3").await.0, DegradedState::Clear);
        // They record again: the start is recorded anew, and writes go uncovered once a
        // majority holds it.
        fail_records(&dirs[0], false);
        fail_records(&dirs[1], false);
        eventually_why(
            FOLLOW,
            "c to answer writes uncovered again",
            async || match write("k8").await {
                Ok(c) if c.replica_acks == 0 => Ok(()),
                other => Err(format!("{other:?}")),
            },
        )
        .await;
        let from = degraded().await.unwrap().seqno;
        let mut recorded = Vec::new();
        for &port in &ports {
            recorded.push(record_at(port, "p3").await);
        }
        let flagged = recorded
            .iter()
            .filter(|&&r| r == (DegradedState::Flagged, Some(from)))
            .count();
        assert!(
            flagged >= 2,
            "answered uncovered with no majority's record: {recorded:?}"
        );
    });
    lose_clear_echoes(&dirs[2], false);
    hold(&dirs[2], false);
    fail_records(&dirs[0], false);
    fail_records(&dirs[1], false);
}

/// REFUSE (the default, and an explicit one) is 2a's: a short partition refuses writes,
/// and enters no fallback.
#[test]
fn a_refuse_partition_refuses_and_records_no_fallback() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops) = following(&rt);
    rt.block_on(async {
        set_policy(&ports, "p3", 1, ReplicaAckPolicy::Refuse)
            .await
            .unwrap();
        hold(&dirs[2], true);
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
        let e = write("k3").await.unwrap_err();
        assert_eq!(code_of(&e), "OutcomeUnknown", "{e:?}");
        eventually_why(FOLLOW, "c to refuse writes on p3", async || {
            match write("k4").await {
                Err(e) if code_of(&e) == "Unavailable" => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
        let lp = owned_row(ports[2], "p3").await.unwrap();
        assert!(lp.degraded_from.is_none(), "{lp:?}");
        assert_eq!(record_at(ports[0], "p3").await.0, DegradedState::Clear);
    });
    hold(&dirs[2], false);
}

/// simp724's P1: an owner that restarts in its fallback resumes it from its own grantor
/// record, with every write it had taken as possibly answered uncovered, and ends it only
/// once its replica holds them all, through a recorded clear. With p3 idle after the
/// restart: the reattached replica's first acknowledgement is what it already held, so the
/// clear needs no write (simp724 on #2256).
#[test]
fn an_owner_restarted_in_its_fallback_resumes_it_and_ends_it_once_covered() {
    let client = node_runtime();
    let mut nodes = Restartable::start();
    follow_p3(&client, &nodes.ports);
    let (ports, c_dir) = (nodes.ports.clone(), nodes.dirs[2].clone());
    let write = async |row: String| {
        write_acked(
            ports[2],
            &row,
            ReplicationMode::Default,
            Durability::Unspecified,
            None,
        )
        .await
    };
    let from = client.block_on(async {
        set_policy(&ports, "p3", 1, ReplicaAckPolicy::Async)
            .await
            .unwrap();
        hold(&c_dir, true);
        let n = std::sync::atomic::AtomicUsize::new(0);
        eventually_why(FOLLOW, "c to answer writes uncovered", async || {
            let i = n.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            match write(format!("w{i}")).await {
                Ok(c) if c.replica_acks == 0 => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
        let (state, from) = record_at(ports[2], "p3").await;
        assert_eq!(state, DegradedState::Flagged);
        from.unwrap()
    });
    nodes.restart(2, &client);
    client.block_on(async {
        // Its own record puts it back in the fallback at open, from the same start.
        eventually_why(
            FOLLOW,
            "c to reopen p3 in its fallback",
            async || match owned_row(ports[2], "p3").await {
                Some(lp) if lp.degraded_from.as_ref().map(|f| f.seqno) == Some(from) => Ok(()),
                other => Err(format!("{other:?}")),
            },
        )
        .await;
        // a counts again. Its stream to the restarted c acknowledged what a already held
        // as soon as it opened, so with p3 idle (no write from here on) c learns a covers
        // every write it had, and the clear lands everywhere.
        hold(&c_dir, false);
        eventually_why(
            FOLLOW,
            "c to leave its fallback",
            async || match owned_row(ports[2], "p3").await {
                Some(lp) if lp.degraded_from.is_none() => Ok(()),
                other => Err(format!("{other:?}")),
            },
        )
        .await;
        for &port in &ports {
            eventually_why(
                FOLLOW,
                "every node to record p3 clear",
                async || match record_at(port, "p3").await {
                    (DegradedState::Clear, None) => Ok(()),
                    other => Err(format!("{other:?}")),
                },
            )
            .await;
        }
        assert_eq!(write("after".into()).await.unwrap().replica_acks, 1);
    });
    hold(&c_dir, false);
}

/// #2340: p3 (c's) at k 1 under ASYNC, every grantor's record clear, then c holding back
/// a's acknowledgements until p3 answers writes uncovered: in its fallback, recorded.
async fn into_fallback(dirs: &[PathBuf; 3], ports: &[u16]) {
    set_policy(ports, "p3", 1, ReplicaAckPolicy::Async)
        .await
        .unwrap();
    for &port in ports {
        eventually_why(
            FOLLOW,
            "every node to record p3 clear",
            async || match record_at(port, "p3").await {
                (DegradedState::Clear, None) => Ok(()),
                other => Err(format!("{other:?}")),
            },
        )
        .await;
    }
    hold(&dirs[2], true);
    let mut n = 0;
    eventually_why(FOLLOW, "c to answer p3's writes uncovered", async || {
        n += 1;
        match write_acked(
            ports[2],
            &format!("f{n}"),
            ReplicationMode::Default,
            Durability::Unspecified,
            None,
        )
        .await
        {
            Ok(c) if c.replica_acks == 0 => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
}

/// #2340: p3 out of its fallback once c counts a's acknowledgements again.
async fn out_of_fallback(dirs: &[PathBuf; 3], ports: &[u16]) {
    hold(&dirs[2], false);
    eventually_why(FOLLOW, "p3's fallback to end", async || {
        match owned_row(ports[2], "p3").await {
            Some(lp) if lp.degraded_from.is_none() => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
}

/// #2340 (D335 PR 2b): a whole-partition move of a partition in its ASYNC fallback waits,
/// the partition serving meanwhile, since the move's new epoch, on a new node, would start
/// clear and a later failover would claim covered what it acknowledged without replica
/// acks. Past its `--timeout` it says why and leaves p3 serving on c; once p3 is clear, it
/// moves.
#[test]
fn a_move_of_a_partition_in_its_async_fallback_waits_until_its_clear() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops) = following(&rt);
    rt.block_on(async {
        into_fallback(&dirs, &ports).await;
        let args = super::replicas::args_at(ports[0]);
        let Err(e) =
            super::super::moving::run(&args, "p3", "b", false, Some(Duration::from_secs(3))).await
        else {
            panic!("the move of p3 in its fallback went ahead");
        };
        assert!(e.message().contains("ASYNC fallback"), "{}", e.message());
        let lp = owned_row(ports[2], "p3").await.expect("c lists p3");
        assert_eq!(
            lp.state(),
            crate::serve::proto::LocalPartitionState::Serving,
            "{lp:?}"
        );
        out_of_fallback(&dirs, &ports).await;
        super::super::moving::run(&args, "p3", "b", false, Some(Duration::from_secs(60)))
            .await
            .unwrap();
        let m = client(ports[0])
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        assert!(m.partitions.iter().any(|p| p.id == "p3" && p.node == "b"));
    });
}

/// #2340: the writer refuses a map that raises the epoch of a partition in its fallback
/// within its history, whichever driver sets it: here a range move's hand-over out of p3,
/// which raises p3's epoch. Once p3 is clear, the same hand-over lands.
#[test]
fn the_writer_refuses_a_hand_over_out_of_a_partition_in_its_async_fallback() {
    use crate::serve::proto::{
        LocalPartition, MoveKind, MovePhase, PartitionRole, RangeMove, SplitKey, split_key,
    };
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops) = following(&rt);
    let a = ports[0];
    let map_now = async || {
        client(a)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner()
    };
    let set = async |m: ClusterMap, expected: u64| {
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
    let step = async |f: &dyn Fn(&mut ClusterMap, u64)| {
        for _ in 0..100 {
            let mut m = map_now().await;
            let expected = m.map_version;
            m.map_version += 1;
            f(&mut m, expected + 1);
            if set(m, expected).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the step never landed");
    };
    let move_status = async |port: u16, p: &str| {
        client(port)
            .await
            .status(StatusRequest::default())
            .await
            .unwrap()
            .into_inner()
            .partitions
            .into_iter()
            .find(|lp: &LocalPartition| lp.id == p && lp.role() != PartitionRole::Replica)
            .and_then(|lp| lp.moves.into_iter().find(|s| s.id == "mv1"))
    };
    rt.block_on(async {
        into_fallback(&dirs, &ports).await;
        step(&|m, _| {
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
        eventually_why(FOLLOW, "b to copy the range", async || {
            match move_status(ports[1], "p2").await {
                Some(s) if s.copy_done => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
        for phase in [MovePhase::CatchingUp, MovePhase::HandingOver] {
            step(&|m, _| m.moves[0].phase = phase as i32).await;
        }
        let mut fence = 0;
        eventually_why(FOLLOW, "c's fence to report its seqno", async || {
            fence = move_status(ports[2], "p3")
                .await
                .map_or(0, |s| s.fence_seqno);
            if fence != 0 {
                Ok(())
            } else {
                Err("not yet".into())
            }
        })
        .await;
        step(&|m, _| m.moves[0].final_seqno = fence).await;
        eventually_why(
            FOLLOW,
            "b to apply through the fence",
            async || match move_status(ports[1], "p2").await {
                Some(s) if s.source_applied_seqno >= fence => Ok(()),
                other => Err(format!("{other:?}")),
            },
        )
        .await;
        let hand_over = || async {
            let mut m = map_now().await;
            let expected = m.map_version;
            m.map_version += 1;
            let t = m.tables.iter_mut().find(|t| t.name == "r").unwrap();
            *t = super::super::map::handed_over(t, b"m", None, "p2");
            let p3 = m.partitions.iter_mut().find(|p| p.id == "p3").unwrap();
            p3.epoch += 1;
            m.moves[0].phase = MovePhase::HandedOver as i32;
            m.moves[0].handed_over_term = m.writer_term;
            m.moves[0].handed_over_version = expected + 1;
            set(m, expected).await
        };
        let refused = hand_over().await.unwrap_err();
        assert_eq!(
            refused.code(),
            tonic::Code::FailedPrecondition,
            "{refused:?}"
        );
        assert!(refused.message().contains("#2340"), "{refused:?}");
        out_of_fallback(&dirs, &ports).await;
        eventually_why(FOLLOW, "the hand-over to land", async || {
            hand_over()
                .await
                .map(|_| ())
                .map_err(|e| e.message().to_owned())
        })
        .await;
    });
}

/// #2340: the range driver doesn't hand over a range out of a partition in its fallback:
/// it waits at CATCHING_UP, the range unfenced, and goes on once the partition is clear.
#[test]
fn a_range_move_out_of_a_partition_in_its_async_fallback_waits_unfenced_until_its_clear() {
    use crate::serve::proto::{LocalPartition, MovePhase, PartitionRole};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (dirs, ports, _stops) = following(&rt);
    rt.block_on(async {
        into_fallback(&dirs, &ports).await;
        let args = super::replicas::args_at(ports[0]);
        let spec = super::super::range_move::Spec {
            table: "r".into(),
            from: "p3".into(),
            to: "p2".into(),
            start: Some(b"m".to_vec()),
            end: None,
        };
        // p2 covers its writes on no replica and p3 on one: past the D335 PR 3c refusal, as
        // this is the fallback wait's test.
        let Err(e) =
            super::super::range_move::run(&args, &spec, Some(Duration::from_secs(5)), true, true)
                .await
        else {
            panic!("the range move out of p3 in its fallback went ahead");
        };
        assert!(e.message().contains("ASYNC fallback"), "{}", e.message());
        let m = client(ports[0])
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(m.moves.len(), 1, "{:?}", m.moves);
        assert_eq!(m.moves[0].phase(), MovePhase::CatchingUp, "{:?}", m.moves);
        let s = client(ports[2])
            .await
            .status(StatusRequest::default())
            .await
            .unwrap()
            .into_inner()
            .partitions
            .into_iter()
            .find(|lp: &LocalPartition| lp.id == "p3" && lp.role() != PartitionRole::Replica)
            .and_then(|lp| lp.moves.into_iter().next())
            .expect("c reports the move");
        assert_eq!(s.fence_seqno, 0, "the range was fenced: {s:?}");
        out_of_fallback(&dirs, &ports).await;
        super::super::range_move::run(&args, &spec, Some(Duration::from_secs(60)), true, true)
            .await
            .unwrap();
        let m = client(ports[0])
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        assert!(m.moves.is_empty(), "{:?}", m.moves);
    });
}
