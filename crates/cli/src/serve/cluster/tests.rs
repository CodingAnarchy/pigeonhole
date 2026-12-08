//! Three cluster nodes on loopback ports, in one process (D317 ticket 1): the map is set on
//! one, pushed to the others, compared-and-set, refused when it reshapes a placement or goes
//! back, pulled by a node that missed it, kept across a restart, reported as divergent, and
//! `Status` reads a partition's identity row.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::proto::{
    ClusterMap, GetMapRequest, Node as MapNode, Partition, PushMapRequest, SetMapRequest, SplitKey,
    StatusRequest, TablePlacement, split_key,
};
use super::{MapState, Node, Peers, identity, read_map, routes};
use crate::serve::auth::Tokens;

/// A new directory for a test, removed when the test's thread ends (`crate::test_dir`).
pub(super) fn test_dir() -> PathBuf {
    crate::test_dir::fresh("phdb-cluster-")
}

/// The lease the test nodes grant (D326): three of their push timeouts, the least a node
/// takes, so a test waits out a lease in moments.
pub(super) const TEST_LEASE: Duration = Duration::from_millis(1500);
/// The tests' `--cluster-replica-ack-timeout-ms` (D335).
pub(super) const TEST_REPLICA_ACK_TIMEOUT: Duration = Duration::from_millis(2000);

/// An hour, in nanoseconds on a lease clock: a test node's lease that won't run out.
pub(super) const HOUR_NS: u64 = 3_600_000_000_000;

/// The writer's HANDING_OVER bound for nodes over these directories, where a test sets one
/// (#2160's duty, audit120's point 1 on #2218); every other node takes an hour, since many
/// tests hold a hand-built move at HANDING_OVER.
pub(super) static ORPHANED_HAND_OVER: std::sync::Mutex<Vec<(PathBuf, Duration)>> =
    std::sync::Mutex::new(Vec::new());

/// The replica run size (`--replica-run`) for nodes over these directories, where a test
/// sets one; every other node takes 256.
pub(super) static REPLICA_RUN: std::sync::Mutex<Vec<(PathBuf, usize)>> =
    std::sync::Mutex::new(Vec::new());

/// Fresh nodes over these directories run their lease rounds, and so the writer's duties,
/// from the moment they serve, as `run` starts them for a node with a map (#2376). Every
/// other fresh node (not restarted) runs none until a partition opens or a hand-over raises
/// an epoch on it, or its first map installs.
pub(super) static ROUNDS_AT_START: std::sync::Mutex<Vec<PathBuf>> =
    std::sync::Mutex::new(Vec::new());

/// A node over `dir` (its persisted map loaded, as `run` loads it), without tokens or TLS.
pub(super) fn node(dir: &Path, id: &str) -> Arc<Node> {
    node_with(dir, id, "")
}

/// [`node`] with the token file `tokens` (empty: none); with tokens, it forwards with
/// [`NODE_TOKEN`], which `tokens` lists with cluster scope.
fn node_with(dir: &Path, id: &str, tokens: &str) -> Arc<Node> {
    node_leased(dir, id, tokens, TEST_LEASE)
}

/// [`node_with`] at `lease` (`--cluster-lease-ms`), failing over after twice it. Every node
/// of a cluster takes the same lease.
fn node_leased(dir: &Path, id: &str, tokens: &str, lease: Duration) -> Arc<Node> {
    let mut state = MapState::default();
    if let Some(m) = read_map(dir).unwrap() {
        let json = super::map::canonical_json(&m);
        state.map = Some((super::map::canonical(&m), json));
    }
    Node::new(
        dir,
        id,
        true,
        Tokens::parse(tokens, "tokens").unwrap(),
        Peers {
            token: (!tokens.is_empty()).then(|| NODE_TOKEN.to_owned()),
            scheme: "http",
            ca: None,
            push_timeout: Duration::from_millis(500),
            lease,
            failover_after: lease * 2,
            failover_max_lag: None,
            replica_ack_timeout: TEST_REPLICA_ACK_TIMEOUT,
            balance_window: Duration::from_secs(300),
            load_interval: Duration::from_millis(500),
            prune_interval: Duration::from_millis(500),
            orphaned_hand_over: ORPHANED_HAND_OVER
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .find(|(d, _)| d == dir)
                .map_or(Duration::from_secs(3600), |(_, b)| *b),
            replication_address: REPLICATION_LISTENERS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .find(|(d, _)| d == dir)
                .map_or_else(String::new, |(_, l)| l.local_addr().unwrap().to_string()),
        },
        state,
        super::read_voted(dir).unwrap(),
    )
}

/// D335: the replication listener the node in each directory starts with, as
/// `--cluster-replication-listen` gives one: [`replication_on`] binds it, and the node's
/// next start takes it, so a later restart runs without it.
static REPLICATION_LISTENERS: std::sync::Mutex<Vec<(PathBuf, std::net::TcpListener)>> =
    std::sync::Mutex::new(Vec::new());

/// Gives the node in `dir` a replication listener at its next start: its port.
pub(super) fn replication_on(dir: &Path) -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    REPLICATION_LISTENERS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((dir.to_path_buf(), l));
    port
}

/// Serves `node` on `listener` until the sender is dropped or fired.
fn serve(
    rt: &tokio::runtime::Runtime,
    node: &Arc<Node>,
    listener: std::net::TcpListener,
) -> tokio::sync::oneshot::Sender<()> {
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let app = routes(Arc::clone(node), None, 16 << 20);
    let connections = crate::serve::listener::Connections::new(64);
    SERVED.lock().unwrap().push((
        listener.local_addr().unwrap().port(),
        Arc::clone(&connections),
    ));
    rt.spawn(async move {
        listener.set_nonblocking(true).unwrap();
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        crate::serve::listener::serve(
            listener,
            None,
            app,
            async {
                let _ = stopped.await;
            },
            Duration::from_millis(100),
            None,
            crate::serve::listener::Bounds {
                connections,
                first_byte: Duration::from_secs(5),
            },
        )
        .await;
    });
    stop
}

fn text(s: &str) -> SplitKey {
    SplitKey {
        key: Some(split_key::Key::Text(s.into())),
    }
}

/// The map: nodes a, b and c at `ports`, partitions p1 (a), p2 (b), p3 (c); `users` split
/// at "m" over p1 and p2.
fn the_map(version: u64, ports: &[u16; 3]) -> ClusterMap {
    ClusterMap {
        balance: Default::default(),
        balancer: Default::default(),
        balancer_events: Default::default(),
        replay_tails: false,
        adopted_features: Vec::new(),
        cluster_id: "c1".into(),
        map_version: version,
        previous_nodes: Vec::new(),
        indexes: Vec::new(),
        memory: None,
        nodes: ["a", "b", "c"]
            .iter()
            .zip(ports)
            .map(|(id, port)| MapNode {
                weight: Default::default(),
                replication_address: Default::default(),
                id: (*id).into(),
                address: format!("127.0.0.1:{port}"),
            })
            .collect(),
        partitions: [("p1", "a"), ("p2", "b"), ("p3", "c")]
            .iter()
            .map(|(id, node)| Partition {
                replay_tail: None,
                replica_ack_policy: 0,
                replicas_leaving: Vec::new(),
                replica_acks_failover: None,
                replica_acks: 0,
                moves_history: Default::default(),
                pinned: Default::default(),
                history_epoch: 0,
                id: (*id).into(),
                node: (*node).into(),
                epoch: 1,
                memory_bytes: 0,
                replicas: Vec::new(),
                failover: 0,
                failover_count: 0,
            })
            .collect(),
        tables: vec![TablePlacement {
            pinned_ranges: Default::default(),
            name: "users".into(),
            group: String::new(),
            families: Vec::new(),
            splits: vec![text("m")],
            partitions: vec!["p1".into(), "p2".into()],
            created: 0,
        }],
        writer: String::new(),
        writer_term: 0,
        failover: false,
        failover_rejoin: false,
        failovers: Vec::new(),
        moves: Vec::new(),
    }
}

async fn client(
    port: u16,
) -> super::proto::cluster_client::ClusterClient<tonic::transport::Channel> {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    super::proto::cluster_client::ClusterClient::new(channel)
}

async fn version(port: u16) -> u64 {
    client(port)
        .await
        .status(StatusRequest::default())
        .await
        .unwrap()
        .into_inner()
        .map_version
}

/// A `phdb cluster move` or `relocate` within 2 minutes: one that hangs fails its test, with
/// the move's progress lines in the output, rather than the CI job at its time limit
/// (#1729's Windows run).
async fn within<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(120), f)
        .await
        .expect("the move or relocation finishes within 2 minutes")
}

/// A stopped node's port, held for its restart: bound but not listening, so a parallel
/// test's node can't take it in between (it would fail the restart with AddrInUse, as on
/// #2100's macOS run), while a dial of it is still refused, as a stopped node's is. Taken as
/// soon as the node lets the port go, retrying for up to five seconds while the OS frees it
/// (as #2074's fix in `moving.rs` does with a listener).
struct HeldPort(socket2::Socket);

impl HeldPort {
    fn take(port: u16) -> Self {
        use socket2::{Domain, Socket, Type};
        let at: std::net::SocketAddr = ([127, 0, 0, 1], port).into();
        let until = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let s = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
            // As std's `TcpListener::bind` does on Unix: a closed connection's TIME_WAIT
            // doesn't hold the port.
            #[cfg(unix)]
            s.set_reuse_address(true).unwrap();
            match s.bind(&at.into()) {
                Ok(()) => return Self(s),
                Err(e) => {
                    assert!(
                        std::time::Instant::now() < until,
                        "port {port} wasn't freed for the restart: {e}"
                    );
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }

    /// The restarted node's listener, on the port held.
    fn listen(self) -> std::net::TcpListener {
        self.0.listen(1024).unwrap();
        self.0.into()
    }
}

/// Waits until a stopped node can serve nothing more: its port refuses connections, and
/// every connection it had accepted has ended.
///
/// The port (#2105): a call before it refuses can reach the node mid-shutdown and be reset
/// after it was sent (`OutcomeUnknown`, not the `PartitionUnavailable` a stopped node gets).
///
/// The connections (#2278, #2301): a refusing port only shows the listener closed. A
/// connection a peer already holds (a pooled one, or an idle stream connection kept for
/// reuse) is served until the node's graceful shutdown reaches it, and `serve` returns
/// after its grace without ending the tasks it spawned, so in a test, where the runtime
/// outlives the node, a call on such a connection can still be answered in full.
///
/// A connection with a stream open (a replica's `Follow`) isn't ended by the stop at all:
/// a test that stops such a node runs it on a runtime of its own and shuts that down, as
/// a process's exit would end it (#2308).
async fn stopped(port: u16) {
    // The node is taken out of the registry before the port is seen free: once it is, the
    // OS can hand the port to another test's node, and a lookup by port would find that one.
    let connections = {
        let mut served = SERVED.lock().unwrap();
        let at = served
            .iter()
            .rposition(|(p, _)| *p == port)
            .expect("a node this module's `serve` or `data_node_served` started");
        served.remove(at).1
    };
    eventually("the node to stop listening", async || {
        tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_err()
    })
    .await;
    eventually("the node's connections to end", async || {
        connections.open() == 0
    })
    .await;
}

/// The connection counts of the nodes [`serve`] and [`data_node_served`] started, by port,
/// newest last: what [`stopped`] waits on.
static SERVED: std::sync::Mutex<Vec<(u16, Arc<crate::serve::listener::Connections>)>> =
    std::sync::Mutex::new(Vec::new());

/// Waits for `cond` (a node's state settling after a background push or pull), 5 s at most.
async fn eventually(what: &str, cond: impl AsyncFnMut() -> bool) {
    eventually_within(Duration::from_secs(5), what, cond).await;
}

/// [`eventually`], waiting up to `limit`.
async fn eventually_within(limit: Duration, what: &str, mut cond: impl AsyncFnMut() -> bool) {
    let until = tokio::time::Instant::now() + limit;
    while tokio::time::Instant::now() < until {
        if cond().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{what}: never happened within {limit:?}");
}

/// [`eventually_within`], with `cond` saying why it isn't so yet: the last reason is in the
/// panic, so a wait that runs out on CI names the step that stalled (#2162).
async fn eventually_why(
    limit: Duration,
    what: &str,
    mut cond: impl AsyncFnMut() -> Result<(), String>,
) {
    let until = tokio::time::Instant::now() + limit;
    let mut why = String::new();
    while tokio::time::Instant::now() < until {
        match cond().await {
            Ok(()) => return,
            Err(w) => why = w,
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{what}: never happened within {limit:?}; last: {why}");
}

/// Runs `test` on a thread of its own and fails if it isn't done within `limit`, so a test
/// that would hang (a call that never answers, a stuck runtime) fails instead (#1865). A
/// panic in `test` is the test's.
fn bounded(limit: Duration, test: impl FnOnce() + Send + 'static) {
    let (done, finished) = std::sync::mpsc::channel::<()>();
    let body = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    match finished.recv_timeout(limit) {
        Ok(()) => body.join().unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            if let Err(panic) = body.join() {
                std::panic::resume_unwind(panic);
            }
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("the test didn't finish within {limit:?}")
        }
    }
}

/// The adopted features (ClusterMap.adopted_features): a map set while every node answers
/// adopts every feature the nodes all report, a later set keeps them though the operator's
/// map leaves them out, and nothing removes one.
#[test]
fn a_map_set_while_every_node_answers_adopts_their_features() {
    let t = Three::start(["", "", ""]);
    let a = t.ports[0];
    t.rt.block_on(async {
        let set = async |m: ClusterMap| {
            client(a)
                .await
                .set_map(SetMapRequest {
                    expected_map_version: m.map_version - 1,
                    map: Some(m),
                    copies: Vec::new(),
                    force: false,
                })
                .await
                .unwrap();
        };
        let get = async || {
            client(a)
                .await
                .get_map(GetMapRequest {})
                .await
                .unwrap()
                .into_inner()
        };
        // The writer's duty may adopt them first, after a lease round (cli692's Q1): either
        // way, a set while every node answers leaves them all adopted.
        let mut m = get().await;
        m.map_version += 1;
        set(m).await;
        let adopted = get().await.adopted_features;
        let mut want: Vec<String> = super::MAP_FEATURES.iter().map(|f| f.to_string()).collect();
        want.sort();
        assert_eq!(adopted, want);
        // An operator's map that leaves them out keeps them.
        let mut m = get().await;
        m.map_version += 1;
        m.adopted_features.clear();
        set(m).await;
        assert_eq!(get().await.adopted_features, want);
    });
}

/// cli692's B1 on #2237: an operator's map that lists a feature as adopted passes no gate
/// with it. The gates read the current map's adopted features, so a node without the feature
/// still refuses the change.
#[test]
fn a_submitted_maps_adopted_features_pass_no_gate() {
    let t = Three::start(["", "", ""]);
    // c runs a build without `writer_terms` from the start.
    super::OLD_FEATURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((t.dirs[2].clone(), super::WRITER_TERMS_FEATURE));
    let a = t.ports[0];
    t.rt.block_on(async {
        let mut m = client(a)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        m.map_version += 1;
        m.failover = true;
        m.adopted_features = vec![super::WRITER_TERMS_FEATURE.to_owned()];
        let e = client(a)
            .await
            .set_map(SetMapRequest {
                expected_map_version: m.map_version - 1,
                map: Some(m),
                copies: Vec::new(),
                force: false,
            })
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::FailedPrecondition, "{e}");
        assert!(e.message().contains('c'), "{e}");
    });
    super::OLD_FEATURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|(d, _)| *d != t.dirs[2]);
}

/// simp724 on #2237: a map that adds a node whose build lacks an adopted feature is refused,
/// naming the node and the feature.
#[test]
fn a_node_below_the_adopted_features_isnt_added() {
    let t = Three::start(["", "", ""]);
    let a = t.ports[0];
    t.rt.block_on(async {
        let get = async || {
            client(a)
                .await
                .get_map(GetMapRequest {})
                .await
                .unwrap()
                .into_inner()
        };
        let set = async |m: ClusterMap| {
            client(a)
                .await
                .set_map(SetMapRequest {
                    expected_map_version: m.map_version - 1,
                    map: Some(m),
                    copies: Vec::new(),
                    force: false,
                })
                .await
        };
        // Every feature adopted while all three answer, then c leaves the map.
        let mut m = get().await;
        m.map_version += 1;
        set(m).await.unwrap();
        let with_c = get().await;
        assert!(
            with_c
                .adopted_features
                .iter()
                .any(|f| f == super::BALANCER_FEATURE),
            "{with_c:?}"
        );
        let mut without = with_c.clone();
        without.map_version += 1;
        without.nodes.retain(|n| n.id != "c");
        set(without).await.unwrap();
        // c now runs a build without `balancer`, and a map adds it back.
        super::OLD_FEATURE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((t.dirs[2].clone(), super::BALANCER_FEATURE));
        let mut back = get().await;
        back.map_version += 1;
        back.nodes = with_c.nodes.clone();
        let e = set(back).await.unwrap_err();
        assert_eq!(e.code(), tonic::Code::FailedPrecondition, "{e}");
        assert!(
            e.message().contains("c (lacks") && e.message().contains("balancer"),
            "{e}"
        );
    });
    super::OLD_FEATURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|(d, _)| *d != t.dirs[2]);
}

/// cli692 on the ruling: a node whose build lacks a feature its stored map adopted refuses
/// to start from that map (a rollback below the cluster's features), before it serves.
#[test]
fn a_node_below_its_maps_adopted_features_refuses_to_start() {
    let dir = test_dir();
    let mut m = the_map(1, &[1, 2, 3]);
    m.adopted_features = vec![super::MEMORY_TOOL_FIELDS_FEATURE.to_owned()];
    super::start::own_map_adopted(&dir, &m).unwrap();
    super::OLD_MEMORY
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(dir.clone());
    let e = super::start::own_map_adopted(&dir, &m).unwrap_err();
    assert!(
        e.contains("lacks") && e.contains("memory_tool_fields"),
        "{e}"
    );
    // So does taking such a map.
    assert!(!super::map::lacked_adopted(&m, &super::status::build_features(&dir)).is_empty());
}

#[test]
fn a_forced_first_map_starts_each_history_at_its_epoch() {
    // simp724's S1 on #1729: a restore's forced map onto a fresh node carries the backup
    // map's old `history_epoch`, which the restored files no longer hold. The node derives it.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let dir = test_dir();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let n = node(&dir, "a");
    let _stop = serve(&rt, &n, listener);
    rt.block_on(async {
        let mut m = the_map(1, &[port, port + 1, port + 2]);
        m.partitions[0].epoch = 7;
        m.partitions[0].history_epoch = 3;
        client(port)
            .await
            .set_map(SetMapRequest {
                expected_map_version: 0,
                map: Some(m),
                copies: Vec::new(),
                force: true,
            })
            .await
            .unwrap();
        let got = client(port)
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        let p1 = &got.partitions[0];
        assert_eq!((p1.id.as_str(), p1.epoch, p1.history_epoch), ("p1", 7, 7));
    });
}

#[test]
fn a_map_set_derives_each_partitions_history_and_its_peers_take_it() {
    // D317 ticket 6: `history_epoch` is derived where a map is set (`SetMapRequest.copies`
    // marks a relocation by copy), and peers take it as set.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let dirs = [test_dir(), test_dir(), test_dir()];
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: [u16; 3] = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
    let nodes = [
        node(&dirs[0], "a"),
        node(&dirs[1], "b"),
        node(&dirs[2], "c"),
    ];
    let _stops: Vec<_> = nodes
        .iter()
        .zip(listeners)
        .map(|(n, l)| serve(&rt, n, l))
        .collect();
    rt.block_on(async {
        let set = async |expected: u64, map: ClusterMap, copies: &[&str]| {
            client(ports[0])
                .await
                .set_map(SetMapRequest {
                    expected_map_version: expected,
                    map: Some(map),
                    copies: copies.iter().map(|c| (*c).to_owned()).collect(),
                    force: false,
                })
                .await
        };
        let p3 = async |port: u16| {
            let m = client(port)
                .await
                .get_map(GetMapRequest {})
                .await
                .unwrap()
                .into_inner();
            let p = m.partitions.iter().find(|p| p.id == "p3").unwrap();
            (p.node.clone(), p.epoch, p.history_epoch)
        };
        // A first map relocates nothing, so it can't mark a copy.
        let e = set(0, the_map(1, &ports), &["p3"]).await.unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument, "{e:?}");
        // A first map's histories start at its epochs, whatever it says (simp724's S1 on
        // #1729): the_map sends 0.
        set(0, the_map(1, &ports), &[]).await.unwrap();
        assert_eq!(p3(ports[0]).await, ("c".into(), 1, 1));

        // p3 copied from c to b at epoch 2: its history is kept, on every node.
        let mut v2 = the_map(2, &ports);
        v2.partitions[2].node = "b".into();
        v2.partitions[2].epoch = 2;
        set(1, v2.clone(), &["p3"]).await.unwrap();
        for port in ports {
            assert_eq!(p3(port).await, ("b".into(), 2, 1), "node at {port}");
        }

        // A mark on a change that isn't a move by one epoch is refused, and nothing changes.
        let mut v3 = v2.clone();
        v3.map_version = 3;
        v3.partitions[2].node = "a".into();
        v3.partitions[2].epoch = 4;
        let e = set(2, v3.clone(), &["p3"]).await.unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument, "{e:?}");
        assert!(e.message().contains("marked as copied"), "{e:?}");
        assert_eq!(p3(ports[0]).await, ("b".into(), 2, 1));

        // Unmarked (a promotion or a restore), the move starts another history, whatever
        // the map sent says.
        v3.partitions[2].history_epoch = 0;
        set(2, v3, &[]).await.unwrap();
        for port in ports {
            assert_eq!(p3(port).await, ("a".into(), 4, 4), "node at {port}");
        }
    });
}

#[test]
fn a_map_set_on_one_node_reaches_the_others_and_survives_restarts() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let dirs = [test_dir(), test_dir(), test_dir()];
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: [u16; 3] = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
    let mut listeners = listeners.into_iter();
    let a = node(&dirs[0], "a");
    let b = node(&dirs[1], "b");
    let _stop_a = serve(&rt, &a, listeners.next().unwrap());
    let _stop_b = serve(&rt, &b, listeners.next().unwrap());
    // Node c is down: its port is bound but nothing answers, so a push to it times out.
    let c_listener = listeners.next().unwrap();

    rt.block_on(async {
        // The first map: compare-and-set from version 0. b takes the push; c misses it.
        let r = client(ports[0])
            .await
            .set_map(SetMapRequest {
                copies: Vec::new(),
                force: false,
                expected_map_version: 0,
                map: Some(the_map(1, &ports)),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(r.map_version, 1);
        let pushed: Vec<(&str, bool)> = r.pushed.iter().map(|p| (p.node.as_str(), p.ok)).collect();
        assert_eq!(pushed, [("b", true), ("c", false)], "{r:?}");
        assert_eq!(version(ports[1]).await, 1);
        assert_eq!(read_map(&dirs[1]).unwrap().unwrap().map_version, 1);

        // A stale compare-and-set is a Conflict (ABORTED), not applied.
        let e = client(ports[0])
            .await
            .set_map(SetMapRequest {
                copies: Vec::new(),
                force: false,
                expected_map_version: 0,
                map: Some(the_map(2, &ports)),
            })
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::Aborted, "{e:?}");
        assert!(e.message().contains("version 1"), "{e:?}");
        assert_eq!(version(ports[1]).await, 1);
        // Only the map's writer, a (the smallest id), sets a map (D317 amendment 1): b
        // answers WrongPartition naming it.
        let e = client(ports[1])
            .await
            .set_map(SetMapRequest {
                copies: Vec::new(),
                force: false,
                expected_map_version: 1,
                map: Some(the_map(2, &ports)),
            })
            .await
            .unwrap_err();
        assert_eq!(code(&e), "WrongPartition", "{e:?}");
        assert!(e.message().contains("node a"), "{e:?}");
        assert_eq!(version(ports[1]).await, 1);

        // Reshaping a placement is refused; so is a map that goes back.
        let mut reshaped = the_map(2, &ports);
        reshaped.tables[0].splits = vec![text("n")];
        let e = client(ports[0])
            .await
            .set_map(SetMapRequest {
                copies: Vec::new(),
                force: false,
                expected_map_version: 1,
                map: Some(reshaped),
            })
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument, "{e:?}");
        assert!(e.message().contains("fixed once written"), "{e:?}");

        // A divergent map (version 1, different content) pushed to b is refused, and b
        // reports who pushed it.
        let mut other = the_map(1, &ports);
        other.partitions[2].epoch = 2;
        let mut req = tonic::Request::new(super::proto::PushMapRequest { map: Some(other) });
        req.metadata_mut()
            .insert(super::NODE_ID_HEADER, "x".parse().unwrap());
        let e = client(ports[1]).await.push_map(req).await.unwrap_err();
        assert!(e.message().contains(super::DIVERGENT), "{e:?}");
        let s = client(ports[1])
            .await
            .status(StatusRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(s.divergent, ["x"]);

        // Version 2 (a relocation of p3, with a new epoch): pushed to b, missed by c.
        let mut v2 = the_map(2, &ports);
        v2.partitions[2].epoch = 2;
        client(ports[0])
            .await
            .set_map(SetMapRequest {
                copies: Vec::new(),
                force: false,
                expected_map_version: 1,
                map: Some(v2.clone()),
            })
            .await
            .unwrap();
        // The push to b is the writer's own, but answers before b has installed it on a
        // slow runner: waited for (#1778).
        eventually("b to take version 2", async || version(ports[1]).await == 2).await;
        // A newer map clears the divergence.
        assert!(
            client(ports[1])
                .await
                .status(StatusRequest::default())
                .await
                .unwrap()
                .into_inner()
                .divergent
                .is_empty()
        );
    });

    // Node c comes up with version 1 on disk (an older copy), and catches up from its
    // peers at start.
    std::fs::write(
        dirs[2].join(super::MAP_FILE),
        super::map::canonical_json(&the_map(1, &ports)),
    )
    .unwrap();
    let c = node(&dirs[2], "c");
    let _stop_c = serve(&rt, &c, c_listener);
    rt.block_on(async {
        let n = Arc::clone(&c);
        n.sync_on_start().await;
        assert_eq!(version(ports[2]).await, 2);
        assert_eq!(read_map(&dirs[2]).unwrap().unwrap().map_version, 2);
    });

    // A peer's call saying its map is newer makes the node pull: set version 3 on a while
    // c is unreachable to the push (a timeout too short to connect), then call c as a.
    rt.block_on(async {
        let mut v3 = the_map(3, &ports);
        v3.partitions[2].epoch = 2;
        // Installed on a alone (no push), as if c had missed it.
        a.push_map(v3, None).unwrap();
        assert_eq!(version(ports[2]).await, 2);
        let mut req = tonic::Request::new(GetMapRequest {});
        req.metadata_mut()
            .insert(super::MAP_VERSION_HEADER, "3".parse().unwrap());
        req.metadata_mut()
            .insert(super::NODE_ID_HEADER, "a".parse().unwrap());
        client(ports[2]).await.get_map(req).await.unwrap();
        eventually("c pulls version 3 from a", async || {
            version(ports[2]).await == 3
        })
        .await;
    });

    // A restart keeps the map.
    let b2 = node(&dirs[1], "b");
    assert_eq!(b2.state().version(), 2);
    for d in &dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

#[test]
fn status_reads_a_partitions_identity_row_and_checks_it_against_the_map() {
    let dir = test_dir();
    let db = pigeonhole::Pigeonhole::open(
        dir.join("p1.phdb"),
        pigeonhole::Options::default().create_if_missing(true),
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
    // Another partition, or another cluster, is refused; the epoch may rise, never fall.
    let other = |c: &str, p: &str, epoch| identity::Identity {
        cluster_id: c.into(),
        partition_id: p.into(),
        epoch,
    };
    assert!(identity::write(&db, &other("c1", "p2", 1)).is_err());
    assert!(identity::write(&db, &other("c2", "p1", 1)).is_err());
    identity::write(&db, &other("c1", "p1", 2)).unwrap();
    assert!(identity::write(&db, &other("c1", "p1", 1)).is_err());
    db.close().unwrap();
    // A file with no identity row.
    pigeonhole::Pigeonhole::open(
        dir.join("p9.phdb"),
        pigeonhole::Options::default().create_if_missing(true),
    )
    .unwrap()
    .close()
    .unwrap();

    let n = node(&dir, "a");
    let mut m = the_map(1, &[7001, 7002, 7003]);
    // p2 placed here too, with no file in the directory.
    m.partitions[1].node = "a".into();
    n.push_map(m, None).unwrap();
    let s = n.status();
    assert_eq!((s.node_id.as_str(), s.map_version), ("a", 1));
    let parts: Vec<(&str, &str, u64, bool, &str)> = s
        .partitions
        .iter()
        .map(|p| {
            (
                p.id.as_str(),
                p.file.as_str(),
                p.epoch,
                p.ok,
                p.error.as_str(),
            )
        })
        .collect();
    // p1's file is at epoch 2 while the map says 1: reported, not ok.
    assert_eq!(parts[0].0, "p1");
    assert_eq!(parts[0].1, "p1.phdb", "relative to the directory");
    assert_eq!(parts[0].2, 2);
    assert!(!parts[0].3 && parts[0].4.contains("epoch"), "{parts:?}");
    assert_eq!(parts[1].0, "p9");
    assert!(
        !parts[1].3 && parts[1].4.contains("init-partition"),
        "{parts:?}"
    );
    // The map's partition with no file is reported, not left out (cli692's N1).
    assert_eq!(parts.len(), 3, "{parts:?}");
    assert_eq!((parts[2].0, parts[2].1), ("p2", "p2.phdb"));
    assert!(
        !parts[2].3 && parts[2].4.contains("has no p2.phdb"),
        "{parts:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_node_that_missed_a_drop_and_a_recreate_still_catches_up() {
    // v2 dropped `users` and p3 (at epoch 5); v3 created `users` again with other splits and
    // p3 back at epoch 1. Each step was a valid change where it was set; a node still at v1
    // takes v3 from a peer all the same (cli692's R1), and refuses only another cluster's
    // map or one no newer.
    let dir = test_dir();
    let n = node(&dir, "a");
    let ports = [7001, 7002, 7003];
    let mut v1 = the_map(1, &ports);
    v1.partitions[2].epoch = 5;
    n.push_map(v1, None).unwrap();
    let mut v3 = the_map(3, &ports);
    v3.tables[0].splits = vec![text("q")];
    assert_eq!(n.push_map(v3.clone(), Some("b")).unwrap().map_version, 3);
    assert_eq!(read_map(&dir).unwrap().unwrap(), super::map::canonical(&v3));
    assert!(n.push_map(the_map(2, &ports), Some("b")).is_err());
    let mut other = the_map(4, &ports);
    other.cluster_id = "c2".into();
    assert!(n.push_map(other, Some("b")).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

/// D330 amendment 1's M1, the term fence: a node that voted for a term refuses any map below
/// it, though its own map is still older (the elected map hasn't reached it yet) and the
/// pushed map is newer by version. The vote is in `cluster-writer-term`, so a restart keeps
/// the fence.
#[test]
fn a_node_that_voted_for_a_term_refuses_a_lower_terms_map_across_a_restart() {
    let dir = test_dir();
    let ports = [7001, 7002, 7003];
    let n = node(&dir, "b");
    n.push_map(the_map(1, &ports), None).unwrap();
    super::write_synced(&dir, super::WRITER_TERM_FILE, b"1\n").unwrap();
    drop(n);
    let n = node(&dir, "b");
    let e = n.push_map(the_map(5, &ports), Some("a")).unwrap_err();
    assert!(
        e.message.contains("voted for term 1"),
        "the old writer's late push: {}",
        e.message
    );
    assert_eq!(n.get_map().unwrap().map_version, 1);
    let mut elected = the_map(2, &ports);
    elected.writer = "c".into();
    elected.writer_term = 1;
    assert_eq!(n.push_map(elected, Some("c")).unwrap().map_version, 2);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #2159 item 1: a vote waits for an install that has passed the term fence, so the install
/// publishes its map before the vote answers (the candidate's fetch then sees it), and a
/// push after the vote meets the fence. Before, a vote took only the grants' locks and
/// answered while the install was between its fence and its publish.
#[test]
fn a_vote_waits_for_an_install_past_the_term_fence() {
    use super::proto::{LeasePart, LeaseRequest};
    let dir = test_dir();
    let ports = [7001, 7002, 7003];
    let n = node(&dir, "b");
    n.push_map(the_map(1, &ports), None).unwrap();
    std::thread::sleep(n.grants.grace_remaining());
    super::HOLD_INSTALL.lock().unwrap().push(dir.clone());
    let installing = {
        let n = Arc::clone(&n);
        std::thread::spawn(move || n.push_map(the_map(2, &ports), Some("a")))
    };
    let held = || super::INSTALL_HELD.lock().unwrap().contains(&dir);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !held() {
        assert!(
            std::time::Instant::now() < deadline,
            "the install never reached its hold"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let req = LeaseRequest {
        cluster_id: "c1".into(),
        node_id: "c".into(),
        map_version: 1,
        round: 1,
        parts: vec![LeasePart {
            partition: super::lease::WRITER_LEASE.into(),
            epoch: 0,
            term: 1,
            ..LeasePart::default()
        }],
        lease_ms: n.grants.lease_ms(),
        start: 1,
        writer_term: 0,
        pre_vote: false,
    };
    let (tx, rx) = std::sync::mpsc::channel();
    let voting = {
        let n = Arc::clone(&n);
        let mine = n.get_map().unwrap();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            tx.send(rt.block_on(n.vote_async(mine, req))).unwrap();
        })
    };
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        rx.try_recv().is_err(),
        "the vote answered while the install was past its fence"
    );
    super::HOLD_INSTALL.lock().unwrap().retain(|d| *d != dir);
    super::INSTALL_HELD.lock().unwrap().retain(|d| *d != dir);
    assert_eq!(installing.join().unwrap().unwrap().map_version, 2);
    let vote = rx.recv().unwrap().unwrap();
    voting.join().unwrap();
    assert!(!vote.granted.is_empty(), "{vote:?}");
    assert_eq!(n.get_map().unwrap().map_version, 2);
    let e = n.push_map(the_map(3, &ports), Some("a")).unwrap_err();
    assert!(e.message.contains("voted for term 1"), "{}", e.message);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #2159 item 3: a candidate elected by a majority of its own map's nodes takes office only
/// with a majority of the newest map's nodes too. Here c holds a map of a, b and c, and b a
/// newer one that adds d; a is down. c and b are a majority of c's map but not of b's,
/// so c asks d for the same vote: while d is down the election fails, and once d answers,
/// c is elected on b's map. Before, c took office on two of the four nodes.
#[test]
fn an_election_counts_a_majority_of_the_newest_maps_nodes_too() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (pa, pd) = (free(), free());
    let _a_down = HeldPort::take(pa);
    let d_down = HeldPort::take(pd);
    let listeners: Vec<std::net::TcpListener> = (0..2)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports = [
        pa,
        listeners[0].local_addr().unwrap().port(),
        listeners[1].local_addr().unwrap().port(),
    ];
    let dirs = [test_dir(), test_dir(), test_dir()];
    // A longer vote than `TEST_LEASE` (#2249): the election reads the granting nodes'
    // maps, then asks d and reads its map, one after another, each within the push timeout
    // (500 ms), all before its vote (one lease) runs out. 1.5 s didn't hold on a slow
    // Windows runner ("the vote's lease ran out before the map was written").
    let lease = Duration::from_secs(5);
    let (b, c, d) = (
        node_leased(&dirs[0], "b", "", lease),
        node_leased(&dirs[1], "c", "", lease),
        node_leased(&dirs[2], "d", "", lease),
    );
    let old = the_map(1, &ports);
    let mut newer = the_map(2, &ports);
    newer.nodes.push(MapNode {
        weight: Default::default(),
        replication_address: Default::default(),
        id: "d".into(),
        address: format!("127.0.0.1:{pd}"),
    });
    c.push_map(old.clone(), None).unwrap();
    b.push_map(old.clone(), None).unwrap();
    b.push_map(newer.clone(), Some("a")).unwrap();
    d.push_map(newer.clone(), None).unwrap();
    let mut stops: Vec<_> = [&b, &c]
        .into_iter()
        .zip(listeners)
        .map(|(n, l)| serve(&rt, n, l))
        .collect();
    // Each node's start grace, and the failover margin a pre-vote waits out since the
    // writer lease last ran there (the node's start, or a vote's grant).
    let quiet = |nodes: &[&Arc<Node>]| {
        for n in nodes {
            std::thread::sleep(n.grants.grace_remaining());
            while n.grants.writer_lapsed() < lease * 2 {
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    };
    quiet(&[&b, &c, &d]);
    let e = rt.block_on(c.elect(&old, 1)).unwrap_err();
    assert!(
        e.contains("2 of the 4 nodes of the newest map (version 2)"),
        "d down: {e}"
    );
    assert_eq!(c.get_map().unwrap().map_version, 1);
    stops.push(serve(&rt, &d, d_down.listen()));
    quiet(&[&b, &c]);
    rt.block_on(c.elect(&old, 2)).unwrap();
    let elected = c.get_map().unwrap();
    assert_eq!(
        (
            elected.map_version,
            elected.writer_term,
            elected.writer.as_str()
        ),
        (3, 2, "c")
    );
    assert_eq!(elected.nodes.len(), 4, "built on b's map: {elected:?}");
    assert_eq!(d.get_map().unwrap().map_version, 3);
    drop(stops);
    for dir in &dirs {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// #2159 item 4: a node holding a deposed writer's map takes the elected writer's at a higher
/// term though its version is lower, at start and in a pull. Before, both compared versions
/// alone: the start skipped it, and the pull refused it as no newer.
#[test]
fn a_higher_terms_map_is_taken_at_a_lower_version_at_start_and_in_a_pull() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    // a's and c's ports refuse dials: the start's pushes to its peers go nowhere else.
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (pa, pc) = (free(), free());
    let _held = (HeldPort::take(pa), HeldPort::take(pc));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let ports = [pa, listener.local_addr().unwrap().port(), pc];
    let at = |term: u64, version: u64, writer: &str| {
        let mut m = the_map(version, &ports);
        m.writer = writer.into();
        m.writer_term = term;
        m
    };
    let db = test_dir();
    let b = node(&db, "b");
    b.push_map(at(1, 1, "a"), None).unwrap();
    b.push_map(at(2, 2, "b"), Some("b")).unwrap();
    let _stop = serve(&rt, &b, listener);
    let address = format!("127.0.0.1:{}", ports[1]);
    for start in [true, false] {
        let dir = test_dir();
        let c = node(&dir, "c");
        c.push_map(at(1, 1, "a"), None).unwrap();
        c.push_map(at(1, 3, "a"), Some("a")).unwrap();
        if start {
            rt.block_on(c.sync_on_start());
        } else {
            rt.block_on(c.pull_now("b", &address, 3)).unwrap();
        }
        let m = c.get_map().unwrap();
        assert_eq!((m.writer_term, m.map_version), (2, 2), "start {start}");
        let _ = std::fs::remove_dir_all(&dir);
    }
    let _ = std::fs::remove_dir_all(&db);
}

/// audit120's S-C3: a forwarded call from a peer whose map is newer than this node's takes
/// that map first, and waits for it, so the call isn't served under a schema the newer map
/// dropped. A peer that can't give it answers `PartitionUnavailable`, nothing run.
#[test]
fn a_forward_from_a_peer_with_a_newer_map_takes_that_map_first() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let pa = listener.local_addr().unwrap().port();
    // Nothing listens on c's port.
    let pc = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let ports = [pa, 7002, pc];
    let (da, db) = (test_dir(), test_dir());
    let a = node(&da, "a");
    a.push_map(the_map(1, &ports), None).unwrap();
    let mut v3 = the_map(3, &ports);
    v3.tables[0].splits = vec![text("q")];
    a.push_map(v3, Some("b")).unwrap();
    let _stop = serve(&rt, &a, listener);
    let b = node(&db, "b");
    b.push_map(the_map(1, &ports), None).unwrap();
    let caller = b.caller(None).unwrap();
    let headers = |version: u64, from: &str| {
        let mut md = tonic::metadata::MetadataMap::new();
        md.insert(
            super::MAP_VERSION_HEADER,
            version.to_string().parse().unwrap(),
        );
        md.insert(super::NODE_ID_HEADER, from.parse().unwrap());
        md
    };
    rt.block_on(async {
        // a says 5 but gives 3: still behind the sender's version, so refused, though 3 is
        // newer than b's (audit120's S1 on #1817).
        let e = b.catch_up(&caller, &headers(5, "a")).await.unwrap_err();
        assert_eq!(e.code, "PartitionUnavailable", "{}", e.message);
        b.catch_up(&caller, &headers(3, "a")).await.unwrap();
        assert_eq!(b.state().version(), 3, "b took a's map before the call");
        // No newer: nothing to do.
        b.catch_up(&caller, &headers(2, "a")).await.unwrap();
        // c says it's newer, and can't be reached: refused, b's map as it was.
        let e = b.catch_up(&caller, &headers(9, "c")).await.unwrap_err();
        assert_eq!(e.code, "PartitionUnavailable", "{}", e.message);
        assert!(e.message.contains("nothing ran"), "{}", e.message);
        assert_eq!(b.state().version(), 3);
    });
    let _ = std::fs::remove_dir_all(&da);
    let _ = std::fs::remove_dir_all(&db);
}

/// audit120's S-C3 through `Cluster.Forward` itself: a forward whose sender says its map is
/// newer, from a listed node that's down, is refused `PartitionUnavailable` before it runs:
/// the write isn't applied.
#[test]
fn a_forward_from_a_newer_peer_that_cant_give_its_map_writes_nothing() {
    use super::proto::{ForwardRequest, cluster_client::ClusterClient, forward_request};
    let mut t = Three::start(["", "", ""]);
    let [a, _, c] = t.ports;
    drop(t.stops.remove(2));
    t.rt.block_on(async {
        stopped(c).await;
        let caller =
            super::forward::forwarded_caller(&crate::serve::auth::Caller::anonymous()).unwrap();
        let mut req = tonic::Request::new(ForwardRequest {
            map_version: 99,
            caller: Some(caller),
            fanout_part: false,
            to_replica: false,
            replica_max_lag_ms: 0,
            min_primary_seqno: 0,
            partition: String::new(),
            op: Some(forward_request::Op::Mutate(super::proto::MutateRequest {
                replication: 0,
                writes: Some(put_row("bob", "1")),
                durability: 0,
            })),
        });
        let md = req.metadata_mut();
        md.insert(super::MAP_VERSION_HEADER, "99".parse().unwrap());
        md.insert(super::NODE_ID_HEADER, "c".parse().unwrap());
        let ch = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{a}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let e = ClusterClient::new(ch).forward(req).await.unwrap_err();
        assert_eq!(code(&e), "PartitionUnavailable", "{e}");
        assert!(e.message().contains("nothing ran"), "{e}");
        assert_eq!(
            get_row(a, "bob").await.unwrap(),
            None,
            "the write wasn't applied"
        );
    });
}

/// audit120's S-C2: a forwarded reply over tonic's default 4 MiB reaches the entry node, and
/// a call the entry node took within its `--max-request-bytes` isn't refused by the owner
/// for the forward's envelope.
#[test]
fn a_large_reply_and_a_request_at_the_limit_pass_through_a_forward() {
    use prost::Message;
    let t = Three::start(["", "", ""]);
    let [a, b, _] = t.ports;
    // 5 MiB in one cell of p1 (a's), written to its file: more than one request may carry.
    let big = vec![7u8; 5 << 20];
    users(&t.dbs[0])
        .mutate(b"alice")
        .put("f", b"q", &big)
        .commit()
        .unwrap();
    t.rt.block_on(async {
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{b}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let got = super::proto::data_client::DataClient::new(channel)
            .max_decoding_message_size(usize::MAX)
            .get(super::proto::GetRequest {
                table: "users".into(),
                row: b"alice".to_vec().into(),
                family: "f".into(),
                qualifier: b"q".to_vec().into(),
                ..Default::default()
            })
            .await
            .unwrap_or_else(|e| panic!("the read through b: {e}"))
            .into_inner();
        assert_eq!(got.cell.map(|c| c.value.len()), Some(big.len()));
        // A write to p1 through b whose request is one byte under b's limit (the rig's
        // 1 MiB): the forward adds its envelope.
        let limit = crate::serve::server_tests::limits().max_request_bytes;
        let request = |n: usize| super::proto::MutateRequest {
            replication: 0,
            writes: Some(put_row("bob", &"x".repeat(n))),
            durability: 0,
        };
        let mut n = limit - 64;
        while request(n + 1).encoded_len() < limit {
            n += 1;
        }
        assert_eq!(request(n).encoded_len(), limit - 1);
        data(b)
            .await
            .mutate(request(n))
            .await
            .unwrap_or_else(|e| panic!("the write through b: {e}"));
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{a}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let got = super::proto::data_client::DataClient::new(channel)
            .get(super::proto::GetRequest {
                table: "users".into(),
                row: b"bob".to_vec().into(),
                family: "f".into(),
                qualifier: b"q".to_vec().into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(got.cell.map(|c| c.value.len()), Some(n));
    });
}

/// audit120's P2-C1: a family added to a table that already exists (a create with
/// `if_missing`) changes the table as a create does. The node that read the table before
/// cached its handle, whose family list is the old one; its reconcile forgets it, so a read
/// of the new aggregate family comes back with its view.
#[test]
fn a_family_added_to_a_cached_table_reads_with_its_aggregate_view() {
    use super::proto::{
        Aggregation, AggregationKind, CreateTableRequest, FamilySpec, family_spec,
        schema_client::SchemaClient,
    };
    let t = Three::start(["", "", ""]);
    let [a, _, _] = t.ports;
    t.rt.block_on(async {
        // a serves alice (p1) and caches `users`' handle.
        put(a, "alice", "1").await;
        assert_eq!(get_row(a, "alice").await.unwrap(), Some(b"1".to_vec()));
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{a}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        SchemaClient::new(channel)
            .create_table(CreateTableRequest {
                name: "users".into(),
                families: vec![FamilySpec {
                    name: "q".into(),
                    kind: Some(family_spec::Kind::Aggregate(Aggregation {
                        kind: AggregationKind::Quantiles as i32,
                        ..Default::default()
                    })),
                    ..Default::default()
                }],
                if_missing: true,
                placement: None,
            })
            .await
            .unwrap();
        let want = version(a).await;
        eventually("a's p1 to reconcile to the map with q", async || {
            client(a)
                .await
                .status(StatusRequest::default())
                .await
                .unwrap()
                .into_inner()
                .partitions
                .iter()
                .any(|lp| lp.id == "p1" && lp.reconciled_version == want)
        })
        .await;
        data(a)
            .await
            .mutate(super::proto::MutateRequest {
                replication: 0,
                writes: Some(super::proto::RowWrites {
                    row: Some(super::proto::RowKey {
                        table: "users".into(),
                        row: b"alice".to_vec().into(),
                    }),
                    writes: vec![super::proto::Write {
                        op: Some(super::proto::write::Op::Aggregate(
                            super::proto::AggregateInput {
                                family: "q".into(),
                                qualifier: b"x".to_vec().into(),
                                timestamp: None,
                                input: Some(super::proto::Value {
                                    kind: Some(super::proto::value::Kind::F64(2.0)),
                                }),
                            },
                        )),
                    }],
                }),
                durability: 0,
            })
            .await
            .unwrap();
        let got = data(a)
            .await
            .get(super::proto::GetRequest {
                table: "users".into(),
                row: b"alice".to_vec().into(),
                family: "q".into(),
                qualifier: b"x".to_vec().into(),
                aggregate: Some(super::proto::AggregateQuery {
                    quantiles: vec![0.5],
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let view = got
            .cell
            .and_then(|c| c.aggregate)
            .expect("the new family's cell comes back with its view");
        assert_eq!(view.quantiles.map(|q| q.values.len()), Some(1));
    });
}

#[test]
fn a_cluster_token_alone_pushes_and_an_admin_token_alone_sets() {
    use crate::serve::auth::{Scope, Tokens};
    let dir = test_dir();
    let mut n = Arc::try_unwrap(node(&dir, "a")).unwrap();
    n.tokens = Tokens::parse("admin adm1n\ncluster n0de\nread r3ad\n", "t").unwrap();
    let who = |t: &str| n.tokens.caller(t).unwrap();
    let readers = super::READERS;
    // PushMap: cluster only.
    assert!(n.allowed(&who("n0de"), &[Scope::Cluster], "push").is_ok());
    assert!(n.allowed(&who("adm1n"), &[Scope::Cluster], "push").is_err());
    // SetMap: admin only.
    assert!(n.allowed(&who("adm1n"), &[Scope::Admin], "set").is_ok());
    assert!(n.allowed(&who("n0de"), &[Scope::Admin], "set").is_err());
    assert!(n.allowed(&who("r3ad"), &[Scope::Admin], "set").is_err());
    // GetMap and Status: read (so admin) or cluster.
    for t in ["r3ad", "adm1n", "n0de"] {
        assert!(n.allowed(&who(t), readers, "read").is_ok(), "{t}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A data-serving cluster node in this process (D317 ticket 2): its map in `dir`, the
/// partition `local` (stamped and holding table `users`) if it has one, served on
/// `listener` through the same router `phdb serve --cluster` builds.
fn data_node(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    id: &str,
    local: Option<&str>,
    listener: std::net::TcpListener,
) -> (
    tokio::sync::oneshot::Sender<()>,
    Option<pigeonhole::Pigeonhole>,
) {
    data_node_with(
        rt,
        dir,
        id,
        local,
        listener,
        crate::serve::server_tests::limits(),
    )
}

/// The cluster token the tests' nodes forward with, when they have tokens.
const NODE_TOKEN: &str = "n0de-secret";

/// [`data_node`] with its own limits.
fn data_node_with(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    id: &str,
    local: Option<&str>,
    listener: std::net::TcpListener,
    limits: crate::serve::config::Limits,
) -> (
    tokio::sync::oneshot::Sender<()>,
    Option<pigeonhole::Pigeonhole>,
) {
    data_node_full(rt, dir, id, local, listener, "", limits, None, false)
}

/// [`data_node_with`], serving `db` if given (the same node's database again, after its
/// server stopped: a restart as the network sees it) rather than opening one. Partitions
/// keep a change feed (D317 ticket 7).
fn data_node_on(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    id: &str,
    local: Option<&str>,
    listener: std::net::TcpListener,
    limits: crate::serve::config::Limits,
    db: Option<pigeonhole::Pigeonhole>,
) -> (
    tokio::sync::oneshot::Sender<()>,
    Option<pigeonhole::Pigeonhole>,
) {
    data_node_full(rt, dir, id, local, listener, "", limits, db, false)
}

/// [`data_node`] with the token file `tokens` (empty: none), for its clients and its peers.
fn data_node_tokens(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    id: &str,
    local: Option<&str>,
    listener: std::net::TcpListener,
    tokens: &str,
) -> (
    tokio::sync::oneshot::Sender<()>,
    Option<pigeonhole::Pigeonhole>,
) {
    let limits = crate::serve::server_tests::limits();
    data_node_full(rt, dir, id, local, listener, tokens, limits, None, false)
}

/// [`data_node`] with the token file `tokens` and under `limits`.
fn data_node_limits(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    id: &str,
    local: Option<&str>,
    listener: std::net::TcpListener,
    tokens: &str,
    limits: crate::serve::config::Limits,
) -> (
    tokio::sync::oneshot::Sender<()>,
    Option<pigeonhole::Pigeonhole>,
) {
    data_node_full(rt, dir, id, local, listener, tokens, limits, None, false)
}

/// Every test data node: `tokens` (empty: none), `limits`, and `db` if given.
#[allow(clippy::too_many_arguments)]
fn data_node_full(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    id: &str,
    local: Option<&str>,
    listener: std::net::TcpListener,
    tokens: &str,
    limits: crate::serve::config::Limits,
    db: Option<pigeonhole::Pigeonhole>,
    restart: bool,
) -> (
    tokio::sync::oneshot::Sender<()>,
    Option<pigeonhole::Pigeonhole>,
) {
    data_node_feed(
        rt, dir, id, local, listener, tokens, limits, db, restart, None,
    )
}

/// [`data_node_full`] with the node's `--change-feed` as `change_feed`: a partition it
/// opens while serving (a promoted copy, say) keeps a feed too.
#[allow(clippy::too_many_arguments)]
fn data_node_feed(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    id: &str,
    local: Option<&str>,
    listener: std::net::TcpListener,
    tokens: &str,
    limits: crate::serve::config::Limits,
    db: Option<pigeonhole::Pigeonhole>,
    restart: bool,
    change_feed: Option<u64>,
) -> (
    tokio::sync::oneshot::Sender<()>,
    Option<pigeonhole::Pigeonhole>,
) {
    data_node_feed_memory(
        rt,
        dir,
        id,
        local,
        listener,
        tokens,
        limits,
        db,
        restart,
        change_feed,
        None,
    )
}

/// [`data_node_feed`] with `--memory` as `memory` gives it.
#[allow(clippy::too_many_arguments)]
fn data_node_feed_memory(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    id: &str,
    local: Option<&str>,
    listener: std::net::TcpListener,
    tokens: &str,
    limits: crate::serve::config::Limits,
    db: Option<pigeonhole::Pigeonhole>,
    restart: bool,
    change_feed: Option<u64>,
    memory: Option<crate::serve::memslot::Recipe>,
) -> (
    tokio::sync::oneshot::Sender<()>,
    Option<pigeonhole::Pigeonhole>,
) {
    let locals: Vec<(&str, Option<pigeonhole::Pigeonhole>)> =
        local.map(|p| (p, db)).into_iter().collect();
    let placement = crate::serve::placement::Placement::routes_only(Some(2), Some(2));
    let (stop, mut dbs, _) = data_node_served(
        rt,
        dir,
        id,
        locals,
        listener,
        tokens,
        limits,
        restart,
        placement,
        None,
        change_feed,
        memory,
    );
    (stop, dbs.pop())
}

/// Runs `body` for the test `test` in module `module` (its `module_path!()`) in a child
/// process of the test binary filtered `--exact` to that test alone, so the process-wide
/// CPU pin claims are its own whatever other tests pin (#1741). In the child, it runs
/// `body`. The parent checks the child ran it: a filter that matches nothing passes too.
#[cfg(target_os = "linux")]
fn run_alone(module: &str, test: &str, body: fn()) {
    const ALONE: &str = "PHDB_PIN_TEST_ALONE";
    if std::env::var_os(ALONE).is_some() {
        return body();
    }
    // The test's path without the crate's name, as the harness filters it.
    let name = format!("{}::{test}", module.split_once("::").unwrap().1);
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &name, "--nocapture", "--test-threads=1"])
        .env(ALONE, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "the test alone failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.contains("1 passed"), "{stdout}");
    // A child that skipped (no pinning here, too few cores) says so in this test's output
    // too, where the run shows it (--nocapture) (cli692's N1 on #1763). libtest prints
    // "test <name> ... " before the test runs, so the skip may sit mid-line (cli692's S1 on
    // #1855).
    for line in stdout.lines() {
        if let Some(i) = line.find("skipped:") {
            println!("{}", &line[i..]);
        }
    }
}

/// A test partition's file in `dir`: created, stamped as partition `p` of cluster `c1` at
/// epoch 1, with a change feed and the `users` table.
fn test_partition(dir: &Path, p: &str) -> pigeonhole::Pigeonhole {
    test_partition_with(dir, p, pigeonhole::Options::default())
}

/// [`test_partition`], created with `options` (a shard count, say). Its change feed records
/// the shard count, which every later open keeps (ICR 0132).
fn test_partition_with(
    dir: &Path,
    p: &str,
    options: pigeonhole::Options,
) -> pigeonhole::Pigeonhole {
    let db = pigeonhole::Pigeonhole::open(
        dir.join(format!("{p}.phdb")),
        // 1 MiB WAL segments rather than 64 MiB (ai1249): a stream keeps the size it was made
        // with, so the partition's reopens keep it, and a test's files stay small on a disk
        // that doesn't keep them sparse (Windows).
        options
            .create_if_missing(true)
            .wal_segment_size(1 << 20)
            .change_feed(pigeonhole::FeedRetention::bytes(16 << 20)),
    )
    .unwrap();
    identity::write(
        &db,
        &identity::Identity {
            cluster_id: "c1".into(),
            partition_id: p.into(),
            epoch: 1,
        },
    )
    .unwrap();
    users(&db);
    db
}

/// A test data node serving `locals` (each partition's database given, or opened by
/// [`test_partition`]): the node's service and one per partition made from it, sharing one
/// `Backups`, as `cluster::run` builds them (D317 ticket 8a, 8b). Returns its stop handle and
/// the partitions' databases, in `locals`' order. `restart`: the node starts with a map, and
/// takes its peers' newer ones, as `run` has it.
#[allow(clippy::too_many_arguments)]
fn data_node_many(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    id: &str,
    locals: Vec<(&str, Option<pigeonhole::Pigeonhole>)>,
    listener: std::net::TcpListener,
    tokens: &str,
    limits: crate::serve::config::Limits,
    restart: bool,
) -> (
    tokio::sync::oneshot::Sender<()>,
    Vec<pigeonhole::Pigeonhole>,
) {
    // Unpinned: the rig's partitions share the test process's CPUs.
    let placement = crate::serve::placement::Placement::routes_only(Some(2), Some(2));
    let (stop, dbs, _) = data_node_placed(
        rt, dir, id, locals, listener, tokens, limits, restart, placement, None, None,
    );
    (stop, dbs)
}

/// [`data_node_many`] with `placement` for the partitions it opens while it serves (D317
/// ticket 6), returning its node too. `engine_memory`: the node's `--engine-memory`, split
/// across `locals` at start as `run` splits it ([`super::start_budget`]), and what a
/// partition opened later gets what's left of.
#[allow(clippy::too_many_arguments)]
fn data_node_placed(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    id: &str,
    locals: Vec<(&str, Option<pigeonhole::Pigeonhole>)>,
    listener: std::net::TcpListener,
    tokens: &str,
    limits: crate::serve::config::Limits,
    restart: bool,
    placement: crate::serve::placement::Placement,
    engine_memory: Option<u64>,
    change_feed: Option<u64>,
) -> (
    tokio::sync::oneshot::Sender<()>,
    Vec<pigeonhole::Pigeonhole>,
    Arc<Node>,
) {
    data_node_served(
        rt,
        dir,
        id,
        locals,
        listener,
        tokens,
        limits,
        restart,
        placement,
        engine_memory,
        change_feed,
        None,
    )
}

/// [`data_node_placed`], started with `--memory` as `memory` gives it (#1915).
#[allow(clippy::too_many_arguments)]
fn data_node_served(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    id: &str,
    locals: Vec<(&str, Option<pigeonhole::Pigeonhole>)>,
    listener: std::net::TcpListener,
    tokens: &str,
    limits: crate::serve::config::Limits,
    restart: bool,
    placement: crate::serve::placement::Placement,
    engine_memory: Option<u64>,
    change_feed: Option<u64>,
    memory: Option<crate::serve::memslot::Recipe>,
) -> (
    tokio::sync::oneshot::Sender<()>,
    Vec<pigeonhole::Pigeonhole>,
    Arc<Node>,
) {
    use crate::serve::{Shared, router::Router, service::Metrics, service::Service};
    let node = node_with(dir, id, tokens);
    // A fresh node stands for one that has served for a while: past its start grace, so it
    // grants leases at once (D326). A restarted one grants none for its grace.
    if !restart {
        node.grants.clock().advance(super::lease::grace(TEST_LEASE));
    }
    // `DIR/fenced.json`, as `run` loads it before any partition opens (D317 ticket 6).
    node.load_fences().unwrap();
    node.load_degraded().unwrap();
    let metrics = Arc::new(Metrics::default());
    let service = Service::routing_only(limits, 2, Arc::clone(&metrics), None);
    let backup_dir = dir.join(format!("backups-{id}"));
    std::fs::create_dir_all(&backup_dir).unwrap();
    let backups = crate::serve::backup::Backups::new(Some(&backup_dir), 1).unwrap();
    let mut dbs = Vec::new();
    let mut parts = Vec::new();
    // Each partition's memory as `run` plans it, one shard each.
    let mine: Vec<(String, u64)> = locals.iter().map(|(p, _)| ((*p).to_owned(), 1)).collect();
    let (_, memories) = super::start_budget(
        node.get_map().ok().as_ref(),
        &mine,
        mine.len().max(1),
        0,
        engine_memory,
    )
    .unwrap_or_else(|f| panic!("{}", f.message()));
    for (i, (p, db)) in locals.into_iter().enumerate() {
        let db = db.unwrap_or_else(|| test_partition(dir, p));
        let memory = memories
            .as_ref()
            .map_or_else(|| crate::serve::placement::Memory::defaults(1), |m| m[i]);
        // Without a lease as `run` opens it (D326). A restarted node waits for its peers'
        // grants; a fresh one stands for a node already serving, with a lease for the test.
        let gate = node.new_gate(p);
        node.serve_gate(p, &gate, 1);
        if !restart {
            gate.renew(node.grants.clock().now() + HOUR_NS);
        }
        let part = service.for_partition(
            db.clone(),
            p,
            gate,
            crate::serve::service::PartitionConfig {
                engine_memory: Some(memory),
                ..crate::serve::service::PartitionConfig::new(Arc::clone(&backups))
            },
        );
        // D335: its replica acks from the map, as `run` arms them (PR 2b: the kick, and a
        // fallback this node recorded resumed).
        if let (Some(pp), Ok(map)) = (part.part_opt(), node.get_map()) {
            node.arm_acks(&pp.acks, &map, p, &db);
        }
        parts.push((p.to_owned(), part));
        dbs.push(db);
    }
    let shared = Arc::new(Shared {
        router: Router::cluster(service, Arc::clone(&node), parts).memory_recipe(memory),
        tokens: Tokens::parse(tokens, "tokens").unwrap(),
        limits,
        metrics,
        feed_runtimes: std::sync::OnceLock::new(),
    });
    // Partitions a map gives it while it serves open as `run` has them.
    super::open::attach(
        &node,
        super::open::Server {
            shared: Arc::downgrade(&shared),
            placement: Arc::new(placement),
            backups: Arc::clone(&backups),
            served: pigeonhole::Options::default(),
            shards: 1,
            compaction: 0,
            engine_memory,
            change_feed,
            reserved: None,
            replica_run: REPLICA_RUN
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .find(|(d, _)| d == dir)
                .map_or(256, |(_, n)| *n),
            in_doubt_wal_bytes: 16 << 20,
            // As `run` has it by default: the tests' copies hold as shipped (D335 C1).
            ack_coalesce: Duration::from_micros(crate::serve::config::REPLICA_ACK_COALESCE_US),
        },
    );
    // A restart with a map: the node takes its peers' newer maps, as `run` has it. D329's
    // resolver starts once it serves, as `run` starts it.
    let sync = if restart {
        super::start_sync(&node, node.get_map().map_or(0, |m| m.map_version))
    } else {
        None
    };
    // The decision records' sweep every half second, as other passes run sooner in tests.
    let resolver = super::spanning::start_resolver(
        Arc::downgrade(&shared),
        shared.limits.txn_resolve_delay,
        Duration::from_millis(500),
    );
    let follows = Arc::clone(&node);
    // Its lease rounds, as `run` has them once `start_sync`'s sync is done, where a test
    // asked (#2376): a restarted node's sync starts them itself.
    let rounds = (!restart
        && ROUNDS_AT_START
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|d| d == dir))
    .then(|| Arc::clone(&node));
    let start: Option<Box<dyn FnOnce() + Send>> = Some(Box::new(move || {
        if let Some(sync) = sync {
            sync();
        }
        resolver();
        follows.start_range_follows();
        if let Some(node) = rounds {
            node.renew_leases();
        }
    }));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    // Stopped at the server's stop, before its listener closes, as `run` stops them (D331
    // PR 4b).
    let follows = shared
        .router
        .cluster
        .as_ref()
        .map(|c| Arc::clone(&c.range_follows));
    let connections = crate::serve::listener::Connections::new(64);
    // D335: the node's replication listener, if it starts with one, served until the main
    // one's stop, as `run` serves it (here on the same runtime).
    let replication = {
        let mut ls = REPLICATION_LISTENERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ls.iter()
            .position(|(d, _)| d == dir)
            .map(|i| ls.remove(i).1)
    };
    let (stop_replication, mut replication_stopped) = tokio::sync::watch::channel(false);
    if let Some(l) = replication {
        let app = crate::serve::http::router(Arc::clone(&shared));
        // Its own count, as `run` bounds it.
        let bounds = crate::serve::listener::Bounds {
            connections: Arc::clone(&connections),
            first_byte: Duration::from_secs(5),
        }
        .for_replication();
        rt.spawn(async move {
            l.set_nonblocking(true).unwrap();
            let l = tokio::net::TcpListener::from_std(l).unwrap();
            crate::serve::listener::serve(
                l,
                None,
                app,
                async move {
                    let _ = replication_stopped.wait_for(|s| *s).await;
                },
                Duration::from_millis(100),
                None,
                bounds,
            )
            .await;
        });
    }
    let app = crate::serve::http::router(shared);
    SERVED.lock().unwrap().push((
        listener.local_addr().unwrap().port(),
        Arc::clone(&connections),
    ));
    rt.spawn(async move {
        listener.set_nonblocking(true).unwrap();
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        crate::serve::listener::serve(
            listener,
            None,
            app,
            async {
                let _ = stopped.await;
                let _ = stop_replication.send(true);
                if let Some(follows) = follows {
                    follows.stop_all().await;
                }
            },
            Duration::from_millis(100),
            None,
            crate::serve::listener::Bounds {
                connections,
                first_byte: Duration::from_secs(5),
            },
        )
        .await;
    });
    if let Some(start) = start {
        let _in = rt.enter();
        start();
    }
    (stop, dbs, node)
}

async fn data(port: u16) -> super::proto::data_client::DataClient<tonic::transport::Channel> {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    super::proto::data_client::DataClient::new(channel)
}

fn put_row(row: &str, value: &str) -> super::proto::RowWrites {
    use super::proto::{Put, RowKey, Value, Write, value, write};
    super::proto::RowWrites {
        row: Some(RowKey {
            table: "users".into(),
            row: row.as_bytes().to_vec().into(),
        }),
        writes: vec![Write {
            op: Some(write::Op::Put(Put {
                family: "f".into(),
                qualifier: b"q".to_vec().into(),
                timestamp: None,
                value: Some(Value {
                    kind: Some(value::Kind::Bytes(value.as_bytes().to_vec().into())),
                }),
            })),
        }],
    }
}

async fn get_row(port: u16, row: &str) -> Result<Option<Vec<u8>>, tonic::Status> {
    let reply = data(port)
        .await
        .get(super::proto::GetRequest {
            table: "users".into(),
            row: row.as_bytes().to_vec().into(),
            family: "f".into(),
            qualifier: b"q".to_vec().into(),
            ..Default::default()
        })
        .await?;
    Ok(reply.into_inner().cell.map(|c| c.value.to_vec()))
}

/// The test table `users`: cells in `f`, edges in `out`, 4-dimension vectors in `emb`.
fn users(db: &pigeonhole::Pigeonhole) -> pigeonhole::Table {
    let spec =
        pigeonhole::VectorSpec::new(4, pigeonhole::Element::F32, pigeonhole::Metric::L2).unwrap();
    db.table("users")
        .unwrap()
        .family("f", pigeonhole::Family::default())
        .family("out", pigeonhole::Family::default())
        .family("emb", pigeonhole::Family::vector(spec))
        .create_if_missing()
        .unwrap()
}

/// The code a status carries in its `ErrorDetail`.
fn code(status: &tonic::Status) -> String {
    crate::serve::errors::ApiError::from_status(status).map_or_else(String::new, |e| e.code)
}

#[test]
fn a_cluster_routes_and_forwards_single_key_calls_to_the_partition_that_holds_them() {
    // a serves p1 (users < "m"), b serves p2 (users >= "m"), c serves nothing and routes.
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: Vec<u16> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().port())
        .collect();
    let mut map = the_map(1, &[ports[0], ports[1], ports[2]]);
    map.partitions.retain(|p| p.id != "p3");
    let dirs: Vec<PathBuf> = (0..3).map(|_| test_dir()).collect();
    for dir in &dirs {
        super::write_map(dir, &super::map::canonical_json(&map)).unwrap();
    }
    let mut it = listeners.into_iter();
    let (stop_a, db_a) = data_node(&rt, &dirs[0], "a", Some("p1"), it.next().unwrap());
    let (stop_b, db_b) = data_node(&rt, &dirs[1], "b", Some("p2"), it.next().unwrap());
    let (_stop_c, _) = data_node(&rt, &dirs[2], "c", None, it.next().unwrap());
    let (a, b, c) = (ports[0], ports[1], ports[2]);
    rt.block_on(async {
        // Writes through the router land in their partitions; reads through any node agree.
        for (entry, row, value) in [(c, "alice", "1"), (c, "zed", "2"), (a, "nina", "3")] {
            data(entry)
                .await
                .mutate(super::proto::MutateRequest {
                    replication: 0,
                    writes: Some(put_row(row, value)),
                    durability: 0,
                })
                .await
                .unwrap_or_else(|e| panic!("{row} through {entry}: {e}"));
        }
        for port in [a, b, c] {
            assert_eq!(get_row(port, "alice").await.unwrap(), Some(b"1".to_vec()));
            assert_eq!(get_row(port, "zed").await.unwrap(), Some(b"2".to_vec()));
            assert_eq!(get_row(port, "nina").await.unwrap(), Some(b"3".to_vec()));
        }
        // A batch across partitions is refused before anything is written.
        let e = data(c)
            .await
            .batch(super::proto::BatchRequest {
                replication: 0,
                rows: vec![put_row("bob", "x"), put_row("yan", "y")],
                durability: 0,
            })
            .await
            .unwrap_err();
        assert_eq!(code(&e), "CrossPartition", "{e}");
        assert_eq!(get_row(c, "bob").await.unwrap(), None);
        assert_eq!(get_row(c, "yan").await.unwrap(), None);
        // A batch inside one partition is forwarded whole.
        data(a)
            .await
            .batch(super::proto::BatchRequest {
                replication: 0,
                rows: vec![put_row("xavi", "4"), put_row("yan", "5")],
                durability: 0,
            })
            .await
            .unwrap();
        assert_eq!(get_row(b, "yan").await.unwrap(), Some(b"5".to_vec()));
        // A scan fans out across the partitions (ticket 4a), even from a node with none.
        let pages = scan_pages(
            c,
            super::proto::ScanRequest {
                table: "users".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let keys: Vec<_> = pages
            .iter()
            .flat_map(|p| p.rows.iter().map(|r| r.key.to_vec()))
            .collect();
        assert!(keys.windows(2).all(|w| w[0] < w[1]), "{keys:?}");
        assert!(keys.contains(&b"alice".to_vec()) && keys.contains(&b"zed".to_vec()));
        // A text index's rebuild fans out across the index's partitions (#1722 PR 2c): a
        // table that isn't an index in the map has none.
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{c}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let e = super::proto::text_client::TextClient::new(channel)
            .rebuild(super::proto::TextIndexRequest {
                index: "users".into(),
            })
            .await
            .unwrap_err();
        assert_eq!(code(&e), "TableNotFound", "{e}");
        assert!(e.message().contains("isn't in the cluster map"), "{e}");
    });
    // Each row is in its partition's file, and only there.
    let cell = |db: &pigeonhole::Pigeonhole, row: &str| {
        db.table("users")
            .unwrap()
            .open()
            .unwrap()
            .get(row.as_bytes(), "f", b"q")
            .unwrap()
            .map(|c| c.value().to_vec())
    };
    let (db_a, db_b) = (db_a.unwrap(), db_b.unwrap());
    assert_eq!(cell(&db_a, "alice"), Some(b"1".to_vec()));
    assert_eq!(cell(&db_a, "zed"), None);
    assert_eq!(cell(&db_b, "zed"), Some(b"2".to_vec()));
    assert_eq!(cell(&db_b, "alice"), None);
    // The owner of p2 stops: a read through the router is PartitionUnavailable (retry-safe),
    // and a write refused before it reached the owner is too.
    drop(stop_b);
    rt.block_on(async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let e = get_row(c, "zed").await.unwrap_err();
        assert_eq!(code(&e), "PartitionUnavailable", "{e}");
        let e = data(c)
            .await
            .mutate(super::proto::MutateRequest {
                replication: 0,
                writes: Some(put_row("zoe", "6")),
                durability: 0,
            })
            .await
            .unwrap_err();
        assert_eq!(code(&e), "PartitionUnavailable", "{e}");
        // p1's rows are still served.
        assert_eq!(get_row(c, "alice").await.unwrap(), Some(b"1".to_vec()));
    });
    drop(stop_a);
    let _ = db_a.close();
    let _ = db_b.close();
}

#[test]
fn a_partition_the_map_no_longer_lists_is_wrong_partition_not_internal() {
    // #1896: a fanned-out read's part names its partition from the map it planned with, and
    // a forced map can drop that partition before the part is placed. That's the operator's
    // doing, not a server bug: `WrongPartition` with the map's version, so the caller
    // re-reads the map and routes again.
    let dir = test_dir();
    let node = node(&dir, "a");
    let routes = super::route::Routes::new(&the_map(7, &[1, 2, 3]));
    let parts: crate::serve::router::Parts = Default::default();
    let Err(e) = crate::serve::router::place(&node, &parts, &routes, "p9") else {
        panic!("p9 placed");
    };
    assert_eq!(e.code, "WrongPartition", "{}", e.message);
    assert!(
        e.message.contains("no longer lists partition \"p9\"")
            && e.message.contains("map is version 7"),
        "{}",
        e.message
    );
}

#[test]
fn a_node_whose_map_moved_a_partition_away_answers_wrong_partition_and_the_sender_catches_up() {
    // v1: p1 on a, p2 on b, c routes. v2 moves p2 to a (epoch 2) and reaches a and b only.
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: Vec<u16> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().port())
        .collect();
    let mut v1 = the_map(1, &[ports[0], ports[1], ports[2]]);
    v1.partitions.retain(|p| p.id != "p3");
    let dirs: Vec<PathBuf> = (0..3).map(|_| test_dir()).collect();
    for dir in &dirs {
        super::write_map(dir, &super::map::canonical_json(&v1)).unwrap();
    }
    let mut it = listeners.into_iter();
    let (_stop_a, db_a) = data_node(&rt, &dirs[0], "a", Some("p1"), it.next().unwrap());
    let (_stop_b, db_b) = data_node(&rt, &dirs[1], "b", Some("p2"), it.next().unwrap());
    let (_stop_c, _) = data_node(&rt, &dirs[2], "c", None, it.next().unwrap());
    let (a, b, c) = (ports[0], ports[1], ports[2]);
    let mut v2 = v1.clone();
    v2.map_version = 2;
    for p in &mut v2.partitions {
        if p.id == "p2" {
            p.node = "a".into();
            p.epoch = 2;
        }
    }
    rt.block_on(async {
        for port in [a, b] {
            client(port)
                .await
                .push_map(super::proto::PushMapRequest {
                    map: Some(v2.clone()),
                })
                .await
                .unwrap();
        }
        assert_eq!(version(c).await, 1);
        // c routes "zed" to b by its v1. b's v2 says p2 is a's: WrongPartition, though b
        // still has p2's file open, so b writes nothing. c pulls v2 from b and routes to a,
        // whose v2 gives it p2, which it hasn't open (its files are still b's).
        let e = data(c)
            .await
            .mutate(super::proto::MutateRequest {
                replication: 0,
                writes: Some(put_row("zed", "moved")),
                durability: 0,
            })
            .await
            .unwrap_err();
        assert_eq!(code(&e), "PartitionUnavailable", "{e}");
        assert!(e.message().contains("isn't open here"), "{e}");
        assert_eq!(version(c).await, 2, "c pulled the newer map");
        // A direct call to b is refused the same way: its map moved p2 away.
        let e = get_row(b, "zed").await.unwrap_err();
        assert_eq!(code(&e), "PartitionUnavailable", "{e}");
        // p1 is still served wherever the call enters.
        data(c)
            .await
            .mutate(super::proto::MutateRequest {
                replication: 0,
                writes: Some(put_row("alice", "1")),
                durability: 0,
            })
            .await
            .unwrap();
        assert_eq!(get_row(b, "alice").await.unwrap(), Some(b"1".to_vec()));
    });
    let db_b = db_b.unwrap();
    assert_eq!(
        db_b.table("users")
            .unwrap()
            .open()
            .unwrap()
            .get(b"zed", "f", b"q")
            .unwrap()
            .map(|c| c.value().to_vec()),
        None,
        "the node p2 moved away from wrote nothing"
    );
    let _ = db_b.close();
    let _ = db_a.map(pigeonhole::Pigeonhole::close);
}

/// The cluster model test's random source: splitmix64, seeded and reproducible.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[test]
fn a_seeded_workload_through_random_entry_nodes_answers_as_one_database_does() {
    // D317 §12's model test, single-partition half: every single-key call, every
    // one-partition batch, and every transaction and snapshot (ticket 3) answers as a single
    // database would, whichever node each call enters; every cross-partition batch, and
    // every row outside a session's partition, is refused with nothing written. The oracle
    // is a map.
    let seed: u64 = std::env::var("PHDB_CLUSTER_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64
        });
    eprintln!("cluster model seed: {seed} (PHDB_CLUSTER_SEED={seed} replays it)");
    let mut rng = Rng(seed);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: Vec<u16> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().port())
        .collect();
    let mut map = the_map(1, &[ports[0], ports[1], ports[2]]);
    map.partitions.retain(|p| p.id != "p3");
    let dirs: Vec<PathBuf> = (0..3).map(|_| test_dir()).collect();
    for dir in &dirs {
        super::write_map(dir, &super::map::canonical_json(&map)).unwrap();
    }
    let mut it = listeners.into_iter();
    // Every session counts against the caps until its record expires, as on a single node,
    // and the workload's are all one (anonymous) caller's: room for every one it opens.
    let mut limits = crate::serve::server_tests::limits();
    limits.leases.max_sessions = 1 << 16;
    limits.leases.max_per_token = 1 << 16;
    let node = |dir: &PathBuf, id, local, l| data_node_limits(&rt, dir, id, local, l, "", limits);
    let (_a, db_a) = node(&dirs[0], "a", Some("p1"), it.next().unwrap());
    let (_b, db_b) = node(&dirs[1], "b", Some("p2"), it.next().unwrap());
    let (_c, _) = node(&dirs[2], "c", None, it.next().unwrap());
    // Rows on both sides of the split at "m".
    let rows: Vec<String> = ["a", "f", "k", "lz", "m", "n", "s", "z"]
        .iter()
        .flat_map(|p| (0..3).map(move |i| format!("{p}{i}")))
        .collect();
    let part = |row: &str| {
        if row.as_bytes() < b"m".as_slice() {
            1
        } else {
            2
        }
    };
    let mut model: std::collections::HashMap<String, String> = Default::default();
    let ops = std::env::var("PIGEONHOLE_STRESS_OPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300u64);
    rt.block_on(async {
        let mut clients = Vec::new();
        let mut tx = Vec::new();
        let mut snaps = Vec::new();
        for &port in &ports {
            clients.push(data(port).await);
            tx.push(txns(port).await);
            snaps.push(snapshots(port).await);
        }
        let read_req = |row: &str| super::proto::GetRequest {
            table: "users".into(),
            row: row.as_bytes().to_vec().into(),
            family: "f".into(),
            qualifier: b"q".to_vec().into(),
            ..Default::default()
        };
        let value_of = |r: super::proto::GetResponse| {
            r.cell.map(|c| String::from_utf8(c.value.to_vec()).unwrap())
        };
        for i in 0..ops {
            let entry = rng.below(3) as usize;
            let at = format!("seed {seed}, op {i}, entry node {entry}");
            let kind = rng.below(6);
            if kind == 4 {
                // A transaction, each call through a random node: reads of its partition see
                // its snapshot, a row of the other is CrossPartition, and the commit applies
                // its writes, unless a put to a row it read came between (Conflict).
                let home = rows[rng.below(rows.len() as u64) as usize].clone();
                let id = tx[entry]
                    .begin(super::proto::BeginRequest {
                        durability: 0,
                        route: route_row(&home),
                        spans_partitions: false,
                    })
                    .await
                    .unwrap_or_else(|e| panic!("{at}: begin at {home}: {e}"))
                    .into_inner()
                    .txn_id;
                assert!(id.starts_with(&format!("p{}:", part(&home))), "{at}: {id}");
                let seen = model.clone();
                let (mut read, mut wrote) = (Vec::new(), Vec::new());
                for step in 0..1 + rng.below(4) {
                    let via = rng.below(3) as usize;
                    let row = rows[rng.below(rows.len() as u64) as usize].clone();
                    let mine = part(&row) == part(&home);
                    let at = format!("{at}, step {step} via {via}");
                    if rng.below(2) == 0 && !wrote.contains(&row) {
                        let got = tx[via]
                            .get(super::proto::TxnGetRequest {
                                txn_id: id.clone(),
                                table: "users".into(),
                                row: row.as_bytes().to_vec().into(),
                                family: "f".into(),
                                qualifier: b"q".to_vec().into(),
                            })
                            .await;
                        match got {
                            Ok(r) if mine => {
                                assert_eq!(
                                    value_of(r.into_inner()).as_ref(),
                                    seen.get(&row),
                                    "{at}: txn get {row}"
                                );
                                read.push(row);
                            }
                            Err(e) if !mine => assert_eq!(code(&e), "CrossPartition", "{at}: {e}"),
                            other => panic!("{at}: txn get {row}: {other:?}"),
                        }
                    } else {
                        let reply = tx[via]
                            .write(super::proto::TxnWriteRequest {
                                txn_id: id.clone(),
                                rows: vec![put_row(&row, &format!("t{i}"))],
                            })
                            .await;
                        match reply {
                            Ok(_) if mine => wrote.push(row),
                            Err(e) if !mine => assert_eq!(code(&e), "CrossPartition", "{at}: {e}"),
                            other => panic!("{at}: txn write {row}: {other:?}"),
                        }
                    }
                }
                // Sometimes a put to a row it read comes first; sometimes it aborts.
                let interfere = !read.is_empty() && rng.below(3) == 0;
                if interfere {
                    let row = &read[rng.below(read.len() as u64) as usize];
                    clients[rng.below(3) as usize]
                        .mutate(super::proto::MutateRequest {
                            replication: 0,
                            writes: Some(put_row(row, &format!("x{i}"))),
                            durability: 0,
                        })
                        .await
                        .unwrap_or_else(|e| panic!("{at}: put {row}: {e}"));
                    model.insert(row.clone(), format!("x{i}"));
                }
                let via = rng.below(3) as usize;
                if rng.below(4) == 0 {
                    tx[via]
                        .abort(super::proto::TxnAbortRequest { txn_id: id.clone() })
                        .await
                        .unwrap_or_else(|e| panic!("{at}: abort via {via}: {e}"));
                    continue;
                }
                let reply = tx[via]
                    .commit(super::proto::TxnCommitRequest {
                        replication: 0,
                        txn_id: id.clone(),
                        rows: Vec::new(),
                    })
                    .await;
                // A transaction without writes commits as a consistent read, whatever came
                // between.
                let interfere = interfere && !wrote.is_empty();
                match reply {
                    Ok(_) if !interfere => {
                        for row in wrote {
                            model.insert(row, format!("t{i}"));
                        }
                    }
                    Err(e) if interfere => assert_eq!(code(&e), "Conflict", "{at}: {e}"),
                    other => panic!("{at}: commit via {via} (interfered: {interfere}): {other:?}"),
                }
                continue;
            }
            if kind == 5 {
                // A snapshot opened through one node, read through others after a put: its
                // partition's rows as they were, another partition's CrossPartition.
                let home = rows[rng.below(rows.len() as u64) as usize].clone();
                let id = snaps[entry]
                    .open(super::proto::OpenSnapshotRequest {
                        durable: false,
                        route: route_row(&home),
                    })
                    .await
                    .unwrap_or_else(|e| panic!("{at}: open at {home}: {e}"))
                    .into_inner()
                    .snapshot_id;
                let seen = model.clone();
                let row = &rows[rng.below(rows.len() as u64) as usize];
                clients[rng.below(3) as usize]
                    .mutate(super::proto::MutateRequest {
                        replication: 0,
                        writes: Some(put_row(row, &format!("s{i}"))),
                        durability: 0,
                    })
                    .await
                    .unwrap_or_else(|e| panic!("{at}: put {row}: {e}"));
                model.insert(row.clone(), format!("s{i}"));
                for _ in 0..2 {
                    let via = rng.below(3) as usize;
                    let row = &rows[rng.below(rows.len() as u64) as usize];
                    let mut req = read_req(row);
                    req.snapshot_id = id.clone();
                    match clients[via].get(req).await {
                        Ok(r) if part(row) == part(&home) => assert_eq!(
                            value_of(r.into_inner()).as_ref(),
                            seen.get(row),
                            "{at}: get {row} at the snapshot via {via}"
                        ),
                        Err(e) if part(row) != part(&home) => {
                            assert_eq!(code(&e), "CrossPartition", "{at}: {e}");
                        }
                        other => panic!("{at}: get {row} at the snapshot via {via}: {other:?}"),
                    }
                }
                snaps[rng.below(3) as usize]
                    .release(super::proto::ReleaseSnapshotRequest { snapshot_id: id })
                    .await
                    .unwrap_or_else(|e| panic!("{at}: release: {e}"));
                continue;
            }
            let c = &mut clients[entry];
            match kind {
                0 | 1 => {
                    let row = &rows[rng.below(rows.len() as u64) as usize];
                    let value = format!("v{i}");
                    c.mutate(super::proto::MutateRequest {
                        replication: 0,
                        writes: Some(put_row(row, &value)),
                        durability: 0,
                    })
                    .await
                    .unwrap_or_else(|e| panic!("{at}: put {row}: {e}"));
                    model.insert(row.clone(), value);
                }
                2 => {
                    let row = &rows[rng.below(rows.len() as u64) as usize];
                    let got = c
                        .get(super::proto::GetRequest {
                            table: "users".into(),
                            row: row.as_bytes().to_vec().into(),
                            family: "f".into(),
                            qualifier: b"q".to_vec().into(),
                            ..Default::default()
                        })
                        .await
                        .unwrap_or_else(|e| panic!("{at}: get {row}: {e}"))
                        .into_inner()
                        .cell
                        .map(|c| String::from_utf8(c.value.to_vec()).unwrap());
                    assert_eq!(got.as_ref(), model.get(row), "{at}: get {row}");
                }
                _ => {
                    // A batch of two to four rows: one partition commits whole, two refuse.
                    let n = 2 + rng.below(3) as usize;
                    let picked: Vec<String> = (0..n)
                        .map(|_| rows[rng.below(rows.len() as u64) as usize].clone())
                        .collect();
                    let value = format!("b{i}");
                    let reply = c
                        .batch(super::proto::BatchRequest {
                            replication: 0,
                            rows: picked.iter().map(|r| put_row(r, &value)).collect(),
                            durability: 0,
                        })
                        .await;
                    let one = picked.iter().all(|r| part(r) == part(&picked[0]));
                    match reply {
                        Ok(_) if one => {
                            for r in &picked {
                                model.insert(r.clone(), value.clone());
                            }
                        }
                        Err(e) if !one => {
                            assert_eq!(code(&e), "CrossPartition", "{at}: {e}");
                        }
                        other => panic!("{at}: batch {picked:?}: {other:?}"),
                    }
                }
            }
        }
    });
    // Every row is in its own partition's file only, holding the model's value.
    let read = |db: &pigeonhole::Pigeonhole, row: &str| {
        db.table("users")
            .unwrap()
            .open()
            .unwrap()
            .get(row.as_bytes(), "f", b"q")
            .unwrap()
            .map(|c| String::from_utf8(c.value().to_vec()).unwrap())
    };
    let (db_a, db_b) = (db_a.unwrap(), db_b.unwrap());
    for row in &rows {
        let (home, other) = if part(row) == 1 {
            (&db_a, &db_b)
        } else {
            (&db_b, &db_a)
        };
        assert_eq!(
            read(home, row).as_ref(),
            model.get(row),
            "seed {seed}: {row}"
        );
        assert_eq!(
            read(other, row),
            None,
            "seed {seed}: {row} in the wrong file"
        );
    }
    let _ = db_a.close();
    let _ = db_b.close();
}

/// #1775: a cluster partition opens with the options a single node's database does, for
/// every flag, so the next option `serve` gains can't be left out of a cluster's (WAL
/// preallocation was: a partition's logs grew while its commits waited on them, put p99
/// 4–6 ms at 55K puts/s against 0.25 ms, perf287's g89). Each flag of `phdb` and `phdb serve`
/// is set alone, to each value it takes, and the two options compared whole. Only what's per
/// database differs, set the same on both before comparing: the shard count and compaction
/// threads (the node's totals, split across its partitions) and `--create`.
#[test]
fn a_partition_takes_every_option_a_single_node_does() {
    use clap::{CommandFactory, Parser};
    let cmd = crate::args::Cli::command();
    let serve = cmd.find_subcommand("serve").expect("phdb serve");
    // Flags `phdb serve` doesn't take alone (each needs another with it): the agent memory
    // and embedding front-end's, a replica's and a cluster node's own. None sets an engine
    // option (`served_options` and `single_options` read none of them). A new flag that
    // doesn't parse alone must be added here, once that's checked.
    const ALONE_NOT: &[&str] = &[
        "memory-model",
        "memory-dim",
        "memory-element",
        "memory-normalization",
        "memory-episodic-ttl",
        "memory-calls",
        "embed-url",
        "embed-model",
        "embed-key-env",
        "embed-local",
        "embed-model-dir",
        "embed-offline",
        "embed-timeout-ms",
        "replica-token-file",
        "replica-run",
        "cluster",
        "node-id",
        "cluster-token-file",
        "cluster-ca",
        "cluster-push-timeout-ms",
        "cluster-lease-ms",
        "cluster-failover-after-ms",
        "cluster-failover-max-lag-ms",
        "cluster-replica-ack-timeout-ms",
        // D335 C1: the replica copy's hold, its follower's, never an engine option.
        "cluster-replica-ack-coalesce-us",
        // D335's replication listener: the node's, never an engine option.
        "cluster-replication-listen",
        "balance-window",
        "tls-key",
        "tls-cert",
    ];
    let compare = |argv: &[String]| -> bool {
        let Ok(cli) = crate::args::Cli::try_parse_from(argv) else {
            return false;
        };
        let crate::args::Command::Serve(args) = &cli.command else {
            unreachable!("parsed as serve")
        };
        // The node's totals, as `cluster::serve` splits them for its one partition.
        let shards = args
            .shards
            .unwrap_or_else(crate::serve::placement::default_shards);
        let compaction = args
            .compaction_threads
            .unwrap_or_else(|| crate::serve::placement::default_compaction_threads(shards));
        let share = crate::serve::placement::split(shards, compaction, 1)[0];
        let same = |o: pigeonhole::Options| {
            format!(
                "{:?}",
                o.shards(shards)
                    .default_shards(shards)
                    .compaction_cores(share.compaction)
                    .create_if_missing(args.create)
            )
        };
        let single = same(crate::serve::single_options(&cli, args));
        let part = same(super::partition_options(
            crate::serve::served_options(&cli, args),
            share,
        ));
        assert_eq!(part, single, "{argv:?}: a partition's options differ");
        true
    };
    let base = |extra: &[&str]| -> Vec<String> {
        ["phdb", "serve", "db.phdb"]
            .iter()
            .chain(extra)
            .map(|s| (*s).to_owned())
            .collect()
    };
    assert!(compare(&base(&[])), "no flags");
    let (mut compared, mut unparsed, mut listed) = (0, Vec::new(), Vec::new());
    for arg in cmd.get_arguments().chain(serve.get_arguments()) {
        let Some(long) = arg.get_long() else { continue };
        if arg.is_positional() || ["help", "version"].contains(&long) {
            continue;
        }
        let flag = format!("--{long}");
        let values: Vec<String> = if !arg.get_action().takes_values() {
            vec![]
        } else if !arg.get_possible_values().is_empty() {
            arg.get_possible_values()
                .iter()
                .map(|v| v.get_name().to_owned())
                .collect()
        } else {
            [
                "7",
                "65536",
                "/tmp/phdb-1775",
                "http://127.0.0.1:1",
                "127.0.0.1:1",
                // A duration flag's (D329's `--txn-*`): a number and a unit.
                "30s",
            ]
            .map(str::to_owned)
            .to_vec()
        };
        let parsed = if values.is_empty() {
            compare(&base(&[&flag]))
        } else {
            // Every value that parses, so an enum's each.
            values
                .iter()
                .map(|v| compare(&base(&[&flag, v])))
                .fold(false, |a, b| a | b)
        };
        if parsed {
            compared += 1;
        } else if ALONE_NOT.contains(&long) {
            listed.push(long);
        } else {
            unparsed.push(long);
        }
    }
    let mut stale: Vec<&str> = ALONE_NOT.to_vec();
    stale.retain(|l| !listed.contains(l));
    assert!(
        stale.is_empty(),
        "ALONE_NOT lists {stale:?}, which parse alone or are gone"
    );
    assert!(
        unparsed.is_empty(),
        "{unparsed:?} don't parse alone: give each a value here, or list it in ALONE_NOT once \
         it's checked to set no engine option"
    );
    assert!(compared > 20, "only {compared} flags compared");
}

#[test]
fn a_partition_opens_with_the_servers_shard_poll() {
    // cli692's M1 on #1686: a cluster node's partition takes `--shard-spin` as a single node's
    // database does, so its default runs no poll (D198 amendment 4).
    let dir = test_dir();
    let share = crate::serve::placement::split(2, 1, 1)[0];
    let options = super::partition_options(
        crate::serve::config::ShardSpin::Micros(0).apply(pigeonhole::Options::default()),
        share,
    )
    .create_if_missing(true);
    let db = pigeonhole::Pigeonhole::open(dir.join("p1.phdb"), options).unwrap();
    let t = db
        .table("users")
        .unwrap()
        .family("f", pigeonhole::Family::default())
        .create_if_missing()
        .unwrap();
    for i in 0..200u32 {
        t.mutate(format!("r{i}").as_bytes())
            .put("f", b"q", b"v")
            .commit()
            .unwrap();
    }
    let spin = db
        .internal_metrics()
        .into_iter()
        .find(|(n, _)| *n == "shard_spin_time_nanos")
        .map_or(0, |(_, v)| v);
    assert_eq!(spin, 0, "a partition opened with --shard-spin 0 polled");
    drop(t);
    db.close().unwrap();
}

/// A three-node cluster (a: p1, b: p2, c routes only) whose nodes list `tokens` (empty:
/// none; `tokens_c` for c, if given): its runtime, ports, stops and partitions' files.
struct Three {
    rt: tokio::runtime::Runtime,
    ports: [u16; 3],
    stops: Vec<tokio::sync::oneshot::Sender<()>>,
    dbs: Vec<pigeonhole::Pigeonhole>,
    /// Each node's cluster directory, for the tests' fault seams.
    dirs: Vec<PathBuf>,
}

impl Three {
    fn start(tokens: [&str; 3]) -> Self {
        Self::start_limits(tokens, crate::serve::server_tests::limits())
    }

    /// [`Three::start`] under `limits` (each node's).
    fn start_limits(tokens: [&str; 3], limits: crate::serve::config::Limits) -> Self {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let ports: Vec<u16> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().port())
            .collect();
        let ports = [ports[0], ports[1], ports[2]];
        let mut map = the_map(1, &ports);
        map.partitions.retain(|p| p.id != "p3");
        let mut stops = Vec::new();
        let mut dbs = Vec::new();
        let mut dirs = Vec::new();
        for ((l, (id, local)), tokens) in listeners
            .into_iter()
            .zip([("a", Some("p1")), ("b", Some("p2")), ("c", None)])
            .zip(tokens)
        {
            let dir = test_dir();
            super::write_map(&dir, &super::map::canonical_json(&map)).unwrap();
            // Its lease rounds run, so the writer's duties do (#2376), as `run` has them.
            ROUNDS_AT_START
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(dir.clone());
            let (stop, db) = data_node_limits(&rt, &dir, id, local, l, tokens, limits);
            stops.push(stop);
            dbs.extend(db);
            dirs.push(dir);
        }
        Self {
            rt,
            ports,
            stops,
            dbs,
            dirs,
        }
    }
}

#[test]
fn a_cut_off_entry_cuts_only_its_own_clusters_dials() {
    // #2095: a test that ends or panics with a node still cut leaves its entry; a later
    // test's node that binds the same port mustn't be cut by it. The address matches only a
    // dial from the cut node's own cluster; the node itself is cut whatever it dials.
    let (mine, peer, other) = (test_dir(), test_dir(), test_dir());
    let at = "127.0.0.1:1";
    super::cut_node(&mine, at, &[mine.clone(), peer.clone()], true);
    assert!(
        super::cut_off(&mine, "127.0.0.1:2"),
        "the cut node's own dials"
    );
    assert!(super::cut_off(&peer, at), "its peer's dial of it");
    assert!(
        !super::cut_off(&other, at),
        "another cluster's dial of the same address"
    );
    // On receive (#2259): the cut node and its peer are apart whichever of them sent.
    assert!(super::cut_apart(&mine, "127.0.0.1:2") && super::cut_apart(&peer, at));
    assert!(!super::cut_apart(&other, at));
    super::cut_node(&mine, at, &[mine.clone(), peer.clone()], false);
    assert!(!super::cut_off(&peer, at), "joined again");
    // A one-way cut is the dialing side's alone: it refuses nothing on receive.
    let one_way = (mine.clone(), at.to_owned());
    super::CUT_BETWEEN.lock().unwrap().push(one_way.clone());
    assert!(super::cut_off(&mine, at) && !super::cut_apart(&mine, at));
    super::CUT_BETWEEN.lock().unwrap().retain(|c| *c != one_way);
}

impl Drop for Three {
    fn drop(&mut self) {
        self.stops.clear();
        for db in self.dbs.drain(..) {
            let _ = db.close();
        }
    }
}

/// `m` with the bearer `token`, if any.
fn with<T>(m: T, token: Option<&str>) -> tonic::Request<T> {
    let mut r = tonic::Request::new(m);
    if let Some(t) = token {
        r.metadata_mut()
            .insert("authorization", format!("Bearer {t}").parse().unwrap());
    }
    r
}

async fn txns(
    port: u16,
) -> super::proto::transactions_client::TransactionsClient<tonic::transport::Channel> {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    super::proto::transactions_client::TransactionsClient::new(channel)
}

async fn snapshots(
    port: u16,
) -> super::proto::snapshots_client::SnapshotsClient<tonic::transport::Channel> {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    super::proto::snapshots_client::SnapshotsClient::new(channel)
}

fn route_row(row: &str) -> Option<super::proto::RoutingKey> {
    Some(super::proto::RoutingKey {
        key: Some(super::proto::routing_key::Key::Row(super::proto::RowKey {
            table: "users".into(),
            row: row.as_bytes().to_vec().into(),
        })),
    })
}

async fn begin(port: u16, row: &str, token: Option<&str>) -> Result<String, tonic::Status> {
    let r = super::proto::BeginRequest {
        durability: 0,
        route: route_row(row),
        spans_partitions: false,
    };
    Ok(txns(port)
        .await
        .begin(with(r, token))
        .await?
        .into_inner()
        .txn_id)
}

async fn txn_write(
    port: u16,
    id: &str,
    rows: Vec<super::proto::RowWrites>,
    token: Option<&str>,
) -> Result<(), tonic::Status> {
    let r = super::proto::TxnWriteRequest {
        txn_id: id.into(),
        rows,
    };
    txns(port).await.write(with(r, token)).await.map(drop)
}

async fn commit(port: u16, id: &str, token: Option<&str>) -> Result<u64, tonic::Status> {
    let r = super::proto::TxnCommitRequest {
        replication: 0,
        txn_id: id.into(),
        rows: Vec::new(),
    };
    let reply = txns(port).await.commit(with(r, token)).await?.into_inner();
    Ok(reply.commit.map_or(0, |c| c.seqno))
}

async fn txn_get(port: u16, id: &str, row: &str) -> Result<Option<Vec<u8>>, tonic::Status> {
    let r = super::proto::TxnGetRequest {
        txn_id: id.into(),
        table: "users".into(),
        row: row.as_bytes().to_vec().into(),
        family: "f".into(),
        qualifier: b"q".to_vec().into(),
    };
    let reply = txns(port).await.get(r).await?.into_inner();
    Ok(reply.cell.map(|c| c.value.to_vec()))
}

async fn get_at(port: u16, row: &str, snapshot: &str) -> Result<Option<Vec<u8>>, tonic::Status> {
    let reply = data(port)
        .await
        .get(super::proto::GetRequest {
            table: "users".into(),
            row: row.as_bytes().to_vec().into(),
            family: "f".into(),
            qualifier: b"q".to_vec().into(),
            snapshot_id: snapshot.into(),
            ..Default::default()
        })
        .await?;
    Ok(reply.into_inner().cell.map(|c| c.value.to_vec()))
}

#[test]
fn status_reports_each_partitions_load_and_a_read_only_partitions_sampled_cpu() {
    // D332 (simp724's S5 and M1 on #2063): Status fills `load_*`. Writes to p1 count as its
    // shards' busy time; ReadRows of p2, which never run on a shard, count from their
    // sampled CPU on the read pools, where their work runs.
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_stops, ports, _dbs) = three_nodes(&rt);
    let (a, b) = (ports[0], ports[1]);
    let row_of = async |port: u16, p: &str| {
        client(port)
            .await
            .status(StatusRequest::default())
            .await
            .unwrap()
            .into_inner()
            .partitions
            .into_iter()
            .find(|lp| lp.id == p)
            .unwrap()
    };
    rt.block_on(async {
        put(a, "hank", "v").await;
        // The first reading of each partition's interval.
        assert_eq!(row_of(a, "p1").await.load, 0.0);
        assert_eq!(row_of(b, "p2").await.load, 0.0);
        for i in 0..300 {
            put(a, &format!("a{i:03}"), "v").await;
        }
        let mut c = data(b).await;
        for _ in 0..(16 * 100) {
            c.read_row(super::proto::ReadRowRequest {
                table: "users".into(),
                row: b"hank".to_vec().into(),
                ..Default::default()
            })
            .await
            .unwrap();
        }
        eventually("p1's and p2's loads", async || {
            let (p1, p2) = (row_of(a, "p1").await, row_of(b, "p2").await);
            p1.load_cpu > 0.0
                && p2.load_cpu > 0.0
                && p1.load == p1.load_cpu.max(p1.load_device)
                && p2.load == p2.load_cpu.max(p2.load_device)
        })
        .await;
    });
}

async fn put(port: u16, row: &str, value: &str) {
    data(port)
        .await
        .mutate(super::proto::MutateRequest {
            replication: 0,
            writes: Some(put_row(row, value)),
            durability: 0,
        })
        .await
        .unwrap_or_else(|e| panic!("put {row} through {port}: {e}"));
}

#[test]
fn a_transaction_lives_on_its_partitions_node_and_any_node_serves_its_calls() {
    // a serves p1 (users < "m"), b serves p2 (users >= "m"), c only routes.
    let t = Three::start(["", "", ""]);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        // `route` is required on a cluster.
        let e = txns(c)
            .await
            .begin(super::proto::BeginRequest::default())
            .await
            .unwrap_err();
        assert_eq!(code(&e), "InvalidArgument", "{e}");
        // Begun through c by a row of p2: the id names p2, and any node serves its calls.
        let id = begin(c, "zed", None).await.unwrap();
        assert!(id.starts_with("p2:"), "{id}");
        txn_write(a, &id, vec![put_row("yan", "1")], None)
            .await
            .unwrap();
        // A row of another partition is refused, before anything is buffered or written.
        let e = txn_write(
            c,
            &id,
            vec![put_row("yo", "2"), put_row("alice", "2")],
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(code(&e), "CrossPartition", "{e}");
        assert!(
            e.message().contains("p1") && e.message().contains("p2"),
            "{e}"
        );
        let e = txn_get(b, &id, "alice").await.unwrap_err();
        assert_eq!(code(&e), "CrossPartition", "{e}");
        let first = commit(b, &id, None).await.unwrap();
        assert_eq!(get_row(c, "yan").await.unwrap(), Some(b"1".to_vec()));
        assert_eq!(get_row(c, "yo").await.unwrap(), None);
        assert_eq!(get_row(c, "alice").await.unwrap(), None);
        // A Commit sent again, through another node, answers the first outcome (B1).
        assert_eq!(commit(a, &id, None).await.unwrap(), first);
        // A conflicting pair through different nodes: the second to commit is refused.
        put(c, "zed", "0").await;
        let (t1, t2) = (
            begin(a, "zed", None).await.unwrap(),
            begin(b, "zz", None).await.unwrap(),
        );
        for (entry, id) in [(a, &t1), (c, &t2)] {
            assert_eq!(
                txn_get(entry, id, "zed").await.unwrap(),
                Some(b"0".to_vec())
            );
            txn_write(entry, id, vec![put_row("zed", id)], None)
                .await
                .unwrap();
        }
        commit(c, &t1, None).await.unwrap();
        let e = commit(a, &t2, None).await.unwrap_err();
        assert_eq!(code(&e), "Conflict", "{e}");
        assert_eq!(get_row(b, "zed").await.unwrap(), Some(t1.into_bytes()));
        // An id in a single node's form, or of a partition the map doesn't list: NotFound.
        for bad in [
            "0123456789abcdef0123456789abcdef",
            "p9:0123456789abcdef0123456789abcdef",
        ] {
            let e = commit(c, bad, None).await.unwrap_err();
            assert_eq!(code(&e), "NotFound", "{bad}: {e}");
        }
    });
}

#[test]
fn a_snapshot_reads_its_own_partition_through_any_node() {
    let t = Three::start(["", "", ""]);
    let [a, b, c] = t.ports;
    t.rt.block_on(async {
        put(a, "zed", "1").await;
        put(a, "alice", "1").await;
        let id = snapshots(c)
            .await
            .open(super::proto::OpenSnapshotRequest {
                durable: false,
                route: Some(super::proto::RoutingKey {
                    key: Some(super::proto::routing_key::Key::Partition("p2".into())),
                }),
            })
            .await
            .unwrap()
            .into_inner()
            .snapshot_id;
        assert!(id.starts_with("p2:"), "{id}");
        put(c, "zed", "2").await;
        for entry in [a, b, c] {
            assert_eq!(
                get_at(entry, "zed", &id).await.unwrap(),
                Some(b"1".to_vec())
            );
        }
        // Another partition's row, a multi-get or a scan that reaches one: CrossPartition.
        let e = get_at(a, "alice", &id).await.unwrap_err();
        assert_eq!(code(&e), "CrossPartition", "{e}");
        let at = Some(super::proto::Selection {
            snapshot_id: id.clone(),
            ..Default::default()
        });
        let e = data(c)
            .await
            .scan(super::proto::ScanRequest {
                table: "users".into(),
                selection: at.clone(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(code(&e), "CrossPartition", "{e}");
        let e = data(c)
            .await
            .multi_get(super::proto::MultiGetRequest {
                table: "users".into(),
                keys: vec![b"zed".to_vec().into(), b"alice".to_vec().into()],
                selection: at.clone(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(code(&e), "CrossPartition", "{e}");
        // Within it, they read the snapshot through any node: a multi-get forwarded as a
        // single-key call is, a scan streamed from the snapshot's partition alone.
        let reply = data(a)
            .await
            .multi_get(super::proto::MultiGetRequest {
                table: "users".into(),
                keys: vec![b"zed".to_vec().into()],
                selection: at.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let values = |rows: &[super::proto::Row]| -> Vec<(Vec<u8>, Vec<u8>)> {
            rows.iter()
                .flat_map(|r| r.cells.iter().map(|c| (r.key.to_vec(), c.value.to_vec())))
                .collect()
        };
        assert_eq!(values(&reply.rows), [(b"zed".to_vec(), b"1".to_vec())]);
        // A scan at the snapshot, here (b: pinned for the stream) and forwarded (a, c).
        for entry in [a, b, c] {
            let mut pages = data(entry)
                .await
                .scan(super::proto::ScanRequest {
                    table: "users".into(),
                    range: Some(super::proto::KeyRange {
                        range: Some(super::proto::key_range::Range::Prefix(b"z".to_vec().into())),
                    }),
                    selection: at.clone(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            let mut got = Vec::new();
            while let Some(page) = pages.message().await.unwrap() {
                got.extend(values(&page.rows));
            }
            assert_eq!(got, [(b"zed".to_vec(), b"1".to_vec())], "via {entry}");
        }
        // Released through another node: gone everywhere.
        snapshots(b)
            .await
            .release(super::proto::ReleaseSnapshotRequest {
                snapshot_id: id.clone(),
            })
            .await
            .unwrap();
        let e = get_at(c, "zed", &id).await.unwrap_err();
        assert_eq!(code(&e), "NotFound", "{e}");
    });
}

#[test]
fn a_session_is_its_tokens_on_every_node() {
    // a and c list every token; b, p2's node, doesn't list t0ken-c, and lists t0ken-d as
    // read where the others list it as write.
    let all = format!(
        "write t0ken-a\nwrite t0ken-b\nwrite t0ken-c\nwrite t0ken-d\ncluster {NODE_TOKEN}\n"
    );
    let b_tokens = format!("write t0ken-a\nwrite t0ken-b\nread t0ken-d\ncluster {NODE_TOKEN}\n");
    let t = Three::start([&all, &b_tokens, &all]);
    let [a, _, c] = t.ports;
    t.rt.block_on(async {
        let id = begin(a, "zed", Some("t0ken-a")).await.unwrap();
        // Another token's session, through another node: as on a single node, not found.
        let e = txn_write(c, &id, vec![put_row("yan", "1")], Some("t0ken-b"))
            .await
            .unwrap_err();
        assert_eq!(code(&e), "NotFound", "{e}");
        // Its own token, through any node.
        txn_write(c, &id, vec![put_row("yan", "1")], Some("t0ken-a"))
            .await
            .unwrap();
        commit(c, &id, Some("t0ken-a")).await.unwrap();
        // A token the partition's node doesn't list: refused there, and the digest isn't
        // in the message.
        let e = begin(c, "zed", Some("t0ken-c")).await.unwrap_err();
        assert_eq!(code(&e), "PermissionDenied", "{e}");
        let digest: String = <sha2::Sha256 as sha2::Digest>::digest(b"t0ken-c")
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert!(!e.message().contains(&digest[..16]), "{e}");
        // On p1, whose node lists it, it's served.
        begin(c, "alice", Some("t0ken-c")).await.unwrap();
        // The partition's node decides the scope by its own entry (cli692's R1 on #1702):
        // t0ken-d writes to p1, and is refused writing to p2.
        let write = |row: &str| super::proto::MutateRequest {
            replication: 0,
            writes: Some(put_row(row, "d")),
            durability: 0,
        };
        data(c)
            .await
            .mutate(with(write("alice"), Some("t0ken-d")))
            .await
            .unwrap();
        let e = data(c)
            .await
            .mutate(with(write("zed"), Some("t0ken-d")))
            .await
            .unwrap_err();
        assert_eq!(code(&e), "PermissionDenied", "{e}");
    });
}

// ---- D317 ticket 4a: fan-out scans and multi-gets ----

/// The three-way map: `users` split at "g" and "m" over p1 (a), p2 (b) and p3 (c).
fn three_way(ports: &[u16; 3]) -> ClusterMap {
    let mut m = the_map(1, ports);
    m.tables[0].splits = vec![text("g"), text("m")];
    m.tables[0].partitions = vec!["p1".into(), "p2".into(), "p3".into()];
    m
}

/// Three data nodes over [`three_way`], each serving its partition; their stop handles,
/// ports and partition databases.
fn three_nodes(
    rt: &tokio::runtime::Runtime,
) -> (
    Vec<tokio::sync::oneshot::Sender<()>>,
    Vec<u16>,
    Vec<pigeonhole::Pigeonhole>,
) {
    three_nodes_within(rt, 256 << 20)
}

/// [`three_nodes`] with `inflight` bytes of in-flight budget on each node.
fn three_nodes_within(
    rt: &tokio::runtime::Runtime,
    inflight: usize,
) -> (
    Vec<tokio::sync::oneshot::Sender<()>>,
    Vec<u16>,
    Vec<pigeonhole::Pigeonhole>,
) {
    three_nodes_held(rt, inflight, false)
}

/// [`three_nodes_within`], with each node's fanned-out scans held after each partition's
/// page until the partition's next page has taken its share (`hold`, #1753's seam).
fn three_nodes_held(
    rt: &tokio::runtime::Runtime,
    inflight: usize,
    hold: bool,
) -> (
    Vec<tokio::sync::oneshot::Sender<()>>,
    Vec<u16>,
    Vec<pigeonhole::Pigeonhole>,
) {
    three_nodes_at(
        rt,
        inflight,
        hold,
        &[test_dir(), test_dir(), test_dir()],
        None,
    )
}

/// [`three_nodes`] in `dirs`, a's, b's and c's, for a test that arms a seam keyed by a
/// node's directory.
fn three_nodes_in(
    rt: &tokio::runtime::Runtime,
    dirs: &[PathBuf; 3],
) -> (
    Vec<tokio::sync::oneshot::Sender<()>>,
    Vec<u16>,
    Vec<pigeonhole::Pigeonhole>,
) {
    three_nodes_at(rt, 256 << 20, false, dirs, None)
}

fn three_nodes_at(
    rt: &tokio::runtime::Runtime,
    inflight: usize,
    hold: bool,
    dirs: &[PathBuf; 3],
    // The nodes' request timeout, if not the test default's (5 s).
    request_timeout: Option<Duration>,
) -> (
    Vec<tokio::sync::oneshot::Sender<()>>,
    Vec<u16>,
    Vec<pigeonhole::Pigeonhole>,
) {
    three_nodes_on([rt, rt, rt], inflight, hold, dirs, request_timeout)
}

/// [`three_nodes_at`] with a's, b's and c's nodes on `rts`: a node on a runtime of its own
/// can be stopped as a process is, its tasks and connections ending with the runtime.
fn three_nodes_on(
    rts: [&tokio::runtime::Runtime; 3],
    inflight: usize,
    hold: bool,
    dirs: &[PathBuf; 3],
    // The nodes' request timeout, if not the test default's (5 s).
    request_timeout: Option<Duration>,
) -> (
    Vec<tokio::sync::oneshot::Sender<()>>,
    Vec<u16>,
    Vec<pigeonhole::Pigeonhole>,
) {
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: Vec<u16> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().port())
        .collect();
    let map = three_way(&[ports[0], ports[1], ports[2]]);
    let mut stops = Vec::new();
    let mut dbs = Vec::new();
    for ((((l, id), p), dir), rt) in listeners
        .into_iter()
        .zip(["a", "b", "c"])
        .zip(["p1", "p2", "p3"])
        .zip(dirs)
        .zip(rts)
    {
        super::write_map(dir, &super::map::canonical_json(&map)).unwrap();
        // Room for the stalled-stream test's scans: each holds a slot on its entry node and
        // one on the partition's.
        let limits = crate::serve::config::Limits {
            max_scans: 64,
            inflight_bytes: inflight,
            // Longer than the stalled-stream test's bound, so a stall can't clear itself by
            // idling out.
            stream_idle: Duration::from_secs(30),
            hold_after_part_page: hold,
            ..crate::serve::server_tests::limits()
        };
        let limits = crate::serve::config::Limits {
            request_timeout: request_timeout.unwrap_or(limits.request_timeout),
            ..limits
        };
        let (stop, db) = data_node_with(rt, dir, id, Some(p), l, limits);
        stops.push(stop);
        dbs.push(db.unwrap());
    }
    (stops, ports, dbs)
}

/// A row's cells as a test compares them: qualifier and value, in the API's order.
type Cells = Vec<(Vec<u8>, Vec<u8>)>;

/// A multi-get page as a test compares it: its rows, and its `bytes`.
type Page = (Vec<(Vec<u8>, Cells)>, u64);

/// Rows (`key`, cells) from a reply's rows, a row a page cut joined with its rest.
fn joined(rows: impl IntoIterator<Item = super::proto::Row>) -> Vec<(Vec<u8>, Cells)> {
    let mut out: Vec<(Vec<u8>, Cells)> = Vec::new();
    for r in rows {
        let cells: Cells = r
            .cells
            .iter()
            .map(|c| (c.qualifier.to_vec(), c.value.to_vec()))
            .collect();
        match out.last_mut() {
            Some((k, have)) if *k == r.key[..] => have.extend(cells),
            _ => out.push((r.key.to_vec(), cells)),
        }
    }
    out
}

/// A library row as a test compares it.
fn lib_row(row: &pigeonhole::Row) -> (Vec<u8>, Cells) {
    (
        row.key().to_vec(),
        row.view()
            .iter()
            .map(|e| (e.qualifier.to_vec(), e.cell.value().to_vec()))
            .collect(),
    )
}

/// `row`'s writes: `n` cells `q0`.. with values of the given lengths.
fn cells_row(row: &[u8], values: &[usize], tag: u64) -> super::proto::RowWrites {
    use super::proto::{Put, RowKey, Value, Write, value, write};
    super::proto::RowWrites {
        row: Some(RowKey {
            table: "users".into(),
            row: row.to_vec().into(),
        }),
        writes: values
            .iter()
            .enumerate()
            .map(|(i, len)| Write {
                op: Some(write::Op::Put(Put {
                    family: "f".into(),
                    qualifier: format!("q{i}").into_bytes().into(),
                    timestamp: None,
                    value: Some(Value {
                        kind: Some(value::Kind::Bytes(
                            format!("{tag}:{}", "v".repeat(*len)).into_bytes().into(),
                        )),
                    }),
                })),
            })
            .collect(),
    }
}

/// A scan's pages from `port`, all of them.
async fn scan_pages(
    port: u16,
    r: super::proto::ScanRequest,
) -> Result<Vec<super::proto::ScanPage>, tonic::Status> {
    let mut stream = data(port).await.scan(r).await?.into_inner();
    let mut pages = Vec::new();
    while let Some(p) = stream.message().await? {
        pages.push(p);
    }
    Ok(pages)
}

#[test]
fn fanned_out_scans_and_multi_gets_answer_as_one_database_does() {
    let seed: u64 = std::env::var("PHDB_CLUSTER_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64
        });
    eprintln!("cluster fan-out seed: {seed} (PHDB_CLUSTER_SEED={seed} replays it)");
    fan_out_model(seed);
}

/// Seeds that failed once, run every time.
#[test]
fn fanned_out_reads_at_seeds_that_failed() {
    // #1698's multi-get page that used its whole budget at a partition's end, with only
    // keys that have no cells left after it: a `next` where a single node gives none.
    fan_out_model(1794362533986056000);
}

#[test]
fn fanned_out_reads_with_no_spare_budget_answer_as_one_database_does() {
    // #1715: with no spare budget a multi-get reads no partition ahead, and its pages must
    // still be a single node's, exactly. Each node's budget is below twice the smallest
    // page budget drawn, so a read ahead (a page's share beside the request's own holding
    // of one) can never be taken: every multi-get here reads its partitions one by one.
    let seed: u64 = std::env::var("PHDB_CLUSTER_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64
        });
    eprintln!(
        "cluster fan-out seed, no spare budget: {seed} (PHDB_CLUSTER_SEED={seed} replays it)"
    );
    fan_out_model_within(seed, 2199, &[1100, 1500, 2000]);
}

/// #1753: a fanned-out scan of a partition served on its entry node, with a budget too
/// small for two of its pages, finishes. The entry's page used to take a share of its own
/// after the partition's page gave its share back; held there (the seam) until the
/// partition's next page took the bytes, the entry's page waited for them until the request
/// timed out, since only the entry could take that next page. Now the entry's page keeps
/// the partition's share.
#[test]
fn a_scan_of_a_partition_on_its_entry_node_charges_each_page_once() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_stops, ports, _dbs) = three_nodes_held(&rt, 2199, true);
    // 12 rows of about 420 bytes in p1 (keys below "g"), which the first node serves: pages
    // of 1500 bytes hold 3 rows, and two pages don't fit in 2199 bytes.
    let keys: Vec<Vec<u8>> = (0..12).map(|i| format!("a{i:02}").into_bytes()).collect();
    rt.block_on(async {
        for (i, key) in keys.iter().enumerate() {
            data(ports[0])
                .await
                .mutate(super::proto::MutateRequest {
                    replication: 0,
                    writes: Some(cells_row(key, &[400], i as u64)),
                    durability: 0,
                })
                .await
                .unwrap();
        }
        use super::proto::{KeyRange, ScanRequest, key_range::Range};
        let started = std::time::Instant::now();
        let pages = scan_pages(
            ports[0],
            ScanRequest {
                table: "users".into(),
                range: Some(KeyRange {
                    range: Some(Range::Prefix(b"a".to_vec().into())),
                }),
                page_bytes: 1500,
                ..Default::default()
            },
        )
        .await
        .unwrap_or_else(|e| panic!("after {:?}: {e}", started.elapsed()));
        assert!(pages.len() >= 3, "{} pages", pages.len());
        assert!(
            pages
                .iter()
                .all(|p| p.bytes > 2199 / 2 || p.next.is_empty())
        );
        let got: Vec<Vec<u8>> = pages
            .iter()
            .flat_map(|p| p.rows.iter().map(|r| r.key.to_vec()))
            .collect();
        assert_eq!(got, keys);
    });
}

/// D317 §12's model test, fan-out half (ticket 4a), against one database holding every
/// row: scans over every kind of range, with row limits and byte budgets, resumed from
/// every page's `next` through another entry node; multi-gets of random key sets, page by
/// page, which must match the single database's pages exactly (the budget's merge across
/// partitions, simp724's S1 and M1).
fn fan_out_model(seed: u64) {
    fan_out_model_within(seed, 256 << 20, &[300, 450, 700, 1500, 0]);
}

/// [`fan_out_model`] with `inflight` bytes of in-flight budget on each node, and its reads'
/// `page_bytes` drawn from `budgets` (0: the default page).
fn fan_out_model_within(seed: u64, inflight: usize, budgets: &[u64]) {
    let mut rng = Rng(seed);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_stops, ports, dbs) = three_nodes_within(&rt, inflight);
    let oracle_dir = test_dir();
    let oracle = pigeonhole::Pigeonhole::open(
        oracle_dir.join("oracle.phdb"),
        pigeonhole::Options::default().create_if_missing(true),
    )
    .unwrap();
    let t = oracle
        .table("users")
        .unwrap()
        .family("f", pigeonhole::Family::default())
        .create_if_missing()
        .unwrap();
    // Rows on every side of both splits, the split keys themselves among them.
    let mut keys: Vec<Vec<u8>> = ["a", "c", "f", "g", "g0", "k", "lz", "m", "m0", "s", "z"]
        .iter()
        .flat_map(|p| (0..3).map(move |i| format!("{p}{i}").into_bytes()))
        .collect();
    keys.extend([b"g".to_vec(), b"m".to_vec(), b"".to_vec()]);
    keys.sort();
    keys.dedup();
    rt.block_on(async {
        for (i, key) in keys.iter().enumerate() {
            let values: Vec<usize> = (0..1 + rng.below(4))
                .map(|_| 1 + rng.below(120) as usize)
                .collect();
            let w = cells_row(key, &values, i as u64);
            let entry = ports[rng.below(3) as usize];
            data(entry)
                .await
                .mutate(super::proto::MutateRequest {
                    replication: 0,
                    writes: Some(w.clone()),
                    durability: 0,
                })
                .await
                .unwrap_or_else(|e| panic!("seed {seed}: put {key:?}: {e}"));
            let mut m = t.mutate(key);
            for (q, len) in values.iter().enumerate() {
                m = m.put(
                    "f",
                    format!("q{q}").as_bytes(),
                    format!("{i}:{}", "v".repeat(*len)).as_bytes(),
                );
            }
            m.commit().unwrap();
        }
    });
    let pick = |rng: &mut Rng| keys[rng.below(keys.len() as u64) as usize].clone();

    rt.block_on(async {
        // Scans.
        for trial in 0..60 {
            use super::proto::{Bound, Bounds, KeyRange, ScanRequest, key_range::Range};
            use std::ops::Bound as B;
            let at = format!("seed {seed}, scan {trial}");
            let (range, lo, hi): (Option<KeyRange>, B<Vec<u8>>, B<Vec<u8>>) = match rng.below(3) {
                0 => (None, B::Unbounded, B::Unbounded),
                1 => {
                    let p: &[u8] =
                        [&b""[..], b"f", b"g", b"l", b"m", b"z", b"q"][rng.below(7) as usize];
                    (
                        Some(KeyRange {
                            range: Some(Range::Prefix(p.to_vec().into())),
                        }),
                        B::Included(p.to_vec()),
                        B::Excluded(p.to_vec()),
                    )
                }
                _ => {
                    let (mut a, mut b) = (pick(&mut rng), pick(&mut rng));
                    if a > b {
                        std::mem::swap(&mut a, &mut b);
                    }
                    let (ai, bi) = (rng.below(2) == 0, rng.below(2) == 0);
                    (
                        Some(KeyRange {
                            range: Some(Range::Bounds(Bounds {
                                start: Some(Bound {
                                    key: a.clone().into(),
                                    inclusive: ai,
                                }),
                                end: Some(Bound {
                                    key: b.clone().into(),
                                    inclusive: bi,
                                }),
                            })),
                        }),
                        if ai { B::Included(a) } else { B::Excluded(a) },
                        if bi { B::Included(b) } else { B::Excluded(b) },
                    )
                }
            };
            let page_bytes = budgets[rng.below(budgets.len() as u64) as usize];
            let limit = [0u64, 0, 1, 3, 5, 9, 20][rng.below(7) as usize];
            // The oracle's rows.
            let scan = match (&range, &lo) {
                (
                    Some(KeyRange {
                        range: Some(Range::Prefix(p)),
                    }),
                    _,
                ) => t.scan_prefix(p),
                _ => t.scan_bounds(
                    match &lo {
                        B::Included(k) => B::Included(&k[..]),
                        B::Excluded(k) => B::Excluded(&k[..]),
                        B::Unbounded => B::Unbounded,
                    },
                    match &hi {
                        B::Included(k) => B::Included(&k[..]),
                        B::Excluded(k) => B::Excluded(&k[..]),
                        B::Unbounded => B::Unbounded,
                    },
                ),
            };
            let scan = if limit > 0 { scan.limit(limit) } else { scan };
            let want: Vec<(Vec<u8>, Cells)> =
                scan.iter().unwrap().map(|r| lib_row(&r.unwrap())).collect();
            let req = |after: Vec<u8>| ScanRequest {
                table: "users".into(),
                range: range.clone(),
                limit,
                page_bytes,
                after: after.into(),
                ..Default::default()
            };
            // The whole stream from one entry node.
            let entry = ports[rng.below(3) as usize];
            let pages = scan_pages(entry, req(Vec::new()))
                .await
                .unwrap_or_else(|e| panic!("{at}: {e}"));
            let last = pages.last().unwrap_or_else(|| panic!("{at}: no pages"));
            assert!(
                last.next.is_empty(),
                "{at}: the stream ended with a position"
            );
            // An empty `next` means only the scan's end, never a partition's (simp724's M1).
            for (i, p) in pages[..pages.len() - 1].iter().enumerate() {
                assert!(
                    !p.next.is_empty(),
                    "{at}: page {i} of {} says the scan ended",
                    pages.len()
                );
            }
            for p in &pages {
                assert!(
                    page_bytes == 0 || p.bytes <= page_bytes,
                    "{at}: page over budget"
                );
            }
            assert_eq!(
                joined(pages.iter().flat_map(|p| p.rows.clone())),
                want,
                "{at}: range {range:?}, limit {limit}, page_bytes {page_bytes}"
            );
            // Without a limit, a resume from every page's `next`, through another node,
            // reads exactly the rest (simp724's M1).
            if limit == 0 {
                for (i, p) in pages.iter().enumerate() {
                    if p.next.is_empty() {
                        continue;
                    }
                    let other = ports[rng.below(3) as usize];
                    let rest = scan_pages(other, req(p.next.to_vec()))
                        .await
                        .unwrap_or_else(|e| panic!("{at}: resume after page {i}: {e}"));
                    let mut from_here: Vec<_> =
                        pages[..=i].iter().flat_map(|p| p.rows.clone()).collect();
                    from_here.extend(rest.iter().flat_map(|p| p.rows.clone()));
                    assert_eq!(joined(from_here), want, "{at}: resumed after page {i}");
                }
            }
        }
        // A limit that ends exactly at a partition's end (simp724's N2): the scan ends there,
        // with an empty `next`, from every entry node and at every budget.
        let in_p1 = keys
            .iter()
            .filter(|k| k.as_slice() < b"g".as_slice())
            .count() as u64;
        for &port in &ports {
            for page_bytes in [budgets[0], budgets[budgets.len() - 1]] {
                let pages = scan_pages(
                    port,
                    super::proto::ScanRequest {
                        table: "users".into(),
                        limit: in_p1,
                        page_bytes,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
                let got = joined(pages.iter().flat_map(|p| p.rows.clone()));
                assert_eq!(got.len() as u64, in_p1, "seed {seed}: limit {in_p1}");
                assert!(got.iter().all(|(k, _)| k.as_slice() < b"g".as_slice()));
                assert!(
                    pages.last().unwrap().next.is_empty(),
                    "seed {seed}: limit at the boundary"
                );
            }
        }
        // Multi-gets: the single database's pages, exactly.
        for trial in 0..60 {
            use super::proto::MultiGetRequest;
            let at = format!("seed {seed}, multi-get {trial}");
            let n = 1 + rng.below(12);
            let mut asked: Vec<Vec<u8>> = (0..n).map(|_| pick(&mut rng)).collect();
            if rng.below(3) == 0 {
                asked.push(b"nope".to_vec());
            }
            let page_bytes = budgets[rng.below(budgets.len() as u64) as usize];
            let set = pigeonhole::KeySet::from_unsorted(asked.iter().map(|k| &k[..]));
            let mut want: Vec<Page> = Vec::new();
            let mut pos: Option<pigeonhole::KeysPosition> = None;
            loop {
                let mut read = t.keys(&set);
                if let Some(p) = &pos {
                    read = read.resume_after(p);
                }
                let page = read
                    .read_within(if page_bytes == 0 { 1 << 20 } else { page_bytes })
                    .unwrap();
                want.push((page.rows().iter().map(lib_row).collect(), page.bytes()));
                match page.resume() {
                    Some(p) => pos = Some(p.clone()),
                    None => break,
                }
            }
            let mut after = Vec::new();
            for (i, (rows, bytes)) in want.iter().enumerate() {
                let entry = ports[rng.below(3) as usize];
                let got = data(entry)
                    .await
                    .multi_get(MultiGetRequest {
                        table: "users".into(),
                        keys: asked.iter().map(|k| k.clone().into()).collect(),
                        page_bytes,
                        after: after.clone().into(),
                        ..Default::default()
                    })
                    .await
                    .unwrap_or_else(|e| panic!("{at}, page {i}: {e}"))
                    .into_inner();
                let got_rows: Vec<_> = got
                    .rows
                    .iter()
                    .map(|r| {
                        (
                            r.key.to_vec(),
                            r.cells
                                .iter()
                                .map(|c| (c.qualifier.to_vec(), c.value.to_vec()))
                                .collect::<Cells>(),
                        )
                    })
                    .collect();
                assert_eq!(
                    (&got_rows, got.bytes),
                    (rows, *bytes),
                    "{at}, page {i} of {asked:?} at {page_bytes}"
                );
                assert_eq!(
                    got.next.is_empty(),
                    i + 1 == want.len(),
                    "{at}, page {i}'s next"
                );
                after = got.next.to_vec();
            }
        }
        // A budget that ends exactly at p1's end: a `next` only when a later key has a
        // cell, past partitions whose keys have none (p2's "h" and p3's "nope" have none).
        let fill = t
            .keys(&pigeonhole::KeySet::from_unsorted([&b"a0"[..], b"f1"]))
            .read_within(1 << 20)
            .unwrap()
            .bytes();
        for (after_p1, rest) in [
            (vec![&b"nope"[..]], &[][..]),
            (vec![&b"h"[..], b"nope"], &[][..]),
            (vec![&b"h"[..], b"s0"], &[&b"s0"[..]][..]),
        ] {
            use super::proto::MultiGetRequest;
            let at = format!("seed {seed}, a budget ending at p1's end, then {after_p1:?}");
            let mut asked: Vec<&[u8]> = vec![b"a0", b"f1"];
            asked.extend(after_p1);
            let req = |after: Vec<u8>, page_bytes| MultiGetRequest {
                table: "users".into(),
                keys: asked.iter().map(|k| k.to_vec().into()).collect(),
                page_bytes,
                after: after.into(),
                ..Default::default()
            };
            for &entry in &ports {
                let page = data(entry)
                    .await
                    .multi_get(req(Vec::new(), fill))
                    .await
                    .unwrap();
                let page = page.into_inner();
                let got: Vec<&[u8]> = page.rows.iter().map(|r| &r.key[..]).collect();
                assert_eq!((got, page.bytes), (vec![&b"a0"[..], b"f1"], fill), "{at}");
                assert_eq!(page.next.is_empty(), rest.is_empty(), "{at}");
                if !rest.is_empty() {
                    // The rest at the default page, which holds it: at `fill`, a longer
                    // row than a0 and f1 together would be cut.
                    let more = data(entry)
                        .await
                        .multi_get(req(page.next.to_vec(), 0))
                        .await
                        .unwrap()
                        .into_inner();
                    let got: Vec<&[u8]> = more.rows.iter().map(|r| &r.key[..]).collect();
                    assert_eq!(got, rest, "{at}: resumed");
                    assert!(more.next.is_empty(), "{at}: resumed");
                }
            }
        }
        // A single node's position is refused by name on a cluster.
        let node_pos = t
            .scan_prefix(b"")
            .read_within(300)
            .unwrap()
            .resume()
            .unwrap()
            .to_bytes();
        let e = scan_pages(
            ports[0],
            super::proto::ScanRequest {
                table: "users".into(),
                after: node_pos.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(code(&e), "InvalidArgument", "{e}");
        assert!(e.message().contains("single node"), "{e}");
    });
    for db in dbs {
        let _ = db.close();
    }
    drop(t);
    let _ = oracle.close();
}

#[test]
fn a_partition_that_cant_be_reached_fails_a_fan_out_read_unless_it_may_be_skipped() {
    // D317 §7's owner decision: a missing partition fails the read with
    // PartitionUnavailable; with allow_partial it's skipped and named in `missing`.
    use super::proto::{MultiGetRequest, ScanRequest};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (mut stops, ports, dbs) = three_nodes(&rt);
    let rows: [&[u8]; 3] = [b"a1", b"h1", b"x1"];
    rt.block_on(async {
        // a1 -> h1 -> x1 and a1 -> x1, with vectors 0, 1 and 2 along the first axis.
        let edges: [&[&[u8]]; 3] = [&[b"h1", b"x1"], &[b"x1"], &[]];
        for (i, r) in rows.iter().enumerate() {
            let out: Vec<(Vec<u8>, bool)> = edges[i].iter().map(|d| (d.to_vec(), true)).collect();
            data(ports[0])
                .await
                .mutate(super::proto::MutateRequest {
                    replication: 0,
                    writes: Some(graph_row(r, [i as f32, 0.0, 0.0, 0.0], &out)),
                    durability: 0,
                })
                .await
                .unwrap();
        }
    });
    // Node b, holding p2 (["g", "m")), stops.
    let _ = stops.remove(1).send(());
    rt.block_on(async {
        stopped(ports[1]).await;
        let scan = |allow_partial| ScanRequest {
            table: "users".into(),
            allow_partial,
            ..Default::default()
        };
        // By default: the stream fails with the partition's error (its first page may come
        // first: p1's row).
        let mut stream = data(ports[0])
            .await
            .scan(scan(false))
            .await
            .unwrap()
            .into_inner();
        let e = loop {
            match stream.message().await {
                Ok(Some(_)) => {}
                Ok(None) => panic!("the scan ended without p2"),
                Err(e) => break e,
            }
        };
        assert_eq!(code(&e), "PartitionUnavailable", "{e}");
        // With allow_partial: p1's and p3's rows, and p2's range in `missing`, once.
        let pages = scan_pages(ports[2], scan(true)).await.unwrap();
        let keys: Vec<Vec<u8>> = pages
            .iter()
            .flat_map(|p| p.rows.iter().map(|r| r.key.to_vec()))
            .collect();
        assert_eq!(keys, [b"a1".to_vec(), b"x1".to_vec()]);
        let missing: Vec<_> = pages.iter().flat_map(|p| p.missing.clone()).collect();
        assert_eq!(missing.len(), 1, "{missing:?}");
        assert_eq!(
            (
                missing[0].partition.as_str(),
                &missing[0].start[..],
                &missing[0].end[..]
            ),
            ("p2", &b"g"[..], &b"m"[..])
        );
        assert!(pages.last().unwrap().next.is_empty());
        // A multi-get the same way.
        let mg = |allow_partial| MultiGetRequest {
            table: "users".into(),
            keys: rows.iter().map(|r| r.to_vec().into()).collect(),
            allow_partial,
            ..Default::default()
        };
        let e = data(ports[0]).await.multi_get(mg(false)).await.unwrap_err();
        assert_eq!(code(&e), "PartitionUnavailable", "{e}");
        let got = data(ports[2])
            .await
            .multi_get(mg(true))
            .await
            .unwrap()
            .into_inner();
        let keys: Vec<Vec<u8>> = got.rows.iter().map(|r| r.key.to_vec()).collect();
        assert_eq!(keys, [b"a1".to_vec(), b"x1".to_vec()]);
        assert_eq!(got.missing.len(), 1);
        assert_eq!(got.missing[0].partition, "p2");
        assert!(got.next.is_empty());
        // A page that fills its budget at p1's end, with p2 next (simp724's N2 on #1710): p2
        // can't be probed for a cell, so the page resumes there, and the resume skips it.
        let fill = data(ports[2])
            .await
            .multi_get(MultiGetRequest {
                table: "users".into(),
                keys: vec![b"a1".to_vec().into()],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .bytes;
        let at_fill = |after: Vec<u8>| MultiGetRequest {
            page_bytes: fill,
            after: after.into(),
            ..mg(true)
        };
        let first = data(ports[2])
            .await
            .multi_get(at_fill(Vec::new()))
            .await
            .unwrap()
            .into_inner();
        let keys: Vec<Vec<u8>> = first.rows.iter().map(|r| r.key.to_vec()).collect();
        assert_eq!(keys, [b"a1".to_vec()]);
        assert!(
            first.missing.is_empty() && !first.next.is_empty(),
            "{first:?}"
        );
        let rest = data(ports[2])
            .await
            .multi_get(MultiGetRequest {
                page_bytes: 0,
                ..at_fill(first.next.to_vec())
            })
            .await
            .unwrap()
            .into_inner();
        let keys: Vec<Vec<u8>> = rest.rows.iter().map(|r| r.key.to_vec()).collect();
        assert_eq!(keys, [b"x1".to_vec()]);
        assert_eq!(rest.missing.len(), 1);
        assert_eq!(rest.missing[0].partition, "p2");
        assert!(rest.next.is_empty());
        // Nearest (ticket 4b): the top 3 of what's reachable, with p2 missing.
        let vectors = || async {
            let channel =
                tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", ports[0]))
                    .unwrap()
                    .connect()
                    .await
                    .unwrap();
            super::proto::vectors_client::VectorsClient::new(channel)
        };
        let near = |allow_partial| super::proto::NearestRequest {
            table: "users".into(),
            family: "emb".into(),
            query: Some(super::proto::Vector {
                element: super::proto::Element::F32 as i32,
                dim: 4,
                data: [0f32; 4]
                    .iter()
                    .flat_map(|x| x.to_le_bytes())
                    .collect::<Vec<u8>>()
                    .into(),
            }),
            k: 3,
            allow_partial,
            ..Default::default()
        };
        let e = vectors().await.nearest(near(false)).await.unwrap_err();
        assert_eq!(code(&e), "PartitionUnavailable", "{e}");
        let got = vectors()
            .await
            .nearest(near(true))
            .await
            .unwrap()
            .into_inner();
        let rows: Vec<Vec<u8>> = got.neighbours.iter().map(|n| n.row.to_vec()).collect();
        assert_eq!(rows, [b"a1".to_vec(), b"x1".to_vec()]);
        assert_eq!(got.missing.len(), 1);
        assert_eq!(got.missing[0].partition, "p2");
        // A traversal: hop 1 reads p1 only; hop 2's frontier (h1, x1) skips p2's h1.
        let graph = || async {
            let channel =
                tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", ports[2]))
                    .unwrap()
                    .connect()
                    .await
                    .unwrap();
            super::proto::graph_client::GraphClient::new(channel)
        };
        let walk = |allow_partial| super::proto::TraverseRequest {
            table: "users".into(),
            seeds: vec![b"a1".to_vec().into()],
            family: "out".into(),
            hops: 2,
            allow_partial,
            ..Default::default()
        };
        let e = graph().await.traverse(walk(false)).await.unwrap_err();
        assert_eq!(code(&e), "PartitionUnavailable", "{e}");
        let got = graph()
            .await
            .traverse(walk(true))
            .await
            .unwrap()
            .into_inner();
        let first: Vec<Vec<u8>> = got.hops[0].nodes.iter().map(|k| k.to_vec()).collect();
        assert_eq!(first, [b"h1".to_vec(), b"x1".to_vec()]);
        assert_eq!(
            got.hops.len(),
            1,
            "x1 has no edges, and h1's are p2's: {got:?}"
        );
        assert_eq!(got.missing.len(), 1);
        assert_eq!(got.missing[0].partition, "p2");
    });
    for db in dbs {
        let _ = db.close();
    }
}

#[test]
fn scans_whose_clients_stop_reading_dont_hold_up_another_scan_to_the_same_node() {
    // simp724's S1 on #1698: a forwarded scan's unread pages count against its HTTP/2
    // connection's window too, so streams sharing a connection stall one another once a
    // few stop reading. Each forwarded stream has a connection of its own: sixteen scans
    // from node a over p2 (on node b) whose clients read nothing, and another scan from a
    // over p2 still reads to its end.
    use super::proto::{KeyRange, ScanRequest, key_range::Range};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_stops, ports, dbs) = three_nodes(&rt);
    rt.block_on(async {
        // About 12 MiB in p2 (["g", "m")): more than a connection's window, many times over.
        let mut c = data(ports[1]).await;
        for i in 0..192 {
            c.mutate(super::proto::MutateRequest {
                replication: 0,
                writes: Some(cells_row(format!("h{i:03}").as_bytes(), &[64 << 10], i)),
                durability: 0,
            })
            .await
            .unwrap();
        }
        let scan = || ScanRequest {
            table: "users".into(),
            range: Some(KeyRange {
                range: Some(Range::Prefix(b"h".to_vec().into())),
            }),
            page_bytes: 1 << 20,
            ..Default::default()
        };
        // The stalled clients (each opens its scan, takes its first page, and stops), then
        // another scan to its end, all well within --stream-idle-ms (30 s here): on a shared
        // connection the stalled streams would hold up the others until they idled out.
        let stalled = tokio::time::timeout(Duration::from_secs(10), async {
            let mut stalled = Vec::new();
            for _ in 0..16 {
                let mut s = data(ports[0])
                    .await
                    .scan(scan())
                    .await
                    .unwrap()
                    .into_inner();
                s.message().await.unwrap().unwrap();
                stalled.push(s);
            }
            // Their streams fill what windows they can.
            tokio::time::sleep(Duration::from_millis(300)).await;
            let pages = scan_pages(ports[0], scan()).await.unwrap();
            let rows: usize = pages.iter().map(|p| p.rows.len()).sum();
            assert!(rows >= 192, "{rows}");
            stalled
        })
        .await
        .expect("a scan stalled behind scans whose clients stopped reading");
        drop(stalled);
    });
    for db in dbs {
        let _ = db.close();
    }
}

// ---- D317 ticket 4b: fan-out Nearest and Traverse ----

/// A row's writes: a vector in `emb` and edges in `out` (value `yes` or `no`).
fn graph_row(row: &[u8], v: [f32; 4], edges: &[(Vec<u8>, bool)]) -> super::proto::RowWrites {
    use super::proto::{Put, RowKey, Value, Vector, Write, value, write};
    let put = |family: &str, q: Vec<u8>, kind| Write {
        op: Some(write::Op::Put(Put {
            family: family.into(),
            qualifier: q.into(),
            timestamp: None,
            value: Some(Value { kind: Some(kind) }),
        })),
    };
    let data: Vec<u8> = v.iter().flat_map(|x| x.to_le_bytes()).collect();
    let mut writes = vec![put(
        "emb",
        Vec::new(),
        value::Kind::Vector(Vector {
            element: super::proto::Element::F32 as i32,
            dim: 4,
            data: data.into(),
        }),
    )];
    for (d, yes) in edges {
        let v: &[u8] = if *yes { b"yes" } else { b"no" };
        writes.push(put("out", d.clone(), value::Kind::Bytes(v.to_vec().into())));
    }
    super::proto::RowWrites {
        row: Some(RowKey {
            table: "users".into(),
            row: row.to_vec().into(),
        }),
        writes,
    }
}

#[test]
fn fanned_out_nearest_searches_and_traversals_answer_as_one_database_does() {
    let seed: u64 = std::env::var("PHDB_CLUSTER_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64
        });
    eprintln!("cluster 4b seed: {seed} (PHDB_CLUSTER_SEED={seed} replays it)");
    nearest_traverse_model(seed);
}

/// Seeds that failed once, run every time.
#[test]
fn fanned_out_nearest_and_traversals_at_seeds_that_failed() {
    // #1715: hop pages read at the traversal's own `page_bytes` cut a frontier row across
    // two pages, and the second page's `column_limit` started over, past `per_node_limit`.
    nearest_traverse_model(1794386011110329000);
}

/// Three nodes holding the users table's vectors at qualifiers "", "x" and "y" (each row's
/// three through different nodes), and one database holding them all. `old` has those nodes
/// act as a build before `nearest_qualifiers` ([`super::OLD_NEAREST`]), from the start.
struct QualifierVectors {
    rt: tokio::runtime::Runtime,
    _stops: Vec<tokio::sync::oneshot::Sender<()>>,
    ports: Vec<u16>,
    dirs: [PathBuf; 3],
    _oracle_dir: PathBuf,
    t: pigeonhole::Table,
}

impl QualifierVectors {
    const QUERY: [f32; 4] = [2.0, 1.0, 0.0, 0.5];

    fn start(old: &[(usize, super::OldNearest)]) -> Self {
        use super::proto::{
            MutateRequest, Put, RowKey, RowWrites, Value, Vector, Write, value, write,
        };
        let dirs = [test_dir(), test_dir(), test_dir()];
        super::OLD_NEAREST
            .lock()
            .unwrap()
            .extend(old.iter().map(|&(n, how)| (dirs[n].clone(), how)));
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (stops, ports, _dbs) = three_nodes_in(&rt, &dirs);
        let oracle_dir = test_dir();
        let oracle = pigeonhole::Pigeonhole::open(
            oracle_dir.join("oracle.phdb"),
            pigeonhole::Options::default().create_if_missing(true),
        )
        .unwrap();
        let t = users(&oracle);
        let rows: Vec<Vec<u8>> = ["a", "c", "g", "h", "m", "q", "s", "z"]
            .iter()
            .flat_map(|p| (0..2).map(move |i| format!("{p}{i}").into_bytes()))
            .collect();
        let qualifiers: [&[u8]; 3] = [b"", b"x", b"y"];
        rt.block_on(async {
            for (i, row) in rows.iter().enumerate() {
                for (j, q) in qualifiers.iter().enumerate() {
                    let v = [(i % 5) as f32, j as f32, (i % 2) as f32, 0.5];
                    let put = Write {
                        op: Some(write::Op::Put(Put {
                            family: "emb".into(),
                            qualifier: q.to_vec().into(),
                            timestamp: None,
                            value: Some(Value {
                                kind: Some(value::Kind::Vector(Vector {
                                    element: super::proto::Element::F32 as i32,
                                    dim: 4,
                                    data: f32_bytes(&v).into(),
                                })),
                            }),
                        })),
                    };
                    data(ports[(i + j) % 3])
                        .await
                        .mutate(MutateRequest {
                            replication: 0,
                            writes: Some(RowWrites {
                                row: Some(RowKey {
                                    table: "users".into(),
                                    row: row.clone().into(),
                                }),
                                writes: vec![put],
                            }),
                            durability: 0,
                        })
                        .await
                        .unwrap();
                    t.mutate(row).put_vector_f32("emb", q, &v).commit().unwrap();
                }
            }
        });
        Self {
            rt,
            _stops: stops,
            ports,
            dirs,
            _oracle_dir: oracle_dir,
            t,
        }
    }

    /// Cuts node `i` off from its peers both ways, or joins it again (`cut_node`).
    fn cut(&self, i: usize, off: bool) {
        super::cut_node(
            &self.dirs[i],
            &format!("127.0.0.1:{}", self.ports[i]),
            &self.dirs,
            off,
        );
    }

    /// The oracle's ranking of [`Self::QUERY`]'s `k` nearest under `select`.
    fn want(
        &self,
        k: usize,
        select: impl FnOnce(pigeonhole::Scan<'_>) -> pigeonhole::Scan<'_>,
    ) -> Ranked {
        select(self.t.scan_prefix(b"").family("emb"))
            .nearest_f32(&Self::QUERY, k)
            .run_within(1 << 20)
            .unwrap()
            .into_neighbours()
            .into_iter()
            .map(|n| (n.row, n.qualifier, n.distance))
            .collect()
    }

    /// Node `n`'s answer to [`Self::QUERY`]'s `k` nearest under `qualifiers`.
    fn nearest(
        &self,
        n: usize,
        k: u32,
        qualifiers: Option<super::proto::QualifierSelection>,
    ) -> Result<Ranked, tonic::Status> {
        self.nearest_partial(n, k, qualifiers, false)
            .map(|(found, _)| found)
    }

    /// [`Self::nearest`] with `allow_partial`, and the partitions it names as missing.
    fn nearest_partial(
        &self,
        n: usize,
        k: u32,
        qualifiers: Option<super::proto::QualifierSelection>,
        allow_partial: bool,
    ) -> Result<(Ranked, Vec<String>), tonic::Status> {
        use super::proto::{NearestRequest, Vector};
        self.rt.block_on(async {
            let channel = tonic::transport::Endpoint::from_shared(format!(
                "http://127.0.0.1:{}",
                self.ports[n]
            ))
            .unwrap()
            .connect()
            .await
            .unwrap();
            let got = super::proto::vectors_client::VectorsClient::new(channel)
                .nearest(NearestRequest {
                    table: "users".into(),
                    family: "emb".into(),
                    query: Some(Vector {
                        element: super::proto::Element::F32 as i32,
                        dim: 4,
                        data: f32_bytes(&Self::QUERY).into(),
                    }),
                    k,
                    qualifiers,
                    allow_partial,
                    ..Default::default()
                })
                .await?
                .into_inner();
            Ok((
                got.neighbours
                    .iter()
                    .map(|n| (n.row.to_vec(), n.qualifier.to_vec(), n.distance))
                    .collect(),
                got.missing.iter().map(|m| m.partition.clone()).collect(),
            ))
        })
    }
}

impl Drop for QualifierVectors {
    fn drop(&mut self) {
        super::OLD_NEAREST
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|(d, _)| !self.dirs.contains(d));
    }
}

/// A nearest search's neighbours: row, qualifier, distance.
type Ranked = Vec<(Vec<u8>, Vec<u8>, f64)>;

fn f32_bytes(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

fn qualifier_bound(key: &[u8], inclusive: bool) -> super::proto::Bound {
    super::proto::Bound {
        key: key.to_vec().into(),
        inclusive,
    }
}

/// `NearestRequest.qualifiers` (#1915 PR 3) on a cluster: every partition's part applies the
/// selection, so the merged ranking is one database's under it, through any node: a prefix,
/// inclusive bounds, an exclusive end, and none.
#[test]
fn a_fanned_out_nearest_ranks_only_the_qualifiers_it_selects() {
    use super::proto::QualifierSelection;
    use std::ops::Bound as B;
    let c = QualifierVectors::start(&[]);
    let cases: Vec<(&str, Option<QualifierSelection>, Ranked)> = vec![
        ("none", None, c.want(12, |s| s)),
        (
            "prefix x",
            Some(QualifierSelection {
                prefix: b"x".to_vec().into(),
                ..Default::default()
            }),
            c.want(12, |s| s.qualifier_prefix(b"x")),
        ),
        (
            "x to y",
            Some(QualifierSelection {
                start: Some(qualifier_bound(b"x", true)),
                end: Some(qualifier_bound(b"y", true)),
                ..Default::default()
            }),
            c.want(12, |s| {
                s.qualifier_bounds(B::Included(&b"x"[..]), B::Included(&b"y"[..]))
            }),
        ),
        (
            "before x",
            Some(QualifierSelection {
                end: Some(qualifier_bound(b"x", false)),
                ..Default::default()
            }),
            c.want(12, |s| {
                s.qualifier_bounds(B::Unbounded, B::Excluded(&b"x"[..]))
            }),
        ),
    ];
    for (name, qualifiers, want) in cases {
        assert!(!want.is_empty(), "{name}");
        for n in 0..3 {
            let got = c
                .nearest(n, 12, qualifiers.clone())
                .unwrap_or_else(|e| panic!("{name} via node {n}: {e}"));
            assert_eq!(got, want, "{name} via node {n}");
        }
    }
}

/// A node that reports a build before `nearest_qualifiers` (#1915 PR 3): a nearest search
/// with `qualifiers` whose parts it holds is refused with `FailedPrecondition` naming it,
/// through every node, rather than answered with fewer than `k`. One without `qualifiers`
/// still answers.
#[test]
fn a_nearest_with_qualifiers_is_refused_while_a_node_runs_an_older_build() {
    use super::proto::QualifierSelection;
    let c = QualifierVectors::start(&[(1, super::OldNearest::Status)]);
    let x = QualifierSelection {
        prefix: b"x".to_vec().into(),
        ..Default::default()
    };
    for n in [0, 2] {
        let e = c.nearest(n, 12, Some(x.clone())).unwrap_err();
        assert_eq!(
            e.code(),
            tonic::Code::FailedPrecondition,
            "via node {n}: {e:?}"
        );
        assert!(
            e.message().contains("b (an older build)"),
            "via node {n}: {}",
            e.message()
        );
        assert_eq!(
            c.nearest(n, 12, None).unwrap(),
            c.want(12, |s| s),
            "via node {n}"
        );
    }
}

/// A node that doesn't answer the features check is unavailable, not an older build (the
/// coordinator's call on #1915 PR 3): with `allow_partial` its partition is skipped and named
/// in `missing`, the rest answered exactly; without, `PartitionUnavailable`.
/// Its no-answer is cached, so the next search doesn't ask again: rejoined within the cache,
/// its partition is still skipped.
#[test]
fn a_nearest_with_qualifiers_skips_a_node_that_doesnt_answer() {
    use super::proto::QualifierSelection;
    let c = QualifierVectors::start(&[]);
    let x = QualifierSelection {
        prefix: b"x".to_vec().into(),
        ..Default::default()
    };
    c.cut(1, true);
    for n in [0, 2] {
        let e = c.nearest(n, 12, Some(x.clone())).unwrap_err();
        assert_eq!(code(&e), "PartitionUnavailable", "via node {n}: {e:?}");
        let (found, missing) = c.nearest_partial(n, 100, Some(x.clone()), true).unwrap();
        assert_eq!(missing, ["p2"], "via node {n}");
        assert!(
            !found.is_empty() && found.iter().all(|(_, q, _)| q == b"x"),
            "via node {n}: {found:?}"
        );
        // The oracle's, without p2's rows ([g, m) in `three_way`).
        let want: Vec<_> = c
            .want(100, |s| s.qualifier_prefix(b"x"))
            .into_iter()
            .filter(|(row, _, _)| !(&b"g"[..]..&b"m"[..]).contains(&row.as_slice()))
            .collect();
        assert_eq!(found, want, "via node {n}");
    }
    // Rejoined: node 0's no-answer is still cached, so its search still skips p2.
    c.cut(1, false);
    let (_, missing) = c.nearest_partial(0, 100, Some(x.clone()), true).unwrap();
    assert_eq!(missing, ["p2"]);
}

/// A node whose parts ignore `qualifiers` though it reported the feature (a build changed
/// within the entry node's features cache): the entry node applies the selection to every
/// part's answer again, so no neighbour at another qualifier comes back, and with `k` past
/// every vector the answer is the oracle's.
#[test]
fn an_entry_node_filters_a_parts_neighbours_by_the_selection_again() {
    use super::proto::QualifierSelection;
    let c = QualifierVectors::start(&[(1, super::OldNearest::Parts)]);
    let x = QualifierSelection {
        prefix: b"x".to_vec().into(),
        ..Default::default()
    };
    for n in 0..3 {
        let some = c.nearest(n, 5, Some(x.clone())).unwrap();
        assert!(
            !some.is_empty() && some.iter().all(|(_, q, _)| q == b"x"),
            "via node {n}: {some:?}"
        );
        assert_eq!(
            c.nearest(n, 100, Some(x.clone())).unwrap(),
            c.want(100, |s| s.qualifier_prefix(b"x")),
            "via node {n}"
        );
    }
}

/// D317 §12's model test, ticket 4b, against one database holding every row: nearest
/// searches over every source kind (vectors repeat, so distances tie and the order's row
/// and qualifier tie-breaks decide), cut by budgets; traversals whose edges cross the
/// partitions, with every limit, the byte budget, parents and an edge selection, stats
/// included.
fn nearest_traverse_model(seed: u64) {
    use super::proto::{
        Bound, Bounds, KeyList, KeyRange, NearestRequest, TraverseRequest, ValueFilter, Vector,
        key_range::Range, nearest_request::Source, value_filter,
    };
    let mut rng = Rng(seed);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_stops, ports, dbs) = three_nodes(&rt);
    let oracle_dir = test_dir();
    let oracle = pigeonhole::Pigeonhole::open(
        oracle_dir.join("oracle.phdb"),
        pigeonhole::Options::default().create_if_missing(true),
    )
    .unwrap();
    let t = users(&oracle);
    let mut keys: Vec<Vec<u8>> = ["a", "c", "f", "g", "h", "k", "m", "q", "s", "z"]
        .iter()
        .flat_map(|p| (0..3).map(move |i| format!("{p}{i}").into_bytes()))
        .collect();
    keys.extend([b"g".to_vec(), b"m".to_vec()]);
    keys.sort();
    // A few distinct vectors, so distances tie across partitions.
    let palette: [[f32; 4]; 4] = [
        [0.0, 0.0, 0.0, 0.0],
        [1.0, 0.0, 0.0, 0.0],
        [0.0, 2.0, 0.0, 0.0],
        [1.0, 1.0, 1.0, 1.0],
    ];
    rt.block_on(async {
        for key in &keys {
            let v = palette[rng.below(4) as usize];
            let edges: Vec<(Vec<u8>, bool)> = (0..rng.below(6))
                .map(|_| {
                    (
                        keys[rng.below(keys.len() as u64) as usize].clone(),
                        rng.below(2) == 0,
                    )
                })
                .collect();
            data(ports[rng.below(3) as usize])
                .await
                .mutate(super::proto::MutateRequest {
                    replication: 0,
                    writes: Some(graph_row(key, v, &edges)),
                    durability: 0,
                })
                .await
                .unwrap_or_else(|e| panic!("seed {seed}: put {key:?}: {e}"));
            let mut m = t.mutate(key).put_vector_f32("emb", b"", &v);
            for (d, yes) in &edges {
                m = m.put("out", d, if *yes { b"yes" } else { b"no" });
            }
            m.commit().unwrap();
        }
    });
    let pick = |rng: &mut Rng| keys[rng.below(keys.len() as u64) as usize].clone();
    let budgets = [40u64, 100, 300, 0];
    rt.block_on(async {
        let vectors = |port: u16| async move {
            let channel =
                tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
                    .unwrap()
                    .connect()
                    .await
                    .unwrap();
            super::proto::vectors_client::VectorsClient::new(channel)
        };
        let graph = |port: u16| async move {
            let channel =
                tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
                    .unwrap()
                    .connect()
                    .await
                    .unwrap();
            super::proto::graph_client::GraphClient::new(channel)
        };
        // Nearest searches.
        for trial in 0..60 {
            let at = format!("seed {seed}, nearest {trial}");
            let q = if rng.below(2) == 0 {
                palette[rng.below(4) as usize]
            } else {
                [rng.below(3) as f32, 0.5, rng.below(2) as f32, 0.25]
            };
            let k = 1 + rng.below(20) as u32;
            let page_bytes = budgets[rng.below(budgets.len() as u64) as usize];
            let budget = if page_bytes == 0 { 1 << 20 } else { page_bytes };
            let (source, want) = match rng.below(3) {
                0 => (
                    None,
                    t.scan_prefix(b"")
                        .family("emb")
                        .nearest_f32(&q, k as usize)
                        .run_within(budget),
                ),
                1 => {
                    let (mut a, mut b) = (pick(&mut rng), pick(&mut rng));
                    if a > b {
                        std::mem::swap(&mut a, &mut b);
                    }
                    let (ai, bi) = (rng.below(2) == 0, rng.below(2) == 0);
                    use std::ops::Bound as B;
                    let lo = if ai {
                        B::Included(&a[..])
                    } else {
                        B::Excluded(&a[..])
                    };
                    let hi = if bi {
                        B::Included(&b[..])
                    } else {
                        B::Excluded(&b[..])
                    };
                    (
                        Some(Source::Range(KeyRange {
                            range: Some(Range::Bounds(Bounds {
                                start: Some(Bound {
                                    key: a.clone().into(),
                                    inclusive: ai,
                                }),
                                end: Some(Bound {
                                    key: b.clone().into(),
                                    inclusive: bi,
                                }),
                            })),
                        })),
                        t.scan_bounds(lo, hi)
                            .family("emb")
                            .nearest_f32(&q, k as usize)
                            .run_within(budget),
                    )
                }
                _ => {
                    let mut some: Vec<Vec<u8>> =
                        (0..1 + rng.below(10)).map(|_| pick(&mut rng)).collect();
                    some.push(b"nope".to_vec());
                    let set = pigeonhole::KeySet::from_unsorted(some.iter().map(|k| &k[..]));
                    (
                        Some(Source::Keys(KeyList {
                            keys: some.iter().map(|k| k.clone().into()).collect(),
                        })),
                        t.keys(&set)
                            .family("emb")
                            .nearest_f32(&q, k as usize)
                            .run_within(budget),
                    )
                }
            };
            let want = want.unwrap();
            let got = vectors(ports[rng.below(3) as usize])
                .await
                .nearest(NearestRequest {
                    table: "users".into(),
                    source: source.clone(),
                    family: "emb".into(),
                    query: Some(Vector {
                        element: super::proto::Element::F32 as i32,
                        dim: 4,
                        data: q
                            .iter()
                            .flat_map(|x| x.to_le_bytes())
                            .collect::<Vec<u8>>()
                            .into(),
                    }),
                    k,
                    page_bytes,
                    ..Default::default()
                })
                .await
                .unwrap_or_else(|e| panic!("{at}: {e}"))
                .into_inner();
            let got_n: Vec<(Vec<u8>, Vec<u8>, f64)> = got
                .neighbours
                .iter()
                .map(|n| (n.row.to_vec(), n.qualifier.to_vec(), n.distance))
                .collect();
            let cut = want.cut_by_budget();
            let want_n: Vec<(Vec<u8>, Vec<u8>, f64)> = want
                .into_neighbours()
                .into_iter()
                .map(|n| (n.row, n.qualifier, n.distance))
                .collect();
            assert_eq!(
                (&got_n, got.cut_by_budget),
                (&want_n, cut),
                "{at}: k {k}, page_bytes {page_bytes}, source {source:?}"
            );
        }
        // Traversals.
        for trial in 0..80 {
            let at = format!("seed {seed}, traverse {trial}");
            let seeds: Vec<Vec<u8>> = (0..1 + rng.below(3)).map(|_| pick(&mut rng)).collect();
            let hops = 1 + rng.below(4) as u32;
            let per_node_limit = [0u32, 0, 1, 2, 3][rng.below(5) as usize];
            let hop_limit = [0u64, 0, 1, 3, 7][rng.below(5) as usize];
            let max_nodes = [0u64, 0, 5, 12][rng.below(4) as usize];
            let page_bytes = [0u64, 0, 60, 200][rng.below(4) as usize];
            let parents = rng.below(2) == 0;
            let filter = rng.below(3);
            let set = pigeonhole::KeySet::from_unsorted(seeds.iter().map(|k| &k[..]));
            let mut w = t
                .traverse(&set)
                .family("out")
                .hops(hops)
                .parents(parents)
                .byte_budget(if page_bytes == 0 { 1 << 20 } else { page_bytes });
            if per_node_limit > 0 {
                w = w.per_node_limit(per_node_limit);
            }
            if hop_limit > 0 {
                w = w.hop_limit(hop_limit);
            }
            if max_nodes > 0 {
                w = w.max_nodes(max_nodes);
            }
            let mut req = TraverseRequest {
                table: "users".into(),
                seeds: seeds.iter().map(|k| k.clone().into()).collect(),
                family: "out".into(),
                hops,
                per_node_limit,
                hop_limit,
                max_nodes,
                parents,
                page_bytes,
                ..Default::default()
            };
            match filter {
                // Edges whose value starts with "y", with the per-node limit counting only
                // them (simp724's point 3).
                1 => {
                    w = w.value_filter(pigeonhole::ValueFilter::Prefix(b"y".to_vec()));
                    req.value_filter = Some(ValueFilter {
                        kind: Some(value_filter::Kind::Prefix(b"y".to_vec().into())),
                    });
                }
                2 => {
                    w = w.qualifier_prefix(b"m");
                    req.qualifier_prefix = b"m".to_vec().into();
                }
                _ => {}
            }
            let want = w.run().unwrap();
            let got = graph(ports[rng.below(3) as usize])
                .await
                .traverse(req.clone())
                .await
                .unwrap_or_else(|e| panic!("{at}: {e}"))
                .into_inner();
            let want_hops: Vec<(Vec<Vec<u8>>, Vec<u32>)> = want
                .hops()
                .iter()
                .map(|h| {
                    (
                        h.nodes().iter().map(<[u8]>::to_vec).collect(),
                        h.parents().map(<[u32]>::to_vec).unwrap_or_default(),
                    )
                })
                .collect();
            let got_hops: Vec<(Vec<Vec<u8>>, Vec<u32>)> = got
                .hops
                .iter()
                .map(|h| {
                    (
                        h.nodes.iter().map(|k| k.to_vec()).collect(),
                        h.parents.clone(),
                    )
                })
                .collect();
            assert_eq!(got_hops, want_hops, "{at}: {req:?}");
            let ws = want.stats();
            let gs = got.stats.unwrap();
            assert_eq!(
                (
                    gs.rows,
                    gs.edges,
                    gs.hops_cut,
                    gs.cut_by_max_nodes,
                    gs.cut_by_budget
                ),
                (
                    ws.rows,
                    ws.edges,
                    ws.hops_cut,
                    ws.cut_by_max_nodes,
                    ws.cut_by_budget
                ),
                "{at}: stats of {req:?}"
            );
        }
    });
    for db in dbs {
        let _ = db.close();
    }
    drop(t);
    let _ = oracle.close();
}

/// Data nodes `n0`, `n1`, … each serving one partition (`q0`, `q1`, …) of `users`, split at
/// `splits`, under `limits`; their stop handles, ports and partition databases.
fn split_nodes(
    rt: &tokio::runtime::Runtime,
    splits: &[&str],
    limits: crate::serve::config::Limits,
) -> (
    Vec<tokio::sync::oneshot::Sender<()>>,
    Vec<u16>,
    Vec<pigeonhole::Pigeonhole>,
) {
    let n = splits.len() + 1;
    let listeners: Vec<std::net::TcpListener> = (0..n)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: Vec<u16> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().port())
        .collect();
    let map = ClusterMap {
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
        nodes: ports
            .iter()
            .enumerate()
            .map(|(i, port)| MapNode {
                weight: Default::default(),
                replication_address: Default::default(),
                id: format!("n{i}"),
                address: format!("127.0.0.1:{port}"),
            })
            .collect(),
        partitions: (0..n)
            .map(|i| Partition {
                replay_tail: None,
                replica_ack_policy: 0,
                replicas_leaving: Vec::new(),
                replica_acks_failover: None,
                replica_acks: 0,
                moves_history: Default::default(),
                pinned: Default::default(),
                history_epoch: 0,
                id: format!("q{i}"),
                node: format!("n{i}"),
                epoch: 1,
                memory_bytes: 0,
                replicas: Vec::new(),
                failover: 0,
                failover_count: 0,
            })
            .collect(),
        tables: vec![TablePlacement {
            pinned_ranges: Default::default(),
            name: "users".into(),
            group: String::new(),
            families: Vec::new(),
            splits: splits.iter().map(|s| text(s)).collect(),
            partitions: (0..n).map(|i| format!("q{i}")).collect(),
            created: 0,
        }],
        writer: String::new(),
        writer_term: 0,
        failover: false,
        failover_rejoin: false,
        failovers: Vec::new(),
        moves: Vec::new(),
    };
    let mut stops = Vec::new();
    let mut dbs = Vec::new();
    for (i, l) in listeners.into_iter().enumerate() {
        let dir = test_dir();
        super::write_map(&dir, &super::map::canonical_json(&map)).unwrap();
        let (id, p) = (format!("n{i}"), format!("q{i}"));
        let (stop, db) = data_node_with(rt, &dir, &id, Some(&p), l, limits);
        stops.push(stop);
        dbs.push(db.unwrap());
    }
    (stops, ports, dbs)
}

#[test]
fn a_nearest_search_over_many_partitions_merges_their_answers_as_they_arrive() {
    // simp724's S1 on #1713: the merge keeps a running top `k` within the budget as each
    // partition answers, rather than every answer at once. Five partitions, at most two
    // read at once (so answers arrive in varied orders), and `k` past any one partition's
    // answer, against one database's `nearest_f32`, cut by budgets and not.
    use super::proto::{NearestRequest, Vector};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let limits = crate::serve::config::Limits {
        fanout_forwards: 2,
        ..crate::serve::server_tests::limits()
    };
    let (_stops, ports, dbs) = split_nodes(&rt, &["c", "f", "j", "p"], limits);
    let oracle_dir = test_dir();
    let oracle = pigeonhole::Pigeonhole::open(
        oracle_dir.join("oracle.phdb"),
        pigeonhole::Options::default().create_if_missing(true),
    )
    .unwrap();
    let t = users(&oracle);
    // Three rows in each partition, with vectors that tie across them.
    let keys: Vec<String> = ["a", "d", "g", "k", "s"]
        .iter()
        .flat_map(|p| (0..3).map(move |i| format!("{p}{i}")))
        .collect();
    rt.block_on(async {
        for (i, key) in keys.iter().enumerate() {
            let v = [(i % 4) as f32, (i % 3) as f32, 0.0, 0.0];
            data(ports[i % ports.len()])
                .await
                .mutate(super::proto::MutateRequest {
                    replication: 0,
                    writes: Some(graph_row(key.as_bytes(), v, &[])),
                    durability: 0,
                })
                .await
                .unwrap();
            t.mutate(key.as_bytes())
                .put_vector_f32("emb", b"", &v)
                .commit()
                .unwrap();
        }
        let channel =
            tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", ports[2]))
                .unwrap()
                .connect()
                .await
                .unwrap();
        let mut vectors = super::proto::vectors_client::VectorsClient::new(channel);
        for q in [[0.0f32, 0.0, 0.0, 0.0], [2.5, 1.0, 0.0, 0.0]] {
            for k in [1u32, 3, 4, 7, 12, 15, 20] {
                for page_bytes in [40u64, 100, 200, 0] {
                    let budget = if page_bytes == 0 { 1 << 20 } else { page_bytes };
                    let want = t
                        .scan_prefix(b"")
                        .family("emb")
                        .nearest_f32(&q, k as usize)
                        .run_within(budget)
                        .unwrap();
                    let got = vectors
                        .nearest(NearestRequest {
                            table: "users".into(),
                            family: "emb".into(),
                            query: Some(Vector {
                                element: super::proto::Element::F32 as i32,
                                dim: 4,
                                data: q
                                    .iter()
                                    .flat_map(|x| x.to_le_bytes())
                                    .collect::<Vec<u8>>()
                                    .into(),
                            }),
                            k,
                            page_bytes,
                            ..Default::default()
                        })
                        .await
                        .unwrap()
                        .into_inner();
                    let got_n: Vec<(Vec<u8>, f64)> = got
                        .neighbours
                        .iter()
                        .map(|n| (n.row.to_vec(), n.distance))
                        .collect();
                    let cut = want.cut_by_budget();
                    let want_n: Vec<(Vec<u8>, f64)> = want
                        .into_neighbours()
                        .into_iter()
                        .map(|n| (n.row, n.distance))
                        .collect();
                    assert_eq!(
                        (&got_n, got.cut_by_budget),
                        (&want_n, cut),
                        "q {q:?}, k {k}, page_bytes {page_bytes}"
                    );
                }
            }
        }
    });
    drop(t);
    oracle.close().unwrap();
    for db in dbs {
        let _ = db.close();
    }
}

// ---- D317 ticket 5: schema in the map ----

#[test]
fn schema_calls_change_the_map_and_every_partition_follows_it() {
    // D317 §5 through the nodes: a create, an added family, a drop and a create again under
    // the same name, each through a different entry node; every node lists and describes
    // the map's tables, and every partition's file follows the map. A hand-made table is
    // left alone, and a create over a hand-made table of its name is reported as taken
    // over. Two creates through two nodes at once both land (simp724's S2).
    use super::proto::{
        CreateTableRequest, DescribeTableRequest, DropTableRequest, FamilySpec, ListTablesRequest,
        TablePlacementRequest, schema_client::SchemaClient,
    };
    let rt = tokio::runtime::Runtime::new().unwrap();
    // A long request timeout: twelve creates queue at the writer below (#2121).
    let (_stops, ports, dbs) = three_nodes_at(
        &rt,
        256 << 20,
        false,
        &[test_dir(), test_dir(), test_dir()],
        Some(Duration::from_secs(30)),
    );
    // Made by hand in p2's file: one the map never places, one it will.
    for name in ["manual", "collide"] {
        dbs[1]
            .table(name)
            .unwrap()
            .family("f", pigeonhole::Family::default())
            .create()
            .unwrap();
    }
    let has = |db: &pigeonhole::Pigeonhole, t: &str| db.tables().iter().any(|n| n == t);
    let fams = |names: &[&str]| -> Vec<FamilySpec> {
        names
            .iter()
            .map(|n| FamilySpec {
                name: (*n).into(),
                ..Default::default()
            })
            .collect()
    };
    // Every node at the writer's map, each of its partitions reconciled to it: a schema
    // call returns once the writer has set the map, before every node has reconciled
    // (a missed push catches up by a pull), so the files are checked after it (#1771).
    let settled = async || {
        let want = client(ports[0])
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner()
            .map_version;
        eventually("every partition to reconcile to the map", async || {
            for &port in &ports {
                let s = client(port)
                    .await
                    .status(StatusRequest::default())
                    .await
                    .unwrap()
                    .into_inner();
                let here: Vec<_> = s.partitions.iter().filter(|lp| lp.ok).collect();
                if s.map_version != want || here.iter().any(|lp| lp.reconciled_version != want) {
                    return false;
                }
            }
            true
        })
        .await;
    };
    rt.block_on(async {
        let schema = |port: u16| async move {
            let channel =
                tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
                    .unwrap()
                    .connect()
                    .await
                    .unwrap();
            SchemaClient::new(channel)
        };
        let create = |name: &str,
                      families: Vec<FamilySpec>,
                      placement: Option<TablePlacementRequest>,
                      if_missing| CreateTableRequest {
            name: name.into(),
            families,
            if_missing,
            placement,
        };
        let on = |splits: &[&[u8]], partitions: &[&str]| {
            Some(TablePlacementRequest {
                group: String::new(),
                splits: splits.iter().map(|s| s.to_vec().into()).collect(),
                partitions: partitions.iter().map(|p| (*p).into()).collect(),
            })
        };
        // A create through node c: `orders` split at "k" over p1 and p3.
        let made = schema(ports[2])
            .await
            .create_table(create(
                "orders",
                fams(&["f"]),
                on(&[b"k"], &["p1", "p3"]),
                false,
            ))
            .await
            .unwrap()
            .into_inner();
        // A push that took longer than the push timeout (the map's fsync and the table's
        // create on c, on a slow runner) lists its partition as unreconciled, which the
        // guide allows: only `orders`' partitions on another node than the writer, a, may be
        // listed. Its node catches up by a pull, so the files are checked once it has (#1771).
        assert!(
            made.unreconciled.iter().all(|p| p == "p3"),
            "only c's p3 can miss the push: {made:?}"
        );
        settled().await;
        assert!(has(&dbs[0], "orders") && has(&dbs[2], "orders") && !has(&dbs[1], "orders"));
        for &port in &ports {
            let mut s = schema(port).await;
            let list = s
                .list_tables(ListTablesRequest {})
                .await
                .unwrap()
                .into_inner()
                .tables;
            assert_eq!(list, ["orders", "users"], "node at {port}");
            let d = s
                .describe_table(DescribeTableRequest {
                    name: "orders".into(),
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(d.families.len(), 1);
        }
        // Rows of it, written and read through other nodes.
        for (row, port) in [(b"a1".as_slice(), ports[1]), (b"z1".as_slice(), ports[0])] {
            let mut w = put_row(std::str::from_utf8(row).unwrap(), "v");
            w.row.as_mut().unwrap().table = "orders".into();
            data(port)
                .await
                .mutate(super::proto::MutateRequest {
                    replication: 0,
                    writes: Some(w),
                    durability: 0,
                })
                .await
                .unwrap();
        }
        let in_file = |db: &pigeonhole::Pigeonhole, row: &[u8]| {
            db.table("orders")
                .unwrap()
                .open()
                .unwrap()
                .get(row, "f", b"q")
                .unwrap()
                .is_some()
        };
        assert!(in_file(&dbs[0], b"a1") && in_file(&dbs[2], b"z1"));
        // Refused: a create of an existing table, and one the map doesn't place without a
        // placement.
        let e = schema(ports[0])
            .await
            .create_table(create("orders", fams(&["f"]), None, false))
            .await
            .unwrap_err();
        assert_eq!(code(&e), "TableExists", "{e}");
        let e = schema(ports[0])
            .await
            .create_table(create("nowhere", fams(&["f"]), None, false))
            .await
            .unwrap_err();
        assert_eq!(code(&e), "InvalidArgument", "{e}");
        // A family added through node a.
        schema(ports[0])
            .await
            .create_table(create("orders", fams(&["f", "g"]), None, true))
            .await
            .unwrap();
        settled().await;
        for db in [&dbs[0], &dbs[2]] {
            let t = db.table("orders").unwrap().open().unwrap();
            assert!(t.families().contains(&"g"));
        }
        // Dropped through node b, and made again on p2 only.
        schema(ports[1])
            .await
            .drop_table(DropTableRequest {
                name: "orders".into(),
            })
            .await
            .unwrap();
        settled().await;
        assert!(!has(&dbs[0], "orders") && !has(&dbs[2], "orders"));
        schema(ports[1])
            .await
            .create_table(create("orders", fams(&["f"]), on(&[], &["p2"]), false))
            .await
            .unwrap();
        settled().await;
        assert!(has(&dbs[1], "orders") && !has(&dbs[0], "orders") && !has(&dbs[2], "orders"));
        // A create over the hand-made `collide` in p2: the map takes it over, and says so.
        schema(ports[0])
            .await
            .create_table(create("collide", fams(&["f"]), on(&[], &["p2"]), false))
            .await
            .unwrap();
        // b reconciles p2 to it at the writer's push (#1778).
        settled().await;
        let status = client(ports[1])
            .await
            .status(StatusRequest::default())
            .await
            .unwrap()
            .into_inner();
        let p2 = status.partitions.iter().find(|p| p.id == "p2").unwrap();
        assert_eq!(p2.adopted_tables, ["collide"], "{p2:?}");
        assert_eq!(p2.unmapped_tables, ["manual"], "{p2:?}");
        assert!(p2.reconcile_errors.is_empty(), "{p2:?}");
        assert!(has(&dbs[1], "manual"));
        // Concurrent schema changes through every node (D317 amendment 1): twelve creates
        // at once, four through each node, all land, and every node ends with the same map,
        // with no divergence. Before the single writer, two entry nodes' compare-and-sets
        // each made the same next version, and one table was lost.
        //
        // The writer makes them one at a time, so the last waits behind the other eleven
        // (about 35 ms each on a Mac, in a staircase). On a loaded runner that passed the
        // test default's 5 s request timeout (#2121, Windows CI), so this test's nodes take
        // 30 s (`three_nodes_at`'s `request_timeout`). Each create is sent once, never again:
        // a resend could re-create a table the bug lost after an `OutcomeUnknown` (simp724).
        let mut tasks = tokio::task::JoinSet::new();
        for i in 0..12usize {
            let (port, part) = (ports[i % 3], ["p1", "p2", "p3"][i % 3]);
            let req = create(&format!("c{i}"), fams(&["f"]), on(&[], &[part]), false);
            tasks.spawn(async move { (i, schema(port).await.create_table(req).await) });
        }
        while let Some(done) = tasks.join_next().await {
            let (i, r) = done.unwrap();
            r.unwrap_or_else(|e| panic!("create c{i}: {e}"));
        }
        let mut maps = Vec::new();
        for &port in &ports {
            eventually("every node to take the last map", async || {
                version(port).await == version(ports[0]).await
            })
            .await;
            let m = client(port)
                .await
                .get_map(GetMapRequest {})
                .await
                .unwrap()
                .into_inner();
            let s = client(port)
                .await
                .status(StatusRequest::default())
                .await
                .unwrap()
                .into_inner();
            assert!(s.divergent.is_empty(), "{s:?}");
            maps.push(m);
        }
        assert!(maps.windows(2).all(|w| w[0] == w[1]), "{maps:?}");
        for i in 0..12 {
            let name = format!("c{i}");
            assert!(maps[0].tables.iter().any(|t| t.name == name), "{name}");
            assert!(has(&dbs[i % 3], &name), "{name} in its partition");
        }
    });
    for db in dbs {
        let _ = db.close();
    }
}

#[test]
fn a_writer_that_restarts_with_a_map_sets_none_until_it_has_its_peers_maps() {
    // simp724's N4 on #1720: the synced gate, held. `start_sync` gives what runs once the
    // node serves; until that has run (here: until the test runs it), the writer refuses to
    // set a map, as a writer back from a forced recovery must until it has the forced map.
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: [u16; 3] = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
    let dir = test_dir();
    super::write_map(&dir, &super::map::canonical_json(&the_map(1, &ports))).unwrap();
    // a, the writer, restarts with version 1 on disk; b and c are down.
    let a = node(&dir, "a");
    let mut listeners = listeners.into_iter();
    let _stop = serve(&rt, &a, listeners.next().unwrap());
    let start = super::start_sync(&a, 1).expect("a node with a map syncs at start");
    let set = |version: u64| SetMapRequest {
        copies: Vec::new(),
        force: false,
        expected_map_version: version - 1,
        map: Some(the_map(version, &ports)),
    };
    rt.block_on(async {
        let e = client(ports[0]).await.set_map(set(2)).await.unwrap_err();
        assert_eq!(code(&e), "PartitionUnavailable", "{e:?}");
        assert!(e.message().contains("still taking"), "{e:?}");
        assert_eq!(version(ports[0]).await, 1);
    });
    // The sync runs (its peers are down: each fetch times out), and the gate opens.
    rt.block_on(async {
        start();
        eventually("node a to finish its start", async || {
            client(ports[0]).await.set_map(set(2)).await.is_ok()
        })
        .await;
        assert_eq!(version(ports[0]).await, 2);
    });
}

#[test]
fn a_forced_map_replaces_a_writer_thats_down_and_the_old_writer_follows_it() {
    // D317 amendment 1's recovery: with the writer (a, the smallest id) down, schema calls
    // can't be made; `set-map --force` at another node sets a map without a, above every
    // reachable node's version, and b becomes the writer. A forced map that still names the
    // down writer is refused. When a comes back with its old map, it takes the forced one
    // from its peers and changes no map itself: a schema call through it reaches b.
    use super::proto::{CreateTableRequest, FamilySpec, TablePlacementRequest};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listeners: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: [u16; 3] = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
    let map = three_way(&ports);
    let dirs = [test_dir(), test_dir(), test_dir()];
    let limits = crate::serve::server_tests::limits();
    let mut stops = Vec::new();
    let mut dbs = Vec::new();
    for ((l, dir), (id, p)) in
        listeners
            .into_iter()
            .zip(&dirs)
            .zip([("a", "p1"), ("b", "p2"), ("c", "p3")])
    {
        super::write_map(dir, &super::map::canonical_json(&map)).unwrap();
        let (stop, db) = data_node_full(&rt, dir, id, Some(p), l, "", limits, None, false);
        stops.push(Some(stop));
        dbs.push(db);
    }
    let create = |name: &str, partition: &str| CreateTableRequest {
        name: name.into(),
        families: vec![FamilySpec {
            name: "f".into(),
            ..Default::default()
        }],
        if_missing: false,
        placement: Some(TablePlacementRequest {
            group: String::new(),
            splits: Vec::new(),
            partitions: vec![partition.into()],
        }),
    };
    let schema = |port: u16| async move {
        let channel = tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        super::proto::schema_client::SchemaClient::new(channel)
    };
    let args = |port: u16| super::cli::NodeArgs {
        own: None,
        node: format!("http://127.0.0.1:{port}"),
        token_file: None,
        ca: None,
    };
    rt.block_on(async {
        // Through c, made by a.
        schema(ports[2])
            .await
            .create_table(create("t0", "p3"))
            .await
            .unwrap();
    });
    // The writer stops.
    let _ = stops[0].take().unwrap().send(());
    let a_db = dbs[0].take();
    rt.block_on(stopped(ports[0]));
    // Held for a's restart, so a parallel test's node can't take it meanwhile (#2309).
    let held = HeldPort::take(ports[0]);
    rt.block_on(async {
        let e = schema(ports[2])
            .await
            .create_table(create("t1", "p3"))
            .await
            .unwrap_err();
        assert_eq!(code(&e), "PartitionUnavailable", "{e}");
        let current = client(ports[1])
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        // A forced map that still names a as its writer is refused, and changes nothing.
        let Err(e) = super::cli::set_map(&args(ports[1]), current.clone(), true, Vec::new()).await
        else {
            panic!("a forced map naming a writer that's down was set");
        };
        assert!(format!("{e:?}").contains("can't be"), "{e:?}");
        // Without a: p1 moves to b at a new epoch; the version comes out above every
        // reachable node's, whatever the file says.
        let mut forced = current.clone();
        forced.map_version = 1;
        forced.nodes.retain(|n| n.id != "a");
        let history = |m: &ClusterMap, id: &str| {
            let p = m.partitions.iter().find(|p| p.id == id).unwrap();
            (p.epoch, p.history_epoch)
        };
        let p2 = history(&current, "p2");
        for p in &mut forced.partitions {
            if p.id == "p1" {
                p.node = "b".into();
                p.epoch += 1;
                // A history the caller claims is never taken (D317 ticket 6): p1 was
                // promoted, not copied.
                p.history_epoch = 0;
            }
        }
        // A forced map can't mark a copy: a copy is a planned move, through the writer.
        let e = client(ports[1])
            .await
            .set_map(SetMapRequest {
                copies: vec!["p1".into()],
                force: true,
                expected_map_version: 0,
                map: Some(forced.clone()),
            })
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument, "{e:?}");
        assert!(
            e.message().contains("can't mark a partition as copied"),
            "{e:?}"
        );
        let p1_epoch = history(&forced, "p1").0;
        let report = match super::cli::set_map(&args(ports[1]), forced, true, Vec::new()).await {
            Ok(r) => r,
            Err(e) => panic!("the forced map: {e:?}"),
        };
        // a couldn't be reached, so the forced epochs weren't checked against its map: the
        // report names it.
        assert_eq!(report.document["unchecked"], serde_json::json!(["a"]));
        let v = current.map_version + 1;
        // b sets it; c takes it by b's push (#1778).
        eventually("b and c to take the forced map", async || {
            (version(ports[1]).await, version(ports[2]).await) == (v, v)
        })
        .await;
        // p1's history restarts at its new epoch, on b and on c, which took b's push; p2's,
        // whose epoch didn't move, is kept.
        for &port in &ports[1..] {
            let m = client(port)
                .await
                .get_map(GetMapRequest {})
                .await
                .unwrap()
                .into_inner();
            assert_eq!(history(&m, "p1"), (p1_epoch, p1_epoch), "at {port}");
            assert_eq!(history(&m, "p2"), p2, "at {port}");
        }
        // Schema calls work again, through b, the writer now.
        schema(ports[2])
            .await
            .create_table(create("t1", "p3"))
            .await
            .unwrap();
        // c's file takes it at c's reconcile of b's push (#1778).
        eventually("p3's file on c to have t1", async || {
            dbs[2].as_ref().unwrap().tables().iter().any(|t| t == "t1")
        })
        .await;
    });
    // a comes back with its old map, takes the forced one, and follows it.
    let l = held.listen();
    let (stop, _) = data_node_full(&rt, &dirs[0], "a", Some("p1"), l, "", limits, a_db, true);
    stops[0] = Some(stop);
    rt.block_on(async {
        let newest = version(ports[1]).await;
        eventually("node a to take the forced map", async || {
            version(ports[0]).await == newest
        })
        .await;
        // It isn't the writer: a set-map there is refused, naming b.
        let at_a = client(ports[0])
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        let e = client(ports[0])
            .await
            .set_map(SetMapRequest {
                copies: Vec::new(),
                force: false,
                expected_map_version: at_a.map_version,
                map: Some(ClusterMap {
                    map_version: at_a.map_version + 1,
                    ..at_a.clone()
                }),
            })
            .await
            .unwrap_err();
        assert_eq!(code(&e), "WrongPartition", "{e:?}");
        assert!(e.message().contains("node b"), "{e:?}");
        // A schema call through a reaches b. b and c end on one map, none divergent. a,
        // no longer in the map, isn't pushed to and writes no map; its unconfirmed start
        // fence keeps it fetching its peers' maps, so it holds the forced map or b's later
        // one, never another (#1778).
        schema(ports[0])
            .await
            .create_table(create("t2", "p3"))
            .await
            .unwrap();
        let last = version(ports[1]).await;
        assert_eq!(last, newest + 1);
        let at_a = version(ports[0]).await;
        assert!(at_a == newest || at_a == last, "a at map {at_a}");
        let mut maps = Vec::new();
        for &port in &ports[1..] {
            eventually("every node to take the last map", async || {
                version(port).await == last
            })
            .await;
            let s = client(port)
                .await
                .status(StatusRequest::default())
                .await
                .unwrap()
                .into_inner();
            assert!(s.divergent.is_empty(), "{s:?}");
            maps.push(
                client(port)
                    .await
                    .get_map(GetMapRequest {})
                    .await
                    .unwrap()
                    .into_inner(),
            );
        }
        assert!(maps.windows(2).all(|w| w[0] == w[1]), "{maps:?}");
        assert!(maps[0].tables.iter().any(|t| t.name == "t2"));
        assert!(!maps[0].nodes.iter().any(|n| n.id == "a"));
    });
    for db in dbs.into_iter().flatten() {
        let _ = db.close();
    }
}

#[test]
fn a_forced_map_never_reuses_an_epoch_its_node_or_a_reachable_one_has_used() {
    // simp724's F1 and F2 on #1729: a forced map's `history_epoch` is derived against the
    // receiving node's map, so its epochs must be new. The node refuses one that goes back
    // or moves a partition at a kept epoch (F1); `set-map --force` refuses one below, or
    // moved at, an epoch a reachable node has, even when the receiving node is behind (F2).
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_stops, ports, _dbs) = three_nodes(&rt);
    let args = |port: u16| super::cli::NodeArgs {
        own: None,
        node: format!("http://127.0.0.1:{port}"),
        token_file: None,
        ca: None,
    };
    let with_p3 = |m: &ClusterMap, version: u64, node: &str, epoch: u64| {
        let mut m = m.clone();
        m.map_version = version;
        for p in &mut m.partitions {
            if p.id == "p3" {
                p.node = node.into();
                p.epoch = epoch;
                p.history_epoch = epoch;
            }
        }
        m
    };
    rt.block_on(async {
        let v1 = client(ports[0])
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        // b and c take a map that raised p3's epoch to 2; a doesn't, so it's behind.
        let v2 = with_p3(&v1, 2, "c", 2);
        for &port in &ports[1..] {
            client(port)
                .await
                .push_map(PushMapRequest {
                    map: Some(v2.clone()),
                })
                .await
                .unwrap();
        }
        let force_at = |port: u16, map: ClusterMap| async move {
            client(port)
                .await
                .set_map(SetMapRequest {
                    copies: Vec::new(),
                    force: true,
                    expected_map_version: 0,
                    map: Some(map),
                })
                .await
        };
        // F1, at b: p3's epoch can't go back to 1, and p3 can't move to a at epoch 2.
        for (map, why) in [
            (with_p3(&v2, 3, "c", 1), "epoch went back from 2 to 1"),
            (with_p3(&v2, 3, "a", 2), "without a new epoch"),
        ] {
            let e = force_at(ports[1], map).await.unwrap_err();
            assert_eq!(e.code(), tonic::Code::InvalidArgument, "{e:?}");
            assert!(e.message().contains(why), "{e:?}");
        }
        assert_eq!(version(ports[1]).await, 2, "nothing was set at b");
        // F2, at a, whose own map (p3 at 1 on c) accepts both: b's and c's don't.
        for (map, why) in [
            (with_p3(&v1, 3, "c", 1), "epoch went back from 2 to 1"),
            (with_p3(&v1, 3, "b", 2), "without a new epoch"),
        ] {
            assert_eq!(version(ports[0]).await, 1, "a is still behind");
            let Err(e) = super::cli::set_map(&args(ports[0]), map, true, Vec::new()).await else {
                panic!("a forced map reusing an epoch b and c have was set ({why})");
            };
            let e = format!("{e:?}");
            assert!(
                e.contains("has a newer placement than the forced map"),
                "{e}"
            );
            assert!(e.contains(why), "{e}");
        }
        for &port in &ports {
            assert!(version(port).await <= 2, "no forced map was set");
        }
        // An epoch above every node's is set, and nothing is unchecked: all three answered.
        let r = super::cli::set_map(&args(ports[0]), with_p3(&v1, 3, "b", 3), true, Vec::new())
            .await
            .unwrap();
        assert_eq!(r.document["unchecked"], serde_json::json!([]));
        let m = client(ports[2])
            .await
            .get_map(GetMapRequest {})
            .await
            .unwrap()
            .into_inner();
        let p3 = m.partitions.iter().find(|p| p.id == "p3").unwrap();
        assert_eq!((p3.node.as_str(), p3.epoch, p3.history_epoch), ("b", 3, 3));
    });
}

mod admin;
mod backup;
mod charge;
mod close;
mod fallback;
mod feed;
mod fence;
mod idle;
mod indexes;
mod mcp;
mod memory;
mod metrics;
mod moving;
mod open;
mod range_moves;
mod replicas;
mod replication;
mod restore;
mod several;
mod spanning;
mod stamp;
mod upload;
