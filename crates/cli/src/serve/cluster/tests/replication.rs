//! D335: a node's replication listener (`--cluster-replication-listen`), as the map's
//! `replication_address` names it: c owns p3 and listens for replication apart, a follows
//! p3, and b only grants.

use super::fallback::{Restartable, follow_p3};
use super::replicas::{FOLLOW, copy_of, copy_why, node_runtime, owned_row, put_in};
use super::*;
use crate::serve::proto::{GetMapRequest, ReplicaState, SetMapRequest, StatusRequest};

/// Sets node `id`'s `replication_address` to `to` through the writer at `port`: the
/// writer's answer.
async fn name_replication(port: u16, id: &str, to: &str) -> Result<(), tonic::Status> {
    let mut m = client(port)
        .await
        .get_map(GetMapRequest {})
        .await?
        .into_inner();
    let expected = m.map_version;
    m.map_version += 1;
    m.nodes
        .iter_mut()
        .find(|n| n.id == id)
        .expect("the node is in the map")
        .replication_address = to.to_owned();
    client(port)
        .await
        .set_map(SetMapRequest {
            force: false,
            expected_map_version: expected,
            map: Some(m),
            copies: Vec::new(),
        })
        .await
        .map(|_| ())
}

/// What the node at `port` reports of its replication listener.
async fn reported(port: u16) -> String {
    client(port)
        .await
        .status(StatusRequest::default())
        .await
        .unwrap()
        .into_inner()
        .replication_listen
}

/// The address the replica copies of the node in `dir` last followed through.
fn last_dial(dir: &Path) -> Option<String> {
    crate::serve::replica::DIALS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .rev()
        .find(|(d, _)| d == dir)
        .map(|(_, a)| a.clone())
}

/// Every address the replica copies of the node in `dir` followed through.
fn dials(dir: &Path) -> Vec<String> {
    crate::serve::replica::DIALS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .filter(|(d, _)| d == dir)
        .map(|(_, a)| a.clone())
        .collect()
}

/// Waits for a's copy of p3 to follow c past a new write, dialed through `through`.
async fn follows_through(ports: &[u16], a_dir: &Path, row: &str, through: &str) {
    // c serving p3 on its lease first: after a restart, once its peers grant it.
    eventually_why(
        FOLLOW,
        "c to serve p3 on its lease",
        async || match owned_row(ports[2], "p3").await {
            Some(lp) if lp.lease_remaining_ms > 0 => Ok(()),
            other => Err(format!("{other:?}")),
        },
    )
    .await;
    let written = put_in(ports[1], "r", row).await;
    eventually_why(
        FOLLOW,
        "a's copy of p3 to follow c through it",
        async || {
            let lp = copy_of(ports[0], "p3").await;
            let last = last_dial(a_dir);
            if lp.as_ref().is_some_and(|lp| {
                lp.replica_state() == ReplicaState::Following && lp.replica_applied_seqno >= written
            }) && last.as_deref() == Some(through)
            {
                return Ok(());
            }
            Err(format!(
                "past {written} through {through}, last dialed {last:?}: {}",
                copy_why(lp.as_ref())
            ))
        },
    )
    .await;
}

/// The writer names a node's replication listener only as the node reports it: not at
/// another address, and not for a node without one (as an older build reports none). Once
/// named, a's follower dials it. When c restarts without the flag, a's follower can't reach
/// it, falls back to c's address, which serves replication too, and goes on following.
#[test]
fn followers_dial_the_replication_listener_the_writer_named_and_fall_back_without_it() {
    let client = node_runtime();
    let mut repl = 0;
    let mut nodes = Restartable::start_then(|dirs| repl = replication_on(&dirs[2]));
    let repl = format!("127.0.0.1:{repl}");
    let (ports, a_dir) = (nodes.ports.clone(), nodes.dirs[0].clone());
    let c_address = format!("127.0.0.1:{}", ports[2]);
    follow_p3(&client, &ports);
    client.block_on(async {
        assert_eq!(reported(ports[2]).await, repl);
        assert_eq!(reported(ports[1]).await, "");
        // Another address than c reports: refused.
        let e = name_replication(ports[0], "c", "127.0.0.1:1")
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::FailedPrecondition, "{e:?}");
        assert!(
            e.message().contains("reports its replication listener at"),
            "{e:?}"
        );
        // A node without a listener: refused.
        let e = name_replication(ports[0], "b", &repl).await.unwrap_err();
        assert_eq!(e.code(), tonic::Code::FailedPrecondition, "{e:?}");
        assert!(
            e.message().contains("reports no replication listener"),
            "{e:?}"
        );
        // What c reports: taken.
        name_replication(ports[0], "c", &repl).await.unwrap();
    });
    // a's follower dials c's replication listener once it dials again (here a restarted).
    nodes.restart(0, &client);
    client.block_on(follows_through(&ports, &a_dir, "k2", &repl));
    // c restarted without the flag: a falls back to c's address and follows on.
    nodes.restart(2, &client);
    client.block_on(async {
        assert_eq!(reported(ports[2]).await, "");
        follows_through(&ports, &a_dir, "k3", &c_address).await;
    });
}

/// A follower on a build before the replication listener ignores the map's
/// `replication_address` and dials the owner's address, which serves replication as well
/// as the listener does.
#[test]
fn an_old_style_follower_follows_through_the_owners_address() {
    let client = node_runtime();
    let mut repl = 0;
    let mut a_dir = PathBuf::new();
    let nodes = Restartable::start_then(|dirs| {
        repl = replication_on(&dirs[2]);
        a_dir = dirs[0].clone();
        super::super::seams::IGNORE_REPLICATION_ADDRESS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(dirs[0].clone());
    });
    let repl = format!("127.0.0.1:{repl}");
    let ports = nodes.ports.clone();
    let c_address = format!("127.0.0.1:{}", ports[2]);
    client.block_on(async {
        eventually_why(FOLLOW, "the writer to name c's listener", async || {
            name_replication(ports[0], "c", &repl)
                .await
                .map_err(|e| e.message().to_owned())
        })
        .await;
    });
    follow_p3(&client, &ports);
    client.block_on(follows_through(&ports, &a_dir, "k2", &c_address));
    assert!(
        dials(&a_dir).iter().all(|d| *d == c_address),
        "{:?}",
        dials(&a_dir)
    );
    super::super::seams::IGNORE_REPLICATION_ADDRESS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|d| *d != a_dir);
}

/// simp724's S1 on #2352: the replication listener counts its connections apart from
/// `--listen`'s. With c's `--listen` at its cap (idle clients), a's follower, restarted, still
/// follows through c's replication listener.
#[test]
fn a_follower_follows_through_the_replication_listener_while_clients_fill_the_main_cap() {
    let client = node_runtime();
    let mut repl = 0;
    let mut nodes = Restartable::start_then(|dirs| repl = replication_on(&dirs[2]));
    let repl = format!("127.0.0.1:{repl}");
    let (ports, a_dir) = (nodes.ports.clone(), nodes.dirs[0].clone());
    follow_p3(&client, &ports);
    // A channel to c opened before the flood, to write through.
    let writes = client.block_on(async {
        name_replication(ports[0], "c", &repl).await.unwrap();
        tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", ports[2]))
            .unwrap()
            .connect()
            .await
            .unwrap()
    });
    // a stopped first: its own connections to c (its follow, its peers') close and give
    // their places back before the flood takes them.
    nodes.stop(0, &client);
    let held = || {
        SERVED
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(p, _)| *p == ports[2])
            .map_or(0, |(_, c)| c.open())
    };
    // c's --listen at its cap (the harness's 64): idle clients hold every place, dialed until
    // c has accepted 64 (a dial returns before its accept loop counts it).
    let mut flood: Vec<tonic::transport::Channel> = Vec::new();
    client.block_on(eventually_why(
        FOLLOW,
        "the flood to fill c's --listen",
        async || {
            let n = held();
            // Full, and still full a moment later: a's own connections, closing since its
            // stop, have given their places back by then.
            if n >= 64 {
                tokio::time::sleep(Duration::from_millis(300)).await;
                if held() >= 64 {
                    return Ok(());
                }
            }
            for _ in held()..64 {
                if let Ok(c) = tonic::transport::Endpoint::from_shared(format!(
                    "http://127.0.0.1:{}",
                    ports[2]
                ))
                .unwrap()
                .connect()
                .await
                {
                    flood.push(c);
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            Err(format!(
                "{} of 64 ({} flood connections)",
                held(),
                flood.len()
            ))
        },
    ));
    nodes.start_again(0);
    client.block_on(async {
        let mut w = put_row("k2", "v");
        w.row.as_mut().unwrap().table = "r".into();
        // A clone: the connection stays open, holding its place, until the test ends.
        let written = crate::serve::proto::data_client::DataClient::new(writes.clone())
            .mutate(crate::serve::proto::MutateRequest {
                replication: 0,
                writes: Some(w),
                durability: 0,
            })
            .await
            .unwrap()
            .into_inner()
            .commit
            .map_or(0, |c| c.seqno);
        eventually_why(
            FOLLOW,
            "a's copy to follow c through its listener",
            async || {
                let lp = copy_of(ports[0], "p3").await;
                let last = last_dial(&a_dir);
                if lp.as_ref().is_some_and(|lp| {
                    lp.replica_state() == ReplicaState::Following
                        && lp.replica_applied_seqno >= written
                }) && last.as_deref() == Some(repl.as_str())
                {
                    return Ok(());
                }
                Err(format!(
                    "past {written}, last dialed {last:?}: {}",
                    copy_why(lp.as_ref())
                ))
            },
        )
        .await;
    });
    // Still full: the follow went through the replication listener's own places, not one a
    // flood connection gave back.
    let still = held();
    assert!(still >= 64, "c's --listen gave places back: {still} of 64");
    drop((flood, writes));
}
