//! `phdb promote` (#1436): a replica's file becomes a primary that takes writes; a file
//! that isn't a replica's is refused, and so is `phdb serve --replica-of` on one with tables;
//! a replica's memory store pinned to another model fails the start (#1618).
#![cfg(feature = "serve")]

mod common;

use std::path::PathBuf;

use common::{TempDir, phdb};
use pigeonhole::{Family, FeedRetention, Options, Pigeonhole};
use serde_json::Value;

fn options() -> Options {
    Options::default().shards(1).pin_threads(false)
}

/// A primary with a few rows, and a replica of it bootstrapped as `phdb serve --replica-of`
/// does: a copy of one durable snapshot, made a replica at that snapshot's feed token.
fn replica(dir: &TempDir) -> (PathBuf, PathBuf) {
    replica_with(dir, |_| {})
}

/// [`replica`], with `more` run on the primary before its snapshot.
fn replica_with(dir: &TempDir, more: impl FnOnce(&Pigeonhole)) -> (PathBuf, PathBuf) {
    let primary = dir.path().join("primary.phdb");
    let db = Pigeonhole::open(
        &primary,
        options().change_feed(FeedRetention::bytes(16 << 20)),
    )
    .unwrap();
    let t = db
        .table("t")
        .unwrap()
        .family("f", Family::default())
        .create()
        .unwrap();
    for i in 0..5u32 {
        t.mutate(format!("r{i}").as_bytes())
            .put("f", b"q", b"v")
            .commit()
            .unwrap();
    }
    more(&db);
    db.flush().unwrap();
    let snap = db.durable_snapshot().unwrap();
    let token = db.feed().from_snapshot(&snap).open().unwrap().token();
    let copy = dir.path().join("replica.phdb");
    db.backup_at(&snap, &copy).unwrap();
    drop(snap);
    drop(t);
    db.close().unwrap();
    let r = Pigeonhole::open(&copy, options()).unwrap();
    r.begin_replication(&token).unwrap();
    r.close().unwrap();
    (primary, copy)
}

#[test]
fn promote_makes_a_replica_s_file_take_writes() {
    let dir = TempDir::new("promote");
    let (_, copy) = replica(&dir);
    let file = copy.to_str().unwrap();
    // A replica refuses writes until promoted.
    let r = Pigeonhole::open(&copy, options()).unwrap();
    let t = r.table("t").unwrap().open().unwrap();
    assert!(t.mutate(b"x").put("f", b"q", b"v").commit().is_err());
    drop(t);
    r.close().unwrap();

    let out = phdb(&["--format", "json", "promote", file]);
    assert_eq!(out.status, 0, "{out:?}");
    let doc: Value = serde_json::from_str(&out.stdout).unwrap();
    assert!(
        doc["primary_token"].as_str().is_some_and(|t| !t.is_empty()),
        "{doc}"
    );

    let r = Pigeonhole::open(&copy, options()).unwrap();
    let t = r.table("t").unwrap().open().unwrap();
    t.mutate(b"x").put("f", b"q", b"mine").commit().unwrap();
    assert_eq!(
        t.get(b"r3", "f", b"q").unwrap().map(|c| c.value().to_vec()),
        Some(b"v".to_vec())
    );
    drop(t);
    r.close().unwrap();

    // Promoted once: it's no replica now.
    let out = phdb(&["promote", file]);
    assert_eq!(out.status, 2, "{out:?}");
    assert!(out.stderr.contains("isn't a replica"), "{out:?}");
}

#[test]
fn replica_of_refuses_a_database_of_its_own() {
    let dir = TempDir::new("replica-of-own");
    let (primary, _) = replica(&dir);
    // It would be replaced by the bootstrap: refused before anything is served.
    let out = phdb(&[
        "serve",
        primary.to_str().unwrap(),
        "--listen",
        "127.0.0.1:0",
        // Each test's server needn't size its logs at start-up (ICR 0130).
        "--no-wal-preallocate",
        "--replica-of",
        "http://127.0.0.1:1",
    ]);
    assert_eq!(out.status, 2, "{out:?}");
    assert!(
        out.stderr.contains("isn't a replica and has tables"),
        "{out:?}"
    );
}

#[test]
fn a_replica_s_memory_store_pinned_to_another_model_fails_the_start() {
    // #1618 (cli692's D3): a replica whose copy already has the store opens it at startup,
    // so a pin mismatch stops `phdb serve` at once rather than failing its first recall. It
    // opens it read-only: nothing is created, and nothing writes.
    let dir = TempDir::new("replica-of-memory");
    let (_, copy) = replica_with(&dir, |db| {
        let model =
            pigeonhole_memory::EmbeddingModel::new("pinned", 4, pigeonhole::Element::F32).unwrap();
        let store = pigeonhole_memory::Store::create(
            db,
            "m",
            pigeonhole_memory::StoreOptions::new().embedding(model),
        )
        .unwrap();
        drop(store);
    });
    let out = phdb(&[
        "serve",
        copy.to_str().unwrap(),
        "--listen",
        "127.0.0.1:0",
        // Each test's server needn't size its logs at start-up (ICR 0130).
        "--no-wal-preallocate",
        "--replica-of",
        "http://127.0.0.1:1",
        "--memory",
        "m",
        "--memory-model",
        "other",
        "--memory-dim",
        "4",
    ]);
    assert_eq!(out.status, 2, "{out:?}");
    assert!(
        out.stderr
            .contains("memory store m is pinned to the embedding model \"pinned\", not \"other\""),
        "{out:?}"
    );
}

/// #2375 (cli692's question): `phdb promote` opens without mentioning the feed, so it
/// inherits the feed the replica's file records (D310's amendment). A promote of a copy
/// holding a replicated prepare keeps that feed, and the feed delivers the converted share's
/// decided commit.
#[test]
fn promote_of_a_fed_copy_holding_a_prepare_keeps_its_feed() {
    use std::time::Duration;

    use pigeonhole::Durability;
    use pigeonhole::replication::ReplicatedEvent;

    let dir = TempDir::new("promote-fed");
    let fed = || options().change_feed(FeedRetention::bytes(16 << 20));
    let primary = Pigeonhole::open(dir.path().join("primary.phdb"), fed()).unwrap();
    let mut feed = primary.feed().open().unwrap();
    feed.include_prepares().unwrap();
    let copy = dir.path().join("replica.phdb");
    let r = Pigeonhole::open(&copy, fed()).unwrap();
    let t = primary
        .table("t")
        .unwrap()
        .family("f", Family::default())
        .create()
        .unwrap();
    let mut txn = primary.transaction().unwrap();
    txn.put(&t, b"a", "f", b"q", b"x");
    txn.prepare(b"x", Durability::GroupSync).unwrap();
    let mut events = Vec::new();
    while feed
        .next_event(Duration::from_millis(200))
        .unwrap()
        .is_some()
    {
        events.push(feed.replicated().expect("an event was delivered"));
    }
    for chunk in events.chunk_by(|a: &ReplicatedEvent, b| !a.is_catalog() && !b.is_catalog()) {
        if chunk[0].is_catalog() {
            for c in chunk {
                r.apply_catalog(c, c.token()).unwrap();
            }
        } else {
            r.apply_replicated(chunk, chunk.last().unwrap().token())
                .unwrap();
        }
    }
    r.close().unwrap();
    drop(t);
    drop(feed);
    drop(primary);

    let out = phdb(&["promote", copy.to_str().unwrap()]);
    assert_eq!(out.status, 0, "{out:?}");
    let r = Pigeonhole::open(&copy, options()).unwrap();
    assert!(
        r.info().unwrap().feed.is_some(),
        "the recorded feed is kept"
    );
    let mut feed = r.feed().open().unwrap();
    r.decide(b"x", true).unwrap().unwrap();
    let mut commits = 0;
    while feed
        .next_event(Duration::from_millis(300))
        .unwrap()
        .is_some()
    {
        commits += 1;
    }
    assert_eq!(commits, 1, "the converted share's decided commit");
}
