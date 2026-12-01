//! The writer-lock handover (D265, for #620's automatic recovery): `Engine::close_for_reopen`
//! closes an instance keeping its writer lock and presence, and `Engine::open_with` reopens
//! the same path on them, so no other writer gets in between and no reader's last-one-out
//! cleanup runs; `Engine::wait_failed` blocks until the instance fails.

use crate::gate;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use pigeonhole_engine::{
    ArenaDiscard, Engine, EngineOptions, Error, FailureCause, FamilyOptions, ReadSpec, RowData,
    TableInfo, ValueRef, WriteBatch,
};
use pigeonhole_format::Durability;
use pigeonhole_io::{OpenOptions, VfsRef};
use pigeonhole_shm::{Presence, WriterLock};

const DB: &str = "/db/h.phdb";

fn options(vfs: VfsRef, shards: usize) -> EngineOptions {
    let mut o = EngineOptions::new(vfs);
    o.create_if_missing = true;
    o.shards = shards;
    o.pin_threads = false;
    o.compaction_threads = 0;
    o.memtable_budget = 4 << 20;
    o.wal.segment_size = 256 << 10;
    o.wal.spare_segments = 1;
    o
}

fn wal(stream: u32) -> PathBuf {
    pigeonhole_wal::stream_path(Path::new(DB), pigeonhole_format::StreamId(stream))
}

fn put(t: &TableInfo, row: &str) -> WriteBatch {
    let mut wb = WriteBatch::new();
    wb.put(
        t.id,
        t.families[0].id,
        row.as_bytes(),
        b"q",
        None,
        ValueRef::Bytes(b"v"),
    )
    .unwrap();
    wb
}

fn has(db: &Engine, t: &TableInfo, row: &str) -> bool {
    let snap = db.snapshot().unwrap();
    db.get(&snap, t.id, t.families[0].id, row.as_bytes(), b"q")
        .unwrap()
        .is_some()
}

/// Probes the file's lock bytes from a fresh handle: whether the writer byte is free, and
/// whether a presence taken now would be the last one out (no writer or reader present).
fn probe(vfs: &VfsRef) -> (bool, bool) {
    let mut opts = OpenOptions::read();
    opts.write = true;
    let file = vfs.open(Path::new(DB), opts).unwrap();
    let writer_free = match WriterLock::acquire(&file) {
        Ok(lock) => {
            drop(lock);
            true
        }
        Err(pigeonhole_shm::Error::WriterLocked) => false,
        Err(e) => panic!("{e}"),
    };
    let presence = Presence::acquire(&file).expect("the presence byte is shared");
    let last = presence.try_become_last().unwrap();
    drop(presence);
    (writer_free, last)
}

/// The shard owning `t`: commit to it and look at the stream the record went to.
fn shard_of(db: &Engine, t: &TableInfo) -> u32 {
    db.record_history(true);
    db.take_appended();
    db.commit(put(t, "probe"), Some(Durability::Buffered))
        .unwrap();
    u32::from(db.take_appended().last().expect("one record").stream)
}

/// A shard's WAL sync fails, the instance fails with `Io`, and the handover reopens it in
/// place: the writer byte is held throughout (a second writer is refused meanwhile), the
/// reopen replays what the WAL holds, and the new instance commits and closes cleanly.
#[test]
fn a_failed_instance_reopens_on_its_handover_with_the_writer_byte_held_throughout() {
    let (vfs, gate) = gate::vfs(1600);
    let db = Engine::open(Path::new(DB), options(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let s = shard_of(&db, &t);
    db.commit(put(&t, "before"), Some(Durability::Sync))
        .unwrap();
    gate.fail(&wal(s));
    let (db2, t2) = (Arc::clone(&db), Arc::clone(&t));
    let failed = gate::within(10, move || {
        db2.commit(put(&t2, "lost"), Some(Durability::Sync))
    })
    .expect("a commit with a failing sync hung");
    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(db.failure().map(|f| f.cause), Some(FailureCause::Io));

    let db2 = Arc::clone(&db);
    let (closed, handover) =
        gate::within(10, move || db2.close_for_reopen()).expect("close_for_reopen hung");
    assert!(
        closed.is_err(),
        "a failed instance's close is unclean: {closed:?}"
    );
    let handover = handover.expect("the locks were still held");
    assert_eq!(probe(&vfs), (false, false), "held by the handover");
    // Another writer cannot get in: the handover holds the writer byte.
    match Engine::open(Path::new(DB), options(Arc::clone(&vfs), 2)) {
        Err(Error::WriterLocked) => {}
        other => panic!("a second writer opened during the handover: {other:?}"),
    }
    assert_eq!(
        probe(&vfs),
        (false, false),
        "still held after the refused open"
    );
    // The disk still fails: the reopen's replay sync fails, and the handover comes back with
    // the error, the locks still held, so the retry needs no plain open (D265's budget).
    let handover = match Engine::open_with(Path::new(DB), options(Arc::clone(&vfs), 2), handover) {
        Err((Error::Io(_), handover)) => handover,
        Ok(_) => panic!("the reopen succeeded on a failing disk"),
        Err((e, _)) => panic!("unexpected reopen error: {e:?}"),
    };
    assert_eq!(probe(&vfs), (false, false), "held across the failed reopen");
    // Another path is refused, and the handover comes back too.
    let handover = match Engine::open_with(
        Path::new("/db/other.phdb"),
        options(Arc::clone(&vfs), 2),
        handover,
    ) {
        Err((Error::InvalidArgument(_), handover)) => handover,
        other => panic!("another path was accepted: {:?}", other.map(|_| ())),
    };
    gate.heal(&wal(s));
    let reopened = Engine::open_with(Path::new(DB), options(Arc::clone(&vfs), 2), handover)
        .map_err(|(e, _)| e)
        .expect("reopen on the handover");
    assert_eq!(probe(&vfs), (false, false), "held by the reopened instance");
    assert!(!reopened.is_failed());
    let t = reopened.table("t").expect("the table survives");
    assert!(
        has(&reopened, &t, "probe"),
        "a Buffered commit before the failure"
    );
    assert!(
        has(&reopened, &t, "before"),
        "a Sync commit before the failure"
    );
    reopened
        .commit(put(&t, "after"), Some(Durability::Sync))
        .unwrap();
    assert!(has(&reopened, &t, "after"));
    drop(db);
    gate::within(10, move || reopened.close())
        .expect("close hung")
        .expect("the reopened instance closes cleanly");
    assert_eq!(probe(&vfs), (true, true), "released by the clean close");
    // The clean close released everything: a plain open works.
    let again = Engine::open(Path::new(DB), options(vfs, 2)).unwrap();
    let t = again.table("t").unwrap();
    assert!(has(&again, &t, "after"));
    again.close().unwrap();
}

/// A healthy instance's handover works too, and dropping a handover releases the locks as a
/// close would.
#[test]
fn a_dropped_handover_releases_the_locks() {
    let (vfs, _gate) = gate::vfs(1601);
    let db = Engine::open(Path::new(DB), options(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    db.commit(put(&t, "row"), Some(Durability::Sync)).unwrap();
    let (closed, handover) = db.close_for_reopen();
    closed.expect("a healthy instance closes cleanly");
    let handover = handover.expect("the locks were still held");
    assert!(matches!(
        Engine::open(Path::new(DB), options(Arc::clone(&vfs), 2)),
        Err(Error::WriterLocked)
    ));
    assert_eq!(probe(&vfs), (false, false));
    drop(handover);
    assert_eq!(
        probe(&vfs),
        (true, true),
        "a dropped handover releases the writer byte and the presence"
    );
    let again = Engine::open(Path::new(DB), options(vfs, 2)).expect("open after the drop");
    let t = again.table("t").unwrap();
    assert!(has(&again, &t, "row"), "the clean close kept the data");
    again.close().unwrap();
}

/// A reader process attached before the handover: its old snapshot expires with the new
/// generation (D148), and a new snapshot reads what the reopened writer commits.
#[test]
fn a_reader_attached_before_the_handover_reads_the_new_generation() {
    let (vfs, _gate) = gate::vfs(1602);
    let db = Engine::open(Path::new(DB), options(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    db.commit(put(&t, "old"), Some(Durability::Sync)).unwrap();
    let reader = Engine::open_reader(Path::new(DB), options(Arc::clone(&vfs), 2)).unwrap();
    let rt = reader.table("t").unwrap();
    let old_snap = reader.snapshot().unwrap();
    assert!(
        reader
            .get(&old_snap, rt.id, rt.families[0].id, b"old", b"q")
            .unwrap()
            .is_some()
    );

    let (closed, handover) = db.close_for_reopen();
    closed.unwrap();
    let reopened = Engine::open_with(
        Path::new(DB),
        options(Arc::clone(&vfs), 2),
        handover.unwrap(),
    )
    .map_err(|(e, _)| e)
    .unwrap();
    let t = reopened.table("t").unwrap();
    reopened
        .commit(put(&t, "new"), Some(Durability::Sync))
        .unwrap();

    assert!(matches!(
        reader.get(&old_snap, rt.id, rt.families[0].id, b"old", b"q"),
        Err(Error::SnapshotExpired)
    ));
    let snap = reader.snapshot().expect("re-attach to the new generation");
    for row in ["old", "new"] {
        assert!(
            reader
                .get(&snap, rt.id, rt.families[0].id, row.as_bytes(), b"q")
                .unwrap()
                .is_some(),
            "{row} through the new generation"
        );
    }
    drop((snap, old_snap));
    reader.close().unwrap();
    drop(db);
    reopened.close().unwrap();
}

/// `wait_failed` returns at a failure, at its deadline on a healthy instance, and once the
/// instance closed.
#[test]
fn wait_failed_returns_at_a_failure_at_the_deadline_and_at_the_close() {
    /// Returns once a thread is blocked in `db`'s `wait_failed` (#2306): the failure or the
    /// close that follows then wakes a waiter, where one that hadn't started waiting yet
    /// would get the same answer at once and show nothing.
    fn blocked(db: &Engine) {
        let until = Instant::now() + Duration::from_secs(10);
        while db.failure_waiters() == 0 {
            assert!(Instant::now() < until, "no thread waits in wait_failed");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    let (vfs, gate) = gate::vfs(1603);
    let db = Engine::open(Path::new(DB), options(vfs, 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let s = shard_of(&db, &t);
    let started = Instant::now();
    assert!(!db.wait_failed(started + Duration::from_millis(50)));
    assert!(started.elapsed() >= Duration::from_millis(50));

    let db2 = Arc::clone(&db);
    let waiter =
        std::thread::spawn(move || db2.wait_failed(Instant::now() + Duration::from_secs(30)));
    blocked(&db);
    gate.fail(&wal(s));
    let (db2, t2) = (Arc::clone(&db), Arc::clone(&t));
    let _ = gate::within(10, move || {
        db2.commit(put(&t2, "lost"), Some(Durability::Sync))
    })
    .expect("a commit with a failing sync hung");
    let woke = gate::within(10, move || waiter.join().unwrap()).expect("wait_failed did not wake");
    assert!(woke, "a failure wakes the wait");
    assert!(
        db.wait_failed(Instant::now() + Duration::from_secs(30)),
        "already failed"
    );

    let db2 = Arc::clone(&db);
    let _ = gate::within(10, move || db2.close()).expect("close hung");
    // Closed: a wait on a healthy-looking question still ends.
    let (vfs2, _g) = gate::vfs(1604);
    let healthy = Engine::open(Path::new("/db/other.phdb"), options(vfs2, 1)).unwrap();
    let h2 = Arc::clone(&healthy);
    let waiter =
        std::thread::spawn(move || h2.wait_failed(Instant::now() + Duration::from_secs(30)));
    blocked(&healthy);
    healthy.close().unwrap();
    let woke =
        gate::within(10, move || waiter.join().unwrap()).expect("the close did not end the wait");
    assert!(!woke, "a close ends the wait with false");
    // A reader handle: never fails, and its wait ends at its close too.
    let (vfs3, _g) = gate::vfs(1607);
    let writer = Engine::open(Path::new(DB), options(Arc::clone(&vfs3), 1)).unwrap();
    let reader = Engine::open_reader(Path::new(DB), options(vfs3, 1)).unwrap();
    let r2 = Arc::clone(&reader);
    let waiter =
        std::thread::spawn(move || r2.wait_failed(Instant::now() + Duration::from_secs(30)));
    blocked(&reader);
    reader.close().unwrap();
    let woke = gate::within(10, move || waiter.join().unwrap())
        .expect("the reader's close did not end the wait");
    assert!(!woke);
    writer.close().unwrap();
}

/// A `close_for_reopen` that finds a `close` under way does not take the locks from a live
/// instance (perf287's review of #788 reproduced the handover of a live instance's locks):
/// it waits for that close and reports no handover, and the close that started first
/// releases the locks when it ends.
#[test]
fn a_handover_asked_for_during_a_close_waits_for_it_and_gets_none() {
    let (vfs, gate) = gate::vfs(1608);
    let db = Engine::open(Path::new(DB), options(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let s = shard_of(&db, &t);
    db.commit(put(&t, "row"), Some(Durability::Buffered))
        .unwrap();
    // The close's final sync of shard `s` is held: the close is under way, not finished.
    gate.hold(&wal(s));
    let db2 = Arc::clone(&db);
    let closer = std::thread::spawn(move || db2.close());
    gate.wait_held(&wal(s));
    let db2 = Arc::clone(&db);
    let second = std::thread::spawn(move || db2.close_for_reopen());
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !closer.is_finished(),
        "the first close finished under a held sync"
    );
    assert!(
        !second.is_finished(),
        "close_for_reopen returned while the close that started first was still running"
    );
    assert_eq!(
        probe(&vfs),
        (false, false),
        "the live instance keeps its locks"
    );
    gate.release();
    gate::within(10, move || closer.join().unwrap())
        .expect("the first close hung")
        .expect("a clean close");
    let (result, handover) =
        gate::within(10, move || second.join().unwrap()).expect("close_for_reopen hung");
    assert!(result.is_ok(), "{result:?}");
    assert!(handover.is_none(), "a loser got the locks");
    assert_eq!(
        probe(&vfs),
        (true, true),
        "the first close released the locks"
    );
    let again = Engine::open(Path::new(DB), options(vfs, 2)).unwrap();
    let t = again.table("t").unwrap();
    assert!(has(&again, &t, "row"));
    again.close().unwrap();
}

/// Application-owned mode has no handover: the application drives the shards.
#[test]
fn an_application_owned_engine_refuses_the_handover() {
    let (vfs, _gate) = gate::vfs(1605);
    let (db, mut shards) = Engine::open_application_owned(Path::new(DB), options(vfs, 1)).unwrap();
    let (refused, handover) = db.close_for_reopen();
    assert!(
        matches!(refused, Err(Error::InvalidArgument(_))),
        "{refused:?}"
    );
    assert!(handover.is_none());
    db.close().unwrap();
    while shards[0].closed().is_none() {
        shards[0].run_once(u64::MAX);
    }
    shards[0].closed().unwrap().unwrap();
}

/// With every shard dead the final close may have run before `close_for_reopen`: then the
/// locks are already released and the caller falls back to a plain open. Either way the
/// database reopens with its data.
#[test]
fn a_handover_after_every_shard_died_reopens_either_way() {
    let (vfs, gate) = gate::vfs(1606);
    let db = Engine::open(Path::new(DB), options(Arc::clone(&vfs), 1)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    db.commit(put(&t, "kept"), Some(Durability::Sync)).unwrap();
    gate.panic(&wal(0));
    let (db2, t2) = (Arc::clone(&db), Arc::clone(&t));
    let _ = gate::within(10, move || {
        db2.commit(put(&t2, "boom"), Some(Durability::Sync))
    })
    .expect("a commit to the panicked shard hung");
    assert_eq!(db.failure().map(|f| f.cause), Some(FailureCause::Panic));
    let db2 = Arc::clone(&db);
    let (closed, handover) =
        gate::within(10, move || db2.close_for_reopen()).expect("close_for_reopen hung");
    assert!(closed.is_err(), "{closed:?}");
    let reopened = match handover {
        Some(h) => Engine::open_with(Path::new(DB), options(Arc::clone(&vfs), 1), h)
            .map_err(|(e, _)| e)
            .unwrap(),
        None => Engine::open(Path::new(DB), options(Arc::clone(&vfs), 1)).unwrap(),
    };
    let t = reopened.table("t").unwrap();
    assert!(has(&reopened, &t, "kept"));
    drop(db);
    reopened.close().unwrap();
}

/// Fails the instance through shard `s`'s WAL and closes it for a reopen: the handover.
fn fail_and_close(
    db: &Arc<Engine>,
    t: &Arc<TableInfo>,
    gate: &gate::Gate,
    s: u32,
) -> pigeonhole_engine::Handover {
    gate.fail(&wal(s));
    let (db2, t2) = (Arc::clone(db), Arc::clone(t));
    let failed = gate::within(10, move || {
        db2.commit(put(&t2, "lost"), Some(Durability::Sync))
    })
    .expect("a commit with a failing sync hung");
    assert!(failed.is_err(), "{failed:?}");
    let db2 = Arc::clone(db);
    let (closed, handover) =
        gate::within(10, move || db2.close_for_reopen()).expect("close_for_reopen hung");
    assert!(
        closed.is_err(),
        "a failed instance's close is unclean: {closed:?}"
    );
    handover.expect("the locks were still held")
}

/// A closed instance releases its memory (D265, #620 PR 2a): `close_for_reopen` publishes an
/// empty view and empties the caches; the arenas are freed once the reopen supersedes the
/// region and no view from before the close lives, which here is deferred to the drop of a
/// snapshot taken before the failure. On an open instance the release is a no-op.
#[test]
fn a_closed_instance_releases_its_memory_once_no_view_outlives_it() {
    let (vfs, gate) = gate::vfs(1606);
    let mut o = options(Arc::clone(&vfs), 2);
    o.row_cache_bytes = 1 << 20;
    let db = Engine::open(Path::new(DB), o).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let s = shard_of(&db, &t);
    for i in 0..64 {
        db.commit(put(&t, &format!("sst{i:03}")), Some(Durability::Buffered))
            .unwrap();
    }
    db.flush().unwrap();
    for i in 0..64 {
        db.commit(put(&t, &format!("mem{i:03}")), Some(Durability::Buffered))
            .unwrap();
    }
    // Reads fill the block cache and, read twice, the row cache (latest single-version row
    // reads fill it, D201).
    let mut spec = ReadSpec::default();
    spec.versions = 1;
    for _ in 0..2 {
        for i in 0..64 {
            let row = format!("sst{i:03}");
            let found = db
                .read_row_latest_into(
                    t.id,
                    row.as_bytes(),
                    &[t.families[0].id],
                    &spec,
                    &mut RowData::default(),
                )
                .unwrap();
            assert!(found, "{row}");
        }
    }
    let before = db.memory_release();
    assert!(
        before.view_memtables > 0
            && before.view_ssts > 0
            && before.block_cache_bytes > 0
            && before.row_cache_bytes.is_some_and(|b| b > 0),
        "{before:?} {:?}",
        db.row_cache_stats()
    );
    assert_eq!(before.arenas, ArenaDiscard::Pending);
    db.release_memory();
    assert_eq!(db.memory_release(), before, "a no-op on an open instance");

    let snap = db.snapshot().unwrap();
    let handover = fail_and_close(&db, &t, &gate, s);
    let closed = db.memory_release();
    assert_eq!(
        (
            closed.view_memtables,
            closed.view_ssts,
            closed.row_cache_bytes
        ),
        (0, 0, Some(0)),
        "{closed:?}"
    );
    assert!(
        closed.block_cache_bytes < before.block_cache_bytes,
        "the snapshot's SST set keeps its index blocks pinned; the rest went: {closed:?}"
    );
    assert_eq!(
        closed.arenas,
        ArenaDiscard::Pending,
        "the region is still current and a view lives"
    );
    // An engine snapshot from before the close keeps reading (D148: writer snapshots never
    // expire): its view keeps the memtables and SSTs it lists, and the arenas are not
    // discarded while it lives.
    let reads = |what: &str| {
        for row in ["sst000", "mem063"] {
            assert!(
                db.get(&snap, t.id, t.families[0].id, row.as_bytes(), b"q")
                    .unwrap()
                    .is_some(),
                "{row} through the old snapshot {what}"
            );
        }
    };
    reads("after the close");

    gate.heal(&wal(s));
    let reopened = Engine::open_with(Path::new(DB), options(Arc::clone(&vfs), 2), handover)
        .map_err(|(e, _)| e)
        .expect("reopen on the handover");
    db.release_memory();
    assert_eq!(
        db.memory_release().arenas,
        ArenaDiscard::Pending,
        "a snapshot from before the close still lives"
    );
    reads("after the reopen");
    drop(snap);
    let released = db.memory_release();
    assert_eq!(released.arenas, ArenaDiscard::Discarded, "{released:?}");
    assert_eq!(released.block_cache_bytes, 0, "{released:?}");

    let t2 = reopened.table("t").unwrap();
    for i in 0..64 {
        assert!(has(&reopened, &t2, &format!("sst{i:03}")));
        assert!(has(&reopened, &t2, &format!("mem{i:03}")));
    }
    reopened
        .commit(put(&t2, "after"), Some(Durability::Sync))
        .unwrap();
    assert!(has(&reopened, &t2, "after"));
    drop(db);
    gate::within(10, move || reopened.close())
        .expect("close hung")
        .expect("the reopened instance closes cleanly");
    assert_eq!(probe(&vfs), (true, true));
}

/// With no view outliving the close, the arenas are freed by the release the reopen is
/// followed by, and a plain `close` releases nothing (engine-level callers may still read
/// through their snapshots, D148).
#[test]
fn the_arenas_are_freed_by_the_release_after_the_reopen() {
    let (vfs, gate) = gate::vfs(1607);
    let db = Engine::open(Path::new(DB), options(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let s = shard_of(&db, &t);
    for i in 0..32 {
        db.commit(put(&t, &format!("row{i:03}")), Some(Durability::Buffered))
            .unwrap();
    }
    let handover = fail_and_close(&db, &t, &gate, s);
    assert_eq!(db.memory_release().arenas, ArenaDiscard::Pending);
    gate.heal(&wal(s));
    let reopened = Engine::open_with(Path::new(DB), options(Arc::clone(&vfs), 2), handover)
        .map_err(|(e, _)| e)
        .unwrap();
    db.release_memory();
    let released = db.memory_release();
    assert_eq!(released.arenas, ArenaDiscard::Discarded, "{released:?}");
    assert_eq!((released.view_memtables, released.view_ssts), (0, 0));
    let t2 = reopened.table("t").unwrap();
    for i in 0..32 {
        assert!(has(&reopened, &t2, &format!("row{i:03}")));
    }
    drop(db);

    // A plain close keeps the view (unless a `close_for_reopen` races it: that call releases
    // after the close it waited for).
    let before = reopened.memory_release();
    assert!(before.view_memtables > 0, "{before:?}");
    gate::within(10, move || reopened.close())
        .expect("close hung")
        .unwrap();
}

/// A reader process across the release (perf287's R1 on #821): a `Role::Reader` engine's
/// snapshot from before the discard lists memtables in the old region's arenas. After the
/// reopen superseded the region and the discard zeroed them (the simulated region zeroes
/// as `madvise(MADV_REMOVE)` does), a read through that snapshot is `SnapshotExpired`,
/// never `Corrupt` and never a fault, and a new snapshot re-attaches to the new generation
/// and reads every row.
#[test]
fn a_reader_snapshot_from_before_the_discard_expires_and_a_new_one_reads_every_row() {
    let (vfs, gate) = gate::vfs(1608);
    let db = Engine::open(Path::new(DB), options(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let s = shard_of(&db, &t);
    // Memtables only: the reader reads them from the arenas.
    for i in 0..64 {
        db.commit(put(&t, &format!("row{i:03}")), Some(Durability::Buffered))
            .unwrap();
    }
    let reader = Engine::open_reader(Path::new(DB), options(Arc::clone(&vfs), 2)).unwrap();
    let rt = reader.table("t").unwrap();
    let old_snap = reader.snapshot().unwrap();
    let read = |snap: &pigeonhole_engine::Snapshot, row: &str| {
        reader.get(snap, rt.id, rt.families[0].id, row.as_bytes(), b"q")
    };
    for i in 0..64 {
        assert!(read(&old_snap, &format!("row{i:03}")).unwrap().is_some());
    }

    let handover = fail_and_close(&db, &t, &gate, s);
    gate.heal(&wal(s));
    let reopened = Engine::open_with(Path::new(DB), options(Arc::clone(&vfs), 2), handover)
        .map_err(|(e, _)| e)
        .unwrap();
    db.release_memory();
    let released = db.memory_release();
    assert_eq!(released.arenas, ArenaDiscard::Discarded, "{released:?}");
    for i in 0..64 {
        let row = format!("row{i:03}");
        match read(&old_snap, &row) {
            Err(Error::SnapshotExpired) => {}
            other => panic!("{row} through the old reader snapshot after the discard: {other:?}"),
        }
    }
    let snap = reader.snapshot().expect("re-attach to the new generation");
    for i in 0..64 {
        let row = format!("row{i:03}");
        assert!(
            read(&snap, &row).unwrap().is_some(),
            "{row} through the new generation"
        );
    }
    drop((snap, old_snap));
    reader.close().unwrap();
    drop(db);
    gate::within(10, move || reopened.close())
        .expect("close hung")
        .unwrap();
}

/// A `put` with a value of `len` bytes (to fill WAL segments).
fn put_sized(t: &TableInfo, row: &str, len: usize) -> WriteBatch {
    let mut wb = WriteBatch::new();
    wb.put(
        t.id,
        t.families[0].id,
        row.as_bytes(),
        b"q",
        None,
        ValueRef::Bytes(&vec![7u8; len]),
    )
    .unwrap();
    wb
}

/// A submitted WAL write of a failed shard still in flight on the I/O backend is waited for
/// by the close (#824): a spare segment's zero-fill (D35) is submitted by a background task
/// and never waited for, and a poisoned shard's final sync waits for nothing, so before the
/// fix `close_for_reopen` returned with the write in flight, and the reopened instance
/// could start a segment in the slot the write then landed on. Now the close returns only
/// once the write landed. The gate holds the stream file's submitted writes until the test
/// lets them land.
#[test]
fn the_close_waits_for_a_submitted_wal_write_still_in_flight() {
    let (vfs, gate) = gate::vfs(1609);
    let mut o = options(Arc::clone(&vfs), 2);
    // Past half a segment the spare preparation starts (D35); well short of a whole one, so
    // no rollover waits for the spare the gate holds back.
    o.wal.segment_size = 512 << 10;
    let db = Engine::open(Path::new(DB), o).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let s = shard_of(&db, &t);
    gate.hold_writes(&wal(s));
    // About 330 KiB of records: the preparation's zero-fill writes are submitted and held.
    for i in 0..300 {
        db.commit(
            put_sized(&t, &format!("row{i:03}"), 1 << 10),
            Some(Durability::Buffered),
        )
        .unwrap();
    }
    gate.wait_held_write(&wal(s));
    gate.fail(&wal(s));
    let (db2, t2) = (Arc::clone(&db), Arc::clone(&t));
    let failed = gate::within(10, move || {
        db2.commit(put(&t2, "lost"), Some(Durability::Sync))
    })
    .expect("a commit with a failing sync hung");
    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(db.failure().map(|f| f.cause), Some(FailureCause::Io));

    let (tx, rx) = std::sync::mpsc::channel();
    let db2 = Arc::clone(&db);
    std::thread::spawn(move || {
        let _ = tx.send(db2.close_for_reopen());
    });
    assert!(
        rx.recv_timeout(Duration::from_secs(3)).is_err(),
        "close_for_reopen returned with a submitted write of the stream still in flight (#824)"
    );
    assert!(!gate.held_writes().is_empty(), "the write is still held");
    gate.release_writes();
    let (closed, handover) = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("close_for_reopen did not return once the held writes landed");
    assert!(
        closed.is_err(),
        "a failed instance's close is unclean: {closed:?}"
    );
    let handover = handover.expect("the locks were still held");
    assert!(
        gate.held_writes().is_empty(),
        "nothing is in flight after the close"
    );

    gate.heal(&wal(s));
    let reopened = Engine::open_with(Path::new(DB), options(Arc::clone(&vfs), 2), handover)
        .map_err(|(e, _)| e)
        .expect("reopen on the handover");
    let t = reopened.table("t").unwrap();
    for i in 0..300 {
        assert!(has(&reopened, &t, &format!("row{i:03}")), "row{i:03}");
    }
    // The reopened stream prepares spares of its own, and rolls over onto them, without a
    // stale write landing on them.
    for i in 0..600 {
        reopened
            .commit(
                put_sized(&t, &format!("after{i:03}"), 1 << 10),
                Some(Durability::Buffered),
            )
            .unwrap();
    }
    reopened
        .commit(put(&t, "synced"), Some(Durability::Sync))
        .unwrap();
    drop(db);
    gate::within(10, move || reopened.close())
        .expect("close hung")
        .expect("the reopened instance closes cleanly");
    assert_eq!(probe(&vfs), (true, true));
    let again = Engine::open(Path::new(DB), options(vfs, 2)).unwrap();
    let t = again.table("t").unwrap();
    for row in ["row000", "row299", "after000", "after599", "synced"] {
        assert!(has(&again, &t, row), "{row} after the clean close");
    }
    again.close().unwrap();
}

/// perf287's R1 on #828: a plain `close` (and a second one racing it) returns, and
/// releases the writer lock, only once the stream's submitted writes landed: while a spare
/// zero-fill is held, an `Engine::open` of the path fails `WriterLocked` instead of getting
/// in under the write (which it did before the fix, on main and on #828's first head), and
/// both closes stay pending; after the release the closes return and an open succeeds.
#[test]
fn a_plain_close_releases_the_writer_lock_only_after_its_submitted_writes_landed() {
    let (vfs, gate) = gate::vfs(1610);
    let mut o = options(Arc::clone(&vfs), 2);
    o.wal.segment_size = 512 << 10;
    let db = Engine::open(Path::new(DB), o).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let s = shard_of(&db, &t);
    gate.hold_writes(&wal(s));
    for i in 0..300 {
        db.commit(
            put_sized(&t, &format!("row{i:03}"), 1 << 10),
            Some(Durability::Buffered),
        )
        .unwrap();
    }
    gate.wait_held_write(&wal(s));
    gate.fail(&wal(s));
    let (db2, t2) = (Arc::clone(&db), Arc::clone(&t));
    let failed = gate::within(10, move || {
        db2.commit(put(&t2, "lost"), Some(Durability::Sync))
    })
    .expect("a commit with a failing sync hung");
    assert!(failed.is_err(), "{failed:?}");

    // Two closes: whichever starts it, and one that finds it under way.
    let (tx, rx) = std::sync::mpsc::channel();
    for _ in 0..2 {
        let (db2, tx) = (Arc::clone(&db), tx.clone());
        std::thread::spawn(move || {
            let _ = tx.send(db2.close());
        });
    }
    assert!(
        rx.recv_timeout(Duration::from_secs(3)).is_err(),
        "a close returned with a submitted write of the stream still in flight (#824)"
    );
    match Engine::open(Path::new(DB), options(Arc::clone(&vfs), 2)) {
        Err(Error::WriterLocked) => {}
        other => panic!(
            "an open got in while a write of the closing instance was in flight: {:?}",
            other.map(|_| ())
        ),
    }
    // (No `probe` here: a last-one-out close holds the presence byte exclusive from the
    // final close until the release, so a shared probe is refused meanwhile.)
    gate.release_writes();
    for _ in 0..2 {
        let closed = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("a close did not return once the held writes landed");
        // The first close's outcome is unclean (a failed shard); the second finds it under
        // way and reports Ok, as before.
        let _ = closed;
    }
    assert_eq!(
        probe(&vfs),
        (true, true),
        "released after the writes landed"
    );
    gate.heal(&wal(s));
    drop(db);
    let again = Engine::open(Path::new(DB), options(Arc::clone(&vfs), 2)).unwrap();
    let t = again.table("t").unwrap();
    for i in 0..300 {
        assert!(has(&again, &t, &format!("row{i:03}")), "row{i:03}");
    }
    again.close().unwrap();
}

/// perf287's R2 on #828: an application-owned engine driven by one thread, with a spare
/// zero-fill held. Its final close waits for the stream's I/O on that driver thread, so
/// nothing polls the paused preparation meanwhile: the wait must not depend on it (before
/// the fix the preparation's own token deadlocked the close). The close stays pending while
/// the write is held and returns once it landed; the shard reports closed, and the lock
/// bytes are free.
#[test]
fn an_application_owned_close_on_one_driver_thread_waits_for_a_held_zero_fill() {
    let (vfs, gate) = gate::vfs(1611);
    let mut o = options(Arc::clone(&vfs), 1);
    o.wal.segment_size = 512 << 10;
    let (db, mut shards) = Engine::open_application_owned(Path::new(DB), o).unwrap();
    let mut shard = shards.remove(0);
    let (closed_tx, closed_rx) = std::sync::mpsc::channel();
    let driver = std::thread::spawn(move || {
        while shard.closed().is_none() {
            shard.run_once(u64::MAX);
        }
        let _ = closed_tx.send(shard.closed().unwrap());
    });
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    gate.hold_writes(&wal(0));
    for i in 0..300 {
        db.commit(
            put_sized(&t, &format!("row{i:03}"), 1 << 10),
            Some(Durability::Buffered),
        )
        .unwrap();
    }
    gate.wait_held_write(&wal(0));

    let (tx, rx) = std::sync::mpsc::channel();
    let db2 = Arc::clone(&db);
    std::thread::spawn(move || {
        let _ = tx.send(db2.close());
    });
    assert!(
        rx.recv_timeout(Duration::from_secs(3)).is_err(),
        "the close returned with a submitted write of the stream still in flight"
    );
    assert!(
        closed_rx.try_recv().is_err(),
        "the shard reported closed before the held write landed"
    );
    gate.release_writes();
    rx.recv_timeout(Duration::from_secs(10))
        .expect("the close did not return once the held write landed")
        .expect("a clean close");
    closed_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the shard did not report closed")
        .expect("the shard's close is clean");
    driver.join().unwrap();
    drop(db);
    assert_eq!(probe(&vfs), (true, true), "released after the write landed");
    let again = Engine::open(Path::new(DB), options(Arc::clone(&vfs), 1)).unwrap();
    let t = again.table("t").unwrap();
    for i in 0..300 {
        assert!(has(&again, &t, &format!("row{i:03}")), "row{i:03}");
    }
    again.close().unwrap();
}

/// A handover reopens only as the open it came from (simp724's G1 on #1570): an exclusive
/// writer lock can't become a read-only open's, nor a read-only open's shared lock a
/// writer's. Either is refused, and the handover comes back with its locks still held.
#[test]
fn a_handover_reopens_only_with_its_own_lock_mode() {
    let (vfs, _gate) = gate::vfs(1603);
    let db = Engine::open(Path::new(DB), options(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    db.commit(put(&t, "row"), Some(Durability::Sync)).unwrap();
    let (closed, handover) = db.close_for_reopen();
    closed.unwrap();
    let mut read_only = options(Arc::clone(&vfs), 2);
    read_only.read_only = true;
    let (e, handover) = Engine::open_with(Path::new(DB), read_only.clone(), handover.unwrap())
        .expect_err("an exclusive lock to a read-only open is refused");
    assert!(matches!(e, Error::InvalidArgument(_)), "{e:?}");
    // The writable reopen it came from still works on it.
    let db = Engine::open_with(Path::new(DB), options(Arc::clone(&vfs), 2), handover)
        .map_err(|(e, _)| e)
        .unwrap();
    db.close().unwrap();

    // The other way: a read-only open's handover to a writable open.
    let ro = Engine::open(Path::new(DB), read_only.clone()).unwrap();
    let (closed, handover) = ro.close_for_reopen();
    closed.unwrap();
    let (e, handover) = Engine::open_with(
        Path::new(DB),
        options(Arc::clone(&vfs), 2),
        handover.unwrap(),
    )
    .expect_err("a shared lock to a writable open is refused");
    assert!(matches!(e, Error::InvalidArgument(_)), "{e:?}");
    let ro = Engine::open_with(Path::new(DB), read_only, handover)
        .map_err(|(e, _)| e)
        .unwrap();
    assert!(has(&ro, &ro.table("t").unwrap(), "row"));
    ro.close().unwrap();
}
