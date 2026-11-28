//! Automatic recovery (`Options::auto_recover`, D265, ICR 0050, #620): a failed instance is
//! closed keeping its writer lock, reopened on it and swapped in behind every handle. On the
//! gate VFS (`tests/gate`), which fails, holds or panics one file's syncs.

mod gate;

use std::path::Path;
use std::sync::Arc;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use pigeonhole::{
    ErrorCode, FailureCause, Family, Options, Pigeonhole, ReaderOptions, Recovery, Table,
};
use pigeonhole_format::StreamId;
use pigeonhole_io::VfsRef;

const DB: &str = "/db/r.phdb";

fn options(vfs: VfsRef, recovery: Recovery) -> Options {
    Options::default()
        .shards(2)
        .pin_threads(false)
        .compaction_cores(1)
        .memtable_budget(4 << 20)
        .wal_segment_size(512 << 10)
        .write_stall_timeout(Duration::from_secs(10))
        .vfs(vfs)
        .auto_recover(recovery)
}

fn open(vfs: &VfsRef, recovery: Recovery) -> (Pigeonhole, Table) {
    let db = Pigeonhole::open(DB, options(Arc::clone(vfs), recovery)).unwrap();
    let t = db
        .table("t")
        .unwrap()
        .family("f", Family::default())
        .create_if_missing()
        .unwrap();
    (db, t)
}

fn wal(t: &Table, row: &[u8]) -> std::path::PathBuf {
    let shard = t.shard_of(row).expect("a writer's table");
    pigeonhole_wal::stream_path(Path::new(DB), StreamId(shard as u32))
}

fn put(t: &Table, row: &str) -> pigeonhole::Result<()> {
    t.mutate(row.as_bytes())
        .put("f", b"q", b"v")
        .commit()
        .map(|_| ())
}

/// A put with a value of `len` bytes (to fill WAL segments).
fn put_sized(t: &Table, row: &str, len: usize) -> pigeonhole::Result<()> {
    t.mutate(row.as_bytes())
        .put("f", b"q", &vec![7u8; len])
        .commit()
        .map(|_| ())
}

/// Holds the submitted writes of the stream `row`'s shard logs to (a new table is one
/// tablet on one shard, so every row lands there), then writes past half a segment on it
/// (about 330 KiB of 512 KiB, well short of a whole one: a rollover would wait for the held
/// spare and hang the fill) so its spare preparation (D35) submits a zero-fill, which stays
/// held: the shard's next close waits for it (#824), so a recovery is held at the failed
/// engine's close until `Gate::release_writes`.
fn hold_recovery(gate: &gate::Gate, t: &Table, row: &str) {
    let path = wal(t, row.as_bytes());
    gate.hold_writes(&path);
    for i in 0..300 {
        put_sized(t, &format!("fill{i:03}"), 1 << 10).unwrap();
    }
    gate.wait_held_write(&path);
}

fn has(t: &Table, row: &str) -> bool {
    t.get(row.as_bytes(), "f", b"q").unwrap().is_some()
}

/// Polls `pred` up to `secs` seconds.
fn wait_until(secs: u64, pred: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !pred() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    true
}

/// Fails the stream of `row`'s shard: the next synced commit to it fails and the shard dies
/// with `Io`. Heals the stream right after, so the reopen's replay syncs succeed.
fn fail_shard(gate: &gate::Gate, t: &Table, row: &str) -> pigeonhole::Error {
    let path = wal(t, row.as_bytes());
    gate.fail(&path);
    let e = put(t, row).expect_err("a commit with a failing sync");
    gate.heal(&path);
    e
}

/// An I/O failure is recovered in place: the handle works again on a new engine
/// (generation 2), what was taken from the old one expires with `SnapshotExpired`, the data
/// survives, and the stats say so.
#[test]
fn an_io_failure_is_recovered_in_place() {
    let (vfs, gate) = gate::vfs(2001);
    let (db, t) = open(&vfs, Recovery::Io);
    for i in 0..32 {
        put(&t, &format!("row{i:02}")).unwrap();
    }
    let snap = db.snapshot().unwrap();
    let mut txn = db.transaction().unwrap();
    assert!(
        txn.get(&t, b"row00", "f", b"q").unwrap().is_some(),
        "the transaction reads before the failure"
    );
    let mut scan = t.scan_prefix(b"row").iter().unwrap();
    assert!(
        scan.next().unwrap().is_ok(),
        "the scan steps before the failure"
    );
    assert_eq!(db.recovery_stats().generation, 1);

    let e = fail_shard(&gate, &t, "lost");
    assert!(
        matches!(
            e.code(),
            ErrorCode::OutcomeUnknown | ErrorCode::Closed | ErrorCode::Io
        ),
        "{e:?}"
    );
    assert!(
        wait_until(20, || !db.is_failed()
            && db.recovery_stats().recoveries == 1),
        "the supervisor did not recover: {:?}, failed={}",
        db.recovery_stats(),
        db.is_failed()
    );
    let stats = db.recovery_stats();
    assert_eq!(
        (stats.generation, stats.recoveries, stats.gave_up),
        (2, 1, false)
    );
    assert_eq!(stats.last_failure.map(|f| f.cause), Some(FailureCause::Io));
    assert!(
        db.failure().is_none(),
        "the recovered instance has no failure"
    );

    // The same handles work on the new engine.
    for i in 0..32 {
        assert!(
            has(&t, &format!("row{i:02}")),
            "row{i:02} after the recovery"
        );
    }
    put(&t, "after").unwrap();
    assert!(has(&t, "after"));
    assert!(matches!(put(&t, "lost").map(|_| ()), Ok(())));
    // What was taken from the old engine expires.
    assert_eq!(
        t.get_at(&snap, b"row00", "f", b"q").unwrap_err().code(),
        ErrorCode::SnapshotExpired
    );
    assert_eq!(
        txn.get(&t, b"row01", "f", b"q").unwrap_err().code(),
        ErrorCode::SnapshotExpired
    );
    assert_eq!(
        scan.next().unwrap().unwrap_err().code(),
        ErrorCode::SnapshotExpired
    );
    let snap = db.snapshot().unwrap();
    assert!(t.get_at(&snap, b"after", "f", b"q").unwrap().is_some());
    drop((snap, scan, txn));
    db.close().unwrap();
    let (vfs2, _gate) = (vfs, gate);
    let (db, t) = open(&vfs2, Recovery::Off);
    assert!(
        has(&t, "row31") && has(&t, "after"),
        "after a clean close and reopen"
    );
    db.close().unwrap();
}

/// With the option off the instance stays failed, as it did before D265.
#[test]
fn recovery_off_leaves_the_instance_failed() {
    let (vfs, gate) = gate::vfs(2002);
    let (db, t) = open(&vfs, Recovery::Off);
    put(&t, "a").unwrap();
    let _ = fail_shard(&gate, &t, "lost");
    assert!(db.is_failed());
    std::thread::sleep(Duration::from_millis(300));
    assert!(db.is_failed(), "nothing recovers it");
    assert_eq!(db.recovery_stats().recoveries, 0);
    assert_eq!(put(&t, "b").unwrap_err().code(), ErrorCode::Closed);
    assert!(has(&t, "a"), "reads keep working on a failed instance");
    assert!(db.close().is_err(), "unclean");
}

/// `Recovery::Io` leaves a panicked shard failed; `Recovery::Any` recovers it.
#[test]
fn a_panic_is_recovered_only_with_any() {
    for (mode, recovers) in [(Recovery::Io, false), (Recovery::Any, true)] {
        let (vfs, gate) = gate::vfs(2003);
        let (db, t) = open(&vfs, mode);
        put(&t, "a").unwrap();
        let path = wal(&t, b"boom");
        gate.panic(&path);
        let _ = put(&t, "boom");
        assert!(wait_until(5, || db.failure().is_some()));
        assert_eq!(db.failure().map(|f| f.cause), Some(FailureCause::Panic));
        if recovers {
            assert!(
                wait_until(20, || !db.is_failed()),
                "{mode:?}: not recovered: {:?}",
                db.recovery_stats()
            );
            assert_eq!(db.recovery_stats().recoveries, 1);
            put(&t, "b").unwrap();
            db.close().unwrap();
        } else {
            std::thread::sleep(Duration::from_millis(300));
            assert!(db.is_failed(), "{mode:?}: stays failed");
            assert_eq!(db.recovery_stats().recoveries, 0);
            assert!(!db.recovery_stats().gave_up, "not covered is not giving up");
            assert!(db.close().is_err());
        }
    }
}

/// A reopen that keeps failing (the disk still fails) ends with the supervisor giving up
/// after its tries: the instance stays failed, `recovery_stats` says so, commits get
/// `Closed`.
#[test]
fn a_reopen_that_keeps_failing_gives_up() {
    let (vfs, gate) = gate::vfs(2004);
    let (db, t) = open(&vfs, Recovery::Io);
    put(&t, "a").unwrap();
    let path = wal(&t, b"lost");
    gate.fail(&path);
    let _ = put(&t, "lost");
    // Still failing: every reopen's replay sync fails with `Io`, retried with the backoff
    // (0, 1, 4 s) until the budget is spent.
    assert!(
        wait_until(30, || db.recovery_stats().gave_up),
        "{:?}",
        db.recovery_stats()
    );
    assert!(db.is_failed());
    assert_eq!(db.failure().map(|f| f.cause), Some(FailureCause::Io));
    assert_eq!(db.recovery_stats().recoveries, 0);
    assert_eq!(put(&t, "b").unwrap_err().code(), ErrorCode::Closed);
    gate.heal(&path);
    // The failed engine was closed by the recovery already (unclean); this close finds it
    // closed and returns Ok, as a second close does.
    let _ = db.close();
    // The locks were released with the give-up: a plain open works.
    let (db, t) = open(&vfs, Recovery::Off);
    assert!(has(&t, "a"));
    db.close().unwrap();
}

/// The budget: three recoveries in ten minutes; the fourth failure is not recovered.
#[test]
fn the_fourth_failure_in_the_window_is_not_recovered() {
    let (vfs, gate) = gate::vfs(2005);
    let (db, t) = open(&vfs, Recovery::Io);
    for n in 1..=3 {
        let _ = fail_shard(&gate, &t, &format!("lost{n}"));
        assert!(
            wait_until(30, || !db.is_failed()
                && db.recovery_stats().recoveries == n),
            "recovery {n}: {:?}",
            db.recovery_stats()
        );
        put(&t, &format!("after{n}")).unwrap();
    }
    let _ = fail_shard(&gate, &t, "lost4");
    assert!(
        wait_until(5, || db.recovery_stats().gave_up),
        "{:?}",
        db.recovery_stats()
    );
    assert!(db.is_failed());
    assert_eq!(db.recovery_stats().recoveries, 3);
    assert_eq!(put(&t, "after4").unwrap_err().code(), ErrorCode::Closed);
    assert!(db.close().is_err());
}

/// #970, perf287's S1: an async commit does not wait for the swap, and one refused at
/// submit (the failed engine is closing: `Closed`) is mapped as one refused when it resolves:
/// the supervisor's `Closed` for a recovery still running ("while the database recovers"),
/// not the engine's bare one. The recovery is held at the failed engine's close.
#[cfg(feature = "async")]
#[test]
fn an_async_commit_refused_at_submit_during_the_recovery_is_mapped() {
    let (vfs, gate) = gate::vfs(2016);
    let db = Pigeonhole::open(DB, options(Arc::clone(&vfs), Recovery::Io)).unwrap();
    let t = db
        .table("t")
        .unwrap()
        .family("f", Family::default())
        .create_if_missing()
        .unwrap();
    put(&t, "a").unwrap();
    hold_recovery(&gate, &t, "lost");
    let _ = fail_shard(&gate, &t, "lost");
    assert!(
        wait_until(5, || db.recovery_stats().generation == 1 && db.is_failed()),
        "{:?}",
        db.recovery_stats()
    );
    let fut = t.mutate(b"async").put("f", b"q", b"v").commit_async();
    let e = pigeonhole::doc_support::block_on(fut).unwrap_err();
    assert_eq!(e.code(), ErrorCode::Closed, "{e}");
    assert!(e.to_string().contains("while the database recovers"), "{e}");
    gate.release_writes();
    assert!(
        wait_until(20, || !db.is_failed()
            && db.recovery_stats().recoveries == 1),
        "{:?}",
        db.recovery_stats()
    );
    put(&t, "after").unwrap();
    db.close().unwrap();
}

/// A commit that arrives while the recovery runs waits for the swap, bounded by the
/// write-stall timeout: `Busy` past it (not committed), and once the recovery completes it
/// succeeds; a read without a snapshot is served by the failed engine's last view, or waits
/// the same way. The recovery is held at the failed engine's close, which waits for a held
/// zero-fill write of its streams (#824).
#[test]
fn operations_wait_for_the_swap_bounded_by_the_stall_timeout() {
    let (vfs, gate) = gate::vfs(2006);
    let db = Pigeonhole::open(
        DB,
        options(Arc::clone(&vfs), Recovery::Io).write_stall_timeout(Duration::from_millis(300)),
    )
    .unwrap();
    let t = db
        .table("t")
        .unwrap()
        .family("f", Family::default())
        .create_if_missing()
        .unwrap();
    put(&t, "a").unwrap();
    hold_recovery(&gate, &t, "lost");
    let _ = fail_shard(&gate, &t, "lost");
    assert!(db.is_failed(), "the old engine is still the current one");
    // A commit and a read without a snapshot wait, then time out with `Busy`.
    let started = Instant::now();
    let e = put(&t, "during").unwrap_err();
    assert_eq!(e.code(), ErrorCode::Busy, "{e:?}");
    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "{:?}",
        started.elapsed()
    );
    // A read without a snapshot is answered from the failed engine's last view while that
    // still stands (the swap, which routes stale handles to the new engine, comes before
    // the old view is released), or waits for the swap like the commit once it cannot be.
    let got = t.get(b"a", "f", b"q");
    assert!(
        matches!(&got, Ok(Some(_))) || matches!(&got, Err(e) if e.code() == ErrorCode::Busy),
        "{got:?} stats={:?}",
        db.recovery_stats()
    );
    // Not given up: the recovery is still running.
    assert!(!db.recovery_stats().gave_up);
    // A snapshot asked for during the pause. Either the failed engine serves it from its
    // last view while that stands, and it then expires at the swap as any snapshot from
    // before; or the engine refuses it, and it is retried on the new engine and tagged with
    // that one's generation (perf287's R2 on #836), so it reads. Which one it is shows
    // before the recovery is let go: a served call has returned, a refused one waits. Each
    // then has one right answer (#2271: either answer used to pass for either case, and an
    // expired snapshot is also what a retried, mis-tagged one gives). The retried case is
    // pinned on its own in `db.rs`'s tests.
    let (stx, srx) = mpsc::channel();
    let db2 = db.clone();
    std::thread::spawn(move || {
        let _ = stx.send(db2.snapshot());
    });
    let served = srx.recv_timeout(Duration::from_secs(5)).ok();
    assert!(db.is_failed(), "the recovery finished while it was held");
    gate.release_writes();
    assert!(
        wait_until(20, || !db.is_failed()
            && db.recovery_stats().recoveries == 1),
        "{:?}",
        db.recovery_stats()
    );
    match served {
        Some(snap) => {
            let snap = snap.expect("a snapshot from the failed engine's last view");
            let got = t.get_at(&snap, b"a", "f", b"q");
            assert!(
                matches!(&got, Err(e) if e.code() == ErrorCode::SnapshotExpired),
                "a snapshot from before the swap: {got:?}"
            );
        }
        None => {
            let snap = srx
                .recv_timeout(Duration::from_secs(10))
                .expect("the snapshot call returned")
                .expect("a snapshot retried on the recovered engine");
            let got = t.get_at(&snap, b"a", "f", b"q");
            assert!(matches!(&got, Ok(Some(_))), "a retried snapshot: {got:?}");
        }
    }
    let snap = db.snapshot().unwrap();
    assert!(t.get_at(&snap, b"a", "f", b"q").unwrap().is_some());
    put(&t, "during").unwrap();
    assert!(has(&t, "a") && has(&t, "during"));
    db.close().unwrap();
}

/// perf287's R1 on #836: the deadline passes while the reopen runs (its WAL replay is held
/// on a read), so the phase turned to `GaveUp` and the waiters were told `Closed`; the
/// reopen that then succeeds must not swap its engine in. It is closed instead, the handle
/// stays failed and given up, and a plain open afterwards works (the locks went with that
/// close).
#[test]
fn a_deadline_that_passes_during_the_reopen_stays_given_up() {
    let (vfs, gate) = gate::vfs(2011);
    let db = Pigeonhole::open(
        DB,
        options(Arc::clone(&vfs), Recovery::Io).write_stall_timeout(Duration::from_millis(100)),
    )
    .unwrap();
    let t = db
        .table("t")
        .unwrap()
        .family("f", Family::default())
        .create_if_missing()
        .unwrap();
    // A record the reopen's replay reads back, held by its bytes.
    t.mutate(b"marker")
        .put("f", b"q", b"HOLD-THIS-READ-HOLD-THIS-READ")
        .commit()
        .unwrap();
    gate.hold_reads_containing(Some(b"HOLD-THIS-READ-HOLD-THIS-READ"));
    let _ = fail_shard(&gate, &t, "lost");
    gate.wait_held_read();
    assert!(
        wait_until(5, || db.recovery_stats().gave_up),
        "the deadline passed during the held reopen: {:?}",
        db.recovery_stats()
    );
    assert!(db.is_failed());
    assert_eq!(put(&t, "b").unwrap_err().code(), ErrorCode::Closed);
    gate.release_reads();
    // The reopen completes, finds the recovery given up, and closes its engine instead of
    // swapping it in: once that close released the locks, a plain open succeeds, with this
    // handle still open on its closed, failed engine.
    assert!(
        wait_until(10, || Pigeonhole::open(
            DB,
            options(Arc::clone(&vfs), Recovery::Off)
        )
        .map(|db| db.close().is_ok())
        .unwrap_or(false)),
        "a plain open once the supervisor closed the engine it reopened"
    );
    let stats = db.recovery_stats();
    assert_eq!(
        (stats.generation, stats.recoveries, stats.gave_up),
        (1, 0, true),
        "{stats:?}"
    );
    assert!(db.is_failed());
    assert_eq!(put(&t, "c").unwrap_err().code(), ErrorCode::Closed);
    let _ = db.close();
}

/// A read as of now during the pause, once the failed engine's close released its memory
/// (an empty view, #821): it must not answer from that view. It waits for the swap and reads
/// on the recovered engine (D265: a read once the old view is gone waits). The model check's
/// recovery arm found a get between the release and the swap answering `None` for a row that
/// was there.
#[test]
fn a_read_after_the_release_waits_for_the_swap_instead_of_reading_the_empty_view() {
    let (vfs, gate) = gate::vfs(2013);
    let (db, t) = open(&vfs, Recovery::Io);
    for i in 0..32 {
        put(&t, &format!("row{i:02}")).unwrap();
    }
    // A record the reopen's replay reads back, held by its bytes: the window between the
    // release and the swap stays open.
    t.mutate(b"marker")
        .put("f", b"q", b"HOLD-THIS-READ-HOLD-THIS-READ")
        .commit()
        .unwrap();
    gate.hold_reads_containing(Some(b"HOLD-THIS-READ-HOLD-THIS-READ"));
    let _ = fail_shard(&gate, &t, "lost");
    gate.wait_held_read();
    // The failed engine is closed and released; the reopen's replay is held.
    assert!(db.is_failed());
    let (tx, rx) = mpsc::channel();
    let (db2, t2) = (db.clone(), t.clone());
    std::thread::spawn(move || {
        let _ = tx.send((
            t2.get(b"row07", "f", b"q").map(|c| c.is_some()),
            t2.row(b"row08").read().map(|r| r.is_some()),
            db2.snapshot().map(|_| ()),
        ));
    });
    assert!(
        rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "a read answered during the pause, after the release"
    );
    gate.release_reads();
    let (get, row, snapshot) = rx.recv_timeout(Duration::from_secs(20)).unwrap();
    assert!(get.unwrap(), "the get read the row on the recovered engine");
    assert!(
        row.unwrap(),
        "the row read read the row on the recovered engine"
    );
    snapshot.unwrap();
    assert!(wait_until(20, || !db.is_failed()));
    assert_eq!(db.recovery_stats().generation, 2);
    db.close().unwrap();
}

/// `close()` during a recovery waits for it to settle, then closes what the handle ends on.
#[test]
fn close_during_a_recovery_settles_it_first() {
    let (vfs, gate) = gate::vfs(2007);
    let (db, t) = open(&vfs, Recovery::Io);
    put(&t, "a").unwrap();
    hold_recovery(&gate, &t, "lost");
    let _ = fail_shard(&gate, &t, "lost");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(db.close());
    });
    assert!(
        rx.recv_timeout(Duration::from_millis(500)).is_err(),
        "the close returned while the recovery was held"
    );
    gate.release_writes();
    let closed = rx
        .recv_timeout(Duration::from_secs(20))
        .expect("the close did not return once the recovery settled");
    let _ = closed;
    drop(t);
    let (db, t) = open(&vfs, Recovery::Off);
    assert!(has(&t, "a"));
    db.close().unwrap();
}

/// The writer lock is held across the swap: a second writer in the same process fails
/// `WriterLocked` during a held recovery, and a reader opened before keeps reading after.
#[test]
fn the_writer_lock_is_held_across_the_swap_and_a_reader_keeps_reading() {
    let (vfs, gate) = gate::vfs(2008);
    let (db, t) = open(&vfs, Recovery::Io);
    put(&t, "a").unwrap();
    let reader =
        Pigeonhole::open_reader(DB, ReaderOptions::default().vfs(Arc::clone(&vfs))).unwrap();
    let rt = reader.table("t").unwrap();
    assert!(rt.get(b"a", "f", b"q").unwrap().is_some());
    hold_recovery(&gate, &t, "lost");
    let _ = fail_shard(&gate, &t, "lost");
    assert!(db.is_failed(), "held at the old engine's close");
    let second = Pigeonhole::open(DB, options(Arc::clone(&vfs), Recovery::Off));
    assert_eq!(
        second.err().map(|e| e.code()),
        Some(ErrorCode::WriterLocked),
        "a second writer during the recovery"
    );
    gate.release_writes();
    assert!(wait_until(20, || !db.is_failed()
        && db.recovery_stats().recoveries == 1));
    put(&t, "b").unwrap();
    assert!(
        wait_until(5, || rt.get(b"b", "f", b"q").is_ok_and(|c| c.is_some())),
        "the reader re-attaches to the new generation"
    );
    drop(rt);
    drop(reader);
    db.close().unwrap();
}

/// Application-owned mode refuses the option: the application drives, closes and reopens.
#[test]
fn application_owned_mode_refuses_the_option() {
    let (vfs, _gate) = gate::vfs(2009);
    let e = Pigeonhole::open_application_owned(DB, options(vfs, Recovery::Io)).unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidArgument, "{e:?}");
}

/// A failed engine's close that does not return within the recovery's deadline (four
/// write-stall timeouts) ends the recovery: the handle stays failed, commits get `Closed`,
/// and the handover that returns later is dropped, so the locks go and a plain open works.
#[test]
fn a_close_that_does_not_return_in_time_gives_the_recovery_up() {
    let (vfs, gate) = gate::vfs(2010);
    let db = Pigeonhole::open(
        DB,
        options(Arc::clone(&vfs), Recovery::Io).write_stall_timeout(Duration::from_millis(100)),
    )
    .unwrap();
    let t = db
        .table("t")
        .unwrap()
        .family("f", Family::default())
        .create_if_missing()
        .unwrap();
    put(&t, "a").unwrap();
    hold_recovery(&gate, &t, "lost");
    let _ = fail_shard(&gate, &t, "lost");
    assert!(
        wait_until(5, || db.recovery_stats().gave_up),
        "{:?}",
        db.recovery_stats()
    );
    assert!(db.is_failed());
    assert_eq!(put(&t, "b").unwrap_err().code(), ErrorCode::Closed);
    assert_eq!(db.recovery_stats().recoveries, 0);
    // The close returns once the write lands; the supervisor drops the handover.
    gate.release_writes();
    let _ = db.close();
    assert!(
        wait_until(10, || Pigeonhole::open(
            DB,
            options(Arc::clone(&vfs), Recovery::Off)
        )
        .map(|db| db.close().is_ok())
        .unwrap_or(false)),
        "a plain open after the give-up"
    );
}

/// perf287's S1 on #877 (ICR 0060): a transaction whose commit the failed engine refuses
/// during a recovery gets `SnapshotExpired` (not `Busy`), which `transact` retries by
/// default, so `transact` survives a recovery transparently: the first attempt's commit
/// meets the failed engine, the second runs on the recovered one.
#[test]
fn transact_survives_a_recovery_with_the_default_policy() {
    let (vfs, gate) = gate::vfs(2011);
    let (db, t) = open(&vfs, Recovery::Io);
    t.mutate(b"n").put("f", b"q", b"0").commit().unwrap();
    let mut attempts = 0;
    let (value, _) = db
        .transact(&pigeonhole::RetryPolicy::default(), |txn| {
            attempts += 1;
            let n: u64 = txn.get(&t, b"n", "f", b"q")?.map_or(0, |c| {
                std::str::from_utf8(c.value()).unwrap().parse().unwrap()
            });
            if attempts == 1 {
                // The shard holding the row dies while this transaction is open: its commit
                // goes to the failed engine.
                let _ = fail_shard(&gate, &t, "n2");
            }
            txn.put(&t, b"n", "f", b"q", (n + 1).to_string().as_bytes());
            Ok::<_, pigeonhole::Error>(n)
        })
        .unwrap();
    assert_eq!(attempts, 2, "{:?}", db.recovery_stats());
    assert_eq!(value, 0);
    assert_eq!(t.get(b"n", "f", b"q").unwrap().unwrap().value(), b"1");
    assert_eq!(db.recovery_stats().recoveries, 1);
    assert_eq!(db.engine_metrics().transaction_retries, 1);
    db.close().unwrap();
}

/// A durable change feed follows the recovery (D310 PR 3b): it resumes on the new engine
/// from its own token, so every commit it delivered stands, and it goes on with the commits
/// after the swap, none twice.
#[test]
fn a_durable_feed_follows_the_recovery() {
    let (vfs, gate) = gate::vfs(2002);
    let db = Pigeonhole::open(
        DB,
        options(Arc::clone(&vfs), Recovery::Io)
            .change_feed(pigeonhole::FeedRetention::bytes(16 << 20)),
    )
    .unwrap();
    let t = db
        .table("t")
        .unwrap()
        .family("f", Family::default())
        .create_if_missing()
        .unwrap();
    let mut feed = t.feed().open().unwrap();
    let mut seen = Vec::new();
    for i in 0..8 {
        put(&t, &format!("row{i}")).unwrap();
        let c = feed
            .next(Duration::from_secs(10))
            .unwrap()
            .expect("a commit")
            .clone();
        seen.push((c.seqno(), c.changes()[0].row().to_vec()));
    }
    let _ = fail_shard(&gate, &t, "lost");
    assert!(
        wait_until(20, || !db.is_failed()
            && db.recovery_stats().recoveries == 1),
        "the supervisor did not recover"
    );
    put(&t, "after").unwrap();
    let mut rows = Vec::new();
    loop {
        let c = feed
            .next(Duration::from_secs(10))
            .unwrap()
            .expect("the commit after the swap")
            .clone();
        assert!(c.seqno() > seen.last().unwrap().0, "never a commit twice");
        rows.push(c.changes()[0].row().to_vec());
        if rows.last().unwrap() == b"after" {
            break;
        }
    }
    // The failed commit's outcome was unknown: it may or may not have landed.
    assert!(
        rows.len() <= 2 && (rows.len() == 1 || rows[0] == b"lost"),
        "{rows:?}"
    );
    drop(feed);
    db.close().unwrap();
}

/// cli692's S2 on #1321: a feed waiting in `next` on the engine a recovery replaces keeps
/// going. Whatever the old engine's reader returns as it closes under the wait (an error
/// included) belongs to the superseded generation, so the feed follows the recovery rather
/// than ending.
#[test]
fn a_feed_waiting_through_the_swap_follows_it() {
    let (vfs, gate) = gate::vfs(2003);
    let db = Pigeonhole::open(
        DB,
        options(Arc::clone(&vfs), Recovery::Io)
            .change_feed(pigeonhole::FeedRetention::bytes(16 << 20)),
    )
    .unwrap();
    let t = db
        .table("t")
        .unwrap()
        .family("f", Family::default())
        .create_if_missing()
        .unwrap();
    let mut feed = t.feed().open().unwrap();
    put(&t, "first").unwrap();
    let first = feed.next(Duration::from_secs(10)).unwrap().unwrap().seqno();
    // The subscriber waits on its own thread, on the old engine, through the failure and
    // the swap.
    let waiter = std::thread::spawn(move || {
        let mut rows = Vec::new();
        while rows.last().map(Vec::as_slice) != Some(&b"after"[..]) {
            let c = feed.next(Duration::from_secs(30));
            let c = c
                .map_err(|e| format!("{e:?}"))?
                .ok_or("no commit within 30 s")?;
            assert!(c.seqno() > first, "never a commit twice");
            rows.push(c.changes()[0].row().to_vec());
        }
        Ok::<_, String>(rows)
    });
    std::thread::sleep(Duration::from_millis(50));
    let _ = fail_shard(&gate, &t, "lost");
    assert!(
        wait_until(20, || !db.is_failed()
            && db.recovery_stats().recoveries == 1),
        "the supervisor did not recover"
    );
    put(&t, "after").unwrap();
    let rows = waiter
        .join()
        .unwrap()
        .expect("the feed followed the recovery");
    assert!(
        rows.len() <= 2 && (rows.len() == 1 || rows[0] == b"lost"),
        "{rows:?}"
    );
    db.close().unwrap();
}

/// cli692's S2 on #1321: an I/O error from the old engine's feed reader, read after a
/// recovery swapped in a new engine, is the old engine's: the feed follows the recovery and
/// delivers the commit the error hit, from the new engine, instead of ending.
///
/// The record the error hits sits in a segment before the checkpoint, so the reopen's replay
/// never reads it; the feed's read of it is held across the failure and the swap, then
/// fails once.
///
/// Only the feed's thread is held. The poison's value is also in the SST the flush writes,
/// and a compaction reading that block while every thread's reads were held blocked the old
/// engine's close, which joins the engine's threads: the recovery couldn't finish until
/// the release, which comes after it (#1599's macOS run). The test starts such a
/// compaction itself, so that case is covered every run.
#[test]
fn an_io_error_from_the_old_engine_during_the_swap_follows_it() {
    let (vfs, gate) = gate::vfs(2004);
    let db = Pigeonhole::open(
        DB,
        options(Arc::clone(&vfs), Recovery::Io)
            .change_feed(pigeonhole::FeedRetention::bytes(16 << 20)),
    )
    .unwrap();
    let t = db
        .table("t")
        .unwrap()
        .family("f", Family::default())
        .create_if_missing()
        .unwrap();
    let mut feed = t.feed().open().unwrap();
    put(&t, "first").unwrap();
    let first = feed.next(Duration::from_secs(10)).unwrap().unwrap().seqno();
    const MARK: &[u8] = b"feed-io-marker-2004";
    gate.hold_first_reader_containing(MARK);
    t.mutate(b"poison").put("f", b"q", MARK).commit().unwrap();
    let waiter = std::thread::spawn(move || {
        let mut rows = Vec::new();
        while rows.last().map(Vec::as_slice) != Some(&b"after"[..]) {
            let c = feed.next(Duration::from_secs(30));
            let c = c
                .map_err(|e| format!("{e:?}"))?
                .ok_or("no commit within 30 s")?;
            assert!(c.seqno() > first, "never a commit twice");
            rows.push(c.changes()[0].row().to_vec());
        }
        Ok::<_, String>(rows)
    });
    // The feed's read of the poison record is held on the old engine.
    gate.wait_held_read();
    // Past the segment (512 KiB), then flushed: the checkpoint moves past the poison's
    // segment, so the reopen's replay starts after it.
    for i in 0..40 {
        put_sized(&t, &format!("fill{i:02}"), 16 << 10).unwrap();
    }
    db.flush().unwrap();
    // A compaction reads the flushed poison's block on another thread: never held, so the
    // old engine's close can join it.
    let compaction = {
        let db = db.clone();
        std::thread::spawn(move || db.compact())
    };
    let _ = fail_shard(&gate, &t, "lost");
    assert!(
        wait_until(20, || !db.is_failed()
            && db.recovery_stats().recoveries == 1),
        "the supervisor did not recover: failed {}, {:?}, {} reads held",
        db.is_failed(),
        db.recovery_stats(),
        gate.held_reads()
    );
    // On the old engine or the new one; either way it ended, and its outcome isn't this
    // test's.
    let _ = compaction.join().unwrap();
    // Now the held read fails, once, on the superseded engine.
    gate.fail_next_read_containing(MARK);
    gate.release_reads();
    put(&t, "after").unwrap();
    let rows = waiter
        .join()
        .unwrap()
        .expect("the feed followed the recovery");
    assert_eq!(
        gate.read_failures().len(),
        1,
        "the old reader's read failed"
    );
    assert_eq!(
        rows.first().map(Vec::as_slice),
        Some(&b"poison"[..]),
        "{rows:?}"
    );
    db.close().unwrap();
}
