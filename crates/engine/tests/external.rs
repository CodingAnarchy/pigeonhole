//! D329 engine PR 1 (ICR 0140): transactions prepared for an external coordinator. A
//! prepare logs and holds the shares, and its decision waits for `Engine::decide`: a commit
//! applies them, an abort drops them, and a second decide answers `None`.

mod common;

use std::path::Path;
use std::sync::Arc;

use pigeonhole_engine::{Engine, EngineOptions, Error, FamilyOptions, Fault, ValueRef, WriteBatch};
use pigeonhole_format::Durability;
use pigeonhole_io::sim::SimVfs;

const DB: &str = "/db/data.phdb";

fn owned(vfs: Arc<SimVfs>, shards: usize) -> EngineOptions {
    let mut o = common::options(vfs, shards, 4 << 20);
    o.pin_threads = false;
    o
}

fn get_bytes(db: &Engine, t: &pigeonhole_engine::TableInfo, row: &[u8]) -> Option<Vec<u8>> {
    let snap = db.snapshot().unwrap();
    let f = t.family("f").unwrap().id;
    db.get(&snap, t.id, f, row, b"q")
        .unwrap()
        .map(|c| common::value_bytes(c.value()))
}

/// A transaction that reads `read` and writes `value` to each of `rows`.
fn txn(
    db: &Engine,
    t: &pigeonhole_engine::TableInfo,
    read: &[u8],
    rows: &[&[u8]],
    value: &[u8],
) -> pigeonhole_engine::Txn {
    let f = t.family("f").unwrap().id;
    let mut txn = db.begin().unwrap();
    let _ = txn.get(t.id, f, read, b"q").unwrap();
    for row in rows {
        txn.batch()
            .put(t.id, f, row, b"q", None, ValueRef::Bytes(value))
            .unwrap();
    }
    txn
}

#[test]
fn a_prepared_transaction_waits_for_its_decision_then_commits_or_aborts() {
    // Two shards, rows spread over both: the shares are on each.
    let vfs = SimVfs::new(21);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let rows: Vec<Vec<u8>> = (0..16).map(|i| format!("row{i:02}").into_bytes()).collect();
    let rows: Vec<&[u8]> = rows.iter().map(Vec::as_slice).collect();

    // Prepared: nothing visible, the xid in doubt.
    let p = txn(&db, &t, b"row00", &rows, b"one")
        .prepare(b"x1", Durability::GroupSync)
        .unwrap();
    assert!(p.seqno > 0);
    assert!(rows.iter().all(|r| get_bytes(&db, &t, r).is_none()));
    let doubt: Vec<Vec<u8>> = db.in_doubt().into_iter().map(|(x, _)| x).collect();
    assert_eq!(doubt, [b"x1".to_vec()]);
    // The same xid again: refused while it's in doubt.
    assert!(matches!(
        txn(&db, &t, b"row00", &rows[..1], b"dup").prepare(b"x1", Durability::GroupSync),
        Err(Error::InvalidArgument(_))
    ));

    // Committed: every share applied, at a seqno above the id.
    let c = db.decide(b"x1", true).unwrap().expect("in doubt");
    assert!(c.seqno > p.seqno);
    assert!(
        rows.iter()
            .all(|r| get_bytes(&db, &t, r).as_deref() == Some(&b"one"[..]))
    );
    assert!(db.in_doubt().is_empty());
    // Decided already: `None`, idempotent.
    assert_eq!(db.decide(b"x1", true).unwrap(), None);
    assert_eq!(db.decide(b"x1", false).unwrap(), None);

    // Aborted: nothing applied, the rows as they were.
    txn(&db, &t, b"row00", &rows, b"two")
        .prepare(b"x2", Durability::GroupSync)
        .unwrap();
    // The abort takes a seqno of its own but is no write: no commit is counted (perf2's E1,
    // condition 3 on ICR 0140), and nothing reaches a memtable (the reads below).
    let commits = |db: &Engine| db.metrics().commits.iter().sum::<u64>();
    let before = commits(&db);
    let a = db.decide(b"x2", false).unwrap().expect("in doubt");
    assert!(a.seqno > c.seqno, "the abort's own seqno");
    assert_eq!(commits(&db), before, "an abort counts no commit");
    assert!(
        rows.iter()
            .all(|r| get_bytes(&db, &t, r).as_deref() == Some(&b"one"[..]))
    );
    assert!(db.in_doubt().is_empty());

    // A plain commit after both: its rows are free (nothing held), and it's visible.
    let mut wb = WriteBatch::new();
    let f = t.family("f").unwrap().id;
    wb.put(t.id, f, b"row00", b"q", None, ValueRef::Bytes(b"three"))
        .unwrap();
    db.commit(wb, Some(Durability::GroupSync)).unwrap();
    assert_eq!(get_bytes(&db, &t, b"row00").as_deref(), Some(&b"three"[..]));
    db.close().unwrap();
}

#[test]
fn a_prepare_that_read_a_row_since_written_conflicts() {
    let vfs = SimVfs::new(22);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let f = t.family("f").unwrap().id;
    let x = txn(&db, &t, b"acct", &[b"other"], b"v");
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, b"acct", b"q", None, ValueRef::Bytes(b"changed"))
        .unwrap();
    db.commit(wb, None).unwrap();
    assert!(matches!(
        x.prepare(b"x3", Durability::GroupSync),
        Err(Error::Conflict)
    ));
    assert!(db.in_doubt().is_empty());
    // The refused prepare left no reservation: the xid prepares again (a leaked one would
    // answer `InvalidArgument`), and `decide` finds it.
    txn(&db, &t, b"acct", &[b"other"], b"v")
        .prepare(b"x3", Durability::GroupSync)
        .unwrap();
    db.decide(b"x3", false).unwrap().expect("in doubt");
    db.close().unwrap();
}

#[test]
fn a_share_in_doubt_survives_a_close_and_a_reopen_and_is_decided_after() {
    let vfs = SimVfs::new(23);
    let rows: Vec<Vec<u8>> = (0..16).map(|i| format!("row{i:02}").into_bytes()).collect();
    let rows: Vec<&[u8]> = rows.iter().map(Vec::as_slice).collect();
    {
        let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
        let t = db
            .create_table("t", &[("f".into(), FamilyOptions::default())])
            .unwrap();
        txn(&db, &t, b"row00", &rows, b"kept")
            .prepare(b"c1", Durability::GroupSync)
            .unwrap();
        // Reading a row c1 writes is refused at once while c1 is in doubt (D329).
        assert!(matches!(
            txn(&db, &t, b"row00", &[b"other"], b"no").prepare(b"r1", Durability::GroupSync),
            Err(Error::Conflict)
        ));
        txn(&db, &t, b"other", &[b"other"], b"dropped")
            .prepare(b"a1", Durability::GroupSync)
            .unwrap();
        // The close doesn't wait for the decisions: they're the caller's.
        db.close().unwrap();
    }
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db.table("t").expect("table t");
    let mut doubt: Vec<Vec<u8>> = db.in_doubt().into_iter().map(|(x, _)| x).collect();
    doubt.sort();
    assert_eq!(doubt, [b"a1".to_vec(), b"c1".to_vec()]);
    assert!(rows.iter().all(|r| get_bytes(&db, &t, r).is_none()));
    // The holds are back: a PREPARE over the same rows is refused while they're in doubt.
    assert!(
        txn(&db, &t, b"row01", &rows[..1], b"overlap")
            .prepare(b"o1", Durability::GroupSync)
            .is_err()
    );
    db.decide(b"c1", true).unwrap().expect("in doubt");
    db.decide(b"a1", false).unwrap().expect("in doubt");
    assert!(
        rows.iter()
            .all(|r| get_bytes(&db, &t, r).as_deref() == Some(&b"kept"[..]))
    );
    assert_eq!(get_bytes(&db, &t, b"other"), None);
    assert!(db.in_doubt().is_empty());
    db.close().unwrap();
    // Decided before the close: a reopen finds nothing in doubt, and the commit stands.
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db.table("t").expect("table t");
    assert!(db.in_doubt().is_empty());
    assert_eq!(get_bytes(&db, &t, b"row05").as_deref(), Some(&b"kept"[..]));
    db.close().unwrap();
}

#[test]
fn a_reopen_with_another_shard_count_is_refused_while_shares_are_in_doubt() {
    let vfs = SimVfs::new(24);
    {
        let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
        let t = db
            .create_table("t", &[("f".into(), FamilyOptions::default())])
            .unwrap();
        txn(&db, &t, b"a", &[b"a", b"z"], b"v")
            .prepare(b"x", Durability::GroupSync)
            .unwrap();
        db.close().unwrap();
    }
    assert!(matches!(
        Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 3)),
        Err(Error::Unsupported(_))
    ));
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    db.decide(b"x", false).unwrap().expect("in doubt");
    db.close().unwrap();
    // Decided: any shard count opens.
    Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 3))
        .unwrap()
        .close()
        .unwrap();
}

#[test]
fn past_the_in_doubt_limits_a_prepare_is_busy() {
    let vfs = SimVfs::new(25);
    let mut o = owned(Arc::clone(&vfs), 2);
    o.in_doubt_limits = (2, 0);
    let db = Engine::open(Path::new(DB), o).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    for (i, xid) in [&b"l1"[..], b"l2"].into_iter().enumerate() {
        let row = format!("r{i}");
        txn(&db, &t, row.as_bytes(), &[row.as_bytes()], b"v")
            .prepare(xid, Durability::GroupSync)
            .unwrap();
    }
    assert!(matches!(
        txn(&db, &t, b"r9", &[b"r9"], b"v").prepare(b"l3", Durability::GroupSync),
        Err(Error::Busy)
    ));
    // One decided frees its place.
    db.decide(b"l1", false).unwrap();
    txn(&db, &t, b"r9", &[b"r9"], b"v")
        .prepare(b"l3", Durability::GroupSync)
        .unwrap();
    db.decide(b"l2", true).unwrap();
    db.decide(b"l3", true).unwrap();
    db.close().unwrap();
}

/// perf2's E2 on ICR 0140: recovery counts a type-6 abort's own seqno (and a type-5 id), so
/// a reopen after an abort that was the last record hands out seqnos above it.
#[test]
fn a_reopen_after_an_abort_hands_out_seqnos_above_it() {
    let vfs = SimVfs::new(26);
    let abort = {
        let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
        let t = db
            .create_table("t", &[("f".into(), FamilyOptions::default())])
            .unwrap();
        txn(&db, &t, b"a", &[b"a", b"z"], b"v")
            .prepare(b"e2", Durability::GroupSync)
            .unwrap();
        let abort = db.decide(b"e2", false).unwrap().expect("in doubt").seqno;
        // Dropped without a clean close: the reopen replays the WAL.
        drop(db);
        abort
    };
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db.table("t").expect("table t");
    assert!(db.in_doubt().is_empty());
    assert_eq!(get_bytes(&db, &t, b"a"), None, "the abort applied nothing");
    let mut wb = WriteBatch::new();
    let f = t.family("f").unwrap().id;
    wb.put(t.id, f, b"a", b"q", None, ValueRef::Bytes(b"after"))
        .unwrap();
    let next = db.commit(wb, Some(Durability::GroupSync)).unwrap().seqno;
    assert!(next > abort, "{next} after the abort's {abort}");
    db.close().unwrap();
}

/// A read-only open of a database with a share in doubt: the share stays invisible, it is
/// listed, and deciding it is refused (`ReadOnly`); the writer's next open decides it.
#[test]
fn a_read_only_open_lists_a_share_in_doubt_and_cannot_decide_it() {
    let vfs = SimVfs::new(27);
    {
        let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
        let t = db
            .create_table("t", &[("f".into(), FamilyOptions::default())])
            .unwrap();
        txn(&db, &t, b"r", &[b"r"], b"v")
            .prepare(b"ro", Durability::GroupSync)
            .unwrap();
        db.close().unwrap();
    }
    {
        let mut o = owned(Arc::clone(&vfs), 2);
        o.read_only = true;
        let db = Engine::open(Path::new(DB), o).unwrap();
        let t = db.table("t").expect("table t");
        assert_eq!(get_bytes(&db, &t, b"r"), None);
        let doubt: Vec<Vec<u8>> = db.in_doubt().into_iter().map(|(x, _)| x).collect();
        assert_eq!(doubt, [b"ro".to_vec()]);
        assert!(matches!(db.decide(b"ro", true), Err(Error::ReadOnly)));
        db.close().unwrap();
    }
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db.table("t").expect("table t");
    db.decide(b"ro", true).unwrap().expect("in doubt");
    assert_eq!(get_bytes(&db, &t, b"r").as_deref(), Some(&b"v"[..]));
    db.close().unwrap();
}

/// perf2's M2 on #2000: a commit right behind an external abort becomes visible on an
/// otherwise idle database. The abort's seqno is held until its type 6 is written; its
/// release must wake the commit's visibility wait, or nothing later would.
/// `Fault::HoldDecisionRecords` keeps the type 6 unwritten while the commit, reserved after
/// the abort's seqno, applies and waits.
#[test]
fn a_commit_right_behind_an_abort_becomes_visible_on_an_idle_database() {
    let vfs = SimVfs::new(28);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let f = t.family("f").unwrap().id;
    txn(&db, &t, b"held", &[b"held"], b"v")
        .prepare(b"m2", Durability::GroupSync)
        .unwrap();
    db.inject(Fault::HoldDecisionRecords, true);
    let decider = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || db.decide(b"m2", false))
    };
    // The coordinator took the decision (and reserved the abort's seqno) once the xid has
    // left the registry; its type 6 is held.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !db.in_doubt().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the decide never reached its coordinator"
        );
        std::thread::yield_now();
    }
    let (done, rx) = std::sync::mpsc::channel();
    let committer = {
        let db = Arc::clone(&db);
        let table = t.id;
        std::thread::spawn(move || {
            let mut wb = WriteBatch::new();
            wb.put(table, f, b"free", b"q", None, ValueRef::Bytes(b"v"))
                .unwrap();
            let c = db.commit(wb, Some(Durability::GroupSync)).unwrap();
            done.send(c.seqno).unwrap();
        })
    };
    // Behind the held abort, the commit can't become visible.
    assert!(
        rx.recv_timeout(std::time::Duration::from_millis(200))
            .is_err()
    );
    db.release_held_decisions();
    let seqno = rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the commit behind the abort never became visible");
    let abort = decider.join().unwrap().unwrap().expect("in doubt");
    assert!(
        seqno > abort.seqno,
        "the commit {seqno} is behind the abort {}",
        abort.seqno
    );
    committer.join().unwrap();
    db.close().unwrap();
}

/// perf2's S2 on #2000: a decide once the database is closing is refused (`Closed`), and the
/// share stays in doubt for the next open, its PREPAREs kept.
#[test]
fn a_decide_after_the_close_is_refused_and_the_share_stays_in_doubt() {
    let vfs = SimVfs::new(29);
    {
        let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
        let t = db
            .create_table("t", &[("f".into(), FamilyOptions::default())])
            .unwrap();
        txn(&db, &t, b"s", &[b"s"], b"v")
            .prepare(b"s2", Durability::GroupSync)
            .unwrap();
        db.close().unwrap();
        assert!(db.decide(b"s2", true).is_err(), "a decide after the close");
    }
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let doubt: Vec<Vec<u8>> = db.in_doubt().into_iter().map(|(x, _)| x).collect();
    assert_eq!(doubt, [b"s2".to_vec()]);
    db.decide(b"s2", false).unwrap().expect("in doubt");
    db.close().unwrap();
}

/// Polls a maintenance future to its end; the engine's own threads do the work.
fn finish(mut m: pigeonhole_engine::PendingMaintenance) -> pigeonhole_engine::Result<()> {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let mut cx = Context::from_waker(Waker::noop());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Poll::Ready(r) = std::pin::Pin::new(&mut m).poll(&mut cx) {
            return r;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the maintenance never finished"
        );
        std::thread::yield_now();
    }
}

/// perf2's M1 on #2000: tablet owners aren't persisted, so a tablet moved before a prepare
/// would be placed elsewhere at the reopen than the share's holds. The open pins it to the
/// shard that logged the share: a write to its row is still refused while the share is in
/// doubt, and the decide applies there.
#[test]
fn a_reopen_keeps_an_in_doubt_shares_moved_tablet_on_its_shard() {
    let vfs = SimVfs::new(30);
    let moved_to = {
        let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
        let t = db
            .create_table("t", &[("f".into(), FamilyOptions::default())])
            .unwrap();
        let from = db.shard_of(t.id, b"r").expect("routed");
        let to = 1 - from;
        finish(db.move_tablet_pending(t.id, b"r", to as u16).unwrap()).unwrap();
        assert_eq!(db.shard_of(t.id, b"r"), Some(to));
        txn(&db, &t, b"r", &[b"r"], b"held")
            .prepare(b"m1", Durability::GroupSync)
            .unwrap();
        db.close().unwrap();
        to
    };
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db.table("t").expect("table t");
    assert_eq!(
        db.shard_of(t.id, b"r"),
        Some(moved_to),
        "the tablet is placed on the shard that logged the share"
    );
    // The holds are on the tablet's owner: a write to the row is refused while in doubt.
    let f = t.family("f").unwrap().id;
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, b"r", b"q", None, ValueRef::Bytes(b"other"))
        .unwrap();
    let w = db.commit(wb, Some(Durability::GroupSync));
    assert!(matches!(w, Err(Error::Busy)), "{w:?}");
    db.decide(b"m1", true).unwrap().expect("in doubt");
    assert_eq!(get_bytes(&db, &t, b"r").as_deref(), Some(&b"held"[..]));
    db.close().unwrap();
}

/// The read holds survive a reopen: a share logs the reads its shard validates, routed by
/// the tablet map its group validated with. Before #2000's fix the share was encoded on the
/// message's arrival, whose map hadn't the just-created table yet, so it logged no reads
/// and, after the reopen, a write to a row it read was admitted.
#[test]
fn a_shares_read_holds_survive_a_reopen() {
    let vfs = SimVfs::new(32);
    {
        let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
        let t = db
            .create_table("t", &[("f".into(), FamilyOptions::default())])
            .unwrap();
        txn(&db, &t, b"read", &[b"written"], b"v")
            .prepare(b"rh", Durability::GroupSync)
            .unwrap();
        db.close().unwrap();
    }
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db.table("t").expect("table t");
    let f = t.family("f").unwrap().id;
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, b"read", b"q", None, ValueRef::Bytes(b"x"))
        .unwrap();
    let w = db.commit(wb, Some(Durability::GroupSync));
    assert!(
        matches!(w, Err(Error::Busy)),
        "a write to a row it read: {w:?}"
    );
    db.decide(b"rh", false).unwrap().expect("in doubt");
    db.close().unwrap();
}

/// The non-blocking forms (for the model-check harness and async callers): `submit_prepare`
/// and `submit_decide` resolve as the blocking calls return, and a refused prepare whose
/// `PendingCommit` is dropped unread still releases its reservation when its coordination's
/// last handle goes (`ExternalReq`'s drop), so the xid prepares again.
#[test]
fn the_non_blocking_forms_resolve_and_a_dropped_refusal_releases_its_xid() {
    let vfs = SimVfs::new(33);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let f = t.family("f").unwrap().id;
    let p = txn(&db, &t, b"a", &[b"a", b"z"], b"v")
        .submit_prepare(b"nb", Durability::GroupSync)
        .unwrap()
        .wait()
        .unwrap();
    assert!(p.seqno > 0);
    let d = db
        .submit_decide(b"nb", true)
        .unwrap()
        .expect("in doubt")
        .wait()
        .unwrap();
    assert!(d.seqno > p.seqno);
    assert!(db.submit_decide(b"nb", true).unwrap().is_none(), "decided");

    // A prepare refused (`Conflict`: a row it read changed), its answer never read.
    let stale = txn(&db, &t, b"r", &[b"other"], b"v");
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, b"r", b"q", None, ValueRef::Bytes(b"changed"))
        .unwrap();
    db.commit(wb, None).unwrap();
    drop(
        stale
            .submit_prepare(b"again", Durability::GroupSync)
            .unwrap(),
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match txn(&db, &t, b"q", &[b"q"], b"v").prepare(b"again", Durability::GroupSync) {
            Ok(_) => break,
            Err(Error::InvalidArgument(_)) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the reservation was never released"
                );
                std::thread::yield_now();
            }
            Err(e) => panic!("{e:?}"),
        }
    }
    db.decide(b"again", false).unwrap().expect("in doubt");
    db.close().unwrap();
}

/// perf2's M1 re-review on #2000: tablet changes are each open's choice. A tablet moved by
/// an earlier open and held by an in-doubt share can't go back to `shard_for`'s shard, so
/// an open with tablet changes off is refused; one with them on places it on its share's
/// shard, and decides it.
#[test]
fn an_open_without_tablet_changes_is_refused_while_a_moved_tablet_is_held() {
    let vfs = SimVfs::new(34);
    {
        let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
        let t = db
            .create_table("t", &[("f".into(), FamilyOptions::default())])
            .unwrap();
        let to = 1 - db.shard_of(t.id, b"r").expect("routed");
        finish(db.move_tablet_pending(t.id, b"r", to as u16).unwrap()).unwrap();
        txn(&db, &t, b"r", &[b"r"], b"held")
            .prepare(b"off", Durability::GroupSync)
            .unwrap();
        db.close().unwrap();
    }
    let mut off = owned(Arc::clone(&vfs), 2);
    off.tablet_changes = false;
    assert!(matches!(
        Engine::open(Path::new(DB), off),
        Err(Error::Unsupported(_))
    ));
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db.table("t").expect("table t");
    db.decide(b"off", true).unwrap().expect("in doubt");
    assert_eq!(get_bytes(&db, &t, b"r").as_deref(), Some(&b"held"[..]));
    db.close().unwrap();
}

/// A share in doubt is logged, but a `None` decision writes no record, so a crash could
/// bring a decided share back in doubt: an external prepare at `None` is refused (found by
/// the model-check harness's external ops).
#[test]
fn an_external_prepare_at_none_is_refused() {
    let vfs = SimVfs::new(35);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    assert!(matches!(
        txn(&db, &t, b"n", &[b"n"], b"v").prepare(b"none", Durability::None),
        Err(Error::InvalidArgument(_))
    ));
    assert!(db.in_doubt().is_empty());
    // Refused before reserving: the xid prepares at a logged level.
    txn(&db, &t, b"n", &[b"n"], b"v")
        .prepare(b"none", Durability::Buffered)
        .unwrap();
    db.decide(b"none", false).unwrap().expect("in doubt");
    db.close().unwrap();
}

/// A plain commit across shards over a row an in-doubt share holds is refused `Busy`, as a
/// single is: it read nothing, so `Conflict` would be wrong (found by the model-check
/// harness, where a plain commit's `Conflict` is a protocol failure).
#[test]
fn a_plain_cross_shard_commit_over_a_held_row_is_busy_not_conflict() {
    let vfs = SimVfs::new(36);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let f = t.family("f").unwrap().id;
    // A row of another table on the other shard, so the plain commit is cross-shard.
    let u = db
        .create_table("u", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let uf = u.family("f").unwrap().id;
    let (held, other) = (b"held".to_vec(), b"other".to_vec());
    let here = db.shard_of(t.id, &held).expect("routed");
    if db.shard_of(u.id, &other) == Some(here) {
        finish(
            db.move_tablet_pending(u.id, &other, (1 - here) as u16)
                .unwrap(),
        )
        .unwrap();
    }
    txn(&db, &t, &held, &[held.as_slice()], b"v")
        .prepare(b"pl", Durability::GroupSync)
        .unwrap();
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, &held, b"q", None, ValueRef::Bytes(b"x"))
        .unwrap();
    wb.put(u.id, uf, &other, b"q", None, ValueRef::Bytes(b"y"))
        .unwrap();
    let w = db.commit(wb, Some(Durability::GroupSync));
    assert!(matches!(w, Err(Error::Busy)), "{w:?}");
    db.decide(b"pl", false).unwrap().expect("in doubt");
    db.close().unwrap();
}

/// A refused external round never retries (a retry runs as a plain commit, and would commit
/// it with no decision; found by the model-check harness). A plain cross-shard commit whose
/// DECISION is held keeps its shares undecided, so an external prepare reading one of its
/// rows is refused for the overlap: it answers `Busy` at once, nothing in doubt, nothing
/// written.
#[test]
fn a_refused_external_prepare_answers_busy_and_never_commits_on_a_retry() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let vfs = SimVfs::new(37);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let u = db
        .create_table("u", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let (f, uf) = (t.family("f").unwrap().id, u.family("f").unwrap().id);
    let here = db.shard_of(t.id, b"held").expect("routed");
    if db.shard_of(u.id, b"other") == Some(here) {
        finish(
            db.move_tablet_pending(u.id, b"other", (1 - here) as u16)
                .unwrap(),
        )
        .unwrap();
    }
    db.inject(Fault::HoldDecisionRecords, true);
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, b"held", b"q", None, ValueRef::Bytes(b"a"))
        .unwrap();
    wb.put(u.id, uf, b"other", b"q", None, ValueRef::Bytes(b"a"))
        .unwrap();
    let mut a = db.submit(wb, Some(Durability::GroupSync)).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut n = 0;
    loop {
        n += 1;
        let xid = format!("r{n}");
        let mut p = txn(&db, &t, b"held", &[b"zz"], b"v")
            .submit_prepare(xid.as_bytes(), Durability::GroupSync)
            .unwrap();
        let answer = loop {
            if let Poll::Ready(r) = std::pin::Pin::new(&mut p).poll(&mut cx) {
                break r;
            }
            if std::time::Instant::now() >= deadline {
                // Release the held DECISION first, so the engine can drop.
                db.release_held_decisions();
                panic!("the refused prepare waited to retry behind the overlap");
            }
            std::thread::yield_now();
        };
        match answer {
            // Before the commit's shares were held: not refused; let it go and try again.
            Ok(_) => {
                db.decide(xid.as_bytes(), false).unwrap().expect("in doubt");
                assert!(std::time::Instant::now() < deadline, "never refused");
                std::thread::yield_now();
            }
            Err(Error::Busy) => break,
            Err(e) => panic!("{e:?}"),
        }
    }
    assert!(db.in_doubt().is_empty());
    db.release_held_decisions();
    loop {
        if let Poll::Ready(r) = std::pin::Pin::new(&mut a).poll(&mut cx) {
            r.unwrap();
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(
        get_bytes(&db, &t, b"zz"),
        None,
        "the refused prepare wrote nothing"
    );
    db.close().unwrap();
}

/// A share reinstalled at a reopen and then decided commit keeps its PREPARE needed until
/// its writes are flushed (found by the model-check harness): its replayed record had no
/// slots, so another slot's flush let the checkpoint pass it with the writes still in a
/// memtable, and a crash then lost the acknowledged commit.
#[test]
fn a_reinstalled_shares_commit_survives_a_crash_after_another_slots_flush() {
    let vfs = SimVfs::new(38);
    let opts = || {
        let mut o = owned(Arc::clone(&vfs), 1);
        o.memtable_freeze_bytes = 0; // the floor: two arena chunks
        o
    };
    {
        let db = Engine::open(Path::new(DB), opts()).unwrap();
        let a = db
            .create_table("a", &[("f".into(), FamilyOptions::default())])
            .unwrap();
        db.create_table("b", &[("f".into(), FamilyOptions::default())])
            .unwrap();
        txn(&db, &a, b"x", &[b"x"], b"decided")
            .prepare(b"rs", Durability::GroupSync)
            .unwrap();
        db.close().unwrap();
    }
    {
        let db = Engine::open(Path::new(DB), opts()).unwrap();
        let b = db.table("b").expect("table b");
        db.decide(b"rs", true).unwrap().expect("in doubt");
        // Enough in b alone to freeze and flush its slot, which moves the checkpoint.
        let bf = b.family("f").unwrap().id;
        let flushes = db.metrics().flushes;
        let value = vec![7u8; 4 << 10];
        for i in 0..512u32 {
            let mut wb = WriteBatch::new();
            wb.put(
                b.id,
                bf,
                format!("r{i:05}").as_bytes(),
                b"q",
                None,
                ValueRef::Bytes(&value),
            )
            .unwrap();
            db.commit(wb, Some(Durability::GroupSync)).unwrap();
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while db.metrics().flushes == flushes {
            assert!(
                std::time::Instant::now() < deadline,
                "b's slot never flushed"
            );
            std::thread::yield_now();
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
        // A process crash: what was written stays, nothing more runs (no close, no flush).
        vfs.crash(pigeonhole_io::sim::CrashKind::Process);
        drop(db);
    }
    let db = Engine::open(Path::new(DB), opts()).unwrap();
    let a = db.table("a").expect("table a");
    assert_eq!(
        get_bytes(&db, &a, b"x").as_deref(),
        Some(&b"decided"[..]),
        "the decided commit survived the crash"
    );
    db.close().unwrap();
}

#[test]
fn a_tablet_change_is_given_up_while_an_in_doubt_share_reads_a_row_on_it() {
    // #2050: a share in doubt that only reads row `r` (it writes `w`, on another tablet)
    // holds `r` against writes. A move of `r`'s tablet would take the row to a shard with no
    // hold on it, where a write would land below the share's decision: the move is given up
    // (`Busy`) while the share is in doubt, as for a row it writes.
    let vfs = SimVfs::new(43);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let u = db
        .create_table("u", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let f = t.family("f").unwrap().id;
    let uf = u.family("f").unwrap().id;
    let from = db.shard_of(t.id, b"r").expect("routed");
    let to = 1 - from;
    let mut txn = db.begin().unwrap();
    let _ = txn.get(t.id, f, b"r", b"q").unwrap();
    txn.batch()
        .put(u.id, uf, b"w", b"q", None, ValueRef::Bytes(b"held"))
        .unwrap();
    txn.prepare(b"rm", Durability::GroupSync).unwrap();
    let moved = db
        .move_tablet_pending(t.id, b"r", to as u16)
        .and_then(finish);
    assert!(matches!(moved, Err(Error::Busy)), "{moved:?}");
    assert_eq!(db.shard_of(t.id, b"r"), Some(from), "the tablet stays");
    // The hold is still there: a write to `r` is refused.
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, b"r", b"q", None, ValueRef::Bytes(b"under"))
        .unwrap();
    let w = db.commit(wb, Some(Durability::GroupSync));
    assert!(matches!(w, Err(Error::Busy)), "{w:?}");
    db.decide(b"rm", true).unwrap().expect("in doubt");
    // Decided: the move goes through.
    finish(db.move_tablet_pending(t.id, b"r", to as u16).unwrap()).unwrap();
    assert_eq!(db.shard_of(t.id, b"r"), Some(to));
    db.close().unwrap();
}

#[test]
fn a_tablet_change_waits_for_an_undecided_internal_share_that_read_a_row_on_it() {
    // #2050, the D263 case: a cross-shard transaction that reads `r` and writes `w` on the
    // other shard, its decision held. A move of `r`'s tablet waits for the decision (an
    // internal share decides soon), rather than taking `r` to a shard where a write would
    // land below the share's decision seqno.
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let vfs = SimVfs::new(44);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let u = db
        .create_table("u", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let (f, uf) = (t.family("f").unwrap().id, u.family("f").unwrap().id);
    let here = db.shard_of(t.id, b"r").expect("routed");
    let other = 1 - here;
    if db.shard_of(u.id, b"w") == Some(here) {
        finish(db.move_tablet_pending(u.id, b"w", other as u16).unwrap()).unwrap();
    }
    // Its commit `Decide` to `r`'s shard is held (`Fault::HoldDecides`): that share stays
    // undecided there. (Holding only the DECISION record isn't enough: D286 sends early
    // `Decide`s that the participant applies meanwhile, so the share could be decided before
    // the move, the second way #2056's CI run raced.)
    db.inject(Fault::HoldDecides, true);
    let mut reader = db.begin().unwrap();
    let _ = reader.get(t.id, f, b"r", b"q").unwrap();
    reader
        .batch()
        .put(u.id, uf, b"w", b"q", None, ValueRef::Bytes(b"v"))
        .unwrap();
    let mut commit = reader.submit(Some(Durability::GroupSync)).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    // Its coordinator decided once a `Decide` is held, which it sends only after every
    // participant prepared: `r`'s shard holds the share, undecided. (A probe on `w` proved
    // only the coordinator's own share, admitted first, while the PREPARE to `r`'s shard
    // could still be on its way: the first way #2056's CI run raced.)
    while db.held_decides() == 0 {
        assert!(std::time::Instant::now() < deadline, "never decided");
        std::thread::yield_now();
    }
    let mut moving = db.move_tablet_pending(t.id, b"r", other as u16).unwrap();
    let held_until = std::time::Instant::now() + std::time::Duration::from_millis(300);
    while std::time::Instant::now() < held_until {
        if let Poll::Ready(r) = std::pin::Pin::new(&mut moving).poll(&mut cx) {
            db.inject(Fault::HoldDecides, false);
            db.release_held_decides(usize::MAX);
            panic!("the move finished over an undecided share's read: {r:?}");
        }
        std::thread::yield_now();
    }
    assert_eq!(db.shard_of(t.id, b"r"), Some(here), "the tablet stays");
    db.inject(Fault::HoldDecides, false);
    db.release_held_decides(usize::MAX);
    loop {
        if let Poll::Ready(r) = std::pin::Pin::new(&mut commit).poll(&mut cx) {
            r.unwrap();
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the commit never decided"
        );
        std::thread::yield_now();
    }
    finish(moving).unwrap();
    assert_eq!(db.shard_of(t.id, b"r"), Some(other));
    db.close().unwrap();
}

/// A transaction that only reads `rows`.
fn reader(db: &Engine, t: &pigeonhole_engine::TableInfo, rows: &[&[u8]]) -> pigeonhole_engine::Txn {
    let f = t.family("f").unwrap().id;
    let mut txn = db.begin().unwrap();
    for row in rows {
        let _ = txn.get(t.id, f, row, b"q").unwrap();
    }
    txn
}

#[test]
fn a_branch_that_only_read_logs_its_reads_holds_them_and_is_decided_across_a_reopen() {
    // D329 2a: a writing spanning transaction's read-only branch. Its prepare logs the reads
    // with an empty batch and holds them: a write to one is refused at once while it's in
    // doubt, across a reopen too, and either decision lets writes through again, writing
    // nothing itself.
    let vfs = SimVfs::new(41);
    let rows: Vec<Vec<u8>> = (0..16).map(|i| format!("row{i:02}").into_bytes()).collect();
    let rows: Vec<&[u8]> = rows.iter().map(Vec::as_slice).collect();
    {
        let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
        let t = db
            .create_table("t", &[("f".into(), FamilyOptions::default())])
            .unwrap();
        let f = t.family("f").unwrap().id;
        let mut wb = WriteBatch::new();
        wb.put(t.id, f, b"row03", b"q", None, ValueRef::Bytes(b"before"))
            .unwrap();
        db.commit(wb, Some(Durability::GroupSync)).unwrap();

        let p = reader(&db, &t, &rows)
            .prepare(b"r1", Durability::GroupSync)
            .unwrap();
        assert!(p.seqno > 0);
        let doubt: Vec<Vec<u8>> = db.in_doubt().into_iter().map(|(x, _)| x).collect();
        assert_eq!(doubt, [b"r1".to_vec()]);
        // A write to a row it read: refused at once.
        let mut wb = WriteBatch::new();
        wb.put(t.id, f, b"row03", b"q", None, ValueRef::Bytes(b"no"))
            .unwrap();
        let w = db.commit(wb, Some(Durability::GroupSync));
        assert!(matches!(w, Err(Error::Busy)), "{w:?}");
        // A row it didn't read: written.
        let mut wb = WriteBatch::new();
        wb.put(t.id, f, b"elsewhere", b"q", None, ValueRef::Bytes(b"yes"))
            .unwrap();
        db.commit(wb, Some(Durability::GroupSync)).unwrap();
        // Another read-only branch over a row it read can prepare too: reads don't conflict.
        reader(&db, &t, &rows[..2])
            .prepare(b"r2", Durability::GroupSync)
            .unwrap();
        db.close().unwrap();
    }
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db.table("t").expect("table t");
    let f = t.family("f").unwrap().id;
    let mut doubt: Vec<Vec<u8>> = db.in_doubt().into_iter().map(|(x, _)| x).collect();
    doubt.sort();
    assert_eq!(doubt, [b"r1".to_vec(), b"r2".to_vec()]);
    // The holds are back after the reopen.
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, b"row03", b"q", None, ValueRef::Bytes(b"no"))
        .unwrap();
    assert!(matches!(
        db.commit(wb, Some(Durability::GroupSync)),
        Err(Error::Busy)
    ));
    let c = db.decide(b"r1", true).unwrap().expect("in doubt");
    assert!(c.seqno > 0);
    db.decide(b"r2", false).unwrap().expect("in doubt");
    assert!(db.in_doubt().is_empty());
    // Decided: writes go through, and the commit wrote nothing.
    assert_eq!(
        get_bytes(&db, &t, b"row03").as_deref(),
        Some(&b"before"[..])
    );
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, b"row03", b"q", None, ValueRef::Bytes(b"after"))
        .unwrap();
    db.commit(wb, Some(Durability::GroupSync)).unwrap();
    assert_eq!(get_bytes(&db, &t, b"row03").as_deref(), Some(&b"after"[..]));
    db.close().unwrap();
    // A reopen after both decisions finds nothing in doubt, and the later write stands.
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db.table("t").expect("table t");
    assert!(db.in_doubt().is_empty());
    assert_eq!(get_bytes(&db, &t, b"row03").as_deref(), Some(&b"after"[..]));
    db.close().unwrap();
}

#[test]
fn a_sole_reads_only_share_keeps_its_prepare_until_its_commit_is_written() {
    // The model check's find on 2a: a reads-only branch on one shard is its own coordinator
    // and only participant, with nothing to flush. At Buffered its Decide goes out early
    // (D286) and applies the share; with no slot and no other holder to wait on, its
    // PREPARE left the log at the next checkpoint, before the COMMIT was written (the debug
    // assertion where the COMMIT is logged). `Fault::HoldDecisionRecords` holds the COMMIT
    // while writes drive checkpoints.
    let vfs = SimVfs::new(46);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    put(&db, &t, b"a", b"v").unwrap();
    // Flushed, so the PREPARE is the front of the shard's log (its checkpoint pops in order).
    finish(db.flush_pending().unwrap()).unwrap();
    reader(&db, &t, &[b"a"])
        .prepare(b"sole", Durability::Buffered)
        .unwrap();
    db.inject(Fault::HoldDecisionRecords, true);
    let (done, rx) = std::sync::mpsc::channel();
    let decider = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || done.send(db.decide(b"sole", true)).unwrap())
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !db.in_doubt().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the decide never reached its coordinator"
        );
        std::thread::yield_now();
    }
    // Writes to the shard drive its checkpoint while the COMMIT is held. They wait behind
    // the held decision to become visible, so each is written from its own thread, and the
    // test waits until the shard has logged all but one of them (the PREPARE gone or not).
    let shard = db.shard_of(t.id, b"a").expect("routed");
    let base = db.logged_records(shard);
    const N: u64 = 16;
    let writes: Vec<_> = (0..N)
        .map(|i| {
            let (db, t) = (Arc::clone(&db), Arc::clone(&t));
            std::thread::spawn(move || put(&db, &t, format!("x{i}").as_bytes(), b"v").unwrap())
        })
        .collect();
    while db.logged_records(shard) + 1 < base + N {
        assert!(
            std::time::Instant::now() < deadline,
            "the writes were never logged: {} records, {base} before",
            db.logged_records(shard)
        );
        std::thread::yield_now();
    }
    db.release_held_decisions();
    let c = rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the decide never returned")
        .unwrap()
        .expect("in doubt");
    assert!(c.seqno > 0);
    decider.join().unwrap();
    for w in writes {
        w.join().unwrap();
    }
    db.close().unwrap();
}

#[test]
fn a_branch_that_only_read_a_row_since_written_conflicts() {
    let vfs = SimVfs::new(42);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let f = t.family("f").unwrap().id;
    let r = reader(&db, &t, &[b"row07"]);
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, b"row07", b"q", None, ValueRef::Bytes(b"since"))
        .unwrap();
    db.commit(wb, Some(Durability::GroupSync)).unwrap();
    assert!(matches!(
        r.prepare(b"r3", Durability::GroupSync),
        Err(Error::Conflict)
    ));
    assert!(db.in_doubt().is_empty());
    db.close().unwrap();
}

// ---- read holds (ICR 0140 amendment 1, D329 PR 2a) ----------------------------------------

fn put(
    db: &Engine,
    t: &pigeonhole_engine::TableInfo,
    row: &[u8],
    value: &[u8],
) -> pigeonhole_engine::Result<()> {
    let f = t.family("f").unwrap().id;
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, row, b"q", None, ValueRef::Bytes(value))
        .unwrap();
    db.commit(wb, Some(Durability::GroupSync)).map(drop)
}

#[test]
fn a_read_hold_refuses_writes_to_its_rows_at_once_until_released() {
    let vfs = SimVfs::new(51);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let rows: Vec<Vec<u8>> = (0..8).map(|i| format!("row{i:02}").into_bytes()).collect();
    let rows: Vec<&[u8]> = rows.iter().map(Vec::as_slice).collect();
    put(&db, &t, b"row03", b"before").unwrap();
    let hold = reader(&db, &t, &rows).hold_reads().unwrap();
    // Nothing logged, nothing in doubt.
    assert!(db.in_doubt().is_empty());
    // A write to a held row: refused at once, a single (a one-shard transaction's commit
    // too) `Busy`, a prepare `Conflict`.
    assert!(matches!(put(&db, &t, b"row03", b"no"), Err(Error::Busy)));
    assert!(matches!(
        txn(&db, &t, b"elsewhere", &[b"row05"], b"no").commit(Some(Durability::GroupSync)),
        Err(Error::Busy)
    ));
    assert!(matches!(
        txn(&db, &t, b"elsewhere", &[b"row05"], b"no").prepare(b"h1", Durability::GroupSync),
        Err(Error::Conflict)
    ));
    assert!(db.in_doubt().is_empty());
    // Reads go on, rows not held take writes, and another hold over the same rows is fine.
    assert_eq!(
        get_bytes(&db, &t, b"row03").as_deref(),
        Some(&b"before"[..])
    );
    put(&db, &t, b"elsewhere", b"yes").unwrap();
    let second = reader(&db, &t, &rows[..2]).hold_reads().unwrap();
    assert!(hold.release().unwrap(), "held throughout");
    assert!(second.release().unwrap());
    put(&db, &t, b"row03", b"after").unwrap();
    assert_eq!(get_bytes(&db, &t, b"row03").as_deref(), Some(&b"after"[..]));
    db.close().unwrap();
}

#[test]
fn a_dropped_read_hold_lets_writes_through() {
    let vfs = SimVfs::new(52);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let hold = reader(&db, &t, &[b"r"]).hold_reads().unwrap();
    assert!(matches!(put(&db, &t, b"r", b"no"), Err(Error::Busy)));
    drop(hold);
    // The release is sent without waiting: the next write may still meet it.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while put(&db, &t, b"r", b"yes").is_err() {
        assert!(
            std::time::Instant::now() < deadline,
            "the dropped hold stayed"
        );
        std::thread::yield_now();
    }
    db.close().unwrap();
}

#[test]
fn a_read_hold_of_a_row_written_since_its_snapshot_conflicts() {
    let vfs = SimVfs::new(53);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let r = reader(&db, &t, &[b"a", b"row07", b"z"]);
    put(&db, &t, b"row07", b"since").unwrap();
    assert!(matches!(r.hold_reads(), Err(Error::Conflict)));
    // Nothing left held: every row takes writes.
    for row in [&b"a"[..], b"z"] {
        put(&db, &t, row, b"v").unwrap();
    }
    db.close().unwrap();
}

#[test]
fn a_read_hold_over_a_row_a_share_in_doubt_writes_conflicts() {
    let vfs = SimVfs::new(54);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    txn(&db, &t, b"x", &[b"w"], b"v")
        .prepare(b"d1", Durability::GroupSync)
        .unwrap();
    assert!(matches!(
        reader(&db, &t, &[b"w"]).hold_reads(),
        Err(Error::Conflict)
    ));
    db.decide(b"d1", false).unwrap().expect("in doubt");
    reader(&db, &t, &[b"w"])
        .hold_reads()
        .unwrap()
        .release()
        .unwrap();
    db.close().unwrap();
}

#[test]
fn a_read_hold_lost_to_a_close_releases_false() {
    let vfs = SimVfs::new(55);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let hold = reader(&db, &t, &[b"r"]).hold_reads().unwrap();
    db.close().unwrap();
    assert!(!hold.release().unwrap());
    // A reopen holds nothing.
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db.table("t").expect("table t");
    put(&db, &t, b"r", b"v").unwrap();
    db.close().unwrap();
}

#[test]
fn read_holds_count_against_the_in_doubt_share_limit() {
    let vfs = SimVfs::new(56);
    let mut o = owned(Arc::clone(&vfs), 2);
    o.in_doubt_limits = (1, 0);
    let db = Engine::open(Path::new(DB), o).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let hold = reader(&db, &t, &[b"r"]).hold_reads().unwrap();
    assert!(matches!(
        txn(&db, &t, b"a", &[b"b"], b"v").prepare(b"l1", Durability::GroupSync),
        Err(Error::Busy)
    ));
    assert!(matches!(
        reader(&db, &t, &[b"s"]).hold_reads(),
        Err(Error::Busy)
    ));
    assert!(hold.release().unwrap());
    txn(&db, &t, b"a", &[b"b"], b"v")
        .prepare(b"l1", Durability::GroupSync)
        .unwrap();
    assert!(matches!(
        reader(&db, &t, &[b"s"]).hold_reads(),
        Err(Error::Busy)
    ));
    db.decide(b"l1", true).unwrap();
    db.close().unwrap();
}

#[test]
fn a_tablet_change_is_given_up_while_a_read_hold_holds_a_row_on_it() {
    let vfs = SimVfs::new(57);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let from = db.shard_of(t.id, b"r").expect("routed");
    let to = 1 - from;
    let hold = reader(&db, &t, &[b"r"]).hold_reads().unwrap();
    let moved = db
        .move_tablet_pending(t.id, b"r", to as u16)
        .and_then(finish);
    assert!(matches!(moved, Err(Error::Busy)), "{moved:?}");
    assert_eq!(db.shard_of(t.id, b"r"), Some(from));
    assert!(hold.release().unwrap());
    finish(db.move_tablet_pending(t.id, b"r", to as u16).unwrap()).unwrap();
    db.close().unwrap();
}

#[test]
fn releasing_a_hold_wakes_a_commit_refused_over_a_row_it_held() {
    // perf2's S1 on #2062: a PREPARE refused over an undecided share's read (`behind: None`)
    // is woken at a share's decision only once no share and no hold covers its rows. With a
    // hold on the row too, the share's decision leaves it waiting, so the hold's release
    // must wake it, or it waits out D241's retry timeout (30 s) and fails `Busy`.
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let vfs = SimVfs::new(59);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let u = db
        .create_table("u", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let (f, uf) = (t.family("f").unwrap().id, u.family("f").unwrap().id);
    let here = db.shard_of(t.id, b"r").expect("routed");
    if db.shard_of(u.id, b"x") == Some(here) {
        finish(
            db.move_tablet_pending(u.id, b"x", (1 - here) as u16)
                .unwrap(),
        )
        .unwrap();
    }
    let mut cx = Context::from_waker(Waker::noop());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    // S reads `r` and writes `x` on the other shard; its Decide to `r`'s shard is held, so
    // that share stays undecided with its read of `r`.
    db.inject(Fault::HoldDecides, true);
    let mut sharer = db.begin().unwrap();
    let _ = sharer.get(t.id, f, b"r", b"q").unwrap();
    sharer
        .batch()
        .put(u.id, uf, b"x", b"q", None, ValueRef::Bytes(b"s"))
        .unwrap();
    let mut share = sharer.submit(Some(Durability::GroupSync)).unwrap();
    while db.held_decides() == 0 {
        assert!(std::time::Instant::now() < deadline, "S never decided");
        std::thread::yield_now();
    }
    // P writes `r` (and `y` on the other shard): refused over S's read, with no older
    // commit to wait behind.
    db.record_history(true);
    let _ = db.take_refused_attempts();
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, b"r", b"q", None, ValueRef::Bytes(b"p"))
        .unwrap();
    wb.put(u.id, uf, b"y", b"q", None, ValueRef::Bytes(b"p"))
        .unwrap();
    let mut p = db.submit(wb, Some(Durability::GroupSync)).unwrap();
    while db.take_refused_attempts().is_empty() {
        assert!(std::time::Instant::now() < deadline, "P was never refused");
        assert!(std::pin::Pin::new(&mut p).poll(&mut cx).is_pending());
        std::thread::yield_now();
    }
    // A hold on `r`: S only read it, so the hold is taken.
    let hold = reader(&db, &t, &[b"r"]).hold_reads().unwrap();
    // S decides: `r` is still held, so P stays refused.
    db.inject(Fault::HoldDecides, false);
    db.release_held_decides(usize::MAX);
    loop {
        if let Poll::Ready(r) = std::pin::Pin::new(&mut share).poll(&mut cx) {
            r.unwrap();
            break;
        }
        assert!(std::time::Instant::now() < deadline, "S never answered");
        std::thread::yield_now();
    }
    // The hold's release wakes P, which commits well inside the retry timeout.
    assert!(hold.release().unwrap());
    let woken = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if let Poll::Ready(r) = std::pin::Pin::new(&mut p).poll(&mut cx) {
            r.unwrap();
            break;
        }
        assert!(
            std::time::Instant::now() < woken,
            "P wasn't woken by the hold's release"
        );
        std::thread::yield_now();
    }
    assert_eq!(get_bytes(&db, &t, b"r").as_deref(), Some(&b"p"[..]));
    db.close().unwrap();
}

#[test]
fn a_read_of_a_table_dropped_since_cant_be_held() {
    // perf2's nit on #2062: a read the engine's view can't route (its table dropped since)
    // fails the hold, rather than leaving it out.
    let vfs = SimVfs::new(60);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let u = db
        .create_table("u", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let mut txn = db.begin().unwrap();
    for (table, row) in [(&t, b"a"), (&u, b"b")] {
        let f = table.family("f").unwrap().id;
        let _ = txn.get(table.id, f, row, b"q").unwrap();
    }
    db.drop_table(u.id).unwrap();
    let refused = txn.hold_reads();
    assert!(matches!(refused, Err(Error::Conflict)), "{refused:?}");
    db.close().unwrap();
}

#[test]
fn a_read_hold_is_refused_while_a_waiting_single_writes_its_row() {
    // perf2's T1 on the 2a design: a single waiting behind an undecided share is admitted
    // later without checking holds (D267's `waited`), so a hold over a row it writes would
    // be passed by it. The hold is refused instead.
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let vfs = SimVfs::new(58);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let u = db
        .create_table("u", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let (f, uf) = (t.family("f").unwrap().id, u.family("f").unwrap().id);
    let here = db.shard_of(t.id, b"w").expect("routed");
    assert_eq!(db.shard_of(t.id, b"r"), Some(here), "one tablet");
    if db.shard_of(u.id, b"x") == Some(here) {
        finish(
            db.move_tablet_pending(u.id, b"x", (1 - here) as u16)
                .unwrap(),
        )
        .unwrap();
    }
    // A cross-shard commit that reads `w` (and writes `x` on the other shard, its
    // coordinator), its commit `Decide` to `w`'s shard held: that share stays undecided,
    // holding its read of `w`. (A share that *writes* `w` wouldn't do: a blind single over
    // an undecided write is admitted and ordered (D271), not held back.)
    db.inject(Fault::HoldDecides, true);
    let mut sharer = db.begin().unwrap();
    let _ = sharer.get(t.id, f, b"w", b"q").unwrap();
    sharer
        .batch()
        .put(u.id, uf, b"x", b"q", None, ValueRef::Bytes(b"share"))
        .unwrap();
    let mut share = sharer.submit(Some(Durability::GroupSync)).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    // Decided at its coordinator once a `Decide` is held: `w`'s shard prepared its share.
    while db.held_decides() == 0 {
        assert!(std::time::Instant::now() < deadline, "never decided");
        std::thread::yield_now();
    }
    // A single writing `w` and `r` then waits behind it.
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, b"w", b"q", None, ValueRef::Bytes(b"single"))
        .unwrap();
    wb.put(t.id, f, b"r", b"q", None, ValueRef::Bytes(b"single"))
        .unwrap();
    let mut single = db.submit(wb, Some(Durability::GroupSync)).unwrap();
    let waited_until = std::time::Instant::now() + std::time::Duration::from_millis(100);
    while std::time::Instant::now() < waited_until {
        assert!(
            std::pin::Pin::new(&mut single).poll(&mut cx).is_pending(),
            "the single didn't wait behind the share"
        );
        std::thread::yield_now();
    }
    // A hold of `r`, which no share writes but the waiting single does: refused.
    let refused = reader(&db, &t, &[b"r"]).hold_reads();
    assert!(matches!(refused, Err(Error::Conflict)), "{refused:?}");
    db.inject(Fault::HoldDecides, false);
    db.release_held_decides(usize::MAX);
    for pc in [&mut share, &mut single] {
        loop {
            if let Poll::Ready(r) = std::pin::Pin::new(&mut *pc).poll(&mut cx) {
                r.unwrap();
                break;
            }
            assert!(std::time::Instant::now() < deadline, "never decided");
            std::thread::yield_now();
        }
    }
    assert_eq!(get_bytes(&db, &t, b"r").as_deref(), Some(&b"single"[..]));
    db.close().unwrap();
}

#[test]
fn a_read_hold_needs_reads_and_no_writes() {
    let vfs = SimVfs::new(59);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    assert!(matches!(
        txn(&db, &t, b"a", &[b"b"], b"v").hold_reads(),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        db.begin().unwrap().hold_reads(),
        Err(Error::InvalidArgument(_))
    ));
    db.close().unwrap();
}

#[test]
fn a_read_whose_tablet_moved_to_a_participant_after_it_validated_is_still_validated() {
    // The CI failure of #2054's test, made deterministic. A cross-shard commit reads `r`
    // (shard `here`) and writes `w` (shard `other`, its coordinator), after a write to `r`
    // since its snapshot. The coordinator admits its own share first, while `r` isn't its
    // row, so it doesn't validate it; the PREPARE to `here` is held (`Fault::HoldPrepares`)
    // while `r`'s tablet moves to `other`. Released, `here` finds `r` now owned by a
    // participant and leaves it to that one, which validated before it owned it: nobody
    // would validate `r`. The commit must fail `Conflict` (or be retried through the new
    // map and fail there), never commit over the changed read.
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let vfs = SimVfs::new(45);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let u = db
        .create_table("u", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let (f, uf) = (t.family("f").unwrap().id, u.family("f").unwrap().id);
    let here = db.shard_of(t.id, b"r").expect("routed");
    let other = 1 - here;
    if db.shard_of(u.id, b"w") == Some(here) {
        finish(db.move_tablet_pending(u.id, b"w", other as u16).unwrap()).unwrap();
    }
    let mut txn = db.begin().unwrap();
    let _ = txn.get(t.id, f, b"r", b"q").unwrap();
    txn.batch()
        .put(u.id, uf, b"w", b"q", None, ValueRef::Bytes(b"v"))
        .unwrap();
    // `r` changes after the snapshot.
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, b"r", b"q", None, ValueRef::Bytes(b"since"))
        .unwrap();
    db.commit(wb, Some(Durability::GroupSync)).unwrap();
    db.inject(Fault::HoldPrepares, true);
    let mut commit = txn.submit(Some(Durability::GroupSync)).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    // The PREPARE to `here` is held, and the coordinator admitted its own share, before the
    // move: on conditions, not a clock (perf2's S1 on #2058: a move first would route the
    // coordinator's share with the new map, which then validates `r` itself, and the test
    // would pass without reaching the hole).
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while db.held_prepares() == 0 || db.shares_tracked(other) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the coordinator's share was never admitted"
        );
        assert!(std::pin::Pin::new(&mut commit).poll(&mut cx).is_pending());
        std::thread::yield_now();
    }
    assert_eq!(db.shares_tracked(here), 0, "r's shard has seen nothing yet");
    finish(db.move_tablet_pending(t.id, b"r", other as u16).unwrap()).unwrap();
    assert_eq!(db.shard_of(t.id, b"r"), Some(other));
    db.inject(Fault::HoldPrepares, false);
    assert!(db.release_held_prepares() > 0, "no PREPARE was held");
    let r = loop {
        if let Poll::Ready(r) = std::pin::Pin::new(&mut commit).poll(&mut cx) {
            break r;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the commit never answered"
        );
        std::thread::yield_now();
    };
    assert!(matches!(r, Err(Error::Conflict)), "{r:?}");
    assert_eq!(
        get_bytes(&db, &u, b"w"),
        None,
        "nothing written over the stale read"
    );
    db.close().unwrap();
}

/// Polls `f` until it resolves, panicking past `secs` seconds (engine-owned shards run it).
fn resolve<F: std::future::Future + Unpin>(mut f: F, secs: u64) -> F::Output {
    use std::task::{Context, Poll, Waker};
    let mut cx = Context::from_waker(Waker::noop());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    loop {
        if let Poll::Ready(r) = std::pin::Pin::new(&mut f).poll(&mut cx) {
            return r;
        }
        assert!(std::time::Instant::now() < deadline, "never resolved");
        std::thread::yield_now();
    }
}

/// #2059: the non-blocking forms. `submit_hold_reads` resolves to the hold (writes to its
/// rows refused at once while it lives), `submit_release` to whether it lasted, and a hold
/// dropped before it resolves releases what its shards took.
#[test]
fn the_non_blocking_hold_and_release_resolve_as_the_blocking_forms_do() {
    let vfs = SimVfs::new(58);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let rows: [&[u8]; 3] = [b"a", b"m", b"z"];
    let hold = resolve(reader(&db, &t, &rows).submit_hold_reads().unwrap(), 10).unwrap();
    assert!(matches!(put(&db, &t, b"m", b"no"), Err(Error::Busy)));
    assert!(resolve(hold.submit_release(), 10), "held throughout");
    put(&db, &t, b"m", b"yes").unwrap();
    // Refused as `hold_reads` is: a read changed since the snapshot conflicts.
    let stale = reader(&db, &t, &[b"a"]);
    put(&db, &t, b"a", b"newer").unwrap();
    assert!(matches!(
        resolve(stale.submit_hold_reads().unwrap(), 10),
        Err(Error::Conflict)
    ));
    // Dropped unresolved: whatever its shards took is released, so writes go through.
    drop(reader(&db, &t, &rows).submit_hold_reads().unwrap());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while put(&db, &t, b"z", b"after").is_err() {
        assert!(
            std::time::Instant::now() < deadline,
            "the dropped hold stayed"
        );
        std::thread::yield_now();
    }
    // A hold lost to a close answers its release `false`.
    let hold = resolve(reader(&db, &t, &[b"a"]).submit_hold_reads().unwrap(), 10).unwrap();
    db.close().unwrap();
    assert!(!resolve(hold.submit_release(), 10));
}

/// Lets the held `Decide`s go when dropped (`Fault::HoldDecides`).
struct ReleaseDecides<'a>(&'a Engine);

impl Drop for ReleaseDecides<'_> {
    fn drop(&mut self) {
        self.0.inject(Fault::HoldDecides, false);
        self.0.release_held_decides(usize::MAX);
    }
}

/// #2059's M3: a hold over a row a waiting single writes conflicts. A cross-shard
/// transaction reads `r` (and writes `w` on the other shard), its decision held, so its share
/// on `r`'s shard stays undecided with `r` among its reads. A single writing `r` then waits
/// for that decision (D263), and a hold of `r`, which reaches the shard after it, must
/// answer `Conflict`: the single, admitted once the share is decided, would otherwise land
/// past the hold. Only the waiting-single check sees it: the share writes `w`, not `r`, and
/// nothing is applied to `r` yet.
#[test]
fn a_read_hold_over_a_row_a_waiting_single_writes_conflicts() {
    let vfs = SimVfs::new(60);
    let db = Engine::open(Path::new(DB), owned(Arc::clone(&vfs), 2)).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let u = db
        .create_table("u", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let (f, uf) = (t.family("f").unwrap().id, u.family("f").unwrap().id);
    let here = db.shard_of(t.id, b"r").expect("routed");
    let other = 1 - here;
    if db.shard_of(u.id, b"w") == Some(here) {
        finish(db.move_tablet_pending(u.id, b"w", other as u16).unwrap()).unwrap();
    }
    db.inject(Fault::HoldDecides, true);
    // However the test ends: a close (an unwinding drop's too) waits for the held decision.
    let _release = ReleaseDecides(&db);
    let mut spanning = db.begin().unwrap();
    let _ = spanning.get(t.id, f, b"r", b"q").unwrap();
    spanning
        .batch()
        .put(u.id, uf, b"w", b"q", None, ValueRef::Bytes(b"v"))
        .unwrap();
    let commit = spanning.submit(Some(Durability::GroupSync)).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    // Decided once a `Decide` is held, which goes out only after every participant
    // prepared: `r`'s shard holds the share, undecided.
    while db.held_decides() == 0 {
        assert!(std::time::Instant::now() < deadline, "never decided");
        std::thread::yield_now();
    }
    // A single writing `r` waits for the share. The hold is submitted after it from this
    // thread, so `r`'s shard takes it after the single.
    let mut wb = WriteBatch::new();
    wb.put(t.id, f, b"r", b"q", None, ValueRef::Bytes(b"single"))
        .unwrap();
    let waits = db.metrics().cross_shard.share_waits;
    let single = db.submit(wb, Some(Durability::GroupSync)).unwrap();
    // Held back behind the share once a group counts it: only then is it a waiting single
    // (a commit may reach its shard late, a wait for room, so its submission alone isn't).
    while db.metrics().cross_shard.share_waits == waits {
        assert!(
            std::time::Instant::now() < deadline,
            "the single never waited"
        );
        std::thread::yield_now();
    }
    let held = resolve(reader(&db, &t, &[b"r"]).submit_hold_reads().unwrap(), 10);
    assert!(
        matches!(held, Err(Error::Conflict)),
        "a hold over a row a waiting single writes: {held:?}"
    );
    db.inject(Fault::HoldDecides, false);
    db.release_held_decides(usize::MAX);
    resolve(commit, 10).unwrap();
    resolve(single, 10).unwrap();
    assert_eq!(get_bytes(&db, &t, b"r").as_deref(), Some(&b"single"[..]));
    // With nothing waiting, the hold is taken.
    let hold = resolve(reader(&db, &t, &[b"r"]).submit_hold_reads().unwrap(), 10).unwrap();
    assert!(resolve(hold.submit_release(), 10));
    db.close().unwrap();
}

/// simp724 on #2337 (ICR 0149): a live external share whose second participant's PREPARE is
/// logged only after a higher single commit was delivered still goes out as one Prepared,
/// every participant's share in it. A prune of half-read shares at each emission (proposed
/// once, then taken out) would drop its first part at that commit and never queue it: the
/// coverage hole the stream order closes.
#[test]
fn a_live_share_completed_after_a_higher_commit_was_delivered_is_still_prepared() {
    use pigeonhole_engine::{FeedOptions, FeedSpec, FeedStart, Next};
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let vfs = SimVfs::new(49);
    let mut o = owned(Arc::clone(&vfs), 2);
    let mut f = FeedOptions::default();
    f.retention_bytes = 16 << 20;
    o.feed = Some(f);
    let db = Engine::open(Path::new(DB), o).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let u = db
        .create_table("u", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let (fam, ufam) = (t.family("f").unwrap().id, u.family("f").unwrap().id);
    // X writes `t`'s row first (its shard coordinates) and `u`'s on the other shard; the
    // higher single writes another row of `t`, outside X's holds.
    let here = db.shard_of(t.id, b"x").expect("routed");
    if db.shard_of(u.id, b"x") == Some(here) {
        finish(
            db.move_tablet_pending(u.id, b"x", (1 - here) as u16)
                .unwrap(),
        )
        .unwrap();
    }
    let mut feed = db
        .feed(FeedSpec {
            tables: vec![t.id, u.id],
            prefix: Vec::new(),
            durable: false,
            start: FeedStart::Now,
        })
        .unwrap();
    feed.include_prepares().unwrap();
    db.inject(Fault::HoldPrepares, true);
    let mut txn = db.begin().unwrap();
    txn.batch()
        .put(t.id, fam, b"x", b"q", None, ValueRef::Bytes(b"x"))
        .unwrap();
    txn.batch()
        .put(u.id, ufam, b"x", b"q", None, ValueRef::Bytes(b"x"))
        .unwrap();
    let mut prepare = txn.submit_prepare(b"live", Durability::GroupSync).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    // The coordinator logged its own part; the other participant's PREPARE is held.
    while db.held_prepares() == 0 {
        assert!(std::time::Instant::now() < deadline, "nothing was held");
        assert!(std::pin::Pin::new(&mut prepare).poll(&mut cx).is_pending());
        std::thread::yield_now();
    }
    // A higher single commit, delivered while X is half read.
    let mut wb = WriteBatch::new();
    wb.put(t.id, fam, b"single", b"q", None, ValueRef::Bytes(b"s"))
        .unwrap();
    let info = db.commit(wb, Some(Durability::GroupSync)).unwrap();
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "the single never came"
        );
        if let Next::Commit(c) = feed.try_next().unwrap()
            && c.seqno == info.seqno
        {
            break;
        }
        assert!(feed.take_prepared().is_none(), "X isn't whole yet");
        std::thread::yield_now();
    }
    // X's last part, logged now.
    db.inject(Fault::HoldPrepares, false);
    assert!(db.release_held_prepares() > 0);
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "the prepare never answered"
        );
        if let Poll::Ready(r) = std::pin::Pin::new(&mut prepare).poll(&mut cx) {
            r.unwrap();
            break;
        }
        std::thread::yield_now();
    }
    let prepared = loop {
        assert!(
            std::time::Instant::now() < deadline,
            "X was never delivered as prepared"
        );
        let _ = feed.try_next().unwrap();
        if let Some(p) = feed.take_prepared() {
            break p;
        }
        std::thread::yield_now();
    };
    assert_eq!(&*prepared.xid, b"live");
    assert_eq!(prepared.shares.len(), 2, "every participant's share");
}

/// simp724 on #2337 (ICR 0149): a share read from the log goes out as prepared only once its
/// coordinator has it in doubt, every share logged at its durability (the feed's frontier
/// says nothing of a prepare). Held before that, the feed delivers no Prepared, and a later
/// single on the other shard passes it. Released, the share goes out with no write after
/// it: the coordinator wakes a waiting async poll once the share is in doubt.
#[test]
fn a_share_goes_out_as_prepared_only_once_its_coordinator_has_it_in_doubt() {
    use pigeonhole_engine::{FeedOptions, FeedSpec, FeedStart, HookSite, Next};
    use std::future::Future;
    use std::sync::mpsc;
    use std::task::{Context, Poll, Waker};
    let vfs = SimVfs::new(53);
    let mut o = owned(Arc::clone(&vfs), 2);
    let mut f = FeedOptions::default();
    f.retention_bytes = 16 << 20;
    o.feed = Some(f);
    let db = Engine::open(Path::new(DB), o).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let u = db
        .create_table("u", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let (fam, ufam) = (t.family("f").unwrap().id, u.family("f").unwrap().id);
    // X's coordinator is `t`'s shard; the single goes to `u`'s, which X's hold doesn't stop.
    let here = db.shard_of(t.id, b"x").expect("routed");
    if db.shard_of(u.id, b"x") == Some(here) {
        finish(
            db.move_tablet_pending(u.id, b"x", (1 - here) as u16)
                .unwrap(),
        )
        .unwrap();
    }
    assert_ne!(db.shard_of(u.id, b"single"), Some(here));
    let mut feed = db
        .feed(FeedSpec {
            tables: vec![t.id, u.id],
            prefix: Vec::new(),
            durable: false,
            start: FeedStart::Now,
        })
        .unwrap();
    feed.include_prepares().unwrap();
    let (reached, at_install) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    db.on_next(
        HookSite::ExternalInstall,
        Box::new(move || {
            reached.send(()).unwrap();
            let _ = released.recv();
        }),
    );
    let mut txn = db.begin().unwrap();
    txn.batch()
        .put(t.id, fam, b"x", b"q", None, ValueRef::Bytes(b"x"))
        .unwrap();
    txn.batch()
        .put(u.id, ufam, b"x", b"q", None, ValueRef::Bytes(b"x"))
        .unwrap();
    let mut prepare = txn.submit_prepare(b"held", Durability::GroupSync).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    // Every share is logged; the coordinator waits before recording it in doubt.
    at_install
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the coordinator never reached the install");
    let mut wb = WriteBatch::new();
    wb.put(u.id, ufam, b"single", b"q", None, ValueRef::Bytes(b"s"))
        .unwrap();
    let info = db.commit(wb, Some(Durability::GroupSync)).unwrap();
    loop {
        if std::time::Instant::now() >= deadline {
            release.send(()).unwrap();
            panic!("the single waited behind the share not yet in doubt");
        }
        let delivered =
            matches!(feed.try_next().unwrap(), Next::Commit(c) if c.seqno == info.seqno);
        assert!(feed.take_prepared().is_none(), "not in doubt yet");
        if delivered {
            break;
        }
        std::thread::yield_now();
    }
    for _ in 0..50 {
        let _ = feed.try_next().unwrap();
        assert!(!feed.has_prepared(), "not in doubt yet");
        assert!(feed.take_prepared().is_none(), "not in doubt yet");
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    // Released while an async poll waits: no write after it, so the coordinator's wake once
    // the share is in doubt alone wakes the task (a wake before the install would find it
    // not yet in doubt, and none would follow; a blocking `wait`'s backstop would hide it).
    struct Flag(std::sync::atomic::AtomicBool);
    impl std::task::Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    let flag = Arc::new(Flag(std::sync::atomic::AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&flag));
    assert!(
        feed.poll_next(&mut Context::from_waker(&waker))
            .is_pending(),
        "nothing to deliver before the share is in doubt"
    );
    release.send(()).unwrap();
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "the prepare never answered"
        );
        if let Poll::Ready(r) = std::pin::Pin::new(&mut prepare).poll(&mut cx) {
            r.unwrap();
            break;
        }
        std::thread::yield_now();
    }
    while !flag.0.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(
            std::time::Instant::now() < deadline,
            "the feed was never woken for the share in doubt"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert!(matches!(
        feed.poll_next(&mut Context::from_waker(&waker)),
        Poll::Ready(Ok(Next::Pending))
    ));
    let prepared = feed.take_prepared().expect("X delivered as prepared");
    assert_eq!(&*prepared.xid, b"held");
    assert_eq!(prepared.shares.len(), 2, "every participant's share");
    db.decide(b"held", false).unwrap().expect("in doubt");
}

/// cli692 on #2337 (ICR 0149): a share passed over while not yet in doubt still holds its
/// feed's resume point. The single delivered past it moves the token past the share's
/// records, yet a feed resumed from that token reads the share again (#2189's in-doubt
/// start rule) and delivers its Prepared once it's in doubt: whether the resume comes
/// before the coordinator records it in doubt or after.
#[test]
fn a_feed_resumed_past_a_share_not_yet_in_doubt_still_delivers_it() {
    use pigeonhole_engine::{FeedOptions, FeedReader, FeedSpec, FeedStart, HookSite, Next};
    use std::future::Future;
    use std::sync::mpsc;
    use std::task::{Context, Poll, Waker};
    let vfs = SimVfs::new(59);
    let mut o = owned(Arc::clone(&vfs), 2);
    let mut f = FeedOptions::default();
    f.retention_bytes = 16 << 20;
    o.feed = Some(f);
    let db = Engine::open(Path::new(DB), o).unwrap();
    let t = db
        .create_table("t", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let u = db
        .create_table("u", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let (fam, ufam) = (t.family("f").unwrap().id, u.family("f").unwrap().id);
    let here = db.shard_of(t.id, b"x").expect("routed");
    if db.shard_of(u.id, b"x") == Some(here) {
        finish(
            db.move_tablet_pending(u.id, b"x", (1 - here) as u16)
                .unwrap(),
        )
        .unwrap();
    }
    let spec = |start| FeedSpec {
        tables: vec![t.id, u.id],
        prefix: Vec::new(),
        durable: false,
        start,
    };
    let mut feed = db.feed(spec(FeedStart::Now)).unwrap();
    feed.include_prepares().unwrap();
    let (reached, at_install) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    db.on_next(
        HookSite::ExternalInstall,
        Box::new(move || {
            reached.send(()).unwrap();
            let _ = released.recv();
        }),
    );
    let mut txn = db.begin().unwrap();
    txn.batch()
        .put(t.id, fam, b"x", b"q", None, ValueRef::Bytes(b"x"))
        .unwrap();
    txn.batch()
        .put(u.id, ufam, b"x", b"q", None, ValueRef::Bytes(b"x"))
        .unwrap();
    let mut prepare = txn.submit_prepare(b"held", Durability::GroupSync).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    at_install
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the coordinator never reached the install");
    // A single past the share, delivered while the share is passed over.
    let mut wb = WriteBatch::new();
    wb.put(u.id, ufam, b"single", b"q", None, ValueRef::Bytes(b"s"))
        .unwrap();
    let info = db.commit(wb, Some(Durability::GroupSync)).unwrap();
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "the single never came"
        );
        let delivered =
            matches!(feed.try_next().unwrap(), Next::Commit(c) if c.seqno == info.seqno);
        assert!(feed.take_prepared().is_none(), "not in doubt yet");
        if delivered {
            break;
        }
        std::thread::yield_now();
    }
    let token = feed.token();
    drop(feed);
    let resume = || {
        let mut r = db.feed(spec(FeedStart::Token(token.clone()))).unwrap();
        r.include_prepares().unwrap();
        r
    };
    let prepared_of = |r: &mut FeedReader| loop {
        let now = std::time::Instant::now();
        assert!(now < deadline, "the resumed feed never delivered the share");
        let _ = r.wait(deadline - now).unwrap();
        if let Some(p) = r.take_prepared() {
            break p;
        }
    };
    // Resumed before the share is in doubt: it reads the share again and passes it over.
    let mut early = resume();
    for _ in 0..20 {
        let _ = early.try_next().unwrap();
        assert!(early.take_prepared().is_none(), "not in doubt yet");
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    release.send(()).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "the prepare never answered"
        );
        if let Poll::Ready(r) = std::pin::Pin::new(&mut prepare).poll(&mut cx) {
            r.unwrap();
            break;
        }
        std::thread::yield_now();
    }
    for mut r in [early, resume()] {
        let p = prepared_of(&mut r);
        assert_eq!(&*p.xid, b"held");
        assert_eq!(p.shares.len(), 2, "every participant's share");
    }
    db.decide(b"held", false).unwrap().expect("in doubt");
}
