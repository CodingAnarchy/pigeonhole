//! The change feed's reader in the writer process (D310 PR 3a): whole commits in seqno
//! order across shards, each once, from now, from a seqno, from the oldest retained, or
//! from a token, across a clean reopen; the durable frontier by default; and every gap as an
//! expiry, never a silent skip.

use crate::common;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use pigeonhole_engine::{
    Commit, Engine, EngineOptions, EngineShard, FamilyOptions, Fault, FeedOptions, FeedReader,
    FeedSpec, FeedStart, Next, TableInfo, ValueRef, WriteBatch,
};
use pigeonhole_format::{Durability, Kind, Seqno};
use pigeonhole_io::sim::{FaultPlan, SimVfs};

const DB: &str = "/db/data.phdb";
const WAIT: Duration = Duration::from_secs(10);

fn feed(retention: u64) -> FeedOptions {
    let mut f = FeedOptions::default();
    f.retention_bytes = retention;
    f
}

fn options(vfs: &Arc<SimVfs>, feed: Option<FeedOptions>) -> EngineOptions {
    let mut o = common::options(Arc::clone(vfs), 2, 16 << 20);
    o.feed = feed;
    o
}

fn open(vfs: &Arc<SimVfs>, feed: Option<FeedOptions>) -> Arc<Engine> {
    Engine::open(Path::new(DB), options(vfs, feed)).unwrap()
}

/// Two tables: tablet n is on shard n % 2, so they're on different shards and a batch over
/// both is a cross-shard commit.
fn tables(db: &Engine) -> (Arc<TableInfo>, Arc<TableInfo>) {
    let f = || vec![("f".into(), FamilyOptions::default())];
    let a = db.create_table("a", &f()).unwrap();
    let b = db.create_table("b", &f()).unwrap();
    (a, b)
}

fn put(wb: &mut WriteBatch, t: &TableInfo, row: &[u8], value: &[u8]) {
    wb.put(
        t.id,
        t.families[0].id,
        row,
        b"q",
        None,
        ValueRef::Bytes(value),
    )
    .unwrap();
}

fn single(db: &Engine, t: &TableInfo, row: &[u8], durability: Durability) -> Seqno {
    let mut wb = WriteBatch::new();
    put(&mut wb, t, row, row);
    db.commit(wb, Some(durability)).unwrap().seqno
}

fn spec(tables: &[&TableInfo], start: FeedStart) -> FeedSpec {
    FeedSpec {
        tables: tables.iter().map(|t| t.id).collect(),
        prefix: Vec::new(),
        durable: true,
        start,
    }
}

/// The next commit, waiting for it.
fn next(r: &mut FeedReader) -> Commit {
    match r.wait(WAIT).unwrap() {
        Next::Commit(c) => c.clone(),
        Next::Pending => panic!("no commit within {WAIT:?} (frontier {})", r.frontier()),
        Next::Expired(e) => panic!("expired: {e:?}"),
        Next::Catalog(e) => panic!("a catalog event in a per-table feed: {e:?}"),
    }
}

fn rows(c: &Commit) -> Vec<Vec<u8>> {
    c.changes.iter().map(|ch| ch.row.clone()).collect()
}

#[test]
fn whole_commits_arrive_once_in_seqno_order_across_shards() {
    let vfs = SimVfs::new(3101);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, b) = tables(&db);
    let before = single(&db, &a, b"before", Durability::GroupSync);
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    assert!(
        r.delivered() >= before,
        "now starts after what is already there"
    );

    let s1 = single(&db, &a, b"a1", Durability::GroupSync);
    let s2 = single(&db, &b, b"b1", Durability::GroupSync);
    // A cross-shard commit: one whole commit holding both shares, at its apply seqno.
    let mut wb = WriteBatch::new();
    put(&mut wb, &a, b"x-a", b"1");
    put(&mut wb, &b, b"x-b", b"2");
    let x = db.commit(wb, Some(Durability::GroupSync)).unwrap().seqno;
    // Every delete kind, in one commit.
    let mut wb = WriteBatch::new();
    let f = a.families[0].id;
    wb.delete_cell(a.id, f, b"d", b"q", 7).unwrap();
    wb.delete_column(a.id, f, b"d", b"q", None).unwrap();
    wb.delete_family(a.id, f, b"d", None).unwrap();
    let d = db.commit(wb, Some(Durability::GroupSync)).unwrap().seqno;

    let got: Vec<Commit> = (0..4).map(|_| next(&mut r)).collect();
    assert_eq!(
        got.iter().map(|c| c.seqno).collect::<Vec<_>>(),
        [s1, s2, x, d]
    );
    assert_eq!(rows(&got[0]), [b"a1".to_vec()]);
    assert_eq!(rows(&got[1]), [b"b1".to_vec()]);
    let mut xr = rows(&got[2]);
    xr.sort();
    assert_eq!(xr, [b"x-a".to_vec(), b"x-b".to_vec()]);
    assert!(got[2].changes.iter().all(|c| c.ts == got[2].ts));
    let kinds: Vec<Kind> = got[3].changes.iter().map(|c| c.kind).collect();
    assert_eq!(
        kinds,
        [Kind::CellDelete, Kind::ColumnDelete, Kind::FamilyDelete]
    );
    assert_eq!(got[3].changes[0].ts, 7);
    // Nothing more.
    assert!(matches!(r.try_next().unwrap(), Next::Pending));
    db.close().unwrap();
}

#[test]
fn a_feed_follows_only_its_tables_and_prefix() {
    let vfs = SimVfs::new(3102);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, b) = tables(&db);
    let mut s = spec(&[&a], FeedStart::Now);
    s.prefix = b"user/".to_vec();
    let mut r = db.feed(s).unwrap();
    single(&db, &a, b"other/1", Durability::GroupSync);
    single(&db, &b, b"user/2", Durability::GroupSync);
    let want = single(&db, &a, b"user/3", Durability::GroupSync);
    // A cross-shard commit delivers only its share in the feed's table.
    let mut wb = WriteBatch::new();
    put(&mut wb, &a, b"user/4", b"1");
    put(&mut wb, &b, b"user/5", b"2");
    let x = db.commit(wb, Some(Durability::GroupSync)).unwrap().seqno;
    let c = next(&mut r);
    assert_eq!((c.seqno, rows(&c)), (want, vec![b"user/3".to_vec()]));
    let c = next(&mut r);
    assert_eq!((c.seqno, rows(&c)), (x, vec![b"user/4".to_vec()]));
    db.close().unwrap();
}

#[test]
fn a_durable_feed_waits_for_the_sync_and_a_visible_one_does_not() {
    // A real file system: on the simulator's frozen clock the background sync's timer gives
    // up at once and the next kick runs it (PR 2), so only real time keeps it off here.
    let dir = std::env::temp_dir().join(format!("phdb-feed-reader-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("data.phdb");
    let vfs: pigeonhole_io::VfsRef = pigeonhole_io::pread::PreadVfs::new(2);
    let mut o = EngineOptions::new(Arc::clone(&vfs));
    o.create_if_missing = true;
    o.shards = 2;
    o.pin_threads = false;
    o.reader_slots = 8;
    o.wal.segment_size = 8 * 32 * 1024;
    o.wal.spare_segments = 1;
    let mut f = feed(1 << 20);
    // No background sync within the test: only a commit's own sync moves durable.
    f.sync_interval_micros = Some(600_000_000);
    o.feed = Some(f);
    let db = Engine::open(&path, o).unwrap();
    let (a, _) = tables(&db);
    let mut durable = db.feed(spec(&[&a], FeedStart::Now)).unwrap();
    let mut s = spec(&[&a], FeedStart::Now);
    s.durable = false;
    let mut visible = db.feed(s).unwrap();
    let buffered = single(&db, &a, b"buffered", Durability::Buffered);
    assert_eq!(next(&mut visible).seqno, buffered);
    assert!(matches!(
        durable.wait(Duration::from_millis(50)).unwrap(),
        Next::Pending
    ));
    let synced = single(&db, &a, b"synced", Durability::GroupSync);
    assert_eq!(next(&mut durable).seqno, buffered);
    assert_eq!(next(&mut durable).seqno, synced);
    assert_eq!(db.feed_background_syncs(), 0);
    db.close().unwrap();
    drop(db);
    for name in [
        "data.phdb",
        "data.phdb-shm",
        "data.phdb-feed",
        "data.phdb-wal-0",
        "data.phdb-wal-1",
    ] {
        let _ = std::fs::remove_file(dir.join(name));
    }
    let _ = std::fs::remove_dir(&dir);
}

#[test]
fn a_token_resumes_after_its_last_commit_never_inside_one() {
    let vfs = SimVfs::new(3104);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, b) = tables(&db);
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    let mut seqnos = Vec::new();
    for i in 0..6u8 {
        let mut wb = WriteBatch::new();
        put(&mut wb, &a, &[b'a', i], b"1");
        if i % 2 == 1 {
            // Every other one a cross-shard commit.
            put(&mut wb, &b, &[b'b', i], b"2");
        }
        seqnos.push(db.commit(wb, Some(Durability::GroupSync)).unwrap().seqno);
    }
    // Deliver three (the third a cross-shard one), then resume from the token.
    for want in &seqnos[..3] {
        assert_eq!(next(&mut r).seqno, *want);
    }
    let token = r.token();
    drop(r);
    let mut r = db
        .feed(spec(&[&a, &b], FeedStart::Token(token.clone())))
        .unwrap();
    for want in &seqnos[3..] {
        assert_eq!(next(&mut r).seqno, *want);
    }
    // The same token again, after a clean close and reopen: history is kept and adopted.
    db.close().unwrap();
    let db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Token(token))).unwrap();
    for want in &seqnos[3..] {
        assert_eq!(next(&mut r).seqno, *want);
    }
    let later = single(&db, &a, b"later", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, later);
    db.close().unwrap();
}

#[test]
fn a_feed_starts_after_a_seqno_or_at_the_oldest_retained() {
    let vfs = SimVfs::new(3105);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _) = tables(&db);
    let s1 = single(&db, &a, b"1", Durability::GroupSync);
    let s2 = single(&db, &a, b"2", Durability::GroupSync);
    let s3 = single(&db, &a, b"3", Durability::GroupSync);
    // A flush moves the checkpoints past all three: they're retained history now.
    db.flush().unwrap();
    let mut r = db.feed(spec(&[&a], FeedStart::After(s1))).unwrap();
    assert_eq!(next(&mut r).seqno, s2);
    assert_eq!(next(&mut r).seqno, s3);
    let mut r = db.feed(spec(&[&a], FeedStart::Oldest)).unwrap();
    assert_eq!(next(&mut r).seqno, s1);
    db.close().unwrap();
}

#[test]
fn subscribing_needs_the_feed_on_and_a_fed_table() {
    let vfs = SimVfs::new(3106);
    let db = open(&vfs, None);
    let (a, _) = tables(&db);
    let e = db.feed(spec(&[&a], FeedStart::Now)).unwrap_err();
    assert!(e.to_string().contains("feed is off"), "{e}");
    db.close().unwrap();
    let mut f = feed(1 << 20);
    f.tables = Some(vec!["b".into()]);
    let db = open(&vfs, Some(f));
    let e = db.feed(spec(&[&a], FeedStart::Now)).unwrap_err();
    assert!(e.to_string().contains("not fed"), "{e}");
    db.close().unwrap();
}

#[test]
fn a_session_without_the_feed_between_expires_a_token() {
    let vfs = SimVfs::new(3107);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _) = tables(&db);
    let mut r = db.feed(spec(&[&a], FeedStart::Now)).unwrap();
    let s = single(&db, &a, b"1", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, s);
    let token = r.token();
    db.close().unwrap();
    // A session with the feed off commits in between.
    let db = open(&vfs, None);
    single(&db, &a, b"unfed", Durability::GroupSync);
    db.close().unwrap();
    let db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[&a], FeedStart::Token(token))).unwrap();
    assert!(
        matches!(r.try_next().unwrap(), Next::Expired(_)),
        "a gap is never skipped silently"
    );
    db.close().unwrap();
}

#[test]
fn a_failed_sidecar_append_expires_every_token_at_the_next_open() {
    let vfs = SimVfs::new(3109);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _) = tables(&db);
    let mut r = db.feed(spec(&[&a], FeedStart::Now)).unwrap();
    let s = single(&db, &a, b"1", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, s);
    let token = r.token();
    // The next sidecar write fails (simp724 on fix A, condition 2): the flush's root
    // commit goes unrecorded, and the session records no more after it.
    let mut plan = FaultPlan::none();
    plan.fail_on = Some("phdb-feed");
    vfs.set_faults(plan);
    single(&db, &a, b"2", Durability::GroupSync);
    db.flush().unwrap();
    assert_eq!(vfs.scheduled_fired(), 1, "the sidecar's write failed");
    vfs.set_faults(FaultPlan::none());
    single(&db, &a, b"3", Durability::GroupSync);
    db.flush().unwrap();
    db.close().unwrap();
    let db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[&a], FeedStart::Token(token))).unwrap();
    assert!(
        matches!(r.try_next().unwrap(), Next::Expired(_)),
        "a session the sidecar lost track of never resumes"
    );
    db.close().unwrap();
}

#[test]
fn retention_passing_a_token_expires_it() {
    let vfs = SimVfs::new(3108);
    // The smallest retention: two segments per stream.
    let db = open(&vfs, Some(feed(1)));
    let (a, _) = tables(&db);
    let mut r = db.feed(spec(&[&a], FeedStart::Now)).unwrap();
    let s = single(&db, &a, b"first", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, s);
    let token = r.token();
    // Far more than the retention (two 256 KB segments per stream), in values kept inline
    // in the log, flushed as it goes so the checkpoints move on.
    let value = vec![7u8; 20_000];
    for i in 0..400u32 {
        let mut wb = WriteBatch::new();
        put(&mut wb, &a, &i.to_be_bytes(), &value);
        db.commit(wb, Some(Durability::GroupSync)).unwrap();
        if i % 40 == 39 {
            db.flush().unwrap();
        }
    }
    let mut r = db.feed(spec(&[&a], FeedStart::Token(token))).unwrap();
    let expired = loop {
        match r.wait(WAIT).unwrap() {
            Next::Commit(_) | Next::Catalog(_) => continue,
            Next::Pending => break false,
            Next::Expired(_) => break true,
        }
    };
    assert!(expired, "a token retention passed never resumes");
    db.close().unwrap();
}

/// Runs every shard until none has anything to do now.
fn settle(shards: &mut [EngineShard]) {
    for _ in 0..100_000 {
        let mut more = false;
        for s in shards.iter_mut() {
            more |= s.run_once(u64::MAX);
        }
        if !more {
            return;
        }
    }
    panic!("the shards never settled");
}

/// Runs every shard until `pending` resolves.
fn drive<F: Future + Unpin>(shards: &mut [EngineShard], mut pending: F) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..1_000_000 {
        for s in shards.iter_mut() {
            s.run_once(u64::MAX);
        }
        if let Poll::Ready(r) = Pin::new(&mut pending).poll(&mut cx) {
            return r;
        }
    }
    panic!("never resolved");
}

/// Polls `r` (shards settled between) until it stops delivering: the commits it delivered.
fn drain(r: &mut FeedReader, shards: &mut [EngineShard]) -> Vec<Commit> {
    let mut got = Vec::new();
    for _ in 0..1_000 {
        settle(shards);
        match r.try_next().unwrap() {
            Next::Commit(c) => got.push(c.clone()),
            Next::Pending => return got,
            Next::Expired(e) => panic!("expired: {e:?}"),
            Next::Catalog(e) => panic!("a catalog event in a per-table feed: {e:?}"),
        }
    }
    panic!("never drained");
}

/// simp724's case (3) on rule C, the slow half: with a cross-shard commit's DECISION held
/// (`Fault::HoldDecisionRecords`), its PREPAREs stay held by the reader even after a flush
/// of everything (no checkpoint may pass a PREPARE whose apply seqno isn't visible), and
/// once the DECISION is written the commit is delivered whole.
#[test]
fn a_prepare_waiting_for_its_decision_stays_held_through_a_flush() {
    let vfs = SimVfs::new(3109);
    let (a, b) = {
        let db = open(&vfs, Some(feed(1 << 20)));
        let t = tables(&db);
        db.close().unwrap();
        t
    };
    let (db, mut shards) =
        Engine::open_application_owned(Path::new(DB), options(&vfs, Some(feed(1 << 20)))).unwrap();
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    db.inject(Fault::HoldDecisionRecords, true);
    let mut wb = WriteBatch::new();
    put(&mut wb, &a, b"x-a", b"1");
    put(&mut wb, &b, b"x-b", b"2");
    let mut pc = Box::pin(db.submit(wb, Some(Durability::Buffered)).unwrap());
    settle(&mut shards);
    let flush = db.submit_flush().unwrap();
    drive(&mut shards, flush).unwrap();
    settle(&mut shards);
    assert!(drain(&mut r, &mut shards).is_empty());
    assert_eq!(r.held_prepares(), 2, "both shares held for the DECISION");
    db.release_held_decisions();
    let info = drive(&mut shards, &mut pc).unwrap();
    let got = drain(&mut r, &mut shards);
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].seqno, got[0].changes.len()), (info.seqno, 2));
    assert_eq!(r.held_prepares(), 0);
}

/// simp724's case (3), the aborted half: a cross-shard transaction that fails validation
/// on one shard after the other wrote its PREPARE. The reader holds that PREPARE while its
/// stream's checkpoint is behind it (an earlier unflushed single keeps it there), and drops
/// it once a flush lets the checkpoint pass, with no Decision read: never earlier.
#[test]
fn an_aborted_rounds_prepare_is_dropped_once_its_checkpoint_passes() {
    aborted_round(false);
}

/// The aborted round, then a flush; with `quiet`, no commit after it.
fn aborted_round(quiet: bool) {
    let vfs = SimVfs::new(3110);
    let (a, b) = {
        let db = open(&vfs, Some(feed(1 << 20)));
        let t = tables(&db);
        db.close().unwrap();
        t
    };
    let (db, mut shards) =
        Engine::open_application_owned(Path::new(DB), options(&vfs, Some(feed(1 << 20)))).unwrap();
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    let commit = |shards: &mut [EngineShard], t: &TableInfo, row: &[u8]| {
        let mut wb = WriteBatch::new();
        put(&mut wb, t, row, b"v");
        drive(shards, db.submit(wb, Some(Durability::Buffered)).unwrap())
            .unwrap()
            .seqno
    };
    // Unflushed singles on both streams, ahead of the round: the checkpoints stay behind.
    let s1 = commit(&mut shards, &a, b"first-a");
    let s2 = commit(&mut shards, &b, b"first-b");
    let mut txn = db.begin().unwrap();
    txn.get(a.id, a.families[0].id, b"r", b"q").unwrap();
    // A conflicting write to the row the transaction read: it fails validation on a's
    // shard, after b's shard wrote its PREPARE.
    commit(&mut shards, &a, b"r");
    txn.batch()
        .put(
            a.id,
            a.families[0].id,
            b"r",
            b"q",
            None,
            ValueRef::Bytes(b"t"),
        )
        .unwrap();
    txn.batch()
        .put(
            b.id,
            b.families[0].id,
            b"t",
            b"q",
            None,
            ValueRef::Bytes(b"t"),
        )
        .unwrap();
    let pc = txn.submit(Some(Durability::Buffered)).unwrap();
    assert!(matches!(
        drive(&mut shards, pc),
        Err(pigeonhole_engine::Error::Conflict)
    ));
    let got: Vec<Seqno> = drain(&mut r, &mut shards).iter().map(|c| c.seqno).collect();
    assert_eq!(got[..2], [s1, s2]);
    let held = r.held_prepares();
    assert!(held <= 1, "{held}");
    if quiet {
        assert_eq!(
            held, 1,
            "the round's PREPARE is held (the case this checks)"
        );
    }
    if held == 1 {
        // Not before its checkpoint passes it.
        assert_eq!(r.held_prepares(), 1);
    }
    let flush = db.submit_flush().unwrap();
    drive(&mut shards, flush).unwrap();
    if quiet {
        // No commit after the flush (feed1248's P1 on #1449): the checkpoint moved with the
        // frontier still, and the PREPARE goes all the same.
        assert!(drain(&mut r, &mut shards).is_empty());
        assert_eq!(r.held_prepares(), 0, "the aborted PREPARE is dropped");
        return;
    }
    let later = commit(&mut shards, &b, b"later");
    let got: Vec<Seqno> = drain(&mut r, &mut shards).iter().map(|c| c.seqno).collect();
    assert_eq!(got.last(), Some(&later));
    assert_eq!(r.held_prepares(), 0, "the aborted PREPARE is dropped");
}

/// [`an_aborted_rounds_prepare_is_dropped_once_its_checkpoint_passes`] with no commit after
/// the flush: a quiet writer's checkpoint still drops the PREPARE (#1449).
#[test]
fn an_aborted_rounds_prepare_is_dropped_on_a_quiet_writer() {
    aborted_round(true);
}

/// #1448: a poll reads the streams only when the frontier moved since they were last read
/// to their ends (every commit moves it). An idle feed reads nothing more, also after a
/// commit to a table it doesn't follow, and still delivers the next commit it does follow.
#[test]
fn an_idle_feed_reads_the_streams_once_per_frontier() {
    let vfs = SimVfs::new(3148);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, b) = tables(&db);
    let c = db
        .create_table("c", &[("f".into(), FamilyOptions::default())])
        .unwrap();
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    let s1 = single(&db, &a, b"a1", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, s1);
    let idle = |r: &mut FeedReader| {
        let reads = r.stream_reads();
        for _ in 0..100 {
            assert!(matches!(r.try_next().unwrap(), Next::Pending));
        }
        assert_eq!(r.stream_reads(), reads, "an idle poll read the streams");
    };
    idle(&mut r);

    // A commit outside the feed moves the frontier: the streams are read once more, and
    // nothing is delivered.
    let other = single(&db, &c, b"c1", Durability::GroupSync);
    let reads = r.stream_reads();
    for _ in 0..1_000 {
        assert!(matches!(r.try_next().unwrap(), Next::Pending));
        if r.frontier() >= other {
            break;
        }
    }
    assert!(r.frontier() >= other, "the frontier never reached {other}");
    assert!(
        r.stream_reads() > reads,
        "the moved frontier didn't read the streams"
    );
    idle(&mut r);

    let s2 = single(&db, &b, b"b1", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, s2);
    idle(&mut r);
    db.close().unwrap();
}

/// D329 (ICR 0140's E3): an external share in doubt keeps an idle feed's shortcut (#1448).
/// It ends only by a record of its own, which moves the frontier, so polls while it waits
/// read nothing; commits after it arrive, and it arrives once decided.
#[test]
fn an_external_share_in_doubt_keeps_an_idle_feed_idle() {
    let vfs = SimVfs::new(3149);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _) = tables(&db);
    let mut r = db.feed(spec(&[&a], FeedStart::Now)).unwrap();
    let f = a.family("f").unwrap().id;
    let mut txn = db.begin().unwrap();
    txn.batch()
        .put(a.id, f, b"held", b"q", None, ValueRef::Bytes(b"v"))
        .unwrap();
    txn.prepare(b"x1", Durability::GroupSync).unwrap();
    let s1 = single(&db, &a, b"a1", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, s1);
    assert_eq!(r.held_prepares(), 1, "the share is held");
    let reads = r.stream_reads();
    for _ in 0..100 {
        assert!(matches!(r.try_next().unwrap(), Next::Pending));
    }
    assert_eq!(r.stream_reads(), reads, "an idle poll read the streams");
    let decided = db.decide(b"x1", true).unwrap().expect("in doubt");
    assert_eq!(next(&mut r).seqno, decided.seqno);
    assert_eq!(r.held_prepares(), 0);
    db.close().unwrap();
}

/// #2189: opens a database, prepares external round `x1` with a single before and after
/// it, and reopens it `reopens` times with the round in doubt: after a clean close, or after
/// a power loss (`power`; the round and the singles are `GroupSync`, so they survive it).
/// The round's shares are on both tables' shards, or with `one` only on `a`'s, so the other
/// stream holds no share in doubt. The database, its tables, and the single after the
/// prepare.
fn in_doubt_across(
    vfs: &Arc<SimVfs>,
    reopens: usize,
    power: bool,
    one: bool,
) -> (Arc<Engine>, Arc<TableInfo>, Arc<TableInfo>, Seqno) {
    let mut db = open(vfs, Some(feed(1 << 20)));
    let (a, b) = tables(&db);
    let before = single(&db, &a, b"before", Durability::GroupSync);
    let mut txn = db.begin().unwrap();
    for t in if one { vec![&a] } else { vec![&a, &b] } {
        txn.batch()
            .put(
                t.id,
                t.families[0].id,
                b"held",
                b"q",
                None,
                ValueRef::Bytes(b"v"),
            )
            .unwrap();
    }
    txn.prepare(b"x1", Durability::GroupSync).unwrap();
    let after = single(&db, &b, b"after", Durability::GroupSync);
    assert!(after > before);
    for _ in 0..reopens {
        if power {
            vfs.crash(pigeonhole_io::sim::CrashKind::Power);
            drop(db);
        } else {
            db.close().unwrap();
        }
        db = open(vfs, Some(feed(1 << 20)));
    }
    (db, a, b, after)
}

/// #2189: a feed that starts while an external round is in doubt gets the round's commit,
/// whole, when it's decided: in the session that prepared it, and after one or two reopens,
/// clean or after a power loss (the share's PREPARE is then in an earlier session's
/// segments, before the start's stream position unless the start begins at or before it).
/// For each fresh start, with the round on both streams or on one (each stream's start is
/// chosen on its own).
#[test]
fn a_fresh_start_with_a_share_in_doubt_gets_its_commit_across_reopens() {
    for reopens in 0..=2 {
        for power in [false, true] {
            if power && reopens == 0 {
                continue;
            }
            for one in [false, true] {
                for kind in ["now", "snapshot", "after"] {
                    let case = format!(
                        "{kind} after {reopens} reopen(s), power {power}, one stream {one}"
                    );
                    let vfs = SimVfs::new(3207);
                    let (db, a, b, after) = in_doubt_across(&vfs, reopens, power, one);
                    let start = match kind {
                        "now" => FeedStart::Now,
                        "snapshot" => FeedStart::Snapshot(db.snapshot().unwrap()),
                        _ => FeedStart::After(after),
                    };
                    let mut r = db.feed(spec(&[&a, &b], start)).unwrap();
                    let decided = db.decide(b"x1", true).unwrap().expect("in doubt");
                    let c = match r.wait(WAIT).unwrap() {
                        Next::Commit(c) => c,
                        other => panic!("{case}: {other:?}"),
                    };
                    assert_eq!(c.seqno, decided.seqno, "{case}");
                    let shares = if one { 1 } else { 2 };
                    assert_eq!(rows(c), vec![b"held".to_vec(); shares], "{case}");
                    // Nothing else: the singles are at or below every start's bound.
                    assert!(
                        matches!(r.try_next().unwrap(), Next::Pending),
                        "{case}: more"
                    );
                    drop(r);
                    db.close().unwrap();
                }
            }
        }
    }
}

/// #2189: a token taken at a fresh start after a reopen, with an external round in doubt,
/// resumes before the share: a reader resuming it after the decide (and after another
/// reopen) gets the commit.
#[test]
fn a_token_from_a_fresh_start_after_a_reopen_resumes_before_a_share_in_doubt() {
    let vfs = SimVfs::new(3208);
    let (db, a, b, _) = in_doubt_across(&vfs, 1, false, false);
    let token = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap().token();
    let decided = db.decide(b"x1", true).unwrap().expect("in doubt");
    for reopen in [false, true] {
        let db = if reopen {
            db.close().unwrap();
            open(&vfs, Some(feed(1 << 20)))
        } else {
            Arc::clone(&db)
        };
        let mut r = db
            .feed(spec(&[&a, &b], FeedStart::Token(token.clone())))
            .unwrap();
        assert_eq!(next(&mut r).seqno, decided.seqno, "reopen {reopen}");
        drop(r);
        if reopen {
            db.close().unwrap();
        }
    }
}

/// #2189: a share in doubt from a session that didn't feed (the feed turned on across the
/// reopen) is outside the feed's history: its commit still expires a fresh start, as a gap
/// a session that didn't feed wrote, never a commit missing its share.
#[test]
fn a_share_in_doubt_from_a_session_without_the_feed_expires_a_fresh_start() {
    let vfs = SimVfs::new(3209);
    let db = open(&vfs, None);
    let (a, b) = tables(&db);
    let mut txn = db.begin().unwrap();
    for t in [&a, &b] {
        txn.batch()
            .put(
                t.id,
                t.families[0].id,
                b"held",
                b"q",
                None,
                ValueRef::Bytes(b"v"),
            )
            .unwrap();
    }
    txn.prepare(b"x1", Durability::GroupSync).unwrap();
    db.close().unwrap();
    let db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    db.decide(b"x1", true).unwrap().expect("in doubt");
    match r.wait(WAIT).unwrap() {
        Next::Expired(e) => assert!(
            format!("{e:?}").contains("a session that did not feed these tables"),
            "{e:?}"
        ),
        other => panic!("{other:?}"),
    }
    drop(r);
    db.close().unwrap();
}

/// Every commit a feed delivers until nothing more comes within a short wait.
fn drain_seqnos(r: &mut FeedReader) -> Vec<Seqno> {
    let mut got = Vec::new();
    loop {
        match r.wait(Duration::from_millis(200)).unwrap() {
            Next::Commit(c) => got.push(c.seqno),
            Next::Pending => return got,
            Next::Expired(e) => panic!("expired: {e:?}"),
            Next::Catalog(e) => panic!("a catalog event in a per-table feed: {e:?}"),
        }
    }
}

/// #1465: `Oldest` after reopens starts at the oldest earlier session still kept, in every
/// stream (simp724's cases). Session 1 opens with a cross-shard commit, then commits on both
/// shards; session 2 starts with a cross-shard commit too, so stream 1's only record in it
/// is a PREPARE, then commits only on shard 0; session 3 subscribes from the oldest. Every
/// commit arrives once, in order, from the first. Mutation-checked: a bound of the first id
/// (not one less) loses the first commit, and one taken from singles only loses the
/// session's opening cross-shard commit.
#[test]
fn oldest_after_reopens_starts_at_the_oldest_session_kept() {
    let vfs = SimVfs::new(3165);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, b) = tables(&db);
    db.close().unwrap();
    // The tables' creation is the first session: session 1 is this one, opening with a
    // cross-shard commit.
    let db = open(&vfs, Some(feed(1 << 20)));
    let cross = |db: &Engine, row: &[u8]| {
        let mut wb = WriteBatch::new();
        put(&mut wb, &a, row, row);
        put(&mut wb, &b, row, row);
        db.commit(wb, Some(Durability::GroupSync)).unwrap().seqno
    };
    let mut made = vec![
        cross(&db, b"x1"),
        single(&db, &a, b"a1", Durability::GroupSync),
        single(&db, &b, b"b1", Durability::GroupSync),
    ];
    db.close().unwrap();

    let db = open(&vfs, Some(feed(1 << 20)));
    made.push(cross(&db, b"x2"));
    made.push(single(&db, &a, b"a2", Durability::GroupSync));
    made.push(single(&db, &a, b"a2'", Durability::Buffered));
    db.close().unwrap();

    let db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Oldest)).unwrap();
    assert_eq!(
        drain_seqnos(&mut r),
        made,
        "every session's commits, from the first"
    );
    // And a commit of this session after them.
    let now = single(&db, &b, b"b3", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, now);
    drop(r);
    db.close().unwrap();

    // Past a feed-off open the earlier sessions aren't this history: `Oldest` starts at
    // this open, as before, and doesn't expire.
    open(&vfs, None).close().unwrap();
    let db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Oldest)).unwrap();
    assert!(
        drain_seqnos(&mut r).is_empty(),
        "nothing from before the unfed open"
    );
    let later = single(&db, &a, b"a4", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, later);
    drop(r);
    db.close().unwrap();
}

/// #2190: an `Oldest` start never begins in an earlier session that opened with an
/// external share in doubt. Here the share is prepared while the feed is off (so its
/// session isn't in the history), decided in the next session, and a single follows it
/// there; a third session subscribes from the oldest. Starting in the second session would
/// pass the share over, and its Decision, read in a session before the current one, would
/// look like a round recovery dropped: the commit passed over silently, the single after
/// it delivered. The start is later instead, and nothing is skipped.
#[test]
fn oldest_never_starts_in_a_session_that_opened_with_a_share_in_doubt() {
    let vfs = SimVfs::new(3210);
    let db = open(&vfs, None);
    let (a, b) = tables(&db);
    let mut txn = db.begin().unwrap();
    for t in [&a, &b] {
        txn.batch()
            .put(
                t.id,
                t.families[0].id,
                b"held",
                b"q",
                None,
                ValueRef::Bytes(b"v"),
            )
            .unwrap();
    }
    txn.prepare(b"x1", Durability::GroupSync).unwrap();
    db.close().unwrap();

    let db = open(&vfs, Some(feed(1 << 20)));
    let early = single(&db, &a, b"early", Durability::GroupSync);
    let decided = db.decide(b"x1", true).unwrap().expect("in doubt").seqno;
    let late = single(&db, &a, b"late", Durability::GroupSync);
    assert!(early < decided && decided < late);
    db.close().unwrap();

    let db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Oldest)).unwrap();
    let got = drain_seqnos(&mut r);
    assert!(
        !got.contains(&late) || got.contains(&decided),
        "the commit was passed over: {got:?} (decided {decided})"
    );
    assert!(
        got.iter().all(|&s| s > late),
        "a later start, past the second session: {got:?}"
    );
    let now = single(&db, &b, b"now", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, now);
    drop(r);
    db.close().unwrap();
}

/// Whether a round recovery dropped left its Decision: a reader from `start`, before the
/// round, read to the end holds none of its shares. A round whose Decision was torn too,
/// with one PREPARE, is dropped the same way as far as `decide` and the rows show (D329: a
/// share with a participant's record missing and no Decision is aborted), but has no
/// Decision for a reader to meet: the surviving share stays held. #2266: the forced expiry
/// then never came, on the runs where the first pick kept both shares and the second tore
/// the Decision.
fn decision_kept(
    db: &Arc<Engine>,
    a: &Arc<TableInfo>,
    b: &Arc<TableInfo>,
    start: FeedStart,
) -> bool {
    let mut r = db.feed(spec(&[a, b], start)).unwrap();
    while matches!(r.try_next().unwrap(), Next::Commit(_)) {}
    r.held_prepares() == 0
}

/// [`round_dropped_by_recovery`]'s database, its two tables, the round's seqno and the
/// single after it.
type Dropped = (Arc<Engine>, Arc<TableInfo>, Arc<TableInfo>, Seqno, Seqno);

/// #2191: a `Buffered` external round on both streams, decided, then a `GroupSync` single
/// on `sync`'s stream and a power loss. When that stream is the round's coordinator, its
/// Decision survives and the other stream's PREPARE doesn't, so recovery drops the round
/// whole (feed1248 on #2191: the engine takes an external share at `Buffered`). The
/// database reopened, its tables, the round's seqno and the single after it; `None` when
/// `sync`'s stream wasn't the coordinator's (the round is then in doubt, or dropped as
/// aborted with its Decision torn: [`decision_kept`]).
fn round_dropped_by_recovery(
    vfs: &Arc<SimVfs>,
    sync_on_a: bool,
    first: bool,
) -> Option<(Dropped, Vec<u8>)> {
    let (dropped, token, decision_kept) = round_after_a_power_loss(vfs, sync_on_a, first)?;
    decision_kept.then_some((dropped, token))
}

/// [`round_dropped_by_recovery`]'s run, with whether the round's Decision was kept
/// ([`decision_kept`]): `false` is the round dropped as aborted, which that builder doesn't
/// keep. `None` when the round is in doubt or committed whole.
fn round_after_a_power_loss(
    vfs: &Arc<SimVfs>,
    sync_on_a: bool,
    first: bool,
) -> Option<(Dropped, Vec<u8>, bool)> {
    let db = open(vfs, Some(feed(1 << 20)));
    let (a, b) = tables(&db);
    // A token from before the round, in its session.
    let token = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap().token();
    // With `first`, the round's PREPAREs are their streams' first records in the session,
    // so the torn one is its stream's first (#2250's sweeps).
    if !first {
        single(&db, &a, b"before-a", Durability::GroupSync);
        single(&db, &b, b"before-b", Durability::GroupSync);
    }
    let mut txn = db.begin().unwrap();
    for t in [&a, &b] {
        txn.batch()
            .put(
                t.id,
                t.families[0].id,
                b"held",
                b"q",
                None,
                ValueRef::Bytes(b"v"),
            )
            .unwrap();
    }
    txn.prepare(b"x1", Durability::Buffered).unwrap();
    let decided = db.decide(b"x1", true).unwrap().expect("in doubt").seqno;
    let after = single(
        &db,
        if sync_on_a { &a } else { &b },
        b"after",
        Durability::GroupSync,
    );
    assert!(decided < after);
    vfs.crash(pigeonhole_io::sim::CrashKind::Power);
    drop(db);
    let db = open(vfs, Some(feed(1 << 20)));
    // Dropped: not in doubt (nothing to decide), and neither share's row there (a round
    // whose other share was synced too, by a group of its own, committed whole).
    if !matches!(db.decide(b"x1", false), Ok(None)) {
        return None;
    }
    let snap = db.snapshot().unwrap();
    let kept = [&a, &b].iter().any(|t| {
        db.get(&snap, t.id, t.families[0].id, b"held", b"q")
            .unwrap()
            .is_some()
    });
    drop(snap);
    if kept {
        return None;
    }
    let decision_kept = decision_kept(&db, &a, &b, FeedStart::Oldest);
    // The next session writes on both streams: on the torn one, the dropped session's
    // segment holds nothing readable, so a cursor there reads on into these (#2250's
    // sweeps: taken for an unreadable stream, which gave up the session).
    single(&db, &a, b"next-a", Durability::GroupSync);
    single(&db, &b, b"next-b", Durability::GroupSync);
    Some(((db, a, b, decided, after), token, decision_kept))
}

/// The round [`round_dropped_by_recovery`] drops, from whichever stream coordinates it.
fn a_round_dropped_by_recovery(seed: u64) -> Dropped {
    dropped_round(seed, false).0
}

/// [`a_round_dropped_by_recovery`], its PREPAREs first in their streams with `first`, and a
/// token taken in its session before it.
fn dropped_round(seed: u64, first: bool) -> (Dropped, Vec<u8>) {
    first_kept(seed, |vfs, sync_on_a| {
        round_dropped_by_recovery(vfs, sync_on_a, first)
    })
}

/// How many seeds [`first_kept`] tries, each with both streams. It stops at the first run
/// kept, so the width costs only a search that needs it.
const SEARCH_SEEDS: u64 = 64;

/// The first run `build` keeps, over seeds from `seed` and both streams. Which stream
/// coordinates, and whether the other one's PREPARE and the Decision reached the disk
/// before the power loss, varies from run to run (the engine's threads, not the seed
/// alone), so one seed isn't enough, and 8 weren't always: #2312's Linux job met none in
/// 16 runs once [`decision_kept`] stopped keeping a round whose Decision was torn (#2269).
fn first_kept<T>(seed: u64, build: impl Fn(&Arc<SimVfs>, bool) -> Option<T>) -> T {
    for seed in seed..seed + SEARCH_SEEDS {
        for sync_on_a in [true, false] {
            if let Some(got) = build(&SimVfs::new(seed), sync_on_a) {
                return got;
            }
        }
    }
    panic!(
        "none of {} runs (seeds {seed} to {}, both streams) kept the Decision without the \
         other share",
        SEARCH_SEEDS * 2,
        seed + SEARCH_SEEDS - 1
    );
}

/// #2191 (option B): a round recovery dropped (its Decision kept, a `Buffered` share torn by
/// a power loss) was prepared in its Decision's own session, so a feed that reads that
/// session from its start passes it over as recovery did: the single after it arrives, the
/// round doesn't, and nothing expires.
#[test]
fn a_round_recovery_dropped_is_passed_over() {
    let (db, a, b, decided, after) = a_round_dropped_by_recovery(3212);
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Oldest)).unwrap();
    let got = drain_seqnos(&mut r);
    assert!(got.contains(&after), "the single after the round: {got:?}");
    assert!(!got.contains(&decided), "the dropped round: {got:?}");
    drop(r);
    db.close().unwrap();
}

/// #2250's `feed_model` sweeps: the torn share was its stream's first record in the
/// session, so that stream's segment of the session holds nothing readable, and a cursor
/// there reads on into the next session's records. The bound passes the stream over (it
/// only raises `alloc`) rather than giving up on the session, and a reader resumed from a
/// token in that session passes the round over as recovery dropped it. Mutation-checked:
/// giving up on such a stream expires here.
#[test]
fn a_round_whose_torn_share_was_first_in_its_stream_is_passed_over() {
    let ((db, a, b, decided, after), token) = dropped_round(3215, true);
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Token(token))).unwrap();
    let got = drain_seqnos(&mut r);
    assert!(got.contains(&after), "the single after the round: {got:?}");
    assert!(!got.contains(&decided), "the dropped round: {got:?}");
    drop(r);
    db.close().unwrap();
}

/// #2191 (option B), the coordinator's ask: the false expiry option B allows, forced. With
/// `Fault::FeedRoundsBeforeSession` the reader takes the dropped round for one prepared
/// before its session, so its missing share is a gap: the feed answers `FeedExpired`
/// cleanly, having delivered nothing past the round, and never passes it over.
#[test]
fn a_dropped_round_taken_for_an_earlier_one_expires_cleanly() {
    let (db, a, b, decided, after) = a_round_dropped_by_recovery(3212);
    db.inject(Fault::FeedRoundsBeforeSession, true);
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Oldest)).unwrap();
    let mut got = Vec::new();
    let expired = loop {
        match r.wait(WAIT).unwrap() {
            Next::Commit(c) => got.push(c.seqno),
            Next::Expired(e) => break e,
            other => panic!("{other:?} after {got:?}"),
        }
    };
    assert!(
        got.iter().all(|&s| s < decided),
        "nothing past the round before the expiry: {got:?} (round {decided}, single {after})"
    );
    assert!(
        format!("{expired:?}").contains("before seqno"),
        "a gap at the round: {expired:?}"
    );
    db.inject(Fault::FeedRoundsBeforeSession, false);
    drop(r);
    db.close().unwrap();
}

/// #2266: [`round_dropped_by_recovery`] keeps a run only with the round's Decision. Both
/// outcomes of a dropped round are met here (#2271: the test required only that some run
/// was kept, so it passed with no Decision torn), over seeds from 5108 until each was seen:
/// - **Decision kept:** the forced expiry comes at the first read to the end, with no wait.
/// - **Decision torn, with one PREPARE:** the builder doesn't keep it. Its reader has no
///   Decision to expire on: it delivers the single after the round and is `Pending`, which
///   failed `a_dropped_round_taken_for_an_earlier_one_expires_cleanly` on CI whenever its
///   own seeds fell that way.
///
/// Mutation-checked: with `decision_kept` answering yes regardless, a torn run is taken for
/// a kept one and its expiry never comes.
#[test]
fn a_dropped_round_whose_decision_was_torn_is_not_kept_as_a_scenario() {
    let (mut kept, mut torn) = (0, 0);
    for seed in 5108..5108 + 64 {
        for sync_on_a in [true, false] {
            let vfs = SimVfs::new(seed);
            let Some(((db, a, b, decided, after), _, decision_kept)) =
                round_after_a_power_loss(&vfs, sync_on_a, false)
            else {
                continue;
            };
            db.inject(Fault::FeedRoundsBeforeSession, true);
            let mut r = db.feed(spec(&[&a, &b], FeedStart::Oldest)).unwrap();
            let mut got = Vec::new();
            let expired = loop {
                match r.try_next().unwrap() {
                    Next::Commit(c) => got.push(c.seqno),
                    Next::Expired(_) => break true,
                    _ => break false,
                }
            };
            let at = format!("seed {seed}, sync_on_a {sync_on_a}: got {got:?}, round {decided}");
            if decision_kept {
                kept += 1;
                assert!(expired, "a Decision kept, and no expiry on it ({at})");
                assert!(got.iter().all(|&s| s < decided), "past the round ({at})");
            } else {
                torn += 1;
                assert!(!expired, "an expiry with no Decision to expire on ({at})");
                assert!(got.contains(&after), "the single after the round ({at})");
                assert!(!got.contains(&decided), "the dropped round ({at})");
            }
            db.inject(Fault::FeedRoundsBeforeSession, false);
            drop(r);
            db.close().unwrap();
        }
        if kept > 0 && torn > 0 {
            return;
        }
    }
    panic!("64 seeds didn't meet both: {kept} with the Decision kept, {torn} with it torn");
}

/// [`round_dropped_by_recovery`], late in a session whose first segments retention has
/// recycled (the smallest retention, and far more written first): with a token taken just
/// before the round. `None` as there.
fn round_dropped_late_in_a_long_session(
    vfs: &Arc<SimVfs>,
    sync_on_a: bool,
) -> Option<(Dropped, Vec<u8>)> {
    let db = open(vfs, Some(feed(1)));
    let (a, b) = tables(&db);
    // Far more than the retention on both streams, flushed as it goes so the checkpoints
    // move on and the session's first segments are recycled.
    let value = vec![7u8; 20_000];
    for i in 0..400u32 {
        let mut wb = WriteBatch::new();
        put(
            &mut wb,
            if i % 2 == 0 { &a } else { &b },
            &i.to_be_bytes(),
            &value,
        );
        db.commit(wb, Some(Durability::GroupSync)).unwrap();
        if i % 40 == 39 {
            db.flush().unwrap();
        }
    }
    let token = {
        let r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
        r.token()
    };
    let mut txn = db.begin().unwrap();
    for t in [&a, &b] {
        txn.batch()
            .put(
                t.id,
                t.families[0].id,
                b"held",
                b"q",
                None,
                ValueRef::Bytes(b"v"),
            )
            .unwrap();
    }
    txn.prepare(b"x1", Durability::Buffered).unwrap();
    let decided = db.decide(b"x1", true).unwrap().expect("in doubt").seqno;
    let after = single(
        &db,
        if sync_on_a { &a } else { &b },
        b"after",
        Durability::GroupSync,
    );
    vfs.crash(pigeonhole_io::sim::CrashKind::Power);
    drop(db);
    let db = open(vfs, Some(feed(1)));
    if !matches!(db.decide(b"x1", false), Ok(None)) {
        return None;
    }
    let snap = db.snapshot().unwrap();
    let kept = [&a, &b].iter().any(|t| {
        db.get(&snap, t.id, t.families[0].id, b"held", b"q")
            .unwrap()
            .is_some()
    });
    drop(snap);
    if kept || !decision_kept(&db, &a, &b, FeedStart::Token(token.clone())) {
        return None;
    }
    Some(((db, a, b, decided, after), token))
}

/// audit120 on #2250: a round recovery dropped late in a session whose first segments
/// retention recycled (a session that outlives the feed's retention spends most of its life
/// so) still passes over: the session's start is bounded from each stream's first retained
/// segment of it, not only its first. A reader resumed from a token taken in that session
/// gets the single after the round, and nothing expires. Mutation-checked: bounding from the
/// first segments only expires here.
#[test]
fn a_round_dropped_late_in_a_long_session_is_passed_over() {
    let ((db, a, b, decided, after), token) =
        first_kept(3214, round_dropped_late_in_a_long_session);
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Token(token))).unwrap();
    let got = drain_seqnos(&mut r);
    assert!(got.contains(&after), "the single after the round: {got:?}");
    assert!(!got.contains(&decided), "the dropped round: {got:?}");
    drop(r);
    db.close().unwrap();
}

/// #2191 (option B): the session-start bound, against real sessions. A round prepared in
/// session 1 (an external one, decided in session 2) and a single of session 1 are never
/// taken for ones prepared in session 2, so a share of such a round missing there is a gap,
/// never a round recovery dropped. Session 2's own seqnos are, and session 1's are in
/// session 1. Mutation-checked: `prepared_in` answering yes regardless fails here.
#[test]
fn a_round_from_an_earlier_session_is_never_taken_for_one_its_decisions_session_prepared() {
    use pigeonhole_format::feed::FeedEntry;
    let vfs = SimVfs::new(3213);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, b) = tables(&db);
    let s1 = single(&db, &a, b"s1", Durability::GroupSync);
    let mut txn = db.begin().unwrap();
    for t in [&a, &b] {
        txn.batch()
            .put(
                t.id,
                t.families[0].id,
                b"held",
                b"q",
                None,
                ValueRef::Bytes(b"v"),
            )
            .unwrap();
    }
    let id = txn.prepare(b"x1", Durability::GroupSync).unwrap().seqno;
    db.close().unwrap();
    let db = open(&vfs, Some(feed(1 << 20)));
    let s2 = single(&db, &b, b"s2", Durability::GroupSync);
    let decided = db.decide(b"x1", true).unwrap().expect("in doubt").seqno;
    db.close().unwrap();
    let db = open(&vfs, Some(feed(1 << 20)));
    let sessions: Vec<u64> = sidecar_entries(&vfs)
        .iter()
        .filter_map(|e| match e {
            FeedEntry::Session { session, .. } => Some(*session),
            _ => None,
        })
        .collect();
    let (one, two) = (sessions[0], sessions[1]);
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    assert!(
        !r.round_prepared_in(id, two),
        "the round prepared in session 1"
    );
    assert!(!r.round_prepared_in(s1, two), "session 1's single");
    assert!(r.round_prepared_in(s2, two), "session 2's single");
    assert!(
        r.round_prepared_in(decided, two),
        "the decision's own seqno"
    );
    assert!(
        r.round_prepared_in(id, one),
        "the round, in its own session"
    );
    assert!(
        r.round_prepared_in(s1, one),
        "session 1's single, in session 1"
    );
    drop(r);
    db.close().unwrap();
}

/// #2196: a feed that expired on a gap (here a round whose share was logged with the feed
/// off, outside its history) keeps its position before the round: a token taken from it
/// after the expiry resumes into the same gap and expires again, as one taken before does,
/// in the same session and after a reopen. Never the next commit as if nothing was missing.
#[test]
fn a_token_taken_after_a_gap_expiry_never_resumes_past_the_gap() {
    let vfs = SimVfs::new(3211);
    let db = open(&vfs, None);
    let (a, b) = tables(&db);
    let mut txn = db.begin().unwrap();
    for t in [&a, &b] {
        txn.batch()
            .put(
                t.id,
                t.families[0].id,
                b"held",
                b"q",
                None,
                ValueRef::Bytes(b"v"),
            )
            .unwrap();
    }
    txn.prepare(b"x1", Durability::GroupSync).unwrap();
    db.close().unwrap();
    let mut db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    let before = r.token();
    let decided = db.decide(b"x1", true).unwrap().expect("in doubt").seqno;
    assert!(matches!(r.wait(WAIT).unwrap(), Next::Expired(_)));
    let after = r.token();
    drop(r);
    single(&db, &a, b"later", Durability::GroupSync);
    for reopen in [false, true] {
        if reopen {
            db.close().unwrap();
            db = open(&vfs, Some(feed(1 << 20)));
        }
        for (name, token) in [("before", &before), ("after", &after)] {
            let mut t = db
                .feed(spec(&[&a, &b], FeedStart::Token(token.clone())))
                .unwrap();
            match t.wait(WAIT).unwrap() {
                Next::Expired(e) => assert!(
                    format!("{e:?}").contains(&format!("before seqno {decided}")),
                    "token taken {name} the expiry, reopen {reopen}: {e:?}"
                ),
                other => panic!("token taken {name} the expiry, reopen {reopen}: {other:?}"),
            }
        }
    }
    db.close().unwrap();
}

/// The sidecar's entries, as a writer left them.
fn sidecar_entries(vfs: &Arc<SimVfs>) -> Vec<pigeonhole_format::feed::FeedEntry> {
    use pigeonhole_format::feed::{FEED_SUFFIX, FeedHeader, decode_entries};
    let path = format!("{DB}{FEED_SUFFIX}");
    use pigeonhole_io::Vfs;
    let file = vfs
        .open(Path::new(&path), pigeonhole_io::OpenOptions::read())
        .unwrap();
    let mut bytes = vec![0u8; file.len().unwrap() as usize];
    file.read_at(&mut bytes, 0).unwrap();
    decode_entries(&bytes[FeedHeader::LEN..]).0
}

/// D315 PR 2: a catalog change with the change feed on appends a `Catalog` sidecar entry,
/// its edits in order and its `seqno_ceiling` at most the first commit to the new table,
/// just before its root commit's Root entry; and its hold on the frontier is released, so
/// a feed of every table delivers that commit. A drop records its `DropTable` the same way.
#[test]
fn a_catalog_change_appends_its_entry_before_its_root_and_releases_its_hold() {
    use pigeonhole_format::feed::FeedEntry;
    use pigeonhole_format::manifest::Edit;
    let vfs = SimVfs::new(3151);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _b) = tables(&db);
    let mut all = db.feed(spec(&[], FeedStart::Now)).unwrap();
    let c = db
        .create_table("c", &[("g".into(), FamilyOptions::default())])
        .unwrap();
    let s = single(&db, &c, b"c1", Durability::GroupSync);
    match all.wait(WAIT).unwrap() {
        Next::Catalog(ev) => assert!(ev.seqno_ceiling <= s, "{ev:?}"),
        _ => panic!("the create first"),
    }
    assert_eq!(next(&mut all).seqno, s, "the hold was released");

    let entries = sidecar_entries(&vfs);
    let at = entries
        .iter()
        .rposition(|e| matches!(e, FeedEntry::Catalog { edits, .. } if edits.iter().any(|e| matches!(e, Edit::CreateTable { name, .. } if name == "c"))))
        .expect("the create's Catalog entry");
    let FeedEntry::Catalog {
        session,
        sequence,
        seqno_ceiling,
        edits,
        ..
    } = &entries[at]
    else {
        unreachable!()
    };
    assert!(
        *seqno_ceiling <= s,
        "ceiling {seqno_ceiling} after the table's first commit {s}"
    );
    assert!(
        matches!(edits[..], [Edit::CreateTable { table, .. }, Edit::PutFamily { table: f, .. }] if table == c.id && f == c.id),
        "{edits:?}"
    );
    assert!(
        matches!(&entries[at + 1], FeedEntry::Root { session: r, sequence: q } if r == session && q == sequence),
        "the Root entry right after it: {:?}",
        entries.get(at + 1)
    );

    db.drop_table(a.id).unwrap();
    let entries = sidecar_entries(&vfs);
    let drop_at = entries
        .iter()
        .rposition(|e| matches!(e, FeedEntry::Catalog { edits, .. } if edits.iter().any(|e| matches!(e, Edit::DropTable { table } if *table == a.id))))
        .expect("the drop's Catalog entry");
    assert!(matches!(entries[drop_at + 1], FeedEntry::Root { .. }));
    // The frontier still moves past the drop.
    let later = single(&db, &c, b"c2", Durability::GroupSync);
    match all.wait(WAIT).unwrap() {
        Next::Catalog(ev) => {
            assert!(matches!(ev.edits[..], [Edit::DropTable { table }] if table == a.id))
        }
        _ => panic!("the drop first"),
    }
    assert_eq!(next(&mut all).seqno, later);
    drop(all);
    db.close().unwrap();
}

/// simp724's B1 on #1493 (D315): a catalog change whose family needs a new incompat
/// feature bit (the file's first aggregate family) makes the pager commit the bit's roots
/// first; its `Catalog` entry still belongs to the root commit that holds its edits, the
/// last before `create_table` returns, not to one of the bit's, so the bit's Root entries
/// come before it. Mutation-checked: staging before `flag_features` puts it on the bit's
/// root.
#[test]
fn a_catalog_entry_is_on_its_own_root_when_a_feature_bit_commits_first() {
    use pigeonhole_format::feed::FeedEntry;
    use pigeonhole_format::manifest::{Edit, FamilyKind};
    let vfs = SimVfs::new(3152);
    let db = open(&vfs, Some(feed(1 << 20)));
    let agg = FamilyOptions::default()
        .merge_operator("pigeonhole.i64_min")
        .kind(FamilyKind::Min);
    let before = sidecar_entries(&vfs).len();
    let t = db.create_table("agg", &[("m".into(), agg)]).unwrap();
    let entries = sidecar_entries(&vfs);
    // simp724's nit: the bit's Root entries come first, then the create's Catalog entry.
    let new = &entries[before..];
    let at = new
        .iter()
        .position(|e| matches!(e, FeedEntry::Catalog { .. }))
        .expect("the create's Catalog entry");
    assert!(
        new[..at]
            .iter()
            .any(|e| matches!(e, FeedEntry::Root { .. })),
        "the feature bit's Root entries before the create's: {new:?}"
    );
    let catalog = entries
        .iter()
        .filter_map(|e| match e {
            FeedEntry::Catalog {
                sequence, edits, ..
            } if edits
                .iter()
                .any(|e| matches!(e, Edit::CreateTable { table, .. } if *table == t.id)) =>
            {
                Some(*sequence)
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    let last_root = entries
        .iter()
        .rev()
        .find_map(|e| match e {
            FeedEntry::Root { sequence, .. } => Some(*sequence),
            _ => None,
        })
        .expect("a Root entry");
    assert_eq!(
        catalog,
        [last_root],
        "the create's root, not a feature bit's: {entries:?}"
    );
    db.close().unwrap();
}

/// simp724 on #1493 (D315 2b): once the session's sidecar appends stop, no catalog change
/// can get its `Catalog` entry, so the catalog hold freezes at the first change's ceiling
/// for the rest of the session. A feed of every table in the writer's process expires; a
/// table's feed carries on, since only a feed of every table's frontier reads the hold
/// (simp724's F2 on #1515); writes go on. Two ways in: the change's own `Catalog` append
/// fails, or an earlier plain Root append did. The freeze itself, which a feed of every
/// table in a reader process waits at, is `feed_reader_process`'s.
#[test]
fn a_stopped_sidecar_freezes_the_catalog_hold() {
    for catalog_append_fails in [true, false] {
        let vfs = SimVfs::new(3161);
        let db = open(&vfs, Some(feed(1 << 20)));
        let (a, _b) = tables(&db);
        let mut all = db.feed(spec(&[], FeedStart::Now)).unwrap();
        let mut one = db.feed(spec(&[&a], FeedStart::Now)).unwrap();
        let below = single(&db, &a, b"below", Durability::GroupSync);
        assert_eq!(next(&mut one).seqno, below);
        assert_eq!(next(&mut all).seqno, below);
        let mut plan = FaultPlan::none();
        plan.fail_on = Some("phdb-feed");
        vfs.set_faults(plan);
        if !catalog_append_fails {
            // A flush's plain Root entry fails first.
            single(&db, &a, b"flushed", Durability::GroupSync);
            db.flush().unwrap();
            assert_eq!(next(&mut one).seqno, below + 1);
        }
        db.create_table("c", &[("g".into(), FamilyOptions::default())])
            .unwrap();
        assert_eq!(
            vfs.scheduled_fired(),
            1,
            "{catalog_append_fails}: one failed write"
        );
        vfs.set_faults(FaultPlan::none());
        let above = single(&db, &a, b"above", Durability::GroupSync);
        assert_eq!(
            next(&mut one).seqno,
            above,
            "{catalog_append_fails}: a table's feed doesn't wait for the hold"
        );
        loop {
            match all.wait(WAIT).unwrap() {
                Next::Commit(c) => assert!(c.seqno < above, "{catalog_append_fails}: {c:?}"),
                Next::Expired(_) => break,
                other => panic!("{catalog_append_fails}: {other:?}"),
            }
        }
        // Writes go on, and a later catalog change takes no hold of its own: one at a
        // larger ceiling would let the frontier pass the frozen one.
        let t = db
            .create_table("d", &[("g".into(), FamilyOptions::default())])
            .unwrap();
        single(&db, &t, b"d", Durability::GroupSync);
        let later = single(&db, &a, b"later", Durability::GroupSync);
        assert_eq!(next(&mut one).seqno, later);
        drop((all, one));
        db.close().unwrap();
    }
}

/// simp724's F1 on #1515 (D315 2b): an `After(s)` start passes over a catalog change with a
/// ceiling at or below `s` even when the change's `Catalog` entry is appended after the
/// feed opened. The catalog hold bounds a feed of every table's frontier, not visible
/// seqnos, so a commit at or above the ceiling can be visible, and a snapshot taken, while
/// the root observer is still to append. Mutation-checked: applying the bound only to the
/// entries in the file at open delivers the change.
#[test]
fn an_after_start_passes_over_a_change_whose_entry_lands_after_it() {
    use pigeonhole_format::feed::FeedEntry;
    let vfs = SimVfs::new(3171);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _b) = tables(&db);
    db.delay_root_observer(Duration::from_millis(800));
    let create = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            db.create_table("c", &[("g".into(), FamilyOptions::default())])
                .unwrap()
        })
    };
    // The create holds its ceiling and waits in the observer; a commit after it is visible.
    std::thread::sleep(Duration::from_millis(200));
    let s = single(&db, &a, b"past", Durability::GroupSync);
    let mut r = db.feed(spec(&[], FeedStart::After(s))).unwrap();
    create.join().unwrap();
    db.delay_root_observer(Duration::ZERO);
    let ceiling = sidecar_entries(&vfs)
        .iter()
        .find_map(|e| match e {
            FeedEntry::Catalog {
                seqno_ceiling,
                edits,
                ..
            } if edits.iter().any(|e| {
                matches!(e, pigeonhole_format::manifest::Edit::CreateTable { name, .. } if name == "c")
            }) =>
            {
                Some(*seqno_ceiling)
            }
            _ => None,
        })
        .expect("the create's entry");
    assert!(
        ceiling <= s,
        "the start must be past the change: {ceiling} > {s}"
    );
    let after = single(&db, &a, b"after", Durability::GroupSync);
    match r.wait(WAIT).unwrap() {
        Next::Commit(c) => assert_eq!(c.seqno, after),
        other => panic!("only the commit after the start: {other:?}"),
    }
    drop(r);
    db.close().unwrap();
}

/// simp724's F1b on #1515 (D315 2b): a token resumes with its start's bound, so a resume
/// passes over exactly what the start did. The race is F1's: a commit at or above a change's
/// ceiling is visible while the change's entry isn't appended yet, and the token is taken
/// then, before any poll.
/// - **`After(s)` past the ceiling:** the start passes the change over, and so does the
///   resume (with the bound reset, it delivered the change).
/// - **`Now`:** the view doesn't reflect the change yet, so the feed delivers it, and so
///   must a resume from a token taken before that. A bound taken from the token's
///   delivered seqno would pass it over.
#[test]
fn a_resume_passes_over_what_its_start_did() {
    use pigeonhole_format::feed::FeedEntry;
    for after in [true, false] {
        let vfs = SimVfs::new(3172);
        let db = open(&vfs, Some(feed(1 << 20)));
        let (a, _b) = tables(&db);
        db.delay_root_observer(Duration::from_millis(800));
        let create = {
            let db = Arc::clone(&db);
            std::thread::spawn(move || {
                db.create_table("c", &[("g".into(), FamilyOptions::default())])
                    .unwrap()
            })
        };
        std::thread::sleep(Duration::from_millis(200));
        let s = single(&db, &a, b"past", Durability::GroupSync);
        let start = if after {
            FeedStart::After(s)
        } else {
            FeedStart::Now
        };
        let token = db.feed(spec(&[], start)).unwrap().token();
        create.join().unwrap();
        db.delay_root_observer(Duration::ZERO);
        let ceiling = sidecar_entries(&vfs)
            .iter()
            .find_map(|e| match e {
                FeedEntry::Catalog {
                    seqno_ceiling,
                    edits,
                    ..
                } if edits.iter().any(|e| {
                    matches!(e, pigeonhole_format::manifest::Edit::CreateTable { name, .. } if name == "c")
                }) =>
                {
                    Some(*seqno_ceiling)
                }
                _ => None,
            })
            .expect("the create's entry");
        assert!(
            ceiling <= s,
            "{after}: the start must be past the change: {ceiling} > {s}"
        );
        let later = single(&db, &a, b"after", Durability::GroupSync);
        let mut r = db.feed(spec(&[], FeedStart::Token(token))).unwrap();
        if !after {
            match r.wait(WAIT).unwrap() {
                Next::Catalog(ev) => assert_eq!(ev.seqno_ceiling, ceiling),
                other => panic!("now: the change its view didn't reflect first: {other:?}"),
            }
        }
        match r.wait(WAIT).unwrap() {
            Next::Commit(c) => assert_eq!(c.seqno, later, "{after}"),
            other => panic!("{after}: the commit after: {other:?}"),
        }
        drop(r);
        db.close().unwrap();
    }
}

/// ICR 0114 amendment (simp724's F1 on #1518): a feed's position moves while only other
/// tables write, and is never below `delivered`. Before the first poll it is the start.
#[test]
fn a_position_moves_while_other_tables_write() {
    let vfs = SimVfs::new(3181);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, b) = tables(&db);
    let mut r = db.feed(spec(&[&a], FeedStart::Now)).unwrap();
    assert_eq!(
        r.position().seqno,
        r.delivered(),
        "the start, before a poll"
    );
    let s1 = single(&db, &a, b"a1", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, s1);
    let mut last = 0;
    for i in 0..3u8 {
        last = single(&db, &b, &[b'b', i], Durability::GroupSync);
    }
    // A durable feed's frontier follows the syncs: poll until it's past `b`'s commits.
    let deadline = std::time::Instant::now() + WAIT;
    while r.position().seqno < last {
        assert!(matches!(r.try_next().unwrap(), Next::Pending));
        assert!(
            std::time::Instant::now() < deadline,
            "the position stayed at {:?}",
            r.position()
        );
        std::thread::yield_now();
    }
    assert!(r.position().seqno >= r.delivered());
    assert_eq!(
        r.position().catalog,
        0,
        "a feed of some tables has no catalog position"
    );
    // The next commit of the feed's own is above it.
    let s2 = single(&db, &a, b"a2", Durability::GroupSync);
    assert!(s2 > r.position().seqno);
    assert_eq!(next(&mut r).seqno, s2);
    drop(r);
    db.close().unwrap();
}

/// ICR 0114 amendment: a feed of every table's position never passes a commit read and not
/// yet delivered, nor a catalog change loaded and not yet delivered; once the change is
/// delivered, its sequence is the position's catalog part.
#[test]
fn a_position_never_passes_what_is_still_to_deliver() {
    let vfs = SimVfs::new(3182);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _b) = tables(&db);
    let mut r = db.feed(spec(&[], FeedStart::Now)).unwrap();
    let a1 = single(&db, &a, b"a1", Durability::GroupSync);
    let a2 = single(&db, &a, b"a2", Durability::GroupSync);
    let c = db
        .create_table("c", &[("g".into(), FamilyOptions::default())])
        .unwrap();
    let c1 = single(&db, &c, b"c1", Durability::GroupSync);
    // Wait until the frontier covers all of it, so one poll reads everything.
    let deadline = std::time::Instant::now() + WAIT;
    while db.feed_frontier(true) < c1 {
        assert!(std::time::Instant::now() < deadline);
        std::thread::yield_now();
    }
    let got = match r.wait(WAIT).unwrap() {
        Next::Commit(cm) => cm.seqno,
        other => panic!("{other:?}"),
    };
    assert_eq!(got, a1);
    assert_eq!(r.position().seqno, a1, "a2 is read and not delivered");
    assert_eq!(next(&mut r).seqno, a2);
    let p = r.position();
    let sequence = match r.wait(WAIT).unwrap() {
        Next::Catalog(ev) => {
            assert!(
                p.seqno < ev.seqno_ceiling,
                "{p:?} past the change at {}",
                ev.seqno_ceiling
            );
            ev.sequence
        }
        other => panic!("the create: {other:?}"),
    };
    let p = r.position();
    assert_eq!(p.catalog, sequence);
    assert!(p.seqno < c1, "c1 is still to deliver: {p:?}");
    assert_eq!(next(&mut r).seqno, c1);
    assert!(r.position().covers(&p) && r.position() != p);
    drop(r);
    db.close().unwrap();
}

/// simp724's P1 on #1520 (ICR 0114 amendment): a feed of every table's position states its
/// catalog changes by sequence only. A `Now` start past the ceiling of a change not yet
/// published (F1b's race) has a seqno at or above that ceiling while the change is still to
/// deliver: the catalog part stays below its sequence until it is delivered.
#[test]
fn a_position_s_catalog_part_covers_a_change_only_once_delivered() {
    let vfs = SimVfs::new(3183);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _b) = tables(&db);
    db.delay_root_observer(Duration::from_millis(800));
    let create = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            db.create_table("c", &[("g".into(), FamilyOptions::default())])
                .unwrap()
        })
    };
    std::thread::sleep(Duration::from_millis(200));
    let s = single(&db, &a, b"past", Durability::GroupSync);
    let mut r = db.feed(spec(&[], FeedStart::Now)).unwrap();
    let before = r.position();
    assert!(before.seqno >= s, "{before:?}");
    create.join().unwrap();
    db.delay_root_observer(Duration::ZERO);
    let (ceiling, sequence) = match r.wait(WAIT).unwrap() {
        Next::Catalog(ev) => (ev.seqno_ceiling, ev.sequence),
        other => panic!("the change its view didn't reflect: {other:?}"),
    };
    assert!(
        ceiling <= s,
        "the start must be past the change: {ceiling} > {s}"
    );
    assert!(
        before.catalog < sequence,
        "the change was covered by sequence before it was delivered: {before:?}"
    );
    let after = r.position();
    assert_eq!(after.catalog, sequence);
    assert!(after.covers(&before));
    drop(r);
    db.close().unwrap();
}

/// D316 A4 (#1523; perf287's L1, feed1248's P1): a progress sink follows the feed's covered
/// position, so a caught-up feed reads as caught up even when the database's seqnos moved
/// past it with nothing for it to deliver. Here that's three `None` commits to a table the
/// feed doesn't carry (no fed record) and an aborted cross-shard round, whose id seqno no
/// record holds. Once the feed drains, the sink is the visible seqno: before a flush and
/// after one.
#[test]
fn a_progress_sink_reaches_the_visible_seqno_on_a_caught_up_feed() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let vfs = SimVfs::new(3111);
    let (a, b) = {
        let db = open(&vfs, Some(feed(1 << 20)));
        let t = tables(&db);
        db.close().unwrap();
        t
    };
    let (db, mut shards) =
        Engine::open_application_owned(Path::new(DB), options(&vfs, Some(feed(1 << 20)))).unwrap();
    // A visible feed of `a` alone, so a caught-up position is the visible seqno.
    let mut r = db
        .feed(FeedSpec {
            durable: false,
            ..spec(&[&a], FeedStart::Now)
        })
        .unwrap();
    let sink = Arc::new(AtomicU64::new(0));
    r.set_progress(Arc::clone(&sink));
    let commit = |shards: &mut [EngineShard], t: &TableInfo, row: &[u8], d: Durability| {
        let mut wb = WriteBatch::new();
        put(&mut wb, t, row, b"v");
        drive(shards, db.submit(wb, Some(d)).unwrap())
            .unwrap()
            .seqno
    };
    let fed = commit(&mut shards, &a, b"fed", Durability::Buffered);
    for i in 0..3u8 {
        commit(&mut shards, &b, &[b'n', i], Durability::None);
    }
    // An aborted cross-shard round (as `aborted_round`): validation fails on a's shard after
    // b's shard wrote its PREPARE, and the round's id seqno is never applied.
    let mut txn = db.begin().unwrap();
    txn.get(a.id, a.families[0].id, b"r", b"q").unwrap();
    commit(&mut shards, &a, b"r", Durability::Buffered);
    for (t, row) in [(&a, &b"r"[..]), (&b, &b"t"[..])] {
        txn.batch()
            .put(
                t.id,
                t.families[0].id,
                row,
                b"q",
                None,
                ValueRef::Bytes(b"t"),
            )
            .unwrap();
    }
    let pc = txn.submit(Some(Durability::Buffered)).unwrap();
    assert!(matches!(
        drive(&mut shards, pc),
        Err(pigeonhole_engine::Error::Conflict)
    ));
    let got: Vec<Seqno> = drain(&mut r, &mut shards).iter().map(|c| c.seqno).collect();
    assert_eq!(got.first(), Some(&fed), "{got:?}");
    let visible = db.visible_seqno();
    assert!(
        visible > *got.last().unwrap(),
        "seqnos past the feed's last commit: {got:?}"
    );
    assert_eq!(
        sink.load(Ordering::Relaxed),
        visible,
        "a caught-up feed covers up to the visible seqno"
    );
    let flush = db.submit_flush().unwrap();
    drive(&mut shards, flush).unwrap();
    assert!(drain(&mut r, &mut shards).is_empty());
    assert_eq!(
        sink.load(Ordering::Relaxed),
        db.visible_seqno(),
        "after the flush"
    );
}

/// D315 amendment (#1504, simp724's R1-R4): a process crash around a root commit's
/// superblock write never expires a durable feed. Held at each point with a seam, then
/// crashed, reopened and resumed from a token taken before:
/// - between the intent and the superblock: the root never landed, and the open cuts the
///   intent (with a create's `Catalog` entry) off, so a create never happened and isn't
///   delivered;
/// - between the superblock and the Root entry (#1504's own window): the root landed, and
///   the open adopts the intent as its Root, so a create is delivered once.
///
/// For a flush's root and a catalog change's alike, and reopened either with the feed's
/// options or with none (`feed_inherit` and an unset shard count, as `phdb` and any tool
/// open): the intent the crash left last is still the last session's, so the open inherits
/// the feed rather than turning it off (the 1.2.0 audit's S-E1).
#[test]
fn a_process_crash_around_a_root_commit_never_expires_a_durable_feed() {
    use pigeonhole_io::sim::CrashKind;
    let cases = [(false, false), (true, false), (false, true), (true, true)];
    for (i, (inherit, (landed, create))) in [false, true]
        .into_iter()
        .flat_map(|inherit| cases.into_iter().map(move |c| (inherit, c)))
        .enumerate()
    {
        let what = format!("superblock landed {landed}, create {create}, inherit {inherit}");
        let vfs = SimVfs::new(3190 + i as u64);
        let db = open(&vfs, Some(feed(1 << 20)));
        let (a, _b) = tables(&db);
        let mut r = db.feed(spec(&[], FeedStart::Now)).unwrap();
        let s1 = single(&db, &a, b"before", Durability::GroupSync);
        assert_eq!(next(&mut r).seqno, s1);
        let token = r.token();
        drop(r);
        let hold = Duration::from_millis(1500);
        if landed {
            db.delay_root_observer(hold);
        } else {
            db.delay_root_intent(hold);
        }
        let commit = {
            let db = Arc::clone(&db);
            std::thread::spawn(move || {
                if create {
                    let _ = db.create_table("c", &[("g".into(), FamilyOptions::default())]);
                } else {
                    let _ = db.flush();
                }
            })
        };
        std::thread::sleep(Duration::from_millis(400));
        vfs.crash(CrashKind::Process);
        commit.join().unwrap();
        drop(db);

        let db = if inherit {
            let mut o = options(&vfs, None);
            o.feed_inherit = true;
            o.shards = 0;
            Engine::open(Path::new(DB), o).unwrap()
        } else {
            open(&vfs, Some(feed(1 << 20)))
        };
        assert_eq!(
            db.table("c").is_some(),
            create && landed,
            "{what}: the create happened iff its superblock landed"
        );
        let a = db.table("a").unwrap();
        let s2 = single(&db, &a, b"after", Durability::GroupSync);
        let mut r = db.feed(spec(&[], FeedStart::Token(token))).unwrap();
        let mut got = Vec::new();
        loop {
            match r.wait(WAIT).unwrap() {
                Next::Commit(c) => {
                    got.push(format!("c{}", c.seqno));
                    if c.seqno == s2 {
                        break;
                    }
                }
                Next::Catalog(ev) => got.push(format!("catalog{}", ev.edits.len())),
                Next::Expired(e) => panic!("{what}: the durable feed expired: {e:?}"),
                Next::Pending => panic!("{what}: nothing within {WAIT:?}: {got:?}"),
            }
        }
        let catalogs = got.iter().filter(|g| g.starts_with("catalog")).count();
        assert_eq!(
            catalogs,
            usize::from(create && landed),
            "{what}: the create delivered once iff it happened: {got:?}"
        );
        drop(r);
        db.close().unwrap();
    }
}

/// D315 amendment (#1504): a trailing `RootIntent` whose sequence is the superblock's but
/// whose checksum isn't (another root of that sequence, such as one an older build wrote
/// without the feed) is never adopted: the open leaves it, and a token from before expires
/// rather than skipping that root's commits. Mutation-checked: adopting on the sequence
/// alone resumes the token.
#[test]
fn an_intent_naming_another_root_of_its_sequence_is_never_adopted() {
    use pigeonhole_format::feed::{FEED_SUFFIX, FeedEntry};
    use pigeonhole_io::Vfs;
    let vfs = SimVfs::new(3195);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _b) = tables(&db);
    let mut r = db.feed(spec(&[&a], FeedStart::Now)).unwrap();
    let s1 = single(&db, &a, b"1", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, s1);
    let token = r.token();
    drop(r);
    db.close().unwrap();
    // The last session's last entry is its close's Root at the superblock's sequence N.
    // Forge what a session leaves when it crashed after its intent for N, before its
    // superblock, and a build without the feed then wrote another root N: in place of that
    // Root entry, an intent for N with another checksum. Adopting it on the sequence alone
    // would make a clean chain that silently skips root N.
    let last = match sidecar_entries(&vfs).last() {
        Some(FeedEntry::Root { sequence, .. }) => *sequence,
        other => panic!("{other:?}"),
    };
    let path = format!("{DB}{FEED_SUFFIX}");
    let f = vfs
        .open(
            Path::new(&path),
            pigeonhole_io::OpenOptions::read_write_create(),
        )
        .unwrap();
    let mut bytes = Vec::new();
    FeedEntry::RootIntent {
        sequence: last,
        checksum: 0xdead_beef,
    }
    .encode(&mut bytes);
    // A Root entry and an intent have the same framed length, and the Root is the last
    // entry: the file's last bytes.
    let at = f.len().unwrap() - bytes.len() as u64;
    f.write_at(&bytes, at).unwrap();
    f.sync_all().unwrap();
    drop(f);
    assert!(matches!(
        sidecar_entries(&vfs).last(),
        Some(FeedEntry::RootIntent { .. })
    ));
    let db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[&a], FeedStart::Token(token))).unwrap();
    assert!(
        matches!(r.try_next().unwrap(), Next::Expired(_)),
        "an intent that names another root is a break, never adopted"
    );
    drop(r);
    db.close().unwrap();
}

/// simp724's R4 on #1504 (D315 amendment): around a root commit, a power loss either
/// expires a durable feed or keeps its whole history: never a silent gap. The intent is not
/// synced, so a power loss can lose it (the sim's power crash keeps only synced data) or,
/// on a real device, tear it; both read as a torn tail, cut off. A root whose superblock
/// landed then has no entry, so the chain breaks and the token expires; one that didn't has
/// nothing to lose. An intent mid-file (a build that doesn't resolve intents opened and
/// appended after the crash) breaks the chain too. Whatever happens, a feed that resumes
/// delivers every durable commit after its token.
#[test]
fn a_power_loss_around_a_root_commit_expires_or_keeps_the_whole_history() {
    use pigeonhole_format::feed::{FEED_SUFFIX, FeedEntry};
    use pigeonhole_io::Vfs;
    use pigeonhole_io::sim::CrashKind;
    #[derive(Debug, Clone, Copy)]
    enum Damage {
        /// The sim's power crash, held between the intent and the superblock.
        PowerBeforeSuperblock,
        /// The sim's power crash, held between the superblock and the Root entry.
        PowerAfterSuperblock,
        /// The trailing intent cut in half (a torn write), then a process crash.
        TornIntent,
        /// A Session entry appended after the trailing intent, as an older build's open does.
        IntentMidFile,
    }
    for (i, damage) in [
        Damage::PowerBeforeSuperblock,
        Damage::PowerAfterSuperblock,
        Damage::TornIntent,
        Damage::IntentMidFile,
    ]
    .into_iter()
    .enumerate()
    {
        let vfs = SimVfs::new(3200 + i as u64);
        let db = open(&vfs, Some(feed(1 << 20)));
        let (a, _b) = tables(&db);
        let mut r = db.feed(spec(&[&a], FeedStart::Now)).unwrap();
        let s1 = single(&db, &a, b"before", Durability::GroupSync);
        assert_eq!(next(&mut r).seqno, s1);
        let token = r.token();
        drop(r);
        let mid = single(&db, &a, b"mid", Durability::Sync);
        let hold = Duration::from_millis(1500);
        match damage {
            Damage::PowerBeforeSuperblock => db.delay_root_intent(hold),
            _ => db.delay_root_observer(hold),
        }
        let flush = {
            let db = Arc::clone(&db);
            std::thread::spawn(move || {
                let _ = db.flush();
            })
        };
        std::thread::sleep(Duration::from_millis(400));
        match damage {
            Damage::PowerBeforeSuperblock | Damage::PowerAfterSuperblock => {
                vfs.crash(CrashKind::Power)
            }
            Damage::TornIntent | Damage::IntentMidFile => {
                // The intent is the sidecar's last entry now, its superblock written.
                let path = format!("{DB}{FEED_SUFFIX}");
                let f = vfs
                    .open(
                        Path::new(&path),
                        pigeonhole_io::OpenOptions::read_write_create(),
                    )
                    .unwrap();
                assert!(
                    matches!(
                        sidecar_entries(&vfs).last(),
                        Some(FeedEntry::RootIntent { .. })
                    ),
                    "{damage:?}: held with the intent last"
                );
                let len = f.len().unwrap();
                if matches!(damage, Damage::TornIntent) {
                    f.set_len(len - 12).unwrap();
                } else {
                    let mut bytes = Vec::new();
                    FeedEntry::Session {
                        session: 0x5e55,
                        opened_at: 0,
                        retention_bytes: 1 << 20,
                        retention_age_secs: 0,
                        streams: 2,
                        tables: pigeonhole_format::feed::FeedTables::All,
                    }
                    .encode(&mut bytes);
                    f.write_at(&bytes, len).unwrap();
                }
                drop(f);
                vfs.crash(CrashKind::Process);
            }
        }
        flush.join().unwrap();
        drop(db);
        let db = open(&vfs, Some(feed(1 << 20)));
        let a = db.table("a").unwrap();
        let s2 = single(&db, &a, b"after", Durability::GroupSync);
        let mut r = db.feed(spec(&[&a], FeedStart::Token(token))).unwrap();
        let mut got = Vec::new();
        let expired = loop {
            match r.wait(WAIT).unwrap() {
                Next::Commit(c) => {
                    got.push(c.seqno);
                    if c.seqno == s2 {
                        break false;
                    }
                }
                Next::Expired(_) => break true,
                other => panic!("{damage:?}: {other:?} after {got:?}"),
            }
        };
        if !expired {
            assert!(
                got.contains(&mid) && got.ends_with(&[s2]),
                "{damage:?}: resumed, so with the whole history: {got:?} (mid {mid}, after {s2})"
            );
        }
        // Where the root landed and its entry was lost, torn or buried, the token must
        // expire: resuming would skip that session's later roots unseen.
        if !matches!(damage, Damage::PowerBeforeSuperblock) {
            assert!(expired, "{damage:?}: a root whose entry is gone is a break");
        }
        drop(r);
        db.close().unwrap();
    }
}

/// Rewrites the sidecar as `f` maps its entries (after the header), for forged cases.
fn rewrite_sidecar(
    vfs: &Arc<SimVfs>,
    f: impl FnOnce(Vec<pigeonhole_format::feed::FeedEntry>) -> Vec<pigeonhole_format::feed::FeedEntry>,
) {
    use pigeonhole_format::feed::{FEED_SUFFIX, FeedHeader};
    use pigeonhole_io::Vfs;
    let path = format!("{DB}{FEED_SUFFIX}");
    let file = vfs
        .open(
            Path::new(&path),
            pigeonhole_io::OpenOptions::read_write_create(),
        )
        .unwrap();
    let mut head = [0u8; FeedHeader::LEN];
    file.read_at(&mut head, 0).unwrap();
    let mut bytes = head.to_vec();
    for e in f(sidecar_entries(vfs)) {
        e.encode(&mut bytes);
    }
    file.set_len(0).unwrap();
    file.write_at(&bytes, 0).unwrap();
    file.sync_all().unwrap();
}

/// A catalog edit for a forged `Catalog` entry.
fn forged_create(id: u32) -> pigeonhole_format::manifest::Edit {
    pigeonhole_format::manifest::Edit::CreateTable {
        table: pigeonhole_format::TableId(id),
        name: format!("forged{id}"),
    }
}

/// simp724's F1 on #1526: a lone `Catalog` entry at the sidecar's end, for the root one past
/// the superblock's (a power loss kept it and lost its intent, or the intent's append
/// failed and the commit too), is cut off by the next open, as its intent would be. The
/// root never landed. A feed of every table then goes on to the changes after it.
/// Mutation-checked: without the cut, the entry is followed by the new session's, and the
/// reader expires (the next test's rule) instead of delivering the later create.
#[test]
fn a_lone_trailing_catalog_entry_past_the_superblock_is_cut() {
    use pigeonhole_format::feed::FeedEntry;
    let vfs = SimVfs::new(3211);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _b) = tables(&db);
    let mut r = db.feed(spec(&[], FeedStart::Now)).unwrap();
    let s1 = single(&db, &a, b"1", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, s1);
    let token = r.token();
    drop(r);
    db.close().unwrap();
    rewrite_sidecar(&vfs, |mut entries| {
        let (session, last) = match entries.last() {
            Some(FeedEntry::Root { session, sequence }) => (*session, *sequence),
            other => panic!("{other:?}"),
        };
        entries.push(FeedEntry::Catalog {
            session,
            sequence: last + 1,
            seqno_ceiling: s1 + 1,
            timestamp: 0,
            edits: vec![forged_create(900)],
            names: Vec::new(),
        });
        entries
    });
    let db = open(&vfs, Some(feed(1 << 20)));
    let c = db
        .create_table("c", &[("g".into(), FamilyOptions::default())])
        .unwrap();
    let s2 = single(&db, &c, b"c", Durability::GroupSync);
    let mut r = db.feed(spec(&[], FeedStart::Token(token))).unwrap();
    let mut got = Vec::new();
    loop {
        match r.wait(WAIT).unwrap() {
            Next::Catalog(ev) => got.push(format!("{:?}", ev.edits[0])),
            Next::Commit(cm) if cm.seqno == s2 => break,
            Next::Commit(_) => {}
            other => panic!("the lone entry cut, the feed goes on: {other:?} after {got:?}"),
        }
    }
    assert_eq!(got.len(), 1, "the real create only: {got:?}");
    assert!(got[0].contains("\"c\""), "{got:?}");
    drop(r);
    db.close().unwrap();
}

/// simp724's F1 on #1526: a `Catalog` entry followed by neither its Root nor its own intent
/// can never get its Root. The chain doesn't break on it (it is the session's own), so a
/// reader that waited there would deliver every later commit and no later catalog change: a
/// silent gap. It expires instead. Mutation-checked: waiting there, as for a pending one,
/// passes the later create silently.
#[test]
fn a_catalog_entry_that_can_never_get_its_root_expires_a_feed_of_every_table() {
    use pigeonhole_format::feed::FeedEntry;
    let vfs = SimVfs::new(3212);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _b) = tables(&db);
    let mut r = db.feed(spec(&[], FeedStart::Now)).unwrap();
    let s1 = single(&db, &a, b"1", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, s1);
    let token = r.token();
    drop(r);
    db.close().unwrap();
    // Before the session's last Root entry: an orphan Catalog of a root that never landed.
    rewrite_sidecar(&vfs, |mut entries| {
        let at = entries.len() - 1;
        let (session, last) = match &entries[at] {
            FeedEntry::Root { session, sequence } => (*session, *sequence),
            other => panic!("{other:?}"),
        };
        entries.insert(
            at,
            FeedEntry::Catalog {
                session,
                sequence: last + 7,
                seqno_ceiling: s1 + 1,
                timestamp: 0,
                edits: vec![forged_create(901)],
                names: Vec::new(),
            },
        );
        entries
    });
    let db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[], FeedStart::Token(token))).unwrap();
    let c = db
        .create_table("c", &[("g".into(), FamilyOptions::default())])
        .unwrap();
    single(&db, &c, b"c", Durability::GroupSync);
    loop {
        match r.wait(WAIT).unwrap() {
            Next::Expired(_) => break,
            Next::Commit(_) => {}
            other => panic!("an unrootable catalog entry must expire the feed: {other:?}"),
        }
    }
    drop(r);
    db.close().unwrap();
}

/// simp724's R1 and F2 on #1526 (FORMAT §10.4's torn rule): a Root entry mid-file that
/// fails its CRC (a power loss tore its overwrite in place) is the end of the history, and
/// the open cuts there, later roots and all: the superblock is past the cut, so the chain
/// breaks and a token from before expires. Never a cut that continues silently.
#[test]
fn a_damaged_root_entry_mid_file_expires_rather_than_cuts_silently() {
    use pigeonhole_format::feed::{FEED_SUFFIX, FeedEntry, FeedHeader, decode_entries_at};
    use pigeonhole_io::Vfs;
    let vfs = SimVfs::new(3213);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _b) = tables(&db);
    let mut r = db.feed(spec(&[&a], FeedStart::Now)).unwrap();
    let s1 = single(&db, &a, b"1", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, s1);
    let token = r.token();
    drop(r);
    // Several roots after the token, each recorded with an intent overwritten in place.
    for i in 0..3u8 {
        single(&db, &a, &[b'f', i], Durability::GroupSync);
        db.flush().unwrap();
    }
    db.close().unwrap();
    let path = format!("{DB}{FEED_SUFFIX}");
    let f = vfs
        .open(
            Path::new(&path),
            pigeonhole_io::OpenOptions::read_write_create(),
        )
        .unwrap();
    let mut bytes = vec![0u8; f.len().unwrap() as usize];
    f.read_at(&mut bytes, 0).unwrap();
    let (entries, _) = decode_entries_at(&bytes[FeedHeader::LEN..]);
    let roots: Vec<usize> = entries
        .iter()
        .filter(|(_, e)| matches!(e, FeedEntry::Root { .. }))
        .map(|(at, _)| *at)
        .collect();
    assert!(roots.len() >= 4, "{entries:?}");
    // A Root entry with roots after it: flip a payload byte, its CRC now fails.
    let at = FeedHeader::LEN + roots[roots.len() - 3] + 8 + 3;
    f.write_at(&[bytes[at] ^ 0xff], at as u64).unwrap();
    f.sync_all().unwrap();
    drop(f);
    let db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[&a], FeedStart::Token(token))).unwrap();
    let a = db.table("a").unwrap();
    single(&db, &a, b"after", Durability::GroupSync);
    loop {
        match r.wait(WAIT).unwrap() {
            Next::Expired(_) => break,
            Next::Commit(_) => {}
            other => panic!("a damaged Root entry mid-file must expire: {other:?}"),
        }
    }
    drop(r);
    db.close().unwrap();
}

/// A waker that counts its wakes.
#[derive(Default)]
struct Wakes(std::sync::atomic::AtomicUsize);

impl std::task::Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// #1417 (D315's catalog hold): an async feed of every table that a catalog change's hold
/// keeps back (`held`: the frontier is below the watermark) waits on the feed's hold list,
/// and the change's release wakes it. Without that wake it slept until some other hold let
/// go, which a workload of only `GroupSync` commits may never do.
#[test]
fn a_catalog_change_s_release_wakes_a_feed_it_held_back() {
    let vfs = SimVfs::new(3221);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _b) = tables(&db);
    let mut r = db.feed(spec(&[], FeedStart::Now)).unwrap();
    // The create's root commit waits in its observer, its hold up meanwhile.
    db.delay_root_observer(Duration::from_millis(600));
    let create = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            db.create_table("c", &[("g".into(), FamilyOptions::default())])
                .unwrap()
        })
    };
    std::thread::sleep(Duration::from_millis(150));
    // A commit at or above the hold's ceiling: visible, but held from the feed's frontier.
    let s = single(&db, &a, b"held", Durability::GroupSync);
    let wakes = Arc::new(Wakes::default());
    let waker = std::task::Waker::from(Arc::clone(&wakes));
    let mut cx = std::task::Context::from_waker(&waker);
    assert!(
        r.poll_next(&mut cx).is_pending(),
        "held back by the create's hold"
    );
    create.join().unwrap();
    db.delay_root_observer(Duration::ZERO);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while wakes.0.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the hold's release never woke the feed"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    // And it then delivers: the create, then the commit.
    let mut got = Vec::new();
    while got.len() < 2 {
        match r.wait(WAIT).unwrap() {
            Next::Catalog(_) => got.push("catalog".to_string()),
            Next::Commit(c) => got.push(format!("c{}", c.seqno)),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(got, ["catalog".to_string(), format!("c{s}")]);
    drop(r);
    db.close().unwrap();
}

/// simp724's W1 on #1533: when a catalog change's hold freezes (its Root write fails, so the
/// session's sidecar appends stop), the change's release still wakes the hold list, so an
/// async feed of every table it kept back re-polls and expires, on a quiet database with no
/// other write to wake it. Mutation-checked: without the wake on the frozen path the feed
/// is never woken.
#[test]
fn a_frozen_catalog_hold_wakes_the_feed_it_keeps_back_to_expire() {
    let vfs = SimVfs::new(3223);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _b) = tables(&db);
    let mut r = db.feed(spec(&[], FeedStart::Now)).unwrap();
    // The create's intent is written; its root commit then waits in the observer, the hold up.
    db.delay_root_observer(Duration::from_millis(600));
    let create = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            let _ = db.create_table("c", &[("g".into(), FamilyOptions::default())]);
        })
    };
    std::thread::sleep(Duration::from_millis(150));
    single(&db, &a, b"held", Durability::GroupSync);
    let wakes = Arc::new(Wakes::default());
    let waker = std::task::Waker::from(Arc::clone(&wakes));
    {
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(
            r.poll_next(&mut cx).is_pending(),
            "held back by the create's hold"
        );
    }
    // The observer's Root write fails: the session's appends stop, the hold freezes.
    let mut plan = FaultPlan::none();
    plan.fail_on = Some("phdb-feed");
    vfs.set_faults(plan);
    create.join().unwrap();
    vfs.set_faults(FaultPlan::none());
    db.delay_root_observer(Duration::ZERO);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while wakes.0.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the frozen hold's release never woke the feed"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let mut cx = std::task::Context::from_waker(&waker);
    match r.poll_next(&mut cx) {
        std::task::Poll::Ready(Ok(Next::Expired(_))) => {}
        other => panic!(
            "woken, it expires: {:?}",
            other.map(|n| n.map(|n| format!("{n:?}")))
        ),
    }
    drop(r);
    db.close().unwrap();
}

/// The next catalog change, waiting at most `within`; panics on a commit or anything else.
fn catalog_within(r: &mut FeedReader, within: Duration) -> pigeonhole_engine::CatalogEvent {
    let start = std::time::Instant::now();
    match r.wait(within).unwrap() {
        Next::Catalog(ev) => ev.clone(),
        other => panic!(
            "no catalog change within {within:?} ({:?}): {other:?}",
            start.elapsed()
        ),
    }
}

/// #1515's follow-up (D315): on an idle database, a feed of every table delivers each
/// catalog change at once, though no seqno moves: a create, then a drop, with no commit
/// anywhere. A blocking wait is woken by the change's release; the poll that follows loads
/// the sidecar though the frontier didn't move. Mutation-checked: without the idle load, the
/// drop waits for the next commit.
#[test]
fn a_feed_of_every_table_delivers_catalog_changes_on_an_idle_database() {
    let vfs = SimVfs::new(3231);
    let db = open(&vfs, Some(feed(1 << 20)));
    let _ = tables(&db);
    let mut r = db.feed(spec(&[], FeedStart::Now)).unwrap();
    // Waiting before the change: it must wake the wait, not only be seen by a later call.
    let creator = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            db.create_table("c", &[("g".into(), FamilyOptions::default())])
                .unwrap()
        })
    };
    let ev = catalog_within(&mut r, Duration::from_secs(3));
    let c = creator.join().unwrap().id;
    assert!(
        matches!(ev.edits[0], pigeonhole_format::manifest::Edit::CreateTable { table, .. } if table == c)
    );
    let dropper = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            db.drop_table(c).unwrap();
        })
    };
    let ev = catalog_within(&mut r, Duration::from_secs(3));
    dropper.join().unwrap();
    assert!(
        matches!(ev.edits[..], [pigeonhole_format::manifest::Edit::DropTable { table }] if table == c)
    );
    drop(r);
    db.close().unwrap();
}

/// The async form of the test above: a pending `poll_next` on a feed of every table is woken
/// by a catalog change on an idle database, and the next poll delivers it.
#[test]
fn an_async_feed_of_every_table_is_woken_by_a_catalog_change_on_an_idle_database() {
    let vfs = SimVfs::new(3232);
    let db = open(&vfs, Some(feed(1 << 20)));
    let _ = tables(&db);
    let mut r = db.feed(spec(&[], FeedStart::Now)).unwrap();
    let c = db
        .create_table("c", &[("g".into(), FamilyOptions::default())])
        .unwrap();
    catalog_within(&mut r, Duration::from_secs(3));
    let wakes = Arc::new(Wakes::default());
    let waker = std::task::Waker::from(Arc::clone(&wakes));
    {
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(r.poll_next(&mut cx).is_pending());
    }
    db.drop_table(c.id).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while wakes.0.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the drop never woke the feed"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let mut cx = std::task::Context::from_waker(&waker);
    match r.poll_next(&mut cx) {
        Poll::Ready(Ok(Next::Catalog(ev))) => assert!(matches!(
            ev.edits[..],
            [pigeonhole_format::manifest::Edit::DropTable { .. }]
        )),
        other => panic!("{:?}", other.map(|n| n.map(|n| format!("{n:?}")))),
    }
    drop(r);
    db.close().unwrap();
}

/// D320 (#1598): a reader far behind keeps at most its read-ahead budget of records read but
/// not delivered, and still delivers every commit once, whole and in order, with its
/// position never going back; a token taken while it's capped resumes the rest.
#[test]
fn a_reader_far_behind_keeps_its_read_ahead_within_its_budget() {
    const BUDGET: u64 = 8 << 10;
    let vfs = SimVfs::new(3201);
    let db = open(&vfs, Some(feed(16 << 20)));
    let (a, b) = tables(&db);
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    r.set_read_ahead(BUDGET);
    // The backlog: singles on both shards and cross-shard rounds, about 100 KiB of changes.
    let value = [7u8; 100];
    let mut want = Vec::new();
    for i in 0..400u32 {
        let mut wb = WriteBatch::new();
        let row = format!("r{i:04}");
        if i % 5 == 0 {
            put(&mut wb, &a, format!("{row}a").as_bytes(), &value);
            put(&mut wb, &b, format!("{row}b").as_bytes(), &value);
        } else {
            put(
                &mut wb,
                if i % 2 == 0 { &a } else { &b },
                row.as_bytes(),
                &value,
            );
        }
        want.push(db.commit(wb, Some(Durability::GroupSync)).unwrap().seqno);
    }
    let reads_before = r.stream_reads();
    let mut got = Vec::new();
    let mut position = r.position().seqno;
    let mut token = None;
    while got.len() < want.len() {
        let c = next(&mut r);
        assert!(
            r.read_ahead_bytes() <= BUDGET,
            "kept {} bytes over the budget",
            r.read_ahead_bytes()
        );
        // Only rounds in flight across the cutoff are remembered as passed over, never every
        // round of the backlog (simp724's S1 on #1622); this backlog's rounds ran one at a
        // time.
        assert!(
            r.skipped_rounds() <= 1,
            "{} rounds remembered as passed over",
            r.skipped_rounds()
        );
        let p = r.position().seqno;
        assert!(
            p >= position,
            "the position went back from {position} to {p}"
        );
        position = p;
        got.push(c.seqno);
        if got.len() == 150 {
            token = Some(r.token());
        }
    }
    assert_eq!(got, want);
    // The cap bit: the backlog took many passes, each a rewind.
    let reads = r.stream_reads() - reads_before;
    assert!(reads > 5, "only {reads} read passes: the cap never bit");
    assert!(matches!(r.try_next().unwrap(), Next::Pending));
    drop(r);
    // From the token taken while capped: the rest, nothing skipped.
    let mut r = db
        .feed(spec(&[&a, &b], FeedStart::Token(token.unwrap())))
        .unwrap();
    r.set_read_ahead(BUDGET);
    let rest: Vec<Seqno> = (150..want.len()).map(|_| next(&mut r).seqno).collect();
    assert_eq!(rest, want[150..]);
    drop(r);
    db.close().unwrap();
}

/// D320: a feed of every table delivers a catalog change only once every commit below its
/// ceiling is delivered, even while the read-ahead cap passed some of them over: the change
/// waits for the cutoff as well as the frontier.
#[test]
fn a_capped_feed_of_every_table_delivers_a_catalog_change_after_the_commits_before_it() {
    let vfs = SimVfs::new(3202);
    let db = open(&vfs, Some(feed(16 << 20)));
    let (a, _b) = tables(&db);
    let mut r = db.feed(spec(&[], FeedStart::Now)).unwrap();
    // About one record: every pass keeps the next commit or two.
    r.set_read_ahead(300);
    let before: Vec<Seqno> = (0..6u32)
        .map(|i| single(&db, &a, format!("b{i}").as_bytes(), Durability::GroupSync))
        .collect();
    db.create_table("c", &[("g".into(), FamilyOptions::default())])
        .unwrap();
    let after: Vec<Seqno> = (0..3u32)
        .map(|i| single(&db, &a, format!("a{i}").as_bytes(), Durability::GroupSync))
        .collect();
    let mut order = Vec::new();
    while order.len() < before.len() + 1 + after.len() {
        match r.wait(WAIT).unwrap() {
            Next::Commit(c) => order.push(Some(c.seqno)),
            Next::Catalog(ev) => {
                assert!(ev.seqno_ceiling > before[5], "{ev:?}");
                order.push(None);
            }
            Next::Pending => panic!("nothing within {WAIT:?} after {order:?}"),
            Next::Expired(e) => panic!("expired: {e:?}"),
        }
    }
    let want: Vec<Option<Seqno>> = before
        .iter()
        .copied()
        .map(Some)
        .chain([None])
        .chain(after.iter().copied().map(Some))
        .collect();
    assert_eq!(order, want);
    drop(r);
    db.close().unwrap();
}

/// A token's writer session: bytes 29..37 (after the version byte, the database id, the
/// stream count and the last seqno delivered; `TokenHeader::parse`).
fn token_session(token: &[u8]) -> u64 {
    // The layouts these offsets hold for (versions 1 to 3; 3 appends the catalog, D325): a
    // new one fails here rather than being misread.
    assert!(
        matches!(token.first(), Some(1..=3)),
        "a token layout this test doesn't know: {token:?}"
    );
    u64::from_le_bytes(token[29..37].try_into().unwrap())
}

#[test]
fn a_token_across_a_writer_restart_names_the_later_session_whatever_its_id() {
    // #1810: session ids are random, and the reader kept the larger one it read through, so
    // a token that crossed a reopen named the older session about half the time. A resume
    // on a copy that holds that session but not the later one then passed the history
    // check and went on past records it never had. It must name the later session.
    for seed in 3810u64..3874 {
        let vfs = SimVfs::new(seed);
        let db = open(&vfs, Some(feed(1 << 20)));
        let (a, _b) = tables(&db);
        let mut r = db.feed(spec(&[&a], FeedStart::Now)).unwrap();
        let first = single(&db, &a, b"one", Durability::GroupSync);
        assert_eq!(next(&mut r).seqno, first);
        let token = r.token();
        let s1 = token_session(&token);
        drop(r);
        db.close().unwrap();

        let db = open(&vfs, Some(feed(1 << 20)));
        // The reopen's session, as a feed that read only it names it.
        let mut fresh = db.feed(spec(&[&a], FeedStart::Now)).unwrap();
        let second = single(&db, &a, b"two", Durability::GroupSync);
        assert_eq!(next(&mut fresh).seqno, second);
        let s2 = token_session(&fresh.token());
        assert_ne!(s1, s2, "seed {seed}: a reopen is a new session");
        drop(fresh);
        if s2 > s1 {
            // Either rule names s2: try another seed for the case that tells them apart.
            db.close().unwrap();
            continue;
        }
        // From the first token: through "two", which the later, smaller session wrote.
        let mut r = db.feed(spec(&[&a], FeedStart::Token(token))).unwrap();
        assert_eq!(next(&mut r).seqno, second);
        assert_eq!(
            token_session(&r.token()),
            s2,
            "seed {seed}: the token names the later session ({s2:#x}), not the larger id \
             ({s1:#x})"
        );
        db.close().unwrap();
        return;
    }
    panic!("no seed in range drew a smaller id for the later session");
}

#[test]
fn a_token_across_a_writer_restart_through_a_catalog_change_names_the_later_session() {
    // audit120's P2-C5: #1810's fix raised the token's session for WAL records only. A feed
    // of every table whose only step into the new session is a catalog change (a migration
    // right after the reopen, before any commit) kept naming the older session, with the
    // newer session's `catalog_seq`: on a copy without the newer session it resumed rather
    // than expired.
    let vfs = SimVfs::new(3880);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _b) = tables(&db);
    let mut r = db.feed(spec(&[], FeedStart::Now)).unwrap();
    let one = single(&db, &a, b"one", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, one);
    let token = r.token();
    let s1 = token_session(&token);
    drop(r);
    db.close().unwrap();

    let db = open(&vfs, Some(feed(1 << 20)));
    // The reopen's session: a feed opened now names it (P2-C6).
    let s2 = token_session(&db.feed(spec(&[&a], FeedStart::Now)).unwrap().token());
    assert_ne!(s1, s2, "a reopen is a new session");
    let mut r = db.feed(spec(&[], FeedStart::Token(token))).unwrap();
    db.create_table("c", &[("g".into(), FamilyOptions::default())])
        .unwrap();
    catalog_within(&mut r, WAIT);
    assert_eq!(
        token_session(&r.token()),
        s2,
        "after the new session's catalog change, the token names it ({s2:#x}), not {s1:#x}"
    );
    db.close().unwrap();
}

#[test]
fn a_token_taken_before_any_record_names_the_session_and_a_gap_expires_it() {
    // audit120's P2-C6: a feed that had read nothing yet handed out a token naming session
    // 0, and a resume runs the history check only for a nonzero session. Here a session
    // with the feed off writes in between, as in
    // `a_session_without_the_feed_between_expires_a_token`, but the token predates every
    // record: it must name its session and expire all the same.
    let vfs = SimVfs::new(3881);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _) = tables(&db);
    let token = db.feed(spec(&[&a], FeedStart::Now)).unwrap().token();
    assert_ne!(
        token_session(&token),
        0,
        "a token names its session from the open"
    );
    db.close().unwrap();
    let db = open(&vfs, None);
    single(&db, &a, b"unfed", Durability::GroupSync);
    db.close().unwrap();
    let db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[&a], FeedStart::Token(token))).unwrap();
    assert!(
        matches!(r.try_next().unwrap(), Next::Expired(_)),
        "a gap is never skipped silently, whenever the token was taken"
    );
    db.close().unwrap();
}

#[test]
fn an_oldest_start_from_an_earlier_session_names_it_before_any_record() {
    // perf2's remainder of audit120's P2-C6: `Oldest` served from an earlier session still
    // kept whole (#1465) left the token's session at 0 until a record was read, so a token
    // taken there skipped the history check, as P2-C6's did. It names the session it starts
    // in, and a feed-off session written in between expires it.
    let vfs = SimVfs::new(3882);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, b) = tables(&db);
    db.close().unwrap();
    // The earlier session, with commits: `Oldest` starts in it later.
    let db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    let one = single(&db, &a, b"one", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, one);
    let earlier = token_session(&r.token());
    drop(r);
    single(&db, &b, b"two", Durability::GroupSync);
    db.close().unwrap();

    let db = open(&vfs, Some(feed(1 << 20)));
    let r = db.feed(spec(&[&a, &b], FeedStart::Oldest)).unwrap();
    let token = r.token();
    assert_eq!(
        token_session(&token),
        earlier,
        "a token from an earlier-session start names that session before any record"
    );
    drop(r);
    db.close().unwrap();
    // A session with the feed off writes in between.
    let db = open(&vfs, None);
    single(&db, &a, b"unfed", Durability::GroupSync);
    db.close().unwrap();
    let db = open(&vfs, Some(feed(1 << 20)));
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Token(token))).unwrap();
    assert!(
        matches!(r.try_next().unwrap(), Next::Expired(_)),
        "a gap is never skipped silently, whenever the token was taken"
    );
    drop(r);
    db.close().unwrap();
}

/// Cuts every `Catalog` entry (type 4) from the sidecar past its first `from` bytes, as a
/// session that records no catalog changes leaves it: a 1.1.x build's, after a rollback
/// (#1853). Its Session and Root entries are the same bytes 1.2's are (the pigeonhole crate's
/// `schema-rollback-1.1.3` corpus is 1.1.3's own).
fn cut_catalog_entries(vfs: &Arc<SimVfs>, from: usize) -> usize {
    use pigeonhole_format::feed::FEED_SUFFIX;
    use pigeonhole_io::Vfs;
    let path = format!("{DB}{FEED_SUFFIX}");
    let file = vfs
        .open(
            Path::new(&path),
            pigeonhole_io::OpenOptions::read_write_create(),
        )
        .unwrap();
    let mut bytes = vec![0u8; file.len().unwrap() as usize];
    file.read_at(&mut bytes, 0).unwrap();
    let mut kept = bytes[..from].to_vec();
    let (mut at, mut cut) = (from, 0);
    while at < bytes.len() {
        let len = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
        let frame = &bytes[at..at + 8 + len];
        if frame[8] == 4 {
            cut += 1;
        } else {
            kept.extend_from_slice(frame);
        }
        at += 8 + len;
    }
    file.set_len(0).unwrap();
    file.write_at(&kept, 0).unwrap();
    file.sync_data().unwrap();
    cut
}

/// The sidecar's length.
fn sidecar_len(vfs: &Arc<SimVfs>) -> usize {
    use pigeonhole_format::feed::FEED_SUFFIX;
    use pigeonhole_io::Vfs;
    let path = format!("{DB}{FEED_SUFFIX}");
    vfs.open(Path::new(&path), pigeonhole_io::OpenOptions::read())
        .unwrap()
        .len()
        .unwrap() as usize
}

/// D325 (#1853): a token of a feed of every table carries the catalog at its position (token
/// version 3), and a resume checks it. A session that changes the catalog and records no
/// change of it in the feed (made here by cutting its Catalog entries) expires the token,
/// whatever it did: created a table and wrote to it, created one and left it empty, dropped
/// one, or added a family. The same session with its entries kept resumes, delivering the
/// change and the commit after it.
#[test]
fn a_token_of_every_table_expires_across_a_catalog_change_with_no_record() {
    for case in [
        "created",
        "created_unwritten",
        "dropped",
        "family",
        "recorded",
    ] {
        let vfs = SimVfs::new(3251);
        let db = open(&vfs, Some(feed(1 << 20)));
        let (a, b) = tables(&db);
        let mut r = db.feed(spec(&[], FeedStart::Now)).unwrap();
        let s = single(&db, &a, b"before", Durability::GroupSync);
        assert_eq!(next(&mut r).seqno, s, "{case}");
        let token = r.token();
        assert_eq!(token[0], 3, "{case}: a version 3 token");
        drop(r);
        db.close().unwrap();
        let recorded = sidecar_len(&vfs);

        let db = open(&vfs, Some(feed(1 << 20)));
        let f = || vec![("g".into(), FamilyOptions::default())];
        match case {
            "created" | "recorded" => {
                let c = db.create_table("c", &f()).unwrap();
                single(&db, &c, b"in c", Durability::GroupSync);
            }
            "created_unwritten" => {
                db.create_table("c", &f()).unwrap();
            }
            "dropped" => db.drop_table(b.id).unwrap(),
            "family" => {
                db.add_family(a.id, "g", FamilyOptions::default()).unwrap();
            }
            _ => unreachable!(),
        }
        let after = single(&db, &a, b"after", Durability::GroupSync);
        db.close().unwrap();
        if case != "recorded" {
            assert_eq!(cut_catalog_entries(&vfs, recorded), 1, "{case}");
        }

        let db = open(&vfs, Some(feed(1 << 20)));
        let mut r = db.feed(spec(&[], FeedStart::Token(token))).unwrap();
        if case == "recorded" {
            assert!(
                matches!(r.wait(WAIT).unwrap(), Next::Catalog(_)),
                "{case}: the create"
            );
            assert!(matches!(r.wait(WAIT).unwrap(), Next::Commit(_)), "{case}");
            assert_eq!(next_any(&mut r), after, "{case}");
        } else {
            match r.wait(WAIT).unwrap() {
                Next::Expired(e) => assert!(
                    e.reason.contains("without a record"),
                    "{case}: says why: {e:?}"
                ),
                other => panic!("{case}: resumed across it: {other:?}"),
            }
        }
        drop(r);
        db.close().unwrap();
    }
}

/// The next commit of a feed of every table, its seqno.
fn next_any(r: &mut FeedReader) -> Seqno {
    match r.wait(WAIT).unwrap() {
        Next::Commit(c) => c.seqno,
        other => panic!("not a commit: {other:?}"),
    }
}

/// D325: a version 2 token (1.2.x's, or 1.2.1's after a rollback from 1.3) still resumes,
/// with no catalog to check, and the feed's next token is version 3.
#[test]
fn a_version_2_token_of_every_table_still_resumes() {
    let vfs = SimVfs::new(3252);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, _) = tables(&db);
    let mut r = db.feed(spec(&[], FeedStart::Now)).unwrap();
    let s = single(&db, &a, b"1", Durability::GroupSync);
    assert_eq!(next(&mut r).seqno, s);
    let mut token = r.token();
    drop(r);
    // Version 2: the same layout without the 16 bytes of the catalog.
    token.truncate(token.len() - 16);
    token[0] = 2;
    let s2 = single(&db, &a, b"2", Durability::GroupSync);
    let mut r = db.feed(spec(&[], FeedStart::Token(token))).unwrap();
    assert_eq!(next_any(&mut r), s2);
    assert_eq!(r.token()[0], 3, "a version 3 token from here on");
    drop(r);
    db.close().unwrap();
}

/// #1869 (D315 amendment): each of the three places the session's sidecar appends stop
/// publishes the stop in the writer's shared-memory region (`FEED_FLAGS` bit 0), where a
/// reader process's feed of every table finds it: a root commit's intent append, its Root
/// entry's write, and the sidecar sync after it, each failed through a seam rather than a
/// timing window. Mutation-checked: without the publish in `Feed::stop_appends`, each case
/// fails.
#[test]
fn every_way_the_sidecar_appends_stop_is_published_for_reader_processes() {
    #[derive(Debug, Clone, Copy)]
    enum Site {
        Intent,
        Root,
        Sync,
    }
    for site in [Site::Intent, Site::Root, Site::Sync] {
        let vfs = SimVfs::new(3240);
        let db = open(&vfs, Some(feed(1 << 20)));
        let (a, _b) = tables(&db);
        single(&db, &a, b"before", Durability::GroupSync);
        db.flush().unwrap();
        assert!(
            !db.shm_feed_appends_stopped(),
            "{site:?}: not before the stop"
        );
        single(&db, &a, b"flushed", Durability::GroupSync);
        let mut plan = FaultPlan::none();
        plan.fail_on = Some("phdb-feed");
        match site {
            // The flush's root commit appends its intent first: that write fails.
            Site::Intent => {
                vfs.set_faults(plan);
                db.flush().unwrap();
                assert_eq!(
                    vfs.scheduled_fired(),
                    1,
                    "{site:?}: the intent's write failed"
                );
                vfs.set_faults(FaultPlan::none());
            }
            // The intent is written; the fault is armed in the observer, just before the Root
            // entry's write (perf2's N1: a seam, not a sleep, so a slow runner can't turn this
            // into an intent failure).
            Site::Root => {
                let armed = Arc::clone(&vfs);
                db.before_next_root_write(move || armed.set_faults(plan));
                db.flush().unwrap();
                assert_eq!(
                    vfs.scheduled_fired(),
                    1,
                    "{site:?}: the Root entry's write failed"
                );
                vfs.set_faults(FaultPlan::none());
            }
            // Both writes land; the sync after them fails.
            Site::Sync => {
                db.fail_next_sidecar_sync();
                db.flush().unwrap();
            }
        }
        assert!(
            db.shm_feed_appends_stopped(),
            "{site:?}: the stop is published in shared memory"
        );
        db.close().unwrap();
    }
}

/// The backlog of the #1827 tests: `n` one-change commits alternating between `a` and `b`
/// (one per shard), with a cross-shard round every 10th, at `GroupSync`. Their seqnos.
fn small_commits(db: &Engine, a: &TableInfo, b: &TableInfo, n: u32) -> Vec<Seqno> {
    let value = [3u8; 32];
    (0..n)
        .map(|i| {
            let mut wb = WriteBatch::new();
            let row = format!("s{i:06}");
            if i % 10 == 9 {
                put(&mut wb, a, format!("{row}a").as_bytes(), &value);
                put(&mut wb, b, format!("{row}b").as_bytes(), &value);
            } else {
                put(
                    &mut wb,
                    if i % 2 == 0 { a } else { b },
                    row.as_bytes(),
                    &value,
                );
            }
            db.commit(wb, Some(Durability::GroupSync)).unwrap().seqno
        })
        .collect()
}

/// #1827: a reader far behind steps each record of its backlog a bounded number of times,
/// however many read-ahead passes (D320) the drain takes. Each pass used to read every stream
/// from its hint to its end, stepping every record it would pass over again: a drain cost
/// passes × backlog record steps, quadratic in the backlog with small commits.
#[test]
fn a_far_behind_readers_drain_steps_each_record_a_bounded_number_of_times() {
    const BUDGET: u64 = 16 << 10;
    const N: u32 = 6000;
    let vfs = SimVfs::new(3203);
    let db = open(&vfs, Some(feed(16 << 20)));
    let (a, b) = tables(&db);
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    r.set_read_ahead(BUDGET);
    let want = small_commits(&db, &a, &b, N);
    let (reads_before, steps_before) = (r.stream_reads(), r.record_steps());
    let got: Vec<Seqno> = want.iter().map(|_| next(&mut r).seqno).collect();
    assert_eq!(got, want);
    assert!(matches!(r.try_next().unwrap(), Next::Pending));
    let passes = r.stream_reads() - reads_before;
    let steps = r.record_steps() - steps_before;
    // Each round is three records (two shares and a Decision): N singles' worth plus 2 a round.
    let records = u64::from(N) + 2 * u64::from(N / 10);
    assert!(passes > 50, "only {passes} read passes: the cap never bit");
    // Each record is stepped once to index it and once more to deliver it. A pass reads the
    // streams one after another, so the first stream can fill the budget before the next
    // lowers the cutoff below some of what it kept, and a pass steps through the one chunk per
    // stream that straddles the cutoff: a bounded number of steps a pass, not the backlog
    // again (63× here before #1827).
    assert!(
        steps <= 4 * records,
        "{steps} record steps for {records} records over {passes} passes: the passes re-step \
         the backlog"
    );
    drop(r);
    db.close().unwrap();
}

/// #1827: a capped reader's skip index never jumps the Decision of a round in flight across
/// its cutoff. Rounds are submitted together with singles on both shards, so other seqnos are
/// allocated between a round's id and its apply seqno, and flushes move the checkpoints so
/// rule C runs. A round whose shares were kept (id below the cutoff) but whose Decision a
/// chunk jump passed over (apply above it) would keep its shares held past their checkpoint:
/// rule C drops them as aborted, and the Decision read after the rewind expires the feed as
/// a gap. Every commit is delivered once, whole and in order.
#[test]
fn a_capped_reader_never_jumps_the_decision_of_a_round_in_flight_across_its_cutoff() {
    let vfs = SimVfs::new(3204);
    let (a, b) = {
        let db = open(&vfs, Some(feed(16 << 20)));
        let t = tables(&db);
        db.close().unwrap();
        t
    };
    let (db, mut shards) =
        Engine::open_application_owned(Path::new(DB), options(&vfs, Some(feed(16 << 20)))).unwrap();
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    // A few records: the passes jump chunks of 256 bytes of log, so with these values every
    // record but a Decision is a chunk of its own.
    r.set_read_ahead(2000);
    let value = [5u8; 300];
    let mut want = Vec::new();
    let mut got = Vec::new();
    for i in 0..300u32 {
        let mut pending = Vec::new();
        let mut wb = WriteBatch::new();
        put(&mut wb, &a, format!("r{i:04}a").as_bytes(), &value);
        put(&mut wb, &b, format!("r{i:04}b").as_bytes(), &value);
        pending.push(db.submit(wb, Some(Durability::Buffered)).unwrap());
        for j in 0..3u32 {
            let mut wb = WriteBatch::new();
            let t = if (i + j) % 2 == 0 { &a } else { &b };
            put(&mut wb, t, format!("s{i:04}-{j}").as_bytes(), &value);
            pending.push(db.submit(wb, Some(Durability::Buffered)).unwrap());
        }
        for p in pending {
            want.push(drive(&mut shards, p).unwrap().seqno);
        }
        if i % 25 == 24 {
            let flush = db.submit_flush().unwrap();
            drive(&mut shards, flush).unwrap();
        }
        // Behind by a few hundred records, then drained, three times over.
        if i % 100 == 99 {
            got.extend(drain(&mut r, &mut shards).iter().map(|c| {
                assert!(!c.changes.is_empty());
                c.seqno
            }));
        }
    }
    want.sort_unstable();
    assert_eq!(got, want, "every commit once, in order");
    assert!(
        r.chunk_skips() > 0,
        "no chunk was jumped: the index never bit"
    );
    drop(r);
    db.close().unwrap();
    for s in shards {
        drop(s);
    }
}

/// #2180: the same for a round prepared for an external coordinator (D329, ICR 0140). Its
/// shares are never evicted when the cutoff falls (a share in doubt has no Decision to wait
/// for), so a capped pass could hold one with its id at or past the cutoff and still jump the
/// chunk with its Decision. The share then looked undecided with its checkpoint past it: rule
/// C dropped it as aborted, and the Decision, read on a later pass, expired the feed as a
/// gap. Rounds whose coordinator is either shard, decided a few commits after their prepare,
/// with flushes so the checkpoints pass the shares: every commit is delivered once, whole and
/// in order.
#[test]
fn a_capped_reader_never_jumps_the_decision_of_an_external_round_it_holds_a_share_of() {
    let vfs = SimVfs::new(3206);
    let db = open(&vfs, Some(feed(16 << 20)));
    let (a, b) = tables(&db);
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    // As the test above: every record but a Decision is a chunk of its own.
    r.set_read_ahead(2000);
    let value = [5u8; 300];
    let mut want = Vec::new();
    let mut got = Vec::new();
    for i in 0..300u32 {
        // The coordinator's stream (where the Decision goes) is its first row's.
        let (first, second) = if i % 2 == 0 { (&a, &b) } else { (&b, &a) };
        let xid = format!("p1:h1-{i:04}");
        for j in 0..=((i / 2) % 3) {
            let row = format!("s{i:04}-{j}");
            want.push(single(&db, first, row.as_bytes(), Durability::Buffered));
        }
        let mut txn = db.begin().unwrap();
        for (t, side) in [(first, "x"), (second, "y")] {
            txn.batch()
                .put(
                    t.id,
                    t.families[0].id,
                    format!("r{i:04}{side}").as_bytes(),
                    b"q",
                    None,
                    ValueRef::Bytes(&value),
                )
                .unwrap();
        }
        // Singles on the coordinator's shard before the prepare and on the other shard after
        // it: the other shard's share is then the first thing its stream has past what a
        // pass keeps, with nothing passed over before it.
        txn.prepare(xid.as_bytes(), Durability::Buffered).unwrap();
        for j in 0..=(i % 3) {
            let row = format!("t{i:04}-{j}");
            want.push(single(&db, second, row.as_bytes(), Durability::Buffered));
        }
        let decided = db.decide(xid.as_bytes(), true).unwrap().expect("in doubt");
        want.push(decided.seqno);
        if i % 25 == 24 {
            db.flush().unwrap();
        }
        // Behind by a few hundred records, then drained, three times over.
        if i % 100 == 99 {
            loop {
                match r.wait(Duration::from_millis(200)).unwrap() {
                    Next::Commit(c) => {
                        assert!(!c.changes.is_empty());
                        got.push(c.seqno);
                    }
                    Next::Pending => break,
                    Next::Expired(e) => panic!(
                        "expired after {} of {} commits: {e:?}",
                        got.len(),
                        want.len()
                    ),
                    Next::Catalog(e) => panic!("a catalog event in a per-table feed: {e:?}"),
                }
            }
        }
    }
    want.sort_unstable();
    assert_eq!(got, want, "every commit once, in order");
    assert!(
        r.chunk_skips() > 0,
        "no chunk was jumped: the index never bit"
    );
    // ICR 0148: every round prepared and committed here is counted; the reader held both
    // shares of each at least once (again after a rewind), and evicted some past its cutoff,
    // the path this test is about.
    let m = db.metrics();
    assert_eq!(m.external_prepares, 300);
    assert_eq!(m.external_decides, (300, 0));
    let (held, evicted) = m.feed_external;
    assert!(held >= 600 && evicted > 0, "{:?}", m.feed_external);
    drop(r);
    db.close().unwrap();
}

/// #1827: a capped reader's skip index leaves tokens and retention as they were. A token
/// taken mid-drain, with the index built, resumes to the same commits on a reader with none;
/// and once retention passes the reader while it's behind, it expires for retention, never as
/// a gap or a corruption, after delivering only what it would have.
#[test]
fn a_capped_readers_skip_index_keeps_tokens_and_retention_as_they_were() {
    const BUDGET: u64 = 16 << 10;
    let vfs = SimVfs::new(3205);
    // The smallest retention: two 256 KB segments per stream.
    let db = open(&vfs, Some(feed(1)));
    let (a, b) = tables(&db);
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    r.set_read_ahead(BUDGET);
    let want = small_commits(&db, &a, &b, 2000);
    let mut seen: Vec<Seqno> = (0..600).map(|_| next(&mut r).seqno).collect();
    assert_eq!(seen, want[..600]);
    assert!(r.indexed_chunks() > 0, "the index is built while capped");
    let token = r.token();
    // From the token, on a reader with no index: the rest, as the capped one would deliver it.
    let mut t = db.feed(spec(&[&a, &b], FeedStart::Token(token))).unwrap();
    t.set_read_ahead(BUDGET);
    let rest: Vec<Seqno> = want[600..].iter().map(|_| next(&mut t).seqno).collect();
    assert_eq!(rest, want[600..]);
    drop(t);
    // Far more than the retention, flushed as it goes so the checkpoints move on and the
    // segments the capped reader still has to read are recycled.
    let value = vec![7u8; 20_000];
    for i in 0..400u32 {
        let mut wb = WriteBatch::new();
        put(&mut wb, &a, &i.to_be_bytes(), &value);
        db.commit(wb, Some(Durability::GroupSync)).unwrap();
        if i % 40 == 39 {
            db.flush().unwrap();
        }
    }
    loop {
        match r.wait(WAIT).unwrap() {
            Next::Commit(c) => seen.push(c.seqno),
            Next::Pending => panic!("retention passed the reader and it never expired"),
            Next::Expired(e) => {
                assert!(
                    e.reason.starts_with("retention passed the feed"),
                    "expired for retention: {e:?}"
                );
                break;
            }
            Next::Catalog(e) => panic!("a catalog event in a per-table feed: {e:?}"),
        }
    }
    let n = seen.len().min(want.len());
    assert_eq!(
        seen[..n],
        want[..n],
        "only what it would have delivered, in order"
    );
    assert!(seen.windows(2).all(|w| w[0] < w[1]), "{seen:?}");
    drop(r);
    db.close().unwrap();
}

/// #1827, perf2's S1 on #1922: a capped reader's skip index stays within its per-stream cap
/// however long the backlog: past the cap it merges adjacent chunks, and the jumps over
/// merged chunks stay exact (every commit once, whole and in order) and the drain linear.
#[test]
fn a_skip_index_stays_within_its_cap_and_its_merged_jumps_stay_exact() {
    const BUDGET: u64 = 4 << 10;
    const N: u32 = 36_000;
    let cap = FeedReader::skip_index_cap();
    let vfs = SimVfs::new(3206);
    let db = open(&vfs, Some(feed(64 << 20)));
    let (a, b) = tables(&db);
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    r.set_read_ahead(BUDGET);
    let want = small_commits(&db, &a, &b, N);
    let steps_before = r.record_steps();
    let mut largest = 0;
    for (i, &w) in want.iter().enumerate() {
        let c = next(&mut r);
        assert_eq!(c.seqno, w, "commit {i}");
        assert!(!c.changes.is_empty());
        largest = largest.max(r.largest_skip_index());
    }
    assert!(matches!(r.try_next().unwrap(), Next::Pending));
    let steps = r.record_steps() - steps_before;
    let records = u64::from(N) + 2 * u64::from(N / 10);
    // The open chunk counts beside the cap's closed ones.
    assert!(
        largest <= cap + 1,
        "a stream's index reached {largest} chunks"
    );
    assert!(
        r.skip_index_coarsenings() > 0,
        "the backlog never reached the cap"
    );
    assert!(r.chunk_skips() > 0);
    // Linear still: merged chunks are coarser, so the one straddling the cutoff on each
    // stream holds more records a pass than T1's (3.8 a record here, where T1 is 2.9).
    assert!(
        steps <= 5 * records,
        "{steps} record steps for {records} records"
    );
    drop(r);
    db.close().unwrap();
}

#[test]
fn a_spanning_commits_shares_carry_its_xid_on_the_feed() {
    // D329 2b (ICR 0140 amendment 2): a tagged commit's event carries its xid, a single
    // commit's, a cross-shard round's (every share tagged by the split) and an external
    // round's alike; an untagged one has none. Across a reopen the WAL's trailers give them
    // back. The reader's notes are bounded by what it keeps: none once it has drained
    // (feed1248's condition), a re-read of delivered commits included.
    let vfs = SimVfs::new(3141);
    let db = open(&vfs, Some(feed(1 << 20)));
    let (a, b) = tables(&db);
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Now)).unwrap();
    // A spanning commit's home share: a transaction tagged with its xid.
    let tagged = |rows: &[(&Arc<TableInfo>, &[u8])], xid: &[u8]| {
        let mut txn = db.begin().unwrap();
        for (t, row) in rows {
            put(txn.batch(), t, row, b"v");
        }
        txn.tag_xid(xid);
        txn.commit(Some(Durability::GroupSync)).unwrap().seqno
    };
    let one = tagged(&[(&a, b"t1")], b"p1:h1-aa");
    let plain = single(&db, &b, b"plain", Durability::GroupSync);
    let round = tagged(&[(&a, b"x-a"), (&b, b"x-b")], b"p1:h1-bb");
    // An external round: its share's own xid.
    let mut txn = db.begin().unwrap();
    txn.batch()
        .put(
            a.id,
            a.families[0].id,
            b"e-a",
            b"q",
            None,
            ValueRef::Bytes(b"v"),
        )
        .unwrap();
    txn.prepare(b"p1:h1-cc", Durability::GroupSync).unwrap();
    db.decide(b"p1:h1-cc", true).unwrap().expect("in doubt");
    let mut seen = Vec::new();
    for _ in 0..4 {
        let c = next(&mut r);
        seen.push((c.seqno, rows(&c).len(), r.xid().map(|x| x.to_vec())));
    }
    assert_eq!(seen[0], (one, 1, Some(b"p1:h1-aa".to_vec())));
    assert_eq!(seen[1], (plain, 1, None));
    assert_eq!(
        seen[2],
        (round, 2, Some(b"p1:h1-bb".to_vec())),
        "both shares tagged"
    );
    assert_eq!(
        seen[3].2.as_deref(),
        Some(&b"p1:h1-cc"[..]),
        "an external round"
    );
    assert_eq!(r.notes(), 0, "nothing noted once drained");
    drop(r);
    db.close().unwrap();
    // A reopen replays the trailers: a feed from the oldest re-reads every commit, tags too.
    let db = open(&vfs, Some(feed(1 << 20)));
    let a = db.table("a").unwrap();
    let b = db.table("b").unwrap();
    let mut r = db.feed(spec(&[&a, &b], FeedStart::Oldest)).unwrap();
    let mut xids = Vec::new();
    loop {
        next(&mut r);
        if let Some(x) = r.xid() {
            xids.push(x.to_vec());
        }
        if xids.len() == 3 {
            break;
        }
    }
    assert_eq!(
        xids,
        [
            b"p1:h1-aa".to_vec(),
            b"p1:h1-bb".to_vec(),
            b"p1:h1-cc".to_vec()
        ]
    );
    assert_eq!(r.notes(), 0);
    drop(r);
    db.close().unwrap();
}

/// #2279 (perf2 on #2287): a reader stopped at a segment whose successor's slot was zeroed,
/// with a later segment on disk, looks again on its next poll and then fails, naming the
/// chain broken. Across the poll that stopped there, its position never goes back, and
/// never covers the commits past the stop, which it didn't read.
#[test]
fn a_reader_at_a_broken_chain_keeps_its_position_then_fails() {
    use pigeonhole_io::{OpenOptions, Vfs};
    let vfs = SimVfs::new(22871);
    let db = open(&vfs, Some(feed(64 << 20)));
    // `t` and `other` on different shards.
    let (t, other) = tables(&db);
    let mut r = db.feed(spec(&[&t], FeedStart::Now)).unwrap();
    let big = |row: &[u8]| {
        let mut wb = WriteBatch::new();
        put(&mut wb, &t, row, &[7u8; 160 << 10]);
        db.commit(wb, Some(Durability::GroupSync)).unwrap().seqno
    };
    // Each in a segment of its own (256 KiB slots): epochs 1, 2 and 3.
    let c1 = big(b"c1");
    assert_eq!(next(&mut r).seqno, c1);
    // A commit to a table the feed doesn't follow: its position passes it.
    let passed = single(&db, &other, b"o", Durability::GroupSync);
    assert!(matches!(
        r.wait(Duration::from_millis(50)).unwrap(),
        Next::Pending
    ));
    let before = r.position().seqno;
    assert!(before >= passed, "{before} < {passed}");
    assert!(before > c1, "{before}");
    let c2 = big(b"c2");
    big(b"c3");
    // Epoch 2's slot zeroed in `t`'s stream (the one with three segments): epoch 1 chains
    // to nothing, and epoch 3's header is on disk.
    let seg = 8 * 32 * 1024u64;
    let mut zeroed = 0;
    for s in 0..16u32 {
        let p = pigeonhole_wal::stream_path(Path::new(DB), pigeonhole_format::StreamId(s));
        let Ok(file) = vfs.open(&p, OpenOptions::read()) else {
            continue;
        };
        let mut epochs = Vec::new();
        for slot in 0..file.len().unwrap() / seg {
            let mut h = vec![0u8; pigeonhole_format::wal::FRAME_SIZE];
            file.read_at(&mut h, slot * seg).unwrap();
            if let Ok(h) = pigeonhole_format::wal::SegmentHeader::decode(&h) {
                epochs.push((h.epoch, slot));
            }
        }
        if epochs.len() >= 3
            && let Some(&(_, slot)) = epochs.iter().find(|(e, _)| *e == 2)
        {
            drop(file);
            let file = vfs.open(&p, OpenOptions::read_write_create()).unwrap();
            file.write_at(&vec![0u8; seg as usize], slot * seg).unwrap();
            zeroed += 1;
        }
    }
    assert_eq!(zeroed, 1, "one stream's epoch 2");
    // One poll at a time (`wait` polls again inside one call): the first stops at epoch
    // 1's end, the next fails.
    let mut stops = 0;
    let e = loop {
        match r.try_next() {
            Ok(Next::Pending) => {
                stops += 1;
                let at = r.position().seqno;
                assert!(at >= before, "the position went back: {at} < {before}");
                assert!(at < c2, "the position covers c2, which wasn't read: {at}");
                assert!(stops < 100, "no error");
            }
            Ok(n) => panic!("{n:?}"),
            Err(e) => break e,
        }
    };
    assert!(stops >= 1, "the first look only stops");
    assert!(e.to_string().contains("chain broken at epoch 1"), "{e}");
    drop(r);
    db.close().unwrap();
}
