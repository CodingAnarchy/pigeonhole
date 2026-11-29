//! The change feed's model check (D310 PR 3a; rev 3 §5): seeded runs of single-shard and
//! cross-shard commits at every durability, rounds prepared for an external coordinator and
//! decided later (D329, ICR 0140; #2186), flushes, clean reopens and power losses, with a
//! durable and a visible subscriber that resume from tokens. Checked at every poll:
//!
//! - every delivered commit is one the run made, whole (every mutation of it, nothing else),
//!   at its seqno, in seqno order, once per delivery since the token it resumed from;
//! - nothing is skipped: every surviving commit between two deliveries, and at or below the
//!   frontier, was delivered (M1 at every frontier);
//! - a durable subscriber never delivers a commit a power loss then undoes, and resumes
//!   across every reopen and power loss without expiring (retention is never passed here);
//! - a visible one may expire after a power loss, and then starts over;
//! - an external round is delivered once, whole, at its decision's seqno if it committed, and
//!   never if it was aborted or is still in doubt; a round in doubt survives every reopen and
//!   power loss.
//!
//! The run is single-threaded (application-owned shards driven by hand), so a seed replays.
//!
//! A limit: on the simulator's clock the feed's background sync runs at the next kick (its
//! timer gives up on a clock that doesn't move, PR 2), so a commit is rarely visible,
//! written and still unsynced when the power goes. A durable subscriber following the
//! visible frontier by mistake isn't caught here; the engine's
//! `nothing_the_durable_frontier_passed_is_lost_to_a_power_loss` checks the frontier itself.
//! `PIGEONHOLE_SEED` and `PIGEONHOLE_SEEDS` pick the seeds (the sweep's `-f test=feed_model`).

mod common;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use pigeonhole_engine::{
    Commit, Engine, EngineOptions, EngineShard, FamilyOptions, FeedOptions, FeedReader, FeedSpec,
    FeedStart, Next, TableInfo, ValueRef, WriteBatch,
};
use pigeonhole_format::{Durability, Seqno, TableId};
use pigeonhole_io::ProcessId;
use pigeonhole_io::sim::{CrashKind, SimVfs};

const DB: &str = "/db/data.phdb";
/// The writer's process, and a reader process whose subscribers follow the writer's feed
/// through shared memory (D310 PR 4).
const WRITER: ProcessId = ProcessId {
    pid: 1,
    start_time: 1,
};
const READER: ProcessId = ProcessId {
    pid: 2,
    start_time: 1,
};

fn seeds() -> Vec<u64> {
    let n: u64 = std::env::var("PIGEONHOLE_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(4);
    let base: u64 = std::env::var("PIGEONHOLE_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    (base..base + n).collect()
}

/// A small deterministic generator (the run's own choices; the VFS has its own).
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn options(vfs: &Arc<SimVfs>, shards: usize) -> EngineOptions {
    let mut o = common::options(Arc::clone(vfs), shards, 16 << 20);
    let mut f = FeedOptions::default();
    // Far more than a run writes: nothing is ever recycled under a reader here.
    f.retention_bytes = 64 << 20;
    o.feed = Some(f);
    o
}

thread_local! {
    /// The run's VFS while deferred I/O is on (`PIGEONHOLE_DEFERRED_IO=1`): the shard loops
    /// below complete one deferred operation, chosen by the seed, per turn, as a device
    /// finishes I/O on its own. Syncs and rollovers then land between the feed's polls, and a
    /// power loss finds more in flight.
    static DEFERRED: std::cell::RefCell<Option<Arc<SimVfs>>> = const { std::cell::RefCell::new(None) };
}

/// Completes one deferred operation if deferred I/O is on; whether one completed.
fn complete_one() -> bool {
    DEFERRED.with(|d| d.borrow().as_ref().is_some_and(|v| v.complete_io()))
}

fn drive<F: Future + Unpin>(shards: &mut [EngineShard], mut pending: F) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..1_000_000 {
        for s in shards.iter_mut() {
            s.run_once(u64::MAX);
        }
        if let Poll::Ready(r) = Pin::new(&mut pending).poll(&mut cx) {
            return r;
        }
        complete_one();
    }
    panic!("never resolved");
}

fn settle(shards: &mut [EngineShard]) {
    for _ in 0..100_000 {
        let mut more = false;
        for s in shards.iter_mut() {
            more |= s.run_once(u64::MAX);
        }
        more |= complete_one();
        if !more {
            return;
        }
    }
    panic!("the shards never settled");
}

/// One commit the run made: its mutations as `(table, row)`, and its seqno once answered.
#[derive(Debug, Clone)]
struct Made {
    rows: Vec<(TableId, Vec<u8>)>,
    seqno: Seqno,
    durability: Durability,
}

/// A subscriber and what it was delivered since its token.
struct Sub {
    durable: bool,
    /// In the reader process (D310 PR 4), not the writer's.
    process: bool,
    /// Keeps no token: subscribes `FeedStart::Oldest` each time, after every reopen too
    /// (#1465: from the oldest earlier session still kept, its first single's seqno less one).
    oldest: bool,
    reader: Option<FeedReader>,
    token: Option<Vec<u8>>,
    /// (seqno, tag) delivered, in order.
    delivered: Vec<(Seqno, u32)>,
    /// The seqno its stream of deliveries is past (its start, or its token's).
    last: Seqno,
    /// The current reader's last `position()` (ICR 0114 amendment): it never goes back, and
    /// never passes a commit not yet delivered.
    position: Seqno,
    /// A read-ahead budget of a few records in place of the 64 MiB default (D320), so the
    /// cap passes records over, rewinds and doubles its budget in the run.
    cap: Option<u64>,
    /// A window round (`Run::window_rounds`) committed since this subscriber last had
    /// nothing more to read: it may expire once, as a gap of a session that didn't feed.
    gap_ok: bool,
    /// Its next subscription is from now though it is an `oldest` one: its last start from
    /// the oldest expired on a window round's commit, and another would again.
    now_once: bool,
}

struct Run {
    seed: u64,
    vfs: Arc<SimVfs>,
    shards_n: usize,
    tables: [Arc<TableInfo>; 2],
    db: Option<Arc<Engine>>,
    /// The reader process's engine (`Engine::open_reader`), while one runs.
    reader_db: Option<Arc<Engine>>,
    shards: Vec<EngineShard>,
    /// Every commit that survives (or may), by tag.
    made: BTreeMap<u32, Made>,
    subs: Vec<Sub>,
    /// The external rounds in doubt (#2186), by tag: prepared at `GroupSync` or `Sync`, so a
    /// power loss keeps them, and decided some commits later. One becomes a commit in `made`
    /// at its decision, or nothing if it's aborted.
    doubt: BTreeMap<u32, Made>,
    /// External rounds committed, aborted, and refused `Busy` at their prepare.
    external: [u32; 3],
    /// Rounds in doubt at a power loss inside fix A's window (a root commit's sidecar sync
    /// not landed): the lost Root entry leaves the session that logged their shares outside
    /// the feed's history, as one that didn't feed, so such a share is outside it too, and
    /// the round's commit expires a feed that holds it (the safe direction, as the window's
    /// own expiries are; #2192 keeps that rule).
    window_rounds: HashSet<u32>,
    /// Feeds expired by a window round's commit.
    window_round_expiries: u32,
    /// A window round committed in this run: from then on a start from the oldest can begin
    /// before that commit with its share outside the history, and expire on it each time
    /// (#2193's review), until retention passes it (never, here).
    window_committed: bool,
    /// Durable subscribers expired by a power loss inside fix A's window.
    window_expiries: u32,
    /// Commits a power loss undid.
    lost_total: u32,
}

fn tag_of(c: &Commit, seed: u64) -> u32 {
    let tags: HashSet<u32> = c
        .changes
        .iter()
        .map(|ch| {
            std::str::from_utf8(&ch.row)
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or_else(|| panic!("seed {seed}: a row the run never wrote: {c:?}"))
        })
        .collect();
    assert_eq!(
        tags.len(),
        1,
        "seed {seed}: a commit mixing two commits: {c:?}"
    );
    tags.into_iter().next().unwrap()
}

impl Run {
    fn db(&self) -> &Arc<Engine> {
        self.db.as_ref().expect("open")
    }

    fn open(&mut self) {
        let (db, shards) =
            Engine::open_application_owned(Path::new(DB), options(&self.vfs, self.shards_n))
                .unwrap_or_else(|e| panic!("seed {}: reopen: {e}", self.seed));
        self.db = Some(db);
        self.shards = shards;
        settle(&mut self.shards);
    }

    /// Opens the reader process's engine on the running writer.
    fn open_reader(&mut self) {
        self.vfs.enter_process(READER);
        let r = Engine::open_reader(Path::new(DB), options(&self.vfs, self.shards_n))
            .unwrap_or_else(|e| panic!("seed {}: reader open: {e}", self.seed));
        self.vfs.enter_process(WRITER);
        self.reader_db = Some(r);
    }

    /// Subscribes with `spec` in subscriber `i`'s process.
    fn feed_for(&self, i: usize, spec: FeedSpec) -> FeedReader {
        let process = self.subs[i].process;
        let db = if process {
            self.vfs.enter_process(READER);
            self.reader_db.as_ref().expect("a reader process")
        } else {
            self.db()
        };
        let r = db.feed(spec);
        self.vfs.enter_process(WRITER);
        r.unwrap_or_else(|e| panic!("seed {}: subscribe (process {process}): {e}", self.seed))
    }

    fn spec(&self, durable: bool, start: FeedStart) -> FeedSpec {
        FeedSpec {
            tables: self.tables.iter().map(|t| t.id).collect(),
            prefix: Vec::new(),
            durable,
            start,
        }
    }

    /// (Re)subscribes `i`: from its token if it has one, else from now.
    fn subscribe(&mut self, i: usize) {
        let now_once = std::mem::take(&mut self.subs[i].now_once);
        let start = match &self.subs[i].token {
            Some(t) => FeedStart::Token(t.clone()),
            None if self.subs[i].oldest && !now_once => FeedStart::Oldest,
            None => FeedStart::Now,
        };
        let spec = self.spec(self.subs[i].durable, start);
        let mut r = self.feed_for(i, spec);
        if let Some(cap) = self.subs[i].cap {
            r.set_read_ahead(cap);
        }
        let sub = &mut self.subs[i];
        if sub.token.is_none() {
            sub.last = r.delivered();
            sub.delivered.clear();
        } else {
            // Deliveries after the token come again (at least once, whole commits).
            let last = r.delivered();
            sub.delivered.retain(|&(s, _)| s <= last);
            sub.last = last;
        }
        sub.position = r.position().seqno;
        assert_eq!(
            sub.position,
            r.delivered(),
            "seed {}: before a poll, the start",
            self.seed
        );
        sub.reader = Some(r);
    }

    fn commit(&mut self, tag: u32, cross: bool, durability: Durability) {
        let pc = self.submit(tag, cross, durability);
        let info = drive(&mut self.shards, pc)
            .unwrap_or_else(|e| panic!("seed {}: commit {tag}: {e}", self.seed));
        self.made.get_mut(&tag).unwrap().seqno = info.seqno;
    }

    /// Submits commit `tag` and records it, with no seqno until it's answered.
    fn submit(
        &mut self,
        tag: u32,
        cross: bool,
        durability: Durability,
    ) -> pigeonhole_engine::PendingCommit {
        let mut wb = WriteBatch::new();
        let row = tag.to_string().into_bytes();
        let mut rows = Vec::new();
        let n = if cross { 2 } else { 1 };
        for t in &self.tables[(tag as usize) % (3 - n)..][..n] {
            wb.put(
                t.id,
                t.families[0].id,
                &row,
                b"q",
                None,
                ValueRef::Bytes(&row),
            )
            .unwrap();
            rows.push((t.id, row.clone()));
        }
        let pc = self.db().submit(wb, Some(durability)).unwrap();
        self.made.insert(
            tag,
            Made {
                rows,
                seqno: 0,
                durability,
            },
        );
        pc
    }

    /// The xid of external round `tag`.
    fn xid(tag: u32) -> Vec<u8> {
        format!("x{tag}").into_bytes()
    }

    /// Prepares external round `tag` (D329): one share, or one on each table's shard with the
    /// coordinator's side chosen by the tag. It stays in doubt until [`Run::decide`]. A
    /// prepare refused `Busy` (ICR 0140: what a plain commit would retry) made nothing.
    fn prepare(&mut self, tag: u32, cross: bool, durability: Durability) {
        let row = tag.to_string().into_bytes();
        let mut tables: Vec<&Arc<TableInfo>> = if cross {
            self.tables.iter().collect()
        } else {
            vec![&self.tables[(tag as usize) % 2]]
        };
        if tag % 2 == 1 {
            tables.reverse();
        }
        let mut txn = self.db().begin().unwrap();
        let mut rows = Vec::new();
        for t in tables {
            txn.batch()
                .put(
                    t.id,
                    t.families[0].id,
                    &row,
                    b"q",
                    None,
                    ValueRef::Bytes(&row),
                )
                .unwrap();
            rows.push((t.id, row.clone()));
        }
        let pc = txn.submit_prepare(&Self::xid(tag), durability).unwrap();
        match drive(&mut self.shards, pc) {
            Ok(_) => {
                self.doubt.insert(
                    tag,
                    Made {
                        rows,
                        seqno: 0,
                        durability,
                    },
                );
            }
            Err(pigeonhole_engine::Error::Busy) => self.external[2] += 1,
            Err(e) => panic!("seed {}: prepare {tag}: {e}", self.seed),
        }
    }

    /// Decides external round `tag`: a commit is a commit the run made from here on, at the
    /// decision's seqno; an abort leaves nothing.
    fn decide(&mut self, tag: u32, commit: bool) {
        let mut m = self.doubt.remove(&tag).expect("in doubt in the model");
        let pc = self
            .db()
            .submit_decide(&Self::xid(tag), commit)
            .unwrap()
            .unwrap_or_else(|| panic!("seed {}: round {tag} not in doubt", self.seed));
        let info = drive(&mut self.shards, pc)
            .unwrap_or_else(|e| panic!("seed {}: decide {tag}: {e}", self.seed));
        let window = self.window_rounds.remove(&tag);
        if commit {
            m.seqno = info.seqno;
            self.made.insert(tag, m);
            self.external[0] += 1;
            if window {
                self.window_committed = true;
                for sub in &mut self.subs {
                    sub.gap_ok = true;
                }
            }
        } else {
            self.external[1] += 1;
        }
    }

    /// The engine's rounds in doubt are the model's: after every open.
    fn check_in_doubt(&self) {
        let mut have: Vec<Vec<u8>> = self.db().in_doubt().into_iter().map(|(x, _)| x).collect();
        have.sort();
        let mut want: Vec<Vec<u8>> = self.doubt.keys().map(|&t| Self::xid(t)).collect();
        want.sort();
        assert_eq!(
            have, want,
            "seed {}: the rounds in doubt after an open",
            self.seed
        );
    }

    /// A burst of `None` and `Buffered` commits, a few shard turns (the visible subscriber
    /// reading meanwhile, with no settle, so nothing syncs them), then a power loss.
    fn burst_then_crash(&mut self, rng: &mut Rng, first_tag: u32) {
        let n = 1 + rng.below(6) as u32;
        let mut pending = Vec::new();
        for tag in first_tag..first_tag + n {
            let durability = if rng.below(2) == 0 {
                Durability::None
            } else {
                Durability::Buffered
            };
            let cross = self.shards_n > 1 && rng.below(3) == 0;
            pending.push((tag, Box::pin(self.submit(tag, cross, durability))));
        }
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..rng.below(24) {
            for s in self.shards.iter_mut() {
                s.run_once(u64::MAX);
            }
            for (tag, pc) in &mut pending {
                if let Poll::Ready(Ok(info)) = pc.as_mut().poll(&mut cx) {
                    self.made.get_mut(tag).unwrap().seqno = info.seqno;
                }
            }
        }
        // Both subscribers read what they can now, without the shards running (no settle,
        // so no sync): a durable one must take nothing a power loss can undo.
        let seed = self.seed;
        let vfs = Arc::clone(&self.vfs);
        for sub in &mut self.subs {
            let Some(r) = sub.reader.as_mut() else {
                continue;
            };
            if sub.process {
                vfs.enter_process(READER);
            }
            // A reader-process feed whose writer restarted since gets `SnapshotExpired` (its
            // next poll resubscribes): it reads nothing here.
            while let Ok(Next::Commit(c)) = r.try_next() {
                let tag = tag_of(c, seed);
                if let Some(m) = self.made.get_mut(&tag)
                    && m.seqno == 0
                {
                    m.seqno = c.seqno;
                }
                sub.delivered.push((c.seqno, tag));
            }
            vfs.enter_process(WRITER);
        }
        drop(pending);
        self.crash_and_reopen();
    }

    /// Polls every subscriber until it has nothing more, checking each delivery.
    fn poll(&mut self) {
        for i in 0..self.subs.len() {
            loop {
                settle(&mut self.shards);
                let seed = self.seed;
                let sub = &mut self.subs[i];
                let Some(r) = sub.reader.as_mut() else { break };
                if sub.process {
                    self.vfs.enter_process(READER);
                }
                // The position before this poll: every commit at or below it is covered.
                let before = r.position().seqno;
                assert!(
                    before >= sub.position,
                    "seed {seed}: the position went back from {} to {before}",
                    sub.position
                );
                sub.position = before;
                if sub.cap.is_some() {
                    // Its tracked bytes match a scan of what it keeps (D320).
                    r.read_ahead_bytes();
                }
                let next = r.try_next();
                self.vfs.enter_process(WRITER);
                let next = match next {
                    Ok(next) => next,
                    // A reader process's feed after its writer restarted: resubscribe from
                    // its own token on the new writer (D310 PR 4, M2).
                    Err(pigeonhole_engine::Error::SnapshotExpired) if sub.process => {
                        sub.token = (!sub.oldest).then(|| r.token());
                        sub.reader = None;
                        self.subscribe(i);
                        continue;
                    }
                    Err(e) => panic!("seed {seed}: try_next (process {}): {e}", sub.process),
                };
                let c = match next {
                    Next::Commit(c) => c.clone(),
                    Next::Pending => {
                        // M1 at this frontier: every surviving commit at or below it past
                        // the subscriber's start was delivered. The position too: it is
                        // the frontier of the read pass that found nothing (ICR 0114).
                        sub.gap_ok = false;
                        let frontier = r.frontier();
                        let position = r.position().seqno;
                        assert!(
                            position <= frontier,
                            "seed {seed}: position {position} past the frontier {frontier}"
                        );
                        for (tag, m) in &self.made {
                            if m.seqno != 0 && m.seqno > sub.last && m.seqno <= position {
                                assert!(
                                    sub.delivered.iter().any(|d| d.1 == *tag),
                                    "seed {seed}: commit {tag} (seqno {}) at or below the \
                                     position {position} never delivered",
                                    m.seqno
                                );
                            }
                        }
                        let got: HashSet<u32> = sub.delivered.iter().map(|d| d.1).collect();
                        for (tag, m) in &self.made {
                            if m.seqno != 0 && m.seqno > sub.last && m.seqno <= frontier {
                                assert!(
                                    got.contains(tag),
                                    "seed {seed}: commit {tag} (seqno {}) at or below the \
                                     frontier {frontier} never delivered (durable {})",
                                    m.seqno,
                                    sub.durable
                                );
                            }
                        }
                        break;
                    }
                    Next::Expired(e)
                        if (sub.gap_ok || (sub.oldest && self.window_committed))
                            && e.reason.contains("did not feed these tables") =>
                    {
                        sub.now_once = sub.oldest;
                        // A window round's commit: the feed starts over, from now (or from
                        // the oldest again).
                        sub.gap_ok = false;
                        sub.token = None;
                        sub.reader = None;
                        self.window_round_expiries += 1;
                        self.subscribe(i);
                        continue;
                    }
                    Next::Expired(e) => {
                        panic!(
                            "seed {seed}: expired without cause (durable {}, process {}, oldest \
                             {}): {e:?}",
                            sub.durable, sub.process, sub.oldest
                        )
                    }
                    Next::Catalog(e) => {
                        panic!("seed {seed}: a catalog event in a per-table feed: {e:?}")
                    }
                };
                let tag = tag_of(&c, seed);
                let m = self
                    .made
                    .get_mut(&tag)
                    .unwrap_or_else(|| panic!("seed {seed}: commit {tag} delivered, never made"));
                // A commit unanswered at a power loss is learned at its first delivery.
                if m.seqno == 0 {
                    m.seqno = c.seqno;
                }
                assert_eq!(
                    c.seqno, m.seqno,
                    "seed {seed}: commit {tag} at another seqno"
                );
                let mut rows: Vec<_> = c
                    .changes
                    .iter()
                    .map(|ch| (ch.table, ch.row.clone()))
                    .collect();
                rows.sort();
                let mut want = m.rows.clone();
                want.sort();
                assert_eq!(rows, want, "seed {seed}: commit {tag} not whole");
                let prev = sub.delivered.last().map_or(sub.last, |d| d.0);
                assert!(c.seqno > prev, "seed {seed}: {} after {prev}", c.seqno);
                // The position before this poll said every commit at or below it was
                // covered: this one is above it.
                assert!(
                    c.seqno > before,
                    "seed {seed}: commit {} delivered at or below the position {before}",
                    c.seqno
                );
                // Nothing surviving between the two was skipped.
                for (t, m) in &self.made {
                    assert!(
                        !(m.seqno != 0 && m.seqno > prev && m.seqno < c.seqno),
                        "seed {seed}: commit {t} (seqno {}, {:?}) skipped between {prev} and {} \
                         (durable {}, process {}, oldest {}, cap {:?}; delivered tail {:?}, last \
                         {})",
                        m.seqno,
                        m.durability,
                        c.seqno,
                        sub.durable,
                        sub.process,
                        sub.oldest,
                        sub.cap,
                        &sub.delivered[sub.delivered.len().saturating_sub(4)..],
                        sub.last
                    );
                }
                sub.delivered.push((c.seqno, tag));
            }
        }
    }

    fn take_tokens(&mut self) {
        for sub in &mut self.subs {
            if let Some(r) = &sub.reader
                && !sub.oldest
            {
                sub.token = Some(r.token());
            }
        }
    }

    fn close_and_reopen(&mut self) {
        self.poll();
        self.take_tokens();
        // The reader process lives on: its feeds find their attachment stale at their next
        // poll and resubscribe from their own tokens.
        for sub in &mut self.subs {
            if !sub.process {
                sub.reader = None;
            }
        }
        let db = self.db.take().unwrap();
        // A clean close: drive it with the shards.
        let shards = std::mem::take(&mut self.shards);
        close_app_owned(db, shards);
        self.open();
        self.check_in_doubt();
        for i in 0..self.subs.len() {
            if !self.subs[i].process {
                self.subscribe(i);
            }
        }
    }

    fn crash_and_reopen(&mut self) {
        // No poll first: polling settles the shards, and on the simulator's frozen clock that
        // runs the lazy flush and the background sync, which would leave nothing to lose.
        self.take_tokens();
        // What each durable subscriber delivered must survive.
        let durable_delivered: Vec<u32> = self
            .subs
            .iter()
            .filter(|s| s.durable)
            .flat_map(|s| s.delivered.iter().map(|d| d.1))
            .collect();
        for sub in &mut self.subs {
            sub.reader = None;
        }
        // A root commit whose sidecar sync hasn't landed: its Root entry may be lost with the
        // power, which expires every token (the window fix A leaves, the safe direction).
        let root_unsynced = self.db().feed_sidecar_sync_pending();
        if root_unsynced {
            self.window_rounds.extend(self.doubt.keys().copied());
        }
        // A power loss ends every process, the reader's too.
        self.reader_db = None;
        self.vfs.crash(CrashKind::Power);
        self.shards.clear();
        self.db = None;
        self.open();
        self.open_reader();
        self.check_in_doubt();
        // Which commits survived: a power loss may undo `None` and `Buffered` ones.
        let mut lost = Vec::new();
        for (tag, m) in &self.made {
            // All or nothing, a cross-shard commit included.
            let present: Vec<bool> = m
                .rows
                .iter()
                .map(|(t, row)| {
                    let table = self.tables.iter().find(|x| x.id == *t).unwrap();
                    self.db()
                        .get_latest(*t, table.families[0].id, row, b"q")
                        .unwrap()
                        .is_some()
                })
                .collect();
            assert!(
                present.iter().all(|&p| p == present[0]),
                "seed {}: commit {tag} partly survived: {present:?}",
                self.seed
            );
            let there = present[0];
            if !there {
                assert!(
                    matches!(m.durability, Durability::None | Durability::Buffered),
                    "seed {}: a {:?} commit {tag} lost",
                    self.seed,
                    m.durability
                );
                lost.push(*tag);
            }
        }
        self.lost_total += lost.len() as u32;
        // The reopen's own work commits a root before any token resumes: the replayed
        // memtables flushed (simp724's Q1 on #1316). The session's Root entries must chain
        // from its `opened_at`, so a durable token still continues below.
        let flush = self.db().submit_flush().unwrap();
        drive(&mut self.shards, flush).unwrap();
        for tag in &lost {
            assert!(
                !durable_delivered.contains(tag),
                "seed {}: the durable feed delivered commit {tag}, which a power loss undid",
                self.seed
            );
            self.made.remove(tag);
        }
        for i in 0..self.subs.len() {
            let durable = self.subs[i].durable;
            let Some(token) = self.subs[i].token.clone() else {
                self.subscribe(i);
                continue;
            };
            let mut r = self.feed_for(i, self.spec(durable, FeedStart::Token(token)));
            if self.subs[i].process {
                self.vfs.enter_process(READER);
            }
            let next = r.try_next();
            self.vfs.enter_process(WRITER);
            let expired = match next.unwrap() {
                Next::Expired(e) => Some(e.reason.clone()),
                _ => None,
            };
            drop(r);
            if let Some(reason) = expired {
                // A visible feed may have delivered what was lost; a durable one never
                // expires across a power loss (call 4: everything it delivered survived).
                assert!(
                    // Fix A's window: a lost Root entry breaks the session chain, which
                    // shows at the token ("another session wrote") or at the first record
                    // past it ("a session that did not feed these tables wrote").
                    // Or a window round's commit, not read before this power loss: its
                    // expiry comes at the resume.
                    !durable
                        || (root_unsynced
                            && (reason.contains("another session wrote")
                                || reason.contains("did not feed these tables")))
                        || (self.subs[i].gap_ok && reason.contains("did not feed these tables")),
                    "seed {}: the durable feed expired after a power loss: {reason} \
                     (a sidecar sync in flight: {root_unsynced})",
                    self.seed
                );
                self.window_expiries += u32::from(durable);
                self.subs[i].gap_ok = false;
                self.subs[i].token = None;
            } else if !durable && self.subs[i].delivered.iter().any(|d| lost.contains(&d.1)) {
                self.subs[i].token = None;
            }
            self.subscribe(i);
        }
    }
}

fn close_app_owned(db: Arc<Engine>, mut shards: Vec<EngineShard>) {
    let closer = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || db.close())
    };
    while !closer.is_finished() {
        for s in shards.iter_mut() {
            s.run_once(u64::MAX);
        }
        complete_one();
        std::thread::yield_now();
    }
    closer.join().unwrap().unwrap();
}

/// What one run met of the cases the model is for (each only printed before #2306).
#[derive(Debug, Default, Clone, Copy)]
struct Met {
    /// Commits a power loss undid.
    lost: u32,
    /// External rounds committed and aborted.
    external: [u32; 2],
    /// Durable subscribers expired by a power loss inside fix A's window.
    window_expiries: u32,
    /// Feeds expired by a window round's commit.
    window_round_expiries: u32,
}

impl Met {
    fn add(&mut self, m: Met) {
        self.lost += m.lost;
        self.external[0] += m.external[0];
        self.external[1] += m.external[1];
        self.window_expiries += m.window_expiries;
        self.window_round_expiries += m.window_round_expiries;
    }

    /// Whether every case this mode can meet was met. The two window cases need a power
    /// loss between a feed's polls, which only deferred I/O gives (0 of seeds 1 to 300
    /// without it; 183 and 168 of them with it).
    fn all(&self, deferred: bool) -> bool {
        self.lost > 0
            && self.external[0] > 0
            && self.external[1] > 0
            && (!deferred || (self.window_expiries > 0 && self.window_round_expiries > 0))
    }
}

fn run(seed: u64) -> Met {
    let vfs = SimVfs::new(seed);
    let deferred = std::env::var("PIGEONHOLE_DEFERRED_IO").is_ok_and(|v| v == "1");
    DEFERRED.with(|d| *d.borrow_mut() = deferred.then(|| Arc::clone(&vfs)));
    let mut rng = Rng(seed);
    let shards_n = 1 + rng.below(3) as usize;
    vfs.enter_process(WRITER);
    let deferred = std::env::var("PIGEONHOLE_DEFERRED_IO").is_ok_and(|v| v == "1");
    DEFERRED.with(|d| *d.borrow_mut() = deferred.then(|| Arc::clone(&vfs)));
    let tables = {
        let db = Engine::open(Path::new(DB), options(&vfs, shards_n)).unwrap();
        let f = || vec![("f".into(), FamilyOptions::default())];
        let a = db.create_table("a", &f()).unwrap();
        let b = db.create_table("b", &f()).unwrap();
        db.close().unwrap();
        [a, b]
    };
    // After the setup engine (threaded) closed: from here the run's own loops step the
    // device.
    if deferred {
        vfs.set_deferred_io(true);
    }
    let mut run = Run {
        seed,
        vfs,
        shards_n,
        tables,
        db: None,
        reader_db: None,
        shards: Vec::new(),
        made: BTreeMap::new(),
        doubt: BTreeMap::new(),
        external: [0; 3],
        window_rounds: HashSet::new(),
        window_round_expiries: 0,
        window_committed: false,
        // A durable and a visible subscriber in the writer, and the same in a reader process;
        // two that subscribe from the oldest each time (#1465): a durable one in the writer
        // and a visible one in the reader process; and two with a read-ahead of a few
        // records (D320): a durable one in the writer and a visible one in the reader process.
        subs: [
            (true, false, false, false),
            (false, false, false, false),
            (true, true, false, false),
            (false, true, false, false),
            (true, false, true, false),
            (false, true, true, false),
            (true, false, false, true),
            (false, true, false, true),
        ]
        .into_iter()
        .map(|(durable, process, oldest, capped)| Sub {
            durable,
            process,
            oldest,
            reader: None,
            token: None,
            delivered: Vec::new(),
            last: 0,
            position: 0,
            cap: capped.then(|| 200 + rng.below(1000)),
            gap_ok: false,
            now_once: false,
        })
        .collect(),
        window_expiries: 0,
        lost_total: 0,
    };
    run.open();
    run.open_reader();
    for i in 0..run.subs.len() {
        run.subscribe(i);
    }
    let levels = [
        Durability::None,
        Durability::Buffered,
        Durability::GroupSync,
        Durability::Sync,
    ];
    let mut reopens = HashMap::new();
    let mut xrng = Rng(seed ^ 0x2186_2186_2186_2186);
    for tag in 0..240u32 {
        let durability = levels[rng.below(4) as usize];
        let cross = run.shards_n > 1 && rng.below(3) == 0;
        run.commit(tag, cross, durability);
        // External rounds (#2186), from their own generator so the run's other choices are
        // what they were: about one prepare every four commits, each decided a few commits
        // later (three in four commit), so a few are in doubt across most reopens.
        if xrng.below(4) == 0 {
            let durability = levels[2 + xrng.below(2) as usize];
            let cross = run.shards_n > 1 && xrng.below(3) != 0;
            run.prepare(100_000 + tag, cross, durability);
        }
        if !run.doubt.is_empty() && xrng.below(4) == 0 {
            let n = xrng.below(run.doubt.len() as u64) as usize;
            let round = *run.doubt.keys().nth(n).unwrap();
            run.decide(round, xrng.below(4) != 0);
        }
        match rng.below(40) {
            0..=7 => run.poll(),
            8 => {
                let flush = run.db().submit_flush().unwrap();
                drive(&mut run.shards, flush).unwrap();
            }
            9 => {
                // Resume one subscriber from a token taken now, in this session.
                run.poll();
                let i = rng.below(run.subs.len() as u64) as usize;
                // A subscriber without tokens subscribes from the oldest again instead.
                run.subs[i].token = match run.subs[i].oldest {
                    true => None,
                    false => run.subs[i].reader.as_ref().map(|r| r.token()),
                };
                run.subs[i].reader = None;
                run.subscribe(i);
            }
            10 => {
                eprintln!("seed {seed}: clean reopen at commit {tag}");
                *reopens.entry("clean").or_insert(0) += 1;
                run.close_and_reopen();
            }
            11 => {
                eprintln!("seed {seed}: power loss at commit {tag}");
                *reopens.entry("power").or_insert(0) += 1;
                run.crash_and_reopen();
            }
            12 | 13 => {
                eprintln!("seed {seed}: a burst, then a power loss, at commit {tag}");
                *reopens.entry("burst+power").or_insert(0) += 1;
                run.burst_then_crash(&mut rng, 10_000 + tag * 8);
            }
            _ => {}
        }
    }
    // The rounds still in doubt commit, all but the last, which is aborted.
    let left: Vec<u32> = run.doubt.keys().copied().collect();
    for (i, round) in left.iter().enumerate() {
        run.decide(*round, i + 1 < left.len());
    }
    // Read now: a feed a window round's commit expires starts over before the last commit.
    run.poll();
    // Everything synced, then every surviving commit is delivered to both.
    let flush = run.db().submit_flush().unwrap();
    drive(&mut run.shards, flush).unwrap();
    let mut wb = WriteBatch::new();
    let t = &run.tables[0];
    wb.put(
        t.id,
        t.families[0].id,
        b"999999",
        b"q",
        None,
        ValueRef::Bytes(b"x"),
    )
    .unwrap();
    let pc = run.db().submit(wb, Some(Durability::Sync)).unwrap();
    let last = drive(&mut run.shards, pc).unwrap();
    run.made.insert(
        999_999,
        Made {
            rows: vec![(t.id, b"999999".to_vec())],
            seqno: last.seqno,
            durability: Durability::Sync,
        },
    );
    run.poll();
    for sub in &run.subs {
        assert_eq!(
            sub.delivered.last().map(|d| d.0),
            Some(last.seqno),
            "seed {seed}: the last commit not delivered (durable {}, process {})",
            sub.durable,
            sub.process
        );
    }
    eprintln!(
        "seed {seed}: {} shards, {} commits kept, {} lost, reopens {reopens:?}, window \
         expiries {}, external rounds committed, aborted and refused {:?}, feeds expired by \
         a window round's commit {}",
        run.shards_n,
        run.made.len(),
        run.lost_total,
        run.window_expiries,
        run.external,
        run.window_round_expiries
    );
    let db = run.db.take().unwrap();
    for sub in &mut run.subs {
        sub.reader = None;
    }
    run.vfs.enter_process(READER);
    if let Some(r) = run.reader_db.take() {
        r.close().unwrap();
    }
    run.vfs.enter_process(WRITER);
    close_app_owned(db, std::mem::take(&mut run.shards));
    Met {
        lost: run.lost_total,
        external: [run.external[0], run.external[1]],
        window_expiries: run.window_expiries,
        window_round_expiries: run.window_round_expiries,
    }
}

#[test]
fn the_feed_matches_the_model() {
    let deferred = std::env::var("PIGEONHOLE_DEFERRED_IO").is_ok_and(|v| v == "1");
    let seeds = seeds();
    let mut met = Met::default();
    for &seed in &seeds {
        met.add(run(seed));
    }
    // The cases the model is for were only printed (#2306). Some are rare per seed (a run
    // loses no commit on about half the seeds without deferred I/O), so when the seeds asked
    // for don't meet them all, more are run until they do: the test checks them whatever
    // seeds it was given.
    let mut extra = Vec::new();
    for seed in (1..=32).filter(|s| !seeds.contains(s)) {
        if met.all(deferred) {
            break;
        }
        met.add(run(seed));
        extra.push(seed);
    }
    // The seeds that ran, to reproduce a failure: those asked for, then the extra ones.
    let ran = format!("seeds {seeds:?}, then {extra:?} (deferred I/O: {deferred}): {met:?}");
    assert!(met.lost > 0, "no power loss undid a commit: {ran}");
    assert!(
        met.external[0] > 0 && met.external[1] > 0,
        "external rounds weren't both committed and aborted: {ran}"
    );
    if deferred {
        assert!(
            met.window_expiries > 0,
            "no durable feed expired by a power loss inside the window: {ran}"
        );
        assert!(
            met.window_round_expiries > 0,
            "no feed expired by a window round's commit: {ran}"
        );
    }
}
