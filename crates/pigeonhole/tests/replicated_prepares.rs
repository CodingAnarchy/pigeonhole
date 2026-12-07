//! D335 PR 4a, D338 (ICR 0149): a primary's feed delivers external prepares and aborts to a
//! replica's follower; the replica keeps each prepared share as an inert row until its
//! decided commit or its abort, and a promote turns the rows still there into real external
//! PREPAREs, in doubt on the promoted copy.
#![cfg(feature = "__unstable-replicated-prepares")]

use std::sync::Arc;
use std::time::Duration;

use pigeonhole::replication::ReplicatedEvent;
use pigeonhole::{Durability, Family, Feed, FeedRetention, Options, Pigeonhole};
use pigeonhole_io::sim::SimVfs;

fn options(vfs: &Arc<SimVfs>) -> Options {
    Options::default()
        .vfs(Arc::clone(vfs) as _)
        .shards(2)
        .memtable_budget(4 << 20)
        .change_feed(FeedRetention::bytes(16 << 20))
}

/// A primary with table `t` (family `f`) and a replica that applied it, with a feed that
/// includes prepares.
struct Pair {
    primary: Pigeonhole,
    replica: Pigeonhole,
    feed: Feed,
}

fn pair(seed: u64) -> (Pair, Arc<SimVfs>) {
    let (pv, rv) = (SimVfs::new(seed), SimVfs::new(seed + 1));
    let primary = Pigeonhole::open("/p/data.phdb", options(&pv)).unwrap();
    let mut feed = primary.feed().open().unwrap();
    feed.include_prepares().unwrap();
    let replica = Pigeonhole::open("/r/data.phdb", options(&rv)).unwrap();
    primary
        .table("t")
        .unwrap()
        .family("f", Family::default())
        .create()
        .unwrap();
    let mut p = Pair {
        primary,
        replica,
        feed,
    };
    p.sync();
    (p, rv)
}

impl Pair {
    /// Everything the feed has now, through the wire encoding, applied in one run between
    /// catalog changes.
    fn sync(&mut self) -> Vec<ReplicatedEvent> {
        let events = self.delivered();
        apply(&self.replica, &events);
        events
    }

    /// Everything the feed has now, through the wire encoding, not applied.
    fn delivered(&mut self) -> Vec<ReplicatedEvent> {
        let mut events = Vec::new();
        while self
            .feed
            .next_event(Duration::from_millis(200))
            .unwrap()
            .is_some()
        {
            let event = self.feed.replicated().expect("an event was delivered");
            let decoded = ReplicatedEvent::decode(&event.encode()).unwrap();
            assert_eq!(decoded, event);
            events.push(decoded);
        }
        events
    }

    /// Prepares `xid` on the primary: a write on each of rows `a` and `z` (two shards), and
    /// a read of `m`.
    fn prepare(&self, xid: &[u8]) {
        let t = self.primary.table("t").unwrap().open().unwrap();
        let mut txn = self.primary.transaction().unwrap();
        let _ = txn.get(&t, b"m", "f", b"q").unwrap();
        for row in [&b"a"[..], b"z"] {
            txn.put(&t, row, "f", b"q", xid);
        }
        txn.prepare(xid, Durability::GroupSync).unwrap();
    }

    fn put(&self, row: &[u8]) {
        let t = self.primary.table("t").unwrap().open().unwrap();
        let mut txn = self.primary.transaction().unwrap();
        txn.put(&t, row, "f", b"q", b"v");
        txn.commit().unwrap();
    }
}

/// Applies `events` in runs between catalog changes.
fn apply(replica: &Pigeonhole, events: &[ReplicatedEvent]) {
    for chunk in events.chunk_by(|a, b| !a.is_catalog() && !b.is_catalog()) {
        if chunk[0].is_catalog() {
            for c in chunk {
                replica.apply_catalog(c, c.token()).unwrap();
            }
            continue;
        }
        replica
            .apply_replicated(chunk, chunk.last().unwrap().token())
            .unwrap();
    }
}

fn get(db: &Pigeonhole, row: &[u8]) -> Option<Vec<u8>> {
    let t = db.table("t").unwrap().open().unwrap();
    t.get(row, "f", b"q").unwrap().map(|c| c.value().to_vec())
}

fn in_doubt(db: &Pigeonhole) -> Vec<Vec<u8>> {
    db.in_doubt().into_iter().map(|(x, _)| x).collect()
}

/// A share prepared on the primary is delivered as one `Prepared` (every participant's
/// share), applied as an inert row, and after a promote is in doubt on the copy: a decide
/// commits its writes there, as on the primary.
#[test]
fn a_prepared_share_reaches_a_replica_and_is_in_doubt_once_promoted() {
    let (mut p, _rv) = pair(11);
    p.prepare(b"x1");
    let events = p.sync();
    let prepared: Vec<_> = events
        .iter()
        .filter_map(ReplicatedEvent::prepared)
        .collect();
    assert_eq!(prepared.len(), 1, "{events:?}");
    assert_eq!(prepared[0].xid(), b"x1");
    assert_eq!(get(&p.replica, b"a"), None, "inert: not applied");
    assert!(
        in_doubt(&p.replica).is_empty(),
        "no in-doubt state on a replica"
    );
    p.replica.promote().unwrap();
    assert_eq!(in_doubt(&p.replica), [b"x1".to_vec()]);
    assert_eq!(get(&p.replica, b"a"), None, "in doubt: not visible");
    assert!(p.replica.decide(b"x1", true).unwrap().is_some());
    assert_eq!(get(&p.replica, b"a").as_deref(), Some(&b"x1"[..]));
    assert_eq!(get(&p.replica, b"z").as_deref(), Some(&b"x1"[..]));
}

/// The xids and seqnos of what `db` holds and resolved, and its applied seqno.
fn holdings(db: &Pigeonhole) -> pigeonhole::replication::ReplicaHoldings {
    db.replica_holdings().unwrap().expect("a replica")
}

/// D335 PR 4b (simp724's I3 finding on #2375): a replica's position, its held prepares and
/// its resolved ones come from one snapshot, so an apply between the reads shows in none.
/// Read apart, the decided commit's apply could drop the share from the held list while
/// the position still read below its commit, and a failover's union would miss it.
#[test]
fn a_replicas_position_and_held_prepares_agree_across_an_apply() {
    let (mut p, _rv) = pair(53);
    p.prepare(b"x9");
    p.sync();
    let before = holdings(&p.replica);
    assert_eq!(before.held.len(), 1);
    assert_eq!(before.held[0].0, b"x9");
    assert!(before.resolved.is_empty());
    p.primary.decide(b"x9", true).unwrap().unwrap();
    let decided = p.delivered();
    assert!(!decided.is_empty());
    let replica = p.replica.clone();
    pigeonhole_engine::during_next_replica_holdings(move || apply(&replica, &decided));
    assert_eq!(
        holdings(&p.replica),
        before,
        "the apply inside the read shows in none of it"
    );
    let after = holdings(&p.replica);
    assert!(after.applied > before.applied, "{after:?} {before:?}");
    assert!(after.held.is_empty(), "{after:?}");
    assert_eq!(after.resolved, [(b"x9".to_vec(), after.applied)]);
    assert_eq!(get(&p.replica, b"a").as_deref(), Some(&b"x9"[..]));
}

/// D335 PR 4b (#2375): a held prepare carries the seqno its prepare reserved, which is where
/// its decided commit lands; the resolved row's position is at or past it, for a commit and
/// for an abort (delivered later, at its own seqno). The failover's rule rests on that:
/// `applied_at >= s_X`, and a stream's position never goes backwards.
#[test]
fn a_resolved_shares_position_is_at_or_past_its_reserved_seqno() {
    let (mut p, _rv) = pair(59);
    for (xid, commit) in [(&b"c1"[..], true), (b"a1", false)] {
        p.prepare(xid);
        let reserved = p
            .primary
            .in_doubt_seqnos()
            .into_iter()
            .find(|(x, _)| x == xid)
            .expect("in doubt")
            .1;
        // A commit after it passes over its seqno while it's in doubt.
        p.put(b"later");
        let events = p.sync();
        let prepared = events
            .iter()
            .filter_map(ReplicatedEvent::prepared)
            .find(|s| s.xid() == xid)
            .expect("delivered");
        assert_eq!(prepared.seqno(), reserved, "{xid:?}");
        let held = holdings(&p.replica);
        assert!(held.held.contains(&(xid.to_vec(), reserved)), "{held:?}");
        assert!(
            held.applied > reserved,
            "the feed passed over {reserved}: {held:?}"
        );
        let before = held.applied;
        p.primary.decide(xid, commit).unwrap().unwrap();
        p.sync();
        let after = holdings(&p.replica);
        let at = after
            .resolved
            .iter()
            .find(|(x, _)| x == xid)
            .expect("resolved")
            .1;
        assert!(at >= reserved, "{xid:?}: {at} < {reserved}");
        assert!(
            at >= before,
            "{xid:?}: the position went backwards: {at} < {before}"
        );
        assert!(after.held.iter().all(|(x, _)| x != xid), "{after:?}");
    }
}

/// D335 PR 4b (#2375): the oldest resolved rows go past the cap, in applied-position order,
/// and the completeness floor rises to one past the highest swept, in the same commit.
#[test]
fn resolved_rows_past_the_cap_are_swept_oldest_first_and_raise_the_floor() {
    let (mut p, _rv) = pair(61);
    // Room for two rows of a 2-byte xid (50 bytes each).
    p.replica
        .keep_resolved_prepares(Duration::from_secs(3600), 100);
    let mut at = Vec::new();
    for xid in [&b"r1"[..], b"r2", b"r3"] {
        p.prepare(xid);
        p.sync();
        p.primary.decide(xid, true).unwrap().unwrap();
        p.sync();
        let h = holdings(&p.replica);
        at.push(h.resolved.iter().find(|(x, _)| x == xid).unwrap().1);
    }
    let h = holdings(&p.replica);
    let kept: Vec<_> = h.resolved.iter().map(|(x, _)| x.clone()).collect();
    assert_eq!(kept, [b"r2".to_vec(), b"r3".to_vec()], "{h:?}");
    assert_eq!(h.complete_above, at[0] + 1, "{h:?}");
    assert!(at[0] < at[1] && at[1] < at[2], "{at:?}");
}

/// D335 PR 4b (simp724's and cli692's finding on #2375): a copy bootstrapped at T got every
/// outcome at or below T in its copy, with no resolved row, so its resolved list is complete
/// only above T. A share reserved below T that another copy still holds is then unknown to a
/// failover (it blocks), never one this copy provably lacks (which 4b-2 would transfer, and
/// commit twice).
#[test]
fn a_bootstrapped_copys_resolved_list_is_complete_only_above_its_snapshot() {
    let (mut p, _rv) = pair(67);
    p.prepare(b"xb");
    p.sync();
    let reserved = holdings(&p.replica).held[0].1;
    p.primary.decide(b"xb", true).unwrap().unwrap();
    p.sync();
    // A second copy, bootstrapped from the primary's position now, past the decide.
    let token = p.feed.token();
    let at = pigeonhole_engine::all_tables_token_position(token.as_bytes())
        .unwrap()
        .1;
    let bv = SimVfs::new(68);
    let b = Pigeonhole::open("/b/data.phdb", options(&bv)).unwrap();
    b.begin_replication(&token).unwrap();
    let h = holdings(&b);
    assert_eq!(h.complete_above, at + 1, "{h:?}");
    assert!(h.held.is_empty() && h.resolved.is_empty(), "{h:?}");
    assert!(
        reserved < h.complete_above,
        "the share's reserved seqno {reserved} is below the floor: unknown, not lacking"
    );
}

/// D335 PR 4b-2 (ICR 0149's amendment): a replica that never got a share takes it from another
/// replica's holdings, durably, and its promote makes it a share in doubt like its own: the
/// decide commits its writes there. A share whose bodies name another xid is refused, and
/// nothing is written.
#[test]
fn a_transferred_prepare_is_in_doubt_once_promoted_and_decides() {
    // A primary with two replicas: `a` (the pair's) gets every event; `b` everything but the
    // share's prepare. Both feeds start before the table is made, so both get its schema.
    let (pv, av, bv) = (SimVfs::new(71), SimVfs::new(72), SimVfs::new(73));
    let primary = Pigeonhole::open("/p/data.phdb", options(&pv)).unwrap();
    let mut feed_a = primary.feed().open().unwrap();
    feed_a.include_prepares().unwrap();
    let mut feed = primary.feed().open().unwrap();
    feed.include_prepares().unwrap();
    primary
        .table("t")
        .unwrap()
        .family("f", Family::default())
        .create()
        .unwrap();
    let mut p = Pair {
        primary,
        replica: Pigeonhole::open("/r/data.phdb", options(&av)).unwrap(),
        feed: feed_a,
    };
    let b = Pigeonhole::open("/b/data.phdb", options(&bv)).unwrap();
    p.prepare(b"xt");
    p.put(b"after");
    p.sync();
    let mut events = Vec::new();
    while feed
        .next_event(Duration::from_millis(200))
        .unwrap()
        .is_some()
    {
        let e = feed.replicated().unwrap();
        if e.prepared().is_none() {
            events.push(e);
        }
    }
    apply(&b, &events);
    assert!(holdings(&b).held.is_empty());
    let a = holdings(&p.replica);
    assert_eq!(a.held.len(), 1);
    let (xid, seqno) = a.held[0].clone();
    let shares = a.held_shares[0].clone();
    // Another xid's bodies under this one's name: refused, nothing written.
    assert!(
        b.hold_transferred_prepares(&[(b"other".to_vec(), seqno, shares.clone())])
            .is_err()
    );
    assert!(holdings(&b).held.is_empty());
    // The same xid twice in one call: refused, nothing written (cli692's nit on #2387).
    let twice = (xid.clone(), seqno, shares.clone());
    assert!(
        b.hold_transferred_prepares(&[twice.clone(), twice])
            .is_err()
    );
    assert!(holdings(&b).held.is_empty());
    b.hold_transferred_prepares(&[(xid.clone(), seqno, shares)])
        .unwrap();
    assert_eq!(holdings(&b).held, [(xid.clone(), seqno)]);
    // Held twice is refused.
    let again = holdings(&b).held_shares[0].clone();
    assert!(
        b.hold_transferred_prepares(&[(xid.clone(), seqno, again)])
            .is_err()
    );
    b.promote().unwrap();
    assert_eq!(in_doubt(&b), std::slice::from_ref(&xid));
    assert_eq!(get(&b, b"a"), None, "in doubt: not visible");
    assert!(b.decide(&xid, true).unwrap().is_some());
    assert_eq!(get(&b, b"a").as_deref(), Some(&b"xt"[..]));
    assert_eq!(get(&b, b"after").as_deref(), Some(&b"v"[..]));
}

/// simp724's blocker on #2387: the promoter's survey saw a copy hold X, and before the stamp
/// the promoted copy applied X's decided commit from what it had buffered. Its inert row is
/// gone and its resolved row is there, so holding X again would have the promote convert it
/// and the coordinator commit it twice. The hold rechecks I3 on one snapshot and refuses
/// the whole call. Once that resolved row is swept, X is below the copy's floor, where it
/// can't tell whether it applied X: refused as well.
#[test]
fn a_transfer_of_a_share_whose_outcome_the_copy_applied_since_is_refused() {
    let (mut p, _rv) = pair(97);
    // Room for one resolved row of a 2-byte xid (50 bytes).
    p.replica
        .keep_resolved_prepares(Duration::from_secs(3600), 50);
    p.prepare(b"xr");
    p.sync();
    // The survey's answer: held, with its shares.
    let survey = holdings(&p.replica);
    let (xid, seqno) = survey.held[0].clone();
    let shares = survey.held_shares[0].clone();
    // The decided commit reaches the copy after the survey.
    p.primary.decide(&xid, true).unwrap().unwrap();
    p.sync();
    let now = holdings(&p.replica);
    assert!(now.held.is_empty());
    assert!(now.resolved.iter().any(|(x, _)| *x == xid), "{now:?}");
    let e = p
        .replica
        .hold_transferred_prepares(&[(xid.clone(), seqno, shares.clone())])
        .unwrap_err();
    assert!(e.to_string().contains("already applied"), "{e}");
    // Two more outcomes sweep X's row: X is now below the floor.
    for other in [&b"y1"[..], b"y2"] {
        p.prepare(other);
        p.sync();
        p.primary.decide(other, true).unwrap().unwrap();
        p.sync();
    }
    let now = holdings(&p.replica);
    assert!(!now.resolved.iter().any(|(x, _)| *x == xid), "{now:?}");
    assert!(seqno < now.complete_above, "{seqno} {now:?}");
    let e = p
        .replica
        .hold_transferred_prepares(&[(xid.clone(), seqno, shares)])
        .unwrap_err();
    assert!(e.to_string().contains("below"), "{e}");
    // Nothing was written: the promote converts nothing, so X can't commit again over the
    // later writes to its rows (y2's is the last).
    p.replica.promote().unwrap();
    assert!(in_doubt(&p.replica).is_empty());
    assert_eq!(get(&p.replica, b"a").as_deref(), Some(&b"y2"[..]));
}

/// A share decided on the primary: its commit deletes the inert row in the same commit, so
/// a promote finds nothing to convert and the writes are there once.
#[test]
fn a_decided_share_leaves_no_row_to_convert() {
    let (mut p, _rv) = pair(13);
    p.prepare(b"x2");
    p.sync();
    p.primary.decide(b"x2", true).unwrap().unwrap();
    p.sync();
    assert_eq!(get(&p.replica, b"a").as_deref(), Some(&b"x2"[..]));
    p.replica.promote().unwrap();
    assert!(in_doubt(&p.replica).is_empty());
    assert_eq!(get(&p.replica, b"z").as_deref(), Some(&b"x2"[..]));
}

/// A share aborted on the primary: an `Aborted` at the abort's seqno deletes the row, and
/// the replica's applied position passes the abort.
#[test]
fn an_aborted_share_is_delivered_and_leaves_no_row() {
    let (mut p, _rv) = pair(17);
    p.prepare(b"x3");
    p.sync();
    p.primary.decide(b"x3", false).unwrap().unwrap();
    let events = p.sync();
    let aborted: Vec<_> = events.iter().filter_map(ReplicatedEvent::aborted).collect();
    assert_eq!(aborted.len(), 1, "{events:?}");
    assert_eq!(aborted[0].xid(), b"x3");
    assert_eq!(p.replica.replicated_token().unwrap(), Some(p.feed.token()));
    p.replica.promote().unwrap();
    assert!(in_doubt(&p.replica).is_empty());
    assert_eq!(get(&p.replica, b"a"), None);
}

/// simp724's boundary (M2): a feed resumed from a token taken while a share was in doubt
/// delivers its `Prepared` again before the share's own decided commit, when that commit is
/// the first thing past the token, or its abort: a copy following the resumed feed is left
/// with no row either way.
#[test]
fn a_resumed_feed_delivers_a_share_in_doubt_at_its_token_before_its_decision() {
    for commit in [true, false] {
        let (mut p, _rv) = pair(if commit { 19 } else { 23 });
        p.prepare(b"x4");
        p.sync();
        let token = p.feed.token();
        p.primary.decide(b"x4", commit).unwrap().unwrap();
        // A fresh copy of what the replica applied to the token, following a resumed feed.
        let mut resumed = p.primary.feed().resume(&token).open().unwrap();
        resumed.include_prepares().unwrap();
        let mut events = Vec::new();
        while resumed
            .next_event(Duration::from_millis(200))
            .unwrap()
            .is_some()
        {
            events.push(resumed.replicated().unwrap());
        }
        let kinds: Vec<&str> = events
            .iter()
            .map(|e| {
                if e.prepared().is_some() {
                    "prepared"
                } else if e.aborted().is_some() {
                    "aborted"
                } else if e.xid().is_some() {
                    "share"
                } else {
                    "other"
                }
            })
            .collect();
        let end = if commit { "share" } else { "aborted" };
        assert_eq!(kinds, ["prepared", end], "commit {commit}: {events:?}");
        apply(&p.replica, &events);
        p.replica.promote().unwrap();
        assert!(in_doubt(&p.replica).is_empty(), "commit {commit}");
    }
}

/// A share decided before a feed's token is never delivered on a resume from it: its row
/// would outlive its decision.
#[test]
fn a_share_decided_before_a_token_is_not_delivered_from_it() {
    let (mut p, _rv) = pair(29);
    // y5, still in doubt at the token, holds the resume's re-read back to before x5's
    // records: they are read again, and x5's Decision with them.
    let t = p.primary.table("t").unwrap().open().unwrap();
    let mut txn = p.primary.transaction().unwrap();
    // On both shards (`b` beside `a`, `y` beside `z`): it pins both streams' re-read start
    // before the x5 records (simp724: the start is per stream).
    txn.put(&t, b"b", "f", b"q", b"y5");
    txn.put(&t, b"y", "f", b"q", b"y5");
    txn.prepare(b"y5", Durability::GroupSync).unwrap();
    drop(t);
    // Several shares decided before the token, so some have their coordinator (and
    // Decision) on the stream the resume reads first: their other participant's record is
    // then read after the Decision, and must be passed over too.
    // The coordinator is the shard of a share's first row (simp724): both row orders, so
    // some x5 shares have their Decision on the stream the resume reads first, and their
    // other part is read after it.
    for i in 0..8u8 {
        let xid = [b'x', b'5', b'0' + i];
        let t = p.primary.table("t").unwrap().open().unwrap();
        let mut txn = p.primary.transaction().unwrap();
        let rows: [&[u8]; 2] = if i % 2 == 0 {
            [b"a", b"z"]
        } else {
            [b"z", b"a"]
        };
        for row in rows {
            txn.put(&t, row, "f", b"q", &xid);
        }
        txn.prepare(&xid, Durability::GroupSync).unwrap();
        drop(t);
        p.primary.decide(&xid, true).unwrap().unwrap();
    }
    p.put(b"after");
    p.sync();
    let token = p.feed.token();
    p.put(b"later");
    let mut resumed = p.primary.feed().resume(&token).open().unwrap();
    resumed.include_prepares().unwrap();
    let mut prepared = Vec::new();
    while let Some(_e) = resumed.next_event(Duration::from_millis(200)).unwrap() {
        let r = resumed.replicated().unwrap();
        assert!(r.aborted().is_none(), "{r:?}");
        if let Some(p) = r.prepared() {
            prepared.push(p.xid().to_vec());
        }
    }
    assert_eq!(
        prepared,
        [b"y5".to_vec()],
        "the x5 shares were decided before the token"
    );
    // Nothing of the x5 shares is left behind half read (simp724 on #2337).
    assert_eq!(resumed.prepare_parts_pending(), 0);
}

/// `include_prepares` is refused once the feed has delivered anything: a share already held
/// would never be queued.
#[test]
fn include_prepares_is_refused_after_the_feed_was_read() {
    let (p, _rv) = pair(31);
    let mut feed = p.primary.feed().open().unwrap();
    p.put(b"r");
    assert!(feed.next_event(Duration::from_secs(2)).unwrap().is_some());
    assert!(feed.include_prepares().is_err());
}

/// D338's crash points (the coordinator's three): a promote stopped after its `promoting`
/// row, after one of two shares' conversion, or after the rows' deletes, then the replica
/// reopened. Each reopens to a fully promoted file (no replica state, writes allowed), with
/// both shares in doubt exactly once, and decides them as on the primary.
#[test]
fn a_promote_stopped_at_any_step_finishes_at_the_next_open() {
    use pigeonhole_engine::{PromoteStop, stop_next_promote};
    for (i, at) in [
        PromoteStop::AfterMark,
        PromoteStop::AfterFirstConversion,
        PromoteStop::BeforeDrop,
    ]
    .into_iter()
    .enumerate()
    {
        let (mut p, rv) = pair(41 + 2 * i as u64);
        p.prepare(b"y1");
        let t = p.primary.table("t").unwrap().open().unwrap();
        let mut txn = p.primary.transaction().unwrap();
        txn.put(&t, b"k", "f", b"q", b"y2");
        txn.prepare(b"y2", Durability::GroupSync).unwrap();
        drop(t);
        p.sync();
        stop_next_promote(at);
        let e = p.replica.promote().unwrap_err();
        assert!(e.to_string().contains("injected"), "{at:?}: {e}");
        // Stopped: applies and decides are refused until the promote finishes.
        assert!(p.replica.decide(b"y1", true).is_err(), "{at:?}");
        drop(p.replica);
        let replica = Pigeonhole::open("/r/data.phdb", options(&rv)).unwrap();
        assert_eq!(
            replica.replicated_token().unwrap(),
            None,
            "{at:?}: promoted"
        );
        assert_eq!(replica.info().unwrap().features.ro_compat & 1, 0, "{at:?}");
        let mut doubt = in_doubt(&replica);
        doubt.sort();
        assert_eq!(doubt, [b"y1".to_vec(), b"y2".to_vec()], "{at:?}");
        assert!(replica.decide(b"y1", true).unwrap().is_some(), "{at:?}");
        assert!(replica.decide(b"y2", false).unwrap().is_some(), "{at:?}");
        assert_eq!(get(&replica, b"a").as_deref(), Some(&b"y1"[..]), "{at:?}");
        assert_eq!(get(&replica, b"k"), None, "{at:?}");
    }
}

/// perf2's case: a share whose one participant only read (its batch empty) converts with its
/// reads held, and decides.
#[test]
fn a_share_that_only_read_on_one_shard_converts() {
    let (mut p, _rv) = pair(53);
    let t = p.primary.table("t").unwrap().open().unwrap();
    let mut txn = p.primary.transaction().unwrap();
    // Rows `a` and `z` sit on different shards (as `prepare` relies on): read one, write the
    // other.
    let _ = txn.get(&t, b"a", "f", b"q").unwrap();
    txn.put(&t, b"z", "f", b"q", b"r1");
    txn.prepare(b"r1", Durability::GroupSync).unwrap();
    drop(t);
    p.sync();
    p.replica.promote().unwrap();
    assert_eq!(in_doubt(&p.replica), [b"r1".to_vec()]);
    assert!(p.replica.decide(b"r1", true).unwrap().is_some());
    assert_eq!(get(&p.replica, b"z").as_deref(), Some(&b"r1"[..]));
}

/// perf2 on #2337: an application-owned open of a file left mid-promote sets the promoting
/// flag (its shards don't run yet, so the open doesn't finish it): an apply is refused naming
/// `promote`, a decide is `Busy` (the resolver retries), and the caller's `promote` finishes
/// it, each share in doubt once and the replica state gone.
#[test]
fn an_application_owned_open_of_a_file_left_mid_promote_refuses_until_promote() {
    use pigeonhole::{AppOwned, ErrorCode};
    use pigeonhole_engine::{PromoteStop, stop_next_promote};
    let (mut p, rv) = pair(61);
    p.prepare(b"z1");
    p.sync();
    stop_next_promote(PromoteStop::AfterMark);
    assert!(p.replica.promote().is_err());
    drop(p.replica);
    // The next events the replica would apply.
    {
        let t = p.primary.table("t").unwrap().open().unwrap();
        let mut txn = p.primary.transaction().unwrap();
        txn.put(&t, b"more", "f", b"q", b"v");
        txn.commit().unwrap();
    }
    let mut events = Vec::new();
    while p
        .feed
        .next_event(Duration::from_millis(200))
        .unwrap()
        .is_some()
    {
        events.push(p.feed.replicated().unwrap());
    }
    let AppOwned { db, shards, .. } =
        Pigeonhole::open_application_owned("/r/data.phdb", options(&rv)).unwrap();
    let threads: Vec<_> = shards
        .into_iter()
        .map(|mut shard| {
            std::thread::spawn(move || {
                let me = std::thread::current();
                shard.set_wakeup(Box::new(move || me.unpark()));
                loop {
                    while shard.run_once(Duration::from_micros(200)) {}
                    if let Some(closed) = shard.closed() {
                        return closed;
                    }
                    match shard.next_wakeup() {
                        Some(due) => std::thread::park_timeout(due),
                        None => std::thread::park(),
                    }
                }
            })
        })
        .collect();
    let e = db
        .apply_replicated(&events, events.last().unwrap().token())
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidArgument, "{e}");
    assert!(e.to_string().contains("promote"), "{e}");
    let e = db.decide(b"z1", true).unwrap_err();
    assert_eq!(e.code(), ErrorCode::Busy, "{e}");
    db.promote().unwrap();
    assert_eq!(db.replicated_token().unwrap(), None);
    assert_eq!(in_doubt(&db), [b"z1".to_vec()]);
    assert!(db.decide(b"z1", true).unwrap().is_some());
    db.close().unwrap();
    for t in threads {
        t.join().unwrap().unwrap();
    }
}

/// #2375 (simp724's and cli692's question): a promote by an open that doesn't mention the
/// feed, as `phdb promote` and a stamp on a node without `--change-feed` open, inherits the
/// feed the copy's file records (D310's amendment). So the promoted file's feed delivers
/// the converted share's decided commit, with no gap that would expire it.
#[test]
fn a_promote_by_an_open_that_doesnt_mention_the_feed_keeps_the_files_feed() {
    let (mut p, rv) = pair(95);
    p.prepare(b"x");
    p.sync();
    drop(p.replica);
    let unmentioned = Options::default()
        .vfs(Arc::clone(&rv) as _)
        .shards(2)
        .memtable_budget(4 << 20);
    let r = Pigeonhole::open("/r/data.phdb", unmentioned).unwrap();
    assert!(
        r.info().unwrap().feed.is_some(),
        "the recorded feed is inherited"
    );
    r.promote().unwrap();
    r.close().unwrap();
    let r = Pigeonhole::open("/r/data.phdb", options(&rv)).unwrap();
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
