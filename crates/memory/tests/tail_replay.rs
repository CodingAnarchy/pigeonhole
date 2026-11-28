//! D336 PR 3b (Amendment 3 §2, with ai1249's M1–M4): an old owner's tail commits to a
//! memory store, replayed into the store's new owner with `Store::replay_in`. Each test
//! forks a database at a snapshot (the new owner's copy), writes the tail on the old one,
//! and replays the tail's commits, as the change feed delivered them, into the fork.

#![cfg(feature = "__unstable-tail-replay")]

use std::time::Duration;

use pigeonhole::doc_support::{TempDir, temp_dir};
use pigeonhole::replication::CopiedCell;
use pigeonhole::{Feed, FeedEvent, FeedRetention, Options, Pigeonhole};
use pigeonhole_memory::replay::Replayed;
use pigeonhole_memory::{LinkType, Memory, MemoryId, Store, StoreOptions};

const STORE: &str = "m";
const NS: &str = "ns";

/// The old owner, its store and its feed from the fork, and the fork with its store.
struct Fork {
    old: Store,
    old_db: Pigeonhole,
    new: Store,
    new_db: Pigeonhole,
    feed: Feed,
    _dir: TempDir,
}

fn options() -> Options {
    Options::default().change_feed(FeedRetention::bytes(64 << 20))
}

/// A store on the old owner with `before` run on it, then the fork at a snapshot.
fn fork(before: impl FnOnce(&Store) -> Vec<MemoryId>) -> (Fork, Vec<MemoryId>) {
    let dir = temp_dir();
    let old_db = Pigeonhole::open(dir.join("old.phdb"), options()).unwrap();
    let old = Store::create(&old_db, STORE, StoreOptions::new()).unwrap();
    let ids = before(&old);
    let snap = old_db.snapshot().unwrap();
    old_db.backup_at(&snap, dir.join("new.phdb")).unwrap();
    let feed = old_db.feed().from_snapshot(&snap).open().unwrap();
    drop(snap);
    let new_db = Pigeonhole::open(dir.join("new.phdb"), options()).unwrap();
    let new = Store::open_without_embeddings(&new_db, STORE).unwrap();
    (
        Fork {
            old,
            old_db,
            new,
            new_db,
            feed,
            _dir: dir,
        },
        ids,
    )
}

impl Fork {
    /// The tail's commits so far, each as its changes named by table.
    fn tail(&mut self) -> Vec<Vec<(String, CopiedCell)>> {
        let mut out = Vec::new();
        while let Some(ev) = self.feed.next_event(Duration::from_millis(300)).unwrap() {
            let FeedEvent::Commit(c) = ev else { continue };
            out.push(
                c.changes()
                    .iter()
                    .map(|ch| {
                        (
                            ch.table().to_owned(),
                            CopiedCell {
                                family: ch.family().to_owned(),
                                kind: ch.kind(),
                                row: ch.row().to_vec(),
                                qualifier: ch.qualifier().to_vec(),
                                ts: ch.timestamp(),
                                stored: ch.stored().to_vec(),
                            },
                        )
                    })
                    .collect(),
            );
        }
        out
    }

    /// Replays one tail commit into the fork, committing it if it applied.
    fn replay(&self, commit: &[(String, CopiedCell)]) -> Replayed {
        let refs: Vec<(&str, &CopiedCell)> = commit.iter().map(|(t, c)| (t.as_str(), c)).collect();
        let mut tx = self.new_db.transaction().unwrap();
        let r = self.new.replay_in(&mut tx, &refs).unwrap();
        if r == Replayed::Applied {
            tx.commit().unwrap();
        }
        r
    }

    /// Replays the whole tail, each commit's outcome in order.
    fn replay_all(&mut self) -> Vec<Replayed> {
        let tail = self.tail();
        assert!(!tail.is_empty(), "the tail has commits");
        tail.iter().map(|c| self.replay(c)).collect()
    }
}

fn remember(s: &Store, text: &str) -> MemoryId {
    s.remember(NS, Memory::new(text)).unwrap().id().clone()
}

fn refused(r: &Replayed, reason: &str) -> bool {
    matches!(r, Replayed::Refused { reason: got, .. } if *got == reason)
}

#[test]
fn a_tail_remember_linking_an_untouched_memory_replays_with_its_id_and_both_links() {
    let (mut f, ids) = fork(|s| vec![remember(s, "the deploy runs on tuesday")]);
    let target = &ids[0];
    let id = f
        .old
        .remember(
            NS,
            Memory::new("alice owns the deploy").link(target.clone(), LinkType::DERIVED_FROM, 0.5),
        )
        .unwrap()
        .id()
        .clone();
    let outcomes = f.replay_all();
    assert!(
        outcomes.iter().all(|r| *r == Replayed::Applied),
        "{outcomes:?}"
    );
    let got = f
        .new
        .get(&id)
        .unwrap()
        .expect("the tail's memory, by its own id");
    assert_eq!(got.text, "alice owns the deploy");
    assert!(got.links.iter().any(|l| l.id == *target), "its link");
    let back = f.new.get(target).unwrap().unwrap();
    assert!(
        back.backlinks.iter().any(|l| l.id == id),
        "the link's other direction"
    );
    f.new.verify().unwrap();
}

#[test]
fn a_link_target_written_since_refuses_the_whole_commit_and_names_it() {
    let (mut f, ids) = fork(|s| vec![remember(s, "target"), remember(s, "other")]);
    let (target, other) = (&ids[0], &ids[1]);
    let id = f
        .old
        .remember(
            NS,
            Memory::new("linker").link(target.clone(), LinkType::DERIVED_FROM, 0.5),
        )
        .unwrap()
        .id()
        .clone();
    // The new owner links the target since the fork: a write to its row.
    std::thread::sleep(Duration::from_millis(2));
    f.new
        .link(target, other, LinkType::SIMILAR_TO, 0.3)
        .unwrap();
    let outcomes = f.replay_all();
    let r = outcomes.last().unwrap();
    assert!(refused(r, "memory_newer"), "{r:?}");
    let Replayed::Refused { detail, .. } = r else {
        unreachable!()
    };
    assert!(
        detail.contains(&target.to_string()),
        "it names the target: {detail}"
    );
    assert!(f.new.get(&id).unwrap().is_none(), "nothing of it written");
    f.new.verify().unwrap();
}

#[test]
fn a_link_target_only_recalled_since_still_replays() {
    // M1: a recall's use counts and peaks are commutative, so they don't refuse.
    let (mut f, ids) = fork(|s| vec![remember(s, "target")]);
    let target = &ids[0];
    let id = f
        .old
        .remember(
            NS,
            Memory::new("linker").link(target.clone(), LinkType::DERIVED_FROM, 0.5),
        )
        .unwrap()
        .id()
        .clone();
    std::thread::sleep(Duration::from_millis(2));
    f.new.mark_used(std::slice::from_ref(target)).unwrap();
    let outcomes = f.replay_all();
    assert!(
        outcomes.iter().all(|r| *r == Replayed::Applied),
        "{outcomes:?}"
    );
    assert!(f.new.get(&id).unwrap().is_some());
    f.new.verify().unwrap();
}

#[test]
fn a_tail_memory_whose_text_was_remembered_here_since_is_refused_as_dedup_taken() {
    let (mut f, _) = fork(|_| Vec::new());
    f.old_db.flush().unwrap();
    remember(&f.old, "the same words");
    std::thread::sleep(Duration::from_millis(2));
    remember(&f.new, "the same words");
    let outcomes = f.replay_all();
    let r = outcomes.last().unwrap();
    assert!(refused(r, "memory_dedup_taken"), "{r:?}");
    f.new.verify().unwrap();
}

#[test]
fn a_tail_delete_replays_unless_the_memory_was_used_here_since() {
    let (mut f, ids) = fork(|s| vec![remember(s, "keep me"), remember(s, "drop me")]);
    let (used, untouched) = (&ids[0], &ids[1]);
    f.old.delete(used).unwrap();
    f.old.delete(untouched).unwrap();
    std::thread::sleep(Duration::from_millis(2));
    // M4: a memory used on the new owner since was wanted there.
    f.new.mark_used(std::slice::from_ref(used)).unwrap();
    let outcomes = f.replay_all();
    assert_eq!(outcomes.len(), 2, "{outcomes:?}");
    assert!(refused(&outcomes[0], "memory_newer"), "{:?}", outcomes[0]);
    assert_eq!(outcomes[1], Replayed::Applied);
    assert!(f.new.get(used).unwrap().is_some(), "the used memory stays");
    assert!(
        f.new.get(untouched).unwrap().is_none(),
        "the untouched one is deleted"
    );
    f.new.verify().unwrap();
}

#[test]
fn the_loops_state_is_skipped_and_a_configuration_change_refused() {
    let (mut f, _) = fork(|_| Vec::new());
    let t = f
        .old_db
        .table(&format!("mem_{STORE}"))
        .unwrap()
        .open()
        .unwrap();
    t.mutate(b"G")
        .put("meta", b"loop:consolidate", b"token")
        .commit()
        .unwrap();
    t.mutate(b"G")
        .put("meta", b"forget", b"policy")
        .commit()
        .unwrap();
    let outcomes = f.replay_all();
    assert_eq!(outcomes[0], Replayed::Skipped("loop_state"));
    assert!(refused(&outcomes[1], "memory_config"), "{:?}", outcomes[1]);
}

/// ai1249's S2 on #2294: one client transaction through the store's public `*_in` calls
/// supersedes a memory from before the fork and marks it used, so the commit writes the
/// memory's `META` at its own timestamp and its counter and max aggregate at the fixed
/// counter timestamp. With nothing of it changed here, it replays: the tail's time for the
/// row is its non-commutative change's, not the counters' fixed one.
#[test]
fn a_tail_commit_writing_an_existing_memory_beside_its_counters_replays() {
    let (mut f, ids) = fork(|s| vec![remember(s, "the old plan")]);
    let new = remember(&f.old, "the new plan");
    let mut tx = f.old_db.transaction().unwrap();
    f.old.supersede_in(&mut tx, &ids[0], &new).unwrap();
    f.old
        .mark_used_in(&mut tx, std::slice::from_ref(&ids[0]))
        .unwrap();
    tx.commit().unwrap();
    let out = f.replay_all();
    assert!(out.iter().all(|r| *r == Replayed::Applied), "{out:?}");
    let got = f.new.get(&ids[0]).unwrap().unwrap();
    assert_eq!(got.superseded_by.as_ref(), Some(&new));
    assert_eq!(got.uses, 1);
    f.new.verify().unwrap();
}
