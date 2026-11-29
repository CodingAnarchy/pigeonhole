//! D336 PR 3b (ICR 0147): a partition's new owner replays an old owner's tail of client
//! writes through the index (`Index::tail_cell`, `Index::replay_in`). A tail write of an
//! id nobody wrote since goes in through the index's own path and is found; one whose
//! mapping `M{id}` has anything newer here (a client's write or delete since) is
//! superseded and leaves the newer one; a tail delete deletes. A move keeps `M{id}`'s
//! timestamp (V1), so a split since doesn't supersede the tail.

mod common;

use common::open;
use pigeonhole::{Family, Metric, RetryPolicy, Table, VectorSpec};
use pigeonhole_vector::{Error, Index, IndexOptions, Placed, TailCell, TailReplayed};

fn spec() -> VectorSpec {
    VectorSpec::new(2, pigeonhole::Element::F32, Metric::L2).unwrap()
}

/// A scratch table whose cells hand out `VectorRef`s, as a tail cell's value decodes.
fn scratch(db: &pigeonhole::Pigeonhole) -> Table {
    db.table("scratch")
        .unwrap()
        .family("v", Family::vector(spec()))
        .create_if_missing()
        .unwrap()
}

/// Replays a tail write of `id` at `ts` (`vector`, or a delete), committing it.
fn replay(
    db: &pigeonhole::Pigeonhole,
    index: &Index,
    id: &[u8],
    ts: u64,
    vector: Option<&[f32]>,
) -> TailReplayed {
    let s = scratch(db);
    if let Some(v) = vector {
        s.mutate(b"v").put_vector_f32("v", b"", v).commit().unwrap();
    }
    let cell = s.get(b"v", "v", b"").unwrap();
    let (out, _) = db
        .transact(&RetryPolicy::default(), |tx| {
            let mut placed = Placed::new();
            let v = vector.map(|_| cell.as_ref().unwrap().as_vector().unwrap());
            let r = index.replay_in(tx, &mut placed, id, ts, v)?;
            Ok::<_, Error>((r, placed))
        })
        .unwrap();
    index.after_commit(out.1).unwrap();
    out.0
}

/// The id nearest `v`.
fn nearest(index: &Index, v: &[f32]) -> Vec<u8> {
    index.search_f32(v, 1).run().unwrap()[0].id.clone()
}

/// `id`'s mapping's timestamp.
fn map_ts(db: &pigeonhole::Pigeonhole, id: &[u8]) -> u64 {
    let t = db.table("idx").unwrap().open().unwrap();
    let mut row = vec![b'M'];
    row.extend_from_slice(id);
    t.get(&row, "map", b"l").unwrap().unwrap().timestamp()
}

#[test]
fn a_tail_cell_is_a_vector_a_mapping_or_the_indexs_own() {
    assert_eq!(
        Index::tail_cell(b"L\x01\x02\x03\x04", "vec", b"id"),
        TailCell::Vector(b"id")
    );
    assert_eq!(
        Index::tail_cell(b"Mid", "map", b"l"),
        TailCell::Mapping(b"id")
    );
    assert_eq!(
        Index::tail_cell(b"C\0\0\0\0", "meta", b"v"),
        TailCell::Other
    );
    assert_eq!(Index::tail_cell(b"N\0\0\0\0", "cnt", b""), TailCell::Other);
    assert_eq!(Index::tail_cell(b"G", "meta", b"next"), TailCell::Other);
    assert_eq!(Index::tail_cell(b"Mid", "map", b"x"), TailCell::Other);
}

#[test]
fn a_tail_write_replays_unless_the_ids_mapping_is_newer_here() {
    let dir = pigeonhole::doc_support::temp_dir();
    let db = open(&dir);
    let index = Index::create(&db, "idx", spec(), IndexOptions::new().target_list_len(8)).unwrap();
    // The first write into an empty index bootstraps it: through the replay too.
    assert_eq!(
        replay(&db, &index, b"first", 1, Some(&[0.0, 0.0])),
        TailReplayed::Applied
    );
    assert_eq!(nearest(&index, &[0.0, 0.0]), b"first");

    // Written here since the tail's write: the tail's is superseded, the newer kept.
    index.insert_f32(b"kept", &[50.0, 0.0]).unwrap();
    let since = map_ts(&db, b"kept");
    assert_eq!(
        replay(&db, &index, b"kept", since - 1, Some(&[-50.0, 0.0])),
        TailReplayed::Superseded
    );
    assert_eq!(nearest(&index, &[50.0, 0.0]), b"kept");
    // At the same timestamp: not newer (strictly greater), so it replays.
    assert_eq!(
        replay(&db, &index, b"kept", since, Some(&[-50.0, 0.0])),
        TailReplayed::Applied
    );
    assert_eq!(nearest(&index, &[-50.0, 0.0]), b"kept");

    // Deleted here since: the delete's marker is newer, so the tail's put is superseded.
    index.insert_f32(b"gone", &[90.0, 90.0]).unwrap();
    let put = map_ts(&db, b"gone");
    index.delete(b"gone").unwrap();
    assert_eq!(
        replay(&db, &index, b"gone", put, Some(&[90.0, 90.0])),
        TailReplayed::Superseded
    );
    assert_ne!(nearest(&index, &[90.0, 90.0]), b"gone");

    // Many ids through the replay, enough to split the lists; then a tail delete.
    let now = map_ts(&db, b"kept") + 1_000_000;
    for i in 0..40u32 {
        let v = [i as f32 * 3.0, 7.0];
        assert_eq!(
            replay(&db, &index, &i.to_be_bytes(), now, Some(&v)),
            TailReplayed::Applied
        );
    }
    assert!(index.verify().unwrap().list_lens.len() > 1, "lists split");
    assert_eq!(nearest(&index, &[9.0, 7.0]), 3u32.to_be_bytes());
    // A split since the tail rewrote moved ids' mappings at their own timestamps (V1):
    // a tail write after them still replays.
    assert_eq!(
        replay(&db, &index, &3u32.to_be_bytes(), now + 1, None),
        TailReplayed::Applied
    );
    assert_ne!(nearest(&index, &[9.0, 7.0]), 3u32.to_be_bytes());
    assert_eq!(index.verify().unwrap().vectors, 1 + 1 + 39);
    db.close().unwrap();
}

/// Whether `id` has a mapping here.
fn mapped(db: &pigeonhole::Pigeonhole, id: &[u8]) -> bool {
    let t = db.table("idx").unwrap().open().unwrap();
    let mut row = vec![b'M'];
    row.extend_from_slice(id);
    t.get(&row, "map", b"l").unwrap().is_some()
}

/// ai1249's B1 on #2294: a tail with two commits for one id. The replay writes `M{id}` at
/// the tail write's timestamp, not its own commit's, so the second write, below this node's
/// clock as every tail write is, still finds nothing newer and replays.
#[test]
fn a_second_tail_write_of_an_id_replays_after_the_first() {
    let dir = pigeonhole::doc_support::temp_dir();
    let db = open(&dir);
    let index = Index::create(&db, "idx", spec(), IndexOptions::new().target_list_len(64)).unwrap();
    // The tail's timestamps: below a write made now, so below every replay commit's.
    index.insert_f32(b"clock", &[1000.0, 1000.0]).unwrap();
    let base = map_ts(&db, b"clock") - 10_000;
    let (t1, t2, t3) = (base + 1, base + 2, base + 3);

    // A put, then a put: the second vector is the id's.
    assert_eq!(
        replay(&db, &index, b"pp", t1, Some(&[10.0, 0.0])),
        TailReplayed::Applied
    );
    assert_eq!(
        map_ts(&db, b"pp"),
        t1,
        "the mapping at the tail write's timestamp"
    );
    assert_eq!(
        replay(&db, &index, b"pp", t2, Some(&[-10.0, 0.0])),
        TailReplayed::Applied
    );
    assert_eq!(map_ts(&db, b"pp"), t2);
    // The second write's vector, exactly: the first's isn't stored.
    let hit = &index.search_f32(&[-10.0, 0.0], 1).run().unwrap()[0];
    assert_eq!((hit.id.as_slice(), hit.distance), (&b"pp"[..], 0.0));

    // A put, then a delete: the id is gone.
    assert_eq!(
        replay(&db, &index, b"pd", t1, Some(&[0.0, 30.0])),
        TailReplayed::Applied
    );
    assert_eq!(replay(&db, &index, b"pd", t2, None), TailReplayed::Applied);
    assert!(!mapped(&db, b"pd"), "the delete took the mapping");
    assert_ne!(nearest(&index, &[0.0, 30.0]), b"pd");

    // A put, a delete, then a put again: the id is back, with the last vector.
    assert_eq!(
        replay(&db, &index, b"dp", t1, Some(&[0.0, -30.0])),
        TailReplayed::Applied
    );
    assert_eq!(replay(&db, &index, b"dp", t2, None), TailReplayed::Applied);
    assert_eq!(
        replay(&db, &index, b"dp", t3, Some(&[0.0, -60.0])),
        TailReplayed::Applied
    );
    assert_eq!(map_ts(&db, b"dp"), t3);
    assert_eq!(nearest(&index, &[0.0, -60.0]), b"dp");

    // An older tail write after a newer one is still superseded.
    assert_eq!(
        replay(&db, &index, b"pp", t1, Some(&[10.0, 0.0])),
        TailReplayed::Superseded
    );
    assert_eq!(nearest(&index, &[-10.0, 0.0]), b"pp");
    // clock, pp and dp.
    assert_eq!(index.verify().unwrap().vectors, 3);
    db.close().unwrap();
}
