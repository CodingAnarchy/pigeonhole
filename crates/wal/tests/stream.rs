//! `WalStream` behavior on the fault-free simulator: framing across frames and segments,
//! chaining, recycling, preallocation and the error paths.

mod common;

use std::path::Path;

use common::*;
use pigeonhole_format::wal::{FRAME_SIZE, WalRecord};
use pigeonhole_format::{Durability, Lsn, StreamId};
use pigeonhole_wal::{Error, Recovery, Wal, WalOptions, WalStream, discover_streams};

const FRAME: u64 = FRAME_SIZE as u64;

#[test]
fn records_roundtrip_across_frames_and_segments() {
    let vfs = sim(1);
    let opts = opts(4, 1);
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts).unwrap();
    assert_eq!(wal.stream(), STREAM);
    assert_eq!(wal.written(), Lsn::new(1, FRAME_SIZE as u32));
    assert_eq!(wal.durable(), wal.written());

    // Sizes that fit a frame, straddle one, and span several.
    let sizes = [
        10usize,
        100,
        FRAME_SIZE - 30,
        FRAME_SIZE + 5,
        2 * FRAME_SIZE + 77,
        3,
        50_000,
    ];
    let mut recs = Vec::new();
    let mut tickets = Vec::new();
    for (i, size) in sizes.iter().cycle().take(40).enumerate() {
        let rec = match i % 7 {
            3 => prepare(i as u64 + 1),
            5 => commit(i as u64 + 1, &[StreamId(1), StreamId(2)]),
            _ => batch(i as u64 + 1, *size),
        };
        let level = [
            Durability::Buffered,
            Durability::GroupSync,
            Durability::Sync,
        ][i % 3];
        tickets.push(wal.append(&rec.record(), level).unwrap());
        recs.push(rec);
        if i % 4 == 3 {
            wal.write().unwrap();
        }
    }
    // Tickets are strictly increasing in append order.
    for w in tickets.windows(2) {
        assert!(w[0].end < w[1].end);
    }
    wal.sync().unwrap();
    for t in &tickets {
        assert!(wal.satisfies(t), "{t:?}");
    }
    assert!(wal.written().epoch() > 1, "several segments were used");
    drop(wal);

    let (got, _) = replay(&vfs, Lsn::default()).unwrap();
    let want: Vec<(Lsn, Vec<u8>)> = tickets
        .iter()
        .zip(&recs)
        .map(|(t, r)| (t.end, r.bytes()))
        .collect();
    assert_eq!(got.records.len(), want.len());
    assert_eq!(got.records, want);
    assert_eq!(got.end, tickets.last().unwrap().end);
    assert_eq!(got.max_seqno, 40);
    assert_eq!(got.seqnos(), (1..=40).collect::<Vec<_>>());
}

#[test]
fn prepare_and_commit_records_roundtrip_with_their_fields() {
    let vfs = sim(2);
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts(2, 1)).unwrap();
    wal.append(&prepare(11).record(), Durability::GroupSync)
        .unwrap();
    wal.append(
        &commit(11, &[StreamId(0), StreamId(4)]).record(),
        Durability::GroupSync,
    )
    .unwrap();
    wal.sync().unwrap();

    let mut r = Recovery::open(&vfs, db(), STREAM, DB_ID, Lsn::default()).unwrap();
    let (_, rec) = r.next_record().unwrap().unwrap();
    match rec {
        WalRecord::Prepare {
            seqno,
            commit_ts,
            coordinator,
            batch,
        } => {
            assert_eq!((seqno, commit_ts, coordinator), (11, 111, StreamId(9)));
            assert_eq!(batch.len(), 2);
        }
        other => panic!("{other:?}"),
    }
    let (_, rec) = r.next_record().unwrap().unwrap();
    match rec {
        WalRecord::Commit {
            seqno,
            participants,
        } => {
            assert_eq!(seqno, 11);
            assert_eq!(
                participants.iter().collect::<Vec<_>>(),
                [StreamId(0), StreamId(4)]
            );
        }
        other => panic!("{other:?}"),
    }
    assert!(r.next_record().unwrap().is_none());
    assert_eq!(r.max_seqno(), 11);
}

#[test]
fn checkpoint_replays_only_what_follows_it() {
    let vfs = sim(3);
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts(4, 1)).unwrap();
    let tickets: Vec<_> = (1..=30)
        .map(|i| {
            wal.append(&batch(i, 9_000).record(), Durability::GroupSync)
                .unwrap()
        })
        .collect();
    wal.sync().unwrap();
    for (i, t) in tickets.iter().enumerate() {
        let (got, _) = replay(&vfs, t.end).unwrap();
        assert_eq!(
            got.seqnos(),
            (i as u64 + 2..=30).collect::<Vec<_>>(),
            "from {t:?}"
        );
        assert_eq!(got.end, tickets.last().unwrap().end);
    }
}

#[test]
fn recovery_starts_a_fresh_chained_segment() {
    let vfs = sim(4);
    let opts = opts(4, 1);
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts).unwrap();
    let t1 = wal
        .append(&batch(1, 100).record(), Durability::GroupSync)
        .unwrap();
    wal.sync().unwrap();
    drop(wal);

    let (got, r) = replay(&vfs, Lsn::default()).unwrap();
    assert_eq!(got.end, t1.end);
    let mut wal = r.into_stream(opts).unwrap();
    // Max seen (1) + 3: the two epochs after it may be on stale frames of successors whose
    // headers never reached the disk (FORMAT §10.1 rule 2, D209).
    assert_eq!(wal.written().epoch(), 4, "epoch three above every header");
    assert!(
        wal.durable() >= Lsn::new(4, FRAME_SIZE as u32),
        "header is synced"
    );
    let hs = headers(&vfs, opts.segment_size);
    let h = hs.iter().flatten().find(|h| h.epoch == 4).unwrap();
    assert_eq!((h.prev_epoch, h.prev_end), (1, t1.end.offset()));

    let t2 = wal
        .append(&batch(2, 100).record(), Durability::GroupSync)
        .unwrap();
    wal.sync().unwrap();
    drop(wal);
    let (got, r) = replay(&vfs, Lsn::default()).unwrap();
    assert_eq!(got.seqnos(), [1, 2]);
    assert_eq!(got.end, t2.end);
    // A third incarnation chains to the second.
    let wal = r.into_stream(opts).unwrap();
    assert_eq!(wal.written().epoch(), 7);
    let hs = headers(&vfs, opts.segment_size);
    let h = hs.iter().flatten().find(|h| h.epoch == 7).unwrap();
    assert_eq!((h.prev_epoch, h.prev_end), (4, t2.end.offset()));
    // Replaying from the checkpoint at the recovered end finds nothing; the log ends at the
    // start of the empty segment chained there.
    drop(wal);
    let (got, _) = replay(&vfs, t2.end).unwrap();
    assert!(got.records.is_empty());
    assert_eq!(got.end, Lsn::new(7, FRAME_SIZE as u32));
}

/// `prepare_ring` (the D157 amendment, #1621, ICR 0130) tops a stream's file up to a whole
/// ring: the slot in use and every slot the stream already has count, so asking again, or
/// for a smaller ring, fills nothing, and a reopened stream's slots are kept.
#[test]
fn prepare_ring_tops_a_stream_up_to_a_ring_counting_what_it_has() {
    let vfs = sim(7);
    let opts = opts(4, 2);
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts).unwrap();
    assert_eq!(file_len(&vfs), opts.segment_size);
    // A ring of 5: the slot in use plus 4 new ones, all ready.
    assert_eq!(wal.spares().prepare_ring(5).unwrap(), 4);
    assert_eq!(wal.spares().ready(), 4);
    assert_eq!(file_len(&vfs), 5 * opts.segment_size);
    assert_eq!(
        wal.spares().prepare_ring(5).unwrap(),
        0,
        "already a ring of 5"
    );
    assert_eq!(wal.spares().prepare_ring(3).unwrap(), 0, "never shrinks");
    // Rollovers take the ring's slots; checkpointed ones recycle, so it never grows.
    for i in 1..=40u64 {
        let t = wal
            .append(&batch(i, 20_000).record(), Durability::GroupSync)
            .unwrap();
        wal.sync().unwrap();
        wal.checkpoint(t.end).unwrap();
    }
    assert_eq!(file_len(&vfs), 5 * opts.segment_size);
    assert_eq!(wal.inline_grows(), 0);
    // Reopened, the stream's slots count toward the ring, so it adds none. Slots recovery
    // finds blank (prepared but never used: it can't trust their zeros, D157) are
    // zero-filled again, and a second call fills nothing.
    drop(wal);
    let (_, r) = replay(&vfs, Lsn::default()).unwrap();
    let wal = r.into_stream(opts).unwrap();
    let refilled = wal.spares().prepare_ring(5).unwrap();
    assert!(refilled <= 4, "only the ring's other slots: {refilled}");
    assert_eq!(file_len(&vfs), 5 * opts.segment_size, "no slot added");
    assert_eq!(wal.spares().prepare_ring(5).unwrap(), 0);
}

#[test]
fn segments_are_preallocated_and_recycled_after_checkpoint() {
    let vfs = sim(5);
    let opts = opts(4, 2);
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts).unwrap();
    // The first slot, zero-filled, plus two prepared spares.
    assert_eq!(file_len(&vfs), opts.segment_size);
    assert_eq!(wal.spares().prepare(2).unwrap(), 2);
    assert_eq!(file_len(&vfs), 3 * opts.segment_size);

    // Checkpoints keep up (each one inside the current segment): the file settles at the
    // segment just checkpointed past, the current one and one spare, and slots are reused.
    for i in 1..=60u64 {
        let t = wal
            .append(&batch(i, 20_000).record(), Durability::GroupSync)
            .unwrap();
        wal.sync().unwrap();
        wal.checkpoint(t.end).unwrap();
        wal.spares().prepare(2).unwrap();
        assert!(file_len(&vfs) <= 3 * opts.segment_size, "after record {i}");
    }
    assert_eq!(file_len(&vfs), 3 * opts.segment_size);
    assert_eq!(wal.inline_grows(), 0, "spares were always ready");
    assert_eq!(
        wal.inline_rollover_syncs(),
        0,
        "every rollover sync was submitted"
    );
    let epoch = wal.written().epoch();
    assert!(epoch > 10, "many segments were started: {epoch}");
    let hs = headers(&vfs, opts.segment_size);
    assert!(hs.iter().flatten().all(|h| h.epoch > epoch - 4), "{hs:?}");

    // Checkpoints fall behind: the file grows by whole slots.
    let cp = wal.written();
    for i in 61..=80u64 {
        wal.append(&batch(i, 20_000).record(), Durability::GroupSync)
            .unwrap();
        wal.sync().unwrap();
    }
    let grown = file_len(&vfs);
    assert!(grown > 3 * opts.segment_size);
    assert_eq!(grown % opts.segment_size, 0);
    // Everything since `cp` replays.
    drop(wal);
    let (got, r) = replay(&vfs, cp).unwrap();
    assert_eq!(got.seqnos(), (61..=80).collect::<Vec<_>>());
    // Nothing is below the checkpoint, so the reopened stream needs one new slot for its
    // segment; once checkpoints resume, slots are recycled and the file never grows again.
    let mut wal = r.into_stream(opts).unwrap();
    let after_open = file_len(&vfs);
    assert_eq!(after_open, grown + opts.segment_size);
    for i in 81..=100u64 {
        let t = wal
            .append(&batch(i, 20_000).record(), Durability::GroupSync)
            .unwrap();
        wal.sync().unwrap();
        wal.checkpoint(t.end).unwrap();
    }
    assert_eq!(file_len(&vfs), after_open);
}

#[test]
fn stale_records_in_a_recycled_slot_are_not_replayed() {
    let vfs = sim(6);
    let opts = opts(4, 1);
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts).unwrap();
    // Fill epoch 1 (slot 0) with several records, then move into epochs 2 and 3.
    let mut seqno = 0;
    while wal.written().epoch() < 3 {
        seqno += 1;
        wal.append(&batch(seqno, 20_000).record(), Durability::GroupSync)
            .unwrap();
        wal.sync().unwrap();
    }
    let cp = wal.written();
    wal.checkpoint(cp).unwrap();
    let in_epoch3 = seqno;
    // Keep appending until slot 0 is reused under a new epoch, then write one small record
    // there: its stale epoch-1 fragments remain past the new data.
    let hs = headers(&vfs, opts.segment_size);
    assert_eq!(hs[0].unwrap().epoch, 1);
    while headers(&vfs, opts.segment_size)[0].unwrap().epoch == 1 {
        seqno += 1;
        wal.append(&batch(seqno, 20_000).record(), Durability::GroupSync)
            .unwrap();
        wal.sync().unwrap();
    }
    let reused = headers(&vfs, opts.segment_size)[0].unwrap();
    assert!(reused.epoch > 3);
    drop(wal);
    let (got, _) = replay(&vfs, cp).unwrap();
    assert_eq!(got.seqnos(), (in_epoch3 + 1..=seqno).collect::<Vec<_>>());
}

#[test]
fn durability_none_is_buffered_until_a_stronger_commit_writes() {
    // A `None` record alone is never handed to the kernel: it survives nothing.
    let vfs = sim(12);
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts(2, 1)).unwrap();
    let t = wal
        .append(&batch(1, 10).record(), Durability::None)
        .unwrap();
    assert!(wal.satisfies(&t), "a None ticket asks for nothing");
    assert_eq!(wal.written(), Lsn::new(1, 32 * 1024));
    drop(wal);
    let (got, _) = replay(&vfs, Lsn::default()).unwrap();
    assert!(got.seqnos().is_empty());

    // The next stronger commit's write and sync carry it (the mixed-levels rule).
    let sim = pigeonhole_io::sim::SimVfs::new(13);
    let vfs: pigeonhole_io::VfsRef = sim.clone();
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts(2, 1)).unwrap();
    wal.append(&batch(1, 10).record(), Durability::None)
        .unwrap();
    let t = wal
        .append(&batch(2, 10).record(), Durability::GroupSync)
        .unwrap();
    wal.sync().unwrap();
    assert!(wal.satisfies(&t));
    drop(wal);
    sim.crash(pigeonhole_io::sim::CrashKind::Power);
    let (got, _) = replay(&vfs, Lsn::default()).unwrap();
    assert_eq!(got.seqnos(), [1, 2]);
}

#[test]
fn spares_are_prepared_off_the_shard_thread_and_taken_before_growing() {
    let vfs = sim(13);
    let opts = opts(4, 2);
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts).unwrap();
    // Create zero-fills and uses the first slot only.
    assert_eq!(file_len(&vfs), opts.segment_size);
    assert_eq!(wal.inline_grows(), 0);
    let spares = wal.spares();
    assert_eq!(spares.target(), 2);
    assert_eq!(spares.ready(), 0);

    // Prepared on another thread while the shard appends.
    let worker = {
        let spares = spares.clone();
        std::thread::spawn(move || spares.prepare(spares.target()))
    };
    let mut seqno = 0;
    let mut appended = Vec::new();
    for _ in 0..3 {
        seqno += 1;
        appended.push(
            wal.append(&batch(seqno, 100).record(), Durability::GroupSync)
                .unwrap(),
        );
        wal.sync().unwrap();
    }
    assert_eq!(worker.join().unwrap().unwrap(), 2);
    assert_eq!(spares.ready(), 2);
    assert_eq!(file_len(&vfs), 3 * opts.segment_size);
    // Enough is enough: preparing again fills nothing.
    assert_eq!(spares.prepare(2).unwrap(), 0);
    let f = vfs
        .open(&path(), pigeonhole_io::OpenOptions::read())
        .unwrap();
    let mut tail = vec![1u8; 2 * opts.segment_size as usize];
    f.read_at(&mut tail, opts.segment_size).unwrap();
    assert!(tail.iter().all(|&b| b == 0), "spares are zero-filled");

    // Two rollovers take the two prepared slots; the file does not grow.
    while wal.written().epoch() < 3 {
        seqno += 1;
        wal.append(&batch(seqno, 20_000).record(), Durability::GroupSync)
            .unwrap();
        wal.sync().unwrap();
    }
    assert_eq!(spares.ready(), 0);
    assert_eq!(file_len(&vfs), 3 * opts.segment_size);
    assert_eq!(wal.inline_grows(), 0);
    assert_eq!(wal.inline_rollover_syncs(), 0);
    // No spare and nothing recyclable: the next rollover grows inline and says so.
    while wal.written().epoch() < 4 {
        seqno += 1;
        wal.append(&batch(seqno, 20_000).record(), Durability::GroupSync)
            .unwrap();
        wal.sync().unwrap();
    }
    assert_eq!(wal.inline_grows(), 1);
    assert_eq!(
        wal.inline_rollover_syncs(),
        1,
        "no slot was ready: synced inline"
    );
    assert_eq!(file_len(&vfs), 4 * opts.segment_size);
    // Recyclable slots count as free: after a checkpoint no spare needs preparing, and the
    // next rollover recycles instead of taking a spare.
    let cp = wal.written();
    wal.checkpoint(cp).unwrap();
    assert_eq!(spares.prepare(2).unwrap(), 0);
    while wal.written().epoch() < 5 {
        seqno += 1;
        wal.append(&batch(seqno, 20_000).record(), Durability::GroupSync)
            .unwrap();
        wal.sync().unwrap();
    }
    assert_eq!(file_len(&vfs), 4 * opts.segment_size);
    assert_eq!(wal.inline_grows(), 1);
    assert_eq!(
        wal.inline_rollover_syncs(),
        1,
        "a recyclable slot was ready"
    );
    // The trait exposes the same handle; the mock has none.
    let boxed: Box<dyn Wal> = Box::new(wal);
    assert!(boxed.spares().is_some());
    assert!(pigeonhole_wal::MemWal::new(STREAM).spares().is_none());
    drop(boxed);
    let (got, r) = replay(&vfs, cp).unwrap();
    assert!(got.seqnos().last().copied() == Some(seqno));
    // A blank slot found at recovery is zero-filled by prepare before the file grows.
    let wal = r.into_stream(opts).unwrap();
    let before = file_len(&vfs);
    assert!(wal.spares().prepare(4).unwrap() >= 1);
    assert!(file_len(&vfs) >= before);
}

#[test]
fn records_too_large_for_a_segment_are_refused() {
    let vfs = sim(7);
    let opts = opts(2, 1); // one data frame: at most FRAME_SIZE - 12 bytes of payload
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts).unwrap();
    let too_big = batch(1, FRAME_SIZE);
    assert!(matches!(
        wal.append(&too_big.record(), Durability::Buffered),
        Err(Error::RecordTooLarge)
    ));
    // The stream is still usable, and a record that just fits is accepted.
    let fits = batch(2, FRAME_SIZE - 12 - 60);
    let t = wal.append(&fits.record(), Durability::GroupSync).unwrap();
    wal.sync().unwrap();
    assert!(wal.satisfies(&t));
    let (got, _) = replay(&vfs, Lsn::default()).unwrap();
    assert_eq!(got.seqnos(), [2]);
}

#[test]
fn foreign_segments_and_bad_options_are_refused() {
    let vfs = sim(8);
    let mut good = opts(2, 1);
    WalStream::create(&vfs, db(), STREAM, DB_ID, good).unwrap();
    assert!(matches!(
        Recovery::open(&vfs, db(), STREAM, [1; 16], Lsn::default()),
        Err(Error::ForeignSegment)
    ));
    // A missing stream file is `NotFound`, so the engine creates it.
    match Recovery::open(&vfs, db(), StreamId(7), DB_ID, Lsn::default()) {
        Err(Error::Io(e)) => assert_eq!(e.kind, pigeonhole_io::ErrorKind::NotFound),
        other => panic!("{other:?}"),
    }
    for size in [FRAME + 1, FRAME, 1 << 32] {
        good.segment_size = size;
        assert!(matches!(
            WalStream::create(&vfs, db(), StreamId(1), DB_ID, good),
            Err(Error::InvalidArgument { .. })
        ));
    }
    // A checkpoint naming an epoch that never existed, with later segments present, is corruption.
    assert!(Recovery::open(&vfs, db(), STREAM, DB_ID, Lsn::new(5, 0)).is_ok());
    assert!(Recovery::open(&vfs, db(), STREAM, DB_ID, Lsn::new(0, 0)).is_ok());
}

/// A segment header with a `features` bit this build doesn't know (a newer build wrote it)
/// fails the open, as a newer `format_version` does (#496). Read as a blank slot, its
/// segment and every record in it would be skipped without a word. Checked for the first
/// slot (where the slot size is found) and for a later one.
#[test]
fn an_unknown_segment_feature_bit_fails_the_open() {
    use pigeonhole_format::wal::{KNOWN_SEGMENT_FEATURES, SEGMENT_HEADER_LEN};
    use pigeonhole_io::OpenOptions;
    let unknown = !KNOWN_SEGMENT_FEATURES & (1 << 31);
    assert_ne!(unknown, 0, "pick a bit this build doesn't know");
    for slot in [0u64, 1] {
        let vfs = sim(40 + slot);
        let opts = opts(2, 0);
        let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts).unwrap();
        // Two segments: the second record doesn't fit in the first.
        for (seqno, size) in [(1, 100), (2, FRAME_SIZE - 200)] {
            wal.append(&batch(seqno, size).record(), Durability::GroupSync)
                .unwrap();
            wal.sync().unwrap();
        }
        drop(wal);
        assert!(
            headers(&vfs, opts.segment_size)
                .iter()
                .filter(|h| h.is_some())
                .count()
                >= 2
        );
        assert_eq!(
            replay(&vfs, Lsn::default()).unwrap().0.seqnos(),
            [1, 2],
            "slot {slot}: replays before the bit is set"
        );

        // Set the bit in the slot's header and fix its CRC: an intact header from a newer
        // build, not a torn one.
        let mut rw = OpenOptions::read();
        rw.write = true;
        let f = vfs.open(&path(), rw).unwrap();
        let at = slot * opts.segment_size;
        let mut h = [0u8; SEGMENT_HEADER_LEN];
        f.read_at(&mut h, at).unwrap();
        let features = u32::from_le_bytes(h[56..60].try_into().unwrap()) | unknown;
        h[56..60].copy_from_slice(&features.to_le_bytes());
        let crc = pigeonhole_format::checksum::crc32c(&h[..124]);
        h[124..128].copy_from_slice(&crc.to_le_bytes());
        f.write_at(&h, at).unwrap();
        f.sync_all().unwrap();
        drop(f);

        match Recovery::open(&vfs, db(), STREAM, DB_ID, Lsn::default()) {
            Err(Error::Format(pigeonhole_format::Error::UnsupportedFeature { value, .. })) => {
                assert_eq!(value, u64::from(unknown), "slot {slot}");
            }
            other => panic!("slot {slot}: the open must refuse the segment, got {other:?}"),
        }
    }
}

#[test]
fn checkpoint_in_a_segment_that_never_reached_disk() {
    // A Buffered commit lands in a fresh segment, is flushed and checkpointed, and power is
    // lost before the segment was ever synced: recovery finds nothing to replay and the new
    // segment chains to the checkpoint.
    let vfs = sim(9);
    let opts = opts(2, 1);
    let sim = pigeonhole_io::sim::SimVfs::new(9);
    let vfs2: pigeonhole_io::VfsRef = sim.clone();
    drop(vfs);
    let mut wal = WalStream::create(&vfs2, db(), STREAM, DB_ID, opts).unwrap();
    wal.append(&batch(1, 100).record(), Durability::GroupSync)
        .unwrap();
    wal.sync().unwrap();
    // The second record forces a new segment; it is written but not synced.
    let t2 = wal
        .append(&batch(2, FRAME_SIZE - 200).record(), Durability::Buffered)
        .unwrap();
    wal.write().unwrap();
    assert_eq!(t2.end.epoch(), 2);
    sim.crash(pigeonhole_io::sim::CrashKind::Power);

    let (got, r) = replay(&vfs2, t2.end).unwrap();
    assert!(got.records.is_empty());
    assert_eq!(got.end, t2.end);
    let mut wal = r.into_stream(opts).unwrap();
    assert_eq!(
        wal.written().epoch(),
        5,
        "three above the checkpoint's epoch, even if never on disk (D209)"
    );
    let hs = headers(&vfs2, opts.segment_size);
    let h = hs.iter().flatten().find(|h| h.epoch == 5).unwrap();
    assert_eq!((h.prev_epoch, h.prev_end), (2, t2.end.offset()));
    let t3 = wal
        .append(&batch(3, 10).record(), Durability::GroupSync)
        .unwrap();
    wal.sync().unwrap();
    drop(wal);
    // Replaying from the same checkpoint follows the chain into the new segment.
    let (got, _) = replay(&vfs2, t2.end).unwrap();
    assert_eq!(got.seqnos(), [3]);
    assert_eq!(got.end, t3.end);
}

#[test]
fn chain_mismatch_is_reported_not_dropped() {
    let vfs = sim(10);
    let opts = opts(4, 1);
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts).unwrap();
    let mut seqno = 0;
    while wal.written().epoch() < 2 {
        seqno += 1;
        wal.append(&batch(seqno, 20_000).record(), Durability::GroupSync)
            .unwrap();
        wal.sync().unwrap();
    }
    drop(wal);
    // Damage the last record of the full first segment: its successor names an end past
    // where replay now stops.
    let hs = headers(&vfs, opts.segment_size);
    let succ = hs.iter().flatten().find(|h| h.prev_epoch == 1).unwrap();
    let f = vfs
        .open(&path(), {
            let mut o = pigeonhole_io::OpenOptions::read();
            o.write = true;
            o
        })
        .unwrap();
    f.write_at(&[0xFF; 16], u64::from(succ.prev_end) - 16)
        .unwrap();
    f.sync_data().unwrap();
    drop(f);
    match replay(&vfs, Lsn::default()) {
        Err(Error::Format(e)) => assert!(e.to_string().contains("chain"), "{e}"),
        other => panic!("{other:?}"),
    }
}

/// Three synced segments (epochs 1 to 3), then the header of the segment with `epoch`
/// zeroed, as a lost write leaves it.
fn three_segments_without_the_header_of(
    seed: u64,
    epoch: u32,
) -> (
    pigeonhole_io::VfsRef,
    u64,
    pigeonhole_format::wal::SegmentHeader,
    u64,
) {
    let vfs = sim(seed);
    let opts = opts(4, 2);
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts).unwrap();
    let mut seqno = 0;
    while wal.written().epoch() < 3 {
        seqno += 1;
        wal.append(&batch(seqno, 20_000).record(), Durability::GroupSync)
            .unwrap();
        wal.sync().unwrap();
    }
    drop(wal);
    let hs = headers(&vfs, opts.segment_size);
    assert_eq!(hs.iter().flatten().map(|h| h.epoch).max(), Some(3));
    let slot = hs
        .iter()
        .position(|h| h.is_some_and(|h| h.epoch == epoch))
        .unwrap();
    let f = vfs
        .open(&path(), {
            let mut o = pigeonhole_io::OpenOptions::read();
            o.write = true;
            o
        })
        .unwrap();
    f.write_at(
        &[0; pigeonhole_format::wal::SEGMENT_HEADER_LEN],
        slot as u64 * opts.segment_size,
    )
    .unwrap();
    f.sync_data().unwrap();
    (
        vfs,
        seqno,
        hs[slot].unwrap(),
        slot as u64 * opts.segment_size,
    )
}

/// #2283 (found through #2279): a segment between the checkpoint and a later one lost its
/// header. Nothing chains to the later segment, and recovery used to end the log at the
/// one before the gap, without an error: the synced records of both were gone.
#[test]
fn a_later_segment_nothing_chains_to_is_reported_not_dropped() {
    let (vfs, ..) = three_segments_without_the_header_of(41, 2);
    match replay(&vfs, Lsn::default()) {
        Err(Error::Format(e)) => assert!(e.to_string().contains("unreachable"), "{e}"),
        other => panic!("{other:?}"),
    }
}

/// The neighbouring case that must still recover: the newest segment's header is the lost
/// one, so no header lies above the stop (a held header a power loss took, FORMAT §10.1
/// rule 1; its frames stay, D209). The log ends at the segment before it.
#[test]
fn a_last_segment_without_its_header_ends_the_log_before_it() {
    let (vfs, seqno, ..) = three_segments_without_the_header_of(42, 3);
    let (got, _) = replay(&vfs, Lsn::default()).unwrap();
    assert_eq!(got.end.epoch(), 2);
    assert!(got.max_seqno < seqno, "{} of {seqno}", got.max_seqno);
}

/// D337's ruling for a file a build before it already reopened past such a break: that
/// build ended the log at epoch 1 and started a segment at max seen + 3 (D209) chained to
/// it. Epoch 1 then has a successor, so the rule has nothing to say, and the file keeps
/// opening. The orphan (epoch 3) is below the new segment, never above the log's end.
#[test]
fn a_file_reopened_past_a_lost_segment_before_d337_still_opens() {
    let (vfs, seqno, lost, at) = three_segments_without_the_header_of(43, 2);
    // What that reopen wrote, here over the lost header's slot: the same link epoch 2 had.
    let reopened = pigeonhole_format::wal::SegmentHeader {
        epoch: 3 + 3,
        ..lost
    };
    assert_eq!(reopened.prev_epoch, 1);
    let mut frame = [0u8; FRAME_SIZE];
    reopened.encode(&mut frame);
    let f = vfs
        .open(&path(), {
            let mut o = pigeonhole_io::OpenOptions::read();
            o.write = true;
            o
        })
        .unwrap();
    f.write_at(&frame, at).unwrap();
    f.sync_data().unwrap();
    let hs = headers(&vfs, lost.segment_size);
    assert!(hs.iter().flatten().any(|h| h.epoch == 3), "the orphan");
    let (got, _) = replay(&vfs, Lsn::default()).unwrap();
    assert_eq!(got.end.epoch(), 6);
    assert!(got.max_seqno < seqno, "{} of {seqno}", got.max_seqno);
}

#[test]
fn discover_and_remove_streams() {
    let vfs = sim(11);
    for s in [3u32, 0, 1] {
        WalStream::create(&vfs, db(), StreamId(s), DB_ID, opts(2, 0)).unwrap();
    }
    // Unrelated files are ignored.
    vfs.open(
        Path::new("/db/data.phdb-wal-x"),
        pigeonhole_io::OpenOptions::read_write_create(),
    )
    .unwrap();
    vfs.open(
        Path::new("/db/other.phdb-wal-5"),
        pigeonhole_io::OpenOptions::read_write_create(),
    )
    .unwrap();
    assert_eq!(
        discover_streams(&vfs, db()).unwrap(),
        [StreamId(0), StreamId(1), StreamId(3)]
    );
    let wal = Recovery::open(&vfs, db(), StreamId(1), DB_ID, Lsn::default())
        .unwrap()
        .into_stream(opts(2, 0))
        .unwrap();
    Box::new(wal).remove().unwrap();
    assert_eq!(
        discover_streams(&vfs, db()).unwrap(),
        [StreamId(0), StreamId(3)]
    );
    // Create over an existing file truncates it: epochs start over at 1.
    let wal = WalStream::create(&vfs, db(), StreamId(3), DB_ID, opts(2, 0)).unwrap();
    assert_eq!(wal.written().epoch(), 1);
    assert_eq!(WalOptions::default().segment_size, 64 << 20);
}

#[test]
fn buffered_none_records_roll_segments_over() {
    // Sixty 16 KiB `None` records (no write of their own) cross several 256 KiB segments:
    // each rollover writes and syncs the buffered records before opening the next segment,
    // and a later stronger commit's sync covers the rest.
    let vfs = sim(21);
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts(8, 1)).unwrap();
    for seqno in 1..=60 {
        wal.append(&batch(seqno, 16 * 1024).record(), Durability::None)
            .unwrap();
    }
    let t = wal
        .append(&batch(61, 10).record(), Durability::GroupSync)
        .unwrap();
    wal.sync().unwrap();
    assert!(wal.satisfies(&t));
    drop(wal);
    let (got, _) = replay(&vfs, Lsn::default()).unwrap();
    assert_eq!(got.seqnos(), (1..=61).collect::<Vec<_>>());
}

#[test]
fn a_stream_held_back_while_a_spare_is_prepared_never_rolls_over_inline() {
    // #19, D200: the engine checks `blocked` before each group and, held back, prepares a
    // spare and waits for `notify_unblocked`. Then no rollover syncs or grows the file on the
    // stream's thread, and the debug guard (a strict foreground scope) never fires.
    let vfs = sim(23);
    let opts = opts(4, 2);
    let mut wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts).unwrap();
    let spares = wal.spares();
    let _strict = pigeonhole_wal::StrictForeground::enter();
    let mut seqno = 0;
    let mut holds = 0;
    while wal.written().epoch() < 7 {
        if wal.blocked() {
            holds += 1;
            let woken = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let w = std::sync::Arc::clone(&woken);
            wal.notify_unblocked(Box::new(move || {
                w.store(true, std::sync::atomic::Ordering::Release);
            }));
            // The engine's background task.
            spares.prepare(spares.target()).unwrap();
            assert!(
                woken.load(std::sync::atomic::Ordering::Acquire),
                "the preparation woke the stream"
            );
            assert!(!wal.blocked(), "a spare is ready");
        }
        seqno += 1;
        wal.append(&batch(seqno, 20_000).record(), Durability::GroupSync)
            .unwrap();
        let synced = wal.submit_sync().unwrap();
        synced.wait().unwrap();
    }
    assert!(holds > 0, "the stream never waited for a spare");
    assert_eq!(wal.inline_grows(), 0);
    assert_eq!(wal.inline_rollover_syncs(), 0);
    let c = wal.counters();
    assert_eq!(c.rollover_waits(), 0);
    assert_eq!(c.rollover_blocks(), holds);
}

#[test]
fn a_new_streams_creation_is_durable_once_its_file_and_directory_syncs_finish() {
    // D211 (ICR 0031): `create_all` submits a new stream's file and directory syncs without
    // waiting (D203). Until both have finished no checkpoint may name the stream, and a wake
    // registered meanwhile runs once they have.
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let sim = pigeonhole_io::sim::SimVfs::new(211);
    sim.set_deferred_io(true);
    sim.hold_dir_syncs(true);
    let vfs: pigeonhole_io::VfsRef = sim.clone();
    let w = WalStream::create_all(&vfs, db(), &[STREAM], DB_ID, opts(4, 1))
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(w.created_durable(), None);
    let woke = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&woke);
    w.notify_created(Box::new(move || flag.store(true, Ordering::SeqCst)));
    // The file's sync completes; the directory's is held.
    sim.complete_all_io();
    assert_eq!(
        w.created_durable(),
        None,
        "the directory entry is not durable yet"
    );
    assert!(!woke.load(Ordering::SeqCst));
    sim.hold_dir_syncs(false);
    sim.complete_all_io();
    assert_eq!(w.created_durable(), Some(true));
    assert!(woke.load(Ordering::SeqCst), "the wake ran");
    // Settled: a later registration runs at once.
    let again = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&again);
    w.notify_created(Box::new(move || flag.store(true, Ordering::SeqCst)));
    assert!(again.load(Ordering::SeqCst));
    drop(w);

    // A stream recovery opens was synced into its directory first: durable at once.
    let (_, r) = replay(&vfs, Lsn::default()).unwrap();
    assert_eq!(
        r.into_stream(opts(4, 1)).unwrap().created_durable(),
        Some(true)
    );
}

/// #2279: a slot the stream grows inline while a spares preparation is growing the file
/// keeps its segment. The interleaving audit120 traced: the preparation claims slots 1 and 2;
/// between its allocate of slot 2 reading the file's length and setting it, the stream fills
/// epoch 1, finds no spare ready, grows slot 3 inline and writes and syncs epoch 2 there.
/// Before the fix, the preparation then set the length to the end of slot 2, cutting slot 3
/// (and epoch 2's synced records) off, and replay ended at epoch 1.
#[test]
fn an_inline_slot_survives_a_spares_preparation_growing_the_file_meanwhile() {
    use std::sync::{Arc, Mutex};

    let sim = pigeonhole_io::sim::SimVfs::new(2279);
    let vfs: pigeonhole_io::VfsRef = sim.clone();
    let opts = opts(4, 2);
    let seg = opts.segment_size;
    let wal = WalStream::create(&vfs, db(), STREAM, DB_ID, opts).unwrap();
    let spares = wal.spares();
    let wal = Arc::new(Mutex::new(wal));
    let written = Arc::new(Mutex::new(Vec::new()));
    let (w, out) = (Arc::clone(&wal), Arc::clone(&written));
    sim.pause_next_allocate(
        move |offset, len| offset + len == 3 * seg,
        move || {
            let mut wal = w.lock().unwrap();
            let mut out = out.lock().unwrap();
            let mut seqno = 0;
            // Fill epoch 1, then one record into epoch 2.
            while wal.written().epoch() < 2 || out.len() < 4 {
                seqno += 1;
                let rec = batch(seqno, FRAME_SIZE / 2);
                let t = wal.append(&rec.record(), Durability::Sync).unwrap();
                wal.write().unwrap();
                out.push((t.end, rec.bytes()));
            }
            wal.sync().unwrap();
            assert_eq!(wal.written().epoch(), 2);
            assert_eq!(wal.inline_grows(), 1, "epoch 2 took a slot grown inline");
        },
    );
    assert_eq!(spares.prepare(2).unwrap(), 2);
    let wal = Arc::try_unwrap(wal).unwrap().into_inner().unwrap();
    assert_eq!(wal.inline_grows(), 1, "the pause ran");
    assert_eq!(file_len(&vfs), 4 * seg, "the preparation shrank the file");
    let headers = headers(&vfs, seg);
    assert_eq!(
        headers[3].map(|h| h.epoch),
        Some(2),
        "epoch 2 kept its slot"
    );
    drop(wal);

    let want = Arc::try_unwrap(written).unwrap().into_inner().unwrap();
    let (got, _) = replay(&vfs, Lsn::default()).unwrap();
    assert_eq!(got.records, want, "replay reaches every synced record");
}
