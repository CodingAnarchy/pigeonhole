//! The change feed's reader of one stream (D310 PR 3, #1248): a live, read-only cursor over
//! the stream file, following segment chaining like [`Recovery`](crate::Recovery), that
//! never mistakes a recycled slot for a short log.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pigeonhole_format::wal::{Decoded, FRAME_SIZE, FrameDecoder, FrameEncoder, WalRecord, Within};
use pigeonhole_format::{Lsn, StreamId};
use pigeonhole_io::{FileRef, OpenOptions, VfsRef};

use crate::stream::{FRAME, Grid};
use crate::{FeedMarks, Result, stream_path};

/// Frames read from the file at a time.
const CHUNK_FRAMES: u64 = 32;

/// A resume's first tail read (#1901) reaches at least this far past where the cursor
/// stopped... These two only size that read: what's trusted is `fresh_end`, and a fragment
/// past it is read before it's decided (`Within::More`).
const TAIL_MIN: u64 = 512;
/// ...to the next multiple of this (a page), so a record of a typical commit is read in one.
const TAIL_PAGE: u64 = 4096;

/// What [`FeedCursor::step`] found.
#[derive(Debug)]
pub enum Step<'a> {
    /// A complete record.
    Record {
        /// Where to read again from to get this record: the cursor's position before it, the
        /// end of the record before. That's the record's first fragment, or, when padding
        /// (D327) or a skipped frame tail lies between, the position just before it, which
        /// a cursor opened there steps over. A resume position (a feed token's hint) is
        /// then never past where a recovery may cut the log before a record the cursor never
        /// read: with a pad's record lost to a power loss, the cut is the end of the record
        /// before the pad, and the hint is too.
        start: Lsn,
        /// Just past the record: where the next one's `start` is.
        end: Lsn,
        /// The `feed_session` of the segment holding it (FORMAT §10.2): 0 for a segment a
        /// session without the feed wrote.
        session: u64,
        /// The record.
        record: WalRecord<'a>,
    },
    /// The stream's readable end, for now: the cursor stays just past the last complete
    /// record, and the next call reads the file (and its segment headers) again. A
    /// successor whose header is not on disk yet (FORMAT §10.1 rule 1 holds it back until
    /// its predecessor is synced) also reads as this: the caller compares
    /// [`FeedCursor::epoch`] with the stream's [`FeedMarks::head`](crate::FeedMarks::head) to
    /// tell "more is coming" from "caught up".
    End,
    /// The cursor's segment is no longer in the file: its slot was recycled (a newer epoch's
    /// header is there now), or it was never written. Its records are gone; a feed reading
    /// them has expired. Never reported for a short read: a recycled slot shows as a newer
    /// epoch, in its header or in its frames.
    Gone,
    /// The records the cursor read past some point of its segment are gone: the successor
    /// names an earlier end for it, so a recovery cut the segment there (a power loss took
    /// the unsynced records the cursor had read; the next writer replayed only up to the
    /// cut). A feed that delivered any of them has lost them; one resuming past the cut
    /// expires. Distinct from a successor naming a later end, which is corruption.
    Cut,
}

/// Where the successor of segment `epoch` in `grid` says it ends, if exactly one is there
/// (several are corruption, which [`FeedCursor::chain`] reports at the stop).
fn cut_of_grid(grid: &Grid, epoch: u32) -> Option<u64> {
    let mut successors = grid
        .headers
        .iter()
        .flatten()
        .filter(|h| h.prev_epoch == epoch);
    match (successors.next(), successors.next()) {
        (Some(h), None) => Some(u64::from(h.prev_end)),
        _ => None,
    }
}

/// Whether [`FeedCursor::chain`] moved to the successor.
enum Chained {
    Moved,
    /// No successor on disk yet.
    No,
    /// The successor names an earlier end than the cursor read to ([`Step::Cut`]).
    Cut,
}

/// A live, read-only reader of one WAL stream from a record boundary (D310).
///
/// Unlike [`Recovery`](crate::Recovery), which reads the segment headers once, the cursor
/// reads them again whenever it stops, so it follows the stream as the writer appends and
/// rolls over. A record it returns is always the record that was written there: every frame
/// carries its segment's epoch, so frames of a newer segment in a recycled slot end the
/// segment's data rather than being read as part of it.
///
/// ```
/// use std::path::Path;
/// use pigeonhole_format::wal::{StreamList, WalRecord};
/// use pigeonhole_format::{Durability, Lsn, StreamId};
/// use pigeonhole_io::sim::SimVfs;
/// use pigeonhole_wal::{FeedCursor, Step, Wal, WalOptions, WalStream};
///
/// # fn main() -> pigeonhole_wal::Result<()> {
/// let vfs: pigeonhole_io::VfsRef = SimVfs::new(1);
/// let db = Path::new("/db/data.phdb");
/// let mut opts = WalOptions::default();
/// opts.segment_size = 2 * 32 * 1024;
/// let mut wal = WalStream::create(&vfs, db, StreamId(0), [0; 16], opts)?;
/// let commit = |seqno| WalRecord::Commit { seqno, participants: StreamList::new(&[0, 0]).unwrap() };
/// wal.append(&commit(1), Durability::GroupSync)?;
/// wal.sync()?;
///
/// let mut cursor = FeedCursor::open(&vfs, db, StreamId(0), [0; 16], Lsn::default())?;
/// assert!(matches!(cursor.step()?, Step::Record { record: WalRecord::Commit { seqno: 1, .. }, .. }));
/// assert!(matches!(cursor.step()?, Step::End));
/// // The writer goes on; the cursor picks up from where it stopped.
/// wal.append(&commit(2), Durability::GroupSync)?;
/// wal.sync()?;
/// assert!(matches!(cursor.step()?, Step::Record { record: WalRecord::Commit { seqno: 2, .. }, .. }));
/// # Ok(())
/// # }
/// ```
pub struct FeedCursor {
    file: FileRef,
    path: PathBuf,
    stream: StreamId,
    db_id: [u8; 16],
    /// The segment headers as last read; `None` while the file holds no segment.
    grid: Option<Grid>,
    /// The segment being read; `None` once it is gone.
    cur: Option<Cursor>,
    /// Whether the last call stopped: the next one re-reads the frame it stopped in.
    stopped: bool,
    /// The writer's marks for this stream, in the writer's process
    /// ([`FeedCursor::follow_head`]): a stop in the head segment needs no header read.
    marks: Option<Arc<FeedMarks>>,
    /// Whether the next `load` follows a header read: it reads one frame, not a chunk. An
    /// idle stream's resume needs only the frame it stopped in; a busy one reads full
    /// chunks after it.
    short_load: bool,
    /// Header reads and bytes of frames read (an inspection count for tests).
    #[cfg(test)]
    reads: (u64, u64),
    chunk: Vec<u8>,
    chunk_slot: usize,
    /// Segment offset of `chunk[0]`.
    chunk_start: u64,
    /// Segment offset below which `chunk`'s bytes are known current. A resume re-reads only
    /// past it (#1901): bytes a cursor already decoded don't change while their segment is
    /// in the file, and a frame's bytes past it may predate the writer.
    fresh_end: u64,
    /// The next tail read after a resume is a small window, not the rest of the frame.
    tail_window: bool,
    /// A stop short of its successor's recorded end, deferred once (#1370): `(epoch, stop)`.
    deferred: Option<(u32, u64)>,
    /// A segment with no successor on disk though a later epoch's header is there, seen once
    /// (#2279): the epoch. The next look at it, if still so, is a broken chain.
    unchained: Option<u32>,
    /// Whether a feed-silent batch's mark is taken (D331, [`FeedCursor::accept_silent`]).
    silent_ok: bool,
}

#[derive(Debug)]
struct Cursor {
    slot: usize,
    epoch: u32,
    session: u64,
    dec: FrameDecoder,
    /// Segment offset of the frame to feed next.
    frame: u64,
    /// Just past the last complete record (where reading resumes after a stop).
    last_end: u64,
}

impl fmt::Debug for FeedCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FeedCursor")
            .field("stream", &self.stream)
            .field("path", &self.path)
            .field("cursor", &self.cur)
            .finish_non_exhaustive()
    }
}

impl FeedCursor {
    /// Opens `stream` read-only, positioned at `at`: a record boundary (a record's start or
    /// end, as [`Step::Record`] reports them), or [`Lsn::default`] for the oldest segment in
    /// the file. A position whose segment is not in the file reads as [`Step::Gone`].
    pub fn open(
        vfs: &VfsRef,
        db_path: &Path,
        stream: StreamId,
        db_id: [u8; 16],
        at: Lsn,
    ) -> Result<FeedCursor> {
        let path = stream_path(db_path, stream);
        let file = vfs.open(&path, OpenOptions::read())?;
        let grid = Grid::read(&file, stream, db_id)?;
        let mut this = FeedCursor {
            file,
            path,
            stream,
            db_id,
            grid,
            cur: None,
            stopped: false,
            marks: None,
            short_load: false,
            #[cfg(test)]
            reads: (0, 0),
            chunk: Vec::new(),
            chunk_slot: usize::MAX,
            chunk_start: 0,
            fresh_end: 0,
            tail_window: false,
            deferred: None,
            unchained: None,
            silent_ok: false,
        };
        this.cur = this.place(at);
        Ok(this)
    }

    /// The cursor at `at` in the grid as read, or `None` where its segment isn't there.
    fn place(&self, at: Lsn) -> Option<Cursor> {
        let grid = self.grid.as_ref()?;
        let (slot, epoch, offset) = grid.start(at)?;
        let session = grid.headers[slot].map_or(0, |h| h.feed_session);
        Some(Cursor {
            slot,
            epoch,
            session,
            dec: FrameDecoder::new(epoch, offset),
            frame: offset - offset % FRAME,
            last_end: offset,
        })
    }

    /// Follows the writer's head mark for this stream (`marks`, from the [`WalStream`]
    /// writing it, so in the writer's process only). A stop in the segment the head names
    /// then reads no segment headers: the head segment has no successor and isn't
    /// recyclable, and the writer moves the head ([`FeedMarks::head`], Release) before the
    /// successor's header or any record in it is written. So a cursor that loads the head
    /// after reading to a stop and finds its own epoch has read every record in the stream
    /// that was written before it loaded the frontier (M1). A reader process, with no
    /// marks, reads the headers at every stop.
    ///
    /// [`WalStream`]: crate::WalStream
    pub fn follow_head(&mut self, marks: Arc<FeedMarks>) {
        self.marks = Some(marks);
    }

    /// Takes feed-silent batches' mark (D331, ICR 0141); without it a marked batch is
    /// corrupt. The engine's change feed takes it and checks `incompat` bit 3 itself where it
    /// looks at each batch (a writer may set the bit after the cursor opened). The cursor only
    /// decodes the mark: whether a silent commit is delivered is its reader's call.
    pub fn accept_silent(&mut self, ok: bool) {
        self.silent_ok = ok;
    }

    /// The stream's segments as their headers were last read, by epoch: `(epoch,
    /// prev_epoch, feed_session)` (FORMAT §10.2). A segment whose `prev_epoch` is 0 or whose
    /// epoch isn't one above it is the first of an open: a reopened stream starts above
    /// every epoch it saw (rule 2), a rollover one above (rule 1).
    pub fn segments(&self) -> Vec<(u32, u32, u64)> {
        let mut out: Vec<(u32, u32, u64)> = self
            .grid
            .iter()
            .flat_map(|g| g.headers.iter().flatten())
            .map(|h| (h.epoch, h.prev_epoch, h.feed_session))
            .collect();
        out.sort_unstable();
        out
    }

    /// Whether the cursor's last stop needs a second look before it's trusted (#2279): a
    /// segment with no successor though a later one is on disk. A reader that would
    /// otherwise not read this stream again until new records arrive reads it again soon.
    pub fn rechecking(&self) -> bool {
        self.unchained.is_some()
    }

    /// The epoch of the segment the cursor is in (0 once it is gone).
    pub fn epoch(&self) -> u32 {
        self.cur.as_ref().map_or(0, |c| c.epoch)
    }

    /// Where the cursor is: just past the last record it returned (or where it opened).
    pub fn position(&self) -> Lsn {
        self.cur
            .as_ref()
            .map_or(Lsn::default(), |c| Lsn::new(c.epoch, c.last_end as u32))
    }

    /// Moves the cursor to `at`, a record boundary in this stream that a cursor read up to
    /// before, without reading or checking the records between (#1827: a feed reader
    /// passing over records it indexed on an earlier read). They were checked when first
    /// read, and a record below the readable end doesn't change while its segment is in the
    /// file. `at` may be in a later segment than the cursor's. Returns `false`, the cursor
    /// then gone as [`Step::Gone`] reads, once `at`'s segment isn't in the file (recycled).
    ///
    /// Nothing is read unless `at`'s segment isn't in the headers as last read, which are
    /// then read again. The cached frames are dropped: past where this cursor decoded, they
    /// may have been read before the writer finished them.
    pub fn skip_to(&mut self, at: Lsn) -> Result<bool> {
        if self.cur.is_none() {
            return Ok(false);
        }
        self.chunk_slot = usize::MAX;
        self.stopped = false;
        let mut placed = self.place(at);
        if placed.is_none() {
            self.grid = Grid::read(&self.file, self.stream, self.db_id)?;
            #[cfg(test)]
            {
                self.reads.0 += 1;
            }
            placed = self.place(at);
        }
        self.cur = placed;
        Ok(self.cur.is_some())
    }

    /// Where the successor of segment `epoch` says it ends, as the headers were last read.
    fn cut_of(&self, epoch: u32) -> Option<u64> {
        self.grid.as_ref().and_then(|g| cut_of_grid(g, epoch))
    }

    fn segment_size(&self) -> u64 {
        self.grid.as_ref().map_or(0, |g| g.segment_size)
    }

    /// Makes sure `chunk` holds the frame at `frame` of `slot`.
    fn load(&mut self, slot: usize, frame: u64) -> Result<()> {
        let have = self.chunk_slot == slot
            && frame >= self.chunk_start
            && frame + FRAME <= self.chunk_start + self.chunk.len() as u64;
        // Cached: decoded from as far as `fresh_end`, and the decoder asks (`Within::More`)
        // when a fragment reaches past it. A resume's frame (#1901) is current up to where the
        // cursor stopped, so its first load reads only a window past that: to the next 4 KiB
        // page, at least 512 bytes on.
        if have && self.fresh_end >= frame {
            if self.tail_window {
                self.tail_window = false;
                let window = (self.fresh_end + TAIL_MIN).next_multiple_of(TAIL_PAGE);
                return self.read_tail(slot, window.min(frame + FRAME));
            }
            return Ok(());
        }
        let segment_size = self.segment_size();
        let frames = if std::mem::take(&mut self.short_load) {
            1
        } else {
            CHUNK_FRAMES
        };
        let len = (frames * FRAME).min(segment_size - frame) as usize;
        self.chunk.resize(len, 0);
        self.file
            .read_at(&mut self.chunk, slot as u64 * segment_size + frame)?;
        #[cfg(test)]
        {
            self.reads.1 += len as u64;
        }
        self.chunk_slot = slot;
        self.chunk_start = frame;
        self.fresh_end = frame + len as u64;
        Ok(())
    }

    /// Reads `chunk`'s current frame from `fresh_end` to `to` (both in it), making them fresh.
    fn read_tail(&mut self, slot: usize, to: u64) -> Result<()> {
        let from = self.fresh_end;
        if to > from {
            let at = (from - self.chunk_start) as usize;
            let len = (to - from) as usize;
            let pos = slot as u64 * self.segment_size() + from;
            self.file.read_at(&mut self.chunk[at..at + len], pos)?;
            #[cfg(test)]
            {
                self.reads.1 += len as u64;
            }
            self.fresh_end = to;
        }
        Ok(())
    }

    /// After a stop: reads the headers again and checks the cursor's segment is still where
    /// it was. Returns `false` once it is gone.
    fn refresh(&mut self) -> Result<bool> {
        let Some(cur) = &self.cur else {
            return Ok(false);
        };
        let (slot, epoch) = (cur.slot, cur.epoch);
        self.grid = Grid::read(&self.file, self.stream, self.db_id)?;
        #[cfg(test)]
        {
            self.reads.0 += 1;
        }
        self.short_load = true;
        let here = self
            .grid
            .as_ref()
            .and_then(|g| g.headers.get(slot).copied().flatten())
            .is_some_and(|h| h.epoch == epoch);
        if !here {
            // Cached frames may predate a rewrite of the slot.
            self.chunk_slot = usize::MAX;
            self.cur = None;
        }
        // Still here: the cached frames are this segment's, current up to `fresh_end`, which
        // a resume keeps (#1901).
        Ok(here)
    }

    /// The segment stopped at `stop`: moves to its successor if one is on disk. A successor
    /// naming an earlier end means a recovery cut the segment before `stop` ([`Step::Cut`]);
    /// a later one, that synced data was lost (corrupt).
    fn chain(&mut self, epoch: u32, stop: u64) -> Result<Chained> {
        let Some(grid) = self.grid.as_ref() else {
            return Ok(Chained::No);
        };
        let mut successors = grid
            .headers
            .iter()
            .enumerate()
            .filter_map(|(i, h)| h.filter(|h| h.prev_epoch == epoch).map(|h| (i, h)));
        let (slot, h) = match (successors.next(), successors.next()) {
            (None, _) => {
                // #2279: no successor, though a later segment's header is on disk. Headers
                // land in epoch order (the successor's is written before the next rollover
                // makes a later one, which stays held until a sync covers it: perf2 on
                // #2287), so the segment that followed this one is gone: a truncated or
                // overwritten slot. Seen once, it's a stop for now, as #1370's short stop is,
                // since the grid isn't read atomically: a read straddling two rollovers can
                // see the later header and not the successor's. The next look, after the
                // headers are read again, is corruption, never a silent end. (Retention
                // recycling the successor first is the reader's to tell, by its floor.)
                let later = grid.headers.iter().flatten().any(|h| h.epoch > epoch);
                if !later {
                    self.unchained = None;
                } else if self.unchained == Some(epoch) {
                    return Err(crate::Error::ChainBroken { epoch });
                } else {
                    self.unchained = Some(epoch);
                }
                return Ok(Chained::No);
            }
            (Some(s), None) => s,
            (Some(_), Some(_)) => {
                return Err(crate::stream::corrupt(
                    "wal segment chain: several successors",
                ));
            }
        };
        if u64::from(h.prev_end) < stop {
            return Ok(Chained::Cut);
        }
        if u64::from(h.prev_end) != stop {
            // Short of the successor's end: the frames past `stop` may have been read while
            // they were being written (a torn read; the successor landed in between). Read
            // again from here first, once (#1370). By M1 a torn read only hits records past
            // the frontier the feed loaded before reading, so stopping here skips nothing.
            // The same short stop on the second look is data a sync covered and lost.
            if self.deferred != Some((epoch, stop)) {
                self.deferred = Some((epoch, stop));
                return Ok(Chained::No);
            }
            return Err(crate::stream::corrupt(
                "wal segment chain: predecessor end mismatch",
            ));
        }
        self.deferred = None;
        self.unchained = None;
        self.cur = Some(Cursor {
            slot,
            epoch: h.epoch,
            session: h.feed_session,
            dec: FrameDecoder::new(h.epoch, FRAME),
            frame: FRAME,
            last_end: FRAME,
        });
        Ok(Chained::Moved)
    }

    /// The next record, or where reading stops for now ([`Step::End`]) or for good
    /// ([`Step::Gone`]).
    pub fn step(&mut self) -> Result<Step<'_>> {
        if self.stopped {
            // Resuming: the frame stopped in is read again, from the file, since the
            // writer may have added to it. The headers are not: a recycled slot's frames
            // carry another epoch and read as a stop, which reads them (below), and a
            // successor is looked for at the stop too.
            self.stopped = false;
            // Its bytes up to where the cursor stopped are kept (#1901): only the tail is read
            // again. Without the frame cached, the frame is read whole, as before.
            match &self.cur {
                Some(cur)
                    if self.chunk_slot == cur.slot
                        && cur.frame >= self.chunk_start
                        && cur.frame + FRAME <= self.chunk_start + self.chunk.len() as u64 =>
                {
                    self.fresh_end = self.fresh_end.min(cur.last_end).max(cur.frame);
                    self.tail_window = true;
                }
                _ => {
                    self.chunk_slot = usize::MAX;
                    self.short_load = true;
                }
            }
        }
        loop {
            let Some(cur) = &self.cur else {
                return Ok(Step::Gone);
            };
            let (slot, epoch, frame, last_end) = (cur.slot, cur.epoch, cur.frame, cur.last_end);
            // A successor already on disk names where this segment ends. Past it, any frame
            // still here is one a power loss left after the recovery cut it (simp724's C1 on
            // #1328): CRC-valid, but discarded, and its seqnos may be reused. A cursor there
            // (a token resumed past the cut) has lost what it read, so it is cut before
            // reading anything more.
            let cut = self.cut_of(epoch);
            if cut.is_some_and(|c| last_end > c) {
                self.cur = None;
                return Ok(Step::Cut);
            }
            let stop = if frame >= self.segment_size() {
                Some(last_end)
            } else {
                self.load(slot, frame)?;
                let at = (frame - self.chunk_start) as usize;
                let bytes = &self.chunk[at..at + FRAME_SIZE];
                // `load` left the frame fresh at least to its start.
                let fresh = (self.fresh_end - frame) as usize;
                let cur = self.cur.as_mut().expect("checked above");
                let decoded = match cur.dec.decode_within(bytes, fresh)? {
                    Within::Decoded(d) => d,
                    // A fragment reaches past what was read again: the rest of the frame.
                    Within::More => {
                        self.read_tail(slot, frame + FRAME)?;
                        continue;
                    }
                };
                let cur = self.cur.as_mut().expect("checked above");
                match decoded {
                    Some(Decoded::Record { offset }) if cut.is_some_and(|c| offset >= c) => {
                        // A frame past the cut (above): never delivered.
                        self.cur = None;
                        return Ok(Step::Cut);
                    }
                    Some(Decoded::Record { offset }) => {
                        let len = cur.dec.record().len();
                        let end = offset + FrameEncoder::new(epoch, offset).encoded_len(len) as u64;
                        cur.last_end = end;
                        // The resume position, not the fragment's offset: see `Step::Record`.
                        let start = Lsn::new(epoch, last_end as u32);
                        let session = cur.session;
                        let cur = self.cur.as_ref().expect("checked above");
                        let record = WalRecord::decode_with(cur.dec.record(), self.silent_ok)?;
                        return Ok(Step::Record {
                            start,
                            end: Lsn::new(epoch, end as u32),
                            session,
                            record,
                        });
                    }
                    Some(Decoded::Stop { offset }) => Some(offset),
                    None => {
                        cur.frame += FRAME;
                        None
                    }
                }
            };
            let Some(stop) = stop else { continue };
            // The segment's valid data ends at `stop` for now: a successor on disk takes
            // over, else this is the readable end. Read the headers first: the successor
            // may have been written since they were read, or the slot recycled. Not in the
            // head segment, in the writer's process (`follow_head`): loaded after the
            // frames, a head still at this epoch means no successor had been started.
            let at_head = self.marks.as_ref().is_some_and(|m| m.head() == epoch);
            if !at_head && !self.refresh()? {
                return Ok(Step::Gone);
            }
            match self.chain(epoch, stop)? {
                Chained::Moved => continue,
                Chained::Cut => {
                    self.cur = None;
                    return Ok(Step::Cut);
                }
                Chained::No => {}
            }
            // Not moved: resume just past the last complete record next time. Every re-decode of
            // this segment after a stop comes back through `stopped`'s resume, which trusts the
            // cached frame only below `last_end` (#1901), so a deferred stop's second look
            // (#1370) reads the gap fresh rather than stopping again on bytes read before it.
            let cur = self.cur.as_mut().expect("refresh kept it");
            cur.dec = FrameDecoder::new(epoch, cur.last_end);
            cur.frame = cur.last_end - cur.last_end % FRAME;
            self.stopped = true;
            return Ok(Step::End);
        }
    }
}

#[cfg(test)]
mod read_tests {
    use super::*;
    use crate::{Wal, WalOptions, WalStream};
    use pigeonhole_format::wal::BatchBuilder;
    use pigeonhole_format::{Durability, FamilyId, Kind, TableId};
    use pigeonhole_io::sim::SimVfs;

    const DB_ID: [u8; 16] = [0xAB; 16];

    fn db() -> &'static Path {
        Path::new("/db/data.phdb")
    }

    /// A segment of `frames` frames, and 8 retained so the cursor's segments stay.
    fn stream(vfs: &VfsRef, frames: u64) -> WalStream {
        let o = WalOptions {
            segment_size: frames * FRAME,
            spare_segments: 2,
            retain_segments: 8,
            feed_session: 0xfeed,
            ..WalOptions::default()
        };
        WalStream::create(vfs, db(), StreamId(0), DB_ID, o).unwrap()
    }

    /// Appends seqno `seqno` with a `value_len`-byte value, synced.
    fn append(wal: &mut WalStream, seqno: u64, value_len: usize) {
        let value = vec![seqno as u8; value_len];
        let mut b = BatchBuilder::new();
        b.push(
            TableId(1),
            FamilyId(2),
            Kind::Put,
            b"row",
            b"q",
            Some(seqno),
            &value,
        )
        .unwrap();
        let record = WalRecord::Batch {
            seqno,
            commit_ts: seqno,
            batch: b.batch(),
        };
        wal.append(&record, Durability::GroupSync).unwrap();
        wal.sync().unwrap();
    }

    /// The seqnos up to the readable end.
    fn drain(c: &mut FeedCursor) -> Vec<u64> {
        let mut got = Vec::new();
        loop {
            match c.step().unwrap() {
                Step::Record {
                    record: WalRecord::Batch { seqno, .. },
                    ..
                } => got.push(seqno),
                Step::End => return got,
                other => panic!("{other:?}"),
            }
        }
    }

    /// #2279: a segment between the floor and the head whose successor's slot was zeroed (a
    /// truncation by a racing allocate), with later segments still on disk. The cursor reads
    /// the segment, stops at its end once (a grid read may straddle two rollovers),
    /// asks to be read again soon, and on the next look reports the chain broken there,
    /// never a silent end. An intact chain, and the head, are never reported.
    #[test]
    fn a_cursor_reports_a_chain_broken_after_its_segment_instead_of_waiting_there() {
        let vfs: VfsRef = SimVfs::new(2279);
        let mut wal = stream(&vfs, 4);
        // 40 KiB records to a 128 KiB segment: several epochs.
        for seqno in 1..=10 {
            append(&mut wal, seqno, 40 << 10);
        }
        let seg = 4 * FRAME;
        drop(wal);
        let epochs = |vfs: &VfsRef| {
            let c = FeedCursor::open(vfs, db(), StreamId(0), DB_ID, Lsn::default()).unwrap();
            c.segments().iter().map(|s| s.0).collect::<Vec<_>>()
        };
        let all = epochs(&vfs);
        assert!(
            all.len() >= 3 && all.iter().copied().eq(1..=all.len() as u32),
            "{all:?}"
        );
        let without_2: Vec<u32> = all.iter().copied().filter(|&e| e != 2).collect();
        // An intact chain reads through, and its head is never a broken chain.
        let mut c = FeedCursor::open(&vfs, db(), StreamId(0), DB_ID, Lsn::default()).unwrap();
        assert_eq!(drain(&mut c), (1..=10).collect::<Vec<_>>());
        assert!(!c.rechecking());
        assert!(matches!(c.step().unwrap(), Step::End));
        // Zero the slot epoch 2 is in, as the truncation left it.
        let file = vfs
            .open(
                &stream_path(db(), StreamId(0)),
                OpenOptions::read_write_create(),
            )
            .unwrap();
        let zeros = vec![0u8; seg as usize];
        let mut found = false;
        for slot in 0..8u64 {
            let mut was = vec![0u8; seg as usize];
            if file.read_at(&mut was, slot * seg).is_err() {
                break;
            }
            file.write_at(&zeros, slot * seg).unwrap();
            if epochs(&vfs) == without_2 {
                found = true;
                break;
            }
            file.write_at(&was, slot * seg).unwrap();
        }
        assert!(found, "epoch 2's slot");
        let mut c = FeedCursor::open(&vfs, db(), StreamId(0), DB_ID, Lsn::default()).unwrap();
        let first = drain(&mut c);
        assert!(
            !first.is_empty() && first.iter().all(|&s| s <= 3),
            "{first:?}"
        );
        assert!(c.rechecking(), "the stop asks for a second look");
        match c.step() {
            Err(crate::Error::ChainBroken { epoch: 1 }) => {}
            other => panic!("{other:?}"),
        }
    }

    /// D327 (feed1248's S1 on #1925): a cursor over a hand-written pad. Records appended
    /// through a stream, then `[pad, record]` written straight into the segment past them,
    /// as the writer will frame them (nothing writes a pad before D327's writer PR). The
    /// cursor reads the padded record in order, reporting its resume position before the pad
    /// (its fragment starts past it); a cursor
    /// opened at the record before's end or at the padded record's start reads it; and a
    /// pad whose record isn't written yet (a live tail seen between the pad's page and the
    /// record's) stops at the last record's end, then resumes to the record once it is; and a
    /// cursor moved by `skip_to` to the pre-pad end steps over the pad to it (#1827).
    #[test]
    fn a_cursor_steps_over_a_pad_and_resumes_on_either_side_of_it() {
        // The padded record's bytes, framed from the stream's end (the first segment is
        // slot 0, at the file's start).
        let record = |seqno: u64| {
            let mut b = BatchBuilder::new();
            b.push(
                TableId(1),
                FamilyId(2),
                Kind::Put,
                b"row",
                b"q",
                Some(seqno),
                b"v",
            )
            .unwrap();
            let mut out = Vec::new();
            WalRecord::Batch {
                seqno,
                commit_ts: seqno,
                batch: b.batch(),
            }
            .encode(&mut out);
            out
        };
        for unit in [4096usize, FRAME as usize] {
            let vfs: VfsRef = SimVfs::new(10);
            let mut wal = stream(&vfs, 64);
            append(&mut wal, 1, 8);
            append(&mut wal, 2, 8);
            let tail = wal.written();
            drop(wal);
            let mut enc = FrameEncoder::new(tail.epoch(), u64::from(tail.offset()));
            let mut pad = Vec::new();
            let pad_len = enc.pad(unit, &mut pad);
            assert!(pad_len > 0);
            let mut rec = Vec::new();
            let rec_end = enc.encode(&record(3), &mut rec);
            let rec_start = u64::from(tail.offset()) + pad_len as u64;
            assert_eq!(rec_start % unit as u64, 0, "{unit}");
            let file = vfs
                .open(
                    &stream_path(db(), StreamId(0)),
                    OpenOptions::read_write_create(),
                )
                .unwrap();
            // (c) The pad alone: the live tail stops at the last record's end.
            file.write_at(&pad, u64::from(tail.offset())).unwrap();
            let mut c = FeedCursor::open(&vfs, db(), StreamId(0), DB_ID, Lsn::default()).unwrap();
            assert_eq!(drain(&mut c), [1, 2], "{unit}");
            assert_eq!(c.position(), tail, "stopped before the pad");
            // Then the record: the same cursor resumes over the pad to it.
            file.write_at(&rec, rec_start).unwrap();
            match c.step().unwrap() {
                Step::Record {
                    start,
                    end,
                    record: WalRecord::Batch { seqno: 3, .. },
                    ..
                } => {
                    // `start` is the resume position, before the pad (a power loss that took
                    // the record cuts the log there too, #1929's feed_model sweep).
                    assert_eq!(start, tail, "{unit}");
                    assert_eq!(end, Lsn::new(tail.epoch(), rec_end as u32));
                }
                other => panic!("{unit}: {other:?}"),
            }
            assert!(drain(&mut c).is_empty());
            // (a) A fresh cursor reads all three in order.
            let mut c = FeedCursor::open(&vfs, db(), StreamId(0), DB_ID, Lsn::default()).unwrap();
            assert_eq!(drain(&mut c), [1, 2, 3], "{unit}");
            // (b) Opened at the record before's end (before the pad) or at the padded
            // record's start (past it), a cursor reads it.
            for at in [tail, Lsn::new(tail.epoch(), rec_start as u32)] {
                let mut c = FeedCursor::open(&vfs, db(), StreamId(0), DB_ID, at).unwrap();
                assert_eq!(drain(&mut c), [3], "{unit} from {at:?}");
            }
            // (d) A cursor moved with `skip_to` to the record before's end (#1827's skip index
            // jumps to a chunk's end, before the next record's pad) steps over the pad to it.
            let mut c = FeedCursor::open(&vfs, db(), StreamId(0), DB_ID, Lsn::default()).unwrap();
            assert!(c.skip_to(tail).unwrap(), "{unit}");
            match c.step().unwrap() {
                Step::Record {
                    start,
                    record: WalRecord::Batch { seqno: 3, .. },
                    ..
                } => assert_eq!(start, tail, "{unit}"),
                other => panic!("{unit}: {other:?}"),
            }
        }
    }

    /// D310 PR 5b (the subscriber cost on the AX102): a stop reads the segment headers once,
    /// not on resuming and again at the stop. A resume reads only past where it stopped, a
    /// window to the next 4 KiB page at least 512 bytes on (#1901: it was the whole 32 KiB
    /// frame, half of a hub thread in g111), not a frame or a 1 MiB chunk. Without the
    /// writer's marks (a reader process) every stop reads the headers.
    #[test]
    fn a_stop_reads_the_headers_once_and_a_resume_only_the_tail() {
        let vfs: VfsRef = SimVfs::new(5);
        let mut wal = stream(&vfs, 64);
        append(&mut wal, 1, 8);
        let mut c = FeedCursor::open(&vfs, db(), StreamId(0), DB_ID, Lsn::default()).unwrap();
        assert_eq!(drain(&mut c), [1]);
        for _ in 0..10 {
            let before = c.reads;
            assert!(drain(&mut c).is_empty());
            assert_eq!(c.reads.0 - before.0, 1, "one header read per idle stop");
            let tail = c.reads.1 - before.1;
            assert!(
                (TAIL_MIN..=TAIL_MIN + TAIL_PAGE).contains(&tail),
                "a resume read {tail} bytes: one tail window, not a frame"
            );
        }
        for s in 2..=4 {
            append(&mut wal, s, 8);
        }
        let before = c.reads;
        assert_eq!(drain(&mut c), [2, 3, 4]);
        assert_eq!(
            c.reads.0 - before.0,
            1,
            "one header read at the stop after records"
        );
    }

    /// #1901: a record that runs past a resume's tail window is read whole: the decoder asks
    /// for more rather than stopping on the cached bytes past the window (zeros when they were
    /// read, the record now), and the rest of the frame is read once. A small record after it
    /// costs one window again.
    #[test]
    fn a_resume_reads_a_record_past_its_tail_window_whole() {
        let vfs: VfsRef = SimVfs::new(9);
        let mut wal = stream(&vfs, 64);
        append(&mut wal, 1, 8);
        let mut c = FeedCursor::open(&vfs, db(), StreamId(0), DB_ID, Lsn::default()).unwrap();
        assert_eq!(drain(&mut c), [1]);
        // Cached past the stop: the frame as it was, zeros after record 1.
        assert!(drain(&mut c).is_empty());
        // A record of 12 KB starts right where the cursor stopped: past any window.
        append(&mut wal, 2, 12_000);
        let before = c.reads;
        assert_eq!(drain(&mut c), [2], "read whole, not stopped at the window");
        let read = c.reads.1 - before.1;
        assert!(
            read > TAIL_PAGE && read <= FRAME,
            "the window, then the rest of the frame once: {read} bytes"
        );
        append(&mut wal, 3, 8);
        let before = c.reads;
        assert_eq!(drain(&mut c), [3]);
        let n = c.reads.1 - before.1;
        assert!(
            n <= TAIL_MIN + TAIL_PAGE,
            "one window for a small record: {n} bytes, {} header reads, at {:?}",
            c.reads.0 - before.0,
            c.position()
        );
    }

    /// With the writer's marks (`follow_head`), a stop in the head segment reads no headers,
    /// idle or with new records.
    #[test]
    fn a_cursor_following_the_head_reads_no_headers_in_the_head_segment() {
        let vfs: VfsRef = SimVfs::new(6);
        let mut wal = stream(&vfs, 64);
        append(&mut wal, 1, 8);
        let mut c = FeedCursor::open(&vfs, db(), StreamId(0), DB_ID, Lsn::default()).unwrap();
        c.follow_head(wal.feed_marks().unwrap());
        assert_eq!(drain(&mut c), [1]);
        let before = c.reads;
        for _ in 0..10 {
            assert!(drain(&mut c).is_empty());
        }
        for s in 2..=4 {
            append(&mut wal, s, 8);
        }
        assert_eq!(drain(&mut c), [2, 3, 4]);
        assert_eq!(c.reads.0, before.0, "no header read in the head segment");
    }

    /// perf287's S2 on #1450: a cursor following the head across rollovers (a 20 KB record
    /// per 32 KB frame, 4 frames a segment) reads every record once, in order, and reads
    /// the headers only at the stops where the writer had moved on: never more than once
    /// per stop, and not at all at the stops in the head segment.
    #[test]
    fn a_cursor_following_the_head_chains_across_rollovers() {
        let vfs: VfsRef = SimVfs::new(7);
        let mut wal = stream(&vfs, 4);
        wal.spares().prepare(2).unwrap();
        let mut c = FeedCursor::open(&vfs, db(), StreamId(0), DB_ID, Lsn::default()).unwrap();
        c.follow_head(wal.feed_marks().unwrap());
        let (mut seen, mut seqno) = (Vec::new(), 1);
        for round in 0..10 {
            for _ in 0..3 {
                append(&mut wal, seqno, 20_000);
                seqno += 1;
            }
            let before = c.reads.0;
            seen.extend(drain(&mut c));
            assert_eq!(seen, (1..seqno).collect::<Vec<_>>(), "round {round}");
            assert_eq!(
                c.epoch(),
                wal.written().epoch(),
                "round {round}: at the head"
            );
            // Each segment passed is one stop that read the headers (and chained).
            assert!(
                c.reads.0 - before <= 3,
                "round {round}: {}",
                c.reads.0 - before
            );
            let before = c.reads.0;
            assert!(drain(&mut c).is_empty());
            assert_eq!(
                c.reads.0, before,
                "round {round}: idle at the head reads none"
            );
            wal.spares().prepare(2).unwrap();
        }
        assert!(wal.written().epoch() > 5, "the stream rolled over");
    }

    /// #1827: a cursor moved to a record boundary another cursor reported, in its own
    /// segment or a later one, reads on from there. (A skip into a recycled segment is the
    /// engine's `it::feed_reader` T3.)
    #[test]
    fn a_skip_reads_on_from_a_boundary_in_this_or_a_later_segment() {
        let vfs: VfsRef = SimVfs::new(8);
        // 20 KB records, one a 32 KB frame and 4 frames a segment: 3 records a segment.
        let mut wal = stream(&vfs, 4);
        wal.spares().prepare(4).unwrap();
        for seqno in 1..=9 {
            append(&mut wal, seqno, 20_000);
        }
        let mut first = FeedCursor::open(&vfs, db(), StreamId(0), DB_ID, Lsn::default()).unwrap();
        let mut ends = vec![first.position()];
        loop {
            match first.step().unwrap() {
                Step::Record { end, .. } => ends.push(end),
                Step::End => break,
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(ends.len(), 10);
        assert_ne!(
            ends[1].epoch(),
            ends[7].epoch(),
            "the records span segments"
        );
        let mut c = FeedCursor::open(&vfs, db(), StreamId(0), DB_ID, Lsn::default()).unwrap();
        // Within the first segment: past seqno 1, to 2.
        assert!(c.skip_to(ends[1]).unwrap());
        assert_eq!(
            drain(&mut c).first(),
            Some(&2),
            "read on from the boundary after 1"
        );
        // Back to the start's segment, then ahead into a later one: past 7, to 8 and 9.
        let mut c = FeedCursor::open(&vfs, db(), StreamId(0), DB_ID, Lsn::default()).unwrap();
        assert!(c.skip_to(ends[7]).unwrap());
        assert_eq!(drain(&mut c), [8, 9]);
    }
}
