use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};

use pigeonhole_compaction::ValuePredicate;
use pigeonhole_format::Kind;
use pigeonhole_format::value::{ValueRef, ValueTag, encode_value};
use pigeonhole_format::wal::{BatchBuilder, BatchRef};
use pigeonhole_format::{Durability, FamilyId, TableId, Timestamp};
use pigeonhole_runtime::{Notifier, SlotCache, Waiter, completion, completion_from};

use crate::engine::Inner;
use crate::{CellData, CommitInfo, Error, Snapshot};

/// A whole-row delete recorded in a batch, expanded to one family marker per family of the
/// table when the batch is submitted (decision D10; the batch does not know the catalog).
#[derive(Debug, Clone)]
pub(crate) struct RowDelete {
    pub table: TableId,
    pub row: Vec<u8>,
    pub ts: Option<Timestamp>,
}

/// The timestamp of a counter family's counter (decision D179): a put or merge operand
/// without an explicit timestamp in a `FamilyKind::Counter` family is written here, so all
/// of a counter's increments share one `(column, timestamp)` and combine.
pub const COUNTER_TS: Timestamp = 0;

/// A multi-row write with one durability point. Mutations are encoded on insert in the WAL
/// batch encoding (`pigeonhole_format::wal::BatchBuilder`), so commit never re-encodes.
/// Commit is atomic per row always; across rows it is atomic too (two-phase commit across
/// shards when rows span shards).
///
/// ```
/// use pigeonhole_engine::{FamilyId, TableId, ValueRef, WriteBatch};
///
/// let mut wb = WriteBatch::new();
/// wb.put(TableId(1), FamilyId(1), b"row", b"q", None, ValueRef::Bytes(b"v")).unwrap();
/// wb.merge(TableId(1), FamilyId(2), b"row", b"hits", ValueRef::I64(1)).unwrap();
/// wb.delete_column(TableId(1), FamilyId(1), b"row", b"old", None).unwrap();
/// assert_eq!(wb.len(), 3);
/// wb.clear();
/// assert!(wb.is_empty());
/// ```
#[derive(Debug, Clone)]
pub struct WriteBatch {
    pub(crate) builder: BatchBuilder,
    pub(crate) row_deletes: Vec<RowDelete>,
    /// Scratch for value encoding (kept between calls).
    value_buf: Vec<u8>,
    /// Changes pushed as a primary logged them beside this batch's ordinary writes
    /// ([`push_logged_beside`](Self::push_logged_beside), D336): routed after the ordinary
    /// part is rewritten, then appended to it. `None` on every batch but a tail replay's.
    pub(crate) logged_beside: Option<Box<BatchBuilder>>,
}

/// Bytes a new batch has room for before it grows: a few small mutations (#320).
const INITIAL_BATCH_BYTES: usize = 256;

/// The largest batch whose buffer a thread keeps for its next batch (#320): a thread that
/// once committed a large batch does not hold that much memory for good.
const RECYCLED_BATCH_MAX: usize = 64 << 10;

thread_local! {
    /// A committed batch's buffer, handed back by its shard with the reply ([`Settled`]), for
    /// this thread's next [`WriteBatch`]: a commit's buffer is then neither allocated per
    /// commit nor freed on the shard's thread (#320).
    static RECYCLED_BATCH: std::cell::Cell<Option<BatchBuilder>> =
        const { std::cell::Cell::new(None) };
}

/// Keeps `batch`'s buffer for this thread's next batch, unless it grew large.
fn recycle(batch: Option<BatchBuilder>) {
    if let Some(batch) = batch
        && batch.batch().as_bytes().len() <= RECYCLED_BATCH_MAX
    {
        RECYCLED_BATCH.with(|slot| slot.set(Some(batch)));
    }
}

/// A shard's reply to a single-shard commit: its outcome, and the batch's buffer handed back
/// to the committing side for reuse ([`recycle`]). Cross-shard and internal commits return
/// none.
#[derive(Debug)]
pub(crate) struct Settled {
    pub(crate) info: CommitInfo,
    pub(crate) batch: Option<BatchBuilder>,
}

impl From<CommitInfo> for Settled {
    fn from(info: CommitInfo) -> Self {
        Self { info, batch: None }
    }
}

impl Default for WriteBatch {
    fn default() -> Self {
        let builder = match RECYCLED_BATCH.with(std::cell::Cell::take) {
            Some(mut b) => {
                b.clear();
                b
            }
            None => BatchBuilder::with_capacity(INITIAL_BATCH_BYTES),
        };
        Self {
            builder,
            row_deletes: Vec::new(),
            value_buf: Vec::new(),
            logged_beside: None,
        }
    }
}

/// Refuses what is never a merge operand: a blob pointer, and a vector (D303: a vector
/// family takes puts only, and tag 0x04 never lands outside one).
fn check_operand(operand: ValueRef<'_>) -> crate::Result<()> {
    match operand {
        ValueRef::Blob(_) => Err(Error::InvalidArgument(
            "a blob pointer cannot be a merge operand".to_owned(),
        )),
        ValueRef::Vector(_) => Err(Error::InvalidArgument(
            "a vector cannot be a merge operand: put it into a vector family".to_owned(),
        )),
        _ => Ok(()),
    }
}

impl WriteBatch {
    /// An empty batch.
    pub fn new() -> Self {
        Self::default()
    }

    /// Puts a value. `ts = None` uses the commit timestamp, or [`COUNTER_TS`] in a counter
    /// family (which holds only `i64` values).
    pub fn put(
        &mut self,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
        ts: Option<Timestamp>,
        value: ValueRef<'_>,
    ) -> crate::Result<()> {
        if matches!(value, ValueRef::Blob(_)) {
            return Err(Error::InvalidArgument(
                "a blob pointer cannot be written directly".to_owned(),
            ));
        }
        self.push_value(table, family, Kind::Put, row, qualifier, ts, value)
    }

    /// Appends a put or merge operand. A `Bytes` value is written straight into the batch
    /// (its only copy until the commit routes it, #320); the small typed ones are encoded
    /// first.
    #[allow(clippy::too_many_arguments)]
    fn push_value(
        &mut self,
        table: TableId,
        family: FamilyId,
        kind: Kind,
        row: &[u8],
        qualifier: &[u8],
        ts: Option<Timestamp>,
        value: ValueRef<'_>,
    ) -> crate::Result<()> {
        if let ValueRef::Bytes(payload) = value {
            self.builder.push_tagged(
                table,
                family,
                kind,
                row,
                qualifier,
                ts,
                ValueTag::Bytes as u8,
                payload,
            )?;
            return Ok(());
        }
        self.value_buf.clear();
        encode_value(&mut self.value_buf, value);
        self.builder
            .push(table, family, kind, row, qualifier, ts, &self.value_buf)?;
        Ok(())
    }

    /// Writes a merge operand. In a counter family (`FamilyKind::Counter`) it lands at
    /// [`COUNTER_TS`]; elsewhere at the commit timestamp.
    pub fn merge(
        &mut self,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
        operand: ValueRef<'_>,
    ) -> crate::Result<()> {
        check_operand(operand)?;
        self.push_value(table, family, Kind::Merge, row, qualifier, None, operand)
    }

    /// Writes a merge operand at timestamp `ts`: a bucket of a counter family (decision
    /// D179). Other families refuse it at commit with `InvalidArgument`.
    pub fn merge_at(
        &mut self,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
        ts: Timestamp,
        operand: ValueRef<'_>,
    ) -> crate::Result<()> {
        check_operand(operand)?;
        self.push_value(
            table,
            family,
            Kind::Merge,
            row,
            qualifier,
            Some(ts),
            operand,
        )
    }

    /// Deletes one version.
    pub fn delete_cell(
        &mut self,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
        ts: Timestamp,
    ) -> crate::Result<()> {
        self.builder.push(
            table,
            family,
            Kind::CellDelete,
            row,
            qualifier,
            Some(ts),
            &[],
        )?;
        Ok(())
    }

    /// Deletes all versions of a column at or below `ts` (`None`: the commit timestamp).
    pub fn delete_column(
        &mut self,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
        ts: Option<Timestamp>,
    ) -> crate::Result<()> {
        self.builder
            .push(table, family, Kind::ColumnDelete, row, qualifier, ts, &[])?;
        Ok(())
    }

    /// Deletes a family within a row at or below `ts`.
    pub fn delete_family(
        &mut self,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        ts: Option<Timestamp>,
    ) -> crate::Result<()> {
        self.builder
            .push(table, family, Kind::FamilyDelete, row, &[], ts, &[])?;
        Ok(())
    }

    /// Deletes a whole row: one family marker per family of the table (decision D10).
    pub fn delete_row(
        &mut self,
        table: TableId,
        row: &[u8],
        ts: Option<Timestamp>,
    ) -> crate::Result<()> {
        if row.len() > pigeonhole_format::key::MAX_KEY_PART {
            return Err(Error::KeyTooLarge);
        }
        self.row_deletes.push(RowDelete {
            table,
            row: row.to_vec(),
            ts,
        });
        Ok(())
    }

    /// Appends one mutation exactly as a primary logged it (D315 PR 3: a replica's apply):
    /// its kind, explicit timestamp and stored value (tag byte first, as the feed delivers
    /// it; empty for deletes). The batch is then routed as logged: counter writes aren't
    /// prepared and HLL or bloom inputs aren't converted again, and a merge may carry its
    /// timestamp in any family. Not for a batch that also holds ordinary writes: the first
    /// call marks the whole batch. Not part of the stable API.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn push_logged(
        &mut self,
        table: TableId,
        family: FamilyId,
        kind: Kind,
        row: &[u8],
        qualifier: &[u8],
        ts: Timestamp,
        stored: &[u8],
    ) -> crate::Result<()> {
        self.builder.mark_logged();
        self.builder
            .push(table, family, kind, row, qualifier, Some(ts), stored)?;
        Ok(())
    }

    /// A logged batch of `builder`'s mutations, kept exactly as they are, timestamps
    /// unstamped included (D338's conversion, ICR 0149): routed as a logged batch, never
    /// rewritten, a `None` timestamp stamped at the share's decide as on the primary (perf2).
    pub(crate) fn from_logged(mut builder: BatchBuilder) -> Self {
        builder.mark_logged();
        Self {
            builder,
            ..Self::default()
        }
    }

    /// Appends one change exactly as a primary logged it, **beside** the batch's ordinary
    /// writes (D336, ICR 0147): its kind, explicit timestamp and stored value, as
    /// [`push_logged`](Self::push_logged) takes them, but without marking the batch logged.
    /// An old owner's tail commit replayed into a partition's new owner mixes the two in one
    /// transaction: its plain changes exactly as logged, its text and vector index writes
    /// through the indexes' own paths.
    ///
    /// The commit routes the ordinary writes as any batch's (row deletes expanded, counter
    /// writes prepared, HLL and bloom inputs converted), then appends these after them,
    /// checked as a logged batch's are and never rewritten. So in one commit, where an
    /// ordinary write and one of these write the same cell at the same timestamp, this one
    /// wins (D34's last mutation), a row delete's family delete at the commit's timestamp
    /// included. An ordinary write without a timestamp takes the clock, which may be below
    /// this change's: the timestamp floor isn't raised to it, as for
    /// [`Engine::commit_logged`](crate::Engine::commit_logged); the caller decides. The batch
    /// stays an ordinary one: a replica refuses it, and so do `commit_logged` and
    /// `apply_replicated` (`InvalidArgument`). Not for a batch [`push_logged`] marked
    /// (`InvalidArgument` at commit). Not part of the stable API.
    ///
    /// [`push_logged`]: Self::push_logged
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn push_logged_beside(
        &mut self,
        table: TableId,
        family: FamilyId,
        kind: Kind,
        row: &[u8],
        qualifier: &[u8],
        ts: Timestamp,
        stored: &[u8],
    ) -> crate::Result<()> {
        self.logged_beside
            .get_or_insert_with(|| Box::new(BatchBuilder::with_capacity(INITIAL_BATCH_BYTES)))
            .push(table, family, kind, row, qualifier, Some(ts), stored)?;
        Ok(())
    }

    /// Marks the batch feed-silent (D331, ICR 0141): logged, durable and applied as any
    /// commit, replicated to a replica database, but never delivered to a change-feed
    /// subscription. A range move's copy and its source's cleanup write so, as the range's
    /// history isn't new there. The first silent commit sets `incompat` bit 3, which builds
    /// without D331 refuse. On a replica database only a [`push_logged`](Self::push_logged)
    /// batch may carry it (its primary's silent commit). Not part of the stable API.
    #[doc(hidden)]
    pub fn mark_feed_silent(&mut self) {
        self.builder.mark_silent();
    }

    /// Whether [`mark_feed_silent`](Self::mark_feed_silent) marked it.
    #[doc(hidden)]
    pub fn is_feed_silent(&self) -> bool {
        self.builder.is_silent()
    }

    /// Whether it holds a primary's logged mutations ([`push_logged`](Self::push_logged),
    /// D315 PR 3): routed as logged, never converted or prepared again. The mark is the
    /// builder's (`BatchBuilder::is_logged`), in its padding, so the batch doesn't grow.
    pub(crate) fn logged(&self) -> bool {
        self.builder.is_logged()
    }

    /// Mutations so far.
    pub fn len(&self) -> usize {
        self.builder.len()
            + self.row_deletes.len()
            + self.logged_beside.as_ref().map_or(0, |b| b.len())
    }

    /// Whether empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Clears for reuse, keeping allocations.
    pub fn clear(&mut self) {
        self.builder.clear();
        self.row_deletes.clear();
        self.logged_beside = None;
    }

    /// The encoded mutations (row deletes excluded until expanded).
    pub(crate) fn batch(&self) -> BatchRef<'_> {
        self.builder.batch()
    }
}

/// A condition for `Engine::check_and_mutate`, evaluated on the owning shard at the latest
/// seqno.
#[derive(Debug, Clone, PartialEq)]
pub enum Predicate {
    /// The column has a visible version.
    Exists {
        /// Family.
        family: FamilyId,
        /// Qualifier.
        qualifier: Vec<u8>,
    },
    /// The column has no visible version.
    Absent {
        /// Family.
        family: FamilyId,
        /// Qualifier.
        qualifier: Vec<u8>,
    },
    /// The column's latest value matches.
    Value {
        /// Family.
        family: FamilyId,
        /// Qualifier.
        qualifier: Vec<u8>,
        /// Condition.
        predicate: ValuePredicate,
    },
}

/// A commit submitted to its shard(s): what the engine's own blocking commits wait on
/// ([`Submission::wait`]). [`PendingCommit`] wraps it for tickets and async commits, so the
/// blocking path carries nothing of theirs (#523).
#[derive(Debug)]
pub(crate) struct Submission {
    pub(crate) waiter: Waiter<crate::Result<Settled>>,
    /// The engine, for registering an async waker on the global watermark: reached through
    /// the commit's shard's handle, so commits to different shards share no reference count
    /// (D236).
    pub(crate) shared: Arc<crate::engine::ShardRef>,
    /// Whether `wait` may poll before it parks (D198): not for a durable commit, which
    /// waits for a sync. The window is the engine's `commit_spin_nanos`.
    pub(crate) spins: bool,
}

/// A commit submitted to its shard(s) and not yet resolved, or an async commit still
/// waiting for room to submit (D210). The basis of ticket-style commits
/// ([`PendingCommit::wait`]) and async commits (`.await`). Dropping it does not roll back:
/// a submitted commit lands or fails atomically either way; one still waiting writes
/// nothing.
#[derive(Debug)]
#[must_use = "dropping a pending commit does not cancel it, but its result is lost"]
pub struct PendingCommit {
    pub(crate) sub: Submission,
    /// Resolved by the shard; waiting for visibility (async polling).
    pub(crate) resolved: Option<CommitInfo>,
    /// An async commit still waiting for room on its shard (D210): submitted once
    /// admitted. `sub` holds a placeholder waiter meanwhile.
    pub(crate) deferred: Option<Box<Deferred<PendingCommit, crate::Result<Settled>>>>,
}

impl From<Submission> for PendingCommit {
    fn from(sub: Submission) -> Self {
        Self {
            sub,
            resolved: None,
            deferred: None,
        }
    }
}

/// A conditional commit's reply: whether the batch applied, and its commit when it did.
type CheckReply = crate::Result<(bool, Option<CommitInfo>)>;

/// An async commit still waiting for room on its shard (D210): its admission and the
/// submission to run once admitted. The waiting [`PendingCommit`] or [`PendingCheck`] holds
/// it, beside a placeholder waiter whose notifier this keeps unresolved.
pub(crate) struct Deferred<P, R> {
    admit: crate::Admit,
    submit: Box<dyn FnOnce() -> crate::Result<P> + Send + Sync>,
    placeholder: Notifier<R>,
}

impl<P, R> std::fmt::Debug for Deferred<P, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Deferred")
            .field("admit", &self.admit)
            .finish_non_exhaustive()
    }
}

impl<P, R: Send> Deferred<P, R> {
    /// A deferral and the placeholder waiter its pending commit holds until it submits.
    fn new(
        admit: crate::Admit,
        submit: Box<dyn FnOnce() -> crate::Result<P> + Send + Sync>,
    ) -> (Box<Self>, Waiter<R>) {
        let (placeholder, waiter) = completion();
        (
            Box::new(Self {
                admit,
                submit,
                placeholder,
            }),
            waiter,
        )
    }

    /// Submits once admitted: the submission and its admission, whose charge goes to the
    /// submitted commit.
    fn poll_submit(
        slot: &mut Option<Box<Self>>,
        cx: &mut Context<'_>,
    ) -> Poll<(crate::Admit, crate::Result<P>)> {
        let d = slot.as_mut().expect("a deferred commit");
        if d.admit.poll_admit(cx).is_pending() {
            return Poll::Pending;
        }
        let Self {
            admit,
            submit,
            placeholder,
        } = *slot.take().expect("a deferred commit");
        let submitted = submit();
        // Dropped after the submission replaced it: nobody waits on the placeholder.
        drop(placeholder);
        Poll::Ready((admit, submitted))
    }

    /// [`poll_submit`](Self::poll_submit), parking the thread until admitted (a blocking
    /// wait on an async commit that is still waiting for room).
    fn submit_blocking(slot: &mut Option<Box<Self>>) -> (crate::Admit, crate::Result<P>) {
        struct Unpark(std::thread::Thread);
        impl std::task::Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        let waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
        let mut cx = Context::from_waker(&waker);
        loop {
            if let Poll::Ready(r) = Self::poll_submit(slot, &mut cx) {
                return r;
            }
            debug_assert!(
                !pigeonhole_io::in_async_poll(),
                "a commit wait parks inside an async poll (a lost wake, #1226)"
            );
            std::thread::park();
        }
    }
}

thread_local! {
    /// This thread's spare completion slots for its commits (#320): a commit reuses one
    /// instead of allocating its reply slot (and, on macOS, the slot's lock). Freed when the
    /// thread exits.
    static COMMIT_SLOTS: SlotCache<crate::Result<Settled>> = const { SlotCache::new() };
}

/// A commit's completion, reusing one of this thread's spare slots when it has one (#320).
pub(crate) fn commit_completion() -> (
    Notifier<crate::Result<Settled>>,
    Waiter<crate::Result<Settled>>,
) {
    COMMIT_SLOTS
        .try_with(completion_from)
        .unwrap_or_else(|_| completion())
}

impl Drop for Submission {
    fn drop(&mut self) {
        // The shard has released the slot once it replied (or dropped the reply): it goes
        // back to the thread this commit is dropped on, reset.
        let _ = COMMIT_SLOTS.try_with(|c| self.waiter.recycle_into(c));
    }
}

impl PendingCommit {
    /// Blocks until the commit meets its durability level and is visible. The thread parks
    /// while it waits. Fails with [`Error::Closed`] if the database closed before the commit
    /// was written, and with [`Error::OutcomeUnknown`] if it closed, or a shard died (its
    /// thread panicked, or its `EngineShard` was dropped), after the commit may have reached
    /// the WAL but before it was visible: the next open decides it (D227, ICR 0038).
    ///
    /// In application-owned mode a thread that drives a shard must not block: the commit
    /// may need that shard to run (its own group, or any group holding the global
    /// watermark below it, decision D88). On such a thread this returns the result if the
    /// commit is already done and visible, and otherwise fails at once with
    /// [`Error::WouldDeadlock`]: the commit was submitted and will apply, but its outcome
    /// must be awaited from the event loop (poll this future there) or another thread.
    pub fn wait(mut self) -> crate::Result<CommitInfo> {
        // Submitted before a fork: in the child no shard thread will resolve it (#901, M2).
        if forked(&self.sub.shared) {
            return Err(crate::engine::forked());
        }
        if self.deferred.is_some() {
            self = self.submit_deferred_blocking()?;
        }
        self.sub.wait()
    }

    /// A blocking wait on an async commit still waiting for room: parks until admitted,
    /// then submits. Out of line: tickets never wait for room.
    #[cold]
    #[inline(never)]
    fn submit_deferred_blocking(mut self) -> crate::Result<PendingCommit> {
        let (admit, submitted) = Deferred::submit_blocking(&mut self.deferred);
        let pending = submitted?;
        admit.attach(&pending);
        Ok(pending)
    }
}

impl Submission {
    /// [`PendingCommit::wait`] for a commit the engine submitted itself (a blocking
    /// commit): never waiting for room.
    pub(crate) fn wait(mut self) -> crate::Result<CommitInfo> {
        if forked(&self.shared) {
            return Err(crate::engine::forked());
        }
        wait_body(&self.shared, &mut self.waiter, self.spins, None)
    }
}

/// Whether this is a forked child of the process that opened the engine (#901): a commit
/// or check waited on there would wait for ever for a shard thread that runs only in the
/// parent, so it fails `Unsupported` on its first poll or wait instead (perf287's M2).
#[inline]
fn forked(shared: &crate::engine::ShardRef) -> bool {
    pigeonhole_io::sys::process_id() != shared.opened_in
}

/// `Pending`, or `Unsupported` in a forked child (#901). Checked where a commit or check
/// future is about to return `Pending` (the only way it can wait), not on every poll: a
/// future that resolves at once pays nothing, and one polled `Pending` before a fork fails
/// on its next poll in the child (perf287's round 2 on #919).
#[inline]
fn pending_or_forked<T>(shared: &crate::engine::ShardRef) -> Poll<crate::Result<T>> {
    if forked(shared) {
        Poll::Ready(Err(crate::engine::forked()))
    } else {
        Poll::Pending
    }
}

/// A blocking commit's wait on the engine's own borrowed state (D236): the caller holds
/// the engine for the whole wait, so the commit takes no reference on it. Returns the
/// completion slot to this thread's cache, as dropping a [`Submission`] does.
#[inline]
pub(crate) fn wait_blocking(
    shared: &crate::shard::Shared,
    waiter: &mut Waiter<crate::Result<Settled>>,
    spins: bool,
) -> crate::Result<CommitInfo> {
    let r = wait_body(shared, waiter, spins, None);
    let _ = COMMIT_SLOTS.try_with(|c| waiter.recycle_into(c));
    r
}

/// [`wait_blocking`] for a commit sent to `shard`, which this thread may run itself while
/// its wait spins, with caller-runs on (D321).
pub(crate) fn wait_blocking_on(
    shared: &crate::shard::Shared,
    waiter: &mut Waiter<crate::Result<Settled>>,
    spins: bool,
    shard: pigeonhole_runtime::ShardId,
) -> crate::Result<CommitInfo> {
    let r = wait_body(shared, waiter, spins, Some(shard));
    let _ = COMMIT_SLOTS.try_with(|c| waiter.recycle_into(c));
    r
}

/// The wait of a submitted commit: its reply, then visibility (D19), spinning first for a
/// commit that may (D198). With `caller` and caller-runs on, the spinning wait may run that
/// shard's turn ([`wait_as_caller`], out of line: with caller-runs off, the wait pays only
/// the option's test, on the spinning path).
#[inline]
fn wait_body(
    shared: &crate::shard::Shared,
    waiter: &mut Waiter<crate::Result<Settled>>,
    spins: bool,
    caller: Option<pigeonhole_runtime::ShardId>,
) -> crate::Result<CommitInfo> {
    let window = if spins { shared.commit_spin_nanos } else { 0 };
    if window == 0 {
        // No spin: exactly the parking wait.
        let Settled { info, batch } = wait_reply(shared, waiter)?;
        recycle(batch);
        wait_visible(shared, info.seqno)?;
        return Ok(info);
    }
    if let Some(shard) = caller
        && let Some(callers) = shared.callers.get()
    {
        return wait_as_caller(shared, waiter, &callers[usize::from(shard.0)]);
    }
    let mut spin = SpinWait::new(window);
    let Settled { info, batch } = wait_reply_spinning(shared, waiter, &mut spin)?;
    recycle(batch);
    wait_visible_spinning(shared, info.seqno, &mut spin)?;
    Ok(info)
}

/// A blocking wait's poll before it parks (D198): up to its window, unless this thread's
/// recent waits kept finding nothing (then the next 1, 2, 4, ... up to 32 waits skip it).
/// A shard usually answers a buffered commit within a few microseconds, and a parked
/// thread's wakeup costs that again or more.
struct SpinWait {
    window: u64,
    end: Option<std::time::Instant>,
    hit: Option<bool>,
}

thread_local! {
    /// `(polls to skip, backoff exponent)` for this thread's commit waits.
    static SPIN_BACKOFF: std::cell::Cell<(u32, u32)> = const { std::cell::Cell::new((0, 0)) };
}

impl SpinWait {
    fn new(window: u64) -> Self {
        let window = if window == 0 {
            0
        } else {
            SPIN_BACKOFF.with(|b| {
                let (skip, level) = b.get();
                if skip > 0 {
                    b.set((skip - 1, level));
                    0
                } else {
                    window
                }
            })
        };
        Self {
            window,
            end: None,
            hit: None,
        }
    }

    /// Polls `ready` until it is true or the window ends. Returns whether it became true.
    fn poll(&mut self, mut ready: impl FnMut() -> bool) -> bool {
        if self.window == 0 {
            return false;
        }
        let end = *self.end.get_or_insert_with(|| {
            std::time::Instant::now() + std::time::Duration::from_nanos(self.window)
        });
        let mut polls = 0u32;
        loop {
            if ready() {
                self.hit.get_or_insert(true);
                return true;
            }
            polls = polls.wrapping_add(1);
            if polls.is_multiple_of(64) {
                if std::time::Instant::now() >= end {
                    self.hit = Some(false);
                    self.window = 0;
                    return false;
                }
                std::thread::yield_now();
            } else {
                std::hint::spin_loop();
            }
        }
    }
}

impl Drop for SpinWait {
    fn drop(&mut self) {
        let Some(hit) = self.hit else { return };
        SPIN_BACKOFF.with(|b| {
            let (_, level) = b.get();
            b.set(if hit {
                (0, 0)
            } else {
                let level = (level + 1).min(6);
                (1 << (level - 1), level)
            });
        });
    }
}

/// Blocks for a shard's reply, or (on a thread that drives a shard) takes it only if it is
/// already there.
pub(crate) fn wait_reply<T: Send>(
    shared: &crate::shard::Shared,
    waiter: &mut Waiter<crate::Result<T>>,
) -> crate::Result<T> {
    if shared.drivers.current_drives() {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        return match Pin::new(waiter).poll(&mut cx) {
            Poll::Ready(Some(r)) => r,
            Poll::Ready(None) => Err(dropped_reply_now(shared)),
            Poll::Pending => Err(Error::WouldDeadlock),
        };
    }
    park_for_reply(shared, waiter)
}

/// Parks until the shard's reply arrives, counting the wait in `Metrics::commit_parks` if it
/// parks at all (ICR 0027).
fn park_for_reply<T: Send>(
    shared: &crate::shard::Shared,
    waiter: &mut Waiter<crate::Result<T>>,
) -> crate::Result<T> {
    let waker = crate::waker::thread_waker();
    let mut cx = Context::from_waker(&waker);
    let mut parked = false;
    loop {
        match Pin::new(&mut *waiter).poll(&mut cx) {
            Poll::Ready(Some(r)) => return r,
            Poll::Ready(None) => return Err(dropped_reply(shared)),
            Poll::Pending => {
                if !parked {
                    parked = true;
                    shared.commit_parks.fetch_add(1, Ordering::Relaxed);
                }
                debug_assert!(
                    !pigeonhole_io::in_async_poll(),
                    "a commit wait parks inside an async poll (a lost wake, #1226)"
                );
                std::thread::park();
            }
        }
    }
}

/// The error for a commit whose shard dropped its reply unanswered: it stopped first. A
/// shard the close stopped drops only commits it never wrote: `Closed`. A failed shard (a
/// panic, a dropped driver) may have written the commit's record before it stopped:
/// `OutcomeUnknown`, which the next open settles (ICR 0038, ICR 0040). Any recorded failure
/// counts, even another shard's: then a commit dropped unwritten also reads `OutcomeUnknown`,
/// which is safe (reading it back finds it missing). A panicking shard records its failure as
/// its thread unwinds, after the frames holding replies in flight dropped them, so this waits
/// up to 100 ms for that record: the record wakes it, as does the close finishing (#646;
/// blocking waits only, never on the commit path).
#[cold]
fn dropped_reply(shared: &crate::shard::Shared) -> Error {
    let deadline = std::time::Instant::now() + DROPPED_REPLY_WAIT;
    if shared
        .failure
        .wait(deadline, || shared.closed.load(Ordering::Acquire))
    {
        Error::OutcomeUnknown
    } else {
        Error::Closed
    }
}

/// How long [`dropped_reply`] waits for a dropping shard's failure to be recorded.
const DROPPED_REPLY_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

/// As [`dropped_reply`] without waiting (a poll, or a thread that drives a shard): a failure
/// already recorded makes it `OutcomeUnknown`.
#[cold]
fn dropped_reply_now(shared: &crate::shard::Shared) -> Error {
    if shared.failure.get().is_some() {
        Error::OutcomeUnknown
    } else {
        Error::Closed
    }
}

/// [`wait_reply`], polling first for up to `spin`'s window.
fn wait_reply_spinning<T: Send>(
    shared: &crate::shard::Shared,
    waiter: &mut Waiter<crate::Result<T>>,
    spin: &mut SpinWait,
) -> crate::Result<T> {
    if shared.drivers.current_drives() {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        return match Pin::new(waiter).poll(&mut cx) {
            Poll::Ready(Some(r)) => r,
            Poll::Ready(None) => Err(dropped_reply_now(shared)),
            Poll::Pending => Err(Error::WouldDeadlock),
        };
    }
    let mut polled = None;
    spin.poll(|| {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        match Pin::new(&mut *waiter).poll(&mut cx) {
            Poll::Pending => false,
            ready => {
                polled = Some(ready);
                true
            }
        }
    });
    match polled {
        Some(Poll::Ready(Some(r))) => return r,
        Some(Poll::Ready(None)) => return Err(dropped_reply(shared)),
        _ => {}
    }
    park_for_reply(shared, waiter)
}

/// Blocks until `seqno` is visible (D19, D227), parked on the shards' watermark publishes. Fails
/// instead on a thread that drives a shard, which may be the one holding the watermark, and
/// with `OutcomeUnknown` once visibility can no longer advance (the close finished, or a
/// shard died): the commit was acknowledged by its shard, but never became visible here.
///
/// Always inlined: a plain commit's wait and a conditional commit's both call it, and with
/// two callers in one binary LTO outlined it out of the commit path (+56 instructions per
/// commit on `commit-one`, #1566).
#[inline(always)]
pub(crate) fn wait_visible(
    shared: &crate::shard::Shared,
    seqno: pigeonhole_format::Seqno,
) -> crate::Result<()> {
    if shared.shm.visible_seqno() >= seqno {
        return Ok(());
    }
    if shared.drivers.current_drives() {
        return Err(Error::WouldDeadlock);
    }
    let waker = crate::waker::thread_waker();
    while !shared.wait_visible(seqno, &waker) {
        if shared.visibility_ended() {
            return Err(Error::OutcomeUnknown);
        }
        debug_assert!(
            !pigeonhole_io::in_async_poll(),
            "a commit wait parks inside an async poll (a lost wake, #1226)"
        );
        std::thread::park();
    }
    Ok(())
}

/// [`wait_visible`], polling first for what is left of `spin`'s window.
fn wait_visible_spinning(
    shared: &crate::shard::Shared,
    seqno: pigeonhole_format::Seqno,
    spin: &mut SpinWait,
) -> crate::Result<()> {
    if shared.shm.visible_seqno() >= seqno {
        return Ok(());
    }
    if shared.drivers.current_drives() {
        return Err(Error::WouldDeadlock);
    }
    if spin.poll(|| shared.shm.visible_seqno() >= seqno) {
        return Ok(());
    }
    let waker = crate::waker::thread_waker();
    while !shared.wait_visible(seqno, &waker) {
        if shared.visibility_ended() {
            return Err(Error::OutcomeUnknown);
        }
        debug_assert!(
            !pigeonhole_io::in_async_poll(),
            "a commit wait parks inside an async poll (a lost wake, #1226)"
        );
        std::thread::park();
    }
    Ok(())
}

impl PendingCommit {
    /// An async commit that waits for room on its shard (D210) and runs `submit` once
    /// admitted.
    pub(crate) fn waiting(
        shared: Arc<crate::engine::ShardRef>,
        admit: crate::Admit,
        submit: Box<dyn FnOnce() -> crate::Result<PendingCommit> + Send + Sync>,
    ) -> Self {
        let (deferred, waiter) = Deferred::new(admit, submit);
        Self {
            sub: Submission {
                waiter,
                shared,
                spins: false,
            },
            resolved: None,
            deferred: Some(deferred),
        }
    }

    /// Polls a commit still waiting for room: once admitted, it submits and goes on as the
    /// submitted commit. Out of line: the uncommon state.
    #[cold]
    #[inline(never)]
    fn poll_deferred(&mut self, cx: &mut Context<'_>) -> Poll<crate::Result<CommitInfo>> {
        let Poll::Ready((admit, submitted)) = Deferred::poll_submit(&mut self.deferred, cx) else {
            return Poll::Pending;
        };
        match submitted {
            Ok(pending) => {
                admit.attach(&pending);
                *self = pending;
                Pin::new(self).poll(cx)
            }
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}

impl Future for PendingCommit {
    type Output = crate::Result<CommitInfo>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _poll = pigeonhole_io::async_poll_scope();
        let this = &mut *self;
        if this.deferred.is_some() {
            if forked(&this.sub.shared) {
                return Poll::Ready(Err(crate::engine::forked()));
            }
            return this.poll_deferred(cx);
        }
        let info = match this.resolved {
            Some(info) => info,
            None => match Pin::new(&mut this.sub.waiter).poll(cx) {
                Poll::Pending => return pending_or_forked(&this.sub.shared),
                Poll::Ready(None) => return Poll::Ready(Err(dropped_reply_now(&this.sub.shared))),
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Err(e)),
                Poll::Ready(Some(Ok(Settled { info, batch }))) => {
                    recycle(batch);
                    this.resolved = Some(info);
                    info
                }
            },
        };
        // Durable at its level and applied on its shard; another shard may still hold the
        // global watermark below it: a group it has reserved but not applied, a cross-shard
        // decision's seqno until every participant applied (D263), or a group behind a held
        // segment header (D200). The shards wake registered waiters when they publish a
        // watermark, so this never spins.
        if this.sub.shared.wait_visible(info.seqno, cx.waker()) {
            Poll::Ready(Ok(info))
        } else if this.sub.shared.visibility_ended() {
            Poll::Ready(Err(Error::OutcomeUnknown))
        } else {
            pending_or_forked(&this.sub.shared)
        }
    }
}

/// A [`check_and_mutate`](crate::Engine::check_and_mutate) submitted to its shard and not
/// yet resolved ([`Engine::submit_check_and_mutate`](crate::Engine::submit_check_and_mutate)):
/// resolves to whether the batch applied, and its commit when it did, once that commit is
/// durable at its level and visible. Dropping it does not roll back.
#[derive(Debug)]
#[must_use = "dropping a pending check does not cancel it, but its result is lost"]
pub struct PendingCheck {
    pub(crate) waiter: Waiter<crate::Result<(bool, Option<CommitInfo>)>>,
    pub(crate) shared: Arc<crate::engine::ShardRef>,
    /// Resolved by the shard; waiting for visibility (async polling).
    pub(crate) resolved: Option<(bool, Option<CommitInfo>)>,
    /// As [`PendingCommit`]'s: still waiting for room (D210).
    pub(crate) deferred: Option<Box<Deferred<PendingCheck, CheckReply>>>,
}

impl PendingCheck {
    /// Blocks until the check resolved and an applied commit is visible, as
    /// [`PendingCommit::wait`] does (including its refusal on a thread that drives a shard).
    pub fn wait(mut self) -> crate::Result<(bool, Option<CommitInfo>)> {
        if forked(&self.shared) {
            return Err(crate::engine::forked());
        }
        if self.deferred.is_some() {
            let (admit, submitted) = Deferred::submit_blocking(&mut self.deferred);
            self = submitted?;
            admit.attach_check(&self);
        }
        let (applied, info) = wait_reply(&self.shared, &mut self.waiter)?;
        if let Some(info) = info {
            wait_visible(&self.shared, info.seqno)?;
        }
        Ok((applied, info))
    }
}

impl PendingCheck {
    /// [`PendingCommit::waiting`] for a conditional commit.
    pub(crate) fn waiting(
        shared: Arc<crate::engine::ShardRef>,
        admit: crate::Admit,
        submit: Box<dyn FnOnce() -> crate::Result<PendingCheck> + Send + Sync>,
    ) -> Self {
        let (deferred, waiter) = Deferred::new(admit, submit);
        Self {
            waiter,
            shared,
            resolved: None,
            deferred: Some(deferred),
        }
    }

    /// [`PendingCommit::poll_deferred`] for a conditional commit.
    #[cold]
    #[inline(never)]
    fn poll_deferred(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<crate::Result<(bool, Option<CommitInfo>)>> {
        let Poll::Ready((admit, submitted)) = Deferred::poll_submit(&mut self.deferred, cx) else {
            return Poll::Pending;
        };
        match submitted {
            Ok(pending) => {
                admit.attach_check(&pending);
                *self = pending;
                Pin::new(self).poll(cx)
            }
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}

impl Future for PendingCheck {
    type Output = crate::Result<(bool, Option<CommitInfo>)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _poll = pigeonhole_io::async_poll_scope();
        let this = &mut *self;
        if this.deferred.is_some() {
            if forked(&this.shared) {
                return Poll::Ready(Err(crate::engine::forked()));
            }
            return this.poll_deferred(cx);
        }
        let outcome = match this.resolved {
            Some(outcome) => outcome,
            None => match Pin::new(&mut this.waiter).poll(cx) {
                Poll::Pending => return pending_or_forked(&this.shared),
                Poll::Ready(None) => return Poll::Ready(Err(dropped_reply_now(&this.shared))),
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Err(e)),
                Poll::Ready(Some(Ok(outcome))) => {
                    this.resolved = Some(outcome);
                    outcome
                }
            },
        };
        // As a commit: an applied batch is visible once the global watermark covers it (D19).
        let Some(info) = outcome.1 else {
            return Poll::Ready(Ok(outcome));
        };
        if this.shared.wait_visible(info.seqno, cx.waker()) {
            Poll::Ready(Ok(outcome))
        } else if this.shared.visibility_ended() {
            Poll::Ready(Err(Error::OutcomeUnknown))
        } else {
            pending_or_forked(&this.shared)
        }
    }
}

/// One read a transaction recorded; validated at commit (D275). `qualifier` names the one
/// cell a `get` read: only a later write that could change that cell (a write of its column,
/// or a delete of its family or row) conflicts with it. `None` is a read of the whole
/// `(row, family)` (`get_row`): any later write to it conflicts.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct ReadKey {
    pub table: TableId,
    pub row: Vec<u8>,
    pub family: FamilyId,
    pub qualifier: Option<Vec<u8>>,
}

impl ReadKey {
    /// Whether this read covers `other`: the same, or the whole family `other` reads a cell of.
    fn covers(&self, other: &ReadKey) -> bool {
        self.table == other.table
            && self.family == other.family
            && self.row == other.row
            && (self.qualifier.is_none() || self.qualifier == other.qualifier)
    }
}

/// Records `key`, unless it repeats the previous read (a cheap check; the rest of the
/// duplicates go at commit, `Validate::new`).
fn record_read(reads: &mut Vec<ReadKey>, key: ReadKey) {
    if reads.last() != Some(&key) {
        reads.push(key);
    }
}

/// A transaction's validation data, carried by its commit: the snapshot's seqno and the
/// recorded reads, plus the snapshot's seqno pin. The pin keeps the seqno in `LiveSeqnos`,
/// so compaction's GC (`gc_snapshots`) cannot purge a write above it (a delete and the value
/// it hides) before validation looks for it (#672). The commit owns it until the commit
/// resolves, fails or is dropped, retries included. Only the seqno pin: the snapshot's view
/// would also hold every shard's memtables and extents, and an async commit waiting for
/// arena room could then wait on room its own pin holds. Shared: a cross-shard commit's
/// participants and its retries all validate the one copy (D275); commits without one move a
/// pointer-sized `None`.
#[derive(Debug, Clone)]
pub(crate) struct Validate {
    pub seqno: pigeonhole_format::Seqno,
    pub reads: Vec<ReadKey>,
    /// Never read: held so the seqno stays in `LiveSeqnos`. `None` only for a snapshot that
    /// pins no seqno (a reader process's, which has no transactions).
    pub _pin: Option<Arc<crate::snapshot::SeqnoPin>>,
}

impl Validate {
    /// Takes the snapshot's seqno pin and drops the rest of it (its view). The reads are
    /// sorted and deduplicated: a family read sorts before the cell reads of its family
    /// (`None` first) and drops them, since it covers them.
    pub(crate) fn new(snapshot: Snapshot, mut reads: Vec<ReadKey>) -> Arc<Self> {
        reads.sort_unstable();
        reads.dedup_by(|later, kept| kept.covers(later));
        Arc::new(Self {
            seqno: snapshot.seqno,
            reads,
            _pin: snapshot._pin.clone(),
        })
    }
}

/// An optimistic multi-row transaction (Phase 4). Reads record the cells (`get`) or the
/// `(row, family)` ranges (`get_row`) they touch (D275); at commit, each participant shard checks its tablets for conflicting commits
/// since the snapshot during PREPARE, and any conflict aborts with `Error::Conflict`.
#[derive(Debug)]
pub struct Txn {
    pub(crate) engine: Arc<Inner>,
    pub(crate) snapshot: Snapshot,
    pub(crate) reads: Vec<ReadKey>,
    pub(crate) batch: WriteBatch,
    /// A spanning commit's xid (D329 2b, [`tag_xid`](Txn::tag_xid)): passed with the commit,
    /// not carried on the batch (perf2's N1 on #2076).
    pub(crate) xid: Option<Box<[u8]>>,
}

/// A read-only transaction's reads, validated and held in memory ([`Txn::hold_reads`],
/// ICR 0140 amendment 1). Dropping it releases the hold without asking whether it lasted.
#[derive(Debug)]
pub struct ReadHold {
    engine: std::sync::Weak<Inner>,
    token: u64,
    shards: Vec<pigeonhole_runtime::ShardId>,
    done: bool,
}

impl ReadHold {
    /// Ends the hold, answering whether it was still in place on every shard (`true`), or
    /// was lost to a close or a recovery (`false`): `false` only ever means lost. It waits
    /// for the shards' answers, so on a thread that drives a shard (application-owned mode)
    /// it's refused (`InvalidArgument`) rather than guess: the hold is then released as it's
    /// dropped, without an answer (perf2's S2 on #2062).
    pub fn release(mut self) -> crate::Result<bool> {
        let Some(engine) = self.engine.upgrade() else {
            self.done = true;
            return Ok(false);
        };
        engine
            .shared
            .refuse_blocking_on_driver("releasing a read hold")?;
        self.done = true;
        Ok(engine.release_reads(self.token, &self.shards, true))
    }
}

impl ReadHold {
    /// [`release`](Self::release) without waiting (#2059): the [`PendingRelease`] resolves
    /// to whether the hold was still in place on every shard (`false` only ever means lost to
    /// a close or a recovery). It never blocks, so a thread that drives a shard may call it
    /// (D88) and poll the answer while it runs the shards.
    pub fn submit_release(mut self) -> PendingRelease {
        self.done = true;
        let Some(engine) = self.engine.upgrade() else {
            return PendingRelease {
                held: false,
                waiting: Vec::new(),
            };
        };
        let (held, waiting) = engine.submit_release_reads(self.token, &self.shards, true);
        PendingRelease {
            held,
            waiting: waiting.into_iter().map(Some).collect(),
        }
    }
}

/// A read hold's release in flight ([`ReadHold::submit_release`], #2059): resolves to whether
/// the hold was still in place on every shard.
#[derive(Debug)]
#[must_use = "the release's answer comes from polling it"]
pub struct PendingRelease {
    held: bool,
    waiting: Vec<Option<pigeonhole_runtime::Waiter<bool>>>,
}

impl std::future::Future for PendingRelease {
    type Output = bool;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<bool> {
        let this = &mut *self;
        let mut pending = false;
        for slot in &mut this.waiting {
            let Some(rx) = slot else { continue };
            match std::pin::Pin::new(rx).poll(cx) {
                std::task::Poll::Ready(answer) => {
                    this.held &= answer == Some(true);
                    *slot = None;
                }
                std::task::Poll::Pending => pending = true,
            }
        }
        if pending {
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(this.held)
        }
    }
}

/// A read hold being taken ([`Txn::submit_hold_reads`], #2059): resolves to the
/// [`ReadHold`], or to the refusal [`Txn::hold_reads`] would give. Dropped before it resolves,
/// it releases whatever its shards hold.
#[derive(Debug)]
#[must_use = "the hold comes from polling it, and dropping it releases it"]
pub struct PendingHold {
    engine: std::sync::Weak<Inner>,
    sub: Option<crate::engine::HoldSubmission>,
}

impl std::future::Future for PendingHold {
    type Output = crate::Result<ReadHold>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = &mut *self;
        let sub = this.sub.as_mut().expect("polled after it resolved");
        let mut pending = false;
        let mut answers = Vec::new();
        for (shard, slot) in &mut sub.waiting {
            let Some(rx) = slot else { continue };
            match std::pin::Pin::new(rx).poll(cx) {
                std::task::Poll::Ready(answer) => {
                    answers.push((*shard, answer));
                    *slot = None;
                }
                std::task::Poll::Pending => pending = true,
            }
        }
        for (shard, answer) in answers {
            sub.answered(shard, answer);
        }
        if pending {
            return std::task::Poll::Pending;
        }
        let sub = this.sub.take().expect("taken once");
        let Some(engine) = this.engine.upgrade() else {
            // The engine closed meanwhile: whatever was held went with it.
            return std::task::Poll::Ready(Err(crate::Error::Closed));
        };
        std::task::Poll::Ready(engine.finish_hold(sub).map(|(token, shards)| ReadHold {
            engine: Arc::downgrade(&engine),
            token,
            shards,
            done: false,
        }))
    }
}

impl Drop for PendingHold {
    fn drop(&mut self) {
        // Unresolved: release on every shard asked, answered or not. A shard's messages run
        // in order, so a release sent now follows its hold request.
        if let Some(sub) = self.sub.take()
            && let Some(e) = self.engine.upgrade()
        {
            e.release_reads(sub.token, &sub.asked(), false);
        }
    }
}

impl Drop for ReadHold {
    fn drop(&mut self) {
        if !self.done
            && let Some(e) = self.engine.upgrade()
        {
            e.release_reads(self.token, &self.shards, false);
        }
    }
}

impl Txn {
    /// The transaction's snapshot seqno.
    pub fn snapshot(&self) -> &crate::Snapshot {
        &self.snapshot
    }

    /// Reads a cell and records the read.
    pub fn get(
        &mut self,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
    ) -> crate::Result<Option<CellData>> {
        record_read(
            &mut self.reads,
            ReadKey {
                table,
                row: row.to_vec(),
                family,
                qualifier: Some(qualifier.to_vec()),
            },
        );
        // A read at the snapshot alone, never overlaid with this transaction's own writes:
        // a counter's result may be kept as a checkpoint (D291), which must hold committed
        // operands only. A read-your-writes overlay must not checkpoint.
        self.engine
            .get(&self.snapshot, table, family, row, qualifier)
    }

    /// Row `row` of `table` at the transaction's snapshot as it is stored (D336, ICR 0147):
    /// every version and delete marker a reader there could need, in each cell's logged form,
    /// as a range move's copy reads it ([`Engine::copy_range`](crate::Engine::copy_range)).
    /// A replayed tail change asks whether anything newer than it is there, and a delete
    /// marker counts, which a plain read hides (simp724 on D336 Amendment 3). Records a read
    /// of every family of the table at the snapshot, as
    /// [`read_row_into`](Self::read_row_into) with no families does: a commit to the row
    /// after the snapshot, a marker included, conflicts with this transaction. Not part of
    /// the stable API.
    #[doc(hidden)]
    pub fn read_row_logged(
        &mut self,
        table: TableId,
        row: &[u8],
    ) -> crate::Result<Vec<crate::CopiedCell>> {
        self.snapshot.check_process()?;
        let families = crate::engine::families_in_order(&self.snapshot.view, table, &[])?;
        for &family in &families {
            record_read(
                &mut self.reads,
                ReadKey {
                    table,
                    row: row.to_vec(),
                    family,
                    qualifier: None,
                },
            );
        }
        // `[row, row\0)`: the row alone.
        let mut end = row.to_vec();
        end.push(0);
        let now = self.engine.shared.clock_vfs.now_micros();
        let chunk = self.snapshot.checked(crate::range_copy::copy_range(
            &self.snapshot,
            now,
            table,
            row,
            Some(&end),
            usize::MAX,
        ))?;
        Ok(chunk.cells)
    }

    /// Reads one row of `table` at the transaction's snapshot into `sink`, projected by
    /// `spec`, and records a read of every family it covers: `families`, or every family of
    /// the table at the snapshot when empty (ICR 0062). Returns whether the row has a visible
    /// cell. A family the row has no cell in still counts as read: a commit adding one
    /// conflicts.
    pub fn read_row_into(
        &mut self,
        table: TableId,
        row: &[u8],
        families: &[FamilyId],
        spec: &crate::ReadSpec,
        sink: &mut impl crate::RowSink,
    ) -> crate::Result<bool> {
        self.snapshot.check_process()?;
        let families = crate::engine::families_in_order(&self.snapshot.view, table, families)?;
        for &family in &families {
            record_read(
                &mut self.reads,
                ReadKey {
                    table,
                    row: row.to_vec(),
                    family,
                    qualifier: None,
                },
            );
        }
        let now = self.engine.shared.clock_vfs.now_micros();
        self.snapshot.checked(crate::read::read_row_into(
            &self.snapshot.view,
            self.snapshot.seqno,
            table,
            row,
            &families,
            spec,
            now,
            false,
            sink,
        ))
    }

    /// [`get`](Txn::get) as a future: records the read at the call, then reads at the
    /// transaction's snapshot as [`Engine::get_async`](crate::Engine::get_async) does. A
    /// read recorded and then dropped unpolled still counts at validation (conservative).
    pub fn get_async(
        &mut self,
        table: TableId,
        family: FamilyId,
        row: &[u8],
        qualifier: &[u8],
    ) -> crate::GetFuture {
        record_read(
            &mut self.reads,
            ReadKey {
                table,
                row: row.to_vec(),
                family,
                qualifier: Some(qualifier.to_vec()),
            },
        );
        crate::GetFuture::new(
            &self.engine,
            Some(self.snapshot.clone()),
            table,
            family,
            row,
            qualifier,
        )
    }

    /// The buffered writes.
    pub fn batch(&mut self) -> &mut WriteBatch {
        &mut self.batch
    }

    /// Tags the transaction's commit with `xid` (D329 2b): a spanning commit's home share.
    /// Its records carry it (`XID_BATCH`), and its change-feed events deliver it. 1–255
    /// bytes; checked when the commit is routed. Hidden.
    #[doc(hidden)]
    pub fn tag_xid(&mut self, xid: &[u8]) {
        self.xid = Some(xid.into());
    }

    /// The commit of a transaction that writes nothing (#694, ICR 0060): it needs no
    /// validation and no shard round. Its reads all come from one consistent snapshot, so it
    /// is serializable at that snapshot whatever committed since, and it never conflicts. It
    /// writes nothing, so the commit names the snapshot's seqno and `Durability::None`: what
    /// it read is visible, not necessarily durable, as for any snapshot (D227).
    fn write_free(&self) -> Option<CommitInfo> {
        self.batch.is_empty().then(|| CommitInfo {
            seqno: self.snapshot.seqno(),
            durability: Durability::None,
        })
    }

    /// A [`Submission`] already resolved with `info` (a write-free commit).
    fn resolved(engine: &Inner, info: CommitInfo) -> crate::Result<Submission> {
        engine.check_open()?;
        let (reply, waiter) = completion();
        reply.notify(Ok(Settled::from(info)));
        Ok(Submission {
            waiter,
            shared: engine.shard_ref(pigeonhole_runtime::ShardId(0)),
            spins: false,
        })
    }

    /// [`submit`](Self::submit) for an async commit (D210), as
    /// [`Engine::submit_async`](crate::Engine::submit_async): when it has to wait for room,
    /// the pending commit submits the transaction once admitted.
    pub fn submit_async(self, durability: Option<Durability>) -> crate::Result<PendingCommit> {
        if self.write_free().is_some() {
            return self.submission(durability).map(PendingCommit::from);
        }
        let mut charge = match self.engine.fast_admit(None, &self.batch) {
            crate::engine::FastAdmit::Wait(admit) => {
                let shared = self
                    .engine
                    .shard_ref(pigeonhole_runtime::ShardId(admit.shard() as u16));
                // Wait with the seqno pin only (#672): the snapshot's view would hold every
                // shard's memtables, the room this commit waits for among them.
                let Txn {
                    engine,
                    snapshot,
                    reads,
                    batch,
                    xid,
                } = self;
                let validate = Validate::new(snapshot, reads);
                return Ok(PendingCommit::waiting(
                    shared,
                    admit,
                    Box::new(move || {
                        engine
                            .submit_with(batch, durability, Some(validate), None, xid.as_deref())
                            .map(PendingCommit::from)
                    }),
                ));
            }
            crate::engine::FastAdmit::Charged(charge) => charge,
        };
        let pending = PendingCommit::from(self.submission(durability)?);
        charge.attach(&pending.sub.waiter);
        Ok(pending)
    }

    /// Submits the transaction for validation and commit without waiting: the
    /// [`PendingCommit`] resolves as [`Txn::commit`] returns (an async caller polls it). It
    /// never blocks, so a thread that drives a shard may call it (D88).
    pub fn submit(self, durability: Option<Durability>) -> crate::Result<PendingCommit> {
        self.submission(durability).map(PendingCommit::from)
    }

    /// [`submit`](Self::submit), as the engine's own [`Submission`].
    pub(crate) fn submission(self, durability: Option<Durability>) -> crate::Result<Submission> {
        if let Some(info) = self.write_free() {
            return Self::resolved(&self.engine, info);
        }
        let Txn {
            engine,
            snapshot,
            reads,
            batch,
            xid,
        } = self;
        engine.submit_with(
            batch,
            durability,
            Some(Validate::new(snapshot, reads)),
            None,
            xid.as_deref(),
        )
    }

    /// Validates and commits. A transaction that wrote nothing commits at once, at its
    /// snapshot, and never conflicts (see `write_free`).
    pub fn commit(self, durability: Option<Durability>) -> crate::Result<CommitInfo> {
        if let Some(info) = self.write_free() {
            self.engine.check_open()?;
            return Ok(info);
        }
        let Txn {
            engine,
            snapshot,
            reads,
            batch,
            xid,
        } = self;
        engine.shared.refuse_blocking_on_driver("Txn::commit")?;
        engine
            .submit_with(
                batch,
                durability,
                Some(Validate::new(snapshot, reads)),
                None,
                xid.as_deref(),
            )?
            .wait()
    }

    /// Validates and prepares the transaction as `xid` of an external coordinator (D329,
    /// ICR 0140): its shares are logged (`durability`, GroupSync at least for the caller's
    /// atomicity) and hold their rows, and its decision waits for
    /// [`Engine::decide`](crate::Engine::decide), across a close and a reopen. The answer's
    /// seqno is the commit's id. A transaction that only read logs its reads with an empty
    /// batch and holds them the same way (a spanning commit's read-only branch, ICR 0140
    /// amendment 1); a wholly read-only spanning commit holds its reads in memory instead
    /// ([`hold_reads`](Self::hold_reads)). `Conflict` as a commit would be;
    /// `InvalidArgument` for a transaction with no reads and no writes, a value over the
    /// inline limit, or an `xid` already in doubt here.
    pub fn prepare(self, xid: &[u8], durability: Durability) -> crate::Result<CommitInfo> {
        let Txn {
            engine,
            snapshot,
            reads,
            batch,
            xid: tag,
        } = self;
        refuse_tagged(tag.as_deref())?;
        engine.shared.refuse_blocking_on_driver("Txn::prepare")?;
        engine.prepare_external(batch, durability, Some(Validate::new(snapshot, reads)), xid)
    }

    /// Validates the transaction's reads and holds them in memory (ICR 0140 amendment 1,
    /// D329 PR 2a): a wholly read-only transaction's part of a spanning commit. Nothing is
    /// logged and nothing is ever in doubt. While the [`ReadHold`] lives, a write to a held
    /// row is refused at once (a transaction's prepare with `Conflict`, any other write
    /// `Busy`), and a tablet change touching one is given up (`Busy`).
    /// `InvalidArgument` for a transaction with writes or without reads; `Conflict` if a read
    /// changed since the snapshot or overlaps an undecided write; `Busy` past the in-doubt
    /// share limit (live holds count) or while a read's tablet moves; `ReadOnly` on a replica
    /// or a read-only open.
    pub fn hold_reads(self) -> crate::Result<ReadHold> {
        let Txn {
            engine,
            snapshot,
            reads,
            batch,
            xid: _,
        } = self;
        if !batch.is_empty() {
            return Err(crate::Error::InvalidArgument(
                "a read hold is for a transaction without writes: prepare it instead".to_owned(),
            ));
        }
        engine.shared.refuse_blocking_on_driver("Txn::hold_reads")?;
        let (token, shards) = engine.hold_reads(Validate::new(snapshot, reads))?;
        Ok(ReadHold {
            engine: Arc::downgrade(&engine),
            token,
            shards,
            done: false,
        })
    }

    /// [`hold_reads`](Self::hold_reads) without waiting (#2059): the [`PendingHold`] resolves
    /// to the [`ReadHold`] or to the refusal `hold_reads` gives. It never blocks, so a thread
    /// that drives a shard may call it (D88) and poll it while it runs the shards. Refused at
    /// once as `hold_reads` is: `InvalidArgument` for writes or no reads, `ReadOnly` on a
    /// replica or a read-only open.
    pub fn submit_hold_reads(self) -> crate::Result<PendingHold> {
        let Txn {
            engine,
            snapshot,
            reads,
            batch,
            xid: _,
        } = self;
        if !batch.is_empty() {
            return Err(crate::Error::InvalidArgument(
                "a read hold is for a transaction without writes: prepare it instead".to_owned(),
            ));
        }
        let sub = engine.submit_hold_reads(Validate::new(snapshot, reads))?;
        Ok(PendingHold {
            engine: Arc::downgrade(&engine),
            sub: Some(sub),
        })
    }

    /// [`prepare`](Self::prepare) without waiting (D329): the [`PendingCommit`] resolves as
    /// `prepare` returns. It never blocks, so a thread that drives a shard may call it (D88).
    /// A refused prepare's reservation of `xid` goes once its coordination's last handle
    /// does, shortly after the answer: a prepare of the same xid straight after may meet
    /// `InvalidArgument` until then (the blocking form releases it with the answer).
    pub fn submit_prepare(
        self,
        xid: &[u8],
        durability: Durability,
    ) -> crate::Result<PendingCommit> {
        let Txn {
            engine,
            snapshot,
            reads,
            batch,
            xid: tag,
        } = self;
        refuse_tagged(tag.as_deref())?;
        engine
            .submit_prepare_external(batch, durability, Some(Validate::new(snapshot, reads)), xid)
            .map(|(sub, _)| PendingCommit::from(sub))
    }
}

/// An External Prepare names its xid in its record: a transaction tagged for a spanning
/// commit's home share ([`Txn::tag_xid`]) has no place there (feed1248's point 6 on 2b).
fn refuse_tagged(tag: Option<&[u8]>) -> crate::Result<()> {
    match tag {
        Some(_) => Err(crate::Error::InvalidArgument(
            "an external prepare can't carry an xid tag: its share names its xid".to_owned(),
        )),
        None => Ok(()),
    }
}

// ---- caller-runs (#1176) -----------------------------------------------------------------
//
// Kept apart from the waits above, which run exactly as without it: with caller-runs off a
// blocking commit's spinning wait pays one test of the option for it (`wait_body`), and the
// rest is out of line, so the instruction ceilings (D193) hold (D321).

/// Caller-runs (#1176 rev 3.1, C3): a waiting committer tries its shard's run token once
/// every this many polls, about a microsecond apart, so polling clients load the run word
/// rarely enough to stay off the lines its holder writes.
const CALLER_POLLS: u32 = 32;

/// [`wait_body`]'s spinning wait for a commit with caller-runs on: while it waits, this
/// thread may run its shard's turn itself whenever no thread is running it.
#[cold]
#[inline(never)]
fn wait_as_caller(
    shared: &crate::shard::Shared,
    waiter: &mut Waiter<crate::Result<Settled>>,
    entry: &pigeonhole_runtime::CallerEntry,
) -> crate::Result<CommitInfo> {
    let mut spin = SpinWait::new(shared.commit_spin_nanos);
    let Settled { info, batch } = wait_reply_as_caller(shared, waiter, &mut spin, entry)?;
    recycle(batch);
    wait_visible_spinning(shared, info.seqno, &mut spin)?;
    Ok(info)
}

/// [`wait_reply_spinning`], trying the shard's run token every [`CALLER_POLLS`] polls.
fn wait_reply_as_caller<T: Send>(
    shared: &crate::shard::Shared,
    waiter: &mut Waiter<crate::Result<T>>,
    spin: &mut SpinWait,
    entry: &pigeonhole_runtime::CallerEntry,
) -> crate::Result<T> {
    if shared.drivers.current_drives() {
        // A thread that drives a shard never blocks here (D88): as `wait_reply_spinning`.
        return wait_reply_spinning(shared, waiter, spin);
    }
    // The work hint: this commit is queued until its turn takes it.
    entry.note_sent();
    let mut polled = None;
    let ready_now = |waiter: &mut Waiter<crate::Result<T>>, polled: &mut Option<_>| {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        match Pin::new(&mut *waiter).poll(&mut cx) {
            Poll::Pending => false,
            ready => {
                *polled = Some(ready);
                true
            }
        }
    };
    let mut polls = 0u32;
    spin.poll(|| {
        if ready_now(waiter, &mut polled) {
            return true;
        }
        polls = polls.wrapping_add(1);
        if polls.is_multiple_of(CALLER_POLLS) {
            entry.try_run(&mut || ready_now(waiter, &mut polled));
            return polled.is_some();
        }
        false
    });
    match polled {
        Some(Poll::Ready(Some(r))) => r,
        Some(Poll::Ready(None)) => Err(dropped_reply(shared)),
        _ => park_for_reply(shared, waiter),
    }
}
