# 0149: replicated prepares (D335 PR 4a, D338)

**Status:** D335 PR 4a (feed1248, 2026-11-30); D338. Reviewers: simp724 (txns), perf2 (shard ops), cli692 (D335).

## Change

New hidden calls, all behind a new feature, `__unstable-replicated-prepares` (pigeonhole), and `#[doc(hidden)]` in pigeonhole-engine. All are additive:
- the engine's `Next` doesn't change (D331's precedent: range drops ride an empty commit);
- the public `FeedEvent` is `#[non_exhaustive]`;
- no format, compat bit or WAL type is added.

```rust
// pigeonhole, #[cfg(feature = "__unstable-replicated-prepares")], #[doc(hidden)]
impl Feed {
    /// Delivers external prepares as `FeedEvent::Prepared` once every participant's record
    /// is durable, and aborts as `FeedEvent::Aborted`, each right after the commit last
    /// delivered. A replica's follower only.
    pub fn include_prepares(&mut self);
}
pub enum FeedEvent {
    // ...
    Prepared(PreparedShare),
    Aborted(AbortedShare),
}
/// An external share in doubt on the primary: its xid, and each participant's share as the
/// primary logged it (participants, reads, mutations), opaque.
pub struct PreparedShare { /* xid, Vec<ShareBytes> */ }
pub struct AbortedShare { /* xid */ }

impl Pigeonhole {
    /// `promote` (D338) also converts each inert prepared share to a real external PREPARE
    /// before the replica's state is dropped (below). Its signature doesn't change.
    pub fn promote(&self) -> Result<()>;
}

// pigeonhole-engine, #[doc(hidden)]
impl FeedReader {
    pub fn include_prepares(&mut self);
    /// The next prepared share to deliver before the next `try_next`, if any.
    pub fn take_prepared(&mut self) -> Option<PreparedEvent>;
    /// The xid of the share the empty commit last delivered aborts (only with
    /// `include_prepares`).
    pub fn aborted(&self) -> Option<&[u8]>;
}
pub struct PreparedEvent { pub xid: Arc<[u8]>, pub shares: Vec<Vec<u8>> }
impl Engine {
    /// Logs an external PREPARE from replicated shares (D338's conversion), through the
    /// ordinary `submit_prepare_external`: the participants' mutations merged into one
    /// batch (re-planned on this file's tablets), their logged reads as row-granularity read
    /// keys, validated against a snapshot taken after `promoting` was set (nothing can commit
    /// past it, so the validation holds by construction: perf2). It gets the reservation,
    /// incompat bit 2, the large-value refusal and the durability floor as any prepare does.
    /// Refused unless the file is promoting.
    pub fn prepare_replicated(&self, xid: &[u8], shares: &[Vec<u8>]) -> Result<CommitInfo>;
}
```

## Semantics

**The feed.**
- **When a Prepared goes out:** the reader holds an external share until its Decision, as today. With `include_prepares`, once it has read every participant's ExternalPrepare record (the participants list is in each record), it also queues a `Prepared` carrying each participant's share bytes. It delivers it once the share is in doubt (below).
- **Stream order, not current state (simp724's M2 and its correction):** a share whose last participant record is read is always queued as a Prepared. Its decided commit or Aborted follows later in the same stream and deletes the replica's row. Suppressing it by the writer's current state would let a slow copy ack past the prepare's position without holding the share: a coverage hole. The registry check below only delays a share that isn't in doubt yet; it never drops one.
  - **At a resume from token T, the queue is held until the reader is released, just BEFORE its first emission** (a commit, an abort's empty commit, or a `Pending` caught up to its frontier; simp724: after it would let X's own decided commit, or abort, go out ahead of X's Prepared). Delivery merges by seqno, so by then it has read every Decision with an apply seqno at or below T and every abort at or below T. Reading one drops that share from the queue.
  - **From the release on, a queued Prepared that's in doubt always goes out before the next emission:** `try_next` returns `Pending` early while one waits (and `wait` doesn't park on it), and the library's `Feed` drains it with `take_prepared` before reading on.
  - So only shares prepared before T and decided or aborted after T are re-delivered, judged by the WAL alone. Which shares a reader delivers never depends on its timing; where one not yet in doubt goes out can (below).
  - After the release, a Decision or abort read is always above what was delivered, so every delivered Prepared is followed by its commit or Aborted.
  - **Only once it's in doubt (simp724's durability point on #2337):** a queued Prepared goes out once its Decision or abort was read, or once its coordinator has the xid in doubt in the external registry with this share's id. The coordinator records it there only when every share is logged at its durability, at the point where it answers the caller. Before that, a share read from the log can still be lost (unsynced at a power loss) and its prepare fail. The feed's durable frontier doesn't cover a prepare: no prepare holds it.
    - **A share not yet in doubt is passed over, not waited for:** a commit read after it goes out first, and the share follows once it's in doubt. Its position is then after its records, not at or before them. That's safe for coverage because a share's coverage position is the `(s, n)` the pump assigns when it's emitted, and the branch owner's vote answers the TM only after acks at or past that position (4b's fourth must, below; simp724 and perf2 on #2337). A copy that acked a commit emitted before the share never counts as covering it. A resume from a token taken after a pass-over reads the share again, since its undecided PREPARE holds the resume point (#2189), and delivers it once it's in doubt (cli692).
    - **The coordinator wakes the feed after it records the share in doubt** (below), so a reader that found it not yet in doubt checks again with no new record to read.
    - **The registry's lock is taken alone,** never under a feed lock (concurrency.md).
    - **A `Buffered` external prepare** is in doubt once logged, before its sync, so a feed that includes prepares can deliver it unsynced, and a power loss then loses a share the replica holds. This is documented, not refused: the cluster's branch prepares are `GroupSync`.
    - **A round that ends with no Decision or abort record** (rule C drops its PREPAREs) leaves the queue with them.
- **A prepare wakes the readers that include prepares (simp724's live-share test on #2337):** a logged prepare moves no seqno, so the reader's idle shortcut (no commit since its last read) and its waits (on the commit watermark) would leave it unread until an unrelated commit. The coordinator shard bumps `Feed::prepares_logged` and wakes `Feed::prepare_waiters` once every share is logged and it has recorded the xid in doubt, in that order; a reader that includes prepares registers on that list, re-reads when the count moved since its last read, and re-checks it after registering. So `include_prepares` is refused in a reader process, which can't see the count: a replica's follower runs in the writer.
- **When an Aborted goes out (position `(abort_seqno, 0)`, simp724):** an ExternalAbort takes a seqno of its own. With `include_prepares` it's delivered as an empty commit at that seqno, as D331's range drop is, named by a hidden `FeedReader::aborted()` and given to the library as `FeedEvent::Aborted`. A replica's applied position then passes the abort, where today it never did. Only an abort of a share this reader queued a Prepared for is named; others pass as today.
- **Order:** the library's `Feed` drains the queue before each `try_next`. So an event goes out after the last commit delivered and before the next one, in the order it was read.
  - **Once in doubt when read, its position is at or before its records** (perf2). Delivery merges by seqno, so a Prepared can go out ahead of commits whose WAL records precede it. Early is the safe direction: at worst the coverage check (4b) calls a copy uncovered and refuses. One not yet in doubt when read goes out later (above).
  - For one xid, a Prepared then an Aborted read before a drain arrive in that order. The replica writes the row and then deletes it.
- **`include_prepares` is refused once the reader has delivered anything.** A share already held when it's turned on would never be queued. 4b turns it on at stream start.
- **Duplicates:** a reader that follows again after a recovery or restart re-reads its held shares from the token, so a Prepared can come twice. The inert row's write is idempotent.
- **Memory:** the queue copies share bytes the reader already holds, bounded by the primary's external in-doubt limits: about twice those per follower, beside the read-ahead budget's note.
- **Nothing changes for an ordinary subscriber:** a decided share is still delivered as a commit with its xid at its Decision's apply seqno.
- **On resume:** a token resumes as today. A held share is read again (#2189's in-doubt start rule), so its `Prepared` is delivered again. This is the start-of-stream delivery (§9 item 3), and the replica's inert row makes a repeat idempotent.

**The replicated event.**
- `ReplicatedEvent` gains `Body::Prepared { seqno, xid, shares }` (body tag 3; `seqno` added by the amendment below) and `Body::Aborted { xid }` (body tag 4), with no new version byte (numbers.md).
- Each one's `before == after` is the stream position of the commit last delivered, which `chain` accepts.
- Its ack position `(s, n)` is the cluster layer's (ICR 0146, PR 4b): the owner's pump counts n per s and carries it beside the event.
- An older replica refuses an unknown tag. Only a replica that asked for prepares gets one: the map feature `replicated_prepares` (4b).
- An xid never starts with 0x00 (D336's tag-slot rule).

**The replica's inert record (D338).** `apply_replicated` writes a `Prepared` as the row `prepared/<xid>` in the replica state table (REPLICA_TABLE). Its value is the encoded shares. It's written in the same commit as the run part it ends, with the run's token, and counts against the part's byte cap as a commit's changes do (perf2 on #2337).
- **It goes in the same commit:**
  - a commit part with the xid (the share's decided apply) deletes `prepared/<xid>` in that part's commit;
  - an `Aborted` deletes it in its own part's commit.

  So a promote never revives a decided share.
- **No holds and no registry on the replica.** A replica read never sees it: it isn't in the data.

**The promote (D338), in order:**
1. Write the `promoting` row in REPLICA_TABLE (its own GroupSync commit). From then on the engine refuses `apply_replicated`, from a flag loaded at open from that row as `promoted` is.
2. For each `prepared/<xid>` row, `prepare_replicated(xid, shares)` at Sync. It returns once every participant's ExternalPrepare is logged and the xid is InDoubt, with incompat bit 2 set as for a live prepare. Its reservation refuses a second prepare of the same xid, which the redo relies on.
3. Delete every `prepared/` row (one batch).
   - From step 1 until the promote returns, the engine also refuses `decide` (simp724's M1). A share decided between its InDoubt and step 3, followed by a crash, would leave a row whose xid is Absent, and the redo would prepare a decided share again.
4. Drop the state table and clear ro_compat bit 0, as `promote` does today. This also removes `promoting`.

**The redo at open (writable).** A file whose REPLICA_TABLE holds `promoting` finishes the promote before the open returns. That runs after the in-doubt reinstall, and before any caller can start a resolver or gate:
- a `prepared/<xid>` row whose xid is InDoubt (reinstalled from the WAL) is just deleted;
- a row whose xid is Absent (never logged, or partly logged and dropped as aborted under the torn-tail rule) is prepared again;
- then steps 3 and 4.

The resolver and gate start only after the open, so no xid is decided while its row still exists (perf2's constraint). A crash at any step therefore reopens to a fully promoted file, with each share in doubt exactly once.

**An older build on a file left mid-promote** isn't supported, because adopted_features forbids a downgrade below `replicated_prepares`. FORMAT.md and the upgrade notes say what happens: such a build doesn't know `promoting`, so it reinstalls the shares already converted as in-doubt prepares (incompat bit 2 lets it open them) and keeps the file a replica that accepts applies, with those shares' holds on rows its applies may write.

**Holds after the conversion:** a converted share's reads and writes are held as any in-doubt share's are, through `reinstall_external_share`'s hold path. The primary's holds had kept conflicting commits out of the feed since the prepare, so validation passes. D336 interplay: a tail replay on the promoted copy is refused on those holds (`Conflict`/`Busy`) until the share is decided; with ICR 0147's MUST 4 (A), the resolver defers while a tail is PENDING and the replay's (b) path drops and applies the tail's copy.

## Why
- **A separate queue, not a `Next` variant:** `Next` is exhaustive, and changing it breaks the internal line. D331 kept it the same way.
- **Opaque per-participant shares:** the conversion needs each participant's mutations and reads exactly as the primary logged them. `prepare_replicated` re-plans them on the replica's own shards.
- **The state table, not a new table:** replica files already carry REPLICA_TABLE and ro_compat bit 0. A new reserved table would need a compat bit (D336 Amendment 4's lesson).
- **`prepare_external` per share, then the deletes:** a share spans its participant shards, and only the full set of participant records makes it InDoubt at open. So per-shard atomicity of the record and the row delete wouldn't be atomic for the xid (perf2).

**In-doubt limits:** the conversion's prepares count against the promoted copy's own in-doubt limits (`in_doubt_limits`, `--txn-max-in-doubt`). A replica's limits must be at least its primary's, or a promote stops at the conversion, refusing with a message to raise them and promote again (perf2).

## Not in this ICR
- The cluster's use of these: asking for prepares, the start-of-stream cap, the vote, `feed_head` and MUST 4. That's PR 4b, amending ICR 0146. Four points it must keep (cli692, simp724 and perf2 on #2337):
  - a Prepared's ack isn't durable at its n: after a restart the copy re-acks `(T, 0)`, below what it acked, so the owner's frontier must accept a lower re-ack (D335's "replace even lower");
  - `feed_head` must count prepares: the pump's highest `(s, n)` assigned;
  - the vote's position is the first send's `(s, n)`, and a re-delivery is never lower;
  - the vote treats an xid with no assigned position yet as wait, never as passed or covered, and the pump's assignment wakes it. Nothing answers the TM from the engine's install, and coverage is never judged by a share's WAL record position: a share passed over while not yet in doubt goes out after commits read after it (simp724 and perf2).

## Amendment (D335 PR 4b, coordinator 2026-12-06/07; simp724, cli692): the cluster's use, with positions per stream

**Asking for prepares.** Map feature `replicated_prepares`, adopted as `tail_replay` is (`ClusterMap.adopted_features`). Once it's adopted, an owner's `FollowAcked` stream turns on `include_prepares` at its start, and every batch carries `ReplicationBatch.event_n = 5`. A plain `Follow` is unchanged, with no `event_n`. A `FollowAcked` stream opened before adoption carries no prepares, so the owner ends it once the cluster adopts the feature (`Unavailable`), and its copy follows again with them: no vote could count it otherwise. Until adoption, a spanning transaction that writes a `replica_acks` partition is still refused at its commit, as in D335 PR 2a.

**Positions are per stream.** This replaces "Not in this ICR"'s second and third bullets. A share that isn't in doubt yet is passed over (above), so two streams can deliver the same share after different commits. A position is therefore an `(s, n)` of one stream:
- `s` is the stream's position after the event;
- `n` counts the prepares delivered since `s` was reached;
- only a prepare moves `n`, and any other event keeps it, or resets it to 0 once `s` moved;
- the copy acknowledges `(applied, n of the last event applied)`, and resets `n` to 0 at each stream's start.

No position of a prepare is compared with another stream's acknowledgements.
- **Coverage:** a counted replica holds share X when its live stream gave X a position `p` (its first send on that stream) and it acknowledged `p` or past it. The owner keeps `xid → p` per stream generation. An entry leaves when that stream delivers X's decided commit or abort, and the whole map leaves when the stream ends.
- **The vote:** a covered writing branch on a partition with `replica_acks` k votes yes only once k counted replicas hold its share (`wait_prepared`), with a write's timeout, lease and close. A share no stream has given a position yet waits, and the pump's assignment wakes it. The frontier and commit waits are unchanged, since commit positions are global.
- **The home's decision row:** an ordinary covered commit, held by k of the home's replicas before any branch is decided.
- **feed_head and settle (MUST 2):** `feed_head` stays the last commit's position (this amends numbers.md:576), less the seqnos at its top that shares in doubt took: a prepare reserves its commit's seqno, and nothing is delivered at it until the share is decided (later commits pass over it), so no copy reaches a head that is one meanwhile (found by MUST 3's test). The settle target and the `LocalPartition.feed_head` a planned promote waits for both use it. A change of replicas or k also captures the owner's in-doubt xids (`in_doubt()`), read inside the acks lock. It settles once the frontier reaches the commit target AND k of the new replicas hold each captured share. A captured share that is no longer in doubt is swapped for a commit target at the head read after it.

**Invariants (simp724, cli692):**
- **I1:** an acknowledgement proves what it covers for its generation. A held prepare is durable before its acknowledgement (the inert row rides the run's commit with the token), and every reopen is a new `FollowAcked` call, so a new generation.
- **I2:** a vote answers only from under the acks lock, with the configuration current then. The settle capture is read under the same lock, and a prepare returns only once it's in doubt. So a vote either counts under the new configuration, or its share is in the capture.
- **I3:** a covered failover's candidate must hold, or have applied the outcome of, every share in the union of the counted copies' held prepares, read over its R − k + 1 survey. A k-covered share is on k copies, so one of any R − k + 1 holds it. This is the same argument that covers commits.
  - **One snapshot (simp724's finding on #2375):** a copy reads its position, its held prepares and its resolved shares from one snapshot of its state table, which an apply writes in one commit. Read apart, an apply between the reads could drop a share whose decided commit the position doesn't show yet. A copy whose holdings can't be read answers its replica state as unspecified, and isn't counted. A copy's reported position keeps `n` at 0: copies are ranked by commits, and their prepares are checked by the rule below.
  - **What a copy reports (coordinator's ruling on #2375, from cli692's and simp724's proposals):** `held_prepares = 45`, each `PrepareRef { xid, seqno }` with `seqno` = s_X, the commit seqno its prepare reserved, which the share's inert row and its replicated `Prepared` carry. `resolved_prepares = 47`, each with `seqno` = applied_at, the copy's applied position after it applied the share's decided commit or `Aborted`. And `resolved_complete_above = 48`: the list is complete from there up.
  - **The rule.** For each share X in the union, with reserved seqno s_X, a copy at M is eligible for X if it holds X or lists it resolved. Otherwise, if s_X ≥ M's `resolved_complete_above`, M never got X: P blocks before 4b-2, naming X, and 4b-2 transfers it. Otherwise it's unknown: P blocks, naming X and that M's record no longer reaches back to it. A resolved X is never transferred, so it can't be committed twice.
  - **Why it's sound.** A share's decided commit lands at s_X, and its abort at a later seqno of its own. A stream's applied position never goes backwards, so a copy that resolved X has applied_at ≥ s_X. Rows are swept only below `resolved_complete_above`, which is one past the highest applied_at swept. So if s_X ≥ `resolved_complete_above` and M resolved X, its row is still there.
  - **Pinned by tests:** pigeonhole's `a_resolved_shares_position_is_at_or_past_its_reserved_seqno` (a commit and an abort, each with the feed passing over s_X first) and the cli's `a_streams_numbering_counts_prepares_per_position_and_forgets_resolved_shares` (positions only rise in delivery order).
  - **A (re-)bootstrapped copy (simp724's and cli692's finding on #2375):** its copy at T carries every outcome at or below T, with no resolved row. So `begin_replication` stores `resolved_complete_above` = T + 1 in the commit that stores its state, and a first apply from nothing stores one past its start. A share reserved below T that another copy still holds is then unknown, which blocks, never one the copy never got, which 4b-2 would transfer and commit twice. Pinned by pigeonhole's `a_bootstrapped_copys_resolved_list_is_complete_only_above_its_snapshot` and a failover unit case.
  - **No holder position in the rule.** The feed passes over s_X while X is in doubt, so a holder can sit above s_X and still hold X. Neither a holder's position nor an owner-sent floor can stand in for s_X (both proposals that tried were withdrawn).
  - **Bound:** a copy keeps a resolved row for `--txn-outcome-retention` (a day by default) within 1 MiB. Past either, its next apply that records one sweeps the oldest applied_at first, in that apply's commit, and raises `resolved_complete_above`. A truncation only costs liveness: a covered failover blocks, naming the share, when a copy still holds a share whose outcome M applied longer ago than the retention. An operator who sees that block can promote with `--allow-loss` after checking the share's outcome at its home, or bring the old owner back.
- **Before 4b-2,** a copy at M that never got a union share keeps P down, naming each share and a copy that holds it ((iii)). `phdb cluster promote` of an operator-fenced owner refuses a copy that lacks a share the owner holds in doubt (unless `--allow-loss`, and the event then names those shares). It no longer refuses one that holds them all.
- **Reconnect:** a copy whose stream ends after it acknowledged X follows again from its token. #2189's resume rule re-delivers X while it's in doubt, so the new stream gives it a position and the copy acknowledges it again.

**M lacks a union share (4b-2):** the copy at M (the highest position) can lack a share X that another surveyed copy H holds, since X went out to M after a later commit c. M promotes with X transferred from H:
- **Which shares transfer:** only those the I3 rule says M *never got* (s_X ≥ M's `resolved_complete_above`, and X neither held nor resolved at M), taken from a **counted** copy's answer. An unknown share (below M's floor) or a resolved one is never transferred, so it can't be committed twice.
- **On the wire** (numbers recorded in numbers.md):
  - The survey asks for the shares with `StatusRequest.held_prepare_shares = 2`, and a copy answers in `LocalPartition.held_prepare_shares = 46`.
  - Each share is a `HeldPrepare { xid = 1; repeated bytes shares = 2; fixed64 checksum = 3; uint64 seqno = 4 }`, where `seqno` is s_X. The checksum is xxh3 over the xid's length and bytes, s_X (LE), then each share's length and bytes.
  - The promoter carries them to M in `StampRequest.transfer_prepares = 12`.
  - The answer comes from the same snapshot as the copy's position and held list (`replica_holdings`), up to `--txn-max-in-doubt-wal-bytes`. Past that the copy answers none, and the failover blocks, naming the xids at stake.
  - The stamp must fit the target's request limit, which it reports as `NodeStatus.max_request_bytes = 21`. The promoter totals the encoded shares for each target. If they exceed that limit plus the forward envelope (64 KiB), less a 4 KiB allowance for the stamp's own fields, the copy gets the (iii) block naming the xids, and nothing is stamped. A target that reports 0 is unknown and blocks the same way (cli692's SHOULD 3 on #2387).
  - The CLI's survey decodes answers with no size limit, as the writer's does, so shares between 4 MiB (tonic's default) and the 16 MiB cap aren't read as no answer (SHOULD 2).
- **At M's stamp:**
  - M rechecks each share's checksum and xid, and that every body is an `ExternalShare` of that xid.
  - **I3 again, atomically (simp724's and cli692's blocker on #2387):** between the survey and the stamp, M can apply a share's decided commit or abort from what it had buffered, or sweep past s_X. `hold_transferred_prepares` therefore:
    - takes the apply gate exclusively (applies hold it shared from their check through their commit);
    - reads `replica_holdings` on one snapshot;
    - refuses the whole call if any xid is held there, resolved there, or below `resolved_complete_above`;
    - commits under the same gate.

    The stamp fails, M stays a replica, and the failover surveys again. Pinned by the library's `a_transfer_of_a_share_whose_outcome_the_copy_applied_since_is_refused` and the stamp's `a_promote_refuses_to_transfer_a_share_whose_outcome_the_copy_applied`.
  - It then writes them as its own inert prepares, durably and in one commit (`Engine::hold_transferred_prepares`), **before** `db.promote()`.
  - The promote's conversion then takes them with the rest, so their locks are held before any write and they appear in the converted list the resolver defers under a PENDING tail.
  - If any check fails, or M already holds that xid, the stamp is refused, nothing is written, and M stays a replica.

**A promote with transfers left pending.** This is cli692's MUST on #2387, and the coordinator ruled option (b) with recovery path u2.
- **The count.** The starter records `FailoverEvent.transfers = 22`, the share count, in its PENDING event.
- **Mixed versions (cli692's Q3).** A transfer, and with it field 22, happens only once the cluster has adopted `replicated_prepares`. Adoption needs every node on a 1.4.0 build with 4b-2, so no writer that ignores field 22 can resume such a promote.
- **A stamp that stopped after the copy's promote (simp724's and cli692's MUST; option (ii)).** The stamp records the transferred xids beside its intent (`<P>.phdb.promoting.transferred`) once they're held, before the promote, and removes the record with the intent.
  - M's node reports a pending promote's file that is no longer a replica as a primary (role OWNER).
  - The writer and a rerun count it as "promote started", like a stamped copy, and finish it with no transfers.
  - The finishing stamp checks every recorded xid in doubt in the file.
  - Holdings are never rebuilt from the promoted file: its resolved rows and floor went with the replica state, so I3 would re-transfer a share M already resolved.
- **The resumer.** The writer resumes a pending promote only in these cases:
  - its copy is stamped;
  - or the event transfers nothing and the copy is closed.

  Otherwise, under `replica_acks` or with transfers, P is blocked, and the pending promote and the way out are named. At `replica_acks` 0, where no failover claims coverage, D330's rule may still supersede the pending promote with a promote to another copy (Amendment 1's S2), as before. P never falls through to the candidate rule. The pending map took M out of P's replicas, so that rule would count the others alone and could call one covered that lacks writes only M acknowledged. That fall-through also hit a pending promote whose target is down (#2391), which the same block closes.
- **The stamp.** On a file that's already a primary, the stamp refuses non-empty transfers and never skips them, unless every transferred xid is already in doubt there (the starter's own rerun).
- **Recovery (u2).** The operator reruns the promote.
  - M's node reports its copy, closed by the pending promote, from one snapshot of the file: its position and holdings.
  - `candidates` counts it as the replica it was.
  - The CLI's covered check doesn't trust the earlier run's claim while the event transfers shares and the copy is unstamped, so the rerun computes and carries them again.
- **Tests.**
  - `a_pending_promote_is_finished_only_when_safe_and_otherwise_blocks`, which includes M down;
  - `a_pending_promotes_closed_copy_counts_as_its_replica`;
  - `a_stamp_with_transfers_on_a_copy_promoted_without_them_is_refused` (the bad order);
  - `a_stamp_rerun_whose_transfers_already_landed_is_accepted`;
  - the e2e `a_promote_with_a_transfer_whose_starter_stopped_before_its_stamp_is_rerun`.

The transfer is valid because c committed under X's holds on the old owner, so c touches none of X's rows. Tests: the four `spanning` cases (k1/R2 and k2/R3, each committed and aborted), each checking the new owner's feed delivers the decided commit once; `a_promote_refuses_a_transferred_share_that_fails_its_checks`; and the failover unit case `a_copy_at_m_that_never_got_a_share_takes_it_from_a_counted_copys_answer`.
- Rejected: waiting on a share not yet in doubt instead of passing it over. A feed could then hang on a prepare that never reaches in doubt.
- Rejected: promoting H after catching it up from M. That needs copy-to-copy following, which D328 doesn't have.

**Deferred shares (MUST 4, option A):** while P has a PENDING tail (ICR 0147), the resolver doesn't decide the shares P's promote converted: the tail may commit one, and the replay's (b) path decides it with its mark in the same commit. The resolver decides them once the tail is DONE or DISCARDED, and until then `Status` gives each one's reason as deferred. The converted list is written and synced as `<P>.phdb.converted` before the copy's promote (a crash leaves a superset), so a restart during PENDING keeps it. A list that can't be read, or has a line that isn't hex, defers every share in doubt on P (fails closed, cli692). The next promote replaces it, and a drop of the partition removes it. A share prepared on the new owner after the promote can't be in the tail, so it's resolved as any other (cli692 on #2375).

**The promote's open keeps the feed (#2375):** a cluster promote converts the copy's inert prepares while its stamp holds the file open. On a node serving with a change feed, that open has the feed on too (`change_feed_keep_last`, so the copy's history stays). The conversion's ExternalPrepare records are then logged by a session that feeds the tables, and the new owner's feed delivers each share's decided commit. Opened without the feed, the decide's commit found its prepared share missing from the history, and every subscriber of the new owner expired (`FeedExpired`, a gap before the share's seqno). A node without `--change-feed`, and offline `phdb promote`, open without mentioning the feed, so they inherit whatever feed the copy's file records (D310's amendment): a fed file stays fed through the conversion, and a file with no feed has no history to keep. Tests: `a_promotes_stamp_without_the_flag_keeps_the_copys_recorded_feed`, `promote_of_a_fed_copy_holding_a_prepare_keeps_its_feed`, `a_promote_by_an_open_that_doesnt_mention_the_feed_keeps_the_files_feed`.

**Engine and library additions (hidden, not part of the stable API):**
- `PreparedEvent.id` and `PreparedShare::seqno` (s_X). The replicated `Prepared` (body tag 3) now carries it as a u64 after the tag, and the inert row's value starts with it (FORMAT.md). Both were unreleased.
- `Engine::push_replicated_resolved` and `push_replicated_resolved_floor` write the `resolved/<applied_at BE><xid>` rows and the floor cell into an apply's commit.
- `Engine::replica_holdings` and `Pigeonhole::replica_holdings` read the state, held, resolved and floor from one snapshot, with a test-hooks seam inside the read. `Pigeonhole::keep_resolved_prepares` sets the bound.
- `Engine::in_doubt_seqnos` and `Pigeonhole::in_doubt_seqnos` (each share in doubt with the seqno its prepare reserved) feed the settle head: nothing is delivered at a reserved seqno while its share is in doubt, though later commits pass over it, so only seqnos at the head's top are left out.
