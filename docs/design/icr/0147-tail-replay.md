# 0147: what a partition's new owner replays an old owner's tail with

**Status:** Proposed (D336 PR 1, #2148; numbers: coordinator, 2026-11-26).

## Change

`pigeonhole-engine` (hidden, outside the stable API) and `pigeonhole`, behind the new hidden feature `__unstable-tail-replay`. That feature turns on `__unstable-replication` and `__unstable-txn-prepare`, and `phdb serve` turns it on. All of it is additive.

```rust
// pigeonhole-engine
impl WriteBatch {
    /// One change exactly as a primary logged it, beside the batch's ordinary writes.
    pub fn push_logged_beside(&mut self, table: TableId, family: FamilyId, kind: Kind,
        row: &[u8], qualifier: &[u8], ts: Timestamp, stored: &[u8]) -> Result<()>;
}
impl Engine {
    /// `commit_logged`, tagged with `xid`.
    pub fn commit_logged_with(&self, batch: WriteBatch, durability: Option<Durability>,
        xid: Option<&[u8]>) -> Result<CommitInfo>;
}
impl Txn {
    /// The row at the snapshot as stored: every version and delete marker, in logged form.
    pub fn read_row_logged(&mut self, table: TableId, row: &[u8]) -> Result<Vec<CopiedCell>>;
}

// pigeonhole, #[cfg(feature = "__unstable-tail-replay")], #[doc(hidden)]
impl LoggedBatch<'_> {
    pub fn tag_xid(&mut self, xid: &[u8]) -> &mut Self;
}
impl Transaction {
    pub fn push_logged(&mut self, table: &Table, row: &[u8], family: &str, kind: ChangeKind,
        qualifier: &[u8], ts: u64, stored: &[u8]) -> &mut Self;
    pub fn read_row_logged(&mut self, table: &Table, row: &[u8])
        -> Result<Vec<replication::CopiedCell>>;
}
```

## Why

D336 (#2148) replays an old owner's unreplicated tail into the partition's new owner after a failover or promote.
- A plain tail commit is one logged batch, tagged with its origin (`LoggedBatch::tag_xid`). The xid names the origin's history epoch and seqno, behind a version byte, so the new owner's feed delivers the origin and a later replay of the same commit skips it.
- A tail commit that wrote a text or vector index, or a D311 memory store, is replayed as **one transaction** (D336 Amendment 3):
  - the index's own writes go through the index's paths (`*_in`);
  - the plain changes go in exactly as logged (`Transaction::push_logged`);
  - the transaction reads the source row raw (`Transaction::read_row_logged`) to decide whether anything newer is there.

**A vector id's "nothing newer" (D336 Amendment 3, V1, option A; the vector crate, ai1249):**
1. `M{id}:map:l` carries the id's last client write's timestamp. The index's moves (`split`, `split_paged`, `reassign`, `merge`) rewrite it at its stored timestamp, read in their transaction, never above it. The one exception is a vector with no mapping, which only a broken index has (`verify` reports it): a move gives it one at the move's own timestamp. So in that case alone, `M{id}`'s newest timestamp is a move's, and the replay would wrongly supersede a tail write older than the move. A reassign to the list a vector is already in never happens: phase 2 moves only out of a neighbour, into one of the split's two lists.
2. A client insert or upsert writes it at the commit's fresh timestamp, in the same commit as its `L…:vec:{id}` write. That includes an upsert within the id's own list, and a bulk load's repeat of an id.
3. `L…:vec:{id}` cells take the move's fresh timestamp. A move leaves a delete marker in the old list, and a marker hides every version at or below its timestamp whatever the commit order (FORMAT.md §2), so a vector moved back into that list at its old timestamp would stay hidden.
4. D336's replay checks "nothing newer" for a vector id by reading `M{id}` raw: its newest version, the row tombstone and the `map:l` column delete. Anything strictly above the tail change's timestamp supersedes it.
5. **A client write is told from a move by its timestamps** (PR 3b, agreed with ai1249). A client write of `id` is an `L…:vec:{id}` change with an `M{id}:map:l` change at the same timestamp, in the same commit. By 1 and 2, a move never writes that pair, except for 1's exception: there, a move reads as a client upsert of the id with its stored vector. The design note's first rule, "an `L` write with no `C{list}:meta:v` in its commit", would have lost an index's first insert, which writes list 0's version in its own commit (`write_bootstrap`). That exception stays, documented: healing the mapping at the vector's stored timestamp would sit under the newer delete marker that left the id unmapped, and the vector crate can't read that marker's timestamp (the coordinator, dropping ai1249's heal PR). It touches only an index `verify` already reports as broken.

The index's own reads (searches, `verify`, the moves' reads) are at seqno snapshots, never bounded by timestamp, so a mapping a move rewrote at an older timestamp is seen by every read after the move's commit (simp724).

## Semantics

**`push_logged_beside` / `Transaction::push_logged` (simp724 on D336 PR 1):**
- **The batch stays an ordinary one.** `WriteBatch::push_logged` marks a whole batch logged, so `route` would skip the counter prepare, the HLL and bloom conversions and the row-delete expansion for every mutation in it. These changes are kept in a second section instead.
  - `logged()` still means "a logged section and no ordinary one".
  - A mixed batch takes the ordinary path, so a replica refuses it as it refuses any own write.
  - `commit_logged` and `apply_replicated` refuse it (`InvalidArgument`: not a logged batch).
  - A batch that `push_logged` marked, with changes beside it as well, is refused at commit (`InvalidArgument`).
  - `check_and_mutate` refuses a batch with changes beside it (`InvalidArgument`; simp724's P1 on #2235). Its check that the batch touches only the checked row reads the ordinary part, so it would not see them.
- **Order inside the commit:**
  - `route` rewrites the ordinary part first: row deletes expanded, counter writes prepared, the fixed counter timestamp, conversions.
  - It then appends these changes unchanged, after a logged batch's checks: each family in its table, a merge's operator known, the table's tablets present. Their shards are added to the commit's.
  - So where an ordinary write and one of these write one cell at one timestamp, this one wins (D34's last mutation). That includes a `delete_row`'s family delete at the commit's timestamp, which a logged cell at that exact timestamp survives.
  - Below `route`, the builder is all stored form. Shards, WAL replay, cross-shard shares and the feed see no difference.
- **The timestamp floor isn't raised** to these changes' timestamps, as for `commit_logged`: the caller decides. D336 §5 doesn't raise it, on purpose (the owner's decision): a replayed cell is a write with an explicit timestamp. So an ordinary write in the same transaction, or a later one, without a timestamp takes the clock. It can sort below a logged change's timestamp, and the logged change then wins whatever their order.
- **Admission** charges these changes' bytes too (`batch_bytes`). A batch of them alone picks its admission shard by its first one.
- **The caller's row checks count these rows as written.** `phdb serve`'s replay must pass them through:
  - the D331 range gate (`touches`, the move's fence, `check_keys`);
  - D329's read holds on written rows;
  - the write gate the replay runs under (D326).
  
  D336 PR 3 does this. The engine has no row check of its own to bypass: it routes these rows to their shards like any write.
- **Validation:** a transaction's validation is by its read set, so these changes conflict as any write does with another transaction's reads.

**`read_row_logged`:**
- The row at the transaction's snapshot as a range move's copy reads it (`Engine::copy_range` over `[row, row\0)`): every version and delete marker a reader there could need, in logged form, a counter or aggregate family's operands folded into their base.
- It records a read of every family of the table (as `get_row` with no families). A commit to the row after the snapshot, a delete marker included, then fails the transaction with `Conflict`, and the replay decides again on a rerun.
- **Its limit:** what compaction already dropped below every live snapshot isn't there, as for `copy_range`. A delete marker compacted away with the versions it covered no longer hides anything older, so a tail put below it is visible again, as any write at that timestamp would be.

**`commit_logged_with` / `LoggedBatch::tag_xid`:**
- The tag is a spanning commit's trailer (D329 2b), written only by the routing step that writes `Transaction::tag_xid`'s (`tag_routed`). That step sets `incompat` bit 2 first.
- So there's no new format or feature bit (the coordinator's condition). The replay's version byte is inside the tag's bytes.
- 1–255 bytes, checked when the commit is routed. `None` is `commit_logged`.

## D336 PR 3a: what the replay adds

Two more hidden calls, under the same feature, and one wire field. All additive.

```rust
// pigeonhole, #[cfg(feature = "__unstable-tail-replay")], #[doc(hidden)]
impl LoggedBatch<'_> {
    /// `commit`, at `durability` (`commit_logged_with` with the engine's durability).
    pub fn commit_with(self, durability: Durability) -> Result<CommitInfo>;
}
impl Feed {
    /// Whether the commit the last `next` delivered was feed-silent (a range move's copy
    /// or cleanup): the tail source tells the replay, which skips it by name.
    pub fn delivered_silent(&self) -> bool;
}
```

- **`commit_with`:** a replayed commit is one logged batch with its mark, at `GroupSync`, so the mark is durable with the commit it records. `commit` keeps the database's default durability.
- **`ResolveTxn.read_only` (`cluster.proto`, field 3):** the replay asks a share's home what its decision row says, and nothing more. The home answers COMMITTED or ABORTED from the row and UNKNOWN for no row, and records nothing; the resolver's own ask records an abort over an absent row (D329 2b), which must never follow from a replay.
  - **Mixed versions:** a node that doesn't know the field ignores it and runs the resolver's ask, which may record that abort. No released build has `tail_replay`: a replay runs only once the cluster adopted it, so every node of the map knows `read_only` by then.
- **The replay's rows pass the caller's checks** (above):
  - D331's range gate: each replayed row as a write (`RangeState::check_rows`), before anything is dropped or written. A refusal stops the run, which a rerun resumes from the mark. While the tail is PENDING, no move of the partition starts (D336 PR 2).
  - D329's holds: the engine's, which see a logged commit as any (`overlaps_undecided` reads the batch). A commit writing a row an undecided share read waits for the decision, and one writing a row the share writes is ordered by the decision's seqno (D271).
  - The write gate (D326): each commit enters it, and the drop of (b) below does too.
- **Amendment 5's (b), drop then apply:** a share the new owner's copy holds in doubt is first dropped (`Pigeonhole::decide(xid, false)`), then applied with the mark in one commit. The drop writes no data, no decision row and no feed event: an external share's abort delivers nothing (the engine's feed reader). A crash between the two leaves the share decided nowhere here and the mark unmoved, and the rerun asks the home (a).
  - **When D335 PR 4 lands,** a replicated prepare can be in doubt on the new owner, and "a branch keeps no record of a share it decided" stops being enough: deciding a replicated prepare that a PENDING tail names must then go through the replay's gate and write the mark in the same commit. Whichever of D336 and D335 PR 4 lands second wires it.
    - **The race it closes** (simp724's N2 on #2265): the resolver can decide X between the replay's in-doubt check and its drop. The drop then fails, and the rerun takes (a), finds COMMITTED, and applies the share a second time. In 3a a copy holds no replicated prepare, so nothing reaches it.

## D336 PR 3b: index-aware and memory replay (Amendment 3)

Hidden calls in four crates, each behind its own `__unstable-tail-replay` feature, which `phdb serve` turns on. All additive.

```rust
// pigeonhole
impl replication::CopiedCell {
    /// The cell's value, typed (a text's bytes, a vector).
    pub fn value(&self) -> Option<Value<'_>>;
}

// pigeonhole-text
impl Index {
    /// `put_in`, with the source cell written at `ts`: the index's rows take the
    /// transaction's own timestamps. Text already indexed writes the source cell only.
    pub fn put_in_at(&self, tx: &mut Transaction, doc: &[u8], text: &str, ts: u64) -> Result<()>;
    /// `delete_in`, with the source column deleted at `ts`, so a newer version survives.
    pub fn delete_in_at(&self, tx: &mut Transaction, doc: &[u8], ts: u64) -> Result<bool>;
    /// The document of an index's `F{doc}` row.
    pub fn forward_doc(row: &[u8]) -> Option<&[u8]>;
}

// pigeonhole-memory
pub mod replay {
    pub enum Replayed { Applied, Skipped(&'static str), Refused { reason: &'static str, detail: String } }
}
impl Store {
    /// A tail commit's changes to the store, applied whole in `tx` or refused whole.
    pub fn replay_in(&self, tx: &mut Transaction, changes: &[(&str, &CopiedCell)]) -> Result<Replayed>;
}

// pigeonhole-vector
pub enum TailCell<'a> { Vector(&'a [u8]), Mapping(&'a [u8]), Other }
pub enum TailReplayed { Applied, Superseded }
impl Index {
    /// A cell of the index's table: a list's vector of an id, an id's mapping, or the index's own.
    pub fn tail_cell<'a>(row: &'a [u8], family: &str, qualifier: &'a [u8]) -> TailCell<'a>;
    /// A tail's client write of `id` at `ts` (its vector, or a delete), through
    /// `insert_*_in` / `delete_in`, unless `M{id}` has anything newer than `ts`. The mapping
    /// (or its delete) is written at `ts`; the vector at the commit's timestamp.
    pub fn replay_in(&self, tx: &mut Transaction, placed: &mut Placed, id: &[u8], ts: u64,
        vector: Option<VectorRef<'_>>) -> Result<TailReplayed>;
}
```

- **One transaction per tail commit,** at `GroupSync`, with the replay's mark (`push_logged`) and its tag (`tag_xid`). A `Conflict` or `Busy` attempt (a text index repairing) runs again, up to 32 times, then the replay stops, and a rerun resumes from the mark.
- **Text:**
  - A document the old owner indexed (its source cell and its `F{doc}` row in one commit) goes through `put_in_at` / `delete_in_at`. It's skipped as `superseded` when the source cell here has anything newer, read raw: its newest version, or a row, family or column delete covering it (ai1249's T1).
  - A source cell written without `F{doc}` (D309 §3's bypass) goes in raw, as the old owner wrote it, and is named `text_bypass`.
  - The index's own rows are never replayed.
  - The source cell carries the tail's timestamp, and `F{doc}` and the postings carry the replay's. A search at a snapshot between the two sees the text without its postings.
- **Memory:** `Store::replay_in` applies a commit's store changes whole or refuses them whole, with ai1249's M1–M4:
  - The commutative cells (`stats:uses`, `peak:*`, `sources:*`) and the namespace counter go in raw.
  - The consolidation loop's state is skipped (`loop_state`), and a configuration change is refused (`memory_config`).
  - A delete is refused when the memory was used since (`peak:last_used`, read by value, since the store's counters take a fixed timestamp). That value is the clock of whoever marked the use (the caller's, when it passes the time), so a skewed caller can move it either way (ai1249).
  - The tail's time for a row is its non-commutative changes' and its deletes' oldest timestamp, never the counters' fixed one (ai1249's S2 on #2294).
  - A write is refused when anything it touches is newer (`memory_newer`), or when its dedup key is held by a memory made since (`memory_dedup_taken`).
  - The store's text and IVF entries are recomputed through their `*_in` paths.
- **Vector:**
  - Each id's client write (rule 5 above, grouped by id) goes through `replay_in`. A cross-list upsert's delete and put are one write, the put.
  - The index's other rows (centroids, versions, counts, the global row, a move's cells) are skipped, and a commit with only those is skipped as `derived_only`.
  - `M{id}` is written at the tail write's timestamp, not the replay's (ai1249's B1): the replay is that client's write, so a second tail write of the id, below this node's clock, still finds the first older and replays after it.
  - So before a commit with vector writes, the replay raises the timestamp floor durably to its newest vector write's timestamp + 1 (`raise_ts_floor`, ICR 0141). This is an exception to D336 §5, for the index's mappings only (option 1, the owner): a client upsert or delete here after the replay must sort above the replayed `M{id}` even when this node's clock is behind the old owner's. Plain cells keep §5 and raise nothing, and a dry run raises nothing.
  - `after_commit` runs once the commit lands. A failure there only delays a rebalance.
- **The range gate** checks the raw rows and the text sources' rows. An index's and a store's rows aren't the partition's rows. No range move carries a store's rows: a move names a table the map places, and the map refuses to place the store's own tables as tables (they follow `MemoryPlacement`, by namespace). An index that follows a table stops a move of that table's ranges (D331 PR 5's plan), so its rows don't move either (simp724's S2 on #2294).
- **A dry run** runs each routed commit's attempt, checks included, in a transaction it drops: it reports `superseded`, the store's refusals and `text_bypass` as the replay would (simp724's S1 on #2294).
- **A tail commit with a D329 share** that writes an index or the store is refused: no cluster transaction writes one.

## D336 PR 4: automatic replay and rejoin

No library call, and two wire fields plus a reserved one activated, all in `cluster.proto` and additive (numbers from the coordinator, `.coord/numbers.md`):
- **`ClusterMap.replay_tails = 19`** (bool, off by default): the map's writer replays each PENDING tail on its own (the owner's Q1). **`Partition.replay_tail = 16`** (optional bool) overrides it per partition, and unset follows the map's. Owners' progress stays `LocalPartition.replay` (42), with no new field.
- **`ClusterMap.failover_rejoin = 12`**, D330's reserved flag, is activated as "rejoin after the tail" (the owner's Q3): a 1.3 map setting it was refused. With it on, a DONE or DISCARDED tail's old node rejoins its partition as a replica.
- **Mixed versions:** all three need `tail_replay` on every node, like the tail's other fields (`uses_tail_replay`). A node that doesn't know them would drop them from a map it rewrites, and no node lacking `tail_replay` can take a map that uses D336's fields.

**The writer's duty** (`tail_auto.rs`), each lease round after the failovers, one step per event:
- **A PENDING tail with replay on:**
  - The owner reports a finished replay of it (C4's test): set DONE. `check_tails` asks the owner again before the map is taken.
  - A replay is running: nothing.
  - Otherwise, at most once per failover window: close the old node's partition if it's still open there, fenced (a source is a closed file, M2); else start the replay on the owner (`Cluster.ReplayTail`), which resumes from its mark.
- **A DONE or DISCARDED tail with `failover_rejoin`,** while the old node still holds the file the event names (its `from_epoch`, closed, with no tail source open), at most once per failover window:
  - `drop-partition` there first (the node isn't listed, so its checks pass as they stand), then add the node to `replicas` (one step, under D335 too), whose install opens the copy;
  - or `close` first, if the partition is still open there, fenced.
  - A node holding a copy (`map::holds_copy`: in `replicas`, or in D335's `replicas_leaving`) is left alone: neither re-added nor its file moved.
  - The file the event names is the once-only condition: once it's moved aside, the event names nothing on the node, so an operator who drops the replica later isn't overridden.
  - **The window between the two** (the coordinator's choice of order over a marker field): an add that fails after the drop is owed in the writer's memory and retried. Only a crash or a change of writer in between loses it, and leaves the node out with its old file aside, which the operator adds back as with the flag off. No write is at stake: the tail is DONE or DISCARDED.

**A fix to 3a:** a dry run reported the mark it read up to, so a finished dry run met C4's test, and a hand-made DONE at its end passed `check_tails`. A dry run now reports its durable mark, and only a real replay can look finished.

## Amendment (coordinator, 2026-11-30; #2336, with D335 PR 4b): the old file's in-doubt shares aren't named in 1.4.0

D336's design (§7 R3, Amendment 1's S-d) said the replay refuses a branch share left in doubt in the old file by naming it: the report would list each such xid with its home's current answer, and a share whose home answers COMMITTED would be reported as known lost. **That report is dropped from 1.4.0.** It's filed Post-1.0 as #2338.
- **Why it can't be in the tail:** such a share was prepared and never decided on the old owner, so it isn't in its feed, and the tail doesn't carry it. Its prepared batch is only in the old file's WAL.
- **What an operator sees instead:**
  - The failover event's `in_doubt_xids` lists the old owner's in-doubt shares as of its last lease renewal (D330), as before.
  - The replay's report names none of them. A tail goes DONE with nothing said about them, and with `failover_rejoin` the old file that holds the prepares is moved aside (`.phdb-dropped`), not deleted.
  - Check each listed xid's home (`phdb cluster status`'s in-doubt lists). A share whose home committed has lost its writes with the old history, as the guide's "What can be lost" says.
- **Where it applies:** with D335 PR 4, a covered failover's promoted copy holds every share the old owner voted yes on, as a replicated prepare, and its resolver decides it by asking the home. So the list matters for partitions at `replica_acks` 0, and for a promote with `--allow-loss` or in a degraded `ASYNC` fallback.
- **No behaviour changes:** no data is lost that the design kept. The design only promised a report.

**A correction to D336 §8, with no effect** (audit120): the design said a range move's catch-up (`RawCommits`, D331) carries a commit's raw tag, so a move after a replay keeps the mark on the moved commits. `RawCommit` has no tag field, and none is added. Nothing reads one there: the catch-up's commits are feed-silent on the target, so no subscriber or later replay sees their tag, and no move of a partition starts while its tail is PENDING (D336 PR 2).

## Not in this ICR

- **`promoted_from`** (D336 §3) is dropped (Amendment 4). The fork token lives in the promote intent's sibling file, in a `__phdb_cluster` row written with the identity, and in the map. It's cli-only, with no format change.
- **The tail source's open** needs no engine change. The source takes no writes, so retention trims nothing between its open and the retention hold (`hold_feed_retention`, ICR 0141) the cluster layer takes right after it. D336 PR 3 takes it.

## Callers

`phdb serve`'s tail replay (D336 PR 3). Tests: `crates/pigeonhole/tests/tail_replay.rs`, `crates/engine/tests/it/logged_beside.rs`, `crates/memory/tests/tail_replay.rs`, `crates/vector/tests/tail_replay.rs`, and the cluster's `tests/fence/tail_replay.rs` (with PR 3b's text, memory and vector tails) and `tests/spanning.rs` (the read-only resolve). The `delete_row` tie (a logged cell at exactly the commit's timestamp) has no test, because a test can't pin the commit's timestamp.
