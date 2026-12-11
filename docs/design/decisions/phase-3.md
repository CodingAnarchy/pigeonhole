# Decisions made in Phase 3 (D194–)

Indexed in [README.md](README.md). Numbers are permanent and continue from Phase 2; code and docs cite them as `Dn`.

<a id="d194"></a>
## D194 — Reads skip superseded memtable versions through a writer-only, process-local stale-tail index (approved; owner decision, 2026-10-09; memtable, engine, compaction, #387; alternative deferred as #397; refined by D277: the tail now lives in the shared node, and reader processes skip too)
**Owner decisions.**
1. A writer-only acceleration structure is acceptable. Reader processes have no index: they read the same data with the same results, at today's cost.
2. The alternative, a skip offset stored in the shared-memory node, is not taken now. It would serve reader processes too, but needs FORMAT and `ShmLayoutVersion` changes, and since nodes are written once it could only point backward. It is kept open as #397 (Phase 4), to revisit before 1.0 only if reader-process latency matters.

**Why.** Under D193 the remaining Phase 2 gap is the wide-row read tail. On sparse-wide's hot rows a row read or scan steps, per returned cell, about 2.05 memtable entries and 0.017 SST entries: about 1.05 superseded memtable versions per cell. Each one passed costs about 460 instructions (Linux callgrind), whichever source it comes from: the merging heap re-sift, the resolver's column check and the source's own advance (about 63 of the 460 for a memtable). The resolver already stops resolving a column once its version limit is reached (`col_skip`), but it still steps every remaining version, up to `SKIP_STEPS` (8) before it seeks. Making the step cheaper was tried and measured: a tight skip loop (#375, +3.4% flushed), a runner-key cache (#377, +1.1–1.2%), other `SKIP_STEPS` values (all worse than 8), and an early flush (#383/#386, which moved the versions into L0 and made the gate p99 worse). What is left is not stepping the stale versions at all. A fully compacted hot row reads at about SQLite parity (about 1,340 instructions per cell against about 1,300), so the stale memtable versions are most of the gap.

**The idea.** When the writer inserts a node `e` whose level-0 successor at insert time is in the same column, it records `tail[e]`: that successor's own `tail` entry if it has one, else the successor. `tail[e]` is therefore a node of the same column after `e`, as far down the column's version chain as was known when `e` was linked. A reader that has finished a column (the resolver has set `col_skip`) and whose merging cursor's top source is that memtable, positioned on a node `e` with a `tail[e]` entry, moves that one source to `tail[e]` and then steps it, inside the memtable cursor and without the heap or resolver, while the key is still in the column. Then it re-sifts the heap once. A missing entry, any other source on top, or a cursor from a reader process means stepping exactly as today.

In the common overwrite pattern (each new version has a newer timestamp, so it is linked in front of the previous newest), the chain `p3 → p2 → p1` gets `tail[p3] = tail[p2] = p1`. A read that returns `p3` and finds `p2` next jumps to `p1` and steps once, to the next column. A hot cell with hundreds of versions is passed with one lookup and one step, instead of eight steps and a seek.

**Where it lives (FORMAT unchanged).** The index is process memory owned by the writer's `Memtable`, never in the arena or the shared layout. The skiplist nodes, the header, `ShmLayoutVersion` and FORMAT §11 stay exactly as they are, so nodes are still never modified after linking. `Memtable::reader()` hands its `MemtableReader` an `Arc` of the index, and `MemtableReader::open` (reader processes, from a published view) gets none. The index is a fixed-capacity, write-once, open-addressed table of `(node offset, tail offset)` pairs in `u32` atomics, sized from the memtable's chunk budget. The writer fills an entry before it links `e`, so a reader that reaches `e` finds the entry or, if the table was full, falls back to stepping. Entries are never changed or removed, and the table is dropped with the memtable. That lifetime is covered by the `Pin` the reader and its `ArenaSlice`s already hold, because `tail[e]` is always an offset in the same memtable.

**Correctness.** The claim is that every node passed over by a jump is one the read would have stepped past without effect.
1. **Same column, older.** Nodes are only inserted, never removed, and key order is row, family, qualifier, then timestamp descending, then seqno descending. Every node between `e` and `tail[e]` in key order, including nodes linked after the entry was written, is in `e`'s column and sorts after `e`.
2. **Only after the column is finished.** The jump is taken only where the resolver already discards the rest of the column (`col_skip`: the version limit, D76's folded `versions`, is reached, or a predicate failed). There, every remaining entry of the column, from every source, is discarded today. The jump changes how this source passes them, not which entries count.
3. **Deletes (D38, D9).** A `CellDelete` at timestamp `T` hides every version at exactly `T`, whatever its seqno, so it can "un-shadow" nothing older but must be seen before a version at `T` is returned. The resolver already processes every entry at the returned version's timestamp, across sources, before it returns that version and sets `col_skip`, so a delete at the same timestamp is never jumped. Deletes at older timestamps (cell, column or family) only hide versions the read has already decided not to return. Family delete markers sort before the family's columns, so a jump inside a column never passes one.
4. **Snapshots (D191) and time bounds.** The jump starts only after the resolver has applied the read's snapshot and timestamp bound to the column. Entries the snapshot cannot see, or above the time bound, are already skipped by those rules; entries below are discarded by (2). So the index needs no seqno and gives the same result at every snapshot.
5. **Merge operands and counters (D186).** A column whose returned value is still accumulating operands has not set `col_skip`, so its operands are stepped as today.
6. **Concurrent writer.** A reader that loads `next[0]` from `tail[e]` uses the same Acquire load as every step, so new links behind the tail are seen or not exactly as today.
7. **Compaction, flush and backup.** They do not use the index: their cursors have no version limit, and flush GC (D191) reads its memtable through the resolver-free `StreamGc`.

**Reader processes.** They have no index and keep stepping, with unchanged results and cost.

**Expected effect and costs.**
- **Reads:** about 1.05 stale steps per cell (about 480 instructions) become a lookup (a few tens of instructions) and one in-memtable step on the hot rows. That is roughly 10–15% of the as-written hot-row read and scan cost (about 2,560 instructions per cell), and more on the hottest cells, which set p99.
- **Writes:** each insert whose successor is in the same column costs one table insert. `commit-one` and `commit-sixteen` must stay within their floors (D193).
- **Memory:** two `u32`s per indexed node, plus slack, in process memory. That is roughly 10% of the arena bytes on the gate's node sizes. The capacity is fixed per memtable, so it never grows.

**Enabling it (amended by D199).** The index is on by default for the writer process; `EngineOptions::memtable_tail_index` stays an option, so it can be turned off. It ships only with its equivalence, loom and Miri tests and sweeps passing. The write cost it adds is accepted for the read gains (D199): about 200 instructions per overwrite commit (`commit-overwrite` +1.57%) and about 100 per timestamped append (`commit-at` +0.88%). The wide-row read and scan p99 with the index on are reported in the #405 gate run, which no longer decides enabling.

*History: Amended by D199 (on by default, its write cost accepted; it was built off, to be enabled only if no shape regressed beyond noise and a gate run moved the wide-row p99).*

<a id="d195"></a>
## D195 — Three instruction ceilings are raised to main's counts, and a change to the ceilings is measured on the current main (owner decision, 2026-10-09; bench, CI; amends D193)
**Decision.** The D193 ceilings for `flushed` (1905 → 1912) and `compacted` (1282 → 1288) are raised to main 99f8929's counts times their 0.3% headroom. `get-sst` is raised from 17883 to 17983, with its headroom raised from 0.3% to 0.5%.

**Why.** The ceilings were measured on a main without #384 (scans reuse their resolvers), which merged just before them. #384 raised `flushed` by 0.4% and `compacted` by 0.5%, within the per-change thresholds, so main was above both ceilings as soon as they took effect. `get-sst` drifted 0.36% on main after #392 and #396, neither of which touches the SST read path: the code-placement variation already seen on other shapes. None of these is a regression to undo. With main above its ceilings, every PR failed the check.

**Process.** A PR that changes `crates/bench/baselines/instruction-ceilings.txt` merges only when its base is the current main, so its CI measured the code it sets the ceilings for. A PR whose base predates a change to that file is rebased before it merges. The coordinator's merge script enforces both. Any other raise still needs an owner decision (D193).

<a id="d196"></a>
## D196 — The async front door: a commit ticket is a handle, misses wake on I/O through a cache-only read tier, and a scan step's unpredicted miss reads synchronously (approved; coordinator and owner, 2026-10-09; pigeonhole, engine, sst, #42; amends the spec's "Sync and async"; full scan fix deferred as #398; amended by D210)
The spec's "Sync and async" section is built over the existing engine (#42). Three points needed a decision.

### Commit tickets are handles (amends the spec line on `commit_with_ticket`)
The spec says `commit_with_ticket` "returns a sequence number the caller can wait on or check later". A commit's seqno is reserved by its owning shard's group leader after submission, so it is not known when the call returns, and assigning one earlier would change the commit path.

**Decision:** `WriteBatch::commit_with_ticket(durability)` submits and returns a `CommitTicket`, an owned handle for the commit in flight.
- `wait()` blocks as `commit_with` does.
- `try_result()` checks without blocking (`None` while in flight; then the same `Result<CommitInfo>` every time).
- `seqno()` is `Some` once the commit resolved successfully.
- With the `async` feature, the ticket is also a future (`IntoFuture`).

Dropping a ticket, like dropping any submitted commit or commit future, does not roll the commit back. The ticket is available without the `async` feature, and it is the C ABI's form of "submit now, learn the outcome later" (D104's exportable list gains it). The async commit futures (`commit_async`, `commit_with_async` on `RowMutation`, `WriteBatch` and `Transaction`) wrap the engine's `PendingCommit`, the same future sync commits wait on. They submit at the call and resolve exactly when the sync commit would return. The commit path itself is unchanged; the engine only gains `Txn::submit`, the non-blocking half of `Txn::commit`.

### Reads that miss wake on I/O: a cache-only read tier (built in #42's second PR)
"Truly async I/O, not `spawn_blocking`", with memtable and cache hits `Ready` on the first poll, needs a read that can stop at a block-cache miss instead of reading the file. **Decision:**
- An SST block read gains a tier. Sync callers keep reading through the file and stay bit-identical (the instruction ceilings must not move). A cache-only read returns a would-block error naming the block instead of reading it.
- An async get or row read takes its view and seqno on the first poll and holds them across polls. On a would-block it submits the block's read through the VFS's completion (`submit_read`), admits the decoded block to the cache and keeps it pinned when the completion wakes it, and then reruns the read. The blocks it already fetched are hits now.
- The internal sst/engine API change is ICR 0014.
- **Fallbacks, counted** in `Metrics::async_sync_reads` (public as `Pigeonhole::async_sync_reads`):
  - A separated value larger than the blob cache limit (`min(MAX_CACHED_RECORD, cache/8)`) is read synchronously inside the async read. This is option (a), approved by the owner; the alternative, keeping the fetched record in the future, is folded into #398.
  - Smaller separated values are fetched asynchronously like blocks (#42's PR 2b): the header of each blob extent the record touches, verified once, then the record, read in pieces joined into one completion when it spans extents.
  - A block the cache cannot keep (capacity 0, or larger than a cache shard) makes the read synchronous for its next attempt, as do more than 64 fetches for one read.

### Scan streams prefetch, and an unpredicted miss inside a step reads synchronously (owner decision; #398)
A scan step can need a block in the middle of the merging cursor's and the resolver's work. Restarting the step there, as a get restarts, would need resumable steps through those layers. **Decision:**
- `Scan::stream` asks each source for the block its next step will load and fetches the uncached ones asynchronously before it steps. Blocks are fetched only as the consumer polls (the spec's backpressure).
- A step that still misses (a block it did not predict, for example after a long skip) reads that one block synchronously. Each such read is counted in a visible counter, and the behavior is documented on `Scan::stream`.
- The full fix, resumable steps, is deferred as #398 (Phase 4).

### Which calls get an async form (owner decision, 2026-10-09)
The spec says every operation has a sync and an async form. **Decision:**
- Every data operation has both. `RowMutation::commit_if` (through an engine `submit_check_and_mutate`, ICR 0018) and `Transaction::get` gain theirs in #42's fifth PR. The `async` item of #406 is checked only after that PR.
- `flush_async` and `compact_async` are added in the same PR. The engine already hands out pending handles for both, so they use the commits' waker path and start no thread.
- `backup` and `shrink` stay sync-only: they are rare and long-running. The user guide shows async applications how to run them on the executor's blocking pool (`spawn_blocking`).
- `open`, `open_reader`, `open_application_owned`, `close`, table create and open, and `drop_table` stay sync-only, because they are short.

<a id="d197"></a>
## D197 — The Phase 3 gate is binding on its contents: every roadmap item and every Goals-table target, per the #406 checklist (owner decision, 2026-10-09; all crates, bench; amends the spec Phase 3 gate)
**Decision.** Phase 3 passes only when every item of the [#406](https://github.com/CodingAnarchy/pigeonhole/issues/406) checklist is checked, each with its measurement or PR linked, and the Phase 3 milestone is empty. The spec's latency wording ("p50 and p99 targets in the Goals table met; within 1.5× of RocksDB") stays and is one part of it.

The checklist covers:
- **The roadmap contents:** io_uring (#402), direct I/O over the owned buffer pool (#403), the tuned owned block cache, the row cache (#404), group commit tuning, and the async Rust API, default-on (#42).
- **Every Goals-table target:**
  - point gets in memory and on cold data;
  - durable batched writes, both throughput and p99 commit;
  - single-family scan throughput;
  - open to first read;
  - thread-per-core scaling;
  - the 1.5× RocksDB comparison on every benchmark workload;
  - the D193 instruction ceilings.

**Measured on the reference hardware.** Timing items are measured on the reference hardware (spec, Goals: Linux 6.x, enterprise NVMe with power-loss protection, io_uring available), tracked in #405. macOS, consumer SSD and Windows results are reported, never gating.

**Why.** The latency targets alone could pass while a roadmap item, such as io_uring or the row cache, was never built. And Goals-table targets that the gate wording doesn't name could go unmeasured: write throughput, scan throughput, open time and scaling.

**How an item leaves.** An item may leave Phase 3 only by an owner decision that says where it goes (an issue in a later milestone). The same rule applies to a feature measured not to help, such as a row cache that never pays off: removing it, or keeping it off by default, is an owner decision recorded here or in a later D-entry.

<a id="d198"></a>
## D198 — A commit crosses threads with a bounded, adaptive spin before parking; combining only on evidence (owner decision, 2026-10-09; engine, runtime, #64; from proposal C, #416)
**Why.** A buffered commit's latency is mostly the thread handoff, not the work. `crates/bench/examples/commitpath.rs` ran buffered one-field overwrites (ycsb-a's write) from one client to one shard, under several shard drivers:

| how the shard runs | macOS p50 / p99 µs | Linux runner, run 1, p50 / p99 µs | Linux runner, run 2, p50 / p99 µs |
|---|--:|--:|--:|
| engine shard thread (today) | 4.96 / 10.46 | 33.02 / 45.77 | 25.05 / 52.32 |
| application thread that parks (the same wakeups) | 5.92 / 10.79 | 31.87 / 46.10 | 24.49 / 50.62 |
| shard spins, client parks | | | 13.00 / 25.48 |
| shard parks, client spins | | | 7.70 / 16.34 |
| both spin | 3.67 / 7.92 | 3.71 / 7.64 | 3.36 / 8.52 |
| inline: the client runs the shard right after submitting | 1.29 / 3.21 | 3.11 / 7.19 | 1.70 / 4.10 |

macOS is an Apple M5 (not quiet, indicative). The Linux runner is GitHub `ubuntu-latest` (`commit-latency.yml`), a VM.
- **The CPU work** is the `inline` row: about 1.3–3 µs, and about 10.6K instructions per commit on callgrind.
- **Crossing threads** with nobody sleeping adds about 2–3 µs.
- **Wakeups** add about 2 µs on macOS, and 20–30 µs on the Linux VM, where they are about 90% of a buffered commit.
- **Both sides matter:** on Linux run 2, spinning only the client saves 17 µs and spinning only the shard 11.5 µs; the savings overlap.

RocksDB writes on the caller's thread (a write-group leader), which is the main reason `ycsb-a` and `ycsb-f` p50 were 2.2–2.5× RocksDB's in the Phase 3 baseline (`docs/bench.md`).

**Owner decisions.**
1. **Build C1: a bounded, adaptive spin before parking.**
   - **Client:** `PendingCommit::wait` spin-polls its completion before it parks.
   - **Shard:** an engine-owned shard thread spin-polls its queue, once it drains, before it parks.
   - **Adaptive:** each side skips the spin when its recent waits were long (a durable commit waiting for a sync, a stalled shard), and a spinning wait yields between polls.
   - **Not covered:** application-owned shards, whose loop is the application's.
2. **C2 (combining) only on evidence.** A committing thread that runs its idle shard is acceptable in principle only if C1 is measured not to be enough for the Goals-table commit targets.
   - There is no C2 work until then, and it comes back to the owner with that evidence.
   - C2 would change the spec's "every write executes on exactly one pinned shard thread".
3. **C1 defaults.**
   - On for engine-owned shards once measured: about 15 µs on the client and about 50 µs on the shard, tuned on #405.
   - This holds provided the idle-CPU test still passes: an idle database never keeps spinning.
   - Both windows are documented options that can be set to 0, for battery-powered or CPU-constrained users.

- **Amendment (coordinator, 2026-10-19; from the 0.3.0 gate on 5933e23e): the shard's window is 200 µs.** `EngineOptions::shard_spin_nanos` and `Options::shard_spin` default to 200 µs instead of 50 µs; the client's 50 µs (D253) and the rule that an idle shard never polls are unchanged. Why (the read at the time; the box verification below corrected the mechanism): with D257 the gate's cross-shard-contention row loads on one shard and regrows to 16 inside the warm-up; the measured phase then started fully regrown (k = 16, one partition per shard, no moves) and still ran at 398K ops/s against 590K with packing off, p50 49 against 40 µs, p99.9 3–5 ms against 0.5, on three gate runs and blob33's A/B. Every shard's turn time per commit was +36%, shard parks ×3 and visibility waits ×2.6 per op, uniformly over the shards: a parked regime, as D253's 15 µs client row was (400K, every client parking). A cross-shard round holds its seqno for two hops, a hop to a parked shard costs a wake paid against 32 polling clients on 32 hardware threads, held seqnos hold the visible watermark, clients park on visibility and submit later, arrivals miss the shards' 50 µs windows, the shards park: self-sustaining for this shape (the contended row ran it for 95 s), never entered on ycsb-a (no coupling) and never entered before D257 (no regrow). On the box (blob33's R1, 2026-10-19), `--shard-spin 200` on the same row read 591.6K ops/s, shard parks 0.002 per op, p99.9 0.76 ms, level with both controls, against 404K at 50 µs; but its single-threaded load ran 4.6 s instead of 7.5 s and ended before D257's first shrink fired (settled on 16 shards, warm-up 2.2 s), so that run shows the window keeping a one-client load off the pack, not a regrown store climbing out of the regime. A long warm-up alone does not cause the regime (packing off with a 21 s warm-up: 576–596K) and 16 clients show it too (383K against 494–503K), so the window, not the client count, is the lever. Box verification (fable252, 2026-10-19, 0bcf0b4b; raw in `/root/scratch/fable252/out/` and the inbox note of 20:49Z): the window is not the cure. On the gate's row (1M records) spin 200 read 599K against 405K ops/s, but as in R1 its load ran 4.7 s and ended before the first shrink, so the store never packed (warm-up 2.1 s, settled on 16 shards). With `--records 2000000` the load packs at both windows (the k trace: 16 → 2 → 16) and the regrown store read 364K at 200 µs against 367K at 50 and 580K with packing off, p99.9 6.8 against 6.2 ms, with the shards awake (0.007 parks per op against 0.106) and still +40% turn time per commit (20.9 against 14.7 µs): the regime is work inside the turns, not wakes. Measured next with scratch counters: every manifest commit's `Maintain` made each shard rescan its whole list of unreported cross-shard shares, and a regrown store commits its manifest twice as often (#761 fixes it). D257's shapes at 200 against 50 µs, 3 reps alternating, medians: ycsb-a t=1 172K against 171K, t=2 277K against 270K, t=16 1270K against 1260K, time-series-ttl t=1 237K against 228K, riders buffered 886K against 867K, riders default 399K against 388K with its write p99.9 289 against 424 µs; `k` at one client 1–5 at both windows, so the window does not keep a store from packing. It costs none of D257's gains, takes the shard parks on every shape to at most 0.075 per op (0.001–0.013 but riders default) and trims the write tails, and the owner took it into 0.3.0 on that reading, not as the fix for the cross-shard row. The gate's ycsb-a-spin rows (one client, shard parks 0.082 → 0 per op, +10–13% ops/s at 100–200 µs) show the same window does no harm where no regime exists; the gate's `ycsb-a-shards` step now runs the spin at 0, 100 and 500 µs beside the default, instead of 100, 200 and 500. Cost: a shard that handled a message polls up to 200 µs for the next one; the window needs a handled message and the poll backoff halves the polls on misses, so an idle store still never spins, and `shard_spin(Duration::ZERO)` still turns it off.

- **Second amendment (owner, 2026-10-30; #760, option (a) tied to D289's CPU profile): the shard's window is 1 ms under `CpuProfile::Server`, and stays 200 µs under `CpuProfile::Embedded`, the default.** `pigeonhole`'s option mapping sets `EngineOptions::shard_spin_nanos` from the profile (D289, ICR 0081 amended); the engine's own default stays 200 µs; an explicit `Options::shard_spin` (the hidden hook, ICR 0085) wins over either. The client's 50 µs (D253), the backoff and the rule that an idle shard never polls are unchanged. Why: with D289's controller on, sparse-wide's `Buffered` put tail was mostly wake latency, not shard work: its two drivers were about 8.5% busy, and a commit that arrived after the 200 µs window waited for a wake (#760, perf287's profile of 2026-10-29). The box A/B (perf287, 2026-10-30, main a49e55e6, 3 reps interleaved, 16 clients, full scale; `.coord/out-spin-ab-20261030`):

| row | 200 µs | 1 ms | 1 ms / 200 µs |
|---|--:|--:|--:|
| sparse-wide `Buffered` put p99 / p99.9 | 49.8 µs / 1.47 ms | 27.4 µs / 0.96 ms | 0.55× / 0.65× |
| sparse-wide `Buffered` ops/s, p99 (all ops) | 93.7K, 2.36 ms | 88.0K, 2.60 ms | 0.94×, 1.10× |
| sparse-wide default put p99 | 390 µs | 123 µs | 0.31× |
| ycsb-a, ycsb-f, ycsb-f transactional, transfer, counters (both levels) | | | ops/s 0.97–1.02×, p99 0.98–1.06× |
| cores, full-load rows | 15.0–22.4 | | +0 to +1.6 |
| ycsb-a `Buffered` paced to 10 / 1,000 / 4,000 ops/s: cores | 0.00 / 0.11 / 0.34 | 0.01 / 0.13 / 0.38 | p99 level |
| ycsb-a `Buffered` paced to 20,000 ops/s: cores, p99 | 0.65, 35.6 µs | 2.90, 20.5 µs | +2.25 cores, 0.58× |

RocksDB's sparse-wide `Buffered` put p99 is 17 µs: about 2.9× under `Embedded` and 1.6× under `Server`; the remainder is the cross-thread hand-off and is #760's 1.0 gap. Why per profile: the cost lands on whoever shares the CPU. An application in the same process, a laptop or a CPU-limited container should not pay about two cores for the tail; a database with the machine to itself (D289's `Server`) should. Cost of 1 ms: up to about 2 more cores at a moderate steady rate (a few thousand commits per second per driver keep its window from closing), about 1.6 at full load on sparse-wide with 6% fewer of its ops/s, and nothing measurable idle or below 4,000 ops/s; the idle-CPU test (`crates/engine/tests/idle_spin.rs`) passes. `shard_spin(Duration::ZERO)` or a shorter window still trades the tail back for CPU.

- **Third amendment (owner, 2026-10-30; #1176 option 1, #1201): under `CpuProfile::Embedded` the shard's window adapts, 200 µs up to 1 ms; `CpuProfile::Server` keeps a fixed 1 ms.**
  - **How the window is sized.** Each engine-owned driver keeps a log2 histogram of its recent idle gaps, halved every 1024 gaps. A gap runs from the end of a pass with nothing left to the next pass. Every 32 gaps the driver picks the longest window, up to the cap, whose expected poll per gap, E[min(gap, W)], is at most the base window's 200 µs.
  - **What that guarantees.** The window is never shorter than 200 µs, and a driver never polls more per gap than the fixed 200 µs window could. Steady streams, whose gaps are mostly short, get the full 1 ms and catch the rare long gap a fixed 200 µs parks through.
  - **Where it lives.** The state is local to the driver thread, so there's no new shared state. The engine's knob is `EngineOptions::shard_spin_cap_nanos`, whose own default of 0 keeps a fixed window. `pigeonhole` maps `Embedded` to a 200 µs window with a 1 ms cap (ICR 0081 amended). An explicit `Options::shard_spin` (the hidden hook, ICR 0085) is fixed unless `Options::shard_spin_cap`, also hidden, comes with it.
  - **What doesn't change:** the client's 50 µs (D253), the backoff, and the rule that an idle shard never polls.
  - **Why:** the 1 ms window's tail without its cost at a moderate load. The box A/Bs (ctr274, 2026-10-30, AX102, 16 clients, full scale; `.coord/out-1176a-20261030`, `.coord/out-1176b-20261030`; #1176 c6530541983, c6535521825):

| row | fixed 200 µs | fixed 1 ms (`Server`) | adaptive 200 µs → 1 ms |
|---|--:|--:|--:|
| sparse-wide default put p99 (×3) | 390 µs | 133 µs | 122 µs |
| sparse-wide `Buffered` put p99 | 38.1 µs (×3) | 26.6 µs (×3) | 27 µs (median of 6) |
| ycsb-a `Buffered` paced to 1,000 / 4,000 ops/s: cores | 0.11 / 0.32 | 0.12 / 0.38 | 0.11 / 0.34 |
| ycsb-a `Buffered` paced to 20,000 ops/s: cores, put p99 | 0.65, 37 µs | 3.49, 24 µs | 0.98, 29–36 µs |
| cores, sparse-wide full-load rows | 15.2–15.6 | 16.8–17.3 | 16.3–16.6 |
| ycsb-a, ycsb-f, ycsb-f transactional, transfer, counters (both levels, ×3; `.coord/out-1176c-20261031`) | | | ops/s 0.996–1.020×, p99 level within run spread; cores −0.15 to +0.29 at `Buffered`, +0.3 to +1.2 at the default durability |

At 20K ops/s spread over 16 drivers, each driver's gaps average about 800 µs. So a window past about 256 µs would cost more poll per gap than 200 µs, and the windows stay at 200–256 µs. That's what keeps the CPU near `Embedded`'s.

- **Fourth amendment (coordinator, 2026-11-09; #1644, ICR 0129): `phdb serve` runs its shards with no poll, and `Options::shard_spin` is public.** The library's defaults (`Embedded`'s adaptive window, `Server`'s fixed 1 ms) are unchanged.
  - **Why:** on `phdb serve` at full load (perf287's g51, 16 hubs × 16 subscribers and 0 subscribers, AX102, split CPUs), the drivers are pinned to their own CPUs, so their poll starved no other thread. But it was a quarter to half of the server's CPU per put: 191 → 138 µs at 16 × 16, and 111 → 57 µs at 0 subscribers, with driver CPU 354% → 60% and put p50 level. A network round trip dwarfs the wakeup it saves.
  - **`phdb serve`:** `shard_spin(Duration::ZERO)` by default. `--shard-spin US` sets a fixed window, and `--shard-spin adaptive` restores the library's.
  - **Confirmed by perf287's g57** (×3, arms rotated, serve's put path on split CPUs):
    - **At a paced 5,000 puts/s,** with the poll off, put p50 was 99 µs and p99 161–166 µs, against adaptive's 90–94 and 149–156 µs (+7 / +10 µs). CPU per put fell from 237–242 to 65–67 µs (−72%).
    - **At full load,** latency was level and CPU per put fell from 110 to 57 µs.
    - **A fixed 200 µs** matched adaptive exactly: at 5,000 puts/s each shard's gap is about 800 µs, so it still polls through every gap. It's no middle ground, so the default is 0.
  - **`Options::shard_spin`** becomes public (ICR 0129), as decision 3 promised: "both windows are documented options that can be set to 0". `shard_spin_cap` and `commit_spin` stay hooks.
  - **Not done:** a back-off when the poll's CPU is contended, for embedders whose shard threads aren't pinned, is #1678 (#1644's option 1). `sched_yield` yields only within a CPU's own runqueue, so pinned drivers would never see the signal.

*History: Amended by D253 (the client's window is 50 µs). Amended by the coordinator, 2026-10-19 (the shard's window is 200 µs; the bullet above). Amended by the owner, 2026-10-30 (the shard's window is 1 ms under `CpuProfile::Server`, 200 µs under `Embedded`; the second amendment above). Amended by the owner, 2026-10-30 (under `Embedded` the window adapts from 200 µs up to 1 ms; the third amendment above). Amended by the coordinator, 2026-11-09 (`phdb serve` doesn't poll, and `Options::shard_spin` is public; the fourth amendment above).*

- **Amended by D321 (owner, 2026-11-09): decision 2's C2 is built, as an opt-in commit mode (caller-runs), off by default.** The evidence went to the owner as decision 2 required. The defaults stay C1's.

<a id="d199"></a>
## D199 — The stale-tail index is on by default; its write cost is accepted for its read gains (owner decision, 2026-10-09; memtable, engine, bench, #387; amends D194)
D194 built the index off by default. It was to be enabled only if no shape, the write shapes included, regressed beyond noise, and only if a gate run moved the wide-row p99. Measured on Linux callgrind, same binary, index off against on (run 38008347250, on main with the insert fix that reuses the level-0 successor):

| shape | off | on | change |
|---|--:|--:|--:|
| as-written (hot row) | 2579 | 2096 | −18.7% |
| ycsb-c | 84008 | 48118 | −42.7% |
| ycsb-a (half overwrites) | 46614 | 30339 | −34.9% |
| row, rows, scan, short-scans | | | −0.3% to −0.7% |
| commit-one, commit-sixteen, flush, compact, other read shapes | | | within ±0.17% |
| commit-overwrite | 12526 | 12723 | +1.57% |
| commit-at | 11654 | 11756 | +0.88% |

The two write shapes pay for the index's bookkeeping:
- **An overwrite's** successor is the version it supersedes, so it records a tail: a column compare, reading the successor's tail and writing its own. That is about 200 instructions per commit.
- **A timestamped append's** successor is another row, so it pays the column compare and records nothing (about 100).

**Owner decisions.**
1. **The marginal write cost is accepted** for the read gains. This amends D194's rule that no shape may regress beyond noise.
2. **The index is on by default for the writer process.** The option stays, so it can be turned off. It ships only with its equivalence, loom and Miri tests and sweeps passing.
3. **Ceilings:** the PR that turns it on raises only the `commit-overwrite` and `commit-at` ceilings, by the measured amount, citing this decision. It lowers the read-shape ceilings the index improves (`instruction-ceilings.py lower`, based on current main, D195). Nothing else is raised.
4. **Trimming the write cost** (a cheaper column test; no tail for short chains) stays a separately measured follow-up. If it wins, it lowers those two ceilings again.
5. **The #405 gate run** still reports the wide-row read and scan p99 with the index on; it no longer decides enabling.

<a id="d200"></a>
## D200 — A WAL rollover never waits on the shard thread for the full segment's sync: only the successor's header waits, and its records are written meanwhile (coordinator decision, 2026-10-10; wal, engine, #19; amends D30)
**Before.** D30 let a rollover submit the full segment's sync when a spare slot was ready, but the next `write` waited for that sync before writing the successor's header. With no spare ready, the rollover synced inline (D30's exception).

**Now (#19 PR 1).** The rollover submits the sync and holds back only the successor's header frame:
- **Records go first.** The records after the header are written as they come, into the slot, at their offsets. FORMAT §10.1 rule 1 now says explicitly that this is allowed.
  - Until the header is written, the slot keeps a stale header: zeros, or a recycled slot's older epoch, at least two below the new one.
  - That header cannot be chained to the full segment, and replay stops at the first fragment of another epoch, so the early frames are never replayed.
- **Nothing is acknowledged on them before the header.** `Wal::written` stays at the full segment's end while the header is held, so a Buffered commit in the successor is not met by a `write`.
  - The engine resolves such a group through a sync, which writes the header first.
  - A Buffered ticket is met by `written` or by `durable`, since durable implies handed over.
- **A sync submitted meanwhile** is chained: the rollover sync completes, then the header is written (a submitted write), then the group's `sync_data`, then the completion resolves.
- **The stream releases the header itself** on its first write after the rollover sync completed, checked without waiting.
- **The edge.** A segment nearly full (a quarter or less left) while its own header is still held: `Wal::blocked` holds the engine's next group back, and `Wal::notify_unblocked` kicks the shard when the sync completes.
  - Counted: `WalCounters::rollover_blocks` (episodes), and `Metrics::wal_rollover_blocks`.
  - A single group larger than that quarter would still wait, counted in `WalCounters::rollover_waits`. At the default 64 MiB segments it should never happen.
- **D30's exception is dropped (#19 PR 2).** With no recyclable or prepared slot ready, a segment's last quarter also makes `Wal::blocked` true.
  - The engine prepares a spare at once, ahead of its usual "half a segment in" schedule. The preparation wakes `Wal::notify_unblocked`'s waiters.
  - So a rollover never grows the file or syncs inline in steady state. `SpareSegments::prepare` now zero-fills blank slots instead of counting them as spares.
- **What is left inline: two counted fallbacks, never steady state.**
  1. A group larger than the segment's last quarter.
  2. A failed preparation (a full disk, say). The stream then stops waiting and rolls over inline, which reports the failure.
  - `inline_rollover_syncs`, `inline_grows` and `rollover_waits` count them.
- **A permanent debug guard checks all of this.**
  - The engine wraps its group commit in `StrictForeground`. Inside it, a blocking sync or wait reached from `append`, `write` or `submit_sync` panics in debug builds, except in those counted fallbacks.
  - Release builds compile it out.
- **Checked by:**
  - the wal crash sweep with deferred I/O, crashing inside the window over recycled slots (closest stale epoch two below the held one): no acknowledged commit is lost, and no early frame replays;
  - a process-kill sweep inside the window, for Buffered;
  - a mutation check: acknowledging Buffered records under a held header loses commits.
- **Visibility (D227):** a group with a record under a held header is also not visible until a sync resolves it (which writes the header first). Visibility no longer waits for a group's sync, so without this a process crash could remove what readers saw.

<a id="d201"></a>
## D201 — The row cache: per-row write watermarks as epochs, latest reads of the newest version only, gets consult without filling (approved; coordinator, 2026-10-10; cache, engine, pigeonhole, #404; plan approved, measurement decides the default)
The spec lists a per-family row cache "for small, very hot rows, keyed by (row, family, snapshot-epoch)", and `RowCache` exists, keyed by an engine-supplied epoch. #404 wires it.

### The epoch is a write watermark per row
Invalidating an entry on write races with filling it. A reader that read the row before a write can store its stale copy after the write invalidated the old one. So entries are never invalidated. Instead:
- `RowEpochs` (cache crate) is a table of `u64` watermarks indexed by a hash of `(table, row)`. It's sized from the cache, one slot per 256 cache bytes, at least 4096.
- **Writer.** A shard raises the row's slot to the commit's seqno (`fetch_max`, Release) when it applies the commit's first write to the row. That's before the write goes into the memtable, so before anything can make it visible. Cross-shard commits do the same on each shard. Replay skips it, since the cache starts empty.
- **Reader.** A latest read takes its read point (view and seqno `S`), then loads the row's slot `e` (Acquire). Every write at or below `S` was applied before `S` became visible, so `e` covers it.
- **Fill:** the family row read at `S` is stored under epoch `e`, only if `e <= S`. A larger `e` is a write applied but not yet visible.
- **Hit:** only if the entry's epoch equals the slot now and the slot is at most the reader's `S`. A later write raises the slot past the entry's epoch, so the entry misses from then on.
- **Collisions:** rows sharing a slot cost each other misses, never a wrong row, because `RowCache` verifies the family and row.
- **Checked by** a loom model (writer, filler and reader race; a hit always returns the row as of the reader's read point) and by the model check with the cache on.

### What does not change an entry
An entry holds only the newest visible version of each cell of one family row, copied.
- **Flush and compaction** never change the newest visible version: D191's GC drops only what no snapshot can see, and D186 says compaction never changes counter reads. Neither does blob GC, since the values are copied.
- **TTL** does change it. An entry records when its first cell expires (`ts + ttl`, the resolver's rule) and misses from then on.
- **Tablet splits, moves, merges and shard-count changes** don't matter: the cache and watermarks are engine-global and keyed by row, and both start empty at open.

### What it serves
- **Served:** row reads at the latest view (sync and async) that ask for the newest version (`versions == 1`) with no time range. Qualifier prefixes and ranges, column limits and value filters are applied to the cached cells. Each is a function of the family's newest cells: D22's value filter tests the newest visible value.
- **Stored:** a miss stores the family row only when all of these hold:
  - the read was unprojected;
  - the row missed before, at any epoch (a ghost tag per slot), so rows read once aren't stored, and a hot row that was written refills on its next read;
  - the encoded row fits `row_cache_max_row` (default 4 KiB). A row over the cap gets a small marker instead, so reads until its next write don't encode it again.

  An empty family row is stored too.
- **Lookups:** a per-slot tag of the last stored family row is checked first. Only a matching tag takes the cache's lock, so a miss is two atomic loads. The tags are hints; the cache verifies every hit.
- **Point gets** (latest, sync and async) look for a cached family row and answer from it, including "no such qualifier", but never fill.
- **Bypass the cache:** snapshot reads, multi-version and time-range reads, scans and transactions.
- **Reader processes** have no watermarks, so no row cache. Like D194, this is writer-only and process-local.

### Options and cost
- `Options::row_cache(bytes)` (0 means off; the default was 0, and is 64 MiB since [D216](#d216)), `row_cache_max_row(bytes)`, and `row_cache_family(table, family)`, called once per family; without any call, every family is served. All are process-local, with no FORMAT change. A stored per-family switch can come later if users ask.
- **Cache off:** no watermark table, one predictable branch on the commit apply path and on latest row reads and gets. Every shape must be flat with the cache off.
- **Cache on:** a hit copies the cached cells into the caller's row. A write pays one `fetch_max` per row it touches.
- **Linux callgrind, same binary, off vs. on:**
  - ycsb-c −82%, ycsb-a −41%;
  - uniform-random cold row reads +1.3%;
  - gets of rows never cached +1.5%;
  - commit-overwrite +0.6%;
  - a hot row over the cap: flat.
- **Counters:** `Engine::row_cache_stats` and `Pigeonhole::row_cache_stats` report hits, misses and fills.

### The default follows the data (D197)
Measured on Linux callgrind (hot-row states, ycsb-c and ycsb-a, the write shapes with the cache on) and on the gate machine's wall clock. The default stays off unless a hit clearly beats the D199 index's miss path and ycsb-a isn't made worse. If it never pays off, `Options::row_cache` is removed rather than kept as a no-op (owner decision).

The internal interface change is ICR 0019.

<a id="d202"></a>
## D202 — Application-owned io_uring loops wait on a completion fd: a deferred-taskrun ring signals its registered eventfd before its owner reaps, and the fd is an opt-in (coordinator decision, 2026-10-10; io, pigeonhole, #408)
**The fd.** Each io_uring thread ring registers a `notify` eventfd (`IORING_REGISTER_EVENTFD`), signalled on every completion and drained by each reap. It is exposed as `pigeonhole_io::own_io_fd` and `Shard::io_fd`, so an application-owned loop can wait in its own `poll`/`epoll` instead of polling.

**The DEFER_TASKRUN question, settled on CI.**
- Thread rings are `SINGLE_ISSUER | DEFER_TASKRUN | TASKRUN_FLAG`: their completion work runs only when the owner enters the ring. If the kernel signalled the eventfd only once that work ran, a loop waiting on the fd would sleep through its own I/O.
- It does signal earlier: on the Linux CI kernel, `the_completion_fd_turns_readable_before_any_reap` (#442) turned the fd readable in `poll()` with no reap.
- So application-owned rings keep `DEFER_TASKRUN`. The fallback, dropping it while keeping `SINGLE_ISSUER`, was not needed.

**The fd is an opt-in.**
- `Shard::next_wakeup` treats a thread's in-flight I/O as due now (`Some(0)`, #402) until the application has taken the descriptor (`Shard::io_fd` returned `Some`). Only then does it report background deadlines alone.
- A loop that never asks for the fd keeps the old behavior. #442's first CI run showed why this matters: the `open_application_owned` doctest's loop parks for `next_wakeup` and never polls the fd, and it hung.

**No reaper in application-owned mode (#443).** The shared ring, for threads without a ring of their own, has no reaper thread there:
- **Every reap takes the shared ring's completions too.** Each driving thread's reap looks at the shared ring's completion queue (no system call) and takes what is there.
- **The fd covers both rings.** A driving thread's fd is an epoll descriptor over its own ring's eventfd and the shared ring's, so client completions also turn it readable.
- **Not an io_uring poll of the shared ring's eventfd.** #443's first version used one, and hung on CI after the first client completion: the kernel does not let an eventfd that io_uring signals wake another io_uring poll reliably (`EPOLL_URING_WAKE`).
- **A blocked wait with nobody else to reap for it** reaps the shared ring itself. That covers a blocked wait on one of the shared ring's completions, and on a completion chained after them, such as a WAL's ordered sync. The shared ring registers as an orphan in `pigeonhole-io`, and `Completion::wait` reaps orphans in 1 ms slices.
  - #443's first version hung at open on such a chained wait.
- **The limitation:** a client thread's *async* I/O (an executor's `get_async`) then completes promptly only if the driving loop waits on `io_fd`. Otherwise it completes at the loop's next timed turn. Documented in the async guide.
- **Moving a shard between threads** (#492, ICR 0029): call `Shard::release()` on the old thread first. It drains that thread's ring, which only it can reap, and debug builds panic on a move that skipped it. Then take `io_fd` again on the new thread.

<a id="d203"></a>
## D203 — Open does no blocking flush on a clean reopen; the first durable commit waits for the flushes a read does not need (coordinator decision, 2026-10-10; engine, pager, wal, io, #158; ICR 0021; amended by D211)
**Measured** (`examples/openlat.rs`, #450): on a clean reopen of a small database the open waited for five flushes in a row. A read needs none of them:
1. the pager's `finish` `sync_all`;
2. a manifest root commit (2 `sync_data`) that published nothing;
3. the new WAL stream files' `sync_all`s;
4. their directory's `sync_dir`.
- On Linux CI that cost little: open to first read was 1.4 ms, under the spec's 5 ms.
- On macOS each is `F_FULLFSYNC`, which made 16.8 ms. After this decision it is 1.1 ms.

**Now:**
- **No empty manifest commit.** `flush_recovered` commits only when there is something to publish: a stream to replay, something spilled, or counters that moved.
  - After a clean close the WAL streams are removed, so a clean reopen publishes nothing and skips it.
  - The superblock's clean flag then stays set until the next commit. It is informational only (D57).
- **The page file's length is synced at open unless the last close was clean and the file is exactly as long as that root recorded (`file_pages`).**
  - That length was made durable by the growth or truncation that set it (each syncs before it is used), or by an earlier open.
  - A growth or truncation a crash interrupted leaves the length longer or shorter, so it is synced.
  - A clean flag left stale by a session that committed nothing (the bullet above) is safe: such a session cannot have changed the length durably without it differing from the recorded one.
- **The new WAL streams' file syncs and their directory sync are submitted, not waited for** (`Vfs::submit_sync_dir`, ICR 0021).
  - Each takes a ticket in its stream's sync ordering (D58), so the stream's first durable sync (a GroupSync or Sync commit) counts only once they have finished, and a failed one poisons the stream.
  - Buffered commits need no flush.
  - **No manifest checkpoint names a new stream until both have finished (D211).** A shard holds its checkpoint back until then.
  - **Recovery syncs the directory entry of every stream it adopts** (`Recovery::open`, beside its existing length sync). A process can now die before its creating open's directory sync runs. The next open adopts the file and acknowledges commits in it, and a power loss would then take the file's name. #454's first deferred-I/O sweep found exactly that: a process crash, then a recovering open, then a power loss, losing acknowledged commits. A clean reopen adopts nothing (its streams are new), so it still waits for no flush.
- **The cost of a clean reopen** that stays on the open path is opens, locks, shared memory and thread start: about 1 ms on macOS.

**Checked by** (permanent suites):
- `pigeonhole/tests/open_durability.rs`:
  - **No blocking flush:** a clean reopen makes no blocking `sync_data`, `sync_all` or `sync_dir` on the opening thread. Putting back any one of the three fails it.
  - **Crash sweeps:** power loss after every mutating operation of a reopen and its first GroupSync commit, after a clean close and after a process kill (the recovering path), with deferred I/O. Nothing acknowledged is lost.
  - **Ordering:** with the directory sync held (`SimVfs::hold_dir_syncs`), a GroupSync commit after a clean reopen is not acknowledged, and a power loss then loses nothing. Taking the directory sync out of the streams' ordering fails it.
- `wal/tests/open_io.rs`: a blocking sync right after `create_all`, with nothing else completing I/O, drives the open-time syncs to completion rather than waiting for ever (the hang the first sweep found). Mutation-checked: without the drive, or with fanned-out handles that lose it, it hangs. A second test runs a creating open whose directory sync a process crash drops, then an adopting open with a durable commit, then a power loss, and the commit survives. Without recovery's directory sync the stream file is gone.
- `engine/tests/model_check.rs` (`harness_regressions_from_the_seed_sweep`): seeds 99, 132 and 164 with deferred I/O, the sweep's lost acknowledged commits, as regressions.
- `pager/tests/open_sync.rs`: a clean close at the recorded length skips the length sync. An unclean close, or a length longer or shorter than recorded, syncs. Each condition is mutation-checked.

*History: Amended by D211 (a checkpoint for a new stream waits for its creation syncs; #520).*

<a id="d204"></a>
## D204 — The scaling gate measures application-owned shards writing inline; engine-owned synchronous clients are reported (owner decision, 2026-10-10; bench, #154; amends the spec's Goals scaling definition and the #406 checklist)
**Decision.**
- **The thread-per-core scaling target is measured with Pigeonhole application-owned, at N shards up to the core count.** Each shard thread drives its own shard and commits the `skewed-multi-shard` writes to rows its shard owns (`Table::shard_of`, ICR 0022; owner routing approved by the coordinator) inline, with 16 commits in flight (`commit_async`). The target is unchanged: N-shard write throughput ≥ 0.8 × N × single-shard, with no single-shard p99 regression. `phdb-bench scaling` runs it, and `docs/bench.md` defines it. [D238](#d238) judges N only up to one chiplet's physical cores and reports larger N.
- **The engine-owned shape is reported, not gated:** synchronous client threads, at least four per shard, at N ≤ cores/2.

**Why.** The old gate ran N synchronous clients against N engine-owned shards: 2N busy threads.
- At N = cores the clients have no cores. Per-commit handoffs (two cross-thread wakes, a `pwrite`, the visibility wait) and spin-before-park polling (D198) dominate, so N shards ran no faster than one.
- Measured on main 7c0335a (`scaling_modes`, local): 0.60 at 2 shards with 2 clients on a 4-core Linux runner, 0.31 at 4; on macOS 0.17 at 4 and 0.11 at 8.
- With cores to spare, the same engine scales: 0.98 at 2 shards with 8 clients on Linux. The application-owned inline shape reached 0.73 at 2 shards on Linux, with no client threads at all.
- The spec's own thread-per-core model is the application-owned embedding (a writer on the owning shard runs with no handoff). That's the shape that can meet 0.8 × N at N = cores, so it's the one the gate holds the engine to.

**What follows.** The engine work toward the target is measured on this gate (#154). The first corrected profiles point at:
- the per-group `pwrite` on small groups;
- the global visibility watermark and its shared waiter list;
- cross-shard commits when a thread writes rows other shards own;
- tablet balance under skew;
- spin-before-park polling when cores are oversubscribed (a D198 follow-up).

Counters for the visibility and queue waits come first, so each change shows on the gate.

The #406 checklist's scaling item reads: "Thread-per-core scaling (D204: application-owned inline, N up to cores): efficiency ≥ 0.8, single-shard p99 not regressed; the engine-owned synchronous shape reported."

<a id="d205"></a>
## D205 — The scan target counts decoded bytes on the bench's default shape (owner decision, 2026-10-10; bench, #29; amends the spec's Goals scan line and the #406 checklist)
**Decision.**
- **"> 1 GB/s decoded per core from cache" counts decoded bytes:** the row key, qualifier and value of every cell an ordered single-family scan returns, on one thread.
- **It's measured on the bench's default shape** (100-byte values, 8-cell rows; `scanrate rate`'s `narrow`), with the table compacted and every block cached, on the reference machine (`crates/bench/baselines/phase3-io/scan-rate.sh`, #405). `docs/bench.md` defines it.
- **The small-cell (16 B values) and wide-row (1,000 cells) shapes are reported, not gating,** and so are the memtable-resident runs.

**Why.** The spec didn't say which cell size counts, and the cost is per cell (about 45–50 ns on an Apple M5, almost independent of size), so the cell size decides the result.
- On the M5 (non-reference), the default shape scans at 2.2 GB/s, 16-byte cells at 0.6 GB/s, and 1 KiB cells at 8.2 GB/s.
- Two attempts to cut the per-cell cost were measured and dropped (#29: a group-end hint, +11.6% instructions per cell; a faster unescape, no gain).

**What follows.** #29 is met pending the reference-machine run. A direct single-source scan path, which would cut the cursor-stack cost per cell, isn't pursued now.

The #406 checklist's scan item reads: "Ordered row scan, single family: > 1 GB/s decoded per core from cache — #29 — measured as decoded bytes on the default 100 B / 8-cell shape; small and wide shapes reported (owner decision, D205)."

<a id="d206"></a>
## D206 — WAL pin passes run in bounded slices; the WAL bound may be exceeded by what is logged while a pass runs (coordinator decision, 2026-10-10; engine, #474, #175; amends D155)
**Decision.**
- **A pass runs in slices.** A pass (a shard's own past `wal_pin_bytes`, or one served for another shard's `Unpin`) does at most `PIN_SLICE` units of work per shard turn (1,024: a record indexed, a slot examined, a cross-shard record examined or an ask pair processed, one unit each; an internal constant). So no pass blocks the shard thread for more than a slice.
  - Its slots are forced and its requests sent as its slices complete.
  - It selects the needed records logged before it started. Later ones are the next pass's.
  - A pass asked for while another runs waits. Served requests waiting merge into the highest `through`, which covers each of them.
- **The bound is amended.** The stream may exceed `wal_pin_bytes` by what the shard logs while a pass is in progress: one pass's worth of slices. Measured at the default sizes (64 MiB budget, 100-byte values, 4 shards, 10% cross-shard commits; Apple M5), a pass spreads ~4–13 ms of shard time over ~95–480 slices. That's a few MB of writes at most at high write rates, against a 128 MiB bound. The bound then holds as before.
- **Indexing never runs on the commit path.** The passes find what pins the checkpoint from an index of the log (per slot, the single-shard records that wrote it; cross-shard records by position and by seqno) instead of a scan of the whole log. The index is built in the same slices, and only while the unindexed log exceeds an eighth of the limit (internal), so a log that never comes near the limit is never indexed.
- **Asks are bounded.** A pass keeps one `through` per shard (O(shards)), applying `asked` per record as it goes, instead of building every (shard, seqno) pair. Forwarding stays once per record and shard, and the own pass always re-asks (D155).

**Why.** #175 measured each pass scanning the shard's whole log on the shard thread: ~11 ms per own pass and ~6 ms per served pass at the default sizes, and served passes are ~13× as frequent as own ones when commits cross shards. That's far past the 200 µs commit-p99 goal.
- An index alone halves that, but the cross-shard work left (~38–59k still-needed records at ~43 ns each, plus the asks) is 2–4 ms per pass whatever the index does.
- Keeping the index current on the commit path cost +1.0–1.4% on every commit shape (~135 instructions per logged commit), paid by workloads that never reach the limit.

**Checked.** Debug builds compare every pass with a scan of the whole log:
- the slots it forced were pinning when it started, and every slot pinning when it ends was forced;
- likewise the requests it saw.

What a pass forces is otherwise unchanged; the mixed-temperature harness gives main's pass and small-flush counts within one, and the same largest WAL.

<a id="d207"></a>
## D207 — A shard keeps a bounded number of group syncs in flight per stream; groups that need one meanwhile batch behind them (coordinator decision, 2026-10-10; engine, #412; the depth is decided on the reference machine, #405)

**Measured** (#412; scratch counters through the `commit-latency` workflow on a Linux runner, fdatasync on ext4 on a VM disk; and macOS, `F_FULLFSYNC`). `run_group` started a sync for every group with an unsynced `GroupSync` member, whatever was in flight:
- **A third of the syncs overlapped one already running** at 4 and 16 clients.
- **Arrivals waited only 8–128 µs to be grouped,** then mostly got a sync of their own: about 2 commits per sync at 4 clients, and 4.5 at 16.
- **D58 counts a sync once every older one finished,** so overlapping syncs buy no earlier acknowledgment.
- **On macOS,** where `F_FULLFSYNC` serializes, 83% of syncs covered one commit. 16 clients reached 578 ops/s with a p99 of 33 ms.

**Now:**
- **The cap:** a shard keeps at most *depth* group syncs in flight per WAL stream. A group that needs one beyond that gets no sync of its own; it waits in `unresolved`.
- **The batch:** when a group sync completes and groups wait, the shard starts one sync covering all of them. It resolves them through the newest group's id, as any sync resolves the groups up to it.
- **No timer:** the syncs in flight are the window, so a lone client never waits behind another sync.
- **Unchanged:** a group with a `Sync` member's own sync doesn't batch (that sync covers only the records before it), and rollover and side syncs (D200) are separate.

**The depth.** The measured A/B:

| | 16 clients ops/s | p99 | 4 clients ops/s |
|---|--:|--:|--:|
| Linux, depth 1 | 22.6K / 24.8K | 1,491 / 1,196 µs | 11.1K |
| Linux, depth 2 | 31.0K / 31.9K | 1,057 / 930 µs | 12.8K |
| Linux, unlimited (before) | 29.5K | 1,458 µs | 11.4K |
| macOS, depth 1 | 2.2K | 11.6 ms | 619 |
| macOS, depth 2 | 1.7K | 16.0 ms | 434 |
| macOS, unlimited (before) | 578 | 33.0 ms | 337 |

- **Linux file systems fold concurrent `fdatasync`s of one file into one journal commit,** so a second sync in flight keeps the device busy. `F_FULLFSYNC` serializes, so there a second one only queues.
- **Interim defaults:** 1 on macOS, 2 elsewhere. They're an internal constant, with `PIGEONHOLE_GROUP_SYNC_DEPTH` (a measurement variable; 0 is unlimited, the behavior before D207) so the gate run on the reference machine (#405) can compare 1, 2 and unlimited. That run decides the default (#476), and the variable is then removed or becomes an option.

**Checked by:**
- **`engine/tests/it/group_sync_batch.rs`:** 16 clients committing one at a time with the platform's depth. The first *depth* groups each start a sync; the rest batch. No commit is acknowledged before a sync that covers it. There are *depth* + 1 syncs in all. Mutation-checked: without the batching, it fails.
- **The crash sweeps:** `model_check` with and without deferred I/O, and the pigeonhole `model`. They're merge gates.

<a id="d208"></a>
## D208 — The Phase 2 gate's baseline moves to the reference machine: the AX102's two official gate runs (owner decision, 2026-10-10; bench, #387, #405; amends D193)

**Why.** D193 made the Mac's official runs 5–6 the baseline that every later official gate run is compared with. But the Phase 3 gate and every release are judged on the reference machine (D5, #405), and run-to-run limits don't transfer across machines. A Linux runner's gate run "fails" `check.py` against the Mac baseline (#387, run 38098364056) on code that passes it on the Mac.

**Now:**
- **The reference baseline:** two official `phase2-gate` runs on the AX102 (amended: on main f8afbb2d, see History), committed beside the Mac runs in `crates/bench/baselines/phase2-gate/`. From then on, `run-gate.sh` compares and `check.py` checks against them.
- **Until they're committed,** the Mac runs 5–6 stay the baseline. They remain in the repository as the Phase 2 record.
- **D193's other rules are unchanged:** the same gated measures and noise allowances (re-derived from the AX102's pair if its spread differs, with the owner's agreement, as D193 requires for any widening), and the same "fixed or accepted by the owner" rule.
- **#387's ratio to SQLite EAV** (row-read and scan p99, the documented gap) is judged on the same two runs. On the Mac at main 2d6b6ed it was 1.58× and 1.27× (D193: about 2.0× and 1.6×).

*Checked by:* the first gate window's report (`report.py`), whose Phase 2 rows read both runs.

*History: Amended by the owner, 2026-10-14. The baseline is two official `run-gate.sh` runs on main f8afbb2d (D252–D254), not the first gate window's: sparse-wide's tail had crept past the Mac limits on 175c0ffc (#705), a bisect over every engine commit since 8654ad69 found no single cause (the ~2% creep goes to #724), and the owner chose to install the baseline from current main. The files are the 2 of 8 official runs on f8afbb2d nearest the median; main failed the Mac limits in 4 of the 8. check.py's allowances are unchanged; re-deriving them from the AX102's spread is a separate owner decision.*

<a id="d209"></a>
## D209 — A reopened WAL stream's first segment takes max seen + 3, so it never takes the epoch of a successor whose header never reached the disk (coordinator decision, 2026-10-11; wal, #508; amends FORMAT §10.1 rule 2; shipped in 0.2.1)

**Decided:** recovery starts the reopened segment at max seen + 3 (`REOPEN_EPOCH_GAP`), where max seen covers every segment header and the replayed end. It was max seen + 1.

**Why:**
- **The problem.** A successor segment whose header never reaches the disk leaves its frames in the slot under the epoch the header would have had. That happens two ways:
  - a crash while a rollover sync is in flight after the successor's records were written (D200);
  - a power loss that keeps a header-and-records write's record sectors but not its header (0.2.0 too).
- **What went wrong.** Recovery ends at the full segment and reopened at + 1, usually in the same recycled slot. Once the new header was written, the stale frames replayed as the new segment's records, and their seqnos were reused by new commits.
- **Why + 3.** At most two headers are ever not durable at once, since a header is written only after its predecessor is durable: the full segment's own header, and the held successor's. So surviving frames carry at most the largest durable header's epoch + 2. The reopened segment's header is synced before anything is appended, so skipped epochs are never reached again.
- **Rejected:** zero-filling a recycled slot at open (up to 64 MiB of writes per stream per reopen), and holding a successor's records until its predecessor's header is durable (gives up #19's overlap).
- **Compatibility:** files written before D209 read unchanged, since chaining follows `prev_epoch`. The 0.2.1 backport uses the same constant, so FORMAT has one rule (FORMAT §10.1).

**Checked by** `crates/wal/tests/crash.rs`:
- the held-header and lost-header cases;
- the double window (fails at + 2);
- a reordering power-loss sweep over Buffered rollovers;
- a 0.2.0 stream fixture.

The full record is in `docs/design/questions/wal.md`.

<a id="d210"></a>
## D210 — Async commits wait for room before they submit: a per-shard bound on async commits in flight; a future dropped before it submitted writes nothing (owner decision, 2026-10-10; engine, pigeonhole, runtime, #149; amends D196)

**Why.** D196 made `commit_async` submit at the call. A shard queues whatever is submitted, so an async producer that outruns its shard (a long write stall, an application-owned shard its loop stopped running) queued without limit. Measured on #149: 200,000 × 4 KiB `commit_async` calls against a stopped shard returned in 116 ms and grew the process to 1,081 MiB, about 5.4 KiB per queued commit. Blocking commits never had this problem, because each holds its thread.

**Now:**
- **The bound.** Each shard holds at most half `memtable_budget` (2 MiB per 4 MiB arena; 32 MiB at the defaults) of async commits submitted and not yet resolved. Bytes are the encoded batch. A cross-shard batch is charged to its coordinator, the shard of its first row. The bound follows `memtable_budget`; there is no separate option (an `EngineOptions` override exists for tests).
- **Over the bound, an async commit waits before it submits.** `commit_async`, `commit_with_async`, `commit_if_async` and `Transaction::commit_async`/`commit_with_async` submit at the call when their shard has room and no earlier async commit waits. Otherwise the future waits in its shard's queue, in arrival order, and submits when it's first and fits. A commit larger than the bound goes alone once the shard holds nothing. A later commit never overtakes an earlier waiting one, even if it would fit.
- **The fast path.** While the async bytes in flight on all shards *together* fit the bound and no commit waits, a commit is charged to that engine-wide count with one compare-and-add, without routing, and submitted at once; every shard is then within the bound. Past that, a commit is routed to its shard and charged there (counting the unrouted bytes as possibly that shard's), or queued. *(Replaced by D236: the fast path charges the commit's own shard, once it is routed.)*
- **The charge is returned when the commit resolves,** on the resolving thread, whether or not anyone polls the future. It's a field on the completion, set from the waiting side (`Waiter::on_settled(Arc<dyn Settle>, u64)` in `pigeonhole-runtime`): no allocation.
- **A future dropped before it submitted writes nothing** (amends D196, which said dropping a commit future never rolls it back). Once submitted, dropping still does not roll the commit back. So "fire and forget" (`let _ = t.mutate(..).commit_async();`) is safe only while the shard is under its bound. When it's over, the dropped commit is lost. Keep the future and await it, or use a blocking `commit` or `commit_with_ticket`.
- **Blocking commits and `commit_with_ticket` are not charged and never wait for admission.** Their threads bound them, and their path is unchanged.
- **What it bounds.** The memory a *shard* holds for async commits. A waiting future still holds its own batch, so a caller that makes many futures without awaiting them holds that memory itself. Producers that await, such as a bounded `FuturesUnordered` or a task per request, are slowed instead of queuing in the engine.
- **On close,** every waiter is admitted and its submission fails with `Closed`.

*Checked by:* `pigeonhole/tests/backpressure.rs`:
- 200,000 commits against a stopped shard stay within the bound, and all commit in arrival order once it runs;
- a small commit waits behind an earlier larger one;
- a blocking commit is not held;
- a dropped waiting commit writes nothing.

The engine's `admission` tests cover a commit larger than the bound. The blocking commit shapes move by +9 instructions (the completion's `resolving` flag); `writepath commit-async`, an uncontended async commit, is a CI instruction shape with its own ceiling.

<a id="d211"></a>
## D211 — No manifest checkpoint may name a WAL stream whose file creation is not durable (coordinator decision, 2026-10-11; engine, wal, #520; ICR 0031; amends D203)

**Why.** D203 stopped open from waiting for new WAL stream files' file and directory syncs. The stream's own durable syncs were ordered behind them, but a manifest checkpoint was not.
- A shard could commit a checkpoint for its stream while the directory sync was still in flight. It does so as soon as records stop being needed: a refused attempt's PREPARE, a dropped table's rows, or a flush.
- A power loss then kept the manifest and lost the file's name.
- The reopen created the stream afresh, again at epoch 1, but kept the stale checkpoint. Replay and later checkpoints started past the new stream's first records, and the next crash lost acknowledged commits.
- #517's deferred-I/O tablets sweep found it (seed 273); #454 introduced it.
- 0.2.x isn't affected: its `create_all` syncs the directory before open returns (0 of 200 seeds failed on release/0.2.x).

**The invariant:** no manifest checkpoint may reference a stream whose file creation is not durable.

**Now:**
- **The WAL tracks it.** `Wal::created_durable` and `Wal::notify_created` (ICR 0031): a stream `create_all` made is pending until its file sync and its directory sync have both finished, then durable, or failed if either failed.
  - Streams recovery opens are durable at once, because `Recovery::open` syncs an adopted stream's directory entry first (D203).
  - Streams `WalStream::create` makes are durable at once, because it syncs before returning.
- **The shard holds its checkpoint back while pending** (`advance_checkpoint`). It arms one wake (`ShardMsg::Created`) that retries the checkpoint and the close once the creation settles. It never checkpoints a stream whose creation failed: the stream is poisoned anyway.
  - Nothing else waits: commits, flushes and reads go on, and a held-back checkpoint only keeps WAL records a little longer.
- **A debug assertion** where the `WalCheckpoint` edit is built.
- **Not chosen:**
  - *Waiting for the directory sync at open* (0.2.x's way): a clean close removes the stream files, so every clean reopen creates them afresh, and this would put a directory fsync back on every reopen, undoing D203.
  - *A recovery repair of stale checkpoints*: not needed while the invariant holds.

**Checked by:**
- `engine/tests/it/checkpoint_creation.rs`, deterministic, with the directory sync held:
  1. a fresh database's dropped-table rows make the stream's records unneeded;
  2. no checkpoint is committed;
  3. a power loss takes the stream file's name;
  4. the reopen takes Sync commits;
  5. a second power loss loses none of them.

  Without the gate a checkpoint is committed, and the end-to-end variant loses an acknowledged Sync commit.
- `wal/tests/stream.rs`: a created stream is pending until both syncs finish, and its wake runs then; a recovered stream is durable.
- `engine/tests/tablets.rs` (`crash_at_every_write_point_of_tablet_changes_regressions`): seed 273 with deferred I/O.
- **Sweeps:** deferred `tablets` joins the standard sweep set for engine, WAL and I/O changes (CONTRIBUTING).

<a id="d212"></a>
## D212 — The manifest keeps today's exclusion protocol; no single writer task (owner decision, 2026-10-11; engine, #134 step 2)

**Decided:** keep today's manifest writer design: one exclusion (`manifest_busy`), any of three kinds of thread may hold it, and the pump's commit in flight is held in `Flight`. Don't replace it with one long-lived writer task. Revisit at the public API / C ABI review, or if a new bug lands in these paths.

**Today** (`docs/design/concurrency.md`, "The manifest exclusion and pump"):
- **Three paths take the exclusion:**
  - the shard pump (flush, compaction, tablet changes, WAL checkpoints, large-value release);
  - an application thread that drains the queue itself (catalog changes, `shrink`, large-value separation in `submit`/`commit`, #230);
  - a thread that already holds it (the final close).
- **Three rules hold it together:**
  - whoever releases re-checks the queue;
  - a blocked thread takes over a pump's completed commit (`Flight::take_done`, #135, #166);
  - a blocked thread reaps its own I/O, then orphaned I/O (ICR 0028), and parks only after that, woken by releases, root-commit completions and its own request's answer.
- **The take-over and self-progress rules carry D150 (a)'s promise:** catalog changes and `shrink` are not refused on a thread that drives a shard.

**Why keep it.** The protocol was the riskiest coordination in the engine (#78, #81, #135, #166, #207, #306). It is now:
- **Loom-modelled** around the real `Flight` (`manifest/flight.rs`, #536):
  - one holder at a time and every request answered once;
  - a request queued while a thread holds the exclusion is never stranded;
  - a thread driving the pump's shard finishes its commit.

  The exclusion is a `Mutex<bool>` stand-in until loom ships tokio-rs/loom#391 (#533).
- **Pinned by mutation-checked engine tests:**
  - `milestone_b`'s release window;
  - the take-overs in `blocking_waits` and `deferred_waits`;
  - `manifest_wake` (a root commit's completion wakes a parked thread).
- **Documented** in `concurrency.md`.

The redesign's gain doesn't justify changing a public guarantee and adding API surface outside the API review.

**Rejected: one writer task.** It would own the manifest writer and the queue, and every other caller would only queue and wait.
- **Gain:**
  - about 5 primitives: `manifest_busy`, `Flight`'s three, and the `Shared::manifest` mutex;
  - the release re-check, the take-over and the manifest park/wake protocol;
  - the close gate's try-lock claim (the final close would become the writer's last message);
  - about 300 lines and two test hooks.

  Write commits never touch the manifest, so no commit shape would change.
- **Cost:**
  - **D150 (a) would change.** Application-owned mode runs no engine threads (`compaction_threads` must be 0; application-owned io_uring has no reaper), so the writer would live on an application-driven shard. A thread driving that shard can't block on the writer. So catalog changes and `shrink` would be refused there (`InvalidArgument`, before submitting). For a single-threaded event loop, which drives every shard, that means every blocking catalog call.
  - **New API surface.** Async catalog and maintenance variants: an ICR and C ABI work.
  - **Large-value separation in `submit`** (#230) would need restructuring. It can't block on the writer from the event loop, so the blob-file commit's reply would have to submit the batch.
  - **A new rule for losing the writer's shard** (dropped, or its thread panicked): fail all later manifest work with `Closed`, or move the writer, which is more machinery.
  - **Size:** about 3–4 PRs, each with loom models and the standard sweeps.
- **Also rejected: a writer task in engine-owned mode only.** That's two designs to keep correct instead of one.

**Revisit when:**
- **The public API / C ABI review** wants async catalog calls anyway. Those are the expensive part of the redesign, so it would then cost little more.
- **A new bug lands in these paths.**

The note this replaces was `docs/design/questions/engine.md` (#538).

<a id="d213"></a>
## D213 — The durable group-commit target is measured on a table split over every shard, with commits in flight inline (owner decision, 2026-10-11; bench, #64, #406)

**Decided:** the gate measures the Goals table's batched durable write target (> 1M cells/s across cores, p99 commit < 200 µs) with `phdb-bench group-commit`'s D213 shape:
- **N shards = cores**, application-owned.
- **The table is split up front, and the placement stays fixed.** It's cut at the quantiles of its rows, one piece per shard, before the load (`PigeonholeRunner::presplit`, through a doc-hidden `Table::split_over_shards` that issues one tablet split with an owner per piece). Every shard owns rows from the first commit. The balancer is not relied on, and it doesn't run:
  - The run opens with `tablet_balance(Duration::MAX, u64::MAX, u64::MAX)`. No pass falls due, and no skew or size threshold is ever reached. Tablet changes stay on for the split itself, and commits still track their tablets' load as by default, so the commit path is the default one.
  - The run fails unless every shard owns exactly one tablet after the split and again before the measured phase.
  - Splits, merges and moves during the measured phase are reported (`GroupCommit::tablet_changes`). Any of them makes `phdb-bench` exit non-zero after writing its files, and `report.py` marks the result invalid.
  - **Every shard spends its one balancer pass before the split.** With the balancer off, a shard still runs one pass at its first turn, and that pass counts the tablets it then owns as settled. On the AX102 at 32 shards, shards idle until the split met their cold piece in that first pass and moved it to the left neighbour's shard (consolidation): a run on f333d48 ended with up to 3 tablets on some shards and none on others. The bench now flushes before the split (a message to every shard), then pauses 100 ms. The fix is in the bench only; the engine is the one measured.
  - **Amended 2026-10-11.** The first version left the balancer on. On the AX102, the measured phase saw 65 moves, 4 merges and 1 split. A cold piece moved to its left neighbour's shard before the load, the spread check timed out, and the run had a 5.47 s max. The gate measures commits, not balancer churn.
- **Commits stay in flight inline**, the D204 driver: each shard's thread keeps `INLINE_IN_FLIGHT` (16) `commit_async` commits in flight on the rows its shard owns, between turns of its shard.
- **The commits are as before:** 4-cell `GroupSync` row mutations over 1,000 rows, 200,000 at `full`.

The report gives cells/s in total and per core, commit p50 and p99, and the busiest shard's share (`Suite::group_commit`). It also gives a per-stage breakdown:
- the engine's part of each commit, submission to resolution on its shard (`EngineCommit`, from the engine's own histograms, diffed over the measured phase);
- WAL rollover blocks and inline WAL syncs;
- tablet changes while measuring. The 1, 4 and 16 synchronous-client runs stay as a reported secondary, beside RocksDB, and aren't judged.

The window's setup step (`machine.py`) also times the data drive's raw fdatasync: 2,000 syncs, each after a 4 KiB write. `report.py` shows the p50 and p99 beside the 200 µs target, as the floor under any durable commit. It's measured there rather than in `setup.sh`, which runs before the data drive is formatted and mounted.

**Why.** #64's pre-rental measurement found the old step failing by construction:
- **One shard.** All 200k commits went to one shard: one tablet, never split or spread. "Across cores" was never measured.
- **Synchronous clients.** At 16 clients, 1M cells/s needs 64 µs per durable commit, fsync included. On a CI runner that's about one fdatasync (p50 63 µs).

**Why inline committers rather than async client threads:** it's the scaling gate's style (D204). No client thread competes with the shards for cores, so the result is the engine's, at the thread-per-core embedding the spec targets. Each shard's 16 commits in flight form its fsync groups. The commit latency is submit to durable resolution, the same as the scaling gate measures it.

**Not changed:** the target, the commit size, the row count, and the secondary sweep's numbers, which stay comparable with earlier runs.

<a id="d214"></a>
## D214 — The balancer acts on write skew only once it persists, and keeps acting until the shard is balanced (owner direction, 2026-10-11; tablets, #547; amends D134 and D146)

*Amended by [D251](#d251): when no tablet carries an eighth of the gap and none dominates, the largest tablet that fits moves (a full shard of equal small tablets used to shed nothing).*

**Decided:** write skew (D134 item 2, D146) moves or splits a tablet only when it is sustained:
- **Persistence.** A shard starts acting on write skew after its load has been above `balance_skew` (1.25) times the mean, and at least `balance_min_writes`, on **10 consecutive balancer passes** (1 s at the default interval). Any pass below resets the count. The count runs on every pass, dwell or not.
- **Slower average.** The moving averages of write load (a shard's, published for the others, and each tablet's) weigh the newest interval **0.2**, not 0.5.
- **Hysteresis.** Once acting, a shard keeps moving or splitting after each 10-pass dwell (D146) while its load stays above **1.1 times the mean** (`1 + 0.4 × (balance_skew − 1)`). It stops when its load falls below that or below `balance_min_writes`, and then needs 10 skewed passes again. A first move that leaves the shard skewed doesn't end the balancing: a shard at 3 times the mean with several tablets sheds one per dwell until it is below 1.1 times the mean.
- **Proportional skew split.** When one tablet dominates and splits for skew, it makes about `my / mean` children: `round(my / mean)`, at least 2 and at most one more than the shards below the mean. The children go to the coldest of those shards. A shard at 1.3 times the mean sheds into one other shard. A single tablet carrying all of a table's load (the scaling gate's skewed-multi-shard start, about N times the mean) still splits over every shard in one step.
- **Not changed.** Dwell (10 passes per shard after a move or split over shards, and per arrived tablet), size splits, merges, consolidation, slot reservations and idle backoff. The constants are internal; no option is added.

**Why.** On the AX102, a uniform D213 write load over 32 shards caused 11–65 tablet moves in a 10 s measured phase (#547). #547's step 1 reproduced it on the Mac: the D213 driver with a pre-split table, Buffered so the per-shard rates reach `balance_min_writes` (GroupSync on the Mac's fsync stays below it), 60 s per run:
- **Changes under uniform load:** about 35 moves/min at 4 shards, 256 at 16 and 211 at 32. 32 shards also made 66 splits/min and ended with 21–51 tablets per shard.
- **Throughput cost:** 0.52–0.69 M commits/s, against 1.16–1.39 M with decisions logged but not executed.
- **Where the noise comes from:** per-shard writes per 100 ms pass vary by 42–57% (coefficient of variation). With weight 0.5 a shard's average sat above 1.25 times the mean on 4–10% of passes.
- **How it cascades:** one trigger on a shard with a single tablet split it into one child per shard below the mean, up to 16 at 32 shards. The change itself then made real imbalance, which the balancer chased.

Replaying candidate rules on the logged per-shard loads showed that persistence is what separates noise from a real shift. A slower average or a higher threshold alone did not:
- **Noise-triggered changes under uniform load:** from 59 / 60 / 221 per minute at 4 / 16 / 32 shards to 1 / 0 / 0.
- **Reaction to a real skew shift:** a quarter of the threads move to one shard's range, about 1.33 times the mean. Reaction went from 0.5 / 5.1 / 0.8 s to 3.7 / 6.0 / 1.8 s.

The hysteresis is the issue's form (start at 1.25, stop below a lower bound). The proposed form ("don't count again until below 1.1") would have left a shard that is still skewed after its first move stuck.

**Tests.**
- `a_skewed_shard_keeps_shedding_tablets_until_balanced`: 12 tablets, 9 on one shard. It must make six moves, one per dwell, to reach 3 per shard, then nothing more.
- `a_short_burst_of_skew_changes_no_tablet`: 4 passes at 3 times the mean change nothing. Under the old rule they split the hot tablet.

<a id="d215"></a>
## D215 — The cold-get target is measured with a block cache that holds the table's index; the engine reports pinned metadata and warns when it crowds the cache (owner decision, 2026-10-11; bench, engine, #87, #406)

**Decided:**
- **The gate's cold-get step** (`phase3-io/cold-get.sh`, `examples/coldget.rs`) runs with a block cache of **at least 1% of the table**: `COLDGET_CACHE_MIB`, which `run-window.sh` sets to 1/64 of the table (1024 MiB for the 64 GiB table, at least 64 MiB). Each result line records the cache size.
- **The engine reports pinned metadata:** the bytes of SST top indexes and filters pinned in the block cache, in its metrics. It logs a warning when they pass about **50% of the block cache**, because past that the index partitions and data blocks the reads need no longer stay cached.

**Why.** The first gate run (2026-10-11) measured 2.09 device reads per cold get against a target of 1. The second read is the get's index partition:
- **Capped mode** (buffered reads, 8 GiB memory cap) had the same 2.09 block-cache misses per get but 1.087 device reads: the partitions sat in the page cache.
- **The cause is the cache's size.** An open SST pins its top index and both filters in the block cache, counted against its capacity. That is about 2.9 MiB per GiB of table at coldget's row shape (1 KiB cells), so about 185 MiB for the 64 GiB table, inside a 64 MiB cache. The cache was always over capacity, and every index partition read was evicted at once.
- **Raising index partitions' cache priority changes nothing:** S3-FIFO already keeps re-hit blocks, and there was no room to keep them in.
- **The spec's claim** (a cold get is one data-block I/O) already assumes index and filters pinned. RocksDB's default keeps them outside its block cache, in table-reader memory, which holds the same bytes.

The AX102, 16 GiB table, direct I/O, pread, one thread:

| block cache | device reads per get | p50 | p99 |
|---|--:|--:|--:|
| 16 MiB (the first run's 1:1024) | 2.092 | 162 µs | 326 µs |
| 256 MiB (1.6%) | 1.072 | 85.5 µs | 187 µs |
| 512 MiB (3.1%) | 1.055 | 86 µs | 188 µs |

The remaining 0.05–0.07 reads come from filter false positives across levels. On a 1 GiB table (macOS, cache misses only), 1% of the table gave 1.12–1.14 block reads per get and 1.6% gave 1.065, so the gate uses 1/64 (1.56%).

<a id="d216"></a>
## D216 — "In memory" means block-cache resident and warmed; the row cache is on by default, 64 MiB (owner decision, 2026-10-11; bench, pigeonhole, #406; amends D201)

**Decided:**
- **"Point get in memory" (#406: p50 < 2 µs, p99 < 10 µs)** is measured on reads that the cache serves. The gate's `latency` step runs `ycsb-c` with every engine's block cache at 2 GiB, which holds the whole table, and with a warmup as long as the measured phase (`--cache 2147483648 --warmup 1.0`). Before this, the step used the 256 MiB default cache and a 5% warmup, so many "in-memory" gets missed the cache and decoded blocks from the page cache.
- **The row cache is on by default** (`Options::row_cache`, D201): **64 MiB**, a quarter of the default block cache. `row_cache(0)` turns it off. Only the public `Options` changes: the engine's `EngineOptions` stays at 0, a lower-level API whose callers opt in.
- **The gate's `row-cache` step reverses.** It now runs `ycsb-c` (same cache and warmup) and `ycsb-a` with `--row-cache 0`, against the latency step's default. `report.py` shows off → on with the hit rate. `phdb-bench --row-cache` keeps the library default unless given, and a run's description names the row cache only when the flag sets it (`rowcache=off`, `rowcache=NMiB`). So the default run's result key is unchanged, and `compare` against earlier results shows the default's change as a change.
- **The bench reports the row cache's hits, misses and fills** for each measured phase (`Stalls::row_cache_hits`, `row_cache_misses`, `row_cache_fills`).

**Why on.** On the AX102 (blob33, 2026-10-11, the 2 GiB warmed `ycsb-c`):
- **Off:** p50 2.91 µs, p99 5.5 µs.
- **On:** p50 0.67 µs, p99 6.7 µs.

The p50 target is met only with the row cache. `ycsb-a` costs about +0.3 µs at p50. Writes pay one `fetch_max` per row they touch; D201 measured commit-overwrite at +0.6% instructions.

**Why 64 MiB.** The sweep ran on the Mac (M-series, 10 cores, under other load) at `full` scale: 1M rows, 2 GiB block cache, full warmup. Hit rates don't depend on load; throughput and latency do.

| Row cache | ycsb-c hits | ycsb-c ops/s | ycsb-c p50 / p99 | ycsb-a hits |
|---|---|---|---|---|
| off | — | 393K | 2.34 / 4.8 µs | — |
| 8 MiB | 58% | 584K | 0.54 / 5.1 µs | 25% |
| 16 MiB | 63% | 567K | 0.59 / 6.6 µs | 28% |
| 32 MiB | 68% | 636K | 0.54 / 5.6 µs | 32% |
| 64 MiB | 74% | 709K | 0.54 / 5.6 µs | 35% |
| 128 MiB | 81% | 829K | 0.54 / 5.3 µs | 37% |
| 256 MiB | 84% | 875K | 0.50 / 5.0 µs | 39% |

- **p50 doesn't depend on the size.** It reaches hit speed from 8 MiB on, because zipfian gets are mostly to a few hot rows.
- **p99 doesn't depend on the size either.** It is set by the misses, which pay the lookup on top of the uncached read; that hit path is a follow-up.
- **More memory buys throughput slowly.** Each doubling past 64 MiB adds 3–7 points of hits.
- **The cost of the row cache:**
  - **The cache itself:** up to its full size, filled only by rows that missed twice. Rows read once are never stored.
  - **Write watermarks:** three 8-byte slots per 256 bytes of cache (the watermark table, its present tags and its ghost tags), so about 9%, or 6 MiB at 64 MiB. They are allocated and zeroed at open.
  - **Totals:** a writer's default caches come to 256 + 64 + 6 MiB.
  - **Reader processes** have no row cache (D201), so nothing changes for them.
- **At 256 MiB**, the gain over 64 MiB is +10 points of hits on `ycsb-c` and +4 on `ycsb-a`. The cost is +192 MiB, and +18 MiB zeroed at every open. "Open to first read < 5 ms" (#406) already measured 3.08 ms, p99 4.06 ms, on the AX102.
- **At 64 MiB on the Mac, open to first read** was within run-to-run noise of `row_cache(0)`: 1.1–2.5 ms either way, over three alternating fresh-directory runs of 30 opens each. Allocating the watermark tables lazily, zeroed by the OS, is a follow-up if the gate's open step shows a cost.

**The instruction shapes stay off.** The CI callgrind shapes count the engine's read and write paths, and D193's ceilings are set on them. With the row cache on, `readshapes`' repeated gets and row reads, and `hotrow`'s states, would count a cache hit instead of the read path, so the head would not be comparable with any base.
- **Pinned off:** `hotrow`, `readshapes` and `scanrate` now call `row_cache(0)`. Scans bypass the row cache, but the scan shapes' setup writes would pay the watermark `fetch_max`.
- **Already off:** `ycsb` and `writepath` use `support/`, whose `ROW_CACHE` variable defaults to 0.
- **Allocation budgets:** `pigeonhole/tests/alloc.rs` (#287) pins it off too. Its budgets are the read and write paths' own, and a read that fills the row cache allocates the copy it keeps: the 1-cell row read went from at most 10 allocator calls to 20.
- **Not pinned:** `coldget`, `coldscan` and `openlat` measure the user's default. A cold get never hits, and its I/O count is unchanged. Open now includes the watermark allocation.
- **Follow-up:** the hit-path work. Its instruction shapes would run with `ROW_CACHE` set, as separate shapes.

**Not changed:** the row cache's semantics (D201), `row_cache_max_row` (4 KiB), the other targets' steps, and the RocksDB configuration. RocksDB gets the same 2 GiB block cache on `ycsb-c` and no row cache.

<a id="d217"></a>
## D217 — While writes are light, the balancer packs the written tablets onto as few shards as stay about half busy (owner decision, 2026-10-11; tablets, engine, #478; amends D134 and D214)

**Decided:**
- **Measure:** each engine-owned shard counts the time its thread spends handling work (`Submitter::busy_nanos`, ICR 0033). Every balancer pass publishes the shard's busy fraction as a moving average (weight 0.2, as write load) beside its write load.
- **Active shards:** with `B` the summed busy fraction of all shards, `k = ceil(B / 0.5)`, decided by shard 0's balancer and used by every shard, so each active shard has headroom before commits queue. `k` is never below `ceil(slots in use / max_slots)`, the shards the tablets' memtable slots need (one slot per tablet and family). Without that floor, the first full shard strands the rest of the written tablets across the inactive ones.
- **Hysteresis:** `k` grows (by at least one, to the new `ceil(B / 0.5)`) after 10 consecutive passes (1 s) with `B / k > 0.75`, and shrinks after 50 passes (5 s) with `B / (k − 1) < 0.5`. It rises to the slot floor at once.
- **Packing:** shards `k..` hand their written tablets, the most-written first, one per dwell, to the least busy active shard with slot room. Cold tablets stay: they cost no wakeups. The skew rule (D214) and consolidation act only among shards `0..k`.
- **Never acts** while the store writes fewer than `balance_min_writes` rows per interval over all shards, or while no shard reports busy time (application-owned shards, the simulated clock).
- **On by default.** `Options::tablet_packing(false)` (`EngineOptions::balance_pack`, ICR 0034) turns it off, and off is exactly the placement before D217.

**Why.** A light writer spread over every shard pays a shard wakeup and park per commit. The Phase 3 gate run (2026-10-11) had time-series-ttl at 165K ops/s on 32 shards against 249–260K on 1–2 shards (RocksDB 251K), and skewed-multi-shard at 325K on 32 against 493K on 4 (RocksDB 568K). The shard count that wins depends on the load, so the balancer picks it from measured busy time instead of a fixed setting.

The AX102, 32 shards, uring, `--scale full`, one run each, packing off → on (engine/217-packing before the slot floor):

| workload | B | ops/s | p50 | shard parks per op |
|---|--:|--:|--:|--:|
| skewed-multi-shard | 1.43 | 374K → 464K (+24%) | 8.2 → 5.5 µs | 0.56 → 0.05 |
| ycsb-a | 0.33 | 117K → 136K (+16%) | 8.3 → 5.8 µs | 0.49 → 0.11 |
| time-series-ttl | 0.29 | 181K → 187K | 5.7 → 5.0 µs | 0.39 → 0.31 |
| ycsb-f | 0.19 | 88.5K → 90.1K | 11.0 → 10.5 µs | 0.50 → 0.25 |
| ycsb-c (reads only) | 0.00 | 218K → 213K (noise) | 3.5 → 3.5 µs | 0 |

- **The targets stay at 0.5 and 0.75.** skewed-multi-shard's `B` of 1.43 gave `k = 3` (464K, against 418K on 2 shards and 493K on 4 fixed). Its busiest shard ran at 0.73 from key skew inside the active set, so a tighter target would saturate it.
- **The slot floor came from this run.** The bench table has four families, so a shard holds at most 16 tablets. time-series-ttl (`k = 1`) filled shard 0 and left 18 written tablets one or two per shard across the rest; ycsb-f's gain is small for the same reason.

With the slot floor (931c578, the same setup, two runs each, ranges):

| workload | B (on) | ops/s off → on | p50 off → on | shard parks per op | shards written (on) |
|---|--:|--:|--:|--:|--:|
| time-series-ttl | 0.30–0.37 | 171–173K → 209–211K (+22%) | 5.7 → 3.8–4.1 µs | 0.40 → 0.05–0.14 | 2–3 |
| ycsb-f | 0.24–0.27 | 97K → 104–107K (+9%) | 10.3 → 8.6–9.2 µs | 0.50 → 0.16–0.31 | 2–3 |
| skewed-multi-shard | 1.24–1.28 | 346–355K → 382–412K (+13%) | 8.4–8.7 → 5.8–6.0 µs | 0.56–0.62 → 0.00–0.01 | 2 |

- **time-series-ttl now packs fully** onto the shards its slots need (34 tablets, 2–3 shards) and gains 22%, against 3.5% without the floor.
- **skewed-multi-shard settled on 2 shards** in both runs, against 3 in the first. `B / k` of 0.62–0.64 sits inside the hysteresis band (grow above 0.75, shrink below 0.5), so `k` stays where the load phase left it. With 3 active shards, the first run reached 464K.

*Amended by [D248](#d248): the busy fraction is the larger of the thread's busy time and its group syncs' utilization, so a load bound by its fsyncs is not packed below the shards it needs.*

*Amended by [D251](#d251): an active shard whose thread is above 0.9 busy also grows `k`, and holds off a shrink while it stays there.*

*History: shard 0's balancer decides `k` and publishes it, and every shard uses that value. Each shard used to run its own hysteresis over loads it read at different passes, so the shards disagreed: in one run, one kept 16 while others used 1 to 3. This is an implementation fix to match the rule above ("every shard computes the same `k`"), from the skewed-multi-shard placement analysis (F3). Amended by [D256](#d256), 2026-10-15: the busy measure adds the thread's spin before parking and the pool's slice time for the shard's tasks to its turn time. Amended by [D257](#d257), 2026-10-19: the spin term goes again; the commits in flight (`round(C / 0.75)`) size the active shards beside the busy sum, grow them and gate a shrink.*

<a id="d218"></a>
## D218 — io_uring is the default I/O backend where the kernel offers it: `IoBackend::Auto` (owner decision, 2026-10-12; pigeonhole, io, #402)

**Decided:**
- **`IoBackend::default()` is `Auto`:** io_uring where the kernel offers it (Linux with io_uring enabled), the `pread` pool otherwise. That covers other systems, old kernels and containers that block io_uring, and it never fails the open. `IoBackend::Pread` and `IoBackend::Uring` still force a backend.
- **The test variable `PIGEONHOLE_IO`** keeps forcing a backend (`pread`, `uring`, `auto`); unset, it no longer means `pread`.
- **Application-owned mode on Linux therefore starts no I/O threads by default** (D202). A driving thread completes its own ring's I/O, so an event loop should wait on `Shard::io_fd`. A loop that never takes it keeps polling while I/O is in flight (`next_wakeup` reports it as due now). Engine-owned mode needs nothing from the application.

**Why.** #402's "done when" asks for io_uring on by default on Linux, measured against `pread` on the reference hardware. The first gate run (2026-10-11) had io_uring behind `pread` on write-heavy workloads (skewed-multi-shard 0.80× throughput, p99 1.45×; ycsb-a and ycsb-f 0.86–0.88×). The cause was in our code, not in io_uring's I/O:
- A shard turn made two system calls with nothing to reap (#555).
- Every wake wrote the ring's eventfd (#556).
- The bench's D213 driver spun instead of waiting on the completion fd (#554, #559).

With those fixed, io_uring matches or beats `pread` everywhere measured (AX102, 2026-10-12):

| workload | io_uring before | io_uring after | pread |
|---|---|---|---|
| ycsb-a | 113–114K ops/s | 131–134K | 129–134K |
| ycsb-f | 89–90K | 97–100K | 97–98K |
| time-series-ttl | 161–162K | 175–182K | 176–178K |
| skewed-multi-shard | 302–315K, p99 22–25 µs | 380–383K, p99 17 | 376–379K, p99 16–17 |
| durable group commit, D213, 32 shards | p99 1,065–1,794 µs | p99 330–352 | p99 252–336 |

Reads were already equal on both backends (ycsb-c 1.01×, cold get identical).

*History: amended by [D255](#d255), 2026-10-15: a shrink waits while the load is still ramping (the fast write average above 1.25× the slow one), and never goes below the floor a stall-driven growth set.*

<a id="d219"></a>
## D219 — The gate judges durable group commit on at least 2M commits and measures scaling for at least 8 s, with a stall breakdown (owner decision, 2026-10-11; bench, #406; amends D213, D204)

**Decided:**
- **Durable group commit (D213's shape) is judged on at least 2M commits.** `phdb-bench group-commit --inline-ops N` sets the D213 run's commits apart from the client runs' `--ops`. The gate window's `latency` step passes 2,000,000 on io_uring and on pread. The preset's 200K-commit run, the first window's length, is still reported as `latency-group-commit-short.json`. The summary gives each run's length and the flushes and compactions inside it.
- **The scaling gate (D204) is measured for at least 8 s at every shard count.** `--min-secs S` makes an inline run (scaling, and D213's) repeat its measured writes until S seconds are measured. The `scaling` step passes 8.
- **The summary breaks each scaling run's stalls out:** its length, the share of shard time spent in write stalls, flushes, compactions, and the longest operation.
- The small scale (the CI dry run) keeps both short: 50K commits and 1 s.

**Why.** perf287's runs on the AX102 (2026-10-11, after the inline driver's io_fd fix):
- **The first window's D213 run** measured 0.27–0.33 s and 200K commits. At 32 shards that's about 6K commits per shard: no flush or compaction fell inside it, and its p99 rested on about 2K samples.
- **On 2M commits (3–4 s)**, each of the 32 shards flushed 3 times and compacted once inside the measured phase. Throughput fell from about 2.9M to 2.2M cells/s, and p99.9 went from 1.6–3 ms to about 29 ms. A user's sustained load is the long run.
- **The scaling runs measured 1.1–1.3 s.** At 10M operations (8–10 s), efficiency at 4 shards was 0.76 rather than 1.03, because sustained writes reach the write-stall regime. Up to 3 s of stall in an 8 s run sat outside the short runs.

**Not changed:** the targets, D213's shape (shards, pre-split placement, commits in flight) and D204's. The shard count is D220's.

<a id="d220"></a>
## D220 — The default shard count is one per physical core (owner decision, 2026-10-11; io, runtime, engine, pigeonhole, bench, #406)

**Decided:**
- **`Options::shards` defaults to the physical cores the process may run on**, within `available_parallelism` (so a cgroup CPU quota still caps it). SMT siblings count once. `pigeonhole_io::sys::default_shards()` resolves it, and `physical_cores()` reports the cores:
  - **Linux:** the sysfs topology of the CPUs in the affinity mask. A core is named by the first CPU of its sibling list (`topology/core_cpus_list`, or `thread_siblings_list` before Linux 5.6). Unlike `core_id`, that name is unique across packages, dies and clusters.
  - **macOS:** `hw.physicalcpu`.
  - **Windows:** `GetLogicalProcessorInformation`, over the CPUs in the process affinity mask (the process's processor group, as pinning already is).
  - **Elsewhere, or where the OS doesn't say** (no sysfs in a container, say): `available_parallelism`, as before.
- **Pinned threads spread over cores first.** With `pin_threads`, shard `i` goes to the first CPU of the `i`-th physical core in the opener's affinity set, then to the cores' SMT siblings, wrapping (`sys::spread_cpu`). Default-count shards never share a core, whatever the CPU numbering. Before, shard `i` went to the `i`-th CPU, which on machines that number siblings next to each other (0 and 1 one core) put two shards on each core.
- **The gate runs at physical cores:** 16 on the AX102. D213's shape and the scaling gate's N (D204) default to `default_shards()`, so the gate window needs no flag, and so does the ycsb-a-shards step's default. The report's "per core" divides by the same count.
- No new dependency: the detection is a few sysfs reads, one `sysctlbyname`, or one Win32 call (a `windows-sys` feature) at open.

**Why.** perf287's AX102 runs (2026-10-11; 16 cores, 32 SMT threads), durable group commit in D213's shape on 2M commits:

| | cells/s | p99 |
|---|---|---|
| io_uring, 16 shards | 4.50M | 199 µs |
| io_uring, 32 shards | 2.28M | 913 µs |
| pread, 16 shards | 4.52M | 169 µs |
| pread, 32 shards | 2.15M | 541 µs |

- **32 shards are SMT pairs on 16 cores, so they slow each other.** Each shard's flushes and compactions run on its own thread in application-owned mode, and a stalled shard holds the visibility watermark for every other one.
- **16 shards give twice the long-run throughput of 32,** and meet the p99 target on both backends.
- The spec already says one shard per physical core ([Thread-per-core execution](../spec.md#thread-per-core-execution)); the code counted logical CPUs.

**Not changed:** an explicit `shards(n)`; D213's and D204's shapes. `Environment::cores` in the bench report stays the logical CPU count: it identifies the machine when comparing runs.

<a id="d221"></a>
## D221 — The group sync depth stays 2 on Linux and 1 on macOS; `PIGEONHOLE_GROUP_SYNC_DEPTH` is removed (owner decision, 2026-10-12; engine, #476; decides D207's depth)

**Decided:**
- **D207's interim defaults become the defaults:** a shard keeps at most 2 group syncs in flight per WAL stream on Linux (and other systems), 1 on macOS. They stay an internal constant, with no option.
- **The measurement variable `PIGEONHOLE_GROUP_SYNC_DEPTH` is removed,** and so is the gate window's `group-sync-depth` step that varied it.

**Why.** The first gate run on the reference machine (AX102, 2026-10-11, io_uring, durable group commits) compared 1, 2 and unlimited:

| Depth | 1 client | 4 clients | 16 clients |
|---|---|---|---|
| 1 | 17,206 ops/s, p99 130 µs | 51,129 ops/s, p99 132 µs | 106,501 ops/s, p99 248 µs |
| 2 | 17,526 ops/s, p99 122 µs | 51,009 ops/s, p99 138 µs | 113,790 ops/s, p99 191 µs |
| unlimited | 17,704 ops/s, p99 119 µs | 51,381 ops/s, p99 136 µs | 115,458 ops/s, p99 188 µs |

- **Depth 2 is within about 1.5% of unlimited** at every client count.
- **Depth 1 falls behind at 16 clients:** 6% fewer commits per second than depth 2, and a p99 of 248 µs against 191.
- **Depth 2 also bounds the syncs** a shard can pile onto the device.
- macOS keeps 1, for D207's reason: `F_FULLFSYNC` serializes on the device.

**Reaffirmed 2026-11-16 (owner, closing #1621 as a documented residue).** Depth 2 has a known cost on Linux, and depth 1 a larger one:
- **The cost of 2:**
  - Sync N+1's writeback walk (`write_cache_pages`, `WB_SYNC_ALL`) can lock the WAL's tail page cache folio (about 1 MiB on XFS's large folios) and then wait out sync N's writeback of it, holding the lock.
  - The shard driver's next `pwrite` into that folio waits for the lock, about one I/O completion (~5.85 ms).
  - g117, g120 and g123 traced it end to end: the driver's wait, the io-wq FSYNC worker as the waker, and the worker blocked 99.8% of the wait. At 55K puts/s on the AX102 it's about 70–85 waits of 5 ms or more per 10 minutes, around p99.99 of puts.
- **The cost of 1** (g125, 2026-11-16, main 8069e476c):
  - It removes those waits (80 → 0 per session), but fails D213's gate row in all 3 runs: 2.06–2.07M against 2.36–2.39M ops/s (−13%), p99 214–246 µs against the 200 µs target.
  - This table's own 16-client row has reversed on today's main (depth 1 now +6%, p99 94–98 against 106–113 µs), but the gate row decides.
- So the depth stays 2.
- A depth that adapts to load (1 unless commits queue behind a sync) is the lever left, unplanned, pending #1991 (the late-session p99 ramp, which these waits don't cause).

<a id="d222"></a>
## D222 — Scans read 16 data blocks ahead, without merging adjacent fetches; `PIGEONHOLE_READAHEAD` is removed (owner decision, 2026-10-12; engine, #431)

**Decided:**
- **A scan's readahead (`ReadOptions::readahead_blocks`) is 16 data blocks**, up from the interim 4, and **adjacent fetches are not merged** (`readahead_merge` off). Both are an internal constant.
- **The test variable `PIGEONHOLE_READAHEAD` is removed.** The cold-scan script (`phase3-io/cold-scan.sh`) now measures backend × direct/buffered at the default only.

**Why.** The first gate run on the reference machine (AX102, 2026-10-11) scanned a 16 GiB table cold. The table gives the median MiB/s over 3 runs:

| io | direct | readahead 0 | 4 | 4, merged | 16 | 16, merged |
|---|---|--:|--:|--:|--:|--:|
| pread | no | 2,669 | 3,158 | 2,466 | **3,679** | 2,736 |
| io_uring | no | 2,650 | 3,057 | 2,624 | **3,284** | 2,957 |
| pread | yes | 186 | 380 | 473 | 1,028 | 1,037 |
| io_uring | yes | 186 | 380 | 480 | 1,016 | 1,082 |

- **16 blocks ahead is the fastest buffered setting on both backends:** 24–38% above no readahead, and 7–17% above 4.
- **Merging adjacent fetches hurts buffered scans** by 10–26%: the page cache's own readahead already reads sequentially, and a merged fetch only waits longer for its first block.
- With direct I/O (off by default, #403), merging helps by 1–7%. That doesn't outweigh the buffered loss, since buffered is the default.

<a id="d223"></a>
## D223 — The scaling gate's placement check is a busiest share of at most 1.25/N, and the driver starts every shard together (owner decision, 2026-10-12; bench, tablets, #406; amends D204)

**Decided:**
- **The busiest shard may take at most 1.25/N of the measured commits** (`Scaling::MAX_SHARE`), down from 2/N. Above it the run fails as skewed, whatever its efficiency. The gate summary (`report.py`) checks the same bound. [D231](#d231) moves the bound to a separate open-loop placement check (`Placement::MAX_SHARE`); the scaling run is pre-split with the balancer off.
- **The D204 driver starts every shard together.** Each shard thread picks the rows its shard owns, taking a turn of its shard every 64K writes so the shard's balancer keeps publishing its load. All threads then start at a barrier, and the phase clock starts there.
- **The balancer (D214) is not changed for the bound.** With the driver fix, D214 already meets 1.25/N at 8 and 16 shards on the AX102 (below). The balancer work that followed didn't improve placement there on its own, so it isn't shipped with D223. Its claims ship with the churn fix in [D224](#d224) (#582).
- **Packing (D217) keeps its grow threshold at 0.75** busy per active shard. 0.6 was measured and gained nothing.

**Why the bound.** With equal per-shard rates, a phase lasts as long as its busiest shard, so efficiency is at most 1/(N × busiest share). Under 2/N, a placement that capped efficiency at 0.5 still passed, so the check didn't fit the 0.8 target. 1.25/N is the loosest bound that still allows 0.8. On the AX102, perf287 measured busiest shares of 1.2–1.5× the ideal at 8 and 16 shards.

**Why the driver change.** Before, `phase()` picked each shard's rows on the main thread, one shard after another, before spawning that shard's thread. Each pick scans every write. So the shards started, and finished, staggered by the scan time. A shard waiting to start ran no balancer passes, so its published load went stale and counted as 0. The balancer then moved tablets toward phantom skew, sometimes back again. On the Mac at 4 shards, balancer decisions per run fell from 13–18 to 2–4. The old clock also counted the serial picks, which understated efficiency.

**How far 1.25/N can go.** The best contiguous split of the `skewed-multi-shard` key distribution (Zipfian 0.99, scrambled, 1M rows) is computed from the workload's own key and rank functions:

| N | 4 | 8 | 16 | 32 |
|---|--:|--:|--:|--:|
| Best busiest share | 25.2% | 12.8% | 6.6% | 6.5% |
| As a multiple of ideal | 1.01× | 1.02× | 1.05× | 2.08× |
| 1.25/N | 31.3% | 15.6% | 7.8% | 3.9% |

The hottest row alone takes 6.5% of the writes, so 1.25/N can't be met at 32 shards. The gate runs scaling at most at the physical core count (16 on the AX102, D220), where it can.

**Measured (AX102, 2026-10-12; `scaling --scale full --ops 2M×N --min-secs 8`):**

| Run | Busiest share | × ideal | ≤ 1.25/N | Efficiency | Splits / moves while measuring |
|---|--:|--:|---|--:|--:|
| 8 shards, main (e99ace8) | 13.8% | 1.11 | yes | 0.65 | 4 / 18 |
| 16 shards, main, run 1 | 7.80% | 1.25 | yes (limit 7.81%) | 0.37 | 5 / 48 |
| 16 shards, main, run 2 | 7.79% | 1.25 | yes | 0.28 | 17 / 63 |
| 8 shards, balancer change | 15.3% | 1.22 | yes | 0.70 | 2 / 23 |
| 16 shards, balancer change, run 1 | 8.76% | 1.40 | no | 0.35 | 8 / 48 |
| 16 shards, balancer change, run 2 | 8.0% | 1.29 | no | 0.42 | 3 / 30 |

- **The driver fix moved placement.** On the old driver, perf287 measured 1.51× ideal at 8 shards and 1.62× at 16. Efficiency rose too: from 0.49 to 0.65 at 8 shards, and from 0.21–0.25 to 0.28–0.37 at 16. Part of that is the clock no longer counting the picks.
- **16 shards has no margin.** The busiest shard there probably holds the hottest row (6.5% of the writes) and little else.
- **The balancer change tried** had two parts:
  - Claims: a shard just handed load by a skew change isn't another skew change's target for 10 of its passes.
  - Skew split keys cut over 1024 pooled samples weighted by writes. Simulated, they improve the first split's busiest piece from 2.16× to 1.33× ideal at 16 shards.
  - It failed the bound in 2 of 3 runs, because the balancer keeps moving tablets after the first split. The branch `engine/223-balancer` is kept for reference.
- **Churn is what's left** (#582). No run's warmup settled within its 30 s cap. The driver is closed-loop: shards write at equal rates while all are busy, so skew shows only in a phase's tail, when the lighter shards finish. Every still-busy shard then reads above 1.25 × the mean together and sheds tablets, every phase.
- **Packing grow threshold, 0.75 vs 0.6** (16 default shards, 2 runs each):

  | Workload | 0.75 | 0.6 |
  |---|--:|--:|
  | skewed-multi-shard (ops/s) | 453K, 446K | 369K, 439K |
  | time-series-ttl (ops/s) | 285K, 289K | 232K, 284K |
  | ycsb-f (ops/s) | 105K, 107K | 109K, 108K |
  | Moves per run | 0 | up to 4 |

  0.6 gained nothing anywhere, and it was the only threshold that moved tablets.

<a id="d224"></a>
## D224 — Under a closed-loop write load the balancer ignores tail skew, corrects placement on slow averages and claims its targets, and a tablet is cold only after 100 unwritten passes (owner direction, 2026-10-12; tablets, #582; amends D214, D134, D146; follows D223)

**Decided:**
- **Skew while the mean is falling doesn't count.** Each shard keeps a slow average of the mean write load over the active shards (newest pass weighted 0.05, about 2 s). While the mean is below 0.9 times that average, a pass neither counts toward D214's persistence nor resets it, and no skew change is made. A bursty load whose mean dips between bursts still reaches the persistence.
  - A shard looks skewed beside others that just went idle. That's the tail of a closed-loop load, where the lighter shards finished their work first.
  - A standing imbalance, emerging skew and a table's first load all leave the mean steady or rising, so they count as D214 has it.
  - If the others' load stays down, the slow average catches up within a few seconds and the skew counts again.
- **A slow path acts on the shards' shares of the work.**
  - Each shard publishes a slow moving average of its writes per interval (newest weighted 0.01, about 10 s, longer than a closed-loop load's phases), and keeps one per tablet.
  - A shard whose slow load is above `balance_skew` times the mean of the slow loads, and at least `balance_min_writes`, for 10 passes in a row may make one move or skew split chosen on the slow loads. It then waits 100 passes.
  - It acts only while the fast averages also put the shard above D214's stop ratio. Once the fast path has balanced a shard, its slow average still shows the old skew for a while, and acting on that would overshoot.
- **Skew changes claim their targets.**
  - A move or skew split claims every shard it hands load to, with a compare-and-swap in the receiver's `LoadSlot`. The claim holds until the receiver has published 10 more passes (100 for a slow-path change), or as many base intervals have gone by on the clock, whichever comes first. An idle receiver backs off its passes, so the clock bounds a claim whose change was dropped or refused.
  - A claimed shard is no other skew change's target. Shards balancing at once never all shed into the same cold shard.
  - A target must also be below the mean. If none is, nothing is decided that pass.
- **A tablet is cold (for merges and D146's consolidation) only after 100 unwritten passes, or 100 base intervals of clock, and as long on its shard.** Before, 2 unwritten passes were enough, so tablets idle only through a tail were merged or moved away. `EngineOptions::balance_cold_passes` (hidden) shortens it for tests.
- **Not changed:** D214's thresholds, persistence, hysteresis and dwell; how skew splits pick their keys; size splits; packing (D217); the options.

**Why.** D223 put the scaling gate's placement within 1.25/N, but its runs never settled. The inline driver (D204) is closed-loop:
- While all shards are busy they write at the same rate, so skew shows only in each phase's tail.
- There, every still-busy shard read above 1.25 times the falling mean and shed tablets, every phase.
- Merges and consolidation also picked up the tablets idle in the tail.
- On the AX102 at 16 shards, main made 48–63 tablet changes in the measured phase, with efficiency 0.28–0.37.

**Measured** (AX102, 2026-10-12; `scaling --scale full --ops 2M×N --min-secs 8`):

| Run | Efficiency | Busiest share | × ideal | ≤ 1.25/N | Splits / moves while measuring |
|---|--:|--:|--:|---|--:|
| 8 shards, main | 0.55 | 17.8% | 1.42 | no | 4 / 12 |
| 8 shards, falling mean only | 0.79 | 18.6% | 1.49 | no | 0 / 0 |
| 8 shards, + slow path, claims, cold | 0.84 | 15.0% | 1.20 | yes | 1 / 0 |
| 16 shards, main | 0.33 | 7.6% | 1.22 | yes | 13 / 50 |
| 16 shards, falling mean only (2 runs) | 0.45, 0.42 | 11.2%, 13.5% | 1.80, 2.17 | no | 0 / 0 |
| 16 shards, + slow path, claims, cold (2 runs) | 0.48, 0.45 | 9.0%, 8.0% | 1.45, 1.29 | no | 0 / 1, 1 / 7 |

- **The falling-mean rule alone** removes the churn but freezes placement where the first split left it. Under a closed loop, real imbalance is visible only in the tails.
- **The slow path** corrects placement without the churn. At 8 shards the run passes both halves of the gate. At 16 it stalls near 1.3–1.5× ideal.
- **Tried for 16 and not adopted:**
  - Skew split keys cut on pooled, write-weighted samples: three runs at 1.31–1.46×, the same as without them.
  - A 30-pass slow dwell: 1.43× and 1.51×.
  - The cause is followed up separately.

**Tests:**
- D214's two tests pass unchanged.
- `a_closed_loop_load_settles_instead_of_churning_every_tail`:
  - The setup is D204's shape. Rows are assigned to their owning shard at phase start, each shard writes at the same rate, and a shard idles once it's done.
  - It must stop changing tablets and end with no shard over 1.25 times the mean.
  - It fails without each of the four parts: without the falling-mean rule (4–10 changes every phase), without the slow path (no change, imbalance kept), with the 2-pass cold criterion (consolidation churn), and without claims (herd moves).
- `a_standing_imbalance_still_moves_a_tablet`: a shard at 2.3 times the mean from the start moves within D214's persistence.
- `skewed_shards_never_shed_into_the_same_cold_shard_at_once` and `skewed_shards_wait_when_every_cold_shard_is_claimed`.
- Loom: two skew changes never both claim one shard.

<a id="d225"></a>
## D225 — A participant's PREPARE may be checkpointed once its commit is settled, not once the coordinator checkpointed the COMMIT (coordinator decision, 2026-10-12; engine, #585; amends D116)

*Amended by D266 (#724): a PREPARE is checkpointed once its holders' flushed-through seqnos pass the commit, with no `CommitSettled` message; the uncoupling of the stream checkpoints this decided stands.*

**Decided:**
- **"Settled"** means the coordinator has counted every participant's `ShareFlushed`, its own share included: every share of the commit is in SSTs, D24's condition for the COMMIT record. At that point it tells the other participants (`CommitSettled`, formerly `CommitCheckpointed`), and each may checkpoint past its PREPARE.
- **Before,** D116 kept a participant's PREPARE until the coordinator's checkpoint passed the COMMIT. The checkpoint-time notice and the `passed_commits` queue are gone.
- **A coordinator counts its own share directly,** not as a message sent to itself.

**Why.**
- **A checkpoint is a stream prefix,** so D116's rule made one stream's checkpoint wait on another's. Two cross-shard commits in flight together whose coordinators take part in each other log each other's PREPARE before their own COMMIT. For example, shard 0 logs PREPARE 715 (coordinated by 2) before COMMIT 719, and shard 2 logs PREPARE 719 (coordinated by 0) before COMMIT 715. Neither checkpoint can then pass. Close waits for empty logs and never returned, and live, the WAL stopped being trimmed past those records (#585, found by the #527 gate-step work, 0.2.1 included).
- **The self-sent share report** re-entered the close once per share, and a close with thousands of them overflowed the shard's stack.

**Why it is safe.** A replay that finds a COMMIT whose participant trimmed its PREPARE treats the commit as incomplete (D116's all-or-nothing replay) and applies none of it. Once the commit is settled, every share is already in SSTs, so nothing is lost and nothing is applied twice.
- `model_check` has a case for it (`settled_commits_trimmed_by_participants_survive_crashes`: 16 cross-shard commits in flight, frequent flushes, crashes between and inside commits, at 2–4 shards).
- The same case runs a second loop with tablets splitting, merging and moving (`tablet_ops_ppm` 20 000, the fast balancer), where a moved slot or a retired tablet reads as flushed through the published catalog.
- Telling participants before the shares are settled fails that case with `LostAckedCommit`. A tablet change that commits before the moving tablet's frozen memtables are flushed (the `frozen.is_empty()` wait in `progress_op` dropped) fails its tablet loop.
- `engine/tests/it/close_crossed.rs` closes after concurrent cross-shard commits on real files, under a watchdog.

*Amended by [D254](#d254): the reports and settlements go as `SharesFlushed { seqnos }` and `CommitsSettled { seqnos }`, one message per peer per pass, with the same rules.*

<a id="d226"></a>
## D226 — The durable group-commit p99 is judged under full load: 16 shards, 16 commits in flight, the D223 driver; 4 and 8 in flight are reported beside it (owner decision, 2026-10-12; bench, engine, #406; amends D213)

**Decided:**
- **The judged row stays as D213 defines it:** p99 < 200 µs on the bench side (from the driver's submit to the driver seeing the commit done), at N shards = physical cores (D220; 16 on the AX102), with 16 commits in flight per shard, measured by the D223 driver. The engine has to meet it. A lower in-flight count does not count as meeting it.
- **The trade-off is reported beside it:** the same D213 run at 4 and 8 commits in flight per shard (`phdb-bench --in-flight N`; `latency-group-commit-inflight-{4,8}.json`), reported, not judged.

**Why.** D223's driver changed what the row measures. All shards now start together at a barrier, and the clock starts there, instead of shards starting staggered as their rows were picked and the clock counting the picks.
- On the AX102 the same engine measured 4.7–4.9M cells/s with p99 207–210 µs on the old driver, and 7.3–7.4M cells/s with p99 327–331 µs on the new one. Its engine-side p99 was 131 µs on both.
- The difference is concurrency the old driver never produced, not a regression.
- The owner kept the target at full load rather than moving it to a lighter one.

**The trade-off, measured** (AX102, 16 shards, uring, 2M commits, two runs each, 2026-10-12, before the work below):

| in flight per shard | cells/s | vs 16 | p50 µs | p99 µs | p99.9 µs | engine p99 µs |
|---|---|---|---|---|---|---|
| 4 | 3.29–3.34M | −56% | 66–67 | 158–161 | 675–696 | 65 |
| 8 | 5.17–5.25M | −30% | 80 | 164–168 | 745 | 98 |
| 16 (judged) | 7.38–7.55M | — | 107–108 | 307–323 | 761–790 | 131 |

- Every level clears the throughput half (> 1M cells/s) by 3× or more.
- The p99 half holds at 8 or fewer in flight: halving 16 → 8 gives up 30% of the throughput for a p99 of about 165 µs, and 4 gains almost nothing more.
- The p99.9 hardly moves with the in-flight count: it comes from syncs and flush and compaction steps, not from queueing.

**Work toward the judged row.** The first finding is a lost wake in `ShardDriver::wait` (#567). A commit that resolves during the driver's own `run_once` wakes the driver by setting the same flag the scheduler's `collect_woken` then clears, so the driver's next `wait` sleeps until the next I/O completion or its timeout. Its fix and the remaining attribution (the global watermark, D19; the group-sync wait, D207) are tracked separately and recorded here when they land.

<a id="d227"></a>
## D227 — A commit is visible once applied, not once durable; durable snapshots keep the old view (owner decision, 2026-10-12; engine, shm, docs, #406; amends D19)

**Decided:**
- **Visibility.** A shard publishes a group's seqnos once the group's WAL records are handed to the OS (`write()`) and the group is applied to the memtables, without waiting for the group's sync. The snapshot watermark is, per shard, the minimum of:
  - the cross-shard seqnos it coordinates that are not yet applied everywhere (`held`, unchanged);
  - its reserved but not yet applied seqnos;
  - any group with a record under a held segment header (D200), until a sync resolves it.
- **Acknowledgement is unchanged.** A commit returns only once it is durable at its level and visible (D19), so read-your-writes holds after the call returns.
- **Cross-shard commits are unchanged.** One becomes visible only after its COMMIT meets the requested level and every participant has applied it.
- **`Buffered` and `None`** become visible at apply, like every level (they already did).
- **Durable snapshots** (ICR 0037): `durable_snapshot()` (engine, `Pigeonhole` and reader handles) sees a commit only once it is durable at its level on its shard; `backup_durable` backs up from one.
  - Backed by a second published watermark per shard: `durable` at offset 8 of each shard's watermark line, shared-memory layout version 2 (FORMAT §11.2–11.3).
  - It keeps D19's strict view for readers that need it.
- **A memtable freezes only once everything in it is durable** (D117's rule, at the durable seqno instead of the visible one). A deferred freeze waits in a registry of its own, `Shared::durable_waiters`, woken against the durable seqno.
  - Why: GC at flush keeps the newest version at each read point (live snapshots and "latest"). A memtable frozen at the visible seqno could hold versions above the durable seqno, and its flush would collapse one that a later durable snapshot reads (found by the new `durable_freeze` test's mutation check: the durable read came back empty).
  - Frozen at the durable seqno, every entry a flush writes is at or below a durable seqno at or below any later durable snapshot. Compaction inputs inherit that bound.
  - Cost: a freeze waits for the syncs in flight, D19's timing for freezes.
- **A reader process's durable snapshot** pins its slot with a durable seqno, or lowers an existing pin to it while keeping the pinned view.
- **Durable means durable at the commit's own level.** Of what a durable snapshot reads, `GroupSync` and `Sync` commits survive a power loss, `Buffered` ones a process crash, `None` ones nothing.
- **A failed fsync is never durable.** The shard keeps the failed group's lowest seqno as a floor under its durable watermark for good. Every shard's freezes would then stall behind it, so the failure also counts as the shard's death (`shard_died`): the close gives up flushing and is unclean, and the next open replays only what reached the disk (D85's note).
- **Replay after a process crash:** recovered records may sit in the page cache only. Open syncs each recovered stream (the new segment's `sync_all`, `Recovery::into_stream`) before any watermark is published, so they're durable before a durable snapshot can read them. `durable_snapshot.rs` checks this with a power loss after the reopen.
- **After a shard's death, new commits are refused** (owner decision on ctr274's point 5, option (b)). This covers a panic, a dropped application-owned shard, a failed fsync and a failed cross-shard apply. `Inner::submit`, `check_and_mutate` and `commit_local` check `shard_died` and return `Closed`: nothing is written, so not committed. Reads keep working.
  - Why: fail fast beats a 30 s `Busy` stall once memtables can no longer freeze behind a stuck durable watermark, and a commit that could never become visible here.
  - Checked by `blocking_waits`: a dead coordinator, a poisoned shard's failed sync, and a failed share apply each refuse later commits on every shard. Without the check, all three tests fail.
- **Upgrades:** layout 2 refuses mixed versions, so stop reader processes before upgrading the writer.
- **Cost:** the shard computes both watermarks in one pass and skips the durable store when its value is unchanged.
- **The D226 row** (group commit p99 < 200 µs) is judged on the default, this decision.

**Consequences users must know** (the durability guide's "Visibility and durability" section has the examples):
- **Readers can see data a power loss removes,** at every level. That includes readers in other processes. A process crash alone does not remove it: the records are already in the OS.
- **No global prefix across shards** (D84). After a power loss, a later commit on one shard can survive while an earlier one on another shard, which readers saw (and a later write may have been derived from), is lost. On each shard, what survives is still a prefix of what readers saw.
- **Backups** copy what is visible at their snapshot, so they can hold commits the source then loses. A durable snapshot avoids it.
- **Seqnos and default timestamps** that readers saw can be reissued after a power loss: they are assigned in memory, before the sync. For example, a change consumer that stored "up to seqno 1042" from other clients' commits skips a new commit 1042 after the restart. Seqnos and timestamps of acknowledged commits are durable and never reused.

**Why.** The global watermark (D19) made every commit wait for every other shard's in-flight sync. On the reference machine at 16 shards × 16 commits in flight (D226), 56% of commits waited for it, with a p99 of about 200 µs of the bench's ~245 µs p99. RocksDB with `sync=false` and SQLite with `synchronous=NORMAL` expose unsynced commits to readers the same way. Pigeonhole keeps the stronger guarantee for the committer: a `GroupSync` commit has returned only once durable. The owner accepted the cross-shard anomaly at the default level and added the durable-snapshot opt-in for readers that need the old view. The design is `.coord/design-a1-visibility-at-apply.md`. The audit of what relied on "visible implies durable" is `.coord/audit-a1-visible-durable.md`.

**What still holds it up:** the flush's sync barrier (D115). It is now what keeps a flush from persisting a record into an SST ahead of its own stream's sync. Freezing (D117), the flush and compaction guards (D191, D192), checkpoints (D24, D116, D225) and the row cache (D201) rely only on "visible means applied", which still holds.

**A close with a dead shard** (found by this decision's tests, whose visibility pin is a cross-shard commit). A shard that dies (a panic, or an application-owned shard dropped mid-close) used to leave the close waiting for ever on a cross-shard commit's other side. Now:
- **No waiting on the dead side:** the close is unclean and stops waiting for undecided shares and for coordinated commits' answers. Their records stay in the WAL, and the next open decides each share by its COMMIT (D83, D116).
- **Undecided commits abort:** a coordinated commit still undecided is decided abort, and a late `Prepared` finds it failed. Its caller gets `Closed`, which then always means *not committed*.
- **Decided commits keep their reply.** One already decided resolves as usual when every participant applied it.
- **Late decisions apply nothing.** A decision reaching a participant after its close gave up is answered as *not applied*. The same holds for a participant whose apply failed.
- **No half-visible commit.** A commit decision with any share not applied keeps its seqno held at the coordinator, never published. No reader in this process sees one share without the others.
- **A failed share apply counts as a shard's death.** Outside a close, a held-for-good seqno would stall every later commit's visibility wait and the close's deferred freezes. So the coordinator calls `shard_died()`: waiters get `OutcomeUnknown`, the close gives up flushing and is unclean, and the next open decides the commit. A poisoned shard already means the database needs reopening.
- **Outcome unknown (ICR 0038, owner decision 2026-10-12).** `Closed` always means *not committed*. Where the outcome is the WAL's, decided at the next open, a commit fails with the new `Error::OutcomeUnknown` (`ErrorCode::OutcomeUnknown` = 28):
  - a cross-shard commit whose coordinator died, or one decided to commit that a participant did not apply or never answered;
  - a commit in a group whose sync had not resolved when its shard stopped;
  - a commit acknowledged by its shard whose wait for visibility ended because the close finished or a shard died.
  - A shard that stops answers each such commit before it reports (`answer_unsettled`). A commit dropped before it was written still reads as `Closed`.
  - Both error enums are `#[non_exhaustive]`, so the new variant is a minor (semver-compatible) change.

**Checked by:**
- `model_check`'s new case `reads_beside_in_flight_commits_and_crashes_inside_them_keep_every_invariant`:
  - deferred I/O, 3 shards;
  - reads of in-flight commits' own cells, which must show each commit whole or not at all;
  - power losses inside commits at 12%;
  - a process crash after some reads that saw a commit, which recovery must keep.
  - It fails if the watermark ignores held cross-shard seqnos.
- `held_header_visibility.rs`: a commit written under a held segment header is not visible until the header is written. It fails if such groups count as visible: a read, then a process crash, loses the commit.
- `blocking_waits.rs`, closes with a dead shard:
  - **Dead coordinator:** the visibility wait ends `OutcomeUnknown`.
  - **Dead participant:** the decided commit ends `OutcomeUnknown`.
  - **Late decision at a participant that reported:** never applied (a debug assertion), never half visible to a read, `OutcomeUnknown`, present after reopen.
  - **Late `Prepared` at a coordinator whose close gave up:** aborted, `Closed`, absent after reopen.
  - **A failed share apply:** `OutcomeUnknown` for the commit and for a later commit on a healthy shard (a watchdog catches the stall), nothing visible, and an unclean close.
- The checker now applies acknowledged commits to its model in seqno order. A commit is acknowledged at its own durability, so a later seqno's shard may acknowledge first.

<a id="d229"></a>
## D229 — `wal_pin_bytes` stays at twice the memtable budget (owner decision, 2026-10-12; engine, bench, #527)

**Decided:** the default WAL pin bound (D155, D206) stays at 2× `memtable_budget`: `wal_pin_bytes` 0 means that, as before. 4× is not adopted. No code changes.

**Measured** (the 2026-10-12 gate window on the AX102, `wal-pin` step: #175's mixed-temperature commits, 4 shards, 64 MiB budget, 4M commits, then a reopen after an exit without close; medians over 2 rounds; `crates/bench/baselines/phase3-gate/results/2026-10-12/wal-pin.jsonl`):

| `wal_pin_bytes` | commits/s | unpin passes | small flushes | all flushes | WAL files at most | reopen (replay) | first read |
|---|--:|--:|--:|--:|--:|--:|--:|
| 2× budget | 416,600 | 188 | 320 | 225 | 1,152 MiB | 460 ms | 1,535 µs |
| 4× budget | 391,598 | 0 | 0 | 210 | 1,344 MiB | 573 ms | 1,304 µs |

**Why:**
- At 2×, the unpin passes and their small flushes cost no throughput. Commits/s was about 6% higher than at 4× in both rounds (408K and 425K against 383K and 400K). The passes run in slices (D206).
- 2× keeps the WAL about 190 MiB smaller and the replay after a crash about 20% shorter (460 against 573 ms).
- 4×'s gain is fewer small flushes (0 against 320; total flushes 210 against 225). That's write amplification compaction absorbs: compactions were 157–159 against 159–171.
- The first read after reopen differed by a fraction of a millisecond either way.

<a id="d230"></a>
## D230 — The memtable lookup target (≤ 300 ns) is judged at 2^18 entries, the largest one memtable reaches under the defaults with small cells; 1M is reported (owner decision, 2026-10-12; bench, memtable, #17, #406)

**Decided:**
- **The judged row.** The memtable point lookup (≤ 300 ns, #17, the spec's "typically under 300 ns") is judged at **262,144 entries (2^18)**: criterion `seek/262k entries/hit (get)`, pinned to one core, in the gate's `memtable-lookup` step.
- **Reported, not judged:** 1M entries (the old judged size) and 10k entries (cache-resident), in the same step.
- **The skiplist search is unchanged.** Software prefetch of the next level's first node during the search was measured and not adopted (below).
- [D239](#d239) accepts 337 ns at 2^18 entries: the gate's verdict there is "accepted (D239)", not FAIL.

**Why 2^18: the arithmetic from the code.**
- **When a memtable freezes.** A memtable belongs to one (tablet, family). It freezes once its arena allocation reaches `memtable_freeze_bytes`, a quarter of `memtable_budget` by default: 64 MiB → **16 MiB** (`EngineOptions`, `pigeonhole::Options`; the engine's `freeze`, which compares `allocated_bytes` with the threshold).
  - An insert that crosses the threshold freezes the memtable at the next freeze check, so the memtable holds at most about 16 MiB of nodes.
  - (D117 may defer a freeze until every seqno it holds is visible; D227 makes that wait short.)
- **One entry's node:** a 12-byte header (key length, value length, height), then a tower of 4-byte links, then the internal key, then the stored value. The total is rounded up to 4 bytes (memtable `insert`).
  - The height is geometric with ratio 1/4, so the tower averages 4/3 links: 5.33 bytes.
  - The stored value is a 1-byte tag plus the value.
- **The internal key:** the escaped row + 2-byte terminator + the escaped qualifier + 2-byte terminator + a 17-byte suffix (timestamp, seqno, kind; FORMAT §2).

| cell | internal key | node, average | entries in 16 MiB |
|---|--:|--:|--:|
| YCSB shape: 24-byte row (`user` + 20 digits), 6-byte qualifier, 100-byte value | 51 B | 12 + 5.33 + 51 + 101 ≈ 169 B | ~99K |
| the same with a 16-byte value (D205's small cell) | 51 B | 12 + 5.33 + 51 + 17 ≈ 85 B | ~197K |
| **8-byte row, 1-byte qualifier, 16-byte value** | **30 B** | **12 + 5.33 + 30 + 17 ≈ 64 B** | **~262K = 2^18** |
| empty row and qualifier, 1-byte value (degenerate) | 21 B | 12 + 5.33 + 21 + 2 ≈ 40 B | ~420K |

2^18 covers every cell with an internal key of at least 30 bytes and a value of at least 16 bytes: both bench shapes, and small cells with short keys. Only degenerate cells (empty or near-empty keys and values) fill a memtable with more entries. A larger `memtable_budget` (or `memtable_freeze_bytes`) raises all of these in proportion; the judged size follows the defaults.

**The prefetch, measured** (the AX102, 2026-10-12, criterion pinned; off → prefetch of `cur.tower[level-1]`'s node at every level ≥ 1):

| | 1M hit | 10k hit | 10k miss |
|---|--:|--:|--:|
| CPU 10, random rows | 447 → 434 ns (−2.9%) | 121 → 126 (+3.6%) | 101 → 106 (+5.4%) |
| CPU 10, shared-prefix rows | 446 → 430 (−3.5%) | 122 → 130 (+6.0%) | 100 → 107 (+7.2%) |
| CPU 2 (V-cache), random | 479 → 464 (−3.2%) | 129 → 136 (+6.1%) | 106 → 116 (+9.5%) |
| CPU 2, shared-prefix | 477 → 462 (−3.1%) | 131 → 133 (+1.7%) | 106 → 110 (+3.5%) |

- About 3% at 1M, against a 2–9% loss whenever the memtable is cache-resident. An Apple M5 had shown −4 to −10% at 1M without the 10k cost; the reference machine decides.
- blob33's prefix-beside-link layout was rejected earlier (+13–31% at 10k and with shared prefixes; #17).

**Reported beside the judged row:** 1M entries, 446–479 ns on the AX102 (2026-10-12), memory-latency bound (~40 dependent node reads over ~70 MB). The judged 2^18 row is first measured in the next gate window.

<a id="d231"></a>
## D231 — The scaling gate is split: engine scaling on a pre-split table with the balancer off, and balancer placement judged by its own open-loop check (owner decision, 2026-10-13; bench, #406; amends D204, D223)

**Decided:**
- **Engine scaling (≥ 0.8 × N)** is judged on a table split up front with the balancer off, as D213 does for group commit, so it measures per-shard throughput only.
  - `phdb-bench scaling` cuts the measured writes, each row weighing its writes, into one contiguous piece per shard with the heaviest piece as light as possible. A row heavier than a fair share (the skewed workload's hottest takes 6.5%) sits alone, cut just before and just after it, and the other cuts go by write weight over the rest. Cutting at the plain write quantiles gave the hot row's piece a normal slice too: 10.3% of the writes at 16 shards, which capped efficiency at about 0.61 (perf2's box run).
  - The run fails if the split did not leave one tablet per shard.
  - The verdict is efficiency alone. The busiest share is reported.
  - [D238](#d238) judges it for N up to one chiplet's physical cores and reports larger N.
- **Balancer placement** is judged by `phdb-bench placement`:
  - Engine-owned shards, tablet changes on, packing off. Packing keeps a light load on few shards on purpose, and is not what this judges.
  - The skewed-multi-shard writes are offered **open-loop** at a fixed rate (default 30,000 writes/s per shard, above the balancer's per-pass minimum for an average shard). Clients behind their schedule catch up instead of slowing the offer.
  - The table starts as one tablet. Once every shard owns a tablet and nothing has split, merged or moved for 12 s (longer than the slow skew path's dwell, D224), a 10 s window is measured.
  - **It passes when:**
    - the table settled within 60 s;
    - nothing split, merged or moved in the window;
    - the busiest shard took at most 1.25/N of the window's writes (D223's bound);
    - the store completed at least 95% of the offered rate.
- **The gate window** runs `placement` at 4, 8 and 16 shards after `scaling`, and `report.py` reports the two as separate rows.

**Why.** D223 put a placement bound on the scaling gate, and D224 then made the balancer settle under its driver. But the driver is closed-loop: each shard thread commits only the rows it owns, with commits in flight.
- **What the balancer sees there:** while every shard is busy, their write rates are equal whatever their share of the work. Skew shows only in each phase's tail, and there a still-busy shard runs faster once others stop competing (on the AX102 its rate rose to 1.9× the mean while the mean held).
- **The result:** placement under that driver varied between runs about as much as any balancer change moved it. At 16 shards main measured 1.22× and 1.34×, and two D228 variants 1.25–1.44×. The gate re-run on main measured 1.28×/1.36×/1.28× at 4/8/16.
- **The fix:** an engine-scaling result should not depend on that, and the balancer's placement is better judged under a load where a shard's rate is its share.

**Not changed:** the 0.8 efficiency target, the single-shard p99 half (`phdb-bench compare`), D204's driver otherwise, D213's group-commit shape, and the 1.25/N bound (now on the placement check).

<a id="d233"></a>
## D233 — The bench settles every engine after the load before it warms up and measures (owner decision, 2026-10-13; bench, #406 reproducibility)

**Decided:** between the load and the warmup, `run_detailed` (every workload except the inline drivers) runs a settle step for every engine alike:
- The engine flushes its write buffer: Pigeonhole `flush()`, RocksDB `flush` of both column families, fjall `rotate_memtable_and_wait`, SQLite `wal_checkpoint(TRUNCATE)`.
- Then the bench polls the engine's background work every 20 ms until it has been quiet for 1 s, at most 60 s. Past the bound it warns, and the record says `settled: false`.
  - Quiet for Pigeonhole: flushes plus compactions unchanged, and the shard threads' work time rising by under 5 ms per poll.
  - Quiet for RocksDB: no flush or compaction running or pending, and the SST bytes unchanged.
  - Quiet for fjall: no outstanding flush and the table count unchanged.
- It's a bench-side poll of metrics the engines already expose (option (a)). A public "wait until background work is idle" API is #616 (Phase 4).

Each record carries `detail.settle` (milliseconds, settled, the work done while settling) and, for Pigeonhole, `detail.background_work`: the flushes plus compactions completed in the measured phase. `compare` notes every matched pair whose measured phases did different background work (one some and the other none, or more than twice as much). The note is reported, not judged.

**Why:** on the 2026-10-12 gate, ycsb-b on Pigeonhole measured 224.5K and 280.6K ops/s in two identical runs (+25%, beyond the ±20% tolerance). p50 and p99 were the same (1.06/1.05 µs, 13.9/13.4 µs), but the slower run's measured phase held 7 flushes, 7 compactions, 365 write stalls (128 ms) and a 182 ms operation, and the faster one none. The load (1M rows, ~15 s) went straight into a 0.2 s warmup and a 3.5 s measured phase, so how much of its background tail landed in the window was timing luck. Four repeats on the AX102 (2026-10-13) measured 270K–292K: the two slower ones each had a flush and a compaction in the measured phase, the faster two none.

<a id="d234"></a>
## D234 — The L0 write stall starts at twice `l0_trigger` (8 L0 files at the defaults), not at the trigger itself (owner decision, 2026-10-13; compaction, engine, #406; amends D119, D166)

**Decided:** `CompactionPicker::stall_score` is L0 depth over 2 × `l0_trigger`, for every compaction style (FIFO's window too). The token bucket (D119) is unchanged: it engages at a score of 1, now 8 L0 files at the default trigger of 4, and its rate still falls as the score rises (4,000 groups/s ÷ score). There is still no hard stop (spec: "a token bucket rather than hard stops"). The factor is relative, so a family with its own `l0_trigger` keeps the same relation between when compaction starts and when writers slow down.

**Why:** at the trigger, writers were paced whenever a compaction was merely running.
- On the AX102 (2026-10-13, scratch build with the start as a knob), a single shard spent 26% of its thread stalled on the bucket. L0 never went past 4 files: the compaction already running at 4 cleared it.
- With the start at 8 or 12 it spent none, and L0 still stayed at 4 files or fewer: 54% of the time at 4, 0% deeper. So reads saw no deeper L0.

| Stall starts at | 1-shard inline writes | 4-shard inline writes | 1 shard: stalled / compaction share of its thread | sparse-wide ops/s, p99 | ycsb-a ops/s, p99 | ycsb-b ops/s, p99 | L0 SSTs probed per read (sparse-wide / ycsb-a / ycsb-b) |
|---|--:|--:|---|---|---|---|---|
| 4 (D119) | 407K, 407K | 1.69M, 1.67M | 26% / 35% | 28K, 416–422 µs | 159–196K, 14.2–15.6 µs | 263–275K, 14.0–14.1 µs | 0.05–0.08 / 0.14–0.29 / 0.14–0.18 |
| **8 (adopted)** | **433K, 432K** | 1.69M, 1.71M | **0%** / 37% | 28K, 422–440 µs | 166–185K, 14.7–16.1 µs | 266–276K, 13.9–14.1 µs | 0.07–0.15 / 0.28–0.35 / 0.13–0.15 |
| 12 | 430K, 430K | 1.71M, 1.69M | 0% / 37% | 28–29K, 416–426 µs | 177–193K, 14.6–15.2 µs | 262–284K, 13.6–14.3 µs | 0.03–0.07 / 0.23–0.25 / 0.16–0.18 |

- **Runs:** two per arm, order rotated. Pigeonhole only, `--scale full`, uring. The read workloads ran before D233's settle step, so ycsb-a's run-to-run spread is wide. Read p99 and L0 probes per read stay within that spread at every start.
- **Why 8 over 12:** 12 bought nothing over 8 here, and 8 still paces writers well before a backlog can build.
- **What it costs:** the single-shard baseline rises ~6%, which lowers the scaling gate's efficiency at a given N by about as much where per-shard rates are unchanged.

<a id="d235"></a>
## D235 — Engine-owned shard threads are pinned by default, safely; the gate's inline drivers pin theirs, with unpinned reported beside them (owner decision, 2026-10-13; io, runtime, engine, pigeonhole, bench, #406; amends D158)

**Decided:**
1. **The gate pins.** The scaling and group-commit inline drivers pin their shard threads in D220's order (one per physical core first), and that run is judged. The same runs unpinned are reported beside them, not judged.
2. **The engine pins by default.** `pin_threads` defaults to true in `EngineOptions` and `pigeonhole::Options` (engine-owned mode; application-owned shards run on the application's threads, which it places).

**How pinning stays safe** (D158's three failure cases, and the rest):
- **Only inside the affinity set.** At open, `pigeonhole_io::sys::pin_plan` takes the opening thread's affinity set (taskset, cpusets, containers) in D220 order and gives each shard and compaction thread a distinct CPU from it. Threads are never pinned outside it, and never two on one CPU.
- **It runs unpinned instead when:**
  - the platform has no hard affinity: macOS's affinity tags are hints, so they aren't set;
  - a CPU quota (a cgroup `cpu.max`, seen by `available_parallelism`) is narrower than the affinity set: D158's quota-limited containers, which would all pin to the host's first CPUs;
  - fewer free CPUs than threads: D158's opener pinned to a few CPUs.
    - [D252](#d252): when the shards fit but the compaction threads don't, the shards are pinned and only the compaction threads run unpinned.
- **Several databases in one process:** a process-wide registry of claimed CPUs makes each plan skip CPUs another live runtime holds, so the second database pins elsewhere or runs unpinned (D158's first case). Claims are released when the runtime's threads are joined.
- **Never fails an open.** A pin the OS refuses leaves that thread unpinned. `Runtime::start` returned `Spawn` on a pin error before.
  - `Runtime::pinning` and `Metrics::{pinned_threads, unpinned}` report threads, pinned, and why not.
- **Several processes on one host** can't see each other's pins and would pin onto the same CPUs. That's documented on `pin_threads`, in the guide and the agent reference: give each process its own CPUs (an affinity mask or cpuset) or `pin_threads(false)`. No option names cores; the affinity mask chooses them.
- **Windows** pins within the process affinity mask (one processor group) with `SetThreadAffinityMask`, as before.

**Why:** on the AX102 (perf2, 2026-10-13), the shard threads' placement moved throughput more than most engine changes:
- 8 shards pinned on one CCD: 3.24M commits/s. Unpinned under `taskset` on two CCDs: 2.36–2.42M; pinned there: 2.63–2.67M.
- 16 shards: pinned 4.16M, unpinned 4.06M.

A thread-per-core application pins its shard threads, so the gate measures that, and the engine's own threads do it by default.

<a id="d228"></a>
## D228 — The balancer's fast skew path acts only while slow loads agree (considered, not adopted; blob33, #582 follow-up; would have amended D224)

**Proposed:** D224's fast skew path would act only while the slow (~10 s) loads agree, and the bench's settle would follow the slowest dwell (`SPREAD_CAP` 60 s).

**Not adopted:** D231 split the scaling gate. Balancer placement is judged by an open-loop check, which already passes, and closed-loop tails are no longer judged. Nothing measured needed the change.

<a id="d232"></a>
## D232 — An async-admission fast path per shard, with no engine-wide counter (considered, not adopted; perf2, #615; would have amended D210's wording)

**Proposed:** async admission charged on a per-shard counter on its own cache line, with no engine-wide total and no per-commit `Arc` clone. D210's semantics would be unchanged.

**Not adopted:** #615 measured no gain on the AX102 and was closed. D236 (#626) takes the commit-path part of the idea further: a per-shard submission handle, and admission charged on the target shard once the commit is routed.

<a id="d236"></a>
## D236 — A commit writes no engine-wide memory on its way: the async fast path charges the shard the commit is routed to, and a pending commit holds its shard's handle on the shared state (coordinator, 2026-10-13; engine, #406 scaling; amends D210)

**Decided:**
- **Admission (amends D210's fast path).**
  - `submit_async` routes the batch once (`Inner::prepare`), then charges the shard the request goes to (its only shard, or a cross-shard commit's coordinator) with one compare-and-add on that shard's own count, and sends it.
  - Without room, the prepared request waits in that shard's queue and is sent once admitted. A request sent later than it was routed is still correct: a shard that handed a tablet away re-routes commits routed with an older map.
  - D210's engine-wide count is gone. Each shard's count, waiter count and queue sit in their own 128-byte-aligned allocation, and a charge returns to its shard alone.
  - The bound, arrival order, blocking commits and the drop semantics are unchanged.
- **The pending commit's handle.** `Submission` and `PendingCheck` hold an `Arc<ShardRef>` for their target shard (one per shard, made at open, wrapping the engine's `Arc<Shared>`), not an `Arc<Shared>` clone each. Commits to different shards no longer share a reference count.

**Why:** both were cache lines every commit on every shard wrote: a CAS and a `fetch_sub` on the admission count, and an increment and decrement of `Shared`'s reference count. Across the AX102's two CCDs those lines bounce.
- A removal A/B on scratch builds, 8 shards pinned, isolated them (two rounds):
  - main: one CCD 3.23–3.24M commits/s, split 4+4 2.70–2.73M (−16%);
  - without the refcount: split 2.80–2.83M;
  - without both: split 2.95–2.99M (−9%).
- An earlier attempt at the admission part alone (#615) routed every commit twice. It measured −3.4% at 8 shards and was closed; this design routes once.

**Measured** (AX102, 2026-10-13, scaling pre-split, `--scale full --min-secs 8`, two rounds alternated):

| | main | D236 |
|---|--:|--:|
| 8 shards, one CCD, pinned | 3.31M, 3.24M | 3.34M, 3.24M |
| 8 shards, split 4+4, pinned | 2.71M, 2.74M | **2.92M, 2.92M (+7%)** |
| 16 shards, pinned | 4.20M, 4.20M | **4.69M, 4.68M (+11.6%)** |
| 16 shards, unpinned | 4.15M, 4.03M | 4.37M, 4.43M (+7%) |

<a id="d237"></a>
## D237 — An application-owned shard's turn ends early when it woke a future the driving thread awaits, before its background slices, at most 8 turns in a row (owner decision, 2026-10-13; runtime, #406 group commit)

**Decided:**
- **The early end.** `ShardDriver::run_once` (`EngineShard::run_once`, `Shard::run_once`) checks once per turn, after the whole message drain and `end_batch`, whether a `ShardDriver::waker()` wake arrived since the last turn. Typically this is a commit the thread submitted that this drain settled. If one did and background tasks are runnable, the turn returns `true` without running its background slices: the caller polls the woken future now instead of at the turn's deadline.
- **The guard.** After 8 such turns in a row (`MAX_TURN_YIELDS`), a turn runs its slices whatever wakes arrived, so flush and compaction get at least one turn in nine.
- **Scope.** Application-owned mode only: only a `waker()` wake sets the flag (`Signal::turn_woken`, separate from the `app_woken` that ends `wait`, so the next `wait` still returns at once, #592). Engine-owned threads never skip. The check is not repeated inside the drain or between slices.
- **Not adopted:** stopping the drain at the first such wake. On the AX102 it split the message batch into smaller groups and cost throughput and the tail (8.35–8.58M vs 9.20–9.50M cells/s at 16 in flight, p99.9 481–602 vs 340–385 µs) without improving settle→seen.
- Shortening the bench driver's 50 µs turn instead was not chosen either: it would change the judged shape.

**Why:** after D227, the judged group-commit row (16 shards × 16 in flight) had a bench p99 of 183–187 µs, under the 200 µs target with little margin. A per-stage profile on the AX102 put about 70 µs of the p99 between a commit settling and its driver seeing it, and about 47 µs between submit and its group starting. Both are the shard's turn, not I/O: a commit settled early in a turn waited behind the turn's background slices until the deadline.

**Measured** (scratch prototype, AX102, 2026-10-13, bench p99, two runs each; 0 write stalls and the same flush and compaction counts in every run):

| group commit, 16 shards | off | early end, at most 8 in a row |
|---|--:|--:|
| 16 in flight | 182–184 µs | 157–167 µs |
| 8 in flight | 137–139 µs | 102–111 µs |

Throughput is unchanged (8.8–9.6M cells/s at 16 in flight).

**Measured on the merged code** (#632 vs main 000d5e5, AX102, 2026-10-13, alternated ×2):
- **16 in flight:** bench p99 151–177 → 132–133 µs. Throughput is unchanged (9.87–10.12 vs 9.90–10.55M cells/s).
- **8 in flight:** bench p99 118 → 91–92 µs.
- **Background work:** 0 write stalls and 80 flushes / 16 compactions in every run of both builds.

<a id="d238"></a>
## D238 — The scaling gate judges ≥ 0.8 × N up to one chiplet's physical cores and reports larger N; efficiency against a fixed single-shard rate is reported beside it (owner decision, 2026-10-13; bench, #154, #406; amends D204, D231)

**Decided:**
- **Engine scaling (≥ 0.8 × N) is judged per chiplet.** It's judged for every N up to the physical cores of one chiplet (CCD), meaning the cores that share one L3 cache. Larger N are reported, not judged.
  - **On the AX102** (Ryzen 9 7950X3D, 2 CCDs × 8 cores), N = 1, 4 and 8 are judged and N = 16 is reported. About 0.70 at 16 is recorded as accepted for two-chiplet parts.
  - A CPU with a single L3 over all its cores is judged up to its core count, as D204 had it.
- **The CCD size comes from the L3 topology.** The setup step (`machine.py`) reads `/sys/devices/system/cpu/cpu*/cache/index3/shared_cpu_list`, counts each L3's physical cores (SMT siblings once), and records them in `machine.json` (`l3_cores`, and `ccd_cores`, the smallest).
  - `report.py` prints the CCD size and splits the scaling target into a judged row and a reported row.
  - Without a recorded size (a `machine.json` from before D238, or no L3 in sysfs) every N is judged.
- **Efficiency against a fixed single-shard rate** is reported beside the judged column, not judged (owner Q4).
  - The judged efficiency divides by the same build's single shard, so a single-shard speed-up (D234's, about 5.5%) lowers it. The fixed column shows engine progress that the ratio hides.
  - The rate is pinned in `report.py`: 417,922 commits/s, `scaling-1.json`'s single-shard rate (pinned, pre-split, inline, 16 in flight). It was recorded on the AX102 on main 9ff02d00 in the pre-gate check of 2026-10-13.

**Why.** Thread-per-core scaling within a chiplet is the design's claim. The cost of crossing chiplets comes from the hardware.
- **The pre-gate check** (AX102, 2026-10-13, main 9ff02d00, pinned) measured 1.08 at N = 4, 0.98 at 8 and 0.63 at 16. At 16 the busiest shard took 7% of the commits and no shard time was stalled, so the loss isn't placement or stalls.
- **D236** (+11.6% at 16 pinned) brought 16 to about 0.70. perf2's per-thread measurement on top of it found the gap per commit at 16 spread over the whole path, with no single hot spot:
  - about 300 ns more waiting for the global visibility watermark (D19);
  - about 320 ns more in the shard's own turn;
  - about 160 ns more submitting and polling.
- **IPC** drops from 1.88 to 1.39 at the same clock: that's coherence and memory latency across the two CCDs.
- **The same shards on one CCD and split over two:** 8 shards pinned on one CCD ran 3.24M commits/s, and split 4 + 4 they ran 2.92M even after D236 (D235, D236).
- **Tried and dropped:** a cached visible seqno, per-shard waiter sections (about 1–2%, within noise), and a memory-copy hot spot that was a sampling artifact.
- **Possible later:** a commit that resolves once its own shard's data is visible, without waiting on every shard's watermark. That changes D19 / D227's semantics, needs its own design, and would also help latency.

**Not changed:** the 0.8 target, the single-shard p99 half (`phdb-bench compare`), the pre-split table and pinned drivers (D231, D235), balancer placement at 4, 8 and 16 (D231's 1.25/N bound, judged at every N), and D213's group-commit shape.

<a id="d239"></a>
## D239 — The memtable lookup is accepted at 337 ns at 2^18 entries; the gate reports it against 300 ns with the verdict "accepted (D239)" (owner decision, 2026-10-13; bench, memtable, #17, #406; amends D230)

**Decided:**
- **#17 is accepted at 337 ns** at 262,144 entries (2^18, D230's judged size). That's criterion `seek/262k entries/hit (get)`, pinned, as measured on the AX102 in the pre-gate check of 2026-10-13 on main 9ff02d00.
- **The verdict.** The gate summary still reports the row against the 300 ns target.
  - At or under 300 ns it passes.
  - Up to 5% above 337 ns (354 ns) it reads **accepted (D239)**, not FAIL.
  - Slower than that is a FAIL: a regression past the accepted value. The criterion estimate on that box varies by well under 1%.
- **#612** (a read-only lookup index built when a memtable freezes) stays the lever, after 1.0.
- **Reported as before:** 1M entries (484 ns) and 10k entries (128 ns).

**Why.** The lookup is bound by memory latency. Each probe follows dependent node reads through the skiplist. D230 measured software prefetch in the search and didn't adopt it (−3% at 1M, +2–9% when cache-resident). Closing the last 37 ns needs a different structure for frozen memtables (#612), and that isn't Phase 3 work. The gate previously measured 481 ns at 1M; D230's 2^18 entries give 337 ns.

<a id="d240"></a>
## D240 — The write-stall timeout is each waiting write's own: a commit, `flush` or `compact` is refused with `Busy` once it has waited that long itself (coordinator, 2026-10-13; engine, cold-get liveness (c); amends D124)

**Decided:**
- **Per waiter.** A commit waiting for arena room is refused with `Busy` once it has itself waited `write_stall_timeout_nanos`, counted from when it first waited.
  - Room freed for the commits ahead of it, and how long the shard has been short of room, don't count against it.
  - The waiting queue keeps submission order, so the oldest waiter is admitted first, and the timeout timer is armed for its deadline.
- **`flush` and `compact` callers** in a starved freeze (D138) wait the same way: from when they asked, or from when the freeze starved if later.
- **Unchanged:**
  - On a frozen clock, every waiter is still refused after `ROOM_FLUSH_ATTEMPTS` failed flushes, or at once when nothing can free room (D126).
  - The stall metrics (count and nanoseconds) still cover the shard's wait, from its first waiter to its last.
  - `Duration::ZERO` still refuses as soon as a wait would begin.
- **A member's clock restarts** when the shard's wait ends (a group needs no room) and it later waits again, behind a conditional commit for example.
- **The stamp** is a `u32` of milliseconds on the shard clock (it wraps after 49 days, far past any timeout).
  - It sits where `Member::attempts` was: D241 left that counter trace-only, so it's gone from every commit request.
  - So a member stays the size it was. A first build with a `u64` stamp grew `Member` from 248 to 256 bytes and put `commit-sixteen` 46 instructions over its callgrind ceiling. Members are moved several times per group.

**Why.** The code read the timeout as "the shard was never fully caught up for 30 s":
- one clock per shard, started by the first waiter, ending only when a group needed no room or no one waited;
- at that deadline every waiter got `Busy`, including one that arrived a moment earlier.

Under a bulk load with many loaders on one shard, each flush frees room for some waiters but never all of them. So after 30 s of continuous pressure, commits were refused although room had been freed many times: the gate's cold-get load failed this way on 2026-10-13. The documented contract already said otherwise:
- D124: "passed without room";
- errors.md: "nothing freed room in time";
- the option: "how long a write … may wait".

So this is a bug fix in the code, not a contract change. The coordinator approved it, and the owner was told as an FYI.

**Tests:**
- A commit that starts waiting 0.6 × the timeout after another isn't refused at the other's deadline, and commits once room frees. It fails on the old reading.
- Two commits that both wait the whole timeout are both refused.
- The same for a later `flush` caller in a starved freeze. It fails on the old reading.

<a id="d241"></a>
## D241 — A cross-shard commit refused with `Moved` or below a timestamp floor gives up only at the write-stall timeout, never after a number of attempts (owner decision, 2026-10-13; engine, tablets, #102; amends D145)

**Decided:**
- **No attempt cap.** A cross-shard commit that a participant refuses because a tablet is being changed (`Moved`) or because its timestamp is below the participant's floor (`BelowFloor`, D11) is retried until it commits, or until `write_stall_timeout_nanos` has passed since it was submitted. Then it fails with `Busy`. D145's cap of 16 refusals (`MOVED_RETRIES`) is gone.
- **What `Busy` means is unchanged:** stalled past the write-stall timeout (D124, D240). No attempt count is kept: D240 removed the trace-only counter, so that `Member` stays the same size.
- **The `Busy` message** no longer blames only flushes and compaction. It names a tablet change too, and the configurable timeout (`Options::write_stall_timeout`, 30 s by default).

**Why.** The 64 GiB cold-get load of the 2026-10-13 gate stayed on one tablet. Once the balancer could split it (the #102 note in D145), the loaders' in-flight batches spanned the new tablets' shards.
- A busy participant keeps giving its own commits wall-clock default timestamps while a PREPARE waits in its queue. So the coordinator's timestamp, chosen above every published floor, is below the floor again when the PREPARE arrives. The retry runs at once and loses the same race.
- Locally (4 GiB, 8 loaders) a commit gave up after 16 refusals within about 10 s, and 17–446 commits per run got `Busy`. With the timeout as the only bound, none did.
- The cost is aborted two-phase rounds (about 1,000–3,000 per 4 GiB load): each a seqno, a PREPARE and an abort. That is bounded by the timeout.
- Making the `BelowFloor` retry win sooner is a separate design question about D11's timestamps, tracked in #637.

**Measured** (macOS, 4 GiB, 8 loaders, with the balancer's re-decision after a compaction):
- the table spread over 7–10 shards instead of 1;
- the tree settled about 20% sooner (58–62 s against 75–77 s, load included);
- no `Busy`.

The AX102 confirms at 64 GiB.

<a id="d242"></a>
## D242 — Every engine warms up on the measured phase's own client threads until the tablet placement settles, and records how long (owner decision, 2026-10-13; bench, #406 reproducibility; amends D233)

**Decided:**
- **The warmup.** After the settle step (D233), `run_detailed` (every workload but the inline drivers) runs the warmup operations on the measured phase's own client threads (four for skewed-multi-shard, sixteen for the 16-client group commit), dealt the same way as the measured ones.
- **Until placement settles.** It repeats those operations until the store's tablet placement has gone 2 s without a split, merge or move (`WARMUP_SETTLED`), at most 30 s (`WARMUP_CAP`, the inline drivers' former `SPREAD_CAP`). Past the cap the run measures anyway, with a warning.
- **Every engine alike.** A store without shards never changes placement, so it warms for 2 s. The warmup's operations are the same for every engine.
- **The record** carries `detail.warmup_secs` and `detail.warmup_settled`. The inline drivers record theirs too: they already warmed until the table spread and stayed unchanged for 2 s, and now share the constants.
- **Unchanged:** the warmup's size (5% of `--ops` per pass by default; `--warmup`), the settle step, and which operations are measured. Repeated passes reuse the same warmup operations, so the measured stream stays the same.
- **Amendment (coordinator, 2026-10-19; D257's acceptance): a pending growth counts as a placement change.** The balancer publishes, beside the active count `k`, the count it is heading for (`Shared::pack_target`: `k` unless a growth is accruing its ten passes, then the count that growth reaches; the bench hook `pack_target()` on the engine and the public store returns both). The warm-up, `run_detailed`'s and the inline drivers', restarts its quiet window on every pass that reads the target above `k`, so it ends only once the growth has decided and its moves have gone 2 s quiet; the 30 s cap stays. Why: perf2's A/B of D257 (no riders r3) came out of the single-threaded load packed on 4 shards; under sixteen clients the growth needs ten light-to-heavy passes (about 1 s) and the first move then waits a dwell, so the first move landed after about 2 s, just as the quiet window closed. The measured phase then held the 4 → 16 regrow: 70 moves, 13 splits, write p99.9 424 µs against 112 on a run that started spread. No quiet-length constant catches that reliably (the packed start varied from 4 to 12 shards run to run); the balancer's own decision does, and adds nothing on the bench side. A pending shrink is not waited for: its last steps are slow (fifty passes) and cost nothing visible at one client, and the quiet rule covers their moves. The engine side, regrowing faster on a jump, is #744 (Phase 4).
- **Second amendment (coordinator, 2026-10-19; from the 0.3.0 gate on 5933e23e): the warm-up does not end while fewer shards hold a tablet than the active count.** `run_detailed`'s warm-up restarts its quiet window on every pass whose shares show fewer shards holding a tablet than `k` (bounded by the number of tablets: fewer tablets than active shards is as spread as it gets); the 30 s cap stays, and a shrink is still not waited for. Why: blob33's packing A/B of D257 on the cross-shard row (6 packing-on reps) ended the warm-up after 2.6–3.1 s in 2 of them, with the first amendment in place: the growth had decided (k = 16, so no target above `k`), but its moves come one per dwell from the shards that hold the tablets, and a gap of more than 2 s between two moves (a move waits for a compaction on its tablet) closed the window with 11 of 16 shards holding tablets. Those measured phases ran 228–236K ops/s with 9–10 moves and 128–151 moved refusals against 399–414K settled. The balancer's own count says where the placement is heading, and the shares say whether it got there.
- **Third amendment (coordinator, 2026-10-27; from perf2's A/B on #983): the warm-up waits for the store's first pack.** While the store is on all `n` shards and reads light enough for one fewer (the shrink condition D217 counts its passes on), the balancer publishes the count that first pack reaches as `pack_target`. The warm-up, `run_detailed`'s and the inline drivers', restarts its quiet window on every pass that reads the target different from `k`, so it ends only once the first pack has decided and its moves have gone quiet. The cap is now 60 s with or without a durability switch (`WARMUP_CAP`, owner, 2026-10-27; it was 30 s without one): a store still undecided at the cap measures anyway, with `warmup_settled: false`. Later shrinks are still not published or waited for. The record gains `detail.warmup_settle_secs`, the seconds into the warm-up of the last placement change or pending reading; the quiet window follows it. Why: in 3 of perf2's 6 runs of skewed-multi-shard at the default level on #983's head, the warm-up ended after 5.9–6.1 s on a store still unpacked (1–2 tablets on each of 16 shards): an unpacked store reads quiet while its first pack accrues its count. The 16 → 5 pack then ran inside the measured phase, with 16–19 moves and a p99 of 121–138 µs against 94–97 on the runs that packed inside the warm-up. This changes the gate's methodology: a run that packs measures its packed placement, and its warm-up can run up to the cap where it used to end after the 2 s quiet window. **The cap (owner, 2026-10-27):** perf287's check of skewed-multi-shard at Buffered on #993 settled at 27.5 s and ended its warm-up at 29.6 s, 0.4 s inside the 30 s cap (the first pack waits for D255's 300-pass window), so the owner raised `WARMUP_CAP` to 60 s, the after-switch cap's value. A run that settles still ends where it settles; only one that never settles pays the longer wait. The gate report lists every run's `warmup_secs`, `warmup_settle_secs` and `warmup_settled`.

**Why:** ctr274's F3 read (2026-10-13) of skewed-multi-shard on Pigeonhole.
- The load runs on one client thread, which keeps every shard lightly busy, so D217 packs the table: in one pass, 13 shards each handed their tablet to shard 0.
- The 4-thread measured phase then started with shard 0 holding 13 tablets. Unpacking sheds one tablet per dwell, about one per second, so a measured phase of about 5 s spent most of its time packed.
- So the phase measured placement converging after the switch from 1 client to 4, not the steady state. On the 2026-10-13 gate, Pigeonhole's skewed-multi-shard fell from 362K/368K to 285K/325K ops/s between the two pairs, with its background work doubled.
- This is a bench change, not an engine one: users' placement is unchanged. Faster unpacking (E-F3b) and making the shards agree on `k` (E-F3c) are separate engine questions.

*History: amended by [D258](#d258), 2026-10-19: the gate window also trims the data file system before every step, so each warm-up and measured phase starts on a drive with no stale mappings.*

<a id="d243"></a>
## D243 — The reproducibility check judges only runs of about 10 s or more; the short runs are lengthened, not dropped (owner decision, 2026-10-13; bench, #406 reproducibility)

**Decided:**
- **What is judged.** `phdb-bench compare` judges a matched pair only when both measured phases ran at least 10 s (`JUDGED_MIN_SECS`), or, for group commit, at least 2M commits (`JUDGED_MIN_COMMITS`, as D219 judges the durable group-commit target).
  - A shorter pair's metrics are still listed, with no tolerance, and the report names it under "Not judged (D243)" with both lengths.
  - D233's background-work note still applies to every pair, judged or not.
- **The short runs are lengthened.** `--min-secs S` now applies to client runs as well as inline ones. A client run whose configured operations measure under S seconds continues with the workload stream's next operations, in passes sized from the rate so far, until S seconds are measured. Each pass's operations are generated before its clock starts.
- **In the gate.** `run-window.sh` runs every `all` (both io_uring runs and pread) with `--min-secs 10`, and the D213 group-commit run inside it with the judged run's 2M commits (`--inline-ops`). The dry run (`--scale small`) uses 1 s.
- The tolerance itself (±20% throughput and p50, ±40% p99) is unchanged. (D259 later added absolute floors for the latencies.)
- **The measured phase starts on a settled store** (amendment of 2026-10-29). D233's settle step (flush, then wait for the background work to stop) runs again after the warmup, so every client run's measured phase starts on an empty write buffer. A flush inside the measured phase then lands at the same operation in both runs of a pair. The JSON records it as `detail.settle_after_warmup`. The inline drivers have no settle step and are unchanged.

**Why:** the 2026-10-13 gate's second pair failed only on short runs:
- the D213 shape inside `all` measured 0.16 s (+53% throughput, −41% p50);
- ycsb-a with one client measured 5.3 s (+29.7%, with 2 flushes and compactions in one measured phase and none in the other);
- the 16-client group commit measured 1.7 s.

At those lengths, one flush or compaction more or less, or a placement change, moves a run by more than the tolerance. That's timing luck, not the engine. In the full-scale `all`, 18 of the 28 runs measured under 10 s, both engines included.

*History: amended by [D258](#d258), 2026-10-19: the gate window trims the data file system before every step, so the reproducibility pair doesn't also differ in how much of the NVMe the drive maps.*

*History: amended by [D259](#d259), 2026-10-19: a judged latency fails only past both its relative tolerance and an absolute floor (p50 3 µs, p99 6 µs at the default tolerance).*

*History: amended 2026-10-29 (owner, via the coordinator; `.coord/d243-misses-2026-10-29.md`): the settle step also runs after the warmup. In both the 10-26 and 10-28 gates, `adjacency/pigeonhole` t=1 missed on p50 in opposite directions. Each run had one flush, and how long the warmup waited for the placement (D242) decided whether it landed in the warmup (p50 about 17 µs) or the measured phase (about 12 µs), 4 runs for 4. Every `all` and `contended` number moves to a new baseline from the first gate after this, so that gate is compared with its own pair, not with 10-26 or 10-28.*

<a id="d244"></a>
## D244 — A participant keeps a cross-shard commit's timestamp in seqno order with the writes it already stamped, with tablet changes on or off (owner decision, 2026-10-13; engine, tablets, #653; amends D142 and D192's note)

**Decided:**
- **(i) Within a group:** every admitted PREPARE raises the shard's timestamp floor to its commit timestamp before the group's singles are stamped. The singles get later seqnos than the PREPARE, whose seqno its coordinator reserved earlier, so none of them lands below its timestamp.
  - A PREPARE that waits for arena room isn't admitted yet and raises nothing.
- **(ii) Across groups:** a participant refuses a PREPARE `(S, T)` with `BelowFloor` (retried at once, until D241's write-stall timeout) in either case:
  - it has already stamped a seqno above `S` with a timestamp below `T`;
  - it has already routed a PREPARE at a seqno below `S` with a timestamp above `T`.
  - Ties are allowed, as in D142. D142's check (`T` below the floor or a received tablet's raise) is unchanged.
- **A refusal raises the participant's floor to the refused `T`** before it is republished (perf287's review). The participant's later singles then stamp above `T`, so the retry's fresh timestamp clears what refused this attempt.
- **A refused or aborted PREPARE's own entry is dropped** (perf287's review). It never lands. Kept, it would refuse PREPAREs out of order with it until the watermark passed it, and their retries could not clear it: no published floor included its timestamp.
- **The history** is `ShardState::stamps`, per shard, kept only with more than one shard:
  - one `(seqno, timestamp)` per group of singles: its first, which is the group's lowest of both;
  - one per PREPARE routed to the shard.
  - Entries at or below the visible watermark are dropped once it holds 32. A PREPARE's seqno stays held by its coordinator until it is applied everywhere, so it is above the watermark, and a dropped entry is always below it.
  - It is shard-local; no shared state changes.
- **With tablet changes off too** (owner decision, 2026-10-13):
  - the coordinator reads every participant's floor, as with tablet changes on;
  - participants run D142's check and (ii), and keep a commit's parts for its retry.
  - So D11 holds for every cross-shard commit. This amends D192's note that a share's timestamp could be below its participant's floor with tablet changes off.

**Why:** issue #653.
- The coordinator reserves `S`, then picks `T` above the floors it reads. A single queued on a participant ahead of the PREPARE got a later seqno but a lower default timestamp, since the participant raised its floor to `T` only after stamping it.
- D142's check (`T` below the floor) cannot see that: the floor was still below `T`.
- A later seqno then sat below an earlier one's timestamp on one tablet, against D11. A latest read of a cell both wrote returned the earlier commit's value.
- Found on `main` and on v0.2.2. The same happens across groups, when the single is stamped before the PREPARE arrives. It also happens between two PREPAREs routed in one group, found by this decision's sweep.
- With tablet changes off, nothing ordered a share against its participant at all: a sim probe over 3 shards, one tablet each, found about 50 inversions per 400-operation run.

**Cost:** more `BelowFloor` refusals, which are retried.
- With tablet changes on, (ii) refuses what D142 used to let through inverted.
- With tablet changes off, D142's own check now applies too, with #637's race. That is the coordinator's timestamp falling behind a busy participant's floor, refused even when seqno order holds.
- On the sim's frozen clock:
  - with tablet changes on, D244 leaves as many commits stuck as `main` (±1 of 22–89 per seed, 12 seeds);
  - with tablet changes off, 73–98 per seed against none, from #637's retry livelock.
- On a moving clock the write-stall timeout ends every such wait with `Busy`. #637's option 4 (D142's check made exact by seqno) would remove most of these refusals.

**Tests** (`crates/engine/tests/tablets.rs`):
- `a_participant_never_stamps_a_later_seqno_below_a_prepared_commit_timestamp`: (i), the #653 interleaving.
- `a_participant_refuses_a_prepare_above_a_later_seqno_it_stamped_in_an_earlier_group`, and its moving-clock twin `a_cross_shard_commit_refused_below_a_later_stamp_commits_on_retry_with_a_moving_clock`: (ii), then the retry commits (in 3 and 4 attempts; the later refusals are D142's check while the participant's queued singles drain).
- `an_aborted_prepare_does_not_keep_refusing_later_commits`: a transaction that fails validation leaves no entry behind. Without the drop, a later commit took 50 attempts; with it, 1.
- `default_timestamps_keep_seqno_order_on_every_shard_under_cross_shard_commits` and `…_with_tablet_changes_off`:
  - a seeded sweep over 3 shards (6 tablets with moves, or 3 tables with tablet changes off), with bursts that run one shard's floor ahead;
  - it checks that every shard's committed WAL records keep their timestamps in seqno order;
  - it runs on a moving clock with a 200 µs write-stall timeout, accepting `Busy`.
- Each part disabled fails its test:
  - the tablet-changes-on sweep fails at seed 1 without D244, and at seeds 1 and 3 without (i) or (ii) alone;
  - the tablet-changes-off sweep fails at seed 1 without D244's tablets-off part.
- 300 seeds of each pass.
- **The model checker's harness:**
  - it excuses a PREPARE-only attempt as refused and retried only when the engine reports that seqno as refused (`Engine::take_refused_attempts`, a test hook), since tablet changes off now retries too;
  - with more than one shard it reads a retried commit's timestamp from its entries and moves the clock past the floors, as it did with tablet changes on;
  - the shard-count comparison no longer compares seqnos, since a retry's seqno depends on the shard count.
- **`purge_race`'s lagging-share case** (D192's note) can no longer arise: the share is refused below its participant's floor. The test now checks that the retry leaves the purge alone.

*Amended by D263 (#717): the timestamp is picked at the decision; (i) and (ii) and the `stamps` history go. Per-cell order comes from admission (a single on an undecided share's rows waits for its decision); per tablet a straddle on other rows is allowed and documented.*

<a id="d245"></a>
## D245 — A cross-shard commit's timestamp is checked exactly by seqno; its coordinator raises the participants' floors before it reserves; a PREPARE short of room is refused, not held (owner decision, 2026-10-13; engine, tablets, #637, #655, ICR 0042; amends D142, D244)

**Decided** (tablet changes on or off, as D244):
- **The coordinator raises, then reserves.** `start_coordination` picks `T` above each participant's published floor, move raise and coordinator raise. It `fetch_max`es `T` into every participant's new `Shared::ts_coord_raises` (Release), and only then reserves the commit's seqno `S`.
  - A participant's later reservation is a read-modify-write on `NEXT_SEQNO` after the coordinator's, and the group loads `ts_coord_raises` (Acquire) once after reserving, before it stamps. So a single at a seqno above `S` always stamps above `T`. That was #653's case, and #637's false refusals: a single stamped at the wall clock while the PREPARE waited in the queue.
  - `ts_coord_raises` is separate from `ts_raises` (a moved tablet's floor), which D142 compares to a PREPARE with no regard to seqno. Coordinator raises for later seqnos there would refuse earlier ones again.
- **The participant's check is exact by seqno.** A PREPARE `(S, T)` is refused (`BelowFloor`, retried as D241) only if one of these holds:
  - a write at a seqno below `S` has a timestamp above `T` (`floor_below`);
  - a write at a seqno above `S` has a timestamp below `T`.
  - The shard's assignment-order floor no longer refuses anything.
  - The history is D244's `stamps` (each group's first single, each routed PREPARE), plus each group's last single (`stamps_last`), plus `pruned_max`: the largest timestamp pruned or stamped before the history (the floor at open, raised by replay).
  - The move-raise check (`T` below `ts_raises`) stays as D142 had it, counted apart.
  - What can still refuse: a straddle (a reservation before `S` stamped after the coordinator's read), or two coordinators' crossing pick→reserve windows. Each refusal raises the participant's floor past what refused it.
- **A retry keeps its first timestamp when it still fits,** as before: at or above every participant's coordinator raise (a tie never reorders), and within `preset_fits`. A participant that stamped since raised its floor past it, so the retry takes a fresh one. A stamp not yet published is caught by the participant's check.
- **A PREPARE that would wait for arena room is refused** (`PrepareError::Room`, ICR 0042) instead of waiting. Its held seqno capped the durable watermark below the memtables a freeze needs durable (D227), and no room ever freed (#655).
  - The refusal starts the room wait's freeze and flush (D124), even with no single waiting.
  - The coordinator parks the retry until the participant reports room freed (`RoomFreed`) in a later room generation than the refusal's.
  - The participant reports when its room wait ends, or when no single waits, no flush is in flight, and more room is free than at the refusal (after reclaiming memtables readers left). Nothing freed, no report: never a loop.
  - A parked retry ends with `Busy` at D241's timeout, with `Closed` at close, and with `Closed` once a shard has died (D227).
- **Issue #70's frozen-clock refusal of a room wait** now waits until the group's admitted members have applied. Their reservations starve the freeze until then. A PREPARE waiting in `prepared` used to mask this.
- **D244's parts:** (i) stays (the admitted PREPARE's raise, now in admission). (ii)'s later-seqno side is subsumed for singles, and stays for PREPAREs.

**Why:** #637.
- On the AX102 (16 shards, 32 clients, xshard_contention), main's default configuration refused each cross-shard commit about 3 times (ctr274: almost all `BelowFloor`) and ran at 11K ops/s, against 401K with tablet changes off.
- D244 brought that cost to tablet changes off too (42K).
- The refusals came from D142's assignment-order check racing the participant's wall-clock stamps, not from real seqno inversions.

**Convergence:**
- **Room refusals** end when a flush frees room; only singles can keep winning it, and D241 bounds that.
- **Ordering refusals** need a straddle or a crossing inside the retry's own pick→reserve window. Each is another commit progressing, so the protocol is lock-free, and D241 bounds a single commit's starvation.
- **On the sim's single-threaded steps** neither can happen, so no ordering refusal ever does. The tests use that as an oracle.

**Tests** (`crates/engine/tests/tablets.rs`, `src/ts_order_loom.rs`):
- the D142 sweeps on and off, with 0 ordering refusals;
- `cross_shard_commits_converge_on_a_frozen_clock`: no `Busy`, nothing stuck, with the default timeout;
- the cross-group tests, which no longer refuse: attempts = 1 + room refusals;
- `a_prepare_short_of_arena_room_is_refused_and_commits_once_room_frees` (#655);
- `a_lone_prepare_against_a_full_arena_commits_on_a_frozen_clock`;
- `a_retry_waiting_for_room_fails_busy_at_the_write_stall_timeout` and `…_ends_closed_at_close`;
- `a_moved_retry_keeping_its_timestamp_still_raises_its_new_participant_first`;
- loom models of raise→reserve against reserve→stamp, the straddle and crossing coordinators.

Each part disabled fails its test.

*Amended by D263 (#717): raise-then-reserve happens at the decision, for the seqno the commit applies at; the exact check by seqno goes with D244's history. The room refusal stays.*

*Amended by D264 (#724): the coordinators' raises and the move raise are one atomic, `ts_raises`, folded once per group after the reservation (`ts_coord_raises` goes).*

<a id="d246"></a>
## D246 — Contended cross-shard commits are a judged gate workload (owner decision, 2026-10-13; bench, #406; part of D247)

**Decided:**
- **The workload.** `cross-shard-contention` joins `phdb-bench`'s suite, and with it `all`. It promotes perf2's `xshard_contention` example:
  - 32 client threads over 16 partitions, `records` rows dealt over them;
  - half the commits write one row in one partition; the other half write one row in each of 2–4 consecutive partitions, in one commit (`BenchOp::Commit`, reported per type as `cross-shard commit`);
  - rows are uniform within their partition.
- **The stores.** Pigeonhole gives each partition a table of its own, created one after another, so with tablet changes off they sit one per shard and every multi-row commit is a two-phase commit; it commits with one `WriteBatch` across the tables. RocksDB commits the rows in one multi-key `WriteBatch`, SQLite in one transaction, fjall in one batch.
- **On the default config, in both `all` runs, judged:**
  - within 1.5× of RocksDB, throughput and p99, as every `all` workload;
  - tablet changes on at least 0.8× the same build with them off, judged with tablet packing off (D251, owner 2026-10-14): `all` and the contended step run Pigeonhole three times, the default, tablet changes off, and tablet changes on with `--no-packing`, and the ratio is the packing-off run's over the tablets-off run's. Packing's target of about half a shard's busy time per active shard (D217; it grows past 0.75 on average, or 0.9 on one shard with D251) caps how many shards a cross-shard load spreads over: at 175c0ffc on the AX102 the default config ran 0.56–0.61× with 4–6 shards active against 16 with tablet changes off. The default run's ratio, packing's gap, is reported beside the judged one (#707). The default run stays the one judged against RocksDB;
  - at most 0.1 wasted two-phase rounds per cross-shard commit, and no `Busy`;
  - the cross-shard commit p99 (owner, from D245's 1.02–1.03 ms at Buffered and the pre-release run's 303 µs at GroupSync): within 1.5× of RocksDB's multi-key batch p99 at each durability, and at most 2 ms at Buffered and 1 ms at GroupSync.
- **Wasted rounds** are the engine's refused two-phase rounds over the measured phase's cross-shard commits (ICR 0043, `Metrics::cross_shard.refused_rounds`, in the run's stall counters, with the refusals by reason beside them, D249's pending-share overlaps among them). perf2's inference, the sequence numbers used while measuring minus the commits measured (`RunDetail::seqnos_used`), stays in the report as a cross-check: each commit uses one sequence number and each refused round one more, and with tablet changes on a split, merge or move may use some too.
- The reproducibility pair (D243) includes it, as part of `all`; at full scale its runs measure at least 10 s.
- D247's `contended` step runs it again at 16 threads under the default durability.

**Why:** the gate had no multi-row or cross-shard commit under contention (perf287's #406 audit, finding 1), so a 36× slowdown in the default config got through: on the AX102 (perf2, main a9ecfc77), 16 shards and 32 clients at 50% cross-shard commits ran 401K ops/s with tablet changes off and 11K with them on. Locally (M5, `--scale small`, busy laptop) the new workload shows the same: 3.0K and 5.9K ops/s with tablet changes on against 219K and 204K off and 192K for RocksDB, with about 5 wasted rounds per cross-shard commit on and none off.

*Amended by [D251](#d251): the tablets on ≥ 0.8× off check is judged with packing off (`Options::tablet_packing(false)`, tablet changes on); the default config's on/off ratio, packing's gap, is reported beside it (#707).*

*Amended again (owner, via the coordinator, 2026-10-22): the check is judged with the default config, packing on, once more; the packing-off run's ratio is reported beside it. #707 is closed as fixed by D257 and D262: on main 9cb3dcb9 the default config read 0.989× tablets off at 32 clients and 0.988× at 16, with `k` at 16 throughout (#724 comment 6330564020).*

*Owner decision, 2026-10-14: the GroupSync cross-shard p99 cap is 1 ms, set from the pre-release gate run (#705: 303 µs at the default durability).*

<a id="d247"></a>
## D247 — The gate's `contended` step measures every public operation under contention on the default options, judged at two durabilities (owner decision, 2026-10-13; bench, #406)

**Decided:**
- **The rule (owner):** every public API operation is measured under contention (at least 4 concurrent clients on a multi-shard engine) with default settings at least once. perf287's #406 audit maps each operation to its gate coverage.
- **The step.** `contended` runs at 16 client threads, the default options (one shard per physical core, tablet changes and packing on, pinned threads, the row cache, the default I/O backend), each judged run measuring at least 60 s from a count every store finishes sooner (`--ops 100000 --min-secs 60`) and each reported run 45 s (owner), against RocksDB and SQLite. Every run is also time-bounded at 3× its minimum (`--max-secs 180`, 135 for reported runs; coordinator): past it no client starts another operation, the record says `capped`, and the summary lists the capped runs. A slow row then reports instead of stretching the window (perf287's D249 A/B found transfer still running after 44 minutes at full scale, the operation count being the target and `--min-secs` only a floor).
- **Two durabilities, both judged, shown side by side (owner):**
  - D108 parity, `--durability buffered`: Pigeonhole `Buffered`, RocksDB's WAL unsynced, SQLite `synchronous=NORMAL`;
  - the default, `--durability default`: Pigeonhole at `Options::default()`'s `GroupSync`, RocksDB and SQLite fsyncing every write.
  - At the default level every store loads at buffered durability (D108's level), the settle step flushes, and only the warmup and the measured phase run at the judged durability (owner, option (a)): a single-client durable load of 1M rows would otherwise be most of each run and about 15 minutes of the window.
  - After that switch, the warmup waits for a quiet window of 5 s instead of D242's 2 s, capped at 60 s instead of 30 (`WARMUP_SETTLED_AFTER_SWITCH`, `WARMUP_CAP_AFTER_SWITCH`; coordinator, from ctr274's data). Packing re-places the tablets for the durable level over 30–40 s, one move per dwell with gaps longer than 2 s. On the AX102 (ctr274's D248 A/B, ycsb-a at 16 threads, default durability), a 2 s window ended the warmup at 2.0–2.2 s and a 5 s minimum before it still ended mid-spread (92.6% of packing-off, p99 1.35×), while 30 s of warmup measured 98.3% and p99 1.05×. Unchanged when the load and the run commit at one level.
- **Judged within 1.5× of RocksDB and of SQLite**, throughput and p99, at both levels: ycsb-a, ycsb-b, ycsb-c, ycsb-e, ycsb-f, sparse-wide, time-series-ttl, cross-shard-contention (D246), and counters.
  - ycsb-f's read-modify-write is atomic across clients in every runner, so it runs at 16 threads: Pigeonhole's is a `commit_if` on the value read (absent when there was none), retried on a lost race; RocksDB's and fjall's hold a striped row lock from the read to the write; SQLite's is an immediate transaction. D246's own checks also apply at both levels: tablets on ≥ 0.8× off, ≤ 0.1 wasted two-phase rounds per cross-shard commit, no `Busy`.
  - `counters` (not in `all`): 16 clients, 90% increments of a Zipfian row's counter and 10% reads. Pigeonhole increments a counter family (`incr`, no read); RocksDB merges with an associative `i64` add; SQLite upserts; fjall reads and writes under a row lock.
- **Reported, not judged:** transactions (`transfer`, in the step: 16 clients each moving one unit between two Zipfian accounts in a transaction that reads both; Pigeonhole's optimistic `Transaction` retried on a conflict, with conflicts per transfer reported; RocksDB and fjall lock both rows, SQLite an immediate transaction; its RocksDB ratio is held against cross-shard-contention's for the 3× rule), async commits and reads (`--async 4` and `--async 16`, Pigeonhole: each client thread keeps 4 or 16 operations in flight through `commit_async`, `read_async` and `get_async`, polled by the thread itself; ycsb-a and ycsb-c, held against the judged synchronous runs on throughput; the p99 is shown, not compared, since in-flight operations queue by design; locally 4 in flight ran 1.6× the synchronous clients and 16 fell back to their level, and if the AX102 shows the same it becomes an engine investigation: placement churn against D210's admission backpressure), filtered scans (`adjacency-prefix`: adjacency's one-vertex scans reading only edges under a qualifier prefix that picks about a tenth of the vertices, held against ycsb-e; `time-series-range`: time-series' newest-ten scans reading only points 12 to 6 hours old, which skips the newer ones, held against time-series-ttl), large values (ycsb-a with 16 KiB values, above the default 4 KiB blob threshold, over 50K records (8 GB), against RocksDB and SQLite, its RocksDB ratio held against the judged ycsb-a's), deletes (`sparse-wide-deletes`: sparse-wide's mix with 5% of the operations deleting, half a column and half a whole row, taken from its puts; held against the judged sparse-wide for the 3× rule), snapshot and durable-snapshot readers riding on ycsb-a (`--riders`, Pigeonhole: a reader thread on each kind of snapshot, re-taken every 100 ms, scanning 10 rows at a time, then a durable backup 2 s in and a full compaction, with the foreground p99 held against the judged ycsb-a run's), reader processes (a follow-up), application-owned mode on the defaults (`phdb-bench app-owned`: skewed writes inline from each shard's own thread, 16 in flight, pinned, no pre-split so the balancer and packing run, about 20% of the commits `WriteBatch`es across shards; at Buffered it is held against the scaling gate's N = 16 for the 3× rule; a commit refused with `Busy` is retried and counted, and any such retry is flagged for an issue, since locally these batches stalled commits past the 30 s write-stall timeout, a BelowFloor storm that D245 addresses), and close (timed for every run, `close_ms`), backup and compact under load (the riders). A reported row more than 3× worse than its nearest judged row gets an issue.
- The step lands in parts: the judged rows first (this entry's PRs), then commit_if, counters and the reported rows.
- **The window.** The pre-release run (#705, 2026-10-14) measured the step at 197 minutes and the whole window at 314. With the packing-off cross-shard runs D246's amendment adds (one per `all` pass and per contended level), plan about 200 minutes for the step and about 5.4 hours for the window. Every contended run is bounded at 3× its minimum (#689), so a slow row reports instead of stretching it.

**Why:** the gate measured almost nothing contended, nothing at the shipped durability, and no cross-shard commit (perf287's audit, findings 1–3), which let #637's 36× slowdown through. Judging both levels keeps the long-standing like-for-like comparison (D108) and adds the one users get by default.

*History: amended by [D261](#d261), 2026-10-19: each operation type's p99 against the same type in each store is reported beside the judged mixed p99, not judged; contended default ycsb-f's mixed p99 (2.13× SQLite) is accepted for Phase 4 (#755).*

<a id="d248"></a>
## D248 — Packing's busy fraction counts group-sync utilization: a shard's busy is the larger of its thread's busy time and the time its group syncs are in flight (owner decision, 2026-10-13; engine, tablets, #406; amends D217)

- **The busy fraction (D217's measure)** is, per engine-owned shard and balancer pass, `max(turn busy, sync utilization)`:
  - `turn busy`: the rise of the thread's busy time over the time since the last pass (as before);
  - `sync utilization`: the group syncs' in-flight time in that interval over the interval, capped at 1. That is the integral of the group syncs in flight (from `submit_sync` to the shard handling the completion).
- **Not divided by `group_sync_depth`** (coordinator, 2026-10-13, after the A/B below). Dividing by the depth (2 on Linux) was the first design. Measured, it stopped packing at 4 shards with each at about 0.6, inside D217's band (grow only above 0.75), while the shards already queued hard. A shard's concurrent `fdatasync`s fold into one journal commit (D221's note), so they behave as one server, not two. On macOS the depth is 1 anyway.
- **`max`, not a sum:** a turn often runs while a sync is in flight, so a sum would count that time twice. A shard bound by its syncs reads about 1, and a CPU-bound one reads as before.
- **Utilization, not waiting commits.** Utilization is linear in the offered load and adds up across shards: without batching, `B` is about the group rate times the sync latency, whatever `k` is. So `k = ceil(B / 0.5)` keeps its meaning, and packing settles as it does for CPU load. A queue length (waiting commits, batched groups) grows faster than linearly near saturation and falls to 0 once spread, so packing on it overshoots, shrinks back, and oscillates.
- **Engine-owned shards only.** Syncs count only while the runtime counts the thread's busy time. An application-owned store keeps D217's behaviour: no packing.
- **Only group syncs:** a group's own and a batched one. Not spare-segment preparation, rollovers or manifest syncs. `Buffered` and `None` stores have no group syncs, so their packing is unchanged.
- **Exposed:** `ShardStats::sync_busy_nanos`, the integral of the shard's group syncs in flight, beside `busy_nanos`.
- **Cost:** a clock read and a few adds when a group sync is submitted and when it completes, on the shard thread. Nothing on the `Buffered` commit path the callgrind ceilings measure.

**Why.** perf287 on the AX102 (2026-10-13), ycsb-a, 16 threads, at the default durability (GroupSync):
- Packing pulled the table onto 2 shards, each about 0.5 busy by turn time. B was about 1.0, `k = 2`, and `B / k` stayed under 0.75, so `k` never grew.
- Against packing off (16 shards, 0.14–0.23 busy each), that cost 36% of throughput (265K against 415K ops/s), +74% put p50 (92 against 53 µs) and about 5× put p99 (~600 against 121 µs).
- `busy_nanos` counts only the thread's turns, so the time commits wait on in-flight group fsyncs was invisible. On macOS (F_FULLFSYNC), a durable table packed onto one shard.

**Tests** (simulated, deterministic: deferred I/O, the clock moved while syncs are in flight):
- Four shards 5% busy whose group syncs stay in flight through each pass keep `k` = 4 and stay spread. This fails without the sync term.
- The same load at `Buffered`, and a durable trickle (syncs in flight 5% of the time), pack onto one shard as before.
- Application-owned shards: a durable load that would pack if counted is not packed. This fails without the engine-owned gate.

**Measured** (ctr274, AX102, 2026-10-13; ycsb-a full, 16 threads, ≥60 s, uring; #662's bench and perf287's timeline; two runs each):

| GroupSync | ops/s | put p50 | put p99 | active shards |
|---|--:|--:|--:|--:|
| main (perf287) | 263–268K | 92 µs | 569–745 µs | 2 |
| sync time ÷ depth (first design) | 309–318K | 73–76 µs | 545 µs | 4 |
| sync time ÷ 1 (adopted) | 363–383K | 57–61 µs | 166–180 µs | 12–13 |
| packing off | 409–418K | 53 µs | 123–137 µs | 16 |

- ÷1's averages include the 30–40 s in which `k` grows inside the measured phase: the bench loads at `Buffered` and switches after the settle. After that, commit rates match packing off. The bench now warms up again after the switch until the placement settles (D242's rule).
- `Buffered`: main 807–815K, D248 815–820K, unchanged, still packed on 4 shards.

**Acceptance (AX102 A/B, perf287's shape):**
- ycsb-a, 16 threads, `--durability default`, defaults against `--no-packing`: at least 95% of packing-off throughput, and put p99 within 1.3×.
- ycsb-a `--durability buffered`, main against D248: unchanged within noise, and packing still packs.
- `k` settles with no oscillation over the 60 s.

*History: amended by [D255](#d255), 2026-10-15: the busy measure gains a third term, the shard's write-stall time, with the same `max`.*

<a id="d249"></a>
## D249 — A cross-shard PREPARE that overlaps only an undecided share is refused and retried, not a `Conflict`; crossing pairs resolve older-first (owner decision, 2026-10-13; engine, #406, ICR 0045; amends D145's refusals, builds on D241 and D245)

**Decided:**
- **The participant (admission of a conditional PREPARE: a transaction or `commit_if`):**
  - Overlapping a row touched by an earlier member of its own group: it waits for the next group, as conditional singles do. That is this shard's own write, which waits on no other coordinator.
  - Overlapping another commit's **undecided** share (`pending_rows`): refused with `PendingOverlap`. Nothing waits, so the wait-for graph keeps only today's edges, and there is no deadlock.
  - `Conflict` reaches the application only from validation (a commit to a read key above the snapshot) or a failed predicate.
- **The coordinator:** the round is aborted and the commit retried with a fresh seqno, the **same snapshot and read set**, and its timestamp kept where `preset_fits` allows (D245). It gives up with `Busy` at D241's timeout.
  - Revalidating the same reads against the snapshot at a later seqno is the same OCC check, so a retry can only reach `Conflict` through a real write.
- **When the retry runs:** on an overlap `Wake` from the refusing participant (D245's wake, generalised: `Wake { from, reason: Room | Overlap }`), never on a timer alone, so it also progresses on a frozen clock.
  - The participant sends it once no undecided share there overlaps the refused commit's rows.
  - A wake that comes before the refused round is decided is kept for the retry.
- **Crossing pairs, older-first:**
  - **Priority** = `(submitted_at, the seqno of the commit's first attempt)`, the same across retries (carried in a boxed `Retried`).
  - A commit refused over an **older** commit's share waits at that participant until one of:
    1. the older commit's next attempt there is decided (a later seqno);
    2. a `Decide` with `last` (the older commit committed, failed, or gave up; the coordinator decides whether it retries when it sends the abort, and keeps to that);
    3. a `Released` (the older commit's retry was routed without that participant).

    Each of these comes, so no deferral outlives the older commit's own progress.

**Why:** blob33's measurement (ICR 0045). Cross-shard transactions conflicted 5–16× more often than same-shard ones, and under `GroupSync` 85 times per transfer. Most were not conflicts: a PREPARE that met another commit's share during its 2PC window failed at once, and the application retried in a tight loop.

**Convergence:**
- Every refusal names an undecided share, and every share is decided in bounded time: its coordinator waits only on replies, which never wait.
- After the decision, the refused commit either proceeds or validates against a real write.
- Older-first orders crossing pairs. The oldest of a set of mutually overlapping commits is never deferred, so by induction every commit in a finite set finishes.
- An endless stream of *new, younger* commits can still beat an old one. D241's timeout bounds that with `Busy`; "intents" are the follow-up if the gate shows it matters.

**Tests** (`crates/engine/tests/tablets.rs`, frozen clock):
- an overlap with an undecided share that then aborts: the transaction commits, with no `Conflict`;
- the same with the share committing a write after the snapshot: `Conflict`;
- two crossing PREPAREs on two shards: both resolve, at least one commits, any `Conflict` is real;
- on three shards, both refused: the older commits first, then the younger. The trace shows the younger deferred behind the older, then released by the older's next attempt.
- **The guards (each fails with older-first disabled, `behind` forced to `None`):**
  - `crossing_prepares_driven_to_recross_every_retry_still_resolve_older_first`: the same pair, with every retry driven in the crossing turn order `[2, 1, 1, 0, 0]`. With the rule, 2 refusals, then A commits and then B. Without it, the pair re-crosses on every retry: 2,002 refusals in 2,000 rounds, and neither resolves on the frozen clock.
  - `a_younger_commit_refused_behind_an_older_one_waits_for_the_older_ones_next_attempt` (ctr274): with A's coordinator stopped after A's first round aborts, B must not go ahead. Without the rule, A commits at seqno 9 and B at 8.
  - **Livelock on the simulator:** ctr274's search of 442 two-shard schedules (42 regular, 400 seeded) found none with the rule off. Serialized shard turns break the symmetry within a round. The three-shard driver above does reproduce one, so the rule is guarded by a test, not only argued. Truly concurrent engine-owned shard threads make it likelier.
- The model checks, the D142 sweeps and D245's frozen convergence sweep (zero non-room ordering refusals) pass unchanged.

**Cost of a dropped future:** a commit whose future is dropped keeps running (as before), and its retries carry the transaction's seqno pin (#672) in `validate`, moved into each retry and never re-created. So under overlap starvation, a dropped commit can hold its seqno pin, and with it compaction's GC of what that snapshot sees, for up to `write_stall_timeout` before it ends with `Busy`. It is accepted: the pin is released on every outcome, and the same bound applies to any waiting commit (D241).

**Shape on the commit path:** `CommitReq`'s inline `Option<Preset>` (32 bytes) becomes `Option<Box<Retried>>` (8), so every queued commit message is smaller. The new check runs only on the existing conditional-PREPARE branch.

*Amended by D263 (#717): every PREPARE that writes a row an undecided share writes, or reads one it writes, is refused with `PendingOverlap` and resolved older-first, not only conditional ones. A commit waiting behind an older one is woken by that commit's next attempt there committing (or its last, or `Released`), not by an aborted attempt. A retry that runs on one shard (#772), or that is answered at its coordinator without a further attempt (#776), releases its earlier participants.*

<a id="d250"></a>
## D250 — Language bindings go native-to-Rust where the language allows; the C ABI is for C and FFI-only languages (owner decision, 2026-10-13; bindings, #690, #696–#699; amends the spec's Language scope)
**Decision:** each per-language library binds the Rust crate directly through that language's native-extension or direct-to-Rust layer where one exists:
- PyO3 for Python (#696);
- `magnus`/`rb-sys` for Ruby (#697);
- UniFFI for Swift and Kotlin (#699);
- comparable layers, such as napi-rs for JavaScript, for languages added later.

The stable C ABI (`pigeonhole.h`, `pigeonhole-capi`, #690) serves C itself and languages that can only reach native code through a C FFI, such as Go through cgo (#698).

**Why:**
- These layers give each language idiomatic types, async integration and error mapping without a C round trip.
- They avoid hand-written marshalling, and they are the common practice for Rust libraries.
- The C ABI stays useful where nothing better exists.

Every binding is still a thin wrapper over the Rust crate, never a reimplementation of the engine.

**Consequences:**
- The Rust crate's public API is the contract every binding follows.
- The C ABI no longer has to precede the Python, Ruby or mobile libraries; only the Go and C users need it.
- AGENTS.md's rule to keep Rust-only types out of what becomes the C ABI boundary still applies to `pigeonhole-capi`.

<a id="d251"></a>
## D251 — Packing grows the active shards when one of them is saturated, and write skew moves small tablets when none dominates (owner decision, 2026-10-14; engine, tablets, #406; amends D214, D217 and D246)

**Decided:**
1. **Hot-shard growth (amends D217).** An active shard whose **turn busy** (its thread's work time, without D248's sync term) is above `PACK_HOT` = 0.9 grows `k`, with D217's persistence (`PACK_GROW_PASSES`, 1 s), whatever `B / k` says. While any active shard is that hot, `k` never shrinks.
   - **Turn busy, not D248's combined busy.** A shard whose group syncs run back to back may not cool however many shards share the load, so its sync term neither grows `k` nor blocks a shrink here; D248's average rule still applies to it. Each shard now also publishes its turn busy (`LoadSlot::turn_busy`).
   - **Once per hot spot.** A hot-triggered growth repeats only after the hot shard's turn busy has fallen by at least 0.02 since the last one (what it shed helped), or when another shard is the hot one. A hot spot that more shards can't cool (one unsplittable tablet) grows `k` once.
2. **Small tablets move (amends D214).** When no tablet carries the eighth of the gap a move needs, and none dominates (the hottest is below the gap), the largest tablet that fits the coldest shard moves. The dominant-tablet case keeps D214's split.
3. **D246's tablets check is judged with packing off (amends D246; owner, 2026-10-14).** `cross-shard-contention`'s tablets on ≥ 0.8× off compares tablet changes on with `tablet_packing(false)` against them off. The default config's ratio (packing on) is reported beside it as packing's gap. Packing targets about 0.5 busy per active shard, which caps a closed-loop, mostly cross-shard load at about half of spreading over every shard (0.48–0.63× in the 2026-10-14 A/B on the AX102, #707). Packing less when commits are mostly cross-shard is a Phase 4 design (#707). *Superseded (owner, 2026-10-22): D257 and D262 closed the gap (0.989× at 32 clients, `k` 16 throughout; #724 comment 6330564020), #707 is closed, and D246's check is judged with packing on again.*

**Why** (the pre-release gate, 175c0ffc, AX102, 2026-10-14): `cross-shard-contention` with tablet changes on ran at 184K ops/s, against 384K off.
- The load had packed the table onto `k` = 2 (the slot floor: 22 tablets × 4 families). In the measured phase, shard 0 held 16 tablets at 0.98 busy and shard 1 held 6 at 0.31.
- **D217:** B = 1.29, B / k = 0.645 sits between the shrink (0.5) and grow (0.75) thresholds, so `k` stayed 2 for good. The average hides a saturated shard.
- **D214:** shard 0 was at 1.75× the mean, but each of its 16 tablets carried about 1/16 of its load, under the eighth of the gap (≈ 0.107) a move needed. The split fallback needed a slot, and 16 × 4 families fill a shard's 64. Nothing moved.

**Guards** (perf287's pre-review): no flapping when more shards can't help (the once-per-hot-spot rule, turn busy only), the shrink as before once the load drops, and a single sync-saturated writer settling at `k` ≤ 2.

**Trade-off** (perf287's review): a hot spot more shards can't cool (one unsplittable tablet, a single hot row) still grows `k` once, and while it stays hot `k` never shrinks. The extra active shards stay until the hot spot ends, and then D217's shrink applies as before. That costs some of packing's wakeup savings for as long as the hot spot lasts, rather than risking a shrink back onto the saturated shard and a grow-shrink cycle.

**Tests** (simulated, busy hooks; each fails with its rule removed):
- A full shard of 16 equal small tablets beside a lightly written one sheds them (fails without the small-tablet move).
- Packed to `k` = 2, a shard at 0.98 beside one at 0.31 grows `k`, keeps it while hot, and lets it shrink back once the load drops (fails without hot growth).
- A hot shard holds off D217's shrink (fails without the shrink guard).
- One unsplittable hot tablet grows `k` at most once (fails without the once-per-hot-spot rule).
- A single sync-saturated durable writer (D248 term about 0.95, turn busy 0.05) settles at `k` ≤ 2 (fails if the hot test counts the sync term).

**Acceptance (AX102, after the gate):** no stuck placement, and a buffered packing check (ycsb-a, time-series-ttl, ycsb-f) unchanged against main. Both held in the 2026-10-14 A/B: a 90 s run settled at `k` = 4 with every shard at 0.80–0.89 busy, with no flapping, and the packing check was within run-to-run noise. Cross-shard-contention with tablet changes on reached 0.48–0.52× off (201K against 384–400K), short of D246's 0.8×; hence item 3.

*History: amended by [D255](#d255), 2026-10-15: the hot test takes the larger of the turn busy and the write-stall fraction (still without the sync term). Amended by [D256](#d256), 2026-10-15: a thread-saturated growth sets the floor D255's stall-driven growth sets; the hot test stays on the turn and stall terms. Amended by [D257](#d257), 2026-10-19: the hot growths and their floors are the capacity side and are not held to the shards the commits in flight call for.*

<a id="d252"></a>
## D252 — Engine-owned mode runs flush and compaction on dedicated threads by default, `clamp(shards / 4, 1, 4)` of them; when they don't fit the CPU set, the shards stay pinned (owner decision, 2026-10-14; pigeonhole, runtime, engine, #406, #721; amends the spec's "Background work", D235)

**Decided:**
1. **The default count.** `Options::compaction_cores` left unset resolves at open, per mode:
   - **Engine-owned:** one thread per four shards, at least one and at most four, from the resolved shard count (16 shards: 4; 8: 2; up to 7: 1).
   - **Application-owned:** 0. That mode starts no threads, and an explicit `k > 0` is still refused (D40, unchanged).

   An explicit value is used as given; `compaction_cores(0)` keeps flush and compaction on the shards in time slices, as before.
2. **`EngineOptions::new` keeps `compaction_threads = 0`.** The engine's deterministic seed-replay harnesses and tests depend on flush running on the shard thread (a thread completing background work breaks seed replay). The default is the public crate's, the documented user surface. The public `model` test runs at the new default.
3. **Pinning fallback (amends D235).** When `pin_plan(shards + k)` finds too few free CPUs, `Runtime::start` plans the shards alone: the shards are pinned, the compaction threads run unpinned, and `Pinning::unpinned` reports `TooFewCpus`. Before, nothing was pinned. With the new default, that would have dropped shard pinning on every machine without SMT (shards = cores). The other refusals (no hard affinity, a CPU quota) still pin nothing. Compaction threads take the CPUs after the shards', so on SMT machines they are the first shards' siblings.

**Why.** The cross-shard p99 investigation (perf2, AX102, 2026-10-14) timed the shard threads' turns. With `compaction_threads` 0, ~81% of turns ≥ 400 µs were flush (33%) or compaction (48%) slices, at the runtime's 500 µs `time_slice`. Each one holds up every commit queued on that shard and, through 2PC, the global visibility wait behind it. A 100 µs slice helped about half as much and worsened the 8-client p99.

The A/B below was run on main 175c0ffc on the AX102 (16 shards). It uses the gate's contended (D247) command lines: 16 threads, `--scale full`, 60–180 s, ct0 and ct4 alternated ×2. Each cell is run 1 / run 2; p99 in µs.

| Buffered | ct0 ops/s | ct4 ops/s | ct0 p99 | ct4 p99 | RocksDB (gate) |
|---|---|---|---|---|---|
| cross-shard, tablets on | 222K / 229K | 230K / 241K | 553 / 533 | 127 / 121 | 640K, 36 |
| cross-shard, tablets off | 304K / 298K | 400K / 406K | 827 / 889 | 94 / 93 | |
| ycsb-a | 807K / 823K | 1,076K / 966K | 391 / 344 | 40 / 46 | 695K, 67 |
| ycsb-f | 466K / 468K | 533K / 503K | 118 / 127 (rmw 469 / 498) | 103 / 106 (rmw 118 / 121) | 625K, 74 |
| ycsb-e | 33.2K / 33.5K | 37.5K / 35.8K | 1,540 / 1,524 | 1,352 / 1,458 | 133K, 270 |
| counters | 160K / 161K | 155K / 167K | 2,753 / 2,523 | 2,818 / 2,802 | 543K, 387 |

| GroupSync | ct0 ops/s | ct4 ops/s | ct0 p99 | ct4 p99 | RocksDB (gate) |
|---|---|---|---|---|---|
| cross-shard, tablets on | 85.1K / 81.2K | 86.4K / 89.2K | 297 / 309 | 281 / 274 | 108K, 211 |
| cross-shard, tablets off | 94.6K / 96.4K | 93.3K / 99.8K | 514 / 348 | 268 / 248 | |
| ycsb-a | 408K / 397K | 397K / 425K | 110 / 121 | 132 / 110 | 191K, 212 |
| ycsb-f | 271K / 281K | 308K / 295K | 191 / 184 | 158 / 166 | 170K, 241 |
| ycsb-e | 33.1K / 34.6K | 35.5K / 32.5K | 1,548 / 1,483 | 1,417 / 1,614 | 111K, 354 |
| counters | 91.9K / 95.7K | 88.9K / 93.2K | 3,719 / 3,441 | 3,785 / 3,228 | 106K, 537 |

No row regresses beyond run-to-run noise, and p99.9 falls almost everywhere (GroupSync ycsb-a and ycsb-f: ~1 ms → ~0.2 ms). The tails of ycsb-e (scans) and counters (counter reads) are not shard-slice stalls, and this does not touch them.

The remaining long shard turns are the flush install and its `ShareFlushed` messages: about 100K messages per flush, one per share (#716).

**The count** (AX102, Buffered, one run each). The D252 build's default is also checked here on a no-SMT 4-core set.
- **16 shards (16 clients):**
  - *cross-shard, tablets on:* p99 is 124–127 µs at ct1, 2, 4 and 8 alike (553 at ct0).
  - *ycsb-a:* throughput goes 805K → 975K → 966–1,076K → 1,072K at ct1, 2, 4, 8. ct1 removes the p99 (45 µs), but its put p99 (94) and p99.9 (1.6 ms) show a single thread falling behind.
  - *ycsb-f:* 502–536K at every count.

  The first thread removes the shard-slice stall; more threads add flush and compaction bandwidth for write-heavy loads, flattening by 4. The D252 build's default (4) ran ycsb-a at 1,058K, p99 45 µs.
- **4 cores with SMT siblings** (`taskset -c 0-3,16-19`, 4 shards, 8 clients):
  - *cross-shard, tablets on:* 168K / 181K / 188K at ct0, 1, 2; p99.9 1.1 ms → 183 µs at ct1.
  - *ycsb-a:* 489K / 531K / 551K; put p99 489 → 81 µs.

  One thread gets most of it, so the default's 1 at up to 7 shards keeps small machines lean.
- **4 cores, no SMT** (`taskset -c 0-3`, the D252 build: explicit 0 against the default 1, whose thread then runs unpinned beside 4 pinned shards):
  - *cross-shard, tablets on:* 134K → 177K, p99 159 → 118 µs, p99.9 1.13 ms → 471 µs.
  - *cross-shard, tablets off:* 142K both; p99 148 → 133 µs, but p99.9 1.11 → 3.05 ms in that single run.
  - *ycsb-a:* 353K → 447K, p99 135 → 79 µs, p99.9 537 → 146 µs.

  The fallback works, with one p99.9 outlier where the unpinned thread shares the shards' CPUs.

**Trade-off:** extra threads, and 1–4 CPUs' worth of background work off the shards. On SMT machines that work runs on the shards' siblings. On small or shared hosts `compaction_cores(0)` gives the threads back, at the cost of the write tail.

**Tests:**
- The public crate's `engine_owned_mode_defaults_to_compaction_threads` checks the threads started at 2, 8 and 20 shards, with an explicit 0 and an explicit 3.
- `application_owned_mode` opens with the default (0).
- The runtime's pinning test starts shards on every CPU plus two compaction threads, and finds the shards pinned and `TooFewCpus` reported (Linux).
- The runtime's `pool_ring` test (Linux, io_uring): a task on the pool finds the write it submitted is its thread's own to complete, is woken by that completion while the pool thread idles, and its blocking read resolves on the pool thread.

*History: the 0.3.0 gate run on the AX102 (2026-10-14c) found the default stalling under io_uring: contended ycsb-a with riders fell from ~700K to 3–8K ops/s, with 6–13 flushes, no compactions and `Busy` after the write-stall timeout, and the cold-get load wrote 45× its data. The pool threads had no ring of their own: `Vfs::attach_thread` was only called for shard threads, so every read and write of every flush and compaction, the pager's grow-ahead sync and the pump's root commit went to the backend's shared ring and its single reaper thread, which decodes every block it completes (client gets and rider scans included) and which the pool's per-block blocking waits (`SstIter::load_data`) then serialized behind. The gdb dumps show three pool threads parked in `Completion::wait` and the reaper decompressing. Fixed by giving pool threads a ring of their own, reaped in each pass and in their idle wait, as shard threads have had since #402: the pre-D252 I/O shape with the work on dedicated threads. The default count is unchanged by that fix; its capacity on write-heavy loads is measured separately on the fixed build.*

<a id="d253"></a>
## D253 — A commit's client waits 50 µs before parking, not 15 µs (owner decision, 2026-10-14; engine, pigeonhole, #406; amends D198)
**Decision:** `EngineOptions::commit_spin_nanos` and `Options::commit_spin` default to 50 µs instead of D198's 15 µs. The shard's window stays 50 µs. Both can still be set to 0, and an idle database still never spins.

**Why.** perf2 measured the gate's cross-shard mix on the AX102 (16 shards, 32 clients, Buffered, tablet changes off, 20 s runs):

| commit spin | ops/s | single-shard p50 / p99 | cross-shard p50 / p99 | client parks per op |
|---|--:|--:|--:|--:|
| 15 µs (D198) | 400K | 47 / 565–660 µs | 50–51 / 602–906 µs | 0.98 |
| **50 µs** | **466K** | **34** / 574 µs | **38** / 671 µs | **0.08** |
| 100 µs | 463K | 35 / 597 µs | 38 / 833 µs | 0.03 |

- A cross-shard commit takes two rounds (PREPARE, then decide and apply): about 41 µs to the reply at p50. A 15 µs window expires before almost every one, so nearly every client parks and pays a wake.
- 50 µs covers those rounds: throughput +16% (0.82× RocksDB's row), p50 −27%. A longer window gains nothing more.
- The p99 is unchanged: it is the global visibility wait behind held 2PC seqnos, not parking.

**Consequences:**
- A thread waiting for a `Buffered` or `None` commit may poll for up to 50 µs before it sleeps. Durable commits still park at once.
- The bench's measured instruction-count shapes set `commit_spin(ZERO)` (ICR 0016), so their counts don't change.

<a id="d254"></a>
## D254 — Share reports and settlements go one message per peer per pass, not one per share (owner decision, 2026-10-14; engine, #716; amends D225's messages)

*Replaced by D266 (#724): the reports and settlements are gone; the holders' flushed-through seqnos decide.*

**Decided:**
- **`SharesFlushed { seqnos }` replaces `ShareFlushed { seqno }`.** A participant's report pass (`report_shares_flushed`: the flush install, `Maintain` with tablet changes on, `Start`, the close) gathers the seqnos of every share it finds in SSTs by coordinator and sends each coordinator one message. A coordinator's own shares are still counted without a message (D225).
- **`CommitsSettled { seqnos }` replaces `CommitSettled { seqno }`.** A coordinator collects the commits it finds settled per participant and sends each one message (`send_settled`). That happens once per handler that can settle: the report pass, the `SharesFlushed` handler, and `run_group`'s logging of COMMIT records.
- **Each handler advances the checkpoint and checks the close once per message**, not once per seqno.
- **The semantics are unchanged.** The reports are commutative: a count per seqno on the coordinator and a set insert on the participant. So batching them changes no decision, only how many messages carry them, and when a handler's batch is sent within its turn. A commit is still settled exactly when its COMMIT is logged and every share has been reported (D24, D225), and a PREPARE or COMMIT is checkpointed under the same rules as before (`needed`).
- **A backstop (perf287's review).** `end_batch` debug-asserts that no settled commit is left unsent, and sends any that are. A loop that settled without `send_settled` would otherwise hold its participants' PREPAREs, and so their WAL, until some later settle.
- **Deterministic order.** The per-peer buffers are ordered maps, so the sends keep a seed replay's message order.
- **An empty share** (validation only) still reports at once, as a one-seqno message.

**Why** (perf2's shard-turn timer on the AX102, scratch_xs 16 shards, 32 clients, 50% cross-shard, Buffered; `.coord/perf2-xshard-p99-20261014/ct-ab/`):
- Installing a flush (`on_flushed`) took 21 ms at p50 and up to 59 ms on the shard thread, and `report_shares_flushed` was nearly all of it. It sent one message per share, about 100K per flush and 15.5–18.9M in 20 s.
- The coordinators then ran about 1 ms turns of 1024 `ShareFlushed`/`CommitSettled` messages, each advancing the checkpoint: 2,921 turns of 400 µs or more with `compaction_threads` = 0, and 7,798 with 4.
- With compaction off the shard threads (D252), these turns and the install were the remaining long-turn sources.

**Tests:**
- `share_reports.rs`: 600 cross-shard commits from two coordinators to one participant.
  - One flush reports in at most 6 messages carrying exactly 1,200 seqnos. With one message per share or commit it was 1,200 messages, and the test fails against that.
  - Every checkpoint then passes all its records, including the participant's 600 PREPAREs. The test fails if `CommitsSettled` is not sent, and the backstop's assertion fails if one settling loop skips `send_settled`.
  - After a power loss every write survives.
- The crash and model sweeps (`model_check` with and without deferred I/O, `model`, `tablets`) check the checkpoints and replay.
- New test hooks: `ShardCounters::{report_msgs, report_seqnos}` (`Engine::share_reports`) and `ShardCounters::logged` (`Engine::logged_records`).

**Acceptance (AX102, 2026-10-14):** perf2's timer build of `scratch_xs` (16 shards, 32 clients, 50% cross-shard, 20 s), on main c2d29b3d (A) and on this change (B). The runs alternated A/B, 2 each at `compaction_threads` 0 and 4. Data: `.coord/ctr274-d254-ab/`.

| | ct0 A | ct0 B | ct4 A | ct4 B |
|---|---|---|---|---|
| ops/s | 375K, 365K | 380K, 381K | 457K, 457K | 471K, 467K |
| shard turns ≥ 400 µs | 18,341, 18,143 | 16,115, 16,568 | 11,504, 12,652 | **1,051, 1,179** |
| `on_flushed` p50 / max | 21.0 / 34–42 ms | 14.7 / 21 ms | 25.2 / 42–67 ms | 21.0 / 29 ms |
| report messages handled | 15.5M | 1,679–1,695 | 18.9M | 1,837–1,877 |
| their turn p50 / p99 / max | 0.1 µs / 1.5 µs / 29 ms | 0.5 ms / 25–29 ms / 34 ms | 0.2 µs / 2–2.6 µs / 42 ms | 0.66 ms / 42 ms / 50 ms |
| long turns (≥ 400 µs) they dominate | 2,187–2,431, avg 1.6–1.8 ms | 686–688, avg 6.5 ms | 7,876–8,060, avg 1.0 ms | 530–622, avg 11–13 ms |

- **Long turns:** about 10× fewer at ct4 (the D252 default), and about 11% fewer at ct0. Throughput is up 2–4%.
- **The install:** `on_flushed` is down about 30% at ct0 and 17% at ct4. The rest of it is `report_shares_flushed`'s per-share scan (each share's slots checked against the catalog), not the messages.
- **The coordinators' longest turn (perf287's review) did not improve.** One `SharesFlushed` carries a flush's ~100K seqnos, and its handler counts each one and then advances the checkpoint past the records they free. That is the same work as before (about 7 s of long turns at ct4, against about 8 s), in fewer, longer turns: 25–42 ms p99, up to 50 ms, against a 29–42 ms max on main. Bounding it is a follow-up: handle a message in slices across turns, and make the report and its receipt cheaper per share.

<a id="d255"></a>
## D255 — Packing counts a shard's write-stall time as busy, beside its turn and sync busy (owner decision, 2026-10-15; engine, #406, #730; amends D217, D248, D251; absorbs #734)

**Decided:**
- **A third term in the busy measure.** A shard's balancer measures its busy fraction as the largest of its thread's turn busy time (D217), its group syncs' utilization (D248) and, now, the time its commits spent stalled, each over the time since its last pass: the per-shard `stall_nanos` the engine already reports (waits for arena room in `wait_for_room`, pacing on L0 depth in `stalled`), with the span of a wait still open added, so the total only moves forward and a pass's share is the difference of two readings.
- **The hot test counts it too.** D251's hot test (`PACK_HOT`, turn busy only) takes the larger of the turn busy and the stall fraction. It still leaves the sync term out: a shard's syncs may run back to back however many shards share the load, while its writers' waits for room and L0 depth do ease once it sheds tablets.
- **Pacing closes when its commits leave.** `run_group` with nothing pending (the paced commits parked or forwarded by a tablet change) ends the pacing span and its timer, as it already ended the room wait: left open, a shard with no writers read stalled, and so hot (the review's (A)).
- **A shard reads stalled when its writers stalled on at least 3 of the last 10 passes.** Each balancer pass records one bit, whether a wait for room or L0 pacing began or was open since the last pass; the term is 1 when at least `PACK_STALL_PASSES` (3) of the last `PACK_STALL_WINDOW` (10) bits are set, else 0: about three stalls a second, or one wait spanning 0.3 s, at the base interval. It is published as is, so the hot test and the shrink rule read a count, not a moving average's tail (ctr274's review of build 5: a 10-pass window smoothed to 0.893 was one pass short of hot); only the busy sum smooths it. A stall's length is the writers' latency, not the shard's load: on the fraction alone the buffered riders row (7,000 short stalls, 11% of the top shard's time) spread to five shards with 26–30% of the commits on one, and pass by pass the few stalls a second its shards took read at about half (perf2's trace: the top shards' stall terms at 0 on 99% of passes). One stall every ten passes is not capacity (a light store with one burst stays packed).
- **A stall-driven growth holds.** The active shards a stall-driven growth reached (the hot shard's stall term above its turn busy) stay active while the store still writes at least half of what it did then: the shards it spread to run cheap turns once their writers stop stalling, so the busy sum alone would call for a shrink after 50 passes, the stalls would come back, and `k` would swing between the two (the review's oscillation risk; on the AX102 `k` went 9 → 7 → 10 in 17 s with the busy sum flat). The hold clears with the writes, as packing's own gate does.
- **The first shrink from the unpacked start waits for a slow-average window** (#734). From open, the active shards shrink only once the store has written on 300 balancer passes (30 s at the base interval); every shrink then needs D217's 50 passes of the light condition as before. A load's phases (a load, a settle, a warm-up) dip between them for a few seconds, and a pack on a dip moves every tablet twice, the second time while the load is measured: on the AX102 the dip packed 16 shards to 2 at about 21 s (5.5 s before the ramp guard) and D251's regrowth then moved tablets back out until about 90 s, a no-riders put p99.9 of 290–362 µs with 48–54 moves in the measured phase against 73 µs with 27 (perf2's three runs; reads flat at 90–96). A light store still packs, 30 s in.
- **No shrink while the load is still ramping** (#734's other half). A light pass on which the fast write average (D217's) is above 1.25× the slow one (D224's) does not advance the shrink count; a hot, busy or stalling pass (any active shard's stall term at or above 0.1: it is no light pass whatever the busy sum reads) resets it, ramping or not (a count carried across a bursty heavy load's bursts would shrink and grow in a slow cycle, ctr274's review); past 600 ramping passes in a row (60 s) the count runs anyway. A periodic batch writer reads as ramping after every batch, so a reset instead of a pause never let a 1–2 Hz writer pack; with the pause it packs on its non-ramping passes. On the AX102 a write lull in the middle of a 16 GiB load (the loader's writers waiting on room, writes 2,479 against 10–48K around it, busy 0.27) completed a count the ramp had let accrue and D217 shrank 16 → 2 mid-load (8.8× against 6.7×); the stalling reset stops that. One-shard-at-a-time shrinks were tried and dropped: they pack a light load over a minute on 16 shards.
- **A stall-driven growth within a minute of a shrink, with the store writing at least twice what it did at the shrink, undoes it in one step.** The load came back and the shrink was wrong; one shard per ten passes took most of a 16 GiB load on the AX102 to climb back from 2 to 16 (the stall-indicated count under-reads there: the shards read hot one at a time). The growth goes straight to the count before the shrink. A stall at the same rate grows one step as usual (ctr274's review: a packed light store with one burst must not go 1 → 4).
- **A stall-driven growth repeats while the hot shard has tablets to shed** (#734's second half). D251's cooled check (another growth only once the hot shard's fraction fell 2%) holds a thread-saturated hot spot to one growth; a stalled shard's fraction stays at 1 however much it sheds, and on the AX102 a load cut to 3 shards regrew one shard per 20 s. A stall-driven hot shard with more than one tablet grows `k` on every 10 passes; one unsplittable tablet is held as before.
- **The floor expires after a quiet window.** Besides the write-rate drop, the floor releases after 300 balancer passes (30 s at the base interval) with no active shard stalling: the stall's cause may go away with the load unchanged (a snapshot released, the pool caught up; ctr274's review). A floor set again within one window of an expiry is the same cause coming back and doubles the next window, up to 16× (8 min), so a cause that comes and goes does not reshuffle the store every half minute; a floor set later, or one released by a write drop, starts from the base window again, so four ordinary episodes do not pin every later transient stall for 8 minutes.
- **Nothing else moves.** Flush and compaction stay on the dedicated threads (D252); the pacer, the room wait and the pickers are unchanged. Application-owned shards count no turn time, so they count no stall time either and stay unpacked, as before. **With `compaction_cores(0)`** (flush and compaction on the shards) the term is active too, a behaviour change from D248: a shard whose writers stall behind its own slices now reads hot by that as well as by its turns. D248's packing check is part of the acceptance for it.
- **The trace names the driver.** `PIGEONHOLE_TRACE` prints every change of the active shard count with the old and new counts, the busy sum, the floor, the write rate and which rule drove it (the busy sum, a saturated thread, stalling writers, a shrink, the stall floor), every balancer pass of shard 0 (the busy sum, the hottest shard, the grow and shrink counters) and every shard's measured terms, so a box run can read `k` over time and why it moved.

**Why** (the 0.3.0 gate's cold-get step and perf2's box traces, `.coord/perf2-d252-uring/fable/`, 2026-10-15):
- With flush and compaction on the pool (D252), a 16 GiB random load wrote 44–51× its data and took 745–845 s at 4, 8 and 16 compaction threads, against 8× and 120 s with them on the shards. The count did not matter, and the io_uring stall (#729) was already fixed in that build.
- The traces showed why: packing kept the table on one or two shards. At ct 4 shard 0 owned 86 of 117 tablets and ran 241 of 334 compaction jobs (perf2's metrics run: 70 and 63 tablets on two shards, 18,283 forced room freezes against 45 size freezes on shard 0, 3,444 write stalls for 62 s); at ct 0 the tablets spread 10–15 per shard. Packing grows the active shards when a shard reads hot by turn busy and sync utilization, and D252 took flush and compaction, the bulk of a loaded shard's CPU, off its thread: a shard carrying the whole load runs cheap turns and reads idle.
- One arena (64 MiB) shared by 86 memtable slots never lets a memtable reach its freeze size; every commit waits for room, and with the last flush long done D124's room freeze forces the largest open memtables, dozens of sub-megabyte ones, into L0 (the ~150 KB L0 files, 55,600 of them against 893). One compaction at a time per shard across 86 always-due L0s then starves L1→L2 (2 jobs against 41), L1 grows, and every L0→L1 rewrites it.
- A shard whose writers wait is hot in the only sense packing needs: more shards would take the load. Counting the stall time restores the spread D252 removed without putting any work back on the shard thread, so D252's tail gains stay.

**Tests:**
- `tablets.rs` `packed_tablets_spread_again_when_the_shard_stalls_for_room`: packed onto shard 0 with every thread reading idle (the busy hook at 0), a load whose batches overflow shard 0's 4 MiB arena with the simulator's I/O deferred makes its commits wait for room while the clock advances; within 300 passes shard 0 stops holding every tablet and the active count passes one. Without the stall term it holds all four after 300 passes with no change.
- `a_stalling_shard_is_hot_even_when_the_busy_sum_is_low`: two active shards whose busy sum is 0.65 (under the 0.75 spread threshold), one with idle turns but stalling writers, grow the active shards to three: the hot test's stall term alone.
- `a_stall_still_open_at_the_balancer_pass_counts`: a pass taken while the commits still wait reads a stall fraction above zero (crediting the wait only when it ends would read zero, a pass late).
- `the_active_shards_a_stall_spread_to_hold_while_the_writes_go_on`: after a stall-driven growth, 120 passes of the same load with every thread 5% busy and no stall keep the active shards at two or more (without the floor they shrink to one after 50).
- `pacing_ends_when_a_tablet_change_takes_its_commits`: two tablets on one shard, one's L0 held at the pacing depth by a held compaction, paced commits to the other, and a move of that other tablet while the first keeps the pacing score; once the compaction ends, ten idle passes later the shard's stall fraction is under 0.1. It checks the property, that a pacing span never outlives its writers across a tablet change, not the empty-pending branch itself: parking and forwarding happen at routing, before a member enters the queue, and the room wait's refusals sit inside admission after the pacer's check, so no sequence from the public API empties the queue while pacing is open on the simulator. The branch's close is kept as a guard.
- `the_active_shards_a_stall_spread_to_hold_while_the_writes_go_on` runs its 120 held passes with 8 KiB rows at the same row rate: no shard stalls on one shard or four, so only the floor keeps `k` up.
- With the stall hook (`Engine::set_shard_stalled`, a chosen stall fraction, as `set_shard_busy` is for turns): `no_shrink_while_the_load_is_ramping` (four shards settled at 30% busy, past the first-shrink window, hold at four through 80 passes of rising rows, then shrink once the rows hold steady); `a_stall_driven_growth_repeats_while_the_shard_has_tablets_to_shed` (a packed shard reading fully stalled takes `k` past two, where the busy sum alone stops); `the_stall_floor_holds_under_the_same_rate_and_releases_when_it_drops` (ctr274's scenario: `k` ≥ 3 holds for 100 passes with the stall gone and every thread 5% busy, and at a quarter of the rate `k` returns to 1); `the_stall_floor_expires_after_a_quiet_window` (the same hold, 250 passes, then `k` returns to 1 past the 300-pass window). `periodic_batch_writers_still_pack` (four shards 10% busy, a batch every fifth pass and nothing between: packed within 600 passes, where a reset of the shrink count on every ramping pass never packed) and `the_floor_backoff_resets_after_a_quiet_episode` (a second stall episode more than a window after the first's expiry releases after the base window, not the doubled one). `stalls_on_three_of_ten_passes_read_as_a_stalled_shard` and `a_stall_every_ten_passes_does_not_read_as_a_stalled_shard` (a packed shard waiting for room on every third pass grows the active shards; on every tenth it stays packed through 150 passes), `a_busy_pass_during_a_ramp_still_resets_the_shrink_count` (40 light passes, three busy and ramping passes, 40 more light passes leave the active shards at four) `a_stalled_pass_resets_the_shrink_count` (40 light passes, one on which shard 0 reads stalled, 40 more leave them at four) `a_stall_soon_after_a_shrink_undoes_it_in_one_step` and `a_stall_at_the_same_rate_does_not_undo_the_shrink` (packed from four onto one at 80 rows a pass, a stalling shard at 240 rows a pass takes the active shards straight back to four; at 80 it grows to two), `stalled_shards_weigh_in_the_busy_sum` (two stalled shards size the first growth to four) and `a_load_that_only_ramps_still_packs_after_the_cap` (rows rising 0.4% a pass hold four shards for 600 passes, then the shrink comes). Each of the first three, the floor test, the open-span test, the ramp test, the backoff test, the window test and the hot-reset test fails with its rule removed.
- With the busy hook alone: `a_dip_between_phases_does_not_pack_an_unpacked_store` (four shards 60% busy for 100 passes, 10% for 100, 60% for 100: the active shards stay at four through the dip, where D217's 50 passes packed them to one) and `a_light_store_packs_after_the_first_window` (four shards 10% busy hold at four through 250 passes and have packed by 400). `the_first_shrink_window_restarts_on_a_reopen` (a light store packed onto one shard, closed and reopened on the same four shards comes back spread, holds at four through 250 writing passes and packs by 400: nothing persisted skips the window, ctr274's ask) and `an_idle_store_stays_unpacked_and_does_not_count_toward_the_window` (writes under `balance_min_writes` for 1,000 passes change no tablet and leave the active shards at four, and the window then runs from the first counted pass; a tablet written on no pass is D224's cold consolidation, not packing). The dip test fails with the first-shrink window at 50 passes; the idle test fails when every pass counts.
- The existing packing tests (light writes pack, a busy shard spreads, the slot floor, D248's sync utilization) are unchanged and still pass: a load that never stalls measures as before.

**Acceptance (AX102, perf2):**
- coldget on 03e643ce (the first cut): 8 GiB 6.8× / 76 s (ct 0: 7.2× / 96 s; before D255 with the pool: 8.3–10.4× / 90 s at 8 GiB, 44.7× / 823 s at 16 GiB), tablets 5–25 per shard over all 16; 16 GiB 7.7× / 139 s (ct 0: 8.0× / 120 s), L1→L2 68 jobs. The riders row at default 366–389K, p99 118–121 µs, 13 shards active (bcea95e2 371K); no riders buffered 1,095K at p99 45 µs (D252's gain kept).
- **The buffered riders row spreads to only 4–5 shards on every build, and on main** (812K there; 762–814K here). perf2's trace of it settled why: `k` reaches 9 by D251's thread-saturated rule (shard 0's turn busy 0.96–0.99; its own stall term is near 0, the thousands of write stalls are on other shards), the mover moves one tablet to each newly active shard, then stops for the rest of the run with shard 0 holding 9 of the 16 tablets and 41% of the commits while three active shards stay empty. That is the write-skew mover, not packing, and not this decision: #735.
- The no-riders buffered row on the first cut with the ramp guard (af8b6da7): 1,195K, p99 41 µs, p99.9 84 µs, 25 write stalls, spread over all 16 shards (before D255: 1,120K, p99.9 106 µs, 1,464 stalls). The cut before it (a8bdd2ce) had a put-only tail (p99.9 532 µs, 7,486 stalls) from the early shrink holding the load on 5 shards; the ramp guard removed it.
- perf2's `k`-over-time traces of that row: on 03e643ce `k` went 9 → 7 at 86 s and back to 10 by 103 s with the busy sum flat at 3.2–3.4 (the thrash the stall floor removes). The same traces on main c843f200 before D255 show 16 → 2 at 5.5 s, about 35 s at `k` = 2, then +1 about every 10 s to 15 with no plateau: the slow start and the creep predate D255 and were filed as #734, which this decision absorbs: the first-shrink window keeps the initial `k` through the load and its warm-up, the ramp guard and the stalling reset keep a lull from packing a running load, and the repeated stall-driven growth takes a packed shard back out in steps larger than one.
- **The final cut (build 6, 58a840ae), the whole set on the AX102 (perf2):**
  - coldget 8 GiB ×2 and 16 GiB ×2: 6.4–7.2×, no change of `k` in any load (before D255: 44.7×).
  - the riders row: buffered 879–902K on all 16 shards, p99 64–68 µs (main 812K on 4–5; build 2's 798–814K); default 358–387K on 16 shards, p99 122–136 µs (main 398K on 13: with the early shrink gone the GroupSync row sits at D248's own packing level, sixteen shards each busy enough on sync utilization for D217 never to pack them; the 4–8% is the cost of smaller sync groups, accepted); no `Busy`, no hang.
  - `k` over five minutes of the measured phase, backup included: no shrink after the early one (which the ramp guard moves from 5.5 s to about 21 s, inside the load), buffered plateaus at 9–10, default at 16 from 92 s; the growths are D251's thread-saturated rule.
  - D248's check at `compaction_cores(0)`: default with packing 381K against 384K without (99%), p99 114–115 against 114–118 µs; the buffered row no longer packs at ct 0 and runs on 16 shards at 898–923K, p99 50–63 µs (main: 812K on 4–5 shards, p99 401–409 µs), the behaviour change this decision records for flush and compaction on the shards.
  - no riders, buffered: 1,071K, p99 47 µs, p99.9 117 µs on the first run with 15 splits and 48 moves (builds 3–5: 84–88 µs with 0–3 splits). perf2's three reruns with the move trace: the put p99.9 tracks the moves inside the measured phase (27 moves 73 µs, 48 moves 290 µs, 54 moves 362 µs; the reads flat at 90–96 µs). The ramp guard had moved the early 16 → 2 to about 21 s, into the dip between the load and the warm-up (busy about 0.8), D242's warm-up settles after 3.8 s, so the pack and D251's regrowth to about 90 s landed in the measured phase. The first-shrink window (above) is the fix; its acceptance is the set below.
- **Build 7 (cce856d3, the first-shrink window) on the AX102 (perf2):** no riders buffered ×3: put p99.9 58 / 99 / 181 µs with 24 / 36 / 60 moves in the measured phase, reads flat at 95–97 µs, 1,108–1,165K. The window moved the drop, it did not remove it: traced, `k` went 16 → 2 at 30.5 s (D217, busy sum 0.81), then 2 → 4 at 38.6 s and 4 → 6 at 44 s by D251's thread-saturated rule, back toward 16, with 18 moves in the 30–40 s bucket; the measured phase starts at 20–28 s. The busy sum is not additive on this load: the shard threads spend 0.73 µs an op at `k` = 16 and 1.8–2.3 µs an op at `k` = 2–4, so D217's projection from the spread cost finds the load fits on two shards every time its count runs, and the regrowth moves every tablet back. Main's own figure on that row is p99.9 106 µs (its drop at 5.5 s and the creep back to 15 over two minutes). The rest of this decision's set held on build 7: coldget 8 GiB 7.0× / 72–76 s and 16 GiB 7.2× / 131–134 s with no change of `k`; the riders row buffered 823K (p99 67 µs; build 6's pair 879–902K, main 812K, inside the spread every build showed) and default 359K (p99 130 µs, build 6's level), 16 shards active on both. The remaining no-riders cost is #734's, reopened with these runs: the candidates are counting the pool's flush and compaction time toward the tablet's shard (D252 took that time out of the busy measure) and a floor from a thread-saturated growth, as the stall-driven growth already sets.

**Follow-ups (not in this change):** a compaction job keeps the view it started with, whose readers pin the chunks of every memtable flushed meanwhile, so room returns late under back-to-back compactions; D124's room freeze takes half the arena across however many small slots (a floor per slot would keep L0 files larger); L1→L2 can starve behind always-due L0s on a shard with many slots.

*History: amended by [D256](#d256), 2026-10-15: the busy measure's turn term becomes turn + spin + pool (the stall term and the hot test unchanged), and a thread-saturated growth sets the stall floor.*

<a id="d256"></a>
## D256 — Packing's busy measure counts a shard thread's spin and the pool's work for the shard, and a thread-saturated growth sets the floor (owner decision, 2026-10-15; runtime, engine, pigeonhole, #406, #734; amends D217, D251, D255)

**Decided:**
- **Two terms add to the turn term.** A shard's balancer measures its busy fraction as the largest of three things (D217, D248, D255): the sum of its thread's turn time, its thread's spin time (D198: after a handled message the thread polls for the spin window before parking, and a shard whose next message arrives within that window never parks: its clients keep it awake) and the pool's slice time for the shard's own tasks (its flushes and compactions on D252's dedicated threads, which ran inside its turns before D252); the sync utilization; and the stall term. The pool term is time on the shard's behalf, not CPU: a slice's wall time, including the I/O waits inside it and whatever other completions the pool thread reaps while it waits. The sum may pass 1 (two pool threads serving one shard at once), and a long background catch-up (an L1→L2 backlog after a bulk load) keeps `k` up under a light foreground load until it ends. D251's hot test stays on the turn and the stall terms: a shard kept awake or served by the pool is not a saturated one; the sum sizes `k`, the hot test grows it.
- **The runtime counts both.** The shard thread adds each poll's time to `Signal::spin` beside its turns in `Signal::busy` (on the VFS clock, as the turns: a simulated clock does not move while polling and counts nothing; a skipped poll, the window zero or the backoff, adds nothing). A task handed to the pool carries the signal of the shard that spawned it (`PoolTask`), and the pool thread adds each slice's time to that shard's `Signal::pool_busy`. `Submitter::spin_nanos` and `Submitter::pool_busy_nanos` read them; `ShardStats::spin_time_nanos` / `pool_busy_nanos` and `EngineMetrics::shard_spin_time_nanos` / `shard_pool_busy_nanos` (the public `Metrics` too; "time", since `shard_spin_nanos` on the options is the window) show them beside `busy_nanos`, whose meaning (turns only) is unchanged.
- **A thread-saturated growth sets the floor** D255's stall-driven growth sets: the active count it reached holds while the store writes at least half of what it did then, and expires after a quiet window, a pass with a saturated or a stalling shard being not quiet. The shards it spread to run cheap turns, so the busy sum alone would shrink the store back after 50 passes and the saturation would return (on the AX102 a 16 → 2 shrink was followed by 2 → 4 → 6 → … → 16 by this rule, a tablet moved twice each).
- **Application-owned stores count nothing**, as before: no turns, no spin, no pool, so they stay unpacked.
- **What "light" now means.** Below about 10K messages a second per shard a load still packs as D217 did; above it the spin term sizes `k` by message rate, about one active shard per 10–12K shard messages a second (ctr274's model of the term alone under Poisson arrivals: 20K → 2, 50K → 4, 100K → 8, 300K and up → 16; an upper bound, since the idle spin backs off after misses). A single fast client at 30K buffered commits a second keeps about three shards where D217 packed it onto one: the owner's trade. Measured on the AX102: 2 clients (231K) settle on about 6 shards, 4 clients (400K) on about 8, 16 clients (1.1M) on 16.
- **Nothing else moves.** D255's stall term, its stall floor, its first-shrink window, its ramp guard and its shrink undo stay as they are; whether the window and the undo are still needed with the spin term is judged on the AX102 afterwards.

**Why** (perf2's per-thread CPU over the measured phase of the no-riders buffered row on #730's build 7, `.coord/perf2-d252-uring/d255g/`, 2026-10-15): at 1.1M ops/s over 16 shards the balancer read the busy sum as 0.81, D217 concluded the load fits on two shards, shrank 16 → 2, and D251's rule grew it back within ten seconds, every tablet moved twice and the put p99.9 tracking the moves (58 / 99 / 181 µs with 24 / 36 / 60 moves in the measured phase, #734). The same phase showed the 16 shard threads at 4.68 cores of CPU and the 4 pool threads at 0.31. The gap between 0.81 and 4.68 is the spin: a message every 14 µs keeps a shard polling (50 µs window) the whole time, which turn busy does not count, so a shard burning a core read as 5% busy. The pool's 0.31 cores is small on this row but is the same gap in kind, and larger on compaction-heavy loads. With the spin counted the no-riders row reads about sixteen shards' worth at k = 16: no first shrink and no regrowth. The floor from a saturated growth stops the shrink-and-regrow cycle wherever a shrink does happen. Packing's purpose (D217) is to let shards that would otherwise sleep go idle; a shard its clients keep awake has no idle time to give, and the busy sum then reflects the threads a load really occupies, not the work inside their turns. Considered and not taken: a trial shrink with an immediate restore (the full moves once per open, at the load's start); a shrink threshold from the measured packed cost (only measured once packed); a per-shard CPU reading from the OS (not portable, and the spin is exactly the part a measure of useful work would exclude).

**Tests:**
- `runtime/tests/modes.rs` `pool_slices_count_to_the_spawning_shard` (a pool task's three 1 ms slices on the simulated clock show as shard 0's pool busy, none of shard 1's, and not as its turns) and `a_shard_counts_its_spin_before_parking` (after a handled message on the real clock, `spin_nanos` rises and `busy_nanos` keeps its meaning).
- `engine/tests/tablets.rs` `pool_work_counts_toward_the_busy_sum` (packed onto one shard with every thread 10% busy, a pool term of 1.5 on it grows the active shards to three or more within 100 passes), `a_shard_kept_awake_by_its_clients_counts_as_busy` (four shards settled, each 5% in turns and 90% in its spin, hold at four through 150 passes and pack once the spin stops), `a_saturated_growth_holds_while_the_writes_go_on` (a thread-saturated growth's count holds through 100 passes at 5% busy and releases at a quarter of the write rate). Each fails with its term or the floor removed (mutations M20–M22 beside D255's).
- Real counters, not the overrides (ctr274's review): `engine/tests/it/spin_pool_terms.rs` (engine-owned on real files with one compaction thread: after commits and a flush the balancer's published busy exceeds its turn-only fraction, read through the `shard_busy_terms` hook, and both counters are above zero; with the counter reads zeroed the two fractions are equal, mutation M23) and `pigeonhole/tests/api.rs` `spin_and_pool_time_are_counted_on_an_engine_owned_store` (the public `Metrics` and `ShardStats` carry both).

**Acceptance (AX102, perf2, on ea0b5c8e, 2026-10-15; the columns busy / pool / spin are each counter's rise over the measured phase divided by its length, in shards' worth):**
- **No riders, buffered, 16 clients ×3:** 1,092–1,127K, p99 44–46 µs, p99.9 98–101 µs; moves 3 / 3 / 0 and splits 2 / 2 / 0 in the measured phase (build 7: 24–60 moves), 0 write stalls, all 16 shards active throughout: the drop and the regrowth are gone. Terms: turn 1.73–1.76, pool 0.21–0.23, spin 4.71–4.73, sum 6.68–6.69. The spin term reads 4.7 shards' worth, not 16: the idle spin backs off after misses, so the shards park about 70% of the time; 6.7 against the 0.81 before is what holds `k`. The put p99.9 is 108–112 µs (main 106; #730's builds 3–5 84–88 µs with the load packed onto 4–5 shards): with no moves to blame, a commit landing on a parked shard pays its wakeup at the tail, the trade this decision records showing where it does (#738, Phase 4). Reads flat at 90–93 µs.
- **Coldget:** 8 GiB 6.6× / 105 s, 16 GiB 7.0× / 150 s, no change of `k` in either (build 7: 7.0× / 76 s, 7.2× / 134 s).
- **The riders row, two runs each:** buffered 789–796K, p99 85–90 µs, put p99.9 378–440 µs (builds 6 and 7: 823–902K at p99 64–68 µs; main 812K); default 346–357K, p99 136–143 µs (builds 6 and 7: 358–387K at 122–136 µs; level). Both on 16 shards with 0 stalls and 0–6 moves. The buffered row's p99 shift of about 20 µs is real (two runs agree) and is the thin-shard wake cost of the no-riders tail showing at p99: all 16 shards active at a busy sum of 5.7, parked most of the time, so a commit pays the wakeup (#738). On the GroupSync row the spin term is about 1 shard's worth (the shards wait on syncs, not polling), the sum 3.0 mostly turn busy, and the change is small.
- **Mid-rate rows (plain ycsb-a buffered, fewer clients):** 4 clients 400K on about 8 shards (busy sum 3.50: turn 0.69, pool 0.11, spin 2.69), p99.9 42 µs; 2 clients 231K on about 6 shards (sum 2.27), p99.9 31 µs. Packing settles where the model above puts it, with low tails.
- **D248's packing check at the 16-client rate (buffered):** ycsb-a 1,122K (main 812K on 4–5 shards), time-series-ttl 1,104K, ycsb-f 544K, all on 16 shards with busy sums 5.4–6.7 and 0 stalls. "Packing still packs" now holds for light loads (the mid-rate rows), not for these: they read heavy, as they are, and throughput is up or level.
- **Traced runs cannot judge `k`:** the trace slows a run about 3×, the busy sum then reads about 1, and the early 16 → 2 fires after the 300-pass window as before; the untraced runs' move counts (0–3) are the signal.
- **`placement --offered-rate 20000` and `50000`, untraced:** 16 and 15 shards kept taking writes with no tablet change over 60 s, on every build: the placement runner (D231's spread check) turns packing off on purpose (`run_placement` sets `no_packing`, since packing would keep a light load on few shards), so these rows measure nothing about `k`. The light-load scale is measured by the mid-rate ycsb-a rows above (2 clients on about 6 shards, 4 on about 8); a rate-limited ycsb-a or a placement run with packing kept on, plus a `k` gauge in the metrics, is the follow-up measurement for the model's 20K and 50K points.

*History: amended by [D257](#d257), 2026-10-19: the spin term is dropped from the busy measure (the counters and metrics stay). The 0.3.0 gate on f61510dd found it spreading one client over 5–16 shards (ycsb-a −28% at one client): a thin shard spins after every message, so the term grew with the spread it justified. The commits in flight replace it; the pool term and the saturation floor stay. "What light now means" and "the owner's trade" above are superseded.*

<a id="d257"></a>
## D257 — Packing sizes the active shards by the commits in flight: one shard per 0.75 concurrent client commits, and the spin term goes (owner decision, 2026-10-19; engine, pigeonhole, bench, #406; amends D217, D251, D255, D256)

**Decided:**
- **The signal is the store's concurrency, `C`:** the mean number of client commits in flight over a balancer interval. Each shard adds the nanoseconds from a commit's submit (`submitted_at`, the client's clock read the commit already carries) to its reply, committed or failed, to a new per-shard counter `ShardMetrics::commit_inflight_nanos` at the two places that already compute that span for the latency histogram: the single commits a group finishes and the cross-shard commits the shard coordinated. A cross-shard commit counts once (its coordinator, after any retries; forwards and retries keep the client's `submitted_at`); PREPAREs, participants' COMMIT records and reads count nothing. Failures that reply before the shard settles the commit count nothing either: a refusal, a parked commit's `Busy` timeout, a close, an `OutcomeUnknown` from a failed group write. Those are rare and the error is toward fewer shards; a commit the shard fails at validation or application (a conflict, a predicate error, a record too large) counts like a committed one. Per pass the balancer takes the counter's rise over the interval, which by Little's law is the mean number of commits in flight at the shard, smooths it as it does busy (weight 0.2) and publishes it (`LoadSlot::inflight`); shard 0 sums every shard's into `C`. Nothing on the client's path, no new clock read, one `Relaxed` add per completed commit on the shard thread.
- **The shards it calls for:** `k_c = round(C / PACK_CONCURRENCY)`, `PACK_CONCURRENCY` = 0.75, at least 1. `want = max(ceil(B / 0.5), k_c)`, then the slot floor and the stall or saturation floor as before. Growth (10 passes, as D217) when `B / k > 0.75` **or `k < k_c`** or a shard is hot (D251, D255, unchanged). Shrink (50 passes) only when `B / (k − 1) < 0.5` **and `k > k_c`**, no hot or stalling shard, not ramping; to `want.min(k − 1)` as before, so one client goes 16 → 1 in one step after D255's first-shrink window.
- **A shrink from all `n` shards does not wait for D255's window when the concurrency has settled** (coordinator, 2026-10-19): shard 0 keeps a slow average (`SLOW_ALPHA`) of `C` beside the fast one, and once both have called for the same `k_c` for 50 passes in a row (and `C` reads above 0: the simulated clock and application-owned stores settle nothing; an instant of agreement, as when the fast average crosses the slow one on its way back up after a dip, is not enough) a pack from `k` = `n` decides on `PACK_GROW_PASSES` (10) light passes and counts through a write ramp. That is the first pack from the unpacked start, and equally a pack after a burst grew the store back to every shard (ctr274's review: there is no once-only flag; a burst's one-step growth to `n` and the lull after it shrink about 20 s later, the 50 agreeing passes and the 10; a lull after sixteen clients about 29 s later, as the slow average remembers them). Shrinks from fewer than `n` shards keep the 50 passes. The gate's one-client rows load for 4–13 s and warm up for 2–5 s (D242's 2 s quiet) before a 10 s measured phase, so the 30 s window, a 50-pass count restarting after the settle gap and a cold start's ramp guard (the slow write average needs about 16 s from 0; time-series-ttl's warm-up read as ramping) each put the pack inside the measured phase, with #734's moves: locally (small scale, 60 s) the pack landed 9 moves into it. A ramp fools the busy sum, which reads a load's start as light; it does not fool the commits in flight, which read one client as one client at any rate. Shrinks from fewer than `n` shards keep the 50 passes and the ramp guard. A single-threaded bulk load now packs about 6 s in (the gate's loads are single-threaded), where 234c5c2f packed it at about 5 s by the busy sum; a heavier phase after it regrows at once and D214 moves the tablets out one per dwell, inside the warm-up where it fits (13 tablets on ycsb-a), and the stall floor still spreads a loader that waits for room. A dip after a heavy phase still waits: the slow average remembers the phase for about the window (from 16 clients it reads above one shard's worth for some 240 passes), and busy-driven shrinks keep the window.
- **The busy measure drops D256's spin term:** `B = Σ max(turn + pool, sync utilization, stall term)`. The runtime keeps counting the spin (`Signal::spin`, `ShardStats::spin_time_nanos`, `EngineMetrics::shard_spin_time_nanos`), the balancer traces it beside its terms, and nothing sizes `k` by it. D256's pool term, its saturation floor and D255's stall term, floor, undo and ramp guard stay as they are.
- **Why `round` and 0.75.** A lone pure writer has `C` → 1 and stays on one shard, where a ceiling would give it two; two clients at `C` ≈ 1.5 get 2; sixteen ycsb-a clients, whose gets take about a quarter of their loop (`C` ≈ 12), get 16. The constant is the knob if the AX102 reads `C` differently from this estimate.
- **The demand side and the capacity side.** `C` is what the clients can use: `k` above `k_c` only adds a wake per write on thin shards. The stall and saturation terms are what the store needs: their growths and floors are not held to `k_c`, so a single-threaded loader waiting for arena room still spreads (coldget keeps its write amplification), and a saturated shard thread still sheds.
- **Exposed:** `ShardStats::commit_inflight_nanos`, `EngineMetrics::shard_commit_inflight_nanos` and the public `Metrics::shard_commit_inflight_nanos`; the bench's per-shard `ShardShare::commit_inflight_nanos` (its rise over the measured phase divided by the phase's length is the shard's mean commits in flight, summed the store's `C`); the balancer's pass trace prints `C` and `k_c`, and a change of `k` names the commits in flight when they drove it.
- **Application-owned stores** count the span too (the shard's clock reads), but their busy sum is 0 and packing never acts on them, as before. On the simulated clock the span is 0 unless a test moves the clock between a submit and its reply, so the deterministic harnesses keep D217's behaviour: `k_c` = 1 only adds nothing and gates no shrink that would have happened.

**Why** (perf2's read of the 0.3.0 gate on f61510dd, 2026-10-18, `.coord/inbox/done/20261018-235234-perf2.md` §1): D255 and D256 spread a **single** client over 5–16 shards (1–2 on 234c5c2f), and the count varied run to run. ycsb-a at one client fell 180K → 130K ops/s (−28%), put p50 4.6 → 9.4 µs, shard parks 10K → 636K; time-series-ttl −19%, ycsb-f −15%; ycsb-b and ycsb-d p99 followed the shard count (14 µs at 5–7 shards, 30 µs at 15–16). One writer with one commit in flight gains nothing from a second shard and pays a wake per write on a thin one. The spin term read it as heavy load: a thin shard polls for its window after every message, so at one client over 13 shards each read about 0.5 spin and the sum 6.5 shards' worth, and the spread justified itself. Concurrency does not have that property: for `t` closed-loop clients `C ≤ t` whatever `k` is. The owner asked for packing driven by it, with the 16-client rows keeping D256's gains (no riders 1.1M on 16 shards, coldget ~7×, the riders rows).

**Expected on ycsb-a buffered** (the owner's four points; `C` ≈ `t` × the put share of a client's loop):

| clients | `C` | `k_c` | busy `want` | `k` | D256 |
|--:|--:|--:|--:|--:|--:|
| 1 | 0.5–0.7 | 1 | 1 | 1 (time-series-ttl's lone writer `C` ≈ 0.95 → 1; its slot floor gave 2 on 234c5c2f) | 5–16 |
| 2 | 1.2–1.5 | 2 | 1 | 2 | ~6 |
| 4 | 2.5–3 | 3–4 | 2 | 3–4 | ~8 |
| 16 | 11–13 | 15–16 | 4 | 15–16 | 16 |

A durable single writer: sync 1.0 → busy `want` 2, `k_c` 1 → 2 (D251's guard holds). GroupSync 16-client riders: `C` ≈ 16 → 16, unchanged.

**Considered and not taken:** a sampled in-flight count (an instant reads 0 or 1 at one client; the integral averages every commit of the pass); the open time at the shard without `submitted_at` (a buffered commit's span is mostly the thread hop, which the shard cannot see: it read 0.2 of a client); a client-side atomic per commit (a cache line bounced among the clients of a shard on the measured commit path); keeping the spin term under a `k_c` cap (a cap still needs its own shrink rule and leaves the sizing to a term that grows with the spread it drives).

**Tests** (simulated, the `set_shard_inflight` override beside the busy, stall and pool ones; each fails with its rule removed):
- `concurrent_commits_hold_the_active_shards`: four shards settled, each thread 5% busy with 0.75 commits in flight each (3 over the store), hold at four through 150 passes and pack once the commits in flight stop (D256's kept-awake test, with the spin replaced by the concurrency).
- `a_lone_writers_commits_in_flight_pack_to_one_shard`: one writer's worth (1.0 over four shards) packs to one, where a ceiling keeps two.
- `concurrent_commits_grow_a_packed_store`: packed onto one shard at 10% busy, 3 commits in flight take `k` to 4 within 100 passes.
- `a_stall_driven_growth_is_not_held_to_the_commits_in_flight`: packed, 0.9 in flight, writers stalling: `k` still grows.
- `a_concurrency_driven_first_shrink_does_not_wait_for_the_window`: one client's worth over four spread shards packs before 290 passes, where the busy sum alone waits for 300; `a_concurrency_dip_after_a_heavy_phase_does_not_pack_an_unpacked_store`: three commits in flight for 200 passes, then 0.4 for 50, hold at four.
- Real counters (`spin_pool_terms.rs`): one blocking client reads at 0 < `C` ≤ 1.05 and the counter above zero; the same client's cross-shard commits over two shards read 0 < `C` ≤ 1.05 over the store with the counters above zero (`one_clients_cross_shard_commits_read_as_one_commit_in_flight`, which fails without the coordinator's count: the participants count nothing); a hundred transactions that fail validation (`Conflict`) raise the counter (`failed_commits_count_their_time_in_flight`, which fails when only committed singles count). The public `api.rs` metrics test checks `shard_commit_inflight_nanos` and the per-shard stat agree.
- D217's, D248's, D251's, D255's and D256's pool and floor tests pass unchanged (`C` = 0 on the simulated clock: `k_c` = 1).

**Acceptance (AX102, perf2's A/B of ed5ee0ba against main 305e594c, 2026-10-19, `.coord/inbox/done/20261019-050430-perf2.md`; 3 runs each, sides alternated, medians; `k` = shards with any commit / with ≥ 1% of the commits in the measured phase; `C` from the per-shard `commit_inflight_nanos`):**

| row | main ops/s | D257 ops/s | Δ | main `k` | D257 `k` | `C` | write p50 µs | write p99.9 µs |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| ycsb-a t=1 | 132K | 165K | +25% | 14 | 4/3 | 0.36 | 9.41 → 4.67 | 19.2 → 14.9 |
| ycsb-a t=1, 60 s | 134K | 158K | +18% | 11/9 | 4/3 | 0.33 | 8.13 → 4.70 | 16.9 → 14.1 |
| ycsb-a t=2 | 243K | 293K | +21% | 16 | 3 | 0.65 | 9.02 → 4.89 | 20.6 → 15.6 |
| ycsb-a t=4 | 456K | 485K | +6% | 16 | 5 | 1.15 | 8.51 → 5.09 | 27.4 → 16.4 |
| ycsb-a t=16 | 1166K | 1275K | +9% | 16 | 9 | 4.82 | 8.00 → 7.20 | 105 → 43 |
| time-series-ttl t=1 | 170K | 223K | +31% | 16 | 2 | 0.37 | 8.96 → 4.61 | 17.7 → 13.6 |
| ycsb-f t=1 | 70K | 75K | +7% | 11/10 | 4 | 0.38 | 21.1 → 19.5 | 48 → 40 |
| no riders t=16 | 1098K | 1122K | +2% | 16 | 16/13 | 4.57 | 8.45 → 7.55 | 112 → 62.5 |
| riders buffered | 770K | 884K | +15% | 16 | 10/9 | 3.54 | 11.58 → 7.84 | 436 → 80 |
| riders default | 389K | 386K | −1% | 16/14 | 16 | 11.56 | 57.85 → 57.85 | 397 → 436 |

Shard parks fell 650K → 98K at one client and 9.08M → 2.12M on no riders. coldget's 8 GiB load: 93 s at write amplification 7.09 against 92 s at 6.85 (one run each; not a signal). **Accepted** (the owner, 2026-10-19: merge on this A/B), with three readings recorded:
- **`C` reads about 0.35 per ycsb-a client, not the 0.5–0.7 estimated above** (a buffered put's span from submit to reply is about a third of a client's loop), so `k_c` is 1 up to two clients, 2 at four and 6 at sixteen, and binds only on riders default (`C` 11.6 → 16). Above `k_c` the busy sum sizes `k`: one ycsb-a client settles at 3–4 shards (the pool term and the thin shards' turn time, as the Mac pre-check's 2-not-1), two at 3, sixteen at 9, time-series-ttl at 2. The owner's one-client point (`k` = 1) is not met on ycsb-a, and costs nothing visible: put p50 is 234c5c2f's 4.6–4.7 µs and the row beats main by 25%; 8–9 moves still land in its measured phase (the shrink's last steps and D214's skew moves among 3–4 shards). `PACK_CONCURRENCY` stays 0.75: lowering it to make `k_c` ≈ `t` would force 16 shards at sixteen clients, where 9 measured faster with a 2.4× lower write tail.
- **The regrow after a packed load is real, once in three no-riders runs** (fix r3): the single-threaded load left the store on 4 shards, D242's warm-up ended at its 2.0 s minimum before the sixteen clients' growth had moved a tablet, and the 4 → 16 regrow ran inside the measured phase: 70 moves, 13 splits, write p99.9 424 µs against main's 112, row p99.9 142 against 101, throughput held at 1100K. The other two runs started on 8 and 12 shards with 6 and 41 moves and beat main. riders buffered r1 shows the same pattern smaller (60 moves, write p99.9 444, main's 426–455). The follow-up is below.
- **riders default's row p99.9 is +8%** (256–261 µs against 231–242) at identical p50 and `k` = 16; the only regression on the fix side, and within the shape's run-to-run range on main (its measured-phase moves were 8–10 against the fix's 1–2).

**Follow-up (the regrow):** the gate would hit fix r3's pattern at random, and a real application whose load jumps from a single loader to many clients regrows the same way. The plan is in the coordinator's inbox (fable252, 2026-10-19); the smallest change that removes the randomness from the gate and helps that application is preferred over a cap on how far a load packs.

*History: amended by [D262](#d262), 2026-10-19: a cross-shard commit counts its time in flight at every shard its round occupies (each participant adds the span from the client's submit to the decision it applies), so `C` is the mean number of commit rounds in flight; the gate's contended 16-client cross-shard row read `C` 8 at `k` = 16 and shrank to 13–15 inside the measured phase.*

<a id="d258"></a>
## D258 — The gate window trims the data file system before every step (coordinator decision, 2026-10-19; bench, #406; amends the Phase 3 gate procedure, D242, D243)

**Decided:**
- **Every step starts on a trimmed drive.** At full scale `run-window.sh` runs `fstrim -v` on DATA_DIR's file system (its mount point, from `findmnt -T`) before each step it runs; steps already done are skipped untrimmed. The trim is outside the step's time and its hang limit.
- **Logged, never fatal.** Each trim's output and duration go to the window's log (`-- trim before STEP: …`), and a line per step to `RESULTS_DIR/fstrim.tsv` (step, UTC time, bytes trimmed, seconds). A missing `fstrim`, a mount point not found, or an fstrim that fails is logged and the window goes on. The dry run (`--scale small`) doesn't trim.
- **Recorded with the machine.** `setup` writes the bytes the trim before it reported (`trimmed_bytes`) and the NVMe namespace's size and mapped part (`nvme_namespace`: `size_gb`, `used_gb`, `used_pct`, from `nvme id-ns`'s `nsze` and `nuse`) into `machine.json`. The drive may report `nuse` lazily: on the AX102, `nvme list` still showed 1.81 TB mapped right after a 1.5 TiB trim.
- **The quiet-machine check still holds.** fstrim waits in D state, which counts in the load average, so after the trim before `setup` the window waits up to 3 minutes for the 1-minute load to fall back under 1.0 before setup judges it.

**Why:** the data file system is mounted without `discard`. The gate's steps write and delete terabytes (2026-10-14c's cold-get alone wrote 2.9 TB), and an XFS delete without `discard` leaves those blocks mapped on the NVMe until something trims them. Before D258 nothing in the window did.
- **Gate 2026-10-18 (f61510dd):** the D213 group-commit row failed its p99 (222 µs, 5.69M cells/s, the engine's commit p50 in the 131 µs histogram bucket), and `all`'s inline group-commit rows were slow too (1.34–1.40M, p99 222–256 µs). 2026-10-13 through 2026-10-14c had measured 9.5–9.75M with the engine's p50 at 66 µs. The window started after about 40 minutes of other full-scale runs and their deletes.
- **perf2's bisect (2026-10-19)** found no slow commit: 0 slow rows in 96 over 175c0ffc..f61510dd, and about 140 inline rows that day on a trimmed drive were all fast, f61510dd's included.
- **perf2's arm T (2026-10-19, f61510dd)** re-mapped the namespace: 1335 GiB of incompressible data written with `oflag=direct` and deleted took it from 716.5 GB to 1.81 TB mapped. The fresh-process rows right after stayed fast (2.38–2.40M, engine p50 66 µs). `all-uring-1` then put its pinned inline row in gate 18's band: 1.44M, engine p50 131 µs, p99 219 µs, the day's only slow row. RocksDB was within ±2% on every workload, so the drive wasn't slower in general. `fstrim -v /data` then trimmed 1.5 TiB.
- That's one reproduction, so it suggests the drive's mapping state rather than proving it. The trim removes the variable from the gate either way: every window, and every step in it, starts from the same drive state, whatever the earlier steps or other users of the box deleted. The single-file 4 KiB fdatasync probe didn't move during any of this (59–63 µs, the slow row included), so it can't stand in for the trim or detect the state.

**Considered and not taken:** mounting with `discard` (a discard on every delete, inside the measured phases of the steps that delete stores); one trim at setup only (the window's own steps delete terabytes, and the slow rows came about an hour in); a probe that predicts the slow state (none found: the flush probe never moved).

<a id="d259"></a>
## D259 — The reproducibility check gives each latency an absolute floor: it fails only past both its relative tolerance and the floor (owner decision, 2026-10-19; bench, #406, #747; amends D243)

**Decided:**
- **A latency fails only past both.** `phdb-bench compare` fails a judged p50 only when it moved by more than ±20% *and* by more than 3 µs. It fails a judged p99 only when it moved by more than ±40% *and* by more than 6 µs. A move within either one passes.
- **The floors scale with `--tolerance T`** the way the p99's relative tolerance does: `T × 15 µs` at p50 and `T × 30 µs` at p99 (3 and 6 µs at the default 0.20). `Tolerance` carries them as `p50_floor_ns` and `p99_floor_ns`.
- **Unchanged:**
  - throughput has no floor and stays at ±20%;
  - p99.9 and max are reported, not judged;
  - D243's 10 s rule still decides which pairs are judged at all; a pair too short to judge gets neither tolerance nor floor.
- **In the report:** the Allowed column reads `±20% or ±3 µs` for a judged latency.

**Why:** gate 2026-10-19's reproducibility pair failed on one metric only: ycsb-f's Pigeonhole p50 at one thread, 10.2 against 12.7 µs. That is +25.2% against ±20%, but only 2.5 µs. The same row's p99 moved +9.2% and p99.9 +6.3%, and RocksDB's ycsb-f p50 moved −1.8%. At latencies of a few microseconds, a relative tolerance alone judges drifts too small to mean a different store. D243 made the judged runs long enough. D259 makes the judged move large enough.
- Re-checked with the floor, gate 19's `all-uring-1` against `all-uring-2` passes. Gate 2026-10-18's pair still fails on the same 9 metrics. Those moves were tens of percent at several µs, or throughput, so the floor doesn't hide real drift.

**Considered and not taken:** loosening the relative p50 tolerance (it would also loosen the long-latency rows, where ±20% is already µs-scale); a separate `--floor-us` flag (the floor scaling with `--tolerance` keeps one knob, as the p99's 2T does).

<a id="d260"></a>
## D260 — A conditional commit waits for the next group only when its group wrote its predicate cell, and only the commits on its rows wait with it (coordinator decision, 2026-10-19; engine, #406; amends D91)

**Decided:**
- **The predicate's cell, not its row.** `run_group` holds a conditional member (`check_and_mutate`) back for the next group only when an earlier member of its group writes the cell its predicate reads: any mutation of that column, or a delete of its family (a row delete is one family marker per family, D10). Another cell of the same row cannot change the predicate's answer. The row hash (`touched`) is looked at first, so the members' batches are scanned only for a row the group already wrote.
- **Read rows stay row level.** A transaction's read rows (`validate.reads`) are still checked by row against the group, and every row of a conditional member (written, read, predicate) against prepared, undecided shares, as D91 and D249 decided.
- **Its written rows are no longer checked against the group.** A write needs no applied state: plain commits and plain PREPAREs already share a group with earlier writes to their rows, in seqno order.
- **Only the commits on a held-back row wait with it.** A held-back member's rows (written, read, predicate) are held for the rest of the group, and a later single touching one waits too, its own rows then held as well, so per-row submission order holds. A single on other rows is admitted: commits in flight together have no order (D143, `Engine::submit`). A member that waits for arena room or a guarded flush's install still holds back every later single (the room wait's queue keeps submission order, D240). PREPAREs and COMMIT records never wait behind either, as before.

**Why:** gate 19 (5933e23e, `.coord/bench/results-20261019/`) measured contended ycsb-f at default durability (GroupSync) with Pigeonhole's p99 at 2.13× SQLite's (gate 18: 1.92×). The read side is a plain row read (p50 14.7 µs, p99 41 µs), and the run had no stalls, `Busy` retries or conflicts. The tail is the commit wait: read-modify-write minus its read was about 75 µs mean against a ycsb-a put's 59, and its p99 191 µs against 118. Under D91's row-level check, two read-modify-writes on one hot Zipfian row in one group put the second in the next group, behind the first group's sync, with every later single of the group, about one extra sync each. A local Linux repro (16 clients, scratch counters) deferred 6.4% of conditional commits at 16 shards and 11% at 4, where they were about 30% of the commits above p99. ycsb-f picks one of 10 fields, so about 90% of those overlaps were on another cell.

**Tests:** `crates/engine/tests/it/conditional_groups.rs`, application-owned on one shard, one WAL sync per group:
- a predicate on another cell of a row the group wrote joins the group (one sync);
- a predicate on the cell the group wrote waits, and `Exists` then holds (two syncs);
- the same after a family delete and a row delete;
- behind a held-back member, a commit on its row waits (seqno after it) and one on another row is admitted (seqno before it).

Main fails the first and last; dropping the family-delete clause fails the third, and dropping the held-row check fails the last.

**Acceptance (AX102, 2026-10-19, ctr274):** contended ycsb-f at default durability, the gate's shape (full scale, 16 clients, `--ops 100000 --min-secs 60`), main 5933e23e against the fix (code identical to this PR's), 3 runs each, sides alternated; `--shards 12` on main reported beside it. Raw: `/root/scratch/ctr274/out-ycsbf` on the box.

| run | ops/s | all p99 µs | RMW p50 µs | RMW p99 µs | RMW p99.9 µs | read p99 µs | `C` | shards with commits |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| main r1 / r2 / r3 | 303K / 311K / 310K | 167 / 163 / 168 | 81.9 / 78.8 / 78.8 | 184 / 183 / 187 | 274 / 279 / 283 | 40.4 / 42.0 / 41.7 | 11.3 | 13–16 |
| D260 r1 / r2 / r3 | 307K / 313K / 305K | 164 / 155 / 164 | 79.9 / 79.4 / 80.4 | 182 / 172 / 183 | 272 / 257 / 272 | 42.5 / 43.0 / 45.1 | 11.2 | 15–16 |
| main, `--shards 12` | 308K | 162 | 81.4 | 180 | 281 | 39.7 | 11.4 | 12 |

- **Medians:** RMW p99 184 → 182 µs, p99.9 279 → 272, all-operation p99 167 → 164. Within run-to-run spread: **not the ycsb-f fix the gate asked for.** The change stands as a correctness-neutral narrowing.
- **Why so little on the box:** one run of main with the scratch counters measured 1.0% of conditional commits cut and 0.2% held behind a cut (the VM's 6.4% does not carry over), at commit p50 95 µs and p99 260 µs against 60 and 165 for the rest, 6% of the commits above p99. Nearly every commit was its own group (12.8M groups for about 14M commits): the RMW tail is each commit's own GroupSync, about 150K syncs a second over 16 WAL files.
- **`--shards 12`** reads the same as 16 (RMW p99 180): the active shard count is not it either.

<a id="d261"></a>
## D261 — The contended step keeps judging the mixed p99 and reports each operation type's p99 beside it (owner decision, 2026-10-19; bench, #406; amends D247)

**Decided:**
- **The judged figure is unchanged.** Each judged `contended` row (D247) is judged on throughput and on the p99 over every operation (the mixed p99), within 1.5× of RocksDB and of SQLite at both levels, as before. There is no p99.9 target.
- **Each operation type's p99 is reported, not judged.** `summary.md` adds a table under the side-by-side one, by workload, level and operation type. It shows Pigeonhole's p99 and its ratio to the same type in each store: read-modify-write against read-modify-write, row read against row read, and so on, with ratios past 1.5× in bold. The types come from each run's `detail.by_type`, which every store's runner already records.
- **Accepted for Phase 4:** contended ycsb-f at the default durability. Its mixed p99 is 2.13× SQLite's on gate 2026-10-19, tracked with #755.

**Why:** a mixed p99 measures the operation mix as much as the store. Default ycsb-f's 2.13× against SQLite comes from two different types: its RMW is 1.06× SQLite's (191.5 against 180.2 µs) and its row read 2.31× (41.5 against 17.9 µs). The per-type table says which operation is slow.

The owner first asked for per-type verdicts. On gate 2026-10-19's results these made the gate stricter, not looser. ycsb-a, ycsb-f, sparse-wide and buffered time-series-ttl would have failed on one type each, and no failing row would have passed. So the owner kept the mixed p99 as the verdict and the per-type numbers as data. The slow types go to Phase 4 issues:
- row reads and scans under concurrent writes, at about 1.7–2.3× SQLite's p99;
- sparse-wide's buffered put p99, at 10× RocksDB's.

**Considered and not taken:** judging each operation type (stricter on every row it changes, above); judging only each workload's defining type (it leaves the other types unjudged).

<a id="d262"></a>
## D262 — A cross-shard commit's time in flight counts at every shard its round occupies: each participant adds its span at the decision, so sixteen clients committing across shards keep sixteen shards (coordinator decision, 2026-10-19; engine, #406; amends D257)

**Decided:**
- **A participant counts the round too.** The PREPARE carries the client's `submitted_at` (the coordinator's `Coord::submitted_at`, kept across retries), the participant keeps it with the prepared share, and when it applies the decision, commit or abort, it adds `now − submitted_at` to its `commit_inflight_nanos`, as the coordinator adds its own span at the reply. A PREPARE the participant refused or failed, or dropped because its close gave up, counts nothing, as before, and neither does the coordinator's own share (it prepares it like any participant; its reply span already covers it); the coordinator's count is unchanged; nothing on the client's path.
- **What `C` means now:** the mean number of commit rounds in flight, each client commit counted once per shard it occupies. A client with a two-shard commit outstanding reads as 2 while its rows live on two shards and as 1 once packing puts them on one. The bound is the clients times the shards a commit spans, independent of `k` beyond that: a packed store reads lower, which grows it back out, and the growth stops at the spread the commits' rows have (the spin term D257 removed grew with `k` without bound). The error is toward more shards during a tablet change or a timestamp-floor refusal: a share decided abort because a peer refused (`Moved`, `BelowFloor`) counts its attempt, and the retry counts again from the client's submit (on the contended row about one round in eight is refused below a floor and re-run at once, worth some 10% of its `C`).
- **Exposed:** the same counters and metrics as D257 (`ShardStats::commit_inflight_nanos`, `EngineMetrics::shard_commit_inflight_nanos`, `Metrics::shard_commit_inflight_nanos`, the bench's `ShardShare::commit_inflight_nanos`), now rising at the participants too; their docs say so. No new shared state: the inventory row's text in `concurrency.md` names the second writer site.

**Why** (perf2's xs16 slot, AX102, 0bcf0b4b, 2026-10-19, `.coord/inbox/archive/20261019-215213-perf2.md`): the gate's contended 16-client cross-shard row read `C` 7.9–8.1 at `k` = 16 (a client's commit holds it for about half its loop; its gets are the rest), so `k_c` = round(8 / 0.75) = 11, the busy sum called for about 14, and every run shrank 16 → 13–15 inside the measured phase (22–74 s in), moving 19–32 tablets under load against 2 on gate 19's row; the reps that stayed longer at 16 ran faster (328–350K ops/s). The row's larger loss is the share-report rescan (#761); the shrink is the rest, and it stays after that fix. Half the row's operations are two-shard commits, so each participant's count adds about half the coordinator's: `C` ≈ 12, `k_c` 16, the level ycsb-a reads at sixteen clients, and the store no longer shrinks under the load it is sized for. Counting at the participant fixes the measure rather than adding hysteresis (the alternative was a shrink needing `k_c ≤ k − 2`): a round that holds two shards' seqnos and watermarks does occupy two shards, and D217's busy sum already counts both shards' work for it.

**Acceptance (perf2, AX102, da19ecc8 against its base d9616533, 3 reps alternating, `k` traced per pass, `.coord/inbox/archive/20261020-004829-perf2.md`):** on the gate's contended cross-shard row `k` stays 16 for every measured pass in all three reps (base: 13–15 for 74–95% of the passes), measured moves 35 → 1, splits 1 against 4–6, ops/s 337K → 347K (+3%), p99 143 → 144 µs; p99.9 1.17 → 1.49 ms, consistent across reps at equal p99 and without a mechanism found (flagged, not blocking). `C` 8.0 → 18.5 (packing off 8.35 → 19.7). ycsb-a at one and sixteen clients, time-series-ttl and riders default read the same `k` and `C` within noise: they commit on one shard and run none of the changed path. **Why 18.5, where this text first expected about 12:** the row's cross-shard commits span 2–4 consecutive partitions (D246: a coordinator and 1–3 participants, mean 2), not two shards, and they are half the operations and about 53% of the clients' commit time; a participant's span is about 0.9 of the coordinator's, so a round counts about 2.8 where it counted 1 and the store's `C` about 2.0× the base's by that estimate (16–17); the retries of rounds a participant refused as below its timestamp floor (about 0.12 refusals per round on this row; a retry's participants count their attempt again from the client's submit) take it the rest of the way. The bound argument stands: `C` is at most the clients times the shards a commit spans, `k_c` is clamped to `n` (16 here, `want` 16), and nothing in it grows with `k`.

**Tests:** `spin_pool_terms.rs`'s `one_clients_cross_shard_commits_count_at_the_coordinator_and_the_participant` (one blocking client's two-shard commits on two shards that never pack: the participant's counter is above zero and below the coordinator's, the two shards added the same number of spans (one per round each, `Engine::inflight_counts`; a coordinator counting its own share at the decision too adds twice as many, which a ratio of the nanos could not tell apart on every platform: the macOS runner's reply hop reads 1.7× the decision span against 1.1× on Linux), the store reads at most about 2; without the participant's count the first fails, with the coordinator's own share counted the count check fails). D257's simulated tests use the override and pass unchanged.

<a id="d263"></a>
## D263 — A cross-shard commit takes one round: its PREPAREs carry a provisional id, and its seqno and timestamp are picked at the decision, held only until every participant applied (owner decision, 2026-10-20; engine, wal, format, #717, ICR 0046; amends D26, D142, D244, D245, D249)

**Decided** (option (a) of #717, after the A/B against v0.3.0 and option (b), per-shard visibility, which is shelved):
- **The id.** A commit's coordinator reserves one seqno from `NEXT_SEQNO` at the start, never held, published as pending or applied: the commit's **id**. Nothing is ever written at it, so a snapshot passes it at once. PREPAREs carry it in their `seqno` field, with `commit_ts` 0. It stays unique for the life of the database as D26's seqno id did: recovery raises `next_seqno` above every replayed record's seqno, discarded PREPAREs included.
- **The decision** (`decide_commit`, once every participant answered `Prepared` OK):
  - **`T`** is a default timestamp above every participant's floor: the floor each participant reports with `Prepared` (taken on its own thread after admitting and logging its share), and the published floors, coordinator raises and move raises.
  - **D245's raise-then-reserve moves here:** `fetch_max(T)` into each participant's `ts_coord_raises`, then the coordinator reserves the seqno `S` the commit applies at, and holds it.
  - **The hold** lasts from the decision until every participant applied: the DECISION group, `Decide`, apply, `Applied`. An attempt aborted before its decision holds nothing. Until 0.3.0 the seqno was held from the start, across the PREPARE round too, so every single reserved after it on any shard waited for both rounds to be visible.
  - The coordinator logs a **DECISION** (WAL type 4: id, `S`, `T`, participants; FORMAT §10.3, ICR 0046), and participants apply their shares at `(S, T)`, raising their floors to `T` first.
- **Admission keeps per-row order and OCC exact while a share is undecided:**
  - a single that writes a row an undecided share writes or reads, or reads (validate reads, predicate row) a row it writes, waits for the decision, and later singles on the row keep submission order behind it;
  - a PREPARE that writes such a row, or reads a row an undecided share writes, is refused with `PendingOverlap` and retried on D249's wake, older-first. That was D249's rule for conditional PREPAREs; it now covers every PREPARE;
  - a share's read rows are tracked beside its written rows (`pending_reads`), on validation-only participants too.
  - **Older-first wakes on a commit, not an abort (amends D249).** A commit refused behind an older one's share waits there until the older commit's next attempt there *commits*, or its last attempt is decided, or it retries without that shard (`Released`). Before, the older commit's next attempt being decided either way was enough. D263 refuses every PREPARE over an undecided share, which made this reachable: the older commit A, refused at the younger commit B's coordinator over B's own share, retried. B, woken by A's aborted attempt, retried with it and admitted its own share first again, on every round. #774's `tablets` sweep found it at seed 277, where two commits never resolved on the frozen clock. The younger commit holds no share while it waits, so the older one's retry meets none of its shares.
  - **A retry answered without a further attempt releases the commits behind it** (D249, #776). A retry refused at its coordinator (`start_coordination` on a closing or poisoned shard) sends `Released` to its earlier participants, its coordinator among them, as a retry that leaves the two-phase path already did (#772). Without it, a commit refused behind it there waited for ever. #774's `model_check` sweeps found it at seeds 19, 88, 240 and 266. 0.3.x has it for conditional PREPAREs (#776).
  - **A single held behind an undecided share ends with `Closed` once a shard has died** (perf287's review). Its coordinator may be the dead shard, so the decision may never come, and after a death no commit is accepted (D227). This is as `run_retries` ends room and overlap waits; conditional singles too. The single was never written.
- **Timestamp order (D11, D142, D244, D245):** exact per cell. Every write to a share's rows on a participant was either stamped before its admission (at or below the floor sent with `Prepared`, which `T` exceeds) or admitted after its apply (above `T`, at a seqno above `S`). Per tablet it holds except in one **straddle**: a single on another row of the share's tablet, reserved before `S` and stamped after the coordinator read that participant's floor, can land above `T` at a seqno below `S`. It reorders two different rows' timestamps, never two versions of one cell, and two decisions can cross the same way only on disjoint rows. By the coordinator's ruling (proposed by perf287), this is documented rather than refused, given `purge_race.rs` and the D142 sweeps pass unmodified (they do; the sweeps' check is unchanged, pairing a PREPARE with its DECISION by id and checking it at `(S, T)`).
  - D142's, D244's and D245's PREPARE-time checks go (`floor_refusal`, `floor_below`, `stamps`, `stamps_last`, `pruned_max`, D244's (i) raise): a PREPARE has no timestamp to check. `BelowFloor` and `MoveRaise` refusals no longer happen; `refused_below_floor` stays in the metrics, at 0, and a test hook can still force one.
  - D245's room refusal (`PrepareError::Room`, ICR 0042) is unchanged.
- **Retries** take a fresh timestamp at their own decision; an aborted attempt never picked one, so nothing is preset.
- **Recovery** pairs PREPAREs with a DECISION by (coordinator stream, id) and applies them at its `(S, T)`, all or nothing as before; the flushed checks use `S`, and `next_seqno` covers every DECISION's `S`. A type-3 COMMIT (format version 2) replays as before, its PREPAREs at their own seqno and timestamp. A seqno a crash lost (an undecided id, or an `S` whose DECISION was not logged) can be handed out again, as any lost seqno could: nothing durable names it.
- **Shard death and close:** unchanged. Before the DECISION is written the coordinator answers `Closed` (an abort); after it, `OutcomeUnknown`. `S` is released through `Applied`, or stays held with `not_applied` as before.
- **The format version** is 3 (ICR 0046): a writable open of an older file rewrites both superblock pages first, so 0.2.x and 0.3.x refuse a file this build wrote with `UnsupportedFormat(3)` instead of failing on a DECISION as corruption or skipping its segment as torn.
- **Counters:** `CrossShardMetrics::share_waits` and `share_wait_nanos` (engine and public crate), the singles held back behind an undecided share (once per group that held them) and the time a shard held one.

**Why:** #717. Under 0.3.0 a cross-shard commit's seqno was held across both rounds, so the visibility of every single reserved after it waited for the commit's slowest participant twice over.
- **The A/B** on the AX102 (perf2, 2026-10-20, median of 3, `inbox/done/20261020-200514-perf2-717-ab-results.md`): xs_contention 16 shards / 32 clients / 50% cross-shard +11% ops/s Buffered and +18% GroupSync; the gate's contended cross-shard row +9% (+7% in the `all` run); single-shard p50 37 → 24 µs Buffered and 193 → 104 µs GroupSync. Refused rounds per cross-shard commit on the gate row fell from 0.0102 to 0.0000. ycsb-a/c held.
- **Costs:**
  - cross-shard p99.9 rose about 1.5–2× (xs Buffered 510 → 1041 µs, GroupSync 2.1 → 4.3 ms, gate 223 → 340 µs), with p50 unchanged. perf2's decomposition (`inbox/done/20261020-215940-perf2-717a-tail.md`) traced it to participant stalls that v0.3.0 has too: the `Flushed` handler's turn of about 21 ms, share-report turns, and fsync. (a) runs more rounds into them; the follow-up is #777;
  - on `transfer`'s hot rows, about 2% of cross-shard commits held a single back, about 230 µs each (49–62 ms/s over 16 clients); on the uniform rows about 0.00002 per commit;
  - two seqnos per committed cross-shard round (its id and `S`), so "seqnos used minus commits" overstates wasted rounds by about one per commit.
- (b) gained more (+22–44%) but changed D19/D227's global prefix for single-shard commits, cost 3.5% on ycsb-c t=1, and grew cross-shard tails more.

**Tests** (`crates/engine/tests/tablets.rs` unless named):
- `a_blind_single_after_a_validation_only_prepare_lands_above_the_commit` (fails with the single's wait disabled), `a_single_shard_transaction_reading_an_undecided_shares_row_waits_and_conflicts`, and `review.rs::cross_shard_write_skew_is_prevented`: OCC across the decision;
- `a_single_is_not_held_back_by_a_commit_still_in_its_prepare_round`: the one-round claim;
- `an_undecided_prepare_left_by_a_crash_is_never_applied_after_more_commits_and_a_crash`: ids are never reused for a stale PREPARE;
- `a_cross_shard_commit_in_a_0_3_0_wal_replays`: hand-written type-2/3 records replay at their own seqno and timestamp;
- `a_participant_refuses_a_commit_timestamp_below_its_floor` (a stale published floor): one round, the share above the participant's floor;
- `crossing_commits_regressions_from_the_seed_sweep` (seed 277, fails with the abort wake) and `model_check.rs::harness_regressions_from_the_seed_sweep` (seeds 266, and 19, 88, 240 with deferred I/O; fails without the `Released`);
- `blocking_waits.rs::singles_held_behind_a_share_end_closed_when_its_coordinator_panics` (the gate panics the coordinator's DECISION sync; hangs without the `Closed`);
- the D142 sweeps, `cross_shard_commits_converge_on_a_frozen_clock`, `purge_race.rs` unmodified, and `model_check.rs` with a harness that pairs a PREPARE with its DECISION by id (`tests/common/mod.rs`: a decided commit's PREPAREs are rekeyed from id to `S` within the run that appended them, and an alias whose `S` a crash lost is reverted to the id, history included);
- `crates/pager/tests/format_upgrade.rs`, `crates/engine/tests/it/format_upgrade.rs`: ICR 0046's upgrade;
- loom (`src/ts_order_loom.rs`): raise→reserve at the decision keeps every later-seqno single above `T`; the straddle and crossing decisions are reachable.

<a id="d264"></a>
## D264 — One timestamp raise per shard: a tablet move's floor and a cross-shard decision's timestamp share `ts_raises`, folded once per group after the reservation (owner decision, 2026-10-20; engine, #724; amends D245)

**Decided:**
- **One atomic.** `Shared::ts_coord_raises` goes; a coordinator `fetch_max`es its decision's timestamp into each participant's `ts_raises` (Release, before it reserves the seqno the commit applies at), where a tablet's old owner already raises the new owner to its floor (`commit_op`, AcqRel, before the move is published).
- **One fold.** A shard folds `ts_raises` into its floor once per group, after the group's reservation and before it stamps (`fold_raises`), as it folded the coordinators' raises. `default_ts` no longer loads `ts_raises` for every single it stamps.
- **Why it still orders both:**
  - a coordinator's raise: unchanged from D245 (the participant's reservation is a read-modify-write on `NEXT_SEQNO` after the coordinator's, so the fold reads from its release sequence);
  - a move's raise, through the commit's routing: the old owner raises, then the move is published in the view (Release). A client routes a write on the moved tablet to the new owner only after loading that view (Acquire), and submits it through the new owner's queue; the new owner then admits it, reserves, and folds. A write the old owner forwards was forwarded after its raise, on the same thread. Either way the raise happens before the fold.
- `decide_commit` reads each participant's published floor and its one raise.

**Why:** D245 kept the coordinators' raises apart from the move raise only because D142's seqno-blind check compared a PREPARE's timestamp with `ts_raises`: coordinator raises for later seqnos there would have refused earlier ones again. D263 removed that check (a PREPARE carries no timestamp). One fewer shared primitive (#724), and one fewer atomic load per stamped single on the single-shard commit path.

**Tests:** the D142 sweeps and `cross_shard_commits_converge_on_a_frozen_clock` (tablet moves among cross-shard commits, every shard's timestamps in seqno order), `purge_race.rs`, `model_check.rs`, unmodified; loom: `loom_a_moved_tablets_floor_and_a_decision_share_one_raise` (the old owner raises then publishes the view, a coordinator decides concurrently, and a client that loads the published view routes a single to the new owner, which stamps it above the moved floor and above a decision at a lower seqno; it fails with the view published Relaxed), beside D245's two models on the same atomic.

<a id="d265"></a>
## D265 — A failed instance can recover in place behind the `pigeonhole` handle: opt-in, by swapping a reopened engine in on the writer lock the failed one kept (owner decision, 2026-10-21; pigeonhole, engine, #620, ICR 0050)

**Decided** (the design on #620, fable252 2026-10-20, with the owner's answers of 2026-10-13 and 2026-10-21):
- **Opt-in.** `Options::auto_recover(Recovery)`, default `Recovery::Off`: today's behaviour, the recovery guide's close-and-reopen. `Recovery::Io` recovers from `FailureCause::Io` on a shard and from a failed manifest commit (`Failure::MAIN_FILE`). `Recovery::Any` also from `Panic` and `Internal`: a bug the same input may repeat, so the user's informed choice. Application-owned mode refuses the option with `InvalidArgument`: the application drives the shards, and handing it new drivers is a separate design.
- **The shape: swap the engine behind `Db`.** The public handle holds the engine in an `ArcSwap` with a generation (1 at open, +1 per swap); every operation loads the current engine. Tables keep working (ids are persisted; the handle re-resolves its entry by name). A supervisor thread per writer handle, started only when the option is on, parks in the engine's failure wait and, on a failure the setting covers: closes the failed engine keeping its locks, waits the backoff, reopens the same path with the same `Options` and the same VFS, swaps the new engine in, bumps the generation and wakes every waiter.
- **The writer lock and presence are handed over, never released and re-taken** (`Engine::close_for_reopen`, `Engine::open_with`, `Handover`). A second in-process open fails with `WriterLocked` while the old handle holds the writer byte on every platform (Linux OFD locks are per open file description; the macOS/BSD registry arbitrates between handles of one process), and releasing first opens a window for another process's writer and for a reader's last-one-out removal of the shm region. The failed engine's final close leaves the locks in place, skips the presence upgrade and removes neither the WAL files nor the region, as after a crashed writer; the reopen replays the WAL and builds the region's next generation. When the final close ran before the handover was asked for (every shard dead), or when a `close` was already under way (the handover call waits for that close, which releases the locks, or hands them over if it is a `close_for_reopen` itself), there is no handover and the supervisor falls back to a plain open. A reopen that fails gives the handover back with the error, the locks still held, so the budget's retries never open the window; `open_with` refuses a path other than the handover's file.
- **Writer-process snapshots from before the swap expire.** Engine snapshots in the writer process never expire (D148 expires reader ones through the shm generation), and an old view stays memory-safe on its own, but the reopen frees the extents its recovered root does not name and reuses them, so a read through an old view could return `Corruption` or wrong rows. `pigeonhole::Snapshot` records its generation, and every use of a snapshot, a transaction, a scan or a row iterator from an older generation fails with `SnapshotExpired` before it touches the engine. The old engine is dropped at the swap.
- **What each call sees.** A commit in flight at the failure is answered as today (`OutcomeUnknown`; `Closed` = not committed, ICR 0038; `Io` = refused before writing, ICR 0040). During the close-to-reopen window, an operation that would otherwise get `Closed` from the closing engine (commits, catalog changes, flush, compact, and reads without a snapshot) waits up to `write_stall_timeout` (30 s by default) for the swap and then runs on the new engine; past the bound it fails with `Busy`, retryable; after a give-up, `Closed`, as on a failed instance today. A commit the dying engine refused with `Closed` is resubmitted once on the new engine: nothing was written. `OutcomeUnknown` and `Io` are never retried. Pending commits and async futures are answered by the engine that took them. `close()` during a recovery waits for it to settle, then closes the current engine. `is_failed()` and `failure()` describe the current engine: true and the failure while a recovery runs, false and `None` after the swap. Reader processes: unchanged (D148).
- **The budget** is constants in 0.4: at most 3 recoveries in a sliding 10-minute window, backoff 0 s, 1 s, 4 s before the reopen. A reopen that fails with `Corruption`, `UnsupportedFormat`, `NoSpace`, `WriterLocked` or `ShmVersionMismatch` ends recovery at once; an `Io` at reopen retries within the budget. Past the budget the handle stays failed as today.
- **Observability:** `Pigeonhole::recovery_stats()` (`generation`, `recoveries`, `gave_up`, the last failure, the last recovery's duration), a separate call because `engine_metrics()` restarts from 0 at the swap (ICR 0044 defines it as cumulative since the engine opened).

**Why:** #620. A failed shard ends the instance, and a service that does not supervise its own process is left with a dead handle until it closes and reopens. The swap reuses the open path recovery already uses and the model checker covers; restarting shards inside one `Engine` would need a restart path through every piece of shared state. Reads through old views had to expire for the same reason D148 expired reader snapshots. The alternative, keeping only the documented reopen pattern, costs nothing; the option buys a short pause instead of a dead handle, at the price of one `ArcSwap` load per operation on every handle (measured against the ceilings before the option lands) and a supervisor thread when it is on.

**Lands in four PRs** (ICR 0050): the engine handover (`tests/handover.rs`); the `Db` swap plumbing with the ceilings and allocation A/B; the option, supervisor, waits, stats, docs and targeted tests (`tests/recovery.rs`); the public model checker's arm (I/O faults with the option on, unacknowledged commits decided by reading back) and its sweep.

*PR 4's arm (`io_failures_are_recovered_in_place_and_match_a_durable_prefix`): one shard, `FaultPlan::io_error_ppm` on reads and writes, `Recovery::Io`. A commit answered `OutcomeUnknown` is logged unacknowledged and decided by reading back; one answered `Busy` at a failure is retried once on the recovered engine; after every swap the store must match an allowed prefix of the commits from before the failure under a process crash's floor (the files are intact; only `None` records in the stream's buffer and the unacknowledged commit may be missing), followed by the commits since; a commit acknowledged while the generation moved is read both ways. Past the budget the run closes and reopens by hand. It found the two PR 3 fixes below before PR 3 merged.*

**Amended 2026-10-21 (owner decision, after the hot-path A/B on #796): the handle caches the engine, and a closed engine releases its memory.** Loading the engine from the `ArcSwap` on every operation costs about 80 instructions on a point get, above the D195 ceilings, and a protected load that costs less (a hazard pointer) still about 30. Instead each handle (`Pigeonhole`, a table, a reader, a batch) caches its `Arc<Engine>` with the generation it was taken in and checks the generation with one load per operation (about 16 instructions on a get, 14 on a commit); a stale handle falls back to the `ArcSwap` and keeps working, and the recovery guide says to open new table handles after a recovery. Since a stale handle keeps the old engine alive, the failed engine's close releases what is large (`Engine::release_memory`, ICR 0050): it publishes an empty view, empties the block and row caches, and on Linux frees the memtable arenas' pages (`madvise(MADV_REMOVE)`) once the reopen superseded the region and no view from before the close lives; a stale handle then holds about 5–10 MiB (on macOS the arenas' resident pages too: a POSIX shared-memory object's pages cannot be punched). The get-mem, get-miss and versions ceilings are re-based from the merged head with the standard 0.3% headroom (D195), in a separate ceilings commit of PR 2. The reader-process contract is unchanged: a reader attached to the superseded generation fails its reads with `SnapshotExpired` after reading (D148), and the memtable reader never faults on zeroed pages.

**Amended 2026-10-21 (#824, from perf287's review of the memory release): the close waits for the stream's submitted I/O.** A submitted WAL operation runs on the I/O backend's own threads, which outlive the engine instance on the pread backend, and lands however its completion is dropped; a poisoned shard's final sync waited for nothing, and a spare preparation's zero-fill writes (D35) and a held successor header's chain (D200) were never waited for. So an instance closed for a reopen in the same process (the handover, or the recovery guide's close and reopen) could hand the file over with such a write in flight, and the reopened generation could start a segment in the slot it then landed on: its durable records lost at the next replay. Every WAL stream now counts its submitted operations (`IoTracker`), and the engine's close, after it joined every shard and pool thread, waits on every stream's count, poisoned or not, and only then releases the writer lock (a plain close released it on the shard thread before, so another process's writer could take the file with such a write in flight: the same reuse across processes); a close that found another under way waits for that whole close. An application-owned engine waits inside its final close, on the application thread that runs it. The data file needs no such wait: its writes are synchronous on joined threads, or root commits the final close already waits for through the manifest exclusion. A device that never answers makes the close block; the supervisor therefore runs `close_for_reopen` under the budget's deadline and never opens a second instance beside a close that has not returned.

**Amended 2026-10-21 (owner decision, PR 3): what a commit sees across the recovery.** A commit that arrives while the recovery runs waits for the swap (bounded by `write_stall_timeout`, then `Busy`) and runs once on the new engine. A commit that was in flight when the shard failed is refused by the failing engine with `Closed` before anything is written, and the engine consumes the batch it refuses: resubmitting it would need a clone of every batch on the hot path (the alloc-budget tests forbid it) or an engine API that hands refused batches back, so it comes back as `Busy` ("not committed, retry") rather than being resubmitted, and the caller retries it on the recovered engine; `OutcomeUnknown` and `Io` are never retried, as before. Async calls (`submit_async`, the futures) do not wait: they return `Closed` or `Busy` at once. The recovery's deadline is four write-stall timeouts from the failure (two minutes by default), well above the operations' own wait, so a waiter gets `Busy` and retries before the handle turns failed for good: a close that has not returned by then (a device that never answers holds its I/O wait, #824) gives the recovery up, the handle stays failed, and the handover that returns later is dropped, which releases the locks; nothing is ever opened beside a close that has not returned.

*Amended 2026-10-21 (PR 3, round 4, from the model check's recovery arm and the instructions run): the empty view the failed engine's memory release publishes (#821) is marked `released`, and a read as of now (`get_latest`, `latest_view`, the writer's `snapshot`) that loads it fails with `Closed` instead of answering from nothing, so the handle waits for the swap as this decision says; a `close()` racing a failure the supervisor has not marked yet does not wait for it (perf287's R5, option (b)): the supervisor finds the handle closed and ends, and the close closes the failed engine as a close without the option would, unclean, the next open replaying the log (test `a_close_racing_an_unmarked_failure_closes_the_failed_engine_at_once`, the supervisor held on its wake by the `FailureWake` hook site); and `retry_closed` is the bare operation with the option off (the first shape cost about 120 instructions per point get).*

<a id="d266"></a>
## D266 — A cross-shard commit's records leave the log once every shard holding its writes has published a flushed-through seqno past it; the share reports go (owner decision, 2026-10-21; engine, #724; amends D24's mechanism, D225 (#585) and D254)

**Decided** (#724 area 4, design B, with perf287's review and the protocol addendum of 2026-10-21):
- **The bound.** Each shard publishes `flushed_through[p]`, the largest seqno at or below which every write shard p will ever hold is in a durable SST (#800, PR 1): `min(oldest unflushed memtable entry − 1, visible watermark)`, published after a flush's root commit, at `Start`, when an `Unpin` or `AwaitFlushed` finds nothing at or below its seqno unflushed, and at close once flushes are idle; Release store, Acquire load, never decreasing.
- **D24 read off the bound.** A cross-shard commit at seqno S is replayed only whole, so its records may leave a log only once every share is in SSTs:
  - **PREPARE:** needed while undecided; once decided, until its own slots are flushed through S and every other holder's `flushed_through` is at or above S. Aborted: never.
  - **COMMIT:** needed until every other holder's `flushed_through` is at or above S. Its own share is its own PREPARE's, logged before it in the same stream. An incomplete COMMIT found at replay has no S (`apply: None`) and is never needed, which replaces #591's `share_reports` test.
  - **A live COMMIT never decides alone** (perf287's review). A coordinator is always a participant: it is the first shard of its commit's split, and a retry re-splits and re-routes. It logs its own PREPARE, a validation-only one too, before it decides, and that PREPARE is undecided, so still in the log, when the COMMIT is logged (a `debug_assert` there). The checkpoint pops in log order, so the PREPARE, waiting on the same holders, always leaves first; the COMMIT's own check is defence in depth, which no mutation of it can fail. A replayed COMMIT may have lost its PREPARE to an earlier checkpoint (passed once every share was in SSTs), and waits on its own.
- **Holders.** A live record's holders are the commit's participants: `Decide` carries them (`Arc<[ShardId]>`, built once per commit). A record replayed at open takes the shards the replay applied the commit's shares to, since a reopen places tablets again and the logged participants may no longer hold them. Within one run a tablet changes shard only once its memtables are flushed (#800's `commit_op` assertion), so the participants stay a sound holder set.
- **Re-checks by request, not broadcast.** A checkpoint stopped at a cross record whose other holders are behind sends each one `AwaitFlushed { from, through: S }`, once per peer and seqno (`awaiting`). The peer answers `FlushedThrough` once its published bound reaches S, at once if it has; with nothing unflushed at or below S it publishes again rather than flush (perf287: a bound held only by the visible watermark needs no flush). A seqno not yet visible is waited for first (a `Wake::Shard` visibility waiter). A decided PREPARE at the front looks at once.
- **`Unpin { through }`** freezes every slot whose open memtable holds an entry at or below `through`, or publishes when there is none. It no longer starts a pass on the receiver: a pin pass asks every holder behind a needed record directly, so the transitive asks (participant → coordinator → its participants) and their dedupe (`asked`, `origin`), the `Through` pass and its seqno index go.
- **Removed:** `unreported.rs` (#777's index), `share_reports`, `settle_to`, `settle_out`, `commit_ckpt`, the `SharesFlushed` and `CommitsSettled` messages and their handlers, `report_shares_flushed`, `settle_if_done`, `send_settled` and D254's backstop, and the `report_msgs`/`report_seqnos` test hooks (replaced by `flushed_msgs`).

**Why:** after #778 the 16-shard cross-shard rows still spent about 6 ms of the `Flushed` turn reporting about 57K shares at about 110 ns each, plus the coordinators' `SharesFlushed` and the participants' `CommitsSettled` turns (#763: 4.3–4.8 ms and 2.8–3.1 ms per run before #778). Budgeting the turn raised the p99 (#777). Per-share work at apply, flush and settle goes; what remains is a check of a few atomics per cross record at the log front, and a message pair per blocked peer. The cost: settlement is conservative. A cold memtable on a holder holds back every cross record involving that holder, not only the commits that wrote to it. The WAL pin's `Unpin` bounds this, as it bounds a cold slot's single-shard records.

**Tests:**
- `cross_checkpoints.rs` (recast from `share_reports.rs`):
  - one flush passes 600 cross records with tablet changes, and 2,100 without (no `Maintain` re-check), in at most 12 `AwaitFlushed`/`FlushedThrough` messages, where D254 sent 6 report messages and per-share reports were 1,200;
  - perf287's validation-only share on an idle shard: the idle shard answers by publishing, and every checkpoint passes after the flush;
  - each survives a power loss.
- `wal_pin.rs`, unmodified: the idle participant and the cold-slot cases.
- The model checker's crash check of the bound (#800), now also against each surviving commit's owners as the reopened engine places them (perf287's #800 follow-up).
- The sweeps: `model_check` with and without deferred I/O, `model`, `tablets`; `crash_at_every_write_point`.

**Acceptance:** a box A/B against main before merge (owner, 2026-10-21), queued after perf2's gate. Rows: the gate's contended cross-shard row at p99 and p99.9, xs Buffered and GroupSync, the regrown 2M row (≥ 0.8× packing off, #763's bar), ycsb-a, WAL pinned bytes and unpin flushes on a hot-and-cold tablet mix, and an injected-write-stall row (WAL bytes pinned on the other shards).

<a id="d268"></a>
## D268 — A full `compact()` leaves no SST that may hold purgeable entries, a last-level run included; an SST a bottommost compaction wrote with nothing held back says so (owner decision, 2026-10-21; engine, compaction, sst, format, #805, #820, ICR 0053)

**Decided:**
- **A full compaction rewrites a lone SST, or a run already at the last level, when any of its SSTs may hold purgeable entries** (`compact::may_hold_purgeable`). Those are delete markers, a cell old enough to have expired under the family's TTL, or more entries than rows in a family that keeps `max_versions` (not a counter). Each slot is rewritten at most once per `compact()` request (the shard's `full_purged`). Before #814 a lone SST was moved, or left, as it was; before #820 a run was always left as it was. One written while a snapshot or an unflushed memtable held its purge back kept every version and marker.
- **The fully-purged property.** A bottommost compaction with no live snapshot, nothing above its inputs (`min_ts_above == u64::MAX`), and for a counter family every other source listed, records `Properties::fully_purged = Some(max_versions)` on its outputs. Such an SST is not a candidate for its markers or versions while the family's policy still covers it: a counter, or every version kept now, or at least as many as then. TTL expiry is still checked. The property goes in format 3's properties block (still unreleased), after `merge_operator`. Blocks written before it read as unknown, so such an SST is judged by the other checks and rewritten once.

**Why:** #805. The owner's intent is that a full `compact()` leaves nothing purgeable. The format-free checks (#814) can't tell a row of several columns from a column with extra versions, so extending them to runs would rewrite a multi-column `max_versions` family's whole last level on every `compact()` (14–19 ms per MB, measured on macOS). The property makes that rewrite happen once. The alternatives were to accept the repeated rewrite, to rewrite runs only on delete markers and TTL (leaving the versions gap open for runs), or to remember clean SSTs in memory (one rewrite after every open).

**Not covered:** in a keep-all family, a put shadowed by a newer put at the same timestamp, written while a snapshot needed it, in an SST without the property. Nothing in the metadata shows it.

**Cost:** for a family that keeps `max_versions`, the manifest's metadata never settles a last-level SST, so every `compact()` reads each one's properties through the open-SST cache, opening its reader the first time. On a quiet database that is the whole cost of a `compact()` with nothing to do (about 10 ms for a fresh 10-SST run on macOS, microseconds once open). If it shows up at thousands of SSTs, an in-memory set of SST ids known to be fully purged, kept per open, avoids the repeated reads without a format change.

<a id="d267"></a>
## D267 — A blind cross-shard PREPARE over an undecided share goes behind it instead of being refused; an older one wounds a younger undecided share (owner decision, 2026-10-21; engine, #816, ICR 0056; amends D263, D249)

**Status: accepted** (owner, 2026-10-21), on the box A/B below and perf287's protocol reviews (R1–R4, the reader-fence fix). **Its chaining, `CHAIN_CAP` and wound-wait are superseded by D271** (2026-10-22): with one allocator a write over an undecided share's write is admitted, so nothing chains. The reader fence and waiting singles stay.

**Decided:**
- **Chaining.** A PREPARE that only writes (no validated reads, no predicate) is admitted on a participant even where an undecided share writes or reads one of its rows. D263 refused it.
  - **What it waits for.** It is tracked behind every undecided share there that writes or reads a row it writes, and behind every single waiting on one of its rows, together with the shares that single waits for.
  - **When it answers.** Its `Prepared` is sent only once those shares are decided at that participant and those singles are logged.
- **When a blind PREPARE is still refused** (`PendingOverlap`, D249):
  - a row it writes already has `CHAIN_CAP` (8) undecided shares, unless it is older than every undecided share on its rows (see the starvation item below);
  - a refused commit that reads, older than it, fences one of its rows (below).
- **A PREPARE that reads** (validation or predicate) keeps D263's refusal. It is also refused when it reads a row a waiting single writes.
- **Order.** The later share's `Prepared` leaves the participant only after the earlier share's `Decide` has been applied there.
  - **Seqno.** The earlier coordinator reserved its `S` before sending that `Decide`, and the later coordinator reserves its `S` after receiving every `Prepared`. So `S_later > S_earlier` in `NEXT_SEQNO`'s modification order.
  - **Timestamp.** The earlier coordinator raised the participant's `ts_raises` to its `T` (Release) before reserving its `S`. The chain of messages carries that raise to the later coordinator's Acquire load. So `T_later ≥ T_earlier`; where they are equal, the seqnos order the two versions, which is still a consistent order.
  - **Behind a waiting single.** Its `Prepared` leaves after the single was logged, so after its seqno was reserved and its timestamp stamped (the participant's floor covers it). One cell's versions keep seqno and timestamp in the same order, as D263 required. The straddle D263 documents is unchanged.
- **Singles.** A single that overlaps an undecided share starts waiting and records the undecided shares on its rows at that moment (`WaitingSingle::ahead`).
  - **It waits for those only.** It goes in once they are decided. Shares that chain on its rows later wait for it, as above.
  - **Bounded.** This bounds its wait by the chain ahead of it, at most `CHAIN_CAP` shares plus older commits exempt from the cap, and keeps per-row submission order.
  - **Ending the wait.** A waiting single that is forwarded or parked for a tablet change ends its wait there. Back, it starts a new one.
- **Wound-wait.** Waits between chained shares could form a cycle: A behind B on one shard, B behind A on another. So a share chained behind a *younger* commit's undecided share sends that commit's coordinator `Wound`. This includes a share it is behind through a waiting single, where the edge is made explicit.
  - The coordinator decides an attempt not yet decided as an abort at once, without waiting for the remaining `Prepared` answers.
  - Answers arriving after the decision are ignored entirely, a late `Conflict` or `Moved` included. The abort already told the participants whether it was the commit's last attempt (D249), and the retry must follow that.
  - The participant records the younger commit as refused behind the older one, D249's older-first wake: the older commit's next attempt there committing, its last attempt, or `Released`.
  - A commit already deciding is not aborted; the older share simply waits for its `Decide`.
  - Every wait that remains runs from a younger commit to an older one, or to a decided commit, or from a share to a single, which waits only for shares admitted before it. So no cycle forms.
- **Starvation.** Among admitted (chained) shares, the oldest commit is never wounded. Two rules keep a commit from being refused for ever:
  - **The cap.** A blind PREPARE older than every undecided share on its rows chains past the cap and wounds them, so the queue holds at most `CHAIN_CAP` shares plus older commits.
  - **The reader fence.** A refused commit that reads, and is older than every undecided share on its rows, *fences* those rows (`reader_fences`). Younger blind PREPAREs writing them are refused, chained or not, so the row drains and the commit's retry gets in. A younger PREPARE that reads is not fenced: it cannot chain, so it cannot keep the row undecided past its own share, and D249 orders it against the older commit as on main. Fencing it too made every reading commit on a hot row wait out an older one's whole retry: on the box A/B the transfer row (reading commits only) ran at 0.61–0.66x main with 2x the p99, and locally at 0.45–0.54x (19.4–20.0K ops/s on main, 8.9–10.5K fenced, 19.4K with reading PREPAREs unfenced). The fence ends once that commit's PREPARE is tracked there, its last attempt is decided there, or it retries without that shard (`Released`). Its last attempt ends the fence even when nothing waits on that shard: for example, the attempt failed validation there, so it was never tracked, and the commit's own refusal had already been woken. Before this was fixed, the fence outlived its reader, and the younger commits it refused waited behind a commit that was gone until the write-stall timeout (the bench's transfer smoke).
  - **Reading commits against each other: no hard bound, as on main.** The fence covers blind chains only. A commit that reads keeps D249/D263's oldest-first refusal order against other reading commits: a refused one waits behind an older commit's share, but a younger reading commit on its first attempt can still land between the row draining and the older one's retry. Each such overtake costs the older one a round, not a queue (the overtaker's share is the only one on the row), and readers never wait for each other's `Prepared`, so no cycle forms. Nothing bounds the number of overtakes, as on main. `CrossShardMetrics::max_attempts_reading` reports the worst case seen. If it grows with run length, the extension is wound-wait for readers (a reading PREPARE refused over a younger share wounds it, perf287's review).
- **What a refusal waits for** (perf287's R4). Each refused PREPARE waits for what actually refused it, never for shares that may already be gone. Otherwise it would be woken at once and refused again every round.
  - **Refused by a fence:** it waits behind the fencing reader, with D249's older-first wake (the reader's next attempt committing there, its last, or `Released`), which is the fence's own end set.
  - **Refused by a waiting single:** it is woken when that single is logged (`end_single_wait`).
- **An attempt aborted before a participant's group admitted its PREPARE** leaves nothing there. The decision removes the share, and the queued PREPARE is dropped unlogged and unanswered (the coordinator waits only for `Applied`).
- **Overlap wakes and wounds go through the shard's queue even to the shard itself.** This includes the wake for `Released`, since every overlap wake goes through `wake_overlap`. Otherwise a `Wake` could overtake a `Wound` queued before it for the same commit: it then reached a coordinator that was not waiting yet and was dropped. Handling a `Wound` inline would also decide a commit in the middle of a group's admission.
- **Recovery** needs nothing new.
  - Several undecided PREPAREs on one row in one stream (D263 had at most one) are each resolved by their coordinator's record, and applied at its own `(S, T)`.
  - A chained share has no decision until the share ahead of it is decided, so a crash mid-chain either drops it or applies it above that share.
- **Counters,** in the engine and public crates (ICR 0056):
  - `CrossShardMetrics::chained`: PREPAREs admitted behind an undecided share or a waiting single.
  - `wounds`: younger undecided shares wounded.
  - `max_attempts_blind` and `max_attempts_reading`: the most attempts one committed cross-shard commit took, since open. Only committed commits count; one that gave up with `Busy` never shows, so read them with the `Busy` failures.
  - The bench reports all four in its stalls detail (`xshard_*`).

**Why:** #816. Under D263 a PREPARE overlapping any undecided share was refused, so cross-shard commits on a hot row ran one at a time, each taking a full undecided window (about 0.5 ms with application-owned inline driving). A herd of retries then multiplied the rounds: about 4.8 attempts per commit.
- **Gate 21:** the app-owned row fell from 886K to 322K commits/s at Buffered (p99 0.5 → 20.6 ms) and from 393K to 120K at the default durability. Bisected locally to #774.
- **Local A/B** (`phdb-bench app-owned --scale small`, Buffered, two interleaved runs each, before the review fixes):

| | ops/s | p99 | rounds |
|---|--:|--:|--:|
| main | 175–200K | 16–18 ms | 174–187K |
| chaining and wounds | 267–308K | 6.4–6.8 ms | 70–71K |
| before #774 | 308–321K | 2.6–3.2 ms | 39K |

- **Box A/B** (AX102, non-reference per D5; medians of 3 reps, sides rotated; Busy 0 in every run). The first pass compared main ae9379c7 with 655239ac; the rows the reader-fence fix touches were re-run against main with only the attempt counters added (`max attempts`: the most attempts one committed commit took, per rep).

| row | ops/s, main → D267 | p99 | p99.9 | max attempts, reading (main / D267) | max attempts, blind (main / D267) |
|---|--:|--:|--:|---|---|
| app-owned, Buffered | 355K → 396K (1.12x) | 18.9 → 18.5 ms | 34.6 → 31.1 ms | – | 422–492 / 91–94 |
| app-owned, default durability (first pass) | 122K → 188K (1.54x) | 51.1 → 21.8 ms | 86.0 → 32.0 ms | – | – |
| mixed (blind writers and reading commits on hot rows), Buffered | 283K → 396K (1.40x) | 23.9 → 11.7 ms | 43.8 → 18.0 ms | 355–386 / 154–159 | 347–430 / 38–39 |
| transfer, Buffered | 4.9K → 5.1K (1.05x) | 51.1 → 51.1 ms | 132.6 → 124.8 ms | 8–10 / 8–12 | – |
| transfer, default durability (5 reps) | 4.3K → 5.3K (1.22x) | 55.3 → 45.4 ms | 147.8 → 118.5 ms | 8–17 / 11–15 | – |
| gate contended, Buffered / default (first pass) | 0.98x / 0.99x | 80 → 80 / 241 → 243 µs | 135 → 135 / 840 → 881 µs | – | – |
| `all` cross-shard (first pass) | 0.99x | 124 → 125 µs | 322 → 326 µs | – | – |
| ycsb-a, 1 / 16 threads (first pass) | 0.98x / 0.98x | level | level | – | – |

- **Transfer at the default durability is bimodal on the box, on both sides:** some runs reach about 11K ops/s with a fraction of the shard parks. Over all 8 runs per side, the medians are about 4.7K (main) and 5.2K (D267). D267 does not act there (no chains, no wounds; reading commits skip the fence).
- **The first pass fenced reading PREPAREs too:** transfer ran at 0.61–0.66x main and mixed at 0.88x. Fixed as described under the reader fence.
- **App-owned at Buffered gains less on the box than locally:** about 18 ms p99 on both sides.

- **Without wounds, older commits starved:** the max latency reached 2–3 s.
- **The alternatives:**
  - Refusing a newcomer while *any* older refused commit waits on the row brought the collapse back. The fence above applies only to commits that read, which cannot chain.
  - Refusing newcomers while a single waits cost 15–20%. Singles are ordered in the chain instead (perf287's review, R1).
  - Waking only the oldest refused commit cut refusals but made hot rows a convoy, below main.

**Tests** (`crates/engine/tests/tablets.rs` unless named):
- **Chaining and wounds:**
  - `a_blind_prepare_over_an_undecided_share_chains_instead_of_refusing` (on main B is refused);
  - `an_older_prepare_chained_behind_a_younger_share_wounds_it` (hangs with the `Wound` send removed).
- **Starvation** (each fails with its rule removed):
  - `a_single_waiting_on_a_hot_row_goes_in_while_commits_keep_chaining`;
  - `the_oldest_blind_commit_chains_past_a_full_row_and_wounds_it`;
  - `a_reading_commit_gets_in_against_a_stream_of_blind_commits`.
- **Refusal waits:** `a_prepare_refused_by_a_fence_waits_behind_the_reader`. Three shards; the reader's coordinator is held still, so the fence stands while `a` is clear. 30 fenced commits are refused at most 32 times; with the refusal waiting for shares instead, 281 times.
- **Fences:**
  - `a_fence_ends_with_its_readers_last_attempt_even_with_nothing_waiting`. The reader's retry fails validation on the fenced shard. A later blind commit on the row goes in unrefused; before the fix, it was refused and never woken.
  - `a_younger_reading_commit_is_not_held_by_a_fence`. The reader's coordinator is held still, so the fence stands; a younger reading commit on the fenced row commits. With reading PREPAREs fenced, it waits behind the reader.
- **Crashes:** `a_crash_mid_chain_applies_the_decided_share_and_drops_the_one_behind_it`. A is decided but not applied on the participant, B is chained and logged behind it, then a crash: the reopen applies A and drops B.
- **Model check** (`model_check.rs`):
  - `hot_rows_chain_and_wound_across_many_shards`: Zipfian blind batches over 3, 6 and 10 shards;
  - `hot_rows_chain_and_wound_through_crashes`: the same shape on 4 shards, with crashes and mid-commit crashes;
  - `hot_rows_mix_reading_commits_and_blind_writers`: transactions and conditional writes beside blind batches on the hot rows, on 3 and 6 shards, with no commit allowed to give up with `Busy`.
- **The existing sweeps** run unchanged.

<a id="d269"></a>
## D269 — The 1.0 format freeze: format 4 is the only 1.x format, and later 1.x features take feature bits (owner decision, 2026-10-21; format, pager, manifest, wal, sst, engine; blob33, #496, ICR 0058, ICR 0059)

**Decided:** format 4 is the format every 1.x build reads and writes. Later 1.x features use the room it reserves, never a new version; 2.0 is format 5. FORMAT §13 states the compatibility promise, which takes effect with 1.0.0, and is the authority. In summary:
- **Feature sets:** `compat`, `ro_compat` and `incompat` bits in the superblock (§8.2), in the SST footer's `flags` (§5.1) and in the WAL segment header, which grows to 128 bytes (§10.2). A bit is set in both superblock pages before the first structure that uses its feature is written, so a file that doesn't use a feature stays readable and writable by every older 1.x build.
- **Unknown features:** an unknown `incompat` bit refuses the open with `UnsupportedFeature`. An unknown `ro_compat` bit refuses a writable open; reader processes open the file, and a writer opens it read-only with `read_only_fallback` (ICR 0059). Unknown `compat` bits are ignored and kept. A frozen enum's unknown value in bytes whose checksum passes is `UnsupportedFeature`, never corruption (ICR 0058).
- **Room:** the superblock's extension area (bytes 128..4088, TLV records with an xxh3 at 4088 once the first feature uses it); the manifest's must-understand (1..=127) and skippable (128..=255) edit-tag ranges (§9.3); and the reserved bytes listed in §13.1. §13.2 maps each tracked post-1.0 feature to its path.
- **Older files:** `MIN_READABLE` stays 1, so every 1.x build opens every file from 0.1.0 on. A writable open upgrades the file to format 4 first (both superblock pages), one way.
- **Not promised:** the shared-memory layout (§11), which must match exactly between processes.
- **#487** (min, max and HLL families) lands after the freeze, behind the first real `incompat` bit.

**Checked by:** golden files for every structure, frozen at 1.0 by `crates/format/tests/golden-frozen.txt`; a corpus of files written by the 1.0 release that every later build opens in CI; and, once 1.0.0 is published, a job that opens files from `main` with 1.0.0.

<a id="d270"></a>
## D270 — A packing move leaves a claimed shard alone and claims nothing itself; a change that waits on a compaction claims no shard (owner decision, 2026-10-21; tablets, engine, #724 area 2; amends D217, D224)

**Decided:**
- **A packing move honours skew claims.** An inactive shard hands its written tablet to the least busy active shard with room that no skew change has claimed (D224). It used to ignore claims, so in one pass a packing move and a skew move could both pick the same receiver before its load showed.
- **A packing move claims nothing.** Packing hands load to the active shards on purpose. So the race remains in the other order: a skew change on another shard can still pick a receiver a packing move chose earlier in the same pass, since packing leaves no claim to see. Slot reservations (`reserved`) still bound the slots, and both kinds firing in one pass happens only at a change of regime (packing runs under light writes, skew under load). Claiming each target for a dwell would allow one packing move per target per dwell: three tablets onto one shard took 321 passes instead of 301 in `light_writes_pack_tablets_onto_fewer_shards`, and a 16-shard store packing to two shards would take about one dwell per two tablets. The design comment had proposed the claim; the measurement replaced it with this.
- **A change that waits on a compaction claims no shard.** `claim_targets` claims nothing for a change touching the compacting tablet (#102's `change_waits`). It claims when `start_waiting_change` decides it again at the compaction's end. Before, the claim was taken inside `choose`, the change was then dropped, and the claim held its targets off every other skew change for its dwell (10 or 100 passes).

**Why:** #724 area 2's inventory (comment 6329234329): the two kinds of tablet move picked targets by different rules, and a dropped change kept a claim.

**Tests** (`tests/tablets.rs`, with test hooks `Engine::claim_shard` and `Engine::shard_claimed`):
- `a_packing_move_waits_for_a_claimed_shard`: with the only active shard claimed for 400 passes, no tablet moves past the shrink; once the claim runs out the three land together.
- `a_change_that_waits_on_a_compaction_claims_no_shard`: a hot tablet's split, held by its compaction, claims no shard; it splits once the compaction ends.
- Each fails without its change.

<a id="d271"></a>
## D271 — One allocator for seqnos and default timestamps; a cross-shard write over an undecided share's write is admitted (owner decision, 2026-10-22; engine, shm, #854, #816, ICR 0063; supersedes D267's chaining and wounds; amends D11, D244, D245, D263, D264)

**Decided** (#854's design note, with perf287's correctness sections and perf2's cost and #816 sections):
- **One allocator.** Every seqno a writer reserves comes from one per-engine word, `Shared::clock` (`(S, H, F)` under a lock): a group's seqnos, a cross-shard commit's id (D263), its decision's seqno. Its default timestamps come from the same reservation. shm `NEXT_SEQNO` becomes a mirror, raised after each reservation by `ShmRegion::advance_next_seqno` (`fetch_max`, ICR 0063), so it never passes a reservation, and FORMAT §11.3's publish order holds: the pending watermark first, then the mirror. No shm layout change.
- **Stamps** (variant B):
  - **A group's singles:** `T0 = max(now, H + F, last_X + 1)`, where `last_X` is the shard's own last stamp; `H' = max(H, T0 + k − 1)`; `F = 0`. Single i is stamped `T0 + rank_i`. Its rank is above every earlier single of the group on one of its rows (two on one cell never share a timestamp), and never below the single before it, so a shard's stamps follow its seqnos.
  - **A decision:** `T_d = max(now, H + 1)`, `H' = T_d`, `F = 1`. So a group reserved after it in the same µs takes `H + 1`, and cannot tie with the decision's cells (the owner's ruling).
  - **A tablet changing owner** sets `F`: the next stamp anywhere is strictly above every one handed out.
- **At open:** the seqno is seeded at replay's catch-up, before anything at open reserves one. `H` is seeded with the largest stamp handed out: every shard's last stamp once replay raised it, and the manifest's `ts_floor`, not the clock (a decision just after the reopen must not be pushed past `now`). The manifest records `H` as `ts_floor`. No format change.
- **Admission** (§1.6): a write over an undecided share's *write* is ordered by the allocator, so it no longer overlaps.
  - A blind PREPARE over it answers `Prepared` at once.
  - A blind single on such a row goes ahead.
  - What still overlaps is optimistic: a read of a row an undecided share writes, and a write to a row it read. A single waits (D263); a PREPARE is refused and woken (D249).
  - D267's reader fence stays (an older refused reader fences younger blind PREPAREs off its rows), and so do its waiting singles: they keep a stream of reading commits from starving a writer single.
  - **A PREPARE that writes a row a waiting single reads is refused until the single is logged** (`OverlapWait::Single`, woken by `end_single_wait`), the mirror of D267's refusal of a PREPARE reading a row a waiting single writes. A waiting single, once the shares it waits for are decided, is admitted without checking newer undecided shares, so without this it would read the row without the PREPARE's write while that write's decision could take the lower seqno: a lost update through `check_and_mutate`, or a missed transaction conflict (perf287's review, M1). D267 had held such a PREPARE's `Prepared` behind the single instead.
  - **A group's conditional member no longer counts its *written* rows against undecided shares** (`conflicts_with_group`, which changes D260's conditional-group rule): a write over an undecided share's read is refused by `overlaps_undecided`'s read check, and a read over an undecided write by the reads loop.
  - D267's chaining, `CHAIN_CAP` and wound-wait go. `CrossShardMetrics::{chained, wounds}` stay at 0 (ICR 0056).
- **The floors** (`ts_floors`, `ts_raises`) were removed in a second PR, with the floor in `Prepared`, `ts_order_loom.rs` and D244's mechanism (its guarantee stays, restated here). Each shard keeps its last stamp (`last_stamp`, passed to `reserve_group` as `last`) in a plain field of its own state: variant B's per-shard strictness. It is seeded from the manifest's `ts_floor`, raised by every replayed or applied record and by the shard's own reservations, and never published. The manifest's and a backup's `ts_floor` are `H` (never below the manifest's last). The test hooks `max_ts_floor` and `publish_stale_ts_floor` became `last_default_ts` (`H`), and the stale-floor case of #105 is gone with the floors.

**Why:** #816. Under D263 a later commit on a hot row had to wait for the earlier one's decision to carry its timestamp, refused (D263) or chained (D267). Chains crossing shards needed wounds: about 2.4 per cross-shard commit on the box, and without them the run deadlocked. With one allocator nothing waits for another commit's decision on a write. Measured locally (small scale, Buffered): app-owned 461K commits/s at 1 round per cross-shard commit and 0 refusals, against main's 157–182K and before #774's 308–321K.

**Cost:** one lock-protected reservation per group; the pending watermark's lower bound is the mirror, not a second lock. On x86 (callgrind) that is +50 instructions per single-group commit (commit-one +0.54%, commit-overwrite +0.44%, commit-sixteen +0.10%). One 128-bit word through `portable-atomic` measured +77 (its compare-exchange is outlined on baseline x86-64), and two locks per group +65. The prototype's inline `cmpxchg16b` was +25 per group, and level on ycsb-a at 1 and 16 threads on the box (#854 §4); the engine forbids `unsafe`.

**Drift gauge** (ICR 0064): `EngineMetrics::default_ts_lead_micros` is how far `H` is ahead of the clock now; `max_default_ts_lead_micros` is the largest lead at any reservation since open. Default timestamps run ahead of the clock only when one shard reserves more than one group a µs, or a group follows a decision in the same µs.

**Tests** (`crates/engine/tests/tablets.rs` unless named):
- **Admission:**
  - `a_blind_prepare_over_an_undecided_share_is_admitted_and_answers_at_once`;
  - `a_blind_single_on_an_undecided_shares_row_goes_ahead`;
  - `a_crash_with_two_shares_on_one_row_applies_the_decided_one_and_drops_the_other`.
- **Order:** `default_timestamps_keep_seqno_order_on_every_shard_under_cross_shard_commits` and its siblings (`d142_sweep`, seeded). They now also check the order across shards: all streams' writes by seqno, timestamps never going back, and each decision strictly above the write before it and strictly below the write after it. They fail with the decision at `H` instead of `H + 1`, and with a group ignoring `F`. On the frozen clock they check that the drift gauge reads a lead.
- **D249's overlap tests** now overlap through reads: `overlap_txn` reads a second family of the rows it writes.
- **The allocator's unit tests** (`clock.rs`).
- **M1:** `a_blind_prepare_writing_a_row_a_waiting_single_reads_lands_after_the_single` (`tablets.rs`): A undecided on `a`, a conditional single C waiting for it, and B blind across shards writing `a:p` (C's predicate column), coordinated by the shard where C waits. Over six turn orders, if C applied it is serialized before B. It fails without the refusal (C applied at seqno 8, B at 7). model_check's `hot_rows_conditional_singles_beside_blind_cross_shard_writers` covers the shape with deferred I/O, but did not reach that window in 200 seeds without the refusal.
- **The model check** in both test targets, its D267 hot-row shapes unchanged (renamed `hot_rows_blind_overlaps_*`); and a no-hang run of the contended cross-shard rows (app-owned, mixed, transfer, gate contended) at both levels.
- **`blocking_waits.rs`:** `singles_held_behind_a_share_end_closed_when_its_coordinator_panics`: the blind single goes ahead; the conditional one still waits and ends `Closed` at the coordinator's death.
- **Loom** (`clock_loom.rs`, `--cfg engine_loom`): a group and a decision reserved in the same µs against a reader's `visible_seqno`. No seqno shows before it is applied, stamps follow seqnos, and a decision is strictly above. It fails if the pending watermark is not published before the mirror rises.

<a id="d272"></a>
## D272 — Transactions in 1.0: no lock mode; conflicts stay at (row, family) granularity; the transfer gap stays open under #708 (owner decision, 2026-10-21; pigeonhole, engine, #694)

**Status: accepted** for C1 and C2 (owner, 2026-10-21). C3 was left **open** (the owner rejected accepting the gap; a perf agent investigated under #708) until **2026-10-28, when the owner accepted the `transfer` row at `Buffered` for 1.0 as a documented gap**, after #708 showed that its residual is the per-attempt cost of cross-shard optimistic commits on hot rows. Retry policy (#708 c6473225899), a client pre-check (c6473334810) and a lock mode (c6473394647: about ×1.1–1.3, and a reversal of C1) don't close it. At the default durability the row is within 1.2×. The guide documents it (Transactions, "Hot rows across shards"); the work after 1.0 is #1023.

**Decided:**
- **C1: no pessimistic or lock-based mode in 1.0.**
  - The spec's transactions have no lock manager.
  - D267's chaining and wound-wait cover blind writers on hot rows.
  - A lock or "intent" mode (D249's named follow-up) is post-1.0 if C3's investigation needs one, and the owner asked for C3 to be solved short of it.
- **C2: conflicts stay at (row, family) granularity.** *Amended by [D275](#d275) (2026-10-23): a `get` is validated per cell; `get_row` keeps the family granularity.*
  - A transaction's reads are recorded per (row, family) (`get`, and `get_row` per family, ICR 0062). A commit that touches any column of such a family in that row makes it conflict.
  - Per-cell tracking would mean qualifier-level read sets and a per-qualifier check in the SSTs. It would only remove false conflicts between transactions that read and write different qualifiers of one family.
  - The guide's transactions page documents the granularity and the modeling advice: put columns that change independently and are read in transactions in different families.
- **C3: the `transfer` row (D247's 3× rule) is not accepted.** At 16 clients and θ 0.99 it's 38× behind RocksDB's pessimistic locking at Buffered (#708, gate 2026-10-14), and the owner judged the mode unusable at that level.
  - **D267 doesn't act on it:** transfer uses only reading commits. It measured 1.05× (Buffered) and 1.22× (default durability) against main.
  - **The work:** improving it without a lock mode goes to a perf agent under #708.
  - **What it can use:** `EngineMetrics::transaction_conflicts` and `transaction_retries` (ICR 0061), `max_attempts_reading` (D267), and `transact`'s backoff (ICR 0060).
  - Until #708 lands, #694's "the transfer row is within the agreed bound or explicitly accepted" stays open.

**Also part of #694's hardening** (recorded here so the transaction decisions are in one place):
- **Write-free transactions** commit at their snapshot without validation, and never conflict (ICR 0060 part 1). This is safe because writers are validated, so serializable in seqno order; it would not hold under plain snapshot-isolation writers (Fekete et al.).
- **`transact`, `RetryPolicy` and the transaction counters** are ICR 0060 part 2 and ICR 0061; `get_row` and the write ops are ICR 0062.
- **The black-box serializability checker** (#868) runs in CI and in sweeps.

<a id="d273"></a>
## D273 — Read validation reads a column's first version only, where D271's order holds (owner decision, 2026-10-22; engine, #708 candidate 3; builds on D271)

**Decided:**
- **The invariant.** Since D271, every default timestamp comes from the one allocator, monotone in seqno. A cell's versions sort newest timestamp first, then newest seqno first among equal timestamps. So when every version of a cell has a default timestamp, **its first version holds its largest seqno**.
- **Validation** (`ShardState::conflicts`, a transaction's or conditional write's read checked at PREPARE or in its group) looks for any entry of the read `(row, family)` with a seqno above the snapshot. In a memtable where the invariant holds, it reads each column's first version, steps once, and seeks past the column only when the next entry is an older version of it. A hot row is O(columns), not O(versions). A conflict still returns at the first newer entry.
- **The fallback is exact.** A memtable is walked whole, as before, when it holds any cell the invariant can't vouch for. Its `MemEntry::explicit_ts` flag is set on every memtable a batch wrote when:
  - the batch holds any cell with an explicit timestamp, whose version can sit behind newer ones with a larger seqno;
  - the batch is a replayed record, which may come from a build before D271.

  It's a superset, so it stays exact. The decode already in `apply` (dedup's scan) notes the batch-level bit once; `apply` ORs it into each memtable it writes. The flag travels with the memtable when it freezes.
- **Write-path cost** (x86 callgrind against main): commit-one +21, commit-at +9, commit-sixteen +141 (+0.28%), the lowest worst case of four forms measured. A per-cell flag was +194 on commit-sixteen; a cold after-loop pass was +59 on commit-at, which writes explicit timestamps.
- **The invariant D273 rests on:** every write path that stamps a *default* timestamp goes through D271's allocator (`reserve_stamps`, `reserve_decision`), and anything else sets `explicit_ts`. Counter families are the standing example: their puts and operands carry D186's fixed timestamp as an explicit one, so a counter memtable is walked whole (needed for bucket increments, `merge_at`, which can land behind a newer bucket). A future ingest or import path writing memtables directly must set the flag (perf287's review).
- **SSTs keep the full walk.** A per-SST flag would need a format change. Validation already skips every SST whose newest seqno is at or below the snapshot. The SST share is measured (test hook `validate_sst_entries`; removed in #951, as no committed test read it). If it matters, the format change follows after 1.0 or under D269's `ro_compat` rules.

**Why:** #708's box decomposition: transfer at 16 clients, a cross-shard commit cycle of 570–647 µs. Validation was the largest single step (215–231 µs, 35–41%), walking every buffered version of the hot account when no conflict was found. It sits on the hot account's serial path.

**Tests** (`tests/tablets.rs`, test hook `Engine::validate_entries`):
- `a_hot_rows_validation_reads_one_version_and_still_conflicts`: a 2,000-version row validates in at most 2 entries, and a write after the snapshot still conflicts.
- `an_explicit_older_timestamp_behind_newer_versions_still_conflicts`: an explicitly older write behind 50 newer versions still conflicts.
- `a_replayed_memtable_is_validated_whole`: after a process crash, the replayed memtable is walked whole (at least 200 entries) and still conflicts.
- `a_counter_increment_after_the_snapshot_conflicts`: a counter family's `put_i64`, then an increment after a transaction's snapshot, conflicts. Every such write carries D186's fixed timestamp, so the versions tie on timestamp and follow seqno order; this passes with or without the fallback.
- `a_counter_bucket_increment_behind_a_newer_bucket_still_conflicts`: a bucket increment (`merge_at`) into an older bucket after the snapshot sits behind a newer bucket with a lower seqno, and still conflicts. It fails without the fallback.
- **Mutations:** ignoring the flag fails the second and third tests; walking always fails the first.

<a id="d274"></a>
## D274 — Transactional rows are judged against the other engine's own optimistic transactions; the bench-side row locks go (owner decision, 2026-10-22; bench, gate, #708; amends D247)

**Decided:**
- **Every store runs the transactional workloads with its own transaction API.** That covers transfer and ycsb-f's read-modify-write, plus fjall's counter increments and row deletes. Nothing is wrapped in a bench-side lock: D247's striped `RowLocks` and its mutex rows are removed, since every former mutex row has a native counterpart.
  - **RocksDB, `rocksdb` (the judged baseline):** `OptimisticTransactionDB`. A transaction takes a snapshot at its start (`set_snapshot(true)`, as Pigeonhole's transactions read at theirs), reads with `get_pinned_for_update` (validated at commit) and writes. A commit that finds a conflicting write fails with `Busy` and runs again, as Pigeonhole's optimistic transactions do. `TryAgain`, which means the memtable history was too short to validate, also runs again and is counted apart (perf287's F2). For transfer and ycsb-f the `rocksdb` engine runs on it (`RocksDbTxnRunner`); every other workload keeps the plain `DB`, so their baselines don't move.
  - **RocksDB, `rocksdb-txn` (reported):** the pessimistic `TransactionDB`. `get_for_update` takes the row's lock until the commit (the default lock timeout), a transfer locks its two accounts in key order, and `Busy` or `TimedOut` runs it again.
  - **fjall:** its `OptimisticTxDatabase`, a write transaction retried on `Conflict`: transfer, read-modify-write, counter increments (fjall has no merge operator) and row deletes.
  - **Unchanged:** RocksDB's counters (a merge operator) and row deletes (a range delete) were already native; SQLite runs immediate transactions.
  - Every store counts its retries (`txn_conflicts`).
- **Pigeonhole's rows are transaction against transaction** (the owner's ruling on perf287's F1):
  - **transfer** runs a `Transaction`, as before;
  - **ycsb-f's judged row is `pigeonhole-txn`:** its read-modify-write in a `Transaction` (read, put, commit, retried on `Conflict`). Its `commit_if` row (`pigeonhole`) is the idiomatic fast path, reported beside it.
  - **A lost `commit_if` race counts as a conflict,** as a transaction's retry does.
- **Targets** (owner, 2026-10-22), at 16 clients in the gate's `contended` step, Buffered and default durability:
  - **Judged, against RocksDB `OptimisticTransactionDB`, on throughput and p99:** a **hard floor of 1.2×** on each: RocksDB's throughput over Pigeonhole's, and Pigeonhole's p99 over RocksDB's, are each at most 1.2. The **goal is 1.0×** on both, Pigeonhole at least level; it's reported as met or not, but not judged. This applies to transfer (judged from now on; D247 reported it) and to ycsb-f (`pigeonhole-txn`). ycsb-f's SQLite comparison keeps D247's 1.5×.
  - **Tracked, not judged, against RocksDB `TransactionDB`:** within **2.5×** on throughput and p99. If the pessimistic row is more than 2× from the optimistic one on throughput, the report flags it and the owner decides.
- **report.py** judges these rows as above. **run-window.sh** runs transfer among the judged workloads, adds `rocksdb-txn` to transfer and ycsb-f, and adds `pigeonhole-txn` to ycsb-f.
- **Retries: each store's out-of-the-box policy** (owner, 2026-10-23: "We want to 'beat RocksDB' out of the box, not by adjusting it to match our approach"):
  - **Pigeonhole's judged rows** (transfer, `pigeonhole-txn`) run through `Pigeonhole::transact` with the **default `RetryPolicy`**, what an application gets from the library. Each attempt after the first is counted in `txn_conflicts`, and `Busy` is retried outside it as for every other write.
  - **RocksDB and fjall retry at once,** as their idiomatic loops do. Neither has a retry policy of its own. No competitor gets a backoff in a judged row.
  - **Backoff variants** (`--txn-backoff US`: `RetryPolicy`'s full-jitter backoff from `US` µs, 0 for none) are reported and never judged. `report.py` skips any run whose config carries `txn_backoff=`.
  - **The default `RetryPolicy`** gets tuned from measurement on transfer, transactional ycsb-f and the mixed rows at both levels. Its 100 µs base dates from before D273. The study covers fixed bases of 0, 5, 10, 25, 50 and 100 µs and an adaptive base scaled from observed commit latency. The default is proposed from the data, and an API change gets its own ICR.

**Why:** #708. D247's RocksDB row was a plain `DB` behind a bench-side 1,024-stripe mutex held from the reads to the write: no retries, and not RocksDB's transaction API. Comparing Pigeonhole's optimistic transactions against it measured something no RocksDB user would deploy. The owner wanted the comparison API to API, with the optimistic one as the bar.

**Tests** (`runners/mod.rs`):
- `rocksdb_transactions_lose_no_update`: 8 clients × 100 read-modify-writes of one cell, both kinds, lose none.
- `rocksdb_transfers_keep_the_total`: transfers among 4 accounts from 8 clients keep the total, both kinds; the optimistic kind counts conflicts.
- `rocksdb_transactions_read_what_pigeonhole_reads`: both kinds read exactly what Pigeonhole reads on transfer and ycsb-f.
- `pigeonhole_transactions_lose_no_update` and `pigeonhole_transactions_read_what_pigeonhole_reads`: ycsb-f through a Pigeonhole transaction loses no update, counts its conflicts, and reads what `commit_if`'s row reads; `pigeonhole_loses_no_update` now checks that lost races count too.
- `fjall_reads_what_pigeonhole_reads` and `fjall_runs_concurrent_rmw`: these now run on fjall's transactions.

<a id="d275"></a>
## D275 — A transaction's cell read is validated per cell; family and row reads keep their granularity (owner decision, 2026-10-23; engine, pigeonhole, #708; amends D272 C2)

**Decided** (design on #708, comment 6356115899; perf287's review, comment 6356142758):
- **What a read records.** `get` (and `get_async`) records the one cell it read, `(table, row, family, qualifier)`. `get_row` records each family it covers, as before (every family when none are named). A transaction's reads are sorted and deduplicated at commit, a family read dropping the cell reads of its family it covers. They are shared by every participant of a cross-shard commit and by its retries (`Arc<Validate>`), not copied per participant. Reads are never logged: no WAL or format change.
- **What conflicts with a cell read:** a later entry (seqno above the snapshot) of its column (a put, a merge operand or counter increment at any bucket, a cell delete, a column delete), or a later family marker of its row in its family (a family delete, or a row delete's marker, D10). A write to another qualifier, family or row doesn't.

  | later write | cell read of `f:q1` | `get_row` of `f` | `get_row` of the row |
  |---|:-:|:-:|:-:|
  | put, merge or increment, cell or column delete of `f:q1` | conflict | conflict | conflict |
  | the same of `f:q2` | **no** | conflict | conflict |
  | family delete of `f`, or row delete | conflict | conflict | conflict |
  | any write to family `g` of the row | no | no | conflict |
  | any write to another row | no | no | no |

- **The walk** (`ShardState::cell_conflicts`). Seek keys are built with the format's encoders (`encode_marker_prefix`, `encode_column_prefix`), so the escaping keeps `q`, `q\0x` and the empty qualifier apart, and the marker prefix (`00 00`) matches no qualifier.
  - **Every marker version of the row** is read, whatever the memtable's `explicit_ts` flag: a family or row delete may carry an explicit timestamp, so the row's markers need not follow seqno order, and there are few of them (perf287's P1).
  - **The column:** its first version only where D273's order holds; all of its versions (and only its) where the memtable's flag is set. That is exact for a cell read: nothing outside the column and the markers changes it.
  - **SSTs** holding anything above the snapshot are probed with the point read's filters first (`Probe::admits`): the column filter is keyed per column (row and qualifier), and every SST holding a marker adds the row's marker prefix to it, so a miss on both rules the SST out; the row filter is used only as a row filter (P3). An admitted SST is read over the markers and the column, every version (SSTs have no flag).
  - **Family reads** walk the family's row as before (D273's per-column step).
- **The group cut** (`conflicts_with_group`). A conditional member waits for the next group when an earlier member of its group wrote what it read. For a cell read, that is an earlier **single** that wrote the cell: `writes_cell` counts every mutation of the column (put, merge or increment, cell delete, column delete) and any family marker of the family (a row delete arrives expanded into markers) (P4). A PREPARE share admitted earlier in the group is undecided and left to the overlap sets (its rows are in `pending_rows`) (P5). Family reads keep the row rule.
- **Unchanged:**
  - **the cross-shard overlap sets** (`overlaps_undecided`, `pending_reads`, `pending_rows`, `held_rows`, D249/D263/D271's refusals and waits) stay keyed by row. They order commits and never report `Conflict`, so row granularity costs latency only, and M1's refusal (#886) relies on them being a superset;
  - **not validated, as before:** a family's TTL or option change, and a cell expiring by TTL between the read and the commit. These are catalog and time effects, not writes.
- **The read set** is a sorted `Vec<ReadKey>` with owned row and qualifier bytes (the design's single-buffer form saves an allocation per read and was left out: it would touch every row-hash site for no measured gain).

**Why:** D274's box run (#708, comment 6355660465): the transactional ycsb-f row at Buffered was 2.37× behind RocksDB's `OptimisticTransactionDB` (p99 18×), with about 180× its conflicts. A ycsb row has 10 fields and each read-modify-write touches one; under (row, family) validation, writes to other fields of a hot row conflicted. RocksDB validates per key.

**Measured** (AX102, io_uring, 16 shards, full scale, 16 clients, 3 reps alternating, medians; base main ab5320ce and head #917 8dfdd2c0, each with #912's bench crate; `/root/scratch/ctr274/out-d275`):

| row | base | D275 | D275 / base | `OptimisticTransactionDB` | D274 judged (D275) |
|---|--:|--:|--:|--:|---|
| ycsb-f txn, Buffered | 301.8K, p99 926 µs, 9.6M conflicts | 731.2K, p99 55 µs, 131K conflicts | 2.42×, p99 0.06× | 661.7K, p99 61 µs, 52K conflicts | 0.90×, p99 0.90×: **goal met** (base 2.19×, p99 15.3×) |
| ycsb-f txn, default | 295.8K, p99 178 µs, 652K conflicts | 352.3K, p99 128 µs, 50K conflicts | 1.19×, p99 0.72× | 154.3K, p99 241 µs | 0.44×, p99 0.53× (was already met) |
| transfer, Buffered | 95.4K, p99 2,884 µs | 105.7K, p99 2,556 µs | 1.11×, p99 0.89× | 375.5K, p99 623 µs | 3.55×, p99 4.11× (base 3.94×, 4.63×): still #708's per-attempt gap |
| transfer, default | 41.7K, p99 5,505 µs | 43.9K, p99 5,177 µs | 1.05×, p99 0.94× | 50.7K, p99 3,539 µs | 1.16×, p99 1.46× (base 1.22×, 1.56×) |

Every rep of head is above every rep of base on all four rows. ycsb-f's conflicts fall to RocksDB's order (about 2.5× at Buffered, 1.2× at default). Transfer reads and writes the one balance cell per row, so its conflicts don't change; its small gain is the cheaper walk and the shared `Validate`.

**Tests:**
- **`tests/tablets.rs`:**
  - `d275_conflict_matrix_on_one_shard`, `d275_conflict_matrix_on_a_participant`: the matrix (three reads × eleven later writes, the delete kinds included), with the write in a memtable and in an SST; the second validates on a shard that doesn't coordinate.
  - `a_cell_read_on_a_wide_row_visits_its_column_only`: a 2,000-column row validates in at most 3 entries.
  - `cell_reads_keep_escaped_and_empty_qualifiers_apart` (P2).
  - `an_explicit_older_family_delete_behind_newer_markers_conflicts` (P1).
  - `a_counter_cell_read_conflicts_only_with_its_own_increments`: increments and bucket increments of the read counter conflict, of another counter of the row don't.
- **`tests/conditional_groups.rs`:** a transaction reading another cell of a row the group wrote joins the group (one sync); after an earlier put, cell delete, column delete, family delete or row delete of the read cell, or an increment of the read counter, it waits and conflicts; a `get_row` reader waits for any write to the row.
- **`pigeonhole/tests/serializability.rs`:** the history check's keys are now two cells to a row.
- **Mutations:** each fails a test: no marker check (the matrix, P1's test, the group conflict); the first marker only (P1's test); a row-level group cut (the two join-the-group tests); a cell read validated as its family (the matrix, the escaping and counter tests); SSTs skipped (the flushed half of the matrix); no column check (the serializability history).

<a id="d276"></a>
## D276 — A commit refused over an overlap fails at once when the share it overlapped commits a write to a row it read (owner decision, 2026-10-23; engine, pigeonhole, #708 candidate 2, ICR 0066; builds on D249, D263)

**Decided:**
- **Where the doom is found.** A participant that refuses a PREPARE over an undecided overlap (`PendingOverlap`, D249) keeps the refused commit's validated reads in its `OverlapRefusal`. When a share that writes one of those rows commits there, `on_decide` has already applied it (`decide_share`). The participant then runs the same validation as a PREPARE (`conflicts`) on the reads of those rows, against the commit's snapshot (`doom_overlaps`).
- **What it sends.** If a read is stale, the participant drops the refusal and sends `Wake { Doomed }` instead of the overlap wake. This happens before `release_overlaps`, which would otherwise wake the commit.
- **What the coordinator does with it.**
  - A retry waiting for a wake fails with `Conflict` at once (`on_doomed`).
  - A round still undecided, or in its abort round, keeps the doom (`doomed`) and fails at the round's end (`on_applied`), instead of queueing the retry.
  - In both cases the commit's last participants hear `Released`: fences it set, and commits waiting behind it, go on as for any commit that runs no further attempt.
  - Otherwise the commit has ended, or it runs a later round whose PREPARE there either comes after the doom and fails validation, or was refused again and is doomed in the same pass.
- **`Released` never precedes a participant's decision of the doomed round.** The coordinator fails a doomed commit only in two places. One is `on_applied`, once every participant has answered the round's abort `Decide`. The other is a retry queued after that. So each participant has already decided the round, and released its fences' last-attempt state, when `Released` arrives. The participant that sent the doom has dropped its refusal before sending; any later wake for that priority finds no retry and no round, and is ignored as a stale overlap wake is.
- **It is exact.** It fails only commits the retry's validation would fail. The snapshot is the same across retries, and the commit's snapshot pin (`Validate::_pin`) keeps any version above it from being purged. A write to a family the commit did not read dooms nothing. A commit's own share never dooms its own refusal.
- **Counter:** `CrossShardMetrics::failed_fast` (ICR 0066) counts **once per commit, at its coordinator** (`fail_doomed`), not per participant that found it doomed: several participants may send a doom for one commit, and only the first acts.
- **Shutdown:** a doom kept for a round (`doomed`) is dropped when the shard's coordinated commits are answered without a retry (a shard's death at close, `answer_unsettled`), like the rest of the coordinator's state there.

**Why:** #708's transfer sizing at Buffered. 58% of cross-shard attempts conflict, and a conflicting attempt costs 74–77 µs against 48 µs for a successful one. Most of the difference is the refused round, the wake, and a second round that only fails validation. About 4.4M of 16.9M rounds were refused.

**Tests** (`tests/tablets.rs`):
- `a_refused_cross_shard_transaction_whose_read_goes_stale_fails_without_another_round`: B is refused over A's undecided share, and A commits a write to the family B read. B fails with `Conflict` after one round (`failed_fast` 1, two rounds in all). Without `doom_overlaps` it takes three rounds.
- `a_refused_cross_shard_transaction_is_not_failed_for_a_write_to_a_family_it_did_not_read`: the same overlap with A writing a family B did not read. B retries and commits.

<a id="d277"></a>
## D277 — The stale tail lives in the shared memtable node, so reader processes skip superseded versions too (owner decision, 2026-10-23; memtable, shm, engine, #930, #397; refines D194)

**Decided:** option (a) of #930. The writer stores the stale tail D194 computes at insert in the shared skiplist node, so reader processes jump past a finished column's superseded versions exactly as the writer does. #397, deferred on a wrong attribution of #930's profile, is undeferred and fixed by the same change.

**Why:** a reader process's hot-row reads cost 15.1 µs against the writer's 4.7 µs (ycsb-a's 16 hottest rows, row cache off; CPU time per read in a Linux VM). With the writer's index off (`PIGEONHOLE_TAIL_INDEX=0`), the writer's own reads cost 14.0 µs. So the whole gap was D194's process-local index, which reader processes did not have. With no writes running, reader and writer read paths cost the same.

**What changes:**
- **Node layout (FORMAT §11.6):** the header grows from 12 to 16 bytes, with `tail` u32 at offset 12 (a later node of the same column, or 0), and the tower moves to offset 16. The 3 reserved bytes could not hold an offset (24 bits of 4-byte units reach only 64 MiB).
- **Versions:** the memtable header's `version` goes 1 → 2, with flag bit 1 ("tails recorded", set by the writer before the memtable is published). `ShmLayoutVersion` goes 3 → 4. Writer and readers upgrade in lockstep: a version 3 process refuses a version 4 region, and a version 4 writer rebuilds a version 3 region once alone.
- **One mechanism:** D194's `TailIndex` (a paged table in the writer's memory, an eighth of the arena) is removed. The writer reads tails from the arena too.
- **Unconditional write (perf287's P2):** every insert writes `tail` (0 by default) before the node is linked, tails recorded or not, because chunks are reused without zeroing.

**Publication:** no new protocol. `tail` is written before the node's Release links, and names the insert-time level-0 successor or that node's own tail, a node linked earlier. A reader that acquired the node's link therefore sees the tail and the target's header and links. A late tail write would be harmless too: the target is older, and the field is one word. So safety rests on P2 and on validation, not on the order.

**Correctness for readers:** D194's seven conditions carry over unchanged, since readers use the same tail values. The only new reader-side condition is untrusted input. A tail read from shared memory is validated as a node (non-null, 4-aligned, header and key in bounds, height 1–16) before its link is loaded (perf287's M1), and must be in the column being skipped (P1). Anything else is `Corrupt`, never a fault or a silent skip.

**Trust (perf287's option 2 on #934):** only the writer's own `Memtable::reader()` follows tails unchecked. That process wrote them, before the node's link, into chunks its pin keeps from reuse: the trust D194's process-local index had. A reader from `MemtableReader::open` checks every tail, in the writer process too (its `open` also gets a writer pin, so trust is never keyed on the pin). The split is a private flag set only by `reader()`, kept by clones and cursors, with no conversion from checked to trusted. A type parameter would have put both kinds through the engine's `MemSet` and its memtable sources, compiling the memtable cursor twice. On the trusted path M1 and P1 stay as debug assertions, so a `record_tail` bug still fails the tests. Callgrind: validating every tail in the writer cost hotrow's as-written state 1.2% per cell (1984 to 2007); with the trusted path it is 1987 (+0.2%, within the 0.5% threshold).

**Cost:** +4 arena bytes per node (about 3–4% of a ycsb node), against the writer's index of one `u32` per 32 arena bytes. Inserts write one more word; a jump reads the node's field instead of the index's directory and page. perf2 reads the callgrind shapes and the VM reader-vs-writer measurement on the PR.

**Tests:**
- `memtable` unit tests: a bad tail (past the arena, misaligned, inside the header, at a height-0 node, at another column, backward) is `Corrupt`; reused chunks never show an earlier memtable's tails, with tails recorded or not. These run under Miri too.
- The loom test of a skip with a concurrent writer, on the node field.
- `engine/tests/tail_index.rs`: D194's seeded equivalence, plus the same state read through a reader process (jumping and stepping equal, and equal to the writer's reads; the reader must jump).
- `shm/tests/sim.rs`: a layout 3 region (and a newer one) is refused while other processes are attached, and rebuilt when the new writer is alone.

<a id="d279"></a>
## D279 — A Buffered PREPARE votes once appended, before its group's write; a decision that overtakes it waits (owner decision, 2026-10-26; engine, #932 3c, #708)

**Decided:** #932's candidate 3c, allowed by the owner at `Buffered` only (`.coord/brief-932-pick.md`), in the form of the design on #932 (comment 6410103337) that perf287 approved (comment 6410157286).

**Why:** a participant voted from `settle`, after its group's write, the apply of every member, the view publish and the turn's freeze, index and flush-spawn work. The coordinator's DECISION waited for all of it. The WAL write is a synchronous `pwrite` on the shard thread, so the vote can leave as soon as the record is appended: the coordinator then writes its DECISION while the participant finishes its turn.

**What changes:**
- **The vote.** At the end of `run_group`'s append loop, each Buffered PREPARE member with a ticket votes `Prepared { error: None }` and is marked `voted`, when its group has no sync of its own (no `GroupSync` member, no `Sync` member). Groups with a sync vote from `settle` as before, so GroupSync's guarantee that every PREPARE is durable before its COMMIT is written stays. A failed append ends the turn before the vote.
- **A decision waits for its PREPARE to settle.** The shard thread handles messages only between turns, and a group with no sync resolves in its own turn. So a `Decide` reaches an unsettled share only when the group resolves through a sync: a held segment header (#19, D200). It parks on the `PreparedShare`, commit or abort alike, and `settle` runs it once the member settles. Groups settle in order, and members in their order, so parked decisions run in seqno order. The share counts down (D278) only then. A close waits for it: `try_finish_close` waits for `prepared` to drain, and the held header's sync is already submitted.
- **A voted member that settles `Err`** (the write, the view publish, the held sync): the shard is already poisoned. The share is removed unapplied and its record left undecided in the log (no `mark_aborted`: the coordinator may have decided commit, and a partly written record may hold the PREPARE). No second vote is sent: `send_vote` asserts that a member votes once. A parked decision, or one arriving later, finds the share gone and answers not applied, so a decided commit ends `OutcomeUnknown` at its coordinator (`on_applied`, #925's rule) and the engine dies; an aborted one is released as before.

**Why it is safe:**
- **An acknowledged commit has both PREPAREs and the DECISION written.** The client's `Ok` comes only from the last count-down (D278), each participant counts down only after its PREPARE settled `Ok` and its share applied, and the DECISION is written before any `Decide` is sent.
- **No torn commit after a failure.** A participant that voted and then failed never applies its share. The other shares are applied but held (`CROSS_HELD`), so they never become durable (`durable_seqno` includes the hold) and never freeze into an SST. Behind that, a PREPARE with a ticket raised its shard's `cross_end`, and a poisoned shard answers a peer flush's `SyncBarrier` with `cross_records_durable()`, false then (perf287's point). Replay is all or nothing for Buffered (a COMMIT whose participant lost its PREPARE is dropped whole), so the next open finds the commit whole or not at all, consistent with `OutcomeUnknown`.

**Tests:** `engine/tests/it/vote_on_append.rs`:
- a failed PREPARE write after the vote answers `OutcomeUnknown` (it answered `ShardFailed` before), shows nothing, holds back a peer flush, and reopens whole or empty (perf287's T1);
- a failed view publish after the vote (`Fault::NextGroupPublish`), the same route through `Corruption` (T2);
- a decision reaching a PREPARE under a held header waits for its sync (`Engine::parked_decisions` shows it is reached); a commit answered before its I/O completed survives a process crash.
Mutations caught: no early vote (all three), no parking (a commit answered `Ok` is lost by a process crash), a second vote (the coordinator's assert).

<a id="d278"></a>
## D278 — The participant that applies a cross-shard commit last releases its seqno and answers the client; the hold lives in the allocator (owner decision, 2026-10-26; engine, shm, #932 3a, #708; ICR 0074)

**Decided:** #932's candidate 3a, picked by the owner after M0 (`.coord/brief-932-pick.md`), in the form of the design on #932 (comment 6407200875) that perf287 approved.

**Why:** the coordinator held a decided seqno in its own `pending` watermark until every participant's `Applied` reached it, then woke the client. So the client's answer and every later commit's visibility waited for one more hop and one more turn on the coordinator (M0: the `Applied` hop 1.45 µs plus A's handling and wake). Under transfer's hot account, that tail is part of the hot row's cycle, which bounds throughput at `Buffered` (#932's pause study: hot-account utilization 0.70).

**What changes:**
- **The hold moves into the allocator.**
  - `Reservation` (D271's one Mutex) keeps the decided seqnos not yet applied everywhere. It publishes their minimum as shm `CROSS_HELD` (header offset 192, layout version 6), stored under the lock.
  - `reserve_decision` stores it before the `NEXT_SEQNO` mirror passes the seqno. The coordinator no longer publishes a lower bound first: the hold is stored in the same critical section that reserves the seqno.
  - The shard-local `held` set goes.
- **A shared count of the shares still to apply.**
  - When the coordinator's DECISION is written, a `Completion` takes the client's reply and travels in every `Decide`.
  - Each participant counts down (`AcqRel`) once its share is applied and in its published view.
  - The one that reaches zero releases the seqno (`Reservation::release`), wakes visibility waiters, and answers the client, before it sends `Applied`.
- **`Applied` is bookkeeping.** It still reaches the coordinator from every participant, for the `coord` entry, D249/D276's clean-up and the close.
- **Aborts don't change.** A seqno reserved and then aborted (a DECISION never logged, or not encodable) is released by the coordinator once every participant answered.
- **Readers** take `min(NEXT_SEQNO, CROSS_HELD, every pending) − 1`, loading `NEXT_SEQNO` first and `CROSS_HELD` second (perf287's M1, FORMAT §11.3).

**Failures:**
- **A share that can't apply never counts down.** That covers an apply that fails, a close that gave up, and a dead shard. The seqno stays held for good, as before, and the coordinator answers `OutcomeUnknown` from the failed `Applied` and treats it as a shard's death.
- **Exactly once by construction:** only the decrement that reaches zero releases, and it happens only once every share is applied. No death sentinel is needed.
- **The answer is taken exactly once.** A coordinator whose shard stops (`answer_unsettled`) takes it if no participant has, so the client hears `OutcomeUnknown`. A coordinator that dies after its own apply leaves the last participant to release the seqno and answer `Ok`, which is true: the decision was written, and every share is applied.

**Correctness:**
- **D263 (visible whole):** the release comes at zero. The `AcqRel` count-down carries every apply to the releaser, and its Release store under the lock carries them to readers.
- **The DECISION is written (and synced at its level) before any `Decide` is sent,** as before.
- **D266, recovery and the WAL format:** unchanged.

**Tests:**
- `engine/tests/it/applier_release.rs` covers:
  - the last participant answers without the coordinator running;
  - a participant that can't apply (`Fault::NextApply`);
  - a dropped participant applies its queued decision;
  - a coordinator that dies after its apply;
  - a transaction and a blind commit resubmitted on the same rows at once don't stall (perf287's point 1).
- `clock_loom.rs` models the hold, the release from either thread and the reader in both load orders. The wrong order is caught.
- `clock.rs` unit tests cover holds released out of order.
- `blocking_waits`' failed-share-apply test is unchanged and passes. freeze_wake's hold helper now makes shard 1 the last applier.

<a id="d280"></a>
## D280 — The 1.0 performance bars beside #708 (owner decision, 2026-10-26; bench, engine, pigeonhole; amended 2026-10-26, 2026-10-28 and 2026-10-29)

**Decided:** besides #708 (D274), these are 1.0 criteria. Each is judged at the gate's configs on throughput **and** p99, with a goal of 1.0× and a floor of 1.2×:
- **Competitor rows:** #711, #712, #713, #759 and #760, against the gate's comparison store (RocksDB or SQLite).
- **Async (#709, #749):** 16 in flight per client reaches at least 0.83× the synchronous run at the same total in flight.
- **Application-owned (#816, #710):** at least 0.83× engine-owned mode on the same workload.
- **Backup (#715):** within 1.2× of RocksDB's time at the same size under load. Judged like for like against RocksDB BackupEngine's full copy, since a Checkpoint on the same filesystem hard-links table files; both are reported (#945; the coordinator's amendment, 2026-10-26).

**Amended (owner, 2026-10-28):**
- **#759:** judged at equal cache memory for both stores, at each store's maximum throughput, provided SQLite is confirmed saturated there. It is also judged and reported at equal offered load. The guide reports the latency-against-throughput tradeoff truthfully.
- **#708:** transfer at Buffered is accepted for 1.0 as a documented gap (the default durability passes at 1.20×). Cross-shard commit cost continues after 1.0 in #1023.

**Amended (owner, 2026-10-29):**
- **Async (#709, #749):** judged at equal client threads. 16 client threads with 16 operations in flight each must reach at least 0.83× the throughput of the synchronous run on the same 16 threads (the contended step's row). Async p99 is judged against the synchronous run with the same total in flight (256 threads), since 16 times as many operations in flight can't match the 16-thread run's latency. The 256-thread run's throughput is reported beside it. That gap is the hardware threads 256 blocking clients keep busy (all 32 on the reference machine, against 16 client threads), not an async overhead: after #1086 an async ycsb-c read costs less CPU than a blocking one (6.2 against 6.8 µs per operation).

<a id="d281"></a>
## D281 — Reader processes have a row cache, keyed on the writer's write watermarks in shared memory (owner decision, 2026-10-26; cache, shm, engine, pigeonhole, #926; refines D201)

**Decided:** a 1.0 item. Every reader process gets a row cache of its own, run on D201's epoch protocol against the writer's write watermarks, which move from the writer's memory into the shared-memory region (layout version 5). Design on #926, reviewed by perf287, with two must-fixes (M1, M2), both in.

**Why:** #397's measurement put a reader process at 0.09× the writer process on hot rows with the row cache on (the default): 48k against 545k reads per second per reader, with a p50 of about 20 µs against 1 µs. D277 closed the cache-off part of the gap only.

**How:**
- **One table, shared:** `row_epoch_slots` atomic `u64`s in the region (FORMAT §11.7), sized from the writer's row cache (one per 256 bytes of `max(row_cache, 64 MiB)`, a power of two, at least 4,096). The slot hash is specified: `xxh3_64_with_seed(seed + table, row) & (slots − 1)` (the table id added to the seed, wrapping, so the row is hashed in place), with the seed in the header, random per generation, and a hash id (1 = xxh3) an attaching process checks (perf287's must-fix on #947: a build-dependent hasher, `foldhash` over std's `Hash`, could put a reader and a writer of the same layout on different slots, and the reader would serve stale rows for ever). Golden vectors in `format_literals`.
- **The writer** raises a row's slot for every write, before the insert, when its own row cache is on (the default), and says so in the header (`ROW_EPOCHS_MAINTAINED`). A reader caches only when the flag is set (perf287: a reader caching against slots nobody raises would serve stale rows for ever). With the writer's cache off the commit path pays nothing: the always-on raise cost the cache-off commit shapes about 145 instructions a commit (1.5%), the case the owner's ruling kept the flag for. Its own cache uses the same table.
- **Per-process caches** of owned decoded rows: nothing points into the region, so a reader process's crash leaves nothing to repair and its cache pins nothing. Rejected: one cache in the region (a cross-process allocator, robust locks, shared eviction) and a per-process cache dropped whenever the view moves (useless under writes).
- **A reader's latest row read** takes its snapshot, loads the slot after it, and serves or reads and fills as the writer does. A fill is stored only while the snapshot still protects what it read (the seqlock-style check every reader read makes), so a row read from reclaimed memory is never stored.
- **Generations:** a reader's cache belongs to one region generation and is built empty at each attach. Every writer open builds a new generation, including D265's in-process recovery and the lock handover (both reopen through `open_writer`), so an entry filled against one generation's slots never meets another's (M2: the new slots start at zero, and a writer crash can lose visible `None` writes whose seqnos the next session reuses).
- **M1:** the table's offset, slot count and seed are another process's data. `ShmHeader::decode`, run at every attach, refuses a table that is misaligned, not a nonzero power of two, overlapping the reader slots or arenas, or outside the region.
- **Defaults:** 64 MiB per reader process, as the writer's (owner ruling), so N reader processes use up to N × 64 MiB, plus 16 bytes per slot for the cache's presence and admission tables (4 MiB at the defaults). The region grows by 8 bytes per slot (2 MiB). `ReaderOptions::row_cache*` and `PigeonholeReader::row_cache_stats` (ICR 0072).
- **Async reads** in a reader process (the latest point get and row read futures) go through its cache as the sync ones do (#946): a read future's attempt gets its read point's cache, and a fill passes the same snapshot check.

<a id="d282"></a>
## D282 — The 1.0 semver policy (owner decision, 2026-10-26; pigeonhole, pigeonhole-arrow, phdb; #695, #942)

**Decided:** from 1.0, `pigeonhole`'s public API, `pigeonhole-arrow`'s public API, and `phdb`'s commands and output follow semver. The internal `pigeonhole-*` crates make no stability promise, but they follow semver honestly with majors of their own. `pigeonhole` pins each of them with `=` and wraps every internal type it re-exports in a `pigeonhole`-owned type, as ICR 0044 did (#942).

<a id="d283"></a>
## D283 — The MSRV policy (owner decision, 2026-10-26; workspace; #695, #942)

**Decided:** a 1.x minor release may raise `rust-version`; a patch release never does. The changelog calls out every raise.

<a id="d284"></a>
## D284 — Application-owned mode gets background workers the application drives; engine-owned compaction threads drive the same pool (owner decision, 2026-10-26; runtime, engine, io, pigeonhole, bench; #816, #710, ICR 0078; keeps D40)

**Why:** in application-owned mode D40 starts no threads, so flushes and compactions ran in 500 µs slices on the shard threads. At the default level, #816's box check put app-owned at 0.68× engine-owned's throughput and 6.8× its p99 (a D280 bar).

**Decided:** application-owned mode still starts no threads (D40). The engine exposes its flush and compaction work as background workers the application drives from threads it chooses, like the shards.
- **API:** `Options::background_workers(n)` (default 0: the work stays on the shards) and `Pigeonhole::open_application_owned_with`, which returns `AppOwned { db, shards, workers }`. Each `BackgroundWorker` is driven with `run_once`, `wait` and `set_wakeup` (ICR 0078; `EngineOptions::background_workers` and `Engine::open_application_owned_with` in the engine). The guide tells application-owned users to give background work at least one thread.
- **One mechanism:** engine-owned mode's compaction threads drive the same runtime pool (`PoolDriver`) as built-in callers (#983).
- **Commit-path work first:** flushes, the manifest pump and spare segments (`Task::commit_path`) run ahead of compactions, and a shard waiting for memtable room takes them back.
- **Take-back:** queued tasks fall back to their shard after 10 ms. An application driver that has made no pass for 100 ms (`pool::STOPPED`) gives back the held tasks that could run (runnable, woken, failed, or asleep past their deadline), and none while it is in the middle of a slice (#1012). A taken-back compaction is dropped and picked again.
- **Inline I/O:** a worker's slice completes its I/O inside the call (`inline_io`), so the application may stop driving a worker at any time. Dropping a worker, or the engine's close, hands its work back.
- **Concurrency:** the pool's primitives and lock-order item 12 are in concurrency.md (appendix D).

**PRs:** #983 (runtime and engine, PR 1), #1010 (public API and bench flag, PR 2), #1012 (blocked tasks are not taken back).

<a id="d285"></a>
## D285 — Cross-shard protocol messages handled at safe points mid-turn on shard threads (withdrawn, 2026-10-26; perf2, #708 trim 2d, #932)

**Proposed:** cross-shard protocol messages would ride a priority lane, handled at a safe point after each group in the middle of a shard's turn, rather than waiting for the turn to end.

**Withdrawn:** step 0 measured the wait it would save at about 1–2 µs, and the lane's safe point hung the model on 5 seeds. #984 was closed. The test infrastructure it brought (`Fault::HoldPrepares`, which builds a cross-shard arrival order explicitly) was kept in #988.

<a id="d286"></a>
## D286 — At Buffered, the coordinator sends `Decide` before its DECISION is written (engine, #708 trim 3d)

**Decided:** #708's trim 3d, in the form of the design on #708 (comment 6425876718), as perf287 reviewed it (comment 6425919769).

**Why:** after the last `Prepared` at Buffered, the coordinator's path was serial: queue the DECISION (~1.9 µs), write and settle its group (~2.2 µs), send `Decide` (~1.7–2.0 µs), then the hop (~2.1 µs) and the participant's apply (~1.5 µs) (#708 comments 6422171206 and 6425793394). The DECISION's write and the `Decide` hop and apply now overlap: ~3–4 µs off the commit, and off transfer's hot-row cycle, since the next transaction's snapshot waits for the release.

**What changes:**
- **The early `Decide`.** `on_prepared`, on a Buffered commit decision, builds the `Completion` with `remaining` = participants + 1 and sends `Decide { commit: true }` to every participant at once (`decide_early`, `Coord::decide_sent`). It then queues the DECISION as before. GroupSync and Sync keep the old order.
- **The DECISION's count-down** (`settle_early_decision`). A written DECISION counts down its one in its settle, not at the append. That is after the group's write and view publish, and after a held header's sync (D200), so the hold outlasts a header that could still keep the record out of the file. A DECISION appended and then failed in its write (`fail_all(.., true)`) has a ticket and commits, answered `OutcomeUnknown`, as before.
- **An early-decided DECISION that ends unlogged.** The coordinator was poisoned before the DECISION's group admitted it, or an earlier member's append failed in that group (`fail_all(.., false)`). It sends no abort `Decide` after the commit one and doesn't `mark_aborted`. It leaves its count, so the seqno stays held and the commit is never visible, and it answers `OutcomeUnknown`. The coordinator's `finish_applied` then treats it as a shard's death (`not_applied`), as for a share that can't apply. On reopen there is no COMMIT, so the PREPAREs are dropped, consistent with `OutcomeUnknown`.
- **What ends the hold's visibility stall** on a poisoned coordinator: inside the failed instance, `shard_died` ends the visibility waits; the poison records the instance's failure, and with automatic recovery the supervisor swaps in a reopened engine (D265), where the commit is absent and later commits are visible. Without recovery the instance stays failed, as for any poison.
- **`Applied` can now arrive before the DECISION settles.** `on_applied` keeps the coordinator's entry until both are in (`Coord::decision_settled`, `finish_applied`).
- **Early `release_overlaps` and `doom_overlaps`** (D249, D276) on a commit that then ends unlogged only make waiters retry against a write that never lands: liveness, not correctness.

**Why it is safe:** the seqno stays in the allocator's held set (`CROSS_HELD`, D278) until `remaining` reaches zero, and one count is the DECISION's. So a commit visible or answered `Ok` always has its DECISION written (in the page cache at Buffered, so it survives a process crash), as before. A held share is never durable and never reaches an SST (D279's argument).

**Tests:**
- `engine/tests/it/early_decide.rs` (`Fault::HoldDecisionRecords` keeps the DECISION unwritten while the participants apply; `Engine::abort_decides_sent`):
  - nothing visible or answered until the DECISION is written, then committed and surviving a process crash;
  - perf287's path 1: the coordinator poisoned by an unrelated single's failed write before the DECISION's group: no abort `Decide`, `OutcomeUnknown`, nothing visible, absent after a reopen;
  - path 2: an earlier member's append failing in the DECISION's group: the same;
  - a failed write after the append: committed (visible) and answered `OutcomeUnknown`, as before.
  
  Mutations caught: no +1 (all four fail); the unlogged DECISION taking the old abort path (paths 1 and 2 fail).
- `pigeonhole` `recovery.rs`: the poisoned coordinator's held commit ends with the recovery swap; the commit is absent and a later commit on the other shard is visible.
- `clock_loom.rs`: the coordinator's two count-downs (its share and its DECISION) racing the participant's; release exactly once, never visible before the DECISION is written. The model without the DECISION's count panics.
- The D279 parking test (`vote_on_append.rs`) and D278's (`applier_release.rs`) pass unchanged; the early `Decide` reaches a held header's PREPARE and parks.

<a id="d287"></a>
## D287 — A counter family's flush combines its memtable's operands, guarded by the slot's other sources (perf287; engine, #713, D280; refines D186)

**Decided:** a flush of a counter family passes `GcPolicy::other_sources`, so D186's operand combining applies to the one frozen memtable a flush writes. Before, `flush_gc` left it `None`, which D186 reads as "unknown, no combining": every `incr` reached L0 as its own entry, and a hot counter's read folded every operand since its last compaction. That's the counter-read tail of #713: on the AX102, 62–66% of a slow read's fold was in L0 SSTs.

**Why it's safe:** D186 combines two operands only if no other source of the slot can hold a delete with a seqno between theirs. A frozen memtable M spans seqnos `[lo, hi]`, and every other source of its slot lies entirely below `lo` or above `hi`:
1. **Older sources (the slot's SSTs, older frozen memtables) are below.** A memtable freezes only once all it holds is durable (D227), so no lower seqno lands in a newer memtable. That holds on every path that queues a flush: size and forced freezes (moves, WAL unpins, `all`), room-wait freezes (D124, `freeze_with::<true>`), and the close's in-place flush (#111, after the same deferral). A moved or merged tablet's SSTs were flushed before the change.
2. **Newer memtables are above,** by the same rule.
3. **A cross-shard share not applied here yet lands above.** Once decided, its apply seqno is held (`CROSS_HELD`, D278), and `durable_seqno` stays below it; M froze at or below `durable_seqno`. Undecided, its apply seqno isn't reserved yet. So prepared shares aren't listed: their commit id (D263) is never applied.
0. **Open and replay** flush recovered memtables without GC (`write_memtable`), including a replay that spills and the open's flush after a spill or a layout change, so they combine nothing. A recovered memtable kept by a same-layout open holds only its slot's records above the slot's flushed-through, with the allocator seeded above them, so its later flush meets 1–3, though replay itself isn't in seqno order.

**Read points:** the flush's GC takes them when it runs: live snapshots, durable snapshots, and the oldest reader process's pin. One created after M was queued (a snapshot, or a reader process pinning a view) reads at `visible_seqno` or `durable_seqno`, both ≥ `hi`, so it never splits M's operands. One released meanwhile only merges stripes nobody reads.

**How:**
- The shard records the slot's other sources in the `FlushItem` when it queues a counter family's flush (`counter_sources`, in `freeze_with` and `requeue_frozen`): the slot's SSTs with their key and seqno ranges, and its other memtables (exact ranges for frozen ones, unbounded above for the active one). Sources starting above `hi` are left out.
- Real ranges rather than an empty list: the GC then checks the argument on every pair, and simply doesn't combine across an overlap. Debug builds assert there is none.
- D187's bottommost purge is untouched: a flush is never bottommost.

**Not in D287:** the active memtable's share (34–38% of a slow read's fold) is a follow-up, which needs its own design.

**Tests:** `engine/tests/it/flush_fold.rs`:
- one counter, one combined operand;
- a snapshot splitting the run;
- a delete between operands, every read point unchanged;
- consecutive flushes;
- a source inside the memtable's range keeps every operand (a test hook, `FlushGcMutation::CounterSourceInside`);
- a decided share held while the counter slot's freeze defers, then the flush combining it and a reopen;
- a share decided after a flush landing above it;
- a replay that spills, then a D287 flush and a compaction.

With the old `None`, 4 of the combining tests fail. The `counters` model-check targets cover the rest under sweeps, including shard-count changes across reopens.

<a id="d288"></a>
## D288 — A filtered scan's sources settle only up to the merge's frontier (2026-10-27; compaction, engine, format, sst, #711; refines D22)

**Decided:** design on #711 (comment 6433512006), reviewed by perf287 (comment 6433582625) with two must-fixes, both in. A filtered source under a merge keeps a key that is only a lower bound on its next admitted entry, and the merge settles only its top, up to the next source's key. PR 1 covers memtable sources and the merge protocol; PR 2 covers `SstIter` and `LevelIter`.

**Why:** D22 filters each source on its own, and each source's settle looped until its next admitted entry. A source with nothing admissible near the scan's position therefore walked ahead of the merge, through every later row of the tablet, while other sources supplied the rows the scan returned. On time-series-range (#711), each scan's memtable source walked every later entity's newer points: 23K filter checks per scan against RocksDB's 6.9K steps, about 85% of client CPU. A filtered row read could walk the same way past its row.

**How:**
- **`Cursor`** gains three provided methods: `settled()` (default true), `settle_until(bound)` (default no-op) and `may_park()` (default false). `settle_until` parks only on an entry strictly greater than `bound`; an entry equal to it is checked (perf287's must-fix: a source parked on the runner's key with the lower index would otherwise stay on top unsettled for ever).
- **`FilteredCursor::lazy`:** a move lands without filtering, and `settle_until` runs D22's verdict loop up to the bound. An unfiltered cursor built lazy stays eager, since it has nothing to settle.
- **`MergingCursor`:** heap keys are lower bounds. After every move, through every exit (the `rebuild` paths, the runner swap, the top that stays, and the pop of an exhausted top), the merge settles its top up to the runner's key until the top is settled or the heap is empty (perf287's must-fix). Each round settles the top, exhausts it, or moves it strictly past the runner's key, so the rounds end.
- **A `lazy` flag on the merge,** derived from its sources (`may_park`) at every heap rebuild, so it can't be missed (perf287's nit) and compaction, point gets and unfiltered scans test one bool per move (perf287's should-fix).
- **A lazy source checks the entry it lands on once,** as an eager one does: an admitted landing settles it at once, and a rejected one parks with its verdict kept, so settling doesn't check that entry again.
- **The engine** builds every memtable source lazy (`mem_sources_from`). A filtered scan's lane and a filtered row read set their merge lazy.
- **Results are unchanged by construction:** the filter is a pure function of the key, and snapshots, deletes and TTL are resolved above the merge (`CellResolver`).
- **PR 2 (planned):**
  - `SstIter` parks on the index separator without loading the next block, and `LevelIter` on the next file's `smallest_key` without opening it.
  - The async read-ahead (`upcoming(1)`) predicts from the merge's top only.
  - These are perf287's points; a parked source that pays a block read per tablet open would keep most of the SST cost.

**Tests:**
- `compaction/tests/lazy.rs`:
  - a lazy merge against the eager one, over random sources (equal keys across sources included), filters and movement sequences;
  - an error partway through a settle, then a seek;
  - equal keys across lazy sources (this hangs if a source parks on its bound);
  - every movement method, `skip_column` returning true included (perf287's should-fix);
  - the #711 shape: a source with nothing admissible moves at most once past the merge's frontier, where eagerly it walks all 1,050 entries.
- The pigeonhole model test adds a qualifier-prefix scan after each scan, checked against the model's answer restricted to the prefix. It draws no randomness, but fewer reads shift the shared sim fault RNG, so older failing seeds may not replay.
- `readshapes`' `scan-interleaved` shape: a memtable source that parks once per row between an SST's admitted entries, the regime where lazy costs one sift per park.

**Follow-up:** a lazy source left alone in the merge still settles to its end, past a row read's or a bounded scan's upper bound. The merge could settle up to the resolver's upper bound instead. That was not in the reviewed design, so it comes after PR 2.

<a id="d289"></a>
## D289 — Engine-owned shards run on a load-sized set of pinned driver threads (owner decision, 2026-10-27; runtime, engine, #760, #759; ICR 0079; amends D198, D235)

**Decided:** option (a) of the shard-threading note (#760, perf287's revision 2, comment 6434752774; owner, comment 6441951893).
- **Drivers:** k pinned driver threads run the n shards' turns. Shards and their data are unchanged.
- **PR 1:** a fixed k (`shard_threads`, default 0: a thread per shard, as before), plus the inventory of calls that can block inside a shard's turn (below).
- **PR 1's fixed-k A/B** (#997, comment 6446578729; AX102, 16 shards) found no fixed default; the default stays a thread per shard (coordinator, 2026-10-27).
  - **Light load (sparse-wide buffered):** k = 1–2 put p99 at 34–38 µs against 395–553 µs at k = 16, at flat ops/s.
  - **Heavy shapes lose throughput as k shrinks.** At k = 4: ycsb-f −29%, transfer −18%, ycsb-a −9%. At k = 1: −66–70%. At k = 8: −8% and −1.5%.
  - **Ring waits** end 67–78% of ycsb-f's driver passes at every k, including 16. Spinning with non-blocking reaps while I/O is in flight removes them (+6–11% ops at k ≤ 4).
  - **No-yield:** D198's yield removed at the driver level reproduced #996's trade, and stays out.
- **PR 2:** the load controller, moves at quiet points, the spin through in-flight I/O, and the owner's CPU budget (ICR 0081). Design on #760 (comments 6446658819, 6446737262 and 6446985810), reviewed by simp724 (6446778188). Below: "How the controller runs" and "The CPU budget".
- **Client combining** (D198's C2) stays on hold.
- **D198's yield stays.** The first step was to stop a pinned shard thread's spin from yielding (#996). On 16 per-shard threads that moved the tail rather than removing it, and #996 closed (comments 6442595313 and 6443366250).
  - **Never yielding:** sparse-wide put p99 fell 60%, but ycsb-f's p99.9 rose 28–45%: clients woken onto a spinning shard's CPU waited out the window.
  - **A 50 µs no-yield prefix:** it kept only an 11% put gain.
  - **Next:** yield against no-yield is one arm of PR 1's fixed-k A/B, where only k threads spin.
- **Unpinned shard threads** come back to the owner only if a second #760 run and cli692's ycsb-f check agree. On ycsb-f (#759 round 5), unpinned shard threads raised row-read p99 by 8% and p99.9 by 18%, and cut ops/s by 3.5%.

**Why:** #760's put p99 (444–791 µs against a 20.3 µs floor) is queue wait for a parked shard thread whose pinned core a saturating client holds. The wakeup reaches the CPU after one EEVDF slice (p50 987 µs on Linux 6.8).
- Fewer, busier threads park less. 8 shards gave 27–28 µs at flat ops/s, but they hold half the memtable arena.
- A 2 ms spin reached the floor, but cost 5% of ops/s and about 5 cores.

**How a driver runs (PR 1):** shard `i` runs on driver `i % k`. Each pass runs every held shard's turn in order, each up to its 500 µs slice. While own-ring I/O of any of them is in flight, the driver waits on its ring. Otherwise it spins once for all of them (D198), and then it parks.
- **Wakes:** every held shard's wake target is the driver thread. Each shard announces sleep at the end of its own turn, so a message sent after that wakes the driver.
- **Busy accounting (D256):** each turn's time goes to its shard. The spin's time is split evenly over the shards that handled a message since the last park.
- **Shutdown** returns the handlers in shard order.
- **Names:** with a thread per shard (`shard_threads` 0, or at least the shard count) the threads keep the names `pigeonhole-shard-{i}`. Otherwise every driver is `pigeonhole-driver-{d}`.
- **Placement is round-robin, not blocks of n/k:** packing (D217) keeps shards `0..active` busy, and round-robin spreads them over the drivers where blocks would put them all on driver 0.

**How the controller runs (PR 2):** `RuntimeConfig::adaptive_drivers`. In `pigeonhole` it's **on by default** (amended below, 2026-10-28): `Options::adaptive_shard_threads`, for engine-owned opens without a fixed `shard_threads`. `adaptive_shard_threads(false)` keeps one thread per shard, as before D289.
- **Why it was opt-in at first (the owner, 2026-10-28, #1006):** six box rounds showed the mechanism sound but the resize policy noisy across load phases.
  - **Round 5** (3f83e186): transfer, ycsb-a and ycsb-f level with main; sparse-wide put p99 51/350 µs against 236/489.
  - **Round 6** (ec922c8c, after round 5's fixes): ycsb-a −5% and sparse-wide's tail gain lost. The slow-pass rule grew the set on idle windows between a load and a run, ycsb-a at 8 drivers sat just under `GROW_BUSY` with no signal, and sparse-wide's warm-up sibling wait (0.2–0.7) exceeded its steady-phase value (0.04–0.08).
  - Each round fixed one phase-dependent edge and exposed another.
  - **The follow-up is #1015:** per-phase signal traces, then rules that hold across phases, then default-on once two consecutive unchanged rounds are level.
  - **The trace (#1015, ICR 0079's amendment):** `Pigeonhole::driver_trace()` logs every window, and the bench's `--driver-trace` writes the windows between its phase marks. Without the controller, the trace starts an observe-only one that logs what it would decide but never resizes, so fixed k and a thread per shard give the same signals.
- **Without the controller,** `force_driver_target(None)` (tests, the bench) returns the target to the drivers started rather than leaving it where it was forced.
- **Start:** all the ceiling's drivers start pinned, and the shards start one per driver (target = ceiling). A heavy load never starts short of threads, and a light one shrinks within seconds. Shard `i` belongs to driver `i % target`.
- **The controller** runs between passes on whichever driver first finds its 100 ms window over (a try-lock, so no driver waits for it; one Relaxed load per pass otherwise). Not only driver 0: driver 0 parks like any driver, and with the load on another driver's shards nothing would grow the set (simp724's review of #1006, `a_load_on_another_drivers_shards_grows_the_set`). A window longer than 200 ms ran with every driver parked, so it is dropped rather than averaged in, where its diluted busy would read as a light load. It reads each driver's counters (Relaxed): busy (turn time, excluding spin), passes, slow passes (over 100 µs), sibling wait and ops (messages and slices), plus every shard's producer wakes. Only drivers below the target count towards busy, slow passes and sibling wait, so during a shrink's moves the misplaced shards' time is missed for a window or two.
  - **Grow** (doubling the target, up to the ceiling: a driver's busy saturates at 1 and can't say how many more the work needs; stepping up by one left transfer at 2–12 of 16 drivers through its measured phase, −10% in #1006's second A/B) when the active drivers' sibling wait is more than 0.15 of their busy, summed over the drivers and 20 windows (2 s), with at least 100 ops per window. A nearly idle window's ratio (1.1–2.2 at 0.1% busy, between a bench's load and its run) grew ycsb-a and sparse-wide in #1006's fifth A/B when windows were averaged. The backstop is the busiest driver's awake-busy above 0.9, averaged over 10 windows, with the same ops guard.
    - **Changed by #1015's first round** (#1015 comment 6464936496), which traced every window of the four shapes at the default, fixed k = 2/4/8 and the controller.
    - **The rules before it:** 10 windows, busy above 0.75, and more than 1% of passes over 100 µs.
    - **Sibling wait alone ranked every k correctly**, and in every measured run where growing was right, it fired wherever busy or slow passes did.
    - **Slow passes misfired outside the measured phase:** 50–100% in the settle step on a few ops a window, and in load phases on flush and compaction slices with nothing waiting. The controller grew ycsb-a 4 → 8 in its load, at wait 0.03. Slow passes now only hold off a shrink.
    - **Over 20 windows,** sparse-wide's highest wait at 2 drivers was 0.13, against one 10-window spike of 0.16 that grew it to 4 for 40 s. ycsb-f at 8 (0.27) and transfer at 8 (0.15 median) still fire.
  - **Sibling wait** is, for each turn that handled work, the time from its pass's start to the turn's start: how long that work waited behind other shards' turns (at most: work that arrived mid-pass waited less). It is zero for a lone shard. It sums waits that pass length misses: transfer at two drivers was neither busy nor slow, but each commit's several hops waited behind sibling turns, and it lost 6% (#1006's fourth A/B). Over busy, it says how long messages queue relative to how long they're served, under a closed or an open loop alike (simp724's design note on #1006, comment 6455726831). It replaced the 100 µs pass rule's blind spot without a throughput probe.
  - **The threshold, from #1006's fixed-k round** (AX102, 2026-10-28, two reps; `--shard-threads k`, the signal logged over the measured phase). The line falls between the loads that gain from another doubling and sparse-wide at 2, where its tail gain is. Summed over the drivers rather than the highest driver's ratio: a nearly idle driver's ratio is noise (0.57–0.64 for sparse-wide at 8, at 2% busy).

    | shape | drivers | Σwait/Σbusy | ops/s | the next doubling |
    |---|--:|--:|--:|--:|
    | transfer | 2 | 1.57–1.62 | 90–95K | +50% |
    | transfer | 4 | 0.54–0.55 | 137–139K | +22% |
    | transfer | 8 | 0.09–0.10 | 169K | +2% (stays at 8) |
    | transfer | 16 | 0.00 | 172–173K | |
    | ycsb-f | 8 | 0.23–0.27 | 307–311K | +5% |
    | ycsb-f | 16 | 0.00 | 325–326K | |
    | sparse-wide | 1 | 0.16–0.19 | 95–98K | grows to 2 |
    | sparse-wide | 2 | 0.04–0.08 | 93–98K | (stays) |
    | sparse-wide | 4–16 | ≤ 0.02 | 89–99K | |
  - **Shrink** straight to the drivers the work needs, `ceil(Σbusy / 0.5)` and at least two, when over 50 windows producer wakes per op are above 0.10, that count is below the target, and no driver has slow passes.
    - **The threshold was 0.05 before #1015's first round.** Over the measured phases' 50-window spans, sparse-wide read 0.107–0.82 wakes per op, and ycsb-f, transfer and ycsb-a at most 0.082. At 0.05, ycsb-f shrank 16 → 8 and regretted, which was round 6's loss.
    - **At least two:** one driver never paid off. The controller took sparse-wide to 1 twice and regretted both within 2 s (wait 0.27). Two holds its tail gain (put p99 33–43 µs against 553 at 16). Stepping down one at a time took a light store about 100 s from 16 to 2, past the bench's warm-up and most of its measured phase (#1006's first A/B, comment 6451990090).
  - **No shrink without load:** at least 100 ops per window on average. An idle store's drivers park and cost nothing, but shrinking one in a gap between bursts left the next burst regrowing through its first seconds (#1006's third A/B: every heavy run started 16 → 2).
  - **No shrink regret (#1015's second round):** a shrink is undone by the grow rule, on the sibling wait it causes, not by comparing ops per window before and after it.
    - **Until then:** a shrink after which the next second's ops per window fell more than 3% was backed up by doubling, and the level it backed up to became the shrink's floor until the load halved.
    - **Why it went:** at a fixed driver count, sparse-wide's ops per window fall more than 3% in a second against the previous five about half the time (42–56% of comparisons, round 2; 50–53% at a fixed 2 in round 1; still 22–29% at 10% over 5 s). In round 2 the controller shrank sparse-wide 16 → 2, regretted at random to 4, and the floor held it at 4 for the rest of the measured phase: put p99 479–532 µs, where a fixed 2 gives 33 µs and the best throughput of any count (97.5K).
    - **What covers its cases now:** ycsb-f's 16 → 8 → 16 is prevented by the 0.10 wakes-per-op threshold (ycsb-f reads 0.06–0.07), and a shrink that makes shards wait on each other's turns (transfer at 2: wait 1.6; sparse-wide at 1: 0.27) grows back on sibling wait. The 60 s damping still doubles the next shrink's windows after a grow that undoes one.
  - **No throughput probe:** a periodic try at twice the drivers, kept if ops rise, was proposed (#1006, comment 6454108154) and dropped for sibling wait. Under a fixed offered rate the queueing shows only as latency, so a probe would be undone while the cost stayed, and a 3% gain test is inside the box's run-to-run noise (the regret's fate, above).
  - **Damping:** no resize within 2 s of another. A shrink that a grow undoes within 60 s doubles the next shrink's windows, up to 800 (as D255).
- **Moves happen at quiet points.** A driver hands a shard that belongs elsewhere to its owner only between turns, and only with its own ring quiet (nothing of the thread's in flight).
  - **Why not `release()`:** the design moved a shard through `release()`, which drives the thread's ring to quiet inside the move. On a driver that ring is shared by all its shards, so the wait would stall the shards that stay. A quiet point costs them nothing; the price is that a move may wait. #1006's fifth A/B measured it: over 47 resizes across four shapes, the slowest driver held only its own shards within 212 µs and 6 passes of seeing the new target (ycsb-f, with in-flight I/O); every other resize moved within the pass that saw it. So moves need no drain fallback (simp724's should-fix 1).
  - A moved shard's I/O completes only on the ring that submitted it (#402). So nothing is left on the old ring, and no wait inside a turn comes to depend on another driver's ring (#1002, fixed by #1003).
  - The source takes the shard out of its list, so it announces no further sleep for it. It pushes the shard onto the adopter's handoff queue, then wakes the adopter.
  - The adopter drains its queue at the start of each pass, points the shard's wakeups at itself, and runs the shard's turn before it next parks. A producer that read the old target woke the source, and the adopter's turn finds its message (the loom model `loom_a_message_racing_a_driver_move_is_found_by_the_adopter`).
- **No steals:** the design had moves and steals (an idle driver taking a busy one's shard). PR 2 has moves only. A steal breaks `i % target` placement, so the target alone would no longer say where a shard runs, and settling and the controller's per-driver view would need a placement table. The A/Bs showed no imbalance below the ceiling that a steal would fix: a busy driver grows the set, and at the ceiling every shard has its own thread. Steals come back only if a shape shows one driver saturated while others idle at the same target.
- **Shutdown:** `Runtime::stop` closes the drivers before the inboxes: no move after that. A driver holding no shard exits once its handoff queue is empty, so a shard is never handed to a driver that has gone.
- **Spin through in-flight I/O:** with own-ring I/O in flight, a driver spins first, polling its queues and reaping without blocking every 64 polls, before it waits on its ring. In #997's A/B, ring waits ended 67–78% of ycsb-f's passes, and this arm gained 6–11% ops at k ≤ 4.
- **A cross-ring wait's resolver** wakes the waiter's ring wait (simp724's note on #1003), so the wait ends when the operation completes rather than at its 1 ms slice. `cross_ring_wait_slices` counts the slices that still run out.
- **Bench and tests:** `driver_target()` / `drivers_settled()` (engine and `pigeonhole`, doc-hidden) report the target and whether every shard is on its driver; the bench's warm-up does not end while either moves, and records `drivers`. `force_driver_target` fixes the target for tests.

**The CPU budget (ICR 0081; owner, 2026-10-27, #760 comments 6443979201, 6444135824 and 6446722456):** one function sizes the engine-owned threads from the physical cores the process may use, after its affinity mask and a container's CPU quota (`pigeonhole_io::sys::default_shards`).
- **Shards:** one per core, as before (D220).
- **The driver count:** a thread per shard at most (one per core with the default shard count). That is the controller's ceiling: under full load a store keeps a thread per shard's throughput (#997's A/B: ycsb-f −8% at 8 of 16), and the controller shrinks a light one.
- **The profiles differ in the compaction share** (`Options::cpu_profile`). These are placeholders until PR 2's compaction-share arms (c = 2, 4, 8 at 16 cores):
  - `Embedded` (the default) gives flush and compaction a quarter of the cores, leaving the application the rest and every SMT sibling;
  - `Server` (the clients are elsewhere: another container, IPC, the network) gives them half.
  - Both scale with the cores (D252's fixed cap of four is gone), at most one per shard, since a shard runs one compaction at a time.
- **Explicit settings win:** `shard_threads(k)` fixes the drivers (the controller off), and `compaction_cores(c)` is kept as given.
- **Application-owned mode** starts no threads (D40).

| Physical cores (after limits) | Shards | Shard threads (the controller's ceiling) | Embedded compaction | Server compaction |
|--:|--:|--:|--:|--:|
| 1 | 1 | 1 | 1 | 1 |
| 2 | 2 | 2 | 1 | 1 |
| 4 | 4 | 4 | 1 | 2 |
| 8 | 8 | 8 | 2 | 4 |
| **16 (AX102)** | 16 | 16 | 4 | 8 |
| 32 | 32 | 32 | 8 | 16 |
| 64 | 64 | 64 | 16 | 32 |
| 128 | 128 | 128 | 32 | 64 |

The AX102 row is measured: 16 drivers is today's default, and 4 compaction threads D252's. The larger rows are reasoned, since there's no larger box. Compaction work scales with the write rate the drivers carry, and a shard compacts one job at a time, so the share stays useful up to one per shard.

**The invariant: no wait inside a turn may depend on another shard's turn.** A wait inside a turn may depend only on I/O the thread reaps itself, or on other threads. A driver blocked inside shard A's turn runs no sibling, so a wait that needed shard B's turn would deadlock whenever B shares the driver.
- **Precedent:** application-owned mode already lets one thread drive several shards (the guide's async chapter), so the engine already keeps this.
- **simp724 checked the in-turn waits** (#997 review): the WAL's `reap_for_wait`, the rollover and slot syncs, and pager growth all wait on I/O and reap the thread's ring, so a sibling's I/O still completes. The manifest writer's `commit_req_from_thread`, which finishes a pump's root commit itself, runs only from application threads.
- **New code** that waits inside a turn must keep this. PR 2's moves don't lift it, since they happen only at turn boundaries.

**Calls that can block a driver inside a turn (PR 1's inventory).** While one shard's turn blocks, its siblings on that driver wait. Found by reading the code at 2ac77f42. Durations are estimates. The defaults have flush and compaction on D252's compaction threads, off the shards.
- **Every durable group:**
  - The WAL group write (`wal/src/stream.rs` `write_buf`) is a synchronous `pwrite` into the page cache. That's microseconds, or milliseconds under dirty-page throttling.
- **Some turns:**
  - A manifest pump slice writes its delta synchronously (`manifest.rs` `append_delta`). Its `reclaim` takes the pager's allocator lock, which another thread may hold across file growth.
  - A conditional write's evaluation reads SST blocks synchronously on a cache miss (`shard.rs` `read_latest`).
- **Rare, in milliseconds:**
  - **WAL rollover with no spare segment:** an inline `durable_sync` (`stream.rs` `rollover`), when a group is larger than the segment's last quarter or a spare's preparation failed. The WAL holds a group back before that otherwise (`wal_held_back`, which doesn't block).
  - **Growing a WAL slot:** fallocate plus `sync_all` (`take_slot`).
  - **A rollover while the previous header's sync is still in flight** (`rollover_waits`).
  - **A spare segment's fallocate,** once per segment.
  - **Pager file growth:** fallocate plus `sync_all` under the allocator lock (`pager/src/lib.rs` `allocate_from`).
  - **io_uring EAGAIN backoff.**
- **With `compaction_threads = 0`** (the engine crate's own default, and application-owned mode without workers), flush and compaction slices run on the shard and do synchronous SST writes and reads too.
- **Close and open only:** the final sync and the final close's root commit, and the open's file extension and syncs.

PR 1 changes none of these. PR 2's moves take a blocked driver's other shards only at its turn boundary, so the box A/B's per-turn time decides whether any of these needs to yield to siblings instead.

**Tests:**
- `runtime/tests/modes.rs` runs the engine-owned suite with every shard on one driver and with two: echo, FIFO, cross-shard forwarding, background tasks, wakes, sleeping tasks, latency bounds, shutdown and lost-wakeup round trips.
- `drivers_hold_shards_round_robin_and_handlers_return_in_order` checks placement, thread names and the handler order.
- `a_driver_charges_its_spin_to_the_shards_that_worked` checks the spin split. Charging every shard fails it.
- `pigeonhole/tests/model.rs` takes `PIGEONHOLE_SHARD_THREADS=k`. Sweeps run it with 1 and 2.
- **PR 2:**
  - `modes.rs` runs the engine-owned suite with the target forced through 1, 2, 3 and back every millisecond, plus `shards_move_between_drivers_under_traffic` (300 resize rounds, more than 100 moves, every reply and the handler order kept).
  - `driver_ring.rs` moves shards with io_uring reads in flight.
  - The loom model above.
  - `a_load_on_another_drivers_shards_grows_the_set`: at two drivers with the load on shard 1 alone, driver 0 parks and driver 1's passes grow the set (it fails with the controller on driver 0 only).
  - The controller's unit tests: the shrink in one step and no lower than two, growth on a saturated driver and on sibling wait over 20 windows (not on slow passes alone), no shrink of an idle store, and a shrink that stands through an ops dip without sibling wait and grows back with it.
  - #1015: `a_trace_without_the_controller_logs_its_decisions_but_never_resizes` (runtime), and the bench's `a_traced_run_marks_its_phases_between_the_driver_windows`.
  - `pigeonhole/tests/model.rs` takes `PIGEONHOLE_DRIVER_CHURN=1`, forcing seeded resizes after one step in ten.

**Amended (owner, 2026-10-28): the controller is on by default.** After #1015's tuning (#1017) passed two consecutive unchanged box rounds, the owner made default-on conditional on a ycsb-a `Buffered` ×3 off/on run being level.
- **That run** (main 70e0175a): off 1443K/1536K/1530K ops/s, on 1516K/1467K/1516K, with p99 level.
- **The fresh gate:** sparse-wide's `Buffered` put p99 was 66–107 µs on against 545–909 µs off, at level throughput; transfer, ycsb-a and ycsb-f were level.
- **The change:** `adaptive_shard_threads` became public and defaults to true (#1082; ICR 0081 and 0085 amended). A fixed `shard_threads`, `adaptive_shard_threads(false)` and application-owned mode keep fixed threads.
- **History:** opt-in at PR 2 (#1006); on by default from #1082.

<a id="d290"></a>
## D290 — Snapshot and transaction point gets go through the writer's row cache, gets fill on a second miss, and a commit moves a cached row forward (coordinator, 2026-10-27; reviewed by simp724, #708 c6455806598; cache, shm, engine, pigeonhole, #708, ICR 0082; amends D201)

**Why:** transfer's two transaction reads per attempt cost ~8–9 µs, ~7 of them the memtable and SST lookups (#708 c6452124966). D201 made transactions bypass the row cache. And serving them alone would hit almost never: every account a transfer reads it also writes, so the row's watermark has moved past any cached entry by the next read. Design and correctness argument: #708 c6455731499. Review and conditions: c6455806598.

**(A) Serve.** Point gets at a snapshot's seqno `S` (`Inner::get`, so `Txn::get` too) consult the writer's cache under D201's hit rule, as latest gets do at theirs. The rule never needed `S` to be the latest point:
- Every write at or below a visible `S` was applied, and raised the slot, before `S` became visible.
- So `entry.epoch == slot_now <= S` means no write to the row lies in `(epoch, S]`.
- A later write makes `slot_now > S`, so the get misses.

The transaction's read set records keys only (D275), before the read, so a hit is validated as a miss is. Reader processes are unchanged (D281 already serves their snapshots).

**(B) Fill.** A get that misses on a row that missed before (D201's ghost tag) reads the family row whole at its read point, answers from it and stores it, under D201's fill rules: the cap, and the marker for oversize rows. Families with a merge operator (counters among them) are served but never filled by a get. Every increment leaves the cached row behind, so a fill there would be a family-row read per get after each write.

**(C) Write-through.** The shard that applies a commit at `c` moves a cached family row from the slot's previous value `p` to `c`, with the commit's puts overlaid. It does so only when all of these hold:
- **Timing:** after `apply` returns Ok, in `Shard::follow_commit`, before the commit's count-down and view publish. So it never runs on a half-applied commit (a failed apply poisons the shard), and a reader at `S >= c` sees it only once `c` is visible. Doing it at settle instead would let later commits move the slot first.
- **`p`:** taken from the commit's first `fetch_max` on the row (`RowEpochTable::note_write_prev`, ICR 0082). A later write of the same commit to the row (A, B, A) returns `c` itself and is ignored.
- **The cached row:** it is cached at exactly `p`. Then no write lies in `(p, c)`: one applied there would have moved the slot, and one with a lower seqno applying later is the next rule.
- **A lower seqno applying late** is reachable (`engine/tests/it/row_cache_write_through.rs`: a cross-shard share decided at `d`, held behind its Sync DECISION, and a Buffered single to the row reserved at `e > d` that applies first). When `fetch_max` returns above `c`, a commit with a higher seqno already wrote the row, and its write-through lacks this write. The shard drops the row's cached families, applied or not, before this commit's seqno can be visible. The cases are D286's parked decisions, held cross-shard shares (applied at their `apply_seqno`, D263) and D273's explicit timestamps.
- **What the commit wrote:** only plain puts to the family, no separated values. Every put must be above the **delete ceiling**: the newest timestamp of any delete the file may hold, taken from the SSTs at open and raised by every delete applied since, replay included. A delete hides a put by timestamp whatever their seqnos (a cell delete exactly at its timestamp, a column or family delete at or below), and the cached row doesn't record the deletes behind it.
- **The overlay:** a put replaces the cached cell of its qualifier unless the cached version is newer (on a timestamp tie the commit wins, with the higher seqno). The row's expiry is recomputed. The row must already hold the qualifier, must not be a marker, and must stay within `row_cache_max_row`. Otherwise the entry is left stale at `p`, where it misses (as after any write without the write-through).
- **Other families of the row** stay at `p` and miss: the slot is per row, the entries per family. D290 accepts the miss.
- **Bulk commits:** a commit writing more than 16 rows, or more than 64 cells, moves none. Its rows miss. The cap bounds the shard thread's per-commit scan.
- **The delete ceiling in practice:** replay must keep raising it (`apply` raises it for every delete, replay included), since a delete recovered from the WAL is in no SST yet. A single far-future explicit-timestamp delete turns the write-through off for the rest of the open: correct, just conservative.

**The get-fill safeguard.** A get doesn't fill a row whose cached copy went stale without being read since it was stored or moved forward (`RowCache::stale_unused`, a per-entry flag; the queue's hit count, which eviction passes age to 0 for hot rows too, refused their refills and cut transfer's hit rate from 0.69 to 0.31): such a row is written between its reads by commits the write-through can't follow, and refilling it would read the whole family row on every get for nothing. With the write-through off, every row is such a row, and transfer lost much of its throughput in the cause-split A/B (#1011; the clean figure, at a fixed placement, is pending). The skip is one-shot: it drops the stale copy, so the next miss fills under D201's ghost rule, and such a row fills at most every other get (simp724's review: a copy refilled and then written before any hit would otherwise refuse every later fill, and a fill is not a read). Rows with no cached copy fill under the ghost rule as before.

**What (C) relies on:**
- **One applier per row.** A row's writes apply on the shard owning its tablet, one at a time. A tablet changes owner only once no share touching it is in flight (`shares_touch_moving`, `progress_op`), and `apply` skips rows it doesn't own. `follow_commit` debug-asserts the route.
- **Recovery:** if a future in-process recovery (#620) ever replays into a live `Shared`, it must clear the row cache first. Today the cache starts empty at every open.

**Cost:**
- **Cache off:** nothing changes on the commit path (`note_write` as before).
- **Cache on:** the commit path pays `note_write_prev` plus a push per row first written. A row the cache holds also pays the cache shard's lock, and an in-place overlay when no reader holds the entry (a copy otherwise). This is turn time on the shard thread, so the box A/B reports the write-through count (`RowCacheStats::write_throughs`).
- **CI:** the instruction shapes pin the cache off (D216), so their ceilings are unaffected.

**Measurement:** a box A/B against main on transfer (Buffered and the default), ycsb-a, ycsb-f, ycsb-c, D280's counters row and the gate's row-cache step, 6 reps each. It passes if transfer improves beyond noise and no row regresses beyond noise in throughput or p99.

**Amended 2026-10-29 (owner decision, after the get-fill A/B on #1059): point gets do not fill by default.** `EngineOptions::row_cache_get_fill` (`Options::row_cache_get_fill`, an unstable hook) is off by default; (B) applies only with it on. Gets are still served from cached rows (A), row reads still fill (D201), and the write-through (C) still moves cached rows forward. The box A/B (main 1233616f, ×3 interleaved, io_uring) found fill-off equal or better on p99 on every row and on throughput everywhere but transfer: transfer +4% throughput with fills, but p99 224 vs 181 µs and p999 2.41 vs 1.67 ms; ycsb-f +3.6% throughput and p99 121 vs 129 µs without; sparse-wide's get p99 10 vs 18 µs (1 client) and 30 vs 79 µs (16). ycsb-b and ycsb-c were level. Table: #1059.

<a id="d291"></a>
## D291 — A counter get that folds many operands keeps its result as a base in the active memtable (ctr274, 2026-10-27; compaction, engine, pigeonhole, #713, D280; refines D186, D287)
**Why.** After D287 a hot counter's read still folded every operand in the active memtable, about 26 ns each. On the AX102 the counter-read p99 was 4.0–4.5 ms against RocksDB's 1.5–1.8 ms (#992's A/B). Locally a read over 1 ms folded 2^15–2^18 memtable operands, and only about 1.5 SST entries (#713 comment 6456964876). Cheaper steps can't bound a fold that grows with skew and memtable size, so the fold itself has to be bounded.

**(a) A counter group read for its newest version ends at its base** (`CellResolver::group`).
- **The condition:** `versions == 1` and no time range (point gets, newest-version row reads and scans).
- **Why it's safe:** below the base are only older operands, which the base already holds, and older deletes, which in a counter family hide only entries older than themselves (`cover_seqno`, D186).
- **What it skips:** the resolver seeks past the column. The walk it skips had only one effect, `col_cover` for older timestamp groups, which such a read never returns.
- **Kept:** multi-version and time-range reads still walk the whole group.

**(b) The checkpoint.**
- **When:** a writer-process point get of a counter family, sync or in a transaction, folds at least `EngineOptions::counter_checkpoint_steps` entries (default 128; 0 turns it off; `Options::counter_checkpoint_steps`, doc-hidden).
- **What the get does:** it sends the row's shard `ShardMsg::CounterCheckpoint`, holding its result and the seqno `s_top` of the newest entry its fold read (`CellResolver::counter_fold`).
- **What the shard does:** it inserts `Put` at `(column, ts, s_top)` with that value into its active memtable.
  - It isn't logged and raises no row epoch.
  - It reserves and waits for no room and counts as no write load.
  - It's dropped unless all of these hold:
    - the shard is open, not replaying and not poisoned;
    - the row still routes to this shard and tablet;
    - the family is still the same table's counter family;
    - two arena chunks are free beyond what admitted writes reserved;
    - the slot is open and below its freeze threshold;
    - **the entry at `(column, ts, s_top)` is in the active memtable, and isn't a `Put`.**
  - Counters: `Engine::counter_checkpoints` (kept, dropped).

**Why no read can tell.**
- `v(s_top) == v(S)`. `S` was visible, so the read saw every entry of the column at or below `S` (D201's premise), and none lies in `(s_top, S]`.
- `Put` (0x01) sorts before every other kind at the same `(ts, seqno)` (FORMAT §2). A read at `T >= s_top` folds what is newer onto the base and stops (a). A read below `s_top` never sees it.
- **Deletes:** a delete at or below `s_top` is already folded into the value. One above it hides the base as it hides every older entry. This is why checkpoints are for counter families only: a standard family's cell delete hides its timestamp whatever the seqno (FORMAT §2).
- **The operator:** counter families always use the built-in `i64` add. It's associative, and its result is a valid base. Another operator would need both properties.
- **Transactions:** `Txn::get` reads the snapshot with no overlay of its own writes, so a checkpoint never holds an uncommitted operand. A read-your-writes overlay must not checkpoint.
- **D275:** at `s_top` rather than `S`, a checkpoint lies above a transaction's snapshot only when a real operand at `s_top` does, so it adds no conflict (perf287's must-fix in the review, #713 comment 6457133257).
- **The row caches** (D201, D281): no value changes at any seqno, so no epoch is raised.
- **Reader processes:** they read the base as an ordinary node of the writer's memtable. Their own gets don't checkpoint: they have no shards to send to.

**Why the guard is the entry at `s_top`.**
- **The memtable's range is unchanged:** the active memtable already holds `s_top`. So D287's disjoint ranges hold, and D227's freeze point doesn't move.
- **Rotation races drop the checkpoint:** a read whose world changed before the message arrived (the memtable rotated, flushed or moved, or the active memtable is now empty) finds its entry gone, and the checkpoint is dropped. The insert and the guard run on the shard thread, as freezes and tablet changes do.

**Flush, compaction and durability need no change.** A `Put` under operands is a base: D287's flush and D186's GC fold the operands above it onto it per stripe. Every seqno of a frozen memtable is durable before it freezes (D227), so an SST's checkpoint never holds a lost increment, and replay rebuilds a memtable's operands without it.

**Amended by #1051 (2026-10-28): one change was needed.** A combine of two operands can be split by a checkpoint outside its inputs, not only by one inside them. Example: a checkpoint `Put@5` in another source of the slot already counts `Merge@5`, while that operand and a `Merge@6` are inputs. D186's guard (`GcPolicy::other_sources`) kept two operands apart only when another source could reach `(older, newer]`, the range where a delete hides the older one alone. It combined them into `Merge@6 = +50`, and a read at 6 counted `Merge@5` a second time above the base: 60 for 50. The guard now covers `[older, newer]`, both operands included, for deletes and checkpoints alike, in compaction and in D287's flush. In the engine, a checkpoint and the operand at its seqno share a stripe, so every combine that sees both drops the operand, and no path that splits them was found. The compaction crate's contract (any other sources) was broken all the same, and `check_counter_purge` found it.

Tests:
- the seed;
- `counter_checkpoints_survive_combines_fixed_seeds`, which puts every checkpoint in another source and every other entry in the inputs, entry by entry: the old guard fails 5 of 1,600 of its cases;
- a unit test of the guard's boundaries;
- an engine test with checkpoints in every L0 file through flushes and a compaction.

The `counters` model target now checkpoints on every odd seed by default.

**The memtable.** A checkpoint is the first insert that lands inside a column's run rather than at its front. Its stale tail (D194, D277) is its successor's, a later node of the same column. That's valid for a skip that finishes the column, in the writer's process and for a reader that checks every tail.

**Where it runs.** Every point get, sync or async, goes through `get_in`, whose closure takes the resolver's fold record after the get (only counter groups set it). A fold record hands the result to a cold function that sends it through the view's sink. The sink is in the writer's `LiveViews`, reached through the view's pin, and is absent in reader processes and forked children. `get_with` itself is unchanged: a checkpoint argument there changed what the compiler inlined into every point get (+1–3% instructions, D193).

**Cost (CI x86 callgrind, D193).** The resolver reads counter groups in an instance of their own (`group::<true>`). `locate_key`, `common_prefix_len` and `split_suffix` are always inlined: with two instances the compiler stopped inlining them, which cost hot-row reads about 14 instructions a cell. A counter group records its fold only when it reaches `COUNTER_FOLD_MIN`, the shortest `counter_checkpoint_steps` any open engine set, so short folds take no cold call. Net against the base: hot-row and `versions` −0.2% to −0.4%, and `counter` +0.49%, the fold accounting itself. `counter`'s threshold is 0.8% under D195.

**Not covered yet:** row reads of counters. They read through the same resolver, so (a) applies, but they don't send checkpoints. A write-side checkpoint for counters that are written heavily but rarely read is a follow-up, only if the gate's p99.9 shows it matters.

**Measured** (local, `counters --scale full --threads 16`, buffered): counter-read p99 2.5–3.9 ms → 33 µs, p99.9 4–5 ms → 116–161 µs, and throughput 150K → 210–290K ops/s. The box A/B against main follows on the PR.

**Tests:**
- **compaction:**
  - `counter_checkpoints_change_no_read`: random counter histories with checkpoints at random read points, every read the harness makes, against the model;
  - `compaction_preserves_reads_with_counter_checkpoints`: leveled, tiered, and with rows split across another source.
- **memtable:** `a_node_inserted_inside_a_columns_run_keeps_the_stale_tails_valid`, through the writer's reader and one from shared memory.
- **engine `counter_checkpoints.rs`:**
  - kept, with reads above, below and across a flush;
  - dropped when its entry left the active memtable (empty, or holding newer entries);
  - a transaction between `s_top` and the read point commits without `Conflict`.
- **pigeonhole:** `PIGEONHOLE_CHECKPOINT_STEPS=1` runs the model check with a checkpoint after nearly every counter read, under flushes, compactions, tablet changes and reopens.

<a id="d292"></a>
## D292 — A submitted read the page cache holds is copied on the submitting thread (ctr274, 2026-10-28; io, #709, #749, D280)
**Why.** Async ycsb-a at 16 in flight ran at 0.58× sync (D280's bar is 0.83×). On the AX102 the async clients spent about 11% of their CPU in the kernel's `uring_lock` (`osq_lock`, `mutex_spin_on_owner`) under `io_uring_enter`. A block miss that the page cache held was copied inside the enter, under the lock every submitter queues on (#749 comment 6460843615). On pread it took a hop to a pool thread instead. Sync clients already read inline and paid neither cost.

**What.** On Linux, `PreadFile::submit_read` and `UringFile::submit_read` first try `preadv2(RWF_NOWAIT)` on the calling thread, after their existing inline checks.
- **A full-length read** resolves the completion before `submit_read` returns (`Completion::ready`), as the inline paths already do.
- **Anything else is submitted as before:** `EAGAIN` (not all cached), a short read (partly cached, or past the end) or another error, `EINTR` included (no retry in the fast path). A short read's bytes are discarded, and the submitted read reports end of file or the error as it always has.
- **A refusal:** `EOPNOTSUPP` (overlay, virtiofs, NFS) or `EINVAL` (a kernel without the flag) sets a flag on the handle, and that handle never tries again.
- **Not tried:**
  - direct-I/O handles, which have no page cache;
  - `submit_reads_ahead`, since a scan's readahead isn't waited on and stays batched with `IOSQE_ASYNC` (ICR 0077);
  - writes;
  - `SimFile`, so seed replay is unchanged;
  - other platforms, which compile it out.
- **Length cap:** reads over 256 KiB aren't tried (`nowait::MAX_LEN`). Shard and compaction threads reach the attempt too (`sst/reader.rs` `submit_bytes`, and blob extents through the same `submit_read`), and a large extent copied inline would be a long synchronous copy inside a turn, against D289's turn budget (perf287's S2).
- **Breaker, per file:** after 64 misses in a row with no hit, the file submits its next 4096 reads without trying, then tries again (perf287's S1). This catches a file system that takes the flag but never finds anything cached (some FUSE and network mounts), so it doesn't pay a system call on every read. A file read cold at first (after a restart) trips the breaker and recovers. One that never hits tries 64 reads in every 4160. A miss rate like the cold arm's (13%) practically never makes 64 in a row.
- **Misses are timed** (perf287's S3). Under `IOCB_NOWAIT` the kernel may start readahead for a missing folio before it returns `EAGAIN`, so a miss can cost more than a failed system call. Each miss's time goes into a sum and a log2 histogram, so a kernel or device that changes this shows up as a number.
- **Switch and counters, per backend** (ICR 0083):
  - `Vfs::set_nowait_reads`, set from the doc-hidden `Options::nowait_reads`;
  - `Vfs::nowait_reads`: hits, misses, miss time and buckets, refusals and breaker trips. Hits go on per-thread stripes, so no line is shared by every reader.
  - The bench's switch is `--no-nowait-reads`. The bench prints the counters at close.

**Why it's safe.** The bytes are the ones `pread` would return. The call takes no lock of ours and writes only into the caller's buffer, and the handle keeps the descriptor open. Callers already handle a completion that's resolved on return. Its shared state is a per-handle flag that's only ever set, the per-file breaker's two counters (`FileState::{streak, skip}`, Relaxed; the skip count saturates at 0 under a `compare_exchange_weak` loop, and a lost `streak` update only delays a trip) and the per-backend hit and miss counters (Relaxed statistics). All of it is in `pigeonhole-io`, beside concurrency.md's inventory rather than in it.

**Measured** (AX102, ycsb-a, gate settings, on vs `PIGEONHOLE_NOWAIT=0` on scratch a54c60b4, `/root/scratch/ctr274/out-709b`, #749 comment 6463250275):

| Arm | Off | On |
|---|---|---|
| async16 io_uring | 798K | 1.04–1.06M |
| async16 pread | 838K | 1.01M |
| async16 io_uring, buffered | 868K | 1.15M |
| cold page cache (caches dropped every 2 s) | 523K | 768K |
| sync256 control | 1.35M | 1.34M |

- **Against sync:** async16 io_uring rises from 0.59× to 0.78× sync.
- **Read latency:** p50 175 → 100 µs, p99 1.2 ms → 350 µs.
- **The cold arm** missed on 13% of attempts and still gained 47%.
- **The sync control** never reaches the attempt.

**Not covered yet:** the rest of the gap to 0.83×. Lever 2 is next: `IOSQE_ASYNC` per op for the reads that still reach the ring, with io-wq capped.

**Tests:** io `nowait_reads.rs` (Linux, both backends):
- a cached read resolves inline with the same bytes;
- a read past the end fails as it did with the switch off, and counts a timed miss rather than a hit;
- a read the page cache dropped (`POSIX_FADV_DONTNEED`) is a timed miss;
- with the switch off, nothing is tried;
- a read over the cap is submitted, and one at the cap is tried;
- 64 misses open that file's breaker but not another's;
- a hit on a thread with its own ring operations in flight resolves inline and leaves them to complete (perf287's N4);
- a handle on a file system that refuses the flag tries once, then never again.

The ring tests that need their reads on a ring turn the switch off: `uring.rs`'s cross-ring wait, and runtime's `driver_ring.rs`.

CI's ext4 runners cover hits. The podman VM's overlay mount covers refusals.

<a id="d293"></a>
## D293 — A scan its row limit leaves short starts its readahead later (ctr274, 2026-10-28; engine, sst, #712, #974; refines D222)
**Why.** ycsb-e's scans (1–100 rows, 16 clients) were ahead of RocksDB on throughput after #975's ramp but 1.27× on p99, against the 1.2× floor. A per-phase profile of each scan (#712 c6475482356) put the largest part of the p99 band in waits on readahead still in flight: 66% at 16 clients and 38% at 4 (VM). A short scan ends within a few blocks, and the ramp starts after two of them, so the readahead has no lead: the scan reaches the block it just asked for while the fetch is still in flight, and it waits. With readahead off, the VM's p99 dropped from 1649 to 135 µs at 16 clients and from 182 to 131 µs at 4, and throughput rose 11–13%.

The root cause is the readahead path's latency, not the scan's length. A demand read costs the scanning thread one read. A block fetched ahead goes through io-wq, then the ring's reaper, then verify, decompress and cache insert on the backend's single completion thread, behind every other cursor's fetches. A scan that reaches a block still on that path waits longer than a demand read would have taken. Short scans always catch up, so they pay it on almost every fetch. A long scan that catches up with its own batch pays it too. That cost is what #974 A (admitting fetched blocks on the cursor, not the completion thread) removes. **Revisit when #974 A is decided:** if admission moves onto the cursor, this rule may be unnecessary.

**What.** A scan whose row limit leaves at most `SHORT_SCAN_ROWS` (128) rows to return starts its readahead ramp after `SHORT_SCAN_AHEAD_AFTER` (8) forward blocks per SST cursor, not two (`ReadOptions::readahead_after`, new in pigeonhole-sst).
- The check is made per tablet, when the scan opens it, from the rows the limit still allows.
- A scan with no limit, or more than 128 rows left, keeps D222's readahead and #975's ramp unchanged.
- 128 covers ycsb-e's longest scan (100 rows).
- Why 8 blocks: at the default 16 KiB blocks, 128 rows of 1 KiB fill about 8. A scan that the limit really keeps short submits nothing.
- A row limit doesn't bound the blocks a scan reads. Wide rows, rows a filter skips and runs of deleted rows can make a short scan long in blocks. Those scans get readahead back after at most 8 demand reads per SST cursor (perf287's review, #1029), where turning it off would have left every block a demand read. The bound is per cursor, so a short scan merging N level-0 files may do up to 8×N demand reads before any cursor ramps; that is fine at today's level-0 sizes (perf287).
- With the block bound in place, 128 only decides when the later start applies, so a cut-off 2× either way costs little.

**Measured** (AX102, 2026-10-29, #1029 c6487018873; 16 clients, full scale, ycsb-e ×3 interleaved, medians):
- **ycsb-e at buffered:** 178.6K → 207.4K ops/s, p99 285 → 182 µs, p99.9 467 → 251 µs.
- **ycsb-e at default:** 167.4K → 183.4K ops/s, p99 293 → 214 µs, scan p99.9 about 440 → 250 µs.
- **The wait is gone:** the readahead wait that made up the p99–99.9 band (110–153 µs) is 0.
- **Same as fully off:** this rule is within noise of reading nothing ahead for short scans, and of readahead off for every scan.
- **Default level's overall p99.9 (553 → 1237 µs):** it rises with every faster arm, fully-off ones included, because the 5% puts queue on group syncs at the higher request rate. It isn't a scan regression, and the scans' own p99.9 falls. D280 judges p99.
- **Long-scan shapes** (one run per arm): no regression. time-series-range p99 is 4145 → 2228 µs; adjacency's is 1638 → 1376 µs. Fully off was a little worse on time-series-range.
- **Long scans' wait-on-in-flight is unmeasured:** adjacency is cache-resident at full scale (no data misses), and time-series-range's filtered scans weren't timed. #974 A stays parked until a cold long-scan profile shows such a wait.

**Tests.** `scan_readahead_limit.rs` (every scan reads all its cells):
- scans limited to 1, 50 and 128 narrow rows submit no readahead;
- a 1000-row scan and an unlimited scan still read ahead;
- a `limit 1` scan of one row of about 50 blocks reads ahead once past the bound;
- so does a `limit 1` scan across 2800 deleted rows (tombstones in a newer SST).

Mutations: never reading ahead when short fails the last two; dropping the rule fails the first.

#974 A stays parked. The same box slot's long-scan wait-on-in-flight decides it.

<a id="d294"></a>
## D294 — Min, Max and HyperLogLog aggregate families behind the first `incompat` feature bit (perf2, 2026-10-30; owner accepted the design note and revision 1, #487 c6528386385, c6528480655; reviewed by perf287, c6528433979; format, pager, compaction, engine, pigeonhole, cli, #487, #488, ICR 0094; extends D179)
**Why.** D179 modelled counter families on Bigtable's aggregate families and shipped Sum only. The owner's 2026-10-10 decision on #487 adds Bigtable's other `i64` aggregations, Min, Max and HyperLogLog, fixed per family at creation. Their family kinds are the first post-1.0 format change, so they take the first real feature bit (D269, #496).

**What (PR 1: Min and Max).**
- **Kinds.** `FamilyKind` gains Min (2) and Max (3). Every kind but Standard is an aggregate family (`FamilyKind::is_aggregate`), and every Counter-only path (read, flush, compaction, checkpoint and write checks) now applies to all of them.
  - Each kind fixes its built-in operator: `pigeonhole.i64_add`, `pigeonhole.i64_min`, `pigeonhole.i64_max`. The catalog binds the operator from the kind, never from the registry.
  - Inputs are blind `Merge` operands holding an `i64` (9 bytes), combined within one `(column, timestamp)` bucket as D179 combines a counter's.
- **Semantics** (D179, D186, D187, D291 unchanged).
  - A missing bucket is absent, never 0.
  - `put_i64` sets the bucket; later inputs combine with it.
  - In-commit writes of a cell combine in order with the family's operator.
  - A delete hides what earlier commits wrote, so the next input starts the bucket again.
  - D291 checkpoints apply unchanged: min and max are associative, and their result is a valid base. They are also idempotent, so the #1051 guard can't change their results; they keep it anyway, on one code path.
- **Feature bit.** `incompat` bit 0 (`INCOMPAT_AGGREGATES`) covers kinds 2 and 3, through `FamilyKind::required_incompat`. Kinds that ship together share a bit; a later kind takes the next free bit.
  - **Setting it.** The manifest writer sets the bit in both superblock pages with `Pager::set_features`, restored from #1084 under ICR 0089's four constraints. It does so under its exclusion, once the batch's requests are validated and applied, and before the commit that writes the first such family.
  - **Refused calls** never flag the file (perf287's S1).
  - **It blocks, once in the file's life.** The two commits are synchronous (a sync, a superblock write and a sync each). When a background commit's pump drains the creation (it found the exclusion held), they run on that shard thread's turn, against D30's rule for the foreground loop. That cost is accepted for a one-time step (perf287's S2 on #1194).
  - **The operators belong to their kinds:** a standard family naming `pigeonhole.i64_min` or `i64_max` is refused at creation (it would need no bit, so 1.0.x would open the file and fail its reads; perf287's S1 on #1194). `pigeonhole.i64_add` keeps its 0.1.0 meaning (D41).
  - **The bit is sticky:** nothing clears it, so FORMAT §8.2 now says a build "may" clear a bit.
- **What older and newer files do.**
  - **1.0.x and any build that doesn't know the bit** refuse the file at the superblock (`UnsupportedFeature`), before any `PutFamily` is decoded. A reader process is refused at its next reload.
  - **A known kind whose bit the superblock lacks** is `Corruption` at catalog load.
  - **An unknown kind byte** is `UnsupportedFeature`, as ICR 0058 made it. FORMAT.md's `Corrupt` was stale.
- **API** (ICR 0094).
  - `pigeonhole::Aggregation` is a `#[non_exhaustive]` enum, so #488's kinds arrive as minor releases; a variant with parameters carries a params struct.
  - Families: `Family::aggregate`; `Family::counter()` is `aggregate(Sum)`.
  - Writes: `aggregate` and `aggregate_at` on `RowMutation`, `WriteBatch` and `Transaction`, refused outside aggregate families (perf287's S3 on #1194). `incr` and `incr_at` are refused in min and max families.
  - Info: `FamilyInfo::aggregation`, with `counter` still meaning Sum.
  - phdb: schema JSON `"aggregation"`, the shell's `:min`/`:max` and `aggregate`, and an `info` column.

**What (PR 2: HyperLogLog).**
- **Kind and bit:** kind 4 (`FamilyKind::Hll`), under bit 0, since it ships in the release that ships Min and Max. Operator `pigeonhole.hll` (`HllUnion`); public `Aggregation::Hll` and `CellRef::hll_estimate`/`Cell::hll_estimate` (ICR 0094).
- **The sketch** (`pigeonhole_format::hll`, FORMAT §3.1):
  - precision 12 (4096 registers, about 1.6%);
  - xxh3-64 over the element's 8 LE bytes, untagged, so a later bytes input hashes a type byte first;
  - a canonical encoding, sparse with at most 767 registers set, else dense with 6-bit packed registers, 3076 bytes at most.
- **Merge:** in place (perf287's S2). A dense accumulator takes the larger ranks straight into its packed bytes, and a sparse one merges its entry list from the end. It reserves the dense length once and converts through a stack copy, so folding into a dense sketch allocates nothing and a sparse fold allocates once at most (allocation-counting tests).
- **Estimate:** Ertl's improved estimator, with α∞ pinned as a bit pattern and only `+ × ÷`, halving and `√` (perf287's S3). Estimates are pinned in tests.
- **Writes:**
  - an input is an `i64` element, which the engine turns into its one-register sketch when it prepares the commit, before the WAL; same-cell inputs of a commit merge;
  - `incr` and `put_i64` are refused;
  - a `put` must carry a well-formed sketch, so `phdb load` writes a dumped one back;
  - a standard family can't name `pigeonhole.hll`;
  - an HLL family's `blob_threshold` must reach 3076, so sketches are never separated.
- **D291's threshold stays 128 for every kind, HLL included** (owner, 2026-10-30: an HLL p99 under 50 µs is acceptable, since users expect it a little slower than plain gets; no per-kind threshold). Hot-cell bench: #487 PR 2, `examples/hotagg.rs`. At 128 an HLL read's p99 was 43 µs, against 24 µs at 32 and 307 µs at 512. Each HLL checkpoint adds about 3 KiB to the memtable: about 105 B per write at 128 against 168 at 32, and Sum's 63–84.

**Tests.**
- `aggregates.rs` (engine):
  - folds, puts, deletes and buckets; in-commit order; checkpoints at every fold; refused values and operators;
  - the bit set in both pages by the first such family and kept after its drop;
  - refused creations leaving both pages at 0;
  - a family without its bit read as corruption;
  - an unknown bit refused before decoding;
  - HLL (PR 2): folds against the sim's independent encoder (sparse, dense, buckets, deletes, a sketch put, inputs combined in a commit), checkpoints at every fold, and the write, operator and blob-threshold refusals.
- **`tests/hll.rs` (format):** the encoding against a plain-register reference across the 767/768 boundary; merges commutative, associative, idempotent and in place behind a tag byte; the estimate within 3σ from 1 to 10⁶ elements, and pinned on four sketches; malformed sketches refused; the allocation guards.
- **Model checks:** the `counters` targets of the engine and `pigeonhole` model checks add the `min`, `max_ttl`, `hll` and `hll_ttl` families, which the model folds with `ModelAggregation`. Its HLL resolves to `hll_sketch`, an encoder written apart from the format crate's. So the five standard sweeps cover them, checkpoints on odd seeds included. Mutations: encoding the wrong element in the engine fails 30 of the 33 engine `counters` tests; keeping the smaller rank in the sparse merge fails the format tests.
- **API and phdb:** `pigeonhole` API and phdb shell tests.
- **Corpus:** a corpus entry `aggregates` (crashed, so its tail replays, with min, max and HLL families, sparse and dense sketches) carries `refused-by-1.0.0.txt`. The Compatibility workflow fails if the published 1.0.0 opens it or refuses it for other bits.

<a id="d295"></a>
## D295 — Two version lines: the internal crates share one, apart from the public crates (owner decision, 2026-10-30; workspace, release tooling, CI; #487, #1194; applies D282)
**Why.** #1194 (D294) added `Min` and `Max` to `pigeonhole_format::FamilyKind`, an exhaustive public enum, so `cargo semver-checks` requires a new major of `pigeonhole-format`. D282 already lets internal crates change incompatibly, "taking a new major version of their own while `pigeonhole` stays 1.x". The tooling couldn't express that, though: every crate took the one workspace version, so a breaking change to an internal crate would have forced `pigeonhole` 2.0, or failed CI.

**Decided.**
- **The internal line.** The 12 internal crates (`format`, `io`, `sim`, `pager`, `wal`, `memtable`, `cache`, `runtime`, `shm`, `sst`, `compaction`, `engine`) share one version, set in each crate's `Cargo.toml`.
  - An incompatible change to any of them takes the whole line's next major. One number keeps the exact pins simple and makes "which internal crates go with this `pigeonhole`" obvious.
  - It moves to **2.0.0** now, for `FamilyKind`.
- **The public line.** `pigeonhole`, `pigeonhole-arrow` and `pigeonhole-cli`, and the unpublished `pigeonhole-capi` and `pigeonhole-bench`, keep `[workspace.package] version`, under semver (D282). They stay 1.x.
- **Pins.** `[workspace.dependencies]` pins each internal crate at `=<internal line>`, and each public crate at the public line.
  - `scripts/versions.py check` (CI) fails if either line or any pin is out of step.
  - `versions.py list` gives each published crate's version, which `.coord/publish.sh` publishes; it then checks all 15 are on crates.io at their versions.
  - `versions.py release-check <previous tag>`, which `publish.sh` runs first, fails if a line's crates changed since that release (`src/`, a `build.rs`, a manifest, or the workspace's shared settings) while the line's version didn't move. Publishing would otherwise skip them, since they're already on crates.io at that version, and ship stale code (perf287's S2 on #1196).
- **Releases.** Tags, `CHANGELOG.md` and the release corpus follow `pigeonhole`'s version. The bump PR bumps the public line every release, and the internal line only if an internal crate changed (CONTRIBUTING.md, Releases). The next release would be, for example, `pigeonhole` 1.1.0 with the internals at 2.0.0.
- **Internal enums stay exhaustive** (owner, 2026-10-30, on perf287's S1 on #1196). A new variant of an internal public enum (`FamilyKind`, `ValueTag`, `ValueRef`, `Compression`, `BlockKind`, the key `Kind` and the rest) takes the internal line's next major, and that's expected.
  - **Cost:** a major on the internal line costs nothing under exact pins: one number in the bump PR.
  - **What it keeps:** the workspace's matches on those enums stay exhaustive. When a feature adds a variant (#487's HLL, a vector value tag), the compiler lists every site that must handle it, rather than routing it silently into a wildcard arm. For format kinds behind feature bits, that turns a possible data bug into a compile error.
  - `#[non_exhaustive]` stays where it already was: `Edit`, `RecordType`, `WalRecord` and the error enums.

**CI.** The semver step still checks every published crate against crates.io:
- the internal crates at 2.0.0 pass against 1.0.0, since a major allows breaking changes;
- a breaking change to a public crate still fails (a scratch control removing a public `pigeonhole` item fails `cargo semver-checks -p pigeonhole`; #1196).

<a id="d296"></a>
## D296 — Bounded-result reads: a visitor and a reducer pushed into the read, stopped per group, merged to the sequential result (cli692, 2026-10-31; owner accepted revision 1.2, #490 c6537191252, c6537521450, c6537538630, c6537576507; reviewed by perf287 and ctr274; engine, format, #490 A and C, #489; PRs #1209, #1229, #1222)
**Why.** A read that wants a small result out of many cells (the k nearest vectors, the first n cells, one per key, a traversal hop's new nodes) materialised every row and threw almost all of it away. The engine can run the selection on resolved cells in place and keep only what the result needs.

**Decided.**
- **`Engine::reduce(snapshot, table, &ReduceSpec, visitor_factory, reducer_factory) -> Reduced { items, stats }`**, engine-internal in 1.1 (closures don't fit the C ABI; the public consumers are `nearest_*` and D304's traversal).
  - **Input** (`ReadInput`): sorted, disjoint row ranges (`InvalidArgument` otherwise), or (PR 2, #1229) a D299 `KeySet`, read per tablet with its own forward `KeyCursor`.
  - **`CellVisitor::visit(row, family, qualifier, ts, value) -> Visit`**: `Skip`, `Emit(item)`, `EmitAndNextRow(item)`, `NextRow` (the rest of the row is skipped by a seek, never decoded) or `Stop`. It sees resolved cells only: deletes, TTL, merges and the read's selection and value predicate are applied first.
  - **`Reducer::{push(CellRef, item) -> ControlFlow, merge, finish}`**. `merge` is associative and commutative; `Break` from `push` ends that group. Built in: `TopK<S: Ord>` (ties by cell order), `Limit(n)` (the first n cells in scan order) and `Dedupe` (the first cell per item key, with an optional exclude set).
  - **Cell order** is the scan's: (row, family rank in the read's family order, qualifier, newest version first), via `CellRef`/`CellKey`. Every tie-break uses it, so results are deterministic.
- **Groups stop only on their own account (rev 1.2).** Work is cut into tablet groups (a range's share of a tablet, or a tablet's run of keys). Each has its own visitor and reducer and stops on its visitor's `Stop` or its reducer's `Break`, never because of another group. Groups are disjoint key ranges in key order, so the merged result is exactly the sequential one for `Limit`, `TopK` and `Dedupe` (and D304's `DedupeLimit`, §2.3 of its note). The shared flag only aborts: an error in any group ends the call with that error, and no partial result is returned. Rev 1.1's shared cut key, which would trim a fanned-out `Limit`'s per-group reads, is a later optimisation.
- **Fan-out** is caller-owned scoped threads (`parallelism`, default 1), only past a work floor (`parallel_floor`, 20,000 estimated entries per thread by default; for a `Keys` input it counts keys), and never on a thread that drives a shard (D88).
- **`reduce_into`** (PR 2) hands back the merged reducer unfinished, for a caller that takes the result in another form (D304's `DedupeLimit::into_nodes`).
- **Versions:** `reduce` takes the read's `ReadSpec` as given; `nearest` forces one version per cell.
- **KNN (PR 3, #490 C):** `pigeonhole_format::distance`'s safe 16-lane kernels (`f32` L2, dot with norm, cosine from parts; exact `i8` L2 and dot; Hamming), with a fixed pairwise summation order and no FMA, so a kernel gives the same bits on every run and fan-out. `KnnVisitor` scores each cell against the query; `TopK<Score>` (`f32::total_cmp`) keeps the k nearest; malformed values and NaN distances are skipped and counted (`KnnSkips`). Until D303's typed vectors, a vector is a `Bytes` value of little-endian `f32`s (engine-level only).
- **PR 4:** the public `nearest_f32`, `nearest_i8` and `nearest_bits` on scans and `KeysRead`, typed by D303's vector families: a `Nearest` builder (`parallel(n)`, `run()`) returning `Neighbour { row, qualifier, distance: f64, ts }` in (distance, row, qualifier) order. An explicit `parallel(n)` on a key set fans out over its groups (#490 D's seam, c6548060686). `KnnVisitor::typed` scores with D303's `Params::distance`, so a ranking equals `VectorSpec::distance_*` to the bit; `Score` holds an `f64`. `run_async` follows in its own PR.

**Checks.**
- `it/reduce.rs`: `TopK`, `Limit` and `Dedupe` against brute force over a scan of the same snapshot (SSTs and memtables, overwrites, deletes, a counter family's merges, value predicates); `NextRow` visits only each row's first cell; `Stop`; refused ranges; fan-out equal to sequential with threads asserted. For `Keys` (PR 2): equal to one-row scans of each key and to `multi_get`, fan-out over three tablets equal to sequential, `NextRow` and per-group `Stop`.
- `it/knn.rs` (PR 3): exact KNN equal to a brute-force scan scored by the same kernels for every metric and k, sequential and fanned out, and filtered KNN.
- `format::distance`: the kernels against an `f64` reference for lengths around the lane width, bit-identical on repeat; the integer kernels exact, with no overflow at 4,096 dimensions.
- PR 1's acceptance included the x86 per-function callgrind A/B with `ScanCursor` untouched (R3: new paths are siblings of the scan and read loops).

<a id="d297"></a>
## D297 — Wide rows read cell by cell or in pages, resumed by position (perf287, 2026-10-31; owner accepted revision 2, #489 c6537678922, c6537699771, c6537762158; reviewed by ctr274 and cli692; pigeonhole, engine, #489 item 1, ICR 0095)
**Why.** A whole-row read builds every cell into one buffer, so a graph hub costs memory in proportion to its edges: a 2M-edge row allocated 824 MB in #489's baseline (AX102). Paging inside a row already worked through the index, but only by hand (`qualifier_range` plus `column_limit`, a fresh read per page).

**Decided.**
- **`RowRead::cells()`** walks one row's cells with a lending cursor (`RowCells::next`): each cell is borrowed until the next call, a small value copied into one reused cell and a large one pinned. No allocation per cell.
- **`RowRead::pages(n)`** lends pages of whole columns, at most `n` cells unless one column's versions alone exceed it, from one walk and one reused buffer.
- **`RowRead::resume_after(&RowPosition)`** resumes after a column: families the read selects before the position's are skipped, the position's family resumes past its column, later families start at the selection's bound. A position whose family the read does not select, or from another table, is `InvalidArgument`. Without an explicit snapshot, a chain of calls is not one consistent read.
- **`RowPosition`** wraps the engine's `ColumnPosition` (table, family, qualifier); its byte form is version 1, the ids as `u32` LE, the qualifier varint-prefixed (≤ 64 KiB). It names no row.
- **`Scan::cells()`** walks a scan cell by cell.
- **The column limit** counts columns per family, over one walk, afresh in each call.
- **No new engine read path:** the walks drive `ScanCursor`'s borrowed cell step. `read()`, scans and gets are unchanged, and the row cache is not consulted.
- **Async (PR 2):** a lending `poll_next` and `next_async`, owned streams behind the `async` feature, and an engine `poll_next_cell` sibling with fetch-ahead inside a row, so a cold hub walk reads with about 0 `async_sync_reads`.

**Measured (AX102, a 2M-edge hub, warm):** `cells()` 71.6 ns/edge and 4.8 KB allocated for the walk (`read()`: 122 ns/edge, 738 MB); RocksDB's prefix iterator 71.0 ns/edge. `pages(1000)` 104 µs a page, over D297's 95 µs target; the page fill's cell copies are a follow-up with the callgrind shapes.

<a id="d298"></a>
## D298 — More aggregate families for 1.1.0, and the `kind_params` field (perf2, 2026-10-31; owner accepted the design note and revision 1, #488 c6537729376, c6537767020, with every §9 recommendation and the §6 verdicts; reviewed by perf287, c6537749932; format, compaction, engine, pigeonhole, cli, sim, #488, #489, #490, ICR 0096; extends D294; amends D73 and D186 for aggregate families in PR 5a)
**Why.** The owner's minimum set for #488, on D294's machinery: bitwise OR, AND and XOR; `f64` min and max; an exact `f64` sum; mean and variance; fixed-bucket histograms; bloom union. Also log-linear quantiles, and #489's roaring `u32` set. Kinds with parameters need a field on `PutFamily`; cli692's #490 vector kind needs one too, so the two share it.

**Decided (the design note, with revision 1).**
- **Kinds** (`FamilyKind` 5 to 15): BitOr, BitAnd, BitXor (5–7), MinF64, MaxF64 (8–9), SumF64 (10), MeanVar (11), Histogram (12), Quantiles (13), Bloom (14), Set (15). Each fixes its built-in operator, as D294's do.
  - Values reuse the `I64`, `F64` and `Bytes` tags: no new tag, key kind or block kind.
  - Every kind follows D294: an absent bucket is the identity; a put sets a bucket; in-commit writes combine in order; deletes (D186, D187) and checkpoints (D291) apply unchanged.
- **Feature bit:** all of them, and `kind_params`, share `incompat` bit 0 with D294, since everything ships in 1.1.0 (owner, 2026-10-31). A kind that misses 1.1.0 takes a new bit from the owner.
- **`kind_params`** (FORMAT §9.2.1, agreed with cli692): a canonical list of `(tag u8, len varint, bytes)` entries, appended to `PutFamily` only when the kind has parameters.
  - Tags 1–127 are must-understand (an unknown one is `UnsupportedFeature`), 128–255 are skippable, and 0 is never written.
  - A kind fixes its tags when it lands; a later must-understand tag on an existing kind takes a new bit.
- **Exact sums:** SumF64 is a 2176-bit two's-complement accumulator, so the sum is deterministic under any grouping, with one rounding at read. MeanVar adds a 4288-bit Σx² accumulator of exact integer squares (revision 1's S1), with the trim rule of S2.
- **Quantiles** collapse below the threshold `t = max_index − max_buckets + 1` into bucket `t` (S3), so collapsing is associative.
- **Separation keys on its own predicate** (owner, 2026-10-31, after perf287's note on #490 B, c6542686802; named with cli692 on #490). Two questions stay apart, so PR 5 doesn't inherit a "never separate" it mustn't have:
  - **`FamilyKind::values_stay_inline()`** (the owner's "`values_never_separate()`") decides whether a family's values may go to blob files at commit, flush or compaction. It's true for the bounded aggregate states and #490's typed vectors.
  - **The read path's blob attach** keys separately, on whether the family's operator can fold a blob pointer.
  - **Today** the two coincide for every aggregate kind: no built-in operator reads a separated base, so Bloom stays inline in PR 4.
  - **PR 5 parts them:** §4.1 lets the Bloom and Set operators fold a separated base, so it takes `Bloom` out of `values_stay_inline()`, never puts `Set` in it, and attaches the blob hook for both.
  - The predicate is an explicit list, not "every aggregate kind", whoever (#488 or #490 B) lands it first.
- **Engine (PR 5):** built-in operators fold onto blob-separated bases. Compaction folds an aggregate bucket's operands into a same-stripe base under the widened guard `[P.seqno, newest.seqno]`, never across an in-run delete (S4; D73's restriction stays for standard families). D291 checkpoints are capped at 4 KiB.
- **Not taken** (§6): KLL and t-digest (randomised or merge-order-sensitive), Space-Saving top-K, decayed counters as a kind. Count-Min, Theta sketches, a bounded recent list, `u64`/bytes sets and per-column types go to a tracking issue (PR 6).
- **PRs:** 1 `kind_params` and the scalar kinds; 2 exact sum and MeanVar; 3 histogram and quantiles; 4 bloom and `aggregate_bytes`; 5 separated bases, the compaction fold, the checkpoint cap and Set; 6 docs and the tracking issue. perf287 reviews each, and each runs the five sweeps.

**What (PR 1: `kind_params`, bitwise and `f64` min/max).**
- **`kind_params`:** `FamilyOptions::kind_params` (empty for "absent") and `pigeonhole_format::kind_params`.
  - Decode checks the list is canonical (`Corrupt` otherwise). A present field of length 0 is no parameters, the slot a later appended field needs, which a writer emits only then (perf287's S1 on #1213).
  - The catalog refuses a must-understand tag the kind doesn't define with `UnsupportedFeature`, and ignores skippable ones.
  - A writer refuses any tag its kind doesn't define (`InvalidArgument`); no kind defines one yet. A family without parameters encodes exactly as before.
- **Bitwise kinds:** operators `pigeonhole.u64_or`, `u64_and` and `u64_xor` (`Bitwise`), over the `I64` tag's bits.
  - Inputs come from `aggregate_u64` and puts from `put_u64` (or `aggregate`/`put_i64` with the same bits), read with `as_u64`.
  - XOR isn't idempotent, so the #1051 guard matters for it as it does for Sum. Every kind keeps the guard.
- **`f64` kinds:** operators `pigeonhole.f64_min` and `f64_max` (`F64Extreme`), ordered by `f64::total_cmp`, so `-0.0 < +0.0` and the result is deterministic.
  - Inputs come from `aggregate_f64`, puts from `put_f64`, and reads from `as_f64`.
  - NaN is refused at write, so none is ever stored; ±∞ are allowed. An operator meeting a NaN or another tag fails with `MergeError`.
- **In-commit combine** (`prepare_counter_writes`) now goes through the family's bound operator for every kind but HLL's element step, instead of a per-kind `i64` match.
- **The operators belong to their kinds:** a standard family naming any built-in operator but `pigeonhole.i64_add` (D41) is refused at creation (`builtin_kind`), extending perf287's S1 on #1194.
- **Typed inputs are checked at the builder** (perf287's N2 on #1213), with one catalog lookup, and a mismatch is refused with a message naming the method that writes that kind's inputs:
  - `incr` outside a counter;
  - `aggregate` in an `f64` family;
  - `aggregate_u64` outside a bitwise family (a counter would otherwise have added its bits);
  - `aggregate_f64` outside an `f64` family.
- **API** (ICR 0096): `Aggregation`'s five variants, minus `Copy`; `aggregate_u64`, `aggregate_f64`, `put_u64` and their `_at` forms on `RowMutation`, `WriteBatch` and `Transaction`; `as_u64`/`as_f64` on `CellRef` and `Cell`. In phdb: the schema names, the shell's `create` suffixes, and `aggregate` parsing by kind.

**Tests (PR 1).**
- **Format:** `kind_params` canonical-form tests; kinds 5–9 and `kind_params` round-trip through `PutFamily`; non-canonical lists are `Corrupt`; unknown kinds now start at 10.
- **Compaction:** doctests for both operator types (XOR's `finish` onto a base, signed zeros, NaN refused).
- **Engine (`it/scalar_aggregates.rs`):**
  - inputs fold through flushes, compactions, and checkpoints at every fold;
  - puts as bases, in one commit and across a flush;
  - NaN and wrong-tag refusals;
  - operators bound to their kinds;
  - `kind_params` tags refused at creation;
  - the shared bit set in both pages.
- **Engine catalog:** an unknown must-understand tag is `UnsupportedFeature` and a skippable one is accepted; `builtin_kind` (a direct match) inverts `aggregate_operator`.
- **Format, S1:** a length-0 `kind_params`, with and without bytes after it, decodes as no parameters.
- **Model checks:** `ModelAggregation` gains the five kinds, folding `f64`s by their bits with `total_cmp`. The workload writes one-bit OR words, one-clear AND words, random XOR words, and finite `f64`s, signed zeros and infinities.
  - **New `scalar_counters` targets** (engine and `pigeonhole`) rerun the model checks with all five kinds (`bor`, `band`, `bxor_ttl`, `fmin`, `fmax_ttl`) beside `f`, `counter` and `sum`. The `counters` targets keep main's eight families.
  - **Why not `counters`:** a one-shard run with tablet changes off must stay at main's 32 slots (owner, 2026-10-31; a larger harness budget would hide #1212). With 13 families on 4 tables, seed 6 gave up with `Busy`, even with standard families in their place. At 10 families (40 slots), 7 of 300 engine `counters` seeds gave up (run 41166497479), against `max_slots`' promised 64.
  - **Later:** the families join `counters` once #1212 is fixed (#1214). Until then, a change to aggregate families also sweeps engine `scalar_counters` (CONTRIBUTING.md).
  - **Done (#1214, after D302):** `counters` (engine and `pigeonhole`) holds every aggregate kind, eighteen families and 72 slots on a shard with tablet changes off, and the `scalar_counters` targets are gone. 100 seeds of each passed locally before the sweeps.
  - **Mutation:** making XOR compute OR fails 10 of the 33 engine `scalar_counters` tests.
- **API and phdb:** a `pigeonhole` API test; a phdb shell test.
- **Corpus:** the `aggregates` entry gains one family per kind (signed zeros, infinities, a put, a delete), still refused by 1.0.0.

**What (PR 2: exact `f64` sum and mean/variance).**
- **Kinds:** `SumF64` (10) and `MeanVar` (11), with operators `pigeonhole.f64_sum` and `pigeonhole.f64_mean_var` (`ExactF64`), under bit 0.
- **States** (`pigeonhole_format::exact`, FORMAT §3.2, §3.3):
  - Σx is a 2176-bit two's-complement integer in units of 2^-1074, and Σx² a 4288-bit one in units of 2^-2148 (revision 1's S1: exact integer squares, no double-double);
  - limbs are trimmed by S2's rule (zero is no limbs);
  - encoding bytes 2 and 3 keep the states apart from HLL sketches.
- **Reads round once** (to nearest, ties to even), from exact big-integer arithmetic:
  - the sum;
  - the mean `Σx/n`;
  - the population and sample variances, from `n·Σx² − (Σx)²`. The quotient keeps at least 56 bits, and a division's remainder breaks ties.
- **Values:**
  - Inputs stay `F64` operands (9 bytes in the WAL and memtable). The operator folds them into a state, and its `finish` always leaves the canonical state, even for a single operand with no base (the resolver finishes those too), so a bucket reads the same bytes however its inputs were grouped.
  - A `put_f64` is turned into the state of its one input when the commit is prepared, so every stored value is a state.
  - A put may also carry a well-formed state of the family's kind (`phdb load`).
  - Inputs and `f64` puts must be finite: NaN and ±∞ are refused.
  - A `blob_threshold` below the largest state (274 and 821 bytes) is refused, as for HLL.
- **Commit-time separation keeps aggregate families inline** (`large::separate`, #230):
  - Built-in operators never read blob pointers, and their values are bounded (an HLL sketch, at 3,076 bytes, is the largest), far below the WAL segment payload that the inline limit is in practice.
  - Only the harness's lowered limit (120 bytes) reached them. With PR 2's states it separated them, and the read then failed with `MergeFailed`. Before PR 2 the gap was latent: HLL puts in the harness are 1 to 3 elements.
- **API** (ICR 0096): `Aggregation::SumF64` and `MeanVar`; `aggregate_f64` writes their inputs; `CellRef::sum_f64` reads a sum state (the value's shape decides, as for `hll_estimate`), and `as_f64` stays tag-only (perf287 on #1220: shape decoding in `as_f64` would read a standard family's `b"\x02\x00"` as 0.0; the design note's table said `as_f64`); `CellRef::mean_var` gives `MeanVar` (`count`, `mean`, `variance`, `sample_variance`). In phdb: `sum_f64`, `mean_var`.

**Tests (PR 2).**
- **Format (`tests/exact.rs`):**
  - sums against Shewchuk's exactly rounded summation (`math.fsum`'s algorithm) over random and adversarial inputs (±max, subnormals, cancellation), with at least 200 of 400 seeds in range;
  - mean and variances of integer inputs against `f64` division of their exact ratios;
  - any grouping of merges gives the same bytes;
  - extremes, refusals and canonical form.
  - **Mutations:** truncating instead of rounding fails five tests. Ignoring a division's remainder fails `a_division_remainder_breaks_a_tie`, a crafted near-tie no random input reaches.
- **Engine (`it/exact_aggregates.rs`):**
  - folds through flushes, compactions and checkpoints at every fold, compared with the format's states;
  - puts as bases;
  - refusals;
  - the blob-threshold floor;
  - operators bound to their kinds;
  - a state kept inline under a lowered commit-time limit. Reverting that fix fails the test.
- **Model checks:**
  - `ModelAggregation::{SumF64, MeanVar}` are state kinds, with an oracle (`pigeonhole_sim::exact_state`) written apart from the format crate's: its own 32-bit limbs, trimming and decoder. A test checks that the two agree.
  - The workload writes finite inputs at cancelling magnitudes, and puts of states of a few inputs.
  - The `scalar_counters` targets trade `bor` and `fmin` for `fsum` and `fmv_ttl`, staying at 32 slots until #1219.
  - **Mutation:** a sum that drops merged operands fails 26 of the 33 engine `scalar_counters` tests.
- **API, phdb and corpus:** a `pigeonhole` API test and a phdb shell test. The `aggregates` corpus entry gains `total` (SumF64) and `spread` (MeanVar).

**What (PR 3: histograms and quantiles, the first `kind_params` tags).**
- **Kinds:** `Histogram` (12) and `Quantiles` (13), with operators `pigeonhole.f64_histogram` and `pigeonhole.f64_quantiles` (`Buckets`), under bit 0.
- **Parameters** (FORMAT §9.2.1): a histogram's bounds (tag 1, required: finite, strictly increasing, 1 to 1023, never `-0.0`); a quantile sketch's mantissa bits (tag 1, 1–12, default 7) and bucket limit per store (tag 2, 16–4096, default 2048).
  - The catalog builds each family's operator from its parameters: `builtin_operator` now takes the family's options.
  - Bad values are `InvalidArgument` at creation and `Corruption` when a manifest is read.
- **States** (`pigeonhole_format::buckets`, FORMAT §3.4, §3.5):
  - **Histogram:** the bucket count and per-bucket counts, with trailing zeros dropped. Buckets are found by binary search with `total_cmp`.
  - **Quantiles:** `p`, a zero count, and sparse positive and negative stores. An index is `bits(x) >> (52 − p)` (log-linear, no `ln`). Each store collapses at the threshold of revision 1's S3. A quantile is the exact midpoint of the bucket at rank `⌊q·(n−1)⌋`.
  - Both states carry what a read needs except a histogram's bounds, which come from the family's parameters, since a `CellRef` has no family context. So a read is `histogram_counts()` plus `HistogramParams::bounds()`, not one `histogram()` accessor.
- **Values, as PR 2:**
  - Inputs stay `F64` operands, which the operator folds into the canonical state.
  - A `put_f64` becomes the one-input state through the family's operator, which also judges a state put (the parameters must match).
  - Histograms take infinities; quantiles take finite inputs only. NaN is refused in both.
- **An aggregate family's values are never separated into blob files** (`FamilyOptions::separation_threshold`, at flush and compaction, as at commit since PR 2). A quantile sketch at the default limit can reach about 80 KiB, so a `blob_threshold` floor like HLL's would be hostile. PR 5's separated bases for Bloom and Set will refine this rule.
- **API** (ICR 0096):
  - `Aggregation::Histogram(HistogramParams)` and `Aggregation::Quantiles(QuantileParams)`. These are the first data-carrying variants, which is why PR 1 dropped `Copy`.
  - `HistogramParams::new(bounds) -> Result`, `bounds()`, `bucket_of(x)`. `QuantileParams::default().mantissa_bits(p).max_buckets(n)`.
  - `CellRef::histogram_counts`, `quantile(q)` and `quantiles_count`.
  - `FamilyInfo::aggregation` carries the parameters back.
  - phdb: `"aggregation_params"` in the schema JSON (`dump`/`load` round-trip it), and the shell's `:histogram=b0,…` and `:quantiles[=p,n]`.

**Tests (PR 3).**
- **Format:**
  - quantile merges in random groupings give the bytes of one-shot adding, through frequent collapses (S3's test);
  - quantiles within 2^-p of the exact order statistic over 30 binades;
  - histogram counts against a direct count, in any grouping;
  - malformed states and parameters.
  - **Mutation:** collapsing into the lowest kept bucket instead of `t` fails the grouping test and a unit test.
- **Engine (`it/bucket_aggregates.rs`):**
  - folds through flushes, compactions and checkpoints, compared with the format's states;
  - puts of an `f64` or the family's own state, and another family's state refused;
  - input refusals;
  - parameter checks at creation;
  - a collapsed sketch past a `blob_threshold` of 8 staying inline. Making aggregate values separate again fails the test.
- **Model checks:**
  - `ModelAggregation::{Histogram, Quantiles}` are state kinds with fixed model parameters (`MODEL_HISTOGRAM_BOUNDS`; `p = 3`, 16 buckets, so the workload's magnitudes collapse).
  - Their oracle (`pigeonhole_sim::bucket_state`) is written apart from the format crate: plain counts and `BTreeMap` stores, one collapse at the end, its own codec. A test checks that the two agree.
  - `scalar_counters` trades `sum` and `band` for `fhist` and `fq_ttl`, staying at 32 slots until #1219.
  - **Mutations:** a histogram bound check off by one, and a collapse threshold off by one, each fail 27 of 33 engine `scalar_counters` tests.
- **API, phdb and corpus:** a `pigeonhole` API test; a phdb shell test; snapshots updated for `aggregation_params`. The corpus `aggregates` entry gains `latency_h` and `latency_q`.
- **Review (perf287 on #1221):**
  - **S1:** histogram buckets compare by IEEE `<=`, not `total_cmp`, so `-0.0` shares `0.0`'s bucket, as `x >= 0.0` puts it. NaN is refused and no bound is `-0.0`, so the comparison is total and deterministic. `total_cmp` stays right for `MinF64`/`MaxF64`, which return the value.
  - **N2:** collapse folds the smallest magnitudes in both stores, so it coarsens the quantiles nearest zero.
- **A hot quantile cell (perf287's N1; `hotagg quantiles`, local, 4 cells, 40,000 inputs).** The default parameters and inputs over about 20 binades give a sketch of about 920 buckets (3.7 KB).
  - **With D291 checkpoints at 128:** reads are p50 25 µs, p99 60 µs, close to HLL's 27 µs and 54 µs.
  - **With checkpoints off:** a read refolds every pending input with a full decode and encode of the sketch, giving p50 10.4 ms and p99 26 ms.
  - **Consequence for PR 5:** its 4 KiB checkpoint cap must not come without §4.2's compaction fold, or a fold of many `F64` inputs into one decoded sketch. A larger sketch would otherwise lose its checkpoints and read in milliseconds.

**What (PR 4: bloom filters and bytes elements).**
- **Kind:** `Bloom` (14), operator `pigeonhole.bloom` (`BloomUnion`, built from the family's parameters), under bit 0.
- **Parameters** (FORMAT §9.2.1, both required): bits `m` (tag 1: a power of two, 2^6 to 2^24) and positions `k` (tag 2: 1 to 16).
- **State** (`pigeonhole_format::bloom`, FORMAT §3.6):
  - **Header:** encoding 6, `log2 m`, `k`, so a read needs no family context.
  - **Form:** sparse sorted bit indexes while `4·n < m/8`, else a dense bitmap.
  - **Positions:** Kirsch–Mitzenmacher, `(h1 + i·h2) mod m`.
  - **Merge:** OR. A lookup never gives a false negative.
  - **Cost** (perf287's review): an element's state is built from its `k` positions, never a bitmap. A fold works in place, as HLL's does: a dense accumulator takes each operand's bits (a sparse operand's bits set directly, a dense one OR'd byte-wise) with no allocation. A sparse accumulator merges with a sparse operand from the back of its own list, and turns dense once, when the union reaches `4·n ≥ m/8`. An operand is checked in full; the accumulator only by its header (and its list while sparse), with one full check per fold in `finish`. So a fold costs the size of its operands, not `m` per operand, and a 2^24-bit family's inputs never build its 2 MiB bitmap until the filter is that dense.
- **Elements, i64 or bytes:**
  - Bytes elements hash `0x01 ‖ bytes` (D294's reserved domain tag; `hll::hash_bytes`), so they never collide with an `i64` element's untagged 8 bytes. An HLL family takes bytes elements too, through the same hash.
  - Inputs become their one-element state before the WAL, an HLL sketch or bloom filter, as HLL's `i64` inputs already did. So the operators only fold states.
- **The commit-preparation gate** (a bug in PRs 2–3, fixed here):
  - **Before:** `prepare_counter_writes` ran only for fixed-timestamp writes, several aggregate writes, or HLL inputs. A lone `put_f64_at` (explicit timestamp, alone in its commit) into a SumF64, MeanVar, Histogram or Quantiles family was stored as its raw `F64` and read back as one. A lone bloom input at a bucket would have reached the WAL unconverted.
  - **Now:** the gate runs for any write that must be converted.
  - **Coverage:** the model puts states, and the earlier tests used the fixed timestamp, so neither caught it. The bloom model checks did. Regression tests for all four kinds (`it/exact_aggregates.rs`, `it/bucket_aggregates.rs`), through a flush and a reopen, fail without the fix. Unreleased, so no release was affected.
- **`FamilyKind::values_stay_inline()`** (§ "Separation keys on its own predicate"): the explicit list, Bloom included until PR 5. `separation_threshold()` and commit-time separation key on it.
  - A dense filter of 2^21 bits or more is larger than one WAL record, so a put of one whole (`phdb load`) is refused as too large until PR 5's separated bases. Inputs are small one-element filters and fold at read and compaction, so they're unaffected.
- **API** (ICR 0096):
  - `Aggregation::Bloom(BloomParams)`, with `BloomParams::new(bits, hashes) -> Result`, `bits()` and `hashes()`;
  - `aggregate_bytes` and `aggregate_bytes_at` on `RowMutation`, `WriteBatch` and `Transaction`, for HLL and bloom families only (the builder refuses others);
  - `CellRef::bloom_contains(i64)`, `bloom_contains_bytes(&[u8])` and `bloom_fill()`.
  - phdb: `"bloom"` with `{"bits", "hashes"}`; the shell's `:bloom=m,k`; `aggregate` taking a non-integer word as a bytes element in HLL and bloom families.

**Tests (PR 4).**
- **Format:**
  - no false negatives, and a false-positive rate within half of `(1 − e^(−kn/m))^k`;
  - any grouping of merges gives the same bytes, through sparse to dense, and those of an independent encoder written from FORMAT §3.6;
  - idempotence;
  - bytes and `i64` elements hash apart, and `hash_bytes` equals xxh3 over the tagged bytes on both sides of its 256-byte stack buffer, allocating only past it;
  - malformed states and parameters, including a malformed accumulator;
  - **cost:** 1,000 one-element operands fold into a 2^24-bit filter in under 256 KiB of allocation (the bitmap is 2 MiB), and folding elements and a dense operand into a dense filter allocates nothing.
- **Engine (`it/bloom_aggregates.rs`):**
  - `i64` and bytes elements fold through flushes, compactions and checkpoints, compared with the format's states;
  - a dense filter past a blob threshold of 8 stays inline;
  - HLL bytes elements;
  - puts of the family's own filter, with others refused;
  - parameter checks;
  - the operator bound to its kind;
  - the gate fix's regression tests, in `it/exact_aggregates.rs` and `it/bucket_aggregates.rs`.
- **Model checks:** `ModelAggregation::Bloom` is a state kind with fixed parameters (`m = 2^10`, `k = 3`, so filters turn dense). Its oracle (`pigeonhole_sim::bloom_state`) computes positions and encodes apart from the format crate, and a test checks that the two agree. `scalar_counters` trades `fsum` for `bloom`.
  - **Mutation:** a wrong `h2` fails 30 of the 33 engine `scalar_counters` tests.
  - **Not modeled:** the model's bloom families take `i64` elements only; bytes elements are covered by the engine, API and phdb tests. PR 5 adds bytes elements to the model.
- **API, phdb and corpus:** a `pigeonhole` API test, a phdb shell test, and the help snapshot. The corpus gains `seen_b` (`i64` and bytes elements) and bytes elements in `users`.

**What (PR 5a: separated bases, the compaction fold, the checkpoint cap).** PR 5 splits as §8 allowed: 5a is the engine, 5b the roaring `Set`.
- **Separation keys on its own predicate** (§ above), now apart:
  - `FamilyKind::values_stay_inline()` no longer lists `Bloom`. A filter's value separates like any `Bytes` value: at flush and compaction past the family's `blob_threshold`, and at commit past a WAL record. A whole dense filter of 2^21 bits or more (`phdb load`), refused in PR 4, now goes to a blob file. Operands (one-element filters) stay inline, as every operand does (D180).
  - `catalog::folds_separated_bases(kind)`, an explicit list (`Bloom`; 5b adds `Set`), decides the read path's blob attach: `ResolverBlobs::attach` loads a separated base for an application's operator or a kind on the list, and skips the others. A unit test pins that every aggregate kind whose values may separate is on it.
- **§4.1, reads:** the resolver already loads a separated base before `finish` (`load_base`). Attaching the hook for bloom families was the change. Every read path (gets, scans, multi-get, `reduce`, `keys`, checkpoint reads) goes through `attach`.
- **§4.2, the compaction fold (S4)** (`Gc::decide_counter`, compaction only; a flush's combine still folds only operands):
  - **When:** a kept base `P` directly below a run of operands of its own stripe, and `!guarded(P.seqno, newest)`: no other source reaches `[P.seqno, newest]`.
  - **In-run deletes need no check of their own:** a delete in the inputs with a seqno above `P` covering the bucket (in the group, a column delete at a newer timestamp, or a marker) makes `P` covered, so it is dropped, never kept, and nothing folds onto it. Any seqno between two of a stripe's entries is in that stripe.
  - **Result:** one `Put` at the newest operand's key (as a read's fold or a D291 checkpoint would be keyed), with `op.finish(Some(base), operands)`. It is separated at the output like any put past the threshold, and the old base's blob bytes are counted dropped.
  - **A separated base** is read through `JobContext::base_blobs`, which the engine sets for kinds on `folds_separated_bases` when the view has blob files. A base that can't be read, or that the operator refuses, is not folded: the run is combined as before and the base kept, so a read keeps failing on a bad base (#21).
  - **D73 and D186 are amended** for aggregate families: a bucket is one `(column, timestamp)`, so D73's objections (deletes, TTL and `time_range` at different timestamps inside a run) don't arise. D73 stays for standard families.
- **§4.3, the checkpoint cap:** a counter get's fold is sent as a D291 checkpoint only when its stored value is at most `MAX_CHECKPOINT_BYTES` (4 KiB): every scalar, an HLL sketch, and most histograms and quantile sketches. A larger value would cost the memtable more than its fold saves; §4.2 keeps such a cell's reads short instead, which is what the PR 3 measurement needed ("must not come without §4.2"). 5b measures the cap with `hotagg` sets. **Amended** (owner, 2026-10-31): the cap is now proportional to the operands a fold read, below.

**Tests (PR 5a).**
- **Compaction:**
  - `counter_bases_fold_with_the_operands_of_their_stripe`: the fold at the newest operand's key; no fold under a source at the base's seqno (the widened guard), between the operands (#1051), unknown sources, or a snapshot between base and operands; a refused base kept apart unchanged.
  - The counter proptests and `counter_checkpoints_survive_combines_fixed_seeds` (deletes, markers, checkpoints, other sources split by column, version or entry, random snapshots) now fold too: the fixed seeds fold over 100 bases, every read at every live snapshot and after later writes unchanged.
  - **Mutations**, each failing three of the existing counter tests: no guard; the guard narrowed to the newest operand; a fold across stripes; a fold onto a covered base. Keying the result at the base's own seqno survives, as it should: base and operands share a stripe, so no read point lies between them.
- **Engine (`it/bloom_aggregates.rs`):**
  - a dense filter separated at flush, inputs folded onto it at read, then compacted into a new separated base with the old one unreferenced (`check_blob_accounting`), with checkpoints at 128 and 1 step, and after a reopen;
  - a 2^21-bit filter put at commit goes to a blob file; an input folds onto it; a compaction folds it;
  - the cap: a 2 KiB filter's get leaves a checkpoint, a 4 KiB one's never does.
  - **Mutations:** `attach` skipping bloom fails 3 tests; no `base_blobs` fails the compaction fold test; no cap fails the cap test.
- **Model checks:** both harnesses give `bloom` families a blob threshold of 64, so the `counters` sweeps (every aggregate kind since #1233) fold onto separated bases at reads and compactions. The commit-time separation test counts the engine's own commit-time separations (#1233), so these flush-time ones don't enter it.

**What (PR 5b: roaring sets).**
- **Kind:** `Set` (15), operator `pigeonhole.set` (`SetOps`), under bit 0. It is on `catalog::folds_separated_bases` and never in `values_stay_inline()`: a set's value separates like any `Bytes` value, and reads and compactions fold onto it there (5a's §4.1 and §4.2).
- **State** (`pigeonhole_format::roaring`, FORMAT §3.8): the standard 32-bit RoaringFormatSpec without run containers, so CRoaring and roaring-rs read a cell's bytes as they are. It is canonical: an array container up to 4096 elements, else a bitmap; containers in key order, none empty; the empty set is the 8-byte header.
- **Operands:** `(A, R)`, disjoint, as `A`'s length (u32 LE), `A`, then `R`. Combine (older, newer): `((A1 ∖ R2) ∪ A2, (R1 ∖ A2) ∪ R2)`; apply onto `B`: `(B ∖ R) ∪ A`. Not commutative, so every fold runs in commit order (D31): the resolver, flush and compaction combines, the in-commit combine and the compaction fold all pass the newer operand as the accumulator.
- **Reads:** `SetRef` borrows the value: `len` from the container cardinalities, `contains` by a container search, `iter`, and `intersection_len`, `intersection` and `union_len` container by container, without decoding either set.
- **The fold is linear** (perf287's note on the cap; owner, #488). `SetOps::merge` doesn't combine pairwise into a new set, which cost O(accumulated) per operand. It appends each older operand to a working form of the accumulator: `0xFF` (`value::TRANSIENT_TAG`), then the operands newest first, each length-prefixed. `finish` decodes the base once into a mutable set (`roaring::MutSet`), applies the operands oldest first (`acc |= A_i; acc -= R_i`), and encodes once (`apply_all`). Without a base, `combine_all` folds `A = (A − R_i) ∪ A_i`, `R = (R − A_i) ∪ R_i`.
  - **Never stored** (perf287's four conditions):
    1. A new provided method, `MergeOperator::settle`, a no-op for every other operator, turns a working form into its canonical `(A, R)`. It runs wherever a merged accumulator is stored without `finish`: the GC's combined push (compaction and flush) and the in-commit combine before the WAL.
    2. `0xFF` is no value tag, and `SetOps` refuses it as an operand or base ("a missed settle"), so one that escapes fails its read.
    3. A `debug_assert` guards every persist point: the GC push, the in-commit combine, commit-time separation, and the checkpoint value.
    4. Tests cover each path.
  - **The algebra** also works per container: a container on one side only is copied as bytes, two arrays merge as sorted lists, and a bitmap is built only where one side is one.
- **Checkpoints, the stopgap** (owner, #488): a set is exempt from the 4 KiB cap up to 256 KiB (`MAX_SET_CHECKPOINT_BYTES`). Past that a set gets no checkpoints, and compaction's fold bounds its base. A cap proportional to the operand bytes a fold read (checkpoint when `steps >= sink.steps` and those bytes are at least `stored / R`) is measured next, as a D298 amendment for the owner.
- **API** (ICR 0096): `Aggregation::Set`; `set_add` / `set_remove` (and `_at`) on the three write types; `CellRef`/`Cell::as_set`. phdb: `"set"`, the shell's `:set`, and `aggregate … +x` / `-x`.

**Tests (PR 5b).**
- **Format (`tests/roaring.rs`):** reads and the set algebra against `BTreeSet<u32>` over random sets on both sides of the array/bitmap boundary; pinned RoaringFormatSpec bytes; operands combined in any grouping that keeps commit order, then applied, against a replay of the adds and removes; malformed sets and operands. A cross-check against roaring-rs would need a dev-dependency, so the bytes are pinned by hand against the spec instead.
- **Engine (`it/set_aggregates.rs`):** adds and removes, sometimes two to one element in a commit, through flushes, compactions and checkpoints at 128 and 1 step, against a `BTreeSet`; a 2^20-element set put whole past a WAL record goes to a blob file at commit, inputs fold onto it at read, and a compaction folds them into a new separated base, also after a reopen; operands and canonical sets only; the operator bound to its kind.
- **Model checks:** `ModelAggregation::Set`, a state kind whose oracle (`pigeonhole_sim::set_state`) encodes and decodes apart from the format crate. An input `delta` adds or removes one of seven elements spanning two containers (`set_input`), so a cell's adds and removes of one element meet often. Both harnesses' `counters` sets gain a `set` family (19 families, 76 slots), with a 64-byte blob threshold so bases separate.
  - **The model's fold order:** a state kind's inputs had been folded newest first, which no earlier kind could tell. The model now folds them by seqno, a stable sort keeping a commit's several inputs in the order written.
  - **Mutation:** combining operands in the wrong order fails 7 of the 33 engine `counters` tests over 10 seeds. With the first element domain (97 elements) it survived: adds and removes of one element rarely met.
- **Corpus:** the `aggregates` entry gains `members`, a set across two containers with adds and removes.
- **`hotagg set`** (local; 4 hot cells; each input a new element; a get every 16th write; 100,000 writes, about 25k elements and 50 KB per set):

  | | read p50 | read p99 | checkpoints kept | memtable B/write (bound) |
  |---|--:|--:|--:|--:|
  | pairwise fold, 4 KiB cap | 13.8 ms | 58 ms | 52 | 126 |
  | linear fold, 4 KiB cap | 502 µs | 1.07 ms | 52 | 126 |
  | linear fold, 256 KiB stopgap | 29 µs | 52 µs | 776 | 377 |

- **Engine tests for the persist paths:** a commit's inputs combined before the WAL and replayed after a reopen; a large operand refused (operands are never separated); compaction's combined operand settled and its fold onto a base (`compaction.rs`); the stopgap (an 8 KB set keeps its checkpoint, a 400 KB one sends none).
- **Still to come:** a box run of the hub case, the common neighbours of two 2M-element sets, against perf287's ≤ 2 ms estimate.

**Amendment (owner, 2026-10-31; perf2, perf287 reviewed): §4.3's cap is proportional (R = 4).** It replaces 5a's 4 KiB cap and 5b's 256 KiB set stopgap.
- **Rule:** a counter get's fold is kept as a D291 checkpoint when
  1. it read at least `counter_checkpoint_steps` entries (unchanged), **and**
  2. the summed lengths of the `Merge` operands it folded are at least `stored.len() / 4` (`read::CHECKPOINT_BYTES_RATIO`).
- **The base is not an operand.** The put or checkpoint the fold starts from adds nothing to those bytes, only the operands above it do. Otherwise every fold from a large checkpoint would pass `stored / 4` and checkpoint again (perf287's review).
- **A run counts only its last group.** When a counter column's operands span several timestamps, the operand bytes count only the last group folded (the one the fold record is set from), as `steps` already does (D291's per-group accounting). A run under-counts and keeps fewer checkpoints, which is the safe direction for the memtable bound (perf287's review of #1310).
- **What it bounds:**
  - **Memtable bytes:** at most 4 checkpoint bytes per operand byte written, whatever the value's size, so a multi-MB hub can't flood the memtable with copies of itself.
  - **Reads:** a read decodes its checkpoint and folds under `stored / 4` operand bytes onto it (5b's linear fold), O(S), which a get of S bytes costs anyway.
  - **One rule for every kind:** a small value (`stored ≤ 4 × steps × operand size`) behaves as before, with `steps` deciding. A dense HLL sketch (3,076 bytes) needs 769 operand bytes, about 96 one-element inputs of 8 bytes, under the default 128 steps. A 3.7 KB quantile sketch keeps its checkpoints too, so §4.3's warning about large sketches goes away.
- **Implementation:** the resolver's counter group adds each folded operand's length (`CellResolver::counter_fold_operand_bytes`, set with the fold record), and `note_checkpoint` compares on its cold path.
- **Tests:**
  - `it/set_aggregates.rs`: onto an 8 KB set, two one-element inputs leave no checkpoint and an input of 2,000 new elements leaves one; onto a 400 KB hub, small inputs leave none. Each case asserts its own operand bytes against `stored / 4`.
  - `it/bloom_aggregates.rs`: a 4 KiB filter with 2 inputs leaves none, and with 200 inputs one, past the old cap.

<a id="d299"></a>
## D299 — Frontier multi-get: many rows read in key order under one snapshot, each tablet's read set up once (perf287, 2026-10-31; owner accepted revision 1, #489 c6537792562, c6537812071; reviewed by cli692; engine, pigeonhole, #489 item 2, ICR 0097; D296's `Keys` input)
**Why.** A BFS hop, a batch lookup or an HNSW neighbourhood reads many rows known up front, and today each row read sets up its read from scratch: routing, gathering the family's sources, a new iterator per SST, a fresh row buffer. In #489's baseline that setup is about half the cost of a dense frontier (row reads 2.18 µs/row against one scan's 0.97 over the same rows, AX102) and seven allocations a row.

**Decided.**
- **`KeySet`** (engine, re-exported by `pigeonhole`): sorted, distinct row keys in one flat buffer (`from_unsorted` sorts and dedupes; `from_sorted` checks). D296 PR 2's `Keys` input imports it, with `key_groups` (runs of keys routing to one tablet).
- **`KeyCursor`** (engine, `Engine::multi_get`), a sibling of `ScanCursor` and `read_row_into` (D296's R3: neither changes). Per tablet group and family it keeps its memtable sources and one SST iterator per SST it has read from, for every key of the group. Per key:
  - an SST takes part only if the row is within its key range and its row filter may hold it, as for a point row read;
  - a source that takes part moves forward from where the previous key left it (`seek_forward`; a full seek if it is new or ran past its end); SST iterators read without `one_row`, so they can move on;
  - the merge is rebuilt over just those sources (`MergingCursor::rebuild_positioned`, `CellResolver::seek_with`), and the family's resolver reads the row as a row read does.
- **Borrowed cell steps for consumers** (cli692's M2): `next_key`, `next_cell`/`next_cell_into`, `push_next_cell`, `current_data`, and `skip_rest_of_key` (D296's `NextRow`). `KeyRows` fills one reused row buffer with them; D296's visitor runs on the borrowed cells.
- **`Table::keys(&KeySet)`** (and on `ReadTable`) returns `KeysRead`, with a row read's selection, `versions` and a per-row `column_limit`; `read()` returns `KeyRows`, which lends `(index, RowRef)` for each key with a cell the selection keeps, in key order, under one snapshot. The row cache is not consulted.
- **Not in 1.1** (cli692's M3): `parallel(n)` on the lending `KeyRows`. Parallel key-set reads go through D296's bounded `reduce`.
- **PR 2: the async form** (`KeyRows::poll_next`, `next_async`, `into_owned_stream`; `KeyCursor::poll_next_key`):
  - Each key is positioned cache-only, as an async scan positions a tablet (D196). A miss unwinds the key: its sources stay in the merge and seek afresh on the next attempt, since one may have read past the row's start. The missed block is fetched, and the key is positioned again.
  - First, the blocks of the next 8 keys in the group that the cache lacks are fetched, all in flight together (M4). They are found from the index alone (`SstReader::fetch_for`: the index partition, or the data block it names), or, if a reader is not open yet, from what opening it needs. Only SSTs whose key range and row filter admit the key are probed, as for positioning. A key is probed once, and again after one of its fetches lands, since a fetched partition names the data block next.
  - A key's cells past the first are read synchronously and counted in `async_sync_reads`. As for scans, the cache keeping nothing, or a key needing more than 64 fetches, switches the rest to synchronous reads (counted).
  - **#1237:** a poll yields after 4,096 keys with no cell to read (`POLL_ABSENT_KEYS`), so a long run of absent keys never holds the executor.

**Measured (PR 1, Mac, warm, 300K-node graph, row cache off for both):** a dense frontier (10,000 contiguous rows) 0.86 µs/row against 1.48 for row reads, with no allocation per row (7 for row reads); a sparse BFS hop 1.71–1.77 µs/row against 1.93–2.16. The AX102 figures come with PR 2's box run.

<a id="d300"></a>
## D300 — A group's hold is stored under the allocator's lock, so the visible seqno never goes back (coordinator decision, 2026-10-31; shm, engine, FORMAT §11.3; #1208; amends the reservation protocol of D271 and FORMAT §11.3)
**Why.** On macOS CI a reader process saw the visible seqno go from 21169 to 21162 (`crates/shm/tests/multiprocess.rs`, seed 1592590338). FORMAT §11.3's step 1, `pending[shard].store(next_seqno.load())`, was a load and a separate store. Another shard could reserve a seqno, raise the mirror, apply it and release its hold in between, so the visible seqno passed it. The stale bound then landed below it, and the visible seqno went back until the first shard published its reservation. It's an interleaving, not a memory-ordering effect: it reproduces in one thread, through the public API. Nothing unapplied ever became visible, but snapshots weren't monotonic: a later snapshot, in-process or in a reader process, could miss a commit an earlier one included, including a writer's own acknowledged commit.

**Decided.**
- **Where the hold is stored.** A group's hold, `pending[shard] = min(its lowest unapplied seqno, first)` (Release), is stored **under the allocator's lock**, as `first` is reserved and before `next_seqno.fetch_max` passes it. That's the way a cross-shard decision's `cross_held` already was (D278).
  - The step-1 lower bound read from the mirror is gone.
  - `first`, read under the lock, is above every seqno a reader can see, so the store never lowers the visible seqno.
  - Every `fetch_max` past `first` comes after the store, so §11.3's safety argument is unchanged: every seqno below the mirror is applied or held.
- **Scope.** The writer side only (`Clock::reserve_group`, `ShardState::reserve_stamps`). Readers, the shm layout and the snapshot computation are unchanged.
- **Checks.**
  - `clock_loom`'s reader now takes two readings and requires the second to be at least the first. With the old step 1 restored, that check fails.
  - `shm/tests/protocol.rs`'s `a_reservation_never_moves_the_visible_seqno_back` places another shard's whole group at every step of a reservation, and keeps the old step 1's counterexample.

<a id="d301"></a>
## D301 — A shard whose room will not free tells the coordinators it refused for room, and their retries fail `Busy` (coordinator decision, 2026-10-31; engine; #1205; amends D245, applies #70)
**Why.** The `pigeonhole` `counters` target hung at seed 183 (2 shards), with the client parked for a reply and both shards idle.
- **What happened:** a cross-shard commit's PREPARE was refused for arena room (D245), because the harness's snapshots pinned the participant's memtables. Its coordinator's retry then waited for that participant's room wake.
- **Why it never came, on the model's frozen clock:**
  - No member waited in the participant's room wait (the PREPARE was refused, not queued). So nothing brought the wait back to #70's frozen-and-idle check, which refuses a waiting single with `Busy` there.
  - The retry's own way out is D241's timeout, which a frozen clock never reaches.
- **On a moving clock** the retry fails `Busy` at the write-stall timeout, as before.

**Decided.**
- **The participant looks again.** While a shard has coordinators it refused for room and its room wait's timers have given up on a frozen clock (`StallWait::stopped`), a kick finds the wait again even with no member pending.
- **The same condition as for singles.** When it reaches #70's condition (refuse, or frozen and idle), it ends the wait and sends those coordinators `WakeReason::RoomGone` in a new room generation.
- **The coordinator gives up.** A retry waiting on that shard's room from an earlier generation fails `Busy`, whether it is queued (`on_wake`) or still in its abort round (`room_gone`, checked as `room_freed` is), and is not committed. The caller may drop what pins the arena and commit again, as the model does after a `Busy` single.
- **Moving clocks are unchanged:** `stopped` is false there, so nothing new runs.
- **Gone wins over an earlier free** within one abort round. Say a refusal at generation g is followed by `Room` at g+1 and `RoomGone` at g+2 before the round ends. The retry then fails `Busy`, though room freed once: conservative and legal, since `Busy` is always allowed there (perf287's P1).
- **Scope:** #1205 stays open for its other hang (seed 289 of `io_failures_are_recovered_in_place_and_match_a_durable_prefix`, a 1-shard `Sync` commit). It involves no cross-shard PREPARE, so D301 doesn't touch it.

**Checks.**
- `tablets`' `a_retry_waiting_for_room_fails_busy_on_a_frozen_clock_once_room_cannot_free` replaces `a_retry_waiting_for_room_ends_closed_at_close`, which recorded the old wait until the close.
- `RetryWait::woken_by`'s unit test covers `RoomGone`.
- Seed 183 of `counters` passes.

<a id="d302"></a>
## D302 — Arenas are cut into 1024 chunks, 16 per slot, so snapshots held across flushes leave room for writes (owner decision, 2026-10-31; engine; #1212, #1219; amends D136 and D189)
**Why.** A held in-process snapshot pins the memtables of its generation, and a memtable holds at least one arena chunk however little it holds. So snapshots held across flushes pin `snapshots × slots` chunks. With 256 chunks per arena, 8 held snapshots on a 32-slot shard took the whole arena: the `counters` harness stalled (seed 130), and so would an application holding 8 snapshots on a 32-slot shard at the default budget. The analysis is on #1212.

**Decided (owner, #1212):**
1. **1024 chunks per arena** (`arena_len / 1024`, at most 256 KiB): 64 KiB at the default 64 MiB budget, 256 KiB before. `max_slots` stays 64 per shard: 16 chunks per slot, 4 for the slot's own memtables (as before) and 12 of headroom for snapshot-pinned generations. When the slots placed at open need more, chunks shrink to `arena_len / (16 × slots)`, never below 1 KiB.
   - **Small arenas serve fewer slots** (perf287 on #1219): below a 1 MiB arena the 1 KiB clamp leaves fewer than 1024 chunks, so a shard serves `arena_len / 16 KiB` slots: 16 at 256 KiB, where 64 (`arena_len / 4 KiB`) fit before. That is the price of the per-slot headroom; an application with many families per shard on a small budget raises `memtable_budget`.
2. **The flush cost on shards with many idle slots is accepted.** Idle slots keep their empty memtables without arena pressure, and `publish_memtables` rebuilds every slot: `alloc_budget`'s 256-slot flush row goes from 323 to 1,091 allocations (budget raised to 1,150, with a note). #1228 makes the publish incremental.
3. **No minimum chunk size** beyond the existing 1 KiB clamp (owner, #1212; a 16 KiB floor was proposed and withdrawn). A floor only changes arenas under 16 MiB, where it would leave fewer than 1024 chunks: at the harness's 2 MiB, a 16 KiB floor left 128, fewer than the 256 that stalled, and `snapshot_room`, `counters` and `scalar_counters` all failed with it. Tail waste per chunk (up to about 6.5% for 4 KiB values at the default budget) is accepted.

**Measured:**
- **Callgrind:** all 30 shapes within ±0.2%.
- **Box A/B** (AX102, default budget, medians of 3 interleaved runs): throughput within ±1.5% on group-commit, ycsb-a, ycsb-c, counters, time-series-ttl and sparse-wide, and p99 level. The raw data is in `.coord/out-1212-20261031`.

**Checks.**
- `it/snapshot_room.rs`: 8 snapshots held across 8 flushes on a 64-slot shard, then 4 more rounds of writes to every slot. It fails on the old geometry at round 2 with the write-stall timeout.
- Tests that hard-coded the old geometry keep their intent: `milestone_b` (no freeze), `api` (a batch larger than the whole arena), `read_only_fallback` (nothing flushed before the crash), and `pigeonhole`'s `processes` (a reader process's held snapshot gets room for its 3,510 rows).

<a id="d303"></a>
## D303 — Typed vector families: element, dimension and metric fixed per family, values under tag `0x04` (cli692, 2026-10-31; owner accepted revision 2, #490 c6537204287, c6542621844, c6542686802; reviewed by perf287 and perf2; format, engine, pigeonhole, #490 B, ICR 0098; under D294's `incompat` bit 0; uses D298's `kind_params`)
**Why.** Embeddings stored as `Bytes` carry no shape: nothing checks a vector's length or components, a search has to guess the layout, and a NaN or a zero vector under cosine gives distances with no order. D296's KNN (#490 A, C) needs every stored vector to have a finite, ordered distance to every valid query.

**Decided.**
- **`FamilyKind::Vector = 16`.** Its `kind_params` (FORMAT §9.2.1) carry tag 1, the element (1 `f32`, 2 `i8`, 3 bit); tag 2, the dimension (u32 LE, 1–4096, a multiple of 8 for bit); tag 3, the metric (1 L2, 2 inner product, 3 cosine, 4 Hamming). All three are required, and the encoding is canonical. L2, inner product and cosine take `f32` or `i8`; Hamming takes bit, and bit takes only Hamming. One parse, `pigeonhole_format::vector::Params::parse`, serves catalog decode (`Corruption`) and creation (`InvalidArgument`). Skippable tags (128 and up) stay free for later hints.
- **Value tag `0x04`** (FORMAT §3.7): element, `dim` varint, then the payload (`f32` LE, `i8`, or bits LSB first), with no alignment padding. A malformed value, an unknown element included, is `Corrupt`: a new element would take a new `incompat` bit. At most 16 KiB plus 4 bytes.
- **Not an aggregate.** `FamilyKind::is_aggregate()` is an explicit list without `Vector`, so a vector family's cells take the commit timestamp, keep their versions (`max_versions`) and delete as a Standard family's.
- **Never separated.** `Vector` is in `FamilyKind::values_stay_inline()`: typed values, bounded, read in place by D296's visitor.
- **Feature bit:** the kind and tag `0x04` fall under `incompat` bit 0 with the 1.1.0 aggregate kinds; a vector family's creation sets it, and `0x04` is only ever written into a vector family.
- **Writes (PR 2):** only `put_vector_f32`, `put_vector_i8` and `put_vector_bits` (and `_at` forms) into a vector family, of its element and dimension, refused when the write is built otherwise; no merge operator and no other value. NaN, ±∞, `f32` components above 2^56 in magnitude, and (cosine) vectors with a zero norm (an `f32` squared norm below `f32::MIN_POSITIVE`) are refused, for stored vectors and queries alike, so every distance is finite (perf287's B1 on #1255).
- **Reads:** `Value::Vector`/`VectorRef` (PR 2); the typed `nearest_f32`, `nearest_i8` and `nearest_bits` with D296 PR 4. `i8` is raw signed bytes: the application quantises.
- **PRs:** 1, the format, with the engine refusing a vector family (`Unsupported`) and a vector value in any batch until 2, the engine and public API; 3, the Arrow and `phdb` mappings.
- **PR 3 (#1309, ICR 0108):** `phdb` dumps vector values as `{"vector": {"dim", "element", "values"}}` (bit vectors as `base64`; floats as the `f64`s they widen to), exact for every element, and `load` writes them back bit for bit after checking the family's element and dim. A family's options carry `"vector": {"dim", "element", "metric"}`. In Arrow, `value_type` gains `vector`, `value` is the stored encoding, and `ArrowOptions::vector_dim(n)` adds `value_vector: FixedSizeList<Float32, n>`, widened exactly, null for other cells and bit vectors, and an error for another dimension. Before it, a dump lost vectors and an Arrow export of a vector family failed.
- **Half precision (amendment, owner 2026-10-31, #1263, ICR 0104):** element codes 4 = `f16` (IEEE binary16) and 5 = `bf16` (bfloat16), each a 2-byte little-endian bit pattern, under L2, inner product and cosine (Hamming stays bit-only), sharing `incompat` bit 0.
  - **Writes:** `put_vector_f16`/`put_vector_bf16(&[u16])` store the bits as given. `put_vector_f32` into a half family rounds each component to nearest, ties to even, refuses one that overflows the element, and checks the rounded vector as stored, so an `f32` vector that rounds to zero under cosine is refused ("rounds to a zero vector").
  - **Bounds:** `f16` needs only finiteness (its largest value, 65,504, bounds it; an `f32` query's 2^56 rule bounds the mixed sums). `bf16` keeps `f32`'s 2^56 bound. Under cosine, the squared norm of the widened components must be at least `f32::MIN_POSITIVE`.
  - **Scoring:** queries stay `f32` (no `nearest_f16`). The half kernels are the `f32` kernels with each stored lane widened (`f16` branch-free, `bf16` a shift), the same 16 lanes, pairwise tree and tail order, so a half vector's distance equals its widened `f32` vector's bit for bit.
  - **Conversions** are local (`pigeonhole_format::half`), tested over all 65,536 bit patterns against the `half` crate (a dev-dependency only); no third-party type is in the public API. Golden siblings `values_vector_half.bin` and `edit_put_family_vector_f16.bin`, frozen.

**Checks (PR 1).**
- `vector.rs`: every valid configuration round-trips; each bad range, pairing and tag is refused; values decode strictly (short, long, zero dim, bit dim, overlong varint, empty, unknown element, 4,097 dims).
- Golden siblings `values_vector.bin` and `edit_put_family_vector.bin`, frozen; the roundtrip proptest over element and dim; the fuzz harness behind a forced `0x04` and through `Params::parse`.
- `it/vector_family.rs`: eight malformed parameter lists are `InvalidArgument`, a well-formed family is `Unsupported` with nothing created, and a vector put or merge into a Standard family is refused (perf287's B1).

**Checks (PR 2).**
- `it/vector_family.rs` (rewritten): the eight malformed lists and any merge operator are `InvalidArgument` at creation; the commit gate refuses a vector of another dimension or element, an all-zero cosine vector, a NaN component, a component above 2^56, a cosine vector whose squared norm underflows, a plain `Bytes` or `I64` put into a vector family, and a vector into a Standard family; a vector is never a merge operand; a vector put takes the commit timestamp, keeps both versions, and the newest wins (never combined).
- `pigeonhole/tests/vectors.rs`: `f32` cosine, `i8` L2 and bit Hamming families written through `RowMutation`, `WriteBatch` and `Transaction`, across a flush and a compaction and at a 16-byte blob threshold (vectors stay inline), read back as `Value::Vector` with `to_f32_vec`, `as_bytes` and `FamilyInfo::vector`; `VectorSpec::distance_*` exact for `i8` and bits; build-time refusals (dimension, element, NaN, cosine zero, a non-vector family), plain puts, merges and aggregate inputs refused, and a refused write failing its whole batch.
- `format::vector`: `Params::{check, payload, distance}` and `VectorRef::check_components`; the `i8` kernels score a stored vector's bytes as its `i8`s.
- **Not in PR 2:** a vector family in the pigeonhole model target, #1256 (milestone 1.1.0); the integration test covers the write and read paths meanwhile.

**Checks (model coverage, #1256).** The pigeonhole `model` target's tables gain `vec`: 32-dimension `f32` cosine vectors, two versions kept. Its blob threshold is picked per run (perf287 on #1371). With 120, every vector (about 130 bytes) separates into a blob. With the default, every one stays inline in the SST blocks, the default configuration. The pick is by the seed's parity, offset by a hash of the test's name, so a default run (seed 1 of every test) covers both, and failures and progress name it. A second family would have cost about 15% more per run (perf287's timing on #1371).
- **Writes:** the sim workload's puts there are vectors (`pigeonhole_sim::vector_value`, the stored bytes; components in quarters, never all zero), written with `put_vector_f32`/`_at` through `RowMutation` and `WriteBatch`. They're overwritten and deleted at every scope, through flushes, compactions, crashes, recoveries in place and tablet changes, and reads compare the stored bytes exactly.
- **Refusals:** on one seqno in eleven, a wrong dimension, a NaN, a zero vector or a plain put into `vec` is `InvalidArgument`, and the column stays empty.
- **Search:** each read also runs `nearest_f32` (k from 1 to 7, the query from the seqno) over the read's keys, or over the whole table on one seqno in eight, through `run_async` on the async front door. It must equal brute force over the model's newest vectors, scored by `VectorSpec::distance_f32`, in (distance, row, qualifier) order, bit for bit. A run whose searches never find a vector fails.
- **Seeds:** the family changes every seed's stream in that target (no regression seed is pinned to it). The `counters` target and the engine's `model_check` draw as before.

<a id="d304"></a>
## D304 — Traversal pushdown: breadth-first hops run in the engine, each a bounded read of the frontier (perf287, 2026-10-31; owner accepted revision 2, #489 c6544597002, c6544636857, c6544708521; reviewed by simp724 and cli692; engine, pigeonhole, #489 item 3, ICR 0099; on D296 and D299)
**Why.** A BFS over adjacency rows was a client loop over `keys()`: every edge was materialised and copied into the client's neighbour list, duplicates and visited nodes included, and a hub could not be capped without reading it whole (283 ms and 824 MB for a 2M-edge hub through `read()`).

**Decided.**
- **Model.** A node is a row, its edges are the columns of one family, and an edge's qualifier is the destination's row key. Every qualifier is a valid row key, since both are limited to 64 KiB.
- **`Table::traverse(&KeySet)`**, with the edge family, the edge selection, `hops`, `per_node_limit`, `hop_limit`, `max_nodes` (default 10,000,000, the seeds included; owner), `parents` and `parallel`, returns per-hop nodes (`KeySet`s) and optional parent indexes. Its semantics are exact at a snapshot:
  - one snapshot for all hops;
  - per hop, the frontier's rows in key order and each row's newest versions in qualifier order;
  - the first `per_node_limit` edges per row, visited destinations included, after which the rest of the row is skipped by a seek;
  - each destination not visited before kept once, ranked by its first edge;
  - at most `hop_limit` new nodes per hop (the first in that ranking) and `max_nodes` in all.

  Empty seeds give no hops.
- **Engine.** Each hop is `reduce_into` over D296's `Keys` input, which is D299's multi-get cursor per tablet:
  - `EdgeVisitor` emits the source's index in the frontier and returns `EmitAndNextRow` at the cap;
  - `DedupeLimit` keeps destination → smallest source index, borrowing the qualifier for the visited and kept checks. It stops a group at its (n+1)-th distinct destination, and merges by union, then the n smallest (source, destination), which is commutative and associative;
  - `into_nodes()` returns the next frontier and the parents without a `CellKey`.

  §2.3 of the note (with rev 2's two cases) shows local stops keep `hop_limit` exact under fan-out. The visited set is held in memory, about (key length + 48) B per node. It grows in place between hops, with a debug assertion that no clone outlives a hop.
- **Fan-out:** `parallel(n)` over the frontier's tablets, past 1,000 keys per thread.
- **PR 2: `run_async`** (`Engine::traverse_async`, `PendingTraversal`). Each hop is read on the polling task through one multi-get cursor over the frontier (`KeyCursor::poll_next_key`: cache-only positioning, the next keys' blocks fetched ahead), with the same `EdgeVisitor` and `DedupeLimit` run inline on its borrowed cells.
  - **One group, no fan-out.** D296's determinism makes the hops and parents equal to `run`'s.
  - **Budget:** a poll yields (`wake_by_ref`, then `Pending`) after 4,096 cells, so an uncapped hub never holds the executor for long. It counts every edge the read returns. Since #1237, the value predicate is applied before the visitor rather than in the read, so its misses count too, with blob-separated values read as the resolver reads them. The multi-get cursor also yields after 4,096 keys without a row. Versions the read resolves away (deleted, expired, outside the time range) are still stepped over within one cell's read and aren't counted: until compaction drops them, a hub of mostly deleted edges can read more in one poll.
  - **State:** the hop's reducer, the visitor's row and count, the cursor and the visited set all survive each `Pending`. Dropping the future releases the cursor's pins and the snapshot.
  - **Synchronous reads:** a key's cells past the first are read synchronously where a block misses, counted in `async_sync_reads`.

**Checks.**
- `tests/traverse.rs`: a client BFS over `keys()` implementing the semantics independently, on a graph with hubs, self-loops, deletes of every scope, several SSTs and levels, and tablets on two shards. Every limit alone and combined, the edge selection, parents and stats, `parallel(4)`, and the argument errors are all checked.
- The engine's `it/traverse.rs`: fan-out (asserted) equals the sequential traversal, hop by hop and parent by parent.
- `DedupeLimit`'s unit test: any cut into groups, merged in any order, equals the sequential result.
- `alloc.rs`: a hop's allocations don't grow with edges (450 calls for 4,000 and for 40,000 edges with no new node), nor with a capped hub's size (508 calls for 2,000 and 20,000 edges at `per_node_limit(100)`).
- **The pigeonhole model:** a two-hop traversal from each multi-get's keys against a BFS over the model's rows, under faults and concurrent changes.
  - The workload's qualifiers (`q…`) never name rows (`row…`), so in PR 1 it checked hop 1's limits, dedupe and ranking.
  - **#1232 (with PR 2):** the default pigeonhole model has a graph family, `adj`, whose qualifiers the workload draws from the row-key space (`Workload::qualifier_in`). Other families draw as before, so targets without `adj` replay unchanged.
    - The traversal check reads `adj` on half the model seqnos (bit 4, independent of the limits' bits 0–3) and the get's family on the rest, so counter, TTL and versioned families keep their coverage. On the async front door it goes through `run_async`.
    - Runs count traversals that reach a second hop (14–46 of about 200 per seed locally), and the test fails if 200 or more traversals never do.


<a id="d305"></a>
## D305 — WITHDRAWN: a pinned shard driver's io_uring workers run off the drivers' CPUs (coordinator decision, 2026-10-31; io, runtime; #1206 lever 3, #1234; would have amended D235; withdrawn 2026-10-31 before it landed)
**Status: withdrawn.** #1234 was closed unmerged. D235 is unchanged: io_uring's workers (io-wq) stay wherever the kernel places them.

**What it proposed.**
- **The problem:** on Linux with io_uring, io-wq is per task, so a pinned driver's workers ran on the driver's own CPU and preempted it.
- **The traced cost:** on sparse-wide, 357–390 preemptions over 100 µs per run (about 0.3 s), and every slow `SyncBarrier` submit.
- **The proposal:** register the opener's affinity set (the one D235's pin plan is drawn from), less the drivers' CPUs, with `IORING_REGISTER_IOWQ_AFF` when the driver's ring is made. That was best effort, for pinned engine-owned drivers only.

**Why it was withdrawn** (ctr274's rerun on #1206):
- **What it fixed:** moving io-wq off the driver CPUs halved, or better, sparse-wide's `Buffered` put p99.9.
- **What it cost:** every `Default` commit, with ycsb-a's put p99 1.26–1.40× and throughput 0.86–0.89×. At `Default`, the group fsync's worker running on the driver's own parked CPU is a benefit, not a cost.
- **Nothing replaced it on the commit path.** #1244's bench client placement was dropped too, at the default topology. With one shard per physical core, it confines clients to the shards' SMT siblings, and Buffered put p99 roughly doubled (`.coord/out-1244-20261031`). #1244 landed reduced, as the owner's option 1 of 2026-11-01: the `Pigeonhole::pinned_shard_cpus()` accessor (ICR 0101), and a guide note that placement helps only where there are spare physical cores.
- **Left open, not pursued:** moving only `Buffered` barriers' io-wq work off the driver (submitting them from a non-driver ring) while keeping `Default`'s fsync local. It's measurable, but it would add a second submission path for WAL syncs.

<a id="d306"></a>
## D306 — An IVF vector index in `pigeonhole-vector`: lists as wide rows, moves as transactions, rebalancing inside the writes (perf287, 2026-10-31; owner accepted revision 4, #490 c6548019940 with revs c6548079840, c6548105943, c6548115678, c6548128553, decision c6548492501; reviewed by cli692 and simp724; vector, #490 D, ICR 0100; on D296, D299 and D303)
**Why.** An exact `nearest_*` (D296) reads every candidate, which a collection of millions can't do within an interactive budget. The target is 95% recall@10 on SIFT1M at ≤10 ms, single-threaded. An inverted-file index narrows a query to the few lists nearest it. Built from ordinary rows and transactions, it is as durable and consistent as the database and needs nothing new in the engine.

**Decided.**
- **A companion crate, `pigeonhole-vector`,** on the public 1.x line (D295), depending on `pigeonhole` only.
- **Layout:** one table per index.
  - `L{scramble(list)}`: a list, one wide row of the index's vector family, one column per id. The `u32` scramble spreads consecutive lists across tablets, so a parallel search fans out over them.
  - `C{list}`: the centroid and its version (`cen`, `meta:v`).
  - `M{id}`: the id's list.
  - `N{list}`: a counter, the list's length.
  - `G`: the layout version, the next list id and the options.
  - Centroids are `f32` vectors (normalised under cosine), or majority bit vectors with ties going to 0, so D303 never refuses one.
  - A list row stays at most 4 MiB: the target length scales down for large vectors.
- **Search:**
  1. Read `G:layout` at one snapshot and use the cached centroids of that layout, or load them.
  2. Pick the `nprobe` nearest centroids in memory.
  3. Run `KeysRead::nearest_*(q, k)` over those list rows (D296 PR 4, D299).

  Every distance the crate computes is `VectorSpec`'s, so a search that probes every list equals an exact search.
- **Writes** are optimistic transactions with stated read sets (rev 3's table).
  - **An insert or delete** reads `M{id}` and the versions of the lists it writes, never `N` or `G`. A list read as absent means reload the centroids and place again, and it is never written (M1).
  - **An upsert within its list** writes the vector only (M2).
- **Rebalancing:**
  - **Split:** a list is split when its length is above `2 × target`, checked after each write into it.
    - Phase 1 runs 2-means on a snapshot read. It is seeded by farthest points, deterministic, and balanced so each side keeps at least the merge bound.
    - One transaction then moves what its own per-cell reads return (rev 4 N1).
    - Phase 2 (LIRE) reassigns the nearest `r` neighbours' vectors, one transaction per neighbour, and bumps the neighbour's version.
  - **Merge:** a list below `target / 4`, unless it is the only list, merges into its nearest neighbour, in one transaction that reads the list row whole.
  - **Concurrency:** an in-process in-flight set keeps a list's split or merge to one thread. Across processes, the loser re-checks the length before retrying (S2).
- **Crashes:** `Index::open` scans the `N` rows and queues every list outside its bounds, and the next write rebalances them (M3).
- **Background mode** (owner, §6.4): a crate-owned `Rebalancer`, run by the application in application-owned mode, and by a crate thread in engine-owned mode. There is no engine hook. It ships in PR 2.
- **PRs:**
  1. The index, inline rebalancing, the model and race tests.
  2. `bulk_load` and the `Rebalancer`.
  3. The AX102 measurements, the defaults and `docs/guide/vectors.md`.

**PR 1 (#490 D).**
- **Tests:**
  - **Model:** a seeded model of inserts, upserts, deletes and searches over every element type and metric (3 seeds × 5 specs × 400 operations). After every operation, `verify` agrees, the index holds exactly the model's vectors, and every list is within its bounds. A search with every list probed equals a brute force by `VectorSpec`'s distances.
  - **Snapshots and reopening:** a reopen keeps the vectors and options, and a search at an older snapshot sees the index as of it.
  - **Concurrency:** a stale handle's inserts never write a merged-away list (M1), and 8 threads inserting into one splitting list lose and duplicate nothing.
  - **Recall:** recall@10 on 4,000 vectors in 200 overlapping clusters is pinned at 0.94 (0.966 measured, nprobe 8 of 94 lists).
  - **Hold seams** (`__unstable-hooks`, ICR 0085's convention): a delete and an in-place update between a split's snapshot read and its transaction (N1), and a crash between a write and its rebalance, healed after the reopen (M3).
- **Not in PR 1:** `search_*_async`. It waits for `nearest_*_async`, which follows #1259.

**PR 2 (#490 D).**
- **Background rebalancing** (§3, the owner's §6.4):
  - With `Rebalance::Background`, a write marks a list it took out of bounds: a `Q{list}` row in its own transaction after the commit (rev 4 N2), plus the in-process queue, skipped when the list is already queued.
  - A `Rebalancer` splits and merges marked lists: `run_once`, `wait`, `closed`, `set_wakeup`. It re-checks the bounds first, deletes a stale marker, and deletes a live one in the split's or merge's transaction.
  - `open` re-queues the markers and the out-of-bounds `N` rows.
  - Who runs it: the crate's own thread (`open`, `create`), or the application (`open_with_rebalancer`, `create_with_rebalancer`). It holds the index weakly, so it ends when the last handle drops.
- **`bulk_load_*`** into an empty index:
  - k-means on the first `max(50,000, expected / target)` vectors into `expected / target` lists;
  - each vector to its nearest list, 256 per transaction, as upserts (a repeated id keeps its last vector);
  - then the usual rebalance.
- **#1268, items 1–4:**
  - the opposite commit order to N1 (a delete or an update held across a split conflicts, retries and lands in the new layout);
  - phase 2 against a split of its destination (conflicts and is skipped);
  - a crash between a split's commit and its phase 2 (consistent and exact after a reopen);
  - new hold points and a `fail_after_split` fault seam, all hidden under `__unstable-hooks`;
  - a capped backoff in `delete`'s retry;
  - the tie-order doc line.
- **Tests:**
  - bulk loads over every spec, against the model and exact searches, with repeats and both refusals;
  - the crate's thread catching up;
  - an application's rebalancer, with its wakeup and `closed`;
  - markers a crash left, rebalanced after the reopen.

**PR 3 (measurements, defaults, guide).**
- **SIFT1M on the AX102,** one thread, one query at a time, bulk build, target 1,000, the index held in a 1 GiB block cache: nprobe 24 gives 95.8% recall@10 at 3.38 ms p50 and 5.39 ms p99, which meets D306's 95% at ≤ 10 ms.
  - **The table:** nprobe 16, 20, 28 and 32 gave 92.2, 94.3, 96.7 and 97.4% at p50 2.30, 2.84, 3.92 and 4.47 ms.
  - **`IndexOptions::nprobe`'s default is 24** (it was 16).
- **Under the default 256 MiB cache** (half the 512 MB index cached), nprobe 32 took 10.8 ms. The guide tells users to size the block cache to the index.
- **Faiss IVF-Flat (1,000 lists):** equal recall within ±0.015 at every nprobe from 4 to 128, and faster per query: 9–10× with the index cached, up to 22× under the default 256 MiB cache. A profile puts the gap in the engine's per-cell read path (resolver, merging, the value copy), not the distance kernel: #1283, in 1.1.0.
- **Builds:** `bulk_load` 138 s for 1M. 1M inserts at `Buffered` 67 s, with insert p50, p99 and p999 of 56, 93 and 415 µs. `run_async` matches `run` throughout.
- **`examples/ivfsift.rs`** and `docs/bench.md` describe the run; `docs/guide/vectors.md` is the guide page.

**`Search::run_async` (#1268 item 6).** It's on D296 PR 5's `Nearest::run_async`. Every read of the search is async: the layout version, a changed layout's centroids (a scan stream), and the probed lists. Its result equals `run`'s. It's tested from a cold reopen, at an older snapshot and across splits, for every element and metric.

<a id="d307"></a>
## D307 — Python bindings: PyO3 directly over `pigeonhole`, published as `pigeonhole-db` for CPython 3.11 and later (ai1249, 2026-10-31; owner decision on #696; reviewed by cli692; python, #696, ICR 0102)
**Why.** Most agent frameworks are Python (#696, #1251). Bindings straight over the Rust crate keep one implementation and its guarantees, with nothing to keep in step through the C ABI.

**Decided.**
- **The binding:**
  - **PyO3, directly over the Rust `pigeonhole` crate,** in a new workspace crate `crates/python` (`pigeonhole-python`, `publish = false` on crates.io). It builds the extension module `pigeonhole._native`, which the `pigeonhole` package re-exports.
  - **The build:** maturin, with `abi3-py311`, so one wheel per platform serves CPython 3.11 and later.
  - **Unsafe code:** the crate needs a deny/allow exception for the `unsafe` that PyO3's macros generate at their call sites, approved by the coordinator.
- **The PyPI name is `pigeonhole-db`,** imported as `import pigeonhole`.
  - **The first publish needs the owner's go,** and its workflow (PR 4) sets least-privilege permissions, with `id-token: write` on the publish job only.
- **The API snapshot:** the package's typed stubs (`crates/python/python/pigeonhole/__init__.pyi`). CI's `mypy.stubtest` fails when the stubs and the built module disagree, so it plays the role `public-api.txt` plays for the Rust crates.
- **The value rules:** the Python type picks the cell type (bytes and `str` are bytes, `int` is `i64`, `float` is `f64`, and a `bool` is refused). `aggregate` reads its input by the family's kind.
- **PRs:**
  1. The core API: open, readers, tables, reads, writes, transactions, values and options (#1260).
  2. Vectors, the 1.1 reads, closing a scan, the per-op overhead benchmark and `docs/guide/python.md` (#1276).
  3. `Table.nearest` (#1277).
     - The half-precision arms (`Element.F16`/`BF16`, written and queried as `f32`, read back widened to `array('f')`) come with #1285, under D303's amendment and ICR 0104.
  4. The PyPI publish workflow, after the owner's go.

<a id="d308"></a>
## D308 — Byte-budgeted reads: a page fits a byte budget, whole columns at a time, and resumes from a versioned position (ai1249, 2026-10-31; owner accepted revision 2, #1250 c6549794531; reviewed by perf287 (engine) and cli692 (API); engine, pigeonhole, #1250, ICR 0103; on D296 and D304)
**Why.** An agent or a service with a context or response budget needs reads that stop at a size, not a row count, and that resume exactly where they stopped, across processes and restarts (#1250).

**Decided.**
- **The engine:** a `ByteBudget` reducer (D296).
  - **It keeps the longest in-budget prefix** of a read's cells, in cell order. Each row's key counts once.
  - **A column is admitted whole or rolled back** (B1). The overflow column's size is reported, so a page that resumes at it fits it in exactly that budget.
  - **The sequential reduce path is one accumulator** (B2). Fanned-out reads keep per-group reducers, merged and cut again.
  - **`ReduceSpec::resume`** resumes a read inside a row, after a column (B3).
  - **Traversal's `byte_budget`** runs across hops in order, and a cut hop ends the traversal (B4).
- **The public API:**
  - **The pages:** `Scan::read_within` and `KeysRead::read_within`, returning pages with `rows`, `bytes`, `cut_by_budget`, `next_bytes` and `resume`.
  - **The positions:** `ScanPosition` and `KeysPosition`, whose byte forms are versioned, tagged and carry the table id, so a position from another table is refused.
  - **Resuming:** `resume_after` on scans and multi-gets. Only `read_within` takes a position.
  - **Traversal:** `Traverse::byte_budget`, with `TraverseStats::cut_by_budget` saying when a hop was cut.
- **Resume rules:**
  - a cut inside a row resumes after the last kept column;
  - a cut at a row boundary resumes after the last kept row;
  - an empty cut page resumes at its own start;
  - a `limit` stop resumes after the `limit`-th row. PR 2 cuts the page there after the read; PR 3 stops the read itself there, so it reads no further;
  - `limit(0)` reads nothing.
- **PRs:**
  1. The engine (#1264).
  2. The public API (#1281).
  3. The follow-ups (#1284): `limit` stops inside the budgeted read rather than after it (perf287's N4), and the `scan-budget` callgrind shapes.
  4. `Nearest::run_within` and `run_within_async` → `NearestPage` (#1302, D308 rev 2's PR 3): `run()`'s ranked list cut to the budget, with no resume position.
- **Deferred:** `read_within_async` (#1286, Post-1.0).

<a id="d309"></a>
## D309 — Full-text search in `pigeonhole-text`: BM25 over posting rows, written through the index in the caller's transaction (ai1249, 2026-11-02; owner accepted revision 5 and revision 6's calls, #1247 c6565988061 and c6566486752; reviewed by simp724 and cli692; text, #1247, ICR 0105)
**Why.** Agents and applications need ranked keyword search over text they already store (#1247), and the agent-memory proposal (D311, #1251) needs it for hybrid recall. An index of ordinary rows and transactions is as durable and consistent as the database, and needs nothing new in the engine.

**Decided.**
- **A companion crate, `pigeonhole-text`,** on the public 1.x line (D295), depending on `pigeonhole` only. Its dependencies are `unicode-segmentation` and `unicode-normalization`, plus `levenshtein_automata` for fuzzy terms.
- **Layout:** one table per index.
  - `P{term}`: `post` (one column per document, its frequency and length), `pos` (positions, an option fixed at create, on by default), `df` (a counter), and `maxtf`/`minlen` (blind max/min aggregates, for MaxScore's bound).
  - `F{doc}`: the document's terms, its length and a presence marker.
  - `S`: the document count and corpus length (counters).
  - `G`: the layout, options, source column, tokeniser name and fingerprint, and the repair flag.
- **Writes** go through `put_in`/`delete_in` in the caller's transaction, which read `F{doc}`, the source cell and the repair flag. Every statistic is a blind counter, so only writes of one document conflict.
  - **An identical put writes nothing:** the same text, with `F{doc}` present.
  - **`rebuild`** diffs each document against its posting and position cells. **`repair`** rebuilds from an emptied table behind a flag that makes writes and searches `Busy`.
  - **`verify`** checks the rows against each other and the source column.
  - **The bypass contract:** every write to the source column goes through the index. A stale hit is skipped and counted.
- **Search:** a disjunction of terms, text, exact phrases (Lucene's PhraseQuery scoring), sloppy phrases (Lucene's matcher and sloppy frequency) and fuzzy terms (Damerau–Levenshtein, at most 2 edits), scored by BM25 with Lucene's idf, at one snapshot.
  - **Evaluators:** exact term-at-a-time, then MaxScore (bound `min maxtf` for an exact phrase, `Σ maxtf` for a sloppy one).
  - **Highlighting** is recomputed by re-tokenising the source text.
- **Normalisation:** NFC by default (NFKC as an option), per token after any tokeniser, fixed at create. Builder terms are normalised but never tokenised.
- **The fingerprint:** the built-in tokeniser's fingerprint carries its word-boundary Unicode version.
- **PRs:**
  1. The crate, with positions, exact phrases and normalisation.
  2. Slop.
  3. MaxScore, `id_prefix` and `ReadIndex`, with the guide page. Its AX102 bench includes a write-cost row with positions on and off, rechecked before 1.1.0 (owner, 2026-11-02: positions stay on by default).
  4. Fuzzy terms.
  5. Highlighting.

**PR 1 (#1247).**
- **What's in it:** `Index` (`create`, `create_with_tokenizer`, `open`, `open_with_tokenizer`, `put_in`, `delete_in`, `put`, `delete`, `search`, `rebuild`, `repair`, `verify`), `Query` and the syntax, `Tokenizer`/`Token`, `IndexOptions` with `Normalization`, and the exact evaluator for terms and phrases.
- **Refused until their PRs:** fuzzy terms and a slop above 0 parse, then are refused with `InvalidArgument`.
- **Tests:**
  - against a brute-force BM25 and phrase matcher over the source texts (3 seeds × 300 operations);
  - snapshots and reopening;
  - the no-ops;
  - a stale hit after a bypassed delete, skipped and counted;
  - a bypass followed by the same text, stale until `repair`;
  - a backfill at create, after which `rebuild` changes nothing;
  - eight writers on one document and on shared hub terms, and a delete and a rebuild racing a put, each ending in `verify`;
  - `Busy` during a repair;
  - phrases refused without positions;
  - `max_terms` refusing a document before anything is written;
  - stop words keeping their positions;
  - normalisation (NFC, NFKC and none, plus builder terms);
  - the tokeniser checks at open;
  - the parser's refusals.
- **The positions measurement** (`crates/text/examples/size.rs`, 20,000 Zipf documents of about 40 words, stored bytes after a compaction, on a Mac): positions add 42% (29.1 to 41.4 MB) and make a `Buffered` write about 2.5× as long (161 to 400 µs). The owner kept them on by default, and the option's docs say to turn them off for write-heavy indexes without phrases.

**PR 2 (#1290).** Phrase slop: a phrase with slop above 0 runs a sloppy matcher written from Lucene's documented `SloppyPhraseMatcher` algorithm, not translated from its source.
- **The walk:** a queue of phrase positions. The lead minimises each match's distance until it passes the next term.
- **Repeat groups:** a repeated word's `j`-th term starts at the word's `j`-th position, and the lesser of two colliding terms advances.
- **The frequency:** `Σ 1/(distance+1)`.
- **Slop 0** stays the exact path.

simp724's `"a b"~2` on `a a a b` gives 1.0 under this algorithm, one match minimised to distance 0, not about 1.83. MaxScore's `Σ maxtf` bound for slop above 0 holds either way.

**Tests:**
- **Unit:**
  - without repeats, a match exactly when a brute force over every placement finds one within the slop (3,000 cases);
  - with repeats, a match only where such a placement exists;
  - at slop 0, the exact phrase's count;
  - worked examples (adjacent, gapped, reversed, repeated).
- **Integration:**
  - the documents a sloppy phrase returns, against the brute-force rule over a 60-document corpus (2 seeds × 60 queries), and slop 0 equal to the exact phrase;
  - closer matches scoring higher;
  - the syntax equal to the builder;
  - a repeated phrase word needing two occurrences.

**PR 3a.** MaxScore (Turtle and Flood), doc at a time, replaces the term-at-a-time evaluator outright. A test-only exact evaluator would break the no-test-only-paths rule, so the reference is the tests' brute-force BM25.
- **Bounds:**
  - a term clause: `idf · tf_factor(maxtf, minlen)`;
  - a phrase clause, scored up front: its largest actual score, tighter than the maxtf bound and still exact.
- **The loop:**
  - clauses sorted by bound; the non-essential prefix is the longest whose bounds sum strictly below the `k`-th score;
  - candidates come from the essential clauses' postings;
  - non-essential contributions are looked up per candidate while it can still reach the threshold.
- **Exactness:** scores are summed in the clauses' fixed order, so they're exactly an unpruned search's. Bounds carry a relative 1e-9 slack.
- **Stale hits:** a stale top-`k` hit re-runs the search for that many more.
- **`Search::id_prefix`:** bounds every posting and position walk.
- **Tests:**
  - the exact top `k` at `k` 1, 3 and 10 against the brute force (3 seeds × 80 queries over 300 documents with deletes and overwrites, so the aggregates over-estimate). A local count showed thousands of candidates pruned with up to 3 non-essential clauses;
  - `id_prefix` equals the full search filtered by prefix, at large and small `k`;
  - the terminator's effect.

**PR 3b.** `ReadIndex` and the guide.
- **`Index::open_reader` (and `_with_tokenizer`)** opens the index from a `PigeonholeReader`. It runs the same tokeniser checks as `open`, and both opens now refuse a table without the index's families (`InvalidArgument`).
- **`ReadIndex`** searches and verifies at the reader's snapshots. Its searches fail with `Busy` while the writer's `repair` runs.
- **Code shape:** the writer and reader handles share one `Index` core over a small enum of table kinds, so a search runs the same code from either process.
- **The guide page** `docs/guide/text-search.md` is doctested.
- **The AX102 bench** (`crates/text/examples/bench.rs`) flushes only, with no forced `compact()`. A full compaction of this index writes about 1,000× its size (#1313, a 1.1.0 blocker owned by perf2). The coordinator's call (2026-11-02) is to ship flush-only numbers, say so in the guide, and re-take them once #1313 is fixed, as part of the pre-1.1.0 recheck.
- **Tests:** a reader process searches what the writer committed, and a plain table is refused.
- **The AX102 numbers** (1M documents of about 40 words, flush only, the mean of two runs):
  - **The owner's write-cost row:** positions cost +18% write time (136 → 160 µs a document) and +58% stored bytes (1,044 → 1,649 a document). That's well under the Mac's 2.5×, so positions stay on by default.
  - **Searches:** two terms 2.5 ms p50, two hub terms 44 ms, a rare phrase 0.28 ms, a phrase of two hub words 403 ms (#1334, Post-1.0).
  - **Re-taken after #1332 (#1349, the pre-1.1.0 recheck):** a full compaction, with #1353, without #1350, the mean of two runs.
    - **Compaction:** a full compaction takes 4–7 s. Search latency for terms and phrases matches the flush-only numbers, so phrase-hub's ~400 ms is the design's cost (#1334).
    - **Writes:** positions cost +13% write time (139 → 157 µs) and +58% bytes.
    - **Fuzzy, after #1353:** 1 edit 17 ms p50 (from 375), 2 edits 21 ms (from 406), prefix 2 15 ms.
    - **A fuzzy term beside a common term:** 26 ms p50, but a 2.9 s p99: the common term's documents look up the fuzzy term's expansions. That's #1368 (lookups that advance; #1355's bound tightening was closed as not a lever), and #1363 is the converse.

**PR 4.** Fuzzy terms, as rev 5 §4.4, with `levenshtein_automata` 0.2.1 (Damerau, with an adjacent transposition as one edit).
- **The walk:** a `df`-only scan of the `P` rows from the fixed prefix. At a key the automaton rejects partway, it seeks to the smallest byte string above the key that the automaton hasn't rejected. A term whose `df` is 0 isn't an expansion.
- **Expansions:** at most `max_expansions` (50), ordered by distance, then df descending, then bytewise.
  - Each scores as a term times `1 − d / min(len)`, and a document takes its best expansion.
  - **Rev 5 §4.4 amended (coordinator, 2026-11-02, a Lucene-parity correction, from simp724's review of #1327):** every kept expansion scores with the idf of the largest df among the kept expansions. This is Lucene's blended `TopTermsBlendedFreqScoringRewrite`. Rev 5 had each expansion's own idf, which let a rare misspelling outrank the common word, about 2× for df 1 against 1,000.
  - An addition to rev 5 (coordinator, 2026-11-02): a match with `d ≥ min(len)` isn't an expansion, since its boost would be 0 or below.
- **MaxScore:** the fuzzy clause merges its expansions' walks, taking the maximum. Its bound is the largest expansion's bound.
- **API** (ICR 0105 PR 4):
  - `Clause::FuzzyText` for the syntax's `word~`, tokenised as documents are;
  - `Search::max_expansions` and `Search::prefix_length`;
  - `SearchStats::fuzzy`, so `SearchStats` loses `Copy`.
- **Tests:** a brute-force optimal-string-alignment scan of every term, at full depth and at small `k`.
- **The AX102 numbers** (the 3b run, 1M documents, flush only, the mean of two runs): 1 edit 375 ms p50 (41 expansions), 2 edits 406 ms, 2 edits with `prefix_length(2)` 130 ms. A fuzzy clause walks the union of its expansions' postings, and on the bench's dense `w`+digits vocabulary those include common words. Pruning inside the clause (max-combine MaxScore) is #1333, in 1.1.0.
- **#1333 (pruning inside a fuzzy clause):** once `k` are held, an expansion whose bound is below the threshold less every other clause's bound is dropped. It's exact, because such an expansion can't give a document that enters its maximum. Laptop, 100k documents: fuzzy-1 p50 25 → 2.7 ms.

**PR 5.** Highlighting, as rev 5 §4.5.
- **`Search::highlight(true)`** fills `Hit::text` and `Hit::matches`, recomputed by tokenising the source text again. `Match` has `range`, `clause` and `occurrence`.
- **Sloppy matches:** the sloppy matcher reports each counted match's positions through a zero-sized recorder, so scoring is unchanged.
- **`snippet()`** picks a word-bounded window by distinct clauses, then matches, then the earliest start.
- **Tests:** against a brute-force matcher over the source texts.

<a id="d310"></a>
## D310 — A change feed of committed mutations, from the WAL with feed retention (ai1249, design; owner decision, 2026-11-02, all seven calls of revision 3 approved, #1248 c6565998562; reviewed by simp724 c6565869486, c6565961724 and perf287 c6565870188, c6565945185; feed1248 builds it; wal, format, pager, engine, shm, pigeonhole; ICR 0106; FORMAT §10.2, §10.4, and layout version 7 in PR 2)
**Why.** Applications want the committed changes of a table or a row-key prefix, from the writer or a reader process, resumable by token, without slowing writers (#1248). The WAL already holds one record and one seqno per commit with every mutation kind. What it lacks is order across streams, proof of commit, history past the checkpoint, `None` commits, blob values that outlive GC, and readers in other processes.

**Decided (the seven calls of revision 3, §7).**
1. **The source is the WAL with feed retention.** A slot goes live → retained → recycled. The ring deepens by the retention and then recycles, so the file stops growing. The trim runs in the shard's maintenance. A rollover with nothing else ready takes the oldest retained slot, so retention never stalls a writer.
   - Retention is a per-database total, enforced per stream as `bytes / N`, at least two segments per stream. `age` drops older history.
   - Blob GC's horizon follows the oldest retained segment.
   - `DatabaseInfo` reports the retained WAL bytes and the blob bytes held for the horizon.
2. **Configuration is at open.** The history's fed set is made safe by three things:
   - the `<db>-feed` sidecar (FORMAT §10.4). It records sessions, the superblock `sequence` after each root commit, and "fed: none" from feed-off opens;
   - a session id in the WAL segment header's reserved bytes 76..84 (FORMAT §10.2). `decode` never reads those bytes, in 1.0.0 too;
   - the open-time `sequence` check.

   No incompat bit: older builds ignore the mark and write zero, which ends history.
3. **`Durability::None` on fed tables** gets a lazy flush every *T* (10 ms). A per-shard written watermark `W` acts as a D300-style hold in shm (layout version 7), gated by the feed flag. The timer is armed only while something is unflushed. The fallback is to raise to `Buffered` (PR 2).
4. **`FeedExpired`** in each of these cases:
   - retention passed the token;
   - a shard-count change;
   - the mark rule;
   - a torn tail;
   - a writer restart while tailing (except a durable feed at or below the recovered durable watermark);
   - a vanished blob or a recycled slot.
5. **The default frontier is durable.** `visible()` is the opt-in.
6. **A clean close keeps the retained segments** with the feed on. The next open adopts them without replaying them.
7. **Delivery is a whole commit.** The token falls between seqnos.

**How PR 1 builds it.**
- **The ring.** `WalStream`'s recyclable predicate excludes the newest `retain_segments` segments past the checkpoint, and those `trim_retained` hasn't aged out. Seal times come from the maintenance clock, at the first trim after a rollover. Segments adopted at open count from the open.
- **The never-stall fallback** takes the oldest retained slot ahead of a blank slot or an inline growth, never at open. It's counted in `WalCounters::retained_taken`.
- **The blob horizon.** With the feed on, the manifest writer turns a `DropBlobFile` of a file that still has live bytes into a live-0 `PutBlobFile`, plus a hold. The hold records each stream's head epoch, which `FeedMarks::head` stores (Release) as a segment starts, before any of its records. Maintenance drops a held file once every stream's floor, the oldest non-recyclable epoch, has passed its head; the drop is computed against the catalog at commit. An open holds live-0 files again, at the new heads, and doesn't sweep them.
- **The sidecar.** The session's entry is written and synced after the pager's `finish` and before any WAL segment. It carries `opened_at` (the sequence before any root commit of the open), the retention, the stream count and the fed tables. The pager's root-commit observer appends a Root entry after each durable root commit, so a lost append gives the safe, spurious expiry. A torn tail is cut off before the next append. (PR 3a's fix A syncs each append; see below.)
- **The clean close** skips `forget_checkpoints` and the WAL files' removal with the feed on. Their checkpoints sit at their ends, so the next open replays nothing and adopts the retained slots.

**How PR 2 builds it** (call 3: the lazy flush, not the raise):
- **The hold.** Each shard's `written` watermark (shm layout 7, FORMAT §11.2) holds the lowest seqno whose fed `Durability::None` record is still only in the stream's buffer. The shard stores it (Release) while the seqno is still held, so it never lowers the frontier:
  - a single's seqno, under its group's `pending`, before the group's apply publishes;
  - a decision's apply seqno, under `cross_held`, at its record's append;
  - a participant's PREPARE, at the apply seqno in `decide_share`, before the share reports applied. The commit id is never held, so it's never used.
- **The release.** The hold goes to `u64::MAX` once any write passed every held record: a stronger group's, or the lazy flush's. `publish_watermark` checks this with one compare, and `feed_low` is always `u64::MAX` with the feed off.
- **The lazy flush.** It's a `ClockTimer` (`ShardMsg::FeedFlush`) armed only when the hold goes from empty to held, *T* = 10 ms. A sleeping timer is what engine-owned drivers park until and what `EngineShard::next_deadline` / `Shard::next_wakeup` report, so an application-owned shard wakes for it. An idle shard has no deadline. On a frozen simulated clock the timer gives up, and the shard's kick runs the flush. A record behind a held segment header re-arms the timer.
- **Which records the feed needs:**
  - with `FeedTables::All`, every `None` batch, PREPARE and decision;
  - with a table list, a batch or PREPARE that writes a listed table (a scan of its mutation headers, with the feed on only), plus every decision.
- **The frontier.** `ShmRegion::written_seqno(durable)` is the snapshot rule under every shard's `written` too (`Engine::feed_frontier`).
- **A second hold, `synced`** (offset 24), and only the durable frontier reads it. It covers every fed record its group doesn't sync, `None` and `Buffered` alike: singles, PREPAREs at their apply seqno, and decisions. It's released once a sync passes them.
  - **Why:** D227 counts a `None` commit durable once applied and a `Buffered` one once written. Without this hold, a `durable()` feed could deliver a change a power loss still undoes (S3; simp724's M1 on #1297 added `Buffered`).
- **The background sync.** The lazy flush never syncs, so a feed-only background sync (`submit_sync`, never waited on) runs when the synced hold has been held for *T_sync* and no other sync covered it.
  - **The timer:** armed only on empty to held, with one sync in flight per shard.
  - **The default:** 100 ms, and 1 s on macOS, where `F_FULLFSYNC` is device-wide (perf287). It's configurable as `FeedOptions::sync_interval_micros` and `FeedRetention::sync_interval`.
  - **Counted:** `Engine::feed_background_syncs`.
  - **Effect:** a durable feed on a pure-`Buffered` or pure-`None` fed table lags by about *T_sync* plus a sync.
- **The M1 invariant** is stated in concurrency.md (the written-hold protocol) and on `Wal::write`.

**How PR 3a builds it** (the writer-process feed, engine-level; PR 3b is the public API):
- **The cursor.** `pigeonhole-wal`'s `FeedCursor` reads one stream file read-only and live. It follows segment chaining like `Recovery`, but re-reads the segment headers at each stop. `step()` returns:
  - `Record`, with the segment's `feed_session`;
  - `End`, for now;
  - `Gone`, when its segment's slot now holds a newer epoch. A recycled slot is never read as a short log.
- **The merge** (`FeedReader`, feed_reader.rs). Each poll loads the checkpoint marks, then the frontier F, then the heads, then reads every stream to its end. By M1 every record ≤ F is then read. A stream behind its head waits for its next header.
  - Commits are keyed: a single by its seqno, a cross-shard commit by its Decision's apply seqno, with its PREPAREs held by id until then.
  - They're delivered whole, in key order, filtered by table and then row prefix before anything is copied.
  - A blob pointer is resolved. A blob file the view no longer lists expires the feed (S1); any other read failure, a checksum's included, is an error (simp724 on #1316).
- **Held PREPAREs** (S2, simp724's rule replacing rev 3's "passes `cross_held`"). An aborted round's PREPARE is dropped once its own stream's checkpoint, loaded before F, has passed it with no Decision read.
  - **Why it's exact:** a checkpoint passes a decided PREPARE only once its apply seqno is visible, and the Decision was in its file by then. It passes an undecided one only through `mark_aborted`, or through recovery without a Decision. Both were checked in the code.
  - **The floor fails closed** (simp724's H1 on #1316). The floor never passes the checkpoint's segment, so an undecided share the floor passed but the checkpoint didn't means a bound was broken: the feed expires rather than dropping it.
  - **A round rule C dropped is remembered** until the floor passes its segment. A Decision for it then expires the feed instead of being passed over as recovery's all-or-nothing.
  - It applies only once every stream is read to its head.
- **Start positions.** The shard records, with each checkpoint, the largest key it passed (`ckpt_key`, carried in `Checkpointed`). `Feed::note_checkpoint` stores that pair before the WAL's own checkpoint mark (`FeedMarks::checkpoint`, new).
  - A start bound B then reads each stream from the latest checkpoint whose key is ≤ B.
  - The bound is the frontier and checkpoints for `Now`, the seqno for `After` (a snapshot's), and the largest bound every stream's retained history still serves for `Oldest` (coordinator, 2026-11-02; it can expire at once under load).
  - A stream that already dropped history above B has expired.
  - An open seeds each stream with `(Lsn(head, 0), next_seqno − 1)`.
- **Tokens:** a version, the database id, the stream count, the last delivered seqno, the newest session read, and per stream where to read again (the earliest record held or pending) and how far delivered records reached.
- **Expiry,** each case with its reason:
  - a shard-count change;
  - a token's session outside the chain;
  - retention past a token's position, or `Gone`;
  - a record of a non-feeding session past the delivered seqno (the mark rule);
  - delivered records lost (a torn tail, or a restart that lost them, M2);
  - a vanished blob;
  - a held share past the floor but not the checkpoint, or a Decision for a round rule C dropped (H1).
- **Sessions chain** (the mark rule) only through contiguous Root sequences: each one above the one before it, from the session's `opened_at` (simp724 on fix A). A lost middle entry breaks the chain, and so does an entry type this build doesn't know.
  - **`opened_at`** is the superblock's sequence before any root commit of the open. The root-commit observer is registered right after the session's entry, before replay, recovery's checkpoint edits and repairs. The only earlier root commits are `finish`'s two upgrade commits of an older file; the open records those as the session's own (simp724's Q1 on #1316).
- **Recovery's all-or-nothing.** A Decision from an earlier session whose shares aren't all in the files is a `Buffered` commit a power loss took a share of. Recovery dropped it whole, and the reader skips it.
- **Fix A** (coordinator, 2026-11-02, so call 4 holds). Each Root sidecar append is synced.
  - **When:** after the durable root commit, coalesced to one sync in flight, submitted and never waited on (perf287).
  - **How:** through the VFS's `sync_all`, at the pager's durability (`F_FULLFSYNC` on macOS); `sync_all` because an append grows the file.
  - **On failure:** a failed sync ends the session's appends (fail closed, simp724).
  - **Counted:** `Engine::feed_sidecar_syncs`.
  - **The directory entry** is made durable on a rewrite of the sidecar too.
  - **Before fix A:** unsynced entries expired every durable feed at a power loss, against call 4.
- **Waiting.** `FeedReader::wait` registers in the visible or durable watermark registry with a thread-unpark waker, and bounds each sleep by the hold's interval where the feed's own holds keep F back. It never spins.
- **Tests:**
  - `feed_model` is a sweep target: seeded single and cross-shard commits at every durability, flushes, clean reopens, power losses and unsynced bursts, with a durable and a visible subscriber resuming from tokens. After each power loss the reopen flushes (a root commit) before the tokens resume, and a durable token must continue.
  - `it/feed_reader.rs` covers the start kinds, filtering, tokens across a reopen, expiry, and rule C both ways.
  - `wal/tests/feed_cursor.rs` covers the cursor, including a mid-segment hole: it stops where recovery did and then follows the next session's segment (Q2).

**A fix after 3a (#1248, found by PR 4's deferred-I/O model):** a cursor whose segment's successor names an earlier end than it read to reports `Step::Cut`, and the feed expires ("records the feed read were lost"). That's a recovery's cut after a power loss took records the cursor had read: a visible feed resuming from a token past the cut used to fail with a chain `Corruption`. A later end stays corruption.
- **Past the cut, nothing is read** (simp724's C1 on #1328). Once a successor on disk names the segment's end, a cursor positioned past it is cut at once. So is any frame it meets at or past that end. A power loss can leave CRC-valid frames after the hole, which recovery discarded and whose seqnos the next session may reuse, so a visible token resumed there would otherwise deliver them before reaching the stop.
- **A durable feed is never past the cut** (simp724's step). Every record before a token's hint was delivered (so synced) or skipped as at or below the delivered seqno. Recovery keeps every synced record, so the hint is at or before the cut. `feed_model` gained a `PIGEONHOLE_DEFERRED_IO=1` mode, now a sweep for feed PRs.

**How PR 3b builds it** (pigeonhole's public API, additive; ICR 0106):
- **Opening:** `Table::feed()` gives a `FeedBuilder`. `.table(&t)` adds tables to the same feed, `.prefix(..)` limits it to a row prefix, and `.visible()` opts out of the durable frontier. The start is the commits after `open()`, or `.from_snapshot(&s)` (after `s.seqno()`), `.from_oldest()` or `.resume(&token)`. `open()` refuses with `InvalidArgument` (feed off, table not fed, bad token) and `Unsupported` (a reader process, until PR 4). An expired start shows at the first `next`, so `open` never consumes a commit.
- **`Feed`:**
  - `next(timeout)` and `try_next()` lend `Option<&Commit>`, reused between calls;
  - `token()` gives a `FeedToken`, whose bytes round-trip through `as_bytes` and `from_bytes`;
  - `oldest_retained()` reports the oldest retained seqno after an expiry, when known.
  - **An error ends the feed** (simp724 and cli692 on #1321). Every later call returns the same error, as an expired feed does. The engine reader has already moved past the commit it was delivering, so a retry would skip it. A value that doesn't decode is `Corruption`, never an empty value, and the token then points past that commit. Only the live engine's errors stick (cli692's S2, simp724): an error or an expiry from a reader whose engine a recovery replaced belongs to the superseded generation. The feed then follows the recovery and lets the new engine's reader decide from the token. The old reader, still waiting through the swap, reads the new session's records as outside its history, so its expiry is never the feed's.
- **Types:**
  - `Commit`: `seqno`, `timestamp`, `changes`.
  - `Change`: `table` and `family` by name, `kind`, `row`, `qualifier`, `timestamp`, and `value()` as the read API's `Value` (`None` for deletes).
  - `ChangeKind`: `Put`, `Merge`, `DeleteCell`, `DeleteColumn`, `DeleteFamily` (a row delete is one per family); `#[non_exhaustive]`.
  - A family created after the feed opened is named from the current catalog.
- **`ErrorCode::FeedExpired` = 31** (the coordinator's number). It is mapped in python as the `FeedExpired` exception class and listed in the `.pyi` stubs. The C ABI crate has no code table yet: its future enum takes the numbers from `ErrorCode`.
- **Automatic recovery** (D265): a feed checks its engine generation on each call (one load). After a swap it resubscribes on the new engine from its own token, so a durable feed continues and a visible one that delivered lost commits expires. After `close()` it fails with `Closed`.
- **perf287's `debug_assert`** (on #1297): `Feed::needs` asserts that a fed batch decodes. Admission decodes every batch first, so it holds today.
- **Tests:** `pigeonhole/tests/feed.rs` covers named and typed changes of every kind, a cross-table commit arriving whole, a snapshot start, a token across a reopen, a prefix, the refusals, and expiry across a feed-off open. `tests/recovery.rs` has a durable feed following an automatic recovery, mutation-checked.

**Amendment (d), owner 2026-11-02: phdb's read-only commands write nothing** (cli692; ICR 0109). Under the original D310, any writer open without the feed configuration, or with another shard count, ended feed history, so `phdb info app.phdb` on a stopped application expired its tokens. Since (c) that is only an open that turns the feed off or sets an explicit different count, but a read-only command should write nothing at all. `Options::read_only(bool)` (new, public) forces the `no_writes` open `read_only_fallback` takes: no session or Root entries, no WAL segment, no upgrade, no clean-close commit. `phdb info`, `dump`, `backup` and `shell --read-only` use it when no writer runs, and a reader process when one does. Writable phdb opens (the shell, `mcp`, `load`, `compact`) rely on amendment (c), feed1248's inherited feed configuration (#1344), so phdb now leaves `shards` unset for an existing database and sets one shard only for one it creates (cli692's S1 on #1344): an explicit `shards(1)` would reshard an app's feed. Tests: `engine/tests/it/read_only_fallback.rs` (a requested open does no write I/O, at any shard count, and never creates a file), `pigeonhole/tests/feed.rs` (a read-only open between two fed opens keeps the token), `cli/tests/info.rs` (all four read-only commands, and a writable `shell` put, between two fed opens keep it).

**Amendment (the owner, 2026-11-02: feed settings are inherited by default).** Any open without the feed settings, or with another shard count, used to end the feed's history, so `phdb load app.phdb` while the app was stopped silently expired the app's feed.
- **`Options::change_feed` has three states:**
  - unset (the default) inherits the sidecar's last session: its retention, age, and fed tables by id (a table dropped since is left out);
  - `change_feed(r)` turns it on;
  - the new `change_feed_off()` turns it off.
  - A last open that recorded "fed: none", an entry this build doesn't know, or no sidecar means off, as before.
- **The shard count:** an unset `Options::shards` with a recorded session takes its stream count. An explicit, different count (resharding on purpose) still expires the feed with "the shard count changed".
- **No format change:** the sidecar already holds all of it.
- **How it's built:**
  - `EngineOptions::feed_inherit`, which `pigeonhole::Options` sets unless the feed is turned on or off explicitly;
  - `feed::last_session`, read right after the pager gives the database id, so the shard count resolves before the manifest loads;
  - the inherited settings become `options.feed` once the catalog has loaded.
- **Tests:**
  - `pigeonhole/tests/feed.rs`: a tool's plain open between two app sessions keeps the token (the shard count inherited too, three shards so no default matches); an explicit new shard count expires it; `change_feed_off()` ends it.
  - The unit test `the_last_session_is_inherited_until_an_open_turns_the_feed_off`.
- **Companion change (d), cli692:** `phdb`'s read-only commands open read-only.

**How PR 4 builds it** (reader processes; shm layout 8, the coordinator's numbers):
- **One reader, two origins.** `FeedReader` reads the stream files and shared memory in both processes. The writer mirrors each stream's floor and checkpoint into shm (`FEED_FLOOR`, `FEED_CKPT`) through `FeedMarks`' `MarkMirror`, right after each store it mirrors (per retention pass and checkpoint, never per commit). A reader process takes the writer's session and fed tables from the sidecar's last session entry (written before the writer's shared memory exists), its attachment from `reader_feed_origin`, and its view for blob values from its own attachment.
- **No head mark** (simp724 and the coordinator, after the deterministic test). The frontier never passes a record behind a held segment header: D200 hides such a group until a sync writes the header, and the feed's holds settle on `Wal::written`. So "every stream read to its readable end" is enough for M1. `it::feed_head` holds the header for real and pins this. If D200 ever showed such a group early, that test fails and a head mark comes back with a reason.
- **Start positions in a reader process:**
  - **`Now`:** each stream's checkpoint, loaded before the bound.
  - **`After(seqno)`, `Oldest` and tokens:** the floor, skipping keys at or below the bound.
  - **The lost bound** (simp724's B1): the writer mirrors its checkpoint history's bound at the floor (`oldest_bound`) as `FEED_BOUND`, stored before the floor it belongs to and raised at checkpoints. An `After(seqno)` below a stream's bound has lost history and expires, as the writer's `start_at` does, rather than skipping recycled commits. `Oldest` starts at the largest bound.
- **A writer restart mid-poll** (simp724's B2): the poll re-checks the attachment after reading the streams, and before expiring on a record outside the history. A restart is then always `SnapshotExpired` (resubscribe), never a permanent gap. `HookSite::ReaderFeedReads` lets a test restart the writer in that window.
- **Blob files newer than the view** (simp724's question): a value separated at commit time names a blob file the manifest committed before the commit was logged, which a reader process's lagging view may not list yet. The reader waits for a newer view, up to a second, before it takes the file as removed.
- **A new writer with another shard count** mid-start makes `writer_session` return `SnapshotExpired` (simp724's nit).
- **A writer restart (M2):** a stale attachment fails the poll with `SnapshotExpired`. The public `Feed` resubscribes from its own token on a fresh attachment, so a durable feed continues and a visible one that delivered what was lost expires.
- **Waiting:** a bounded backoff, 50 µs doubling to 5 ms. The writer does no per-commit work for reader processes.
- **A bug the model found in this PR:** `emit` took a commit before loading the view, and a reader process's view load can fail (`Busy` while republished, or a stale attachment), so a retry skipped the commit. The view is now loaded before anything is taken. A blob-read failure after the take ends the reader for good.
- **Public API:** `ReadTable::feed()` and `FeedBuilder::read_table`.
- **Tests:**
  - `it/feed_reader_process.rs`: commit order across shards, a writer restart resumed from a token, and the refusals.
  - `it/feed_head.rs`: the D200 dependency.
  - `feed_model`: a durable and a visible subscriber in a reader process beside the writer's, plain and with deferred I/O. Clean reopens exercise the stale-attachment resubscribe; power losses reopen the reader too.

**A fix after PR 4 (#1370; simp724's D312 heads-up).** A cursor that reads a frame mid-write stops short. If the successor's header lands in the same step, `chain()` used to report the mismatch as corruption. Now the first stop short of a successor's recorded end, per `(epoch, stop)`, is "not yet" (`End`), and the next step reads again from there. The same stop on the second look is still corruption. M1 makes the deferral safe: a torn read only hits records past the frontier the poll loaded before reading. A D312 mapped store completes before its group's seqno is published, so that holds there too.

**How PR 5a builds it** (async feeds; the coordinator's split of PR 5):
- **`FeedReader::poll_next`** polls as `wait` does and, when nothing is ready, registers the task's waker instead of parking a thread. It registers in the watermark registry the feed follows (`waiters`, or `durable_waiters`), at the frontier plus one. Where the feed's own holds keep the frontier below the watermark (a lazy flush or background sync to come; `wait` re-polls every millisecond there), it registers in `Feed::hold_waiters`, and the shard wakes that list when `settle_feed_written` lets a WRITTEN or SYNCED hold go, after publishing it. Either way the poll then loads the frontier again and polls once more if it moved, so a publish between the poll and the registration isn't missed. The hold list's empty check is a flag with a SeqCst fence on each side (the release's store before its load, the registration's store before the re-check's load), and its wake is out of line, so the shard's settle pays one fence only when it releases a hold. Close and failure wake it too (`wake_all_visible`).
- **Reader processes: `Unsupported`** (option (b), confirmed by the coordinator). There is no writer-side wake to register with, and a waker-driven backoff would need a timer thread per process. The blocking `next` on a thread of its own serves it. Option (a), a process-wide feed-tick thread, is #1407 (Post-1.0).
- **Public:** `Feed::poll_next` follows recoveries as `next` does. `Unsupported` isn't sticky, so the same feed can still use `next`. `nonblocking::FeedStream` yields owned commits, yields an error once and then ends, and keeps the token (`token`, `into_inner`).
- **The guide:** `docs/guide/change-feed.md`, doctested.
- **Tests:**
  - `it/feed_async.rs`: a pending feed woken by the commit it waits for, and the reader-process refusal.
  - `it/feed_written.rs`: an async feed that the SYNCED hold keeps back is woken when the shard lets it go (real VFS; mutation-checked: without the shard's wake it isn't woken).
  - `pigeonhole/tests/nonblocking.rs`: a `FeedStream` woken by a commit from another thread, whose token then resumes.

**A fix after PR 4 (#1415, found by PR 5b's bench).** The synced hold was one `(low, end)` pair per shard, released only once a sync passed `end`. A sync covers what was logged when it was submitted, and under steady `Buffered` load records logged while it was in flight pushed `end` past it, so the hold never let go and a durable feed was delivered nothing while the load lasted. The hold's records now go in buckets: each sync the shard submits (group, batched group, a flush's or checkpoint's barrier, or the feed's background sync) closes the open bucket, and a completion drops the buckets it passed and moves the hold up to the lowest seqno left. The per-commit work is unchanged; the group-sync paths check one cell and close the bucket out of line. The WRITTEN hold doesn't have the race, since the lazy flush's write is synchronous on the shard thread. `it::feed_written::a_record_logged_during_a_sync_never_holds_back_what_the_sync_covered` covers a group sync and the background sync on the real VFS (mutation-checked). With PR 5a's async feeds, a rise wakes the hold waiters as a release does (`released |= low != held` in `settle_feed_written`), or an async durable feed would sleep through the load; `it::feed_written::an_async_durable_feed_is_woken_when_the_synced_hold_rises` covers it (mutation-checked).

**A fix (#1465, found by ai1249 writing the 1.1.0 corpus).** `Oldest` after a reopen started at the reopen: the writer's checkpoint history, which `Oldest` takes its bound from, is rebuilt at each open from one entry per stream (this open's first segment, at the allocator's start). A token resumed across the reopen as it should. Now `FeedReader::open` first looks for the oldest earlier session of the feed's own history (its tables, chained, same stream count) whose first segment every stream still keeps, and starts there, every stream at that segment, with the bound `K` one below the smallest id in any stream's first record of that session (a single's seqno, a round's id, a decision's id or apply seqno). Every record before a session's first segment has a key at most the allocator's start at its open, below every id the session allocates, so `K` bounds them all; and every commit of the session keys at least that smallest id, since a single's seqno comes after its stream's first record and a cross-shard commit's apply seqno after every participant's (simp724: taking singles only skips a session that opens with a cross-shard commit). No format change: the segment headers' `feed_session` and `prev_epoch` say which segments an open started. Anything unreadable falls back to the history as before, which only starts later. `it::feed_reader::oldest_after_reopens_starts_at_the_oldest_session_kept` (sessions opening with a cross-shard commit, a stream with no single in a session, a feed-off open between) and `pigeonhole` `from_oldest_after_a_reopen_starts_at_the_oldest_retained_history` (ai1249's repro) cover it, both mutation-checked; `feed_model` gains two subscribers that start from the oldest after every reopen and power loss.

**A fix (#1471, found by ai1249's corpus).** The feed's retention in bytes was counted in segments of the open's `wal_segment_size`, but an existing stream file keeps its own slot size (`Recovery::into_stream` uses the option only for a file with no segment). So a reopen with a larger size kept too little history (`from_oldest` and old tokens lost it silently), and one with a smaller size far too much (64 KiB against 64 MiB slots: about 2 GiB a stream for 2 MiB). Now the engine counts each reopened stream's `retain_segments` in its file's slot size (`Recovery::slot_size`, `Feed::retain_for`) before the stream adopts its slots, since retention sets the floor there and the floor never goes down. New streams keep the configured size. `DatabaseInfo::feed`'s retention is the sum of the streams' own (`FeedMarks::retention`). No format change. `pigeonhole` `a_changed_wal_segment_size_keeps_the_feed_s_retention` covers both directions (mutation-checked).

<a id="d311"></a>
## D311 — Long-term agent memory in `pigeonhole-memory`: one table per store, exact namespaces, hybrid recall fused by RRF, transactions with existence reads (ai1249, design; owner decision, 2026-11-02, all 11 calls of revision 2, #1251 c6566064718; reviewed by simp724 and cli692; memory, #1251, ICR 0107)
**Why.** Agents need durable memory they can recall by meaning, by keyword and by recency, scoped per agent or shared, inside the database they already use (#1251). Built on the public API with D309's text index, it needs nothing new in the engine.

**Decided** (revision 2 §10, all 11 calls):
1. **The crate:** `pigeonhole-memory`, on the public 1.x line (D295), on the public API only, with its API in ICR 0107.
2. **The layout:**
   - one table per store (`mem_{name}`), with exact, flat namespaces as row-key prefixes (`{ns}\0m{rid}`, `{ns}\0h{hash}`);
   - time-ordered `rid`s that carry `created`, so recency is a prefix scan;
   - explicit `backlinks`, a `sources` family, and `importance` as a `max` aggregate;
   - `F32`/`F16`/`BF16` embeddings;
   - the frozen `MemoryId` forms.
3. **Vector recall in v1:** exact per-namespace search (`Scan::nearest_*`), not IVF.
4. **Fusion:** RRF (k = 60), with a linear blend as the alternative.
5. **Recall is read-only,** and works in reader processes. `mark_used` is explicit.
6. **Dedup:** exact, after trimming and collapsing whitespace (no case folding), checked against its live target in the transaction. A hit on a superseded memory counts as new. Near duplicates are optional, with `Link` as the default.
7. **Consolidation:** the application's `Consolidator`, called outside transactions; conflict-checked commits; a conflicting group is skipped.
8. **Existence reads in every write (M1–M5).**
9. **TTL as a forget policy** (`max_age`), with no core TTL on the store's families.
10. **D309's two additions** (`id_prefix`, and `open_reader` → `ReadIndex`).
11. **The benchmark:** LongMemEval first, then LoCoMo, with a fixed open embedding model.

**Since revision 2** (owner, 2026-11-02; the ICR 0107 amendment on #1251, c6578450948 and c6578478485):
- **The store's text index has positions off.**
- **The embedding model is pinned:**
  - `StoreOptions::embedding(EmbeddingModel::new(id, dim, element))` at create, recorded in `G`;
  - `Store::open(db, name, model_id)` fails with `Mismatch` on another model (ids compare byte for byte);
  - `open_without_embeddings` gives a handle that refuses content writes on a pinned store, and allows `delete`, `link` and `mark_used`;
  - every embedding is checked against the dimension, and a pinned store requires one on every memory.

**Tickets:** T1 #1335 (in two PRs: the store, then recall and `ReadStore`), T2 #1336, T3 #1337, T4 #1338, T5 #1339, T6 #1340, T7 #1341, T8 #1342 (only if T5 calls for it), T9 #1343.

**T1, first PR (#1335).**
- **What's in it:**
  - `Store` (`create`, `open`, `open_without_embeddings`, `remember`, `remember_in`, `get`, `delete`, `delete_in`, `link`, `supersede`, `mark_used`, `verify`, `embedding_model`);
  - `Memory`, `Kind`, `LinkType`, `Remembered`, `StoredMemory`, `StoreStats`, `EmbeddingModel`, `StoreOptions`, `MemoryId` and `normalize`.
- **Dedup's cases:** the dedup row and its target's `content:text` and `superseded_by` are read in the transaction.
  - A live, same-text, unsuperseded target merges: importance goes to the max, the source is added, and a use is counted.
  - A gone or superseded target inserts as new and repoints the dedup row.
  - A hash collision inserts as new and leaves the dedup row alone.
- **Links** stay within a namespace. A missing target is `NotFound`, before anything is written.
- **From the reviews on #1362:**
  - **simp724:** a memory is superseded once (`superseded_by` is read in the transaction, so concurrent supersedes conflict, and another `new` is refused); deleting a superseder clears `superseded_by` and `valid_to`, so the old memory is recalled again; `verify` counts a dangling `superseded_by`.
  - **cli692:** `LinkType`'s field is private (`custom(n ≥ 16)` and `get()`); links and sources are `Link` and `Source` structs; `mark_used` returns `Marked { marked, missing }`; a link's weight is 0 to 1.
  - **New tests:** a merge racing a supersede conflicts, which is what the merge's in-transaction target read is for; two remembers of one new text conflict, and the retry merges.
- **Tests:**
  - round trips, dedup's cases, links both ways, delete removing links and the dedup row, `mark_used` skipping deleted ids;
  - the model checks (`Mismatch`, wrong dimension, missing embedding, the model-less handle);
  - namespaces;
  - a write given up in the caller's transaction leaves nothing;
  - S3's races (a merge or a link racing a delete of its target conflicts; `mark_used` after a delete), each ending in `verify`.

**T1, second PR (#1335).** Recall and `ReadStore`, as revision 2 §3.
- **One addition:** ranks are competition ranks, so equal values share a rank. A tie-break by id would have given the newest memory an edge whenever importances were equal, as they are by default. The guide's example found it.
- **Determinism:** `.now_us(us)` fixes the time ages are measured from, so a call with an explicit snapshot is deterministic.
- **From the reviews on #1374:**
  - **simp724's N1 (the coordinator: fix, don't document):** each signal reads further down its list until `n` memories pass the filters or its namespace is exhausted.
  - **simp724's N2:** D308's at-least-one rule, with `truncated` set.
  - **cli692:** `now_us`, `uses`, and `RecallHit::superseded_by`, plus the doc points.
- **Tests:**
  - each signal against an independent computation (similarity within 1e-5);
  - each rank against the values;
  - each fused score against RRF's formula, and the order;
  - the candidate set against each signal's own top `n`;
  - the byte budget, the filters, the linear blend, several namespaces, the refusals, and a reader process recalling exactly what the writer does.
  - Mutations of `id_prefix`, 0-based ranks and the superseded filter were all caught.


**T2 (#1336).** Forgetting, as revision 2 §4, with cli692's API on #1336:
- **The persisted policy** (`StoreOptions::forget`/`episodic_ttl`, `set_forget_policy`) is the default. `forget()` takes a one-off `.policy`.
- **Opening:** `OpenOptions` with `open_with`/`create_with`, and `take_forgetter` for an application-owned forgetter.
- **Each deletion re-evaluates in its transaction (M2):** `forget_in` reads the stats, peak, meta and backlinks there, then deletes through `delete_in`. Protection covers pinned memories and the sources of a live semantic memory.
- **Tests:**
  - retention, TTL and protection, including protection lapsing when the semantic memory goes;
  - bounded, resumable passes;
  - forget racing `mark_used`, a merge's importance raise, and a new `DERIVED_FROM` link, each conflicting and ending in `verify`;
  - the persisted policy;
  - the application's forgetter and the crate's thread.
  - Mutations of the transaction's reads and of protection were caught.

**T3 (#1337).** Consolidation and near-duplicate dedup, as revision 2 §4, with cli692's API (c6589818220) and simp724's C1–C4 on #1337:
- **The commit:** one transaction per group, skipped (never retried) on a change or a conflict.
  - **The re-reads:** content, `consolidated`, `superseded_by` and `pinned`, plus the `sources` whose union moves to the new memories (C1).
  - **A summary that merges into one of the group's own memories** makes that memory the result (C2).
  - **Under `Delete`:** a deleted memory's superseded memories move to the summary (C3).
- **Transaction reads are at the snapshot,** so the commit folds duplicate returned texts itself, and removes the links a result made to a memory it deletes.
- **The policy is per call, with no thread.** A consolidator `Err` stops the pass with `Error::Consolidate { error, pass }`.
- **Near dedup** is a persisted `NearDedup`, checked before `remember`'s transaction. `remember_in` doesn't check; `near_duplicate` is there for its callers.
- **Tests:**
  - two consolidations of one group: nested, so the second finds its group taken, and two threads, one committing and the other skipping;
  - the three source policies, with nothing returned and with a summary equal to a source;
  - grouping by session, similarity, age, pinning and limits;
  - a consolidator's failure, the refusals, and the folding of duplicate texts;
  - near dedup's policies, threshold, superseded match and exact precedence, the setting, `near_duplicate` and `remember_in`.
  - Each ends in `verify`.
  - Mutations of the `consolidated` re-read, the C3 re-pointing, the link removal under `Delete` and the folding were caught.

**T4 (#1338).** Graph expansion in recall, as revision 2 §3 step 3. The calls on #1338 (c6593049416), with cli692's API and simp724's O1 and O2:
- **`Recall::expand(Expand::hops(n).max(m))`:** 1 to 4 hops and at most `m` memories (default 20), seeded by the top 10 fused candidates. Seed `i` is worth `1 / i`.
- **Both directions through `Traverse`:** a one-hop traversal of `links` and then `backlinks` per memory of the previous hop, at the recall's snapshot. One batched call per hop would keep destinations in key order, and so favour the newest seeds when cut.
- **The graph value** is the best of a memory's shortest paths: the largest `value × weight` over its links to the previous hop.
- **`max` keeps each hop's best-valued** memories (O1).
- **The budget:** a separate pool of the recall's `byte_budget`, so a recall holds up to `2B`. A hop that doesn't fit whole is dropped, and the hops before it stay exact (O2).
- **The walk uses the candidates' own filter,** so a superseded memory or another session's doesn't bridge.
- **Tests:**
  - every graph value, rank and fused score against a brute-force walk of the stored links, under no cut, a `max` cut, budget cuts and the filters;
  - the budget at its boundary, `max` keeping the best-valued, and each filter on a bridge;
  - no graph signal without `expand` or for seeds, the hop errors, and a reader process.
  - Mutations dropping the backlink direction, and keeping a hop's first-found memories instead of its best, were caught.

**T5 (#1339).** The recall benchmark (`memrecall`, LongMemEval-S/M and LoCoMo, bge-small-en-v1.5; the results are in the agent memory guide). The owner's calls on #1402 (2026-11-03):
- **Call 4, amended: `Weights::recency` defaults to 0.25, not 1.** At 1, fusion ranked below keyword alone on both benchmarks (NDCG@10 0.789 against 0.864 on LongMemEval-S). At 0.25 it beats every single signal on both (0.871 and 0.454). 0 is slightly better on these datasets, which ask nothing recency-shaped, but agents' questions do, so the default keeps some pull. The other weights are unchanged.
- **T8 (#1342, IVF) stays in 1.1.0,** after #1403. At ~94k memories in one namespace a fused recall takes 68 ms p50, 37 ms of it the exact vector scan.
- **Fuzzy keyword recall stays off** (revision 2 §8): it doesn't help recall and costs 18–100× the plain search.

**T8 (#1342).** IVF recall for large namespaces, opt-in at create (`StoreOptions::ivf`). The design is on #1342 (c6605838140), reviewed by cli692 (API), perf287 (R1–R3) and simp724. #1412 added the vector half.
- **Vector half (#1412):** `insert_*_in`/`delete_in` in a caller's transaction, with a per-transaction `Placed` record and `after_commit`, plus `Search::id_prefix`/`max_probe`.
- **Index shape:** one per store, keyed by the memory's row key; a namespace is its row-key prefix. A prefixed search seeks in each list: R1 measured 0.01 ms for 100 of 100,000 cells against 5.14 ms for the whole row.
- **Namespace counter:** `{ns}\0c:stats:embedded`, a blind increment in each write. It's advisory, and is read at the recall's snapshot to pick exact or IVF (at least `min_namespace_len`, 10,000).
- **Fallback:** a search that would widen past `max(nprobe, count / 64)` lists searches exactly instead (perf287's per-list rule).
- **`after_commit` never fails a write** (simp724).
- **`verify`** reports index mismatch and counter drift separately.

<a id="d312"></a>
## D312 — REJECTED: mapped `Buffered` WAL writes, with a group's frames stored through a shared mapping of the segment instead of `pwrite` (ctr274 / simp724, prototype approved 2026-11-02; owner shelved it 2026-11-03, call 4; io, wal; #1206 lever 4 B2, #1369)
**Status: tried and rejected.** #1369 was closed unmerged, and WAL writes stay `pwrite`. Three box rounds showed that the `Buffered` throughput gain always comes with worse put tails, and pre-faulting made the tails worse still. This record is here so the idea isn't tried again without this data.

**What it tried.**
- **The target:** #1206's awake-path decomposition put the WAL stage at p50 2.0 µs and p99 5.25 µs per `Buffered` commit on sparse-wide. A bpftrace of every shard driver's `pwrite64` showed that the stage *is* the `pwrite`: on sparse-wide, p50 2.0 µs, p99 5.5–5.75 µs, p99.9 8.0 µs. Its instructions are about 0.25 µs.
- **The idea:**
  - A stream maps its current segment's slot (`MAP_SHARED`, read ahead with `MADV_WILLNEED`) and stores each group's frames through the mapping, Linux only and off by default.
  - A store into a shared mapping is in the page cache at once, as after a `pwrite`, which is all `Buffered` and `None` promise (D227).
  - Nothing on disk changed: the same frames at the same offsets.
- **Owner call 2:** a stream stops mapping at its first `GroupSync` or `Sync` record, for good.
- **Owner call 3:** a helper thread pre-faults each segment's mapping writable (`MADV_POPULATE_WRITE`) in a 4 MiB window ahead of the stores.

**The three box rounds** (AX102: io_uring, xfs on NVMe, kernel 6.8; one build, mapped writes off against on, 16 clients):
1. **The gate rows ×3 at `Buffered` and `Default`** ([#1369 c6591557831](https://github.com/CodingAnarchy/pigeonhole/pull/1369#issuecomment-6591557831)):
   - **`Default` collapsed.** Every row that writes lost 5–25× in throughput, with put and commit p99 at 2–4.4 ms, about one sync per group.
   - **`Buffered` was mixed:**
     - gains: counters +18%, transfer +9.5%, ycsb-a +4%, ycsb-f +3%;
     - losses: sparse-wide −3.5% (put p99.9 2.85×) and time-series-ttl −4%;
     - ycsb-b and ycsb-e put p99.9 about 1.5×.
2. **After owner call 2** ([c6595309039](https://github.com/CodingAnarchy/pigeonhole/pull/1369#issuecomment-6595309039)):
   - **`Default` was at parity** (0.98–1.07×), since every stream stopped mapping at its first durable record.
   - **`Buffered` still cost tail.** ycsb-e throughput was +6–8% in every rep, but put p99.9 was 1.4–1.7× and page faults were 1.55×. sparse-wide was mixed.
3. **After owner call 3, with the populate window** ([c6597545627](https://github.com/CodingAnarchy/pigeonhole/pull/1369#issuecomment-6597545627); ×3, then ×2 with the change feed's periodic sync on):
   - **ycsb-e put p99** went from about 33 µs to 0.3–1.1 ms in four of five runs, and p99.9 was 1.6–2.3×.
   - **sparse-wide** p50 and p99 improved, but its p99.9 was 1.3–2.8×.
   - **Throughput was level, and device bytes written rose 15–40%.**

**What was learned.**
- **A sync re-arms a write fault on every mapped page.** Writeback write-protects the pages it cleans, so the next store into a page synced since its last store takes a write fault (and on xfs, `page_mkwrite` probably updates the file times too; unconfirmed). At `Default`, that's one fault per group on the tail page, which is the collapse in round 1. The device doesn't require stable pages (`stable_writes` = 0), so it isn't the stable-page wait. The fault's own cost wasn't profiled.
- **First-touch faults move cost into the tail.** `MADV_WILLNEED` reads pages ahead but doesn't map them writable. So the writer takes a minor fault on the first store to each page, about one per 15–25 frames. That's 55% more faults on ycsb-e, and a cost that lands on whichever put meets it. `pwrite` pays for the page-cache lookup in every call instead, which evens it out.
- **Pre-faulting amplifies writeback and doesn't remove the faults.** Populating a page dirties it, and every WAL sync covers the whole file (a rollover, the change feed's interval, a flush barrier). So each sync writes back populated pages that hold no frames yet and write-protects them again. The bounded window (perf287's S1 on #1369) capped that at one window per stream per sync. Device bytes still rose 15–40%, faults were still +15–30%, and p99 rose 10–30×. The likely cause, not profiled, is the writer's stores meeting pages that the helper or writeback held locked or write-protected.
- **`madvise` ranges must be page-aligned.** An unaligned start is `EINVAL`, which the prototype took for "kernel too old" until perf287's B1 caught it. Code that probes `MADV_POPULATE_WRITE` support should probe it once (an empty range) and not infer it from a failed call.

**What it leaves.**
- The `pwrite` is still the WAL stage of a `Buffered` commit. #1206 lever 4 continues with what merged: CRC32C through `crc-fast` (#1366).
- A future attempt would need a way to store into the WAL without the per-page fault after each sync, for example a slot that is never synced while it's being written. None was found that keeps `Buffered`'s and `Default`'s shared WAL.
- The D310 cursor fix that D312's review prompted (#1370, above) stands on its own: any torn read past the frontier is handled the same way.

<a id="d313"></a>
## D313 — `phdb serve`: one process serves a database over gRPC, HTTP/JSON and remote MCP, on one shared service layer (cli692, design; owner decisions, 2026-11-03 and 2026-11-04; reviewed by simp724, perf287 and ai1249; cli, #1397, ICR 0112)

**Decided:** two deliverables, in order. Step 1 is a reference pattern for teams that own their server (`docs/guide/serving.md` and `examples/serving`). Step 2 is `phdb serve`, a feature of the existing `phdb` binary (`serve`, off by default). It serves gRPC, HTTP/JSON (`/v1`) and remote MCP (Streamable HTTP at `/mcp`) from one process and one port. All three call one service layer, and neither gRPC nor HTTP is a wrapper around the other. The API covers every feature: data, transactions, counters and aggregates, schema, the change feed, graph, vector, text, memory, admin and backup. The full design, with its review history, is [the note on #1397](https://github.com/CodingAnarchy/pigeonhole/issues/1397#issuecomment-6637314515); the contract is ICR 0112.

**The contract.**
- **One schema:** `proto/pigeonhole/v1/*.proto`. HTTP/JSON is the proto's canonical JSON mapping, with base64 bytes (owner, Q3).
- **Codegen is checked in** (`tools/protogen`, with a CI drift check), so building never needs `protoc`.
- **Ids are opaque.** A `RoutingKey` on `Begin` and `Snapshots.Open` is in v1 from the start, for D317's partitions.
- **v1 changes only additively.**

**Writes and their outcomes (simp724's B1–B3).** After a write has been sent, no response the client can get reads as "not committed" unless it is.
- **Retry-safe responses:** a write is retry-safe only with the stable `code` detail saying so. A bare transport status, or a 5xx without the API's body, means the outcome is unknown.
- **Detached commits:** commits run in their own task, so a disconnect loses only the reply. A submitted commit outlives the request's deadline and answers its real outcome.
- **No automatic retry:** the published gRPC config retries no write.

**Sessions.**
- **Transactions, pinned snapshots and MCP sessions** live in one session table. Each has an unguessable id bound to its token (`NOT_FOUND` across tokens), an idle lease renewed at each call's start and end, a hard lifetime, and caps. The reaper never expires a session with a call in flight.
- **A transaction allows one call at a time** (`SessionBusy`). Snapshots and MCP sessions allow concurrent calls, MCP up to a per-session cap.
- **After `Commit`, a transaction's session becomes a tombstone holding the outcome,** and answers it to every later call until it expires. `TransactionExpired` means only "expired before any `Commit`".

**Threads, streams and limits (perf287's R1–R3).**
- **Placement:** Tokio's workers and the blocking pool run on the CPUs outside `pinned_shard_cpus()`, and `phdb serve`'s default shard count leaves physical cores for the network side.
- **Calls:** the hot path uses the async front door (D210). Sync-only calls run on a bounded blocking pool, with memory and embedding calls under their own sub-limit.
- **Feeds:** clients of one feed spec share one engine subscription, fanned out in the server.
- **Limits:**
  - an in-flight body-bytes budget, acquired before decoding;
  - load shedding rather than queueing (`Overloaded`);
  - deadlines that cover the time a request queues;
  - capped scan pages.

**Security (owner sign-off, 2026-11-03 and Q2 and Q6 on 2026-11-04).**
- **TLS** via rustls.
- **Bearer tokens** from a file or the environment, never a flag.
- **Scopes:** `read`, `write` and `admin`, and memory tokens can be limited to namespaces.
- **Bind rule:** a non-loopback bind is refused without TLS and auth unless explicitly opted out.
- **Limits:** size, timeout and concurrency.

The same rules hold for all three protocols, and every call path enforces scopes in the service layer.

**The limits, stated in the guide:** one writer node, so no replication or HA, only backup and restore; the file on local disk; one machine's throughput. Read replicas (#1436) and partitions (D317, #1482) build on this service layer.

**Amendment, 2026-11-09: how the MCP tools reach the service layer (cli692, ticket 8c-2; coordinator's option B, refined; ai1249 for §7).** §7's "each tool calls the service layer, and stdio drives it with `block_on`" can't hold as written: the service layer is built on `serve`'s own dependencies (prost and tonic types, Tokio), which the default `phdb` build that `phdb mcp` ships in doesn't have. Instead, the tools reach the database through a `Backend` trait at their own database surface (tables, families, table handles, a write batch, table creation). `phdb mcp` implements it with the database it opened, as before and Tokio-free. `phdb serve`'s `/mcp` implements it through `Service`'s own `table()`, `create_table` and `drop_table`, after one `Service::admit` that holds every per-call rule (the scope, a replica's write refusal, the request size, the in-flight budget) and that `answer()` itself calls too. So no rule exists twice, and MCP keeps its own paging, cursors and answers. The MCP tests run against both backends. Rejected: ungating `serve`'s dependencies into every build, and a serve-side gate that mirrors the service's rules (it would drift, and would already miss the `__phdb_` prefix and #1651's refusal).

<a id="d314"></a>
## D314 — A row mutation's counters can return their values after its commit: `commit_returning`, folded on the row's shard right after the commit applies (perf2, design; owner decision, 2026-11-03; reviewed by simp724 and perf287; engine, pigeonhole, #1440, ICR 0113)

**Decided:** `RowMutation::commit_returning` (and `commit_returning_async`) commits like `commit` and returns each counter cell the mutation wrote: each `incr`, `incr_at`, `put_i64`, `put_i64_at` and `delete_cell` in a `Counter` family, valued as a get of that version at the commit's seqno *Y*. This is BigTable's `ReadModifyWriteRow`. A column, family or row delete writes no single cell, so it adds none. It covers one row. `WriteBatch`, `Transaction` and `commit_if` returning forms are not in 1.1.0. Blind `incr` and `commit` are unchanged.

**The value.**
- **What it is:** a get of that version at *Y*, so every operand at or below *Y* folded over the newest base, with the commit's own deletes hiding only older entries (D186).
- **TTL:** judged at the commit's own timestamp (D271's allocator, simp724's Q3).
- **`max_versions`:** applied as a read applies it.
- **`None`:** a bucket past its TTL, a version `max_versions` hides, or a cell the commit deleted last.
- **Errors:** a read error after the apply is that cell's `Err`. The commit has succeeded either way.
- **Uniqueness and 1..N hold for increments:** *N* concurrent `+1`s on one cell get exactly `1..=N`, because the row's shard applies its commits one at a time in seqno order (`follow_commit`'s one applier per row).

**Ordering rule (simp724's Q2).** *At a returning member's apply, every seqno below it that writes its row has been applied on its shard.* Under D271 a blind write over an undecided share's write is admitted, and a share decided below *Y* could then apply after the fold. That would miss its operand, and a checkpoint at *Y* would hide it from every later read. So a returning single counts its row as read, as a conditional single's predicate row is:
- `overlaps_undecided` makes it wait for undecided shares writing the row.
- `read_rows` makes PREPAREs writing the row wait for it.

Blind commits pay nothing, because both checks sit behind the existing early-outs. Two hand-driven tests (`it/returning_order.rs`, with `Fault::HoldDecides` holding a share's decision back from the row's shard) fail with either half removed. Random seeds reach the window only rarely: in the prototype, the counters target found the missing wait at seed 123 of 300, and the `returning` target not at all in 400.

**The fold.** It runs in `run_group`'s apply loop, right after the member's apply. The shard derives the cells from the batch it already holds, so the client sends only a result slot, boxed in `Reply::Returning`, and `Settled`, `CommitReq` and `Member` keep their size.
- **Fast path:** the active memtable, from the column's first key. It folds this version's operands at or below *Y* down to a `Put` base or a delete, and gives up (taking the full read) when:
  - it leaves the active memtable without a base;
  - a column delete at a newer timestamp, or a row or family marker, lies between its base and *Y*;
  - the family keeps `max_versions`.
- **Why the active memtable alone is enough:** every other source of the slot lies wholly below the active memtable's seqnos (D287). A memtable freezes only once all below it is durable, and a decided share not yet applied holds `CROSS_HELD`. So nothing outside the active memtable lies above the walk's base, and a tablet change freezes the slot first.
- **Full read:** a point read through the view at snapshot *Y* (not the applied state, since a share decided after the member's stamp may already have applied above it). It is limited to this version, with the TTL at the commit's timestamp and the family's `max_versions`.
- **Write-side checkpoint:** a fold of `K` operands or more (perf287's sweep picks `K`), or one that took the full read, leaves its value as a D291 checkpoint at *Y*, through `try_counter_checkpoint`'s unchanged guards. A `None` never does. This is D291's "write-side checkpoint" follow-up, written only by returning commits.

**Durability and `OutcomeUnknown`.**
- **When the caller has the value:** only once the commit meets its durability level.
- **How long a value stays unique:** as long as its commit survives. That means across power loss with `GroupSync` or `Sync`, across a process crash with `Buffered`, and only within the open with `None`. Other readers may see the new total first (D227).
- **After `OutcomeUnknown`:** there is no value, and a blind retry counts the increment twice if it landed.
- **Visible, not durable (simp724's C2 on #1445):** a value folds the newest *visible* versions (D227). After a crash, the part of it that came from a commit that wasn't durable can be gone. For example, a cross-shard `Buffered` increment that recovery drops whole (D83) can be gone even when the returning commit survives. Callers whose writers are all at least as durable as the returning commit are unaffected.

**Testing.** `tests/returning.rs` is a model-check target of its own. Its families are a plain `sum`, `sum_v2` (2 versions), `sum_ttl` and `f`. Returning commits there include members of concurrent batches beside blind cross-shard writers, with and without deletes. Each value is compared with the model's fold at *Y*, and the run asserts the fast path is taken. Its sweep is conditional: it runs on #1440's PRs and on any PR touching counter or returning apply code (REQUIRE_SWEEPS=6).

**Amendment 1 (perf2, design; coordinator 2026-11-04; reviewed by simp724 and cli692 on #1445; ICR 0113 amendment): get-and-set, a column's value just before the commit.** `RowMutation::return_previous(family, qualifier)` asks `commit_returning` for that column of the row as it was just before the commit, and `Returned::previous(family, qualifier) -> Result<Option<Cell>>` hands it back. The result struct is renamed `Returned`, and `Incremented` stays as an alias (cli692's N1).
- **The value:** the column's newest visible version at *Y*−1, with the TTL judged at the commit's timestamp. That's what a get just before the commit returned, except that a get judges TTL at its own time. It's the column's newest version whatever timestamp the commit writes, so for a bucketed counter it may be another bucket than the one written (cli692's N3; an `_at` form can come later).
  - Column, family and row deletes below *Y* hide it (`None`).
  - In an aggregate family it's the folded value, so `put_i64(0)` with `return_previous` drains a counter.
  - Several writes to one cell in the commit all sit at *Y*, so none of them is seen.
- **Chains (simp724's C1):** with default timestamps, or explicit ones that increase per cell, *N* concurrent swaps of one cell each return the one before, so every previous value is returned once. This follows from the ordering rule above, unchanged: a returning member waits through `Reply::Returning` whatever it asks for.
  - A put at an explicit timestamp below the newest version leaves that version newest, so the next swap returns it again.
- **The read:** a point read through the view (`read_before`, beside `fold_returning` in the apply loop), with the read path's pooled resolver. There's no fast path, because with explicit timestamps an older source can hold a newer version than the active memtable.
  - It never consults the D290 row cache, which the commit's write-through has already moved to *Y* (simp724's C3).
  - A separated value costs a blob read on the shard thread.
  - The request rides in the boxed return slot, so blind commits and plain `commit_returning` are unchanged.
- **Refusals:** a mutation that asks but writes nothing has nothing to replace, so it's refused with `InvalidArgument` (cli692's N2). So are `commit`, `commit_if` and their async forms on a mutation with requests. Asking twice for one column is asking once (N5).
- **Durability:** as above, including "visible, not durable". After `OutcomeUnknown` there is no previous value, and a retry that runs after the first attempt landed sees that attempt's write as its previous value: the lease example checks for "the previous holder is me".
- **Tests:**
  - `pigeonhole/tests/return_previous.rs`: the chain under flushes, several writes, deletes, C1's exception, a counter drain, the row cache, a blob value, refusals and repeats, and the async form.
  - `it/returning_order.rs`: a previous-only commit waits for an undecided share, and fails with the wait removed.
  - `tests/returning.rs`: half the returning commits ask for each column they write, plus one more, checked against the model's newest version at *Y*−1.

**Amendment 2 (perf2, design; reviewed by simp724 and cli692 on #1446; owner sign-off 2026-11-05; ICR 0113 amendment 2): compare-and-set-then-read.** `RowMutation::commit_if_returning(&Condition) -> Result<Checked>` (and `_async`) is a `commit_if` that returns the row's state whichever way the condition goes. `Checked` is `#[must_use]`: `Applied(Returned)` or `NotApplied(Seen)`, with `is_applied()`.
- **The columns:** `return_current(family, qualifier)` names columns to report, and the condition's own column is always reported.
  - **Applied:** `Returned::current` is the column as of the commit, at seqno *Y* with TTL at the commit's timestamp, so the condition's column is the new value. `return_previous` gives the old one, at *Y*−1, as in amendment 1.
  - **NotApplied:** `Seen::current` is the column in the applied state the condition saw, There's no `Seen::seqno` (simp724's P1 on #1566). The check reads the shard's applied state, which can miss a cross-shard share allocated earlier but not yet arrived, so the last seqno handed out isn't one a snapshot reads the same columns at. `Seen` is `#[non_exhaustive]`, so a seqno can come later with a guarantee that holds.
- **One read decides and reports (simp724's S2):** on the returning path, the condition's column is read once as a cell (`read_before`), and the predicate is matched against that cell. Plain `commit_if` keeps `read_latest`.
- **Reported columns count as reads (S1):** `conflicts_with_group` treats them as cells the member reads, so a write to one by an earlier member of the group waits the check for the next group. Otherwise a failed check could report a state the row never had in seqno order.
- **Ordering:** a check waits for shares undecided on its row (`overlaps_undecided`, through its predicate row), as a returning commit does.
- **Refusals:** `return_current` is refused (`InvalidArgument`) on `commit`, `commit_returning` and plain `commit_if`: "use a transaction" to read other columns as of a plain commit (cli692).
- **The plumbing:** a separate boxed reply, `Reply::CheckReturning`, fills the return slot at the check (a failed condition) or after the apply. Plain `commit_if` keeps `Reply::Check` and its own code.
- **Tests:**
  - `pigeonhole/tests/commit_if_returning.rs`: both outcomes, a missing cell, a separated value, a compare-and-swap loop under 6 threads (each value taken once), refusals and the async form.
  - `it/returning_order.rs`: a check behind an undecided share (it reports 1005, not 5), and S1's group case. Each is mutation-checked.
  - The model check: half the checks are returning checks, checked both ways.

<a id="d315"></a>
## D315: the change feed's read-replica prerequisites: a feed of every table, catalog events, replication apply (#1436, ICR 0114)

**Status:** design agreed with simp724 on #1436 (2026-11-04). The numbers are from the coordinator: D315, ICR 0114, FORMAT §10.4 sidecar entry type 4 (`Catalog`) and shm layout 9 (`CATALOG_HOLD`). The owner is feed1248, with simp724 reviewing. The server wiring is #1397's (cli692).

**Why.** A `phdb serve` read replica (#1436) copies its primary by following the change feed. The feed lacked three things: a whole-database stream, catalog changes as events, and a way to apply a commit as it was, with its own timestamps.

**1. A feed of every table (PR 1).** `Pigeonhole::feed()` (engine `FeedSpec::tables` empty) follows every table, including tables created later.
- Its session must feed every table. So must every session of its history: `chain` asks "fed every table" and not "fed these ids", since an open with a table list may have left out a table created since.
- Everything else is as for a table's feed: tokens, expiry, durable or visible, and reader processes.

**2. Catalog events (PR 2).** Catalog changes are manifest commits: `CreateTable` and `PutFamily` (with the family's options, so TTLs too) and `DropTable`. Family options are fixed once a family exists. Each manifest commit records `seqno_ceiling`, and every seqno assigned so far is below it.
- **The record:** each commit with catalog edits gets a sidecar entry, `Catalog { session, sequence, seqno_ceiling, edits }`, using the manifest's own edit encodings. It's appended before that commit's Root entry, in the same append, covered by the same sync. A loss or a torn tail then breaks the session chain and fails closed, as fix A.
- **The hold:** `CATALOG_HOLD` keeps the frontier from passing the ceiling until the entry is appended. It's taken under `Shared::clock`'s lock, which reads C, stores the hold and uses C as the ceiling (D300's rule), with WRITTEN's encoding. It's taken only for a batch with accepted catalog edits, and released after the appends or on a failed root.
- **Delivery:** a feed of every table delivers a catalog event after every commit below its ceiling and before any at or above it. It skips changes to a table after that table's drop: a commit routed before a drop can be allocated after it.
- **Rejected:**
  - in-memory catalog diffs, which don't survive a resume;
  - a WAL record type, which older builds can't replay without an incompat bit.

**3. Replication apply (PR 3).** `apply_replicated(commit)` applies each change's kind, ids, row, qualifier, timestamp and value as given, atomically, in the feed's order. `apply_catalog(edits)` applies catalog events with the primary's ids.
- **Exactly once:** the primary's feed token is written in the same replica commit. Commits apply at `GroupSync`, with commit k+1 submitted only after k is acknowledged, so a power loss can't keep k+1's token without k (D227).
- **The clock:** the replica's timestamp floor follows the highest applied `Commit::timestamp`, which is the primary's allocator stamp, never an explicit cell timestamp.

**Testing.** PR 1:
- `pigeonhole` `a_feed_of_every_table_follows_tables_created_later`: tables created later, the prefix, refusals, and expiry across an open with a table list (mutation-checked);
- `readers` `a_reader_process_s_feed_of_every_table_follows_a_table_created_later`.

PR 3 adds an in-process two-database replication test with process and power-loss crashes on both sides.

**Amendment, 2026-11-04 (#1504; the owner's call for 1.2.0; the design is agreed with simp724, including R1–R4; FORMAT §10.4 type 5).** A process crash between a root commit's superblock write and its sidecar Root entry made the next open see a gap, and expire every durable feed. The fix is a `RootIntent` entry `{sequence, checksum}` (type 5, the same framed length as a Root entry):
- **Before the commit writes anything:** the pager's intent hook appends the commit's staged `Catalog` entry, if any, then the intent, unsynced. A failed append ends the session's appends, but never the commit (R3).
- **After the commit:** the root-commit observer overwrites that intent in place with its Root entry (R2: only an intent this session appended, at the offset it remembered; otherwise it appends). This is the sidecar's only write in place. In steady state the file holds only the entries it did before, so a 1.1 reader still reads a 1.2 sidecar after clean closes.
- **The open** resolves a trailing intent of the last session, before it appends:
  - if the superblock it read has the intent's sequence and checksum, the open adopts it, overwriting it with that session's Root;
  - if the superblock is one sequence behind, the open cuts the intent off, with its root's Catalog entry;
  - otherwise it leaves it, and `chain` fails closed on it, as on any intent it reads.
- **A Catalog entry** counts only once its root's Root entry follows it. Until then the root may never have landed, and a reader reads from it again next time. The Catalog entry and the intent go in one write. The open also cuts a lone trailing Catalog entry for the root one past the superblock's. A reader expires on a Catalog entry followed by neither its Root nor its own intent, which would otherwise park it silently (simp724's F1 on #1526).
- **A 1.1 build (the owner's call, 2026-11-05: accepted, documented in FORMAT §13 and the 1.2.0 changelog)** expires a feed whose history runs across a 1.2 session that changed the schema with the feed on. 1.1 doesn't know the Catalog entries (type 4) that session recorded, and an unknown entry ends the history. That's fail closed, with no data effect. Sessions without schema changes, and the intents, which clean closes overwrite, stay readable by 1.1 (the `feed_root_intent` corpus entry, resumed by `compat-reader-1.1`).
- **Only a power loss** in that window can still expire a durable feed. The intent isn't synced, so a power loss can lose or tear it, which reads as a torn tail. #1509 is that half (Post-1.0).

**Testing (the amendment).** In `it::feed_reader`:
- `a_process_crash_around_a_root_commit_never_expires_a_durable_feed`: held before and after the superblock, for a flush's root and a create's.
- `an_intent_naming_another_root_of_its_sequence_is_never_adopted`.
- `a_power_loss_around_a_root_commit_expires_or_keeps_the_whole_history` (R4: lost, torn, mid-file).
- Mutation-checked for the checksum test, the cut, the adoption, and an observer that appends instead of overwriting.

**Amendment, 2026-11-05: PR 3 as built (the owner chose (A) for the token; ro_compat bit 0 from the ledger; ICR 0114's PR 3 section; simp724's R1–R5).**
- **Where the token lives.** A reserved table `__pigeonhole.replication` (TableId `u32::MAX`, FamilyId `u32::MAX`, TabletId `u64::MAX`; FORMAT §9's rule). It's created by the first apply, which sets `ro_compat` bit 0 before the commit that creates it (§8.2). Builds without the bit open a replica read-only, so none can drop the state or write into the mirror.
  - **R1:** the counters never reach the reserved ids (a `debug_assert`).
  - **R2:** the tablet is never split or merged.
  - **R3:** the table is hidden from listings, lookups and every feed (its creation is no catalog event), it can't be dropped, and `__pigeonhole.` names are refused at creation.
  - **R4:** `check` accepts it (the corpus entry), and a backup keeps it.
  - **R5:** the token goes in the run's commit.
- **Run-batched, per #755's (a).** `apply_replicated(run, token)` is one atomic `GroupSync` commit of a whole run, token included, not one commit per primary commit as §3 first said. The exactly-once argument is unchanged: the commit and its token are durable together or not at all.
- **One exception splits a run:** two of its commits writing one cell at one timestamp. One commit can't hold both, since two entries at one seqno read in no set order (the memtable links duplicates). So the run is split there, each part with the token of its own last event, and a crash between parts resumes after the last committed one. A hot counter (every increment at `COUNTER_TS`) splits on every commit: correct but slow, and folding a counter's increments within a run is a later optimization.
- **Applying.** Each change is pushed exactly as logged (`WriteBatch::push_logged`: kind, explicit timestamp, stored value) and routed without conversion (`route_logged`): an HLL or bloom input is already its state, and a counter write is already prepared. Blobs arrive resolved, and the replica separates them into its own files. The clock's floor is raised to the largest timestamp applied.
- **Continuity.** Each event carries its stream position before and after (delivered seqno, catalog sequence). A run must chain, and start where the stored state ends: anything else is a gap or an overlap, refused. The first apply needs a database with no tables of its own, and records its start before it applies anything. Bootstrapping from a primary's snapshot is a later change.
- **A replica takes only its primary's changes** (simp724's R6). Once the state table exists, local writes and local catalog changes fail with `ReadOnly`, since a local table would take the ids the primary assigns next and a local write would diverge the mirror. Promotion lifts it, in a later change.
- **A run's size** (S1): parts are also cut between primary commits at a quarter of one shard's memtable share (at least 64 KiB).
- **Catalog changes** apply between runs (`apply_catalog`), in two commits (the manifest's, then the state cell's). A change already applied as it stands is passed over, so the retry after a crash between them is safe.
- **Testing.** `tests/replication.rs`:
  - a replica matches its primary;
  - the refusals;
  - the same-cell split (mutation-checked);
  - resumes after process crashes and power losses, including one inside an apply (mutation-checked: a state committed apart fails it).
  - The corpus entry `replica` opens read-only, and only read-only, with 1.0.0 and 1.1.0.

**Amendment, 2026-11-06: bootstrap and promotion (#1436, ICR 0125; the design on #1436 with simp724's P1/P2 and cli692's serve review).**
- **Bootstrap:** a backup of one durable snapshot (`backup_at`) and a feed of every table opened `from_snapshot` on it meet exactly. `begin_replication(token)` on the copy creates the state table and stores the token's position and the primary's database id.
- **Only `begin_replication` creates the state table** (the from-nothing first apply goes through it). A replica of a replica isn't supported in 1.2.0: a replica refuses to be a bootstrap source.
- **Promote:** drop the state table with a one-way promoted state, so no apply after it runs. Clear `ro_compat` bit 0 once the drop is durable (a writable open repairs a crash between the two), then lift R6's refusal.
- **The rest is serve's,** in ICR 0112's amendment: the `Replication` service, the replica loop, re-bootstrap on `FeedExpired` through a lock-preserving file swap, and `Admin.Promote`. Read-your-writes on a replica is #1577.

**Amendment, 2026-11-14: a reader process sees the sidecar stop (#1869; the coordinator, from feed1248's note; perf2 reviews).**
- **Problem:** once the session's sidecar appends stop (an append or a sync failed), the next catalog change's hold stays up for the session. A feed of every table in the writer's process expires on the stop. One in a reader process couldn't see it: its frontier waited at the frozen hold, delivering nothing and refusing nothing until the writer restarted.
- **Decided:** the writer publishes the stop in shared memory, at FORMAT §11.1 offset 208: `feed_flags`, a `u32` atomic whose bit 0 is set once with `fetch_or` (Release) at any of the three stop sites (an intent append, a Root entry's write, the sidecar sync) and never cleared within a generation. Other bits are reserved, 0. A reader process's feed of every table checks it where the writer's process checks its own flag (before the frontier), and expires with the same reason. A feed of some tables doesn't read it.
- **The stop, not the freeze:** the reader expires on the same event as the writer's process, including a stop with no catalog change after it, when no hold is up.
- **A stop before the region exists** (a root commit of the open's own `finish`) is published when the open hands the session its region: a SeqCst pair on the stop flag and the region slot, so one side sees the other.
- **Compatibility:** `layout_version` stays 9. The word is taken from the header's reserved area, which every build writes as zero. No superblock, feature bit or ICR. A 1.2 reader under a 1.3 writer ignores it: its feed of every table waits at the frozen hold as before, delivering nothing past it. A 1.3 reader under a 1.2 writer reads 0, and waits as a 1.2 reader would. The hold still bounds every reader's frontier.
- **Testing:** `it::feed_reader_process`'s every-table test now expects the expiry (it pinned the wait), and a second test expires on the stop alone. `it::feed_reader` checks that each stop site publishes the bit, the engine's `feed` unit test covers a stop before and after the region, the loom model `feed_stop_loom` checks the stop/region pair's exact operations (it fails without the fences), and `pigeonhole-shm`'s sim test checks that the word is zero in a fresh region and in a new generation, and that a reader sees a published stop.

<a id="d316"></a>
## D316 — `pigeonhole-otel` exports the engine's metrics through OpenTelemetry, and their names are a stable contract (ai1249, design; owner decision, 2026-11-04; reviewed by perf287 and cli692; otel, pigeonhole, #1458, ICR 0115, ICR 0116)

**Decided:** a companion crate, `pigeonhole-otel`, registers a database's metrics with an application's OpenTelemetry `Meter` in one call (`register(&db, &meter)`). The metric list is a stable contract: its names, kinds, units and attributes. A rename or removal needs a new decision and a major version on whatever line the crate is on. The core crates take no OpenTelemetry dependency. The design comment on #1458 (rev 2) is the full record. In summary:

- **Observable only.** Every instrument is an observable counter or gauge, so nothing runs on an engine thread, and commits and reads pay nothing.
  - **One reading per collection:** the first callback of a collection reads `engine_metrics()`, `recovery_stats()` and `info()` once, on the exporter's thread. The other callbacks reuse that reading for 100 ms.
  - **The cost** (perf287): about 300 relaxed loads a shard, and `info()`'s catalog walk. `pager.stats()` takes the pager's `alloc` lock, which commits never take.
- **Names:**
  - `pigeonhole.` then dot-separated lowercase, with plural nouns for counted events;
  - UCUM units (`s` as `f64` seconds, `By`, `1`, `{…}` annotations);
  - outcomes and reasons as attributes, every attribute prefixed `pigeonhole.`;
  - `.time` for every counter of seconds, leaving `*.duration` to histograms (cli692's N2).
- **Attributes:** `pigeonhole.db.name` on every metric. By default it's the file name (`Pigeonhole::path()`); the OTel resource tells processes apart.
  - **The bound:** with the defaults, the number of series doesn't depend on the schema.
  - **`storage_by_table`** adds `pigeonhole.table` and `pigeonhole.family` to the SST and blob gauges, bounded by the schema.
  - **Never per row, key or seqno.** `pigeonhole.shard` is reserved; per-shard values are a hidden bench hook, not API.
- **Monotonic counters:** an automatic recovery's new engine restarts its counters from 0, so the registration carries the old engine's last reading as a base. `Registration::rebind` does the same across a reopen.
- **Commit latency (A1):** `pigeonhole.commit.engine_latency`, a gauge per durability and quantile (0.5, 0.99, 0.999) over a sliding window (default 60 s). It's computed from D213's buckets, now public as `LatencyHistogram`, as the difference of two readings.
  - **What it measures:** engine-side latency, from submission to resolution on the shard. It excludes the caller's wake-up and the visibility wait (perf287: 98 µs against the client's 391 µs in #1206).
  - **The value reported:** the bucket's upper bound, since the buckets are about 1.41× apart.
  - **Why a gauge:** OTel Rust has no observable histogram.
- **Versioning (owner, Q1):** `pigeonhole-otel` has its own 0.N line, outside D295's public 1.x line, because its API takes `opentelemetry` types, and each opentelemetry minor is a breaking change.
- **The rest of the contract (owner, Q2: in 1.2.0, ICR 0116), each in its own PR:**
  - **A2:** `pigeonhole.memtable.size` and `.limit`, a compare-and-store per group in `publish_arena`;
  - **A3:** `pigeonhole.wal.group_sync.time`, summing D248's existing `sync_busy_nanos`;
  - **A4:** `pigeonhole.feed.lag`, with `Feed::progress()` and `visible_seqno()`, stored once per delivered batch.
- **Consumers:** `phdb serve`'s `/metrics` (D313, #1397) exports these names, and its own request, session and stream metrics follow these rules.
- **Writer only in v1** (`register_reader` is reserved). The Python and Ruby bindings have no access in 1.2.0.

<a id="d317"></a>
## D317 — one database split across `phdb serve` nodes by static key-range partitions (simp724, design; owner sign-off, 2026-11-04; reviewed by perf287 and cli692; cli, #1482, ICR 0117)

**Decided** (the design note on #1482, revision 2, is the full record; the owner set the scope on #1437):
- **Partitions are whole database files.** A versioned partition map assigns tables, or key ranges of a table (sorted split keys, half-open ranges), to partitions, and partitions to nodes.
- **The map has two layers.** Which partition holds a key range is fixed once the range holds data. Moving ranges is #1499, in 1.3.0. Which node serves a partition changes by relocation, with a higher epoch.
- **Every node routes.** Any node takes any call, serves what it owns and forwards the rest over node-to-node gRPC. There are no engine changes: a `Router` in front of D313's service functions, behind the seam D313's ticket 3 landed.
- **Single-partition operations keep their guarantees.** Writes and transactions that span partitions are refused (`CrossPartition`) before anything is written; transactions and snapshots bind to one partition by a routing key.
- **Reads fan out.** Scans, multi-gets, KNN and traversal fan out and merge in key order (or to the exact top K). A missing partition fails the read unless the caller opts in to partial results, which name what's missing.
- **Fencing is manual.** A partition file records its identity and epoch (`__phdb_cluster`). A node writes P only while its newest map names it at that epoch and P isn't fenced. Restarted nodes start fenced.
- **Later:** cross-node transactions (#1483), failover (#1484), the balancer (#1485) and fencing leases (#1486), all in 1.3.0.

**Tickets:**
1. the map: proto, validation, distribution and the identity row;
2. routing and forwarding;
3. transactions and snapshots bound to one partition;
4. fan-out reads;
5. schema in the map;
6. fencing and relocation;
7. cluster feeds;
8. backup and restore, several partitions per node, and the serving guide's cluster chapter, with perf287's partitions-per-node box run.

**Ticket 1** (ICR 0117's first section):
- **`phdb serve --cluster DIR --node-id ID`** keeps the map in `DIR/cluster-map.json`, written atomically, and holds `DIR/.lock`.
- **The `Cluster` service:** `GetMap`; `SetMap`, a compare-and-set on the version (a miss is `Conflict`, the coordinator's call); `PushMap`, node to node; and `Status`.
- **The `cluster` token scope** stands outside read < write < admin.
- **Pull:** a node pulls a newer map from a peer whose call says it has one.
- **Divergence:** an equal version with different content is refused and reported as divergent (cli692's M3).
- **`phdb cluster`:** `init-partition`, `set-map`, `show-map` and `status`.
- **The reserved prefix:** user calls refuse `__phdb_` names and `ListTables` hides them.

**D317 amendment 1 (coordinator, 2026-11-10, with simp724's conditions; ticket 5, ICR 0117's ticket 5 section): one map writer.** Ticket 5's model test found two schema changes through two entry nodes diverging: each node's compare-and-set ran against its own map, both made the next version, and one table was lost.
- **The writer** is the node with the smallest id in the current map. It alone changes the map.
- **Every map change goes through it,** the operator's `set-map` included. Another node forwards a schema change to it (`Cluster.Forward`'s `create_table` and `drop_table` arms), or answers a `SetMap` with `WrongPartition` naming it, which `phdb cluster set-map` follows. A writer reached by a forward never forwards it on. At the writer, schema changes queue one at a time.
- **A same-version map with other contents** is refused and reported as divergent, as ticket 1 has it.
- **No `admin` in `ForwardedCaller`.** The writer takes the caller's scope from its own token entry for the token's digest (D317 ticket 3), uncapped, and checks a drop's `admin` itself.
- **B3 across the hop:** a forwarded create or drop whose answer is lost after it was sent answers `OutcomeUnknown`.
- **Recovery when the writer is down:** `phdb cluster set-map --force` at any node, refused without the flag. Its version goes above every reachable node's, and it must name a reachable writer: remove the down node, or let another id be the smallest. A node that restarts with a map changes none as the writer until it has taken its peers' newer maps, so a writer back after a forced recovery follows the forced map. Force is for a writer that's down: one that's up but cut off can make a change the forced map then loses, and the guide says so.

**D317 amendment 2 (coordinator, 2026-11-11; ticket 6, ICR 0117's ticket 6 section): `phdb cluster close`.** A fence alone keeps a partition's reads served and its flushes and compactions running, so its files keep changing, and a raw copy of them isn't consistent.
- **`phdb cluster close P --node N`** takes a fenced partition to closed: its database closes and its files are final. Its calls answer `PartitionUnavailable`, and `unfence` reopens it.
- **`Cluster.Status`** lists a closed partition's files with their SHA-256 (ICR 0135's `database_files`), hashed after the close answers.
- **The manual order (owner-approved):** fence, then close, then copy or restore, then `relocate`. `relocate` stamps the new node's file from the map's epoch `e` to `e + 1`, then sets the map with P on the new node at `e + 1`.

**D317 amendment 3 (coordinator, 2026-11-14; #1829, #1760, ICR 0117; design `.coord/simp724-design-1829-1760.md`, reviewed by audit120 and feed1248): rule 3 confirms by a majority.**
- **The gate keeps two flags** (#1829): the operator's fence, and "not confirmed since it opened here". Every open, at start or while serving, is unconfirmed. `phdb cluster unfence` without `--force` asks the peers whichever flags are set.
- **Which maps confirm a partition** (#1760): one confirmation round asks every peer for its map and installs the newest. Then:
  - if that map doesn't name this node for the partition at its file's epoch, the partition isn't confirmed: only a map with a newer map version than this node's vetoes it;
  - otherwise it pushes the map to every peer that answered with an older one, waiting for the ack, and confirms the partition when a majority of the map's nodes (this node included) hold the map;
  - a peer holding a different map at the same version blocks it.
- **A map set through the writer that changes the nodes may not also move or re-epoch a partition,** so a partition's owner changes only within one set of nodes, whose majorities intersect. Forced maps aren't held to it.
- **A node change must reach a majority of both node sets before the map changes again** (#1899's F4, audit120's L2 on the leases note). The writer sets `ClusterMap.previous_nodes` (6) to the nodes before a node change, and while the newest map has it, refuses every non-forced change (a schema change too) unless a push now finds a majority of `previous_nodes` and a majority of `nodes` holding the map. The next change taken clears it. The node change's own `SetMap` pushes for up to three push timeouts for both majorities before it answers. Without this, a node change that reached only the new majority, with the old majority then cut off, let an old owner be confirmed by the old set and a new one by the new set. A forced map clears `previous_nodes` and waits for nothing.
- **A move waits after its map step** until a majority of the nodes hold its map, so an operator's unfence of the old node can't be confirmed on the older map while the new node is down.
- **Limit (with the owner):** a live old owner cut off from a majority keeps serving the clients that reach it until it takes the newer map. Rule 3 is about restarts and opens; closing that needs leases.

<a id="d318"></a>
## D318 — `pigeonhole-embed` runs a pinned open embedding model on the CPU, in-process (ai1249, design; owner decision, 2026-11-05; embed, memory, cli, #1345, ICR 0119)

**Decided:** a companion crate, `pigeonhole-embed`, gives `pigeonhole-memory` local embeddings: `LocalEmbedder` loads a pinned model once and embeds passages and queries on the CPU, with no service. `pigeonhole-memory` stays model-free and doesn't depend on it. The design note is on #1345.

- **The model (owner, Q2):** `BAAI/bge-small-en-v1.5` (MIT) at revision `5c38ec7c405ec4b44b94cc5a9bb96e735b38267a`. It's a 12-layer BERT, 384 dimensions, 512 tokens, CLS pooling, L2-normalised.
  - It's the model D311 T5 measured, so the guide's recall numbers describe what this crate produces.
  - **Its store id is `BAAI/bge-small-en-v1.5@5c38ec7c`,** naming the revision. A store refuses vectors from any other runtime of the same model. A later model or revision is a new id.
  - **No fallback model (owner, 2026-11-09):** bge-small is the only model; MiniLM-L6 isn't added. The owner made the call on the measured numbers below. A different model later would be a new `Model` and a new store id, never a silent switch.
- **Passages and queries are separate calls:** `embed_query` prepends bge's retrieval instruction, as the fixture did.
- **The files:** the weights aren't bundled. The three files come from a directory (`LoadOptions::dir`), or from the cache, downloaded once from the pinned revision.
  - **Checksums:** every file is checked against a SHA-256 pinned in the crate, wherever it came from. A download is written to a temporary file and renamed into place only once it verifies.
  - **Redirects** are followed only to Hugging Face's hosts.
  - **Offline:** `LoadOptions::offline` or `PIGEONHOLE_EMBED_OFFLINE=1`. Without the `download` feature, the crate has no network code.
- **Inference:** candle 0.11 and tokenizers 0.23, CPU only, in pure Rust (no `onig`, no `cpp`, no BLAS, no GPU features). The weights are read into a buffer rather than mmapped, so the crate is `#![forbid(unsafe_code)]`.
  - **Threads:** each embedder runs its matrix products on its own rayon pool (`LoadOptions::threads`, default `min(cores, 4)`), never the application's global pool. A server places that pool with `LoadOptions::on_thread_start`. Batches are 32 texts, padded to the longest (perf287's E3: length buckets can come later).
  - **candle's own pool:** candle 0.11 also runs element-wise steps of 64K elements and up on a process-wide "barrier pool". It has one thread per physical core less one (`CANDLE_NUM_THREADS`), spins briefly before parking, and on Linux is pinned by `CANDLE_CPU_MASK`. The embedder's pool and `on_thread_start` don't reach it (perf287's E2).
    - **candle 0.10.2** has no such pool and runs everything on the embedder's, but it's slower. On the laptop at 4 threads, it took 13.4 against 8.4 ms at 16 tokens, and 141 against 65 ms at 256 tokens.
    - **Later in PR 1** (perf287's x86 profile, the AX102): two more costs, both candle's, reported upstream with the owner's approval.
      - **Repacking (huggingface/candle#4103):** `Linear` multiplies by `weight.t()`, and gemm repacked every weight matrix on every call: a fixed 20–50 ms per call. The crate now loads each linear weight transposed, which fixes it here, with identical outputs. On the laptop at 16 tokens: 33 → 12 ms on 1 thread, 8.4 → 7.1 ms on 4.
      - **The thread count (huggingface/candle#4070):** without `RAYON_NUM_THREADS` or `CANDLE_CPU_MASK`, candle 0.11 re-reads `/proc/cpuinfo` on every matrix product, about 47 ms per call on the AX102.
    - **The x86 numbers after the weight fix** (ms at 16 / 64 / 256 tokens; perf287's final run on 7684b0c7 for 0.11.1):

      | | 1 thread | 4 threads | 32 threads |
      |---|---|---|---|
      | 0.11.1, an env var set | 11 / 37 / 164 | 6.4 / 24 / 98 | 9.4 / 27–29 / 135–143 |
      | 0.10.2, no env | 17.3 / 44.5 / 207.6 | 9.7 / 26.2 / 138.2 | |

      - **Either variable alone** (`CANDLE_CPU_MASK` or `RAYON_NUM_THREADS`) is enough; the two are within noise of each other at every thread count. 0.11.1 with neither stays at 52–61 ms per short text, whatever the thread count.
      - **More threads isn't faster for one text:** 32 (every hardware thread, SMT siblings included) is slower than 4 for single texts, and only batched long texts gain a little (10.5 against 7.8 texts/s at 256 tokens). So the default stays `min(cores, 4)`, and the guide recommends about 4 for interactive use, not all cores.
      - **Page faults** are about 13–15M per run with the variable set: the per-op tensor allocation, the next lever (#1558, the allocator).
    - **The choice (owner, 2026-11-09): stay on 0.11.1.** No candle release has either fix. Our weight loading covers the repacking, and the documented environment covers the thread count. Revisit once candle releases #4070's fix.
    - **So:** 0.11 is kept, and the variables are documented. Operators set them in the environment before starting the process. `phdb serve` can't set them itself: `set_var` is `unsafe` in Rust 2024, and the shard CPUs are known only after its threads start. With local embedding and pinned shards, it warns at startup and prints the values from its placement (cli692, D313 ticket 8).
- **Accuracy:** a reference test compares 20 texts (Unicode, empty, truncated), as a padded batch of passages and as queries, against `fixture.py --reference`'s sentence-transformers vectors at the pinned revision. Each must reach a cosine ≥ 0.9999, with every component within 1e-4. CI runs it in one job, with the files cached.
- **Dependencies (owner, Q3):** about 56 new crates. `cargo deny` passes, with an `ignore` for RUSTSEC-2024-0436 (`paste`, unmaintained, a build-time macro via `gemm`). The crate builds on the workspace's MSRV (1.96).
- **Versioning (owner, Q1):** its own 0.N line, as `pigeonhole-otel` has (D316), until the API has been used for a while.
- **`phdb mcp` (owner, Q4):** `--embed-local` sits behind a cargo feature `embed-local`, off by default, so `cargo install pigeonhole-cli` doesn't build candle unless asked. Remember embeds passages and recall embeds queries. `--embed-url` behaves as before. PR 2 gives the same flag to `phdb serve --memory`, with its embedder's threads placed off the shards' CPUs and the startup line for candle's environment (ICR 0119).
- **The cost, PR 1's first numbers** (a 10-core Apple laptop):
  - **1 thread:** 33, 41 and 138 ms (p50) at 16, 64 and 256 tokens;
  - **4 threads:** 8.4, 18 and 65 ms;
  - **Batched:** 375 texts/s in batches of 32 at 4 threads.

  The AX102 rows are above, under candle's own pool. On them, the owner kept bge-small alone (2026-11-09).

<a id="d319"></a>
## D319 — #1621's GroupSync commit tail: the WAL record write off the driver, and a cap on background write-back (perf2, design; coordinator, 2026-11-09; reviewed by perf287; wal, engine, #1621)

**Problem (#1621).** At GroupSync, puts stalled 10–90 ms on every shard at once, every few seconds, under steady load (`serve_feed_load`, 0 subscribers, 57K puts/s on the AX102). Each durable commit rewrote its shard's WAL tail page with a buffered `pwrite` on the driver thread. While the previous group's `fdatasync` had that page under write-back, the `pwrite` waited, and flush and compaction bursts (+130–260 MB/s, queue depth 15–40) stretched that wait.

**Decided (design c6737884974, revision 1; perf287 approved).**
- **Part A:** a GroupSync record write is submitted through the I/O backend, chained before its sync, with one in flight per stream. Later commits coalesce behind it, and Buffered keeps the blocking `pwrite`. No format change.
- **Part B:** flush and compaction output is written back behind its job under a 4 MiB in-flight budget (#1633, ICR 0127).

**Amendment 1 (perf287, #1646): the spare slots' zero-fill.** perf287's probes found every WAL fsync over 16 ms was the spare slots' zero-fill. It wrote 4–128 MiB of zeros itself, or waited on another sync that did. The amendment wrote a spare back a chunk at a time (C), and left the open-time slot early (B, the early rollover).

**Amendment 2 (perf2; coordinator, 2026-11-10): Part B and B are dropped, and the growth half is D157's open-time pre-size.**
- **Measured:**
  - g42: the WAL-only arm met #1621 but doubled group-commit's pinned p99.9 (0.87 → 1.9 ms).
  - g47: every in-run zero-fill shape (256 KiB to 64 MiB chunks, buffered or O_DIRECT) traded #1621's Mutate tail against group-commit's p99.9. Only a ring with no prep during the run met both.
  - g52:
    - B was ycsb-a's cost (p99.9: pre with B 151 µs, pre without B 125, main 131).
    - 64 MiB O_DIRECT kept main's tail.
    - All of fsync's blocked time was `folio_wait_writeback`, with no inode lock and no log force.
- **Decided:**
  - #1646 (C and B) is closed as superseded.
  - #1621's growth half is fixed by D157's amendment instead: `wal_preallocate`, on in `phdb serve` (ICR 0130).
  - Part B (#1633) stays a draft until g58 and isn't part of this fix.
  - The idea worth keeping is C's write-back per chunk (`File::submit_writeback`), in case in-run prep ever comes back.
- **Still open:** g52 also found the rest of #1621's tail. With no prep in the window, Mutates over 10 ms persist, and at long retention put p99 grows with run time. g58 is tracing it. If flush and compaction bursts in the device queue are the cause, a background write cap (issue option 3; Part B's mechanism, tuned first: g40 measured ycsb-a and ycsb-f p99.9 +50–80%) comes back as its own PR.
- **Part A** isn't built. Whether #1621 still needs it waits on g58 too.

**Amendment 3 (coordinator, 2026-11-10): Part A was built as [D324](#d324), with direct (`O_DIRECT`) record writes, and isn't shipped.** It removed the tail-page waits, but making each commit wait for its direct write before becoming visible cost more. #1621's remaining tail goes to 1.3.0 (#1708).

<a id="d320"></a>
## D320 — a change-feed reader's read-ahead is capped by a key cutoff, not by stopping streams (feed1248, design; coordinator, 2026-11-09; engine, #1598)

**Problem.** A `FeedReader` read every stream to its end on each pass and kept every record it hadn't delivered. A consumer that fell behind kept its whole backlog decoded in memory (278,287 entries in one `phdb serve` hub, #1397 ticket 5).

**A stream isn't in key order,** so a reader can't stop a stream early. A Single is keyed by its seqno and a cross-shard commit by its Decision's apply seqno. The coordinator reserves the apply seqno when it decides and queues the DECISION. The next group's Singles get their seqnos when the group forms, so they are larger, but the Singles queued before the DECISION are logged ahead of it. The inversion stays within one group, and group boundaries aren't visible in the WAL. So "every record after this point has a key above k" can't be known from a stream alone.

**Decided (PR 1).** Each pass still reads every stream to its readable end (M1 and rule C are unchanged), but keeps only records with keys at or below a cutoff **C**:
- **The budget:** 64 MiB of decoded changes (an engine constant, no public knob), counted over `ready` and `held`.
- **Eviction:** past the budget, the largest keys go first, and C falls below each one.
  - A held share counts at its id + 1, a lower bound for its round's apply seqno (the allocator reserves the id first). It goes with every share of its round.
  - A decided round goes with its shares.
- **Passing over:** a record past C is passed over after its header, with its mutations never filtered or copied. A Prepare with id ≥ C is passed over too.
  - A Decision past C passes its round over: its shares are dropped and any read later in the pass are passed over. Leaving them held would let rule C drop them as aborted, and the Decision read after the rewind would then expire the feed.
- **Delivery and position** go up to min(F, C), and so does a feed of every table's catalog event.
- **The rewind:** once the frontier is past C and nothing is kept below it, the reader reads every stream again from its hint. That's the earliest record not delivered, kept or passed over, the same hint a token carries, so the rewind is a resume from the reader's own token.
- **Liveness:** a pass that leaves nothing to deliver below a cutoff under the frontier rewinds at once with twice the budget, and a delivery restores the budget. (Only the shares of rounds in flight around the next commit can fill the budget that way.) `Pending` still means every commit up to the frontier was delivered.
- **The bound:** the reader keeps at most its budget, plus about twice the in-flight cross-shard shares, plus one commit.
- **The cost:** a reader that stays a backlog B behind re-reads B (frames and headers only) once per budget delivered.
- **Reader processes** (`ReadTable::feed`) run the same passes, so the cap applies there too.
- **Retention (simp724's N2 on #1622):** retention follows bytes and age, not subscribers. A capped reader's margin is its hint, as for a token resume: a record it evicted has to be read again from the log. So a rewind can expire a feed that, uncapped, would still hold that record in memory. The guide says so under "When a feed expires".
- **What the reader remembers between rewinds (simp724's S1 on #1622):** only the passed-over rounds with ids below C, the rounds in flight across C. A share with a larger id is passed over by its id, and C only falls.
- **`read_through`** is still set after every pass, capped or not. `position()` and the idle fast path take the min with C, and a rewind clears it.
- **Shares of delivered rounds** that a rewind re-reads without their Decision are never evicted (simp724's N1). Evicting one would put C at or below `delivered` for nothing; rule C drops it.

**Deferred (PR 2): not needed (coordinator, 2026-11-09, on perf287's ticket 5 re-run, #1598).** The option: the writer would log a group's DECISIONs ahead of its Singles, which puts each stream in key order. Each stream could then stop at its first key past C, which removes the re-reads. Older builds' segments aren't in that order, so it would need a per-session marker (a FORMAT and ICR line). The AX102 run (#1397 ticket 5; main 6aca49f1 against d3378ff8, the full table ×2) showed it isn't worth that:
- **16 hubs × 16 subscribers,** the scenario that falls behind:
  - `phdb` peak RSS fell from 8.9–15.9 GB to 4.7–5.1 GB, and no longer depends on how far the run falls behind;
  - each subscriber got 1.3–2.6× more events;
  - server CPU per put rose 5–6% (180 → 186–191 µs). That's the re-read cost, and all PR 2 could save.
- **Every other scenario** (0, 1, 16 and 256 subscribers, and tiny) was level between the arms.
- **The memory left** isn't the readers'. 16 hubs × 64 MiB of read-ahead, the hubs' rings (`--feed-ring-bytes`, 256 MiB in all) and the h2 buffers come to about 1.4 GB of the 4.7 GB. A heap profile of a 16 × 16 run would name the rest.

Revisit PR 2 only if a profile shows the re-reads costing more than that.

**Amendment, 2026-11-09: the budget counts what's allocated (#1637).** perf287's heap profile of the 16 × 16 run found the readers holding about 2.5–3× what the cap counted. A single-mutation commit was counted at about 270 B but held about 700–800 B: a `Vec` of mutations grown to four, three allocations per mutation (row, qualifier, value), and its `ready` node.
- **Packed:** a record's followed mutations are now packed into two allocations of exactly their size. One holds the fixed fields; the other holds the rows, qualifiers and values back to back. A first pass over the batch sizes them and a second fills them, so no scratch buffer outlives a read (one would keep the largest record's size, uncounted: simp724's S1 on #1667).
- **One entry per share:** a held PREPARE is one entry keyed by (round id, stream), with no per-round `Vec`. A round's shares therefore come out in stream order, not read order; two shares never hold the same cell, so a subscriber sees no difference.
- **The count:** each record's map entry (with its `starts` entry, twice over for a half-full B-tree node) plus its allocations, each rounded to a 16-byte size class.
- **Measured:** a counting-allocator test holds what's kept to within 1.25× of the count (`tests/feed_memory.rs`: 0.93×, where main was 2.6×). The same backlog takes about half the memory it did. "Allocated" here is requested bytes: the allocator's own chunk overhead (glibc adds 8 B per chunk, with a 32 B minimum) is on top, a little for a record's two small allocations.
- **The cost:** delivery copies each change's bytes out of the pack, where it used to move the vectors. That's one copy of what's delivered; a record read is copied once, from the log into its pack. CPU per put on the 16 × 16 run isn't measured yet; perf287's re-run after this lands gives it.

**Amendment, 2026-11-14: a capped reader jumps what it would only pass over again (coordinator, #1827; recorded in `.coord/numbers.md`, no new D).** The 1.2.0 audit found PR 1's re-read superlinear for a drain from the oldest commit with small commits. After a rewind, a pass stepped through every record from its hint to each stream's end, checking its frames and decoding it, even the records it then passed over. Passes go as the backlog over the budget, so the drain went as the backlog squared: with 64-byte commits, 128 MiB drained at 220 MiB/s but 1 GiB at 106 MiB/s, on a Mac.
- **The skip index:** while a reader is capped, each stream records the records it reads at its indexed end in chunks.
  - **A chunk** is up to a sixteenth of the base budget of log (1 MiB at the default), never across a segment. It's keyed by the cursor's position just before its first record.
  - **Each chunk keeps** its first record's start, its end, its segment's session, and the lowest key any record in it can matter at, by `read_one`'s tests for passing a record over:
    - a Single counts at its seqno;
    - a Prepare counts at its round id + 1;
    - **a Decision counts at its round id + 1, not its apply seqno.** Passing a Decision over drops its round's held shares, which matters only for a round whose id is under the cutoff. A chunk keyed that way is never jumped while one of its round's shares may be held. Otherwise rule C would drop the share as aborted, and the Decision read after the rewind would expire the feed as a gap.
- **The jump:** a later pass that finds its cursor at a chunk (at its key, or at its first record's start, where a rewind reopens a cursor) whose lowest key is past the cutoff C jumps it whole, with `FeedCursor::skip_to`. That reads nothing unless the target segment is missing from the headers as last read.
  - It leaves the hint at the chunk's start and raises the session. Passing each record over would do the same.
  - C is at least `delivered`, so a jumped record is never one at or below it, and the `delivered_end` and gap paths are never bypassed.
  - No jump happens while a token's delivered records must still be reached.
  - A jump into a recycled segment expires the feed for retention, as a step into one does.
- **Unchanged:** M1, rule C (every stream is still read to its end, and the tail past the index is always stepped), tokens and hints, `read_through`, the liveness doubling and the budget.
- **Lifetime:** a reader that keeps up is never capped and builds nothing. A rewind drops the chunks with a record before its hint. A pass that reads to the end without passing anything over drops the indexes.
- **The bound (perf2's S1 on #1922):** a stream's index holds at most 4,096 chunks, under 64 B each with the map's overhead: about 256 KiB per stream per capped reader, outside the budget, whatever the retention.
  - **Past the cap:** adjacent chunks of one segment are merged pairwise. A merged chunk's lowest key is the lower of the two, so a jump over it is exact, and it still never crosses a segment.
  - **If nothing can merge** (every chunk alone in its segment), the newest chunk goes, and the index stops growing until a rewind trims it. The tail past it is stepped, as without an index.
  - **The cost of coarser chunks:** more records a pass in the chunk straddling the cutoff. `it::feed_reader`'s 43,200-record drain at the cap took 3.8 record steps a record.
- **The cost:** each record is stepped about once to index it, once to deliver it, and in a bounded slice per pass: the chunk straddling the cutoff on each stream, and what the first stream kept before the others lowered the cutoff. `it::feed_reader`'s 7,200-record drain, at 125 passes, went from 453,576 record steps (63 a record) to 21,157 (2.9). The drain is linear, apart from O(1) per jumped chunk per pass.
- **PR 2 (the writer logs a group's DECISIONs ahead of its Singles) is dropped.** It needed a FORMAT line and an ICR, touched every cross-shard commit, and wouldn't help segments already retained from older builds.

<a id="d321"></a>
## D321 — Caller-runs: an opt-in commit mode in which a committing thread runs its idle shard's turn (owner decision, 2026-11-09; simp724; runtime, engine, pigeonhole, #1176, #1502, ICR 0128) · amends D198 decision 2 and spec.md's thread-per-core rule

**Why.** D198 decision 2 kept C2 (combining: the committing thread runs its idle shard) back until C1, the adaptive spin, was shown not to be enough. #1460's sparse-wide put p99.9 stayed about 25× RocksDB's under C1. The cause was clients' messages waiting in the inbox behind pinned drivers that couldn't get their CPU: 52–71% of the tail, with the hand-back another 21–38% (#1176 note rev 3, c6640816278). #1502 built C2 behind an option that is off by default. perf287 measured it at full scale on the AX102 (Phase A, Phase B, and the re-run on 151c6b25, c6737536849), and the evaluation (#1176 c6737559314) went to the owner.

**What it measured (Buffered, contended 16 threads, main → caller-runs):**
- **Wins:**
  - put p99.9 falls where the pinned driver's scheduling was the tail: sparse-wide 473 → 94 µs, ycsb-e 1835 → 241 µs;
  - ycsb-a-16k +13% and sparse-wide-deletes +11% throughput;
  - Phase A cut #1460's gap to RocksDB from about 25× to about 4×.
- **Losses:**
  - counters −18%, ycsb-a and its variants −9 to −11%, short-op put p99 +20–40%;
  - skewed-multi-shard fails the 1.5×-of-RocksDB target in all four all-uring runs (1.28–1.39× throughput, 1.56–1.76× p99). A client holding a hot shard's run token makes every other client of that shard queue behind its turn.
- **Default durability (`GroupSync`)** never engages it: 0 caller turns on every row.

**Owner decision: caller-runs ships as an opt-in, off by default.** `Options::caller_runs(true)` (`EngineOptions::caller_runs`, ICR 0128) turns it on. It's for applications with `Buffered` or `None` writes and large values or wide rows, that care about put p99.9 more than throughput. It is not a default on any profile.

**The mode:**
- **What a caller may run:** only a single-shard `Buffered`/`None` commit with no predicate, validation, retry or `Returning`. While such a commit's wait spins (D198 C1), every 32 polls it tries the shard's **run token**. If no thread holds the token and the driver hasn't asked for it, it runs one turn of the shard on its own thread.
- **A caller's turn:**
  - up to 8 queued messages the handler allows, foreground only (no background slices, timers or I/O ring: its I/O completes inline);
  - it ends once its own commit is answered;
  - it stops at the first message it may not run, which the driver then runs first, so order holds.
  - Everything else stays the driver's: cross-shard rounds, durable commits, flushes and maintenance.
- **The run token:**
  - a per-shard mutex taken only with `try_lock`, with an advisory run word on its own cache line. It's the outermost entry in the lock order and is never held across a wait on another shard (concurrency.md, item 17).
  - A driver that finds the token held marks the shard skipped and fences. The caller's release fences and reads that mark, then wakes the driver: a Dekker pair, modelled under loom, so a message queued during a caller's turn always reaches a driver.
  - Only a driver take that looks at the shard clears the mark (#1502's box lost wake, cee63c6e).
  - With caller-runs on, a driver's untimed park has a 100 ms backstop. `Metrics::caller_backstop_wakes` counts the lost wakes it recovers. It's 0 on every box row since cee63c6e, and the tests fail on any.
- **Engine-owned mode only.** An application-owned shard's loop is the application's.
- **Removed with the decision:** the evaluation's scaffolding, the `caller_spin_extend` arm (C1) and the `caller-stats` features.
- **The guide** (`docs/guide/performance.md`) says when to turn it on and what it costs.

**Zero off-cost by type (the evaluation's condition (b)).** With caller-runs off, nothing of it runs and almost nothing of it is compiled into the default paths:
- **The drivers:** they hold their shards as plain `ShardCore`s, chosen when the runtime starts by a type parameter on the driver loop (`DriverShard`). The loop is main's: no token, skip mark, backstop or branch on the option.
- **A blocking commit's wait:** it tests the option once, on its spinning path only. The caller path is a separate, `#[cold]` function.
- **Submit and the turn's drain:** they're main's. The work hint, the turn count and the caller entries live in the run token's cell and the engine's `Shared::callers`, not on the inbox or the wakeup signal.
- **x86 callgrind** on the PR confirms the instruction ceilings (D193, D195) hold.

**What it amends:**
- **D198 decision 2:** C2 is built, as this opt-in. The evidence went to the owner as decision 2 required, and the default stays C1.
- **spec.md's "every write executes on exactly one pinned shard thread":** with caller-runs on, a shard's turn may run on a committing client's thread. It's still one thread at a time per shard (the run token), and the shard's state is still touched by no other thread. The spec says so where it states the rule.

**Not done, for a later decision:**
- **A hot-shard caller cap:** a caller doesn't take the token while other clients are queued on that shard. That's the fix skewed-multi-shard would need before any default-on.
- **`GroupSync`:** extending caller-runs to it was refused in v1.
- **#1460** closes as "use caller-runs for this workload".

<a id="d322"></a>
## D322 — the `phdb` binaries use jemalloc; the library stays allocator-agnostic (perf287, design; owner, 2026-11-10; cli, #1558)

**Problem.** On the AX102 (main c9e402f9, full scale, two runs per arm), swapping glibc 2.39's malloc moved throughput a long way on read-heavy rows:

| row | glibc | jemalloc 5.3 | mimalloc 2.1 | glibc, larger tcache |
|---|---|---|---|---|
| ycsb-c, 32 threads | 3.36–3.38M | 4.01–4.12M (+21%) | 4.36–4.44M (+31%) | 2.89–3.09M (−10%) |
| sparse-wide, 16 Buffered | 100–110K | 118–121K (+13%) | 98–100K (−5%) | level |
| ycsb-a, 16 Buffered | 1.56–1.58M | 1.69–1.72M (+9%) | 1.68M (+7%) | level |

jemalloc's peak RSS was 0–20% higher. #1537's futex profile had found glibc's arena-lock waits on the read path, but they are well under 1% of thread time. Most of the cost is glibc's own fast paths and its cross-thread frees: blocks evicted, rows and batches dropped on another thread.

**Decided.**
- **The `phdb` binary** (CLI, `serve`, `mcp`) sets jemalloc (`tikv-jemallocator`) as its global allocator. It's a default feature of `pigeonhole-cli`, `jemalloc`, on every target but Windows, which keeps the system allocator. Building it needs a C compiler and `make`; `--no-default-features --features embed` leaves it out.
- **The library crates choose no allocator.** An embedding application picks its own, and the guide's "Allocator" section (performance.md) gives the numbers and how.
- **The gate's `phdb-bench` stays on the system allocator,** since that's what an embedding application gets by default. A jemalloc row is reported once per gate, as information.
- **Not glibc tunables** (measured worse), and **not an allocator inside the engine** (a per-thread arena): the engine's own buffer reuse (#1558's items 1–3: presized row buffers, recycled row buffers on the reading thread, the scan's current-row buffers kept across rows) helps every application on any allocator, and comes next.

**Note for the serve benches:** `serve_feed_load` and `serve_read_load` run the `phdb` binary, so from this change on their server side runs on jemalloc. Compare their results only with runs from builds on the same side of it.


<a id="d323"></a>
## D323 — `phdb serve`'s `/metrics` carries the engine's metrics under D316's names, through a backend-neutral `pigeonhole-otel` collector (cli692, design; coordinator, 2026-11-10; cli, otel, D313 ticket 9, ICR 0131)

**Problem.** `phdb serve`'s `/metrics` had the server's own metrics: requests, durations, sessions, connections, shedding, feed hubs, bulk loads and the replica. Of the engine's, it had only `async_sync_reads`. An operator couldn't see a write stall, compaction debt, the caches, the file or a recovery. Those are D316's metrics, which `pigeonhole-otel` maps and carries, but only onto an application's OpenTelemetry `Meter`.

**Decided (option B of ticket 9's plan).**
- **`pigeonhole-otel` gains a `Collector` (ICR 0131):** the same metric table and the same reading as `register`, as plain points or as Prometheus text under `MetricInfo::prometheus_name`'s names. One table and one reading serve both outputs, so the names can't drift. A test checks the text against `opentelemetry-prometheus`'s for the same database.
- **`phdb serve`** holds a collector for its database, and `/metrics` and `Admin.Metrics` append its text after the server's own. Its counters stay monotonic across an automatic recovery and a replica's re-bootstrap: the engine's generation moves, and the collector carries.
- **`pigeonhole_async_sync_reads_total`** now comes from the table, under the same name, with the `pigeonhole_db_name` label.
- **The cost:** the `opentelemetry` API crate (no SDK) enters the `serve` build through `pigeonhole-otel`.

**Rejected.**
- **(A) `opentelemetry_sdk` and `opentelemetry-prometheus` in serve:** the names would match by construction, but it brings an SDK and the `prometheus` crate into every serve build, with a second registry beside serve's own metrics.
- **(C) hand-rendering the engine's metrics in serve:** a second copy of D316's mapping and carry logic, which would drift.

**Also under ICR 0131 (ticket 9b):** `phdb serve --affinity on|off`, documented, default `on`. It's for operators on shared hosts, and for R1's acceptance run (the serve bench's p99 and p99.9 with and without the mask).

<a id="d324"></a>
## D324 — GroupSync WAL record writes through direct I/O: built and measured, not shipped (perf2, design; coordinator, 2026-11-10; reviewed by perf287; wal, engine, pigeonhole, #1621, #1705) · D319 Part A

**Status: not shipped.** #1705 built it, g71a and g71c measured it, and the coordinator closed it unmerged on 2026-11-10. This record keeps the design and the reason, so it isn't rebuilt as it was.

**Problem (#1621's second cause, g66).** A GroupSync commit's record write was a buffered `pwrite` on the shard's driver. The previous group's `fdatasync`, run by an io_uring worker, holds the WAL's last page's folio lock while `iomap_writepage_map` submits its bio into a deep device queue. The next group's `pwrite` rewrites that page, so it waited in `iomap_write_begin → __filemap_get_folio`. That came to 350–390 ms of driver time a minute, and about 200 driver `pwrite`s ≥ 5 ms a session. Their count correlated with slow puts at r = +0.71/+0.65. With #1681's open-time ring (g69), 104/94 remained.

**What was built (#1705).**
- On Linux, with a `GroupSync` or `Sync` writer default, a stream wrote its records through an `O_DIRECT` handle. Each write was whole aligned blocks from an in-memory image of the tail, padded with zeros.
- One write was in flight per stream, with later bytes coalesced. `Wal::written` moved when a write completed. Syncs were chained after the writes.
- The 32 KiB header frame stayed a buffered write.
- In the engine, a group stayed unwritten until `ShardMsg::WriteDone`, which made it visible (D227) and resolved it if it needed no sync. A Buffered PREPARE voted then, not at its append (D279).
- There was no format change and no public option.

**Measured (perf287's box, g69's session, base d12e10537).**
- g71a, the functional check: 4 `O_DIRECT` `-wal-` fds against 0 on base. Driver `pwrite`s ≥ 5 ms went from 119/105 to **0/0**. CPU per Mutate was level, and dmesg showed no invalidation failures.
- But serve Mutate p50 went from 150–156 to 178–186 µs, and p99 was worse in every row. Rows 1–10 went from 0.23–5.6 ms to 1.8–17.8 ms, and rows 11–16 from 5–19 ms to 12–41 ms.
- g71c (#1621, comment 6783827432) showed the I/O itself was fast:
  - writes took 16–32 µs (87%);
  - fsync took 4–16 µs (base 16–64);
  - unwritten-extent conversions were 26 in 60 s, since only a fresh store's open-time slot is fallocated;
  - the dio completion's kworker hop cost 1–8 µs;
  - commit resolution was faster at p50 (66 against 98 µs).

**Why not shipped.** The cost is visibility. A buffered `pwrite` counts as written when it returns. A direct write counts only once it completes and the shard has handled `WriteDone`. Visibility is global, so every commit waits for the slowest shard's write plus its next driver loop. That's #717's cross-shard tail on every commit.

**Rejected follow-ups.**
- *Counting a write as done at submission.* Not crash-safe. Commits share the last block, so overlapping direct writes to it can land in either order, and io_uring's teardown can cancel queued writes when the process dies. Padding each group to a block would be a format change with large WAL space costs.
- *Per-shard visibility.* That's #717 (b2), which is shelved.

**Instead.** #1681's preallocation stays for 1.2.0. #1621's remaining stall goes to 1.3.0 as #1708: stay buffered, and start a fresh page while a sync is in flight. That's a design note first, since it raises format, space and replay questions.

<a id="d325"></a>
## D325 — Every-table feed tokens carry the catalog's table-id set and id counters (token version 3) (perf2, design; owner, 2026-11-13; feed, engine, pigeonhole, #1853, ICR 0136) · D315

**Problem (#1853).** A 1.1.x session after a rollback from 1.2 records no catalog change in the feed. Its Session and Root entries are byte-identical to 1.2's. Back on 1.2, a feed of every table resumed from an earlier token delivers the commits without the create, the added family or the drop. A replica following that feed either refuses a commit for ever or falls silently behind its primary. Nothing 1.2.0 writes records what the catalog was at a token's position, so no check can decide it for a 1.2.0 token. #1857 (1.2.1) catches what it can without that record: a commit to a dropped table, and a replica's refused apply.

**Decision.** A token of a feed of every table gets a new layout, version 3. It is version 2's layout followed by 16 bytes, all little-endian:
- `tables`: an order-independent hash of the catalog's set of table ids at the token's position. It is the wrapping sum of xxh3-64 over each id's four bytes, so the reader can add and remove ids as catalog changes pass.
- `next_table` (u32) and `next_family` (u32): the catalog's id counters at that position.

**Why these three are enough.** The catalog changes a feed records are a table created with its families, a family added, and a table dropped (D315).
- Ids are never reused, and the counters only rise. So a table created or a family added without a record always leaves a counter above what the recorded changes account for.
- A drop without a record leaves the id set different.
- A drop's Catalog entry carries its table id but not its families' names. An id set can be worked back from that entry; a digest of names couldn't.

**On resume** (a version 3 token):
1. The reader takes the live catalog's table ids and counters.
2. It works back through the rooted Catalog entries the history holds after the token's catalog position: a create removes its id, a drop restores its id.
3. If the result's hash isn't the token's `tables`, the resume answers `FeedExpired`. It also expires if a live counter isn't what the token's value and the recorded creates and added families account for: the larger of the token's value and one past the largest id they carry.
4. While delivering, the reader applies each catalog change to its set and counters, so every token it hands out carries its own position's values.

**What "the start" is.** The reference is the token's own last catalog change (`catalog_seq`): its model holds the changes up to it and none after. A change after it that the token's bound passes over is compared as after the start, then put in. That's a change appended after the token was taken, while its commit was already below the bound (simp724's F1 race on #1515). The view a start sees can lag the sidecar too: a reader process's view, or a change appended but not yet published. So changes before the start that the view doesn't reflect yet are put in, and changes after it are taken out only while the view reflects them, a prefix in order (`reflects`, D315).

A version 2 token (minted by 1.2.x) is resumed as before, with #1857's guard only. A non-token start has no claimed catalog, so the reader takes the live catalog as its reference: a start sees nothing that came before it.

**Across versions.**
- 1.2.0 refuses a version 3 token (`InvalidArgument`, "not a change feed token"). After a rollback from 1.3 to 1.2.0, start feeds of every table again. The upgrade note says so.
- **1.2.1 accepts a version 3 token** and resumes it as version 2, ignoring the 16 bytes: the owner's rule of 2026-11-13, so a rollback from 1.3 to 1.2.1 keeps its feeds. A token 1.2.1 then hands out is version 2. Back on 1.3, such a token has #1857's guard only.
- Per-table tokens (version 1) don't change.
- The sidecar doesn't change. A new entry type would have ended every feed's history on 1.2.x, and a longer Session entry is `Corrupt` there.

**Rejected.**
- *A digest of names and families.* It can't be worked back through a drop, whose entry doesn't name the dropped table's families.
- *A per-session baseline in the sidecar.* A new entry type is `Unknown` to 1.2.x, and ends the history of every feed, per-table ones included.
- *A 1.1.x patch marking catalog-changing roots.* 1.1.3 is already shipped, and a rollback to it is what this decision has to survive.

**Owner's approval (2026-11-13).** Yes to the version 3 layout in 1.3.0, with the upgrade note saying a 1.3 every-table token is `InvalidArgument` on 1.2.0. 1.2.1 ships #1857, plus the parse of version 3 once its layout is settled on main.

<a id="d326"></a>
## D326 — Cluster partitions serve under leases: a majority of the map's nodes grant each partition for L on their own clocks (simp724, design; owner, 2026-11-14; reviewed by audit120 and feed1248; cli, #1829, #1760, ICR 0117) · D317 rule 3

**Problem.** After #1899, a partition is confirmed once a majority of the map's nodes hold a map naming its node (D317 amendment 3), and a confirm is permanent while the node runs. An owner cut off from the majority keeps serving what it confirmed. If the operator relocates the partition without it (`relocate --old-unreachable`, or a forced map), both copies take writes. The owner's rule (2026-11-14): an old owner cut off from the majority must not keep serving, and this lands before the fence work ships in 1.3.0.

**Decision: a confirm becomes a lease.**
- **Grants.** A node's lease round (`Cluster.Lease`, ICR 0117) asks every node of its map that holds that map, itself included, for a grant of the partitions it serves at their epochs. A grantor grants only at its own map's version, only what that map gives the asker, for `--cluster-lease-ms` (L, default 10 s) from receipt on its own clock. A grant replaces the asker's last one, and a request older than the last one taken from the same start of the asker is ignored; a request from another start (a random id per start) replaces it whatever its round.
- **One L for the cluster (audit120's M1).** The bound below needs the holder's L to be no longer than any grantor's, so a grantor refuses a request whose L isn't its own, naming both.
- **The withheld vote.** While a grantor's grant of P to one node is live, it withholds P from every other node, and says how long is left. Majorities intersect, so no second node gathers one while the first's lease runs.
- **The holder.** It takes `t0`, its clock before the round's first request. Once a majority of the map's nodes grant P (and hold the round's map, as #1899 counts), P's lease runs until `t0 + L·(1−ρ)/(1+ρ)` on its clock, with ρ = 1% each clock's drift against real time. Each grantor received the request at or after `t0` and counts L on a clock no faster than `1+ρ`; the holder counts on one no slower than `1−ρ`. So the holder stops, in real time, before the earliest grant it relied on.
- **Renewal.** A round every L/3, timed from the last round's start, for the node's life. A round asks for leases only from the nodes that answered its map fetch, so a node that's down costs it one push timeout. `--cluster-lease-ms` is refused below 3 × `--cluster-push-timeout-ms`.
- **What serving means.**
  - A write is admitted only with a live lease and no operator's fence, and is checked again once its commit returns: past the lease's end it answers `OutcomeUnknown`.
  - A read (and a transaction's or snapshot's start) needs a live lease, checked again once it has its snapshot (audit120's S3), else `PartitionUnavailable`.
  - A feed's subscribe isn't read-gated; D326 PR 2 gates its delivery (feed1248's F1–F5).
- **The clock** counts time the machine was suspended (`pigeonhole_io::sys::boot_clock_ns`: `CLOCK_BOOTTIME` on Linux, `CLOCK_MONOTONIC_RAW` on macOS, which is `mach_continuous_time` and which no NTP or `adjtime` slews (audit120 on #1905), and `QueryInterruptTime` on Windows). std's `Instant` stops during a suspend on Linux and macOS, and a holder suspended past its lease would wake believing it live. macOS's `CLOCK_MONOTONIC` counts sleep too, but it is the wall clock less the boot time, so `adjtime` slews it by up to about 0.55%, more than half of ρ.
- **The start grace.** Grants live in memory, so a node that starts grants nothing for `L·(1+ρ)`, its own vote included. A grant made just before it stopped was to a holder whose round started before, which stops within `L/(1+ρ)` of real time after; `L·(1+ρ)` on this clock is at least L. There's no exemption for a map that names one node: a forced map that dropped the others clears `previous_nodes`, so nothing tells such a node from one that was always alone (audit120's S4).
- **A map that moves P away** ends its lease at once, after the install publishes the map; a round sets a lease only while the node's map is still the round's, under the same lock (audit120's S1).
- **`unfence --force`** lifts only the operator's fence. It never gives a lease (the owner's call).
- **Backups aren't gated:** an operator's copy of a fenced or lease-less partition is wanted.
- **A node change (F4's timed half, audit120's L1).** After a node change reaches a majority of both node sets, the writer takes no further change until `L·(1+ρ)` after it saw that: the nodes before may hold grants at the old version that the nodes after never saw. Recomputed, never remembered: a writer that restarts, or another that takes over, counts from its own check.

- **Amendment 1, a rolling upgrade from 1.2 (#2047, feed1248's find).** A 1.2 node has no `Cluster.Lease` and answers it `Unimplemented`; counted as nothing, the first node upgraded in a three-node cluster would serve nothing until a second runs 1.3. So a lease round counts a peer that answered its map fetch with the round's map (or took its push), then answers the lease request `Unimplemented`, and whose `Status`, asked then, lacks the `leases` feature (a 1.2 node; every 1.3 node reports it), as granting every partition asked. A peer that reports `leases` but answers `Unimplemented` (a 1.3 node behind a proxy that doesn't route `Cluster.Lease`: an HTTP 404 reads as `Unimplemented`) counts as nothing, and is logged as such once, since counting it would overlap its real grant to an old owner (audit120's S1 on #2048). Only that answer from a 1.2 node counts so: a peer that times out, can't be reached, or refuses for any other reason counts as nothing, as before, so a cut-off node still stops within L. While any node runs 1.2 the guarantee is D317 rule 3's, which 1.2 gives (a 1.2 node withholds nothing, so the withheld vote's exclusion holds only among the 1.3 grantors), bounded now by L rather than by the node's life. It is never weaker than 1.2's. `Cluster.Release` answered `Unimplemented` isn't logged. The node logs once per such peer. Rejected: documenting an upgrade order instead. Every order leaves the first node upgraded serving nothing (with three nodes) until the second is, unless its partitions are moved off first.

**What it costs.**
- One clock read and two atomic loads per write and per read on a cluster partition; nothing on a single node.
- A cut-off owner stops within L. A relocate's new owner waits for the old owner's grants to run out (up to L). A planned move's doesn't: the old owner releases its grants when it closes the partition (`Cluster.Release`, D326 PR 2), and a release from an earlier start of the node, or an older round, is ignored, so it never ends a live grant.
- **Feeds (D326 PR 2, feed1248's F1–F5).** A subscribe isn't a read for the gate. A partition's feed components deliver only under its lease: without one since it opened, they wait while the node's last round reached a majority; once the lease lapses or a round misses a majority, they end with `PartitionUnavailable` (a quiet one at the lease's end), and new subscribes there are refused. The check is in each component's events, one clock read per event, so a single node pays nothing.
- A whole cluster restarting serves about L later than before.
- **Two nodes:** a majority is both, so with one down the other stops serving within L (the owner accepted this). Run three nodes, or a single node.

**Rejected.**
- *Synchronized wall clocks.* Every comparison is on one node's own clock; only the rate drift is assumed.
- *Grants per partition.* One round per node every L/3 covers all its partitions.
- *`unfence --force` granting a lease.* That is exactly the cut-off owner the owner rules out. A minority's recovery is `set-map --force` to a map without the lost nodes.
- *A flag to keep 1.2's two-node behaviour.* It would be the same cut-off owner.

**Owner's approval (2026-11-14).** Leases required before the fence work ships in 1.3.0, with both effects: `unfence --force` no longer overrides the majority, and a two-node cluster stops serving within L when a node is down.

<a id="d327"></a>
## D327 — WAL pad fragments: at GroupSync, the next group starts on a fresh page while a sync holds the tail (perf2, design; owner, 2026-11-14; wal, format, engine, #1708, #1621, ICR 0137) · D324 · **SHELVED 2026-11-15** (the writer; the format stays reserved)

**Problem (#1621's residue after #1681, #1708).** At GroupSync a group's buffered `pwrite` ends partway into a page. The group's `fdatasync`, on an io_uring worker, locks that page's folio while it submits the page's writeback into a deep queue. The next group's `pwrite` starts in the same page, so it waits in `iomap_write_begin → folio_wait_bit_common` until that submit returns. g69 counted 104/94 driver pwrites ≥ 5 ms, mostly in a sustained session's tail. D324 removed the waits with direct writes but cost more than it saved, and was not shipped.

**Decision.** Stay buffered, and never append into a page a sync of this stream is writing back. While such a sync is in flight and the append position is partway into an alignment unit U, the writer puts a **Pad fragment** before the next record, in the same write, so the record starts on the next multiple of U. Nothing else changes: visibility stays at `pwrite` return (D227), durability at sync completion, and the group-commit order and LSN arithmetic as they are.

**Format** (FORMAT §10.2, §8.2):
- **Fragment type 5, Pad.** A fragment header like any other (CRC, the segment's epoch, `len`), with `len` zero bytes of payload under the CRC. It sits only between records: written only directly before a record's first fragment, in the same buffer, so it is never the last thing written. U is a power of two from 32 bytes to a frame, so a pad never crosses a frame and its `len` fits.
- **Replay steps over it** and leaves the stop offset where it was. The stop stays the end of the last complete record, so `prev_end`, and rules 1 and 2 of §10.1, don't change. A torn pad, or an intact pad whose record is torn, stops where the record before it ended, the same answer as any torn tail. A pad inside a First…Last sequence is out of sequence and stops the data.
- **`incompat` bit 1, sticky.** Set in both superblock pages at the first open that enables padding, before any WAL write; never cleared, because retained feed segments (D310) keep pads long after a checkpoint. A build without D327 refuses the file at open, and refuses an intact type 5 fragment anyway (#496). The segment header's `features` field isn't used: the superblock bit refuses the database before any segment is read.

**Rejected** (the design note's §2.2):
- *A record replay ignores, such as an empty Batch.* It burns a seqno (D26), and every older build's replay and feed would have to be proved to treat it as a no-op.
- *A replay rule that skips zeros to the next boundary.* It changes what a torn tail means for every segment, and an older build would read the gap as the end of the log, dropping data silently.

**Delivery, in order:**
1. **The format and replay** (this record's first PR): the fragment type, the decoder, `FrameEncoder::pad`, the known bit, and `phdb check`'s scan for records after a stop stepping over pads. Nothing writes a pad yet.
2. **The writer, behind an option** (ICR 0137, off by default): pads only at GroupSync and Sync streams with a sync of the stream in flight over the tail, at most one pad per sync; the open that enables it sets the bit. Its crash tests (a torn pad, a pad's page lost but the record's kept, a pad never last before a rollover) come with it.
3. **A box A/B on g69's session** (perf287), which decides the default and U (measured from the waited folios' order on xfs; a frame if that is unclear).

**Acceptance (owner, 2026-11-14).** WAL bytes at most 1.2× on g69's session and the ycsb rows; `Buffered` unchanged; and the A/B shows the tail-page waits gone.

**Shelved (2026-11-15, coordinator; the owner is told with #1708's outcome).** The writer (step 2, #1929) is not merged and ICR 0137 is withdrawn. The format and replay (step 1, #1925) stay: `incompat` bit 1 and fragment type 5 remain reserved for pads, the reader still steps over an intact pad, and no build sets the bit.
- **g112** (#1929 at d4b6e3b7d, g69's session) failed the acceptance:
  - **Bytes:** WAL bytes were 10.3× at U = 4096 and 82× at 32768. At that load a sync is always in flight and a group is about 1.1 puts, so nearly every group padded, by half a unit on average. (The writer padded each group's first record while any sync of the stream was in flight, not once per sync as step 2 said.)
  - **Stalls:** driver pwrites ≥ 5 ms were within spread at 4096 and 50% higher at 32768, and put p99 was no better.
  - **ycsb rows:** passed (1.01–1.14×).
- **g116 and g117** (unpadded) placed the stalls. All 84 driver pwrites ≥ 5 ms were on WAL files, and 98.9% of their time was blocked in `folio_wait_bit_common` under `iomap_write_begin`. That is a wait on a page-cache folio's lock: not `PG_writeback`, not writeback throttling (wbt) inside the pwrite, and not CPU.
  - **Who holds the lock:** the in-flight `fdatasync`'s writeback walk locks each dirty folio it reaches while it builds and submits the bio. It reaches every dirty page of the file, including those dirtied after the sync was submitted, not only the page holding the sync's target. So a pad moves a group to fresh pages that the same walk then locks, and the Problem paragraph's premise (only the tail page is at risk) does not hold.
  - **Why the hold lasts milliseconds** (inferred): submit_bio blocks in the block layer's wbt throttle with the folio still locked. g116 counted about 22M `rq_qos_wait` calls on the io_uring sync workers, and 2.53 s of the WAL thread's 2.69 s of fsync time in wbt.
- **What #1708 tries next:** a g69-session A/B with wbt on and off on the WAL device (g118). If the stalls go, the remedy is a host-tuning note, not a format or code change. If not, the remaining levers are WAL I/O designs (direct or uncached writes, range-limited writeback before the sync), each its own decision.

<a id="d328"></a>
## D328 — Read replicas of a cluster partition: the map lists them, each follows its partition's owner under the owner's lease (cli692, design; owner, 2026-11-14; reviewed by simp724; cli, #1851, ICR 0117) · D317, D326

**Problem (#1851).** A single node can have a read replica (`phdb serve --replica-of`, #1436), but a cluster partition can't. There's no copy that follows the partition's owner, serves bounded-staleness reads, and is ready to become its owner (#1484's failover).

**Decision (the owner chose (B), 2026-11-14): replicas are recorded in the map.**
- **The map:** `Partition.replicas` lists the nodes holding a read replica of P, in order of preference. Each must be a node of the map, none P's owner, none twice; a map that removes a node must drop it from every `replicas` list. A change to `replicas` alone is an ordinary change: not a move, no new epoch, nothing confirmed. It's set through `set-map` only (Q6). A map's writer adds the first replicas only once every node reports the `replicas` map feature.
- **A replica copy:** a node opens `DIR/P.phdb` as a replica of P when its map lists it in `P.replicas`, while it serves and at start, and closes it (the file stays) when a map drops it. The copy is opened with its feed off and counts in the node's budgets. Copies stay outside the lease machinery (S3): never asked for, confirmed or lapsed, and never fenced. Every local write on a copy is refused; only its follower applies.
- **Following:** `replica.rs`'s loop, given P's owner from the node's map rather than a URL.
  - It bootstraps from the owner's `BackupDownload { partition: P, replica }`, a durable snapshot with the feed token it follows from, then calls `Replication.Follow`. Between nodes both are taken with the cluster token: cluster scope may make them.
  - The owner serves Follow for the open partition it owns whose database the token names (the token is opaque, so it tries each); none gives `WrongPartition` (Q5).
  - **M1:** the owner serves Follow only under P's lease (D326): a deposed owner's stream ends within L, so it can't feed a replica.
  - **S1:** a partition with replicas needs its owner's change feed on. An owner without one answers the bootstrap and Follow with `FailedPrecondition` naming `--change-feed`, and the copy reports `OWNER_FEED_OFF`.
  - On a break the follower reads the map again and dials P's owner now. A copy move (`move`, `relocate --copy`) keeps P's history, so the token resumes on the new owner. When the map says P's history began after the copy's bootstrap (`history_epoch` > the epoch in the copy's identity row, `e_b`: a relocate without copy, a restore, a promotion), the follower bootstraps again from the new owner instead, since the owner can't tell which partition another database's token was for.
- **Freshness** is measured on the replica: the time since the arrival of the newest owner message whose durable frontier (`primary_seqno`) the copy had applied through. The owner sends one at least once a second while idle, so a stopped stream ages it at once. Amended in PR 2a (simp724's note on #1974, D330's M2): PR 1 counted only messages with `caught_up`, which an owner under sustained writes rarely sends, so a busy partition's replicas would have looked stale.
- **Status and Info:** `LocalPartition.role` (owner or replica); for a copy, the owner it follows, the applied and primary seqnos, `lag_ms` and `replica_state` (bootstrapping, following, behind, stopped, owner feed off). `Admin.Info` lists each copy with its `ReplicaInfo`, and `/metrics` carries each copy's replica gauges labelled by partition.
- **Reads (PR 2):** opt in per request with a max-lag bound (`x-pigeonhole-read-replica-max-lag-ms`), checked by the replica on its own clock, falling back to the next replica, then the owner. Read-your-writes per partition with `x-pigeonhole-min-primary-seqno`. A routed scan checks the bound before each page (S2). The response says who served it and at what seqno (Q7). Off by default, no server-wide default (Q9).
- **Promotion (PR 3):** `phdb cluster promote P --to ID` takes ID out of P's replicas (closing its copy), promotes the copy and stamps it from `e_b` to the map's epoch + 1 (`StampRequest.promote`, `.replica_epoch`), then sets the map with P on ID and a new history. `--old-unreachable` reports the loss of acknowledged writes as unknown, with no extra flag (Q8). Making the old owner a replica is the operator's step, not a flag (n3 dropped in PR 3, matching #1484's no-automatic-rejoin call).

**Amendments while building PR 1 (2026-11-15, agreed with simp724).**
- **The copy's identity epoch isn't kept current.** The design had the follower record the owner's epoch in its copy's identity row on each reconnect, but the engine refuses local writes on a replica database (R6). The copy keeps the owner's epoch from its bootstrap snapshot, `e_b`. Promote (PR 3) accepts the copy when `history_epoch <= e_b <=` the map's epoch, stamps from `e_b`, and checks that the copy's feed position belongs to that history. The same comparison makes the follower bootstrap again after a new history (above).
- **S4 is a refusal until PR 3.** A `move`, `relocate` or `restore --partition` to a node in `P.replicas` is refused, by the CLI and on the node by `Stamp` while a replica copy of P is open there (an upload only stages; only the stamp installs into `P.phdb`). The steps: set a map without that node in P's replicas, `drop-partition` P on it, run the command again. PR 3 does the drop and close itself, before the stamp, as promote does. **Done in PR 3:** the commands now take the node out of `replicas` and wait for its copy to close before the stamp; the node's `Stamp` refusal stays as the safety net.

**What it costs.**
- A copy is a whole engine on its node: memory, shards and compaction counted as a partition's.
- The owner reads its feed once more per replica, and keeps feed history for a replica's outage (a replica behind its partition's share of `--change-feed` bootstraps again).
- Nothing on a request's path in PR 1: no routed call reaches a copy until PR 2.

**Rejected.**
- *(A), replicas as separate single-node replicas of each partition* (`--replica-of` per partition): nothing records them, so routing and #1484 couldn't find them.
- *Replicas holding P's lease, or counting in its grants:* a replica serves only bounded-stale reads, which its own freshness covers, and a lease would make a replica a second owner.
- *Forwarding Follow between nodes:* a long stream would cross two hops; the replica dials P's owner itself.

<a id="d329"></a>
## D329 — Transactions across partitions on different nodes: two-phase commit with the home partition's decision row as the commit point (simp724, design; owner, 2026-11-16; reviewed by audit120 and cli692; engine, cli, #1483, ICR 0140) · D263, D317, D326, D328

**Problem (#1483).** A cluster refuses a transaction or batch whose rows are in more than one partition (`CrossPartition`, D317). An application whose data doesn't split cleanly then gives up atomicity or keeps everything in one partition. Inside one database the engine already commits across shards with 2PC (D263, D271), but every share is in one file set, so recovery never meets an undecided share.

**Decision.**
- **Opt-in (owner, Q1).**
  - `BeginRequest.spans_partitions` and `BatchRequest.spans_partitions`. Without them, `CrossPartition` and today's cost are unchanged.
  - The map feature `spanning_txns` is checked at `Begin` and again at prepare.
- **Home and branches.**
  - The partition a transaction begins on is its home, and the home's owner node coordinates.
  - Each other partition touched gets a branch: a transaction session on that partition's owner, opened by the home node (`ForwardRequest.branch_begin`) as the client (`ForwardedCaller`).
  - The transaction id is `<home>:h<history_epoch>-<hex>`, and the engine xid is the same bytes.
- **Commit.**
  1. Every branch prepares (`branch_prepare`). It validates its reads and logs an external PREPARE (WAL type 5: the xid, the read set, the batch), durable before it answers, and holds its rows.
  2. The home then commits its own share together with its decision row (`__phdb_txn_decisions`, xid → `COMMITTED`, the branches, the home's history epoch), having read the row as absent. **That local commit is the commit point.** It passes the home's write gate, so a deposed home can't commit (D326), and the row moves with the partition's files.
  3. The branches are told the outcome (`branch_decide`): a commit applies under Decision (type 4), an abort logs type 6. Each makes it durable before it acknowledges.
  - The client's reply waits for the branches up to its deadline, then answers `Committed`, listing any branch not yet applied.
  - Any refusal before the commit point (a stale read, `PendingOverlap`, an unreachable branch) aborts the transaction, retry-safe. With no waiting on overlaps, there's no distributed deadlock.
- **Read-only spanning transactions** validate too:
  - every partition, the home included, validates and holds its reads in memory;
  - the answer comes only after a release round in which each confirms the same hold, under a lease held continuously since the prepare (a lease-term counter on the gate);
  - a lost hold answers `Conflict`.
- **Resolution.**
  - A branch in doubt past `--txn-resolve-delay`, or found at reopen, asks the home's owner (`resolve_txn`), whose reads and writes of the decision row go through the home's gate:
    - `COMMITTED` → apply;
    - `ABORTED` → abort;
    - absent, with the xid's home epoch current → write `ABORTED` by OCC (it conflicts with a late commit point);
    - absent, with the home's history changed since → **unknown**: it stays in doubt for `phdb cluster txn decide --force`.
  - A writing branch's decide needs only a serving gate, whatever lapsed between.
- **The client's outcome.**
  - A repeated `Commit` answers from the tombstone.
  - After that, `Transactions.Outcome` (write scope on the home) answers from the decision row:
    - "in progress" while the home session lives;
    - an absent row is settled as the resolver settles it;
    - "unknown" across a history change.
  - Rows are kept `--txn-outcome-retention` (24 h, owner Q4) after the last branch's acknowledgement. The retention can't be set below the transaction lifetime plus the request timeout.
    - *As built (#2076; audit120's nit, documented in the S4 docs PR):* the retention counts from the decision's time, and a commit's row also stays until every branch has acknowledged it. A read-only spanning commit writes no row, so its outcome lasts only as long as its session's record.
- **Engine.**
  - `prepare(xid)`, `in_doubt()` and `decide(xid, commit)` sit behind an unstable feature, and `phdb serve` is the one caller.
  - External shares survive a crash or a close in doubt, with their read and write holds reinstalled before the database admits a write, by every open (serving, `Stamp`'s, `init-partition`'s). A read-only open lists them (`in_doubt`), holds nothing and can't decide them. An open with another shard count, or one whose replay spills, is refused while any is in doubt (decide them first).
  - A prepare reserves its xid in the engine's registry under the lock that checks for it and the limits, so two prepares of one xid never both log (loom-modelled). A `decide` of a reserved xid answers `Busy`.
  - They pin their WAL segments, bounded by the in-doubt limits (an engine open option, `--txn-max-in-doubt-wal-bytes` under serve), past which new prepares answer `Busy`.
  - They hold neither the visible watermark nor the feed's frontier: the apply seqno is reserved at the decision, and an abort (type 6) takes its own seqno, which feeds and replicas pass with no event. A feed holds an in-doubt share outside its read-ahead budget and eviction, so a long hold can't stall delivery; its memory is bounded per subscriber by the in-doubt limit (positions only: #1993, Post-1.0).
  - Incompat bit 2 is set before the first external PREPARE is durable, and never cleared (sticky, as bit 1; perf2), so a database that used spanning transactions can't be opened by a build before 1.3.
- **Durability (owner, Q3).** A spanning commit runs at GroupSync at least: prepares, the commit point and the branches' decisions alike. A weaker requested level is raised, and `CommitInfo.durability` says so.
- **Isolation (owner, Q2).** Committed spanning transactions are serializable over their read sets, as on one node. They differ in four ways:
  - D1: no single snapshot across partitions, so a transaction can read a state no serial order gives, then fail `Conflict`;
  - D2: read-only spanning commits validate;
  - D3: plain reads, fan-out scans, the cluster feed and D328 replicas can see one partition's share before another's (feed events carry the xid, `FeedEvent.xid`, owner Q6);
  - D4: no phantoms, as on one node.
- **Blocking (owner, Q7).** While a home is unreachable, its in-doubt branches hold the rows they read and wrote. A write overlapping one is refused at once (a transaction's prepare with `Conflict`, a single write with `Busy`), rather than waiting on a decision that may take hours; serve maps it to `Unavailable` naming the xid. A tablet move touching one is put off. `Status` lists in-doubt shares, the oldest, and the pinned bytes.

**What it costs.**
- Nothing for a transaction without the flag, or one with it that touches only its home, beyond the flag check and the decision row riding its commit.
- A spanning commit: about two round trips (prepare, decide), a sync per branch at prepare and at its decision, and one at the commit point.

**Limits, documented in the guide.**
- A home or branch that takes a new history (relocate without copy, restore, promotion, #1484) can lose a spanning transaction's effect on one side. It's detected (unknown, in doubt) rather than silently resolved.
- A cluster backup isn't one point in time, so spanning transactions committed while it ran can be partial after a restore.
- The lost-node recipe must copy every database file, not `P.phdb` alone.

**Rejected.**
- *Write intents at the serve layer (Percolator-style):* every read and write path changes, which costs single-partition transactions.
- *A separate coordinator log:* it needs its own storage, fencing and moves, all of which the home partition already has.
- *Non-blocking commit (3PC, Paxos Commit):* a partition with one owner blocks its own writes when down anyway. Revisit with replica failover (#1484).
- *A cluster clock for one snapshot:* a large change to timestamps and visibility; later global-snapshot work.

<a id="d330"></a>
## D330 — Automatic failover of a cluster partition to its replica: the map's writer under a lease with terms, then partition failover by the writer (cli692, design; owner, 2026-11-16; reviewed by simp724; cli, #1484, ICR 0117) · D317, D326, D328, D329

**Problem (#1484).** A partition whose owner is down stays down until an operator promotes a replica (D328 PR 3). Only the map's writer, the smallest id, changes the map. So while it's down, nothing can change the map except an operator's `set-map --force`, and force is unsafe to automate.

**Decision (the owner's answers, 2026-11-16):** the design is `.coord/cli692-design-1484.md`, with its amendments 1 and 2. In short:
- **The writer holds a lease as an owner does (W2, Q2).** `__writer` is a pseudo-partition in its D326 rounds, and maps are ordered by `(writer_term, map_version)`.
  - With failover on, once the writer's lease has lapsed for the failover margin, a node gathers a majority's vote at a higher term. It then reads the newest map that majority holds, and writes it back at that term, naming itself.
  - A node that voted for a term refuses every map and writer lease below it (amendment 1's M1). The vote is recorded durably before the node answers.
- **Partition failover (PR 2):** the writer promotes a down owner's freshest replica through D328 PR 3's promote path. Each failover is recorded in the map, with what it lost.
- **Off by default (Q1):** `ClusterMap.failover`, set with `set-map`. With it off, no node elects a writer or fails a partition over on its own. A forced map still raises the term, so it fences an old writer that comes back.
- **Not in scope:** synchronous replication (Q3, later, in its own design), and an old owner rejoining automatically (Q4; `failover_rejoin` is reserved and always false).
- **The default margin is 2·L (Q5).**

**PRs:**
1. The writer lease and terms, with elections behind `failover`. Its plan is `.coord/cli692-d330-pr1-plan.md`, with simp724's amendment.
2. Partition failover, with its events, metrics and per-partition mode. Its plan is `.coord/cli692-d330-pr2-plan.md`, with simp724's review (Amendment 1: finish-only resume, epochs above every pending promote's, the writer's survey asking each node's grants) and the fix for #2056's election stall (Amendment 2). ICR 0117's D330 PR 2 section.
3. The guide.

<a id="d332"></a>
## D332 — A balancer that moves, splits and merges cluster partitions between nodes (cli692, design; owner, 2026-11-16; reviewed by simp724 and perf287; cli, engine, #1485, ICR 0117, ICR 0142) · D134, D214, D317, D326, D328, D330, D331

**Problem (#1485).** A cluster's partitions stay where an operator put them. A node that ends up holding the hot or big ones stays overloaded until someone moves or splits them by hand.

**Decision (the owner's answers, 2026-11-16).** The design is `.coord/cli692-design-1485.md`, with its amendments 1–3; the PR plan is `.coord/cli692-d332-plan.md`, with simp724's and perf287's amendments. In short:
- **A loop on the map's writer:** every 30 s it decides at most one action and runs it through the existing movers: D331's split, move-range and merge, and a whole-partition move recorded in the map (simp724's M1).
  - It acts only after its condition has held for N passes, with hysteresis and a dwell after each action, as the in-process balancer does (D214).
  - Every map change it makes re-checks the writer lease, at any term (simp724 on the plan's Q1).
- **Off by default (Q1):** `ClusterMap.balancer` is OFF, ON or PAUSED. Partitions and ranges can be pinned, and one that bounces is pinned automatically.
- **The load (Q2):** a partition's load is the larger of two shares, both averaged over `--balance-window`:
  - **CPU:** `(max(B, sync_busy) + sampled request CPU) ÷ cores`;
  - **device:** its device bytes over the node's ceiling, the highest one-second rate of the same counters summed over the node's partitions.

  Device bytes are the engine's own estimate at its files (perf287); there's no flag for 1.3.0, and #2057 tracks an override. A split key is a tablet boundary that halves the load (ICR 0142's `tablets()`, plus serve's sampled read keys).
- **`Node.weight` (Q4)** covers unlike machines.
- **Merges are in 1.3.0 (Q3):** the policy calls D331 PR 6's merge.

**PRs:**
1. The measurements: ICR 0142 and the `LocalPartition` load fields.
2. Whole-partition moves recorded in `moves` (ICR 0117's D332 PR 2 section).
   - `phdb cluster move` writes a `MOVE_KIND_NODE` record before it fences, and advances it: COPYING, HANDING_OVER (stamped and matched), HANDED_OVER (the relocation map itself, the commit point) and CLEANING (the target serves). Then the record goes.
   - NODE has no CATCHING_UP.
   - `RangeMove.from_epoch = 13` holds P's epoch at COPYING. A map that moves P otherwise (a failover's promote) drops the record, and HANDED_OVER is refused if the epoch changed (simp724's M2).
   - Each attempt has a fresh record, so an aborted attempt's copy is never trusted (M1).
   - `--abort` ends one before its commit point.
3. The policy, the loop, the map fields and the CLI (ICR 0117's D332 PR 3 section).
   - Whole moves run from the writer with its cluster token (the coordinator's scope ruling, #2094).
   - Splits and merges are computed and wait for D331 PR 5 and PR 6; the `Forward` tablets arm comes with the split.
   - A new writer aborts an earlier writer's pre-commit `bal-` move (simp724's M1), and an idle pass changes no map (M2).
4. The guide: serve.md's "The cluster balancer" (the policy, the bounds, the limits, `balancer status`, and why a merge stays under half the max). D331 PR 5 and PR 6 update its splits and merges as they land.

<a id="d336"></a>
## D336 — Replay an old owner's unreplicated tail into a partition's new owner (feed1248, design; owner, 2026-11-25; reviewed by simp724, cli692 and ai1249; cli, engine, #2148, ICR 0117, ICR 0147) · D311, D326, D328, D329, D330, D331

**Problem (#2148).** A failover or promote (D328 PR 3, D330) makes a replica the owner at what it applied. The commits the old owner made after that point are lost to the partition, even when the old node comes back with them in its file.

**Decision (the owner's answers, 2026-11-25).** The design is `.coord/feed1248-design-2148.md`, with Amendments 1–4: simp724's, cli692's and ai1249's reviews, the owner's Q2, and the fork token without an engine record. In short:
- **The fork point:** the promote keeps the replica's primary token. It's in the promote intent's sibling file before `promote()`, in a `__phdb_cluster` row (`fork/<to_epoch>`, family `id`) written with the identity, then in the map (`FailoverEvent.fork_token`), so a rerun of a stopped promote still finds it. *(PR 2)*
- **The pending record is the failover event:** `tail_state` (NONE, PENDING, DONE, DISCARDED), `from_history_epoch` and `from_epoch`. At most 4 PENDING tails per partition, the oldest discarded. While one is pending, P's moves and history changes are refused (Q4). *(PR 2)*
- **The source is the old owner's file only,** opened on request as a tail source: no lease, no client call, a feed retention hold taken right after the open. `Cluster.ReadTail` streams its all-tables feed from the fork token. A pruned start reports the tail lost and replays nothing. *(PR 3)*
- **The apply:** one task per partition, under P's write gate.
  - Each old commit becomes one new commit, with the mark `replay/<from_history_epoch>` in the same commit, so a crash or a lease loss resumes without applying twice.
  - Origins carry through a later hop (marks per origin history).
  - Cells keep their timestamps, so a newer write wins. The timestamp floor isn't raised to the tail's.
  - *(PR 3)*
- **Indexes and stores (Q2):**
  - A text or vector index's source write is replayed through the index's own paths in one transaction, and only if nothing newer is there.
  - A D311 memory store's commit is applied whole or refused.
  - Index-only maintenance commits are skipped.
  - *(PR 3; the engine calls are in PR 1)*
- **The feed:** replayed commits are tagged with their origin (`FeedEvent.replayed`). *(PR 3)*
- **Who starts it:** `phdb cluster replay-tail` (`--dry-run`, `--discard`), or automatically when `replay_tails` is on (off by default, Q1). The old node rejoins once its tail is DONE or DISCARDED (`failover_rejoin`, Q3). *(PR 4)*

**PRs:**
1. **The engine and library calls, behind `__unstable-tail-replay` (ICR 0147). Done in this entry's PR:**
   - a logged commit tagged with its origin;
   - changes as logged beside a transaction's ordinary writes;
   - a transaction's raw row read with delete markers.
2. The fork token, the event's tail state and the guards (proto numbers assigned: `FailoverEvent` 14–17, `TailState`, `LocalPartition` 39–40, map feature `tail_replay`). Done in #2239.
3. The source, the replay, `replay-tail` and the feed's origin. Done in #2265 (3a) and #2294 (3b, Amendment 3, with #2277 and #2280).
4. Automatic replay and rejoin, metrics and the guide: `ClusterMap.replay_tails = 19`, `Partition.replay_tail = 16` and D330's reserved `failover_rejoin` activated (ICR 0147's PR 4 section). Done in PR 4.

**Amendment (coordinator, 2026-11-30; #2336, in D335 PR 4b):** the design's R3 report (§7, and Amendment 1's S-d: the replay names each share left in doubt in the old file, with its home's answer) is dropped from 1.4.0 and filed Post-1.0 as #2338. Such a share isn't in the old owner's feed, so the tail never carried it. The failover event's `in_doubt_xids` (as of the old owner's last renewal) is what an operator sees, and the replay's report names none. With D335 PR 4, a covered failover's promoted copy holds those shares itself. The same amendment drops §8's sentence that a range move's `RawCommits` keeps a commit's tag (audit120): `RawCommit` has no tag, and nothing reads one there. ICR 0147's amendment section has the detail.

**Rejected.**
- *Replaying from a second replica that applied past the fork:* its feed is in its own numbering, and it can't name an origin per commit.
- *Raising the new owner's timestamp floor to the tail's:* every later write would move forward by the old owner's clock skew.
- *An engine `promoted_from` record:* a new reserved table would need a `ro_compat` bit (Amendment 4).

<a id="d334"></a>
## D334 — SST output starts its writeback as it is written (coordinator, 2026-11-17; engine/sst/io, #1991; ICR 0145)

**Decided:**
- **The SST writer** calls `File::start_writeback` (ICR 0145) for each 256 KiB chunk right after writing it (1 MiB as first decided; the amendment below). On Linux that's `sync_file_range(SYNC_FILE_RANGE_WRITE)`; macOS, Windows, the simulator and direct-I/O handles do nothing.
- **The blob writer** does the same for its per-value writes, a hint per 256 KiB written, adjacent extents in one range (#2023, #2028).
- **Durability is unchanged:** the pager's root commit still syncs the data file before its superblock. The sync now finds the output mostly written back.
- **No option.**

**Why (#1991, g130–g143 on the AX102):**
- **The stall:** in g69's sustained GroupSync session at 55K puts/s, put p99.9 climbed through the session to 30–50 ms. The cause was a WAL group sync's small write waiting about 12 ms inside the NVMe drive, behind a burst of the data file's 128 KiB writes. SST output was written buffered and sent to the device all at once by the root commit's `sync_data` of the whole data file.
- **Ruled out:**
  - locks (g132);
  - io-wq queueing (g138);
  - overlapping syncs (g141);
  - request tags (g142);
  - wbt (g140);
  - the flusher (g140);
  - compaction thread count (g137);
  - the XFS journal (g137).
- **g143, the depth-1 build against this change, one session each:**

  | | d1 | this change |
  |---|---|---|
  | row 10–16 put p99 | 6.5–17.3 ms | 0.25–0.26 ms |
  | p99.9 | 29.5–47.3 ms | 0.41–0.91 ms |
  | WAL fsyncs ≥ 5 ms | 683 | 19 |
  | data-file device writes ≥ 5 ms | 35,001 | 0 |
  | flushes / compactions | 301 / 75 | 303 / 75 |
  | write MB/s | 151 | 147 |
  | compaction CPU | 0.10 cores | 0.08 cores |
  | write stalls | 0 | 0 |

- **Before merge:** a box A/B at main's defaults (group sync depth 2) and across the gate's write rows.

**Amended (coordinator, 2026-11-18; the 1.3.0 pre-gate): the chunk is 256 KiB, not 1 MiB.** The SST writer's write-and-hint unit and the blob writer's hint unit are both 256 KiB.
- **What it fixed:** the 1.3.0 pre-gate found GroupSync p99.9 1.4–1.9× v1.2.3 on the contended default-durability rows, with throughput and p99 level. ABBA attribution (perf287, the hint a no-op, then punching off) pinned it on the hint: a 1 MiB hint queues its range at the device at once, and a WAL group sync's small write that lands behind it waits about 100 µs more. g145b ran the gate's write rows uncontended and missed this.
- **The A/B** (AX102, 2026-11-18, ABBA; pigeonhole p99.9 µs, two runs each):

  | row | v1.2.3 | 1 MiB | 256 KiB | 256 KiB + a wait for no sync in flight |
  |---|---|---|---|---|
  | time-series-ttl | 152 / 152 | 262 / 256 | 154 / 150 | 161 / 162 |
  | ycsb-a | 137 / 126 | 201 / 212 | 135 / 140 | 139 / 144 |

  - RocksDB beside: within ±1% on every arm. Throughput and p99 level with v1.2.3 at 256 KiB.
  - #1991's serve session (g155, perf287): rows 10–16 put p99 0.27–0.29 ms at 256 KiB (1 MiB: 0.28–0.31). Device writes ≥ 5 ms 0, write stalls 0, every hint returned 0.
- **Not taken: the wait.** Holding each hint (up to 500 µs) until no data sync was in flight removed the serve session's slow fsyncs (0 against 11). It also cost time-series-ttl p99 (114–120 against 107 µs) and about 2% throughput, and had the window's only write stalls.

<a id="d333"></a>
## D333 — Punch the data file's free space, on by default (coordinator, 2026-11-17; engine/pager/io, #2013; ICR 0144)

**Decided:**
- **What's punched:** free space only, past a reserve of the lowest free space, one block at a time, largest first. That's space no recoverable root names (`reclaim` clamps to the durable root, D61) and no live view or reader-process pin reaches: what the allocator would already reuse and overwrite.
- **How:** `File::punch_hole` (ICR 0144). On Linux, `fallocate(PUNCH_HOLE | KEEP_SIZE)`; on macOS, `F_PUNCHHOLE` (whole 64 KiB units, so always block-aligned); elsewhere, and on a filesystem that refuses, nothing (`Unsupported`, counted, and not tried again until the next open).
- **While a block is punched** it is held as a placeholder with the allocator lock released: no allocation lands there, no relocation or truncation moves it, and no region is cleared around it. The next large allocation does not grow the file for want of it.
- **Holes are tracked** in memory, so passes skip them, and an allocation takes its range out. They aren't persisted: after a reopen the first passes punch the same space again, which changes nothing on disk.
- **Who runs it (PR 2):** a background task on the pool (D284), never under the allocator lock, after a reclaim that freed at least a pass's worth.
- **Defaults** (approved 2026-11-17, S2 amended):
  - reserve = min(max(64 MiB, 2 × memtable budget × shards), about ¼ of the file);
  - at most 256 MiB a pass;
  - at most 64 MiB/s across passes.
- **On by default** (`Options::punch_freed(false)` turns it off; the coordinator, 2026-11-17, under the owner's rule of no measurable regression). The PR first shipped it off until a box A/B decided. Two runs on the AX102, with D334 in both arms, did:
  - **g152, #1991's serve session (ABBA):** p99 medians level (0.285/0.286 against 0.284/0.288 ms), write stalls 0, no ≥ 5 ms device requests, flushes, compactions and throughput equal.
  - **g153, an 8 GiB store with 75% deleted and compacted:** an idle store's allocated fell 9.1 → 3.6 GB in 88 s, within 3% of live + reserve + one block. Off stayed at 9.4 GB.
  - **Steady p99:** split across two runs per arm. The higher on run punched for 0.74 ms in its 300 s steady phase, so the split is noise.
  - **g152 found that a pass stopped at its cap and waited for a manifest commit,** so an idle store stopped after 256 MiB. A capped pass now starts the next while the gate passes.
- **WAL slots are not punched:** the WAL's preallocation (#1621) keeps them written.

**Why (#2013):** the data file keeps its high-water size. Compaction's freed space is reused but never given back, and `truncate_tail` returns only a free tail. After a large delete or TTL expiry, the file can hold several times its live data on disk.

**Reviewed by simp724 (2026-11-17), taken in the code:**
- **C1:** every raw byte copy of a live data file reads through a pinned view, or by extent (`Engine::backup` reads through a pinned snapshot).
- **C2:** every user of the placeholder flag (`truncate`, the shrink plan, region clearing, `abandon`) treats a block mid-punch as allocated, with a test of a shrink while a pass holds a block at the tail.
- **S1:** only whole filesystem blocks are punched; macOS's `EINVAL` is an error, never "unsupported".
- **S3:** the simulator's punch survives a power loss zeroed or not, at random.

<a id="d331"></a>
## D331 — Splitting a partition and moving a key range online: phases in the map, a durable range fence, one map version as the commit point (cli692, design; owner, 2026-11-16; reviewed by simp724 and perf287; ai1249 builds it; engine, cli, #1499, ICR 0141, amends ICR 0117) · D317, D326, D328, D310, D329

**Problem (#1499).** A cluster's table layer is fixed once a range holds data (D317): `move` and `relocate` move a whole partition file, and nothing moves keys between partitions. A hot or large partition can't be split, and a range can't go to a partition with room.

**Decision.**
- **A range move** takes rows `[a, b)` of one table from partition S to partition T, an existing partition or a new one (a split). Its phases are recorded in the map (`ClusterMap.moves`), so a rerun, the next writer or a crash recovery continues from them:
  1. COPYING: T copies the range from S in chunks, each at its own snapshot;
  2. CATCHING_UP: T follows S's feed for the range;
  3. HANDING_OVER: S fences the range's writes, durably, and T catches up to S's visible seqno, by feed position;
  4. HANDED_OVER: the commit point, one map version giving the range to T and raising S's epoch;
  5. CLEANING: S deletes its copy.
- **T serves the range** only once S acknowledged that map, or a lease (L·(1+ρ)) passed since a majority held it (the never-both rule).
- **Writes:**
  - The copy and the catch-up write each cell at S's timestamp. T raises its timestamp floor past them before it serves.
  - S's moved ranges make a transaction that read them fail validation (`Conflict`), for the transaction lifetime.
  - D329 shares that read or wrote the range block the hand-over.
- **Feeds:**
  - The copy, the catch-up and S's cleanup are **feed-silent**: logged, durable and replicated, never delivered to a subscription. S's feed ends the range's history at the hand-over, and T's starts it.
  - The cluster feed's merge holds T's component while S's is behind the hand-over (it blocks, never buffers).
  - A new partition's feed is read from its start.
  - Replicas apply silent batches silent, so they stay copies.
- **The source's change feed is required** (owner, Q2). The move holds S's feed retention from the copy's first snapshot, up to `--move-retention-cap`, and aborts past it.
- **`split` and `move-range` both ship in 1.3.0** (owner, Q1). A **merge** (`phdb cluster merge S --into T`) is range moves plus dropping the emptied S.
- **Backups clip on restore** (owner, Q3): restore deletes rows outside each partition's ranges and rolls an in-flight move back or forward.
- **The guide documents the measured pause** (owner, Q4): the range's sub-second LAN pause, plus S's whole-partition pause of one lease round.

**Engine (ICR 0141, PR 1).**
- Feed-silent batches: bit 31 of a batch's count, behind `incompat` bit 3 (sticky). A reader refuses the mark without the bit.
- `raise_ts_floor`.
- A feed retention hold with a cap.
- A silent commit crosses replication as a version 2 event, which builds before D331 refuse.

**PR 2 (the map record and the gates, ICR 0117's D331 PR 2 section):**
- **Tables an index follows don't move in 1.3.0** (coordinator, 2026-11-18). A text index's postings and a vector index's lists hold ids from both sides of any range. A move, split or merge of such a table is refused, naming the index; #2066 lifts it.
- **T serves the range from CLEANING:** the writer sets CLEANING once the never-both rule holds, so T's gate reads only the phase.
- **S records each moved range in its file** and answers it `WrongPartition`, whoever sends the call, until a later move gives it back. Its row is pruned at the later of every node holding the hand-over map and the transaction lifetime plus the request timeout.
- **Transactions open across a hand-over** answer `Conflict` when they write, whatever they read, because serve doesn't see their read sets. Read-only commits pass.
- **The hand-over raises S's epoch in place:** a lapse, the identity row and a new lease at once, keeping S's history.

**PR 4a (the engine for the copy and the drop, ICR 0141's additions; coordinator, simp724, cli692, perf2 and perf287, 2026-11-19):**
- **A range is removed with a drop, not with delete markers.** A marker hides every version at or below its timestamp whatever the commit order (D9, D38), and a range move keeps the source's timestamps (M1). So a marker written by an abort on T, or by the cleanup on S, would hide the range's rows when a later move brings them back. **PR 5's cleanup and abort are `drop_range`.** This reverses the row-delete cleanup above, and overtakes follow-up #2053.
- **`drop_range`:**
  - split the table's tablets at the bounds;
  - a Range Drop (WAL type 7, behind `incompat` bit 3) on every stream at one held seqno;
  - one manifest commit that drops the inside tablets and puts a fresh tablet over the range, flushed through that seqno, so replay never brings it back;
  - every row-cache slot raised to the seqno.

  A live snapshot keeps its view. The caller keeps the range unserved and re-runs the drop after a crash, from its drop-pending row; the drop is idempotent. `Busy` while an external share is in doubt, naming its xids. The balancer merges the leftover tablets.
- **Replicas apply a drop in feed order:** the feed delivers it only to a reader that includes feed-silent records, as `ReplicatedEvent` body tag 2, which builds before D331 refuse.
- **A copy is never restarted by deleting:** it resumes. T writes S's changes as S logged them, by name, feed-silently (`LoggedBatch`), one atomic commit per chunk with its progress row.

**PRs.** 1, the engine; 2, the map record and the gates; 3, the paths that must clip, the cluster feed's hold, and backups; 4, the copy and the range follower; 5, the driver, hand-over, cleanup and CLI; 6, merge. Follow-ups #2052 (SST ingest for the copy) and #2053 (dropping whole SSTs on cleanup), both Post-1.0 unless perf287's box run says otherwise.

**Design:** `.coord/cli692-design-1499.md` (with simp724's, perf287's and Amendment 5's reviews), `.coord/ai1249-plan-1499.md`.

<a id="d335"></a>
## D335 — Semi-synchronous replication of a cluster partition: writes wait for k replica acknowledgements (cli692, design; owner, 2026-11-25; reviewed by simp724 and feed1248; cli, #2149, ICR 0146) · D326, D328, D329, D330, D331

**Decided** (design note rev 2, on #2149; the owner's rulings of 2026-11-25):
- **The setting.** A partition's map entry gets `replica_acks` (k; 0, the default, is today's asynchronous replication) and a policy for too few healthy replicas. A covered commit is raised to `GroupSync` at least, since the feed ships only owner-durable commits.
- **The ack path.** Replicas acknowledge on the stream they follow on, a new bidirectional `Replication.FollowAcked`, with feed **positions** `(seqno, n)` from the start (simp724's M3, feed1248's P1). An ack means the copy's stored token is there and durable. A replica cuts its runs at the owner's sync groups, so one fsync and one ack covers a group (feed1248's A3).
- **The owner** keeps each counted replica's last ack (one stream per node; a new stream's first ack replaces the entry, simp724's M2), and wakes every waiter at or below the k-th highest. It lives in the serve layer, never the engine.
- **The wait** comes after the engine's commit and before D326's after-commit lease check. A timeout (latency policy, not safety) or the lease's end answers `OutcomeUnknown`.
- **Too few healthy replicas:** `REFUSE` by default (Q1): writes are refused, retry-safe. `ASYNC` acknowledges uncovered writes only once a majority has durably recorded the fallback's start (simp724's M1).
- **Per request**, a write may opt down to asynchronous (Q2). It can't raise k.
- **Failover and promote** choose only a replica that provably holds every covered write: the highest acked position among `R − k + 1` answers in P's current history. Config changes go in two steps, and range moves, splits and merges carry the guarantee across their hand-over.
- **Spanning transactions are covered in 1.4.0** (Q3): a prepare is replicated as an inert record, converted at promote (simp724's Q6 (b)).
- **The bar** (Q4): in-region k = 1 p99 at most GroupSync's p99 + 1 ms, and throughput at 256 threads within 10% of GroupSync without the wait, on the AX102 (perf287).

**PRs:**
1. The ack stream: `FollowAcked`, positions, run cuts at group ends, the owner's table, `Status` and metrics. No wait yet. Done (#2236).
2. The wait, in two (the coordinator, 2026-11-26):
   - 2a: `Partition.replica_acks`, the wait, opt-down (`ReplicationMode` on the write requests and the `x-pigeonhole-replication` header, carried on a forward), the timeout, lease loss, and `REFUSE` (ICR 0146's PR 2a section). The ack count is reported on `CommitInfo.replica_acks`, one field for every write's response, not one per response. Until PR 4, a spanning transaction that writes on a partition with `replica_acks` is refused at its commit, before any prepare, unless it opted down, which answers it uncovered (`replica_acks` 0); simp724's P1, the coordinator's ruling.
   - 2b: `ASYNC`, with the durable recorded fallback (§7), reviewed by simp724 on its own.
3. Failover and promote: the candidate rule, two-step config changes, range moves.
4. Spanning transactions: 4a, the engine's replicated prepares (D338, #2337); 4b-1, the cluster's use (below); 4b-2, the transfer at promote.
5. The guide and perf287's numbers.

**Design:** the note on #2149 (rev 2, with simp724's and feed1248's reviews, mapped point by point in its §16).

**Amendment (coordinator, 2026-12-06; D335 PR 4b; simp724, cli692):** a prepare's position is its own stream's, `(s, n)`, never compared across streams. A covered branch votes yes only once k replicas hold its share, each by an acknowledgement at or past the position its own stream gave it. The home's decision row waits for its own k before any decide. A change of replicas or k also waits for k of the new replicas to hold each share in doubt. A covered failover promotes only a copy holding the union of the counted copies' `held_prepares` (I3). The resolver defers a partition's shares while it has a PENDING tail (MUST 4, option A). In 4b-1, a copy at M lacking a union share keeps P down, naming the shares; 4b-2 transfers them from another copy's survey answer, under a size cap. ICR 0149's amendment has the detail.

**Amendment (owner, 2026-12-07; D335 C1; cli692's k1 diagnosis and c3c1 sweep):** the bar is amended for 1.4.0. At k = 1, throughput at 256 threads is at least 0.88× k = 0's, and p99 at the fixed rate is at most k = 0's + 2 ms, on the AX102. The guide documents the measured cost, from the final 1.4.0 gate (simp724, AX102, 2026-12-08/09, RC a1c210904, three repeats of k0 k1 k1 k0 at the shipped default): t256 k1 at 0.887× k0 (134,153 against 151,292 ops/s), and l256 k1 p99 at k0's + 1,996 µs (2,720 against 725 µs; the repeats 2,047, 1,902 and 1,464). Both pass, the p99 by 4 µs. The gate's hold sweep (l256, H = 0, 100, 250) passed at each H, so the default stays 100 µs and the contingency below didn't apply. That cost is the copy's CPU on the shard threads it shares with the node's own partitions, not fsync. A replica copy at k ≥ 1 coalesces under sustained writes (C1): it holds a run for up to `--cluster-replica-ack-coalesce-us` (default 100 µs, at most 128 commits), but only while its owner's messages arrive less than that apart and its last run applied fewer than 16 commits. Otherwise it applies at once, as before. The owner's contingency: if the 1.4.0 gate shows 100 µs failing the l256 p99 bar while 250 µs passes, the default becomes 250 µs and the gate result stands, with no re-run. Chasing the rest (the k = 1 p99's cause, and the last ~1.5% of throughput, with C2 as a candidate) is Post-1.4.0, #2402.

<a id="d338"></a>
## D338 — A replica's inert prepares, and their conversion at promote (feed1248; coordinator, 2026-11-30; reviewed by simp724, perf2 and cli692; engine, pigeonhole, #2149, ICR 0149) · D315, D329, D335

**Problem.** D335 PR 4 covers spanning transactions on covered partitions: a branch's external PREPARE must be on its replicas, so a failover's promoted copy can still decide it. A replica has no in-doubt state of its own, and a real prepare with holds on every replica would add engine state to every apply for no read benefit (D335 §9's option (a), rejected).

**Decided:**
- **The feed** (opt-in, a replica's follower only): an external share is delivered as a `Prepared` once every participant's ExternalPrepare record is read, and an abort as an `Aborted` at its own seqno, in stream order. On a resume, only shares prepared before the token and decided after it come out again, judged by the WAL alone (simp724).
- **The replica** keeps each as a `prepared/<xid>` row in its existing state table (REPLICA_TABLE), written with its run and token, deleted in the same commit as the share's decided apply or its `Aborted`. No new table id, format or compat bit, or WAL type.
- **The promote** writes a `promoting` row first (applies and decides refused from it), then converts each row into a real ExternalPrepare through the ordinary prepare path (a logged batch, validated after the mark: perf2), then deletes the rows, then drops the table.
- **A crash at any step** reopens to a fully promoted file: a writable open that finds `promoting` finishes the promote before it returns, redoing by xid (a row whose xid is in doubt is deleted, one that isn't is prepared again).
- **An older build** on a file left mid-promote isn't supported (adopted features); FORMAT.md and the guide say what it does.

**Rejected.** One shard op per share for the conversion (perf2): a share spans its participant shards, and only every participant's record makes it in doubt at open, so per-shard atomicity isn't atomic for the xid. A compat bit for a mid-promote file (the owner was told it was considered).

<a id="d337"></a>
## D337 — Recovery's end of log: a later segment nothing chains to is corruption (audit120; coordinator, 2026-11-28; wal, #2283, #2279)

**Problem (#2283).** Replay ends the log at the first epoch E that no segment header names as its `prev_epoch`. #2279 lost a segment's header (a racing `allocate` truncated its slot) while later segments were intact: recovery ended the log before the lost segment and dropped every synced commit after it, without an error.

**Decided:**
- **The rule.** When no header chains from E, and a valid segment header has an epoch above E, recovery fails with a corruption error instead of ending the log at E. A reader rule only: no byte on disk changes.
- **Why a higher epoch proves a loss.** A header is written only once every segment before it is durable (FORMAT §10.1 rule 1), and a recycled or retained slot's stale header has an epoch below the checkpoint's. Frames kept without their header are in no header and never count.
- **What the rule depends on.** The stream recycles or retains a slot only below a checkpoint the engine has already made durable (`Wal::checkpoint`'s contract). A change that let it recycle against a checkpoint not yet durable would make this rule refuse good files after a crash.
- **No override.** There's no option to open past the break; `phdb check` already reports the unreachable segment. The error says to run it and to restore from a backup.
- **A file already reopened past such a break keeps opening.** A build before this rule ended the log at E and started a segment at max seen + 3 (D209) chained to E, so E has a successor and the rule doesn't fire. The orphaned segments stay reported by `phdb check` ("not reachable from the checkpoint").
- **1.4.0 only**, not backported.

**Rejected.**
- *Failing on any header the chain doesn't reach:* it would refuse files that a pre-D337 build already reopened, whose data is no more recoverable by refusing.

<a id="d339"></a>
## D339 — A cluster replica copy keeps every tablet on one shard (cli692; owner, 2026-11-30, the D335 bar ruling; cli, engine, ICR 0150) · D139, D328, D335

**Problem.** D335's bar measured a k=1 write's ack round. Most of a replica copy's apply cost is the cross-shard commit a run makes when its rows' tablets are on several shards. The 3b ceiling (a copy opened on one shard) brought t256 k1 to 0.90× of k0. The owner's ruling: build it, with the copy's tablets on one shard of its usual count, so the file keeps its shard count (its feed records it, ICR 0132).

**Decided:**
- **The engine option `tablets_on_one_shard`** (hidden in `pigeonhole::Options`, ICR 0150), read only with tablet changes on:
  - **At open,** every tablet goes to shard 0, whatever its slots (D139's placement, with every tablet preferring shard 0). An in-doubt external share's pinned tablet still goes to its shard first (D329); a copy holds none (its prepares are inert rows, D338). D140's open-time chunk sizing counts all the slots on shard 0.
  - **For the open,** the balancer hands no tablet to another shard: no move, and a split only onto its own shard. Size splits and merges still run. A table created during the open goes to shard 0 too.
- **`phdb serve` sets it on every cluster replica copy it opens** (at start and while serving), and only there: not on a `--replica-of` server (the coordinator, 2026-11-30). A bootstrap's swap reopens the copy with its own options, so it keeps it.
- **A promote spreads the tablets at once.** A cluster promote closes the copy, stamps its file and opens it as the partition, without the option, so D139 places its tablets over every shard at that open. The ruling's "the balancer spreads them after a promote" happens sooner, at the open. No runtime call is needed.
- **Memory:** memtable arenas are per shard (`memtable_budget / shards`), fixed at open, so a copy's writes get one shard's share. The coordinator's call (2026-11-30): measure it on the AX102. If it costs, a larger arena for shard 0 comes to the owner as a follow-up.

**Rejected.**
- *A copy opened with one shard* (the 3b ceiling): its feed records the shard count, which every later open keeps (ICR 0132), so a promoted owner would serve from one shard for good.
- *A runtime call to end it at a promote:* a cluster promote reopens the file, so it would have no caller.
