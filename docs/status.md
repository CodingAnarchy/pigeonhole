# Status

> **Maturity: 1.x.** [1.4.0](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.4.0) is on [crates.io](https://crates.io/crates/pigeonhole) (after [1.3.3](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.3.3), [1.3.2](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.3.2), [1.3.1](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.3.1), [1.3.0](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.3.0), [1.2.3](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.2.3), [1.2.2](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.2.2), [1.2.1](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.2.1), [1.2.0](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.2.0), [1.1.3](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.1.3), [1.1.2](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.1.2), [1.1.1](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.1.1), [1.1.0](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.1.0), [1.0.1](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.0.1) and [1.0.0](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.0.0); [0.3.4](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v0.3.4) and [0.2.6](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v0.2.6) were the last 0.x releases). The public API of `pigeonhole`, `pigeonhole-arrow`, `pigeonhole-vector`, `pigeonhole-text`, `pigeonhole-memory` and `phdb` follows semver ([D282](design/decisions/phase-3.md#d282)), behind a snapshot check (#1050), and every 1.x release reads and writes file format 4 ([`FORMAT.md` §13](../FORMAT.md#13-compatibility-promise)). All four phases are complete; the gaps 1.0 ships with are listed under each phase's gate results below. Keep this note in sync with each release.

Live progress against the [build plan](design/spec.md#build-plan). Updated by the coordinator as work lands.

The decision log is a [phase file plus an index](design/decisions/README.md) (`decisions/phase-1.md`); open questions from each crate live in [`design/questions/`](design/questions/) until the coordinator folds them in.

| Step | State |
|---|---|
| 1. Bootstrap — workspace, CI, contributor docs | done |
| 2. Interface freeze — public traits/types for every crate, `FORMAT.md` | done ([#1](https://github.com/CodingAnarchy/pigeonhole/pull/1); see [interfaces.md](design/interfaces.md)) |
| 3. Foundations — `format`, `io`, `sim` | done ([#2](https://github.com/CodingAnarchy/pigeonhole/pull/2), [#3](https://github.com/CodingAnarchy/pigeonhole/pull/3), [#4](https://github.com/CodingAnarchy/pigeonhole/pull/4)) |
| 4. Components — `pager`, `wal`, `memtable`, `cache`, `runtime`, `shm`, then `sst` | done — all seven merged, last [#30](https://github.com/CodingAnarchy/pigeonhole/pull/30) (`sst`) |
| 5. Assembly — `compaction`, `engine`, `pigeonhole`, `bench`; Phase 1 gate | done. Every crate merged, tablets on by default ([#168](https://github.com/CodingAnarchy/pigeonhole/pull/168)), the pre-gate edge-case review ([#90](https://github.com/CodingAnarchy/pigeonhole/issues/90)) and all its Phase 1 fixes landed. **Phase 1 gate passed on 2026-10-08** at `3abef59`: the milestone was empty and the 1–300 fault-injection sweeps (engine model/crash with tablets on, the fast balancer and in-flight I/O, engine tablets, public model) and full CI were green. Published as [0.1.0](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v0.1.0) (15 crates). |

## Capabilities
What the public API does, and the first release with each piece. The [README's list](../README.md#what-you-can-do) links each one to its guide page. "1.0.0" includes everything that 0.x already had. An entry marked **on `main`** is merged but not yet released.

| Capability | Calls | State |
|---|---|---|
| Single-row reads and atomic writes | `Table::mutate(..).put(..).commit()`, `Table::get`, `Table::row(..).read()` | released, 1.0.0 |
| Conditional writes | `commit_if(&Condition)` | released, 1.0.0 |
| | `commit_returning` | released, 1.1.0 |
| | `commit_if_returning`, `return_previous` | released, 1.2.0 |
| Batches | `Pigeonhole::write_batch()`, `WriteBatch::commit` | released, 1.0.0 |
| Optimistic transactions | `Pigeonhole::transaction()`, `transact(&RetryPolicy, ..)` | released, 1.0.0 |
| Multi-get | `Table::keys(&KeySet).read()` | released, 1.1.0 |
| Counters | `Family::counter()`, `incr`, `incr_at` | released, 1.0.0 |
| Aggregates | `Family::aggregate(Aggregation::..)` (min, max, HLL, bitwise, `f64`, histograms, quantiles, bloom, sets), `aggregate`, `aggregate_bytes` | released, 1.1.0 |
| Versions and TTL | `Family::max_versions`, `Family::ttl`, `put_at`, `versions`, `time_range` | released, 1.0.0 |
| Scans with filters | `scan`, `scan_prefix`, `scan_bounds`, `value_filter`, `limit` | released, 1.0.0 |
| Byte budgets | `Scan::read_within`, `KeysRead::read_within`, `Nearest::run_within` | released, 1.1.0 |
| Wide rows and graph walks | `RowRead::cells`, `pages`, `resume_after`, `Table::traverse` | released, 1.1.0 |
| | async walks within a row and async key-set cells | released, 1.2.0 |
| Vectors | `Family::vector`, `nearest_f32`; `pigeonhole-vector`'s IVF `Index` | released, 1.1.0 |
| Full-text search | `pigeonhole-text`'s `Index` (`put_in`, `search`) | released, 1.1.0 |
| | `Index::rebuild_with` and `resume_rebuild_with`: a rebuild that stops and resumes (#1756) | released, 1.3.0 |
| | faster phrase and common-word searches, results unchanged (#1586, #1585) | released, 1.3.0 |
| | packed indexes: `Index::pack`, `pack_with`, `PackOptions`; `Index::list` (#1585, ICR 0143) | released, 1.3.0 |
| | a collection split across indexes: `Search::query_stats`, `QueryStats::merge`, `Search::stats` (#1722, ICR 0138) | released, 1.3.0 |
| Agent memory | `pigeonhole-memory`'s `Store` (`remember`, `recall`, `consolidate`) | released, 1.1.0 |
| | local embeddings, `pigeonhole-embed` (its own 0.N line) | released, 1.2.0 |
| Change feeds | `Options::change_feed`, `Table::feed()`, `Feed::next`, `FeedToken` | released, 1.1.0 |
| | a feed of every table, `Pigeonhole::feed()` | released, 1.2.0 |
| Durability | `Durability::{None, Buffered, GroupSync, Sync}`, `commit_with`, `Options::durability` | released, 1.0.0 |
| | SST output starts its writeback as it is written, so `GroupSync` put latency holds through a long session (D334, #1991) | released, 1.3.0 |
| | blob files' output too (#2023) | released, 1.3.0 |
| Disk space | the data file's free space is given back to the filesystem by a background punch pass, on by default: `Options::punch_freed` (D333, ICR 0144, #2013) | released, 1.3.0 |
| Snapshots, backups, reader processes | `snapshot`, `durable_snapshot`, `backup`, `open_reader` | released, 1.0.0 |
| | `Options::read_only` (an open that writes nothing to the files) | released, 1.1.0 |
| | `backup_at`; read-only opens of read-only files (#1348) | released, 1.2.0 |
| Async | module `nonblocking` | released, 1.0.0 |
| Arrow export | `pigeonhole-arrow` | released, 1.0.0 |
| Python and Ruby | `pigeonhole-db` | released, 1.1.0 |
| Command line | `phdb` | released, 1.0.0 |
| | `phdb mcp` | released, 1.1.0 |
| `phdb serve` | gRPC, HTTP/JSON and `/mcp` on one port; tokens, TLS, sessions, the change feed, agent memory, backups, `/metrics` | released, 1.2.0 |
| | read replicas: `--replica-of`, `phdb promote` | released, 1.2.0 |
| | `--text-pack`: the text indexes packed in the background, off by default (#1585) | released, 1.3.0 |
| | feed subscribers' events handed over in batches (#1737) | released, 1.3.0 |
| | `Text.Rebuild` stops at a shutdown or a fence and resumes on its own (#1756) | released, 1.3.0 |
| Metrics | `pigeonhole-otel` (its own 0.N line) | released, 1.2.0 |
| Clusters | `phdb serve --cluster`, `phdb cluster` | released, 1.2.0 |
| | read replicas of a partition: copies in the map's `replicas` (D328, #1851) | released, 1.3.0 |
| | reads from a replica within a staleness bound: `Get`, `ReadRow`, `MultiGet`, `Scan`, `Vectors.Nearest`, `Graph.Traverse` (`x-pigeonhole-read-replica-max-lag-ms`) | released, 1.3.0 |
| | promoting a replica to owner by hand: `phdb cluster promote` (#2007) | released, 1.3.0 |
| | a partition serves only under a majority's lease: `--cluster-lease-ms` (D326) | released, 1.3.0 |
| | agent memory on a cluster node: `--memory`, a `memory` placement; `Recall`, `Watch`, `MarkUsed`, `Forget` across partitions (#1915, ICR 0139) | released, 1.3.0 |
| | `/mcp` on a cluster node (#1915) | released, 1.3.0 |
| | `Admin.Info`, `Flush` and `Compact` on a cluster node (#1852) | released, 1.3.0 |
| | `phdb cluster restore --partition`: one partition back from a cluster backup (#1832) | released, 1.3.0 |
| | vector and text indexes on a cluster: `Vectors.CreateIndex`, `Text.CreateIndex`, writes routed by id (#1994, ICR 0138) | released, 1.3.0 |
| | `Vectors.Search`, `Vectors.Verify` and `Text.Verify` across an index's partitions (#2016) | released, 1.3.0 |
| | `Text.Search` across an index's partitions, scored as one index (#2029) | released, 1.3.0 |
| | `Text.Rebuild` across an index's partitions, its counts summed (#2041) | released, 1.3.0 |
| | `Vectors.BulkLoad` across an index's partitions, split by id (#2045) | released, 1.3.0 |
| | feed subscriptions' events handed over in batches on a cluster too (#2014) | released, 1.3.0 |
| | transactions across partitions (D329, #1483): the engine's part, transactions prepared and aborted for an external coordinator (#2000, ICR 0140) | released, 1.3.0 |
| | the cluster side: `BeginRequest.spans_partitions`, two-phase commit across partitions (#2062); the resolver for shares in doubt, `Transactions.Outcome`, `phdb cluster txn decide` and the transaction's id on the feed (#2076) | released, 1.3.0 |
| | automatic failover, off by default (D330, #1484): the map's writer under a lease with terms, and elections (#2056); partition failover to the freshest replica (#2069) | released, 1.3.0 |
| | online split and range move (D331, #1499): range moves in the map and their gates (#2075), replica copies and restore across a move (#2080), the change feed across a move (#2084) | released, 1.3.0 |
| | the range's copy and catch-up on the target (#2089, #2107) | released, 1.3.0 |
| | the move's driver, `phdb cluster move-range` (with `--resume` and `--abort`) and `phdb cluster split` (#2130) | released, 1.3.0 |
| | `phdb cluster merge S --into T`, and the removal of the emptied partition (#2131, #2133) | released, 1.3.0 |
| | a balancer (D332, #1485): what it measures, per-partition CPU and device load (#2063, ICR 0142); `phdb cluster move` recorded in the map, with `--abort` (#2092) | released, 1.3.0 |
| | the balancer itself, off by default: the map's writer moves whole partitions between nodes (#2103) | released, 1.3.0 |
| | the balancer's splits and merges, through the online split and merge (#2137) | released, 1.3.0 |
| | semi-synchronous replication, the map's `replica_acks` and `replica_ack_policy` (D335, #2149): acknowledgements (#2236), the wait (#2238), the `ASYNC` fallback (#2256), covered failover and promote, two-step replica changes, covered moves, splits and merges | released, 1.4.0 |
| | spanning transactions covered by replicas, once `replicated_prepares` is adopted (D338, #2375, #2387) | released, 1.4.0 |
| | an old owner's unreplicated tail recorded and replayed: `phdb cluster replay-tail`, `replay_tails`, `failover_rejoin` (D336, #2148, #2316) | released, 1.4.0 |
| | the cluster's adopted features (`adopted_features`); `--cluster-replication-listen` (#2352) | released, 1.4.0 |
| | replica copies: one run per backlog on their own thread (#2319), tablets on one shard (D339, #2361), gathering under load (#2313, C1 #2404), freshness from the owner's stamp (#2385) | released, 1.4.0 |

## Phases
Every gate also requires the phase's GitHub milestone to have no open issues (D62); check with `scripts/phase-gate.sh <phase>`.

| Phase | Gate | Milestone | State |
|---|---|---|---|
| 1. Core engine | Fault-injection suite green | [Phase 1](https://github.com/CodingAnarchy/pigeonhole/milestone/1) | **done** (gate passed 2026-10-08; [0.1.0](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v0.1.0)) |
| 2. Wide-column model | Sparse-wide bench beats hand-keyed RocksDB, and SQLite EAV on throughput, get/put p99 and p99.9 (amended by [D193](design/decisions/phase-2.md#d193)) | [Phase 2](https://github.com/CodingAnarchy/pigeonhole/milestone/2) | **done** (gate met under D193 in official runs 5–6 at main cdfeb56, released as [0.2.0](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v0.2.0): 28.7–30.4K ops/s vs SQLite 27.1–29.8K and RocksDB 20.4K; p99 389–395 µs vs RocksDB 709–791 µs; get p99 11–98 vs SQLite 152–156 µs; put p99 17 vs 172–178 µs; p99.9 528–541 vs 938–1,040 µs). Documented gap: wide, heavily overwritten row reads and scans have p99 ~2× SQLite EAV (the price of MVCC versions), tracked in [#387](https://github.com/CodingAnarchy/pigeonhole/issues/387) for Phase 3 and judged on the reference machine's two baseline gate runs (main f8afbb2d), which replace runs 5–6 as the baseline ([D208](design/decisions/phase-3.md#d208)). In 0.2.0: counter families (D179, D186, D187), blob separation with values up to 4 GiB − 2 (D180, D188) and blob GC (D184), per-family compaction styles (D168), zstd (D175), a file at rest near its live size (D183, D185), the FUSE opt-in (D173), flush-time version GC (D191, D192), and the read/write performance work of #287. |
| 3. Latency engine | Goals-table p50/p99 met; within 1.5× of RocksDB; every roadmap item and Goals-table target in the [#406](https://github.com/CodingAnarchy/pigeonhole/issues/406) checklist done, on the reference hardware ([D197](design/decisions/phase-3.md#d197)) | [Phase 3](https://github.com/CodingAnarchy/pigeonhole/milestone/3) | **done** (gate run on 2026-10-20 at 516b59b8 and released as [0.3.0](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v0.3.0): passed, the owner's judgment, with memtable lookup accepted under [D239](design/decisions/phase-3.md#d239); the owner carried the remaining gaps to Phase 4 ([#695](https://github.com/CodingAnarchy/pigeonhole/issues/695)): see [Phase 3 gate: results](#phase-3-gate-results)). The reference machine is a Hetzner AX102 ([#405](https://github.com/CodingAnarchy/pigeonhole/issues/405)), runbook [`crates/bench/baselines/phase3-gate`](../crates/bench/baselines/phase3-gate/README.md), results under [`results/`](../crates/bench/baselines/phase3-gate/results/). Numbers measured elsewhere (macOS, CI runners) are reported in PRs and [bench.md](bench.md) and never gate the phase. |
| 4. Hardening and 1.0 | File format frozen | [Phase 4](https://github.com/CodingAnarchy/pigeonhole/milestone/4) | **done**, released as 1.0.0. The release gate ran on 2026-10-30 at `main` [`790ae3a0`](https://github.com/CodingAnarchy/pigeonhole/commit/790ae3a0): the Phase 2 floors (D193) and the 1.5× RocksDB bar pass; the remaining FAIL lines are the accepted 1.0 gaps listed below. The gate checklist's final state is in [Phase 4 progress](#phase-4-progress). |

## Phase 4 progress
Phase 4 shipped as 1.0.0. Main was versioned 0.4.0 during the phase (#775) because it changed public API and the file format. The gate checklist is [#695](https://github.com/CodingAnarchy/pigeonhole/issues/695). This table is its state at the release gate, main `790ae3a0` (2026-10-30): **done** (with its PRs), **in flight** (the open PR and agent), **open**, or **deferred** (moved past 1.0 with the owner's OK).

| #695 item | State |
|---|---|
| Baseline cleanup (test hooks, debug output, dead code) | **done** (#951). The owner's follow-on rule that tests run production paths, not test-only ones, is **done** too (#1084, #1087, ICR 0089). |
| Stable C ABI | **deferred** to post-1.0 (#690, [D250](design/decisions/phase-3.md#d250)). |
| Arrow export | **done** (#691: #822, #823, #825; [guide](guide/arrow.md)). |
| CLI and dump tools (`phdb`) | **done on main** (#692: info, check, dump, load, backup, compact, schema and the shell; [CLI guide](guide/cli.md)). `phdb mcp`, an MCP server for AI agents, shipped in 1.1.0 (#1249; [guide](guide/ai-agents.md)). `pigeonhole-cli` 1.1.0 is on crates.io (`cargo install pigeonhole-cli`). |
| Python bindings (`pigeonhole-db`) | **done on main** for 1.1.0 (#696, D307, ICR 0102): the core API, stubs, tests and CI wheels; vectors, multi-get, traversal, row pages and byte budgets; the change feed; and `pigeonhole.memory` ([guide](guide/python.md)). Published to PyPI with 1.1.0 (`pip install pigeonhole-db`). |
| Multi-process readers, 1.0 hardening | **done** (#693: #39 by #894, #150 by #898, #683 by #846 and #848; #397 deferred by the owner; the reader row cache #926). |
| OCC transactions, 1.0 hardening | **done** (#694; #655 by #679). #656 is deferred. |
| File format frozen | **done** ([D269](design/decisions/phase-3.md#d269), #496: #850, #851, #853, #858, #863; format 4, [`FORMAT.md` §13](../FORMAT.md#13-compatibility-promise)). The upgrade corpus of 0.2.5 and 0.3.3 files is #1064; the corpora of 1.0.0- and 1.1.0-written files are `tests/corpus/v1.0.0/` and `tests/corpus/v1.1.0/`, each committed with its release. |
| Golden files frozen at 1.0 | **done** (`crates/format/tests/golden-frozen.txt`, append-only, checked by `tests/golden.rs`). |
| The compatibility promise for users, semver policy per public crate | **done** ([D282](design/decisions/phase-3.md#d282), [D283](design/decisions/phase-3.md#d283); the README's crates table; [Versions and compatibility](guide/concepts.md#versions-and-compatibility)). |
| The public API frozen for 1.0 | **done** (ICR 0085 #1042, ICR 0086 #1044, ICR 0087 #1046, ICR 0088 #1048 and #1089). `scripts/public-api.sh` now checks `pigeonhole` and `pigeonhole-arrow` against committed snapshots (#1050). |
| Hardening carried in | **done:** #620 (#788, #796, #821, #828, #836, #837), #150, #39. **Closed by the owner's triage (2026-10-26):** #310, #176. **Deferred:** #685, #674, #643, #616, #609, #537, #535, #533, #487, #398, #123, #35, #647, #656. |
| The 1.0 release (version bump, tag, publish) | **done:** 1.0.0. |

**The D280 bars** ([D280](design/decisions/phase-3.md#d280): goal 1.0×, floor 1.2×), from the 0.3.0 gate's findings, as they stood at the release gate (2026-10-30, `790ae3a0`):

| Issue | State |
|---|---|
| #708 transfer | **accepted gap** at `Buffered` for 1.0 (owner, 2026-10-28; [guide note](guide/transactions.md), #1024). Post-1.0 work: #1023. |
| #709, #749 async at 16 in flight | **Owner decision (2026-10-29): judged at equal client threads** ([D280](design/decisions/phase-3.md#d280) amended). Async 16×16 against sync on the same 16 threads, with sync at 256 threads reported beside it. **Met** (#1086, #1088). At the release gate (main 790ae3a0), async16 against sync t16 is 1.02×/1.00× on ycsb-c and 3.19×/1.05× on ycsb-a (default/buffered; bar 0.83×). Async p99 is 0.08× (ycsb-c) and 0.57–0.58× (ycsb-a) of sync t256's. Against sync t256, throughput is 0.74×/0.74× and 1.03×/0.92×. |
| #710, #816 application-owned | **passed** (owner): with 4 background workers ([D284](design/decisions/phase-3.md#d284)), 1.03×/0.94× of engine-owned at the release gate (buffered/default). The `Buffered` p99.9 follow-up is #1013. |
| #711 time-series-range | **passed** ([D288](design/decisions/phase-3.md#d288), #994). At the release gate, RocksDB does 0.61×/0.67× Pigeonhole's throughput, and Pigeonhole's p99 is 0.38×/0.29× RocksDB's (buffered/default). |
| #712 ycsb-e short scans | **done** ([D293](design/decisions/phase-3.md#d293), #1029). On the box, buffered went from 178.6K to 207.4K ops/s and p99 from 285 to 182 µs. #974 part A stays parked. |
| #713 counters | **passed** (owner, judged at equal memory as #759; [D287](design/decisions/phase-3.md#d287), [D291](design/decisions/phase-3.md#d291)). |
| #715 durable backup | **passed** (#962). At the release gate, a backup under load takes 580/615 ms, 0.46×/0.47× of RocksDB BackupEngine's full copy (buffered/default). |
| #759 reads beside writes | **accepted gap** for 1.0 (owner, 2026-10-29; guide section #1068). Post-1.0 work: #1069. |
| #760 sparse-wide put p99 | **accepted gap** for 1.0, closed in favour of #1176 (post-1.0: the commit path's cross-thread hand-off). The load controller is the default ([D289](design/decisions/phase-3.md#d289), #1082); at the release gate, put p99 is 41 µs (2.4× RocksDB's) on the default `CpuProfile::Embedded` and 26–27 µs (about 1.6×) on `Server`. |
| Phase 2 floors | **pass** at the release gate, both runs (#1059 fixed by #1062; [D193](design/decisions/phase-2.md#d193)). |

## Phase 3 gate: results
Measured on the AX102 in the 2026-10-20 window at `516b59b8` ([results](../crates/bench/baselines/phase3-gate/results/2026-10-20/summary.md)). Earlier runs (2026-10-11, 2026-10-12, 2026-10-13, the pre-release run of 2026-10-14 that added the contended step, 2026-10-14c, stopped early, 2026-10-18, and 2026-10-19 at `5933e23e`, after which the cross-shard rows were fixed) are under [`results/`](../crates/bench/baselines/phase3-gate/results/).

| #406 item | Result |
|---|---|
| io_uring backend, default on Linux | **done.** `IoBackend::Auto` is the default ([D218](design/decisions/phase-3.md#d218)); application-owned mode has a completion fd, `Shard::wait` and no engine threads ([D202](design/decisions/phase-3.md#d202), #408, ICR 0035); readahead 16 blocks, no merging ([D222](design/decisions/phase-3.md#d222), #431). |
| Direct I/O | **done** (#403). |
| Owned block cache, tuned | **done** (#18, #57, #372). |
| Row cache | **done:** on by default, 64 MiB ([D216](design/decisions/phase-3.md#d216)). |
| Group commit tuning, group sync depth | **done:** depth 2 on Linux, 1 on macOS ([D221](design/decisions/phase-3.md#d221)), rollover and pin work off the commit path ([D200](design/decisions/phase-3.md#d200), [D206](design/decisions/phase-3.md#d206)); `wal_pin_bytes` stays 2× the budget ([D229](design/decisions/phase-3.md#d229)). |
| Async API | **done** (#42; [D196](design/decisions/phase-3.md#d196)). |
| Point get in memory: p50 < 2 µs, p99 < 10 µs | **pass:** p50 0.80 µs, p99 5.98 µs. |
| Memtable lookup ≤ 300 ns at 2^18 entries (#17; [D230](design/decisions/phase-3.md#d230), accepted to 354 ns by [D239](design/decisions/phase-3.md#d239)) | **accepted** (D239): 338 ns at 2^18 entries; 483 ns at 1M. |
| Point get on cold data: one I/O | **pass:** 1.05 device reads per get, p99 192 µs. |
| Durable group commit: > 1M cells/s, p99 < 200 µs (16 shards × 16 in flight, [D226](design/decisions/phase-3.md#d226)) | **pass:** 10.07M cells/s, p99 133 µs; in the engine p99 98 µs. |
| Ordered scan from cache: > 1 GB/s per core | **pass:** 6.75 GB/s ([D205](design/decisions/phase-3.md#d205)) |
| Open to first read: < 5 ms | **pass:** median 2.94 ms on io_uring, 3.41 ms on pread. |
| Thread-per-core scaling: ≥ 0.8 × N (engine scaling up to one chiplet, [D231](design/decisions/phase-3.md#d231), [D238](design/decisions/phase-3.md#d238)) | **pass:** 1.00, 1.16 and 1.02 at N = 1, 4 and 8; N = 16 reported, 0.65. |
| Balancer placement: busiest share ≤ 1.25/N ([D223](design/decisions/phase-3.md#d223), [D231](design/decisions/phase-3.md#d231)) | **pass:** busiest 29.3%, 15.1% and 7.5% at N = 4, 8 and 16. |
| Within 1.5× of RocksDB on every workload | **pass** in both runs; cross-shard-contention RocksDB 0.96–0.97× throughput, p99 1.28–1.33×. |
| Contended cross-shard commits ([D246](design/decisions/phase-3.md#d246), amended by [D251](design/decisions/phase-3.md#d251)): within 1.5× of RocksDB; tablets on ≥ 0.8× off with packing on (with packing off from 2026-10-14 until #707 closed, 2026-10-22); ≤ 0.1 wasted rounds per cross-shard commit; no `Busy`; p99 ≤ 1.5× RocksDB's batch p99, ≤ 2 ms at `Buffered`, ≤ 1 ms at `GroupSync` | `all`: **pass** (tablets on 1.00–1.01× packing off, 0.012–0.013 wasted rounds, no `Busy`, p99 137 µs, 1.28–1.32× RocksDB's). Contended `GroupSync`: **pass** (RocksDB 1.03×, p99 255 µs, 1.20× RocksDB's). Contended buffered: **outside, accepted** (RocksDB 1.34× throughput, p99 2.95×; tablets on 0.97× packing off; #767, since closed as overtaken: [D266](design/decisions/phase-3.md#d266), #808, removed the share reports behind it). |
| Contended, 16 threads on the default options ([D247](design/decisions/phase-3.md#d247)): within 1.5× of RocksDB and SQLite, at D108 parity and at the default durability | **outside, accepted for Phase 4.** Buffered: ycsb-e (RocksDB 3.90×), cross-shard-contention (RocksDB 1.34×, p99 2.95×), counters. Default: ycsb-e (RocksDB 3.27×), ycsb-f (SQLite p99 2.04×), cross-shard-contention (SQLite p99 2.29×), counters. |
| Phase 2 floors ([D193](design/decisions/phase-2.md#d193)) against the AX102 baselines ([D208](design/decisions/phase-3.md#d208)) | **pass** (both runs). |
| D193 instruction ceilings; #387 | **ceilings hold** (CI). #387: row read 1.28× and 1.34×, scan 1.12× and 1.22× (within 1.5×). |
| Run-to-run reproducibility (runs of 10 s or more, [D243](design/decisions/phase-3.md#d243), with [D259](design/decisions/phase-3.md#d259)'s absolute floors) | **outside, accepted for Phase 4** (#768): group-commit at 16 clients, throughput −21% and p99 +49% (run 1 a fast outlier); RocksDB's one-client adjacency throughput also moved −20.1%, its own variance. |

**Carried to Phase 4** (owner, 2026-10-14, 2026-10-19 and 2026-10-20; triaged under [#695](https://github.com/CodingAnarchy/pigeonhole/issues/695)): cross-shard commits after packing regrows a store (#767; closed 2026-10-29 as overtaken: [D266](design/decisions/phase-3.md#d266), #808, removed the share reports it came from), contended ycsb-f against SQLite at `GroupSync` (#755), reads beside writes (#759), the sparse-wide put tail at buffered (#760), the run-to-run miss on group-commit at 16 clients (#768); contended short scans (#712), counters (#713), transfer (#708), cross-shard tails and packing (#707), the mover stopping early (#735), the put tail on thinly loaded shards (#738) and the regrow after a packed load (#744); and the reported rows the gate flags: the async API at 16 in flight (#749, #709), application-owned mode (#710), time-series-range (#711).

## What's in 0.3.0
The full list, with an upgrade guide, is the [changelog](../CHANGELOG.md#030---2026-10-20).
- **Commits:**
  - a commit is visible once applied, before its fsync, and returns once durable at its level ([D227](design/decisions/phase-3.md#d227), amends D19); durable snapshots and `backup_durable` keep the old view (ICR 0037; shared-memory layout 2);
  - concurrent durable commits share group syncs ([D207](design/decisions/phase-3.md#d207), [D221](design/decisions/phase-3.md#d221));
  - no engine-wide writes on the commit path ([D236](design/decisions/phase-3.md#d236)), and an application-owned `run_once` returns once it settles an awaited commit ([D237](design/decisions/phase-3.md#d237));
  - a client waits 50 µs before parking ([D253](design/decisions/phase-3.md#d253)) and a shard 200 µs ([D198](design/decisions/phase-3.md#d198), amended); a conditional commit waits for the next group only when its group wrote the cell it reads ([D260](design/decisions/phase-3.md#d260)); and engine-owned flush and compaction run on threads of their own ([D252](design/decisions/phase-3.md#d252));
  - WAL rollover, spare preparation, file growth and WAL pin passes off the commit path ([D200](design/decisions/phase-3.md#d200), [D206](design/decisions/phase-3.md#d206)); fewer copies and allocations per commit (#320).
- **Cross-shard commits:** a commit's timestamp stays in seqno order with its participants' writes ([D244](design/decisions/phase-3.md#d244), #653; also in 0.2.3), checked exactly by seqno so contention costs few retries ([D245](design/decisions/phase-3.md#d245), #637, #655); an overlap with an undecided share is retried, not a `Conflict` ([D249](design/decisions/phase-3.md#d249)); a flush reports its settled shares in one message per shard ([D254](design/decisions/phase-3.md#d254)), rescans its shares only when their slots flushed (#761), and pops its WAL checkpoint in bounded batches (#764, #727).
- **Async front door:** an async form of every data operation, on by default (#42, [D196](design/decisions/phase-3.md#d196)).
- **I/O:** io_uring by default on Linux ([D218](design/decisions/phase-3.md#d218)), direct I/O (#403), application-owned mode with no engine threads, `Shard::wait` and `Shard::waker` ([D202](design/decisions/phase-3.md#d202), ICR 0035).
- **Reads:** one-I/O cold gets (ICR 0039, [D215](design/decisions/phase-3.md#d215)), stale-tail and SST column skips ([D194](design/decisions/phase-3.md#d194), [D199](design/decisions/phase-3.md#d199), ICR 0041), the row cache on by default ([D201](design/decisions/phase-3.md#d201), [D216](design/decisions/phase-3.md#d216)), scan readahead ([D222](design/decisions/phase-3.md#d222)), block-cache hits that scale across threads (#18).
- **Placement and threads:** one shard per physical core ([D220](design/decisions/phase-3.md#d220)), threads pinned by default ([D235](design/decisions/phase-3.md#d235)), balancer packing, damping and closed-loop rules ([D214](design/decisions/phase-3.md#d214), [D217](design/decisions/phase-3.md#d217), [D224](design/decisions/phase-3.md#d224)), packing sized by the commits in flight, cross-shard ones at every participant ([D257](design/decisions/phase-3.md#d257), [D262](design/decisions/phase-3.md#d262)), that counts group syncs, stalls and pool work as busy and grows past a saturated shard ([D248](design/decisions/phase-3.md#d248), [D251](design/decisions/phase-3.md#d251), [D255](design/decisions/phase-3.md#d255), [D256](design/decisions/phase-3.md#d256)), and a bulk-loaded table that splits while compacting ([D241](design/decisions/phase-3.md#d241)).
- **Stalls and failures:** the L0 stall at 2× `l0_trigger` ([D234](design/decisions/phase-3.md#d234)), a per-write stall timeout ([D240](design/decisions/phase-3.md#d240)), cross-shard retries until that timeout ([D241](design/decisions/phase-3.md#d241)), room waits that freeze the largest memtables ([D124](design/decisions/phase-1.md#d124), #642), `ErrorCode::OutcomeUnknown` with `Closed` meaning not committed (ICR 0038), the health check with its [recovery guide](guide/recovery.md) (ICR 0040), and `engine_metrics()` as documented public API (ICR 0044).
- **Gate method:** group commit judged under full load ([D213](design/decisions/phase-3.md#d213), [D219](design/decisions/phase-3.md#d219), [D226](design/decisions/phase-3.md#d226)); scaling and placement judged apart ([D231](design/decisions/phase-3.md#d231)), up to one chiplet ([D238](design/decisions/phase-3.md#d238)); the bench settles, warms up until placement settles, and judges runs of 10 s or more with absolute latency floors ([D233](design/decisions/phase-3.md#d233), [D242](design/decisions/phase-3.md#d242), [D243](design/decisions/phase-3.md#d243), [D259](design/decisions/phase-3.md#d259)); contended p99 reported per operation type ([D261](design/decisions/phase-3.md#d261)); the memtable target's size and its acceptance ([D230](design/decisions/phase-3.md#d230), [D239](design/decisions/phase-3.md#d239)); contended cross-shard commits and every public operation under contention on the default options ([D246](design/decisions/phase-3.md#d246), [D247](design/decisions/phase-3.md#d247)); a trimmed file system before every step ([D258](design/decisions/phase-3.md#d258)).
- **Considered and not adopted:** [D228](design/decisions/phase-3.md#d228), [D232](design/decisions/phase-3.md#d232).
- **Releases from `release/0.2.x`, also in 0.3.0:** [0.2.1](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v0.2.1) (D209) and [0.2.2](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v0.2.2) (the cross-shard close fixes, [D225](design/decisions/phase-3.md#d225), #591, #597) and [0.2.3](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v0.2.3) (the cross-shard timestamp order, D244 and D245 without the room refusal).

## 1.1.0
Everything below shipped in [1.1.0](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.1.0) (2026-11-04), on `main` since 1.0.0. [1.0.1](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.0.1) (2026-10-31, from `release/1.0.x`) backported the D300 fix (#1208), [1.1.1](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.1.1) (2026-11-05, from `release/1.1.x`) the async nearest search's column-limit fix and the engine `ScanCursor`'s mid-row fix (#1550), and [1.1.2](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.1.2) (2026-11-10, the same branch) the backup-size fix (#1615, #1672). [1.1.3](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.1.3) (2026-11-13, from `release/1.1.x`) change feed fixes (#1810, #1833, and keeping the feed across a rollback from 1.2), the WAL feature-bit refusal (#1735) and `shrink` after `compact` (#1765). The per-change list is the [changelog](../CHANGELOG.md).
- **Wide rows, multi-get and traversal** (#489): a row walked cell by cell or in pages with resumable positions ([D297](design/decisions/phase-3.md#d297)), multi-get over a `KeySet` ([D299](design/decisions/phase-3.md#d299)), breadth-first traversal inside the engine ([D304](design/decisions/phase-3.md#d304)), sync and async; the guide's [Graphs](guide/graphs.md).
- **Vectors** (#490, [D303](design/decisions/phase-3.md#d303), ICR 0098): vector families (`f32`, `i8`, bits, and `f16`/`bf16`, ICR 0104), exact `nearest_*` search ([D296](design/decisions/phase-3.md#d296)); and **`pigeonhole-vector`**, an IVF index ([D306](design/decisions/phase-3.md#d306), ICR 0100) with bulk loads, background rebalancing, reader processes, writes in a caller's transaction and prefixed searches; the guide's [Vectors](guide/vectors.md).
- **Byte-budgeted reads** (#1250, [D308](design/decisions/phase-3.md#d308), ICR 0103): `read_within` on scans and multi-gets, and `Nearest::run_within`, with resumable positions; [Scans and filters](guide/scans-and-filters.md).
- **Full-text search, `pigeonhole-text`** (#1247, [D309](design/decisions/phase-3.md#d309), ICR 0105): a BM25 index over a source column, written in your transaction; phrases with slop, fuzzy terms, MaxScore, highlighting, Unicode normalisation, reader processes; the guide's [Full-text search](guide/text-search.md). Positional skipping for common-word phrases is Post-1.0 (#1334).
- **The change feed** (#1248, [D310](design/decisions/phase-3.md#d310), ICR 0106): committed changes of some tables as whole commits in order, with retention across opens, resumable tokens, durable or visible delivery, reader-process feeds (#1361), and async streams in the writer (#1407); the guide's [Change feed](guide/change-feed.md). A read-only open (`Options::read_only`, ICR 0109) and `Pigeonhole::same_database` (ICR 0110) came with it.
- **Agent memory, `pigeonhole-memory`** (#1251, [D311](design/decisions/phase-3.md#d311), ICR 0107; T1–T9, #1335–#1343): namespaced memories with a pinned embedding model, exact and near-duplicate dedup, links and supersede; hybrid recall fused by RRF within a byte budget, with graph expansion; forgetting and consolidation; memory events from the change feed and a feed-driven consolidation loop; optional IVF recall for large namespaces; recall measured on LongMemEval and LoCoMo (T5); the guide's [Agent memory](guide/agent-memory.md).
- **Python and Ruby bindings** (#696, D307, ICR 0102; #697, ICR 0111): the [Python](guide/python.md) and [Ruby](guide/ruby.md) guides. Python publishes as `pigeonhole-db` on PyPI, and Ruby as the `pigeonhole-db` gem (required as `"pigeonhole"`), with native gems for seven platforms and a source gem for the rest.
- **`phdb mcp`** (#1249), an MCP server for AI agents, with `nearest`, a traversal cache, change-feed tools and the memory tools (T7); the guide's [Using Pigeonhole from AI agents](guide/ai-agents.md).
- **Engine and performance:** adaptive shard spinning as the `Embedded` default (#1176, D198's third amendment), the WAL's CRC32C through `crc-fast` (#1366), and a memtable row skip that seeks after 64 entries (#1426).
- **Aggregate families** ([D294](design/decisions/phase-3.md#d294), #487): min, max and HyperLogLog (distinct count) families beside counters (#1194, #1200, #1202). They're behind the first `incompat` feature bit, so a file holding one is refused by 1.0.x. ICR 0094; the guide's [Data modeling](guide/data-modeling.md#min-and-max).
- **More aggregate families** ([D298](design/decisions/phase-3.md#d298), #488, ICR 0096), all in 1.1.0:
  - **Kinds:** bitwise OR/AND/XOR over `u64`, `f64` min and max (#1213); an exact `f64` sum and mean/variance (#1220); fixed-bucket histograms and log-linear quantile sketches (#1221); bloom filters, with `aggregate_bytes` elements for bloom and HLL (#1224); roaring `u32` sets (#1295).
  - **Large values:** bloom and set values may be separated into blob files, and compaction folds new inputs into them (#1246).
  - **Checkpoints:** a read keeps a folded value once the inputs it folded add up to a quarter of the value's size, for every kind (#1310). That replaces #1246's 4 KiB and #1295's 256 KiB caps.
  - **Compatibility:** all are under `incompat` bit 0, like D294's.
  - **Docs:** the guide's [Data modeling](guide/data-modeling.md#bitwise-and-f64-aggregations).
  - **Deferred:** the candidates D298 didn't take are in #1317.
  - **Still owed:** §7's box measurement of the hub case (common neighbours of two 2M-element sets, ≤ 2 ms), #1319.
- **Two version lines** ([D295](design/decisions/phase-3.md#d295), #1196): the internal crates are at 2.0.0, and the public crates stay on 1.x.

## 1.4.0
Everything below shipped in [1.4.0](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.4.0) (2026-12-11), on `main` since 1.3.0. The per-change list, with the upgrade and rollback notes, the release gate's numbers and the known issue, is the [changelog](../CHANGELOG.md). The internal crates' line is at 3.2.0 ([D295](design/decisions/phase-3.md#d295)), the public crates at 1.4.0, `pigeonhole-otel` at 0.1.3 and `pigeonhole-embed` at 0.1.1. Files stay in format 4, with no new `incompat` bit.
- **Clusters** ([Waiting for replicas](guide/serve.md#waiting-for-replicas-replica_acks-140)):
  - **Semi-synchronous replication** ([D335](design/decisions/phase-3.md#d335), #2149): `replica_acks` makes a write wait for k replicas, a failover promotes only a replica holding every acknowledged write, and moves, splits, merges and spanning transactions ([D338](design/decisions/phase-3.md#d338)) keep the cover. Its cost at k = 1 on the AX102, from the release gate: 0.887× throughput at 256 writers and +2.0 ms p99 at 256 paced writers, inside the owner's amended bars.
  - **An old owner's tail** ([D336](design/decisions/phase-3.md#d336), #2148): recorded at a failover or promote, and replayed by `phdb cluster replay-tail` or the map's writer.
  - **Replica copies:** cheaper and fresher (one shard, [D339](design/decisions/phase-3.md#d339); one run per backlog; gathering under load; the owner's stamp), and a replication listener of their own.
  - **Known issue:** at `replica_acks` 0 the tail write latencies (p99 and p99.9) are higher than 1.3.3's (#2401, 1.4.1).

## 1.3.0
Everything below shipped in [1.3.0](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.3.0) (2026-11-24), on `main` since 1.2.0. The per-change list, with the upgrade and rollback notes, is the [changelog](../CHANGELOG.md). The internal crates' line is at 3.1.0 ([D295](design/decisions/phase-3.md#d295)), the public crates at 1.3.0, and `pigeonhole-otel` and `pigeonhole-embed` at 0.1.1. Files stay in format 4; a database that used a transaction across partitions or a range move sets `incompat` bit 2 or 3, which 1.2 refuses. [1.3.1](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.3.1) (2026-11-26, internal line 3.1.1, `pigeonhole-otel` 0.1.2) fixed clusters (failover and promotes, the map writer's election, read replicas, spanning transactions, range moves and the balancer), change feeds across a spanning transaction in doubt, `Index::pack` at a chunk too large for one commit, and free-space punching after an application-owned close; its changelog entry has the rolling-upgrade notes.
- **Clusters** ([Clusters](guide/serve.md#clusters)):
  - **Leases:** a partition serves only under a lease from a majority of the map's nodes ([D326](design/decisions/phase-3.md#d326), #1760), through a rolling upgrade from 1.2 (#2047).
  - **Failover**, off by default: the map's writer under a lease with terms, and a down partition's freshest replica promoted on its own ([D330](design/decisions/phase-3.md#d330), #1484).
  - **Read replicas of a partition**, reads within a staleness bound, and `phdb cluster promote` ([D328](design/decisions/phase-3.md#d328), #1851, #2007).
  - **Transactions across partitions** ([D329](design/decisions/phase-3.md#d329), #1483, ICR 0140), with in-doubt shares resolved on their own and `Transactions.Outcome`.
  - **Agent memory, vector and text indexes on a cluster** (#1915, #1722, ICR 0138, ICR 0139): placed in the map, written by routing, and searched, recalled, verified, bulk-loaded and rebuilt across partitions.
  - **Online range moves, splits and merges** ([D331](design/decisions/phase-3.md#d331), #1499, ICR 0141): `phdb cluster move-range`, `split` and `merge`, each recorded in the map.
  - **Operations:** the balancer, off by default, with whole-partition moves, splits and merges ([D332](design/decisions/phase-3.md#d332), #1485, ICR 0142); `phdb cluster move` recorded in the map; `phdb cluster restore --partition` (#1832); `Admin.Info`, `Flush` and `Compact` on a node (#1852); `/mcp` on every node.
- **Full-text search:** packed indexes, `Index::pack` and `phdb serve --text-pack` (#1585, ICR 0143); faster phrase and common-word searches (#1586); a collection split across indexes (#1722); rebuilds that stop and resume (#1756).
- **Change feeds:** readers read only new bytes, hubs batch their wakes and hand events over in batches (#1737, #2014), and a far-behind drain is linear.
- **Disk and latency:** the data file's free space punched back to the filesystem ([D333](design/decisions/phase-3.md#d333), ICR 0144, #2013), and SST and blob output that starts its writeback as it's written ([D334](design/decisions/phase-3.md#d334), #1991, #2023).

## 1.2.0
Everything below shipped in [1.2.0](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.2.0) (2026-11-13), on `main` since 1.1.0. The per-change list is the [changelog](../CHANGELOG.md). The internal crates' line moved to 3.0.0 ([D295](design/decisions/phase-3.md#d295)); the public crates are at 1.2.0, and `pigeonhole-otel` and `pigeonhole-embed` start their own lines at 0.1.0. From `release/1.2.x`: [1.2.1](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.2.1) (2026-11-14) fixed a feed of every table and `--replica-of` after a rollback to 1.1.x, and reads 1.3's version 3 feed tokens (#1853, #1874); [1.2.2](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.2.2) (2026-11-15) two change feed fixes (#1926, #1937); and [1.2.3](https://github.com/CodingAnarchy/pigeonhole/releases/tag/v1.2.3) (2026-11-15) `phdb cluster close` retrying a failed hash (#1956).
- **`phdb serve`** ([D313](design/decisions/phase-3.md#d313), #1397, [ICR 0112](design/icr/0112-network-api.md)), behind the `pigeonhole-cli` crate's `serve` feature; the guide is [Serving a database](guide/serve.md):
  - **The API:** gRPC and HTTP/JSON on one port, and remote MCP at `/mcp`. It covers data, schema and admin, sessions with transactions and pinned snapshots, graphs and nearest search, the IVF vector index with bulk loads, full-text search, and agent memory with `--memory` (and `--embed-local`).
  - **Security:** TLS, and `read`, `write` and `admin` tokens, optionally limited to namespaces.
  - **The change feed:** one engine subscription per hub, fanned out to every client, with prefix filters. 1.3.0 follow-ups: feed threads that grow at saturation (#1737), and fewer wakes for a sparse prefix subscriber (#1789).
  - **Backups:** made and downloaded through the server.
  - **Read replicas:** `--replica-of`, read-your-writes and `phdb promote` (#1583, #1594).
  - **Running it:** `/metrics` with the engine's metrics through `pigeonhole-otel`'s `Collector` ([D323](design/decisions/phase-3.md#d323), #1687); thread placement and `--affinity` (#1697); a default shard count kept across restarts (#1699); WAL rings sized at start-up (#1681, ICR 0130); and jemalloc in the `phdb` binary (#1670, [D322](design/decisions/phase-3.md#d322)).
- **Clusters** ([D317](design/decisions/phase-3.md#d317), #1482, [ICR 0117](design/icr/0117-static-partitions.md)): one database split across `phdb serve --cluster` nodes by static key-range partitions, with routing, fan-out, transactions, feeds, schema, fencing, moves, backups and `phdb cluster`. [Clusters](guide/serve.md#clusters) has the details.
  - **Done in 1.3.0:** indexed vector and text search, rebuilds and bulk loads across partitions (#1722); read replicas of a partition, and promoting one (#1851); a partition confirmed by a majority of the map's nodes (#1760), and served only under a majority's lease ([D326](design/decisions/phase-3.md#d326)), which holds through a rolling upgrade from 1.2 (#2047); a lower put p99 at feed saturation, since one subscription's subscribers on a node share one merge (#1798); `Admin.Info`, `Flush` and `Compact` on a cluster node (#1852); transactions across partitions (D329, #1483); automatic failover, off by default (D330, #1484); the cluster balancer, off by default, with whole-partition moves, splits and merges (D332, #1485); and online range moves, splits and merges, `phdb cluster move-range`, `split` and `merge` (D331, #1499).
- **Replication in the library** ([D315](design/decisions/phase-3.md#d315), #1436, ICR 0125):
  - `backup_at` and a replica's bootstrap and promotion (#1578), behind `__unstable-replication`;
  - a feed of every table that delivers catalog changes (#1515, #1539).
- **The engine and `pigeonhole`:**
  - a true read-only open, with `Options::read_only(true)` (#1348, #1570);
  - `commit_if_returning` and `return_previous` ([D314](design/decisions/phase-3.md#d314), #1566, #1517);
  - async walks within a row and async key-set cells (#1625, #1665, ICR 0124);
  - caller-runs, an opt-in commit mode in which a committing thread runs its idle shard ([D321](design/decisions/phase-3.md#d321), ICR 0128, #1502);
  - a public `Options::shard_spin` (#1680) and `Options::default_shards` (ICR 0132, #1699).
- **`pigeonhole-otel`** ([D316](design/decisions/phase-3.md#d316), #1458, ICR 0115): the engine's metrics through OpenTelemetry, to Prometheus, Grafana or an OTLP collector, on its own 0.N version line. It includes:
  - the public `LatencyHistogram` behind engine-side commit latency;
  - memtable bytes, group-sync time and feed lag (A2–A4, ICR 0116);
  - a backend-neutral `Collector` for Prometheus text (D323, ICR 0131).

  See [Observability](guide/observability.md).
- **`pigeonhole-embed`** ([D318](design/decisions/phase-3.md#d318), #1345, ICR 0119): local embeddings for `pigeonhole-memory`, on its own 0.N version line.
  - `BAAI/bge-small-en-v1.5` is pinned to a revision and run on the CPU in-process.
  - Its files are downloaded once and checked against pinned SHA-256s.
  - `phdb mcp` and `phdb serve --memory` take `--embed-local` with the `embed-local` feature ([Agent memory](guide/agent-memory.md#which-embeddings)).
- **Python:**
  - native asyncio for commits, transactions, the change feed and the memory store (#1479, ICR 0121, ICR 0123);
  - async recall (#1657);
  - `Table.scan(...).to_arrow()` (#1480, ICR 0120);
  - `return_previous` and `commit_if_returning` (#1445, #1446).
- **Ruby:**
  - Fiber schedulers (#1574, ICR 0126): commits, the change feed's and memory watch's waits, and the memory store's writes, recall and consolidation-loop step let the thread's other fibers run under Async, Falcon or any `Fiber::Scheduler`, with `Fiber.blocking` and `Pigeonhole.fiber_scheduler = false` as opt-outs ([Ruby guide](guide/ruby.md#fiber-schedulers)).
  - `return_previous` and `commit_if_returning` (#1445, #1446).

## Tracked follow-ups
Deferred work is one GitHub issue each, labeled with its crate and phase and assigned to the phase's milestone (D62). The open list is the milestone itself:
[Phase 2](https://github.com/CodingAnarchy/pigeonhole/milestone/2) ·
[Phase 3](https://github.com/CodingAnarchy/pigeonhole/milestone/3) ·
[Phase 4](https://github.com/CodingAnarchy/pigeonhole/milestone/4).

Phase 1 limits closed in Phase 3: write throughput scales with shards ([#154](https://github.com/CodingAnarchy/pigeonhole/issues/154): engine scaling 0.94–1.11 up to N = 8, judged up to one chiplet's cores, [D231](design/decisions/phase-3.md#d231), [D238](design/decisions/phase-3.md#d238)), and open to first read is 2.92 ms ([#158](https://github.com/CodingAnarchy/pigeonhole/issues/158)): a clean reopen waits for no flush, and the first durable commit after it waits for the new WAL files' syncs instead ([D203](design/decisions/phase-3.md#d203)). A file at rest used to be 2–4× its live data; after `compact` and `shrink` it is now 1.05–1.16× above 5 MiB ([#185](https://github.com/CodingAnarchy/pigeonhole/issues/185), [D183](design/decisions/phase-2.md#d183)).
