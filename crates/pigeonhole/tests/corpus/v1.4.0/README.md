# The 1.4.0 corpus

This directory holds the database files written by the 1.4.0 release build, which every later build must open, read exactly, write and check ([FORMAT.md §13](../../../../../FORMAT.md#13-compatibility-promise)).

1.4.0 adds nothing to the file format: no new `incompat` bit, table, record or layout. A replica's inert prepared shares (D338) are rows in its state table, and a promote converts them through the ordinary prepare path. So this corpus has the 1.3.0 corpus's entries, as 1.4.0 writes them, plus `xshard_crash` (#2145, #2198), which was added after 1.3.0 was frozen:
- **`xshard_crash`:** internal cross-shard commits whose Prepare and Decision records are on two WAL streams, two tables on different shards, left by a process crash, so a reopen replays them.

**Not covered:** `incompat` bit 1 (D327) is reserved, and no build sets it. Nothing in doubt is frozen: a file with a transaction still in doubt, or a replica holding an inert prepared share, would bind every later build to keep it decidable.

**How it was written:** at the 1.4.0 release, from the release commit with the workspace version at `1.4.0`, by `scripts/release-corpus.sh 1.4.0`, with the `pigeonhole` crate's `__unstable-replication` feature (for the `replica` and `range_move` entries) and `__unstable-txn-prepare` feature (for `spanning_txn`). That gave:
- one directory per entry of `tests/corpus.rs`'s `entries()`, laid out like `format4/`;
- `frozen.txt`, each file's length and xxh3-64;
- for the entries built on the public API, `expected-extra.txt`: what the index's or store's `verify`, or the feed's retained commits, read back.

The generator refuses to run from any other version, and refuses to run again now that `frozen.txt` exists.

**The corpus is frozen.** `release_corpus_entries_open_read_check_and_write` checks every file against `frozen.txt`, and every entry against its `expected.txt` and `expected-extra.txt`. A build without one of those features still checks the entries that need it against `frozen.txt`, but can't open them, so it skips them; CI's `--all-features` run opens them. A build that fails the check breaks the promise: fix the build, never the corpus. This README isn't in `frozen.txt`, so its wording can change.
