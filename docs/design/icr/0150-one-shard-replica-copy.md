# 0150: a database with every tablet on one shard

**Status:** Approved (coordinator, 2026-11-30; D339, the D335 bar ruling).

## Change

Hidden, serve-only additions with no 1.x promise.

**`pigeonhole-engine`:**

```rust
pub struct EngineOptions {
    // ...
    /// D339: every tablet on shard 0 (default off). Only read with `tablet_changes` on.
    pub tablets_on_one_shard: bool,
}
```

**`pigeonhole`:** `Options::tablets_on_one_shard(bool)`, `#[doc(hidden)]`, which sets it.

No format, WAL or feed change. The option is process-local: the file records nothing of it.

## Semantics

- **At open,** every tablet goes to shard 0 (`Catalog::place` with every tablet preferring shard 0, whatever its slots). An in-doubt external share's pinned tablet still goes to its pinned shard first. D140's chunk sizing counts the slots as placed.
- **For the open:**
  - the balancer tries none of the steps that hand a tablet to another shard (packing, skew, consolidation), so size splits onto the shard itself and merges run as on any shard, and nothing is claimed for a change it won't make. A change handing a tablet elsewhere is dropped as a backstop;
  - a table created during the open gets its tablet on shard 0 (the manifest applies a new `PutTablet` as for one shard).
- **An open without it** places the tablets as D139 does, over every shard.
- **Explicit tablet requests** (test hooks) aren't filtered.

## Callers

- `phdb serve` (`cluster/start.rs`, `open_partitions`): every cluster replica copy it opens, at start and while serving. A bootstrap's swap and an automatic recovery's reopen keep it (both reopen with the handle's options, `reopen_options`).
- Engine: `engine.rs` (the open), `catalog.rs` (`place`), `shard/tablets.rs` (`choose`, `decide`), `manifest.rs` (`new_tablet_shards`).
- No other crate changes.
