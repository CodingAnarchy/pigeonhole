# 0151: a memory's creation time, set by the caller

**Status:** Approved (coordinator, 2026-12-07; ai1249; seconded by simp724 on the PR).

## Change

Additive, to `pigeonhole-memory`'s `Memory` builder (`#[non_exhaustive]`, so no caller changes):

```rust
impl Memory {
    /// Its creation time, in µs since the Unix epoch, instead of the wall clock at the write.
    pub fn created_us(mut self, created_us: u64) -> Self;
}
```

`Store::remember`, `Store::remember_in` and `Store::prepare_remember` use the given time where they read the wall clock now (`now_us()`). That one time is the new memory's id time (`new_rid`) and the time its source is stamped with. Without the builder, nothing changes.

## Why

Two uses:

- **Importers and migrations.** A memory's age drives recall's recency, `ForgetPolicy::max_age` and a consolidation loop's minimum age, and it's read only from the id. An application moving its memories from another system, or from one store to another, had no way to keep their ages. Every imported memory was new.
- **A deterministic benchmark.** The callgrind `memory-recall` row (memshapes) moved about 2.5% (11.28M → 11.57M instructions a recall) on base and head alike, with the wall clock. An id's first 8 bytes are `u64::MAX − created_us`, big-endian. While byte 3 of that is 0x00, which happens for 71.6 minutes in every 12.7 days, every memory key in the setup needs a zero-byte escape, and `key::unescape_runs` doubles in the profile. Byte 4 does the same for 16.8 s of every 71.6 minutes. With this builder, memshapes writes its 2,000 memories at fixed times, a second apart, with no 0x00 in their time bytes. The ceiling stays as it is.

## Semantics

- Any `u64` is accepted. Recall's age and the forget pass's age saturate at 0, so a time later than the clock makes a memory brand new until the clock passes it. It is not refused.
- An id's 8 random bytes are drawn as before, so two memories given the same time get different ids.
- A write that merges into an existing memory (exact or near dedup) keeps that memory's id and time. The source it adds is stamped with the given time.
- `Remembered`, `StoredMemory` and the stored layout are unchanged. The time was always in the id. Only its source is new.

## Callers

- `crates/bench/examples/memshapes.rs`: the setup's memories.
- Nothing else changes. The Python binding, `phdb memory` and `/mcp`, the `Remember` RPC and the embedding crate keep the wall clock, and can expose the builder later if asked.

## Open questions
_None._
