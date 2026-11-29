### Added
- **`phdb cluster replay-tail` replays an old owner's commits to text indexes, vector indexes and the memory store** (D336 PR 3b, #2148). In 3a such a commit was refused whole. Now each is replayed as one transaction through the index's or the store's own path:
  - A text document or a vector the old owner wrote is searchable or found once the replay commits. It's skipped as `superseded` when the new owner changed it since.
  - A plain write to a text index's source column goes in as written, unindexed as before, and is named `text_bypass`.
  - A vector index's own rebalancing is skipped as `derived_only`.
  - A memory store's commit is replayed whole, keeping its ids, or refused whole and named:
    - `memory_newer`: something it touches changed since;
    - `memory_dedup_taken`: its text was remembered since;
    - `memory_config`: a change to the store's configuration.
  - The consolidation loop's saved state isn't replayed.
