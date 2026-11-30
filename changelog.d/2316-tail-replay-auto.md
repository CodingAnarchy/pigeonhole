### Added
- **`phdb serve` clusters replay an old owner's tail, and rejoin the old owner, on their own** (D336 PR 4, #2148). Both are off by default; set them with `set-map`:
  - **`replay_tails`** (the map's), overridden per partition by `Partition.replay_tail`. The map's writer replays each PENDING tail itself, as `phdb cluster replay-tail` does. It closes the old node's fenced partition, starts the replay on the owner, resumes it after a stop, and sets the tail DONE.
  - **`failover_rejoin`**, D330's reserved flag, now active. Once a tail is DONE or DISCARDED, the writer adds its old node back to the partition's replicas. It moves the old file aside into `.phdb-dropped`, and the node's copy bootstraps from the owner. This happens once: a replica the operator drops later isn't added back.
  - `/metrics` adds `pigeonhole_cluster_tail_auto_total{partition,action}` on the writer and `pigeonhole_cluster_tail_replay_behind{partition}` on the owner.
### Fixed
- `phdb cluster replay-tail --dry-run` reports its durable mark, not the end it read to. A finished dry run no longer looks like a finished replay, so a hand-made DONE after one is refused.
