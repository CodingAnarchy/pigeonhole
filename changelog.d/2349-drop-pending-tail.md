### Fixed
- `phdb cluster drop-partition P` on a failed-over owner is refused while that node's file holds P's PENDING tail, naming `phdb cluster replay-tail P [--discard]` (D336 §9's guard, #2335, #2349). Before, the drop moved the file aside between replays, and the replay could then only discard the tail.
