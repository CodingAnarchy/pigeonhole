### Fixed
- `phdb serve` clusters: a range move's hand-over no longer keeps the range's writes refused for up to `--feed-quiet` (10 s) when its source takes writes outside the range (#2331). The source now sends its position as soon as the fence's seqno is recorded, so the hand-over takes well under a second, as documented. 1.3.0 to 1.3.2 waited for the next progress event. No write was lost.
