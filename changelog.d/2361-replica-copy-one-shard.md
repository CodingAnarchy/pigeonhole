### Changed
- `phdb serve` clusters: a partition's replica copy keeps every tablet on one of its shards, so each run it applies commits on one shard, never across shards (D339). The copy's file keeps its shard count, and a promoted copy spreads its tablets over every shard as it opens as the partition. The copy's writes get one shard's share of its memtable budget (#2361).
