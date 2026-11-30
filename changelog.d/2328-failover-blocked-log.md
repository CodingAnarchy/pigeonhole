### Changed
- `phdb serve` clusters: the map's writer logs why it can't fail a partition over (#2324). It logs a line when a down partition is first blocked, when the reason changes kind, and when it's no longer blocked. Before this, the reason showed only in `phdb cluster status`'s `failover_blocked`. A reason whose numbers move each round, such as how stale a copy is, logs once.
