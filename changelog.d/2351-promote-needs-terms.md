### Fixed
- `phdb cluster promote` of a partition with `replica_acks` needs writer terms, and without them it's refused with a message naming the map's `"failover": true` (and a partition's `FAILOVER_MODE_OFF` to keep automatic failover off). Before, such a promote was refused by the map's two-step check with a message about `replicas_leaving` (#2351).
