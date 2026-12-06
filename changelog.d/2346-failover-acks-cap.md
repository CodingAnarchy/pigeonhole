### Fixed
- A cluster map with `replica_acks_failover` above its `replica_acks` is refused. That field is a raise's lower k, and above `replica_acks` a failover could claim COVERED without a write acknowledged under the lower k (#2341, #2346).
