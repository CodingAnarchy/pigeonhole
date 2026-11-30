# 0117: static partitions across `phdb serve` nodes (the partition map, `Cluster.*`, the cluster scope)

**Status:** Approved. The number is from the coordinator. The design is D317 ([#1482](https://github.com/CodingAnarchy/pigeonhole/issues/1482#issuecomment-6637596392), revision 2): perf287's and cli692's reviews are folded in, and the owner signed it off on 2026-11-04. cli692 agreed to ticket 1's serve shapes, and the coordinator chose the `SetMap` error code (2026-11-09). This file grows with D317's tickets. Ticket 1 is below; later tickets add their sections.

## Ticket 1: the partition map

**proto (`proto/pigeonhole/v1/cluster.proto`, additive in v1):**
- `ClusterMap { cluster_id, map_version, nodes, partitions, tables }`, `Node`, `Partition { id, node, epoch }`, `TablePlacement { name, group, families, splits, partitions }` and `SplitKey { oneof key { text, raw } }`.
- **Split keys:** they compare as their bytes, so the `text` and `raw` forms of one key are one key. The canonical form prints `text` when the bytes are UTF-8.
- The `Cluster` service: `GetMap`, `SetMap`, `PushMap` and `Status`.

**What a valid map is:**
- **Ids:** `cluster_id`, node ids and partition ids are `[a-z0-9_-]`, 1–64 characters, not starting with `-`. A partition id is also its file's name.
- **Versions and epochs:** `map_version` and every epoch are at least 1.
- **References:** every partition's node is listed, and every placement's partitions are listed.
- **Placements:**
  - names are unique, and none starts with `__phdb_`;
  - split keys are non-empty, distinct and increasing;
  - `partitions.len() == splits.len() + 1`;
  - families are valid `FamilySpec`s;
  - a co-location group's tables are unsplit, on one partition.
- **Plaintext clusters:** on a node without TLS (`--insecure-no-tls-no-auth`, or tokens on a loopback listener), every node address must resolve to loopback, since the node would send its cluster token to them in the clear.

**What a change may do:** these rules apply one step at a time, where a map is set (`SetMap`, against the node's current map). A node taking a map from a peer (`PushMap`, a pull, catching up at start) checks only that it's valid, of the same `cluster_id`, and newer. It may have missed several steps, and the rules don't hold across a jump: a table dropped and created again with other splits, or a partition dropped and added back at a lower epoch.
- The same `cluster_id` and a greater `map_version`.
- Existing placements keep their split keys (compared as bytes), partitions and group. Moving ranges is #1499.
- A partition that holds a placement isn't dropped.
- A partition's epoch never falls, and its node changes only with a greater epoch.

**`phdb serve --cluster DIR --node-id ID`:**
- **It replaces the positional `FILE`.**
  - `DIR/cluster-map.json` holds the node's newest map: canonical proto3 JSON, written temp → fsync → rename → directory fsync.
  - `DIR/<partition>.phdb` are the partition files.
  - `DIR/.lock` is held exclusively while the server runs, and `phdb cluster init-partition` takes it too.
- **Refused with `--cluster` at startup, until a later D317 ticket defines them:** `--replica-of`, `--memory` and `--create`.
- **Ticket 1 serves no data in cluster mode:** routing is ticket 2. The node runs the `Cluster` service and health.
- **Flags:**
  - `--cluster-token-file FILE`: the token this node presents to its peers.
  - `--cluster-push-timeout-ms` (default 2000): each push's bound.

**The `cluster` token scope:**
- **A fourth scope outside the `read < write < admin` chain.** An admin token isn't a cluster token, and the reverse holds too.
- **Where it's accepted:** `Cluster.PushMap` (only there), plus `Cluster.GetMap` and `Cluster.Status`. Later tickets add the node-to-node forwards.
- **Token file line:** `<token> cluster`.
- **Rotation:** list the old and new cluster tokens on every node, then switch each node's `--cluster-token-file`.

**The `Cluster` service:**

| RPC | Scope | HTTP | What it does |
|---|---|---|---|
| `GetMap` | read, admin, cluster | `GET /v1/cluster/map` | The node's newest map (`NotFound` before it has one). |
| `SetMap` | admin | `POST /v1/cluster/map` | See below. |
| `PushMap` | cluster | gRPC only | Node to node, see below. |
| `Status` | read, admin, cluster | `GET /v1/cluster/status` | The node's id, map version, `cluster_id`, partition files (relative names) with their identity rows, and `divergent` peers. |

**`SetMap`:**
- **First map:** a node's first map takes `expected_map_version = 0`, and must name the node it's sent to.
- **Steps:** it validates (and validates the change from the current map), persists, and pushes to every other node in parallel, each push within `--cluster-push-timeout-ms`.
- **The answer:** sent once the map is persisted here, with each push's result. A node the push missed pulls the map later (below).
- **A node change (1.3.0, #1899, D317 amendment 3):** a non-forced map whose node ids differ from the current map's gets `previous_nodes` (`ClusterMap` field 6, repeated `Node`) set by the writer to the current map's nodes. Its `SetMap` pushes to the nodes before and after it until a majority of each holds it, for up to three push timeouts, and answers with the last pushes (nodes it removed included). While the newest map has `previous_nodes`, every non-forced `SetMap` (schema changes included) first pushes the map to both sets again, and is refused with `FailedPrecondition`, naming both counts and the nodes missing, unless a majority of each holds it. The change it takes clears `previous_nodes`, unless it changes the nodes itself. A forced map clears it. The writer ignores whatever `previous_nodes` a map sent to it says.

**`PushMap`:**
- **Accepted:** a valid map with a greater version and the same cluster (the change rules were checked where it was set).
- **The same version with the same canonical JSON** is a no-op answering ok.
- **The same version with different content** is divergent. It's refused, and both nodes report it in `Status.divergent` until a newer map is set.

**Pull:**
- **Who triggers it:** a call from a `cluster`-scope caller that carries `x-pigeonhole-map-version` greater than the node's own, with `x-pigeonhole-node-id`.
- **What it does:** the node fetches `GetMap` from that node's address in its current map, once per version, in the background. It takes the result only through `PushMap`'s checks.
- **Other callers:** the headers are ignored.

**Errors (no new server codes):**
- **`Conflict`** (`ABORTED`, HTTP 409, not applied, retry from `Begin`): `SetMap`'s `expected_map_version` isn't the node's version. Re-read the map and try again; the message carries the node's current `map_version`.
- **`InvalidArgument`:**
  - a map that fails validation;
  - a change the map may not make;
  - a map of another cluster;
  - a pushed map not newer than the node's own;
  - a divergent map;
  - a first map that doesn't name the node;
  - a `__phdb_` table name in any schema call.
- **`NotFound`:** `GetMap` on a node with no map.
- **`PermissionDenied`:** the wrong scope (as today).

**The reserved prefix `__phdb_`:**
- **The identity row:** `phdb cluster init-partition FILE --cluster-id C --partition P [--epoch E]` (offline; it honours `DIR/.lock`) creates `__phdb_cluster` with one row: `cluster_id`, `partition_id` and `epoch`. It refuses a file whose row names another cluster or partition.
- **Hidden:** `Schema.ListTables` hides `__phdb_` tables, and every schema call refuses the prefix.
- **Excluded from user feeds:** a user `Feed.Subscribe` of every table excludes them.
- **Kept everywhere else:** backups, bootstrap copies and replication keep them, so a copy still says what it is.

**`phdb cluster` (operator commands):**
- `init-partition`, as above.
- `set-map FILE --node ADDR`: `SetMap` with the node's current version, read first.
- `show-map (--node ADDR | --file PATH)`: reads a live node or a down node's map file.
- `status --node ADDR`: `Status` on every node in the map, with their versions side by side.

## Ticket 2: routing and forwarding
**A cluster node serves data.**
- It opens the one partition its map gives it, after checking the file's identity row: this cluster, this partition, the map's epoch. Several partitions per node come with ticket 8.
- It serves that partition through the same server as a single node. The `Cluster` service is mounted on the same listener, outside the data calls' load shedding, with a small limit of its own.
- A node the map gives no partition only routes. `/v1/health` is up, and `/metrics` has the node's counters without the engine's.

**What routes:**
- **Single-key calls** route by `(table, row)` through the map: `Get`, `ReadRow`, `Mutate`, `CheckAndMutate` and `MutateReturning`, counters included.
- **A `Batch`** routes when all its rows are in one partition. Otherwise it's refused with `CrossPartition` before anything is written, naming each partition and the first row in it.
- **A table the map doesn't place** answers `NotFound`.
- **Refused with `Unsupported`, naming the ticket that adds each:** transactions and snapshots (3, including a `Get` or `ReadRow` with a `snapshot_id`; served since ticket 3, below), fan-out reads (4), schema calls and `/v1/tables` (5), and backups (8). Feeds (7) are served since ticket 7, below. Every other call is refused too, `Info` and `/mcp` included.

**`Cluster.Forward`** (node to node, `cluster` scope, gRPC only) carries a routed call, with the sender's `map_version` and the caller it's for (`ForwardedCaller`: `read` or `write` scope, the token's namespaces). The owner checks those again.

**New server codes** (`code_num` 0; each counted in `pigeonhole_serve_requests_total` under its own `outcome`):

| Code | gRPC | HTTP | Retry |
|---|---|---|---|
| `WrongPartition` | `FAILED_PRECONDITION` | 409 | yes: this node's map no longer gives it the key. The message carries its `map_version`, and the forwarding node pulls the map and forwards once more. |
| `CrossPartition` | `FAILED_PRECONDITION` | 409 | no: split the batch. |
| `PartitionUnavailable` | `UNAVAILABLE` + detail | 503 | yes: nothing was sent to the partition's node (B3). A forwarded write that fails after it was sent answers `OutcomeUnknown`. |

## Ticket 4a: fan-out scans and multi-gets
**`Data.Scan` and `Data.MultiGet` read across a table's partitions** (D317 §7), and answer what one database holding every partition would. They're no longer refused on a cluster node. A read with a `snapshot_id` reads its snapshot's partition only (ticket 3, below), and `Nearest` and `Traverse` are refused until ticket 4b.
- **A scan** reads the partitions its range meets, one at a time, in key order. It passes each partition's pages through: their rows and `bytes`, with `next` rewritten. There's no next-partition prefetch (§7). `limit` counts rows, as on a single node, and what's left of it goes on to the next partition. Each partition's part reads at its own snapshot, as each page does on a single node.
- **A multi-get** sorts and dedupes its keys, splits them by partition, and merges the partitions' pages in key order under the one `page_bytes`. Its pages are exactly a single node's:
  - a partition reads with what's left of the budget;
  - the next one is read ahead with the whole budget, and read again with what's left if its page doesn't fit;
  - so at most about twice `page_bytes` is in flight.

**Positions** (`next`, `after`):
- **The format:** on a cluster they're a cluster position: `0xC1`, the kind (`S` or `K`), the partition's id, then that partition's own position, or nothing for its start.
  - A page cut inside a partition points into it.
  - A page that ends at a partition's end, with more to read, points at the next partition's start.
  - An empty `next` still means only the read's end.
- **Why a new format:** a single node's positions name the table by its id in one file, and a table's partitions are separate files. So a position is only valid on the partition that issued it, and the cluster's names that partition.
- **Kept apart:** a single node's positions start with their version byte, 1, so the two are never taken for each other. A cluster position sent to a single node, or a single node's sent to a cluster read, is `InvalidArgument`, saying which it is.

**`allow_partial`** (new on `ScanRequest` and `MultiGetRequest`): a partition that can't be reached is skipped, not an error.
- **Without it,** the read fails with `PartitionUnavailable`. A scan that already sent pages ends with that error, and its last page's `next` resumes it.
- **With it,** a skipped partition's `[start, end)` is a `MissingRange` in the new `missing` field (`partition`, `table`, `start`, `end`):
  - a scan reports it on the next page it sends, or on a final empty page when nothing follows;
  - a multi-get reports it on its reply.
- **A scan's partition that fails partway** still ends the stream with the error.
- **A single node** ignores `allow_partial`, and its `missing` is always empty.

**`Cluster.ForwardScan`** (node to node, `cluster` scope, gRPC only): one partition's part of a scan, a server stream of that partition's pages.
- **The request** carries the sender's `map_version`, the `ForwardedCaller`, the partition, and the scan, with that partition's own `after` and what's left of `limit`.
- **The owner** serves it only if its map gives it the partition and it has the partition open. Otherwise it answers `WrongPartition`, and the entry node pulls the map and opens the stream once more.
- **Connections:** each forwarded stream has a connection of its own to its peer while it runs, apart from the unary forwards' (simp724's S1 on #1698). HTTP/2 counts a stream's unread data against its connection's window as well, so streams sharing a connection would stall one another once a few of their clients stopped reading. A connection whose stream ended cleanly is kept for the next one (at most 4 idle per peer); ticket 7's feed streams open through the same helper.

**`Cluster.Forward`** gains a `multi_get` arm: one partition's keys of a fanned-out multi-get.

**Budgets:** a fanned-out scan holds one `--max-scans` slot on its entry node for its life, and counts as one `Data.Scan`. Each page it hasn't handed to the client counts against `--inflight-bytes`, as a single node's scan pages do.

## Ticket 4b: fan-out nearest searches and traversals
**`Vectors.Nearest` and `Graph.Traverse` read across a table's partitions** (D317 §7), and answer what one database holding every partition would. A `snapshot_id` on either is `Unsupported` on a cluster for good, since a snapshot is one partition's. The index searches (`Vectors.Search`, `Text.Search`) stay refused on a cluster: no D317 ticket routes them (the coordinator, 2026-11-11), and the refusal names no ticket. It points at `Nearest`, which fans out. Index search across partitions is #1722 (1.3.0).

**`Nearest`**, the exact top `k`:
- **Fan-out:** every partition the source meets answers its own exact top `k` under the same `page_bytes`. A `range` source is clipped to each partition's range, and a `keys` source sends each partition its keys. At most `--fanout-forwards` (8, a new flag) of these run at once.
- **The merge** keeps the first `k` by the library's total order (distance, then row key, then qualifier), then cuts the result to `page_bytes`. A distance is never NaN, and every node computes distances with the same code, so ties break the same way everywhere.
- **Exact:** a partition's answer is a prefix of its own ranking, and nothing the global prefix keeps needs more than the budget's bytes of its partition's. `cut_by_budget` is set when the merge stopped for the budget, or came up short of `k` because some partition did.
- **A forwarded `Nearest`** carries the partition's keys, or its range clipped to bounds, and its owner refuses one that reaches outside its partition.

**`Traverse`** runs every hop at the router, by the library's rules exactly (`pigeonhole::Traverse`):
- **A hop's edges** come from one fanned-out multi-get of the frontier: the edge family, the edge selection, and `column_limit` = `per_node_limit`. The traversal's limit counts the edges the selection keeps, as `column_limit` counts selected columns.
- **Ranking:** the edges arrive in (source, qualifier) order. A destination not visited before is new once, ranked by its first edge.
- **Limits:** `hop_limit`, `max_nodes` and the byte budget cut that ranking. The reading stops where a single node's would, so `stats` (`rows`, `edges`, `hops_cut`, `cut_by_max_nodes`, `cut_by_budget`) match too. A hop's nodes are sorted, and `parents` index the previous hop's.
- **One deadline** (from the request's arrival) covers the whole traversal. The visited set counts against `--inflight-bytes` (its key and 48 bytes a node).
- **Snapshots:** each hop reads at its own time, and each partition at its own snapshot, unlike a single node, whose one snapshot covers every hop.
- **Cost:** one fan-out round per hop, so a deep traversal of a graph split across nodes costs hops × the slowest partition's round trip.
- **`hop_limit` saves less here:** the router reads a hop's edges until its limit or budget stops it. A single node stops at the same point, but a hub's edges past it still cross the network in the page that held them. A dedicated expand call that returns only new destinations is a perf follow-up.

**`allow_partial`** (new on `NearestRequest` and `TraverseRequest`; `missing` on both replies):
- **`Nearest`** skips a partition that can't be reached, and its result is the exact top `k` of the partitions reached.
- **A traversal's hop** skips the frontier nodes of an unreachable partition. Their edges aren't followed, so later hops and the ranking are exact only over what was reached.
- **Without it,** either read fails with `PartitionUnavailable`.

**`Cluster.Forward`** gains a `nearest` arm (field 18, reply 11), after D317 ticket 3's arms. `MissingRange` moves to `common.proto`: the same package, so the wire format and the generated names are unchanged.

**Charging the merge pages (#1715, 1.2.0; plan reviewed by cli692).** A fanned-out read's partition pages count against `--inflight-bytes` on its entry node, as a single node's reply does.
- **The holding:** each read reserves its share before its first partition read. No partition read then waits for budget while the request holds some (cli692's P1):
  - a multi-get: its `page_bytes`;
  - a nearest search: twice that, the result's bound plus one answer;
  - a traversal: one hop page plus the seeds' visited bytes.
- **Concurrency on spare budget:** a multi-get's read-ahead, and a nearest search's further concurrent forwards, take spare budget with `try_reserve` or don't run.
- **The reply** takes over the holding as its charge (`fit` to its encoded size, twice for HTTP/JSON), so there's no gap and no second reservation.
- **Parts are charged once, at the entry** (perf287's g78 on #1730: with every node an entry, owners' admission waited on holdings that waited on them, and nothing answered).
  - Local parts, and parts a peer forwards with `ForwardRequest.fanout_part` (field 21), are read through `Service::fanout_part`. That's the same reads, scope check included, with no admission and no reply charge, so an owner never waits on budget for one.
  - Only peers send it: `Cluster.Forward` takes cluster scope, and a client's token is refused.
  - An owner's memory for others' parts is bounded by the `Cluster` calls' concurrency limit (16) × a page (at most 8 MiB), not by its `--inflight-bytes`.
- **A traversal reads each hop in pages of its own `page_bytes`,** not 8 MiB. The router keeps `per_node_limit` per source row across pages, since a resumed row's `column_limit` starts over.
  - **The visited set's growth** takes spare budget first. Otherwise the hop holding (with the seeds' share in it) goes back while it waits. Retaking it still waits while the visited set is held. That set is the traversal's state, and has no bound worth reserving up front.
  - **When the visited set leaves less of the budget than a hop page,** the next hop can't be read charged, so the traversal ends after the hop it has. It's marked `cut_by_budget` if a hop was left to read (cli692's N2 on #1730). A smaller page isn't read instead, since it might not hold a single edge.
- **A forward's connect and call share one deadline** (cli692's F1 on #1730), the call's, at the sending node. A node that takes the connection and never answers can no longer hold a read, and its pages' budget, past its deadline. A read answers `PartitionUnavailable`; a write's outcome is unknown (B3).

## Ticket 7: cluster feeds
**`Feed.Subscribe` on a cluster node** follows every partition the subscription covers, through any node. Covered means the partitions of its tables' placements, narrowed by its prefix to the ranges that can hold such rows. Each partition is followed by a single-node subscription on the node serving it, and the entry node merges them:
- **Order:** a partition's commits keep its order, so each row's do. There's no order across partitions.
- **`FeedEvent.partition`** (field 5) names the partition each event came from. `FeedCommit.seqno` is that partition's own seqno: it's comparable only with seqnos of the same partition.
- **Tables the map doesn't place** answer `NotFound`.
- **A start from a snapshot** is `Unsupported` (the coordinator's call; a one-partition version is #1701, Post-1.0).
- **A cluster node takes `--change-feed`** for its partition, as a single node does.
  - **Amendment (#1786, 1.3.0, the owner's call):** it's the node's total, split across its partitions by their shards (`total × shards ÷ the node's shards`), as `--engine-memory` is; 1.2 gave each partition all of it. The engine still keeps at least two WAL segments a stream. A partition opened while serving takes its share for the new set, and keeps at least the retention its feed's last session had (a moved partition's history, simp724's R1) until a restart re-splits it; the open and the start log a node over its total and a partition whose history shrank. Serve-only hooks, not stable API: `Options::change_feed_keep_last` and `Pigeonhole::feed_previous_retention` (the engine's `feed_keep_last` and `FeedStorage::previous_retention_bytes`).

**Tokens are checkpoints** (D317 §8 as amended; option (C), the coordinator's call after perf287's numbers):
- **What a checkpoint is:** a cluster token holds every partition's position. That's its own D310 token, compacted losslessly: varints, deltas between a stream's positions, the writer session as its 8 bytes, and the original bytes whenever the compaction doesn't expand back exactly. The token also holds each partition's epoch, the map version, the cluster id and a hash of the subscription (tables, prefix, visibility).
- **Which events carry one:** a token on every event would be several times the event, so only checkpoints do:
  - the first commit;
  - then every N commits after a checkpoint, with N = ceil(the last checkpoint's size / 150 bytes), from 1 to 64, and always 1 for a one-partition subscription;
  - a progress event once the quiet interval passes with the position moved;
  - a progress event before the stream ends with an error.
- **`SubscribeRequest.checkpoint_every`** (field 9, 1–64) fixes N instead. 1 gives today's token on every event.
- **Measured cost:** a checkpoint at 16 partitions × 16 shards is about 2.4 KB, every 16 events. That's about 150 bytes of token per event on average at every shape up to 64 partitions × 16 shards, where the cap of 64 takes over.
- **Resume:** from the last checkpoint is gap-free. It may deliver again the commits after that checkpoint, at most N in all for the stream. A client drops them with `seqno <= last_seen[partition]`, or sends them back:
  - **`SubscribeRequest.skip_through`** (field 8, `repeated PartitionSeqno { partition, seqno }`): with a resume token only. Each partition's part passes over its commits after the token up to that seqno, so nothing repeats.
  - More than 64 would-be-sent commits passed over in one partition is `InvalidArgument`: a client can't have handled more after a checkpoint.
  - A partition the subscription doesn't cover is `InvalidArgument`.
  - A seqno at or below the token's position changes nothing.
- **A resume token** of another cluster or another subscription is `InvalidArgument`. So is a single node's token.
- **Expiry:**
  - one from a map that changed the subscription's partitions is `FeedExpired`. Only a table new to the subscription can do that; a subscription with an explicit table list never sees it;
  - so is one from before a partition's history began (`Partition.history_epoch`, ticket 6): a promotion or a restore gives the partition another history. A relocation by copy keeps it, and the position continues on the new node.

**`allow_partial`** (`SubscribeRequest` field 7):
- **Without it,** a partition that can't be opened fails the call, and one that goes away ends the stream with `PartitionUnavailable` naming it, after a last checkpoint.
- **With it,** the stream carries on without the partition:
  - A **`PartitionState { partition, available, reason, message }`** event (`FeedEvent` oneof field 6) reports it. It's sent at the start for each partition unavailable then, and on each change. `reason` is the stable code (`PartitionUnavailable`, ...).
  - The partition is opened again every second from its own position, so its commits resume in order with none skipped.
  - A partition unavailable since a subscription from now began starts at its own "now" when it comes back. A subscription from the oldest commit starts there.
  - An expired or refused position still ends the stream.
- **A partition whose node answers `WrongPartition`** (the map moved it) is opened again where the entry node's newer map puts it.
- **A single node** refuses `allow_partial`, `skip_through` and `checkpoint_every` with `InvalidArgument`.

**`Cluster.ForwardSubscribe`** (node to node, `cluster` scope, gRPC only): `ForwardSubscribeRequest { map_version, caller, partition, request, skip_through }`, answered with a single node's events. Every event carries a token, and the first is a progress event with the start's position.
- The owner serves it only if its map gives it the partition, every table of the request is placed on it, and it has it open. Otherwise it answers `WrongPartition`, and it never forwards it on.
- Each part holds a `--max-streams` place on its partition's node. The subscription holds one more on the node it entered. The `Cluster` calls' small concurrency limit doesn't apply to it.
- **Connections (simp724's S1):** a subscription's parts on one peer share a connection of the subscription's own: a lease from the stream connections (ticket 4a's `stream_channel`), never given back, so it closes with the subscription. A subscriber that stops reading holds only its own connections' HTTP/2 windows, never a forwarded call's or another stream's. One stalled stream can't fill a connection (hyper's 2 MiB stream window against 5 MiB a connection), but three or four on one connection did in a test.

**Memory:** a subscription buffers up to the feed's client limits (64 events, 256 KiB) at its entry node, plus as much on each part's node. That's `(partitions + 1) × 256 KiB` at most, outside `--inflight-bytes`, as a single node's feed buffers are.

## Ticket 3: transactions and snapshots in one partition
**A transaction or pinned snapshot lives on the node serving its partition.** Any node routes the calls on it there, and the entry node holds no session state.
- **Where it begins:** `BeginRequest.route` and `OpenSnapshotRequest.route` (a row or a partition id) are required on every cluster, a one-partition map included, so a client keeps working when the map gains a partition. A missing `route` is `InvalidArgument`; a table or partition the map doesn't have is `NotFound`.
- **Ids name their partition** on a cluster: `<partition>:<32 hex>`. They're split at the last `:` (partition ids are `[a-z0-9_-]`). A single node's ids stay 32 hex. An id of the wrong form, or of a partition the map doesn't list, is `NotFound`, on a single node and on a cluster alike.
- **Routed by the id:** `TxnGet`, `TxnGetRow`, `TxnWrite`, `Commit`, `Abort` and `Snapshots.Release`. Also routed by the id are `Get` and `ReadRow` at a snapshot, and a `MultiGet` or `Scan` at one whose keys or range lie in its partition.
  - **A `MultiGet` at a snapshot** is routed and forwarded as a single-key call is (`Forward`'s `multi_get` arm). It pages as its partition's node does, with that node's own positions.
  - **A `Scan` at a snapshot** runs through the fan-out with the snapshot's partition alone, with cluster positions: it's served here with the snapshot pinned for the stream, or on its node through `ForwardScan`, whose owner checks the range again.
  - `Traverse` and `Nearest` at a snapshot are `Unsupported`.
- **`CrossPartition`:** any row outside the session's partition is refused before anything is buffered or written, at the entry node and again at the owner. That covers a transaction's read or write, a `Commit`'s rows, a read at the snapshot, and a scan range that reaches another partition. The message names both partitions.
- **`Cluster.Forward`'s new arms:** `begin`, `txn_get`, `txn_get_row`, `txn_write`, `commit`, `abort`, `open_snapshot` and `release_snapshot`, with the replies `begin`, `commit`, `open_snapshot` and `empty` (the reads answer `get` and `read_row`). For B3, a `Commit` or `Abort` that fails after it was sent answers `OutcomeUnknown`, as a write does. Sending `Commit` again, through any node, answers the first outcome (B1). A `Begin` or `Snapshots.Open` cut after it was sent is retry-safe, but it can leave a session on the owner until its idle lease ends, counted against the per-token cap there.
- **Sessions are bound to the token's SHA-256 digest** (its principal), on a single node too, so a reordered or reloaded token file keeps them.
  - `ForwardedCaller.token_digest` carries the digest; it's empty on a cluster without tokens. The owner resolves it against its own token file. Its own entry decides the scope (capped at `write`, as in ticket 2) and the namespaces. A digest it doesn't list, or any digest sent to a node without tokens, is `PermissionDenied`, so a cluster's nodes list the same tokens.
  - Digests never appear in logs or errors.
  - `--max-sessions` and `--max-sessions-per-token` count per node.

## Ticket 5: schema in the map
**A cluster's tables and families live in the partition map.** `Schema.CreateTable`, `DropTable`, `ListTables` and `DescribeTable` (and `GET /v1/tables`) work on any cluster node, and each node reconciles its partitions' files to the map.
- **`CreateTable`** is a map change. `CreateTableRequest.placement` (field 4, a new `TablePlacementRequest { group, splits, partitions }`) gives the table's ranges as `set-map` would. A cluster refuses a create without one, unless the map already places the table (an operator can place a table with `set-map` first). A single node refuses a request that has one (`InvalidArgument`).
  - **`if_missing`** adds the families an existing table lacks. A family that exists keeps the map's options even when the request gives others: it's neither refused nor changed, as a single node's `if_missing` keeps the file's (simp724's N3 on #1720; the plan had said refused).
  - The map's validation applies as it does to `SetMap`. `validate_change` also refuses a family removed or changed, and a changed `created`.
- **`DropTable`** removes the table's placement from the map. Its partitions stay.
- **`ListTables`, `DescribeTable` and `GET /v1/tables`** answer from the map, with no fan-out. Tables the map doesn't place, a partition's own `__phdb_` tables included, aren't listed.
- **The scope** is a single node's: `write` for a create (`if_missing` included), `admin` for a drop, `read` for list and describe. It's checked at the entry node, and again at the writer (amendment 1).
- **The reply** comes once the map is set, persisted and pushed. `TableResponse.unreconciled` (field 3) lists the partitions whose node the push missed. A drop answers `Empty`, as on a single node. `Cluster.Status` shows each partition's reconcile: `LocalPartition.reconciled_version`, `reconcile_errors`, `unmapped_tables` and `adopted_tables` (fields 6–9).

**`TablePlacement.created`** (field 6) is the map version that created the table. It tells a table from one dropped and created again under its name. It's fixed for the table's life; 0 for a placement made by hand with `set-map`.

**Reconcile** runs on every map a node takes, before the map's routes serve, and at start. Each partition records each table the map made in its `__phdb_cluster` table (row `schema/<table>`, family `schema`, qualifier `created`), so reconcile needs only the map and the file (simp724's S1):
- **Placed here with `created` c:**
  - The file has no such table: it's created with the map's families, and c recorded.
  - The table is recorded with c: any missing families are added. An option mismatch is reported in `Status`, not changed.
  - The table is recorded with another c′: the map dropped it and created it again, so the old table is dropped and the new one created.
  - The table isn't recorded: it was made by hand before the map managed it. It's adopted, with missing families added, and c recorded.
- **Recorded, and not placed here:** the map dropped it. The table is dropped, then its record.
- **Neither recorded nor placed:** a hand-made table, left alone and listed in `Status` (`unmapped_tables`).
- **A crash** between a table and its record redoes the step on the next reconcile. `__phdb_` tables are never touched.
- **The window:** the map is set, pushed, and each node reconciles before its routes serve. A call routed by the new map finds its table, or answers `TableNotFound` while a node that hasn't taken the map yet catches up. That `TableNotFound` is safe to retry: nothing was applied.

**D317 amendment 1: one map writer.** Two schema changes through two entry nodes diverged in the model test: each compare-and-set ran against its own node's map, both made the same next version, and one table was lost. The coordinator approved the fix with simp724's conditions:
- **The writer** is the node with the smallest id in the current map. It alone changes the map.
- **Schema changes go to it.** Another node forwards `CreateTable` and `DropTable` to it on `Cluster.Forward` (request arms `create_table` 19 and `drop_table` 20; reply `table` 12, and `empty` for a drop). A writer whose map names another writer answers `WrongPartition`. The entry node pulls the newer map and sends once more. A writer never forwards a change on. At the writer, changes queue one at a time, so a compare-and-set conflicts only with an operator's `set-map` at the same moment, and is retried against the re-read map (S2).
- **`SetMap`** is refused at a node that isn't the writer, with `WrongPartition` naming the writer and its address. `phdb cluster set-map` reads the map from `--node` and sends the map to its writer.
- **Scope at the writer:** a forward's `ForwardedCaller` scope stays `read` or `write`. The writer resolves `token_digest` against its own token file, uncapped (`schema_caller_of`), and checks a drop's `admin` itself. A `cluster` token, or a digest it doesn't list, is refused. Without tokens anywhere, the caller is anyone, as on a single node.
- **B3:** a forwarded create or drop whose answer is lost after it was sent answers `OutcomeUnknown`. A create with `if_missing` is safe to send again, and a drop that went through answers `TableNotFound` the second time.
- **Divergence:** a same-version map with other contents is refused and reported, as in ticket 1.
- **Recovery when the writer is down:** `phdb cluster set-map --force` (`SetMapRequest.force`, field 3) at any node.
  - The CLI reads `Status` from every node it can reach and puts the map's version above all of them.
  - The map must name a writer that answered: remove the down node, or let another id be the smallest.
  - The node takes it without the writer check or the compare-and-set: it need only be the cluster's, at a version above the node's own.
  - A node that starts with a map changes none as the writer until it has taken its peers' newer maps. So a writer back after a forced recovery takes the forced map first, which no longer names it, and follows it.
  - Force is for a writer that's down. A writer that's up but cut off can still make a change, which the forced map then loses.

**Tests:**
- **Through the nodes:** a create, an added family, a drop and a create again under the same name, each through a different node. A hand-made table survives, and one the map takes over is reported as adopted.
- **Concurrency:** twelve creates at once through three nodes all land, and every node ends with the same map and no divergence. With every node writing, as before amendment 1, the test fails.
- **Recovery:** the writer stops; a forced map that still names it is refused; one without it is set above every version, and schema calls work through the new writer. The old writer restarts with its old map, takes the forced one, refuses a `set-map` naming the new writer, and forwards a schema call to it.
- **Reconcile unit tests:** a crash between a map and its reconcile; a drop and re-create while a node was away. Mutation-checked: dropping unmapped tables, or ignoring `created`, fails them.

## Ticket 8b: cluster backup, and metrics by partition
**`Admin.Backup` and `Admin.BackupDownload` on a cluster node** (D317 §9) back up one partition the node holds. They're never forwarded: a backup's bytes don't take a hop.
- **`BackupRequest.partition`** (field 3) and **`BackupDownloadRequest.partition`** (field 5) name the partition. A cluster node requires one, even when it holds just one partition (`InvalidArgument` without it). A single node refuses one (`InvalidArgument`).
- **Refusals:** a partition the map gives another node is `WrongPartition { map_version }`. One the map gives this node but that isn't open here is ticket 2's `PartitionUnavailable`. One the map doesn't have is `NotFound`.
- **What the last chunk says:** `BackupChunk.partition` (7), `cluster_id` (8) and `epoch` (9) come from the identity row (`__phdb_cluster`) of the same snapshot the copy is of. `map_version` (10) is the node's map version when the backup started. Earlier chunks leave them empty. A resume names the partition its copy is of; another is `InvalidArgument`.
- **A cluster node takes `--backup-dir` and `--max-backups`** for its partition's backups, as a single node does.

**`phdb cluster backup DIR --node URL [--durable] [--parallel N]`:**
1. It reads the map from `--node` (V).
2. It downloads every partition's copy from the node V gives it, at most N at once (default 4), resuming a broken stream, and checks each copy's SHA-256.
3. Each copy's identity must be the map's: cluster, partition, and the partition's epoch at V. Otherwise the backup fails, naming both.
4. It reads the map again (V′). V′ must have the same partitions, owners and epochs as V, and place every table both hold the same way, with the same `created` (a table dropped and created again under its name fails it: simp724's N2 on #1711). Otherwise it fails: "the map changed during the backup". Tables created or dropped in between are allowed.
5. It writes `DIR/map.json` (V′, so a restore reconciles the copies against the map they were taken under: simp724's A2), and `DIR/manifest.json`:
   - `cluster_id`, `map_version` (V′), `map_version_at_start` (V), `durable`, and `consistency`;
   - and per partition: `file`, `node`, `epoch`, `bytes`, `sha256` and the node's map version.

`DIR` must be new or empty. Copies are written as `<partition>.phdb.partial` and renamed once checked, and the manifest is written last, so a backup without one isn't whole. **Each partition's copy is a consistent snapshot of its own. The set is not one point in time across partitions.**

**Metrics by partition:** on a cluster node, `/metrics` and `Admin.Metrics` label every per-partition series `pigeonhole_partition="<id>"`. That covers the engine's metrics (D323, through `pigeonhole-otel`'s `Config::attribute`, ICR 0133) and the serve feed fan-out's and bulk loads' gauges. Node-wide series (connections, replies, sessions) stay unlabelled. Each family's `# HELP`/`# TYPE` comes once, whatever the number of partitions. A single node's text is unchanged. On a cluster node, `Admin.Metrics` is answered by the node itself; it was `Unsupported` before.

**`phdb cluster restore DIR --node URL [--map FILE] [--cluster-id ID] [--old-unreachable] [--parallel N]`** (8b PR 2) puts a complete backup back:
1. **Checks, before any change:** each copy's size and SHA-256 against `manifest.json`; the map (`DIR/map.json`, or `--map`) must have the backup's partitions, and a `--map` exactly the backup map's tables. A node's live map must be of the restored cluster. On every node either map names: no restored partition `Serving` or `Opening`; on the node it's restored to, not open at all (close it); that node must answer, and so must the live map's owner, unless `--old-unreachable`.
2. **Uploads:** each copy to its node, `Admin.PartitionUpload` with `purpose = RESTORE`, the header's cluster and epoch the backup's, the manifest the main file alone. The upload id is derived from the cluster, partition, node and the copy's SHA-256, so a run again resumes it.
3. **Stamps:** `Cluster.Stamp { restore: true }` from `e` to `e + 1`, where `e` is the highest of the backup's, the backup map's and the live map's epoch for the partition, and `restore_from_cluster_id` the backup's cluster under `--cluster-id`. The install moves the partition's other files (its WAL and feed files) aside to `.replaced-<nanos>`, so a restored partition's history starts at the restore, and a feed token from before it answers `FeedExpired` (the epoch changed).
4. **The map, last:** the backup's map with those epochs, set by amendment 1's forced path (`set-map --force`): its version above every reachable node's, no `validate_change` against the live map, its writer reachable. Every table's placement and `created` stay exactly as the backup has them (ai1249's (a)): another `created` would make each node drop the table and create it again, empty. It is always the backup's map, never merged with the live one: a table created since the backup is dropped, one dropped since comes back.
5. **Served:** each partition opens on its node with the map, under the operator's persisted fence from before the restore. The restore waits (up to 60 s) for it to open, then `Cluster.Unfence`s it there.
6. **A run again** (simp724's S1): `DIR/restore-progress.json` records, under the live map's version, each partition stamped (node, new epoch) and the map's version once set; it's removed when the restore finishes. A partition recorded and whose node's `Status` shows its file at that epoch is neither uploaded nor stamped again. A recorded map that the live map still matches (same or newer version, every partition on its recorded node at its recorded epoch) leaves only step 5. A `DIR` that takes no writes (a read-only snapshot) doesn't stop the restore: the first failed write is a warning (stderr and the report's `warning`), and nothing more is recorded, so a run again after a failure redoes it (simp724's S3). The report's `close_and_drop_on` lists each node the restored map moves a partition off (simp724's S2).
7. **Amendment (#1832, 1.3.0): the epoch passes every copy a node reports.** `e` in step 3 is also at least every epoch a node's `Status` gives the partition's file, except a file this restore's own earlier run stamped (recorded in its progress), which it reuses. A move or relocation that failed after its stamp can leave a file past the map's epoch (simp724's N1 on #1832).
8. **Amendment (#1832, 1.3.0): `--partition P [--to ID]`**, one partition into the live cluster:
   - **Scope:** only P's placement changes, to `--to` (default: the live map's node) at a new epoch `e + 1`, `e` the highest of the copy's, the live map's and every node's `Status` epoch for P. The other partitions and every table stay the live map's. P must be in the backup and the live map, and the live cluster must be the backup's; `--map`, `--cluster-id` and `--parallel` are refused with it.
   - **Schema (Q1 of the design):** the live map's, reconciled onto the copy when P opens (ticket 5). A table both maps have with the same `created` must give P the same key ranges, bounded by the splits, or the restore is refused: no reconcile moves rows between partitions. Tables created or dropped since are the reconcile's (created empty, dropped), and the report names them.
   - **Steps:** the checks of step 1 for P (`Serving` or `Opening` nowhere, not open where it goes, the live map's owner reachable unless `--old-unreachable`), the upload of step 2, then relocate's step with the stamp's `restore` set: `Cluster.Stamp { restore: true }` from `e` to `e + 1` and the checked, non-forced `SetMap` relocate sends (P on its node at `e + 1`, a new history), then the wait for a majority of the nodes to hold the map (#1760), then step 5's unfence.
   - **A run again:** `DIR/restore-progress-<P>.json` records the stamp's node and epoch before it, and the map's version once set. A run again computes `e` again (its own recorded file excluded from the floor), reuses the stamp only if its epoch is still `e + 1`, and with the map set and still placing P so, only waits and unfences.

## Ticket 8a: several partitions per node
**A cluster node serves every partition the map gives it** (D317 §10). Before, a map that gave a node more than one was refused at its start.
- **One service per partition, sharing the node's.** Each partition has its own database, tables, indexes, feeds and session table (ids `<partition>:<hex>`, ticket 3).
  - **Node-wide:** the budgets and pools (`--inflight-bytes`, `--max-concurrent`, `--max-scans`, `--max-streams`, the blocking pool), connections, metrics, limits, `--max-sessions` and `--max-sessions-per-token`, and `--backup-dir`'s one `Backups`.
  - A call is admitted once, by whichever service takes it.
  - Bulk loads, text rebuilds and the SIGUSR1 dump cover every partition; shutdown closes each.
- **Schema (ticket 5):** every map a node takes reconciles each of its partitions, each through its own service and under its own schema lock, and `Cluster.Status` reports each partition's reconcile (simp724's N1 on #1720).
- **Calls** route to the partition's own service here, or to its node, as before. Two partitions on one node are still two partitions: a batch across them is `CrossPartition`, and a session id names its own.
- **Opening:** the partitions open in id order before the network side starts, each checked against the map as in ticket 2. One that fails to open (a missing file, a wrong identity) fails the node's start, naming it, after closing those already open.

**The node's budget (§10, perf287's P1):**
- **`--shards` and the new `--compaction-threads`** are the node's totals, split across its partitions in id order: equal shares, the remainder one each to the first, at least one shard each.
  - **Shards:** the share is passed as the database's default shard count (ICR 0132), so a partition whose change feed recorded a count keeps it rather than being resharded.
  - **Compaction threads:** `--compaction-threads` defaults to the library's per-database default (a quarter of the physical cores, at least 1, at most one per shard), computed once for the node. Pinned compaction threads never exceed it. With fewer than one per partition, the first get one pinned thread each, and the rest one each that is confined to the node's compaction CPUs (`Options::compaction_cpu_set`, ICR 0134) rather than pinned (perf287's A1).
  - A single node takes `--compaction-threads` too, as its database's `compaction_cores`.
- **Shards first (perf287's g75):** with several partitions, the node reserves its compaction CPUs before any engine opens: the `--compaction-threads` CPUs that come after all the partitions' shards in the engine's pin order. Every partition's compaction threads are confined to them (`compaction_cpu_set`). So each engine's pin plan holds only its shards, and the shards take the first CPUs together, as one engine's would. Opened one after another without this, each engine pinned its shards and then its compaction threads, interleaving them. The network mask was then split across the AX102's two L3 domains, and its threads ran at 0.70 IPC against 0.91 at one partition (25% less Get throughput). A partition whose feed keeps more shards than its share pins the extra ones onto the reserved CPUs.
- **The pinning check:** after each open, the node prints the partition's shard and compaction threads, pinned, confined and unpinned. On Linux, an engine with unpinned threads is a warning naming the reason. `/metrics` has `pigeonhole_serve_partition_unpinned_shard_threads` and `pigeonhole_serve_partition_unpinned_compaction_threads`, labelled `pigeonhole_partition`.
- **The network mask** (D313's R1, #1697) leaves out the shards' CPUs of every partition on the node: the union of their shard threads' CPUs and SMT siblings. The engines' compaction CPUs stay in the mask. g72 (#1703 comment 6787495064) measured leaving them out too: on one node it cost the network side about 3x its throughput, and #1703 stays open for 1.3.0 (the coordinator's call). The startup line counts the shard CPUs left out and the compaction CPUs not (the reserved ones, where compaction is confined). Ticket 6 reapplies the masks when a partition opens or closes on a running node.

**Engine memory (§10; cli692's M3, perf287's A3):**
- **`--engine-memory BYTES`** covers the memtables, block cache and row cache. Unset, every database takes the library's defaults (64 MiB of memtable per shard, a 256 MiB block cache, a 64 MiB row cache), as before.
- **How a share is spent:** the memtables first, at most 64 MiB and at least 128 KiB per shard; the rest to the block cache and row cache at the library's 4:1.
- **On a cluster node it's the node's total.**
  - The map's new **`Partition.memory_bytes`** (field 4; 0: none) gives a partition its own amount, taken off the top.
  - The rest is split equally across the node's other partitions.
  - A share that can't cover its shards' memtables at 128 KiB each, or overrides above the total, fail the node's start, naming the partition and the least it needs. That's checked against the flag, not the host's RAM.
- **Reported:** each partition's resolved numbers are on its startup line, and in `/metrics` as `pigeonhole_serve_partition_memtable_bytes`, `pigeonhole_serve_partition_block_cache_bytes` and `pigeonhole_serve_partition_row_cache_bytes`, labelled `pigeonhole_partition`.

**Not changed:** a single node answers as before, with the same mask. Its startup line adds the shard and compaction CPU counts, and it takes the two new flags.

## Ticket 6 PR 1: fencing, close, stamp and relocation
**A node writes P only while its newest map names it for P at P's file's epoch, and P isn't fenced** (D317, amendment 2).

**Proto** (numbers from the coordinator, `.coord/numbers.md`):
- **`Cluster` RPCs:**
  - `Fence`, `Unfence`, `Close` and `DropPartition` take `PartitionRequest { partition }` and answer the partition's `LocalPartition`. They're admin scope.
  - `Stamp(StampRequest)` answers `LocalPartition`, with `files` set to the set it installed. It's cluster or admin scope.
- **`LocalPartition`** gains three fields:
  - `state = 10`: a `LocalPartitionState`, one of `SERVING`, `FENCED`, `CLOSED` or `OPENING`;
  - `files = 11`: a closed partition's files once hashed, as `PartitionFile`;
  - `fence_reason = 12`: a `FenceReason`, `OPERATOR` or `AWAITING_PEER_MAP`, set only when `FENCED`.
  - `awaiting_peers = 13` (bool, 1.3.0, #1829): the peers have yet to confirm it since it opened here, whatever `fence_reason` says. With D326 (1.3.0): it holds no live lease. The gate keeps the operator's fence and the wait for the peers as two flags; `fence_reason` reports the operator's first, so an operator-fenced partition no peer has confirmed reads `OPERATOR` with `awaiting_peers` set.
- **`StampRequest`** has six fields: `cluster_id`, `partition`, `from_epoch`, `to_epoch`, `restore` and `restore_from_cluster_id`.
- **`PartitionRequest.force = 2`** (bool), read only by `Unfence` (cli692's S1): it lifts a start fence that no peer's map confirms. **1.3.0 (D326):** it lifts only the operator's fence, without asking the peers, and never gives a lease.
- **A new code, `Fenced`:** gRPC `FAILED_PRECONDITION`, HTTP 409. Nothing is written. The sender passes it through unchanged and never retries it.

**The write gate:** each partition's writes take a gate: an in-flight count, a fence flag and a `Notify`, with `SeqCst` admission (Dekker-style).
- **What takes it:**
  - every write;
  - a transaction's `Commit` when the transaction wrote or the commit carries rows;
  - bulk loads, text and vector index builds and rebalances;
  - the schema reconcile. It skips an operator-fenced partition, and its unfence runs it.
- **Lock order:** the gate comes after the service's admission (budget, scope) and is held until the write's commit ends, past its reply for a write that runs detached.
- **`Fence`** sets the flag, persists `DIR/fenced.json`, and waits up to 30 s for the writes admitted before it.
- **`Unfence`** checks that the map names the node at the file's epoch, persists `fenced.json`, reconciles the schema, and clears the flag last.
  - **Either fence** needs the peers' word too: every peer is asked at the call, and the newest map among those that answer (taken, if newer) must be at least as new as the node's own and name it at the file's epoch, or `force`. The first peer to agree isn't enough: one that missed the same move holds the same stale map (simp724's S1 on #1826). The node's own map may be stale. A cluster of one confirms on its own map. (Until audit120's P2-F1, 2026-11-13, only a start fence asked. A move fences its old node as the operator, and that node's map is the one left behind when it misses the move's map: an unfence there lifted the fence on the stale map alone and gave the partition two writers.)
  - **The accepted risk (1.2.0):** auto-unfence at start trusted one peer's map at least as new as the node's, and a peer that missed the same move held the same stale version. **1.3.0 (#1760, D317 amendment 3):** a partition is confirmed only when a majority of the map's nodes hold the newest map and it names the node; a round brings peers that are behind up to it before counting them, every open (a move's new owner too) starts unconfirmed, a map that changes the nodes can't also move a partition, and a move waits for a majority to hold its map.
- **Start:** every partition opens fenced. A peer's map at least as new as the node's own, naming the node at the file's epoch, unfences it. The sources are `sync_on_start`, a push from a peer, and a retry loop (250 ms up to 5 s). A one-node cluster unfences on its own map. An operator's fence stays.
- **A text index rebuild stops at a fence** (#1756): it runs a document at a time under the gate, so the fence's drain waits for one document. The stopped rebuild answers `Fenced`, keeps its cursor in the index, and resumes on its own once the partition takes writes again (an unfence, a lease back, an open after a move or a restart). Until #1722 a cluster node refuses `Text.Rebuild`, so today this covers a shutdown's close; the gate path is in place for #1722.

**Opening on a running node:** `Parts` is an `ArcSwap` of id to service, swapped under the node's open lock.
- **When:**
  - a map that gives the node a partition not open there opens it, then unfences it on that map;
  - `unfence` reopens a closed partition.
- **Its share** of `--shards` and `--compaction-threads` is the node's totals split for the new set. Open engines keep theirs; resharing an open engine is out of scope.
  - **Its compaction** is confined to the node's compaction CPUs (#1888, 1.3.0): the start's reserved set (ICR 0134), kept on the node's `Server`, or on a node that started with one partition the open partitions' pinned compaction CPUs. Before, a run-time open passed no set, so its threads were pinned on the free cores the network side's mask covers.
- **Its memory** is what the open partitions leave of `--engine-memory`, never past it (perf287's P2). Below the memtables' floor, the open is refused, naming the budget, and a restart of that node alone re-splits it (`start_budget`), since the map already gives it the partition. A target with no partitions gets all of it. **Amended (#1761, 1.3.0):** the open re-splits `--engine-memory` live, as a restart would. The open partitions keep their memtables (the arena is a fixed shared-memory region readers map, sized at open) and their block and row caches are resized (`Pigeonhole::set_cache_capacities`, hidden: a serve-only contract) to what their new shares leave after them (`placement::resplit`). Caches shrink before the new engine opens and grow back if the open fails; a close grows the others' after its engine closed, so the node never holds more than `--engine-memory`. The open is refused only when the open partitions' memtables leave too little for the new one's, and then a restart re-splits with smaller memtables. Shards aren't re-split (a database keeps its count), nor compaction threads (confined, above, their CPU is bounded).
- **Where it opens (the coordinator's mask directive):** on a fresh thread that first takes the narrow free-core mask (`Placement::enter`). `pin_plan` plans from the calling thread's mask, so the new shards land off every open partition's shard cores and their SMT siblings.
- **Too few free cores:** where the new partition's shards don't fit, the open is refused, never pinned onto a sibling or left unpinned.
- **The mask reapply:** each runtime's masks sit in an `ArcSwap` with a generation, published before the bump.
  - A thread records its role and reapplies its mask when the generation moved.
  - The triggers are the request, feed and hub runtimes' park and unpark hooks, each `Service::call`, and each blocking task's start, so a busy worker takes it at its next call.
  - The hub's read loop and the feed's delivery loops refresh too, once per read or batch: a busy hub may never park (perf287's P1).
  - Thread counts stay as started (Tokio can't resize a runtime), so a mask that shrank has more threads per CPU (cli692 on #1745). The log line gives each runtime's threads against its CPUs, and says so when the masks fall back to none (too few free cores).
  - **The other threads (#1762, 1.3.0):** right after the reapply, a sweep of `/proc/self/task` moves every thread that doesn't refresh itself onto the blocking mask, or the process's CPUs when there's none. That covers the engines' unpinned threads, and the server's own long-running ones: a backup, a bulk load, an index build or rebalancer, a replica's follow, and candle's pool, whose `CANDLE_CPU_MASK` is read only once.
    - It leaves alone the threads that refresh themselves (registered by thread ID as they enter: names don't tell a network worker from a Tokio blocking thread), and any thread whose affinity lies within the open partitions' pinned shard and compaction CPUs: the engines' own pins (D235, ICR 0134).
    - A thread whose affinity equals a mask in force before the reapply, or the process's CPUs, is moved even when the new pins cover it whole: on a narrow host, that's a thread still on the old free cores the new shards took (perf287's S1 on #1871).
      - That includes compaction threads confined to the node's reserved compaction CPUs (several partitions, ICR 0134) when the reserved set is the whole old blocking mask: free cores exactly as many as the compaction CPUs, without SMT. They move to the new blocking mask, which is the reserved set minus the new shard's core, and a close of that partition widens them again. `pinned_compaction_cpus()` still reports the whole reserved set. Letting the confined set win instead would leave every other thread on the new shard's core in that layout (perf287 and simp724 on #1871).
    - A thread is checked and masked under the lock a thread registers and masks itself under, so one entering mid-sweep keeps its own mask.
    - It runs on the blocking pool, awaited by the open or close, never on a request worker (simp724's S1 on #1871).
    - Two passes at most, the second only when threads started during the first. The log line counts the threads it moved. io_uring's `iou-wrk-*` workers refuse a new mask; they aren't counted, and are tried again at the next sweep.
    - Before 1.3.0 these threads kept the mask they started on, so a partition opened later could pin its shards where they ran.

**Close (amendment 2):**
- **It refuses an unfenced partition,** then waits 30 s for the fence's writes.
- **Then, in order:**
  1. it swaps the partition out of `Parts`;
  2. its feed hubs fail (their clients resume from their tokens);
  3. its bulk load, text rebuilds and index threads end;
  4. its database closes.
- **It answers `CLOSED` at once.** Each file is hashed on a blocking thread (SHA-256, then `posix_fadvise(DONTNEED)` on Linux). Each close has a generation, so a hash started for an earlier close of the same partition never lands on a later one (cli692's S2). The database's own close error shows in `error`.
  - A failed hash sets `error`, and `close` again retries it.
  - A call already running on the partition answers `PartitionUnavailable`, not the engine's `Closed`.

**Stamp:** refused while P is open here.
1. **The staged set is checked** (upload's `ready_set`): the header against the request, and each staged file's size and SHA-256 against the manifest, before any rename (feed1248's F2).
2. **The install is resumable (F1):**
   - it writes `.phdb-incoming/<P>.installing` (the header) first;
   - it moves P's files outside the manifest aside to `<file>.replaced-<nanos>`; then, for each staged file, it checks it against the manifest again, moves the file it replaces aside the same way (never overwritten, feed1248's S2), and renames it in; then it syncs the directory;
   - it removes the marker last, then P's leftover staged files (N2).
   - A stamp or an open that finds the marker rolls it forward, checking the files already renamed against the manifest. P never opens while the marker is there, and an upload of P is refused while it is (feed1248's S1).
   - The stamp opens the file for its identity row with one shard by default (a fed file keeps its recorded count), small memory and no pinned threads (feed1248's S3).
3. **The identity row is raised** from `from_epoch` to `to_epoch`.
   - Already at `to_epoch`: success, nothing done.
   - A stale file is refused unless `restore`.
   - With `restore_from_cluster_id`, the file must name that cluster, and is rewritten to this one.

**CLI:**
- **`phdb cluster fence | unfence | close | drop-partition P --node URL`.**
- **`phdb cluster relocate P --to ID --node URL [--old-unreachable]`.** The target is `--to ID`, since `--node` is the URL every `phdb cluster` command reaches a node by.
  - It checks that P is fenced or closed on its node (cli692's S7; closed for an in-place restore), unless `--old-unreachable`.
  - Then it stamps the target from `e` to `e + 1`, and sets the map through the writer.
  - Run again once done, it answers done.
  - `--copy` (keeping the feed history, `SetMapRequest.copies = 4`) is ticket 6 PR 2's (#1729, its own section).
- **`drop-partition`** moves P's files and any `.replaced` ones into `DIR/.phdb-dropped/<P>-<epoch>-<time>/`, deleting nothing, the main file last, so a drop that stopped part way finishes on a retry (cli692's N6). It refuses while the map places P on the node or P is open there.
- **`relocate --old-unreachable`** still asks the old node's `Status` for 3 s, and refuses if it answers serving P (cli692's S3).
- **`phdb cluster status`** gives each partition's state, for example `fenced (operator)`.

## Partition upload (for restore, 8b PR 2, and relocation by file copy, ticket 6 PR 2)
**`Admin.PartitionUpload`** (client streaming, gRPC only, admin scope, a cluster node only) streams one file of a partition's set into a node. **`Admin.PartitionUploadStatus { upload_id = 1; partition = 2 }`** says how many bytes of an upload the node holds, so a client can resume, and whether an install of `partition`'s set is in progress there (#1848, 1.3.0; empty `partition`, from an older client: false). Both answer `Unsupported` on a single node.
- **A partition is a set of files,** named by their suffix of the partition's database path: `""` for the main file, `-wal-<n>` for a WAL sidecar, `-feed` for the change feed's sidecar. Each node maps a name onto its own path. **`PartitionFile { name = 1; bytes = 2; sha256 = 3 }`** (common.proto) describes one.
- **`PartitionUploadHeader`:**
  - `partition` (1), and `cluster_id` (2) and `epoch` (3): what the main file says it is, so the epoch the copy is *of*;
  - `upload_id` (4): 32 lower-case hex, chosen by the client;
  - `purpose` (5): `RESTORE` or `RELOCATE`;
  - `file` (6): the file this upload carries;
  - `manifest` (7): every file of the set, `file` among them, with the main file required.
- **`PartitionUploadChunk { header = 1; offset = 2; data = 3 }`:** the first message carries the header. Each message's data starts where the node's bytes end, and is at most the node's `max_chunk`. That's 512 KiB, or less on a node whose `--max-request-bytes` is lower: min(512 KiB, the limit − 16 KiB), at least 1 KiB (cli692's F3 on #1728). A message that doesn't come within `--stream-idle-ms` ends the upload with `DeadlineExceeded`, which frees its place; it then resumes (cli692's F1).
- **Replies:** `PartitionUploadReply { received = 1; complete = 2 }`, and `PartitionUploadStatusReply { received = 1; complete = 2; max_chunk = 3; installing = 4 }`. A client asks the status first, for `max_chunk`.
  - `complete` holds only while the file is staged: an install renames it away.
  - `installing` holds while the partition's install marker is staged. The node then takes no upload of the partition, and a file the install already renamed isn't complete. A relocation or a restore run again over an interrupted install therefore sends nothing and goes on to its stamp, which finishes the install (#1848).
- **A full disk or quota** answers `NoSpace` (`ResourceExhausted`, 507): free space, then resume from the status. Nothing written is lost (cli692's F2).
- **Accepted only while the partition isn't open on the node,** with one upload of a given file of it at a time, and at most `--max-uploads` (default 1) at once; more are `Overloaded`. A resume must send the same header (`InvalidArgument` otherwise).
- **Staged, never served:**
  - Bytes go to `<cluster DIR>/.phdb-incoming/<upload_id>.part` (the directory mode 0700, never a link).
  - When every byte has arrived and the SHA-256 matches, the file is synced and renamed `<partition>.phdb<name>.ready`. Then its header is written beside it (`….ready.header`). The header is the commit marker, written last after any older one is removed, so a crash between the steps leaves a ready file with no header, which the install never takes (feed1248's F1 on #1728).
  - A file whose bytes don't match is dropped (`InvalidArgument`): upload it again.
  - Incomplete uploads untouched for 5 minutes are deleted, and so is every incomplete one when the node starts. Ready files are kept.
- **Installed by ticket 6's stamp,** not by the upload. Relocate's first step on the new node (copy, promotion and restore alike) installs the set once every manifest file is ready with one header. It checks the header against the stamp's partition and epoch (a restore may name an older epoch, and with `restore_from_cluster_id`, another cluster), replaces the partition's whole file set, then raises the epoch. The map change opens the partition. This upload section ships the staging; the install comes with ticket 6 PR 1.

## Ticket 6 PR 2: relocation by file copy
A partition moved by copying its closed files keeps its history, so feed tokens resume across the move. Fencing, closing, `relocate` and the stamp are PR 1's (its own section). PR 2 adds:

**`Partition.history_epoch`** (cluster.proto, field 5, `uint64`): the epoch P's current history began at.
- **Derived where a map is set** (`SetMap`), never taken from the map sent, so a map built by hand or from an older one can't carry a history across a move that broke it:
  - an unchanged epoch keeps the current map's value;
  - an epoch raised by a relocation by copy keeps it;
  - any other raise (a promotion, a restore) sets it to the new epoch;
  - a new partition's is its epoch;
  - a node's first map, unless a peer's, is derived over an empty map, so each history starts at its epoch. A restore's forced map onto fresh nodes doesn't carry the backup map's old values (simp724's S1 on #1729).
  - **A forced map** (`SetMapRequest.force`, amendment 1) is derived the same way against the receiving node's map, as a change that copied nothing, and can't list `copies` (`InvalidArgument`): a copy is a planned move, made through the writer. Its epochs must be new, so no history value is used twice (simp724's F1 and F2 on #1729):
    - **The node** refuses (`InvalidArgument`) a forced map that lowers a partition's epoch or moves it to another node at the same epoch, against its own map. The table rules of a change don't apply.
    - **`phdb cluster set-map --force`** checks the same against every node it reaches, since the receiving node can be behind. It refuses, naming the node, and reports the nodes it couldn't reach as `unchecked`.
    - So a token can expire across a forced map but never resumes across another history, provided no unreachable node had a newer epoch. An unchecked node is normally the down writer: check its map file (`phdb cluster show-map --file`) if it may have one.
- **Checked:** a map whose `history_epoch` is past its `epoch` is invalid.
- **Maps from before ticket 6** have 0. No epoch had moved then, so it reads as "never broken".
- **Peers take it as set:** a pushed or pulled map arrives derived.

**`SetMapRequest.copies`** (cluster.proto, field 4, `repeated string`): the partitions this change relocates by copy (`relocate --copy`, which `phdb cluster move` calls).
- It marks the change only and is never part of the map.
- Each listed partition must move to another node at exactly its epoch + 1. Otherwise the call is `InvalidArgument`. A node's first map can't list one.

**Feeds:** a cluster token's component taken at epoch `e` resumes while its partition's `history_epoch` is at most `e`. Otherwise it's `FeedExpired`. That's checked at the resume, and again when a part reopens where the map now puts its partition. A part that reopens records the epoch it opened at, so later checkpoints carry the new epoch. The token format is unchanged.

**`BackupDownloadRequest.fenced_file`** (admin.proto, field 6, `optional string`): on a cluster node, one file of `partition`, closed here after a fence, sent as it lies. No backup is taken.
- `fenced_file` names the file by its suffix after the partition's database path (`""` the main file, `-wal-<n>`, `-feed`; ICR 0135). It's `optional` so that `""` asks for the main file: set, it asks for a fenced file; unset, for a backup.
- **The file** is one the close's hash listed (PR 1's closed record, `close.rs`'s `Closed::file`), read from the partition's own path.
- **The chunks** are `BackupChunk`s of the file's bytes from `offset`. The last carries `total` and the file's `sha256`, as hashed at the close.
- **Refusals:**
  - only a partition in state `closed` (PR 1), and only once its hash is done; otherwise `FailedPrecondition` (a failed hash says to close it again);
  - a name the hash didn't list: `NotFound`, naming the files it did;
  - a file that isn't its listed size any more (it changed after the close): the download fails with `FailedPrecondition` rather than sending past or short of it. This holds for every download that streams a kept file;
  - `partition` is required;
  - `durable`, `replica` and `backup_id` must be unset (`InvalidArgument`);
  - a single node refuses `fenced_file` (`InvalidArgument`).

**`PartitionFile`** (common.proto) is the upload's (the section above). PR 1's closed-partition status (`LocalPartition.files`) lists one per file, and `fenced_file` takes its `name`. A move sends the closed partition's whole set, which the stamp installs only once complete. With a change feed, as every cluster partition has, that's the main file, every `-wal-<n>` and the feed sidecar `-feed`: a clean close keeps the WAL files as the feed's retained history (D310 §2.1), so the set can be as large as the feed's retention, and the move's downtime grows with it. That's why feed history survives: the WAL holds the retained changes, and the feed sidecar, bound to the database's id, holds the feed's sessions.

**`phdb cluster relocate P --to ID --copy`** sends PR 1's map change with `copies = [P]`. It's refused with `--old-unreachable`, since a copy is made from the old node's closed files, and a stopped node's partition is promoted instead. The CLI doesn't check that the stamp installed a copy: a rerun after a successful stamp also installs nothing. The guide says `--copy` is for files copied whole (by `move`, or by hand through the upload).

**`phdb cluster move P --to ID [--drop-source]`** (`cluster/moving.rs`) runs the whole move against the writer's map, where P is on OLD at epoch `e`:
1. **Fence and close** P on OLD (skipping what's done), then poll OLD's `Status` until P's `files` are listed. A failed hash is closed again. A close the database itself reported an error for stops the move.
2. **Copy** each file: `PartitionUploadStatus` on NEW for `received` and `max_chunk` (nothing is sent for a complete file, or while NEW reports the partition's install in progress: the stamp finishes it), then `BackupDownload{fenced_file}` from OLD at `received`, re-chunked into `PartitionUpload{RELOCATE, epoch e, manifest = OLD's files}`. The upload id is the first 16 bytes, as hex, of a SHA-256 over the cluster, the partition, `e`, the file's name and its hash. So a rerun resumes its own uploads, and a re-close with other bytes starts new ones. The download's last chunk must carry the listed size and hash.
3. **Stamp** NEW from `e` to `e + 1`. Compare the reply's `files` (the installed set, Q1) with OLD's closed `files`, by name, size and SHA-256. A mismatch stops the move before the map changes. The stamp itself refuses a staged set that doesn't match the manifest it was sent, so no test can produce a mismatch through the API: only `compare`'s unit test covers this check (simp724's N4).
4. **The map:** `relocate --copy`. Its stamp is a no-op now (the file is at `e + 1`).
5. **Serving:** poll NEW's `Status` until P is `serving`. A node serves P only at the map's epoch, so the state is enough.
6. **`--drop-source`:** `drop-partition` on OLD, only after step 3 compared and matched.

**A rerun** finds where the last run stopped:
- the map already names NEW: it's done, and nothing is compared or dropped;
- NEW's file is at `e + 1` (the stamp ran): it copies OLD's closed set and stamps again, as a first run does. The stamp installs the staged set over the earlier copy, which moves aside, and the move compares it. An earlier copy is never taken for this run's: OLD may have been unfenced and written to between the runs, and the stamp's identity row changed the main file, so the earlier copy can't be compared with what OLD closed now (audit120's F1, 2026-11-12).

Nothing is persisted client-side. The report gives the write downtime (fence to map, when this run fenced), the read downtime (close to serving), each file's size and bytes sent, whether the copy was verified, and what happened to the source.

## Amendment: fences and moves after #1800 (1.2.0 audit)
- **`Close` makes the fence the operator's, and persists it.** Whatever fenced the partition (`phdb cluster fence`, or the start fence), a close turns it into an operator's fence in `fenced.json`, so a closed partition doesn't reopen and lift its fence on a peer's map at a restart, mid-move.
- **A stamp that installs a staged set clears the operator's fence** on that node: the files are another copy, at a new epoch (a move or relocation back onto a node that once held the partition). A stamp that installs nothing keeps the fence. A restore's stamps keep it, and the restore lifts it once its map is set.
- **`move` step 1 fences P whenever it's open on OLD,** fenced already or not (a start fence isn't persisted), and refuses a partition that is still `opening` there: run the move again once it's open.
- **The report's `verified`** is `true` for every move that copied: the installed set is always compared with OLD's closed files before the map changes. Only a run that finds the move already done reports `false`, since it compared nothing.
- **`FENCE_REASON_OPERATOR`** (`cluster.proto`) says the same: set by `fence` or a `close`, lifted by `unfence` or by a stamp that installs a set.

## Callers changed
None yet: ticket 1 adds a mode, a service and a scope, and changes nothing a single-node server answers, except that `__phdb_` table names are refused and hidden.

## Amendment: `Admin.Info`, `Flush` and `Compact` on a cluster node (#1852, 1.3.0)
Additive; the numbers are the coordinator's (`.coord/numbers.md`). In 1.2.0 a cluster node answered these three `Unsupported` (the router's catch-all).
- **`Admin.Flush` and `Admin.Compact`** take `MaintenanceRequest { string partition = 1; }` in place of `Empty`, which is wire-compatible: an old client's empty message decodes as an empty request.
  - **On a cluster node:** an empty `partition` acts on every partition the map gives the node that's open, serving or fenced (a fenced partition's files still change), one after another: the set `Info` lists, so a copy the map moved away that's still open here isn't one of them. Each is tried even after one fails, and the answer is the first failure's code with every failed partition named in its message. A named one acts on that partition alone: `WrongPartition` for one another node holds, `PartitionUnavailable` for one closed or not open here, and `NotFound` for one the map doesn't list.
  - **On a single node:** `partition` must be empty (`InvalidArgument`).
  - **Never forwarded:** each node answers for its own partitions, as a backup does.
- **`Admin.Info`** gains `repeated PartitionInfo partitions = 7` and `repeated string other_partitions = 8`.
  - **On a cluster node:** `partitions` lists each partition the map gives the node, in id order. `other_partitions` lists the map's partitions other nodes hold. The top-level fields describe the node: `path` is its cluster directory, `file_bytes` its partitions' files together, `free_bytes` the free space on that directory's disk (0 when no partition is open), and `tables` the map's tables.
  - **On a single node:** both lists are empty, and the top-level fields are as before.
- **`PartitionInfo`:** `id = 1`, `path = 2` (its database file), `file_bytes = 3`, `tables = 4` (its own file's), `state = 5` (`LocalPartitionState`), `fence_reason = 6` (`FenceReason`), `awaiting_peers = 7` (bool, 1.3.0, #1829), and `lease_remaining_ms = 8` (1.3.0, D326).
  - The state, fence reason and `awaiting_peers` are as `Cluster.Status` reports them.
  - `file_bytes` and `tables` are set only for an open partition (serving or fenced).
  - A partition the map places on the node that it hasn't opened (no file, or a failed open) is `LOCAL_PARTITION_STATE_UNSPECIFIED`.

## D326 PR 1: leases (1.3.0)
**A partition serves on its node only while a majority of the map's nodes grant it a lease** (D326). Additive on the wire.

**Proto** (numbers from the coordinator, `.coord/numbers.md`, 2026-11-14):
- **`Cluster.Lease(LeaseRequest) returns (LeaseResponse)`:** node to node, cluster scope, gRPC only.
  - `LeaseRequest { cluster_id = 1; node_id = 2; map_version = 3; round = 4; repeated LeasePart parts = 5; lease_ms = 6; start = 7; }`. Another cluster's id is `InvalidArgument`. A `lease_ms` other than the grantor's `--cluster-lease-ms` is `FailedPrecondition`, naming both (audit120's M1). `start` is a random id per start of the asking node: a request with another id than the grant's replaces it whatever its round (audit120's S-b); within one start, an older round is ignored.
  - `LeasePart { partition = 1; epoch = 2; }`.
  - `LeaseResponse { newer_map_version = 1; repeated LeasePart granted = 2; repeated LeaseWithheld withheld = 3; grace_remaining_ms = 4; }`. A refusal isn't an error: the reply says what was granted and why the rest wasn't.
  - `LeaseWithheld { partition = 1; holder = 2; remaining_ms = 3; }`.
  - **`Cluster.Release(ReleaseRequest) returns (ReleaseResponse)`** (D326 PR 2): node to node, cluster scope, gRPC only. `ReleaseRequest { cluster_id = 1; node_id = 2; round = 3; repeated LeasePart parts = 4; start = 5; }`, `ReleaseResponse {}`. A node sends it to every node of its map when it closes a partition. A grantor drops the parts from its grant to that node only if the grant is of the same `start` and its round is no newer than the release's; it then ignores lease requests of an older round. Another cluster's id is `InvalidArgument`.
- **`LocalPartition.lease_remaining_ms = 14`** and **`PartitionInfo.lease_remaining_ms = 8`**: the time left on the lease, 0 without one.
- **`NodeStatus.grace_remaining_ms = 6`**: the time left on the node's start grace.
- **`FenceReason.FENCE_REASON_LEASE_LAPSED = 3`**: the lease ran out. `AWAITING_PEER_MAP` now means no lease since the partition opened here.

**Flag:** `phdb serve --cluster-lease-ms` (default 10000). Refused at start below 3 × `--cluster-push-timeout-ms`.

**Behaviour:**
- **A grantor** grants at its own map's version only, what that map gives the asker at the epochs asked, for L from receipt on its clock. It withholds a partition while its grant to another node runs, and grants nothing during its start grace, `L·(1+ρ)` (ρ = 1%), its own vote included.
- **The holder** asks every L/3 (sooner while a partition it serves has none), from the nodes that answered its round's map fetch, and holds P until `t0 + L·(1−ρ)/(1+ρ)` once a majority granted it.
- **Writes** need the lease and no operator's fence (`Fenced` otherwise, with the reason), and are checked again once the commit returns: past the lease's end, `OutcomeUnknown`. A transaction's `Commit` with writes is checked the same way, and a retry of it finds the same outcome.
- **Feeds (D326 PR 2):** a cluster partition's feed components deliver only under its lease, their catch-up included. Without one since the partition opened, while the node's last lease round reached a majority, they wait. Once the lease lapses, or a round misses a majority, they end with `PartitionUnavailable`, and a new subscribe of the partition there is refused. A quiet component ends at the lease's end too.
- **Reads** (`Get`, `MultiGet`, `ReadRow`, `Scan`, a fanned-out part, `Transactions.Begin`, `TxnGet`, `TxnGetRow`, `Snapshots.Open`, `Graph.Traverse`, `Vectors.Nearest`) need the lease when they take their snapshot, checked again after: `PartitionUnavailable` otherwise. New in 1.3.0: the fence was write-only. `Feed.Subscribe` isn't gated here (D326 PR 2).
- **`Unfence`** without `force` checks the peers as before; with `force`, it lifts the operator's fence alone. Either way the partition serves once it holds a lease.
- **A node change:** the writer takes no further change until `L·(1+ρ)` after it saw a majority of both node sets hold the change (audit120's L1); `SetMap` waits that out before it answers.
- **Two nodes:** a majority is both, so with one down the other stops serving within L.


## D328 PR 1: read replicas in the map (1.3.0)
**A node the map lists in `Partition.replicas` holds a replica copy of the partition, which follows the partition's owner** (D328, #1851). Additive on the wire. Routed reads are PR 2, `phdb cluster promote` PR 3.

**Proto** (numbers from the coordinator, `.coord/numbers.md`, 2026-11-14):
- **`Partition.replicas = 7`** (`repeated string`): node ids, in order of preference. Each a map node, none P's `node`, none twice; a map that removes a node must drop it from every list (`InvalidArgument` otherwise). A change to it alone isn't a move. The writer adds the first replicas only once every node reports the map feature `replicas` (`NodeStatus.map_features`).
- **`LocalPartition.role = 15`** (`PartitionRole`: `PARTITION_ROLE_OWNER`, `PARTITION_ROLE_REPLICA`) and, for a replica copy: **`replica_of = 16`** (the owner node it last dialled), **`replica_applied_seqno = 17`**, **`replica_primary_seqno = 18`**, **`replica_lag_ms = 19`** (since the owner last said it was caught up, on the copy's clock) and **`replica_state = 20`** (`ReplicaState`: `BOOTSTRAPPING`, `FOLLOWING`, `BEHIND`, `STOPPED`, `OWNER_FEED_OFF`). A copy's `error` is its follower's last error while it isn't following.
- **`PartitionInfo.replica = 9`** (admin.proto, the existing `ReplicaInfo`): set on each replica copy `Admin.Info` lists, beside the partitions the node owns; `primary` is the owner's address. Its `state` is unset.
- **`/metrics`:** each copy's `pigeonhole_replica_*` gauges, as a single node's replica has them, labelled `pigeonhole_partition`.

**Behaviour:**
- **The owner's side.** `Replication.Follow` on a cluster node serves the open partition it owns whose database the token names; none gives `WrongPartition` with the node's map version. The stream runs under P's lease (D326): it waits for one and ends with `PartitionUnavailable` when it lapses. `Admin.BackupDownload { partition, replica }` on a cluster node takes a durable snapshot and sends the feed token to follow from.
- **The owner's change feed must be on (S1).** Without it, both answer `FailedPrecondition` naming `--change-feed`, and the copy reports `OWNER_FEED_OFF`.
- **Cluster scope.** A cluster-scope token may make `Follow` and a `BackupDownload` with `replica` and a `partition` (the nodes' own calls to each other); every other call keeps its scope.
- **A new history bootstraps again.** When the map's `history_epoch` for P is above the epoch in the copy's identity row (a relocate without `--copy`, a restore), the copy bootstraps again from the owner rather than resuming. A copy move resumes.
- **A move onto a replica's node is refused (S4, until PR 3).** `phdb cluster move`, `relocate` and `restore --partition` with `--to` a node in `P.replicas`; and on that node, `Cluster.Stamp` for P while its replica copy is open (`FailedPrecondition`, naming the copy). `drop-partition` refuses while the copy is open. The steps: set a map without the node in P's replicas, `drop-partition` P there, run the command again.
- **Outside the lease machinery (S3).** A replica copy is never asked for, confirmed or lapsed, and `Fence`, `Unfence` and `Close` don't act on it (it isn't a partition they find).

## D328 PR 2a: single-partition reads from replicas (1.3.0)
**A `Get` or `ReadRow` sent with `x-pigeonhole-read-replica-max-lag-ms` may be served by a replica of its partition** (D328 §3). Additive on the wire.

**Headers** (not proto; an ICR line each):
- **`x-pigeonhole-read-replica-max-lag-ms: N`** (request): the staleness the read accepts. On a single node it's ignored.
- **`x-pigeonhole-min-primary-seqno: S`** (request, now also on cluster nodes): read-your-writes for the read's partition. On a read across partitions, together with the first header, it's `InvalidArgument`.
- **`x-pigeonhole-served-by: owner|replica`** and **`x-pigeonhole-served-seqno`** (response): set on a read sent with the first header.

**Proto** (numbers from the coordinator, `.coord/numbers.md`):
- `ForwardRequest.to_replica = 44`, `.replica_max_lag_ms = 42`, `.min_primary_seqno = 43`: the entry node chose this node's replica copy. The read is served from the copy, never as owner, else `ReplicaBehind` or `PartitionUnavailable`, and the entry node tries the next replica or the owner.
- `ForwardResponse.served_seqno = 28`: the seqno the serving node read at, for a single-partition read.

**Behaviour:**
- **Freshness** is the copy's own clock since the newest owner message whose durable frontier it had applied through (D330's M2: this keeps moving under sustained writes). A copy that's bootstrapping its first copy, or stopped, serves nothing.
- **Order:** the entry node tries P's replicas in the map's order, skipping one found behind or unreachable in the last 2 s, then the owner, within one deadline from the request's arrival.
- **A replica copy's reads** don't take P's lease (S3). Its writes stay refused.
- **Never routed to a replica:** writes, transactions, snapshots, `Subscribe`, schema and admin calls, and (until PR 2b) reads across partitions.

## D328 PR 2b: reads across partitions from replicas (1.3.0)
**A multi-get, scan, nearest search or traversal sent with `x-pigeonhole-read-replica-max-lag-ms` takes each partition's part from its replicas first** (D328 §3, S2). Additive on the wire.

**Proto** (numbers from the coordinator, `.coord/numbers.md`):
- `ForwardScanRequest.replica_max_lag_ms = 5`, `.min_primary_seqno = 6`, `.to_replica = 7`: the entry node chose this node's replica copy for the partition's pages.
- `ScanPage.served_seqno = 5`: the seqno a page was read at (the replica's applied seqno, or the owner's visible seqno, after the page); 0 on a scan sent without the bound.
- A multi-get's or nearest search's part to a replica is `ForwardRequest` with `fanout_part` and `to_replica` (PR 2a's fields). It holds no budget on the replica, as an owner's part holds none.

**Behaviour:**
- **Parts:** the entry node tries the partition's replicas in the map's order, skipping one backed off, then the owner. A traversal's hops are multi-get parts.
- **Scans (S2):** each page checks the copy's freshness before its snapshot and again before it's sent. Past the bound the stream ends with `ReplicaBehind`, and the entry node reopens the partition from the last page's position on the next replica or the owner: rows aren't skipped or repeated, and the row limit carries over.
- **A scan, nearest search or traversal at a snapshot, or a multi-get at one,** stays the owner's. Read-your-writes with a read across partitions stays refused (PR 2a).
- **The response headers** `served-by` and `served-seqno` aren't set on reads across partitions, whose parts can come from different places. A scan's pages carry `served_seqno` instead.

## D328 PR 3: promotion, and moves onto a replica's node (1.3.0)
**`phdb cluster promote P --to ID` makes a node holding P's replica P's owner** (D328 §6). Additive on the wire.

**Proto** (numbers from the coordinator, `.coord/numbers.md`):
- `StampRequest.promote = 7`: the file is this node's replica copy of P, at `replica_epoch`. The node makes it a primary at the last commit it applied (`Pigeonhole::promote`) if it's still a replica, then raises its epoch to `to_epoch`. Refused with a staged set, with `restore`, or while the copy is open here.
- `StampRequest.replica_epoch = 8`: the epoch the copy's identity row records, the owner's at its bootstrap (`e_b`). The file must still record it, and it must be at most `from_epoch`.

**Status:** a replica copy's `LocalPartition.epoch` is now its identity epoch (`e_b`), not the map's.

**Behaviour:**
- **Promote** checks:
  - the owner is fenced or closed, or `--old-unreachable` (refused if it answers and serves P);
  - ID's copy satisfies `history_epoch <= e_b <=` the map's epoch.
- **Promote's steps:**
  1. A map without ID in P's replicas (which closes the copy).
  2. The stamp with `promote`.
  3. The map with P on ID at the epoch + 1 and a new history.
  4. A wait until ID serves P at that epoch, as a move's (`--timeout` bounds it; #2035).
  5. The report: `applied_seqno`, `owner_durable_seqno` and `lost_commits` ("unknown" with `--old-unreachable`).
- **A rerun** finishes from the closed or stamped copy, if the map still has P where the stopped run left it. Once the map has moved on (a set-map, relocate or promote since), the stamp refuses a file that's already a primary, rather than stamp it over what P took since: the operator moves it aside.
- **Not in 1.3.0:** making the old owner a replica automatically (the owner's #1484 call: the operator rejoins it).
- **`Admin.Promote` on a cluster node** answers `FailedPrecondition`, naming `phdb cluster promote`.
- **S4, now done for you:** `move`, `relocate` and `restore --partition` with `--to` a node in `P.replicas` first set a map without it there, and wait for it to close its copy. The set installed replaces the copy's file, which goes aside. The node still refuses `Stamp` while a copy of P is open, as the safety net.

## D330 PR 1: the map's writer under a lease, with terms (1.3.0, #1484)
**The map's writer holds a lease as a partition's owner does, and maps are ordered by a writer term.** With failover on, a node is elected in a down writer's place. Additive on the wire.

**Proto** (numbers from the coordinator, `.coord/numbers.md`):
- `ClusterMap.writer = 9`, `.writer_term = 10`: the writer the map names, and the term it was elected or forced at. A map names a writer from term 1 on, and only then. At term 0 the writer is the smallest id, as before.
- `ClusterMap.failover = 11`: off by default (the owner's Q1). Turned on with `set-map`. Off, no node elects a writer.
- `LeasePart.term = 3`: the writer lease's term (`partition` `__writer`, `epoch` 0).
- `LeaseRequest.writer_term = 8`: the asking node's map term.
- `LeaseResponse.writer_term = 5`: the grantor's highest term, on an answer to a vote.
- `NodeStatus.writer = 8`, `.writer_term = 9`, `.writer_lease_remaining_ms = 10`.
  - `writer_term` is the node's highest term: its map's, or one it voted for.
  - `writer_lease_remaining_ms` is, on the writer, its own lease; elsewhere, the node's grant of it to the writer.
- **Map feature `writer_terms`:** `writer`, `writer_term` and `failover` go into a map only once every node reports it.

**Flag:** `phdb serve --cluster-failover-after-ms` (default 0, which means 2 × `--cluster-lease-ms`): the failover margin.

**Ordering:** maps are ordered by `(writer_term, map_version)`.
- A node takes a map with a higher term, whatever its version, and refuses one with a lower term.
- An equal pair with other contents is divergent. An equal pair with the same contents is a no-op install.
- A lease round orders peers' maps the same way. So does a grantor, for its version check and `newer_map_version`.

**The writer lease:**
- `__writer` is a reserved partition id. The writer asks for it in its lease rounds at the map's term.
- A grantor grants it to the node its map names as writer, at the map's term, unless it voted for a higher one. It withholds it from any other node as it withholds a partition.
- From term 1, `SetMap` needs it before the install, waiting up to `L·(1+ρ)` plus a push timeout for it, and again before the push. If it's gone by the push, the map stays installed on the writer and the answer is `OutcomeUnknown`: the map may still reach the cluster at the writer's next round, or be replaced by an elected map (simp724's S1 on #2056). At term 0 the lease isn't needed, so a cluster whose older nodes don't grant it can still change its map.
- A plain `SetMap` keeps the current map's `writer` and `writer_term`, whatever the request says.
- A node that installs a map naming another writer releases its writer lease to every node (`Cluster.Release`, keyed by the term).

**The term fence:**
- A node refuses any map below the highest term it voted for: on a push, a set, a forced set or a round's catch-up.
- The vote is synced to `cluster-writer-term` in the node's cluster directory before it's answered, so the fence survives a restart.

**An election** runs only while the map has `failover` on. It starts on a node once:
- its grant of the writer lease has been out for the failover margin;
- every node it reaches reports no writer lease;
- each smaller live id (one that answered) has had a margin to go first.

Its steps:
1. **A vote:** `Cluster.Lease` with the writer lease alone, at one above every term it has seen. A grantor grants it, whatever the request's map version, when:
   - its start grace is over;
   - no other node's writer lease runs there;
   - the term is above its map's and above any term it has voted for.

   The grantor records the term, then answers. The vote joins the candidate's grant there rather than replacing it.
2. **The newest map** by `(term, version)` that the voting majority holds.
3. **That map** at the new term, naming the candidate, at the next version. It's pushed until a majority holds it, while the vote's lease runs.

**`set-map --force`:** once every reachable node keeps `writer_terms`, the forced map takes a term above every one they know (simp724's S2), naming its writer: the map's `writer` if set, else the smallest id. It must be reachable. A node that knows a higher term refuses it. If a node knows a term but runs a build without terms, the force is refused.

**`phdb cluster status`** adds `writer`, `writer_term`, `writer_lease_remaining_ms` (the writer's own) and `failover`.

**Not yet:** the guide's failure model and timeline (PR 3). Partition failover, its events and metrics are D330 PR 2, below.

## D330 PR 2: partition failover by the map's writer (1.3.0, #1484)
**With the map's `failover` on, the writer promotes a down partition's freshest replica, through D328's promote path, and records it in the map.** Off by default. Additive on the wire.

**Proto** (numbers from the coordinator, `.coord/numbers.md`):
- `ClusterMap.failover_rejoin = 12`: reserved (the owner's Q4); a map setting it is refused. (1.4.0 activates it as D336's rejoin after the tail: ICR 0147's PR 4 section.)
- `ClusterMap.failovers = 13`: repeated `FailoverEvent`, a new message with its fields numbered from 1:
  - `kind` (`FailoverKind`: PARTITION or WRITER), `partition`, `from`, `to`;
  - `at_ms` (the writer's wall clock, never compared), `writer`, `writer_term`;
  - `applied_seqno` and `primary_seqno` (the promoted copy's applied seqno and the owner's durable seqno as it last heard it);
  - `in_doubt_xids` (at most 4 KiB, as of the owner's last renewal) and `in_doubt_count`;
  - `to_epoch` and `state` (`FailoverState`: PENDING, DONE, ABANDONED).

  The map keeps the last 16 finished events, and every pending one.
- `Partition.failover = 8` (`FailoverMode`: INHERIT, OFF, ON). The map's flag is the master switch: OFF opts P out, and ON is INHERIT's behaviour.
- `Partition.failover_count = 11`: P's failovers, ever; it never goes down.
- `LeaseRequest.pre_vote = 9` (bool): an election's pre-vote (Raft's). A candidate asks for real votes, and records its own, only once a majority would vote. A node answers it as the vote, recording, granting and fencing nothing, and says yes only once the writer lease has been out there for the failover margin (simp724). Without it, a node cut off from every other ran an election it couldn't win; its recorded vote then fenced the live writer's lower-term maps from it for good once it rejoined (found by §8 test 2). A build without leases answers `Unimplemented`, as to a vote: no pre-vote. A vote that's really held and lost can still strand its candidate; the live writer then adopts its term (#2073, below).
- `LeasePart.in_doubt_xids = 4` and `.in_doubt_count = 5`: an owner's in-doubt external shares of P, sent with its renewals while the map has failover on, as the operator pastes them into `phdb cluster txn decide` (UTF-8; hex only for an xid that isn't). They're empty in an answer.
- `NodeStatus.failover_blocked = 12`: on the writer, each down partition it doesn't fail over, and why.
- `NodeStatus.grants = 13`: every partition lease the node grants that still runs (`LeaseWithheld`: partition, holder, time left). The writer's survey reads it.
- `LocalPartition.failover_blocked_reason = 26` was assigned and isn't used: the owner of a down partition can't report it, so the writer's `failover_blocked` replaces it (simp724's F6).
- **Map feature `writer_terms`** gates every field above, as it gates `failover`.

**Flag:** `phdb serve --cluster-failover-max-lag-ms` (default 0, no limit). An automatic failover refuses a replica staler than that beyond the owner's last renewal.

**Down:** the writer's own grant of P to P's owner has run out, unrenewed, the failover margin ago.
- A writer that took office since counts from the owner's first renewal it saw, or from a lease after taking office (simp724's S3).
- Down partitions are reported, not failed over, when:
  - the map's `failover` is off;
  - P is OFF;
  - P has no replicas;
  - the owner answers and serves P, or the operator fenced (`FENCE_REASON_OPERATOR`) or closed it there. An owner that answers but has lost its lease reports Fenced awaiting its peers, and counts as down;
  - any other node still grants P's lease to its owner (`NodeStatus.grants`: the owner is alive, cut off from the writer alone).
- A node that doesn't answer the survey is unknown, not granting. The grant round still keeps two owners from serving at once.
- A partition blocked after a survey is surveyed again only once it's due, or when the map changes (perf287 on #2069). It's due when the grant it waits on ends ("node X still grants its lease"), else after the failover margin. A newly down partition is surveyed at once, and a survey any down partition is due takes every down partition, so none keeps a stale reason through another's survey (perf2's S2 on #2069, #2073).

**The replica:** of P's replicas, the one with the highest applied seqno (then map order) whose copy:
- is FOLLOWING or BEHIND;
- is at the writer's own map version and term;
- is inside P's history;
- is no staler than the owner's last renewal plus a heartbeat (1 s), and within `--cluster-failover-max-lag-ms`.

The owner's last renewal is the writer's own last grant of P to it, less a lease. The writer is one of P's grantors, so it has this whatever its office time; a writer elected after the owner died still measures from the owner's real renewal (simp724's B1 on #2069). A writer that has seen no renewal of P's owner since it started has no baseline. It blocks P with a reason that says to promote by hand (`phdb cluster promote P --to <replica> --old-unreachable`).

**The promote** is `phdb cluster promote`'s, shared code, run by the writer over its peers. One runs at a time.
1. **A map** takes the copy's node out of P's replicas and, with writer terms or failover in the map, records the promote PENDING at its `to_epoch`.
   - `to_epoch` is above P's epoch and above every epoch a promote of P has recorded (simp724's S2): a copy stamped by a promote that never finished never matches a new history.
   - An older pending promote of P becomes ABANDONED.
2. **The stamp** at `to_epoch`. A promote's stamp may raise the epoch by more than one; every other stamp still raises it by exactly one.
3. **The map** gives P to the copy's node at `to_epoch`, with a new history, marks the event DONE and raises `failover_count`.
4. **It waits** for P to serve there.

A writer that stops between the stamp and the map leaves the promote PENDING. The next check finds the copy stamped at `to_epoch` and finishes it (finish only; simp724's F4). `phdb cluster promote` by hand does the same, and resumes by the pending epoch, not "the map's + 1".

**Pending promotes are kept.** A map that drops or alters a pending promote whose `to_epoch` is above P's epoch is refused, on a set, a forced set, a push or a catch-up. It may only:
- finish it, with the map giving P that node at that epoch;
- abandon it, for a later promote of P recorded above it.

No other move takes P to an epoch at or below a pending one's.

**An election** records a WRITER event in the elected map.

**The writer's duties** (an election, then failovers) run on a task of their own after each lease round, one at a time, never inline. Every survey asks all nodes at once, under one deadline: the push timeout, at most a sixth of the lease. This fixes #2056's stall, where an election's survey asked nodes in turn inside the lease round, so a black-holed peer could delay the node's own renewals.

**A map change wakes a replica copy** whose partition's owner, epoch or history it changes (D330 amendment 2). The copy looks the owner up at once, rather than after its retry pause (up to 10 s).

**Metrics:** `pigeonhole_cluster_failovers_total{partition}` (from `failover_count`) and `pigeonhole_cluster_writer_term`, from the node's map: every node shows the same.

**`phdb cluster status`** adds `failover_blocked` (the writer's) and `failovers` (the map's events). Each node's JSON has its `grants`.

#### A node stranded by a lost vote (#2073, simp724's design)
**The problem.** A candidate that passes its pre-vote but loses its real vote has recorded its own vote for term N. Say it was cut off between the rounds. The install term fence then refuses every map below N. If the live writer stays at a lower term, the node never takes its maps: its partitions stay fenced, and it routes on an old map. The node mustn't simply take a lower-term map, which would break the vote's promise.

**Worse: it stopped every other node's leases too.** Each node's lease round pushes its map to a peer that answers with an older one. A peer that didn't take it blocked the round (audit120's F2 on #1899), so with the stranded node refusing every push, no node confirmed a lease, the writer's included.
- **Now:** a peer whose push the term fence refuses counts as one that never answered, not as behind.
- **Why that's safe** (D326, not F2; audit120's S1 on #2083):
  - the node can't renew a lease once a majority holds a newer map;
  - its grantors withhold from any other node a lease it still holds, until that lease runs out;
  - a round that leaves it out still needs a majority of holders and of grants.

  F2 predates D326, and the grant rule now covers the old-owner case it was written for. The fence's marker also matches a voter in an election that won or is still running. Then the pusher is a replaced writer, and its majority includes a voter that refuses the push or refuses its writer lease.
- **Also:** the writer's own rounds note the refusal for the adopt duty below.

**The fix: the live writer adopts the term.**
- **How the writer notices**, with no new wire field:
  - it notes each node it answers with `newer_map_version` (the Lease handler), and each node whose map push the term fence refuses (matched by the refusal's marker, as a divergent push's is);
  - once one has been behind for a lease, the writer's duties ask its `Status`. `NodeStatus.writer_term` is the highest term it knows, a vote's included, so one above the map's is a refused term N.
- **The election:** the writer holds an election at N + 1 (pre-vote, vote, a WRITER event from it to itself), and the stranded node takes the term-N + 1 map. Every voter has this writer's lease running, so a ballot from the holder of a voter's live writer lease, at the map's term, passes the pre-vote's margin check. That's the holder only: any other candidate still waits the margin out.
- **The guards:**
  - **Only a live writer:** it goes ahead only while it holds a writer lease from a renewal round that began after it saw the node behind. Had term N won, this writer's lease would have lapsed, and it does nothing.
  - **No storm:** at most one attempt per refused term per lease, retried while the node stays behind.

The seeded model loses a real vote now and then. In a settle phase at the end, every node holds the writer's map and has no vote above it. It also checks that no vote is recorded while another node holds a live writer lease.

#### A promote left pending whose owner came back (#2070, simp724's ruling)
**The problem** (found by the seeded model's partition half):
1. A failover records its promote PENDING and stamps the copy, then its writer dies before the map.
2. P's owner comes back and serves P again.
3. Nothing then finishes or clears the promote:
   - the writer waits on the serving owner;
   - validation refused ABANDONED unless a later promote's event was above it.

It stayed pending for good, and with D331's N1 it refused every range move of P.

**The fix:**
- **The writer abandons it.** Its failover check (`failover::check` returns `Abandon`) applies when P's owner renewed P with the writer since it took office and that grant still runs. Once the survey finds the owner serving P at its epoch, the writer sets the promote ABANDONED. It can't safely finish while the old owner holds a lease.
  - Validation accepts PENDING → ABANDONED when P stays on the event's `from` at its epoch.
  - A promote run that finds its own event abandoned since its first step stops, naming the orphan copy (for a manual promote racing the writer).
- **The floor binds every epoch change of P.** A promote's `to_epoch`, in any state, may have a copy stamped at it.
  - No map takes P to that epoch or below it, unless it's that promote finishing.
  - A relocation, a move and D331's hand-over take P to `promote::next_epoch`, `max(epoch, floor) + 1`. Stamps may skip epochs.
  - An abandoned event stays pinned, like a pending one, while P's epoch is at or below its `to_epoch`. It doesn't count toward the 16 finished events kept, so pruning never drops the floor.
- **Status:** while an abandoned promote pins the floor, P's `failover_blocked` names the copy it stamped: "an unfinished promote stamped node X at epoch E: drop that copy".
- **The orphan:** the copy an abandoned promote stamped stays an owner's file at that epoch. Re-added to P's replicas, its node refuses to open it until the operator drops it (`phdb cluster drop-partition`). On the next map that lists it, the node bootstraps a fresh copy from P's owner.

#### The seeded model's partition half (#2070, design §8 test 5)
**What it extends:** the writer half's model (5 nodes, drifting clocks, the real `Grants`).
- **What it adds:**
  - 2 partitions with replicas, each node's lease round asking for all its leases at once;
  - owner writes under the partition lease, and replicas following;
  - failover by the writer through the real `failover::check`, `failover::qualify` and `promote::run`, over the model's `Promoter`;
  - restarts that keep the vote and lose the grants;
  - writers that die after their stamp.
- **Every map** its writer sets passes the real catch-up validation.
- **It asserts:**
  - at most one holder of the writer lease and of each partition's lease (at any epoch), on true time;
  - §4's loss bound at each stamp: the copy holds every acknowledged write at or below the seqno the writer saw;
  - no write acknowledged by an old owner after its successor's lease began;
  - no epoch stamped twice;
  - no orphan copy ever holding a lease;
  - no map giving P an epoch a promote stamped, except that promote finishing;
  - each map that moves P raising its `failover_count` by one;
  - no failover by a writer that saw no renewal, except to finish a pending one.
- **A settle phase** ends with:
  - one serving owner per partition;
  - following replicas;
  - no promote left pending.

## D331 PR 2: range moves in the map, and the range gates (1.3.0, #1499)
**The map records each range move in flight, and every partition a move names gates the range's calls.** No data moves yet: the copy is PR 4, and the driver and CLI are PR 5. Additive on the wire.

**Proto** (numbers from the coordinator, `.coord/numbers.md`):
- `ClusterMap.moves = 14`, repeated `RangeMove`: `{ id, kind, table, start, end, from, to, phase, snapshot_seqno, final_seqno, handed_over_version, handed_over_term }`. `start` and `end` are `SplitKey`s; an absent start is the table's first key, and an absent end is the table's end.
- `MoveKind`: `RANGE = 1`, `PARTITION = 2` (a split), `NODE = 3` (D332's whole-partition relocation, refused until D332 validates it). `MERGE = 4` comes with PR 6.
- `MovePhase`: `COPYING = 1`, `CATCHING_UP = 2`, `HANDING_OVER = 3`, `HANDED_OVER = 4`, `CLEANING = 5`.
- `FenceReason.FENCE_REASON_RANGE_MOVING = 4`: a write to a range being handed over. It's reported per move (`MoveStatus.fenced`), never as the partition's `fence_reason`.
- `LocalPartition.moves = 27` (repeated `MoveStatus { id, table, phase, source, fenced, serving }`) and `.move_follower_lag_ms = 28` (0 until PR 4's follower).
- **Map feature `range_moves`:** a map gets its first move only once every node reports it.

**Validation** (`map::validate`, every map, forced ones included):
- a move names a placed table, not in a co-location group;
- **no index follows the table**: a text index's postings and a vector index's lists hold ids from both sides of any range (coordinator, 2026-11-18; #2066 lifts it);
- two listed, different partitions, and a non-empty range;
- before HANDED_OVER the range lies inside one range of its source, and from HANDED_OVER inside one of its target;
- **a partition is in at most one move**, as source or target;
- `final_seqno` is set only from HANDING_OVER on, and the hand-over pair only from HANDED_OVER on, never after the map itself.

**Changes** (`map::validate_change`, at the writer):
- A move appears at COPYING, keeps its table, range, partitions and kind, and goes forward one phase per map. It may be removed before HANDED_OVER (an abort) and from CLEANING (done), never at HANDED_OVER.
- **The HANDING_OVER → HANDED_OVER step is the one reshape a table placement takes:** the range's ends become split keys where they aren't, and the range goes to the target. The same map:
  - names itself as the hand-over (`handed_over_term`, `handed_over_version` = its own `(writer_term, map_version)`);
  - raises the source's epoch on the same node, keeping its `history_epoch`, so its replica copies and feed tokens go on. The new epoch is `max(epoch, promote floor) + 1` (#2070), never one a promote stamped a copy at.

**The range gate** (a partition's state beside its `WriteGate`, derived at every map install and at open):
- One load per call while no move names the partition. Otherwise a cold walk of the keys the call names (`ServiceOp::touches`).
- **The source, at HANDING_OVER:** a write touching the range answers `Fenced`, retry-safe (unlike the operator's fence). Reads go on.
- **The source, from HANDED_OVER:** any call touching the range answers `WrongPartition` at the node's map version, whoever sent it, and the sender pulls the newer map.
- **The target, until it serves the range:** any call touching the range answers `PartitionUnavailable`, retry-safe.
  - The writer sets CLEANING only once the never-both rule holds (PR 5).
  - Taking that map, the target first records a **serving row** (`serving/<move id>`: the range, the hand-over pair, and `t_from`, its visible seqno just before), then serves the range.
  - So nothing of the range lands on it at or below `t_from` except the move's feed-silent copy, and a replica copy of it serves the range once it has applied that row.
- **Transactions on the source:** a commit that writes, of a transaction whose snapshot is below the fence's seqno or the latest hand-over's, answers `Fenced` or `Conflict`, retry-safe, whatever it read. Serve doesn't see a transaction's read set. A read-only commit passes, since its snapshot is consistent on its own.

**The source's hand-over** (on the node holding it, at the HANDED_OVER map's install):
1. It ends its lease: a lapse, so D329 read holds under the old term are lost.
2. It records the range in its file: `__phdb_cluster`, family `moved`, row `moved/<move id>`, with the table, range, hand-over pair and its visible seqno. The row is a plain logged write, so its replica copies carry it.
3. It writes the new epoch into its identity row (until D331 only `Stamp` raised an epoch).
4. It asks for its lease at the new epoch at once.

A partition that opens gates its moved ranges from those rows before it serves.
- A moved-away range is served again only where a serving row with a newer hand-over pair covers it: a later move gave it back, partly or whole.
- Any other part a map places on the partition, such as a forced map with no move back, answers `PartitionUnavailable`, naming the move, because its rows there may have been cleaned.

A moved-away row outlives the move record. Each node prunes its own partitions' rows on its own timer (D331 PR 5, below), not the map's writer: a moved-away row at the latest of these bounds: every node holds a map at or after the hand-over, the transaction lifetime plus the request timeout has passed, and its feed retention has passed it. A serving row lives while it gates its target or clears an older moved-away row.

**Not yet:** the copy and the range follower (PR 4); the driver, the drain and `final_seqno`, the never-both decision, cleanup and the CLI (PR 5); refusing D329 prepares and read holds on a fenced range (with D329 PR 2a); the cluster feed's hold, clipping and backups (PR 3).

## D331 PR 3a: replica copies' range gates, and restoring across a move (1.3.0, #1499)
**Replica copies gate a moving range as their owners do, and a restore leaves each row in one partition.** No wire change.

**Replica copies (D328):**
- A copy has no `WriteGate`, so it gets its own range gate, held by its follower.
  - It's armed when the copy opens and at each map install, under the install lock.
  - It's checked on the copy's calls, fan-out parts and scans.
- A copy of a target serves the range once it has applied the target's serving row. A copy of a source refuses a moved range from the source's moved-away row.
- A copy whose file lacks a row it needs waits, keeping its previous span for a source, and its follower reads the rows again after each run it applies.
- While a move names a partition as its target, or as its source from HANDED_OVER on, the routing view lists no copies for it, so bounded reads go to the owner. A gated copy never counts as behind or unreachable.
  - The cost (cli692's note on the 3a review): for the move's length, CLEANING included, the partition's bounded reads of every table, not only the moved one, are its owner's. Moves are short, and narrowing it would need per-table copy lists in the routing view. PR 5's guide states it.

**Restore:**
- A cluster backup never spans a hand-over: `backup::moved` refuses a backup during which a placement or epoch changed.
- So a restore drops its map's moves. Each is rolled back or forward by its phase, since the map's placements already say who held the range. Its stamp marks each restored file.
- The file's open clips it to the map before it serves:
  - rows outside the partition's ranges are deleted, feed-silently;
  - a row a D329 share in doubt holds is left, counted and logged, and the marker stays, so the next open after the share is decided deletes it;
  - moved-away rows covering a range the map gives back are cut to the rest, and every one left drops its hand-over pair to (0, 0), so a later move back in the restored cluster counts as newer;
  - the timestamp floor rises to the newest timestamp kept (`raise_ts_floor`).
- A clip that stops runs again at the next open.
- A single-partition restore is refused while a move names the partition.

## D331 PR 3b: the cluster feed across a range move (1.3.0, #1499)
**A key's events stay in order across a hand-over, a subscription that misses the new partition is rerouted, and no token expires because of a move.** The design is cli692's (d), reviewed by simp724, cli692 and feed1248.

**Proto** (numbers from the coordinator, `.coord/numbers.md`):
- `FeedEvent.move_barrier = 8`, `MoveBarrier { move_id = 1; source = 2; final_seqno = 3; }`: internal to a cluster subscription, never sent to a client. 7 is D329's `FeedEvent.xid`.
- `ForwardSubscribeRequest.from_hand_over = 6` (bool): start the component at the partition's hand-over for the request's tables.
- A serve-level error, `FeedRerouted`: UNAVAILABLE/503, retry-safe, not a public `ErrorCode`. The stream ends right after a checkpoint, so its last token resumes it.

**The target's serving row** (PR 2's, extended) carries the move's source, its `final_seqno` from the map's record, and a D310 feed token at `t_from`. The token comes from a feed of the table opened before the gate opens the range.

**The barrier:**
- A cluster component of a move's target carries a barrier for each of its serving rows of the component's tables, whatever its start.
- A start at or before `t_from` carries the hand-over's token; one past it carries none, so the merge's position doesn't move.
- The barrier goes out just before the first event past `t_from`, quiet progress included.
- A running component also watches its gate's serving-row version (one load per event, after the event's read and before its send), so a hand-over taken while it runs adds its barrier.

**The merge's hold:**
- A part that passed a barrier isn't polled while the source's part is below `final_seqno`. Holds lift in barrier order.
- The merge has no part of the source: no hold. A source part still at its own now holds nothing either (feed1248's S1): a barrier exists only from the target's serving row, written after `final_seqno` was fixed, so the source's now is past it. The source's part can't get there: the subscription expires (`FeedExpired`), never reorders.

**Rerouting:**
- A merge whose node's map gives one of its tables a partition it has no live part for (a retired part doesn't count, feed1248's M2) ends with a checkpoint, then `FeedRerouted`. It's checked when the map's version changes, and only from the move's CLEANING: before it the target serves none of the range and has no hand-over position (cli692's M1 on the code). A resume that gains the target before then gets a retry-safe `PartitionUnavailable` from it.
- A resume whose token lacks a partition the map now places the tables on starts it at that partition's hand-over (`from_hand_over`). The partition resolves the position from its serving rows, or answers `FeedExpired`.
- A token partition the map still lists is asked for every subscription table, whatever the map places there, and its node decides (feed1248's M1): it reads the tables it serves and those it holds a moved-away row of, and leaves out the rest. With none left, `WrongPartition`.

**A source of a whole-table move:**
- It serves a component of the table while its file has the moved-away row: up to the move's `final_seqno`, then it ends with an internal `MovedAway`. A component already running when the move takes its last table there finds the same end through the gate's version, which moved-away rows and state changes bump too (feed1248's M3).
- The merge retires the part and leaves it out of later checkpoints.
- Without the row, it answers `WrongPartition`, and a resume of it expires.

**Pruning (PR 5, below):**
- A target's serving row goes only once its own feed floor has passed `t_from`, and once its node's map no longer has the move.
- A source's moved-away row goes only once its feed retention has passed `final_seqno`, plus PR 2's bounds.
- **"Without the row" no longer leans on retention** (simp724's P2 form). Each prune raises its table's watermark in the same logged write, so every copy carries it. A resume below the watermark that no live row covers is `FeedExpired` on any copy, including a promoted replica with longer retention than the owner's.

## D331 PR 4b: a range move's copy and catch-up (1.3.0, #1499)
**A range move's target copies its range from the source, then applies the source's history of it through the move's `final_seqno`.** The design was reviewed by cli692 (M1–M4), feed1248 (G1, G2), simp724 (the copy's idempotence, D34) and perf287 (the cost). PR 5's driver moves the phases. This PR runs what each phase needs.

**Proto** (numbers from the coordinator, `.coord/numbers.md`):
- `ForwardRequest.range_copy = 49`, `ForwardResponse.range_copy = 27`: `RangeCopyRequest { move_id, table, after, max_bytes }`, `RangeCopyResponse { cells, next, snapshot_seqno, token }`, `RangeCopyCell { family, kind, row, qualifier, timestamp, stored }`.
- `ForwardSubscribeRequest.range_start = 7`, `range_end = 8` (`SplitKey`, half-open, absent = open), `raw = 9`.
- `FeedEvent.raw_commit = 9`: `RawCommit { seqno, timestamp, changes }`, `RawChange { family, kind, row, qualifier, timestamp, stored }`. Kinds are FORMAT §2's logged numbers; `stored` is the value's stored form, tag byte first.
- `MoveStatus.copied_bytes = 7`, `copy_done = 8`, `source_applied_seqno = 9`, `retention_lapsed = 10`.
- Flags: `--move-rate-bytes` (64 MiB/s), `--move-retention-cap` (4 GiB), `--max-move-followers` (2).

**The source:**
- **The copy** (`range_copy`):
  - It's served only by the source's owner in its map, at the move's `from_epoch` (M3), for a range move naming it as `from`, at COPYING.
  - The first chunk takes the move's feed retention hold (`--move-retention-cap`) and its follower slot (`--max-move-followers`; past it, `Overloaded`, counted in `pigeonhole_cluster_move_copies_refused_total`). It records the feed token at its snapshot. Asked again, the move keeps both.
  - Each chunk is `Pigeonhole::copy_range` at a fresh snapshot: whole rows, at least 2 MiB or 128 KiB per family read. All of a node's copies share one token bucket at `--move-rate-bytes`.
  - The hold and slot go when the move leaves COPYING through HANDED_OVER or the map, when the source moves off this node or its epoch, or after 120 s without a chunk or a catch-up tick. A lapsed hold shows in `retention_lapsed`, and the move must be aborted.
- **The catch-up stream** (`ForwardSubscribe` with `raw`):
  - It's served only by the source's owner at `from_epoch`, for exactly a live move's bounds, from COPYING through HANDED_OVER, from a token, with no client options (G1). A range bound without `raw` is refused.
  - It reads its own feed of the table, feed-silent commits included and durable only. It never joins a hub's ring.
  - It sends each commit's in-range changes as a `RawCommit` (a commit straddling a bound sends its in-range part), and anything else as `Progress`: a commit with nothing in range, a catalog change, a range drop outside the range, a quiet table.
  - A range drop that removes any of the range ends it with an error (G2). Once the move is handed over and the stream has passed `final_seqno`, it ends with `MovedAway`. The map is read at most every 200 ms.

**The target's follower:** one per range move whose `to` the map gives this node, from COPYING through HANDED_OVER. It starts on a map install and when the server starts, and stops on a map that no longer gives it the move (M2).
- **Every commit** is a feed-silent `LoggedBatch`, by name, through the target's `WriteGate`, under its lease (M1).
- **The copy:**
  - Each chunk is written in its D34 split (`CopiedChunk::batches`), cut into commits of about 256 KiB. A chunk holding a merge commits whole (simp724's (b)), and one past 8 MiB stops the move, naming the table, family and row.
  - The chunk's progress goes in its last commit only. A crash between two of its commits copies it again at a fresh snapshot, which the split makes safe.
- **Progress rows** (`__phdb_cluster`, family `moved`, beside the moved-away and serving rows, which their readers take by prefix, M4):
  - `copy/<id>`: `next`, `first` (the copy's token), `n`, `bytes`, `done`;
  - `copy/<id>/<n>`: the chunk's `end` and `snap`;
  - `follow/<id>`: the catch-up's `token`, written with the changes it applied, or alone at most once a second.
- **The catch-up** starts from `follow/<id>`'s token, else the copy's first. B4: a change to row `k` applies only if its seqno is above the snapshot of `k`'s chunk. It's done once its position passes a handed-over move's `final_seqno`.
- **Stopping:**
  - A follower stops only between commits, and checks before each one.
  - A later follower of the same move waits for a stopped one to end.
  - At shutdown, every follower stops and is joined in the shutdown signal, before the listener closes.
  - A resume past the source's history (`FeedExpired`), a range drop of the range, or the merge cap stops a follower for good, reported in its log. The move must be aborted.
- **Status:** `MoveStatus.copied_bytes`, `copy_done` and `source_applied_seqno` on the target; `pigeonhole_cluster_move_follower_lag_ms{move}`.

**pigeonhole:** `RangeDrop::overlaps(table, start, end)`, doc-hidden behind `__unstable-replication` (G2).

**Covered by code only:** the source's lease check (`serving()` before and after a chunk's read, and on each tick of the catch-up stream). The rig gives a fresh node's partitions an hour's lease, so no test lets one lapse; an operator's fence doesn't reach it, since a fenced partition still serves reads, the copy's among them (cli692 on #2107).

**For PR 5:**
- **It records `from_epoch` on every range move** at COPYING, as D332's NODE moves do. The source's checks then hold: `from_epoch` exactly before HANDED_OVER, and above it from there, since the hand-over raises it (`map::source_epoch_holds`, cli692 on #2107). Until then, range moves carry 0 and the source's failover check is inert.
- It moves the phases (from CATCHING_UP to HANDED_OVER only once `source_applied_seqno` is past the fence's last seqno).
- It waits for a follower's stop before an abort's `drop_range`.
- It checks for a drop-pending row before a copy starts.
- It prunes the `copy/` and `follow/` rows.

## D332 PR 2: whole-partition moves recorded in the map (1.3.0, #1485)
**`phdb cluster move P --to N` keeps a record of itself in `ClusterMap.moves`,** so a move stopped by a crash, of the CLI or of the writer, is seen. `status` shows it, failover takes it into account, and a rerun finishes it.

**Proto:** `RangeMove.from_epoch = 13`, P's epoch when the move entered COPYING (coordinator-assigned; D331 may use it with the same meaning). `MOVE_KIND_NODE = 3` was declared by D331 PR 2.

**The record:** `{ id: node-<ms>, kind: NODE, from: P, to: <node>, from_epoch, phase }`, with no table or range.

| phase | NODE meaning | written |
|---|---|---|
| COPYING | the move started: P is fenced and closed on its node and copied to `to` | before the fence |
| HANDING_OVER | `to` stamped P and its set matched the closed one | after the match |
| HANDED_OVER | the commit point: the relocation map itself, P on `to` at `promote::next_epoch`, with `copies` and the hand-over pair | the map step |
| CLEANING | `to` serves P | after it serves |
| (gone) | done, after `--drop-source` if given | at the end |

**Validation:**
- **A NODE record (`validate_node_move`):**
  - no table or range;
  - a listed partition, and `to` a listed node;
  - never at CATCHING_UP (simp724's Q1);
  - `from_epoch` set, and no seqnos.
- **Where P must be:** before HANDED_OVER, still on its node at `from_epoch`; from it, on `to` past it. So a map that moves P any other way, a failover's promote among them, has to drop the record (simp724's M2). `promote::run` drops it in its map.
- **The steps:** COPYING goes straight to HANDING_OVER. HANDED_OVER's map must put P on `to` at `max(epoch, floor) + 1`, from its node at `from_epoch`, and name itself; it checks P's node and epoch, the relocation's own `copies` keep its history, and the rest of the map is held to the usual change rules (simp724's N2 on #2092).
- **One move per partition, whatever the kind.**

**Attempts (simp724's M1):** each run writes a fresh record, replacing an earlier attempt's not yet at its commit point, and copies, stamps and matches the old node's closed set again. A rerun past the commit point finishes the record it finds.

**`phdb cluster move P --abort`:**
- before HANDED_OVER, it removes the record and moves the target's copy aside (`drop-partition`). P stays on its node, closed and fenced: `unfence` serves it there.
- at or past HANDED_OVER, it's refused, naming the phase: run the move again to finish it.

**Failover:** at COPYING and HANDING_OVER, P is closed on its node, so the failover check reports it closed by the operator while that node answers. If the node is down, a promote goes ahead and drops the record. From HANDED_OVER the check blocks with "move <id> (relocating it to node X) is past its commit point: let it finish, or use a forced map".

**Every reader of `moves` that acts on a range skips NODE** (`map::node_move`):
- the range gates and the open's gates;
- the hand-over and its crash-finish;
- the feed's barriers and reroutes;
- reconcile's keep;
- routing's replica check: copies keep serving reads during a relocation;
- the restore's clip, which needs nothing for NODE because the backup map's placement decides it. A copy a cleared NODE move staged or stamped on its target is left there, outside the map; `drop-partition` on that node moves it aside (ai1249's should on #2092);
- `#2087`'s pinning.

`LocalPartition.moves` shows a NODE record with no table. `restore_partition` stays refused while one names P.

**Mixed versions:** a record needs the `range_moves` feature on every node, which is what keeps `moves` in a node's map. Without it, the move runs unrecorded and its report says so (`recorded`). Every node reporting `range_moves` runs 1.3.0, which validates NODE.

## D332 PR 3: the balancer's policy, loop, map fields and CLI (1.3.0, #1485)
**The map's writer runs a balancer, off by default.** It moves whole partitions between nodes to keep load and size near even. Splits and merges are computed but wait for D331 PR 5's and PR 6's drivers.

**Proto** (coordinator-assigned, numbers.md):
- `ClusterMap.balancer = 15` (`BalancerMode`: OFF, ON, PAUSED), `.balance = 16` (`BalanceBounds`: ratios, partition max and min bytes, max load, passes, dwell, max moves, bounce window, each 0 for its default), `.balancer_events = 17` (`BalancerEvent`, the last 32);
- `BalancerEventKind`: MOVE, SPLIT, MERGE, PIN, SKIP, ABORT;
- `Partition.pinned = 9`, `.moves_history = 10` (`MoveHistory`, the last 8);
- `TablePlacement.pinned_ranges = 7` (`SplitRange`, a half-open split-key range);
- `Node.weight = 3`;
- `StatusRequest.open_only = 1`, `LocalPartition.file_bytes = 32` and `NodeStatus.balancer = 14` (a string for people, not a format);
- the map feature `balancer`.

**The policy** (`balance.rs`) is a pure function, unit-tested:
- **The priority:** a split, then a whole move, then a merge.
- **When it acts:** after its condition holds `passes` passes in a row, with D214's hysteresis line and a dwell after each action. Moves are judged per unit of node weight, against the mean of the nodes that answered.
- **The bounds on a move:** it never puts the target over the bound, its copy must fit in the dwell, and it never lands on a replica's node.
- **Bouncing:** a partition moved `max_moves` times in the bounce window is auto-pinned. The auto-pin is its `pinned` with a PIN history entry, and it expires a window later. An operator's pin or unpin clears those entries, so an operator's pin never expires (simp724's S2).
- **Never a candidate:** a pinned partition, one in any move's record, or one with in-doubt shares. For splits and merges, also a table in a group or followed by an index.
- **Pinned ranges** (`TablePlacement.pinned_ranges`): a partition holding one never moves or merges, and never splits inside it. A split key lies strictly inside one of the partition's own ranges in the map, never at a hole a range move or drop left in its file (ai1249's M1 and M2 on #2103).
- **Merges** go only into a neighbour, a partition holding a range next to one of its own (ai1249's S2 on #2103).
- **Read holds and open transactions** aren't inputs (`Status` doesn't carry them). A move fences and closes the partition first, so a transaction or pinned snapshot open on it ends with the old copy, as for `phdb cluster move` (simp724's M2 on #2103).

**The loop** (`balancing.rs`): one of the writer's duties, once a pass (30 s), while the map's balancer is ON or PAUSED and this node holds the writer lease, at any term. Each pass runs on a task of its own, one at a time, so the writer's other duties (failover among them) never wait on its calls to other nodes (perf287 on #2103).
- **An earlier writer's `bal-` NODE move** before its commit point is aborted (simp724's M1): its record goes, the target's copy aside, the partition is unfenced on its node, and an ABORT event is recorded. From its commit point it's finished.
- **Waiting:** nothing starts while any move is in flight, or while PAUSED.
- **The survey and the decision:** an `open_only` survey (no closed file is read, and the file bytes come from the file system: perf287), then the decision.
- **The action:** a whole move runs `phdb cluster move`'s steps on a task of its own, with the writer's cluster token (#2094), its record `bal-<ms>`.
  - **Its map changes are set in process,** not through `SetMap`, which takes the admin scope only (audit120's M1 on #2103, the coordinator's ruling: no new scope).
  - **Each needs the writer lease, at any term,** so a writer cut off at term 0 can't advance its move (simp724's M1 on #2103).
  - **Its MOVE event and history** go in the map change that records the move, and its dwell starts once that has landed, so a move that can't start isn't recorded or counted (audit120's and simp724's S1).
- **A pass that does nothing changes nothing in the map** (simp724's M2, perf287's should-fix 1). Its reason is `NodeStatus.balancer`. The counters are in memory, new with each writer term.

**The CLI:** `phdb cluster balancer status|pause|resume|pin|unpin`.

**Metrics:** `pigeonhole_cluster_balancer_actions_total{kind}` and `pigeonhole_cluster_node_load_ratio{node}`, on the writer.

**Also:**
- the sampled read keys are per `--balance-window` (two reservoirs, swapped once a window has passed by the clock: perf287);
- the device ceiling keys each open by an id;
- the thread CPU clock warms at start;
- a move's record writes re-read the map on each retry.

**Not yet:** splits and merges (D331 PR 5, PR 6; until then a too-big or too-hot partition's state says its split waits for D331 PR 5, since no tablets are surveyed), `--move-rate-bytes` (D331 PR 4b; the copy-time check uses its 64 MiB/s default), and the guide (PR 4).


## D331 PR 5: pruning a range move's rows (1.3.0, #1499)
**Each node prunes its own partitions' moved-away and serving rows on a timer (every 60 s), and a pruned move leaves a per-table watermark.** No wire change. The rules are the design's and feed1248's (P1–P3), with simp724's watermark form for P2.

**When a row goes.** Each check below must hold.
- **A source's moved-away row:**
  - the map no longer has its move;
  - every node of the map answers with a map at or after the hand-over's version;
  - the transaction lifetime plus the request timeout have passed since the partition recorded it;
  - its feed retention has passed it, or, on a partition the map places nothing on (an emptied merge source), 24 h have passed since the partition recorded it (`range_prune::EMPTIED_GRACE`; the coordinator's ruling of 2026-11-23 on cli692's D331 PR 6 finding). Cluster partitions retain their feed by bytes, and an emptied one takes no writes, so its retention never passes.
- **A target's serving row:**
  - its node's map no longer has the move (P1);
  - no older moved-away row on the partition overlaps it;
  - its feed retention has passed its `t_from`.
- **"Retention has passed" is the resume rule's own test (P3):** a resume from the row's token expires. A moved-away row records the feed token at its hand-over, which is past `final_seqno`. A row without a token (the feed was off) has nothing retained for it.

**How a row goes.**
- The prune runs under the partition's write gate, so only an owner holding its lease prunes.
- It is one logged write: the row's delete, and its table's watermark raised to the row's `final_seqno` (moved-away) or `t_from` (serving), `pruned/moved/<table>` or `pruned/serving/<table>` in `__phdb_cluster`.
- The watermark only rises (feed1248's W2), and outlives the table (W1).

**What the watermark answers** (amended on #2130's review: simp724's and feed1248's musts):
- **A resume below the watermark** of a component's table is `FeedExpired`, on the source and on the target alike, whatever rows of the table are live: another move's row doesn't cover the pruned range. This holds on every copy, whatever its retention (P2).
- **A resume that gains a target through a move** (`from_hand_over`) starts at the earliest live serving row's hand-over. If the table has a served watermark there, an earlier move into the target was pruned, and that start would skip it. The target's seqnos can't be compared with the resume's position elsewhere, so it fails closed: `FeedExpired`. The expiry is permanent for that table on that partition, since the watermark never goes down. That includes one rare false case: the target served the table, moved all of it away, a token was taken, then a new move brought a range back. A resume from that token expires, though its start might have been rebuilt; it fails closed, never out of order.
- **A component from the oldest position starts no lower than its tables' watermarks** on that partition, moved and served (`feed::Spec::floor`). Without it, a promoted copy with longer retention would replay a range's history from before a pruned partial move, whose barrier is gone, out of per-key order.
- **A resume at or past the watermark on an emptied source** (feed1248's C1): under the 24 h grace, a token taken after the source's part read up to a move's last seqno, but before the part retired, outlives the row. Every table is then left out with nothing kept, and the component answers `MovedAway` at its open rather than `WrongPartition`, so the merge retires the part, as if it had read on to the move's end, instead of reopening it on the same partition.
- **A start from now** isn't checked: nothing before it is read.

**The source's table.** Once the last moved-away row of a table moved off whole goes, the schema reconcile drops the table there at the next map install.

**A forced map** placing a pruned range back on its old source serves it empty, not `Returned` (the coordinator's ruling on Q1). The guide says to check the move's status before forcing a range back.

## The cluster's adopted features (1.4.0, before D336 PR 2; the coordinator's ruling)
**`ClusterMap.adopted_features = 18`** (repeated string; coordinator-assigned): the cluster's feature high-water mark, in the shape of CockroachDB's finalized cluster version. It has a map feature of its own, `adopted_features`.

**Adopting:**
- On every map the writer sets (not a forced one), it first resets `adopted_features` to the current map's, before any gate runs (cli692's B1): an operator's map can neither drop nor add one, nor pass a gate by listing one. A first map starts empty, and a forced map gets exactly the forcing node's current set (B2).
- It then asks every node of the new map for `Status` in one round of fresh asks (never the 30 s cache: cli692).
- If every node answered, and every node reports `adopted_features` itself, it adds each feature of this build's `MAP_FEATURES` that every node reports. A peer with no answer within the last 5 s skips the round (simp724's S1), so a failover's map sets don't wait on the down owner.
- **The writer's duty** (cli692's Q1): with `ClusterMap.failover` on, after each lease round the writer checks the same way, and when something is adoptable, it sets its current map one version on, which adopts it. A cluster with no map change after its upgrade then has the features before its first failover. Without failover, nothing raises a map version in the background, so **a cluster without failover adopts features only when a map is set while every node answers** (any map the writer sets: `set-map`, a schema change, a move, a promote). Until then every gate asks every node, as before. The guide says so, with the remedy: set any map once every node is upgraded.
- A node that doesn't answer adopts nothing that round.
- Once this build's features are all adopted, there's no round at all. Adoption of the features that exist today is lazy: the first all-answering set records them.
- **Nothing removes one.**

**Using:**
- `every_node_keeps(map, X, …)` passes without asking when `X` is in `map.adopted_features`; otherwise it asks every node, as before.
- Every call site goes through it, so the rule applies to each: `install.rs`'s gates for `memory`, `replicas`, `indexes`, `range_moves`, `move_aborting`, `balancer` and `writer_terms`, on a change and on a first map. D336 PR 2 adds `tail_replay`.
- Request features that are checked per call (`nearest_qualifiers`, `memory_tool_fields`, `index_bulk_load`, `leases`) don't use `every_node_keeps` and are unchanged.

**Refusals:**
- A node whose build lacks a feature in `adopted_features` refuses the map with `FailedPrecondition`:
  - at start, from the map it stored itself (`start::own_map_adopted`), before it serves (cli692);
  - when it takes a map, whatever its source (`Node::install`).
- A map that adds a node to the map's nodes is refused unless that node reports every adopted feature, in one round of fresh asks, naming each node and what it lacks.
- The guide says rolling a node back below the adopted features is unsupported.
- A 1.3 build doesn't know the field: nothing is adopted while one runs, since adoption needs every node to report `adopted_features`.

## D336 PR 2: an old owner's tail recorded at a promote (1.4.0, #2148)
**A promote records where the old owner's history and the new one fork,** and whether the old owner's tail (its commits past that point) is kept for a replay. PR 3 replays it, and PR 4 runs that automatically.

**Proto** (coordinator-assigned):
- `FailoverEvent.fork_token = 14` (bytes), `.tail_state = 15` (`TailState`), `.from_history_epoch = 16`, `.from_epoch = 17`;
- `enum TailState { UNSPECIFIED = 0; NONE = 1; PENDING = 2; DONE = 3; DISCARDED = 4; }`;
- `LocalPartition.fork_token = 39`, in a stamp's reply only (never in `Status`);
- `LocalPartition.tail_kept = 40` (`TailKept { bytes = 1; last_durable_seqno = 2; }`), set from PR 3 on;
- the map feature `tail_replay`.

**The fork token** (D336 Amendment 4, with cli692's review): the copy's primary token from before its promote.
- **Before the promote:** the stamp reads it in its `following` branch and writes it to `<P>.phdb.promoting.fork`, hex-encoded and synced, before #2156's intent. The intent itself is unchanged, so a node rolled back to 1.3.1 still matches it.
- **With the identity:** the stamp writes it as `__phdb_cluster`'s row `fork/<to_epoch>` (family `id`, column `token`), in the same atomic batch as the identity at `to_epoch`. It then removes the intent and the fork file. `drop-partition` moves the fork file aside with the partition's files.
- **Every stamp of a promote answers it** in `LocalPartition.fork_token`: from the fork file before the identity commit, and from the row after it, the "run again once done" path included. Other stamps answer none.
- **A missing token is never an error.** That covers a 1.3 build's intent, a done file with no row, a fork file that isn't hex, or an unreadable one. The answer is empty, and the promote reports a warning.
- **The promote** stamps a copy an earlier run stamped again, which writes nothing and only answers the token, since that run's reply may have been lost. It records the token in the event its map finishes.

**`tail_state`:**
- **PENDING** when the old owner may hold commits the copy lacks: a writer failover, a promote with `--old-unreachable`, or a reachable owner whose durable seqno, as the copy last heard it, is past what the copy applied or unknown.
- **NONE** otherwise.
- With PENDING, the event also carries `fork_token`, `from_history_epoch` (P's) and `from_epoch` (the old owner's epoch).
- The event's fields stay unset (UNSPECIFIED, read as NONE) when the token is empty, or when the map can't take them: `tail_replay` isn't in `ClusterMap.adopted_features` and not every node answers with it now (the install's gate refuses, and the promote sets its map again without the fields). The promote goes on either way, with a warning that names the remedy (cli692's note 2 on #2237): once every node runs a build with it, set any map while they all answer. With failover on, the writer adopts it on its own. A promote never asks the nodes itself.
- `tail_state` is independent of `state`, and every reader of a promote keys on `state` alone.

**Retention and the cap:**
- An event whose tail is PENDING is pinned past the 16 finished events.
- At most 4 PENDING tails per partition (the owner's Q5, 2026-11-25, in `numbers.md`): past that, the oldest becomes DISCARDED and its token is cleared. The failover is never refused for the cap. A discarded tail's commits (writes the old owner acknowledged that no replica had) are given up for good. The event shows DISCARDED, and `/metrics` counts it: `pigeonhole_cluster_old_owner_tails{partition,state}` (`pending`, `discarded`), from the map, the same on every node.

**Guards (the owner's Q4), in `validate_change`:**
- No range or whole-partition move of P starts while a tail of it is PENDING. The balancer takes such a partition for no split, move or merge, as source or target, and names it in its pass's reason (`balance::decide`, `PartView.tail_pending`; ai1249 on #2239). `phdb cluster move-range` and `merge` answer Busy for it before anything moves (`range_move::plan` for a source, the merge's plan for its target).
- P keeps its node, history and ranges (simp724's P1 on #2239): its epoch changes only by a promote's own map (the event it finishes), and no range move naming P, as its source or its target, commits its hand-over. A relocate or a restore is refused, naming the tail. The refusal lasts until the tail is replayed or discarded (PR 3).
- **A recorded tail is the writer's** (cli692's S1 on #2239), in `validate_change`, so on every map path:
  - a PENDING tail's event can't be dropped, and its fork token and the old file's epochs can't change; its state only leaves PENDING, for DONE or DISCARDED, when its token may be cleared;
  - a tail out of PENDING never changes again (its event may go past the ring);
  - a new event carries no tail: only the map that finishes a pending promote records one.
- **The promote's fallback** without the fields matches the gate's whole refusal (`tail_replay_refusal()`): a map set's error reaches the promote as text, both paths making it a usage failure (cli692's Q2).

**Mixed versions:** a map using any of the event's new fields needs `tail_replay` on every node (`install.rs`, as for D332's fields).

**Not in PR 2:**
- The fork row's removal once the tail leaves PENDING (PR 3). A stale row is harmless: nothing reads a row of another epoch.
- The balancer's skip reason, and `Status`'s report of a discarded tail (PR 4, with the guide).
