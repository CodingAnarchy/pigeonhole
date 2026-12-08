//! `phdb serve`'s flags, and the checks made before anything is opened: the bind rule (D313
//! §6) and the limits' defaults (§4).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

pub(crate) use super::sessions::Leases;

/// `--affinity`: whether the server's own threads are masked off the shards' cores.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum Affinity {
    /// Masked off the shards' cores (the default).
    On,
    /// No mask: the same threads, where the OS puts them.
    Off,
}

/// `--feed-hub-coalesce-ticks`' default (#1901): 1 on Linux, where a 1 ms tokio sleep lasts
/// about 2 ms; 0 on Windows and macOS, where an idle runtime's 1 ms sleep lasts the OS timer's
/// tick (about 14–16 ms on Windows, 3–10 ms and up to 30 ms on macOS), too much lag for a
/// server with few hubs (the owner's call, 2026-11-16).
const DEFAULT_HUB_COALESCE_TICKS: u32 = if cfg!(target_os = "linux") { 1 } else { 0 };

/// `--cluster-replica-ack-coalesce-us`'s default (D335 C1, the owner's ruling of
/// 2026-12-07 on cli692's c3c1 sweep): it ships on. The owner's contingency: if the 1.4.0
/// gate shows 100 failing the l256 p99 bar while 250 passes, it becomes 250. The code reads
/// only this; a change also updates the value the docs give: `docs/guide/serve.md` (the
/// read path's k ≥ 1 sentence and "The copy's hold"), D335's C1 amendment in
/// `docs/design/decisions/phase-3.md` and its index line, and the changelog fragment.
pub(crate) const REPLICA_ACK_COALESCE_US: u64 = 100;

/// `phdb serve`'s arguments.
#[derive(Debug, Clone, clap::Args)]
pub(crate) struct ServeArgs {
    /// The database file (`*.phdb`). Not with `--cluster`, whose directory holds the
    /// partitions' files.
    #[arg(required_unless_present = "cluster", conflicts_with = "cluster")]
    pub file: Option<PathBuf>,
    /// Create the database file if it does not exist.
    #[arg(long)]
    pub create: bool,
    /// The address to serve gRPC and HTTP/JSON on, together (ICR 0112's one port).
    #[arg(long, value_name = "ADDR:PORT", default_value = "127.0.0.1:7448")]
    pub listen: SocketAddr,
    /// The server's certificate chain, PEM. With `--tls-key`, every connection is TLS.
    #[arg(long, value_name = "PEM", requires = "tls_key")]
    pub tls_cert: Option<PathBuf>,
    /// The server's private key, PEM.
    #[arg(long, value_name = "PEM", requires = "tls_cert")]
    pub tls_key: Option<PathBuf>,
    /// The bearer tokens: one per line, `read|write|admin [ns=a,b] <token>` (or
    /// `sha256:<hex>` for the token's digest). Also from `PHDB_SERVE_TOKENS`, in the same
    /// format. Never a flag's value: tokens don't belong in process listings.
    #[arg(long, value_name = "FILE")]
    pub token_file: Option<PathBuf>,
    /// Serve a non-loopback address without TLS and tokens. Anyone who can reach the port
    /// can then read and write everything. For trusted private networks only.
    #[arg(long)]
    pub insecure_no_tls_no_auth: bool,
    /// The database's shard count (default: half the physical cores this process may run on,
    /// leaving the rest for the network side, on every open; a database with a change feed
    /// keeps the count the feed recorded). A count other than the feed's reshards it and ends
    /// the feed's history.
    #[arg(long, value_name = "N")]
    pub shards: Option<usize>,
    /// Threads dedicated to flush and compaction, pinned (default: a quarter of the physical
    /// cores, at least 1, at most one per shard). On a cluster node, `--shards` and this are
    /// the node's totals, split across its partitions (D317 ticket 8a): pinned compaction
    /// threads never exceed it, and partitions past it share the pinned ones' CPUs. A count
    /// given here is taken as given, even above the shard count (cli692's N3 on #1718).
    #[arg(long, value_name = "N")]
    pub compaction_threads: Option<usize>,
    /// The engine's memory, in bytes: its memtables, block cache and row cache (default: the
    /// library's for each database, 64 MiB of memtable per shard plus a 256 MiB block cache
    /// and a 64 MiB row cache). Taken by the memtables first, at most 64 MiB and at least
    /// 128 KiB per shard, then by the caches at 4:1. On a cluster node, the node's total,
    /// split equally across its partitions after any the map gives a `memory_bytes` of their
    /// own (D317 ticket 8a).
    #[arg(long, value_name = "BYTES")]
    pub engine_memory: Option<u64>,
    /// The largest request body, in bytes.
    #[arg(long, value_name = "BYTES", default_value_t = 16 << 20)]
    pub max_request_bytes: usize,
    /// The bytes of requests and replies held at once, across all requests: request bodies,
    /// unary read replies and scan pages (#1567). A request that can't get its share within
    /// its deadline is refused (`Overloaded`).
    #[arg(long, value_name = "BYTES", default_value_t = 256 << 20)]
    pub inflight_bytes: usize,
    /// Requests served at once; more are refused at once (`Overloaded`), not queued.
    #[arg(long, value_name = "N", default_value_t = 1024)]
    pub max_concurrent: usize,
    /// Open connections at once, HTTP/1.1 and HTTP/2 alike; one past this is refused: its
    /// requests are answered `Overloaded` (gRPC: `UNAVAILABLE`; HTTP: 503), then it's
    /// closed. Default: half the open-file limit (`ulimit -n`), at most 4096.
    #[arg(long, value_name = "N")]
    pub max_connections: Option<usize>,
    /// Scans streaming at once; more are refused at once (`Overloaded`). A scan's stream
    /// outlives its request's slot in `--max-concurrent`, so it has its own cap.
    #[arg(long, value_name = "N", default_value_t = 64)]
    pub max_scans: usize,
    /// Feed streams (`Feed.Subscribe`) at once; more are refused at once (`Overloaded`).
    #[arg(long, value_name = "N", default_value_t = 256)]
    pub max_streams: usize,
    /// Distinct table sets subscribed at once: each is one engine subscription, shared by
    /// every stream on it. A stream on another set past this is refused (`Overloaded`).
    #[arg(long, value_name = "N", default_value_t = 32)]
    pub max_feed_hubs: usize,
    /// Feed streams reading their own catch-up feed at once (one that started from a token
    /// or a snapshot, or fell behind the shared one); the rest wait their turn.
    #[arg(long, value_name = "N", default_value_t = 16)]
    pub max_catch_up: usize,
    /// On a cluster node: forwards one fanned-out read (`Nearest`, a traversal's hop) has
    /// running at once to other nodes (D317 §7). The peers' own limits protect them.
    #[arg(long, value_name = "N", default_value_t = 8)]
    pub fanout_forwards: usize,
    /// Bytes of recent commits the shared feeds keep for their streams, in all: each table
    /// set's share is this over the sets subscribed. Each commit counts its encoded event, which
    /// holds its resume token (about 45 + 16 × shards bytes), and about 110 bytes more.
    /// Outside `--inflight-bytes`.
    #[arg(long, value_name = "BYTES", default_value_t = 256 << 20)]
    pub feed_ring_bytes: usize,
    /// What the node's `Vectors.BulkLoad`s hold at most, in bytes, outside `--inflight-bytes`:
    /// a load's sample of max(50,000, lists) vectors while it clusters them, then up to 255
    /// unwritten vectors a list. A load whose worst case is more is refused before it starts;
    /// one that fits reserves its worst case for its life. Not counted: the rebalance after a
    /// load, which holds about 16 MiB at most (or four lists' vectors, if more), however the
    /// vectors fall.
    #[arg(long, value_name = "BYTES", default_value_t = 1 << 30)]
    pub bulk_load_bytes: usize,
    /// How long a request may wait for the server's limits, in milliseconds. A write the
    /// server has submitted always answers its real outcome, however long it takes.
    #[arg(long, value_name = "MS", default_value_t = 30_000)]
    pub request_timeout_ms: u64,
    /// How long the server waits for a client that takes or sends nothing, in milliseconds:
    /// a scan's next page, a feed stream's or memory watch's full buffer, an undelivered
    /// reply, a `Vectors.BulkLoad`'s next message, and a replica's stalled download. Past it
    /// the stream ends with `DeadlineExceeded` (a scan resumes from its last page's `next`, a
    /// feed from its last token), so a client that stops doesn't hold a slot and its memory
    /// forever.
    #[arg(long, value_name = "MS", default_value_t = 30_000)]
    pub stream_idle_ms: u64,
    /// How long a transaction may sit idle between calls, in milliseconds, before it expires
    /// (`TransactionExpired`, if no `Commit` arrived).
    #[arg(long, value_name = "MS", default_value_t = 30_000)]
    pub txn_idle_ms: u64,
    /// The longest a transaction lives, in milliseconds, however busy.
    #[arg(long, value_name = "MS", default_value_t = 300_000)]
    pub txn_lifetime_ms: u64,
    /// The most partitions a transaction begun with `spans_partitions` may touch besides
    /// its home (D329): a call that would open one more branch is refused
    /// (`FailedPrecondition`), and the transaction stays usable.
    #[arg(long, value_name = "N", default_value_t = 16)]
    pub txn_max_branches: usize,
    /// The most shares of transactions across partitions a partition may hold in doubt
    /// (prepared, their decision not yet known there; D329): past it, new prepares are
    /// refused until some are decided. 0: no count limit (`--txn-max-in-doubt-wal-bytes`
    /// still bounds them).
    #[arg(long, value_name = "N", default_value_t = 0)]
    pub txn_max_in_doubt: usize,
    /// The most WAL bytes a partition's in-doubt shares may keep (D329): past it, new
    /// prepares are refused. Each change-feed subscriber can hold up to this much more.
    #[arg(long, value_name = "BYTES", default_value_t = 16 << 20)]
    pub txn_max_in_doubt_wal_bytes: u64,
    /// How long a share held in doubt waits before its node asks the transaction's home what
    /// was decided (D329's resolver), e.g. `30s`. Default: the request timeout, so a healthy
    /// commit never meets it.
    #[arg(long, value_name = "DURATION", value_parser = parse_duration)]
    pub txn_resolve_delay: Option<Duration>,
    /// How long a transaction's decision record is kept, from the time of the decision
    /// (D329): `Transactions.Outcome` answers it for this long, e.g. `24h`. A commit's record
    /// also stays until every partition has acknowledged it. At least `--txn-lifetime-ms` +
    /// the request timeout + 1 minute.
    #[arg(long, value_name = "DURATION", value_parser = parse_duration, default_value = "24h")]
    pub txn_outcome_retention: Duration,
    /// How long a pinned snapshot may sit idle, in milliseconds: each read at it renews it.
    #[arg(long, value_name = "MS", default_value_t = 60_000)]
    pub snapshot_idle_ms: u64,
    /// The longest a pinned snapshot lives, in milliseconds. A held snapshot holds back
    /// compaction's version GC and blob GC.
    #[arg(long, value_name = "MS", default_value_t = 600_000)]
    pub snapshot_lifetime_ms: u64,
    /// Sessions (open transactions, pinned snapshots and remote MCP sessions) held at once.
    /// A committed transaction's record counts against the node's own bound instead
    /// (131,072 records), so this doesn't cap a commit rate.
    #[arg(long, value_name = "N", default_value_t = 1024)]
    pub max_sessions: usize,
    /// Sessions one token may hold at once.
    #[arg(long, value_name = "N", default_value_t = 64)]
    pub max_sessions_per_token: usize,
    /// Threads for the network side (default: the CPUs the shards don't use, less the feed
    /// threads, at least 2). With `--blocking-threads`'s default, the two together can be
    /// twice those CPUs: the blocking threads compete only while blocking calls run. With
    /// the shards' SMT siblings in the network threads' mask, a node whose feed side keeps up
    /// gains from raising it to count them too (the serving guide, #1745).
    #[arg(long, value_name = "N")]
    pub io_threads: Option<usize>,
    /// Threads for blocking calls (default: the CPUs the shards don't use, at least 2).
    #[arg(long, value_name = "N")]
    pub blocking_threads: Option<usize>,
    /// Threads that deliver the change feed to its streams, a runtime of their own so feed
    /// delivery never holds a request's worker (default: a quarter of the CPUs the shards
    /// don't use, at least 1, taken from `--io-threads`' default).
    #[arg(long, value_name = "N")]
    pub feed_threads: Option<usize>,
    /// Threads that read the engine's change feed into the shared subscriptions (hubs), a
    /// runtime of their own so a hub never waits behind its streams' delivery (default: a
    /// quarter of `--feed-threads`, at least 1). More let many busy subscriptions keep up,
    /// at a cost to the writes' latency on the same CPUs (#1719). A hub with a single stream
    /// runs on the feed threads beside it instead (#1689).
    #[arg(long, value_name = "N")]
    pub feed_hub_threads: Option<usize>,
    /// After reading a small batch (a few commits), a subscription's hub waits this many
    /// timer ticks (1 ms each) before reading its change feed again, so the commits arriving
    /// meanwhile are read together: fewer wakes per commit for a few milliseconds more lag
    /// under steady writes. A commit after a quiet gap is never held back. 0 never waits, for
    /// the lowest lag (#1901).
    ///
    /// The default is 1 on Linux and 0 elsewhere. On Linux, 1 cut CPU per delivered event
    /// about 40% on the reference machine, with feed lag p99 about 3.5 ms at 20K puts/s and
    /// 2.2–2.8 ms at 2K.
    ///
    /// A 1-tick wait really lasts, at p50 (p99), with the hub threads otherwise idle: Linux
    /// 2.1 ms (2.1 ms), Windows 13.6 ms (16 ms), macOS 3–10 ms (up to 30 ms). With other busy
    /// hubs on the hub threads it lasts about 2 ms on all three. So a server with few hubs
    /// would pay about 14–16 ms of lag per wait on Windows, and 3–10 ms (up to 30 ms) on
    /// macOS; one with many busy hubs can opt in with 1.
    #[arg(long, value_name = "TICKS", default_value_t = DEFAULT_HUB_COALESCE_TICKS)]
    pub feed_hub_coalesce_ticks: u32,
    /// As `--feed-hub-coalesce-ticks`, for each subscriber's stream after it delivered a small
    /// batch. 0 (the default) never waits (#1901).
    #[arg(long, value_name = "TICKS", default_value_t = 0)]
    pub feed_client_coalesce_ticks: u32,
    /// Whether the server's threads get a CPU mask off the shards' CPUs (Linux, where the
    /// engine pinned its shards): the network workers on the free cores and the shards' SMT
    /// siblings, the feed, hub, blocking and background threads on the free cores only.
    /// `off` keeps the same thread counts but leaves the threads where the OS puts them: for
    /// a host shared with other work, where the server shouldn't claim the CPUs (D313's R1,
    /// ICR 0131).
    #[arg(long, value_enum, value_name = "on|off", default_value_t = Affinity::On)]
    pub affinity: Affinity,
    /// The bytes one HTTP/2 stream may queue for its client beyond the client's window
    /// (default: hyper's 400 KiB; at least 16 KiB, one frame). Smaller bounds a feed
    /// stream's queued delivery.
    #[arg(long, value_name = "BYTES", value_parser = clap::value_parser!(u64).range(16_384..))]
    pub http2_send_buffer: Option<u64>,
    /// How long a shard thread polls its queue before it sleeps, in microseconds, or
    /// `adaptive` for the library's default (D198). The server's default is 0, no poll: a
    /// network round trip dwarfs the wakeup a poll saves, and on a busy server the poll was
    /// about a quarter to half of the CPU per put (D198 amendment 4, #1644).
    #[arg(long, value_name = "US|adaptive", default_value = "0")]
    pub shard_spin: ShardSpin,
    /// How long in-flight requests may take to finish at shutdown, in milliseconds.
    #[arg(long, value_name = "MS", default_value_t = 10_000)]
    pub shutdown_grace_ms: u64,
    /// The memory store to serve as `Memory` (D313 ticket 8a), with `phdb mcp`'s flags.
    #[command(flatten)]
    pub memory: crate::args::MemoryArgs,
    /// The longest one embedding call to `--embed-url` may take, in milliseconds: shorter
    /// than `phdb mcp`'s 30 s, since a server's blocking threads wait on it.
    #[arg(
        long,
        value_name = "MS",
        default_value_t = 10_000,
        requires = "embed_url"
    )]
    pub embed_timeout_ms: u64,
    /// Memory calls at once (default: half the blocking threads, at least 1).
    #[arg(long, value_name = "N", requires = "memory")]
    pub memory_calls: Option<usize>,
    /// Pack the text indexes in the background (ICR 0143): searches of common words read
    /// several times less. Off by default: a packed index can't be opened by a 1.2 build,
    /// so turn it on only once you won't roll back to 1.2. On a cluster, a node packs the
    /// partitions it serves.
    #[arg(long)]
    pub text_pack: bool,
    /// Where `Admin.Backup` writes, and (in `.phdb-serve-downloads`, the server's own, mode
    /// 0700) where `Admin.BackupDownload` keeps its copies for resumes. It must exist.
    /// Without it the server takes no backups. Put it on a disk with room for a copy or two
    /// of the database, not tmpfs.
    #[arg(long, value_name = "DIR")]
    pub backup_dir: Option<PathBuf>,
    /// Backups running at once (`Backup` and fresh downloads), each on a thread of its own;
    /// more are refused (`Overloaded`).
    #[arg(long, value_name = "N", default_value_t = 1)]
    pub max_backups: usize,
    /// A cluster node's partition uploads at once (`Admin.PartitionUpload`, a restore's or a
    /// relocation's files, D317); more are refused (`Overloaded`).
    #[arg(long, value_name = "N", default_value_t = 1)]
    pub max_uploads: usize,
    /// A cluster node's copy bandwidth for range moves, in bytes a second (D331): every
    /// move copying from one of its partitions shares it. The catch-up that follows a copy
    /// isn't counted. 64 MiB/s until the reference machine's run sizes it. At least 1: a
    /// node reporting 0 reads as an older build (perf2's N2 on #2137).
    #[arg(
        long,
        value_name = "BYTES",
        default_value_t = 64 << 20,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub move_rate_bytes: u64,
    /// The most change-feed history a range move's source keeps for its catch-up, in bytes
    /// (D331): past it the hold lapses, and the move must be aborted rather than catch up
    /// from history that's gone. 4 GiB until the reference machine's run sizes it.
    #[arg(long, value_name = "BYTES", default_value_t = 4 << 30)]
    pub move_retention_cap: u64,
    /// Range moves a cluster node copies from its partitions at once (D331); a further
    /// move's copy is refused (`Overloaded`) until one ends.
    #[arg(long, value_name = "N", default_value_t = 2)]
    pub max_move_followers: usize,
    /// Turn the change feed on, keeping up to this many bytes of history: `Feed.Subscribe`
    /// and replicas (`Replication.Follow`) read it. Without it, a database whose feed is on
    /// keeps it (the open inherits it). A replica that falls further behind than this
    /// bootstraps again. On a cluster node, the node's total, split across its partitions by
    /// their shards (#1786).
    #[arg(long, value_name = "BYTES")]
    pub change_feed: Option<u64>,
    /// Don't size each shard's write-ahead log at start-up. By default `serve` gives every
    /// shard's log the slots it holds when busy before it accepts connections (about 320 MiB
    /// a shard at the defaults, plus the change feed's retention), written and synced at the
    /// open, so the logs never grow while commits wait on them (#1621, ICR 0130). With this
    /// flag they grow on demand instead: less disk and a faster start, but a slower commit
    /// tail while they grow.
    #[arg(long)]
    pub no_wal_preallocate: bool,
    /// Serve this database as a replica of the primary server at this URL (`http://` or
    /// `https://`): it bootstraps from the primary's backup, then follows its durable
    /// commits, and refuses writes until `Admin.Promote`. Reads see a consistent prefix of
    /// the primary's commits. The primary needs `--backup-dir` and a change feed of every
    /// table.
    #[arg(long, value_name = "URL")]
    pub replica_of: Option<String>,
    /// The bearer token the replica sends the primary (admin scope there), alone in the file.
    /// Also from `PHDB_REPLICA_TOKEN`. Never a flag's value.
    #[arg(long, value_name = "FILE", requires = "replica_of")]
    pub replica_token_file: Option<PathBuf>,
    /// A replica's run: the primary's commits it applies in one commit of its own, at most
    /// (or 8 MiB). A caught-up replica applies what arrived at once, whatever the count.
    #[arg(long, value_name = "N", default_value_t = super::replica::RUN_EVENTS, requires = "replica_of")]
    pub replica_run: usize,
    /// Serve as a node of a partitioned cluster (D317, ICR 0117): DIR holds the node's
    /// partition map (`cluster-map.json`) and its partitions' files (`<partition>.phdb`). One
    /// server per DIR. The node serves the partitions the map gives it, routes every other
    /// call to the node that holds its partition, and keeps and distributes the map
    /// (`phdb cluster`).
    #[arg(long, value_name = "DIR", requires = "node_id")]
    pub cluster: Option<PathBuf>,
    /// This node's id in the cluster's map (`[a-z0-9_-]`, up to 64).
    #[arg(long, value_name = "ID", requires = "cluster", conflicts_with = "file")]
    pub node_id: Option<String>,
    /// The bearer token this node presents to the other nodes (`cluster` scope there), alone
    /// in the file. Also from `PHDB_CLUSTER_TOKEN`. Never a flag's value.
    #[arg(
        long,
        value_name = "FILE",
        requires = "cluster",
        conflicts_with = "file"
    )]
    pub cluster_token_file: Option<PathBuf>,
    /// A PEM file of the CA certificates this node trusts for its peers' TLS, beside the
    /// system's roots.
    #[arg(
        long,
        value_name = "PEM",
        requires = "cluster",
        conflicts_with = "file"
    )]
    pub cluster_ca: Option<PathBuf>,
    /// How long `SetMap` waits for each other node to take the map, in milliseconds. A node
    /// that doesn't pulls it later.
    #[arg(
        long,
        value_name = "MS",
        default_value_t = 2_000,
        requires = "cluster",
        conflicts_with = "file"
    )]
    pub cluster_push_timeout_ms: u64,
    /// How long a partition's lease runs, in milliseconds (D326). A partition serves on its
    /// node only while a majority of the map's nodes grant it one; a node cut off from the
    /// majority stops serving within it. At least 3 times `--cluster-push-timeout-ms`.
    #[arg(
        long,
        value_name = "MS",
        default_value_t = 10_000,
        requires = "cluster",
        conflicts_with = "file"
    )]
    pub cluster_lease_ms: u64,
    /// The failover margin, in milliseconds (D330), while the map has failover on (`phdb
    /// cluster set-map`): how long a partition's owner goes without its lease before the
    /// map's writer promotes a replica in its place, and how long the writer goes without
    /// its own before another node is elected. 0: twice `--cluster-lease-ms`.
    #[arg(
        long,
        value_name = "MS",
        default_value_t = 0,
        requires = "cluster",
        conflicts_with = "file"
    )]
    pub cluster_failover_after_ms: u64,
    /// The most a replica may lag the owner's last renewal and still be failed over to, in
    /// milliseconds (D330): an automatic failover refuses a staler one. 0: no limit, only
    /// the freshness rule (a heartbeat).
    #[arg(
        long,
        value_name = "MS",
        default_value_t = 0,
        requires = "cluster",
        conflicts_with = "file"
    )]
    pub cluster_failover_max_lag_ms: u64,
    /// How long a write on a partition whose map sets `replica_acks` waits for that many
    /// replicas to acknowledge it, in milliseconds (D335): one still waiting answers
    /// `OutcomeUnknown` (it's committed on the owner, and may become covered later). How
    /// long a client is kept waiting, not a safety bound: a write whose lease ends first
    /// answers at once.
    #[arg(
        long,
        value_name = "MS",
        default_value_t = 5000,
        value_parser = clap::value_parser!(u64).range(1..),
        requires = "cluster",
        conflicts_with = "file"
    )]
    pub cluster_replica_ack_timeout_ms: u64,
    /// At `replica_acks` 1 or more, how long a replica copy may hold a small run for more of
    /// its owner's writes before it applies and acknowledges them, in microseconds (D335 C1).
    /// It holds only while writes arrive less than this apart and its last run was small, so
    /// a copy whose writes come further apart applies each at once. Fewer, larger applies
    /// cost the copy's node less CPU per write; each held write waits up to this much longer
    /// for its acknowledgement. 0 never holds; at most 2000, the hold at `replica_acks` 0, so it
    /// can't hold an acknowledgement toward `--cluster-replica-ack-timeout-ms`.
    #[arg(
        long,
        value_name = "US",
        default_value_t = REPLICA_ACK_COALESCE_US,
        value_parser = clap::value_parser!(u64).range(0..=2000),
        requires = "cluster",
        conflicts_with = "file"
    )]
    pub cluster_replica_ack_coalesce_us: u64,
    /// A second listener for replication (D335): the `FollowAcked` streams of replica copies
    /// following this node's partitions, on connections served by a runtime of their own, so
    /// replication's acknowledgements never queue behind client calls. Followers dial it once
    /// the map's `replication_address` for this node names it; `--listen` serves
    /// replication too, for followers that don't (an older build, or a map without it).
    /// Same TLS and tokens as `--listen`.
    #[arg(
        long,
        value_name = "ADDR",
        requires = "cluster",
        conflicts_with = "file"
    )]
    pub cluster_replication_listen: Option<SocketAddr>,
    /// The `host:port` peers dial to reach `--cluster-replication-listen`: what this node
    /// reports, and what the map's `replication_address` for it must say. Without it, the
    /// listen address itself, which then can't be unspecified (`0.0.0.0` or `[::]`).
    #[arg(
        long,
        value_name = "HOST:PORT",
        requires = "cluster_replication_listen"
    )]
    pub cluster_replication_address: Option<String>,
    /// The replication listener's runtime threads (D335), placed as the network threads are.
    #[arg(
        long,
        value_name = "N",
        default_value_t = 2,
        value_parser = clap::value_parser!(u16).range(1..=64),
        requires = "cluster_replication_listen"
    )]
    pub cluster_replication_threads: u16,
    /// The window a partition's load is averaged over (an exponential average, each 30 s
    /// reading weighing `1 − e^(−30/window)`), and the node's device ceiling taken across,
    /// in seconds, 30 to 86400 (D332): what the cluster balancer compares. Measured on every
    /// cluster node; read only by a balancer.
    #[arg(
        long,
        value_name = "SECS",
        default_value_t = 300,
        value_parser = clap::value_parser!(u64)
            .range(30..=crate::serve::cluster::load::MAX_WINDOW_SECS),
        requires = "cluster",
        conflicts_with = "file"
    )]
    pub balance_window: u64,
    /// A remote MCP (`/mcp`) tool result's size, about, in bytes of JSON: a longer one is
    /// cut and returns a cursor, as with `phdb mcp --max-result-bytes`.
    #[arg(long, value_name = "BYTES", default_value_t = 32 << 10)]
    pub mcp_max_result_bytes: usize,
    /// The longest value a `/mcp` read returns whole by default, as with `phdb mcp
    /// --max-value-bytes`.
    #[arg(long, value_name = "BYTES", default_value_t = 4 << 10)]
    pub mcp_max_value_bytes: usize,
    /// How long a `/mcp` session may sit idle between requests, in milliseconds, before it
    /// ends (the client then gets 404 and starts a new session).
    #[arg(long, value_name = "MS", default_value_t = 30 * 60 * 1000)]
    pub mcp_session_idle_ms: u64,
    /// The longest a `/mcp` session lives, in milliseconds, however busy.
    #[arg(long, value_name = "MS", default_value_t = 24 * 60 * 60 * 1000)]
    pub mcp_session_lifetime_ms: u64,
    /// Requests one `/mcp` session may have running at once. One past it waits briefly,
    /// then gets a retryable error.
    #[arg(long, value_name = "N", default_value_t = 8)]
    pub mcp_session_requests: usize,
    /// `/mcp` messages the server runs at once, across every session. One past it waits for
    /// a place until the request times out. Each runs on a blocking thread outside
    /// `--blocking-threads`, whose permits its tools' calls take (ICR 0139's PR 3 section):
    /// the server keeps this many blocking threads more.
    #[arg(long, value_name = "N", default_value_t = 8)]
    pub mcp_blocking: usize,
    /// The bytes one `/mcp` session may keep for its cursors (a cut traversal's result).
    /// A larger result isn't kept: its cursor runs the traversal again.
    #[arg(long, value_name = "BYTES", default_value_t = 8 << 20)]
    pub mcp_session_cache_bytes: usize,
}

impl ServeArgs {
    /// The database file: present unless `--cluster` (clap requires one of the two).
    pub(crate) fn db_file(&self) -> &std::path::Path {
        self.file
            .as_deref()
            .expect("clap requires FILE unless --cluster is given")
    }
}

/// What the flags leave the server to do.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    pub max_request_bytes: usize,
    pub inflight_bytes: usize,
    pub max_concurrent: usize,
    /// Open connections at once (`--max-connections`, #1604).
    pub max_connections: usize,
    pub max_scans: usize,
    pub max_streams: usize,
    pub max_feed_hubs: usize,
    pub max_catch_up: usize,
    /// A fanned-out read's forwards at once (`--fanout-forwards`, D317 ticket 4b).
    pub fanout_forwards: usize,
    pub feed_ring_bytes: usize,
    /// `--bulk-load-bytes` (the audit's F7).
    pub bulk_load_bytes: usize,
    /// How long a quiet feed stream waits before a progress event (ICR 0112: about 10 s).
    pub feed_quiet: Duration,
    /// `--feed-hub-coalesce-ticks` and `--feed-client-coalesce-ticks` (#1901).
    pub feed_coalesce: super::feed::Coalesce,
    /// A feed client's buffer: events and their encoded bytes (not flags; tests shrink them).
    pub feed_client_events: usize,
    pub feed_client_bytes: usize,
    pub request_timeout: Duration,
    /// `--txn-max-branches` (D329).
    pub txn_max_branches: usize,
    /// `--txn-resolve-delay` (D329): the request timeout when unset.
    pub txn_resolve_delay: Duration,
    /// `--txn-outcome-retention` (D329).
    pub txn_outcome_retention: Duration,
    pub stream_idle: Duration,
    /// A test's hold seam (#1753): a fanned-out scan's entry waits after each partition's
    /// page until the partition's next page has taken its share.
    #[cfg(test)]
    pub hold_after_part_page: bool,
    pub leases: Leases,
    /// The remote MCP tools' result limits and a session's cursor cache.
    pub mcp: crate::mcp::Limits,
    /// Requests one `/mcp` session may have running at once.
    pub mcp_session_requests: usize,
    /// `/mcp` messages running at once, across sessions (`--mcp-blocking`).
    pub mcp_blocking: usize,
}

impl ServeArgs {
    pub(crate) fn limits(&self) -> Limits {
        Limits {
            max_request_bytes: self.max_request_bytes,
            inflight_bytes: self.inflight_bytes.max(self.max_request_bytes),
            max_concurrent: self.max_concurrent.max(1),
            max_connections: self
                .max_connections
                .unwrap_or_else(|| {
                    super::listener::default_max_connections(super::listener::open_file_limit())
                })
                .max(1),
            max_scans: self.max_scans.max(1),
            max_streams: self.max_streams.max(1),
            max_feed_hubs: self.max_feed_hubs.max(1),
            max_catch_up: self.max_catch_up.max(1),
            fanout_forwards: self.fanout_forwards.max(1),
            feed_ring_bytes: self.feed_ring_bytes.max(1 << 16),
            bulk_load_bytes: self.bulk_load_bytes,
            feed_quiet: Duration::from_secs(10),
            feed_coalesce: super::feed::Coalesce {
                hub: Duration::from_millis(u64::from(self.feed_hub_coalesce_ticks)),
                client: Duration::from_millis(u64::from(self.feed_client_coalesce_ticks)),
            },
            feed_client_events: super::feed::CLIENT_EVENTS,
            feed_client_bytes: super::feed::CLIENT_BYTES,
            request_timeout: Duration::from_millis(self.request_timeout_ms),
            txn_max_branches: self.txn_max_branches.max(1),
            txn_resolve_delay: self
                .txn_resolve_delay
                .unwrap_or(Duration::from_millis(self.request_timeout_ms)),
            txn_outcome_retention: self.txn_outcome_retention,
            stream_idle: Duration::from_millis(self.stream_idle_ms.max(1)),
            #[cfg(test)]
            hold_after_part_page: false,
            leases: Leases {
                txn_idle: Duration::from_millis(self.txn_idle_ms.max(1)),
                txn_lifetime: Duration::from_millis(self.txn_lifetime_ms.max(1)),
                snapshot_idle: Duration::from_millis(self.snapshot_idle_ms.max(1)),
                snapshot_lifetime: Duration::from_millis(self.snapshot_lifetime_ms.max(1)),
                max_sessions: self.max_sessions.max(1),
                max_per_token: self.max_sessions_per_token.max(1),
                mcp_idle: Duration::from_millis(self.mcp_session_idle_ms.max(1)),
                mcp_lifetime: Duration::from_millis(self.mcp_session_lifetime_ms.max(1)),
            },
            mcp: crate::mcp::Limits {
                result_bytes: self.mcp_max_result_bytes,
                value_bytes: self.mcp_max_value_bytes,
                feed_bytes: None,
                cache_bytes: self.mcp_session_cache_bytes,
            },
            mcp_session_requests: self.mcp_session_requests.max(1),
            mcp_blocking: self.mcp_blocking.max(1),
        }
    }
}

/// D313 §6's bind rule: an address other hosts can reach needs TLS and tokens, unless the
/// operator explicitly opts out. Loopback needs neither (local development, sidecars).
pub(crate) fn check_bind(
    listen: SocketAddr,
    tls: bool,
    tokens: bool,
    insecure: bool,
) -> Result<(), String> {
    if listen.ip().is_loopback() || insecure || (tls && tokens) {
        return Ok(());
    }
    let missing = match (tls, tokens) {
        (false, false) => {
            "TLS (--tls-cert, --tls-key) and tokens (--token-file or PHDB_SERVE_TOKENS)"
        }
        (false, true) => "TLS (--tls-cert, --tls-key)",
        _ => "tokens (--token-file or PHDB_SERVE_TOKENS)",
    };
    Err(format!(
        "refusing to serve {listen}, which other hosts can reach, without {missing}; \
         --insecure-no-tls-no-auth overrides this"
    ))
}

/// `--shard-spin`'s largest window: 10 ms.
const MAX_SHARD_SPIN_US: u64 = 10_000;

/// `--shard-spin`: the shard threads' poll before they sleep (D198 amendment 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShardSpin {
    /// The library's default for the CPU profile (D198: adaptive under `Embedded`).
    Adaptive,
    /// A fixed window, in microseconds; 0 doesn't poll.
    Micros(u64),
}

impl std::str::FromStr for ShardSpin {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        if s == "adaptive" {
            return Ok(Self::Adaptive);
        }
        let us: u64 = s
            .parse()
            .map_err(|_| format!("{s:?}: microseconds, or `adaptive`"))?;
        // A poll past this is a typo, not a setting: it would hold a CPU per shard through
        // every gap of up to that long (cli692's N1 on #1680).
        if us > MAX_SHARD_SPIN_US {
            return Err(format!(
                "{us} µs: at most {MAX_SHARD_SPIN_US} µs (the library's own cap is 1 ms)"
            ));
        }
        Ok(Self::Micros(us))
    }
}

impl ShardSpin {
    /// Applies it to the engine's options.
    pub(crate) fn apply(self, options: pigeonhole::Options) -> pigeonhole::Options {
        match self {
            Self::Adaptive => options,
            Self::Micros(us) => options.shard_spin(Duration::from_micros(us)),
        }
    }
}

/// A duration flag's value: a number and a unit, `ms`, `s`, `m`, `h` or `d` (`500ms`, `30s`,
/// `24h`).
fn parse_duration(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    let split = s
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(|| format!("{s:?} needs a unit: ms, s, m, h or d (as in 30s)"))?;
    let (n, unit) = s.split_at(split);
    let n: u64 = n
        .parse()
        .map_err(|_| format!("{s:?} doesn't start with a whole number"))?;
    let ms = match unit {
        "ms" => n,
        "s" => n.saturating_mul(1_000),
        "m" => n.saturating_mul(60_000),
        "h" => n.saturating_mul(3_600_000),
        "d" => n.saturating_mul(86_400_000),
        _ => return Err(format!("{s:?}: the unit is one of ms, s, m, h or d")),
    };
    Ok(Duration::from_millis(ms))
}

#[cfg(test)]
mod tests {
    use clap::Parser as _;

    use super::{ShardSpin, check_bind};

    #[test]
    fn a_reachable_address_needs_tls_and_tokens() {
        let public = "0.0.0.0:7448".parse().unwrap();
        let local = "127.0.0.1:7448".parse().unwrap();
        assert!(check_bind(local, false, false, false).is_ok());
        assert!(check_bind(public, true, true, false).is_ok());
        assert!(
            check_bind(public, false, false, true).is_ok(),
            "the explicit opt-out"
        );
        let e = check_bind(public, true, false, false).unwrap_err();
        assert!(e.contains("tokens") && !e.contains("TLS ("), "{e}");
        let e = check_bind(public, false, true, false).unwrap_err();
        assert!(
            e.contains("TLS") && e.contains("--insecure-no-tls-no-auth"),
            "{e}"
        );
        assert!(check_bind("[::1]:7448".parse().unwrap(), false, false, false).is_ok());
    }

    /// A cluster flag beside a database file is an error, not ignored. `requires = "cluster"`
    /// alone lets it pass there, since clap drops a requirement that conflicts with a given
    /// argument (the file conflicts with `--cluster`).
    #[test]
    fn a_cluster_flag_needs_cluster() {
        let parse = |argv: &[&str]| crate::args::Cli::try_parse_from(argv);
        let cluster = ["phdb", "serve", "--cluster", "d", "--node-id", "a"];
        assert!(parse(&cluster).is_ok());
        assert!(parse(&["phdb", "serve", "db.phdb"]).is_ok());
        for flag in [
            ["--node-id", "a"],
            ["--cluster-token-file", "t"],
            ["--cluster-ca", "ca.pem"],
            ["--cluster-push-timeout-ms", "7"],
            ["--cluster-lease-ms", "21"],
            ["--cluster-failover-after-ms", "40"],
            ["--cluster-failover-max-lag-ms", "500"],
            ["--cluster-replica-ack-timeout-ms", "2000"],
            ["--balance-window", "60"],
        ] {
            if flag[0] != "--node-id" {
                assert!(
                    parse(&[&cluster[..], &flag[..]].concat()).is_ok(),
                    "{flag:?}"
                );
            }
            let e = parse(&["phdb", "serve", "db.phdb", flag[0], flag[1]]).unwrap_err();
            assert!(e.to_string().contains(flag[0]), "{e}");
            assert!(
                parse(&["phdb", "serve", flag[0], flag[1]]).is_err(),
                "{flag:?}"
            );
        }
    }

    /// #1901: the hub waits a tick by default on Linux only, and the flag sets it anywhere.
    #[test]
    fn the_hub_coalesce_default_is_one_tick_on_linux_only() {
        let ticks = |argv: &[&str]| match crate::args::Cli::try_parse_from(argv).unwrap().command {
            crate::args::Command::Serve(args) => (
                args.feed_hub_coalesce_ticks,
                args.feed_client_coalesce_ticks,
            ),
            _ => unreachable!(),
        };
        let hub = if cfg!(target_os = "linux") { 1 } else { 0 };
        assert_eq!(ticks(&["phdb", "serve", "db.phdb"]), (hub, 0));
        let set = ["phdb", "serve", "db.phdb", "--feed-hub-coalesce-ticks", "1"];
        assert_eq!(ticks(&set), (1, 0));
        let off = ["phdb", "serve", "db.phdb", "--feed-hub-coalesce-ticks", "0"];
        assert_eq!(ticks(&off), (0, 0));
    }

    #[test]
    fn shard_spin_takes_microseconds_or_adaptive() {
        assert_eq!("0".parse::<ShardSpin>(), Ok(ShardSpin::Micros(0)));
        assert_eq!("200".parse::<ShardSpin>(), Ok(ShardSpin::Micros(200)));
        assert_eq!("adaptive".parse::<ShardSpin>(), Ok(ShardSpin::Adaptive));
        assert!("1ms".parse::<ShardSpin>().is_err());
        assert!("-1".parse::<ShardSpin>().is_err());
        assert_eq!("10000".parse::<ShardSpin>(), Ok(ShardSpin::Micros(10_000)));
        assert!("1000000".parse::<ShardSpin>().is_err());
    }
}
