//! SCRATCH, NOT FOR MERGE (D335 item 4 measurement): wall-clock stamps of a k1 write's
//! round, for one primary seqno in 256, to stderr as `TMR <tag> <lo> <hi> <ns>`.
//! `PHDB_SCRATCH_TIMERS=1` turns them on; `PHDB_SCRATCH_COPY_SHARDS=<n>` opens replica copies
//! on n shards (the 3b ceiling).

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// The sampling stride.
const EVERY: u64 = 256;

pub(crate) fn on() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var("PHDB_SCRATCH_TIMERS").is_ok_and(|v| v == "1"))
}

/// The copy's shard count override, if any.
pub(crate) fn copy_shards() -> Option<usize> {
    std::env::var("PHDB_SCRATCH_COPY_SHARDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|&n| n > 0)
}

pub(crate) fn now_ns() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos())
}

/// Whether [lo, hi] holds a sampled seqno.
fn sampled(lo: u64, hi: u64) -> bool {
    lo <= hi && lo.div_ceil(EVERY) * EVERY <= hi
}

/// Stamps [lo, hi] at `ns` if it holds a sampled seqno.
pub(crate) fn range_at(tag: &str, lo: u64, hi: u64, ns: u128) {
    if on() && sampled(lo, hi) {
        eprintln!("TMR {tag} {lo} {hi} {ns}");
    }
}

pub(crate) fn range(tag: &str, lo: u64, hi: u64) {
    if on() && sampled(lo, hi) {
        eprintln!("TMR {tag} {lo} {hi} {}", now_ns());
    }
}

/// Stamps a position `to` reached from the last one `last` held, (last, to].
pub(crate) fn through(tag: &str, last: &AtomicU64, to: u64) {
    if !on() {
        return;
    }
    let from = last.swap(to, Ordering::Relaxed);
    if to > from {
        range(tag, from + 1, to);
    }
}

/// `PHDB_SCRATCH_ACKRT=1`: the owner's `FollowAcked` ack readers run on one runtime of their
/// own (a current-thread runtime on its own thread, created by the first stream from a
/// request worker, so with a network worker's CPUs), not the request runtime. The ceiling
/// of taking the ack reader's scheduling off the shared workers.
pub(crate) fn ack_runtime() -> Option<tokio::runtime::Handle> {
    static RT: OnceLock<Option<tokio::runtime::Handle>> = OnceLock::new();
    RT.get_or_init(|| {
        if !std::env::var("PHDB_SCRATCH_ACKRT").is_ok_and(|v| v == "1") {
            return None;
        }
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("phdb-scratch-acks".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("scratch ack runtime");
                let _ = tx.send(rt.handle().clone());
                rt.block_on(std::future::pending::<()>());
            })
            .expect("scratch ack thread");
        let h = rx.recv().expect("scratch ack runtime handle");
        eprintln!("SCRATCH: FollowAcked ack readers on their own runtime");
        Some(h)
    })
    .clone()
}

/// `PHDB_SCRATCH_REPLPORT=<offset>`: the owner also serves on its listen port + offset, on a
/// multi-thread runtime of its own (`PHDB_SCRATCH_REPLTHREADS`, 2 by default), and a
/// cluster replica copy's follower dials that port. The ceiling of taking replication's
/// HTTP/2 connections (FollowAcked's send, its acks and the pump) off the shared runtime.
pub(crate) fn repl_offset() -> Option<u16> {
    static OFF: OnceLock<Option<u16>> = OnceLock::new();
    *OFF.get_or_init(|| {
        std::env::var("PHDB_SCRATCH_REPLPORT")
            .ok()
            .and_then(|v| v.parse().ok())
    })
}

pub(crate) fn repl_threads() -> usize {
    std::env::var("PHDB_SCRATCH_REPLTHREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2)
}

/// `address` (`host:port`) with the port moved by [`repl_offset`], if set.
pub(crate) fn repl_address(address: &str) -> String {
    match (repl_offset(), address.rsplit_once(':')) {
        (Some(off), Some((host, port))) => match port.parse::<u16>() {
            Ok(p) => format!("{host}:{}", p + off),
            Err(_) => address.to_owned(),
        },
        _ => address.to_owned(),
    }
}
