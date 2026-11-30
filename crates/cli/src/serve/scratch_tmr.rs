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

/// The apply mode: `PHDB_SCRATCH_APPLY=base` (spawn_blocking on the request runtime, main
/// before #2319), `bip` (block_in_place on the request runtime), anything else or unset: the
/// loop's own thread (#2319).
pub(crate) fn apply_mode() -> &'static str {
    static MODE: OnceLock<String> = OnceLock::new();
    MODE.get_or_init(|| std::env::var("PHDB_SCRATCH_APPLY").unwrap_or_default())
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
