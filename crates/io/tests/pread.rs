//! `PreadVfs`-only behavior: cross-process locks, the default shared-memory location,
//! process liveness and the worker pool. Real syscalls, so not run under Miri.
#![cfg(not(miri))]

mod common;

use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use common::{TempDir, unique};
use pigeonhole_io::pread::PreadVfs;
use pigeonhole_io::{ErrorKind, IoBuf, LockMode, OpenOptions, SharedOpen, Vfs};

const CHILD_ENV: &str = "PIGEONHOLE_IO_LOCK_PROBE";

/// Exit codes of the probe child.
const PROBE_OK: i32 = 0;
const PROBE_LOCKED: i32 = 10;

/// Runs in a child process (see `probe` and `hold`): opens the file and tries one lock.
/// A probe reports by exit code; a holder (`hs`/`hx`) prints a marker line and keeps the
/// lock until its stdin closes. Without the environment variable it is an empty test.
#[test]
fn lock_probe_child() {
    let Ok(spec) = std::env::var(CHILD_ENV) else {
        return;
    };
    let mut parts = spec.splitn(3, '|');
    let (mode, byte, path) = (
        parts.next().unwrap(),
        parts.next().unwrap().parse::<u64>().unwrap(),
        parts.next().unwrap(),
    );
    let (holding, mode) = mode.strip_prefix('h').map_or((false, mode), |m| (true, m));
    let mode = if mode == "x" {
        LockMode::Exclusive
    } else {
        LockMode::Shared
    };
    let vfs = PreadVfs::new(1);
    let mut opts = OpenOptions::read();
    opts.write = true;
    let file = vfs.open(Path::new(path), opts).unwrap();
    if holding {
        use std::io::{Read, Write};
        let marker = match file.lock(byte, mode) {
            Ok(()) => HELD,
            Err(_) => REFUSED,
        };
        println!("{marker}");
        std::io::stdout().flush().unwrap();
        let _ = std::io::stdin().read_to_end(&mut Vec::new());
        std::process::exit(PROBE_OK);
    }
    let code = match file.lock(byte, mode) {
        Ok(()) => PROBE_OK,
        Err(e) if e.kind == ErrorKind::Locked => PROBE_LOCKED,
        Err(e) => {
            eprintln!("probe failed: {e}");
            20
        }
    };
    std::process::exit(code);
}

/// Whether another process can take `mode` on `byte` of `path` right now.
fn probe(path: &Path, byte: u64, mode: LockMode) -> bool {
    let m = if mode == LockMode::Exclusive {
        "x"
    } else {
        "s"
    };
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "lock_probe_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_ENV, format!("{m}|{byte}|{}", path.display()))
        .status()
        .unwrap();
    match status.code() {
        Some(PROBE_OK) => true,
        Some(PROBE_LOCKED) => false,
        other => panic!("lock probe child failed: {other:?}"),
    }
}

const HELD: &str = "PIGEONHOLE-LOCK-HELD";
const REFUSED: &str = "PIGEONHOLE-LOCK-REFUSED";

/// Another process holding a lock until dropped.
struct Holder(std::process::Child);

/// Starts a child process that takes `mode` on `byte` of `path` and keeps it.
fn hold(path: &Path, byte: u64, mode: LockMode) -> Holder {
    use std::io::BufRead;
    use std::process::Stdio;
    let m = if mode == LockMode::Exclusive {
        "hx"
    } else {
        "hs"
    };
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "lock_probe_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_ENV, format!("{m}|{byte}|{}", path.display()))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    // Waited on by `Holder::drop` on every path, including the panics below.
    let mut holder = Holder(child);
    // The test harness prints its own lines (without newlines) around ours: scan for the marker.
    let mut out = std::io::BufReader::new(holder.0.stdout.take().unwrap());
    let mut line = String::new();
    loop {
        line.clear();
        assert!(out.read_line(&mut line).unwrap() > 0, "holder exited early");
        if line.contains(REFUSED) {
            panic!("holder could not take its lock");
        }
        if line.contains(HELD) {
            return holder;
        }
    }
}

impl Drop for Holder {
    fn drop(&mut self) {
        drop(self.0.stdin.take()); // EOF: the holder releases and exits
        self.0.wait().unwrap();
    }
}

fn setup(tag: &str) -> (TempDir, Arc<PreadVfs>, std::path::PathBuf) {
    let dir = TempDir::new(tag);
    let path = dir.0.join("data.phdb");
    let vfs = PreadVfs::new(2);
    drop(vfs.open(&path, OpenOptions::read_write_create()).unwrap());
    (dir, vfs, path)
}

#[test]
fn locks_exclude_other_processes() {
    let (_dir, vfs, path) = setup("xproc");
    let f = vfs.open(&path, OpenOptions::read_write_create()).unwrap();
    assert!(probe(&path, 8192, LockMode::Exclusive));

    f.lock(8192, LockMode::Exclusive).unwrap();
    assert!(
        !probe(&path, 8192, LockMode::Exclusive),
        "second exclusive fails"
    );
    assert!(!probe(&path, 8192, LockMode::Shared));
    assert!(
        probe(&path, 8193, LockMode::Exclusive),
        "other bytes are free"
    );

    f.lock(8192, LockMode::Shared).unwrap(); // downgrade
    assert!(
        probe(&path, 8192, LockMode::Shared),
        "shared + shared is fine"
    );
    assert!(!probe(&path, 8192, LockMode::Exclusive));

    f.unlock(8192).unwrap();
    assert!(probe(&path, 8192, LockMode::Exclusive));
}

/// The macOS/BSD hazard: closing any descriptor of a file drops every `fcntl` lock the
/// process holds on it. The registry must keep the other handle's lock alive.
#[test]
fn closing_one_handle_keeps_another_handles_lock() {
    let (_dir, vfs, path) = setup("close");
    let holder = vfs.open(&path, OpenOptions::read_write_create()).unwrap();
    holder.lock(8192, LockMode::Exclusive).unwrap();

    let bystander = vfs.open(&path, OpenOptions::read()).unwrap();
    bystander.lock(8194, LockMode::Shared).unwrap();
    drop(bystander);
    assert!(
        !probe(&path, 8192, LockMode::Exclusive),
        "closing an unrelated handle dropped the lock"
    );
    assert!(
        probe(&path, 8194, LockMode::Exclusive),
        "the closed handle's lock is gone"
    );

    // Shared holders: the byte stays locked until the last one goes.
    let s1 = vfs.open(&path, OpenOptions::read()).unwrap();
    let s2 = vfs.open(&path, OpenOptions::read()).unwrap();
    s1.lock(8193, LockMode::Shared).unwrap();
    s2.lock(8193, LockMode::Shared).unwrap();
    drop(s1);
    assert!(!probe(&path, 8193, LockMode::Exclusive));
    drop(s2);
    assert!(probe(&path, 8193, LockMode::Exclusive));

    drop(holder);
    assert!(probe(&path, 8192, LockMode::Exclusive));
}

#[test]
fn upgrade_fails_while_another_process_shares() {
    let (_dir, vfs, path) = setup("upgrade");
    let f = vfs.open(&path, OpenOptions::read_write_create()).unwrap();
    f.lock(8193, LockMode::Shared).unwrap();
    let other = hold(&path, 8193, LockMode::Shared);
    assert_eq!(
        f.lock(8193, LockMode::Exclusive).unwrap_err().kind,
        ErrorKind::Locked,
        "upgrade must fail while another process shares the byte"
    );
    drop(other);
    // The failed upgrade kept our shared lock (on Windows: re-taken after the attempt).
    assert!(
        !probe(&path, 8193, LockMode::Exclusive),
        "the failed upgrade lost the shared lock"
    );
    assert!(probe(&path, 8193, LockMode::Shared));

    // With the other holder gone the upgrade succeeds, then downgrades again.
    f.lock(8193, LockMode::Exclusive).unwrap();
    assert!(!probe(&path, 8193, LockMode::Shared));
    f.lock(8193, LockMode::Shared).unwrap();
    assert!(probe(&path, 8193, LockMode::Shared));

    // An exclusive holder elsewhere blocks even a shared lock here.
    f.unlock(8193).unwrap();
    let writer = hold(&path, 8193, LockMode::Exclusive);
    assert_eq!(
        f.lock(8193, LockMode::Shared).unwrap_err().kind,
        ErrorKind::Locked
    );
    drop(writer);
    f.lock(8193, LockMode::Exclusive).unwrap();
}

#[test]
fn default_shared_memory_location() {
    let vfs = PreadVfs::new(1);
    let name = unique("m");
    let region = vfs
        .open_shared(&name, None, 1 << 16, SharedOpen::CreateNew)
        .unwrap();
    assert_eq!(region.base_ptr().as_ptr() as usize % 4096, 0);
    assert_eq!(
        vfs.open_shared(&name, None, 1 << 16, SharedOpen::CreateNew)
            .unwrap_err()
            .kind,
        ErrorKind::AlreadyExists
    );
    let attached = vfs
        .open_shared(&name, None, 1 << 16, SharedOpen::Attach)
        .unwrap();
    region.atomic_u64(4096).store(9, Ordering::Release);
    assert_eq!(attached.atomic_u64(4096).load(Ordering::Acquire), 9);
    vfs.remove_shared(&name, None).unwrap();
    assert_eq!(attached.atomic_u64(4096).load(Ordering::Acquire), 9);
    drop((region, attached));
    // Windows drops the name with the last handle; elsewhere `remove_shared` did.
    assert_eq!(
        vfs.open_shared(&name, None, 1 << 16, SharedOpen::Attach)
            .unwrap_err()
            .kind,
        ErrorKind::NotFound
    );
}

#[test]
fn attach_to_missing_default_region_fails() {
    let vfs = PreadVfs::new(1);
    let err = vfs
        .open_shared(&unique("n"), None, 4096, SharedOpen::Attach)
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::NotFound, "{err}");
}

#[test]
fn the_current_process_is_this_one() {
    let vfs = PreadVfs::new(1);
    let me = vfs.current_process();
    assert_eq!(me.pid, std::process::id());
    assert_eq!(
        me,
        vfs.current_process(),
        "the same pid and start time each time"
    );
}

#[test]
fn pool_serves_many_threads() {
    let (_dir, vfs, path) = setup("pool");
    let f = vfs.open(&path, OpenOptions::read_write_create()).unwrap();
    f.set_len(64 * 4096).unwrap();
    std::thread::scope(|s| {
        for t in 0..8u64 {
            let f = &f;
            s.spawn(move || {
                for i in 0..8u64 {
                    let block = t * 8 + i;
                    let mut buf = IoBuf::zeroed(4096);
                    buf.fill(block as u8);
                    f.submit_write(buf, block * 4096).wait().unwrap();
                }
            });
        }
    });
    f.submit_sync_data().wait().unwrap();
    for block in 0..64u64 {
        let buf = f
            .submit_read(IoBuf::zeroed(4096), block * 4096)
            .wait()
            .unwrap();
        assert!(buf.iter().all(|&b| b == block as u8), "block {block}");
    }
}

#[test]
fn default_thread_count_and_unfinished_completions() {
    let (_dir, vfs, path) = setup("drop");
    let vfs2 = PreadVfs::new(0);
    let f = vfs2.open(&path, OpenOptions::read_write_create()).unwrap();
    // Dropping completions, the file and the vfs while I/O is queued must be safe.
    for i in 0..16u64 {
        drop(f.submit_write(IoBuf::zeroed(4096), i * 4096));
    }
    drop(f);
    drop(vfs2);
    drop(vfs);
}

#[test]
fn network_filesystem_detection_reports_temp_as_local() {
    let (_dir, vfs, path) = setup("local");
    assert!(
        vfs.open(&path, OpenOptions::read())
            .unwrap()
            .is_local()
            .unwrap()
    );
}

#[test]
fn sys_topology() {
    let cpus = pigeonhole_io::sys::available_cpus();
    assert!(cpus >= 1);
    let handle = std::thread::spawn(|| pigeonhole_io::sys::pin_current_thread(0));
    match handle.join().unwrap() {
        Ok(()) => {}
        Err(e) => assert!(
            matches!(e.kind, ErrorKind::Unsupported | ErrorKind::Other),
            "{e}"
        ),
    }
    let _ = pigeonhole_io::sys::numa_node_of(0);
    assert!(pigeonhole_io::sys::pin_current_thread(usize::MAX).is_err());
}

#[test]
fn the_default_shard_count_is_one_per_physical_core() {
    let cpus = pigeonhole_io::sys::available_cpus();
    let cores = pigeonhole_io::sys::physical_cores();
    // Every platform CI runs on reports its cores (D220).
    if cfg!(any(target_os = "linux", target_os = "macos", windows)) {
        assert!(cores.is_some(), "no physical core count");
    }
    let shards = pigeonhole_io::sys::default_shards();
    assert!(
        (1..=cpus).contains(&shards),
        "{shards} shards on {cpus} CPUs"
    );
    if let Some(cores) = cores {
        assert_eq!(shards, cores.clamp(1, cpus));
    }
    // The first `shards` pinned threads get CPUs of their own, and each one pins.
    let spread: Vec<usize> = (0..shards).map(pigeonhole_io::sys::spread_cpu).collect();
    let mut distinct = spread.clone();
    distinct.sort_unstable();
    distinct.dedup();
    assert_eq!(distinct.len(), shards, "{spread:?}");
    for cpu in spread {
        match std::thread::spawn(move || pigeonhole_io::sys::pin_current_thread(cpu))
            .join()
            .unwrap()
        {
            Ok(()) => {}
            Err(e) => assert_eq!(e.kind, ErrorKind::Unsupported, "cpu {cpu}: {e}"),
        }
    }
}

/// `Vfs::rename` replaces a file that is still open and locked, as a replica's re-bootstrap
/// renames its new copy over the served file while the old engine's handle holds the writer
/// byte (#1436, simp724's A2 on #1583). The held handle keeps reading the old file; a new
/// open reads the new one. On Windows this relies on every handle sharing deletes, which
/// the crate's handles do through `std`'s defaults: CI's Windows job runs this.
#[test]
fn rename_replaces_a_file_held_open_and_locked() {
    let (dir, vfs, path) = setup("rename-held");
    let held = vfs.open(&path, OpenOptions::read_write_create()).unwrap();
    held.write_at(b"old!", 0).unwrap();
    held.lock(8192, LockMode::Exclusive).unwrap();
    let side = dir.0.join("data.phdb.bootstrap");
    let new = vfs.open(&side, OpenOptions::read_write_create()).unwrap();
    new.write_at(b"new!", 0).unwrap();
    drop(new);

    vfs.rename(&side, &path).unwrap();
    vfs.sync_dir(&dir.0).unwrap();

    assert!(!vfs.exists(&side).unwrap(), "the side file is gone");
    let mut buf = [0u8; 4];
    held.read_at(&mut buf, 0).unwrap();
    assert_eq!(
        &buf, b"old!",
        "the held handle still reads the file it opened"
    );
    let reopened = vfs.open(&path, OpenOptions::read()).unwrap();
    reopened.read_at(&mut buf, 0).unwrap();
    assert_eq!(&buf, b"new!", "the path now names the new file");
}

/// D334 (ICR 0145): starting writeback is a hint that never fails a writer and never changes
/// what reads back. Linux asks the kernel to write the range back; elsewhere it does
/// nothing. An empty range, a range past the written bytes and a written range all succeed,
/// and the bytes read back as written, before and after the sync.
#[test]
fn start_writeback_is_a_harmless_hint() {
    let dir = TempDir::new("start-writeback");
    let vfs = PreadVfs::new(1);
    let file = vfs
        .open(&dir.0.join(unique("wb")), OpenOptions::read_write_create())
        .unwrap();
    let data = vec![0x5au8; 3 << 20];
    file.write_at(&data, 4096).unwrap();
    file.start_writeback(4096, 1 << 20).unwrap();
    file.start_writeback(4096 + (1 << 20), 2 << 20).unwrap();
    file.start_writeback(0, 0).unwrap();
    file.start_writeback(64 << 20, 1 << 20).unwrap();
    let mut back = vec![0u8; data.len()];
    file.read_at(&mut back, 4096).unwrap();
    assert_eq!(back, data);
    file.sync_data().unwrap();
    file.read_at(&mut back, 4096).unwrap();
    assert_eq!(back, data);
}

/// D333 (ICR 0144): on Linux and macOS a punch gives the filesystem its blocks back (the
/// file's allocated size falls) while its length is kept.
#[cfg(any(target_os = "linux", target_vendor = "apple"))]
#[test]
fn a_punched_range_gives_its_blocks_back() {
    use std::os::unix::fs::MetadataExt;
    const MIB: u64 = 1 << 20;
    let dir = TempDir::new("punch");
    let path = dir.0.join(unique("punch"));
    let vfs = PreadVfs::new(1);
    let file = vfs.open(&path, OpenOptions::read_write_create()).unwrap();
    file.write_at(&vec![3u8; (8 * MIB) as usize], 0).unwrap();
    file.sync_all().unwrap();
    let before = std::fs::metadata(&path).unwrap().blocks() * 512;
    // The filesystems tests run on (APFS, ext4, xfs, tmpfs) all punch.
    file.punch_hole(2 * MIB, 4 * MIB).unwrap();
    file.sync_all().unwrap();
    let meta = std::fs::metadata(&path).unwrap();
    assert_eq!(meta.len(), 8 * MIB);
    let after = meta.blocks() * 512;
    // A FUSE filesystem (a container's fuse-overlayfs) reports its own block counts; the
    // punch still happens there (the parity suite reads the zeros back).
    if file.locality().unwrap() != pigeonhole_io::Locality::Fuse {
        assert!(after + 3 * MIB <= before, "allocated {before} -> {after}");
    }
}

/// #2284: an empty allocate grows the file to its offset without reserving the space, so a
/// caller can extend a file sparsely with a call that never shrinks it. On macOS a non-empty
/// allocate reserves its range (`F_PREALLOCATE`), which on APFS costs as much as writing it.
#[cfg(any(target_os = "linux", target_vendor = "apple"))]
#[test]
fn an_empty_allocate_extends_the_file_without_reserving_it() {
    use std::os::unix::fs::MetadataExt;
    const MIB: u64 = 1 << 20;
    let dir = TempDir::new("empty-allocate");
    let path = dir.0.join(unique("sparse"));
    let vfs = PreadVfs::new(1);
    let file = vfs.open(&path, OpenOptions::read_write_create()).unwrap();
    file.write_at(&[7u8; 4096], 0).unwrap();
    file.allocate(64 * MIB, 0).unwrap();
    file.sync_all().unwrap();
    let meta = std::fs::metadata(&path).unwrap();
    assert_eq!(meta.len(), 64 * MIB);
    // A FUSE filesystem reports its own block counts.
    if file.locality().unwrap() != pigeonhole_io::Locality::Fuse {
        let held = meta.blocks() * 512;
        assert!(held <= MIB, "an empty allocate reserved {held} bytes");
    }
    file.allocate(MIB, 0).unwrap();
    assert_eq!(file.len().unwrap(), 64 * MIB, "and never shrinks");
}

/// #2279 on a real file (audit120): two threads grow one handle at once. One grows it by
/// `BIG` (the shorter growth), the other by `SMALL` past that and writes a marker at its new
/// end. Where `allocate` reads the length and then sets it (macOS after `F_PREALLOCATE`,
/// Windows, Linux without `fallocate`), the small growth can finish inside the big one's
/// reservation, and the big one then sets the length back under the marker. Each round, the
/// length and the marker must survive. Linux with `fallocate` never shrinks, so there it only
/// checks the contract.
#[test]
fn concurrent_allocates_on_one_handle_never_shrink_the_file() {
    const BIG: u64 = 1 << 20;
    const SMALL: u64 = 4 << 10;
    const ROUNDS: u64 = 5_000;
    // The file starts over every `CYCLE` rounds, so it stays under 8 MiB.
    const CYCLE: u64 = 7;
    let (_dir, vfs, path) = setup("allocate-race");
    let f = vfs.open(&path, OpenOptions::read_write_create()).unwrap();
    let start = std::sync::Barrier::new(2);
    let done = std::sync::Barrier::new(2);
    let mut failures = Vec::new();
    std::thread::scope(|s| {
        let (f, start, done) = (&f, &start, &done);
        s.spawn(move || {
            for k in 0..ROUNDS {
                start.wait();
                f.allocate((k % CYCLE) * (BIG + SMALL), BIG).unwrap();
                done.wait();
            }
        });
        for k in 0..ROUNDS {
            let end = (k % CYCLE + 1) * (BIG + SMALL);
            if k % CYCLE == 0 {
                // The other thread waits at `start`.
                f.set_len(0).unwrap();
            }
            start.wait();
            f.allocate(end - SMALL, SMALL).unwrap();
            f.write_at(&k.to_le_bytes(), end - 8).unwrap();
            done.wait();
            // Recorded, not asserted here: a panic on this thread would leave the other
            // waiting on the barrier, and the test would hang instead of failing.
            let len = f.len().unwrap();
            let mut marker = [0u8; 8];
            if len >= end {
                f.read_at(&mut marker, end - 8).unwrap();
            }
            if len < end || u64::from_le_bytes(marker) != k {
                failures.push((k, len, u64::from_le_bytes(marker)));
            }
        }
    });
    assert!(
        failures.is_empty(),
        "{} of {ROUNDS} rounds lost the growth (round, length, marker): {:?}",
        failures.len(),
        &failures[..failures.len().min(5)]
    );
}
