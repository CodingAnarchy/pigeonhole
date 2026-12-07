//! The backend parity suite: every test body here runs against `PreadVfs` (real files),
//! `UringVfs` (real files, submitted I/O on io_uring; Linux) and `SimVfs` (in memory), and
//! must behave identically.

mod common;

use std::sync::atomic::Ordering;

use common::{Backend, block_on, same_name, unique};
use pigeonhole_io::{ErrorKind, IoBuf, LockMode, OpenOptions, SharedOpen};

macro_rules! parity {
    ($($name:ident),* $(,)?) => {
        #[cfg(not(miri))]
        mod pread {
            $(#[test]
            fn $name() {
                super::$name(&super::Backend::pread(stringify!($name)));
            })*
        }
        #[cfg(all(target_os = "linux", not(miri)))]
        mod uring {
            $(#[test]
            fn $name() {
                super::$name(&super::Backend::uring(concat!("uring-", stringify!($name))));
            })*
        }
        mod sim {
            $(#[test]
            fn $name() {
                super::$name(&super::Backend::sim(0x5eed));
            })*
        }
    };
}

parity!(
    open_modes,
    read_write_round_trip,
    lengths_and_allocation,
    submitted_io,
    namespace_operations,
    syncs,
    read_only_handle_rejects_writes,
    exclusive_conflicts,
    shared_locks_coexist,
    holds_reports_this_handles_locks,
    upgrade_and_downgrade,
    closing_a_handle_releases_its_locks,
    exclusive_lock_needs_a_writable_handle,
    identity_and_locality,
    shared_memory_in_a_directory,
    clocks_and_processes,
    direct_io,
    punch_hole,
);

fn open_modes(b: &Backend) {
    let path = b.path("f");
    let err = b.vfs.open(&path, OpenOptions::read()).unwrap_err();
    assert_eq!(err.kind, ErrorKind::NotFound, "{}", b.name);

    let mut create_new = OpenOptions::read_write_create();
    create_new.create_new = true;
    drop(b.vfs.open(&path, create_new).unwrap());
    let err = b.vfs.open(&path, create_new).unwrap_err();
    assert_eq!(err.kind, ErrorKind::AlreadyExists, "{}", b.name);

    // Plain create opens an existing file without truncating it.
    b.vfs
        .open(&path, OpenOptions::read_write_create())
        .unwrap()
        .write_at(b"abc", 0)
        .unwrap();
    let f = b.vfs.open(&path, OpenOptions::read_write_create()).unwrap();
    assert_eq!(f.len().unwrap(), 3);
}

fn read_write_round_trip(b: &Backend) {
    let f = b.create("f");
    assert!(f.is_empty().unwrap());
    f.write_at(b"hello world", 0).unwrap();
    f.write_at(b"W", 6).unwrap();
    let mut buf = [0u8; 11];
    f.read_at(&mut buf, 0).unwrap();
    assert_eq!(&buf, b"hello World");

    // Writing past the end zero-fills the gap.
    f.write_at(b"!", 20).unwrap();
    assert_eq!(f.len().unwrap(), 21);
    let mut gap = [0xFFu8; 9];
    f.read_at(&mut gap, 11).unwrap();
    assert_eq!(gap, [0; 9]);

    // A read past the end fails rather than returning short.
    let mut over = [0u8; 4];
    assert_eq!(
        f.read_at(&mut over, 19).unwrap_err().kind,
        ErrorKind::UnexpectedEof
    );
    f.read_at(&mut [], 100).unwrap();

    // Another handle sees the same bytes.
    let g = b.vfs.open(&b.path("f"), OpenOptions::read()).unwrap();
    let mut one = [0u8; 1];
    g.read_at(&mut one, 20).unwrap();
    assert_eq!(&one, b"!");
}

fn lengths_and_allocation(b: &Backend) {
    let f = b.create("f");
    f.write_at(&[7; 100], 0).unwrap();
    f.set_len(10).unwrap();
    assert_eq!(f.len().unwrap(), 10);
    f.set_len(50).unwrap();
    let mut buf = [0xFFu8; 40];
    f.read_at(&mut buf, 10).unwrap();
    assert_eq!(buf, [0; 40], "set_len extends with zeros");

    f.allocate(0, 4096).unwrap();
    assert_eq!(f.len().unwrap(), 4096);
    let mut head = [0u8; 10];
    f.read_at(&mut head, 0).unwrap();
    assert_eq!(head, [7; 10], "allocate keeps existing data");
    f.allocate(0, 100).unwrap();
    assert_eq!(f.len().unwrap(), 4096, "allocate never shrinks");
    f.allocate(0, 0).unwrap();
    assert_eq!(f.len().unwrap(), 4096, "zero-length allocate is a no-op");
    f.allocate(8192, 100).unwrap();
    assert_eq!(f.len().unwrap(), 8292);
    // #2284: an empty range past the end grows the file to its offset, and one inside it
    // leaves the length alone.
    f.allocate(16384, 0).unwrap();
    assert_eq!(f.len().unwrap(), 16384, "zero-length allocate extends");
    f.allocate(8192, 0).unwrap();
    assert_eq!(
        f.len().unwrap(),
        16384,
        "zero-length allocate never shrinks"
    );
    let mut tail = [0xFFu8; 64];
    f.read_at(&mut tail, 16384 - 64).unwrap();
    assert_eq!(tail, [0; 64], "the extension reads as zeros");
}

fn submitted_io(b: &Backend) {
    let f = b.create("f");
    let mut buf = IoBuf::zeroed(4096);
    buf.fill(0x5A);
    let buf = f.submit_write(buf, 4096).wait().unwrap();
    assert_eq!(buf.len(), 4096, "the buffer comes back");
    f.submit_sync_data().wait().unwrap();

    let read = f.submit_read(IoBuf::zeroed(4096), 4096).wait().unwrap();
    assert!(read.iter().all(|&x| x == 0x5A));

    // As futures.
    let read = block_on(f.submit_read(IoBuf::zeroed(10), 4096)).unwrap();
    assert_eq!(&read[..], &[0x5A; 10]);
    block_on(f.submit_sync_data()).unwrap();

    // Errors arrive through the completion.
    let err = f
        .submit_read(IoBuf::zeroed(10), 1 << 20)
        .wait()
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::UnexpectedEof);

    // Many in flight at once.
    let pending: Vec<_> = (0..32u64)
        .map(|i| {
            let mut buf = IoBuf::zeroed(512);
            buf.fill(i as u8);
            f.submit_write(buf, i * 512)
        })
        .collect();
    for c in pending {
        c.wait().unwrap();
    }
    for i in 0..32u64 {
        let buf = f.submit_read(IoBuf::zeroed(512), i * 512).wait().unwrap();
        assert!(buf.iter().all(|&x| x == i as u8));
    }
}

fn namespace_operations(b: &Backend) {
    assert!(!b.vfs.exists(&b.path("a")).unwrap());
    drop(b.create("b"));
    drop(b.create("a"));
    assert!(b.vfs.exists(&b.path("a")).unwrap());
    let listed = b.vfs.list_dir(&b.root).unwrap();
    assert_eq!(listed.len(), 2);
    assert!(same_name(&listed[0], &b.path("a")) && same_name(&listed[1], &b.path("b")));

    b.vfs.remove(&b.path("a")).unwrap();
    assert!(!b.vfs.exists(&b.path("a")).unwrap());
    assert_eq!(
        b.vfs.remove(&b.path("a")).unwrap_err().kind,
        ErrorKind::NotFound
    );
    assert_eq!(b.vfs.list_dir(&b.root).unwrap().len(), 1);
}

fn syncs(b: &Backend) {
    let f = b.create("f");
    f.write_at(b"data", 0).unwrap();
    f.sync_data().unwrap();
    f.sync_all().unwrap();
    b.vfs.sync_dir(&b.root).unwrap();
}

fn read_only_handle_rejects_writes(b: &Backend) {
    drop(b.create("f"));
    let f = b.vfs.open(&b.path("f"), OpenOptions::read()).unwrap();
    let err = f.write_at(b"x", 0).unwrap_err();
    assert_eq!(err.kind, ErrorKind::Other, "{}: {err}", b.name);
}

fn exclusive_conflicts(b: &Backend) {
    let a = b.create("f");
    let c = b
        .vfs
        .open(&b.path("f"), OpenOptions::read_write_create())
        .unwrap();
    a.lock(8192, LockMode::Exclusive).unwrap();
    a.lock(8192, LockMode::Exclusive).unwrap(); // re-taking is a no-op
    assert_eq!(
        c.lock(8192, LockMode::Exclusive).unwrap_err().kind,
        ErrorKind::Locked
    );
    assert_eq!(
        c.lock(8192, LockMode::Shared).unwrap_err().kind,
        ErrorKind::Locked
    );
    // Other bytes are independent.
    c.lock(8193, LockMode::Exclusive).unwrap();
    a.unlock(8192).unwrap();
    c.lock(8192, LockMode::Exclusive).unwrap();
    // Unlocking a byte this handle does not hold is a no-op.
    a.unlock(8192).unwrap();
    assert_eq!(
        a.lock(8192, LockMode::Shared).unwrap_err().kind,
        ErrorKind::Locked
    );
}

/// `File::holds` (ICR 0065): the lock this handle holds on a byte, never another handle's,
/// including a byte far past the end (reader slot liveness bytes, `2^62 + i`).
fn holds_reports_this_handles_locks(b: &Backend) {
    let a = b.create("f");
    let c = b
        .vfs
        .open(&b.path("f"), OpenOptions::read_write_create())
        .unwrap();
    let far = (1u64 << 62) + 3;
    assert_eq!(a.holds(far), None);
    a.lock(far, LockMode::Exclusive).unwrap();
    assert_eq!(a.holds(far), Some(LockMode::Exclusive));
    assert_eq!(c.holds(far), None, "another handle's lock");
    assert_eq!(
        c.lock(far, LockMode::Exclusive).unwrap_err().kind,
        ErrorKind::Locked
    );
    a.unlock(far).unwrap();
    assert_eq!(a.holds(far), None);
    a.lock(8193, LockMode::Shared).unwrap();
    c.lock(8193, LockMode::Shared).unwrap();
    assert_eq!(a.holds(8193), Some(LockMode::Shared));
    assert_eq!(c.holds(8193), Some(LockMode::Shared));
    a.lock(8194, LockMode::Exclusive).unwrap();
    a.lock(8194, LockMode::Shared).unwrap(); // downgrade
    assert_eq!(a.holds(8194), Some(LockMode::Shared));
}

fn shared_locks_coexist(b: &Backend) {
    let a = b.create("f");
    let c = b
        .vfs
        .open(&b.path("f"), OpenOptions::read_write_create())
        .unwrap();
    let d = b
        .vfs
        .open(&b.path("f"), OpenOptions::read_write_create())
        .unwrap();
    a.lock(8193, LockMode::Shared).unwrap();
    c.lock(8193, LockMode::Shared).unwrap();
    assert_eq!(
        d.lock(8193, LockMode::Exclusive).unwrap_err().kind,
        ErrorKind::Locked
    );
    a.unlock(8193).unwrap();
    assert_eq!(
        d.lock(8193, LockMode::Exclusive).unwrap_err().kind,
        ErrorKind::Locked,
        "one shared holder remains"
    );
    c.unlock(8193).unwrap();
    d.lock(8193, LockMode::Exclusive).unwrap();
}

fn upgrade_and_downgrade(b: &Backend) {
    let a = b.create("f");
    let c = b
        .vfs
        .open(&b.path("f"), OpenOptions::read_write_create())
        .unwrap();
    a.lock(8193, LockMode::Shared).unwrap();
    c.lock(8193, LockMode::Shared).unwrap();
    // The "last one out" check: an upgrade fails while another holder remains, and the
    // failed attempt keeps the shared lock.
    assert_eq!(
        a.lock(8193, LockMode::Exclusive).unwrap_err().kind,
        ErrorKind::Locked
    );
    c.unlock(8193).unwrap();
    c.lock(8193, LockMode::Shared).unwrap();
    assert_eq!(
        c.lock(8193, LockMode::Exclusive).unwrap_err().kind,
        ErrorKind::Locked,
        "a still holds shared"
    );
    c.unlock(8193).unwrap();
    a.lock(8193, LockMode::Exclusive).unwrap();
    assert_eq!(
        c.lock(8193, LockMode::Shared).unwrap_err().kind,
        ErrorKind::Locked
    );
    // Downgrade lets shared holders in but still excludes writers.
    a.lock(8193, LockMode::Shared).unwrap();
    c.lock(8193, LockMode::Shared).unwrap();
    c.unlock(8193).unwrap();
    assert_eq!(
        c.lock(8193, LockMode::Exclusive).unwrap_err().kind,
        ErrorKind::Locked
    );
    a.unlock(8193).unwrap();
    c.lock(8193, LockMode::Exclusive).unwrap();
}

fn closing_a_handle_releases_its_locks(b: &Backend) {
    let a = b.create("f");
    let keep = b
        .vfs
        .open(&b.path("f"), OpenOptions::read_write_create())
        .unwrap();
    let other = b
        .vfs
        .open(&b.path("f"), OpenOptions::read_write_create())
        .unwrap();
    a.lock(8192, LockMode::Exclusive).unwrap();
    keep.lock(8194, LockMode::Exclusive).unwrap();
    drop(a);
    other.lock(8192, LockMode::Exclusive).unwrap();
    // Closing `a` dropped only `a`'s lock.
    assert_eq!(
        other.lock(8194, LockMode::Shared).unwrap_err().kind,
        ErrorKind::Locked
    );
}

fn exclusive_lock_needs_a_writable_handle(b: &Backend) {
    drop(b.create("f"));
    let r = b.vfs.open(&b.path("f"), OpenOptions::read()).unwrap();
    assert_eq!(
        r.lock(8192, LockMode::Exclusive).unwrap_err().kind,
        ErrorKind::Unsupported
    );
    r.lock(8193, LockMode::Shared).unwrap();
    assert_eq!(
        r.lock(8193, LockMode::Exclusive).unwrap_err().kind,
        ErrorKind::Unsupported
    );
}

fn identity_and_locality(b: &Backend) {
    let a = b.create("a");
    let a2 = b.vfs.open(&b.path("a"), OpenOptions::read()).unwrap();
    let other = b.create("b");
    assert_eq!(a.identity().unwrap(), a2.identity().unwrap());
    assert_ne!(a.identity().unwrap(), other.identity().unwrap());
    assert!(
        a.is_local().unwrap(),
        "{}: temp dir should be local",
        b.name
    );
}

fn shared_memory_in_a_directory(b: &Backend) {
    let name = unique("d");
    let dir = Some(b.root.as_path());
    let region = b
        .vfs
        .open_shared(&name, dir, 8192, SharedOpen::CreateNew)
        .unwrap();
    assert_eq!(region.len(), 8192);
    let mut zeros = [1u8; 64];
    region.read(8128, &mut zeros);
    assert_eq!(zeros, [0; 64], "new regions are zeroed");
    assert_eq!(
        b.vfs
            .open_shared(&name, dir, 8192, SharedOpen::CreateNew)
            .unwrap_err()
            .kind,
        ErrorKind::AlreadyExists
    );

    let attached = b
        .vfs
        .open_shared(&name, dir, 8192, SharedOpen::Attach)
        .unwrap();
    region.write(100, b"shared bytes");
    region.atomic_u64(8).store(77, Ordering::Release);
    let mut buf = [0u8; 12];
    attached.read(100, &mut buf);
    assert_eq!(&buf, b"shared bytes");
    assert_eq!(attached.atomic_u64(8).load(Ordering::Acquire), 77);
    attached.atomic_u32(4).fetch_add(3, Ordering::AcqRel);
    assert_eq!(region.atomic_u32(4).load(Ordering::Acquire), 3);

    // Removing the name leaves existing mappings valid.
    b.vfs.remove_shared(&name, dir).unwrap();
    assert_eq!(attached.atomic_u64(8).load(Ordering::Acquire), 77);
    assert_eq!(
        b.vfs
            .open_shared(&name, dir, 8192, SharedOpen::Attach)
            .unwrap_err()
            .kind,
        ErrorKind::NotFound
    );
    assert_eq!(
        b.vfs.remove_shared(&name, dir).unwrap_err().kind,
        ErrorKind::NotFound
    );

    // Bad requests.
    assert!(
        b.vfs
            .open_shared("a/b", dir, 64, SharedOpen::CreateNew)
            .is_err()
    );
    assert!(
        b.vfs
            .open_shared(&unique("z"), dir, 0, SharedOpen::CreateNew)
            .is_err()
    );
}

fn clocks_and_processes(b: &Backend) {
    let t0 = b.vfs.monotonic_nanos();
    let t1 = b.vfs.monotonic_nanos();
    assert!(t1 >= t0);
    // After 2025-01-01, in microseconds.
    assert!(b.vfs.now_micros() > 1_735_689_600_000_000);

    let me = b.vfs.current_process();
    assert_eq!(me, b.vfs.current_process());
}

/// Direct I/O (#403): aligned reads and writes round-trip; a misaligned offset, length or
/// buffer fails with `Misaligned` on every backend (the simulator enforces what O_DIRECT
/// demands; the real backends check before the kernel does, so macOS's `F_NOCACHE` fails it
/// too). A file system that refuses direct I/O (tmpfs) skips the case.
fn direct_io(b: &Backend) {
    let path = b.path("direct");
    drop(b.create("direct"));
    let mut opts = OpenOptions::read_write_create();
    opts.direct = true;
    let f = match b.vfs.open(&path, opts) {
        Ok(f) => f,
        Err(e) if e.kind == ErrorKind::Unsupported => {
            eprintln!("{}: direct I/O unsupported here ({e}); skipped", b.name);
            return;
        }
        Err(e) => panic!("{}: {e}", b.name),
    };
    let a = f.direct_align().expect("a direct handle has an alignment");
    assert!(
        a >= 512 && a.is_power_of_two() && 4096 % a == 0,
        "{}: {a}",
        b.name
    );
    assert_eq!(b.create("buffered").direct_align(), None, "{}", b.name);

    // Aligned: synchronous and submitted.
    let mut buf = IoBuf::zeroed(8192);
    buf.fill(0x3C);
    f.write_at(&buf, 4096).unwrap();
    let mut back = IoBuf::zeroed(8192);
    f.read_at(&mut back, 4096).unwrap();
    assert!(back.iter().all(|&x| x == 0x3C), "{}", b.name);
    let w = f.submit_write(buf, 12288).wait().unwrap();
    assert_eq!(w.len(), 8192);
    let r = f.submit_read(IoBuf::zeroed(4096), 12288).wait().unwrap();
    assert!(r.iter().all(|&x| x == 0x3C), "{}", b.name);
    f.submit_sync_data().wait().unwrap();

    // Misaligned offset, length and buffer address.
    let misaligned = |e: pigeonhole_io::Error| {
        assert_eq!(e.kind, ErrorKind::Misaligned, "{}: {e}", b.name);
    };
    let mut page = IoBuf::zeroed(8192);
    misaligned(f.read_at(&mut page[..4096], 100).unwrap_err());
    misaligned(f.read_at(&mut page[..100], 0).unwrap_err());
    misaligned(f.read_at(&mut page[1..4097], 0).unwrap_err());
    misaligned(f.write_at(&page[..4096], 512 + 1).unwrap_err());
    misaligned(f.submit_read(IoBuf::zeroed(100), 0).wait().unwrap_err());
    misaligned(f.submit_write(IoBuf::zeroed(4096), 7).wait().unwrap_err());
}

/// D333 (ICR 0144): a punched range reads back as zeros, the rest and the length are kept,
/// and a range past the end changes nothing. A filesystem that cannot punch says so with
/// `Unsupported` (the test then has nothing more to check).
fn punch_hole(b: &Backend) {
    const U: u64 = 64 << 10;
    let f = b.create("f");
    f.write_at(&vec![9u8; 3 * U as usize], 0).unwrap();
    f.sync_all().unwrap();
    match f.punch_hole(U, U) {
        Ok(()) => {}
        Err(e) if e.kind == ErrorKind::Unsupported => return,
        Err(e) => panic!("{}: {e:?}", b.name),
    }
    let mut buf = vec![1u8; 3 * U as usize];
    f.read_at(&mut buf, 0).unwrap();
    let (head, rest) = buf.split_at(U as usize);
    let (hole, tail) = rest.split_at(U as usize);
    assert!(head.iter().all(|&x| x == 9), "{}", b.name);
    assert!(hole.iter().all(|&x| x == 0), "{}", b.name);
    assert!(tail.iter().all(|&x| x == 9), "{}", b.name);
    assert_eq!(f.len().unwrap(), 3 * U, "{}", b.name);
    f.punch_hole(0, 0).unwrap();
    f.punch_hole(8 * U, U).unwrap();
    assert_eq!(f.len().unwrap(), 3 * U, "{}: nothing past the end", b.name);
    // A write into the hole fills it again.
    f.write_at(&vec![7u8; U as usize], U).unwrap();
    f.read_at(&mut buf, 0).unwrap();
    assert!(
        buf[U as usize..2 * U as usize].iter().all(|&x| x == 7),
        "{}",
        b.name
    );
}
