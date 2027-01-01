//! What the keys of a dump take when they are put in place is known before: a replica asks for that much, and nothing can
//! be refused then. A test binary of its own, whose allocator counts.
use rdb_kv::{Config, Server};
use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

struct Counts;
static NOW: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);

fn more(n: usize) {
    MOST.fetch_max(NOW.fetch_add(n, Relaxed) + n, Relaxed);
}

// SAFETY: every call goes on to the allocator of the system as it is
unsafe impl GlobalAlloc for Counts {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        more(l.size());
        // SAFETY: as above
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        NOW.fetch_sub(l.size(), Relaxed);
        // SAFETY: as above
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        // (it may be in another place, and then both are there for a moment)
        more(n);
        NOW.fetch_sub(l.size(), Relaxed);
        // SAFETY: as above
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static GLOBAL: Counts = Counts;

/// Makes the command of a number.
type Made<'a> = Box<dyn Fn(usize) -> String + 'a>;

/// `n` commands, a thousand at a time.
fn send(s: &Server, n: usize, command: impl Fn(usize) -> String) {
    let mut c = TcpStream::connect(s.addr).unwrap();
    let mut answer = [0u8; 1 << 16];
    for from in (0..n).step_by(1000) {
        let to = n.min(from + 1000);
        let all: String = (from..to).map(|i| command(i) + "\r\n").collect();
        c.write_all(all.as_bytes()).unwrap();
        let mut lines = 0;
        while lines < to - from {
            let got = c.read(&mut answer).unwrap();
            assert!(
                got > 0 && !answer[..got].contains(&b'-'),
                "{}",
                String::from_utf8_lossy(&answer[..got])
            );
            lines += answer[..got].iter().filter(|b| **b == b'\n').count();
        }
    }
}

#[test]
fn the_keys_of_a_dump_take_what_was_said() {
    let start = || {
        Server::start(Config {
            addr: "127.0.0.1:0".into(),
            ..Default::default()
        })
        .unwrap()
    };
    let dir = std::env::temp_dir().join(format!("rdb-kv-needs-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut wrong = String::new();
    let f = |n: usize| "f".repeat(n);
    // (a table is twice as large from 57,344 things on)
    for n in [57_000, 58_000, 110_000] {
        for len in [4, 100] {
            let x = f(len);
            let kinds: [(&str, Made); 8] = [
                ("zset", Box::new(|i| format!("ZADD k {i} {i}{x}"))),
                ("hash", Box::new(|i| format!("HSET k {i} {i}{x}"))),
                ("set", Box::new(|i| format!("SADD k {i}{x}"))),
                ("list", Box::new(|i| format!("RPUSH k {i}{x}"))),
                ("strings", Box::new(|i| format!("SET k{i} {x}"))),
                ("small hashes", Box::new(|i| format!("HSET k{} {} {x}", i / 5, i % 5))),
                (
                    "json texts",
                    Box::new(|i| format!(r#"JSON.SET k{i} $ "[\"{}\"]""#, ",".repeat(len))),
                ),
                ("small zsets", Box::new(|i| format!("ZADD k{} {i} {i}{x}", i / 5))),
            ];
            for (kind, command) in kinds {
                let before = NOW.load(Relaxed);
                let (from, to) = (start(), start());
                send(&from, n, command);
                let file = dir.join("dump");
                let mut w = std::fs::File::create(&file).unwrap();
                from.kv.dump().unwrap().write_to(&mut w).unwrap();
                let need = to.kv.restore_needs(std::slice::from_ref(&file)).unwrap();
                let had = NOW.load(Relaxed);
                MOST.store(had, Relaxed);
                to.kv.restore(std::slice::from_ref(&file)).unwrap();
                let took = MOST.load(Relaxed) - had;
                // (what a server had goes in a thread of its own, and must not go while the next one is measured)
                from.stop();
                to.stop();
                let end = std::time::Instant::now() + std::time::Duration::from_secs(60);
                while NOW.load(Relaxed) > before + (1 << 18) {
                    assert!(
                        std::time::Instant::now() < end,
                        "{kind}: the memory of a stopped server stays"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                let ok = took <= need + (1 << 20) && need <= took + took / 2 + (1 << 20);
                let line = format!(
                    "{kind} of {n}, {len} bytes: took {took}, said {need} ({}%)\n",
                    need * 100 / took
                );
                eprint!("{line}");
                if !ok {
                    wrong += &line;
                }
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    assert!(wrong.is_empty(), "\n{wrong}");
}
