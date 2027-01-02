//! What happens at once: snapshots, replicas, clients that wait, transactions, all under writes. The long forms are run with
//! `cargo test -p rdb-kv --test races -- --ignored --skip mixed --test-threads 1` (some minutes).
mod common;

use common::*;
use rdb_common::btree::{BTreeMap, BTreeSet};
use rdb_kv::aof::Fsync;
use rdb_kv::{Config, Server};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn go(dir: Option<PathBuf>, fsync: Fsync, sm: usize) -> Server {
    Server::start(Config {
        addr: "127.0.0.1:0".into(),
        dir,
        fsync,
        stream_memory: sm,
        ..Default::default()
    })
    .unwrap()
}
struct Rng(u64);
impl Rng {
    fn n(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}
fn sorted(v: V) -> V {
    let mut a = match v {
        V::A(a) => a,
        o => return o,
    };
    a.sort_by_key(|x| format!("{x:?}"));
    V::A(a)
}
fn pairs(v: V) -> V {
    let a = match v {
        V::A(a) => a,
        o => return o,
    };
    sorted(V::A(a.chunks(2).map(|c| V::A(c.to_vec())).collect()))
}
type State = BTreeMap<String, (String, i64)>;
/// What `XINFO STREAM` tells of a stream, without how it is kept.
fn kept(v: V) -> V {
    let V::A(a) = v else { return v };
    let of = |c: &&[V]| !matches!(&c[0], V::B(n) if n.starts_with(b"radix-tree"));
    V::A(a.chunks(2).filter(of).flatten().cloned().collect())
}
fn state(addr: SocketAddr) -> State {
    let mut c = Cli::new(addr);
    let mut out = State::new();
    for d in 0..3 {
        c.cmd(&["SELECT", &d.to_string()]);
        let V::A(ks) = c.cmd(&["KEYS", "*"]) else { panic!() };
        for k in ks {
            let V::B(k) = k else { panic!() };
            let k = String::from_utf8(k).unwrap();
            let V::I(exp) = c.cmd(&["PEXPIRETIME", &k]) else {
                panic!()
            };
            let V::S(t) = c.cmd(&["TYPE", &k]) else { panic!() };
            let v = match t.as_str() {
                "string" => c.cmd(&["GET", &k]),
                "list" => c.cmd(&["LRANGE", &k, "0", "-1"]),
                "set" => sorted(c.cmd(&["SMEMBERS", &k])),
                "hash" => pairs(c.cmd(&["HGETALL", &k])),
                "zset" => c.cmd(&["ZRANGE", &k, "0", "-1", "WITHSCORES"]),
                "stream" => V::A(vec![
                    c.cmd(&["XRANGE", &k, "-", "+"]),
                    c.cmd(&["XLEN", &k]),
                    c.cmd(&["XPENDING", &k, "g"]),
                    kept(c.cmd(&["XINFO", "STREAM", &k])),
                    c.cmd(&["XINFO", "GROUPS", &k]),
                ]),
                "none" => continue,
                _ => c.cmd(&["JSON.GET", &k]),
            };
            out.insert(format!("{d}/{k}"), (format!("{t} {v:?}"), exp));
        }
    }
    out
}
fn same(what: &str, a: &State, b: &State) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let mut bad = vec![];
    for k in a.keys().chain(b.keys()).collect::<BTreeSet<_>>() {
        let (x, y) = (a.get(k), b.get(k));
        if x == y {
            continue;
        }
        // expired in between
        let gone = |s: Option<&(String, i64)>| s.is_none_or(|s| s.1 > 0 && s.1 <= now);
        if gone(x) && gone(y) {
            continue;
        }
        let cut = |s: Option<&(String, i64)>| s.map(|s| (s.0.chars().take(300).collect::<String>(), s.1, s.0.len()));
        bad.push(format!("{k}\n   {:?}\n   {:?}", cut(x), cut(y)));
    }
    assert!(
        bad.is_empty(),
        "{what}: {} of {} differ:\n{}",
        bad.len(),
        a.len(),
        bad[..bad.len().min(8)].join("\n")
    );
}
fn one(c: &mut Cli, r: &mut Rng, flush: bool) {
    let k = |r: &mut Rng, t: &str| format!("{t}{}", r.n(120));
    let v = r.n(1000).to_string();
    let a = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let cmd: Vec<String> = match r.n(34) {
        0..=2 => a(&["INCR", &k(r, "n")]),
        3 => a(&["APPEND", &k(r, "s"), &v]),
        4 => a(&["RPUSH", &k(r, "l"), &v, "x"]),
        5 => a(&["LPOP", &k(r, "l")]),
        6 => a(&["LMOVE", &k(r, "l"), &k(r, "l"), "LEFT", "RIGHT"]),
        7 => a(&["SADD", &k(r, "e"), &v]),
        8 => a(&["SPOP", &k(r, "e")]),
        9 => a(&["HINCRBY", &k(r, "h"), &r.n(20).to_string(), "1"]),
        10 => a(&["ZINCRBY", &k(r, "z"), "1.5", &r.n(20).to_string()]),
        11 | 12 => a(&["XADD", &k(r, "x"), "*", "f", &"y".repeat(100)]),
        13 => a(&["SET", &k(r, "p"), &v, "PX", &(1 + r.n(300)).to_string()]),
        14 => a(&["PEXPIRE", &k(r, "n"), &(1 + r.n(300)).to_string()]),
        15 => a(&["RENAME", &k(r, "s"), &k(r, "s")]),
        16 => a(&["MOVE", &k(r, "s"), "1"]),
        17 => a(&["COPY", &k(r, "l"), &k(r, "l"), "REPLACE"]),
        18 => a(&["DEL", &k(r, "s"), &k(r, "l"), &k(r, "h")]),
        19 => a(&["EVAL", "redis.call('INCR',KEYS[1]) redis.call('RPUSH',KEYS[2],ARGV[1]) redis.call('HINCRBY',KEYS[3],'q',1) return 1", "3", &k(r, "n"), &k(r, "l"), &k(r, "h"), &v]),
        20 | 21 => {
            c.cmd(&["MULTI"]);
            for _ in 0..1 + r.n(6) {
                let q = match r.n(5) {
                    0 => a(&["INCR", &k(r, "n")]),
                    1 => a(&["RPUSH", &k(r, "l"), &v]),
                    2 => a(&["EVAL", "return redis.call('APPEND',KEYS[1],'e')", "1", &k(r, "s")]),
                    3 => a(&["XADD", &k(r, "x"), "*", "m", "1"]),
                    _ => a(&["BLMOVE", &k(r, "l"), &k(r, "l"), "LEFT", "LEFT", "0"]),
                };
                c.cmd(&q.iter().map(|s| s.as_str()).collect::<Vec<_>>());
            }
            a(&["EXEC"])
        }
        22 => a(&["XGROUP", "CREATE", &k(r, "x"), "g", "0"]),
        23 => a(&["XREADGROUP", "GROUP", "g", "c", "COUNT", "2", "STREAMS", &k(r, "x"), ">"]),
        24 => a(&["XTRIM", &k(r, "x"), "MAXLEN", "50"]),
        25 => a(&["JSON.SET", &k(r, "j"), "$", "{\"a\":[1],\"n\":1}"]),
        26 => a(&["JSON.ARRAPPEND", &k(r, "j"), "$.a", &v]),
        27 => a(&["JSON.NUMINCRBY", &k(r, "j"), "$.n", "1"]),
        28 => a(&["SETRANGE", &k(r, "s"), &r.n(50).to_string(), "zz"]),
        29 => a(&["SINTERSTORE", &k(r, "e"), &k(r, "e"), &k(r, "e")]),
        30 => a(&["PFADD", &k(r, "f"), &v]),
        31 if flush && r.n(25) == 0 => a(&["SWAPDB", "0", &(1 + r.n(2)).to_string()]),
        32 if flush && r.n(60) == 0 => a(&["FLUSHDB"]),
        33 if flush && r.n(120) == 0 => a(&["FLUSHALL"]),
        _ => a(&["PERSIST", &k(r, "n")]),
    };
    c.cmd(&cmd.iter().map(|s| s.as_str()).collect::<Vec<_>>());
}
/// The files a process that ends now would leave: none got another name while they were copied. Which files they are.
fn copy(from: &Path, to: &Path) -> BTreeSet<(std::ffi::OsString, u64)> {
    use std::os::unix::fs::MetadataExt;
    let list = || -> std::io::Result<BTreeSet<_>> {
        std::fs::read_dir(from)?
            .map(|e| e.and_then(|e| Ok((e.file_name(), e.metadata()?.ino()))))
            .collect()
    };
    let all = || -> std::io::Result<Option<BTreeSet<_>>> {
        let _ = std::fs::remove_dir_all(to);
        std::fs::create_dir_all(to)?;
        let before = list()?;
        for (name, _) in &before {
            // (the streams that were spilled are in the journal, too)
            if from.join(name).is_file() {
                std::fs::copy(from.join(name), to.join(name))?;
            }
        }
        Ok((list()? == before).then_some(before))
    };
    let t0 = Instant::now();
    loop {
        if let Ok(Some(files)) = all() {
            return files;
        }
        assert!(t0.elapsed() < secs(20), "the files never rest");
    }
}
fn write(addr: SocketAddr, seed: u64, ms: u64, flush: bool) {
    rdb_common::thread::scope(|t| {
        for w in 0..5 {
            t.spawn(move || {
                let (mut c, mut r) = (Cli::new(addr), Rng(seed * 97 + w));
                r.n(5);
                let t0 = Instant::now();
                while t0.elapsed() < Duration::from_millis(ms) {
                    if r.n(200) == 0 {
                        c.cmd(&["SELECT", &r.n(3).to_string()]);
                    }
                    one(&mut c, &mut r, flush);
                }
            });
        }
    });
}

/// A thread that keeps `r` a replica of `p` until the flag is set.
type Link = (std::thread::JoinHandle<()>, Arc<AtomicBool>);

fn follow(r: &Server, p: SocketAddr) -> Link {
    let stop = Arc::new(AtomicBool::new(false));
    let (kv, s) = (r.kv.clone(), stop.clone());
    (
        rdb_common::thread::spawn(move || kv.replicate(p.to_string(), None, s)),
        stop,
    )
}

fn end(l: Link) {
    l.1.store(true, Relaxed);
    l.0.join().unwrap();
}

fn wait_for(what: &str, secs: u64, f: impl Fn() -> bool) {
    let t0 = Instant::now();
    while !f() {
        assert!(t0.elapsed() < common::secs(secs), "{what}: not within {secs} s");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn level(r: &Server, p: &Server) -> bool {
    r.kv.repl.linked.load(Relaxed) && r.kv.repl.id() == p.kv.repl.id() && r.kv.repl.end() == p.kv.repl.end()
}

/// Every snapshot, and a copy of the files taken at any moment of one, has the state of the keys.
#[test]
fn snapshots_race_with_everything() {
    race_snapshots(1..=2);
}

#[test]
#[ignore = "long, see the top"]
fn snapshots_race_with_everything_for_long() {
    race_snapshots(3..=12);
}

fn race_snapshots(seeds: std::ops::RangeInclusive<u64>) {
    for seed in seeds {
        let d = tmpdir(&format!("rv-race{seed}"));
        let s = go(
            Some(d.clone()),
            if seed % 2 == 0 { Fsync::Always } else { Fsync::EverySec },
            6000,
        );
        let stop = AtomicBool::new(false);
        let mut n = 0;
        rdb_common::thread::scope(|t| {
            let h = t.spawn(|| {
                let mut n = 0;
                while !stop.load(Relaxed) {
                    s.kv.rewrite(true).unwrap();
                    n += 1;
                }
                n
            });
            write(s.addr, seed, 1500, true);
            stop.store(true, Relaxed);
            n = h.join().unwrap();
        });
        let live = state(s.addr);
        // a process that dies with a snapshot half made
        let cp = tmpdir(&format!("rv-copy{seed}"));
        let _ = s.kv.aof.as_ref().unwrap().flush(true);
        for i in 0..4 {
            let _ = s.kv.rewrite(false);
            std::thread::sleep(Duration::from_micros(300 * i));
            copy(&d, &cp);
            let x = go(Some(cp.clone()), Fsync::EverySec, 6000);
            same(&format!("seed {seed} copy {i}"), &live, &state(x.addr));
            x.stop();
        }
        s.stop();
        let s = go(Some(d.clone()), Fsync::EverySec, 6000);
        same(&format!("seed {seed} restart"), &live, &state(s.addr));
        s.stop();
        eprintln!("seed {seed}: {n} snapshots, {} keys", live.len());
        let _ = std::fs::remove_dir_all(d);
        let _ = std::fs::remove_dir_all(cp);
    }
}

/// A replica that comes and goes has the keys of its primary, and has them after a restart.
#[test]
fn replicas_agree() {
    replicas_come_and_go(1..=1);
}

#[test]
#[ignore = "long, see the top"]
fn replicas_agree_for_long() {
    replicas_come_and_go(2..=6);
}

fn replicas_come_and_go(seeds: std::ops::RangeInclusive<u64>) {
    for seed in seeds {
        let (dp, dr) = (tmpdir(&format!("rv-p{seed}")), tmpdir(&format!("rv-r{seed}")));
        let p = go(Some(dp.clone()), Fsync::EverySec, 6000);
        let r = go(Some(dr.clone()), Fsync::EverySec, 6000);
        write(p.addr, seed + 50, 300, true);
        rdb_common::thread::scope(|t| {
            let w = t.spawn(|| write(p.addr, seed, 2500, true));
            let mut links = vec![];
            while !w.is_finished() {
                let link = follow(&r, p.addr);
                std::thread::sleep(Duration::from_millis(400));
                let _ = p.kv.rewrite(false);
                let _ = r.kv.rewrite(false);
                end(link);
                links.push(r.kv.repl.end());
            }
            eprintln!("seed {seed}: {links:?} of {}", p.kv.repl.end());
        });
        let link = follow(&r, p.addr);
        // (what expires has done so: nothing changes the offset any more)
        std::thread::sleep(Duration::from_millis(1500));
        wait_for("a replica that is level", 20, || level(&r, &p));
        let live = state(p.addr);
        same(&format!("seed {seed} replica"), &live, &state(r.addr));
        end(link);
        let off = r.kv.repl.end();
        r.stop();
        let r = go(Some(dr.clone()), Fsync::EverySec, 6000);
        same(&format!("seed {seed} replica restart"), &live, &state(r.addr));
        assert_eq!(r.kv.repl.end(), off, "offset after restart");
        // promoted: takes writes at once
        r.kv.promote();
        let mut c = Cli::new(r.addr);
        assert_eq!(c.cmd(&["SET", "after", "1"]), V::S("OK".into()));
        r.stop();
        p.stop();
        let _ = std::fs::remove_dir_all(dp);
        let _ = std::fs::remove_dir_all(dr);
    }
}

/// A snapshot, and a long record, get their turn while clients write without a pause and each write waits for the disk.
#[test]
fn a_snapshot_starts_under_steady_writes() {
    let d = tmpdir("rv-turn");
    let s = go(Some(d.clone()), Fsync::Always, 0);
    let stop = Arc::new(AtomicBool::new(false));
    let clients: Vec<_> = (0..20)
        .map(|w| {
            let (addr, stop) = (s.addr, stop.clone());
            rdb_common::thread::spawn(move || {
                let mut c = Cli::new(addr);
                let mut i = 0u64;
                while !stop.load(Relaxed) {
                    c.cmd(&["INCR", &format!("k{w}-{}", i % 50)]);
                    i += 1;
                }
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(300));
    let kv = s.kv.clone();
    let all = rdb_common::thread::spawn(move || {
        (0..8).for_each(|_| kv.rewrite(true).unwrap());
        // (a long record goes to the file by itself)
        kv.call(vec![b"SET".to_vec(), b"long".to_vec(), vec![b'x'; 5 << 20]])
    });
    let t0 = Instant::now();
    while !all.is_finished() && t0.elapsed() < secs(30) {
        std::thread::sleep(Duration::from_millis(5));
    }
    let done = all.is_finished();
    stop.store(true, Relaxed);
    for c in clients {
        c.join().unwrap();
    }
    assert!(matches!(all.join().unwrap(), rdb_kv::resp::Reply::Ok));
    assert!(done, "8 snapshots and a long write took more than 30 seconds");
    s.stop();
    let _ = std::fs::remove_dir_all(d);
}

/// Automatic snapshots do not hold up the deletion of what expired, nor the other way round.
#[test]
fn expired_keys_go_while_snapshots_are_due() {
    let d = tmpdir("rv-expiry");
    let s = Server::start(Config {
        addr: "127.0.0.1:0".into(),
        dir: Some(d.clone()),
        fsync: Fsync::Always,
        rewrite_min: 100_000,
        ..Default::default()
    })
    .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let clients: Vec<_> = (0..20)
        .map(|w| {
            let (addr, stop) = (s.addr, stop.clone());
            rdb_common::thread::spawn(move || {
                let mut c = Cli::new(addr);
                let mut i = 0u64;
                while !stop.load(Relaxed) {
                    c.cmd(&["SET", &format!("k{w}-{i}"), "v", "PX", "100"]);
                    i += 1;
                }
                i
            })
        })
        .collect();
    let mut c = Cli::new(s.addr);
    let (mut keys, mut journal) = (vec![], vec![]);
    for _ in 0..16 {
        std::thread::sleep(Duration::from_millis(500));
        let V::I(n) = c.cmd(&["DBSIZE"]) else { panic!() };
        keys.push(n);
        journal.push(s.kv.aof.as_ref().unwrap().journal_size());
    }
    stop.store(true, Relaxed);
    let written: u64 = clients.into_iter().map(|c| c.join().unwrap()).sum();
    s.stop();
    let _ = std::fs::remove_dir_all(d);
    // (a second of writes at most, whatever the machine does)
    // (but for a sanitizer, where twenty that write outrun the one that deletes)
    let second = written as i64 * slow() as i64 / 8;
    assert!(keys.iter().all(|n| *n < second.max(500)), "{keys:?} of {written}");
    // (each write is a record of some 80 bytes)
    let most = 200_000 + 160 * second as u64;
    assert!(journal.iter().all(|n| *n < most), "{journal:?}, not over {most}");
}

/// What expired is deleted while a snapshot that is due waits for the disk.
#[test]
fn expired_keys_do_not_wait_for_the_disk() {
    let d = tmpdir("rv-due");
    let s = Server::start(Config {
        addr: "127.0.0.1:0".into(),
        dir: Some(d.clone()),
        rewrite_min: 10_000,
        ..Default::default()
    })
    .unwrap();
    let aof = s.kv.aof.clone().unwrap();
    let disk = aof.turn();
    let mut c = Cli::new(s.addr);
    for i in 0..1000 {
        c.cmd(&["SET", &format!("k{i}"), "v", "PX", "400"]);
    }
    let t0 = Instant::now();
    while !aof.rewriting.load(Relaxed) && t0.elapsed() < secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    let due = aof.rewriting.load(Relaxed);
    std::thread::sleep(Duration::from_millis(1500));
    let left = c.cmd(&["DBSIZE"]);
    drop(disk);
    assert!(due && left == V::I(0), "due: {due}, {left:?} keys left");
    s.stop();
    let _ = std::fs::remove_dir_all(d);
}

const MANY: i64 = 60_000;

/// All keys get the value `v`.
fn fill(p: &Server, v: &str) {
    let mut c = Cli::new(p.addr);
    for i in 0..MANY / 10_000 {
        let script = "for i=1,10000 do redis.call('SET','k'..(ARGV[1]*10000+i),ARGV[2]) end return 1";
        c.cmd(&["EVAL", script, "0", &i.to_string(), v]);
    }
}

/// How many keys there are, and the value of all of them: "mixed" when it is not one.
fn holds(addr: SocketAddr) -> (V, V) {
    let mut c = Cli::new(addr);
    let script = "local v = redis.call('GET','k1') or 'none' for i=2,ARGV[1] do
        if redis.call('GET','k'..i) ~= v then return 'mixed' end end return v";
    let v = c.cmd(&["EVAL", script, "0", &MANY.to_string()]);
    (c.cmd(&["DBSIZE"]), v)
}

/// While a replica takes all keys of its primary anew its files are those of its last whole copy, with the history of it,
/// until they are those of the new one: whenever the process ends, and whoever asks for a snapshot in between.
#[test]
fn a_full_sync_keeps_the_last_whole_copy() {
    let (dp, dr, cp) = (tmpdir("rv-hp"), tmpdir("rv-hr"), tmpdir("rv-hc"));
    let p = go(Some(dp.clone()), Fsync::No, 0);
    let r = go(Some(dr.clone()), Fsync::EverySec, 0);
    fill(&p, "0");
    let link = follow(&r, p.addr);
    wait_for("the first sync", 60, || level(&r, &p));
    end(link);
    let history = p.kv.repl.id();
    let (mut olds, mut news) = (0, 0);
    let mut before = p.kv.repl.end();
    for round in 1..=2 {
        fill(&p, &round.to_string());
        let after = p.kv.repl.end();
        // (it can go on from nothing it has)
        r.kv.repl.reset("another", 0);
        let mut link = Some(follow(&r, p.addr));
        // (it is asked for snapshots all the time; the name is of this test: one would have it)
        let (kv, stop) = (r.kv.clone(), Arc::new(AtomicBool::new(false)));
        let quit = stop.clone();
        let asks = rdb_common::thread::spawn(move || {
            while !quit.load(Relaxed) {
                if kv.repl.id() != "another" {
                    let _ = kv.rewrite(false);
                }
                std::thread::sleep(Duration::from_micros(200));
            }
        });
        // (the link breaks off while the keys are taken, and is there again)
        let (mut copies, mut there, mut n) = (vec![], false, 0);
        let mut last = Default::default();
        let t0 = Instant::now();
        while !there && t0.elapsed() < secs(60) {
            there = level(&r, &p);
            let c = cp.join(copies.len().to_string());
            let files = copy(&dr, &c);
            if files != last || there {
                last = files;
                copies.push((c, there));
            }
            n += 1;
            if n % 40 == 10 * round && n < 80 {
                end(link.take().unwrap());
                link = Some(follow(&r, p.addr));
            }
        }
        wait_for("a replica that is level", 60, || level(&r, &p));
        stop.store(true, Relaxed);
        asks.join().unwrap();
        for (c, there) in copies {
            let x = go(Some(c.clone()), Fsync::EverySec, 0);
            let (has, id, off) = (holds(x.addr), x.kv.repl.id(), x.kv.repl.end());
            x.stop();
            let _ = std::fs::remove_dir_all(c);
            let of = |v: usize| (V::I(MANY), b(&v.to_string()));
            assert_eq!(id, history, "round {round}: {has:?} at {off}");
            match off {
                o if o == before && !there => assert_eq!(has, of(round - 1), "round {round}"),
                o => assert_eq!((o, has), (after, of(round)), "round {round}, in step: {there}"),
            }
            (olds, news) = (olds + (off == before) as u32, news + (off == after) as u32);
        }
        end(link.take().unwrap());
        before = after;
    }
    assert!(
        olds > 0 && news > 0,
        "{olds} copies of the old keys, {news} of the new ones"
    );
    r.stop();
    p.stop();
    for d in [dp, dr, cp] {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// A replica whose disk does not take the new keys has them all the same: it says so, goes on with them once the disk is
/// well, and takes writes as the primary once they are there, not before.
#[test]
fn a_replica_knows_what_it_has_before_it_is_on_disk() {
    let (dp, dr, cp) = (tmpdir("rv-kp"), tmpdir("rv-kr"), tmpdir("rv-kc"));
    let p = go(Some(dp.clone()), Fsync::No, 0);
    let r = go(Some(dr.clone()), Fsync::EverySec, 0);
    fill(&p, "old");
    let link = follow(&r, p.addr);
    wait_for("the first sync", 60, || level(&r, &p));
    end(link);
    let (history, before) = (p.kv.repl.id(), p.kv.repl.end());
    let owed = || r.kv.aof.as_ref().unwrap().owed();
    for round in 0..2 {
        let v = format!("new{round}");
        let was = holds(r.addr);
        let old_end = r.kv.repl.end();
        fill(&p, &v);
        r.kv.repl.reset("another", 0);
        // (no snapshot can be written)
        std::fs::create_dir(dr.join("snapshot.tmp")).unwrap();
        let link = follow(&r, p.addr);
        wait_for("the keys in memory", 60, || {
            r.kv.repl.id() == history && r.kv.repl.end() == p.kv.repl.end()
        });
        assert_eq!(holds(r.addr), (V::I(MANY), b(&v)));
        std::thread::sleep(Duration::from_millis(500));
        assert!(owed() && r.kv.repl.id() == history && !r.kv.repl.linked.load(Relaxed));
        assert!(r.kv.rewrite(true).is_err());
        copy(&dr, &cp);
        let x = go(Some(cp.clone()), Fsync::EverySec, 0);
        assert_eq!(
            (holds(x.addr), x.kv.repl.id(), x.kv.repl.end()),
            (was, history.clone(), old_end)
        );
        x.stop();
        let well = || std::fs::remove_dir(dr.join("snapshot.tmp")).unwrap();
        if round == 0 {
            // (without all the keys once more)
            let syncs = r.kv.stats.commands.load(Relaxed);
            well();
            wait_for("a replica that is level", 20, || level(&r, &p));
            assert!(r.kv.stats.commands.load(Relaxed) - syncs < MANY as u64);
            end(link);
            continue;
        }
        end(link);
        assert!(r.kv.repl.end() > before);
        r.kv.promote();
        let mut c = Cli::new(r.addr);
        assert!(matches!(c.cmd(&["SET", "k1", "x"]), V::E(e) if e.starts_with("MISCONF")));
        well();
        // (by itself it tries again after ten seconds, which may be now)
        if let Err(e) = r.kv.rewrite(true) {
            assert!(e.to_string().contains("already in progress"), "{e}");
        }
        wait_for("a primary that takes writes", 20, || {
            Cli::new(r.addr).cmd(&["SET", "k1", "after"]) == V::S("OK".into())
        });
    }
    let id = r.kv.repl.id();
    r.stop();
    let r = go(Some(dr.clone()), Fsync::EverySec, 0);
    let mut c = Cli::new(r.addr);
    assert_eq!(c.cmd(&["GET", "k1"]), b("after"));
    assert_eq!(c.cmd(&["GET", "k2"]), b("new1"));
    assert_eq!(r.kv.repl.id(), id);
    r.stop();
    p.stop();
    for d in [dp, dr, cp] {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// Nobody waits for an element that is there.
#[test]
fn chains_of_blocked_clients() {
    block_clients(1..=2);
}

#[test]
#[ignore = "long, see the top"]
fn chains_of_blocked_clients_for_long() {
    block_clients(3..=10);
}

fn block_clients(seeds: std::ops::RangeInclusive<u64>) {
    for seed in seeds {
        let d = tmpdir(&format!("rv-block{seed}"));
        let s = go(Some(d.clone()), Fsync::EverySec, 0);
        let stop = Arc::new(AtomicBool::new(false));
        let on = |st: &AtomicBool| !st.load(Relaxed);
        for i in 0..4 {
            Cli::new(s.addr).cmd(&["XGROUP", "CREATE", &format!("x{i}"), "g", "$", "MKSTREAM"]);
        }
        // served for ever: they leave with the server
        let ends = [
            ["BLPOP", "a", "b"],
            ["BLMOVE", "a", "c"],
            ["BLMOVE", "b", "c"],
            ["BLPOP", "c", "a"],
            ["BZPOPMIN", "z", "y"],
            ["BLPOP", "b", "c"],
        ];
        for e in ends.iter().cycle().take(18) {
            let (addr, e) = (s.addr, *e);
            rdb_common::thread::spawn(move || {
                let mut c = Cli::new(addr);
                c.w.set_read_timeout(None).unwrap();
                loop {
                    let v = if e[0] == "BLMOVE" {
                        c.cmd(&[e[0], e[1], e[2], "LEFT", "RIGHT", "0"])
                    } else {
                        c.cmd(&[e[0], e[1], e[2], "0"])
                    };
                    if matches!(v, V::E(_)) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
            });
        }
        for i in 0..6 {
            let addr = s.addr;
            rdb_common::thread::spawn(move || {
                let mut c = Cli::new(addr);
                c.w.set_read_timeout(None).unwrap();
                let who = format!("c{i}");
                loop {
                    c.cmd(&[
                        "XREADGROUP",
                        "GROUP",
                        "g",
                        &who,
                        "COUNT",
                        "1",
                        "BLOCK",
                        "0",
                        "NOACK",
                        "STREAMS",
                        &format!("x{}", i % 4),
                        &format!("x{}", (i + 1) % 4),
                        ">",
                        ">",
                    ]);
                }
            });
        }
        rdb_common::thread::scope(|t| {
            for w in 0..6 {
                let (stop, addr) = (&stop, s.addr);
                t.spawn(move || {
                    let mut r = Rng(seed * 31 + w);
                    let mut c = Cli::new(addr);
                    while on(stop) {
                        let l = ["a", "b", "c"][r.n(3) as usize];
                        std::thread::sleep(Duration::from_micros(300));
                        match r.n(12) {
                            0..=3 => {
                                c.cmd(&["RPUSH", l, "1"]);
                            }
                            4 => {
                                c.cmd(&["RPUSH", l, "1", "2", "3"]);
                            }
                            5 => {
                                c.cmd(&["ZADD", ["z", "y"][r.n(2) as usize], "1", &r.n(9).to_string()]);
                            }
                            6 => {
                                c.cmd(&["XADD", &format!("x{}", r.n(4)), "*", "f", "v"]);
                            }
                            7 => {
                                c.cmd(&["MULTI"]);
                                c.cmd(&["RPUSH", l, "1"]);
                                c.cmd(&["DEL", l]);
                                c.cmd(&["RPUSH", l, "9"]);
                                c.cmd(&["EXEC"]);
                            }
                            8 => {
                                c.cmd(&["SET", l, "string"]);
                                c.cmd(&["DEL", l]);
                                c.cmd(&["RPUSH", l, "1"]);
                            }
                            9 if r.n(6) == 0 => {
                                let mut x = Cli::new(addr);
                                x.send(&["BLPOP", l, "a", "b", "0"]);
                                std::thread::sleep(Duration::from_micros(r.n(800)));
                            }
                            10 if r.n(6) == 0 => {
                                let mut x = Cli::new(addr);
                                x.send(&["BLMOVE", l, "b", "LEFT", "LEFT", "0"]);
                                std::thread::sleep(Duration::from_micros(r.n(800)));
                            }
                            _ => {
                                c.cmd(&["BLPOP", l, "c", ["0.001", "0.002", "0.0005"][r.n(3) as usize]]);
                            }
                        }
                    }
                });
            }
            std::thread::sleep(Duration::from_millis(2500));
            stop.store(true, Relaxed);
        });
        // (a client that is served has to get its turn on the processor first, and what it passes on the next one)
        let taken = || {
            let mut c = Cli::new(s.addr);
            let lists = ["a", "b", "c"].iter().all(|l| c.cmd(&["LLEN", l]) == V::I(0));
            let sets = ["z", "y"].iter().all(|l| c.cmd(&["ZCARD", l]) == V::I(0));
            let read = (0..4).all(|i| {
                let g = format!("{:?}", c.cmd(&["XINFO", "GROUPS", &format!("x{i}")]));
                g.contains(&format!("{:?}, I(0)", b("lag")))
            });
            lists && sets && read
        };
        wait_for(&format!("seed {seed}: everything taken by who waits for it"), 20, taken);
        s.stop();
        let _ = std::fs::remove_dir_all(d);
    }
}

const COMMANDS: &str =
    "INCR n; FLUSHDB; FLUSHALL; SWAPDB 0 1; KEYS *; DBSIZE; SCAN 0; RANDOMKEY; INFO; INFO keyspace; \
    INFO replication; INFO persistence; INFO memory; CONFIG GET *; CONFIG SET maxmemory 0; CONFIG RESETSTAT; \
    CONFIG REWRITE; CLIENT LIST; CLIENT ID; CLIENT INFO; CLIENT NO-EVICT on; CLIENT UNPAUSE; \
    CLIENT KILL ID 999999; CLIENT UNBLOCK 99999; CLIENT SETNAME a; CLIENT TRACKINGINFO; PUBLISH ch m; \
    PUBSUB CHANNELS; PUBSUB NUMPAT; SPUBLISH ch m; BLPOP l 0; BLMOVE l m LEFT LEFT 0; BZPOPMIN z 0; \
    BLMPOP 0 1 l LEFT; XREAD BLOCK 0 STREAMS x $; WAIT 0 10; WAIT 1 0; WAITAOF 1 0 0; MEMORY USAGE n; \
    MEMORY STATS; MEMORY DOCTOR; MEMORY PURGE; OBJECT ENCODING n; OBJECT FREQ n; DEBUG SLEEP 0; \
    DEBUG OBJECT n; DEBUG RELOAD; DEBUG JMAP; SCRIPT FLUSH; SCRIPT EXISTS a; FUNCTION LIST; FUNCTION STATS; \
    FUNCTION DUMP; FUNCTION FLUSH; SCRIPT KILL; FUNCTION KILL; BGSAVE; BGREWRITEAOF; SAVE; LASTSAVE; \
    COMMAND COUNT; COMMAND DOCS get; LATENCY RESET; LATENCY LATEST; SLOWLOG GET; SLOWLOG RESET; ACL WHOAMI; \
    ACL LIST; ROLE; TIME; ECHO a; PING; SELECT 1; SELECT 0; MOVE n 1; COPY n q DB 1 REPLACE; RENAME n q; \
    SORT l; CLUSTER INFO; CLUSTER NODES; CLUSTER SLOTS; CLUSTER COUNTKEYSINSLOT 1; CLUSTER GETKEYSINSLOT 1 2; \
    CLUSTER KEYSLOT a; READONLY; READWRITE; ASKING; UNWATCH; HELLO; HELLO 2; SUBSCRIBE c; PSUBSCRIBE c*; \
    UNSUBSCRIBE; PUNSUBSCRIBE; REPLICAOF NO ONE; MONITOR; FT.CREATE i ON HASH SCHEMA t TEXT; FT.SEARCH i a; \
    FT._LIST; FT.DROPINDEX i; FT.INFO i; HSET h t a; JSON.SET j $ {}; JSON.MGET j n $; RPUSH l 1; ZADD z 1 a; \
    XADD x * f v; TOUCH n q; EXISTS n; LOLWUT; SENTINEL masters; FAILOVER; MODULE LIST; PFCOUNT n; PFSELFTEST; \
    OBJECT HELP";

/// No command ends the connection or waits for ever in a transaction, whatever else goes on.
#[test]
fn every_command_in_a_transaction() {
    commands_in_transactions(4);
}

#[test]
#[ignore = "long, see the top"]
fn every_command_in_a_transaction_for_long() {
    commands_in_transactions(30);
}

fn commands_in_transactions(secs: u64) {
    let d = tmpdir("rv-exec");
    let s = go(Some(d.clone()), Fsync::EverySec, 6000);
    let stop = AtomicBool::new(false);
    let all: Vec<&str> = COMMANDS.split("; ").collect();
    rdb_common::thread::scope(|t| {
        for w in 0..8u64 {
            let (s, stop, all) = (&s, &stop, &all);
            t.spawn(move || {
                let mut r = Rng(w + 77);
                let mut i = w as usize * 13;
                while !stop.load(Relaxed) {
                    // each twice in a transaction, after a write and with another one
                    let x: Vec<&str> = all[i % all.len()].split(' ').collect();
                    let y: Vec<&str> = all[r.n(all.len() as u64) as usize].split(' ').collect();
                    i += 1;
                    let mut b = vec![];
                    let mut enc = |a: &[&str]| {
                        b.extend_from_slice(format!("*{}\r\n", a.len()).as_bytes());
                        for x in a {
                            b.extend_from_slice(format!("${}\r\n{x}\r\n", x.len()).as_bytes());
                        }
                    };
                    enc(&["MULTI"]);
                    enc(&["INCR", "n"]);
                    enc(&x);
                    enc(&["EVAL", "return redis.call('INCR','n')", "0"]);
                    enc(&y);
                    enc(&["EXEC"]);
                    enc(&["DISCARD"]);
                    // (who subscribed may send this too)
                    enc(&["PING", "end-mark"]);
                    std::thread::sleep(Duration::from_millis(15)); // (ports)
                    let mut c = TcpStream::connect(s.addr).unwrap();
                    c.set_read_timeout(Some(common::secs(15))).unwrap();
                    c.write_all(&b).unwrap();
                    let mut got = vec![];
                    let mut buf = [0; 65536];
                    while !got.windows(8).any(|w| w == b"end-mark") {
                        match c.read(&mut buf) {
                            Ok(0) => {
                                stop.store(true, Relaxed);
                                panic!("closed after {x:?} {y:?}: {}", String::from_utf8_lossy(&got))
                            }
                            Ok(n) => got.extend_from_slice(&buf[..n]),
                            Err(e) => {
                                stop.store(true, Relaxed);
                                panic!("no answer to {x:?} {y:?}, {e}: {}", String::from_utf8_lossy(&got))
                            }
                        }
                    }
                }
            });
        }
        t.spawn(|| {
            while !stop.load(Relaxed) {
                let _ = s.kv.rewrite(true);
                let _ = s.kv.dump();
            }
        });
        std::thread::sleep(Duration::from_secs(secs));
        stop.store(true, Relaxed);
    });
    std::thread::sleep(Duration::from_millis(100));
    let live = state(s.addr);
    s.stop();
    let s = go(Some(d.clone()), Fsync::EverySec, 6000);
    same("after transactions", &live, &state(s.addr));
    s.stop();
    let _ = std::fs::remove_dir_all(d);
}

/// Broken values of a client, and texts for `cjson` put together at random, end nothing but their command.
#[test]
fn hostile_values() {
    broken_values(6_000);
}

#[test]
#[ignore = "long, see the top"]
fn hostile_values_for_long() {
    broken_values(60_000);
}

/// Whether this is an answer of cjson, and not that of a failure inside of it.
fn of_cjson(said: &V) -> bool {
    let V::B(t) = said else { return false };
    let t = String::from_utf8_lossy(t);
    let errors = [
        "Expected ",
        "Found too many nested ",
        "Cannot serialise ",
        "JSON parser ",
    ];
    t == "fine" || errors.iter().any(|e| t.contains(e))
}

fn broken_values(rounds: u64) {
    let s = go(None, Fsync::No, 0);
    let mut c = Cli::new(s.addr);
    let mut r = Rng(5);
    // broken HLLs of every kind
    for n in 0..rounds {
        let mut v = b"HYLL".to_vec();
        v.push(if r.n(20) == 0 { r.n(3) as u8 } else { 1 });
        v.extend_from_slice(&[0; 11]);
        for _ in 0..r.n(12) {
            v.push([r.n(256) as u8, 0x7f, 0x40, 0xff, 0x80, 0x3f][r.n(6) as usize]);
        }
        v.truncate(r.n(30) as usize + 10);
        c.cmdb(&[b"SET", b"h", &v]);
        c.cmdb(&[b"PFADD", b"h", n.to_string().as_bytes(), b"x"]);
        c.cmdb(&[b"PFADD", b"h"]);
        if n % 10 == 0 {
            c.cmdb(&[b"PFCOUNT", b"h"]);
            c.cmdb(&[b"PFMERGE", b"g", b"h"]);
            c.cmdb(&[b"DEL", b"g"]);
        }
    }
    // cjson: pieces put together at random never end the server
    let bits: [&[u8]; 24] = [
        b"[",
        b"]",
        b"{",
        b"}",
        b"\"a\"",
        b":",
        b",",
        b"1",
        b"-",
        b"0x",
        b"1e5",
        b"nan",
        b"-inf",
        b"\"\\u00",
        b"\\ud83d\\ude00\"",
        b"\"\\",
        b"\"",
        b"\xff",
        b"\0",
        b"true",
        b"nul",
        b" ",
        b"1.",
        b"e",
    ];
    for _ in 0..rounds {
        let mut v = vec![];
        for _ in 0..r.n(14) {
            v.extend_from_slice(bits[r.n(24) as usize]);
        }
        let code = b"local ok, v = pcall(cjson.decode, ARGV[1]) if ok and type(v)=='table' then ok, v = pcall(cjson.encode, v) end return ok and 'fine' or tostring(v)";
        let said = c.cmdb(&[b"EVAL", code, b"0", &v]);
        // (a panic is an error for `pcall` too: it has to be one that cjson makes)
        assert!(of_cjson(&said), "{said:?} for {:?}", String::from_utf8_lossy(&v));
    }
    let deep = |n: usize| "[".repeat(n).into_bytes();
    for n in [999, 1000, 1001, 100_000, 5_000_000] {
        let code = b"cjson.decode_max_depth(2147483647) local ok, v = pcall(cjson.decode, ARGV[1]) return ok and 'fine' or tostring(v)";
        let said = c.cmdb(&[b"EVAL", code, b"0", &deep(n)]);
        assert!(said != b("fine") && of_cjson(&said), "{n}: {said:?}");
    }
    let ok = [&b"[".repeat(1000)[..], &b"]".repeat(1000)[..]].concat();
    assert_eq!(
        c.cmdb(&[b"EVAL", b"return tostring(pcall(cjson.decode, ARGV[1]))", b"0", &ok]),
        b("true")
    );
    assert_eq!(c.cmd(&["PING"]), V::S("PONG".into()));
    s.stop();
}

/// Two versions: `mixed_primary` of the one runs beside `mixed_replica` of the other, each with
/// `RV_PORT=<a file that both can write> cargo test -p rdb-kv --test races -- --ignored --exact <name>`.
#[test]
#[ignore = "needs a second version"]
fn mixed_primary() {
    let f = std::env::var("RV_PORT").unwrap();
    // (what an earlier run left would end this one at once)
    let _ = std::fs::remove_file(&f);
    let _ = std::fs::remove_file(format!("{f}.dir"));
    let d = tmpdir("rv-mixp");
    let s = go(Some(d.clone()), Fsync::EverySec, 6000);
    write(s.addr, 900, 300, true);
    std::fs::write(&f, s.addr.to_string()).unwrap();
    write(s.addr, 901, 5000, true);
    std::thread::sleep(Duration::from_millis(800));
    // leaves its files for the other version
    let live = state(s.addr);
    s.stop();
    let s = go(Some(d.clone()), Fsync::EverySec, 6000);
    same("own restart", &live, &state(s.addr));
    std::fs::write(&f, s.addr.to_string()).unwrap();
    std::fs::write(format!("{f}.dir"), d.to_str().unwrap()).unwrap();
    while Path::new(&f).exists() {
        std::thread::sleep(Duration::from_millis(50));
    }
    s.stop();
    let _ = std::fs::remove_dir_all(d);
}

/// See [`mixed_primary`].
#[test]
#[ignore = "needs a second version"]
fn mixed_replica() {
    let f = std::env::var("RV_PORT").unwrap();
    let addr = || {
        let t0 = Instant::now();
        loop {
            if let Ok(a) = std::fs::read_to_string(&f) {
                if let Ok(a) = a.parse::<SocketAddr>() {
                    return a;
                }
            }
            assert!(t0.elapsed() < secs(200));
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    let d = tmpdir("rv-mixr");
    let r = go(Some(d.clone()), Fsync::EverySec, 6000);
    let done = format!("{f}.dir");
    let mut n = 0;
    while !Path::new(&done).exists() {
        let link = follow(&r, addr());
        std::thread::sleep(Duration::from_millis(700));
        let _ = r.kv.rewrite(false);
        end(link);
        n += 1;
    }
    assert!(n > 0, "the other version had ended before this one began");
    let a = addr();
    let link = follow(&r, a);
    std::thread::sleep(Duration::from_millis(2500));
    assert!(r.kv.repl.linked.load(Relaxed));
    let live = state(a);
    same("replica of the other version", &live, &state(r.addr));
    end(link);
    r.stop();
    // the files of the other version
    let cp = tmpdir("rv-mixc");
    copy(Path::new(&std::fs::read_to_string(&done).unwrap()), &cp);
    let x = go(Some(cp.clone()), Fsync::EverySec, 6000);
    same("files of the other version", &live, &state(x.addr));
    x.stop();
    eprintln!("{n} links, {} keys agree", live.len());
    let _ = std::fs::remove_dir_all(d);
    let _ = std::fs::remove_dir_all(cp);
    let _ = std::fs::remove_file(&f);
    let _ = std::fs::remove_file(&done);
}
