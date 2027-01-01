//! The server over a socket, as a client sees it.
mod common;

use common::*;
use rdb_kv::aof::Fsync;
use rdb_kv::{Config, Server};
use std::io::{BufRead, Read, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[test]
fn strings_counters_and_expiry() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmd(&["PING"]), V::S("PONG".into()));
    assert_eq!(c.cmd(&["SET", "k", "v"]), V::S("OK".into()));
    assert_eq!(c.cmd(&["GET", "k"]), b("v"));
    assert_eq!(c.cmd(&["SET", "k", "w", "NX"]), V::Nil);
    assert_eq!(c.cmd(&["SET", "k", "w", "XX", "GET"]), b("v"));
    assert_eq!(c.cmd(&["INCR", "n"]), V::I(1));
    assert_eq!(c.cmd(&["INCRBY", "n", "41"]), V::I(42));
    assert_eq!(
        c.cmd(&["INCR", "k"]),
        V::E("ERR value is not an integer or out of range".into())
    );
    assert_eq!(c.cmd(&["INCRBYFLOAT", "f", "10.5"]), b("10.5"));
    assert_eq!(c.cmd(&["INCRBYFLOAT", "f", "0.1"]), b("10.6"));
    assert_eq!(c.cmd(&["SET", "t", "x", "PX", "1000"]), V::S("OK".into()));
    assert!(matches!(c.cmd(&["PTTL", "t"]), V::I(n) if n > 0 && n <= 1000));
    until("the key to end", || c.cmd(&["GET", "t"]) == V::Nil);
    assert_eq!(c.cmd(&["TTL", "t"]), V::I(-2));
    assert_eq!(c.cmd(&["MSET", "a", "1", "b", "2"]), V::S("OK".into()));
    assert_eq!(c.cmd(&["MGET", "a", "b", "zz"]), V::A(vec![b("1"), b("2"), V::Nil]));
    assert_eq!(c.cmd(&["GETRANGE", "k", "0", "-100"]), b("w"));
    assert_eq!(
        c.cmd(&["LPUSH", "k", "x"]),
        V::E("WRONGTYPE Operation against a key holding the wrong kind of value".into())
    );
    assert_eq!(
        c.cmd(&["NOSUCH", "a"]),
        V::E("ERR unknown command 'NOSUCH', with args beginning with: 'a' ".into())
    );
    assert_eq!(
        c.cmd(&["GET"]),
        V::E("ERR wrong number of arguments for 'get' command".into())
    );
    s.stop();
}

#[test]
fn aggregates_keep_redis_order() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["HSET", "h", "b", "1", "a", "2", "c", "3"]);
    c.cmd(&["HDEL", "h", "a"]);
    assert_eq!(c.cmd(&["HGETALL", "h"]), arr(&["b", "1", "c", "3"]));
    c.cmd(&["SADD", "s", "3", "1", "2"]);
    assert_eq!(c.cmd(&["SMEMBERS", "s"]), arr(&["1", "2", "3"]));
    c.cmd(&["SADD", "s", "x"]);
    assert_eq!(c.cmd(&["SMEMBERS", "s"]), arr(&["1", "2", "3", "x"]));
    c.cmd(&["ZADD", "z", "2", "b", "1", "a", "2", "c"]);
    assert_eq!(
        c.cmd(&["ZRANGE", "z", "0", "-1", "WITHSCORES"]),
        arr(&["a", "1", "b", "2", "c", "2"])
    );
    assert_eq!(
        c.cmd(&["ZRANGE", "z", "(1", "+inf", "BYSCORE", "LIMIT", "1", "1"]),
        arr(&["c"])
    );
    assert_eq!(c.cmd(&["ZREVRANK", "z", "a"]), V::I(2));
    assert_eq!(c.cmd(&["ZSCORE", "z", "b"]), b("2"));
    c.cmd(&["RPUSH", "l", "a", "b", "c", "b"]);
    assert_eq!(c.cmd(&["LREM", "l", "-1", "b"]), V::I(1));
    assert_eq!(c.cmd(&["LRANGE", "l", "0", "-1"]), arr(&["a", "b", "c"]));
    assert_eq!(c.cmd(&["LPOP", "l", "2"]), arr(&["a", "b"]));
    assert_eq!(c.cmd(&["RPOP", "l"]), b("c"));
    assert_eq!(c.cmd(&["EXISTS", "l"]), V::I(0));
    // RESP3: maps and doubles
    assert!(matches!(c.cmd(&["HELLO", "3"]), V::M(_)));
    assert_eq!(c.cmd(&["HGETALL", "h"]), V::M(vec![(b("b"), b("1")), (b("c"), b("3"))]));
    assert_eq!(c.cmd(&["ZSCORE", "z", "b"]), V::D("2".into()));
    s.stop();
}

#[test]
fn transactions_and_watch() {
    let s = start(None);
    let (mut a, mut b2) = (Cli::new(s.addr), Cli::new(s.addr));
    assert_eq!(a.cmd(&["MULTI"]), V::S("OK".into()));
    assert_eq!(a.cmd(&["INCR", "x"]), V::S("QUEUED".into()));
    assert_eq!(a.cmd(&["PING"]), V::S("QUEUED".into()));
    assert_eq!(a.cmd(&["INCR", "x"]), V::S("QUEUED".into()));
    assert_eq!(a.cmd(&["EXEC"]), V::A(vec![V::I(1), V::S("PONG".into()), V::I(2)]));
    a.cmd(&["WATCH", "x"]);
    b2.cmd(&["SET", "x", "10"]);
    a.cmd(&["MULTI"]);
    a.cmd(&["INCR", "x"]);
    assert_eq!(a.cmd(&["EXEC"]), V::NilArray);
    a.cmd(&["MULTI"]);
    assert_eq!(
        a.cmd(&["GET"]),
        V::E("ERR wrong number of arguments for 'get' command".into())
    );
    assert_eq!(
        a.cmd(&["EXEC"]),
        V::E("EXECABORT Transaction discarded because of previous errors.".into())
    );
    s.stop();
}

#[test]
fn blocked_pops_are_served_in_order() {
    let s = start(None);
    let addr = s.addr;
    let first = rdb_common::thread::spawn(move || Cli::new(addr).cmd(&["BLPOP", "q", "5"]));
    until_blocked(&s, 1);
    let second = rdb_common::thread::spawn(move || Cli::new(addr).cmd(&["BLPOP", "q", "5"]));
    until_blocked(&s, 2);
    let mut c = Cli::new(addr);
    c.cmd(&["RPUSH", "q", "one"]);
    assert_eq!(first.join().unwrap(), arr(&["q", "one"]));
    c.cmd(&["RPUSH", "q", "two"]);
    assert_eq!(second.join().unwrap(), arr(&["q", "two"]));
    let t = Instant::now();
    assert_eq!(c.cmd(&["BLPOP", "empty", "0.1"]), V::NilArray);
    assert!(t.elapsed() >= Duration::from_millis(100));
    s.stop();
}

#[test]
fn pubsub_and_keyspace_events() {
    let s = start(None);
    let mut sub = Cli::new(s.addr);
    assert_eq!(
        sub.cmd(&["SUBSCRIBE", "ch"]),
        V::A(vec![b("subscribe"), b("ch"), V::I(1)])
    );
    sub.cmd(&["PSUBSCRIBE", "__keyevent@0__:*"]);
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmd(&["PUBLISH", "ch", "hi"]), V::I(1));
    assert_eq!(sub.read(), arr(&["message", "ch", "hi"]));
    c.cmd(&["CONFIG", "SET", "notify-keyspace-events", "Ex"]);
    c.cmd(&["SET", "gone", "1", "PX", "10"]);
    assert_eq!(
        sub.read(),
        arr(&["pmessage", "__keyevent@0__:*", "__keyevent@0__:expired", "gone"])
    );
    assert_eq!(
        sub.cmd(&["GET", "x"]),
        V::E("ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context".into())
    );
    s.stop();
}

#[test]
fn streams_with_consumer_groups() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmd(&["XADD", "st", "1-1", "f", "v"]), b("1-1"));
    assert_eq!(
        c.cmd(&["XADD", "st", "1-1", "f", "v"]),
        V::E("ERR The ID specified in XADD is equal or smaller than the target stream top item".into())
    );
    assert_eq!(c.cmd(&["XADD", "st", "1-*", "f", "w"]), b("1-2"));
    assert_eq!(c.cmd(&["XGROUP", "CREATE", "st", "g", "0"]), V::S("OK".into()));
    let r = c.cmd(&["XREADGROUP", "GROUP", "g", "alice", "COUNT", "1", "STREAMS", "st", ">"]);
    assert_eq!(
        r,
        V::A(vec![V::A(vec![
            b("st"),
            V::A(vec![V::A(vec![b("1-1"), arr(&["f", "v"])])])
        ])])
    );
    let p = c.cmd(&["XPENDING", "st", "g"]);
    assert_eq!(
        p,
        V::A(vec![V::I(1), b("1-1"), b("1-1"), V::A(vec![arr(&["alice", "1"])])])
    );
    assert_eq!(c.cmd(&["XACK", "st", "g", "1-1"]), V::I(1));
    let r = c.cmd(&["XAUTOCLAIM", "st", "g", "bob", "0", "0"]);
    assert_eq!(r, V::A(vec![b("0-0"), V::A(vec![]), V::A(vec![])]));
    // a blocked XREAD with $ gets what is added after it
    let addr = s.addr;
    let waiter =
        rdb_common::thread::spawn(move || Cli::new(addr).cmd(&["XREAD", "BLOCK", "5000", "STREAMS", "st", "$"]));
    until_blocked(&s, 1);
    c.cmd(&["XADD", "st", "5-0", "k", "new"]);
    assert_eq!(
        waiter.join().unwrap(),
        V::A(vec![V::A(vec![
            b("st"),
            V::A(vec![V::A(vec![b("5-0"), arr(&["k", "new"])])])
        ])])
    );
    s.stop();
}

#[test]
fn long_streams_move_to_segment_files() {
    let d = tmpdir("spill");
    let start_small = || {
        Server::start(Config {
            addr: "127.0.0.1:0".into(),
            dir: Some(d.clone()),
            fsync: Fsync::Always,
            stream_memory: 2000,
            ..Default::default()
        })
        .unwrap()
    };
    let s = start_small();
    let mut c = Cli::new(s.addr);
    let n = 500;
    for i in 1..=n {
        c.cmd(&["XADD", "st", &format!("{i}-0"), "f", &format!("value-{i:04}"), "g", "x"]);
    }
    let files = || {
        std::fs::read_dir(d.join("streams"))
            .unwrap()
            .filter(|e| e.as_ref().unwrap().file_name().to_string_lossy().ends_with(".seg"))
            .count()
    };
    assert!(files() > 1, "no segment files");
    let entry = |i: u32| {
        V::A(vec![
            b(&format!("{i}-0")),
            arr(&["f", &format!("value-{i:04}"), "g", "x"]),
        ])
    };
    assert_eq!(c.cmd(&["XLEN", "st"]), V::I(n as i64));
    assert_eq!(c.cmd(&["XRANGE", "st", "1", "2"]), V::A(vec![entry(1), entry(2)]));
    assert_eq!(
        c.cmd(&["XREVRANGE", "st", "+", "-", "COUNT", "1"]),
        V::A(vec![entry(n)])
    );
    let V::A(all) = c.cmd(&["XRANGE", "st", "-", "+"]) else {
        panic!()
    };
    assert_eq!(all, (1..=n).map(entry).collect::<Vec<_>>());
    // deletes and trims reach the entries in files
    assert_eq!(c.cmd(&["XDEL", "st", "3-0", "4-0"]), V::I(2));
    assert_eq!(c.cmd(&["XRANGE", "st", "2", "5"]), V::A(vec![entry(2), entry(5)]));
    c.cmd(&["XGROUP", "CREATE", "st", "g", "0"]);
    let V::A(r) = c.cmd(&["XREADGROUP", "GROUP", "g", "c", "COUNT", "2", "STREAMS", "st", ">"]) else {
        panic!()
    };
    assert_eq!(r[0], V::A(vec![b("st"), V::A(vec![entry(1), entry(2)])]));
    assert_eq!(c.cmd(&["XTRIM", "st", "MINID", "100"]), V::I(97));
    assert_eq!(c.cmd(&["XLEN", "st"]), V::I(n as i64 - 99));
    // the files are a spill: a restart rebuilds the stream from the journal
    s.stop();
    let s = start_small();
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmd(&["XLEN", "st"]), V::I(n as i64 - 99));
    let V::A(all) = c.cmd(&["XRANGE", "st", "-", "+"]) else {
        panic!()
    };
    assert_eq!(all, (100..=n).map(entry).collect::<Vec<_>>());
    assert!(files() > 1, "no segment files after the restart");
    c.cmd(&["DEL", "st"]);
    assert_eq!(files(), 0);
    s.stop();
    let _ = std::fs::remove_dir_all(&d);
}

/// The masters know a node by the history of its records: a restart changes nothing about it, whether or not a snapshot
/// was written since it began.
#[test]
fn the_history_of_the_records_survives_a_restart() {
    let d = tmpdir("history");
    let known = |s: &Server| (s.kv.repl.id(), s.kv.repl.id2(), s.kv.repl.end());
    let mut was = None;
    for step in 0..4 {
        let s = start(Some(d.clone()));
        if let Some(was) = was {
            assert_eq!(known(&s), was, "step {step}");
        }
        let mut c = Cli::new(s.addr);
        c.cmd(&["INCR", "n"]);
        if step == 1 {
            s.kv.promote();
            c.cmd(&["INCR", "n"]);
        }
        if step == 2 {
            s.kv.rewrite(true).unwrap();
            c.cmd(&["INCR", "n"]);
        }
        was = Some(known(&s));
        s.stop();
    }
    assert!(was.is_some_and(|w| !w.1.is_empty() && w.0 != w.1));
    let _ = std::fs::remove_dir_all(d);
}

#[test]
fn the_journal_and_snapshots_survive_a_restart() {
    let d = tmpdir("restart");
    let s = start(Some(d.clone()));
    let mut c = Cli::new(s.addr);
    c.cmd(&["SET", "a", "1"]);
    c.cmd(&["HSET", "h", "f", "v"]);
    c.cmd(&["XADD", "st", "*", "f", "v"]);
    c.cmd(&["XGROUP", "CREATE", "st", "g", "0"]);
    c.cmd(&["XREADGROUP", "GROUP", "g", "c1", "STREAMS", "st", ">"]);
    c.cmd(&["SET", "e", "x", "EX", "1000"]);
    assert_eq!(c.cmd(&["SAVE"]), V::S("OK".into()));
    c.cmd(&["INCR", "a"]);
    c.cmd(&["MULTI"]);
    c.cmd(&["RPUSH", "l", "x"]);
    c.cmd(&["SADD", "s", "m"]);
    c.cmd(&["EXEC"]);
    s.stop();
    let s = start(Some(d.clone()));
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmd(&["GET", "a"]), b("2"));
    assert_eq!(c.cmd(&["HGET", "h", "f"]), b("v"));
    assert_eq!(c.cmd(&["LRANGE", "l", "0", "-1"]), arr(&["x"]));
    assert_eq!(c.cmd(&["SMEMBERS", "s"]), arr(&["m"]));
    assert!(matches!(c.cmd(&["TTL", "e"]), V::I(t) if t > 990));
    assert!(matches!(c.cmd(&["XPENDING", "st", "g"]), V::A(v) if v[0] == V::I(1)));
    s.stop();
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn memory_limit_evicts_or_refuses() {
    let cfg = Config {
        addr: "127.0.0.1:0".into(),
        maxmemory: 200_000,
        ..Default::default()
    };
    let s = Server::start(cfg).unwrap();
    let mut c = Cli::new(s.addr);
    let big = "x".repeat(1000);
    let mut refused = false;
    for i in 0..1000 {
        if let V::E(e) = c.cmd(&["SET", &format!("k{i}"), &big]) {
            assert!(e.starts_with("OOM"), "{e}");
            refused = true;
            break;
        }
    }
    assert!(refused);
    c.cmd(&["CONFIG", "SET", "maxmemory-policy", "allkeys-lru"]);
    for i in 0..1000 {
        assert_eq!(c.cmd(&["SET", &format!("n{i}"), &big]), V::S("OK".into()));
    }
    assert!(matches!(c.cmd(&["DBSIZE"]), V::I(n) if n < 1000));
    s.stop();
}

#[test]
fn passwords_are_checked() {
    let auth: Arc<rdb_kv::AuthFn> = Arc::new(|u: &str, p: &str| (u == "elastic" && p == "secret").then_some(true));
    let cfg = Config {
        addr: "127.0.0.1:0".into(),
        auth: Some(auth),
        ..Default::default()
    };
    let s = Server::start(cfg).unwrap();
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmd(&["GET", "a"]), V::E("NOAUTH Authentication required.".into()));
    assert_eq!(
        c.cmd(&["AUTH", "wrong"]),
        V::E("WRONGPASS invalid username-password pair or user is disabled.".into())
    );
    assert_eq!(c.cmd(&["AUTH", "secret"]), V::S("OK".into()));
    assert_eq!(c.cmd(&["GET", "a"]), V::Nil);
    s.stop();
}

#[test]
fn scan_returns_every_key_once_the_cursor_ends() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    for i in 0..500 {
        c.cmd(&["SET", &format!("k{i}"), "v"]);
    }
    let mut seen = std::collections::HashSet::new();
    let mut cur = "0".to_string();
    loop {
        let V::A(r) = c.cmd(&["SCAN", &cur, "COUNT", "37"]) else {
            panic!()
        };
        let V::B(next) = &r[0] else { panic!() };
        let V::A(keys) = &r[1] else { panic!() };
        for k in keys {
            if let V::B(k) = k {
                seen.insert(k.clone());
            }
        }
        cur = String::from_utf8(next.clone()).unwrap();
        if cur == "0" {
            break;
        }
    }
    assert_eq!(seen.len(), 500);
    s.stop();
}

/// Until so many clients of this server wait.
fn until_blocked(s: &Server, n: usize) {
    let mut c = Cli::new(s.addr);
    let line = format!("blocked_clients:{n}\r");
    until(&line, || match c.cmd(&["INFO", "clients"]) {
        V::B(t) => String::from_utf8_lossy(&t).contains(&line),
        _ => false,
    });
}

fn until(what: &str, mut f: impl FnMut() -> bool) {
    let t0 = Instant::now();
    while !f() {
        assert!(t0.elapsed() < secs(20), "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_replica_follows_its_primary_and_takes_over() {
    let (dp, dr) = (tmpdir("primary"), tmpdir("replica"));
    let p = start(Some(dp.clone()));
    let r = start(Some(dr.clone()));
    let mut cp = Cli::new(p.addr);
    let mut cr = Cli::new(r.addr);
    cp.cmd(&["SET", "before", "1"]);
    cp.cmd(&["XADD", "st", "1-1", "f", "v"]);
    cp.cmd(&["XGROUP", "CREATE", "st", "g", "0"]);
    // the replica takes the keys there are, then each write
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let follow = |stop: Arc<std::sync::atomic::AtomicBool>| {
        let (kv, addr) = (r.kv.clone(), p.addr.to_string());
        rdb_common::thread::spawn(move || kv.replicate(addr, None, stop))
    };
    let t = follow(stop.clone());
    until("the full sync", || cr.cmd(&["GET", "before"]) == b("1"));
    for i in 0..200 {
        cp.cmd(&["INCR", "n"]);
        cp.cmd(&["RPUSH", "l", &i.to_string()]);
    }
    cp.cmd(&["MULTI"]);
    cp.cmd(&["HSET", "h", "a", "1"]);
    cp.cmd(&["EXPIRE", "h", "1000"]);
    cp.cmd(&["EXEC"]);
    cp.cmd(&["XREADGROUP", "GROUP", "g", "c", "STREAMS", "st", ">"]);
    assert_eq!(cp.cmd(&["WAIT", "1", "5000"]), V::I(1));
    assert_eq!(cr.cmd(&["GET", "n"]), b("200"));
    assert_eq!(cr.cmd(&["LLEN", "l"]), V::I(200));
    assert!(matches!(cr.cmd(&["TTL", "h"]), V::I(t) if t > 990));
    assert!(matches!(cr.cmd(&["XPENDING", "st", "g"]), V::A(v) if v[0] == V::I(1)));
    assert_eq!(
        cr.cmd(&["SET", "x", "1"]),
        V::E("READONLY You can't write against a read only replica.".into())
    );
    // a short break: the replica continues from the backlog
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    t.join().unwrap();
    cp.cmd(&["SET", "during", "2"]);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let t = follow(stop.clone());
    until("the records of the break", || cr.cmd(&["GET", "during"]) == b("2"));
    assert_eq!(cr.cmd(&["GET", "n"]), b("200"));
    // the primary goes, the replica becomes the primary and takes writes
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    t.join().unwrap();
    p.stop();
    r.kv.promote();
    assert_eq!(cr.cmd(&["INCR", "n"]), V::I(201));
    // and keeps them over a restart, with the offset of replication
    let offset = |c: &mut Cli| {
        let t = match c.cmd(&["INFO", "replication"]) {
            V::B(b) => String::from_utf8(b).unwrap(),
            V::D(s) => s,
            o => panic!("{o:?}"),
        };
        t.lines()
            .find_map(|l| l.strip_prefix("master_repl_offset:"))
            .unwrap()
            .trim()
            .parse::<u64>()
            .unwrap()
    };
    let before = offset(&mut cr);
    assert!(before > 0);
    r.stop();
    let r = start(Some(dr.clone()));
    let mut cr = Cli::new(r.addr);
    assert_eq!(offset(&mut cr), before);
    assert_eq!(cr.cmd(&["GET", "n"]), b("201"));
    assert_eq!(cr.cmd(&["LLEN", "l"]), V::I(200));
    r.stop();
    let _ = std::fs::remove_dir_all(&dp);
    let _ = std::fs::remove_dir_all(&dr);
}

#[test]
fn lua_scripts_and_functions_run_atomically_and_survive_a_restart() {
    let d = tmpdir("lua");
    let s = start(Some(d.clone()));
    let mut c = Cli::new(s.addr);
    let inc = "local v = redis.call('INCRBY', KEYS[1], ARGV[1]) redis.call('RPUSH', KEYS[2], v) return v";
    assert_eq!(c.cmd(&["EVAL", inc, "2", "n", "log", "5"]), V::I(5));
    let sha = match c.cmd(&["SCRIPT", "LOAD", inc]) {
        V::B(x) => String::from_utf8(x).unwrap(),
        v => panic!("{v:?}"),
    };
    assert_eq!(c.cmd(&["EVALSHA", &sha, "2", "n", "log", "2"]), V::I(7));
    assert_eq!(c.cmd(&["LRANGE", "log", "0", "-1"]), arr(&["5", "7"]));
    // errors of commands, pcall, the sandbox, read-only scripts
    assert!(
        matches!(c.cmd(&["EVAL", "return redis.call('LPUSH', KEYS[1])", "1", "x"]), V::E(e) if e.contains("Wrong number of args"))
    );
    assert_eq!(
        c.cmd(&[
            "EVAL",
            "local r = redis.pcall('INCR', KEYS[1]) return r['err']",
            "1",
            "log"
        ]),
        b("WRONGTYPE Operation against a key holding the wrong kind of value")
    );
    assert!(matches!(c.cmd(&["EVAL", "x = 1", "0"]), V::E(e) if e.contains("readonly table")));
    assert!(
        matches!(c.cmd(&["EVAL_RO", "return redis.call('SET', 'a', 1)", "0"]), V::E(e) if e.contains("read-only scripts"))
    );
    assert_eq!(
        c.cmd(&[
            "EVAL",
            "return cjson.encode(cjson.decode(ARGV[1]))",
            "0",
            "[1,2,{\"a\":\"b\"}]"
        ]),
        b("[1,2,{\"a\":\"b\"}]")
    );
    assert_eq!(
        c.cmd(&["EVAL", "return cmsgpack.unpack(cmsgpack.pack({1,2,3}))[3]", "0"]),
        V::I(3)
    );
    assert_eq!(c.cmd(&["EVAL", "return bit.band(0xff, 0x0f)", "0"]), V::I(15));
    let lib = "#!lua name=counters\nredis.register_function('bump', function(keys, args) return redis.call('INCR', keys[1]) end)\nredis.register_function{function_name='peek', callback=function(keys) return redis.call('GET', keys[1]) end, flags={'no-writes'}}";
    assert_eq!(c.cmd(&["FUNCTION", "LOAD", lib]), b("counters"));
    assert_eq!(c.cmd(&["FCALL", "bump", "1", "f"]), V::I(1));
    assert_eq!(c.cmd(&["FCALL_RO", "PEEK", "1", "f"]), b("1"));
    assert!(matches!(c.cmd(&["FCALL_RO", "bump", "1", "f"]), V::E(e) if e.contains("write flag")));
    // SORT, also from a script
    c.cmd(&["RPUSH", "nums", "3", "1", "2"]);
    c.cmd(&["SET", "w_1", "30"]);
    c.cmd(&["SET", "w_2", "10"]);
    c.cmd(&["SET", "w_3", "20"]);
    assert_eq!(
        c.cmd(&["SORT", "nums", "BY", "w_*", "GET", "#", "GET", "w_*"]),
        arr(&["2", "10", "3", "20", "1", "30"])
    );
    assert_eq!(
        c.cmd(&["EVAL", "return redis.call('SORT', KEYS[1], 'DESC')", "1", "nums"]),
        arr(&["3", "2", "1"])
    );
    s.stop();
    // the library is in the journal; the scripts' writes are there as their effects
    let s = start(Some(d.clone()));
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmd(&["GET", "n"]), b("7"));
    assert_eq!(c.cmd(&["FCALL", "bump", "1", "f"]), V::I(2));
    assert!(matches!(c.cmd(&["EVALSHA", &sha, "0"]), V::E(e) if e.starts_with("NOSCRIPT")));
    s.stop();
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn databases_move_swap_dump_and_restore_survive_a_restart() {
    let d = tmpdir("dbs");
    let s = start(Some(d.clone()));
    let mut c = Cli::new(s.addr);
    c.cmd(&["SET", "k", "zero"]);
    assert_eq!(c.cmd(&["SELECT", "3"]), V::S("OK".into()));
    assert_eq!(c.cmd(&["GET", "k"]), V::Nil);
    c.cmd(&["SET", "k", "three"]);
    c.cmd(&["RPUSH", "l", "a", "b"]);
    assert_eq!(c.cmd(&["DBSIZE"]), V::I(2));
    match c.cmd(&["KEYS", "*"]) {
        V::A(mut v) => {
            v.sort_by_key(|x| format!("{x:?}"));
            assert_eq!(V::A(v), arr(&["k", "l"]));
        }
        x => panic!("{x:?}"),
    }
    assert_eq!(c.cmd(&["MOVE", "l", "5"]), V::I(1));
    assert_eq!(c.cmd(&["EXISTS", "l"]), V::I(0));
    let dump = match c.cmd(&["DUMP", "k"]) {
        V::B(x) => x,
        x => panic!("{x:?}"),
    };
    assert!(matches!(c.cmd(&["RESTORE", "k2", "0", "junk-payload"]), V::E(e) if e.contains("checksum")));
    // RESTORE with the binary payload
    let mut o = b"*4\r\n$7\r\nRESTORE\r\n$2\r\nk3\r\n$1\r\n0\r\n".to_vec();
    o.extend_from_slice(format!("${}\r\n", dump.len()).as_bytes());
    o.extend_from_slice(&dump);
    o.extend_from_slice(b"\r\n");
    c.w.write_all(&o).unwrap();
    assert_eq!(c.read(), V::S("OK".into()));
    assert_eq!(c.cmd(&["GET", "k3"]), b("three"));
    assert_eq!(c.cmd(&["SWAPDB", "0", "3"]), V::S("OK".into()));
    assert_eq!(c.cmd(&["GET", "k"]), b("zero"));
    c.cmd(&["SELECT", "0"]);
    assert_eq!(c.cmd(&["GET", "k"]), b("three"));
    s.stop();
    let s = start(Some(d.clone()));
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmd(&["GET", "k3"]), b("three"));
    c.cmd(&["SELECT", "5"]);
    assert_eq!(c.cmd(&["LRANGE", "l", "0", "-1"]), arr(&["a", "b"]));
    c.cmd(&["SELECT", "3"]);
    assert_eq!(c.cmd(&["GET", "k"]), b("zero"));
    s.stop();
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn json_documents_and_search_indexes_survive_a_restart() {
    let d = tmpdir("ftjson");
    let s = start(Some(d.clone()));
    let mut c = Cli::new(s.addr);
    assert_eq!(
        c.cmd(&["JSON.SET", "doc:1", "$", r#"{"name":"Alice","tags":["x"],"n":1}"#]),
        V::S("OK".into())
    );
    assert_eq!(c.cmd(&["JSON.NUMINCRBY", "doc:1", "$.n", "2"]), b("[3]"));
    assert_eq!(
        c.cmd(&["JSON.ARRAPPEND", "doc:1", "$.tags", r#""y""#]),
        V::A(vec![V::I(2)])
    );
    assert_eq!(
        c.cmd(&[
            "FT.CREATE",
            "people",
            "ON",
            "HASH",
            "PREFIX",
            "1",
            "p:",
            "SCHEMA",
            "name",
            "TEXT",
            "age",
            "NUMERIC"
        ]),
        V::S("OK".into())
    );
    c.cmd(&["HSET", "p:1", "name", "running dogs", "age", "30"]);
    c.cmd(&["HSET", "p:2", "name", "a cat", "age", "5"]);
    assert_eq!(
        c.cmd(&["FT.SEARCH", "people", "run", "NOCONTENT"]),
        V::A(vec![V::I(1), b("p:1")])
    );
    assert_eq!(
        c.cmd(&["FT.SEARCH", "people", "@age:[0 10]", "NOCONTENT"]),
        V::A(vec![V::I(1), b("p:2")])
    );
    s.stop();
    let s = start(Some(d.clone()));
    let mut c = Cli::new(s.addr);
    assert_eq!(
        c.cmd(&["JSON.GET", "doc:1"]),
        b(r#"{"name":"Alice","tags":["x","y"],"n":3}"#)
    );
    assert_eq!(c.cmd(&["TYPE", "doc:1"]), V::S("ReJSON-RL".into()));
    assert_eq!(
        c.cmd(&["FT.SEARCH", "people", "dog", "NOCONTENT"]),
        V::A(vec![V::I(1), b("p:1")])
    );
    c.cmd(&["FLUSHALL"]);
    assert!(matches!(c.cmd(&["FT.SEARCH", "people", "*"]), V::E(e) if e.contains("no such index")));
    s.stop();
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn search_follows_writes_deletes_expiry_and_transactions() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let ids = |c: &mut Cli, q: &str| c.cmd(&["FT.SEARCH", "i", q, "NOCONTENT", "SORTBY", "n"]);
    c.cmd(&[
        "FT.CREATE",
        "i",
        "ON",
        "HASH",
        "PREFIX",
        "1",
        "d:",
        "SCHEMA",
        "t",
        "TEXT",
        "g",
        "TAG",
        "n",
        "NUMERIC",
        "SORTABLE",
    ]);
    for i in 0..50 {
        c.cmd(&[
            "HSET",
            &format!("d:{i}"),
            "t",
            if i % 2 == 0 { "red apple" } else { "green pear" },
            "g",
            &format!("g{}", i % 5),
            "n",
            &i.to_string(),
        ]);
    }
    let count = |c: &mut Cli, q: &str| match c.cmd(&["FT.SEARCH", "i", q, "LIMIT", "0", "0"]) {
        V::A(v) => v[0].clone(),
        x => panic!("{x:?}"),
    };
    assert_eq!(count(&mut c, "apple"), V::I(25));
    assert_eq!(count(&mut c, "@g:{g1}"), V::I(10));
    assert_eq!(count(&mut c, "@n:[10 19]"), V::I(10));
    assert_eq!(count(&mut c, "@n:[-0 0]"), V::I(1));
    // (a write, a delete, an expiry are seen by the next query)
    c.cmd(&["HSET", "d:1", "t", "apple"]);
    c.cmd(&["DEL", "d:2"]);
    c.cmd(&["PEXPIRE", "d:4", "1"]);
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert_eq!(count(&mut c, "apple"), V::I(24));
    assert_eq!(
        ids(&mut c, "@n:[0 4]"),
        V::A(vec![V::I(3), b("d:0"), b("d:1"), b("d:3")])
    );
    // (inside MULTI the search sees the transaction's own write)
    c.cmd(&["MULTI"]);
    c.cmd(&["HSET", "d:100", "t", "apple", "n", "100"]);
    c.cmd(&["FT.SEARCH", "i", "@n:[100 100]", "NOCONTENT"]);
    assert_eq!(c.cmd(&["EXEC"]), V::A(vec![V::I(2), V::A(vec![V::I(1), b("d:100")])]));
    // (a key that stops being a document leaves; a new prefix-less key is not one)
    c.cmd(&["HSET", "d:3", "n", "not-a-number"]);
    c.cmd(&["HSET", "x:1", "t", "apple"]);
    assert_eq!(count(&mut c, "green"), V::I(23));
    s.stop();
}

#[test]
fn shards_move_clients_and_a_proxy_routes_them() {
    use rdb_kv::cluster::{Node, Shard, View};
    let (sa, sb, p) = (start(None), start(None), start(None));
    let node = |id: &str, s: &Server| Node {
        id: id.into(),
        host: "127.0.0.1".into(),
        port: s.addr.port(),
        offset: 0,
    };
    let view = |me: &str| View {
        shards: vec![
            Shard {
                slots: vec![(0, 8191)],
                primary: Some(node("a", &sa)),
                replicas: vec![],
            },
            Shard {
                slots: vec![(8192, 16383)],
                primary: Some(node("b", &sb)),
                replicas: vec![],
            },
        ],
        me: me.into(),
        epoch: 1,
        extra: vec![node("p", &p)],
    };
    sa.kv.set_cluster(Some(view("a")));
    sb.kv.set_cluster(Some(view("b")));
    p.kv.proxy.store(true, std::sync::atomic::Ordering::Relaxed);
    p.kv.set_cluster(Some(view("p")));
    // ("foo" is in slot 12182: shard b)
    let mut ca = Cli::new(sa.addr);
    // (a key of another database would be in the slot of the name it is stored under)
    ca.cmd(&["SET", "bar", "1"]);
    for c in [
        &["MOVE", "bar", "1"][..],
        &["SWAPDB", "0", "1"],
        &["COPY", "bar", "bar", "DB", "1"],
        &["EVAL", "return redis.call('select', 1)", "0"],
    ] {
        assert!(matches!(ca.cmd(c), V::E(e) if e.contains("in cluster mode")), "{c:?}");
    }
    assert_eq!(ca.cmd(&["DEL", "bar"]), V::I(1));
    assert_eq!(
        ca.cmd(&["SET", "foo", "1"]),
        V::E(format!("MOVED 12182 127.0.0.1:{}", sb.addr.port()))
    );
    assert!(matches!(ca.cmd(&["MSET", "foo", "1", "bar", "2"]), V::E(e) if e.starts_with("CROSSSLOT")));
    let mut cp = Cli::new(p.addr);
    assert_eq!(cp.cmd(&["SET", "foo", "1"]), V::S("OK".into()));
    assert_eq!(Cli::new(sb.addr).cmd(&["GET", "foo"]), b("1"));
    // (one command with keys of both shards, split by the proxy)
    assert_eq!(cp.cmd(&["MSET", "a1", "x", "b1", "y", "c1", "z"]), V::S("OK".into()));
    assert_eq!(
        cp.cmd(&["MGET", "c1", "nokey", "a1", "b1"]),
        V::A(vec![b("z"), V::Nil, b("x"), b("y")])
    );
    assert_eq!(cp.cmd(&["DBSIZE"]), V::I(4));
    assert_eq!(cp.cmd(&["DEL", "a1", "b1", "c1", "nokey"]), V::I(3));
    // a transaction on the slot of its keys
    assert_eq!(cp.cmd(&["MULTI"]), V::S("OK".into()));
    assert_eq!(cp.cmd(&["SET", "{u}x", "1"]), V::S("QUEUED".into()));
    assert_eq!(cp.cmd(&["INCR", "{u}x"]), V::S("QUEUED".into()));
    assert_eq!(cp.cmd(&["EXEC"]), V::A(vec![V::S("OK".into()), V::I(2)]));
    // a blocked pop waits on the shard and is served by a push through the proxy
    let addr = p.addr;
    let t = rdb_common::thread::spawn(move || Cli::new(addr).cmd(&["BLPOP", "q", "5"]));
    let mine = |s: &&Server| matches!(Cli::new(s.addr).cmd(&["LLEN", "q"]), V::I(_));
    until_blocked([&sa, &sb].into_iter().find(mine).unwrap(), 1);
    assert_eq!(cp.cmd(&["RPUSH", "q", "job"]), V::I(1));
    assert_eq!(t.join().unwrap(), arr(&["q", "job"]));
    // a message published on a shard reaches a subscriber of the proxy
    let mut sub = Cli::new(p.addr);
    sub.cmd(&["SUBSCRIBE", "news"]);
    std::thread::sleep(Duration::from_millis(100));
    Cli::new(sa.addr).cmd(&["PUBLISH", "news", "hi"]);
    assert_eq!(sub.read(), arr(&["message", "news", "hi"]));
    // a script runs on the shard of its keys, and only there
    let set = "return redis.call('SET', KEYS[1], ARGV[1])";
    for k in ["foo", "bar"] {
        assert_eq!(cp.cmd(&["EVAL", set, "1", k, "s"]), V::S("OK".into()));
        assert_eq!(cp.cmd(&["GET", k]), b("s"));
    }
    assert!(matches!(ca.cmd(&["EVAL", set, "1", "foo", "s"]), V::E(e) if e.starts_with("MOVED 12182")));
    assert!(matches!(ca.cmd(&["EVAL", set, "2", "foo", "bar"]), V::E(e) if e.starts_with("CROSSSLOT")));
    assert!(matches!(
        ca.cmd(&["EVAL", "return redis.call('SET', 'foo', 'x')", "0"]),
        V::E(_)
    ));
    assert_eq!(cp.cmd(&["GET", "foo"]), b("s"));
    // a user who may only read gets no further with a script inside a transaction
    let r = Server::start(Config {
        addr: "127.0.0.1:0".into(),
        auth: Some(Arc::new(|_: &str, p: &str| (p == "secret").then_some(false))),
        ..Default::default()
    })
    .unwrap();
    r.kv.proxy.store(true, std::sync::atomic::Ordering::Relaxed);
    r.kv.set_cluster(Some(view("r")));
    let mut cr = Cli::new(r.addr);
    cr.cmd(&["AUTH", "reader", "secret"]);
    let write = "return redis.call('SET', KEYS[1], 'reader')";
    let read = "return redis.call('GET', KEYS[1])";
    for (script, want) in [(write, None), (read, Some(b("s")))] {
        cr.cmd(&["MULTI"]);
        assert_eq!(cr.cmd(&["EVAL", script, "1", "foo"]), V::S("QUEUED".into()));
        match (cr.cmd(&["EXEC"]), want) {
            (V::A(l), Some(w)) => assert_eq!(l, vec![w]),
            (V::A(l), None) => assert!(matches!(l[..], [V::E(_)]), "{l:?}"),
            (o, _) => panic!("{o:?}"),
        }
    }
    r.stop();
    assert_eq!(cp.cmd(&["GET", "foo"]), b("s"));
    // a client that goes while it waits takes nothing with it
    let mut gone = Cli::new(p.addr);
    gone.send(&["BLPOP", "q2", "0"]);
    std::thread::sleep(Duration::from_millis(200));
    drop(gone);
    std::thread::sleep(Duration::from_millis(900));
    assert_eq!(cp.cmd(&["RPUSH", "q2", "job"]), V::I(1));
    assert_eq!(cp.cmd(&["LPOP", "q2"]), b("job"));
    // slots of this node are not cleared for a copy, those of another shard are
    assert!(matches!(ca.cmd(&["RYNTAR.CLEARSLOTS", "0", "100"]), V::E(_)));
    assert!(matches!(ca.cmd(&["RYNTAR.CLEARSLOTS", "9000", "9100"]), V::I(0)));
    assert_eq!(cp.cmd(&["FLUSHALL"]), V::S("OK".into()));
    assert_eq!(cp.cmd(&["DBSIZE"]), V::I(0));
}

#[test]
fn a_primary_without_a_lease_takes_no_writes() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let ms = || std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap().as_millis() as u64;
    let t = Duration::from_millis(400);
    // (long enough for a slow machine; what comes next ends it)
    let long = Duration::from_secs(60);
    s.kv.grant(Instant::now(), ms(), long);
    assert_eq!(c.cmd(&["SET", "a", "1"]), V::S("OK".into()));
    s.kv.grant(Instant::now(), ms(), t);
    std::thread::sleep(t);
    assert!(matches!(c.cmd(&["SET", "a", "2"]), V::E(e) if e.starts_with("CLUSTERDOWN")));
    assert!(matches!(
        c.cmd(&["EVAL", "return redis.call('SET', 'a', '3')", "0"]),
        V::E(_)
    ));
    assert_eq!(c.cmd(&["GET", "a"]), b("1"));
    // (an answer that comes long after the question gives nothing)
    s.kv.grant(Instant::now() - t, ms() - 400, t);
    assert!(matches!(c.cmd(&["SET", "a", "2"]), V::E(_)));
    s.kv.grant(Instant::now(), ms(), long);
    assert_eq!(c.cmd(&["SET", "a", "2"]), V::S("OK".into()));
    s.stop();
}

#[test]
fn json_documents_stay_as_shallow_as_they_can_be_read_again() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let deep = |n: usize| format!("{}{}", "[".repeat(n), "]".repeat(n));
    assert_eq!(
        c.cmd(&["JSON.SET", "j", "$", &format!("{{\"a\":{}}}", deep(100))]),
        V::S("OK".into())
    );
    let inner = format!("$.a{}", "[0]".repeat(99));
    assert!(matches!(c.cmd(&["JSON.SET", "j", &inner, &deep(60)]), V::E(_)));
    assert!(matches!(c.cmd(&["JSON.ARRAPPEND", "j", &inner, &deep(60)]), V::E(_)));
    assert!(matches!(
        c.cmd(&["JSON.ARRINSERT", "j", &inner, "0", &deep(60)]),
        V::E(_)
    ));
    assert!(matches!(c.cmd(&["JSON.MERGE", "j", &inner, &deep(60)]), V::E(_)));
    assert_eq!(c.cmd(&["JSON.ARRAPPEND", "j", &inner, &deep(20)]), V::A(vec![V::I(1)]));
    let V::B(d) = c.cmd(&["DUMP", "j"]) else { panic!() };
    assert!(!d.is_empty());
    s.stop();
}

#[test]
fn every_node_answers_as_a_sentinel() {
    use rdb_kv::sentinel::{Addr, View};
    let s = start(None);
    let ad = |id: &str, port: u16| Addr {
        id: id.into(),
        host: "127.0.0.1".into(),
        port,
    };
    s.kv.set_sentinel(Some(View {
        name: "ryntar".into(),
        primary: Some(ad("a", 7001)),
        replicas: vec![ad("b", 7002)],
        sentinels: vec![ad("a", 7001), ad("b", 7002)],
        me: "a".into(),
        epoch: 1,
    }));
    let mut c = Cli::new(s.addr);
    assert_eq!(
        c.cmd(&["SENTINEL", "get-master-addr-by-name", "ryntar"]),
        arr(&["127.0.0.1", "7001"])
    );
    assert_eq!(c.cmd(&["SENTINEL", "get-master-addr-by-name", "other"]), V::NilArray);
    assert!(matches!(c.cmd(&["SENTINEL", "replicas", "ryntar"]), V::A(r) if r.len() == 1));
    let wrong = |n: &str| V::E(format!("ERR wrong number of arguments for 'sentinel|{n}' command"));
    assert_eq!(c.cmd(&["SENTINEL", "MASTER"]), wrong("master"));
    assert_eq!(c.cmd(&["SENTINEL", "PRIMARY"]), wrong("primary"));
    let quorum = &["SENTINEL", "CKQUORUM", "ryntar"];
    assert!(matches!(c.cmd(quorum), V::S(t) if t.starts_with("OK 2 usable")));
    // (no majority of the masters answers this node)
    s.kv.majority.store(false, std::sync::atomic::Ordering::Relaxed);
    assert!(matches!(c.cmd(quorum), V::E(t) if t.starts_with("NOQUORUM 2 usable")));
    for name in [
        "SENTINEL", "MEMORY", "PUBSUB", "COMMAND", "SLOWLOG", "CONFIG", "CLIENT", "SCRIPT",
    ] {
        let V::A(lines) = c.cmd(&[name, "HELP"]) else {
            panic!("{name}")
        };
        assert!(lines.len() > 2, "{name}");
    }
    let mut sub = Cli::new(s.addr);
    sub.cmd(&["SUBSCRIBE", "+switch-master"]);
    std::thread::sleep(Duration::from_millis(100));
    s.kv.set_sentinel(Some(View {
        name: "ryntar".into(),
        primary: Some(ad("b", 7002)),
        replicas: vec![ad("a", 7001)],
        sentinels: vec![ad("a", 7001), ad("b", 7002)],
        me: "a".into(),
        epoch: 2,
    }));
    assert_eq!(
        sub.read(),
        arr(&["message", "+switch-master", "ryntar 127.0.0.1 7001 127.0.0.1 7002"])
    );
    s.stop();
}

#[test]
fn hostile_commands_get_errors_and_the_server_goes_on() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let err = |v: V, what: &str| assert!(matches!(v, V::E(_)), "{what}: {v:?}");
    let ok = |v: V, what: &str| assert!(!matches!(v, V::E(_)), "{what}: {v:?}");
    // JSONPath filters
    let nested = |n: usize| format!("$[?{}1==1{}]", "(".repeat(n), ")".repeat(n));
    err(c.cmd(&["JSON.GET", "x", &nested(100_000)]), "nested filter");
    err(
        c.cmd(&["JSON.GET", "x", &format!("$[?(1==1{})]", "&&1==1".repeat(100_000))]),
        "long filter",
    );
    ok(c.cmd(&["JSON.SET", "j", "$", "[1,2]"]), "JSON.SET");
    ok(c.cmd(&["JSON.GET", "j", &nested(20)]), "a filter of a usual depth");
    // queries
    ok(
        c.cmd(&[
            "FT.CREATE",
            "i",
            "ON",
            "HASH",
            "SCHEMA",
            "t",
            "TEXT",
            "n",
            "NUMERIC",
            "SORTABLE",
        ]),
        "FT.CREATE",
    );
    for i in 0..60 {
        let k = format!("d{i}");
        if i % 2 == 0 {
            c.cmd(&["HSET", &k, "t", "foo bar"]);
        } else {
            c.cmd(&["HSET", &k, "n", if i % 3 == 0 { "9" } else { "5x" }]);
        }
    }
    for q in [
        "(".repeat(200_000),
        format!("{}foo", "-".repeat(200_000)),
        format!("{}foo", "@t:".repeat(200_000)),
    ] {
        err(c.cmd(&["FT.SEARCH", "i", &q]), "nested query");
    }
    ok(c.cmd(&["FT.SEARCH", "i", "((((foo))))"]), "nested query");
    ok(c.cmd(&["FT.SEARCH", "i", "~foo"]), "documents without text");
    ok(
        c.cmd(&["FT.AGGREGATE", "i", "*", "LOAD", "1", "@n", "SORTBY", "2", "@n", "ASC"]),
        "mixed column",
    );
    let names: Vec<String> = (0..27)
        .map(|i| ((b'a' + i as u8 % 26) as char).to_string().repeat(1 + i / 26))
        .collect();
    let mut a = vec![
        "FT.SEARCH".to_string(),
        "i".into(),
        "$a".into(),
        "PARAMS".into(),
        "52".into(),
    ];
    for w in names.windows(2) {
        a.push(w[0].clone());
        a.push(format!("${0}${0}${0}${0}", w[1]));
    }
    let a: Vec<&str> = a.iter().map(|x| x.as_str()).collect();
    c.cmd(&a);
    // LCS of 16 GB
    let long = "x".repeat(65_535);
    c.cmd(&["MSET", "a", &long, "b", &long]);
    err(c.cmd(&["LCS", "a", "b", "LEN"]), "LCS");
    // Lua
    let deep = "cjson.encode_max_depth(1000000) local t={} for i=1,5000 do t={t} end return cjson.encode(t)";
    err(c.cmd(&["EVAL", deep, "0"]), "cjson.encode");
    let fine = "local t={} for i=1,900 do t={t} end return #cjson.encode(t)";
    assert_eq!(c.cmd(&["EVAL", fine, "0"]), V::I(2 * 900 + 2));
    err(
        c.cmd(&[
            "EVAL",
            "getmetatable('').__index.format = function() return 'mine' end return 1",
            "0",
        ]),
        "string methods",
    );
    assert_eq!(c.cmd(&["EVAL", "return ('%d'):format(7)", "0"]), b("7"));
    assert_eq!(c.cmd(&["PING"]), V::S("PONG".into()));
    s.stop();
}

/// A payload of `DUMP` with a right checksum.
fn payload(recs: &[(usize, Vec<&[u8]>)]) -> Vec<u8> {
    let mut o = b"RYKV".to_vec();
    o.extend_from_slice(&(recs.len() as u32).to_le_bytes());
    for (key, r) in recs {
        o.extend_from_slice(&(r.len() as u32).to_le_bytes());
        o.extend_from_slice(&(*key as u32).to_le_bytes());
        for (i, x) in r.iter().enumerate() {
            if i != *key {
                o.extend_from_slice(&(x.len() as u32).to_le_bytes());
                o.extend_from_slice(x);
            }
        }
    }
    o.extend_from_slice(&12u16.to_le_bytes());
    let crc = rdb_kv::cmd::dump::crc64(0, &o);
    o.extend_from_slice(&crc.to_le_bytes());
    o
}

#[test]
fn restore_takes_only_what_dump_writes_and_keeps_the_old_value_otherwise() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["SET", "k", "old"]);
    let mut nested = payload(&[(1, vec![b"SET", b"", b"v"])]);
    for _ in 0..3000 {
        nested = payload(&[(1, vec![b"RESTORE", b"", b"0", &nested])]);
    }
    let mut huge = b"RYKV\x01\0\0\0\xff\xff\xff\xff\x01\0\0\0".to_vec();
    huge.extend_from_slice(&12u16.to_le_bytes());
    let crc = rdb_kv::cmd::dump::crc64(0, &huge);
    huge.extend_from_slice(&crc.to_le_bytes());
    for (what, p) in [
        ("nested", nested),
        ("short", payload(&[(1, vec![b"SET", b""])])),
        ("another key", payload(&[(2, vec![b"SET", b"other", b""])])),
        ("another command", payload(&[(1, vec![b"FLUSHALL", b""])])),
        (
            "half good",
            payload(&[(1, vec![b"SET", b"", b"new"]), (1, vec![b"SADD", b"", b"m"])]),
        ),
        ("a length of 4 GB", huge),
    ] {
        let mut m = b"*5\r\n$7\r\nRESTORE\r\n$1\r\nk\r\n$1\r\n0\r\n".to_vec();
        m.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
        m.extend_from_slice(&p);
        m.extend_from_slice(b"\r\n$7\r\nREPLACE\r\n");
        c.raw(&m);
        assert!(matches!(c.read(), V::E(_)), "{what}");
        assert_eq!(c.cmd(&["GET", "k"]), b("old"), "{what}");
    }
    s.stop();
}

#[test]
fn users_who_may_only_read_and_clients_not_signed_in() {
    let s = Server::start(Config {
        addr: "127.0.0.1:0".into(),
        auth: Some(Arc::new(|u: &str, p: &str| (p == "secret").then_some(u != "reader"))),
        ..Default::default()
    })
    .unwrap();
    let mut c = Cli::new(s.addr);
    c.cmd(&["AUTH", "reader", "secret"]);
    for a in [
        &["SET", "a", "1"][..],
        &["CONFIG", "SET", "maxmemory", "1"],
        &["CONFIG", "RESETSTAT"],
        &["CLIENT", "PAUSE", "100000"],
        &["CLIENT", "KILL", "ID", "1"],
        &["SAVE"],
        &["PUBLISH", "c", "m"],
        &["SCRIPT", "FLUSH"],
    ] {
        assert!(matches!(c.cmd(a), V::E(e) if e.starts_with("NOPERM")), "{a:?}");
    }
    for a in [
        &["CONFIG", "GET", "maxmemory"][..],
        &["CLIENT", "ID"],
        &["GET", "a"],
        &["INFO"],
    ] {
        assert!(!matches!(c.cmd(a), V::E(_)), "{a:?}");
    }
    c.cmd(&["MULTI"]);
    assert!(matches!(c.cmd(&["SET", "a", "1"]), V::E(e) if e.starts_with("NOPERM")));
    assert!(matches!(c.cmd(&["EXEC"]), V::E(e) if e.starts_with("EXECABORT")));
    // what nodes tell each other is for the user of the cluster alone
    let of_nodes = [
        &["RYNTAR.MIGRATE", "127.0.0.1:1", "0", "1"][..],
        &["RYNTAR.DROPSLOTS", "0", "1"],
        &["RYNTAR.CLEARSLOTS", "0", "1"],
        &["RYNTAR.UNBLOCK", "0", "1"],
        &["RYNTAR.IMPORTING", "x"],
        &["RYNTAR.SETTLE"],
        &["RYNTAR.REINDEX", "0", "i", "a"],
        &["RYNTAR.PUBLISH", "c", "m"],
        &["RYNTAR.META", "k", "v"],
        &["RYNTAR.UNMETA", "k"],
        &["RYNTAR.XNEW", "k"],
        &["RYNTAR.SYNC", "x", "0"],
    ];
    *s.kv.cluster_auth.lock().unwrap() = Some(("nodes".into(), "secret".into()));
    let closed =
        |v: V| matches!(v, V::E(e) if ["NOAUTH", "NOPERM", "ERR unknown command"].iter().any(|w| e.starts_with(w)));
    for who in [None, Some("reader"), Some("writer")] {
        let mut c = Cli::new(s.addr);
        if let Some(who) = who {
            assert_eq!(c.cmd(&["AUTH", who, "secret"]), V::S("OK".into()));
        }
        for a in of_nodes {
            assert!(closed(c.cmd(a)), "{who:?} {a:?}");
        }
    }
    let mut c = Cli::new(s.addr);
    c.cmd(&["AUTH", "nodes", "secret"]);
    for a in &of_nodes[..8] {
        assert!(!closed(c.cmd(a)), "{a:?}");
    }
    c.send(&["RYNTAR.SYNC", "x", "0"]);
    assert!(!c.line().starts_with('-'));
    // before AUTH: ten arguments of 16 KB, as Redis allows
    let mut c = Cli::new(s.addr);
    c.raw(b"*11\r\n");
    assert!(matches!(c.read(), V::E(e) if e.contains("unauthenticated multibulk length")));
    let mut c = Cli::new(s.addr);
    c.raw(b"*2\r\n$3\r\nGET\r\n$16385\r\n");
    assert!(matches!(c.read(), V::E(e) if e.contains("unauthenticated bulk length")));
    let mut c = Cli::new(s.addr);
    c.cmd(&["AUTH", "writer", "secret"]);
    let big = "v".repeat(3 << 20);
    assert_eq!(
        c.cmd(&["MSET", "a", &big, "b", "2", "c", "3", "d", "4", "e", "5", "f", "6"]),
        V::S("OK".into())
    );
    assert_eq!(c.cmd(&["GET", "f"]), b("6"));
    s.stop();
}

/// Everything of a transaction happens at once, scripts and messages too.
#[test]
fn nothing_comes_between_the_commands_of_a_transaction() {
    let s = start(None);
    let (addr, stop) = (s.addr, Arc::new(std::sync::atomic::AtomicBool::new(false)));
    let mut c = Cli::new(addr);
    let st = stop.clone();
    let other = rdb_common::thread::spawn(move || {
        let mut c = Cli::new(addr);
        while !st.load(std::sync::atomic::Ordering::Relaxed) {
            c.cmd(&["INCR", "n"]);
        }
    });
    for _ in 0..300 {
        c.cmd(&["MULTI"]);
        c.cmd(&["GET", "n"]);
        c.cmd(&[
            "EVAL",
            "redis.call('SET','e',KEYS[1]) return redis.call('GET',KEYS[1])",
            "1",
            "n",
        ]);
        c.cmd(&["PUBLISH", "ch", "m"]);
        c.cmd(&["PING"]);
        c.cmd(&["WAIT", "3", "0"]);
        c.cmd(&["GET", "n"]);
        let V::A(v) = c.cmd(&["EXEC"]) else { panic!() };
        assert_eq!((v.len(), &v[0], &v[0]), (6, &v[1], &v[5]));
        assert_eq!((&v[2], &v[3], &v[4]), (&V::I(0), &V::S("PONG".into()), &V::I(0)));
    }
    // (a watched key is checked also when a script comes first)
    c.cmd(&["WATCH", "n"]);
    c.cmd(&["MULTI"]);
    c.cmd(&["EVAL", "return redis.call('SET','never','1')", "1", "never"]);
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(c.cmd(&["EXEC"]), V::NilArray);
    assert_eq!(c.cmd(&["EXISTS", "never"]), V::I(0));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    other.join().unwrap();
    s.stop();
}

/// Blocked clients of one key do not hold the writers of others, and each gets what it waits for.
#[test]
fn blocked_clients_wake_for_their_own_keys() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let mut waiting: Vec<Cli> = (0..50).map(|_| Cli::new(s.addr)).collect();
    for (i, w) in waiting.iter_mut().enumerate() {
        w.send(&["BLPOP", &format!("q{i}"), "0"]);
    }
    until(
        "the clients to block",
        || matches!(c.cmd(&["INFO", "clients"]), V::B(v) if String::from_utf8_lossy(&v).contains("blocked_clients:50")),
    );
    let tries = |c: &mut Cli| match c.cmd(&["INFO", "stats"]) {
        V::B(t) => {
            let t = String::from_utf8(t).unwrap();
            let n = t.lines().find_map(|l| l.strip_prefix("keyspace_misses:")).unwrap();
            n.trim().parse::<usize>().unwrap()
        }
        o => panic!("{o:?}"),
    };
    // (each tries once more after it began to wait)
    std::thread::sleep(Duration::from_millis(200));
    let before = tries(&mut c);
    for i in 0..2000 {
        c.cmd(&["SET", "other", &i.to_string()]);
    }
    let more = tries(&mut c) - before;
    assert!(
        more < 100,
        "the waiting clients looked {more} times for what nobody wrote"
    );
    for (i, w) in waiting.iter_mut().enumerate() {
        let k = format!("q{i}");
        assert_eq!(c.cmd(&["RPUSH", &k, "x"]), V::I(1));
        // (it was served before the writer had its answer)
        assert_eq!(c.cmd(&["LLEN", &k]), V::I(0));
        assert_eq!(w.read(), arr(&[&k, "x"]));
    }
    s.stop();
}

#[test]
fn replies_have_a_limit_and_deletes_find_their_elements() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let big = "x".repeat(1 << 20);
    c.cmd(&["HSET", "h", "f", &big]);
    c.cmd(&["SADD", "s", &big]);
    c.cmd(&["ZADD", "z", "1", &big]);
    for cmd in [
        ["HRANDFIELD", "h", "-1000000", "WITHVALUES"].as_slice(),
        &["SRANDMEMBER", "s", "-1000000"],
        &["ZRANDMEMBER", "z", "-1000000"],
    ] {
        assert!(matches!(c.cmd(cmd), V::E(e) if e.contains("512MB")), "{}", cmd[0]);
    }
    assert!(matches!(c.cmd(&["HRANDFIELD", "h", "-3"]), V::A(v) if v.len() == 3));
    let long = "local s=string.rep('x',1048576) local t={} for i=1,600 do t[i]=s end return t";
    assert!(matches!(c.cmd(&["EVAL", long, "0"]), V::E(e) if e.contains("512MB")));
    c.cmd(&["JSON.SET", "j", "$", "[0,1,2,3,4,[5,6]]"]);
    assert_eq!(c.cmd(&["JSON.DEL", "j", "$[3,0,0,5]"]), V::I(3));
    assert_eq!(c.cmd(&["JSON.GET", "j", "$"]), b("[[1,2,4]]"));
    // (a path with more ways through the document than there is memory for)
    let deep = format!("{}1{}", "[".repeat(100), "]".repeat(100));
    c.cmd(&["JSON.SET", "deep", "$", &deep]);
    let path = "$..*..*..*..*..*..*";
    assert!(matches!(c.cmd(&["JSON.GET", "deep", path]), V::E(e) if e.contains("too many")));
    assert!(matches!(c.cmd(&["JSON.GET", "deep", "$..*"]), V::B(_)));
    // (every element once more for each level around it, and the spaces before it)
    let wide = format!("{}{}{}", "[".repeat(100), vec!["1"; 20000].join(","), "]".repeat(100));
    c.cmd(&["JSON.SET", "wide", "$", &wide]);
    let indent = "x".repeat(1000);
    assert!(matches!(c.cmd(&["JSON.GET", "wide", "INDENT", &indent]), V::E(e) if e.contains("512MB")));
    assert!(matches!(c.cmd(&["JSON.GET", "wide", "INDENT", " "]), V::B(_)));
    c.cmd(&["SET", "a", "abc"]);
    c.cmd(&["SET", "b", "z"]);
    assert_eq!(c.cmd(&["BITOP", "AND", "d", "a", "b"]), V::I(3));
    assert_eq!(c.cmd(&["GET", "d"]), b("`\0\0"));
    assert_eq!(c.cmd(&["BITOP", "OR", "a", "b", "a"]), V::I(3));
    assert_eq!(c.cmd(&["GET", "a"]), b("{bc"));
    s.stop();
}

#[test]
fn small_commands_cannot_make_large_replies() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let big = "x".repeat(4 << 20);
    let large = |v: V| matches!(v, V::E(e) if e.contains("512MB"));
    let times = |head: &[&str], word: &[&str], n: usize| -> Vec<String> {
        let words = (0..n).flat_map(|_| word.iter());
        head.iter().chain(words).map(|x| x.to_string()).collect()
    };
    let mut run = |a: &[String]| c.cmd(&a.iter().map(String::as_str).collect::<Vec<_>>());
    run(&times(&["SET", "k", &big], &[], 0));
    run(&times(&["HSET", "h", "f", &big], &[], 0));
    run(&times(&["RPUSH", "l"], &["1"], 200));
    assert!(large(run(&times(&["MGET"], &["k"], 200))));
    assert!(large(run(&times(&["HMGET", "h"], &["f"], 200))));
    run(&times(&["SET", "w1", &big], &[], 0));
    assert!(large(run(&times(&["SORT", "l", "GET", "w*"], &[], 0))));
    // (JSON)
    run(&times(
        &["JSON.SET", "j", "$", &format!("[{}]", vec!["0"; 200].join(","))],
        &[],
        0,
    ));
    assert!(large(run(&times(
        &["JSON.SET", "j", "$[*]", &format!("\"{big}\"")],
        &[],
        0
    ))));
    run(&times(&["JSON.SET", "o", "$", &format!("{{\"a\":\"{big}\"}}")], &[], 0));
    let names = format!("$[{}]", vec!["'a'"; 200].join(","));
    for cmd in ["JSON.RESP", "JSON.GET"] {
        assert!(large(run(&times(&[cmd, "o", &names], &[], 0))), "{cmd}");
    }
    // (streams: a reader gets what fits, and the group knows of that only)
    for _ in 0..3 {
        run(&times(&["XADD", "x", "*", "f", &big], &[], 0));
    }
    let many = times(&["XREAD", "STREAMS"], &["x"], 100)
        .into_iter()
        .chain((0..100).map(|_| "0".to_string()));
    match run(&many.collect::<Vec<_>>()) {
        V::A(v) => assert!(v.len() < 100, "{}", v.len()),
        v => panic!("{v:?}"),
    }
    run(&times(&["XGROUP", "CREATE", "x", "g", "0"], &[], 0));
    let words = |a: &[&str]| a.iter().map(|w| w.as_bytes().to_vec()).collect::<Vec<_>>();
    let ask = words(&["XREADGROUP", "GROUP", "g", "me", "STREAMS", "x", ">"]);
    let some = match s.kv.call_part(ask, 2 * big.len() + 1000) {
        rdb_kv::resp::Reply::Array(v) => match &v[0] {
            rdb_kv::resp::Reply::Array(x) => match &x[1] {
                rdb_kv::resp::Reply::Array(entries) => entries.len() as i64,
                r => panic!("{} bytes", r.mem()),
            },
            r => panic!("{} bytes", r.mem()),
        },
        r => panic!("{} bytes", r.mem()),
    };
    assert!((1..3).contains(&some), "{some}");
    match run(&times(&["XPENDING", "x", "g"], &[], 0)) {
        V::A(v) => assert_eq!(v[0], V::I(some)),
        v => panic!("{v:?}"),
    }
    let who = "c".repeat(100_000);
    for i in 0..3 {
        run(&times(&["XADD", "y", "*", "n", &i.to_string()], &[], 0));
    }
    run(&times(&["XGROUP", "CREATE", "y", "g", "0"], &[], 0));
    run(&times(&["XREADGROUP", "GROUP", "g", &who, "STREAMS", "y", ">"], &[], 0));
    match run(&times(&["XPENDING", "y", "g"], &[], 0)) {
        V::A(v) => assert_eq!(v[0], V::I(3)),
        v => panic!("{v:?}"),
    }
    // (a transaction)
    run(&times(&["MULTI"], &[], 0));
    for _ in 0..200 {
        run(&times(&["GET", "k"], &[], 0));
    }
    run(&times(&["SET", "after", "1"], &[], 0));
    match run(&times(&["EXEC"], &[], 0)) {
        V::A(v) => {
            assert!(matches!(&v[0], V::B(_)));
            assert!(matches!(&v[199], V::E(e) if e.contains("512MB")));
        }
        v => panic!("{v:?}"),
    }
    assert_eq!(run(&times(&["GET", "after"], &[], 0)), b("1"));
    s.stop();
}

#[test]
fn hostile_scripts_get_errors() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    for (script, says) in [
        ("return {unpack({1,2,3}, 0, 2147483647)}", "too many results"),
        ("return {unpack({1,2,3}, -2147483648, 2147483646)}", "too many results"),
        ("return {unpack({1,2,3}, 1, 1e10)}", "too many results"),
        ("return string.find(string.rep('a', 200000), string.rep('a?', 200000))", "too complex"),
        ("return ('x'):match(string.rep('(', 100000))", "too complex"),
        ("local s = string.rep('x', 1048576) local t = {} for i = 1, 7000 do t[i] = s end return redis.call('MSET', unpack(t))", "too large"),
        ("return #{cmsgpack.unpack(string.rep('\\1', 100000))}", "too many results"),
        ("local s = string.rep('x', 1048576) local t = {} for i = 1, 600 do t[i] = {ok = s} end return t", "512MB"),
        ("return cjson.decode(string.rep('[', 100) .. string.rep(']', 99))", "Expected comma or array end"),
    ] {
        match c.cmd(&["EVAL", script, "0"]) {
            V::E(e) => assert!(e.contains(says), "{script}: {e}"),
            v => panic!("{script}: {v:?}"),
        }
    }
    for (script, want) in [
        ("return #{unpack({1,2,3})}", 3),
        ("return #{unpack({1,2,3}, 2)}", 2),
        ("return #{unpack({1,2,3}, '2', '3')}", 2),
        ("return #{unpack({}, 5, 1)}", 0),
        ("return (string.find('a.b', '.', 1, true))", 2),
        ("local n = 0 for w in ('a b c'):gmatch('%a') do n = n + 1 end return n", 3),
        ("return select(2, ('aXbX'):gsub('X', 'y'))", 2),
        ("local v = cjson.decode('{\"a\":[1,2,{\"b\":3}],\"a2\":null}') return v.a[3].b + (v.a2 == cjson.null and 1 or 0)", 4),
        ("return cjson.decode(' 7 ')", 7),
        ("return select('#', cmsgpack.unpack(cmsgpack.pack(1, 2, {3})))", 3),
    ] {
        assert_eq!(c.cmd(&["EVAL", script, "0"]), V::I(want), "{script}");
    }
    // (a library that catches the end of its time)
    let t0 = Instant::now();
    let lib = "#!lua name=l\nwhile true do pcall(function() while true do end end) end";
    assert!(matches!(c.cmd(&["FUNCTION", "LOAD", lib]), V::E(_)));
    assert!(t0.elapsed() < secs(10));
    assert_eq!(
        c.cmd(&["EVAL", "local n = 0 for i = 1, 100000 do n = n + 1 end return n", "0"]),
        V::I(100_000)
    );
    // (scripts see their own globals after it)
    let all = "redis.call('SET', KEYS[1], ARGV[1]) return string.len(cjson.encode({1})) + math.floor(1.5)";
    assert_eq!(c.cmd(&["EVAL", all, "1", "k", "v"]), V::I(4));
    // nothing is put into a table that outlives the script
    for t in ["_G", "redis", "string", "table", "cjson", "server"] {
        for f in [
            "table.insert(%, 'x')",
            "table.insert(%, 1, 'x')",
            "table.remove(%)",
            "table.sort(%)",
        ] {
            let r = c.cmd(&["EVAL", &format!("{} return 1", f.replace('%', t)), "0"]);
            assert!(matches!(&r, V::E(e) if e.contains("readonly")), "{f} {t}: {r:?}");
        }
        let r = c.cmd(&["EVAL", &format!("return rawget({t}, 1) == nil"), "0"]);
        assert_eq!(r, V::I(1), "{t}");
    }
    let own =
        "local t = {3, 1} table.insert(t, 2) table.insert(t, 1, 9) table.sort(t, function(a, b) return a > b end) \
        return table.concat(t, ',') .. table.remove(t) .. #t";
    assert_eq!(c.cmd(&["EVAL", own, "0"]), V::B(b"9,3,2,113".to_vec()));
    s.stop();
}

#[test]
fn hostile_searches_get_errors() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&[
        "FT.CREATE",
        "i",
        "PREFIX",
        "1",
        "d:",
        "SCHEMA",
        "t",
        "TEXT",
        "g",
        "TAG",
        "n",
        "NUMERIC",
        "SORTABLE",
    ]);
    c.cmd(&["HSET", "d:1", "t", "hello brave new world", "g", "a,b,a", "n", "1"]);
    c.cmd(&["HSET", "d:2", "t", "hello old world", "g", "b,c", "n", "2"]);
    let n = |v: V| match v {
        V::A(v) => match v[0] {
            V::I(n) => n,
            _ => -1,
        },
        v => panic!("{v:?}"),
    };
    for (q, want) in [
        ("hello", 2),
        ("\"hello brave\"", 1),
        ("\"new world\"", 1),
        ("\"world new\"", 0),
        ("hel*", 2),
        ("%hallo%", 2),
        ("%%wrld%%", 2),
        ("%zzzzz%", 0),
        ("@g:{b}", 2),
        ("@g:{a|c}", 2),
        ("@n:[2 3]", 1),
        ("hello -brave", 1),
        ("(brave | old) world", 2),
    ] {
        assert_eq!(n(c.cmd(&["FT.SEARCH", "i", q])), want, "{q}");
    }
    let many = vec!["hel*"; 3000].join(" ");
    assert!(matches!(c.cmd(&["FT.SEARCH", "i", &many]), V::E(e) if e.contains("too complex")));
    let big = "y".repeat(4 << 20);
    c.cmd(&["HSET", "d:3", "t", "large", "x", &big]);
    let mut a = vec!["FT.SEARCH", "i", "large", "RETURN", "200"];
    a.extend(vec!["x"; 200]);
    assert!(matches!(c.cmd(&a), V::E(e) if e.contains("512MB")));
    let mut a: Vec<String> = ["FT.CREATE", "w", "SCHEMA"].iter().map(|x| x.to_string()).collect();
    for i in 0..1100 {
        a.extend([format!("f{i}"), "NUMERIC".into()]);
    }
    let a: Vec<&str> = a.iter().map(String::as_str).collect();
    assert!(matches!(c.cmd(&a), V::E(e) if e.contains("1024")));
    // lists of a command that are gone through for every key or document
    let long = |head: &[&str], one: &dyn Fn(usize) -> Vec<String>, n: usize, tail: &[&str]| -> Vec<String> {
        let mut a: Vec<String> = head.iter().map(|x| x.to_string()).collect();
        a.extend((0..n).flat_map(one));
        a.extend(tail.iter().map(|x| x.to_string()));
        a
    };
    let mut run = |a: Vec<String>| c.cmd(&a.iter().map(String::as_str).collect::<Vec<_>>());
    let schema = ["SCHEMA", "t", "TEXT"];
    let word = |i: usize| vec![format!("w{i}")];
    for (list, n) in [("PREFIX", 2000), ("STOPWORDS", 70_000)] {
        let a = long(&["FT.CREATE", "w", list, &n.to_string()], &word, n, &schema);
        assert!(matches!(run(a), V::E(e) if e.contains("limited")), "{list}");
    }
    // (a list that is gone through for each of the documents takes more than the time of a query)
    run([
        "EVAL",
        "for i = 1, 5000 do redis.call('HSET', 'd:many' .. i, 't', 'hello') end",
        "0",
    ]
    .map(String::from)
    .to_vec());
    let n = 200_000;
    let a = long(&["FT.SEARCH", "i", "hello", "INFIELDS", &n.to_string()], &word, n, &[]);
    assert_eq!(run(a), V::A(vec![V::I(0)]));
    run(["EVAL", "for i = 1, 5000 do redis.call('DEL', 'd:many' .. i) end", "0"]
        .map(String::from)
        .to_vec());
    let range = |_| ["FILTER", "n", "0", "9"].map(String::from).to_vec();
    assert!(matches!(run(long(&["FT.SEARCH", "i", "hello"], &range, 5000, &[])), V::E(e) if e.contains("too complex")));
    assert!(matches!(run(long(&["FT.SEARCH", "i", "hello", "NOCONTENT"], &range, 3, &[])), V::A(a) if a.len() == 3));
    // names a path asks for, long and not there, of many values
    c.cmd(&["JSON.SET", "j", "$", &format!("[{}]", vec!["{}"; 100_000].join(","))]);
    let name = "n".repeat(100_000);
    let t0 = Instant::now();
    assert!(
        matches!(c.cmd(&["JSON.GET", "j", &format!("$[*]['{name}','{name}x']")]), V::E(e) if e.contains("too many"))
    );
    assert!(t0.elapsed() < secs(10), "{:?}", t0.elapsed());
    // a text is sorted by its lower case
    c.cmd(&["FT.CREATE", "s", "PREFIX", "1", "s:", "SCHEMA", "t", "TAG", "SORTABLE"]);
    for (k, t) in [("s:1", "b"), ("s:2", "A"), ("s:3", "C"), ("s:4", "a")] {
        c.cmd(&["HSET", k, "t", t]);
    }
    assert_eq!(
        c.cmd(&["FT.SEARCH", "s", "*", "NOCONTENT", "SORTBY", "t", "LIMIT", "0", "3"]),
        V::A(vec![V::I(4), b("s:2"), b("s:4"), b("s:1")])
    );
    s.stop();
}

#[test]
fn sorted_set_ranges_seek() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    for i in 0..1000 {
        c.cmd(&["ZADD", "z", &(i / 2).to_string(), &format!("m{i:04}")]);
        c.cmd(&["ZADD", "l", "0", &format!("m{i:04}")]);
    }
    let q = ["ZRANGE", "z", "(100", "200", "BYSCORE", "LIMIT", "3", "2"];
    assert_eq!(c.cmd(&q), arr(&["m0205", "m0206"]));
    let q = ["ZREVRANGEBYSCORE", "z", "+inf", "-inf", "LIMIT", "1", "2"];
    assert_eq!(c.cmd(&q), arr(&["m0998", "m0997"]));
    let q = ["ZREVRANGEBYSCORE", "z", "10", "(8", "LIMIT", "2", "-1"];
    assert_eq!(c.cmd(&q), arr(&["m0019", "m0018"]));
    assert_eq!(c.cmd(&["ZCOUNT", "z", "(10", "(12"]), V::I(2));
    assert_eq!(c.cmd(&["ZCOUNT", "z", "12", "10"]), V::I(0));
    assert_eq!(c.cmd(&["ZRANK", "z", "m0777"]), V::I(777));
    assert_eq!(c.cmd(&["ZREVRANK", "z", "m0777"]), V::I(222));
    assert_eq!(c.cmd(&["ZREVRANGE", "z", "1", "2"]), arr(&["m0998", "m0997"]));
    assert_eq!(c.cmd(&["ZLEXCOUNT", "l", "[m0100", "(m0200"]), V::I(100));
    let q = ["ZREVRANGEBYLEX", "l", "(m0010", "-", "LIMIT", "1", "2"];
    assert_eq!(c.cmd(&q), arr(&["m0008", "m0007"]));
    assert_eq!(c.cmd(&["ZREMRANGEBYLEX", "l", "[m0000", "(m0990"]), V::I(990));
    assert_eq!(c.cmd(&["ZRANGE", "l", "0", "1"]), arr(&["m0990", "m0991"]));
    s.stop();
}

/// A node is followed as soon as it is chosen, maybe before it knows of the choice: its replicas get the name of the
/// history that begins then, or none of them would be known to have its records.
#[test]
fn replicas_learn_the_history_that_begins_with_a_promotion() {
    use std::sync::atomic::Ordering::Relaxed;
    let (p, r) = (start(None), start(None));
    let follow = || {
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (kv, addr, st) = (r.kv.clone(), p.addr.to_string(), stop.clone());
        (stop, rdb_common::thread::spawn(move || kv.replicate(addr, None, st)))
    };
    let (stop, t) = follow();
    until("the first copy", || {
        r.kv.repl.linked.load(Relaxed) && r.kv.repl.id() == p.kv.repl.id()
    });
    stop.store(true, Relaxed);
    t.join().unwrap();
    p.kv.repl.demote();
    let (stop, t) = follow();
    until("the replica to follow", || {
        r.kv.repl.linked.load(Relaxed) && r.kv.repl.id() == p.kv.repl.id()
    });
    let old = p.kv.repl.id();
    p.kv.promote();
    let mut c = Cli::new(p.addr);
    c.cmd(&["SET", "a", "1"]);
    assert_ne!(p.kv.repl.id(), old);
    until("the new history", || {
        r.kv.repl.id() == p.kv.repl.id() && r.kv.repl.applied.load(Relaxed) == p.kv.repl.end()
    });
    assert_eq!(Cli::new(r.addr).cmd(&["GET", "a"]), b("1"));
    stop.store(true, Relaxed);
    t.join().unwrap();
    r.stop();
    p.stop();
}

/// More is written during a full sync than the backlog holds.
#[test]
fn a_full_sync_ends_however_much_is_written_meanwhile() {
    let (p, r) = (start(None), start(None));
    let mut c = Cli::new(p.addr);
    let big = "v".repeat(1 << 20);
    for i in 0..60 {
        c.cmd(&["SET", &format!("k{i}"), &big]);
    }
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (kv, addr, st) = (r.kv.clone(), p.addr.to_string(), stop.clone());
    let t = rdb_common::thread::spawn(move || kv.replicate(addr, None, st));
    until("the sync to begin", || {
        p.kv.repl.on.load(std::sync::atomic::Ordering::Relaxed)
    });
    for i in 0..150 {
        c.cmd(&["SET", &format!("w{}", i % 10), &big]);
    }
    c.cmd(&["SET", "last", "1"]);
    until("the replica to have all", || {
        r.kv.repl.applied.load(std::sync::atomic::Ordering::Relaxed) == p.kv.repl.end()
    });
    let mut cr = Cli::new(r.addr);
    assert_eq!(cr.cmd(&["GET", "last"]), b("1"));
    assert_eq!(cr.cmd(&["DBSIZE"]), V::I(71));
    assert_eq!(p.kv.repl.replicas().len(), 1);
    // (signs of life are no records)
    std::thread::sleep(Duration::from_millis(3500));
    c.cmd(&["SET", "after", "2"]);
    assert_eq!(c.cmd(&["WAIT", "1", "3000"]), V::I(1));
    assert_eq!(cr.cmd(&["GET", "after"]), b("2"));
    assert_eq!(r.kv.repl.end(), p.kv.repl.end());
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let t0 = Instant::now();
    t.join().unwrap();
    assert!(t0.elapsed() < secs(10), "{:?}", t0.elapsed());
    r.stop();
    p.stop();
}

/// Snapshots of a replica while records come: a restart finds each of them once.
#[test]
fn a_snapshot_of_a_replica_has_a_record_or_its_journal_does() {
    let (dp, dr) = (tmpdir("snap-primary"), tmpdir("snap-replica"));
    let (p, r) = (start(Some(dp.clone())), start(Some(dr.clone())));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (kv, addr, st) = (r.kv.clone(), p.addr.to_string(), stop.clone());
    let t = rdb_common::thread::spawn(move || kv.replicate(addr, None, st));
    until("the link", || {
        r.kv.repl.linked.load(std::sync::atomic::Ordering::Relaxed)
    });
    let writers: Vec<_> = (0..3)
        .map(|w| {
            let addr = p.addr;
            rdb_common::thread::spawn(move || {
                let mut c = Cli::new(addr);
                for _ in 0..600 {
                    c.cmd(&["INCR", &format!("n{w}")]);
                    c.cmd(&["MULTI"]);
                    c.cmd(&["INCR", "a"]);
                    c.cmd(&["INCR", "b"]);
                    c.cmd(&["EXEC"]);
                }
            })
        })
        .collect();
    while writers.iter().any(|w| !w.is_finished()) {
        r.kv.rewrite(true).unwrap();
    }
    writers.into_iter().for_each(|w| w.join().unwrap());
    until("the replica to have all", || {
        r.kv.repl.applied.load(std::sync::atomic::Ordering::Relaxed) == p.kv.repl.end()
    });
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    t.join().unwrap();
    r.stop();
    let r = start(Some(dr.clone()));
    assert_eq!(r.kv.repl.end(), p.kv.repl.end());
    let mut c = Cli::new(r.addr);
    for (k, n) in [
        ("n0", "600"),
        ("n1", "600"),
        ("n2", "600"),
        ("a", "1800"),
        ("b", "1800"),
    ] {
        assert_eq!(c.cmd(&["GET", k]), b(n), "{k}");
    }
    r.stop();
    p.stop();
    let _ = std::fs::remove_dir_all(dp);
    let _ = std::fs::remove_dir_all(dr);
}

#[test]
fn a_watched_key_that_comes_and_goes_stops_the_transaction() {
    let s = start(None);
    let (mut a, mut o) = (Cli::new(s.addr), Cli::new(s.addr));
    let mut exec_after = |wait: u64, before: &[&[&str]], between: &[&[&str]]| {
        o.cmd(&["FLUSHALL"]);
        before.iter().for_each(|c| drop(o.cmd(c)));
        a.cmd(&["WATCH", "k", "other"]);
        std::thread::sleep(Duration::from_millis(wait));
        between.iter().for_each(|c| drop(o.cmd(c)));
        a.cmd(&["MULTI"]);
        a.cmd(&["PING"]);
        a.cmd(&["EXEC"]) != V::NilArray
    };
    let mut exec = |before: &[&[&str]], between: &[&[&str]]| exec_after(15, before, between);
    assert!(exec(&[], &[]));
    assert!(!exec(&[], &[&["SET", "k", "1"], &["DEL", "k"]]));
    assert!(!exec(&[], &[&["SET", "k", "1"], &["FLUSHALL"]]));
    assert!(!exec(&[&["SET", "k", "1"]], &[&["DEL", "k"]]));
    assert!(!exec(&[&["SET", "k", "1"]], &[&["DEL", "k"], &["SET", "k", "1"]]));
    assert!(exec(&[&["SET", "k", "1"]], &[&["DEL", "z"], &["FLUSHDB", "x"]]));
    // (a key that ends by itself after the WATCH was there)
    assert!(!exec_after(1100, &[&["SET", "k", "1", "PX", "1000"]], &[]));
    s.stop();
}

#[test]
fn large_hashes_and_sets_are_scanned_in_parts() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let mut args = vec!["HSET".to_string(), "h".into()];
    (0..1000).for_each(|i| args.extend([format!("f{i}"), "v".into()]));
    c.cmd(&args.iter().map(String::as_str).collect::<Vec<_>>());
    let mut args = vec!["SADD".to_string(), "s".into()];
    (0..1000).for_each(|i| args.push(format!("f{i}")));
    c.cmd(&args.iter().map(String::as_str).collect::<Vec<_>>());
    for (scan, key, del, step) in [("HSCAN", "h", "HDEL", 2), ("SSCAN", "s", "SREM", 1)] {
        let (mut seen, mut at, mut calls) = (std::collections::HashSet::new(), "0".to_string(), 0);
        loop {
            let V::A(r) = c.cmd(&[scan, key, &at, "COUNT", "70"]) else {
                panic!("{scan}")
            };
            let (V::B(next), V::A(items)) = (&r[0], &r[1]) else {
                panic!("{r:?}")
            };
            assert!(items.len() <= 70 * step);
            seen.extend(items.iter().step_by(step).map(|x| format!("{x:?}")));
            // (what is removed under a scan does not hide the rest)
            c.cmd(&[del, key, &format!("f{}", calls * 3 + 1)]);
            calls += 1;
            at = String::from_utf8(next.clone()).unwrap();
            if at == "0" {
                break;
            }
        }
        assert!(calls >= 14, "{calls}");
        for i in (0..1000).filter(|i| i % 3 != 1 || *i > 60) {
            assert!(seen.contains(&format!("{:?}", b(&format!("f{i}")))), "{scan} f{i}");
        }
    }
    s.stop();
}

#[test]
fn small_differences_from_redis() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    // a group, a consumer and a stream named like the keyword
    c.cmd(&["XGROUP", "CREATE", "STREAMS", "streams", "$", "MKSTREAM"]);
    c.cmd(&["XADD", "STREAMS", "1-1", "a", "b"]);
    let r = c.cmd(&["XREADGROUP", "GROUP", "streams", "streams", "STREAMS", "STREAMS", ">"]);
    assert!(format!("{r:?}").len() > 20 && matches!(r, V::A(_)), "{r:?}");
    // an entry that FORCE makes pending has no idle time
    c.cmd(&["XADD", "x", "1-1", "a", "b"]);
    c.cmd(&["XGROUP", "CREATE", "x", "g", "0"]);
    assert_eq!(
        c.cmd(&["XCLAIM", "x", "g", "me", "60000", "1-1", "FORCE", "JUSTID"]),
        arr(&["1-1"])
    );
    assert_eq!(
        c.cmd(&["XCLAIM", "x", "g", "you", "60000", "1-1", "JUSTID"]),
        V::A(vec![])
    );
    let V::A(r) = c.cmd(&["XAUTOCLAIM", "x", "g", "you", "0", "0", "COUNT", "1", "JUSTID"]) else {
        panic!()
    };
    assert_eq!((&r[0], &r[1]), (&b("0-0"), &arr(&["1-1"])));
    // a bad id makes no stream
    assert!(matches!(
        c.cmd(&["XGROUP", "CREATE", "none", "g", "bad", "MKSTREAM"]),
        V::E(_)
    ));
    assert_eq!(c.cmd(&["EXISTS", "none"]), V::I(0));
    c.cmd(&["JSON.SET", "j", "$", r#"{"a":18446744073709551615}"#]);
    assert_eq!(c.cmd(&["JSON.CLEAR", "j", "$.a"]), V::I(1));
    assert_eq!(c.cmd(&["JSON.GET", "j", "$.a"]), b("[0]"));
    assert!(matches!(c.cmd(&["HELLO", "2", "SETNAME", "a b"]), V::E(_)));
    c.cmd(&["HELLO", "3", "SETNAME", "me"]);
    c.cmd(&["CLIENT", "TRACKING", "ON"]);
    assert_eq!(c.cmd(&["RESET"]), V::S("RESET".into()));
    assert_eq!(c.cmd(&["CLIENT", "GETNAME"]), V::Nil);
    c.cmd(&["SET", "k", "0123456789"]);
    assert_eq!(c.cmd(&["GETRANGE", "k", "-3", "-1"]), b("789"));
    assert_eq!(c.cmd(&["SET", "k", "n", "XX", "GET"]), b("0123456789"));
    s.stop();
}

#[test]
fn results_are_stored_in_the_database_of_the_client() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["SELECT", "1"]);
    c.cmd(&["RPUSH", "l", "2", "1"]);
    c.cmd(&["GEOADD", "g", "13.361389", "38.115556", "Palermo"]);
    let sort = ["SORT", "l", "STORE", "d"];
    let geo = ["GEORADIUS", "g", "15", "37", "200", "km", "STORE", "e"];
    let lua = |a: &[&str]| {
        format!(
            "return redis.call({})",
            a.iter().map(|x| format!("'{x}'")).collect::<Vec<_>>().join(",")
        )
    };
    for how in ["direct", "multi", "script"] {
        for a in [&sort[..], &geo[..]] {
            match how {
                "multi" => {
                    c.cmd(&["MULTI"]);
                    c.cmd(a);
                    c.cmd(&["EXEC"]);
                }
                "script" => {
                    c.cmd(&["EVAL", &lua(a), "0"]);
                }
                _ => {
                    c.cmd(a);
                }
            }
        }
        assert_eq!(c.cmd(&["LRANGE", "d", "0", "-1"]), arr(&["1", "2"]), "{how}");
        assert_eq!(c.cmd(&["ZCARD", "e"]), V::I(1), "{how}");
        assert_eq!(c.cmd(&["DEL", "d", "e"]), V::I(2), "{how}");
        assert_eq!(c.cmd(&["DBSIZE"]), V::I(2), "{how}");
    }
    s.stop();
}

#[test]
fn a_reader_publishes_nothing_from_a_script() {
    let s = Server::start(Config {
        addr: "127.0.0.1:0".into(),
        auth: Some(Arc::new(|_: &str, p: &str| (p == "secret").then_some(false))),
        ..Default::default()
    })
    .unwrap();
    let mut c = Cli::new(s.addr);
    c.cmd(&["AUTH", "reader", "secret"]);
    let r = c.cmd(&["EVAL", "return redis.call('PUBLISH', 'c', 'm')", "0"]);
    assert!(matches!(&r, V::E(e) if e.contains("NOPERM")), "{r:?}");
    s.stop();
}

/// What a command did before it failed is what the journal has.
#[test]
fn a_json_mset_that_fails_midway_is_journaled_as_far_as_it_went() {
    let d = tmpdir("jmset");
    let s = start(Some(d.clone()));
    let mut c = Cli::new(s.addr);
    // (each value is shallow enough, one inside the other is not)
    let deep = format!("{}1{}", "[".repeat(100), "]".repeat(100));
    c.cmd(&["JSON.SET", "a", "$", r#"{"x":1}"#]);
    let at = format!("$.x{}", "[0]".repeat(90));
    let r = c.cmd(&["JSON.MSET", "a", "$.x", &deep, "a", &at, &deep, "a", "$.y", "2"]);
    assert!(matches!(r, V::E(_)), "{r:?}");
    let now = c.cmd(&["JSON.GET", "a"]);
    assert_ne!(now, b(r#"{"x":1}"#));
    s.stop();
    let s = start(Some(d.clone()));
    assert_eq!(Cli::new(s.addr).cmd(&["JSON.GET", "a"]), now);
    s.stop();
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn a_write_larger_than_the_backlog_reaches_the_replica_without_a_new_copy() {
    let (p, r) = (start(None), start(None));
    let mut c = Cli::new(p.addr);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (kv, addr, st) = (r.kv.clone(), p.addr.to_string(), stop.clone());
    let t = rdb_common::thread::spawn(move || kv.replicate(addr, None, st));
    until("the replica to follow", || p.kv.repl.ready() == 1);
    // (a key only the replica has goes with a new copy)
    let own = [&b"SET"[..], b"mine", b"1"].map(<[u8]>::to_vec);
    r.kv.run(
        &own,
        &rdb_kv::Opts {
            loading: true,
            ..Default::default()
        },
    );
    c.cmd(&["SET", "a", "1"]);
    assert_eq!(c.cmd(&["WAIT", "1", "5000"]), V::I(1));
    let from = p.kv.repl.end();
    let big = "v".repeat(80 << 20);
    c.cmd(&["SET", "big", &big]);
    c.cmd(&["SET", "last", "1"]);
    assert!(
        p.kv.repl.can_continue(&p.kv.repl.id(), from)
            || r.kv.repl.applied.load(std::sync::atomic::Ordering::Relaxed) > from
    );
    until("the replica to have all", || {
        r.kv.repl.applied.load(std::sync::atomic::Ordering::Relaxed) == p.kv.repl.end()
    });
    assert_eq!(Cli::new(r.addr).cmd(&["STRLEN", "big"]), V::I(80 << 20));
    assert_eq!(Cli::new(r.addr).cmd(&["GET", "mine"]), b("1"));
    // (taken by the replica: the next write leaves only the backlog)
    c.cmd(&["SET", "after", "1"]);
    assert_eq!(c.cmd(&["WAIT", "1", "5000"]), V::I(1));
    c.cmd(&["SET", "after", "2"]);
    assert!(!p.kv.repl.can_continue(&p.kv.repl.id(), from));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    t.join().unwrap();
    r.stop();
    p.stop();
}

/// Two shards, `bar` (slot 5061) on the first; its slots go to the second.
#[test]
fn a_move_of_slots_is_ended_by_its_own_leader_only() {
    use rdb_kv::cluster::{Node, Shard, View};
    let (sa, sb) = (start(None), start(None));
    let node = |id: &str, s: &Server| Node {
        id: id.into(),
        host: "127.0.0.1".into(),
        port: s.addr.port(),
        offset: 0,
    };
    // (`cut`: where the slots of the first shard end; `a_up`: the first node is alive)
    let view = |me: &str, cut: u16, a_up: bool| View {
        shards: vec![
            Shard {
                slots: vec![(0, cut - 1)],
                primary: a_up.then(|| node("a", &sa)),
                replicas: vec![],
            },
            Shard {
                slots: vec![(cut, 16383)],
                primary: Some(node("b", &sb)),
                replicas: vec![],
            },
        ],
        me: me.into(),
        epoch: 1,
        extra: vec![],
    };
    sa.kv.set_cluster(Some(view("a", 8192, true)));
    sb.kv.set_cluster(Some(view("b", 8192, true)));
    let mut c = Cli::new(sa.addr);
    let to = sb.addr.to_string();
    c.cmd(&["SET", "bar", "1"]);
    assert_eq!(c.cmd(&["RYNTAR.MIGRATE", &to, "5000", "8191", "t1"]), V::I(1));
    let moving = |r: V| matches!(r, V::E(e) if e.starts_with("TRYAGAIN"));
    assert!(moving(c.cmd(&["SET", "bar", "2"])));
    assert!(moving(c.cmd(&[
        "EVAL",
        "return redis.call('SET', KEYS[1], '2')",
        "1",
        "bar"
    ])));
    // another move of the same slots waits for the end of this one, and a call of another leader does not end it
    assert!(matches!(c.cmd(&["RYNTAR.MIGRATE", &to, "4000", "5100", "t2"]), V::E(_)));
    c.cmd(&["RYNTAR.UNBLOCK", "5000", "8191", "t2"]);
    assert!(moving(c.cmd(&["SET", "bar", "2"])));
    // a node the cluster took for dead keeps its keys
    sa.kv.set_cluster(Some(view("a", 8192, false)));
    assert!(matches!(c.cmd(&["RYNTAR.CLEARSLOTS", "5000", "8191"]), V::E(_)));
    sa.kv.settle_moves();
    sa.kv.set_cluster(Some(view("a", 8192, true)));
    assert_eq!(c.cmd(&["GET", "bar"]), b("1"));
    // the second shard takes keys from the copy that began last only: what an older one sent arrives in vain
    let mut d = Cli::new(sb.addr);
    let value = c.cmd(&["DUMP", "bar"]);
    let V::B(value) = value else { panic!("{value:?}") };
    let restore = |d: &mut Cli, id: &str| {
        d.cmd(&["RYNTAR.IMPORTING", id]);
        d.raw(format!("*5\r\n$7\r\nRESTORE\r\n$3\r\nbar\r\n$1\r\n0\r\n${}\r\n", value.len()).as_bytes());
        d.raw(&value);
        d.raw(b"\r\n$7\r\nREPLACE\r\n");
        d.read()
    };
    assert!(matches!(d.cmd(&["RYNTAR.CLEARSLOTS", "5000", "8191", "one"]), V::I(1)));
    assert_eq!(restore(&mut d, "one"), V::S("OK".into()));
    assert!(matches!(d.cmd(&["RYNTAR.CLEARSLOTS", "5000", "8191", "two"]), V::I(1)));
    assert!(matches!(restore(&mut d, "one"), V::E(_)));
    assert_eq!(restore(&mut d, "two"), V::S("OK".into()));
    sb.kv.set_cluster(Some(view("b", 5000, true)));
    assert!(matches!(restore(&mut d, "two"), V::E(_)), "it has the slots by now");
    sb.kv.set_cluster(Some(view("b", 8192, true)));
    // a new leader takes the slots over at once, and the former one has no say in it any more
    assert_eq!(c.cmd(&["RYNTAR.MIGRATE", &to, "5000", "8191", "t1b"]), V::I(1));
    c.cmd(&["RYNTAR.UNBLOCK", "5000", "8191", "t1"]);
    assert!(moving(c.cmd(&["SET", "bar", "2"])));
    c.cmd(&["RYNTAR.UNBLOCK", "5000", "8191", "t1b"]);
    assert_eq!(c.cmd(&["SET", "bar", "3"]), V::S("OK".into()));
    // the whole way: copied, given away, dropped
    assert_eq!(c.cmd(&["RYNTAR.MIGRATE", &to, "5000", "8191", "t3"]), V::I(1));
    sa.kv.set_cluster(Some(view("a", 5000, true)));
    sb.kv.set_cluster(Some(view("b", 5000, true)));
    assert!(matches!(c.cmd(&["RYNTAR.DROPSLOTS", "5000", "8191", "t1"]), V::E(_)));
    assert_eq!(c.cmd(&["RYNTAR.DROPSLOTS", "5000", "8191", "t3"]), V::I(1));
    assert_eq!(Cli::new(sb.addr).cmd(&["GET", "bar"]), b("3"));
    // the HTTP side: a script goes to the shard of its keys, its text to every shard
    let v = |a: &[&str]| a.iter().map(|x| x.as_bytes().to_vec()).collect::<Vec<_>>();
    let get = "return redis.call('GET', KEYS[1])";
    let r = sa.kv.call_routed(v(&["EVAL", get, "1", "bar"]));
    assert!(matches!(&r, rdb_kv::resp::Reply::Bulk(x) if x == b"3"), "{r:?}");
    let rdb_kv::resp::Reply::Bulk(sha) = sa.kv.call_routed(v(&["SCRIPT", "LOAD", "return 7"])) else {
        panic!("no digest")
    };
    let sha = String::from_utf8(sha).unwrap();
    assert_eq!(Cli::new(sb.addr).cmd(&["EVALSHA", &sha, "0"]), V::I(7));
    assert!(
        matches!(sa.kv.call_here(v(&["XADD", "bar", "*", "a", "1"])), rdb_kv::resp::Reply::Err(e) if e.starts_with("MOVED"))
    );
    sa.stop();
    sb.stop();
}

#[test]
fn search_parameters_and_the_memory_of_what_is_built() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&[
        "FT.CREATE",
        "ix",
        "PREFIX",
        "1",
        "d:",
        "SCHEMA",
        "t",
        "TEXT",
        "n",
        "NUMERIC",
    ]);
    for i in 0..200 {
        c.cmd(&["HSET", &format!("d:{i}"), "t", "hello world", "n", &i.to_string()]);
    }
    let before = s.kv.used_memory();
    let q = [
        "FT.SEARCH",
        "ix",
        "@n:[$a $ab]",
        "NOCONTENT",
        "PARAMS",
        "4",
        "a",
        "10",
        "ab",
        "12",
        "DIALECT",
        "2",
    ];
    let V::A(r) = c.cmd(&q) else { panic!("no reply") };
    assert_eq!(r[0], V::I(3));
    assert!(s.kv.used_memory() > before + 200 * 300);
    let long = "x".repeat(200);
    assert!(matches!(
        c.cmd(&["FT.SEARCH", "ix", "$a", "PARAMS", "2", &long, "1", "DIALECT", "2"]),
        V::E(_)
    ));
    // what was built goes before any key, then keys go
    c.cmd(&["CONFIG", "SET", "maxmemory-policy", "allkeys-lru"]);
    c.cmd(&["CONFIG", "SET", "maxmemory", &(before + 10_000).to_string()]);
    c.cmd(&["SET", "x", "1"]);
    assert_eq!(c.cmd(&["DBSIZE"]), V::I(201));
    let half = s.kv.used_memory() / 2;
    c.cmd(&["CONFIG", "SET", "maxmemory", &half.to_string()]);
    c.cmd(&["SET", "x", "1"]);
    assert!(s.kv.used_memory() <= half + 1000);
    let V::I(left) = c.cmd(&["DBSIZE"]) else {
        panic!("no reply")
    };
    assert!((60..140).contains(&left), "{left}");
    s.stop();
}

#[test]
fn many_random_members_of_a_sorted_set() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    for i in 0..30 {
        let kv: Vec<String> = (0..1000)
            .flat_map(|k| [(i * 1000 + k).to_string(), format!("m{}", i * 1000 + k)])
            .collect();
        let mut a = vec!["ZADD", "z"];
        a.extend(kv.iter().map(String::as_str));
        c.cmd(&a);
    }
    let V::A(r) = c.cmd(&["ZRANDMEMBER", "z", "-50000", "WITHSCORES"]) else {
        panic!("no reply")
    };
    assert_eq!(r.len(), 100_000);
    for p in r.chunks(2) {
        let (V::B(m), V::B(s)) = (&p[0], &p[1]) else {
            panic!("{p:?}")
        };
        assert_eq!(&m[1..], &s[..]);
    }
    let V::A(all) = c.cmd(&["ZRANDMEMBER", "z", "40000"]) else {
        panic!("no reply")
    };
    let all: std::collections::HashSet<String> = all.iter().map(|x| format!("{x:?}")).collect();
    assert_eq!(all.len(), 30_000);
    s.stop();
}

#[test]
fn a_group_may_have_the_name_of_an_option_and_a_quiet_wait_changes_nothing() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["XGROUP", "CREATE", "s", "streams", "$", "MKSTREAM"]);
    let addr = s.addr;
    let t = rdb_common::thread::spawn(move || {
        let mut c = Cli::new(addr);
        c.cmd(&[
            "XREADGROUP",
            "GROUP",
            "streams",
            "block",
            "BLOCK",
            "5000",
            "STREAMS",
            "s",
            ">",
        ])
    });
    std::thread::sleep(Duration::from_millis(300));
    // (the consumer waits and tries again now and then: that is no change of the stream)
    c.cmd(&["WATCH", "s"]);
    std::thread::sleep(Duration::from_millis(400));
    c.cmd(&["MULTI"]);
    c.cmd(&["XADD", "s", "7-1", "f", "v"]);
    assert_eq!(c.cmd(&["EXEC"]), V::A(vec![b("7-1")]));
    assert!(matches!(t.join().unwrap(), V::A(l) if l.len() == 1));
    // (a new consumer is a change, even when there is nothing for it)
    let x = c.cmd(&["XREADGROUP", "GROUP", "streams", "c2", "STREAMS", "s", ">"]);
    assert_eq!(x, V::NilArray);
    assert!(matches!(c.cmd(&["XINFO", "CONSUMERS", "s", "streams"]), V::A(l) if l.len() == 2));
    s.stop();
}

#[test]
fn a_watched_key_is_checked_where_the_first_command_runs() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    // (many keys at once, each of them twice)
    let many: Vec<String> = (0..50_000).map(|i| format!("w{}", i % 25_000)).collect();
    let mut all = vec!["WATCH"];
    all.extend(many.iter().map(|k| k.as_str()));
    let t = Instant::now();
    assert_eq!(c.cmd(&all), V::S("OK".into()));
    assert!(t.elapsed() < secs(5), "{:?}", t.elapsed());
    c.cmd(&["MULTI"]);
    c.cmd(&["INFO", "server"]);
    c.cmd(&["CLIENT", "ID"]);
    c.cmd(&["SET", "w1", "mine"]);
    assert!(matches!(c.cmd(&["EXEC"]), V::A(l) if l.len() == 3));
    c.cmd(&["WATCH", "w1"]);
    Cli::new(s.addr).cmd(&["SET", "w1", "theirs"]);
    c.cmd(&["MULTI"]);
    c.cmd(&["INFO", "server"]);
    c.cmd(&["SET", "w1", "mine"]);
    assert_eq!(c.cmd(&["EXEC"]), V::NilArray);
    assert_eq!(c.cmd(&["GET", "w1"]), b("theirs"));
    s.stop();
}

#[test]
fn a_bitfield_far_into_a_string_writes_its_own_bytes_only() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["SET", "b", &"a".repeat(64)]);
    // (a write across two bytes, one past the end, a read far behind it)
    let r = c.cmd(&[
        "BITFIELD",
        "b",
        "SET",
        "u8",
        "84",
        "255",
        "GET",
        "u8",
        "80",
        "INCRBY",
        "u8",
        "800",
        "7",
        "GET",
        "u8",
        "4000000000",
    ]);
    assert_eq!(r, V::A(vec![V::I(22), V::I(111), V::I(7), V::I(0)]));
    let V::B(v) = c.cmd(&["GET", "b"]) else { panic!() };
    let mut want = "a".repeat(64).into_bytes();
    want.resize(101, 0);
    (want[10], want[11], want[100]) = (0x6f, 0xf1, 7);
    assert_eq!(v, want);
    // (an operation that fails on a missing key still makes it, as in Redis)
    assert_eq!(
        c.cmd(&["BITFIELD", "n", "OVERFLOW", "FAIL", "INCRBY", "u2", "16", "9"]),
        V::A(vec![V::Nil])
    );
    assert_eq!(c.cmd(&["STRLEN", "n"]), V::I(3));
    s.stop();
}

#[test]
fn a_proxy_follows_the_shard_and_finds_the_script_to_kill() {
    use rdb_kv::cluster::{Node, Shard, View};
    let (sa, sb, p) = (start(None), start(None), start(None));
    let node = |id: &str, s: &Server| Node {
        id: id.into(),
        host: "127.0.0.1".into(),
        port: s.addr.port(),
        offset: 0,
    };
    // (`at`: where the slots of the first shard end)
    let view = |me: &str, at: u16, epoch: u64| View {
        shards: vec![
            Shard {
                slots: vec![(0, at)],
                primary: Some(node("a", &sa)),
                replicas: vec![],
            },
            Shard {
                slots: vec![(at + 1, 16383)],
                primary: Some(node("b", &sb)),
                replicas: vec![],
            },
        ],
        me: me.into(),
        epoch,
        extra: vec![node("p", &p)],
    };
    // ("foo" is in slot 12182: the shards know that it moved to a, the proxy does not)
    sa.kv.set_cluster(Some(view("a", 13000, 2)));
    sb.kv.set_cluster(Some(view("b", 13000, 2)));
    p.kv.proxy.store(true, std::sync::atomic::Ordering::Relaxed);
    p.kv.set_cluster(Some(view("p", 8191, 1)));
    let mut c = Cli::new(p.addr);
    assert_eq!(c.cmd(&["SET", "foo", "1"]), V::S("OK".into()));
    let get = "return redis.call('GET', KEYS[1])";
    assert_eq!(c.cmd(&["EVAL", get, "1", "foo"]), b("1"));
    assert_eq!(Cli::new(sa.addr).cmd(&["GET", "foo"]), b("1"));
    // (a script that does not end runs on b, the second shard)
    let key = (0..)
        .map(|i| format!("z{i}"))
        .find(|k| rdb_kv::cluster::slot(k.as_bytes()) > 13000)
        .unwrap();
    let addr = p.addr;
    let t = rdb_common::thread::spawn(move || Cli::new(addr).cmd(&["EVAL", "while true do end", "1", &key]));
    until("the script to run", || c.cmd(&["SCRIPT", "KILL"]) == V::S("OK".into()));
    assert!(matches!(t.join().unwrap(), V::E(_)));
    assert!(matches!(c.cmd(&["SCRIPT", "KILL"]), V::E(e) if e.starts_with("NOTBUSY")));
    for s in [sa, sb, p] {
        s.stop();
    }
}

/// Two shards (the first has the slots up to 8191) and a proxy.
fn proxied() -> (Server, Server, Server, impl Fn(&str, u16) -> rdb_kv::cluster::View) {
    use rdb_kv::cluster::{Node, Shard, View};
    let (sa, sb, p) = (start(None), start(None), start(None));
    let node = |id: &str, s: &Server| Node {
        id: id.into(),
        host: "127.0.0.1".into(),
        port: s.addr.port(),
        offset: 0,
    };
    let (a, b, x) = (node("a", &sa), node("b", &sb), node("p", &p));
    let view = move |me: &str, at: u16| View {
        shards: vec![
            Shard {
                slots: vec![(0, at)],
                primary: Some(a.clone()),
                replicas: vec![],
            },
            Shard {
                slots: vec![(at + 1, 16383)],
                primary: Some(b.clone()),
                replicas: vec![],
            },
        ],
        me: me.into(),
        epoch: 1,
        extra: vec![x.clone()],
    };
    for (s, me) in [(&sa, "a"), (&sb, "b"), (&p, "p")] {
        s.kv.set_cluster(Some(view(me, 8191)));
    }
    p.kv.proxy.store(true, std::sync::atomic::Ordering::Relaxed);
    (sa, sb, p, view)
}

#[test]
fn a_script_does_not_send_a_proxy_anywhere() {
    let (sa, sb, p, _) = proxied();
    let other = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    other.set_nonblocking(true).unwrap();
    let mut c = Cli::new(p.addr);
    let to = other.local_addr().unwrap().to_string();
    for addr in [to, sa.addr.to_string(), sb.addr.to_string()] {
        for word in ["MOVED 1", "TRYAGAIN"] {
            let s = format!("redis.call('INCR', KEYS[1]) return redis.error_reply('{word} {addr}')");
            c.cmd(&["DEL", "n"]);
            assert_eq!(c.cmd(&["EVAL", &s, "1", "n"]), V::E(format!("{word} {addr}")));
            // (it ran once)
            assert_eq!(c.cmd(&["GET", "n"]), b("1"));
        }
    }
    assert!(
        other.accept().is_err(),
        "the proxy connected to an address of the script"
    );
    for s in [sa, sb, p] {
        s.stop();
    }
}

#[test]
fn a_transaction_of_a_proxy_knows_what_was_watched() {
    // ("bar" is in slot 5061, on a; "foo" in slot 12182, on b)
    let (sa, sb, p, view) = proxied();
    let (mut c, mut o) = (Cli::new(p.addr), Cli::new(p.addr));
    let ok = || V::S("OK".into());
    let run = |c: &mut Cli, cmd: &[&str]| {
        assert_eq!(c.cmd(&["MULTI"]), V::S("OK".into()));
        c.cmd(cmd);
        c.cmd(&["EXEC"])
    };
    // the keys of another shard
    assert_eq!(c.cmd(&["WATCH", "bar"]), ok());
    assert!(matches!(run(&mut c, &["SET", "foo", "1"]), V::E(e) if e.starts_with("CROSSSLOT")));
    assert_eq!(c.cmd(&["GET", "foo"]), V::Nil);
    assert_eq!(c.cmd(&["WATCH", "bar"]), ok());
    assert!(matches!(c.cmd(&["WATCH", "foo"]), V::E(e) if e.starts_with("CROSSSLOT")));
    // a change, with and without keys in the transaction
    for cmd in [&["SET", "bar", "2"][..], &["PING"]] {
        c.cmd(&["UNWATCH"]);
        assert_eq!(c.cmd(&["WATCH", "bar"]), ok());
        o.cmd(&["SET", "bar", "1"]);
        assert_eq!(run(&mut c, cmd), V::NilArray, "{cmd:?}");
        // (nothing is watched any more)
        o.cmd(&["SET", "bar", "1"]);
        assert!(matches!(run(&mut c, cmd), V::A(_)), "{cmd:?}");
    }
    // no change
    assert_eq!(c.cmd(&["WATCH", "bar"]), ok());
    assert!(matches!(run(&mut c, &["SET", "bar", "3"]), V::A(_)));
    // given up
    assert_eq!(c.cmd(&["WATCH", "bar"]), ok());
    c.cmd(&["MULTI"]);
    c.cmd(&["DISCARD"]);
    o.cmd(&["SET", "bar", "4"]);
    assert!(matches!(run(&mut c, &["SET", "bar", "5"]), V::A(_)));
    // the slot goes to another node meanwhile
    assert_eq!(c.cmd(&["WATCH", "bar"]), ok());
    for (s, me) in [(&sa, "a"), (&sb, "b"), (&p, "p")] {
        s.kv.set_cluster(Some(view(me, 5000)));
    }
    assert_eq!(run(&mut c, &["SET", "bar", "6"]), V::NilArray);
    assert_eq!(c.cmd(&["GET", "bar"]), V::Nil);
    for s in [sa, sb, p] {
        s.stop();
    }
}

/// A primary that restarted with fewer records than its replica waits to be chosen, or not: until then nobody copies it.
#[test]
fn a_node_that_is_no_primary_gives_nobody_its_keys() {
    use std::sync::atomic::Ordering::Relaxed;
    let (p, r) = (start(None), start(None));
    Cli::new(r.addr).cmd(&["SET", "a", "1"]);
    p.kv.repl.replica.store(true, Relaxed);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (kv, addr, st) = (r.kv.clone(), p.addr.to_string(), stop.clone());
    let t = rdb_common::thread::spawn(move || kv.replicate(addr, None, st));
    std::thread::sleep(Duration::from_millis(700));
    assert_eq!(Cli::new(r.addr).cmd(&["GET", "a"]), b("1"));
    p.kv.promote();
    until("the replica to follow", || r.kv.repl.linked.load(Relaxed));
    stop.store(true, Relaxed);
    t.join().unwrap();
    r.stop();
    p.stop();
}

#[test]
fn blocking_reads_take_their_options_in_any_order() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["XGROUP", "CREATE", "s", "block", "$", "MKSTREAM"]);
    for q in [
        [
            "XREADGROUP",
            "BLOCK",
            "5000",
            "GROUP",
            "block",
            "block",
            "STREAMS",
            "s",
            ">",
        ],
        [
            "XREADGROUP",
            "GROUP",
            "block",
            "block",
            "BLOCK",
            "5000",
            "STREAMS",
            "s",
            ">",
        ],
    ] {
        let addr = s.addr;
        let t = rdb_common::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            Cli::new(addr).cmd(&["XADD", "s", "*", "f", "v"])
        });
        assert!(matches!(c.cmd(&q), V::A(_)), "{q:?}");
        t.join().unwrap();
    }
    s.stop();
}

/// What a search builds is not kept where there is no room, and goes with its index.
#[test]
fn what_a_search_built_makes_no_write_fail() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let make = [
        "FT.CREATE",
        "i",
        "ON",
        "HASH",
        "PREFIX",
        "1",
        "d:",
        "SCHEMA",
        "t",
        "TEXT",
    ];
    c.cmd(&make);
    for i in 0..500 {
        let t = (0..40).map(|w| format!("w{i}x{w}")).collect::<Vec<_>>().join(" ");
        c.cmd(&["HSET", &format!("d:{i}"), "t", &t]);
    }
    let bare = s.kv.used_memory();
    let found = |c: &mut Cli| match c.cmd(&["FT.SEARCH", "i", "*", "LIMIT", "0", "0"]) {
        V::A(v) => v[0] == V::I(500),
        _ => false,
    };
    assert!(found(&mut c));
    assert!(s.kv.used_memory() > bare + 100_000);
    // room for the keys and a little more
    for policy in ["noeviction", "allkeys-lru"] {
        c.cmd(&["CONFIG", "SET", "maxmemory-policy", policy]);
        c.cmd(&["CONFIG", "SET", "maxmemory", "0"]);
        assert!(found(&mut c));
        c.cmd(&["CONFIG", "SET", "maxmemory", &(bare + 20_000).to_string()]);
        assert_eq!(c.cmd(&["SET", "x", "1"]), V::S("OK".into()), "{policy}");
        assert!(found(&mut c));
        assert_eq!(c.cmd(&["SET", "x", "2"]), V::S("OK".into()), "{policy}");
        assert_eq!(c.cmd(&["DBSIZE"]), V::I(501), "{policy}");
    }
    c.cmd(&["CONFIG", "SET", "maxmemory", "0"]);
    assert!(found(&mut c));
    c.cmd(&["FT.DROPINDEX", "i"]);
    assert!(s.kv.used_memory() < bare + 10_000);
    c.cmd(&make);
    assert!(found(&mut c));
    c.cmd(&["FLUSHALL"]);
    assert!(s.kv.used_memory() < 10_000, "{}", s.kv.used_memory());
    s.stop();
}

/// The same with an index that is built in many parts, by itself, in a transaction, and beside another one.
#[test]
fn a_long_index_answers_where_there_is_no_room_to_keep_it() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    for i in ["i d:", "j e:"] {
        let (n, p) = i.split_once(' ').unwrap();
        c.cmd(&["FT.CREATE", n, "ON", "HASH", "PREFIX", "1", p, "SCHEMA", "t", "TEXT"]);
    }
    let write = |c: &mut Cli, p: &str, n: usize| {
        for i in 0..n {
            let t = (0..40).map(|w| format!("w{i}x{w}")).collect::<Vec<_>>().join(" ");
            c.cmd(&["HSET", &format!("{p}{i}"), "t", &t]);
        }
    };
    // (built in a transaction, in the time that a query has)
    let many = 6000 / slow() as usize;
    write(&mut c, "d:", many);
    write(&mut c, "e:", 400);
    let found = |c: &mut Cli, i: &str, n: i64| match c.cmd(&["FT.SEARCH", i, "*", "LIMIT", "0", "0"]) {
        V::A(v) => assert_eq!(v[0], V::I(n)),
        o => panic!("{i}: {o:?}"),
    };
    let max = s.kv.used_memory() + 20_000;
    c.cmd(&["CONFIG", "SET", "maxmemory", &max.to_string()]);
    for policy in ["noeviction", "allkeys-lru"] {
        c.cmd(&["CONFIG", "SET", "maxmemory-policy", policy]);
        found(&mut c, "i", many as i64);
        found(&mut c, "j", 400);
        c.cmd(&["MULTI"]);
        c.cmd(&["FT.SEARCH", "i", "*", "LIMIT", "0", "0"]);
        match c.cmd(&["EXEC"]) {
            V::A(v) => assert!(matches!(&v[0], V::A(r) if r[0] == V::I(many as i64)), "{v:?}"),
            o => panic!("{o:?}"),
        }
        assert_eq!(c.cmd(&["SET", "x", "1"]), V::S("OK".into()), "{policy}");
        assert_eq!(c.cmd(&["DBSIZE"]), V::I(many as i64 + 401), "{policy}");
        assert!(s.kv.used_memory() <= max);
    }
    // writes and another index go on while it is built
    let mut go_on = || {
        rdb_common::thread::scope(|t| {
            let (t0, mut longest) = (Instant::now(), Duration::ZERO);
            let long = t.spawn(|| {
                let mut c = Cli::new(s.addr);
                for _ in 0..3 {
                    found(&mut c, "i", many as i64);
                }
            });
            while !long.is_finished() {
                let t1 = Instant::now();
                assert_eq!(c.cmd(&["SET", "x", "2"]), V::S("OK".into()));
                longest = longest.max(t1.elapsed());
                found(&mut c, "j", 400);
            }
            // (one that waited for a build to end waited for a third of them all)
            longest < t0.elapsed() / 5
        })
    };
    assert!((0..5).any(|_| go_on()), "a write waits until an index is built");
    s.stop();
}

#[test]
fn a_restore_goes_on_past_the_memory_limit() {
    let (from, to) = (start(None), start(None));
    let mut c = Cli::new(from.addr);
    let big = "x".repeat(10_000);
    for i in 0..200 {
        c.cmd(&["SET", &format!("k{i}"), &big]);
    }
    let d = tmpdir("restore-limit");
    std::fs::create_dir_all(&d).unwrap();
    let f = d.join("dump");
    let mut w = std::fs::File::create(&f).unwrap();
    from.kv.dump().unwrap().write_to(&mut w).unwrap();
    drop(w);
    let mut c = Cli::new(to.addr);
    c.cmd(&["SET", "old", "1"]);
    c.cmd(&["CONFIG", "SET", "maxmemory", "1000000"]);
    assert_eq!(to.kv.restore(&[f]).unwrap(), 200);
    assert_eq!(c.cmd(&["DBSIZE"]), V::I(200));
    assert!(matches!(c.cmd(&["SET", "one", "more"]), V::E(e) if e.starts_with("OOM")));
    let _ = std::fs::remove_dir_all(&d);
    from.stop();
    to.stop();
}

/// The keys of a snapshot whose restore was cut off by the end of the process are not taken for all of them.
#[test]
fn half_a_restore_is_none_after_a_restart() {
    let d = tmpdir("half-restore");
    let s = start(Some(d.clone()));
    s.kv.set_meta("restore:half", b"1");
    Cli::new(s.addr).cmd(&["SET", "a", "1"]);
    s.stop();
    for n in [0, 1] {
        let s = start(Some(d.clone()));
        let mut c = Cli::new(s.addr);
        assert_eq!(c.cmd(&["DBSIZE"]), V::I(n));
        // (nothing is taken until the files are written anew)
        let from = std::time::Instant::now();
        while !matches!(c.cmd(&["SET", "b", "1"]), V::S(_)) {
            assert!(from.elapsed() < secs(20));
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        s.stop();
    }
    let _ = std::fs::remove_dir_all(&d);
}

/// What clients write while the keys are replaced would be in the way of theirs: a group or an entry of a stream that is
/// there already made an error, and with it all keys were lost.
#[test]
fn nobody_writes_while_a_snapshot_is_restored() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    for i in 0..20_000 {
        c.send(&["XADD", "st", &format!("{}-1", i + 1), "f", "v"]);
    }
    (0..20_000).for_each(|_| drop(c.read()));
    c.cmd(&["XGROUP", "CREATE", "st", "g", "0"]);
    let d = tmpdir("restore-writes");
    std::fs::create_dir_all(&d).unwrap();
    let f = d.join("dump");
    let mut w = std::fs::File::create(&f).unwrap();
    s.kv.dump().unwrap().write_to(&mut w).unwrap();
    drop(w);
    let over = std::sync::atomic::AtomicBool::new(false);
    let refused = std::sync::atomic::AtomicUsize::new(0);
    rdb_common::thread::scope(|t| {
        let writes: [&[&[&str]]; 4] = [
            &[&["XADD", "st", "*", "f", "new"]],
            &[&["XGROUP", "CREATE", "st", "g", "0", "MKSTREAM"]],
            &[&["EVAL", "return redis.call('XADD', KEYS[1], '*', 'f', 'new')", "1", "st"]],
            &[&["MULTI"], &["XADD", "st", "*", "f", "new"], &["EXEC"]],
        ];
        for w in writes {
            let (over, refused, addr) = (&over, &refused, s.addr);
            t.spawn(move || {
                let mut c = Cli::new(addr);
                while !over.load(std::sync::atomic::Ordering::Relaxed) {
                    let last = w.iter().map(|x| c.cmd(x)).last();
                    if format!("{last:?}").contains("LOADING") {
                        refused.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            });
        }
        // (two at a time: one waits for the other)
        let all: Vec<_> = (0..2)
            .map(|_| {
                t.spawn(|| {
                    (0..5)
                        .map(|_| s.kv.restore(std::slice::from_ref(&f)))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let all: Vec<_> = all.into_iter().map(|t| t.join()).collect();
        over.store(true, std::sync::atomic::Ordering::Relaxed);
        for r in all.into_iter().flat_map(|r| r.unwrap()) {
            assert_eq!(r.unwrap(), 1);
        }
    });
    assert!(refused.into_inner() > 0);
    // (and they write again)
    assert!(matches!(c.cmd(&["XLEN", "st"]), V::I(n) if n >= 20_000));
    assert_eq!(c.cmd(&["SET", "a", "1"]), V::S("OK".into()));
    let _ = std::fs::remove_dir_all(&d);
    s.stop();
}

/// The keys that go first may fill the queue of the indexes: the restore must not be refused for that, with the old keys
/// gone.
#[test]
fn a_restore_does_not_wait_for_the_indexes() {
    struct Full;
    impl rdb_kv::Hooks for Full {
        fn hashes(&self, _: Vec<rdb_kv::ctx::HashChange>) -> bool {
            true
        }
    }
    let (from, to) = (start(None), start(None));
    let mut c = Cli::new(from.addr);
    c.cmd(&["SET", "a", "1"]);
    c.cmd(&["HSET", "h", "f", "1"]);
    let d = tmpdir("restore-indexes");
    std::fs::create_dir_all(&d).unwrap();
    let f = d.join("dump");
    let mut w = std::fs::File::create(&f).unwrap();
    from.kv.dump().unwrap().write_to(&mut w).unwrap();
    drop(w);
    to.kv.set_hooks(Arc::new(Full));
    to.kv.declare_index("all", b"");
    let mut c = Cli::new(to.addr);
    c.cmd(&["HSET", "old", "f", "1"]);
    assert!(matches!(c.cmd(&["SET", "b", "1"]), V::E(e) if e.starts_with("OOM")));
    assert_eq!(to.kv.restore(&[f]).unwrap(), 2);
    assert_eq!(c.cmd(&["DBSIZE"]), V::I(2));
    let _ = std::fs::remove_dir_all(&d);
    from.stop();
    to.stop();
}

/// A hash that was deleted just before its slot went to another shard: that one is told, so that its document goes. What
/// goes because the slots do is no change for the indexes.
#[test]
fn a_deleted_hash_leaves_the_index_also_when_its_slot_moves() {
    use rdb_kv::cluster::{Node, Shard, View};
    use rdb_kv::ctx::HashChange;
    #[derive(Default)]
    struct Told(std::sync::Mutex<Vec<(String, bool)>>);
    impl rdb_kv::Hooks for Told {
        fn hashes(&self, all: Vec<HashChange>) -> bool {
            let all = all.into_iter().map(|c| (String::from_utf8(c.key).unwrap(), c.gone));
            self.0.lock().unwrap().extend(all);
            false
        }
    }
    let (sa, sb) = (start(None), start(None));
    let node = |id: &str, s: &Server| Node {
        id: id.into(),
        host: "127.0.0.1".into(),
        port: s.addr.port(),
        offset: 0,
    };
    // (`bar` is in slot 5061)
    let view = |me: &str, cut: u16| View {
        shards: vec![
            Shard {
                slots: vec![(0, cut - 1)],
                primary: Some(node("a", &sa)),
                replicas: vec![],
            },
            Shard {
                slots: vec![(cut, 16383)],
                primary: Some(node("b", &sb)),
                replicas: vec![],
            },
        ],
        me: me.into(),
        epoch: 1,
        extra: vec![],
    };
    let told = [&sa, &sb].map(|s| {
        let t = Arc::new(Told::default());
        s.kv.set_hooks(t.clone());
        s.kv.declare_index("all", b"");
        t
    });
    let take = |i: usize| std::mem::take(&mut *told[i].0.lock().unwrap());
    sa.kv.set_cluster(Some(view("a", 8192)));
    sb.kv.set_cluster(Some(view("b", 8192)));
    let mut c = Cli::new(sa.addr);
    c.cmd(&["HSET", "bar", "f", "1"]);
    c.cmd(&["HSET", "{bar}stays", "f", "1"]);
    c.cmd(&["DEL", "bar"]);
    let gone: Vec<HashChange> = vec![HashChange {
        index: "all".into(),
        key: b"bar".to_vec(),
        gone: true,
    }];
    assert_eq!(take(0).last(), Some(&("bar".to_string(), true)));
    assert_eq!(
        c.cmd(&["RYNTAR.MIGRATE", &sb.addr.to_string(), "5000", "8191", "t"]),
        V::I(1)
    );
    take(1);
    sa.kv.set_cluster(Some(view("a", 5000)));
    // (the other shard does not know yet that it has the slot)
    assert_eq!(sa.kv.pass_on(gone.clone()).len(), 1);
    sb.kv.set_cluster(Some(view("b", 5000)));
    assert!(sa.kv.pass_on(gone).is_empty());
    assert_eq!(take(1), [("bar".to_string(), true)]);
    assert_eq!(c.cmd(&["RYNTAR.DROPSLOTS", "5000", "8191", "t"]), V::I(1));
    assert_eq!(take(0), []);
    sa.stop();
    sb.stop();
}

/// Who reads entries for itself says how much of them it wants: that many, one at least, and the rest is not pending.
#[test]
fn a_reader_of_entries_gets_as_much_as_it_asks_for() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["XGROUP", "CREATE", "st", "g", "0", "MKSTREAM"]);
    let long = "x".repeat(100_000);
    for _ in 0..20 {
        c.cmd(&["XADD", "st", "*", "f", &long]);
    }
    let read = |bytes: usize| {
        let a = ["XREADGROUP", "GROUP", "g", "c", "COUNT", "500", "STREAMS", "st", ">"];
        let r = s.kv.call_part(a.map(|x| x.as_bytes().to_vec()).to_vec(), bytes);
        r.mem() / long.len()
    };
    assert_eq!(read(1), 1);
    let some = read(500_000);
    assert!((3..6).contains(&some), "{some}");
    let V::A(p) = c.cmd(&["XPENDING", "st", "g"]) else {
        panic!()
    };
    assert_eq!(p[0], V::I(1 + some as i64));
    assert_eq!(read(usize::MAX), 19 - some);
    s.stop();
}

/// Requests that name one thing again and again: the answer or the index would be many thousand times the document.
#[test]
fn what_a_command_repeats_is_counted() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let ok = V::S("OK".into());
    // an error for each of the values that are no numbers, with the path in it
    let words = format!(r#"{{"a":[{}]}}"#, vec!["\"x\""; 20_000].join(","));
    assert_eq!(c.cmd(&["JSON.SET", "words", "$", &words]), ok);
    let path = format!("$[{},'a'][*]", vec!["'none'"; 20_000].join(","));
    let nulls = format!("[{}]", vec!["null"; 20_000].join(","));
    assert_eq!(c.cmd(&["JSON.NUMINCRBY", "words", &path, "1"]), b(&nulls));
    assert!(
        matches!(c.cmd(&["JSON.NUMINCRBY", "words", ".a[0]", "1"]), V::E(e) if e.contains("does not contains a number"))
    );
    // an index of one value named many times
    let text = "word ".repeat(20_000);
    let path = format!("$[{}]", vec!["'t'"; 20_000].join(","));
    let new = [
        "FT.CREATE",
        "many",
        "ON",
        "JSON",
        "SCHEMA",
        &path,
        "AS",
        "t",
        "TEXT",
        "$.n",
        "AS",
        "n",
        "NUMERIC",
    ];
    assert_eq!(c.cmd(&new), ok);
    assert_eq!(
        c.cmd(&["JSON.SET", "d", "$", &format!(r#"{{"t":"{text}","n":1}}"#)]),
        ok
    );
    assert_eq!(
        c.cmd(&["FT.SEARCH", "many", "word", "NOCONTENT"]),
        V::A(vec![V::I(1), b("d")])
    );
    // (a value named twice is there once, so the document of an ordinary size is indexed)
    let new = [
        "FT.CREATE",
        "twice",
        "ON",
        "JSON",
        "SCHEMA",
        "$['w','w','w']",
        "AS",
        "w",
        "TEXT",
    ];
    assert_eq!(c.cmd(&new), ok);
    assert_eq!(c.cmd(&["JSON.SET", "e", "$", r#"{"w":"x x x"}"#]), ok);
    assert_eq!(
        c.cmd(&["FT.SEARCH", "twice", "x", "NOCONTENT"]),
        V::A(vec![V::I(1), b("e")])
    );
    // a word repeated in a union: the places of it are read once
    assert_eq!(
        c.cmd(&["FT.CREATE", "words", "PREFIX", "1", "w:", "SCHEMA", "t", "TEXT"]),
        ok
    );
    assert_eq!(
        c.cmd(&["HSET", "w:1", "t", &format!("{} x", "w ".repeat(100_000))]),
        V::I(1)
    );
    let q = format!("({}) x", vec!["w"; 20_000].join("|"));
    assert!(matches!(c.cmd(&["FT.SEARCH", "words", &q, "NOCONTENT"]), V::A(a) if a.len() == 2));
    // a property to group by named many times
    assert_eq!(
        c.cmd(&["FT.CREATE", "one", "PREFIX", "1", "h", "SCHEMA", "g", "TAG", "SORTABLE"]),
        ok
    );
    let long = "g".repeat(1 << 20);
    assert_eq!(c.cmd(&["HSET", "h", "g", &long]), V::I(1));
    let count = "5000".to_string();
    let mut q = vec!["FT.AGGREGATE", "one", "*", "GROUPBY", &count];
    q.extend(vec!["@g"; 5000]);
    assert_eq!(c.cmd(&q), V::A(vec![V::I(1), arr(&["g", &long])]));
    s.stop();
}

/// The deepest path on the deepest document, on the stack of a thread that runs commands.
#[test]
fn a_path_of_nested_filters_ends_on_the_stack_there_is() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let doc = format!("{}[1]{}", r#"{"a":"#.repeat(120), "}".repeat(120));
    assert_eq!(c.cmd(&["JSON.SET", "deep", "$", &doc]), V::S("OK".into()));
    let to = format!("$.{}", vec!["a"; 120].join("."));
    let mut path = format!("{to}[?(@==1)]");
    for _ in 0..62 {
        path = format!("{to}[?({path})]");
    }
    let refused = |v: V| matches!(v, V::E(e) if e.contains("selects too many values"));
    assert!(refused(c.cmd(&["JSON.GET", "deep", &path])));
    assert!(refused(c.cmd(&["JSON.DEL", "deep", &path])));
    // (the thread of a replica that applies the command may have the usual stack of 2 MB only)
    let kv = s.kv.clone();
    let del = ["JSON.DEL", "deep", &path].map(|a| a.as_bytes().to_vec()).to_vec();
    let small = rdb_common::thread::Builder::new().stack_size(2 << 20);
    let r = small.spawn(move || kv.call(del)).unwrap().join().unwrap();
    assert!(matches!(r, rdb_kv::resp::Reply::Err(_)));
    assert_eq!(c.cmd(&["PING"]), V::S("PONG".into()));
    s.stop();
}

/// What a client says about its replies, its watches and its connection holds where a proxy passes the commands on.
#[test]
fn a_proxy_keeps_to_what_the_client_asked_for() {
    let (sa, sb, p, _) = proxied();
    let mut c = Cli::new(p.addr);
    let ok = || V::S("OK".into());
    // no reply to one command, and to none
    c.send(&["CLIENT", "REPLY", "SKIP"]);
    c.send(&["SET", "bar", "1"]);
    assert_eq!(c.cmd(&["PING"]), V::S("PONG".into()));
    c.send(&["CLIENT", "REPLY", "OFF"]);
    c.send(&["SET", "bar", "2"]);
    c.send(&["GET", "foo"]);
    assert_eq!(c.cmd(&["CLIENT", "REPLY", "ON"]), ok());
    assert_eq!(c.cmd(&["GET", "bar"]), b("2"));
    // another version of the protocol means another connection to the shard, which watches nothing
    let mut o = Cli::new(p.addr);
    assert_eq!(c.cmd(&["WATCH", "bar"]), ok());
    c.cmd(&["HELLO", "3"]);
    o.cmd(&["SET", "bar", "3"]);
    c.cmd(&["MULTI"]);
    c.cmd(&["SET", "bar", "4"]);
    assert_eq!(c.cmd(&["EXEC"]), V::Nil);
    assert_eq!(o.cmd(&["GET", "bar"]), b("3"));
    assert!(matches!(c.cmd(&["CLIENT", "TRACKING", "ON"]), V::E(e) if e.contains("proxy")));
    // the replies before a command that waits
    let mut w = Cli::new(p.addr);
    w.send(&["SET", "bar", "5"]);
    w.send(&["BLPOP", "foo", "0"]);
    assert_eq!(w.read(), ok());
    assert_eq!(o.cmd(&["RPUSH", "foo", "x"]), V::I(1));
    assert_eq!(w.read(), arr(&["foo", "x"]));
    // the keys of all shards are not those of the proxy
    o.cmd(&["MULTI"]);
    assert!(matches!(o.cmd(&["DBSIZE"]), V::E(_)));
    assert!(matches!(o.cmd(&["EXEC"]), V::E(e) if e.starts_with("EXECABORT")));
    let V::B(sha) = o.cmd(&["SCRIPT", "LOAD", "return 7"]) else {
        panic!("no digest")
    };
    o.cmd(&["MULTI"]);
    o.cmd(&["EVALSHA", &String::from_utf8(sha).unwrap(), "0"]);
    assert_eq!(o.cmd(&["EXEC"]), V::A(vec![V::I(7)]));
    // keys in very many slots
    let names: Vec<String> = (0..1000).map(|i| format!("k{i}")).collect();
    let mut set = vec!["MSET"];
    names.iter().for_each(|n| set.extend([n.as_str(), n.as_str()]));
    assert_eq!(o.cmd(&set), ok());
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    assert_eq!(o.cmd(&[&["MGET"][..], &names].concat()), arr(&names));
    assert_eq!(o.cmd(&[&["DEL"][..], &names].concat()), V::I(1000));
    for s in [sa, sb, p] {
        s.stop();
    }
}

/// A value longer than one payload goes to the other shard in several, and is the same there.
#[test]
fn a_long_value_moves_in_parts() {
    let (sa, sb, p, view) = proxied();
    let mut c = Cli::new(sa.addr);
    let long = "x".repeat(20_000);
    for i in 0..700 {
        c.cmd(&["RPUSH", "bar", &format!("{i}{long}")]);
    }
    c.cmd(&["PEXPIRE", "bar", "600000"]);
    let to = sb.addr.to_string();
    assert_eq!(c.cmd(&["RYNTAR.MIGRATE", &to, "5000", "8191", "t"]), V::I(1));
    let was = c.cmd(&["LRANGE", "bar", "0", "-1"]);
    for (s, me) in [(&sa, "a"), (&sb, "b"), (&p, "p")] {
        s.kv.set_cluster(Some(view(me, 4999)));
    }
    let mut d = Cli::new(sb.addr);
    assert!(d.cmd(&["LRANGE", "bar", "0", "-1"]) == was);
    assert!(matches!(d.cmd(&["PTTL", "bar"]), V::I(t) if t > 500_000 && t <= 600_000));
    for s in [sa, sb, p] {
        s.stop();
    }
}

/// The records of one command are all in the journal, or none is.
#[test]
fn a_command_of_several_records_is_journaled_as_one() {
    let dir = tmpdir("together");
    let s = start(Some(dir.clone()));
    let mut c = Cli::new(s.addr);
    for i in 0..200 {
        c.cmd(&["RPUSH", "l", &i.to_string()]);
    }
    assert_eq!(c.cmd(&["SORT", "l", "BY", "nosort", "STORE", "m"]), V::I(200));
    s.stop();
    fn files(d: &std::path::Path, out: &mut Vec<u8>) {
        for e in std::fs::read_dir(d).unwrap().flatten() {
            match e.path().is_dir() {
                true => files(&e.path(), out),
                false => out.extend(std::fs::read(e.path()).unwrap()),
            }
        }
    }
    let mut all = Vec::new();
    files(&dir, &mut all);
    let all = String::from_utf8_lossy(&all).into_owned();
    let first = all.find("MULTI").expect("a transaction");
    assert!(all[first..].contains("EXEC"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn large_integers_random_members_and_sources_named_twice() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&[
        "JSON.SET",
        "j",
        "$",
        r#"{"a":[{"id":9007199254740993},{"id":9007199254740992}]}"#,
    ]);
    assert_eq!(
        c.cmd(&["JSON.GET", "j", "$.a[?(@.id==9007199254740993)].id"]),
        b("[9007199254740993]")
    );
    let names: Vec<String> = (0..1000).map(|i| i.to_string()).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    c.cmd(&[&["SADD", "s"][..], &names].concat());
    for n in ["1", "10", "900", "5000"] {
        let V::A(v) = c.cmd(&["SRANDMEMBER", "s", n]) else {
            panic!("no array")
        };
        let mut seen: Vec<String> = v.iter().map(|x| format!("{x:?}")).collect();
        seen.sort();
        seen.dedup();
        assert_eq!(seen.len(), n.parse::<usize>().unwrap().min(1000));
    }
    c.cmd(&["SET", "x", "ab"]);
    c.cmd(&["SET", "y", "c"]);
    for (op, keys, is) in [
        ("XOR", &["x", "x"][..], "\0\0"),
        ("XOR", &["x", "x", "x"], "ab"),
        ("XOR", &["y", "x", "x"], "c\0"),
        ("AND", &["x", "x"], "ab"),
        ("OR", &["x", "y", "x"], "cb"),
    ] {
        assert_eq!(c.cmd(&[&["BITOP", op, "z"][..], keys].concat()), V::I(2));
        assert_eq!(c.cmd(&["GET", "z"]), b(is), "{op} {keys:?}");
    }
    c.cmd(&["RPUSH", "l", "x"]);
    c.cmd(&["SET", "w_x", &format!("1{}", " ".repeat(5000))]);
    assert!(matches!(c.cmd(&["SORT", "l", "BY", "w_*"]), V::E(_)));
    s.stop();
}

/// A client that waits, has sent more, and goes away takes nothing.
#[test]
fn a_waiting_client_that_went_away_takes_nothing() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.send(&["BLPOP", "q", "0"]);
    c.send(&["PING"]);
    std::thread::sleep(Duration::from_millis(300));
    drop(c);
    std::thread::sleep(Duration::from_secs(2));
    let mut o = Cli::new(s.addr);
    assert_eq!(o.cmd(&["RPUSH", "q", "x"]), V::I(1));
    assert_eq!(o.cmd(&["LLEN", "q"]), V::I(1));
    s.stop();
}

/// What scripts give and take is as in Redis, and none of them can hold the server by one call of the interpreter.
#[test]
fn scripts_keep_digits_holes_lines_and_the_time() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let mut ev = |x: &str| c.cmd(&["EVAL", x, "0"]);
    ev("redis.call('SET', 'n', 1734567890.123456) redis.call('SET', 'm', 0.1 + 0.2)");
    assert_eq!(ev("return redis.call('GET', 'n')"), b("1734567890.123456"));
    assert_eq!(ev("return redis.call('GET', 'm')"), b("0.30000000000000004"));
    assert_eq!(ev("return cjson.encode({1, nil, 3})"), b("[1,null,3]"));
    assert_eq!(ev("return cjson.encode({})"), b("{}"));
    assert!(
        matches!(ev("local t = {} t[1] = 1 t[100] = 1 return cjson.encode(t)"), V::E(e) if e.contains("excessively sparse"))
    );
    let own = "local t = {} t[100] = 1 cjson.encode_sparse_array(true) local x = cjson.encode(t) cjson.encode_sparse_array(false) return x";
    assert_eq!(ev(own), b("{\"100\":1}"));
    // a status of two lines is one reply
    assert_eq!(ev("return {ok = 'a\\r\\n+b'}"), V::S("a  +b".into()));
    assert_eq!(ev("return 1"), V::I(1));
    // one instruction that would run for years
    for x in [
        "return string.find(string.rep('a', 5000), string.rep('.-', 6) .. 'b')",
        "return string.find(string.rep('a', 4000000), string.rep('a', 2000000) .. 'b', 1, true)",
        "local t = {} for i = 1, 300000 do t[i] = i end while true do table.insert(t, 1, 0) end",
    ] {
        let mut k = Cli::new(s.addr);
        k.send(&["EVAL", x, "0"]);
        std::thread::sleep(Duration::from_millis(700));
        let mut o = Cli::new(s.addr);
        until("the script is stopped", || {
            o.cmd(&["SCRIPT", "KILL"]) != V::S("OK".into())
        });
        assert!(matches!(k.read(), V::E(e) if e.contains("killed")), "{x}");
        assert_eq!(o.cmd(&["PING"]), V::S("PONG".into()));
    }
    s.stop();
}

/// Lua keeps the name of a chunk while it reads the chunk.
#[test]
fn the_name_of_a_chunk_outlives_the_reading_of_it() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let x = "collectgarbage('setpause', 0) for i = 1, 300 do \
             local ok, e = loadstring('local a = {' .. string.rep('\"' .. i .. 'x\", ', 500) .. '} = 1', 'name' .. i) \
             if ok or not string.find(e, 'name' .. i, 1, true) then return e or 'loaded' end end return 'ok'";
    let r = c.cmd(&["EVAL", x, "0"]);
    // (the sandbox may have no `collectgarbage`)
    let r = match r {
        V::E(_) => c.cmd(&["EVAL", x.strip_prefix("collectgarbage('setpause', 0) ").unwrap(), "0"]),
        r => r,
    };
    assert_eq!(r, b("ok"));
    s.stop();
}

/// The keys of every database are counted, and a random one is found however few there are.
#[test]
fn few_keys_are_found_and_counted_in_their_databases() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmd(&["RANDOMKEY"]), V::Nil);
    c.cmd(&["SET", "one", "1"]);
    for _ in 0..50 {
        assert_eq!(c.cmd(&["RANDOMKEY"]), b("one"));
    }
    c.cmd(&["SELECT", "3"]);
    assert_eq!(c.cmd(&["RANDOMKEY"]), V::Nil);
    for k in ["a", "b", "c"] {
        c.cmd(&["SET", k, "1", "EX", "1000"]);
    }
    c.cmd(&["PERSIST", "a"]);
    c.cmd(&["DEL", "b"]);
    let mut seen = std::collections::HashSet::new();
    for _ in 0..200 {
        let V::B(k) = c.cmd(&["RANDOMKEY"]) else {
            panic!("no key")
        };
        seen.insert(k);
    }
    assert_eq!(seen.len(), 2);
    let V::B(i) = c.cmd(&["INFO", "keyspace"]) else {
        panic!("no text")
    };
    let i = String::from_utf8(i).unwrap();
    assert!(
        i.contains("db0:keys=1,expires=0") && i.contains("db3:keys=2,expires=1"),
        "{i}"
    );
    c.cmd(&["FLUSHDB"]);
    let V::B(i) = c.cmd(&["INFO", "keyspace"]) else {
        panic!("no text")
    };
    let i = String::from_utf8(i).unwrap();
    assert!(i.contains("db0:keys=1") && !i.contains("db3"), "{i}");
    s.stop();
}

/// A parameter of a search is a value, and what is not served is refused.
#[test]
fn parameters_of_a_search_are_no_syntax() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let ok = || V::S("OK".into());
    let schema = ["SCHEMA", "owner", "TAG", "text", "TEXT", "n", "NUMERIC"];
    let create = |more: &[&'static str]| [&["FT.CREATE", "i", "PREFIX", "1", "d:"][..], more, &schema].concat();
    for no in [&["FILTER", "@n > 1"][..], &["TEMPORARY", "9"], &["LANGUAGE", "german"]] {
        assert!(
            matches!(c.cmd(&create(no)), V::E(e) if e.contains("not supported")),
            "{no:?}"
        );
    }
    assert_eq!(c.cmd(&create(&["LANGUAGE", "english"])), ok());
    c.cmd(&["HSET", "d:1", "owner", "ann", "text", "red apple", "n", "5"]);
    c.cmd(&["HSET", "d:2", "owner", "bob", "text", "green pear", "n", "7"]);
    c.cmd(&["HSET", "d:3", "owner", "a|b c", "text", "blue", "n", "9"]);
    let mut find = |q: &str, p: &[&str]| {
        let n = p.len().to_string();
        let r = c.cmd(&[&["FT.SEARCH", "i", q, "NOCONTENT", "DIALECT", "2", "PARAMS", &n][..], p].concat());
        match r {
            V::A(v) => Ok(v[1..].iter().map(|x| format!("{x:?}")).collect::<Vec<_>>().len()),
            V::E(e) => Err(e),
            r => panic!("{r:?}"),
        }
    };
    assert_eq!(find("@owner:{$me}", &["me", "ann"]), Ok(1));
    assert_eq!(find("@owner:{$me}", &["me", "ann|bob"]), Ok(0));
    assert_eq!(find("@owner:{$me}", &["me", "a|b c"]), Ok(1));
    assert_eq!(
        find("@owner:{$me} @text:$q", &["me", "ann", "q", "x | @owner:{bob}"]),
        Ok(0)
    );
    assert_eq!(find("@text:$q", &["q", "*"]), Ok(0));
    assert_eq!(find("@text:$q", &["q", "red apple"]), Ok(1));
    assert_eq!(find("@text:$q*", &["q", "gre"]), Ok(1));
    assert_eq!(find("@text:%$q%", &["q", "peer"]), Ok(1));
    assert_eq!(find("@n:[$lo $hi]", &["lo", "6", "hi", "+inf"]), Ok(2));
    assert_eq!(find("@n:[($lo $hi]", &["lo", "7", "hi", "9"]), Ok(1));
    assert!(find("@n:[$lo $hi]", &["lo", "6 9] | @n:[0", "hi", "9"]).is_err());
    for no in ["WITHPAYLOADS", "WITHSORTKEYS", "INORDER", "EXPLAINSCORE"] {
        assert!(matches!(c.cmd(&["FT.SEARCH", "i", "*", no]), V::E(e) if e.contains("not supported")));
    }
    assert!(matches!(c.cmd(&["FT.SEARCH", "i", "*", "TIMEOUT", "500"]), V::A(_)));
    s.stop();
}

/// Names of consumers take memory, and a reader learns of entries it did not get.
#[test]
fn names_in_groups_are_counted_and_cut_histories_are_left_out() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let used = |c: &mut Cli| match c.cmd(&["MEMORY", "USAGE", "s"]) {
        V::I(n) => n,
        r => panic!("{r:?}"),
    };
    c.cmd(&["XADD", "s", "1-1", "a", "1"]);
    c.cmd(&["XGROUP", "CREATE", "s", "g", "0"]);
    let before = used(&mut c);
    let name = "n".repeat(100_000);
    c.cmd(&["XGROUP", "CREATECONSUMER", "s", "g", &name]);
    assert!(used(&mut c) > before + 100_000);
    c.cmd(&["XGROUP", "DELCONSUMER", "s", "g", &name]);
    assert!(used(&mut c) <= before + 200);
    // (the history of two streams, of which the first fills the reply: the second is not there, which is not the same as
    // being there with nothing left)
    let long = "x".repeat(100_000);
    for k in ["h1", "h2"] {
        c.cmd(&["XGROUP", "CREATE", k, "g", "0", "MKSTREAM"]);
        for _ in 0..3 {
            c.cmd(&["XADD", k, "*", "f", &long]);
        }
        c.cmd(&["XREADGROUP", "GROUP", "g", "me", "STREAMS", k, ">"]);
    }
    let history = |most: usize| {
        let ask = ["XREADGROUP", "GROUP", "g", "me", "STREAMS", "h1", "h2", "0", "0"];
        match s
            .kv
            .call_part(ask.iter().map(|w| w.as_bytes().to_vec()).collect(), most)
        {
            rdb_kv::resp::Reply::Array(v) => v.len(),
            r => panic!("{} bytes", r.mem()),
        }
    };
    assert_eq!((history(250_000), history(10_000_000)), (1, 2));
    c.cmd(&["CONFIG", "SET", "maxmemory", "1"]);
    assert!(matches!(c.cmd(&["XGROUP", "CREATECONSUMER", "s", "g", "x"]), V::E(e) if e.starts_with("OOM")));
    assert_eq!(c.cmd(&["XGROUP", "DESTROY", "s", "g"]), V::I(1));
    s.stop();
}

/// Over HTTP a command over all keys is of all shards, and one that cannot be is refused. A replica changes no library.
#[test]
fn commands_over_all_keys_and_roles() {
    let (sa, sb, p, _) = proxied();
    let v = |a: &[&str]| a.iter().map(|x| x.as_bytes().to_vec()).collect::<Vec<_>>();
    use rdb_kv::resp::Reply;
    Cli::new(sa.addr).cmd(&["SET", "bar", "1"]);
    Cli::new(sb.addr).cmd(&["SET", "foo", "1"]);
    for s in [&sa, &p] {
        assert!(matches!(s.kv.call_routed(v(&["DBSIZE"])), Reply::Int(2)));
        assert!(matches!(s.kv.call_routed(v(&["KEYS", "*"])), Reply::Array(a) if a.len() == 2));
        assert!(matches!(s.kv.call_routed(v(&["SCAN", "0"])), Reply::Err(_)));
    }
    assert!(matches!(p.kv.call_routed(v(&["FLUSHALL"])), Reply::Ok));
    assert!(matches!(sa.kv.call_routed(v(&["DBSIZE"])), Reply::Int(0)));
    let mut c = Cli::new(sa.addr);
    let lib = "#!lua name=l\nredis.register_function('f', function() return 1 end)";
    assert_eq!(c.cmd(&["FUNCTION", "LOAD", lib]), b("l"));
    sa.kv.repl.replica.store(true, std::sync::atomic::Ordering::Relaxed);
    for f in [
        &["FUNCTION", "FLUSH"][..],
        &["FUNCTION", "DELETE", "l"],
        &["FUNCTION", "LOAD", "REPLACE", lib],
    ] {
        assert!(matches!(c.cmd(f), V::E(e) if e.starts_with("READONLY")), "{f:?}");
    }
    sa.kv.repl.replica.store(false, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(c.cmd(&["FUNCTION", "DELETE", "l"]), V::S("OK".into()));
    for s in [sa, sb, p] {
        s.stop();
    }
}

/// Small differences from Redis 7.4 that an audit found.
#[test]
fn small_findings_answer_as_redis() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["SET", "s", "abc"]);
    assert_eq!(
        c.cmd(&["SCAN", "0", "TYPE", "STRING"]),
        V::A(vec![b("0"), V::A(vec![b("s")])])
    );
    assert_eq!(c.cmd(&["SETRANGE", "s", "1", ""]), V::I(3));
    assert_eq!(c.cmd(&["SETRANGE", "s", "1", "XY"]), V::I(3));
    assert_eq!(c.cmd(&["GET", "s"]), b("aXY"));
    c.cmd(&["PEXPIRE", "s", "9900"]);
    assert_eq!(c.cmd(&["TTL", "s"]), V::I(10));
    let sha = b("7b52009b64fd0a2a49e6d8a939753077792b0554");
    assert_eq!(c.cmd(&["EVAL", "return redis.sha1hex(12)", "0"]), sha);
    assert!(matches!(c.cmd(&["COMMAND", "GETKEYS", "GET"]), V::E(e) if e.contains("Invalid number of arguments")));
    // the entries of one consumer
    for i in 1..=6 {
        c.cmd(&["XADD", "x", &format!("{i}-0"), "f", "v"]);
    }
    c.cmd(&["XGROUP", "CREATE", "x", "g", "0"]);
    for who in ["a", "b", "a"] {
        c.cmd(&["XREADGROUP", "GROUP", "g", who, "COUNT", "2", "STREAMS", "x", ">"]);
    }
    let mut ids = |more: &[&str]| match c.cmd(&[&["XPENDING", "x", "g"], more].concat()) {
        V::A(l) => l
            .into_iter()
            .map(|e| match e {
                V::A(e) => format!("{:?}", e[0]),
                e => panic!("{e:?}"),
            })
            .collect::<Vec<_>>(),
        e => panic!("{e:?}"),
    };
    let of = |l: &[&str]| l.iter().map(|i| format!("{:?}", b(i))).collect::<Vec<_>>();
    assert_eq!(ids(&["-", "+", "10", "a"]), of(&["1-0", "2-0", "5-0", "6-0"]));
    assert_eq!(ids(&["2-0", "5-0", "10", "a"]), of(&["2-0", "5-0"]));
    assert_eq!(ids(&["-", "+", "3"]), of(&["1-0", "2-0", "3-0"]));
    assert_eq!(ids(&["-", "+", "3", "nobody"]), of(&[]));
    // the name of a command makes no lines of its own
    let mut other = Cli::new(s.addr);
    other.cmd(&["x\nid=7 name=forged"]);
    let V::B(list) = c.cmd(&["CLIENT", "LIST"]) else {
        panic!()
    };
    let list = String::from_utf8(list).unwrap();
    assert!(!list.contains("forged") && list.contains("cmd=unknown"), "{list}");
    s.stop();
}

/// A write that finds nothing to change gives the key no new version: a transaction of a client that watches it runs.
#[test]
fn a_write_that_changes_nothing_is_no_write() {
    let s = start(None);
    let (mut c, mut w) = (Cli::new(s.addr), Cli::new(s.addr));
    for x in [
        &["SADD", "s", "m", "n"][..],
        &["SET", "str", "x"],
        &["HSET", "h", "f", "v"],
        &["ZADD", "z", "1", "m", "inf", "top"],
        &["PFADD", "p", "a", "b"],
        &["JSON.SET", "j", "$", r#"{"a":1,"l":[],"b":true,"s":"x"}"#],
    ] {
        assert!(!matches!(c.cmd(x), V::E(_)), "{x:?}");
    }
    let offset = |c: &mut Cli| {
        let V::B(i) = c.cmd(&["INFO", "replication"]) else {
            panic!()
        };
        let i = String::from_utf8(i).unwrap();
        i.lines()
            .find_map(|l| l.strip_prefix("master_repl_offset:"))
            .unwrap()
            .to_string()
    };
    let nan = "ERR resulting score is not a number (NaN)";
    for (cmd, want) in [
        (&["SADD", "s", "m", "n", "m"][..], V::I(0)),
        (&["SREM", "s", "x", "y"], V::I(0)),
        (&["SPOP", "s", "0"], V::A(vec![])),
        (&["HDEL", "h", "x", "y"], V::I(0)),
        (&["ZADD", "z", "1", "m"], V::I(0)),
        (&["ZADD", "z", "NX", "5", "m"], V::I(0)),
        (&["ZADD", "z", "XX", "5", "new"], V::I(0)),
        (&["ZADD", "z", "GT", "CH", "0", "m"], V::I(0)),
        (&["ZADD", "z", "GT", "INCR", "-1", "m"], V::Nil),
        (&["ZADD", "z", "INCR", "0", "m"], b("1")),
        (&["ZINCRBY", "z", "0", "m"], b("1")),
        (&["ZINCRBY", "z", "-inf", "top"], V::E(nan.into())),
        (&["ZREM", "z", "x"], V::I(0)),
        (&["PFADD", "p", "a", "b"], V::I(0)),
        (&["JSON.ARRAPPEND", "j", "$.none", "1"], V::A(vec![])),
        (&["JSON.ARRAPPEND", "j", "$.a", "1"], V::A(vec![V::Nil])),
        (&["JSON.ARRPOP", "j", "$.l"], V::A(vec![V::Nil])),
        (&["JSON.ARRINSERT", "j", "$.l", "3", "1"], V::A(vec![V::Nil])),
        (&["JSON.NUMINCRBY", "j", "$.s", "1"], b("[null]")),
        (&["JSON.STRAPPEND", "j", "$.a", "\"x\""], V::A(vec![V::Nil])),
        (&["JSON.TOGGLE", "j", "$.a"], V::A(vec![V::Nil])),
        (&["JSON.CLEAR", "j", "$.l"], V::I(0)),
    ] {
        w.cmd(&["WATCH", "s", "h", "z", "p", "j"]);
        let before = offset(&mut c);
        assert_eq!(c.cmd(cmd), want, "{cmd:?}");
        assert_eq!(offset(&mut c), before, "{cmd:?} was journaled");
        w.cmd(&["MULTI"]);
        w.cmd(&["PING"]);
        assert_eq!(w.cmd(&["EXEC"]), V::A(vec![V::S("PONG".into())]), "{cmd:?}");
    }
    // (and those that change something still do)
    for (cmd, want) in [
        (&["SADD", "s", "m", "o"][..], V::I(1)),
        (&["SREM", "s", "x", "o"], V::I(1)),
        (&["HDEL", "h", "x", "f"], V::I(1)),
        (&["ZADD", "z", "CH", "1", "m", "2", "m", "3", "n"], V::I(2)),
        (&["ZADD", "new", "INCR", "4", "m"], b("4")),
        (&["ZINCRBY", "z", "2", "m"], b("4")),
        (&["ZREM", "z", "x", "m"], V::I(1)),
        (&["PFADD", "p", "a", "c"], V::I(1)),
        (
            &["JSON.ARRAPPEND", "j", "$.*", "1"],
            V::A(vec![V::Nil, V::I(1), V::Nil, V::Nil]),
        ),
        (&["JSON.CLEAR", "j", "$.*"], V::I(2)),
    ] {
        w.cmd(&["WATCH", "s", "h", "z", "p", "j", "new"]);
        assert_eq!(c.cmd(cmd), want, "{cmd:?}");
        w.cmd(&["MULTI"]);
        w.cmd(&["PING"]);
        assert_eq!(w.cmd(&["EXEC"]), V::NilArray, "{cmd:?}");
    }
    assert_eq!(c.cmd(&["SADD", "str", "m"]), c.cmd(&["HDEL", "str", "m"]));
    s.stop();
}

/// A set named a thousand times is looked at once, and the results are those of all the names.
#[test]
fn keys_named_again_are_worth_one() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["SADD", "a", "1", "2", "3"]);
    c.cmd(&["SADD", "b", "2", "3", "4"]);
    c.cmd(&["ZADD", "z", "2", "m", "5", "n"]);
    assert_eq!(c.cmd(&["SINTER", "a", "b", "a", "b"]), arr(&["2", "3"]));
    assert_eq!(c.cmd(&["SINTERCARD", "3", "a", "a", "b"]), V::I(2));
    assert_eq!(c.cmd(&["SUNION", "a", "b", "a"]), arr(&["1", "2", "3", "4"]));
    assert_eq!(c.cmd(&["SDIFF", "a", "b", "b"]), arr(&["1"]));
    assert_eq!(c.cmd(&["SDIFF", "a", "b", "a"]), V::A(vec![]));
    assert_eq!(c.cmd(&["ZDIFF", "3", "z", "b", "z"]), V::A(vec![]));
    assert_eq!(c.cmd(&["ZINTERCARD", "3", "z", "z", "z"]), V::I(2));
    let z = |c: &mut Cli, more: &[&str]| c.cmd(&[&["ZUNION", "3", "z", "z", "z"], more, &["WITHSCORES"]].concat());
    assert_eq!(z(&mut c, &[]), arr(&["m", "6", "n", "15"]));
    let most = ["WEIGHTS", "1", "3", "1", "AGGREGATE", "MAX"];
    assert_eq!(z(&mut c, &most), arr(&["m", "6", "n", "15"]));
    let least = ["WEIGHTS", "2", "3", "2", "AGGREGATE", "MIN"];
    assert_eq!(z(&mut c, &least), arr(&["m", "4", "n", "10"]));
    // (a hundred thousand names of a large set would hold its lock for minutes)
    let members: Vec<String> = (0..20_000).map(|i| format!("m{i}")).collect();
    let mut add = vec!["SADD", "large"];
    add.extend(members.iter().map(String::as_str));
    c.cmd(&add);
    let names = vec!["large"; 100_000];
    let t = Instant::now();
    assert_eq!(c.cmd(&[&["SINTERCARD", "100000"], &names[..]].concat()), V::I(20_000));
    assert_eq!(c.cmd(&[&["SUNIONSTORE", "to"], &names[..]].concat()), V::I(20_000));
    assert!(t.elapsed() < secs(5));
    s.stop();
}

/// Scripts: JSON holds any bytes and as many levels as they set, and RESP3 has booleans.
#[test]
fn scripts_read_any_json_and_answer_booleans() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let back = b"return cjson.decode(cjson.encode(ARGV[1]))";
    assert_eq!(
        c.cmdb(&[b"EVAL", back, b"0", b"\xff\xfe a"]),
        V::B(b"\xff\xfe a".to_vec())
    );
    let deep = "local n = 0 local t = cjson.decode(ARGV[1]) while t do n = n + 1 t = t[1] end return n";
    let text = "[".repeat(900) + &"]".repeat(900);
    assert_eq!(c.cmd(&["EVAL", deep, "0", &text]), V::I(900));
    let short = "cjson.decode_max_depth(3) local ok = pcall(cjson.decode, ARGV[1]) cjson.decode_max_depth(1000) return ok and 1 or 0";
    assert_eq!(c.cmd(&["EVAL", short, "0", "[[[1]]]"]), V::I(1));
    assert_eq!(c.cmd(&["EVAL", short, "0", "[[[[1]]]]"]), V::I(0));
    let both = "redis.setresp(3) return {true, false}";
    assert_eq!(c.cmd(&["EVAL", both, "0"]), V::A(vec![V::I(1), V::I(0)]));
    assert_eq!(
        c.cmd(&["EVAL", "return {true, false}", "0"]),
        V::A(vec![V::I(1), V::Nil])
    );
    c.cmd(&["HELLO", "3"]);
    assert_eq!(
        c.cmd(&["EVAL", both, "0"]),
        V::A(vec![V::S("#t".into()), V::S("#f".into())])
    );
    assert_eq!(
        c.cmd(&["EVAL", "return {true, false}", "0"]),
        V::A(vec![V::I(1), V::Nil])
    );
    s.stop();
}

/// The code of a library is bytes: a constant of a script may be any.
#[test]
fn a_library_keeps_every_byte_of_its_code() {
    let dir = tmpdir("libbytes");
    let code = b"#!lua name=bin\nredis.register_function('f', function() return '\xff\x00\xfe\\0' end)";
    let want = V::B(b"\xff\x00\xfe\x00".to_vec());
    let s = start(Some(dir.clone()));
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmdb(&[b"FUNCTION", b"LOAD", code]), b("bin"));
    assert_eq!(c.cmd(&["FCALL", "f", "0"]), want);
    let V::B(dump) = c.cmd(&["FUNCTION", "DUMP"]) else {
        panic!("no dump")
    };
    s.stop();
    let s = start(Some(dir.clone()));
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmd(&["FCALL", "f", "0"]), want);
    c.cmd(&["FUNCTION", "FLUSH"]);
    assert_eq!(c.cmdb(&[b"FUNCTION", b"RESTORE", &dump]), V::S("OK".into()));
    assert_eq!(c.cmd(&["FCALL", "f", "0"]), want);
    s.stop();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn definitions_of_indexes_are_text_and_their_text_fields_have_a_limit() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let bad = c.cmdb(&[b"FT.CREATE", b"i", b"SCHEMA", b"\xff", b"TEXT"]);
    assert!(matches!(&bad, V::E(e) if e.contains("UTF-8")), "{bad:?}");
    // (fields of other types have no part in it)
    let names: Vec<String> = (0..130).map(|i| format!("f{i}")).collect();
    let mut args = vec!["FT.CREATE", "i", "SCHEMA"];
    for (i, n) in names.iter().enumerate() {
        args.extend([n.as_str(), if i < 60 { "NUMERIC" } else { "TEXT" }]);
    }
    assert_eq!(c.cmd(&args), V::S("OK".into()));
    c.cmd(&["HSET", "a", "f60", "red", "f129", "blue"]);
    c.cmd(&["HSET", "b", "f60", "blue", "f129", "red"]);
    let of = |c: &mut Cli, q: &str| c.cmd(&["FT.SEARCH", "i", q, "NOCONTENT"]);
    assert_eq!(of(&mut c, "@f129:blue"), V::A(vec![V::I(1), b("a")]));
    assert_eq!(of(&mut c, "@f60:blue"), V::A(vec![V::I(1), b("b")]));
    let more: Vec<String> = (0..59).map(|i| format!("g{i}")).collect();
    let mut args = vec!["FT.ALTER", "i", "SCHEMA", "ADD"];
    more.iter().for_each(|n| args.extend([n.as_str(), "TEXT"]));
    let full = c.cmd(&args);
    assert!(matches!(&full, V::E(e) if e.contains("128 TEXT")), "{full:?}");
    s.stop();
}

#[test]
fn a_claim_of_nothing_changes_nothing() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["XADD", "s", "1-1", "f", "v"]);
    c.cmd(&["XGROUP", "CREATE", "s", "g", "0"]);
    c.cmd(&["XREADGROUP", "GROUP", "g", "a", "STREAMS", "s", ">"]);
    c.cmd(&["XGROUP", "CREATECONSUMER", "s", "g", "b"]);
    for claim in [
        &["XCLAIM", "s", "g", "b", "3600000", "1-1"][..],
        &["XAUTOCLAIM", "s", "g", "b", "3600000", "0"],
    ] {
        c.cmd(&["WATCH", "s"]);
        c.cmd(claim);
        c.cmd(&["MULTI"]);
        c.cmd(&["PING"]);
        assert_eq!(c.cmd(&["EXEC"]), V::A(vec![V::S("PONG".into())]), "{claim:?}");
    }
    assert_eq!(c.cmd(&["XCLAIM", "s", "g", "b", "0", "1-1", "JUSTID"]), arr(&["1-1"]));
    s.stop();
}

#[test]
fn keys_of_a_slot_are_counted_as_they_come_and_go() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let V::I(slot) = c.cmd(&["CLUSTER", "KEYSLOT", "{t}"]) else {
        panic!("no slot")
    };
    let count = |_: &mut Cli| V::I(s.kv.count_in_slot(slot as u16) as i64);
    c.cmd(&["MSET", "{t}1", "a", "{t}2", "b", "other", "c"]);
    assert_eq!(count(&mut c), V::I(2));
    c.cmd(&["SET", "{t}3", "a"]);
    c.cmd(&["SET", "{t}3", "b"]);
    c.cmd(&["RENAME", "{t}1", "{t}4"]);
    c.cmd(&["DEL", "{t}2", "other"]);
    assert_eq!(count(&mut c), V::I(2));
    c.cmd(&["FLUSHALL"]);
    assert_eq!(count(&mut c), V::I(0));
    c.cmd(&["SADD", "{t}5", "a"]);
    assert_eq!(count(&mut c), V::I(1));
    c.cmd(&["SPOP", "{t}5"]);
    assert_eq!((count(&mut c), c.cmd(&["DBSIZE"])), (V::I(0), V::I(0)));
    s.stop();
}

#[test]
fn clients_that_wait_for_other_things_are_not_in_the_way() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let blocked = |c: &mut Cli, n: usize| {
        let t = Instant::now();
        while !matches!(c.cmd(&["INFO", "clients"]), V::B(i) if String::from_utf8_lossy(&i).contains(&format!("blocked_clients:{n}\r")))
        {
            assert!(t.elapsed() < secs(5));
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    let wait = |c: &mut Cli, n: usize, args: &[&str]| {
        let mut w = Cli::new(s.addr);
        w.send(args);
        blocked(c, n);
        w
    };
    // (BLMOVE waits for `from`, not for `k`)
    let _mover = wait(&mut c, 1, &["BLMOVE", "from", "k", "LEFT", "LEFT", "0"]);
    let mut z = wait(&mut c, 2, &["BZPOPMIN", "k", "0"]);
    let mut l1 = wait(&mut c, 3, &["BLPOP", "k", "0"]);
    let mut l2 = wait(&mut c, 4, &["BLPOP", "k", "0"]);
    c.cmd(&["RPUSH", "k", "1", "2", "3"]);
    assert_eq!(l1.read(), arr(&["k", "1"]));
    assert_eq!(l2.read(), arr(&["k", "2"]));
    c.cmd(&["DEL", "k"]);
    c.cmd(&["ZADD", "k", "1", "m"]);
    assert_eq!(z.read(), arr(&["k", "m", "1"]));
    // (a group that waits hears that its stream has expired)
    c.cmd(&["XGROUP", "CREATE", "s", "g", "$", "MKSTREAM"]);
    let mut g = wait(
        &mut c,
        2,
        &["XREADGROUP", "GROUP", "g", "a", "BLOCK", "0", "STREAMS", "s", ">"],
    );
    c.cmd(&["PEXPIRE", "s", "20"]);
    assert!(matches!(g.read(), V::E(e) if e.starts_with("NOGROUP")));
    s.stop();
}

/// All of a transaction runs under one lock of the keys and is one record of the journal, whatever its commands are.
#[test]
fn a_transaction_is_one_piece() {
    let dir = tmpdir("onepiece");
    let s = start(Some(dir.clone()));
    let mut c = Cli::new(s.addr);
    c.cmd(&["SET", "k", "1"]);
    let exec = |c: &mut Cli, cmds: &[&[&str]]| {
        assert_eq!(c.cmd(&["MULTI"]), V::S("OK".into()));
        for cmd in cmds {
            assert_eq!(c.cmd(cmd), V::S("QUEUED".into()), "{cmd:?}");
        }
        match c.cmd(&["EXEC"]) {
            V::A(v) => v,
            r => panic!("{r:?}"),
        }
    };
    let lib = "#!lua name=l\nredis.register_function('f', function() return redis.call('INCR', 'k') end)";
    let r = exec(
        &mut c,
        &[
            &["LPUSH", "q", "a"],
            &["INFO", "keyspace"],
            &["MEMORY", "USAGE", "q"],
            &["MEMORY", "USAGE", "none"],
            &["FUNCTION", "LOAD", lib],
            &["FCALL", "f", "0"],
            &["CONFIG", "SET", "hz", "11"],
            &["CONFIG", "GET", "hz"],
            &["SCRIPT", "EXISTS", "x"],
            &["LASTSAVE"],
            &["UNWATCH"],
            &["CLUSTER", "COUNTKEYSINSLOT", "1"],
            &["AUTH", "x"],
            &["WAITAOF", "0", "0", "0"],
            &["INCR", "k"],
        ],
    );
    assert!(
        matches!(&r[1], V::B(i) if String::from_utf8_lossy(i).contains("db0:keys=2,")),
        "{r:?}"
    );
    assert!(matches!((&r[2], &r[3]), (V::I(n), V::Nil) if *n > 0), "{r:?}");
    assert_eq!((&r[4], &r[5]), (&b("l"), &V::I(2)));
    assert_eq!((&r[6], &r[7]), (&V::S("OK".into()), &arr(&["hz", "11"])));
    assert!(matches!(&r[12], V::E(e) if e.starts_with("ERR AUTH")), "{r:?}");
    assert_eq!(r[14], V::I(3));
    s.stop();
    let mut times = 0;
    for f in std::fs::read_dir(&dir).unwrap().flatten() {
        if f.file_type().unwrap().is_file() {
            let b = std::fs::read(f.path()).unwrap();
            times += b.windows(11).filter(|w| w == b"$5\r\nMULTI\r\n").count();
        }
    }
    assert_eq!(times, 1, "records of one transaction");
    let s = start(Some(dir.clone()));
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmd(&["FCALL", "f", "0"]), V::I(4));
    // (a snapshot begins after it)
    let r = exec(&mut c, &[&["BGSAVE"], &["SET", "saved", "1"]]);
    assert_eq!(r[0], V::S("Background saving scheduled".into()));
    until("the snapshot to end", || match c.cmd(&["INFO", "persistence"]) {
        V::B(t) => String::from_utf8_lossy(&t).contains("rdb_bgsave_in_progress:0\r"),
        _ => false,
    });
    // (the watched keys are looked at before anything runs)
    c.cmd(&["CONFIG", "SET", "hz", "10"]);
    c.cmd(&["WATCH", "k"]);
    Cli::new(s.addr).cmd(&["SET", "k", "0"]);
    c.cmd(&["MULTI"]);
    c.cmd(&["CONFIG", "SET", "hz", "12"]);
    c.cmd(&["SET", "k", "1"]);
    assert_eq!(c.cmd(&["EXEC"]), V::NilArray);
    assert_eq!(c.cmd(&["CONFIG", "GET", "hz"]), arr(&["hz", "10"]));
    // (subscriptions begin with the reply)
    let r = exec(
        &mut c,
        &[&["SUBSCRIBE", "ch"], &["PSUBSCRIBE", "p*"], &["SET", "k", "2"]],
    );
    let told = |w: &str, ch: &str, n| V::A(vec![b(w), b(ch), V::I(n)]);
    assert_eq!(
        r,
        [
            told("subscribe", "ch", 1),
            told("psubscribe", "p*", 2),
            V::S("OK".into())
        ]
    );
    assert_eq!(Cli::new(s.addr).cmd(&["PUBLISH", "ch", "m"]), V::I(1));
    assert_eq!(c.read(), arr(&["message", "ch", "m"]));
    assert_eq!(c.cmd(&["UNSUBSCRIBE"]), told("unsubscribe", "ch", 1));
    s.stop();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn settings_change_together_and_clients_are_listed_by_type() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let get = |c: &mut Cli| c.cmd(&["CONFIG", "GET", "maxmemory"]);
    let bad = c.cmd(&["CONFIG", "SET", "maxmemory", "100mb", "maxmemory-policy", "nosuch"]);
    assert!(matches!(&bad, V::E(e) if e.contains("'maxmemory-policy'")), "{bad:?}");
    let bad = c.cmd(&["CONFIG", "SET", "maxmemory", "100mb", "nosuch", "1"]);
    assert!(matches!(&bad, V::E(e) if e.contains("Unknown option")), "{bad:?}");
    let twice = c.cmd(&["CONFIG", "SET", "maxmemory", "100mb", "maxmemory", "200mb"]);
    assert!(
        matches!(&twice, V::E(e) if e.contains("duplicate parameter")),
        "{twice:?}"
    );
    assert_eq!(get(&mut c), arr(&["maxmemory", "0"]));
    let both = ["CONFIG", "SET", "maxmemory", "100mb", "maxmemory-policy", "allkeys-lru"];
    assert_eq!(c.cmd(&both), V::S("OK".into()));
    assert_eq!(get(&mut c), arr(&["maxmemory", "104857600"]));

    let V::I(me) = c.cmd(&["CLIENT", "ID"]) else {
        panic!("no id")
    };
    let mut sub = Cli::new(s.addr);
    let V::I(other) = sub.cmd(&["CLIENT", "ID"]) else {
        panic!("no id")
    };
    sub.cmd(&["SUBSCRIBE", "x"]);
    until(
        "the subscriber to be known",
        || matches!(c.cmd(&["CLIENT", "LIST", "TYPE", "pubsub"]), V::B(l) if !l.is_empty()),
    );
    let mut ids = |a: &[&str]| -> Vec<i64> {
        let V::B(l) = c.cmd(&[&["CLIENT", "LIST"], a].concat()) else {
            panic!("no list for {a:?}")
        };
        let id = |l: &str| l.strip_prefix("id=")?.split(' ').next()?.parse().ok();
        String::from_utf8(l).unwrap().lines().filter_map(id).collect()
    };
    let (m, o) = (me.to_string(), other.to_string());
    assert_eq!(ids(&["TYPE", "pubsub"]), [other]);
    assert_eq!(ids(&["TYPE", "NORMAL"]), [me]);
    assert!(ids(&["TYPE", "slave"]).is_empty());
    assert_eq!(ids(&["ID", &o, "99999", &m]), [other, me]);
    assert_eq!(ids(&[]).len(), 2);
    for (a, e) in [
        (&["TYPE", "x"][..], "ERR Unknown client type 'x'"),
        (&["ID", "x"], "ERR Invalid client ID"),
        (&["NOSUCH"], "ERR syntax error"),
    ] {
        assert_eq!(c.cmd(&[&["CLIENT", "LIST"], a].concat()), V::E(e.into()));
    }
    s.stop();
}

/// What is about the connection of a client stays with the proxy, whatever shard runs the transaction around it.
#[test]
fn a_proxy_keeps_the_commands_about_its_client() {
    // ("bar" is on a, "foo" on b)
    let (sa, sb, p, _) = proxied();
    let mut c = Cli::new(p.addr);
    for v3 in [false, true] {
        if v3 {
            c.cmd(&["HELLO", "3"]);
        }
        c.cmd(&["MULTI"]);
        for cmd in [
            &["CLIENT", "SETNAME", "me"][..],
            &["SET", "foo", "1"],
            &["CLIENT", "GETNAME"],
            &["CLIENT", "REPLY", "ON"],
            &["CLIENT", "TRACKING", "ON"],
            &["GET", "foo"],
            &["CLUSTER", "MYSHARDID"],
        ] {
            assert_eq!(c.cmd(cmd), V::S("QUEUED".into()), "{cmd:?}");
        }
        let V::A(r) = c.cmd(&["EXEC"]) else { panic!("not run") };
        let ok = || V::S("OK".into());
        assert_eq!(r[..4], [ok(), ok(), b("me"), ok()]);
        assert!(
            matches!(&r[4], V::E(e) if e.contains("TRACKING is not served")),
            "{r:?}"
        );
        assert_eq!(r[5], b("1"));
        assert_eq!(r.len(), 7);
        assert_eq!(c.cmd(&["GET", "foo"]), b("1"));
    }
    // the size of a key where it is, and the replicas of the shard that has the write
    assert!(matches!(c.cmd(&["MEMORY", "USAGE", "foo"]), V::I(n) if n > 0));
    let r = start(None);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (kv, addr, st) = (r.kv.clone(), sb.addr.to_string(), stop.clone());
    let t = rdb_common::thread::spawn(move || kv.replicate(addr, None, st));
    until("the replica to follow", || sb.kv.repl.ready() == 1);
    let mut c = Cli::new(p.addr);
    c.cmd(&["SET", "foo", "2"]);
    assert_eq!(c.cmd(&["WAIT", "1", "5000"]), V::I(1));
    // (the other shard has none)
    c.cmd(&["SET", "bar", "2"]);
    assert_eq!(c.cmd(&["WAIT", "1", "50"]), V::I(0));
    assert!(matches!(c.cmd(&["WAIT", "x", "50"]), V::E(_)));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    t.join().unwrap();
    // the shards of a cluster have names of their own, whatever slots they have
    let ids: Vec<V> = [&sa, &sb]
        .map(|s| Cli::new(s.addr).cmd(&["CLUSTER", "MYSHARDID"]))
        .into();
    assert_ne!(ids[0], ids[1]);
    for s in [sa, sb, p, r] {
        s.stop();
    }
}

/// The replies to a transaction may be more than two sockets hold.
#[test]
fn a_very_long_transaction_goes_through_a_proxy() {
    let (sa, sb, p, _) = proxied();
    const N: usize = 1_200_000;
    let mut c = Cli::new(p.addr);
    let mut r = c.r.get_ref().try_clone().unwrap();
    let mut w = c.w.try_clone().unwrap();
    let t = rdb_common::thread::spawn(move || {
        w.write_all(b"*1\r\n$5\r\nMULTI\r\n").unwrap();
        let some = b"*2\r\n$4\r\nINCR\r\n$3\r\nfoo\r\n".repeat(1000);
        (0..N / 1000).for_each(|_| w.write_all(&some).unwrap());
        w.write_all(b"*1\r\n$4\r\nEXEC\r\n").unwrap();
    });
    let mut head = vec![0u8; 5 + 9 * N];
    r.set_read_timeout(Some(secs(60))).unwrap();
    r.read_exact(&mut head).unwrap();
    t.join().unwrap();
    let mut l = String::new();
    c.r.read_line(&mut l).unwrap();
    assert_eq!(l.trim(), format!("*{N}"));
    for i in 1..=N {
        l.clear();
        c.r.read_line(&mut l).unwrap();
        assert_eq!(l[1..].trim().parse(), Ok(i));
    }
    for s in [sa, sb, p] {
        s.stop();
    }
}

/// The HTTP side knows nothing of slots: it waits while one moves, as a proxy does.
#[test]
fn a_routed_call_waits_for_a_slot_that_moves() {
    use rdb_kv::resp::Reply;
    let (sa, sb, p, view) = proxied();
    let v = |a: &[&str]| a.iter().map(|x| x.as_bytes().to_vec()).collect::<Vec<_>>();
    let mut c = Cli::new(sa.addr);
    c.cmd(&["SET", "bar", "1"]);
    assert_eq!(
        c.cmd(&["RYNTAR.MIGRATE", &sb.addr.to_string(), "5000", "8191", "t"]),
        V::I(1)
    );
    // (from the node that has the slot until then, and from others)
    let calls: Vec<_> = [&sa, &sb, &p]
        .into_iter()
        .map(|s| {
            let (kv, argv) = (s.kv.clone(), v(&["INCR", "bar"]));
            rdb_common::thread::spawn(move || kv.call_routed(argv))
        })
        .collect();
    std::thread::sleep(Duration::from_millis(200));
    assert!(calls.iter().all(|c| !c.is_finished()));
    for (s, me) in [(&sb, "b"), (&sa, "a")] {
        s.kv.set_cluster(Some(view(me, 5000)));
        std::thread::sleep(Duration::from_millis(100));
    }
    p.kv.set_cluster(Some(view("p", 5000)));
    let mut got: Vec<i64> = calls
        .into_iter()
        .map(|c| match c.join().unwrap() {
            Reply::Int(n) => n,
            r => panic!("{r:?}"),
        })
        .collect();
    got.sort();
    assert_eq!(got, [2, 3, 4]);
    // what a script says is no word of the cluster
    let say = "redis.call('INCR', KEYS[1]) return redis.error_reply('TRYAGAIN later')";
    for s in [&sa, &sb] {
        let r = s.kv.call_routed(v(&["EVAL", say, "1", "bar"]));
        assert!(matches!(&r, Reply::Err(e) if e == "TRYAGAIN later"), "{r:?}");
    }
    assert!(matches!(sa.kv.call_routed(v(&["GET", "bar"])), Reply::Bulk(b) if b == b"6"));
    for s in [sa, sb, p] {
        s.stop();
    }
}

/// A command that names very many things looks at each a few times, not at each for every other one.
#[test]
fn commands_that_name_very_many_things_take_time_by_their_number() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let mut ask = vec!["CONFIG", "GET"];
    ask.extend(std::iter::repeat_n("*", 300_000));
    let once = c.cmd(&["CONFIG", "GET", "*"]);
    let t0 = std::time::Instant::now();
    assert_eq!(c.cmd(&ask), once);
    assert!(t0.elapsed() < secs(4), "{:?}", t0.elapsed());
    let make = "for i = 0, 99999 do redis.call('XGROUP', 'CREATE', 'k' .. i, 'g', '0', 'MKSTREAM') end";
    c.cmd(&["EVAL", make, "0"]);
    let keys: Vec<String> = (0..100_000).map(|i| format!("k{i}")).collect();
    let mut ask = vec!["XREADGROUP", "GROUP", "g", "me", "STREAMS"];
    ask.extend(keys.iter().map(String::as_str));
    ask.extend(std::iter::repeat_n(">", keys.len()));
    let t1 = std::time::Instant::now();
    assert_eq!(c.cmd(&ask), V::NilArray);
    assert!(t1.elapsed() < secs(4), "{:?}", t1.elapsed());
    c.cmd(&["XADD", "k0", "1-1", "a", "1"]);
    // (a stream that is named again is read again: the second time there is nothing new)
    let mut ask = vec!["XREADGROUP", "GROUP", "g", "me", "STREAMS"];
    ask.extend(std::iter::repeat_n("k0", 1000));
    ask.extend(std::iter::repeat_n(">", 1000));
    assert!(matches!(c.cmd(&ask), V::A(a) if a.len() == 1));
    s.stop();
}

/// Any client may name any other as the one to be told: one that has not subscribed took it for an answer.
#[test]
fn a_client_that_has_not_subscribed_is_told_of_no_keys() {
    let s = start(None);
    let (mut c, mut other, mut sub) = (Cli::new(s.addr), Cli::new(s.addr), Cli::new(s.addr));
    let id = |c: &mut Cli| match c.cmd(&["CLIENT", "ID"]) {
        V::I(n) => n.to_string(),
        r => panic!("{r:?}"),
    };
    let (theirs, subs) = (id(&mut other), id(&mut sub));
    let ok = V::S("OK".into());
    assert_eq!(c.cmd(&["CLIENT", "TRACKING", "ON", "REDIRECT", &theirs, "BCAST"]), ok);
    assert_eq!(c.cmd(&["SET", "k", "1"]), ok);
    assert_eq!(other.cmd(&["GET", "k"]), b("1"));
    sub.cmd(&["SUBSCRIBE", "__redis__:invalidate"]);
    assert_eq!(c.cmd(&["CLIENT", "TRACKING", "OFF"]), ok);
    assert_eq!(c.cmd(&["CLIENT", "TRACKING", "ON", "REDIRECT", &subs, "BCAST"]), ok);
    assert_eq!(c.cmd(&["SET", "k", "2"]), ok);
    let told = V::A(vec![b("message"), b("__redis__:invalidate"), arr(&["k"])]);
    assert_eq!(sub.read(), told);
    s.stop();
}

/// The ids of deleted entries are given again: the nodes of the stream stay in order, and a trim takes the oldest.
#[test]
fn a_stream_set_back_is_trimmed_from_its_start() {
    let dir = tmpdir("set-back");
    let s = start(Some(dir.clone()));
    let mut c = Cli::new(s.addr);
    for i in 1..=100 {
        c.cmd(&["XADD", "s", &format!("1-{i}"), "a", "b"]);
    }
    for i in 51..=100 {
        c.cmd(&["XDEL", "s", &format!("1-{i}")]);
    }
    let back = ["XSETID", "s", "1-50", "MAXDELETEDID", "0-0"];
    assert!(matches!(c.cmd(&back), V::E(e) if e.contains("smaller than current max_deleted_entry_id")));
    // (older versions took it, and have it in their journals)
    s.stop();
    let mut record = format!("*{}\r\n", back.len());
    back.iter().for_each(|w| record += &format!("${}\r\n{w}\r\n", w.len()));
    let journal = dir.join("journal.1.resp");
    let mut file = std::fs::OpenOptions::new().append(true).open(journal).unwrap();
    std::io::Write::write_all(&mut file, record.as_bytes()).unwrap();
    let s = start(Some(dir.clone()));
    let mut c = Cli::new(s.addr);
    for i in 51..=60 {
        c.cmd(&["XADD", "s", &format!("1-{i}"), "a", "b"]);
    }
    assert_eq!(c.cmd(&["XTRIM", "s", "MAXLEN", "40"]), V::I(20));
    assert_eq!(c.cmd(&["XLEN", "s"]), V::I(40));
    let V::A(first) = c.cmd(&["XRANGE", "s", "-", "+", "COUNT", "1"]) else {
        panic!()
    };
    let V::A(first) = &first[0] else { panic!() };
    assert_eq!(first[0], b("1-21"));
    s.stop();
    let _ = std::fs::remove_dir_all(dir);
}

/// What one more made of the greatest numbers was refused when the records were read: the server did not have its keys.
#[test]
fn counters_of_streams_stay_what_can_be_read_again() {
    let d = tmpdir("counters");
    let most = i64::MAX.to_string();
    let s = start(Some(d.clone()));
    let mut c = Cli::new(s.addr);
    c.cmd(&["XADD", "s", "1-1", "a", "b"]);
    c.cmd(&["XGROUP", "CREATE", "s", "g", "0", "ENTRIESREAD", &most]);
    c.cmd(&["XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">"]);
    c.cmd(&["XCLAIM", "s", "g", "c", "0", "1-1", "RETRYCOUNT", &most]);
    c.cmd(&["XCLAIM", "s", "g", "c", "0", "1-1"]);
    assert_eq!(c.cmd(&["XSETID", "s", "1-1", "ENTRIESADDED", &most]), V::S("OK".into()));
    c.cmd(&["XADD", "s", "2-1", "a", "b"]);
    c.cmd(&["XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">"]);
    c.cmd(&["SET", "after", "1"]);
    for _ in 0..2 {
        assert_eq!(
            c.cmd(&["BGREWRITEAOF"]),
            V::S("Background append only file rewriting started".into())
        );
        until("the snapshot", || {
            let r = c.cmd(&["INFO", "persistence"]);
            matches!(r, V::B(t) if String::from_utf8_lossy(&t).contains("aof_rewrite_in_progress:0"))
        });
    }
    s.stop();
    let s = start(Some(d.clone()));
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmd(&["GET", "after"]), b("1"));
    assert_eq!(c.cmd(&["XLEN", "s"]), V::I(2));
    let p = c.cmd(&["XPENDING", "s", "g", "-", "+", "10"]);
    assert!(matches!(&p, V::A(l) if l.len() == 2), "{p:?}");
    s.stop();
    let _ = std::fs::remove_dir_all(&d);
}

/// Commands of a few megabytes held the keys for hours.
#[test]
fn one_command_does_not_take_hours() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let t = Instant::now();
    // (a filter that goes through all zeros for each of them)
    let zeros = format!("{{\"a\":[{}0]}}", "0,".repeat(200_000));
    c.cmd(&["JSON.SET", "j", "$", &zeros]);
    assert!(matches!(c.cmd(&["JSON.GET", "j", "$.a[?($..zz)]"]), V::E(_)));
    // (a word that the stemmer writes anew for each letter)
    c.cmd(&["FT.CREATE", "i", "SCHEMA", "t", "TEXT"]);
    c.cmd(&["HSET", "h", "t", &"ay".repeat(400_000)]);
    c.cmd(&["FT.SEARCH", "i", "word"]);
    // (one set, a hundred thousand times)
    let members: Vec<String> = (0..4000).flat_map(|i| [i.to_string(), format!("m{i}")]).collect();
    let mut add = vec!["ZADD", "z"];
    add.extend(members.iter().map(String::as_str));
    c.cmd(&add);
    for cmd in ["ZUNION", "ZINTER"] {
        let mut a = vec![cmd, "100000"];
        a.resize(100_002, "z");
        assert!(matches!(c.cmd(&a), V::E(e) if e.contains("too many times")));
    }
    let sum = c.cmd(&["ZUNION", "3", "z", "z", "z", "WITHSCORES"]);
    assert!(matches!(&sum, V::A(l) if l[2] == b("m1") && l[3] == b("3")), "{sum:?}");
    assert!(t.elapsed() < secs(20), "{:?}", t.elapsed());
    s.stop();
}

/// A script that never ends is ended: in a coroutine, by a handler of `xpcall`, and with writes when the server stops.
#[test]
fn no_script_runs_for_ever() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    for text in [
        "coroutine.wrap(function() while true do end end)()",
        "local f = coroutine.create(function() while true do pcall(function() while true do end end) end end) \
         while true do coroutine.resume(f) end",
        "xpcall(function() while true do end end, function() while true do end end)",
        "while true do coroutine.resume(coroutine.create(function() while true do end end)) end",
    ] {
        let addr = s.addr;
        let t = rdb_common::thread::spawn(move || Cli::new(addr).cmd(&["EVAL", text, "0"]));
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(c.cmd(&["SCRIPT", "KILL"]), V::S("OK".into()), "{text}");
        assert!(matches!(t.join().unwrap(), V::E(e) if e.contains("killed")), "{text}");
        assert_eq!(c.cmd(&["EVAL", "return 1", "0"]), V::I(1));
    }
    let mut other = Cli::new(s.addr);
    let text = "redis.call('SET', KEYS[1], 1) while true do pcall(function() while true do end end) end";
    other.send(&["EVAL", text, "1", "k"]);
    std::thread::sleep(Duration::from_millis(200));
    assert!(matches!(c.cmd(&["SCRIPT", "KILL"]), V::E(e) if e.starts_with("UNKILLABLE")));
    let begun = std::time::Instant::now();
    s.stop();
    assert!(begun.elapsed() < secs(10));
}

/// A reply of tables in tables that hold each other is counted down to the last level.
#[test]
fn a_reply_of_shared_tables_is_refused() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    // (half a gigabyte is made before it is refused: seconds, and a sanitizer makes just that a hundred times as slow)
    c.w.set_read_timeout(Some(secs(60))).unwrap();
    let text = "local t = {} for i = 1, 4000 do t[i] = 'x' end \
                for d = 1, 199 do t = {t} end \
                local all = {} for i = 1, 4000 do all[i] = t end return {all, all, all, all}";
    let r = c.cmd(&["EVAL", text, "0"]);
    assert!(matches!(&r, V::E(_)), "a reply of gigabytes");
    s.stop();
}

/// What a JSON document takes is counted, not guessed from a part of it.
#[test]
fn one_large_value_does_not_stand_for_many() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let doc = format!(r#"["{}"{}]"#, "x".repeat(1 << 20), ",0".repeat(100_000));
    assert_eq!(c.cmd(&["JSON.SET", "d", "$", &doc]), V::S("OK".into()));
    let takes = |c: &mut Cli| match c.cmd(&["MEMORY", "USAGE", "d"]) {
        V::I(n) => n,
        v => panic!("{v:?}"),
    };
    let first = takes(&mut c);
    assert!((1 << 20..12 << 20).contains(&first), "{first}");
    c.cmd(&["JSON.ARRAPPEND", "d", "$", "1", r#"{"a":"b"}"#]);
    assert!(takes(&mut c) > first);
    c.cmd(&["JSON.ARRPOP", "d", "$", "0"]);
    assert!(takes(&mut c) < first - (1 << 20) + 1000);
    c.cmd(&["JSON.CLEAR", "d", "$"]);
    assert!(takes(&mut c) < 1000);
    s.stop();
}

/// A TAG field that is CASESENSITIVE finds its values as they were written, and only so.
#[test]
fn tags_keep_their_case_where_they_are_asked_to() {
    let s = Server::start(Config {
        addr: "127.0.0.1:0".into(),
        ..Default::default()
    })
    .unwrap();
    let mut c = Cli::new(s.addr);
    let made = "FT.CREATE tags ON HASH PREFIX 1 t: SCHEMA a TAG CASESENSITIVE b TAG";
    assert_eq!(c.cmd(&made.split(' ').collect::<Vec<_>>()), V::S("OK".into()));
    c.cmd(&["HSET", "t:1", "a", "Foo", "b", "Foo"]);
    let mut n = |q: &str| match c.cmd(&["FT.SEARCH", "tags", q, "NOCONTENT"]) {
        V::A(l) => l[0].clone(),
        x => x,
    };
    for (q, found) in [
        ("@a:{Foo}", 1),
        ("@a:{foo}", 0),
        ("@a:{Fo*}", 1),
        ("@a:{fo*}", 0),
        ("@b:{foo}", 1),
        ("@b:{FOO}", 1),
    ] {
        assert_eq!(n(q), V::I(found), "{q}");
    }
    s.stop();
}

/// `WAITAOF` tells what is on disk, and a client that never says who it is does not keep its place.
#[test]
fn what_is_on_disk_is_told_and_unknown_clients_leave() {
    let dir = std::env::temp_dir().join(format!("kv-waitaof-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = Config {
        addr: "127.0.0.1:0".into(),
        dir: Some(dir.clone()),
        ..Default::default()
    };
    let s = Server::start(cfg).unwrap();
    let mut c = Cli::new(s.addr);
    c.cmd(&["SET", "a", "1"]);
    assert_eq!(c.cmd(&["WAITAOF", "1", "0", "5000"]), V::A(vec![V::I(1), V::I(0)]));
    assert_eq!(c.cmd(&["WAITAOF", "0", "0", "0"]), V::A(vec![V::I(1), V::I(0)]));
    assert!(matches!(c.cmd(&["WAITAOF", "2", "0", "0"]), V::E(_)));
    // (in a transaction it does not wait: the keys of all are locked)
    for q in [&["MULTI"][..], &["SET", "a", "2"], &["WAITAOF", "1", "0", "0"]] {
        c.cmd(q);
    }
    let t0 = std::time::Instant::now();
    assert!(matches!(c.cmd(&["EXEC"]), V::A(_)));
    assert!(t0.elapsed() < secs(5));
    s.stop();
    let _ = std::fs::remove_dir_all(&dir);

    let auth: Arc<rdb_kv::AuthFn> = Arc::new(|_: &str, p: &str| (p == "secret").then_some(true));
    let cfg = Config {
        addr: "127.0.0.1:0".into(),
        auth: Some(auth),
        maxclients: 4,
        ..Default::default()
    };
    let s = Server::start(cfg).unwrap();
    let mut known = Cli::new(s.addr);
    assert_eq!(known.cmd(&["AUTH", "secret"]), V::S("OK".into()));
    let _unknown: Vec<_> = (0..3).map(|_| std::net::TcpStream::connect(s.addr).unwrap()).collect();
    until("the unknown clients have gone", || {
        std::net::TcpStream::connect(s.addr).is_ok_and(|t| {
            let _ = t.set_read_timeout(Some(Duration::from_millis(300)));
            let mut b = [0u8; 1];
            // (one that is turned away is told at once)
            std::io::Read::read(&mut &t, &mut b).is_err()
        })
    });
    assert_eq!(known.cmd(&["PING"]), V::S("PONG".into()));
    s.stop();
}

/// A replica whose primary went while it restored a snapshot has half of its keys: they are gone once it is the primary,
/// and what it takes then is not dropped by its next start.
#[test]
fn half_a_restore_does_not_outlive_the_primary() {
    let d = tmpdir("half-primary");
    let s = start(Some(d.clone()));
    s.kv.set_meta("restore:half", b"1");
    let mut c = Cli::new(s.addr);
    c.cmd(&["SET", "a", "1"]);
    let old = s.kv.repl.id();
    s.kv.repl.demote();
    s.kv.promote();
    assert_eq!(c.cmd(&["DBSIZE"]), V::I(0));
    // (no replica goes on from the records of before)
    assert!(!s.kv.repl.can_continue(&old, s.kv.repl.end()));
    until("writes are taken", || matches!(c.cmd(&["SET", "b", "1"]), V::S(_)));
    s.stop();
    let s = start(Some(d.clone()));
    assert_eq!(Cli::new(s.addr).cmd(&["GET", "b"]), V::B(b"1".to_vec()));
    s.stop();
    let _ = std::fs::remove_dir_all(&d);
}

/// A pattern that nearly matches everywhere in a long name ends with an error, and holds nobody up for long.
#[test]
fn a_pattern_held_against_a_long_name_has_an_end() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let name = "a".repeat(1_000_000);
    let hard = format!("*{}[b]*", "[a]".repeat(200_000));
    let of = |t: &str| ["SADD", "HSET", "ZADD"].contains(&t);
    for (w, scan) in [("SET", "SCAN"), ("SADD", "SSCAN"), ("HSET", "HSCAN"), ("ZADD", "ZSCAN")] {
        let key = if of(w) { w } else { &name };
        match w {
            "SET" => c.cmd(&[w, key, "1"]),
            "SADD" => c.cmd(&[w, key, &name]),
            "HSET" => c.cmd(&[w, key, &name, "1"]),
            _ => c.cmd(&[w, key, "1", &name]),
        };
        let r = match scan {
            "SCAN" => c.cmd(&[scan, "0", "MATCH", &hard, "COUNT", "10000"]),
            _ => c.cmd(&[scan, key, "0", "MATCH", &hard]),
        };
        assert!(matches!(&r, V::E(e) if e.contains("pattern takes too long")), "{scan}");
    }
    assert!(matches!(c.cmd(&["KEYS", &hard]), V::E(_)));
    assert!(matches!(c.cmd(&["KEYS", "*S[AB]DD"]), V::A(v) if v == [b("SADD")]));
    let mut sub = Cli::new(s.addr);
    sub.cmd(&["SUBSCRIBE", &name]);
    assert!(matches!(c.cmd(&["PUBSUB", "CHANNELS", &hard]), V::E(_)));
    assert!(matches!(c.cmd(&["PUBSUB", "CHANNELS", "*[a]"]), V::A(v) if v.len() == 1));
    s.stop();
}

/// A script or a transaction that has begun to write is not stopped by what the server is short of since: half of a
/// transfer would stay.
#[test]
fn what_has_begun_to_write_goes_on() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let used = |c: &mut Cli| match c.cmd(&["INFO", "memory"]) {
        V::B(t) => {
            let t = String::from_utf8(t).unwrap();
            let n = t.lines().find_map(|l| l.strip_prefix("used_memory:")).unwrap();
            n.trim().parse::<usize>().unwrap()
        }
        o => panic!("{o:?}"),
    };
    let long = "x".repeat(2_000_000);
    // (the second and the third have a value that takes the memory for itself)
    let script = "redis.call('SET',KEYS[1],ARGV[1]) redis.call('SET',KEYS[2],'1') redis.call('SETRANGE',KEYS[3],2000000,'1') return 1";
    let max = (used(&mut c) + 1_000_000).to_string();
    c.cmd(&["CONFIG", "SET", "maxmemory", &max]);
    assert_eq!(c.cmd(&["EVAL", script, "3", "a", "b", "d", &long]), V::I(1));
    assert_eq!(c.cmd(&["MGET", "b"]), arr(&["1"]));
    // (and none that begins past the limit)
    assert!(matches!(c.cmd(&["EVAL", script, "3", "a", "b", "d", "1"]), V::E(e) if e.contains("OOM")));
    // (one that frees something first has begun to write)
    let free = "redis.call('DEL',KEYS[1]) redis.call('SET',KEYS[2],'2') return 1";
    assert!(matches!(c.cmd(&["EVAL", free, "2", "none", "b"]), V::E(e) if e.contains("OOM")));
    assert_eq!(c.cmd(&["EVAL", free, "2", "a", "b"]), V::I(1));
    c.cmd(&["FLUSHALL"]);
    for q in [
        &["MULTI"][..],
        &["SET", "a", &long],
        &["SET", "b", "1"],
        &["EVAL", free, "2", "none", "c"],
    ] {
        c.cmd(q);
    }
    assert_eq!(
        c.cmd(&["EXEC"]),
        V::A(vec![V::S("OK".into()), V::S("OK".into()), V::I(1)])
    );
    s.stop();
}

/// A key that had another type for a moment is no error for who waits, and hides none of the keys beside it.
#[test]
fn a_key_of_another_type_for_a_moment_wakes_nobody() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    for round in 0..200 {
        let mut z = Cli::new(s.addr);
        z.send(&["BZMPOP", "0", "2", "a", "b", "MIN"]);
        until("the client waits", || match c.cmd(&["INFO", "clients"]) {
            V::B(t) => String::from_utf8(t).unwrap().contains("blocked_clients:1\r"),
            _ => false,
        });
        c.cmd(&["RPUSH", "a", "x"]);
        if round % 2 == 0 {
            c.cmd(&["DEL", "a"]);
        }
        c.cmd(&["ZADD", "b", "1", "m"]);
        let m = V::A(vec![b("m"), b("1")]);
        assert_eq!(z.read(), V::A(vec![b("b"), V::A(vec![m])]), "{round}");
        c.cmd(&["DEL", "a"]);
    }
    s.stop();
}

/// A client that is woken by keys of another type alone goes on waiting, also when another client takes them away between
/// its try and its look at what they are.
#[test]
fn keys_of_another_type_alone_wake_nobody() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let blocked = |c: &mut Cli, n: usize| {
        until("the clients wait", || info(c, "blocked_clients") == n.to_string());
    };
    /// What is written, and what the client that waits then gets.
    type Served<'a> = (&'a [&'a str], V);
    let m = || V::A(vec![b("m"), b("1")]);
    let zset: Served = (&["ZADD", "good", "1", "m"], V::A(vec![b("good"), V::A(vec![m()])]));
    let list = |v: V| (&["RPUSH", "good", "m"][..], v);
    let cases: [(&[&str], Served); 6] = [
        (&["BZMPOP", "0", "2", "other", "good", "MIN"], zset),
        (
            &["BZPOPMIN", "other", "good", "0"],
            (&["ZADD", "good", "1", "m"], arr(&["good", "m", "1"])),
        ),
        (&["BLPOP", "other", "good", "0"], list(arr(&["good", "m"]))),
        (
            &["BLMPOP", "0", "2", "other", "good", "LEFT"],
            list(V::A(vec![b("good"), arr(&["m"])])),
        ),
        (&["BLMOVE", "good", "to", "LEFT", "LEFT", "0"], list(b("m"))),
        (
            &["XREAD", "BLOCK", "0", "STREAMS", "other", "good", "0", "0"],
            (
                &["XADD", "good", "1-1", "f", "v"],
                V::A(vec![V::A(vec![
                    b("good"),
                    V::A(vec![V::A(vec![b("1-1"), arr(&["f", "v"])])]),
                ])]),
            ),
        ),
    ];
    for (wait, (write, want)) in cases {
        let other = if wait[0] == "BLMOVE" { "good" } else { "other" };
        let mut w = Cli::new(s.addr);
        w.send(wait);
        blocked(&mut c, 1);
        // (a type that none of them waits for, there and gone again in turn)
        for _ in 0..50 {
            c.cmd(&["HSET", other, "f", "v"]);
            c.cmd(&["DEL", other]);
        }
        c.cmd(&["HSET", other, "f", "v"]);
        std::thread::sleep(Duration::from_millis(50));
        blocked(&mut c, 1);
        if other == "good" {
            c.cmd(&["DEL", "good"]);
        }
        c.cmd(write);
        assert_eq!(w.read(), want, "{wait:?}");
        c.cmd(&["FLUSHALL"]);
    }
    // (one waits for lists and takes what the other, who waits for sorted sets, was woken by)
    let mut z = Cli::new(s.addr);
    z.send(&["BZMPOP", "0", "2", "l", "good", "MIN"]);
    let mut l = Cli::new(s.addr);
    for i in 0..300 {
        l.send(&["BLPOP", "l", "0"]);
        blocked(&mut c, 2);
        c.cmd(&["RPUSH", "l", "x"]);
        assert_eq!(l.read(), arr(&["l", "x"]), "{i}");
        blocked(&mut c, 1);
    }
    c.cmd(&["ZADD", "good", "1", "m"]);
    assert_eq!(z.read(), V::A(vec![b("good"), V::A(vec![m()])]));
    // (the source has another type for a moment, and is a list right after)
    for i in 0..300 {
        z.send(&["BLMOVE", "src", "to", "LEFT", "LEFT", "0"]);
        blocked(&mut c, 1);
        c.cmd(&["SET", "src", "v"]);
        c.cmd(&["DEL", "src"]);
        c.cmd(&["RPUSH", "src", "x"]);
        assert_eq!(z.read(), b("x"), "{i}");
    }
    // (where it goes to is no list: that is for the client)
    z.send(&["BLMOVE", "src", "str", "LEFT", "LEFT", "0"]);
    blocked(&mut c, 1);
    c.cmd(&["SET", "str", "v"]);
    c.cmd(&["RPUSH", "src", "x"]);
    assert!(show(&z.read()).starts_with("-WRONGTYPE"));
    s.stop();
}

/// A write wakes whoever waits for its key, and costs what that key does, however many others the client names.
#[test]
fn a_reader_of_many_keys_looks_at_those_that_were_written() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    const N: usize = 20_000;
    let names: Vec<String> = (0..N).map(|i| format!("k{i}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let looked = |c: &mut Cli| match c.cmd(&["INFO", "stats"]) {
        V::B(t) => {
            let t = String::from_utf8(t).unwrap();
            let n = t.lines().find_map(|l| l.strip_prefix("keyspace_misses:")).unwrap();
            n.trim().parse::<usize>().unwrap()
        }
        o => panic!("{o:?}"),
    };
    let blocked = |c: &mut Cli, n: usize| {
        until("the clients wait", || match c.cmd(&["INFO", "clients"]) {
            V::B(t) => String::from_utf8(t)
                .unwrap()
                .contains(&format!("blocked_clients:{n}\r")),
            _ => false,
        });
        // (each has tried once more since)
        std::thread::sleep(Duration::from_millis(200));
    };
    // (one waits for an id that never comes, and for others)
    let mut r = Cli::new(s.addr);
    let never = format!("{}-0", u64::MAX);
    let ids = [&vec!["0"; N / 2][..], &[&never], &vec!["$"; N / 2]].concat();
    let keys = [&names[..N / 2], &["s"], &names[N / 2..]].concat();
    r.send(&[&["XREAD", "BLOCK", "0", "STREAMS"], &keys[..], &ids].concat());
    let mut l = Cli::new(s.addr);
    l.send(&[&["BLPOP"], &keys[..], &["0"]].concat());
    let mut m = Cli::new(s.addr);
    let many = (N + 1).to_string();
    m.send(&[&["BZMPOP", "0", &many], &keys[..], &["MIN", "COUNT", "2"]].concat());
    c.cmd(&["XGROUP", "CREATE", "gs", "g", "$", "MKSTREAM"]);
    let mut g = Cli::new(s.addr);
    g.send(&[
        "XREADGROUP",
        "GROUP",
        "g",
        "me",
        "BLOCK",
        "0",
        "STREAMS",
        "gs",
        "gs",
        ">",
        ">",
    ]);
    blocked(&mut c, 4);
    let before = looked(&mut c);
    for i in 1..=50 {
        c.cmd(&["XADD", "s", &format!("{i}-0"), "a", "b"]);
    }
    let more = looked(&mut c) - before;
    assert!(more < 2000, "{more} keys were looked at");
    // (a key that was written is found wherever it stands, with its own id)
    c.cmd(&["XADD", "k15000", "7-1", "a", "b"]);
    let entry = V::A(vec![b("7-1"), arr(&["a", "b"])]);
    assert_eq!(r.read(), V::A(vec![V::A(vec![b("k15000"), V::A(vec![entry])])]));
    c.cmd(&["RPUSH", "k19999", "x"]);
    assert_eq!(l.read(), arr(&["k19999", "x"]));
    c.cmd(&["ZADD", "k7", "1", "one", "2", "two", "3", "three"]);
    let of = |m: &str, s: &str| V::A(vec![b(m), b(s)]);
    assert_eq!(
        m.read(),
        V::A(vec![b("k7"), V::A(vec![of("one", "1"), of("two", "2")])])
    );
    c.cmd(&["XADD", "gs", "1-1", "a", "b"]);
    assert!(matches!(g.read(), V::A(_)));
    // (and the group that goes is told of)
    g.send(&["XREADGROUP", "GROUP", "g", "me", "BLOCK", "0", "STREAMS", "gs", ">"]);
    blocked(&mut c, 1);
    c.cmd(&["DEL", "gs"]);
    assert!(matches!(g.read(), V::E(e) if e.starts_with("NOGROUP")));
    s.stop();
}

/// RETURN and LOAD find what is not in the schema, whole documents too, and LOAD gives it another name.
#[test]
fn searches_return_what_is_not_in_the_schema() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["JSON.SET", "d", "$", r#"{"a":"x","b":5,"c":{"e":["y",null]},"z":null}"#]);
    c.cmd(&["FT.CREATE", "i", "ON", "JSON", "SCHEMA", "$.a", "AS", "a", "TAG"]);
    c.cmd(&["HSET", "h", "a", "x", "b", "5"]);
    c.cmd(&["FT.CREATE", "j", "SCHEMA", "a", "AS", "aa", "TAG"]);
    let mut ask = |ix: &str, words: &[&str]| {
        let c = &mut c;
        match c.cmd(&[&[words[0], ix, "*"], &words[1..]].concat()) {
            V::A(mut v) => v.pop().unwrap(),
            o => panic!("{o:?}"),
        }
    };
    for (of, want) in [
        (&["$.b"][..], &["$.b", "5"][..]),
        (&["$.b", "AS", "p"], &["p", "5"]),
        (&["$.c.e[0]", "$.none", "$.z"], &["$.c.e[0]", "y"]),
        (&["$.a", "a"], &["$.a", "x", "a", "x"]),
        (&["$.c"], &["$.c", r#"{"e":["y",null]}"#]),
        (
            &["$", "AS", "all"],
            &["all", r#"{"a":"x","b":5,"c":{"e":["y",null]},"z":null}"#],
        ),
    ] {
        let n = of.len().to_string();
        assert_eq!(ask("i", &[&["FT.SEARCH", "RETURN", &n], of].concat()), arr(want));
        assert_eq!(ask("i", &[&["FT.AGGREGATE", "LOAD", &n], of].concat()), arr(want));
    }
    for (ix, of) in [("i", "@$.b"), ("j", "@b")] {
        let group = ["GROUPBY", "1", "@p", "REDUCE", "COUNT", "0", "AS", "n"];
        let words = [&["FT.AGGREGATE", "LOAD", "3", of, "AS", "p"], &group[..]].concat();
        assert_eq!(ask(ix, &words), arr(&["p", "5", "n", "1"]));
    }
    // (by the name and by the path, and a name that the schema has for another field)
    for of in ["@a", "@aa"] {
        assert_eq!(
            ask("j", &["FT.AGGREGATE", "LOAD", "3", of, "AS", "x"]),
            arr(&["x", "x"])
        );
    }
    assert_eq!(
        ask("j", &["FT.AGGREGATE", "LOAD", "3", "@b", "as", "aa"]),
        arr(&["aa", "5"])
    );
    s.stop();
}

/// A shard that closed the connections of a proxy is connected to again: no command is lost for it.
#[test]
fn a_proxy_finds_out_that_a_shard_has_closed() {
    let (sa, sb, p, _) = proxied();
    let (ok, mut c) = (V::S("OK".into()), Cli::new(p.addr));
    for round in 0..3 {
        assert_eq!(c.cmd(&["SET", "bar", "1"]), ok, "{round}");
        Cli::new(sa.addr).cmd(&["CLIENT", "KILL", "TYPE", "normal"]);
        std::thread::sleep(Duration::from_millis(50));
    }
    // what is for every shard is no part of a transaction of one
    c.cmd(&["MULTI"]);
    for cmd in [
        &["SCRIPT", "LOAD", "return 1"][..],
        &["SCRIPT", "FLUSH"],
        &["FUNCTION", "FLUSH"],
    ] {
        assert!(
            matches!(c.cmd(cmd), V::E(e) if e.contains("inside a transaction")),
            "{cmd:?}"
        );
    }
    assert!(matches!(c.cmd(&["EXEC"]), V::E(e) if e.starts_with("EXECABORT")));
    // flags of scripts about the slots ("bar" is on a)
    let mut c = Cli::new(sa.addr);
    let run = |c: &mut Cli, flags: &str| {
        let code = format!("#!lua{flags}\nreturn {{redis.call('GET', 'bar'), redis.call('GET', 'a{{bar}}2')}}");
        c.cmd(&["EVAL", &code, "1", "bar"])
    };
    assert!(matches!(run(&mut c, ""), V::A(_)));
    assert!(matches!(run(&mut c, " flags=no-cluster"), V::E(e) if e.contains("no-cluster")));
    for s in [sa, sb, p] {
        s.stop();
    }
}

/// A function that is replaced while it is called runs with the flags of the code that runs.
#[test]
fn a_function_runs_with_its_own_flags() {
    let s = start(None);
    let (mut c, addr) = (Cli::new(s.addr), s.addr);
    let lib = |flags: &str, code: &str| {
        format!("#!lua name=l\nredis.register_function{{function_name='f', callback=function(k) return {code} end, flags={{{flags}}}}}")
    };
    let (reads, writes) = (
        lib("'no-writes'", "redis.call('GET', k[1])"),
        lib("", "redis.call('SET', k[1], '1')"),
    );
    let load = |c: &mut Cli, code: &str| assert_eq!(c.cmd(&["FUNCTION", "LOAD", "REPLACE", code]), b("l"));
    load(&mut c, &reads);
    let stop = std::sync::atomic::AtomicBool::new(false);
    rdb_common::thread::scope(|t| {
        for _ in 0..3 {
            t.spawn(|| {
                let mut c = Cli::new(addr);
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let r = c.cmd(&["FCALL", "f", "1", "k"]);
                    assert!(!matches!(r, V::E(_)), "{r:?}");
                }
            });
        }
        for _ in 0..200 {
            load(&mut c, &writes);
            load(&mut c, &reads);
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
    });
    s.stop();
}
