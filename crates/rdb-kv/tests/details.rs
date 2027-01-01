//! Answers of single commands, and what a stop, a restart and the other databases leave behind.
mod common;

use common::*;
use rdb_kv::aof::Fsync;
use rdb_kv::{Config, Server};

/// A reply as one line.
fn show(v: &V) -> String {
    let all = |v: &[V]| v.iter().map(show).collect::<Vec<_>>().join(" ");
    match v {
        V::S(s) | V::D(s) => s.clone(),
        V::E(s) => format!("-{s}"),
        V::I(n) => format!(":{n}"),
        V::B(b) => String::from_utf8_lossy(b).into_owned(),
        V::Nil => "nil".into(),
        V::A(v) | V::P(v) => format!("[{}]", all(v)),
        V::M(v) => format!(
            "{{{}}}",
            v.iter()
                .map(|(k, x)| format!("{}={}", show(k), show(x)))
                .collect::<Vec<_>>()
                .join(" ")
        ),
    }
}

/// Runs the commands, words apart by a space (`_`: an empty one, `~`: a space), and compares the answers.
fn check(c: &mut Cli, cases: &[(&str, &str)]) {
    for (command, want) in cases {
        let words: Vec<String> = (command.split(' '))
            .map(|w| if w == "_" { String::new() } else { w.replace('~', " ") })
            .collect();
        let words: Vec<&str> = words.iter().map(String::as_str).collect();
        assert_eq!(show(&c.cmd(&words)), *want, "{command}");
    }
}

fn info(c: &mut Cli, name: &str) -> String {
    let V::B(all) = c.cmd(&["INFO", "everything"]) else {
        panic!("no INFO")
    };
    let all = String::from_utf8(all).unwrap();
    let line = all.lines().find_map(|l| l.strip_prefix(name)?.strip_prefix(':'));
    line.unwrap_or_else(|| panic!("no {name} in INFO")).to_string()
}

/// (compared with a Redis)
#[test]
fn options_and_numbers_are_read_as_redis_reads_them() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    const LIMIT: &str = "-ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX";
    const BYLEX: &str = "-ERR syntax error, WITHSCORES not supported in combination with BYLEX";
    const NOVALUES: &str = "-ERR NOVALUES option can only be used in HSCAN";
    const SCORES: &str = "-ERR One or more scores can't be converted into double";
    const NOT_INT: &str = "-ERR value is not an integer or out of range";
    check(
        &mut c,
        &[
            ("ZADD z INCR -0 a", "-0"),
            ("ZSCORE z a", "0"),
            ("ZADD z 16 b", ":1"),
            ("ZRANGEBYSCORE z 0 1e400", "[a b]"),
            ("ZRANGEBYSCORE z ~0 _", "[a]"),
            ("ZRANGEBYSCORE z 0 5~", "-ERR min or max is not a float"),
            ("ZCOUNT z ( +inf", ":1"),
            ("ZRANGE z 0 -1 LIMIT 0 -1", "[a b]"),
            ("ZRANGE z 0 -1 LIMIT 0 1", LIMIT),
            ("ZRANGE z 0 1 BYSCORE BYLEX", "-ERR syntax error"),
            ("ZRANGE z 0 1 BYSCORE BYSCORE", "-ERR syntax error"),
            ("ZRANGE z 0 1 REV REV", "-ERR syntax error"),
            ("ZREVRANGE z 0 1 REV", "-ERR syntax error"),
            ("ZRANGE z - + BYLEX WITHSCORES", BYLEX),
            ("ZRANGE z - + BYLEX WITHSCORES LIMIT 0 x", NOT_INT),
            ("ZRANGE z - + BYLEX LIMIT 1 1", "[b]"),
            ("ZRANGE z + - BYLEX REV LIMIT 0 1", "[b]"),
            ("ZRANGE z - + BYLEX LIMIT -1 1", "[]"),
            ("ZRANGE none x y BYSCORE", "-ERR min or max is not a float"),
            ("ZRANGE none a b", NOT_INT),
            (
                "ZRANK z a WITHSCORE x",
                "-ERR wrong number of arguments for 'zrank' command",
            ),
            ("ZRANK z a x", "-ERR syntax error"),
            ("ZSCAN z 0 NOVALUES", NOVALUES),
            ("ZSCAN z 0 MATCH b", "[0 [b 16]]"),
            ("SADD s 1", ":1"),
            ("SSCAN s 0 NOVALUES", NOVALUES),
            ("SCAN 0 NOVALUES", NOVALUES),
            ("HSET h f v", ":1"),
            ("HSCAN h 0 NOVALUES", "[0 [f]]"),
            ("RPUSH l 1 _ ~-3", ":3"),
            ("SORT l", "[ -3  1]"),
            ("RPUSH l2 1~ 2", ":2"),
            ("SORT l2", SCORES),
            ("RPUSH l3 ~ 2", ":2"),
            ("SORT l3", SCORES),
            ("SETRANGE b 100 x", ":101"),
            ("BITPOS b 1", ":801"),
            ("BITPOS b 0 1 3", ":8"),
            ("BITPOS b 1 100 100", ":801"),
            ("BITPOS b 1 804 806 BIT", ":804"),
            ("BITPOS b 1 0 99", ":-1"),
            ("BITPOS b 0 801 801 BIT", ":-1"),
            ("SET ones \u{7f}", "OK"),
            ("BITPOS ones 0 1 7 BIT", ":-1"),
            ("BITPOS ones 0", ":0"),
            ("BITPOS b 0 100", ":800"),
        ],
    );
    // (the sums of a union are made in the order of the sizes, and a record says so)
    check(
        &mut c,
        &[
            ("ZADD za 1e16 m", ":1"),
            ("ZADD zb 1 m 1 n 1 k", ":3"),
            ("ZADD zc -1e16 m 1 o", ":2"),
            ("ZUNIONSTORE o 3 za zb zc", ":4"),
            ("ZSCORE o m", "1"),
            ("ZINTERSTORE o 3 zb zc za WEIGHTS 2 1 1", ":1"),
            ("ZSCORE o m", "2"),
        ],
    );
    for (json, want) in [
        ("-.5", "-0.5"),
        ("0x1.8", "1.5"),
        ("0x.8", "0.5"),
        ("0x1p4", "16"),
        ("-0x1p-1", "-0.5"),
        ("0x10", "16"),
    ] {
        let script = format!("return tostring(cjson.decode('[{json}]')[1])");
        assert_eq!(show(&c.cmd(&["EVAL", &script, "0"])), want, "{json}");
    }
    for bad in ["[.5]", "[-.]", "[0x]", "[0x.]"] {
        let script = format!("return cjson.decode('{bad}')");
        assert!(matches!(c.cmd(&["EVAL", &script, "0"]), V::E(_)), "{bad}");
    }
    s.stop();
}

/// The name of a key may be the word of an option, and the keys of another database keep theirs.
#[test]
fn names_that_are_words_and_names_in_errors() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    for db in ["0", "1"] {
        check(
            &mut c,
            &[
                (&format!("SELECT {db}"), "OK"),
                ("RPUSH a 1 2", ":2"),
                ("SORT a STORE store DESC", ":2"),
                ("LRANGE store 0 -1", "[2 1]"),
                ("SORT a BY store DESC", "[1 2]"),
                ("SORT a GET store STORE to", ":2"),
                ("SORT_RO a LIMIT 0 1", "[1]"),
                ("SET w_1 9", "OK"),
                ("SET w_2 8", "OK"),
                ("SORT a BY w_* GET w_*", "[8 9]"),
                ("COPY a db", ":1"),
                ("COPY db db2 REPLACE", ":1"),
                ("COPY a x DB 2 REPLACE", ":1"),
                ("XADD st 1-1 f v", "1-1"),
                (
                    "XREADGROUP GROUP g c STREAMS none >",
                    "-NOGROUP No such key 'none' or consumer group 'g' in XREADGROUP with GROUP option",
                ),
                ("XACK st g 1-1", ":0"),
                (
                    "XINFO CONSUMERS st g",
                    "-NOGROUP No such consumer group 'g' for key name 'st'",
                ),
                ("XPENDING st g", "-NOGROUP No such key 'st' or consumer group 'g'"),
                ("XCLAIM st g c 0 1-1", "-NOGROUP No such key 'st' or consumer group 'g'"),
            ],
        );
    }
    s.stop();
}

/// A command that looks at a key to change it finds and misses nothing.
#[test]
fn only_reads_are_hits_and_misses() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["SET", "str", "x"]);
    for (command, want) in [
        ("ZADD z 1 a", (0, 0)),
        ("ZINCRBY z 1 a", (0, 0)),
        ("ZPOPMIN z", (0, 0)),
        ("INCR n", (0, 0)),
        ("HINCRBY h f 1", (0, 0)),
        ("LPOP none", (0, 0)),
        ("SPOP none", (0, 0)),
        ("GET str", (1, 0)),
        ("GET none", (0, 1)),
        ("GETEX str", (1, 0)),
        ("SINTERSTORE o none none2", (0, 2)),
        ("ZUNIONSTORE o 1 none", (0, 1)),
        ("SORT none STORE o", (0, 1)),
        ("GETDEL str", (1, 0)),
    ] {
        c.cmd(&["CONFIG", "RESETSTAT"]);
        c.cmd(&command.split(' ').collect::<Vec<_>>());
        let got = (info(&mut c, "keyspace_hits"), info(&mut c, "keyspace_misses"));
        assert_eq!(got, (want.0.to_string(), want.1.to_string()), "{command}");
    }
    s.stop();
}

/// What is refused leaves the value as it was.
#[test]
fn a_broken_counter_is_not_changed_and_bitop_asks_for_its_memory() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    // (the sparse form with an opcode for half of the registers only)
    let mut hll = b"HYLL\x01\0\0\0\0\0\0\0\0\0\0\0".to_vec();
    hll.extend([0x5f, 0xff]);
    assert_eq!(c.cmdb(&[b"SET", b"hll", &hll]), V::S("OK".into()));
    let names: Vec<String> = (0..50).map(|i| format!("e{i}")).collect();
    let mut add = vec!["PFADD", "hll"];
    add.extend(names.iter().map(String::as_str));
    assert!(matches!(c.cmd(&add), V::E(e) if e.starts_with("INVALIDOBJ")));
    assert_eq!(c.cmd(&["GET", "hll"]), V::B(hll));
    c.cmd(&["SETRANGE", "s", "6000000", "x"]);
    c.cmd(&["CONFIG", "SET", "maxmemory", "10000000"]);
    assert!(matches!(c.cmd(&["BITOP", "OR", "d", "s"]), V::E(e) if e.starts_with("OOM")));
    assert_eq!(c.cmd(&["EXISTS", "d"]), V::I(0));
    // (in the place of one as long it takes no more)
    assert_eq!(c.cmd(&["BITOP", "OR", "s", "s"]), V::I(6_000_001));
    s.stop();
}

/// The journal has the ends of a range in a form that every version reads.
#[test]
fn records_are_read_again_as_they_were_meant() {
    let dir = tmpdir("details-records");
    let s = start(Some(dir.clone()));
    let mut c = Cli::new(s.addr);
    check(
        &mut c,
        &[
            ("ZADD z 1 a 2 b 3 c 4 d", ":4"),
            ("ZREMRANGEBYSCORE z ~(4 9", "-ERR min or max is not a float"),
            ("ZREMRANGEBYSCORE z (~3 1e400", ":1"),
            ("ZREMRANGEBYSCORE z _ 1", ":1"),
            ("ZADD za 1e16 m", ":1"),
            ("ZADD zb 1 m 1 n 1 k", ":3"),
            ("ZADD zc -1e16 m 1 o", ":2"),
            ("ZUNIONSTORE o 3 za zb zc", ":4"),
        ],
    );
    s.stop();
    let journal = std::fs::read(dir.join("journal.1.resp")).unwrap();
    let journal = String::from_utf8_lossy(&journal);
    assert!(journal.contains("(3\r\n$3\r\ninf\r\n"), "{journal}");
    let s = start(Some(dir.clone()));
    let mut c = Cli::new(s.addr);
    check(&mut c, &[("ZRANGE z 0 -1", "[b c]"), ("ZSCORE o m", "1")]);
    s.stop();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_directory_has_one_server() {
    let dir = tmpdir("details-lock");
    let cfg = || Config {
        addr: "127.0.0.1:0".into(),
        dir: Some(dir.clone()),
        fsync: Fsync::Always,
        ..Default::default()
    };
    let s = Server::start(cfg()).unwrap();
    assert!(rdb_kv::Kv::open(cfg()).is_err());
    let mut c = Cli::new(s.addr);
    c.cmd(&["SET", "a", "1"]);
    // (a snapshot that is being written is over, or given up, when the server has stopped)
    c.cmd(&["BGSAVE"]);
    s.stop();
    assert!(!dir.join("snapshot.tmp").exists());
    let s = Server::start(cfg()).unwrap();
    assert_eq!(Cli::new(s.addr).cmd(&["GET", "a"]), b("1"));
    s.stop();
    let _ = std::fs::remove_dir_all(dir);
}

/// `SCAN` outside of a transaction takes the shards itself: a step gives the same as inside of one.
#[test]
fn scan_is_the_same_with_and_without_all_locks() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    for i in 0..3000 {
        c.cmd(&["SET", &format!("k{i}"), "v"]);
    }
    let (mut at, mut seen) = ("0".to_string(), std::collections::HashSet::new());
    loop {
        let one = c.cmd(&["SCAN", &at, "COUNT", "100"]);
        c.cmd(&["MULTI"]);
        c.cmd(&["SCAN", &at, "COUNT", "100"]);
        assert_eq!(c.cmd(&["EXEC"]), V::A(vec![one.clone()]));
        let V::A(parts) = one else { panic!() };
        let V::A(keys) = &parts[1] else { panic!() };
        seen.extend(keys.iter().map(show));
        at = show(&parts[0]);
        if at == "0" {
            break;
        }
    }
    assert_eq!(seen.len(), 3000);
    s.stop();
}

#[test]
fn many_keys_and_long_values_go_at_once() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    for i in 0..30 {
        let keys: Vec<String> = (0..1000).map(|k| format!("k{i}-{k}")).collect();
        let mut set = vec!["MSET"];
        keys.iter().for_each(|k| set.extend([k.as_str(), "v"]));
        c.cmd(&set);
    }
    c.cmd(&["SETRANGE", "long", "2000000", "x"]);
    assert_eq!(c.cmd(&["UNLINK", "long", "k0-0", "none"]), V::I(2));
    assert_eq!(c.cmd(&["DBSIZE"]), V::I(29_999));
    assert_eq!(c.cmd(&["FLUSHALL", "ASYNC"]), V::S("OK".into()));
    assert_eq!(c.cmd(&["DBSIZE"]), V::I(0));
    s.stop();
}

/// An index takes the hashes of database 0: an empty prefix is that of every key there, and of no other.
#[test]
fn hashes_of_other_databases_are_in_no_index() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    s.kv.declare_index("all", b"");
    c.cmd(&["HSET", "k", "a", "1"]);
    c.cmd(&["SELECT", "1"]);
    c.cmd(&["HSET", "k", "a", "1"]);
    assert_eq!(s.kv.indices_of(b"k").len(), 1);
    assert!(s.kv.indices_of(b"\xff\xfe\x01k").is_empty());
    s.stop();
}
