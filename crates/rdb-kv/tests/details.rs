//! Answers of single commands, and what a stop, a restart and the other databases leave behind.
mod common;

use common::*;
use rdb_kv::aof::Fsync;
use rdb_kv::{Config, Server};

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

/// (compared with a Redis)
#[test]
fn streams_answer_as_those_of_redis() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    const BOTH: &str = "-ERR syntax error, MAXLEN and MINID options at the same time are not compatible";
    const TILDE: &str = "-ERR syntax error, LIMIT cannot be used without the special ~ option";
    const NO_TRIM: &str = "-ERR syntax error, LIMIT cannot be used without specifying a trimming strategy";
    const NOT_INT: &str = "-ERR value is not an integer or out of range";
    const LAST: &str = "-ERR The stream has exhausted the last possible ID, unable to add more items";
    const OTHER: &str = "-ERR unknown subcommand or wrong number of arguments for 'CREATE'. Try XGROUP HELP.";
    const OF_GROUP: &str = "option is only supported by XREADGROUP. You called XREAD instead.";
    const SMALLER: &str = "-ERR The ID specified in XSETID is smaller than current max_deleted_entry_id";
    check(
        &mut c,
        &[
            ("XADD s 5-0 a 1", "5-0"),
            ("XTRIM s LIMIT 10", NO_TRIM),
            ("XTRIM s LIMIT 10 MAXLEN 5", TILDE),
            ("XTRIM s MAXLEN 5 MINID 3", BOTH),
            ("XTRIM s MAXLEN 1 2", "-ERR syntax error"),
            ("XADD s MAXLEN 5 MINID 3 6-0 a b", BOTH),
            ("XADD s LIMIT 10 6-0 a b", NO_TRIM),
            ("XADD s MAXLEN = 5 NOMKSTREAM 6-0 f v", "6-0"),
            ("XADD s MAXLEN 5", "-ERR wrong number of arguments for 'xadd' command"),
            ("XADD t 18446744073709551615-18446744073709551615 a b", LAST_ID),
            ("XADD t 1-1 a b", LAST),
            ("XADD t * a b", LAST),
            (
                "XGROUP CREATE s",
                "-ERR wrong number of arguments for 'xgroup|create' command",
            ),
            ("XGROUP CREATE s g 0 FOO", OTHER),
            ("XGROUP CREATE s g 0", "OK"),
            (
                "XINFO GROUPS s x",
                "-ERR wrong number of arguments for 'xinfo|groups' command",
            ),
            ("XAUTOCLAIM s g c 0 0 COUNT abc", "-ERR COUNT must be > 0"),
            ("XREAD GROUP g c STREAMS s 0", &format!("-ERR The GROUP {OF_GROUP}")),
            ("XREAD NOACK STREAMS s 0", &format!("-ERR The NOACK {OF_GROUP}")),
            ("ZUNION abc k", NOT_INT),
            ("ZINTERCARD abc k", NOT_INT),
            ("XSETID s 9-0 ENTRIESADDED x", NOT_INT),
            ("XADD d 7-0 a 1", "7-0"),
            ("XADD d 8-0 a 1", "8-0"),
            ("XDEL d 8-0", ":1"),
            ("XSETID d 7-0 MAXDELETEDID 1-0", SMALLER),
            ("XSETID d 9-0 MAXDELETEDID 0-0", "OK"),
            ("XSETID d 7-0", SMALLER),
            ("GETEX nokey EX 0", "nil"),
            // (which of the two empty replies it is)
            ("LPOP nokey", "nil"),
            ("LPOP nokey 2", "nil*"),
            ("LMPOP 1 nokey LEFT", "nil*"),
            ("ZMPOP 1 nokey MIN", "nil*"),
            ("BLPOP nokey 0.01", "nil*"),
            ("BLMOVE nokey other LEFT LEFT 0.01", "nil*"),
            ("XREAD STREAMS nokey 0", "nil*"),
            ("ZRANK nokey m", "nil"),
            ("ZRANK nokey m WITHSCORE", "nil*"),
            ("GEOPOS nokey m", "[nil*]"),
            (
                "GETEX s EX 0",
                "-WRONGTYPE Operation against a key holding the wrong kind of value",
            ),
            ("SET k v", "OK"),
            ("GETEX k EX 0", "-ERR invalid expire time in 'getex' command"),
            ("JSON.SET j $ -0", "OK"),
            ("JSON.GET j", "-0.0"),
        ],
    );
    assert_eq!(c.cmd(&["XTRIM", "s", "LIMIT", "10", "MAXLEN", "~", "5"]), V::I(0));
    for id in ["$", "+"] {
        let V::E(e) = c.cmd(&["XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", id]) else {
            panic!("no error")
        };
        assert!(e.starts_with(&format!("ERR The {id} ID is meaningless")), "{e}");
    }
    s.stop();
}

const LAST_ID: &str = "18446744073709551615-18446744073709551615";

/// What did nothing to a key is no change of it: a transaction that watches it goes on, and nobody is told.
#[test]
fn commands_that_do_nothing_leave_the_key_untouched() {
    let s = start(None);
    let (mut a, mut b) = (Cli::new(s.addr), Cli::new(s.addr));
    check(
        &mut b,
        &[
            ("XADD s 5-0 a 1", "5-0"),
            ("XGROUP CREATE s g 0", "OK"),
            ("XGROUP CREATECONSUMER s g c", ":1"),
        ],
    );
    for command in [
        "XGROUP CREATE s g 0",
        "XADD s 4-0 a 1",
        "XTRIM s MAXLEN 5",
        "XTRIM s MINID 1",
        "XGROUP SETID s g bad",
        "XGROUP SETID s none 0",
        "XGROUP CREATECONSUMER s g c",
        "XGROUP DELCONSUMER s g none",
        "XSETID s 1-0",
    ] {
        a.cmd(&["WATCH", "s"]);
        b.cmd(&command.split(' ').collect::<Vec<_>>());
        a.cmd(&["MULTI"]);
        a.cmd(&["PING"]);
        assert_eq!(show(&a.cmd(&["EXEC"])), "[PONG]", "{command}");
    }
    // (one that does something is seen)
    a.cmd(&["WATCH", "s"]);
    assert_eq!(b.cmd(&["XTRIM", "s", "MAXLEN", "0"]), V::I(1));
    a.cmd(&["MULTI"]);
    assert_eq!(a.cmd(&["EXEC"]), V::NilArray);

    b.cmd(&["CONFIG", "SET", "notify-keyspace-events", "KEA"]);
    a.cmd(&["SUBSCRIBE", "__keyevent@0__:del"]);
    b.cmd(&["SET", "nokey", "v", "PXAT", "1"]);
    b.cmd(&["SET", "there", "v"]);
    b.cmd(&["SET", "there", "v", "PXAT", "1"]);
    assert_eq!(show(&a.read()), "[message __keyevent@0__:del there]");
    s.stop();
}

#[test]
fn search_refuses_what_it_does_not_do_and_finds_what_it_names() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let none = |w: &str| format!("-{w} is not supported by this server");
    let missing = |w: &str| format!("-Bad arguments for {w}: Expected an argument, but none provided");
    check(
        &mut c,
        &[
            ("FT.CREATE i SKIPINITIALSCAN SCHEMA t TEXT", &none("SKIPINITIALSCAN")),
            ("FT.CREATE i NOFREQS SCHEMA t TEXT", &none("NOFREQS")),
            ("FT.CREATE i SCHEMA t TEXT PHONETIC dm:en", &none("PHONETIC")),
            ("FT.CREATE i SCHEMA t TAG INDEXEMPTY", &none("INDEXEMPTY")),
            ("FT.CREATE i SCHEMA phonetic TEXT", "OK"),
            ("FT.ALTER i SKIPINITIALSCAN SCHEMA ADD x TEXT", &none("SKIPINITIALSCAN")),
            ("FT.DROPINDEX i", "OK"),
        ],
    );
    for bad in [
        "FT.CREATE i ON JSON SCHEMA $.a[ AS a TEXT",
        "FT.CREATE i ON JSON SCORE_FIELD $.a[ SCHEMA $.a AS a TEXT",
        "FT.CREATE i SCORE -5 SCHEMA t TEXT",
        "FT.CREATE i SCORE 1.5 SCHEMA t TEXT",
        "FT.CREATE i SCHEMA t TEXT WEIGHT -1",
        "FT.CREATE i SCHEMA t TEXT WEIGHT inf",
    ] {
        assert!(matches!(c.cmd(&bad.split(' ').collect::<Vec<_>>()), V::E(_)), "{bad}");
    }
    let of = "FT.CREATE i PREFIX 4 ab a b abc SCHEMA title TEXT Body TEXT WEIGHT 2147483648 t TAG c TAG CASESENSITIVE";
    check(
        &mut c,
        &[
            (of, "OK"),
            ("HSET a1 Body foo~foo t barfoo c BarFoo", ":3"),
            ("HSET b1 title foo t foobar n 3", ":3"),
            ("HSET c1 title foo", ":1"),
            ("FT.SEARCH i foo NOCONTENT", "[:2 a1 b1]"),
            ("FT.SEARCH i @title|Body:foo NOCONTENT", "[:2 a1 b1]"),
            ("FT.SEARCH i @title|nosuch:foo NOCONTENT", "[:1 b1]"),
            ("FT.SEARCH i @t:{*foo} NOCONTENT", "[:1 a1]"),
            ("FT.SEARCH i @t:{*foo*} NOCONTENT", "[:2 b1 a1]"),
            ("FT.SEARCH i @t:{foo*} NOCONTENT", "[:1 b1]"),
            ("FT.SEARCH i @t:{nosuch|*bar} NOCONTENT", "[:1 b1]"),
            ("FT.SEARCH i @c:{*rFoo} NOCONTENT", "[:1 a1]"),
            ("FT.SEARCH i @c:{*rfoo} NOCONTENT", "[:0]"),
            ("FT.SEARCH i * INKEYS 3 a1 b1", &missing("INKEYS")),
            ("FT.SEARCH i * INFIELDS 3 a b", &missing("INFIELDS")),
            ("FT.SEARCH i * RETURN 3 a b", &missing("RETURN")),
            ("FT.SEARCH i * PARAMS 4 a b", &missing("PARAMS")),
            ("FT.AGGREGATE i * LOAD 2 @t", &missing("LOAD")),
            ("FT.AGGREGATE i * GROUPBY 2 @t", &missing("GROUPBY")),
            ("FT.AGGREGATE i * GROUPBY 1 @t REDUCE SUM 1", &missing("SUM")),
            ("FT.AGGREGATE i * GROUPBY 1 @t REDUCE SUM 0", &missing("SUM")),
            ("FT.AGGREGATE i * SORTBY 2 @t", &missing("SORTBY")),
            (
                "FT.AGGREGATE i * LOAD 1 @n GROUPBY 1 @n SORTBY 1 @n",
                "[:2 [n nil] [n 3]]",
            ),
            (
                "FT.AGGREGATE i * LOAD * GROUPBY 1 @n REDUCE COUNT 0 AS m SORTBY 1 @m LIMIT 0 0",
                "[:0]",
            ),
            ("FLUSHALL", "OK"),
        ],
    );
    let of = "FT.CREATE i SCHEMA t TEXT";
    check(&mut c, &[(of, "OK"), ("HSET d t foo", ":1")]);
    for (command, name) in [
        ("FT.AGGREGATE i * GROUPBY 1 @nosuch REDUCE COUNT 0", "nosuch"),
        ("FT.AGGREGATE i * SORTBY 1 @nosuch", "nosuch"),
        ("FT.AGGREGATE i * GROUPBY 1 @t REDUCE SUM 1 @nosuch", "nosuch"),
        (
            "FT.AGGREGATE i * GROUPBY 1 @t REDUCE FIRST_VALUE 3 @t BY @nosuch",
            "nosuch",
        ),
        ("FT.AGGREGATE i * GROUPBY 1 @t REDUCE COUNT 0 AS n GROUPBY 1 @x", "x"),
        ("FT.AGGREGATE i * LOAD 1 @n GROUPBY 1 @t SORTBY 1 @n", "n"),
    ] {
        let got = show(&c.cmd(&command.split(' ').collect::<Vec<_>>()));
        assert!(
            got.starts_with('-') && got.contains(&format!("`{name}`")),
            "{command}: {got}"
        );
    }
    s.stop();
}

/// The values of a hash come back byte for byte, and the score of a JSON document is read where the index says.
#[test]
fn search_gives_values_as_they_are() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["FT.CREATE", "i", "SCHEMA", "t", "TEXT", "b", "TAG"]);
    let raw: &[u8] = b"\xff\x00";
    c.cmdb(&[b"HSET", b"d", b"t", b"foo", b"b", raw, b"x", raw]);
    let bytes = || V::B(raw.to_vec());
    let word = |w: &str| V::B(w.as_bytes().to_vec());
    let both = V::A(vec![word("b"), bytes(), word("x"), bytes()]);
    assert_eq!(
        c.cmd(&["FT.SEARCH", "i", "foo", "RETURN", "2", "b", "x"]),
        V::A(vec![V::I(1), word("d"), both.clone()])
    );
    assert_eq!(
        c.cmd(&["FT.AGGREGATE", "i", "foo", "LOAD", "2", "@b", "@x"]),
        V::A(vec![V::I(1), both])
    );
    check(
        &mut c,
        &[
            ("FLUSHALL", "OK"),
            ("FT.CREATE j ON JSON SCORE_FIELD $.s SCHEMA $.t AS t TEXT", "OK"),
            (r#"JSON.SET a $ {"t":"foo","s":0.25}"#, "OK"),
            (r#"JSON.SET b $ {"t":"foo","s":1}"#, "OK"),
            ("FT.SEARCH j foo NOCONTENT", "[:2 b a]"),
        ],
    );
    s.stop();
}

/// The ids that an index keeps for the keys under its prefixes are memory in use, and go with the keys.
#[test]
fn keys_an_index_knows_are_counted() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["FT.CREATE", "i", "PREFIX", "1", "k", "SCHEMA", "t", "TEXT"]);
    let used = |c: &mut Cli| info(c, "used_memory").parse::<usize>().unwrap();
    let name = "x".repeat(1000);
    let take = |c: &mut Cli, p: &str| {
        let before = used(c);
        for i in 0..200 {
            c.cmd(&["SET", &format!("{p}{name}{i}"), "1"]);
        }
        used(c) - before
    };
    let (known, other) = (take(&mut c, "k"), take(&mut c, "o"));
    assert!(known > other + 200 * 1000, "{known} {other}");
    let before = used(&mut c);
    for i in 0..200 {
        c.cmd(&["DEL", &format!("k{name}{i}")]);
    }
    assert!(before - used(&mut c) >= known - 1000, "{known}");
    s.stop();
}

/// The commands between the nodes of a cluster do nothing for anyone else: no connection to an address that is none of
/// them.
#[test]
fn a_server_without_a_cluster_moves_no_keys() {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.set_nonblocking(true).unwrap();
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let to = l.local_addr().unwrap().to_string();
    for command in ["RYNTAR.MIGRATE", "RYNTAR.DROPSLOTS"] {
        assert!(matches!(c.cmd(&[command, &to, "0", "0"]), V::E(_)));
    }
    s.kv.set_cluster(Some(rdb_kv::cluster::View {
        shards: vec![],
        me: "a".into(),
        epoch: 1,
        extra: vec![],
    }));
    assert!(matches!(c.cmd(&["RYNTAR.MIGRATE", &to, "0", "0"]), V::E(_)));
    assert!(l.accept().is_err());
    s.stop();
}

/// (compared with a Redis)
#[test]
fn the_libraries_of_scripts_answer_as_those_of_redis() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    for (code, want) in [
        ("return struct.size('>I2i3!4i')", ":12"),
        ("return struct.size('!8i3i3')", ":10"),
        ("return struct.size('!8bi6')", ":12"),
        (
            "return {struct.unpack('>I2s',struct.pack('>I2s',258,'ab'))}",
            "[:258 ab :6]",
        ),
        (
            "return {struct.unpack('<bi2i8',struct.pack('<bi2i8',-1,-300,-5))}",
            "[:-1 :-300 :-5 :12]",
        ),
        ("return {struct.unpack('bc0',struct.pack('bc0',3,'abc'))}", "[abc :5]"),
        ("return struct.unpack('d',struct.pack('d',1.5)) == 1.5", ":1"),
        ("return cjson.encode_number_precision()", ":14"),
        (
            "cjson.encode_number_precision(3) return cjson.encode({0.123456,1e20,12345})",
            "[0.123,1e+20,1.23e+04]",
        ),
        // (of the script before: not of this one)
        ("return cjson.encode(0.123456)", "0.123456"),
        (
            "return tostring(cjson.encode_invalid_numbers('null'))..cjson.encode({0/0,1/0})",
            "null[null,null]",
        ),
        ("return tostring(cjson.encode_invalid_numbers())", "false"),
        ("return tostring(cjson.decode_invalid_numbers())", "true"),
        ("return cjson.decode('[0x10]')[1]", ":16"),
        ("cjson.encode_max_depth(1) return 1", ":1"),
        ("return cjson.encode({{1}})", "[[1]]"),
        ("return {redis.acl_check_cmd('set','k','v')}", "[:1]"),
        ("return {verbatim_string={string='hi',format='txt'}}", "hi"),
        ("return {big_number='123'}", "123"),
        ("redis.set_repl(redis.REPL_ALL) return 1", ":1"),
    ] {
        assert_eq!(lua(&mut c, code), want, "{code}");
    }
    for (code, want) in [
        ("return struct.size('s')", "option 's' has no fixed size"),
        (
            "return struct.pack('I','x')",
            "bad argument #2 to 'pack' (number expected, got string)",
        ),
        (
            "return struct.pack('I')",
            "bad argument #2 to 'pack' (number expected, got nil)",
        ),
        ("return struct.unpack('I','a')", "data string too short"),
        ("return struct.unpack('I','abcd',0)", "offset must be 1 or greater"),
        ("return struct.unpack('c0','abcd')", "format 'c0' needs a previous size"),
        ("return struct.unpack('s','abcd')", "unfinished string in data"),
        ("return struct.size('!3i')", "alignment 3 is not a power of 2"),
        (
            "return struct.size('i40')",
            "integral size 40 is larger than limit of 32",
        ),
        (
            "return cjson.encode_number_precision(15)",
            "expected integer between 1 and 14",
        ),
        ("return cjson.encode_invalid_numbers('zz')", "invalid option 'zz'"),
        (
            "cjson.decode_invalid_numbers(false) return cjson.decode('[0x10]')[1]",
            "invalid number at character 2",
        ),
        (
            "cjson.decode_invalid_numbers(false) return cjson.decode('[01]')[1]",
            "invalid number at character 2",
        ),
        (
            "cjson.decode_invalid_numbers(false) return cjson.decode('[nan]')[1]",
            "invalid token at character 2",
        ),
        (
            "cjson.decode_invalid_numbers(false) return cjson.decode('[+1]')[1]",
            "invalid token at character 2",
        ),
        ("return redis.acl_check_cmd()", "Please specify at least one argument"),
        (
            "return redis.acl_check_cmd('nope')",
            "Invalid command passed to redis.acl_check_cmd()",
        ),
        (
            "return redis.acl_check_cmd('get')",
            "Wrong number of args for redis.acl_check_cmd()",
        ),
        ("redis.log(9,'x')", "Invalid log level."),
        ("redis.log('a','x')", "First argument must be a number (log level)."),
        ("redis.log(1)", "redis.log() requires two arguments or more."),
        ("redis.set_repl(9)", "Invalid replication flags."),
        ("redis.set_repl(redis.REPL_NONE)", "takes only REPL_ALL"),
    ] {
        let got = lua(&mut c, code);
        assert!(got.starts_with('-') && got.contains(want), "{code}: {got}");
    }
    c.cmd(&["HELLO", "3"]);
    c.send(&[
        "EVAL",
        "redis.setresp(3) return {verbatim_string={string='hi',format='mkd'}}",
        "0",
    ]);
    assert_eq!(c.line(), "=6");
    assert_eq!(c.line(), "mkd:hi");
    c.send(&["EVAL", "redis.setresp(3) return {big_number='12\\r\\n3'}", "0"]);
    assert_eq!(c.line(), "(12  3");
    s.stop();
}

#[test]
fn scripts_and_libraries_stay_as_long_as_they_should() {
    let dir = tmpdir("details-libs");
    let s = start(Some(dir.clone()));
    let mut c = Cli::new(s.addr);
    let sha = show(&c.cmd(&["SCRIPT", "LOAD", "return 7"]));
    // (the words of an error are not those of the interpreter)
    assert!(lua(&mut c, "\"not enough memory\"").starts_with("-ERR Error compiling"));
    assert_eq!(c.cmd(&["SCRIPT", "EXISTS", &sha]), V::A(vec![V::I(1)]));
    // (more functions than mlua has places for)
    let many = "#!lua name=many\nfor i = 1, 8200 do redis.register_function('f' .. i, function() return i end) end";
    let loaded = c.cmd(&["FUNCTION", "LOAD", many]);
    // (a library has half a second, which is not enough under a sanitizer)
    if slow() > 1 && show(&loaded).contains("FUNCTION LOAD timeout") {
        s.stop();
        let _ = std::fs::remove_dir_all(dir);
        return;
    }
    assert_eq!(loaded, b("many"));
    assert_eq!(c.cmd(&["FCALL", "f8200", "0"]), V::I(8200));
    let wide =
        "#!lua name=wide\nlocal t = {} for i = 1, 7990 do t[i] = 'x' .. i end redis.register_function(unpack(t))";
    assert!(show(&c.cmd(&["FUNCTION", "LOAD", wide])).starts_with("-ERR"));
    assert_eq!(c.cmd(&["FCALL", "f1", "0"]), V::I(1));
    drop(c);
    s.stop();
    let s = start(Some(dir.clone()));
    let mut c = Cli::new(s.addr);
    // (nobody has run a script yet)
    assert_eq!(info(&mut c, "number_of_functions"), "8200");
    assert_eq!(info(&mut c, "number_of_libraries"), "1");
    let stats = show(&c.cmd(&["FUNCTION", "STATS"]));
    assert!(stats.contains("libraries_count :1 functions_count :8200"), "{stats}");
    s.stop();
    let _ = std::fs::remove_dir_all(dir);
}

/// Of two libraries with the same function one is taken, whatever the moment the other comes at.
#[test]
fn a_function_is_in_one_library() {
    let s = start(None);
    for round in 0..40 {
        let took: usize = rdb_common::thread::scope(|sc| {
            let of = |lib: &'static str| {
                let addr = s.addr;
                sc.spawn(move || {
                    let code = format!("#!lua name={lib}\nredis.register_function('f', function() return 1 end)");
                    usize::from(Cli::new(addr).cmd(&["FUNCTION", "LOAD", &code]) == b(lib))
                })
            };
            [of("l1"), of("l2")].into_iter().map(|j| j.join().unwrap()).sum()
        });
        assert_eq!(took, 1, "{round}");
        assert_eq!(Cli::new(s.addr).cmd(&["FUNCTION", "FLUSH"]), V::S("OK".into()));
    }
    s.stop();
}

/// A script that was told to end writes nothing, and one that wrote goes on.
#[test]
fn a_killed_script_has_written_nothing() {
    let s = start(None);
    let code = "local t = os.clock() while os.clock() - t < tonumber(ARGV[1]) do end \
                redis.call('SET', 'k', 1) t = os.clock() while os.clock() - t < 0.01 do end return 1";
    for round in 0..40 {
        let addr = s.addr;
        let wait = format!("{}", 0.001 * f64::from(round % 10));
        let job = rdb_common::thread::spawn(move || Cli::new(addr).cmd(&["EVAL", code, "0", &wait]));
        let mut c = Cli::new(s.addr);
        let killed = loop {
            match show(&c.cmd(&["SCRIPT", "KILL"])) {
                k if k.starts_with("-NOTBUSY") && !job.is_finished() => {}
                k => break k,
            }
        };
        let got = show(&job.join().unwrap());
        let there = c.cmd(&["EXISTS", "k"]);
        match killed.as_str() {
            "OK" => assert!(got.contains("killed by user") && there == V::I(0), "{got}"),
            _ => assert!(got == ":1" && there == V::I(1), "{killed} {got}"),
        }
        c.cmd(&["DEL", "k"]);
    }
    s.stop();
}

#[test]
fn a_reader_learns_what_it_may_run_and_fills_no_log() {
    let auth: std::sync::Arc<rdb_kv::AuthFn> = std::sync::Arc::new(|u, p| match (u, p) {
        ("r", "pw") => Some(false),
        ("w", "pw") => Some(true),
        _ => None,
    });
    let s = Server::start(Config {
        addr: "127.0.0.1:0".into(),
        auth: Some(auth),
        ..Default::default()
    })
    .unwrap();
    let mut c = Cli::new(s.addr);
    assert_eq!(c.cmd(&["AUTH", "w", "pw"]), V::S("OK".into()));
    check(&mut c, &[("MULTI", "OK"), ("AUTH r pw", "QUEUED")]);
    c.cmd(&["EVAL", "return redis.pcall('SET', 'k', 1)", "0"]);
    let got = show(&c.cmd(&["EXEC"]));
    assert!(got.contains("NOPERM"), "{got}");
    let may = "return {redis.acl_check_cmd('set','k','v') and 1 or 0, redis.acl_check_cmd('get','k') and 1 or 0, \
               redis.acl_check_cmd('config','set','hz','1') and 1 or 0}";
    assert_eq!(show(&c.cmd(&["EVAL_RO", may, "0"])), "[:0 :1 :0]");
    // (a password is not guessed on one connection)
    let mut c = Cli::new(s.addr);
    for _ in 0..10 {
        assert!(show(&c.cmd(&["AUTH", "r", "no"])).starts_with("-WRONGPASS"));
    }
    let mut end = String::new();
    c.send(&["PING"]);
    assert_eq!(std::io::BufRead::read_line(&mut c.r, &mut end).unwrap_or(0), 0);
    s.stop();
}

/// (compared with a Redis)
#[test]
fn commands_outside_of_the_table_are_known() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let wrong = |n: &str| format!("-ERR wrong number of arguments for '{n}' command");
    for n in [
        "TIME x",
        "LASTSAVE x",
        "MULTI x",
        "DISCARD x",
        "UNWATCH x",
        "CONFIG",
        "SLOWLOG",
        "RESET x",
    ] {
        let name = n.split(' ').next().unwrap().to_lowercase();
        check(&mut c, &[(n, &wrong(&name))]);
    }
    let abort = "-EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command";
    check(
        &mut c,
        &[
            ("MULTI", "OK"),
            ("SET a 1", "QUEUED"),
            ("EXEC foo", abort),
            ("EXEC", "-ERR EXEC without MULTI"),
            ("EXISTS a", ":0"),
            ("COMMAND LIST FILTERBY PATTERN xre?d", "[xread]"),
            ("COMMAND LIST FILTERBY foo a", "-ERR syntax error"),
            ("COMMAND LIST x", "-ERR syntax error"),
        ],
    );
    assert!(!show(&c.cmd(&["COMMAND", "INFO", "ping", "eval", "publish", "watch"])).contains("nil"));
    // settings that would do nothing
    let no = |k: &str, why: &str| format!("-ERR CONFIG SET failed (possibly related to argument '{k}') - {why}");
    check(
        &mut c,
        &[
            (
                "CONFIG SET appendonly yes",
                &no("appendonly", "it cannot be changed on this server"),
            ),
            ("CONFIG SET appendonly no", "OK"),
            (
                "CONFIG SET timeout 5",
                &no("timeout", "it cannot be changed on this server"),
            ),
            ("CONFIG SET timeout 0", "OK"),
            (
                "CONFIG SET hz abc",
                &no("hz", "argument couldn't be parsed into an integer"),
            ),
            (
                "CONFIG SET busy-reply-threshold abc",
                &no("busy-reply-threshold", "argument couldn't be parsed into an integer"),
            ),
            (
                "CONFIG SET lazyfree-lazy-expire maybe",
                &no("lazyfree-lazy-expire", "argument must be 'yes' or 'no'"),
            ),
        ],
    );
    s.stop();
}

#[test]
fn the_client_list_tells_what_clients_do() {
    let s = start(None);
    let (mut a, mut sub, mut wait) = (Cli::new(s.addr), Cli::new(s.addr), Cli::new(s.addr));
    sub.cmd(&["CLIENT", "SETNAME", "sub"]);
    sub.cmd(&["SUBSCRIBE", "x"]);
    wait.cmd(&["CLIENT", "SETNAME", "wait"]);
    wait.send(&["BLPOP", "nothing", "0"]);
    a.cmd(&["CLIENT", "SETNAME", "a"]);
    a.cmd(&["CLIENT", "TRACKING", "ON"]);
    a.cmd(&["WATCH", "k1", "k2"]);
    let mut line = |who: &str| {
        let V::B(l) = a.cmd(&["CLIENT", "LIST"]) else { panic!() };
        let l = String::from_utf8(l).unwrap();
        l.lines()
            .find(|l| l.contains(&format!(" name={who} ")))
            .unwrap()
            .to_string()
    };
    assert!(line("sub").contains(" flags=P db=0 sub=1 psub=0 "), "{}", line("sub"));
    let end = std::time::Instant::now() + secs(10);
    while !line("wait").contains(" flags=b ") {
        assert!(std::time::Instant::now() < end, "{}", line("wait"));
    }
    assert!(line("a").contains(" flags=t "), "{}", line("a"));
    assert!(line("a").contains(" multi=-1 watch=2 "), "{}", line("a"));
    assert!(show(&a.cmd(&["CLIENT", "HELP"])).contains("TRACKING (ON|OFF)"));
    s.stop();
}

/// `CLIENT CACHING YES` is for the next command, whatever that is.
#[test]
fn caching_is_for_one_command() {
    let s = start(None);
    let (mut c, mut other) = (Cli::new(s.addr), Cli::new(s.addr));
    c.cmd(&["HELLO", "3"]);
    check(&mut c, &[("CLIENT TRACKING ON OPTIN", "OK")]);
    for (between, told) in [
        (&[][..], true),
        (&["PING"][..], false),
        (&["EVAL", "return 1", "0"], false),
        (&["BLPOP", "nothing", "0.01"], false),
        (&["CLIENT", "ID"], true),
    ] {
        c.cmd(&["CLIENT", "CACHING", "YES"]);
        if !between.is_empty() {
            c.cmd(between);
        }
        c.cmd(&["GET", "k"]);
        other.cmd(&["SET", "k", "1"]);
        c.send(&["ECHO", "end"]);
        let first = c.read();
        assert_eq!(matches!(first, V::P(_)), told, "{between:?}");
        if told {
            assert_eq!(c.read(), b("end"));
        }
    }
    s.stop();
}
