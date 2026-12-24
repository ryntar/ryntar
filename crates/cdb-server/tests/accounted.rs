//! What a command of the kv module, or a request that writes, takes after it began to change something, it has asked for
//! before.
//!
//! Nothing can be refused from the first change on, so a command says before it how much the rest will take. An estimate
//! that is too small, by some bytes for each of many things, ends a server only where there are very many of them, and
//! `memory.rs` finds that only if it guesses which. Here the allocator compares the two for every command that writes, over
//! values of every shape: the test does not need the memory to be short, and a command without a line in [`CASES`] fails.
#![allow(clippy::disallowed_types)]
use cdb_server::{ClusterConfig, Config, KvConfig, Server, UNSTOPPABLE};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

#[global_allocator]
static GLOBAL: cdb_server::Allocator<mimalloc::MiMalloc> = cdb_server::Allocator(mimalloc::MiMalloc);

/// Things in a value, or in a command.
const N: usize = 40_000;
/// What a command may take that it did not ask for: some forty bytes for each of them.
const MOST: usize = 3 << 19;

type Args = Vec<Vec<u8>>;

struct Client(BufReader<TcpStream>);

impl Client {
    fn new(at: SocketAddr) -> Client {
        let c = TcpStream::connect(at).expect("connect");
        c.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
        Client(BufReader::new(c))
    }

    fn send(&mut self, args: &Args) {
        let mut b = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            b.extend(format!("${}\r\n", a.len()).bytes());
            b.extend(a);
            b.extend(b"\r\n");
        }
        self.0.get_mut().write_all(&b).expect("send");
    }

    /// One reply: its first line, and the texts in it.
    fn reply(&mut self) -> (String, Vec<Vec<u8>>) {
        let mut line = String::new();
        self.0.read_line(&mut line).expect("a reply");
        let line = line.trim_end().to_string();
        let n = || line[1..].parse::<i64>().unwrap_or(-1);
        let mut texts = Vec::new();
        match line.as_bytes().first() {
            Some(b'$') if n() >= 0 => {
                let mut b = vec![0; n() as usize + 2];
                self.0.read_exact(&mut b).expect("a text");
                b.truncate(b.len() - 2);
                texts.push(b);
            }
            Some(b'*') => (0..n().max(0)).for_each(|_| texts.extend(self.reply().1)),
            Some(b'+') => texts.push(line[1..].into()),
            _ => {}
        }
        (line, texts)
    }

    fn call(&mut self, args: &Args) -> (String, Vec<Vec<u8>>) {
        self.send(args);
        self.reply()
    }
}

/// The words of `text`; `{…}!` stands for [`N`] times what is in it, `<n*x>` for one word of `n` times `x` (`<a|n*x|b>`:
/// between `a` and `b`), and `#` in them for the number of each.
fn command(text: &str) -> Args {
    let mut out = Args::new();
    let mut rest = text;
    while !rest.is_empty() {
        rest = rest.trim_start();
        // (`{"` begins a document)
        if let Some(r) = rest.strip_prefix('{').filter(|r| !r.starts_with('"')) {
            let (group, after) = r.split_once("}!").expect("the end of a group");
            for i in 0..N {
                out.extend(group.split(' ').map(|w| w.replace('#', &i.to_string()).into_bytes()));
            }
            rest = after;
            continue;
        }
        let (word, after) = rest.split_once(' ').unwrap_or((rest, ""));
        rest = after;
        out.push(match word.strip_prefix('<').and_then(|w| w.strip_suffix('>')) {
            Some(w) => {
                let (before, w) = w.split_once('|').unwrap_or(("", w));
                let (w, end) = w.split_once('|').unwrap_or((w, ""));
                let (n, x) = w.split_once('*').expect("a number of times");
                let n: usize = n.parse().unwrap_or(N);
                let many = (0..n).map(|i| x.replace('#', &i.to_string()));
                (before.to_string() + &many.collect::<String>() + end).into_bytes()
            }
            None => word.into(),
        });
    }
    out
}

/// The values the commands change: each is made anew for each of them.
const VALUES: &[(&str, &str)] = &[
    ("str", "SET str <4000000*x>"),
    ("list", "RPUSH list {v#}!"),
    ("list2", "RPUSH list2 {w#}!"),
    ("set", "SADD set {v#}!"),
    ("set2", "SADD set2 {w#}!"),
    ("ints", "SADD ints {#}!"),
    ("zset", "ZADD zset {# v#}!"),
    ("zset2", "ZADD zset2 {# w#}!"),
    ("lex", "ZADD lex {0 v#}!"),
    ("hash", "HSET hash {f# v#}!"),
    ("geo", "GEOADD geo {13.361389 38.115556 v#}!"),
    ("hll", "PFADD hll {v#}!"),
    ("arr", "JSON.SET arr $ <[|N*#,|0]>"),
    ("empties", "JSON.SET empties $ <[|N*{},|{}]>"),
    ("lists", "JSON.SET lists $ <[|N*[],|[]]>"),
    ("objs", "JSON.SET objs $ <[|N*{\"a\":1},|{}]>"),
    ("texts", "JSON.SET texts $ <[|N*\"t\",|\"\"]>"),
    ("bools", "JSON.SET bools $ <[|N*true,|true]>"),
    ("members", "JSON.SET members $ <{|N*\"k#\":{\"a\":1},|\"z\":1}>"),
    ("stream", "XADD stream 1-1 {f# v#}!"),
    ("log", ""),
];

/// For each command that writes, what it is asked to do.
const CASES: &[&str] = &[
    "SET str <4000000*y>",
    "SET str <4000000*y> GET",
    "SETNX new <4000000*y>",
    "SETEX new 100 <4000000*y>",
    "PSETEX new 100000 <4000000*y>",
    "GETSET str <4000000*y>",
    "GETDEL str",
    "GETEX str PERSIST",
    "GETEX str EX 100",
    "MSET {k# v#}!",
    "MSET {k#-of-a-longer-name-than-the-value v}!",
    "MSETNX {k# v#}!",
    "APPEND str <4000000*y>",
    "APPEND new <4000000*y>",
    "INCR n",
    "DECR n",
    "INCRBY n 2",
    "DECRBY n 2",
    "INCRBYFLOAT n 2.5",
    "SETRANGE str 5000000 x",
    "SETRANGE new 5000000 x",
    "DEL {k#}!",
    "DEL str list set zset hash arr stream",
    "UNLINK {k#}!",
    "UNLINK str list set zset hash arr stream",
    "EXPIRE set 100",
    "PEXPIRE set 100000",
    "EXPIREAT set 99999999999",
    "EXPIREAT set 1",
    "PEXPIREAT set 99999999999999",
    "PERSIST set",
    "RENAME hash new",
    "RENAME hash zset",
    "RENAMENX hash new",
    "COPY str new",
    "COPY zset new",
    "COPY arr zset REPLACE",
    "MOVE zset 1",
    "RESTORE new 0 dump:str",
    "RESTORE new 0 dump:list",
    "RESTORE new 0 dump:set",
    "RESTORE new 0 dump:ints",
    "RESTORE new 0 dump:zset",
    "RESTORE new 0 dump:hash",
    "RESTORE new 0 dump:arr",
    "RESTORE new 0 dump:empties",
    "RESTORE new 0 dump:members",
    "RESTORE new 0 dump:stream",
    "RESTORE new 0 dump:log",
    "RESTORE hash 0 dump:zset REPLACE",
    "SWAPDB 0 1",
    "HSET hash f v",
    "HSET hash {g# v#}!",
    "HSET hash {f# w#}!",
    "HSET new {g# v#}!",
    "HMSET hash {g# v#}!",
    "HSETNX hash new <4000000*y>",
    "HDEL hash {f#}!",
    "HDEL hash f1",
    "HINCRBY hash new 1",
    "HINCRBYFLOAT hash new 1.5",
    "SADD set {x#}!",
    "SADD ints {x#}!",
    "SADD ints one-that-is-no-number",
    "SADD new {#}!",
    "SREM set {v#}!",
    "SREM set v1",
    "SPOP set 40000",
    "SPOP set 30000",
    "SPOP set",
    "SPOP ints 30000",
    "SINTERSTORE new set set",
    "SUNIONSTORE new set set2 ints",
    "SDIFFSTORE new set set2",
    "SUNIONSTORE set set set2",
    "SMOVE set set2 v1",
    "ZADD zset {# x#}!",
    "ZADD zset {1 v#}!",
    "ZADD new {# x#}!",
    "ZADD zset INCR 5 v1",
    "ZINCRBY zset 5 v1",
    "ZREM zset {v#}!",
    "ZREMRANGEBYSCORE zset 5 39990",
    "ZREMRANGEBYRANK zset 5 39990",
    "ZREMRANGEBYLEX lex - +",
    "ZPOPMIN zset 39990",
    "ZPOPMAX zset 39990",
    "ZUNIONSTORE new 2 zset zset2",
    "ZUNIONSTORE zset 2 zset zset2",
    "ZINTERSTORE new 2 zset zset",
    "ZDIFFSTORE new 2 zset zset2",
    "ZRANGESTORE new zset 0 -1",
    "ZMPOP 1 zset MIN COUNT 39990",
    "BZMPOP 1 1 zset MIN COUNT 39990",
    "BZPOPMIN zset 1",
    "BZPOPMAX zset 1",
    "LPUSH list {x#}!",
    "RPUSH list {x#}!",
    "RPUSH new {x#}!",
    "RPUSH list <4000000*x>",
    "LPUSHX list {x#}!",
    "RPUSHX list {x#}!",
    "LPOP list 39990",
    "LPOP list",
    "RPOP list 39990",
    "LSET list 20000 <4000000*x>",
    "LREM list 0 v20000",
    "LTRIM list 5 39990",
    "LTRIM list 20000 20001",
    "LINSERT list BEFORE v20000 x",
    "LMOVE list list2 LEFT RIGHT",
    "RPOPLPUSH list list2",
    "BLPOP list 1",
    "BRPOP list 1",
    "BLMOVE list list2 LEFT RIGHT 1",
    "BRPOPLPUSH list list2 1",
    "LMPOP 1 list LEFT COUNT 39990",
    "BLMPOP 1 1 list LEFT COUNT 39990",
    "XADD stream * {f# v#}!",
    "XADD new * {f# v#}!",
    "XADD log MAXLEN = 5 * f v",
    "XADD log * f <4000000*x>",
    "XDEL log {1-#}!",
    "XDEL log 1-20000",
    "XTRIM log MAXLEN = 5",
    "XTRIM log MINID = 1-39000",
    "XREADGROUP GROUP g two STREAMS log >",
    "XREADGROUP GROUP new two STREAMS log >",
    "XREADGROUP GROUP g one STREAMS log 0",
    "XREADGROUP GROUP new two COUNT 30000 NOACK STREAMS log >",
    "XGROUP CREATE log other 0",
    "XGROUP CREATE new other 0 MKSTREAM",
    "XGROUP DESTROY log g",
    "XGROUP SETID log g 0",
    "XGROUP CREATECONSUMER log g three",
    "XGROUP DELCONSUMER log g one",
    "XACK log g {1-#}!",
    "XCLAIM log g two 0 {1-#}!",
    "XCLAIM log g two 0 {1-#}! JUSTID",
    "XCLAIM log new two 0 {1-#}! FORCE",
    "XAUTOCLAIM log g two 0 0 COUNT 40000",
    "XSETID log 99-1",
    "SETBIT str 40000000 1",
    "SETBIT new 40000000 1",
    "BITOP NOT new str",
    "BITOP AND str str list-that-is-not-there",
    "BITOP XOR new str str",
    "BITFIELD str SET u8 40000000 5",
    "BITFIELD new SET u8 40000000 5",
    "BITFIELD str {INCRBY u8 # 5}!",
    "PFADD hll {x#}!",
    "PFADD new {x#}!",
    "PFMERGE new hll hll",
    "PFDEBUG GETREG hll",
    "PFDEBUG TODENSE hll",
    "GEOADD geo {13.361389 38.115556 x#}!",
    "GEORADIUS geo 13 38 200 km STORE new",
    "GEORADIUS geo 13 38 200 km STOREDIST new",
    "GEORADIUSBYMEMBER geo v1 200 km STORE new",
    "GEOSEARCHSTORE new geo FROMMEMBER v1 BYRADIUS 200 km",
    "SORT list ALPHA STORE new",
    "SORT ints STORE new",
    "SORT ints BY nokey GET nothing* STORE new",
    "FLUSHDB",
    "FLUSHALL",
    "FLUSHALL ASYNC",
    "JSON.SET arr $ <[|N*#,|0]>",
    "JSON.SET arr $[*] 5",
    "JSON.SET arr $[*] {\"a\":[1,2]}",
    "JSON.SET arr $[*] \"a-text-that-is-longer-than-a-number\"",
    "JSON.SET empties $[*].b 1",
    "JSON.SET empties $[*].b {\"a\":[1,2]}",
    "JSON.SET objs $[*].b 1",
    "JSON.SET objs $[*].a [1,2,3]",
    "JSON.SET members $.new 1",
    "JSON.SET members $.*.new 1",
    "JSON.SET new $ <{|N*\"k#\":{\"a\":1},|\"z\":1}>",
    "JSON.MSET empties $[*].b 1 objs $[*].b 1",
    "JSON.MSET empties $[*].b 1 empties $[*].c 1",
    "JSON.MSET {j# $ {}}!",
    "JSON.DEL arr",
    "JSON.DEL arr $[*]",
    "JSON.DEL objs $[*].a",
    "JSON.FORGET members $.*",
    "JSON.NUMINCRBY arr $[*] 5",
    "JSON.NUMINCRBY arr $[*] 0.5",
    "JSON.NUMMULTBY arr $[*] 5",
    "JSON.STRAPPEND texts $[*] \"more-of-it-than-there-was\"",
    "JSON.ARRAPPEND arr $ {#}!",
    "JSON.ARRAPPEND lists $[*] 1",
    "JSON.ARRAPPEND lists $[*] 1 2 3 4 5 6",
    "JSON.ARRINSERT arr $ 0 {#}!",
    "JSON.ARRINSERT lists $[*] 0 {\"a\":1}",
    "JSON.ARRPOP arr $ 0",
    "JSON.ARRPOP lists $[*]",
    "JSON.ARRTRIM arr $ 5 39990",
    "JSON.ARRTRIM lists $[*] 0 1",
    "JSON.TOGGLE bools $[*]",
    "JSON.CLEAR arr $",
    "JSON.CLEAR objs $[*]",
    "JSON.MERGE empties $[*] {\"b\":1}",
    "JSON.MERGE empties $ {\"b\":1}",
    "JSON.MERGE objs $[*] {\"b\":{\"c\":1}}",
    "JSON.MERGE members $ <{|N*\"k#\":{\"b\":2},|\"z\":1}>",
    "JSON.MERGE members $ <{|N*\"n#\":{\"b\":2},|\"z\":1}>",
    "FT.CREATE x SCHEMA <a-name-of|4000000*x> TEXT",
    "FT.CREATE x PREFIX 40000 {p#}! SCHEMA t TEXT",
    "FT.ALTER i0 SCHEMA ADD u TEXT",
    "FT.DROPINDEX i0",
    "FT.DROPINDEX i0 DD",
    "EVAL <40000*redis.call('SET',KEYS[1],'v')\n> 1 a",
    "EVAL for\u{a0}i=1,40000\u{a0}do\u{a0}redis.call('SET','k'..i,'v')\u{a0}end 0",
];

/// Which commands write, but for those only the server itself sends.
fn writes(c: &mut Client) -> BTreeSet<String> {
    c.send(&vec!["COMMAND".into()]);
    let mut line = String::new();
    c.0.read_line(&mut line).expect("a reply");
    let n: usize = line[1..].trim_end().parse().expect("a number of commands");
    (0..n)
        .filter_map(|_| {
            let texts = c.reply().1;
            let name = String::from_utf8_lossy(texts.first()?).to_lowercase();
            texts[1..].iter().any(|f| f == b"write").then_some(name)
        })
        .filter(|n| !n.starts_with("ryntar."))
        .collect()
}

/// Runs the cases and says on the error output which one begins. `crowded`: with all that is told of a change.
fn run(crowded: bool) {
    let dir = std::env::temp_dir().join(format!("ryntar-accounted-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    cdb_server::pretend(64 << 30);
    let server = Server::builder(Config {
        http_addr: "127.0.0.1:0".into(),
        data_dir: dir.clone(),
        kv: Some(KvConfig {
            addr: "127.0.0.1:0".into(),
            persist: crowded,
            maxmemory: Some(8 << 30),
            ..KvConfig::default()
        }),
        ..Config::default()
    })
    .start()
    .expect("start");
    let at = server.kv_addr().expect("the kv module");
    let mut c = Client::new(at);
    let named: BTreeSet<String> = CASES
        .iter()
        .map(|c| c.split(' ').next().expect("a name").to_lowercase())
        .collect();
    let missing: Vec<String> = writes(&mut c).into_iter().filter(|n| !named.contains(n)).collect();
    assert!(missing.is_empty(), "no case for the commands {missing:?}");

    let mut listeners = Vec::new();
    if crowded {
        assert_eq!(c.call(&command("CONFIG SET notify-keyspace-events KEA")).0, "+OK");
        for all in ["PSUBSCRIBE *", "CLIENT TRACKING ON BCAST"] {
            let mut l = Client::new(at);
            if all.starts_with("CLIENT") {
                l.call(&command("HELLO 3"));
            }
            l.send(&command(all));
            let mut from = l.0.get_ref().try_clone().unwrap();
            from.set_read_timeout(None).unwrap();
            listeners.push(l);
            cdb_common::thread::spawn(move || {
                let mut b = [0; 64 << 10];
                while from.read(&mut b).is_ok_and(|n| n > 0) {}
            });
        }
    }
    for case in CASES {
        // (alone, and with a copy that shares it: then it is copied before it is changed)
        for shared in [false, true] {
            cdb_server::watch_unstoppable(0);
            assert_eq!(c.call(&command("FLUSHALL")).0, "+OK");
            let words: BTreeSet<&str> = case.split(' ').map(|w| w.trim_start_matches("dump:")).collect();
            let mut dumps = BTreeMap::new();
            let mut there = 0;
            for (key, make) in VALUES.iter().filter(|v| words.contains(v.0)) {
                there += 1;
                if *key == "log" {
                    for i in 0..N {
                        c.send(&command(&format!("XADD log 1-{} f v{i}", i + 1)));
                        c.reply();
                    }
                    for x in [
                        "XGROUP CREATE log g 0",
                        "XGROUP CREATE log new 0",
                        "XREADGROUP GROUP g one STREAMS log >",
                    ] {
                        let r = c.call(&command(x)).0;
                        assert!(!r.starts_with('-'), "{x}: {r}");
                    }
                } else {
                    let r = c.call(&command(make)).0;
                    assert!(!r.starts_with('-'), "{key}: {r}");
                }
                if shared {
                    c.call(&command(&format!("COPY {key} copy-of-{key}")));
                }
                if case.contains("dump:") {
                    let d = c.call(&command(&format!("DUMP {key}"))).1.remove(0);
                    dumps.insert(format!("dump:{key}").into_bytes(), d);
                }
            }
            if shared && there == 0 {
                continue;
            }
            if case.starts_with("DEL {") || case.starts_with("UNLINK {") {
                c.call(&command("MSET {k# v#}!"));
            }
            let indexes = if crowded { 30 } else { 1 };
            for i in 0..indexes {
                c.call(&command(&format!("FT.DROPINDEX i{i}")));
                if crowded || case.starts_with("FT.") {
                    assert_eq!(c.call(&command(&format!("FT.CREATE i{i} SCHEMA t TEXT"))).0, "+OK");
                    c.call(&command(&format!("FT.SEARCH i{i} a")));
                }
            }
            let mut args = command(case);
            for a in &mut args {
                if let Some(d) = dumps.get(a) {
                    a.clone_from(d);
                }
                if args_of_a_script(a) {
                    *a = String::from_utf8_lossy(a).replace('\u{a0}', " ").into_bytes();
                }
            }
            eprintln!("CASE {case}{}", if shared { " (shared)" } else { "" });
            cdb_server::watch_unstoppable(MOST);
            let r = c.call(&args).0;
            // (what follows the reply)
            c.call(&command("PING"));
            cdb_server::watch_unstoppable(0);
            eprintln!("SAID {}", r.chars().take(200).collect::<String>());
        }
    }
    eprintln!("CASE none");
    server.shutdown().expect("a clean end");
    let _ = std::fs::remove_dir_all(&dir);
    std::process::exit(0);
}

fn args_of_a_script(a: &[u8]) -> bool {
    a.starts_with("for\u{a0}".as_bytes())
}

/// Requests that write: what is there before (more requests, with `;` between them), and the request. `«n*x»` stands for
/// `n` times `x` with commas between them, `«n^x»` for the same without; `#` in them for the number of each, `¶` for the
/// end of a line.
const REQUESTS: &[(&str, &str)] = &[
    ("", "PUT /i {\"aliases\":{«N*\"a#\":{}»}}"),
    ("", "PUT /i {\"aliases\":{«2000*\"a#\":{\"filter\":{\"term\":{\"k\":\"«1000^x»\"}}}»}}"),
    ("", "PUT /i {\"mappings\":{\"_meta\":{«N*\"m#\":[1,{}]»}}}"),
    ("", "PUT /i {\"mappings\":{\"properties\":{«450*\"f#\":{\"type\":\"text\",\"fields\":{\"k\":{\"type\":\"keyword\"}}}»}}}"),
    ("", "PUT /i {\"settings\":{\"analysis\":{\"filter\":{\"s\":{\"type\":\"stop\",\"stopwords\":[«N*\"w#\"»]}}}}}"),
    ("PUT /i", "PUT /i/_mapping {\"_meta\":{«N*\"m#\":[1,{}]»}}"),
    ("PUT /i", "PUT /i/_mapping {\"properties\":{«900*\"f#\":{\"type\":\"text\"}»}}"),
    ("PUT /i", "PUT /i/_settings {\"index\":{\"number_of_replicas\":0}}"),
    ("PUT /i", "POST /_aliases {\"actions\":[«N*{\"add\":{\"index\":\"i\",\"alias\":\"a#\"}}»]}"),
    ("PUT /i;POST /_aliases {\"actions\":[«N*{\"add\":{\"index\":\"i\",\"alias\":\"a#\"}}»]}", "POST /_aliases {\"actions\":[{\"add\":{\"index\":\"i\",\"alias\":\"b\"}}]}"),
    ("PUT /i;POST /_aliases {\"actions\":[«N*{\"add\":{\"index\":\"i\",\"alias\":\"a#\"}}»]}", "DELETE /i/_alias/*"),
    ("PUT /i;POST /_aliases {\"actions\":[«N*{\"add\":{\"index\":\"i\",\"alias\":\"a#\"}}»]}", "DELETE /i"),
    ("", "PUT /_index_template/t {\"index_patterns\":[\"t*\"],\"template\":{\"aliases\":{«N*\"a#\":{}»}}}"),
    ("", "PUT /_index_template/t {\"index_patterns\":[\"t*\"],\"_meta\":{«N*\"m#\":[1,{}]»}}"),
    ("", "PUT /_component_template/c {\"template\":{\"mappings\":{\"_meta\":{«N*\"m#\":[1,{}]»}}}}"),
    ("", "PUT /_ingest/pipeline/p {\"processors\":[«5000*{\"set\":{\"field\":\"f#\",\"value\":\"«100^x»\"}}»]}"),
    ("", "PUT /_scripts/s {\"script\":{\"lang\":\"mustache\",\"source\":\"«60000^x»\"}}"),
    ("", "PUT /_ilm/policy/p {\"policy\":{\"_meta\":{«N*\"m#\":[1,{}]»},\"phases\":{}}}"),
    ("", "PUT /_cluster/settings {\"persistent\":{\"logger\":{\"«10000^k»\":{«1000*\"a#\":1»}}}}"),
    ("", "PUT /_cluster/settings?flat_settings=true {\"persistent\":{\"logger\":{\"«10000^k»\":{«1000*\"a#\":1»}}}}"),
    ("", "PUT /_cluster/settings {\"persistent\":{\"logger\":{\"«10000^k»\":{«500*\"a#\":1»}}},\"transient\":{\"logger\":{\"«10000^k»\":{«500*\"a#\":1»}}}}"),
    ("", "PUT /_query_rules/r {\"rules\":[«99*{\"rule_id\":\"r#\",\"type\":\"pinned\",\"criteria\":[{\"type\":\"exact\",\"metadata\":\"m\",\"values\":[\"«10000^x»\"]}],\"actions\":{\"ids\":[\"1\"]}}»]}"),
    ("PUT /i", "PUT /_application/search_application/s {\"indices\":[\"i\"],\"template\":{\"script\":{\"source\":\"«60000^x»\"}}}"),
    ("", "PUT /i/_doc/1 {\"a\":\"«4000000^x»\"}"),
    ("", "PUT /i/_doc/1 {\"a\":[«N*\"v#\"»]}"),
    ("", "PUT /i/_doc/1 {\"o\":{«450*\"f#\":\"«1000^x»\"»}}"),
    ("", "POST /i/_doc {\"a\":[«N*{\"b\":#}»]}"),
    ("PUT /i {\"mappings\":{\"properties\":{\"n\":{\"type\":\"nested\"}}}}", "PUT /i/_doc/1 {\"n\":[«9000*{\"b\":#}»]}"),
    ("PUT /i {\"mappings\":{\"properties\":{\"n\":{\"type\":\"flattened\"}}}}", "PUT /i/_doc/1 {\"n\":{«N*\"k#\":\"v\"»}}"),
    ("PUT /i/_doc/1 {\"a\":[«N*\"v#\"»]}", "POST /i/_update/1 {\"doc\":{\"b\":1}}"),
    ("PUT /i/_doc/1 {\"a\":[«N*\"v#\"»]}", "POST /i/_update/1?_source=true {\"doc\":{\"b\":1}}"),
    ("PUT /i/_doc/1 {\"a\":[«N*\"v#\"»]}", "POST /i/_update/1 {\"script\":\"ctx._source.b = ctx._source.a\"}"),
    ("PUT /i/_doc/1 {\"a\":[«N*\"v#\"»]}", "DELETE /i/_doc/1"),
    ("", "POST /i/_bulk «N^{\"index\":{\"_id\":\"#\"}}¶{\"a\":#}¶»"),
    ("", "POST /i/_bulk «N^{\"index\":{}}¶{\"a\":#}¶»"),
    ("", "POST /_bulk «100^{\"index\":{\"_index\":\"i#\"}}¶{\"a\":#}¶»"),
    ("", "POST /i/_bulk «N^{\"index\":{\"_id\":\"#\"}}¶{\"a\"¶»"),
    ("", "POST /i/_bulk «N^{\"delete\":{\"_id\":\"#\"}}¶»"),
    ("", "POST /i/_bulk «5000^{\"update\":{\"_id\":\"#\"}}¶{\"doc\":{\"a\":#},\"doc_as_upsert\":true}¶»"),
    ("DOCS", "POST /i/_delete_by_query {\"query\":{\"match_all\":{}}}"),
    ("DOCS", "POST /i/_update_by_query"),
    ("DOCS", "POST /_reindex {\"source\":{\"index\":\"i\"},\"dest\":{\"index\":\"j\"}}"),
    ("DOCS", "POST /i/_refresh"),
    ("DOCS", "POST /i/_forcemerge?max_num_segments=1"),
    ("DOCS", "POST /i/_search?scroll=1m {\"size\":10000}"),
    ("DOCS", "POST /i/_pit?keep_alive=1m"),
    ("DOCS", "PUT /i/_block/write"),
    ("", "PUT /_kv/k «4000000^x»"),
    ("PUT /_kv/k x", "PUT /_kv/_sink/s {\"stream\":\"st\",\"index\":\"i\"}"),
    ("", "PUT /_kv/_index/h {\"prefix\":\"«4000^x»\"}"),
    ("", "POST /_kv/_command [\"MSET\",«N*\"k#\",\"v\"»]"),
    ("", "POST /_mcp [{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"run\",\"arguments\":{\"code\":\"return redis('SET','a','b')\"}}},{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"«4000000^m»\"}]"),
];

/// What [`REQUESTS`] calls `DOCS`.
const DOCS: &str = "POST /i/_bulk?refresh=true «N^{\"index\":{\"_id\":\"#\"}}¶{\"a\":#,\"t\":\"some words #\"}¶»";

fn fill(text: &str) -> String {
    let Some((before, rest)) = text.split_once('«') else {
        return text.replace('¶', "\n");
    };
    // (one may be in another)
    let (mut depth, mut end) = (1, 0);
    for (i, c) in rest.char_indices() {
        depth += i32::from(c == '«') - i32::from(c == '»');
        if depth == 0 {
            end = i;
            break;
        }
    }
    let (group, after) = (&rest[..end], &rest[end + '»'.len_utf8()..]);
    let at = group.find(['*', '^']).expect("how it is repeated");
    let (n, x) = (group[..at].parse().unwrap_or(N), &group[at + 1..]);
    let x = fill(x);
    let all: Vec<String> = (0..n).map(|i| x.replace('#', &i.to_string())).collect();
    let all = all.join(if group[at..].starts_with('*') { "," } else { "" });
    before.replace('¶', "\n") + &all + &fill(after)
}

/// The status of the answer and its beginning.
fn ask(at: SocketAddr, request: &str) -> (u16, String) {
    let mut words = request.splitn(3, ' ');
    let (method, path) = (words.next().expect("a method"), words.next().expect("a path"));
    let body = fill(words.next().unwrap_or(""));
    let mut c = TcpStream::connect(at).expect("connect");
    c.set_read_timeout(Some(Duration::from_secs(120))).unwrap();
    let kind = if path.contains("_bulk") {
        "application/x-ndjson"
    } else {
        "application/json"
    };
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: {kind}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    c.write_all(head.as_bytes()).expect("send");
    c.write_all(body.as_bytes()).expect("send");
    let mut answer = Vec::new();
    c.read_to_end(&mut answer).expect("an answer");
    let text = String::from_utf8_lossy(&answer[..answer.len().min(1500)]).into_owned();
    let status = text.split(' ').nth(1).and_then(|s| s.parse().ok()).expect("a status");
    (status, text.split_once("\r\n\r\n").map_or("", |t| t.1).to_string())
}

fn run_requests(cluster: bool) {
    let dir = std::env::temp_dir().join(format!("ryntar-accounted-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    cdb_server::pretend(64 << 30);
    let free = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let addr = free.local_addr().expect("a port").to_string();
    drop(free);
    let alone = ClusterConfig {
        masters: vec![("n0".into(), addr.clone())],
        node_id: "n0".into(),
        advertise: Some(addr.clone()),
        roles: "master,data,coordinator".into(),
        store: Some(format!("file://{}", dir.join("store").display())),
        ..ClusterConfig::default()
    };
    let server = Server::builder(Config {
        http_addr: addr,
        data_dir: dir.join("data"),
        cluster_secret: cluster.then(|| "a secret of this test only".into()),
        cluster: cluster.then_some(alone),
        // (nobody is there to take its shards)
        drain_timeout: Duration::from_secs(1),
        kv: Some(KvConfig {
            addr: "127.0.0.1:0".into(),
            maxmemory: Some(8 << 30),
            ..KvConfig::default()
        }),
        mcp: Some(cdb_server::McpConfig::default()),
        ..Config::default()
    })
    .start()
    .expect("start");
    let at = server.addr();
    let end = Instant::now() + Duration::from_secs(60);
    while ask(at, "GET /_health/ready").0 != 200 {
        assert!(Instant::now() < end, "it does not get ready");
        std::thread::sleep(Duration::from_millis(100));
    }
    for (before, request) in REQUESTS {
        let (status, said) = ask(at, "DELETE /*");
        assert!(status < 300, "{status} {said}");
        ask(at, "DELETE /_index_template/t");
        for r in before.split(';').filter(|r| !r.is_empty()) {
            let (status, said) = ask(at, if r == "DOCS" { DOCS } else { r });
            assert!(status < 300, "{r:.100}: {status} {said}");
        }
        eprintln!("CASE {request}");
        cdb_server::watch_unstoppable(MOST);
        let (status, said) = ask(at, request);
        cdb_server::watch_unstoppable(0);
        eprintln!(
            "SAID {}{}",
            if status < 300 { "" } else { "-" },
            said.chars().take(300).collect::<String>().replace('\n', " ")
        );
    }
    eprintln!("CASE none");
    server.shutdown().expect("a clean end");
    let _ = std::fs::remove_dir_all(&dir);
    std::process::exit(0);
}

const CHILD: &str = "ACCOUNTED_CHILD";

/// Runs the test `name` once more as a process of its own, `kind` of it; what was wrong.
fn child(name: &str, kind: &str) -> String {
    let out = std::process::Command::new(std::env::current_exe().expect("this program"))
        .args(["--exact", name, "--nocapture"])
        .env(CHILD, kind)
        .env("RYNTAR_DESTRUCTIVE_REQUIRES_NAME", "false")
        .output()
        .expect("a process");
    let text = String::from_utf8_lossy(&out.stderr);
    let end = text.lines().skip_while(|l| !l.contains("panicked at")).take(6);
    let end = end.collect::<Vec<_>>().join("\n");
    assert!(out.status.success(), "{kind}: {}\n{end}", out.status);
    let mut wrong = String::new();
    for part in text.split("CASE ").skip(1) {
        let name = part.lines().next().unwrap_or("");
        // (one that is refused changes nothing, and shows nothing)
        let said = part.lines().find_map(|l| l.strip_prefix("SAID "));
        if let Some(e) = said.filter(|s| s.starts_with('-')) {
            wrong.push_str(&format!("{kind}: {name:.80}: {e}\n"));
        }
        // (what waits to be written into the journal has a limit of its own, for all commands together)
        let waits = |at: &usize| !part[*at..].contains("<cdb_kv::aof::Aof>::append");
        if let Some(at) = part.find(UNSTOPPABLE).filter(waits) {
            let ours = |l: &&str| l.contains("cdb_kv::") || l.contains("cdb_server::");
            let own = |l: &&str| {
                !["memgov", "Allocator", "alloc::", "core::"]
                    .iter()
                    .any(|x| l.contains(x))
            };
            let from = part[at..].lines().filter(ours).filter(own).map(str::trim);
            let from: Vec<&str> = from.take(12).collect();
            let first = part[at..].lines().next().unwrap_or("");
            wrong.push_str(&format!("{kind}: {name:.80}: {first}\n    {}\n", from.join("\n    ")));
        }
    }
    wrong
}

/// Runs `f` in a thread that is named as the client of the tests: what it makes to send is not taken by the server.
fn as_client(f: impl FnOnce() + Send + 'static) {
    let client = cdb_common::thread::Builder::new().name("no_request-client".into());
    let ran = client.spawn(f).expect("a thread").join();
    assert!(ran.is_ok(), "the client ended");
}

#[test]
fn what_a_command_takes_after_its_change_is_asked_for() {
    if let Ok(kind) = std::env::var(CHILD) {
        as_client(move || run(kind == "crowded"));
    }
    let wrong = ["alone", "crowded"].map(|kind| child("what_a_command_takes_after_its_change_is_asked_for", kind));
    assert!(wrong.concat().is_empty(), "\n{}", wrong.concat());
}

#[test]
fn what_a_request_takes_after_its_change_is_asked_for() {
    if let Ok(kind) = std::env::var(CHILD) {
        as_client(move || run_requests(kind == "cluster"));
    }
    let wrong = ["http", "cluster"].map(|kind| child("what_a_request_takes_after_its_change_is_asked_for", kind));
    let wrong = wrong.concat();
    assert!(wrong.is_empty(), "\n{wrong}");
}
