//! What a command of the kv module, or a request that writes, takes after it began to change something, it has asked for
//! before.
//!
//! Nothing can be refused from the first change on, so a command says before it how much the rest will take. An estimate
//! that is too small, by some bytes for each of many things, ends a server only where there are very many of them, and
//! `memory.rs` finds that only if it guesses which. Here the allocator compares the two for every command that writes, over
//! values of every shape: the test does not need the memory to be short, and a command without a line in [`CASES`] fails.
#![allow(clippy::disallowed_types)]
use rdb_server::{ClusterConfig, Config, KvConfig, Server, UNSTOPPABLE};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

#[global_allocator]
static GLOBAL: rdb_server::Allocator<mimalloc::MiMalloc> = rdb_server::Allocator(mimalloc::MiMalloc);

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
            Some(b'*' | b'>') => (0..n().max(0)).for_each(|_| texts.extend(self.reply().1)),
            Some(b'%') => (0..2 * n().max(0)).for_each(|_| texts.extend(self.reply().1)),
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
    ("mortal", "SET mortal <4000000*x> EX 100000"),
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
    ("triples", "JSON.SET triples $ <[|N*[1,2,3],|[1,2,3]]>"),
    ("objs", "JSON.SET objs $ <[|N*{\"a\":1},|{}]>"),
    ("texts", "JSON.SET texts $ <[|N*\"t\",|\"\"]>"),
    ("bools", "JSON.SET bools $ <[|N*true,|true]>"),
    ("members", "JSON.SET members $ <{|N*\"k#\":{\"a\":1},|\"z\":1}>"),
    ("stream", "XADD stream 1-1 {f# v#}!"),
    ("log", ""),
    ("long", ""),
    ("some", "SADD some 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61 62 63 64 65 66 67 68 69 70 71 72 73 74 75 76 77 78 79 80 81 82 83 84 85 86 87 88 89 90 91 92 93 94 95 96 97 98 99 100 101 102 103 104 105 106 107 108 109 110 111 112 113 114 115 116 117 118 119 120 121 122 123 124 125 126 127 128 129 130 131 132 133 134 135 136 137 138 139 140 141 142 143 144 145 146 147 148 149 150 151 152 153 154 155 156 157 158 159 160 161 162 163 164 165 166 167 168 169 170 171 172 173 174 175 176 177 178 179 180 181 182 183 184 185 186 187 188 189 190 191 192 193 194 195 196 197 198 199 200 201 202 203 204 205 206 207 208 209 210 211 212 213 214 215 216 217 218 219 220 221 222 223 224 225 226 227 228 229 230 231 232 233 234 235 236 237 238 239 240 241 242 243 244 245 246 247 248 249 250 251 252 253 254 255 256 257 258 259 260 261 262 263 264 265 266 267 268 269 270 271 272 273 274 275 276 277 278 279 280 281 282 283 284 285 286 287 288 289 290 291 292 293 294 295 296 297 298 299 300 301 302 303 304 305 306 307 308 309 310 311 312 313 314 315 316 317 318 319 320 321 322 323 324 325 326 327 328 329 330 331 332 333 334 335 336 337 338 339 340 341 342 343 344 345 346 347 348 349 350 351 352 353 354 355 356 357 358 359 360 361 362 363 364 365 366 367 368 369 370 371 372 373 374 375 376 377 378 379 380 381 382 383 384 385 386 387 388 389 390 391 392 393 394 395 396 397 398 399"),
];

/// For each command that writes, what it is asked to do. `~`: it is refused, whatever the memory (`§`: a byte that is no
/// text).
const CASES: &[&str] = &[
    "SET str <4000000*y>",
    "SET str <4000000*y> GET",
    "SETNX new <4000000*y>",
    "SETEX new 100 <4000000*y>",
    "PSETEX new 100000 <4000000*y>",
    "GETSET str <4000000*y>",
    "GETDEL str",
    "GETEX mortal PERSIST",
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
    "PERSIST mortal",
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
    "SADD some one-that-is-no-number",
    "SADD some {x#}!",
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
    "XDEL long {1-#}!",
    "XTRIM long MAXLEN = 7",
    "XADD long MAXLEN = 7 * f v",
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
    "JSON.ARRAPPEND arr $ <{|N*\"k#\":{\"a\":{\"a\":1}},|\"z\":1}>",
    "JSON.ARRINSERT arr $ 0 <{|N*\"k#\":{\"a\":{\"a\":1}},|\"z\":1}>",
    "JSON.MERGE arr $ <{|N*\"k#\":{\"a\":{\"a\":1}},|\"z\":1}>",
    "JSON.ARRAPPEND lists $[*] 1",
    "JSON.ARRAPPEND lists $[*] 1 2 3 4 5 6",
    "JSON.ARRINSERT arr $ 0 {#}!",
    "JSON.ARRINSERT lists $[*] 0 {\"a\":1}",
    "JSON.ARRPOP arr $ 0",
    "JSON.ARRPOP triples $[*]",
    "JSON.ARRTRIM arr $ 5 39990",
    "JSON.ARRTRIM triples $[*] 0 1",
    "JSON.TOGGLE bools $[*]",
    "JSON.CLEAR arr $",
    "JSON.CLEAR objs $[*]",
    "JSON.MERGE empties $[*] {\"b\":1}",
    "JSON.MERGE empties $ {\"b\":1}",
    "JSON.MERGE objs $[*] {\"b\":{\"c\":1}}",
    "JSON.MERGE members $ <{|N*\"k#\":{\"b\":2},|\"z\":1}>",
    "JSON.MERGE members $ <{|N*\"n#\":{\"b\":2},|\"z\":1}>",
    "FT.CREATE x SCHEMA <a-name-of|4000000*x> TEXT",
    "FT.CREATE x STOPWORDS 40000 {p#}! SCHEMA t TEXT",
    "FT.ALTER i0 SCHEMA ADD u TEXT",
    "FT.DROPINDEX i0",
    "FT.DROPINDEX i0 DD",
    "EVAL <40000*redis.call('SET',KEYS[1],'v')\n> 1 a",
    "EVAL for\u{a0}i=1,40000\u{a0}do\u{a0}redis.call('SET','k'..i,'v')\u{a0}end 0",
    "EVAL for\u{a0}i=1,40000\u{a0}do\u{a0}redis.call('SET','k'..i,'v')\u{a0}end\u{a0}return\u{a0}redis.call('GET','k1') 0",
    "EVAL for\u{a0}i=1,40000\u{a0}do\u{a0}redis.call('DEL','k'..i-1)\u{a0}end 0",
    "~CONFIG SET <3000000*§> v",
    "~CONFIG SET maxmemory <3000000*§>",
    "~CONFIG <3000000*§>",
    "~FUNCTION <3000000*§>",
    "~SCRIPT <3000000*§>",
    "~CLIENT <3000000*§>",
    "~CLIENT SETNAME <3000000*§>",
    "~CLIENT KILL TYPE <3000000*§>",
    "~CLIENT KILL USER <3000000*§>",
    "~HELLO 3 <3000000*§>",
    "~AUTH <3000000*§>",
    "~AUTH <3000000*§> <3000000*§>",
    "~PUBSUB <3000000*§>",
    "~<3000000*§> a",
];

/// Commands that work on all keys there are.
const ON_ALL: &[&str] = &[
    "SWAPDB",
    "FLUSHDB",
    "FLUSHALL",
    "DEL {",
    "UNLINK {",
    "FT.CREATE",
    "FT.DROPINDEX",
    "EVAL for\u{a0}i=1,40000\u{a0}do\u{a0}redis.call('DEL'",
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
    rdb_server::pretend(64 << 30);
    let server = Server::builder(Config {
        http_addr: "127.0.0.1:0".into(),
        data_dir: dir.clone(),
        kv: Some(KvConfig {
            addr: "127.0.0.1:0".into(),
            persist: crowded,
            maxmemory: Some(2 << 30),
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
        .map(|c| {
            c.trim_start_matches('~')
                .split(' ')
                .next()
                .expect("a name")
                .to_lowercase()
        })
        .collect();
    let missing: Vec<String> = writes(&mut c).into_iter().filter(|n| !named.contains(n)).collect();
    assert!(missing.is_empty(), "no case for the commands {missing:?}");

    let mut listeners = Vec::new();
    if crowded {
        assert_eq!(c.call(&command("CONFIG SET notify-keyspace-events KEA")).0, "+OK");
        for all in ["PSUBSCRIBE *", "CLIENT TRACKING ON BCAST"] {
            let mut l = Client::new(at);
            if all.starts_with("CLIENT") {
                let r = l.call(&command("HELLO 3")).0;
                assert!(r.starts_with('%'), "HELLO 3: {r}");
            }
            let r = l.call(&command(all)).0;
            assert!(r == "+OK" || r == "*3", "{all}: {r}");
            let mut from = l.0.get_ref().try_clone().unwrap();
            from.set_read_timeout(None).unwrap();
            listeners.push(l);
            rdb_common::thread::spawn(move || {
                let mut b = [0; 64 << 10];
                while from.read(&mut b).is_ok_and(|n| n > 0) {}
            });
        }
    }
    if crowded {
        // (each hash that changes is told to its index: here to one of a long name)
        let index = format!("PUT /_kv/_index/{} {{\"prefix\":\"\"}}", "i".repeat(255));
        let (status, said) = ask(server.addr(), &index);
        assert!(status < 300, "{said}");
    }
    for case in CASES {
        // (alone, and with a copy that shares it: then it is copied before it is changed)
        for shared in [false, true] {
            rdb_server::watch_unstoppable(0);
            assert_eq!(c.call(&command("FLUSHALL")).0, "+OK");
            let words: BTreeSet<&str> = case.split(' ').map(|w| w.trim_start_matches("dump:")).collect();
            let mut dumps = BTreeMap::new();
            let mut there = 0;
            for (key, make) in VALUES.iter().filter(|v| words.contains(v.0)) {
                there += 1;
                if *key == "long" {
                    // (every block of it holds a few)
                    let text = "x".repeat(20_000);
                    for i in 0..400 {
                        let r = c.call(&command(&format!("XADD long 1-{} f {text}", i + 1))).0;
                        assert!(r.starts_with('$'), "XADD long: {r}");
                    }
                } else if *key == "log" {
                    for i in 0..N {
                        c.send(&command(&format!("XADD log 1-{} f v{i}", i + 1)));
                        let r = c.reply().0;
                        assert!(r.starts_with('$'), "XADD log: {r}");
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
                    let r = c.call(&command(&format!("COPY {key} copy-of-{key}"))).0;
                    assert_eq!(r, ":1", "COPY {key}");
                }
                if case.contains("dump:") {
                    let d = c.call(&command(&format!("DUMP {key}"))).1.remove(0);
                    dumps.insert(format!("dump:{key}").into_bytes(), d);
                }
            }
            if shared && there == 0 {
                continue;
            }
            let indexes = if crowded { 30 } else { 1 };
            for i in 0..indexes {
                c.call(&command(&format!("FT.DROPINDEX i{i}")));
                if crowded || case.starts_with("FT.") {
                    assert_eq!(c.call(&command(&format!("FT.CREATE i{i} SCHEMA t TEXT"))).0, "+OK");
                    let r = c.call(&command(&format!("FT.SEARCH i{i} a"))).0;
                    assert!(r.starts_with('*'), "FT.SEARCH: {r}");
                }
            }
            if ON_ALL.iter().any(|x| case.starts_with(x)) {
                for part in 0..N / 1000 {
                    let keys = part * 1000..(part + 1) * 1000;
                    keys.clone().for_each(|k| c.send(&command(&format!("HSET k{k} t v"))));
                    keys.for_each(|_| assert_eq!(c.reply().0, ":1"));
                }
            }
            let mut args = command(case.trim_start_matches('~'));
            for a in &mut args {
                if a.starts_with("§".as_bytes()) {
                    *a = vec![0xff; a.len() / 2];
                }
                if let Some(d) = dumps.get(a) {
                    a.clone_from(d);
                }
                if args_of_a_script(a) {
                    *a = String::from_utf8_lossy(a).replace('\u{a0}', " ").into_bytes();
                }
            }
            eprintln!("CASE {case}{}", if shared { " (shared)" } else { "" });
            rdb_server::watch_unstoppable(MOST);
            let mut r = c.call(&args).0;
            if case.starts_with('~') {
                r = if r.starts_with('-') {
                    "refused".into()
                } else {
                    format!("-not refused: {r}")
                };
            }
            if case.starts_with("PERSIST") && r != ":1" {
                r = format!("-nothing was done: {r}");
            }
            // (what follows the reply)
            c.call(&command("PING"));
            rdb_server::watch_unstoppable(0);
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
    ("", "PUT /_synonyms/s {\"synonyms_set\":[«N*{\"id\":\"r#\",\"synonyms\":\"a#, b#\"}»]}"),
    ("PUT /_synonyms/s {\"synonyms_set\":[«N*{\"id\":\"r#\",\"synonyms\":\"a#, b#\"}»]}", "PUT /_synonyms/s/r1 {\"synonyms\":\"x, y\"}"),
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
    ("PUT /i {\"mappings\":{\"properties\":{\"k\":{\"type\":\"keyword\"}}}}", "PUT /_enrich/policy/p {\"match\":{\"indices\":\"i\",\"match_field\":\"k\",\"enrich_fields\":[«N*\"f#\"»]}}"),
    (
        "PUT /i {\"mappings\":{\"properties\":{\"k\":{\"type\":\"keyword\"}}}};POST /i/_bulk?refresh=true «N^{\"index\":{}}¶{\"k\":\"#\",\"v\":\"«50^x»\"}¶»;PUT /_enrich/policy/p {\"match\":{\"indices\":\"i\",\"match_field\":\"k\",\"enrich_fields\":[\"v\"]}}",
        "POST /_enrich/policy/p/_execute",
    ),
    (
        "PUT /i/_doc/1?refresh=true {\"k\":1,\"v\":\"«400000^x»\"};PUT /_enrich/policy/p {\"match\":{\"indices\":\"i\",\"match_field\":\"k\",\"enrich_fields\":[\"v\"]}};POST /_enrich/policy/p/_execute;PUT /_ingest/pipeline/p {\"processors\":[{\"enrich\":{\"policy_name\":\"p\",\"field\":\"k\",\"target_field\":\"u\"}}]}",
        "PUT /j/_doc/1?pipeline=p {\"k\":1}",
    ),
    ("", "PUT /_scripts/s {\"script\":{\"lang\":\"mustache\",\"source\":\"«60000^x»\"}}"),
    ("", "PUT /_ilm/policy/p {\"policy\":{\"_meta\":{«N*\"m#\":[1,{}]»},\"phases\":{}}}"),
    (
        "PUT /_snapshot/r {\"type\":\"fs\",\"settings\":{\"location\":\"REPO\"}}",
        "PUT /_slm/policy/p {\"name\":\"s\",\"schedule\":\"0 0 1 1 1 ? 2090\",\"repository\":\"r\",\"config\":{«N*\"m#\":[1,{}]»}}",
    ),
    ("", "PUT /_cluster/settings {\"persistent\":{\"logger\":{\"«10000^k»\":{«1000*\"a#\":1»}}}}"),
    ("", "PUT /_cluster/settings?flat_settings=true {\"persistent\":{\"logger\":{\"«10000^k»\":{«1000*\"a#\":1»}}}}"),
    ("", "PUT /_cluster/settings {\"persistent\":{\"logger\":{\"«10000^k»\":{«500*\"a#\":1»}}},\"transient\":{\"logger\":{\"«10000^k»\":{«500*\"a#\":1»}}}}"),
    ("", "PUT /_query_rules/r {\"rules\":[«99*{\"rule_id\":\"r#\",\"type\":\"pinned\",\"criteria\":[{\"type\":\"exact\",\"metadata\":\"m\",\"values\":[\"«10000^x»\"]}],\"actions\":{\"ids\":[\"1\"]}}»]}"),
    (
        "PUT /_query_rules/r {\"rules\":[«99*{\"rule_id\":\"r#\",\"type\":\"pinned\",\"criteria\":[{\"type\":\"exact\",\"metadata\":\"m\",\"values\":[\"«10000^x»\"]}],\"actions\":{\"ids\":[\"1\"]}}»]}",
        "PUT /_query_rules/r/_rule/r1 {\"type\":\"pinned\",\"criteria\":[{\"type\":\"always\"}],\"actions\":{\"ids\":[\"1\"]}}",
    ),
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
    ("PUT /i", "POST /i/_bulk «N^{\"delete\":{\"_id\":\"#\"}}¶»"),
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
    // (the keys of a snapshot in the place of those there are, beside the sinks of the cases before)
    (
        "POST /_kv/_command [\"ZADD\",\"z\",«N*#,\"m#\"»];POST /_kv/_command [\"HSET\",\"h\",«N*\"f#\",\"v#\"»];PUT /_snapshot/r {\"type\":\"fs\",\"settings\":{\"location\":\"REPO\"}};PUT /_snapshot/r/s?wait_for_completion=true",
        "POST /_snapshot/r/s/_restore?wait_for_completion=true {\"include_global_state\":true}",
    ),
    ("", "PUT /_security/user/u {\"password\":\"of-this-test\",\"roles\":[«2000*\"r#\"»]}"),
    ("", "PUT /_security/role/r {\"indices\":[{\"names\":[«N*\"n#\"»],\"privileges\":[\"read\"]}]}"),
    ("", "PUT /_security/privilege {\"app\":{«2000*\"p#\":{\"actions\":[\"a:b#\"]}»}}"),
    ("", "POST /_security/api_key {\"name\":\"k\",\"role_descriptors\":{\"r\":{\"indices\":[{\"names\":[«N*\"n#\"»],\"privileges\":[\"read\"]}]}}}"),
    ("PUT /i", "PUT /_transform/x {\"source\":{\"index\":\"i\"},\"dest\":{\"index\":\"j\"},\"_meta\":{«N*\"m#\":[1,{}]»},\"pivot\":{\"group_by\":{\"k\":{\"terms\":{\"field\":\"k\"}}},\"aggs\":{\"n\":{\"value_count\":{\"field\":\"k\"}}}}}"),
    ("", "PUT /_inference/text_embedding/e {\"service\":\"openai\",\"service_settings\":{\"api_key\":\"k\",\"model_id\":\"«10000^m»\",\"url\":\"SERVICE\",\"dimensions\":4}}"),
    ("PUT /_index_template/t {\"index_patterns\":[\"t*\"],\"data_stream\":{},\"template\":{\"aliases\":{«N*\"a#\":{}»}}}", "PUT /_data_stream/t1"),
    ("PUT /_index_template/t {\"index_patterns\":[\"t*\"],\"data_stream\":{}};PUT /_data_stream/t1;PUT /i {\"aliases\":{«N*\"a#\":{}»}}", "DELETE /_data_stream/t1"),
    ("PUT /_index_template/t {\"index_patterns\":[\"t*\"],\"data_stream\":{}};PUT /_data_stream/t1", "PUT /_data_stream/t1/_mappings {\"_meta\":{«N*\"m#\":[1,{}]»}}"),
    ("PUT /_index_template/t {\"index_patterns\":[\"t*\"],\"data_stream\":{}};PUT /_data_stream/t1;PUT /i {\"mappings\":{\"properties\":{\"@timestamp\":{\"type\":\"date\"}}}}", "POST /_data_stream/_modify {\"actions\":[«N*{\"add_backing_index\":{\"data_stream\":\"t1\",\"index\":\"i\"}}»]}"),
    ("PUT /_index_template/t {\"index_patterns\":[\"t*\"],\"data_stream\":{}};PUT /i {\"mappings\":{\"_meta\":{«N*\"m#\":1»},\"properties\":{\"@timestamp\":{\"type\":\"date\"}}},\"aliases\":{\"tw\":{\"is_write_index\":true}}}", "POST /_data_stream/_migrate/tw"),
    ("PUT /i {\"aliases\":{\"w\":{\"is_write_index\":true}}}", "POST /w/_rollover/i2 {\"aliases\":{«N*\"a#\":{}»},\"mappings\":{\"_meta\":{«N*\"m#\":[1,{}]»}}}"),
    ("PUT /i;POST /_aliases {\"actions\":[«N*{\"add\":{\"index\":\"i\",\"alias\":\"a#\"}}»]}", "POST /i/_close"),
    ("PUT /i;POST /_aliases {\"actions\":[«N*{\"add\":{\"index\":\"i\",\"alias\":\"a#\"}}»]};POST /i/_close", "POST /i/_open"),
    ("", "POST /_queue/q «4000000^x»"),
    (MOVED, "POST /_ilm/move/i {\"current_step\":{\"phase\":\"new\",\"action\":\"complete\",\"name\":\"complete\"},\"next_step\":{\"phase\":\"hot\"}}"),
    ("", "POST /_mcp [{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"run\",\"arguments\":{\"code\":\"return redis('SET','a','b')\"}}},{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"«4000000^m»\"}]"),
    (BLOCKED, "POST /i/_clone/j {\"aliases\":{«N*\"a#\":{}»}}"),
    (BLOCKED, "POST /i/_split/j {\"settings\":{\"index.number_of_shards\":2}}"),
    (SHARDS, "POST /i/_shrink/j"),
    (SERIES, "POST /i/_downsample/j {\"fixed_interval\":\"1h\"}"),
];

const SHARDS: &str =
    "PUT /i {\"settings\":{\"number_of_shards\":2}};DOCS;PUT /i/_settings {\"index.blocks.write\":true}";
const BLOCKED: &str = "DOCS;PUT /i/_settings {\"index.blocks.write\":true}";

/// Each document is a series of its own: as many come out as go in.
const SERIES: &str = "PUT /i {\"settings\":{\"index\":{\"mode\":\"time_series\",\"routing_path\":[\"h\"],\"time_series\":{\"start_time\":\"2026-01-01T00:00:00Z\",\"end_time\":\"2026-01-02T00:00:00Z\"}}},\"mappings\":{\"properties\":{\"@timestamp\":{\"type\":\"date\"},\"h\":{\"type\":\"keyword\",\"time_series_dimension\":true},\"c\":{\"type\":\"double\",\"time_series_metric\":\"gauge\"}}}};POST /i/_bulk?refresh=true «N^{\"create\":{}}¶{\"@timestamp\":\"2026-01-01T01:00:00Z\",\"h\":\"h#\",\"c\":#}¶»;PUT /i/_settings {\"index.blocks.write\":true}";

const MOVED: &str = "PUT /_ilm/policy/p {\"policy\":{\"_meta\":{«N*\"m#\":[1,{}]»},\"phases\":{\"hot\":{\"min_age\":\"1000d\",\"actions\":{\"set_priority\":{\"priority\":«1^1»}}}}}};PUT /i {\"settings\":{\"index.lifecycle.name\":\"p\"}}";

/// First words of the paths that no [`REQUESTS`] are of, and words behind the name of an index: why there is none.
const NO_REQUEST: &[(&str, &str)] = &[
    (
        "_internal",
        "another node asks, for the request of a client that is here",
    ),
    (
        "_async_search",
        "it only reads; what it keeps is its answer, which is moved",
    ),
    ("_lifecycle", "it only reads"),
    ("_monitoring", "nothing is done"),
    ("_disk_usage _field_usage_stats _info _shard_stores", "they only read"),
    ("_query", "it only reads, and a view has at most 10,000 characters"),
    ("_create", "as `_doc`"),
    ("_eql", "it only reads; what it keeps is its answer"),
    (
        "_all _analyze _cache _cat _count _dashboard _field_caps _flush _health _health_report _license _mget _msearch \
         _mtermvectors _mvt _nodes _prometheus _rank_eval _recovery _remote _render _resolve _ryntar _script_context \
         _script_language _search _search_shards _segments _sql _ssl _stats _streams _tasks _validate _xpack",
        "they read, or change nothing that grows with the request",
    ),
    ("_open", "REQUESTS has it with an index before it"),
    (
        "_mapping _settings _alias _template",
        "as those of an index, or of an index template",
    ),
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

/// A kind of request that writes has a line in [`REQUESTS`], or a reason in [`NO_REQUEST`]: each first word of a path
/// that the API serves, and each that stands behind an index.
#[test]
fn every_kind_of_request_that_writes_is_there() {
    let of = |file: &str| {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src").join(file);
        std::fs::read_to_string(path).expect("a source")
    };
    let words = |text: &str| -> BTreeSet<String> {
        let quoted = text.split('"').skip(1).step_by(2);
        quoted.filter(|w| w.starts_with('_')).map(String::from).collect()
    };
    let routes = of("routes.rs");
    let roots = routes.split("API_ROOTS: &[&str] = &[").nth(1).expect("the list");
    let mut kinds = words(roots.split("];").next().unwrap_or(""));
    assert!(kinds.len() > 40, "{kinds:?}");
    for file in ["api.rs", "cluster.rs", "ixopts.rs"] {
        for l in of(file).lines().map(str::trim) {
            let Some((methods, path)) = l.strip_prefix("(\"").and_then(|l| l.split_once(", [")) else {
                continue;
            };
            let index = ["idx, ", "target, ", "_, "].iter().find_map(|i| path.strip_prefix(i));
            if methods.contains("GET") || index.is_none() {
                continue;
            }
            kinds.extend(words(index.and_then(|p| p.split(']').next()).unwrap_or("")));
        }
    }
    assert!(
        kinds.contains("_update_by_query") && kinds.contains("_rollover"),
        "{kinds:?}"
    );
    let asked: BTreeSet<&str> = REQUESTS
        .iter()
        .flat_map(|(_, r)| r.split(' ').nth(1).unwrap_or("").split(['/', '?']))
        .collect();
    let without: BTreeSet<&str> = NO_REQUEST.iter().flat_map(|(w, _)| w.split_whitespace()).collect();
    let missing: Vec<&String> = kinds
        .iter()
        .filter(|k| !asked.contains(k.as_str()) && !without.contains(k.as_str()))
        .collect();
    assert!(
        missing.is_empty(),
        "no request in REQUESTS, and no reason in NO_REQUEST: {missing:?}"
    );
}

/// The attacks of `memory.rs` go to each first word of a path, but for these: nothing that is sent to them, or that they
/// answer, gets longer than a path or the list of what there is.
const NOT_ATTACKED: &str =
    "_cache _close _dashboard _flush _health_report _info _internal _license _monitoring _nodes _open _prometheus _recovery _remote \
                            _resolve _ryntar _script_context _script_language _search_shards _segments _shard_stores _ssl _streams _tasks _xpack";

#[test]
fn every_part_of_the_api_is_attacked() {
    let of = |file: &str| {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(file);
        std::fs::read_to_string(path).expect("a source")
    };
    let (routes, attacks) = (of("src/routes.rs"), of("tests/memory.rs"));
    let roots = routes.split("API_ROOTS: &[&str] = &[").nth(1).expect("the list");
    let roots = roots.split("];").next().unwrap_or("").split('"').skip(1).step_by(2);
    // (a whole word: `_search` is not in `_search_shards`)
    let attacked: BTreeSet<&str> = attacks.split(|c: char| !c.is_alphanumeric() && c != '_').collect();
    let out: BTreeSet<&str> = NOT_ATTACKED.split_whitespace().collect();
    let missing: Vec<&str> = roots
        .filter(|r| r.starts_with('_') && !attacked.contains(r) && !out.contains(r))
        .collect();
    assert!(missing.is_empty(), "no attack in memory.rs: {missing:?}");
}

/// What an answer with a good status says of a part that was not done.
fn undone(request: &str, said: &str) -> bool {
    // (lines that are broken on purpose, and a method that there is not)
    let errors = said.contains("\"errors\":true") != request.contains("{\"a\"¶");
    errors || said.contains("\"failures\":[{") || said.contains("\"isError\":true")
}

/// The status of the answer and its beginning.
fn ask(at: SocketAddr, request: &str) -> (u16, String) {
    let mut words = request.splitn(3, ' ');
    let (method, path) = (words.next().expect("a method"), words.next().expect("a path"));
    let body = fill(words.next().unwrap_or(""));
    let mut c = TcpStream::connect(at).expect("connect");
    // (a cluster makes a hundred indices of one bulk one after the other, each on its disk)
    c.set_read_timeout(Some(Duration::from_secs(900))).unwrap();
    let kind = if path.contains("_bulk") {
        "application/x-ndjson"
    } else {
        "application/json"
    };
    // (`basic:of this test only`)
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic YmFzaWM6b2YgdGhpcyB0ZXN0IG9ubHk=\r\nConnection: close\r\nContent-Type: {kind}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    c.write_all(head.as_bytes()).expect("send");
    c.write_all(body.as_bytes()).expect("send");
    let mut answer = Vec::new();
    c.read_to_end(&mut answer).expect("an answer");
    let text = String::from_utf8_lossy(&answer[..answer.len().min(200_000)]).into_owned();
    let status = text.split(' ').nth(1).and_then(|s| s.parse().ok()).expect("a status");
    (status, text.split_once("\r\n\r\n").map_or("", |t| t.1).to_string())
}

/// The address of a service that has the same vector of four numbers for every text.
fn service() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let url = format!("http://{}", l.local_addr().expect("a port"));
    rdb_common::thread::spawn(move || {
        for mut c in l.incoming().flatten() {
            // (the head of a request and its body, which ends with a brace)
            let (mut b, mut buf) = (Vec::new(), [0; 4096]);
            while !(b.ends_with(b"}") && b.windows(4).any(|w| w == b"\r\n\r\n")) {
                match c.read(&mut buf) {
                    Ok(n) if n > 0 => b.extend_from_slice(&buf[..n]),
                    _ => break,
                }
            }
            let one = r#"{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.5,0.5,0.5,0.5]}],"model":"m","usage":{"prompt_tokens":1,"total_tokens":1}}"#;
            let _ = write!(
                c,
                "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{one}",
                one.len()
            );
        }
    });
    url
}

fn run_requests(cluster: bool) {
    let dir = std::env::temp_dir().join(format!("ryntar-accounted-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    rdb_server::pretend(64 << 30);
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
        path_repo: vec![dir.display().to_string()],
        cluster_secret: cluster.then(|| "a secret of this test only".into()),
        cluster: cluster.then_some(alone),
        // (in a cluster nobody is there to take its shards; one server waits only for what still works)
        drain_timeout: Duration::from_secs(if cluster { 1 } else { 60 }),
        kv: Some(KvConfig {
            addr: "127.0.0.1:0".into(),
            maxmemory: Some(2 << 30),
            ..KvConfig::default()
        }),
        mcp: Some(rdb_server::McpConfig::default()),
        inference_hosts: vec!["127.0.0.1:*".into()],
        // (the API of users and keys is there only with some)
        credentials: vec![rdb_server::Credential::new(
            "basic",
            "of this test only",
            rdb_server::Role::Admin,
        )],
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
    let service = service();
    for (before, request) in REQUESTS {
        ask(at, "DELETE /_data_stream/*");
        let (status, said) = ask(at, "DELETE /*");
        assert!(status < 300, "{status} {said}");
        ask(at, "DELETE /_index_template/t");
        ask(at, "DELETE /_ingest/pipeline/p");
        ask(at, "DELETE /_enrich/policy/p");
        for r in before.split(';').filter(|r| !r.is_empty()) {
            let r = r.replace("REPO", &dir.join("repo").display().to_string());
            let docs = r == "DOCS";
            let (status, said) = ask(at, if docs { DOCS } else { &r });
            assert!(status < 300 && !undone(&r, &said), "{r:.100}: {status} {said:.1000}");
            if docs {
                let said = ask(at, "GET /i/_count").1;
                assert!(said.contains(&format!("\"count\":{N},")), "{said}");
            }
        }
        eprintln!("CASE {request}");
        rdb_server::watch_unstoppable(MOST);
        let (status, said) = ask(at, &request.replace("SERVICE", &service));
        rdb_server::watch_unstoppable(0);
        eprintln!(
            "SAID {}{}",
            if status < 300 && !undone(request, &said) {
                ""
            } else {
                "-"
            },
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
    let last = text.rsplit("CASE ").next().unwrap_or("");
    let end = format!("{:.3000}\n{end}", last);
    assert!(out.status.success(), "{kind}: {}\n{end}", out.status);
    let mark = if kind == "programs" { "more after" } else { "CASE none" };
    assert!(text.contains(mark), "{kind}: the process has not run its cases\n{end}");
    let mut wrong = String::new();
    for part in text.split("CASE ").skip(1) {
        let name = part.lines().next().unwrap_or("");
        // (one that is refused changes nothing, and shows nothing)
        let said = part.lines().find_map(|l| l.strip_prefix("SAID "));
        if let Some(e) = said.filter(|s| s.starts_with('-')) {
            wrong.push_str(&format!("{kind}: {name:.80}: {e}\n"));
        }
        for at in part.match_indices(UNSTOPPABLE).map(|m| m.0) {
            let part = &part[at..];
            let part = part[1..].find(UNSTOPPABLE).map_or(part, |end| &part[..=end]);
            // (what waits to be written into the journal has a limit of its own, for all commands together)
            if part.contains("<rdb_kv::aof::Aof>::append") {
                continue;
            }
            // (threads that work for all requests, a little at a time: where the machine is slow they do it meanwhile)
            let head = part.lines().next().unwrap_or("");
            if head.contains("`catalog-saver`") || head.contains("`refresher") {
                continue;
            }
            let ours = |l: &&str| l.contains("rdb_kv::") || l.contains("rdb_server::");
            let own = |l: &&str| {
                !["memgov", "Allocator", "alloc::", "core::"]
                    .iter()
                    .any(|x| l.contains(x))
            };
            let from = part.lines().filter(ours).filter(own).map(str::trim);
            let from: Vec<&str> = from.take(12).collect();
            let first = part.lines().next().unwrap_or("");
            wrong.push_str(&format!("{kind}: {name:.80}: {first}\n    {}\n", from.join("\n    ")));
        }
    }
    wrong
}

/// Runs `f` in a thread that is named as the client of the tests: what it makes to send is not taken by the server.
fn as_client(f: impl FnOnce() + Send + 'static) {
    let client = rdb_common::thread::Builder::new().name("no_request-client".into());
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

/// The memory of a program of `_mcp` is counted, and all of it comes back.
#[test]
fn programs_give_back_their_memory() {
    if std::env::var(CHILD).is_err() {
        eprintln!("{}", child("programs_give_back_their_memory", "programs"));
        return;
    }
    as_client(|| {
        // (what is in use is told by the allocator: the process also has what it keeps for the next ones)
        rdb_server::pretend(4 << 30);
        let dir = std::env::temp_dir().join(format!("ryntar-programs-{}", std::process::id()));
        let server = Server::builder(Config {
            http_addr: "127.0.0.1:0".into(),
            data_dir: dir.clone(),
            mcp: Some(rdb_server::McpConfig::default()),
            ..Config::default()
        })
        .start()
        .expect("start");
        let at = server.addr();
        let run = |code: &str| {
            let call = r#"POST /_mcp {"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"run","arguments":{"code":"CODE"}}}"#;
            let (status, said) = ask(at, &call.replace("CODE", code));
            assert_eq!(status, 200, "{code}: {said}");
            said
        };
        let used = || -> f64 {
            let all = ask(at, "GET /_prometheus/metrics").1;
            let line = all.lines().find(|l| l.starts_with("ryntar_memory_process_bytes"));
            let n = line.and_then(|l| l.rsplit(' ').next()?.parse().ok());
            n.expect("the memory")
        };
        let said = run("return 1");
        assert!(
            said.contains("\"text\":\"1\"") && said.contains("\"isError\":false"),
            "{said}"
        );
        let before = used();
        // (while a program has it, it is there in the numbers)
        let over = std::sync::atomic::AtomicBool::new(false);
        let most = rdb_common::thread::scope(|s| {
            let look = s.spawn(|| {
                let mut most = 0.0;
                while !over.load(std::sync::atomic::Ordering::Relaxed) {
                    most = used().max(most);
                    std::thread::sleep(Duration::from_millis(20));
                }
                most
            });
            let said = run(
                "const a = []; for (let i = 0; i < 20; i++) a.push('x'.repeat(1000000 + i)); \
                 const end = Date.now() + 1000; while (Date.now() < end); return a.length",
            );
            over.store(true, std::sync::atomic::Ordering::Relaxed);
            assert!(said.contains("\"text\":\"20\""), "{said}");
            look.join().expect("the numbers")
        });
        assert!(
            most - before > (16 << 20) as f64,
            "20 MB of a program were {} bytes more",
            most - before
        );
        // (each with the beginning of its answer)
        for (code, want) in [
            ("let a = []; for (let i = 0; i < 300; i++) a.push('x'.repeat(100000) + i); return a.length", r#"300""#),
            ("let a = []; for (;;) a.push([1, 2, 3]);", r#"the program threw"#),
            ("return 'x'.repeat(3000000)", r#"\"xxx"#),
            ("for (let i = 0; i < 20; i++) { try { es('GET', '/' + 'a'.repeat(1000000)) } catch (e) {} } throw 'x'.repeat(3000000)", r#"xxx"#),
            ("return es('GET', '/?' + '&a'.repeat(14000000))", r#"the path is 28000002 characters, more than 16384"#),
            (r#"return 'я'.repeat(14000000).length"#, r#"14000000""#),
            (r#"return es('GET', '/' + 'я'.repeat(14000000))"#, r#"the path is 14000001 characters, more than 16384"#),
            (r#"return es('PUT', '/few/_doc/3', '{\"a\":\"' + 'x'.repeat(14000000) + '\"}')"#, r#"{\"_index\":\"few\",\"_id\":\"3\""#),
            (r#"return es('PUT', '/few/_doc/4', 'x'.repeat(14000000))"#, r#"400: [1:1] failed to parse"#),
            (r#"return es('PUT', '/few/_doc/3', '{\"a\":\"' + 'я'.repeat(14000000) + '\"}')"#, r#"{\"_index\":\"few\",\"_id\":\"3\""#),
            ("const e = new Error('x'.repeat(14000000)); e.stack = 'я'.repeat(14000000); throw e", r#"xxx"#),
            ("console.log('x'.repeat(14000000)); return 1", r#"1\n--- log\nxxx"#),
            ("JSON.stringify = () => 'x'.repeat(14000000); return 1", r#"1""#),
        ] {
            for _ in 0..8 {
                let said = run(code);
                let text = said.split_once("\"text\":\"").map_or("", |t| t.1);
                assert!(text.starts_with(want), "{code}: {said:.300}");
            }
            // (documents wait for their segment, and one that is being built goes when it is done)
            ask(at, "DELETE /few");
            let until = std::time::Instant::now() + std::time::Duration::from_secs(30);
            let mut more = used() - before;
            while more >= (40 << 20) as f64 && std::time::Instant::now() < until {
                std::thread::sleep(std::time::Duration::from_millis(200));
                more = used() - before;
            }
            eprintln!("{more} bytes more after {code}");
            assert!(more < (40 << 20) as f64, "{more} bytes more after {code}");
        }
        drop(server);
        let _ = std::fs::remove_dir_all(&dir);
        std::process::exit(0);
    });
}
