//! Numbered databases (`SELECT`, `MOVE`, `SWAPDB`, `COPY ... DB`). Database 0 holds its keys as they are; a key
//! of database n (1..16) is held as `MAGIC n key`. So one store, its journal, snapshots and replicas serve every
//! database. (A key of database 0 that begins with `MAGIC` and a byte 1..15 is seen as one of that database.)
use crate::cmd::Spec;
use crate::resp::Reply;
use crate::types::Bytes;
use std::sync::atomic::{AtomicBool, Ordering};

/// `databases`.
pub const COUNT: u32 = 16;
pub const MAGIC: [u8; 2] = [0xff, 0xfe];

/// Whether a key of a database other than 0 was ever written or read here: until then every key is of 0 and
/// the whole-keyspace commands take their quick paths.
static USED: AtomicBool = AtomicBool::new(false);

pub fn used() -> bool {
    USED.load(Ordering::Relaxed)
}

pub fn mark_used() {
    USED.store(true, Ordering::Relaxed);
}

/// The stored name of `key` in database `db`.
pub fn key(db: u32, key: &[u8]) -> Bytes {
    if db == 0 {
        return key.to_vec();
    }
    let mut k = Vec::with_capacity(key.len() + 3);
    k.extend_from_slice(&MAGIC);
    k.push(db as u8);
    k.extend_from_slice(key);
    k
}

/// The database of a stored key and the name a client sees.
pub fn split(k: &[u8]) -> (u32, &[u8]) {
    if k.len() >= 3 && k[..2] == MAGIC && (1..COUNT).contains(&(k[2] as u32)) {
        (k[2] as u32, &k[3..])
    } else {
        (0, k)
    }
}

pub fn of(k: &[u8]) -> u32 {
    split(k).0
}

/// The name a client sees.
pub fn user(k: &[u8]) -> &[u8] {
    split(k).1
}

/// A database index of `SELECT`, `MOVE`, `SWAPDB`, `COPY ... DB`.
pub fn index(b: &[u8]) -> Result<u32, Reply> {
    match crate::num::parse_i64(b) {
        Some(n) if (0..COUNT as i64).contains(&n) => Ok(n as u32),
        Some(_) => Err(Reply::err("ERR DB index is out of range")),
        None => Err(crate::cmd::not_int()),
    }
}

/// `argv` with the keys of `spec` in database `db`.
pub fn map(db: u32, spec: &Spec, mut argv: Vec<Bytes>) -> Vec<Bytes> {
    if db == 0 {
        return argv;
    }
    mark_used();
    for i in spec.keys(&argv) {
        argv[i] = key(db, &argv[i]);
    }
    // (the STORE key of GEORADIUS is not among the keys of its spec)
    if spec.name.starts_with("georadius") && !spec.name.ends_with("_ro") {
        let mut i = if spec.name == "georadius" { 6 } else { 5 };
        while i + 1 < argv.len() {
            let o = argv[i].to_ascii_lowercase();
            if o == b"store" || o == b"storedist" {
                argv[i + 1] = key(db, &argv[i + 1]);
                i += 1;
            }
            i += 1;
        }
    }
    argv
}

/// A reply with the stored names of keys turned back into the names a client sees: the replies that hold
/// key names (blocked pops, `LMPOP`/`ZMPOP`, `XREAD`).
pub fn unmap(name: &str, r: Reply) -> Reply {
    if !used() {
        return r;
    }
    let strip = |x: Reply| match x {
        Reply::Bulk(k) => Reply::Bulk(user(&k).to_vec()),
        o => o,
    };
    match (name, r) {
        (
            "blpop" | "brpop" | "bzpopmin" | "bzpopmax" | "lmpop" | "blmpop" | "zmpop" | "bzmpop",
            Reply::Array(mut v),
        ) if !v.is_empty() => {
            let k = std::mem::replace(&mut v[0], Reply::Nil);
            v[0] = strip(k);
            Reply::Array(v)
        }
        ("xread" | "xreadgroup", Reply::Array(v)) => Reply::Array(
            v.into_iter()
                .map(|s| match s {
                    Reply::Array(mut p) if !p.is_empty() => {
                        let k = std::mem::replace(&mut p[0], Reply::Nil);
                        p[0] = strip(k);
                        Reply::Array(p)
                    }
                    o => o,
                })
                .collect(),
        ),
        ("xread" | "xreadgroup", Reply::Map(v)) => Reply::Map(v.into_iter().map(|(k, x)| (strip(k), x)).collect()),
        (_, r) => r,
    }
}

/// Keys and keys with an expiry of every database that has keys (`INFO keyspace`).
pub fn counts(kv: &crate::Kv) -> Vec<(u32, usize, usize)> {
    if !used() {
        let n = kv.db.len();
        return if n > 0 { vec![(0, n, kv.db.volatile())] } else { vec![] };
    }
    let mut c = [(0usize, 0usize); COUNT as usize];
    let mut lk = kv.db.lock_all();
    for g in lk.shards() {
        for e in g.all() {
            let d = &mut c[of(&e.key) as usize];
            d.0 += 1;
            if e.exp != 0 {
                d.1 += 1;
            }
        }
    }
    (0..COUNT)
        .filter(|&i| c[i as usize].0 > 0)
        .map(|i| (i, c[i as usize].0, c[i as usize].1))
        .collect()
}

/// Whether the stored key `k` is of database `db`.
pub fn is_of(db: u32, k: &[u8]) -> bool {
    !used() || of(k) == db
}
