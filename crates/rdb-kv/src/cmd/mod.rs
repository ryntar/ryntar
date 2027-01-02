//! The command table: arity, flags and key positions as Redis declares them, and the function of each command.
use crate::ctx::Ctx;
use crate::num::{parse_f64, parse_i64};
use crate::resp::Reply;
use crate::types::Bytes;
use std::collections::HashMap;
use std::sync::OnceLock;

pub mod bits;
pub mod dump;
pub mod geo;
pub mod global;
pub mod hash;
pub mod hll;
pub mod json;
pub mod keys;
pub mod list;
pub mod search;
pub mod set;
pub mod sort;
pub mod stream;
pub mod string;
pub mod zmulti;
pub mod zset;

pub type Handler = fn(&mut Ctx, &[Bytes]) -> Reply;

pub const WRITE: u32 = 1;
/// Refused when memory is over `maxmemory` and nothing can be evicted.
pub const DENYOOM: u32 = 2;
pub const READONLY: u32 = 4;
pub const BLOCKING: u32 = 8;
/// Keys follow a `STREAMS` word, half of what is after it.
pub const STREAMS_KEYS: u32 = 16;
/// Works on the whole keyspace: every shard is locked.
pub const ALL: u32 = 32;
/// Written by the journal and snapshots only; clients cannot call it.
pub const INTERNAL: u32 = 64;
/// The keys are counted by the argument at `first` (numkeys) and follow it; `last` > 0: one more key there
/// (the destination of the STORE forms).
pub const NUMKEYS: u32 = 128;
/// A write that reads keys as `GET` does, too: they count as found or missing ones (`keyspace_hits`).
pub const READS: u32 = 256;

/// Calls, microseconds and failed calls of a command (`INFO commandstats`), counted without a shared lock.
#[derive(Default)]
pub struct Counts {
    pub calls: std::sync::atomic::AtomicU64,
    pub usec: std::sync::atomic::AtomicU64,
    pub failed: std::sync::atomic::AtomicU64,
    /// Refused before it ran.
    pub rejected: std::sync::atomic::AtomicU64,
}

impl Counts {
    /// Notes that the command ran, for this long.
    pub fn ran(&self, r: &Reply, took: std::time::Duration) {
        use std::sync::atomic::Ordering::Relaxed;
        self.calls.fetch_add(1, Relaxed);
        self.usec.fetch_add(took.as_micros() as u64, Relaxed);
        if r.is_err() {
            self.failed.fetch_add(1, Relaxed);
        }
    }

    pub fn reset(&self) {
        for c in [&self.calls, &self.usec, &self.failed, &self.rejected] {
            c.store(0, std::sync::atomic::Ordering::Relaxed);
        }
    }

    pub const fn new() -> Counts {
        use std::sync::atomic::AtomicU64;
        Counts {
            calls: AtomicU64::new(0),
            usec: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
        }
    }
}

pub struct Spec {
    pub counts: Counts,
    pub name: &'static str,
    /// Arguments with the name: exact when positive, at least `-arity` when negative.
    pub arity: i32,
    pub flags: u32,
    pub first: i32,
    pub last: i32,
    pub step: i32,
    pub f: Handler,
}

impl Spec {
    pub fn write(&self) -> bool {
        self.flags & WRITE != 0
    }
    /// Whether it needs every shard with these arguments: what may name any key does so only when it is asked to.
    pub fn whole(&self, argv: &[Bytes]) -> bool {
        let any = |from: usize, words: &[&str]| {
            let rest = argv.get(from..).unwrap_or_default();
            rest.iter().any(|a| words.iter().any(|w| eq(a, w)))
        };
        self.flags & ALL != 0
            && match self.name {
                "copy" => any(3, &["db"]),
                "sort" | "sort_ro" => any(2, &["by", "get"]),
                _ => true,
            }
    }
    /// The positions of the keys in `argv`. (No list of them: a command may have as many as fit into it, and this is
    /// asked for before it runs, where it cannot be refused the memory.)
    pub fn keys(&self, argv: &[Bytes]) -> impl Iterator<Item = usize> + use<> {
        let n = argv.len();
        let (mut head, mut rest, mut step, mut stores) = (None, 0..0, 1, Vec::new());
        if self.flags & NUMKEYS != 0 {
            let at = self.first as usize;
            let many = argv.get(at).and_then(|b| crate::num::parse_i64(b)).unwrap_or(0).max(0) as usize;
            head = (self.last > 0).then_some(self.last as usize);
            rest = at + 1..n.min((at + 1).saturating_add(many));
        } else if self.flags & STREAMS_KEYS != 0 {
            if let Some(p) = streams_at(argv) {
                rest = p + 1..p + 1 + (n - p - 1) / 2;
            }
        } else if self.first != 0 {
            let end = if self.last < 0 {
                (n + 1).saturating_sub(self.last.unsigned_abs() as usize)
            } else {
                n.min(self.last as usize + 1)
            };
            rest = self.first as usize..end;
            step = self.step.max(1) as usize;
            // (the key a command may be told to store its result under. The options are walked as `sort` and `geo` read
            // them: the value of one may be any word)
            let (mut i, sort) = match self.name {
                "sort" => (2, true),
                "georadius" => (6, false),
                "georadiusbymember" => (5, false),
                _ => (n, false),
            };
            while i < n {
                let (o, more) = (&argv[i], n - i - 1);
                let store = more > 0 && (eq(o, "store") || !sort && eq(o, "storedist"));
                if store {
                    stores.push(i + 1);
                }
                i += match sort {
                    _ if store => 2,
                    true if more > 1 && eq(o, "limit") => 3,
                    true if more > 0 && (eq(o, "by") || eq(o, "get")) => 2,
                    false if more > 0 && eq(o, "count") => 2,
                    _ => 1,
                };
            }
        }
        head.into_iter().chain(rest.step_by(step)).chain(stores)
    }
}

macro_rules! spec {
    ($n:expr, $a:expr, $f:expr, $first:expr, $last:expr, $step:expr, $h:path) => {
        Spec {
            counts: Counts::default(),
            name: $n,
            arity: $a,
            flags: $f,
            first: $first,
            last: $last,
            step: $step,
            f: $h,
        }
    };
}

/// The largest reply of a command that repeats what it reads as often as it is asked to.
static MAX_REPLY: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(512 << 20);

thread_local! {
    /// The caller of the command wants less than the largest reply ([`crate::Kv::call_part`]).
    static WANTED: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
}

pub(crate) fn max_reply() -> usize {
    MAX_REPLY.load(std::sync::atomic::Ordering::Relaxed).min(WANTED.get())
}

/// Runs `f`, whose replies take about `bytes` at most: what gives as much as fits gives less.
pub(crate) fn smaller<T>(bytes: usize, f: impl FnOnce() -> T) -> T {
    struct Back(usize);
    impl Drop for Back {
        fn drop(&mut self) {
            WANTED.set(self.0);
        }
    }
    let _back = Back(WANTED.replace(bytes));
    f()
}

/// The most memory the documents of one search index may take as they are built for a query.
static MAX_INDEX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(usize::MAX);

pub(crate) fn max_index() -> usize {
    MAX_INDEX.load(std::sync::atomic::Ordering::Relaxed)
}

/// For a server with `memory` bytes in all: replies take a quarter of them, at most 512 MB, and a search index half.
pub fn limit_replies(memory: usize) {
    MAX_INDEX.store((memory / 2).max(64 << 20), std::sync::atomic::Ordering::Relaxed);
    MAX_REPLY.store(
        (memory / 4).clamp(16 << 20, 512 << 20),
        std::sync::atomic::Ordering::Relaxed,
    );
}

pub(crate) fn too_large() -> Reply {
    Reply::err(format!("ERR the reply would be larger than {}MB", max_reply() >> 20))
}

/// What the reply being made, or the copies a write makes of its values, may still take.
pub(crate) struct Room {
    left: usize,
    /// what was kept since the memory was looked at
    kept: usize,
}

impl Room {
    pub(crate) fn new() -> Room {
        Room {
            left: max_reply(),
            kept: 0,
        }
    }

    /// For a write: the journal is read back whatever the limit is by then.
    pub(crate) fn of_write(c: &Ctx) -> Room {
        Room {
            left: if c.loading || c.fed { usize::MAX } else { max_reply() },
            kept: 0,
        }
    }

    pub(crate) fn take(&mut self, bytes: usize) -> Result<(), Reply> {
        self.left = self.left.checked_sub(bytes).ok_or_else(too_large)?;
        Ok(())
    }

    /// Nothing more fits.
    pub(crate) fn spend(&mut self) {
        self.left = 0;
    }

    /// Room for `n` strings with `bytes` in all: asked for before the first of them is copied.
    pub(crate) fn many(&mut self, n: usize, bytes: usize) -> Result<(), Reply> {
        let each = std::mem::size_of::<Reply>() + 16;
        self.take(n.saturating_mul(each).saturating_add(bytes))
    }

    /// A copy of `b`, if it fits.
    pub(crate) fn copy(&mut self, b: &[u8]) -> Result<Reply, Reply> {
        self.many(1, b.len())?;
        Ok(Reply::Bulk(b.to_vec()))
    }

    /// A copy of `b`, if it fits.
    pub(crate) fn bulk(&mut self, b: Option<&Bytes>) -> Result<Reply, Reply> {
        self.take(std::mem::size_of::<Reply>() + 16 + b.map_or(0, |b| b.len()))?;
        Ok(b.map_or(Reply::Nil, |b| Reply::Bulk(b.clone())))
    }

    /// `r`, if it fits.
    pub(crate) fn fit(&mut self, r: Reply) -> Result<Reply, Reply> {
        self.take(r.mem())?;
        Ok(r)
    }

    /// [`Room::fit`] of the reply of a command that others follow before any of them is sent. Each may be too little to
    /// be refused, so those before it are held against the memory there is. An error takes its place.
    pub(crate) fn keep(&mut self, r: Reply) -> Reply {
        /// (as much as one command has without a look)
        const LOOK: usize = 128 << 10;
        let bytes = r.mem();
        self.fit(r)
            .and_then(|r| {
                if self.kept + bytes >= LOOK {
                    crate::refuse::run(|| crate::refuse::room(self.kept + bytes))?;
                    self.kept = 0;
                } else {
                    self.kept += bytes;
                }
                Ok(r)
            })
            .unwrap_or_else(|e| e)
    }
}

/// The items as an array, or the error of the first that did not fit.
pub(crate) fn array(items: impl Iterator<Item = Result<Reply, Reply>>) -> Reply {
    items.collect::<Result<Vec<_>, _>>().map_or_else(|e| e, Reply::Array)
}

/// `n` picks of `f`, each with its size.
pub(crate) fn picks<T>(n: u64, mut f: impl FnMut() -> Option<(T, usize)>) -> Result<Vec<T>, Reply> {
    let (mut v, mut size) = (Vec::new(), 0);
    for _ in 0..n {
        let Some((x, len)) = f() else { break };
        size += len + 32;
        if size > max_reply() {
            return Err(too_large());
        }
        v.push(x);
    }
    Ok(v)
}

const W: u32 = WRITE;
const WD: u32 = WRITE | DENYOOM;
const R: u32 = READONLY;
const WS: u32 = WRITE | READS;
const WDS: u32 = WRITE | DENYOOM | READS;

fn table() -> Vec<Spec> {
    use self::{
        bits as b, geo as ge, global as g, hash as h, hll as hl, json as j, keys as k, list as l, search as ft,
        set as s, sort as so, stream as x, string as st, zmulti as zm, zset as z,
    };
    vec![
        // strings
        spec!("get", 2, R, 1, 1, 1, st::get),
        spec!("set", -3, WD, 1, 1, 1, st::set),
        spec!("setnx", 3, WD, 1, 1, 1, st::setnx),
        spec!("setex", 4, WD, 1, 1, 1, st::setex),
        spec!("psetex", 4, WD, 1, 1, 1, st::psetex),
        spec!("getset", 3, WDS, 1, 1, 1, st::getset),
        spec!("getdel", 2, WS, 1, 1, 1, st::getdel),
        spec!("getex", -2, WS, 1, 1, 1, st::getex),
        spec!("mget", -2, R, 1, -1, 1, st::mget),
        spec!("mset", -3, WD, 1, -1, 2, st::mset),
        spec!("msetnx", -3, WD, 1, -1, 2, st::msetnx),
        spec!("append", 3, WD, 1, 1, 1, st::append),
        spec!("strlen", 2, R, 1, 1, 1, st::strlen),
        spec!("incr", 2, WD, 1, 1, 1, st::incr),
        spec!("decr", 2, WD, 1, 1, 1, st::decr),
        spec!("incrby", 3, WD, 1, 1, 1, st::incrby),
        spec!("decrby", 3, WD, 1, 1, 1, st::decrby),
        spec!("incrbyfloat", 3, WD, 1, 1, 1, st::incrbyfloat),
        spec!("getrange", 4, R, 1, 1, 1, st::getrange),
        spec!("substr", 4, R, 1, 1, 1, st::getrange),
        spec!("lcs", -3, R, 1, 2, 1, zm::lcs),
        spec!("setrange", 4, WD, 1, 1, 1, st::setrange),
        // keys
        spec!("del", -2, W, 1, -1, 1, k::del),
        spec!("unlink", -2, W, 1, -1, 1, k::del),
        spec!("exists", -2, R, 1, -1, 1, k::exists),
        spec!("touch", -2, R, 1, -1, 1, k::touch),
        spec!("type", 2, R, 1, 1, 1, k::type_),
        spec!("object", -2, R, 2, 2, 1, k::object),
        spec!("expire", -3, W, 1, 1, 1, k::expire),
        spec!("pexpire", -3, W, 1, 1, 1, k::pexpire),
        spec!("expireat", -3, W, 1, 1, 1, k::expireat),
        spec!("pexpireat", -3, W, 1, 1, 1, k::pexpireat),
        spec!("ttl", 2, R, 1, 1, 1, k::ttl),
        spec!("pttl", 2, R, 1, 1, 1, k::pttl),
        spec!("expiretime", 2, R, 1, 1, 1, k::expiretime),
        spec!("pexpiretime", 2, R, 1, 1, 1, k::pexpiretime),
        spec!("persist", 2, W, 1, 1, 1, k::persist),
        spec!("rename", 3, W, 1, 2, 1, k::rename),
        spec!("renamenx", 3, W, 1, 2, 1, k::renamenx),
        // (COPY ... DB and MOVE reach a key of another database: every shard is held, see `Spec::whole`)
        spec!("copy", -3, WD | ALL, 1, 2, 1, k::copy),
        spec!("move", 3, W | ALL, 1, 1, 1, k::move_),
        spec!("dump", 2, R, 1, 1, 1, dump::dump),
        spec!("restore", -4, WD, 1, 1, 1, dump::restore),
        spec!("swapdb", 3, W | ALL, 0, 0, 1, k::swapdb),
        // hashes
        spec!("hset", -4, WD, 1, 1, 1, h::hset),
        spec!("hmset", -4, WD, 1, 1, 1, h::hmset),
        spec!("hsetnx", 4, WD, 1, 1, 1, h::hsetnx),
        spec!("hget", 3, R, 1, 1, 1, h::hget),
        spec!("hmget", -3, R, 1, 1, 1, h::hmget),
        spec!("hgetall", 2, R, 1, 1, 1, h::hgetall),
        spec!("hdel", -3, W, 1, 1, 1, h::hdel),
        spec!("hexists", 3, R, 1, 1, 1, h::hexists),
        spec!("hincrby", 4, WD, 1, 1, 1, h::hincrby),
        spec!("hincrbyfloat", 4, WD, 1, 1, 1, h::hincrbyfloat),
        spec!("hlen", 2, R, 1, 1, 1, h::hlen),
        spec!("hkeys", 2, R, 1, 1, 1, h::hkeys),
        spec!("hvals", 2, R, 1, 1, 1, h::hvals),
        spec!("hstrlen", 3, R, 1, 1, 1, h::hstrlen),
        spec!("hscan", -3, R, 1, 1, 1, h::hscan),
        spec!("hrandfield", -2, R, 1, 1, 1, h::hrandfield),
        // sets
        spec!("sadd", -3, WD, 1, 1, 1, s::sadd),
        spec!("srem", -3, W, 1, 1, 1, s::srem),
        spec!("smembers", 2, R, 1, 1, 1, s::smembers),
        spec!("sismember", 3, R, 1, 1, 1, s::sismember),
        spec!("smismember", -3, R, 1, 1, 1, s::smismember),
        spec!("scard", 2, R, 1, 1, 1, s::scard),
        spec!("spop", -2, W, 1, 1, 1, s::spop),
        spec!("srandmember", -2, R, 1, 1, 1, s::srandmember),
        spec!("sinter", -2, R, 1, -1, 1, s::sinter),
        spec!("sunion", -2, R, 1, -1, 1, s::sunion),
        spec!("sdiff", -2, R, 1, -1, 1, s::sdiff),
        spec!("sintercard", -3, R | NUMKEYS, 1, 0, 1, s::sintercard),
        spec!("sinterstore", -3, WDS, 1, -1, 1, s::sinterstore),
        spec!("sunionstore", -3, WDS, 1, -1, 1, s::sunionstore),
        spec!("sdiffstore", -3, WDS, 1, -1, 1, s::sdiffstore),
        spec!("smove", 4, W, 1, 2, 1, s::smove),
        spec!("sscan", -3, R, 1, 1, 1, s::sscan),
        // sorted sets
        spec!("zadd", -4, WD, 1, 1, 1, z::zadd),
        spec!("zincrby", 4, WD, 1, 1, 1, z::zincrby),
        spec!("zrem", -3, W, 1, 1, 1, z::zrem),
        spec!("zscore", 3, R, 1, 1, 1, z::zscore),
        spec!("zmscore", -3, R, 1, 1, 1, z::zmscore),
        spec!("zcard", 2, R, 1, 1, 1, z::zcard),
        spec!("zcount", 4, R, 1, 1, 1, z::zcount),
        spec!("zlexcount", 4, R, 1, 1, 1, z::zlexcount),
        spec!("zrank", -3, R, 1, 1, 1, z::zrank),
        spec!("zrevrank", -3, R, 1, 1, 1, z::zrevrank),
        spec!("zrange", -4, R, 1, 1, 1, z::zrange),
        spec!("zrevrange", -4, R, 1, 1, 1, z::zrevrange),
        spec!("zrangebyscore", -4, R, 1, 1, 1, z::zrangebyscore),
        spec!("zrevrangebyscore", -4, R, 1, 1, 1, z::zrevrangebyscore),
        spec!("zrangebylex", -4, R, 1, 1, 1, z::zrangebylex),
        spec!("zrevrangebylex", -4, R, 1, 1, 1, z::zrevrangebylex),
        spec!("zremrangebyscore", 4, W, 1, 1, 1, z::zremrangebyscore),
        spec!("zremrangebyrank", 4, W, 1, 1, 1, z::zremrangebyrank),
        spec!("zremrangebylex", 4, W, 1, 1, 1, z::zremrangebylex),
        spec!("zpopmin", -2, W, 1, 1, 1, z::zpopmin),
        spec!("zpopmax", -2, W, 1, 1, 1, z::zpopmax),
        spec!("zunion", -3, R | NUMKEYS, 1, 0, 1, zm::zunion),
        spec!("zinter", -3, R | NUMKEYS, 1, 0, 1, zm::zinter),
        spec!("zdiff", -3, R | NUMKEYS, 1, 0, 1, zm::zdiff),
        spec!("zunionstore", -4, WDS | NUMKEYS, 2, 1, 1, zm::zunionstore),
        spec!("zinterstore", -4, WDS | NUMKEYS, 2, 1, 1, zm::zinterstore),
        spec!("zdiffstore", -4, WDS | NUMKEYS, 2, 1, 1, zm::zdiffstore),
        spec!("zintercard", -3, R | NUMKEYS, 1, 0, 1, zm::zintercard),
        spec!("zrangestore", -5, WDS, 1, 2, 1, zm::zrangestore),
        spec!("zrandmember", -2, R, 1, 1, 1, zm::zrandmember),
        spec!("zmpop", -4, W | NUMKEYS, 1, 0, 1, zm::zmpop),
        spec!("bzmpop", -5, W | BLOCKING | NUMKEYS, 2, 0, 1, zm::bzmpop),
        spec!("bzpopmin", -3, W | BLOCKING, 1, -2, 1, zm::bzpopmin),
        spec!("bzpopmax", -3, W | BLOCKING, 1, -2, 1, zm::bzpopmax),
        spec!("zscan", -3, R, 1, 1, 1, z::zscan),
        // lists
        spec!("lpush", -3, WD, 1, 1, 1, l::lpush),
        spec!("rpush", -3, WD, 1, 1, 1, l::rpush),
        spec!("lpushx", -3, WD, 1, 1, 1, l::lpushx),
        spec!("rpushx", -3, WD, 1, 1, 1, l::rpushx),
        spec!("lpop", -2, W, 1, 1, 1, l::lpop),
        spec!("rpop", -2, W, 1, 1, 1, l::rpop),
        spec!("llen", 2, R, 1, 1, 1, l::llen),
        spec!("lrange", 4, R, 1, 1, 1, l::lrange),
        spec!("lindex", 3, R, 1, 1, 1, l::lindex),
        spec!("lset", 4, WD, 1, 1, 1, l::lset),
        spec!("lrem", 4, W, 1, 1, 1, l::lrem),
        spec!("ltrim", 4, W, 1, 1, 1, l::ltrim),
        spec!("linsert", 5, WD, 1, 1, 1, l::linsert),
        spec!("lpos", -3, R, 1, 1, 1, l::lpos),
        spec!("lmove", 5, WD, 1, 2, 1, l::lmove),
        spec!("rpoplpush", 3, WD, 1, 2, 1, l::rpoplpush),
        spec!("blpop", -3, W | BLOCKING, 1, -2, 1, l::blpop),
        spec!("brpop", -3, W | BLOCKING, 1, -2, 1, l::brpop),
        spec!("blmove", 6, WD | BLOCKING, 1, 2, 1, l::blmove),
        spec!("lmpop", -4, W | NUMKEYS, 1, 0, 1, zm::lmpop),
        spec!("blmpop", -5, W | BLOCKING | NUMKEYS, 2, 0, 1, zm::blmpop),
        spec!("brpoplpush", 4, WD | BLOCKING, 1, 2, 1, l::brpoplpush),
        // streams
        spec!("xadd", -5, WD, 1, 1, 1, x::xadd),
        spec!("xlen", 2, R, 1, 1, 1, x::xlen),
        spec!("xrange", -4, R, 1, 1, 1, x::xrange),
        spec!("xrevrange", -4, R, 1, 1, 1, x::xrevrange),
        spec!("xdel", -3, W, 1, 1, 1, x::xdel),
        spec!("xtrim", -4, W, 1, 1, 1, x::xtrim),
        spec!("xread", -4, R | BLOCKING | STREAMS_KEYS, 0, 0, 1, x::xread),
        spec!("xreadgroup", -7, WS | BLOCKING | STREAMS_KEYS, 0, 0, 1, x::xreadgroup),
        spec!("xgroup", -2, W, 2, 2, 1, x::xgroup),
        spec!("xack", -4, WS, 1, 1, 1, x::xack),
        spec!("xpending", -3, R, 1, 1, 1, x::xpending),
        spec!("xclaim", -6, WS, 1, 1, 1, x::xclaim),
        spec!("xautoclaim", -6, WS, 1, 1, 1, x::xautoclaim),
        spec!("xinfo", -2, R, 2, 2, 1, x::xinfo),
        spec!("xsetid", -3, W, 1, 1, 1, x::xsetid),
        // the whole keyspace
        spec!("keys", 2, R | ALL, 0, 0, 1, g::keys),
        // bits and HyperLogLog (strings)
        spec!("setbit", 4, WD, 1, 1, 1, b::setbit),
        spec!("getbit", 3, R, 1, 1, 1, b::getbit),
        spec!("bitcount", -2, R, 1, 1, 1, b::bitcount),
        spec!("bitpos", -3, R, 1, 1, 1, b::bitpos),
        spec!("bitop", -4, WDS, 2, -1, 1, b::bitop),
        spec!("bitfield", -2, WD, 1, 1, 1, b::bitfield),
        spec!("bitfield_ro", -2, R, 1, 1, 1, b::bitfield_ro),
        spec!("pfadd", -2, WD, 1, 1, 1, hl::pfadd),
        spec!("pfcount", -2, R, 1, -1, 1, hl::pfcount),
        spec!("pfmerge", -2, WDS, 1, -1, 1, hl::pfmerge),
        spec!("pfdebug", 3, W, 2, 2, 1, hl::pfdebug),
        spec!("pfselftest", 1, R, 0, 0, 1, hl::pfselftest),
        // geo (sorted sets); the key after STORE of GEORADIUS is one of `Spec::keys`
        spec!("geoadd", -5, WD, 1, 1, 1, ge::geoadd),
        spec!("geohash", -2, R, 1, 1, 1, ge::geohash),
        spec!("geopos", -2, R, 1, 1, 1, ge::geopos),
        spec!("geodist", -4, R, 1, 1, 1, ge::geodist),
        spec!("georadius", -6, WDS, 1, 1, 1, ge::georadius),
        spec!("georadius_ro", -6, R, 1, 1, 1, ge::georadius_ro),
        spec!("georadiusbymember", -5, WDS, 1, 1, 1, ge::georadiusbymember),
        spec!("georadiusbymember_ro", -5, R, 1, 1, 1, ge::georadiusbymember_ro),
        spec!("geosearch", -7, R, 1, 1, 1, ge::geosearch),
        spec!("geosearchstore", -8, WDS, 1, 2, 1, ge::geosearchstore),
        // (BY and GET read any key: every shard is held, see `Spec::whole`)
        spec!("sort", -2, WDS | ALL, 1, 1, 1, so::sort),
        spec!("sort_ro", -2, R | ALL, 1, 1, 1, so::sort_ro),
        // (it takes the shards itself, one after another)
        spec!("scan", -2, R, 0, 0, 1, g::scan),
        spec!("dbsize", 1, R | ALL, 0, 0, 1, g::dbsize),
        spec!("randomkey", 1, R | ALL, 0, 0, 1, g::randomkey),
        spec!("flushdb", -1, W | ALL, 0, 0, 1, g::flushdb),
        spec!("flushall", -1, W | ALL, 0, 0, 1, g::flushdb),
        // JSON documents (the RedisJSON module)
        spec!("json.set", -4, WD, 1, 1, 1, j::set),
        spec!("json.mset", -4, WD, 1, -1, 3, j::mset),
        spec!("json.get", -2, R, 1, 1, 1, j::get),
        spec!("json.mget", -3, R, 1, -2, 1, j::mget),
        spec!("json.del", -2, W, 1, 1, 1, j::del),
        spec!("json.forget", -2, W, 1, 1, 1, j::del),
        spec!("json.type", -2, R, 1, 1, 1, j::type_),
        spec!("json.numincrby", 4, W, 1, 1, 1, j::numincrby),
        spec!("json.nummultby", 4, W, 1, 1, 1, j::nummultby),
        spec!("json.strappend", -3, WD, 1, 1, 1, j::strappend),
        spec!("json.strlen", -2, R, 1, 1, 1, j::strlen),
        spec!("json.arrappend", -4, WD, 1, 1, 1, j::arrappend),
        spec!("json.arrindex", -4, R, 1, 1, 1, j::arrindex),
        spec!("json.arrinsert", -5, WD, 1, 1, 1, j::arrinsert),
        spec!("json.arrlen", -2, R, 1, 1, 1, j::arrlen),
        spec!("json.arrpop", -2, W, 1, 1, 1, j::arrpop),
        spec!("json.arrtrim", 5, W, 1, 1, 1, j::arrtrim),
        spec!("json.objkeys", -2, R, 1, 1, 1, j::objkeys),
        spec!("json.objlen", -2, R, 1, 1, 1, j::objlen),
        spec!("json.toggle", 3, W, 1, 1, 1, j::toggle),
        spec!("json.clear", -2, W, 1, 1, 1, j::clear),
        spec!("json.merge", 4, WD, 1, 1, 1, j::merge),
        spec!("json.resp", -2, R, 1, 1, 1, j::resp_),
        spec!("json.debug", -2, R, 2, 2, 1, j::debug),
        // search (the RediSearch module): queries read every shard
        spec!("ft.create", -5, WD | ALL, 0, 0, 1, ft::create),
        spec!("ft.search", -3, R | ALL, 0, 0, 1, ft::search),
        spec!("ft.aggregate", -3, R | ALL, 0, 0, 1, ft::aggregate),
        spec!("ft.info", 2, R | ALL, 0, 0, 1, ft::info),
        spec!("ft.dropindex", -2, W | ALL, 0, 0, 1, ft::dropindex),
        spec!("ft._list", 1, R | ALL, 0, 0, 1, ft::list),
        spec!("ft.alter", -5, WD | ALL, 0, 0, 1, ft::alter),
        spec!("ft.tagvals", 3, R | ALL, 0, 0, 1, ft::tagvals),
        // records only the journal and snapshots write
        spec!("ryntar.xpel", -7, W | INTERNAL, 1, 1, 1, x::xpel),
        spec!("ryntar.xnew", 2, W | INTERNAL, 1, 1, 1, x::xnew),
    ]
}

static TABLE: OnceLock<HashMap<&'static str, Spec>> = OnceLock::new();

pub fn lookup(name: &[u8]) -> Option<&'static Spec> {
    let t = TABLE.get_or_init(|| table().into_iter().map(|s| (s.name, s)).collect());
    // (lower case on the stack: no allocation for each command)
    let mut buf = [0u8; 32];
    if name.len() > buf.len() {
        return None;
    }
    for (d, s) in buf.iter_mut().zip(name) {
        *d = s.to_ascii_lowercase();
    }
    let n = std::str::from_utf8(&buf[..name.len()]).ok()?;
    t.get(n)
}

pub fn all() -> Vec<&'static Spec> {
    let t = TABLE.get_or_init(|| table().into_iter().map(|s| (s.name, s)).collect());
    let mut v: Vec<&Spec> = t.values().collect();
    v.sort_by_key(|s| s.name);
    v
}

// --- helpers of the commands ---

/// `a` equals the word `w`, case ignored.
pub fn eq(a: &[u8], w: &str) -> bool {
    a.eq_ignore_ascii_case(w.as_bytes())
}

pub fn syntax() -> Reply {
    Reply::err("ERR syntax error")
}

pub fn not_int() -> Reply {
    Reply::err("ERR value is not an integer or out of range")
}

pub fn not_float() -> Reply {
    Reply::err("ERR value is not a valid float")
}

pub fn int(b: &[u8]) -> Result<i64, Reply> {
    parse_i64(b).ok_or_else(not_int)
}

/// A non-negative integer (`COUNT`).
pub fn count(b: &[u8]) -> Result<usize, Reply> {
    match parse_i64(b) {
        Some(n) if n >= 0 => Ok(n as usize),
        Some(_) => Err(Reply::err("ERR value is out of range, must be positive")),
        None => Err(not_int()),
    }
}

pub fn float(b: &[u8]) -> Result<f64, Reply> {
    parse_f64(b).ok_or_else(not_float)
}

pub fn wrong_args(name: &str) -> Reply {
    Reply::err(format!(
        "ERR wrong number of arguments for '{}' command",
        name.to_ascii_lowercase()
    ))
}

/// The name of a command, in lower case.
pub fn name(argv: &[Bytes]) -> String {
    word(&argv[0])
}

/// A word that names something, in lower case. A client may send one of any length: no name there is has as many bytes as
/// are left of it.
pub fn word(b: &[u8]) -> String {
    const MOST: usize = 128;
    String::from_utf8_lossy(&b[..b.len().min(MOST)]).to_ascii_lowercase()
}

/// Start and end of a range by Redis's index rules (negative from the end), or None when it is empty.
pub fn range(start: i64, end: i64, len: usize) -> Option<(usize, usize)> {
    let len = len as i64;
    let mut s = if start < 0 { len + start } else { start };
    let mut e = if end < 0 { len + end } else { end };
    if s < 0 {
        s = 0;
    }
    if s > e || s >= len {
        return None;
    }
    if e >= len {
        e = len - 1;
    }
    Some((s as usize, e as usize))
}

/// Where `STREAMS` is in an `XREAD` or `XREADGROUP`: a group or a consumer may have that name too.
pub fn streams_at(argv: &[Bytes]) -> Option<usize> {
    let mut i = 1;
    while i < argv.len() {
        let a = &argv[i];
        if eq(a, "streams") {
            return Some(i);
        }
        i += if eq(a, "group") {
            3
        } else if eq(a, "count") || eq(a, "block") || eq(a, "claim") {
            2
        } else {
            1
        };
    }
    None
}

/// Options of the `SCAN` family: MATCH, COUNT, TYPE for SCAN and NOVALUES for HSCAN.
pub struct ScanOpts {
    pub pattern: Option<Bytes>,
    pub count: usize,
    pub type_: Option<String>,
    pub novalues: bool,
}

/// The options `args` of `command` (its name in lower case).
pub fn scan_opts(args: &[Bytes], command: &str) -> Result<ScanOpts, Reply> {
    let mut o = ScanOpts {
        pattern: None,
        count: 10,
        type_: None,
        novalues: false,
    };
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        if eq(a, "match") && i + 1 < args.len() {
            o.pattern = Some(args[i + 1].clone());
            i += 2;
        } else if eq(a, "count") && i + 1 < args.len() {
            let n = int(&args[i + 1])?;
            if n < 1 {
                return Err(syntax());
            }
            o.count = n as usize;
            i += 2;
        } else if command == "scan" && eq(a, "type") && i + 1 < args.len() {
            o.type_ = Some(String::from_utf8_lossy(&args[i + 1]).to_ascii_lowercase());
            i += 2;
        } else if eq(a, "novalues") {
            if command != "hscan" {
                return Err(Reply::err("ERR NOVALUES option can only be used in HSCAN"));
            }
            o.novalues = true;
            i += 1;
        } else {
            return Err(syntax());
        }
    }
    Ok(o)
}

/// The members a step of `HSCAN` or `SSCAN` looks at in a list of `len`, and the cursor after it. It goes from the end
/// to the start: a member removed meanwhile gives its place to the last one, which has been seen by then. A `small`
/// collection comes at once, as in Redis.
pub fn scan_part(cursor: u64, len: usize, count: usize, small: bool) -> (std::ops::Range<usize>, u64) {
    if small {
        return (0..len, 0);
    }
    let end = match cursor {
        0 => len,
        n => len.min(usize::try_from(n).unwrap_or(usize::MAX)),
    };
    let start = end.saturating_sub(count);
    (start..end, start as u64)
}

pub fn cursor(b: &[u8]) -> Result<u64, Reply> {
    std::str::from_utf8(b)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(|| Reply::err("ERR invalid cursor"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_shard_is_held_only_where_any_key_may_be_read() {
        for (command, want) in [
            ("COPY a b", false),
            ("COPY db db REPLACE", false),
            ("COPY a b DB 1", true),
            ("SORT a LIMIT 0 1 ALPHA", false),
            ("SORT a STORE to", false),
            ("SORT a BY w_*", true),
            ("SORT_RO a GET #", true),
            ("SCAN 0", false),
            ("KEYS *", true),
            ("GET a", false),
        ] {
            let argv: Vec<Bytes> = command.split(' ').map(|w| w.as_bytes().to_vec()).collect();
            assert_eq!(lookup(&argv[0]).unwrap().whole(&argv), want, "{command}");
        }
    }

    #[test]
    fn positions_of_the_keys() {
        for (command, want) in [
            ("GET a", &[1][..]),
            ("PING", &[]),
            ("MGET a b c", &[1, 2, 3]),
            ("MSET a 1 b 2", &[1, 3]),
            ("MSET", &[]),
            ("BLPOP a b 0", &[1, 2]),
            ("BLPOP", &[]),
            ("ZUNIONSTORE to 2 a b WEIGHTS 1 2", &[1, 3, 4]),
            ("ZUNIONSTORE to 9 a b", &[1, 3, 4]),
            ("ZUNIONSTORE to -1 a b", &[1]),
            ("ZUNION 1 a", &[2]),
            ("ZUNION", &[]),
            ("LMPOP 2 a b LEFT", &[2, 3]),
            ("XREAD COUNT 2 STREAMS a b 0 0", &[4, 5]),
            ("XREAD COUNT 2", &[]),
            ("SORT a BY w_* STORE to", &[1, 5]),
            ("SORT a STORE", &[1]),
            ("SORT a BY store DESC", &[1]),
            ("SORT a GET store STORE to", &[1, 5]),
            ("SORT a STORE store DESC", &[1, 3]),
            ("SORT a LIMIT store store STORE to", &[1, 6]),
            ("GEORADIUS a 1 2 3 km COUNT store STORE to", &[1, 9]),
            ("GEORADIUSBYMEMBER a store 3 km STORE store", &[1, 6]),
            ("GEORADIUS a 1 2 3 km STOREDIST to", &[1, 7]),
        ] {
            let argv: Vec<Bytes> = command.split(' ').map(|w| w.as_bytes().to_vec()).collect();
            let Some(spec) = lookup(&argv[0]) else {
                assert!(want.is_empty(), "{command}");
                continue;
            };
            assert_eq!(spec.keys(&argv).collect::<Vec<_>>(), want, "{command}");
        }
    }
}
