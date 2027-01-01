//! Commands on keys of any type: deletion, expiry, renaming.
use super::{eq, int, syntax};
use crate::ctx::{note, Ctx};
use crate::resp::Reply;
use crate::types::Bytes;

/// The memory of a value that takes long to free.
pub(super) const LONG: usize = 1 << 20;

/// `DEL`, and `UNLINK`: it has the large values freed by a thread.
pub fn del(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let later = eq(&a[0], "unlink");
    let (mut n, mut long) = (0, Vec::new());
    for k in &a[1..] {
        if later {
            // (shared with this list, the value outlives its key)
            long.extend(c.peek(k).filter(|e| e.mem > LONG).map(|e| e.val.clone()));
        }
        if c.del(k) {
            n += 1;
            c.notify(note::GENERIC, "del", k);
        }
    }
    let much = !long.is_empty();
    crate::db::free(long, much);
    Reply::Int(n)
}

pub fn exists(c: &mut Ctx, a: &[Bytes]) -> Reply {
    Reply::Int(a[1..].iter().filter(|k| c.exists(k)).count() as i64)
}

pub fn touch(c: &mut Ctx, a: &[Bytes]) -> Reply {
    Reply::Int(a[1..].iter().filter(|k| c.entry(k).is_some()).count() as i64)
}

pub fn type_(c: &mut Ctx, a: &[Bytes]) -> Reply {
    Reply::Simple(c.peek(&a[1]).map(|e| e.val.type_name()).unwrap_or("none").to_string())
}

fn expire_generic(c: &mut Ctx, a: &[Bytes], base: i64, unit: i64, name: &str) -> Reply {
    let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
    for o in &a[3..] {
        if eq(o, "nx") {
            nx = true;
        } else if eq(o, "xx") {
            xx = true;
        } else if eq(o, "gt") {
            gt = true;
        } else if eq(o, "lt") {
            lt = true;
        } else {
            return Reply::err(format!("ERR Unsupported option {}", String::from_utf8_lossy(o)));
        }
    }
    if nx && (xx || gt || lt) {
        return Reply::err("ERR NX and XX, GT or LT options at the same time are not compatible");
    }
    if gt && lt {
        return Reply::err("ERR GT and LT options at the same time are not compatible");
    }
    let Ok(n) = int(&a[2]) else {
        return super::not_int();
    };
    let Some(when) = n.checked_mul(unit).and_then(|w| w.checked_add(base)) else {
        return Reply::err(format!("ERR invalid expire time in '{name}' command"));
    };
    let Some(cur) = c.peek(&a[1]).map(|e| e.exp) else {
        return Reply::Int(0);
    };
    if nx && cur != 0 || xx && cur == 0 || gt && (cur == 0 || when <= cur) || lt && cur != 0 && when >= cur {
        return Reply::Int(0);
    }
    if when <= c.now && !c.loading {
        c.del(&a[1]);
        c.journal(vec![b"DEL".to_vec(), a[1].clone()]);
        c.notify(note::GENERIC, "del", &a[1]);
        return Reply::Int(1);
    }
    c.set_exp(&a[1], when);
    c.journal(vec![b"PEXPIREAT".to_vec(), a[1].clone(), when.to_string().into_bytes()]);
    c.notify(note::GENERIC, "expire", &a[1]);
    Reply::Int(1)
}

pub fn expire(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let now = c.now;
    expire_generic(c, a, now, 1000, "expire")
}

pub fn pexpire(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let now = c.now;
    expire_generic(c, a, now, 1, "pexpire")
}

pub fn expireat(c: &mut Ctx, a: &[Bytes]) -> Reply {
    expire_generic(c, a, 0, 1000, "expireat")
}

pub fn pexpireat(c: &mut Ctx, a: &[Bytes]) -> Reply {
    expire_generic(c, a, 0, 1, "pexpireat")
}

fn ttl_of(c: &mut Ctx, key: &[u8]) -> Option<i64> {
    c.peek(key).map(|e| e.exp)
}

pub fn ttl(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let now = c.now;
    Reply::Int(match ttl_of(c, &a[1]) {
        None => -2,
        Some(0) => -1,
        Some(t) => ((t - now).max(0) + 500) / 1000,
    })
}

pub fn pttl(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let now = c.now;
    Reply::Int(match ttl_of(c, &a[1]) {
        None => -2,
        Some(0) => -1,
        Some(t) => (t - now).max(0),
    })
}

pub fn expiretime(c: &mut Ctx, a: &[Bytes]) -> Reply {
    Reply::Int(match ttl_of(c, &a[1]) {
        None => -2,
        Some(0) => -1,
        Some(t) => (t + 500) / 1000,
    })
}

pub fn pexpiretime(c: &mut Ctx, a: &[Bytes]) -> Reply {
    Reply::Int(match ttl_of(c, &a[1]) {
        None => -2,
        Some(0) => -1,
        Some(t) => t,
    })
}

pub fn persist(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match ttl_of(c, &a[1]) {
        Some(t) if t != 0 => {
            c.set_exp(&a[1], 0);
            c.notify(note::GENERIC, "persist", &a[1]);
            Reply::Int(1)
        }
        _ => Reply::Int(0),
    }
}

fn rename_generic(c: &mut Ctx, a: &[Bytes], nx: bool) -> Reply {
    let (src, dst) = (&a[1], &a[2]);
    if !c.exists(src) {
        return Reply::err("ERR no such key");
    }
    if src == dst {
        return if nx { Reply::Int(0) } else { Reply::Ok };
    }
    if nx && c.exists(dst) {
        return Reply::Int(0);
    }
    let Some(e) = c.take(src) else {
        return Reply::err("ERR no such key");
    };
    c.del(dst);
    c.put_entry(dst, e);
    c.notify(note::GENERIC, "rename_from", src);
    c.notify(note::GENERIC, "rename_to", dst);
    if nx {
        Reply::Int(1)
    } else {
        Reply::Ok
    }
}

pub fn rename(c: &mut Ctx, a: &[Bytes]) -> Reply {
    rename_generic(c, a, false)
}

pub fn renamenx(c: &mut Ctx, a: &[Bytes]) -> Reply {
    rename_generic(c, a, true)
}

pub fn copy(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (src, dst) = (&a[1], &a[2]);
    let mut to_db = None;
    let mut replace = false;
    let mut i = 3;
    while i < a.len() {
        if eq(&a[i], "replace") {
            replace = true;
        } else if eq(&a[i], "db") && i + 1 < a.len() {
            match crate::dbs::index(&a[i + 1]) {
                Ok(n) if n != 0 && c.kv.cluster().is_some() => return one_database("COPY"),
                Ok(n) => to_db = Some(n),
                Err(e) => return e,
            }
            i += 1;
        } else {
            return syntax();
        }
        i += 1;
    }
    // (the keys are stored names of the client's database; DB names another one)
    let dst = &match to_db {
        Some(n) => {
            crate::dbs::mark_used();
            crate::dbs::key(n, crate::dbs::user(dst))
        }
        None => dst.clone(),
    };
    if src == dst {
        return Reply::err("ERR source and destination objects are the same");
    }
    let Some(e) = c.peek(src).cloned() else {
        return Reply::Int(0);
    };
    if c.exists(dst) {
        if !replace {
            return Reply::Int(0);
        }
        c.del(dst);
    }
    // (the value is shared until one of the two is written)
    c.put_entry(dst, e);
    c.notify(note::GENERIC, "copy_to", dst);
    Reply::Int(1)
}

/// OBJECT ENCODING / REFCOUNT / IDLETIME / FREQ / HELP: read without touching the key.
pub fn object(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let sub = String::from_utf8_lossy(&a[1]).to_ascii_lowercase();
    if sub == "help" {
        return Reply::Array(
            [
                "OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "ENCODING <key>",
                "FREQ <key>",
                "IDLETIME <key>",
                "REFCOUNT <key>",
                "HELP",
            ]
            .iter()
            .map(|x| Reply::Simple(x.to_string()))
            .collect(),
        );
    }
    let known = matches!(sub.as_str(), "encoding" | "refcount" | "idletime" | "freq");
    if known && a.len() != 3 {
        return super::wrong_args(&format!("object|{sub}"));
    }
    if !known {
        return Reply::err(format!(
            "ERR unknown subcommand '{}'. Try OBJECT HELP.",
            String::from_utf8_lossy(&a[1])
        ));
    }
    let lfu = c.kv.lfu();
    let now_s = (c.now / 1000) as u32;
    let Some(e) = c.peek(&a[2]) else { return Reply::Nil };
    match sub.as_str() {
        "encoding" => Reply::str(e.val.encoding()),
        "refcount" => Reply::Int(1),
        "idletime" if lfu => Reply::err("ERR An LFU maxmemory policy is selected, idle time not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust."),
        "idletime" => Reply::Int(now_s.saturating_sub(e.lru) as i64),
        "freq" if !lfu => Reply::err("ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust."),
        _ => Reply::Int(e.freq_at(now_s / 60) as i64),
    }
}

/// With shards there is only database 0: the slot of a key of another one would be that of the name it is stored under.
fn one_database(what: &str) -> Reply {
    Reply::err(format!("ERR {what} to another database is not allowed in cluster mode"))
}

/// MOVE key db: the key goes to another database unless one is there already.
pub fn move_(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if c.kv.cluster().is_some() {
        return one_database("MOVE");
    }
    let to = match crate::dbs::index(&a[2]) {
        Ok(n) => n,
        Err(e) => return e,
    };
    let (from, name) = crate::dbs::split(&a[1]);
    if from == to {
        return Reply::err("ERR source and destination objects are the same");
    }
    crate::dbs::mark_used();
    let dst = crate::dbs::key(to, name);
    if !c.exists(&a[1]) || c.exists(&dst) {
        return Reply::Int(0);
    }
    let Some(e) = c.take(&a[1]) else {
        return Reply::Int(0);
    };
    c.put_entry(&dst, e);
    c.notify(note::GENERIC, "move_from", &a[1]);
    c.notify(note::GENERIC, "move_to", &dst);
    Reply::Int(1)
}

/// SWAPDB a b: every key of one database goes to the other.
pub fn swapdb(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if c.kv.cluster().is_some() {
        return Reply::err("ERR SWAPDB is not allowed in cluster mode");
    }
    let Some(x) = crate::num::parse_i64(&a[1]) else {
        return Reply::err("ERR invalid first DB index");
    };
    let Some(y) = crate::num::parse_i64(&a[2]) else {
        return Reply::err("ERR invalid second DB index");
    };
    let n = crate::dbs::COUNT as i64;
    if !(0..n).contains(&x) || !(0..n).contains(&y) {
        return Reply::err("ERR DB index is out of range");
    }
    let (x, y) = (x as u32, y as u32);
    if x == y {
        return Reply::Ok;
    }
    crate::dbs::mark_used();
    let ks: Vec<Bytes> =
        c.lk.shards()
            .flat_map(|g| {
                g.all()
                    .filter(|e| {
                        let d = crate::dbs::of(&e.key);
                        d == x || d == y
                    })
                    .map(|e| e.key.clone())
                    .collect::<Vec<_>>()
            })
            .collect();
    let mut moved = Vec::with_capacity(ks.len());
    // (each key is noted twice where it was and twice where it goes, and is copied into its entry)
    let bytes: usize = ks.iter().map(Vec::len).sum();
    for _ in 0..3 {
        crate::refuse::copies(ks.len(), bytes);
    }
    for k in ks {
        if let Some(e) = c.take(&k) {
            moved.push((k, e));
        }
    }
    for (k, e) in moved {
        let (d, name) = crate::dbs::split(&k);
        let nk = crate::dbs::key(if d == x { y } else { x }, name);
        c.put_entry(&nk, e);
    }
    c.fx.wake = true;
    c.fx.flushed = true;
    Reply::Ok
}
