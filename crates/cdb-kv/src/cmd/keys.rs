//! Commands on keys of any type: deletion, expiry, renaming.
use super::{eq, int, syntax};
use crate::ctx::{note, Ctx};
use crate::resp::Reply;
use crate::types::Bytes;

pub fn del(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let mut n = 0;
    for k in &a[1..] {
        if c.del(k) {
            n += 1;
            c.notify(note::GENERIC, "del", k);
        }
    }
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
    let n = match int(&a[2]) {
        Ok(n) => n,
        Err(e) => return e,
    };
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
        Some(t) => t / 1000,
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
    if c.del(dst) {
        c.notify(note::GENERIC, "del", dst);
    }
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
    let mut replace = false;
    let mut i = 3;
    while i < a.len() {
        if eq(&a[i], "replace") {
            replace = true;
        } else if eq(&a[i], "db") && i + 1 < a.len() {
            match int(&a[i + 1]) {
                Ok(0) => {}
                Ok(_) => return Reply::err("ERR DB index is out of range"),
                Err(e) => return e,
            }
            i += 1;
        } else {
            return syntax();
        }
        i += 1;
    }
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
    if a.len() != 3 || !matches!(sub.as_str(), "encoding" | "refcount" | "idletime" | "freq") {
        return Reply::err(format!(
            "ERR unknown subcommand or wrong number of arguments for '{}'. Try OBJECT HELP.",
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
        _ => Reply::Int(e.freq as i64),
    }
}
