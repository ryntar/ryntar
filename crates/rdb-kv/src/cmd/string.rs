//! Strings and counters.
use super::{float, int, not_int, syntax};
use crate::ctx::{note, Ctx};
use crate::num::{fmt_human, parse_f64, parse_i64};
use crate::resp::{Reply, MAX_BULK};
use crate::types::{Bytes, Value};

fn ms(n: i64) -> Vec<u8> {
    n.to_string().into_bytes()
}

/// The string under `key`: Ok(None) when missing, Err when another type.
fn get_str(c: &mut Ctx, key: &[u8]) -> Result<Option<Bytes>, Reply> {
    c.str_of(key).map(|o| o.cloned())
}

pub fn get(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match get_str(c, &a[1]) {
        Ok(v) => Reply::opt(v),
        Err(e) => e,
    }
}

/// Expiry options of SET and GETEX.
enum Exp {
    None,
    At(i64),
    Keep,
    Persist,
}

/// Parses EX/PX/EXAT/PXAT (one of them) into an absolute time.
fn exp_value(c: &Ctx, kind: &str, v: &[u8], cmd: &str) -> Result<i64, Reply> {
    let n = parse_i64(v).ok_or_else(not_int)?;
    let bad = || Reply::err(format!("ERR invalid expire time in '{cmd}' command"));
    if n <= 0 {
        return Err(bad());
    }
    let at = match kind {
        "ex" => n.checked_mul(1000).and_then(|m| m.checked_add(c.now)),
        "px" => n.checked_add(c.now),
        "exat" => n.checked_mul(1000),
        _ => Some(n),
    };
    at.filter(|&x| x > 0).ok_or_else(bad)
}

pub fn set(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (key, val) = (&a[1], &a[2]);
    let (mut nx, mut xx, mut get) = (false, false, false);
    let mut exp = Exp::None;
    let mut i = 3;
    while i < a.len() {
        let o = String::from_utf8_lossy(&a[i]).to_ascii_lowercase();
        match o.as_str() {
            "nx" if !xx => nx = true,
            "xx" if !nx => xx = true,
            "get" => get = true,
            "keepttl" if matches!(exp, Exp::None) => exp = Exp::Keep,
            "ex" | "px" | "exat" | "pxat" if matches!(exp, Exp::None) && i + 1 < a.len() => {
                exp = match exp_value(c, &o, &a[i + 1], "set") {
                    Ok(t) => Exp::At(t),
                    Err(e) => return e,
                };
                i += 1;
            }
            _ => return syntax(),
        }
        i += 1;
    }
    let old = match c.peek(key).map(|e| e.val.clone()) {
        Some(v) => match &*v {
            Value::Str(s) if get => Some(s.clone()),
            _ if get => return crate::ctx::wrongtype(),
            _ => Some(Vec::new()),
        },
        None => None,
    };
    let exists = old.is_some();
    let ok = !(nx && exists || xx && !exists);
    let reply = if get {
        Reply::opt(old)
    } else if ok {
        Reply::Ok
    } else {
        Reply::Nil
    };
    if !ok {
        return reply;
    }
    match exp {
        Exp::At(t) if t <= c.now => {
            // (already in the past: the key goes, if it is there)
            if c.del(key) {
                c.journal(vec![b"DEL".to_vec(), key.clone()]);
                c.notify(note::GENERIC, "del", key);
            } else {
                c.custom_journal = true;
            }
            return reply;
        }
        Exp::At(t) => {
            c.put(key, own(val), t);
            c.journal(vec![b"SET".to_vec(), key.clone(), val.clone(), b"PXAT".to_vec(), ms(t)]);
        }
        Exp::Keep => {
            c.put_keep_ttl(key, own(val));
            c.journal(vec![b"SET".to_vec(), key.clone(), val.clone(), b"KEEPTTL".to_vec()]);
        }
        _ => {
            c.put(key, own(val), 0);
            c.journal(vec![b"SET".to_vec(), key.clone(), val.clone()]);
        }
    }
    c.notify(note::STRING, "set", key);
    if matches!(exp, Exp::At(_)) {
        c.notify(note::GENERIC, "expire", key);
    }
    reply
}

/// The value of a command as that of a key. (There was room for it, see [`Ctx::begin`]: it is taken here, before the change.)
fn own(x: &Bytes) -> Value {
    crate::refuse::taken(x.len());
    Value::Str(x.clone())
}

pub fn setnx(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if c.exists(&a[1]) {
        return Reply::Int(0);
    }
    c.put(&a[1], own(&a[2]), 0);
    c.notify(note::STRING, "set", &a[1]);
    Reply::Int(1)
}

fn setex_generic(c: &mut Ctx, a: &[Bytes], unit: &str, name: &str) -> Reply {
    let t = match exp_value(c, unit, &a[2], name) {
        Ok(t) => t,
        Err(e) => return e,
    };
    c.put(&a[1], own(&a[3]), t);
    c.journal(vec![
        b"SET".to_vec(),
        a[1].clone(),
        a[3].clone(),
        b"PXAT".to_vec(),
        ms(t),
    ]);
    c.notify(note::STRING, "set", &a[1]);
    c.notify(note::GENERIC, "expire", &a[1]);
    Reply::Ok
}

pub fn setex(c: &mut Ctx, a: &[Bytes]) -> Reply {
    setex_generic(c, a, "ex", "setex")
}

pub fn psetex(c: &mut Ctx, a: &[Bytes]) -> Reply {
    setex_generic(c, a, "px", "psetex")
}

pub fn getset(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let old = match get_str(c, &a[1]) {
        Ok(v) => v,
        Err(e) => return e,
    };
    c.put(&a[1], own(&a[2]), 0);
    c.journal(vec![b"SET".to_vec(), a[1].clone(), a[2].clone()]);
    c.notify(note::STRING, "set", &a[1]);
    Reply::opt(old)
}

pub fn getdel(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match get_str(c, &a[1]) {
        Ok(Some(v)) => {
            c.del(&a[1]);
            c.journal(vec![b"DEL".to_vec(), a[1].clone()]);
            c.notify(note::GENERIC, "del", &a[1]);
            Reply::Bulk(v)
        }
        Ok(None) => Reply::Nil,
        Err(e) => e,
    }
}

pub fn getex(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let mut exp = Exp::None;
    // (what the time says is looked at once the key is known to be there)
    let mut time = None;
    let mut i = 2;
    while i < a.len() {
        let o = String::from_utf8_lossy(&a[i]).to_ascii_lowercase();
        match o.as_str() {
            "persist" if matches!(exp, Exp::None) => exp = Exp::Persist,
            "ex" | "px" | "exat" | "pxat" if matches!(exp, Exp::None) && i + 1 < a.len() => {
                exp = Exp::At(0);
                time = Some((o, &a[i + 1]));
                i += 1;
            }
            _ => return syntax(),
        }
        i += 1;
    }
    let v = match get_str(c, &a[1]) {
        Ok(Some(v)) => v,
        Ok(None) => return Reply::Nil,
        Err(e) => return e,
    };
    if let Some((kind, t)) = time {
        exp = match exp_value(c, &kind, t, "getex") {
            Ok(t) => Exp::At(t),
            Err(e) => return e,
        };
    }
    match exp {
        Exp::At(t) if t <= c.now => {
            c.del(&a[1]);
            c.journal(vec![b"DEL".to_vec(), a[1].clone()]);
            c.notify(note::GENERIC, "del", &a[1]);
        }
        Exp::At(t) => {
            c.set_exp(&a[1], t);
            c.journal(vec![b"PEXPIREAT".to_vec(), a[1].clone(), ms(t)]);
            c.notify(note::GENERIC, "expire", &a[1]);
        }
        Exp::Persist => {
            if c.peek(&a[1]).map(|e| e.exp != 0).unwrap_or(false) {
                c.set_exp(&a[1], 0);
                c.journal(vec![b"PERSIST".to_vec(), a[1].clone()]);
                c.notify(note::GENERIC, "persist", &a[1]);
            } else {
                c.custom_journal = true;
            }
        }
        _ => c.custom_journal = true,
    }
    Reply::Bulk(v)
}

pub fn mget(c: &mut Ctx, a: &[Bytes]) -> Reply {
    // (one key may be named many times)
    let mut room = super::Room::new();
    super::array(a[1..].iter().map(|k| match c.get(k) {
        Some(Value::Str(s)) => room.bulk(Some(s)),
        _ => Ok(Reply::Nil),
    }))
}

pub fn mset(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if a.len().is_multiple_of(2) {
        return super::wrong_args("mset");
    }
    for p in a[1..].chunks(2) {
        c.put(&p[0], own(&p[1]), 0);
        c.notify(note::STRING, "set", &p[0]);
    }
    Reply::Ok
}

pub fn msetnx(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if a.len().is_multiple_of(2) {
        return super::wrong_args("msetnx");
    }
    if a[1..].chunks(2).any(|p| c.exists(&p[0])) {
        return Reply::Int(0);
    }
    for p in a[1..].chunks(2) {
        c.put(&p[0], own(&p[1]), 0);
        c.notify(note::STRING, "set", &p[0]);
    }
    Reply::Int(1)
}

pub fn append(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if let Some(Value::Str(s)) = c.peek(&a[1]).map(|e| &*e.val) {
        if s.len() + a[2].len() > MAX_BULK {
            return Reply::err("ERR string exceeds maximum allowed size (proto-max-bulk-len)");
        }
    }
    let len = match c.peek(&a[1]).map(|e| &*e.val) {
        Some(Value::Str(s)) => s.len(),
        _ => 0,
    };
    match c.str_grow(&a[1], len + a[2].len()) {
        Ok(s) => {
            s.extend_from_slice(&a[2]);
            let n = s.len();
            c.notify(note::STRING, "append", &a[1]);
            Reply::Int(n as i64)
        }
        Err(e) => e,
    }
}

pub fn strlen(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.str_of(&a[1]) {
        Ok(v) => Reply::Int(v.map(|s| s.len()).unwrap_or(0) as i64),
        Err(e) => e,
    }
}

fn incr_by(c: &mut Ctx, key: &Bytes, by: i64) -> Reply {
    let cur = match get_str(c, key) {
        Ok(Some(s)) => match parse_i64(&s) {
            Some(n) => n,
            None => return not_int(),
        },
        Ok(None) => 0,
        Err(e) => return e,
    };
    let Some(n) = cur.checked_add(by) else {
        return Reply::err("ERR increment or decrement would overflow");
    };
    c.put_keep_ttl(key, Value::Str(n.to_string().into_bytes()));
    c.notify(note::STRING, "incrby", key);
    Reply::Int(n)
}

pub fn incr(c: &mut Ctx, a: &[Bytes]) -> Reply {
    incr_by(c, &a[1], 1)
}

pub fn decr(c: &mut Ctx, a: &[Bytes]) -> Reply {
    incr_by(c, &a[1], -1)
}

pub fn incrby(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match int(&a[2]) {
        Ok(n) => incr_by(c, &a[1], n),
        Err(e) => e,
    }
}

pub fn decrby(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match int(&a[2]) {
        Ok(i64::MIN) => Reply::err("ERR decrement would overflow"),
        Ok(n) => incr_by(c, &a[1], -n),
        Err(e) => e,
    }
}

pub fn incrbyfloat(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let by = match float(&a[2]) {
        Ok(f) => f,
        Err(e) => return e,
    };
    let cur = match get_str(c, &a[1]) {
        Ok(Some(s)) => match parse_f64(&s) {
            Some(f) => f,
            None => return super::not_float(),
        },
        Ok(None) => 0.0,
        Err(e) => return e,
    };
    let n = cur + by;
    if !n.is_finite() {
        return Reply::err("ERR increment would produce NaN or Infinity");
    }
    let s = fmt_human(n).into_bytes();
    c.put_keep_ttl(&a[1], Value::Str(s.clone()));
    c.journal(vec![b"SET".to_vec(), a[1].clone(), s.clone(), b"KEEPTTL".to_vec()]);
    c.notify(note::STRING, "incrbyfloat", &a[1]);
    Reply::Bulk(s)
}

pub fn getrange(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (Ok(s), Ok(e)) = (int(&a[2]), int(&a[3])) else {
        return not_int();
    };
    let v = match c.str_of(&a[1]) {
        Ok(Some(v)) => v,
        Ok(None) => return Reply::bulk(Vec::new()),
        Err(e) => return e,
    };
    if s < 0 && e < 0 && s > e {
        return Reply::bulk(Vec::new());
    }
    // (Redis's own rules: unlike lists, an end before the start of the string is clamped to 0)
    let n = v.len() as i64;
    let mut s = if s < 0 { n + s } else { s };
    let mut e = if e < 0 { n + e } else { e };
    s = s.max(0);
    e = e.max(0);
    if e >= n {
        e = n - 1;
    }
    if n == 0 || s > e {
        return Reply::bulk(Vec::new());
    }
    Reply::bulk(v[s as usize..=e as usize].to_vec())
}

pub fn setrange(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let off = match int(&a[2]) {
        Ok(o) if o < 0 => return Reply::err("ERR offset is out of range"),
        Ok(o) => o as usize,
        Err(e) => return e,
    };
    let cur = match c.str_of(&a[1]) {
        Ok(v) => v.map(|v| v.len()),
        Err(e) => return e,
    };
    if a[3].is_empty() {
        return Reply::Int(cur.unwrap_or(0) as i64);
    }
    if off + a[3].len() > MAX_BULK {
        return Reply::err("ERR string exceeds maximum allowed size (proto-max-bulk-len)");
    }
    let s = match c.str_grow(&a[1], off + a[3].len()) {
        Ok(s) => s,
        Err(e) => return e,
    };
    if s.len() < off + a[3].len() {
        s.resize(off + a[3].len(), 0);
    }
    s[off..off + a[3].len()].copy_from_slice(&a[3]);
    let n = s.len();
    c.notify(note::STRING, "setrange", &a[1]);
    Reply::Int(n as i64)
}

#[cfg(test)]
mod tests {
    use crate::types::Value;
    use crate::{Config, Kv};

    /// What a snapshot holds is copied for the command with the room it asked for: there is none to be had after the commit.
    #[test]
    fn a_string_that_a_snapshot_gets_as_it_changes_keeps_its_room() {
        let kv = Kv::open(Config::default()).unwrap();
        let ask = |a: &[&str]| kv.call(a.iter().map(|x| x.as_bytes().to_vec()).collect());
        let room = || {
            let h = kv.db.hash(b"s");
            let g = kv.db.shard(crate::db::Db::shard_of(h));
            match g.get(h, b"s").map(|e| &*e.val) {
                Some(Value::Str(s)) => s.capacity() - s.len(),
                _ => 0,
            }
        };
        let long = "x".repeat(2 << 20);
        for change in [&["APPEND", "s", "yy"][..], &["SETRANGE", "s", "2097152", "yy"]] {
            ask(&["SET", "s", &long]);
            ask(&["APPEND", "s", "y"]);
            assert!(room() > 1 << 16);
            let snapshot = kv.db.capture(&mut kv.db.lock_all());
            ask(change);
            // (a copy that grew by itself, after the commit, would be twice as long)
            assert!((1 << 16..1 << 20).contains(&room()), "{change:?}: {}", room());
            drop(snapshot);
        }
    }
}
