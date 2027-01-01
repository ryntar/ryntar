//! Hashes.
use super::{cursor, float, int, scan_opts, wrong_args};
use crate::ctx::{note, Ctx};
use crate::glob;
use crate::num::{fmt_human, parse_f64, parse_i64};
use crate::resp::Reply;
use crate::types::{Bytes, Value};

pub fn hset(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if a.len() % 2 == 1 {
        return wrong_args("hset");
    }
    match c.hash_mut(&a[1], true) {
        Ok(Some(h)) => {
            let n = a[2..]
                .chunks(2)
                .filter(|p| h.insert(p[0].clone(), p[1].clone()))
                .count();
            c.notify(note::HASH, "hset", &a[1]);
            Reply::Int(n as i64)
        }
        Ok(None) => Reply::Int(0),
        Err(e) => e,
    }
}

pub fn hmset(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if a.len() % 2 == 1 {
        return wrong_args("hmset");
    }
    match hset(c, a) {
        Reply::Int(_) => Reply::Ok,
        e => e,
    }
}

pub fn hsetnx(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if let Ok(Some(h)) = c.hash_of(&a[1]) {
        if h.map().contains_key(&a[2]) {
            return Reply::Int(0);
        }
    }
    match c.hash_mut(&a[1], true) {
        Ok(Some(h)) => {
            h.insert(a[2].clone(), a[3].clone());
            c.notify(note::HASH, "hset", &a[1]);
            Reply::Int(1)
        }
        Ok(None) => Reply::Int(0),
        Err(e) => e,
    }
}

pub fn hget(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.hash_of(&a[1]) {
        Ok(h) => Reply::opt(h.and_then(|h| h.map().get(&a[2]).cloned())),
        Err(e) => e,
    }
}

pub fn hmget(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.hash_of(&a[1]) {
        Ok(h) => {
            let mut room = super::Room::new();
            super::array(a[2..].iter().map(|f| room.bulk(h.and_then(|h| h.map().get(f)))))
        }
        Err(e) => e,
    }
}

pub fn hgetall(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.hash_of(&a[1]) {
        Ok(None) => Reply::Map(Vec::new()),
        Ok(Some(h)) => match super::Room::new().many(2 * h.map().len(), h.bytes()) {
            Ok(()) => {
                let all = h.map().iter();
                Reply::Map(
                    all.map(|(k, v)| (Reply::bulk(k.clone()), Reply::bulk(v.clone())))
                        .collect(),
                )
            }
            Err(e) => e,
        },
        Err(e) => e,
    }
}

pub fn hdel(c: &mut Ctx, a: &[Bytes]) -> Reply {
    // (none of them there: nothing is written)
    if let Some(Value::Hash(h)) = c.peek(&a[1]).map(|e| &*e.val) {
        if !a[2..].iter().any(|f| h.map().contains_key(f)) {
            return Reply::Int(0);
        }
    }
    match c.hash_mut(&a[1], false) {
        Ok(Some(h)) => {
            let n = a[2..].iter().filter(|f| h.remove(f)).count();
            if n > 0 {
                c.notify(note::HASH, "hdel", &a[1]);
            }
            Reply::Int(n as i64)
        }
        Ok(None) => Reply::Int(0),
        Err(e) => e,
    }
}

pub fn hexists(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.hash_of(&a[1]) {
        Ok(h) => Reply::Int(h.map(|h| h.map().contains_key(&a[2])).unwrap_or(false) as i64),
        Err(e) => e,
    }
}

pub fn hincrby(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let by = match int(&a[3]) {
        Ok(n) => n,
        Err(e) => return e,
    };
    let cur = match c.hash_of(&a[1]) {
        Ok(h) => match h.and_then(|h| h.map().get(&a[2])) {
            Some(v) => match parse_i64(v) {
                Some(n) => n,
                None => return Reply::err("ERR hash value is not an integer"),
            },
            None => 0,
        },
        Err(e) => return e,
    };
    let Some(n) = cur.checked_add(by) else {
        return Reply::err("ERR increment or decrement would overflow");
    };
    if let Ok(Some(h)) = c.hash_mut(&a[1], true) {
        h.insert(a[2].clone(), n.to_string().into_bytes());
    }
    c.notify(note::HASH, "hincrby", &a[1]);
    Reply::Int(n)
}

pub fn hincrbyfloat(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let by = match float(&a[3]) {
        Ok(n) if !n.is_finite() => return Reply::err("ERR value is NaN or Infinity"),
        Ok(n) => n,
        Err(e) => return e,
    };
    let cur = match c.hash_of(&a[1]) {
        Ok(h) => match h.and_then(|h| h.map().get(&a[2])) {
            Some(v) => match parse_f64(v) {
                Some(n) => n,
                None => return Reply::err("ERR hash value is not a float"),
            },
            None => 0.0,
        },
        Err(e) => return e,
    };
    let n = cur + by;
    if !n.is_finite() {
        return Reply::err("ERR increment would produce NaN or Infinity");
    }
    let s = fmt_human(n).into_bytes();
    if let Ok(Some(h)) = c.hash_mut(&a[1], true) {
        h.insert(a[2].clone(), s.clone());
    }
    c.journal(vec![b"HSET".to_vec(), a[1].clone(), a[2].clone(), s.clone()]);
    c.notify(note::HASH, "hincrbyfloat", &a[1]);
    Reply::Bulk(s)
}

pub fn hlen(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.hash_of(&a[1]) {
        Ok(h) => Reply::Int(h.map(|h| h.map().len()).unwrap_or(0) as i64),
        Err(e) => e,
    }
}

pub fn hkeys(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.hash_of(&a[1]) {
        Ok(h) => {
            let mut room = super::Room::new();
            super::array(h.iter().flat_map(|h| h.map().keys()).map(|k| room.copy(k)))
        }
        Err(e) => e,
    }
}

pub fn hvals(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.hash_of(&a[1]) {
        Ok(h) => {
            let mut room = super::Room::new();
            super::array(h.iter().flat_map(|h| h.map().values()).map(|v| room.copy(v)))
        }
        Err(e) => e,
    }
}

pub fn hstrlen(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.hash_of(&a[1]) {
        Ok(h) => Reply::Int(h.and_then(|h| h.map().get(&a[2])).map(|v| v.len()).unwrap_or(0) as i64),
        Err(e) => e,
    }
}

/// `HSCAN`: a compact hash in one reply (a cursor of 0), as Redis does it, else some `COUNT` fields.
pub fn hscan(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let at = match cursor(&a[2]) {
        Ok(n) => n,
        Err(e) => return e,
    };
    let o = match scan_opts(&a[3..], "hscan") {
        Ok(o) => o,
        Err(e) => return e,
    };
    match c.hash_of(&a[1]) {
        Ok(h) => {
            let (mut out, mut work, mut room) = (Vec::new(), glob::Work::default(), super::Room::new());
            let (part, next) = h.map_or((0..0, 0), |h| super::scan_part(at, h.map().len(), o.count, h.packed));
            for (k, v) in h
                .into_iter()
                .flat_map(|h| part.clone().filter_map(|i| h.map().get_index(i)))
            {
                if o.pattern.as_ref().map(|p| work.matches(p, k)).unwrap_or(true) {
                    for x in [Some(k), Some(v).filter(|_| !o.novalues)].into_iter().flatten() {
                        match room.copy(x) {
                            Ok(x) => out.push(x),
                            Err(e) => return e,
                        }
                    }
                }
            }
            if let Err(e) = work.done() {
                return e;
            }
            Reply::Array(vec![Reply::str(&next.to_string()), Reply::Array(out)])
        }
        Err(e) => e,
    }
}

pub fn hrandfield(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (count, withvalues) = match a.len() {
        2 => (None, false),
        3 => match int(&a[2]) {
            Ok(n) => (Some(n), false),
            Err(e) => return e,
        },
        4 if super::eq(&a[3], "withvalues") => match int(&a[2]) {
            Ok(n) => (Some(n), true),
            Err(e) => return e,
        },
        _ => return super::syntax(),
    };
    if let Some(n) = count {
        if n == i64::MIN || (withvalues && n.unsigned_abs() > (i64::MAX / 2) as u64) {
            return Reply::err("ERR value is out of range");
        }
    }
    let v3 = c.v3;
    let h = match c.hash_of(&a[1]) {
        Ok(Some(h)) => h,
        Ok(None) => {
            return if count.is_some() {
                Reply::Array(vec![])
            } else {
                Reply::Nil
            }
        }
        Err(e) => return e,
    };
    let n = h.map().len();
    let pick = |i: usize| h.map().get_index(i).map(|(k, v)| (k.clone(), v.clone()));
    let Some(count) = count else {
        return Reply::opt(pick(crate::rand_below(n)).map(|(k, _)| k));
    };
    let mut idx: Vec<usize> = if count >= 0 {
        crate::sample(n, count as usize)
    } else {
        let one = || {
            let i = crate::rand_below(n);
            let (k, v) = h.map().get_index(i)?;
            Some((i, k.len() + if withvalues { v.len() + 32 } else { 0 }))
        };
        match super::picks(count.unsigned_abs(), one) {
            Ok(v) => v,
            Err(e) => return e,
        }
    };
    if count >= 0 {
        idx.sort_unstable();
    }
    let (mut out, mut room) = (Vec::new(), super::Room::new());
    for i in idx {
        if let Some((k, v)) = h.map().get_index(i) {
            if let Err(e) = room.many(2, k.len() + if withvalues { v.len() } else { 0 }) {
                return e;
            }
        }
        if let Some((k, v)) = pick(i) {
            if withvalues && v3 {
                out.push(Reply::Array(vec![Reply::Bulk(k), Reply::Bulk(v)]));
            } else {
                out.push(Reply::Bulk(k));
                if withvalues {
                    out.push(Reply::Bulk(v));
                }
            }
        }
    }
    Reply::Array(out)
}
