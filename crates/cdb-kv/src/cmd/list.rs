//! Lists, and the blocking pops that make them queues.
use super::{count, eq, int, syntax};
use crate::ctx::{note, wrongtype, Ctx};
use crate::num::parse_f64;
use crate::resp::Reply;
use crate::types::{Bytes, Value};
use std::collections::VecDeque;

fn push(c: &mut Ctx, a: &[Bytes], left: bool, only_existing: bool) -> Reply {
    if only_existing {
        match c.list_of(&a[1]) {
            Ok(None) => return Reply::Int(0),
            Err(e) => return e,
            _ => {}
        }
    }
    match c.list_mut(&a[1], true) {
        Ok(Some(l)) => {
            for v in &a[2..] {
                if left {
                    l.push_front(v.clone());
                } else {
                    l.push_back(v.clone());
                }
            }
            let n = l.len();
            c.notify(note::LIST, if left { "lpush" } else { "rpush" }, &a[1]);
            Reply::Int(n as i64)
        }
        Ok(None) => Reply::Int(0),
        Err(e) => e,
    }
}

pub fn lpush(c: &mut Ctx, a: &[Bytes]) -> Reply {
    push(c, a, true, false)
}
pub fn rpush(c: &mut Ctx, a: &[Bytes]) -> Reply {
    push(c, a, false, false)
}
pub fn lpushx(c: &mut Ctx, a: &[Bytes]) -> Reply {
    push(c, a, true, true)
}
pub fn rpushx(c: &mut Ctx, a: &[Bytes]) -> Reply {
    push(c, a, false, true)
}

fn pop(c: &mut Ctx, a: &[Bytes], left: bool) -> Reply {
    let n = match a.len() {
        2 => None,
        3 => match count(&a[2]) {
            Ok(n) => Some(n),
            Err(e) => return e,
        },
        _ => return super::wrong_args(if left { "lpop" } else { "rpop" }),
    };
    match c.list_of(&a[1]) {
        Ok(None) => return if n.is_some() { Reply::NilArray } else { Reply::Nil },
        Err(e) => return e,
        _ => {}
    }
    let Ok(Some(l)) = c.list_mut(&a[1], false) else {
        return Reply::Nil;
    };
    let k = n.unwrap_or(1).min(l.len());
    let mut out = Vec::with_capacity(k);
    for _ in 0..k {
        if let Some(v) = if left { l.pop_front() } else { l.pop_back() } {
            out.push(v);
        }
    }
    if !out.is_empty() {
        c.notify(note::LIST, if left { "lpop" } else { "rpop" }, &a[1]);
    }
    match n {
        None => Reply::opt(out.pop()),
        Some(_) => Reply::bulks(out),
    }
}

pub fn lpop(c: &mut Ctx, a: &[Bytes]) -> Reply {
    pop(c, a, true)
}
pub fn rpop(c: &mut Ctx, a: &[Bytes]) -> Reply {
    pop(c, a, false)
}

pub fn llen(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.list_of(&a[1]) {
        Ok(l) => Reply::Int(l.map(|l| l.len()).unwrap_or(0) as i64),
        Err(e) => e,
    }
}

pub fn lrange(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (Ok(s), Ok(e)) = (int(&a[2]), int(&a[3])) else {
        return super::not_int();
    };
    match c.list_of(&a[1]) {
        Ok(Some(l)) => match super::range(s, e, l.len()) {
            Some((s, e)) => Reply::bulks(l.range(s..=e).cloned().collect::<Vec<_>>()),
            None => Reply::Array(vec![]),
        },
        Ok(None) => Reply::Array(vec![]),
        Err(e) => e,
    }
}

fn index(i: i64, len: usize) -> Option<usize> {
    let i = if i < 0 { len as i64 + i } else { i };
    (i >= 0 && (i as usize) < len).then_some(i as usize)
}

pub fn lindex(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let i = match int(&a[2]) {
        Ok(i) => i,
        Err(e) => return e,
    };
    match c.list_of(&a[1]) {
        Ok(Some(l)) => Reply::opt(index(i, l.len()).and_then(|i| l.get(i).cloned())),
        Ok(None) => Reply::Nil,
        Err(e) => e,
    }
}

pub fn lset(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let i = match int(&a[2]) {
        Ok(i) => i,
        Err(e) => return e,
    };
    let len = match c.list_of(&a[1]) {
        Ok(Some(l)) => l.len(),
        Ok(None) => return Reply::err("ERR no such key"),
        Err(e) => return e,
    };
    let Some(i) = index(i, len) else {
        return Reply::err("ERR index out of range");
    };
    if let Ok(Some(l)) = c.list_mut(&a[1], false) {
        // (Redis checks the listpack limit as if the value were appended, before it replaces)
        if !l.quick {
            let (sz, count) = crate::types::limits::list_node_limit();
            let bytes = l.lp_bytes() + a[3].len();
            l.quick = match sz {
                Some(s) => bytes > s,
                None => bytes > 8192 || l.len() + 1 > count,
            };
        }
        l[i] = a[3].clone();
    }
    c.notify(note::LIST, "lset", &a[1]);
    Reply::Ok
}

pub fn lrem(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let n = match int(&a[2]) {
        Ok(n) => n,
        Err(e) => return e,
    };
    match c.list_of(&a[1]) {
        Ok(Some(l)) if l.contains(&a[3]) => {}
        Ok(_) => return Reply::Int(0),
        Err(e) => return e,
    }
    let Ok(Some(l)) = c.list_mut(&a[1], false) else {
        return Reply::Int(0);
    };
    let limit = if n == 0 { usize::MAX } else { n.unsigned_abs() as usize };
    let mut removed = 0;
    let v: Vec<Bytes> = l.drain(..).collect();
    let keep: VecDeque<Bytes> = if n >= 0 {
        v.into_iter()
            .filter(|x| {
                if removed < limit && x == &a[3] {
                    removed += 1;
                    false
                } else {
                    true
                }
            })
            .collect()
    } else {
        let mut k: Vec<Bytes> = v
            .into_iter()
            .rev()
            .filter(|x| {
                if removed < limit && x == &a[3] {
                    removed += 1;
                    false
                } else {
                    true
                }
            })
            .collect();
        k.reverse();
        k.into()
    };
    l.v = keep;
    if removed > 0 {
        c.notify(note::LIST, "lrem", &a[1]);
    }
    Reply::Int(removed as i64)
}

pub fn ltrim(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (Ok(s), Ok(e)) = (int(&a[2]), int(&a[3])) else {
        return super::not_int();
    };
    match c.list_of(&a[1]) {
        Ok(None) => return Reply::Ok,
        Err(e) => return e,
        _ => {}
    }
    let Ok(Some(l)) = c.list_mut(&a[1], false) else {
        return Reply::Ok;
    };
    match super::range(s, e, l.len()) {
        Some((s, e)) => {
            l.truncate(e + 1);
            l.drain(..s);
        }
        None => l.clear(),
    }
    c.notify(note::LIST, "ltrim", &a[1]);
    Reply::Ok
}

pub fn linsert(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let before = if eq(&a[2], "before") {
        true
    } else if eq(&a[2], "after") {
        false
    } else {
        return syntax();
    };
    let pos = match c.list_of(&a[1]) {
        Ok(Some(l)) => l.iter().position(|x| x == &a[3]),
        Ok(None) => return Reply::Int(0),
        Err(e) => return e,
    };
    let Some(p) = pos else { return Reply::Int(-1) };
    let Ok(Some(l)) = c.list_mut(&a[1], false) else {
        return Reply::Int(0);
    };
    l.insert(if before { p } else { p + 1 }, a[4].clone());
    let n = l.len();
    c.notify(note::LIST, "linsert", &a[1]);
    Reply::Int(n as i64)
}

pub fn lpos(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (mut rank, mut cnt, mut maxlen) = (1i64, None, 0usize);
    let mut i = 3;
    while i < a.len() {
        if i + 1 >= a.len() {
            return syntax();
        }
        let v = match int(&a[i + 1]) {
            Ok(v) => v,
            Err(e) => return e,
        };
        if eq(&a[i], "rank") {
            if v == 0 {
                return Reply::err("ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list");
            }
            if v == i64::MIN {
                return Reply::err("ERR value is out of range");
            }
            rank = v;
        } else if eq(&a[i], "count") {
            if v < 0 {
                return Reply::err("ERR COUNT can't be negative");
            }
            cnt = Some(v as usize);
        } else if eq(&a[i], "maxlen") {
            if v < 0 {
                return Reply::err("ERR MAXLEN can't be negative");
            }
            maxlen = v as usize;
        } else {
            return syntax();
        }
        i += 2;
    }
    let l = match c.list_of(&a[1]) {
        Ok(Some(l)) => l,
        Ok(None) => {
            return if cnt.is_some() {
                Reply::Array(vec![])
            } else {
                Reply::Nil
            }
        }
        Err(e) => return e,
    };
    let len = l.len();
    let want = match cnt {
        Some(0) => usize::MAX,
        Some(n) => n,
        None => 1,
    };
    let mut skip = rank.unsigned_abs() as usize - 1;
    let mut out = Vec::new();
    let idx: Box<dyn Iterator<Item = usize>> = if rank > 0 {
        Box::new(0..len)
    } else {
        Box::new((0..len).rev())
    };
    for (seen, i) in idx.enumerate() {
        if maxlen > 0 && seen >= maxlen {
            break;
        }
        if l[i] == a[2] {
            if skip > 0 {
                skip -= 1;
                continue;
            }
            out.push(Reply::Int(i as i64));
            if out.len() >= want {
                break;
            }
        }
    }
    match cnt {
        Some(_) => Reply::Array(out),
        None => out.pop().unwrap_or(Reply::Nil),
    }
}

fn side(b: &[u8]) -> Option<bool> {
    if eq(b, "left") {
        Some(true)
    } else if eq(b, "right") {
        Some(false)
    } else {
        None
    }
}

/// Moves one element; None when `src` is empty. Records the move as LMOVE in the journal.
fn move_one(c: &mut Ctx, src: &Bytes, dst: &Bytes, from_left: bool, to_left: bool) -> Result<Option<Bytes>, Reply> {
    match c.list_of(src)? {
        Some(l) if !l.is_empty() => {}
        _ => return Ok(None),
    }
    if let Some(false) = c.peek(dst).map(|e| matches!(&*e.val, Value::List(_))) {
        return Err(wrongtype());
    }
    let v = match c.list_mut(src, false)? {
        Some(l) => {
            if from_left {
                l.pop_front()
            } else {
                l.pop_back()
            }
        }
        None => None,
    };
    let Some(v) = v else { return Ok(None) };
    c.notify(note::LIST, if from_left { "lpop" } else { "rpop" }, src);
    if let Some(l) = c.list_mut(dst, true)? {
        if to_left {
            l.push_front(v.clone());
        } else {
            l.push_back(v.clone());
        }
    }
    c.notify(note::LIST, if to_left { "lpush" } else { "rpush" }, dst);
    let w = |l: bool| if l { b"LEFT".to_vec() } else { b"RIGHT".to_vec() };
    c.journal(vec![
        b"LMOVE".to_vec(),
        src.clone(),
        dst.clone(),
        w(from_left),
        w(to_left),
    ]);
    Ok(Some(v))
}

pub fn lmove(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (Some(f), Some(t)) = (side(&a[3]), side(&a[4])) else {
        return syntax();
    };
    match move_one(c, &a[1], &a[2], f, t) {
        Ok(v) => {
            if v.is_none() {
                c.custom_journal = true;
            }
            Reply::opt(v)
        }
        Err(e) => e,
    }
}

pub fn rpoplpush(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match move_one(c, &a[1], &a[2], false, true) {
        Ok(v) => {
            if v.is_none() {
                c.custom_journal = true;
            }
            Reply::opt(v)
        }
        Err(e) => e,
    }
}

/// The timeout of a blocking command, in seconds (0: forever).
pub fn timeout(b: &[u8]) -> Result<f64, Reply> {
    // (strtold of Redis reads hexadecimal too)
    let hex = || {
        let t = std::str::from_utf8(b).ok()?;
        let h = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X"))?;
        u64::from_str_radix(h, 16).ok().map(|v| v as f64)
    };
    match parse_f64(b).or_else(hex) {
        Some(t) if t.is_nan() => Err(Reply::err("ERR timeout is not a float or out of range")),
        Some(t) if t < 0.0 => Err(Reply::err("ERR timeout is negative")),
        // (the deadline is now + timeout in ms, a long long)
        Some(t) if t * 1000.0 + crate::now_ms() as f64 >= i64::MAX as f64 => {
            Err(Reply::err("ERR timeout is out of range"))
        }
        Some(t) => Ok(t),
        None => Err(Reply::err("ERR timeout is not a float or out of range")),
    }
}

/// Whether this client may take from `key` now: blocked clients are served in the order they came.
fn turn(c: &Ctx, key: &[u8]) -> bool {
    c.no_block || c.kv.blk.first(key, c.client)
}

fn bpop(c: &mut Ctx, a: &[Bytes], left: bool) -> Reply {
    if let Err(e) = timeout(&a[a.len() - 1]) {
        return e;
    }
    for k in &a[1..a.len() - 1] {
        let may = turn(c, k);
        match c.list_of(k) {
            Ok(Some(l)) if !l.is_empty() && may => {}
            Ok(_) => continue,
            Err(e) => return e,
        }
        let v = match c.list_mut(k, false) {
            Ok(Some(l)) => {
                if left {
                    l.pop_front()
                } else {
                    l.pop_back()
                }
            }
            _ => None,
        };
        if let Some(v) = v {
            c.notify(note::LIST, if left { "lpop" } else { "rpop" }, k);
            c.journal(vec![if left { b"LPOP".to_vec() } else { b"RPOP".to_vec() }, k.clone()]);
            return Reply::Array(vec![Reply::Bulk(k.clone()), Reply::Bulk(v)]);
        }
    }
    c.custom_journal = true;
    if !c.no_block {
        c.would_block = true;
    }
    Reply::NilArray
}

pub fn blpop(c: &mut Ctx, a: &[Bytes]) -> Reply {
    bpop(c, a, true)
}
pub fn brpop(c: &mut Ctx, a: &[Bytes]) -> Reply {
    bpop(c, a, false)
}

fn bmove(c: &mut Ctx, src: &Bytes, dst: &Bytes, f: bool, t: bool, to: &[u8]) -> Reply {
    if let Err(e) = timeout(to) {
        return e;
    }
    if !turn(c, src) {
        c.custom_journal = true;
        c.would_block = !c.no_block;
        return Reply::Nil;
    }
    match move_one(c, src, dst, f, t) {
        Ok(Some(v)) => Reply::Bulk(v),
        Ok(None) => {
            c.custom_journal = true;
            c.would_block = !c.no_block;
            Reply::Nil
        }
        Err(e) => e,
    }
}

pub fn blmove(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (Some(f), Some(t)) = (side(&a[3]), side(&a[4])) else {
        return syntax();
    };
    bmove(c, &a[1], &a[2], f, t, &a[5])
}

pub fn brpoplpush(c: &mut Ctx, a: &[Bytes]) -> Reply {
    bmove(c, &a[1], &a[2], false, true, &a[3])
}
