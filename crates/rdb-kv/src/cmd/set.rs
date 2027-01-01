//! Sets.
use super::{count, cursor, eq, int, scan_opts, syntax};
use crate::ctx::{note, wrongtype, Ctx};
use crate::glob;
use crate::resp::Reply;
use crate::types::{Bytes, Set, Value};

/// Whether `test` holds for every member of `ms` against the set at `key`: a command that would change nothing takes no
/// value for writing (it would get a new version for WATCH, and a record).
fn all_of(c: &mut Ctx, key: &[u8], ms: &[Bytes], test: impl Fn(&Set, &Bytes) -> bool) -> bool {
    matches!(c.peek(key).map(|e| &*e.val), Some(Value::Set(s)) if ms.iter().all(|m| test(s, m)))
}

pub fn sadd(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if all_of(c, &a[1], &a[2..], |s, m| s.contains(m)) {
        return Reply::Int(0);
    }
    match c.set_mut(&a[1], true) {
        Ok(Some(s)) => {
            let n = a[2..].iter().filter(|m| s.insert((*m).clone())).count();
            if n > 0 {
                c.notify(note::SET, "sadd", &a[1]);
            }
            Reply::Int(n as i64)
        }
        Ok(None) => Reply::Int(0),
        Err(e) => e,
    }
}

pub fn srem(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if all_of(c, &a[1], &a[2..], |s, m| !s.contains(m)) {
        return Reply::Int(0);
    }
    match c.set_mut(&a[1], false) {
        Ok(Some(s)) => {
            let n = a[2..].iter().filter(|m| s.remove(m)).count();
            if n > 0 {
                c.notify(note::SET, "srem", &a[1]);
            }
            Reply::Int(n as i64)
        }
        Ok(None) => Reply::Int(0),
        Err(e) => e,
    }
}

pub fn smembers(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.set_of(&a[1]) {
        Ok(Some(s)) => whole(s),
        Ok(None) => Reply::Set(Vec::new()),
        Err(e) => e,
    }
}

/// All members as a reply, if they fit into one.
fn whole(s: &Set) -> Reply {
    match super::Room::new().many(s.all().len(), s.bytes()) {
        Ok(()) => Reply::Set(s.members().into_iter().map(Reply::Bulk).collect()),
        Err(e) => e,
    }
}

pub fn sismember(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.set_of(&a[1]) {
        Ok(s) => Reply::Int(s.map(|s| s.contains(&a[2])).unwrap_or(false) as i64),
        Err(e) => e,
    }
}

pub fn smismember(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.set_of(&a[1]) {
        Ok(s) => Reply::Array(
            a[2..]
                .iter()
                .map(|m| Reply::Int(s.map(|s| s.contains(m)).unwrap_or(false) as i64))
                .collect(),
        ),
        Err(e) => e,
    }
}

pub fn scard(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.set_of(&a[1]) {
        Ok(s) => Reply::Int(s.map(|s| s.all().len()).unwrap_or(0) as i64),
        Err(e) => e,
    }
}

pub fn spop(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let n = match a.len() {
        2 => None,
        3 => match count(&a[2]) {
            Ok(n) => Some(n),
            Err(e) => return e,
        },
        _ => return syntax(),
    };
    let mut room = super::Room::of_write(c);
    let s = match c.set_of(&a[1]) {
        Ok(Some(s)) => s,
        Ok(None) => return if n.is_some() { Reply::Set(vec![]) } else { Reply::Nil },
        Err(e) => return e,
    };
    let len = s.all().len();
    let want = n.unwrap_or(1).min(len);
    if want == 0 {
        c.custom_journal = true;
        return Reply::Set(vec![]);
    }
    // (the reply and the records are made before anything goes)
    let mut out = Vec::with_capacity(want);
    let mut recs = Vec::new();
    let mut large = None;
    {
        let mut pick = |i: usize| {
            let Some(m) = s.all().get_index(i).filter(|_| large.is_none()) else {
                return;
            };
            if let Err(e) = room.many(1, m.len()) {
                large = Some(e);
                return;
            }
            if out.len().is_multiple_of(10_000) {
                recs.push(vec![b"SREM".to_vec(), a[1].clone()]);
            }
            if let Some(r) = recs.last_mut() {
                r.push(m.clone());
            }
            out.push(Reply::Bulk(m.clone()));
        };
        if want < len / 4 {
            let mut had = std::collections::HashSet::new();
            while had.len() < want {
                let i = crate::rand_below(len);
                if had.insert(i) {
                    pick(i);
                }
            }
        } else {
            let mut all: Vec<usize> = (0..len).collect();
            for i in 0..want {
                let j = i + crate::rand_below(len - i);
                all.swap(i, j);
                pick(all[i]);
            }
        }
    }
    if let Some(e) = large {
        return e;
    }
    c.custom_journal = true;
    c.prepare(&a[1]);
    c.journals(recs);
    if let Ok(Some(s)) = c.set_mut(&a[1], false) {
        for m in &out {
            if let Reply::Bulk(m) = m {
                s.remove(m);
            }
        }
    }
    c.notify(note::SET, "spop", &a[1]);
    match n {
        None => out.pop().unwrap_or(Reply::Nil),
        Some(_) => Reply::Set(out),
    }
}

pub fn srandmember(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let n = match a.len() {
        2 => None,
        3 => match int(&a[2]) {
            Ok(n) => Some(n),
            Err(e) => return e,
        },
        _ => return syntax(),
    };
    if n == Some(i64::MIN) {
        return Reply::err("ERR value is out of range");
    }
    let s = match c.set_of(&a[1]) {
        Ok(Some(s)) => s,
        Ok(None) => return if n.is_some() { Reply::Array(vec![]) } else { Reply::Nil },
        Err(e) => return e,
    };
    let len = s.all().len();
    match n {
        None => Reply::opt(s.all().get_index(crate::rand_below(len)).cloned()),
        Some(n) if n >= 0 => {
            let idx = crate::sample(len, n as usize);
            let mut room = super::Room::new();
            super::array(
                idx.into_iter()
                    .filter_map(|i| s.all().get_index(i))
                    .map(|m| room.copy(m)),
            )
        }
        Some(n) => {
            let one = || {
                s.all()
                    .get_index(crate::rand_below(len))
                    .map(|m| (Reply::Bulk(m.clone()), m.len()))
            };
            super::picks(n.unsigned_abs(), one).map_or_else(|e| e, Reply::Array)
        }
    }
}

/// A set as it is in the store (not a copy).
struct SetRef(std::sync::Arc<Value>);

impl std::ops::Deref for SetRef {
    type Target = Set;
    fn deref(&self) -> &Set {
        match &*self.0 {
            Value::Set(s) => s,
            _ => unreachable!("only sets are put here"),
        }
    }
}

/// The sets under `keys`, in order; None stands for a missing key. Stops at the first key of another type.
fn sets(c: &mut Ctx, keys: &[Bytes]) -> Result<Vec<Option<SetRef>>, Reply> {
    let mut v = Vec::new();
    for k in keys {
        match c.shared(k) {
            None => v.push(None),
            Some(x) if matches!(&*x, Value::Set(_)) => v.push(Some(SetRef(x))),
            Some(_) => return Err(wrongtype()),
        }
    }
    Ok(v)
}

/// The names without those that came before: a set named again adds nothing to a union, an intersection or what a
/// difference takes away, and a million names of one large set are a million times the work.
pub(super) fn once(keys: &[Bytes]) -> Vec<Bytes> {
    let mut seen = std::collections::HashSet::with_capacity(keys.len());
    keys.iter().filter(|k| seen.insert(*k)).cloned().collect()
}

/// Gives the members of the intersection to `f` until it says no. (Those of integers only are in no order.)
fn each_common(c: &mut Ctx, keys: &[Bytes], mut f: impl FnMut(&Bytes) -> bool) -> Result<(), Reply> {
    let keys = &once(keys);
    // (a missing key: the result is empty, but the types of the other keys are still checked)
    let Some(mut v) = sets(c, keys)?.into_iter().collect::<Option<Vec<_>>>() else {
        return Ok(());
    };
    v.sort_by_key(|s| s.all().len());
    if let Some((first, rest)) = v.split_first() {
        for m in first.all() {
            if rest.iter().all(|s| s.contains(m)) && !f(m) {
                break;
            }
        }
    }
    Ok(())
}

fn inter(c: &mut Ctx, keys: &[Bytes]) -> Result<Set, Reply> {
    let mut out = Set::new();
    each_common(c, keys, |m| {
        out.insert(m.clone());
        true
    })?;
    Ok(out)
}

fn union(c: &mut Ctx, keys: &[Bytes]) -> Result<Set, Reply> {
    let mut out = Set::new();
    for s in sets(c, &once(keys))?.into_iter().flatten() {
        for m in s.members() {
            out.insert(m);
        }
    }
    Ok(out)
}

fn diff(c: &mut Ctx, keys: &[Bytes]) -> Result<Set, Reply> {
    // (the first may well be named again: then nothing is left)
    let mut names = keys[..1].to_vec();
    names.extend(once(&keys[1..]));
    let v = sets(c, &names)?;
    let mut out = Set::new();
    if let Some(Some(first)) = v.first() {
        for m in first.members() {
            if !v[1..].iter().flatten().any(|s| s.contains(&m)) {
                out.insert(m);
            }
        }
    }
    Ok(out)
}

fn reply_set(r: Result<Set, Reply>) -> Reply {
    match r {
        Ok(s) => whole(&s),
        Err(e) => e,
    }
}

pub fn sinter(c: &mut Ctx, a: &[Bytes]) -> Reply {
    reply_set(inter(c, &a[1..]))
}

pub fn sunion(c: &mut Ctx, a: &[Bytes]) -> Reply {
    reply_set(union(c, &a[1..]))
}

pub fn sdiff(c: &mut Ctx, a: &[Bytes]) -> Reply {
    reply_set(diff(c, &a[1..]))
}

fn store(c: &mut Ctx, dst: &Bytes, r: Result<Set, Reply>, event: &'static str) -> Reply {
    match r {
        Ok(s) => {
            let n = s.all().len();
            if n == 0 {
                if c.del(dst) {
                    c.notify(note::GENERIC, "del", dst);
                }
            } else {
                c.put(dst, Value::Set(s), 0);
                c.notify(note::SET, event, dst);
            }
            Reply::Int(n as i64)
        }
        Err(e) => e,
    }
}

pub fn sinterstore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let r = inter(c, &a[2..]);
    store(c, &a[1], r, "sinterstore")
}

pub fn sunionstore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let r = union(c, &a[2..]);
    store(c, &a[1], r, "sunionstore")
}

pub fn sdiffstore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let r = diff(c, &a[2..]);
    store(c, &a[1], r, "sdiffstore")
}

pub fn sintercard(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let n = match int(&a[1]) {
        Ok(n) if n <= 0 => return Reply::err("ERR numkeys should be greater than 0"),
        Ok(n) => n as usize,
        Err(_) => return Reply::err("ERR numkeys should be greater than 0"),
    };
    if n > a.len() - 2 {
        return Reply::err("ERR Number of keys can't be greater than number of args");
    }
    let mut limit = 0usize;
    let rest = &a[2 + n..];
    if !rest.is_empty() {
        if rest.len() != 2 || !eq(&rest[0], "limit") {
            return syntax();
        }
        limit = match count(&rest[1]) {
            Ok(l) => l,
            Err(_) => return Reply::err("ERR LIMIT can't be negative"),
        };
    }
    let mut found = 0;
    let all = each_common(c, &a[2..2 + n], |_| {
        found += 1;
        found as usize != limit
    });
    all.map_or_else(|e| e, |()| Reply::Int(found))
}

pub fn smove(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (src, dst, m) = (&a[1], &a[2], &a[3]);
    let has = match c.set_of(src) {
        Ok(Some(s)) => s.contains(m),
        Ok(None) => return Reply::Int(0),
        Err(e) => return e,
    };
    let in_dst = match c.set_of(dst) {
        Ok(d) => d.is_some_and(|d| d.contains(m)),
        Err(e) => return e,
    };
    if src == dst || !has {
        return Reply::Int(has as i64);
    }
    if !in_dst {
        c.prepare(dst);
    }
    if let Ok(Some(s)) = c.set_mut(src, false) {
        s.remove(m);
    }
    c.notify(note::SET, "srem", src);
    // (already in the destination: it is not touched, as in Redis; WATCH on it does not fire)
    if in_dst {
        return Reply::Int(1);
    }
    if let Ok(Some(s)) = c.set_mut(dst, true) {
        s.insert(m.clone());
    }
    c.notify(note::SET, "sadd", dst);
    Reply::Int(1)
}

pub fn sscan(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let at = match cursor(&a[2]) {
        Ok(n) => n,
        Err(e) => return e,
    };
    let o = match scan_opts(&a[3..], "sscan") {
        Ok(o) => o,
        Err(e) => return e,
    };
    match c.set_of(&a[1]) {
        Ok(s) => {
            let (all, next) = match s {
                Some(s) if s.ints || s.packed => (s.members(), 0),
                Some(s) => {
                    let (part, next) = super::scan_part(at, s.all().len(), o.count, false);
                    (part.filter_map(|i| s.all().get_index(i).cloned()).collect(), next)
                }
                None => (Vec::new(), 0),
            };
            let (mut work, mut room) = (glob::Work::default(), super::Room::new());
            let v = super::array(
                all.into_iter()
                    .filter(|m| o.pattern.as_ref().map(|p| work.matches(p, m)).unwrap_or(true))
                    .map(|m| room.fit(Reply::Bulk(m))),
            );
            if let Err(e) = work.done() {
                return e;
            }
            match v.is_err() {
                true => v,
                false => Reply::Array(vec![Reply::str(&next.to_string()), v]),
            }
        }
        Err(e) => e,
    }
}
