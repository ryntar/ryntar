//! Sorted sets over several keys (union, intersection, difference, stores, multi-key pops), list multi-key pops
//! and LCS.
use super::zset::pairs;
use super::{eq, float, int, syntax};
use crate::block::Line;
use crate::ctx::{note, wrongtype, Ctx};
use crate::resp::Reply;
use crate::types::{Bytes, Value, ZSet};
use std::collections::HashMap;

/// A key and what was popped from it.
type Popped<T> = Option<(Bytes, Vec<T>)>;

/// Members and scores of a sorted set or a set (score 1) under `key`.
fn members(c: &mut Ctx, key: &[u8]) -> Result<Option<Members>, Reply> {
    match c.shared(key) {
        None => Ok(None),
        Some(x) if matches!(&*x, Value::ZSet(_) | Value::Set(_)) => Ok(Some(Members(x))),
        Some(_) => Err(wrongtype()),
    }
}

/// A sorted set or a set as it is in the store (not a copy).
struct Members(std::sync::Arc<Value>);

impl Members {
    fn len(&self) -> usize {
        match &*self.0 {
            Value::ZSet(z) => z.len(),
            Value::Set(s) => s.all().len(),
            _ => 0,
        }
    }
    fn iter(&self) -> Box<dyn Iterator<Item = (&Bytes, f64)> + '_> {
        match &*self.0 {
            Value::ZSet(z) => Box::new(z.iter()),
            Value::Set(s) => Box::new(s.all().iter().map(|m| (m, 1.0))),
            _ => Box::new(std::iter::empty()),
        }
    }
    fn score(&self, m: &[u8]) -> Option<f64> {
        match &*self.0 {
            Value::ZSet(z) => z.score(m),
            Value::Set(s) => s.contains(m).then_some(1.0),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Op {
    Union,
    Inter,
    Diff,
}

#[derive(Clone, Copy)]
enum Agg {
    Sum,
    Min,
    Max,
}

fn agg(a: Agg, x: f64, y: f64) -> f64 {
    match a {
        Agg::Sum => {
            let s = x + y;
            // (inf + -inf is 0, as in Redis)
            if s.is_nan() {
                0.0
            } else {
                s
            }
        }
        // (of the two zeros the first, as in Redis)
        Agg::Min if y < x => y,
        Agg::Max if y > x => y,
        Agg::Min | Agg::Max => x,
    }
}

fn weighted(s: f64, w: f64) -> f64 {
    let v = s * w;
    if v.is_nan() {
        0.0
    } else {
        v
    }
}

struct Parsed {
    keys: Vec<Bytes>,
    weights: Vec<f64>,
    agg: Agg,
    withscores: bool,
}

/// `numkeys key... [WEIGHTS w...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]` from `a[at]` on.
fn parse(a: &[Bytes], at: usize, op: Op, store: bool, name: &str) -> Result<Parsed, Reply> {
    let n = match int(&a[at]) {
        Ok(n) => n,
        Err(_) => return Err(Reply::err("ERR numkeys should be greater than 0")),
    };
    if n < 1 {
        return Err(Reply::err(format!(
            "ERR at least 1 input key is needed for '{name}' command"
        )));
    }
    let n = n as usize;
    if at + 1 + n > a.len() {
        return Err(syntax());
    }
    let keys = a[at + 1..at + 1 + n].to_vec();
    let mut p = Parsed {
        keys,
        weights: vec![1.0; n],
        agg: Agg::Sum,
        withscores: false,
    };
    let mut i = at + 1 + n;
    while i < a.len() {
        let o = &a[i];
        if op != Op::Diff && eq(o, "weights") && i + n < a.len() {
            for j in 0..n {
                match float(&a[i + 1 + j]) {
                    Ok(w) => p.weights[j] = w,
                    Err(_) => return Err(Reply::err("ERR weight value is not a float")),
                }
            }
            i += n + 1;
        } else if op != Op::Diff && eq(o, "aggregate") && i + 1 < a.len() {
            let v = &a[i + 1];
            p.agg = if eq(v, "sum") {
                Agg::Sum
            } else if eq(v, "min") {
                Agg::Min
            } else if eq(v, "max") {
                Agg::Max
            } else {
                return Err(syntax());
            };
            i += 2;
        } else if !store && eq(o, "withscores") {
            p.withscores = true;
            i += 1;
        } else {
            return Err(syntax());
        }
    }
    Ok(p)
}

impl Parsed {
    /// Puts the keys in the order of their sizes, in which Redis adds the scores up: another order may give another last
    /// digit. Whether that changed anything.
    fn by_size(&mut self, c: &mut Ctx, op: Op) -> bool {
        // (a record has them in the order they were added up in; a difference adds nothing)
        if op == Op::Diff || crate::num::of_record() {
            return false;
        }
        let len = |v: &Value| match v {
            Value::ZSet(z) => z.len(),
            Value::Set(s) => s.all().len(),
            _ => 0,
        };
        let size: Vec<usize> = (self.keys.iter())
            .map(|k| c.peek(k).map_or(0, |e| len(&e.val)))
            .collect();
        if size.is_sorted() {
            return false;
        }
        let mut order: Vec<usize> = (0..size.len()).collect();
        order.sort_by_key(|&i| size[i]);
        self.keys = order.iter().map(|&i| std::mem::take(&mut self.keys[i])).collect();
        self.weights = order.iter().map(|&i| self.weights[i]).collect();
        true
    }

    /// The command that stores this under `dst`.
    fn record(&self, name: &[u8], dst: &Bytes) -> Vec<Bytes> {
        let mut rec = vec![name.to_vec(), dst.clone(), self.keys.len().to_string().into_bytes()];
        rec.extend(self.keys.iter().cloned());
        rec.push(b"WEIGHTS".to_vec());
        rec.extend(self.weights.iter().map(|w| crate::num::fmt_f64(*w).into_bytes()));
        let agg: &[u8] = match self.agg {
            Agg::Sum => b"SUM",
            Agg::Min => b"MIN",
            Agg::Max => b"MAX",
        };
        rec.extend([b"AGGREGATE".to_vec(), agg.to_vec()]);
        rec
    }

    /// Leaves out the keys named again that cannot change the result: a million names of one large set are a million
    /// times the work. (With SUM each of them counts, as in Redis.)
    fn once(&mut self, op: Op) {
        // (of a difference the first is another thing than the rest)
        let from = usize::from(op == Op::Diff);
        if op != Op::Diff && matches!(self.agg, Agg::Sum) || self.keys.len() < from + 2 {
            return;
        }
        let mut seen = std::collections::HashSet::new();
        let pairs = std::mem::take(&mut self.keys)
            .into_iter()
            .zip(std::mem::take(&mut self.weights))
            .enumerate();
        for (i, (k, w)) in pairs {
            if i < from || seen.insert((k.clone(), w.to_bits())) {
                self.keys.push(k);
                self.weights.push(w);
            }
        }
    }
}

/// `limit`: an intersection stops at that many members (0: none).
fn compute(c: &mut Ctx, p: &Parsed, op: Op, limit: usize) -> Result<Vec<(Bytes, f64)>, Reply> {
    let mut inputs = Vec::with_capacity(p.keys.len());
    for k in &p.keys {
        inputs.push(members(c, k)?);
    }
    // (a set named again is gone through again, as each mention counts: Redis does so for hours if it has to, and nobody
    // needs it)
    const MOST_AGAIN: usize = 1 << 26;
    let mut seen = std::collections::HashSet::new();
    let smallest = inputs
        .iter()
        .map(|s| s.as_ref().map_or(0, Members::len))
        .min()
        .unwrap_or(0);
    let again: usize = (p.keys.iter().zip(&inputs))
        .filter(|(k, _)| !seen.insert(*k))
        .map(|(_, s)| {
            if op == Op::Union {
                s.as_ref().map_or(0, Members::len)
            } else {
                smallest
            }
        })
        .fold(0, usize::saturating_add);
    if op != Op::Diff && again > MOST_AGAIN && !c.loading && !c.fed {
        return Err(Reply::err("ERR the same large keys are named too many times"));
    }
    let mut out: HashMap<Bytes, f64> = HashMap::new();
    match op {
        Op::Union => {
            for (j, set) in inputs.iter().enumerate() {
                for (m, s) in set.iter().flat_map(Members::iter) {
                    let v = weighted(s, p.weights[j]);
                    out.entry(m.clone()).and_modify(|x| *x = agg(p.agg, *x, v)).or_insert(v);
                }
            }
        }
        Op::Inter => {
            let Some(all) = inputs.iter().map(Option::as_ref).collect::<Option<Vec<_>>>() else {
                return Ok(vec![]);
            };
            // (the smallest input is walked; the scores are put together in the order of the keys)
            let Some(small) = all.iter().min_by_key(|s| s.len()) else {
                return Ok(vec![]);
            };
            for (m, _) in small.iter() {
                let mut v = None;
                for (s, w) in all.iter().zip(&p.weights) {
                    let Some(x) = s.score(m).map(|x| weighted(x, *w)) else {
                        v = None;
                        break;
                    };
                    v = Some(v.map_or(x, |v| agg(p.agg, v, x)));
                }
                if let Some(v) = v {
                    out.insert(m.clone(), v);
                }
                if limit > 0 && out.len() == limit {
                    break;
                }
            }
        }
        Op::Diff => {
            let Some(first) = &inputs[0] else { return Ok(vec![]) };
            for (m, s) in first.iter() {
                if !inputs[1..].iter().flatten().any(|r| r.score(m).is_some()) {
                    out.insert(m.clone(), s);
                }
            }
        }
    }
    let mut v: Vec<(Bytes, f64)> = out.into_iter().collect();
    // (-0 and 0 are one score)
    for x in v.iter_mut() {
        if x.1 == 0.0 {
            x.1 = 0.0;
        }
    }
    v.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    Ok(v)
}

pub(crate) fn store(c: &mut Ctx, dst: &[u8], items: Vec<(Bytes, f64)>, event: &'static str) -> Reply {
    let n = items.len();
    if n == 0 {
        if c.del(dst) {
            c.notify(note::GENERIC, "del", dst);
        }
        return Reply::Int(0);
    }
    let mut z = ZSet::default();
    for (m, s) in items {
        z.insert(m, s);
    }
    c.put(dst, Value::ZSet(z), 0);
    c.notify(note::ZSET, event, dst);
    Reply::Int(n as i64)
}

fn read_op(c: &mut Ctx, a: &[Bytes], op: Op, name: &str) -> Reply {
    let p = match parse(a, 1, op, false, name) {
        Ok(mut p) => {
            p.once(op);
            p.by_size(c, op);
            p
        }
        Err(e) => return e,
    };
    let v3 = c.v3;
    match compute(c, &p, op, 0) {
        Ok(v) => pairs(v, p.withscores, v3),
        Err(e) => e,
    }
}

fn store_op(c: &mut Ctx, a: &[Bytes], op: Op, name: &str, event: &'static str) -> Reply {
    let (p, moved) = match parse(a, 2, op, true, name) {
        Ok(mut p) => {
            p.once(op);
            let moved = p.by_size(c, op);
            (p, moved)
        }
        Err(e) => return e,
    };
    match compute(c, &p, op, 0) {
        Ok(v) => {
            if moved && !(v.is_empty() && !c.exists(&a[1])) {
                // (whoever reads the record adds up in the order of its keys)
                c.journals(vec![p.record(&a[0], &a[1])]);
            }
            store(c, &a[1], v, event)
        }
        Err(e) => e,
    }
}

pub fn zunion(c: &mut Ctx, a: &[Bytes]) -> Reply {
    read_op(c, a, Op::Union, "zunion")
}
pub fn zinter(c: &mut Ctx, a: &[Bytes]) -> Reply {
    read_op(c, a, Op::Inter, "zinter")
}
pub fn zdiff(c: &mut Ctx, a: &[Bytes]) -> Reply {
    read_op(c, a, Op::Diff, "zdiff")
}
pub fn zunionstore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    store_op(c, a, Op::Union, "zunionstore", "zunionstore")
}
pub fn zinterstore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    store_op(c, a, Op::Inter, "zinterstore", "zinterstore")
}
pub fn zdiffstore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    store_op(c, a, Op::Diff, "zdiffstore", "zdiffstore")
}

pub fn zintercard(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let n = match int(&a[1]) {
        Ok(n) if n >= 1 => n as usize,
        Ok(_) => return Reply::err("ERR at least 1 input key is needed for 'zintercard' command"),
        Err(_) => return Reply::err("ERR numkeys should be greater than 0"),
    };
    if 2 + n > a.len() {
        return syntax();
    }
    let mut limit = 0usize;
    let mut i = 2 + n;
    while i < a.len() {
        if eq(&a[i], "limit") && i + 1 < a.len() {
            match int(&a[i + 1]) {
                Ok(l) if l >= 0 => limit = l as usize,
                _ => return Reply::err("ERR LIMIT can't be negative"),
            }
            i += 2;
        } else {
            return syntax();
        }
    }
    let mut p = Parsed {
        keys: a[2..2 + n].to_vec(),
        weights: vec![1.0; n],
        // (no score is asked for)
        agg: Agg::Max,
        withscores: false,
    };
    p.once(Op::Inter);
    match compute(c, &p, Op::Inter, limit) {
        Ok(v) => Reply::Int(v.len() as i64),
        Err(e) => e,
    }
}

/// ZRANGESTORE: the range of ZRANGE, stored.
pub fn zrangestore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let mut argv = vec![b"zrange".to_vec(), a[2].clone(), a[3].clone(), a[4].clone()];
    for o in &a[5..] {
        if eq(o, "withscores") {
            return syntax();
        }
        argv.push(o.clone());
    }
    // (the range is read with scores; the reply form of ZRANGE is not used)
    argv.push(b"withscores".to_vec());
    let v3 = std::mem::replace(&mut c.v3, false);
    let bylex = a[5..].iter().any(|o| eq(o, "bylex"));
    let items: Vec<(Bytes, f64)> = if bylex {
        argv.pop();
        let r = super::zset::zrange(c, &argv);
        c.v3 = v3;
        let Reply::Array(ms) = r else { return r };
        let mut out = Vec::new();
        for m in ms {
            if let Reply::Bulk(m) = m {
                let e = c.peek(&a[2]).map(|e| &*e.val);
                let s = e.and_then(|v| if let Value::ZSet(z) = v { z.score(&m) } else { None });
                out.push((m, s.unwrap_or(0.0)));
            }
        }
        out
    } else {
        let r = super::zset::zrange(c, &argv);
        c.v3 = v3;
        let Reply::Array(v) = r else { return r };
        v.chunks(2)
            .filter_map(|p| match (&p[0], p.get(1)) {
                (Reply::Bulk(m), Some(Reply::Double(s))) => Some((m.clone(), *s)),
                _ => None,
            })
            .collect()
    };
    store(c, &a[1], items, "zrangestore")
}

pub fn zrandmember(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (n, withscores) = match a.len() {
        2 => (None, false),
        3 => match int(&a[2]) {
            Ok(n) => (Some(n), false),
            Err(e) => return e,
        },
        4 if eq(&a[3], "withscores") => match int(&a[2]) {
            Ok(n) => (Some(n), true),
            Err(e) => return e,
        },
        _ => return syntax(),
    };
    if let Some(n) = n {
        if n == i64::MIN || (withscores && n.unsigned_abs() > (i64::MAX / 2) as u64) {
            return Reply::err("ERR value is out of range");
        }
    }
    let v3 = c.v3;
    let z = match c.zset_of(&a[1]) {
        Ok(Some(z)) => z,
        Ok(None) => return if n.is_some() { Reply::Array(vec![]) } else { Reply::Nil },
        Err(e) => return e,
    };
    let len = z.len();
    let many = n.is_some_and(|n| n.unsigned_abs() > 16);
    let places = many.then(|| z.by_score.places());
    let pick = |i: usize| {
        let x = match &places {
            Some(p) => p.at(i),
            None => z.by_score.at(i),
        };
        x.map(|(s, m)| (m.clone(), s.0))
    };
    match n {
        None => Reply::opt(pick(crate::rand_below(len)).map(|x| x.0)),
        Some(n) if n >= 0 => {
            let idx = crate::sample(len, n as usize);
            pairs(idx.into_iter().filter_map(pick).collect(), withscores, v3)
        }
        Some(n) => {
            let one = || {
                pick(crate::rand_below(len))
                    .map(|x| (x.0.len() + 32, x))
                    .map(|(l, x)| (x, l))
            };
            match super::picks(n.unsigned_abs(), one) {
                Ok(v) => pairs(v, withscores, v3),
                Err(e) => e,
            }
        }
    }
}

// --- multi-key pops ---

/// Pops up to `n` of the lowest (or highest) members of the first non-empty sorted set of `keys`.
fn zpop_first(
    c: &mut Ctx,
    keys: &[Bytes],
    max: bool,
    n: usize,
    may: &dyn Fn(&Ctx, &[u8]) -> bool,
) -> Result<Popped<(Bytes, f64)>, Reply> {
    for k in keys {
        let ok = may(c, k);
        match c.zset_of(k) {
            Ok(Some(z)) if !z.is_empty() && ok => {}
            Ok(_) => continue,
            Err(e) => return Err(e),
        }
        let Ok(Some(z)) = c.zset_of(k) else { continue };
        let k2 = n.min(z.len());
        let picked: Vec<(Bytes, f64)> = if max {
            z.iter().rev().take(k2).map(|(m, s)| (m.clone(), s)).collect()
        } else {
            z.iter().take(k2).map(|(m, s)| (m.clone(), s)).collect()
        };
        super::zset::fits(&picked, true, super::Room::of_write(c))?;
        crate::refuse::room(picked.len() * 200);
        let Ok(Some(z)) = c.zset_mut(k, false) else { continue };
        for (m, _) in &picked {
            z.remove(m);
        }
        c.notify(note::ZSET, if max { "zpopmax" } else { "zpopmin" }, k);
        let mut rec = vec![if max { b"ZPOPMAX".to_vec() } else { b"ZPOPMIN".to_vec() }, k.clone()];
        rec.push(picked.len().to_string().into_bytes());
        c.journal(rec);
        return Ok(Some((k.clone(), picked)));
    }
    Ok(None)
}

fn lpop_first(
    c: &mut Ctx,
    keys: &[Bytes],
    left: bool,
    n: usize,
    may: &dyn Fn(&Ctx, &[u8]) -> bool,
) -> Result<Popped<Bytes>, Reply> {
    for k in keys {
        let ok = may(c, k);
        match c.list_of(k) {
            Ok(Some(l)) if !l.is_empty() && ok => {}
            Ok(_) => continue,
            Err(e) => return Err(e),
        }
        let mut room = super::Room::of_write(c);
        let Ok(Some(l)) = c.list_of(k) else { continue };
        let k2 = n.min(l.len());
        room.many(k2, super::list::bytes_of(l, k2, left))?;
        let mut out = Vec::with_capacity(k2);
        // (and the reply, which is made of them)
        crate::refuse::room(k2 * 64);
        let Ok(Some(l)) = c.list_mut(k, false) else { continue };
        for _ in 0..k2 {
            if let Some(v) = l.pop(left) {
                out.push(v);
            }
        }
        c.notify(note::LIST, if left { "lpop" } else { "rpop" }, k);
        c.journal(vec![
            if left { b"LPOP".to_vec() } else { b"RPOP".to_vec() },
            k.clone(),
            out.len().to_string().into_bytes(),
        ]);
        return Ok(Some((k.clone(), out)));
    }
    Ok(None)
}

fn no_turn(_: &Ctx, _: &[u8]) -> bool {
    true
}

fn turn_zset(c: &Ctx, k: &[u8]) -> bool {
    c.no_block || c.kv.blk.first(k, c.client, Line::ZSETS)
}

fn turn_list(c: &Ctx, k: &[u8]) -> bool {
    c.no_block || c.kv.blk.first(k, c.client, Line::LISTS)
}

/// `numkeys key... MIN|MAX|LEFT|RIGHT [COUNT n]` from `a[at]`: the keys, the side word, the count.
fn mpop_args(a: &[Bytes], at: usize, words: [&str; 2]) -> Result<(Vec<Bytes>, bool, usize), Reply> {
    let n = match int(&a[at]) {
        Ok(n) if n > 0 => n as usize,
        _ => return Err(Reply::err("ERR numkeys should be greater than 0")),
    };
    if at + 1 + n >= a.len() {
        return Err(syntax());
    }
    let keys = a[at + 1..at + 1 + n].to_vec();
    let w = &a[at + 1 + n];
    let first = if eq(w, words[0]) {
        true
    } else if eq(w, words[1]) {
        false
    } else {
        return Err(syntax());
    };
    let mut cnt = 1;
    let mut i = at + 2 + n;
    let mut seen = false;
    while i < a.len() {
        if eq(&a[i], "count") && i + 1 < a.len() && !seen {
            cnt = match int(&a[i + 1]) {
                Ok(c) if c > 0 => c as usize,
                _ => return Err(Reply::err("ERR count should be greater than 0")),
            };
            seen = true;
            i += 2;
        } else {
            return Err(syntax());
        }
    }
    Ok((keys, first, cnt))
}

fn zmpop_reply(r: Option<(Bytes, Vec<(Bytes, f64)>)>) -> Reply {
    match r {
        None => Reply::NilArray,
        Some((k, items)) => Reply::Array(vec![
            Reply::Bulk(k),
            Reply::Array(
                items
                    .into_iter()
                    .map(|(m, s)| Reply::Array(vec![Reply::Bulk(m), Reply::Double(s)]))
                    .collect(),
            ),
        ]),
    }
}

fn would_block(c: &mut Ctx) -> Reply {
    c.custom_journal = true;
    if !c.no_block {
        c.would_block = true;
    }
    Reply::NilArray
}

pub fn zmpop(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (keys, min, n) = match mpop_args(a, 1, ["min", "max"]) {
        Ok(x) => x,
        Err(e) => return e,
    };
    c.custom_journal = true;
    match zpop_first(c, &keys, !min, n, &no_turn) {
        Ok(r) => zmpop_reply(r),
        Err(e) => e,
    }
}

pub fn bzmpop(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if let Err(e) = super::list::timeout(&a[1]) {
        return e;
    }
    let (keys, min, n) = match mpop_args(a, 2, ["min", "max"]) {
        Ok(x) => x,
        Err(e) => return e,
    };
    c.custom_journal = true;
    match zpop_first(c, &keys, !min, n, &turn_zset) {
        Ok(Some(r)) => zmpop_reply(Some(r)),
        Ok(None) => would_block(c),
        Err(e) => e,
    }
}

fn bzpop(c: &mut Ctx, a: &[Bytes], max: bool) -> Reply {
    if let Err(e) = super::list::timeout(&a[a.len() - 1]) {
        return e;
    }
    c.custom_journal = true;
    match zpop_first(c, &a[1..a.len() - 1], max, 1, &turn_zset) {
        Ok(Some((k, mut items))) => {
            let (m, s) = items.remove(0);
            Reply::Array(vec![Reply::Bulk(k), Reply::Bulk(m), Reply::Double(s)])
        }
        Ok(None) => would_block(c),
        Err(e) => e,
    }
}

pub fn bzpopmin(c: &mut Ctx, a: &[Bytes]) -> Reply {
    bzpop(c, a, false)
}
pub fn bzpopmax(c: &mut Ctx, a: &[Bytes]) -> Reply {
    bzpop(c, a, true)
}

fn lmpop_reply(r: Option<(Bytes, Vec<Bytes>)>) -> Reply {
    match r {
        None => Reply::NilArray,
        Some((k, items)) => Reply::Array(vec![Reply::Bulk(k), Reply::bulks(items)]),
    }
}

pub fn lmpop(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (keys, left, n) = match mpop_args(a, 1, ["left", "right"]) {
        Ok(x) => x,
        Err(e) => return e,
    };
    c.custom_journal = true;
    match lpop_first(c, &keys, left, n, &no_turn) {
        Ok(r) => lmpop_reply(r),
        Err(e) => e,
    }
}

pub fn blmpop(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if let Err(e) = super::list::timeout(&a[1]) {
        return e;
    }
    let (keys, left, n) = match mpop_args(a, 2, ["left", "right"]) {
        Ok(x) => x,
        Err(e) => return e,
    };
    c.custom_journal = true;
    match lpop_first(c, &keys, left, n, &turn_list) {
        Ok(Some(r)) => lmpop_reply(Some(r)),
        Ok(None) => would_block(c),
        Err(e) => e,
    }
}

// --- LCS ---

pub fn lcs(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (mut len, mut idx, mut minlen, mut withlen) = (false, false, 0usize, false);
    let mut i = 3;
    while i < a.len() {
        let o = &a[i];
        if eq(o, "len") {
            len = true;
        } else if eq(o, "idx") {
            idx = true;
        } else if eq(o, "withmatchlen") {
            withlen = true;
        } else if eq(o, "minmatchlen") && i + 1 < a.len() {
            minlen = match int(&a[i + 1]) {
                Ok(n) if n < 0 => 0,
                Ok(n) => n as usize,
                Err(e) => return e,
            };
            i += 1;
        } else {
            return syntax();
        }
        i += 1;
    }
    if len && idx {
        return Reply::err("ERR If you want both the length and indexes, please just use IDX.");
    }
    let x = match c.str_of(&a[1]) {
        Ok(s) => s.cloned().unwrap_or_default(),
        Err(_) => return Reply::err("ERR The specified keys must contain string values"),
    };
    let y = match c.str_of(&a[2]) {
        Ok(s) => s.cloned().unwrap_or_default(),
        Err(_) => return Reply::err("ERR The specified keys must contain string values"),
    };
    // (bytes, as Redis counts them)
    if (x.len() as u64 + 1) * (y.len() as u64 + 1) * 4 > crate::resp::MAX_BULK as u64 {
        return Reply::err("ERR Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len");
    }
    let (n, m) = (x.len(), y.len());
    let w = m + 1;
    let mut t = vec![0u32; (n + 1) * w];
    for i in 1..=n {
        for j in 1..=m {
            t[i * w + j] = if x[i - 1] == y[j - 1] {
                t[(i - 1) * w + j - 1] + 1
            } else {
                t[(i - 1) * w + j].max(t[i * w + j - 1])
            };
        }
    }
    let total = t[n * w + m] as usize;
    if len {
        return Reply::Int(total as i64);
    }
    // walk back from the end, as Redis does, collecting the string and the ranges of matches
    let mut out = vec![0u8; total];
    let mut k = total;
    let (mut i, mut j) = (n, m);
    let mut matches: Vec<Reply> = Vec::new();
    // (the walk of Redis: a range grows backwards while matches are contiguous and is emitted on the first
    // step without a match, or when it reaches the first byte of either string)
    let none = n;
    let (mut a0, mut a1, mut b0, mut b1) = (none, 0usize, 0usize, 0usize);
    while i > 0 && j > 0 {
        let mut emit = false;
        if x[i - 1] == y[j - 1] {
            k -= 1;
            out[k] = x[i - 1];
            if a0 == none {
                (a0, a1, b0, b1) = (i - 1, i - 1, j - 1, j - 1);
            } else if a0 == i && b0 == j {
                a0 -= 1;
                b0 -= 1;
            } else {
                emit = true;
            }
            if a0 == 0 || b0 == 0 {
                emit = true;
            }
            i -= 1;
            j -= 1;
        } else {
            if t[(i - 1) * w + j] > t[i * w + j - 1] {
                i -= 1;
            } else {
                j -= 1;
            }
            if a0 != none {
                emit = true;
            }
        }
        if emit {
            let l = a1 - a0 + 1;
            if minlen == 0 || l >= minlen {
                let mut v = vec![
                    Reply::Array(vec![Reply::Int(a0 as i64), Reply::Int(a1 as i64)]),
                    Reply::Array(vec![Reply::Int(b0 as i64), Reply::Int(b1 as i64)]),
                ];
                if withlen {
                    v.push(Reply::Int(l as i64));
                }
                matches.push(Reply::Array(v));
            }
            a0 = none;
        }
    }
    if idx {
        let v3 = c.v3;
        let items = vec![
            (Reply::str("matches"), Reply::Array(matches)),
            (Reply::str("len"), Reply::Int(total as i64)),
        ];
        if v3 {
            return Reply::Map(items);
        }
        return Reply::Array(items.into_iter().flat_map(|(k, v)| [k, v]).collect());
    }
    Reply::Bulk(out)
}
