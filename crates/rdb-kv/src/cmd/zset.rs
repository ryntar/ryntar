//! Sorted sets.
use super::{count, cursor, eq, int, not_float, scan_opts, syntax};
use crate::ctx::{note, Ctx};
use crate::glob;
use crate::num::{fmt_f64, parse_f64};
use crate::resp::Reply;
use crate::types::{Bytes, Value, ZSet};

fn pairs(items: Vec<(Bytes, f64)>, withscores: bool, v3: bool) -> Reply {
    if !withscores {
        return Reply::Array(items.into_iter().map(|(m, _)| Reply::Bulk(m)).collect());
    }
    if v3 {
        return Reply::Array(
            items
                .into_iter()
                .map(|(m, s)| Reply::Array(vec![Reply::Bulk(m), Reply::Double(s)]))
                .collect(),
        );
    }
    let mut v = Vec::with_capacity(items.len() * 2);
    for (m, s) in items {
        v.push(Reply::Bulk(m));
        v.push(Reply::Double(s));
    }
    Reply::Array(v)
}

/// The conditions of ZADD.
#[derive(Clone, Copy, Default)]
struct Cond {
    nx: bool,
    xx: bool,
    gt: bool,
    lt: bool,
    incr: bool,
}

impl Cond {
    /// The score of a member with the score `cur` once ZADD gives it `s`: None when it stays out or as it is, Err when
    /// the sum is not a number.
    fn score(self, cur: Option<f64>, s: f64) -> Result<Option<f64>, Reply> {
        let Some(cur) = cur else {
            return Ok((!self.xx).then_some(s));
        };
        if self.nx {
            return Ok(None);
        }
        let new = if self.incr { cur + s } else { s };
        if new.is_nan() {
            return Err(Reply::err("ERR resulting score is not a number (NaN)"));
        }
        let kept = self.gt && new <= cur || self.lt && new >= cur;
        Ok((!kept).then_some(new))
    }
}

pub fn zadd(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (mut nx, mut xx, mut gt, mut lt, mut ch, mut incr) = (false, false, false, false, false, false);
    let mut i = 2;
    while i < a.len() {
        let o = &a[i];
        if eq(o, "nx") {
            nx = true;
        } else if eq(o, "xx") {
            xx = true;
        } else if eq(o, "gt") {
            gt = true;
        } else if eq(o, "lt") {
            lt = true;
        } else if eq(o, "ch") {
            ch = true;
        } else if eq(o, "incr") {
            incr = true;
        } else {
            break;
        }
        i += 1;
    }
    let rest = &a[i..];
    if rest.is_empty() || rest.len() % 2 == 1 {
        return syntax();
    }
    if nx && xx {
        return Reply::err("ERR XX and NX options at the same time are not compatible");
    }
    if (gt && nx) || (lt && nx) || (gt && lt) {
        return Reply::err("ERR GT, LT, and/or NX options at the same time are not compatible");
    }
    if incr && rest.len() > 2 {
        return Reply::err("ERR INCR option supports a single increment-element pair");
    }
    let mut items = Vec::new();
    for p in rest.chunks(2) {
        match parse_f64(&p[0]) {
            Some(s) => items.push((s, p[1].clone())),
            None => return not_float(),
        }
    }
    match put(c, &a[1], items, Cond { nx, xx, gt, lt, incr }) {
        Ok((_, _, last)) if incr => last.map(Reply::Double).unwrap_or(Reply::Nil),
        Ok((added, changed, _)) => Reply::Int(if ch { added + changed } else { added }),
        Err(e) => e,
    }
}

/// ZADD and ZINCRBY: how many members are new and how many got another score, and the last score given.
fn put(c: &mut Ctx, key: &Bytes, items: Vec<(f64, Bytes)>, on: Cond) -> Result<(i64, i64, Option<f64>), Reply> {
    // (look first: with nothing to change nothing is taken for writing, and an error leaves no empty key)
    let (mut writes, mut last) = (false, None);
    let z = c.zset_of(key)?;
    for (s, m) in &items {
        let cur = z.and_then(|z| z.score(m));
        let new = on.score(cur, *s)?;
        if new.is_some() && new != cur {
            writes = true;
            break;
        }
        last = new.or(last);
    }
    if !writes {
        return Ok((0, 0, last));
    }
    let Some(z) = c.zset_mut(key, true)? else {
        return Ok((0, 0, None));
    };
    let (mut added, mut changed) = (0, 0);
    for (s, m) in items {
        let cur = z.score(&m);
        let Some(new) = on.score(cur, s)? else { continue };
        last = Some(new);
        if cur == last {
            continue;
        }
        z.insert(m, new);
        match cur {
            None => added += 1,
            Some(_) => changed += 1,
        }
    }
    c.notify(note::ZSET, if on.incr { "zincr" } else { "zadd" }, key);
    Ok((added, changed, last))
}

pub fn zincrby(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let by = match parse_f64(&a[2]) {
        Some(f) => f,
        None => return not_float(),
    };
    let on = Cond {
        incr: true,
        ..Cond::default()
    };
    match put(c, &a[1], vec![(by, a[3].clone())], on) {
        Ok((_, _, n)) => n.map_or(Reply::Nil, Reply::Double),
        Err(e) => e,
    }
}

pub fn zrem(c: &mut Ctx, a: &[Bytes]) -> Reply {
    // (none of them there: nothing is written)
    if let Some(Value::ZSet(z)) = c.peek(&a[1]).map(|e| &*e.val) {
        if !a[2..].iter().any(|m| z.score(m).is_some()) {
            return Reply::Int(0);
        }
    }
    match c.zset_mut(&a[1], false) {
        Ok(Some(z)) => {
            let n = a[2..].iter().filter(|m| z.remove(m)).count();
            if n > 0 {
                c.notify(note::ZSET, "zrem", &a[1]);
            }
            Reply::Int(n as i64)
        }
        Ok(None) => Reply::Int(0),
        Err(e) => e,
    }
}

pub fn zscore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.zset_of(&a[1]) {
        Ok(z) => z.and_then(|z| z.score(&a[2])).map(Reply::Double).unwrap_or(Reply::Nil),
        Err(e) => e,
    }
}

pub fn zmscore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.zset_of(&a[1]) {
        Ok(z) => Reply::Array(
            a[2..]
                .iter()
                .map(|m| z.and_then(|z| z.score(m)).map(Reply::Double).unwrap_or(Reply::Nil))
                .collect(),
        ),
        Err(e) => e,
    }
}

pub fn zcard(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.zset_of(&a[1]) {
        Ok(z) => Reply::Int(z.map(|z| z.len()).unwrap_or(0) as i64),
        Err(e) => e,
    }
}

/// A score range: `(1.5` excludes, `-inf` and `+inf` are open.
#[derive(Clone, Copy)]
struct SRange {
    min: f64,
    minex: bool,
    max: f64,
    maxex: bool,
}

fn bound(b: &[u8]) -> Option<(f64, bool)> {
    let (ex, v) = if b.first() == Some(&b'(') {
        (true, &b[1..])
    } else {
        (false, b)
    };
    parse_f64(v).map(|f| (f, ex))
}

impl SRange {
    fn parse(min: &[u8], max: &[u8]) -> Result<SRange, Reply> {
        match (bound(min), bound(max)) {
            (Some((min, minex)), Some((max, maxex))) => Ok(SRange { min, minex, max, maxex }),
            _ => Err(Reply::err("ERR min or max is not a float")),
        }
    }
    fn ge_min(&self, s: f64) -> bool {
        if self.minex {
            s > self.min
        } else {
            s >= self.min
        }
    }
    fn le_max(&self, s: f64) -> bool {
        if self.maxex {
            s < self.max
        } else {
            s <= self.max
        }
    }
}

#[derive(Clone)]
enum Lex {
    Neg,
    Pos,
    In(Bytes),
    Ex(Bytes),
}

fn lex(b: &[u8]) -> Option<Lex> {
    match b.first()? {
        b'-' if b.len() == 1 => Some(Lex::Neg),
        b'+' if b.len() == 1 => Some(Lex::Pos),
        b'[' => Some(Lex::In(b[1..].to_vec())),
        b'(' => Some(Lex::Ex(b[1..].to_vec())),
        _ => None,
    }
}

struct LRange {
    min: Lex,
    max: Lex,
}

impl LRange {
    fn parse(min: &[u8], max: &[u8]) -> Result<LRange, Reply> {
        match (lex(min), lex(max)) {
            (Some(min), Some(max)) => Ok(LRange { min, max }),
            _ => Err(Reply::err("ERR min or max not valid string range item")),
        }
    }
    fn ge_min(&self, m: &[u8]) -> bool {
        match &self.min {
            Lex::Neg => true,
            Lex::Pos => false,
            Lex::In(x) => m >= x.as_slice(),
            Lex::Ex(x) => m > x.as_slice(),
        }
    }
    fn le_max(&self, m: &[u8]) -> bool {
        match &self.max {
            Lex::Neg => false,
            Lex::Pos => true,
            Lex::In(x) => m <= x.as_slice(),
            Lex::Ex(x) => m < x.as_slice(),
        }
    }
    fn has(&self, m: &[u8]) -> bool {
        self.ge_min(m) && self.le_max(m)
    }
}

/// The ranks of the scores in `r`: from, and the one after the last.
fn score_ranks(z: &ZSet, r: &SRange) -> (usize, usize) {
    let from = z.by_score.count_while(|s, _| !r.ge_min(s.0));
    (from, z.by_score.count_while(|s, _| r.le_max(s.0)).max(from))
}

/// The members of the ranks `from..to`, from the last with `rev`, those that `lim` (offset, count) leaves.
fn ranks(z: &ZSet, from: usize, to: usize, rev: bool, lim: Option<(i64, i64)>) -> Vec<(Bytes, f64)> {
    let (off, n) = lim.unwrap_or((0, -1));
    let Ok(off) = usize::try_from(off) else { return vec![] };
    let len = (to - from).saturating_sub(off);
    let len = usize::try_from(n).map_or(len, |n| n.min(len));
    let item = |(s, m): &(crate::types::Score, Bytes)| (m.clone(), s.0);
    if len == 0 {
        vec![]
    } else if rev {
        z.by_score.slice(to - off - len, to - off).rev().map(item).collect()
    } else {
        z.by_score.slice(from + off, from + off + len).map(item).collect()
    }
}

fn by_score(z: &ZSet, r: SRange, rev: bool, lim: Option<(i64, i64)>) -> Vec<(Bytes, f64)> {
    let (from, to) = score_ranks(z, &r);
    ranks(z, from, to, rev, lim)
}

/// The ranks of the members in `r` when every score is the same (the case these ranges are for): the members are in
/// their own order then.
fn lex_ranks(z: &ZSet, r: &LRange) -> Option<(usize, usize)> {
    let last = z.by_score.at(z.len().checked_sub(1)?)?;
    if z.by_score.at(0)?.0 != last.0 {
        return None;
    }
    let from = z.by_score.count_while(|_, m| !r.ge_min(m));
    Some((from, z.by_score.count_while(|_, m| r.le_max(m)).max(from)))
}

fn by_lex(z: &ZSet, r: &LRange, rev: bool, lim: Option<(i64, i64)>) -> Vec<(Bytes, f64)> {
    if let Some((from, to)) = lex_ranks(z, r) {
        return ranks(z, from, to, rev, lim);
    }
    // (with different scores the members are filtered in the order of the scores)
    let it: Box<dyn Iterator<Item = (&Bytes, f64)>> = if rev {
        Box::new(z.iter().rev())
    } else {
        Box::new(z.iter())
    };
    limit(it.filter(|(m, _)| r.has(m)).map(|(m, s)| (m.clone(), s)).collect(), lim)
}

fn by_rank(z: &ZSet, start: i64, stop: i64, rev: bool) -> Vec<(Bytes, f64)> {
    let n = z.len();
    match super::range(start, stop, n) {
        None => vec![],
        Some((s, e)) if rev => ranks(z, n - 1 - e, n - s, true, None),
        Some((s, e)) => ranks(z, s, e + 1, false, None),
    }
}

fn limit(v: Vec<(Bytes, f64)>, lim: Option<(i64, i64)>) -> Vec<(Bytes, f64)> {
    match lim {
        None => v,
        Some((off, n)) => {
            if off < 0 {
                return vec![];
            }
            let it = v.into_iter().skip(off as usize);
            if n < 0 {
                it.collect()
            } else {
                it.take(n as usize).collect()
            }
        }
    }
}

#[derive(PartialEq, Clone, Copy)]
enum By {
    Rank,
    Score,
    Lex,
}

/// ZRANGE and its older forms, all in one.
#[allow(clippy::too_many_arguments)]
fn range_generic(
    c: &mut Ctx,
    key: &[u8],
    lo: &[u8],
    hi: &[u8],
    opts: &[Bytes],
    mut by: By,
    mut rev: bool,
    old: bool,
) -> Reply {
    let (mut withscores, mut lim) = (false, None);
    let mut i = 0;
    while i < opts.len() {
        let o = &opts[i];
        if eq(o, "withscores") && by != By::Lex {
            withscores = true;
        } else if eq(o, "withscores") {
            return Reply::err("ERR syntax error, WITHSCORES not supported in combination with BYLEX");
        } else if eq(o, "limit") && i + 2 < opts.len() {
            match (int(&opts[i + 1]), int(&opts[i + 2])) {
                (Ok(a), Ok(b)) => lim = Some((a, b)),
                _ => return super::not_int(),
            }
            i += 2;
        } else if !old && eq(o, "byscore") {
            by = By::Score;
        } else if !old && eq(o, "bylex") {
            by = By::Lex;
        } else if !old && eq(o, "rev") {
            rev = true;
        } else {
            return syntax();
        }
        i += 1;
    }
    if withscores && by == By::Lex {
        return Reply::err("ERR syntax error, WITHSCORES not supported in combination with BYLEX");
    }
    if lim.is_some() && by == By::Rank {
        return Reply::err("ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX");
    }
    // with REV the first bound is the high one
    let (min, max) = if rev && by != By::Rank { (hi, lo) } else { (lo, hi) };
    let v3 = c.v3;
    let z = match c.zset_of(key) {
        Ok(z) => z,
        Err(e) => return e,
    };
    let items = match by {
        By::Rank => {
            let (Ok(s), Ok(e)) = (int(lo), int(hi)) else {
                return super::not_int();
            };
            z.map(|z| by_rank(z, s, e, rev)).unwrap_or_default()
        }
        By::Score => {
            let r = match SRange::parse(min, max) {
                Ok(r) => r,
                Err(e) => return e,
            };
            z.map(|z| by_score(z, r, rev, lim)).unwrap_or_default()
        }
        By::Lex => {
            let r = match LRange::parse(min, max) {
                Ok(r) => r,
                Err(e) => return e,
            };
            z.map(|z| by_lex(z, &r, rev, lim)).unwrap_or_default()
        }
    };
    pairs(items, withscores, v3)
}

pub fn zrange(c: &mut Ctx, a: &[Bytes]) -> Reply {
    range_generic(c, &a[1], &a[2], &a[3], &a[4..], By::Rank, false, false)
}

pub fn zrevrange(c: &mut Ctx, a: &[Bytes]) -> Reply {
    range_generic(c, &a[1], &a[2], &a[3], &a[4..], By::Rank, true, true)
}

pub fn zrangebyscore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    range_generic(c, &a[1], &a[2], &a[3], &a[4..], By::Score, false, true)
}

pub fn zrevrangebyscore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    range_generic(c, &a[1], &a[2], &a[3], &a[4..], By::Score, true, true)
}

pub fn zrangebylex(c: &mut Ctx, a: &[Bytes]) -> Reply {
    range_generic(c, &a[1], &a[2], &a[3], &a[4..], By::Lex, false, true)
}

pub fn zrevrangebylex(c: &mut Ctx, a: &[Bytes]) -> Reply {
    range_generic(c, &a[1], &a[2], &a[3], &a[4..], By::Lex, true, true)
}

pub fn zcount(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let r = match SRange::parse(&a[2], &a[3]) {
        Ok(r) => r,
        Err(e) => return e,
    };
    match c.zset_of(&a[1]) {
        Ok(z) => Reply::Int(z.map(|z| score_ranks(z, &r)).map_or(0, |(from, to)| to - from) as i64),
        Err(e) => e,
    }
}

pub fn zlexcount(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let r = match LRange::parse(&a[2], &a[3]) {
        Ok(r) => r,
        Err(e) => return e,
    };
    match c.zset_of(&a[1]) {
        Ok(z) => {
            let n = z.map_or(0, |z| match lex_ranks(z, &r) {
                Some((from, to)) => to - from,
                None => z.iter().filter(|(m, _)| r.has(m)).count(),
            });
            Reply::Int(n as i64)
        }
        Err(e) => e,
    }
}

fn rank_generic(c: &mut Ctx, a: &[Bytes], rev: bool) -> Reply {
    let withscore = match a.len() {
        3 => false,
        4 if eq(&a[3], "withscore") => true,
        _ => return syntax(),
    };
    let z = match c.zset_of(&a[1]) {
        Ok(z) => z,
        Err(e) => return e,
    };
    let hit = z.and_then(|z| {
        z.rank(&a[2])
            .map(|r| (if rev { z.len() - 1 - r } else { r }, z.score(&a[2]).unwrap_or(0.0)))
    });
    match (hit, withscore) {
        (Some((r, _)), false) => Reply::Int(r as i64),
        (Some((r, s)), true) => Reply::Array(vec![Reply::Int(r as i64), Reply::Double(s)]),
        (None, false) => Reply::Nil,
        (None, true) => Reply::NilArray,
    }
}

pub fn zrank(c: &mut Ctx, a: &[Bytes]) -> Reply {
    rank_generic(c, a, false)
}

pub fn zrevrank(c: &mut Ctx, a: &[Bytes]) -> Reply {
    rank_generic(c, a, true)
}

fn remove_items(c: &mut Ctx, key: &Bytes, items: Vec<(Bytes, f64)>, event: &'static str) -> Reply {
    if items.is_empty() {
        return Reply::Int(0);
    }
    if let Ok(Some(z)) = c.zset_mut(key, false) {
        for (m, _) in &items {
            z.remove(m);
        }
    }
    c.notify(note::ZSET, event, key);
    Reply::Int(items.len() as i64)
}

pub fn zremrangebyscore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let r = match SRange::parse(&a[2], &a[3]) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let items = match c.zset_of(&a[1]) {
        Ok(z) => z.map(|z| by_score(z, r, false, None)).unwrap_or_default(),
        Err(e) => return e,
    };
    remove_items(c, &a[1], items, "zremrangebyscore")
}

pub fn zremrangebyrank(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (Ok(s), Ok(e)) = (int(&a[2]), int(&a[3])) else {
        return super::not_int();
    };
    let items = match c.zset_of(&a[1]) {
        Ok(z) => z.map(|z| by_rank(z, s, e, false)).unwrap_or_default(),
        Err(e) => return e,
    };
    remove_items(c, &a[1], items, "zremrangebyrank")
}

pub fn zremrangebylex(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let r = match LRange::parse(&a[2], &a[3]) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let items = match c.zset_of(&a[1]) {
        Ok(z) => z.map(|z| by_lex(z, &r, false, None)).unwrap_or_default(),
        Err(e) => return e,
    };
    remove_items(c, &a[1], items, "zremrangebylex")
}

fn pop(c: &mut Ctx, a: &[Bytes], max: bool) -> Reply {
    let n = match a.len() {
        2 => None,
        3 => match count(&a[2]) {
            Ok(n) => Some(n),
            Err(e) => return e,
        },
        _ => return syntax(),
    };
    let v3 = c.v3;
    let items: Vec<(Bytes, f64)> = match c.zset_of(&a[1]) {
        Ok(Some(z)) => {
            let k = n.unwrap_or(1).min(z.len());
            if max {
                z.iter().rev().take(k).map(|(m, s)| (m.clone(), s)).collect()
            } else {
                z.iter().take(k).map(|(m, s)| (m.clone(), s)).collect()
            }
        }
        Ok(None) => vec![],
        Err(e) => return e,
    };
    if !items.is_empty() {
        // (the reply, which is made of them)
        crate::refuse::room(items.len() * 200);
        if let Ok(Some(z)) = c.zset_mut(&a[1], false) {
            for (m, _) in &items {
                z.remove(m);
            }
        }
        c.notify(note::ZSET, if max { "zpopmax" } else { "zpopmin" }, &a[1]);
    }
    match n {
        Some(_) => pairs(items, true, v3),
        None => pairs(items, true, false),
    }
}

pub fn zpopmin(c: &mut Ctx, a: &[Bytes]) -> Reply {
    pop(c, a, false)
}

pub fn zpopmax(c: &mut Ctx, a: &[Bytes]) -> Reply {
    pop(c, a, true)
}

/// `ZSCAN`: all of the set in one reply (a cursor of 0), whatever `COUNT` asks for: its order is that of the scores,
/// which change under a scan.
pub fn zscan(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if let Err(e) = cursor(&a[2]) {
        return e;
    }
    let o = match scan_opts(&a[3..], false) {
        Ok(o) => o,
        Err(e) => return e,
    };
    match c.zset_of(&a[1]) {
        Ok(z) => {
            let (mut v, mut work) = (Vec::new(), glob::Work::default());
            for (m, s) in z
                .map(|z| z.iter().map(|(m, s)| (m.clone(), s)).collect::<Vec<_>>())
                .unwrap_or_default()
            {
                if o.pattern.as_ref().map(|p| work.matches(p, &m)).unwrap_or(true) {
                    v.push(Reply::Bulk(m));
                    v.push(Reply::str(&fmt_f64(s)));
                }
            }
            if let Err(e) = work.done() {
                return e;
            }
            Reply::Array(vec![Reply::str("0"), Reply::Array(v)])
        }
        Err(e) => e,
    }
}
