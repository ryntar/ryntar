//! `_sql/translate`: the search of a statement as Elasticsearch would send it.
//!
//! This server runs another search for the same rows ([`super::run`]), so the conditions are written here a second time:
//! simplified first, as Elasticsearch does before it writes them. What it names by hashes of its own (the aggregations)
//! has other names here, which stay the same for the same statement.

use std::cmp::Ordering;

use serde_json::{json, Map, Value as J};

use super::ask::Ask;
use super::{constant, operands, opposite, single_condition, Column, Expr, Having, Kind, Schema, Select, Side};
use crate::error::{EsError, EsResult};

// ---------------------------------------------------------------- conditions

/// What a condition is about.
#[derive(Clone, PartialEq, Debug)]
enum Of {
    /// a column, and whether it has dates
    Col(String, bool),
    /// a column of the grouped result
    Result(usize),
}

/// A value, and whether it was made a date (`CAST(... AS DATETIME)`).
#[derive(Clone, PartialEq, Debug)]
struct Lit(J, bool);

/// A bound, and whether it belongs to the range.
type Bound = Option<(Lit, bool)>;

#[derive(Clone, PartialEq, Debug)]
enum Cond {
    True,
    False,
    And(Vec<Cond>),
    Or(Vec<Cond>),
    Not(Box<Cond>),
    Eq(Of, Lit),
    Ne(Of, Lit),
    Range(Of, Bound, Bound),
    In(Of, Vec<Lit>),
    /// `IS NULL`, or `IS NOT NULL`
    Null(Of, bool),
    /// any other query
    Query(J),
}

use Cond::{And, Eq, False, In, Ne, Not, Null, Or, Query, Range, True};

impl Cond {
    fn not(self) -> Cond {
        match self {
            True => False,
            False => True,
            Not(c) => *c,
            And(l) => Or(l.into_iter().map(Cond::not).collect()),
            Or(l) => And(l.into_iter().map(Cond::not).collect()),
            Eq(o, v) => Ne(o, v),
            Ne(o, v) => Eq(o, v),
            Null(o, is) => Null(o, !is),
            // (of one bound: the other side of it)
            Range(o, Some((v, with)), None) => Range(o, None, Some((v, !with))),
            Range(o, None, Some((v, with))) => Range(o, Some((v, !with)), None),
            c => Not(Box::new(c)),
        }
    }

    /// What it is about, if a missing value makes it untrue.
    fn needs(&self) -> Option<&Of> {
        match self {
            Eq(o, _) | Ne(o, _) | Range(o, ..) | In(o, _) | Null(o, false) => Some(o),
            _ => None,
        }
    }
}

/// The order of two values that can be compared.
fn order(a: &Lit, b: &Lit) -> Option<Ordering> {
    match (&a.0, &b.0) {
        (J::Number(_), J::Number(_)) | (J::String(_), J::String(_)) if a.1 == b.1 => super::compare(&a.0, &b.0),
        _ => None,
    }
}

/// Where a value stands to a range: in it, at a bound that is not part of it, or outside. None: nobody can tell.
#[derive(PartialEq)]
enum Spot {
    In,
    Lower,
    Upper,
    Out,
}

fn spot(v: &Lit, from: &Bound, to: &Bound) -> Option<Spot> {
    let mut at = Spot::In;
    for (bound, out, edge) in [
        (from, Ordering::Less, Spot::Lower),
        (to, Ordering::Greater, Spot::Upper),
    ] {
        let Some((b, with)) = bound else { continue };
        match order(v, b)? {
            o if o == out => return Some(Spot::Out),
            Ordering::Equal if !with => at = edge,
            _ => {}
        }
    }
    Some(at)
}

/// The tighter of two bounds, or the wider one. `upper`: of bounds above.
fn bound(a: &Bound, b: &Bound, upper: bool, tighter: bool) -> Option<Bound> {
    let (Some((x, x_in)), Some((y, y_in))) = (a, b) else {
        return Some(match (tighter, a.is_some()) {
            (true, true) | (false, false) => a.clone(),
            _ => b.clone(),
        });
    };
    let first = match order(x, y)? {
        Ordering::Equal => *x_in != tighter,
        o => (o == Ordering::Less) == (upper == tighter),
    };
    Some(match first || x_in == y_in && x == y {
        true => a.clone(),
        false => b.clone(),
    })
}

/// A list put together two by two, as often as it takes: the right one of two that are of the same kind stays one.
fn joined(mut list: Vec<Cond>, and: bool) -> Cond {
    if list.is_empty() {
        return if and { True } else { False };
    }
    while list.len() > 1 {
        let mut next = Vec::with_capacity(list.len().div_ceil(2));
        let mut left = list.into_iter();
        while let Some(a) = left.next() {
            next.push(match left.next() {
                Some(b) => pair(a, b, and),
                None => a,
            });
        }
        list = next;
    }
    list.pop().unwrap_or(True)
}

/// (the left one of the same kind gives its parts)
fn pair(a: Cond, b: Cond, and: bool) -> Cond {
    let mut list = match a {
        And(l) if and => l,
        Or(l) if !and => l,
        a => vec![a],
    };
    list.push(b);
    if and {
        And(list)
    } else {
        Or(list)
    }
}

fn flat(c: Cond, and: bool, out: &mut Vec<Cond>) {
    match c {
        And(l) if and => l.into_iter().for_each(|c| flat(c, and, out)),
        Or(l) if !and => l.into_iter().for_each(|c| flat(c, and, out)),
        c => out.push(c),
    }
}

/// How many conditions of one list are compared with one another: the others stay as they are written.
const MOST_COMPARED: usize = 1000;

fn simplified(c: Cond) -> Cond {
    crate::util::paced(1);
    let (list, and) = match c {
        And(l) => (l, true),
        Or(l) => (l, false),
        Not(c) => return simplified(*c).not(),
        Range(_, Some(from), Some(to)) if empty(&from, &to) => return False,
        c => return c,
    };
    let (nothing, all) = if and { (True, False) } else { (False, True) };
    let mut kept = Vec::with_capacity(list.len());
    for c in list {
        match simplified(c) {
            c if c == nothing => {}
            c if c == all => return all,
            c => kept.push(c),
        }
    }
    match kept.len() {
        0 => return nothing,
        1 => return kept.pop().unwrap_or(nothing),
        _ => {}
    }
    let mut parts = Vec::new();
    kept.iter().cloned().for_each(|c| flat(c, and, &mut parts));
    let as_written = |list: Vec<Cond>| if and { And(list) } else { Or(list) };
    if parts.len() > MOST_COMPARED {
        return as_written(kept);
    }
    let count = parts.len();
    let mut unique: Vec<Cond> = Vec::with_capacity(count);
    for p in parts {
        crate::util::paced(unique.len());
        if !unique.contains(&p) {
            unique.push(p);
        }
    }
    let mut changed = unique.len() < count;
    let mut parts = unique;
    if let Some(c) = shared(&parts, and) {
        // (it is shorter than what it was made of)
        return simplified(c);
    }
    let done = match and {
        true => all_of(&mut parts, &mut changed),
        false => any_of(&mut parts, &mut changed),
    };
    if done.is_none() {
        return all;
    }
    match changed {
        true => joined(parts, and),
        false => as_written(kept),
    }
}

/// `a AND x OR a AND y` is `a AND (x OR y)`, and the same the other way round.
fn shared(parts: &[Cond], and: bool) -> Option<Cond> {
    let split = |c: &Cond| {
        let mut out = Vec::new();
        flat(c.clone(), !and, &mut out);
        out
    };
    // (of those before it, as far as they have something in common)
    let mut parts = parts.iter();
    let mut done = parts.next()?.clone();
    let mut found = false;
    for p in parts {
        let (a, b) = (split(&done), split(p));
        crate::util::paced(a.len() * b.len());
        let (common, a): (Vec<Cond>, Vec<Cond>) = a.into_iter().partition(|c| b.contains(c));
        if common.is_empty() {
            done = pair(done, p.clone(), and);
            continue;
        }
        found = true;
        let b: Vec<Cond> = b.into_iter().filter(|c| !common.contains(c)).collect();
        let mut whole = common;
        if !a.is_empty() && !b.is_empty() {
            whole.push(pair(joined(a, !and), joined(b, !and), and));
        }
        done = joined(whole, !and);
    }
    found.then_some(done)
}

fn empty(from: &(Lit, bool), to: &(Lit, bool)) -> bool {
    match order(&from.0, &to.0) {
        Some(Ordering::Greater) => true,
        Some(Ordering::Equal) => !(from.1 && to.1),
        _ => false,
    }
}

/// Simplifies conditions that hold together. None: they never do.
fn all_of(parts: &mut Vec<Cond>, changed: &mut bool) -> Option<()> {
    crate::util::paced(parts.len() * parts.len());
    for c in parts.iter() {
        if let Null(o, true) = c {
            if parts.iter().any(|p| p.needs() == Some(o)) {
                return None;
            }
        }
    }
    // what is equal to a value is not equal to others, and in the ranges around it
    let equal: Vec<(Of, Lit)> = parts
        .iter()
        .filter_map(|c| {
            if let Eq(o, v) = c {
                Some((o.clone(), v.clone()))
            } else {
                None
            }
        })
        .collect();
    let before = parts.len();
    let mut never = false;
    for (of, v) in &equal {
        // (whether a date is one that is written in another way nobody looks)
        if matches!(of, Of::Col(_, true)) && !v.1 {
            continue;
        }
        parts.retain(|c| match c {
            Eq(o, x) if o == of => {
                never |= order(v, x).is_some_and(|o| o != Ordering::Equal);
                true
            }
            Ne(o, x) if o == of => match order(v, x) {
                Some(o) => {
                    never |= o == Ordering::Equal;
                    false
                }
                None => true,
            },
            Range(o, from, to) if o == of => match spot(v, from, to) {
                Some(s) => {
                    never |= s != Spot::In;
                    false
                }
                None => true,
            },
            _ => true,
        });
    }
    if never {
        return None;
    }
    *changed |= parts.len() < before;
    // ranges of the same column become one
    let mut ranges: Vec<(Of, Bound, Bound)> = Vec::new();
    let mut merged = false;
    for c in parts.iter() {
        let Range(of, from, to) = c else { continue };
        let fits = ranges.iter_mut().find_map(|r| {
            let both =
                (r.0 == *of).then(|| Some((bound(&r.1, from, false, true)?, bound(&r.2, to, true, true)?)))??;
            Some((r, both))
        });
        match fits {
            Some((r, both)) => {
                (r.1, r.2) = both;
                merged = true;
            }
            None => ranges.push((of.clone(), from.clone(), to.clone())),
        }
    }
    if ranges.iter().any(|r| matches!(r, (_, Some(a), Some(b)) if empty(a, b))) {
        return None;
    }
    // what is not equal to a bound moves it, to a value outside says nothing
    parts.retain(|c| {
        let Ne(of, v) = c else { return true };
        for r in ranges.iter_mut().filter(|r| r.0 == *of) {
            let at = |b: &Bound| b.as_ref().is_some_and(|(x, _)| order(v, x) == Some(Ordering::Equal));
            if at(&r.1) || at(&r.2) {
                for (x, with) in [&mut r.1, &mut r.2].into_iter().flatten() {
                    *with &= order(v, x) != Some(Ordering::Equal);
                }
            } else if spot(v, &r.1, &r.2) != Some(Spot::Out) {
                continue;
            }
            merged = true;
            return false;
        }
        true
    });
    if ranges.iter().any(|r| matches!(r, (_, Some(a), Some(b)) if empty(a, b))) {
        return None;
    }
    if merged {
        *changed = true;
        parts.retain(|c| !matches!(c, Range(..)));
        // (those of one bound come before those of two)
        ranges.sort_by_key(|r| r.1.is_some() && r.2.is_some());
        parts.extend(ranges.into_iter().map(|(o, a, b)| Range(o, a, b)));
    }
    Some(())
}

/// Simplifies conditions of which one is enough. None: one always holds.
fn any_of(parts: &mut Vec<Cond>, changed: &mut bool) -> Option<()> {
    crate::util::paced(parts.len() * parts.len());
    let before = parts.len();
    // a value beside ranges and what is not equal to others
    let mut i = 0;
    while i < parts.len() {
        let Eq(of, v) = parts[i].clone() else {
            i += 1;
            continue;
        };
        let mut covered = false;
        for p in parts.iter_mut() {
            match p {
                Ne(o, x) if *o == of => match order(&v, x) {
                    Some(Ordering::Equal) => return None,
                    Some(_) => covered = true,
                    None => {}
                },
                Range(o, from, to) if *o == of => {
                    let edge = match spot(&v, from, to) {
                        Some(Spot::In) => None,
                        Some(Spot::Lower) => Some(from),
                        Some(Spot::Upper) => Some(to),
                        _ => continue,
                    };
                    if let Some(Some((_, with))) = edge {
                        *with = true;
                    }
                    covered = true;
                }
                _ => {}
            }
        }
        match covered {
            true => drop(parts.remove(i)),
            false => i += 1,
        }
    }
    // ranges that go the same way, or one in another
    let mut i = 0;
    while i < parts.len() {
        let mut j = i + 1;
        while j < parts.len() {
            let (Range(a, from, to), Range(b, from2, to2)) = (&parts[i], &parts[j]) else {
                j += 1;
                continue;
            };
            let same_way = from.is_some() == from2.is_some() && to.is_some() == to2.is_some();
            let wide = (a == b && same_way)
                .then(|| Some((bound(from, from2, false, false)?, bound(to, to2, true, false)?)))
                .flatten();
            let one = wide
                .filter(|(f, t)| !(from.is_some() && to.is_some()) || (f, t) == (from, to) || (f, t) == (from2, to2));
            match one {
                Some((f, t)) => {
                    parts[i] = Range(a.clone(), f, t);
                    parts.remove(j);
                }
                None => j += 1,
            }
        }
        i += 1;
    }
    *changed |= parts.len() < before;
    // the values of one column become a list
    let mut values: Vec<(Of, Vec<Lit>)> = Vec::new();
    let mut lists = false;
    for p in parts.iter() {
        let (of, list) = match p {
            Eq(o, v) => (o, std::slice::from_ref(v)),
            In(o, l) => (o, &l[..]),
            _ => continue,
        };
        let at = values.iter().position(|(o, _)| o == of).unwrap_or_else(|| {
            values.push((of.clone(), vec![]));
            values.len() - 1
        });
        lists |= !values[at].1.is_empty();
        for v in list {
            crate::util::paced(values[at].1.len());
            if !values[at].1.contains(v) {
                values[at].1.push(v.clone());
            }
        }
    }
    if lists {
        *changed = true;
        parts.retain(|p| !matches!(p, Eq(..) | In(..)));
        parts.extend(values.into_iter().map(|(o, mut l)| match l.len() {
            1 => Eq(o, l.remove(0)),
            _ => In(o, l),
        }));
    }
    Some(())
}

// ---------------------------------------------------------------- WHERE

fn lit(e: &Expr) -> EsResult<Option<Lit>> {
    let made = |t: &str| matches!(t, "DATETIME" | "TIMESTAMP");
    let date = matches!(e, Expr::Cast(_, t, _) if made(t));
    Ok(constant(e)?.map(|v| Lit(v, date)))
}

/// A condition of WHERE. It was checked already ([`super::condition`]), so what is refused here is so for its kind.
fn of_where(e: &Expr, schema: &Schema) -> EsResult<Cond> {
    let refused = || EsError::unsupported("this condition in _sql/translate");
    let col = |e: &Expr| match e {
        Expr::Col(c, _) => {
            let date = schema.fields.get(c).is_some_and(|f| f.0 == "datetime");
            Ok(Of::Col(c.clone(), date))
        }
        _ => Err(refused()),
    };
    let all = |e: &Expr| -> EsResult<Vec<Cond>> { operands(e).into_iter().map(|e| of_where(e, schema)).collect() };
    let maybe = |c: Cond, not: bool| if not { Not(Box::new(c)) } else { c };
    Ok(match e {
        Expr::And(..) => And(all(e)?),
        Expr::Or(..) => Or(all(e)?),
        Expr::Not(a) => match opposite(a) {
            Some(e) => of_where(&e, schema)?,
            None => match &**a {
                // (Elasticsearch cannot write this one)
                Expr::Col(..) => Eq(col(a)?, Lit(false.into(), false)),
                a => of_where(a, schema)?.not(),
            },
        },
        Expr::Bool(b) => [False, True][*b as usize].clone(),
        Expr::Null => False,
        Expr::Col(..) => Eq(col(e)?, Lit(true.into(), false)),
        Expr::Cmp(op, l, r) => {
            let (of, v, flipped) = match (lit(l)?, lit(r)?) {
                (None, Some(v)) => (col(l)?, v, false),
                (Some(v), None) => (col(r)?, v, true),
                _ => return Err(refused()),
            };
            compared(op, of, v, flipped)
        }
        Expr::IsNull(a, not) => Null(col(a)?, !not),
        Expr::In(a, list, not) => {
            let mut values = Vec::new();
            let mut seen = std::collections::HashSet::new();
            for x in list {
                let v = lit(x)?.ok_or_else(refused)?;
                crate::memgov::made(64 + crate::util::json_heap(&v.0), "<sql>");
                if seen.insert((v.0.to_string(), v.1)) {
                    values.push(v);
                }
            }
            maybe(In(col(a)?, values), *not)
        }
        Expr::Between(a, from, to, not) => {
            let from = lit(from)?.ok_or_else(refused)?;
            let to = lit(to)?.ok_or_else(refused)?;
            maybe(Range(col(a)?, Some((from, true)), Some((to, true))), *not)
        }
        Expr::Like(a, p, not) => {
            let c = if !p.is_empty() && p.chars().all(|c| c == '%') {
                Null(col(a)?, false)
            } else if !p.is_empty() && !p.contains(['%', '_']) {
                Eq(col(a)?, Lit(p.clone().into(), false))
            } else {
                let q = single_condition(&Expr::Like(a.clone(), p.clone(), false), schema)?;
                let (field, pattern) = q["wildcard"]
                    .as_object()
                    .and_then(|o| o.iter().next())
                    .map(|(f, v)| (f.clone(), v["value"].clone()))
                    .ok_or_else(refused)?;
                Query(json!({"wildcard": {field: {"wildcard": pattern, "boost": 1.0}}}))
            };
            match c {
                c if *not => c.not(),
                c => c,
            }
        }
        e => {
            let mut q = single_condition(e, schema)?;
            if let Some(f) = q.pointer_mut("/multi_match/fields") {
                let mut fields: Vec<String> = f
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(J::as_str)
                    .map(|f| match f.split_once('^') {
                        Some((n, b)) => format!("{n}^{:?}", b.parse::<f32>().unwrap_or(1.0)),
                        None => format!("{f}^1.0"),
                    })
                    .collect();
                fields.sort();
                fields.dedup();
                *f = json!(fields);
            }
            if let Some(q) = q.pointer_mut("/query_string") {
                q["fields"] = json!([]);
            }
            Query(q)
        }
    })
}

fn compared(op: &str, of: Of, v: Lit, flipped: bool) -> Cond {
    match (op, flipped) {
        // (`b = true` is `b`)
        ("=", _) => Eq(of, v),
        ("!=", _) => Ne(of, v),
        (">", false) | ("<", true) => Range(of, Some((v, false)), None),
        (">=", false) | ("<=", true) => Range(of, Some((v, true)), None),
        ("<", _) | (">", _) => Range(of, None, Some((v, false))),
        _ => Range(of, None, Some((v, true))),
    }
}

/// A condition as a query.
fn query(c: &Cond, schema: &Schema) -> EsResult<J> {
    crate::memgov::made(256, "<sql>");
    let name = |of: &Of| match of {
        Of::Col(c, _) => Ok(c.clone()),
        Of::Result(_) => Err(EsError::unsupported("this condition in _sql/translate")),
    };
    let exact = |of: &Of| -> EsResult<String> {
        let c = name(of)?;
        match schema.fields.get(&c) {
            Some(("text", _)) => schema.exact(&c).map_err(EsError::illegal),
            _ => Ok(c),
        }
    };
    const DATE: &str = "strict_date_optional_time_nanos";
    let not = |q: J| json!({"bool": {"must_not": [q], "boost": 1.0}});
    let all = |l: &[Cond], kind: &str| -> EsResult<J> {
        let l = l.iter().map(|c| query(c, schema)).collect::<EsResult<Vec<J>>>()?;
        Ok(json!({"bool": {kind: l, "boost": 1.0}}))
    };
    Ok(match c {
        True => json!({"match_all": {"boost": 1.0}}),
        False => json!({"match_none": {"boost": 1.0}}),
        And(l) => all(l, "must")?,
        Or(l) => all(l, "should")?,
        Not(c) => not(query(c, schema)?),
        Ne(o, v) => not(query(&Eq(o.clone(), v.clone()), schema)?),
        Eq(o, v) if v.1 => query(
            &Range(o.clone(), Some((v.clone(), true)), Some((v.clone(), true))),
            schema,
        )?,
        Eq(o, v) => json!({"term": {exact(o)?: {"value": v.0}}}),
        Null(o, false) => json!({"exists": {"field": name(o)?, "boost": 1.0}}),
        Null(o, true) => not(json!({"exists": {"field": name(o)?, "boost": 1.0}})),
        Range(o, from, to) => {
            let mut r = Map::new();
            for (b, with, without) in [(from, "gte", "gt"), (to, "lte", "lt")] {
                if let Some((v, is)) = b {
                    r.insert(if *is { with } else { without }.into(), v.0.clone());
                }
            }
            let bounds = || [from, to].into_iter().flatten().map(|b| &b.0);
            let dated = bounds().any(|v| v.1);
            let dates = matches!(o, Of::Col(_, true)) && bounds().any(|v| v.0.is_string());
            if dated || dates || from.is_some() && to.is_some() {
                r.insert("time_zone".into(), "Z".into());
            }
            if dated {
                r.insert("format".into(), DATE.into());
            }
            r.insert("boost".into(), json!(1.0));
            json!({"range": {name(o)?: r}})
        }
        In(o, l) => {
            let (dates, others): (Vec<&Lit>, Vec<&Lit>) = l.iter().partition(|v| v.1);
            let mut any = Vec::new();
            for d in dates {
                any.push(query(&Eq(o.clone(), d.clone()), schema)?);
            }
            if !others.is_empty() {
                let l: Vec<&J> = others.iter().map(|v| &v.0).collect();
                any.push(json!({"terms": {exact(o)?: l, "boost": 1.0}}));
            }
            match any.len() {
                1 => any.remove(0),
                _ => json!({"bool": {"should": any, "boost": 1.0}}),
            }
        }
        Query(q) => q.clone(),
    })
}

// ---------------------------------------------------------------- aggregations

/// What a grouped statement asks for.
pub(super) struct Grouped<'a> {
    /// the name, the type and the field of each
    pub groups: &'a [(String, &'static str, String)],
    /// the order the groups come in, and whether it is the opposite one
    pub by: &'a [(usize, bool)],
    pub columns: &'a [Column],
    pub having: Option<&'a Having<'a>>,
    pub size: usize,
}

/// A name that is the same for the same things.
fn id(parts: &[&str]) -> String {
    let all = parts.join("\0");
    format!("{:08x}", rdb_common::hash::hash_bytes(all.as_bytes()) as u32)
}

/// The aggregations, in the order they are asked for first.
struct Aggs<'a> {
    /// function and field
    all: Vec<(&'a str, &'a str)>,
    schema: &'a Schema,
}

impl Aggs<'_> {
    /// Whether the value of a function comes with others of its field.
    fn with_others(&self, func: &str, field: &str) -> bool {
        let of = |f: &str| matches!(f, "MIN" | "MAX" | "AVG" | "SUM");
        func == "SUM" || of(func) && self.all.iter().any(|(f, x)| *x == field && of(f) && *f != func)
    }

    /// The name of an aggregation and the path of the value in it.
    fn path(&self, func: &str, field: &str) -> (String, String) {
        if self.with_others(func, field) {
            let id = id(&["stats", field]);
            let path = format!("{id}.{}", func.to_ascii_lowercase());
            return (id, path);
        }
        let id = id(&[func, field]);
        let path = match func {
            "COUNT_FIELD" => format!("{id}._count"),
            _ => id.clone(),
        };
        (id, path)
    }

    fn body(&self, func: &str, field: &str) -> J {
        if self.with_others(func, field) {
            return json!({"stats": {"field": field}});
        }
        if func != "COUNT_FIELD" {
            return super::agg_body(func, field);
        }
        // (a text is counted by itself, not by its keyword)
        let text = field.rsplit_once('.').map(|t| t.0).filter(|t| {
            let is = self.schema.fields.get(*t).is_some_and(|f| f.0 == "text");
            is && self.schema.exact(t).is_ok_and(|e| e == field)
        });
        json!({"filter": {"exists": {"field": text.unwrap_or(field), "boost": 1.0}}})
    }
}

/// The script of a condition on a group.
struct Script<'a> {
    aggs: &'a Aggs<'a>,
    columns: &'a [Column],
    paths: Map<String, J>,
    params: Map<String, J>,
}

impl Script<'_> {
    fn param(&mut self, v: J) -> String {
        let name = format!("v{}", self.params.len());
        self.params.insert(name.clone(), v);
        format!("params.{name}")
    }

    fn value(&mut self, v: &Lit, date: bool) -> String {
        let p = self.param(v.0.clone());
        match date && v.0.is_string() {
            true => format!("InternalSqlScriptUtils.asDateTime({p})"),
            false => p,
        }
    }

    /// The value of a column, its name, and whether it is a date.
    fn column(&mut self, of: &Of) -> EsResult<(String, String, bool)> {
        let Of::Result(i) = of else {
            return Err(EsError::unsupported("this condition in _sql/translate"));
        };
        let c = &self.columns[*i];
        let Kind::Agg(func, field) = &c.kind else {
            return Err(EsError::unsupported(
                "HAVING of other than aggregates and values in _sql/translate",
            ));
        };
        let (name, path) = match field {
            Some(f) => (id(&[func, f]), self.aggs.path(func, f).1),
            None => (id(&[func]), "_count".to_string()),
        };
        let a = format!("a{}", self.paths.len());
        self.paths.insert(a.clone(), path.into());
        let a = format!("params.{a}");
        let value = match (func.as_str(), c.typ) {
            (_, "datetime") => format!("InternalSqlScriptUtils.asDateTime({a})"),
            ("SUM" | "MIN" | "MAX", t) if super::is_integer(t) => {
                let t = self.param(t.to_ascii_uppercase().into());
                format!("InternalQlScriptUtils.nullSafeCastNumeric({a},{t})")
            }
            _ => a,
        };
        Ok((value, name, c.typ == "datetime"))
    }

    /// The name of a condition and its text.
    fn of(&mut self, c: &Cond) -> EsResult<(String, String)> {
        let safe = |s: String| format!("InternalQlScriptUtils.nullSafeFilter({s})");
        let (name, text) = self.bare(c)?;
        Ok((format!("having.{name}"), safe(text)))
    }

    fn bare(&mut self, c: &Cond) -> EsResult<(String, String)> {
        const IN: &str = "InternalQlScriptUtils";
        Ok(match c {
            And(l) | Or(l) => {
                let (and, mark) = match c {
                    And(_) => ("and", '&'),
                    _ => ("or", '|'),
                };
                let mut parts = l.iter();
                let Some(first) = parts.next() else {
                    return Err(EsError::unsupported("this condition in _sql/translate"));
                };
                let mut all = self.of(first)?;
                let last = l.len() - 1;
                for (i, p) in parts.enumerate() {
                    let b = self.of(p)?;
                    let name = format!("{}_{mark}_{}", all.0, b.0);
                    let text = format!("{IN}.{and}({},{})", all.1, b.1);
                    crate::memgov::made(name.len() + text.len(), "<sql>");
                    all = match i + 1 == last {
                        true => (name, text),
                        false => (format!("having.{name}"), format!("{IN}.nullSafeFilter({text})")),
                    };
                }
                all
            }
            Eq(o, v) | Ne(o, v) => {
                let op = if matches!(c, Eq(..)) { "eq" } else { "neq" };
                let (a, name, date) = self.column(o)?;
                let v = self.value(v, date);
                (name, format!("{IN}.{op}({a},{v})"))
            }
            Range(o, from, to) => {
                let mut sides = Vec::new();
                let mut name = String::new();
                for (b, with, without) in [(from, "gte", "gt"), (to, "lte", "lt")] {
                    let Some((v, is)) = b else { continue };
                    let (a, n, date) = self.column(o)?;
                    let v = self.value(v, date);
                    name = n;
                    sides.push((if *is { with } else { without }, a, v));
                }
                let text = match &sides[..] {
                    [(op, a, v)] => format!("{IN}.{op}({a},{v})"),
                    all => {
                        let all: Vec<String> = all.iter().map(|(op, a, v)| format!("{IN}.{op}({a}, {v})")).collect();
                        format!("{IN}.and({})", all.join(", "))
                    }
                };
                (name, text)
            }
            In(o, l) => {
                let (a, name, _) = self.column(o)?;
                let v = self.param(l.iter().map(|v| v.0.clone()).collect());
                (name, format!("{IN}.in({a}, {v})"))
            }
            Null(o, is) => {
                let (a, name, _) = self.column(o)?;
                let f = if *is { "isNull" } else { "isNotNull" };
                (id(&[&name, f]), format!("{IN}.{f}({a})"))
            }
            Not(c) => {
                let (name, text) = self.bare(c)?;
                (id(&[&name, "not"]), format!("{IN}.not({text})"))
            }
            True | False | Query(_) => return Err(EsError::unsupported("this condition in _sql/translate")),
        })
    }
}

/// A condition of HAVING.
fn of_having(h: &Having, columns: &[Column]) -> EsResult<Cond> {
    let refused = || EsError::unsupported("HAVING of other than aggregates and values in _sql/translate");
    let lit = |v: &J| Lit(v.clone(), false);
    Ok(match h {
        Having::And(a, b) => pair(of_having(a, columns)?, of_having(b, columns)?, true),
        Having::Or(a, b) => pair(of_having(a, columns)?, of_having(b, columns)?, false),
        Having::Not(a) => of_having(a, columns)?.not(),
        Having::Is(i) => match &columns[*i].kind {
            Kind::Expr(Expr::Bool(b)) => [False, True][*b as usize].clone(),
            _ => return Err(refused()),
        },
        Having::Cmp(op, l, r) => match (l, r) {
            (Side::At(..), Side::Is(J::Null)) | (Side::Is(J::Null), Side::At(..)) => False,
            (Side::At(i, _), Side::Is(v)) => compared(op, Of::Result(*i), lit(v), false),
            (Side::Is(v), Side::At(i, _)) => compared(op, Of::Result(*i), lit(v), true),
            _ => return Err(refused()),
        },
        Having::IsNull(Side::At(i, _), not) => Null(Of::Result(*i), !not),
        Having::In(Side::At(i, _), list) => {
            let mut values: Vec<Lit> = Vec::new();
            for s in list {
                crate::util::paced(values.len());
                match s {
                    Side::Is(J::Null) => {}
                    Side::Is(v) if values.iter().any(|x| x.0 == *v) => {}
                    Side::Is(v) => values.push(lit(v)),
                    _ => return Err(refused()),
                }
            }
            In(Of::Result(*i), values)
        }
        _ => return Err(refused()),
    })
}

// ---------------------------------------------------------------- the search

/// The search of a statement, as far as its rows decide it.
pub(super) struct Found<'a> {
    ask: &'a Ask,
    sel: &'a Select,
    schema: &'a Schema,
    query: Option<J>,
}

impl<'a> Found<'a> {
    pub(super) fn new(ask: &'a Ask, sel: &'a Select, schema: &'a Schema) -> EsResult<Found<'a>> {
        let mut f = Found {
            ask,
            sel,
            schema,
            query: None,
        };
        let of = match &sel.filter {
            Some(e) => simplified(of_where(e, schema)?),
            None => True,
        };
        if of == False || sel.limit == Some(0) {
            return Err(f.nothing());
        }
        if of != True {
            f.query = Some(query(&of, schema)?);
        }
        if let Some(filter) = &ask.filter {
            f.query = Some(match f.query.take() {
                Some(q) => json!({"bool": {"must": [q], "filter": [filter], "boost": 1.0}}),
                None => json!({"bool": {"filter": [filter], "boost": 1.0}}),
            });
        }
        Ok(f)
    }

    fn nothing(&self) -> EsError {
        EsError::new(
            400,
            "planning_exception",
            format!(
                "Cannot generate a query DSL for an SQL query that either its WHERE clause evaluates to FALSE or \
                 doesn't operate on a table (missing a FROM clause), sql statement: [{}]",
                self.ask.query
            ),
        )
    }

    fn head(&self, size: usize) -> J {
        let mut s = json!({ "size": size });
        if let Some(q) = &self.query {
            s["query"] = q.clone();
        }
        s["_source"] = false.into();
        s
    }

    /// The search for rows: what they read, and the order they are in.
    pub(super) fn rows(self, size: usize, fields: Vec<J>, sort: Vec<J>) -> EsResult<J> {
        let mut s = self.head(size);
        if !fields.is_empty() {
            s["fields"] = J::Array(fields);
        }
        s["sort"] = match sort.is_empty() {
            true => json!([{"_doc": {"order": "asc"}}]),
            false => J::Array(sort),
        };
        fn scored(e: &Expr) -> bool {
            matches!(e, Expr::Func(f, ..) if f == "SCORE")
        }
        if self.sel.items.iter().any(|i| scored(&i.expr)) {
            s["track_scores"] = true.into();
        }
        s["track_total_hits"] = (-1).into();
        Ok(s)
    }

    /// The search for groups. `hidden`: function, field and type of the aggregates in expressions.
    pub(super) fn groups(self, g: Grouped, hidden: Vec<(&str, Option<&str>, &str)>) -> EsResult<J> {
        let shown = g.columns.iter().filter_map(|c| match &c.kind {
            Kind::Agg(func, field) => Some((func.as_str(), field.as_deref())),
            _ => None,
        });
        let asked: Vec<(&str, Option<&str>)> = shown.chain(hidden.iter().map(|h| (h.0, h.1))).collect();
        let mut aggs = Aggs {
            all: vec![],
            schema: self.schema,
        };
        for (func, field) in &asked {
            crate::util::paced(aggs.all.len());
            if let Some(f) = field.filter(|f| !aggs.all.contains(&(*func, *f))) {
                aggs.all.push((func, f));
            }
        }
        let mut below = Map::new();
        for (func, field) in &aggs.all {
            crate::memgov::made(256 + field.len(), "<sql>");
            below.insert(aggs.path(func, field).0, aggs.body(func, field));
        }
        let having = g.having.map(|h| of_having(h, g.columns).map(simplified)).transpose()?;
        if having == Some(False) {
            return Err(self.nothing());
        }
        let counted = g.groups.is_empty() && asked.iter().any(|a| a.1.is_none());
        let mut s = self.head(0);
        if g.groups.is_empty() && aggs.all.is_empty() {
            // (a condition on the number of the rows alone Elasticsearch leaves out, too, though it looks at it)
            s["sort"] = json!([{"_doc": {"order": "asc"}}]);
        }
        s["track_total_hits"] = if counted { i32::MAX } else { -1 }.into();
        if g.groups.is_empty() && aggs.all.is_empty() {
            return Ok(s);
        }
        if let Some(c) = having.filter(|c| *c != True) {
            let mut script = Script {
                aggs: &aggs,
                columns: g.columns,
                paths: Map::new(),
                params: Map::new(),
            };
            let (name, source) = script.of(&c)?;
            let mut of = json!({"source": source, "lang": "painless"});
            if !script.params.is_empty() {
                of["params"] = J::Object(script.params);
            }
            let filter = json!({"buckets_path": script.paths, "script": of, "gap_policy": "skip"});
            below.insert(name, json!({ "bucket_selector": filter }));
        }
        let mut by = match g.groups.is_empty() {
            true => json!({"filters": {
                "filters": [{"match_all": {"boost": 1.0}}], "other_bucket": false, "other_bucket_key": "_other_",
                "keyed": true,
            }}),
            false => {
                let mut seen = std::collections::HashSet::new();
                let sources: Vec<J> = (g.by.iter())
                    .filter(|(i, _)| seen.insert(&g.groups[*i].2))
                    .map(|(i, desc)| {
                        let field = &g.groups[*i].2;
                        let order = if *desc { "desc" } else { "asc" };
                        let of = json!({"field": field, "missing_bucket": true, "order": order});
                        json!({id(&["group", field]): {"terms": of}})
                    })
                    .collect();
                json!({"composite": {"size": g.size, "sources": sources}})
            }
        };
        if !below.is_empty() {
            by["aggregations"] = J::Object(below);
        }
        s["aggregations"] = json!({ "groupby": by });
        Ok(s)
    }
}
