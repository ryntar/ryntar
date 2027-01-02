//! `java.util.stream`: what is asked for is made one by one, through the steps of the stream.
use super::call::{compared, fitted};
use super::coll::{self, Iter};
use super::fault::{thrown, NO_REASON};
use super::ir::N;
use super::misc::{Obj, Of, Stats};
use super::run::Run;
use super::types::{table, Prim, Ty};
use super::*;

#[derive(Debug)]
pub struct Stream {
    pub of: N,
    from: From,
    /// one that was asked for already (`iterator().hasNext()`)
    ahead: Option<V>,
    /// how many steps it has
    steps: u32,
}

#[derive(Debug)]
enum From {
    /// it was used, or is at work
    Used,
    Iter(Iter),
    /// (the end is not in it, and may be one more than a `long` is)
    Range(i128, i128),
    Concat(Box<Stream>, Box<Stream>),
    /// the function, and what its results have to be
    Map(Box<Stream>, V, N),
    Conv(Box<Stream>, Prim),
    Filter(Box<Stream>, V),
    Peek(Box<Stream>, V),
    Flat(Box<Stream>, V, Option<Box<Stream>>),
    Limit(Box<Stream>, i64),
    Skip(Box<Stream>, i64),
    Distinct(Box<Stream>, Table<()>),
    Sorted(Box<Stream>, Option<V>, Option<std::vec::IntoIter<V>>),
}

/// The most steps of one stream: each is a call within a call.
const MAX_STEPS: u32 = 500;

fn prim(n: N) -> Option<Prim> {
    match n {
        N::Int => Some(Prim::Int),
        N::Long => Some(Prim::Long),
        N::Double => Some(Prim::Double),
        _ => None,
    }
}

/// `v` as an element of a stream.
fn element(v: V, n: N) -> EsResult<V> {
    match prim(n) {
        Some(p) => fitted(v, table().of_prim(p)),
        None => Ok(v),
    }
}

/// A stream of values that are there.
pub fn of(n: N, l: Vec<V>) -> V {
    V::obj(Obj::Stream(Stream::new(n, Iter::Items(l.into_iter(), ""))))
}

/// Tells the iterator over a stream what that has now and had not: see [`Run::keeps`].
fn keep<'v>(run: &mut Run, l: impl IntoIterator<Item = &'v V>) {
    if let Some(k) = &mut run.keeps {
        k.extend(l.into_iter().filter(|v| v.is_container()).cloned());
    }
}

impl Stream {
    pub fn new(of: N, it: Iter) -> Stream {
        Stream::from(of, From::Iter(it), 0)
    }

    /// The class of Java it is of.
    pub fn shown(&self) -> &'static str {
        match (self.steps, self.of) {
            (0, N::Int) => "java.util.stream.IntPipeline.Head",
            (0, N::Long) => "java.util.stream.LongPipeline.Head",
            (0, N::Double) => "java.util.stream.DoublePipeline.Head",
            (0, _) => "java.util.stream.ReferencePipeline.Head",
            _ => "$anonymous",
        }
    }

    fn from(of: N, from: From, steps: u32) -> Stream {
        Stream {
            of,
            from,
            ahead: None,
            steps,
        }
    }

    /// Counts `by` steps around it, at itself and at what it reads from.
    fn deepen(&mut self, by: u32) {
        self.steps += by;
        match &mut self.from {
            From::Concat(a, b) => {
                a.deepen(by);
                b.deepen(by);
            }
            From::Map(s, ..)
            | From::Conv(s, _)
            | From::Filter(s, _)
            | From::Peek(s, _)
            | From::Flat(s, ..)
            | From::Limit(s, _)
            | From::Skip(s, _)
            | From::Distinct(s, _)
            | From::Sorted(s, ..) => s.deepen(by),
            From::Used | From::Iter(_) | From::Range(..) => {}
        }
    }

    pub fn inner(&self, f: &mut dyn FnMut(&V)) {
        self.ahead.iter().for_each(&mut *f);
        match &self.from {
            From::Iter(i) => i.inner(f),
            From::Concat(a, b) => {
                a.inner(f);
                b.inner(f);
            }
            From::Map(s, v, _) | From::Filter(s, v) | From::Peek(s, v) => {
                f(v);
                s.inner(f);
            }
            From::Flat(s, v, now) => {
                f(v);
                s.inner(f);
                now.iter().for_each(|s| s.inner(f));
            }
            From::Sorted(s, by, now) => {
                by.iter().for_each(&mut *f);
                s.inner(f);
                now.iter().for_each(|l| l.as_slice().iter().for_each(&mut *f));
            }
            From::Conv(s, _) | From::Limit(s, _) | From::Skip(s, _) | From::Distinct(s, _) => s.inner(f),
            From::Used | From::Range(..) => {}
        }
    }

    /// Whether there is one more, which it keeps.
    pub fn peeked(&mut self, run: &mut Run) -> EsResult<bool> {
        if self.ahead.is_none() {
            self.ahead = self.next(run)?;
            keep(run, &self.ahead);
        }
        Ok(self.ahead.is_some())
    }

    pub fn next(&mut self, run: &mut Run) -> EsResult<Option<V>> {
        if let Some(v) = self.ahead.take() {
            return Ok(Some(v));
        }
        stack()?;
        run.tick()?;
        let (of, steps) = (self.of, self.steps);
        Ok(match &mut self.from {
            From::Used => None,
            From::Iter(i) => i.next(run)?,
            From::Range(i, end) => (*i < *end).then(|| {
                *i += 1;
                num::to(prim(of).unwrap_or(Prim::Long), &V::Int((*i - 1) as i64))
            }),
            From::Concat(a, b) => match a.next(run)? {
                Some(v) => Some(v),
                None => b.next(run)?,
            },
            From::Map(s, f, to) => match s.next(run)? {
                Some(v) => Some(element(run.call(f, &[v])?, *to)?),
                None => None,
            },
            From::Conv(s, p) => s.next(run)?.map(|v| num::to(*p, &v)),
            From::Filter(s, f) => loop {
                let Some(v) = s.next(run)? else { return Ok(None) };
                if run.test(f, std::slice::from_ref(&v))? {
                    break Some(v);
                }
            },
            From::Peek(s, f) => match s.next(run)? {
                Some(v) => {
                    run.call(f, std::slice::from_ref(&v))?;
                    Some(v)
                }
                None => None,
            },
            From::Flat(s, f, now) => loop {
                if let Some(n) = now {
                    if let Some(v) = n.next(run)? {
                        break Some(v);
                    }
                    *now = None;
                }
                let Some(v) = s.next(run)? else { return Ok(None) };
                match run.call(f, &[v])? {
                    V::Null => {}
                    v @ V::Obj(_) => {
                        let mut s = taken(&v)?;
                        s.inner(&mut |v| keep(run, [v]));
                        // (a stream in a stream in a stream: each is a call within a call, as the steps are)
                        if s.steps + steps >= MAX_STEPS {
                            return Err(super::err(format!("more than [{MAX_STEPS}] steps of a stream")));
                        }
                        s.deepen(steps + 1);
                        *now = Some(Box::new(s));
                    }
                    v => return Err(call::class_cast(&v, "java.util.stream.Stream")),
                }
            },
            From::Limit(s, n) => match *n > 0 {
                true => {
                    *n -= 1;
                    s.next(run)?
                }
                false => None,
            },
            From::Skip(s, n) => {
                while *n > 0 {
                    *n -= 1;
                    if s.next(run)?.is_none() {
                        *n = 0;
                    }
                }
                s.next(run)?
            }
            From::Distinct(s, seen) => loop {
                let Some(v) = s.next(run)? else { return Ok(None) };
                grown(seen.len(), "set")?;
                copied(1)?;
                if seen.insert(v.key()?, ()).is_none() {
                    break Some(v);
                }
            },
            From::Sorted(s, by, now) => {
                if now.is_none() {
                    let l = s.all(run)?;
                    let n = l.len();
                    // (and each comparison of two)
                    work_checked(n)?;
                    let l = sorted(l, |x, y| compared(run, by.as_ref(), x, y))?;
                    keep(run, &l);
                    *now = Some(l.into_iter());
                }
                now.as_mut().and_then(|l| l.next())
            }
        })
    }

    /// All that is left of it.
    pub fn all(&mut self, run: &mut Run) -> EsResult<Vec<V>> {
        let mut out = Vec::new();
        while let Some(v) = self.next(run)? {
            grown(out.len(), "list")?;
            if out.len() % 64 == 0 {
                copied(64)?;
            }
            out.push(v);
        }
        Ok(out)
    }
}

/// Takes a stream out of its value: one is used once.
fn taken(v: &V) -> EsResult<Stream> {
    let V::Obj(o) = v else { return Err(coll::null()) };
    let mut o = o.changing()?;
    let Obj::Stream(s) = &mut *o else {
        return Err(call::class_cast_name(o.class_name(), "java.util.stream.Stream"));
    };
    if matches!(s.from, From::Used) {
        return Err(thrown(
            "illegal_state_exception",
            "stream has already been operated upon or closed",
        ));
    }
    let of = s.of;
    Ok(std::mem::replace(s, Stream::from(of, From::Used, 0)))
}

fn optional(n: N, v: Option<V>) -> V {
    let of = match n {
        N::Int => Of::Int,
        N::Long => Of::Long,
        N::Double => Of::Double,
        _ => Of::Any,
    };
    Obj::Optional(of, v).into()
}

/// A method of a stream.
pub fn method(run: &mut Run, o: &Shared<Obj>, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let this = V::Obj(o.clone());
    if name == "close" {
        return Ok(Some(V::Null));
    }
    if name == "isParallel" {
        return Ok(Some(V::Bool(false)));
    }
    let mut s = taken(&this)?;
    let n = s.of;
    let steps = s.steps + 1;
    if steps > MAX_STEPS {
        return Err(err(format!("a stream has more than [{MAX_STEPS}] steps")));
    }
    let next = |of: N, from: From| Ok(Some(V::obj(Obj::Stream(Stream::from(of, from, steps)))));
    let f = || a.first().cloned().unwrap_or(V::Null);
    let size = |what: &str| match a.first().and_then(num::int).unwrap_or(0) {
        i if i < 0 => Err(thrown("illegal_argument_exception", i.to_string())),
        i => {
            let _ = what;
            Ok(i)
        }
    };
    made(128);
    match name {
        "sequential" | "unordered" => return next(n, s.from),
        "map" => return next(n, From::Map(Box::new(s), f(), n)),
        "mapToInt" => return next(N::Int, From::Map(Box::new(s), f(), N::Int)),
        "mapToLong" => return next(N::Long, From::Map(Box::new(s), f(), N::Long)),
        "mapToDouble" => return next(N::Double, From::Map(Box::new(s), f(), N::Double)),
        "mapToObj" => return next(N::Def, From::Map(Box::new(s), f(), N::Def)),
        "boxed" => return next(N::Def, From::Skip(Box::new(s), 0)),
        "asLongStream" => return next(N::Long, From::Conv(Box::new(s), Prim::Long)),
        "asDoubleStream" => return next(N::Double, From::Conv(Box::new(s), Prim::Double)),
        "filter" => return next(n, From::Filter(Box::new(s), f())),
        "peek" => return next(n, From::Peek(Box::new(s), f())),
        "flatMap" => return next(n, From::Flat(Box::new(s), f(), None)),
        "flatMapToInt" => return next(N::Int, From::Flat(Box::new(s), f(), None)),
        "flatMapToLong" => return next(N::Long, From::Flat(Box::new(s), f(), None)),
        "flatMapToDouble" => return next(N::Double, From::Flat(Box::new(s), f(), None)),
        "limit" => return next(n, From::Limit(Box::new(s), size(name)?)),
        "skip" => return next(n, From::Skip(Box::new(s), size(name)?)),
        "distinct" => return next(n, From::Distinct(Box::new(s), Table::default())),
        "sorted" => return next(n, From::Sorted(Box::new(s), a.first().cloned(), None)),
        "iterator" => return Ok(Some(Obj::Iter(Iter::Stream(Box::new(s))).into())),
        _ => {}
    }
    Ok(Some(match name {
        "forEach" | "forEachOrdered" => {
            while let Some(v) = s.next(run)? {
                run.call(&a[0], &[v])?;
            }
            V::Null
        }
        "anyMatch" | "allMatch" | "noneMatch" => {
            while let Some(v) = s.next(run)? {
                if run.test(&a[0], &[v])? != (name == "allMatch") {
                    return Ok(Some(V::Bool(name == "anyMatch")));
                }
            }
            V::Bool(name != "anyMatch")
        }
        "count" => {
            let mut n = 0;
            while s.next(run)?.is_some() {
                n += 1;
            }
            V::Int(n)
        }
        "findFirst" | "findAny" => match s.next(run)? {
            Some(V::Null) => return Err(coll::null()),
            v => optional(n, v),
        },
        "max" | "min" if n != N::Def => {
            let mut best: Option<V> = None;
            while let Some(v) = s.next(run)? {
                best = Some(match best {
                    None => v,
                    Some(b) => match (&b, &v) {
                        (V::Num(x), V::Num(y)) => V::Num(match name {
                            "max" => misc::java_max(*x, *y),
                            _ => misc::java_min(*x, *y),
                        }),
                        _ => {
                            let o = compare(&v, &b)?;
                            if o.is_gt() && name == "max" || o.is_lt() && name == "min" {
                                v
                            } else {
                                b
                            }
                        }
                    },
                });
            }
            optional(n, best)
        }
        "max" | "min" => {
            let mut best: Option<V> = None;
            while let Some(v) = s.next(run)? {
                best = Some(match best {
                    None => v,
                    Some(b) => {
                        let o = compared(run, Some(&a[0]), &b, &v)?;
                        // (`BinaryOperator.maxBy` keeps the first of two equal ones)
                        if name == "max" && o.is_ge() || name == "min" && o.is_le() {
                            b
                        } else {
                            v
                        }
                    }
                });
            }
            if matches!(best, Some(V::Null)) {
                return Err(coll::null());
            }
            optional(n, best)
        }
        "reduce" if a.len() == 1 => {
            let mut sum: Option<V> = None;
            while let Some(v) = s.next(run)? {
                sum = Some(match sum {
                    None => v,
                    Some(x) => element(run.call(&a[0], &[x, v])?, n)?,
                });
            }
            if matches!(sum, Some(V::Null)) {
                return Err(coll::null());
            }
            optional(n, sum)
        }
        "reduce" => {
            let mut sum = a[0].clone();
            while let Some(v) = s.next(run)? {
                sum = element(run.call(&a[1], &[sum, v])?, n)?;
            }
            sum
        }
        "collect" if a.len() == 3 => {
            let to = run.call(&a[0], &[])?;
            while let Some(v) = s.next(run)? {
                run.call(&a[1], &[to.clone(), v])?;
            }
            to
        }
        "collect" => {
            let V::Obj(c) = &a[0] else { return Err(coll::null()) };
            let l = s.all(run)?;
            let c = c.borrow();
            let Obj::Collector(c) = &*c else {
                return Err(call::class_cast(&a[0], "java.util.stream.Collector"));
            };
            c.collect(run, l)?
        }
        "sum" | "average" | "summaryStatistics" => {
            let mut st = Stats::new(match n {
                N::Int => Of::Int,
                N::Long => Of::Long,
                _ => Of::Double,
            });
            while let Some(v) = s.next(run)? {
                st.add(&v);
            }
            match name {
                "summaryStatistics" => Obj::Stats(st).into(),
                "average" => optional(N::Double, (st.n > 0).then(|| V::Num(st.mean()))),
                _ => match n {
                    N::Int => V::I32(st.whole as i32),
                    N::Long => V::Int(st.whole),
                    _ => V::Num(st.sum.total()),
                },
            }
        }
        "toArray" => {
            let l = s.all(run)?;
            match a.first() {
                None => V::arr(l, prim(n).map_or(Ty::DEF, |p| table().of_prim(p)).array()),
                Some(f) => {
                    let to = run.call(f, &[V::I32(l.len() as i32)])?;
                    let V::Arr(t, ty) = &to else {
                        return Err(call::class_cast(&to, "[Ljava.lang.Object;"));
                    };
                    let room = t.borrow().len();
                    if room < l.len() {
                        return Err(call::outside(room as i64, room, true));
                    }
                    for v in &l {
                        if !call::is(v, ty.item()) && !matches!(v, V::Null) {
                            return Err(thrown("array_store_exception", v.java_name()));
                        }
                    }
                    let mut t = t.putting(false, &l)?;
                    l.into_iter().enumerate().for_each(|(i, v)| t[i] = v);
                    to.clone()
                }
            }
        }
        _ => return Ok(None),
    }))
}

/// The functions of `Stream`, `IntStream`...
pub fn fixed(class: &str, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let n = match class {
        "java.util.stream.IntStream" => N::Int,
        "java.util.stream.LongStream" => N::Long,
        "java.util.stream.DoubleStream" => N::Double,
        "java.util.stream.Stream" => N::Def,
        _ => return Ok(None),
    };
    let int = |i: usize| a.get(i).and_then(num::int).unwrap_or(0);
    let new = |from: From, steps: u32| V::obj(Obj::Stream(Stream::from(n, from, steps)));
    Ok(Some(match name {
        "empty" => of(n, Vec::new()),
        "of" => of(n, a[0].items()?.ok_or_else(coll::null)?),
        "builder" => Obj::Builder(n, Vec::new()).into(),
        "range" => new(From::Range(int(0) as i128, int(1) as i128), 0),
        "rangeClosed" => new(From::Range(int(0) as i128, int(1) as i128 + 1), 0),
        "concat" => {
            let (x, y) = (taken(&a[0])?, taken(&a[1])?);
            let steps = x.steps.max(y.steps) + 1;
            if steps > MAX_STEPS {
                return Err(err(format!("a stream has more than [{MAX_STEPS}] steps")));
            }
            new(From::Concat(Box::new(x), Box::new(y)), steps)
        }
        _ => return Ok(None),
    }))
}

/// What `Collectors` makes.
#[derive(Clone, Debug)]
pub enum Collector {
    List,
    Set,
    To(V),
    Joining(String, String, String),
    Counting,
    Sum(Of, V),
    Mean(Of, V),
    Summary(Of, V),
    /// `true`: the largest
    Best(bool, V),
    /// what it begins with, what is made of each, and how two become one
    Reducing(Option<V>, Option<V>, V),
    Mapping(V, Box<V>),
    Grouping(V, Option<V>, Option<Box<V>>),
    Parting(V, Option<Box<V>>),
    Map(V, V, Option<V>, Option<V>),
    Then(Box<V>, V),
    Own(V, V, Option<V>),
}

impl Collector {
    pub fn inner(&self, f: &mut dyn FnMut(&V)) {
        use Collector::*;
        match self {
            List | Set | Joining(..) | Counting => {}
            To(a) | Sum(_, a) | Mean(_, a) | Summary(_, a) | Best(_, a) => f(a),
            Mapping(a, b) | Then(b, a) => {
                f(a);
                f(b);
            }
            Reducing(a, b, c) => {
                a.iter().chain(b).for_each(&mut *f);
                f(c);
            }
            Grouping(a, b, c) => {
                f(a);
                b.iter().for_each(&mut *f);
                c.iter().for_each(|c| f(c));
            }
            Parting(a, c) => {
                f(a);
                c.iter().for_each(|c| f(c));
            }
            Map(a, b, c, d) => {
                f(a);
                f(b);
                c.iter().chain(d).for_each(&mut *f);
            }
            Own(a, b, c) => {
                f(a);
                f(b);
                c.iter().for_each(f);
            }
        }
    }

    fn collect(&self, run: &mut Run, l: Vec<V>) -> EsResult<V> {
        use Collector::*;
        stack()?;
        run.tick()?;
        let under = |run: &mut Run, c: &V, l: Vec<V>| -> EsResult<V> {
            let V::Obj(o) = c else { return Err(coll::null()) };
            let o = o.borrow();
            match &*o {
                Obj::Collector(c) => c.collect(run, l),
                _ => Err(call::class_cast(c, "java.util.stream.Collector")),
            }
        };
        let number = |run: &mut Run, of: Of, f: &V, v: V| -> EsResult<V> {
            let v = run.call(f, &[v])?;
            element(
                v,
                match of {
                    Of::Int => N::Int,
                    Of::Long => N::Long,
                    _ => N::Double,
                },
            )
        };
        Ok(match self {
            List => {
                copied(l.len())?;
                V::list(l)
            }
            Set => {
                copied(l.len())?;
                let mut t = Table::hashed();
                for v in &l {
                    t.insert(v.key()?, ());
                }
                V::set(t)
            }
            To(f) => {
                let to = run.call(f, &[])?;
                for v in l {
                    coll::add(run, &to, v)?;
                }
                to
            }
            Joining(sep, before, after) => {
                for v in &l {
                    let text = matches!(v, V::Obj(o) if matches!(&*o.borrow(), Obj::Text(..)));
                    if !text && !matches!(v, V::Str(_) | V::Null) {
                        return Err(call::class_cast(v, "java.lang.CharSequence"));
                    }
                }
                let V::Str(s) = joined(l.iter(), sep)? else {
                    return Ok(V::Null);
                };
                check_len(s.len() + before.len() + after.len())?;
                match before.is_empty() && after.is_empty() {
                    true => V::Str(s),
                    false => V::str(format!("{before}{s}{after}")),
                }
            }
            Counting => V::Int(l.len() as i64),
            Sum(of, f) | Mean(of, f) | Summary(of, f) => {
                let mut st = Stats::new(*of);
                for v in l {
                    st.add(&number(run, *of, f, v)?);
                }
                match self {
                    Sum(Of::Int, _) => V::I32(st.whole as i32),
                    Sum(Of::Long, _) => V::Int(st.whole),
                    Sum(..) => V::Num(st.sum.total()),
                    Mean(..) => V::Num(st.mean()),
                    _ => Obj::Stats(st).into(),
                }
            }
            Best(most, by) => {
                let mut best: Option<V> = None;
                for v in l {
                    best = Some(match best {
                        None => v,
                        Some(b) => {
                            let o = compared(run, Some(by), &b, &v)?;
                            if *most && o.is_ge() || !most && o.is_le() {
                                b
                            } else {
                                v
                            }
                        }
                    });
                }
                optional(N::Def, best)
            }
            Reducing(first, map, op) => {
                let mut sum = first.clone();
                for v in l {
                    let v = match map {
                        Some(f) => run.call(f, &[v])?,
                        None => v,
                    };
                    sum = Some(match sum {
                        None => v,
                        Some(x) => run.call(op, &[x, v])?,
                    });
                }
                match first {
                    Some(_) => sum.unwrap_or(V::Null),
                    None => optional(N::Def, sum),
                }
            }
            Mapping(f, c) => {
                let l = l.into_iter().map(|v| run.call(f, &[v]));
                let l = l.collect::<EsResult<Vec<V>>>()?;
                under(run, c, l)?
            }
            Grouping(f, make, c) => {
                let mut groups: indexmap::IndexMap<Key, Vec<V>> = indexmap::IndexMap::new();
                for v in l {
                    let k = match run.call(f, std::slice::from_ref(&v))? {
                        V::Null => {
                            return Err(thrown(
                                "null_pointer_exception",
                                "element cannot be mapped to a null key",
                            ))
                        }
                        k => k.key()?,
                    };
                    copied(1)?;
                    groups.entry(k).or_default().push(v);
                }
                let to = match make {
                    Some(f) => run.call(f, &[])?,
                    None => V::map(Table::hashed()),
                };
                let V::Map(m) = &to else {
                    return Err(call::class_cast(&to, "java.util.Map"));
                };
                for (k, l) in groups {
                    let v = match c {
                        Some(c) => under(run, c, l)?,
                        None => V::list(l),
                    };
                    grown(m.borrow().len(), "map")?;
                    m.borrow().takes(&k, true)?;
                    m.putting(false, [&v])?.insert(k, v);
                }
                to.clone()
            }
            Parting(f, c) => {
                let (mut yes, mut no) = (Vec::new(), Vec::new());
                for v in l {
                    match run.test(f, std::slice::from_ref(&v))? {
                        true => yes.push(v),
                        false => no.push(v),
                    }
                }
                copied(yes.len() + no.len())?;
                let mut t = Table::default();
                for (k, l) in [(false, no), (true, yes)] {
                    let v = match c {
                        Some(c) => under(run, c, l)?,
                        None => V::list(l),
                    };
                    t.insert(Key::Bool(k), v);
                }
                V::map(t)
            }
            Map(key, value, join, make) => {
                let to = match make {
                    Some(f) => run.call(f, &[])?,
                    None => V::map(Table::hashed()),
                };
                let V::Map(m) = &to else {
                    return Err(call::class_cast(&to, "java.util.Map"));
                };
                for v in l {
                    let k = run.call(key, std::slice::from_ref(&v))?;
                    let v = run.call(value, &[v])?;
                    if matches!(v, V::Null) {
                        return Err(coll::null());
                    }
                    let k = k.key()?;
                    m.borrow().takes(&k, true)?;
                    // (as `merge` does it: null is nothing that was there, and nothing that stays)
                    let old = m.borrow().at(&k).filter(|v| !matches!(v, V::Null)).cloned();
                    let v = match (old, join) {
                        (None, _) => v,
                        (Some(old), Some(f)) => run.call(f, &[old, v])?,
                        (Some(old), None) => {
                            return Err(thrown(
                                "illegal_state_exception",
                                format!(
                                    "Duplicate key {} (attempted merging values {} and {})",
                                    key_text(&k),
                                    old.text()?,
                                    v.text()?
                                ),
                            ))
                        }
                    };
                    if matches!(v, V::Null) {
                        m.changing()?.remove(&k);
                        continue;
                    }
                    grown_unless(m.borrow().len(), "map", || m.borrow().at(&k).is_some())?;
                    m.putting(false, [&v])?.insert(k, v);
                }
                to.clone()
            }
            Then(c, f) => {
                let v = under(run, c, l)?;
                run.call(f, &[v])?
            }
            Own(make, add, end) => {
                let to = run.call(make, &[])?;
                for v in l {
                    run.call(add, &[to.clone(), v])?;
                }
                match end {
                    Some(f) => run.call(f, &[to])?,
                    None => to,
                }
            }
        })
    }
}

/// The functions of `Collectors`.
pub fn collectors(name: &str, a: &[V]) -> EsResult<Option<V>> {
    use Collector::*;
    if a.iter().any(|v| matches!(v, V::Null)) && name != "reducing" {
        return Err(thrown("null_pointer_exception", NO_REASON));
    }
    let v = |i: usize| a[i].clone();
    let text = |i: usize| -> EsResult<String> { a.get(i).map_or(Ok(String::new()), V::text) };
    let of = || match name.get(name.len().saturating_sub(3)..) {
        Some("Int") => Of::Int,
        Some("ong") => Of::Long,
        _ => Of::Double,
    };
    let c = match (name, a.len()) {
        ("toList", _) => List,
        ("toSet", _) => Set,
        ("toCollection", _) => To(v(0)),
        ("joining", _) => Joining(text(0)?, text(1)?, text(2)?),
        ("counting", _) => Counting,
        ("summingInt" | "summingLong" | "summingDouble", _) => Sum(of(), v(0)),
        ("averagingInt" | "averagingLong" | "averagingDouble", _) => Mean(of(), v(0)),
        ("summarizingInt" | "summarizingLong" | "summarizingDouble", _) => Summary(of(), v(0)),
        ("maxBy" | "minBy", _) => Best(name == "maxBy", v(0)),
        ("reducing", 1) => Reducing(None, None, v(0)),
        ("reducing", 2) => Reducing(Some(v(0)), None, v(1)),
        ("reducing", _) => Reducing(Some(v(0)), Some(v(1)), v(2)),
        ("mapping", _) => Mapping(v(0), Box::new(v(1))),
        ("groupingBy", 1) => Grouping(v(0), None, None),
        ("groupingBy", 2) => Grouping(v(0), None, Some(Box::new(v(1)))),
        ("groupingBy", _) => Grouping(v(0), Some(v(1)), Some(Box::new(v(2)))),
        ("partitioningBy", n) => Parting(v(0), (n > 1).then(|| Box::new(v(1)))),
        ("toMap", _) => Map(v(0), v(1), a.get(2).cloned(), a.get(3).cloned()),
        ("collectingAndThen", _) => Then(Box::new(v(0)), v(1)),
        ("of", 4) => Own(v(0), v(1), None),
        ("of", 5) => Own(v(0), v(1), Some(v(3))),
        _ => return Ok(None),
    };
    Ok(Some(Obj::Collector(c).into()))
}
