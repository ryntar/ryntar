//! Lists, maps, sets and queues, and how one goes over them.
use std::cmp::Ordering;
use std::rc::Rc;

use super::call::{self, compared, Fun};
use super::fault::{thrown, NO_REASON};
use super::misc::Obj;
use super::run::Run;
use super::stream::Stream;
use super::types::table;
use super::*;

/// An `Iterator`: over a list as it is there, over what a map or set had when it began, or over a stream.
#[derive(Debug)]
pub enum Iter {
    /// the list, the place, its length, the element it gave last; whether it is a `ListIterator`
    List(Shared<Vec<V>>, usize, usize, Option<usize>, bool),
    /// the same back to front
    Back(Vec<V>),
    Items(std::vec::IntoIter<V>, &'static str),
    Vals(Vals, usize),
    /// a map: what is shown of it, its keys, the place, how many it had, the key it gave last
    Map(Shared<Table<V>>, Part, Rc<[Key]>, usize, usize, Option<Key>),
    Set(Shared<Table<()>>, Rc<[Key]>, usize, usize, Option<Key>),
    Stream(Box<Stream>),
}

fn changed() -> EsError {
    thrown("concurrent_modification_exception", NO_REASON)
}

fn no_more() -> EsError {
    thrown("no_such_element_exception", NO_REASON)
}

impl Iter {
    /// What a `for` goes over.
    pub fn over(_run: &mut Run, v: &V) -> EsResult<Iter> {
        Ok(match v {
            V::List(l) if l.kind() == Kind::Heap => Iter::Items(v.items()?.unwrap_or_default().into_iter(), ""),
            V::List(l) | V::Arr(l, _) => Iter::List(l.clone(), 0, l.borrow().len(), None, false),
            V::Vals(d) => Iter::Vals(d.clone(), 0),
            V::View(m, part) => {
                copied_map(&m.borrow())?;
                let keys: Rc<[Key]> = m.borrow().keys().cloned().collect();
                Iter::Map(m.clone(), *part, keys.clone(), 0, keys.len(), None)
            }
            V::Set(s) => {
                copied_map(&s.borrow())?;
                let keys: Rc<[Key]> = s.borrow().keys().cloned().collect();
                Iter::Set(s.clone(), keys.clone(), 0, keys.len(), None)
            }
            V::Obj(o) if matches!(&*o.borrow(), Obj::Path(..)) => {
                let l = host::path_items(&o.borrow())?;
                Iter::Items(l.into_iter(), "")
            }
            V::Null => {
                return Err(thrown(
                    "null_pointer_exception",
                    "cannot access method/field [iterator] from a null def reference",
                ))
            }
            v => match v.items()? {
                Some(l) => Iter::Items(l.into_iter(), ""),
                None => {
                    return Err(thrown(
                        "illegal_argument_exception",
                        format!("Cannot iterate over [{}]", v.type_name()),
                    ))
                }
            },
        })
    }

    pub fn class_name(&self) -> &'static str {
        match self {
            Iter::List(.., true) => "java.util.ListIterator",
            Iter::Items(_, c) if !c.is_empty() => c,
            _ => "java.util.Iterator",
        }
    }

    pub fn inner(&self, f: &mut dyn FnMut(&V)) {
        match self {
            Iter::List(l, ..) => f(&V::List(l.clone())),
            Iter::Back(l) => l.iter().for_each(f),
            Iter::Items(l, _) => l.as_slice().iter().for_each(f),
            Iter::Map(m, ..) => f(&V::Map(m.clone())),
            Iter::Stream(s) => s.inner(f),
            Iter::Vals(..) | Iter::Set(..) => {}
        }
    }

    pub fn has_next(&mut self, run: &mut Run) -> EsResult<bool> {
        Ok(match self {
            Iter::List(l, i, ..) => *i != l.borrow().len(),
            Iter::Back(l) => !l.is_empty(),
            Iter::Items(l, _) => l.len() > 0,
            Iter::Vals(d, i) => *i < d.len(),
            Iter::Map(_, _, keys, i, ..) => *i < keys.len(),
            Iter::Set(_, keys, i, ..) => *i < keys.len(),
            Iter::Stream(s) => s.peeked(run)?,
        })
    }

    pub fn next(&mut self, run: &mut Run) -> EsResult<Option<V>> {
        Ok(match self {
            Iter::List(l, i, n, last, _) => {
                let l = l.borrow();
                if *i == l.len() {
                    return Ok(None);
                }
                if l.len() != *n {
                    return Err(changed());
                }
                *last = Some(*i);
                *i += 1;
                Some(l[*i - 1].clone())
            }
            Iter::Back(l) => l.pop(),
            Iter::Items(l, _) => l.next(),
            Iter::Vals(d, i) => {
                *i += 1;
                (*i <= d.len()).then(|| d.at(*i - 1))
            }
            Iter::Map(m, part, keys, i, n, last) => {
                let Some(k) = keys.get(*i) else { return Ok(None) };
                let t = m.borrow();
                let Some(v) = t.at(k).filter(|_| t.len() == *n) else {
                    return Err(changed());
                };
                *i += 1;
                *last = Some(k.clone());
                Some(match part {
                    Part::Keys => V::from_key(k),
                    Part::Values => v.clone(),
                    Part::Entries => Pair::of(m, V::from_key(k), v.clone()),
                })
            }
            Iter::Set(s, keys, i, n, last) => {
                let Some(k) = keys.get(*i) else { return Ok(None) };
                let t = s.borrow();
                if t.len() != *n || t.at(k).is_none() {
                    return Err(changed());
                }
                *i += 1;
                *last = Some(k.clone());
                Some(V::from_key(k))
            }
            Iter::Stream(s) => s.next(run)?,
        })
    }

    fn remove(&mut self) -> EsResult<()> {
        let none = || thrown("illegal_state_exception", NO_REASON);
        match self {
            Iter::List(l, i, n, last, _) => {
                l.open()?;
                let at = last.take().ok_or_else(none)?;
                if l.borrow().len() != *n {
                    return Err(changed());
                }
                work_checked((*n - at) / PIECE)?;
                l.borrow_mut().remove(at);
                *n -= 1;
                if at < *i {
                    *i -= 1;
                }
            }
            Iter::Map(m, _, _, _, n, last) => {
                m.open()?;
                let k = last.take().ok_or_else(none)?;
                m.borrow_mut().remove(&k);
                *n -= 1;
            }
            Iter::Set(s, _, _, n, last) => {
                s.open()?;
                let k = last.take().ok_or_else(none)?;
                s.borrow_mut().remove(&k);
                *n -= 1;
            }
            _ => return Err(thrown("unsupported_operation_exception", "remove")),
        }
        Ok(())
    }
}

/// The methods of an iterator.
pub fn on_iter(run: &mut Run, of: &Shared<Obj>, name: &str, a: &[V]) -> EsResult<Option<V>> {
    // (what it goes over may call the script, which may use it)
    let mut o = std::mem::replace(&mut *of.borrow_mut(), Obj::Iter(Iter::Back(Vec::new())));
    let out = match &mut o {
        Obj::Iter(it) => on_taken(run, it, name, a),
        _ => Ok(None),
    };
    *of.borrow_mut() = o;
    out
}

fn on_taken(run: &mut Run, it: &mut Iter, name: &str, a: &[V]) -> EsResult<Option<V>> {
    if let (Iter::List(l, i, n, last, true), true) = (&mut *it, name != "next") {
        let len = l.borrow().len();
        match name {
            "hasPrevious" => return Ok(Some(V::Bool(*i > 0))),
            "nextIndex" => return Ok(Some(V::I32(*i as i32))),
            "previousIndex" => return Ok(Some(V::I32(*i as i32 - 1))),
            "previous" => {
                if len != *n {
                    return Err(changed());
                }
                if *i == 0 {
                    return Err(no_more());
                }
                *i -= 1;
                *last = Some(*i);
                return Ok(Some(l.borrow()[*i].clone()));
            }
            "set" => {
                let at = last.ok_or_else(|| thrown("illegal_state_exception", NO_REASON))?;
                l.open()?;
                a[0].not_in(l.ptr(), false)?;
                if len != *n {
                    return Err(changed());
                }
                l.borrow_mut()[at] = a[0].clone();
                return Ok(Some(V::Null));
            }
            "add" => {
                l.open()?;
                a[0].not_in(l.ptr(), false)?;
                if len != *n {
                    return Err(changed());
                }
                grown(len, "list")?;
                work_checked((len - *i) / PIECE)?;
                l.borrow_mut().insert(*i, a[0].clone());
                *i += 1;
                *n += 1;
                *last = None;
                return Ok(Some(V::Null));
            }
            _ => {}
        }
    }
    Ok(Some(match name {
        "hasNext" | "hasMoreElements" => V::Bool(it.has_next(run)?),
        "next" | "nextElement" | "nextInt" | "nextLong" | "nextDouble" => it.next(run)?.ok_or_else(no_more)?,
        "remove" => {
            it.remove()?;
            V::Null
        }
        "forEachRemaining" => {
            while let Some(v) = it.next(run)? {
                run.tick()?;
                run.call(&a[0], &[v])?;
            }
            V::Null
        }
        _ => return Ok(None),
    }))
}

fn iter(i: Iter) -> V {
    made(96);
    V::obj(Obj::Iter(i))
}

fn int(a: &[V], i: usize) -> i64 {
    a.get(i).and_then(num::int).unwrap_or(0)
}

pub fn null() -> EsError {
    thrown("null_pointer_exception", NO_REASON)
}

/// The elements of an argument that is a collection.
fn given(a: &[V], i: usize) -> EsResult<Vec<V>> {
    match a.get(i) {
        Some(v) => v.items()?.ok_or_else(null),
        None => Err(null()),
    }
}

/// The value at a place of `doc['f']`.
pub fn doc_value(d: &Vals, i: i64) -> EsResult<V> {
    if d.len() == 0 {
        return Err(no_value());
    }
    match usize::try_from(i).ok().filter(|i| *i < d.len()) {
        Some(i) => Ok(d.at(i)),
        None if i < 0 => Err(call::outside(i, d.len(), true)),
        None => Err(thrown(
            "index_out_of_bounds_exception",
            format!("A document doesn't have a value for a field at position [{i}]!"),
        )),
    }
}

/// What ES adds to all that can be gone over (`Augmentation`), and what all collections have. `None`: there is no such
/// method here.
fn shared(run: &mut Run, this: &V, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let list = |l: Vec<V>| -> EsResult<Option<V>> {
        copied(l.len())?;
        Ok(Some(V::list(l)))
    };
    // (those that go over it as it is, and call the script)
    if matches!(
        name,
        "forEach"
            | "each"
            | "eachWithIndex"
            | "any"
            | "every"
            | "count"
            | "find"
            | "findAll"
            | "findResult"
            | "findResults"
            | "collect"
            | "groupBy"
            | "split"
            | "sum"
    ) {
        let mut it = Iter::over(run, this)?;
        let (mut out, mut other) = (Vec::new(), Vec::new());
        let mut groups: Table<V> = Table::default();
        let (mut n, mut sum) = (0, 0.0);
        let into = match name {
            "collect" if a.len() == 2 => Some(&a[0]),
            _ => None,
        };
        let f = a.last().unwrap_or(&V::Null);
        while let Some(v) = it.next(run)? {
            run.tick()?;
            match name {
                "forEach" | "each" => {
                    run.call(f, &[v])?;
                }
                "eachWithIndex" => {
                    run.call(f, &[v, V::I32(n)])?;
                    n += 1;
                }
                "any" => {
                    if run.test(f, &[v])? {
                        return Ok(Some(V::Bool(true)));
                    }
                }
                "every" => {
                    if !run.test(f, &[v])? {
                        return Ok(Some(V::Bool(false)));
                    }
                }
                "count" => n += run.test(f, &[v])? as i32,
                "find" => {
                    if run.test(f, std::slice::from_ref(&v))? {
                        return Ok(Some(v));
                    }
                }
                "findAll" => {
                    if run.test(f, std::slice::from_ref(&v))? {
                        out.push(v);
                    }
                }
                "split" => match run.test(f, std::slice::from_ref(&v))? {
                    true => out.push(v),
                    false => other.push(v),
                },
                "findResult" => {
                    let r = run.call(f, &[v])?;
                    if !matches!(r, V::Null) {
                        return Ok(Some(r));
                    }
                }
                "findResults" => {
                    let r = run.call(f, &[v])?;
                    if !matches!(r, V::Null) {
                        out.push(r);
                    }
                }
                "collect" => {
                    let r = run.call(f, &[v])?;
                    match into {
                        Some(c) => drop(add(run, c, r)?),
                        None => out.push(r),
                    }
                }
                "groupBy" => {
                    let k = run.call(f, std::slice::from_ref(&v))?.key()?;
                    push_group(&mut groups, k, v)?;
                }
                _ => {
                    let x = match a {
                        [] => v,
                        _ => run.call(f, &[v])?,
                    };
                    sum += match as_f64(&x) {
                        Some(x) => x,
                        None if matches!(x, V::Null) => return Err(null()),
                        None => return Err(call::class_cast(&x, "java.lang.Number")),
                    };
                }
            }
        }
        return Ok(Some(match name {
            "forEach" => V::Null,
            "each" | "eachWithIndex" => this.clone(),
            "any" => V::Bool(false),
            "every" => V::Bool(true),
            "count" => V::I32(n),
            "find" => V::Null,
            "findResult" => match a.len() {
                2 => a[0].clone(),
                _ => V::Null,
            },
            "findAll" | "findResults" => return list(out),
            "collect" => match into {
                Some(c) => c.clone(),
                None => return list(out),
            },
            "split" => return list(vec![V::list(out), V::list(other)]),
            "groupBy" => V::map(groups),
            _ => V::Num(sum),
        }));
    }
    Ok(Some(match name {
        "iterator" => iter(Iter::over(run, this)?),
        "stream" => {
            let it = Iter::over(run, this)?;
            V::obj(Obj::Stream(Stream::new(ir::N::Def, it)))
        }
        "asList" => match this {
            V::List(_) | V::Vals(_) => this.clone(),
            v => return list(v.items()?.unwrap_or_default()),
        },
        "asCollection" => this.clone(),
        "toArray" => {
            let l = this.items()?.unwrap_or_default();
            V::arr(l, types::Ty::DEF.array())
        }
        "join" => {
            let sep = text::seq(a, 0)?;
            joined(this.items()?.unwrap_or_default().iter(), &sep)?
        }
        "containsAll" => {
            let there = this.items()?.unwrap_or_default();
            for x in given(a, 0)? {
                let one = match this {
                    V::Set(s) => s.borrow().at(&x.key()?).is_some(),
                    _ => place(there.iter(), &x)?.is_some(),
                };
                if !one {
                    return Ok(Some(V::Bool(false)));
                }
            }
            V::Bool(true)
        }
        "getByPath" => return by_path(run, this, &text::seq(a, 0)?, a.get(1)).map(Some),
        _ => return Ok(None),
    }))
}

fn push_group(groups: &mut Table<V>, k: Key, v: V) -> EsResult<()> {
    copied(1)?;
    if let Some(V::List(l)) = groups.at(&k) {
        l.borrow_mut().push(v);
        return Ok(());
    }
    groups.insert(k, V::list(vec![v]));
    Ok(())
}

/// `getByPath('a.0.b')`
fn by_path(run: &mut Run, this: &V, path: &str, or: Option<&V>) -> EsResult<V> {
    if path.is_empty() {
        return Err(thrown("illegal_argument_exception", "Missing path"));
    }
    let mut at = this.clone();
    let parts: Vec<&str> = path.split('.').collect();
    for (i, p) in parts.iter().enumerate() {
        run.tick()?;
        let next = match &at {
            V::Map(m) => m.borrow().get(p).cloned(),
            V::List(l) => match p.parse::<i64>() {
                Ok(n) => {
                    let l = l.borrow();
                    match usize::try_from(n).ok().filter(|n| *n < l.len()) {
                        Some(n) => Some(l[n].clone()),
                        None if or.is_some() => None,
                        None => return Err(call::outside(n, l.len(), false)),
                    }
                }
                Err(_) => {
                    return Err(thrown(
                        "illegal_argument_exception",
                        format!("Could not parse [{p}] as a int index into list at path [{path}] and index [{i}]"),
                    ))
                }
            },
            v => {
                let what = match v {
                    V::Null => "null".to_string(),
                    v => v.type_name(),
                };
                return match or {
                    Some(or) => Ok(or.clone()),
                    None => Err(thrown(
                        "illegal_argument_exception",
                        format!("Non-container [{what}] at [{p}], index [{i}] in path [{path}]"),
                    )),
                };
            }
        };
        at = match (next, or) {
            (Some(v), _) => v,
            (None, Some(or)) => return Ok(or.clone()),
            (None, None) => return Ok(V::Null),
        };
    }
    Ok(at)
}

/// Adds to a collection; whether it was changed.
pub fn add(run: &mut Run, to: &V, v: V) -> EsResult<bool> {
    match to {
        V::List(l) => {
            l.open()?;
            v.not_in(l.ptr(), false)?;
            grown(l.borrow().len(), "list")?;
            match l.kind() {
                Kind::Heap | Kind::ArrayDeque if matches!(v, V::Null) => return Err(null()),
                Kind::Heap => heap_add(run, l, v)?,
                _ => l.borrow_mut().push(v),
            }
            Ok(true)
        }
        V::Set(s) => {
            s.open()?;
            grown(s.borrow().len(), "set")?;
            Ok(s.borrow_mut().insert(v.key()?, ()).is_none())
        }
        V::Null => Err(null()),
        V::Vals(_) => Err(thrown("unsupported_operation_exception", "doc values are unmodifiable")),
        _ => Err(thrown("unsupported_operation_exception", NO_REASON)),
    }
}

/// Puts into a `PriorityQueue`, which is kept in order; what is equal comes after what was there.
fn heap_add(run: &mut Run, l: &Shared<Vec<V>>, v: V) -> EsResult<()> {
    let by = heap_order(l);
    let (mut lo, mut hi) = (0, l.borrow().len());
    while lo < hi {
        let mid = (lo + hi) / 2;
        let x = l.borrow().get(mid).cloned().unwrap_or(V::Null);
        match compared(run, by.as_ref(), &x, &v)?.is_le() {
            true => lo = mid + 1,
            false => hi = mid,
        }
    }
    let n = l.borrow().len();
    work_checked((n - lo.min(n)) / PIECE)?;
    l.borrow_mut().insert(lo.min(n), v);
    Ok(())
}

thread_local! {
    /// The comparators of the queues that have one, by where they are: see [`forget`].
    static ORDERS: RefCell<Vec<(Shared<Vec<V>>, V)>> = const { RefCell::new(Vec::new()) };
}

/// Forgets the queues nothing holds any more.
pub fn forget() {
    let gone: Vec<_> = ORDERS.with_borrow_mut(|o| match o.is_empty() {
        true => Vec::new(),
        false => o.extract_if(.., |q| q.0.holders() == 1).collect(),
    });
    drop(gone);
}

fn heap_order(l: &Shared<Vec<V>>) -> Option<V> {
    ORDERS.with_borrow(|o| {
        work(o.len() / PIECE);
        o.iter().find(|x| x.0.same(l)).map(|x| x.1.clone())
    })
}

/// A method of a list, an array, a map...; `var`: it is what a variable holds.
pub fn method(run: &mut Run, this: &V, name: &str, a: &[V], var: bool) -> EsResult<Option<V>> {
    let out = match this {
        V::List(l) => on_list(run, this, l, name, a, var)?,
        V::Set(s) => on_set(run, this, s, name, a)?,
        V::Map(m) => return on_map(run, this, m, name, a, var),
        V::View(m, part) => on_view(run, this, m, *part, name, a)?,
        V::Vals(d) => on_vals(run, this, d, name, a)?,
        V::Entry(e) => return on_entry(e, name, a),
        _ => None,
    };
    match out {
        Some(v) => Ok(Some(v)),
        None => shared(run, this, name, a),
    }
}

fn on_list(run: &mut Run, this: &V, l: &Shared<Vec<V>>, name: &str, a: &[V], var: bool) -> EsResult<Option<V>> {
    // (most common first)
    match (name, a) {
        ("get", [i]) => {
            let l = l.borrow();
            let i = num::int(i).unwrap_or(-1);
            return match usize::try_from(i).ok().and_then(|i| l.get(i)) {
                Some(v) => Ok(Some(v.clone())),
                None => Err(call::outside(i, l.len(), false)),
            };
        }
        ("add", [v]) if l.kind() == Kind::Usual => {
            this.as_home(var).takes(v)?;
            grown(l.borrow().len(), "list")?;
            l.borrow_mut().push(v.clone());
            return Ok(Some(V::Bool(true)));
        }
        ("size" | "getLength", []) => return Ok(Some(V::I32(l.borrow().len() as i32))),
        ("isEmpty" | "empty", []) => return Ok(Some(V::Bool(l.borrow().is_empty()))),
        _ => {}
    }
    let n = l.borrow().len();
    let home = this.as_home(var);
    // (these change it)
    if matches!(
        name,
        "add" | "addAll" | "set" | "remove" | "removeAll" | "retainAll" | "removeIf" | "replaceAll" | "sort" | "clear"
    ) {
        l.open()?;
    }
    let no_null = |v: &V| match (l.kind(), v) {
        (Kind::ArrayDeque | Kind::Heap, V::Null) => Err(null()),
        _ => Ok(()),
    };
    let first = |what: bool| -> EsResult<V> {
        // (the first, or the last)
        let l = l.borrow();
        let v = if what { l.first() } else { l.last() };
        v.cloned().ok_or_else(no_more)
    };
    let take = |what: bool| -> Option<V> {
        let mut l = l.borrow_mut();
        match what {
            _ if l.is_empty() => None,
            true => Some(l.remove(0)),
            false => l.pop(),
        }
    };
    let push = |v: &V, front: bool| -> EsResult<()> {
        l.open()?;
        no_null(v)?;
        home.takes(v)?;
        grown(n, "list")?;
        match front {
            true => {
                work_checked(n / PIECE)?;
                l.borrow_mut().insert(0, v.clone());
            }
            false => l.borrow_mut().push(v.clone()),
        }
        Ok(())
    };
    if matches!(name, "removeFirst" | "pollFirst" | "poll" | "pop") && l.kind() != Kind::Stack {
        work_checked(n / PIECE)?;
    }
    let stack = matches!(l.kind(), Kind::Stack);
    let empty_stack = || thrown("empty_stack_exception", NO_REASON);
    Ok(Some(match (name, a) {
        ("add" | "offer", [v]) => {
            no_null(v)?;
            home.takes(v)?;
            V::Bool(add(run, this, v.clone())?)
        }
        ("add", [i, v]) => {
            let i = num::int(i).unwrap_or(-1);
            if i < 0 || i as usize > n {
                return Err(thrown(
                    "index_out_of_bounds_exception",
                    format!("Index: {i}, Size: {n}"),
                ));
            }
            home.takes(v)?;
            grown(n, "list")?;
            work_checked((n - i as usize) / PIECE)?;
            l.borrow_mut().insert(i as usize, v.clone());
            V::Null
        }
        ("addAll", _) => {
            let items = given(a, a.len() - 1)?;
            items.iter().try_for_each(|v| home.takes(v))?;
            if !items.is_empty() {
                grown(n + items.len() - 1, "list")?;
            }
            let any = !items.is_empty();
            match a.len() {
                1 if l.kind() == Kind::Heap => items.into_iter().try_for_each(|v| heap_add(run, l, v))?,
                1 => l.borrow_mut().extend(items),
                _ => {
                    let i = int(a, 0);
                    if i < 0 || i as usize > n {
                        return Err(thrown(
                            "index_out_of_bounds_exception",
                            format!("Index: {i}, Size: {n}"),
                        ));
                    }
                    work_checked(n / PIECE)?;
                    l.borrow_mut().splice(i as usize..i as usize, items);
                }
            }
            V::Bool(any)
        }
        ("set", [i, v]) => {
            let i = num::int(i).unwrap_or(-1);
            if i < 0 || i as usize >= n {
                return Err(call::outside(i, n, false));
            }
            home.takes(v)?;
            std::mem::replace(&mut l.borrow_mut()[i as usize], v.clone())
        }
        // (`List.remove(int)`; queues have one of an element)
        ("remove", [V::I32(i)]) if !matches!(l.kind(), Kind::ArrayDeque | Kind::Heap) => {
            if *i < 0 || *i as usize >= n {
                return Err(call::outside(*i as i64, n, false));
            }
            work_checked((n - *i as usize) / PIECE)?;
            l.borrow_mut().remove(*i as usize)
        }
        ("remove" | "removeFirstOccurrence" | "removeElement", [v]) => {
            let at = place(l.borrow().iter(), v)?;
            if let Some(i) = at {
                l.borrow_mut().remove(i);
            }
            V::Bool(at.is_some())
        }
        ("removeLastOccurrence", [v]) => {
            let at = place(l.borrow().iter().rev(), v)?;
            if let Some(i) = at {
                l.borrow_mut().remove(n - 1 - i);
            }
            V::Bool(at.is_some())
        }
        ("removeAll" | "retainAll", _) => {
            let of = given(a, 0)?;
            let mut keep = Vec::new();
            for x in this.items()?.unwrap_or_default() {
                if place(of.iter(), &x)?.is_some() == (name == "retainAll") {
                    keep.push(x);
                }
            }
            let changed = keep.len() != n;
            *l.borrow_mut() = keep;
            V::Bool(changed)
        }
        ("removeIf", [f]) => {
            let mut keep = Vec::new();
            for x in this.items()?.unwrap_or_default() {
                run.tick()?;
                if !run.test(f, std::slice::from_ref(&x))? {
                    keep.push(x);
                }
            }
            if l.borrow().len() != n {
                return Err(changed());
            }
            let some = keep.len() != n;
            *l.borrow_mut() = keep;
            V::Bool(some)
        }
        ("replaceAll", [f]) => {
            for i in 0..n {
                run.tick()?;
                let Some(x) = l.borrow().get(i).cloned() else {
                    return Err(changed());
                };
                let v = run.call(f, &[x])?;
                v.not_in(l.ptr(), false)?;
                match l.borrow_mut().get_mut(i) {
                    Some(at) => *at = v,
                    None => return Err(changed()),
                }
            }
            V::Null
        }
        ("sort", [by]) => {
            sort(run, l, Some(by))?;
            V::Null
        }
        ("clear" | "removeAllElements", []) => {
            l.open()?;
            l.borrow_mut().clear();
            V::Null
        }
        ("contains", [v]) => V::Bool(place(l.borrow().iter(), v)?.is_some()),
        ("indexOf", [v]) => V::I32(place(l.borrow().iter(), v)?.map_or(-1, |i| i as i32)),
        ("lastIndexOf", _) => {
            let last = match a.get(1).and_then(num::int) {
                Some(i) => ((i + 1).max(0) as usize).min(n),
                None => n,
            };
            let at = place(l.borrow()[..last].iter().rev(), &a[0])?;
            V::I32(at.map_or(-1, |i| (last - 1 - i) as i32))
        }
        ("subList", _) => {
            let (from, to) = (int(a, 0), int(a, 1));
            if from < 0 {
                return Err(thrown("index_out_of_bounds_exception", format!("fromIndex = {from}")));
            }
            if to > n as i64 {
                return Err(thrown("index_out_of_bounds_exception", format!("toIndex = {to}")));
            }
            if from > to {
                return Err(thrown(
                    "illegal_argument_exception",
                    format!("fromIndex({from}) > toIndex({to})"),
                ));
            }
            copied((to - from) as usize)?;
            V::list(l.borrow()[from as usize..to as usize].to_vec())
        }
        ("listIterator", _) => {
            let at = int(a, 0);
            if at < 0 || at as usize > n {
                return Err(thrown("index_out_of_bounds_exception", format!("Index: {at}")));
            }
            iter(Iter::List(l.clone(), at as usize, n, None, true))
        }
        ("clone", []) => {
            copied(n)?;
            V::List(Shared::new(l.borrow().clone()).of_kind(l.kind()))
        }
        ("trimToSize", []) => V::Null,
        // queues
        ("push", [v]) if stack => {
            push(v, false)?;
            v.clone()
        }
        ("pop", []) if stack => take(false).ok_or_else(empty_stack)?,
        ("peek", []) if stack => first(false).map_err(|_| empty_stack())?,
        ("search", [v]) => V::I32(place(l.borrow().iter().rev(), v)?.map_or(-1, |i| i as i32 + 1)),
        ("addFirst" | "push" | "offerFirst", [v]) => {
            push(v, true)?;
            if name == "offerFirst" {
                V::Bool(true)
            } else {
                V::Null
            }
        }
        ("addLast" | "offerLast" | "addElement", [v]) => {
            push(v, false)?;
            if name == "offerLast" {
                V::Bool(true)
            } else {
                V::Null
            }
        }
        ("getFirst" | "element" | "firstElement", []) => first(true)?,
        ("getLast" | "lastElement", []) => first(false)?,
        ("peek" | "peekFirst", []) => first(true).unwrap_or(V::Null),
        ("peekLast", []) => first(false).unwrap_or(V::Null),
        ("removeFirst" | "pop" | "remove", []) => take(true).ok_or_else(no_more)?,
        ("removeLast", []) => take(false).ok_or_else(no_more)?,
        ("poll" | "pollFirst", []) => take(true).unwrap_or(V::Null),
        ("pollLast", []) => take(false).unwrap_or(V::Null),
        ("descendingIterator", []) => {
            copied(n)?;
            iter(Iter::Back(l.borrow().clone()))
        }
        // `Vector`
        ("elementAt", [_]) => return on_list(run, this, l, "get", a, var),
        ("elements", []) => iter(Iter::Items(
            this.items()?.unwrap_or_default().into_iter(),
            "java.util.Enumeration",
        )),
        ("insertElementAt", [v, i]) => return on_list(run, this, l, "add", &[i.clone(), v.clone()], var),
        ("removeElementAt", [_]) => {
            on_list(run, this, l, "remove", a, var)?;
            V::Null
        }
        ("setElementAt", [v, i]) => {
            on_list(run, this, l, "set", &[i.clone(), v.clone()], var)?;
            V::Null
        }
        ("copyInto", [V::Arr(to, _)]) => {
            copied(n)?;
            let mut to = to.borrow_mut();
            if to.len() < n {
                return Err(call::outside(to.len() as i64, to.len(), true));
            }
            to[..n].clone_from_slice(&l.borrow());
            V::Null
        }
        _ => return Ok(None),
    }))
}

/// Puts a list in the order of a comparator, or in its own.
/// What has no order among other values is found where Java's sort comes to it first: a value and the one before it.
fn comparable(run: &mut Run, by: Option<&V>, l: &[V]) -> EsResult<()> {
    for (i, two) in l.windows(2).enumerate() {
        let (a, b) = (&two[0], &two[1]);
        let null = |what: &str| Err(thrown("null_pointer_exception", what));
        match (a, b) {
            (_, V::Null) => {
                return null("Cannot invoke \"java.lang.Comparable.compareTo(Object)\" because \"a[runHi]\" is null")
            }
            (V::Null, _) if i == 0 => {
                let class = match b.java_name().rsplit('.').next() {
                    Some(n @ ("Integer" | "Long" | "Double" | "Boolean" | "String")) => n.to_string(),
                    _ => return null(NO_REASON),
                };
                return null(&format!(
                    "Cannot read field \"value\" because \"another{class}\" is null"
                ));
            }
            _ if std::mem::discriminant(a) != std::mem::discriminant(b) => {
                compared(run, by, b, a)?;
            }
            _ => {}
        }
    }
    Ok(())
}

fn sort(run: &mut Run, l: &Shared<Vec<V>>, by: Option<&V>) -> EsResult<()> {
    l.open()?;
    let n = l.borrow().len();
    let bytes: usize = l.borrow().iter().map(|v| v.text_len() / PIECE).sum();
    work_checked((n + bytes).saturating_mul(n.max(2).ilog2() as usize))?;
    copied(n)?;
    let own = match by {
        None | Some(V::Null) => true,
        Some(V::Fn(f)) => matches!(&*f.borrow(), Fun::Natural(_)),
        _ => false,
    };
    if own && !run.kept {
        comparable(run, by, &l.borrow().clone())?;
    }
    let items = sorted(l.borrow().clone(), |x, y| compared(run, by, x, y))?;
    dropped(items.len());
    if l.borrow().len() != n {
        return Err(changed());
    }
    *l.borrow_mut() = items;
    Ok(())
}

fn on_vals(run: &mut Run, this: &V, d: &Vals, name: &str, a: &[V]) -> EsResult<Option<V>> {
    Ok(Some(match name {
        "size" | "getLength" => V::I32(d.len() as i32),
        "isEmpty" => V::Bool(d.len() == 0),
        "getValue" if a.is_empty() => d.first()?,
        // (`field('f').get(instead)`: what stands for a value where there is none)
        "get" | "asString" | "asDouble" | "asBigInteger" | "getValue" if d.2 != Read::Doc => {
            let i = if a.len() > 1 { int(a, 0) } else { 0 };
            let v = match usize::try_from(i).ok().filter(|i| *i < d.len()) {
                Some(i) => d.at(i),
                None => return Ok(a.last().cloned()),
            };
            match (name, v) {
                ("asString", v) => V::str(v.text()?),
                ("asDouble", v) => V::Num(as_f64(&v).unwrap_or(f64::NAN)),
                ("asBigInteger", v) => misc::big(whole(&v)),
                ("get", v) if v_is_address(d) => address(&v)?,
                (_, v) => v,
            }
        }
        "asStrings" | "asDoubles" | "asBigIntegers" | "getValues" if d.2 != Read::Doc => {
            copied(d.len())?;
            let l = d.list().into_iter().map(|v| {
                Ok(match name {
                    "asStrings" => V::str(v.text()?),
                    "asDoubles" => V::Num(as_f64(&v).unwrap_or(f64::NAN)),
                    "asBigIntegers" => misc::big(whole(&v)),
                    _ => v,
                })
            });
            V::list(l.collect::<EsResult<_>>()?)
        }
        "getName" => match d.0 .0.name(d.1).filter(|_| d.2 != Read::Unmapped) {
            Some(n) => V::str(n),
            None => return Ok(None),
        },
        "get" => doc_value(d, int(a, 0))?,
        "getLat" | "getLon" => match (d.first()?, name) {
            (V::Map(m), "getLat") => m.borrow().get("lat").cloned().unwrap_or(V::Null),
            (V::Map(m), _) => m.borrow().get("lon").cloned().unwrap_or(V::Null),
            _ => return Ok(None),
        },
        "getLats" | "getLons" => {
            let of = if name == "getLats" { "lat" } else { "lon" };
            let all = d.list();
            let l = all.iter().filter_map(|v| match v {
                V::Map(m) => m.borrow().get(of).cloned(),
                _ => None,
            });
            V::arr(l.collect(), table().of_prim(types::Prim::Double).array())
        }
        "arcDistance"
        | "planeDistance"
        | "geohashDistance"
        | "arcDistanceWithDefault"
        | "planeDistanceWithDefault"
        | "geohashDistanceWithDefault" => return host::distance(d, name, a).map(Some),
        "getCentroid" | "getLabelPosition" if a.is_empty() => d.first()?,
        "getMagnitude" | "getVectorValue" => {
            let v = host::vector_of(&d.first_vector()?)?;
            match name {
                "getMagnitude" => V::F32(host::magnitude(&v) as f32),
                _ => host::floats(&v)?,
            }
        }
        "contains" | "indexOf" | "lastIndexOf" | "subList" | "listIterator" => {
            let l = Shared::new(d.list());
            return on_list(run, &V::List(l.clone()), &l, name, a, false);
        }
        "add" | "addAll" | "set" | "remove" | "removeAll" | "retainAll" | "removeIf" | "replaceAll" | "sort"
        | "clear" => return Err(thrown("unsupported_operation_exception", "doc values are unmodifiable")),
        _ => {
            let _ = this;
            return Ok(None);
        }
    }))
}

fn v_is_address(d: &Vals) -> bool {
    d.0 .0.classes(d.1).1.ends_with(".IpDocValuesField")
}

fn address(v: &V) -> EsResult<V> {
    match crate::ip::parse(&v.text()?) {
        Some(a) => Ok(V::obj(Obj::Address(a))),
        None => Ok(v.clone()),
    }
}

/// An `unsigned_long`, which scripts have as a `long`, as the number it is.
fn whole(v: &V) -> num::Whole {
    match v {
        V::Int(i) => num::Whole::from(*i as u64),
        v => misc::whole_of(v).unwrap_or_default(),
    }
}

fn on_set(run: &mut Run, this: &V, s: &Shared<Table<()>>, name: &str, a: &[V]) -> EsResult<Option<V>> {
    if matches!(
        name,
        "add" | "addAll" | "remove" | "removeAll" | "retainAll" | "removeIf" | "clear" | "pollFirst" | "pollLast"
    ) {
        s.open()?;
    }
    Ok(Some(match (name, a) {
        ("add", [v]) => V::Bool(add(run, this, v.clone())?),
        ("contains", [v]) => V::Bool(s.borrow().at(&v.key()?).is_some()),
        ("remove", [v]) => V::Bool(s.borrow_mut().remove(&v.key()?).is_some()),
        ("size" | "getLength", []) => V::I32(s.borrow().len() as i32),
        ("isEmpty", []) => V::Bool(s.borrow().is_empty()),
        ("clear", []) => {
            s.borrow_mut().clear();
            V::Null
        }
        ("addAll", [of]) => {
            let before = s.borrow().len();
            match of {
                V::Set(o) if o.same(s) => {}
                V::Set(o) => {
                    let o = o.borrow();
                    work_checked(o.len())?;
                    let all = o.in_place_for(&s.borrow());
                    for (k, _) in all {
                        grown(s.borrow().len(), "set")?;
                        s.borrow_mut().insert(k.clone(), ());
                    }
                }
                _ => {
                    for v in given(a, 0)? {
                        grown(s.borrow().len(), "set")?;
                        s.borrow_mut().insert(v.key()?, ());
                    }
                }
            }
            V::Bool(s.borrow().len() > before)
        }
        ("removeAll" | "retainAll", [_]) => {
            let mut of: Table<()> = Table::default();
            for v in given(a, 0)? {
                of.insert(v.key()?, ());
            }
            let before = s.borrow().len();
            work_checked(before)?;
            let keep = name == "retainAll";
            s.borrow_mut().retain(|k, _| of.at(k).is_some() == keep);
            V::Bool(s.borrow().len() < before)
        }
        ("removeIf", [f]) => {
            let mut gone = Vec::new();
            for x in this.items()?.unwrap_or_default() {
                run.tick()?;
                if run.test(f, std::slice::from_ref(&x))? {
                    gone.push(x.key()?);
                }
            }
            for k in &gone {
                s.borrow_mut().remove(k);
            }
            V::Bool(!gone.is_empty())
        }
        ("clone", []) => {
            copied_map(&s.borrow())?;
            V::set(s.borrow().clone())
        }
        (
            "first" | "last" | "pollFirst" | "pollLast" | "ceiling" | "floor" | "higher" | "lower" | "headSet"
            | "tailSet" | "subSet" | "descendingSet" | "descendingIterator" | "comparator",
            _,
        ) => {
            work_checked(s.borrow().len())?;
            let keys: Vec<Key> = s.borrow().keys().cloned().collect();
            let one = |k: Option<&Key>| k.map_or(V::Null, V::from_key);
            match name {
                "comparator" => V::Null,
                "first" => one(Some(keys.first().ok_or_else(no_more)?)),
                "last" => one(Some(keys.last().ok_or_else(no_more)?)),
                "pollFirst" | "pollLast" => {
                    let k = if name == "pollFirst" { keys.first() } else { keys.last() };
                    if let Some(k) = k {
                        s.borrow_mut().remove(k);
                    }
                    one(k)
                }
                "descendingIterator" => iter(Iter::Back(keys.iter().map(V::from_key).collect())),
                "descendingSet" => {
                    copied(keys.len())?;
                    V::set(keys.into_iter().rev().map(|k| (k, ())).collect())
                }
                "headSet" | "tailSet" | "subSet" => {
                    copied(keys.len())?;
                    let mut t = Table::new(Order::Sorted);
                    for k in within(name, &keys, a)? {
                        t.insert(k.clone(), ());
                    }
                    V::set(t)
                }
                _ => one(nearest(name, &keys, &a[0].key()?)),
            }
        }
        _ => return Ok(None),
    }))
}

/// The key a `TreeMap` or `TreeSet` finds by `ceiling`, `floor`, `higher`, `lower`.
fn nearest<'k>(name: &str, keys: &'k [Key], k: &Key) -> Option<&'k Key> {
    let is = |x: &&Key, f: fn(Ordering) -> bool| f(x.natural(k));
    match name {
        n if n.starts_with("ceiling") => keys.iter().find(|x| is(x, Ordering::is_ge)),
        n if n.starts_with("higher") => keys.iter().find(|x| is(x, Ordering::is_gt)),
        n if n.starts_with("floor") => keys.iter().rev().find(|x| is(x, Ordering::is_le)),
        _ => keys.iter().rev().find(|x| is(x, Ordering::is_lt)),
    }
}

/// Those of `headMap(to)`, `tailMap(from)`, `subMap(from, to)`, with or without the ends told of.
fn within<'k>(name: &str, keys: &'k [Key], a: &[V]) -> EsResult<Vec<&'k Key>> {
    let yes = |i: usize, or: bool| match a.get(i) {
        Some(V::Bool(b)) => *b,
        _ => or,
    };
    let (from, to) = match (&name[..4], a.len()) {
        ("head", _) => (None, Some((a[0].key()?, yes(1, false)))),
        ("tail", _) => (Some((a[0].key()?, yes(1, true))), None),
        (_, 2) => (Some((a[0].key()?, true)), Some((a[1].key()?, false))),
        _ => (Some((a[0].key()?, yes(1, true))), Some((a[2].key()?, yes(3, false)))),
    };
    if let (Some(f), Some(t)) = (&from, &to) {
        if f.0.natural(&t.0).is_gt() {
            return Err(thrown("illegal_argument_exception", "fromKey > toKey"));
        }
    }
    let above = |k: &Key| {
        from.as_ref()
            .is_none_or(|f| k.natural(&f.0).is_gt() || f.1 && k == &f.0)
    };
    let below = |k: &Key| to.as_ref().is_none_or(|t| k.natural(&t.0).is_lt() || t.1 && k == &t.0);
    Ok(keys.iter().filter(|k| above(k) && below(k)).collect())
}

fn on_view(run: &mut Run, this: &V, m: &Shared<Table<V>>, part: Part, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let there = |v: &V| -> EsResult<Option<Key>> {
        let t = m.borrow();
        Ok(match (part, v) {
            (Part::Keys, v) => Some(v.key()?).filter(|k| t.at(k).is_some()),
            (Part::Values, v) => {
                work_checked(t.len())?;
                let i = place(t.values(), v)?;
                i.and_then(|i| t.keys().nth(i).cloned())
            }
            (Part::Entries, V::Entry(e)) => {
                let k = e.borrow().key.key()?;
                match t.at(&k) {
                    Some(x) if same(x, &e.borrow().value)? => Some(k),
                    _ => None,
                }
            }
            _ => None,
        })
    };
    if matches!(name, "remove" | "removeAll" | "retainAll" | "removeIf" | "clear") {
        m.open()?;
    }
    Ok(Some(match (name, a) {
        ("size" | "getLength", []) => V::I32(m.borrow().len() as i32),
        ("isEmpty", []) => V::Bool(m.borrow().is_empty()),
        ("contains", [v]) => V::Bool(there(v)?.is_some()),
        ("add" | "addAll", _) => return Err(thrown("unsupported_operation_exception", NO_REASON)),
        ("clear", []) => {
            m.borrow_mut().clear();
            V::Null
        }
        ("remove", [v]) => {
            let k = there(v)?;
            if let Some(k) = &k {
                m.borrow_mut().remove(k);
            }
            V::Bool(k.is_some())
        }
        ("removeAll" | "retainAll" | "removeIf", [f]) => {
            let of = match name {
                "removeIf" => Vec::new(),
                _ => given(a, 0)?,
            };
            let keys: Vec<Key> = m.borrow().keys().cloned().collect();
            let mut gone = Vec::new();
            for (k, x) in keys.into_iter().zip(this.items()?.unwrap_or_default()) {
                run.tick()?;
                if match name {
                    "removeIf" => run.test(f, &[x])?,
                    "removeAll" => place(of.iter(), &x)?.is_some(),
                    _ => place(of.iter(), &x)?.is_none(),
                } {
                    gone.push(k);
                }
            }
            for k in &gone {
                m.borrow_mut().remove(k);
            }
            V::Bool(!gone.is_empty())
        }
        (
            "first" | "last" | "ceiling" | "floor" | "higher" | "lower" | "headSet" | "tailSet" | "subSet"
            | "descendingSet" | "descendingIterator",
            _,
        ) if part == Part::Keys => {
            let mut t = Table::new(m.borrow().order());
            copied_map(&m.borrow())?;
            for k in m.borrow().keys() {
                t.insert(k.clone(), ());
            }
            let s = Shared::new(t);
            return on_set(run, &V::Set(s.clone()), &s, name, a);
        }
        _ => return Ok(None),
    }))
}

fn on_entry(e: &Shared<Pair>, name: &str, a: &[V]) -> EsResult<Option<V>> {
    Ok(Some(match (name, a) {
        ("getKey", []) => e.borrow().key.clone(),
        ("getValue", []) => e.borrow().value.clone(),
        ("setValue", [v]) => {
            v.not_in(e.ptr(), false)?;
            let map = e.borrow().of.as_ref().and_then(std::rc::Weak::upgrade).map(Shared);
            if let Some(m) = map {
                m.open()?;
                v.not_in(m.ptr(), false)?;
                let k = e.borrow().key.key()?;
                m.borrow_mut().insert(k, v.clone());
            }
            std::mem::replace(&mut e.borrow_mut().value, v.clone())
        }
        _ => return Ok(None),
    }))
}

fn on_map(run: &mut Run, this: &V, m: &Shared<Table<V>>, name: &str, a: &[V], var: bool) -> EsResult<Option<V>> {
    let home = this.as_home(var);
    match (name, a) {
        ("get", [k]) => return Ok(Some(call::entry(m, &k.key()?))),
        ("containsKey", [k]) => {
            let k = k.key()?;
            return Ok(Some(V::Bool(m.borrow().at(&k).is_some())));
        }
        ("getOrDefault", [k, or]) => {
            let there = m.borrow().at(&k.key()?).cloned();
            return Ok(Some(there.unwrap_or_else(|| or.clone())));
        }
        ("size", []) => return Ok(Some(V::I32(m.borrow().len() as i32))),
        ("isEmpty", []) => return Ok(Some(V::Bool(m.borrow().is_empty()))),
        ("getLat" | "getLon", []) => return Ok(m.borrow().get(if name == "getLat" { "lat" } else { "lon" }).cloned()),
        _ => {}
    }
    if matches!(
        name,
        "put"
            | "putAll"
            | "putIfAbsent"
            | "remove"
            | "replace"
            | "replaceAll"
            | "clear"
            | "compute"
            | "computeIfAbsent"
            | "computeIfPresent"
            | "merge"
            | "pollFirstEntry"
            | "pollLastEntry"
    ) {
        m.open()?;
    }
    let get = |k: &Key| m.borrow().at(k).cloned().unwrap_or(V::Null);
    let store = |run: &mut Run, k: Key, v: V| -> EsResult<V> {
        home.takes(&v)?;
        if m.kind() == Kind::Hashtable && matches!(v, V::Null) {
            return Err(null());
        }
        grown(m.borrow().len(), "map")?;
        host::ctx_put(run, m, &k, &v)?;
        Ok(m.borrow_mut().insert(k, v).unwrap_or(V::Null))
    };
    // (the entries, for the methods ES adds)
    if matches!(
        name,
        "forEach"
            | "each"
            | "any"
            | "every"
            | "count"
            | "find"
            | "findAll"
            | "findResult"
            | "findResults"
            | "collect"
            | "groupBy"
            | "replaceAll"
    ) {
        copied_map(&m.borrow())?;
        let all: Vec<(Key, V)> = m.borrow().iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let size = all.len();
        let f = a.last().unwrap_or(&V::Null);
        let mut n = 0;
        let mut out = Vec::new();
        let mut kept: Table<V> = match m.borrow().order() {
            Order::Sorted => Table::new(Order::Sorted),
            _ => Table::hashed(),
        };
        for (k, v) in all {
            run.tick()?;
            if m.borrow().len() != size {
                return Err(changed());
            }
            let r = run.call(f, &[V::from_key(&k), v.clone()])?;
            match name {
                "forEach" | "each" => {}
                "replaceAll" => {
                    home.takes(&r)?;
                    m.borrow_mut().insert(k, r);
                }
                "any" if run.truth_of(&r)? => return Ok(Some(V::Bool(true))),
                "every" if !run.truth_of(&r)? => return Ok(Some(V::Bool(false))),
                "any" | "every" => {}
                "count" => n += run.truth_of(&r)? as i32,
                "find" => {
                    if run.truth_of(&r)? {
                        return Ok(Some(Pair::of(m, V::from_key(&k), v)));
                    }
                }
                "findAll" => {
                    if run.truth_of(&r)? {
                        kept.insert(k, v);
                    }
                }
                "findResult" => {
                    if !matches!(r, V::Null) {
                        return Ok(Some(r));
                    }
                }
                "findResults" => {
                    if !matches!(r, V::Null) {
                        out.push(r);
                    }
                }
                "groupBy" => {
                    let r = r.key()?;
                    if let Some(V::Map(g)) = kept.at(&r) {
                        g.borrow_mut().insert(k, v);
                        continue;
                    }
                    let mut g = Table::hashed();
                    g.insert(k, v);
                    kept.insert(r, V::map(g));
                }
                _ => match a.len() {
                    2 => drop(add(run, &a[0], r)?),
                    _ => out.push(r),
                },
            }
        }
        return Ok(Some(match name {
            "forEach" | "replaceAll" => V::Null,
            "each" => this.clone(),
            "any" => V::Bool(false),
            "every" => V::Bool(true),
            "count" => V::I32(n),
            "find" => V::Null,
            "findResult" => match a.len() {
                2 => a[0].clone(),
                _ => V::Null,
            },
            "findAll" | "groupBy" => V::map(kept),
            "collect" if a.len() == 2 => a[0].clone(),
            _ => {
                copied(out.len())?;
                V::list(out)
            }
        }));
    }
    Ok(Some(match (name, a) {
        ("put", [k, v]) => store(run, k.key()?, v.clone())?,
        ("putIfAbsent", [k, v]) => {
            let k = k.key()?;
            match get(&k) {
                V::Null => {
                    store(run, k, v.clone())?;
                    V::Null
                }
                v => v,
            }
        }
        ("putAll", [of]) => match of {
            V::Map(o) if o.same(m) => V::Null,
            V::Map(o) => {
                copied_map(&o.borrow())?;
                grown(m.borrow().len() + o.borrow().len(), "map")?;
                o.borrow().all().try_for_each(|(_, v)| home.takes(v))?;
                for (k, v) in o.borrow().all() {
                    host::ctx_put(run, m, k, v)?;
                }
                o.borrow().pour(&mut m.borrow_mut());
                V::Null
            }
            V::Null => return Err(null()),
            v => return Err(call::class_cast(v, "java.util.Map")),
        },
        ("remove", [k]) => {
            let k = k.key()?;
            host::ctx_remove(run, m, &k)?;
            let old = m.borrow_mut().remove(&k);
            old.unwrap_or(V::Null)
        }
        ("remove", [k, v]) => {
            let k = k.key()?;
            let there = match m.borrow().at(&k) {
                Some(x) => same(x, v)?,
                None => false,
            };
            if there {
                m.borrow_mut().remove(&k);
            }
            V::Bool(there)
        }
        ("replace", [k, v]) => {
            let k = k.key()?;
            match m.borrow().at(&k).is_some() {
                true => store(run, k, v.clone())?,
                false => V::Null,
            }
        }
        ("replace", [k, old, v]) => {
            let k = k.key()?;
            let there = match m.borrow().at(&k) {
                Some(x) => same(x, old)?,
                None => false,
            };
            if there {
                store(run, k, v.clone())?;
            }
            V::Bool(there)
        }
        ("clear", []) => {
            m.borrow_mut().clear();
            V::Null
        }
        ("containsValue", [v]) => V::Bool(place(m.borrow().values(), v)?.is_some()),
        ("keySet" | "navigableKeySet", []) => V::View(m.clone(), Part::Keys),
        ("values", []) => V::View(m.clone(), Part::Values),
        ("entrySet", []) => V::View(m.clone(), Part::Entries),
        ("keys" | "elements", []) => {
            let v = V::View(m.clone(), if name == "keys" { Part::Keys } else { Part::Values });
            iter(Iter::Items(
                v.items()?.unwrap_or_default().into_iter(),
                "java.util.Enumeration",
            ))
        }
        ("computeIfAbsent" | "computeIfPresent" | "compute" | "merge", [k, .., f]) => {
            let key = k.key()?;
            let old = get(&key);
            let there = !matches!(old, V::Null);
            let size = m.borrow().len();
            let new = match name {
                "computeIfAbsent" if there => return Ok(Some(old)),
                "computeIfAbsent" => match run.call(f, std::slice::from_ref(k))? {
                    V::Null => return Ok(Some(V::Null)),
                    v => v,
                },
                "computeIfPresent" if !there => return Ok(Some(V::Null)),
                "computeIfPresent" | "compute" => run.call(f, &[k.clone(), old])?,
                _ if matches!(a[1], V::Null) => return Err(null()),
                _ if there => run.call(f, &[old, a[1].clone()])?,
                _ => a[1].clone(),
            };
            if m.borrow().len() != size {
                return Err(changed());
            }
            match new {
                V::Null => {
                    m.borrow_mut().remove(&key);
                    V::Null
                }
                v => {
                    v.not_in(m.ptr(), false)?;
                    store(run, key, v.clone())?;
                    v
                }
            }
        }
        ("clone", []) => {
            copied_map(&m.borrow())?;
            V::Map(Shared::new(m.borrow().clone()).of_kind(m.kind()))
        }
        ("getByPath", _) => return by_path(run, this, &text::seq(a, 0)?, a.get(1)).map(Some),
        ("comparator", []) => V::Null,
        (
            "firstKey" | "lastKey" | "firstEntry" | "lastEntry" | "pollFirstEntry" | "pollLastEntry" | "ceilingKey"
            | "ceilingEntry" | "floorKey" | "floorEntry" | "higherKey" | "higherEntry" | "lowerKey" | "lowerEntry"
            | "headMap" | "tailMap" | "subMap" | "descendingMap" | "descendingKeySet",
            _,
        ) => {
            work_checked(m.borrow().len())?;
            let keys: Vec<Key> = m.borrow().keys().cloned().collect();
            let entry = |k: Option<&Key>| match k {
                Some(k) => Pair::alone(V::from_key(k), get(k)),
                None => V::Null,
            };
            match name {
                "firstKey" => V::from_key(keys.first().ok_or_else(no_more)?),
                "lastKey" => V::from_key(keys.last().ok_or_else(no_more)?),
                "firstEntry" => entry(keys.first()),
                "lastEntry" => entry(keys.last()),
                "pollFirstEntry" | "pollLastEntry" => {
                    let k = if name == "pollFirstEntry" {
                        keys.first()
                    } else {
                        keys.last()
                    };
                    let e = entry(k);
                    if let Some(k) = k {
                        m.borrow_mut().remove(k);
                    }
                    e
                }
                "headMap" | "tailMap" | "subMap" => {
                    copied_map(&m.borrow())?;
                    let mut t = Table::new(Order::Sorted);
                    for k in within(name, &keys, a)? {
                        t.insert(k.clone(), get(k));
                    }
                    V::map(t)
                }
                "descendingMap" => {
                    copied_map(&m.borrow())?;
                    V::map(keys.into_iter().rev().map(|k| (k.clone(), get(&k))).collect())
                }
                "descendingKeySet" => {
                    copied(keys.len())?;
                    V::set(keys.into_iter().rev().map(|k| (k, ())).collect())
                }
                _ => {
                    let k = nearest(name, &keys, &a[0].key()?);
                    match name.ends_with("Entry") {
                        true => entry(k),
                        false => k.map_or(V::Null, V::from_key),
                    }
                }
            }
        }
        _ => return Ok(None),
    }))
}

/// `new ArrayList(..)` and the like.
pub fn made_of(class: &str, a: &[V]) -> EsResult<Option<V>> {
    let list = |kind: Kind| -> EsResult<V> {
        let l = match a {
            [] => Vec::new(),
            _ => given(a, 0)?,
        };
        made(64);
        Ok(V::List(Shared::new(l).of_kind(kind)))
    };
    let of_map = |mut t: Table<V>, kind: Kind| -> EsResult<V> {
        match a.first() {
            None => {}
            Some(V::Map(m)) => {
                copied_map(&m.borrow())?;
                m.borrow().pour(&mut t);
            }
            Some(V::Null) => return Err(null()),
            Some(v) => return Err(call::class_cast(v, "java.util.Map")),
        }
        made(64);
        Ok(V::Map(Shared::new(t).of_kind(kind)))
    };
    let of_set = |hashed: bool| -> EsResult<V> {
        let l = match a {
            [] => Vec::new(),
            _ => given(a, 0)?,
        };
        let mut t = match (hashed, l.len()) {
            (true, 0) => Table::hashed(),
            (true, n) => Table::hashed_for(n),
            _ => Table::default(),
        };
        for v in &l {
            t.insert(v.key()?, ());
        }
        made(64);
        Ok(V::set(t))
    };
    // (an order of the keys other than their own is not kept)
    let own = || match a.first() {
        None | Some(V::Null) => Ok(()),
        Some(V::Fn(f)) if matches!(&*f.borrow(), call::Fun::Natural(false)) => Ok(()),
        Some(V::Fn(_)) => Err(EsError::unsupported(format!("[{class}] with a comparator in a script"))),
        Some(v) => Err(call::class_cast(v, "java.util.Comparator")),
    };
    Ok(Some(match class {
        "java.util.ArrayList" => list(Kind::Usual)?,
        "java.util.LinkedList" => list(Kind::LinkedList)?,
        "java.util.ArrayDeque" => list(Kind::ArrayDeque)?,
        "java.util.Vector" => list(Kind::Vector)?,
        "java.util.Stack" => list(Kind::Stack)?,
        "java.util.PriorityQueue" => {
            let l = Shared::new(Vec::new()).of_kind(Kind::Heap);
            if let Some(by @ V::Fn(_)) = a.first() {
                made(64);
                let n = ORDERS.with_borrow_mut(|o| {
                    o.push((l.clone(), by.clone()));
                    o.len()
                });
                if n >= 64 && n.is_power_of_two() {
                    forget();
                }
            }
            V::List(l)
        }
        "java.util.HashMap" => of_map(Table::hashed(), Kind::Usual)?,
        "java.util.LinkedHashMap" => of_map(Table::default(), Kind::Usual)?,
        // (the order of these is that of a `HashMap` here)
        "java.util.Hashtable" => of_map(Table::hashed(), Kind::Hashtable)?,
        "java.util.IdentityHashMap" => of_map(Table::hashed(), Kind::IdentityMap)?,
        "java.util.TreeMap" => {
            own()?;
            V::map(Table::new(Order::Sorted))
        }
        "java.util.TreeSet" => {
            own()?;
            V::set(Table::new(Order::Sorted))
        }
        "java.util.HashSet" => of_set(true)?,
        "java.util.LinkedHashSet" => of_set(false)?,
        "java.util.AbstractMap$SimpleEntry" | "java.util.AbstractMap$SimpleImmutableEntry" => match a {
            [k, v] => Pair::alone(k.clone(), v.clone()),
            [V::Entry(e)] => Pair::alone(e.borrow().key.clone(), e.borrow().value.clone()),
            _ => return Err(null()),
        },
        _ => return Ok(None),
    }))
}

fn fixed_list(l: Vec<V>) -> V {
    V::List(Shared::new(l).of_kind(Kind::Fixed))
}

/// The functions of `Collections`, `Arrays` and `Objects`.
pub fn fixed(run: &mut Run, class: &str, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let the_list = || match a.first() {
        Some(V::List(l)) => Ok(l.clone()),
        Some(V::Null) | None => Err(null()),
        Some(_) => Err(thrown("unsupported_operation_exception", NO_REASON)),
    };
    Ok(Some(match (class, name) {
        ("java.util.Collections", _) => match name {
            "emptyList" => fixed_list(Vec::new()),
            "emptyMap" | "emptySortedMap" | "emptyNavigableMap" => {
                let order = if name == "emptyMap" { Order::Put } else { Order::Sorted };
                V::Map(Shared::new(Table::new(order)).of_kind(Kind::Fixed))
            }
            "emptySet" | "emptySortedSet" | "emptyNavigableSet" => {
                let order = if name == "emptySet" { Order::Put } else { Order::Sorted };
                V::Set(Shared::new(Table::new(order)).of_kind(Kind::Fixed))
            }
            "emptyIterator" | "emptyListIterator" | "emptyEnumeration" => iter(Iter::Back(Vec::new())),
            "singletonList" => fixed_list(a.to_vec()),
            "singleton" => {
                let mut t = Table::default();
                t.insert(a[0].key()?, ());
                V::Set(Shared::new(t).of_kind(Kind::Fixed))
            }
            "singletonMap" => {
                let mut t = Table::default();
                t.insert(a[0].key()?, a[1].clone());
                V::Map(Shared::new(t).of_kind(Kind::Fixed))
            }
            "nCopies" => match int(a, 0) {
                n if n < 0 => return Err(thrown("illegal_argument_exception", format!("List length = {n}"))),
                n => {
                    grown((n as usize).saturating_sub(1), "list")?;
                    copied(n as usize)?;
                    fixed_list(vec![a[1].clone(); n as usize])
                }
            },
            // (a copy: what is done to the list later is not seen in it)
            "unmodifiableList" | "unmodifiableCollection" => match &a[0] {
                V::Null => return Err(null()),
                v => fixed_list(v.items()?.unwrap_or_default()),
            },
            "unmodifiableSet" | "unmodifiableSortedSet" | "unmodifiableNavigableSet" => match &a[0] {
                V::Set(s) => {
                    copied_map(&s.borrow())?;
                    V::Set(Shared::new(s.borrow().clone()).of_kind(Kind::Fixed))
                }
                _ => {
                    let mut t = Table::default();
                    for v in given(a, 0)? {
                        t.insert(v.key()?, ());
                    }
                    V::Set(Shared::new(t).of_kind(Kind::Fixed))
                }
            },
            "unmodifiableMap" | "unmodifiableSortedMap" | "unmodifiableNavigableMap" => match &a[0] {
                V::Map(m) => {
                    copied_map(&m.borrow())?;
                    V::Map(Shared::new(m.borrow().clone()).of_kind(Kind::Fixed))
                }
                _ => return Err(null()),
            },
            "newSetFromMap" => V::set(Table::hashed()),
            "asLifoQueue" => return Err(EsError::unsupported("[Collections.asLifoQueue] in a script")),
            "reverseOrder" => match a.first() {
                None | Some(V::Null) => V::fun(call::Fun::Natural(true)),
                Some(by) => V::fun(call::Fun::Reversed(by.clone())),
            },
            "sort" => {
                sort(run, &the_list()?, a.get(1))?;
                V::Null
            }
            "reverse" => {
                let l = the_list()?;
                l.open()?;
                work_checked(l.borrow().len())?;
                l.borrow_mut().reverse();
                V::Null
            }
            "swap" => {
                let l = the_list()?;
                l.open()?;
                let n = l.borrow().len();
                for i in [int(a, 1), int(a, 2)] {
                    if i < 0 || i as usize >= n {
                        return Err(call::outside(i, n, false));
                    }
                }
                l.borrow_mut().swap(int(a, 1) as usize, int(a, 2) as usize);
                V::Null
            }
            "rotate" => {
                let l = the_list()?;
                l.open()?;
                let n = l.borrow().len();
                work_checked(n)?;
                if n > 0 {
                    l.borrow_mut().rotate_right(int(a, 1).rem_euclid(n as i64) as usize);
                }
                V::Null
            }
            "shuffle" => {
                let l = the_list()?;
                l.open()?;
                let r = match a.get(1) {
                    Some(V::Rng(r)) => r.clone(),
                    _ => Rc::new(JavaRandom::unseeded()),
                };
                let n = l.borrow().len();
                work_checked(n)?;
                for i in (2..=n).rev() {
                    l.borrow_mut().swap(i - 1, r.int_below(i as i32) as usize);
                }
                V::Null
            }
            "fill" => {
                let l = the_list()?;
                l.open()?;
                a[1].not_in(l.ptr(), false)?;
                let n = l.borrow().len();
                work_checked(n)?;
                l.borrow_mut().fill(a[1].clone());
                V::Null
            }
            "replaceAll" => {
                let l = the_list()?;
                l.open()?;
                a[2].not_in(l.ptr(), false)?;
                let mut any = false;
                for i in 0..l.borrow().len() {
                    if same(&l.borrow()[i], &a[1])? {
                        any = true;
                        l.borrow_mut()[i] = a[2].clone();
                    }
                }
                V::Bool(any)
            }
            "copy" => {
                let l = the_list()?;
                let from = given(a, 1)?;
                if from.len() > l.borrow().len() {
                    return Err(thrown("index_out_of_bounds_exception", "Source does not fit in dest"));
                }
                from.iter().try_for_each(|v| v.not_in(l.ptr(), false))?;
                l.borrow_mut()[..from.len()].clone_from_slice(&from);
                V::Null
            }
            "max" | "min" => {
                let mut it = given(a, 0)?.into_iter();
                let mut best = it.next().ok_or_else(no_more)?;
                for v in it {
                    run.tick()?;
                    let c = compared(run, a.get(1), &v, &best)?;
                    if c.is_gt() && name == "max" || c.is_lt() && name == "min" {
                        best = v;
                    }
                }
                best
            }
            "frequency" => {
                let mut n = 0;
                for v in given(a, 0)? {
                    n += same(&v, &a[1])? as i32;
                }
                V::I32(n)
            }
            "disjoint" => {
                let (x, y) = (given(a, 0)?, given(a, 1)?);
                for v in &x {
                    if place(y.iter(), v)?.is_some() {
                        return Ok(Some(V::Bool(false)));
                    }
                }
                V::Bool(true)
            }
            "binarySearch" => {
                let l = given(a, 0)?;
                let (mut lo, mut hi) = (0i64, l.len() as i64 - 1);
                while lo <= hi {
                    let mid = (lo + hi) / 2;
                    match compared(run, a.get(2), &l[mid as usize], &a[1])? {
                        Ordering::Less => lo = mid + 1,
                        Ordering::Greater => hi = mid - 1,
                        Ordering::Equal => return Ok(Some(V::I32(mid as i32))),
                    }
                }
                V::I32(-(lo as i32) - 1)
            }
            "indexOfSubList" | "lastIndexOfSubList" => {
                let (l, of) = (given(a, 0)?, given(a, 1)?);
                let mut at = -1;
                for i in 0..(l.len() + 1).saturating_sub(of.len()) {
                    let mut all = true;
                    for (x, y) in l[i..].iter().zip(&of) {
                        all = all && same(x, y)?;
                    }
                    if all {
                        at = i as i32;
                        if name == "indexOfSubList" {
                            break;
                        }
                    }
                }
                V::I32(at)
            }
            "addAll" => {
                let items = given(a, 1)?;
                let mut any = false;
                for v in items {
                    any |= add(run, &a[0], v)?;
                }
                V::Bool(any)
            }
            "enumeration" => iter(Iter::Items(given(a, 0)?.into_iter(), "java.util.Enumeration")),
            "list" => {
                let mut out = Vec::new();
                if let V::Obj(o) = &a[0] {
                    while let Some(V::Bool(true)) = on_iter(run, o, "hasNext", &[])? {
                        run.tick()?;
                        out.push(on_iter(run, o, "next", &[])?.unwrap_or(V::Null));
                    }
                }
                copied(out.len())?;
                V::list(out)
            }
            _ => return Ok(None),
        },
        ("java.util.Arrays", "asList") => V::list(given(a, 0)?),
        ("java.util.Arrays", "deepEquals") => V::Bool(deep(&a[0], &a[1])?),
        ("java.util.Arrays", "deepHashCode") => V::I32(hash_all(&a[0], true)?),
        ("java.util.Arrays", "deepToString") => {
            let mut out = String::new();
            said(&a[0], &mut out, 0)?;
            V::str(out)
        }
        ("java.util.Objects", _) => match (name, a) {
            ("equals", [x, y]) => V::Bool(same(x, y)?),
            ("deepEquals", [x, y]) => V::Bool(deep(x, y)?),
            ("isNull", [x]) => V::Bool(matches!(x, V::Null)),
            ("nonNull", [x]) => V::Bool(!matches!(x, V::Null)),
            ("hash", [x]) => V::I32(hash_all(x, false)?),
            ("hashCode", [x]) => V::I32(lib::hash(x)?),
            ("toString", [x]) => V::str(x.text()?),
            ("toString", [V::Null, or]) => or.clone(),
            ("toString", [x, _]) => V::str(x.text()?),
            ("requireNonNull", [V::Null]) => return Err(null()),
            ("requireNonNull", [V::Null, why]) => {
                return Err(match why {
                    V::Null => null(),
                    w => thrown("null_pointer_exception", w.text()?),
                })
            }
            ("requireNonNull", [x, ..]) => x.clone(),
            ("compare", [x, y, by]) => match call::identical(x, y) {
                true => V::I32(0),
                false => V::I32(run.int_of(by, &[x.clone(), y.clone()])?),
            },
            _ => return Ok(None),
        },
        _ => return Ok(None),
    }))
}

fn deep(a: &V, b: &V) -> EsResult<bool> {
    stack()?;
    match (a, b) {
        (V::Arr(x, _), V::Arr(y, _)) => {
            work_checked(1)?;
            let (x, y) = (x.borrow(), y.borrow());
            if x.len() != y.len() {
                return Ok(false);
            }
            for (x, y) in x.iter().zip(y.iter()) {
                if !deep(x, y)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        _ => same(a, b),
    }
}

fn hash_all(v: &V, nested: bool) -> EsResult<i32> {
    stack()?;
    let V::Arr(l, _) = v else { return Ok(0) };
    let mut h = 1i32;
    for x in l.borrow().iter() {
        let one = match x {
            V::Arr(..) if nested => hash_all(x, true)?,
            x => lib::hash(x)?,
        };
        h = h.wrapping_mul(31).wrapping_add(one);
    }
    Ok(h)
}

fn said(v: &V, out: &mut String, depth: usize) -> EsResult<()> {
    stack()?;
    if depth > MAX_VALUE_DEPTH {
        return Err(thrown(
            "illegal_argument_exception",
            "Iterable object is self-referencing itself",
        ));
    }
    match v {
        V::Arr(l, _) => {
            out.push('[');
            for (i, x) in l.borrow().iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                said(x, out, depth + 1)?;
                check_len(out.len())?;
            }
            out.push(']');
        }
        v => out.push_str(&v.text()?),
    }
    Ok(())
}

/// The methods of an array itself.
pub fn on_array(l: &Shared<Vec<V>>, ty: types::Ty, name: &str) -> EsResult<Option<V>> {
    Ok(Some(match name {
        "clone" => {
            copied(l.borrow().len())?;
            V::arr(l.borrow().clone(), ty)
        }
        _ => return Ok(None),
    }))
}
