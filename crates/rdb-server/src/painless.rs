//! Painless scripts with statements: the scripts that change documents (`_update`, `_update_by_query`,
//! `_reindex`, the ingest `script` processor), those of runtime fields and of aggregations. Expressions evaluated once
//! per row of a segment (sorting, scoring, filtering) are compiled by `script` instead, which is built for that.
//!
//! Supported: declarations (`def`, `int`, `long`, `double`, `float`, `boolean`, `String`, `List`, `Map`, `Set`, `var`),
//! assignment and compound assignment, `++` / `--`, `if` / `else`, `for`, for-each, `while`, `do`, `break`,
//! `continue`, `return`, ternary and elvis operators, null-safe access (`?.`), list and map literals,
//! `new ArrayList()` / `new HashMap()` / `new HashSet()` / `new Random()`, lambdas where a method takes one (`removeIf`,
//! `sort`, `computeIfAbsent`), the common methods of strings, lists, maps, sets and numbers, dates ([`time`]), and the
//! functions of translated SQL queries ([`sql`]). Lists, maps and sets are shared by reference, as in Painless, and a
//! `HashMap` or `HashSet` has the order of Java ([`table`]). There is one kind of whole number, a `long`.
mod frozen;
mod sql;
mod table;
pub(crate) use table::text_hash;
mod time;
use crate::error::{EsError, EsResult};
use serde_json::{Map, Value as J};
use std::cell::{Cell, RefCell};
use std::rc::Rc;

pub use frozen::{written, Frozen};
pub use table::{Key, Order, Table};
pub use time::Time;

/// Statements a script may execute (the loop counter of Painless, applied to the whole script).
const MAX_STEPS: u64 = 1_000_000;
const MAX_DEPTH: usize = 200;
/// The most operators of chains (`a + b + c`, `a.b.c`) in one statement.
const MAX_CHAINED: usize = 1_000;
/// Limits on the values a script builds: nesting of lists and maps, length of a string or collection,
/// and the size of a value as JSON (so a script cannot exhaust memory by doubling a string or list).
const MAX_VALUE_DEPTH: usize = 1_000;
const MAX_STRING_LEN: usize = 10 * 1024 * 1024;
const MAX_COLLECTION_LEN: usize = 1_000_000;
const MAX_VALUE_BYTES: usize = 100 * 1024 * 1024;
/// The memory of a value as a tree of JSON: a list of numbers takes far more than its text, and a list that is in
/// another one many times is there as often.
const MAX_VALUE_TREE: usize = 256 * 1024 * 1024;

#[derive(Clone, Debug)]
pub enum V {
    Null,
    Bool(bool),
    Int(i64),
    /// a whole number above the largest `long`, as it stands in a document (a `BigInteger` in Elasticsearch):
    /// it is kept exact, and arithmetic takes it as a double
    Big(u64),
    Num(f64),
    Str(Rc<str>),
    List(Shared<Vec<V>>),
    Map(Shared<Table<V>>),
    Set(Shared<Table<()>>),
    /// an entry of a map (`entrySet()`): its key and its value
    Entry(Rc<(V, V)>),
    Time(Rc<Time>),
    /// `doc`: the row of a segment a script is at
    Doc(Rc<Doc>),
    /// `doc['f']`: the values of a field there
    Vals(Vals),
    /// `java.util.Random`: only a script holds one, it has no JSON form
    Rng(Rc<JavaRandom>),
}

/// The fields of a row, read when a script asks for them.
pub trait Row {
    /// The place of a field; an error where the script may not read it, `None`: the mapping has no such one.
    fn field(&self, name: &str) -> EsResult<Option<u32>>;
    /// Whether the mapping has it, for the script to read or not.
    fn has(&self, name: &str) -> EsResult<bool> {
        Ok(self.field(name)?.is_some())
    }
    fn len(&self, field: u32) -> usize;
    /// The `i`th value, which is there.
    fn value(&self, field: u32, i: usize) -> V;
    /// `doc['f']` is the first value itself (`lang: expression`).
    fn plain(&self) -> bool {
        false
    }
}

pub struct Doc(pub Box<dyn Row>);

impl std::fmt::Debug for Doc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("doc")
    }
}

#[derive(Clone, Debug)]
pub struct Vals(Rc<Doc>, u32, Read);

/// How a script came to the values of a field.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Read {
    /// `doc['f']`
    Doc,
    /// `field('f')`: `get` takes what is there instead of a value
    Field,
    /// the same of a field the mapping has not: it is empty
    Unmapped,
}

impl Vals {
    fn len(&self) -> usize {
        match self.2 {
            Read::Unmapped => 0,
            _ => self.0 .0.len(self.1),
        }
    }
    fn at(&self, i: usize) -> V {
        self.0 .0.value(self.1, i)
    }
    pub fn list(&self) -> Vec<V> {
        (0..self.len()).map(|i| self.at(i)).collect()
    }
    fn first(&self) -> EsResult<V> {
        match self.len() {
            0 => Err(no_value()),
            _ => Ok(self.at(0)),
        }
    }
}

fn no_value() -> EsError {
    err("A document doesn't have a value for a field! Use doc[<field>].size()==0 to check if a document is missing a field!")
}

/// What a list or map holds.
pub trait Holds: Default {
    /// The lists and maps directly in it, taken out.
    fn take_inner(&mut self) -> Vec<V>;
}

impl Holds for Vec<V> {
    fn take_inner(&mut self) -> Vec<V> {
        self.drain(..).filter(V::is_container).collect()
    }
}

impl Holds for Table<V> {
    fn take_inner(&mut self) -> Vec<V> {
        self.drain().map(|(_, v)| v).filter(V::is_container).collect()
    }
}

impl Holds for Table<()> {
    // (what is in a set is a copy, and has nothing to be freed apart)
    fn take_inner(&mut self) -> Vec<V> {
        Vec::new()
    }
}

/// A list, map or set, which more than one variable or value may hold. Its last holder frees what is in it level by level:
/// a script can nest hundreds of thousands of them, more than there is stack for one call in another.
#[derive(Debug, Default)]
pub struct Shared<T: Holds>(Rc<RefCell<T>>);

impl<T: Holds> Clone for Shared<T> {
    fn clone(&self) -> Self {
        Shared(self.0.clone())
    }
}

impl<T: Holds> std::ops::Deref for Shared<T> {
    type Target = Rc<RefCell<T>>;
    fn deref(&self) -> &Rc<RefCell<T>> {
        &self.0
    }
}

impl<T: Holds> Shared<T> {
    /// To change it (in place of the method of the cell): see [`Watch`].
    pub fn borrow_mut(&self) -> std::cell::RefMut<'_, T> {
        WATCHED.with_borrow_mut(|w| {
            if let Some((all, changed)) = w {
                *changed = *changed || all.contains(&(Rc::as_ptr(&self.0) as *const () as usize));
            }
        });
        self.0.borrow_mut()
    }
}

thread_local! {
    /// The containers of a value that is watched, and whether one was changed.
    static WATCHED: RefCell<Option<(rustc_hash::FxHashSet<usize>, bool)>> = const { RefCell::new(None) };
}

/// A value several runs of a script are given, with the lists and maps in it: they may share it as long as none changes
/// it.
pub struct Watch {
    of: V,
    all: rustc_hash::FxHashSet<usize>,
}

impl Watch {
    pub fn new(of: V) -> Watch {
        let mut all = rustc_hash::FxHashSet::default();
        let mut next = vec![of.clone()];
        while let Some(v) = next.pop() {
            all.extend(v.home().map(|p| p as usize));
            v.inner(|x| next.push(x.clone()));
        }
        Watch { of, all }
    }

    /// What `f` makes of the value, and whether the value is still as it was.
    pub fn during<R>(&mut self, f: impl FnOnce(&V) -> R) -> (R, bool) {
        /// (also when `f` ends by a panic)
        struct End;
        impl Drop for End {
            fn drop(&mut self) {
                WATCHED.with_borrow_mut(|w| *w = None);
            }
        }
        let all = std::mem::take(&mut self.all);
        WATCHED.with_borrow_mut(|w| *w = Some((all, false)));
        let end = End;
        let out = f(&self.of);
        let (all, changed) = WATCHED.with_borrow_mut(Option::take).unwrap_or_default();
        drop(end);
        self.all = all;
        (out, !changed)
    }
}

thread_local! {
    /// The lists and maps that wait to be freed, while some are.
    static GRAVE: RefCell<Option<Vec<V>>> = const { RefCell::new(None) };
}

impl<T: Holds> Drop for Shared<T> {
    fn drop(&mut self) {
        let _firm = rdb_common::sync::Firm::new();
        let Some(inner) = Rc::get_mut(&mut self.0) else { return };
        let mut inner = inner.get_mut().take_inner();
        if inner.is_empty() {
            return;
        }
        let first = GRAVE.try_with(|g| match &mut *g.borrow_mut() {
            Some(waiting) => {
                waiting.append(&mut inner);
                false
            }
            none => {
                *none = Some(std::mem::take(&mut inner));
                true
            }
        });
        if first == Ok(true) {
            while let Some(v) = GRAVE.with(|g| g.borrow_mut().as_mut().and_then(Vec::pop)) {
                drop(v);
            }
            GRAVE.with(|g| g.borrow_mut().take());
        }
    }
}

/// The generator of `java.util.Random`: the same seed gives the same numbers as in Painless.
#[derive(Debug)]
pub struct JavaRandom {
    seed: Cell<u64>,
    gaussian: Cell<Option<f64>>,
}

impl JavaRandom {
    const MUL: u64 = 0x5DEE_CE66D;
    const MASK: u64 = (1 << 48) - 1;

    fn new(seed: i64) -> Self {
        JavaRandom {
            seed: Cell::new((seed as u64 ^ Self::MUL) & Self::MASK),
            gaussian: Cell::new(None),
        }
    }

    /// `new Random()`: a seed of the operating system's entropy.
    fn unseeded() -> Self {
        use std::hash::{BuildHasher, Hasher};
        Self::new(std::collections::hash_map::RandomState::new().build_hasher().finish() as i64)
    }

    fn next(&self, bits: u32) -> i32 {
        let s = self.seed.get().wrapping_mul(Self::MUL).wrapping_add(0xB) & Self::MASK;
        self.seed.set(s);
        (s >> (48 - bits)) as i32
    }

    fn int_below(&self, bound: i32) -> i32 {
        let mut r = self.next(31);
        let m = bound - 1;
        if bound & m == 0 {
            return ((bound as i64 * r as i64) >> 31) as i32;
        }
        let mut u = r;
        loop {
            r = u % bound;
            if u.wrapping_sub(r).wrapping_add(m) >= 0 {
                return r;
            }
            u = self.next(31);
        }
    }

    fn long(&self) -> i64 {
        ((self.next(32) as i64) << 32).wrapping_add(self.next(32) as i64)
    }

    fn double(&self) -> f64 {
        (((self.next(26) as i64) << 27) + self.next(27) as i64) as f64 / (1u64 << 53) as f64
    }

    fn gaussian(&self) -> f64 {
        if let Some(g) = self.gaussian.take() {
            return g;
        }
        loop {
            let (a, b) = (2.0 * self.double() - 1.0, 2.0 * self.double() - 1.0);
            let s = a * a + b * b;
            if s < 1.0 && s != 0.0 {
                let m = (-2.0 * s.ln() / s).sqrt();
                self.gaussian.set(Some(b * m));
                return a * m;
            }
        }
    }

    fn call(&self, name: &str, a: &[V]) -> EsResult<Option<V>> {
        Ok(Some(match (name, a) {
            ("nextInt", []) => V::Int(self.next(32) as i64),
            ("nextInt", [V::Int(n)]) => match i32::try_from(*n) {
                Ok(n) if n > 0 => V::Int(self.int_below(n) as i64),
                _ => return Err(err("bound must be positive")),
            },
            ("nextLong", []) => V::Int(self.long()),
            ("nextDouble", []) => V::Num(self.double()),
            ("nextFloat", []) => V::Num(crate::sparse::printed(self.next(24) as f32 / (1u32 << 24) as f32)),
            ("nextBoolean", []) => V::Bool(self.next(1) != 0),
            ("nextGaussian", []) => V::Num(self.gaussian()),
            ("setSeed", [V::Int(n)]) => {
                self.seed.set((*n as u64 ^ Self::MUL) & Self::MASK);
                self.gaussian.set(None);
                V::Null
            }
            _ => return Ok(None),
        }))
    }
}

impl V {
    pub fn from_json(j: &J) -> V {
        match j {
            J::Null => V::Null,
            J::Bool(b) => V::Bool(*b),
            J::Number(n) => match n.as_i64() {
                Some(i) => V::Int(i),
                None => match n.as_u64() {
                    Some(u) => V::Big(u),
                    None => V::Num(n.as_f64().unwrap_or(f64::NAN)),
                },
            },
            J::String(s) => V::Str(Rc::from(s.as_str())),
            J::Array(a) => V::list(a.iter().map(V::from_json).collect()),
            J::Object(o) => V::map(o.iter().map(|(k, v)| (k.as_str().into(), V::from_json(v))).collect()),
        }
    }

    /// The value as JSON; a value [`V::checked_json`] refuses (self-referencing, too deep or too large) is
    /// null here. Scripts refuse such values before they leave [`Program::run`].
    pub fn to_json(&self) -> J {
        self.checked_json().unwrap_or(J::Null)
    }

    /// The value as JSON, or an error for a list or map that contains itself, nests too deeply or is too large.
    pub fn checked_json(&self) -> EsResult<J> {
        self.json_within(MAX_VALUE_BYTES)
    }

    fn json_within(&self, bytes: usize) -> EsResult<J> {
        // (looked at before any of it is made)
        self.check(bytes)?;
        Ok(self.json())
    }

    /// The error [`V::checked_json`] gives, without the JSON. Text may be `bytes` long.
    fn check(&self, bytes: usize) -> EsResult<()> {
        let mut left = Left {
            limit: bytes,
            bytes,
            tree: tree_of(bytes),
        };
        self.check_in(&mut Vec::new(), &mut left)?;
        // (what is about to be made is not in the memory of the process yet)
        if tree_of(bytes) - left.tree > LOOK {
            crate::memgov::check_search("script")?;
        }
        Ok(())
    }

    /// (the work is counted, not limited: callers look at values after a run too)
    fn check_in(&self, path: &mut Vec<*const ()>, left: &mut Left) -> EsResult<()> {
        const NODE: usize = std::mem::size_of::<J>();
        let enter = |ptr: *const (), path: &mut Vec<*const ()>| -> EsResult<()> {
            if path.contains(&ptr) {
                return Err(err("Iterable object is self-referencing itself"));
            }
            if path.len() >= MAX_VALUE_DEPTH {
                return Err(err(format!("value is nested deeper than [{MAX_VALUE_DEPTH}] levels")));
            }
            path.push(ptr);
            Ok(())
        };
        match self {
            V::Null | V::Bool(_) | V::Int(_) | V::Big(_) | V::Num(_) | V::Time(_) => {
                work(1);
                Ok(())
            }
            V::Str(s) => {
                work(1 + s.len() / PIECE);
                left.spend(printed(s), s.len())
            }
            V::List(l) => {
                enter(Rc::as_ptr(l) as *const (), path)?;
                let l = l.borrow();
                work(1);
                left.spend(l.len() + 2, l.len() * NODE)?;
                for x in l.iter() {
                    x.check_in(path, left)?;
                }
                path.pop();
                Ok(())
            }
            V::Map(m) => {
                enter(Rc::as_ptr(m) as *const (), path)?;
                let m = m.borrow();
                work(1);
                for (k, v) in m.all() {
                    left.spend(printed_key(k) + 2, 2 * NODE + k.text_len())?;
                    v.check_in(path, left)?;
                }
                path.pop();
                Ok(())
            }
            V::Set(s) => {
                let s = s.borrow();
                work(1 + s.len() / PIECE);
                left.spend(s.len() + 2, s.len() * NODE)?;
                for (k, ()) in s.all() {
                    left.spend(printed_key(k), k.text_len())?;
                }
                Ok(())
            }
            V::Entry(e) => {
                work(1);
                left.spend(20, 4 * NODE)?;
                e.0.check_in(path, left)?;
                e.1.check_in(path, left)
            }
            V::Vals(d) => {
                work(1 + d.len());
                left.spend(d.len() + 2, d.len() * NODE)?;
                (0..d.len()).try_for_each(|i| d.at(i).check_in(path, left))
            }
            V::Rng(_) | V::Doc(_) => Err(err(format!("cannot write a value of type [{}]", self.type_name()))),
        }
    }

    /// A value that was looked at.
    fn json(&self) -> J {
        match self {
            V::Null | V::Rng(_) | V::Doc(_) => J::Null,
            V::Bool(b) => J::Bool(*b),
            V::Int(i) => J::from(*i),
            V::Big(u) => J::from(*u),
            // (a number JSON has not is written as a text)
            V::Num(x) => serde_json::Number::from_f64(*x)
                .map(J::Number)
                .unwrap_or_else(|| J::String(crate::util_fmt::java_double_string(*x))),
            V::Str(s) => J::String(s.to_string()),
            V::List(l) => J::Array(l.borrow().iter().map(V::json).collect()),
            V::Map(m) => J::Object(m.borrow().iter().map(|(k, v)| (key_text(k), v.json())).collect()),
            V::Set(s) => J::Array(s.borrow().keys().map(|k| V::from_key(k).json()).collect()),
            V::Entry(e) => serde_json::json!({"key": e.0.json(), "value": e.1.json()}),
            V::Vals(d) => J::Array(d.list().iter().map(V::json).collect()),
            V::Time(t) => J::String(t.printed()),
        }
    }

    pub fn from_key(k: &Key) -> V {
        match k {
            Key::Null => V::Null,
            Key::Bool(b) => V::Bool(*b),
            Key::Int(i) => V::Int(*i),
            Key::Big(u) => V::Big(*u),
            Key::Num(x) => V::Num(f64::from_bits(*x)),
            Key::Str(s) => V::Str(s.clone()),
            Key::Time(t) => V::Time(t.clone()),
            Key::List(l) => V::list(l.iter().map(V::from_key).collect()),
        }
    }

    /// The value as a key of a map or an element of a set.
    fn key(&self) -> EsResult<Key> {
        Ok(match self {
            V::Null => Key::Null,
            V::Bool(b) => Key::Bool(*b),
            V::Int(i) => Key::Int(*i),
            V::Big(u) => Key::Big(*u),
            V::Num(x) => Key::Num(if x.is_nan() { f64::NAN } else { *x }.to_bits()),
            V::Str(s) => Key::Str(s.clone()),
            V::Time(t) => Key::Time(t.clone()),
            V::List(l) => {
                stack()?;
                copied(l.borrow().len())?;
                Key::List(l.borrow().iter().map(V::key).collect::<EsResult<_>>()?)
            }
            V::Vals(d) => Key::List(d.list().iter().map(V::key).collect::<EsResult<_>>()?),
            V::Map(_) | V::Set(_) | V::Entry(_) | V::Doc(_) | V::Rng(_) => {
                return Err(EsError::unsupported(format!(
                    "a [{}] as the key of a map or in a set",
                    self.type_name()
                )))
            }
        })
    }

    pub fn doc(row: impl Row + 'static) -> V {
        V::Doc(Rc::new(Doc(Box::new(row))))
    }

    /// `toString` of what a script returned.
    pub fn said(&self) -> EsResult<String> {
        self.text()
    }

    pub fn time(t: Time) -> V {
        V::Time(Rc::new(t))
    }

    pub fn set(items: Table<()>) -> V {
        V::Set(Shared(Rc::new(RefCell::new(items))))
    }

    /// What a loop goes over, or one of the methods that take a collection; `None`: it is none.
    fn items(&self) -> EsResult<Option<Vec<V>>> {
        Ok(Some(match self {
            V::List(l) => {
                copied(l.borrow().len())?;
                l.borrow().clone()
            }
            V::Set(s) => {
                let s = s.borrow();
                work_checked(s.len())?;
                copied(s.len())?;
                s.keys().map(V::from_key).collect()
            }
            V::Vals(d) => d.list(),
            _ => return Ok(None),
        }))
    }

    pub fn list(items: Vec<V>) -> V {
        V::List(Shared(Rc::new(RefCell::new(items))))
    }

    pub fn map(items: Table<V>) -> V {
        V::Map(Shared(Rc::new(RefCell::new(items))))
    }

    fn is_container(&self) -> bool {
        matches!(self, V::List(_) | V::Map(_) | V::Entry(_))
    }

    /// The address of a list, map or set.
    fn home(&self) -> Option<*const ()> {
        Some(match self {
            V::List(l) => Rc::as_ptr(l) as *const (),
            V::Map(m) => Rc::as_ptr(m) as *const (),
            V::Set(s) => Rc::as_ptr(s) as *const (),
            _ => return None,
        })
    }

    /// Shows `f` the lists and maps directly in it.
    fn inner(&self, mut f: impl FnMut(&V)) {
        match self {
            V::List(l) => l.borrow().iter().filter(|v| v.is_container()).for_each(f),
            V::Map(m) => m
                .borrow()
                .all()
                .map(|(_, v)| v)
                .filter(|v| v.is_container())
                .for_each(f),
            // (its key is a copy)
            V::Entry(e) if e.1.is_container() => f(&e.1),
            _ => {}
        }
    }

    fn as_home(&self, var: bool) -> Home {
        Home {
            at: self.home().unwrap_or(std::ptr::null()),
            // (the variable and the value itself)
            alone: var && self.holders() == 2,
        }
    }

    /// How many hold it, if it is a list, map or set.
    fn holders(&self) -> usize {
        match self {
            V::List(l) => Rc::strong_count(l),
            V::Map(m) => Rc::strong_count(m),
            V::Set(s) => Rc::strong_count(s),
            _ => 0,
        }
    }

    /// Refuses to put `self` into the list or map at `home` when that one is in it: nothing would ever free them.
    /// `alone`: `home` is held by one variable and by the call under way only.
    fn not_in(&self, home: *const (), alone: bool) -> EsResult<()> {
        // (nothing holds it but a variable, so no other value has it in it)
        if alone && !matches!(self, V::Entry(_)) && self.home() != Some(home) {
            return Ok(());
        }
        let mut todo: Vec<V> = Vec::new();
        if self.is_container() {
            todo.push(self.clone());
        }
        while let Some(v) = todo.pop() {
            if v.home() == Some(home) {
                return Err(err("Iterable object is self-referencing itself"));
            }
            work_checked(match &v {
                V::List(l) => 1 + l.borrow().len(),
                V::Map(m) => 1 + m.borrow().len(),
                _ => 1,
            })?;
            v.inner(|x| todo.push(x.clone()));
        }
        Ok(())
    }

    /// A new string. Whatever made it, it is counted and looked at here: a list in one statement may hold any number
    /// of them. (The error goes up to [`Program::run`].)
    fn str(s: impl AsRef<str>) -> V {
        made(s.as_ref().len() + 32);
        if let Err(e) = check_made() {
            crate::memgov::raise(e);
        }
        V::Str(Rc::from(s.as_ref()))
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            V::Null => "null",
            V::Bool(_) => "boolean",
            V::Int(_) => "long",
            V::Big(_) => "java.math.BigInteger",
            V::Num(_) => "double",
            V::Str(_) => "String",
            V::List(_) => "List",
            V::Map(_) => "Map",
            V::Set(_) => "Set",
            V::Entry(_) => "Map.Entry",
            V::Time(t) => t.type_name(),
            V::Doc(_) => "doc",
            V::Vals(_) => "ScriptDocValues",
            V::Rng(_) => "java.util.Random",
        }
    }

    /// The class of the value in Java.
    fn java_name(&self) -> &'static str {
        match self {
            V::Bool(_) => "java.lang.Boolean",
            V::Int(i) if i32::try_from(*i).is_ok() => "java.lang.Integer",
            V::Int(_) => "java.lang.Long",
            V::Num(_) => "java.lang.Double",
            V::Str(_) => "java.lang.String",
            V::List(_) => "java.util.ArrayList",
            V::Map(m) => match m.borrow().order() {
                Order::Hash(_) => "java.util.HashMap",
                Order::Sorted => "java.util.TreeMap",
                Order::Put => "java.util.LinkedHashMap",
            },
            V::Set(m) => match m.borrow().order() {
                Order::Hash(_) => "java.util.HashSet",
                Order::Sorted => "java.util.TreeSet",
                Order::Put => "java.util.LinkedHashSet",
            },
            V::Entry(_) => "java.util.HashMap.Node",
            V::Vals(d) => match d.len() {
                0 => "org.elasticsearch.index.fielddata.ScriptDocValues",
                _ => match d.at(0) {
                    V::Int(_) => "org.elasticsearch.index.fielddata.ScriptDocValues.Longs",
                    V::Num(_) => "org.elasticsearch.index.fielddata.ScriptDocValues.Doubles",
                    V::Bool(_) => "org.elasticsearch.index.fielddata.ScriptDocValues.Booleans",
                    V::Time(_) => "org.elasticsearch.index.fielddata.ScriptDocValues.Dates",
                    _ => "org.elasticsearch.index.fielddata.ScriptDocValues.Strings",
                },
            },
            v => v.type_name(),
        }
    }

    /// The value in a string. A list or map may be no longer than a string.
    fn text(&self) -> EsResult<String> {
        Ok(match self {
            V::Str(s) => {
                work_checked(s.len() / PIECE)?;
                made(s.len());
                check_made()?;
                s.to_string()
            }
            V::Null => "null".into(),
            V::Num(x) => crate::util_fmt::java_double_string(*x),
            V::Time(t) => t.text(),
            V::List(_) | V::Map(_) | V::Set(_) | V::Entry(_) | V::Vals(_) => {
                self.check(MAX_STRING_LEN)?;
                work_checked(0)?;
                let mut s = String::new();
                self.say(&mut s);
                check_len(s.len())?;
                made(s.len());
                check_made()?;
                s
            }
            V::Doc(_) | V::Rng(_) => self.type_name().into(),
            V::Bool(b) => b.to_string(),
            V::Int(i) => i.to_string(),
            V::Big(u) => u.to_string(),
        })
    }

    /// `toString` of a value that was looked at.
    fn say(&self, out: &mut String) {
        let list = |l: &[V], out: &mut String| {
            out.push('[');
            for (i, v) in l.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                v.say(out);
            }
            out.push(']');
        };
        match self {
            V::List(l) => list(&l.borrow(), out),
            V::Vals(d) => list(&d.list(), out),
            V::Set(s) => {
                out.push('[');
                for (i, k) in s.borrow().keys().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    k.say(out);
                }
                out.push(']');
            }
            V::Map(m) if m.borrow().order() == Order::Sorted && point(&m.borrow()).is_some() => {
                let (lat, lon) = point(&m.borrow()).unwrap_or_default();
                let of = crate::util_fmt::java_double_string;
                out.push_str(&format!("{}, {}", of(lat), of(lon)));
            }
            V::Map(m) => {
                out.push('{');
                for (i, (k, v)) in m.borrow().iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    k.say(out);
                    out.push('=');
                    v.say(out);
                }
                out.push('}');
            }
            V::Entry(e) => {
                e.0.say(out);
                out.push('=');
                e.1.say(out);
            }
            V::Str(s) => out.push_str(s),
            // (of what is no text or collection it cannot fail)
            v => out.push_str(&v.text().unwrap_or_default()),
        }
    }

    /// The bytes of [`V::text`] of a string.
    fn text_len(&self) -> usize {
        match self {
            V::Str(s) => s.len(),
            _ => 0,
        }
    }
}

fn key_text(k: &Key) -> String {
    match k {
        Key::Str(s) => s.to_string(),
        k => {
            let mut s = String::new();
            k.say(&mut s);
            s
        }
    }
}

fn printed_key(k: &Key) -> usize {
    match k {
        Key::Str(s) => printed(s),
        Key::List(l) => 2 + l.iter().map(|k| 1 + printed_key(k)).sum::<usize>(),
        Key::Time(_) => 26,
        _ => 8,
    }
}

/// The bytes of a string as JSON: a control character takes six, a quote two.
fn printed(s: &str) -> usize {
    let more = |b: u8| match b {
        b'"' | b'\\' | 8 | 9 | 10 | 12 | 13 => 1,
        0..=31 => 5,
        _ => 0,
    };
    s.len() + 2 + s.bytes().map(more).sum::<usize>()
}

/// A `geo_point`: a script reads it as a sorted map, which no other value it is given is, and prints it as Java does.
fn point(m: &Table<V>) -> Option<(f64, f64)> {
    let of = |k: &str| m.at(&Key::Str(k.into())).and_then(as_f64);
    (m.len() == 2).then(|| of("lat").zip(of("lon"))).flatten()
}

/// The memory of a value that may be `bytes` long as JSON.
fn tree_of(bytes: usize) -> usize {
    bytes.max(MAX_VALUE_TREE)
}

/// What a value may still take as JSON.
struct Left {
    limit: usize,
    bytes: usize,
    tree: usize,
}

impl Left {
    fn spend(&mut self, bytes: usize, tree: usize) -> EsResult<()> {
        self.bytes = self
            .bytes
            .checked_sub(bytes)
            .ok_or_else(|| err(format!("value is larger than the limit of [{}] bytes", self.limit)))?;
        self.tree = self.tree.checked_sub(tree).ok_or_else(|| {
            err(format!(
                "value takes more than the limit of [{}] bytes of memory",
                tree_of(self.limit)
            ))
        })?;
        Ok(())
    }
}

/// The texts of `items` with `sep` between them. (One string may be in the list thousands of times: the length is
/// looked at before each is copied.)
fn joined<'v>(items: impl Iterator<Item = &'v V>, sep: &str) -> EsResult<V> {
    let mut out = String::new();
    for (i, x) in items.enumerate() {
        check_len(out.len() + sep.len() + x.text_len())?;
        work_checked(1 + sep.len() / PIECE)?;
        if i > 0 {
            out.push_str(sep);
        }
        out.push_str(&x.text()?);
    }
    check_len(out.len())?;
    Ok(V::str(out))
}

fn err(reason: impl Into<String>) -> EsError {
    EsError::new(400, "script_exception", format!("runtime error: {}", reason.into()))
}

/// The limits on the depth say how tall a script is; whether the stack of the thread holds that is looked at.
#[inline]
fn stack() -> EsResult<()> {
    const SPARE: usize = 512 << 10;
    if rdb_common::thread::stack_left() < SPARE {
        return Err(compile_err("the script is nested too deeply"));
    }
    Ok(())
}

fn compile_err(reason: impl Into<String>) -> EsError {
    EsError::new(400, "script_exception", format!("compile error: {}", reason.into()))
}

// ---------------------------------------------------------------------------------------------------------
// lexer

#[derive(Clone, Debug, PartialEq)]
enum T {
    Int(i64),
    Num(f64),
    Str(String),
    Id(String),
    Op(&'static str),
    /// `/pattern/flags`
    Re(String, String),
}

const OPS: [&str; 55] = [
    "==~", "=~", ">>>=", ">>>", "<<=", ">>=", "&=", "|=", "^=", "<<", ">>", "===", "!==", "?.", "?:", "->", "++", "--",
    "+=", "-=", "*=", "/=", "%=", "==", "!=", "<=", ">=", "&&", "||", "+", "-", "*", "/", "%", "<", ">", "!", "=", "?",
    ":", ".", ",", ";", "(", ")", "[", "]", "{", "}", "&", "|", "^", "~", "@", "#",
];

fn lex(src: &str) -> EsResult<Vec<T>> {
    let c: Vec<char> = src.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < c.len() {
        let ch = c[i];
        if ch.is_whitespace() {
            i += 1;
        } else if ch == '/' && c.get(i + 1) == Some(&'/') {
            while i < c.len() && c[i] != '\n' {
                i += 1;
            }
        } else if ch == '/' && c.get(i + 1) == Some(&'*') {
            i += 2;
            while i + 1 < c.len() && !(c[i] == '*' && c[i + 1] == '/') {
                i += 1;
            }
            i += 2;
        } else if ch == '/'
            && !matches!(
                out.last(),
                Some(T::Int(_) | T::Num(_) | T::Str(_) | T::Id(_) | T::Op(")" | "]"))
            )
        {
            // (a slash after a value divides it)
            let start = i + 1;
            i = start;
            while c.get(i).is_some_and(|x| *x != '/' && *x != '\n') {
                i += if c[i] == '\\' { 2 } else { 1 };
            }
            if c.get(i) != Some(&'/') {
                return Err(compile_err("unexpected character [/]."));
            }
            let text = c[start..i].iter().collect();
            i += 1;
            let flags: String = c[i..].iter().take_while(|x| x.is_ascii_alphabetic()).collect();
            i += flags.len();
            out.push(T::Re(text, flags));
        } else if ch.is_ascii_digit() || (ch == '.' && c.get(i + 1).is_some_and(|d| d.is_ascii_digit())) {
            let start = i;
            let mut float = false;
            while i < c.len() {
                match c[i] {
                    d if d.is_ascii_digit() => i += 1,
                    // a dot is part of the number only when a digit follows (`1.5`, not `list.size()`)
                    '.' if !float && c.get(i + 1).is_some_and(|d| d.is_ascii_digit()) => {
                        float = true;
                        i += 1;
                    }
                    'e' | 'E'
                        if c.get(i + 1)
                            .is_some_and(|d| d.is_ascii_digit() || *d == '-' || *d == '+') =>
                    {
                        float = true;
                        i += 2;
                    }
                    _ => break,
                }
            }
            let text: String = c[start..i].iter().collect();
            match c.get(i) {
                Some('L' | 'l') => i += 1,
                Some('d' | 'D' | 'f' | 'F') => {
                    float = true;
                    i += 1;
                }
                _ => {}
            }
            out.push(if float {
                T::Num(text.parse().map_err(|_| compile_err(format!("bad number [{text}]")))?)
            } else {
                T::Int(text.parse().map_err(|_| compile_err(format!("bad number [{text}]")))?)
            });
        } else if ch == '\'' || ch == '"' {
            let mut s = String::new();
            i += 1;
            loop {
                match c.get(i) {
                    None => return Err(compile_err("unterminated string")),
                    Some(q) if *q == ch => break,
                    Some('\\') => {
                        i += 1;
                        s.push(match c.get(i) {
                            Some('n') => '\n',
                            Some('t') => '\t',
                            Some('r') => '\r',
                            Some(other) => *other,
                            None => return Err(compile_err("unterminated string")),
                        });
                    }
                    Some(other) => s.push(*other),
                }
                i += 1;
            }
            i += 1;
            out.push(T::Str(s));
        } else if ch.is_alphabetic() || ch == '_' || ch == '$' {
            let start = i;
            while i < c.len() && (c[i].is_alphanumeric() || c[i] == '_' || c[i] == '$') {
                i += 1;
            }
            out.push(T::Id(c[start..i].iter().collect()));
        } else {
            let rest: String = c[i..(i + 4).min(c.len())].iter().collect();
            let op = OPS
                .iter()
                .find(|o| rest.starts_with(**o))
                .ok_or_else(|| compile_err(format!("unexpected character [{ch}]")))?;
            i += op.chars().count();
            out.push(T::Op(op));
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------------------------------------
// syntax tree

/// The number of a name in the script (see [`Program::names`]).
pub type Name = u32;

#[derive(Debug)]
enum Stmt {
    Expr(Expr),
    Decl(Vec<(Name, Option<Expr>)>),
    If(Expr, Box<Stmt>, Option<Box<Stmt>>),
    While(Expr, Box<Stmt>),
    /// `do body while (cond)`
    Until(Box<Stmt>, Expr),
    For(Option<Box<Stmt>>, Option<Expr>, Option<Expr>, Box<Stmt>),
    ForIn(Name, Expr, Box<Stmt>),
    Block(Vec<Stmt>),
    Return(Option<Expr>),
    Break,
    Continue,
}

#[derive(Debug)]
enum Expr {
    Lit(Lit),
    Var(Name),
    /// `target.name` (`true` — null-safe)
    Field(Box<Expr>, Rc<str>, bool),
    Index(Box<Expr>, Box<Expr>),
    /// `target.method(args)` (`true` — null-safe)
    Call(Box<Expr>, String, Vec<Expr>, bool),
    /// `Math.max(a, b)`, `Integer.parseInt(s)`
    Static(String, String, Vec<Expr>),
    /// a constant of a class: `ChronoUnit.DAYS`
    Const(String, String),
    /// a function of a translated SQL query
    Sql(String, Vec<Expr>),
    New(String, Vec<Expr>),
    ListLit(Vec<Expr>),
    MapLit(Vec<(Expr, Expr)>),
    /// its parameters, and an expression or a block
    Lambda(Vec<Name>, Box<Stmt>),
    Neg(Box<Expr>),
    Not(Box<Expr>),
    /// `~x`
    Flip(Box<Expr>),
    Bin(&'static str, Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Tern(Box<Expr>, Box<Expr>, Box<Expr>),
    Elvis(Box<Expr>, Box<Expr>),
    /// `target = value` or `target op= value`
    Assign(Box<Expr>, Option<&'static str>, Box<Expr>),
    /// `++x` / `x++` (`true` — the value before the change is the result)
    Step(Box<Expr>, i64, bool),
    Cast(String, Box<Expr>),
    InstanceOf(Box<Expr>, String),
    /// `text =~ /pattern/`; `==~` has the pattern for the whole text
    Matches(Box<Expr>, regex::Regex),
}

#[derive(Clone, Debug)]
enum Lit {
    Null,
    Bool(bool),
    Int(i64),
    Num(f64),
    Str(Rc<str>),
}

const TYPES: [&str; 47] = [
    "def",
    "var",
    "int",
    "long",
    "short",
    "byte",
    "double",
    "float",
    "boolean",
    "char",
    "String",
    "List",
    "Map",
    "ArrayList",
    "HashMap",
    "Object",
    "Random",
    "Integer",
    "Long",
    "Double",
    "Boolean",
    "Set",
    "HashSet",
    "TreeSet",
    "LinkedHashSet",
    "TreeMap",
    "LinkedHashMap",
    "LinkedList",
    "Collection",
    "Iterable",
    "Entry",
    "Number",
    "Float",
    "Short",
    "Byte",
    "Character",
    "CharSequence",
    "StringBuilder",
    "ZonedDateTime",
    "LocalDate",
    "LocalTime",
    "LocalDateTime",
    "Instant",
    "ZoneId",
    "DayOfWeek",
    "Month",
    "DateTimeFormatter",
];

/// Classes with functions or constants a script may use.
const CLASSES: [&str; 31] = [
    "System",
    "Math",
    "Integer",
    "Long",
    "Double",
    "Float",
    "String",
    "Boolean",
    "Character",
    "Objects",
    "Collections",
    "Comparator",
    "Arrays",
    "List",
    "Map",
    "Set",
    "ZonedDateTime",
    "Instant",
    "LocalDate",
    "ZoneId",
    "ZoneOffset",
    "DateTimeFormatter",
    "ChronoUnit",
    "ChronoField",
    "IsoFields",
    "TextStyle",
    "Locale",
    "DayOfWeek",
    "Month",
    "InternalSqlScriptUtils",
    "InternalQlScriptUtils",
];

/// The names every program knows, by their places.
const NAMES: [&str; 2] = ["doc", EMITTED];
const DOC: Name = 0;
const EMIT: Name = 1;

struct Parser {
    t: Vec<T>,
    i: usize,
    depth: usize,
    /// operators of chains in the statement so far
    chained: usize,
    names: Vec<Box<str>>,
    /// those that the script declares
    own: Vec<Name>,
}

/// How many `>` a token closes.
fn closes(t: &T) -> usize {
    match t {
        T::Op(o @ (">" | ">>" | ">>>")) => o.len(),
        _ => 0,
    }
}

impl Parser {
    fn name(&mut self, name: &str) -> Name {
        let at = self.names.iter().position(|n| **n == *name).unwrap_or_else(|| {
            self.names.push(name.into());
            self.names.len() - 1
        });
        at as Name
    }
    fn declared(&mut self, name: &str) -> Name {
        let n = self.name(name);
        self.own.push(n);
        n
    }
    fn peek(&self) -> Option<&T> {
        self.t.get(self.i)
    }
    fn is(&self, op: &str) -> bool {
        matches!(self.peek(), Some(T::Op(o)) if *o == op)
    }
    fn eat(&mut self, op: &str) -> bool {
        if self.is(op) {
            self.i += 1;
            true
        } else {
            false
        }
    }
    fn expect(&mut self, op: &str) -> EsResult<()> {
        if self.eat(op) {
            Ok(())
        } else {
            Err(compile_err(format!(
                "expected [{op}] but found [{}]",
                self.peek().map_or("end of script".to_string(), |t| format!("{t:?}"))
            )))
        }
    }
    fn is_id(&self, word: &str) -> bool {
        matches!(self.peek(), Some(T::Id(w)) if w == word)
    }
    fn ident(&mut self) -> EsResult<String> {
        match self.peek().cloned() {
            Some(T::Id(w)) => {
                self.i += 1;
                Ok(w)
            }
            other => Err(compile_err(format!("expected a name but found [{other:?}]"))),
        }
    }
    fn deeper(&mut self) -> EsResult<()> {
        stack()?;
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(compile_err("the script is nested too deeply"));
        }
        Ok(())
    }

    /// [`Parser::deeper`] for an operator that takes the expression before it as its operand. Such chains in
    /// parentheses, one in another, make a tree of the height of all of them.
    fn taller(&mut self) -> EsResult<()> {
        self.chained += 1;
        if self.chained > MAX_CHAINED {
            return Err(compile_err("the script is nested too deeply"));
        }
        self.deeper()
    }

    /// A type name followed by a variable name starts a declaration (`int x`, `List<String> xs`, `def[] a`).
    fn at_declaration(&self) -> bool {
        let Some(T::Id(w)) = self.peek() else { return false };
        if !TYPES.contains(&w.as_str()) {
            return false;
        }
        let mut j = self.i + 1;
        // (`Map.Entry e`)
        if matches!((self.t.get(j), self.t.get(j + 1)), (Some(T::Op(".")), Some(T::Id(e))) if e == "Entry") {
            j += 2;
        }
        // generic parameters and array brackets
        if matches!(self.t.get(j), Some(T::Op("<"))) {
            let mut depth = 0;
            while let Some(t) = self.t.get(j) {
                depth = (depth + usize::from(*t == T::Op("<"))).saturating_sub(closes(t));
                j += 1;
                if depth == 0 {
                    break;
                }
            }
        }
        while matches!((self.t.get(j), self.t.get(j + 1)), (Some(T::Op("[")), Some(T::Op("]")))) {
            j += 2;
        }
        matches!(self.t.get(j), Some(T::Id(_)))
    }

    fn skip_type(&mut self) {
        self.i += 1;
        if self.is(".") && matches!(self.t.get(self.i + 1), Some(T::Id(e)) if e == "Entry") {
            self.i += 2;
        }
        if self.is("<") {
            let mut depth = 0usize;
            while let Some(t) = self.peek() {
                depth = (depth + usize::from(*t == T::Op("<"))).saturating_sub(closes(t));
                self.i += 1;
                if depth == 0 {
                    break;
                }
            }
        }
        while self.is("[") && matches!(self.t.get(self.i + 1), Some(T::Op("]"))) {
            self.i += 2;
        }
    }

    fn statement(&mut self) -> EsResult<Stmt> {
        self.deeper()?;
        let before = self.chained;
        let s = self.statement_inner();
        self.chained = before;
        self.depth -= 1;
        s
    }

    fn block_or_statement(&mut self) -> EsResult<Stmt> {
        if self.eat("{") {
            let mut body = Vec::new();
            while !self.is("}") {
                if self.peek().is_none() {
                    return Err(compile_err("missing [}]"));
                }
                body.push(self.statement()?);
            }
            self.expect("}")?;
            Ok(Stmt::Block(body))
        } else {
            self.statement()
        }
    }

    fn declaration(&mut self) -> EsResult<Stmt> {
        // a `double` or `float` local holds a double whatever its initializer (`double t = 0` is 0.0)
        let floating = matches!(self.peek(), Some(T::Id(t)) if matches!(t.as_str(), "double" | "float" | "Double" | "Float"))
            && !matches!(self.t.get(self.i + 1), Some(T::Op("[")));
        // (`int n;` is 0)
        let array = matches!(self.t.get(self.i + 1), Some(T::Op("[")));
        let unset = match self.peek() {
            Some(T::Id(t)) if !array => match t.as_str() {
                "int" | "long" | "short" | "byte" => Some(Lit::Int(0)),
                "double" | "float" => Some(Lit::Num(0.0)),
                "boolean" => Some(Lit::Bool(false)),
                _ => None,
            },
            _ => None,
        };
        self.skip_type();
        let mut vars = Vec::new();
        loop {
            let name = self.ident()?;
            let name = self.declared(&name);
            let init = match self.eat("=") {
                true => Some(self.expr()?),
                false => unset.clone().map(Expr::Lit),
            };
            let init = match init {
                Some(e) if floating => Some(Expr::Cast("double".into(), Box::new(e))),
                other => other,
            };
            vars.push((name, init));
            if !self.eat(",") {
                break;
            }
        }
        Ok(Stmt::Decl(vars))
    }

    fn statement_inner(&mut self) -> EsResult<Stmt> {
        if self.eat(";") {
            return Ok(Stmt::Block(vec![]));
        }
        if self.is("{") {
            return self.block_or_statement();
        }
        if self.is_id("if") {
            self.i += 1;
            self.expect("(")?;
            let cond = self.expr()?;
            self.expect(")")?;
            let then = self.block_or_statement()?;
            let otherwise = if self.is_id("else") {
                self.i += 1;
                Some(Box::new(self.block_or_statement()?))
            } else {
                None
            };
            return Ok(Stmt::If(cond, Box::new(then), otherwise));
        }
        if self.is_id("while") {
            self.i += 1;
            self.expect("(")?;
            let cond = self.expr()?;
            self.expect(")")?;
            return Ok(Stmt::While(cond, Box::new(self.block_or_statement()?)));
        }
        if self.is_id("do") && matches!(self.t.get(self.i + 1), Some(T::Op("{"))) {
            self.i += 1;
            let body = self.block_or_statement()?;
            if !self.is_id("while") {
                return Err(compile_err("expected [while] after the body of [do]"));
            }
            self.i += 1;
            self.expect("(")?;
            let cond = self.expr()?;
            self.expect(")")?;
            if !self.eat(";") && !self.is("}") && self.peek().is_some() {
                return Err(compile_err(format!("expected [;] but found [{:?}]", self.peek())));
            }
            return Ok(Stmt::Until(Box::new(body), cond));
        }
        if self.is_id("for") {
            self.i += 1;
            self.expect("(")?;
            // for (def x : items) / for (x in items)
            let save = self.i;
            if self.at_declaration() {
                self.skip_type();
            }
            if let (Some(T::Id(name)), Some(T::Op(":")) | Some(T::Id(_))) = (self.t.get(self.i), self.t.get(self.i + 1))
            {
                let each = matches!(self.t.get(self.i + 1), Some(T::Op(":")))
                    || matches!(self.t.get(self.i + 1), Some(T::Id(w)) if w == "in");
                if each {
                    let name = name.clone();
                    self.i += 2;
                    let name = self.declared(&name);
                    let items = self.expr()?;
                    self.expect(")")?;
                    return Ok(Stmt::ForIn(name, items, Box::new(self.block_or_statement()?)));
                }
            }
            self.i = save;
            let init = if self.is(";") {
                None
            } else if self.at_declaration() {
                Some(Box::new(self.declaration()?))
            } else {
                Some(Box::new(Stmt::Expr(self.expr()?)))
            };
            self.expect(";")?;
            let cond = if self.is(";") { None } else { Some(self.expr()?) };
            self.expect(";")?;
            let step = if self.is(")") { None } else { Some(self.expr()?) };
            self.expect(")")?;
            return Ok(Stmt::For(init, cond, step, Box::new(self.block_or_statement()?)));
        }
        let simple = if self.is_id("return") {
            self.i += 1;
            if self.is(";") || self.is("}") || self.peek().is_none() {
                Stmt::Return(None)
            } else {
                Stmt::Return(Some(self.expr()?))
            }
        } else if self.is_id("break") {
            self.i += 1;
            Stmt::Break
        } else if self.is_id("continue") {
            self.i += 1;
            Stmt::Continue
        } else if self.at_declaration() {
            self.declaration()?
        } else {
            Stmt::Expr(self.expr()?)
        };
        // the last statement of a block or of the script may go without a semicolon
        if !self.eat(";") && !self.is("}") && self.peek().is_some() {
            return Err(compile_err(format!("expected [;] but found [{:?}]", self.peek())));
        }
        Ok(simple)
    }

    fn expr(&mut self) -> EsResult<Expr> {
        self.deeper()?;
        let e = self.assignment();
        self.depth -= 1;
        e
    }

    fn assignment(&mut self) -> EsResult<Expr> {
        let target = self.ternary()?;
        for (op, bin) in [
            ("=", None),
            ("+=", Some("+")),
            ("-=", Some("-")),
            ("*=", Some("*")),
            ("/=", Some("/")),
            ("%=", Some("%")),
            ("&=", Some("&")),
            ("|=", Some("|")),
            ("^=", Some("^")),
            ("<<=", Some("<<")),
            (">>=", Some(">>")),
            (">>>=", Some(">>>")),
        ] {
            if self.eat(op) {
                if !matches!(target, Expr::Var(_) | Expr::Field(..) | Expr::Index(..)) {
                    return Err(compile_err(
                        "the left side of an assignment must be a variable, a field or an element",
                    ));
                }
                let value = self.expr()?;
                return Ok(Expr::Assign(Box::new(target), bin, Box::new(value)));
            }
        }
        Ok(target)
    }

    fn ternary(&mut self) -> EsResult<Expr> {
        let cond = self.binary(0)?;
        if self.eat("?:") {
            self.deeper()?;
            let other = self.ternary()?;
            self.depth -= 1;
            return Ok(Expr::Elvis(Box::new(cond), Box::new(other)));
        }
        if self.eat("?") {
            let a = self.expr()?;
            self.expect(":")?;
            let b = self.expr()?;
            return Ok(Expr::Tern(Box::new(cond), Box::new(a), Box::new(b)));
        }
        Ok(cond)
    }

    fn binary(&mut self, min: u8) -> EsResult<Expr> {
        let mut lhs = self.unary()?;
        // every operator applied in this loop makes the (left-deep) tree one level taller
        let mut chain = 0;
        loop {
            if self.is_id("instanceof") {
                self.taller()?;
                chain += 1;
                self.i += 1;
                let ty = self.ident()?;
                lhs = Expr::InstanceOf(Box::new(lhs), ty);
                continue;
            }
            let Some(T::Op(op)) = self.peek().cloned() else { break };
            let prec = match op {
                "||" => 1,
                "&&" => 2,
                "|" => 3,
                "^" => 4,
                "&" => 5,
                "==" | "!=" | "===" | "!==" | "=~" | "==~" => 6,
                "<" | "<=" | ">" | ">=" => 7,
                "<<" | ">>" | ">>>" => 8,
                "+" | "-" => 9,
                "*" | "/" | "%" => 10,
                _ => break,
            };
            if prec <= min {
                break;
            }
            self.taller()?;
            chain += 1;
            self.i += 1;
            if matches!(op, "=~" | "==~") {
                let Some(T::Re(text, flags)) = self.peek().cloned() else {
                    return Err(compile_err(format!("[{op}] takes a pattern written as /pattern/ here")));
                };
                self.i += 1;
                lhs = Expr::Matches(Box::new(lhs), pattern(&text, &flags, op == "==~")?);
                continue;
            }
            let rhs = self.binary(prec)?;
            lhs = match op {
                "||" => Expr::Or(Box::new(lhs), Box::new(rhs)),
                "&&" => Expr::And(Box::new(lhs), Box::new(rhs)),
                "===" => Expr::Bin("==", Box::new(lhs), Box::new(rhs)),
                "!==" => Expr::Bin("!=", Box::new(lhs), Box::new(rhs)),
                op => Expr::Bin(op, Box::new(lhs), Box::new(rhs)),
            };
        }
        self.depth -= chain;
        Ok(lhs)
    }

    fn unary(&mut self) -> EsResult<Expr> {
        self.deeper()?;
        let e = self.unary_inner();
        self.depth -= 1;
        e
    }

    fn unary_inner(&mut self) -> EsResult<Expr> {
        if self.eat("-") {
            return Ok(Expr::Neg(Box::new(self.unary()?)));
        }
        if self.eat("+") {
            return self.unary();
        }
        if self.eat("!") {
            return Ok(Expr::Not(Box::new(self.unary()?)));
        }
        if self.eat("~") {
            return Ok(Expr::Flip(Box::new(self.unary()?)));
        }
        for (op, delta) in [("++", 1), ("--", -1)] {
            if self.eat(op) {
                let target = self.unary()?;
                return Ok(Expr::Step(Box::new(target), delta, false));
            }
        }
        // a cast: (int) x
        if self.is("(") {
            if let (Some(T::Id(ty)), Some(T::Op(")"))) = (self.t.get(self.i + 1), self.t.get(self.i + 2)) {
                if TYPES.contains(&ty.as_str()) {
                    let ty = ty.clone();
                    self.i += 3;
                    return Ok(Expr::Cast(ty, Box::new(self.unary()?)));
                }
            }
        }
        let mut e = self.primary()?;
        // each postfix (`.f`, `[i]`, `()`, `++`) nests the expression one level deeper
        let mut chain = 0;
        loop {
            if [".", "?.", "[", "++", "--"].iter().any(|op| self.is(op)) {
                self.taller()?;
                chain += 1;
            }
            if self.is(".") || self.is("?.") {
                let safe = self.is("?.");
                self.i += 1;
                let name = self.ident()?;
                if self.eat("(") {
                    let args = self.arguments()?;
                    e = Expr::Call(Box::new(e), name, args, safe);
                } else {
                    e = Expr::Field(Box::new(e), name.as_str().into(), safe);
                }
            } else if self.eat("[") {
                let index = self.expr()?;
                self.expect("]")?;
                e = Expr::Index(Box::new(e), Box::new(index));
            } else if self.eat("++") {
                e = Expr::Step(Box::new(e), 1, true);
            } else if self.eat("--") {
                e = Expr::Step(Box::new(e), -1, true);
            } else {
                break;
            }
        }
        self.depth -= chain;
        Ok(e)
    }

    /// The parameters of a lambda that begins here, up to its arrow: `x ->`, `(a, b) ->`, `(String a, int b) ->`.
    fn parameters(&mut self) -> EsResult<Option<Vec<Name>>> {
        if let (Some(T::Id(name)), Some(T::Op("->"))) = (self.t.get(self.i), self.t.get(self.i + 1)) {
            let name = name.clone();
            self.i += 2;
            return Ok(Some(vec![self.declared(&name)]));
        }
        if !self.is("(") {
            return Ok(None);
        }
        let end = (self.i + 1..self.t.len()).find(|i| matches!(self.t[*i], T::Op("(" | ")")));
        if !end.is_some_and(|e| self.t[e] == T::Op(")") && self.t.get(e + 1) == Some(&T::Op("->"))) {
            return Ok(None);
        }
        self.i += 1;
        let mut out = Vec::new();
        while !self.eat(")") {
            if self.at_declaration() {
                self.skip_type();
            }
            let name = self.ident()?;
            out.push(self.declared(&name));
            if !self.is(")") {
                self.expect(",")?;
            }
        }
        self.expect("->")?;
        Ok(Some(out))
    }

    /// Arguments after an opening parenthesis; lambdas (`x -> expr`, `(a, b) -> { ... }`) may be among them.
    fn arguments(&mut self) -> EsResult<Vec<Expr>> {
        let mut args = Vec::new();
        if self.eat(")") {
            return Ok(args);
        }
        loop {
            match self.parameters()? {
                Some(names) if self.is("{") => {
                    self.deeper()?;
                    args.push(Expr::Lambda(names, Box::new(self.block_or_statement()?)));
                    self.depth -= 1;
                }
                Some(names) => args.push(Expr::Lambda(names, Box::new(Stmt::Expr(self.expr()?)))),
                None => args.push(self.expr()?),
            }
            if !self.eat(",") {
                break;
            }
        }
        self.expect(")")?;
        Ok(args)
    }

    fn primary(&mut self) -> EsResult<Expr> {
        let tok = self
            .peek()
            .cloned()
            .ok_or_else(|| compile_err("unexpected end of script."))?;
        self.i += 1;
        Ok(match tok {
            T::Int(i) => Expr::Lit(Lit::Int(i)),
            T::Num(x) => Expr::Lit(Lit::Num(x)),
            T::Str(s) => Expr::Lit(Lit::Str(Rc::from(s.as_str()))),
            T::Op("(") => {
                let e = self.expr()?;
                self.expect(")")?;
                e
            }
            T::Op("[") => {
                // [] list, [:] empty map, [k: v, ...] map, [a, b] list
                if self.eat("]") {
                    return Ok(Expr::ListLit(vec![]));
                }
                if self.is(":") && matches!(self.t.get(self.i + 1), Some(T::Op("]"))) {
                    self.i += 2;
                    return Ok(Expr::MapLit(vec![]));
                }
                let first = self.expr()?;
                if self.eat(":") {
                    let mut entries = vec![(first, self.expr()?)];
                    while self.eat(",") {
                        let k = self.expr()?;
                        self.expect(":")?;
                        entries.push((k, self.expr()?));
                    }
                    self.expect("]")?;
                    Expr::MapLit(entries)
                } else {
                    let mut items = vec![first];
                    while self.eat(",") {
                        items.push(self.expr()?);
                    }
                    self.expect("]")?;
                    Expr::ListLit(items)
                }
            }
            T::Id(w) => match w.as_str() {
                "true" => Expr::Lit(Lit::Bool(true)),
                "false" => Expr::Lit(Lit::Bool(false)),
                "null" => Expr::Lit(Lit::Null),
                "new" => {
                    let ty = self.ident()?;
                    if self.is("<") {
                        self.i -= 1;
                        self.skip_type();
                    }
                    self.expect("(")?;
                    Expr::New(ty, self.arguments()?)
                }
                class if CLASSES.contains(&class) && self.is(".") => {
                    self.i += 1;
                    let name = self.ident()?;
                    if !self.eat("(") {
                        return Ok(match Time::constant(class, &name) {
                            Some(_) => Expr::Const(w, name),
                            None => Expr::Static(w, name, vec![]),
                        });
                    }
                    let args = self.arguments()?;
                    if let "InternalSqlScriptUtils" | "InternalQlScriptUtils" = class {
                        if !sql::takes(class, &name).is_some_and(|n| n.contains(&args.len())) {
                            let place = match class {
                                "InternalSqlScriptUtils" => {
                                    "org.elasticsearch.xpack.sql.expression.function.scalar.whitelist"
                                }
                                _ => "org.elasticsearch.xpack.ql.expression.function.scalar.whitelist",
                            };
                            return Err(compile_err(format!(
                                "static method [{place}.{class}, {name}/{}] not found",
                                args.len()
                            )));
                        }
                        return Ok(Expr::Sql(name, args));
                    }
                    Expr::Static(w, name, args)
                }
                // `field('f')` and `$('f', instead)` read what `doc` does
                "field" | "$" if self.is("(") => {
                    self.i += 1;
                    let mut args = self.arguments()?;
                    if args.len() != if w == "$" { 2 } else { 1 } {
                        return Err(compile_err(format!(
                            "Unknown call [{w}] with [{}] arguments.",
                            args.len()
                        )));
                    }
                    args.insert(0, Expr::Var(DOC));
                    Expr::Static("$".into(), w, args)
                }
                "emit" if self.is("(") => {
                    self.i += 1;
                    Expr::Static(String::new(), w, self.arguments()?)
                }
                // `Character::isDigit`: a function of one value
                class if (TYPES.contains(&class) || CLASSES.contains(&class)) && self.is(":") => {
                    if !matches!(self.t.get(self.i + 1), Some(T::Op(":"))) {
                        return Ok(Expr::Var(self.name(&w)));
                    }
                    self.i += 2;
                    let name = self.ident()?;
                    let x = self.declared("__referred");
                    let of = Expr::Var(x);
                    let body = match (class, name.as_str()) {
                        (_, "new") => Expr::New(w, vec![]),
                        ("Character" | "Math" | "Objects" | "Collections" | "Arrays", _)
                        | (_, "valueOf" | "parseInt" | "parseLong" | "parseDouble" | "parseFloat" | "parseBoolean") => {
                            Expr::Static(w, name, vec![of])
                        }
                        _ => Expr::Call(Box::new(of), name, vec![], false),
                    };
                    Expr::Lambda(vec![x], Box::new(Stmt::Expr(body)))
                }
                _ => Expr::Var(self.name(&w)),
            },
            other => return Err(compile_err(format!("unexpected [{other:?}]"))),
        })
    }
}

/// A pattern of Java. (What needs to go back in the text, as `\\1` or `(?=a)`, there is not.)
fn pattern(text: &str, flags: &str, whole: bool) -> EsResult<regex::Regex> {
    let mut out = String::with_capacity(text.len() + 8);
    let mut within = 0usize;
    let mut c = text.chars();
    while let Some(x) = c.next() {
        match x {
            // (these know the letters of ASCII only)
            '\\' => {
                let set = match c.next() {
                    Some('d') => "0-9",
                    Some('w') => "0-9A-Za-z_",
                    Some('s') => r" \t\n\x0B\x0C\r",
                    Some('D') => "^0-9",
                    Some('W') => "^0-9A-Za-z_",
                    Some('S') => r"^ \t\n\x0B\x0C\r",
                    // (a slash is written so in a script)
                    Some('/') => {
                        out.push('/');
                        continue;
                    }
                    Some(o) => {
                        out.extend(['\\', o]);
                        continue;
                    }
                    None => return Err(compile_err("Error compiling regex: a lone [\\] at the end")),
                };
                out.push('[');
                out.push_str(set);
                out.push(']');
                continue;
            }
            '[' => within += 1,
            ']' => within = within.saturating_sub(1),
            _ => {}
        }
        out.push(x);
    }
    if whole {
        out = format!(r"\A(?:{out})\z");
    }
    let mut b = regex::RegexBuilder::new(&out);
    b.size_limit(1 << 20);
    for f in flags.chars() {
        match f {
            'i' | 'u' | 'U' => b.case_insensitive(flags.contains('i')),
            'm' => b.multi_line(true),
            's' => b.dot_matches_new_line(true),
            'x' => b.ignore_whitespace(true),
            f => return Err(compile_err(format!("Unknown flag [{f}] of a pattern"))),
        };
    }
    b.build().map_err(|e| {
        let why = e.to_string();
        compile_err(format!(
            "Error compiling regex: {}",
            why.lines().last().unwrap_or_default()
        ))
    })
}

/// `Character.isDigit`: the decimal digits of all scripts.
fn is_digit(c: char) -> bool {
    use unicode_general_category::{get_general_category, GeneralCategory};
    c.is_ascii_digit() || (!c.is_ascii() && get_general_category(c) == GeneralCategory::DecimalNumber)
}

/// A compiled script.
#[derive(Debug)]
pub struct Program {
    body: Vec<Stmt>,
    /// what a [`Name`] stands for
    names: Vec<Box<str>>,
    own: Vec<Name>,
}

pub fn compile(src: &str) -> EsResult<Program> {
    if src.len() > crate::query::limits::MAX_SCRIPT_SIZE {
        return Err(EsError::illegal(format!(
            "exceeded max allowed inline script size in bytes [{}] with size [{}]",
            crate::query::limits::MAX_SCRIPT_SIZE,
            src.len()
        )));
    }
    let mut p = Parser {
        t: lex(src)?,
        i: 0,
        depth: 0,
        chained: 0,
        names: NAMES.map(Box::from).into(),
        own: Vec::new(),
    };
    let mut body = Vec::new();
    while p.peek().is_some() {
        body.push(p.statement()?);
    }
    if body.is_empty() {
        return Err(compile_err(
            "invalid function definition: found no statements for function [execute] with [0] parameters",
        ));
    }
    Ok(Program {
        body,
        names: p.names,
        own: p.own,
    })
}

// ---------------------------------------------------------------------------------------------------------
// evaluation

enum Flow {
    Next,
    Break,
    Continue,
    Return(V),
}

struct Run<'p> {
    names: &'p [Box<str>],
    /// the variables, those of inner blocks last
    vars: Vec<(Name, V)>,
    steps: u64,
    /// `doc`, which has a field of the mapping or refuses it
    doc: Option<V>,
    /// see [`Program::run_on`]
    asked: Option<std::sync::Arc<[String]>>,
}

/// What a script reads through `doc`, see [`Program::doc_reads`].
#[derive(Debug, Default, PartialEq)]
pub struct DocReads {
    /// the fields named in place: `doc['f']`, `doc.f`, `doc.get('f')`, `doc.containsKey('f')`
    pub fields: Vec<String>,
    /// there are others, whose names are made while the script runs
    pub others: bool,
    /// every text of the script
    pub texts: Vec<String>,
}

impl DocReads {
    fn stmt(&mut self, s: &Stmt) {
        match s {
            Stmt::Expr(e) => self.expr(e),
            Stmt::Decl(l) => l.iter().filter_map(|(_, e)| e.as_ref()).for_each(|e| self.expr(e)),
            Stmt::If(c, a, b) => {
                self.expr(c);
                self.stmt(a);
                b.iter().for_each(|b| self.stmt(b));
            }
            Stmt::While(c, b) | Stmt::Until(b, c) | Stmt::ForIn(_, c, b) => {
                self.expr(c);
                self.stmt(b);
            }
            Stmt::For(a, c, n, b) => {
                a.iter().for_each(|a| self.stmt(a));
                c.iter().chain(n).for_each(|e| self.expr(e));
                self.stmt(b);
            }
            Stmt::Block(l) => l.iter().for_each(|s| self.stmt(s)),
            Stmt::Return(e) => e.iter().for_each(|e| self.expr(e)),
            Stmt::Break | Stmt::Continue => {}
        }
    }

    fn expr(&mut self, e: &Expr) {
        let doc = |e: &Expr| matches!(e, Expr::Var(DOC));
        match e {
            Expr::Lit(Lit::Str(s)) => self.texts.push(s.to_string()),
            Expr::Lit(_) | Expr::Const(..) => {}
            Expr::Var(_) => self.others |= doc(e),
            Expr::Field(of, name, _) if doc(of) => self.fields.push(name.to_string()),
            Expr::Index(of, name) if doc(of) => match &**name {
                Expr::Lit(Lit::Str(s)) => self.fields.push(s.to_string()),
                name => {
                    self.others = true;
                    self.expr(name);
                }
            },
            Expr::Call(of, _, args, _) if doc(of) => match &args[..] {
                [Expr::Lit(Lit::Str(s))] => self.fields.push(s.to_string()),
                args => {
                    self.others = true;
                    args.iter().for_each(|a| self.expr(a));
                }
            },
            Expr::Lambda(_, b) => self.stmt(b),
            // (`InternalQlScriptUtils.docValue(doc, 'f')`)
            Expr::Sql(f, args) if f == "docValue" && args.first().is_some_and(doc) => match &args[1..] {
                [Expr::Lit(Lit::Str(s))] => self.fields.push(s.to_string()),
                args => {
                    self.others = true;
                    args.iter().for_each(|a| self.expr(a));
                }
            },
            Expr::Field(a, ..)
            | Expr::Neg(a)
            | Expr::Not(a)
            | Expr::Flip(a)
            | Expr::Step(a, ..)
            | Expr::Cast(_, a)
            | Expr::Matches(a, _)
            | Expr::InstanceOf(a, _) => self.expr(a),
            Expr::Index(a, b) | Expr::Bin(_, a, b) | Expr::And(a, b) | Expr::Or(a, b) | Expr::Elvis(a, b) => {
                self.expr(a);
                self.expr(b);
            }
            Expr::Assign(a, _, b) => {
                self.expr(a);
                self.expr(b);
            }
            Expr::Tern(a, b, c) => [a, b, c].into_iter().for_each(|e| self.expr(e)),
            Expr::Call(of, _, args, _) => {
                self.expr(of);
                args.iter().for_each(|a| self.expr(a));
            }
            Expr::Static(c, _, args) if c == "$" => {
                match &args[1] {
                    Expr::Lit(Lit::Str(s)) => self.fields.push(s.to_string()),
                    name => {
                        self.others = true;
                        self.expr(name);
                    }
                }
                args[2..].iter().for_each(|a| self.expr(a));
            }
            Expr::Static(_, _, l) | Expr::Sql(_, l) | Expr::New(_, l) | Expr::ListLit(l) => {
                l.iter().for_each(|e| self.expr(e))
            }
            Expr::MapLit(l) => l.iter().for_each(|(k, v)| {
                self.expr(k);
                self.expr(v);
            }),
        }
    }
}

fn truthy(v: &V) -> EsResult<bool> {
    match v {
        V::Bool(b) => Ok(*b),
        other => Err(err(format!("cannot cast [{}] to boolean", other.type_name()))),
    }
}

fn as_f64(v: &V) -> Option<f64> {
    match v {
        V::Int(i) => Some(*i as f64),
        V::Big(u) => Some(*u as f64),
        V::Num(x) => Some(*x),
        _ => None,
    }
}

fn as_index(v: &V, len: usize) -> EsResult<usize> {
    let i = match v {
        V::Int(i) => *i,
        V::Num(x) if x.fract() == 0.0 => *x as i64,
        other => return Err(err(format!("an index must be an integer, got [{}]", other.type_name()))),
    };
    // negative indexes count from the end, as Painless lists allow
    let i = if i < 0 { i + len as i64 } else { i };
    if i < 0 || i as usize >= len {
        return Err(err(format!("Index {i} out of bounds for length {len}")));
    }
    Ok(i as usize)
}

fn equal(a: &V, b: &V) -> EsResult<bool> {
    // a bounded walk: self-referencing or huge structures compare unequal instead of recursing forever
    let mut budget = MAX_COLLECTION_LEN;
    let same = equal_in(a, b, 0, &mut budget);
    // (one statement may hold many comparisons)
    work_checked(0)?;
    Ok(same)
}

fn equal_in(a: &V, b: &V, depth: usize, budget: &mut usize) -> bool {
    if depth > MAX_VALUE_DEPTH || *budget == 0 {
        return false;
    }
    *budget -= 1;
    work(match (a, b) {
        (V::Str(x), V::Str(y)) if x.len() == y.len() => 1 + x.len() / PIECE,
        _ => 1,
    });
    match (a, b) {
        (V::Null, V::Null) => true,
        (V::Bool(x), V::Bool(y)) => x == y,
        (V::Int(x), V::Int(y)) => x == y,
        (V::Big(x), V::Big(y)) => x == y,
        (V::Int(_), V::Big(_)) | (V::Big(_), V::Int(_)) => false,
        (V::Str(x), V::Str(y)) => x == y,
        (V::List(x), V::List(y)) if Rc::ptr_eq(x, y) => true,
        (V::Map(x), V::Map(y)) if Rc::ptr_eq(x, y) => true,
        (V::Set(x), V::Set(y)) if Rc::ptr_eq(x, y) => true,
        (V::Time(x), V::Time(y)) => x == y,
        (V::Entry(x), V::Entry(y)) => {
            equal_in(&x.0, &y.0, depth + 1, budget) && equal_in(&x.1, &y.1, depth + 1, budget)
        }
        (V::Set(x), V::Set(y)) => {
            let (x, y) = (x.borrow(), y.borrow());
            work(x.len());
            x.len() == y.len() && x.all().all(|(k, _)| y.at(k).is_some())
        }
        (V::Vals(x), V::Vals(y)) => equal_in(&V::list(x.list()), &V::list(y.list()), depth + 1, budget),
        (V::List(x), V::List(y)) => {
            let (x, y) = (x.borrow(), y.borrow());
            x.len() == y.len() && x.iter().zip(y.iter()).all(|(p, q)| equal_in(p, q, depth + 1, budget))
        }
        (V::Map(x), V::Map(y)) => {
            let (x, y) = (x.borrow(), y.borrow());
            x.len() == y.len()
                && x.all()
                    // (a name is read to find it, and compared with the one found)
                    .inspect(|(k, _)| work(k.text_len() / PIECE))
                    .all(|(k, v)| y.at(k).is_some_and(|w| equal_in(v, w, depth + 1, budget)))
        }
        _ => match (as_f64(a), as_f64(b)) {
            (Some(x), Some(y)) => x == y,
            _ => false,
        },
    }
}

/// Refuses a string longer than [`MAX_STRING_LEN`] bytes.
fn check_len(len: usize) -> EsResult<()> {
    if len > MAX_STRING_LEN {
        return Err(err(format!(
            "string is larger than the limit of [{MAX_STRING_LEN}] bytes"
        )));
    }
    Ok(())
}

fn compare(a: &V, b: &V) -> EsResult<std::cmp::Ordering> {
    match (a, b) {
        (V::Str(x), V::Str(y)) => {
            work_checked(x.len().min(y.len()) / PIECE)?;
            Ok(x.cmp(y))
        }
        (V::Time(x), V::Time(y)) => Ok(x.order(y)),
        (V::Int(x), V::Int(y)) => Ok(x.cmp(y)),
        (V::Big(x), V::Big(y)) => Ok(x.cmp(y)),
        (V::Int(_), V::Big(_)) => Ok(std::cmp::Ordering::Less),
        (V::Big(_), V::Int(_)) => Ok(std::cmp::Ordering::Greater),
        _ => match (as_f64(a), as_f64(b)) {
            (Some(x), Some(y)) => Ok(x.partial_cmp(&y).unwrap_or(std::cmp::Ordering::Equal)),
            _ => Err(err(format!(
                "cannot compare [{}] with [{}]",
                a.type_name(),
                b.type_name()
            ))),
        },
    }
}

fn arithmetic(op: &str, a: &V, b: &V) -> EsResult<V> {
    if op == "+" && (matches!(a, V::Str(_)) || matches!(b, V::Str(_))) {
        check_len(a.text_len() + b.text_len())?;
        let (x, y) = (a.text()?, b.text()?);
        check_len(x.len() + y.len())?;
        return Ok(V::str(x + &y));
    }
    let side = match (a, b) {
        (V::Null, _) => Some("left"),
        (_, V::Null) => Some("right"),
        _ => None,
    };
    if let Some(side) = side {
        return Err(err(format!(
            "Cannot invoke \"Object.getClass()\" because \"{side}\" is null"
        )));
    }
    match (a, b) {
        (V::Int(x), V::Int(y)) => Ok(match op {
            "+" => V::Int(x.wrapping_add(*y)),
            "-" => V::Int(x.wrapping_sub(*y)),
            "*" => V::Int(x.wrapping_mul(*y)),
            "/" | "%" if *y == 0 => return Err(err("/ by zero")),
            "/" => V::Int(x.wrapping_div(*y)),
            "%" => V::Int(x.wrapping_rem(*y)),
            "&" => V::Int(x & y),
            "|" => V::Int(x | y),
            "^" => V::Int(x ^ y),
            "<<" => V::Int(x.wrapping_shl(*y as u32)),
            ">>" => V::Int(x.wrapping_shr(*y as u32)),
            ">>>" => V::Int((*x as u64).wrapping_shr(*y as u32) as i64),
            _ => return Err(err(format!("unknown operator [{op}]"))),
        }),
        (V::Bool(x), V::Bool(y)) if matches!(op, "&" | "|" | "^") => Ok(V::Bool(match op {
            "&" => x & y,
            "|" => x | y,
            _ => x ^ y,
        })),
        _ => {
            let (Some(x), Some(y)) = (as_f64(a), as_f64(b)) else {
                return Err(err(format!(
                    "Cannot apply [{op}] operation to types [{}] and [{}].",
                    a.java_name(),
                    b.java_name()
                )));
            };
            Ok(V::Num(match op {
                "+" => x + y,
                "-" => x - y,
                "*" => x * y,
                "/" => x / y,
                "%" => x % y,
                _ => return Err(err(format!("unknown operator [{op}]"))),
            }))
        }
    }
}

/// Elements compared or copied and pieces of [`PIECE`] bytes that count as one step.
const WORK_PER_STEP: u64 = 64;
const PIECE: usize = 16;

thread_local! {
    /// Work of the script under way that its steps do not show.
    static WORK: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Statements of all scripts this thread ran.
    static DONE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many statements the scripts this thread ran so far had: what a request ran is the difference of two of them.
pub fn statements() -> u64 {
    DONE.with(|d| d.get())
}

/// What one run may do and make.
#[derive(Clone, Copy)]
pub struct Limits {
    steps: u64,
    /// bytes of strings, lists and maps (it may keep them all)
    made: usize,
    /// elements of a list, map or set
    len: usize,
    /// bytes of what a run leaves, as JSON
    left: usize,
}

const USUAL: Limits = Limits {
    steps: MAX_STEPS,
    made: MAX_MADE,
    len: MAX_COLLECTION_LEN,
    left: MAX_VALUE_BYTES,
};

/// Those of the scripts of a `scripted_metric`: Elasticsearch has none for them. What they keep is held by the memory of
/// the process ([`check_made`]), and how long they take by the request, which can be cancelled.
pub const WIDE: Limits = Limits {
    steps: 4_000_000_000,
    made: 4 << 30,
    len: 200_000_000,
    left: 4 << 30,
};

thread_local! {
    static LIMITS: Cell<Limits> = const { Cell::new(USUAL) };
}

fn limits() -> Limits {
    LIMITS.with(Cell::get)
}

/// Other limits for the scripts this thread runs while it is held.
pub struct Widened(Limits);

pub fn widened(to: Limits) -> Widened {
    Widened(LIMITS.with(|l| l.replace(to)))
}

impl Drop for Widened {
    fn drop(&mut self) {
        LIMITS.with(|l| l.set(self.0));
    }
}

const MAX_MADE: usize = 128 << 20;
/// The memory of the process is looked at each time a run made this much.
const LOOK: usize = 16 << 20;

thread_local! {
    /// Bytes the script under way made: all of them, and those since the memory was looked at last.
    static MADE: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

fn made(bytes: usize) {
    MADE.with(|m| {
        let (large, all) = m.get();
        m.set((large.saturating_add(bytes), all.saturating_add(bytes)));
    });
}

/// A copy the interpreter made for itself (the snapshot a loop goes over) is gone again.
fn dropped(n: usize) {
    let bytes = n.saturating_mul(std::mem::size_of::<V>()).saturating_add(64);
    MADE.with(|m| {
        let (large, all) = m.get();
        m.set((large.saturating_sub(bytes), all));
    });
}

/// Bytes counted beforehand are counted anew where they are kept.
fn dropped_bytes(bytes: usize) {
    MADE.with(|m| {
        let (large, all) = m.get();
        m.set((large.saturating_sub(bytes), all));
    });
}

/// An error once the script made too much, or the process is short of memory.
fn check_made() -> EsResult<()> {
    let (large, all) = MADE.with(|m| m.get());
    let most = limits().made;
    if large > most {
        return Err(err(format!("the script makes more than [{most}] bytes of values")));
    }
    if all > LOOK {
        MADE.with(|m| m.set((large, 0)));
        crate::memgov::check_search("script")?;
    }
    Ok(())
}

/// `n` elements about to be copied: counted as made, however few they are.
fn copied(n: usize) -> EsResult<()> {
    work_checked(n)?;
    // (and what every list has: its counters, its place)
    made(n.saturating_mul(std::mem::size_of::<V>()).saturating_add(64));
    check_made()
}

/// [`copied`] for the entries of a map, their names included.
fn copied_map<T>(m: &Table<T>) -> EsResult<()> {
    copied(m.all().map(|(k, _)| 5 + k.text_len() / PIECE).sum())
}

/// An element more in a list, map or set of `len`: too many are refused. (What it takes is seen by the next look at the
/// memory, and is not counted for the run: the number is limited.)
fn grown(len: usize, what: &str) -> EsResult<()> {
    let most = limits().len;
    if len >= most {
        return Err(err(format!("{what} is larger than the limit of [{most}] elements")));
    }
    MADE.with(|m| {
        let (large, all) = m.get();
        m.set((large, all.saturating_add(48)));
    });
    Ok(())
}

fn work(n: usize) {
    crate::util::paced(n / WORK_PER_STEP as usize);
    WORK.with(|w| w.set(w.get().saturating_add(n as u64)));
}

/// [`work`], or an error once a script may do no more.
fn work_checked(n: usize) -> EsResult<()> {
    work(n);
    if WORK.with(|w| w.get()) / WORK_PER_STEP > limits().steps {
        return Err(err(
            "The maximum number of statements that can be executed in a loop has been reached.",
        ));
    }
    Ok(())
}

/// `items` in the order of `cmp`, which may fail and may contradict itself. Equal ones stay as they are.
fn sorted(mut items: Vec<V>, mut cmp: impl FnMut(&V, &V) -> EsResult<std::cmp::Ordering>) -> EsResult<Vec<V>> {
    let (n, mut width) = (items.len(), 1);
    while width < n {
        let mut out = Vec::with_capacity(n);
        let mut rest = items.into_iter();
        loop {
            let mut a = rest.by_ref().take(width).collect::<Vec<_>>().into_iter().peekable();
            let mut b = rest.by_ref().take(width).collect::<Vec<_>>().into_iter().peekable();
            if a.peek().is_none() {
                break;
            }
            while let (Some(x), Some(y)) = (a.peek(), b.peek()) {
                out.extend(if cmp(x, y)?.is_gt() { b.next() } else { a.next() });
            }
            out.extend(a);
            out.extend(b);
        }
        items = out;
        width *= 2;
    }
    Ok(items)
}

/// The first of `items` that equals `x`.
fn place<'v>(items: impl Iterator<Item = &'v V>, x: &V) -> EsResult<Option<usize>> {
    for (i, y) in items.enumerate() {
        if equal(y, x)? {
            return Ok(Some(i));
        }
        if i % 1024 == 1023 || matches!(y, V::List(_) | V::Map(_) | V::Str(_)) {
            work_checked(0)?;
        }
    }
    Ok(None)
}

/// What a call of a method is about to change, looked at beforehand.
struct Home {
    at: *const (),
    /// held by one variable and by the call only
    alone: bool,
}

impl Home {
    fn takes(&self, v: &V) -> EsResult<()> {
        v.not_in(self.at, self.alone)
    }
}

impl Run<'_> {
    fn tick(&mut self) -> EsResult<()> {
        self.steps += 1;
        crate::util::paced(4);
        // (one step can go over a large list or string: that counts too)
        let limits = limits();
        if self.steps + WORK.with(|w| w.get()) / WORK_PER_STEP > limits.steps {
            return Err(err(
                "The maximum number of statements that can be executed in a loop has been reached.",
            ));
        }
        if MADE.with(|m| m.get().1) > LOOK || MADE.with(|m| m.get().0) > limits.made {
            check_made()?;
        }
        Ok(())
    }

    /// `name` is not in the map `m`: an error where the map is `doc`, which has every field of the mapping. `asks`: the
    /// script only asks whether the field is there.
    fn no_field(&self, m: &Shared<Table<V>>, name: &str, asks: bool) -> EsResult<()> {
        if !matches!(&self.doc, Some(V::Map(d)) if Rc::ptr_eq(d, m)) {
            return Ok(());
        }
        if self.asked.as_ref().is_some_and(|l| !l.iter().any(|f| f == name)) {
            return Err(EsError::unsupported(format!(
                "reading the field [{name}] through [doc] by a name that is neither in the script nor in its parameters"
            )));
        }
        match asks {
            true => Ok(()),
            false => Err(unmapped(name)),
        }
    }

    /// The value of `k` in the map `m`.
    fn entry(&self, m: &Shared<Table<V>>, k: &Key) -> EsResult<V> {
        if let Some(v) = m.borrow().at(k) {
            return Ok(v.clone());
        }
        if self.doc.is_some() {
            self.no_field(m, &key_text(k), false)?;
        }
        Ok(V::Null)
    }

    fn lookup(&self, name: Name) -> Option<&V> {
        self.vars.iter().rev().find(|v| v.0 == name).map(|v| &v.1)
    }

    fn unknown(&self, name: Name) -> EsError {
        err(format!("variable [{}] is not defined", self.names[name as usize]))
    }

    fn set_var(&mut self, name: Name, v: V) -> EsResult<()> {
        match self.vars.iter_mut().rev().find(|v| v.0 == name) {
            Some(slot) => slot.1 = v,
            None => return Err(self.unknown(name)),
        }
        Ok(())
    }

    fn declare(&mut self, name: Name, v: V) {
        self.vars.push((name, v));
    }

    fn block(&mut self, body: &[Stmt]) -> EsResult<Flow> {
        let outer = self.vars.len();
        let mut flow = Flow::Next;
        for s in body {
            flow = self.stmt(s)?;
            if !matches!(flow, Flow::Next) {
                break;
            }
        }
        self.vars.truncate(outer);
        Ok(flow)
    }

    fn stmt(&mut self, s: &Stmt) -> EsResult<Flow> {
        stack()?;
        self.tick()?;
        Ok(match s {
            Stmt::Expr(e) => {
                self.eval(e)?;
                Flow::Next
            }
            Stmt::Decl(vars) => {
                for (name, init) in vars {
                    let v = match init {
                        Some(e) => self.eval(e)?,
                        None => V::Null,
                    };
                    self.declare(*name, v);
                }
                Flow::Next
            }
            Stmt::If(cond, then, otherwise) => {
                if truthy(&self.eval(cond)?)? {
                    self.stmt(then)?
                } else if let Some(o) = otherwise {
                    self.stmt(o)?
                } else {
                    Flow::Next
                }
            }
            Stmt::Block(body) => self.block(body)?,
            Stmt::While(cond, body) => {
                let outer = self.vars.len();
                while truthy(&self.eval(cond)?)? {
                    self.tick()?;
                    let flow = self.stmt(body)?;
                    self.vars.truncate(outer);
                    match flow {
                        Flow::Break => break,
                        Flow::Return(v) => return Ok(Flow::Return(v)),
                        Flow::Next | Flow::Continue => {}
                    }
                }
                Flow::Next
            }
            Stmt::Until(body, cond) => {
                let outer = self.vars.len();
                loop {
                    self.tick()?;
                    let flow = self.stmt(body)?;
                    self.vars.truncate(outer);
                    match flow {
                        Flow::Break => break,
                        Flow::Return(v) => return Ok(Flow::Return(v)),
                        Flow::Next | Flow::Continue => {}
                    }
                    if !truthy(&self.eval(cond)?)? {
                        break;
                    }
                }
                Flow::Next
            }
            Stmt::For(init, cond, step, body) => {
                let outer = self.vars.len();
                if let Some(i) = init {
                    self.stmt(i)?;
                }
                let inner = self.vars.len();
                let mut out = Flow::Next;
                loop {
                    self.tick()?;
                    if let Some(c) = cond {
                        if !truthy(&self.eval(c)?)? {
                            break;
                        }
                    }
                    let flow = self.stmt(body)?;
                    self.vars.truncate(inner);
                    match flow {
                        Flow::Break => break,
                        Flow::Return(v) => {
                            out = Flow::Return(v);
                            break;
                        }
                        Flow::Next | Flow::Continue => {}
                    }
                    if let Some(st) = step {
                        self.eval(st)?;
                    }
                }
                self.vars.truncate(outer);
                out
            }
            Stmt::ForIn(name, items, body) => {
                // a snapshot: the collection may change inside the loop
                let mut held = 0;
                let items: Vec<V> = match self.eval(items)? {
                    V::Map(m) => {
                        copied_map(&m.borrow())?;
                        m.borrow().keys().map(V::from_key).collect()
                    }
                    V::Null => return Err(err("cannot iterate over null")),
                    v => match v.items()? {
                        Some(l) => {
                            held = l.len();
                            l
                        }
                        None => return Err(err(format!("cannot iterate over [{}]", v.type_name()))),
                    },
                };
                let mut out = Flow::Next;
                for item in items {
                    self.tick()?;
                    let outer = self.vars.len();
                    self.declare(*name, item);
                    let flow = self.stmt(body)?;
                    self.vars.truncate(outer);
                    match flow {
                        Flow::Break => break,
                        Flow::Return(v) => {
                            out = Flow::Return(v);
                            break;
                        }
                        Flow::Next | Flow::Continue => {}
                    }
                }
                if held > 0 {
                    dropped(held);
                }
                out
            }
            Stmt::Return(e) => Flow::Return(match e {
                Some(e) => self.eval(e)?,
                None => V::Null,
            }),
            Stmt::Break => Flow::Break,
            Stmt::Continue => Flow::Continue,
        })
    }

    fn assign(&mut self, target: &Expr, v: V) -> EsResult<()> {
        let (obj, key) = match target {
            Expr::Var(name) => return self.set_var(*name, v),
            Expr::Field(obj, name, _) => (obj, V::Str(name.clone())),
            Expr::Index(obj, index) => (obj, self.eval(index)?),
            _ => return Err(err("cannot assign to this expression")),
        };
        let into = self.eval(obj)?;
        let home = into.as_home(matches!(**obj, Expr::Var(_)));
        match &into {
            V::Map(m) => {
                home.takes(&v)?;
                grown(m.borrow().len(), "map")?;
                m.borrow_mut().insert(key.key()?, v);
                Ok(())
            }
            V::List(l) if matches!(target, Expr::Index(..)) => {
                home.takes(&v)?;
                let i = as_index(&key, l.borrow().len())?;
                l.borrow_mut()[i] = v;
                Ok(())
            }
            other => Err(err(match target {
                Expr::Index(..) => format!("cannot index into [{}]", other.type_name()),
                _ => format!("cannot set field [{}] on [{}]", key.text()?, other.type_name()),
            })),
        }
    }

    /// Calls a lambda (or fails for anything else given where a function is expected).
    fn call_lambda<const N: usize>(&mut self, f: &Expr, args: [V; N]) -> EsResult<V> {
        let Expr::Lambda(names, body) = f else {
            return Err(err("a function (x -> expression) is expected here"));
        };
        if names.len() != N {
            return Err(err(format!("a function of [{N}] parameters is expected here")));
        }
        self.tick()?;
        let outer = self.vars.len();
        self.vars.extend(names.iter().copied().zip(args));
        let v = match &**body {
            Stmt::Expr(e) => self.eval(e),
            s => self.stmt(s).map(|f| match f {
                Flow::Return(v) => v,
                _ => V::Null,
            }),
        }?;
        self.vars.truncate(outer);
        Ok(v)
    }

    /// The field `name` of the row a script is at; an error where the mapping has no such one.
    fn doc_field(&self, d: &Rc<Doc>, name: &V) -> EsResult<V> {
        let V::Str(name) = name else {
            return Err(err(format!("cannot cast [{}] to [String]", name.type_name())));
        };
        match d.0.field(name)? {
            Some(f) if d.0.plain() => Ok(d.0.value(f, 0)),
            Some(f) => Ok(V::Vals(Vals(d.clone(), f, Read::Doc))),
            None => Err(unmapped(name)),
        }
    }

    fn field_of(&self, v: &V, name: &Rc<str>) -> EsResult<V> {
        let none = || err(format!("[{}] has no field [{name}]", v.type_name()));
        Ok(match v {
            V::Map(m) => self.entry(m, &Key::Str(name.clone()))?,
            V::Doc(d) => self.doc_field(d, &V::Str(name.clone()))?,
            V::Vals(d) => match &**name {
                "value" => d.first()?,
                "values" => v.clone(),
                "length" => V::Int(d.len() as i64),
                "empty" => V::Bool(d.len() == 0),
                "lat" | "lon" => match d.first()? {
                    V::Map(m) => self.entry(&m, &Key::Str(name.clone()))?,
                    _ => return Err(none()),
                },
                _ => return Err(err(format!("Illegal list shortcut value [{name}]."))),
            },
            V::List(l) => match &**name {
                "length" => V::Int(l.borrow().len() as i64),
                "empty" => V::Bool(l.borrow().is_empty()),
                // the doc values of a field (`doc['f'].value`)
                "value" => l.borrow().first().cloned().ok_or_else(no_value)?,
                _ => return Err(err(format!("Illegal list shortcut value [{name}]."))),
            },
            V::Set(s) if &**name == "empty" => V::Bool(s.borrow().is_empty()),
            V::Str(s) if &**name == "empty" => V::Bool(s.is_empty()),
            V::Entry(e) => match &**name {
                "key" => e.0.clone(),
                "value" => e.1.clone(),
                _ => return Err(none()),
            },
            V::Time(t) => t.property(name)?,
            // (a field of `lang: expression`)
            V::Num(_) if &**name == "value" => v.clone(),
            V::Null => return Err(err(format!("cannot access field [{name}] of a null value"))),
            _ => return Err(none()),
        })
    }

    fn eval(&mut self, e: &Expr) -> EsResult<V> {
        stack()?;
        work(1);
        Ok(match e {
            Expr::Lit(l) => match l {
                Lit::Null => V::Null,
                Lit::Bool(b) => V::Bool(*b),
                Lit::Int(i) => V::Int(*i),
                Lit::Num(x) => V::Num(*x),
                Lit::Str(s) => V::Str(s.clone()),
            },
            Expr::Var(name) => match self.lookup(*name) {
                Some(v) => v.clone(),
                None => return Err(self.unknown(*name)),
            },
            Expr::Field(obj, name, safe) => match self.eval(obj)? {
                V::Null if *safe => V::Null,
                v => self.field_of(&v, name)?,
            },
            Expr::Index(obj, index) => {
                let key = self.eval(index)?;
                match self.eval(obj)? {
                    V::Map(m) => self.entry(&m, &key.key()?)?,
                    V::Doc(d) => self.doc_field(&d, &key)?,
                    V::List(l) => {
                        let l = l.borrow();
                        l[as_index(&key, l.len())?].clone()
                    }
                    V::Vals(d) if d.len() == 0 => return Err(no_value()),
                    V::Vals(d) => d.at(as_index(&key, d.len())?),
                    V::Str(s) => {
                        work_checked(s.len() / PIECE)?;
                        let chars: Vec<char> = s.chars().collect();
                        V::str(chars[as_index(&key, chars.len())?].to_string())
                    }
                    other => return Err(err(format!("cannot index into [{}]", other.type_name()))),
                }
            }
            Expr::Call(obj, name, args, safe) => {
                let target = self.eval(obj)?;
                if matches!(target, V::Null) {
                    if *safe {
                        return Ok(V::Null);
                    }
                    return Err(err(format!("cannot call method [{name}] on a null value")));
                }
                self.method(&target, name, args, matches!(**obj, Expr::Var(_)))?
            }
            Expr::Const(class, name) => {
                Time::constant(class, name).ok_or_else(|| err(format!("[{class}.{name}] is not available")))?
            }
            Expr::Sql(name, args) => match (name.as_str(), args.as_slice()) {
                ("docValue", [doc, field]) => {
                    let field = self.eval(field)?;
                    match self.eval(doc)? {
                        V::Doc(d) => match d.0.field(&field.text()?)? {
                            Some(f) if d.0.len(f) > 0 => d.0.value(f, 0),
                            _ => V::Null,
                        },
                        V::Map(m) => match m.borrow().at(&field.key()?) {
                            Some(V::List(l)) => l.borrow().first().cloned().unwrap_or(V::Null),
                            _ => V::Null,
                        },
                        _ => return Err(err("[docValue] takes [doc] and the name of a field")),
                    }
                }
                (name, [a]) => sql::call(name, &[self.eval(a)?])?,
                (name, [a, b]) => sql::call(name, &[self.eval(a)?, self.eval(b)?])?,
                (name, args) => {
                    let vals: Vec<V> = args.iter().map(|a| self.eval(a)).collect::<EsResult<_>>()?;
                    sql::call(name, &vals)?
                }
            },
            Expr::Static(class, name, args) => {
                let vals: Vec<V> = args.iter().map(|a| self.eval(a)).collect::<EsResult<_>>()?;
                if class.is_empty() {
                    // `emit(value)` of a runtime field script: the values go to the list the caller passed
                    let Some(V::List(out)) = self.lookup(EMIT) else {
                        return Err(compile_err(format!(
                            "Unknown call [emit] with [{}] arguments.",
                            args.len()
                        )));
                    };
                    match vals.as_slice() {
                        [_] if out.borrow().len() >= MAX_EMITTED => {
                            return Err(err(format!(
                                "Runtime field is emitting [{}] values while the maximum number of values allowed is [{MAX_EMITTED}]",
                                MAX_EMITTED + 1
                            )))
                        }
                        [v] => {
                            v.not_in(Rc::as_ptr(out) as *const (), false)?;
                            out.borrow_mut().push(v.clone())
                        }
                        _ => return Err(err("[emit] takes one value")),
                    }
                    return Ok(V::Null);
                }
                static_call(class, name, &vals)?
            }
            Expr::New(ty, args) => match ty.as_str() {
                "HashSet" | "TreeSet" | "LinkedHashSet" => {
                    let given = args.first().map(|a| self.eval(a)).transpose()?;
                    let given = match given {
                        // (`new HashSet(16)`)
                        Some(V::Int(n)) if n >= 0 => {
                            let mut t = made_as(ty, 0);
                            t.expect(n.min(1 << 30) as usize * 3 / 4);
                            return Ok(V::set(t));
                        }
                        Some(v) => v,
                        None => return Ok(V::set(made_as(ty, 0))),
                    };
                    if let V::Set(s) = &given {
                        let s = s.borrow();
                        copied_map(&s)?;
                        let mut t = made_as(ty, s.len());
                        s.pour(&mut t);
                        return Ok(V::set(t));
                    }
                    let l = given
                        .items()?
                        .ok_or_else(|| err(format!("cannot make a [{ty}] of [{}]", given.type_name())))?;
                    let mut t = made_as(ty, l.len());
                    for v in &l {
                        t.insert(v.key()?, ());
                    }
                    V::set(t)
                }
                "ArrayList" | "LinkedList" => V::list(match args.first() {
                    Some(a) => self.eval(a)?.items()?.unwrap_or_default(),
                    None => vec![],
                }),
                "HashMap" | "LinkedHashMap" | "TreeMap" => match args.first() {
                    Some(a) => match self.eval(a)? {
                        V::Map(m) => {
                            let m = m.borrow();
                            copied_map(&m)?;
                            let mut t = made_as(ty, m.len());
                            m.pour(&mut t);
                            V::map(t)
                        }
                        _ => V::map(made_as(ty, 0)),
                    },
                    None => V::map(made_as(ty, 0)),
                },
                "StringBuilder" | "String" => match args.first() {
                    Some(a) => V::str(self.eval(a)?.text()?),
                    None => V::str(""),
                },
                "Random" => V::Rng(Rc::new(match args.first() {
                    Some(a) => match self.eval(a)? {
                        V::Int(seed) => JavaRandom::new(seed),
                        other => return Err(err(format!("cannot seed a Random with [{}]", other.type_name()))),
                    },
                    None => JavaRandom::unseeded(),
                })),
                "Date" => V::time(match args.first() {
                    Some(a) => match self.eval(a)? {
                        V::Int(ms) => Time::instant(ms),
                        other => return Err(err(format!("cannot make a Date of a [{}]", other.type_name()))),
                    },
                    None => Time::instant(crate::util::now_ms() as i64),
                }),
                other => return Err(err(format!("cannot create an object of type [{other}]"))),
            },
            Expr::ListLit(items) => {
                copied(items.len())?;
                V::list(items.iter().map(|i| self.eval(i)).collect::<EsResult<_>>()?)
            }
            Expr::MapLit(entries) => {
                copied(entries.len() * 5)?;
                let mut m = Table::hashed();
                for (k, v) in entries {
                    let key = self.eval(k)?.key()?;
                    m.insert(key, self.eval(v)?);
                }
                V::map(m)
            }
            Expr::Lambda(..) => return Err(err("a function cannot be used as a value here")),
            Expr::Neg(x) => match self.eval(x)? {
                V::Int(i) => V::Int(i.wrapping_neg()),
                V::Big(u) => V::Num(-(u as f64)),
                V::Num(f) => V::Num(-f),
                other => return Err(err(format!("cannot negate [{}]", other.type_name()))),
            },
            Expr::Flip(x) => match self.eval(x)? {
                V::Int(i) => V::Int(!i),
                other => return Err(err(format!("cannot apply [~] to [{}]", other.type_name()))),
            },
            Expr::Not(x) => V::Bool(!truthy(&self.eval(x)?)?),
            Expr::And(a, b) => V::Bool(truthy(&self.eval(a)?)? && truthy(&self.eval(b)?)?),
            Expr::Or(a, b) => V::Bool(truthy(&self.eval(a)?)? || truthy(&self.eval(b)?)?),
            Expr::Tern(c, a, b) => {
                if truthy(&self.eval(c)?)? {
                    self.eval(a)?
                } else {
                    self.eval(b)?
                }
            }
            Expr::Elvis(a, b) => match self.eval(a)? {
                V::Null => self.eval(b)?,
                v => v,
            },
            Expr::Bin(op, a, b) => {
                let (x, y) = (self.eval(a)?, self.eval(b)?);
                match *op {
                    "==" => V::Bool(equal(&x, &y)?),
                    "!=" => V::Bool(!equal(&x, &y)?),
                    "<" => V::Bool(compare(&x, &y)?.is_lt()),
                    "<=" => V::Bool(compare(&x, &y)?.is_le()),
                    ">" => V::Bool(compare(&x, &y)?.is_gt()),
                    ">=" => V::Bool(compare(&x, &y)?.is_ge()),
                    op => arithmetic(op, &x, &y)?,
                }
            }
            Expr::Assign(target, op, value) => {
                let v = match op {
                    None => self.eval(value)?,
                    Some(op) => {
                        let current = self.eval(target)?;
                        let rhs = self.eval(value)?;
                        match (&current, arithmetic(op, &current, &rhs)?) {
                            // (`x += 2.5` leaves a whole number one)
                            (V::Int(_), V::Num(x)) => V::Int(x as i64),
                            (_, v) => v,
                        }
                    }
                };
                self.assign(target, v.clone())?;
                v
            }
            Expr::Step(target, delta, postfix) => {
                let before = self.eval(target)?;
                let after = arithmetic("+", &before, &V::Int(*delta))?;
                self.assign(target, after.clone())?;
                if *postfix {
                    before
                } else {
                    after
                }
            }
            Expr::Cast(ty, x) => {
                let v = self.eval(x)?;
                match (ty.as_str(), &v) {
                    ("char" | "Character", V::Int(i)) => {
                        V::str(char::from_u32((*i as u16) as u32).unwrap_or('\u{fffd}').to_string())
                    }
                    ("int" | "long" | "short" | "byte", V::Str(s)) if s.encode_utf16().nth(1).is_none() => {
                        V::Int(s.encode_utf16().next().unwrap_or(0) as i64)
                    }
                    ("int" | "long" | "short" | "byte" | "Integer" | "Long", V::Num(f)) => V::Int(f.trunc() as i64),
                    ("double" | "float" | "Double", V::Int(i)) => V::Num(*i as f64),
                    ("double" | "float" | "Double", V::Big(u)) => V::Num(*u as f64),
                    // (the low 64 bits, as `BigInteger.longValue`)
                    ("int" | "long" | "short" | "byte" | "Integer" | "Long", V::Big(u)) => V::Int(*u as i64),
                    ("String", other) if !matches!(other, V::Str(_) | V::Null) => V::str(other.text()?),
                    _ => v,
                }
            }
            Expr::Matches(x, re) => match self.eval(x)? {
                V::Str(s) => {
                    copied(s.len())?;
                    V::Bool(re.is_match(&s))
                }
                V::Null => return Err(err("cannot match a null value against a pattern")),
                other => return Err(err(format!("cannot match a [{}] against a pattern", other.type_name()))),
            },
            Expr::InstanceOf(x, ty) => {
                let v = self.eval(x)?;
                V::Bool(matches!(
                    (ty.as_str(), &v),
                    ("String", V::Str(_))
                        | ("Boolean", V::Bool(_))
                        | ("List" | "ArrayList" | "Collection" | "Iterable", V::List(_))
                        | ("Map" | "HashMap", V::Map(_))
                        | ("Set" | "HashSet" | "Collection" | "Iterable", V::Set(_))
                        | ("ZonedDateTime", V::Time(_))
                        | ("Integer" | "Long", V::Int(_))
                        | ("Double" | "Float", V::Num(_))
                        | ("BigInteger", V::Big(_))
                        | ("Number", V::Int(_) | V::Big(_) | V::Num(_))
                ))
            }
        })
    }

    /// The methods that take a function; `None`: `name` is none of them.
    fn with_function(&mut self, target: &V, name: &str, args: &[Expr]) -> EsResult<Option<V>> {
        let f = match args.last() {
            Some(f @ Expr::Lambda(..)) => f,
            // (`sort(null)`, `sort(Comparator.reverseOrder())`)
            Some(f @ Expr::Static(c, ..)) if name == "sort" && c == "Comparator" => f,
            Some(f) if matches!(name, "removeIf" | "forEach" | "anyMatch" | "allMatch") => f,
            _ => return Ok(None),
        };
        if let V::Map(m) = target {
            return self.on_map(m, name, &args[..args.len() - 1], f);
        }
        let Some(items) = target.items()? else { return Ok(None) };
        let held = items.len();
        let mut kept = Vec::new();
        let out = match (name, target) {
            ("sort", V::List(l)) => {
                let back = match f {
                    Expr::Static(_, order, _) if order == "reverseOrder" => Some(true),
                    Expr::Static(_, order, _) if order == "naturalOrder" => Some(false),
                    Expr::Lambda(..) => None,
                    _ => return Err(err("[sort] takes a function of two values")),
                };
                let items = sorted(items, |x, y| match back {
                    Some(true) => compare(y, x),
                    Some(false) => compare(x, y),
                    None => match self.call_lambda(f, [x.clone(), y.clone()])? {
                        V::Int(n) => Ok(n.cmp(&0)),
                        V::Num(x) => Ok((x as i64).cmp(&0)),
                        v => Err(err(format!("cannot cast [{}] to [int]", v.type_name()))),
                    },
                })?;
                *l.borrow_mut() = items;
                V::Null
            }
            ("removeIf", V::List(_) | V::Set(_)) => {
                for item in items {
                    if !truthy(&self.call_lambda(f, [item.clone()])?)? {
                        kept.push(item);
                    }
                }
                let removed = kept.len() != held;
                match target {
                    V::List(l) => *l.borrow_mut() = std::mem::take(&mut kept),
                    V::Set(s) => {
                        let keys: Table<()> = kept.iter().map(|v| Ok((v.key()?, ()))).collect::<EsResult<_>>()?;
                        s.borrow_mut().retain(|k, _| keys.at(k).is_some());
                    }
                    _ => {}
                }
                V::Bool(removed)
            }
            ("forEach" | "each", _) => {
                for item in items {
                    self.call_lambda(f, [item])?;
                }
                if name == "each" {
                    target.clone()
                } else {
                    V::Null
                }
            }
            ("anyMatch" | "allMatch" | "any" | "every", _) => {
                let any = matches!(name, "anyMatch" | "any");
                let mut found = false;
                for item in items {
                    if truthy(&self.call_lambda(f, [item])?)? == any {
                        found = true;
                        break;
                    }
                }
                V::Bool(found == any)
            }
            ("find" | "findAll" | "count", _) => {
                for item in items {
                    if truthy(&self.call_lambda(f, [item.clone()])?)? {
                        kept.push(item);
                        if name == "find" {
                            break;
                        }
                    }
                }
                match name {
                    "find" => kept.pop().unwrap_or(V::Null),
                    "count" => V::Int(kept.len() as i64),
                    _ => {
                        copied(kept.len())?;
                        V::list(std::mem::take(&mut kept))
                    }
                }
            }
            ("collect", _) => {
                for item in items {
                    kept.push(self.call_lambda(f, [item])?);
                }
                copied(kept.len())?;
                V::list(std::mem::take(&mut kept))
            }
            _ => return Ok(None),
        };
        dropped(held);
        Ok(Some(out))
    }

    /// The methods of a map that take a function `f`, after `args`.
    fn on_map(&mut self, m: &Shared<Table<V>>, name: &str, args: &[Expr], f: &Expr) -> EsResult<Option<V>> {
        if name == "forEach" {
            copied_map(&m.borrow())?;
            let all: Vec<(V, V)> = m.borrow().iter().map(|(k, v)| (V::from_key(k), v.clone())).collect();
            for (k, v) in all {
                self.call_lambda(f, [k, v])?;
            }
            return Ok(Some(V::Null));
        }
        if !matches!(name, "computeIfAbsent" | "computeIfPresent" | "compute" | "merge") {
            return Ok(None);
        }
        if args.len() != 1 + usize::from(name == "merge") {
            return Err(err(format!("method [{name}] is given a wrong number of arguments")));
        }
        let k = self.eval(&args[0])?;
        let key = k.key()?;
        let old = m.borrow().at(&key).cloned().unwrap_or(V::Null);
        let there = !matches!(old, V::Null);
        let new = match name {
            "computeIfAbsent" if there => return Ok(Some(old)),
            "computeIfAbsent" => self.call_lambda(f, [k])?,
            "computeIfPresent" if !there => return Ok(Some(V::Null)),
            "computeIfPresent" | "compute" => self.call_lambda(f, [k, old])?,
            _ => {
                let v = self.eval(&args[1])?;
                match there {
                    true => self.call_lambda(f, [old, v])?,
                    false => v,
                }
            }
        };
        if matches!(new, V::Null) {
            m.borrow_mut().remove(&key);
            return Ok(Some(V::Null));
        }
        new.not_in(Rc::as_ptr(m) as *const (), false)?;
        grown(m.borrow().len(), "map")?;
        m.borrow_mut().insert(key, new.clone());
        Ok(Some(new))
    }

    fn method(&mut self, target: &V, name: &str, args: &[Expr], var: bool) -> EsResult<V> {
        // methods that take a function are evaluated here; the rest take plain values
        if let Some(v) = self.with_function(target, name, args)? {
            return Ok(v);
        }
        // (most calls have one argument at most: no list is made for it)
        let one;
        let many: Vec<V>;
        let a: &[V] = match args {
            [] => &[],
            [x] => {
                one = [self.eval(x)?];
                &one
            }
            l => {
                many = l.iter().map(|x| self.eval(x)).collect::<EsResult<_>>()?;
                &many
            }
        };
        self.on_values(target, name, a, var)
    }

    /// A method on values.
    fn on_values(&mut self, target: &V, name: &str, a: &[V], var: bool) -> EsResult<V> {
        // (most methods go over the whole of what they are called on, or copy it)
        let light = matches!(
            name,
            "add" | "get" | "set" | "put" | "getOrDefault" | "containsKey" | "isEmpty" | "getValue" | "equals"
        );
        let size = |v: &V| match v {
            V::List(l) => l.borrow().len(),
            V::Map(m) => m.borrow().len(),
            V::Set(m) => m.borrow().len(),
            V::Str(s) => s.len() / PIECE,
            _ => 0,
        };
        match target {
            V::Doc(_) | V::Vals(_) | V::Time(_) | V::Entry(_) => {}
            V::Set(_) if matches!(name, "contains" | "addAll") => {}
            V::List(_) | V::Map(_) | V::Set(_) if light || matches!(name, "size" | "length") => {}
            V::List(l) if name == "sort" => {
                let n = l.borrow().len();
                let bytes: usize = l.borrow().iter().map(size).sum();
                work_checked((n + bytes).saturating_mul(n.max(2).ilog2() as usize))?;
            }
            // (counted as they compare)
            V::List(_) if matches!(name, "contains" | "indexOf") => {}
            _ => work_checked(size(target) + a.iter().map(size).sum::<usize>())?,
        }
        // (what goes into a list or map)
        let home = target.as_home(var);
        if matches!(target, V::List(_) | V::Map(_))
            && matches!(name, "add" | "addAll" | "set" | "put" | "putAll" | "putIfAbsent")
        {
            a.iter().try_for_each(|v| match v {
                // (not the list or map itself, but what is in it)
                V::List(l) if name == "addAll" => l.borrow().iter().try_for_each(|x| home.takes(x)),
                V::Map(m) if name == "putAll" => m.borrow().all().try_for_each(|(_, x)| home.takes(x)),
                v => home.takes(v),
            })?;
        }
        let arg = |i: usize| -> EsResult<&V> {
            a.get(i)
                .ok_or_else(|| err(format!("method [{name}] needs {} argument(s)", i + 1)))
        };
        let unknown = || {
            err(format!(
                "dynamic method [{}, {name}/{}] not found",
                target.java_name(),
                a.len()
            ))
        };
        Ok(match target {
            V::List(l) => match name {
                "add" if a.len() == 2 => {
                    let len = l.borrow().len();
                    let i = match arg(0)? {
                        V::Int(i) if *i as usize == len => len,
                        other => as_index(other, len)?,
                    };
                    grown(l.borrow().len(), "list")?;
                    work_checked((len - i) / PIECE)?;
                    l.borrow_mut().insert(i, a[1].clone());
                    V::Null
                }
                "add" => {
                    grown(l.borrow().len(), "list")?;
                    l.borrow_mut().push(arg(0)?.clone());
                    V::Bool(true)
                }
                "addAll" => match arg(0)?.items()? {
                    Some(items) => {
                        if !items.is_empty() {
                            grown(l.borrow().len() + items.len() - 1, "list")?;
                        }
                        let any = !items.is_empty();
                        l.borrow_mut().extend(items);
                        V::Bool(any)
                    }
                    None => return Err(err("[addAll] takes a list")),
                },
                "containsAll" => {
                    let there = target.items()?.unwrap_or_default();
                    let mut all = true;
                    for x in arg(0)?.items()?.unwrap_or_default() {
                        all = all && place(there.iter(), &x)?.is_some();
                    }
                    V::Bool(all)
                }
                "removeAll" | "retainAll" => {
                    let of = arg(0)?.items()?.unwrap_or_default();
                    let mut keep = Vec::new();
                    for x in target.items()?.unwrap_or_default() {
                        if place(of.iter(), &x)?.is_some() == (name == "retainAll") {
                            keep.push(x);
                        }
                    }
                    let changed = keep.len() != l.borrow().len();
                    *l.borrow_mut() = keep;
                    V::Bool(changed)
                }
                "subList" => {
                    let l = l.borrow();
                    let (V::Int(from), V::Int(to)) = (arg(0)?, arg(1)?) else {
                        return Err(err("[subList] takes two whole numbers"));
                    };
                    if *from < 0 {
                        return Err(err(format!("fromIndex = {from}")));
                    }
                    if *to > l.len() as i64 {
                        return Err(err(format!("toIndex = {to}")));
                    }
                    if from > to {
                        return Err(err(format!("fromIndex({from}) > toIndex({to})")));
                    }
                    let part = &l[*from as usize..*to as usize];
                    copied(part.len())?;
                    V::list(part.to_vec())
                }
                "equals" => V::Bool(equal(target, arg(0)?)?),
                "remove" => match arg(0)? {
                    // remove(int) takes an index, as in Java
                    V::Int(_) => {
                        let i = as_index(arg(0)?, l.borrow().len())?;
                        l.borrow_mut().remove(i)
                    }
                    other => {
                        let pos = place(l.borrow().iter(), other)?;
                        match pos {
                            Some(i) => {
                                l.borrow_mut().remove(i);
                                V::Bool(true)
                            }
                            None => V::Bool(false),
                        }
                    }
                },
                "contains" => {
                    let x0 = arg(0)?;
                    V::Bool(place(l.borrow().iter(), x0)?.is_some())
                }
                "indexOf" => {
                    let x0 = arg(0)?;
                    V::Int(place(l.borrow().iter(), x0)?.map_or(-1, |i| i as i64))
                }
                "size" | "length" => V::Int(l.borrow().len() as i64),
                "isEmpty" => V::Bool(l.borrow().is_empty()),
                "getValue" => l.borrow().first().cloned().unwrap_or(V::Null),
                "get" => {
                    let l = l.borrow();
                    l[as_index(arg(0)?, l.len())?].clone()
                }
                "set" => {
                    let i = as_index(arg(0)?, l.borrow().len())?;
                    std::mem::replace(&mut l.borrow_mut()[i], arg(1)?.clone())
                }
                "clear" => {
                    l.borrow_mut().clear();
                    V::Null
                }
                "sort" => {
                    copied(l.borrow().len())?;
                    let items = sorted(l.borrow().clone(), compare)?;
                    dropped(items.len());
                    *l.borrow_mut() = items;
                    V::Null
                }
                "join" => {
                    let sep = a.first().map(V::text).transpose()?.unwrap_or_default();
                    joined(l.borrow().iter(), &sep)?
                }
                "toString" => V::str(target.text()?),
                _ => return Err(unknown()),
            },
            V::Rng(r) => r.call(name, a)?.ok_or_else(unknown)?,
            V::Map(m) => match name {
                "get" => self.entry(m, &arg(0)?.key()?)?,
                "getOrDefault" => m
                    .borrow()
                    .at(&arg(0)?.key()?)
                    .cloned()
                    .unwrap_or_else(|| a.get(1).cloned().unwrap_or(V::Null)),
                "put" => {
                    let (key, v) = (arg(0)?.key()?, arg(1)?.clone());
                    grown(m.borrow().len(), "map")?;
                    m.borrow_mut().insert(key, v).unwrap_or(V::Null)
                }
                "putIfAbsent" => {
                    let (key, v) = (arg(0)?.key()?, arg(1)?.clone());
                    let there = m.borrow().at(&key).cloned();
                    match there {
                        Some(v) if !matches!(v, V::Null) => v,
                        _ => {
                            grown(m.borrow().len(), "map")?;
                            m.borrow_mut().insert(key, v);
                            V::Null
                        }
                    }
                }
                "putAll" => match arg(0)? {
                    V::Map(other) if Rc::ptr_eq(m, other) => V::Null,
                    V::Map(other) => {
                        copied_map(&other.borrow())?;
                        grown(m.borrow().len() + other.borrow().len(), "map")?;
                        other.borrow().pour(&mut m.borrow_mut());
                        V::Null
                    }
                    _ => return Err(err("[putAll] takes a map")),
                },
                "remove" => {
                    let old = m.borrow_mut().remove(&arg(0)?.key()?);
                    old.unwrap_or(V::Null)
                }
                "containsKey" => {
                    let k = arg(0)?.key()?;
                    let there = m.borrow().at(&k).is_some();
                    if !there && self.doc.is_some() {
                        self.no_field(m, &key_text(&k), true)?;
                    }
                    V::Bool(there)
                }
                "containsValue" => {
                    let x0 = arg(0)?;
                    V::Bool(place(m.borrow().values(), x0)?.is_some())
                }
                "keySet" => {
                    copied_map(&m.borrow())?;
                    let m = m.borrow();
                    let mut t = Table::new(m.order());
                    for k in m.keys() {
                        t.insert(k.clone(), ());
                    }
                    V::set(t)
                }
                "values" => {
                    copied(m.borrow().len())?;
                    V::list(m.borrow().values().cloned().collect())
                }
                "entrySet" => V::list({
                    copied(m.borrow().len() * 4)?;
                    let entry = |(k, v): (&Key, &V)| V::Entry(Rc::new((V::from_key(k), v.clone())));
                    m.borrow().iter().map(entry).collect()
                }),
                "equals" => V::Bool(equal(target, arg(0)?)?),
                "size" => V::Int(m.borrow().len() as i64),
                "isEmpty" => V::Bool(m.borrow().is_empty()),
                "clear" => {
                    m.borrow_mut().clear();
                    V::Null
                }
                "toString" => V::str(target.text()?),
                _ => return Err(unknown()),
            },
            V::Set(s) => match name {
                "add" => {
                    let k = arg(0)?.key()?;
                    grown(s.borrow().len(), "set")?;
                    V::Bool(s.borrow_mut().insert(k, ()).is_none())
                }
                "addAll" => {
                    let before = s.borrow().len();
                    match arg(0)? {
                        V::Set(o) if Rc::ptr_eq(s, o) => {}
                        V::Set(o) => {
                            let o = o.borrow();
                            work_checked(o.len())?;
                            let all = o.in_place_for(&s.borrow());
                            for (k, _) in all {
                                grown(s.borrow().len(), "set")?;
                                s.borrow_mut().insert(k.clone(), ());
                            }
                        }
                        o => {
                            for v in o.items()?.ok_or_else(|| err("[addAll] takes a collection"))? {
                                grown(s.borrow().len(), "set")?;
                                s.borrow_mut().insert(v.key()?, ());
                            }
                        }
                    }
                    V::Bool(s.borrow().len() > before)
                }
                "remove" => V::Bool(s.borrow_mut().remove(&arg(0)?.key()?).is_some()),
                "contains" => V::Bool(s.borrow().at(&arg(0)?.key()?).is_some()),
                "containsAll" | "removeAll" | "retainAll" => {
                    let of = arg(0)?.items()?.unwrap_or_default();
                    let of: Table<()> = of.iter().map(|v| Ok((v.key()?, ()))).collect::<EsResult<_>>()?;
                    let before = s.borrow().len();
                    match name {
                        "containsAll" => return Ok(V::Bool(of.all().all(|(k, _)| s.borrow().at(k).is_some()))),
                        _ => {
                            let keep = name == "retainAll";
                            s.borrow_mut().retain(|k, _| of.at(k).is_some() == keep);
                        }
                    }
                    V::Bool(s.borrow().len() < before)
                }
                "size" => V::Int(s.borrow().len() as i64),
                "isEmpty" => V::Bool(s.borrow().is_empty()),
                "clear" => {
                    s.borrow_mut().clear();
                    V::Null
                }
                "join" => {
                    let sep = a.first().map(V::text).transpose()?.unwrap_or_default();
                    joined(target.items()?.unwrap_or_default().iter(), &sep)?
                }
                "equals" => V::Bool(equal(target, arg(0)?)?),
                "toString" => V::str(target.text()?),
                _ => return Err(unknown()),
            },
            V::Entry(e) => match name {
                "getKey" => e.0.clone(),
                "getValue" => e.1.clone(),
                "toString" => V::str(target.text()?),
                "equals" => V::Bool(equal(target, arg(0)?)?),
                _ => return Err(unknown()),
            },
            V::Time(t) => t.call(name, a)?.ok_or_else(unknown)?,
            V::Doc(d) => match name {
                "get" => self.doc_field(d, arg(0)?)?,
                "containsKey" => V::Bool(d.0.has(&arg(0)?.text()?)?),
                _ => return Err(unknown()),
            },
            V::Vals(d) => match name {
                "size" | "getLength" => V::Int(d.len() as i64),
                "isEmpty" => V::Bool(d.len() == 0),
                "getValue" => d.first()?,
                // (`field('f').get(0)`: what stands for a value where there is none)
                "get" if d.2 != Read::Doc => match a {
                    [instead] if d.len() == 0 => instead.clone(),
                    [_] => d.at(0),
                    _ => match as_index(arg(0)?, usize::MAX >> 1)? {
                        i if i < d.len() => d.at(i),
                        _ => arg(1)?.clone(),
                    },
                },
                "get" => match a.get(1) {
                    Some(or) if as_index(arg(0)?, d.len()).is_err() => or.clone(),
                    None if d.len() == 0 => return Err(no_value()),
                    _ => match arg(0)? {
                        V::Int(i) if *i < 0 || *i as usize >= d.len() => {
                            return Err(err(format!(
                                "A document doesn't have a value for a field at position [{i}]!"
                            )))
                        }
                        i => d.at(as_index(i, d.len())?),
                    },
                },
                "contains" | "indexOf" | "join" | "toString" | "containsAll" | "subList" | "equals" => {
                    return self.on_values(&V::list(d.list()), name, a, false);
                }
                _ => return Err(unknown()),
            },
            V::Str(s) => {
                let text = |i: usize| -> EsResult<String> { arg(i)?.text() };
                let chars = || s.chars().collect::<Vec<char>>();
                match name {
                    "chars" => {
                        copied(s.len())?;
                        V::list(s.encode_utf16().map(|c| V::Int(c as i64)).collect())
                    }
                    "length" => V::Int(s.chars().count() as i64),
                    "isEmpty" => V::Bool(s.is_empty()),
                    "toLowerCase" | "toUpperCase" => {
                        made(s.len());
                        check_made()?;
                        let new = if name == "toLowerCase" {
                            s.to_lowercase()
                        } else {
                            s.to_uppercase()
                        };
                        // (a character may become three; the text of a document may be longer than a script makes one)
                        if new.len() > s.len() {
                            check_len(new.len())?;
                        }
                        dropped_bytes(s.len());
                        V::str(new)
                    }
                    "trim" | "strip" => V::str(s.trim()),
                    "contains" => V::Bool(s.contains(text(0)?.as_str())),
                    "startsWith" => V::Bool(s.starts_with(text(0)?.as_str())),
                    "endsWith" => V::Bool(s.ends_with(text(0)?.as_str())),
                    "equals" => V::Bool(equal(target, arg(0)?)?),
                    "equalsIgnoreCase" => V::Bool(s.to_lowercase() == text(0)?.to_lowercase()),
                    // (how far the first characters that differ are apart, or else the lengths)
                    "compareTo" => {
                        let other = text(0)?;
                        let apart = s.encode_utf16().zip(other.encode_utf16()).find(|(x, y)| x != y);
                        V::Int(match apart {
                            Some((x, y)) => x as i64 - y as i64,
                            None => s.encode_utf16().count() as i64 - other.encode_utf16().count() as i64,
                        })
                    }
                    "indexOf" => {
                        let needle = text(0)?;
                        V::Int(s.find(needle.as_str()).map_or(-1, |b| s[..b].chars().count() as i64))
                    }
                    "lastIndexOf" => {
                        let needle = text(0)?;
                        V::Int(s.rfind(needle.as_str()).map_or(-1, |b| s[..b].chars().count() as i64))
                    }
                    "substring" => {
                        let c = chars();
                        let from = match arg(0)? {
                            V::Int(i) if *i >= 0 && *i as usize <= c.len() => *i as usize,
                            other => {
                                return Err(err(format!(
                                    "begin {} out of bounds for length {}",
                                    other.text()?,
                                    c.len()
                                )))
                            }
                        };
                        let to = match a.get(1) {
                            None => c.len(),
                            Some(V::Int(i)) if *i as usize >= from && *i as usize <= c.len() => *i as usize,
                            Some(other) => {
                                return Err(err(format!(
                                    "end {} out of bounds for length {}",
                                    other.text()?,
                                    c.len()
                                )))
                            }
                        };
                        V::str(c[from..to].iter().collect::<String>())
                    }
                    "charAt" => {
                        let c = chars();
                        if matches!(arg(0)?, V::Int(i) if *i < 0) {
                            return Err(err(format!(
                                "index {} out of bounds for length {}",
                                arg(0)?.text()?,
                                c.len()
                            )));
                        }
                        V::str(c[as_index(arg(0)?, c.len())?].to_string())
                    }
                    "replace" => {
                        let (needle, with) = (text(0)?, text(1)?);
                        // the result size is known before building it: an empty needle matches between every char
                        let hits = if needle.is_empty() {
                            s.chars().count() + 1
                        } else {
                            s.matches(needle.as_str()).count()
                        };
                        check_len((s.len() - hits * needle.len()).saturating_add(hits.saturating_mul(with.len())))?;
                        V::str(s.replace(needle.as_str(), with.as_str()))
                    }
                    "concat" => {
                        let t = text(0)?;
                        check_len(s.len() + t.len())?;
                        V::str(s.to_string() + &t)
                    }
                    "split" | "splitOnToken" => {
                        let sep = text(0)?;
                        let n = if sep.is_empty() {
                            s.chars().count() + 2
                        } else {
                            s.matches(sep.as_str()).count() + 1
                        };
                        if n > MAX_COLLECTION_LEN {
                            return Err(err(format!(
                                "list is larger than the limit of [{MAX_COLLECTION_LEN}] elements"
                            )));
                        }
                        // (each a string of its own)
                        copied(n * 3)?;
                        V::list(s.split(sep.as_str()).map(V::str).collect())
                    }
                    "toString" => target.clone(),
                    "hashCode" => V::Int(table::text_hash(s) as i64),
                    _ => return Err(unknown()),
                }
            }
            V::Int(_) | V::Big(_) | V::Num(_) | V::Bool(_) => match name {
                "toString" => V::str(target.text()?),
                "intValue" | "longValue" => match target {
                    V::Num(f) => V::Int(f.trunc() as i64),
                    V::Big(u) => V::Int(*u as i64),
                    other => other.clone(),
                },
                "doubleValue" | "floatValue" => V::Num(as_f64(target).unwrap_or(f64::NAN)),
                "equals" => V::Bool(equal(target, arg(0)?)?),
                "compareTo" => V::Int(compare(target, arg(0)?)? as i64),
                _ => return Err(unknown()),
            },
            V::Null => return Err(err(format!("cannot call method [{name}] on a null value"))),
        })
    }
}

/// The table of a class of maps or sets, for `n` elements it is made of.
fn made_as<T>(class: &str, n: usize) -> Table<T> {
    match class {
        "HashMap" if n > 0 => {
            let mut t = Table::hashed();
            t.expect(n);
            t
        }
        "HashSet" if n > 0 => Table::hashed_for(n),
        "HashMap" | "HashSet" => Table::hashed(),
        "TreeMap" | "TreeSet" => Table::new(table::Order::Sorted),
        _ => Table::default(),
    }
}

fn unmapped(name: &str) -> EsError {
    err(format!("No field found for [{name}] in mapping"))
}

/// Whether `InternalSqlScriptUtils` or `InternalQlScriptUtils` has a function of so many arguments.
pub fn is_sql(class: &str, name: &str, args: usize) -> bool {
    sql::takes(class, name).is_some_and(|n| n.contains(&args))
}

/// Such a function on the values of the scripts of single expressions.
pub fn sql_value(name: &str, a: &[crate::script::Val]) -> EsResult<crate::script::Val> {
    use crate::script::Val;
    let of = |v: &Val| match v {
        Val::Num(x) => V::Num(*x),
        Val::Int(x) => V::Int(*x),
        Val::Bool(b) => V::Bool(*b),
        Val::Str(s) => V::Str(Rc::from(s.as_str())),
        Val::Null => V::Null,
        Val::List(l) => V::list(l.iter().map(|x| V::Num(*x)).collect()),
    };
    let a: Vec<V> = a.iter().map(of).collect();
    Ok(match sql::call(name, &a)? {
        V::Null => Val::Null,
        V::Bool(b) => Val::Bool(b),
        v => match as_f64(&v) {
            Some(x) => Val::Num(x),
            None => Val::Str(v.text()?),
        },
    })
}

/// `field('f')`, `$('f', instead)`.
fn field_call(name: &str, a: &[V]) -> EsResult<V> {
    let (Some(V::Doc(d)), Some(V::Str(f))) = (a.first(), a.get(1)) else {
        return Err(err(format!(
            "[{name}] takes the name of a field, where there are documents"
        )));
    };
    let vals = match d.0.field(f)? {
        Some(at) => Vals(d.clone(), at, Read::Field),
        None => Vals(d.clone(), 0, Read::Unmapped),
    };
    Ok(match a.get(2) {
        None => V::Vals(vals),
        Some(instead) if vals.len() == 0 => instead.clone(),
        Some(_) => vals.at(0),
    })
}

fn static_call(class: &str, name: &str, a: &[V]) -> EsResult<V> {
    if class == "$" {
        return field_call(name, a);
    }
    if let Some(v) = Time::made(class, name, a)? {
        return Ok(v);
    }
    let num = |i: usize| -> EsResult<f64> {
        a.get(i)
            .and_then(as_f64)
            .ok_or_else(|| err(format!("{class}.{name} takes numbers")))
    };
    if let ("Math", Some(f)) = (class, crate::script::unary_math(name)) {
        return Ok(V::Num(f(num(0)?)));
    }
    Ok(match (class, name) {
        // (Painless allows the forms of doubles only)
        ("Math", "max") => V::Num(num(0)?.max(num(1)?)),
        ("Math", "min") => V::Num(num(0)?.min(num(1)?)),
        ("Math", "abs") => V::Num(num(0)?.abs()),
        ("Math", "round") => V::Int((num(0)? + 0.5).floor() as i64),
        ("Math", "floor") => V::Num(num(0)?.floor()),
        ("Math", "ceil") => V::Num(num(0)?.ceil()),
        ("Math", "sqrt") => V::Num(num(0)?.sqrt()),
        ("Math", "pow") => V::Num(num(0)?.powf(num(1)?)),
        ("Math", "log") => V::Num(num(0)?.ln()),
        ("Math", "log10") => V::Num(num(0)?.log10()),
        ("Math", "exp") => V::Num(num(0)?.exp()),
        ("Math", "PI") => V::Num(std::f64::consts::PI),
        ("Math", "E") => V::Num(std::f64::consts::E),
        ("Integer" | "Long", "parseInt" | "parseLong" | "valueOf") => match a.first() {
            Some(V::Str(s)) => V::Int(
                s.trim()
                    .parse()
                    .map_err(|_| err(format!("For input string: \"{s}\"")))?,
            ),
            Some(other) => V::Int(as_f64(other).ok_or_else(|| err("not a number"))?.trunc() as i64),
            None => return Err(err(format!("{class}.{name} takes one argument"))),
        },
        ("Integer", "MAX_VALUE") => V::Int(i32::MAX as i64),
        ("Integer", "MIN_VALUE") => V::Int(i32::MIN as i64),
        ("Long", "MAX_VALUE") => V::Int(i64::MAX),
        ("Long", "MIN_VALUE") => V::Int(i64::MIN),
        ("Double" | "Float", "parseDouble" | "parseFloat" | "valueOf") => match a.first() {
            Some(V::Str(s)) => V::Num(
                s.trim()
                    .parse()
                    .map_err(|_| err(format!("For input string: \"{s}\"")))?,
            ),
            Some(other) => V::Num(as_f64(other).ok_or_else(|| err("not a number"))?),
            None => return Err(err(format!("{class}.{name} takes one argument"))),
        },
        ("Boolean", "parseBoolean") => V::Bool(
            matches!(a.first(), Some(V::Bool(true)))
                || matches!(a.first(), Some(V::Str(s)) if s.eq_ignore_ascii_case("true")),
        ),
        ("String", "valueOf") => V::str(a.first().map(V::text).transpose()?.unwrap_or_default()),
        ("String", "join") => {
            let sep = a.first().map(V::text).transpose()?.unwrap_or_default();
            match a.get(1).map(V::items).transpose()?.flatten() {
                Some(l) => joined(l.iter(), &sep)?,
                _ => joined(a[1.min(a.len())..].iter(), &sep)?,
            }
        }
        ("Integer" | "Long" | "Double" | "Float" | "Boolean", "compare") => match (a, class) {
            ([V::Num(x), V::Num(y)], _) => V::Int(x.total_cmp(y) as i64),
            ([x @ V::Int(_), y @ V::Int(_)], _) => V::Int(compare(x, y)? as i64),
            ([V::Bool(x), V::Bool(y)], _) => V::Int(x.cmp(y) as i64),
            ([_, _], "Double" | "Float") => V::Int(num(0)?.total_cmp(&num(1)?) as i64),
            _ => return Err(err(format!("{class}.{name} takes two values of the type"))),
        },
        ("Integer" | "Long", "max" | "min" | "sum") => match a {
            [V::Int(x), V::Int(y)] => V::Int(match name {
                "max" => *x.max(y),
                "min" => *x.min(y),
                _ => x.wrapping_add(*y),
            }),
            _ => return Err(err(format!("{class}.{name} takes two whole numbers"))),
        },
        ("Double" | "Float", "max" | "min" | "sum") => V::Num(match name {
            "max" => num(0)?.max(num(1)?),
            "min" => num(0)?.min(num(1)?),
            _ => num(0)? + num(1)?,
        }),
        ("Double" | "Float", "isNaN") => V::Bool(num(0)?.is_nan()),
        ("Double" | "Float", "isInfinite") => V::Bool(num(0)?.is_infinite()),
        ("Double", "NaN") => V::Num(f64::NAN),
        ("Double", "POSITIVE_INFINITY") => V::Num(f64::INFINITY),
        ("Double", "NEGATIVE_INFINITY") => V::Num(f64::NEG_INFINITY),
        ("Double", "MAX_VALUE") => V::Num(f64::MAX),
        ("Double", "MIN_VALUE") => V::Num(5e-324),
        ("Double" | "Float", "toString") if !a.is_empty() => V::str(V::Num(num(0)?).text()?),
        ("Integer" | "Long" | "Double" | "Float" | "Boolean", "toString") => {
            V::str(a.first().map(V::text).transpose()?.unwrap_or_default())
        }
        ("Objects", "hash" | "hashCode") => return Err(EsError::unsupported(format!("[{class}.{name}] in a script"))),
        ("Objects", "requireNonNullElse") => match a {
            [V::Null, d] => d.clone(),
            [v, _] => v.clone(),
            _ => return Err(err(format!("{class}.{name} takes two values"))),
        },
        ("Collections", "emptySet") => V::set(Default::default()),
        ("System", "currentTimeMillis") => V::Int(crate::util::now_ms() as i64),
        ("System", "nanoTime") => {
            thread_local!(static SINCE: std::time::Instant = std::time::Instant::now());
            V::Int(SINCE.with(|s| s.elapsed().as_nanos() as i64))
        }
        ("Character", _) if a.len() == 1 => {
            let c = match &a[0] {
                V::Int(n) => u32::try_from(*n).ok().and_then(char::from_u32),
                V::Str(s) if s.chars().nth(1).is_none() => s.chars().next(),
                _ => return Err(err(format!("[Character.{name}] takes a character"))),
            };
            let c = c.unwrap_or('\u{fffd}');
            match name {
                "isDigit" => V::Bool(is_digit(c)),
                "isLetter" | "isAlphabetic" => V::Bool(c.is_alphabetic()),
                "isLetterOrDigit" => V::Bool(c.is_alphabetic() || is_digit(c)),
                "isUpperCase" => V::Bool(c.is_uppercase()),
                "isLowerCase" => V::Bool(c.is_lowercase()),
                "isWhitespace" => V::Bool(c.is_whitespace() && !matches!(c, '\u{a0}' | '\u{2007}' | '\u{202f}')),
                "toUpperCase" | "toLowerCase" => {
                    let to = match name {
                        "toUpperCase" => c.to_uppercase().next(),
                        _ => c.to_lowercase().next(),
                    }
                    .unwrap_or(c);
                    match &a[0] {
                        V::Int(_) => V::Int(to as i64),
                        _ => V::str(to.to_string()),
                    }
                }
                "getNumericValue" => V::Int(c.to_digit(36).map_or(-1, i64::from)),
                "toString" | "valueOf" => V::str(c.to_string()),
                _ => return Err(err(format!("static method [java.lang.Character, {name}/1] not found"))),
            }
        }
        ("Collections", "singleton") if a.len() == 1 => {
            let mut one = Table::hashed();
            one.insert(a[0].key()?, ());
            V::set(one)
        }
        ("Collections", "singletonList") | ("List", "of") => {
            copied(a.len())?;
            V::list(a.to_vec())
        }
        ("Collections", "sort" | "reverse") => match a {
            [V::List(l)] => {
                copied(l.borrow().len())?;
                let mut items = l.borrow().clone();
                match name {
                    "reverse" => items.reverse(),
                    _ => items = sorted(items, compare)?,
                }
                dropped(items.len());
                *l.borrow_mut() = items;
                V::Null
            }
            _ => return Err(err(format!("{class}.{name} takes a list"))),
        },
        ("Collections", "max" | "min") => {
            let l = a.first().map(V::items).transpose()?.flatten().unwrap_or_default();
            let mut it = l.into_iter();
            let mut best = it.next().ok_or_else(|| err("the collection is empty"))?;
            for v in it {
                let c = compare(&v, &best)?;
                if c.is_gt() && name == "max" || c.is_lt() && name == "min" {
                    best = v;
                }
            }
            best
        }
        ("Objects", "equals") => V::Bool(a.len() == 2 && equal(&a[0], &a[1])?),
        ("Objects", "isNull") => V::Bool(matches!(a.first(), Some(V::Null) | None)),
        ("Objects", "nonNull") => V::Bool(!matches!(a.first(), Some(V::Null) | None)),
        ("Collections", "emptyList") => V::list(vec![]),
        ("Collections", "emptyMap") => V::map(Default::default()),
        ("Arrays", "asList") => {
            copied(a.len())?;
            V::list(a.to_vec())
        }
        _ => return Err(err(format!("[{class}.{name}] is not available"))),
    })
}

/// The variable holding the values a runtime field script emits.
pub const EMITTED: &str = "__emitted";
/// The most values of a runtime field in one document (`AbstractFieldScript.MAX_VALUES` of Elasticsearch).
const MAX_EMITTED: usize = 100;

impl Program {
    /// Runs the script with the given variables (`ctx`, `params`, ...) and returns what it returned. The
    /// variables are shared with the caller: changes the script makes to `ctx` are seen in the map passed in.
    pub fn run(&self, vars: Vec<(&str, V)>) -> EsResult<V> {
        // (an error where a value is made: see `V::str`)
        crate::api::guarded_reading(|| self.run_with(vars, None, true))
    }

    /// [`Program::run`] for one document of many. `doc` has those of the fields `asked` that are in the mapping. What the
    /// runs change together grows with them, so the caller looks at it once for all (see [`V::checked_json`]).
    pub fn run_on(&self, vars: Vec<(&str, V)>, asked: &std::sync::Arc<[String]>) -> EsResult<()> {
        crate::api::guarded_reading(|| self.run_with(vars, Some(asked.clone()), false)).map(drop)
    }

    pub fn doc_reads(&self) -> DocReads {
        let mut out = DocReads::default();
        self.body.iter().for_each(|s| out.stmt(s));
        for l in [&mut out.fields, &mut out.texts] {
            l.sort_unstable();
            l.dedup();
        }
        out
    }

    /// The variables `vars`, by their numbers here. (One the script does not name it cannot read.)
    fn begin<'p>(&'p self, vars: Vec<(&str, V)>, asked: Option<std::sync::Arc<[String]>>) -> Run<'p> {
        let known = |(k, v): (&str, V)| Some((self.names.iter().position(|n| **n == *k)? as Name, v));
        let vars: Vec<(Name, V)> = vars.into_iter().filter_map(known).collect();
        Run {
            doc: vars
                .iter()
                .find(|v| v.0 == DOC && matches!(v.1, V::Map(_)))
                .map(|v| v.1.clone()),
            asked,
            names: &self.names,
            vars,
            steps: 0,
        }
    }

    /// The number of the variable `name`, if the program names it.
    pub fn name(&self, name: &str) -> Option<Name> {
        self.names.iter().position(|n| **n == *name).map(|i| i as Name)
    }

    /// An error if the script names a variable that it neither declares nor is `given`.
    pub fn resolved(&self, given: &[&str]) -> EsResult<()> {
        let unknown = |(i, n): (usize, &str)| {
            let known = i < NAMES.len() || given.contains(&n) || self.own.contains(&(i as Name));
            (!known).then(|| compile_err(format!("cannot resolve symbol [{n}]")))
        };
        self.names
            .iter()
            .map(|n| &**n)
            .enumerate()
            .find_map(unknown)
            .map_or(Ok(()), Err)
    }

    /// Runs the program for one row of many, with the variables `given`. What it makes is not looked at, and the caller
    /// guards the whole ([`crate::api::guarded_reading`]). `room` is kept from row to row.
    pub fn step(&self, given: &[(Name, V)], room: &mut Vec<(Name, V)>) -> EsResult<V> {
        WORK.with(|w| w.set(0));
        MADE.with(|m| m.set((0, m.get().1)));
        room.clear();
        room.extend_from_slice(given);
        let mut run = Run {
            names: &self.names,
            vars: std::mem::take(room),
            steps: 0,
            doc: None,
            asked: None,
        };
        let out = self.body_of(&mut run);
        let work = WORK.with(|w| w.get()) / WORK_PER_STEP;
        DONE.with(|d| d.set(d.get().saturating_add(run.steps + work)));
        *room = run.vars;
        out
    }

    fn run_with(&self, vars: Vec<(&str, V)>, asked: Option<std::sync::Arc<[String]>>, look: bool) -> EsResult<V> {
        WORK.with(|w| w.set(0));
        MADE.with(|m| m.set((0, 0)));
        // (a script may put something else in the variable: what the caller holds is looked at all the same)
        let given: Vec<V> = vars
            .iter()
            .filter(|(_, v)| look && v.home().is_some())
            .map(|(_, v)| v.clone())
            .collect();
        let mut run = self.begin(vars, asked);
        let last = self.body_of(&mut run);
        DONE.with(|d| {
            let work = WORK.with(|w| w.get()) / WORK_PER_STEP;
            d.set(d.get().saturating_add(run.steps + work))
        });
        let last = last?;
        if !look {
            return Ok(last);
        }
        // what the caller reads back must be serializable: no self-references, bounded depth and size
        let most = limits().left;
        for v in &given {
            v.check(most)?;
        }
        for v in run.vars.iter().map(|v| &v.1).chain(std::iter::once(&last)) {
            let there = v.home();
            if there.is_some() && !given.iter().any(|g| g.home() == there) {
                v.check(most)?;
            }
        }
        Ok(last)
    }

    fn body_of(&self, run: &mut Run) -> EsResult<V> {
        let mut last = V::Null;
        for (i, s) in self.body.iter().enumerate() {
            // a script that is a single expression returns its value
            if let (Stmt::Expr(e), true) = (s, i + 1 == self.body.len()) {
                run.tick()?;
                last = run.eval(e)?;
                break;
            }
            match run.stmt(s)? {
                Flow::Return(v) => {
                    last = v;
                    break;
                }
                Flow::Break | Flow::Continue => return Err(err("break or continue outside of a loop")),
                Flow::Next => {}
            }
        }
        Ok(last)
    }
}

/// What an update script decided for a document.
#[derive(Debug, PartialEq)]
pub enum Outcome {
    /// index this source (`ctx.op` left as `index` or `create`)
    Index(J),
    Delete,
    Noop,
}

/// Runs a script that changes a document: `ctx._source` is the document, `ctx.op` what happens to it, the
/// other entries of `meta` (`_index`, `_id`, `_version`, ...) are there to read — and, where the caller
/// allows it, to change. Returns the outcome and `ctx` as the script left it.
pub fn run_update(def: &J, source: J, meta: &[(&str, J)], op: &str) -> EsResult<(Outcome, J)> {
    let (program, params) = parse(def)?;
    let mut ctx = Map::new();
    ctx.insert("_source".into(), source);
    ctx.insert("op".into(), J::String(op.into()));
    for (k, v) in meta {
        ctx.insert((*k).to_string(), v.clone());
    }
    ctx.insert("_now".into(), J::from(crate::util::now_ms() as i64));
    let ctx = V::from_json(&J::Object(ctx));
    program.run(vec![("ctx", ctx.clone()), ("params", V::from_json(&params))])?;
    let mut after = ctx.to_json();
    let outcome = match after["op"].as_str() {
        Some("index" | "create") => match after["_source"].take() {
            src @ J::Object(_) => Outcome::Index(src),
            _ => return Err(err("ctx._source must stay an object")),
        },
        Some("delete") => Outcome::Delete,
        Some("noop" | "none") => Outcome::Noop,
        other => return Err(EsError::illegal(format!("Invalid op [{}]", other.unwrap_or("null")))),
    };
    Ok((outcome, after))
}

/// `{"source": "...", "params": {...}}` or a bare string: the program and its `params` map.
pub fn parse(def: &J) -> EsResult<(Program, J)> {
    let (src, params) = source_of(def)?;
    Ok((compile(src)?, params))
}

/// As [`parse`]; the program is kept for the next time this thread runs the script.
pub fn parsed(def: &J) -> EsResult<(Rc<Program>, J)> {
    /// The most bytes of scripts a thread keeps, and of one of them (a program takes some ten times as much).
    const KEPT: usize = 128 << 10;
    const ONE: usize = 16 << 10;
    thread_local! {
        static KNOWN: RefCell<std::collections::VecDeque<(Box<str>, Rc<Program>)>> = const { RefCell::new(std::collections::VecDeque::new()) };
    }
    let (src, params) = source_of(def)?;
    let there = KNOWN.with_borrow(|k| k.iter().find(|p| &*p.0 == src).map(|p| p.1.clone()));
    if let Some(p) = there {
        return Ok((p, params));
    }
    let program = Rc::new(compile(src)?);
    if src.len() <= ONE {
        let new = (src.into(), program.clone());
        KNOWN.with_borrow_mut(|k| {
            k.push_back(new);
            while k.iter().map(|p| p.0.len()).sum::<usize>() > KEPT || k.len() > 256 {
                k.pop_front();
            }
        });
    }
    Ok((program, params))
}

fn source_of(def: &J) -> EsResult<(&str, J)> {
    Ok(match def {
        J::String(s) => (s.as_str(), J::Object(Map::new())),
        J::Object(o) => {
            if let Some(lang) = o.get("lang").and_then(|x| x.as_str()) {
                if lang != "painless" {
                    return Err(EsError::illegal(format!("script_lang not supported [{lang}]")));
                }
            }
            (
                o.get("source")
                    .or(o.get("inline"))
                    .and_then(|x| x.as_str())
                    .ok_or_else(|| {
                        EsError::illegal(
                            "must specify either [source] for an inline script or [id] for a stored script",
                        )
                    })?,
                o.get("params").cloned().unwrap_or(J::Object(Map::new())),
            )
        }
        _ => return Err(EsError::parsing("[script] malformed")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_set_has_no_duplicates() {
        for ty in ["HashSet", "TreeSet", "LinkedHashSet"] {
            assert_eq!(
                value(&format!(
                    "def s = new {ty}(); def l = [s.add(1), s.add(1)]; return [s.size(), l]"
                )),
                json!([1, [true, false]])
            );
        }
    }

    fn run(src: &str, ctx: J, params: J) -> J {
        let c = V::from_json(&ctx);
        let p = compile(src).unwrap_or_else(|e| panic!("{src}: {}", e.reason));
        p.run(vec![("ctx", c.clone()), ("params", V::from_json(&params))])
            .unwrap_or_else(|e| panic!("{src}: {}", e.reason));
        c.to_json()
    }

    #[test]
    fn audit_limits() {
        // long left-deep chains are refused at compile time
        let chain = format!("1{}", "+1".repeat(5000));
        assert!(compile(&chain).is_err());
        let fields = format!("x{}", ".a".repeat(5000));
        assert!(compile(&fields).is_err());
        // a list that contains itself is refused, not recursed into forever
        let ctx = V::from_json(&json!({}));
        let p = compile("def l = new ArrayList(); l.add(l); ctx.l = l; return l == l").unwrap();
        assert!(p.run(vec![("ctx", ctx)]).is_err());
        // doubling a string fails instead of exhausting memory
        let p = compile("String s = 'x'; for (int i = 0; i < 40; i++) { s = s + s; } return s.length()").unwrap();
        assert!(p.run(vec![]).is_err());
        let p = compile("def l = [1]; for (int i = 0; i < 40; i++) { l.addAll(l); } return l.size()").unwrap();
        assert!(p.run(vec![]).is_err());
        assert!(compile("def l = [1]; return l.contains()")
            .unwrap()
            .run(vec![])
            .is_err());
    }

    fn value(src: &str) -> J {
        compile(src).unwrap().run(vec![]).unwrap().to_json()
    }

    #[test]
    fn update_scripts_change_the_source() {
        let doc = json!({"_source": {"n": 1, "tags": ["a", "b"], "o": {"k": "v"}, "name": "Ann"}});
        let src = |script: &str, params: J| run(script, doc.clone(), params)["_source"].clone();
        assert_eq!(src("ctx._source.n += params.by", json!({"by": 4}))["n"], json!(5));
        assert_eq!(src("ctx._source.n++; ctx._source.n *= 10", json!({}))["n"], json!(20));
        assert_eq!(
            src("ctx._source.tags.add(params.t)", json!({"t": "c"}))["tags"],
            json!(["a", "b", "c"])
        );
        assert_eq!(
            src(
                "if (ctx._source.tags.contains('a')) { ctx._source.tags.remove(ctx._source.tags.indexOf('a')) }",
                json!({})
            )["tags"],
            json!(["b"])
        );
        assert_eq!(
            src("ctx._source.tags.removeIf(t -> t == params.t)", json!({"t": "b"}))["tags"],
            json!(["a"])
        );
        assert_eq!(src("ctx._source.remove('o')", json!({})).get("o"), None);
        assert_eq!(
            src(
                "ctx._source['new field'] = ctx._source.name.toUpperCase() + '!'",
                json!({})
            )["new field"],
            json!("ANN!")
        );
        assert_eq!(
            src("ctx._source.o.k2 = ['x': 1, 'y': [1, 2]]", json!({}))["o"],
            json!({"k": "v", "k2": {"x": 1, "y": [1, 2]}})
        );
        assert_eq!(
            src(
                "ctx._source.total = 0; for (def t : ctx._source.tags) { ctx._source.total += t.length() }",
                json!({})
            )["total"],
            json!(2)
        );
        assert_eq!(
            src(
                "def m = new HashMap(); for (int i = 0; i < 3; i++) { m.put('k' + i, i * 1.5) } ctx._source.m = m",
                json!({})
            )["m"],
            json!({"k0": 0.0, "k1": 1.5, "k2": 3.0})
        );
        assert_eq!(
            src("ctx._source.missing = ctx._source.nope?.deep ?: 'default'", json!({}))["missing"],
            json!("default")
        );
        // ctx.op and the other metadata are plain fields of ctx
        assert_eq!(
            run(
                "if (ctx._source.n < 5) { ctx.op = 'delete' } else { ctx.op = 'noop' }",
                doc.clone(),
                json!({})
            )["op"],
            json!("delete")
        );
        // order of keys: existing ones stay in place, new ones go last
        assert_eq!(
            src("ctx._source.z = 1; ctx._source.n = 2", json!({}))
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>(),
            vec!["n", "tags", "o", "name", "z"]
        );
    }

    #[test]
    fn expressions_statements_and_methods() {
        assert_eq!(value("1 + 2 * 3"), json!(7));
        assert_eq!(value("7 / 2"), json!(3));
        assert_eq!(value("7 / 2.0"), json!(3.5));
        assert_eq!(value("'a' + 1 + 2.0"), json!("a12.0"));
        assert_eq!(value("int x = 5; x > 3 && x < 10 ? 'yes' : 'no'"), json!("yes"));
        assert_eq!(value("def s = 0; int i = 0; while (true) { i++; if (i > 10) break; if (i % 2 == 0) continue; s += i } return s"), json!(25));
        assert_eq!(value("List l = [3, 1, 2]; l.sort(); return l"), json!([1, 2, 3]));
        assert_eq!(
            value("def m = ['a': 1]; m.b = 2; def keys = []; for (k in m.keySet()) { keys.add(k) } return keys"),
            json!(["a", "b"])
        );
        assert_eq!(value("'a,b,c'.split(',').size()"), json!(3));
        assert_eq!(value("'Hello'.substring(1, 3) + 'Hello'.indexOf('l')"), json!("el2"));
        assert_eq!(value("Math.max(2, 7) + Integer.parseInt('3')"), json!(10.0));
        assert_eq!(value("(int) 3.9 + (double) 1"), json!(4.0));
        assert_eq!(value("def x = null; x == null ? 1 : 2"), json!(1));
        assert_eq!(value("[1, 2] == [1, 2] && 'a' != 'b' && 2 == 2.0"), json!(true));
        assert_eq!(
            value("def l = [1, 2, 3]; l[0] = l[-1]; l instanceof List ? l : null"),
            json!([3, 2, 3])
        );
        assert_eq!(value("// a comment\n /* another */ 5"), json!(5));
        for bad in [
            "1 +",
            "if (true) {",
            "x = = 1",
            "for (;;",
            "'abc",
            "ctx.a.b(",
            "new Thread()",
        ] {
            assert!(compile(bad).and_then(|p| p.run(vec![])).is_err(), "{bad}");
        }
        let runtime = |src: &str| compile(src).unwrap().run(vec![]).unwrap_err().reason;
        assert!(runtime("undefined + 1").contains("not defined"));
        assert!(runtime("def l = []; l[0]").contains("out of bounds"));
        assert!(runtime("1 / 0").contains("by zero"));
        assert!(runtime("null.size()").contains("null"));
        assert!(runtime("while (true) { }").contains("maximum number of statements"));
        assert!(runtime("'a'.frobnicate()").contains("frobnicate/0] not found"));
    }
}

#[test]
fn work_inside_one_step_counts() {
    let run = |src: &str| compile(src).and_then(|p| p.run(vec![]));
    let t = std::time::Instant::now();
    for src in [
        "def l = [1]; for (int i = 0; i < 18; i++) { l.addAll(l) } for (int i = 0; i < 900000; i++) { l.contains(-1) } return 1",
        "def l = [1]; for (int i = 0; i < 18; i++) { l.addAll(l) } def k = [l, l, l, l, l, l, l, l]; def m = []; m.addAll(l); for (int i = 0; i < 900000; i++) { k.contains(m) } return 1",
        "def l = [1]; for (int i = 0; i < 18; i++) { l.addAll(l) } for (int i = 0; i < 900000; i++) { l.sort() } return 1",
        "def s = 'x'; for (int i = 0; i < 20; i++) { s += s } for (int i = 0; i < 900000; i++) { s.indexOf('y') } return 1",
        "def l = [1]; for (int i = 0; i < 12; i++) { l.addAll(l) } for (int i = 0; i < 900000; i++) { for (x in l) { break } } return 1",
        "def l = [1]; for (int i = 0; i < 18; i++) { l.addAll(l) } for (int i = 0; i < 900000; i++) { l.anyMatch(x -> true) } return 1",
    ] {
        let e = run(src).expect_err(src);
        assert!(e.reason.contains("maximum number of statements"), "{}", e.reason);
    }
    assert!(t.elapsed().as_secs() < 60, "{:?}", t.elapsed());
    let e = run("def l = [1]; for (int i = 0; i < 18; i++) { l.addAll(l) } for (int i = 0; i < 900000; i++) { def k = new ArrayList(l) } return 1");
    assert!(e.unwrap_err().reason.contains("bytes of values"));
    // (what the caller holds counts, whatever the variable is by then)
    let p =
        compile("String s = 'xxxxxxxxxxxxxxxx'; for (int i = 0; i < 19; i++) { s = s + s } l.add(s); l = 0").unwrap();
    let l = V::list(vec![]);
    let n = (0..100).take_while(|_| p.run(vec![("l", l.clone())]).is_ok()).count();
    assert!((5..20).contains(&n), "{n}");
    // (what a script does in earnest)
    let ok = "def l = []; for (int i = 0; i < 2000; i++) { if (!l.contains(i)) { l.add(i) } } return l.size()";
    assert_eq!(run(ok).expect("in the limits").to_json(), serde_json::json!(2000));
}

/// The tallest expressions there may be, and calls within them, fit on the stack of a thread.
#[test]
fn the_deepest_script_has_the_stack() {
    let chain = |x: &str, n: usize| format!("{x}{}", " + 1".repeat(n));
    let deep = |x: String, n: usize| format!("{}{x}{}", "(".repeat(n), ")".repeat(n));
    let nested = |ops: usize, levels: usize| (0..levels).fold("1".to_string(), |x, _| deep(chain(&x, ops), 1));
    let lambdas = (0..40).fold("true".to_string(), |x, i| format!("l.anyMatch(x{i} -> {x})"));
    let scripts = [
        format!("return {}", chain("1", 190)),
        format!("return {}", nested(180, 5)),
        format!("return {}", nested(10, 90)),
        format!("return {}1{}.size()", "[".repeat(90), "]".repeat(90)),
        format!("def l = [1]; return {lambdas}"),
        format!(
            "def f = null; {}return 1;{}",
            "if (f == null) {".repeat(190),
            "}".repeat(190)
        ),
    ];
    for s in scripts {
        let t = rdb_common::thread::spawn(move || {
            let p = compile(&s).unwrap_or_else(|e| panic!("{}: {s}", e.reason));
            p.run(vec![]).map(|v| v.to_json()).map_err(|e| e.reason)
        });
        // (an answer or an error: a stack that ends ends the process)
        println!("{:?}", t.join().expect("no panic"));
    }
}
