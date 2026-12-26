//! Painless, the language of the scripts of Elasticsearch: those that change documents (`_update`, `_update_by_query`,
//! `_reindex`, the ingest `script` processor), and those of searches that are more than one expression over numbers
//! (`script` runs these, which is built for them).
//!
//! A script is read by [`lex`] and [`parse`], its types are found by [`check`], and [`run`] executes what comes of that.
//! What it may use of Java is in [`types`]; the classes themselves are in [`call`] and the modules named after what they
//! are about. Lists, maps and sets are shared by reference, as in Java, and a `HashMap` or `HashSet` has the order of
//! Java ([`table`]).
mod ast;
mod call;
mod check;
mod coll;
pub mod context;
mod exact;
pub mod execute;
mod fault;
mod format;
mod frozen;
mod host;
mod ir;
mod lex;
mod lib;

mod misc;
mod num;
mod parse;
mod place;
pub mod plan;
mod regex;
mod run;
mod sql;
mod stream;
mod table;
pub(crate) use table::text_hash;
mod text;
mod time;
mod types;
use crate::error::{EsError, EsResult};
use serde_json::{Map, Value as J};
use std::cell::{Cell, RefCell};
use std::rc::Rc;

pub use call::unseen;
pub use context::Context;
pub use fault::thrown;
pub use frozen::{written, Frozen};
pub use host::{of_field, point_of, vector_value};
pub use num::float_text;
pub use run::Room;
pub use run::{compile, compile_kept, DocReads, Name, Program};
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

#[derive(Clone, Debug, Default)]
pub enum V {
    #[default]
    Null,
    Bool(bool),
    Int(i64),
    /// a whole number above the largest `long`, as it stands in a document (a `BigInteger` in Elasticsearch):
    /// it is kept exact, and arithmetic takes it as a double
    Big(u64),
    Num(f64),
    Str(Rc<str>),
    /// (`Int` is a `Long`, `Num` a `Double`)
    I32(i32),
    I16(i16),
    I8(i8),
    F32(f32),
    /// a unit of UTF-16
    Char(u16),
    List(Shared<Vec<V>>),
    Map(Shared<Table<V>>),
    Set(Shared<Table<()>>),
    /// the keys, values or entries of a map, as they are there
    View(Shared<Table<V>>, Part),
    /// an entry of a map (`entrySet()`)
    Entry(Shared<Pair>),
    /// an array, and its type
    Arr(Shared<Vec<V>>, types::Ty),
    /// a function: a lambda or a reference to a method
    Fn(Shared<call::Fun>),
    /// what else Java has: `StringBuilder`, `Matcher`, `Stream`...
    Obj(Shared<misc::Obj>),
    Time(Rc<Time>),
    /// `doc`: the row of a segment a script is at
    Doc(Rc<Doc>),
    /// `doc['f']`: the values of a field there
    Vals(Vals),
    /// `java.util.Random`: only a script holds one, it has no JSON form
    Rng(Rc<JavaRandom>),
}

/// What a [`V::View`] shows of a map.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Part {
    Keys,
    Values,
    Entries,
}

/// An entry of a map: what is put in it goes to the map as well, as long as that is there.
#[derive(Debug, Default)]
pub struct Pair {
    pub key: V,
    pub value: V,
    of: Option<std::rc::Weak<Held<Table<V>>>>,
}

impl Pair {
    pub fn alone(key: V, value: V) -> V {
        V::Entry(Shared::new(Pair { key, value, of: None }))
    }

    fn of(map: &Shared<Table<V>>, key: V, value: V) -> V {
        V::Entry(Shared::new(Pair {
            key,
            value,
            of: Some(Rc::downgrade(&map.0)),
        }))
    }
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
    /// The classes of its values: what `doc['f']` is, and what `field('f')` is.
    fn classes(&self, field: u32) -> (&'static str, &'static str) {
        let of = match self.len(field) {
            0 => &V::Null,
            _ => &self.value(field, 0),
        };
        match of {
            V::Num(_) => (DOUBLES, "org.elasticsearch.script.field.DoubleDocValuesField"),
            V::Bool(_) => (BOOLEANS, "org.elasticsearch.script.field.BooleanDocValuesField"),
            V::Time(_) => (DATES, "org.elasticsearch.script.field.DateMillisDocValuesField"),
            V::Str(_) => (STRINGS, "org.elasticsearch.script.field.KeywordDocValuesField"),
            _ => (LONGS, "org.elasticsearch.script.field.LongDocValuesField"),
        }
    }
    fn name(&self, _field: u32) -> Option<String> {
        None
    }
    /// The first value of a field whose values are numbers, truths, dates or texts; `None`: ask in the usual way.
    fn usual(&self, _name: &str) -> Option<V> {
        None
    }
    /// An error where the values cannot be given to a script, but for how many there are.
    fn check(&self, _field: u32) -> EsResult<()> {
        Ok(())
    }
    /// What makes the numbers of `randomScore` others in every shard.
    fn salt(&self) -> u32 {
        0
    }
    /// `doc['f']` is the first value itself (`lang: expression`).
    fn plain(&self) -> bool {
        false
    }
}

pub const LONGS: &str = "org.elasticsearch.index.fielddata.ScriptDocValues$Longs";
pub const DOUBLES: &str = "org.elasticsearch.index.fielddata.ScriptDocValues$Doubles";
pub const BOOLEANS: &str = "org.elasticsearch.index.fielddata.ScriptDocValues$Booleans";
pub const DATES: &str = "org.elasticsearch.index.fielddata.ScriptDocValues$Dates";
pub const STRINGS: &str = "org.elasticsearch.index.fielddata.ScriptDocValues$Strings";
pub const POINTS: &str = "org.elasticsearch.index.fielddata.ScriptDocValues$GeoPoints";
/// The class of a point of the world.
const POINT: &str = "org.elasticsearch.common.geo.GeoPoint";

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
            _ => {
                self.0 .0.check(self.1)?;
                Ok(self.at(0))
            }
        }
    }
}

fn no_value() -> EsError {
    thrown("illegal_state_exception", "A document doesn't have a value for a field! Use doc[<field>].size()==0 to check if a document is missing a field!")
}

/// What a list or map holds.
pub trait Holds {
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

impl Holds for Pair {
    fn take_inner(&mut self) -> Vec<V> {
        let all = [&mut self.key, &mut self.value].map(|v| std::mem::replace(v, V::Null));
        all.into_iter().filter(V::is_container).collect()
    }
}

/// What kind of list or map one is, where it is not the usual one of Java.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Kind {
    #[default]
    Usual,
    /// it cannot be changed
    Fixed,
    /// nor can this: it is in the document a condition of a pipeline looks at
    Ingest,
    LinkedList,
    ArrayDeque,
    Vector,
    Stack,
    /// `PriorityQueue`: the least first
    Heap,
    Hashtable,
    IdentityMap,
}

#[derive(Debug, Default)]
pub struct Held<T> {
    cell: RefCell<T>,
    kind: Cell<Kind>,
}

/// A list, map or set, which more than one variable or value may hold. Its last holder frees what is in it level by level:
/// a script can nest hundreds of thousands of them, more than there is stack for one call in another.
#[derive(Debug, Default)]
pub struct Shared<T: Holds>(Rc<Held<T>>);

impl<T: Holds> Clone for Shared<T> {
    fn clone(&self) -> Self {
        Shared(self.0.clone())
    }
}

impl<T: Holds> std::ops::Deref for Shared<T> {
    type Target = RefCell<T>;
    fn deref(&self) -> &RefCell<T> {
        &self.0.cell
    }
}

impl<T: Holds> Shared<T> {
    pub fn new(of: T) -> Self {
        Shared(Rc::new(Held {
            cell: RefCell::new(of),
            kind: Cell::default(),
        }))
    }

    pub fn ptr(&self) -> *const () {
        Rc::as_ptr(&self.0) as *const ()
    }

    fn holders(&self) -> usize {
        Rc::strong_count(&self.0)
    }

    pub fn same(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.0, &other.0)
    }

    pub fn kind(&self) -> Kind {
        self.0.kind.get()
    }

    /// Makes it one of another kind.
    pub fn of_kind(self, kind: Kind) -> Self {
        self.0.kind.set(kind);
        self
    }

    /// An error if it cannot be changed.
    fn open(&self) -> EsResult<()> {
        match self.kind() {
            Kind::Fixed => Err(thrown("unsupported_operation_exception", fault::NO_REASON)),
            Kind::Ingest => Err(thrown(
                "unsupported_operation_exception",
                "Mutating ingest documents in conditionals is not supported",
            )),
            _ => Ok(()),
        }
    }

    /// To change it (in place of the method of the cell): see [`Watch`].
    pub fn borrow_mut(&self) -> std::cell::RefMut<'_, T> {
        WATCHED.with_borrow_mut(|w| {
            if let Some((all, changed)) = w {
                *changed = *changed || all.contains(&(self.ptr() as usize));
            }
        });
        self.0.cell.borrow_mut()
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
        let mut inner = inner.cell.get_mut().take_inner();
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
            ("nextInt", []) => V::I32(self.next(32)),
            ("nextInt", [n]) => match num::int(n).map(i32::try_from) {
                Some(Ok(n)) if n > 0 => V::I32(self.int_below(n)),
                _ => return Err(thrown("illegal_argument_exception", "bound must be positive")),
            },
            ("nextLong", []) => V::Int(self.long()),
            ("nextDouble", []) => V::Num(self.double()),
            ("nextFloat", []) => V::F32(self.next(24) as f32 / (1u32 << 24) as f32),
            ("nextBoolean", []) => V::Bool(self.next(1) != 0),
            ("nextGaussian", []) => V::Num(self.gaussian()),
            ("setSeed", [n]) => {
                let n = num::int(n).unwrap_or(0);
                self.seed.set((n as u64 ^ Self::MUL) & Self::MASK);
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
                Some(i) => i32::try_from(i).map_or(V::Int(i), V::I32),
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

    /// The parameters of a script: their maps have no order but that of Java.
    pub fn params(j: &J) -> V {
        match j {
            J::Array(a) => V::list(a.iter().map(V::params).collect()),
            J::Object(o) => {
                let mut m = Table::hashed();
                for (k, v) in o {
                    m.insert(k.as_str(), V::params(v));
                }
                V::map(m)
            }
            j => V::from_json(j),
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
                return Err(thrown(
                    "illegal_argument_exception",
                    "Iterable object is self-referencing itself",
                ));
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
            V::I32(_) | V::I16(_) | V::I8(_) | V::F32(_) | V::Char(_) => {
                work(1);
                Ok(())
            }
            V::Str(s) => {
                work(1 + s.len() / PIECE);
                left.spend(printed(s), s.len())
            }
            V::List(l) | V::Arr(l, _) => {
                enter(l.ptr(), path)?;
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
                enter(m.ptr(), path)?;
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
            V::View(m, part) => {
                enter(m.ptr(), path)?;
                let m = m.borrow();
                work(1);
                for (k, v) in m.all() {
                    left.spend(printed_key(k) + 2, 2 * NODE + k.text_len())?;
                    if *part != Part::Keys {
                        v.check_in(path, left)?;
                    }
                }
                path.pop();
                Ok(())
            }
            V::Entry(e) => {
                enter(e.ptr(), path)?;
                work(1);
                left.spend(20, 4 * NODE)?;
                e.borrow().key.check_in(path, left)?;
                e.borrow().value.check_in(path, left)?;
                path.pop();
                Ok(())
            }
            V::Obj(o) if o.borrow().printable() => {
                work(1);
                left.spend(32, NODE)
            }
            V::Vals(d) => {
                work(1 + d.len());
                left.spend(d.len() + 2, d.len() * NODE)?;
                (0..d.len()).try_for_each(|i| d.at(i).check_in(path, left))
            }
            V::Rng(_) | V::Doc(_) | V::Fn(_) | V::Obj(_) => Err(thrown(
                "illegal_argument_exception",
                format!(
                    "cannot write xcontent for unknown value of type class {}",
                    self.java_name()
                ),
            )),
        }
    }

    /// A value that was looked at.
    pub fn json(&self) -> J {
        match self {
            V::Null | V::Rng(_) | V::Doc(_) | V::Fn(_) => J::Null,
            V::I32(i) => J::from(*i),
            V::I16(i) => J::from(*i),
            V::I8(i) => J::from(*i),
            V::F32(x) => V::Num(crate::sparse::printed(*x)).json(),
            V::Char(_) => J::String(self.text().unwrap_or_default()),
            V::Obj(o) => o.borrow().json(),
            V::Bool(b) => J::Bool(*b),
            V::Int(i) => J::from(*i),
            V::Big(u) => J::from(*u),
            // (a number JSON has not is written as a text)
            V::Num(x) => serde_json::Number::from_f64(*x)
                .map(J::Number)
                .unwrap_or_else(|| J::String(crate::util_fmt::java_double_string(*x))),
            V::Str(s) => J::String(s.to_string()),
            V::List(l) | V::Arr(l, _) => J::Array(l.borrow().iter().map(V::json).collect()),
            V::View(..) => J::Array(self.viewed().iter().map(V::json).collect()),
            V::Map(m) => J::Object(m.borrow().iter().map(|(k, v)| (key_text(k), v.json())).collect()),
            V::Set(s) => J::Array(s.borrow().keys().map(|k| V::from_key(k).json()).collect()),
            V::Entry(e) => J::Object(Map::from_iter([(
                e.borrow().key.text().unwrap_or_default(),
                e.borrow().value.json(),
            )])),
            V::Vals(d) => J::Array(d.list().iter().map(V::json).collect()),
            V::Time(t) => J::String(t.printed()),
        }
    }

    pub fn from_key(k: &Key) -> V {
        match k {
            Key::Null => V::Null,
            Key::Bool(b) => V::Bool(*b),
            Key::Int(i) => V::Int(*i),
            Key::I32(i) => V::I32(*i),
            Key::I16(i) => V::I16(*i),
            Key::I8(i) => V::I8(*i),
            Key::Char(c) => V::Char(*c),
            Key::F32(b) => V::F32(f32::from_bits(*b)),
            Key::Map(m) => {
                let mut t = Table::hashed();
                for (k, v) in m.iter() {
                    t.insert(k.clone(), V::from_key(v));
                }
                V::map(t)
            }
            Key::Set(s) => {
                let mut t = Table::hashed();
                for k in s.iter() {
                    t.insert(k.clone(), ());
                }
                V::set(t)
            }
            Key::Obj(o) => V::Obj(o.clone()),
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
            V::I32(i) => Key::I32(*i),
            V::I16(i) => Key::I16(*i),
            V::I8(i) => Key::I8(*i),
            V::Char(c) => Key::Char(*c),
            V::F32(x) => Key::F32(if x.is_nan() { f32::NAN } else { *x }.to_bits()),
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
            V::Map(m) => {
                stack()?;
                copied_map(&m.borrow())?;
                let m = m.borrow();
                let all = m.all().map(|(k, v)| Ok((k.clone(), v.key()?)));
                Key::Map(Rc::new(all.collect::<EsResult<_>>()?))
            }
            V::Set(s) => {
                copied_map(&s.borrow())?;
                Key::Set(Rc::new(s.borrow().all().map(|(k, _)| k.clone()).collect()))
            }
            V::Obj(o) if o.borrow().is_value() => Key::Obj(o.clone()),
            V::Entry(e) => Key::List([e.borrow().key.key()?, e.borrow().value.key()?].into()),
            _ => {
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
        V::Set(Shared::new(items))
    }

    /// What goes over all of one that is a collection or an array, copied; `None`: it is none.
    fn items(&self) -> EsResult<Option<Vec<V>>> {
        Ok(Some(match self {
            V::List(l) | V::Arr(l, _) => {
                copied(l.borrow().len())?;
                match l.kind() {
                    Kind::Heap => sorted(l.borrow().clone(), compare)?,
                    _ => l.borrow().clone(),
                }
            }
            V::Set(s) => {
                let s = s.borrow();
                work_checked(s.len())?;
                copied(s.len())?;
                s.keys().map(V::from_key).collect()
            }
            V::View(m, _) => {
                copied_map(&m.borrow())?;
                self.viewed()
            }
            V::Vals(d) => d.list(),
            V::Obj(o) => match &*o.borrow() {
                misc::Obj::Vector(v, _) => v.iter().map(|x| V::F32(*x)).collect(),
                _ => return Ok(None),
            },
            _ => return Ok(None),
        }))
    }

    /// What a [`V::View`] shows.
    fn viewed(&self) -> Vec<V> {
        let V::View(m, part) = self else { return Vec::new() };
        let t = m.borrow();
        t.iter()
            .map(|(k, v)| match part {
                Part::Keys => V::from_key(k),
                Part::Values => v.clone(),
                Part::Entries => Pair::of(m, V::from_key(k), v.clone()),
            })
            .collect()
    }

    pub fn list(items: Vec<V>) -> V {
        V::List(Shared::new(items))
    }

    pub fn map(items: Table<V>) -> V {
        V::Map(Shared::new(items))
    }

    /// What the scripts of `intervals` see of one.
    pub fn interval(start: i32, end: i32, gaps: i32) -> V {
        V::obj(misc::Obj::Interval(start, end, gaps))
    }

    /// A `double[]`.
    pub fn doubles(items: &[f64]) -> V {
        let ty = types::table().of_prim(types::Prim::Double).array();
        V::arr(items.iter().map(|x| V::Num(*x)).collect(), ty)
    }

    fn arr(items: Vec<V>, ty: types::Ty) -> V {
        V::Arr(Shared::new(items), ty)
    }

    fn obj(o: misc::Obj) -> V {
        V::Obj(Shared::new(o))
    }

    fn fun(f: call::Fun) -> V {
        V::Fn(Shared::new(f))
    }

    fn is_container(&self) -> bool {
        match self {
            V::List(_) | V::Map(_) | V::Entry(_) | V::View(..) | V::Arr(..) | V::Fn(_) => true,
            V::Obj(o) => o.try_borrow().map_or(true, |o| o.holds()),
            _ => false,
        }
    }

    /// The document of a condition: neither it nor anything in it can be changed.
    pub fn sealed(self) -> V {
        match &self {
            V::List(l) => {
                l.borrow().iter().for_each(|v| drop(v.clone().sealed()));
                l.0.kind.set(Kind::Ingest);
            }
            V::Map(m) => {
                m.borrow().all().for_each(|(_, v)| drop(v.clone().sealed()));
                m.0.kind.set(Kind::Ingest);
            }
            _ => {}
        }
        self
    }

    /// The address of a list, map or set.
    fn home(&self) -> Option<*const ()> {
        Some(match self {
            V::List(l) | V::Arr(l, _) => l.ptr(),
            V::Map(m) | V::View(m, _) => m.ptr(),
            V::Set(s) => s.ptr(),
            V::Entry(e) => e.ptr(),
            V::Obj(o) => o.ptr(),
            _ => return None,
        })
    }

    /// Shows `f` the lists and maps directly in it.
    fn inner(&self, mut f: impl FnMut(&V)) {
        match self {
            V::List(l) | V::Arr(l, _) => l.borrow().iter().filter(|v| v.is_container()).for_each(f),
            V::Map(m) | V::View(m, _) => m
                .borrow()
                .all()
                .map(|(_, v)| v)
                .filter(|v| v.is_container())
                .for_each(f),
            V::Entry(e) => {
                let e = e.borrow();
                [&e.key, &e.value].into_iter().filter(|v| v.is_container()).for_each(f)
            }
            V::Fn(x) => x.borrow().inner(&mut |v| {
                if v.is_container() {
                    f(v)
                }
            }),
            // (one that is at work is not changed)
            V::Obj(o) => {
                if let Ok(o) = o.try_borrow() {
                    o.inner(&mut |v| {
                        if v.is_container() {
                            f(v)
                        }
                    })
                }
            }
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
            V::List(l) | V::Arr(l, _) => l.holders(),
            V::Map(m) => m.holders(),
            V::Set(s) => s.holders(),
            _ => 0,
        }
    }

    /// Refuses to put `self` into the list or map at `home` when that one is in it: nothing would ever free them.
    /// `alone`: `home` is held by one variable and by the call under way only.
    fn not_in(&self, home: *const (), alone: bool) -> EsResult<()> {
        // (nothing holds it but a variable, so no other value has it in it)
        if alone && !matches!(self, V::Entry(_) | V::Fn(_) | V::Obj(_)) && self.home() != Some(home) {
            return Ok(());
        }
        let mut todo: Vec<V> = Vec::new();
        if self.is_container() {
            todo.push(self.clone());
        }
        while let Some(v) = todo.pop() {
            if v.home() == Some(home) {
                return Err(thrown(
                    "illegal_argument_exception",
                    "Iterable object is self-referencing itself",
                ));
            }
            work_checked(match &v {
                V::List(l) | V::Arr(l, _) => 1 + l.borrow().len(),
                V::Map(m) | V::View(m, _) => 1 + m.borrow().len(),
                _ => 1,
            })?;
            v.inner(|x| todo.push(x.clone()));
        }
        Ok(())
    }

    /// A new string. Whatever made it, it is counted and looked at here: a list in one statement may hold any number
    /// of them. (The error goes up to [`Program::run`].)
    pub fn str(s: impl AsRef<str>) -> V {
        made(s.as_ref().len() + STR);
        if let Err(e) = check_made() {
            crate::memgov::raise(e);
        }
        V::Str(Rc::from(s.as_ref()))
    }

    /// A text of a document: counted like one the script makes, and looked at with the next of those.
    pub fn read(s: Rc<str>) -> V {
        made(s.len() + STR);
        V::Str(s)
    }

    pub fn type_name(&self) -> String {
        self.java_name().replace('$', ".")
    }

    /// The class of the value in Java, as errors name it.
    pub fn java_name(&self) -> String {
        match self {
            V::Arr(_, t) => return t.name(),
            V::Fn(f) => return f.borrow().class_name(),
            _ => {}
        }
        self.class_name().into()
    }

    /// The same of all but arrays and functions.
    fn class_name(&self) -> &'static str {
        match self {
            V::Null => "null",
            V::Bool(_) => "java.lang.Boolean",
            V::Int(_) => "java.lang.Long",
            V::I32(_) => "java.lang.Integer",
            V::I16(_) => "java.lang.Short",
            V::I8(_) => "java.lang.Byte",
            V::Char(_) => "java.lang.Character",
            V::Big(_) => "java.math.BigInteger",
            V::Num(_) => "java.lang.Double",
            V::F32(_) => "java.lang.Float",
            V::Str(_) => "java.lang.String",
            V::List(l) => match l.kind() {
                Kind::Fixed => "java.util.Collections$UnmodifiableRandomAccessList",
                Kind::LinkedList => "java.util.LinkedList",
                Kind::ArrayDeque => "java.util.ArrayDeque",
                Kind::Vector => "java.util.Vector",
                Kind::Stack => "java.util.Stack",
                Kind::Heap => "java.util.PriorityQueue",
                _ => "java.util.ArrayList",
            },
            V::Map(m) if m.borrow().order() == Order::Sorted && point(&m.borrow()).is_some() => POINT,
            V::Map(m) => match (m.kind(), m.borrow().order()) {
                (Kind::Fixed, _) => "java.util.Collections$UnmodifiableMap",
                (Kind::Hashtable, _) => "java.util.Hashtable",
                (Kind::IdentityMap, _) => "java.util.IdentityHashMap",
                (_, Order::Hash(_)) => "java.util.HashMap",
                (_, Order::Sorted) => "java.util.TreeMap",
                (_, Order::Put) => "java.util.LinkedHashMap",
            },
            V::Set(m) => match (m.kind(), m.borrow().order()) {
                (Kind::Fixed, _) => "java.util.Collections$UnmodifiableSet",
                (_, Order::Hash(_)) => "java.util.HashSet",
                (_, Order::Sorted) => "java.util.TreeSet",
                (_, Order::Put) => "java.util.LinkedHashSet",
            },
            V::View(m, part) => match (m.borrow().order(), part) {
                (Order::Sorted, Part::Keys) => "java.util.TreeMap$KeySet",
                (Order::Sorted, Part::Values) => "java.util.TreeMap$Values",
                (Order::Sorted, Part::Entries) => "java.util.TreeMap$EntrySet",
                (Order::Put, Part::Keys) => "java.util.LinkedHashMap$LinkedKeySet",
                (Order::Put, Part::Values) => "java.util.LinkedHashMap$LinkedValues",
                (Order::Put, Part::Entries) => "java.util.LinkedHashMap$LinkedEntrySet",
                (_, Part::Keys) => "java.util.HashMap$KeySet",
                (_, Part::Values) => "java.util.HashMap$Values",
                (_, Part::Entries) => "java.util.HashMap$EntrySet",
            },
            V::Entry(_) => "java.util.HashMap$Node",
            V::Time(t) => t.type_name(),
            V::Doc(_) => "org.elasticsearch.search.lookup.LeafDocLookup",
            V::Vals(d) => match d.2 {
                Read::Doc => d.0 .0.classes(d.1).0,
                Read::Field => d.0 .0.classes(d.1).1,
                Read::Unmapped => "org.elasticsearch.script.field.EmptyField",
            },
            V::Rng(_) => "java.util.Random",
            V::Obj(o) => o.borrow().class_name(),
            V::Arr(..) | V::Fn(_) => "java.lang.Object",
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
            V::I32(i) => i.to_string(),
            V::I16(i) => i.to_string(),
            V::I8(i) => i.to_string(),
            V::F32(x) => num::float_text(*x),
            V::Char(c) => String::from_utf16_lossy(&[*c]),
            V::Obj(o) => o.borrow().text()?,
            V::Arr(..) | V::Fn(_) => format!("{}@{:x}", self.array_name(), self.identity()),
            V::Vals(d) if d.2 != Read::Doc => format!("{}@{:x}", self.class_name(), self.identity()),
            V::List(_) | V::Map(_) | V::Set(_) | V::Entry(_) | V::Vals(_) | V::View(..) => {
                self.check(MAX_STRING_LEN)?;
                work_checked(0)?;
                let mut s = String::new();
                self.say(&mut s);
                check_len(s.len())?;
                made(s.len());
                check_made()?;
                s
            }
            V::Doc(_) | V::Rng(_) => format!("{}@{:x}", self.class_name(), self.identity()),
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
            V::View(..) => list(&self.viewed(), out),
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
                e.borrow().key.say(out);
                out.push('=');
                e.borrow().value.say(out);
            }
            V::Str(s) => out.push_str(s),
            // (of what is no text or collection it cannot fail)
            v => out.push_str(&v.text().unwrap_or_default()),
        }
    }

    /// The class of an array as Java writes it (`[I`).
    fn array_name(&self) -> String {
        use types::Prim;
        let V::Arr(_, t) = self else { return self.java_name() };
        let base = types::Ty(t.0, 0);
        let of = match base.prim() {
            Some(Prim::Bool) => "Z".into(),
            Some(Prim::Byte) => "B".into(),
            Some(Prim::Short) => "S".into(),
            Some(Prim::Char) => "C".into(),
            Some(Prim::Int) => "I".into(),
            Some(Prim::Long) => "J".into(),
            Some(Prim::Float) => "F".into(),
            Some(Prim::Double) => "D".into(),
            _ if base.is_def() => "Ljava.lang.Object;".into(),
            _ => format!("L{};", base.class().map_or("java.lang.Object", |c| c.name)),
        };
        "[".repeat(t.1 as usize) + &of
    }

    /// `hashCode` of what has none of its own.
    fn identity(&self) -> u32 {
        let at = match self {
            V::Fn(f) => f.ptr(),
            V::Rng(r) => Rc::as_ptr(r) as *const (),
            V::Doc(d) => Rc::as_ptr(d) as *const (),
            v => v.home().unwrap_or(std::ptr::null()),
        };
        (at as usize as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) as u32 >> 3
    }

    /// The value for those outside of scripts, who know one kind of whole numbers and one of others.
    pub fn plain(self) -> V {
        match self {
            V::I32(i) => V::Int(i as i64),
            V::I16(i) => V::Int(i as i64),
            V::I8(i) => V::Int(i as i64),
            V::F32(x) => V::Num(x as f64),
            V::Char(_) => V::str(self.text().unwrap_or_default()),
            v => v,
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

/// What a script gets that calls itself without end.
const OVERFLOW: &str = "stack_overflow_error";

/// Whether the stack of the thread is nearly used up.
const SPARE: usize = 512 << 10;

fn stack_low() -> bool {
    rdb_common::thread::stack_left() < SPARE
}

/// The limits on the depth say how tall a script is; whether the stack of the thread holds that is looked at.
#[inline]
fn stack() -> EsResult<()> {
    if stack_low() {
        return Err(fault::thrown(OVERFLOW, fault::NO_REASON));
    }
    Ok(())
}

/// About where on the stack this is called.
#[inline(always)]
fn stack_at() -> usize {
    let here = 0u8;
    std::ptr::from_ref(std::hint::black_box(&here)) as usize
}

/// Above this place of the stack of this thread [`stack`] says yes.
fn stack_floor() -> usize {
    (stack_at() + SPARE + (4 << 10)).saturating_sub(rdb_common::thread::stack_left())
}

/// Counts from nothing again: a script begins.
fn fresh() {
    WORK.with(|w| w.set(0));
    MADE.with(|m| m.set((0, m.get().1)));
}

pub fn as_f64(v: &V) -> Option<f64> {
    Some(match v {
        V::Int(i) => *i as f64,
        V::I32(i) => *i as f64,
        V::I16(i) => *i as f64,
        V::I8(i) => *i as f64,
        V::Char(c) => *c as f64,
        V::Big(u) => *u as f64,
        V::Num(x) => *x,
        V::F32(x) => *x as f64,
        _ => return None,
    })
}

/// `==` of two values of no known type: numbers and letters by their value, all else by [`same`].
fn equal(a: &V, b: &V) -> EsResult<bool> {
    let letters = |v: &V| matches!(v, V::Char(_));
    match (a, b) {
        (V::Int(x), V::Int(y)) => return Ok(x == y),
        (V::I32(x), V::I32(y)) => return Ok(x == y),
        (V::Null, V::Null) => return Ok(true),
        (V::Null, _) | (_, V::Null) => return Ok(false),
        (V::Big(_), _) | (_, V::Big(_)) => {}
        _ => match (num::int(a), num::int(b)) {
            (Some(x), Some(y)) => return Ok(x == y),
            _ => {
                if let (Some(x), Some(y)) = (as_f64(a), as_f64(b)) {
                    return Ok(x == y && !(letters(a) && letters(b) && x != y));
                }
            }
        },
    }
    same(a, b)
}

/// `a.equals(b)`: an `Integer` is no `Long`.
fn same(a: &V, b: &V) -> EsResult<bool> {
    // a bounded walk: self-referencing or huge structures compare unequal instead of recursing forever
    let mut budget = MAX_COLLECTION_LEN;
    let same = same_in(a, b, 0, &mut budget);
    // (one statement may hold many comparisons)
    work_checked(0)?;
    Ok(same)
}

fn same_in(a: &V, b: &V, depth: usize, budget: &mut usize) -> bool {
    if depth > MAX_VALUE_DEPTH || *budget == 0 {
        return false;
    }
    *budget -= 1;
    work(match (a, b) {
        (V::Str(x), V::Str(y)) if x.len() == y.len() => 1 + x.len() / PIECE,
        _ => 1,
    });
    let bits = |x: f64| if x.is_nan() { f64::NAN } else { x }.to_bits();
    let mut lists =
        |x: &[V], y: &[V]| x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same_in(p, q, depth + 1, budget));
    match (a, b) {
        (V::Null, V::Null) => true,
        (V::Bool(x), V::Bool(y)) => x == y,
        (V::Int(x), V::Int(y)) => x == y,
        (V::I32(x), V::I32(y)) => x == y,
        (V::I16(x), V::I16(y)) => x == y,
        (V::I8(x), V::I8(y)) => x == y,
        (V::Char(x), V::Char(y)) => x == y,
        (V::Big(x), V::Big(y)) => x == y,
        (V::Num(x), V::Num(y)) => bits(*x) == bits(*y),
        (V::F32(x), V::F32(y)) => bits(*x as f64) == bits(*y as f64),
        (V::Str(x), V::Str(y)) => x == y,
        (V::List(x), V::List(y)) if x.same(y) => true,
        (V::Map(x), V::Map(y)) if x.same(y) => true,
        (V::Set(x), V::Set(y)) if x.same(y) => true,
        (V::Time(x), V::Time(y)) => x == y,
        (V::Entry(x), V::Entry(y)) => {
            let (x, y) = (x.borrow(), y.borrow());
            same_in(&x.key, &y.key, depth + 1, budget) && same_in(&x.value, &y.value, depth + 1, budget)
        }
        (V::Set(x), V::Set(y)) => {
            let (x, y) = (x.borrow(), y.borrow());
            work(x.len());
            x.len() == y.len() && x.all().all(|(k, _)| y.at(k).is_some())
        }
        // (the keys of a map are a set)
        (V::View(x, Part::Keys), V::Set(y)) | (V::Set(y), V::View(x, Part::Keys)) => {
            let (x, y) = (x.borrow(), y.borrow());
            work(x.len());
            x.len() == y.len() && x.all().all(|(k, _)| y.at(k).is_some())
        }
        (V::View(x, p), V::View(y, q)) if p == q => {
            let (x, y) = (x.borrow(), y.borrow());
            work(x.len());
            let one = |k: &Key, v: &V, budget: &mut usize| {
                y.at(k)
                    .is_some_and(|w| *p == Part::Keys || same_in(v, w, depth + 1, budget))
            };
            *p != Part::Values && x.len() == y.len() && x.all().all(|(k, v)| one(k, v, budget))
        }
        (V::Vals(x), V::Vals(y)) => lists(&x.list(), &y.list()),
        (V::Vals(x), V::List(y)) => lists(&x.list(), &y.borrow()),
        (V::List(x), V::Vals(y)) => lists(&x.borrow(), &y.list()),
        (V::List(x), V::List(y)) => {
            let queues = |l: &Shared<Vec<V>>| matches!(l.kind(), Kind::ArrayDeque | Kind::Heap);
            !queues(x) && !queues(y) && lists(&x.borrow(), &y.borrow())
        }
        (V::Map(x), V::Map(y)) => {
            let (x, y) = (x.borrow(), y.borrow());
            x.len() == y.len()
                && x.all()
                    // (a name is read to find it, and compared with the one found)
                    .inspect(|(k, _)| work(k.text_len() / PIECE))
                    .all(|(k, v)| y.at(k).is_some_and(|w| same_in(v, w, depth + 1, budget)))
        }
        (V::Obj(x), V::Obj(y)) => x.same(y) || x.borrow().equals(&y.borrow()),
        (V::Big(x), V::Obj(y)) | (V::Obj(y), V::Big(x)) => y.borrow().equals(&misc::Obj::Whole(num::Whole::from(*x))),
        (V::Arr(x, _), V::Arr(y, _)) => x.same(y),
        (V::Fn(x), V::Fn(y)) => x.same(y),
        (V::Rng(x), V::Rng(y)) => Rc::ptr_eq(x, y),
        (V::Doc(x), V::Doc(y)) => Rc::ptr_eq(x, y),
        _ => false,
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

/// The order of two values of one kind, all numbers being one.
fn compare(a: &V, b: &V) -> EsResult<std::cmp::Ordering> {
    match (a, b) {
        (V::Str(x), V::Str(y)) => {
            work_checked(x.len().min(y.len()) / PIECE)?;
            Ok(text::order(x, y))
        }
        (V::Time(x), V::Time(y)) => Ok(x.order(y)),
        (V::Bool(x), V::Bool(y)) => Ok(x.cmp(y)),
        (V::Obj(x), V::Obj(y)) => match x.borrow().order(&y.borrow()) {
            Some(o) => Ok(o),
            None => Err(call::class_cast(a, "java.lang.Comparable")),
        },
        (V::Big(x), V::Big(y)) => Ok(x.cmp(y)),
        _ => match (num::int(a), num::int(b)) {
            (Some(x), Some(y)) => Ok(x.cmp(&y)),
            (Some(_), None) if matches!(b, V::Big(_)) => Ok(std::cmp::Ordering::Less),
            (None, Some(_)) if matches!(a, V::Big(_)) => Ok(std::cmp::Ordering::Greater),
            _ => match (as_f64(a), as_f64(b)) {
                (Some(x), Some(y)) => Ok(num::order(x, y)),
                (None, _) if !matches!(a, V::Str(_) | V::Time(_) | V::Bool(_)) => {
                    Err(call::class_cast(a, "java.lang.Comparable"))
                }
                _ => Err(call::class_cast(b, &a.java_name())),
            },
        },
    }
}

/// `a.compareTo(b)`: of values of one class only.
pub fn natural(a: &V, b: &V) -> EsResult<std::cmp::Ordering> {
    if matches!(a, V::Null) || matches!(b, V::Null) {
        return Err(thrown(
            "null_pointer_exception",
            "Cannot invoke \"java.lang.Comparable.compareTo(Object)\" because \"a[runHi++]\" is null",
        ));
    }
    if std::mem::discriminant(a) != std::mem::discriminant(b) && as_f64(a).is_some() {
        return Err(call::class_cast(b, &a.java_name()));
    }
    compare(a, b)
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

/// A run has ended.
fn done(steps: u64) {
    DONE.with(|d| d.set(d.get().saturating_add(steps)));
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

/// What a string takes besides its text.
const STR: usize = 32;

/// Bytes the script under way made so far.
fn so_far() -> usize {
    MADE.with(|m| m.get().0)
}

/// Of all that was made since there were `before`, no more than `bytes` are left.
fn only(before: usize, bytes: usize) {
    MADE.with(|m| {
        let (large, all) = m.get();
        m.set((large.min(before.saturating_add(bytes)), all));
    });
}

/// A value is replaced: a text nothing else has is gone. (A script that puts a text together piece by piece holds one of
/// them, not all it made on the way.)
fn replaced(v: V) {
    match v {
        V::Str(s) if Rc::strong_count(&s) == 1 => dropped_bytes(s.len() + STR),
        _ => {}
    }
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
    if n >= WORK_PER_STEP as usize {
        crate::util::paced(n / WORK_PER_STEP as usize);
    }
    WORK.with(|w| w.set(w.get().saturating_add(n as u64)));
}

/// [`work`], or an error once a script may do no more.
fn work_checked(n: usize) -> EsResult<()> {
    work(n);
    if WORK.with(|w| w.get()) / WORK_PER_STEP > limits().steps {
        return Err(thrown(
            "painless_error",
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
        if same(y, x)? {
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
        V::Int(x) => Val::Int(x),
        v => match as_f64(&v) {
            Some(x) => Val::Num(x),
            None => Val::Str(v.text()?),
        },
    })
}

/// The variable holding the values a runtime field script emits.
pub const EMITTED: &str = "__emitted";

/// What an update script decided for a document.
#[derive(Debug, PartialEq)]
pub enum Outcome {
    /// index this source (`ctx.op` left as `index` or `create`)
    Index(J),
    Delete,
    Noop,
}

/// Runs a script that changes a document: `ctx._source` is the document, `ctx.op` what happens to it, the
/// other entries of `meta` (`_index`, `_id`, `_version`, ...) are there to read — and, where the context
/// allows it, to change ([`host::ctx_put`]). Returns the outcome and `ctx` as the script left it.
pub fn run_update(
    def: &J,
    context: &'static Context,
    source: J,
    meta: &[(&str, J)],
    op: &str,
) -> EsResult<(Outcome, J)> {
    Updates::new(def, context)?.run(source, meta, op)
}

/// A script that changes documents, for all those of a request: it is compiled once, and its parameters are the same
/// ones for all of them. (Elasticsearch does so too: what a run puts into a list or map there, the next one finds.)
pub struct Updates {
    program: Rc<Program>,
    params: V,
    stored: bool,
}

impl Updates {
    pub fn new(def: &J, context: &'static Context) -> EsResult<Updates> {
        let (program, params) = parsed_for(def, context)?;
        Ok(Updates {
            program,
            params: V::params(&params),
            stored: def.get(STORED).is_some(),
        })
    }

    fn params(&self) -> V {
        match &self.params {
            // (a stored script may have used them for its own values, each time anew)
            V::Map(m) if self.stored => V::map(m.borrow().clone()),
            V::Map(m) => V::Map(m.clone().of_kind(Kind::Fixed)),
            v => v.clone(),
        }
    }

    /// See [`run_update`].
    pub fn run(&self, source: J, meta: &[(&str, J)], op: &str) -> EsResult<(Outcome, J)> {
        let mut ctx = Map::new();
        ctx.insert("_source".into(), source);
        // (in the order of Elasticsearch: a script may go over the keys)
        for k in ["_routing", "op", "_index", "_type", "_id", "_now", "_version"] {
            let v = match k {
                "op" => J::String(op.into()),
                "_now" => J::from(crate::util::now_ms() as i64),
                k => match meta.iter().find(|m| m.0 == k) {
                    Some((_, v)) => v.clone(),
                    None => continue,
                },
            };
            ctx.insert(k.into(), v);
        }
        let ctx = V::from_json(&J::Object(ctx));
        let program = &self.program;
        program.run(vec![("ctx", ctx.clone()), ("params", self.params())])?;
        let mut after = ctx.checked_json()?;
        // (what an update does not know leaves the document as it is; a new one is created or not. A stored script may
        // have said `index` for that.)
        let one = program.context().name == "update";
        let kept = self.stored;
        let outcome = match after["op"].as_str() {
            Some(new @ ("index" | "create")) if !one || new == op || kept => match after["_source"].take() {
                src @ J::Object(_) => Outcome::Index(src),
                _ => return Err(EsError::illegal("ctx._source must stay an object")),
            },
            Some("delete") => Outcome::Delete,
            Some("noop" | "none") => Outcome::Noop,
            _ if one => Outcome::Noop,
            other => return Err(EsError::illegal(format!("Invalid op [{}]", other.unwrap_or("null")))),
        };
        Ok((outcome, after))
    }
}

/// What [`crate::api::Server::script_def`] adds to a script it took from the stored ones.
pub const STORED: &str = "__stored";

/// As [`parse`] or [`parsed_kept`], as the script is stored or not; the program is kept too.
pub fn parsed_for(def: &J, context: &'static Context) -> EsResult<(Rc<Program>, J)> {
    known(def, context, def.get(STORED).is_some())
}

/// `{"source": "...", "params": {...}}` or a bare string: the program and its `params` map.
pub fn parse(def: &J, context: &'static Context) -> EsResult<(Program, J)> {
    let (src, params) = source_of(def)?;
    Ok((compile(src, context)?, params))
}

/// As [`parse`], of a script that is stored: see [`compile_kept`]. The program is kept for the next time this thread
/// runs the script.
pub fn parsed_kept(def: &J, context: &'static Context) -> EsResult<(Rc<Program>, J)> {
    known(def, context, true)
}

fn known(def: &J, context: &'static Context, kept: bool) -> EsResult<(Rc<Program>, J)> {
    /// The most bytes of scripts a thread keeps, and of one of them (a program takes some ten times as much).
    const KEPT: usize = 128 << 10;
    const ONE: usize = 16 << 10;
    let (src, params) = source_of(def)?;
    let there = run::KNOWN.with_borrow(|k| k.iter().find(|p| p.is(src, context, kept)).cloned());
    if let Some(p) = there {
        return Ok((p, params));
    }
    let program = Rc::new(match kept {
        true => compile_kept(src, context)?,
        false => compile(src, context)?,
    });
    if src.len() <= ONE {
        run::KNOWN.with_borrow_mut(|k| {
            k.push_back(program.clone());
            while k.iter().map(|p| p.len()).sum::<usize>() > KEPT || k.len() > 256 {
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

/// What a script said when it failed, for the tests: the error it threw, or what stopped it.
#[cfg(test)]
pub fn said(e: &EsError) -> String {
    let cause = e.extra.iter().find(|(k, _)| k == "caused_by").map(|(_, c)| c);
    match cause {
        Some(c) => format!(
            "{}: {}: {}",
            e.reason,
            c["type"].as_str().unwrap_or(""),
            c["reason"].as_str().unwrap_or("")
        ),
        None => e.reason.clone(),
    }
}

/// (a script that may name what the tests need)
#[cfg(test)]
pub fn tried(src: &str) -> EsResult<Program> {
    compile(src, &context::ANY)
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
        let p = tried(src).unwrap_or_else(|e| panic!("{src}: {}", said(&e)));
        p.run(vec![("ctx", c.clone()), ("params", V::params(&params))])
            .unwrap_or_else(|e| panic!("{src}: {}", said(&e)));
        c.to_json()
    }

    /// What a run may hold is what counts, not the texts it replaced on the way.
    #[test]
    fn a_text_grows_piece_by_piece() {
        let piece = "x".repeat(50);
        for src in [
            "String s = ''; for (int i = 0; i < 8000; i++) { s += params.p; } return s.length()",
            "String s = ''; for (int i = 0; i < 8000; i++) { s = s + params.p; } return s.length()",
            "def s = ''; for (int i = 0; i < 8000; i++) { s += params.p; } return s.length()",
            "def m = ['s': '']; for (int i = 0; i < 8000; i++) { m.s += params.p; } return m.s.length()",
        ] {
            let p = tried(src).unwrap();
            let n = p.run(vec![("params", V::params(&json!({"p": piece})))]);
            assert_eq!(
                n.unwrap_or_else(|e| panic!("{src}: {}", said(&e))).to_json(),
                json!(400_000)
            );
        }
        // (texts that stay are counted all the same)
        let src = "def l = []; String s = params.p; while (s.length() < 1000000) { s += s; } \
                   for (int i = 0; i < 1000; i++) { s += 'x'; l.add(s); } return l.size()";
        let p = tried(src).unwrap();
        let e = p.run(vec![("params", V::params(&json!({"p": piece})))]).unwrap_err();
        assert!(said(&e).contains("makes more than"), "{}", said(&e));
    }

    /// Whole numbers go round at the size of their type, as in Java.
    #[test]
    fn whole_numbers_have_the_size_of_their_type() {
        for (src, want) in [
            ("return Integer.MAX_VALUE + 1", json!(-2147483648i64)),
            ("return (int) 3000000000L", json!(-1294967296i64)),
            ("return (byte) 300", json!(44)),
            ("return (short) 70000", json!(4464)),
            ("return (int) 3.9e9", json!(2147483647)),
            ("return Long.MAX_VALUE + 1", json!(i64::MIN)),
            (
                "int h = 0; for (int c = 0; c < 9; c++) { h = 31 * h + c + 97; } return h",
                { json!((0..9i32).fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(c + 97))) },
            ),
        ] {
            let got = tried(src).unwrap().run(vec![]).unwrap();
            assert_eq!(got.to_json(), want, "{src}");
        }
    }

    /// An order that contradicts itself, or cannot be told, is no reason to panic.
    #[test]
    fn lists_with_what_has_no_order_are_sorted() {
        let src = "def l = []; for (int i = 0; i < 200; i++) { l.add(i % 3 == 0 ? Double.NaN : (double) ((i * 37) % 101)); } \
                   l.sort(null); int n = 0; for (int i = 0; i < 199; i++) { if (l[i] > l[i + 1]) { n++; } } \
                   int last = 0; for (int i = 133; i < 200; i++) { if (Double.isNaN(l[i])) { last++; } } return [n, last]";
        assert_eq!(tried(src).unwrap().run(vec![]).unwrap().to_json(), json!([0, 67]));
        let mixed =
            "def l = []; for (int i = 0; i < 200; i++) { l.add(i % 2 == 0 ? (def) i : (def) ('' + i)); } l.sort(null)";
        assert!(tried(mixed).unwrap().run(vec![]).is_err());
        let any = "def l = []; for (int i = 0; i < 200; i++) { l.add(i); } l.sort((a, b) -> 1); return l.size()";
        assert_eq!(tried(any).unwrap().run(vec![]).unwrap().to_json(), json!(200));
    }

    /// The documents of a request share the parameters, and what a run leaves in them (Elasticsearch 9.5.7 gave these
    /// numbers for `_update_by_query` and `_reindex`, also over several pages).
    #[test]
    fn updates_share_their_parameters() {
        let def = json!({"source": "params.l.add(1); ctx._source.n = params.l.size(); \
            params.m.k = (params.m.k == null ? 0 : params.m.k) + 1; ctx._source.k = params.m.k",
            "params": {"l": [], "m": {}}});
        let seen = |u: &Updates| {
            let (out, _) = u.run(json!({}), &[], "index").unwrap();
            let Outcome::Index(src) = out else { panic!("{out:?}") };
            src
        };
        let u = Updates::new(&def, &context::UPDATE_BY_QUERY).unwrap();
        for i in 1..5 {
            assert_eq!(seen(&u), json!({"n": i, "k": i}));
        }
        // (the map itself cannot be changed; a script stored by an older version may, for one document)
        let mut def = json!({"source": "params.x = (params.x == null ? 0 : params.x) + 1; ctx._source.x = params.x"});
        let u = Updates::new(&def, &context::UPDATE_BY_QUERY).unwrap();
        assert!(u.run(json!({}), &[], "index").is_err());
        def[STORED] = json!(true);
        let u = Updates::new(&def, &context::UPDATE_BY_QUERY).unwrap();
        assert_eq!((seen(&u), seen(&u)), (json!({"x": 1}), json!({"x": 1})));
    }

    #[test]
    fn audit_limits() {
        // long left-deep chains are refused at compile time
        let chain = format!("1{}", "+1".repeat(5000));
        assert!(tried(&chain).is_err());
        let fields = format!("x{}", ".a".repeat(5000));
        assert!(tried(&fields).is_err());
        // a list that contains itself is refused, not recursed into forever
        let ctx = V::from_json(&json!({}));
        let p = tried("def l = new ArrayList(); l.add(l); ctx.l = l; return l == l").unwrap();
        assert!(p.run(vec![("ctx", ctx)]).is_err());
        // doubling a string fails instead of exhausting memory
        let p = tried("String s = 'x'; for (int i = 0; i < 40; i++) { s = s + s; } return s.length()").unwrap();
        assert!(p.run(vec![]).is_err());
        let p = tried("def l = [1]; for (int i = 0; i < 40; i++) { l.addAll(l); } return l.size()").unwrap();
        assert!(p.run(vec![]).is_err());
        assert!(tried("def l = [1]; return l.contains()").unwrap().run(vec![]).is_err());
    }

    fn value(src: &str) -> J {
        tried(src).unwrap().run(vec![]).unwrap().to_json()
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
        assert_eq!(value("List l = [3, 1, 2]; l.sort(null); return l"), json!([1, 2, 3]));
        assert_eq!(
            value("def m = ['a': 1]; m.b = 2; def keys = []; for (k in m.keySet()) { keys.add(k) } return keys"),
            json!(["a", "b"])
        );
        assert_eq!(value("'a,b,c'.splitOnToken(',').length"), json!(3));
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
            assert!(tried(bad).and_then(|p| p.run(vec![])).is_err(), "{bad}");
        }
        let runtime = |src: &str| {
            tried(src)
                .and_then(|p| p.run(vec![]))
                .map_err(|e| said(&e))
                .unwrap_err()
        };
        assert!(runtime("undefined + 1").contains("cannot resolve symbol [undefined]"));
        assert!(runtime("def l = []; l[0]").contains("out of bounds"));
        assert!(runtime("1 / 0").contains("by zero"));
        assert!(runtime("def x = null; x.size()").contains("from a null def reference"));
        assert!(runtime("while (true) { }").contains("no paths escape"));
        assert!(runtime("int i = 0; while (i == 0) { }").contains("maximum number of statements"));
        assert!(runtime("'a'.frobnicate()").contains("frobnicate/0] not found"));
    }
}

#[test]
fn work_inside_one_step_counts() {
    let run = |src: &str| tried(src).and_then(|p| p.run(vec![]));
    let t = std::time::Instant::now();
    for src in [
        "def l = [1]; for (int i = 0; i < 18; i++) { l.addAll(l) } for (int i = 0; i < 900000; i++) { l.contains(-1) } return 1",
        "def l = [1]; for (int i = 0; i < 18; i++) { l.addAll(l) } def k = [l, l, l, l, l, l, l, l]; def m = []; m.addAll(l); for (int i = 0; i < 900000; i++) { k.contains(m) } return 1",
        "def l = [1]; for (int i = 0; i < 18; i++) { l.addAll(l) } for (int i = 0; i < 900000; i++) { l.sort(null) } return 1",
        "def s = 'x'; for (int i = 0; i < 20; i++) { s += s } for (int i = 0; i < 900000; i++) { s.indexOf('y') } return 1",
        "def l = [1]; for (int i = 0; i < 12; i++) { l.addAll(l) } for (int i = 0; i < 900000; i++) { for (x in l) { if (x == 1) { break } } } return 1",
        "def l = [1]; for (int i = 0; i < 18; i++) { l.addAll(l) } for (int i = 0; i < 900000; i++) { l.any(x -> true) } return 1",
    ] {
        let e = run(src).expect_err(src);
        assert!(said(&e).contains("maximum number of statements"), "{src}: {}", said(&e));
    }
    assert!(t.elapsed().as_secs() < 60, "{:?}", t.elapsed());
    let e = run("def l = [1]; for (int i = 0; i < 18; i++) { l.addAll(l) } for (int i = 0; i < 900000; i++) { def k = new ArrayList(l) } return 1");
    assert!(said(&e.unwrap_err()).contains("bytes of values"));
    // (what the caller holds counts, whatever the variable is by then)
    let p =
        tried("String s = 'xxxxxxxxxxxxxxxx'; for (int i = 0; i < 19; i++) { s = s + s } state.l.add(s); state = [:]")
            .unwrap();
    let l = V::from_json(&serde_json::json!({"l": []}));
    let n = (0..100)
        .take_while(|_| p.run(vec![("state", l.clone())]).is_ok())
        .count();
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
    let lambdas = (0..40).fold("true".to_string(), |x, i| format!("l.any(x{i} -> {x})"));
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
            let p = tried(&s).unwrap_or_else(|e| panic!("{}: {}", said(&e), &s[..200]));
            p.run(vec![]).map(|v| v.to_json()).map_err(|e| e.reason)
        });
        // (an answer or an error: a stack that ends ends the process)
        println!("{:?}", t.join().expect("no panic"));
    }
}
