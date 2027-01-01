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
pub(crate) mod frozen;
mod held;
#[cfg(test)]
mod hold;
mod host;
mod ir;
mod lex;
mod lib;

mod misc;
mod num;
mod numerals;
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
pub use held::{Holds, Kind, Known, Shared, Watch};
pub(crate) use host::{decayed, origin};
pub use host::{of_field, point_of, vector_value};
pub use num::float_text;
pub use run::Room;
pub use run::{compile, compile_kept, DocReads, Name, Program};
pub use table::{Key, Order, Table};
pub use time::Time;

/// Statements a script may execute (the loop counter of Painless, applied to the whole script).
const MAX_STEPS: u64 = 1_000_000;
/// How the error of a script that reached it begins.
const ENDLESS: &str = "The maximum number of statements that can be executed in a loop has been reached.";

/// Whether a script failed because it went on for too long.
pub fn is_endless(e: &EsError) -> bool {
    e.reason.contains(ENDLESS) || e.extra.iter().any(|(_, v)| v.to_string().contains(ENDLESS))
}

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
    of: Option<Known<Table<V>>>,
    /// it takes no other value
    fixed: bool,
}

impl Pair {
    pub fn alone(key: V, value: V) -> V {
        V::Entry(Shared::new(Pair {
            key,
            value,
            ..Pair::default()
        }))
    }

    /// One that only tells what was in a map (`firstEntry()`).
    pub fn told(key: V, value: V) -> V {
        V::Entry(Shared::new(Pair {
            key,
            value,
            fixed: true,
            ..Pair::default()
        }))
    }

    /// Its value: that of the map, as long as the key is there.
    pub fn now(&self) -> V {
        let map = self.of.as_ref().and_then(Known::there);
        let there = map.and_then(|m| {
            let k = self.key.key().ok()?;
            let m = m.try_borrow()?;
            m.at(&k).cloned()
        });
        there.unwrap_or_else(|| self.value.clone())
    }

    fn of(map: &Shared<Table<V>>, key: V, value: V) -> V {
        V::Entry(Shared::new(Pair {
            key,
            value,
            of: Some(map.known()),
            fixed: false,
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
    /// The value at a place there is.
    fn at(&self, i: usize) -> EsResult<V> {
        self.0 .0.check(self.1)?;
        Ok(self.looked_at(i))
    }
    /// The same after [`Row::check`].
    fn looked_at(&self, i: usize) -> V {
        let v = self.0 .0.value(self.1, i);
        if self.2 != Read::Field {
            return v;
        }
        // (a field gives its values as it has them, `doc` as `long` and `double`)
        match (self.0 .0.classes(self.1).1.rsplit('.').next(), v) {
            (Some("IntegerDocValuesField"), V::Int(n)) => V::I32(n as i32),
            (Some("ShortDocValuesField"), V::Int(n)) => V::I16(n as i16),
            (Some("ByteDocValuesField"), V::Int(n)) => V::I8(n as i8),
            (Some("FloatDocValuesField" | "HalfFloatDocValuesField"), V::Num(x)) => V::F32(x as f32),
            (_, v) => v,
        }
    }
    pub fn list(&self) -> EsResult<Vec<V>> {
        if self.len() > 0 {
            self.0 .0.check(self.1)?;
        }
        Ok(self.all())
    }
    /// [`Vals::list`] of values that were looked at.
    fn all(&self) -> Vec<V> {
        (0..self.len()).map(|i| self.looked_at(i)).collect()
    }
    fn first(&self) -> EsResult<V> {
        match self.len() {
            0 => Err(no_value()),
            _ => self.at(0),
        }
    }
}

fn no_value() -> EsError {
    thrown("illegal_state_exception", "A document doesn't have a value for a field! Use doc[<field>].size()==0 to check if a document is missing a field!")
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

    /// (as `RandomSupport.boundedNextInt` does it)
    fn int_between(&self, from: i32, to: i32) -> i32 {
        let mut r = self.next(32);
        let n = to.wrapping_sub(from);
        let m = n.wrapping_sub(1);
        if n & m == 0 {
            return (r & m).wrapping_add(from);
        }
        if n > 0 {
            loop {
                let u = (r as u32 >> 1) as i32;
                r = u % n;
                if u.wrapping_add(m).wrapping_sub(r) >= 0 {
                    return r.wrapping_add(from);
                }
                r = self.next(32);
            }
        }
        while r < from || r >= to {
            r = self.next(32);
        }
        r
    }

    fn long_between(&self, from: i64, to: i64) -> i64 {
        let mut r = self.long();
        let n = to.wrapping_sub(from);
        let m = n.wrapping_sub(1);
        if n & m == 0 {
            return (r & m).wrapping_add(from);
        }
        if n > 0 {
            loop {
                let u = (r as u64 >> 1) as i64;
                r = u % n;
                if u.wrapping_add(m).wrapping_sub(r) >= 0 {
                    return r.wrapping_add(from);
                }
                r = self.long();
            }
        }
        while r < from || r >= to {
            r = self.long();
        }
        r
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

    /// [`V::from_json`] for a value that the script asks for: it counts as what the script makes.
    fn read_json(j: &J) -> EsResult<V> {
        Ok(match j {
            J::String(s) => {
                made(STR + s.len());
                V::from_json(j)
            }
            J::Array(a) => {
                copied(a.len())?;
                V::list(a.iter().map(V::read_json).collect::<EsResult<_>>()?)
            }
            J::Object(o) => {
                copied(o.iter().map(|(k, _)| 5 + k.len() / PIECE).sum())?;
                let all = o.iter().map(|(k, v)| Ok((k.as_str().into(), V::read_json(v)?)));
                V::map(all.collect::<EsResult<_>>()?)
            }
            j => V::from_json(j),
        })
    }

    /// What a map has for a name.
    pub fn entry(&self, name: &str) -> Option<V> {
        match self {
            V::Map(m) => m.borrow().get(name).cloned(),
            _ => None,
        }
    }

    /// Gives a map, which no script works on now, what it has for a name.
    pub fn set_entry(&self, name: &str, v: Option<V>) {
        let V::Map(m) = self else { return };
        match v {
            Some(v) => drop(m.inside().map(|mut m| m.insert(name, v))),
            None => drop(m.inside().map(|mut m| m.remove(&name.into()))),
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
        self.check_for(bytes, true)
    }

    /// The same for JSON, or for the text of `toString`, which everything has.
    fn check_for(&self, bytes: usize, json: bool) -> EsResult<()> {
        let mut left = Left {
            limit: bytes,
            bytes,
            tree: tree_of(bytes),
            json,
        };
        self.check_in(0, &mut left)?;
        // (what is about to be made is not in the memory of the process yet)
        if tree_of(bytes) - left.tree > LOOK {
            crate::memgov::check_search("script")?;
        }
        Ok(())
    }

    /// `deep`: how many values it is in. (The work is counted, not limited: callers look at values after a run too.)
    fn check_in(&self, deep: usize, left: &mut Left) -> EsResult<()> {
        const NODE: usize = std::mem::size_of::<J>();
        if self.is_container() {
            stack()?;
            left.fits(deep)?;
        }
        let within = deep + 1;
        work(1);
        match self {
            V::Null | V::Bool(_) | V::Int(_) | V::Big(_) | V::Num(_) | V::Time(_) => Ok(()),
            V::I32(_) | V::I16(_) | V::I8(_) | V::F32(_) | V::Char(_) => Ok(()),
            V::Str(s) => {
                work(s.len() / PIECE);
                left.spend(printed(s), s.len())
            }
            // (its text is that of its class)
            V::Arr(..) if !left.json => left.spend(64, NODE),
            V::List(l) | V::Arr(l, _) => {
                let l = l.borrow();
                left.spend(l.len() + 2, l.len() * NODE)?;
                l.iter().try_for_each(|x| x.check_in(within, left))
            }
            V::Map(m) => m.borrow().all().try_for_each(|(k, v)| {
                left.key(k, within, 2 * NODE)?;
                v.check_in(within, left)
            }),
            V::Set(s) => {
                let s = s.borrow();
                work(s.len() / PIECE);
                left.spend(s.len() + 2, 0)?;
                let all = s.all().try_for_each(|(k, ())| left.key(k, within, NODE));
                all
            }
            V::View(m, part) => m.borrow().all().try_for_each(|(k, v)| {
                left.key(k, within, 2 * NODE)?;
                match part {
                    Part::Keys => Ok(()),
                    _ => v.check_in(within, left),
                }
            }),
            V::Entry(e) => {
                left.spend(20, 4 * NODE)?;
                let e = e.borrow();
                e.key.check_in(within, left)?;
                e.now().check_in(within, left)
            }
            V::Vals(d) if left.json || d.2 == Read::Doc => {
                left.spend(d.len() + 2, d.len() * NODE)?;
                (0..d.len()).try_for_each(|i| d.at(i)?.check_in(within, left))
            }
            V::Obj(o) if !left.json || o.borrow().printable() => {
                let o = o.borrow();
                let n = o.long();
                work(n / PIECE);
                left.spend(n, NODE + n)?;
                match &*o {
                    misc::Obj::Optional(_, Some(v)) => v.check_in(within, left),
                    _ => Ok(()),
                }
            }
            V::Rng(_) | V::Doc(_) | V::Fn(_) | V::Vals(_) if !left.json => left.spend(128, NODE),
            V::Rng(_) | V::Doc(_) | V::Fn(_) | V::Obj(_) | V::Vals(_) => Err(thrown(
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
        self.descend();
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
            V::Arr(l, t) if t.item().prim() == Some(types::Prim::Byte) => {
                let l = l.borrow();
                let bytes: Vec<u8> = l.iter().map(|v| num::int(v).unwrap_or(0) as u8).collect();
                J::String(crate::auth::base64_encode(&bytes))
            }
            V::List(l) | V::Arr(l, _) => J::Array(l.borrow().iter().map(V::json).collect()),
            V::View(..) => J::Array(self.viewed().iter().map(V::json).collect()),
            V::Map(m) => J::Object(m.borrow().iter().map(|(k, v)| (key_text(k), v.json())).collect()),
            V::Set(s) => J::Array(s.borrow().keys().map(|k| V::from_key(k).json()).collect()),
            V::Entry(e) => J::Object(Map::from_iter([(
                e.borrow().key.text().unwrap_or_default(),
                e.borrow().now().json(),
            )])),
            V::Vals(d) => J::Array(d.all().iter().map(V::json).collect()),
            V::Time(t) => J::String(t.printed()),
        }
    }

    /// Before a function that gives no error goes from a value to those in it, however deep they are: where there is no
    /// stack for that, the script ends (see [`crate::memgov::raise`]). Those that give one ask [`stack`].
    #[inline]
    fn descend(&self) {
        if self.is_container() {
            must(stack());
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
                k.opened(m.len());
                let mut t = Table::hashed();
                for (k, v) in m.iter() {
                    t.insert(k.clone(), V::from_key(v));
                }
                V::map(t)
            }
            Key::Set(s) => {
                k.opened(s.len());
                let mut t = Table::hashed();
                for k in s.iter() {
                    t.insert(k.clone(), ());
                }
                V::set(t)
            }
            Key::Entry(e) => {
                k.opened(2);
                Pair::alone(V::from_key(&e[0]), V::from_key(&e[1]))
            }
            Key::Obj(o) => V::Obj(o.clone()),
            Key::Big(u) => V::Big(*u),
            Key::Num(x) => V::Num(f64::from_bits(*x)),
            Key::Str(s) => V::Str(s.clone()),
            Key::Time(t) => V::Time(t.clone()),
            Key::List(l) => {
                k.opened(l.len());
                V::list(l.iter().map(V::from_key).collect())
            }
        }
    }

    /// The value as a key of a map or an element of a set.
    fn key(&self) -> EsResult<Key> {
        let all = |l: &[V]| -> EsResult<Key> {
            stack()?;
            copied(l.len())?;
            Key::list(l.iter().map(V::key).collect::<EsResult<_>>()?).fits()
        };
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
            V::Str(s) => {
                // (its hash is of the whole text, and one text may be in a list a million times)
                work_checked(1 + s.len() / PIECE)?;
                Key::Str(s.clone())
            }
            V::Time(t) => Key::Time(t.clone()),
            V::List(l) => all(&l.borrow())?,
            V::Vals(d) => all(&d.list()?)?,
            V::Map(m) => {
                stack()?;
                copied_map(&m.borrow())?;
                let m = m.borrow();
                let all = m.as_they_came().map(|(k, v)| Ok((k.clone(), v.key()?)));
                Key::map(all.collect::<EsResult<_>>()?).fits()?
            }
            V::Set(s) => {
                copied_map(&s.borrow())?;
                Key::set(s.borrow().as_they_came().map(|(k, _)| k.clone()).collect()).fits()?
            }
            V::Obj(o) if o.borrow().is_value() => Key::Obj(o.clone()),
            V::Entry(e) => {
                let e = e.borrow();
                {
                    stack()?;
                    copied(2)?;
                    Key::entry(e.key.key()?, e.now().key()?).fits()?
                }
            }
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
                // (a queue is kept in the order of what compares its elements)
                l.borrow().clone()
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
            V::Vals(d) => {
                work_checked(d.len())?;
                d.list()?
            }
            V::Obj(o) => match &*o.borrow() {
                misc::Obj::Vector(v, _) => v.iter().map(|x| V::F32(*x)).collect(),
                _ => return Ok(None),
            },
            _ => return Ok(None),
        }))
    }

    /// How many are in one that is a collection or an array.
    fn count(&self) -> usize {
        match self {
            V::List(l) | V::Arr(l, _) => l.borrow().len(),
            V::Set(s) => s.borrow().len(),
            V::View(m, _) => m.borrow().len(),
            V::Vals(d) => d.len(),
            _ => 0,
        }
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
        made(o.size());
        V::Obj(Shared::new(o))
    }

    fn fun(f: call::Fun) -> V {
        V::Fn(Shared::new(f))
    }

    /// Whether it may hold others, and so be as deep as a script makes it.
    fn is_container(&self) -> bool {
        match self {
            V::List(_) | V::Map(_) | V::Entry(_) | V::View(..) | V::Arr(..) | V::Fn(_) => true,
            V::Obj(o) => o.try_borrow().is_none_or(|o| o.holds()),
            // (what is in a set is a copy: see [`Key`])
            V::Set(_) | V::Vals(_) | V::Doc(_) | V::Rng(_) | V::Time(_) | V::Str(_) | V::Null | V::Bool(_) => false,
            V::Int(_) | V::Big(_) | V::Num(_) | V::I32(_) | V::I16(_) | V::I8(_) | V::F32(_) | V::Char(_) => false,
        }
    }

    /// The document of a condition: neither it nor anything in it can be changed.
    pub fn sealed(self) -> V {
        let mut todo = vec![self.clone()];
        let mut seen = rustc_hash::FxHashSet::default();
        while let Some(v) = todo.pop() {
            work(1);
            if v.home().is_some_and(|p| !seen.insert(p)) {
                continue;
            }
            match &v {
                V::List(l) => drop(l.clone().of_kind(Kind::Ingest)),
                V::Map(m) => drop(m.clone().of_kind(Kind::Ingest)),
                _ => {}
            }
            v.inner(|x| todo.push(x.clone()));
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
            V::Fn(f) => f.ptr(),
            _ => return None,
        })
    }

    /// Shows `f` the lists and maps directly in it, and sets (which hold nothing).
    fn inner(&self, mut f: impl FnMut(&V)) {
        let mut f = |v: &V| {
            if matches!(v, V::Set(_)) || v.is_container() {
                f(v)
            }
        };
        match self {
            V::List(l) => {
                l.borrow().iter().for_each(&mut f);
                l.by().iter().for_each(f);
            }
            V::Arr(l, _) => l.borrow().iter().for_each(f),
            V::Map(m) | V::View(m, _) => m.borrow().all().for_each(|(_, v)| f(v)),
            V::Entry(e) => {
                let e = e.borrow();
                [&e.key, &e.value].into_iter().for_each(f)
            }
            V::Fn(x) => x.borrow().inner(&mut f),
            // (one that is being changed: see [`V::at_work`])
            V::Obj(o) => o.try_borrow().iter().for_each(|o| o.inner(&mut f)),
            _ => debug_assert!(!self.is_container()),
        }
    }

    /// An object that is being changed, or an iterator that is asked for the next one just now.
    fn at_work(&self) -> bool {
        match self {
            V::Obj(o) => o
                .try_borrow()
                .is_none_or(|o| matches!(&*o, misc::Obj::Iter(coll::Iter::AtWork))),
            _ => false,
        }
    }

    /// Whether one variable has it and the call under way (`var`: it is of a variable), and nothing else.
    fn alone(&self, var: bool) -> bool {
        var && self.holders() == 2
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
            V::Map(m) if m.kind() == Kind::Point => POINT,
            V::Map(m) => match (m.kind(), m.borrow().order()) {
                (Kind::Fixed, _) => "java.util.Collections$UnmodifiableMap",
                (Kind::Hashtable, _) => "java.util.Hashtable",
                (Kind::IdentityMap, _) => "java.util.IdentityHashMap",
                (_, Order::Hash(_)) => "java.util.HashMap",
                (_, Order::Sorted | Order::Reversed) => "java.util.TreeMap",
                (_, Order::Put) => "java.util.LinkedHashMap",
            },
            V::Set(m) => match (m.kind(), m.borrow().order()) {
                (Kind::Fixed, _) => "java.util.Collections$UnmodifiableSet",
                (_, Order::Hash(_)) => "java.util.HashSet",
                (_, Order::Sorted | Order::Reversed) => "java.util.TreeSet",
                (_, Order::Put) => "java.util.LinkedHashSet",
            },
            V::View(m, part) => match (m.borrow().order(), part) {
                (Order::Sorted | Order::Reversed, Part::Keys) => "java.util.TreeMap$KeySet",
                (Order::Sorted | Order::Reversed, Part::Values) => "java.util.TreeMap$Values",
                (Order::Sorted | Order::Reversed, Part::Entries) => "java.util.TreeMap$EntrySet",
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
            V::Obj(o) if !o.borrow().holds() => o.borrow().text()?,
            V::Arr(..) | V::Fn(_) => format!("{}@{:x}", self.array_name(), self.identity()),
            V::Vals(d) if d.2 != Read::Doc => format!("{}@{:x}", self.class_name(), self.identity()),
            V::List(_) | V::Map(_) | V::Set(_) | V::Entry(_) | V::Vals(_) | V::View(..) | V::Obj(_) => {
                self.check_for(MAX_STRING_LEN, false)?;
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
        self.descend();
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
            V::Vals(d) if d.2 == Read::Doc => list(&d.all(), out),
            V::Obj(o) => match &*o.borrow() {
                misc::Obj::Optional(_, Some(v)) => {
                    out.push_str(self.class_name().rsplit('.').next().unwrap_or_default());
                    out.push('[');
                    v.say(out);
                    out.push(']');
                }
                o => out.push_str(&must(o.text())),
            },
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
            V::Map(m) if m.kind() == Kind::Point => {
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
                e.borrow().now().say(out);
            }
            V::Str(s) => out.push_str(s),
            v => out.push_str(&must(v.text())),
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
        Key::Time(_) => 48,
        Key::Obj(o) => o.borrow().long(),
        k => k.nested().map_or(24, |n| n.text),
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

/// The `lat` and `lon` of a map.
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
    /// it is for JSON; else for a text
    json: bool,
}

impl Left {
    /// Whether a value may be in `deep` others. (Jackson writes no more; for a text there is the stack only.)
    fn fits(&self, deep: usize) -> EsResult<()> {
        match self.json && deep >= MAX_VALUE_DEPTH {
            true => Err(err(format!("value is nested deeper than [{MAX_VALUE_DEPTH}] levels"))),
            false => Ok(()),
        }
    }

    fn key(&mut self, k: &Key, deep: usize, node: usize) -> EsResult<()> {
        self.fits(deep + k.deep())?;
        self.spend(printed_key(k) + 2, node + k.text_len())
    }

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

/// The limits on the depth say how tall a script is; whether the stack of the thread holds that is looked at. Whoever goes
/// from a value to those in it asks here for each: so each visit counts, also of one that is empty or was visited before
/// (one that is in another twice, and this again in another twice... is small, but takes long to go over).
#[inline]
fn stack() -> EsResult<()> {
    work_checked(1)?;
    if stack_low() {
        return Err(fault::thrown(OVERFLOW, fault::NO_REASON));
    }
    Ok(())
}

/// The value, or the end of the script in a function that gives no error: see [`crate::memgov::raise`].
fn must<T>(r: EsResult<T>) -> T {
    r.unwrap_or_else(|e| crate::memgov::raise(e))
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

/// What the scripts of this thread count, from nothing for one that begins. One that is run for another (a runtime field
/// it reads) leaves that what it had, and nobody finds what one counted that is over.
struct Counted(u64, usize);

impl Counted {
    fn new() -> Counted {
        RUNS.set(RUNS.get() + 1);
        Counted(WORK.replace(0), MADE.replace((0, MADE.get().1)).0)
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        RUNS.set(RUNS.get() - 1);
        WORK.set(self.0);
        MADE.set((self.1, MADE.get().1));
    }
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
        // (the type both are brought to)
        (V::Big(_) | V::Int(_) | V::I32(_) | V::I16(_) | V::I8(_) | V::Char(_), V::F32(_))
        | (V::F32(_), V::Big(_) | V::Int(_) | V::I32(_) | V::I16(_) | V::I8(_) | V::Char(_)) => {
            return num::related(ir::Rel::Eq, ir::N::Float, a, b)
        }
        (V::Big(_), V::Num(_)) | (V::Num(_), V::Big(_)) => return Ok(as_f64(a) == as_f64(b)),
        (V::Big(_), _) | (_, V::Big(_)) => {}
        // (two of one class by `equals`)
        (V::Obj(_), _) | (_, V::Obj(_)) if a.java_name() != b.java_name() => {
            if let Some((a, b)) = num::brought(a, b)? {
                return equal(&a, &b);
            }
        }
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

/// `a.equals(b)`: an `Integer` is no `Long`. (The one place where values are compared with all that is in them.)
fn same(a: &V, b: &V) -> EsResult<bool> {
    work_checked(match (a, b) {
        (V::Str(x), V::Str(y)) if x.len() == y.len() => 1 + x.len() / PIECE,
        _ => 1,
    })?;
    if a.is_container() {
        stack()?;
    }
    let bits = |x: f64| if x.is_nan() { f64::NAN } else { x }.to_bits();
    let lists = |x: &[V], y: &[V]| -> EsResult<bool> {
        if x.len() != y.len() {
            return Ok(false);
        }
        for (x, y) in x.iter().zip(y) {
            if !same(x, y)? {
                return Ok(false);
            }
        }
        Ok(true)
    };
    // every key of the one, and the value there
    let maps = |x: &Table<V>, y: &Table<V>, values: bool| -> EsResult<bool> {
        if x.len() != y.len() {
            return Ok(false);
        }
        for (k, v) in x.all() {
            // (a name is read to find it, and compared with the one found)
            work_checked(1 + k.text_len() / PIECE)?;
            match y.at(k) {
                Some(w) if !values || same(v, w)? => {}
                _ => return Ok(false),
            }
        }
        Ok(true)
    };
    let keys = |x: &Table<V>, y: &Table<()>| {
        work(x.len());
        x.len() == y.len() && x.all().all(|(k, _)| y.at(k).is_some())
    };
    Ok(match (a, b) {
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
        (V::Entry(x), V::Entry(y)) if x.same(y) => true,
        (V::Time(x), V::Time(y)) => x == y,
        (V::Entry(x), V::Entry(y)) => {
            let (x, y) = (x.borrow(), y.borrow());
            same(&x.key, &y.key)? && same(&x.now(), &y.now())?
        }
        (V::Set(x), V::Set(y)) => {
            let (x, y) = (x.borrow(), y.borrow());
            work(x.len());
            x.len() == y.len() && x.all().all(|(k, _)| y.at(k).is_some())
        }
        // (the keys of a map are a set)
        (V::View(x, Part::Keys), V::Set(y)) | (V::Set(y), V::View(x, Part::Keys)) => keys(&x.borrow(), &y.borrow()),
        // (and its entries one of them)
        (V::View(x, Part::Entries), V::Set(y)) | (V::Set(y), V::View(x, Part::Entries)) => {
            let (x, y) = (x.borrow(), y.borrow());
            if x.len() != y.len() {
                return Ok(false);
            }
            for (k, v) in x.all() {
                work_checked(1)?;
                if y.at(&Key::entry(k.clone(), v.key()?)).is_none() {
                    return Ok(false);
                }
            }
            true
        }
        (V::View(x, p), V::View(y, q)) if p == q && x.same(y) => true,
        (V::View(x, p), V::View(y, q)) if p == q => {
            *p != Part::Values && maps(&x.borrow(), &y.borrow(), *p == Part::Entries)?
        }
        (V::Vals(x), V::Vals(y)) => lists(&x.list()?, &y.list()?)?,
        (V::Vals(x), V::List(y)) => lists(&x.list()?, &y.borrow())?,
        (V::List(x), V::Vals(y)) => lists(&x.borrow(), &y.list()?)?,
        (V::List(x), V::List(y)) => {
            let queues = |l: &Shared<Vec<V>>| matches!(l.kind(), Kind::ArrayDeque | Kind::Heap);
            !queues(x) && !queues(y) && lists(&x.borrow(), &y.borrow())?
        }
        (V::Map(x), V::Map(y)) => maps(&x.borrow(), &y.borrow(), true)?,
        (V::Obj(x), V::Obj(y)) if x.same(y) => true,
        (V::Obj(x), V::Obj(y)) => match (&*x.borrow(), &*y.borrow()) {
            (misc::Obj::Optional(a, x), misc::Obj::Optional(b, y)) => {
                a == b
                    && match (x, y) {
                        (Some(x), Some(y)) => same(x, y)?,
                        (None, None) => true,
                        _ => false,
                    }
            }
            (x, y) => x.equals(y),
        },
        (V::Big(x), V::Obj(y)) | (V::Obj(y), V::Big(x)) => y.borrow().equals(&misc::Obj::Whole(num::Whole::from(*x))),
        (V::Arr(x, _), V::Arr(y, _)) => x.same(y),
        (V::Fn(x), V::Fn(y)) => x.same(y),
        (V::Rng(x), V::Rng(y)) => Rc::ptr_eq(x, y),
        (V::Doc(x), V::Doc(y)) => Rc::ptr_eq(x, y),
        _ => false,
    })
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
    /// The scripts under way, one for the other.
    static RUNS: Cell<u32> = const { Cell::new(0) };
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

/// What is made for the work itself and goes with it: nothing the script has.
fn made_for_now(bytes: usize) -> EsResult<()> {
    MADE.with(|m| {
        let (large, all) = m.get();
        m.set((large, all.saturating_add(bytes)));
    });
    check_made()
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

/// [`grown`] for what may replace one that is there: a full one still takes that.
fn grown_unless(len: usize, what: &str, there: impl FnOnce() -> bool) -> EsResult<()> {
    match len >= limits().len && there() {
        true => Ok(()),
        false => grown(len, what),
    }
}

/// A text of `n` bytes about to be written by what cannot fail.
fn wrote(n: usize) {
    must(work_checked(1 + n / PIECE));
    made(n);
    must(check_made());
}

#[inline]
fn work(n: usize) {
    // (also what is done one by one, a value in another, is looked at: only so can it be stopped where there is no limit)
    let steps = WORK.with(|w| {
        let before = w.get();
        w.set(before.saturating_add(n as u64));
        w.get() / WORK_PER_STEP - before / WORK_PER_STEP
    });
    if steps > 0 {
        crate::util::paced(steps as usize);
    }
}

/// [`work`], or an error once a script may do no more. (Outside of a run nothing says where the work of one began: the
/// clock ends it.)
#[inline]
fn work_checked(n: usize) -> EsResult<()> {
    work(n);
    if WORK.with(|w| w.get()) / WORK_PER_STEP > limits().steps && RUNS.get() > 0 {
        return Err(thrown("painless_error", ENDLESS));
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
                work_checked(1)?;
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
                src @ J::Object(_) => {
                    crate::util::check_source(&src)?;
                    Outcome::Index(src)
                }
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

/// What [`crate::api::Server::script_def`] adds to a script it took from the stored ones, for the nodes that run it. (A
/// client has no such word: see [`from_client`].)
pub const STORED: &str = "__stored";

/// In a script of the filter of an alias: it reads the fields of the index, not what the request calls by their names
/// (`runtime_mappings`), which would let whoever searches say what the filter sees.
pub const OWN: &str = "__own";

/// `filter`, that of an alias, with [`OWN`] in its scripts.
pub fn of_the_index(filter: &J) -> J {
    fn mark(def: &mut J) {
        if let J::String(s) = def {
            *def = serde_json::json!({ "source": std::mem::take(s) });
        }
        if let Some(o) = def.as_object_mut() {
            o.insert(OWN.into(), true.into());
        }
    }
    fn walk(v: &mut J) {
        match v {
            J::Array(a) => a.iter_mut().for_each(walk),
            J::Object(o) => {
                for (k, v) in o {
                    // (a field may be called `script`: a query of this name has a script of this name in it)
                    match k.as_str() {
                        "minimum_should_match_script" => mark(v),
                        "script" | "script_score" if v.get("script").is_some() => {
                            mark(&mut v["script"]);
                            if let Some(q) = v.get_mut("query") {
                                walk(q);
                            }
                        }
                        _ => walk(v),
                    }
                }
            }
            _ => {}
        }
    }
    let mut filter = filter.clone();
    walk(&mut filter);
    filter
}

/// Whether the `params` of `o` are values for a script: `o` is one, or the body of a `scripted_metric`. (A field, an
/// aggregation or a sort may have that name too.)
pub fn has_params(o: &serde_json::Map<String, J>) -> bool {
    ["source", "inline", "id", "stored"]
        .iter()
        .any(|k| o.get(*k).is_some_and(J::is_string))
        || ["init_script", "map_script", "combine_script", "reduce_script"]
            .iter()
            .any(|k| o.contains_key(*k))
}

/// Refuses what only [`crate::api::Server::script_def`] says of a script, wherever in the part `v` of a request of a client
/// one is. (What is a script otherwise is looked at where it is read.)
/// (Nor are the queries the server makes for itself taken from one.)
pub fn from_client(v: &J) -> EsResult<()> {
    match v {
        J::Object(o) => o.iter().try_for_each(|(k, v)| {
            if k == "params" && has_params(o) {
                return Ok(());
            }
            let script = k == "script" || k.ends_with("_script");
            if script && (v.get(STORED).is_some() || v.get(OWN).is_some()) {
                shape(v)?;
            }
            if k.starts_with('_') {
                crate::query::not_own(k, v)?;
            }
            from_client(v)
        }),
        J::Array(a) => a.iter().try_for_each(from_client),
        _ => Ok(()),
    }
}

/// Whether a client may write a script so, in the words of Elasticsearch.
pub fn shape(def: &J) -> EsResult<()> {
    let J::Object(o) = def else { return Ok(()) };
    let mut said = false;
    for (k, v) in o {
        let fits = match k.as_str() {
            "source" | "inline" => v.is_string() || v.is_object(),
            "id" | "stored" | "lang" => v.is_string(),
            "params" | "options" => v.is_object(),
            _ => {
                let near =
                    crate::query::did_you_mean(k, &["source", "inline", "id", "stored", "lang", "params", "options"]);
                return Err(EsError::x_content(format!("[{{pos}}] [script] unknown field [{k}]{near}")).at_key(k));
            }
        };
        if !fits {
            let token = crate::vectors::token_name(v);
            let why = format!("[{{pos}}] [script] {k} doesn't support values of type: {token}");
            return Err(EsError::x_content(why).at_value(k));
        }
        if matches!(k.as_str(), "source" | "inline" | "id" | "stored") {
            if said {
                let why = EsError::illegal("must only use one of [source, id] when specifying a script");
                let mut e = EsError::x_content(format!("[{{pos}}] [script] failed to parse field [{k}]"));
                e.extra.push(("caused_by".into(), J::Object(why.cause())));
                return Err(e.at_value(k));
            }
            said = true;
        }
    }
    let options = o.get("options").and_then(J::as_object).filter(|o| !o.is_empty());
    let kept = o.contains_key("id") || o.contains_key("stored");
    if kept && o.contains_key("lang") {
        return Err(EsError::illegal("illegally specified <lang> for a stored script"));
    }
    if kept && options.is_some() {
        return Err(EsError::illegal(
            "field [options] cannot be specified using a stored script",
        ));
    }
    if options.is_some_and(|o| o.len() > 1 || !o.contains_key("content_type")) {
        let said = V::from_json(&o["options"]).text()?;
        return Err(EsError::illegal(format!("illegal compiler options [{said}] specified")));
    }
    // (such a source is a template)
    let kind = match (options, o.get("source").or(o.get("inline"))) {
        (Some(o), _) => o["content_type"].as_str().unwrap_or_default().to_string(),
        (None, Some(J::Object(_))) => "application/json;charset=utf-8".into(),
        _ => return Ok(()),
    };
    if o.get("lang").and_then(J::as_str).is_some_and(|l| l != "painless") {
        return Ok(());
    }
    let src = match o.get("source").or(o.get("inline")) {
        Some(J::String(s)) => s.clone(),
        v => v.map(J::to_string).unwrap_or_default(),
    };
    let mut e = EsError::new(
        400,
        "general_script_exception",
        format!("Failed to compile inline script [{src}] using lang [painless]"),
    );
    let why = format!("Unrecognized compile-time parameter(s): {{content_type={kind}}}");
    e.extra
        .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
    Err(e)
}

/// [`shape`] where Elasticsearch has read the request into a map before (`Script.parse(Object)`). `marked`: the script may
/// have [`STORED`] and [`OWN`], as what a client wrote was looked at before.
pub fn shape_in_map(def: &J, marked: bool) -> EsResult<()> {
    let mark = |k: &str| marked && (k == STORED || k == OWN);
    const KNOWN: [&str; 7] = ["source", "inline", "id", "stored", "lang", "params", "options"];
    let mut keys = def.as_object().into_iter().flat_map(|o| o.keys());
    match keys.find(|k| !KNOWN.contains(&k.as_str()) && !mark(k)) {
        Some(k) => Err(EsError::new(400, "parse_exception", format!("Unsupported field [{k}]"))),
        None => Ok(()),
    }
}

/// As [`parse`] or [`parsed_kept`], as the script is stored or not; the program is kept too.
pub fn parsed_for(def: &J, context: &'static Context) -> EsResult<(Rc<Program>, J)> {
    known(def, context, def.get(STORED).is_some())
}

/// [`parsed_for`] without the parameters, which may be many.
pub fn program_for(def: &J, context: &'static Context) -> EsResult<Rc<Program>> {
    program(source_of(def)?.0, context, def.get(STORED).is_some())
}

/// `{"source": "...", "params": {...}}` or a bare string: the program and its `params` map.
pub fn parse(def: &J, context: &'static Context) -> EsResult<(Program, J)> {
    let (src, params) = source_of(def)?;
    Ok((compile(src, context)?, given(params)))
}

/// As [`parse`], of a script that is stored: see [`compile_kept`]. The program is kept for the next time this thread
/// runs the script.
pub fn parsed_kept(def: &J, context: &'static Context) -> EsResult<(Rc<Program>, J)> {
    known(def, context, true)
}

fn known(def: &J, context: &'static Context, kept: bool) -> EsResult<(Rc<Program>, J)> {
    let (src, params) = source_of(def)?;
    Ok((program(src, context, kept)?, given(params)))
}

fn given(params: Option<&J>) -> J {
    params.cloned().unwrap_or_else(|| J::Object(Map::new()))
}

/// The program of a text: one this thread has, or a new one.
fn program(src: &str, context: &'static Context, kept: bool) -> EsResult<Rc<Program>> {
    /// The most bytes of scripts a thread keeps, and of one of them (a program takes some ten times as much).
    const KEPT: usize = 192 << 10;
    const ONE: usize = 64 << 10;
    let there = run::KNOWN.with_borrow(|k| k.iter().find(|p| p.is(src, context, kept)).cloned());
    if let Some(p) = there {
        return Ok(p);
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
    Ok(program)
}

fn source_of(def: &J) -> EsResult<(&str, Option<&J>)> {
    Ok(match def {
        J::String(s) => (s.as_str(), None),
        J::Object(o) => {
            if !o.contains_key(STORED) {
                shape(def)?;
            }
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
                o.get("params"),
            )
        }
        J::Array(_) | J::Null => {
            let token = crate::vectors::token_name(def);
            return Err(EsError::parsing(format!("Unknown key for a {token} in [script].")));
        }
        _ => {
            let why = "[{pos}] [script] Expected START_OBJECT but was: END_OBJECT";
            return Err(EsError::x_content(why).at_value("script"));
        }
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

    /// Two that have the same in them twice, a hundred levels deep, are more than anyone can go over: also where a script
    /// has no limit of steps, each way through them ends with the request.
    /// One in another twice, a hundred times over, takes no memory and is not deep: whatever goes over the values in a value
    /// ends by the limit of the script, or with the request where there is none.
    #[test]
    fn what_a_script_goes_over_ends_with_the_request() {
        use std::time::{Duration, Instant};
        let shapes = [
            ("1", "o = [o, o]"),
            ("[]", "o = [o, o]"),
            ("1", "o = new AbstractMap.SimpleEntry(o, o)"),
            ("1", "o = ['a': o, 'b': o]"),
            ("[:]", "o = ['a': o, 'b': o]"),
            ("[:]", "o = ['a': o, 'b': o].values()"),
            ("1", "o = Optional.of([o, o])"),
            ("new Object[]{}", "o = new Object[]{o, o}"),
            ("new Object[]{1}", "o = new Object[]{o, o}"),
            ("new int[0]", "o = new Object[]{o, o}"),
            ("[]", "o = new Object[]{[o, o]}"),
            ("[]", "o = new ArrayDeque([o, o])"),
        ];
        let ops = [
            "o.hashCode()",
            "o == q",
            "o.equals(q)",
            "[o].contains(q)",
            "[o].indexOf(q)",
            "Objects.equals(o, q)",
            "Objects.deepEquals(o, q)",
            "Objects.hashCode(o)",
            "Objects.hash(new Object[]{o})",
            "Arrays.deepHashCode(new Object[]{o})",
            "Arrays.deepEquals(new Object[]{o}, new Object[]{q})",
            "Arrays.deepToString(new Object[]{o})",
            "Collections.frequency([o], q)",
            "new HashSet().add(o)",
            "[:].containsKey(o)",
            "o.toString()",
            "String.valueOf(o)",
            "'' + o",
            "[1].add(o)",
            "q.equals(o) || [o, q].hashCode() == 1",
            "[o, q].stream().distinct().count()",
            "o",
        ];
        for (first, more) in shapes {
            for done in ops {
                let made = |x: &str| format!("o = {first}; for (int i = 0; i < 60; i++) {{ {more} }} {x}");
                let src = format!("def o; {} {} return {done}", made("def q = o;"), made(""));
                let p = tried(&src).unwrap();
                for wide in [false, true] {
                    let _wide = wide.then(|| widened(WIDE));
                    let t = Instant::now();
                    let end = t + Duration::from_millis(if wide { 30 } else { 60_000 });
                    let out = crate::util::finished_by(end, || p.run(vec![]).and_then(|v| v.checked_json()));
                    // (an array is equal to itself only, and has no text)
                    let ends = out.is_none() || t.elapsed().as_millis() < 5_000;
                    assert!(ends && t.elapsed().as_secs() < 20, "{src} {wide}: {:?}", t.elapsed());
                }
            }
        }
    }

    /// Much is done in one step with many entries, whatever the order they go in.
    #[test]
    fn what_goes_out_of_a_large_one_takes_as_long_as_it_is() {
        let t = std::time::Instant::now();
        let fill = "for (int i = 0; i < 100000; i++) { x.put(i, i) }";
        let set = "for (int i = 0; i < 100000; i++) { x.add(i) }";
        for class in ["HashMap", "LinkedHashMap", "TreeMap"] {
            for done in [
                "x.keySet().removeIf(y -> true)",
                "x.values().removeIf(y -> true)",
                "x.entrySet().removeIf(y -> true)",
                "x.keySet().removeIf(y -> y < 99999); if (x.size() != 1 || !x.containsKey(99999)) { return 0 } x.remove(99999)",
                "for (def i = x.keySet().iterator(); i.hasNext();) { i.next(); i.remove() } int z = 0",
                "for (def i = x.entrySet().iterator(); i.hasNext();) { i.next(); i.remove() } int z = 0",
                "for (int i = 0; i < 100000; i++) { x.remove(i) } int z = 0",
            ] {
                let v = value(&format!("def x = new {class}(); {fill} {done}; return x.isEmpty()"));
                assert_eq!(v, json!(true), "{class} {done}");
            }
        }
        for class in ["HashSet", "LinkedHashSet", "TreeSet"] {
            for done in [
                "x.removeIf(y -> true)",
                "def y = new ArrayList(x); x.removeAll(y)",
                "x.retainAll([-1])",
                "for (def i = x.iterator(); i.hasNext();) { i.next(); i.remove() } int z = 0",
            ] {
                let v = value(&format!("def x = new {class}(); {set} {done}; return x.isEmpty()"));
                assert_eq!(v, json!(true), "{class} {done}");
            }
        }
        let polled =
            "int n = 0; while (!x.isEmpty()) { if (x.pollFirst() != n++) { return false } } return n == 100000";
        assert_eq!(value(&format!("def x = new TreeSet(); {set} {polled}")), json!(true));
        let asked = "for (int i = 0; i < 100000; i++) { if (x.firstKey() != 0 || x.lastKey() != 99999) { return i } } \
                     return x.floorKey(100001) + x.ceilingKey(-5)";
        assert_eq!(value(&format!("def x = new TreeMap(); {fill} {asked}")), json!(99999));
        assert!(t.elapsed().as_secs() < 60, "{:?}", t.elapsed());
    }

    /// After some went, the others are as they came, and in the order of Java.
    #[test]
    fn what_stays_keeps_its_order() {
        for (class, wanted) in [
            ("LinkedHashMap", "{q=1, b=2, x=4, a=5, c=9, q2=7}"),
            // (a copy has a table of its own size)
            (
                "HashMap",
                "{q=1, a=5, q2=7, b=2, c=9, x=4}{x=4, q=1, a=5, q2=7, b=2, c=9}",
            ),
            ("TreeMap", "{a=5, b=2, c=9, q=1, q2=7, x=4}"),
        ] {
            let src = format!(
                "def m = new {class}(); m.put('q', 1); m.put('z', 0); m.put('b', 2); m.put('c', 3); m.put('x', 4); \
                 m.put('a', 5); m.remove('z'); m.remove('c'); m.put('c', 9); m.put('q2', 7); m.remove('none'); \
                 def n = new {class}(m); n.keySet().removeIf(k -> k == 'q9'); \
                 if (!m.equals(n) || m.hashCode() != n.hashCode()) {{ return 'copy' }} \
                 return m.toString() + n"
            );
            let src = src.replace("new TreeMap(m)", "new TreeMap(); n.putAll(m)");
            let wanted = match class {
                "HashMap" => wanted.to_string(),
                _ => wanted.repeat(2),
            };
            assert_eq!(value(&src), json!(wanted), "{class}");
        }
        // (against one that moves all that stays: any order of puts and removals)
        let mut rnd = 12345u64;
        let mut next = |n: u64| {
            rnd = rnd.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (rnd >> 33) % n
        };
        for order in [Order::Put, Order::Hash(16), Order::Sorted] {
            let mut t: Table<u64> = Table::new(order);
            let mut all: Vec<(i32, u64)> = Vec::new();
            for n in 0..4000 {
                let k = next(60) as i32;
                match next(if n % 1000 < 500 { 3 } else { 2 }) {
                    0 => {
                        let old = all.iter().position(|x| x.0 == k).map(|i| all.remove(i).1);
                        assert_eq!(t.remove(&Key::I32(k)), old);
                    }
                    _ => {
                        match all.iter_mut().find(|x| x.0 == k) {
                            Some(x) => x.1 = n,
                            None => all.push((k, n)),
                        }
                        t.insert(Key::I32(k), n);
                    }
                }
                if n % 97 == 0 {
                    t.retain(|k, _| *k != Key::I32(7));
                    all.retain(|x| x.0 != 7);
                }
                let mut wanted = all.clone();
                if order != Order::Put {
                    // (the places of so small numbers are their order, as the table has room for all)
                    wanted.sort_by_key(|x| if order == Order::Sorted { x.0 } else { 0 });
                }
                let there: Vec<(i32, u64)> = t
                    .iter()
                    .map(|(k, v)| (if let Key::I32(k) = k { *k } else { -1 }, *v))
                    .collect();
                match order {
                    Order::Hash(_) => {
                        let mut t = Table::new(t.order());
                        for (k, v) in &all {
                            t.insert(Key::I32(*k), *v);
                        }
                        assert!(there.iter().map(|x| Key::I32(x.0)).eq(t.keys().cloned()), "{n}");
                    }
                    _ => assert_eq!(there, wanted, "{n}"),
                }
            }
        }
    }

    /// What takes long is not counted everywhere; the time is seen all the same, before the next step.
    #[test]
    fn a_script_ends_with_its_time_whatever_it_calls() {
        use std::time::{Duration, Instant};
        let long = "String s = '\u{e9}'; for (int i = 0; i < 20; i++) { s += s }";
        for each in [
            "s.length()",
            "s.codePointCount(0, s.length())",
            "s.offsetByCodePoints(0, 1000000)",
            "s.equalsIgnoreCase(t)",
            "m.hashCode()",
            "k.hashCode()",
            "k.toString()",
            "tree.firstKey()",
            "tree.headMap(90000).size()",
            "r.nextBytes(b)",
            "s.isEmpty(); s.sha256()",
            "Character.codePointCount(s, 0, 5)",
            "m.containsKey(t)",
            "l.sort(null)",
        ] {
            let calls = vec![each; 50].join("; ");
            let src = format!(
                "{long} String t = s + ''; def m = [s: 1]; m.put(s, 2); def k = new HashSet(); k.add(s); def l = []; \
                 def tree = new TreeMap(); for (int i = 0; i < 100000; i++) {{ tree.put(i, i); l.add(-i) }} \
                 def b = new byte[1000000]; def r = new Random(1); for (int i = 0; i < 1000000; i++) {{ {calls} }} return 1"
            );
            let p = tried(&src).unwrap();
            let _wide = widened(WIDE);
            let t = Instant::now();
            let out = crate::util::finished_by(t + Duration::from_millis(1500), || p.run(vec![]));
            assert!(out.is_none_or(|r| r.is_err()), "{each}");
            assert!(t.elapsed().as_millis() < 4000, "{each}: {:?}", t.elapsed());
        }
        // (what is asked of a long text again and again takes no longer than of a short one)
        let t = Instant::now();
        for letter in ["x", "\u{e9}", "\u{1f600}"] {
            let src = format!(
                "String s = '{letter}'; for (int i = 0; i < 17; i++) {{ s += s }} int n = 0; \
                 for (int i = 0; i < s.length(); i++) {{ if (s.charAt(i) == s.charAt(0)) {{ n++ }} }} return n"
            );
            assert_eq!(value(&src), json!(1 << 17), "{letter}");
        }
        assert!(t.elapsed().as_secs() < 20, "{:?}", t.elapsed());
    }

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
