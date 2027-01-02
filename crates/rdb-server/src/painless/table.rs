//! The maps and sets of a script: their keys, and the order Java goes over them in.
use super::time::Time;
use crate::error::EsResult;
use rdb_common::btree::BTreeSet;
use std::cell::OnceCell;
use std::cmp::Ordering;
use std::hash::{BuildHasher, Hash, Hasher};
use std::rc::Rc;
use std::sync::OnceLock;

/// A key of a map or an element of a set.
#[derive(Clone, Debug)]
pub enum Key {
    Null,
    Bool(bool),
    /// a `Long`
    Int(i64),
    I32(i32),
    I16(i16),
    I8(i8),
    Char(u16),
    /// the bits of a float
    F32(u32),
    Big(u64),
    /// the bits of a double, as `Double.equals` compares them
    Num(u64),
    Str(Rc<str>),
    Time(Rc<Time>),
    /// a list as it was when it came in
    List(Rc<Nest<Vec<Key>>>),
    Map(Rc<Nest<Pairs>>),
    Set(Rc<Nest<Keys>>),
    /// an entry of a map: its key and its value
    Entry(Rc<Nest<[Key; 2]>>),
    /// what else is compared by what it is (and holds no other value)
    Obj(super::Shared<super::misc::Obj>),
}

type Hashed = foldhash::fast::RandomState;
pub type Pairs = indexmap::IndexMap<Key, Key, Hashed>;
pub type Keys = indexmap::IndexSet<Key, Hashed>;

/// A key with others in it. It cannot be changed, so what a walk through all of it would find is told once, when it is
/// made of them: a set that has another twice, which has a third one twice, is as much work as the three of them.
#[derive(Debug)]
pub struct Nest<T> {
    of: T,
    told: Told,
}

/// See [`Nest`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Told {
    /// how many are in each other, this one too
    pub deep: usize,
    /// the bytes of its text, or a few more
    pub text: usize,
    /// those of its keys if none was there twice
    size: usize,
    java: i32,
    hash: u64,
}

impl<T> std::ops::Deref for Nest<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.of
    }
}

impl Told {
    fn new(java: i32) -> Told {
        Told {
            deep: 1,
            text: 2,
            size: 0,
            java,
            hash: 0,
        }
    }

    fn with(&mut self, k: &Key) {
        self.deep = self.deep.max(1 + k.deep());
        self.text = self.text.saturating_add(2 + super::printed_key(k));
        self.size = self
            .size
            .saturating_add(std::mem::size_of::<Key>())
            .saturating_add(k.text_len());
    }
}

/// Values of a hash that nobody outside can tell, the same in the whole process.
fn hidden() -> &'static Hashed {
    static ALL: OnceLock<Hashed> = OnceLock::new();
    ALL.get_or_init(Hashed::default)
}

impl PartialEq for Key {
    /// (whole numbers and texts, which most keys are, are told without a call)
    #[inline]
    fn eq(&self, other: &Key) -> bool {
        match (self, other) {
            (Key::Int(a), Key::Int(b)) => a == b,
            (Key::Str(a), Key::Str(b)) => a == b,
            (a, b) => a.same(b),
        }
    }
}

impl Eq for Key {}

/// A `Long` to look for, without a key made of it.
#[derive(PartialEq, Eq)]
struct Long(i64);

impl Hash for Long {
    #[inline]
    fn hash<H: Hasher>(&self, h: &mut H) {
        h.write_i64(self.0)
    }
}

impl indexmap::Equivalent<Key> for Long {
    #[inline]
    fn equivalent(&self, k: &Key) -> bool {
        matches!(k, Key::Int(i) if *i == self.0)
    }
}

impl Hash for Key {
    fn hash<H: Hasher>(&self, h: &mut H) {
        match self {
            // (a text finds its key without one being made: see `Equivalent` below)
            Key::Str(s) => (**s).hash(h),
            Key::Null => h.write_u8(0),
            Key::Bool(b) => h.write_u8(1 + *b as u8),
            Key::Int(i) => h.write_i64(*i),
            Key::I32(i) => h.write_i32(*i),
            Key::I16(i) => h.write_i16(*i),
            Key::I8(i) => h.write_i8(*i),
            Key::Char(c) => h.write_u16(*c),
            Key::F32(b) => h.write_u32(*b),
            Key::Obj(o) => o.borrow().hash_into(h),
            Key::Big(u) | Key::Num(u) => h.write_u64(*u),
            Key::Time(t) => t.java_hash().hash(h),
            Key::List(_) | Key::Map(_) | Key::Set(_) | Key::Entry(_) => {
                h.write_u64(self.nested().map_or(0, |t| t.hash))
            }
        }
    }
}

impl indexmap::Equivalent<Key> for str {
    fn equivalent(&self, k: &Key) -> bool {
        matches!(k, Key::Str(s) if **s == *self)
    }
}

impl From<&str> for Key {
    fn from(s: &str) -> Key {
        Key::Str(Rc::from(s))
    }
}

/// `Long.hashCode`, of the bits of a double too.
fn long_hash(v: u64) -> i32 {
    (v ^ (v >> 32)) as i32
}

/// `String.hashCode`.
pub fn text_hash(s: &str) -> i32 {
    let step = |h: i32, c: u32| h.wrapping_mul(31).wrapping_add(c as i32);
    match s.is_ascii() {
        true => s.bytes().fold(0, |h, b| step(h, b as u32)),
        false => s.encode_utf16().fold(0, |h, u| step(h, u as u32)),
    }
}

impl Key {
    pub fn list(l: Vec<Key>) -> Key {
        let mut t = Told::new(1);
        let mut h = hidden().build_hasher();
        for k in &l {
            t.with(k);
            t.java = t.java.wrapping_mul(31).wrapping_add(k.java_hash());
            k.hash(&mut h);
        }
        t.hash = h.finish();
        Key::List(Rc::new(Nest { of: l, told: t }))
    }

    pub fn map(m: Pairs) -> Key {
        let mut t = Told::new(0);
        for (k, v) in &m {
            t.with(k);
            t.with(v);
            t.java = t.java.wrapping_add(k.java_hash() ^ v.java_hash());
            t.hash = t.hash.wrapping_add(hidden().hash_one((k, v)));
        }
        Key::Map(Rc::new(Nest { of: m, told: t }))
    }

    pub fn set(s: Keys) -> Key {
        let mut t = Told::new(0);
        for k in &s {
            t.with(k);
            t.java = t.java.wrapping_add(k.java_hash());
            t.hash = t.hash.wrapping_add(hidden().hash_one(k));
        }
        Key::Set(Rc::new(Nest { of: s, told: t }))
    }

    pub fn entry(k: Key, v: Key) -> Key {
        let mut t = Told::new(k.java_hash() ^ v.java_hash());
        t.with(&k);
        t.with(&v);
        // (a list of the same two has another)
        t.hash = hidden().hash_one((0u8, &k, &v));
        Key::Entry(Rc::new(Nest { of: [k, v], told: t }))
    }

    pub fn nested(&self) -> Option<&Told> {
        match self {
            Key::Entry(e) => Some(&e.told),
            Key::List(l) => Some(&l.told),
            Key::Map(m) => Some(&m.told),
            Key::Set(s) => Some(&s.told),
            Key::Null | Key::Bool(_) | Key::Int(_) | Key::I32(_) | Key::I16(_) | Key::I8(_) | Key::Char(_) => None,
            Key::F32(_) | Key::Big(_) | Key::Num(_) | Key::Str(_) | Key::Time(_) | Key::Obj(_) => None,
        }
    }

    /// How many keys are in each other.
    pub fn deep(&self) -> usize {
        self.nested().map_or(0, |t| t.deep)
    }

    /// The key, or an error if it is too deep: to compare it and to free it is a call in a call for each level.
    pub fn fits(self) -> EsResult<Key> {
        match self.deep() > super::MAX_VALUE_DEPTH {
            true => Err(super::thrown(super::OVERFLOW, super::fault::NO_REASON)),
            false => Ok(self),
        }
    }

    /// Before what is made of the `n` keys in it: values are not shared as these are.
    pub fn opened(&self, n: usize) {
        super::must(super::stack());
        super::must(super::copied(n));
    }

    #[inline(never)]
    fn same(&self, other: &Key) -> bool {
        // (many may have one hash)
        super::must(super::work_checked(1));
        if let (Some(a), Some(b)) = (self.nested(), other.nested()) {
            if a != b {
                return false;
            }
            super::must(super::stack());
        }
        match (self, other) {
            (Key::Null, Key::Null) => true,
            (Key::Bool(a), Key::Bool(b)) => a == b,
            (Key::Int(a), Key::Int(b)) => a == b,
            (Key::I32(a), Key::I32(b)) => a == b,
            (Key::I16(a), Key::I16(b)) => a == b,
            (Key::I8(a), Key::I8(b)) => a == b,
            (Key::Char(a), Key::Char(b)) => a == b,
            (Key::F32(a), Key::F32(b)) => a == b,
            (Key::Big(a), Key::Big(b)) | (Key::Num(a), Key::Num(b)) => a == b,
            (Key::Str(a), Key::Str(b)) => a == b,
            (Key::Time(a), Key::Time(b)) => a == b,
            (Key::List(a), Key::List(b)) => Rc::ptr_eq(a, b) || a.of == b.of,
            (Key::Map(a), Key::Map(b)) => Rc::ptr_eq(a, b) || a.of == b.of,
            (Key::Set(a), Key::Set(b)) => Rc::ptr_eq(a, b) || a.of == b.of,
            (Key::Entry(a), Key::Entry(b)) => Rc::ptr_eq(a, b) || a.of == b.of,
            (Key::Obj(a), Key::Obj(b)) => a == b,
            _ => false,
        }
    }

    /// `hashCode` of the value in Java.
    pub fn java_hash(&self) -> i32 {
        match self {
            Key::Null => 0,
            Key::Bool(b) => {
                if *b {
                    1231
                } else {
                    1237
                }
            }
            Key::Int(i) => long_hash(*i as u64),
            Key::I32(i) => *i,
            Key::I16(i) => *i as i32,
            Key::I8(i) => *i as i32,
            Key::Char(c) => *c as i32,
            Key::F32(b) => *b as i32,
            Key::Obj(o) => o.borrow().java_hash(),
            // (a BigInteger of two words)
            Key::Big(u) => (((u >> 32) as i32).wrapping_mul(31)).wrapping_add(*u as i32),
            Key::Num(bits) => long_hash(*bits),
            Key::Str(s) => text_hash(s),
            Key::Time(t) => t.java_hash(),
            Key::List(_) | Key::Map(_) | Key::Set(_) | Key::Entry(_) => self.nested().map_or(0, |t| t.java),
        }
    }

    /// Its text, as `String.valueOf` makes it.
    pub fn say(&self, out: &mut String) {
        use std::fmt::Write;
        match self {
            Key::Null => out.push_str("null"),
            Key::Bool(b) => drop(write!(out, "{b}")),
            Key::Int(i) => drop(write!(out, "{i}")),
            Key::I32(i) => drop(write!(out, "{i}")),
            Key::I16(i) => drop(write!(out, "{i}")),
            Key::I8(i) => drop(write!(out, "{i}")),
            Key::Char(c) => out.push_str(&String::from_utf16_lossy(&[*c])),
            Key::F32(b) => out.push_str(&super::num::float_text(f32::from_bits(*b))),
            Key::Map(_) | Key::Set(_) | Key::Obj(_) => super::V::from_key(self).say(out),
            Key::Big(u) => drop(write!(out, "{u}")),
            Key::Num(bits) => out.push_str(&crate::util_fmt::java_double_string(f64::from_bits(*bits))),
            Key::Str(s) => out.push_str(s),
            Key::Time(t) => out.push_str(&t.text()),
            Key::Entry(e) => {
                super::must(super::stack());
                e[0].say(out);
                out.push('=');
                e[1].say(out);
            }
            Key::List(l) => {
                super::must(super::stack());
                out.push('[');
                for (i, k) in l.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    k.say(out);
                }
                out.push(']');
            }
        }
    }

    /// The bytes of texts in it.
    pub fn text_len(&self) -> usize {
        match self {
            Key::Str(s) => s.len(),
            Key::List(_) | Key::Map(_) | Key::Set(_) | Key::Entry(_) => self.nested().map_or(0, |t| t.size),
            _ => 0,
        }
    }

    /// The order of a `TreeMap`. Keys of different types are not together in one ([`Table::takes`]); where they are all the
    /// same, as another node may say, they go by type: whatever comes, it is an order.
    pub fn natural(&self, other: &Key) -> Ordering {
        let rank = |k: &Key| match k {
            Key::Null => 0,
            Key::Bool(_) => 1,
            Key::I8(_) => 2,
            Key::I16(_) => 3,
            Key::I32(_) => 4,
            Key::Int(_) => 5,
            Key::Big(_) => 6,
            Key::F32(_) => 7,
            Key::Num(_) => 8,
            Key::Char(_) => 9,
            Key::Str(_) => 10,
            Key::Time(_) => 11,
            Key::Obj(_) => 12,
            Key::List(_) => 13,
            Key::Map(_) => 14,
            Key::Set(_) => 15,
            Key::Entry(_) => 16,
        };
        let fraction = |a: f64, b: f64| match (a.is_nan(), b.is_nan()) {
            (false, false) => a.total_cmp(&b),
            (a, b) => a.cmp(&b),
        };
        match (self, other) {
            (Key::Int(a), Key::Int(b)) => a.cmp(b),
            (Key::I32(a), Key::I32(b)) => a.cmp(b),
            (Key::Str(a), Key::Str(b)) => {
                super::work(a.len().min(b.len()) / super::PIECE);
                super::text::order(a, b)
            }
            (Key::Num(a), Key::Num(b)) => fraction(f64::from_bits(*a), f64::from_bits(*b)),
            (Key::F32(a), Key::F32(b)) => fraction(f32::from_bits(*a) as f64, f32::from_bits(*b) as f64),
            (Key::Bool(a), Key::Bool(b)) => a.cmp(b),
            (Key::I16(a), Key::I16(b)) => a.cmp(b),
            (Key::I8(a), Key::I8(b)) => a.cmp(b),
            (Key::Big(a), Key::Big(b)) => a.cmp(b),
            (Key::Char(a), Key::Char(b)) => a.cmp(b),
            (Key::Time(a), Key::Time(b)) => a.variant().cmp(b.variant()).then_with(|| a.order(b)),
            (Key::Obj(a), Key::Obj(b)) => {
                let (a, b) = (a.borrow(), b.borrow());
                (a.class_name().cmp(b.class_name())).then_with(|| a.order(&b).unwrap_or(Ordering::Equal))
            }
            (a, b) => rank(a).cmp(&rank(b)).then_with(|| a.java_hash().cmp(&b.java_hash())),
        }
    }

    /// Whether a `TreeMap` can have it: it is `Comparable`.
    fn is_ordered(&self) -> bool {
        match self {
            Key::Obj(o) => o.borrow().order(&o.borrow()).is_some(),
            Key::Time(t) => t.is_ordered(),
            Key::Null | Key::List(_) | Key::Map(_) | Key::Set(_) | Key::Entry(_) => false,
            _ => true,
        }
    }

    /// Whether both are of one class.
    fn is_like(&self, other: &Key) -> bool {
        match (self, other) {
            (Key::Time(a), Key::Time(b)) => a.variant() == b.variant(),
            (Key::Obj(a), Key::Obj(b)) => a.borrow().class_name() == b.borrow().class_name(),
            (a, b) => std::mem::discriminant(a) == std::mem::discriminant(b),
        }
    }
}

/// A key where [`Key::natural`] puts it.
#[derive(Clone, Debug)]
struct Placed(Key);

impl Ord for Placed {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.natural(&other.0)
    }
}

impl PartialOrd for Placed {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Placed {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Placed {}

/// The order a map or set is gone over in.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Order {
    /// as the keys came: `LinkedHashMap`, and the objects of a document
    #[default]
    Put,
    /// `HashMap`: by the place in a table of so many (0: none was made yet), then as they came. (Java makes a tree of
    /// the keys of one place once they are eight, which may change their order: that is not followed.)
    Hash(u32),
    /// `TreeMap`
    Sorted,
    /// what `descendingMap` gives: of the last key first, whatever is asked for
    Reversed,
}

impl Order {
    /// Whether the keys have an order of their own.
    pub fn is_sorted(self) -> bool {
        matches!(self, Order::Sorted | Order::Reversed)
    }

    /// That of `descendingMap`.
    pub fn turned(self) -> Order {
        match self {
            Order::Reversed => Order::Sorted,
            _ => Order::Reversed,
        }
    }
}

/// What the first room of a table counts among what the script made, as long as the table is there.
#[derive(Debug, Default)]
struct Room(usize);

impl Clone for Room {
    /// (the copy counts for itself)
    fn clone(&self) -> Self {
        Room(0)
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        if self.0 > 0 {
            super::dropped_bytes(self.0);
        }
    }
}

/// A map, or a set (whose values are nothing).
#[derive(Clone, Debug)]
pub struct Table<T> {
    order: Order,
    m: indexmap::IndexMap<Key, T, foldhash::fast::RandomState>,
    /// when each came, once they are not in `m` as they came: the last one takes the place of one that is removed
    came: Option<Came>,
    /// the keys of a [`Order::Sorted`] one in order, once somebody asked for them
    sorted: OnceCell<BTreeSet<Placed>>,
    lately: Lately,
    room: Room,
}

/// Some of the `Long`s that are in a large table: those somebody asked for last, each at a place of its own. The rows of one
/// user mostly lie together, and to look a key up in a table of millions is a way to the memory.
#[derive(Debug, Default)]
struct Lately(Option<Box<[i64; Lately::LEN]>>);

impl Clone for Lately {
    /// (it comes again)
    fn clone(&self) -> Self {
        Lately(None)
    }
}

impl Lately {
    const LEN: usize = 1024;
    /// How large a table has one. (Tests: small ones too.)
    const LEAST: usize = if cfg!(test) { 4 } else { 8 * Lately::LEN };

    #[inline]
    fn place(n: i64) -> usize {
        ((n as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 54) as usize
    }

    #[inline]
    fn has(&self, n: i64) -> bool {
        self.0.as_ref().is_some_and(|l| l[Lately::place(n)] == n)
    }

    /// `n` is in the table.
    #[inline]
    fn put(&mut self, n: i64) {
        let l = self.0.get_or_insert_with(|| {
            // (what is written at a place where it does not belong is never found: 0 belongs to the first)
            let mut l = Box::new([0; Lately::LEN]);
            l[0] = 1;
            l
        });
        l[Lately::place(n)] = n;
    }
}

#[derive(Clone, Debug)]
struct Came {
    of: Vec<u64>,
    next: u64,
}

impl<T> Default for Table<T> {
    fn default() -> Self {
        Table::new(Order::Put)
    }
}

/// The size of the table of a `HashMap` that got `n` keys one by one.
pub fn grown(n: usize) -> u32 {
    let mut room = 16u32;
    while n as u64 * 4 > room as u64 * 3 && room < 1 << 30 {
        room *= 2;
    }
    room
}

/// The size of the table for `n` keys a `HashMap` is told of beforehand.
fn room_for(n: usize) -> u32 {
    (n as f64 / 0.75).ceil().min((1 << 30) as f64) as u32
}

impl<T> Table<T> {
    pub fn new(order: Order) -> Self {
        Table {
            order,
            m: indexmap::IndexMap::default(),
            came: None,
            sorted: OnceCell::new(),
            lately: Lately::default(),
            room: Room::default(),
        }
    }

    pub fn hashed() -> Self {
        Table::new(Order::Hash(0))
    }

    /// `new HashSet(collection)` of `n` elements.
    pub fn hashed_for(n: usize) -> Self {
        // (this one reckons with one more)
        let least = (n as f32 / 0.75) as u32 + 1;
        Table::new(Order::Hash(least.next_power_of_two().max(16)))
    }

    pub fn order(&self) -> Order {
        self.order
    }

    pub fn len(&self) -> usize {
        self.m.len()
    }

    pub fn is_empty(&self) -> bool {
        self.m.is_empty()
    }

    pub fn get(&self, name: &str) -> Option<&T> {
        self.m.get(name)
    }

    /// Whether the `Long` is a key. (Everything that takes keys out forgets what is known lately.)
    #[inline]
    pub fn has_long(&mut self, n: i64) -> bool {
        if self.lately.has(n) {
            return true;
        }
        let there = self.m.contains_key(&Long(n));
        if there && self.m.len() >= Lately::LEAST {
            self.lately.put(n);
        }
        there
    }

    #[inline]
    pub fn at(&self, k: &Key) -> Option<&T> {
        match self.other_of(k) {
            Some(k) => self.m.get(k),
            None => self.m.get(k),
        }
    }

    /// Whether a sorted one can be asked for `k`, or be given it (`put`): Java compares it with those that are there, and
    /// has an error where they are of another class.
    pub fn takes(&self, k: &Key, put: bool) -> EsResult<()> {
        match self.order.is_sorted() {
            true => self.compares(k, put && self.is_empty()),
            false => Ok(()),
        }
    }

    /// Whether it can be compared with the keys of a sorted one, by those that begin with that (`headMap`, `floorKey`).
    pub fn compared(&self, k: &Key) -> EsResult<()> {
        self.compares(k, true)
    }

    #[cold]
    #[inline(never)]
    fn compares(&self, k: &Key, first: bool) -> EsResult<()> {
        use super::{call, fault, thrown, V};
        const FIRST: &str = "Cannot invoke \"java.lang.Comparable.compareTo(Object)\" because \"k1\" is null";
        let class = |k: &Key| V::from_key(k).java_name();
        if matches!(k, Key::Null) {
            let why = if first { FIRST } else { fault::NO_REASON };
            return Err(thrown("null_pointer_exception", why));
        }
        if !k.is_ordered() {
            return Err(call::class_cast_name(&class(k), "java.lang.Comparable"));
        }
        // (they are all like the first)
        match self.m.first() {
            Some((x, _)) if !x.is_like(k) => {
                let to = match k {
                    Key::Time(t) => t.compared_as().map(str::to_string),
                    _ => None,
                };
                Err(call::class_cast_name(&class(x), &to.unwrap_or_else(|| class(k))))
            }
            _ => Ok(()),
        }
    }

    /// The key there is in a sorted one for `k`, if it is not the same: `1.0` and `1.00` are one for a `TreeMap`.
    #[inline]
    fn other_of(&self, k: &Key) -> Option<&Key> {
        match (self.order, k) {
            (Order::Sorted | Order::Reversed, Key::Obj(_)) => self.sorted().get(&Placed(k.clone())).map(|p| &p.0),
            _ => None,
        }
    }

    /// So many bytes that were counted go with the table.
    pub fn holds_counted(&mut self, counted: usize) {
        self.room.0 += counted;
    }

    pub fn insert(&mut self, k: impl Into<Key>, v: T) -> Option<T> {
        let mut k = k.into();
        if let Some(there) = self.other_of(&k) {
            k = there.clone();
        }
        if self.room.0 == 0 {
            // (the first one brings the room for some)
            self.room.0 = 4 * std::mem::size_of::<(u64, Key, T)>() + 64;
            super::made(self.room.0);
        }
        let placed = self.sorted.get().is_some().then(|| Placed(k.clone()));
        let old = self.m.insert(k, v);
        if old.is_none() {
            if let Some(c) = &mut self.came {
                c.of.push(c.next);
                c.next += 1;
            }
            if let (Some(all), Some(k)) = (self.sorted.get_mut(), placed) {
                all.insert(k);
            }
        }
        if let Order::Hash(room) = &mut self.order {
            if *room == 0 {
                *room = 16;
            }
            while self.m.len() as u64 * 4 > *room as u64 * 3 && *room < 1 << 30 {
                *room *= 2;
            }
        }
        old
    }

    /// Room for `n` keys that come one by one: an empty table is not made larger again and again.
    pub fn reserve(&mut self, n: usize) -> EsResult<()> {
        if self.is_empty() && n > 64 {
            crate::memgov::check_room(n.saturating_mul(2 * std::mem::size_of::<(u64, Key, T)>()), "script")?;
            self.m.reserve(n);
        }
        Ok(())
    }

    /// Before the `n` keys of another map come: `HashMap.putAll` makes room for them at once.
    pub fn expect(&mut self, n: usize) {
        if let (Order::Hash(room), true) = (&mut self.order, n > 0) {
            if *room == 0 {
                *room = room_for(n).next_power_of_two();
            }
            while n as u64 * 4 > *room as u64 * 3 && *room < 1 << 30 {
                *room *= 2;
            }
        }
    }

    /// Its entries for another table: in the order of Java where that decides on their order there. (In a table no smaller
    /// than this one, two of one place were together here too, and are as they came.)
    pub fn in_place_for<U>(&self, other: &Table<U>) -> Entries<'_, T> {
        match (self.order, other.order) {
            // (its table will be large enough for all that come, whatever it is now)
            (Order::Hash(here), Order::Hash(there)) if here <= there.max(grown(self.len())) => self.as_they_came(),
            _ => self.iter(),
        }
    }

    /// `putAll` into `other`.
    pub fn pour(&self, other: &mut Table<T>) -> EsResult<()>
    where
        T: Clone,
    {
        other.expect(self.len());
        for (k, v) in self.in_place_for(other) {
            other.takes(k, true)?;
            other.insert(k.clone(), v.clone());
        }
        Ok(())
    }

    /// (what stays is not moved: a script may take one after the other out of a large one)
    pub fn remove(&mut self, k: &Key) -> Option<T> {
        let other = self.other_of(k).cloned();
        let (i, k, v) = self.m.swap_remove_full(other.as_ref().unwrap_or(k))?;
        self.lately = Lately::default();
        if let Some(all) = self.sorted.get_mut() {
            all.remove(&Placed(k));
        }
        let n = self.m.len();
        match &mut self.came {
            _ if n == 0 => self.came = None,
            Some(c) => drop(c.of.swap_remove(i)),
            // (the last one, or there is no such order)
            None if i == n || self.order.is_sorted() => {}
            None => {
                super::work(n);
                let mut of: Vec<u64> = (0..=n as u64).collect();
                of.swap_remove(i);
                self.came = Some(Came { of, next: n as u64 + 1 });
            }
        }
        Some(v)
    }

    pub fn retain(&mut self, mut f: impl FnMut(&Key, &mut T) -> bool) {
        self.sorted.take();
        self.lately = Lately::default();
        match self.came.take() {
            None => self.m.retain(f),
            Some(mut c) => {
                let mut kept = Vec::with_capacity(c.of.len());
                self.m.retain(|k, v| {
                    kept.push(f(k, v));
                    kept.last() == Some(&true)
                });
                let mut kept = kept.into_iter();
                c.of.retain(|_| kept.next() == Some(true));
                self.came = Some(c);
            }
        }
    }

    pub fn clear(&mut self) {
        self.m.clear();
        self.lately = Lately::default();
        self.came = None;
        self.sorted.take();
    }

    /// Everything in it, in no order that means something.
    pub fn all(&self) -> impl Iterator<Item = (&Key, &T)> {
        self.m.iter()
    }

    pub fn drain(&mut self) -> impl Iterator<Item = (Key, T)> + '_ {
        self.came = None;
        self.sorted.take();
        self.lately = Lately::default();
        self.m.drain(..)
    }

    /// The keys of a sorted one in their order. (Once made they are kept in it, whatever comes and goes.)
    fn sorted(&self) -> &BTreeSet<Placed> {
        self.sorted.get_or_init(|| {
            super::work(self.m.len().saturating_mul(self.m.len().max(2).ilog2() as usize));
            self.m.keys().map(|k| Placed(k.clone())).collect()
        })
    }

    /// The first key of a sorted one, or the last.
    pub fn end(&self, first: bool) -> Option<&Key> {
        let all = self.sorted();
        let least = first != (self.order == Order::Reversed);
        let k = if least { all.first() } else { all.last() };
        k.map(|k| &k.0)
    }

    /// The keys of a sorted one between two, each with whether it is in itself.
    pub fn between(&self, from: Option<(Key, bool)>, to: Option<(Key, bool)>) -> Between<'_> {
        use std::ops::Bound;
        let back = self.order == Order::Reversed;
        let (from, to) = if back { (to, from) } else { (from, to) };
        let bound = |of: Option<(Key, bool)>| match of {
            Some((k, true)) => Bound::Included(Placed(k)),
            Some((k, false)) => Bound::Excluded(Placed(k)),
            None => Bound::Unbounded,
        };
        // (the library has no answer where there is nothing between them)
        let nothing = match (&from, &to) {
            (Some(a), Some(b)) => match a.0.natural(&b.0) {
                Ordering::Greater => true,
                Ordering::Equal => !a.1 || !b.1,
                Ordering::Less => false,
            },
            _ => false,
        };
        let all = (!nothing).then(|| self.sorted().range((bound(from), bound(to))));
        Between { all, back }
    }

    /// Everything in it, in the order it was put there. (Those of a sorted one have only their own.)
    pub fn as_they_came(&self) -> Entries<'_, T> {
        let Some(c) = &self.came else {
            return Entries::All(self.m.iter());
        };
        super::work(self.m.len());
        let mut l: Vec<(u64, u32)> = c.of.iter().copied().zip(0..).collect();
        l.sort_unstable();
        Entries::Places(l.into_iter().map(|x| x.1).collect::<Vec<_>>().into_iter(), &self.m)
    }

    /// Everything in it, in the order of Java.
    pub fn iter(&self) -> Entries<'_, T> {
        if self.m.len() < 2 {
            return Entries::All(self.m.iter());
        }
        match self.order {
            Order::Put => self.as_they_came(),
            Order::Sorted => Entries::Sorted(self.sorted().iter(), &self.m),
            Order::Reversed => Entries::Reversed(self.sorted().iter().rev(), &self.m),
            Order::Hash(room) => {
                let mask = room.max(1) - 1;
                let place = |k: &Key| {
                    super::work(1 + k.text_len() / super::PIECE);
                    let h = k.java_hash() as u32;
                    (h ^ (h >> 16)) & mask
                };
                let places: Vec<u32> = match &self.came {
                    None => {
                        let of = self.m.keys().zip(0u64..);
                        let mut l: Vec<u64> = of.map(|(k, i)| (place(k) as u64) << 32 | i).collect();
                        l.sort_unstable();
                        l.into_iter().map(|x| x as u32).collect()
                    }
                    Some(c) => {
                        let of = self.m.keys().zip(&c.of).zip(0u32..);
                        let mut l: Vec<(u32, u64, u32)> = of.map(|((k, c), i)| (place(k), *c, i)).collect();
                        l.sort_unstable();
                        l.into_iter().map(|x| x.2).collect()
                    }
                };
                Entries::Places(places.into_iter(), &self.m)
            }
        }
    }

    pub fn keys(&self) -> impl Iterator<Item = &Key> {
        self.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl Iterator<Item = &T> {
        self.iter().map(|(_, v)| v)
    }
}

/// See [`Table::iter`].
pub enum Entries<'a, T> {
    All(indexmap::map::Iter<'a, Key, T>),
    Places(std::vec::IntoIter<u32>, &'a indexmap::IndexMap<Key, T, Hashed>),
    #[allow(private_interfaces)]
    Sorted(
        std::collections::btree_set::Iter<'a, Placed>,
        &'a indexmap::IndexMap<Key, T, Hashed>,
    ),
    #[allow(private_interfaces)]
    Reversed(
        std::iter::Rev<std::collections::btree_set::Iter<'a, Placed>>,
        &'a indexmap::IndexMap<Key, T, Hashed>,
    ),
}

/// See [`Table::between`].
pub struct Between<'a> {
    all: Option<std::collections::btree_set::Range<'a, Placed>>,
    back: bool,
}

impl<'a> Iterator for Between<'a> {
    type Item = &'a Key;
    fn next(&mut self) -> Option<&'a Key> {
        let all = self.all.as_mut()?;
        let k = if self.back { all.next_back() } else { all.next() };
        k.map(|k| &k.0)
    }
}

impl DoubleEndedIterator for Between<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let all = self.all.as_mut()?;
        let k = if self.back { all.next() } else { all.next_back() };
        k.map(|k| &k.0)
    }
}

impl<'a, T> Iterator for Entries<'a, T> {
    type Item = (&'a Key, &'a T);
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Entries::All(i) => i.next(),
            Entries::Places(l, m) => m.get_index(l.next()? as usize),
            Entries::Sorted(l, m) => l.find_map(|k| m.get_key_value(&k.0)),
            Entries::Reversed(l, m) => l.find_map(|k| m.get_key_value(&k.0)),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Entries::All(i) => i.size_hint(),
            Entries::Places(l, _) => l.size_hint(),
            Entries::Sorted(l, _) => l.size_hint(),
            Entries::Reversed(l, _) => l.size_hint(),
        }
    }
}

impl<T> FromIterator<(Key, T)> for Table<T> {
    fn from_iter<I: IntoIterator<Item = (Key, T)>>(it: I) -> Self {
        Table {
            order: Order::Put,
            m: it.into_iter().collect(),
            came: None,
            sorted: OnceCell::new(),
            lately: Lately::default(),
            room: Room::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_is_known_lately_is_in_the_table() {
        assert_ne!(Lately::place(1), 0);
        let mut t: Table<()> = Table::hashed();
        let ns = [0i64, 1, -1, i64::MIN, i64::MAX, 7, 8, 9];
        assert!(ns.iter().all(|n| !t.has_long(*n)));
        ns.iter().for_each(|n| assert!(t.insert(Key::Int(*n), ()).is_none()));
        for _ in 0..2 {
            assert!(ns.iter().all(|n| t.has_long(*n)));
            assert!((10..5000).all(|n| !t.has_long(n)));
        }
        assert!(t.lately.has(7) && t.clone().has_long(7));
        t.remove(&Key::Int(7));
        assert!(!t.has_long(7) && t.has_long(8));
        t.retain(|k, _| !matches!(k, Key::Int(8)));
        assert!(!t.has_long(8) && t.has_long(0));
        assert_eq!(t.drain().count(), 6);
        assert!(!t.has_long(0));
        ns.iter().for_each(|n| assert!(t.insert(Key::Int(*n), ()).is_none()));
        assert!(t.has_long(9));
        t.clear();
        assert!(ns.iter().all(|n| !t.has_long(*n)));
    }
}
