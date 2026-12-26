//! The maps and sets of a script: their keys, and the order Java goes over them in.
use super::time::Time;
use std::hash::{Hash, Hasher};
use std::rc::Rc;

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
    List(Rc<[Key]>),
    Map(Rc<indexmap::IndexMap<Key, Key>>),
    Set(Rc<indexmap::IndexSet<Key>>),
    /// what else is compared by what it is
    Obj(super::Shared<super::misc::Obj>),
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
            Key::Map(_) | Key::Set(_) | Key::Obj(_) => h.write_i32(self.java_hash()),
            Key::Big(u) | Key::Num(u) => h.write_u64(*u),
            Key::Time(t) => t.java_hash().hash(h),
            Key::List(l) => l.iter().for_each(|k| k.hash(h)),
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
    #[inline(never)]
    fn same(&self, other: &Key) -> bool {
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
            (Key::List(a), Key::List(b)) => a == b,
            (Key::Map(a), Key::Map(b)) => a == b,
            (Key::Set(a), Key::Set(b)) => a == b,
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
            Key::Map(m) => m
                .iter()
                .fold(0i32, |h, (k, v)| h.wrapping_add(k.java_hash() ^ v.java_hash())),
            Key::Set(s) => s.iter().fold(0i32, |h, k| h.wrapping_add(k.java_hash())),
            Key::Obj(o) => o.borrow().java_hash(),
            // (a BigInteger of two words)
            Key::Big(u) => (((u >> 32) as i32).wrapping_mul(31)).wrapping_add(*u as i32),
            Key::Num(bits) => long_hash(*bits),
            Key::Str(s) => text_hash(s),
            Key::Time(t) => t.java_hash(),
            Key::List(l) => l
                .iter()
                .fold(1i32, |h, k| h.wrapping_mul(31).wrapping_add(k.java_hash())),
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
            Key::Map(_) | Key::Set(_) | Key::Obj(_) => {
                out.push_str(&super::V::from_key(self).text().unwrap_or_default())
            }
            Key::Big(u) => drop(write!(out, "{u}")),
            Key::Num(bits) => out.push_str(&crate::util_fmt::java_double_string(f64::from_bits(*bits))),
            Key::Str(s) => out.push_str(s),
            Key::Time(t) => out.push_str(&t.text()),
            Key::List(l) => {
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
            Key::List(l) => l.iter().map(|k| std::mem::size_of::<Key>() + k.text_len()).sum(),
            Key::Set(l) => l.iter().map(|k| std::mem::size_of::<Key>() + k.text_len()).sum(),
            Key::Map(l) => l
                .iter()
                .map(|(k, v)| 2 * std::mem::size_of::<Key>() + k.text_len() + v.text_len())
                .sum(),
            _ => 0,
        }
    }

    /// The order of a `TreeMap`. (Keys of different types cannot be together in one: here they go by type.)
    pub fn natural(&self, other: &Key) -> std::cmp::Ordering {
        let rank = |k: &Key| match k {
            Key::Null => 0,
            Key::Bool(_) => 1,
            Key::Int(_) | Key::Big(_) | Key::Num(_) | Key::I32(_) | Key::I16(_) | Key::I8(_) | Key::F32(_) => 2,
            Key::Char(_) => 6,
            Key::Map(_) | Key::Set(_) | Key::Obj(_) => 7,
            Key::Str(_) => 3,
            Key::Time(_) => 4,
            Key::List(_) => 5,
        };
        let num = |k: &Key| match k {
            Key::Int(i) => *i as f64,
            Key::I32(i) => *i as f64,
            Key::I16(i) => *i as f64,
            Key::I8(i) => *i as f64,
            Key::F32(b) => f32::from_bits(*b) as f64,
            Key::Big(u) => *u as f64,
            Key::Num(b) => f64::from_bits(*b),
            _ => 0.0,
        };
        match (self, other) {
            (Key::Bool(a), Key::Bool(b)) => a.cmp(b),
            (Key::Int(a), Key::Int(b)) => a.cmp(b),
            (Key::I32(a), Key::I32(b)) => a.cmp(b),
            (Key::Char(a), Key::Char(b)) => a.cmp(b),
            (Key::Obj(a), Key::Obj(b)) => a.borrow().order(&b.borrow()).unwrap_or(std::cmp::Ordering::Equal),
            (Key::Str(a), Key::Str(b)) => super::text::order(a, b),
            (Key::Time(a), Key::Time(b)) => a.order(b),
            (a, b) if rank(a) == 2 && rank(b) == 2 => num(a).total_cmp(&num(b)),
            (a, b) => rank(a).cmp(&rank(b)),
        }
    }
}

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
}

/// A map, or a set (whose values are nothing).
#[derive(Clone, Debug)]
pub struct Table<T> {
    order: Order,
    m: indexmap::IndexMap<Key, T, foldhash::fast::RandomState>,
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
    let least = (n as f32 / 0.75 + 1.0) as u32;
    least.next_power_of_two()
}

impl<T> Table<T> {
    pub fn new(order: Order) -> Self {
        Table {
            order,
            m: indexmap::IndexMap::default(),
        }
    }

    pub fn hashed() -> Self {
        Table::new(Order::Hash(0))
    }

    /// `new HashSet(collection)` of `n` elements.
    pub fn hashed_for(n: usize) -> Self {
        Table::new(Order::Hash(room_for(n).max(16)))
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

    pub fn has_long(&self, n: i64) -> bool {
        self.m.contains_key(&Long(n))
    }

    pub fn at(&self, k: &Key) -> Option<&T> {
        self.m.get(k)
    }

    pub fn insert(&mut self, k: impl Into<Key>, v: T) -> Option<T> {
        let old = self.m.insert(k.into(), v);
        if let Order::Hash(room) = &mut self.order {
            *room = (*room).max(16);
            while self.m.len() as u64 * 4 > *room as u64 * 3 && *room < 1 << 30 {
                *room *= 2;
            }
        }
        old
    }

    /// Before the `n` keys of another map come: `HashMap.putAll` makes room for them at once.
    pub fn expect(&mut self, n: usize) {
        if let (Order::Hash(room), true) = (&mut self.order, n > 0) {
            if *room == 0 {
                *room = room_for(n);
            }
            while n as u64 * 4 > *room as u64 * 3 && *room < 1 << 30 {
                *room *= 2;
            }
        }
    }

    /// Its entries for another table: in the order of Java where that decides on their order there. (In a table no smaller
    /// than this one, two of one place were together here too, and are as they came.)
    pub fn in_place_for<U>(&self, other: &Table<U>) -> Box<dyn Iterator<Item = (&Key, &T)> + '_> {
        match (self.order, other.order) {
            // (its table will be large enough for all that come, whatever it is now)
            (Order::Hash(here), Order::Hash(there)) if here <= there.max(grown(self.len())) => Box::new(self.m.iter()),
            _ => Box::new(self.iter()),
        }
    }

    /// `putAll` into `other`.
    pub fn pour(&self, other: &mut Table<T>)
    where
        T: Clone,
    {
        other.expect(self.len());
        for (k, v) in self.in_place_for(other) {
            other.insert(k.clone(), v.clone());
        }
    }

    pub fn remove(&mut self, k: &Key) -> Option<T> {
        self.m.shift_remove(k)
    }

    pub fn retain(&mut self, f: impl FnMut(&Key, &mut T) -> bool) {
        self.m.retain(f);
    }

    pub fn clear(&mut self) {
        self.m.clear();
    }

    /// Everything in it, in no order that means something.
    pub fn all(&self) -> impl Iterator<Item = (&Key, &T)> {
        self.m.iter()
    }

    pub fn drain(&mut self) -> impl Iterator<Item = (Key, T)> + '_ {
        self.m.drain(..)
    }

    /// The places of the entries in the order Java goes over them; `None`: as they are.
    fn places(&self) -> Option<Vec<u32>> {
        if self.m.len() < 2 {
            return None;
        }
        match self.order {
            Order::Put => None,
            Order::Hash(room) => {
                let mask = room.max(1) - 1;
                let mut l: Vec<u64> = Vec::with_capacity(self.m.len());
                for (i, k) in self.m.keys().enumerate() {
                    let h = k.java_hash() as u32;
                    l.push((((h ^ (h >> 16)) & mask) as u64) << 32 | i as u64);
                }
                l.sort_unstable();
                Some(l.into_iter().map(|x| x as u32).collect())
            }
            Order::Sorted => {
                let mut l: Vec<u32> = (0..self.m.len() as u32).collect();
                l.sort_by(
                    |&a, &b| match (self.m.get_index(a as usize), self.m.get_index(b as usize)) {
                        (Some((a, _)), Some((b, _))) => a.natural(b),
                        _ => std::cmp::Ordering::Equal,
                    },
                );
                Some(l)
            }
        }
    }

    /// Everything in it, in the order of Java.
    pub fn iter(&self) -> impl Iterator<Item = (&Key, &T)> {
        let places = self.places();
        (0..self.m.len()).filter_map(move |i| {
            let i = places.as_ref().map_or(i, |p| p[i] as usize);
            self.m.get_index(i)
        })
    }

    pub fn keys(&self) -> impl Iterator<Item = &Key> {
        self.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl Iterator<Item = &T> {
        self.iter().map(|(_, v)| v)
    }
}

impl<T> FromIterator<(Key, T)> for Table<T> {
    fn from_iter<I: IntoIterator<Item = (Key, T)>>(it: I) -> Self {
        Table {
            order: Order::Put,
            m: it.into_iter().collect(),
        }
    }
}
