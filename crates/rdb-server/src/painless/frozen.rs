//! A value of a script that leaves the thread it was made on: the state of a `scripted_metric` between the collection of
//! a shard and the merge of the shards, there or on another node.
use super::table::{Key, Order, Table};
use super::time::{Id, Time};
use super::{Kind, Part, V};
use crate::error::{EsError, EsResult};
use crate::tz::Zone;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{json, Value as J};
use std::rc::Rc;

/// What the only key of an object begins with that stands for a value JSON has not. (A map with one like it is marked
/// itself.)
const MARK: char = '\u{1}';

#[derive(Clone, Debug, PartialEq, Default)]
pub enum Frozen {
    #[default]
    Null,
    Bool(bool),
    Int(i64),
    I32(i32),
    /// a `Short`, a `Byte`, a `Character` or a `Float` (its bits)
    Small(Small, u32),
    Big(u64),
    Num(f64),
    Str(Box<str>),
    List(Vec<Frozen>),
    Map(Order, Vec<(Frozen, Frozen)>),
    Set(Order, Vec<Frozen>),
    /// a `GeoPoint`
    Point(f64, f64),
    /// a `ZonedDateTime`: seconds, nanoseconds, the zone, and whether it is an offset
    Date(i64, u32, Zone, bool),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Small {
    I16,
    I8,
    Char,
    F32,
}

impl Key {
    fn freeze(&self) -> EsResult<Frozen> {
        super::stack()?;
        Ok(match self {
            Key::Null => Frozen::Null,
            Key::Bool(b) => Frozen::Bool(*b),
            Key::Int(i) => Frozen::Int(*i),
            Key::I32(i) => Frozen::I32(*i),
            Key::I16(i) => Frozen::Small(Small::I16, *i as u32),
            Key::I8(i) => Frozen::Small(Small::I8, *i as u32),
            Key::Char(c) => Frozen::Small(Small::Char, *c as u32),
            Key::F32(b) => Frozen::Small(Small::F32, *b),
            Key::Map(m) => Frozen::Map(
                Order::Put,
                m.iter()
                    .map(|(k, v)| Ok((k.freeze()?, v.freeze()?)))
                    .collect::<EsResult<_>>()?,
            ),
            Key::Set(l) => Frozen::Set(Order::Put, l.iter().map(Key::freeze).collect::<EsResult<_>>()?),
            Key::Entry(_) | Key::Obj(_) => return Err(foreign(&V::from_key(self))),
            Key::Big(u) => Frozen::Big(*u),
            Key::Num(x) => Frozen::Num(f64::from_bits(*x)),
            Key::Str(s) => Frozen::Str((**s).into()),
            Key::Time(t) => date(t)?,
            Key::List(l) => Frozen::List(l.iter().map(Key::freeze).collect::<EsResult<_>>()?),
        })
    }
}

impl V {
    /// A copy for another thread; `bytes`: how long it may be as JSON.
    pub fn freeze(&self, bytes: usize) -> EsResult<Frozen> {
        self.check(bytes)?;
        self.frozen()
    }

    fn frozen(&self) -> EsResult<Frozen> {
        super::stack()?;
        crate::memgov::try_made(std::mem::size_of::<Frozen>() * 2 + self.text_len(), "script")?;
        Ok(match self {
            V::Null => Frozen::Null,
            V::Bool(b) => Frozen::Bool(*b),
            V::Int(i) => Frozen::Int(*i),
            V::I32(i) => Frozen::I32(*i),
            V::I16(i) => Frozen::Small(Small::I16, *i as u32),
            V::I8(i) => Frozen::Small(Small::I8, *i as u32),
            V::Char(c) => Frozen::Small(Small::Char, *c as u32),
            V::F32(x) => Frozen::Small(Small::F32, x.to_bits()),
            V::Big(u) => Frozen::Big(*u),
            V::Num(x) => Frozen::Num(*x),
            V::Str(s) => Frozen::Str((**s).into()),
            V::Time(t) => date(t)?,
            V::List(l) | V::Arr(l, _) => Frozen::List(l.borrow().iter().map(V::frozen).collect::<EsResult<_>>()?),
            V::Vals(d) => Frozen::List(d.list()?.iter().map(V::frozen).collect::<EsResult<_>>()?),
            V::Map(m) if m.kind() == Kind::Point => {
                let (lat, lon) = super::point(&m.borrow()).unwrap_or_default();
                Frozen::Point(lat, lon)
            }
            V::Map(m) => {
                let m = m.borrow();
                let l = m.as_they_came().map(|(k, v)| Ok((k.freeze()?, v.frozen()?)));
                Frozen::Map(m.order(), l.collect::<EsResult<_>>()?)
            }
            V::Set(s) => {
                let s = s.borrow();
                crate::memgov::check_room(s.len() * std::mem::size_of::<Frozen>(), "script")?;
                Frozen::Set(
                    s.order(),
                    s.as_they_came().map(|(k, _)| k.freeze()).collect::<EsResult<_>>()?,
                )
            }
            // (any `Set` is written as one)
            V::View(m, Part::Keys) => {
                let m = m.borrow();
                let order = match m.order() {
                    Order::Sorted | Order::Reversed => Order::Put,
                    o => o,
                };
                let keys: EsResult<_> = match order == m.order() {
                    true => m.as_they_came().map(|(k, _)| k.freeze()).collect(),
                    false => m.keys().map(Key::freeze).collect(),
                };
                Frozen::Set(order, keys?)
            }
            // (a `BigInteger` and a `Date` would need marks that a node of version 1.6 takes for an empty map)
            V::Entry(_) | V::Rng(_) | V::Doc(_) | V::View(..) | V::Fn(_) | V::Obj(_) => return Err(foreign(self)),
        })
    }
}

/// `StreamOutput.writeGenericValue` knows no such one.
fn foreign(v: &V) -> EsError {
    super::thrown(
        "illegal_argument_exception",
        format!("Cannot write type [{}] to stream", v.java_name().replace('$', ".")),
    )
}

impl Frozen {
    pub fn thaw(self) -> V {
        match self {
            Frozen::Null => V::Null,
            Frozen::Bool(b) => V::Bool(b),
            Frozen::Int(i) => V::Int(i),
            Frozen::I32(i) => V::I32(i),
            Frozen::Small(..) => V::from_key(&self.key()),
            Frozen::Big(u) => V::Big(u),
            Frozen::Num(x) => V::Num(x),
            Frozen::Str(s) => V::Str(Rc::from(s)),
            Frozen::Point(lat, lon) => super::point_of(lat, lon),
            Frozen::Date(s, n, z, offset) => V::time(Time::Zoned(s, n, z, id_of(offset))),
            Frozen::List(l) => V::list(l.into_iter().map(Frozen::thaw).collect()),
            Frozen::Map(order, l) => {
                let mut t = Table::new(order);
                for (k, v) in l {
                    t.insert(k.key(), v.thaw());
                }
                V::map(t)
            }
            Frozen::Set(order, l) => {
                let mut t = Table::new(order);
                // (without the room it grows as it goes)
                let _ = t.reserve(l.len());
                for k in l {
                    t.insert(k.key(), ());
                }
                V::set(t)
            }
        }
    }

    fn key(self) -> Key {
        match self {
            Frozen::Null => Key::Null,
            Frozen::Map(_, l) => Key::map(l.into_iter().map(|(k, v)| (k.key(), v.key())).collect()),
            Frozen::Set(_, l) => Key::set(l.into_iter().map(Frozen::key).collect()),
            Frozen::Bool(b) => Key::Bool(b),
            Frozen::Int(i) => Key::Int(i),
            Frozen::I32(i) => Key::I32(i),
            Frozen::Small(Small::I16, n) => Key::I16(n as i16),
            Frozen::Small(Small::I8, n) => Key::I8(n as i8),
            Frozen::Small(Small::Char, n) => Key::Char(n as u16),
            Frozen::Small(Small::F32, n) => Key::F32(n),
            Frozen::Big(u) => Key::Big(u),
            Frozen::Num(x) => Key::Num(x.to_bits()),
            Frozen::Str(s) => Key::Str(Rc::from(s)),
            Frozen::Point(lat, lon) => {
                let of = |k: &str, x: f64| (Key::from(k), Key::Num(x.to_bits()));
                Key::map([of("lat", lat), of("lon", lon)].into_iter().collect())
            }
            Frozen::Date(s, n, z, offset) => Key::Time(Rc::new(Time::Zoned(s, n, z, id_of(offset)))),
            Frozen::List(l) => Key::list(l.into_iter().map(Frozen::key).collect()),
        }
    }

    /// What a node of version 1.3 takes for it, which has no sets and no dates in its scripts: lists and milliseconds.
    fn older(&self) -> J {
        match self {
            Frozen::List(l) | Frozen::Set(_, l) => J::Array(l.iter().map(Frozen::older).collect()),
            Frozen::Map(_, l) => J::Object(l.iter().map(|(k, v)| (k.text(), v.older())).collect()),
            Frozen::Date(s, n, ..) => json!(s.saturating_mul(1000).saturating_add((*n / 1_000_000) as i64)),
            Frozen::Point(lat, lon) => json!({"lat": lat, "lon": lon}),
            Frozen::Num(x) if !x.is_finite() => json!(crate::util_fmt::java_double_string(*x)),
            Frozen::Int(i) => json!(i),
            Frozen::Small(..) => self.clone().thaw().json(),
            v => serde_json::to_value(v).unwrap_or(J::Null),
        }
    }

    fn text(&self) -> String {
        match self {
            Frozen::Str(s) => s.to_string(),
            v => v.clone().thaw().said().unwrap_or_default(),
        }
    }

    /// What [`Frozen`] is written as, also that of an older version: its maps were those of Java.
    pub fn from_json(j: J) -> Frozen {
        let order = |v: &J| match v.as_i64() {
            Some(-2) => Order::Sorted,
            Some(-3) => Order::Reversed,
            Some(room @ 0..) => Order::Hash(room as u32),
            _ => Order::Put,
        };
        match j {
            J::Null => Frozen::Null,
            J::Bool(b) => Frozen::Bool(b),
            J::Number(n) => match (n.as_i64(), n.as_u64()) {
                // (a small one is an `Integer`, as those of a document are; a `Long` is marked)
                (Some(i), _) => i32::try_from(i).map_or(Frozen::Int(i), Frozen::I32),
                (_, Some(u)) => Frozen::Big(u),
                _ => Frozen::Num(n.as_f64().unwrap_or(f64::NAN)),
            },
            J::String(s) => Frozen::Str(s.into()),
            J::Array(l) => Frozen::List(l.into_iter().map(Frozen::from_json).collect()),
            J::Object(mut o) => {
                let what = o.iter().next().filter(|_| o.len() == 1);
                let what = what.and_then(|(k, _)| k.strip_prefix(MARK)).map(str::to_string);
                let Some(what) = what else {
                    let room = super::table::grown(o.len());
                    return Frozen::Map(
                        Order::Hash(room),
                        o.into_iter()
                            .map(|(k, v)| (Frozen::Str(k.into()), Frozen::from_json(v)))
                            .collect(),
                    );
                };
                let v = o[&format!("{MARK}{what}")].take();
                let list = |v: J| match v {
                    J::Array(l) => l,
                    _ => Vec::new(),
                };
                match what.as_str() {
                    "long" => Frozen::Int(v.as_i64().unwrap_or(0)),
                    "longs" => Frozen::List(list(v).iter().map(|v| Frozen::Int(v.as_i64().unwrap_or(0))).collect()),
                    "short" | "byte" | "char" | "float" => {
                        let kind = match what.as_str() {
                            "short" => Small::I16,
                            "byte" => Small::I8,
                            "char" => Small::Char,
                            _ => Small::F32,
                        };
                        Frozen::Small(kind, v.as_u64().unwrap_or(0) as u32)
                    }
                    "num" => Frozen::Num(f64::from_bits(v.as_u64().unwrap_or(0))),
                    "point" => {
                        let real = |i: usize| f64::from_bits(v[i].as_u64().unwrap_or(0));
                        Frozen::Point(real(0), real(1))
                    }
                    // (it goes by what a date can be, whoever wrote it)
                    "date" => {
                        const DAY: i64 = 86_400_000;
                        let int = |i: usize, from: i64, to: i64| v[i].as_i64().unwrap_or(0).clamp(from, to);
                        let zone = match &v[2] {
                            J::String(id) => Zone::parse(id).unwrap_or(Zone::UTC),
                            _ => Zone::Fixed(int(2, -DAY, DAY)),
                        };
                        let nanos = int(1, 0, 999_999_999) as u32;
                        Frozen::Date(
                            int(0, super::time::FIRST_INSTANT, super::time::LAST_INSTANT),
                            nanos,
                            zone,
                            v[3] == json!(true),
                        )
                    }
                    _ => {
                        let mut parts = list(v).into_iter();
                        let order = order(&parts.next().unwrap_or(J::Null));
                        let mut l = list(parts.next().unwrap_or(J::Null)).into_iter().map(Frozen::from_json);
                        if what == "set" {
                            return Frozen::Set(order, l.collect());
                        }
                        let mut out = Vec::with_capacity(l.len() / 2);
                        while let (Some(k), Some(v)) = (l.next(), l.next()) {
                            out.push((k, v));
                        }
                        Frozen::Map(order, out)
                    }
                }
            }
        }
    }
}

fn id_of(offset: bool) -> Id {
    match offset {
        true => Id::Offset,
        false => Id::UTC,
    }
}

fn date(t: &Time) -> EsResult<Frozen> {
    match t {
        Time::Zoned(s, n, z, offset) => Ok(Frozen::Date(*s, *n, z.clone(), *offset == Id::Offset)),
        t => Err(foreign(&V::time(t.clone()))),
    }
}

thread_local! {
    static OLDER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Runs `f`, in which values are written for a node of version 1.3 if `older`.
pub fn written<R>(older: bool, f: impl FnOnce() -> R) -> R {
    struct Back(bool);
    impl Drop for Back {
        fn drop(&mut self) {
            OLDER.set(self.0);
        }
    }
    let _back = Back(OLDER.replace(older));
    f()
}

/// The most levels of JSON one level of a value is written with: a marked map, the list with its order, that of its keys
/// and values.
const LEVELS: usize = 3;

/// Runs `f`, which goes down into a value of so many levels: where they are many, on a thread whose stack has nothing else.
fn roomy<R: Send>(levels: usize, f: impl FnOnce() -> R + Send) -> R {
    if levels <= 40 {
        return f();
    }
    let older = OLDER.get();
    let f = crate::memgov::along(move || written(older, f));
    let done = rdb_common::thread::scope(|s| s.spawn(f).join());
    done.unwrap_or_else(|p| std::panic::resume_unwind(p))
}

/// What states are made of.
pub trait Deep {
    /// How many levels it has.
    fn levels(&self) -> usize;
}

impl Deep for Frozen {
    fn levels(&self) -> usize {
        1 + match self {
            Frozen::List(l) | Frozen::Set(_, l) => l.iter().map(Frozen::levels).max().unwrap_or(0),
            Frozen::Map(_, l) => l.iter().map(|(k, v)| k.levels().max(v.levels())).max().unwrap_or(0),
            _ => 0,
        }
    }
}

impl Deep for Vec<Frozen> {
    fn levels(&self) -> usize {
        1 + self.iter().map(Frozen::levels).max().unwrap_or(0)
    }
}

/// A state for another node.
pub fn to_text<T: Deep + Serialize + Sync>(v: &T) -> serde_json::Result<String> {
    roomy(v.levels(), || serde_json::to_string(v))
}

/// What [`to_text`] wrote. (A value may have more levels than a reader of JSON takes from strangers.)
pub fn from_text<T: serde::de::DeserializeOwned + Send>(text: &str) -> serde_json::Result<T> {
    const SHALLOW: usize = 100;
    if !crate::util::deeper_than(text.as_bytes(), SHALLOW) {
        return crate::jsonin::from_str(text);
    }
    let most = (super::MAX_VALUE_DEPTH + 2) * LEVELS;
    if crate::util::deeper_than(text.as_bytes(), most) {
        let why = format!("nested deeper than {most} levels");
        return Err(serde::de::Error::custom(why));
    }
    roomy(SHALLOW, || {
        let b = crate::jsonin::whole_zeros(text.as_bytes());
        let mut d = crate::jsonin::reader(&b);
        d.disable_recursion_limit();
        let v = T::deserialize(&mut d)?;
        d.end()?;
        Ok(v)
    })
}

/// For another node, as JSON. What was there before sets and dates is as it was then.
impl Serialize for Frozen {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        struct Mark<T>(&'static str, T);
        impl<T: Serialize> Serialize for Mark<T> {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.collect_map([(format!("{MARK}{}", self.0), &self.1)])
            }
        }
        /// The keys and values of a map one after another.
        struct Flat<'a>(&'a [(Frozen, Frozen)]);
        impl Serialize for Flat<'_> {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.collect_seq(self.0.iter().flat_map(|(k, v)| [k, v]))
            }
        }
        let order = |o: &Order| match o {
            Order::Put => -1,
            Order::Sorted => -2,
            Order::Reversed => -3,
            Order::Hash(room) => *room as i64,
        };
        if OLDER.get() {
            return written(false, || self.older().serialize(s));
        }
        match self {
            Frozen::Null => s.serialize_unit(),
            Frozen::Bool(b) => s.serialize_bool(*b),
            Frozen::I32(i) => s.serialize_i32(*i),
            Frozen::Int(i) if i32::try_from(*i).is_ok() => Mark("long", i).serialize(s),
            Frozen::Int(i) => s.serialize_i64(*i),
            Frozen::Small(k, n) => {
                let name = match k {
                    Small::I16 => "short",
                    Small::I8 => "byte",
                    Small::Char => "char",
                    Small::F32 => "float",
                };
                Mark(name, n).serialize(s)
            }
            Frozen::Big(u) => s.serialize_u64(*u),
            Frozen::Num(x) if x.is_finite() => s.serialize_f64(*x),
            Frozen::Num(x) => Mark("num", x.to_bits()).serialize(s),
            Frozen::Str(t) => s.serialize_str(t),
            // (one mark for all of them)
            Frozen::List(l) if l.len() > 1 && l.iter().all(|v| matches!(v, Frozen::Int(_))) => {
                struct Longs<'a>(&'a [Frozen]);
                impl Serialize for Longs<'_> {
                    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                        s.collect_seq(self.0.iter().map(|v| match v {
                            Frozen::Int(i) => *i,
                            _ => 0,
                        }))
                    }
                }
                Mark("longs", Longs(l)).serialize(s)
            }
            Frozen::List(l) => s.collect_seq(l),
            Frozen::Map(o, l) if plain(*o, l) => s.collect_map(l.iter().map(|(k, v)| (k, v))),
            Frozen::Map(o, l) => Mark("map", (order(o), Flat(l))).serialize(s),
            Frozen::Set(o, l) => Mark("set", (order(o), l)).serialize(s),
            // (`-0.0` and all the digits)
            Frozen::Point(lat, lon) => Mark("point", (lat.to_bits(), lon.to_bits())).serialize(s),
            Frozen::Date(at, n, Zone::Named(id, _), offset) => Mark("date", (at, n, &**id, offset)).serialize(s),
            Frozen::Date(at, n, Zone::Fixed(ms), offset) => Mark("date", (at, n, ms, offset)).serialize(s),
        }
    }
}

impl<'de> Deserialize<'de> for Frozen {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Frozen, D::Error> {
        J::deserialize(d).map(Frozen::from_json)
    }
}

/// A map that an object of JSON tells all of.
fn plain(o: Order, l: &[(Frozen, Frozen)]) -> bool {
    let texts = l.iter().all(|(k, _)| matches!(k, Frozen::Str(_)));
    let single = matches!(l, [(Frozen::Str(k), _)] if k.starts_with(MARK));
    texts && !single && (o == Order::Hash(super::table::grown(l.len())) || l.is_empty() && o == Order::Hash(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_goes_to_another_node_comes_back() {
        let p = crate::painless::tried(
            "def h = new HashMap(); h.put(3L, 'x'); def t = new TreeSet(); t.add(5); t.add(2); h.put([1, 'a'], t); \
             def big = new HashSet(); for (int i = 0; i < 30; i++) { big.add('k' + i) } \
             return [1, 2L, 7000000000L, [1L, 2L], (short) 3, (byte) -4, (char) 65, 1.5f, 2.5, null, true, 'a', ['p': 1], h, big, new LinkedHashMap(), \
             ZonedDateTime.parse('2020-01-01T05:06:07.089Z'), 1.0 / 0.0, ['\u{1}set': 1], 18446744073709551615.0]",
        )
        .unwrap();
        let v = p.run(vec![]).unwrap().freeze(1 << 20).unwrap();
        let sent = serde_json::to_string(&v).unwrap();
        assert!(sent.contains("\\u0001"));
        let back: Frozen = crate::jsonin::from_str(&sent).unwrap();
        assert_eq!(back, v);
        assert_eq!(back.clone().thaw().to_json(), v.thaw().to_json());
    }

    #[test]
    fn a_deep_value_goes_to_another_node() {
        for (n, older) in [(60, false), (400, false), (400, true)] {
            let src = format!(
                "def m = 1; for (int i = 0; i < {n}; i++) {{ def t = new TreeMap(); t.put('a', m); m = t; }} return m"
            );
            let v = crate::painless::tried(&src).unwrap().run(vec![]).unwrap();
            let v = vec![v.freeze(1 << 20).unwrap()];
            let back: Vec<Frozen> = from_text(&written(older, || to_text(&v)).unwrap()).unwrap();
            assert_eq!(back[0].levels(), v[0].levels());
            assert!(older || back == v);
        }
        let deep = "[".repeat(5000) + &"]".repeat(5000);
        assert!(from_text::<Frozen>(&deep).is_err());
    }

    /// `Set`s are written, other views of a map are not.
    #[test]
    fn the_keys_of_a_map_go_as_a_set() {
        let run = |src: &str| {
            let m = "def m = new TreeMap(); m.put('b', 1); m.put('a', 2); ";
            let p = crate::painless::tried(&format!("{m}{src}")).unwrap();
            let v = p.run(vec![]).unwrap().freeze(1 << 20);
            v.map(|v| v.thaw().text().unwrap())
                .map_err(|e| crate::painless::said(&e))
        };
        assert_eq!(run("return m.keySet()").unwrap(), "[a, b]");
        for (src, typ) in [
            ("m.values()", "java.util.TreeMap.Values"),
            ("new BigDecimal('1.5')", "java.math.BigDecimal"),
        ] {
            let e = run(&format!("return {src}")).unwrap_err();
            assert!(e.contains(&format!("Cannot write type [{typ}] to stream")), "{e}");
        }
    }

    /// What another node says need not be true, and what an older one takes has no end to its years.
    #[test]
    fn whatever_another_node_says_is_a_value() {
        let m = MARK;
        for (text, said) in [
            (
                format!(r#"{{"{m}date":[9223372036854775807,4294967295,9223372036854775807,true]}}"#),
                None,
            ),
            (format!(r#"{{"{m}date":[-9223372036854775808,-1,"no/such",3]}}"#), None),
            (format!(r#"{{"{m}date":"x"}}"#), Some("1970-01-01T00:00Z[UTC]")),
            (format!(r#"{{"{m}map":[4294967296,["a",1]]}}"#), Some("{a=1}")),
            (
                format!(r#"{{"{m}map":[-2,["a",1,5,2,null,3,[1],4,{{"{m}byte":300}},5]]}}"#),
                Some("{null=3, 44=5, 5=2, a=1, [1]=4}"),
            ),
            (format!(r#"{{"{m}set":[4294967295,[1,1,2]]}}"#), Some("[1, 2]")),
            (format!(r#"{{"{m}set":7}}"#), Some("[]")),
            (format!(r#"{{"{m}short":70000}}"#), Some("4464")),
            (format!(r#"{{"{m}longs":["x",1.5,3]}}"#), Some("[0, 0, 3]")),
            (format!(r#"{{"{m}point":[1]}}"#), None),
            (format!(r#"{{"{m}num":"x"}}"#), Some("0.0")),
            (format!(r#"{{"{m}none such":1}}"#), Some("{}")),
        ] {
            let v: Frozen = crate::jsonin::from_str(&text.replace(m, "\\u0001")).unwrap();
            let _ = written(true, || serde_json::to_string(&v).unwrap());
            let v = v.thaw();
            let is = v.text().unwrap();
            assert!(said.is_none_or(|s| s == is), "{text}: {is}");
            let _ = (v.to_json(), crate::painless::lib::hash(&v).unwrap(), v.key().map(drop));
        }
        let far = Frozen::Date(31_556_889_864_403_199, 999_999_999, Zone::UTC, true);
        assert_eq!(written(true, || serde_json::to_value(&far).unwrap()), json!(i64::MAX));
    }

    #[test]
    fn a_point_stays_one() {
        let p = crate::painless::tried(
            "def t = new TreeMap(); t.put('lat', 1.5); t.put('lon', 2.5); return [new GeoPoint(1.5, -0.0), t]",
        );
        let v = p.unwrap().run(vec![]).unwrap();
        assert_eq!(v.text().unwrap(), "[1.5, -0.0, {lat=1.5, lon=2.5}]");
        let v = v.freeze(1 << 20).unwrap();
        let back: Frozen = crate::jsonin::from_str(&serde_json::to_string(&v).unwrap()).unwrap();
        assert_eq!(back.thaw().text().unwrap(), "[1.5, -0.0, {lat=1.5, lon=2.5}]");
        let known = json!([{"lat": 1.5, "lon": -0.0}, {"lat": 1.5, "lon": 2.5}]);
        assert_eq!(written(true, || serde_json::to_value(&v).unwrap()), known);
    }

    #[test]
    fn what_older_versions_know_is_not_marked() {
        let p = crate::painless::tried("def m = [:]; m.put('b', [1, 2]); m.put('a', 'x'); return [m, 3]").unwrap();
        let v = p.run(vec![]).unwrap().freeze(1 << 20).unwrap();
        let known = json!([{"b": [1, 2], "a": "x"}, 3]);
        assert_eq!(serde_json::to_value(&v).unwrap(), known);
        assert_eq!(written(true, || serde_json::to_value(&v).unwrap()), known);
    }
}
