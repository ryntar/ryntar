//! The objects of Java that are no text, number, date, list or map.
use std::cmp::Ordering;
use std::rc::Rc;

use super::coll::Iter;
use super::exact::{placed, Exact, HALF_EVEN, HALF_UP, MODES};
use super::fault::{class_of, thrown, NO_REASON};
use super::num::Whole;
use super::regex::{Matcher, Regex};
use super::run::Run;
use super::stream::{Collector, Stream};
use super::types::{table, Prim};
use super::*;

/// What an [`Obj::Optional`] and an [`Obj::Stats`] are of.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Of {
    Int,
    Long,
    Double,
    Any,
}

/// `IntSummaryStatistics` and the like, and `StatsSummary`.
#[derive(Clone, Debug)]
pub struct Stats {
    pub of: Of,
    pub n: i64,
    pub whole: i64,
    pub sum: Sum,
    pub min: f64,
    pub max: f64,
    /// of whole numbers: a `long` is more than a `double` holds
    ends: (i64, i64),
}

/// Doubles added as `Collectors.sumWithCompensation` does it.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Sum {
    high: f64,
    lost: f64,
    simple: f64,
}

impl Sum {
    pub fn add(&mut self, x: f64) {
        self.simple += x;
        self.plus(x);
    }

    fn plus(&mut self, x: f64) {
        let x = x - self.lost;
        let sum = self.high + x;
        self.lost = (sum - self.high) - x;
        self.high = sum;
    }

    pub fn total(&self) -> f64 {
        let t = self.high - self.lost;
        match t.is_nan() && self.simple.is_infinite() {
            true => self.simple,
            false => t,
        }
    }
}

impl Stats {
    pub fn new(of: Of) -> Stats {
        Stats {
            of,
            n: 0,
            whole: 0,
            sum: Sum::default(),
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            ends: match of {
                Of::Int => (i32::MAX as i64, i32::MIN as i64),
                _ => (i64::MAX, i64::MIN),
            },
        }
    }

    pub fn add(&mut self, v: &V) {
        self.n += 1;
        let x = as_f64(v).unwrap_or(0.0);
        let whole = num::int(v).unwrap_or(0);
        self.whole = self.whole.wrapping_add(whole);
        self.ends = (self.ends.0.min(whole), self.ends.1.max(whole));
        self.sum.add(x);
        self.min = if x.is_nan() { x } else { java_min(self.min, x) };
        self.max = if x.is_nan() { x } else { java_max(self.max, x) };
    }

    fn join(&mut self, o: &Stats) {
        self.n += o.n;
        self.whole = self.whole.wrapping_add(o.whole);
        self.ends = (self.ends.0.min(o.ends.0), self.ends.1.max(o.ends.1));
        self.sum.simple += o.sum.simple;
        self.sum.plus(o.sum.high);
        self.sum.plus(-o.sum.lost);
        self.min = java_min(self.min, o.min);
        self.max = java_max(self.max, o.max);
    }

    fn end(&self, least: bool) -> V {
        let (x, whole) = match least {
            true => (self.min, self.ends.0),
            false => (self.max, self.ends.1),
        };
        match self.of {
            Of::Int => V::I32(whole as i32),
            Of::Long => V::Int(whole),
            _ => V::Num(x),
        }
    }

    fn total(&self) -> V {
        match self.of {
            Of::Int | Of::Long => V::Int(self.whole),
            _ => V::Num(self.sum.total()),
        }
    }

    pub fn mean(&self) -> f64 {
        match (self.n, self.of) {
            (0, _) => 0.0,
            (n, Of::Int | Of::Long) => self.whole as f64 / n as f64,
            (n, _) => self.sum.total() / n as f64,
        }
    }
}

/// `Math.max`: a value that is no number wins, and 0 is above -0.
pub fn java_max(a: f64, b: f64) -> f64 {
    match a.is_nan() || b.is_nan() {
        true => f64::NAN,
        false if num::order(a, b).is_ge() => a,
        false => b,
    }
}

pub fn java_min(a: f64, b: f64) -> f64 {
    match a.is_nan() || b.is_nan() {
        true => f64::NAN,
        false if num::order(a, b).is_le() => a,
        false => b,
    }
}

#[derive(Debug)]
pub enum Obj {
    /// `StringBuilder`; `true`: `StringBuffer`
    Text(Vec<u16>, bool),
    Pattern(Rc<Regex>),
    Matcher(Matcher),
    Iter(Iter),
    Stream(Stream),
    /// `Stream.builder()`
    Builder(ir::N, Vec<V>),
    Optional(Of, Option<V>),
    /// an exception, and where it was made
    Fail(EsError, u32),
    Whole(Whole),
    Exact(Exact),
    /// `MathContext`
    Digits(i64, u8),
    /// a constant of an enum: the class, the name, the place
    Enum(&'static str, &'static str, u8),
    Uuid(u64, u64),
    Date(i64),
    Joiner {
        sep: String,
        ends: (String, String),
        empty: Option<String>,
        text: Option<String>,
    },
    /// the text, the place in it, the characters between tokens, and whether these are tokens too
    Tokens(Vec<u16>, usize, Vec<u16>, bool),
    /// `DecimalFormat`
    Number(Box<crate::decfmt::DecFmt>, Rc<str>),
    /// `SimpleDateFormat`
    Dates(Rc<crate::simpledate::Pattern>),
    /// Base64: for addresses, for mails (76 to a line), without the end
    Encoder(bool, bool, bool),
    Decoder(bool, bool),
    Collector(Collector),
    Stats(Stats),
    Object,
    /// (and how many words it has room for, as `size()` tells it; whether that was asked for)
    Bits(Vec<u64>, usize, bool),
    /// a vector of a `dense_vector` field, and whether its elements are floats (0), bytes or bits
    Vector(Vec<f32>, u8),
    /// the range of a match an intervals filter looks at: start, end, gaps
    Interval(i32, i32, i32),
    Cidr((crate::ip::Addr, crate::ip::Addr)),
    /// `grok` and `dissect`
    Extractor(Rc<host::Extractor>),
    /// `field('a.b')` of a document that is changed: the document, the path, whether it may be changed
    Path(V, Rc<str>, bool),
    Metadata(V),
    /// `_termStats`
    Terms(Rc<[Stats; 4]>, i32, i32),
    /// `IPAddress`
    Address(crate::ip::Addr),
    /// a class of `lang: painless` a script asks about by [`super::Kind`] only
    Version(Rc<str>),
}

impl PartialEq for Shared<Obj> {
    fn eq(&self, o: &Self) -> bool {
        self.same(o) || self.borrow().equals(&o.borrow())
    }
}

impl Eq for Shared<Obj> {}

impl Holds for Obj {
    fn take_inner(&mut self) -> Vec<V> {
        let mut out = Vec::new();
        self.inner(&mut |v| {
            if v.is_container() {
                out.push(v.clone())
            }
        });
        // (what held them goes first, so that these are the last)
        *self = Obj::Object;
        out
    }
}

fn uuid(a: u64, b: u64) -> String {
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        a >> 32,
        a >> 16 & 0xffff,
        a & 0xffff,
        b >> 48,
        b & 0xffff_ffff_ffff
    )
}

impl Obj {
    pub fn class_name(&self) -> &'static str {
        match self {
            Obj::Text(_, false) => "java.lang.StringBuilder",
            Obj::Text(_, true) => "java.lang.StringBuffer",
            Obj::Pattern(_) => "java.util.regex.Pattern",
            Obj::Matcher(_) => "java.util.regex.Matcher",
            Obj::Iter(i) => i.class_name(),
            Obj::Stream(s) => match s.of {
                ir::N::Int => "java.util.stream.IntStream",
                ir::N::Long => "java.util.stream.LongStream",
                ir::N::Double => "java.util.stream.DoubleStream",
                _ => "java.util.stream.Stream",
            },
            Obj::Builder(n, _) => match n {
                ir::N::Int => "java.util.stream.IntStream$Builder",
                ir::N::Long => "java.util.stream.LongStream$Builder",
                ir::N::Double => "java.util.stream.DoubleStream$Builder",
                _ => "java.util.stream.Stream$Builder",
            },
            Obj::Optional(of, _) => match of {
                Of::Int => "java.util.OptionalInt",
                Of::Long => "java.util.OptionalLong",
                Of::Double => "java.util.OptionalDouble",
                Of::Any => "java.util.Optional",
            },
            Obj::Fail(e, _) => class_of(&e.typ).unwrap_or("java.lang.Exception"),
            Obj::Whole(_) => "java.math.BigInteger",
            Obj::Exact(_) => "java.math.BigDecimal",
            Obj::Digits(..) => "java.math.MathContext",
            Obj::Enum(c, ..) => c,
            Obj::Uuid(..) => "java.util.UUID",
            Obj::Date(_) => "java.util.Date",
            Obj::Joiner { .. } => "java.util.StringJoiner",
            Obj::Tokens(..) => "java.util.StringTokenizer",
            Obj::Number(..) => "java.text.DecimalFormat",
            Obj::Dates(_) => "java.text.SimpleDateFormat",
            Obj::Encoder(..) => "java.util.Base64$Encoder",
            Obj::Decoder(..) => "java.util.Base64$Decoder",
            Obj::Collector(_) => "java.util.stream.Collector",
            Obj::Stats(s) => match s.of {
                Of::Int => "java.util.IntSummaryStatistics",
                Of::Long => "java.util.LongSummaryStatistics",
                Of::Double => "java.util.DoubleSummaryStatistics",
                Of::Any => "org.elasticsearch.script.StatsSummary",
            },
            Obj::Object => "java.lang.Object",
            Obj::Bits(..) => "java.util.BitSet",
            Obj::Vector(..) => "org.elasticsearch.script.field.vectors.DenseVector",
            Obj::Interval(..) => "org.elasticsearch.index.query.IntervalFilterScript$Interval",
            Obj::Cidr(_) => "org.elasticsearch.painless.api.CIDR",
            Obj::Extractor(_) => "org.elasticsearch.runtimefields.NamedGroupExtractor",
            Obj::Path(_, _, true) => "org.elasticsearch.script.field.WriteField",
            Obj::Path(..) => "org.elasticsearch.script.field.SourceMapField",
            Obj::Metadata(_) => "org.elasticsearch.script.Metadata",
            Obj::Terms(..) => "org.elasticsearch.script.ScriptTermStats",
            Obj::Address(_) => "org.elasticsearch.script.field.IPAddress",
            Obj::Version(_) => "org.elasticsearch.xpack.versionfield.Version",
        }
    }

    /// Whether it is compared by what it is, and may be a key.
    pub fn is_value(&self) -> bool {
        matches!(
            self,
            Obj::Whole(_)
                | Obj::Exact(_)
                | Obj::Uuid(..)
                | Obj::Date(_)
                | Obj::Enum(..)
                | Obj::Digits(..)
                | Obj::Bits(..)
                | Obj::Address(_)
                | Obj::Version(_)
                | Obj::Optional(_, None)
        )
    }

    /// (of those that hold no others)
    pub fn equals(&self, o: &Obj) -> bool {
        must(work_checked(1 + self.size().min(o.size()) / PIECE));
        match (self, o) {
            (Obj::Whole(a), Obj::Whole(b)) => a == b,
            (Obj::Exact(a), Obj::Exact(b)) => a == b,
            (Obj::Uuid(a, b), Obj::Uuid(c, d)) => (a, b) == (c, d),
            (Obj::Date(a), Obj::Date(b)) => a == b,
            (Obj::Enum(a, b, _), Obj::Enum(c, d, _)) => (a, b) == (c, d),
            (Obj::Digits(a, b), Obj::Digits(c, d)) => (a, b) == (c, d),
            (Obj::Bits(a, ..), Obj::Bits(b, ..)) => a == b,
            (Obj::Address(a), Obj::Address(b)) => a == b,
            (Obj::Version(a), Obj::Version(b)) => a == b,
            // (what is in one is compared by [`same`])
            (Obj::Optional(a, None), Obj::Optional(b, None)) => a == b,
            _ => false,
        }
    }

    pub fn order(&self, o: &Obj) -> Option<Ordering> {
        must(work_checked(1 + (self.size() + o.size()) / PIECE));
        Some(match (self, o) {
            (Obj::Whole(a), Obj::Whole(b)) => a.order(b),
            (Obj::Exact(a), Obj::Exact(b)) => a.order(b),
            (Obj::Uuid(a, b), Obj::Uuid(c, d)) => (*a as i64, *b as i64).cmp(&(*c as i64, *d as i64)),
            (Obj::Date(a), Obj::Date(b)) => a.cmp(b),
            (Obj::Enum(a, _, i), Obj::Enum(b, _, j)) if a == b => i.cmp(j),
            (Obj::Text(a, _), Obj::Text(b, _)) => a.cmp(b),
            (Obj::Version(a), Obj::Version(b)) => crate::version::key(a).cmp(&crate::version::key(b)),
            _ => return None,
        })
    }

    pub fn java_hash(&self) -> i32 {
        let long = |x: u64| (x ^ (x >> 32)) as i32;
        must(work_checked(1 + self.size() / PIECE));
        match self {
            Obj::Whole(w) => w.java_hash(),
            Obj::Exact(e) => e.java_hash(),
            Obj::Uuid(a, b) => long(a ^ b),
            Obj::Date(d) => long(*d as u64),
            Obj::Bits(b, ..) => {
                let h = b
                    .iter()
                    .enumerate()
                    .fold(1234u64, |h, (i, w)| h ^ w.wrapping_mul(i as u64 + 1));
                ((h >> 32) ^ h) as i32
            }
            Obj::Optional(_, None) => 0,
            Obj::Enum(_, n, _) => table::text_hash(n),
            Obj::Version(s) => table::text_hash(s),
            Obj::Digits(n, m) => (*n as i32).wrapping_add(table::text_hash(MODES[*m as usize]).wrapping_mul(59)),
            Obj::Address(a) => a.iter().fold(1i32, |h, b| h.wrapping_mul(31).wrapping_add(*b as i32)),
            o => (o as *const Obj as usize >> 4) as i32,
        }
    }

    /// For the table of a map: `hashCode` lets anyone make many of one hash.
    pub fn hash_into<H: std::hash::Hasher>(&self, h: &mut H) {
        use std::hash::Hash;
        match self {
            Obj::Whole(w) => w.hash(h),
            Obj::Exact(e) => (&e.n, e.scale).hash(h),
            Obj::Uuid(a, b) => (a, b).hash(h),
            Obj::Date(d) => d.hash(h),
            Obj::Bits(b, ..) => b.hash(h),
            Obj::Version(s) => s.hash(h),
            Obj::Address(a) => a.hash(h),
            o => h.write_i32(o.java_hash()),
        }
    }

    /// The bytes it takes beside its own place, and beside the values in it.
    pub fn size(&self) -> usize {
        match self {
            Obj::Text(u, _) => 2 * u.len(),
            Obj::Matcher(m) => 2 * m.text.len(),
            Obj::Whole(w) => w.size(),
            Obj::Exact(e) => e.n.size(),
            Obj::Tokens(s, _, by, _) => 2 * (s.len() + by.len()),
            Obj::Bits(b, ..) => 8 * b.len(),
            Obj::Vector(v, _) => 4 * v.len(),
            Obj::Version(s) => s.len(),
            Obj::Joiner { sep, ends, empty, text } => {
                let of = |t: &Option<String>| t.as_ref().map_or(0, String::len);
                sep.len() + ends.0.len() + ends.1.len() + of(empty) + of(text)
            }
            Obj::Fail(e, _) => e.reason.len(),
            Obj::Pattern(_) | Obj::Iter(_) | Obj::Stream(_) | Obj::Builder(..) | Obj::Optional(..) => 0,
            Obj::Collector(_) | Obj::Digits(..) | Obj::Enum(..) | Obj::Uuid(..) | Obj::Date(_) | Obj::Number(..) => 0,
            Obj::Dates(_) | Obj::Encoder(..) | Obj::Decoder(..) | Obj::Object | Obj::Interval(..) => 0,
            Obj::Cidr(_) | Obj::Extractor(_) | Obj::Path(..) | Obj::Metadata(_) | Obj::Terms(..) => 0,
            Obj::Stats(_) | Obj::Address(_) => 0,
        }
    }

    /// The bytes of its text, or more, without what is in it. (One may be in a list a thousand times.)
    pub fn long(&self) -> usize {
        match self {
            Obj::Text(u, _) => 6 * u.len() + 2,
            Obj::Pattern(p) => p.pattern.len(),
            Obj::Matcher(m) => 256 + m.re.pattern.len() + 3 * m.text.len(),
            Obj::Fail(e, _) => 128 + e.reason.len(),
            Obj::Whole(w) => 2 + w.bits() / 3,
            Obj::Exact(e) => {
                // (one that is less than 10^-6 or has a scale below zero is written with an exponent)
                let plain = (0..=e.precision() + 6).contains(&(e.scale as i64));
                32 + e.n.bits() / 3 + if plain { e.scale as usize } else { 0 }
            }
            Obj::Joiner { ends, empty, text, .. } => {
                let of = |t: &Option<String>| t.as_ref().map_or(0, String::len);
                ends.0.len() + ends.1.len() + of(empty) + of(text)
            }
            Obj::Bits(b, ..) => 2 + b.len() * 64 * 12,
            Obj::Vector(v, _) => 2 + v.len() * 24,
            Obj::Version(s) => 2 + 6 * s.len(),
            Obj::Stats(_) => 2048,
            Obj::Iter(_) | Obj::Stream(_) | Obj::Builder(..) | Obj::Optional(..) | Obj::Collector(_) => 128,
            Obj::Digits(..) | Obj::Enum(..) | Obj::Uuid(..) | Obj::Date(_) | Obj::Tokens(..) | Obj::Number(..) => 128,
            Obj::Dates(_) | Obj::Encoder(..) | Obj::Decoder(..) | Obj::Object | Obj::Interval(..) => 128,
            Obj::Cidr(_) | Obj::Extractor(_) | Obj::Path(..) | Obj::Metadata(_) | Obj::Terms(..) => 128,
            Obj::Address(_) => 128,
        }
    }

    pub fn text(&self) -> EsResult<String> {
        let hash = || format!("{}@{:x}", self.class_name(), self.java_hash());
        Ok(match self {
            Obj::Text(u, _) => {
                work_checked(u.len() / PIECE)?;
                made(u.len());
                check_made()?;
                String::from_utf16_lossy(u)
            }
            Obj::Pattern(p) => p.pattern.to_string(),
            Obj::Matcher(m) => {
                let (from, to) = m.range();
                let last = m.group(0).ok().flatten().map_or(String::new(), |(a, b)| m.piece(a, b));
                format!(
                    "java.util.regex.Matcher[pattern={} region={from},{to} lastmatch={last}]",
                    m.re.pattern
                )
            }
            // (with what is in it: see [`V::say`])
            Obj::Optional(..) => format!("{}.empty", self.class_name().rsplit('.').next().unwrap_or_default()),
            Obj::Fail(e, _) => match e.reason == NO_REASON {
                true => self.class_name().into(),
                false => format!("{}: {}", self.class_name(), e.reason),
            },
            Obj::Whole(w) => w.text(10),
            Obj::Exact(e) => e.text(false),
            Obj::Digits(n, m) => format!("precision={n} roundingMode={}", MODES[*m as usize]),
            Obj::Enum(_, n, _) => n.to_string(),
            Obj::Uuid(a, b) => uuid(*a, *b),
            Obj::Date(ms) => crate::datefmt::items("EEE MMM dd HH:mm:ss 'GMT' yyyy")
                .map(|i| crate::datefmt::print(&i, *ms, &crate::tz::Zone::UTC))
                .unwrap_or_default(),
            Obj::Joiner { ends, empty, text, .. } => match (text, empty) {
                (Some(t), _) => format!("{}{t}{}", ends.0, ends.1),
                (None, Some(e)) => e.clone(),
                (None, None) => format!("{}{}", ends.0, ends.1),
            },
            Obj::Stats(s) => {
                let name = self.class_name().rsplit('.').next().unwrap_or_default();
                let (min, max) = (s.end(true), s.end(false));
                let f = |x: f64| super::format::format("%f", &V::Num(x));
                match s.of {
                    Of::Int | Of::Long => format!(
                        "{name}{{count={}, sum={}, min={}, average={}, max={}}}",
                        s.n,
                        s.whole,
                        min.text()?,
                        f(s.mean())?,
                        max.text()?
                    ),
                    _ => format!(
                        "{name}{{count={}, sum={}, min={}, average={}, max={}}}",
                        s.n,
                        f(s.sum.total())?,
                        f(s.min)?,
                        f(s.mean())?,
                        f(s.max)?
                    ),
                }
            }
            Obj::Bits(b, ..) => {
                let l: Vec<String> = bits(b).map(|i| i.to_string()).collect();
                format!("{{{}}}", l.join(", "))
            }
            Obj::Vector(v, _) => {
                let l: Vec<String> = v.iter().map(|x| num::float_text(*x)).collect();
                format!("[{}]", l.join(", "))
            }
            Obj::Address(a) => crate::ip::format(a),
            Obj::Version(s) => s.to_string(),
            _ => hash(),
        })
    }

    /// Whether an answer can have it.
    pub fn printable(&self) -> bool {
        matches!(
            self,
            Obj::Whole(_)
                | Obj::Exact(_)
                | Obj::Uuid(..)
                | Obj::Date(_)
                | Obj::Text(..)
                | Obj::Enum(..)
                | Obj::Vector(..)
                | Obj::Address(_)
                | Obj::Version(_)
        )
    }

    pub fn json(&self) -> J {
        match self {
            Obj::Whole(w) => match w.exact() {
                Some(i) => J::from(i),
                None => crate::jsonin::from_str(&w.text(10)).unwrap_or(J::Null),
            },
            Obj::Exact(e) => crate::jsonin::from_str(&e.text(false)).unwrap_or(J::Null),
            Obj::Date(ms) => J::String(crate::datemath::format_date(None, *ms, &crate::tz::Zone::UTC)),
            Obj::Vector(v, _) => J::Array(v.iter().map(|x| V::F32(*x).json()).collect()),
            o => J::String(o.text().unwrap_or_default()),
        }
    }

    /// Whether it may hold other values. (Every kind is named here: one more has to say it, and [`Obj::inner`] to show
    /// them.)
    pub fn holds(&self) -> bool {
        match self {
            Obj::Iter(_) | Obj::Stream(_) | Obj::Builder(..) | Obj::Optional(..) | Obj::Collector(_) => true,
            Obj::Path(..) | Obj::Metadata(_) => true,
            Obj::Text(..) | Obj::Pattern(_) | Obj::Matcher(_) | Obj::Fail(..) | Obj::Whole(_) | Obj::Exact(_) => false,
            Obj::Digits(..) | Obj::Enum(..) | Obj::Uuid(..) | Obj::Date(_) | Obj::Joiner { .. } => false,
            Obj::Tokens(..) | Obj::Number(..) | Obj::Dates(_) | Obj::Encoder(..) | Obj::Decoder(..) => false,
            Obj::Stats(_) | Obj::Object | Obj::Bits(..) | Obj::Vector(..) | Obj::Interval(..) => false,
            Obj::Cidr(_) | Obj::Extractor(_) | Obj::Terms(..) | Obj::Address(_) | Obj::Version(_) => false,
        }
    }

    pub fn inner(&self, f: &mut dyn FnMut(&V)) {
        match self {
            Obj::Iter(i) => i.inner(f),
            Obj::Stream(s) => s.inner(f),
            Obj::Builder(_, l) => l.iter().for_each(f),
            Obj::Optional(_, v) => v.iter().for_each(f),
            Obj::Collector(c) => c.inner(f),
            Obj::Path(v, ..) | Obj::Metadata(v) => f(v),
            o => debug_assert!(!o.holds()),
        }
    }
}

fn bits(b: &[u64]) -> impl Iterator<Item = usize> + '_ {
    let one = |(i, w): (usize, &u64)| {
        let w = *w;
        (0..64).filter(move |k| w >> k & 1 == 1).map(move |k| i * 64 + k)
    };
    b.iter().enumerate().flat_map(one)
}

/// `Integer.MAX_VALUE` and the like of an exact number.
fn within(x: Option<i64>, lo: i64, hi: i64, what: &str) -> EsResult<i64> {
    x.filter(|n| (lo..=hi).contains(n))
        .ok_or_else(|| thrown("arithmetic_exception", what))
}

pub fn unbase64(s: &str, url: bool, mime: bool) -> EsResult<Vec<u8>> {
    use base64::engine::{general_purpose as g, DecodePaddingMode as P, GeneralPurpose};
    use base64::{alphabet, Engine};
    let how = g::GeneralPurposeConfig::new()
        .with_decode_padding_mode(P::Indifferent)
        .with_decode_allow_trailing_bits(true);
    let alphabet = if url { &alphabet::URL_SAFE } else { &alphabet::STANDARD };
    let known = |c: &char| c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '=');
    let kept: String = match mime {
        true => s.chars().filter(known).collect(),
        false => s.to_string(),
    };
    GeneralPurpose::new(alphabet, how).decode(kept.as_bytes()).map_err(|e| {
        let reason = match e {
            base64::DecodeError::InvalidByte(i, b'=') => {
                format!("Input byte array has wrong 4-byte ending unit at {i}")
            }
            base64::DecodeError::InvalidByte(_, b) => format!("Illegal base64 character {b:x}"),
            base64::DecodeError::InvalidLength(_) => "Last unit does not have enough valid bits".into(),
            _ => "Input byte array has incorrect ending byte".into(),
        };
        thrown("illegal_argument_exception", reason)
    })
}

/// The bytes of a `byte[]`.
pub fn bytes(v: &V) -> EsResult<Vec<u8>> {
    match v {
        V::Arr(l, _) => {
            work_checked(l.borrow().len())?;
            Ok(l.borrow().iter().map(|b| num::int(b).unwrap_or(0) as u8).collect())
        }
        _ => Err(thrown("null_pointer_exception", NO_REASON)),
    }
}

pub fn byte_array(b: &[u8]) -> EsResult<V> {
    copied(b.len())?;
    let l = b.iter().map(|b| V::I8(*b as i8)).collect();
    Ok(V::arr(l, table().of_prim(Prim::Byte).array()))
}

pub fn mode(v: Option<&V>) -> Option<u8> {
    match v {
        Some(V::Obj(o)) => match &*o.borrow() {
            Obj::Enum("java.math.RoundingMode", _, i) => Some(*i),
            _ => None,
        },
        _ => None,
    }
}

pub fn whole_of(v: &V) -> EsResult<Whole> {
    match v {
        V::Obj(o) => match &*o.borrow() {
            Obj::Whole(w) => work_checked(w.size() / PIECE).map(|()| w.clone()),
            _ => Err(call::class_cast(v, "java.math.BigInteger")),
        },
        V::Big(u) => Ok(Whole::from(*u)),
        V::Null => Err(thrown("null_pointer_exception", NO_REASON)),
        v => Err(call::class_cast(v, "java.math.BigInteger")),
    }
}

fn exact_of(v: &V) -> EsResult<Exact> {
    match v {
        V::Obj(o) => match &*o.borrow() {
            Obj::Exact(e) => work_checked(e.n.size() / PIECE).map(|()| e.clone()),
            _ => Err(call::class_cast(v, "java.math.BigDecimal")),
        },
        V::Null => Err(thrown("null_pointer_exception", NO_REASON)),
        v => Err(call::class_cast(v, "java.math.BigDecimal")),
    }
}

pub fn big(w: Whole) -> V {
    V::obj(Obj::Whole(w))
}

fn exact(e: Exact) -> V {
    V::obj(Obj::Exact(e))
}

/// The digits and the rounding of a `MathContext`.
fn context(v: Option<&V>) -> Option<(i64, u8)> {
    match v {
        Some(V::Obj(o)) => match &*o.borrow() {
            Obj::Digits(n, m) => Some((*n, *m)),
            _ => None,
        },
        _ => None,
    }
}

/// A method of a `BigInteger`.
pub fn on_whole(w: &Whole, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let int = |i: usize| a.get(i).and_then(num::int).unwrap_or(0);
    let other = || whole_of(&a[0]);
    let one = Whole::from(1u64);
    let bit = |n: i64| match n < 0 {
        true => Err(thrown("arithmetic_exception", "Negative bit address")),
        false => one.shift(n),
    };
    let positive = |m: &Whole| match m.sign() {
        1 => Ok(()),
        _ => Err(thrown("arithmetic_exception", "BigInteger: modulus not positive")),
    };
    let modulo = |x: &Whole, m: &Whole| -> EsResult<Whole> {
        let r = x.div(m)?.1;
        if r.sign() < 0 {
            r.add(m)
        } else {
            Ok(r)
        }
    };
    Ok(Some(match name {
        "abs" => big(w.clone().abs()),
        "negate" => big(w.clone().neg()),
        "add" => big(w.add(&other()?)?),
        "subtract" => big(w.sub(&other()?)?),
        "multiply" => big(w.mul(&other()?)?),
        "divide" => big(w.div(&other()?)?.0),
        "remainder" => big(w.div(&other()?)?.1),
        "divideAndRemainder" => {
            let (q, r) = w.div(&other()?)?;
            V::arr(vec![big(q), big(r)], table().full("java.math.BigInteger").array())
        }
        "mod" => {
            let m = other()?;
            positive(&m)?;
            big(modulo(w, &m)?)
        }
        "modPow" => {
            let (mut e, m) = (other()?, whole_of(&a[1])?);
            positive(&m)?;
            if m == one {
                return Ok(Some(big(Whole::default())));
            }
            let mut base = modulo(w, &m)?;
            if e.sign() < 0 {
                base = inverse(&base, &m)?;
                e = e.neg();
            }
            let mut out = modulo(&one, &m)?;
            for i in (0..e.bits()).rev() {
                out = modulo(&out.mul(&out)?, &m)?;
                if e.bit(i) {
                    out = modulo(&out.mul(&base)?, &m)?;
                }
            }
            big(out)
        }
        "modInverse" => {
            let m = other()?;
            positive(&m)?;
            big(inverse(&modulo(w, &m)?, &m)?)
        }
        "gcd" => big(w.gcd(&other()?)?),
        "pow" => match int(0) {
            n if n < 0 => return Err(thrown("arithmetic_exception", "Negative exponent")),
            n => big(w.pow(n as u32)?),
        },
        "min" => match w.order(&other()?).is_le() {
            true => big(w.clone()),
            false => a[0].clone(),
        },
        "max" => match w.order(&other()?).is_ge() {
            true => big(w.clone()),
            false => a[0].clone(),
        },
        "and" => big(w.bitwise(&other()?, |a, b| a & b)),
        "or" => big(w.bitwise(&other()?, |a, b| a | b)),
        "xor" => big(w.bitwise(&other()?, |a, b| a ^ b)),
        "andNot" => big(w.bitwise(&other()?, |a, b| a & !b)),
        "not" => big(w.bitwise(&Whole::default(), |a, _| !a)),
        "setBit" => big(w.bitwise(&bit(int(0))?, |a, b| a | b)),
        "clearBit" => big(w.bitwise(&bit(int(0))?, |a, b| a & !b)),
        "flipBit" => big(w.bitwise(&bit(int(0))?, |a, b| a ^ b)),
        "testBit" => match int(0) {
            n if n < 0 => return Err(thrown("arithmetic_exception", "Negative bit address")),
            n => V::Bool(w.shift(-n)?.bytes().last().is_some_and(|b| b & 1 == 1)),
        },
        "shiftLeft" => big(w.shift(int(0))?),
        "shiftRight" => big(w.shift(-int(0))?),
        "signum" => V::I32(w.sign()),
        "bitLength" => V::I32(match w.sign() {
            -1 => w.add(&one)?.bits(),
            _ => w.bits(),
        } as i32),
        "bitCount" => {
            let b = w.bytes();
            let flip = if w.sign() < 0 { 255 } else { 0 };
            V::I32(b.iter().map(|b| (b ^ flip).count_ones()).sum::<u32>() as i32)
        }
        "getLowestSetBit" => {
            let b = w.bytes();
            V::I32(match b.iter().rev().position(|b| *b != 0) {
                Some(i) => (i * 8) as i32 + b[b.len() - 1 - i].trailing_zeros() as i32,
                None => -1,
            })
        }
        "toByteArray" => byte_array(&w.bytes())?,
        "toString" if a.len() == 1 => V::str(w.text(match int(0) {
            r @ 2..=36 => r as u32,
            _ => 10,
        })),
        "intValueExact" => V::I32(within(
            w.exact(),
            i32::MIN as i64,
            i32::MAX as i64,
            "BigInteger out of int range",
        )? as i32),
        "longValueExact" => V::Int(within(w.exact(), i64::MIN, i64::MAX, "BigInteger out of long range")?),
        "shortValueExact" => V::I16(within(
            w.exact(),
            i16::MIN as i64,
            i16::MAX as i64,
            "BigInteger out of short range",
        )? as i16),
        "byteValueExact" => V::I8(within(
            w.exact(),
            i8::MIN as i64,
            i8::MAX as i64,
            "BigInteger out of byte range",
        )? as i8),
        "intValue" => V::I32(w.low() as i32),
        "longValue" => V::Int(w.low()),
        "shortValue" => V::I16(w.low() as i16),
        "byteValue" => V::I8(w.low() as i8),
        "doubleValue" => V::Num(w.double()),
        "floatValue" => V::F32(w.text(10).parse().unwrap_or(f32::NAN)),
        _ => return Ok(None),
    }))
}

fn inverse(w: &Whole, m: &Whole) -> EsResult<Whole> {
    let (mut a, mut b) = (m.clone(), w.clone());
    let (mut x, mut y) = (Whole::default(), Whole::from(1u64));
    while !b.is_zero() {
        let (q, r) = a.div(&b)?;
        a = std::mem::replace(&mut b, r);
        let z = x.sub(&q.mul(&y)?)?;
        x = std::mem::replace(&mut y, z);
    }
    if a != Whole::from(1u64) {
        return Err(thrown("arithmetic_exception", "BigInteger not invertible."));
    }
    if x.sign() < 0 {
        x.add(m)
    } else {
        Ok(x)
    }
}

/// The low 64 bits of its whole part. (Those of a multiple of 10^64 are zero.)
pub fn low(e: &Exact) -> EsResult<i64> {
    match e.scale <= -64 {
        true => Ok(0),
        false => Ok(e.whole(false)?.low()),
    }
}

fn on_exact(e: &Exact, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let int = |i: usize| a.get(i).and_then(num::int).unwrap_or(0);
    let other = || exact_of(&a[0]);
    let how = context(a.last());
    let (digits, rounding) = how.unwrap_or((0, HALF_UP));
    let done = |x: Exact| x.round(digits, rounding).map(exact);
    let whole = |lo: i64, hi: i64| -> EsResult<i64> {
        let w = e.whole(true)?;
        within(w.exact(), lo, hi, "Overflow")
    };
    Ok(Some(match name {
        "abs" => done(if e.n.sign() < 0 { e.neg() } else { e.clone() })?,
        "negate" => done(e.neg())?,
        "plus" | "round" => done(e.clone())?,
        "add" => done(e.add(&other()?)?)?,
        "subtract" => done(e.add(&other()?.neg())?)?,
        "multiply" => done(e.mul(&other()?)?)?,
        "divide" => exact(e.div(&other()?, digits, rounding)?),
        "divideToIntegralValue" => exact(e.whole_div_to(&other()?, digits)?.0),
        "remainder" => exact(e.whole_div_to(&other()?, digits)?.1),
        "divideAndRemainder" => {
            let (q, r) = e.whole_div_to(&other()?, digits)?;
            V::arr(vec![exact(q), exact(r)], table().full("java.math.BigDecimal").array())
        }
        "pow" if digits > 0 => exact(e.pow_to(int(0), digits, rounding)?),
        "pow" => match int(0) {
            n if !(0..=999_999_999).contains(&n) => return Err(thrown("arithmetic_exception", "Invalid operation")),
            n => done(Exact::of(e.n.pow(n as u32)?, super::exact::scale(e.scale as i64 * n)?))?,
        },
        "min" => match e.order(&other()?).is_le() {
            true => exact(e.clone()),
            false => a[0].clone(),
        },
        "max" => match e.order(&other()?).is_ge() {
            true => exact(e.clone()),
            false => a[0].clone(),
        },
        "movePointLeft" | "movePointRight" => {
            let by = if name == "movePointLeft" { int(0) } else { -int(0) };
            let x = match by {
                0 => return Ok(Some(exact(e.clone()))),
                _ => Exact::of(e.n.clone(), placed(&e.n, e.scale as i64 + by)?),
            };
            exact(if x.scale < 0 { x.scaled(0, 7)? } else { x })
        }
        "scaleByPowerOfTen" => exact(Exact::of(e.n.clone(), placed(&e.n, e.scale as i64 - int(0))?)),
        "setScale" => exact(e.scaled(int(0), mode(a.get(1)).unwrap_or(7))?),
        "stripTrailingZeros" => exact(e.strip()?),
        "ulp" => exact(Exact::of(Whole::from(1u64), e.scale)),
        "scale" => V::I32(e.scale),
        "precision" => V::I32(e.precision() as i32),
        "signum" => V::I32(e.n.sign()),
        "toBigInteger" => big(e.whole(false)?),
        "toBigIntegerExact" => big(e.whole(true)?),
        "toPlainString" => V::str(e.plain()),
        "toEngineeringString" => V::str(e.text(true)),
        "intValueExact" => V::I32(whole(i32::MIN as i64, i32::MAX as i64)? as i32),
        "longValueExact" => V::Int(whole(i64::MIN, i64::MAX)?),
        "shortValueExact" => V::I16(whole(i16::MIN as i64, i16::MAX as i64)? as i16),
        "byteValueExact" => V::I8(whole(i8::MIN as i64, i8::MAX as i64)? as i8),
        "doubleValue" => V::Num(e.double()),
        "floatValue" => V::F32(e.text(false).parse().unwrap_or(f32::NAN)),
        "intValue" => V::I32(low(e)? as i32),
        "longValue" => V::Int(low(e)?),
        "shortValue" => V::I16(low(e)? as i16),
        "byteValue" => V::I8(low(e)? as i8),
        _ => return Ok(None),
    }))
}

fn on_matcher(run: &mut Run, of: &Shared<Obj>, name: &str, a: &[V], this: &V) -> EsResult<Option<V>> {
    let mut o = of.changing()?;
    let Obj::Matcher(m) = &mut *o else { return Ok(None) };
    let int = |i: usize| a.get(i).and_then(num::int).unwrap_or(0);
    let _ = run;
    Ok(Some(match name {
        "find" if a.is_empty() => V::Bool(m.find()?),
        "find" => {
            let at = int(0);
            if at < 0 || at > m.text.len() as i64 {
                return Err(thrown("index_out_of_bounds_exception", "Illegal start index"));
            }
            V::Bool(m.find_from(at as usize)?)
        }
        "matches" => V::Bool(m.at_start(true)?),
        "lookingAt" => V::Bool(m.at_start(false)?),
        "group" | "namedGroup" => {
            let n = match name {
                "namedGroup" => m.named(&text::seq(a, 0)?)?,
                _ => int(0),
            };
            match m.group(n)? {
                Some((from, to)) => V::str(m.piece(from, to)),
                None => V::Null,
            }
        }
        "start" => V::I32(m.group(int(0))?.map_or(-1, |g| g.0 as i32)),
        "end" => V::I32(m.group(int(0))?.map_or(-1, |g| g.1 as i32)),
        "groupCount" => V::I32(m.re.groups as i32 - 1),
        "pattern" => V::obj(Obj::Pattern(m.re.clone())),
        "reset" => {
            m.reset();
            this.clone()
        }
        "region" => {
            let (from, to) = (int(0), int(1));
            let n = m.text.len() as i64;
            if from < 0 || from > n {
                return Err(thrown("index_out_of_bounds_exception", "start"));
            }
            if to < from || to > n {
                return Err(thrown("index_out_of_bounds_exception", "end"));
            }
            m.reset();
            m.region(from as usize, to as usize);
            this.clone()
        }
        "regionStart" => V::I32(m.range().0 as i32),
        "regionEnd" => V::I32(m.range().1 as i32),
        "hasAnchoringBounds" => V::Bool(true),
        "hasTransparentBounds" => V::Bool(false),
        "replaceAll" | "replaceFirst" => {
            let with = text::seq(a, 0)?;
            m.reset();
            let (mut out, mut end) = (String::new(), 0);
            while m.find()? {
                let (from, to) = m.group(0)?.unwrap_or_default();
                out.push_str(&m.piece(end, from));
                // (groups that are not there leave nothing of a long replacement)
                work_checked(1 + with.len() / PIECE)?;
                expand(m, &with, &mut out)?;
                check_len(out.len())?;
                work_checked(1 + out.len() / 4096)?;
                end = to;
                if name == "replaceFirst" {
                    break;
                }
            }
            out.push_str(&m.piece(end, m.text.len()));
            check_len(out.len())?;
            m.reset();
            V::str(out)
        }
        _ => return Ok(None),
    }))
}

/// What a replacement (`$1`, `${name}`) stands for at a match.
fn expand(m: &Matcher, with: &str, out: &mut String) -> EsResult<()> {
    let bad = |what: &str| Err(thrown("illegal_argument_exception", what));
    let mut c = with.chars().peekable();
    while let Some(x) = c.next() {
        match x {
            '\\' => match c.next() {
                Some(x) => out.push(x),
                None => return bad("character to be escaped is missing"),
            },
            '$' => {
                let n = match c.peek() {
                    Some('{') => {
                        c.next();
                        let mut name = String::new();
                        while let Some(x) = c.peek().filter(|x| x.is_ascii_alphanumeric()) {
                            name.push(*x);
                            c.next();
                        }
                        if name.is_empty() {
                            return bad("named capturing group is missing trailing '}'");
                        }
                        if c.next() != Some('}') {
                            return bad("named capturing group is missing trailing '}'");
                        }
                        m.named(&name)?
                    }
                    Some(d) if d.is_ascii_digit() => {
                        let mut n = d.to_digit(10).unwrap_or(0) as i64;
                        c.next();
                        while let Some(d) = c.peek().and_then(|d| d.to_digit(10)) {
                            // (as many digits as there is such a group)
                            if n * 10 + d as i64 > m.re.groups as i64 - 1 {
                                break;
                            }
                            n = n * 10 + d as i64;
                            c.next();
                        }
                        n
                    }
                    Some(_) => return bad("Illegal group reference"),
                    None => return bad("Illegal group reference: group index is missing"),
                };
                if let Some((from, to)) = m.group(n)? {
                    out.push_str(&m.piece(from, to));
                }
            }
            x => out.push(x),
        }
        check_len(out.len())?;
    }
    Ok(())
}

/// `Pattern.split`
fn split(re: &Rc<Regex>, s: &str, limit: i64) -> EsResult<Vec<V>> {
    let mut m = Matcher::new(re.clone(), s)?;
    let (mut out, mut at) = (Vec::new(), 0);
    while m.find()? {
        let (from, to) = m.group(0)?.unwrap_or_default();
        if limit > 0 && out.len() as i64 == limit - 1 {
            break;
        }
        if at == 0 && from == 0 && to == 0 {
            continue;
        }
        grown(out.len(), "list")?;
        copied(3)?;
        out.push(V::str(m.piece(at, from)));
        at = to;
    }
    if at == 0 && out.is_empty() {
        return Ok(vec![V::str(s)]);
    }
    out.push(V::str(m.piece(at, m.text.len())));
    if limit == 0 {
        while matches!(out.last(), Some(V::Str(s)) if s.is_empty()) {
            out.pop();
        }
    }
    Ok(out)
}

/// `BigInteger`, `UUID` and the like by their methods; `None`: there is no such one here.
pub fn method(run: &mut Run, this: &V, of: &Shared<Obj>, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let int = |i: usize| a.get(i).and_then(num::int).unwrap_or(0);
    let flag = |b: bool| Ok(Some(V::Bool(b)));
    if matches!(&*of.borrow(), Obj::Text(..)) {
        return text::build(of, name, a, this);
    }
    if matches!(&*of.borrow(), Obj::Matcher(_)) {
        return on_matcher(run, of, name, a, this);
    }
    if matches!(&*of.borrow(), Obj::Iter(_)) {
        return coll::on_iter(run, of, name, a);
    }
    if matches!(&*of.borrow(), Obj::Stream(_)) {
        return stream::method(run, of, name, a);
    }
    // (those that call functions of the script, which may use the object)
    let optional = match &*of.borrow() {
        Obj::Optional(k, v) => Some((*k, v.clone())),
        _ => None,
    };
    if let Some((k, v)) = optional {
        return on_optional(run, this, k, v, name, a);
    }
    // (those that are changed)
    if matches!(name, "add" | "accept") && matches!(&*of.borrow(), Obj::Builder(..)) {
        if let Obj::Builder(_, l) = &mut *of.putting(false, a)? {
            grown(l.len(), "list")?;
            l.push(a[0].clone());
        }
        return Ok(Some(if name == "add" { this.clone() } else { V::Null }));
    }
    match &mut *of.changing()? {
        Obj::Builder(n, l) if name == "build" => return Ok(Some(stream::of(*n, std::mem::take(l)))),
        Obj::Joiner { sep, text, empty, .. } => match name {
            "add" | "merge" => {
                let more = match (&a[0], name) {
                    (V::Null, "merge") => return Err(thrown("null_pointer_exception", NO_REASON)),
                    (V::Obj(o), "merge") => {
                        let there = match o.try_borrow().as_deref() {
                            Some(Obj::Joiner { text, .. }) => text.clone(),
                            Some(_) => None,
                            // (it is this one)
                            None => text.clone(),
                        };
                        match there {
                            Some(t) => t,
                            None => return Ok(Some(this.clone())),
                        }
                    }
                    (V::Null, _) => "null".into(),
                    _ => text::seq(a, 0)?.to_string(),
                };
                let len = sep.len() + more.len();
                work_checked(1 + len / PIECE)?;
                made(len);
                check_made()?;
                match text {
                    Some(t) => {
                        check_len(t.len() + len)?;
                        t.push_str(sep);
                        t.push_str(&more);
                    }
                    None => *text = Some(more),
                }
                return Ok(Some(this.clone()));
            }
            "setEmptyValue" => {
                if matches!(a.first(), Some(V::Null)) {
                    return Err(thrown("null_pointer_exception", "The empty value must not be null"));
                }
                let text = text::seq(a, 0)?;
                made(text.len());
                check_made()?;
                *empty = Some(text.to_string());
                return Ok(Some(this.clone()));
            }
            _ => {}
        },
        Obj::Date(ms) if name == "setTime" => {
            *ms = int(0);
            return Ok(Some(V::Null));
        }
        Obj::Tokens(s, at, between, too) => {
            if name == "nextToken" && a.len() == 1 {
                *between = marks(&text::seq(a, 0)?);
            }
            let skip = |mut at: usize| {
                while !*too && at < s.len() && between.binary_search(&s[at]).is_ok() {
                    at += 1;
                }
                at
            };
            let end = |from: usize| {
                let mut to = from;
                while to < s.len() && between.binary_search(&s[to]).is_err() {
                    to += 1;
                }
                match to == from && *too {
                    true => (to + 1).min(s.len()),
                    false => to,
                }
            };
            let all = name == "countTokens";
            let far = if all { s.len() } else { end(skip(*at)) };
            work_checked((far - *at) / PIECE)?;
            return Ok(Some(match name {
                "hasMoreTokens" | "hasMoreElements" => V::Bool(skip(*at) < s.len()),
                "nextToken" | "nextElement" => {
                    let from = skip(*at);
                    if from >= s.len() {
                        return Err(thrown("no_such_element_exception", NO_REASON));
                    }
                    let to = end(from);
                    *at = to;
                    text::said(&s[from..to])
                }
                "countTokens" => {
                    let (mut n, mut i) = (0, skip(*at));
                    while i < s.len() {
                        n += 1;
                        i = skip(end(i));
                    }
                    V::I32(n)
                }
                _ => return Ok(None),
            }));
        }
        Obj::Stats(s) => match name {
            "accept" => {
                s.add(&a[0]);
                return Ok(Some(V::Null));
            }
            "combine" => {
                if matches!(a[0], V::Null) {
                    let why = "Cannot read field \"count\" because \"other\" is null";
                    return Err(thrown("null_pointer_exception", why));
                }
                if let V::Obj(o) = &a[0] {
                    let o = match o.try_borrow().as_deref() {
                        Some(Obj::Stats(o)) => o.clone(),
                        _ => s.clone(),
                    };
                    s.join(&o);
                }
                return Ok(Some(V::Null));
            }
            _ => {}
        },
        Obj::Bits(b, room, asked) => return on_bits(b, (room, asked), name, a, this),
        _ => {}
    }
    if name == "clone" {
        if let Obj::Date(ms) = &*of.borrow() {
            return Ok(Some(V::obj(Obj::Date(*ms))));
        }
    }
    let o = of.borrow();
    Ok(Some(match (&*o, name) {
        (Obj::Whole(w), _) => return on_whole(w, name, a),
        (Obj::Exact(e), _) => return on_exact(e, name, a),
        (Obj::Pattern(_), "matcher") if matches!(a, [V::Null]) => return Err(call::no_text()),
        (Obj::Pattern(p), "matcher") => V::obj(Obj::Matcher(Matcher::new(p.clone(), &text::seq(a, 0)?)?)),
        (Obj::Pattern(p), "pattern") => V::str(&p.pattern),
        (Obj::Pattern(p), "flags") => V::I32(p.flags as i32),
        (Obj::Pattern(p), "asPredicate") => V::fun(call::Fun::Matches(p.clone())),
        (Obj::Pattern(p), "split") => V::arr(split(p, &text::seq(a, 0)?, int(1))?, types::known().string.array()),
        (Obj::Pattern(p), "splitAsStream") => stream::of(ir::N::Def, split(p, &text::seq(a, 0)?, 0)?),
        (Obj::Fail(e, _), "getMessage" | "getLocalizedMessage") => match e.reason == NO_REASON {
            true => V::Null,
            false => V::str(&e.reason),
        },
        (Obj::Fail(..), "getStackTrace") => V::arr(Vec::new(), table().full("java.lang.StackTraceElement").array()),
        (Obj::Enum(_, n, _), "name") => V::str(n),
        (Obj::Enum(_, _, i), "ordinal") => V::I32(*i as i32),
        (Obj::Digits(n, _), "getPrecision") => V::I32(*n as i32),
        (Obj::Digits(_, m), "getRoundingMode") => rounding(*m),
        (Obj::Uuid(_, b), "getLeastSignificantBits") => V::Int(*b as i64),
        (Obj::Uuid(a, _), "getMostSignificantBits") => V::Int(*a as i64),
        (Obj::Uuid(a, _), "version") => V::I32((a >> 12 & 15) as i32),
        (Obj::Uuid(_, b), "variant") => V::I32(((b >> (64 - (b >> 62)).min(63)) & (*b as i64 >> 63) as u64) as i32),
        (Obj::Uuid(a, b), "timestamp" | "clockSequence" | "node") => match a >> 12 & 15 {
            1 => match name {
                "timestamp" => V::Int(((a & 0xfff) << 48 | (a >> 16 & 0xffff) << 32 | a >> 32) as i64),
                "clockSequence" => V::I32((b >> 48 & 0x3fff) as i32),
                _ => V::Int((b & 0xffff_ffff_ffff) as i64),
            },
            _ => return Err(thrown("unsupported_operation_exception", "Not a time-based UUID")),
        },
        (Obj::Date(ms), "getTime") => V::Int(*ms),
        (Obj::Date(ms), "before" | "after") => match &a[0] {
            V::Obj(o) => match &*o.borrow() {
                Obj::Date(o) => V::Bool(if name == "before" { ms < o } else { ms > o }),
                _ => return Ok(None),
            },
            _ => return Err(thrown("null_pointer_exception", NO_REASON)),
        },
        (Obj::Joiner { .. }, "length") => {
            V::I32(text::len(&work_checked(o.size() / PIECE).and_then(|()| o.text())?) as i32)
        }
        (Obj::Number(f, _), "format") => V::str(match &a[0] {
            V::Num(x) => f.f64(*x),
            V::F32(x) => f.f64(*x as f64),
            v => match num::int(v) {
                Some(i) => f.i64(i),
                None => match as_f64(v) {
                    Some(x) => f.f64(x),
                    None => {
                        return Err(thrown(
                            "illegal_argument_exception",
                            "Cannot format given Object as a Number",
                        ))
                    }
                },
            },
        }),
        (Obj::Number(_, p), "toPattern") => V::Str(p.clone()),
        (Obj::Number(f, _), "parse") => {
            let s = text::seq(a, 0)?;
            match (f.read(&s), s.parse::<i64>()) {
                // (one that no `double` holds is what it says)
                (Some(x), Ok(n)) if n as f64 == x => V::Int(n),
                (Some(x), _) if x.fract() == 0.0 && x.abs() < 9e18 => V::Int(x as i64),
                (Some(x), _) => V::Num(x),
                (None, _) => return Err(thrown("parse_exception", format!("Unparseable number: \"{s}\""))),
            }
        }
        (Obj::Dates(p), "format") => {
            let ms = match &a[0] {
                V::Obj(o) => match &*o.borrow() {
                    Obj::Date(ms) => *ms,
                    _ => return Ok(None),
                },
                v => match num::int(v) {
                    Some(ms) => ms,
                    None => {
                        return Err(thrown(
                            "illegal_argument_exception",
                            "Cannot format given Object as a Date",
                        ))
                    }
                },
            };
            V::str(p.print(ms))
        }
        (Obj::Dates(p), "parse") => {
            let s = text::seq(a, 0)?;
            match p.parse(&s, crate::util::now_ms() as i64) {
                Some(ms) => V::obj(Obj::Date(ms)),
                None => return Err(thrown("parse_exception", format!("Unparseable date: \"{s}\""))),
            }
        }
        (Obj::Dates(p), "toPattern") => V::Str(p.text().clone()),
        (Obj::Encoder(url, mime, _), "withoutPadding") => V::obj(Obj::Encoder(*url, *mime, true)),
        (Obj::Encoder(url, mime, open), "encodeToString") => {
            use base64::{engine::general_purpose as g, Engine};
            let b = bytes(&a[0])?;
            let mut s = match url {
                true => g::URL_SAFE.encode(b),
                false => g::STANDARD.encode(b),
            };
            if *open {
                s.truncate(s.trim_end_matches('=').len());
            }
            if *mime {
                let lines: Vec<&str> = (0..s.len()).step_by(76).map(|i| &s[i..(i + 76).min(s.len())]).collect();
                s = lines.join("\r\n");
            }
            V::str(s)
        }
        (Obj::Decoder(url, mime), "decode") if a.len() == 1 => byte_array(&unbase64(&text::seq(a, 0)?, *url, *mime)?)?,
        (Obj::Stats(s), "getCount") => V::Int(s.n),
        (Obj::Stats(s), "getSum") => s.total(),
        (Obj::Stats(s), "getAverage") => V::Num(s.mean()),
        (Obj::Stats(s), "getMin") => s.end(true),
        (Obj::Stats(s), "getMax") => s.end(false),
        (Obj::Vector(v, _), "getDims" | "size") => V::I32(v.len() as i32),
        (Obj::Vector(v, _), "isEmpty") => return flag(v.is_empty()),
        (Obj::Vector(v, elem), "getMagnitude") => V::F32(host::magnitude(v, *elem == 2) as f32),
        (Obj::Vector(v, _), "getVector") => host::floats(v)?,
        (Obj::Vector(v, elem), "cosineSimilarity" | "dotProduct" | "l1Norm" | "l2Norm") => {
            V::Num(host::between(name, v, &host::vector(&a[0], v.len())?, *elem != 0))
        }
        (Obj::Interval(from, ..), "getStart") => V::I32(*from),
        (Obj::Interval(_, to, _), "getEnd") => V::I32(*to),
        (Obj::Interval(.., gaps), "getGaps") => V::I32(*gaps),
        (Obj::Cidr(net), "contains") => match &a[0] {
            V::Null => return flag(false),
            _ => {
                let s = text::seq(a, 0)?;
                if s.is_empty() {
                    return flag(false);
                }
                match crate::ip::parse(&s) {
                    Some(at) => return flag(net.0 <= at && at <= net.1),
                    None => return Err(thrown("illegal_argument_exception", crate::ip::not_literal(&s))),
                }
            }
        },
        (Obj::Extractor(e), "extract") => host::extract(e, &a[0])?,
        (Obj::Terms(s, ..), "docFreq" | "totalTermFreq" | "termFreq" | "termPositions") => {
            let i = match name {
                "docFreq" => 0,
                "totalTermFreq" => 1,
                "termFreq" => 2,
                _ => 3,
            };
            V::obj(Obj::Stats(s[i].clone()))
        }
        (Obj::Terms(_, n, _), "uniqueTermsCount") => V::I32(*n),
        (Obj::Terms(.., n), "matchedTermsCount") => V::I32(*n),
        (Obj::Address(a), "isV4") => return flag(crate::ip::v4_of(a).is_some()),
        (Obj::Address(a), "isV6") => return flag(crate::ip::v4_of(a).is_none()),
        (Obj::Path(doc, path, _), _) => {
            let (doc, path) = (doc.clone(), path.clone());
            drop(o);
            return host::on_path(run, this, &doc, &path, of, name, a);
        }
        (Obj::Metadata(ctx), _) => {
            let ctx = ctx.clone();
            drop(o);
            return host::on_metadata(run, &ctx, name, a);
        }
        _ => return Ok(None),
    }))
}

fn on_optional(run: &mut Run, this: &V, k: Of, v: Option<V>, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let null = |v: V| match v {
        V::Null => Err(thrown("null_pointer_exception", NO_REASON)),
        v => Ok(v),
    };
    Ok(Some(match (name, v) {
        ("isPresent", v) => V::Bool(v.is_some()),
        ("get" | "getAsInt" | "getAsLong" | "getAsDouble", Some(v)) => v,
        ("get" | "getAsInt" | "getAsLong" | "getAsDouble", None) => {
            return Err(thrown("no_such_element_exception", "No value present"))
        }
        ("orElse" | "orElseGet" | "orElseThrow", Some(v)) => v,
        ("orElse", None) => a[0].clone(),
        ("orElseGet", None) => run.call(&a[0], &[])?,
        ("orElseThrow", None) => match run.call(&a[0], &[])? {
            V::Obj(o) => match &*o.borrow() {
                Obj::Fail(e, _) => return Err(e.clone()),
                _ => return Err(thrown("null_pointer_exception", NO_REASON)),
            },
            _ => return Err(thrown("null_pointer_exception", NO_REASON)),
        },
        ("ifPresent", v) => {
            if let Some(v) = v {
                run.call(&a[0], &[v])?;
            }
            V::Null
        }
        ("map" | "filter" | "flatMap", None) => this.clone(),
        ("map", Some(v)) => {
            let v = run.call(&a[0], &[v])?;
            V::obj(Obj::Optional(k, (!matches!(v, V::Null)).then_some(v)))
        }
        ("flatMap", Some(v)) => null(run.call(&a[0], &[v])?)?,
        ("filter", Some(v)) => match run.test(&a[0], &[v])? {
            true => this.clone(),
            false => V::obj(Obj::Optional(k, None)),
        },
        _ => return Ok(None),
    }))
}

/// The characters between tokens, in order.
fn marks(s: &str) -> Vec<u16> {
    let mut u = text::units(s);
    u.sort_unstable();
    u.dedup();
    u
}

fn on_bits(
    b: &mut Vec<u64>,
    (room, asked): (&mut usize, &mut bool),
    name: &str,
    a: &[V],
    this: &V,
) -> EsResult<Option<V>> {
    let int = |i: usize| a.get(i).and_then(num::int).unwrap_or(0);
    let other = || -> Vec<u64> {
        let V::Obj(o) = &a[0] else { return Vec::new() };
        match o.try_borrow().as_deref() {
            Some(Obj::Bits(o, ..)) => o.clone(),
            _ => Vec::new(),
        }
    };
    if name.starts_with("previous") && a.first().and_then(num::int) == Some(-1) {
        return Ok(Some(V::I32(-1)));
    }
    if a.first().and_then(num::int).is_some_and(|i| i < 0) && name != "valueOf" {
        let range = a.len() > 1 && num::int(&a[1]).is_some();
        let what = match name {
            _ if name.starts_with("previous") => "fromIndex < -1",
            _ if range || name.starts_with("next") => "fromIndex < 0",
            _ => "bitIndex < 0",
        };
        return Err(thrown("index_out_of_bounds_exception", format!("{what}: {}", int(0))));
    }
    if a.len() > 1 && matches!(name, "set" | "clear" | "flip") && num::int(&a[1]).is_some_and(|i| i < 0) {
        return Err(thrown(
            "index_out_of_bounds_exception",
            format!("toIndex < 0: {}", int(1)),
        ));
    }
    let get = |b: &Vec<u64>, i: usize| b.get(i / 64).is_some_and(|w| w >> (i % 64) & 1 == 1);
    let own = matches!(a.first(), Some(o) if o.home().is_some() && o.home() == this.home());
    // (some look at each bit)
    let each = matches!(
        name,
        "nextSetBit" | "nextClearBit" | "previousSetBit" | "previousClearBit"
    );
    work_checked(b.len() * if each { 4 } else { 1 })?;
    // (the words there were to be room for)
    let mut most = 0;
    let out = match name {
        "set" | "clear" | "flip"
            if !a.is_empty() && a.iter().take(2).all(|v| num::int(v).is_some()) || name == "set" =>
        {
            let from = int(0) as usize;
            let to = match a.get(1).and_then(num::int) {
                Some(t) => t.max(0) as usize,
                None => from + 1,
            };
            if to < from {
                return Err(thrown(
                    "index_out_of_bounds_exception",
                    format!("fromIndex: {from} > toIndex: {to}"),
                ));
            }
            work_checked((to - from) / 8)?;
            if name != "clear" && to > from && (to - 1) / 64 >= b.len() {
                let n = (to - 1) / 64 + 1;
                made((n - b.len()) * 8);
                check_made()?;
                b.resize(n, 0);
            }
            let on = !matches!(a.get(2), Some(V::Bool(false))) && name == "set";
            for i in from..to.min(b.len() * 64) {
                let bit = 1u64 << (i % 64);
                match name {
                    "flip" => b[i / 64] ^= bit,
                    _ if on => b[i / 64] |= bit,
                    _ => b[i / 64] &= !bit,
                }
            }
            most = b.len();
            V::Null
        }
        "clear" => {
            b.clear();
            V::Null
        }
        "and" | "or" | "xor" | "andNot" if own => {
            if matches!(name, "xor" | "andNot") {
                b.clear();
            }
            V::Null
        }
        "and" | "or" | "xor" | "andNot" => {
            let o = other();
            made(o.len().saturating_sub(b.len()) * 8);
            check_made()?;
            b.resize(b.len().max(o.len()), 0);
            if matches!(name, "or" | "xor") {
                most = b.len();
            }
            for (i, w) in b.iter_mut().enumerate() {
                let x = o.get(i).copied().unwrap_or(0);
                *w = match name {
                    "and" => *w & x,
                    "or" => *w | x,
                    "xor" => *w ^ x,
                    _ => *w & !x,
                };
            }
            V::Null
        }
        "intersects" => V::Bool(own && !b.is_empty() || b.iter().zip(other()).any(|(x, y)| x & y != 0)),
        "cardinality" => V::I32(b.iter().map(|w| w.count_ones()).sum::<u32>() as i32),
        "isEmpty" => V::Bool(b.is_empty()),
        "length" => V::I32(b.last().map_or(0, |w| (b.len() * 64) as i32 - w.leading_zeros() as i32)),
        "size" => V::I32((*room * 64) as i32),
        "get" => V::Bool(get(b, int(0) as usize)),
        "nextSetBit" => V::I32(
            (int(0) as usize..b.len() * 64)
                .find(|i| get(b, *i))
                .map_or(-1, |i| i as i32),
        ),
        "nextClearBit" => {
            let from = int(0) as usize;
            let end = (b.len() * 64).max(from);
            V::I32((from..end).find(|i| !get(b, *i)).unwrap_or(end) as i32)
        }
        "previousSetBit" => {
            let last = (int(0) as usize + 1).min(b.len() * 64);
            V::I32((0..last).rev().find(|i| get(b, *i)).map_or(-1, |i| i as i32))
        }
        "previousClearBit" => {
            let n = int(0) as usize;
            V::I32((0..=n).rev().find(|i| !get(b, *i)).map_or(-1, |i| i as i32))
        }
        "clone" => {
            made(8 * b.len());
            check_made()?;
            if !*asked {
                *room = b.len();
            }
            V::obj(Obj::Bits(b.clone(), *room, *asked))
        }
        "toLongArray" => {
            copied(b.len())?;
            V::arr(
                b.iter().map(|w| V::Int(*w as i64)).collect(),
                table().of_prim(Prim::Long).array(),
            )
        }
        "toByteArray" => {
            let mut l: Vec<u8> = b.iter().flat_map(|w| w.to_le_bytes()).collect();
            while l.last() == Some(&0) {
                l.pop();
            }
            byte_array(&l)?
        }
        _ => return Ok(None),
    };
    while b.last() == Some(&0) {
        b.pop();
    }
    // (it grows at least to twice its size)
    if most > *room {
        (*room, *asked) = (most.max(*room * 2), false);
    }
    Ok(Some(out))
}

fn rounding(m: u8) -> V {
    V::obj(Obj::Enum("java.math.RoundingMode", MODES[m as usize], m))
}

/// `new X(..)`; `None`: there is no such one here.
pub fn made_of(class: &str, a: &[V], at: u32) -> EsResult<Option<V>> {
    let int = |i: usize| a.get(i).and_then(num::int).unwrap_or(0);
    let of = match (class, a) {
        ("java.lang.StringBuilder" | "java.lang.StringBuffer", _) => {
            let u = match a {
                [] => Vec::new(),
                _ => text::units(&text::seq(a, 0)?),
            };
            made(u.len() * 2 + 64);
            check_made()?;
            Obj::Text(u, class.ends_with("Buffer"))
        }
        ("java.lang.Object", _) => Obj::Object,
        ("java.math.BigInteger", [_, ..]) => {
            let s = text::seq(a, 0)?;
            let radix = if a.len() > 1 { int(1) } else { 10 };
            if s.is_empty() {
                return Err(thrown("number_format_exception", "Zero length BigInteger"));
            }
            let w = (2..=36)
                .contains(&radix)
                .then(|| Whole::parse(&s, radix as u32))
                .flatten();
            Obj::Whole(w.ok_or_else(|| thrown("number_format_exception", format!("For input string: \"{s}\"")))?)
        }
        ("java.math.BigDecimal", [_, ..]) => {
            let e = Exact::parse(&text::seq(a, 0)?)?;
            let (n, m) = context(a.get(1)).unwrap_or((0, HALF_UP));
            Obj::Exact(e.round(n, m)?)
        }
        ("java.math.MathContext", [_, ..]) => match int(0) {
            n if n < 0 => return Err(thrown("illegal_argument_exception", "Digits < 0")),
            n => Obj::Digits(n, mode(a.get(1)).unwrap_or(HALF_UP)),
        },
        ("java.util.UUID", _) => Obj::Uuid(int(0) as u64, int(1) as u64),
        ("java.util.Date", []) => Obj::Date(crate::util::now_ms() as i64),
        ("java.util.Date", _) => Obj::Date(int(0)),
        ("java.util.StringJoiner", _) => Obj::Joiner {
            sep: text::seq(a, 0)?.to_string(),
            ends: match a.len() {
                3 => (text::seq(a, 1)?.to_string(), text::seq(a, 2)?.to_string()),
                _ => Default::default(),
            },
            empty: None,
            text: None,
        },
        ("java.util.StringTokenizer", _) => {
            let between = match a.len() {
                1 => " \t\n\r\u{c}".into(),
                _ => text::seq(a, 1)?,
            };
            Obj::Tokens(
                text::units(&text::seq(a, 0)?),
                0,
                marks(&between),
                matches!(a.get(2), Some(V::Bool(true))),
            )
        }
        ("java.text.DecimalFormat", _) => {
            let p: Rc<str> = match a {
                [] => "#,##0.###".into(),
                _ => text::seq(a, 0)?,
            };
            let f = crate::decfmt::DecFmt::parse(&p).map_err(|e| thrown("illegal_argument_exception", e))?;
            Obj::Number(Box::new(f), p)
        }
        ("java.text.SimpleDateFormat", [_, ..]) => {
            let p = crate::simpledate::Pattern::new(text::seq(a, 0)?);
            Obj::Dates(Rc::new(p.map_err(|e| thrown("illegal_argument_exception", e))?))
        }
        ("java.util.IntSummaryStatistics", _) => Obj::Stats(Stats::new(Of::Int)),
        ("java.util.LongSummaryStatistics", _) => Obj::Stats(Stats::new(Of::Long)),
        ("java.util.DoubleSummaryStatistics", _) => Obj::Stats(Stats::new(Of::Double)),
        ("java.util.BitSet", _) => match int(0) {
            n if n < 0 => return Err(thrown("negative_array_size_exception", format!("nbits < 0: {n}"))),
            _ if a.is_empty() => Obj::Bits(Vec::new(), 1, false),
            n => Obj::Bits(Vec::new(), (n as usize).div_ceil(64), true),
        },
        ("org.elasticsearch.painless.api.CIDR", _) => {
            let net = text::seq(a, 0)?;
            // (an address alone is a network of its own)
            let all = match net.contains('/') {
                true => crate::ip::cidr(&net).map_err(|e| thrown("illegal_argument_exception", e))?,
                false => match crate::ip::parse(&net) {
                    Some(a) => (a, a),
                    None => return Err(thrown("illegal_argument_exception", crate::ip::not_literal(&net))),
                },
            };
            Obj::Cidr(all)
        }
        ("org.elasticsearch.script.field.IPAddress", _) => {
            let s = text::seq(a, 0)?;
            let of = crate::ip::parse(&s);
            Obj::Address(of.ok_or_else(|| thrown("illegal_argument_exception", crate::ip::not_literal(&s)))?)
        }
        ("org.elasticsearch.xpack.versionfield.Version", _) => Obj::Version(text::seq(a, 0)?),
        (class, _) if class.ends_with("Exception") => {
            let typ = fault::type_of(class);
            let reason = match a.first() {
                None => NO_REASON.to_string(),
                Some(V::Null) => NO_REASON.to_string(),
                Some(V::Str(s)) => s.to_string(),
                Some(v) => v.text()?,
            };
            let reason = match (class, reason.as_str()) {
                ("java.util.MissingFormatArgumentException", r) if r != NO_REASON => format!("Format specifier '{r}'"),
                ("java.util.UnknownFormatConversionException", r) if r != NO_REASON => format!("Conversion = '{r}'"),
                _ => reason,
            };
            Obj::Fail(thrown(typ, reason), at)
        }
        _ => return Ok(None),
    };
    made(96);
    Ok(Some(V::obj(of)))
}

/// The functions of the classes here.
pub fn fixed(class: &str, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let int = |i: usize| a.get(i).and_then(num::int).unwrap_or(0);
    Ok(Some(match (class, name) {
        ("java.math.BigInteger", "valueOf") => big(Whole::from(int(0))),
        ("java.math.BigDecimal", "valueOf") => match &a[0] {
            V::Num(x) if !x.is_finite() => return Err(thrown(
                "number_format_exception",
                "Character I is neither a decimal digit number, decimal point, nor \"e\" notation exponential mark.",
            )),
            v => exact(Exact::of_double(as_f64(v).unwrap_or(0.0))?),
        },
        ("java.math.RoundingMode", "valueOf") => {
            let s = text::seq(a, 0)?;
            match MODES.iter().position(|m| **m == *s) {
                Some(i) => rounding(i as u8),
                None => {
                    return Err(thrown(
                        "illegal_argument_exception",
                        format!("No enum constant java.math.RoundingMode.{s}"),
                    ))
                }
            }
        }
        ("java.math.RoundingMode", "values") => V::arr(
            (0..8).map(rounding).collect(),
            table().full("java.math.RoundingMode").array(),
        ),
        ("java.util.UUID", "fromString") => {
            let s = text::seq(a, 0)?;
            let bad = || thrown("illegal_argument_exception", format!("Invalid UUID string: {s}"));
            if s.len() > 36 {
                return Err(thrown("illegal_argument_exception", "UUID string too large"));
            }
            let p: Vec<&str> = s.split('-').collect();
            let [a, b, c, d, e] = p[..] else { return Err(bad()) };
            let n = |s: &str| u64::from_str_radix(s, 16).map_err(|_| bad());
            Obj::Uuid(
                (n(a)? & 0xffff_ffff) << 32 | (n(b)? & 0xffff) << 16 | n(c)? & 0xffff,
                (n(d)? & 0xffff) << 48 | n(e)? & 0xffff_ffff_ffff,
            )
            .into()
        }
        ("java.util.UUID", "nameUUIDFromBytes") => {
            let mut h: [u8; 16] = <md5::Md5 as md5::Digest>::digest(bytes(&a[0])?).into();
            h[6] = h[6] & 15 | 0x30;
            h[8] = h[8] & 63 | 0x80;
            of_uuid(h).into()
        }
        ("java.util.UUID", "randomUUID") => {
            let r = JavaRandom::unseeded();
            let mut h = [0u8; 16];
            h[..8].copy_from_slice(&r.long().to_be_bytes());
            h[8..].copy_from_slice(&JavaRandom::unseeded().long().to_be_bytes());
            h[6] = h[6] & 15 | 0x40;
            h[8] = h[8] & 63 | 0x80;
            of_uuid(h).into()
        }
        ("java.util.Date", "from") => match &a[0] {
            V::Time(t) => match t.exact_millis() {
                Some(ms) => Obj::Date(ms).into(),
                None => {
                    return Err(thrown(
                        "illegal_argument_exception",
                        "java.lang.ArithmeticException: long overflow",
                    ))
                }
            },
            _ => return Err(thrown("null_pointer_exception", NO_REASON)),
        },
        ("java.util.Base64", _) if a.is_empty() => match name {
            "getEncoder" => Obj::Encoder(false, false, false).into(),
            "getUrlEncoder" => Obj::Encoder(true, false, false).into(),
            "getMimeEncoder" => Obj::Encoder(false, true, false).into(),
            "getDecoder" => Obj::Decoder(false, false).into(),
            "getUrlDecoder" => Obj::Decoder(true, false).into(),
            _ => Obj::Decoder(false, true).into(),
        },
        ("java.util.BitSet", "valueOf") => {
            let mut b: Vec<u64> = match &a[0] {
                V::Arr(l, _) => l.borrow().iter().map(|v| num::int(v).unwrap_or(0) as u64).collect(),
                _ => return Err(thrown("null_pointer_exception", NO_REASON)),
            };
            while b.last() == Some(&0) {
                b.pop();
            }
            let room = b.len();
            Obj::Bits(b, room, false).into()
        }
        ("java.util.regex.Pattern", "quote") => {
            let s = text::seq(a, 0)?;
            V::str(format!("\\Q{}\\E", s.replace("\\E", "\\E\\\\E\\Q")))
        }
        ("java.util.regex.Matcher", "quoteReplacement") => {
            V::str(text::seq(a, 0)?.replace('\\', "\\\\").replace('$', "\\$"))
        }
        ("java.util.Optional" | "java.util.OptionalInt" | "java.util.OptionalLong" | "java.util.OptionalDouble", _) => {
            let of = match class {
                "java.util.OptionalInt" => Of::Int,
                "java.util.OptionalLong" => Of::Long,
                "java.util.OptionalDouble" => Of::Double,
                _ => Of::Any,
            };
            match (name, a.first()) {
                ("of", Some(V::Null)) => return Err(thrown("null_pointer_exception", NO_REASON)),
                ("of" | "ofNullable", Some(v)) if !matches!(v, V::Null) => Obj::Optional(of, Some(v.clone())).into(),
                _ => Obj::Optional(of, None).into(),
            }
        }
        ("java.text.NumberFormat", _) => {
            let p = match name {
                "getInstance" | "getNumberInstance" => "#,##0.###",
                "getIntegerInstance" => "#,##0",
                "getPercentInstance" => "#,##0%",
                _ => return Ok(None),
            };
            return made_of("java.text.DecimalFormat", &[V::str(p)], 0);
        }
        _ => return Ok(None),
    }))
}

fn of_uuid(h: [u8; 16]) -> Obj {
    let (a, b) = h.split_at(8);
    let n = |x: &[u8]| x.iter().fold(0u64, |n, b| n << 8 | *b as u64);
    Obj::Uuid(n(a), n(b))
}

impl From<Obj> for V {
    fn from(o: Obj) -> V {
        made(96);
        V::obj(o)
    }
}

pub fn constant(class: &str, name: &str) -> Option<V> {
    let ten = |n: u64| Exact::of(Whole::from(n), 0);
    Some(match (class, name) {
        ("java.math.BigInteger", "ZERO") => big(Whole::default()),
        ("java.math.BigInteger", "ONE") => big(Whole::from(1u64)),
        ("java.math.BigInteger", "TEN") => big(Whole::from(10u64)),
        ("java.math.BigDecimal", "ZERO") => exact(ten(0)),
        ("java.math.BigDecimal", "ONE") => exact(ten(1)),
        ("java.math.BigDecimal", "TEN") => exact(ten(10)),
        ("java.math.MathContext", "UNLIMITED") => Obj::Digits(0, HALF_UP).into(),
        ("java.math.MathContext", "DECIMAL32") => Obj::Digits(7, HALF_EVEN).into(),
        ("java.math.MathContext", "DECIMAL64") => Obj::Digits(16, HALF_EVEN).into(),
        ("java.math.MathContext", "DECIMAL128") => Obj::Digits(34, HALF_EVEN).into(),
        ("java.math.RoundingMode", n) => rounding(MODES.iter().position(|m| *m == n)? as u8),
        ("java.util.stream.Collector$Characteristics", n) => {
            const ALL: [&str; 3] = ["CONCURRENT", "UNORDERED", "IDENTITY_FINISH"];
            let i = ALL.iter().position(|m| *m == n)?;
            Obj::Enum("java.util.stream.Collector$Characteristics", ALL[i], i as u8).into()
        }
        _ => return None,
    })
}
