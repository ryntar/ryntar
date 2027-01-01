//! What a context gives a script besides Java: its documents, the values it emits, the functions of scores.
use super::fault::{thrown, NO_REASON};
use super::misc::Obj;
use super::run::{Program, Run, MAX_EMITTED};
use super::*;

/// The most characters the texts of a runtime field may have in one document (`StringFieldScript.MAX_CHARS`).
const MAX_CHARS: usize = 1024 * 1024;

thread_local! {
    /// the runtime field whose script runs: its name, and the format of its dates
    static FIELD: RefCell<(Rc<str>, Rc<str>)> = RefCell::new((Rc::from(""), Rc::from("")));
}

/// Says which runtime field the scripts that follow are of; `format`: that of its dates.
pub fn of_field(name: &str, format: Option<&str>) {
    FIELD.with_borrow_mut(|f| {
        if *f.0 != *name || *f.1 != *format.unwrap_or("") {
            *f = (name.into(), format.unwrap_or("").into());
        }
    });
}

/// `grok` and `dissect`.
pub enum Extractor {
    Grok(std::sync::Arc<crate::grok::Grok>),
    Dissect(String, String),
}

/// The steps of a script that making a pattern of grok counts for.
const COMPILED: usize = 1 << 16;

/// Those of reading a pattern of dissect, whose keys are compared with one another.
fn keys_work(p: &str) -> usize {
    let keys = p.matches("%{").count();
    p.len() / 16 + keys * keys / 16
}

impl std::fmt::Debug for Extractor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NamedGroupExtractor")
    }
}

fn wrong(reason: impl Into<String>) -> EsError {
    thrown("illegal_argument_exception", reason)
}

/// Calls a function of the context.
pub fn call(run: &mut Run, name: &str, a: &[V]) -> EsResult<V> {
    let num = |i: usize| a.get(i).and_then(as_f64).unwrap_or(f64::NAN);
    Ok(match name {
        "emit" => return emit(run, a),
        "field" => return field(run, &a[0]),
        "$" => match field(run, &a[0])? {
            V::Vals(d) if d.len() == 0 => a[1].clone(),
            V::Vals(d) => d.at(0),
            v => {
                let get = coll::Iter::over(run, &path_values(&v)?)?.next(run)?;
                get.unwrap_or_else(|| a[1].clone())
            }
        },
        "metadata" => V::obj(Obj::Metadata(run.doc.clone())),
        "parse" => {
            let s = a[0].text()?;
            let format = FIELD.with_borrow(|f| f.1.clone());
            let format = if format.is_empty() {
                "strict_date_optional_time||epoch_millis"
            } else {
                &*format
            };
            let ms = crate::datemath::parse_date(&s, format, &crate::tz::Zone::UTC);
            V::Int(ms.ok_or_else(|| wrong(format!("failed to parse date field [{s}] with format [{format}]")))?)
        }
        "grok" => {
            let p = text::seq(a, 0)?;
            // (what it is made into is much more than its text)
            super::work(COMPILED + p.len());
            let g = crate::grok::Grok::compile(&p, &Default::default()).map_err(wrong)?;
            V::obj(Obj::Extractor(Rc::new(Extractor::Grok(g))))
        }
        "dissect" => {
            let p = text::seq(a, 0)?;
            super::work(keys_work(&p));
            crate::dissect::Dissect::parse(&p).map_err(wrong)?;
            let sep = if a.len() > 1 { a[1].text()? } else { String::new() };
            V::obj(Obj::Extractor(Rc::new(Extractor::Dissect(p.to_string(), sep))))
        }
        "saturation" => V::Num(num(0) / (num(1) + num(0))),
        "sigmoid" => {
            let p = crate::script::java_pow(num(0), num(2));
            V::Num(p / (crate::script::java_pow(num(1), num(2)) + p))
        }
        "randomScore" => return random(run, a),
        "cosineSimilarity" | "dotProduct" | "l1norm" | "l2norm" | "hamming" => {
            let doc = doc_vector(run, &a[1])?;
            let V::Obj(o) = &doc else { return Err(no_vector()) };
            let o = o.borrow();
            let Obj::Vector(v, elem) = &*o else {
                return Err(no_vector());
            };
            let q = query(&a[0], v.len(), *elem)?;
            if name == "hamming" && *elem == 0 {
                return Err(wrong("hamming distance is only supported for byte or bit vectors"));
            }
            if *elem == 2 {
                return bits(name, v, &q).map(V::Num);
            }
            V::Num(between(name, v, &q, *elem != 0))
        }
        "decayNumericLinear" | "decayNumericExp" | "decayNumericGauss" => {
            let d = (num(4) - num(0)).abs() - num(2);
            V::Num(decayed(name, d.max(0.0), num(1), num(3)))
        }
        "decayGeoLinear" | "decayGeoExp" | "decayGeoGauss" => {
            let len = |i: usize| -> EsResult<f64> {
                let s = J::String(a[i].text()?);
                crate::geo::parse_distance(&s).ok_or_else(|| {
                    let number = s.as_str().map_or("", |s| crate::geo::split_distance(s).0);
                    let why = match number {
                        "" => "empty String".to_string(),
                        n => format!("For input string: \"{n}\""),
                    };
                    thrown("number_format_exception", why)
                })
            };
            let from = origin(&a[0].text()?)?;
            let V::Map(at) = &a[4] else { return Err(coll::null()) };
            let at = point(&at.borrow()).ok_or_else(coll::null)?;
            let d = crate::geo::sloppy_m(from.0, from.1, at.0, at.1) - len(2)?;
            V::Num(decayed(name, d.max(0.0), len(1)?, num(3)))
        }
        "decayDateLinear" | "decayDateExp" | "decayDateGauss" => {
            let len = |i: usize| -> EsResult<f64> {
                let s = a[i].text()?;
                if s == "0" {
                    return Ok(0.0);
                }
                match crate::util::parse_duration(&s) {
                    Some(d) => Ok(d.as_millis() as f64),
                    None => Err(wrong(format!("failed to parse setting [{s}] as a time value"))),
                }
            };
            let s = a[0].text()?;
            let from =
                crate::datemath::parse_default(&s).ok_or_else(|| wrong(format!("failed to parse date field [{s}]")))?;
            let at = match &a[4] {
                V::Time(t) => t.millis().unwrap_or(0),
                _ => return Err(coll::null()),
            };
            let d = (at - from).abs() as f64 - len(2)?;
            V::Num(decayed(name, d.max(0.0), len(1)?, num(3)))
        }
        _ => match lib::loosely(name, a)? {
            Some(v) => v,
            None => return Err(EsError::unsupported(format!("[{name}] in a script"))),
        },
    })
}

/// The origin of a geo decay function, as (lat, lon): stricter than a point of a document.
pub(crate) fn origin(s: &str) -> EsResult<(f64, f64)> {
    // (an exception of Elasticsearch, not of Java: it is the root of the failure)
    let refused = |why: String, cause: Option<(&str, String)>| {
        let mut e = thrown("parse_exception", why);
        if let Some((typ, why)) = cause {
            e.extra
                .push(("caused_by".into(), serde_json::json!({"type": typ, "reason": why})));
        }
        e.inner = Some(Box::new(e.clone()));
        e
    };
    let point = || crate::geo::parse_point(&J::String(s.to_string()));
    if s.to_uppercase().contains("POINT") {
        return point().ok_or_else(|| refused("Invalid WKT format".into(), None));
    }
    if !s.contains(',') {
        let (cell, len) = crate::geo::geohash_parse(s)
            .map_err(|why| refused(why.clone(), Some(("illegal_argument_exception", why))))?;
        let (lat, _, lon, _) = crate::geo::geohash_rect(cell, len);
        return Ok((lat, lon));
    }
    // (`String.split` leaves out what is empty at the end)
    let mut parts: Vec<&str> = s.split(',').collect();
    while parts.last().is_some_and(|p| p.is_empty()) {
        parts.pop();
    }
    if parts.len() > 3 {
        let why = format!(
            "failed to parse [{s}], expected 2 or 3 coordinates but found: [{}]",
            parts.len()
        );
        return Err(refused(why, None));
    }
    let number = |i: usize, what: &str| -> EsResult<f64> {
        let Some(p) = parts.get(i) else {
            let why = format!("Index {i} out of bounds for length {}", parts.len());
            return Err(thrown("array_index_out_of_bounds_exception", why));
        };
        crate::util_fmt::parse_java_double(p.trim()).ok_or_else(|| refused(format!("{what} must be a number"), None))
    };
    let at = (number(0, "latitude")?, number(1, "longitude")?);
    if parts.len() == 3 {
        let z = crate::util_fmt::java_double_string(number(2, "altitude")?);
        let why = "Exception parsing coordinates: found Z value";
        let why = format!("{why} [{z}] but [ignore_z_value] parameter is [false]");
        return Err(refused(why, None));
    }
    Ok(at)
}

/// The curve of a decay function `distance` from the origin.
pub(crate) fn decayed(name: &str, distance: f64, scale: f64, decay: f64) -> f64 {
    match name {
        n if n.ends_with("Linear") => {
            let s = scale / (1.0 - decay);
            // (no number stays none, as `Math.max` has it)
            match (s - distance) / s {
                x if x.is_nan() => x,
                x => x.max(0.0),
            }
        }
        n if n.ends_with("Exp") => (decay.ln() / scale * distance).exp(),
        _ => (0.5 * distance * distance / (0.5 * scale * scale / decay.ln())).exp(),
    }
}

/// `randomScore(seed, field)`: the same for the same seed and value.
fn random(run: &mut Run, a: &[V]) -> EsResult<V> {
    let seed = a.first().and_then(num::int).unwrap_or(0) as i32;
    let V::Vals(d) = field(run, a.get(1).unwrap_or(&V::str("_seq_no")))? else {
        return Ok(V::Num(0.0));
    };
    let salt = match &run.doc {
        V::Doc(d) => d.0.salt(),
        _ => 0,
    };
    let seed = crate::util::murmur3_mix(seed as u32 ^ salt);
    let h = match d.len() {
        0 => seed,
        _ => crate::util::murmur3_x86_32(d.at(0).text()?.as_bytes(), seed) as u32,
    };
    Ok(V::Num(((h & 0x00FF_FFFF) as f32 / (1u32 << 24) as f32) as f64))
}

/// The values a script gives a runtime field.
fn emit(run: &mut Run, a: &[V]) -> EsResult<V> {
    let Some(out) = run.emitted.clone() else {
        return Err(wrong("[emit] is only there for the scripts of runtime fields"));
    };
    let name = || FIELD.with_borrow(|f| f.0.clone());
    let context = Program::of(run).context().name;
    let n = match a {
        // (each of its fields has as many)
        [name, _] if context == "composite_field" => {
            let (k, out) = (name.key()?, out.borrow());
            work_checked(out.len())?;
            let has = |v: &&V| matches!(v, V::Map(m) if m.borrow().at(&k).is_some());
            out.iter().filter(has).count()
        }
        _ => out.borrow().len(),
    };
    let v = match a {
        [name, v] if context == "composite_field" => {
            let mut t = Table::default();
            t.insert(name.key()?, v.clone());
            V::map(t)
        }
        [lat, lon] => point_of(as_f64(lat).unwrap_or(0.0), as_f64(lon).unwrap_or(0.0)),
        [v] => v.clone(),
        _ => V::Null,
    };
    if n >= MAX_EMITTED {
        return Err(wrong(format!(
            "Runtime field [{}] is emitting [{}] values while the maximum number of values allowed is \
             [{MAX_EMITTED}]",
            name(),
            n + 1
        )));
    }
    if let V::Str(s) = &v {
        let there: usize = out.borrow().iter().map(V::text_len).sum();
        // (no text has more characters than bytes)
        let long = match there + s.len() > MAX_CHARS {
            true => {
                let chars = |v: &V| if let V::Str(s) = v { text::len(s) } else { 0 };
                out.borrow().iter().map(chars).sum::<usize>() + text::len(s)
            }
            false => 0,
        };
        if long > MAX_CHARS {
            return Err(wrong(format!(
                "Runtime field [{}] is emitting [{}] characters while the maximum number of values allowed is \
                 [{MAX_CHARS}]",
                name(),
                long
            )));
        }
    }
    copied(1)?;
    out.putting(false, [&v])?.push(v);
    Ok(V::Null)
}

/// A point as a script has one: `lat` and `lon`, in order.
pub fn point_of(lat: f64, lon: f64) -> V {
    let mut t = Table::new(Order::Sorted);
    t.insert("lat", V::Num(lat));
    t.insert("lon", V::Num(lon));
    V::Map(Shared::new(t).of_kind(Kind::Point))
}

/// What `ctx` of a pipeline has besides the fields of the document.
const TOLD: [&str; 8] = [
    "_index",
    "_id",
    "_routing",
    "_version",
    "_version_type",
    "_if_seq_no",
    "_if_primary_term",
    "_dynamic_templates",
];

/// `field('f')`
fn field(run: &mut Run, name: &V) -> EsResult<V> {
    let name = name.text()?;
    match &run.doc {
        V::Doc(d) => Ok(V::Vals(match d.0.field(&name)? {
            Some(at) => Vals(d.clone(), at, Read::Field),
            None => Vals(d.clone(), 0, Read::Unmapped),
        })),
        V::Map(ctx) => {
            // (the documents of a pipeline are the variable itself, but for what is told of them)
            let context = Program::of(run).context().name;
            let doc = match context {
                "ingest" | "processor_conditional" if TOLD.contains(&&*name) => V::map(Table::default()),
                "ingest" | "processor_conditional" => V::Map(ctx.clone()),
                _ => ctx.borrow().get("_source").cloned().unwrap_or(V::Null),
            };
            if name.is_empty() {
                return Err(wrong("path cannot be null or empty"));
            }
            Ok(V::obj(Obj::Path(doc, name.into(), context != "processor_conditional")))
        }
        _ => Err(EsError::unsupported("[field] in a script without documents")),
    }
}

// ---------------------------------------------------------------------------------------------------------
// vectors

impl Vals {
    /// The vector of the document there is.
    pub fn first_vector(&self) -> EsResult<V> {
        match self.len() {
            0 => Err(no_vector()),
            _ => Ok(self.at(0)),
        }
    }
}

fn no_vector() -> EsError {
    wrong("A document doesn't have a value for a vector field!")
}

/// The vector of the field a function of vectors names.
fn doc_vector(run: &Run, name: &V) -> EsResult<V> {
    let V::Doc(d) = &run.doc else { return Err(no_vector()) };
    let name = name.text()?;
    match d.0.field(&name)? {
        Some(at) => Vals(d.clone(), at, Read::Field).first_vector(),
        None => Err(wrong(format!("No field found for [{name}] in mapping"))),
    }
}

/// A vector as a script has it; `elem`: whether its elements are floats (0), bytes (1) or bits (2).
pub fn vector_value(v: Vec<f32>, elem: u8) -> V {
    super::made(v.len() * 4);
    V::obj(Obj::Vector(v, elem))
}

/// The numbers of a value that is a vector.
pub fn vector_of(v: &V) -> EsResult<Vec<f32>> {
    match v {
        V::Obj(o) => match &*o.borrow() {
            Obj::Vector(v, _) => Ok(v.clone()),
            _ => Err(no_vector()),
        },
        _ => Err(no_vector()),
    }
}

/// The vector a script gives: a list of numbers, or the hexadecimal form of bytes.
fn query(v: &V, len: usize, elem: u8) -> EsResult<Vec<f32>> {
    if let (V::Str(s), true) = (v, elem > 0) {
        let digit = |c: u8| (c as char).to_digit(16);
        let bytes: Option<Vec<f32>> = s
            .as_bytes()
            .chunks(2)
            .map(|p| match p {
                [a, b] => Some(((digit(*a)? << 4 | digit(*b)?) as u8 as i8) as f32),
                _ => None,
            })
            .collect();
        let q = bytes.ok_or_else(|| wrong(format!("failed to parse hex string [{s}]")))?;
        return sized(q, len);
    }
    let q = vector(v, len)?;
    if elem > 0 {
        if let Some((i, x)) = q
            .iter()
            .enumerate()
            .find(|(_, x)| x.fract() != 0.0 || !(-128.0..=127.0).contains(*x))
        {
            return Err(wrong(format!(
                "element_type [byte] vectors only support integers between [-128, 127] but found [{}] at dim [{i}];",
                num::float_text(*x)
            )));
        }
    }
    Ok(q)
}

fn sized(q: Vec<f32>, len: usize) -> EsResult<Vec<f32>> {
    match q.len() == len {
        true => Ok(q),
        false => Err(wrong(format!(
            "The query vector has a different number of dimensions [{}] than the document vectors [{len}].",
            q.len()
        ))),
    }
}

/// A list of numbers as a vector of so many.
pub fn vector(v: &V, len: usize) -> EsResult<Vec<f32>> {
    let l = v
        .items()?
        .ok_or_else(|| wrong("Cannot use vector functions with a query vector that is not a list of numbers"))?;
    let q = l.iter().map(|x| {
        as_f64(x)
            .map(|x| x as f32)
            .ok_or_else(|| call::class_cast(x, "java.lang.Number"))
    });
    sized(q.collect::<EsResult<_>>()?, len)
}

/// The functions of a vector of bits, whose bytes these are: its distances count the bits that differ.
fn bits(name: &str, a: &[f32], b: &[f32]) -> EsResult<f64> {
    let count = |of: fn(u8, u8) -> u8| -> f64 {
        let pairs = a.iter().zip(b);
        pairs
            .map(|(a, b)| of(*a as i8 as u8, *b as i8 as u8).count_ones())
            .sum::<u32>() as f64
    };
    Ok(match name {
        "dotProduct" => count(|a, b| a & b),
        "l2norm" | "l2Norm" => count(|a, b| a ^ b).sqrt(),
        "cosineSimilarity" => return Err(wrong("cosineSimilarity is not supported for bit vectors.")),
        _ => count(|a, b| a ^ b),
    })
}

/// `bits`: they are the bytes of a vector of bits.
pub fn magnitude(v: &[f32], bits: bool) -> f64 {
    if bits {
        return (v.iter().map(|x| (*x as i8).count_ones()).sum::<u32>() as f64).sqrt();
    }
    (v.iter().fold(0f32, |s, x| s + x * x) as f64).sqrt()
}

pub fn floats(v: &[f32]) -> EsResult<V> {
    copied(v.len())?;
    let of = types::table().of_prim(types::Prim::Float).array();
    Ok(V::arr(v.iter().map(|x| V::F32(*x)).collect(), of))
}

/// A function of two vectors.
pub fn between(name: &str, a: &[f32], b: &[f32], bytes: bool) -> f64 {
    let pairs = a.iter().zip(b);
    let sum = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(a, b)| *a as i32 * *b as i32).sum::<i32>();
    match name {
        // (sums of whole numbers, and lengths in single precision)
        "dotProduct" if bytes => sum(a, b) as f64,
        "cosineSimilarity" if bytes => {
            let len = |v: &[f32]| (sum(v, v) as f64).sqrt() as f32;
            sum(a, b) as f64 / (len(b) * len(a)) as f64
        }
        "dotProduct" => pairs.fold(0f32, |s, (a, b)| s + a * b) as f64,
        "l1norm" | "l1Norm" => pairs.fold(0f64, |s, (a, b)| s + (a - b).abs() as f64),
        "l2norm" | "l2Norm" if bytes => pairs.fold(0f64, |s, (a, b)| s + ((a - b) * (a - b)) as f64).sqrt(),
        "l2norm" | "l2Norm" => (pairs.fold(0f32, |s, (a, b)| s + (a - b) * (a - b)) as f64).sqrt(),
        "hamming" => pairs.map(|(a, b)| ((*a as i8) ^ (*b as i8)).count_ones()).sum::<u32>() as f64,
        _ => {
            // (as [`crate::vectors::ScriptVec::call`]: the query is brought to the length 1 first)
            let (mut ab, mut aa) = (0f32, 0f32);
            for (a, b) in a.iter().zip(crate::vectors::unit(b)) {
                ab += a * b;
                aa += a * a;
            }
            ab as f64 / ((aa as f64).sqrt() as f32) as f64
        }
    }
}

// ---------------------------------------------------------------------------------------------------------
// points

/// `doc['point'].arcDistance(lat, lon)` and its like: meters.
pub fn distance(d: &Vals, name: &str, a: &[V]) -> EsResult<V> {
    let num = |i: usize| a.get(i).and_then(as_f64).unwrap_or(f64::NAN);
    let (base, or) = match name.strip_suffix("WithDefault") {
        Some(base) => (base, a.last().cloned()),
        None => (name, None),
    };
    if let (0, Some(or)) = (d.len(), or) {
        return Ok(or);
    }
    let V::Map(m) = d.first()? else {
        return Err(coll::null());
    };
    let (lat, lon) = point(&m.borrow()).ok_or_else(coll::null)?;
    Ok(V::Num(match base {
        "arcDistance" => crate::geo::sloppy_m(lat, lon, num(0), num(1)),
        "planeDistance" => crate::geo::plane_m(lat, lon, num(0), num(1)),
        _ => {
            let h = a[0].text()?;
            // (to the corner that a geohash stands for in Elasticsearch)
            let (south, _, west, _) =
                crate::geo::geohash_bounds(&h).ok_or_else(|| wrong(format!("unsupported symbol in geohash [{h}]")))?;
            crate::geo::sloppy_m(lat, lon, south, west)
        }
    }))
}

// ---------------------------------------------------------------------------------------------------------
// patterns

/// What `grok(..).extract(s)` finds; `null`: the text is not like that.
pub fn extract(e: &Extractor, s: &V) -> EsResult<V> {
    let s = match s {
        V::Null => return Err(coll::null()),
        s => s.text()?,
    };
    work_checked(s.len() / PIECE)?;
    let mut t = Table::hashed();
    match e {
        Extractor::Grok(g) => {
            let Some(found) = g.captures(&s).map_err(wrong)? else {
                return Ok(V::Null);
            };
            for (k, v) in found {
                t.insert(k.as_str(), V::read_json(&v)?);
            }
        }
        Extractor::Dissect(p, sep) => {
            super::work(keys_work(p));
            let d = crate::dissect::Dissect::parse(p).map_err(wrong)?;
            let Ok(found) = d.fields(&s, sep) else {
                return Ok(V::Null);
            };
            for (k, v) in found {
                t.insert(k.as_str(), V::str(v));
            }
        }
    }
    copied(t.len() * 4)?;
    Ok(V::map(t))
}

// ---------------------------------------------------------------------------------------------------------
// documents that are changed

/// Where the end of a path is: the map it would be in, and its name there. `None`: something before it is not there.
fn found(doc: &V, path: &str) -> Option<(Shared<Table<V>>, String)> {
    let V::Map(m) = doc else { return None };
    let mut at = m.clone();
    let mut rest = path;
    while let Some((head, tail)) = rest.split_once('.') {
        super::must(super::work_checked(1 + head.len() / PIECE));
        let next = match at.borrow().get(head) {
            Some(V::Map(m)) => m.clone(),
            // (what is left may be a name with points)
            _ => return at.borrow().get(rest).is_some().then(|| (at.clone(), rest.to_string())),
        };
        at = next;
        rest = tail;
    }
    Some((at, rest.to_string()))
}

/// The same, with the maps on the way made.
fn made_for(doc: &V, path: &str) -> EsResult<(Shared<Table<V>>, String)> {
    if let Some(at) = found(doc, path) {
        return Ok(at);
    }
    let V::Map(m) = doc else { return Err(coll::null()) };
    let mut at = m.clone();
    let parts: Vec<&str> = path.split('.').collect();
    copied(parts.len())?;
    for (i, p) in parts[..parts.len() - 1].iter().enumerate() {
        let there = at.borrow().get(p).cloned();
        let next = match there {
            Some(V::Map(m)) => m,
            None | Some(V::Null) => {
                let new = Shared::new(Table::hashed());
                grown(at.borrow().len(), "map")?;
                stack()?;
                made(size_of::<Table<V>>() + STR + p.len());
                check_made()?;
                at.changing()?.insert(Key::from(*p), V::Map(new.clone()));
                new
            }
            Some(v) => {
                return Err(wrong(format!(
                    "Segment [{i}:'{p}'] has value [{}] of type [{}]",
                    v.text()?,
                    v.type_name()
                )))
            }
        };
        at = next;
    }
    Ok((at, parts[parts.len() - 1].to_string()))
}

fn value_at(doc: &V, path: &str) -> Option<V> {
    let (m, name) = found(doc, path)?;
    let v = m.borrow().get(&name).cloned();
    v
}

/// The values at a path as a list.
/// What `field(..)` of a document that is a map goes over.
pub fn path_items(of: &Obj) -> EsResult<Vec<V>> {
    match of {
        Obj::Path(doc, path, _) => values_at(doc, path),
        _ => Ok(Vec::new()),
    }
}

fn values_at(doc: &V, path: &str) -> EsResult<Vec<V>> {
    Ok(match value_at(doc, path) {
        None | Some(V::Null) => Vec::new(),
        Some(l @ V::List(_)) => l.items()?.unwrap_or_default(),
        Some(v) => vec![v],
    })
}

fn path_values(v: &V) -> EsResult<V> {
    let V::Obj(o) = v else { return Ok(V::list(Vec::new())) };
    match &*o.borrow() {
        Obj::Path(doc, path, _) => Ok(V::list(values_at(doc, path)?)),
        _ => Ok(V::list(Vec::new())),
    }
}

/// The methods of `field('a.b')` of a document that is changed.
pub fn on_path(
    run: &mut Run,
    this: &V,
    doc: &V,
    path: &Rc<str>,
    of: &Shared<Obj>,
    name: &str,
    a: &[V],
) -> EsResult<Option<V>> {
    let pipeline = Program::of(run).context().name == "ingest";
    let told = |path: &str| pipeline && TOLD.contains(&path);
    let store = |path: &str, v: V| -> EsResult<()> {
        if told(path) {
            return Err(wrong(format!("unexpected metadata [{path}:{}] in source", v.text()?)));
        }
        let (m, name) = made_for(doc, path)?;
        grown(m.borrow().len(), "map")?;
        m.putting(false, [&v])?.insert(Key::from(name.as_str()), v);
        Ok(())
    };
    let drop_it = || -> EsResult<()> {
        if let Some((m, name)) = found(doc, path) {
            m.changing()?.remove(&Key::from(name.as_str()));
        }
        Ok(())
    };
    // (what is left of a list of values)
    let put_back = |l: Vec<V>| -> EsResult<()> {
        match value_at(doc, path) {
            Some(V::List(old)) => {
                let mut old = old.putting(false, &l)?;
                *old = l;
            }
            _ => match l.into_iter().next() {
                Some(v) => store(path, v)?,
                None => drop_it()?,
            },
        }
        Ok(())
    };
    Ok(Some(match (name, a) {
        ("getName", []) => V::Str(path.clone()),
        ("size", []) => V::I32(values_at(doc, path)?.len() as i32),
        ("isEmpty", []) => V::Bool(values_at(doc, path)?.is_empty()),
        ("exists", []) => V::Bool(value_at(doc, path).is_some()),
        ("get", [.., or]) => {
            let i = if a.len() > 1 { num::int(&a[0]).unwrap_or(0) } else { 0 };
            let l = values_at(doc, path)?;
            let v = usize::try_from(i).ok().and_then(|i| l.get(i).cloned());
            v.unwrap_or_else(|| or.clone())
        }
        ("hasValue", [f]) => {
            for v in values_at(doc, path)? {
                if run.test(f, &[v])? {
                    return Ok(Some(V::Bool(true)));
                }
            }
            V::Bool(false)
        }
        ("set", [v]) => {
            store(path, v.clone())?;
            this.clone()
        }
        ("append", [v]) => {
            match value_at(doc, path) {
                Some(V::List(l)) => {
                    grown(l.borrow().len(), "list")?;
                    l.putting(false, a)?.push(v.clone());
                }
                None | Some(V::Null) => store(path, V::list(vec![v.clone()]))?,
                Some(old) => store(path, V::list(vec![old, v.clone()]))?,
            }
            this.clone()
        }
        ("remove", []) => {
            drop_it()?;
            V::Null
        }
        ("move" | "overwrite", [to]) => {
            let to = match to {
                V::Obj(o) => match &*o.borrow() {
                    Obj::Path(_, p, _) => p.clone(),
                    _ => return Err(call::class_cast(&a[0], "java.lang.String")),
                },
                v => text::seq(std::slice::from_ref(v), 0)?,
            };
            if name == "move" && !told(&to) && !values_at(doc, &to)?.is_empty() {
                return Err(wrong(format!("Cannot move to non-empty destination [{to}]")));
            }
            match value_at(doc, path) {
                Some(v) => {
                    drop_it()?;
                    store(&to, v)?;
                }
                None if name == "overwrite" && !told(&to) => {
                    if let Some((m, name)) = found(doc, &to) {
                        m.changing()?.remove(&Key::from(name.as_str()));
                    }
                }
                None => {}
            }
            let doc = if told(&to) {
                V::map(Table::default())
            } else {
                doc.clone()
            };
            *of.putting(false, [&doc])? = Obj::Path(doc.clone(), to, true);
            this.clone()
        }
        ("transform", [f]) => {
            match value_at(doc, path) {
                Some(V::List(_)) => {
                    let mut out = Vec::new();
                    for v in values_at(doc, path)? {
                        run.tick()?;
                        out.push(run.call(f, &[v])?);
                    }
                    put_back(out)?;
                }
                Some(v) => {
                    let v = run.call(f, &[v])?;
                    store(path, v)?;
                }
                None => {}
            }
            this.clone()
        }
        ("deduplicate", []) => {
            if let Some(V::List(_)) = value_at(doc, path) {
                let mut seen: Table<()> = Table::default();
                let mut out = Vec::new();
                for v in values_at(doc, path)? {
                    if seen.insert(v.key()?, ()).is_none() {
                        out.push(v);
                    }
                }
                put_back(out)?;
            }
            this.clone()
        }
        ("removeValue", [i]) => {
            let i = num::int(i).unwrap_or(0);
            if i < 0 {
                return Err(wrong(format!("Cannot remove value at negative index [{i}]")));
            }
            let mut l = values_at(doc, path)?;
            if (i as usize) < l.len() {
                l.remove(i as usize);
                put_back(l)?;
            }
            this.clone()
        }
        ("removeValuesIf", [f]) => {
            let mut out = Vec::new();
            for v in values_at(doc, path)? {
                run.tick()?;
                if !run.test(f, std::slice::from_ref(&v))? {
                    out.push(v);
                }
            }
            put_back(out)?;
            this.clone()
        }
        ("doc" | "docs", _) => return Err(EsError::unsupported(format!("[field(..).{name}()] in a script"))),
        ("equals" | "hashCode" | "toString", _) => return Ok(None),
        _ => return coll::method(run, &V::list(values_at(doc, path)?), name, a, false),
    }))
}

/// The names of the properties of `metadata()` in `ctx`.
fn property(name: &str) -> &'static str {
    match name {
        "Id" => "_id",
        "Index" => "_index",
        "Routing" => "_routing",
        "Version" => "_version",
        "VersionType" => "_version_type",
        "Now" => "_now",
        _ => "op",
    }
}

/// The methods of `metadata()`.
pub fn on_metadata(run: &mut Run, ctx: &V, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let V::Map(m) = ctx else { return Err(coll::null()) };
    let get = |k: &str| m.borrow().get(k).cloned().unwrap_or(V::Null);
    Ok(Some(match (name, a) {
        ("getNow", []) => match get("_now") {
            V::Null => match get("_timestamp") {
                V::Null => V::time(Time::of_millis(crate::util::now_ms() as i64)),
                v => v,
            },
            v => match num::int(&v) {
                Some(ms) => V::time(Time::of_millis(ms)),
                None => v,
            },
        },
        ("getVersion", []) => match get("_version") {
            V::Null => return Err(coll::null()),
            v => num::to(types::Prim::Long, &v),
        },
        ("isVersionInternal", []) => V::Bool(num::int(&get("_version")) == Some(-3)),
        ("setVersionToInternal", []) => {
            m.changing()?.insert("_version", V::Int(-3));
            V::Null
        }
        (n, []) if n.starts_with("get") => get(property(&n[3..])),
        (n, [v]) if n.starts_with("set") => {
            let k = Key::from(property(&n[3..]));
            match (&k, Program::of(run).context().name, v) {
                (Key::Str(op), "update", V::Str(s))
                    if &**op == "op" && !["delete", "index", "noop"].contains(&&**s) =>
                {
                    return Err(super::fault::thrown_in(
                        "illegal_argument_exception",
                        format!("op must be one of [delete, index, noop], not [{s}]"),
                        &[of_script("UpdateMetadata.setOp(UpdateMetadata.java:93)").as_str()],
                    ))
                }
                _ => ctx_put(run, m, &k, v)?,
            }
            m.putting(false, a)?.insert(k, v.clone());
            V::Null
        }
        _ => return Ok(None),
    }))
}

/// Whether `ctx` takes a value: what is told about the document has rules (`CtxMap` of Elasticsearch).
pub fn ctx_put(run: &Run, m: &Shared<Table<V>>, k: &Key, v: &V) -> EsResult<()> {
    let (V::Map(ctx), Key::Str(name)) = (&run.doc, k) else {
        return Ok(());
    };
    if !ctx.same(m) {
        return Ok(());
    }
    let context = Program::of(run).context().name;
    // (a pipeline that puts something else there never worked)
    if run.kept && !(context == "ingest" && !matches!(v, V::Null)) {
        return Ok(());
    }
    checked(context, name, Some(v))
}

/// The same of what is taken away; `view`: from `entrySet()` and its like.
pub fn ctx_remove(run: &Run, m: &Shared<Table<V>>, k: &Key, view: bool) -> EsResult<()> {
    let (V::Map(ctx), Key::Str(name)) = (&run.doc, k) else {
        return Ok(());
    };
    if !ctx.same(m) || run.kept {
        return Ok(());
    }
    let context = Program::of(run).context().name;
    if view && &**name == "_source" && !is_document(context) {
        return Err(thrown(
            "unsupported_operation_exception",
            "Cannot remove key [_source] from ctx",
        ));
    }
    checked(context, name, None)
}

/// The same of all that is there.
pub fn ctx_clear(run: &Run, m: &Shared<Table<V>>) -> EsResult<()> {
    if !matches!(&run.doc, V::Map(ctx) if ctx.same(m)) {
        return Ok(());
    }
    let keys: Vec<Key> = m.borrow().keys().cloned().collect();
    // (the document is what goes first)
    let told = |k: &&Key| !matches!(k, Key::Str(s) if &**s == "_source");
    keys.iter().filter(told).try_for_each(|k| ctx_remove(run, m, k, false))
}

/// Whether a new name in `ctx` is a field of the document.
fn is_document(context: &str) -> bool {
    context == "ingest" || context == "processor_conditional"
}

fn checked(context: &str, name: &str, v: Option<&V>) -> EsResult<()> {
    const PUT: [&str; 2] = ["CtxMap.put(CtxMap.java:96)", "CtxMap.put(CtxMap.java:31)"];
    let bad = |typ: &str, why: String, first: &[&str], last: &[&str]| -> EsResult<()> {
        let frames: Vec<String> = first.iter().chain(last).map(|f| of_script(f)).collect();
        let frames: Vec<&str> = frames.iter().map(|f| f.as_str()).collect();
        Err(super::fault::thrown_in(typ, why, &frames))
    };
    let illegal = "illegal_argument_exception";
    let fields = is_document(context);
    let kept = || {
        bad(
            "unsupported_operation_exception",
            format!("Cannot remove key {name} from ctx"),
            &["CtxMap.remove(CtxMap.java:143)"],
            &[],
        )
    };
    if name == "_source" && !fields {
        return match v {
            Some(V::Map(_)) => Ok(()),
            None => kept(),
            Some(v) => {
                let what = match v {
                    V::Null => "[null]".into(),
                    v => format!("[{}] with type [{}]", v.text()?, v.type_name()),
                };
                let at = ["CtxMap.replaceSource(CtxMap.java:114)", "CtxMap.put(CtxMap.java:101)"];
                bad(
                    illegal,
                    format!("Expected [_source] to be a Map, not {what}"),
                    &at,
                    &PUT[1..],
                )
            }
        };
    }
    let any = |_: &V| true;
    let number = |v: &V| num::prim_of(v).is_some_and(|p| p != types::Prim::Bool && p != types::Prim::Char);
    let text = |v: &V| matches!(v, V::Str(_));
    // what a value has to be: its class and the test of it; whether it may be null; whether a script may change it
    type Rule<'a> = (&'a str, &'a dyn Fn(&V) -> bool, bool, bool);
    const TEXT: &str = "java.lang.String";
    const NUMBER: &str = "java.lang.Number";
    let rule: Option<Rule> = match (context, name) {
        ("update", "op") => Some((TEXT, &text, true, true)),
        ("update_by_query" | "reindex", "op") => Some((TEXT, &text, false, true)),
        ("reindex", "_index") => Some((TEXT, &any, false, true)),
        ("reindex", "_id") => Some((TEXT, &any, true, true)),
        ("reindex", "_routing") => Some((TEXT, &text, true, true)),
        ("reindex", "_version") => Some((NUMBER, &number, true, true)),
        ("update" | "update_by_query", "_index" | "_id" | "_routing" | "_version") => Some((TEXT, &any, false, false)),
        ("update" | "update_by_query" | "reindex", "_now") | ("update", "_type") => Some((TEXT, &any, false, false)),
        ("ingest", "_index" | "_id" | "_routing" | "_version_type") => Some((TEXT, &text, true, true)),
        ("ingest", "_version") => Some((NUMBER, &number, false, true)),
        ("ingest", "_if_seq_no" | "_if_primary_term") => Some((NUMBER, &number, true, true)),
        ("ingest", "_dynamic_templates") => Some(("java.util.Map", &|v| matches!(v, V::Map(_)), true, true)),
        _ => None,
    };
    let Some((class, fits, null, writable)) = rule else {
        return match v {
            Some(v) if !fields => bad(
                illegal,
                format!("Cannot put key [{name}] with value [{}] into ctx", v.text()?),
                &["CtxMap.put(CtxMap.java:103)"],
                &PUT[1..],
            ),
            None if !fields => kept(),
            _ => Ok(()),
        };
    };
    let Some(v) = v else {
        return match null && writable {
            true => Ok(()),
            false => bad(
                illegal,
                format!("{name} cannot be removed"),
                &[
                    "Metadata$FieldProperty.check(Metadata.java:379)",
                    "Metadata.remove(Metadata.java:255)",
                ],
                &["CtxMap.remove(CtxMap.java:137)"],
            ),
        };
    };
    let mut put = vec!["Metadata.put(Metadata.java:218)"];
    if context == "reindex" {
        put.push("ReindexMetadata.put(ReindexMetadata.java:108)");
    }
    put.extend(PUT);
    let check = "Metadata$FieldProperty.check(Metadata.java:373)";
    if !writable {
        let at = ["Metadata$FieldProperty.check(Metadata.java:363)"];
        return bad(illegal, format!("{name} cannot be updated"), &at, &put);
    }
    if matches!(v, V::Null) {
        return match null {
            true => Ok(()),
            false => {
                let at = ["Metadata$FieldProperty.check(Metadata.java:370)"];
                bad(illegal, format!("{name} cannot be null"), &at, &put)
            }
        };
    }
    if !fits(v) {
        let (value, is) = (v.text()?, v.type_name());
        return bad(
            illegal,
            format!("{name} [{value}] is wrong type, expected assignable to [{class}], not [{is}]"),
            &["Metadata$FieldProperty.checkType(Metadata.java:402)", check],
            &put,
        );
    }
    let V::Str(s) = v else { return Ok(()) };
    let checked = "Metadata$FieldProperty.checkType(Metadata.java:407)";
    match (context, name, &**s) {
        ("update_by_query" | "reindex", "op", "delete" | "index" | "noop") => Ok(()),
        ("update_by_query" | "reindex", "op", s) => bad(
            illegal,
            format!("[op] must be one of delete, index, noop, not [{s}]"),
            &["Metadata.lambda$stringSetValidator$1(Metadata.java:416)", checked, check],
            &put,
        ),
        ("ingest", "_version_type", s) if !["internal", "external", "external_gte"].contains(&s) => bad(
            illegal,
            format!(
                "_version_type must be a null or one of [internal, external, external_gte] but was [{s}] with type [{TEXT}]"
            ),
            &["IngestDocMetadata.versionTypeValidator(IngestDocMetadata.java:106)", checked, check],
            &put,
        ),
        _ => Ok(()),
    }
}

/// Where in the code of Elasticsearch something is thrown.
fn of_script(at: &str) -> String {
    let package = if at.starts_with("Ingest") { "ingest" } else { "script" };
    format!("org.elasticsearch.server@9.5.7/org.elasticsearch.{package}.{at}")
}

// ---------------------------------------------------------------------------------------------------------
// functions of single contexts

/// `Processors.json(..)` and the like.
pub fn processor(run: &Run, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let by = |kind: &str, v: &V, cfg: J| -> EsResult<J> {
        crate::ingest::by_script(kind, v.checked_json()?, cfg).map_err(|e| wrong(e.reason))
    };
    let none = serde_json::json!({});
    Ok(Some(match name {
        "bytes" => V::Int(by("bytes", &a[0], none)?.as_i64().unwrap_or(0)),
        "lowercase" => V::str(text::seq(a, 0)?.to_lowercase()),
        "uppercase" => V::str(text::seq(a, 0)?.to_uppercase()),
        "urlDecode" => V::read_json(&by("urldecode", &a[0], none)?)?,
        "uriParts" => V::read_json(&by("uri_parts", &a[0], serde_json::json!({"keep_original": false}))?)?,
        "json" | "jsonLenient" => {
            let mut cfg = serde_json::json!({"target_field": "f"});
            if name == "jsonLenient" {
                cfg["strict_json_parsing"] = J::Bool(false);
            }
            match a {
                [v] => V::read_json(&by("json", v, cfg)?)?,
                [V::Map(m), f] => {
                    let f = f.text()?;
                    let Some(V::Map(new)) = m
                        .borrow()
                        .get(&f)
                        .cloned()
                        .map(|v| by("json", &v, cfg).and_then(|j| V::read_json(&j)))
                        .transpose()?
                    else {
                        return Err(wrong("cannot add non-map fields to root of document"));
                    };
                    grown(m.borrow().len() + new.borrow().len(), "map")?;
                    for (k, v) in new.borrow().all() {
                        ctx_put(run, m, k, v)?;
                    }
                    new.borrow().pour(&mut *m.changing()?)?;
                    V::Null
                }
                _ => return Err(thrown("null_pointer_exception", NO_REASON)),
            }
        }
        _ => return Ok(None),
    }))
}

/// The functions of `MovingFunctions`.
pub fn moving(name: &str, a: &[V]) -> EsResult<Option<V>> {
    let all = a[0].items()?.ok_or_else(coll::null)?;
    let num = |i: usize| a.get(i).and_then(as_f64).unwrap_or(f64::NAN);
    let l: Vec<f64> = all.iter().filter_map(as_f64).filter(|x| !x.is_nan()).collect();
    let n = l.len() as f64;
    Ok(Some(V::Num(match name {
        "max" => l.iter().copied().reduce(misc::java_max).unwrap_or(f64::NAN),
        "min" => l.iter().copied().reduce(misc::java_min).unwrap_or(f64::NAN),
        "sum" => l.iter().sum::<f64>() + 0.0,
        "unweightedAvg" => l.iter().sum::<f64>() / n,
        "stdDev" => match l.is_empty() || num(1).is_nan() {
            true => f64::NAN,
            false => (l.iter().fold(0.0, |s, x| s + (x - num(1)).powi(2)) / n).sqrt(),
        },
        "linearWeightedAvg" => {
            let (mut sum, mut weight) = (0.0, 0.0);
            for (i, x) in l.iter().enumerate() {
                sum += x * (i + 1) as f64;
                weight += (i + 1) as f64;
            }
            match l.is_empty() {
                true => f64::NAN,
                false => sum / weight,
            }
        }
        "ewma" => {
            let alpha = num(1);
            let mut it = l.iter();
            match it.next() {
                Some(first) => it.fold(*first, |s, x| x * alpha + s * (1.0 - alpha)),
                None => f64::NAN,
            }
        }
        "holt" => {
            let (alpha, beta) = (num(1), num(2));
            let (mut s, mut b) = (0.0, 0.0);
            for (i, x) in l.iter().enumerate() {
                let (last_s, last_b) = (s, b);
                if i == 0 {
                    s = *x;
                } else {
                    s = alpha * x + (1.0 - alpha) * (last_s + last_b);
                    b = beta * (s - last_s) + (1.0 - beta) * last_b;
                }
            }
            match l.is_empty() {
                true => f64::NAN,
                false => s,
            }
        }
        "holtWinters" => {
            let (alpha, beta, gamma) = (num(1), num(2), num(3));
            let period = a.get(4).and_then(num::int).unwrap_or(0);
            let times = matches!(a.get(5), Some(V::Bool(true)));
            if all.is_empty() {
                return Ok(Some(V::Num(f64::NAN)));
            }
            if period < 1 || (all.len() as i64) < period.saturating_mul(2) {
                return Err(wrong(format!(
                    "Holt-Winters aggregation requires at least (2 * period == 2 * {period} == {}) data-points to \
                     function.  Only [{}] were provided.",
                    period.wrapping_mul(2),
                    all.len()
                )));
            }
            let p = period as usize;
            let mut vs: Vec<f64> = l.iter().map(|x| if times { x + 0.000_000_000_1 } else { *x }).collect();
            if vs.is_empty() {
                return Ok(Some(V::Num(f64::NAN)));
            }
            vs.resize(all.len(), 0.0);
            let (mut s, mut b) = (0.0, 0.0);
            for i in 0..p {
                s += vs[i];
                b += (vs[i + p] - vs[i]) / p as f64;
            }
            s /= p as f64;
            b /= p as f64;
            let (mut last_s, mut last_b) = (s, 0.0);
            let mut seasonal = vec![0.0; vs.len()];
            if s != 0.0 {
                for i in 0..p {
                    seasonal[i] = vs[i] / s;
                }
            }
            for i in p..vs.len() {
                let before = seasonal[i - p];
                let level = if times { vs[i] / before } else { vs[i] - before };
                s = alpha * level + (1.0 - alpha) * (last_s + last_b);
                b = beta * (s - last_s) + (1.0 - beta) * last_b;
                seasonal[i] = match times {
                    true => gamma * (vs[i] / (last_s + last_b)) + (1.0 - gamma) * before,
                    false => gamma * (vs[i] - (last_s - last_b)) + (1.0 - gamma) * before,
                };
                (last_s, last_b) = (s, b);
            }
            let at = seasonal[vs.len() - p];
            match times {
                true => (s + b) * at,
                false => s + b + at,
            }
        }
        _ => return Ok(None),
    })))
}
