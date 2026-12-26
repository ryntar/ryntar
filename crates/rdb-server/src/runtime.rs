//! Runtime fields of a search request (`runtime_mappings`): fields computed when the request runs, by a
//! painless script that calls `emit(value)`, or read from `_source` when the definition has no script.
//!
//! They can be queried (`term`, `terms`, `range`, `exists`, `prefix`, `wildcard`, `match`) and returned in
//! `fields`. The queries are found in the request body before it is parsed and replaced by a `__runtime`
//! query that computes the field for every document of a segment; every other use of a runtime field
//! (other queries, highlighting, ...) is refused rather than answered as if the field were unmapped.
//! Aggregations and sorting read a column computed for every segment (`RuntimeField::column`).

use rdb_common::sync::Arc;
use std::cmp::Ordering;
use std::collections::HashSet;

use serde_json::{json, Map, Value as J};

use crate::error::{EsError, EsResult};
use crate::painless::V;
use crate::query::ShardCtx;
use crate::scriptdoc::{Bound, Names};

const TYPES: &[&str] = &["keyword", "long", "double", "boolean", "date"];
const LEAVES: &[&str] = &["term", "terms", "range", "exists", "prefix", "wildcard", "match"];

/// The most values a runtime field may have in a document, as in Elasticsearch.
const MAX_VALUES: usize = 100;

#[derive(Debug)]
pub struct RuntimeField {
    pub name: String,
    pub typ: String,
    /// the script definition (compiled where it runs: a compiled script stays on its thread)
    script: Option<J>,
    /// of a `date`: how its values are printed and read
    format: Option<String>,
}

/// The field over the rows of a segment.
pub struct Rows<'f> {
    field: &'f RuntimeField,
    seg: Arc<crate::index::Seg>,
    /// the script there, and the list of what it emits
    run: Option<(Bound, V)>,
}

thread_local! {
    /// The runtime fields being read, each for the script of the one before it.
    static READING: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

impl RuntimeField {
    pub fn parse(name: &str, def: &J) -> EsResult<RuntimeField> {
        let o = def
            .as_object()
            .ok_or_else(|| EsError::parsing(format!("Expected map for runtime field [{name}] definition")))?;
        let typ = o
            .get("type")
            .and_then(|x| x.as_str())
            .ok_or_else(|| EsError::parsing(format!("No type specified for runtime field [{name}]")))?;
        let format = o.get("format").and_then(|f| f.as_str()).map(str::to_string);
        if let (Some(f), "date") = (&format, typ) {
            crate::datemath::check_format(f).map_err(EsError::illegal)?;
        }
        let known = |k: &str| matches!(k, "type" | "script") || (k == "format" && typ == "date");
        if let Some(k) = o.keys().find(|k| !known(k)) {
            if matches!(
                k.as_str(),
                "format" | "on_script_error" | "fields" | "meta" | "null_value"
            ) {
                return Err(EsError::unsupported(format!("runtime field option [{k}]")));
            }
            return Err(EsError::new(
                400,
                "mapper_parsing_exception",
                format!("unknown parameter [{k}] on runtime field [{name}] of type [{typ}]"),
            ));
        }
        if !TYPES.contains(&typ) {
            return Err(EsError::unsupported(format!("runtime fields of type [{typ}]")));
        }
        let script = o.get("script").cloned();
        if let Some(s) = &script {
            crate::painless::parse(s)?;
        }
        Ok(RuntimeField {
            name: name.to_string(),
            typ: typ.to_string(),
            script,
            format,
        })
    }

    /// The field in a segment.
    pub fn rows(&self, ctx: &ShardCtx<'_>, st: &crate::index::SegState) -> EsResult<Rows<'_>> {
        let run = match &self.script {
            None => None,
            Some(def) => {
                let name = self.name.clone();
                let around = READING.with_borrow(|r| match r.contains(&name) {
                    true => Some(r.iter().chain([&name]).cloned().collect::<Vec<_>>().join(" -> ")),
                    false => None,
                });
                if let Some(names) = around {
                    return Err(EsError::illegal(format!(
                        "Cyclic dependency detected while resolving runtime fields: {names}"
                    )));
                }
                READING.with_borrow_mut(|r| r.push(name));
                let bound = self.bind(def, ctx, st);
                READING.with_borrow_mut(|r| r.pop());
                Some(bound?)
            }
        };
        Ok(Rows {
            field: self,
            seg: st.seg.clone(),
            run,
        })
    }

    fn bind(&self, def: &J, ctx: &ShardCtx<'_>, st: &crate::index::SegState) -> EsResult<(Bound, V)> {
        let (prog, params) = crate::painless::parsed(def)?;
        let text = def.as_str().or_else(|| def["source"].as_str()).unwrap_or_default();
        let names = Names::of(prog.doc_reads(), &[&params]);
        let emitted = V::list(vec![]);
        let mut bound = Bound::new((prog, text), V::from_json(&params), &names, ctx, st, false)?;
        bound.set(bound.name(crate::painless::EMITTED), emitted.clone());
        Ok((bound, emitted))
    }

    /// The values as the hits show them.
    fn shown(&self, vals: Vec<J>, format: Option<&str>) -> Vec<J> {
        if self.typ != "date" {
            return vals;
        }
        let format = format.or(self.format.as_deref());
        let one = |v: J| {
            J::String(crate::datemath::format_date(
                format,
                v.as_i64().unwrap_or(0),
                &crate::tz::Zone::UTC,
            ))
        };
        vals.into_iter().map(one).collect()
    }

    /// A value of a document as a mapped field of the type takes it.
    fn read(&self, v: &J) -> Option<J> {
        // (a fraction is cut off)
        let whole = |x: f64| (x > -9.3e18 && x < 9.223_372_036_854_775e18).then(|| json!(x as i64));
        match (self.typ.as_str(), v) {
            ("date", v) => self.instant(v, false, None, None).ok(),
            ("keyword", J::Number(n)) if n.is_f64() => {
                let text = crate::util_fmt::java_double_string(n.as_f64()?);
                Some(J::String(text))
            }
            ("long", J::Number(n)) => n.as_i64().map(J::from).or_else(|| whole(n.as_f64()?)),
            ("long", J::String(s)) => match s.parse::<i64>() {
                Ok(i) => Some(json!(i)),
                Err(_) if s.bytes().all(|b| b.is_ascii_digit() || b"+-.eE".contains(&b)) => whole(s.parse().ok()?),
                Err(_) => None,
            },
            ("double", J::String(s)) => {
                let s = s.trim_matches(|c| c <= ' ');
                match s.trim_start_matches(['+', '-']) {
                    "NaN" => Some(json!("NaN")),
                    "Infinity" => Some(json!(if s.starts_with('-') { "-Infinity" } else { "Infinity" })),
                    _ => {
                        let s = s.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(s);
                        let plain = s.bytes().all(|b| b.is_ascii_digit() || b"+-.eE".contains(&b));
                        let x = s.parse::<f64>().ok().filter(|x| plain && x.is_finite())?;
                        Some(json!(x))
                    }
                }
            }
            _ => self.convert(v).ok(),
        }
    }

    /// The field over the rows of a segment as a column, for aggregations and sorting: per row the smallest
    /// value, the further ones (ascending) in the multi-value structure. A boolean is 0 or 1, a date its milliseconds.
    pub fn column(
        &self,
        st: &crate::index::SegState,
        ctx: &ShardCtx<'_>,
    ) -> EsResult<(Arc<crate::index::Dv>, Arc<crate::index::MultiCol>)> {
        use crate::index::{Dv, MultiCol, MvData};
        let rows = st.seg.rows as usize;
        let mut per: Vec<Vec<J>> = vec![Vec::new(); rows];
        // (only of the rows the search found: a script may be meant for no others)
        let live = (0..st.seg.rows).filter(|r| st.live(*r)).collect();
        let mut run = self.rows(ctx, st)?;
        for (n, row) in crate::scorefn::only_among(st, live).iter().enumerate() {
            if n % 64 == 0 {
                crate::memgov::check_search("runtime field")?;
                crate::util::in_time();
            }
            per[row as usize] = run.of(row)?;
        }
        let has: Vec<bool> = per.iter().map(|v| !v.is_empty()).collect();
        let valid = Some(rdb_codec::Bitmap::from_fn(rows, |i| has[i]));
        let (mut mrows, mut offs): (Vec<u32>, Vec<u32>) = (Vec::new(), Vec::new());
        let data;
        let dv = match self.typ.as_str() {
            "keyword" => {
                let mut dict: Vec<Arc<str>> = per.iter().flatten().filter_map(|v| v.as_str()).map(Arc::from).collect();
                dict.sort();
                dict.dedup();
                let code = |s: &str| dict.binary_search_by(|d| (**d).cmp(s)).unwrap_or(0) as u32;
                let mut codes = vec![0u32; rows];
                let mut vals = Vec::new();
                for (row, v) in per.iter().enumerate() {
                    let mut cs: Vec<u32> = v.iter().filter_map(|x| x.as_str()).map(code).collect();
                    cs.sort_unstable();
                    cs.dedup();
                    if let Some((first, rest)) = cs.split_first() {
                        codes[row] = *first;
                        if !rest.is_empty() {
                            mrows.push(row as u32);
                            offs.push(vals.len() as u32);
                            vals.extend_from_slice(rest);
                        }
                    }
                }
                data = MvData::K(vals);
                Dv::K {
                    codes,
                    valid,
                    dict: Arc::new(dict),
                }
            }
            "long" | "date" | "boolean" => {
                let whole = |x: &J| x.as_i64().or_else(|| x.as_bool().map(i64::from));
                let mut out = vec![0i64; rows];
                let mut vals = Vec::new();
                for (row, v) in per.iter().enumerate() {
                    let mut xs: Vec<i64> = v.iter().filter_map(whole).collect();
                    xs.sort_unstable();
                    if let Some((first, rest)) = xs.split_first() {
                        out[row] = *first;
                        if !rest.is_empty() {
                            mrows.push(row as u32);
                            offs.push(vals.len() as u32);
                            vals.extend_from_slice(rest);
                        }
                    }
                }
                data = MvData::I(vals);
                Dv::I { vals: out, valid }
            }
            _ => {
                let mut out = vec![0f64; rows];
                let mut vals = Vec::new();
                for (row, v) in per.iter().enumerate() {
                    let mut xs: Vec<f64> = v.iter().filter_map(|x| x.as_f64()).collect();
                    xs.sort_by(|a, b| a.total_cmp(b));
                    if let Some((first, rest)) = xs.split_first() {
                        out[row] = *first;
                        if !rest.is_empty() {
                            mrows.push(row as u32);
                            offs.push(vals.len() as u32);
                            vals.extend_from_slice(rest);
                        }
                    }
                }
                data = MvData::F(vals);
                Dv::F { vals: out, valid }
            }
        };
        offs.push(data.len() as u32);
        Ok((Arc::new(dv), Arc::new(MultiCol::from_parts(&mrows, &offs, &data))))
    }

    fn convert(&self, v: &J) -> EsResult<J> {
        let bad = || {
            EsError::illegal(format!(
                "value [{v}] of runtime field [{}] is not a [{}]",
                self.name, self.typ
            ))
        };
        Ok(match self.typ.as_str() {
            "date" => match v {
                J::Number(n) => json!(n.as_i64().unwrap_or_else(|| n.as_f64().unwrap_or(0.0) as i64)),
                _ => return Err(bad()),
            },
            "keyword" => match v {
                J::String(s) => J::String(s.clone()),
                J::Number(_) | J::Bool(_) => J::String(v.to_string()),
                _ => return Err(bad()),
            },
            "long" => match v {
                J::Number(n) => json!(n.as_i64().unwrap_or_else(|| n.as_f64().unwrap_or(0.0) as i64)),
                J::String(s) => json!(s.parse::<i64>().map_err(|_| bad())?),
                _ => return Err(bad()),
            },
            "double" => match v {
                J::Number(n) => json!(n.as_f64().unwrap_or(0.0)),
                J::String(s) => json!(s.parse::<f64>().map_err(|_| bad())?),
                _ => return Err(bad()),
            },
            _ => match v {
                J::Bool(b) => J::Bool(*b),
                J::String(s) if s == "true" || s == "false" => J::Bool(s == "true"),
                _ => return Err(bad()),
            },
        })
    }

    /// A date of a query on the field, in milliseconds.
    fn instant(&self, v: &J, up: bool, format: Option<&str>, zone: Option<&str>) -> EsResult<J> {
        crate::datemath::DateOpts::new(format.or(self.format.as_deref()), zone)
            .and_then(|o| crate::datemath::resolve(v, up, &o))
            .map(J::from)
            .map_err(|e| EsError::new(400, "parse_exception", e))
    }

    /// Orders two values of the field's type; `None` when `b` cannot be read as that type.
    fn compare(&self, a: &J, b: &J) -> Option<Ordering> {
        // a long compares with the bound as written: `lt 1.5` keeps 1 and `term 1.5` matches nothing
        if self.typ == "long" {
            // (whole numbers as they are: a float has 53 bits)
            let whole = b
                .as_i64()
                .or_else(|| b.as_str().and_then(|s| s.trim().parse::<i64>().ok()));
            if let (Some(x), Some(y)) = (a.as_i64(), whole) {
                return Some(x.cmp(&y));
            }
            let bound = b
                .as_f64()
                .or_else(|| b.as_str().and_then(|s| s.trim().parse::<f64>().ok()))?;
            return a.as_f64()?.partial_cmp(&bound);
        }
        let b = self.convert(b).ok()?;
        match self.typ.as_str() {
            "date" => Some(a.as_i64()?.cmp(&b.as_i64()?)),
            "long" | "double" => a.as_f64()?.partial_cmp(&b.as_f64()?),
            "boolean" => Some(a.as_bool()?.cmp(&b.as_bool()?)),
            _ => Some(a.as_str()?.cmp(b.as_str()?)),
        }
    }
}

/// Values at a dotted path of a source document, arrays flattened.
fn collect(v: &J, path: &str, out: &mut Vec<J>) {
    match v {
        J::Array(a) => a.iter().for_each(|x| collect(x, path, out)),
        J::Object(o) => {
            if path.is_empty() {
                return;
            }
            if let Some(x) = o.get(path) {
                collect(x, "", out);
            }
            for (k, x) in o {
                if let Some(rest) = path.strip_prefix(k.as_str()).and_then(|r| r.strip_prefix('.')) {
                    collect(x, rest, out);
                }
            }
        }
        other if path.is_empty() => out.push(other.clone()),
        _ => {}
    }
}

impl Rows<'_> {
    /// The values of a row, of the field's type and in order.
    pub fn of(&mut self, row: u32) -> EsResult<Vec<J>> {
        let field = self.field;
        let mut out: Vec<J> = match &mut self.run {
            None => {
                let src: J = crate::jsonin::from_slice(&self.seg.source(row)?).unwrap_or(J::Null);
                let mut raw = Vec::new();
                collect(&src, &field.name, &mut raw);
                // (what a document has there need not be of the type: such a value is passed over)
                raw.iter()
                    .filter(|v| !v.is_null())
                    .filter_map(|v| field.read(v))
                    .collect()
            }
            Some((bound, emitted)) => {
                if let V::List(l) = &*emitted {
                    l.borrow_mut().clear();
                }
                let raw = crate::api::guarded_reading(|| {
                    bound.go(row, 0.0)?;
                    bound.step()?;
                    emitted.checked_json()
                })?;
                let raw = raw.as_array().map_or(&[][..], |a| a);
                let given = raw.iter().filter(|v| !v.is_null());
                given.map(|v| field.convert(v)).collect::<EsResult<_>>()?
            }
        };
        if out.len() > MAX_VALUES {
            return Err(EsError::illegal(format!(
                "Runtime field [{}] is emitting [{}] values while the maximum number of values allowed is [{MAX_VALUES}]",
                field.name,
                out.len()
            )));
        }
        out.sort_by(|a, b| match (a, b) {
            (J::String(a), J::String(b)) => a.cmp(b),
            (J::Bool(a), J::Bool(b)) => a.cmp(b),
            _ => match (a.as_i64(), b.as_i64()) {
                (Some(a), Some(b)) => a.cmp(&b),
                _ => a.as_f64().partial_cmp(&b.as_f64()).unwrap_or(Ordering::Equal),
            },
        });
        Ok(out)
    }

    /// The values of a row as `fields` of a hit shows them.
    pub fn shown(&mut self, row: u32, format: Option<&str>) -> EsResult<Vec<J>> {
        let vals = self.of(row)?;
        Ok(self.field.shown(vals, format))
    }
}

/// What a query asks of the values of a runtime field.
#[derive(Debug)]
pub enum Pred {
    Any(Wanted),
    /// gt, gte, lt, lte
    Range(Box<[Option<J>; 4]>),
    Exists,
    Pattern(Box<crate::multiterm::TermMatcher>),
}

/// The terms a query looks for, as values of the type of the field: read once, not for every document.
#[derive(Debug)]
pub enum Wanted {
    Text(HashSet<String>),
    Long(HashSet<i64>),
    /// (by the bits, with one zero)
    Double(HashSet<u64>),
    Bool(HashSet<bool>),
}

impl Wanted {
    fn of(rf: &RuntimeField, terms: &[J]) -> EsResult<Wanted> {
        let read = |v: &J| match v {
            J::Array(_) | J::Object(_) => Err(EsError::parsing(format!(
                "[terms] unknown token [END_ARRAY] after [{}]",
                rf.name
            ))),
            v => rf.convert(v).map_err(|_| {
                let text = v.as_str().map_or_else(|| v.to_string(), String::from);
                let why = match rf.typ.as_str() {
                    "boolean" => format!("Failed to parse value [{text}] as only [true] or [false] are allowed."),
                    _ => format!("For input string: \"{text}\""),
                };
                EsError::new(400, "query_shard_exception", format!("failed to create query: {why}"))
            }),
        };
        Ok(match rf.typ.as_str() {
            "date" => {
                let instant = |v: &J| Ok(rf.instant(v, false, None, None)?.as_i64().unwrap_or(0));
                Wanted::Long(terms.iter().map(instant).collect::<EsResult<_>>()?)
            }
            "long" => {
                let mut set = HashSet::new();
                for v in terms {
                    let text = v.as_str().map(str::trim);
                    let number = v.as_f64().or_else(|| text.and_then(|t| t.parse().ok()));
                    match (v.as_i64().or_else(|| text.and_then(|t| t.parse().ok())), number) {
                        (Some(x), _) => {
                            set.insert(x);
                        }
                        // (2.0 is 2; no whole number is 1.5)
                        (None, Some(x)) => {
                            let whole = x.fract() == 0.0 && x >= i64::MIN as f64 && x < i64::MAX as f64;
                            set.extend(whole.then_some(x as i64));
                        }
                        (None, None) => {
                            read(v)?;
                        }
                    }
                }
                Wanted::Long(set)
            }
            "double" => {
                let bits = |v: &J| Ok((read(v)?.as_f64().unwrap_or(0.0) + 0.0).to_bits());
                Wanted::Double(terms.iter().map(bits).collect::<EsResult<_>>()?)
            }
            "boolean" => {
                let bit = |v: &J| Ok(read(v)? == J::Bool(true));
                Wanted::Bool(terms.iter().map(bit).collect::<EsResult<_>>()?)
            }
            _ => {
                let text = |v: &J| Ok(read(v)?.as_str().unwrap_or("").to_string());
                Wanted::Text(terms.iter().map(text).collect::<EsResult<_>>()?)
            }
        })
    }

    fn has(&self, v: &J) -> bool {
        match self {
            Wanted::Text(s) => v.as_str().is_some_and(|v| s.contains(v)),
            Wanted::Long(s) => v.as_i64().is_some_and(|v| s.contains(&v)),
            Wanted::Double(s) => v.as_f64().is_some_and(|v| s.contains(&(v + 0.0).to_bits())),
            Wanted::Bool(s) => v.as_bool().is_some_and(|v| s.contains(&v)),
        }
    }

    fn len(&self) -> usize {
        match self {
            Wanted::Text(s) => s.len(),
            Wanted::Long(s) => s.len(),
            Wanted::Double(s) => s.len(),
            Wanted::Bool(s) => s.len(),
        }
    }
}

impl Pred {
    /// How many terms the query looks for.
    pub fn terms(&self) -> usize {
        match self {
            Pred::Any(w) => w.len(),
            _ => 0,
        }
    }

    /// Reads a leaf query (`{"term": {"f": ...}}`) on the field.
    pub fn parse(kind: &str, body: &J, rf: &RuntimeField) -> EsResult<(Pred, f32)> {
        let field = rf.name.as_str();
        let p = body.get(field).cloned().unwrap_or(J::Null);
        let boost = |b: &J| crate::query::boost_of(kind, b);
        let value = |key: &str| match &p {
            J::Object(o) => o.get(key).cloned().unwrap_or(J::Null),
            v => v.clone(),
        };
        let one = |key: &str| match value(key) {
            J::Null => Err(EsError::illegal("field name is null or empty")),
            v => Wanted::of(rf, &[v]).map(Pred::Any),
        };
        let check = |allowed: &[&str]| -> EsResult<()> {
            if let J::Object(o) = &p {
                if let Some(k) = o.keys().find(|k| !allowed.contains(&k.as_str())) {
                    return Err(EsError::parsing(format!("[{kind}] query does not support [{k}]")));
                }
            }
            Ok(())
        };
        Ok(match kind {
            "term" => {
                check(&["value", "boost", "_name"])?;
                (one("value")?, boost(&p)?)
            }
            "match" => {
                check(&["query", "boost", "_name"])?;
                (one("query")?, boost(&p)?)
            }
            "terms" => match &p {
                J::Array(terms) if terms.contains(&J::Null) => {
                    return Err(EsError::parsing("No value specified for terms query"))
                }
                J::Array(terms) => (Pred::Any(Wanted::of(rf, terms)?), boost(body)?),
                _ => return Err(EsError::parsing(format!("[terms] query does not support [{field}]"))),
            },
            "exists" => (Pred::Exists, boost(body)?),
            "range" => {
                let date = rf.typ == "date";
                match date {
                    true => check(&["gt", "gte", "lt", "lte", "boost", "_name", "format", "time_zone"])?,
                    false => check(&["gt", "gte", "lt", "lte", "boost", "_name"])?,
                }
                let text = |k: &str| p.get(k).and_then(|v| v.as_str());
                let get = |k: &str| match p.get(k).filter(|v| !v.is_null()) {
                    Some(v) if date => rf
                        .instant(v, matches!(k, "gt" | "lte"), text("format"), text("time_zone"))
                        .map(Some),
                    v => Ok(v.cloned()),
                };
                (
                    Pred::Range(Box::new([get("gt")?, get("gte")?, get("lt")?, get("lte")?])),
                    boost(&p)?,
                )
            }
            "prefix" => {
                check(&["value", "boost", "_name"])?;
                let v = value("value");
                let m = crate::multiterm::TermMatcher::prefix(
                    &v.as_str().map(String::from).unwrap_or_else(|| v.to_string()),
                    false,
                );
                (Pred::Pattern(Box::new(m)), boost(&p)?)
            }
            _ => {
                check(&["value", "boost", "_name"])?;
                let v = value("value");
                let m = crate::multiterm::TermMatcher::wildcard(
                    &v.as_str().map(String::from).unwrap_or_else(|| v.to_string()),
                    false,
                );
                (Pred::Pattern(Box::new(m)), boost(&p)?)
            }
        })
    }

    pub fn test(&self, rf: &RuntimeField, values: &[J]) -> bool {
        match self {
            Pred::Exists => !values.is_empty(),
            Pred::Any(want) => values.iter().any(|v| want.has(v)),
            Pred::Range(b) => values.iter().any(|v| {
                let [gt, gte, lt, lte] = &**b;
                let ok = |b: &Option<J>, good: &[Ordering]| {
                    b.as_ref()
                        .is_none_or(|b| rf.compare(v, b).is_some_and(|o| good.contains(&o)))
                };
                ok(gt, &[Ordering::Greater])
                    && ok(gte, &[Ordering::Greater, Ordering::Equal])
                    && ok(lt, &[Ordering::Less])
                    && ok(lte, &[Ordering::Less, Ordering::Equal])
            }),
            Pred::Pattern(m) => values.iter().any(|v| match v {
                J::String(s) => m.is_match(s),
                other => m.is_match(&other.to_string()),
            }),
        }
    }
}

/// Takes `runtime_mappings` out of a search body and rewrites the queries on its fields; the fields that the rest of
/// the request reads go to `__runtime_cols`, those `fields` asks for to `__runtime_fields`. Tells whether there were any.
pub fn rewrite(body: &mut J) -> EsResult<bool> {
    let Some(o) = body.as_object_mut() else {
        return Ok(false);
    };
    let Some(defs) = o.remove("runtime_mappings") else {
        return Ok(false);
    };
    let defs = match defs {
        J::Object(m) => m,
        _ => return Err(EsError::parsing("[runtime_mappings] must be an object")),
    };
    let mut parsed = Vec::new();
    for (name, def) in &defs {
        RuntimeField::parse(name, def)?;
        parsed.push(name.clone());
    }
    let known: HashSet<&str> = parsed.iter().map(String::as_str).collect();
    let mut query = |q: &mut J| {
        replace(q, &defs)?;
        match unsupported_in(q, "query", &known) {
            Some(n) => Err(EsError::unsupported(format!(
                "this query on the runtime field [{n}] (supported: {})",
                LEAVES.join(", ")
            ))),
            None => Ok(()),
        }
    };
    for key in ["query", "post_filter"] {
        if let Some(q) = o.get_mut(key) {
            query(q)?;
        }
    }
    for key in ["aggs", "aggregations"] {
        if let Some(a) = o.get_mut(key) {
            queries_of(a, &mut query)?;
        }
    }
    // aggregations and sorting read the fields as columns computed per segment (see `column`)
    let mut cols = Map::new();
    for key in ["aggs", "aggregations", "sort"] {
        if let Some(v) = o.get(key) {
            let mut found: HashSet<&str> = HashSet::new();
            named(v, &known, key == "sort", false, &mut |n| {
                found.insert(n);
            });
            for n in parsed.iter().filter(|n| found.contains(n.as_str())) {
                cols.insert(n.clone(), defs[n].clone());
            }
        }
    }
    if !cols.is_empty() {
        o.insert("__runtime_cols".into(), J::Object(cols));
    }
    for key in ["docvalue_fields", "highlight", "collapse", "script_fields", "rescore"] {
        if let Some(n) = o.get(key).and_then(|v| unsupported_in(v, key, &known)) {
            return Err(EsError::unsupported(format!("[{key}] on the runtime field [{n}]")));
        }
    }
    // `fields`: the runtime ones are computed where the hits are read
    let mut wanted = Map::new();
    if let Some(J::Array(list)) = o.get_mut("fields") {
        list.retain(|f| {
            let pat = f
                .as_str()
                .or_else(|| f.get("field").and_then(|x| x.as_str()))
                .unwrap_or("");
            let hits: Vec<&String> = parsed.iter().filter(|n| crate::util::wildcard(pat, n)).collect();
            for n in &hits {
                let format = f.get("format").cloned().unwrap_or(J::Null);
                wanted
                    .entry((*n).clone())
                    .or_insert_with(|| json!({"def": defs[*n], "format": format}));
            }
            // a pattern may also name mapped fields; an exact runtime name names only that field
            !(hits.len() == 1 && hits[0] == pat)
        });
    }
    if !wanted.is_empty() {
        o.insert("__runtime_fields".into(), J::Object(wanted));
    }
    Ok(!defs.is_empty())
}

/// The runtime fields that every hit shows, and their formats.
pub type Shown = Vec<(Arc<RuntimeField>, Option<String>)>;

/// Reads what [`rewrite`] put in `__runtime_fields`.
pub fn shown_fields(v: Option<&J>) -> EsResult<Shown> {
    let all = v.and_then(|v| v.as_object()).into_iter().flatten();
    all.map(|(n, d)| {
        let format = d["format"].as_str().map(str::to_string);
        Ok((Arc::new(RuntimeField::parse(n, &d["def"])?), format))
    })
    .collect()
}

/// Statements the runtime fields of the hits that are read together may take: some seconds of them.
const MAX_STATEMENTS: u64 = 100_000_000;

/// Gives `out` the runtime fields of a hit; `spent`: the statements their scripts took so far.
pub fn show(
    fields: &Shown,
    ctx: &ShardCtx<'_>,
    st: &crate::index::SegState,
    row: u32,
    out: &mut crate::hitfields::HitFields,
    spent: &std::sync::atomic::AtomicU64,
) -> EsResult<()> {
    crate::util::in_time();
    for (rf, format) in fields {
        let before = crate::painless::statements();
        // (another runtime field that the script reads is computed for this row alone)
        let one = [row].into_iter().collect();
        let vals = crate::scorefn::among(st, &one, || rf.rows(ctx, st)?.shown(row, format.as_deref()))?;
        let took = crate::painless::statements() - before;
        if spent.fetch_add(took, std::sync::atomic::Ordering::Relaxed) + took > MAX_STATEMENTS {
            return Err(EsError::illegal(format!(
                "the scripts of the runtime fields of the hits take more than [{MAX_STATEMENTS}] statements: ask for fewer hits or fields"
            )));
        }
        if !vals.is_empty() {
            out.direct(&rf.name, J::Array(vals));
        }
    }
    Ok(())
}

/// Gives `f` every query inside these aggregations.
fn queries_of(aggs: &mut J, f: &mut dyn FnMut(&mut J) -> EsResult<()>) -> EsResult<()> {
    for def in aggs.as_object_mut().into_iter().flat_map(|a| a.values_mut()) {
        for (kind, body) in def.as_object_mut().into_iter().flatten() {
            match kind.as_str() {
                "aggs" | "aggregations" => queries_of(body, f)?,
                "filter" => f(body)?,
                "filters" | "adjacency_matrix" => match body.get_mut("filters") {
                    Some(J::Object(m)) => m.values_mut().try_for_each(&mut *f)?,
                    Some(J::Array(l)) => l.iter_mut().try_for_each(&mut *f)?,
                    _ => {}
                },
                "t_test" => {
                    for side in ["a", "b"] {
                        if let Some(q) = body.get_mut(side).and_then(|s| s.get_mut("filter")) {
                            f(q)?;
                        }
                    }
                }
                "significant_terms" | "significant_text" => {
                    if let Some(q) = body.get_mut("background_filter") {
                        f(q)?;
                    }
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// Replaces the leaf queries on runtime fields by `__runtime` queries.
fn replace(q: &mut J, defs: &Map<String, J>) -> EsResult<()> {
    match q {
        J::Object(o) => {
            if o.len() == 1 {
                let (kind, body) = o.iter().next().map(|(k, v)| (k.clone(), v.clone())).unwrap_or_default();
                if LEAVES.contains(&kind.as_str()) {
                    let field = if kind == "exists" {
                        body.get("field").and_then(|x| x.as_str()).map(String::from)
                    } else {
                        body.as_object()
                            .and_then(|b| b.keys().find(|k| !matches!(k.as_str(), "boost" | "_name")).cloned())
                    };
                    if let Some(f) = field.filter(|f| defs.contains_key(f)) {
                        // (each clause has the definition, and the parameters of its script)
                        crate::memgov::take(crate::util::json_heap(&defs[&f]), "runtime_mappings");
                        *q = json!({"__runtime": {"field": f, "def": defs[&f], "kind": kind, "query": body}});
                        return Ok(());
                    }
                }
            }
            for v in o.values_mut() {
                replace(v, defs)?;
            }
        }
        J::Array(a) => {
            for v in a {
                replace(v, defs)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Gives `found` the runtime fields used in `v` outside the `__runtime` queries: the names stand as keys, and as texts
/// where the name of a field is asked for (`place`). A text anywhere else is what somebody looks for.
///
/// `queries`: `v` holds queries, whose leaves have the name of a field as their key and a value under it.
fn named<'n>(v: &J, names: &HashSet<&'n str>, place: bool, queries: bool, found: &mut dyn FnMut(&'n str)) {
    const PLACES: &[&str] = &[
        "field",
        "fields",
        "default_field",
        "path",
        "sort",
        "source_fields",
        "docvalue_fields",
        "minimum_should_match_field",
        "use_field",
    ];
    const OF_ONE_FIELD: &[&str] = &[
        "term",
        "terms",
        "terms_set",
        "range",
        "prefix",
        "wildcard",
        "regexp",
        "fuzzy",
        "match",
        "match_phrase",
        "match_phrase_prefix",
        "match_bool_prefix",
        "span_term",
        "intervals",
    ];
    match v {
        J::Object(o) if !o.contains_key("__runtime") => {
            for (k, x) in o {
                if let Some(n) = names.get(k.split(':').next().unwrap_or(k)) {
                    found(n);
                }
                match x {
                    // (what a script is given)
                    _ if k == "params" => {}
                    J::Object(by_field) if queries && OF_ONE_FIELD.contains(&k.as_str()) => {
                        for (f, options) in by_field {
                            if let Some(n) = names.get(f.as_str()) {
                                found(n);
                            }
                            named(options, names, false, false, found);
                        }
                    }
                    _ => named(x, names, PLACES.contains(&k.as_str()), queries, found),
                }
            }
        }
        J::Array(a) => a.iter().for_each(|x| named(x, names, place, queries, found)),
        J::String(s) if place => {
            if let Some(n) = names.get(s.split('^').next().unwrap_or(s)) {
                found(n);
            }
        }
        _ => {}
    }
}

/// A runtime field that queries, or the part of a request called `part`, use without being able to.
fn unsupported_in(v: &J, part: &str, names: &HashSet<&str>) -> Option<String> {
    let mut first = None;
    named(v, names, part == "docvalue_fields", true, &mut |n| {
        first.get_or_insert_with(|| n.to_string());
    });
    first
}
