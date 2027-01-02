//! `script` in the place of a `field` in an aggregation, or over the values of one (`_value`), and `value_type`.
//!
//! The scripts are taken out of the aggregations where a request is read ([`take`]): each becomes a field of a name no
//! mapping has, and the aggregations read that. A shard adds those fields to its mapping ([`Computed::over`]); their
//! column in a segment is made when an aggregation is prepared there ([`column`]), from the rows the query found. So an
//! aggregation over a script is one over a field, and one without knows nothing of this.
use super::ext::Column;
use super::*;
use crate::mapping::Mapping;
use crate::painless::plan::Plain;
use crate::painless::{Name, Program, V};
use crate::scriptdoc::{Bound, Names, SegDoc};
use std::cell::RefCell;
use std::rc::Rc;

/// The first column number of these fields: no segment has so many columns.
const FIRST: u32 = 1 << 30;

/// Before the names of these fields.
const MARK: &str = "\u{0}script:";

pub fn is_computed(f: &FieldDef) -> bool {
    f.col >= FIRST
}

/// What the values of a script are to the aggregation.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Out {
    Text,
    Long,
    Double,
    Date,
    Bool,
    Ip,
}

impl Out {
    /// `value_type`.
    fn named(v: &J) -> Option<Out> {
        Some(match v.as_str()? {
            "string" => Out::Text,
            "byte" | "short" | "integer" | "long" => Out::Long,
            "float" | "double" | "number" | "numeric" => Out::Double,
            "date" => Out::Date,
            "boolean" => Out::Bool,
            "ip" => Out::Ip,
            _ => return None,
        })
    }

    fn ty(self) -> FType {
        match self {
            Out::Text => FType::Keyword { ignore_above: None },
            Out::Long => FType::Long,
            Out::Double => FType::Double,
            Out::Date => FType::Date {
                format: "strict_date_optional_time||epoch_millis".into(),
            },
            Out::Bool => FType::Boolean,
            Out::Ip => FType::Ip,
        }
    }
}

/// A script of an aggregation.
#[derive(Debug, PartialEq)]
struct Script {
    /// the definition, as an object
    def: J,
    /// the field whose values are `_value`
    field: Option<String>,
    out: Out,
    /// no `value_type` was given: that of the field decides
    open: bool,
    /// equal values of a document count each
    each: bool,
    /// a source of a `composite`: over a keyword field Elasticsearch does not run it
    source: bool,
    long: Long,
}

/// On how many rows a script ran into the limit of its statements, in all segments of the request.
#[derive(Debug, Default)]
struct Long(std::sync::atomic::AtomicUsize);

/// (scripts are the same whatever became of them)
impl PartialEq for Long {
    fn eq(&self, _: &Long) -> bool {
        true
    }
}

/// The scripts of the aggregations of a request.
#[derive(Debug, Default)]
pub struct Computed {
    scripts: Vec<Script>,
    /// the fields with a `value_type` and no script: (field, type)
    typed: Vec<(String, String)>,
    /// some script reads the score
    pub scores: bool,
}

/// Whether anything in the aggregations is for [`take`].
fn mentioned(v: &J) -> bool {
    match v {
        J::Object(o) => o
            .iter()
            .any(|(k, v)| matches!(k.as_str(), "script" | "value_type") || mentioned(v)),
        J::Array(a) => a.iter().any(mentioned),
        _ => false,
    }
}

/// Takes the scripts out of the aggregations of a request, each replaced by the name of a field.
pub fn take(aggs: &mut J) -> EsResult<Option<Arc<Computed>>> {
    if !mentioned(aggs) {
        return Ok(None);
    }
    let mut out = Computed::default();
    walk(aggs, &mut out)?;
    Ok((!out.scripts.is_empty() || !out.typed.is_empty()).then(|| Arc::new(out)))
}

/// Replaces stored scripts (`{"id": ...}`) in the aggregations by their sources.
pub fn stored(aggs: &mut J, get: &dyn Fn(&J) -> EsResult<J>) -> EsResult<()> {
    for def in aggs.as_object_mut().into_iter().flat_map(|o| o.values_mut()) {
        for (kind, body) in def.as_object_mut().into_iter().flatten() {
            if matches!(kind.as_str(), "aggs" | "aggregations") {
                stored(body, get)?;
                continue;
            }
            // (not into queries: a `filter` has scripts of its own)
            if !matches!(
                kind.as_str(),
                "filter" | "filters" | "adjacency_matrix" | "top_hits" | "meta"
            ) {
                stored_in(body, get)?;
            }
        }
    }
    Ok(())
}

fn stored_in(v: &mut J, get: &dyn Fn(&J) -> EsResult<J>) -> EsResult<()> {
    match v {
        J::Object(o) => o.iter_mut().try_for_each(|(k, v)| {
            let script = matches!(
                k.as_str(),
                "script" | "init_script" | "map_script" | "combine_script" | "reduce_script"
            );
            match script && ["id", "stored"].iter().any(|k| v.get(k).is_some_and(J::is_string)) {
                true => {
                    *v = get(v)?;
                    Ok(())
                }
                false if k == "params" || k == "filter" => Ok(()),
                false => stored_in(v, get),
            }
        }),
        J::Array(a) => a.iter_mut().try_for_each(|v| stored_in(v, get)),
        _ => Ok(()),
    }
}

fn walk(aggs: &mut J, out: &mut Computed) -> EsResult<()> {
    for (name, def) in aggs.as_object_mut().into_iter().flatten() {
        for (kind, body) in def.as_object_mut().into_iter().flatten() {
            if matches!(kind.as_str(), "aggs" | "aggregations") {
                walk(body, out)?;
                continue;
            }
            let said = |k: &str| body.get(k).is_some();
            if kind == "meta" || !(mentioned(body) || said("map_script")) {
                continue;
            }
            // (what an aggregation takes is looked at before anything is taken out of it)
            params::read(kind, name, body)?;
            one(kind, body, out)?;
        }
    }
    Ok(())
}

/// A script and a field cannot be together here.
fn both(outer: &str, key: &str, v: &J) -> EsResult<()> {
    if v.get("field").is_some() && v.get("script").is_some() {
        let why = EsError::illegal("[field] and [script] cannot both be configured.  Please specify one or the other.");
        return Err(params::failed(outer, key, why));
    }
    Ok(())
}

/// The aggregation `body` of type `kind`.
fn one(kind: &str, body: &mut J, out: &mut Computed) -> EsResult<()> {
    let usual = match kind {
        "terms" | "rare_terms" | "cardinality" | "value_count" | "missing" | "string_stats" | "diversified_sampler" => {
            Out::Text
        }
        "min"
        | "max"
        | "sum"
        | "avg"
        | "stats"
        | "extended_stats"
        | "percentiles"
        | "percentile_ranks"
        | "boxplot"
        | "median_absolute_deviation"
        | "histogram"
        | "range"
        | "rate"
        | "variable_width_histogram" => Out::Double,
        "date_histogram" | "date_range" | "auto_date_histogram" => Out::Date,
        "weighted_avg" | "t_test" => {
            let all = body.get("value_type").cloned();
            let parts = if kind == "t_test" {
                ["a", "b"]
            } else {
                ["value", "weight"]
            };
            for key in parts {
                let Some(part) = body.get_mut(key).filter(|p| p.is_object()) else {
                    continue;
                };
                // (found where the object ends)
                both(kind, key, part).map_err(|e| e.at_end(&[kind, key]))?;
                source(kind, part, Out::Double, all.as_ref(), false, false, out)?;
            }
            return Ok(());
        }
        "multi_terms" => {
            let list: Vec<&mut J> = match body.get_mut("terms") {
                Some(J::Array(a)) => a.iter_mut().collect(),
                Some(one) => vec![one],
                None => vec![],
            };
            for part in list {
                both(kind, "terms", part)?;
                source(kind, part, Out::Text, None, false, false, out)?;
            }
            return Ok(());
        }
        "composite" => {
            let list: Vec<&mut J> = match body.get_mut("sources") {
                Some(J::Array(a)) => a.iter_mut().collect(),
                Some(one) => vec![one],
                None => vec![],
            };
            for def in list
                .into_iter()
                .filter_map(J::as_object_mut)
                .flat_map(|o| o.values_mut())
            {
                for (ty, part) in def.as_object_mut().into_iter().flatten() {
                    let usual = match ty.as_str() {
                        "histogram" => Out::Double,
                        "date_histogram" => Out::Date,
                        _ => Out::Text,
                    };
                    source(ty, part, usual, None, false, true, out)?;
                }
            }
            return Ok(());
        }
        "geo_centroid" if body.get("script").is_some() => {
            let why = EsError::illegal("value source of type [geopoint] is not supported by scripts");
            return Err(EsError::shard_failure(why, ""));
        }
        "geo_bounds" if body.get("script").is_some() => {
            return Err(EsError::x_content(format!("[{{pos}}] [{kind}] unknown field [script]")).at_key("script"))
        }
        "significant_terms" if body.get("script").is_some() => {
            let why = EsError::new(500, "null_pointer_exception", "Cannot invoke \"org.elasticsearch.search.aggregations.support.FieldContext.fieldType()\" because the return value of \"org.elasticsearch.search.aggregations.support.ValuesSourceConfig.fieldContext()\" is null");
            return Err(EsError::shard_failure(why, ""));
        }
        "top_metrics" => {
            let list = match &body["metrics"] {
                J::Array(a) => a.as_slice(),
                one => std::slice::from_ref(one),
            };
            for part in list {
                both(kind, "metrics", part)?;
                if part.get("script").is_some() {
                    let why = EsError::new(
                        500,
                        "null_pointer_exception",
                        "Cannot invoke \"String.length()\" because \"str\" is null",
                    );
                    return Err(EsError::shard_failure(why, ""));
                }
            }
            return Ok(());
        }
        _ => return Ok(()),
    };
    let each = matches!(kind, "value_count" | "string_stats");
    source(kind, body, usual, None, each, false, out)
}

/// One source of values: `usual` is the type of a script without a `value_type`.
fn source(
    parser: &str,
    v: &mut J,
    usual: Out,
    ty: Option<&J>,
    each: bool,
    comp: bool,
    out: &mut Computed,
) -> EsResult<()> {
    let Some(o) = v.as_object_mut() else { return Ok(()) };
    let named = o.get("value_type").or(ty).filter(|t| !t.is_null()).cloned();
    let field = o.get("field").and_then(|f| f.as_str()).map(str::to_string);
    let Some(def) = o.get("script") else {
        if let (Some(f), Some(J::String(t))) = (field, named) {
            out.typed.push((f, t));
        }
        return Ok(());
    };
    params::script(parser, def)?;
    let def = match def {
        J::String(s) => json!({ "source": s }),
        def => def.clone(),
    };
    let script = Script {
        out: named.as_ref().and_then(Out::named).unwrap_or(usual),
        open: named.is_none(),
        def,
        field,
        each,
        source: comp,
        long: Long::default(),
    };
    out.scores |= script.source_text().contains("_score");
    // (the same script twice is one field)
    crate::util::paced(1 + out.scripts.len());
    let at = out.scripts.iter().position(|s| *s == script).unwrap_or_else(|| {
        out.scripts.push(script);
        out.scripts.len() - 1
    });
    o.shift_remove("script");
    o.shift_remove("value_type");
    o.insert("field".into(), J::String(format!("{MARK}{at}")));
    Ok(())
}

impl Script {
    fn source_text(&self) -> &str {
        let text = self.def["source"].as_str().or(self.def["inline"].as_str());
        text.unwrap_or_default()
    }

    fn lang(&self) -> &str {
        self.def["lang"].as_str().unwrap_or("painless")
    }

    fn plain(&self) -> bool {
        self.lang() == "expression"
    }

    /// An error of the script as its language prints it: an expression has no places.
    fn explain(&self, mut e: EsError) -> EsError {
        if self.plain() && e.typ == "script_exception" {
            e.extra.retain(|(k, _)| k != "position");
            for (k, v) in &mut e.extra {
                match k.as_str() {
                    "lang" => *v = J::String(self.lang().into()),
                    "script_stack" => *v = json!([]),
                    _ => {}
                }
            }
        }
        e
    }

    fn program(&self) -> EsResult<(Rc<Program>, J)> {
        match self.lang() {
            "painless" => crate::painless::parsed_for(&self.def, &crate::painless::context::AGGS),
            "expression" => {
                let mut def = self.def.clone();
                def["lang"] = "painless".into();
                // (it has `doc['f'].value`s, that are numbers here: what is checked of Painless is not for it)
                crate::painless::parsed_kept(&def, &crate::painless::context::AGGS)
            }
            other => Err(EsError::illegal(format!("script_lang not supported [{other}]"))),
        }
    }

    /// The field of the script in an index: `None` where it is over a field that is not mapped.
    fn field(&self, i: usize, mapping: &Mapping) -> EsResult<Option<FieldDef>> {
        let ty = match &self.field {
            None => self.out.ty(),
            Some(name) => {
                let Some(of) = mapping.get(name) else { return Ok(None) };
                let ty = match (&of.ty, self.out) {
                    // (Elasticsearch leaves the script of such a source out)
                    (FType::Keyword { .. }, _) if self.source => None,
                    (t, _) if t.is_text() && !crate::fielddata::enabled(of) => None,
                    (FType::Range(_) | FType::GeoPoint | FType::GeoShape | FType::DenseVector(_), _) => None,
                    (FType::Date { .. } | FType::Boolean, _) if self.open => Some(of.ty.clone()),
                    (t, out) if t.is_numeric() => Some(match out {
                        Out::Text if !self.open => FType::Keyword { ignore_above: None },
                        _ => FType::Double,
                    }),
                    (FType::Date { .. } | FType::Boolean, Out::Long | Out::Double) => Some(FType::Double),
                    (_, _) if self.open => Some(FType::Keyword { ignore_above: None }),
                    (_, out) => Some(out.ty()),
                };
                match ty {
                    Some(t) => t,
                    None => return Ok(Some(of.clone())),
                }
            }
        };
        Ok(Some(FieldDef::computed(format!("{MARK}{i}"), ty, FIRST + i as u32)))
    }
}

/// `value_type` over a field of another type.
fn check_typed(of: &FieldDef, ty: &str) -> EsResult<()> {
    let family = |shown: &str| {
        Err(EsError::illegal(format!(
            "Field type [{}] is incompatible with specified value_type [{shown}]",
            of.type_name()
        )))
    };
    let number = of.ty.is_numeric() || matches!(of.ty, FType::Date { .. } | FType::Boolean);
    match ty {
        "byte" | "short" | "integer" | "long" if !number => {
            family("[byte|short|integer|long]".trim_matches(['[', ']']))
        }
        "float" | "double" if !number => family("float|double"),
        "number" | "numeric" if !number => family("number"),
        "date" if !matches!(of.ty, FType::Date { .. }) => family("date"),
        "boolean" if !matches!(of.ty, FType::Boolean) => family("boolean"),
        "ip" if !matches!(of.ty, FType::Ip) => family("ip"),
        "string" if number || matches!(of.ty, FType::Ip) => family("string"),
        _ => Ok(()),
    }
}

impl Computed {
    /// The mapping of an index with the fields of the scripts.
    pub fn over(self: &Arc<Self>, mapping: &Arc<Mapping>) -> EsResult<Arc<Mapping>> {
        for (field, ty) in &self.typed {
            if let Some(f) = mapping.get(field) {
                check_typed(f, ty)?;
            }
        }
        if self.scripts.is_empty() {
            return Ok(mapping.clone());
        }
        let mut out = Mapping::clone(mapping);
        for (i, s) in self.scripts.iter().enumerate() {
            // (a long one is read anew for each shard)
            crate::util::in_time();
            s.program().map_err(|e| s.explain(e))?;
            if let Some(f) = s.field(i, mapping)? {
                out.fields.insert(format!("{MARK}{i}"), f);
            }
        }
        out.computed = Some(self.clone());
        Ok(Arc::new(out))
    }
}

thread_local! {
    /// The scores of the rows of the segment that is collected.
    static SCORES: RefCell<Option<Rc<[f32]>>> = const { RefCell::new(None) };
}

/// The scores that were there before.
pub(super) struct Back(Option<Option<Rc<[f32]>>>);

impl Drop for Back {
    fn drop(&mut self) {
        if let Some(before) = self.0.take() {
            SCORES.set(before);
        }
    }
}

/// Runs `f`, in which `_score` of a script is one of `scores`.
pub(super) fn with_scores<R>(ctx: &ShardCtx<'_>, scores: Option<&[f32]>, f: impl FnOnce() -> R) -> R {
    if !ctx.mapping.computed.as_ref().is_some_and(|c| c.scores) {
        return f();
    }
    let _back = Back(Some(SCORES.replace(scores.map(Rc::from))));
    f()
}

/// As [`with_scores`], as long as what it gives is kept.
pub(super) fn scores_are(ctx: &ShardCtx<'_>, scores: &[f32]) -> Back {
    match ctx.mapping.computed.as_ref().is_some_and(|c| c.scores) {
        true => Back(Some(SCORES.replace(Some(Rc::from(scores))))),
        false => Back(None),
    }
}

/// The rows of a segment whose script failed, for the aggregations they reach.
#[derive(Default)]
pub(super) struct Failed {
    rows: RoaringBitmap,
    fields: Vec<FieldDef>,
    /// the rows that are known to reach the aggregation
    reached: Option<RoaringBitmap>,
}

impl Failed {
    /// Nothing yet, for the node whose columns are made next: the rows said to reach it ([`reached`]) are not those of the
    /// nodes below it.
    pub fn of_node() -> Failed {
        Failed {
            reached: REACHED.take(),
            ..Failed::default()
        }
    }

    pub fn reached(&self) -> Option<&RoaringBitmap> {
        self.reached.as_ref()
    }

    pub fn any(&self) -> bool {
        !self.rows.is_empty()
    }

    pub fn add(&mut self, rows: RoaringBitmap, f: &FieldDef) {
        self.rows |= rows;
        self.fields.push(f.clone());
    }

    pub fn has(&self, row: u32) -> bool {
        self.rows.contains(row)
    }

    pub fn rows(&self) -> &RoaringBitmap {
        &self.rows
    }

    /// Keeps of the rows that are not in `before` those of `docs`.
    pub fn only_new(&mut self, before: &RoaringBitmap, docs: &RoaringBitmap) {
        self.rows &= docs;
        self.rows |= before;
    }

    pub fn first(&self, ctx: &ShardCtx<'_>, st: &SegState) -> EsError {
        self.error(ctx, st, self.rows.min().unwrap_or(0))
    }

    /// The failure of a row, once more.
    pub fn error(&self, ctx: &ShardCtx<'_>, st: &SegState, row: u32) -> EsError {
        // (a row that was not asked any more, see `LONG`)
        let lost = || EsError::illegal("a script ran into the limit of its statements on too many documents");
        for f in &self.fields {
            let Some((_, s)) = script_of(ctx, f) else { continue };
            let text = matches!(f.ty, FType::Keyword { .. } | FType::Ip);
            let out = crate::api::guarded_reading(|| {
                let mut list = Vec::new();
                Run::new(s, f, ctx, st)?.row(row, |v| spread(v, text, &mut list))?;
                let mut to = Values::new(f, s, 1);
                to.add(
                    0,
                    0,
                    &list,
                    s.each,
                    matches!(f.ty, FType::Ip),
                    &mut rdb_codec::Bitmap::new(1, false),
                )
            });
            if let Err(e) = out {
                return s.explain(e);
            }
        }
        lost()
    }
}

fn script_of<'c>(ctx: &'c ShardCtx<'_>, f: &FieldDef) -> Option<(usize, &'c Script)> {
    let i = f.col.checked_sub(FIRST)? as usize;
    Some((i, ctx.mapping.computed.as_ref()?.scripts.get(i)?))
}

/// A script bound to a segment.
struct Run<'s> {
    s: &'s Script,
    bound: Bound,
    /// the variable `_value`, and the field it has the values of
    value: Option<Name>,
    of: Option<SegDoc>,
    scores: Option<Rc<[f32]>>,
    /// `_value` is given and taken as a number
    number: bool,
    ip: bool,
}

impl<'s> Run<'s> {
    fn new(s: &'s Script, f: &FieldDef, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Run<'s>> {
        let (prog, params) = s.program()?;
        let names = Names::of(prog.doc_reads(), &[&params]);
        let mut bound = Bound::new(prog, V::params(&params), &names, ctx, st, s.plain())?;
        let of = match &s.field {
            Some(name) => {
                let one = Names {
                    fields: vec![name.clone()],
                    ..Names::default()
                };
                Some(SegDoc::bind(&one, ctx, st, bound.cursor(), false)?)
            }
            None => None,
        };
        let value = bound.name("_value");
        bound.set(value, V::Null);
        let scores = SCORES.with_borrow(Clone::clone);
        if bound.wants_score() && scores.is_none() && ctx.agg_kept.filters.lock().is_ok_and(|f| f.is_some()) {
            return Err(EsError::unsupported(
                "[_score] in the script of an aggregation that collects its documents after the others",
            ));
        }
        if bound.wants_score() && st.seg.child.is_some() {
            return Err(EsError::unsupported(
                "[_score] in the script of an aggregation of nested objects",
            ));
        }
        Ok(Run {
            ip: matches!(f.ty, FType::Ip),
            number: s.field.is_some() && !matches!(f.ty, FType::Keyword { .. } | FType::Ip),
            s,
            bound,
            value,
            of,
            scores,
        })
    }

    /// Gives `out` the values of a row.
    fn row(&mut self, row: u32, mut out: impl FnMut(V) -> EsResult<()>) -> EsResult<()> {
        use crate::painless::Row;
        let score = self.scores.as_ref().and_then(|s| s.get(row as usize).copied());
        self.bound.go(row, score.unwrap_or(0.0))?;
        let Some(of) = &self.of else {
            return out(self.bound.step()?);
        };
        let Some(field) = of.field(self.s.field.as_deref().unwrap_or_default())? else {
            return Ok(());
        };
        for i in 0..of.len(field) {
            let v = match (of.value(field, i), self.number) {
                (V::Int(n), true) => V::Num(n as f64),
                (V::Bool(b), true) => V::Num(b as u8 as f64),
                (V::Time(t), true) => V::Num(t.millis().unwrap_or(0) as f64),
                (V::Time(t), false) => V::Str(t.millis().unwrap_or(0).to_string().into()),
                (v @ V::Str(_), _) | (v, true) => v,
                (v, false) => V::Str(v.said()?.into()),
            };
            self.bound.set(self.value, v);
            let v = self.bound.step()?;
            if self.number {
                return_number(&v)?;
            }
            out(v)?;
        }
        Ok(())
    }
}

/// What a script over the values of a number field gives is a number.
fn return_number(v: &V) -> EsResult<()> {
    let java = match v {
        V::Int(_) | V::Num(_) | V::Big(_) | V::I32(_) | V::I16(_) | V::I8(_) | V::F32(_) => return Ok(()),
        V::Null => {
            return Err(EsError::new(500, "null_pointer_exception", "Cannot invoke \"java.lang.Number.doubleValue()\" because the return value of \"org.elasticsearch.script.AggregationScript.execute()\" is null"))
        }
        v => v.java_name(),
    };
    Err(EsError::new(500, "class_cast_exception", format!("class {java} cannot be cast to class java.lang.Number ({java} and java.lang.Number are in module java.base of loader 'bootstrap')")))
}

/// The places of texts in a dictionary. (They are chosen by who sends the script or the documents: where they lie in the
/// table is not to be foreseen.)
type Known = std::collections::HashMap<Arc<str>, u32, foldhash::fast::RandomState>;

/// The columns of the values as they come.
enum Values {
    I(Vec<i64>, Vec<(u32, i64)>),
    F(Vec<f64>, Vec<(u32, f64)>),
    K {
        codes: Vec<u32>,
        more: Vec<(u32, u32)>,
        dict: Vec<Arc<str>>,
        known: Known,
    },
}

/// The number a value stands for where numbers are wanted.
fn number(v: &V) -> EsResult<Option<f64>> {
    Ok(Some(match v {
        V::Num(_) | V::Int(_) | V::Big(_) | V::I32(_) | V::I16(_) | V::I8(_) | V::F32(_) => {
            crate::painless::as_f64(v).unwrap_or(f64::NAN)
        }
        V::Bool(b) => *b as u8 as f64,
        V::Time(t) => match t.millis() {
            Some(ms) => ms as f64,
            None => return Err(no_number(v)),
        },
        _ => return Err(no_number(v)),
    }))
}

fn no_number(v: &V) -> EsError {
    EsError::illegal(format!(
        "Unsupported script value [{}], expected a number, date, or boolean",
        v.said().unwrap_or_default()
    ))
}

/// The same as a `long`, as Java casts it.
fn whole(v: &V) -> EsResult<Option<i64>> {
    Ok(match v {
        V::Int(i) => Some(*i),
        V::I32(i) => Some(*i as i64),
        V::Time(t) if t.millis().is_some() => t.millis(),
        v => number(v)?.map(|x| x as i64),
    })
}

/// As much memory the columns of the scripts of an aggregation may take together, if its rows can be had piece by piece.
/// (tests: little, so that they take the path)
const COLUMNS: usize = if cfg!(test) { 256 } else { 64 << 20 };

/// How many rows of a segment of `rows` a root aggregation is to be given at a time; `None`: all of them. The columns of
/// a hundred scripts for all rows would be a hundred times what a column of the index is.
pub(super) fn window(d: &AggDef, rows: u32) -> Option<u32> {
    let columns = columns(d).filter(|n| *n > 0)?;
    let n = (COLUMNS / 8 / columns).max(1);
    // (a few words of the sets of rows at least)
    let n = n.next_multiple_of(64);
    (n < rows as usize).then_some(n as u32)
}

/// The columns made for the scripts of an aggregation; `None`: it needs more than the rows it is given, or keeps
/// something of a segment.
fn columns(d: &AggDef) -> Option<usize> {
    let of = |f: &str| f.starts_with(MARK) as usize;
    let own = match &d.kind {
        Kind::Terms { min_doc_count: 0, .. } => return None,
        // (its values may be written once more, with those that are missing)
        Kind::Histogram { field, .. } | Kind::Range { field, .. } => 2 * of(field),
        Kind::Terms { field, .. }
        | Kind::Metric { field, .. }
        | Kind::Cardinality { field, .. }
        | Kind::ExtStats { field, .. }
        | Kind::Percentiles { field, .. }
        | Kind::Missing { field, .. }
        | Kind::IpRange { field, .. }
        | Kind::IpPrefix { field, .. } => of(field),
        Kind::Composite { sources, .. } | Kind::MultiTerms { sources, .. } => {
            sources.iter().map(|s| of(&s.field)).sum()
        }
        Kind::Nums { fields, .. } => fields.iter().map(|f| of(f)).sum(),
        Kind::Filter(_)
        | Kind::Filters { .. }
        | Kind::TopHits { .. }
        | Kind::BucketScript { .. }
        | Kind::BucketSort { .. }
        | Kind::Pipe(_) => 0,
        _ => return None,
    };
    d.subs.iter().try_fold(own, |n, s| Some(n + columns(s)?))
}

/// A script that runs into the limit of its statements on so many rows is not asked for the others.
const LONG: usize = 16;

/// The column of the field `f` of a script in a segment, and the rows whose script failed. It has the values of the rows
/// the search found there, or `all`. `reached`: these rows reach the aggregation, so the first failure among them is the
/// answer, and the rows after it are not looked at.
pub(super) fn column(
    ctx: &ShardCtx<'_>,
    st: &SegState,
    f: &FieldDef,
    all: bool,
    reached: Option<&RoaringBitmap>,
) -> EsResult<(Column, Option<RoaringBitmap>)> {
    let Some((_, s)) = script_of(ctx, f) else {
        return Err(EsError::new(500, "exception", "a field of a script without its script"));
    };
    let rows = st.seg.rows as usize;
    let live = super::live_rows(st);
    let docs = match all {
        true => live,
        false => crate::scorefn::only_among(st, live),
    };
    let first_ends = reached.is_some_and(|r| docs.is_subset(r));
    let relaxed = std::sync::atomic::Ordering::Relaxed;
    let text = matches!(f.ty, FType::Keyword { .. } | FType::Ip);
    let ip = matches!(f.ty, FType::Ip);
    // (few rows have a column of their own)
    let (from, rows) = match (docs.min(), docs.max()) {
        (Some(a), Some(b)) if ((b - a) as usize) < rows / 2 => (Some(a), (b - a) as usize + 1),
        _ => (None, rows),
    };
    let first = from.unwrap_or(0);
    crate::memgov::check_room(rows * if text { 4 } else { 8 }, "<agg>")?;
    let mut to = Values::new(f, s, rows);
    let mut has = rdb_codec::Bitmap::new(rows, false);
    let mut failed = RoaringBitmap::new();
    let mut run = Run::new(s, f, ctx, st).map_err(|e| s.explain(e))?;
    crate::api::guarded_reading(|| {
        let mut list: Vec<V> = Vec::new();
        for (n, row) in docs.iter().enumerate() {
            if n % 1024 == 0 {
                crate::memgov::check_search("<agg>")?;
            }
            crate::util::paced(16);
            // (the others count as failed: it is said when one of them reaches the aggregation)
            if s.long.0.load(relaxed) >= LONG {
                failed |= docs.iter().skip(n).collect::<RoaringBitmap>();
                break;
            }
            if to.plain(&mut run, row, first, &mut has)? {
                continue;
            }
            list.clear();
            let done = run.row(row, |v| spread(v, text, &mut list));
            match done.and_then(|()| to.add(row, first, &list, s.each, ip, &mut has)) {
                Ok(()) => {}
                // (it is an error only where the row reaches the aggregation; want of memory is one now)
                Err(e) if e.status == 429 => return Err(e),
                Err(e) => {
                    has.clear((row - first) as usize);
                    failed.insert(row);
                    if first_ends {
                        break;
                    }
                    if crate::painless::is_endless(&e) {
                        s.long.0.fetch_add(1, relaxed);
                    }
                }
            }
        }
        Ok(())
    })?;
    let valid = (has.count_ones() < rows).then_some(has);
    let (mut dv, multi) = to.finish(valid, first);
    if let Some(from) = from {
        dv = Dv::Part { from, dv: Box::new(dv) };
    }
    Ok(((Arc::new(dv), multi), (!failed.is_empty()).then_some(failed)))
}

thread_local! {
    static REACHED: RefCell<Option<RoaringBitmap>> = const { RefCell::new(None) };
}

/// While it is held the next node prepared on this thread gets all of some rows.
pub(super) struct Reached(());

pub(super) fn reached(docs: &RoaringBitmap) -> Reached {
    REACHED.replace(Some(docs.clone()));
    Reached(())
}

impl Drop for Reached {
    fn drop(&mut self) {
        REACHED.take();
    }
}

type Made = (Column, Option<RoaringBitmap>);

thread_local! {
    /// Columns made by a collector that then left the segment to another one, which takes them from here.
    static LEFT: RefCell<Vec<((usize, u64, u32), Made)>> = const { RefCell::new(Vec::new()) };
}

/// (the mapping, which is of the request alone where it has fields of scripts: a thread that waits for its parts may be
/// given some of another request)
fn place(ctx: &ShardCtx<'_>, st: &SegState, f: &FieldDef) -> (usize, u64, u32) {
    (std::ptr::from_ref(ctx.mapping) as usize, st.seg.id, f.col)
}

/// Leaves the columns of the fields `made` for [`left`].
pub(super) fn leave(ctx: &ShardCtx<'_>, st: &SegState, made: Vec<(&FieldDef, Made)>) {
    LEFT.with_borrow_mut(|l| l.extend(made.into_iter().map(|(f, c)| (place(ctx, st, f), c))));
}

/// What was left of the field `f`, once.
pub(super) fn left(ctx: &ShardCtx<'_>, st: &SegState, f: &FieldDef) -> Option<Made> {
    LEFT.with_borrow_mut(|l| {
        let at = l.iter().position(|(of, _)| *of == place(ctx, st, f))?;
        Some(l.swap_remove(at).1)
    })
}

/// While it is held columns may be left; then they are gone.
pub(super) struct Leaving(());

pub(super) fn leaving() -> Leaving {
    Leaving(())
}

impl Drop for Leaving {
    fn drop(&mut self) {
        LEFT.with_borrow_mut(Vec::clear);
    }
}

/// The values in what a script returned: those of a list or a set, or itself.
fn spread(v: V, text: bool, out: &mut Vec<V>) -> EsResult<()> {
    match &v {
        V::Null => return Ok(()),
        V::List(l) | V::Arr(l, _) => out.extend(l.borrow().iter().cloned()),
        V::Set(s) => out.extend(s.borrow().keys().map(V::from_key)),
        V::Vals(d) => out.extend(d.list()?),
        _ => {
            out.push(v);
            return Ok(());
        }
    }
    if text {
        // (a `null` among the values is an empty text)
        out.iter_mut()
            .filter(|v| matches!(v, V::Null))
            .for_each(|v| *v = V::Str(Rc::from("")));
    }
    Ok(())
}

/// The code of a text, which may be a new one.
fn coded(text: &str, dict: &mut Vec<Arc<str>>, known: &mut Known) -> EsResult<u32> {
    if let Some(c) = known.get(text) {
        return Ok(*c);
    }
    crate::memgov::try_made(text.len() + 80, "<agg>")?;
    let s: Arc<str> = Arc::from(text);
    let c = dict.len() as u32;
    dict.push(s.clone());
    known.insert(s, c);
    Ok(c)
}

impl Values {
    fn new(f: &FieldDef, s: &Script, rows: usize) -> Values {
        match &f.ty {
            FType::Keyword { .. } | FType::Ip => Values::K {
                codes: vec![0; rows],
                more: Vec::new(),
                dict: Vec::new(),
                known: Default::default(),
            },
            // (what is made of the values of a field are doubles)
            FType::Long | FType::Boolean | FType::Date { .. } if s.field.is_none() => {
                Values::I(vec![0; rows], Vec::new())
            }
            _ => Values::F(vec![0.0; rows], Vec::new()),
        }
    }

    /// The value of a row where a script gives it in the shortest way; else it is not done.
    #[inline]
    fn plain(&mut self, run: &mut Run, row: u32, from: u32, has: &mut rdb_codec::Bitmap) -> EsResult<bool> {
        if run.of.is_some() {
            return Ok(false);
        }
        let score = run.scores.as_ref().and_then(|s| s.get(row as usize).copied());
        if run.bound.go(row, score.unwrap_or(0.0)).is_err() {
            return Ok(false);
        }
        let r = (row - from) as usize;
        match (self, run.bound.plain()) {
            (_, Some(Plain::Null)) => return Ok(true),
            (Values::I(l, _), Some(Plain::Long(n) | Plain::Date(n))) => l[r] = n,
            (Values::I(l, _), Some(Plain::Int(n))) => l[r] = n as i64,
            (Values::F(l, _), Some(Plain::Num(x))) => l[r] = x,
            (Values::F(l, _), Some(Plain::Long(n))) => l[r] = n as f64,
            (Values::F(l, _), Some(Plain::Int(n))) => l[r] = n as f64,
            (Values::K { codes, dict, known, .. }, Some(Plain::Text(s))) if !run.ip => {
                codes[r] = coded(s, dict, known)?;
            }
            _ => return Ok(false),
        }
        has.set(r);
        Ok(true)
    }

    /// The values of a row, from the smallest. The column begins at the row `from`.
    fn add(
        &mut self,
        row: u32,
        from: u32,
        list: &[V],
        each: bool,
        ip: bool,
        has: &mut rdb_codec::Bitmap,
    ) -> EsResult<()> {
        if list.is_empty() {
            return Ok(());
        }
        let r = (row - from) as usize;
        /// The first goes into the column, the others beside it.
        fn put<T: Copy>((row, r): (u32, usize), vals: &[T], first: &mut [T], more: &mut Vec<(u32, T)>) {
            first[r] = vals[0];
            crate::memgov::made(vals.len() * 16, "<agg>");
            more.extend(vals[1..].iter().map(|v| (row, *v)));
        }
        match self {
            Values::I(first, more) => match list {
                [v] => first[r] = whole(v)?.unwrap_or(0),
                l => {
                    let mut l: Vec<i64> = l.iter().map(|v| Ok(whole(v)?.unwrap_or(0))).collect::<EsResult<_>>()?;
                    l.sort_unstable();
                    put((row, r), &l, first, more);
                }
            },
            Values::F(first, more) => match list {
                [v] => first[r] = number(v)?.unwrap_or(0.0),
                l => {
                    let mut l: Vec<f64> = l
                        .iter()
                        .map(|v| Ok(number(v)?.unwrap_or(0.0)))
                        .collect::<EsResult<_>>()?;
                    l.sort_unstable_by(f64::total_cmp);
                    put((row, r), &l, first, more);
                }
            },
            Values::K {
                codes,
                more,
                dict,
                known,
            } => {
                let mut l: Vec<u32> = Vec::with_capacity(list.len());
                for v in list {
                    let said;
                    let text: &str = match v {
                        V::Str(s) => s,
                        v => {
                            said = v.said()?;
                            &said
                        }
                    };
                    let key;
                    let text = match ip {
                        true => {
                            key = crate::ip::query_key(&J::String(text.to_string()))?;
                            &key
                        }
                        false => text,
                    };
                    l.push(coded(text, dict, known)?);
                }
                if !each && l.len() > 1 {
                    l.sort_unstable();
                    l.dedup();
                }
                put((row, r), &l, codes, more);
            }
        }
        has.set(r);
        Ok(())
    }

    fn finish(self, valid: Option<rdb_codec::Bitmap>, from: u32) -> (Dv, Option<Arc<crate::index::MultiCol>>) {
        use crate::index::{MultiCol, MvData};
        fn beside<T: Copy>(more: Vec<(u32, T)>, data: fn(Vec<T>) -> MvData) -> Option<Arc<MultiCol>> {
            (!more.is_empty()).then(|| Arc::new(MultiCol::build(&more, data)))
        }
        match self {
            Values::I(vals, more) => (Dv::I { vals, valid }, beside(more, MvData::I)),
            Values::F(vals, more) => (Dv::F { vals, valid }, beside(more, MvData::F)),
            Values::K {
                mut codes,
                mut more,
                dict,
                known,
            } => {
                // (a dictionary is in order)
                drop(known);
                let mut order: Vec<u32> = (0..dict.len() as u32).collect();
                order.sort_unstable_by(|a, b| dict[*a as usize].cmp(&dict[*b as usize]));
                let mut to = vec![0u32; dict.len()];
                order
                    .iter()
                    .enumerate()
                    .for_each(|(new, old)| to[*old as usize] = new as u32);
                if !to.is_empty() {
                    codes.iter_mut().for_each(|c| *c = to[*c as usize]);
                    if let Some(v) = &valid {
                        (0..codes.len()).filter(|r| !v.get(*r)).for_each(|r| codes[r] = 0);
                    }
                }
                more.iter_mut().for_each(|m| m.1 = to[m.1 as usize]);
                // (the values of a row in order as well)
                let mut at = 0;
                while at < more.len() {
                    let row = more[at].0;
                    let end = at + more[at..].iter().take_while(|m| m.0 == row).count();
                    let mut all: Vec<u32> = more[at..end].iter().map(|m| m.1).collect();
                    all.push(codes[(row - from) as usize]);
                    all.sort_unstable();
                    codes[(row - from) as usize] = all[0];
                    more[at..end].iter_mut().zip(&all[1..]).for_each(|(m, c)| m.1 = *c);
                    at = end;
                }
                let dict = order.iter().map(|o| dict[*o as usize].clone()).collect();
                let dv = Dv::K {
                    codes,
                    valid,
                    dict: Arc::new(dict),
                };
                (dv, beside(more, MvData::K))
            }
        }
    }
}
