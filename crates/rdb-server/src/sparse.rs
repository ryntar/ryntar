//! `sparse_vector` fields and their queries (`sparse_vector`, `weighted_tokens`, a `term` on such a field).
//!
//! A value maps tokens to weights. Lucene keeps a weight as the frequency of the token's term (`FeatureField`): the top
//! 16 bits of the float, so scores are computed from the weight cut to them. Here the postings of a segment are built
//! from `_source` when a query first needs them and kept in the structure cache; the column of the field only marks
//! the documents that have a value, for `exists`.
use crate::error::{EsError, EsResult};
use crate::index::{Seg, SegState};
use crate::mapping::FieldDef;
use crate::query::{feature_value, Res, ShardCtx, Q};
use rdb_common::sync::Arc;
use roaring::RoaringBitmap;
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;

pub const TYPE: &str = "sparse_vector";

pub fn is_sparse(f: &FieldDef) -> bool {
    f.declared.as_deref() == Some(TYPE)
}

/// Which tokens of a query are left out (`pruning_config`): those both frequent and light.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Pruning {
    freq_ratio: f32,
    weight: f32,
    /// score the tokens that would be left out, and only them
    only_pruned: bool,
}

impl Default for Pruning {
    fn default() -> Self {
        Pruning {
            freq_ratio: 5.0,
            weight: 0.4,
            only_pruned: false,
        }
    }
}

impl Pruning {
    fn parse(v: &J, in_query: bool) -> Option<Pruning> {
        let mut p = Pruning::default();
        for (k, x) in v.as_object()? {
            match k.as_str() {
                "tokens_freq_ratio_threshold" => {
                    p.freq_ratio = number(x)? as f32;
                    if !(1.0..=100.0).contains(&p.freq_ratio) {
                        return None;
                    }
                }
                "tokens_weight_threshold" => {
                    p.weight = number(x)? as f32;
                    if !(0.0..=1.0).contains(&p.weight) {
                        return None;
                    }
                }
                "only_score_pruned_tokens" if in_query => p.only_pruned = boolean(x)?,
                _ => return None,
            }
        }
        Some(p)
    }
}

fn number(v: &J) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()))
        .filter(|x| (*x as f32).is_finite())
}

pub(crate) fn boolean(v: &J) -> Option<bool> {
    v.as_bool().or(match v.as_str() {
        Some("true") => Some(true),
        Some("false") => Some(false),
        _ => None,
    })
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Prune {
    /// as the field is mapped
    Mapped,
    Off,
    On(Pruning),
}

#[derive(Clone, Debug)]
pub struct SparseQ {
    pub field: String,
    pub tokens: Vec<(String, f32)>,
    pub prune: Prune,
    pub boost: f32,
}

impl SparseQ {
    /// A search for these words with weights, of the field that is still to be named.
    pub(crate) fn of(words: &J, boost: f32) -> Option<SparseQ> {
        Some(SparseQ {
            field: String::new(),
            tokens: token_list(words)?,
            prune: Prune::Mapped,
            boost,
        })
    }
}

fn token_list(v: &J) -> Option<Vec<(String, f32)>> {
    v.as_object()?
        .iter()
        .map(|(k, w)| Some((k.clone(), number(w)? as f32)))
        .collect()
}

fn boost_of(o: &Map<String, J>) -> EsResult<f32> {
    match o.get("boost") {
        None => Ok(1.0),
        Some(b) => {
            let bad = || EsError::parsing(format!("[{TYPE}] failed to parse field [boost]")).at_value("boost");
            crate::query::valid_boost(number(b).ok_or_else(bad)? as f32, TYPE)
        }
    }
}

fn field_error(query: &str, key: &str) -> EsError {
    EsError::parsing(format!("[{query}] failed to parse field [{key}]")).at_value(key)
}

/// `{"sparse_vector": {"field", "query_vector", "prune", "pruning_config"}}`.
pub fn parse(body: &J) -> EsResult<Q> {
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing("[sparse_vector] query malformed"))?;
    if let Some(k) = o.keys().find(|k| {
        !matches!(
            k.as_str(),
            "field" | "query_vector" | "inference_id" | "query" | "prune" | "pruning_config" | "boost" | "_name"
        )
    }) {
        return Err(EsError::parsing(format!("[{TYPE}] unknown field [{k}]")).at_value(k));
    }
    let field = o
        .get("field")
        .and_then(|x| x.as_str())
        .ok_or_else(|| EsError::parsing("Required [field]"))?;
    // exactly one of a vector and an inference endpoint (whose place its answer has taken: [`crate::semantic::rewrite`])
    let vector = match (o.get("query_vector"), o.contains_key("inference_id")) {
        (Some(v), false) => v,
        (None, _) if o.contains_key("query") => {
            return Err(EsError::unsupported("[query] of a [sparse_vector] query in this place"))
        }
        _ => {
            let why = "[sparse_vector] requires one of [query_vector] or [inference_id] for sparse_vector fields";
            let e = crate::retrievers::unbuilt(TYPE, EsError::illegal(why));
            let mut out = EsError::parsing(e.reason.clone());
            out.extra.push(("caused_by".into(), J::Object(e.cause())));
            return Err(out);
        }
    };
    let config = o
        .get("pruning_config")
        .map(|c| Pruning::parse(c, true).ok_or_else(|| field_error(TYPE, "pruning_config")))
        .transpose()?;
    let prune = match o.get("prune") {
        None => match config {
            Some(c) => Prune::On(c),
            None => Prune::Mapped,
        },
        Some(p) => match boolean(p).ok_or_else(|| field_error(TYPE, "prune"))? {
            true => Prune::On(config.unwrap_or_default()),
            false => Prune::Off,
        },
    };
    let tokens = token_list(vector).ok_or_else(|| field_error(TYPE, "query_vector"))?;
    crate::query::limits::check_clauses(tokens.len())?;
    Ok(Q::Sparse(Arc::new(SparseQ {
        field: field.to_string(),
        tokens,
        prune,
        boost: boost_of(o)?,
    })))
}

/// `{"weighted_tokens": {FIELD: {"tokens": {TOKEN: WEIGHT}, "pruning_config": {..}}}}`.
pub fn parse_weighted(body: &J) -> EsResult<Q> {
    const NAME: &str = "weighted_tokens";
    let (field, o) = crate::query::single_field(NAME, body)?;
    let o = o
        .as_object()
        .ok_or_else(|| EsError::parsing("[weighted_tokens] query malformed"))?;
    if let Some(k) = o
        .keys()
        .find(|k| !matches!(k.as_str(), "tokens" | "pruning_config" | "boost" | "_name"))
    {
        return Err(EsError::parsing(format!("[{NAME}] unknown field [{k}]")).at_value(k));
    }
    let tokens = match o.get("tokens") {
        // (a list of one-token objects as well)
        Some(J::Array(a)) => a.iter().map(token_list).collect::<Option<Vec<_>>>().map(|l| l.concat()),
        Some(v) => token_list(v),
        None => None,
    };
    let prune = match o.get("pruning_config") {
        None => Prune::Off,
        Some(c) => Prune::On(Pruning::parse(c, true).ok_or_else(|| field_error(NAME, "pruning_config"))?),
    };
    let tokens = tokens.ok_or_else(|| field_error(NAME, "tokens"))?;
    crate::query::limits::check_clauses(tokens.len())?;
    Ok(Q::Sparse(Arc::new(SparseQ {
        field: field.clone(),
        tokens,
        prune,
        boost: boost_of(o)?,
    })))
}

/// The parameters of a `sparse_vector` field, checked and as the mapping prints them.
pub fn mapping_options(path: &str, o: &Map<String, J>, extra: &mut crate::btree::BTreeMap<String, J>) -> EsResult<()> {
    let fail = |why: String| EsError::mapper_parsing(format!("Failed to parse mapping: {why}"));
    for (k, v) in o {
        match k.as_str() {
            "type" | "meta" | "synthetic_source_keep" => {}
            "fields" => {}
            "copy_to" => return Err(EsError::unsupported(format!("[{k}] of the {TYPE} field [{path}]"))),
            // (values are read back from `_source`, stored or not; the option is not printed)
            "store" => {
                boolean(v).ok_or_else(|| {
                    fail(format!(
                        "Failed to parse value [{v}] as only [true] or [false] are allowed."
                    ))
                })?;
                extra.remove(k);
            }
            "index_options" => {
                if v.is_null() {
                    extra.remove(k);
                    continue;
                }
                let bad = |key: &str| fail(format!("[0:0] [index_options] failed to parse field [{key}]"));
                let io = v.as_object().ok_or_else(|| bad("index_options"))?;
                if let Some(u) = io.keys().find(|u| !matches!(u.as_str(), "prune" | "pruning_config")) {
                    return Err(fail(format!("[0:0] [index_options] unknown field [{u}]")));
                }
                let prune = match io.get("prune") {
                    None => None,
                    Some(p) => Some(boolean(p).ok_or_else(|| bad("prune"))?),
                };
                let mut printed = Map::new();
                if let Some(p) = prune {
                    printed.insert("prune".into(), p.into());
                }
                if let Some(c) = io.get("pruning_config") {
                    let c = Pruning::parse(c, false)
                        .filter(|_| prune == Some(true))
                        .ok_or_else(|| bad("pruning_config"))?;
                    printed.insert(
                        "pruning_config".into(),
                        json!({
                            "tokens_freq_ratio_threshold": shortest(c.freq_ratio),
                            "tokens_weight_threshold": shortest(c.weight),
                        }),
                    );
                }
                extra.insert(k.clone(), J::Object(printed));
            }
            _ => {
                return Err(fail(format!(
                    "unknown parameter [{k}] on mapper [{path}] of type [{TYPE}]"
                )))
            }
        }
    }
    Ok(())
}

/// A float as it prints: the shortest decimal that reads back as the same `f32`.
fn shortest(x: f32) -> J {
    J::from(printed(x))
}

/// The double with the digits Java prints a float with: the shortest that give the float back and, of two at the
/// same distance, the even one.
pub(crate) fn printed(x: f32) -> f64 {
    let short = format!("{x:e}");
    let digits = short
        .split('e')
        .next()
        .unwrap_or("")
        .bytes()
        .filter(u8::is_ascii_digit)
        .count();
    // (formatting a double to a number of digits rounds a tie to even)
    let even = format!("{:.*e}", digits.saturating_sub(1), x as f64)
        .parse::<f64>()
        .unwrap_or(x as f64);
    if even as f32 == x {
        even
    } else {
        short.parse().unwrap_or(x as f64)
    }
}

/// What the field is mapped to prune by default.
fn mapped_pruning(f: &FieldDef) -> Option<Pruning> {
    let Some(o) = f.extra.get("index_options") else {
        return Some(Pruning::default());
    };
    if o.get("prune") == Some(&J::Bool(false)) {
        return None;
    }
    Some(
        o.get("pruning_config")
            .and_then(|c| Pruning::parse(c, false))
            .unwrap_or_default(),
    )
}

/// Checks a value of the field in a document. The errors are those of Elasticsearch, at the place of the value.
pub fn check_value(root: &str, v: &J) -> EsResult<()> {
    let fail = |why: String, path: &str, at: &J| {
        let mut e = EsError::document_parsing(format!("[{}] failed to parse: {why}", crate::error::DOC_POS));
        e.extra
            .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
        e.doc_at = Some(Box::new((path.to_string(), at.clone())));
        e
    };
    let token = |v: &J| match v {
        J::Null => "VALUE_NULL",
        J::Number(_) => "VALUE_NUMBER",
        J::String(_) => "VALUE_STRING",
        J::Bool(_) => "VALUE_BOOLEAN",
        J::Array(_) => "START_ARRAY",
        J::Object(_) => "START_OBJECT",
    };
    let o = match v {
        J::Object(o) => o,
        J::Array(a) => return a.iter().try_for_each(|x| check_value(root, x)),
        other => {
            let why = format!(
                "[{TYPE}] fields must be json objects, expected a START_OBJECT but got: {}",
                token(other)
            );
            return Err(fail(why, root, v));
        }
    };
    for (k, x) in o {
        let at = format!("{root}.{k}");
        match x {
            J::Null => continue,
            J::Number(_) | J::String(_) => {}
            _ => {
                let why = format!(
                    "[{TYPE}] fields take hashes that map a feature to a strictly positive float, but got unexpected token {}",
                    token(x)
                );
                return Err(fail(why, &at, x));
            }
        }
        let w = number(x).unwrap_or(f64::NAN) as f32;
        if !(w >= f32::MIN_POSITIVE && w.is_finite()) {
            let why = format!(
                "featureValue must be a positive normal float, got: {w:?} for feature {k} on field {root} which is less than the minimum positive normal float: 1.1754944E-38"
            );
            return Err(fail(why, &at, x));
        }
    }
    Ok(())
}

/// The weights of one document: each token once, with the largest weight it was given, as the index holds it.
fn weights<'v>(values: &[&'v J]) -> Vec<(&'v str, f32)> {
    let mut out: Vec<(&str, f32)> = Vec::new();
    let mut at: HashMap<&str, usize> = HashMap::new();
    for o in values.iter().filter_map(|v| v.as_object()) {
        for (k, x) in o {
            let Some(w) = number(x)
                .map(|w| w as f32)
                .filter(|w| *w >= f32::MIN_POSITIVE && w.is_finite())
            else {
                continue;
            };
            let w = feature_value(w);
            match at.get(k.as_str()) {
                Some(&i) => out[i].1 = out[i].1.max(w),
                None => {
                    at.insert(k, out.len());
                    out.push((k, w));
                }
            }
        }
    }
    out
}

/// A value and those of the lists it is made of, however deep.
fn flat<'v>(v: &'v J, out: &mut Vec<&'v J>) {
    match v {
        J::Array(a) => a.iter().for_each(|x| flat(x, out)),
        x => out.push(x),
    }
}

/// The objects at `path` of a source.
fn at_path<'v>(v: &'v J, path: &str, out: &mut Vec<&'v J>) {
    match v {
        J::Array(a) => a.iter().for_each(|x| at_path(x, path, out)),
        J::Object(o) => {
            if let Some(x) = o.get(path) {
                flat(x, out);
            }
            for i in crate::util::dots(path, o) {
                if let Some(x) = o.get(&path[..i]) {
                    at_path(x, &path[i + 1..], out);
                }
            }
        }
        _ => {}
    }
}

/// A value as it is read back from the index: the tokens in order with the weights the index holds.
pub fn read_back(v: &J) -> Option<J> {
    let values: Vec<&J> = match v {
        J::Array(_) => {
            let mut all = Vec::new();
            flat(v, &mut all);
            all
        }
        J::Object(_) => vec![v],
        _ => return None,
    };
    let mut list = weights(&values);
    list.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    Some(J::Object(
        list.into_iter().map(|(k, w)| (k.to_string(), shortest(w))).collect(),
    ))
}

/// The value of the field in a source, read back.
pub fn read_all(src: &J, path: &str) -> Option<J> {
    let mut values = Vec::new();
    at_path(src, path, &mut values);
    read_back(&J::Array(
        values.into_iter().filter(|v| v.is_object()).cloned().collect(),
    ))
    .filter(|v| v.as_object().is_some_and(|o| !o.is_empty()))
}

/// The postings of a field in one segment.
#[derive(Default)]
pub struct SparseCol {
    tokens: HashMap<Box<str>, u32>,
    /// token `i` holds `offs[i]..offs[i + 1]` of `rows` (ascending) and `bits`
    offs: Vec<u32>,
    rows: Vec<u32>,
    /// the top 16 bits of the weight
    bits: Vec<u16>,
    /// documents with a token
    docs: u32,
}

impl SparseCol {
    pub fn bytes(&self) -> usize {
        self.tokens.keys().map(|k| k.len() + 40).sum::<usize>()
            + self.offs.len() * 4
            + self.rows.len() * 4
            + self.bits.len() * 2
    }

    fn postings(&self, token: &str) -> (&[u32], &[u16]) {
        match self.tokens.get(token) {
            Some(&t) => {
                let r = self.offs[t as usize] as usize..self.offs[t as usize + 1] as usize;
                (&self.rows[r.clone()], &self.bits[r])
            }
            None => (&[], &[]),
        }
    }

    /// Reads the field from the sources of the segment.
    pub fn build(seg: &Seg, path: &str) -> EsResult<SparseCol> {
        use rayon::prelude::*;
        const STEP: u32 = 4096;
        type Part = (HashMap<Box<str>, Vec<(u32, u16)>>, u32);
        let part = |a: u32| -> EsResult<Part> {
            let (mut map, mut docs) = (HashMap::<Box<str>, Vec<(u32, u16)>>::new(), 0);
            for row in a..(a + STEP).min(seg.rows) {
                crate::util::paced(64);
                if row % 256 == 0 {
                    crate::memgov::check_search("<sparse_vector>")?;
                }
                let src: J = crate::jsonin::from_slice(&seg.source(row)?)
                    .map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                let mut values = Vec::new();
                at_path(&src, path, &mut values);
                let list = weights(&values);
                docs += u32::from(!list.is_empty());
                for (k, w) in list {
                    let post = (row, (w.to_bits() >> 15) as u16);
                    match map.get_mut(k) {
                        Some(l) => l.push(post),
                        None => {
                            map.insert(k.into(), vec![post]);
                        }
                    }
                }
            }
            Ok((map, docs))
        };
        let starts: Vec<u32> = (0..seg.rows).step_by(STEP as usize).collect();
        let mut merged: HashMap<Box<str>, Vec<(u32, u16)>> = HashMap::new();
        let mut col = SparseCol::default();
        let (mut total, mut names) = (0usize, 0usize);
        // (a few parts at a time: each is a map of its own)
        let mode = crate::exec::Mode::current();
        for wave in starts.chunks(16) {
            for p in wave.par_iter().map(|&a| mode.run(|| part(a))).collect::<Vec<_>>() {
                let (map, docs) = p?;
                col.docs += docs;
                for (k, mut l) in map {
                    total += l.len();
                    match merged.get_mut(&k) {
                        Some(all) => all.append(&mut l),
                        None => {
                            names += k.len();
                            merged.insert(k, l);
                        }
                    }
                }
            }
            // (a posting in a list that grows, and each token once more: its text, its list and its place in the maps)
            crate::memgov::check_room(total * 14 + merged.len() * 120 + 2 * names, "<sparse_vector>")?;
        }
        if total > u32::MAX as usize {
            return Err(EsError::illegal(format!(
                "field [{path}] has too many tokens in one segment: [{total}]"
            )));
        }
        col.offs.push(0);
        col.rows.reserve_exact(total);
        col.bits.reserve_exact(total);
        for (i, (k, l)) in merged.into_iter().enumerate() {
            col.tokens.insert(k, i as u32);
            for (row, bits) in l {
                col.rows.push(row);
                col.bits.push(bits);
            }
            col.offs.push(col.rows.len() as u32);
        }
        Ok(col)
    }
}

/// The error of a query a `sparse_vector` field does not have.
pub fn refused(f: &FieldDef, q: &Q) -> Option<EsError> {
    if !is_sparse(f) {
        return None;
    }
    let only = |what: &str| {
        format!(
            "Can only use {what} queries on keyword, text and wildcard fields - not on [{}] which is of type [{TYPE}]",
            f.path
        )
    };
    let why = match q {
        Q::Range { .. } => format!("Field [{}] of type [{TYPE}] does not support range queries", f.path),
        Q::Prefix { .. } => only("prefix"),
        Q::MultiTerm { name, .. } => only(name),
        Q::Fuzzy { .. } => only("fuzzy"),
        _ => return None,
    };
    // (the message of a range is wrapped, those of the others are not)
    let text = match q {
        Q::Range { .. } => format!("failed to create query: {why}"),
        _ => why.clone(),
    };
    let mut e = EsError::new(400, "query_shard_exception", text);
    e.extra
        .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
    Some(e)
}

/// A `term` on a `sparse_vector` field, or a `bool` of nothing but such terms, as the query it is.
pub fn form(ctx: &ShardCtx<'_>, q: &Q) -> Option<Q> {
    let term = |q: &Q| -> Option<(String, String, f32)> {
        let (field, token, boost) = match q {
            Q::Term { field, value, boost } => (field, crate::query::value_text(value), *boost),
            Q::Match {
                field, query, boost, ..
            } => (field, query.clone(), *boost),
            _ => return None,
        };
        ctx.mapping
            .get(field)
            .is_some_and(is_sparse)
            .then(|| (field.clone(), token, boost))
    };
    let query = |field, tokens, boost| {
        Q::Sparse(Arc::new(SparseQ {
            field,
            tokens,
            prune: Prune::Off,
            boost,
        }))
    };
    match q {
        Q::Bool {
            must,
            filter,
            should,
            must_not,
            msm: None,
            boost,
        } if should.len() > 1 && must.is_empty() && filter.is_empty() && must_not.is_empty() => {
            let (field, token, w) = term(&should[0])?;
            let mut tokens = vec![(token, w)];
            for s in &should[1..] {
                let (f, token, w) = term(s)?;
                if f != field {
                    return None;
                }
                tokens.push((token, w));
            }
            Some(query(field, tokens, *boost))
        }
        // (the tokens are the terms of the field: a constant score)
        Q::Terms { field, values, boost } if ctx.mapping.get(field).is_some_and(is_sparse) => Some(Q::ConstantScore {
            filter: Box::new(query(
                field.clone(),
                {
                    // (a token twice is the same condition)
                    let mut seen = std::collections::HashSet::new();
                    let of = values.iter().map(crate::query::value_text);
                    of.filter(|t| seen.insert(t.clone())).map(|t| (t, 1.0)).collect()
                },
                1.0,
            )),
            boost: *boost,
        }),
        q => {
            let (field, token, w) = term(q)?;
            Some(query(field, vec![(token, 1.0)], w))
        }
    }
}

/// The tokens of the query that are scored in this shard, with their weights.
fn kept(ctx: &ShardCtx<'_>, f: &FieldDef, q: &SparseQ) -> EsResult<Vec<(String, f32)>> {
    let p = match q.prune {
        Prune::Off => return Ok(q.tokens.clone()),
        Prune::On(p) => p,
        Prune::Mapped => match mapped_pruning(f) {
            Some(p) => p,
            None => return Ok(q.tokens.clone()),
        },
    };
    // (as `WeightedTokensUtils` computes them: floats, and the most tokens any one segment has)
    let (mut docs, mut sum_df, mut unique) = (0u64, 0u64, 0usize);
    let mut df = vec![0u64; q.tokens.len()];
    for s in ctx.snap.segs.iter() {
        let col = s.seg.sparse_col(f)?;
        docs += col.docs as u64;
        sum_df += col.rows.len() as u64;
        unique = unique.max(col.tokens.len());
        for (n, (t, _)) in df.iter_mut().zip(&q.tokens) {
            *n += col.postings(t).0.len() as u64;
        }
    }
    if docs == 0 || unique == 0 {
        return Ok(vec![]);
    }
    let average = sum_df as f32 / docs as f32 / unique as f32;
    if average == 0.0 {
        return Ok(vec![]);
    }
    let best = q.tokens.iter().map(|t| t.1).fold(0f32, f32::max);
    Ok(q.tokens
        .iter()
        .zip(df)
        .filter(|((_, w), df)| {
            let keep = *df > 0 && ((*df as f32 / docs as f32) < p.freq_ratio * average || *w > p.weight * best);
            keep != p.only_pruned
        })
        .map(|(t, _)| t.clone())
        .collect())
}

pub fn eval(ctx: &ShardCtx<'_>, st: &SegState, q: &SparseQ, need: bool) -> EsResult<Res> {
    let rows = st.seg.rows as usize;
    let nothing = || Res {
        docs: RoaringBitmap::new(),
        scores: need.then(|| vec![0.0; rows]),
    };
    let Some(f) = ctx.mapping.get(&q.field) else {
        return Ok(nothing());
    };
    if !is_sparse(f) {
        let why = format!(
            "field [{}] must be type [{TYPE}] but is type [{}]",
            q.field,
            f.type_name()
        );
        let mut e = EsError::new(400, "query_shard_exception", format!("failed to create query: {why}"));
        e.extra
            .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
        return Err(e);
    }
    let col = st.seg.sparse_col(f)?;
    let mut sums = vec![0f64; if need { rows } else { 0 }];
    let mut hit = vec![0u64; rows.div_ceil(64)];
    for (token, w) in ctx.sparse_kept(q, || kept(ctx, f, q))?.iter() {
        let weight = *w * q.boost;
        // (Lucene refuses a weight that is not positive only when it is one of a scored clause; no document
        // of a query of Elasticsearch has one)
        if *w <= 0.0 {
            continue;
        }
        let (list, bits) = col.postings(token);
        crate::util::paced(1 + list.len());
        for (&r, &b) in list.iter().zip(bits) {
            hit[r as usize / 64] |= 1 << (r % 64);
            if need {
                sums[r as usize] += (weight * f32::from_bits((b as u32) << 15)) as f64;
            }
        }
    }
    let docs = RoaringBitmap::from_sorted_iter(hit.iter().enumerate().flat_map(|(i, &w)| {
        std::iter::successors((w != 0).then_some(w), |w| Some(w & (w - 1)).filter(|w| *w != 0))
            .map(move |w| i as u32 * 64 + w.trailing_zeros())
    }))
    .map_err(|e| EsError::new(500, "exception", e.to_string()))?;
    let docs = match &st.deletes {
        Some(d) => docs - &**d,
        None => docs,
    };
    Ok(Res {
        docs,
        scores: need.then(|| sums.into_iter().map(|s| s as f32).collect()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floats_print_as_in_java() {
        // (half way between 1.8476562 and 1.8476563)
        assert_eq!(printed(1.847_656_3), 1.8476562);
        for x in [0.1f32, 0.277_078_45, 3.0, 1e-7, 0.0, 123_456.79, f32::MAX] {
            assert_eq!(printed(x) as f32, x);
        }
        assert_eq!((printed(0.1), printed(3.0)), (0.1, 3.0));
    }
}
