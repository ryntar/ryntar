//! Search: parsing the `_search` body, per-shard execution (in parallel), sorting with ES semantics,
//! pagination (from/size, search_after), `_source` fetching, highlighting, total counting, aggregations.
use crate::aggs;
use crate::error::{EsError, EsResult};
use crate::index::{Dv, Index, SegState, ShardSnapshot};
use crate::mapping::{FType, FieldDef};
use crate::query::{self, ShardCtx, Q};
use serde_json::{json, Map, Value as J};
use std::cmp::Ordering;
use std::sync::Arc;
use std::time::Instant;

/// Search target: a shard of a specific index in a fixed snapshot.
#[derive(Clone)]
pub struct Target {
    pub index: Arc<Index>,
    #[allow(dead_code)]
    pub shard: u32,
    pub snap: Arc<ShardSnapshot>,
}

#[derive(Clone, Debug)]
pub enum SortField {
    Score,
    Doc,
    ShardDoc,
    Field(String),
}

#[derive(Clone, Debug)]
pub struct SortSpec {
    pub field: SortField,
    pub desc: bool,
    /// missing: _first → true
    pub missing_first: bool,
    pub missing_value: Option<J>,
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub enum SK {
    F(f64),
    I(i64),
    S(Option<Arc<str>>),
    Score(f32),
}

#[derive(serde::Serialize, serde::Deserialize, Clone)]
pub struct Cand {
    pub keys: Vec<SK>,
    pub shard_idx: usize,
    pub seg: usize,
    pub row: u32,
    pub score: f32,
    pub doc: i64,
}

#[derive(Clone, Debug)]
pub enum SourceFilter {
    All,
    None,
    Filter {
        includes: Vec<String>,
        excludes: Vec<String>,
    },
}

#[derive(Clone, Debug)]
pub struct Highlight {
    pub fields: Vec<(String, J)>,
    pub pre: String,
    pub post: String,
    pub fragment_size: usize,
    pub fragments: usize,
}

#[derive(Clone, Debug)]
pub struct SearchReq {
    pub query: Q,
    pub from: usize,
    pub size: usize,
    pub sort: Vec<SortSpec>,
    pub explicit_sort: bool,
    pub source: SourceFilter,
    pub track_total: Option<u64>, // None — do not count; Some(u64::MAX) — exact
    pub search_after: Option<Vec<J>>,
    pub highlight: Option<Highlight>,
    pub aggs: Option<J>,
    pub track_scores: bool,
    pub post_filter: Option<Q>,
}

fn parse_sort_item(v: &J) -> EsResult<SortSpec> {
    let mk = |name: &str, opts: Option<&J>| -> EsResult<SortSpec> {
        let field = match name {
            "_score" => SortField::Score,
            "_doc" => SortField::Doc,
            "_shard_doc" => SortField::ShardDoc,
            f => SortField::Field(f.to_string()),
        };
        let default_desc = matches!(field, SortField::Score);
        let (mut desc, mut missing_first, mut missing_value) = (default_desc, false, None);
        match opts {
            Some(J::String(o)) => desc = o.eq_ignore_ascii_case("desc"),
            Some(J::Object(m)) => {
                if let Some(o) = m.get("order").and_then(|x| x.as_str()) {
                    desc = o.eq_ignore_ascii_case("desc");
                }
                match m.get("missing") {
                    Some(J::String(s)) if s == "_first" => missing_first = true,
                    Some(J::String(s)) if s == "_last" => {}
                    Some(J::Null) | None => {}
                    Some(x) => missing_value = Some(x.clone()),
                }
                for k in m.keys() {
                    if !matches!(
                        k.as_str(),
                        "order" | "missing" | "unmapped_type" | "format" | "numeric_type"
                    ) {
                        return Err(EsError::unsupported(format!("sort option [{k}]")));
                    }
                }
            }
            Some(_) => return Err(EsError::parsing("[sort] malformed")),
            None => {}
        }
        Ok(SortSpec {
            field,
            desc,
            missing_first,
            missing_value,
        })
    };
    match v {
        J::String(s) => mk(s, None),
        J::Object(m) if m.len() == 1 => {
            let (k, o) = m.iter().next().ok_or_else(|| EsError::parsing("[sort] empty"))?;
            if k == "_script" || k == "_geo_distance" {
                return Err(EsError::unsupported(format!("sort by [{k}]")));
            }
            mk(k, Some(o))
        }
        _ => Err(EsError::parsing("[sort] malformed")),
    }
}

fn parse_source(v: Option<&J>) -> EsResult<SourceFilter> {
    let list = |x: Option<&J>| -> Vec<String> {
        match x {
            Some(J::String(s)) => vec![s.clone()],
            Some(J::Array(a)) => a.iter().filter_map(|s| s.as_str().map(String::from)).collect(),
            _ => vec![],
        }
    };
    Ok(match v {
        None | Some(J::Bool(true)) => SourceFilter::All,
        Some(J::Bool(false)) => SourceFilter::None,
        Some(J::String(_)) | Some(J::Array(_)) => SourceFilter::Filter {
            includes: list(v),
            excludes: vec![],
        },
        Some(J::Object(m)) => SourceFilter::Filter {
            includes: list(m.get("includes").or(m.get("include"))),
            excludes: list(m.get("excludes").or(m.get("exclude"))),
        },
        Some(_) => return Err(EsError::parsing("[_source] malformed")),
    })
}

impl SearchReq {
    pub fn parse(body: &J, params: &[(String, String)]) -> EsResult<SearchReq> {
        let empty = J::Object(Map::new());
        let body = if body.is_null() { &empty } else { body };
        let o = body
            .as_object()
            .ok_or_else(|| EsError::parsing("request body must be an object"))?;
        for k in o.keys() {
            if !matches!(
                k.as_str(),
                "query"
                    | "from"
                    | "size"
                    | "sort"
                    | "_source"
                    | "track_total_hits"
                    | "search_after"
                    | "highlight"
                    | "aggs"
                    | "aggregations"
                    | "pit"
                    | "track_scores"
                    | "post_filter"
                    | "timeout"
                    | "stored_fields"
                    | "version"
                    | "seq_no_primary_term"
                    | "explain"
                    | "min_score"
                    | "terminate_after"
            ) {
                return Err(EsError::parsing(format!("Unknown key for a START_OBJECT in [{k}].")));
            }
        }
        for k in ["explain", "min_score", "terminate_after", "stored_fields"] {
            if o.contains_key(k) {
                return Err(EsError::unsupported(format!("search option [{k}]")));
            }
        }
        let param = |n: &str| params.iter().rev().find(|(k, _)| k == n).map(|(_, v)| v.clone());
        let query = match o.get("query") {
            Some(q) => query::parse(q)?,
            None => Q::MatchAll(1.0),
        };
        let num = |k: &str, d: usize| -> EsResult<usize> {
            match (o.get(k), param(k)) {
                (Some(J::Number(n)), _) => n
                    .as_i64()
                    .filter(|x| *x >= 0)
                    .map(|x| x as usize)
                    .ok_or_else(|| EsError::illegal(format!("[{k}] parameter cannot be negative, found [{n}]"))),
                (Some(J::String(s)), _) => s
                    .parse()
                    .map_err(|_| EsError::illegal(format!("failed to parse [{k}]"))),
                (None, Some(s)) => s
                    .parse()
                    .map_err(|_| EsError::illegal(format!("failed to parse [{k}]"))),
                _ => Ok(d),
            }
        };
        let from = num("from", 0)?;
        let size = num("size", 10)?;
        let sort: Vec<SortSpec> = match o.get("sort") {
            None => vec![],
            Some(J::Array(a)) => a.iter().map(parse_sort_item).collect::<EsResult<_>>()?,
            Some(x) => vec![parse_sort_item(x)?],
        };
        let explicit_sort = !sort.is_empty();
        let track_total = match o.get("track_total_hits") {
            Some(J::Bool(true)) => Some(u64::MAX),
            Some(J::Bool(false)) => None,
            Some(J::Number(n)) => Some(n.as_u64().unwrap_or(10_000)),
            _ => Some(10_000),
        };
        let highlight = match o.get("highlight") {
            None => None,
            Some(h) => {
                let tag = |k: &str, d: &str| {
                    h.get(k)
                        .and_then(|x| x.as_array())
                        .and_then(|a| a.first())
                        .and_then(|x| x.as_str())
                        .unwrap_or(d)
                        .to_string()
                };
                let fields: Vec<(String, J)> = match h.get("fields") {
                    Some(J::Object(m)) => m.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                    Some(J::Array(a)) => a
                        .iter()
                        .filter_map(|x| x.as_object())
                        .flat_map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())))
                        .collect(),
                    _ => vec![],
                };
                if let Some(t) = h.get("type").and_then(|x| x.as_str()) {
                    if t != "unified" {
                        return Err(EsError::unsupported(format!("highlighter type [{t}]")));
                    }
                }
                Some(Highlight {
                    fields,
                    pre: tag("pre_tags", "<em>"),
                    post: tag("post_tags", "</em>"),
                    fragment_size: h.get("fragment_size").and_then(|x| x.as_u64()).unwrap_or(100) as usize,
                    fragments: h.get("number_of_fragments").and_then(|x| x.as_u64()).unwrap_or(5) as usize,
                })
            }
        };
        Ok(SearchReq {
            query,
            from,
            size,
            sort,
            explicit_sort,
            source: parse_source(o.get("_source"))?,
            track_total,
            search_after: o.get("search_after").and_then(|x| x.as_array()).cloned(),
            highlight,
            aggs: o.get("aggs").or(o.get("aggregations")).cloned(),
            track_scores: o.get("track_scores").and_then(|x| x.as_bool()).unwrap_or(false),
            post_filter: o.get("post_filter").map(query::parse).transpose()?,
        })
    }

    fn needs_scores(&self) -> bool {
        // without hits (size 0) the score is needed only by aggregations that read it (top_hits)
        let hits = self.size > 0
            || self
                .aggs
                .as_ref()
                .is_some_and(|a| a.to_string().contains("\"top_hits\""));
        hits && (!self.explicit_sort
            || self.track_scores
            || self.sort.iter().any(|s| matches!(s.field, SortField::Score)))
    }
}

fn cmp_f64(a: f64, b: f64) -> Ordering {
    a.partial_cmp(&b).unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()))
}

/// Comparison of sort keys by spec (taking into account the order and the placement of missing values).
pub fn cmp_keys(specs: &[SortSpec], a: &[SK], b: &[SK]) -> Ordering {
    for (i, s) in specs.iter().enumerate() {
        let o = match (&a[i], &b[i]) {
            (SK::F(x), SK::F(y)) => cmp_f64(*x, *y),
            (SK::I(x), SK::I(y)) => x.cmp(y),
            (SK::Score(x), SK::Score(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
            (SK::S(x), SK::S(y)) => match (x, y) {
                (Some(x), Some(y)) => x.as_bytes().cmp(y.as_bytes()),
                (None, None) => Ordering::Equal,
                // missing: _last by default regardless of the order
                (None, Some(_)) => {
                    return if s.missing_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (Some(_), None) => {
                    return if s.missing_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
            },
            // different types (the field is mapped differently across indices): numbers before strings
            (SK::F(x), SK::I(y)) => cmp_f64(*x, *y as f64),
            (SK::I(x), SK::F(y)) => cmp_f64(*x as f64, *y),
            (x, y) => key_rank(x).cmp(&key_rank(y)),
        };
        let o = if s.desc { o.reverse() } else { o };
        if o != Ordering::Equal {
            return o;
        }
    }
    Ordering::Equal
}

fn key_rank(k: &SK) -> u8 {
    match k {
        SK::Score(_) => 0,
        SK::F(_) | SK::I(_) => 1,
        SK::S(_) => 2,
    }
}

/// The "missing" value for numeric fields, as in ES.
fn missing_num(s: &SortSpec, is_long: bool) -> EsResult<SK> {
    if let Some(v) = &s.missing_value {
        let f = match v {
            J::Number(n) => n.as_f64(),
            J::String(x) => x.parse().ok(),
            _ => None,
        }
        .ok_or_else(|| EsError::illegal(format!("Invalid missing value [{v}]")))?;
        return Ok(if is_long { SK::I(f as i64) } else { SK::F(f) });
    }
    // _last with asc → maximum; with desc → minimum; _first — the opposite
    let high = s.missing_first == s.desc;
    Ok(if is_long {
        SK::I(if high { i64::MAX } else { i64::MIN })
    } else {
        SK::F(if high { f64::INFINITY } else { f64::NEG_INFINITY })
    })
}

/// Source of a sort key on a segment.
enum KeySrc {
    Score,
    Doc,
    ShardDoc,
    F(Arc<Dv>, SK),
    I(Arc<Dv>, SK),
    S(Arc<Dv>, Option<Arc<str>>),
    Missing(SK),
}

fn key_sources(specs: &[SortSpec], ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Vec<KeySrc>> {
    let mut out = Vec::new();
    for s in specs {
        out.push(match &s.field {
            SortField::Score => KeySrc::Score,
            SortField::Doc => KeySrc::Doc,
            SortField::ShardDoc => KeySrc::ShardDoc,
            SortField::Field(name) => match ctx.mapping.get(name) {
                None => KeySrc::Missing(missing_num(s, false).unwrap_or(SK::S(None))),
                Some(f) if f.ty.is_text() => {
                    return Err(EsError::illegal(format!(
                        "Text fields are not optimised for operations that require per-document field data like aggregations and sorting, so these operations are disabled by default. Please use a keyword field instead. Alternatively, set fielddata=true on [{name}] in order to load field data by uninverting the inverted index. Note that this can use significant memory."
                    )));
                }
                Some(f) => {
                    let dv = st.seg.dv(f.col)?;
                    match &f.ty {
                        FType::Keyword { .. } => {
                            let m = s.missing_value.as_ref().map(|v| Arc::from(v.as_str().map(String::from).unwrap_or_else(|| v.to_string())));
                            // the segment dictionary already stores Arc<str>: the key is a pointer clone, no per-request copies
                            KeySrc::S(dv, m)
                        }
                        t if t.is_float() => KeySrc::F(dv, missing_num(s, false)?),
                        _ => KeySrc::I(dv, missing_num(s, true)?),
                    }
                }
            },
        });
    }
    Ok(out)
}

fn make_key(k: &KeySrc, row: u32, score: f32, doc: i64, shard_doc: i64) -> SK {
    match k {
        KeySrc::Score => SK::Score(score),
        KeySrc::Doc => SK::I(doc),
        KeySrc::ShardDoc => SK::I(shard_doc),
        KeySrc::F(dv, m) => dv.f64(row as usize).map(SK::F).unwrap_or_else(|| m.clone()),
        KeySrc::I(dv, m) => dv.i64(row as usize).map(SK::I).unwrap_or_else(|| m.clone()),
        KeySrc::S(dv, m) => SK::S(dv.str_arc(row as usize).or_else(|| m.clone())),
        KeySrc::Missing(m) => m.clone(),
    }
}

fn make_keys(srcs: &[KeySrc], row: u32, score: f32, doc: i64, shard_doc: i64) -> Vec<SK> {
    srcs.iter().map(|k| make_key(k, row, score, doc, shard_doc)).collect()
}

/// search_after values → keys (by spec types).
pub fn after_keys(specs: &[SortSpec], vals: &[J]) -> EsResult<Vec<SK>> {
    if vals.len() != specs.len() {
        return Err(EsError::illegal(format!(
            "search_after has {} value(s) but sort has {}.",
            vals.len(),
            specs.len()
        )));
    }
    specs
        .iter()
        .zip(vals)
        .map(|(s, v)| {
            Ok(match (&s.field, v) {
                (SortField::Score, v) => SK::Score(v.as_f64().unwrap_or(0.0) as f32),
                (_, J::Null) => SK::S(None),
                (_, J::String(x)) if x == "Infinity" => SK::F(f64::INFINITY),
                (_, J::String(x)) if x == "-Infinity" => SK::F(f64::NEG_INFINITY),
                (_, J::String(x)) => SK::S(Some(Arc::from(x.as_str()))),
                (_, J::Number(n)) if n.is_i64() || n.is_u64() => SK::I(n.as_i64().unwrap_or(i64::MAX)),
                (_, J::Number(n)) => SK::F(n.as_f64().unwrap_or(0.0)),
                (_, J::Bool(b)) => SK::I(*b as i64),
                _ => return Err(EsError::illegal("search_after values must be scalars")),
            })
        })
        .collect()
}

fn normalize_after(a: &SK, k: &SK) -> SK {
    // a numeric search_after key may arrive as an integer while the field is double (and vice versa)
    match (a, k) {
        (SK::I(x), SK::F(_)) => SK::F(*x as f64),
        (SK::F(x), SK::I(_)) => SK::I(*x as i64),
        _ => a.clone(),
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ShardResult {
    pub total: u64,
    pub cands: Vec<Cand>,
    pub aggs: Option<aggs::ShardAggs>,
    pub max_score: f32,
}

/// Execute the query on a single shard.
pub fn run_shard(
    t: &Target,
    shard_idx: usize,
    req: &SearchReq,
    specs: &[SortSpec],
    k: usize,
    after: Option<&Vec<SK>>,
) -> EsResult<ShardResult> {
    let mapping = t.index.mapping();
    let need_scores = req.needs_scores();
    let ctx = ShardCtx {
        index: &t.index,
        snap: &t.snap,
        mapping: &mapping,
        scores: need_scores,
    };
    let mut total = 0u64;
    let mut cands: Vec<Cand> = Vec::new();
    let mut max_score = f32::NEG_INFINITY;
    let mut agg = match &req.aggs {
        Some(a) => Some(aggs::ShardAggs::new(a, &ctx)?),
        None => None,
    };
    // top-N by a single term with postings block pruning by the score upper bound (no dense vectors)
    if agg.is_none()
        && req.post_filter.is_none()
        && after.is_none()
        && k > 0
        && need_scores
        && specs.len() == 1
        && matches!(specs[0].field, SortField::Score)
        && specs[0].desc
    {
        if let Some((f, term, boost)) = ctx.single_term(&req.query)? {
            let sim = ctx.term_sim(f, &term, boost)?;
            let mut heap: std::collections::BinaryHeap<(std::cmp::Reverse<u32>, i64, usize, u32)> =
                std::collections::BinaryHeap::new(); // (score↑ worst first, doc↓)
            let mut doc_base = 0i64;
            for (si, st) in t.snap.segs.iter().enumerate() {
                let tf = st.seg.text_field(f, &t.index.analyzers)?;
                if let Some(p) = tf.term(&term) {
                    let no_del = st.deletes.is_none();
                    for (b, chunk) in p.docs.chunks(crate::text::BLOCK).enumerate() {
                        let thr = if heap.len() >= k {
                            heap.peek().map(|x| f32::from_bits(x.0 .0))
                        } else {
                            None
                        };
                        if let (Some(th), Some(&(mf, mn)), true) = (thr, p.bmax.get(b), no_del) {
                            // later documents with an equal score lose: skip a block whose bound is <= the threshold
                            if sim.score(mf as f32, mn) <= th {
                                total += chunk.len() as u64;
                                continue;
                            }
                        }
                        for (j, &d) in chunk.iter().enumerate() {
                            if !st.live(d) {
                                continue;
                            }
                            total += 1;
                            let s = sim.score(p.freqs[b * crate::text::BLOCK + j] as f32, tf.norms[d as usize]);
                            if s > max_score {
                                max_score = s;
                            }
                            let doc = doc_base + d as i64;
                            // the BM25 score is non-negative: f32 bit order matches value order
                            let key = (std::cmp::Reverse(s.to_bits()), doc, si, d);
                            if heap.len() < k {
                                heap.push(key);
                            } else if let Some(w) = heap.peek() {
                                if s > f32::from_bits(w.0 .0) {
                                    heap.pop();
                                    heap.push(key);
                                }
                            }
                        }
                    }
                }
                doc_base += st.seg.rows as i64;
            }
            let mut cands: Vec<Cand> = heap
                .into_iter()
                .map(|(s, doc, si, row)| Cand {
                    keys: vec![SK::Score(f32::from_bits(s.0))],
                    shard_idx,
                    seg: si,
                    row,
                    score: f32::from_bits(s.0),
                    doc,
                })
                .collect();
            trim(&mut cands, specs, k);
            return Ok(ShardResult {
                total,
                cands,
                aggs: None,
                max_score,
            });
        }
    }
    let mut doc_base = 0i64;
    let mut worst: Option<Vec<SK>> = None;
    // segment rows are already ordered by index.sort: if the query sorts by the first field of the index
    // sort in the same direction, the best k segment rows are the first k matching ones
    let presorted = match (
        specs.first(),
        t.index.settings.read().ok().and_then(|s| s.sort.first().cloned()),
    ) {
        (
            Some(SortSpec {
                field: SortField::Field(f),
                desc,
                missing_first,
                missing_value: None,
            }),
            Some((sf, sdesc)),
        ) => *f == sf && *desc == sdesc && !*missing_first,
        _ => false,
    };
    for (si, st) in t.snap.segs.iter().enumerate() {
        let res = ctx.eval(&req.query, st, true)?;
        let mut docs = res.docs;
        if let Some(d) = &st.deletes {
            docs -= &**d;
        }
        if let Some(a) = agg.as_mut() {
            a.collect(&ctx, st, &docs, res.scores.as_deref())?;
        }
        if let Some(pf) = &req.post_filter {
            docs &= ctx.eval(pf, st, false)?.docs;
        }
        total += docs.len();
        if k > 0 {
            let srcs = key_sources(specs, &ctx, st)?;
            let mut taken = 0usize;
            if after.is_none() && !presorted {
                // top-k selection by rows: compare directly by columns (key by key, without a key vector
                // per row); keys are created only for the k selected segment rows
                let sd = |row: u32| ((shard_idx as i64) << 32) | (doc_base + row as i64);
                let cmp_rows = |a: &(u32, f32), b: &(u32, f32)| -> Ordering {
                    for i in 0..specs.len() {
                        let ka = make_key(&srcs[i], a.0, a.1, doc_base + a.0 as i64, sd(a.0));
                        let kb = make_key(&srcs[i], b.0, b.1, doc_base + b.0 as i64, sd(b.0));
                        let o = cmp_keys(&specs[i..i + 1], std::slice::from_ref(&ka), std::slice::from_ref(&kb));
                        if o != Ordering::Equal {
                            return o;
                        }
                    }
                    a.0.cmp(&b.0)
                };
                let mut sel: Vec<(u32, f32)> = Vec::new();
                let mut thr: Option<(u32, f32)> = None;
                for row in &docs {
                    let score = res.scores.as_ref().map_or(f32::NAN, |s| s[row as usize]);
                    if score > max_score {
                        max_score = score;
                    }
                    if let Some(t) = &thr {
                        if cmp_rows(&(row, score), t) != Ordering::Less {
                            continue;
                        }
                    }
                    sel.push((row, score));
                    if sel.len() > 4 * k + 1024 {
                        sel.select_nth_unstable_by(k - 1, cmp_rows);
                        sel.truncate(k);
                        thr = Some(sel[k - 1]);
                    }
                }
                if sel.len() > k {
                    sel.select_nth_unstable_by(k - 1, cmp_rows);
                    sel.truncate(k);
                }
                for (row, score) in sel {
                    let doc = doc_base + row as i64;
                    cands.push(Cand {
                        keys: make_keys(&srcs, row, score, doc, sd(row)),
                        shard_idx,
                        seg: si,
                        row,
                        score,
                        doc,
                    });
                }
                if cands.len() > 4 * k + 1024 {
                    trim(&mut cands, specs, k);
                }
                doc_base += st.seg.rows as i64;
                continue;
            }
            for row in &docs {
                if presorted && taken >= k {
                    break;
                }
                let score = res.scores.as_ref().map_or(f32::NAN, |s| s[row as usize]);
                if score > max_score {
                    max_score = score;
                }
                let doc = doc_base + row as i64;
                // cheap rejection: the first key is strictly worse than the worst of the best k — the row is not needed, keys are not built
                if let (Some(w), None) = (&worst, after) {
                    let k0 = make_key(&srcs[0], row, score, doc, ((shard_idx as i64) << 32) | doc);
                    if cmp_keys(&specs[..1], std::slice::from_ref(&k0), &w[..1]) == Ordering::Greater {
                        continue;
                    }
                }
                let keys = make_keys(&srcs, row, score, doc, ((shard_idx as i64) << 32) | doc);
                if let Some(a) = after {
                    let a2: Vec<SK> = a.iter().zip(&keys).map(|(x, k)| normalize_after(x, k)).collect();
                    if cmp_keys(specs, &keys, &a2) != Ordering::Greater {
                        continue;
                    }
                }
                // shard rows go in increasing doc order: with equal keys a new row is worse than the worst of the best k
                if let Some(w) = &worst {
                    if cmp_keys(specs, &keys, w) != Ordering::Less {
                        continue;
                    }
                }
                cands.push(Cand {
                    keys,
                    shard_idx,
                    seg: si,
                    row,
                    score,
                    doc,
                });
                taken += 1;
                // keep only the best k
                if cands.len() > 4 * k + 1024 {
                    trim(&mut cands, specs, k);
                    worst = cands.last().map(|c| c.keys.clone());
                }
            }
        } else if need_scores {
            if let Some(s) = &res.scores {
                for row in &docs {
                    max_score = max_score.max(s[row as usize]);
                }
            }
        }
        doc_base += st.seg.rows as i64;
    }
    trim(&mut cands, specs, k);
    Ok(ShardResult {
        total,
        cands,
        aggs: agg,
        max_score,
    })
}

fn cand_cmp(specs: &[SortSpec], a: &Cand, b: &Cand) -> Ordering {
    cmp_keys(specs, &a.keys, &b.keys)
        .then(a.shard_idx.cmp(&b.shard_idx))
        .then(a.doc.cmp(&b.doc))
}

fn trim(c: &mut Vec<Cand>, specs: &[SortSpec], k: usize) {
    if c.len() > k {
        if k > 0 {
            c.select_nth_unstable_by(k - 1, |a, b| cand_cmp(specs, a, b));
        }
        c.truncate(k);
    }
    c.sort_by(|a, b| cand_cmp(specs, a, b));
}

/// Filtering `_source` by includes/excludes masks.
pub fn filter_source(src: &J, f: &SourceFilter) -> Option<J> {
    match f {
        SourceFilter::All => Some(src.clone()),
        SourceFilter::None => None,
        SourceFilter::Filter { includes, excludes } => Some(filter_obj(src, "", includes, excludes)),
    }
}

fn filter_obj(v: &J, prefix: &str, inc: &[String], exc: &[String]) -> J {
    let J::Object(m) = v else { return v.clone() };
    let mut out = Map::new();
    for (k, x) in m {
        let p = if prefix.is_empty() {
            k.clone()
        } else {
            format!("{prefix}.{k}")
        };
        if exc.iter().any(|e| crate::util::wildcard(e, &p)) {
            continue;
        }
        let full = inc.is_empty()
            || inc
                .iter()
                .any(|i| crate::util::wildcard(i, &p) || p.starts_with(&format!("{i}.")));
        let deeper = inc.iter().any(|i| {
            i.starts_with(&format!("{p}.")) || (i.contains('*') && crate::util::wildcard(i, &format!("{p}.x")))
        });
        if full {
            let y = if x.is_object() {
                filter_obj(x, &p, &[], exc)
            } else {
                x.clone()
            };
            out.insert(k.clone(), y);
        } else if deeper && x.is_object() {
            let y = filter_obj(x, &p, inc, exc);
            if y.as_object().is_some_and(|o| !o.is_empty()) {
                out.insert(k.clone(), y);
            }
        }
    }
    J::Object(out)
}

fn sort_value_json(k: &SK) -> J {
    match k {
        SK::F(x) if x.is_infinite() => J::String(if *x > 0.0 {
            "Infinity".into()
        } else {
            "-Infinity".into()
        }),
        SK::F(x) if x.is_nan() => J::String("NaN".into()),
        SK::F(x) => json!(x),
        SK::I(x) => json!(x),
        SK::S(Some(s)) => J::String(s.to_string()),
        SK::S(None) => J::Null,
        SK::Score(s) => score_json(*s),
    }
}

/// Score as in ES: float32 printed with the shortest float representation.
pub fn score_json(s: f32) -> J {
    if s.is_nan() {
        return J::Null;
    }
    let txt = format!("{s}");
    serde_json::from_str(&txt).unwrap_or(J::Null)
}

/// Full search over targets. Returns the response body (without took).
/// Executor of shard queries: local snapshots or remote copies (cluster).
pub trait ShardExec: Sync {
    fn shards(&self) -> usize;
    fn query(
        &self,
        i: usize,
        req: &SearchReq,
        specs: &[SortSpec],
        k: usize,
        after: Option<&Vec<SK>>,
    ) -> EsResult<ShardResult>;
    /// Fetch of the page documents (candidates in final order).
    fn fetch(&self, page: &[Cand], req: &SearchReq, specs: &[SortSpec]) -> EsResult<Vec<J>>;
    /// (index, shard number, node) — for describing failures
    fn describe(&self, i: usize) -> (String, u32, String);
}

pub struct Local<'a>(pub &'a [Target], pub Option<String>);

/// Shard results cache (analogous to the ES shard request cache). The key includes the shard snapshot version: publishing
/// new data yields a new key, stale entries are not served and are evicted by LRU.
pub struct ReqCache {
    map: std::collections::HashMap<String, (Arc<Vec<u8>>, u64)>,
    bytes: usize,
    pub cap: usize,
    tick: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

pub static REQ_CACHE: std::sync::LazyLock<std::sync::Mutex<ReqCache>> = std::sync::LazyLock::new(|| {
    std::sync::Mutex::new(ReqCache {
        map: Default::default(),
        bytes: 0,
        cap: 64 << 20,
        tick: 0,
        hits: 0,
        misses: 0,
        evictions: 0,
    })
});

impl ReqCache {
    pub fn get(&mut self, k: &str) -> Option<Arc<Vec<u8>>> {
        self.tick += 1;
        let t = self.tick;
        match self.map.get_mut(k) {
            Some(e) => {
                e.1 = t;
                self.hits += 1;
                Some(e.0.clone())
            }
            None => {
                self.misses += 1;
                None
            }
        }
    }
    pub fn put(&mut self, k: String, v: Vec<u8>) {
        if v.len() > self.cap / 8 {
            return;
        }
        self.tick += 1;
        self.bytes += v.len() + k.len();
        if let Some(old) = self.map.insert(k, (Arc::new(v), self.tick)) {
            self.bytes -= old.0.len();
        }
        while self.bytes > self.cap {
            let Some(victim) = self.map.iter().min_by_key(|e| e.1 .1).map(|e| e.0.clone()) else {
                break;
            };
            if let Some((v, _)) = self.map.remove(&victim) {
                self.bytes -= v.len() + victim.len();
                self.evictions += 1;
            }
        }
    }
    pub fn stats(&self) -> (usize, usize, u64, u64, u64) {
        (self.map.len(), self.bytes, self.hits, self.misses, self.evictions)
    }
}

impl ShardExec for Local<'_> {
    fn shards(&self) -> usize {
        self.0.len()
    }
    fn query(
        &self,
        i: usize,
        req: &SearchReq,
        specs: &[SortSpec],
        k: usize,
        after: Option<&Vec<SK>>,
    ) -> EsResult<ShardResult> {
        let t = &self.0[i];
        let Some(base) = &self.1 else {
            return run_shard(t, i, req, specs, k, after);
        };
        let key = format!("{}/{}/{}/{i}/{k}/{base}", t.index.uuid, t.shard, t.snap.version);
        let hit = REQ_CACHE.lock().ok().and_then(|mut c| c.get(&key));
        if let Some(b) = hit {
            if let Ok(mut r) = bincode::deserialize::<ShardResult>(&b) {
                if let (Some(a), Some(spec)) = (r.aggs.as_mut(), req.aggs.as_ref()) {
                    a.attach_defs(spec)?;
                }
                return Ok(r);
            }
        }
        let r = run_shard(t, i, req, specs, k, after)?;
        if let Ok(b) = bincode::serialize(&r) {
            if let Ok(mut c) = REQ_CACHE.lock() {
                c.put(key, b);
            }
        }
        Ok(r)
    }
    fn fetch(&self, page: &[Cand], req: &SearchReq, specs: &[SortSpec]) -> EsResult<Vec<J>> {
        fetch(self.0, page, req, specs)
    }
    fn describe(&self, i: usize) -> (String, u32, String) {
        (self.0[i].index.name.clone(), self.0[i].shard, "local".into())
    }
}

/// Sort order of the request (by default — _score desc).
pub fn effective_specs(req: &SearchReq) -> Vec<SortSpec> {
    let mut specs = req.sort.clone();
    if specs.is_empty() {
        specs.push(SortSpec {
            field: SortField::Score,
            desc: true,
            missing_first: false,
            missing_value: None,
        });
    }
    specs
}

pub fn search(targets: &[Target], req: &SearchReq, pool: &rayon::ThreadPool) -> EsResult<(J, Vec<Cand>)> {
    search_with(&Local(targets, None), req, pool, true)
}

/// Search with the shard results cache (`cache_key` — normalized query; None — no cache).
pub fn search_cached(
    targets: &[Target],
    req: &SearchReq,
    pool: &rayon::ThreadPool,
    cache_key: Option<String>,
) -> EsResult<(J, Vec<Cand>)> {
    search_with(&Local(targets, cache_key), req, pool, true)
}

/// Search via an executor. `allow_partial` — like allow_partial_search_results in ES: if some shards fail,
/// a response with `_shards.failed` and `failures`, otherwise an error.
pub fn search_with(
    exec: &dyn ShardExec,
    req: &SearchReq,
    pool: &rayon::ThreadPool,
    allow_partial: bool,
) -> EsResult<(J, Vec<Cand>)> {
    let mut specs = req.sort.clone();
    if specs.is_empty() {
        specs.push(SortSpec {
            field: SortField::Score,
            desc: true,
            missing_first: false,
            missing_value: None,
        });
    }
    let k = req.from + req.size;
    let after = req.search_after.as_ref().map(|a| after_keys(&specs, a)).transpose()?;
    let n = exec.shards();
    // shards — as tasks in arrival order (FIFO): tasks of earlier requests are not displaced by new ones
    let slots: Vec<std::sync::Mutex<Option<EsResult<ShardResult>>>> =
        (0..n).map(|_| std::sync::Mutex::new(None)).collect();
    let trace = crate::obs::current();
    // query stage per shard: index/shard metric and a trace span
    let timed = |i: usize, specs: &[SortSpec], after: Option<&Vec<SK>>| -> EsResult<ShardResult> {
        let t0 = Instant::now();
        // the trace is visible in the pool thread (the remote executor passes traceparent to the shard's node)
        let prev = crate::obs::current();
        crate::obs::set_current(trace.clone());
        let r = exec.query(i, req, specs, k, after);
        crate::obs::set_current(prev);
        let (index, shard, node) = exec.describe(i);
        let sh = shard.to_string();
        crate::obs::observe(
            "search_shard_seconds",
            &[("stage", "query"), ("index", &index), ("shard", &sh)],
            t0.elapsed(),
        );
        if let Some(t) = &trace {
            t.span(
                "shard.query",
                t0,
                json!({"index": index, "shard": shard, "node": node, "ok": r.is_ok()}),
            );
        }
        r
    };
    if n == 1 {
        *slots[0].lock().unwrap_or_else(|p| p.into_inner()) = Some(timed(0, &specs, after.as_ref()));
    } else {
        pool.scope_fifo(|sc| {
            for (i, slot) in slots.iter().enumerate() {
                let (specs, after, timed) = (&specs, after.as_ref(), &timed);
                sc.spawn_fifo(move |_| {
                    *slot.lock().unwrap_or_else(|p| p.into_inner()) = Some(timed(i, specs, after));
                });
            }
        });
    }
    let results: Vec<EsResult<ShardResult>> = slots
        .into_iter()
        .map(|m| {
            m.into_inner()
                .unwrap_or_else(|p| p.into_inner())
                .unwrap_or_else(|| Err(EsError::new(500, "exception", "shard task lost")))
        })
        .collect();
    let mut total = 0u64;
    let mut all: Vec<Cand> = Vec::new();
    let mut shard_aggs = Vec::new();
    let mut max_score = f32::NEG_INFINITY;
    let mut failures: Vec<J> = Vec::new();
    let mut first_err: Option<EsError> = None;
    for (i, r) in results.into_iter().enumerate() {
        let r = match r {
            Ok(r) => r,
            Err(e) => {
                let (index, shard, node) = exec.describe(i);
                failures.push(json!({"shard": shard, "index": index, "node": node, "reason": {"type": e.typ, "reason": e.reason}}));
                // query errors (an invalid query) are the same on all shards — returned immediately
                if e.status == 400 {
                    return Err(e);
                }
                first_err.get_or_insert(e);
                continue;
            }
        };
        total += r.total;
        max_score = max_score.max(r.max_score);
        all.extend(r.cands);
        if let Some(a) = r.aggs {
            shard_aggs.push(a);
        }
    }
    all.sort_by(|a, b| cand_cmp(&specs, a, b));
    let page: Vec<Cand> = all.into_iter().skip(req.from).take(req.size).collect();
    if let Some(e) = first_err {
        if !allow_partial || failures.len() == n {
            let mut err = EsError::new(503, "search_phase_execution_exception", "all shards failed");
            if failures.len() < n {
                err.reason = "Search rejected due to missing shards".into();
            }
            err.extra = vec![
                ("phase".into(), J::String("query".into())),
                ("grouped".into(), J::Bool(true)),
                ("failed_shards".into(), J::Array(failures)),
            ];
            err.inner = Some(Box::new(e));
            return Err(err);
        }
    }
    let t_fetch = Instant::now();
    let hits = exec.fetch(&page, req, &specs)?;
    crate::obs::observe("search_stage_seconds", &[("stage", "fetch")], t_fetch.elapsed());
    if let Some(t) = &trace {
        t.span("fetch", t_fetch, json!({"hits": page.len()}));
    }
    let mut hits_obj = Map::new();
    if let Some(cap) = req.track_total {
        let (v, rel) = if total > cap { (cap, "gte") } else { (total, "eq") };
        hits_obj.insert("total".into(), json!({"value": v, "relation": rel}));
    }
    // with size = 0 ES does not collect top docs, and max_score = null
    let show_max = req.size > 0 && (!req.explicit_sort || req.track_scores);
    hits_obj.insert(
        "max_score".into(),
        if show_max && max_score.is_finite() {
            score_json(max_score)
        } else {
            J::Null
        },
    );
    hits_obj.insert("hits".into(), J::Array(hits));
    let mut out = Map::new();
    out.insert("timed_out".into(), J::Bool(false));
    out.insert(
        "_shards".into(),
        if failures.is_empty() {
            json!({"total": n, "successful": n, "skipped": 0, "failed": 0})
        } else {
            json!({"total": n, "successful": n - failures.len(), "skipped": 0, "failed": failures.len(), "failures": failures})
        },
    );
    out.insert("hits".into(), J::Object(hits_obj));
    if let Some(a) = &req.aggs {
        let t_red = Instant::now();
        out.insert("aggregations".into(), aggs::reduce(a, shard_aggs)?);
        crate::obs::observe("search_stage_seconds", &[("stage", "reduce")], t_red.elapsed());
        if let Some(t) = &trace {
            t.span("aggs.reduce", t_red, json!({}));
        }
    }
    Ok((J::Object(out), page))
}

/// Fetch phase: `_source`, sort values, highlighting.
pub fn fetch(targets: &[Target], page: &[Cand], req: &SearchReq, specs: &[SortSpec]) -> EsResult<Vec<J>> {
    let mut hits = Vec::with_capacity(page.len());
    for c in page {
        let t = &targets[c.shard_idx];
        let st = &t.snap.segs[c.seg];
        let mut h = Map::new();
        h.insert("_index".into(), J::String(t.index.name.clone()));
        h.insert("_id".into(), J::String(st.seg.ids[c.row as usize].to_string()));
        let scored =
            !req.explicit_sort || req.track_scores || specs.iter().any(|s| matches!(s.field, SortField::Score));
        h.insert("_score".into(), if scored { score_json(c.score) } else { J::Null });
        if let Some(ig) = st.seg.ignored.get(&c.row) {
            h.insert("_ignored".into(), json!(ig));
        }
        let need_src = !matches!(req.source, SourceFilter::None) || req.highlight.is_some();
        if need_src {
            let raw = st.seg.source(c.row)?;
            match &req.source {
                SourceFilter::All => {
                    // _source without parsing: the original bytes are inserted into the response as is (util::to_json_bytes)
                    let mut t = String::with_capacity(raw.len() + crate::util::RAW_MARK.len());
                    t.push_str(crate::util::RAW_MARK);
                    t.push_str(
                        std::str::from_utf8(&raw)
                            .map_err(|e| EsError::new(500, "exception", e.to_string()))?
                            .trim(),
                    );
                    h.insert("_source".into(), J::String(t));
                }
                SourceFilter::None => {}
                f => {
                    let src: J =
                        serde_json::from_slice(&raw).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                    if let Some(x) = filter_source(&src, f) {
                        h.insert("_source".into(), x);
                    }
                }
            }
        }
        if let Some(hl) = &req.highlight {
            let mapping = t.index.mapping();
            let ctx = ShardCtx {
                index: &t.index,
                snap: &t.snap,
                mapping: &mapping,
                scores: false,
            };
            let mut hm = Map::new();
            for (pat, opts) in &hl.fields {
                for f in mapping.matching(pat) {
                    if let Some(frags) = highlight_field(&ctx, st, c.row, f, req, hl, opts)? {
                        hm.insert(f.path.clone(), J::Array(frags.into_iter().map(J::String).collect()));
                    }
                }
            }
            if !hm.is_empty() {
                h.insert("highlight".into(), J::Object(hm));
            }
        }
        if req.explicit_sort {
            h.insert("sort".into(), J::Array(c.keys.iter().map(sort_value_json).collect()));
        }
        hits.push(J::Object(h));
    }
    Ok(hits)
}

fn highlight_field(
    ctx: &ShardCtx<'_>,
    st: &SegState,
    row: u32,
    f: &FieldDef,
    req: &SearchReq,
    hl: &Highlight,
    opts: &J,
) -> EsResult<Option<Vec<String>>> {
    if !f.ty.is_text() && !matches!(f.ty, FType::Keyword { .. }) {
        return Ok(None);
    }
    let mut terms = Vec::new();
    query::highlight_terms(&req.query, &f.path, ctx, &mut terms)?;
    if terms.is_empty() {
        return Ok(None);
    }
    let Some(vals) = st.seg.text_values(&f.source_path, row)? else {
        return Ok(None);
    };
    let an = match &f.ty {
        FType::Text { analyzer, .. } | FType::SearchAsYouType { analyzer } => ctx.index.analyzers.get(analyzer)?,
        _ => ctx.index.analyzers.get("keyword")?,
    };
    let frag_size = opts
        .get("fragment_size")
        .and_then(|x| x.as_u64())
        .map(|x| x as usize)
        .unwrap_or(hl.fragment_size);
    let nfrags = opts
        .get("number_of_fragments")
        .and_then(|x| x.as_u64())
        .map(|x| x as usize)
        .unwrap_or(hl.fragments);
    // content: values joined via U+2029 (like MULTIVAL_SEP_CHAR in ES), matches in byte offsets
    let mut content = String::new();
    let mut matches: Vec<(usize, usize, String)> = Vec::new();
    let mut value_bounds: Vec<(usize, usize)> = Vec::new();
    for (vi, v) in vals.iter().enumerate() {
        if vi > 0 {
            content.push(MULTIVAL_SEP);
        }
        let base = content.len();
        content.push_str(v);
        value_bounds.push((base, content.len()));
        let toks = crate::text::shingle_for(f.shingle, an.analyze(v));
        for q in &terms {
            if let Some((first, rest)) = q.split_once(query::PHRASE_SEP) {
                let words: Vec<&str> = std::iter::once(first).chain(rest.split(query::PHRASE_SEP)).collect();
                for (i, t) in toks.iter().enumerate() {
                    if t.term != words[0] {
                        continue;
                    }
                    let mut last = t;
                    let mut ok = true;
                    for (k, w) in words.iter().enumerate().skip(1) {
                        match toks[i..].iter().find(|x| x.pos == t.pos + k as u32 && x.term == *w) {
                            Some(x) => last = x,
                            None => {
                                ok = false;
                                break;
                            }
                        }
                    }
                    if ok {
                        matches.push((base + t.start, base + last.end, q.clone()));
                    }
                }
            } else {
                for t in &toks {
                    let hit = match q.strip_suffix('*') {
                        Some(p) => t.term.starts_with(p),
                        None => *q == t.term,
                    };
                    if hit {
                        matches.push((base + t.start, base + t.end, q.clone()));
                    }
                }
            }
        }
    }
    if matches.is_empty() {
        return Ok(None);
    }
    // overlapping matches merge into one (weight matches)
    matches.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
    let mut merged: Vec<(usize, usize, String)> = Vec::new();
    for m in matches {
        match merged.last_mut() {
            Some(l) if m.0 < l.1 => l.1 = l.1.max(m.1),
            _ => merged.push(m),
        }
    }
    let passages: Vec<(usize, usize, Vec<(usize, usize)>)> = if nfrags == 0 {
        // without fragmentation: each value whole
        value_bounds
            .iter()
            .filter_map(|&(s0, e0)| {
                let ms: Vec<(usize, usize)> = merged
                    .iter()
                    .filter(|m| m.0 >= s0 && m.1 <= e0)
                    .map(|m| (m.0, m.1))
                    .collect();
                (!ms.is_empty()).then_some((s0, e0, ms))
            })
            .collect()
    } else {
        unified_passages(&content, &merged, frag_size, nfrags)
    };
    let mut out = Vec::new();
    for (ps, pe, ms) in passages {
        let mut sn = String::new();
        let mut pos = ps;
        for (a, b) in ms {
            let (a, b) = (a.max(pos), b.min(pe));
            if a >= b {
                continue;
            }
            sn.push_str(&content[pos..a]);
            sn.push_str(&hl.pre);
            sn.push_str(&content[a..b]);
            sn.push_str(&hl.post);
            pos = b;
        }
        if pos < pe {
            sn.push_str(&content[pos..pe]);
        }
        // String.trim() in Java: characters <= U+0020 are removed
        let t = sn.trim_matches(|c: char| c <= ' ' || c == MULTIVAL_SEP);
        if !t.is_empty() {
            out.push(t.to_string());
        }
    }
    Ok((!out.is_empty()).then_some(out))
}

const MULTIVAL_SEP: char = '\u{2029}';

/// Boundaries for BreakIterator: positions in UTF-16 units (as in Java), converted back to bytes.
struct Units {
    /// byte offset of each character and its class
    chars: Vec<(usize, char)>,
    /// utf16 position of the start of each character (+ the end)
    u16pos: Vec<usize>,
    len_bytes: usize,
}

impl Units {
    fn new(s: &str) -> Units {
        let chars: Vec<(usize, char)> = s.char_indices().collect();
        let mut u16pos = Vec::with_capacity(chars.len() + 1);
        let mut p = 0;
        for (_, c) in &chars {
            u16pos.push(p);
            p += c.len_utf16();
        }
        u16pos.push(p);
        Units {
            chars,
            u16pos,
            len_bytes: s.len(),
        }
    }
    fn len(&self) -> usize {
        *self.u16pos.last().unwrap_or(&0)
    }
    fn to_u16(&self, byte: usize) -> usize {
        let i = self.chars.partition_point(|(b, _)| *b < byte);
        self.u16pos[i]
    }
    fn to_byte(&self, u: usize) -> usize {
        let i = self.u16pos.partition_point(|p| *p < u);
        self.chars.get(i).map_or(self.len_bytes, |c| c.0)
    }
}

/// Sentence boundaries (approximation of java.text.BreakIterator.getSentenceInstance for ROOT):
/// after [.!?。！？] and the following spaces, and also around the value separator.
fn sentence_bounds(u: &Units) -> Vec<usize> {
    let mut b = vec![0];
    let n = u.chars.len();
    let mut i = 0;
    while i < n {
        let c = u.chars[i].1;
        if c == MULTIVAL_SEP {
            b.push(u.u16pos[i]);
            b.push(u.u16pos[i + 1]);
        } else if matches!(c, '.' | '!' | '?' | '。' | '！' | '？') {
            let mut j = i + 1;
            while j < n && matches!(u.chars[j].1, '"' | '\'' | ')' | ']' | '”' | '’') {
                j += 1;
            }
            if j == n || u.chars[j].1.is_whitespace() {
                while j < n && u.chars[j].1.is_whitespace() && u.chars[j].1 != MULTIVAL_SEP {
                    j += 1;
                }
                b.push(u.u16pos[j]);
                i = j;
                continue;
            }
        }
        i += 1;
    }
    b.push(u.len());
    b.sort_unstable();
    b.dedup();
    b
}

/// Word boundaries (approximation of getWordInstance): change of the class "letters/digits", "spaces", other characters — one at a time.
fn word_bounds(u: &Units) -> Vec<usize> {
    let class = |c: char| -> u8 {
        use unicode_general_category::{get_general_category as gc, GeneralCategory as G};
        if c.is_alphanumeric() || matches!(gc(c), G::NonspacingMark | G::SpacingMark | G::EnclosingMark) {
            0
        } else if c.is_whitespace() && c != MULTIVAL_SEP {
            1
        } else {
            2
        }
    };
    let mut b = vec![0];
    for i in 1..u.chars.len() {
        let (a, c) = (class(u.chars[i - 1].1), class(u.chars[i].1));
        if a != c || a == 2 {
            b.push(u.u16pos[i]);
        }
    }
    b.push(u.len());
    b.dedup();
    b
}

fn preceding(b: &[usize], off: usize) -> usize {
    let i = b.partition_point(|x| *x < off);
    if i == 0 {
        0
    } else {
        b[i - 1]
    }
}
fn following(b: &[usize], off: usize, len: usize) -> usize {
    let i = b.partition_point(|x| *x <= off);
    b.get(i).copied().unwrap_or(len)
}

/// ES BoundedBreakIteratorScanner (boundary_scanner = sentence): sentence window trimmed by words to fragment_size.
struct Bounded<'a> {
    sent: &'a [usize],
    word: &'a [usize],
    len: usize,
    max: usize,
    win_start: usize,
    win_end: usize,
    inner_start: usize,
    inner_end: usize,
    started: bool,
}

impl Bounded<'_> {
    fn preceding(&mut self, offset: usize) -> usize {
        if self.started && offset > self.win_start && offset < self.win_end {
            self.inner_start = self.inner_end;
            self.inner_end = self.win_end;
        } else {
            self.win_start = preceding(self.sent, offset);
            self.inner_start = self.win_start;
            self.win_end = following(self.sent, offset.saturating_sub(1), self.len);
            self.inner_end = self.win_end;
            self.started = true;
        }
        if self.inner_end - self.inner_start > self.max {
            if offset > self.inner_start + self.max {
                self.inner_start = self.inner_start.max(preceding(self.word, offset - self.max));
            }
            let remaining = self.max.saturating_sub(offset - self.inner_start);
            if offset + remaining < self.win_end {
                self.inner_end = following(self.word, offset + remaining, self.len);
            }
        }
        self.inner_start
    }
    fn following(&self) -> usize {
        self.inner_end
    }
}

/// UnifiedHighlighter passages (Lucene FieldHighlighter + PassageScorer, k1 = 1.2, b = 0.75, pivot = 87):
/// best `n` by score, then by order in the text. Returns (start, end, matches) in bytes.
fn unified_passages(
    content: &str,
    matches: &[(usize, usize, String)],
    max_len: usize,
    n: usize,
) -> Vec<(usize, usize, Vec<(usize, usize)>)> {
    let u = Units::new(content);
    let len = u.len();
    let sent = sentence_bounds(&u);
    let word = word_bounds(&u);
    let mut sc = Bounded {
        sent: &sent,
        word: &word,
        len,
        max: max_len,
        win_start: 0,
        win_end: 0,
        inner_start: 0,
        inner_end: 0,
        started: false,
    };
    let (k1, b, pivot) = (1.2f32, 0.75f32, 87f32);
    let score = |ps: usize, pe: usize, ms: &[(usize, usize, &str)]| -> f32 {
        let mut freq: Vec<(&str, u32)> = Vec::new();
        for m in ms {
            match freq.iter_mut().find(|x| x.0 == m.2) {
                Some(x) => x.1 += 1,
                None => freq.push((m.2, 1)),
            }
        }
        let plen = (pe - ps) as f32;
        let num_docs = 1.0 + len as f32 / pivot;
        let mut s = 0f32;
        for (_, f) in &freq {
            let norm = k1 * ((1.0 - b) + b * (plen / pivot));
            let tf = *f as f32 / (*f as f32 + norm);
            // freq in the document = 1 (OffsetsEnum.OfMatchesIterator)
            let w = (k1 + 1.0) * ((1.0 + (num_docs as f64 + 0.5) / 1.5).ln() as f32);
            s += tf * w;
        }
        s * (1.0 + 1.0 / ((pivot + ps as f32) as f64).ln() as f32)
    };
    // (score, start, end, matches)
    let mut done: Vec<(f32, usize, usize, Vec<(usize, usize, &str)>)> = Vec::new();
    let mut cur: Option<(usize, usize, Vec<(usize, usize, &str)>)> = None;
    let mut last_end = 0usize;
    macro_rules! finish {
        () => {
            if let Some((ps, pe, ms)) = cur.take() {
                let s = score(ps, pe, &ms);
                done.push((s, ps, pe, ms));
            }
        };
    }
    for (bs, be, term) in matches {
        let (start, end) = (u.to_u16(*bs), u.to_u16(*be));
        if start < len && end > len {
            continue;
        }
        let need_new = cur.as_ref().is_none_or(|c| start >= c.1);
        if need_new {
            finish!();
            if start >= len {
                break;
            }
            let center = start + (end - start) / 2;
            let ps = start.min(sc.preceding((start + 1).max(center)).max(last_end));
            last_end = end.max(sc.following().min(len));
            cur = Some((ps, last_end, Vec::new()));
        }
        if let Some(c) = cur.as_mut() {
            c.2.push((start, end, term.as_str()));
        }
    }
    finish!();
    // Lucene queue: with an equal score the earlier passage is evicted
    done.sort_by(|a, b| {
        b.0.partial_cmp(&a.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(b.1.cmp(&a.1))
    });
    done.truncate(n);
    done.sort_by_key(|p| p.1);
    done.into_iter()
        .map(|(_, ps, pe, ms)| {
            (
                u.to_byte(ps),
                u.to_byte(pe),
                ms.into_iter().map(|(a, b, _)| (u.to_byte(a), u.to_byte(b))).collect(),
            )
        })
        .collect()
}
