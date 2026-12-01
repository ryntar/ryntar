//! Поиск: разбор тела `_search`, выполнение по шардам (параллельно), сортировка с семантикой ES,
//! пагинация (from/size, search_after), выборка `_source`, подсветка, подсчёт total, агрегации.
use crate::aggs;
use crate::error::{EsError, EsResult};
use crate::index::{Dv, Index, SegState, ShardSnapshot};
use crate::mapping::{FType, FieldDef};
use crate::query::{self, ShardCtx, Q};
use rayon::prelude::*;
use serde_json::{json, Map, Value as J};
use std::cmp::Ordering;
use std::sync::Arc;

/// Цель поиска: шард конкретного индекса в зафиксированном снимке.
#[derive(Clone)]
pub struct Target {
    pub index: Arc<Index>,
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

#[derive(Clone, Debug, PartialEq)]
pub enum SK {
    F(f64),
    I(i64),
    S(Option<Arc<str>>),
    Score(f32),
}

#[derive(Clone)]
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
    Filter { includes: Vec<String>, excludes: Vec<String> },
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
    pub track_total: Option<u64>, // None — не считать; Some(u64::MAX) — точно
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
                    if !matches!(k.as_str(), "order" | "missing" | "unmapped_type" | "format" | "numeric_type") {
                        return Err(EsError::unsupported(format!("sort option [{k}]")));
                    }
                }
            }
            Some(_) => return Err(EsError::parsing("[sort] malformed")),
            None => {}
        }
        Ok(SortSpec { field, desc, missing_first, missing_value })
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
        Some(J::String(_)) | Some(J::Array(_)) => SourceFilter::Filter { includes: list(v), excludes: vec![] },
        Some(J::Object(m)) => SourceFilter::Filter { includes: list(m.get("includes").or(m.get("include"))), excludes: list(m.get("excludes").or(m.get("exclude"))) },
        Some(_) => return Err(EsError::parsing("[_source] malformed")),
    })
}

impl SearchReq {
    pub fn parse(body: &J, params: &[(String, String)]) -> EsResult<SearchReq> {
        let empty = J::Object(Map::new());
        let body = if body.is_null() { &empty } else { body };
        let o = body.as_object().ok_or_else(|| EsError::parsing("request body must be an object"))?;
        for k in o.keys() {
            if !matches!(
                k.as_str(),
                "query" | "from" | "size" | "sort" | "_source" | "track_total_hits" | "search_after" | "highlight" | "aggs" | "aggregations" | "pit" | "track_scores" | "post_filter" | "timeout" | "stored_fields" | "version" | "seq_no_primary_term" | "explain" | "min_score" | "terminate_after"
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
                (Some(J::Number(n)), _) => n.as_i64().filter(|x| *x >= 0).map(|x| x as usize).ok_or_else(|| EsError::illegal(format!("[{k}] parameter cannot be negative, found [{n}]"))),
                (Some(J::String(s)), _) => s.parse().map_err(|_| EsError::illegal(format!("failed to parse [{k}]"))),
                (None, Some(s)) => s.parse().map_err(|_| EsError::illegal(format!("failed to parse [{k}]"))),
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
                let tag = |k: &str, d: &str| h.get(k).and_then(|x| x.as_array()).and_then(|a| a.first()).and_then(|x| x.as_str()).unwrap_or(d).to_string();
                let fields: Vec<(String, J)> = match h.get("fields") {
                    Some(J::Object(m)) => m.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                    Some(J::Array(a)) => a.iter().filter_map(|x| x.as_object()).flat_map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone()))).collect(),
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
        !self.explicit_sort || self.track_scores || self.sort.iter().any(|s| matches!(s.field, SortField::Score))
    }
}

fn cmp_f64(a: f64, b: f64) -> Ordering {
    a.partial_cmp(&b).unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()))
}

/// Сравнение ключей сортировки по спецификации (с учётом порядка и места отсутствующих значений).
pub fn cmp_keys(specs: &[SortSpec], a: &[SK], b: &[SK]) -> Ordering {
    for (i, s) in specs.iter().enumerate() {
        let o = match (&a[i], &b[i]) {
            (SK::F(x), SK::F(y)) => cmp_f64(*x, *y),
            (SK::I(x), SK::I(y)) => x.cmp(y),
            (SK::Score(x), SK::Score(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
            (SK::S(x), SK::S(y)) => match (x, y) {
                (Some(x), Some(y)) => x.as_bytes().cmp(y.as_bytes()),
                (None, None) => Ordering::Equal,
                // отсутствующие: _last по умолчанию независимо от порядка
                (None, Some(_)) => return if s.missing_first { Ordering::Less } else { Ordering::Greater },
                (Some(_), None) => return if s.missing_first { Ordering::Greater } else { Ordering::Less },
            },
            // разные типы (поле по-разному отображено в индексах): числа раньше строк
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

/// Значение «отсутствует» для числовых полей, как в ES.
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
    // _last при asc → максимум; при desc → минимум; _first — наоборот
    let high = s.missing_first == s.desc;
    Ok(if is_long {
        SK::I(if high { i64::MAX } else { i64::MIN })
    } else {
        SK::F(if high { f64::INFINITY } else { f64::NEG_INFINITY })
    })
}

/// Источник ключа сортировки на сегменте.
enum KeySrc {
    Score,
    Doc,
    ShardDoc,
    F(Arc<Dv>, SK),
    I(Arc<Dv>, SK),
    S(Arc<Dv>, Option<Arc<str>>, Vec<Option<Arc<str>>>),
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
                            let dict = match &*dv {
                                Dv::K { dict, .. } => dict.iter().map(|x| Some(Arc::from(&**x))).collect(),
                                _ => vec![],
                            };
                            KeySrc::S(dv, m, dict)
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

fn make_keys(srcs: &[KeySrc], row: u32, score: f32, doc: i64, shard_doc: i64) -> Vec<SK> {
    srcs.iter()
        .map(|k| match k {
            KeySrc::Score => SK::Score(score),
            KeySrc::Doc => SK::I(doc),
            KeySrc::ShardDoc => SK::I(shard_doc),
            KeySrc::F(dv, m) => dv.f64(row as usize).map(SK::F).unwrap_or_else(|| m.clone()),
            KeySrc::I(dv, m) => dv.i64(row as usize).map(SK::I).unwrap_or_else(|| m.clone()),
            KeySrc::S(dv, m, dict) => SK::S(dv.code(row as usize).and_then(|c| dict.get(c as usize).cloned().flatten()).or_else(|| m.clone())),
            KeySrc::Missing(m) => m.clone(),
        })
        .collect()
}

/// Значения search_after → ключи (по типам спецификации).
fn after_keys(specs: &[SortSpec], vals: &[J]) -> EsResult<Vec<SK>> {
    if vals.len() != specs.len() {
        return Err(EsError::illegal(format!("search_after has {} value(s) but sort has {}.", vals.len(), specs.len())));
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
    // числовой ключ search_after может прийти целым, а поле — double (и наоборот)
    match (a, k) {
        (SK::I(x), SK::F(_)) => SK::F(*x as f64),
        (SK::F(x), SK::I(_)) => SK::I(*x as i64),
        _ => a.clone(),
    }
}

pub struct ShardResult {
    pub total: u64,
    pub cands: Vec<Cand>,
    pub aggs: Option<aggs::ShardAggs>,
    pub max_score: f32,
}

/// Выполнить запрос на одном шарде.
pub fn run_shard(t: &Target, shard_idx: usize, req: &SearchReq, specs: &[SortSpec], k: usize, after: Option<&Vec<SK>>) -> EsResult<ShardResult> {
    let mapping = t.index.mapping();
    let need_scores = req.needs_scores();
    let ctx = ShardCtx { index: &t.index, snap: &t.snap, mapping: &mapping, scores: need_scores };
    let mut total = 0u64;
    let mut cands: Vec<Cand> = Vec::new();
    let mut max_score = f32::NEG_INFINITY;
    let mut agg = match &req.aggs {
        Some(a) => Some(aggs::ShardAggs::new(a, &ctx)?),
        None => None,
    };
    let mut doc_base = 0i64;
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
            for row in &docs {
                let score = res.scores.as_ref().map_or(f32::NAN, |s| s[row as usize]);
                if score > max_score {
                    max_score = score;
                }
                let doc = doc_base + row as i64;
                let keys = make_keys(&srcs, row, score, doc, ((shard_idx as i64) << 32) | doc);
                if let Some(a) = after {
                    let a2: Vec<SK> = a.iter().zip(&keys).map(|(x, k)| normalize_after(x, k)).collect();
                    if cmp_keys(specs, &keys, &a2) != Ordering::Greater {
                        continue;
                    }
                }
                cands.push(Cand { keys, shard_idx, seg: si, row, score, doc });
            }
            // держим только лучшие k
            if cands.len() > 4 * k + 1024 {
                trim(&mut cands, specs, k);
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
    Ok(ShardResult { total, cands, aggs: agg, max_score })
}

fn cand_cmp(specs: &[SortSpec], a: &Cand, b: &Cand) -> Ordering {
    cmp_keys(specs, &a.keys, &b.keys).then(a.shard_idx.cmp(&b.shard_idx)).then(a.doc.cmp(&b.doc))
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

/// Фильтрация `_source` по маскам includes/excludes.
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
        let p = if prefix.is_empty() { k.clone() } else { format!("{prefix}.{k}") };
        if exc.iter().any(|e| crate::util::wildcard(e, &p)) {
            continue;
        }
        let full = inc.is_empty() || inc.iter().any(|i| crate::util::wildcard(i, &p) || p.starts_with(&format!("{i}.")));
        let deeper = inc.iter().any(|i| i.starts_with(&format!("{p}.")) || (i.contains('*') && crate::util::wildcard(i, &format!("{p}.x"))));
        if full {
            let y = if x.is_object() { filter_obj(x, &p, &[], exc) } else { x.clone() };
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
        SK::F(x) if x.is_infinite() => J::String(if *x > 0.0 { "Infinity".into() } else { "-Infinity".into() }),
        SK::F(x) if x.is_nan() => J::String("NaN".into()),
        SK::F(x) => json!(x),
        SK::I(x) => json!(x),
        SK::S(Some(s)) => J::String(s.to_string()),
        SK::S(None) => J::Null,
        SK::Score(s) => score_json(*s),
    }
}

/// Оценка как в ES: float32, напечатанный кратчайшим представлением float.
pub fn score_json(s: f32) -> J {
    if s.is_nan() {
        return J::Null;
    }
    let txt = format!("{s}");
    serde_json::from_str(&txt).unwrap_or(J::Null)
}

/// Полный поиск по целям. Возвращает тело ответа (без took).
pub fn search(targets: &[Target], req: &SearchReq, pool: &rayon::ThreadPool) -> EsResult<(J, Vec<Cand>)> {
    let mut specs = req.sort.clone();
    if specs.is_empty() {
        specs.push(SortSpec { field: SortField::Score, desc: true, missing_first: false, missing_value: None });
    }
    let k = req.from + req.size;
    let after = req.search_after.as_ref().map(|a| after_keys(&specs, a)).transpose()?;
    let results: Vec<EsResult<ShardResult>> = pool.install(|| targets.par_iter().enumerate().map(|(i, t)| run_shard(t, i, req, &specs, k, after.as_ref())).collect());
    let mut total = 0u64;
    let mut all: Vec<Cand> = Vec::new();
    let mut shard_aggs = Vec::new();
    let mut max_score = f32::NEG_INFINITY;
    for r in results {
        let r = r?;
        total += r.total;
        max_score = max_score.max(r.max_score);
        all.extend(r.cands);
        if let Some(a) = r.aggs {
            shard_aggs.push(a);
        }
    }
    all.sort_by(|a, b| cand_cmp(&specs, a, b));
    let page: Vec<Cand> = all.into_iter().skip(req.from).take(req.size).collect();
    let hits = fetch(targets, &page, req, &specs)?;
    let mut hits_obj = Map::new();
    if let Some(cap) = req.track_total {
        let (v, rel) = if total > cap { (cap, "gte") } else { (total, "eq") };
        hits_obj.insert("total".into(), json!({"value": v, "relation": rel}));
    }
    // при size = 0 ES не собирает top docs, и max_score = null
    let show_max = req.size > 0 && (!req.explicit_sort || req.track_scores);
    hits_obj.insert("max_score".into(), if show_max && max_score.is_finite() { score_json(max_score) } else { J::Null });
    hits_obj.insert("hits".into(), J::Array(hits));
    let mut out = Map::new();
    out.insert("timed_out".into(), J::Bool(false));
    out.insert("_shards".into(), json!({"total": targets.len(), "successful": targets.len(), "skipped": 0, "failed": 0}));
    out.insert("hits".into(), J::Object(hits_obj));
    if let Some(a) = &req.aggs {
        out.insert("aggregations".into(), aggs::reduce(a, shard_aggs)?);
    }
    Ok((J::Object(out), page))
}

/// Фаза выборки: `_source`, сортировочные значения, подсветка.
pub fn fetch(targets: &[Target], page: &[Cand], req: &SearchReq, specs: &[SortSpec]) -> EsResult<Vec<J>> {
    let mut hits = Vec::with_capacity(page.len());
    for c in page {
        let t = &targets[c.shard_idx];
        let st = &t.snap.segs[c.seg];
        let mut h = Map::new();
        h.insert("_index".into(), J::String(t.index.name.clone()));
        h.insert("_id".into(), J::String(st.seg.ids[c.row as usize].to_string()));
        let scored = !req.explicit_sort || req.track_scores || specs.iter().any(|s| matches!(s.field, SortField::Score));
        h.insert("_score".into(), if scored { score_json(c.score) } else { J::Null });
        if let Some(ig) = st.seg.ignored.get(&c.row) {
            h.insert("_ignored".into(), json!(ig));
        }
        let need_src = !matches!(req.source, SourceFilter::None) || req.highlight.is_some();
        if need_src {
            let raw = st.seg.source(c.row)?;
            match &req.source {
                SourceFilter::All => {
                    let rv: Box<serde_json::value::RawValue> = serde_json::from_slice::<Box<serde_json::value::RawValue>>(&raw).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                    h.insert("_source".into(), serde_json::to_value(rv).unwrap_or(J::Null));
                }
                SourceFilter::None => {}
                f => {
                    let src: J = serde_json::from_slice(&raw).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                    if let Some(x) = filter_source(&src, f) {
                        h.insert("_source".into(), x);
                    }
                }
            }
        }
        if let Some(hl) = &req.highlight {
            let mapping = t.index.mapping();
            let ctx = ShardCtx { index: &t.index, snap: &t.snap, mapping: &mapping, scores: false };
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

fn highlight_field(ctx: &ShardCtx<'_>, st: &SegState, row: u32, f: &FieldDef, req: &SearchReq, hl: &Highlight, opts: &J) -> EsResult<Option<Vec<String>>> {
    if !f.ty.is_text() && !matches!(f.ty, FType::Keyword { .. }) {
        return Ok(None);
    }
    let mut terms = Vec::new();
    query::highlight_terms(&req.query, &f.path, ctx, &mut terms)?;
    if terms.is_empty() {
        return Ok(None);
    }
    let Some(vals) = st.seg.text_values(&f.source_path, row)? else { return Ok(None) };
    let an = match &f.ty {
        FType::Text { analyzer, .. } | FType::SearchAsYouType { analyzer } => ctx.index.analyzers.get(analyzer)?,
        _ => ctx.index.analyzers.get("keyword")?,
    };
    let frag_size = opts.get("fragment_size").and_then(|x| x.as_u64()).map(|x| x as usize).unwrap_or(hl.fragment_size);
    let nfrags = opts.get("number_of_fragments").and_then(|x| x.as_u64()).map(|x| x as usize).unwrap_or(hl.fragments);
    let mut out = Vec::new();
    for v in &vals {
        let toks = crate::text::shingle_for(f.shingle, an.analyze(v));
        let mut spans: Vec<(usize, usize)> = toks
            .iter()
            .filter(|t| terms.iter().any(|q| match q.strip_suffix('*') {
                Some(p) => t.term.starts_with(p),
                None => *q == t.term,
            }))
            .map(|t| (t.start, t.end))
            .collect();
        if spans.is_empty() {
            continue;
        }
        spans.sort();
        // фрагмент: весь текст, если короче fragment_size (или number_of_fragments = 0); иначе окно вокруг совпадений
        let (fs, fe) = if nfrags == 0 || v.chars().count() <= frag_size { (0, v.len()) } else { fragment_window(v, &spans, frag_size) };
        let mut s = String::new();
        let mut pos = fs;
        let mut i = 0;
        while i < spans.len() {
            let (start, mut end) = spans[i];
            if start < fs || start >= fe {
                i += 1;
                continue;
            }
            while i + 1 < spans.len() && spans[i + 1].0 < end {
                i += 1;
                end = end.max(spans[i].1);
            }
            let end = end.min(fe);
            if start > pos {
                s.push_str(&v[pos..start]);
            }
            if end > pos.max(start) {
                s.push_str(&hl.pre);
                s.push_str(&v[pos.max(start)..end]);
                s.push_str(&hl.post);
                pos = end;
            }
            i += 1;
        }
        if pos < fe {
            s.push_str(&v[pos..fe]);
        }
        out.push(s);
        if nfrags > 0 && out.len() >= nfrags {
            break;
        }
    }
    Ok((!out.is_empty()).then_some(out))
}

/// Окно фрагмента вокруг первого совпадения, по границам слов (приближение BoundedBreakIterator).
fn fragment_window(v: &str, spans: &[(usize, usize)], size: usize) -> (usize, usize) {
    let start = 0usize.max(spans[0].0.saturating_sub(0));
    let start = v[..start].rfind(char::is_whitespace).map(|i| i + 1).unwrap_or(0);
    let mut end = start;
    let mut n = 0;
    for (i, c) in v[start..].char_indices() {
        if n >= size && c.is_whitespace() {
            end = start + i;
            break;
        }
        n += 1;
        end = start + i + c.len_utf8();
    }
    (start, end)
}
