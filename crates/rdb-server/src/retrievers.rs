//! The `retriever` section of a search.
//!
//! `standard` and `knn` are other spellings of the plain search and are rewritten to it. The retrievers over others
//! (`rrf`, `rescorer`, `random_reranker`) first find the best documents of each inner one, over all shards, and rank
//! them; the search proper then returns these documents with their new scores, while the total and the aggregations
//! cover everything the inner retrievers match.
use crate::error::{EsError, EsResult};
use crate::query::Q;
use crate::search::{Cand, SearchReq, ShardExec};
use rdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;

const DEFAULT_WINDOW: usize = 10;
/// the default of `index.max_result_window`
const MAX_WINDOW: usize = 10_000;

#[derive(Clone, Debug)]
enum Kind {
    /// reciprocal rank fusion: a document scores the sum of `weight / (constant + rank)`
    Rrf { constant: u32, weights: Vec<f32> },
    /// scores out of a random generator (`seed` plus the number of the document)
    Random { seed: Option<i64> },
    /// the inner retriever, rescored (its request has the rescorers)
    Rescorer,
}

/// A retriever over others.
#[derive(Clone, Debug)]
pub struct Compound {
    kind: Kind,
    /// the searches of the inner retrievers
    inner: Vec<SearchReq>,
    pub window: usize,
    /// what a document has to score in the end
    min_score: Option<f32>,
    name: Option<String>,
}

/// What an inner retriever found: its documents, best first, and the query of everything it matches.
struct Found {
    page: Vec<Cand>,
    all: Q,
}

fn only_retriever(r: &J) -> EsResult<(&str, &J)> {
    let o = r
        .as_object()
        .ok_or_else(|| EsError::x_content("[retriever] must be an object with one retriever"))?;
    let mut it = o.iter();
    let Some((kind, body)) = it.next() else {
        return Err(EsError::parsing("retriever malformed, empty clause found"));
    };
    if it.next().is_some() {
        return Err(EsError::parsing(format!(
            "[{kind}] malformed retriever, expected [END_OBJECT] but found [FIELD_NAME]"
        )));
    }
    Ok((kind, body))
}

fn object<'v>(kind: &str, body: &'v J) -> EsResult<&'v Map<String, J>> {
    body.as_object()
        .ok_or_else(|| EsError::x_content(format!("[{kind}] retriever must be an object")))
}

fn known(kind: &str, body: &Map<String, J>, keys: &[&str]) -> EsResult<()> {
    match body.keys().find(|k| !keys.contains(&k.as_str())) {
        Some(k) => Err(EsError::x_content(format!("[{{pos}}] [{kind}] unknown field [{k}]")).at_value(k)),
        None => Ok(()),
    }
}

/// The request with a `standard` or `knn` retriever as the sections it stands for; `None` when there is nothing
/// to replace.
pub fn expand(request: &Map<String, J>) -> EsResult<Option<Map<String, J>>> {
    let Some(r) = request.get("retriever") else {
        return Ok(None);
    };
    for other in [
        "query",
        "knn",
        "search_after",
        "terminate_after",
        "sort",
        "rescore",
        "min_score",
    ] {
        // (an inner search of a `rescorer` has both: see `compound`)
        if request.contains_key(other) {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                format!("Validation Failed: 1: cannot specify [retriever] and [{other}];"),
            ));
        }
    }
    let (kind, body) = only_retriever(r)?;
    let mut out = request.clone();
    match kind {
        "standard" => {
            let body = object(kind, body)?;
            known(
                kind,
                body,
                &[
                    "query",
                    "filter",
                    "search_after",
                    "terminate_after",
                    "sort",
                    "min_score",
                    "collapse",
                    "_name",
                ],
            )?;
            let mut query = body.get("query").cloned().unwrap_or(json!({"match_all": {}}));
            if let Some(f) = body.get("filter") {
                query = json!({"bool": {"must": [query], "filter": f}});
            }
            if let Some(n) = body.get("_name") {
                query = json!({"bool": {"must": [query], "_name": n}});
            }
            out.insert("query".into(), query);
            for k in ["search_after", "terminate_after", "sort", "min_score", "collapse"] {
                if let Some(v) = body.get(k) {
                    out.insert(k.into(), v.clone());
                }
            }
        }
        "knn" => {
            let mut body = object(kind, body)?.clone();
            if body.contains_key("inner_hits") {
                return Err(EsError::x_content("[1:1] [knn] unknown field [inner_hits]"));
            }
            if let Some(m) = body.shift_remove("min_score") {
                out.insert("min_score".into(), m);
            }
            out.insert("knn".into(), J::Object(body));
        }
        _ => return Ok(None),
    }
    out.shift_remove("retriever");
    Ok(Some(out))
}

/// Adds filters to the ones an inner retriever has.
fn narrow(retriever: &mut J, filters: &[J]) {
    if filters.is_empty() {
        return;
    }
    let bodies = retriever.as_object_mut().into_iter().flat_map(|o| o.values_mut());
    for body in bodies.filter_map(|b| b.as_object_mut()) {
        let mut all = filter_list(body.get("filter"));
        all.extend_from_slice(filters);
        body.insert("filter".into(), J::Array(all));
    }
}

fn filter_list(f: Option<&J>) -> Vec<J> {
    match f {
        None | Some(J::Null) => vec![],
        Some(J::Array(l)) => l.clone(),
        Some(one) => vec![one.clone()],
    }
}

/// The retriever over others a request has, once [`expand`] has left it in place.
pub fn compound(request: &Map<String, J>, params: &[(String, String)]) -> EsResult<Option<Arc<Compound>>> {
    let Some(r) = request.get("retriever") else {
        return Ok(None);
    };
    let (kind, body) = only_retriever(r)?;
    match kind {
        "rrf" | "random_reranker" | "rescorer" => {}
        "text_similarity_reranker" | "linear" | "pinned" | "rule" | "diversify" => {
            return Err(EsError::unsupported(format!("retriever [{kind}]")))
        }
        _ => return Err(EsError::parsing(format!("unknown retriever [{kind}]")).at_value(kind)),
    }
    let body = object(kind, body)?;
    let int = |k: &str, default: i64| -> EsResult<i64> {
        match body.get(k) {
            None => Ok(default),
            Some(v) => v
                .as_i64()
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                .ok_or_else(|| {
                    EsError::x_content(format!("[{{pos}}] [{kind}] failed to parse field [{k}]")).at_value(k)
                }),
        }
    };
    let filters = filter_list(body.get("filter"));
    let mut window = int("rank_window_size", DEFAULT_WINDOW as i64)?;
    let mut rescore = None;
    let mut retrievers: Vec<J> = Vec::new();
    let parsed = match kind {
        "rrf" => {
            if let Some(k) = ["fields", "query", "min_score"].iter().find(|k| body.contains_key(**k)) {
                return Err(EsError::unsupported(format!("[{k}] of an [rrf] retriever")));
            }
            known(
                kind,
                body,
                &["retrievers", "rank_constant", "rank_window_size", "filter", "_name"],
            )?;
            let constant = int("rank_constant", 60)?;
            if constant < 1 {
                return Err(EsError::illegal(
                    "[rank_constant] must be greater or equal to [1] for [rrf]",
                ));
            }
            let list = body
                .get("retrievers")
                .and_then(|l| l.as_array())
                .filter(|l| !l.is_empty())
                .ok_or_else(|| EsError::illegal("[rrf] retriever requires a list of [retrievers]"))?;
            let mut weights = Vec::with_capacity(list.len());
            for one in list {
                // (`{"retriever": .., "weight": ..}`, or the retriever itself)
                let (r, w) = match one.get("retriever") {
                    Some(r) => (r, one.get("weight").map_or(Some(1.0), |w| w.as_f64())),
                    None => (one, Some(1.0)),
                };
                let w = w
                    .filter(|w| *w >= 0.0)
                    .ok_or_else(|| EsError::illegal("[weight] must be non-negative"))?;
                if (w as f32).is_infinite() {
                    return Err(EsError::illegal("[weight] must be a finite float"));
                }
                weights.push(w as f32);
                retrievers.push(r.clone());
            }
            Kind::Rrf {
                constant: constant.min(u32::MAX as i64) as u32,
                weights,
            }
        }
        _ => {
            let inner = body
                .get("retriever")
                .ok_or_else(|| EsError::illegal("Required [retriever]"))?;
            retrievers.push(inner.clone());
            if kind == "rescorer" {
                known(kind, body, &["retriever", "rescore", "filter", "min_score", "_name"])?;
                let r = body
                    .get("rescore")
                    .ok_or_else(|| EsError::illegal("Required [rescore]"))?;
                // the largest window of the rescorers is what is kept
                window = match r {
                    J::Array(l) => l.iter().collect(),
                    one => vec![one],
                }
                .iter()
                .map(|r| {
                    r.get("window_size")
                        .and_then(|w| w.as_i64())
                        .unwrap_or(DEFAULT_WINDOW as i64)
                })
                .max()
                .unwrap_or(DEFAULT_WINDOW as i64);
                rescore = Some(r.clone());
                Kind::Rescorer
            } else {
                known(
                    kind,
                    body,
                    &["retriever", "field", "seed", "rank_window_size", "filter", "_name"],
                )?;
                if !body.contains_key("field") {
                    return Err(EsError::illegal("field is required"));
                }
                Kind::Random {
                    seed: body.contains_key("seed").then(|| int("seed", 0)).transpose()?,
                }
            }
        }
    };
    if window < 1 {
        return Err(EsError::illegal(format!(
            "[rank_window_size] must be greater than or equal to [1], got [{window}]"
        )));
    }
    let window = window as usize;
    if window > MAX_WINDOW {
        return Err(EsError::illegal(format!(
            "Result window is too large, from + size must be less than or equal to: [{}] but was [{window}]",
            MAX_WINDOW
        )));
    }
    let size = match request.get("size") {
        Some(s) => s.as_u64(),
        None => params
            .iter()
            .rev()
            .find(|(k, _)| k == "size")
            .and_then(|(_, v)| v.parse().ok()),
    };
    if let Some(size) = size.filter(|s| *s > window as u64) {
        let (who, what) = match parsed {
            Kind::Rrf { .. } => ("rrf", "rank_window_size"),
            Kind::Random { .. } => ("rank", "rank_window_size"),
            Kind::Rescorer => ("rescorer", "window_size"),
        };
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            format!(
                "Validation Failed: 1: [{who}] requires [{what}: {window}] be greater than or equal to [size: {size}];"
            ),
        ));
    }
    let mut inner = Vec::with_capacity(retrievers.len());
    for mut r in retrievers {
        // (it is copied again when its request is read, at every level)
        let copied: usize = filters.iter().chain([&r]).map(crate::util::json_heap).sum();
        crate::memgov::take(copied, "retriever");
        narrow(&mut r, &filters);
        let mut b = json!({"size": window, "_source": false, "track_total_hits": false, "retriever": r});
        if let Some(rescore) = &rescore {
            let plain = expand(b.as_object().unwrap_or(&Map::new()))?
                .ok_or_else(|| EsError::unsupported("a [rescorer] retriever over a compound one"))?;
            b = J::Object(plain);
            b["rescore"] = rescore.clone();
        }
        // (runtime fields of the request)
        if let Some(cols) = request.get("__runtime_cols") {
            b["__runtime_cols"] = cols.clone();
        }
        let mut req = SearchReq::parse(&b, &[])?;
        req.page_only = true;
        inner.push(req);
    }
    Ok(Some(Arc::new(Compound {
        kind: parsed,
        inner,
        window,
        min_score: match body.get("min_score") {
            None => None,
            Some(m) => Some(
                m.as_f64()
                    .ok_or_else(|| EsError::parsing("[min_score] must be a number"))? as f32,
            ),
        },
        name: body.get("_name").and_then(|n| n.as_str()).map(String::from),
    })))
}

/// `new java.util.Random(seed).nextFloat()`.
fn random_float(seed: i64) -> f32 {
    const MASK: u64 = (1 << 48) - 1;
    let s = (seed as u64 ^ 0x5_DEEC_E66D) & MASK;
    let s = s.wrapping_mul(0x5_DEEC_E66D).wrapping_add(0xB) & MASK;
    (s >> 24) as f32 / (1u32 << 24) as f32
}

fn any_of(mut list: Vec<Q>) -> Q {
    if list.len() == 1 {
        return list.pop().unwrap_or(Q::MatchNone);
    }
    Q::Bool {
        must: vec![],
        filter: vec![],
        should: list,
        must_not: vec![],
        msm: None,
        boost: 1.0,
    }
}

impl Compound {
    /// The documents of the retriever, best first, at most its window.
    fn run(
        &self,
        exec: &dyn ShardExec,
        outer: &SearchReq,
        pool: &rayon::ThreadPool,
        allow_partial: bool,
    ) -> EsResult<Found> {
        let mut found = Vec::with_capacity(self.inner.len());
        for r in &self.inner {
            found.push(match &r.rank {
                Some(c) => c.run(exec, outer, pool, allow_partial)?,
                None => {
                    let mut r = r.clone();
                    r.deadline = outer.deadline;
                    r.until = outer.until;
                    r.passes = outer.passes.clone();
                    r.indices_boost = outer.indices_boost.clone();
                    let (_, page) = crate::search::search_with(exec, &r, pool, allow_partial)?;
                    let all = if r.knn.is_some() || r.min_score.is_some() {
                        Q::KnnDocs(Arc::new(crate::vectors::docs_of(exec, &page)?))
                    } else {
                        r.query.clone()
                    };
                    Found { page, all }
                }
            });
        }
        let (pages, all): (Vec<_>, Vec<_>) = found.into_iter().map(|f| (f.page, f.all)).unzip();
        let mut page = match &self.kind {
            Kind::Rescorer => pages.into_iter().next().unwrap_or_default(),
            Kind::Random { seed } => {
                let seed = seed.unwrap_or_else(|| crate::util::now_ms() as i64);
                let mut page = pages.into_iter().next().unwrap_or_default();
                for c in &mut page {
                    c.score = random_float(seed.wrapping_add(c.doc & 0xffff_ffff));
                }
                page.sort_by(|a, b| b.score.total_cmp(&a.score));
                page
            }
            Kind::Rrf { constant, weights } => fuse(pages, *constant, weights),
        };
        page.truncate(self.window);
        if let Some(m) = self.min_score {
            page.retain(|c| c.score >= m);
            // (what does not score enough is not counted either)
            let all = Q::KnnDocs(Arc::new(crate::vectors::docs_of(exec, &page)?));
            return Ok(Found { page, all });
        }
        Ok(Found { page, all: any_of(all) })
    }
}

/// Reciprocal rank fusion. Of equal scores the document that scores higher in the first list both are in comes
/// first, then the one a list has and the other has not, then the lower shard and document.
fn fuse(pages: Vec<Vec<Cand>>, constant: u32, weights: &[f32]) -> Vec<Cand> {
    let lists = pages.len();
    let mut at: HashMap<(usize, usize, u32), usize> = HashMap::new();
    // the document, its score, and its score in each list
    let mut docs: Vec<(Cand, f32, Vec<Option<f32>>)> = Vec::new();
    for (list, page) in pages.into_iter().enumerate() {
        for (i, c) in page.into_iter().enumerate() {
            let add = weights[list] * (1.0 / (constant as f32 + (i + 1) as f32));
            let own = c.score;
            let n = *at.entry((c.shard_idx, c.seg, c.row)).or_insert_with(|| {
                docs.push((c, 0.0, vec![None; lists]));
                docs.len() - 1
            });
            docs[n].1 += add;
            docs[n].2[list] = Some(own);
        }
    }
    docs.sort_by(|(a, x, xs), (b, y, ys)| {
        use std::cmp::Ordering::*;
        y.total_cmp(x)
            .then_with(|| {
                xs.iter()
                    .zip(ys)
                    .map(|pair| match pair {
                        (Some(x), Some(y)) => y.total_cmp(x),
                        (Some(_), None) => Less,
                        (None, Some(_)) => Greater,
                        (None, None) => Equal,
                    })
                    .find(|o| *o != Equal)
                    .unwrap_or(Equal)
            })
            .then_with(|| (a.shard_idx, a.seg, a.row).cmp(&(b.shard_idx, b.seg, b.row)))
    });
    docs.into_iter()
        .map(|(mut c, score, _)| {
            c.score = score;
            c
        })
        .collect()
}

/// A search with a retriever over others.
#[cold]
#[inline(never)]
pub fn search(
    exec: &dyn ShardExec,
    req: &SearchReq,
    rank: &Compound,
    pool: &rayon::ThreadPool,
    allow_partial: bool,
) -> EsResult<(J, Vec<Cand>)> {
    if !exec.pins_segments() {
        return Err(EsError::unsupported(
            "a retriever over other retrievers in cluster mode",
        ));
    }
    let mut second = req.clone();
    second.passes.get_or_insert_default();
    let Found { page, all } = rank.run(exec, &second, pool, allow_partial)?;
    second.rank = None;
    let mut docs = Q::KnnDocs(Arc::new(crate::vectors::docs_of(exec, &page)?));
    if let Some(name) = &rank.name {
        docs = Q::Named {
            name: name.clone(),
            query: Box::new(docs),
        };
    }
    // the documents out of the window count (with a score of 0) but are not returned
    let counted = req.track_total.is_some() || req.aggs.is_some() || req.highlight.is_some() || req.explain;
    second.query = if counted {
        any_of(vec![
            docs,
            Q::ConstantScore {
                filter: Box::new(all),
                boost: 0.0,
            },
        ])
    } else {
        docs
    };
    if req.from >= page.len() {
        (second.from, second.size) = (0, 0);
    } else {
        second.size = req.size.min(page.len() - req.from);
    }
    let (mut out, cands) = crate::search::search_with(exec, &second, pool, allow_partial)?;
    if matches!(rank.kind, Kind::Random { .. }) {
        let hits = out.pointer_mut("/hits/hits").and_then(|h| h.as_array_mut());
        for (i, (hit, c)) in hits.into_iter().flatten().zip(&cands).enumerate() {
            let Some(o) = hit.as_object_mut() else { continue };
            let mut ranked = Map::new();
            for (k, v) in std::mem::take(o) {
                let score = k == "_score";
                ranked.insert(k, v);
                if score {
                    ranked.insert("_rank".into(), json!(req.from + i + 1));
                }
            }
            let score = ranked.get("_score").cloned().unwrap_or(J::Null);
            ranked.insert(
                "sort".into(),
                json!([score, ((c.shard_idx as i64) << 32) | (c.doc & 0xffff_ffff)]),
            );
            *o = ranked;
        }
    }
    Ok((out, cands))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(row: u32, score: f32) -> Cand {
        Cand {
            keys: vec![],
            shard_idx: 0,
            seg: 0,
            row,
            score,
            doc: row as i64,
        }
    }

    #[test]
    fn ranks_are_fused() {
        // the example of the Elasticsearch documentation: constant 1, lists [1, 2, 3, 4] and [3, 2, 5]
        let lists = vec![
            [1, 2, 3, 4].iter().map(|r| cand(*r, 1.0 / *r as f32)).collect(),
            [3, 2, 5].iter().map(|r| cand(*r, 1.0)).collect(),
        ];
        let got: Vec<(u32, f32)> = fuse(lists.clone(), 1, &[1.0, 1.0])
            .iter()
            .map(|c| (c.row, c.score))
            .collect();
        assert_eq!(
            got,
            [
                (3, 0.25 + 0.5),
                (2, 1.0 / 3.0 + 1.0 / 3.0),
                (1, 0.5),
                (5, 0.25),
                (4, 0.2)
            ]
        );
        let weighted = fuse(lists, 1, &[3.0, 1.0]);
        assert_eq!(weighted[0].row, 1);
        assert_eq!(weighted[0].score, 1.5);
    }

    #[test]
    fn random_scores_are_those_of_java() {
        // `random_reranker` with the seed 7 in Elasticsearch 9.5.7: documents 11 and 0 of a shard
        assert_eq!(random_float(18), 0.73258024);
        assert_eq!(random_float(7), 0.730699);
    }
}
