//! Search: parsing the `_search` body, per-shard execution (in parallel), sorting with ES semantics,
//! pagination (from/size, search_after), `_source` fetching, highlighting, total counting, aggregations.
use crate::aggs;
use crate::error::{EsError, EsResult};
use crate::exec;
use crate::geo::Validation;
use crate::highlight::Highlight;
use crate::index::{Dv, Index, SegState, ShardSnapshot};
use crate::mapping::{FType, FieldDef};
use crate::masks::{Look, Masks, Reading};
use crate::painless::V;
use crate::query::{self, ShardCtx, Q};
use crate::sortform;
use rdb_common::sync::Arc;
use roaring::RoaringBitmap;
use serde_json::{json, Map, Value as J};
use std::cmp::Ordering;
use std::time::{Duration, Instant};

/// Search target: a shard of a specific index in a fixed snapshot.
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
    /// `_geo_distance`: distance from the nearest (or farthest) of the given points
    Geo(Arc<GeoSort>),
    /// `_shape_size`: how large the rectangle around the shapes of the field is on a map (see `mvt`)
    Size(Arc<str>),
    /// `_script`: the value a script computes for the document
    Script(Arc<ScriptSort>),
    /// a field of nested objects, with the `nested` context that selects the objects (see `nested`)
    Nested(Arc<crate::nested::NestedSort>),
}

#[derive(Debug)]
pub struct GeoSort {
    pub field: String,
    /// (lat, lon)
    pub points: Vec<(f64, f64)>,
    /// meters in the unit the distance is reported in
    pub unit_m: f64,
    pub plane: bool,
    pub ignore_unmapped: bool,
}

#[derive(Debug)]
pub struct ScriptSort {
    pub script: Arc<crate::rowscript::RowScript>,
    pub kind: ScriptKey,
}

/// `type` of a script sort: what its keys are.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ScriptKey {
    Number,
    Text,
    Version,
}

/// Which value of a multi-valued field is the sort key.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum SortMode {
    Min,
    Max,
    Sum,
    Avg,
    Median,
}

#[derive(Clone, Debug)]
pub struct SortSpec {
    pub field: SortField,
    pub desc: bool,
    /// missing: _first → true
    pub missing_first: bool,
    pub missing_value: Option<J>,
    /// `mode`; by default the smallest value ascending and the largest descending
    pub mode: Option<SortMode>,
    /// `unmapped_type`: what a field the index does not map is taken as, instead of an error
    pub unmapped: Option<String>,
    /// `format`: how the values of the sort are written
    pub format: Option<String>,
    /// `numeric_type`: what the values of a numeric field are taken as
    pub numeric: Option<sortform::NumericType>,
}

impl SortSpec {
    pub fn score() -> SortSpec {
        SortSpec {
            field: SortField::Score,
            desc: true,
            missing_first: false,
            missing_value: None,
            mode: None,
            unmapped: None,
            format: None,
            numeric: None,
        }
    }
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
        includes: Masks,
        excludes: Masks,
        reading: Reading,
        /// the same filter for a document that is an object already ([`SourceFilter::of_tree`]), made when it is needed
        tree: Arc<std::sync::OnceLock<EsResult<Box<SourceFilter>>>>,
    },
}

/// Position of the last hit of a scroll page in the total hit order (sort keys, then shard, then document).
/// The next page is "everything after it": each page costs a top-`size` selection, however deep the scroll is,
/// instead of re-selecting `offset + size` hits and throwing the first `offset` away.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct Cursor {
    pub keys: Vec<SK>,
    pub shard_idx: usize,
    pub doc: i64,
}

impl Cursor {
    pub fn of(c: &Cand) -> Cursor {
        Cursor {
            keys: c.keys.clone(),
            shard_idx: c.shard_idx,
            doc: c.doc,
        }
    }

    /// Whether a hit comes strictly after the cursor. The order is the one hits are merged in (`cand_cmp`).
    pub(crate) fn admits(&self, specs: &[SortSpec], keys: &[SK], shard_idx: usize, doc: i64) -> bool {
        match cmp_keys(specs, keys, &self.keys) {
            Ordering::Greater => true,
            Ordering::Less => false,
            Ordering::Equal => (shard_idx, doc) > (self.shard_idx, self.doc),
        }
    }
}

/// The parameter that tells the nodes of a cluster of [`SearchReq::narrowed`]. No client can give it: the parameters of a
/// request are looked at first. (A node that does not know it takes no notice.)
const NARROWED: &str = "__narrowed";

pub(crate) fn narrowed() -> (String, String) {
    (NARROWED.into(), String::new())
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
    /// `rest_total_hits_as_int=true`: the total is a plain number
    pub total_as_int: bool,
    /// The query is that of the request with a filter of the server around it ([`NARROWED`])
    pub narrowed: bool,
    pub search_after: Option<Vec<J>>,
    pub highlight: Option<Highlight>,
    pub aggs: Option<J>,
    /// `aggs` were given, but none in them
    pub empty_aggs: bool,
    /// the scripts that were in `aggs`
    pub scripts: Option<Arc<aggs::scripts::Computed>>,
    pub track_scores: bool,
    pub post_filter: Option<Q>,
    /// Scroll continuation (never set from a request body): only hits after this position are returned.
    pub cursor: Option<Cursor>,
    /// `version: true` — `_version` in every hit
    pub version: bool,
    /// `seq_no_primary_term: true` — `_seq_no` and `_primary_term` in every hit
    pub seq_no: bool,
    /// `min_score`: documents scoring lower do not match (hits, total and aggregations)
    pub min_score: Option<f32>,
    /// `terminate_after`: documents collected per shard before the query stops early (0 — no limit)
    pub terminate_after: u64,
    /// `explain: true` — `_explanation` in every hit
    pub explain: bool,
    /// `stored_fields`
    pub stored: Stored,
    /// the names and patterns of `stored_fields`
    pub stored_fields: Vec<String>,
    /// `fields`: values read from `_source` and presented by the mapped type
    pub fields: Vec<crate::hitfields::FieldReq>,
    pub docvalue_fields: Vec<crate::hitfields::FieldReq>,
    /// `script_fields`: (name, script)
    /// (`true`: its errors leave the field out)
    pub script_fields: Vec<(String, (Arc<crate::rowscript::RowScript>, bool))>,
    pub collapse: Option<Collapse>,
    pub rescore: Vec<Rescore>,
    /// `indices_boost`: (index name or pattern, boost); the first match applies
    pub indices_boost: Arc<Boosts>,
    pub profile: bool,
    /// runtime fields read by aggregations and sorting (see `runtime::RuntimeField::column`)
    pub runtime: Vec<Arc<crate::runtime::RuntimeField>>,
    /// runtime fields that the hits show
    pub runtime_fields: crate::runtime::Shown,
    /// statements their scripts took so far, in all parts of the page
    pub runtime_spent: Arc<std::sync::atomic::AtomicU64>,
    /// `timeout`: the instant after which shards stop and report what they have
    pub deadline: Option<Instant>,
    /// the end of the work this search is a part of (see [`until`]). Unlike `timeout` it asks for no partial results,
    /// so it takes no shortcut away ([`SearchReq::plain`])
    pub until: Option<Instant>,
    /// the `knn` section: nearest-vector clauses whose documents join those of `query` (see `vectors`)
    pub knn: Option<Arc<crate::vectors::KnnSearch>>,
    /// a `retriever` that combines others (see `retrievers`)
    pub rank: Option<Arc<crate::retrievers::Compound>>,
    /// `_source.exclude_vectors`: whether vectors are left out of `_source` (`None` — as the index is set up)
    pub exclude_vectors: Option<bool>,
    /// Term statistics are taken over all shards of an index instead of the shard alone (never set from a
    /// request body; a `knn` section searches this way, as in Elasticsearch): the segments of every shard,
    /// by index uuid.
    pub dfs: Option<Arc<AllSegments>>,
    /// term statistics of all shards from a DFS phase between nodes (cluster mode)
    pub dfs_stats: Option<Arc<crate::query::DfsStats>>,
    /// the DFS phase between nodes: where a shard records the statistics it looks up
    pub dfs_collect: Option<Arc<rdb_common::sync::Mutex<crate::query::DfsStats>>>,
    /// only the ranked page is wanted (the first pass of a `knn` section): [`search_with`] returns it without
    /// fetching the hits or building a response (never set from a request body)
    pub page_only: bool,
    /// what the passes of a search of several (a `knn` section, a compound retriever) share
    pub passes: Option<Arc<Passes>>,
    /// the nested queries of `query` and `post_filter` that ask for `inner_hits` (empty for most requests)
    pub inner: Vec<Arc<crate::nested::NestedQ>>,
    /// `query` or `post_filter` has a nested query: its paths are checked on every shard, with or without
    /// documents
    pub has_nested: bool,
    /// long `terms` lists of the query converted once for all shards (`exec::clause::terms_pred_cached`)
    pub term_lists: Arc<crate::query::TermLists>,
    /// what the patterns of names of the request mean in each index
    pub names: Arc<crate::query::Names>,
}

/// The segments of all shards of a request, by index uuid.
pub struct AllSegments(pub std::collections::HashMap<String, Arc<Vec<SegState>>>);

impl std::fmt::Debug for AllSegments {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "AllSegments({} indices)", self.0.len())
    }
}

/// `stored_fields`: whether `_source` and the metadata are returned. The values of the fields it names, of those with
/// `store: true`, are read from the document as it was written ([`SearchReq::stored_fields`]).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Stored {
    /// option absent: `_source` by its own rules
    Default,
    /// `_none_`: neither `_source` nor `_id`
    Nothing,
    /// a list of stored fields: `_source` only if listed
    Listed { source: bool },
}

/// The entries of `indices_boost`, each with its place in the list: the names, and the patterns apart from them.
#[derive(Clone, Debug, Default)]
pub struct Boosts {
    names: std::collections::HashMap<String, (usize, f32)>,
    patterns: Vec<(usize, String, f32)>,
}

impl Boosts {
    fn add(&mut self, name: &str, at: usize, boost: f32) {
        match name.contains(['*', '?']) {
            true => self.patterns.push((at, name.to_string(), boost)),
            false => drop(self.names.entry(name.to_string()).or_insert((at, boost))),
        }
    }

    /// The boost of the first entry that is the index or matches it.
    fn of(&self, index: &str) -> f32 {
        let named = self.names.get(index).copied();
        let before = named.map_or(usize::MAX, |n| n.0);
        for (at, p, b) in &self.patterns {
            if *at >= before {
                break;
            }
            crate::util::paced(1 + p.len() / 8);
            if crate::util::wildcard(p, index) {
                return *b;
            }
        }
        named.map_or(1.0, |n| n.1)
    }
}

/// `collapse`: one hit per distinct value of a field.
#[derive(Clone, Debug)]
pub struct Collapse {
    pub field: String,
    /// `inner_hits` definitions (name, request body)
    pub inner_hits: Vec<(String, J)>,
    /// the request has a query of its own, which gives the hits of a group their scores
    pub scored: bool,
}

const INNER_HITS: &[&str] = &[
    "name",
    "from",
    "size",
    "sort",
    "_source",
    "highlight",
    "version",
    "seq_no_primary_term",
    "explain",
    "track_scores",
    "fields",
    "docvalue_fields",
    "script_fields",
    "stored_fields",
    "collapse",
    "ignore_unmapped",
];

impl Collapse {
    fn parse(c: &J) -> EsResult<Collapse> {
        let known = ["field", "inner_hits", "max_concurrent_group_searches"];
        if let Some(k) = c
            .as_object()
            .into_iter()
            .flat_map(|c| c.keys())
            .find(|k| !known.contains(&k.as_str()))
        {
            let hint = query::did_you_mean(k, &known);
            let e = EsError::x_content(format!("[{{pos}}] [collapse] unknown field [{k}]{hint}"));
            return Err(e.at_key(&format!("collapse\0{k}")));
        }
        let wrong = |k: &str, v: &J| {
            let token = query::token_name(v);
            let why = format!("[{{pos}}] [collapse] {k} doesn't support values of type: {token}");
            EsError::x_content(why).at_value(&format!("collapse\0{k}"))
        };
        if let Some(v) = c.get("field").filter(|v| !v.is_string()) {
            return Err(wrong("field", v));
        }
        // (the groups are searched one after another whatever it is)
        let at_once = "max_concurrent_group_searches";
        match c.get(at_once) {
            None => {}
            Some(J::Number(_) | J::String(_)) => {
                let n = query::int_option("collapse", c, at_once, 0).and_then(|n| match n {
                    1.. => Ok(()),
                    _ => Err(EsError::illegal("maxConcurrentGroupRequests` must be positive")),
                });
                n.map_err(|e| bad_sort("collapse", at_once, e))?;
            }
            Some(v) => return Err(wrong(at_once, v)),
        }
        let field = c
            .get("field")
            .and_then(|x| x.as_str())
            .ok_or_else(|| EsError::parsing("[collapse] requires [field]"))?
            .to_string();
        let defs: Vec<&J> = match c.get("inner_hits") {
            None | Some(J::Null) => vec![],
            Some(J::Array(a)) => a.iter().collect(),
            Some(one) => vec![one],
        };
        let refused = |e: EsError| EsError::wrapped(e, "[collapse] failed to parse field [inner_hits]");
        let mut inner_hits: Vec<(String, J)> = Vec::new();
        for d in defs {
            let at = "collapse\0inner_hits";
            let keys = d.as_object().into_iter().flat_map(|d| d.keys());
            if let Some(k) = keys.into_iter().find(|k| !INNER_HITS.contains(&k.as_str())) {
                let hint = query::did_you_mean(k, INNER_HITS);
                let e = EsError::x_content(format!("[{{pos}}] [inner_hits] unknown field [{k}]{hint}"));
                let place = format!("{at}\0{k}");
                return Err(refused(e.at_key(&place)).at_value(&place));
            }
            if d.get("collapse").is_some_and(|c| c.get("inner_hits").is_some()) {
                let e = EsError::parsing("Invalid token in the inner collapse");
                return Err(refused(e).at_key(&format!("{at}\0collapse\0inner_hits")));
            }
            let Some(name) = d.get("name").and_then(|x| x.as_str()) else {
                let why = "inner_hits must have a [name]; set the [name] field in the inner_hits definition";
                let e = EsError::illegal(why).at_end(&["collapse", "inner_hits"]);
                return Err(refused(e).at_end(&["collapse", "inner_hits"]));
            };
            // (the last one of a name counts)
            crate::util::paced(1 + inner_hits.len());
            inner_hits.retain(|(n, _)| n != name);
            inner_hits.push((name.to_string(), d.clone()));
        }
        Ok(Collapse {
            field,
            inner_hits,
            scored: true,
        })
    }
}

/// `rescore`: the top documents of each shard are scored again by a second query.
#[derive(Clone, Debug)]
pub struct Rescore {
    pub window: usize,
    pub query: Q,
    pub query_weight: f32,
    pub rescore_weight: f32,
    pub mode: RescoreMode,
}

impl Rescore {
    fn parse(d: &J) -> EsResult<Rescore> {
        let o = d.as_object().ok_or_else(|| EsError::parsing("missing rescore type"))?;
        if let Some(k) = o.keys().find(|k| !matches!(k.as_str(), "window_size" | "query")) {
            return Err(match matches!(k.as_str(), "learning_to_rank" | "script") {
                true => EsError::unsupported(format!("a rescorer of the type [{k}]")),
                false => EsError::parsing(format!("rescore doesn't support [{k}]")).at_value(k),
            });
        }
        let qd = o.get("query").ok_or_else(|| EsError::parsing("missing rescore type"))?;
        let q = qd
            .as_object()
            .ok_or_else(|| EsError::parsing("missing rescore type").at_value("query"))?;
        let known = ["query_weight", "rescore_query", "rescore_query_weight", "score_mode"];
        if let Some(k) = q.keys().find(|k| !known.contains(&k.as_str())) {
            let near = query::did_you_mean(k, &known);
            return Err(EsError::x_content(format!("[{{pos}}] [query] unknown field [{k}]{near}")).at_key(k));
        }
        let kind = |k: &str, v: &J| {
            let token = query::token_name(v);
            EsError::x_content(format!("[{{pos}}] [query] {k} doesn't support values of type: {token}")).at_value(k)
        };
        let failed = |k: &str| EsError::x_content(format!("[{{pos}}] [query] failed to parse field [{k}]")).at_value(k);
        let weight = |k: &str| {
            let w = match q.get(k) {
                None => 1.0,
                Some(J::Number(n)) => n.as_f64().unwrap_or(f64::NAN),
                Some(J::String(s)) => s.trim().parse().map_err(|_| failed(k))?,
                Some(v) => return Err(kind(k, v)),
            } as f32;
            match w.is_finite() {
                true => Ok(w),
                false => Err(EsError::illegal(format!("[{k}] must be a finite float, got {w}"))),
            }
        };
        let window = match o.get("window_size") {
            None => 10,
            Some(v @ (J::Null | J::Array(_) | J::Object(_))) => {
                let why = format!("unexpected token [{}] after [window_size]", query::token_name(v));
                return Err(EsError::parsing(why).at_value("window_size"));
            }
            Some(_) => query::int_option("rescore", d, "window_size", 10)?,
        };
        Ok(Rescore {
            window: usize::try_from(window)
                .map_err(|_| EsError::illegal(format!("[window_size] must not be negative, got [{window}]")))?,
            query: query::parse(
                q.get("rescore_query")
                    .ok_or_else(|| EsError::illegal("rescore_query cannot be null"))?,
            )?,
            query_weight: weight("query_weight")?,
            rescore_weight: weight("rescore_query_weight")?,
            mode: match q.get("score_mode") {
                None => RescoreMode::Total,
                Some(J::String(s)) => match s.to_lowercase().as_str() {
                    "total" => RescoreMode::Total,
                    "multiply" => RescoreMode::Multiply,
                    "avg" => RescoreMode::Avg,
                    "max" => RescoreMode::Max,
                    "min" => RescoreMode::Min,
                    _ => return Err(failed("score_mode")),
                },
                Some(v) => return Err(kind("score_mode", v)),
            },
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub enum RescoreMode {
    Total,
    Multiply,
    Avg,
    Max,
    Min,
}

/// The keys of the sort `name`, and its options that are a text: with anything else the sort would be another one
/// without a word.
fn check_sort(name: &str, m: &Map<String, J>, known: &[&str]) -> EsResult<()> {
    for (k, v) in m {
        if !known.contains(&k.as_str()) {
            let hint = query::did_you_mean(k, known);
            return Err(EsError::x_content(format!("[{{pos}}] [{name}] unknown field [{k}]{hint}")).at_key(k));
        }
        let fits = match k.as_str() {
            "order" | "mode" | "unmapped_type" | "numeric_type" | "format" => v.is_string(),
            "type" => v.is_string() || name != "_script",
            "missing" => !v.is_array() && !v.is_object(),
            _ => true,
        };
        if !fits {
            let token = query::token_name(v);
            let why = format!("[{{pos}}] [{name}] {k} doesn't support values of type: {token}");
            return Err(EsError::x_content(why).at_value(k));
        }
    }
    Ok(())
}

/// The error of an option of the sort or collapse `name` whose value is not one it can have.
fn bad_sort(name: &str, key: &str, e: EsError) -> EsError {
    let mut out = EsError::x_content(format!("[{{pos}}] [{name}] failed to parse field [{key}]"));
    out.extra.push(("caused_by".into(), J::Object(e.cause())));
    out.at_value(key)
}

fn sort_mode(mode: &str) -> Option<SortMode> {
    Some(match mode.to_lowercase().as_str() {
        "min" => SortMode::Min,
        "max" => SortMode::Max,
        "sum" => SortMode::Sum,
        "avg" => SortMode::Avg,
        "median" => SortMode::Median,
        _ => return None,
    })
}

fn parse_sort_mode(name: &str, m: &Map<String, J>) -> EsResult<Option<SortMode>> {
    let Some(mode) = m.get("mode").and_then(J::as_str) else {
        return Ok(None);
    };
    let of = sort_mode(mode).ok_or_else(|| EsError::illegal(format!("Unknown SortMode [{mode}]")));
    of.map(Some).map_err(|e| bad_sort(name, "mode", e))
}

/// Whether the order is a descending one.
fn sort_order(o: &str) -> EsResult<bool> {
    match o {
        o if o.eq_ignore_ascii_case("desc") => Ok(true),
        o if o.eq_ignore_ascii_case("asc") => Ok(false),
        o => Err(EsError::illegal(format!(
            "No enum constant org.elasticsearch.search.sort.SortOrder.{}",
            o.to_uppercase()
        ))),
    }
}

fn parse_order(name: &str, m: &Map<String, J>, default_desc: bool) -> EsResult<bool> {
    match m.get("order").and_then(J::as_str) {
        None => Ok(default_desc),
        Some(o) => sort_order(o).map_err(|e| bad_sort(name, "order", e)),
    }
}

fn no_points() -> EsError {
    EsError::illegal("Geo distance sorting needs at least one point.")
}

fn parse_geo_sort(m: &Map<String, J>) -> EsResult<SortSpec> {
    let point = |v: &J| {
        crate::geo::read_point(v).map_err(|e| match crate::geo::bad_hash(v) {
            Some(why) => EsError::new(400, "parse_exception", why),
            None => EsError::parsing(format!("[_geo_distance] malformed point: {e}")),
        })
    };
    let mut field: Option<(String, Vec<(f64, f64)>)> = None;
    let options = [
        "order",
        "unit",
        "mode",
        "distance_type",
        "ignore_unmapped",
        "validation_method",
    ];
    // (an array is the points of a field whatever its key is; the other values are read as texts, a null as nothing)
    let option = |k: &str| -> Option<std::borrow::Cow<'_, str>> {
        match m.get(k)? {
            J::String(s) => Some(s.as_str().into()),
            v @ (J::Number(_) | J::Bool(_)) => Some(v.to_string().into()),
            _ => None,
        }
    };
    let method = match option("validation_method") {
        Some(v) => Validation::parse(Some(&J::String(v.into_owned()))).map_err(EsError::illegal)?,
        None => Validation::parse(None).map_err(EsError::illegal)?,
    };
    for (k, v) in m {
        match k.as_str() {
            k if options.contains(&k) && !v.is_array() && !v.is_object() => {}
            "nested" | "nested_path" | "nested_filter" => {
                return Err(EsError::unsupported(format!("sort option [{k}]")));
            }
            name => {
                if !(v.is_array() || v.is_object() || v.is_string()) {
                    return Err(EsError::parsing(format!("[_geo_distance] does not support [{name}]")).at_value(name));
                }
                if let Some((there, _)) = field.as_ref().filter(|f| f.0 != name && !v.is_array()) {
                    let why = format!("Trying to reset fieldName to [{name}], already set to [{there}].");
                    return Err(EsError::parsing(why).at_value(name));
                }
                // one point, or an array of points; `[lon, lat]` is a single point
                let mut pts: Vec<(f64, f64)> = match v {
                    J::Array(a) if !(a.len() == 2 && a.iter().all(|x| x.is_number())) => {
                        a.iter().map(point).collect::<EsResult<_>>()?
                    }
                    one => vec![point(one)?],
                };
                if pts.is_empty() {
                    return Err(no_points());
                }
                for (lat, lon) in pts.iter_mut() {
                    let bad = [
                        ("latitude", *lat, crate::geo::valid_lat(*lat)),
                        ("longitude", *lon, crate::geo::valid_lon(*lon)),
                    ];
                    match (method, bad.into_iter().find(|b| !b.2)) {
                        (Validation::Strict, Some((what, x, _))) => {
                            let x = crate::util_fmt::java_double_string(x);
                            let why = format!("illegal {what} value [{x}] for [GeoDistanceSort] for field [{name}].");
                            return Err(EsError::new(400, "parse_exception", why));
                        }
                        (Validation::Coerce, Some(_)) => (*lat, *lon) = crate::geo::normalize_point(*lat, *lon, true),
                        _ => {}
                    }
                }
                // (the points of all of them, in the field of the last)
                let mut all = field.map(|f| f.1).unwrap_or_default();
                all.extend(pts);
                field = Some((name.to_string(), all));
            }
        }
    }
    let (field, points) = field.ok_or_else(no_points)?;
    let unit = option("unit").unwrap_or("m".into());
    let unit_m =
        crate::geo::unit_meters(&unit).ok_or_else(|| EsError::illegal(format!("No distance unit match [{unit}]")))?;
    let plane = match option("distance_type").as_deref() {
        None | Some("arc") => false,
        Some("plane") => true,
        Some(other) => return Err(EsError::illegal(format!("No geo distance for [{other}]"))),
    };
    let mode = match option("mode") {
        None => None,
        Some(x) => Some(sort_mode(&x).ok_or_else(|| EsError::illegal(format!("Unknown SortMode [{x}]")))?),
    };
    if matches!(mode, Some(SortMode::Sum)) {
        return Err(EsError::illegal(
            "sort_mode [sum] isn't supported for sorting by geo distance",
        ));
    }
    let ignore_unmapped = match m.get("ignore_unmapped") {
        None | Some(J::Null) => false,
        Some(J::Bool(b)) => *b,
        Some(J::String(s)) => match s.as_str() {
            "true" => true,
            "false" => false,
            _ => {
                let why = format!("Failed to parse value [{s}] as only [true] or [false] are allowed.");
                return Err(EsError::illegal(why));
            }
        },
        Some(v) => {
            let why = format!("[{{pos}}] Current token ({}) not of boolean type", query::lexed(v));
            return Err(EsError::x_content(why).at_value("ignore_unmapped"));
        }
    };
    Ok(SortSpec {
        field: SortField::Geo(Arc::new(GeoSort {
            field,
            points,
            unit_m,
            plane,
            ignore_unmapped,
        })),
        desc: option("order").map_or(Ok(false), |o| sort_order(&o))?,
        missing_first: false,
        missing_value: None,
        mode,
        unmapped: None,
        format: None,
        numeric: None,
    })
}

fn parse_script_sort(m: &Map<String, J>) -> EsResult<SortSpec> {
    if m.contains_key("nested") {
        return Err(EsError::unsupported("sort option [nested] of a [_script] sort"));
    }
    check_sort("_script", m, &["script", "type", "order", "mode", "nested"])?;
    parse_sort_mode("_script", m)?;
    let script = m.get("script").ok_or_else(|| EsError::illegal("Required [script]"))?;
    let kind = match m.get("type").and_then(|x| x.as_str()) {
        Some(t) if t.eq_ignore_ascii_case("number") => ScriptKey::Number,
        Some(t) if t.eq_ignore_ascii_case("string") => ScriptKey::Text,
        Some(t) if t.eq_ignore_ascii_case("version") => ScriptKey::Version,
        Some(other) => {
            let e = EsError::illegal(format!("Unknown ScriptSortType [{other}]"));
            return Err(bad_sort("_script", "type", e));
        }
        None => return Err(EsError::illegal("Required [type]")),
    };
    let context = match kind {
        ScriptKey::Number => &crate::painless::context::NUMBER_SORT,
        ScriptKey::Text => &crate::painless::context::STRING_SORT,
        ScriptKey::Version => &crate::painless::context::VERSION_SORT,
    };
    let script = crate::rowscript::RowScript::of(script, context)
        .map_err(|e| EsError::wrapped(e, "[_script] failed to parse field [script]"))?;
    Ok(SortSpec {
        field: SortField::Script(Arc::new(ScriptSort { script, kind })),
        desc: parse_order("_script", m, false)?,
        missing_first: false,
        missing_value: None,
        mode: None,
        unmapped: None,
        format: None,
        numeric: None,
    })
}

/// The sort of a search in a point in time ends with `_shard_doc`, as in Elasticsearch: a client that goes on after the
/// `sort` of the last hit misses none of those equal to it.
pub(crate) fn break_ties(body: &mut J) {
    let after = body.get("search_after").and_then(|a| a.as_array()).map(|a| a.len());
    let Some(sort) = body.get_mut("sort").filter(|s| !s.is_null()) else {
        return;
    };
    let mut all = match sort.take() {
        J::Array(a) => a,
        one => vec![one],
    };
    // (one that goes on after as many values as it had sorts has none: so a client of an older version asks)
    let after = after.unwrap_or(0) == all.iter().map(|s| s.as_object().map_or(1, |o| o.len())).sum::<usize>();
    let last = all.last().and_then(|s| match s {
        J::Object(o) => o.keys().next_back().map(String::as_str),
        s => s.as_str(),
    });
    if !after && !matches!(last, None | Some("_shard_doc")) {
        all.push(J::String("_shard_doc".into()));
    }
    *sort = J::Array(all);
}

/// The sorts of one element of `sort`: an object holds one per key, in order (none when empty), as
/// Elasticsearch reads it.
fn sort_items(v: &J) -> EsResult<Vec<SortSpec>> {
    match v {
        J::Object(m) if m.len() != 1 => m
            .iter()
            .map(|(k, o)| {
                let mut one = Map::new();
                one.insert(k.clone(), o.clone());
                parse_sort_item(&J::Object(one))
            })
            .collect(),
        _ => Ok(vec![parse_sort_item(v)?]),
    }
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
        let (mut desc, mut missing_first, mut missing_value, mut mode) = (default_desc, false, None, None);
        let mut numeric = None;
        let of = match field {
            SortField::Score => "_score",
            _ => "field_sort",
        };
        if let Some(J::Object(m)) = opts {
            if let Some(k) = m.keys().find(|k| matches!(k.as_str(), "nested_path" | "nested_filter")) {
                return Err(EsError::x_content(format!(
                    "[field_sort] unknown field [{k}] did you mean [nested]?"
                )));
            }
            let known: &[&str] = match field {
                SortField::Score => &["order"],
                _ => &[
                    "order",
                    "missing",
                    "unmapped_type",
                    "format",
                    "numeric_type",
                    "mode",
                    "nested",
                ],
            };
            check_sort(of, m, known)?;
        }
        let text = |k: &str| opts.and_then(|o| o.get(k)).and_then(J::as_str).map(String::from);
        let unmapped = text("unmapped_type");
        // (a document number has none to print it by)
        let format = text("format").filter(|_| !matches!(field, SortField::Doc | SortField::ShardDoc));
        match opts {
            Some(J::String(o)) => {
                desc = sort_order(o)?;
            }
            Some(J::Object(m)) => {
                desc = parse_order(of, m, default_desc)?;
                match m.get("missing") {
                    Some(J::String(s)) if s == "_first" => missing_first = true,
                    Some(J::String(s)) if s == "_last" => {}
                    Some(J::Null) | None => {}
                    Some(x) => missing_value = Some(x.clone()),
                }
                mode = parse_sort_mode(of, m)?;
                if let Some(n) = m.get("numeric_type") {
                    numeric = sortform::NumericType::parse(n)?;
                }
                if let Some(n) = m.get("nested") {
                    let nested = crate::nested::parse_sort(name, n)?;
                    return Ok(SortSpec {
                        field: SortField::Nested(Arc::new(nested)),
                        desc,
                        missing_first,
                        missing_value,
                        mode,
                        unmapped,
                        format,
                        numeric,
                    });
                }
            }
            Some(v) => {
                let token = match v {
                    J::Array(a) => a.first().map_or("END_ARRAY", query::token_name),
                    _ => "END_OBJECT",
                };
                let why = format!("[{{pos}}] [{of}] Expected START_OBJECT but was: {token}");
                return Err(EsError::x_content(why).at_value(name));
            }
            None => {}
        }
        Ok(SortSpec {
            field,
            desc,
            missing_first,
            missing_value,
            mode,
            unmapped,
            format,
            numeric,
        })
    };
    match v {
        J::String(s) => mk(s, None),
        J::Object(m) if m.len() == 1 => {
            let (k, o) = m.iter().next().ok_or_else(|| EsError::parsing("[sort] empty"))?;
            match (k.as_str(), o) {
                ("_geo_distance", J::Object(g)) => parse_geo_sort(g),
                (crate::mvt::SIZE_SORT, J::Object(g)) if g.len() == 1 && g.get("field").is_some_and(J::is_string) => {
                    Ok(SortSpec {
                        field: SortField::Size(g["field"].as_str().unwrap_or("").into()),
                        ..SortSpec::score()
                    })
                }
                ("_script", J::Object(sc)) => parse_script_sort(sc),
                ("_geo_distance", _) => Err(no_points()),
                ("_script", _) => {
                    let why = "[{pos}] [_script] Expected START_OBJECT but was: END_OBJECT";
                    Err(EsError::x_content(why).at_value(k))
                }
                _ => mk(k, Some(o)),
            }
        }
        _ => Err(EsError::illegal(
            "malformed sort format, within the sort array, an object, or an actual string are allowed",
        )),
    }
}

impl SourceFilter {
    /// Every filter that a request gives is made here.
    pub(crate) fn of(includes: Vec<String>, excludes: Vec<String>) -> EsResult<SourceFilter> {
        SourceFilter::read(includes, excludes, false)
    }

    fn read(includes: Vec<String>, excludes: Vec<String>, tree: bool) -> EsResult<SourceFilter> {
        if includes.is_empty() && excludes.is_empty() {
            return Ok(SourceFilter::All);
        }
        let (includes, excludes, reading) = crate::masks::pair(includes, excludes, tree)?;
        Ok(SourceFilter::Filter {
            includes,
            excludes,
            reading,
            tree: Arc::default(),
        })
    }

    /// The filter for a document that Elasticsearch has as an object already: one of nested objects, or a hit whose
    /// `fields` were read from its source. It filters by [`Reading::Tree`].
    pub fn of_tree(&self) -> EsResult<&SourceFilter> {
        match self {
            SourceFilter::Filter {
                includes,
                excludes,
                reading: Reading::Text,
                tree,
            } => {
                let made = tree.get_or_init(|| {
                    Ok(Box::new(SourceFilter::Filter {
                        includes: includes.of_tree()?,
                        excludes: excludes.of_tree()?,
                        reading: Reading::Tree,
                        tree: Arc::default(),
                    }))
                });
                made.as_ref().map(|f| &**f).map_err(Clone::clone)
            }
            _ => Ok(self),
        }
    }
}

pub(crate) fn parse_source(v: Option<&J>) -> EsResult<SourceFilter> {
    source_filter(v, false)
}

/// What an update shows of the document it made, which Elasticsearch has as an object there ([`Reading::Tree`]).
pub(crate) fn parse_source_of_update(v: &J) -> EsResult<SourceFilter> {
    if matches!(v, J::Null | J::Number(_)) {
        let found = crate::docapi::token_name(v);
        return Err(EsError::x_content(format!(
            "[{{pos}}] [UpdateRequest] _source doesn't support values of type: {found}"
        ))
        .at_value("_source"));
    }
    source_filter(Some(v), true).map_err(|e| match e.typ.as_str() {
        "parsing_exception" => EsError::wrapped(e, "[UpdateRequest] failed to parse field [_source]"),
        _ => e,
    })
}

fn source_filter(v: Option<&J>, tree: bool) -> EsResult<SourceFilter> {
    use crate::docapi::token_name;
    // (a list of its own takes numbers as their text, one of an object does not)
    let texts = |a: &[J], key: Option<&str>| -> EsResult<Vec<String>> {
        a.iter()
            .map(|x| match (x, key) {
                (J::String(s), _) => Ok(s.clone()),
                (J::Number(_) | J::Bool(_), None) => Ok(x.to_string()),
                _ => Err(unknown_key(x, key.unwrap_or("_source"))),
            })
            .collect()
    };
    match v {
        None | Some(J::Bool(true)) => Ok(SourceFilter::All),
        Some(J::Bool(false)) => Ok(SourceFilter::None),
        Some(J::String(s)) => SourceFilter::read(vec![s.clone()], vec![], tree),
        Some(J::Array(a)) => SourceFilter::read(texts(a, None)?, vec![], tree),
        Some(J::Object(m)) => {
            let (mut includes, mut excludes) = (Vec::new(), Vec::new());
            for (k, x) in m {
                let list = match (k.as_str(), x) {
                    ("exclude_vectors", J::Bool(_)) => continue,
                    ("exclude_vectors", J::String(s)) if matches!(s.as_str(), "true" | "false") => continue,
                    ("includes" | "include", _) => &mut includes,
                    ("excludes" | "exclude", _) => &mut excludes,
                    _ => return Err(unknown_key(x, k).at_value(&format!("_source\0{k}"))),
                };
                *list = match x {
                    J::String(s) => vec![s.clone()],
                    J::Array(a) => texts(a, Some(k))?,
                    _ => return Err(unknown_key(x, k).at_value(&format!("_source\0{k}"))),
                };
            }
            SourceFilter::read(includes, excludes, tree)
        }
        Some(J::Null) => Err(unknown_key(&J::Null, "_source").at_value("_source")),
        Some(n) => Err(EsError::parsing(format!(
            "Expected one of [VALUE_BOOLEAN, VALUE_STRING, START_ARRAY, START_OBJECT] but found [{}]",
            token_name(n)
        ))
        .at_value("_source")),
    }
}

fn unknown_key(v: &J, key: &str) -> EsError {
    EsError::parsing(format!(
        "Unknown key for a {} in [{key}].",
        crate::docapi::token_name(v)
    ))
}

impl SearchReq {
    pub fn parse(body: &J, params: &[(String, String)]) -> EsResult<SearchReq> {
        let empty = J::Object(Map::new());
        let body = if body.is_null() { &empty } else { body };
        let o = body
            .as_object()
            .ok_or_else(|| EsError::parsing("request body must be an object"))?;
        // (a plain retriever is another spelling of `query` or of the `knn` section)
        let plain = crate::retrievers::expand(o)?;
        let o = plain.as_ref().unwrap_or(o);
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
                    | "fields"
                    | "docvalue_fields"
                    | "script_fields"
                    | "collapse"
                    | "rescore"
                    | "indices_boost"
                    | "profile"
                    | "__runtime_cols"
                    | "__runtime_fields"
                    | "stats"
                    | "ext"
                    | "knn"
                    | "retriever"
            ) {
                return Err(EsError::parsing(format!(
                    "Unknown key for a {} in [{k}].",
                    crate::vectors::token_name(&o[k.as_str()])
                ))
                .at_value(k));
            }
        }
        // (the tokens each key is read from in Elasticsearch's `SearchSourceBuilder`: a value, an object, an array)
        for (k, v) in o {
            let (value, object, array) = match k.as_str() {
                "query" | "post_filter" | "script_fields" | "highlight" | "aggs" | "aggregations" | "collapse"
                | "ext" | "pit" | "retriever" => (false, true, false),
                "from"
                | "size"
                | "timeout"
                | "terminate_after"
                | "min_score"
                | "version"
                | "seq_no_primary_term"
                | "explain"
                | "track_scores"
                | "track_total_hits"
                | "profile" => (true, false, false),
                "docvalue_fields" | "fields" | "indices_boost" | "stats" | "search_after" => (false, false, true),
                "stored_fields" => (true, false, true),
                "knn" | "rescore" => (false, true, true),
                "_source" | "sort" => (true, true, true),
                _ => continue,
            };
            let fits = match v {
                J::Object(_) => object,
                J::Array(_) => array,
                J::Null => false,
                _ => value,
            };
            if !fits {
                return Err(
                    EsError::parsing(format!("Unknown key for a {} in [{k}].", crate::vectors::token_name(v)))
                        .at_value(k),
                );
            }
        }
        let param = |n: &str| params.iter().rev().find(|(k, _)| k == n).map(|(_, v)| v.clone());
        let (query_def, knn_def) = (o.get("query"), o.get("knn"));
        let query = match query_def {
            Some(q) => query::parse(q)?,
            None => Q::MatchAll(1.0),
        };
        let num = |k: &str, d: usize| -> EsResult<usize> {
            match (o.get(k), param(k)) {
                // (Elasticsearch reads an int from a number with a fraction or from a string of one, truncated)
                (Some(J::Number(n)), _) => n
                    .as_i64()
                    .or_else(|| n.as_f64().filter(|f| f.is_finite()).map(|f| f.trunc() as i64))
                    .filter(|x| *x >= 0)
                    .map(|x| x as usize)
                    .ok_or_else(|| EsError::illegal(format!("[{k}] parameter cannot be negative, found [{n}]"))),
                (Some(J::String(s)), _) => s
                    .trim()
                    .parse::<usize>()
                    .ok()
                    .or_else(|| {
                        s.trim()
                            .parse::<f64>()
                            .ok()
                            .filter(|f| *f >= 0.0 && f.is_finite())
                            .map(|f| f as usize)
                    })
                    .ok_or_else(|| EsError::illegal(format!("failed to parse [{k}]"))),
                (None, Some(s)) => s
                    .parse()
                    .map_err(|_| EsError::illegal(format!("failed to parse [{k}]"))),
                _ => Ok(d),
            }
        };
        let from = num("from", 0)?;
        let rank = crate::retrievers::compound(o, params)?;
        let size = num("size", rank.as_ref().map_or(10, |r| r.window))?;
        let sort: Vec<SortSpec> = match o.get("sort") {
            None => vec![],
            Some(J::Array(a)) => a.iter().map(sort_items).collect::<EsResult<Vec<_>>>()?.concat(),
            Some(x) => sort_items(x)?,
        };
        // (the order a search has by itself: Elasticsearch takes it for no sort at all)
        let sort = match &sort[..] {
            [one] if matches!(one.field, SortField::Score) && one.desc => vec![],
            _ => sort,
        };
        let explicit_sort = !sort.is_empty();
        let flag = |k: &str| -> EsResult<bool> {
            let text = match (o.get(k), param(k)) {
                (Some(J::Bool(b)), _) => return Ok(*b),
                (Some(J::String(s)), _) => s.clone(),
                (None, Some(s)) => s,
                (None, None) => return Ok(false),
                _ => String::new(),
            };
            match text.as_str() {
                "true" => Ok(true),
                "false" => Ok(false),
                _ => Err(EsError::illegal(format!(
                    "Failed to parse value [{text}] as only [true] or [false] are allowed."
                ))),
            }
        };
        let min_score = match o.get("min_score") {
            None | Some(J::Null) => None,
            Some(v) => Some(
                v.as_f64()
                    .or_else(|| v.as_str().and_then(|x| x.parse().ok()))
                    .ok_or_else(|| EsError::parsing("[min_score] must be a number"))? as f32,
            ),
        };
        let terminate_after = num("terminate_after", 0)? as u64;
        let listed: Option<Vec<String>> = match (o.get("stored_fields"), param("stored_fields")) {
            (Some(J::String(x)), _) => Some(vec![x.clone()]),
            (Some(J::Array(a)), _) => Some(a.iter().map(query::json_text).collect()),
            (Some(_), _) => return Err(EsError::parsing("[stored_fields] malformed")),
            (None, Some(list)) => Some(list.split(',').map(String::from).collect()),
            (None, None) => None,
        };
        let stored = match listed.as_deref() {
            None => Stored::Default,
            Some([one]) if one == "_none_" => Stored::Nothing,
            Some(list) if list.iter().any(|f| f == "_none_") => {
                return Err(EsError::illegal("cannot combine _none_ with other fields"));
            }
            // (`_source` among them counts more than that it is not wanted)
            Some(list) => Stored::Listed {
                source: list.iter().any(|f| f == "_source")
                    || !matches!(o.get("_source"), None | Some(J::Null | J::Bool(false))),
            },
        };
        let mut stored_fields = listed.unwrap_or_default();
        stored_fields.retain(|f| f != "_source" && f != "_none_");
        if stored == Stored::Nothing && o.get("_source").is_some_and(|x| x != &J::Bool(false)) {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: [stored_fields] cannot be disabled if [_source] is requested;",
            ));
        }
        let field_list = |k: &str| -> EsResult<Vec<crate::hitfields::FieldReq>> {
            match (o.get(k), param(k)) {
                (Some(v), _) => crate::hitfields::parse_field_list(k, v),
                (None, Some(list)) => Ok(list
                    .split(',')
                    .filter(|f| !f.is_empty())
                    .map(|f| crate::hitfields::FieldReq {
                        pattern: f.to_string(),
                        format: None,
                        unmapped: false,
                    })
                    .collect()),
                (None, None) => Ok(vec![]),
            }
        };
        let mut script_fields = Vec::new();
        for (name, def) in o.get("script_fields").and_then(|x| x.as_object()).into_iter().flatten() {
            let script = def
                .get("script")
                .ok_or_else(|| EsError::parsing(format!("[script_fields] [{name}] requires [script]")))?;
            let script = crate::rowscript::RowScript::of(script, &crate::painless::context::SCRIPT_FIELD)?;
            let quiet = def.get("ignore_failure").and_then(|x| x.as_bool()) == Some(true);
            script_fields.push((name.clone(), (script, quiet)));
        }
        let collapse = match o.get("collapse") {
            None | Some(J::Null) => None,
            Some(c) => Some(Collapse {
                scored: query_def.is_some() || knn_def.is_some() || o.contains_key("retriever"),
                ..Collapse::parse(c)?
            }),
        };
        let mut rescore = Vec::new();
        let rescore_defs: Vec<&J> = match o.get("rescore") {
            None | Some(J::Null) => vec![],
            Some(J::Array(a)) => a.iter().collect(),
            Some(one) => vec![one],
        };
        for d in rescore_defs {
            rescore.push(Rescore::parse(d)?);
        }
        if !rescore.is_empty() && sort.iter().any(|x| !matches!(x.field, SortField::Score)) {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: Cannot use [sort] option in conjunction with [rescore].;",
            ));
        }
        if collapse.is_some() && !rescore.is_empty() {
            return Err(EsError::illegal("cannot use `collapse` in conjunction with `rescore`"));
        }
        let same = |c: &Collapse| matches!(&sort[..], [s] if matches!(&s.field, SortField::Field(f) if *f == c.field));
        // (`check_scroll` says it beside what else is wrong with a scroll)
        let scrolls = params.iter().any(|(k, _)| k == "scroll");
        if from > 0 && o.contains_key("search_after") && !scrolls {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: [from] parameter must be set to 0 when [search_after] is used;",
            ));
        }
        if o.contains_key("search_after") && collapse.as_ref().is_some_and(|c| !same(c)) {
            return Err(EsError::illegal(
                "Cannot use [collapse] in conjunction with [search_after] unless the search is sorted on the same field. Multiple sort fields are not allowed.",
            ));
        }
        let mut boosts = Boosts::default();
        for (at, e) in o
            .get("indices_boost")
            .and_then(J::as_array)
            .into_iter()
            .flatten()
            .enumerate()
        {
            crate::util::paced(1);
            let m = e
                .as_object()
                .filter(|m| m.len() == 1)
                .ok_or_else(|| EsError::parsing("[indices_boost] entries must be objects with one index"))?;
            for (k, b) in m {
                let Some(b) = b.as_f64().filter(|_| b.is_number()) else {
                    let token = query::token_name(b);
                    let why = format!("Expected [VALUE_NUMBER] in [indices_boost] but found [{token}]");
                    return Err(EsError::parsing(why).at_value(k));
                };
                let b = b as f32;
                if !b.is_finite() || b.is_sign_negative() {
                    let b = crate::util_fmt::java_double_string(b as f64);
                    return Err(EsError::illegal(format!("boost must be a positive float, got {b}")));
                }
                boosts.add(k, at, b);
            }
        }
        let deadline = match (o.get("timeout").map(crate::query::json_text), param("timeout")) {
            (Some(t), _) | (None, Some(t)) => {
                // (a zero needs no unit)
                if t == "-1" || t == "0" {
                    None
                } else {
                    let d = crate::util::parse_duration(&t).ok_or_else(|| {
                        EsError::parsing(format!(
                            "failed to parse setting [timeout] with value [{t}] as a time value: unit is missing or unrecognized"
                        ))
                    })?;
                    Some(Instant::now() + d)
                }
            }
            (None, None) => crate::query::limits::default_search_timeout().map(|d| Instant::now() + d),
        };
        // (a number or a boolean may be a text)
        let texts = match o.get("track_total_hits") {
            Some(J::String(s)) => Some(match s.as_str() {
                "true" => J::Bool(true),
                "false" => J::Bool(false),
                s => json!(s.parse::<i32>().map_err(|_| {
                    EsError::new(400, "number_format_exception", format!("For input string: \"{s}\""))
                })?),
            }),
            _ => None,
        };
        let track_total = match texts.as_ref().or_else(|| o.get("track_total_hits")) {
            Some(J::Bool(true)) => Some(u64::MAX),
            Some(J::Bool(false)) => None,
            Some(J::Number(n)) => match n.as_i64().or_else(|| n.as_f64().map(|f| f.trunc() as i64)) {
                Some(-1) => None,
                Some(x) if x >= 0 => Some(x as u64),
                _ => {
                    return Err(EsError::illegal(
                        "[track_total_hits] parameter must be positive or equals to -1",
                    ))
                }
            },
            _ => Some(10_000),
        };
        let total_as_int = param("rest_total_hits_as_int").is_some_and(|v| v != "false");
        let track_total = match (total_as_int, track_total) {
            (true, _) if o.get("track_total_hits").is_none() => Some(u64::MAX),
            (true, Some(n)) if n != u64::MAX => {
                return Err(EsError::illegal(format!(
                    "[rest_total_hits_as_int] cannot be used if the tracking of total hits is not accurate, got {n}"
                )))
            }
            _ => track_total,
        };
        let highlight = o.get("highlight").map(Highlight::parse).transpose()?;
        let post_filter = o.get("post_filter").map(query::parse).transpose()?;
        let mut inner = Vec::new();
        let mut has_nested = crate::nested::collect_inner(&query, &mut inner);
        if let Some(pf) = &post_filter {
            has_nested |= crate::nested::collect_inner(pf, &mut inner);
        }
        // (the later of the two, as Elasticsearch reads them)
        let mut aggs = o.iter().filter(|(k, _)| matches!(k.as_str(), "aggs" | "aggregations"));
        let aggs = aggs.next_back().map(|(_, a)| a);
        let empty_aggs = aggs.and_then(J::as_object).is_some_and(|a| a.is_empty());
        let mut aggs = aggs.filter(|a| a.as_object().is_none_or(|a| !a.is_empty())).cloned();
        let scripts = match &mut aggs {
            Some(a) => {
                aggs::pin_now(a, crate::util::now_ms() as i64);
                aggs::scripts::take(a)?
            }
            None => None,
        };
        Ok(SearchReq {
            inner,
            has_nested,
            term_lists: Arc::default(),
            names: Arc::default(),
            query,
            from,
            size,
            sort,
            explicit_sort,
            source: match o.get("_source") {
                // (who asks for fields of a script or for stored ones gets no source beside them)
                None if !script_fields.is_empty() || matches!(stored, Stored::Listed { source: false }) => {
                    SourceFilter::None
                }
                Some(J::Bool(false)) if stored == (Stored::Listed { source: true }) => SourceFilter::All,
                v => parse_source(v)?,
            },
            track_total,
            total_as_int,
            narrowed: param(NARROWED).is_some(),
            search_after: o.get("search_after").and_then(|x| x.as_array()).cloned(),
            highlight,
            aggs,
            empty_aggs,
            scripts,
            track_scores: flag("track_scores")?,
            post_filter,
            cursor: None,
            version: flag("version")?,
            seq_no: flag("seq_no_primary_term")?,
            min_score,
            terminate_after,
            explain: flag("explain")?,
            stored,
            stored_fields,
            fields: field_list("fields")?,
            docvalue_fields: field_list("docvalue_fields")?,
            script_fields,
            collapse,
            rescore,
            indices_boost: Arc::new(boosts),
            profile: flag("profile")?,
            runtime: match o.get("__runtime_cols") {
                Some(J::Object(m)) => m
                    .iter()
                    .map(|(n, d)| crate::runtime::RuntimeField::parse(n, d).map(Arc::new))
                    .collect::<EsResult<_>>()?,
                _ => Vec::new(),
            },
            runtime_fields: crate::runtime::shown_fields(o.get("__runtime_fields"))?,
            runtime_spent: Default::default(),
            deadline,
            until: UNTIL.with(|u| u.get()),
            knn: match knn_def {
                Some(k) => crate::vectors::parse_section(k, size, query_def.is_some())?,
                None => None,
            },
            rank,
            exclude_vectors: match o.get("_source").and_then(|s| s.get("exclude_vectors")) {
                Some(x) => Some(x == &J::Bool(true) || x.as_str() == Some("true")),
                None => param("_source_exclude_vectors").map(|x| x != "false"),
            },
            dfs: None,
            dfs_stats: None,
            dfs_collect: None,
            page_only: false,
            passes: None,
        })
    }

    /// Boost of an index from `indices_boost` (the first entry whose name or pattern matches).
    fn index_boost(&self, index: &str) -> f32 {
        self.indices_boost.of(index)
    }

    /// Whether the time asked for is over.
    fn is_late(&self) -> bool {
        self.deadline.is_some_and(|d| Instant::now() >= d)
    }

    /// When the shards stop: at the `timeout`, or with the work the search is a part of.
    pub(crate) fn end(&self) -> Option<Instant> {
        self.deadline.into_iter().chain(self.until).min()
    }

    /// Whether the shard may take the shortcuts that assume a plain top-N query.
    fn plain(&self, boost: f32) -> bool {
        self.min_score.is_none()
            && self.terminate_after == 0
            && self.rescore.is_empty()
            && self.collapse.is_none()
            && self.deadline.is_none()
            && boost == 1.0
    }

    fn needs_scores(&self) -> bool {
        // without hits (size 0) the score is needed only by aggregations that read it (top_hits, the
        // samplers, a top_metrics sorted by it)
        // (they read it whatever the hits are sorted by)
        let aggs = self.scripts.as_ref().is_some_and(|s| s.scores) || self.aggs.as_ref().is_some_and(aggs_need_scores);
        self.min_score.is_some()
            || self.query.forces_scores()
            || aggs
            || (self.size > 0
                && (!self.explicit_sort
                    || self.track_scores
                    || !self.rescore.is_empty()
                    || self.script_fields.iter().any(|(_, f)| f.0.scores)
                    || self.sort.iter().any(|s| match &s.field {
                        SortField::Score => true,
                        SortField::Script(sc) => sc.script.scores,
                        _ => false,
                    })))
    }
}

/// Whether something in the aggregations `v` of a request reads the scores of the documents: a sampler, `top_hits` and
/// `top_metrics` that do not sort by fields alone, a script. (These may be names of aggregations too.)
fn aggs_need_scores(v: &J) -> bool {
    match v {
        J::Object(o) => o.iter().any(|(k, v)| match k.as_str() {
            "top_hits" => {
                let sorted = match v.get("sort") {
                    Some(J::Array(a)) => !a.is_empty(),
                    s => s.is_some_and(|s| !s.is_null()),
                };
                !sorted || v.get("track_scores").is_some() || v.to_string().contains("_score") || aggs_need_scores(v)
            }
            "top_metrics" => v.to_string().contains("_score") || aggs_need_scores(v),
            "scripted_metric" => {
                v.get("map_script").is_some_and(|s| s.to_string().contains("_score")) || aggs_need_scores(v)
            }
            k => k.ends_with("sampler") || aggs_need_scores(v),
        }),
        J::Array(a) => a.iter().any(aggs_need_scores),
        _ => false,
    }
}

/// The order of `Double.compare`: `-0.0` before `0.0`, and one NaN after everything.
fn cmp_f64(a: f64, b: f64) -> Ordering {
    rank_f64(a).cmp(&rank_f64(b))
}

/// A double as a number of the same order.
use rdb_engine::segbuild::f64_key as rank_f64;

/// A long and a double by their exact values: rounded to a double, neighbouring longs above 2^53 would both equal it,
/// and an order in which `a = b = c` but `a < c` is none a sort can work with.
fn cmp_long(i: i64, d: f64) -> Ordering {
    match d {
        d if d.is_nan() => cmp_f64(i as f64, d),
        d if d >= 9_223_372_036_854_775_808.0 => Ordering::Less,
        d if d < -9_223_372_036_854_775_808.0 => Ordering::Greater,
        d => i.cmp(&(d.trunc() as i64)).then_with(|| match d {
            // (a fraction of nothing has the sign of its number)
            d if d == 0.0 => cmp_f64(0.0, d),
            d => cmp_f64(0.0, d.fract() + 0.0),
        }),
    }
}

/// Comparison of sort keys by spec (taking into account the order and the placement of missing values).
pub fn cmp_keys(specs: &[SortSpec], a: &[SK], b: &[SK]) -> Ordering {
    for (i, s) in specs.iter().enumerate() {
        let o = match (&a[i], &b[i]) {
            (SK::F(x), SK::F(y)) => cmp_f64(*x, *y),
            (SK::I(x), SK::I(y)) => x.cmp(y),
            (SK::Score(x), SK::Score(y)) => cmp_score(*x, *y),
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
            (SK::F(x), SK::I(y)) => cmp_long(*y, *x).reverse(),
            (SK::I(x), SK::F(y)) => cmp_long(*x, *y),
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
pub(crate) fn missing_num(s: &SortSpec, is_long: bool) -> EsResult<SK> {
    if let Some(v) = &s.missing_value {
        // (a whole number as it is: a double holds 53 bits)
        let whole = v.as_i64().or_else(|| v.as_str()?.parse().ok());
        if let (true, Some(n)) = (is_long, whole) {
            return Ok(SK::I(n));
        }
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

/// The type `unmapped_type` names (`SearchExecutionContext.buildAnonymousFieldType`).
fn unmapped_field_type(name: &str) -> EsResult<FType> {
    let unknown = || EsError::illegal(format!("No mapper found for type [{name}]"));
    match crate::mapping::Mapping::parse_type("__anonymous_", &json!({"type": name})) {
        Ok(Some(t)) if t.is_text() => Err(EsError::illegal(format!(
            "not supported by this server: [unmapped_type] of type [{name}]"
        ))),
        Ok(Some(t)) => Ok(t),
        Ok(None) if matches!(name, "object" | "nested") => Err(EsError::illegal(format!(
            "Mapper for type [{name}] must be a leaf field"
        ))),
        _ => Err(unknown()),
    }
}

/// [`missing_num`] of an integer, boolean or date field: a field of a 32-bit type sorts as one, the keys of
/// documents without a value are the bounds of that type.
pub(crate) fn missing_int(s: &SortSpec, f: &FieldDef) -> EsResult<SK> {
    Ok(match int_missing(s, &f.ty)? {
        SK::I(i64::MIN) if s.missing_value.is_none() && sortform::is_from_zero(f) => SK::I(0),
        other => other,
    })
}

/// [`missing_num`] of a floating-point field: that of a `float` is of single precision.
pub(crate) fn missing_float(s: &SortSpec, ty: &FType) -> EsResult<SK> {
    Ok(match missing_num(s, false)? {
        SK::F(x) if sortform::is_single(s, ty) => SK::F(x as f32 as f64),
        other => other,
    })
}

fn int_missing(s: &SortSpec, ty: &FType) -> EsResult<SK> {
    let narrow =
        matches!(ty, FType::Integer | FType::Short | FType::Byte) && s.missing_value.is_none() && s.numeric.is_none();
    Ok(match missing_num(s, true)? {
        SK::I(i64::MAX) if narrow => SK::I(i32::MAX as i64),
        SK::I(i64::MIN) if narrow => SK::I(i32::MIN as i64),
        other => other,
    })
}

/// The sort key of every document of an index that does not map the field: that of a missing value of the
/// `unmapped_type`.
pub(crate) fn unmapped_key(s: &SortSpec) -> EsResult<SK> {
    let Some(t) = &s.unmapped else {
        return Ok(missing_num(s, false).unwrap_or(SK::S(None)));
    };
    let ty = unmapped_field_type(t)?;
    if ty.is_float() {
        missing_num(s, false)
    } else if ty.is_numeric() || matches!(ty, FType::Boolean | FType::Date { .. }) {
        int_missing(s, &ty)
    } else {
        let text = |v: &J| Arc::from(v.as_str().map_or_else(|| v.to_string(), String::from));
        Ok(SK::S(s.missing_value.as_ref().map(text)))
    }
}

fn no_geo_sort_field(field: &str) -> EsError {
    EsError::illegal(format!(
        "failed to find mapper for [{field}] for geo distance based sort"
    ))
}

/// Every shard builds the sort of a request before it searches, an empty one too: a field its index does not
/// map is an error, unless the sort has an `unmapped_type` (`FieldSortBuilder.build`).
pub(crate) fn check_sorts(ctx: &ShardCtx<'_>, specs: &[SortSpec]) -> EsResult<()> {
    for s in specs {
        let name = match &s.field {
            SortField::Field(name) => name,
            SortField::Nested(n) => &n.field,
            SortField::Geo(g) if !g.ignore_unmapped && ctx.mapping.get(&g.field).is_none() => {
                return Err(no_geo_sort_field(&g.field))
            }
            SortField::Geo(g) => {
                if let Some(f) = ctx.mapping.get(&g.field) {
                    crate::fielddata::check_doc_values(ctx.mapping, f)?;
                }
                continue;
            }
            _ => continue,
        };
        // (asked of an empty shard, and for a page of no hits, as well)
        if let Some(f) = ctx.mapping.get(name).filter(|_| ctx.runtime_field(name).is_none()) {
            match f.ty {
                _ if f.ty.is_text() && !crate::fielddata::enabled(f) => return Err(crate::fielddata::disabled(f, ctx)),
                FType::Range(_) => return Err(crate::ranges::no_sort(name)),
                FType::DenseVector(_) => return Err(crate::vectors::no_sort(name)),
                FType::GeoShape | FType::GeoPoint => {
                    crate::fielddata::check_doc_values(ctx.mapping, f)?;
                    let what = match f.ty {
                        FType::GeoPoint => "geo_point or point",
                        _ => "geo_shape",
                    };
                    return Err(EsError::illegal(format!(
                        "can't sort on {what} field without using specific sorting feature, like geo_distance"
                    )));
                }
                _ => crate::fielddata::check_doc_values(ctx.mapping, f)?,
            }
        }
        if let Some(f) = &s.format {
            check_sort_format(ctx, name, s, f)?;
        }
        if let (Some(n), Some(f)) = (s.numeric, ctx.mapping.get(name)) {
            n.check(f)?;
            let apart = matches!(s.field, SortField::Nested(_)) || ctx.runtime_field(name).is_some();
            if apart && n.cast(&f.ty).is_some() {
                return Err(EsError::unsupported(format!(
                    "[numeric_type] of another kind than field [{name}] of nested objects or of a runtime field"
                )));
            }
        }
        // (a key of a `flattened` field is mapped whether a document has it or not)
        let known = ctx.mapping.get(name).is_some()
            || META_FIELDS.contains(&name.as_str())
            || ctx.runtime_field(name).is_some()
            || name
                .match_indices('.')
                .any(|(i, _)| ctx.mapping.flattened.contains(&name[..i]));
        if known {
            continue;
        }
        if let Some(t) = &s.unmapped {
            unmapped_field_type(t)?;
            continue;
        }
        let mut e = EsError::new(400, "query_shard_exception", format!("{NO_SORT_FIELD}{name}{IN_ORDER}"));
        e.extra = vec![
            ("index_uuid".into(), json!(ctx.index.uuid)),
            ("index".into(), json!(ctx.index.name)),
        ];
        return Err(e);
    }
    Ok(())
}

/// Only dates are written as a `format` says; the values of other fields have none.
fn check_sort_format(ctx: &ShardCtx<'_>, name: &str, s: &SortSpec, format: &str) -> EsResult<()> {
    let of = ctx.mapping.get(name).map(|f| f.ty.clone());
    let kind = match (&of, &s.unmapped) {
        (Some(t), _) => t.name().to_string(),
        (None, Some(t)) => t.clone(),
        _ => return Ok(()),
    };
    if matches!(kind.as_str(), "date" | "date_nanos") {
        return crate::datemath::check_format(format).map_err(EsError::illegal);
    }
    if of.as_ref().is_some_and(aggs::is_number_type) {
        return Err(EsError::illegal("require a date_time formatter; got [decimal]"));
    }
    let name = if of.is_some() { name } else { "__anonymous_" };
    Err(EsError::illegal(format!(
        "Field [{name}] of type [{kind}] does not support custom formats"
    )))
}

const NO_SORT_FIELD: &str = "No mapping found for [";
const IN_ORDER: &str = "] in order to sort on";

/// The fields every index has (`IndicesModule`).
const META_FIELDS: &[&str] = &[
    "_data_stream_timestamp",
    "_doc_count",
    "_field_names",
    "_id",
    "_ignored",
    "_index",
    "_nested_path",
    "_routing",
    "_seq_no",
    "_source",
    "_tier",
    "_version",
];

/// Whether the error is that of [`check_sorts`], which another index of the same request may not have.
fn is_unmapped_sort(e: &EsError) -> bool {
    e.typ == "query_shard_exception" && e.reason.starts_with(NO_SORT_FIELD) && e.reason.ends_with(IN_ORDER)
}

/// The same for the reason of a failed shard of an answer.
pub(crate) fn is_unmapped_reason(reason: &J) -> bool {
    let why = reason["reason"].as_str().unwrap_or("");
    reason["type"] == "query_shard_exception" && why.starts_with(NO_SORT_FIELD) && why.ends_with(IN_ORDER)
}

/// Source of a sort key on a segment.
pub(crate) enum KeySrc {
    Score,
    Doc,
    ShardDoc,
    F(Arc<Dv>, SK),
    I(Arc<Dv>, SK),
    S(Arc<Dv>, Option<Arc<str>>),
    /// Descending sort over a multi-valued column: the key is the largest value of the row (sort mode `max`,
    /// the Elasticsearch default for `desc`; ascending uses the smallest value, which is the column itself).
    /// Separate variants keep the single-valued sources free of any check.
    FMax(Arc<Dv>, Arc<crate::index::MultiCol>, SK),
    IMax(Arc<Dv>, Arc<crate::index::MultiCol>, SK),
    SMax(Arc<Dv>, Arc<crate::index::MultiCol>, Option<Arc<str>>),
    /// Sort modes `sum`, `avg`, `median` over a multi-valued numeric column: a fractional key, or (`true`)
    /// one rounded to an integer as an integer field sorts.
    Agg(Arc<Dv>, Arc<crate::index::MultiCol>, SortMode, bool, SK),
    /// Distance from the query points, in the requested unit; `true` — the farthest point counts (mode `max`).
    Geo(Arc<crate::index::GeoPts>, Arc<GeoSort>, Option<SortMode>, bool),
    /// The diagonal of the rectangle (south, north, west, east) around the shapes, on a map.
    Size(Box<[Arc<Dv>; 4]>),
    /// A script per row. The first runtime error is kept aside and raised once the segment is done, so the
    /// key functions of ordinary sorts stay infallible.
    Script(
        Box<crate::rowscript::SegScript>,
        ScriptKey,
        rdb_common::sync::Mutex<Option<EsError>>,
    ),
    /// The keys of another source as doubles (`true`) or whole numbers (`numeric_type`), or those of single
    /// precision (`None`), and the key of a row without a value: the source has `null` there.
    Cast(Box<KeySrc>, Option<bool>, SK),
    Missing(SK),
    /// A field of nested objects: the key of every row, computed from its objects when the segment is
    /// prepared, then a key of the kind of the keys and the key of a row without a value.
    Nested(Vec<SK>, SK, SK),
}

/// The sort keys of the rows of one segment, for a caller outside the hit collection (`top_hits`).
pub struct SegKeys(Vec<KeySrc>);

impl SegKeys {
    pub fn new(specs: &[SortSpec], ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<SegKeys> {
        Ok(SegKeys(key_sources(specs, ctx, st)?))
    }

    /// The keys of a row; `doc` is its position in the shard (the key of a `_doc` sort).
    pub fn of(&self, row: u32, score: f32, doc: i64) -> EsResult<Vec<SK>> {
        let keys = make_keys(&self.0, row, score, doc, doc);
        key_errors(&self.0)?;
        Ok(keys)
    }
}

/// A sort key as the `sort` array of a hit prints it.
pub fn sort_key_json(k: &SK) -> J {
    sort_value_json(k)
}

/// The runtime error a script sort hit on this segment, if any.
pub(crate) fn key_errors(srcs: &[KeySrc]) -> EsResult<()> {
    for s in srcs {
        if let KeySrc::Script(_, _, err) = s {
            if let Some(e) = err.lock().ok().and_then(|mut e| e.take()) {
                return Err(e);
            }
        }
    }
    Ok(())
}

/// Calls `f` for every row of `docs` in order; a segment whose rows all match is walked without the bitmap.
#[inline]
fn for_rows(docs: &RoaringBitmap, rows: u32, f: impl FnMut(u32)) {
    if docs.len() == rows as u64 {
        (0..rows).for_each(f);
    } else {
        docs.iter().for_each(f);
    }
}

/// Rows per block of `Blk` bounds.
const BLK: u32 = 1024;

/// The smallest and largest value of a block of rows of a column, in the column's ascending encoding (a long
/// as `v ^ 1 << 63`, a double as its ordered bits, a keyword as its code); `lo > hi` when no row has a value.
#[derive(Clone, Copy)]
struct Blk {
    lo: u64,
    hi: u64,
    /// some row of the block has no value
    missing: bool,
}

fn build_blocks(dv: &Dv) -> Option<Vec<Blk>> {
    let n = match dv {
        Dv::I { vals, .. } => vals.len(),
        Dv::F { vals, .. } => vals.len(),
        Dv::K { codes, .. } => codes.len(),
        Dv::Part { .. } | Dv::Missing => return None,
    };
    let enc = |r: usize| -> u64 {
        match dv {
            Dv::I { vals, .. } => vals[r] as u64 ^ (1 << 63),
            Dv::F { vals, .. } => rank_f64(vals[r]),
            Dv::K { codes, .. } => codes[r] as u64,
            Dv::Part { .. } | Dv::Missing => 0,
        }
    };
    let mut out = Vec::with_capacity(n.div_ceil(BLK as usize));
    for start in (0..n).step_by(BLK as usize) {
        let mut b = Blk {
            lo: u64::MAX,
            hi: 0,
            missing: false,
        };
        for r in start..(start + BLK as usize).min(n) {
            if dv.has(r) {
                let x = enc(r);
                b.lo = b.lo.min(x);
                b.hi = b.hi.max(x);
            } else {
                b.missing = true;
            }
        }
        out.push(b);
    }
    Some(out)
}

/// Block bounds of the columns sorted on, by column. An entry is valid while its column is alive: the weak
/// reference tells a column that was dropped and whose address was reused.
static BLOCKS: rdb_common::sync::LazyLock<
    rdb_common::sync::Mutex<std::collections::HashMap<usize, (rdb_common::sync::Weak<Dv>, Arc<Vec<Blk>>)>>,
> = rdb_common::sync::LazyLock::new(Default::default);

fn blocks_of(dv: &Arc<Dv>) -> Option<Arc<Vec<Blk>>> {
    let key = Arc::as_ptr(dv) as usize;
    {
        let m = BLOCKS.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((w, b)) = m.get(&key) {
            if w.upgrade().is_some_and(|d| Arc::ptr_eq(&d, dv)) {
                return Some(b.clone());
            }
        }
    }
    let b = Arc::new(build_blocks(dv)?);
    let mut m = BLOCKS.lock().unwrap_or_else(|p| p.into_inner());
    if m.len() >= 4096 {
        m.retain(|_, (w, _)| w.strong_count() > 0);
    }
    m.insert(key, (Arc::downgrade(dv), b.clone()));
    Some(b)
}

/// A sort by one column as a number per row whose ascending order is the order of the sort: the rows are
/// compared without building their keys.
enum Rank<'a> {
    /// a long column and the value of the rows without one; `true`: descending
    I(&'a Dv, i64, bool),
    F(&'a Dv, f64, bool),
    /// a keyword column with its sorted dictionary: the codes, and the rank of the rows without a value
    K(&'a Dv, u64, bool),
    /// the scores of the rows
    Score(&'a [f32], bool),
    /// a long column every row has a value in
    Dense(&'a [i64], bool),
}

impl<'a> Rank<'a> {
    fn of(src: &'a KeySrc, spec: &SortSpec, scores: Option<&'a [f32]>) -> Option<Rank<'a>> {
        Some(match src {
            KeySrc::Score => Rank::Score(scores?, spec.desc),
            KeySrc::I(dv, SK::I(m)) => match &**dv {
                Dv::I { vals, valid: None } => Rank::Dense(vals, spec.desc),
                Dv::I { .. } => Rank::I(dv, *m, spec.desc),
                _ => return None,
            },
            KeySrc::F(dv, SK::F(m)) if matches!(**dv, Dv::F { .. } | Dv::I { .. }) => Rank::F(dv, *m, spec.desc),
            // a row without a value goes last (or first), whatever the direction
            KeySrc::S(dv, None) if matches!(**dv, Dv::K { .. }) => {
                Rank::K(dv, if spec.missing_first { 0 } else { u64::MAX }, spec.desc)
            }
            _ => return None,
        })
    }

    /// The rank a `search_after` value has: rows ranked above it come after it. `None` when the value is not
    /// of the column's kind (the rows are then compared by their keys).
    fn floor(&self, after: &SK, spec: &SortSpec) -> Option<Option<u64>> {
        let flip = |x: u64, desc: bool| if desc { !x } else { x };
        Some(Some(match (self, after) {
            (Rank::I(_, _, desc) | Rank::Dense(_, desc), SK::I(v)) => flip(*v as u64 ^ (1 << 63), *desc),
            (Rank::F(_, _, desc), SK::F(v)) => flip(rank_f64(*v), *desc),
            (Rank::K(Dv::K { dict, .. }, _, desc), SK::S(Some(v))) => {
                let v = v.as_bytes();
                if *desc {
                    // the codes of strings before the value rank above `1 + MAX - first code not before it`
                    let p = dict.partition_point(|x| x.as_bytes() < v) as u64;
                    1 + u32::MAX as u64 - p
                } else {
                    // the codes of strings after the value: from the first one not at or before it
                    dict.partition_point(|x| x.as_bytes() <= v) as u64
                }
            }
            // after a row without a value: every value comes after it when those rows go first, none otherwise
            (Rank::K(..), SK::S(None)) => {
                if spec.missing_first {
                    0
                } else {
                    u64::MAX
                }
            }
            _ => return None,
        }))
    }

    /// The best and worst rank a row of a block can have, from the block's bounds.
    fn block_range(&self, b: &Blk) -> (u64, u64) {
        let flip = |x: u64, desc: bool| if desc { !x } else { x };
        let (of, missing): (&dyn Fn(u64) -> u64, u64) = match self {
            Rank::I(_, m, desc) => (&|x| flip(x, *desc), flip(*m as u64 ^ (1 << 63), *desc)),
            Rank::Dense(_, desc) => (&|x| flip(x, *desc), u64::MAX),
            Rank::F(dv, m, desc) => {
                let missing = flip(rank_f64(*m), *desc);
                if matches!(dv, Dv::I { .. }) {
                    // the bounds of a long column, as the doubles the sort compares
                    (
                        &move |x: u64| flip(rank_f64((x ^ (1 << 63)) as i64 as f64), *desc),
                        missing,
                    )
                } else {
                    (&|x| flip(x, *desc), missing)
                }
            }
            Rank::K(_, missing, desc) => (&|c: u64| 1 + if *desc { u32::MAX as u64 - c } else { c }, *missing),
            Rank::Score(..) => return (0, u64::MAX),
        };
        let (mut best, mut worst) = (u64::MAX, 0);
        if b.lo <= b.hi {
            let (x, y) = (of(b.lo), of(b.hi));
            (best, worst) = (x.min(y), x.max(y));
        }
        if b.missing {
            (best, worst) = (best.min(missing), worst.max(missing));
        }
        (best, worst)
    }

    #[inline]
    fn of_row(&self, row: u32) -> u64 {
        let r = row as usize;
        let (x, desc) = match self {
            Rank::Dense(vals, desc) => (vals[r] as u64 ^ (1 << 63), *desc),
            Rank::I(dv, m, desc) => (dv.i64(r).unwrap_or(*m) as u64 ^ (1 << 63), *desc),
            Rank::F(dv, m, desc) => (rank_f64(dv.f64(r).unwrap_or(*m)), *desc),
            Rank::Score(s, desc) => {
                let f = s[r];
                // (-0 equals 0; a NaN is caught by `saw_nan`)
                let f = if f == 0.0 { 0.0 } else { f };
                let b = f.to_bits() as u64;
                (if b >> 31 == 1 { !b & 0xffff_ffff } else { b | 1 << 31 }, *desc)
            }
            Rank::K(dv, missing, desc) => {
                let Dv::K { codes, .. } = dv else { return *missing };
                if !dv.has(r) {
                    return *missing;
                }
                let c = codes[r] as u64;
                return 1 + if *desc { u32::MAX as u64 - c } else { c };
            }
        };
        if desc {
            !x
        } else {
            x
        }
    }
}

/// As [`key_sources`] before the rows that match are known: a sort by nested objects may choose them by a script, which
/// is to run for the objects of those rows only.
fn key_sources_of(
    specs: &[SortSpec],
    ctx: &ShardCtx<'_>,
    st: &SegState,
    c: &dyn exec::Clause,
    pf: Option<&dyn exec::Clause>,
) -> EsResult<Vec<KeySrc>> {
    if !specs.iter().any(|s| matches!(s.field, SortField::Nested(_))) {
        return key_sources(specs, ctx, st);
    }
    let docs = exec::window::Matches::new(std::iter::once(c).chain(pf).collect(), st)?.all()?;
    crate::scorefn::among(st, &docs, || key_sources(specs, ctx, st))
}

pub(crate) fn key_sources(specs: &[SortSpec], ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Vec<KeySrc>> {
    let mut out = Vec::new();
    for s in specs {
        out.push(match key_plan(s, ctx, st)? {
            KeyPlan::Src(k) => k,
            KeyPlan::Col(c) => c.src(st)?,
        });
    }
    Ok(out)
}

/// What a sort key reads on a segment: a doc-valued column ([`ColPlan`], which the clause executor's top-k reads
/// itself, `exec::sortkey`), or another source.
pub(crate) enum KeyPlan {
    Src(KeySrc),
    Col(ColPlan),
}

/// The kind of key a doc-valued column gives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ColKind {
    /// integers, dates, booleans (`SK::I`)
    I,
    /// floating-point types (`SK::F`)
    F,
    /// keyword, ip, version (`SK::S`)
    S,
}

/// A sort by the value of a column: the column's own value of the row (the smallest of a multi-valued row), or,
/// with `largest` (the further values of the segment's multi-valued rows), the largest one; `missing` is the key
/// of a row without a value. `KeySrc::{I,F,S}` and `KeySrc::{IMax,FMax,SMax}` read the same.
pub(crate) struct ColPlan {
    pub col: u32,
    pub kind: ColKind,
    pub largest: Option<Arc<crate::index::MultiCol>>,
    pub missing: SK,
}

/// The legacy key source of a column sort (it decodes the whole column).
pub(crate) fn col_plan_src(plan: ColPlan, st: &SegState) -> EsResult<KeySrc> {
    plan.src(st)
}

impl ColPlan {
    /// The legacy key source (it decodes the whole column).
    fn src(self, st: &SegState) -> EsResult<KeySrc> {
        let dv = st.seg.dv(self.col)?;
        Ok(match (self.kind, self.largest, self.missing) {
            (ColKind::S, Some(mv), SK::S(m)) => KeySrc::SMax(dv, mv, m),
            (ColKind::S, None, SK::S(m)) => KeySrc::S(dv, m),
            (ColKind::F, Some(mv), m) => KeySrc::FMax(dv, mv, m),
            (ColKind::F, None, m) => KeySrc::F(dv, m),
            (_, Some(mv), m) => KeySrc::IMax(dv, mv, m),
            (_, None, m) => KeySrc::I(dv, m),
        })
    }
}

/// The source of the key of sort `s` on a segment (errors: the sort is not possible on the field).
pub(crate) fn key_plan(s: &SortSpec, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<KeyPlan> {
    Ok(KeyPlan::Src(match &s.field {
        SortField::Score => KeySrc::Score,
        SortField::Doc => KeySrc::Doc,
        SortField::ShardDoc => KeySrc::ShardDoc,
        SortField::Geo(g) => match ctx.mapping.get(&g.field) {
            Some(f) if matches!(f.ty, FType::GeoPoint) => {
                // an ascending sort takes the nearest of several query points, a descending one the farthest
                let far = matches!(s.mode, Some(SortMode::Max)) || (s.mode.is_none() && s.desc);
                KeySrc::Geo(
                    Arc::new(crate::index::GeoPts::open(&st.seg, f.col)?),
                    g.clone(),
                    s.mode,
                    far,
                )
            }
            Some(f) => {
                return Err(EsError::illegal(format!(
                    "unable to apply geo distance sort to field [{}] of type [{}]",
                    g.field,
                    f.ty.name()
                )))
            }
            None if g.ignore_unmapped => KeySrc::Missing(SK::F(f64::INFINITY)),
            None => return Err(no_geo_sort_field(&g.field)),
        },
        SortField::Size(name) => match ctx.mapping.get(name) {
            Some(f) if matches!(f.ty, FType::GeoShape) => KeySrc::Size(Box::new([
                st.seg.dv(f.col)?,
                st.seg.dv(f.col + 1)?,
                st.seg.dv(f.col + 2)?,
                st.seg.dv(f.col + 3)?,
            ])),
            _ => KeySrc::Missing(SK::F(0.0)),
        },
        SortField::Script(sc) => KeySrc::Script(
            Box::new(sc.script.bind(ctx, st)?),
            sc.kind,
            rdb_common::sync::Mutex::new(None),
        ),
        SortField::Nested(ns) => {
            let (keys, like, missing) = crate::nested::sort_keys(ctx, st, s, ns)?;
            KeySrc::Nested(keys, like, missing)
        }
        SortField::Field(name) if name == "_id" => return Err(id_fielddata()),
        SortField::Field(name) if name == "_index" => KeySrc::Missing(SK::S(Some(Arc::from(ctx.index.name.as_str())))),
        SortField::Field(name) if ctx.runtime_field(name).is_some() => {
            let rf = ctx.runtime_field(name).cloned().unwrap_or_else(|| unreachable!());
            let (dv, mv) = rf.column(st, ctx)?;
            let largest = match s.mode {
                Some(SortMode::Max) => true,
                Some(_) => false,
                None => s.desc,
            };
            let int = matches!(rf.typ.as_str(), "long" | "date" | "boolean");
            match (rf.typ.as_str(), s.mode) {
                ("keyword", Some(SortMode::Sum | SortMode::Avg | SortMode::Median)) => {
                    return Err(EsError::illegal(format!(
                        "sort mode is not supported for runtime field [{name}] of type [keyword]: use [min] or [max]"
                    )))
                }
                (_, Some(mode @ (SortMode::Sum | SortMode::Avg | SortMode::Median))) => {
                    KeySrc::Agg(dv, mv, mode, int, missing_num(s, int)?)
                }
                ("keyword", _) => {
                    let m = s
                        .missing_value
                        .as_ref()
                        .map(|v| Arc::from(v.as_str().map(String::from).unwrap_or_else(|| v.to_string())));
                    if largest {
                        KeySrc::SMax(dv, mv, m)
                    } else {
                        KeySrc::S(dv, m)
                    }
                }
                ("double", _) if largest => KeySrc::FMax(dv, mv, missing_num(s, false)?),
                ("double", _) => KeySrc::F(dv, missing_num(s, false)?),
                (_, _) if largest => KeySrc::IMax(dv, mv, missing_num(s, true)?),
                _ => KeySrc::I(dv, missing_num(s, true)?),
            }
        }
        SortField::Field(name) => match ctx.mapping.get(name) {
            None => KeySrc::Missing(unmapped_key(s)?),
            Some(f) if f.nested.is_some() && crate::nested::sort_needs_context(ctx, f) => {
                return Err(EsError::new(
                    400,
                    "query_shard_exception",
                    format!("it is mandatory to set the [nested] context on the nested sort field: [{name}]."),
                ))
            }
            Some(f) if crate::fielddata::enabled(f) => {
                if matches!(s.mode, Some(SortMode::Sum | SortMode::Avg | SortMode::Median)) {
                    return Err(EsError::new(
                        400,
                        "query_shard_exception",
                        "we only support AVG, MEDIAN and SUM on number based fields",
                    ));
                }
                let (dv, mv) = crate::fielddata::column(ctx, st, f)?;
                let text = |v: &J| Arc::from(v.as_str().map_or_else(|| v.to_string(), String::from));
                let missing = s.missing_value.as_ref().map(text);
                if matches!(s.mode, Some(SortMode::Max)) || (s.mode.is_none() && s.desc) {
                    KeySrc::SMax(dv, mv, missing)
                } else {
                    KeySrc::S(dv, missing)
                }
            }
            Some(f) if f.ty.is_text() => return Err(crate::fielddata::disabled(f, ctx)),
            Some(f) if matches!(f.ty, FType::Range(_)) => return Err(crate::ranges::no_sort(name)),
            Some(f) if matches!(f.ty, FType::DenseVector(_)) => return Err(crate::vectors::no_sort(name)),
            Some(f) => {
                let multi = st.seg.multi.get(&f.col);
                let cast = s.numeric.and_then(|n| n.cast(&f.ty));
                if let (Some(mode @ (SortMode::Sum | SortMode::Avg | SortMode::Median)), true) =
                    (s.mode, f.ty.is_keyword_column())
                {
                    return Err(EsError::illegal(format!(
                        "sort mode [{}] is not supported for field [{name}] of type [{}]: use [min] or [max]",
                        format!("{mode:?}").to_lowercase(),
                        f.ty.name()
                    )));
                }
                if let (Some(mode @ (SortMode::Sum | SortMode::Avg | SortMode::Median)), Some(mv)) = (s.mode, multi) {
                    let int = !f.ty.is_float();
                    let dv = st.seg.dv(f.col)?;
                    let missing = if int {
                        missing_int(s, f)?
                    } else {
                        missing_float(s, &f.ty)?
                    };
                    return Ok(KeyPlan::Src(match (sortform::is_single(s, &f.ty), cast) {
                        (false, None) => KeySrc::Agg(dv, mv.clone(), mode, int, missing),
                        (single, to) => {
                            let of = KeySrc::Agg(dv, mv.clone(), mode, false, SK::S(None));
                            let missing = match to {
                                Some(double) => missing_num(s, !double)?,
                                None => missing,
                            };
                            debug_assert!(single || to.is_some());
                            KeySrc::Cast(Box::new(of), to, missing)
                        }
                    }));
                }
                // the column holds the smallest value; the largest one needs the further values
                let largest = match s.mode {
                    Some(SortMode::Max) => true,
                    Some(_) => false,
                    None => s.desc,
                };
                let mv = if largest { multi.cloned() } else { None };
                if let Some(
                    t @ ("rank_feature" | "rank_features" | "histogram" | crate::sparse::TYPE | crate::semantic::TYPE),
                ) = f.declared.as_deref()
                {
                    return Err(rank_feature_no_values(t));
                }
                if crate::aggmetric::is(f) && !crate::aggmetric::has_value(f) {
                    return Err(crate::aggmetric::no_sort(f));
                }
                let zero;
                let s = match crate::aggmetric::sorts_as_zero(f) {
                    true => {
                        zero = SortSpec {
                            missing_value: Some(0.into()),
                            ..s.clone()
                        };
                        &zero
                    }
                    false => s,
                };
                if let Some(double) = cast {
                    let (dv, none) = (st.seg.dv(f.col)?, SK::S(None));
                    let of = match (double, mv) {
                        (true, None) => KeySrc::I(dv, none),
                        (true, Some(mv)) => KeySrc::IMax(dv, mv, none),
                        (false, None) => KeySrc::F(dv, none),
                        (false, Some(mv)) => KeySrc::FMax(dv, mv, none),
                    };
                    let missing = missing_num(s, !double)?;
                    return Ok(KeyPlan::Src(KeySrc::Cast(Box::new(of), cast, missing)));
                }
                let plan = match (&f.ty, mv) {
                    (FType::Ip | FType::Version, _) if s.missing_value.is_some() => {
                        return Err(EsError::illegal(format!(
                            "not supported by this server: a custom [missing] value of a sort on field \
                                 [{name}] of type [{}]; use [_first] or [_last]",
                            f.ty.name()
                        )))
                    }
                    (FType::Keyword { .. } | FType::Ip | FType::Version, mv) => {
                        let m = s
                            .missing_value
                            .as_ref()
                            .map(|v| Arc::from(v.as_str().map(String::from).unwrap_or_else(|| v.to_string())));
                        // the segment dictionary already stores Arc<str>: the key is a pointer clone, no per-request copies
                        ColPlan {
                            col: f.col,
                            kind: ColKind::S,
                            largest: mv,
                            missing: SK::S(m),
                        }
                    }
                    (t, mv) if t.is_float() => ColPlan {
                        col: f.col,
                        kind: ColKind::F,
                        largest: mv,
                        missing: missing_float(s, &f.ty)?,
                    },
                    (_, mv) => ColPlan {
                        col: f.col,
                        kind: ColKind::I,
                        largest: mv,
                        missing: missing_int(s, f)?,
                    },
                };
                return Ok(KeyPlan::Col(plan));
            }
        },
    }))
}

#[inline]
pub(crate) fn make_key(k: &KeySrc, row: u32, score: f32, doc: i64, shard_doc: i64) -> SK {
    match k {
        KeySrc::Score => SK::Score(score),
        KeySrc::Doc => SK::I(doc),
        KeySrc::ShardDoc => SK::I(shard_doc),
        KeySrc::F(dv, m) => dv.f64(row as usize).map(SK::F).unwrap_or_else(|| m.clone()),
        KeySrc::I(dv, m) => dv.i64(row as usize).map(SK::I).unwrap_or_else(|| m.clone()),
        KeySrc::S(dv, m) => SK::S(dv.str_arc(row as usize).or_else(|| m.clone())),
        // further values are ascending: the last one is the largest
        KeySrc::FMax(dv, mv, m) => match (mv.vals(), mv.range(row).last()) {
            (crate::index::MvVals::F(v), Some(i)) => SK::F(v.get(i)),
            (crate::index::MvVals::I(v), Some(i)) => SK::F(v.get(i) as f64),
            _ => dv.f64(row as usize).map(SK::F).unwrap_or_else(|| m.clone()),
        },
        KeySrc::IMax(dv, mv, m) => match (mv.vals(), mv.range(row).last()) {
            (crate::index::MvVals::I(v), Some(i)) => SK::I(v.get(i)),
            _ => dv.i64(row as usize).map(SK::I).unwrap_or_else(|| m.clone()),
        },
        KeySrc::SMax(dv, mv, m) => match (mv.vals(), &**dv, mv.range(row).last()) {
            (crate::index::MvVals::K(c), Dv::K { dict, .. }, Some(i)) => SK::S(dict.get(c.get(i) as usize).cloned()),
            _ => SK::S(dv.str_arc(row as usize).or_else(|| m.clone())),
        },
        KeySrc::Missing(m) => m.clone(),
        KeySrc::Agg(..)
        | KeySrc::Geo(..)
        | KeySrc::Size(..)
        | KeySrc::Script(..)
        | KeySrc::Nested(..)
        | KeySrc::Cast(..) => make_key_rare(k, row, score),
    }
}

/// Keys of the uncommon sorts (value modes over arrays, distance, script). Kept out of `make_key` so that the
/// function the row loops call stays small enough to inline.
#[cold]
#[inline(never)]
fn make_key_rare(k: &KeySrc, row: u32, score: f32) -> SK {
    match k {
        KeySrc::Nested(keys, _, missing) => keys.get(row as usize).unwrap_or(missing).clone(),
        KeySrc::Cast(of, to, missing) => match (make_key(of, row, score, 0, 0), to) {
            (SK::S(_), _) => missing.clone(),
            (SK::I(x), Some(true)) => SK::F(x as f64),
            (SK::F(x), Some(false)) => SK::I(x as i64),
            (SK::F(x), None) => SK::F(x as f32 as f64),
            (k, _) => k,
        },
        // (whole numbers are added as such, and the one in the middle is not rounded)
        KeySrc::Agg(dv, mv, mode, true, m) if matches!(mv.vals(), crate::index::MvVals::I(_)) => {
            let (Some(first), crate::index::MvVals::I(v)) = (dv.i64(row as usize), mv.vals()) else {
                return m.clone();
            };
            let r = mv.range(row);
            let n = r.len() + 1;
            let get = |i: usize| if i == 0 { first } else { v.get(r.start + i - 1) };
            let sum = || (0..n).map(get).fold(0i64, i64::wrapping_add);
            let round = |x: f64| crate::present::java_round(x) as i64;
            SK::I(match mode {
                _ if n == 1 => first,
                SortMode::Sum => sum(),
                SortMode::Avg => round(sum() as f64 / n as f64),
                _ if n % 2 == 1 => get(n / 2),
                _ => round((get(n / 2 - 1) as f64 + get(n / 2) as f64) / 2.0),
            })
        }
        KeySrc::Agg(dv, mv, mode, int, m) => {
            let Some(first) = dv.f64(row as usize) else {
                return m.clone();
            };
            let r = mv.range(row);
            let at = |i: usize| match mv.vals() {
                crate::index::MvVals::F(v) => v.get(r.start + i),
                crate::index::MvVals::I(v) => v.get(r.start + i) as f64,
                crate::index::MvVals::K(_) => f64::NAN,
            };
            // all values of the row, ascending: the column value, then the further ones
            let n = r.len() + 1;
            let get = |i: usize| if i == 0 { first } else { at(i - 1) };
            let x = match mode {
                SortMode::Sum => (0..n).map(get).sum::<f64>(),
                SortMode::Avg => (0..n).map(get).sum::<f64>() / n as f64,
                _ if n % 2 == 1 => get(n / 2),
                _ => (get(n / 2 - 1) + get(n / 2)) / 2.0,
            };
            if *int {
                SK::I(crate::present::java_round(x) as i64)
            } else {
                SK::F(x)
            }
        }
        KeySrc::Size(of) => {
            let [Some(south), Some(north), Some(west), Some(east)] =
                [0, 1, 2, 3].map(|i: usize| of[i].f64(row as usize))
            else {
                return SK::F(0.0);
            };
            SK::F(crate::geo::map_size(south, north, west, east))
        }
        KeySrc::Geo(pts, g, mode, far) => {
            // the distances of every point of the document to every point of the sort
            let each = |on: &mut dyn FnMut(f64)| {
                let mut pace = crate::util::Pace::default();
                pts.each(row, |la, lo| {
                    // (the coordinates of the doc values, as Elasticsearch reads them)
                    let (la, lo) = crate::geo::quantize(la, lo);
                    for p in &g.points {
                        pace.step(64);
                        let m = if g.plane {
                            crate::geo::plane_m(la, lo, p.0, p.1)
                        } else {
                            crate::geo::sloppy_m(la, lo, p.0, p.1)
                        };
                        // (each distance in the unit of the sort, before the mode combines them)
                        on(m / g.unit_m)
                    }
                })
            };
            if !matches!(mode, Some(SortMode::Avg | SortMode::Median)) {
                let (mut least, mut most) = (f64::INFINITY, f64::NEG_INFINITY);
                each(&mut |d| (least, most) = (least.min(d), most.max(d)));
                return SK::F(if *far && most != f64::NEG_INFINITY { most } else { least });
            }
            let mut all: Vec<f64> = Vec::new();
            each(&mut |d| all.push(d));
            if all.is_empty() {
                return SK::F(f64::INFINITY);
            }
            // (in ascending order, as Elasticsearch's sorted values are summed)
            all.sort_unstable_by(|a, b| cmp_f64(*a, *b));
            let n = all.len();
            let d = match mode {
                Some(SortMode::Avg) => all.iter().sum::<f64>() / n as f64,
                _ if n % 2 == 1 => all[n / 2],
                _ => (all[n / 2 - 1] + all[n / 2]) / 2.0,
            };
            SK::F(d)
        }
        KeySrc::Script(script, kind, err) => {
            let key = match kind {
                ScriptKey::Number => match script.fast.as_ref().and_then(|f| f.eval(row, score as f64)) {
                    Some(x) => Ok(SK::F(x)),
                    None => script.on(|b| script.number(b, row, score)).map(SK::F),
                },
                _ => script
                    .on(|b| script.value(b, row, score))
                    .and_then(|v| text_key(*kind, v)),
            };
            key.unwrap_or_else(|e| {
                if let Ok(mut slot) = err.lock() {
                    slot.get_or_insert(e);
                }
                match kind {
                    ScriptKey::Number => SK::F(f64::NAN),
                    _ => SK::S(None),
                }
            })
        }
        _ => SK::S(None),
    }
}

/// The keys a script gives for rows, in pieces of `rowscript::PIECE`, on all threads where there are many. A piece is
/// shorter where its keys got long or the script failed: [`make_key`] gives the others.
fn script_keys(k: &KeySrc, rows: &[u32], scores: Option<&[f32]>) -> Vec<Vec<SK>> {
    use rayon::prelude::*;
    const MOST: usize = 1 << 20;
    let KeySrc::Script(script, kind, _) = k else {
        return Vec::new();
    };
    let of = |r: u32| scores.map_or(f32::NAN, |s| s[r as usize]);
    if *kind == ScriptKey::Number {
        let parts = script.numbers_apart(rows, of).into_iter();
        return parts.map(|(l, _)| l.into_iter().map(SK::F).collect()).collect();
    }
    let part = |rows: &[u32]| {
        let mut out = Vec::with_capacity(rows.len());
        let mut long = 0;
        // (what fails here fails again where its turn is, and is told there)
        let _ = script.on(|b| {
            for (i, row) in rows.iter().enumerate() {
                if i % 64 == 0 {
                    crate::util::in_time();
                }
                let key = text_key(*kind, script.value(b, *row, of(*row))?)?;
                long += match &key {
                    SK::S(Some(s)) => s.len(),
                    _ => 0,
                };
                out.push(key);
                if long > MOST {
                    break;
                }
            }
            Ok(())
        });
        out
    };
    let piece = crate::rowscript::PIECE;
    if rows.len() < 2 * piece {
        return rows.chunks(piece).map(part).collect();
    }
    let mode = crate::exec::Mode::current();
    rows.par_chunks(piece).map(|r| mode.run(|| part(r))).collect()
}

/// The key of a script that gives texts.
fn text_key(kind: ScriptKey, v: V) -> EsResult<SK> {
    match v {
        V::Null => Err(EsError::new(
            500,
            "null_pointer_exception",
            "Cannot invoke \"java.lang.CharSequence.length()\" because \"text\" is null",
        )),
        v if kind == ScriptKey::Version => Ok(SK::S(Some(Arc::from(crate::version::key(&v.said()?))))),
        V::Str(s) => Ok(SK::S(Some(Arc::from(&*s)))),
        v => Ok(SK::S(Some(Arc::from(v.said()?)))),
    }
}

pub(crate) fn make_keys(srcs: &[KeySrc], row: u32, score: f32, doc: i64, shard_doc: i64) -> Vec<SK> {
    crate::memgov::made(srcs.len() * std::mem::size_of::<SK>() + 64, "<top_k>");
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
                (SortField::Score, J::String(x)) => SK::Score(
                    x.trim()
                        .parse()
                        .map_err(|_| EsError::illegal("Failed to parse search_after value for field [_score]."))?,
                ),
                (SortField::Score, J::Number(n)) => SK::Score(n.as_f64().unwrap_or(0.0) as f32),
                (_, J::Null) => SK::S(None),
                (_, J::String(x)) if x == "Infinity" => SK::F(f64::INFINITY),
                (_, J::String(x)) if x == "-Infinity" => SK::F(f64::NEG_INFINITY),
                (_, J::String(x)) => SK::S(Some(Arc::from(x.as_str()))),
                (_, J::Number(n)) if n.is_i64() || n.is_u64() => SK::I(n.as_i64().unwrap_or(i64::MAX)),
                (_, J::Number(n)) => SK::F(n.as_f64().unwrap_or(0.0)),
                (_, J::Bool(b)) if !matches!(s.field, SortField::Score) => SK::I(*b as i64),
                _ => return Err(EsError::illegal("search_after values must be scalars")),
            })
        })
        .collect()
}

/// search_after keys brought to the key types of a segment. The coordinator parses the values without a
/// mapping (`after_keys`), so a number may arrive for a keyword sort, a string (a numeral or a formatted date)
/// for a numeric or date sort, an integer for a double field. Done once per segment, not per row.
fn after_for_segment(specs: &[SortSpec], after: &[SK], srcs: &[KeySrc]) -> EsResult<Vec<SK>> {
    let likes: Vec<(SK, Option<SK>)> = srcs.iter().map(src_like).collect();
    after_with(specs, after, &likes)
}

/// The kind of key a source produces, and its "missing" key (what a `null` in `search_after` stands for).
pub(crate) fn src_like(src: &KeySrc) -> (SK, Option<SK>) {
    match src {
        KeySrc::Score => (SK::Score(0.0), None),
        KeySrc::Doc | KeySrc::ShardDoc => (SK::I(0), None),
        KeySrc::F(_, m) | KeySrc::FMax(_, _, m) => (SK::F(0.0), Some(m.clone())),
        KeySrc::I(_, m) | KeySrc::IMax(_, _, m) => (SK::I(0), Some(m.clone())),
        KeySrc::S(_, m) | KeySrc::SMax(_, _, m) => (SK::S(None), Some(SK::S(m.clone()))),
        KeySrc::Agg(_, _, _, int, m) => (if *int { SK::I(0) } else { SK::F(0.0) }, Some(m.clone())),
        KeySrc::Geo(..) => (SK::F(0.0), Some(SK::F(f64::INFINITY))),
        KeySrc::Size(..) => (SK::F(0.0), None),
        KeySrc::Script(_, ScriptKey::Number, _) => (SK::F(0.0), None),
        KeySrc::Script(..) => (SK::S(None), None),
        KeySrc::Missing(m) => (m.clone(), Some(m.clone())),
        KeySrc::Cast(_, Some(false), m) => (SK::I(0), Some(m.clone())),
        KeySrc::Cast(_, _, m) => (SK::F(0.0), Some(m.clone())),
        KeySrc::Nested(_, like, m) => (like.clone(), Some(m.clone())),
    }
}

/// `search_after` keys brought to the key kinds `likes` gives per sort (see [`after_for_segment`]).
pub(crate) fn after_with(specs: &[SortSpec], after: &[SK], likes: &[(SK, Option<SK>)]) -> EsResult<Vec<SK>> {
    let name = |i: usize| match &specs[i].field {
        SortField::Field(f) => f.as_str(),
        SortField::Score => "_score",
        SortField::Doc => "_doc",
        SortField::ShardDoc => "_shard_doc",
        SortField::Geo(_) => "_geo_distance",
        SortField::Size(_) => crate::mvt::SIZE_SORT,
        SortField::Script(_) => "_script",
        SortField::Nested(n) => n.field.as_str(),
    };
    let bad = |i: usize| EsError::illegal(format!("Failed to parse search_after value for field [{}].", name(i)));
    let float_text = |x: f64| {
        if x == f64::INFINITY {
            "Infinity".to_string()
        } else if x == f64::NEG_INFINITY {
            "-Infinity".to_string()
        } else {
            x.to_string()
        }
    };
    after
        .iter()
        .zip(likes)
        .enumerate()
        .map(|(i, (a, (like, missing)))| {
            let missing = missing.clone();
            Ok(match (a, like) {
                (SK::S(None), SK::S(_)) => missing.unwrap_or(SK::S(None)),
                // (only a text has no value for its key)
                (SK::S(None), SK::Score(_)) if specs.len() == 1 => {
                    return Err(EsError::illegal("Sort must contain at least one field."))
                }
                (SK::S(None), like) => {
                    let (field, kind) = match (&specs[i].field, like) {
                        (SortField::Score, _) => ("null", "SCORE"),
                        (SortField::Doc | SortField::ShardDoc, _) => ("null", "DOC"),
                        (_, SK::F(_)) => (name(i), "DOUBLE"),
                        _ => (name(i), "LONG"),
                    };
                    return Err(EsError::illegal(format!(
                        "[search_after] value at position {i} cannot be null for sort field [{field}] of type [{kind}]."
                    )));
                }
                (SK::I(x), SK::F(_)) => SK::F(*x as f64),
                (SK::F(x), SK::I(_)) => SK::I(*x as i64),
                (SK::S(Some(s)), SK::F(_)) => SK::F(s.trim().parse().map_err(|_| bad(i))?),
                (SK::S(Some(s)), SK::I(_)) => {
                    let s = s.trim();
                    let v = match s {
                        "true" => Some(1),
                        "false" => Some(0),
                        _ => s
                            .parse::<i64>()
                            .ok()
                            .or_else(|| crate::index::parse_date_str(s))
                            .or_else(|| s.parse::<f64>().ok().map(|x| x as i64)),
                    };
                    SK::I(v.ok_or_else(|| bad(i))?)
                }
                (SK::I(x), SK::S(_)) => SK::S(Some(Arc::from(x.to_string().as_str()))),
                (SK::F(x), SK::S(_)) => SK::S(Some(Arc::from(float_text(*x).as_str()))),
                (SK::I(x), SK::Score(_)) => SK::Score(*x as f32),
                (SK::F(x), SK::Score(_)) => SK::Score(*x as f32),
                (SK::S(Some(s)), SK::Score(_)) => SK::Score(s.trim().parse().map_err(|_| bad(i))?),
                _ => a.clone(),
            })
        })
        .collect()
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ShardResult {
    pub total: u64,
    pub cands: Vec<Cand>,
    pub aggs: Option<aggs::ShardAggs>,
    pub max_score: f32,
    /// `terminate_after` stopped the shard before it saw every matching document
    pub terminated: bool,
    /// `timeout` passed before the shard finished: the result covers the segments visited so far
    pub timed_out: bool,
}

/// Value of the collapse field as a group key (floats by their bits).
#[derive(PartialEq, Eq, Hash)]
enum GroupKey {
    I(i64),
    F(u64),
    S(Option<Arc<str>>),
}

impl GroupKey {
    fn of(k: &SK) -> GroupKey {
        match k {
            SK::I(x) => GroupKey::I(*x),
            SK::F(x) => GroupKey::F(x.to_bits()),
            SK::Score(x) => GroupKey::F((*x as f64).to_bits()),
            SK::S(s) => GroupKey::S(s.clone()),
        }
    }
}

/// The `collapse` field: a keyword or a number.
fn collapse_field<'m>(c: &Collapse, mapping: &'m crate::mapping::Mapping) -> EsResult<&'m FieldDef> {
    let f = mapping
        .get(&c.field)
        .ok_or_else(|| EsError::illegal(format!("no mapping found for `{}` in order to collapse on", c.field)))?;
    let number = (f.ty.is_float() || f.ty.is_integer()) && !matches!(f.ty, FType::Date { .. } | FType::Boolean);
    let fits = matches!(f.ty, FType::Keyword { .. }) || (number && f.scaling.is_none());
    if !fits || mapping.flattened.contains(&c.field) {
        return Err(EsError::illegal(format!(
            "collapse is not supported for the field [{}] of the type [{}]",
            c.field,
            if fits && !crate::aggmetric::is(f) {
                "flattened"
            } else {
                f.type_name()
            }
        )));
    }
    if crate::ip::disabled(f, "doc_values") {
        return Err(EsError::illegal(format!(
            "cannot collapse on field `{}` without `doc_values`",
            c.field
        )));
    }
    Ok(f)
}

/// Key source of the `collapse` field on a segment: the value itself, `null` for documents without one.
fn collapse_source(c: &Collapse, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<KeySrc> {
    let f = collapse_field(c, ctx.mapping)?;
    let dv = st.seg.dv(f.col)?;
    Ok(match &f.ty {
        FType::Keyword { .. } => KeySrc::S(dv, None),
        t if t.is_float() => KeySrc::F(dv, SK::S(None)),
        _ => KeySrc::I(dv, SK::S(None)),
    })
}

/// `rescore`: the best `window` candidates of the shard get a second score from another query.
/// The order of scores: what is no number (the weights of a rescore can give it) is the least of them, as an order that
/// makes it equal to all would be none.
#[inline]
fn cmp_score(a: f32, b: f32) -> Ordering {
    a.partial_cmp(&b).unwrap_or_else(|| {
        let of = |x: f32| if x.is_nan() { f32::NEG_INFINITY } else { x };
        of(a).total_cmp(&of(b))
    })
}

fn apply_rescore(ctx: &ShardCtx<'_>, t: &Target, req: &SearchReq, cands: &mut [Cand]) -> EsResult<()> {
    for r in &req.rescore {
        let n = r.window.min(cands.len());
        let window = &mut cands[..n];
        let mut segs: Vec<usize> = window.iter().map(|c| c.seg).collect();
        segs.sort_unstable();
        segs.dedup();
        for si in segs {
            crate::util::in_time();
            let st = &t.snap.segs[si];
            let rows = window.iter().filter(|c| c.seg == si).map(|c| c.row).collect();
            let res = crate::scorefn::among(st, &rows, || ctx.eval(&r.query, st, true))?;
            for c in window.iter_mut().filter(|c| c.seg == si) {
                let first = c.score * r.query_weight;
                c.score = if res.docs.contains(c.row) {
                    let second = res.scores.as_ref().map_or(0.0, |s| s[c.row as usize]) * r.rescore_weight;
                    match r.mode {
                        RescoreMode::Total => first + second,
                        RescoreMode::Multiply => first * second,
                        RescoreMode::Avg => (first + second) / 2.0,
                        RescoreMode::Max => first.max(second),
                        RescoreMode::Min => first.min(second),
                    }
                } else {
                    first
                };
                c.keys[0] = SK::Score(c.score);
            }
        }
        // (the first query has the same weight in those that the second one does not see)
        for c in &mut cands[n..] {
            c.score *= r.query_weight;
            c.keys[0] = SK::Score(c.score);
        }
        cands.sort_by(|a, b| cmp_score(b.score, a.score).then(a.doc.cmp(&b.doc)));
    }
    Ok(())
}

/// Estimated work of the remaining segments above which they run in parallel (see [`seg_map`]).
const PAR_MIN: std::time::Duration = std::time::Duration::from_millis(2);

/// [`PAR_MIN`] for a query with a geo region search (see [`Work::Region`]).
const PAR_MIN_REGION: std::time::Duration = std::time::Duration::from_millis(1);

/// How a query's work per segment grows with the segment's rows, for the estimate of [`seg_map`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Work {
    /// mostly with the rows
    Rows,
    /// a geo index search: its cost follows the region's border, about the same in a small segment as in a large
    /// one, and it is split between the compile pass (clause estimates run the search) and the match pass, each
    /// judged on its own. With the per-row estimate alone a shard's 1-2 ms of remaining segments ran on one
    /// thread or in parallel depending on how a load had spread the rows over segments.
    Region,
}

impl Work {
    /// The kind of work of a query: `Region` when it holds a geo query on a field (a region search).
    pub(crate) fn of(q: &query::Q) -> Work {
        use query::Q;
        fn region(q: &Q) -> bool {
            matches!(
                q,
                Q::GeoBox { .. } | Q::GeoDistance { .. } | Q::GeoCircle { .. } | Q::GeoShape { .. } | Q::GeoGrid { .. }
            ) || q.children().into_iter().any(region)
        }
        if region(q) {
            Work::Region
        } else {
            Work::Rows
        }
    }
}

/// The time the segments `rest` would take on one thread, from one segment of `rows` rows that took `took`: the
/// smaller of the per-row and the per-segment extrapolations (a query whose cost is mostly per segment, such as
/// shard statistics looked up again by every segment, is not taken for one that grows with the rows).
fn par_estimate(took: std::time::Duration, rows: u64, rest: &[SegState]) -> std::time::Duration {
    let t = took.as_nanos() as f64;
    let rest_rows: u64 = rest.iter().map(|s| s.seg.rows as u64).sum();
    let by_rows = t / rows.max(1) as f64 * rest_rows as f64;
    let by_segs = t * rest.len() as f64;
    std::time::Duration::from_nanos(by_rows.min(by_segs) as u64)
}

/// The time of the segments `rest` for [`Work::Region`]: between the per-row extrapolation (smaller: `rows` is the
/// largest segment's) and the per-segment one, their geometric mean.
fn region_estimate(took: std::time::Duration, rows: u64, rest: &[SegState]) -> std::time::Duration {
    let t = took.as_nanos() as f64;
    let rest_rows: u64 = rest.iter().map(|s| s.seg.rows as u64).sum();
    let by_rows = t / rows.max(1) as f64 * rest_rows as f64;
    let by_segs = t * rest.len() as f64;
    std::time::Duration::from_nanos((by_rows * by_segs).sqrt().min(by_segs) as u64)
}

/// `f` over the segments of a shard in parallel when that pays (plan task 3.6); `None` for the segments left to
/// the caller (who then runs them in order, one at a time: their results are not all held at once). Two
/// segments run first on this thread: the smallest (it pays the request's one-time work: shard statistics,
/// expansions) and then the largest, timed (its time per row is the least distorted by fixed costs). The others
/// run as tasks of the current pool when that time per row, times their rows, is above [`PAR_MIN`]; for a cheap
/// query (a term over postings, a phrase) tasks would cost more than they save.
pub(crate) fn seg_map<T: Send>(segs: &[SegState], f: impl Fn(usize, &SegState) -> T + Sync) -> Vec<Option<T>> {
    seg_map_for(segs, Work::Rows, f)
}

/// [`seg_map`] for work of the given kind: for [`Work::Region`] the remaining segments' time is the geometric
/// mean of the per-row and the per-segment extrapolations, against [`PAR_MIN_REGION`].
pub(crate) fn seg_map_for<T: Send>(
    segs: &[SegState],
    work: Work,
    f: impl Fn(usize, &SegState) -> T + Sync,
) -> Vec<Option<T>> {
    let mut out: Vec<Option<T>> = (0..segs.len()).map(|_| None).collect();
    let rows = |i: usize| segs[i].seg.rows as u64;
    let small = (0..segs.len()).min_by_key(|&i| rows(i));
    let large = (0..segs.len()).filter(|&i| Some(i) != small).max_by_key(|&i| rows(i));
    let mut took = std::time::Duration::ZERO;
    for i in [small, large].into_iter().flatten() {
        let t0 = Instant::now();
        out[i] = Some(f(i, &segs[i]));
        took = t0.elapsed();
    }
    let rest: Vec<usize> = (0..segs.len()).filter(|&i| out[i].is_none()).collect();
    let rest_segs: Vec<SegState> = rest.iter().map(|&i| segs[i].clone()).collect();
    let worth = |l: usize| match work {
        Work::Rows => par_estimate(took, rows(l), &rest_segs) > PAR_MIN,
        Work::Region => region_estimate(took, rows(l), &rest_segs) > PAR_MIN_REGION,
    };
    if rest.len() > 1 && large.is_some_and(worth) {
        use rayon::prelude::*;
        let mode = crate::exec::Mode::current();
        let done: Vec<(usize, T)> = rest.par_iter().map(|&i| (i, mode.run(|| f(i, &segs[i])))).collect();
        for (i, r) in done {
            out[i] = Some(r);
        }
    }
    out
}

/// Tests: the segments of a lazily compiled shard are taken as worth compiling in parallel (`run_shard`).
#[cfg(test)]
pub(crate) static FORCE_LAZY_PAR: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Tests: segments a shard stopped counting for the request's shared count, and shards whose segments past a
/// full page were counted in parallel (`run_shard`).
#[cfg(test)]
pub(crate) static SHARED_STOPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
pub(crate) static PAR_COUNTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Tests: segments row windows left uncompiled (`run_shard`).
#[cfg(test)]
pub(crate) static WINDOW_STOPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Execute the query on a single shard. The deadline of the request is looked at between segments, and in what takes
/// long for each row (scripts, shapes): a shard whose time ends there has found nothing. Aggregations keep the rows they
/// had by then (`ShardAggs::collect_in_time`).
pub fn run_shard(
    t: &Target,
    shard_idx: usize,
    req: &SearchReq,
    specs: &[SortSpec],
    k: usize,
    after: Option<&Vec<SK>>,
) -> EsResult<ShardResult> {
    let Some(end) = req.end() else {
        // (the thread may wait for the parts of another search, which has an end)
        return crate::util::without_end(|| search_shard(t, shard_idx, req, specs, k, after));
    };
    if let Some(r) = crate::util::finished_by(end, || search_shard(t, shard_idx, req, specs, k, after)) {
        return r;
    }
    let mut snap = (*t.snap).clone();
    snap.segs.clear();
    let nothing = Target {
        index: t.index.clone(),
        shard: t.shard,
        snap: Arc::new(snap),
    };
    let mut r = search_shard(&nothing, shard_idx, req, specs, k, after)?;
    r.timed_out = true;
    Ok(r)
}

/// The queries of the request in one that [`crate::index::filter_search`] made of it, and the sections of a `knn` search
/// beside it.
fn asked_within(q: &Q) -> Vec<&Q> {
    match q {
        Q::Bool { must, .. } if !must.is_empty() => must.iter().collect(),
        Q::Bool { should, .. } => should.iter().flat_map(asked_within).collect(),
        _ => vec![],
    }
}

fn search_shard(
    t: &Target,
    shard_idx: usize,
    req: &SearchReq,
    specs: &[SortSpec],
    k: usize,
    after: Option<&Vec<SK>>,
) -> EsResult<ShardResult> {
    let _compiled = aggs::Compiled::new();
    // spans of level 2 (obs): the parts of this shard's work, per segment where the work is per segment
    let trace = crate::obs::current();
    let t_setup = crate::obs::clock(&trace);
    let seg_attrs = |st: &SegState| json!({"shard": t.shard, "seg": st.seg.id, "rows": st.seg.rows});
    let mapping = match &req.scripts {
        Some(s) => s.over(&t.index.mapping())?,
        None => t.index.mapping(),
    };
    let need_scores = req.needs_scores();
    let names = req.names.of(&t.index, &mapping);
    let mut ctx = ShardCtx::new(&t.index, &t.snap, &mapping, need_scores).with_names(&names);
    ctx.shard = t.shard;
    ctx.knn.k = req.size;
    ctx.runtime = req.runtime.clone();
    ctx.term_lists = req.term_lists.clone();
    ctx.until = req.until;
    ctx.next_segment();
    if t.snap.segs.is_empty() {
        ctx.build_check(&req.query)?;
    } else {
        ctx.own_check(&req.query, false)?;
    }
    if req.narrowed {
        // (the filter of an alias may find nothing here: what was asked is looked at all the same)
        for q in asked_within(&req.query) {
            ctx.build_check(q)?;
        }
    }
    for q in req.post_filter.iter().chain(req.rescore.iter().map(|r| &r.query)) {
        ctx.check_sizes(q).map_err(|e| query::unmade(e.reason))?;
    }
    crate::nested::check_asked(&ctx, req)?;
    check_sorts(&ctx, specs)?;
    if let Some(c) = &req.collapse {
        collapse_field(c, &mapping)?;
    }
    for n in &req.inner {
        crate::nested::check_inner_sorts(&ctx, n)?;
    }
    if let Some(dfs) = &req.dfs {
        ctx.stat_segs = dfs.0.get(&t.index.uuid).cloned();
    }
    ctx.dfs_stats = req.dfs_stats.clone();
    ctx.dfs_collect = req.dfs_collect.clone();
    // `search_after` gives the values as the hits show them; the keys are compared in their stored form
    let after_keys = match after {
        Some(a) => sortform::after(specs, a, &mapping)?,
        None => None,
    };
    let after = after_keys.as_ref().or(after);
    let mut total = 0u64;
    let mut cands: Vec<Cand> = Vec::new();
    // the candidates of the shard's top k are counted before they are collected
    let shard_rows: u64 = t.snap.segs.iter().map(|st| st.seg.rows as u64).sum();
    ctx.mem.reserve(
        (k as u64).min(shard_rows) as usize
            * (std::mem::size_of::<Cand>() + specs.len().max(1) * std::mem::size_of::<SK>()),
        "<top_k>",
    )?;
    let mut max_score = f32::NEG_INFINITY;
    let mut agg = match &req.aggs {
        Some(a) => Some(aggs::ShardAggs::new(a, &ctx)?),
        None => None,
    };
    if req.has_nested {
        crate::nested::check_request(req, &mapping, crate::nested::inner_window(&t.index.settings))?;
    }
    let boost = req.index_boost(&t.index.name);
    let plain = req.plain(boost);
    let (mut seen, mut terminated, mut timed_out) = (0u64, false, false);
    // collapse: the best candidate of every group seen so far
    let mut groups: std::collections::HashMap<GroupKey, Cand> = std::collections::HashMap::new();
    crate::obs::stage(&trace, 2, "shard.setup", t_setup, || json!({"shard": t.shard}));
    // `_score` first and alone over full-text queries the scorers cover (exec::wand): top-k from sparse
    // scores with pruning, no dense score vectors
    if ctx.new_exec
        && agg.is_none()
        && plain
        && req.post_filter.is_none()
        && after.is_none()
        && req.cursor.is_none()
        && k > 0
        && need_scores
        && specs.len() == 1
        && matches!(specs[0].field, SortField::Score)
        && specs[0].desc
        && !t.snap.segs.is_empty()
        // (constant-score queries: the clause executor below)
        && !exec::const_shape(&ctx, &req.query)
    {
        let knn = {
            let _t = crate::obs::timer(&trace, 2, "shard.knn", || json!({"shard": t.shard}));
            crate::vectors::knn_topk(&ctx, &t.snap.segs, shard_idx, req, k)?
        };
        let ranked = match knn {
            Some(r) => Some(r),
            None => exec::wand::scored_topk(&ctx, &t.snap.segs, shard_idx, req, k)?,
        };
        if let Some(mut r) = ranked {
            trim(&mut r.cands, specs, k);
            return Ok(ShardResult {
                total: r.total,
                cands: r.cands,
                aggs: None,
                max_score: r.max_score,
                terminated: false,
                timed_out: false,
            });
        }
    }
    let mut doc_base = 0i64;
    // segment rows are already ordered by index.sort: if the query sorts by the first field of the index
    // sort alone, in the same direction, the best k segment rows are the first k matching ones (with further
    // sort keys, rows equal on the first are not in the order of the others)
    let presorted = match (
        specs.first().filter(|_| specs.len() == 1),
        t.index
            .settings
            .read()
            .ok()
            .and_then(|s| s.sort_keys().into_iter().next()),
    ) {
        (
            Some(SortSpec {
                field: SortField::Field(f),
                desc,
                missing_first,
                missing_value: None,
                mode: None,
                numeric: None,
                ..
            }),
            Some(key),
            // (a runtime field of the name has values of its own)
        ) => {
            *f == key.field && *desc == key.desc && !*missing_first && key.is_usual() && ctx.runtime_field(f).is_none()
        }
        _ => false,
    };
    // the score of every matching row, when it is the same for all and the sort is by score alone (a
    // `min_score` cuts all rows or none, so it changes nothing here)
    // the clause executor (`exec`) gives the matches, and the scores when they are one constant (a scored query
    // with per-row scores keeps its matches and scores from the legacy evaluator until stage 6)
    let segs = &t.snap.segs;
    // sorted by a column first, nothing but hits (exec::topk): segments best first, each by an index-order walk
    // or filter-first, with the bound shared across segments and shards; only the segments that can hold hits
    // (or that the total still needs) compile the query
    if ctx.new_exec
        && !segs.is_empty()
        && plain
        && agg.is_none()
        && k > 0
        && !need_scores
        && req.collapse.is_none()
        && req.rescore.is_empty()
        && matches!(specs.first().map(|s| &s.field), Some(SortField::Field(_)))
    {
        if let Some(r) = exec::topk::sorted_shard(&ctx, segs, shard_idx, req, specs, k, after)? {
            return Ok(ShardResult {
                total: r.total,
                cands: r.cands,
                aggs: None,
                max_score,
                terminated: false,
                timed_out: false,
            });
        }
    }
    // sorted by a field of nested objects first: keys of the matched rows only (exec::nested_sort)
    if ctx.new_exec
        && !segs.is_empty()
        && plain
        && agg.is_none()
        && k > 0
        && !need_scores
        && req.collapse.is_none()
        && req.rescore.is_empty()
        && after.is_none()
        && req.cursor.is_none()
        && matches!(specs.first().map(|s| &s.field), Some(SortField::Nested(_)))
    {
        if let Some(r) = exec::nested_sort::sorted_shard(&ctx, segs, shard_idx, req, specs, k)? {
            return Ok(ShardResult {
                total: r.total,
                cands: r.cands,
                aggs: None,
                max_score,
                terminated: false,
                timed_out: false,
            });
        }
    }
    let on_clauses = ctx.new_exec && !segs.is_empty() && (!need_scores || exec::const_shape(&ctx, &req.query));
    // the query compiled per segment: all segments at once (in parallel) when the whole shard is read, else
    // the first one here and the others as the loop reaches them
    let compile_seg = |st: &SegState| {
        let _t = crate::obs::timer(&trace, 2, "seg.compile", || seg_attrs(st));
        Some(exec::compile(&ctx, &req.query, st, true))
    };
    let work = Work::of(&req.query);
    // a request that may run in row windows over a query whose compile fails alike on every segment: the
    // segments are compiled as the windows reach them (a batch in parallel when compiling is slow), and the
    // ones after the last segment that still gives hits or counts are not compiled at all
    let lazy = on_clauses
        && plain
        && agg.is_none()
        && req.rescore.is_empty()
        && req.collapse.is_none()
        && after.is_none()
        && exec::compile_pure(&ctx, &req.query)
        && req.post_filter.as_ref().is_none_or(|p| exec::compile_pure(&ctx, p));
    let mut lazy_par = false;
    let walk = lazy && exec::dict_walk(&ctx, &req.query);
    let mut clauses: Vec<Option<EsResult<Box<dyn exec::Clause>>>> = match (on_clauses, plain) {
        (false, _) => Vec::new(),
        (true, true) if lazy => {
            let mut v: Vec<_> = (0..segs.len()).map(|_| None).collect();
            let t0 = Instant::now();
            v[0] = compile_seg(&segs[0]);
            lazy_par = segs.len() > 1 && par_estimate(t0.elapsed(), segs[0].seg.rows as u64, &segs[1..]) > PAR_MIN;
            #[cfg(test)]
            {
                lazy_par |= segs.len() > 1 && FORCE_LAZY_PAR.load(std::sync::atomic::Ordering::Relaxed);
            }
            v
        }
        (true, true) => {
            let mut v: Vec<_> = seg_map_for(segs, work, |_, st| compile_seg(st))
                .into_iter()
                .map(Option::flatten)
                .collect();
            // (the first segment's clause gives the constant score below)
            if v[0].is_none() {
                v[0] = compile_seg(&segs[0]);
            }
            v
        }
        (true, false) => {
            let mut v: Vec<_> = (0..segs.len()).map(|_| None).collect();
            v[0] = compile_seg(&segs[0]);
            v
        }
    };
    let uniform_v = if need_scores && k > 0 {
        let legacy_u = ctx.uniform_score(&req.query)?;
        // a constant score of the compiled query holds on every segment of the shard
        legacy_u.or_else(|| match clauses.first() {
            Some(Some(Ok(c))) => c.const_score().filter(|v| !v.is_nan()),
            _ => None,
        })
    } else {
        None
    };
    let uniform = k > 0
        && req.collapse.is_none()
        && req.rescore.is_empty()
        && specs.len() == 1
        && matches!(specs[0].field, SortField::Score)
        && specs[0].desc
        && uniform_v.is_some();
    // a sort by `_doc` alone without scores: rows win in doc order, as with equal scores (a scroll sorts so);
    // so do sorts whose keys are the same on every row of the shard (a `_geo_distance` on a field the index
    // does not map, with `ignore_unmapped`: the keys are equal and ties go by doc)
    let same_keys = !specs.is_empty()
        && specs
            .iter()
            .all(|s| matches!(&s.field, SortField::Geo(g) if g.ignore_unmapped && ctx.mapping.get(&g.field).is_none()));
    let doc_order = k > 0
        && !need_scores
        && req.collapse.is_none()
        && req.rescore.is_empty()
        && (same_keys || (specs.len() == 1 && matches!(specs[0].field, SortField::Doc) && !specs[0].desc));
    // every row scores the same and the first rows win: the score is known without a column of scores
    // (aggregations that may read the score of a row want the column of scores)
    let aggs_scoreless = agg.is_none()
        || req.aggs.as_ref().is_some_and(|a| {
            let text = a.to_string();
            !["top_hits", "sampler", "top_metrics", "_score", "script"]
                .iter()
                .any(|k| text.contains(k))
        });
    let uni_score = match uniform_v {
        Some(v) if uniform && req.cursor.is_none() && after.is_none() && req.min_score.is_none() && aggs_scoreless => {
            Some(if !plain && boost != 1.0 { v * boost } else { v })
        }
        _ => None,
    };
    // row-window execution (exec::window): hits in row order (`_doc`, or one score for all) and no aggregation:
    // per segment the first rows after the start, and the count up to `track_total_hits`; segments in order,
    // a later one only read while hits or the count are still wanted
    let cursor_ok = match &req.cursor {
        None => true,
        Some(c) => match &c.keys[..] {
            [SK::Score(_)] => uniform,
            [SK::I(_)] => doc_order,
            _ => false,
        },
    };
    let windowed = on_clauses
        && plain
        && agg.is_none()
        && req.rescore.is_empty()
        && req.collapse.is_none()
        && after.is_none()
        && ((k == 0 && !need_scores) || (k > 0 && (doc_order || uniform) && cursor_ok));
    if lazy && !windowed && plain && segs.len() > 1 {
        // (compiled as before: all segments, in parallel when worth it; the first one is there already)
        let rest = seg_map_for(&segs[1..], work, |_, st| compile_seg(st));
        for (i, c) in rest.into_iter().enumerate() {
            clauses[i + 1] = c.flatten();
        }
    }
    if windowed {
        use exec::window::{Count, Matches};
        // the score of every hit (a `_doc` order has none)
        let v = uniform_v.filter(|_| uniform);
        let mut seen_any = false;
        let shared = exec::window::current_total();
        for (si, st) in segs.iter().enumerate() {
            let count = exec::window::count_for(req.track_total, exec::window::seen(shared.as_ref(), total));
            #[cfg(test)]
            if count == Count::Skip && exec::window::count_for(req.track_total, total) != Count::Skip {
                SHARED_STOPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            let need = k.saturating_sub(cands.len());
            let wanted = need > 0 || count != Count::Skip || (v.is_some() && !seen_any);
            // (this and every later segment would only be compiled and dropped; the first one is always
            // compiled: it reports the errors that every segment would give)
            if lazy && !wanted && si > 0 {
                #[cfg(test)]
                WINDOW_STOPS.fetch_add((segs.len() - si) as u64, std::sync::atomic::Ordering::Relaxed);
                break;
            }
            // the page is full (or not asked for) and only the count still wants segments: the rest are counted
            // in parallel, each compiled as its task reaches it, and left out once the count (the shard's, or the
            // request's shared one) passes the limit
            if lazy && lazy_par && need == 0 && count != Count::Skip && (v.is_none() || seen_any) && si + 1 < segs.len()
            {
                use rayon::prelude::*;
                use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
                let own = AtomicU64::new(0);
                let base = total;
                #[cfg(test)]
                PAR_COUNTS.fetch_add(1, Relaxed);
                let slots: Vec<rdb_common::sync::Mutex<Option<EsResult<Box<dyn exec::Clause>>>>> = clauses[si..]
                    .iter_mut()
                    .map(|c| rdb_common::sync::Mutex::new(c.take()))
                    .collect();
                let mode = crate::exec::Mode::current();
                let one = |i: usize| -> EsResult<u64> {
                    let st = &segs[i];
                    let seen = exec::window::seen(shared.as_ref(), base + own.load(Relaxed));
                    let count = exec::window::count_for(req.track_total, seen);
                    // (the first segment is always compiled: it reports the errors every segment would give)
                    if count == Count::Skip && i > 0 {
                        #[cfg(test)]
                        WINDOW_STOPS.fetch_add(1, Relaxed);
                        return Ok(0);
                    }
                    let _t = crate::obs::timer(&trace, 2, "seg.window", || seg_attrs(st));
                    let pre = slots[i - si].lock().unwrap_or_else(|p| p.into_inner()).take();
                    let c = match pre {
                        Some(c) => c?,
                        None => compile_seg(st).unwrap_or_else(|| exec::compile(&ctx, &req.query, st, true))?,
                    };
                    let pf = match &req.post_filter {
                        Some(q) => Some(exec::compile_after(&ctx, q, st, &*c)?),
                        None => None,
                    };
                    if k > 0 {
                        key_errors(&key_sources_of(specs, &ctx, st, &*c, pf.as_deref())?)?;
                    }
                    if count == Count::Skip {
                        return Ok(0);
                    }
                    let mut cs: Vec<&dyn exec::Clause> = vec![&*c];
                    if let Some(p) = &pf {
                        cs.push(&**p);
                    }
                    let n = exec::window::Matches::new(cs, st)?.scan(0, 0, count)?.counted;
                    own.fetch_add(n, Relaxed);
                    exec::window::add_seen(shared.as_ref(), n);
                    Ok(n)
                };
                let counts: Vec<EsResult<u64>> =
                    (si..segs.len()).into_par_iter().map(|i| mode.run(|| one(i))).collect();
                for n in counts {
                    total += n?;
                }
                break;
            }
            ctx.next_segment();
            let _t = crate::obs::timer(&trace, 2, "seg.window", || seg_attrs(st));
            if lazy && lazy_par && clauses[si].is_none() {
                use rayon::prelude::*;
                // a dictionary walk whose first segment left the page short (few matches) and that still counts:
                // the rest compiled at once, as without the windows
                let hi = if walk && count != Count::Skip {
                    segs.len()
                } else {
                    (si + rayon::current_num_threads().max(1)).min(segs.len())
                };
                let mode = crate::exec::Mode::current();
                let one = |i: usize| (i, mode.run(|| compile_seg(&segs[i])));
                let done: Vec<_> = (si..hi).into_par_iter().map(one).collect();
                for (i, c) in done {
                    clauses[i] = c;
                }
            }
            let c = match clauses[si].take() {
                Some(c) => c?,
                None => exec::compile(&ctx, &req.query, st, true)?,
            };
            let pf = match &req.post_filter {
                Some(q) => Some(exec::compile_after(&ctx, q, st, &*c)?),
                None => None,
            };
            let srcs = if k > 0 {
                Some(key_sources_of(specs, &ctx, st, &*c, pf.as_deref())?)
            } else {
                None
            };
            if wanted {
                let mut cs: Vec<&dyn exec::Clause> = vec![&*c];
                if let Some(p) = &pf {
                    cs.push(&**p);
                }
                let m = Matches::new(cs, st)?;
                let from_row = match req.cursor.as_ref().map(|c| (c, &c.keys[..])) {
                    None => 0,
                    // by `_doc`: the docs after the cursor's, and its own doc number in the shards after its
                    Some((c, [SK::I(d)])) => {
                        let first = d + (shard_idx <= c.shard_idx) as i64;
                        (first - doc_base).clamp(0, u32::MAX as i64) as u32
                    }
                    // one score for all: everything, nothing, or (equal scores) the position of the cursor
                    Some((c, [x @ SK::Score(_)])) => {
                        let mine = SK::Score(v.unwrap_or(f32::NAN));
                        match cmp_keys(specs, std::slice::from_ref(&mine), std::slice::from_ref(x)) {
                            Ordering::Greater => 0,
                            Ordering::Less => u32::MAX,
                            Ordering::Equal => match c.shard_idx.cmp(&shard_idx) {
                                Ordering::Less => 0,
                                Ordering::Greater => u32::MAX,
                                Ordering::Equal => (c.doc + 1 - doc_base).clamp(0, u32::MAX as i64) as u32,
                            },
                        }
                    }
                    Some(_) => 0,
                };
                let sc = m.scan(from_row, need, count)?;
                total += sc.counted;
                exec::window::add_seen(shared.as_ref(), sc.counted);
                if let Some(v) = v {
                    if !seen_any && (sc.any || m.any()?) {
                        max_score = max_score.max(v);
                        seen_any = true;
                    }
                }
                if let Some(srcs) = &srcs {
                    let sd = |row: u32| ((shard_idx as i64) << 32) | (doc_base + row as i64);
                    for row in sc.rows {
                        let score = v.unwrap_or(f32::NAN);
                        let doc = doc_base + row as i64;
                        cands.push(Cand {
                            keys: make_keys(srcs, row, score, doc, sd(row)),
                            shard_idx,
                            seg: si,
                            row,
                            score,
                            doc,
                        });
                    }
                }
            }
            if let Some(srcs) = &srcs {
                key_errors(srcs)?;
            }
            doc_base += st.seg.rows as i64;
        }
    }
    // the matches (and scores) of every segment, in parallel when the whole shard is read
    let scored = uni_score.is_none();
    let match_seg = |c: Option<EsResult<Box<dyn exec::Clause>>>, st: &SegState| -> EsResult<query::Res> {
        ctx.next_segment();
        let _t = crate::obs::timer(&trace, 2, "seg.match", || seg_attrs(st));
        let Some(c) = c else {
            let mut res = ctx.eval(&req.query, st, scored)?;
            if let Some(d) = &st.deletes {
                res.docs -= &**d;
            }
            ctx.mem.reserve(
                crate::qmem::bitmap_bytes(&res.docs) + res.scores.as_ref().map_or(0, |s| s.len() * 4),
                "<legacy_scores>",
            )?;
            return Ok(res);
        };
        let c = c?;
        let docs = exec::live_matches(&*c, st, None)?;
        let scores = if scored && ctx.scores {
            match c.const_score() {
                Some(v) => Some(query::const_scores(&docs, st.seg.rows, v)),
                None => match c.take_scores() {
                    Some(s) => Some(s),
                    None => ctx.eval(&req.query, st, true)?.scores,
                },
            }
        } else {
            None
        };
        ctx.mem.reserve(
            crate::qmem::bitmap_bytes(&docs) + scores.as_ref().map_or(0, |s| s.len() * 4),
            "<match_bitmap>",
        )?;
        Ok(query::Res { docs, scores })
    };
    // without hits, a segment whose query is one key range can be counted by the aggregations on the value
    // index alone (`ShardAggs::collect_key_range`): no row set is made for it
    let mut counted = vec![false; segs.len()];
    if let Some(a) = agg.as_mut() {
        if on_clauses
            && plain
            && !windowed
            && k == 0
            && !need_scores
            && req.post_filter.is_none()
            && (a.wants_key_range() || a.wants_geo_total())
        {
            let geo = a.wants_geo_total();
            for (si, st) in segs.iter().enumerate() {
                // (clauses not compiled up front are compiled here, and kept for the loop)
                if clauses[si].is_none() {
                    clauses[si] = compile_seg(st);
                }
                let Some(Ok(c)) = &clauses[si] else { continue };
                if geo {
                    let _t = crate::obs::timer(&trace, 2, "seg.aggs", || seg_attrs(st));
                    let Some(n) = a.collect_geo_total(&ctx, st, &**c)? else {
                        continue;
                    };
                    total += n;
                    counted[si] = true;
                    clauses[si] = None;
                    continue;
                }
                let Some(kr) = c.as_key_range() else { continue };
                let _t = crate::obs::timer(&trace, 2, "seg.aggs", || seg_attrs(st));
                let Some(n) = exec::exact_live_count(&**c, st)? else {
                    continue;
                };
                if a.collect_key_range(&ctx, st, kr, n)? {
                    total += n;
                    counted[si] = true;
                    clauses[si] = None;
                }
            }
        }
    }
    let mut pre: Vec<Option<EsResult<query::Res>>> = if !windowed && on_clauses && plain && segs.len() > 1 {
        let cs: Vec<rdb_common::sync::Mutex<Option<EsResult<Box<dyn exec::Clause>>>>> = std::mem::take(&mut clauses)
            .into_iter()
            .map(rdb_common::sync::Mutex::new)
            .collect();
        // (a segment whose clause the parallel compile above left out compiles here)
        let take = |i: usize, st: &SegState| cs[i].lock().ok().and_then(|mut c| c.take()).or_else(|| compile_seg(st));
        let pre = if counted.contains(&true) {
            // the segments counted above are not matched
            let left: Vec<usize> = (0..segs.len()).filter(|&i| !counted[i]).collect();
            let left_segs: Vec<SegState> = left.iter().map(|&i| segs[i].clone()).collect();
            let mut pre: Vec<Option<EsResult<query::Res>>> = (0..segs.len()).map(|_| None).collect();
            for (j, r) in seg_map_for(&left_segs, work, |j, st| match_seg(take(left[j], st), st))
                .into_iter()
                .enumerate()
            {
                pre[left[j]] = r;
            }
            pre
        } else {
            seg_map_for(segs, work, |i, st| match_seg(take(i, st), st))
        };
        // the clauses of the segments left for the loop
        clauses = cs.into_iter().map(|c| c.into_inner().ok().flatten()).collect();
        pre
    } else {
        Vec::new()
    };
    // (see the loop: the legacy-scored path decides on tasks as it goes)
    let mut adapt = !windowed && ctx.new_exec && !on_clauses && plain && segs.len() > 2;
    let mut seen_rows = 0u64;
    let mut lr = LegacyRank {
        req,
        specs,
        k,
        after,
        shard_idx,
        presorted,
        uniform,
        doc_order,
        uni_score,
        worst: None,
    };
    for (si, st) in segs.iter().enumerate().filter(|_| !windowed) {
        if counted[si] {
            doc_base += st.seg.rows as i64;
            continue;
        }
        ctx.next_segment();
        if !plain {
            if terminated {
                break;
            }
            // the deadline is looked at between segments: a segment, once started, is finished
            if si > 0 && req.deadline.is_some_and(|d| Instant::now() >= d) {
                timed_out = true;
                break;
            }
        }
        // (the time may end within a segment: what the segments before it gave stays, as in Elasticsearch)
        let found = crate::util::cut_short(|| -> EsResult<(query::Res, RoaringBitmap)> {
            let mut res = match pre.get_mut(si).and_then(Option::take) {
                Some(r) => r?,
                None => {
                    let c = match (on_clauses, clauses.get_mut(si).and_then(Option::take)) {
                        (false, _) => None,
                        (true, Some(c)) => Some(c),
                        (true, None) => compile_seg(st),
                    };
                    let t0 = Instant::now();
                    let r = match_seg(c, st);
                    // legacy scores (one dense array per segment): segments in order, one at a time, until one
                    // after the first (which pays the one-time work) shows that the rest are worth tasks
                    if adapt && si > 0 && st.seg.rows as u64 >= seen_rows {
                        seen_rows = st.seg.rows as u64;
                        let rest = &segs[si + 1..];
                        if rest.len() > 1 && par_estimate(t0.elapsed(), seen_rows, rest) > PAR_MIN {
                            use rayon::prelude::*;
                            adapt = false;
                            pre = (0..segs.len()).map(|_| None).collect();
                            let mode = crate::exec::Mode::current();
                            let done: Vec<(usize, EsResult<query::Res>)> = (si + 1..segs.len())
                                .into_par_iter()
                                .map(|i| (i, mode.run(|| match_seg(None, &segs[i]))))
                                .collect();
                            for (i, r) in done {
                                pre[i] = Some(r);
                            }
                        }
                    }
                    r?
                }
            };
            let mut docs = std::mem::take(&mut res.docs);
            if !plain {
                if boost != 1.0 {
                    if let Some(s) = res.scores.as_mut() {
                        s.iter_mut().for_each(|x| *x *= boost);
                    }
                }
                if let (Some(min), Some(s)) = (req.min_score, res.scores.as_ref()) {
                    let low: RoaringBitmap = docs.iter().filter(|r| s[*r as usize] < min).collect();
                    docs -= low;
                }
                if req.terminate_after > 0 {
                    let left = req.terminate_after - seen;
                    // (the hits it counts are those the `post_filter` leaves; the documents beside them are aggregated)
                    let passed = match &req.post_filter {
                        Some(pf) => Some(exec::filter_within(&ctx, pf, st, &docs)?),
                        None => None,
                    };
                    let counted = passed.as_ref().unwrap_or(&docs);
                    // (a shard with exactly as many hits is at its end, unless another segment follows)
                    let n = counted.len();
                    let cut = counted.select(left as u32);
                    terminated = n > left || n == left && si + 1 < segs.len();
                    if let Some(first_out) = cut {
                        docs.remove_range(first_out..);
                    }
                    seen += n.min(left);
                }
            }
            Ok((res, docs))
        });
        let Some(found) = found else {
            timed_out = true;
            break;
        };
        let (res, mut docs) = found?;
        if let Some(a) = agg.as_mut() {
            // a query that is one key range lets a histogram count on the value index (compiling a range
            // clause reads no rows)
            let live = st.seg.rows as u64 - st.deletes.as_ref().map_or(0, |d| d.len());
            let kr = match on_clauses && docs.len() < live && a.wants_key_range() {
                true => compile_seg(st).and_then(Result::ok).and_then(|c| c.as_key_range()),
                false => None,
            };
            let _t = crate::obs::timer(&trace, 2, "seg.aggs", || seg_attrs(st));
            timed_out |= !a.collect_in_time(&ctx, st, &docs, res.scores.as_deref(), kr)?;
        }
        if let Some(pf) = &req.post_filter {
            let _t = crate::obs::timer(&trace, 2, "seg.post_filter", || seg_attrs(st));
            match crate::util::cut_short(|| exec::filter_within(&ctx, pf, st, &docs)) {
                Some(d) => docs = d?,
                None => {
                    timed_out = true;
                    break;
                }
            }
        }
        total += docs.len();
        // ranking of the segment's matches (collapse groups or top k)
        let _t_rank = crate::obs::timer(&trace, 2, "seg.topk", || seg_attrs(st));
        // (a ranking that is cut short may have left the candidates half replaced; a group has its best one at any time)
        let kept = req.end().map(|_| cands.clone());
        let ranked = crate::util::cut_short(|| -> EsResult<()> {
            if let (Some(col), true) = (&req.collapse, k > 0) {
                let srcs = crate::scorefn::among(st, &docs, || key_sources(specs, &ctx, st))?;
                let group_src = collapse_source(col, &ctx, st)?;
                let multi = st.seg.multi.get(&collapse_field(col, ctx.mapping)?.col);
                let after_seg = after.map(|a| after_for_segment(specs, a, &srcs)).transpose()?;
                for row in &docs {
                    if multi.is_some_and(|m| !m.range(row).is_empty()) {
                        return Err(EsError::illegal(format!(
                            "failed to extract doc:{row}, the grouping field must be single valued"
                        )));
                    }
                    let score = res.scores.as_ref().map_or(f32::NAN, |s| s[row as usize]);
                    if score > max_score {
                        max_score = score;
                    }
                    let doc = doc_base + row as i64;
                    let shard_doc = ((shard_idx as i64) << 32) | doc;
                    let mut keys = make_keys(&srcs, row, score, doc, shard_doc);
                    if let Some(a) = &after_seg {
                        if cmp_keys(specs, &keys, a) != Ordering::Greater {
                            continue;
                        }
                    }
                    // the group value travels as one more key after the sort keys (see `Collapse`)
                    let group = make_key(&group_src, row, score, doc, shard_doc);
                    let gk = GroupKey::of(&group);
                    keys.push(group);
                    let cand = Cand {
                        keys,
                        shard_idx,
                        seg: si,
                        row,
                        score,
                        doc,
                    };
                    match groups.entry(gk) {
                        std::collections::hash_map::Entry::Vacant(e) => {
                            e.insert(cand);
                            crate::memgov::check_search("<collapse>")?;
                        }
                        std::collections::hash_map::Entry::Occupied(mut e) => {
                            // rows arrive in doc order: an equal candidate does not displace the earlier one
                            if cmp_keys(specs, &cand.keys, &e.get().keys) == Ordering::Less {
                                e.insert(cand);
                            }
                        }
                    }
                }
                return key_errors(&srcs);
            }
            if k > 0 {
                let native = ctx.new_exec
                    && crate::scorefn::among(st, &docs, || {
                        exec::topk::rank_segment(
                            &ctx,
                            st,
                            si,
                            doc_base,
                            shard_idx,
                            req,
                            specs,
                            k,
                            after,
                            &docs,
                            res.scores.as_deref(),
                            &mut cands,
                            &mut max_score,
                        )
                    })?;
                if !native {
                    #[cfg(test)]
                    if ctx.new_exec {
                        exec::topk::cov::bump(&exec::topk::cov::LOOP_LEGACY);
                    }
                    legacy_rank(
                        &mut lr,
                        &ctx,
                        st,
                        si,
                        doc_base,
                        &docs,
                        res.scores.as_deref(),
                        &mut cands,
                        &mut max_score,
                    )?;
                }
            } else if need_scores {
                if let Some(s) = &res.scores {
                    for row in &docs {
                        max_score = max_score.max(s[row as usize]);
                    }
                }
            }
            Ok(())
        });
        let Some(ranked) = ranked else {
            cands = kept.unwrap_or_default();
            timed_out = true;
            break;
        };
        ranked?;
        doc_base += st.seg.rows as i64;
    }
    if let Some(a) = agg.as_mut() {
        let _t = crate::obs::timer(&trace, 2, "shard.aggs.finish", || json!({"shard": t.shard}));
        timed_out |= !a.finish_collect(&ctx)?;
    }
    let t_trim = crate::obs::clock(&trace);
    if req.collapse.is_some() {
        cands = groups.into_values().collect();
    }
    trim(&mut cands, specs, k);
    crate::obs::stage(&trace, 2, "shard.trim", t_trim, || json!({"shard": t.shard}));
    if !req.rescore.is_empty() {
        let _t = crate::obs::timer(&trace, 2, "shard.rescore", || json!({"shard": t.shard}));
        let kept = req.end().map(|_| cands.clone());
        match crate::util::cut_short(|| apply_rescore(&ctx, t, req, &mut cands)) {
            Some(r) => r?,
            // (the order of the first pass stays)
            None => (cands, timed_out) = (kept.unwrap_or_default(), true),
        }
        max_score = cands.iter().map(|c| c.score).fold(f32::NEG_INFINITY, f32::max);
    }
    Ok(ShardResult {
        total,
        cands,
        aggs: agg,
        max_score,
        terminated,
        timed_out,
    })
}

/// State of the legacy ranking of a shard's segments (paths B–E: rows in order, one key ranked by a number with
/// block bounds, selection by row comparison, and the general path with `search_after`, scroll cursors and index
/// sorts), kept across the segments of the shard.
struct LegacyRank<'a> {
    req: &'a SearchReq,
    specs: &'a [SortSpec],
    k: usize,
    after: Option<&'a Vec<SK>>,
    shard_idx: usize,
    presorted: bool,
    uniform: bool,
    doc_order: bool,
    uni_score: Option<f32>,
    /// the keys of the k-th best candidate after the last trim (path E)
    worst: Option<Vec<SK>>,
}

/// The legacy ranking of one segment's matches `docs` (with their dense `scores`, if any): candidates go to
/// `cands`, the best score to `max_score`. The legacy executor ranks every segment so; the clause executor
/// falls back to it for the sorts `exec::topk` does not rank natively.
#[allow(clippy::too_many_arguments)]
fn legacy_rank(
    lr: &mut LegacyRank<'_>,
    ctx: &ShardCtx<'_>,
    st: &SegState,
    si: usize,
    doc_base: i64,
    docs: &RoaringBitmap,
    scores: Option<&[f32]>,
    cands: &mut Vec<Cand>,
    max_score: &mut f32,
) -> EsResult<()> {
    let (req, specs, k, after, shard_idx) = (lr.req, lr.specs, lr.k, lr.after, lr.shard_idx);
    let srcs = crate::scorefn::among(st, docs, || key_sources(specs, ctx, st))?;
    let after_seg = after.map(|a| after_for_segment(specs, a, &srcs)).transpose()?;
    let mut taken = 0usize;
    // segment order follows the column (the smallest value); a descending sort over a multi-valued
    // column orders by the largest one, so the shortcut does not hold for such a segment
    let presorted = lr.presorted
        && !srcs
            .first()
            .is_some_and(|s| matches!(s, KeySrc::FMax(..) | KeySrc::IMax(..) | KeySrc::SMax(..)));
    // every row has the same score and the sort is by score: the first k rows win (equal keys go by doc
    // order), and once k rows are held no later row can displace one
    // a scroll goes on after the last hit it returned: with equal keys that is a position, the shard and
    // the doc (see `Cursor::admits`)
    let score_of = |row: u32| lr.uni_score.or_else(|| scores.map(|s| s[row as usize]));
    let first_score = docs.min().and_then(score_of);
    let from_row: Option<u32> = match &req.cursor {
        None => Some(0),
        Some(c) => match (&c.keys[..], first_score) {
            ([SK::Score(x)], Some(s)) if lr.uniform && *x == s => Some(match c.shard_idx.cmp(&shard_idx) {
                Ordering::Less => 0,
                Ordering::Greater => u32::MAX,
                Ordering::Equal => (c.doc + 1 - doc_base).clamp(0, u32::MAX as i64) as u32,
            }),
            // by `_doc`: the docs after the cursor's, and its own doc number in the shards after its
            ([SK::I(d)], _) if lr.doc_order => {
                let first = d + (shard_idx <= c.shard_idx) as i64;
                Some((first - doc_base).clamp(0, u32::MAX as i64) as u32)
            }
            _ => None,
        },
    };
    if let (true, None, Some(from_row)) = (lr.uniform || lr.doc_order, after, from_row) {
        if cands.len() < k {
            let sd = |row: u32| ((shard_idx as i64) << 32) | (doc_base + row as i64);
            for row in docs.range(from_row..).take(k - cands.len()) {
                let score = score_of(row).unwrap_or(f32::NAN);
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
        }
        if let Some(s) = first_score {
            *max_score = max_score.max(s);
        }
        key_errors(&srcs)?;
        return Ok(());
    }
    // one key read from a column: every row is ranked by a number, ties go by row
    let ranked = match (req.cursor.is_none() && !presorted, &srcs[..], specs) {
        (true, [src], [spec]) => Rank::of(src, spec, scores),
        _ => None,
    };
    // `search_after`: only the rows ranked after its value (an equal one is not after it)
    let floor = match (&ranked, &after_seg) {
        (Some(r), Some(a)) => r.floor(&a[0], &specs[0]),
        (Some(_), None) => Some(None),
        (None, _) => None,
    };
    let mut done = false;
    if let (Some(rank), Some(floor)) = (ranked, floor) {
        let mut sel: Vec<(u64, u32)> = Vec::new();
        let mut thr = u64::MAX;
        let (mut seg_max, mut nan) = (f32::NEG_INFINITY, false);
        // without scores to collect, the blocks are read best first and the rest skipped once they can
        // hold no row better than the k-th held one (ranks, then rows: equal ranks go by row)
        let blocks = match (scores, &srcs[0]) {
            (None, KeySrc::I(dv, _) | KeySrc::F(dv, _) | KeySrc::S(dv, _)) => blocks_of(dv),
            _ => None,
        }
        .filter(|b| b.len() == st.seg.rows.div_ceil(BLK) as usize);
        if let Some(blocks) = blocks {
            let mut order: Vec<(u64, u32)> = Vec::with_capacity(blocks.len());
            for (i, b) in blocks.iter().enumerate() {
                let (best, worst) = rank.block_range(b);
                if floor.is_some_and(|f| worst <= f) {
                    continue;
                }
                // (no row at or before `search_after` counts)
                let best = floor.map_or(best, |f| best.max(f.saturating_add(1)));
                order.push((best, i as u32 * BLK));
            }
            order.sort_unstable();
            let full = docs.len() == st.seg.rows as u64;
            let mut cut: Option<(u64, u32)> = None;
            for (best, start) in order {
                if cut.is_some_and(|c| (best, start) > c) {
                    break;
                }
                let end = (start + BLK).min(st.seg.rows);
                let mut take = |row: u32| {
                    let r = rank.of_row(row);
                    if floor.is_some_and(|f| r <= f) || cut.is_some_and(|c| (r, row) > c) {
                        return;
                    }
                    sel.push((r, row));
                };
                if full {
                    (start..end).for_each(&mut take);
                } else {
                    docs.range(start..end).for_each(&mut take);
                }
                if sel.len() >= k && (cut.is_none() || sel.len() >= 2 * k + 64) {
                    sel.select_nth_unstable(k - 1);
                    sel.truncate(k);
                    cut = sel.iter().max().copied();
                }
            }
        } else {
            for_rows(docs, st.seg.rows, |row| {
                if let Some(s) = scores {
                    let v = s[row as usize];
                    seg_max = seg_max.max(v);
                    nan |= v.is_nan();
                }
                let r = rank.of_row(row);
                if floor.is_some_and(|f| r <= f) {
                    return;
                }
                // (a row ranked as the worst held one comes later, and loses)
                if r >= thr && sel.len() >= k {
                    return;
                }
                sel.push((r, row));
                if sel.len() > 4 * k + 1024 {
                    sel.select_nth_unstable(k - 1);
                    sel.truncate(k);
                    thr = sel.iter().map(|x| x.0).max().unwrap_or(u64::MAX);
                }
            });
        }
        if sel.len() > k {
            sel.select_nth_unstable(k - 1);
            sel.truncate(k);
        }
        // a NaN score is equal to every score: such a segment goes the way of the keys
        done = !(nan && matches!(rank, Rank::Score(..)));
        if done {
            *max_score = max_score.max(seg_max);
        }
        let sd = |row: u32| ((shard_idx as i64) << 32) | (doc_base + row as i64);
        for (_, row) in sel.into_iter().filter(|_| done) {
            let score = scores.map_or(f32::NAN, |s| s[row as usize]);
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
            trim(cands, specs, k);
        }
    }
    if done {
        return Ok(());
    }
    // (a key that a script or a distance gives is made once for a row, and kept with it)
    let costly = |s: &KeySrc| matches!(s, KeySrc::Script(..) | KeySrc::Geo(..));
    let any_costly = srcs.iter().any(costly);
    if after.is_none() && req.cursor.is_none() && !presorted && !any_costly {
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
        for (i, row) in docs.iter().enumerate() {
            if i % 1024 == 0 {
                crate::util::paced(1024 * specs.len());
            }
            let score = scores.map_or(f32::NAN, |s| s[row as usize]);
            if score > *max_score {
                *max_score = score;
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
            trim(cands, specs, k);
        }
        key_errors(&srcs)?;
        return Ok(());
    }
    // (a script that gives the first key is run on every row: on many at once)
    let mut ahead = matches!(srcs.first(), Some(KeySrc::Script(..))).then(|| docs.iter());
    let (mut made, mut at) = (Vec::new(), 0usize);
    const AHEAD: usize = 16 * crate::rowscript::PIECE;
    for row in docs {
        if presorted && taken >= k {
            break;
        }
        match any_costly {
            true => crate::util::in_time(),
            false => crate::util::paced(srcs.len()),
        }
        let score = scores.map_or(f32::NAN, |s| s[row as usize]);
        if score > *max_score {
            *max_score = score;
        }
        let doc = doc_base + row as i64;
        let first = match &mut ahead {
            None => None,
            Some(rows) => {
                if at % AHEAD == 0 {
                    let rows: Vec<u32> = rows.by_ref().take(AHEAD).collect();
                    made = script_keys(&srcs[0], &rows, scores);
                }
                let (part, i) = (at % AHEAD / crate::rowscript::PIECE, at % crate::rowscript::PIECE);
                at += 1;
                let key = made.get_mut(part).and_then(|l: &mut Vec<SK>| l.get_mut(i));
                key.map(|k| std::mem::replace(k, SK::S(None)))
            }
        };
        // cheap rejection: the first key is strictly worse than the worst of the best k — the row is not needed, keys are not built
        if let (Some(w), None, false) = (&lr.worst, after, costly(&srcs[0])) {
            let k0 = make_key(&srcs[0], row, score, doc, ((shard_idx as i64) << 32) | doc);
            if cmp_keys(&specs[..1], std::slice::from_ref(&k0), &w[..1]) == Ordering::Greater {
                continue;
            }
        }
        let shard_doc = ((shard_idx as i64) << 32) | doc;
        let keys = match first {
            None => make_keys(&srcs, row, score, doc, shard_doc),
            Some(first) => {
                // (most rows are not among the best by the script alone)
                if let (Some(w), None) = (&lr.worst, after) {
                    if cmp_keys(&specs[..1], std::slice::from_ref(&first), &w[..1]) == Ordering::Greater {
                        continue;
                    }
                }
                let mut keys = Vec::with_capacity(srcs.len());
                keys.push(first);
                keys.extend(srcs[1..].iter().map(|s| make_key(s, row, score, doc, shard_doc)));
                keys
            }
        };
        if let Some(a) = &after_seg {
            if cmp_keys(specs, &keys, a) != Ordering::Greater {
                continue;
            }
        }
        if let Some(c) = &req.cursor {
            if !c.admits(specs, &keys, shard_idx, doc) {
                continue;
            }
        }
        // shard rows go in increasing doc order: with equal keys a new row is worse than the worst of the best k
        if let Some(w) = &lr.worst {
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
            trim(cands, specs, k);
            lr.worst = cands.last().map(|c| c.keys.clone());
        }
    }
    key_errors(&srcs)?;
    Ok(())
}

pub(crate) fn cand_cmp(specs: &[SortSpec], a: &Cand, b: &Cand) -> Ordering {
    cmp_keys(specs, &a.keys, &b.keys)
        .then(a.shard_idx.cmp(&b.shard_idx))
        .then(a.doc.cmp(&b.doc))
}

pub(crate) fn trim(c: &mut Vec<Cand>, specs: &[SortSpec], k: usize) {
    if c.len() > k {
        if k > 0 {
            c.select_nth_unstable_by(k - 1, |a, b| cand_cmp(specs, a, b));
        }
        c.truncate(k);
    }
    c.sort_by(|a, b| cand_cmp(specs, a, b));
}

/// What a filter leaves of a source; None: nothing of it was asked for.
pub fn filter_source(src: &J, f: &SourceFilter) -> Option<J> {
    let mut path = String::new();
    match f {
        SourceFilter::All => Some(src.clone()),
        SourceFilter::None => None,
        SourceFilter::Filter {
            includes,
            excludes,
            reading: Reading::Tree,
            ..
        } => Some(match src {
            J::Object(m) => J::Object(tree_object(
                m,
                &mut path,
                Some(includes).filter(|i| !i.is_empty()),
                excludes,
            )),
            _ => src.clone(),
        }),
        SourceFilter::Filter {
            includes,
            excludes,
            reading: Reading::Text,
            ..
        } => {
            let shown = match includes.is_empty() {
                true => None,
                false => Some(only(src, &mut path, includes).unwrap_or_else(|| J::Object(Map::new()))),
            };
            if excludes.is_empty() {
                return shown.or_else(|| Some(src.clone()));
            }
            let left = without(shown.as_ref().unwrap_or(src), &mut path, excludes);
            Some(left.unwrap_or_else(|| J::Object(Map::new())))
        }
    }
}

/// Calls `f` with the path of each member of an object at `path`: a buffer the names are appended to, so that no text is
/// made per member.
fn members(m: &Map<String, J>, path: &mut String, mut f: impl FnMut(&str, &J, &mut String)) {
    let base = path.len();
    for (k, x) in m {
        if base > 0 {
            path.push('.');
        }
        path.push_str(k);
        f(k, x, path);
        path.truncate(base);
    }
}

/// The members of an object the masks keep ([`Reading::Tree`]). Without `inc` all of them are included. A named object or
/// list stays when nothing is left in it; another does not, and neither does an element of a list.
fn tree_object(m: &Map<String, J>, path: &mut String, inc: Option<&Masks>, exc: &Masks) -> Map<String, J> {
    let mut out = Map::new();
    members(m, path, |k, x, path| {
        let left = exc.look(path);
        let named = match inc.map_or(Look::Named, |i| i.look(path)) {
            _ if left == Look::Named => return,
            Look::No => return,
            look => look == Look::Named,
        };
        if named && left == Look::No {
            out.insert(k.to_string(), x.clone());
            return;
        }
        let below = inc.filter(|_| !named);
        let (y, empty) = match x {
            J::Object(o) => {
                let o = tree_object(o, path, below, exc);
                let empty = o.is_empty();
                (J::Object(o), empty)
            }
            J::Array(a) => {
                let a = tree_list(a, path, below, exc);
                let empty = a.is_empty();
                (J::Array(a), empty)
            }
            _ => (x.clone(), true),
        };
        if named || !empty {
            out.insert(k.to_string(), y);
        }
    });
    out
}

/// The elements of a list at `path`. (A list in a list is at the same path.)
fn tree_list(a: &[J], path: &mut String, inc: Option<&Masks>, exc: &Masks) -> Vec<J> {
    let mut out = Vec::new();
    for e in a {
        match e {
            J::Object(o) => out.extend(
                Some(tree_object(o, path, inc, exc))
                    .filter(|o| !o.is_empty())
                    .map(J::Object),
            ),
            J::Array(a) => out.extend(
                Some(tree_list(a, path, inc, exc))
                    .filter(|a| !a.is_empty())
                    .map(J::Array),
            ),
            _ if inc.is_none() => out.push(e.clone()),
            _ => {}
        }
    }
    out
}

/// What `inc` names below `path` ([`Reading::Text`]); None: nothing.
fn only(v: &J, path: &mut String, inc: &Masks) -> Option<J> {
    match v {
        J::Object(m) => {
            let mut out = Map::new();
            members(m, path, |k, x, path| {
                let y = match inc.look(path) {
                    Look::Named => Some(x.clone()),
                    Look::Deeper => only(x, path, inc),
                    Look::No => None,
                };
                out.extend(y.map(|y| (k.to_string(), y)));
            });
            (!out.is_empty()).then_some(J::Object(out))
        }
        J::Array(a) => {
            let out: Vec<J> = a.iter().filter_map(|e| only(e, path, inc)).collect();
            (!out.is_empty()).then_some(J::Array(out))
        }
        _ => None,
    }
}

/// What is left at `path` without what `exc` names below it ([`Reading::Text`]); None: nothing, though there was something.
fn without(v: &J, path: &mut String, exc: &Masks) -> Option<J> {
    match v {
        J::Object(m) if !m.is_empty() => {
            let mut out = Map::new();
            members(m, path, |k, x, path| {
                let y = match exc.look(path) {
                    Look::Named => None,
                    Look::Deeper => without(x, path, exc),
                    Look::No => Some(x.clone()),
                };
                out.extend(y.map(|y| (k.to_string(), y)));
            });
            (!out.is_empty()).then_some(J::Object(out))
        }
        J::Array(a) if !a.is_empty() => {
            let out: Vec<J> = a.iter().filter_map(|e| without(e, path, exc)).collect();
            (!out.is_empty()).then_some(J::Array(out))
        }
        _ => Some(v.clone()),
    }
}

#[cfg(test)]
mod source_filter_tests {
    use super::*;

    /// A long and a double of one value are equal, below zero as well; only the zero of a double may be below that of a
    /// long.
    #[test]
    fn longs_and_doubles_have_one_order() {
        use Ordering::*;
        for (i, d, is) in [
            (-1, -1.0, Equal),
            (-1, -1.5, Greater),
            (-2, -1.5, Less),
            (0, -0.5, Greater),
            (0, 0.0, Equal),
            (0, -0.0, Greater),
            (1, 1.0, Equal),
            (1, 1.5, Less),
            (i64::MIN, -9_223_372_036_854_775_808.0, Equal),
            (i64::MAX, 9_223_372_036_854_775_808.0, Less),
            (i64::MAX, f64::NAN, Less),
        ] {
            assert_eq!(cmp_long(i, d), is, "{i} {d}");
        }
    }

    fn filtered(doc: &J, inc: &str, exc: &str, tree: bool) -> J {
        let list = |s: &str| s.split(' ').filter(|m| !m.is_empty()).map(String::from).collect();
        filter_source(doc, &SourceFilter::read(list(inc), list(exc), tree).unwrap()).unwrap()
    }

    /// Answers of Elasticsearch 9.5.7: of `GET _doc` and `_search`, and of `_update`, which has the document as an object.
    #[test]
    fn sources_are_filtered_as_in_elasticsearch() {
        let x = json!({"a": {"x": {"b": 1, "c": 2}, "b": 3}, "b": 4});
        let dots = json!({"a": {"b.c": 1, "b": {"c": 2, "d": 3}}});
        let list = json!({"a": [1, {"b": 1}, [2, {"b": 3}]]});
        let deep = json!({"a": {"b": {"c": {"d": 1}}}});
        for (doc, inc, exc, text, tree) in [
            (
                &x,
                "*.b",
                "",
                json!({"a": {"b": 3}}),
                json!({"a": {"x": {"b": 1}, "b": 3}}),
            ),
            (
                &x,
                "*b",
                "",
                json!({"b": 4}),
                json!({"a": {"x": {"b": 1}, "b": 3}, "b": 4}),
            ),
            (&x, "a*c", "", json!({}), json!({"a": {"x": {"c": 2}}})),
            (
                &x,
                "a.*.b",
                "",
                json!({"a": {"x": {"b": 1}}}),
                json!({"a": {"x": {"b": 1}}}),
            ),
            (
                &x,
                "",
                "*.b",
                json!({"a": {"x": {"c": 2}}, "b": 4}),
                json!({"a": {"x": {"c": 2}}, "b": 4}),
            ),
            (&x, "", "a.*", json!({"a": {}, "b": 4}), json!({"a": {}, "b": 4})),
            (
                &x,
                "*b",
                "*c",
                json!({"a": {"x": {"b": 1}, "b": 3}, "b": 4}),
                json!({"a": {"x": {"b": 1}, "b": 3}, "b": 4}),
            ),
            (
                &dots,
                "a.b.c",
                "",
                json!({"a": {"b.c": 1, "b": {"c": 2}}}),
                json!({"a": {"b.c": 1, "b": {"c": 2}}}),
            ),
            (&dots, "", "a.b", json!({}), json!({"a": {}})),
            (
                &list,
                "a.b",
                "",
                json!({"a": [{"b": 1}, [{"b": 3}]]}),
                json!({"a": [{"b": 1}, [{"b": 3}]]}),
            ),
            (&list, "", "a.b", json!({"a": [1, [2]]}), json!({"a": [1, [2]]})),
            (&deep, "", "a.b.c", json!({}), json!({"a": {"b": {}}})),
            (&deep, "a.b.c", "a.b.c.d", json!({}), json!({"a": {"b": {"c": {}}}})),
            (&json!({"a": [{}]}), "", "a.b", json!({"a": [{}]}), json!({"a": []})),
            (
                &json!({"a": [{"b": 1}, {}]}),
                "",
                "a.b",
                json!({"a": [{}]}),
                json!({"a": []}),
            ),
            (&json!({"a?": 1, "ab": 2}), "a?", "", json!({"a?": 1}), json!({"a?": 1})),
            (
                &json!({"a": {"b": {}}}),
                "a.b",
                "",
                json!({"a": {"b": {}}}),
                json!({"a": {"b": {}}}),
            ),
        ] {
            assert_eq!(
                filtered(doc, inc, exc, false),
                text,
                "{doc} includes [{inc}] excludes [{exc}]"
            );
            assert_eq!(
                filtered(doc, inc, exc, true),
                tree,
                "{doc} includes [{inc}] excludes [{exc}] of an update"
            );
        }
    }

    /// The same by many masks, which are looked up in another way.
    #[test]
    fn many_masks_filter_as_few_do() {
        let doc = json!({
            "a": 1, "ab": {"c": 2, "cd": {"e": 3, "f": [1, 2]}}, "b": {"a": 4, "x.y": 5}, "long_name": "v",
            "n": {"m": {"k": {"deep": true}}}, "arr": [1, {"c": 2}, 3]
        });
        let masks = [
            "a",
            "ab.c",
            "ab.cd.e",
            "a*",
            "*.c",
            "ab.*",
            "*",
            "b.x.y",
            "n.*.k",
            "n.m.k.deep",
            "*.cd.f",
            "zz",
            "ab.c*",
            "*b",
            "arr",
        ];
        let others: String = (0..40).map(|n| format!(" *none{n}*x")).collect();
        for inc in masks {
            for exc in std::iter::once("").chain(masks) {
                for tree in [false, true] {
                    let few = filtered(&doc, inc, exc, tree || exc.is_empty());
                    let many = filtered(&doc, &format!("{inc}{others}"), exc, tree || exc.is_empty());
                    assert_eq!(few, many, "includes [{inc}] excludes [{exc}]");
                }
            }
        }
    }

    #[test]
    fn masks_reach_into_arrays_of_objects() {
        let doc = json!({"items": [{"id": 1, "secret": "x", "tags": ["a"]}, {"id": 2}, 7], "other": 1});
        let filter = |inc: &[&str], exc: &[&str]| {
            filter_source(
                &doc,
                &SourceFilter::of(
                    inc.iter().map(|s| s.to_string()).collect(),
                    exc.iter().map(|s| s.to_string()).collect(),
                )
                .unwrap(),
            )
            .unwrap()
        };
        assert_eq!(filter(&["items.id"], &[]), json!({"items": [{"id": 1}, {"id": 2}]}));
        assert_eq!(filter(&["items.tags"], &[]), json!({"items": [{"tags": ["a"]}]}));
        assert_eq!(
            filter(&["items"], &["items.secret"]),
            json!({"items": [{"id": 1, "tags": ["a"]}, {"id": 2}, 7]})
        );
        assert_eq!(filter(&["items.nope"], &[]), json!({}));
    }
}

/// `rank_feature` fields keep no doc values.
pub fn rank_feature_no_values(t: &str) -> EsError {
    if t == "histogram" {
        // (its aggregations are not implemented)
        return EsError::unsupported("sorting, scripting or aggregating on [histogram] fields");
    }
    EsError::illegal(format!("[{t}] fields do not support sorting, scripting or aggregating"))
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
    // (a sum of many large ones)
    if s.is_infinite() {
        return J::String(if s > 0.0 { "Infinity" } else { "-Infinity" }.into());
    }
    let s = crate::util_fmt::float_digits(s);
    serde_json::Number::from_f64(s).map_or(J::Null, J::Number)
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
    /// [`ShardExec::fetch`] with the hits serialized ([`fetch_serialized`]); `None` — not available for this
    /// executor or request, `fetch` is used.
    fn fetch_serialized(&self, _page: &[Cand], _req: &SearchReq, _specs: &[SortSpec]) -> Option<EsResult<Vec<J>>> {
        None
    }
    /// Decodes the `_source` blocks a page needs and the cache does not hold, in parallel on `pool`, when they are
    /// worth it ([`warm_sources`]). Only an optimization: the fetch reads what is missing itself.
    fn warm(&self, _page: &[Cand], _req: &SearchReq, _pool: &rayon::ThreadPool) {}
    /// (index, shard number, node) — for describing failures
    fn describe(&self, i: usize) -> (String, u32, String);
    /// Identity of a segment of a shard's snapshot that stays valid between two query phases of one
    /// request; `None` — the executor does not hold the snapshots (remote copies), so a request cannot be
    /// answered in two phases.
    fn seg_key(&self, _shard: usize, _seg: usize) -> Option<usize> {
        None
    }
    /// The uuid of the index of a shard.
    fn index_uuid(&self, i: usize) -> String;
    /// The executor of a search for the hits of one group of this one, on the same documents: `group` is what they have
    /// in common, `page` the options of the page.
    fn of_group<'b>(&'b self, group: &J, page: &Map<String, J>, end: Option<Instant>) -> Box<dyn ShardExec + 'b>;
    /// Whether [`ShardExec::seg_key`] is available.
    fn pins_segments(&self) -> bool {
        false
    }
    /// The segments of all shards of the request (`None` — not held by the executor).
    fn all_segments(&self) -> Option<AllSegments> {
        None
    }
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

pub static REQ_CACHE: rdb_common::sync::LazyLock<rdb_common::sync::Mutex<ReqCache>> =
    rdb_common::sync::LazyLock::new(|| {
        rdb_common::sync::Mutex::new(ReqCache {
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
    /// How many entries have `part` in their key: what tells those of one test from the others.
    #[cfg(test)]
    pub fn of(&self, part: &str) -> usize {
        self.map.keys().filter(|k| k.contains(part)).count()
    }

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
    /// Bytes an entry may have at most.
    pub fn largest(&self) -> usize {
        self.cap / 8
    }
    pub fn put(&mut self, k: String, v: Vec<u8>) {
        if v.len() + k.len() > self.largest() {
            return;
        }
        self.tick += 1;
        let kl = k.len();
        self.bytes += v.len() + kl;
        if let Some(old) = self.map.insert(k, (Arc::new(v), self.tick)) {
            self.bytes -= old.0.len() + kl;
        }
        if self.bytes > self.cap {
            self.make_room();
        }
    }
    /// Drops the entries used the longest ago until an eighth of the cache is free: they are all looked at for that,
    /// and with room for many the next look is as many entries away.
    fn make_room(&mut self) {
        let mut ages: Vec<(u64, usize)> = self.map.iter().map(|(k, (v, at))| (*at, k.len() + v.len())).collect();
        ages.sort_unstable();
        let (room, mut left, mut oldest) = (self.cap - self.cap / 8, self.bytes, 0);
        for (at, n) in ages {
            if left <= room {
                break;
            }
            left -= n;
            oldest = at;
        }
        let before = self.map.len();
        self.map.retain(|_, (_, at)| *at > oldest);
        self.evictions += (before - self.map.len()) as u64;
        self.bytes = left;
    }
    /// Drops all entries: their keys name shard snapshots, which are unique within one run of a server only.
    pub fn clear(&mut self) {
        self.map.clear();
        self.bytes = 0;
    }
    pub fn stats(&self) -> (usize, usize, u64, u64, u64) {
        (self.map.len(), self.bytes, self.hits, self.misses, self.evictions)
    }
}

/// The keys of [`REQ_CACHE`] whose answers are being made.
#[derive(Default)]
pub struct Making(
    rdb_common::sync::Mutex<std::collections::HashSet<String>>,
    rdb_common::sync::Condvar,
);

pub static MAKING: rdb_common::sync::LazyLock<Making> = rdb_common::sync::LazyLock::new(Making::default);

/// One makes the answer of a key until this is dropped.
pub struct Made<'a>(&'a Making, String);

impl Drop for Made<'_> {
    fn drop(&mut self) {
        self.0 .0.lock().unwrap_or_else(|p| p.into_inner()).remove(&self.1);
        self.0 .1.notify_all();
    }
}

impl Making {
    /// `Some`: nobody is at work at the key, the caller is now. `None`: somebody was, and has come to an end, or takes
    /// longer than anybody should wait.
    pub fn begin(&self, key: &str) -> Option<Made<'_>> {
        /// (whoever waits keeps a thread of the server)
        const LONGEST: std::time::Duration = std::time::Duration::from_secs(30);
        let end = Instant::now() + LONGEST;
        let mut keys = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if keys.insert(key.to_string()) {
            return Some(Made(self, key.to_string()));
        }
        while keys.contains(key) && Instant::now() < end {
            // (the client of this one may go meanwhile)
            let short = std::time::Duration::from_millis(50);
            keys = self.1.wait_timeout(keys, short).unwrap_or_else(|p| p.into_inner()).0;
            drop(keys);
            crate::util::in_time();
            keys = self.0.lock().unwrap_or_else(|p| p.into_inner());
        }
        None
    }
}

/// The text of a request as a key of the cache: a long one by its hash. The key is copied for every shard and compared
/// under the lock of the cache.
pub fn short_key(k: String) -> String {
    use sha2::Digest;
    match k.len() > 1024 {
        true => format!("#{}", crate::s3::hex(&sha2::Sha256::digest(k.as_bytes()))),
        false => k,
    }
}

/// Bytes written up to a size; a write past it fails.
struct AtMost(Vec<u8>, usize);

impl std::io::Write for AtMost {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        if self.0.len() + b.len() > self.1 {
            return Err(std::io::ErrorKind::OutOfMemory.into());
        }
        self.0.extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// [`run_shard`] through the cache of requests. `base`: what the result depends on besides the shard and its version.
pub fn cached(
    t: &Target,
    i: usize,
    base: &str,
    (req, specs, k, after): (&SearchReq, &[SortSpec], usize, Option<&Vec<SK>>),
) -> EsResult<ShardResult> {
    // (what is cached is reused by later requests: the shard counts on its own, and leaves out nothing for what others found)
    let run_shard = |t, i, req, specs, k, after| {
        crate::exec::topk::with_bound(None, || {
            crate::exec::window::with_total(None, || run_shard(t, i, req, specs, k, after))
        })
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
    // (a result too large for the cache is not serialized to its end)
    let largest = REQ_CACHE.lock().map_or(0, |c| c.largest());
    let mut b = AtMost(Vec::new(), largest);
    if !r.timed_out && bincode::serialize_into(&mut b, &r).is_ok() {
        if let Ok(mut c) = REQ_CACHE.lock() {
            c.put(key, b.0);
        }
    }
    Ok(r)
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
        match &self.1 {
            Some(base) => cached(t, i, base, (req, specs, k, after)),
            None => run_shard(t, i, req, specs, k, after),
        }
    }
    fn fetch(&self, page: &[Cand], req: &SearchReq, specs: &[SortSpec]) -> EsResult<Vec<J>> {
        fetch(self.0, page, req, specs)
    }
    fn warm(&self, page: &[Cand], req: &SearchReq, pool: &rayon::ThreadPool) {
        let source = matches!(req.stored, Stored::Default) && !matches!(req.source, SourceFilter::None);
        if source && !crate::exec::legacy_enabled() && pool.current_num_threads() > 1 {
            warm_sources(page, |c| &self.0[c.shard_idx].snap.segs[c.seg].seg, pool);
        }
    }
    fn fetch_serialized(&self, page: &[Cand], req: &SearchReq, specs: &[SortSpec]) -> Option<EsResult<Vec<J>>> {
        let views: Vec<FetchTarget<'_>> = self
            .0
            .iter()
            .map(|t| FetchTarget {
                index: &t.index,
                shard: t.shard,
                snap: &t.snap,
            })
            .collect();
        fetch_serialized(&views, page, req, specs)
    }
    fn describe(&self, i: usize) -> (String, u32, String) {
        (
            self.0[i].index.name.clone(),
            self.0[i].shard,
            crate::obs::node_id().to_string(),
        )
    }
    fn pins_segments(&self) -> bool {
        true
    }
    fn index_uuid(&self, i: usize) -> String {
        self.0[i].index.uuid.clone()
    }
    // (without a cache: its key is the text of the request)
    fn of_group<'b>(&'b self, _: &J, _: &Map<String, J>, _: Option<Instant>) -> Box<dyn ShardExec + 'b> {
        Box::new(Local(self.0, None))
    }
    fn all_segments(&self) -> Option<AllSegments> {
        let mut by_index: std::collections::HashMap<String, Vec<SegState>> = Default::default();
        for t in self.0 {
            by_index
                .entry(t.index.uuid.clone())
                .or_default()
                .extend(t.snap.segs.iter().cloned());
        }
        Some(AllSegments(
            by_index.into_iter().map(|(k, v)| (k, Arc::new(v))).collect(),
        ))
    }
    fn seg_key(&self, shard: usize, seg: usize) -> Option<usize> {
        // the targets pin their snapshots: a segment is where it was for the whole request
        let st = self.0.get(shard)?.snap.segs.get(seg)?;
        Some(Arc::as_ptr(&st.seg) as usize)
    }
}

/// Sort order of the request (by default — _score desc).
pub fn effective_specs(req: &SearchReq) -> Vec<SortSpec> {
    let mut specs = req.sort.clone();
    if specs.is_empty() {
        specs.push(SortSpec::score());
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
    allow_partial: bool,
) -> EsResult<(J, Vec<Cand>)> {
    search_with(&Local(targets, cache_key), req, pool, allow_partial)
}

/// The shards of a request, taken one at a time by the threads that work for it ([`search_with`]). The pool
/// thread that runs the request starts two helper tasks and takes shards itself; each helper starts one more
/// when it begins while shards are left. Cheap shards (a `match_all` page, a selective term) are done before
/// many pool threads are woken: a thread woken from sleep costs more than such a shard, and the first thread
/// paid one wake-up per shard when every shard was its own task. Expensive ones still spread over the pool.
struct ShardClaim<'a> {
    next: std::sync::atomic::AtomicUsize,
    /// helper tasks spawned (at most one per shard after the first)
    helpers: std::sync::atomic::AtomicUsize,
    n: usize,
    run: &'a (dyn Fn(usize) + Sync),
}

impl<'a> ShardClaim<'a> {
    /// Helpers the first thread starts.
    const FIRST_HELPERS: usize = 2;

    /// Runs the shards: on the thread of the request, with helpers on the pool of `sc`.
    fn work<'s>(&'s self, sc: &rayon::ScopeFifo<'s>)
    where
        'a: 's,
    {
        self.spawn(sc, Self::FIRST_HELPERS);
        self.take();
    }

    /// Spawns up to `k` helpers while at least two shards are left (the spawning thread takes one of them).
    fn spawn<'s>(&'s self, sc: &rayon::ScopeFifo<'s>, k: usize)
    where
        'a: 's,
    {
        use std::sync::atomic::Ordering::Relaxed;
        for _ in 0..k {
            if self.next.load(Relaxed) + 1 >= self.n || self.helpers.fetch_add(1, Relaxed) + 1 >= self.n {
                break;
            }
            sc.spawn_fifo(move |sc| {
                self.spawn(sc, 1);
                self.take();
            });
        }
    }

    /// Takes shards until none are left.
    fn take(&self) {
        loop {
            let i = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if i >= self.n {
                break;
            }
            (self.run)(i);
        }
    }
}

/// Search via an executor. `allow_partial` — like allow_partial_search_results in ES: if some shards fail,
/// a response with `_shards.failed` and `failures`, otherwise an error.
/// Shards that failed in one pass of a search, or had no time: the answer, which the last pass gives, tells of them.
/// A shard that failed is not asked again, as in Elasticsearch.
#[derive(Debug, Default)]
pub struct Passes {
    failed: rdb_common::sync::Mutex<std::collections::HashMap<usize, EsError>>,
    timed_out: std::sync::atomic::AtomicBool,
}

impl Passes {
    fn failed(&self) -> rdb_common::sync::MutexGuard<'_, std::collections::HashMap<usize, EsError>> {
        self.failed.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Takes over what another pass has to tell.
    pub(crate) fn join(&self, of: &Passes) {
        let mut all = self.failed();
        for (i, e) in of.failed().drain() {
            all.entry(i).or_insert(e);
        }
        let late = of.timed_out.load(std::sync::atomic::Ordering::Relaxed);
        self.timed_out.fetch_or(late, std::sync::atomic::Ordering::Relaxed);
    }
}

pub fn search_with(
    exec: &dyn ShardExec,
    req: &SearchReq,
    pool: &rayon::ThreadPool,
    allow_partial: bool,
) -> EsResult<(J, Vec<Cand>)> {
    let serialized = take_serialized_hits();
    let _usage = crate::usage::search();
    if let Some(knn) = &req.knn {
        return crate::vectors::search(exec, req, knn, pool, allow_partial);
    }
    if let Some(rank) = &req.rank {
        return crate::retrievers::search(exec, req, rank, pool, allow_partial);
    }
    let mut specs = req.sort.clone();
    if specs.is_empty() {
        specs.push(SortSpec::score());
    }
    // a rescorer needs its whole window from every shard, however short the page is
    let k = (req.from + req.size).max(if req.size == 0 {
        0
    } else {
        req.rescore.iter().map(|r| r.window).max().unwrap_or(0)
    });
    if req.search_after.is_some() && req.sort.is_empty() {
        return Err(EsError::illegal("Sort must contain at least one field."));
    }
    let after = req.search_after.as_ref().map(|a| after_keys(&specs, a)).transpose()?;
    let n = exec.shards();
    let shard_nanos: Vec<std::sync::atomic::AtomicU64> = (0..n).map(|_| std::sync::atomic::AtomicU64::new(0)).collect();
    // shards — as tasks in arrival order (FIFO): tasks of earlier requests are not displaced by new ones
    let slots: Vec<rdb_common::sync::Mutex<Option<EsResult<ShardResult>>>> =
        (0..n).map(|_| rdb_common::sync::Mutex::new(None)).collect();
    let trace = crate::obs::current();
    // stage `query`: all shards, until the last one is done (a span of level 1 per shard)
    let t_query = crate::obs::clock(&trace);
    // query stage per shard: index/shard metric and a trace span
    // the executor choice travels with the shard tasks
    let mode = crate::exec::Mode::current();
    let timed_shard = |i: usize, specs: &[SortSpec], after: Option<&Vec<SK>>| -> EsResult<ShardResult> {
        if let Some(e) = req.passes.as_ref().and_then(|p| p.failed().get(&i).cloned()) {
            return Err(e);
        }
        let t0 = Instant::now();
        // the trace is visible in the pool thread (the remote executor passes traceparent to the shard's node)
        crate::memgov::begin_other();
        // (a shard that is ended for want of memory is a failed shard, as one that says so itself)
        let r = crate::memgov::guarded(|| crate::obs::with_current(&trace, || exec.query(i, req, specs, k, after)));
        let (index, shard, node) = exec.describe(i);
        let sh = shard.to_string();
        // (an index of one request would leave a series of its own)
        if !crate::percolate::is_live(&index) {
            crate::obs::observe(
                "search_shard_seconds",
                &[("stage", "query"), ("index", &index), ("shard", &sh)],
                t0.elapsed(),
            );
        }
        shard_nanos[i].store(t0.elapsed().as_nanos() as u64, std::sync::atomic::Ordering::Relaxed);
        if let Some(t) = &trace {
            t.span_at(
                1,
                "shard.query",
                t0,
                Instant::now(),
                json!({"index": index, "shard": shard, "node": node, "ok": r.is_ok()}),
            );
        }
        r
    };
    // the bound the shards of a sorted request share (exec::topk)
    let new_exec = mode.run(|| !crate::exec::legacy_enabled());
    let bound = (new_exec && n > 1).then(|| Arc::new(crate::exec::topk::SharedBound::default()));
    // the count of matches the shards share (exec::window::SharedTotal)
    let shared_total = (new_exec && n > 1 && req.track_total.is_some_and(|t| t != u64::MAX))
        .then(|| Arc::new(std::sync::atomic::AtomicU64::new(0)));
    let timed = |i: usize, specs: &[SortSpec], after: Option<&Vec<SK>>| -> EsResult<ShardResult> {
        mode.run(|| {
            crate::exec::topk::with_bound(bound.clone(), || {
                crate::exec::window::with_total(shared_total.clone(), || timed_shard(i, specs, after))
            })
        })
    };
    if n == 1 {
        // on the pool as well: the shard runs its segments as pool tasks
        let r = pool.install(|| timed(0, &specs, after.as_ref()));
        *slots[0].lock().unwrap_or_else(|p| p.into_inner()) = Some(r);
    } else {
        // (shards are taken in order: those of earlier requests are not displaced by new ones, the pool's
        // queues are FIFO)
        let run = |i: usize| {
            *slots[i].lock().unwrap_or_else(|p| p.into_inner()) = Some(timed(i, &specs, after.as_ref()));
        };
        let claim = ShardClaim {
            next: std::sync::atomic::AtomicUsize::new(0),
            helpers: std::sync::atomic::AtomicUsize::new(0),
            n,
            run: &run,
        };
        pool.scope_fifo(|sc| claim.work(sc));
    }
    let results: Vec<EsResult<ShardResult>> = slots
        .into_iter()
        .map(|m| {
            m.into_inner()
                .unwrap_or_else(|p| p.into_inner())
                .unwrap_or_else(|| Err(EsError::new(500, "exception", "shard task lost")))
        })
        .collect();
    crate::obs::stage(&trace, 0, "query", t_query, || json!({"shards": n}));
    let mut results = results;
    // A shard that failed took its candidates with it: where the others left out hits for them, or stopped counting for
    // what it had counted, they are asked again, each for itself.
    let whole = |r: &EsResult<ShardResult>| r.as_ref().map_or(0, |r| r.total);
    unfit_indices(exec, &mut results);
    if allow_partial && results.iter().any(Result::is_err) && results.iter().any(Result::is_ok) {
        let pruned = bound
            .as_ref()
            .and_then(|b| b.shard())
            .is_some_and(|i| results[i].is_err());
        let counted = shared_total.as_ref().is_some_and(|t| {
            let limit = req.track_total.unwrap_or(0);
            t.load(std::sync::atomic::Ordering::Relaxed) >= limit && results.iter().map(whole).sum::<u64>() < limit
        });
        if pruned || counted {
            if let Some(t) = &shared_total {
                t.store(0, std::sync::atomic::Ordering::Relaxed);
            }
            for (i, r) in results.iter_mut().enumerate().filter(|(_, r)| r.is_ok()) {
                *r = pool.install(|| mode.run(|| timed_shard(i, &specs, after.as_ref())));
            }
        }
    }
    // (an error says in which index it is)
    unfit_indices(exec, &mut results);
    for (i, r) in results.iter_mut().enumerate() {
        if let Err(e) = r {
            if e.at_request || e.status == 403 {
                return Err(e.clone());
            }
            if e.status == 400 {
                *e = crate::api::in_index(e.clone(), &exec.describe(i).0, &exec.index_uuid(i));
                // (a pass of a larger search that does not tell of it: what it leaves out would be missed without a word)
                if req.page_only && req.passes.is_none() && !is_unmapped_sort(e) {
                    return Err(e.clone());
                }
            }
        }
    }
    // stage `merge`: the shard results into one ranked page
    let t_merge = crate::obs::clock(&trace);
    let mut total = 0u64;
    let mut lists: Vec<Vec<Cand>> = Vec::new();
    let mut shard_aggs = Vec::new();
    let mut max_score = f32::NEG_INFINITY;
    let mut failures = Failures::default();
    let mut failed = 0usize;
    let mut first_err: Option<EsError> = None;
    let mut only_400 = true;
    let (mut terminated, mut timed_out) = (false, false);
    for (i, r) in results.into_iter().enumerate() {
        let r = match r {
            Ok(r) => r,
            Err(e) => {
                if let Some(p) = &req.passes {
                    p.failed().entry(i).or_insert_with(|| e.clone());
                }
                let (index, shard, node) = exec.describe(i);
                failed += 1;
                add_failure(&mut failures, &e, &index, shard, &node);
                only_400 &= e.status == 400;
                first_err.get_or_insert(e);
                continue;
            }
        };
        total += r.total;
        terminated |= r.terminated;
        timed_out |= r.timed_out;
        max_score = max_score.max(r.max_score);
        lists.push(r.cands);
        if let Some(a) = r.aggs {
            shard_aggs.push(a);
        }
    }
    if let Some(p) = &req.passes {
        timed_out |= p.timed_out.fetch_or(timed_out, std::sync::atomic::Ordering::Relaxed);
    }
    let mut all: Vec<Cand> = if new_exec && req.collapse.is_none() {
        // the lists are sorted: a k-way merge of the page (exec::reduce)
        crate::exec::reduce::merge(lists, &specs, req.from.saturating_add(req.size))
    } else {
        let mut all: Vec<Cand> = lists.into_iter().flatten().collect();
        all.sort_by(|a, b| cand_cmp(&specs, a, b));
        all
    };
    if req.collapse.is_some() {
        // every shard sent its best candidate per group: the first one in the merged order wins
        let mut seen = std::collections::HashSet::new();
        all.retain(|c| c.keys.last().is_none_or(|g| seen.insert(GroupKey::of(g))));
    }
    let page: Vec<Cand> = all.into_iter().skip(req.from).take(req.size).collect();
    if let Some(e) = first_err {
        if !allow_partial || failed == n {
            // (shards over the query memory: 429, the status of their error, with it as the cause)
            let breaker = e.typ == "circuit_breaking_exception";
            if only_400 && failed == n {
                // (one reason: the caller says what failed)
                if failures.0.len() == 1 && !is_unmapped_sort(&e) {
                    return Err(e);
                }
                let mut err = EsError::shard_failure(e, "");
                err.extra
                    .iter_mut()
                    .filter(|x| x.0 == "failed_shards")
                    .for_each(|x| x.1 = J::Array(failures.0.clone()));
                return Err(err);
            }
            let mut err = EsError::new(
                match (breaker, only_400) {
                    (true, _) => 429,
                    (_, true) => 400,
                    // (a Java exception out of a script)
                    _ if matches!(
                        e.typ.as_str(),
                        "class_cast_exception" | "null_pointer_exception" | "runtime_exception"
                    ) =>
                    {
                        500
                    }
                    // (a scroll or a point in time that was closed, or whose time is over)
                    _ if failures
                        .0
                        .iter()
                        .all(|f| f["reason"]["type"] == "search_context_missing_exception") =>
                    {
                        404
                    }
                    _ => 503,
                },
                "search_phase_execution_exception",
                "all shards failed",
            );
            if failed < n {
                err.reason = match only_400 {
                    true => "Partial shards failure".into(),
                    false => "Search rejected due to missing shards".into(),
                };
            }
            err.extra = vec![
                ("phase".into(), J::String("query".into())),
                ("grouped".into(), J::Bool(true)),
                ("failed_shards".into(), J::Array(failures.0)),
            ];
            if breaker {
                err.extra.push(("caused_by".into(), J::Object(e.cause())));
            }
            err.inner = Some(Box::new(e));
            return Err(err);
        }
    }
    crate::obs::stage(&trace, 0, "merge", t_merge, || json!({"page": page.len()}));
    if req.page_only {
        return Ok((J::Null, page));
    }
    let t_fetch = Instant::now();
    // a large page on the pool, where it is fetched in parallel parts (a small one stays on this thread: the
    // hand-over to the pool costs more than its fetch)
    let fetch = |page: &[Cand]| match serialized.then(|| exec.fetch_serialized(page, req, &specs)).flatten() {
        Some(r) => r,
        None => exec.fetch(page, req, &specs),
    };
    exec.warm(&page, req, pool);
    let fetched = if page.len() >= PAR_FETCH {
        pool.install(|| crate::obs::with_current(&trace, || mode.run(|| fetch(&page))))
    } else {
        fetch(&page)
    };
    timed_out |= !req.runtime_fields.is_empty() && req.is_late();
    let (mut hits, page) = match fetched {
        Ok(hits) => (hits, page),
        Err(e) if e.status == 403 || e.at_request || !allow_partial || n == 1 => return Err(e),
        // a shard that cannot give its hits is a failed one: the page has those of the others
        Err(_) => {
            let mut by_shard: crate::btree::BTreeMap<usize, Vec<(usize, Cand)>> = Default::default();
            for (at, c) in page.iter().enumerate() {
                by_shard.entry(c.shard_idx).or_default().push((at, c.clone()));
            }
            let mut there: Vec<(usize, J, Cand)> = Vec::new();
            for (i, of) in by_shard {
                let (at, cands): (Vec<usize>, Vec<Cand>) = of.into_iter().unzip();
                match fetch(&cands) {
                    Ok(hits) => there.extend(at.into_iter().zip(hits).zip(cands).map(|((a, h), c)| (a, h, c))),
                    Err(e) if e.status != 403 && !e.at_request && failed + 1 < n => {
                        let (index, shard, node) = exec.describe(i);
                        failed += 1;
                        let e = crate::api::in_index(e, &index, &exec.index_uuid(i));
                        add_failure(&mut failures, &e, &index, shard, &node);
                    }
                    Err(e) => return Err(e),
                }
            }
            there.sort_by_key(|x| x.0);
            there.into_iter().map(|(_, h, c)| (h, c)).unzip()
        }
    };
    if let Some(col) = req.collapse.as_ref().filter(|c| !c.inner_hits.is_empty()) {
        for (hit, cand) in hits.iter_mut().zip(&page) {
            let mut inner = Map::new();
            for (name, def) in &col.inner_hits {
                let (found, late, lost) = collapse_inner_hits(exec, req, col, cand, def, pool, allow_partial)?;
                timed_out |= late;
                // (a shard that failed for one group only is a failed one all the same)
                for f in lost {
                    let same = |x: &J| x["index"] == f["index"] && x["shard"] == f["shard"];
                    if !failures.0.iter().any(same) {
                        failed = n.min(failed + 1);
                        failures.0.push(f);
                    }
                }
                inner.insert(name.clone(), found);
            }
            // (beside those of the nested queries)
            match hit.get_mut("inner_hits").and_then(|h| h.as_object_mut()) {
                Some(there) => there.extend(inner),
                None => hit["inner_hits"] = J::Object(inner),
            }
        }
    }
    crate::obs::observe("search_stage_seconds", &[("stage", "fetch")], t_fetch.elapsed());
    if let Some(t) = &trace {
        t.span("fetch", t_fetch, json!({"hits": page.len()}));
    }
    // stage `response`: the response tree around the hits (the aggregations' reduce is a stage of its own)
    let t_resp = crate::obs::clock(&trace);
    let mut hits_obj = Map::new();
    if let Some(cap) = req.track_total {
        // (a shard that failed after others had stopped counting for its share: they passed the limit together)
        let stopped = crate::exec::window::seen(shared_total.as_ref(), total) > cap;
        let (v, rel) = if stopped { (cap, "gte") } else { (total, "eq") };
        let whole = if req.total_as_int {
            json!(v)
        } else {
            json!({"value": v, "relation": rel})
        };
        hits_obj.insert("total".into(), whole);
    } else if req.total_as_int {
        hits_obj.insert("total".into(), json!(-1));
    }
    // with size = 0 ES does not collect top docs, and max_score = null
    let show_max = req.size > 0 && (!req.explicit_sort || req.track_scores);
    hits_obj.insert(
        "max_score".into(),
        if n == 0 {
            // (an expression that stands for no index: Elasticsearch has an empty answer ready)
            json!(0.0)
        } else if show_max && has_max(max_score) {
            score_json(max_score)
        } else {
            J::Null
        },
    );
    hits_obj.insert("hits".into(), J::Array(hits));
    let mut out = Map::new();
    // (its place: the time may end while the aggregations are put together)
    out.insert("timed_out".into(), J::Bool(timed_out));
    if n == 0 {
    } else if req.terminate_after > 0 {
        out.insert("terminated_early".into(), J::Bool(terminated));
    } else if req.size == 0
        && req.track_total.is_some_and(|t| t >= i32::MAX as u64)
        && req.aggs.is_none()
        && !req.empty_aggs
    {
        // an exact count and nothing else: ES counts it with a collector that may stop early, and says it did not
        out.insert("terminated_early".into(), J::Bool(false));
    }
    out.insert(
        "_shards".into(),
        if failures.0.is_empty() {
            json!({"total": n, "successful": n, "skipped": 0, "failed": 0})
        } else {
            json!({"total": n, "successful": n - failed, "skipped": 0, "failed": failed, "failures": failures.0})
        },
    );
    out.insert("hits".into(), J::Object(hits_obj));
    crate::obs::stage(&trace, 0, "response", t_resp, || J::Null);
    if let Some(a) = req.aggs.as_ref().filter(|_| n > 0) {
        let t_red = Instant::now();
        // (the shards may have used all of the time: what they found has its answer, which takes a moment as a rule)
        const REDUCE: Duration = Duration::from_secs(10);
        let reduced = match req.end().map(|end| end.max(t_red + REDUCE)) {
            None => aggs::reduce(a, shard_aggs)?,
            Some(end) => match crate::util::finished_by(end, || aggs::reduce(a, shard_aggs)) {
                Some(r) => r?,
                // (as of shards whose time ended: nothing was found)
                None => {
                    out.insert("timed_out".into(), J::Bool(true));
                    aggs::reduce(a, Vec::new())?
                }
            },
        };
        out.insert("aggregations".into(), reduced);
        crate::obs::observe("search_stage_seconds", &[("stage", "reduce")], t_red.elapsed());
        if let Some(t) = &trace {
            t.span("aggs.reduce", t_red, json!({}));
        }
    }
    if req.profile {
        let shards: Vec<J> = (0..n)
            .map(|i| {
                let (index, shard, node) = exec.describe(i);
                let nanos = shard_nanos[i].load(std::sync::atomic::Ordering::Relaxed);
                json!({
                    "id": format!("[{node}][{index}][{shard}]"),
                    "node_id": node,
                    "shard_id": shard,
                    "index": index,
                    "cluster": "(local)",
                    "searches": [{
                        "query": [{
                            "type": query_type(&req.query),
                            "description": crate::hitfields::describe(&req.query),
                            "time_in_nanos": nanos,
                            "breakdown": {
                                "set_min_competitive_score_count": 0, "match_count": 0, "shallow_advance_count": 0,
                                "set_min_competitive_score": 0, "next_doc": 0, "match": 0, "next_doc_count": 0,
                                "score_count": 0, "compute_max_score_count": 0, "compute_max_score": 0,
                                "advance": 0, "advance_count": 0, "count_weight_count": 0, "score": nanos,
                                "build_scorer_count": 1, "create_weight": 0, "shallow_advance": 0,
                                "count_weight": 0, "create_weight_count": 1, "build_scorer": 0
                            }
                        }],
                        "rewrite_time": 0,
                        "collector": [{
                            "name": "QueryPhaseCollector",
                            "reason": if req.size == 0 { "search_count" } else { "search_top_hits" },
                            "time_in_nanos": nanos
                        }]
                    }],
                    "aggregations": []
                })
            })
            .collect();
        out.insert("profile".into(), json!({"shards": shards}));
    }
    Ok((J::Object(out), page))
}

/// Lucene class a query runs as, for `profile`.
fn query_type(q: &Q) -> &'static str {
    match q {
        Q::MatchAll(_) | Q::IndexName { .. } => "MatchAllDocsQuery",
        Q::Runtime { .. } => "StringScriptFieldTermQuery",
        Q::RankFeature { .. } => "FeatureQuery",
        Q::Sparse(_) => "BooleanQuery",
        Q::MatchNone => "MatchNoDocsQuery",
        Q::Term { .. } => "TermQuery",
        Q::Terms { .. } => "TermInSetQuery",
        Q::Range { .. } => "IndexOrDocValuesQuery",
        Q::Exists { .. } => "FieldExistsQuery",
        Q::Bool { .. } | Q::MultiMatch { .. } | Q::QueryString { .. } | Q::BoolPrefix { .. } => "BooleanQuery",
        Q::ConstantScore { .. } => "ConstantScoreQuery",
        Q::DisMax { .. } => "DisjunctionMaxQuery",
        Q::Match { .. } => "BooleanQuery",
        Q::MatchPhrase { .. } => "PhraseQuery",
        Q::Synonyms { .. } => "SynonymQuery",
        Q::MultiPhrase { .. } => "MultiPhraseQuery",
        Q::MatchPhrasePrefix { .. } => "MultiPhraseQuery",
        Q::MultiTerm { .. } | Q::Prefix { .. } => "MultiTermQueryConstantScoreBlendedWrapper",
        Q::Fuzzy { .. } => "FuzzyQuery",
        Q::Ids(..) | Q::Listed(_) => "TermInSetQuery",
        Q::GeoBox { .. } | Q::GeoShape { .. } | Q::GeoDistance { .. } | Q::GeoGrid { .. } | Q::GeoCircle { .. } => {
            "IndexOrDocValuesQuery"
        }
        Q::Named { query, .. } | Q::Tolerant { query, .. } => query_type(query),
        Q::Boosting { .. } => "FunctionScoreQuery",
        Q::TermsSet { .. } => "CoveringQuery",
        Q::FunctionScore(_) => "FunctionScoreQuery",
        Q::ScriptScore { .. } => "ScriptScoreQuery",
        Q::Script { .. } | Q::Eql(_) => "ScriptQuery",
        Q::DistanceFeature { .. } => "DistanceFeatureQuery",
        Q::Pinned { .. } => "DisjunctionMaxQuery",
        Q::Knn(_) | Q::KnnDocs(_) => "KnnScoreDocQuery",
        Q::Nested(_) | Q::Semantic(_) => "ESToParentBlockJoinQuery",
        Q::MoreLikeThis(_) => "BooleanQuery",
        Q::Positional(..) => "SpanNearQuery",
    }
}

/// Notes a failed shard. The shards of one index that fail the same way are one entry, as in Elasticsearch.
fn add_failure(failures: &mut Failures, e: &EsError, index: &str, shard: u32, node: &str) {
    let reason = J::Object(e.cause());
    let of = failures.1.entry(index.to_string()).or_default();
    if !of.iter().any(|i| failures.0[*i]["reason"] == reason) {
        of.push(failures.0.len());
        failures
            .0
            .push(json!({"shard": shard, "index": index, "node": node, "reason": reason}));
    }
}

/// The entries about failed shards, and where those of an index are.
type Failures = (Vec<J>, std::collections::HashMap<String, Vec<usize>>);

/// What an index cannot be asked (a field it does not have, or has with another type) fails on all of its shards, in
/// Elasticsearch before a document is looked at. Here a shard without documents may not notice: it fails with the others.
/// (A script fails on a document: the other shards have what they have.)
fn unfit_indices(exec: &dyn ShardExec, results: &mut [EsResult<ShardResult>]) {
    let of_document = |e: &EsError| e.typ == "script_exception" && e.reason.starts_with("runtime error");
    let mut unfit: std::collections::HashMap<String, EsError> = Default::default();
    for (i, r) in results.iter().enumerate() {
        if let Err(e) = r {
            if e.status == 400 && !of_document(e) {
                unfit.entry(exec.index_uuid(i)).or_insert_with(|| e.clone());
            }
        }
    }
    if unfit.is_empty() {
        return;
    }
    for (i, r) in results.iter_mut().enumerate().filter(|(_, r)| r.is_ok()) {
        if let Some(e) = unfit.get(&exec.index_uuid(i)) {
            *r = Err(e.clone());
        }
    }
}

/// The most hits of a group `collapse` shows: the group is a search of its own.
const MAX_EXPANDED_WINDOW: usize = 10_000;

/// `collapse.inner_hits`: the documents of one group, by a search of their own (query of the request plus the
/// group value), with the page, sort and `_source` options of the definition.
fn collapse_inner_hits(
    exec: &dyn ShardExec,
    req: &SearchReq,
    col: &Collapse,
    cand: &Cand,
    def: &J,
    pool: &rayon::ThreadPool,
    allow_partial: bool,
) -> EsResult<(J, bool, Vec<J>)> {
    let mut body: Map<String, J> = def.as_object().cloned().unwrap_or_default();
    body.shift_remove("name");
    body.shift_remove("ignore_unmapped");
    body.entry("size").or_insert(json!(3));
    crate::memgov::check_search("<inner_hits>")?;
    crate::util::in_time();
    let body = J::Object(body);
    let mut inner = SearchReq::parse(&body, &[])?;
    let window = inner.from.saturating_add(inner.size);
    if window > MAX_EXPANDED_WINDOW {
        return Err(EsError::illegal(format!(
            "Result window is too large, from + size must be less than or equal to: [{MAX_EXPANDED_WINDOW}] but was [{window}]. See the scroll api for a more efficient way to request large data sets. This limit can be set by changing the [index.max_result_window] index level setting."
        )));
    }
    let group = match cand.keys.last() {
        Some(SK::S(None)) | None => json!({"bool": {"must_not": [{"exists": {"field": col.field}}]}}),
        Some(k) => json!({"term": {&col.field: {"value": sort_value_json(k)}}}),
    };
    inner.query = Q::Bool {
        must: match col.scored {
            true => vec![req.query.clone()],
            false => vec![],
        },
        // (without a query of its own the search may still have one: what the filter of an alias leaves)
        filter: match col.scored {
            true => vec![query::parse(&group)?],
            false => vec![req.query.clone(), query::parse(&group)?],
        },
        should: vec![],
        must_not: vec![],
        msm: None,
        boost: 1.0,
    };
    // (the nested queries of the request with the `inner_hits` they ask for)
    inner.inner = req.inner.clone();
    inner.has_nested = req.has_nested;
    inner.post_filter = req.post_filter.clone();
    inner.runtime = req.runtime.clone();
    inner.dfs = req.dfs.clone();
    inner.dfs_stats = req.dfs_stats.clone();
    inner.deadline = req.deadline;
    inner.until = req.until;
    inner.names = req.names.clone();
    inner.min_score = req.min_score;
    inner.indices_boost = req.indices_boost.clone();
    let page = body.as_object().unwrap_or(&Map::new()).clone();
    let exec = exec.of_group(&group, &page, req.deadline);
    let (mut out, _) = search_with(&*exec, &inner, pool, allow_partial)?;
    let lost = out["_shards"]["failures"].as_array_mut().map(std::mem::take);
    let late = out["timed_out"] == json!(true);
    Ok((json!({"hits": out["hits"].take()}), late, lost.unwrap_or_default()))
}

/// Fetch phase: `_source`, sort values, highlighting, and the per-hit extras (`fields`, `_explanation`, ...).
pub fn fetch(targets: &[Target], page: &[Cand], req: &SearchReq, specs: &[SortSpec]) -> EsResult<Vec<J>> {
    let views: Vec<FetchTarget<'_>> = targets
        .iter()
        .map(|t| FetchTarget {
            index: &t.index,
            shard: t.shard,
            snap: &t.snap,
        })
        .collect();
    fetch_in(&views, page, req, specs, None, &Default::default())
}

/// What hits are fetched from: a shard snapshot, or the tables of a nested path of one.
pub(crate) struct FetchTarget<'a> {
    pub index: &'a Index,
    pub shard: u32,
    pub snap: &'a ShardSnapshot,
}

/// Pages of at least this many hits are fetched in parallel parts (task 4.6).
const PAR_FETCH: usize = 64;

/// From this many `_source` blocks to decode on, they are decoded in parallel (about 50 us each, a hand-over to the
/// pool costs some tens).
const WARM_MIN: usize = 4;
/// A page that needs more blocks than this decodes them as it goes: they are not all kept in memory at once for it.
const WARM_MAX: usize = 256;
/// The largest block decoded ahead: a block is closed after 64 KB, only long documents make larger ones.
const WARM_BLOCK: usize = 4 << 20;
/// The most bytes decoded ahead for a page.
const WARM_BYTES: usize = 64 << 20;

/// See [`ShardExec::warm`]: the hits of a sorted page are spread over the index, nearly each in a block of its
/// own, and decoding these is most of the page's fetch.
fn warm_sources<'a>(page: &[Cand], seg: impl Fn(&Cand) -> &'a Arc<crate::index::Seg>, pool: &rayon::ThreadPool) {
    let mut cold: Vec<(usize, usize, usize)> = page
        .iter()
        .enumerate()
        .filter_map(|(i, c)| seg(c).cold_source(c.row).map(|b| (c.shard_idx, c.seg, b, i)))
        .map(|(sh, sg, b, i)| (sh << 32 | sg, b, i))
        .collect();
    cold.sort_unstable();
    cold.dedup_by_key(|x| (x.0, x.1));
    if !(WARM_MIN..=WARM_MAX).contains(&cold.len()) {
        return;
    }
    use rayon::prelude::*;
    let mut cold: Vec<(&Arc<crate::index::Seg>, usize, usize)> = cold
        .into_iter()
        .map(|(_, b, i)| (seg(&page[i]), b, seg(&page[i]).source_block(page[i].row).1))
        .collect();
    // (the cache does not take a large block, which the fetch would decode again, and a large page has them one by one)
    cold.retain(|x| x.2 <= WARM_BLOCK);
    if cold.iter().map(|x| x.2).sum::<usize>() > WARM_BYTES {
        return;
    }
    // (an error is met again, and reported, by the fetch)
    pool.install(|| {
        cold.par_iter().for_each(|(s, b, _)| {
            let _ = s.warm_source(*b);
        })
    });
}

/// The rows of the page that lie in the segment of `c`.
fn rows_of(page: &[Cand], c: &Cand) -> RoaringBitmap {
    let here = page.iter().filter(|o| (o.shard_idx, o.seg) == (c.shard_idx, c.seg));
    here.map(|o| o.row).collect()
}

/// The fetch phase proper. `nest` — the hits are nested objects (the `inner_hits` of a nested query): they
/// are identified by their document and position, and their `_source` is the object.
///
/// A page of [`PAR_FETCH`] hits or more is cut into consecutive parts fetched in parallel on the current pool
/// (the hits keep their order), unless it has named queries (their rows are evaluated once per segment and
/// page) or `inner_hits` (one cache per page).
pub(crate) fn fetch_in(
    targets: &[FetchTarget<'_>],
    page: &[Cand],
    req: &SearchReq,
    specs: &[SortSpec],
    nest: Option<&crate::nested::HitLevel<'_, '_>>,
    inner_cache: &crate::nested::InnerCache,
) -> EsResult<Vec<J>> {
    // (the legacy executor keeps the fetch as it was: one hit at a time, a read per `_id`, a copy per
    // `_source`; the oracle compares the two)
    let legacy = crate::exec::legacy_enabled();
    let no_named = req.query.named().is_empty() && req.post_filter.as_ref().is_none_or(|q| q.named().is_empty());
    // `_id`s and versions of the whole page, read by segment
    let (ids, vers) = match nest {
        _ if legacy => (Vec::new(), Vec::new()),
        Some(_) => (Vec::new(), Vec::new()),
        None => {
            let trace = crate::obs::current();
            let _t = crate::obs::timer(&trace, 1, "fetch.ids", || json!({"hits": page.len()}));
            id_reads(targets, page, req.stored != Stored::Nothing, req.version || req.seq_no)
        }
    };
    let reads = IdReads { ids: &ids, vers: &vers };
    if legacy || page.len() < PAR_FETCH || nest.is_some() || !no_named || !req.inner.is_empty() {
        return fetch_part(targets, page, req, specs, nest, inner_cache, legacy, reads);
    }
    use rayon::prelude::*;
    let parts = rayon::current_num_threads().max(1);
    let size = page.len().div_ceil(parts).max(PAR_FETCH / 2);
    let mode = crate::exec::Mode::current();
    // (the parts run on pool threads: the request's trace goes with them)
    let trace = crate::obs::current();
    let done: Vec<EsResult<Vec<J>>> = page
        .par_chunks(size)
        .enumerate()
        .map(|(i, part)| {
            let reads = reads.slice(i * size, part.len());
            crate::obs::with_current(&trace, || {
                mode.run(|| fetch_part(targets, part, req, specs, None, &Default::default(), false, reads))
            })
        })
        .collect();
    let mut hits = Vec::with_capacity(page.len());
    for d in done {
        hits.extend(d?);
    }
    Ok(hits)
}

/// The `_id`s (`ids`) and versions (`vers`) of hits, in page order: the rows of each segment are read
/// together, ascending, with the batched reads of the id table (a page of a `_doc` scroll interleaves the
/// shards, so consecutive hits are not of one segment). Empty when not wanted.
fn id_reads(
    targets: &[FetchTarget<'_>],
    page: &[Cand],
    ids: bool,
    vers: bool,
) -> (Vec<Option<Box<str>>>, Vec<Option<(u64, u64)>>) {
    let mut out_ids: Vec<Option<Box<str>>> = vec![None; if ids { page.len() } else { 0 }];
    let mut out_vers: Vec<Option<(u64, u64)>> = vec![None; if vers { page.len() } else { 0 }];
    if !ids && !vers {
        return (out_ids, out_vers);
    }
    // page positions by (shard, segment, row)
    let mut order: Vec<usize> = (0..page.len()).collect();
    order.sort_unstable_by_key(|&i| (page[i].shard_idx, page[i].seg, page[i].row));
    let mut rows = Vec::new();
    let mut a = 0;
    while a < order.len() {
        let (sh, seg) = (page[order[a]].shard_idx, page[order[a]].seg);
        let mut b = a;
        rows.clear();
        while b < order.len() && page[order[b]].shard_idx == sh && page[order[b]].seg == seg {
            rows.push(page[order[b]].row);
            b += 1;
        }
        let of = &targets[sh].snap.segs[seg].seg;
        let idt = &of.idt;
        if ids {
            of.usage.read(crate::usage::ID, crate::usage::STORED);
            for (k, id) in idt.ids(&rows).into_iter().enumerate() {
                out_ids[order[a + k]] = Some(id);
            }
        }
        if vers {
            for (k, v) in idt.vers(&rows).into_iter().enumerate() {
                out_vers[order[a + k]] = Some(v);
            }
        }
        a = b;
    }
    (out_ids, out_vers)
}

/// The `_id`s and versions read for hits ([`id_reads`]; empty: read per hit).
#[derive(Clone, Copy)]
struct IdReads<'a> {
    ids: &'a [Option<Box<str>>],
    vers: &'a [Option<(u64, u64)>],
}

impl<'a> IdReads<'a> {
    /// Those of the hits `at..at + n`.
    fn slice(self, at: usize, n: usize) -> IdReads<'a> {
        let part = |len: usize| at.min(len)..(at + n).min(len);
        IdReads {
            ids: &self.ids[part(self.ids.len())],
            vers: &self.vers[part(self.vers.len())],
        }
    }
}

/// [`fetch_in`] for consecutive hits of a page, in order.
#[allow(clippy::too_many_arguments)]
fn fetch_part(
    targets: &[FetchTarget<'_>],
    page: &[Cand],
    req: &SearchReq,
    specs: &[SortSpec],
    nest: Option<&crate::nested::HitLevel<'_, '_>>,
    inner_cache: &crate::nested::InnerCache,
    legacy: bool,
    reads: IdReads<'_>,
) -> EsResult<Vec<J>> {
    /// The highlights of a page may take this long after the time of the search is over.
    const HIGHLIGHT: Duration = Duration::from_secs(10);
    if inner_cache.end.get().is_none() {
        let now = Instant::now();
        (inner_cache.end).set(req.end().map(|end| end.max(now + HIGHLIGHT)));
    }
    let mut hits = Vec::with_capacity(page.len());
    let IdReads { ids, vers } = reads;
    // the decoded `_source` block last used, and the segment it belongs to
    let mut src_memo: ((usize, usize), Option<(usize, Arc<crate::index::SrcBlock>)>) = ((usize::MAX, 0), None);
    // (sorted `inner_hits` report no score)
    let scored = !req.explicit_sort
        || (nest.is_none() && (req.track_scores || specs.iter().any(|s| matches!(s.field, SortField::Score))));
    let source_wanted = match req.stored {
        Stored::Default => !matches!(req.source, SourceFilter::None),
        Stored::Nothing => false,
        Stored::Listed { source } => source && !matches!(req.source, SourceFilter::None),
    };
    let extras = !req.fields.is_empty() || !req.docvalue_fields.is_empty() || !req.stored_fields.is_empty();
    // named queries (`_name`) and, per segment, the rows each of them matches
    let named: Vec<(&str, &Q)> = req
        .query
        .named()
        .into_iter()
        .chain(req.post_filter.iter().flat_map(|q| q.named()))
        .collect();
    // (each hit has a context of its own; what names mean is found once for an index, what queries stand for once for a
    // shard)
    let maps: Vec<Arc<crate::mapping::Mapping>> = targets.iter().map(|t| t.index.mapping()).collect();
    let found: Vec<Arc<crate::query::Named>> = targets
        .iter()
        .zip(&maps)
        .map(|(t, m)| req.names.of(t.index, m))
        .collect();
    let likes: Vec<crate::query::Expanded> = targets.iter().map(|_| Default::default()).collect();
    // (the places of clauses are good for as long as what they stand for, in `likes`)
    let knns: Vec<_> = targets.iter().map(|_| crate::vectors::KnnCtx::of(req.size)).collect();
    // the scripts of `script_fields` over the segments of the hits
    let mut bound: std::collections::HashMap<(usize, usize, &str), crate::rowscript::SegScript> = Default::default();
    let mut named_rows: std::collections::HashMap<(usize, usize, usize), RoaringBitmap> =
        std::collections::HashMap::new();
    // per target: how the sort values are printed (resolved on the first hit of the target; only sorts by a field
    // or a script differ)
    let field_sorts = req.explicit_sort
        && specs.iter().any(|s| {
            matches!(
                s.field,
                SortField::Field(_) | SortField::Script(_) | SortField::Nested(_)
            )
        });
    let mut sort_forms: Vec<Option<Vec<sortform::KeyForm>>> = vec![None; if field_sorts { targets.len() } else { 0 }];
    // spans of level 1 (obs), summed over the hits of this part: the clock is read between the parts of a hit
    // only when the request is traced (and not for the hits of `inner_hits`, fetched per hit)
    let trace = if nest.is_none() { crate::obs::current() } else { None };
    let mut lap_at = crate::obs::clock(&trace);
    let mut acc: [crate::obs::Acc; 5] = Default::default();
    // how the source is filtered, by the target: `fields` that are read from a source make an object of it
    let filters: Vec<&SourceFilter> = targets
        .iter()
        .enumerate()
        .map(|(at, t)| {
            let mapping = t.index.mapping();
            if source_wanted && page.iter().any(|c| c.shard_idx == at) {
                mapping.source.check_filter(&req.source, &t.index.name)?;
            }
            if !mapping.source.is_there() {
                return Ok(&SourceFilter::None);
            }
            let read = || {
                let mut found = req.fields.iter().flat_map(|r| mapping.matching(&r.pattern));
                found.any(|f| f.shingle == 0) || req.runtime_fields.iter().any(|(f, _)| f.reads_source())
            };
            match nest.is_some() || read() {
                true => req.source.of_tree(),
                false => Ok(&req.source),
            }
        })
        .collect::<EsResult<_>>()?;
    // (a segment after another: its part of the query is evaluated for all its hits at once)
    let mut explained: Vec<J> = Vec::new();
    if req.explain {
        explained.resize(page.len(), J::Null);
        let mut order: Vec<usize> = (0..page.len()).collect();
        order.sort_by_key(|i| (page[*i].shard_idx, page[*i].seg));
        for hits in order.chunk_by(|a, b| (page[*a].shard_idx, page[*a].seg) == (page[*b].shard_idx, page[*b].seg)) {
            let c = &page[hits[0]];
            let t = &targets[c.shard_idx];
            let st = &t.snap.segs[c.seg];
            let mapping = t.index.mapping();
            let mut at = |ctx: &ShardCtx<'_>| -> EsResult<()> {
                // (what is found of the objects of a segment serves the other hits they are shown in)
                let key = (std::ptr::from_ref(req) as usize, Arc::as_ptr(&st.seg) as usize);
                let keep = nest.is_some() && !req.query.has_script();
                let kept = inner_cache.explained.borrow_mut().remove(&key).filter(|_| keep);
                let mut done = kept.unwrap_or_default();
                let mut ex = crate::hitfields::Explainer::new(ctx, &mut done);
                let rows = hits.iter().map(|i| page[*i].row).collect();
                crate::nested::among(ctx, st, &rows, || {
                    for i in hits {
                        explained[*i] = ex.explain(&req.query, st, page[*i].row)?;
                    }
                    EsResult::Ok(())
                })?;
                if keep {
                    inner_cache.explained.borrow_mut().insert(key, done);
                }
                Ok(())
            };
            match nest {
                Some(level) => at(level.ctx)?,
                None => {
                    let mut ctx = ShardCtx::new(t.index, t.snap, &mapping, true)
                        .with_names(&found[c.shard_idx])
                        .with_runtime(&req.runtime)
                        .with_expanded(&likes[c.shard_idx])
                        .with_knn(&knns[c.shard_idx]);
                    // (the score is explained by the statistics it was made with)
                    if let Some(dfs) = &req.dfs {
                        ctx.stat_segs = dfs.0.get(&t.index.uuid).cloned();
                    }
                    ctx.dfs_stats = req.dfs_stats.clone();
                    at(&ctx)?
                }
            }
        }
    }
    let mut shown_rows: std::collections::HashMap<(usize, usize), RoaringBitmap> = Default::default();
    for (hi, c) in page.iter().enumerate() {
        let t = &targets[c.shard_idx];
        let st = &t.snap.segs[c.seg];
        let source_wanted = source_wanted && !matches!(filters[c.shard_idx], SourceFilter::None);
        let mut h = Map::new();
        if req.explain {
            h.insert("_shard".into(), J::String(format!("[{}][{}]", t.index.name, t.shard)));
            h.insert("_node".into(), J::String(crate::obs::node_id().to_string()));
        }
        h.insert("_index".into(), J::String(t.index.name.clone()));
        if let Some(level) = nest {
            level.identity(st, c.row, &mut h)?;
        } else if req.stored != Stored::Nothing {
            let id = match ids.get(hi) {
                Some(Some(id)) => id.to_string(),
                _ => st.seg.idt.id(c.row).to_string(),
            };
            h.insert("_id".into(), J::String(id));
        }
        let routing = if nest.is_none() {
            st.seg.routing.get(&c.row).cloned()
        } else {
            None
        };
        if req.version || req.seq_no {
            let (version, seq) = match nest {
                Some(level) => level.version(st, c.row),
                None => match vers.get(hi) {
                    Some(Some(v)) => *v,
                    _ => st.seg.idt.ver(c.row),
                },
            };
            if req.version {
                h.insert("_version".into(), json!(version));
            }
            if req.seq_no {
                h.insert("_seq_no".into(), json!(seq));
                h.insert("_primary_term".into(), json!(crate::index::PRIMARY_TERM));
            }
        }
        h.insert("_score".into(), if scored { score_json(c.score) } else { J::Null });
        if let Some(r) = routing {
            h.insert("_routing".into(), J::String(r.to_string()));
        }
        if let Some(ig) = st.seg.ignored.get(&c.row) {
            h.insert("_ignored".into(), json!(ig));
        }
        acc[0].lap(&mut lap_at);
        // parsed `_source`, when something other than the verbatim copy needs it
        let mut parsed: Option<J> = None;
        // (as it was written, for doc values, where the mapping leaves something out of the source)
        let mut whole: Option<J> = None;
        if source_wanted || req.highlight.is_some() || extras {
            if legacy || src_memo.0 != (c.shard_idx, c.seg) {
                src_memo = ((c.shard_idx, c.seg), None);
            }
            let mut raw = st.seg.source_in(c.row, &mut src_memo.1)?;
            // vectors kept in the vector file only are put back where the hit needs them
            let restored;
            if !st.seg.vectors.is_empty()
                && (extras
                    || req.highlight.is_some()
                    || (source_wanted
                        && crate::vectors::source_wants_vectors(t.index, &req.source, req.exclude_vectors)))
            {
                if let Some(full) = crate::vectors::restore_source(&st.seg, c.row, raw)? {
                    restored = full;
                    raw = &restored;
                }
            }
            // (a nested object is put back at its path: field names and source patterns are full paths)
            let parse = |raw: &[u8]| -> EsResult<J> {
                let v: J = crate::jsonin::from_slice(raw).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                Ok(match nest {
                    Some(level) => level.wrap(v),
                    None => v,
                })
            };
            let seen = st.seg.seen_by(&maps[c.shard_idx], raw)?;
            if extras
                && !(maps[c.shard_idx].source.is_whole()
                    || req.docvalue_fields.is_empty() && req.stored_fields.is_empty() && !t.index.has_scripts())
            {
                whole = Some(parse(raw)?);
            }
            let raw: &[u8] = &seen;
            if extras {
                parsed = Some(parse(raw)?);
            }
            // an index with vector fields returns `_source` without them, or with them read back
            let vectors = if source_wanted && t.index.has_vectors.load(std::sync::atomic::Ordering::Relaxed) {
                match nest {
                    None => crate::vectors::hit_source(t.index, raw, filters[c.shard_idx], req.exclude_vectors)?,
                    Some(level) => {
                        let whole = level
                            .wrap(crate::util::read_back(raw, "the source of a document")?)
                            .to_string();
                        crate::vectors::hit_source(
                            t.index,
                            whole.as_bytes(),
                            filters[c.shard_idx],
                            req.exclude_vectors,
                        )?
                        .map(|v| level.unwrap(Some(v)))
                    }
                }
            } else {
                None
            };
            if let Some(src) = vectors {
                h.insert("_source".into(), src);
            } else if source_wanted {
                match filters[c.shard_idx] {
                    // (the source of a nested object is written anew in Elasticsearch)
                    SourceFilter::All if nest.is_some() => {
                        let v = crate::jsonin::from_slice(raw);
                        h.insert(
                            "_source".into(),
                            v.map_err(|e| EsError::new(500, "exception", e.to_string()))?,
                        );
                    }
                    SourceFilter::All => {
                        // _source without parsing: the original bytes are inserted into the response as is (util::to_json_bytes)
                        let mut t = String::with_capacity(raw.len() + crate::util::raw_mark().len());
                        t.push_str(crate::util::raw_mark());
                        t.push_str(
                            std::str::from_utf8(raw)
                                .map_err(|e| EsError::new(500, "exception", e.to_string()))?
                                .trim(),
                        );
                        h.insert("_source".into(), J::String(t));
                    }
                    SourceFilter::None => {}
                    f => {
                        let src = match &parsed {
                            Some(p) => p.clone(),
                            None => parse(raw)?,
                        };
                        match (filter_source(&src, f), nest) {
                            (x, Some(level)) => {
                                h.insert("_source".into(), level.unwrap(x));
                            }
                            (Some(x), None) => {
                                h.insert("_source".into(), x);
                            }
                            (None, None) => {}
                        }
                    }
                }
            }
        }
        acc[1].lap(&mut lap_at);
        let mut out = crate::hitfields::HitFields::default();
        // (at the end of the time asked for the hits come without the rest of them)
        if !req.runtime_fields.is_empty() && !req.is_late() {
            let mapping = t.index.mapping();
            let mut ctx = ShardCtx::new(t.index, t.snap, &mapping, true).with_names(&found[c.shard_idx]);
            ctx.runtime = req.runtime.clone();
            // (another runtime field that one of these reads is computed for the hits only, and for all of them at once)
            let hits = shown_rows
                .entry((c.shard_idx, c.seg))
                .or_insert_with(|| rows_of(page, c));
            crate::runtime::show(
                &req.runtime_fields,
                &ctx,
                st,
                (c.row, hits),
                &mut out,
                &req.runtime_spent,
            )?;
        }
        if extras || !req.script_fields.is_empty() || req.collapse.is_some() || req.explain {
            let mapping = t.index.mapping();
            if let Some(src) = &parsed {
                let scope = nest.map(|level| level.path);
                let reader = crate::present::Reader {
                    mapping: &mapping,
                    analyzers: &t.index.analyzers,
                    index: &t.index.name,
                    whole: None,
                };
                out.read(&reader, src, whole.as_ref(), &req.docvalue_fields, &req.fields, scope)?;
                if nest.is_none() {
                    out.read_stored(&reader, whole.as_ref().unwrap_or(src), &req.stored_fields);
                }
                if nest.is_none() {
                    if let Some(names) = st.seg.ignored.get(&c.row) {
                        out.read_ignored(&mapping, src, names, &req.fields);
                    }
                }
            }
            if let (Some(col), Some(group)) = (&req.collapse, c.keys.get(specs.len())) {
                let v = match (group, mapping.get(&col.field).map(|f| &f.ty)) {
                    (SK::S(None), _) => None,
                    (SK::I(x), Some(FType::Boolean)) => Some(J::Bool(*x != 0)),
                    (k, _) => Some(sort_value_json(k)),
                };
                // (a field of nested objects has no value in the document, and no entry here)
                let v = v.filter(|_| !mapping.get(&col.field).is_some_and(|f| !f.in_scope(None)));
                if let Some(v) = v {
                    out.direct(&col.field, J::Array(vec![v]));
                }
            }
            if let Some(e) = explained.get_mut(hi) {
                h.insert("_explanation".into(), e.take());
            }
            if !req.script_fields.is_empty() {
                use std::collections::hash_map::Entry;
                // (a runtime field a script reads is computed for the hits only, and for all of them at once)
                let own: RoaringBitmap;
                let hits = match req.runtime.is_empty() {
                    true => {
                        own = std::iter::once(c.row).collect();
                        &own
                    }
                    false => &*shown_rows
                        .entry((c.shard_idx, c.seg))
                        .or_insert_with(|| rows_of(page, c)),
                };
                let mut at = |ctx: &ShardCtx<'_>| -> EsResult<()> {
                    crate::nested::among(ctx, st, hits, || {
                        for (name, sc) in &req.script_fields {
                            let key = (c.shard_idx, c.seg, name.as_str());
                            out.scripted(name, &sc.0, sc.1, |s| {
                                let bound = match bound.entry(key) {
                                    Entry::Occupied(e) => e.into_mut(),
                                    Entry::Vacant(e) => e.insert(s.bind(ctx, st)?),
                                };
                                s.shown(bound, ctx, c.row, c.score)
                            })?;
                        }
                        Ok(())
                    })
                };
                match nest {
                    Some(level) => at(level.ctx)?,
                    None => at(&ShardCtx::new(t.index, t.snap, &mapping, true)
                        .with_names(&found[c.shard_idx])
                        .with_runtime(&req.runtime))?,
                }
            }
        }
        let (fields, ignored) = out.finish();
        if !fields.is_empty() {
            h.insert("fields".into(), J::Object(fields));
        }
        if !ignored.is_empty() {
            h.insert("ignored_field_values".into(), J::Object(ignored));
        }
        if !named.is_empty() {
            let mapping = t.index.mapping();
            let mut matched = Vec::new();
            let mut at = |ctx: &ShardCtx<'_>| -> EsResult<()> {
                for (i, (name, q)) in named.iter().enumerate() {
                    if nest.is_some() && !q.has_script() {
                        let key = (std::ptr::from_ref(*q) as usize, Arc::as_ptr(&st.seg) as usize);
                        let known = inner_cache.named.borrow().get(&key).map(|rows| rows.contains(c.row));
                        let is = match known {
                            Some(is) => is,
                            None => {
                                let rows = ctx.eval(q, st, false)?.docs;
                                let is = rows.contains(c.row);
                                inner_cache.named.borrow_mut().insert(key, rows);
                                is
                            }
                        };
                        if is {
                            matched.push(J::String(name.to_string()));
                        }
                        continue;
                    }
                    let key = (i, c.shard_idx, c.seg);
                    let rows = match named_rows.entry(key) {
                        std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                        std::collections::hash_map::Entry::Vacant(e) => {
                            // (asked of the hits only)
                            let hits = rows_of(page, c);
                            e.insert(crate::nested::among(ctx, st, &hits, || ctx.eval(q, st, false))?.docs)
                        }
                    };
                    if rows.contains(c.row) {
                        matched.push(J::String(name.to_string()));
                    }
                }
                Ok(())
            };
            match nest {
                Some(level) => at(level.ctx)?,
                None => at(&ShardCtx::new(t.index, t.snap, &mapping, false)
                    .with_names(&found[c.shard_idx])
                    .with_runtime(&req.runtime)
                    .with_expanded(&likes[c.shard_idx])
                    .with_knn(&knns[c.shard_idx]))?,
            }
            if !matched.is_empty() {
                h.insert("matched_queries".into(), J::Array(matched));
            }
        }
        acc[2].lap(&mut lap_at);
        if let Some(hl) = &req.highlight {
            let mapping = t.index.mapping();
            let mut hm = Map::new();
            // (the source of the document, for all of its fields)
            let mut read = [None, None];
            let mut at = |ctx: &ShardCtx<'_>| -> EsResult<()> {
                for (pat, opts) in &hl.fields {
                    // (a semantic field is highlighted when it is named)
                    let hidden = |f: &FieldDef| pat.contains('*') && crate::semantic::is_semantic(f);
                    for f in mapping.matching(pat).into_iter().filter(|f| !hidden(f)) {
                        crate::util::in_time();
                        if let Some(frags) =
                            crate::highlight::fragments(ctx, st, c.row, f, &req.query, opts, &mut read)?
                        {
                            hm.insert(f.path.clone(), J::Array(frags.into_iter().map(J::String).collect()));
                        }
                    }
                }
                Ok(())
            };
            let mut all = || match nest {
                Some(level) => at(level.ctx),
                None => at(&ShardCtx::new(t.index, t.snap, &mapping, false)
                    .with_names(&found[c.shard_idx])
                    .with_runtime(&req.runtime)
                    .with_expanded(&likes[c.shard_idx])
                    .with_knn(&knns[c.shard_idx])),
            };
            // (the shards may have used all of the time: the page has its fragments, which take a moment as a rule)
            match inner_cache.end.get() {
                None => all()?,
                Some(end) => crate::util::finished_by(end, all).unwrap_or_else(|| {
                    Err(EsError::new(
                        429,
                        "timeout_exception",
                        "the highlights of the hits took longer than the [timeout] of the search",
                    ))
                })?,
            }
            if !hm.is_empty() {
                let order = hm.keys().collect();
                h.insert("highlight".into(), J::Object(crate::jmap::arrange(hm, order)));
            }
        }
        acc[3].lap(&mut lap_at);
        if req.explicit_sort {
            // a collapsed candidate carries its group value after the sort keys
            let forms = match sort_forms.get_mut(c.shard_idx) {
                Some(m) => &m.get_or_insert_with(|| sortform::forms(specs, &t.index.mapping()))[..],
                None => &[],
            };
            h.insert(
                "sort".into(),
                if forms.is_empty() {
                    J::Array(c.keys.iter().take(specs.len()).map(sort_value_json).collect())
                } else {
                    sortform::values(&c.keys, specs, forms)
                },
            );
        }
        if !req.inner.is_empty() {
            let inner = match nest {
                Some(level) => crate::nested::inner_hits(level.ctx, t.shard, st, c.row, &req.inner, inner_cache)?,
                None => {
                    let mapping = t.index.mapping();
                    let mut ctx = ShardCtx::new(t.index, t.snap, &mapping, true)
                        .with_names(&found[c.shard_idx])
                        .with_runtime(&req.runtime);
                    if let Some(dfs) = &req.dfs {
                        ctx.stat_segs = dfs.0.get(&t.index.uuid).cloned();
                    }
                    ctx.dfs_stats = req.dfs_stats.clone();
                    crate::nested::inner_hits(&ctx, t.shard, st, c.row, &req.inner, inner_cache)?
                }
            };
            h.insert("inner_hits".into(), J::Object(inner));
        }
        hits.push(J::Object(h));
        acc[4].lap(&mut lap_at);
    }
    if let Some(tr) = &trace {
        let names = [
            "fetch.meta",
            "fetch.source",
            "fetch.fields",
            "fetch.highlight",
            "fetch.sort_inner",
        ];
        for (a, name) in acc.iter().zip(names) {
            if a.n > 0 {
                tr.span_dur(1, name, a.sum, json!({"hits": a.n}));
            }
        }
    }
    Ok(hits)
}

thread_local! {
    /// See [`with_serialized_hits`].
    static SERIALIZED_HITS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Runs `f`, a search handler's call of [`search`] or [`search_cached`], allowing the hits of the response to
/// come back already serialized: each one a [`crate::util::raw_mark`] string that `util::to_json_bytes` writes
/// as it is. Only for a caller that does nothing with the response but serialize it with `util::to_json_bytes`
/// (no look into the hits). The first [`search_with`] inside takes the permission, so searches it runs in
/// turn build their hits as usual.
pub fn with_serialized_hits<R>(f: impl FnOnce() -> R) -> R {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            SERIALIZED_HITS.with(|c| c.set(self.0));
        }
    }
    let _restore = Restore(SERIALIZED_HITS.with(|c| c.replace(true)));
    f()
}

/// Whether this search may return serialized hits ([`with_serialized_hits`]); clears the permission.
fn take_serialized_hits() -> bool {
    let allowed = SERIALIZED_HITS.with(|c| c.replace(false));
    #[cfg(test)]
    if serialized_hits_tests::TREE_ONLY.with(|c| c.get()) {
        return false;
    }
    allowed
}

/// Whether a page is fetched by [`fetch_serialized`]: a request whose hits hold the metadata, the whole
/// `_source` or none, and the sort values — exactly what [`fetch_part`] builds for it, with nothing read from
/// `_source` (fields, highlight, vectors), evaluated (scripts, named queries, explain) or added later (collapse,
/// inner hits).
fn serialized_fetch_fits(targets: &[FetchTarget<'_>], page: &[Cand], req: &SearchReq) -> bool {
    use std::sync::atomic::Ordering::Relaxed;
    !crate::exec::legacy_enabled()
        && matches!(req.stored, Stored::Default)
        && matches!(req.source, SourceFilter::All | SourceFilter::None)
        && !req.explain
        && req.highlight.is_none()
        && req.fields.is_empty()
        && req.stored_fields.is_empty()
        && req.docvalue_fields.is_empty()
        && req.script_fields.is_empty()
        && req.runtime_fields.is_empty()
        && req.collapse.is_none()
        && req.inner.is_empty()
        && req.query.named().is_empty()
        && req.post_filter.as_ref().is_none_or(|q| q.named().is_empty())
        && targets.iter().all(|t| !t.index.has_vectors.load(Relaxed))
        && page
            .iter()
            .all(|c| targets[c.shard_idx].snap.segs[c.seg].seg.vectors.is_empty())
}

/// The fetch phase of a page whose hits are serialized as they are read, without a JSON tree per hit: each hit
/// is a [`crate::util::raw_mark`] string holding the bytes `util::to_json_bytes` writes for the hit
/// [`fetch_in`] builds (same keys in the same order, values printed by the same serializer, `_source` as the
/// stored bytes). `None`: the request asks for more than such a hit holds ([`serialized_fetch_fits`]).
pub(crate) fn fetch_serialized(
    targets: &[FetchTarget<'_>],
    page: &[Cand],
    req: &SearchReq,
    specs: &[SortSpec],
) -> Option<EsResult<Vec<J>>> {
    if !serialized_fetch_fits(targets, page, req) {
        return None;
    }
    let (ids, vers) = {
        let trace = crate::obs::current();
        let _t = crate::obs::timer(&trace, 1, "fetch.ids", || json!({"hits": page.len()}));
        id_reads(targets, page, true, req.version || req.seq_no)
    };
    let reads = IdReads { ids: &ids, vers: &vers };
    if page.len() < PAR_FETCH {
        return Some(serialized_part(targets, page, req, specs, reads));
    }
    // (in parts on the pool, as `fetch_in` does)
    use rayon::prelude::*;
    let parts = rayon::current_num_threads().max(1);
    let size = page.len().div_ceil(parts).max(PAR_FETCH / 2);
    let mode = crate::exec::Mode::current();
    let trace = crate::obs::current();
    let done: Vec<EsResult<Vec<J>>> = page
        .par_chunks(size)
        .enumerate()
        .map(|(i, part)| {
            let reads = reads.slice(i * size, part.len());
            crate::obs::with_current(&trace, || {
                mode.run(|| serialized_part(targets, part, req, specs, reads))
            })
        })
        .collect();
    let mut hits = Vec::with_capacity(page.len());
    for d in done {
        match d {
            Ok(h) => hits.extend(h),
            Err(e) => return Some(Err(e)),
        }
    }
    Some(Ok(hits))
}

/// A `String` written through `io::Write` (what `serde_json::to_writer` takes). serde_json writes whole
/// characters per call, so every write is valid UTF-8.
struct StrOut<'a>(&'a mut String);

impl std::io::Write for StrOut<'_> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        let s = std::str::from_utf8(b).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        self.0.push_str(s);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// `v` printed by serde_json into `out` (as `util::to_json_bytes` prints a scalar or an array of scalars).
fn put_json<T: serde::Serialize + ?Sized>(out: &mut String, v: &T) -> EsResult<()> {
    crate::util_fmt::to_writer(StrOut(out), v).map_err(|e| EsError::new(500, "exception", e.to_string()))
}

/// [`fetch_serialized`] for consecutive hits of a page, in order: the hit [`fetch_part`] builds, written out.
fn serialized_part(
    targets: &[FetchTarget<'_>],
    page: &[Cand],
    req: &SearchReq,
    specs: &[SortSpec],
    reads: IdReads<'_>,
) -> EsResult<Vec<J>> {
    let mark = crate::util::raw_mark();
    let mut hits = Vec::with_capacity(page.len());
    let IdReads { ids, vers } = reads;
    let mut src_memo: ((usize, usize), Option<(usize, Arc<crate::index::SrcBlock>)>) = ((usize::MAX, 0), None);
    let scored = !req.explicit_sort || req.track_scores || specs.iter().any(|s| matches!(s.field, SortField::Score));
    let source = matches!(req.source, SourceFilter::All);
    let field_sorts = req.explicit_sort
        && specs.iter().any(|s| {
            matches!(
                s.field,
                SortField::Field(_) | SortField::Script(_) | SortField::Nested(_)
            )
        });
    let mut sort_forms: Vec<Option<Vec<sortform::KeyForm>>> = vec![None; if field_sorts { targets.len() } else { 0 }];
    let mut last_score: Option<(u32, String)> = None;
    // (of each index once: the threads of a page would wait for one another)
    let mut maps: Vec<Option<Arc<crate::mapping::Mapping>>> = vec![None; targets.len()];
    // (the level-1 spans of `fetch_part`, for the stages this hit has)
    let trace = crate::obs::current();
    let mut lap_at = crate::obs::clock(&trace);
    let mut acc: [crate::obs::Acc; 3] = Default::default();
    for (hi, c) in page.iter().enumerate() {
        let t = &targets[c.shard_idx];
        let st = &t.snap.segs[c.seg];
        // (`_source` is read first, to size the hit)
        let map = maps[c.shard_idx].get_or_insert_with(|| t.index.mapping());
        let source = source && map.source.is_there();
        let seen;
        let text = if source {
            if src_memo.0 != (c.shard_idx, c.seg) {
                src_memo = ((c.shard_idx, c.seg), None);
            }
            let raw = st.seg.source_in(c.row, &mut src_memo.1)?;
            seen = st.seg.seen_by(map, raw)?;
            let text = std::str::from_utf8(&seen).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
            text.trim()
        } else {
            ""
        };
        acc[1].lap(&mut lap_at);
        let mut h = String::with_capacity(mark.len() + 192 + text.len());
        h.push_str(mark);
        h.push_str("{\"_index\":");
        put_json(&mut h, t.index.name.as_str())?;
        h.push_str(",\"_id\":");
        match ids.get(hi) {
            Some(Some(id)) => put_json(&mut h, &**id)?,
            _ => put_json(&mut h, &*st.seg.idt.id(c.row))?,
        }
        if req.version || req.seq_no {
            let (version, seq) = match vers.get(hi) {
                Some(Some(v)) => *v,
                _ => st.seg.idt.ver(c.row),
            };
            if req.version {
                h.push_str(",\"_version\":");
                put_json(&mut h, &version)?;
            }
            if req.seq_no {
                h.push_str(",\"_seq_no\":");
                put_json(&mut h, &seq)?;
                h.push_str(",\"_primary_term\":");
                put_json(&mut h, &crate::index::PRIMARY_TERM)?;
            }
        }
        h.push_str(",\"_score\":");
        if scored {
            // (hits of a page often share their score: the last one printed is reused)
            if last_score.as_ref().is_none_or(|(bits, _)| *bits != c.score.to_bits()) {
                let mut text = String::new();
                put_json(&mut text, &score_json(c.score))?;
                last_score = Some((c.score.to_bits(), text));
            }
            if let Some((_, text)) = &last_score {
                h.push_str(text);
            }
        } else {
            h.push_str("null");
        }
        if let Some(r) = st.seg.routing.get(&c.row) {
            h.push_str(",\"_routing\":");
            put_json(&mut h, &**r)?;
        }
        if let Some(ig) = st.seg.ignored.get(&c.row) {
            h.push_str(",\"_ignored\":");
            put_json(&mut h, ig)?;
        }
        if source {
            h.push_str(",\"_source\":");
            h.push_str(text);
        }
        acc[0].lap(&mut lap_at);
        if req.explicit_sort {
            let forms = match sort_forms.get_mut(c.shard_idx) {
                Some(m) => &m.get_or_insert_with(|| sortform::forms(specs, &t.index.mapping()))[..],
                None => &[],
            };
            h.push_str(",\"sort\":");
            if forms.is_empty() {
                h.push('[');
                for (i, k) in c.keys.iter().take(specs.len()).enumerate() {
                    if i > 0 {
                        h.push(',');
                    }
                    put_json(&mut h, &sort_value_json(k))?;
                }
                h.push(']');
            } else {
                put_json(&mut h, &sortform::values(&c.keys, specs, forms))?;
            }
        }
        h.push('}');
        hits.push(J::String(h));
        acc[2].lap(&mut lap_at);
        #[cfg(test)]
        serialized_hits_tests::SERIALIZED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    if let Some(tr) = &trace {
        for (a, name) in acc.iter().zip(["fetch.meta", "fetch.source", "fetch.sort_inner"]) {
            if a.n > 0 {
                tr.span_dur(1, name, a.sum, json!({"hits": a.n}));
            }
        }
    }
    Ok(hits)
}

/// Whether the keys of a sort come from a script, which is to see only the rows that are sorted.
fn runs_script(s: &SortSpec, ctx: &ShardCtx<'_>) -> bool {
    match &s.field {
        SortField::Script(_) => true,
        SortField::Field(f) => ctx.runtime_field(f).is_some(),
        SortField::Nested(ns) => {
            ctx.runtime_field(&ns.field).is_some()
                || ns
                    .levels
                    .iter()
                    .any(|(_, q)| q.as_ref().is_some_and(|q| q.has_script()))
        }
        _ => false,
    }
}

/// The hits of one `inner_hits` definition for one hit: of the nested objects `rows` of a table (those of
/// the hit that matched, with their scores), the page the definition asks for, fetched as hits.
pub(crate) fn nested_page(
    t: &crate::nested::Table<'_>,
    shard: u32,
    rows: &RoaringBitmap,
    score_of: &dyn Fn(u32) -> f32,
    req: &SearchReq,
    cache: &crate::nested::InnerCache,
) -> EsResult<J> {
    let specs = effective_specs(req);
    let key = (std::ptr::from_ref(req) as usize, Arc::as_ptr(&t.st.seg) as usize);
    let kept = cache.sorts.borrow().get(&key).cloned();
    let srcs = match kept {
        Some(s) => s,
        None if specs.iter().any(|s| runs_script(s, &t.ctx)) => {
            let own = || key_sources(&specs, &t.ctx, &t.st);
            std::rc::Rc::new(crate::nested::among(&t.ctx, &t.st, rows, own)?)
        }
        None => {
            // (the keys of a nested sort are there for every object)
            let nested = specs.iter().filter(|s| matches!(s.field, SortField::Nested(_))).count();
            crate::memgov::check_room(
                t.st.seg.rows as usize * std::mem::size_of::<SK>() * nested,
                "<inner_hits>",
            )?;
            let all = std::rc::Rc::new(key_sources(&specs, &t.ctx, &t.st)?);
            cache.sorts.borrow_mut().insert(key, all.clone());
            all
        }
    };
    let mut max_score = f32::NEG_INFINITY;
    let mut cands: Vec<Cand> = Vec::with_capacity(rows.len() as usize);
    for row in rows {
        crate::util::paced(1);
        let score = score_of(row);
        if score > max_score {
            max_score = score;
        }
        cands.push(Cand {
            keys: make_keys(&srcs, row, score, row as i64, row as i64),
            shard_idx: 0,
            seg: 0,
            row,
            score,
            doc: row as i64,
        });
    }
    key_errors(&srcs)?;
    let total = cands.len();
    cands.sort_by(|a, b| cand_cmp(&specs, a, b));
    let page: Vec<Cand> = cands.into_iter().skip(req.from).take(req.size).collect();
    let snap = ShardSnapshot::new(vec![t.st.clone()], 0);
    let target = FetchTarget {
        index: t.ctx.index,
        shard,
        snap: &snap,
    };
    let level = crate::nested::HitLevel {
        path: t.ctx.scope_path().unwrap_or_default(),
        ctx: &t.ctx,
    };
    let hits = fetch_in(&[target], &page, req, &specs, Some(&level), cache)?;
    let show_max = req.size > 0 && (!req.explicit_sort || req.track_scores);
    let max_score = if show_max && has_max(max_score) {
        score_json(max_score)
    } else {
        J::Null
    };
    let hits = crate::util::object([
        ("total", json!({"value": total, "relation": "eq"})),
        ("max_score", max_score),
        ("hits", hits.into()),
    ]);
    Ok(crate::util::object([("hits", hits)]))
}

#[cfg(test)]
mod request_limit_tests {
    use super::*;

    #[test]
    fn a_full_request_cache_makes_room_for_many() {
        let mut c = ReqCache {
            map: Default::default(),
            bytes: 0,
            cap: 8000,
            tick: 0,
            hits: 0,
            misses: 0,
            evictions: 0,
        };
        c.put("k".repeat(900), vec![0; 200]);
        assert!(c.map.is_empty(), "a key counts, too");
        for i in 0..80 {
            c.put(format!("{i:03}"), vec![0; 97]);
        }
        assert_eq!((c.bytes, c.evictions), (8000, 0));
        c.get("000");
        c.put("new".into(), vec![0; 97]);
        assert_eq!((c.bytes, c.evictions), (7000, 11));
        assert!(c.get("000").is_some() && c.get("001").is_none() && c.get("new").is_some());
        assert_eq!(c.bytes, c.map.iter().map(|(k, v)| k.len() + v.0.len()).sum::<usize>());
    }
    use crate::api::{Server, ServerConf};
    use crate::http::Request;
    use crate::index::Dv;
    use crate::query::limits;
    use serde_json::json;

    fn spec(field: SortField) -> SortSpec {
        SortSpec {
            field,
            desc: false,
            missing_first: false,
            missing_value: None,
            mode: None,
            unmapped: None,
            format: None,
            numeric: None,
        }
    }

    #[test]
    fn search_after_is_converted_to_the_segment_key_types() {
        let ints = Arc::new(Dv::I {
            vals: vec![1, 2],
            valid: None,
        });
        let floats = Arc::new(Dv::F {
            vals: vec![1.0, 2.0],
            valid: None,
        });
        let words = Arc::new(Dv::K {
            codes: vec![0, 0],
            valid: None,
            dict: Arc::new(vec![Arc::from("a")]),
        });
        let f = |n: &str| spec(SortField::Field(n.into()));
        let specs = vec![
            f("i"),
            f("f"),
            f("k"),
            spec(SortField::Score),
            spec(SortField::ShardDoc),
        ];
        let srcs = vec![
            KeySrc::I(ints, SK::I(i64::MAX)),
            KeySrc::F(floats, SK::F(f64::INFINITY)),
            KeySrc::S(words, None),
            KeySrc::Score,
            KeySrc::ShardDoc,
        ];
        let conv = |vals: J| -> EsResult<Vec<SK>> {
            let after = after_keys(&specs, vals.as_array().unwrap())?;
            after_for_segment(&specs, &after, &srcs)
        };
        // the natural forms
        assert_eq!(
            conv(json!([5, 1.5, "x", 0.5, 7])).unwrap(),
            vec![
                SK::I(5),
                SK::F(1.5),
                SK::S(Some(Arc::from("x"))),
                SK::Score(0.5),
                SK::I(7)
            ]
        );
        // numbers as strings for numeric sorts, numbers for a keyword sort, an integer for a double field
        assert_eq!(
            conv(json!(["5", "1.5", 12, "0.5", "7"])).unwrap(),
            vec![
                SK::I(5),
                SK::F(1.5),
                SK::S(Some(Arc::from("12"))),
                SK::Score(0.5),
                SK::I(7)
            ]
        );
        assert_eq!(
            conv(json!([2.0, 3, 1.5, 1, 1])).unwrap()[..3],
            [SK::I(2), SK::F(3.0), SK::S(Some(Arc::from("1.5")))]
        );
        // a formatted date for a date (long) sort; null only for a text
        let d = conv(json!(["2024-01-02T00:00:00.000Z", 1, null, 1, 1])).unwrap();
        assert_eq!(
            d[0],
            SK::I(crate::index::parse_date_str("2024-01-02T00:00:00.000Z").unwrap())
        );
        assert!(conv(json!([1, null, null, 1, 1])).is_err());
        assert_eq!(d[2], SK::S(None));
        // what cannot be a key of the field is a 400, not a silently empty page
        let e = conv(json!(["abc", 1, "x", 1, 1])).unwrap_err();
        assert_eq!((e.status, e.typ.as_str()), (400, "illegal_argument_exception"));
        assert!(e.reason.contains("[i]"));
        assert!(conv(json!([1, "abc", "x", 1, 1])).is_err());
    }

    fn server() -> (Server, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("rdbs-limits-{}", crate::util::new_id()));
        let storage: Arc<dyn rdb_format::storage::Storage> =
            Arc::new(rdb_format::storage::LocalFs::new(&dir).expect("fs"));
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = rdb_format::BlockCache::new(64 << 20, budget.clone());
        let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().expect("pool"));
        let conf = ServerConf {
            version: "9.5.7".into(),
            cluster_name: "t".into(),
            node_name: "n".into(),
        };
        (Server::new(conf, storage, cache, pool, budget), dir)
    }

    fn call(s: &Server, method: &str, path_q: &str, body: &str) -> (u16, J) {
        let (path, q) = path_q.split_once('?').unwrap_or((path_q, ""));
        let query = q
            .split('&')
            .filter(|x| !x.is_empty())
            .map(|kv| match kv.split_once('=') {
                Some((k, v)) => (k.to_string(), v.to_string()),
                None => (kv.to_string(), String::new()),
            })
            .collect();
        let req = Request {
            method: method.into(),
            path: path.into(),
            query,
            headers: vec![],
            body: body.as_bytes().to_vec(),
        };
        let r = s.handle(&req);
        (r.status, crate::jsonin::from_slice(&r.body).unwrap_or(J::Null))
    }

    /// One shard, two segments: docs d0..d19 with k = g{i % 5}, n = i, v = i + 0.25, t = text.
    fn seeded() -> (Server, std::path::PathBuf) {
        let (s, dir) = server();
        let (st, _) = call(
            &s,
            "PUT",
            "/x",
            r#"{"settings":{"number_of_shards":1},"mappings":{"properties":{
                "k":{"type":"keyword"},"n":{"type":"long"},"v":{"type":"double"},"t":{"type":"text"}}}}"#,
        );
        assert_eq!(st, 200);
        for half in 0..2 {
            let mut b = String::new();
            for i in (half * 10)..(half * 10 + 10) {
                b.push_str(&format!("{{\"index\":{{\"_index\":\"x\",\"_id\":\"d{i}\"}}}}\n"));
                b.push_str(&format!(
                    "{{\"k\":\"g{}\",\"n\":{i},\"v\":{i}.25,\"t\":\"word{} common\"}}\n",
                    i % 5,
                    i % 3
                ));
            }
            let (st, r) = call(&s, "POST", "/_bulk?refresh=true", &b);
            assert_eq!((st, r["errors"].as_bool()), (200, Some(false)), "{r}");
        }
        (s, dir)
    }

    fn search(s: &Server, body: J) -> (u16, J) {
        call(s, "POST", "/x/_search", &body.to_string())
    }

    fn ids(r: &J) -> Vec<String> {
        let mut v: Vec<String> = r["hits"]["hits"]
            .as_array()
            .map(|a| a.iter().filter_map(|h| h["_id"].as_str().map(String::from)).collect())
            .unwrap_or_default();
        v.sort();
        v
    }

    #[test]
    fn id_metafield_queries_use_the_id_map() {
        let (s, dir) = seeded();
        let q = |query: J| search(&s, json!({"query": query, "size": 50}));
        assert_eq!(ids(&q(json!({"term": {"_id": "d3"}})).1), vec!["d3"]);
        assert_eq!(ids(&q(json!({"term": {"_id": {"value": "d13"}}})).1), vec!["d13"]);
        assert_eq!(
            ids(&q(json!({"terms": {"_id": ["d1", "d12", "nope"]}})).1),
            vec!["d1", "d12"]
        );
        assert_eq!(ids(&q(json!({"match": {"_id": "d7"}})).1), vec!["d7"]);
        assert!(ids(&q(json!({"term": {"_id": "missing"}})).1).is_empty());
        // prefix: d1 and d10..d19
        assert_eq!(q(json!({"prefix": {"_id": "d1"}})).0, 400);
        assert_eq!(
            q(json!({"exists": {"field": "_id"}})).1["hits"]["total"]["value"],
            json!(20)
        );
        // inside a bool filter, and negated
        let r = q(json!({"bool": {"filter": [{"term": {"k": "g1"}}, {"terms": {"_id": ["d1", "d2", "d6"]}}]}})).1;
        assert_eq!(ids(&r), vec!["d1", "d6"]);
        // a deleted document is not found by its id
        assert_eq!(call(&s, "DELETE", "/x/_doc/d3?refresh=true", "").0, 200);
        assert!(ids(&q(json!({"term": {"_id": "d3"}})).1).is_empty());
        // range over _id is rejected, as in ES
        let (st, r) = q(json!({"range": {"_id": {"gte": "d1"}}}));
        assert_eq!(st, 400, "{r}");
        assert!(r.to_string().contains("does not support range queries"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn keyword_term_score_uses_shard_statistics_once() {
        let (s, dir) = seeded();
        let (st, r) = search(&s, json!({"query": {"term": {"k": "g1"}}, "size": 50}));
        assert_eq!(st, 200);
        let hits = r["hits"]["hits"].as_array().unwrap();
        // df = 4 of 20 docs with the field, over both segments
        let expect = crate::text::Bm25::new(1.0, crate::text::idf(4, 20), 20, 20).score(1.0, 1);
        assert_eq!(hits.len(), 4);
        for h in hits {
            let got = h["_score"].as_f64().unwrap() as f32;
            assert!((got - expect).abs() < 1e-6, "score {got}, expected {expect}");
        }
        // a value absent from the dictionaries
        assert_eq!(
            search(&s, json!({"query": {"term": {"k": "zzz"}}})).1["hits"]["total"]["value"],
            json!(0)
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn oversized_requests_are_rejected_with_400() {
        let (s, dir) = seeded();
        let rejected = |body: J, needle: &str| {
            let (st, r) = search(&s, body.clone());
            assert_eq!(st, 400, "{body} → {r}");
            assert!(r.to_string().contains(needle), "{needle} not in {r}");
        };
        // histogram: gap filling between far-apart buckets with a tiny interval
        rejected(
            json!({"size": 0, "aggs": {"h": {"histogram": {"field": "v", "interval": 0.00001}}}}),
            "too_many_buckets_exception",
        );
        // the same request with a sane interval works and fills the gaps
        let (st, r) = search(
            &s,
            json!({"size": 0, "aggs": {"h": {"histogram": {"field": "n", "interval": 1}}}}),
        );
        assert_eq!(
            (st, r["aggregations"]["h"]["buckets"].as_array().map(|b| b.len())),
            (200, Some(20))
        );
        // bucket_sort: a huge window is just an empty/short page, invalid values are 400
        let sorted =
            |ps: J| json!({"size": 0, "aggs": {"t": {"terms": {"field": "k"}, "aggs": {"p": {"bucket_sort": ps}}}}});
        let most = i32::MAX;
        rejected(sorted(json!({"from": i64::MAX})), "failed to parse field [from]");
        rejected(sorted(json!({"size": i64::MAX})), "failed to parse field [size]");
        let (st, r) = search(&s, sorted(json!({"from": most, "size": most})));
        assert_eq!(
            (st, r["aggregations"]["t"]["buckets"].as_array().map(|b| b.len())),
            (200, Some(0)),
            "{r}"
        );
        let (st, r) = search(&s, sorted(json!({"from": 3, "size": most})));
        assert_eq!(
            (st, r["aggregations"]["t"]["buckets"].as_array().map(|b| b.len())),
            (200, Some(2))
        );
        rejected(sorted(json!({"size": 0})), "[size] must be a positive integer");
        rejected(sorted(json!({"from": -1})), "[from] must be a non-negative integer");
        rejected(
            sorted(json!({"from": u64::MAX})),
            "[bucket_sort] failed to parse field [from]",
        );
        // top_hits window
        rejected(
            json!({"size": 0, "aggs": {"h": {"top_hits": {"size": 5000}}}}),
            "max_inner_result_window",
        );
        // bucket_script: pathological nesting is a compile error
        let script = format!("{}params.c{}", "(".repeat(5000), ")".repeat(5000));
        rejected(
            json!({"size": 0, "aggs": {"t": {"terms": {"field": "k"}, "aggs": {
                "b": {"bucket_script": {"buckets_path": {"c": "_count"}, "script": script}}}}}}),
            "script_exception",
        );
        // clause count, nesting depth, fuzziness
        let clauses: Vec<J> = (0..limits::MAX_CLAUSE_COUNT + 1)
            .map(|i| json!({"term": {"n": i}}))
            .collect();
        rejected(
            json!({"query": {"bool": {"should": clauses}}}),
            "too_many_nested_clauses",
        );
        let words = vec!["w"; limits::MAX_CLAUSE_COUNT + 1].join(" ");
        rejected(json!({"query": {"match": {"t": words}}}), "too_many_nested_clauses");
        let mut deep = json!({"match_all": {}});
        for _ in 0..limits::MAX_NESTED_DEPTH + 1 {
            deep = json!({"bool": {"filter": [deep]}});
        }
        rejected(json!({"query": deep}), "max_nested_depth");
        rejected(
            json!({"query": {"match": {"t": {"query": "word1", "fuzziness": "50"}}}}),
            "Valid edit distances",
        );
        let (st, r) = search(
            &s,
            json!({"query": {"match": {"t": {"query": "wrd1", "fuzziness": "2"}}}}),
        );
        assert_eq!(st, 200);
        assert!(r["hits"]["total"]["value"].as_u64().unwrap() > 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn search_after_accepts_values_of_another_json_type() {
        let (s, dir) = seeded();
        let page = |sort: J, after: J| {
            let (st, r) = search(
                &s,
                json!({"size": 3, "sort": sort, "search_after": after, "_source": false}),
            );
            assert_eq!(st, 200, "{r}");
            r["hits"]["hits"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| h["_id"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        };
        // long sort: the number and its string form give the same page
        assert_eq!(page(json!([{"n": "asc"}]), json!([4])), vec!["d5", "d6", "d7"]);
        assert_eq!(page(json!([{"n": "asc"}]), json!(["4"])), vec!["d5", "d6", "d7"]);
        assert_eq!(page(json!([{"n": "desc"}]), json!(["17"])), vec!["d16", "d15", "d14"]);
        // double sort: an integer and a string
        assert_eq!(page(json!([{"v": "asc"}]), json!([4])), vec!["d4", "d5", "d6"]);
        assert_eq!(page(json!([{"v": "asc"}]), json!(["4.25"])), vec!["d5", "d6", "d7"]);
        // keyword sort with a tie-breaker; garbage for a numeric sort is a 400
        assert_eq!(
            page(json!([{"k": "asc"}, {"n": "asc"}]), json!(["g0", "10"])),
            vec!["d15", "d1", "d6"]
        );
        let (st, r) = search(&s, json!({"sort": [{"n": "asc"}], "search_after": ["abc"]}));
        assert_eq!(st, 400, "{r}");
        assert!(r
            .to_string()
            .contains("Failed to parse search_after value for field [n]"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn edge_ngram_with_zero_min_gram_is_rejected_at_index_creation() {
        let (s, dir) = server();
        let (st, r) = call(
            &s,
            "PUT",
            "/bad",
            r#"{"settings":{"analysis":{"analyzer":{"a":{"type":"custom","tokenizer":"tk"}},
                "tokenizer":{"tk":{"type":"edge_ngram","min_gram":0,"max_gram":3}}}},
                "mappings":{"properties":{"t":{"type":"text","analyzer":"a"}}}}"#,
        );
        assert_eq!(st, 400, "{r}");
        assert!(r.to_string().contains("minGram must be greater than zero"), "{r}");
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// Sorting or aggregating on `_id`: ES keeps no field data for it (`indices.id_field_data.enabled` is false).
pub fn id_fielddata() -> EsError {
    EsError::illegal(
        "Fielddata access on the _id field is disallowed, you can re-enable it by updating the dynamic cluster setting: indices.id_field_data.enabled",
    )
}

#[cfg(test)]
mod shard_claim_tests {
    use super::ShardClaim;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Every shard runs exactly once, whatever the pool and the number of shards.
    #[test]
    fn each_shard_runs_once() {
        for threads in [1, 2, 8] {
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(threads)
                .build()
                .expect("pool");
            for n in [2usize, 3, 5, 17] {
                let runs: Vec<AtomicUsize> = (0..n).map(|_| AtomicUsize::new(0)).collect();
                let run = |i: usize| {
                    // some shards take a while, so that helpers find work
                    if i.is_multiple_of(3) {
                        std::thread::sleep(std::time::Duration::from_millis(2));
                    }
                    runs[i].fetch_add(1, Ordering::Relaxed);
                };
                let claim = ShardClaim {
                    next: AtomicUsize::new(0),
                    helpers: AtomicUsize::new(0),
                    n,
                    run: &run,
                };
                pool.scope_fifo(|sc| claim.work(sc));
                assert!(
                    runs.iter().all(|r| r.load(Ordering::Relaxed) == 1),
                    "threads {threads}, n {n}"
                );
                // (a failed attempt counts too: at most one per shard, and one per thread that tried)
                assert!(claim.helpers.load(Ordering::Relaxed) <= 2 * n);
            }
        }
    }
}

/// The hits of [`fetch_serialized`] are the bytes of the hits [`fetch_in`] builds: every response, answered once
/// with serialized hits and once with the JSON tree, is the same (`took` and scroll ids aside).
#[cfg(test)]
mod serialized_hits_tests {
    use crate::api::Server;
    use crate::http::Request;
    use rdb_common::sync::Arc;
    use serde_json::{json, Value as J};
    use std::sync::atomic::{AtomicUsize, Ordering};

    thread_local! {
        /// Searches on this thread build the JSON tree of the hits.
        pub(super) static TREE_ONLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
    /// Hits serialized by `serialized_part` so far (all tests).
    pub(super) static SERIALIZED: AtomicUsize = AtomicUsize::new(0);

    fn server() -> (Server, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("rdbs-test-{}", crate::util::new_id()));
        let storage: Arc<dyn rdb_format::storage::Storage> =
            Arc::new(rdb_format::storage::LocalFs::new(&dir).expect("fs"));
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = rdb_format::cache::BlockCache::new(64 << 20, budget.clone());
        let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(3).build().expect("pool"));
        let conf = crate::api::ServerConf {
            version: "9.5.7".into(),
            cluster_name: "t".into(),
            node_name: "n".into(),
        };
        (Server::new(conf, storage, cache, pool, budget), dir)
    }

    fn call(s: &Server, method: &str, path_q: &str, body: &str) -> (u16, Vec<u8>) {
        let (path, q) = path_q.split_once('?').unwrap_or((path_q, ""));
        let query = q
            .split('&')
            .filter(|x| !x.is_empty())
            .map(|kv| match kv.split_once('=') {
                Some((k, v)) => (k.to_string(), v.to_string()),
                None => (kv.to_string(), String::new()),
            })
            .collect();
        let req = Request {
            method: method.into(),
            path: path.into(),
            query,
            headers: vec![],
            body: body.as_bytes().to_vec(),
        };
        let r = s.handle(&req);
        (r.status, r.body)
    }

    /// The body without `took` and with the scroll id blanked (they differ between two runs by design).
    fn comparable(body: &[u8]) -> String {
        let s = String::from_utf8(body.to_vec()).expect("utf-8");
        let mut s = match s.find("\"took\":") {
            Some(at) => {
                let end = at + s[at..].find(',').unwrap_or(s.len() - at);
                format!("{}{}", &s[..at], &s[end..])
            }
            None => s,
        };
        if let Some(at) = s.find("\"_scroll_id\":\"") {
            let from = at + 14;
            let end = from + s[from..].find('"').unwrap_or(0);
            s.replace_range(from..end, "");
        }
        s
    }

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
        fn pick<'a, T>(&mut self, v: &'a [T]) -> &'a T {
            &v[self.below(v.len() as u64) as usize]
        }
    }

    const WORDS: &[&str] = &[
        "alpha",
        "beta",
        "Ünïcödé",
        "日本語",
        "quote\"d",
        "back\\slash",
        "new\nline",
        "tab\there",
        "ctl\u{1}x",
        "😀emoji",
        "longer-than-eight",
        "",
        " ",
    ];

    fn doc(r: &mut Rng, i: usize) -> J {
        let mut d = serde_json::Map::new();
        if r.below(5) > 0 {
            d.insert("k".into(), json!(r.pick(WORDS)));
        }
        if r.below(4) > 0 {
            d.insert("n".into(), json!(r.below(50) as i64 - 10));
        }
        if r.below(3) > 0 {
            d.insert("f".into(), json!((r.below(1000) as f64) / 7.0));
        }
        if r.below(4) > 0 {
            d.insert("ip".into(), json!(format!("10.0.{}.{}", r.below(3), r.below(256))));
        }
        if r.below(4) > 0 {
            d.insert("ver".into(), json!(format!("1.{}.{}", r.below(4), r.below(12))));
        }
        let words: Vec<&str> = (0..1 + r.below(4)).map(|_| *r.pick(WORDS)).collect();
        d.insert("t".into(), json!(format!("{} common {i}", words.join(" "))));
        if r.below(3) == 0 {
            d.insert("arr".into(), json!([r.pick(WORDS), {"x": r.below(9)}, null, 1.5e300]));
        }
        J::Object(d)
    }

    #[test]
    fn serialized_hits_are_the_tree_hits() {
        let (s, dir) = server();
        let mapping = r#"{"settings":{"number_of_shards":3},"mappings":{"properties":{
            "k":{"type":"keyword","ignore_above":8},"n":{"type":"long"},"f":{"type":"double"},
            "ip":{"type":"ip"},"ver":{"type":"version"},"t":{"type":"text"}}}}"#;
        for name in ["sh1", "sh2"] {
            assert_eq!(call(&s, "PUT", &format!("/{name}"), mapping).0, 200);
        }
        let mut r = Rng(0x9e37_79b9_7f4a_7c15);
        let ids = ["a", "b\"q", "ü-id", "日本", "x\\y", "sp ace", "ctl\u{2}", "😀"];
        for round in 0..4 {
            let mut b = String::new();
            for i in 0..120 {
                let index = if r.below(3) == 0 { "sh2" } else { "sh1" };
                let id = format!("{}{}", r.pick(&ids), r.below(150));
                let routing = if r.below(6) == 0 {
                    format!(",\"routing\":\"r{}\"", r.below(3))
                } else {
                    String::new()
                };
                b.push_str(&format!(
                    "{{\"index\":{{\"_index\":\"{index}\",\"_id\":{}{routing}}}}}\n",
                    serde_json::to_string(&id).unwrap()
                ));
                // (sources with surrounding spaces: the hit has them trimmed)
                let pad = if r.below(4) == 0 { "  " } else { "" };
                b.push_str(&format!("{pad}{}{pad}\n", doc(&mut r, round * 1000 + i)));
            }
            let (st, body) = call(&s, "POST", "/_bulk?refresh=true", &b);
            assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
            for _ in 0..5 {
                let _ = call(&s, "DELETE", &format!("/sh1/_doc/a{}?refresh=true", r.below(150)), "");
            }
        }
        let sorts = [
            json!(null),
            json!([{"n": "asc"}]),
            json!([{"n": {"order": "desc", "missing": "_first"}}, {"f": "asc"}]),
            json!(["_doc"]),
            json!([{"_score": "desc"}, {"k": "asc"}]),
            json!([{"ip": "asc"}]),
            json!([{"ver": "desc"}, {"n": "asc"}]),
            json!([{"k": {"order": "desc", "missing": "_last"}}]),
            json!([{"f": "desc"}]),
        ];
        let queries = [
            json!({"match_all": {}}),
            json!({"match": {"t": "common alpha"}}),
            json!({"term": {"k": "beta"}}),
            json!({"bool": {"should": [{"match": {"t": "日本語"}}, {"range": {"n": {"gte": 5}}}]}}),
        ];
        let before = SERIALIZED.load(Ordering::Relaxed);
        // parts of hits the cases must have produced
        let mut seen = [
            "\"_routing\":",
            "\"_ignored\":",
            "\"_version\":",
            "\"_primary_term\":",
            "\"sort\":[\"10.0.",
            "\"_score\":null",
            "\"_id\":\"b\\\"q",
            "\\u0001",
            "\"_index\":\"sh2\"",
        ]
        .map(|p| (p, false));
        for case in 0..400 {
            let mut body = serde_json::Map::new();
            body.insert("query".into(), r.pick(&queries).clone());
            body.insert("size".into(), json!(*r.pick(&[0u64, 1, 3, 10, 40, 70, 150, 400])));
            if r.below(4) == 0 {
                body.insert("from".into(), json!(r.below(20)));
            }
            let sort = r.pick(&sorts).clone();
            if !sort.is_null() {
                body.insert("sort".into(), sort);
            }
            for key in ["version", "seq_no_primary_term", "track_scores"] {
                if r.below(3) == 0 {
                    body.insert(key.into(), json!(r.below(2) == 0));
                }
            }
            match r.below(6) {
                0 => {
                    body.insert("_source".into(), json!(false));
                }
                1 => {
                    body.insert("_source".into(), json!(true));
                }
                // (requests outside the serialized path answer as before too)
                2 => {
                    body.insert("_source".into(), json!(["k", "n"]));
                }
                3 if case % 4 == 0 => {
                    body.insert("highlight".into(), json!({"fields": {"t": {}}}));
                }
                _ => {}
            }
            let target = *r.pick(&[
                "/sh1/_search",
                "/sh1,sh2/_search",
                "/_search",
                "/sh2/_search?routing=r1",
            ]);
            let text = J::Object(body).to_string();
            let fast = call(&s, "POST", target, &text);
            TREE_ONLY.with(|c| c.set(true));
            let tree = call(&s, "POST", target, &text);
            TREE_ONLY.with(|c| c.set(false));
            assert_eq!(fast.0, tree.0, "{target} {text}");
            assert_eq!(comparable(&fast.1), comparable(&tree.1), "{target} {text}");
            crate::jsonin::from_slice::<J>(&fast.1).expect("valid JSON");
            let text = String::from_utf8_lossy(&fast.1);
            for (p, hit) in seen.iter_mut() {
                *hit |= text.contains(*p);
            }
        }
        assert!(seen.iter().all(|s| s.1), "{seen:?}");
        assert!(
            SERIALIZED.load(Ordering::Relaxed) > before,
            "the serialized path was not taken"
        );
        // scrolls: every page
        for case in 0..12 {
            let sort = r.pick(&sorts).clone();
            let mut body = json!({"size": 1 + r.below(90), "version": case % 2 == 0});
            if !sort.is_null() {
                body["sort"] = sort;
            }
            let pages = |tree: bool| -> Vec<String> {
                TREE_ONLY.with(|c| c.set(tree));
                let (st, mut page) = call(&s, "POST", "/sh1,sh2/_search?scroll=1m", &body.to_string());
                assert_eq!(st, 200);
                let mut out = Vec::new();
                for _ in 0..50 {
                    let v: J = crate::jsonin::from_slice(&page).expect("valid JSON");
                    let id = v["_scroll_id"].as_str().expect("scroll id").to_string();
                    let empty = v["hits"]["hits"].as_array().is_none_or(|h| h.is_empty());
                    out.push(comparable(&page));
                    if empty {
                        break;
                    }
                    page = call(
                        &s,
                        "POST",
                        "/_search/scroll",
                        &json!({"scroll": "1m", "scroll_id": id}).to_string(),
                    )
                    .1;
                }
                TREE_ONLY.with(|c| c.set(false));
                out
            };
            assert_eq!(pages(false), pages(true), "{body}");
        }
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
/// In-process timing of the response path on a sample of geonames (`BENCH_DIR`: `mapping.json`, `docs.json`):
/// `cargo test --release -p rdb-server --lib fetch_bench -- --ignored --nocapture`.
#[cfg(test)]
mod fetch_bench {
    use crate::api::Server;
    use crate::http::Request;
    use rdb_common::sync::Arc;
    use serde_json::json;
    use std::time::Instant;

    fn call(s: &Server, method: &str, path: &str, query: &[(&str, &str)], body: &str) -> (u16, Vec<u8>) {
        let req = Request {
            method: method.into(),
            path: path.into(),
            query: query.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            headers: vec![],
            body: body.as_bytes().to_vec(),
        };
        let r = s.handle(&req);
        (r.status, r.body)
    }

    #[test]
    #[ignore]
    fn fetch_bench() {
        let dir = std::env::var("BENCH_DIR").unwrap_or("/src/.bench".into());
        let tmp = std::env::temp_dir().join(format!("rdbs-bench-{}", crate::util::new_id()));
        let storage: Arc<dyn rdb_format::storage::Storage> =
            Arc::new(rdb_format::storage::LocalFs::new(&tmp).expect("fs"));
        let budget = rdb_common::mem::MemoryBudget::new(2 << 30, 512 << 20, 512 << 20, 512 << 20);
        let cache = rdb_format::cache::BlockCache::new(256 << 20, budget.clone());
        let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().expect("pool"));
        let conf = crate::api::ServerConf {
            version: "9.5.7".into(),
            cluster_name: "t".into(),
            node_name: "n".into(),
        };
        let s = Server::new(conf, storage, cache, pool, budget);
        let mapping = std::fs::read_to_string(format!("{dir}/mapping.json")).expect("mapping");
        assert_eq!(call(&s, "PUT", "/geonames", &[], &mapping).0, 200);
        let docs = std::fs::read_to_string(format!("{dir}/docs.json")).expect("docs");
        let lines: Vec<&str> = docs.lines().collect();
        for chunk in lines.chunks(5000) {
            let mut b = String::new();
            for l in chunk {
                b.push_str("{\"index\":{\"_index\":\"geonames\"}}\n");
                b.push_str(l);
                b.push('\n');
            }
            let (st, body) = call(&s, "POST", "/_bulk", &[], &b);
            assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body[..200.min(body.len())]));
        }
        assert_eq!(call(&s, "POST", "/geonames/_refresh", &[], "").0, 200);
        let scroll = |out: &mut Vec<u8>| {
            let (st, b) = call(
                &s,
                "POST",
                "/geonames/_search",
                &[("scroll", "1m"), ("size", "1000")],
                r#"{"query":{"match_all":{}}}"#,
            );
            assert_eq!(st, 200);
            let sid = |b: &[u8]| -> String {
                let s = String::from_utf8_lossy(&b[..b.len().min(400)]);
                let at = s.find("\"_scroll_id\":\"").expect("scroll id") + 14;
                s[at..at + s[at..].find('"').expect("end")].to_string()
            };
            let mut id = sid(&b);
            out.extend_from_slice(&b);
            for _ in 0..24 {
                let (st, b) = call(
                    &s,
                    "POST",
                    "/_search/scroll",
                    &[],
                    &json!({"scroll": "1m", "scroll_id": id}).to_string(),
                );
                assert_eq!(st, 200);
                id = sid(&b);
                out.extend_from_slice(&b);
            }
            call(
                &s,
                "DELETE",
                "/_search/scroll",
                &[],
                &json!({"scroll_id": id}).to_string(),
            );
        };
        let ops: Vec<(&str, &str)> = vec![
            ("default", r#"{"query":{"match_all":{}}}"#),
            ("term", r#"{"query":{"term":{"country_code.raw":"US"}}}"#),
            (
                "sort_pop",
                r#"{"query":{"match_all":{}},"sort":[{"population":"desc"}]}"#,
            ),
            ("size100", r#"{"query":{"match_all":{}},"size":100}"#),
        ];
        std::thread::sleep(std::time::Duration::from_secs(3));
        for _ in 0..3 {
            scroll(&mut Vec::new());
        }
        let mut sample = Vec::new();
        scroll(&mut sample);
        let n = std::env::var("BENCH_N")
            .ok()
            .and_then(|x| x.parse().ok())
            .unwrap_or(20u32);
        let t = Instant::now();
        for _ in 0..n {
            let mut o = Vec::new();
            scroll(&mut o);
        }
        eprintln!("scroll: {:?}/iter (25 pages, {} bytes)", t.elapsed() / n, sample.len());
        // per-span sums over traced scrolls
        let mut sums: crate::btree::BTreeMap<(u8, String), u64> = Default::default();
        for _ in 0..n {
            let tr = crate::obs::Trace::begin(
                Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"),
                false,
                true,
            )
            .unwrap();
            crate::obs::set_current(Some(tr.clone()));
            let mut o = Vec::new();
            scroll(&mut o);
            crate::obs::set_current(None);
            for sp in tr.spans.lock().unwrap().iter() {
                *sums.entry((sp.level, sp.name.clone())).or_default() += sp.end_ns - sp.start_ns;
            }
        }
        for ((l, name), ns) in &sums {
            eprintln!("  L{l} {name}: {:.3} ms/iter", *ns as f64 / 1e6 / n as f64);
        }
        for (name, body) in ops {
            let m = n * 200;
            let (_, b) = call(&s, "POST", "/geonames/_search", &[], body);
            let t = Instant::now();
            for _ in 0..m {
                call(&s, "POST", "/geonames/_search", &[], body);
            }
            eprintln!("{name}: {:?}/iter ({} bytes)", t.elapsed() / m, b.len());
        }
        if let Ok(out) = std::env::var("BENCH_OUT") {
            std::fs::write(out, &sample).expect("write");
        }
        drop(s);
        let _ = std::fs::remove_dir_all(&tmp);
    }
}

thread_local! {
    static UNTIL: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
}

/// Whether there is a highest score: negative infinity is that of no hits. (An infinite one is written, see `score_json`.)
fn has_max(max_score: f32) -> bool {
    max_score > f32::NEG_INFINITY && max_score < f32::INFINITY
}

/// The time that the work this thread does for somebody still has ([`until`]), `None` where nobody waits.
pub(crate) fn time_left() -> Option<std::time::Duration> {
    UNTIL.get().map(|end| end.saturating_duration_since(Instant::now()))
}

/// An error once that time is over: asked between the steps of work that goes on for long, none of which is left half
/// done.
pub(crate) fn check_time(what: &str) -> EsResult<()> {
    match time_left() {
        Some(t) if t.is_zero() => Err(EsError::new(
            504,
            "timeout_exception",
            format!("the time of the request is over: {what}"),
        )),
        _ => Ok(()),
    }
}

/// Runs `f`: the searches it makes on this thread stop at `end`, or before it where the work around this one ends.
pub(crate) fn until<T>(end: Instant, f: impl FnOnce() -> T) -> T {
    struct Back(Option<Instant>);
    impl Drop for Back {
        fn drop(&mut self) {
            UNTIL.with(|u| u.set(self.0));
        }
    }
    let _back = Back(UNTIL.with(|u| u.replace(Some(u.get().map_or(end, |around| around.min(end))))));
    f()
}
