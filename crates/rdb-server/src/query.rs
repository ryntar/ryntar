//! Query DSL: parsing JSON into a query tree and evaluating it on a segment (a set of rows + BM25 scores).
//!
//! Filters over doc values (term, terms, range, exists, ids) reduce to core predicates and use its
//! indices (keyword inverted index, block min/max). Full-text queries work over the segment's
//! text index; BM25 statistics are computed over the whole shard, as in Lucene.
use crate::error::{EsError, EsResult};
use crate::geo::Validation;
use crate::index::{parse_date, Index, SegState, ShardSnapshot};
use crate::mapping::{FType, FieldDef, Mapping};
use crate::phrasematch::{Repeats, Sloppy};
use crate::text::{idf, Bm25, TextField};
use rdb_common::sync::Arc;
use rdb_engine::scan::Pred;
use rdb_engine::schema::Value;
use roaring::RoaringBitmap;
use serde_json::Value as J;
use std::collections::HashMap;

/// Request limits with the Elasticsearch defaults. Everything a client can scale a single request with
/// (clauses, nesting, terms, buckets) is bounded here, in one place.
pub mod limits {
    use crate::error::EsError;
    use serde_json::json;

    /// `indices.query.bool.max_clause_count`: leaf clauses of one query, counted over the whole tree;
    /// every analyzed term of a full-text query is a clause, as in Lucene.
    pub const MAX_CLAUSE_COUNT: usize = 4096;
    /// `indices.query.bool.max_nested_depth`: nesting of compound queries.
    pub const MAX_NESTED_DEPTH: usize = 30;
    /// Values of a `terms_set` and of the lists the server makes itself. (Those of `terms` are for
    /// `index.max_terms_count` to say, on the shard.)
    pub const MAX_TERMS_COUNT: usize = 65_536;
    /// `search.max_buckets` default: aggregation buckets in one response.
    pub const MAX_BUCKETS: usize = 65_536;
    /// `search.max_buckets` in effect (a dynamic cluster setting, see `admin::sync_cluster_settings`).
    static MAX_BUCKETS_NOW: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(MAX_BUCKETS);
    pub fn max_buckets() -> usize {
        MAX_BUCKETS_NOW.load(std::sync::atomic::Ordering::Relaxed)
    }
    pub fn set_max_buckets(n: usize) {
        MAX_BUCKETS_NOW.store(n, std::sync::atomic::Ordering::Relaxed);
    }
    /// `search.default_search_timeout` in effect, in milliseconds (0: none, the default `-1`); a dynamic cluster
    /// setting, see `admin::sync_cluster_settings`.
    static SEARCH_TIMEOUT_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    pub fn default_search_timeout() -> Option<std::time::Duration> {
        match SEARCH_TIMEOUT_MS.load(std::sync::atomic::Ordering::Relaxed) {
            0 => None,
            ms => Some(std::time::Duration::from_millis(ms)),
        }
    }
    pub fn set_default_search_timeout(d: Option<std::time::Duration>) {
        // (a timeout below a millisecond still has to be one: 0 means none)
        let ms = d.map_or(0, |d| (d.as_millis() as u64).max(1));
        SEARCH_TIMEOUT_MS.store(ms, std::sync::atomic::Ordering::Relaxed);
    }
    /// Buckets one histogram may hold on a shard while collecting. ES bounds this with the request
    /// circuit breaker; buckets below `min_doc_count` are dropped only at the final reduce, so the
    /// shard-side cap is deliberately above `MAX_BUCKETS`.
    pub const MAX_SHARD_HISTOGRAM_BUCKETS: usize = 16 * MAX_BUCKETS;
    /// `script.max_size_in_bytes`: source of an inline script.
    pub const MAX_SCRIPT_SIZE: usize = 65_535;
    /// Recursion depth of the script parser: unary operators, casts, ternaries and call arguments take one
    /// level each, a parenthesised group two (so 100 nested groups are accepted).
    pub const MAX_SCRIPT_NESTING: usize = 200;
    /// Height of a compiled expression tree (bounds evaluation recursion; covers long operator chains).
    pub const MAX_SCRIPT_TREE_HEIGHT: usize = 256;
    /// Maximum edit distance of a fuzzy term (Lucene's Levenshtein automata go no further).
    pub const MAX_FUZZY_EDITS: u32 = 2;

    pub fn too_many_clauses() -> EsError {
        EsError::new(
            400,
            "too_many_nested_clauses",
            format!("Query contains too many nested clauses; maxClauseCount is set to {MAX_CLAUSE_COUNT}"),
        )
    }

    pub fn check_clauses(n: usize) -> Result<(), EsError> {
        if n > MAX_CLAUSE_COUNT {
            return Err(too_many_clauses());
        }
        Ok(())
    }

    pub fn too_many_buckets(max: usize) -> EsError {
        let mut e = EsError::new(
            400,
            "too_many_buckets_exception",
            format!(
                "Trying to create too many buckets. Must be less than or equal to: [{max}] but this number of buckets was exceeded. This limit can be set by changing the [search.max_buckets] cluster level setting."
            ),
        );
        e.extra = vec![("max_buckets".into(), json!(max))];
        e
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub enum Fuzz {
    #[default]
    None,
    Fixed(u32),
    Auto(u32, u32),
}

impl Fuzz {
    pub const AUTO: Fuzz = Fuzz::Auto(3, 6);
}

#[derive(Clone, Debug)]
pub enum Q {
    MatchAll(f32),
    MatchNone,
    /// `rank_feature`: documents with the feature, scored by a function of its value
    RankFeature {
        field: String,
        func: RankFn,
        boost: f32,
    },
    /// `sparse_vector`: documents with a token of the query, scored by the sum of the products of the weights
    Sparse(Arc<crate::sparse::SparseQ>),
    /// a query on a runtime field of the request (see `runtime`)
    Runtime {
        field: Arc<crate::runtime::RuntimeField>,
        pred: Arc<crate::runtime::Pred>,
        boost: f32,
    },
    /// a query on `_index`: every document of a matching index, none of the others
    IndexName {
        names: Arc<IndexNames>,
        pattern: Option<Arc<crate::multiterm::TermMatcher>>,
        boost: f32,
    },
    Term {
        field: String,
        value: J,
        boost: f32,
    },
    Terms {
        field: String,
        /// (shared: the request's cache of converted long lists knows a list by this allocation)
        values: Arc<Vec<J>>,
        boost: f32,
    },
    Range {
        field: String,
        gt: Option<J>,
        gte: Option<J>,
        lt: Option<J>,
        lte: Option<J>,
        boost: f32,
        /// how date bounds are read: `format`, `time_zone`, and the instant `now` stands for
        date: Arc<crate::datemath::DateOpts>,
        /// how the ranges of a range field have to stand to the range of the query (other fields ignore it)
        relation: crate::ranges::Relation,
    },
    Exists {
        field: String,
        boost: f32,
    },
    Ids(Vec<String>, f32),
    Prefix {
        field: String,
        value: String,
        boost: f32,
    },
    Bool {
        must: Vec<Q>,
        filter: Vec<Q>,
        should: Vec<Q>,
        must_not: Vec<Q>,
        msm: Option<J>,
        boost: f32,
    },
    ConstantScore {
        filter: Box<Q>,
        boost: f32,
    },
    DisMax {
        queries: Vec<Q>,
        tie: f32,
        boost: f32,
    },
    Match {
        field: String,
        query: String,
        and: bool,
        fuzz: Fuzz,
        prefix_length: usize,
        max_expansions: usize,
        transpositions: bool,
        msm: Option<J>,
        boost: f32,
        analyzer: Option<String>,
        /// `auto_generate_synonyms_phrase_query: false`: the words of a multi-word synonym stand anywhere
        split_synonyms: bool,
    },
    /// terms that count as one: their frequencies add up (Lucene's `SynonymQuery`)
    Synonyms {
        field: String,
        terms: Arc<Vec<String>>,
        boost: f32,
    },
    /// a phrase with one of several terms at each position (relative to the first)
    MultiPhrase {
        field: String,
        positions: Arc<Vec<(Vec<String>, u32)>>,
        slop: u32,
        boost: f32,
    },
    MatchPhrase {
        field: String,
        query: String,
        slop: u32,
        boost: f32,
        analyzer: Option<String>,
    },
    MatchPhrasePrefix {
        field: String,
        query: String,
        slop: u32,
        max_expansions: usize,
        boost: f32,
        analyzer: Option<String>,
    },
    /// `wildcard`, `regexp`, case-insensitive `prefix`: a pattern over the terms of the field
    MultiTerm {
        field: String,
        matcher: Arc<crate::multiterm::TermMatcher>,
        /// query name for messages
        name: &'static str,
        boost: f32,
    },
    /// `query_string` / `simple_query_string`: parsed syntax, expanded into ordinary queries on the shard,
    /// where the mapping tells what each field is (see `querystring`)
    QueryString {
        ast: Arc<crate::querystring::Node>,
        opts: Arc<crate::querystring::Opts>,
    },
    Fuzzy {
        field: String,
        value: String,
        fuzz: Fuzz,
        prefix_length: usize,
        max_expansions: usize,
        transpositions: bool,
        boost: f32,
    },
    MultiMatch {
        /// (shared by the queries made of this one, a query for each word)
        fields: Arc<Vec<(String, f32)>>,
        query: String,
        typ: String,
        and: bool,
        fuzz: Fuzz,
        prefix_length: usize,
        tie: f32,
        boost: f32,
        /// `minimum_should_match`, `slop`, `max_expansions`, `analyzer`
        more: Arc<MultiMatchMore>,
    },
    /// A query whose value errors and empty analysis are forgiven: `lenient: true` (a value the field
    /// cannot hold matches nothing) and `zero_terms_query: all` (text that analyzes to nothing matches
    /// everything).
    Tolerant {
        query: Box<Q>,
        lenient: bool,
        zero_terms_all: bool,
    },
    BoolPrefix {
        field: String,
        query: String,
        boost: f32,
        more: Arc<crate::scoreform::PrefixMore>,
    },
    GeoBox {
        field: String,
        top: f64,
        left: f64,
        bottom: f64,
        right: f64,
        ignore_unmapped: bool,
        boost: f32,
    },
    GeoShape {
        field: String,
        rings: crate::geo::QueryShape,
        relation: String,
        ignore_unmapped: bool,
        boost: f32,
    },
    /// `geo_grid`: points of a geohash cell or of a map tile
    GeoGrid {
        field: String,
        cell: crate::geo::GridCell,
        ignore_unmapped: bool,
        boost: f32,
    },
    /// `geo_shape` with a `circle`: points by their relation to the circle of `meters` around (lat, lon)
    GeoCircle {
        field: String,
        lat: f64,
        lon: f64,
        meters: f64,
        relation: String,
        ignore_unmapped: bool,
        boost: f32,
    },
    /// `geo_distance`: points within `meters` of (lat, lon)
    GeoDistance {
        field: String,
        lat: f64,
        lon: f64,
        meters: f64,
        plane: bool,
        ignore_unmapped: bool,
        boost: f32,
    },
    /// `boosting`: documents of `positive`, demoted where `negative` matches too
    Boosting {
        positive: Box<Q>,
        negative: Box<Q>,
        negative_boost: f32,
        boost: f32,
    },
    /// `terms_set`: documents holding at least a per-document number of the terms
    TermsSet {
        field: String,
        terms: Vec<J>,
        required: Arc<crate::scorefn::Required>,
        boost: f32,
    },
    FunctionScore(Arc<crate::scorefn::FunctionScore>),
    ScriptScore {
        query: Box<Q>,
        script: Arc<crate::rowscript::RowScript>,
        min_score: Option<f32>,
        boost: f32,
    },
    /// `script`: a filter by a boolean script
    /// a condition of the functions of EQL
    Eql(Arc<crate::eql::Filter>),
    Script {
        script: Arc<crate::rowscript::RowScript>,
        boost: f32,
    },
    /// `distance_feature`: closeness of a date or a point to an origin as the score
    DistanceFeature {
        field: String,
        origin: J,
        pivot: J,
        boost: f32,
    },
    /// `pinned`: the listed documents ahead of the organic results
    Pinned {
        /// `_id`, and the index it is in when `docs` name one
        ids: Vec<(String, Option<String>)>,
        organic: Box<Q>,
        boost: f32,
    },
    /// documents the server itself has found, by id, each with its score (see [`Listed`])
    Listed(Arc<Listed>),
    /// `more_like_this`, expanded into term queries on the shard (see `mlt`)
    MoreLikeThis(Arc<crate::mlt::Mlt>),
    /// `span_*` and `intervals`: positions of terms relative to each other (see `spans`)
    Positional(Arc<crate::spans::Positional>, f32),
    /// a query with a `_name`: evaluated as the query itself; hits report the names that matched them
    Named {
        name: String,
        query: Box<Q>,
    },
    /// `knn`: the nearest vectors of the shard to a query vector (see `vectors`)
    Knn(Arc<crate::vectors::KnnQ>),
    /// the documents a clause of the `knn` section of a search has found over all shards, with their scores
    KnnDocs(Arc<crate::vectors::KnnDocs>),
    /// `nested`: documents (or enclosing nested objects) one of whose nested objects matches a query
    /// (see `nested`)
    Nested(Arc<crate::nested::NestedQ>),
    /// (see `semantic`)
    Semantic(Arc<crate::semantic::SemanticQ>),
}

impl Q {
    /// The field a leaf query searches, when it has one (`exists` aside).
    pub fn searched_field(&self) -> Option<&str> {
        match self {
            Q::RankFeature { field, .. }
            | Q::Term { field, .. }
            | Q::Terms { field, .. }
            | Q::Range { field, .. }
            | Q::Prefix { field, .. }
            | Q::Match { field, .. }
            | Q::MatchPhrase { field, .. }
            | Q::MatchPhrasePrefix { field, .. }
            | Q::Synonyms { field, .. }
            | Q::MultiPhrase { field, .. }
            | Q::MultiTerm { field, .. }
            | Q::Fuzzy { field, .. }
            | Q::BoolPrefix { field, .. }
            | Q::GeoBox { field, .. }
            | Q::GeoShape { field, .. }
            | Q::GeoGrid { field, .. }
            | Q::GeoCircle { field, .. }
            | Q::GeoDistance { field, .. }
            | Q::TermsSet { field, .. }
            | Q::DistanceFeature { field, .. } => Some(field),
            _ => None,
        }
    }

    /// The queries directly inside this one.
    pub fn children(&self) -> Vec<&Q> {
        match self {
            Q::Bool {
                must,
                filter,
                should,
                must_not,
                ..
            } => must.iter().chain(filter).chain(should).chain(must_not).collect(),
            Q::DisMax { queries, .. } => queries.iter().collect(),
            Q::ConstantScore { filter, .. } => vec![filter],
            Q::Boosting { positive, negative, .. } => vec![positive, negative],
            Q::FunctionScore(fs) => std::iter::once(&fs.query)
                .chain(fs.functions.iter().filter_map(|f| f.filter.as_ref()))
                .collect(),
            Q::ScriptScore { query, .. } | Q::Named { query, .. } | Q::Tolerant { query, .. } => vec![query],
            Q::Pinned { organic, .. } => vec![organic],
            Q::Knn(knn) => knn.filter.iter().collect(),
            Q::Nested(n) => vec![&n.query],
            _ => vec![],
        }
    }

    /// [`Q::children`], to change them. (Of a `function_score` only the query: its filters choose no hits.)
    pub fn children_mut(&mut self) -> Vec<&mut Q> {
        match self {
            Q::Bool {
                must,
                filter,
                should,
                must_not,
                ..
            } => must.iter_mut().chain(filter).chain(should).chain(must_not).collect(),
            Q::DisMax { queries, .. } => queries.iter_mut().collect(),
            Q::ConstantScore { filter, .. } => vec![filter],
            Q::Boosting { positive, negative, .. } => vec![positive, negative],
            Q::FunctionScore(fs) => vec![&mut Arc::make_mut(fs).query],
            Q::ScriptScore { query, .. } | Q::Named { query, .. } | Q::Tolerant { query, .. } => vec![query],
            Q::Pinned { organic, .. } => vec![organic],
            _ => vec![],
        }
    }

    /// Whether evaluating the query needs scores even where the request does not (a `min_score` inside).
    pub fn forces_scores(&self) -> bool {
        match self {
            Q::FunctionScore(fs) if fs.min_score.is_some() => true,
            Q::ScriptScore { min_score: Some(_), .. } => true,
            other => other.children().into_iter().any(Q::forces_scores),
        }
    }

    /// Whether a script chooses or scores documents in it, which must run last ([`crate::scorefn::among`]).
    pub fn has_script(&self) -> bool {
        let own = match self {
            Q::Script { .. } | Q::Runtime { .. } | Q::ScriptScore { .. } => true,
            Q::TermsSet { required, .. } => matches!(**required, crate::scorefn::Required::Script(_)),
            // (a function that reads a field refuses a document without it)
            Q::FunctionScore(fs) => fs.functions.iter().any(|f| {
                use crate::scorefn::FuncKind;
                matches!(f.kind, FuncKind::Script(_) | FuncKind::FieldValue { .. })
            }),
            _ => false,
        };
        own || self.children().into_iter().any(Q::has_script)
    }

    /// Named queries inside this one (and itself), outermost first.
    pub fn named(&self) -> Vec<(&str, &Q)> {
        let mut out = Vec::new();
        if let Q::Named { name, query } = self {
            out.push((name.as_str(), &**query));
        }
        // (the names inside a nested query belong to its objects, not to the document)
        if let Q::Nested(_) = self {
            return out;
        }
        for c in self.children() {
            out.extend(c.named());
        }
        out
    }
}

/// The field of a geo query and its value: the one key of the body that is not an option.
fn geo_field<'a>(name: &str, body: &'a J, options: &[&str]) -> EsResult<(String, &'a J)> {
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing(format!("[{name}] query malformed, no start_object after query name")))?;
    let mut it = o
        .iter()
        .filter(|(k, _)| !matches!(k.as_str(), "boost" | "_name") && !options.contains(&k.as_str()));
    let (f, p) = it
        .next()
        .ok_or_else(|| EsError::parsing(format!("failed to parse [{name}] query. field name is missing")))?;
    if let Some((other, v)) = it.next() {
        if name == "geo_shape" && !v.is_object() && !v.is_array() {
            return Err(EsError::parsing(format!("query does not support [{other}]")).at_value(other));
        }
        return Err(EsError::parsing(format!(
            "failed to parse [{name}] query. unexpected field [{other}]"
        )));
    }
    Ok((f.clone(), p))
}

/// The error of a GeoJSON shape that was read whole and cannot be built.
fn geojson_error(typ: &str, why: String) -> EsError {
    let mut e = EsError::x_content("Failed to build [geojson] after last required field arrived");
    e.extra = vec![("caused_by".into(), serde_json::json!({"type": typ, "reason": why}))];
    e
}

/// The less common options of `multi_match`.
#[derive(Clone, Debug, Default)]
pub struct MultiMatchMore {
    pub msm: Option<J>,
    pub slop: u32,
    pub max_expansions: usize,
    pub analyzer: Option<String>,
    pub split_synonyms: bool,
    pub transpositions: bool,
    /// a text that is no value of a field finds nothing in it
    pub lenient: bool,
}

/// `auto_generate_synonyms_phrase_query`, on by default: its negation.
pub(crate) fn split_synonyms(name: &str, params: &J) -> EsResult<bool> {
    Ok(bool_option(name, params, "auto_generate_synonyms_phrase_query")? == Some(false))
}

/// Queries whose option may be `null`: it is read as not given.
const NULL_IS_NOTHING: &[&str] = &[
    "has_child",
    "has_parent",
    "boosting",
    "function_score",
    "geo_bounding_box",
    "geo_distance",
    "geo_grid",
    "geo_polygon",
    "geo_shape",
    "more_like_this",
    "nested",
];

/// Queries (and the bodies of `_eql/search` and `_sql`) Elasticsearch reads with its `ObjectParser`, which words the errors of an option in its own way; `true`: as a
/// `parsing_exception`.
const OBJECTS: &[(&str, bool)] = &[
    ("eql/search", false),
    ("sql/query", false),
    ("indices:data/read/sql/close_cursor", false),
    ("bool", false),
    ("combined_fields", false),
    ("distance_feature", false),
    ("ids", true),
    ("match_all", true),
    ("pinned", true),
    ("rank_feature", false),
    ("saturation", false),
    ("log", false),
    ("sigmoid", false),
    ("linear", false),
    ("script_score", false),
];

/// Where the place of an error stands that is about a whole body (`sql/query`): that of a query is told elsewhere.
fn placed(name: &str) -> &'static str {
    match name.contains("sql/") {
        true => "[{pos}] ",
        false => "",
    }
}

/// The error of an option whose value is of a kind it cannot have (`what`: "numeric", "of boolean type").
pub(crate) fn no_such_kind(name: &str, key: &str, v: &J, what: &str) -> EsError {
    let token = token_name(v);
    let e = match OBJECTS.iter().find(|o| o.0 == name) {
        Some((_, parsing)) => {
            let why = format!("{}[{name}] {key} doesn't support values of type: {token}", placed(name));
            match parsing {
                true => EsError::parsing(why),
                false => EsError::x_content(why),
            }
        }
        None if v.is_null() || v.is_array() || v.is_object() => {
            EsError::parsing(format!("[{name}] unknown token [{token}] after [{key}]"))
        }
        None => EsError::x_content(format!("Current token ({}) not {what}", lexed(v))),
    };
    e.at_value(key)
}

/// The error `e` of the text an option has.
pub(crate) fn bad_option(name: &str, key: &str, e: EsError) -> EsError {
    let Some((_, parsing)) = OBJECTS.iter().find(|o| o.0 == name) else {
        return e.at_value(key);
    };
    let why = format!("{}[{name}] failed to parse field [{key}]", placed(name));
    let mut w = match parsing {
        true => EsError::parsing(why),
        false => EsError::x_content(why),
    };
    w.extra.push(("caused_by".into(), J::Object(e.cause())));
    w.at_value(key)
}

/// A number option of the query `name`, also given as a text, as the parsers of Elasticsearch read one.
pub(crate) fn float_option(name: &str, body: &J, key: &str) -> EsResult<Option<f32>> {
    match body.get(key) {
        None => Ok(None),
        Some(J::Null) if NULL_IS_NOTHING.contains(&name) => Ok(None),
        Some(J::Number(n)) => Ok(n.as_f64().map(|x| x as f32)),
        Some(J::String(s)) => crate::querystring::java_float(s)
            .map(Some)
            .ok_or_else(|| bad_option(name, key, EsError::new(400, "number_format_exception", no_number(s)))),
        Some(v) => Err(no_such_kind(
            name,
            key,
            v,
            "numeric, can not use numeric value accessors",
        )),
    }
}

/// An option of the query `name` that is true or false, also given as a text.
pub(crate) fn bool_option(name: &str, body: &J, key: &str) -> EsResult<Option<bool>> {
    match body.get(key) {
        None => Ok(None),
        Some(J::Null) if NULL_IS_NOTHING.contains(&name) => Ok(None),
        Some(J::Bool(b)) => Ok(Some(*b)),
        Some(J::String(s)) => match s.as_str() {
            "true" => Ok(Some(true)),
            "false" => Ok(Some(false)),
            _ => {
                let why = format!("Failed to parse value [{s}] as only [true] or [false] are allowed.");
                Err(bad_option(name, key, EsError::illegal(why)))
            }
        },
        Some(v) => Err(no_such_kind(name, key, v, "of boolean type")),
    }
}

/// An option of the query `name` that is a text: a number or a boolean is read as its text.
pub(crate) fn text_option(name: &str, body: &J, key: &str) -> EsResult<Option<String>> {
    let v = match body.get(key) {
        None => return Ok(None),
        Some(v @ (J::String(_) | J::Number(_) | J::Bool(_))) => return Ok(Some(json_text(v))),
        Some(v) => v,
    };
    let token = token_name(v);
    let why = match name {
        "regexp" | "geo_distance" if v.is_null() => return Ok(None),
        "range" | "geo_shape" | "regexp" => {
            return Err(EsError::illegal(format!("Expected text but found {token}")).at_value(key));
        }
        "query_string" | "simple_query_string" if v.is_array() => format!("[{name}] query does not support [{key}]"),
        _ => format!("[{name}] unknown token [{token}] after [{key}]"),
    };
    Err(EsError::parsing(why).at_value(key))
}

/// Refuses what is no text, number or flag in any of these options.
fn plain_options(name: &str, body: &J, keys: &[&str]) -> EsResult<()> {
    keys.iter().try_for_each(|k| text_option(name, body, k).map(|_| ()))
}

/// One of the names in the `fields` of a query, with its boost.
pub(crate) fn field_spec(v: &J) -> EsResult<(String, f32)> {
    let text = match v {
        J::String(_) | J::Number(_) | J::Bool(_) => json_text(v),
        v => return Err(EsError::illegal(format!("Expected text but found {}", token_name(v)))),
    };
    let Some((field, boost)) = text.split_once('^') else {
        return Ok((text, 1.0));
    };
    let boost = crate::querystring::java_float(boost)
        .ok_or_else(|| EsError::new(400, "number_format_exception", no_number(boost)))?;
    Ok((field.to_string(), valid_boost(boost, &text)?))
}

/// Why Java cannot read the text as a number.
fn no_number(s: &str) -> String {
    match s.trim().is_empty() {
        true => "empty String".to_string(),
        false => format!("For input string: \"{s}\""),
    }
}

/// `operator` and `default_operator`: whether it is `and`.
pub(crate) fn and_option(name: &str, body: &J, key: &str) -> EsResult<bool> {
    let text = match OBJECTS.iter().any(|o| o.0 == name) {
        true => body.get(key).map(json_text),
        false => text_option(name, body, key)?,
    };
    let Some(text) = text.map(|t| t.to_uppercase()) else {
        return Ok(false);
    };
    match text.as_str() {
        "AND" => Ok(true),
        "OR" => Ok(false),
        _ => {
            let why = format!("No enum constant org.elasticsearch.index.query.Operator.{text}");
            Err(bad_option(name, key, EsError::illegal(why)))
        }
    }
}

pub(crate) fn no_id_prefix() -> EsError {
    let why = "Can only use prefix queries on keyword, text and wildcard fields - not on [_id] which is of type [_id]";
    EsError::new(400, "query_shard_exception", why)
}

/// The text of a value that is searched for, where the query gives it beside the name of its field.
fn wanted(name: &str, v: &J) -> EsResult<String> {
    match v {
        J::String(_) | J::Number(_) | J::Bool(_) => Ok(json_text(v)),
        J::Null if name == "match" => Err(EsError::illegal(format!("[{name}] requires query value"))),
        J::Null => Err(EsError::illegal("value cannot be null")),
        _ => Err(EsError::parsing(format!(
            "[{name}] query malformed, no start_object after query name"
        ))),
    }
}

/// The text a query of the full-text kind searches for.
fn searched_text(name: &str, body: &J) -> EsResult<String> {
    match body.get("query") {
        Some(v @ (J::String(_) | J::Number(_) | J::Bool(_))) => Ok(json_text(v)),
        Some(v) => Err(no_such_kind(name, "query", v, "a text")),
        None if name == "match" => Err(EsError::parsing("No text specified for text query")),
        None => Err(EsError::illegal(format!("[{name}] requires query value"))),
    }
}

fn analyzer_option(name: &str, body: &J) -> EsResult<Option<String>> {
    text_option(name, body, "analyzer")
}

pub(crate) fn boost_of(name: &str, v: &J) -> EsResult<f32> {
    valid_boost(float_option(name, v, "boost")?.unwrap_or(1.0), v)
}

/// [`boost_of`] for a query whose text may be long: the error names no more than the boost.
pub(crate) fn boost_in(name: &str, v: &J) -> EsResult<f32> {
    valid_boost(float_option(name, v, "boost")?.unwrap_or(1.0), "query")
}

/// A boost as Lucene takes one: no infinity, and nothing below zero.
pub(crate) fn finite_boost(b: f32) -> EsResult<f32> {
    match b.is_finite() && b >= 0.0 {
        true => Ok(b),
        false => {
            let b = match b {
                _ if b.is_nan() => "NaN".to_string(),
                _ if b.is_infinite() => format!("{}Infinity", if b < 0.0 { "-" } else { "" }),
                _ => format!("{b:?}"),
            };
            Err(EsError::illegal(format!("boost must be a positive float, got {b}")))
        }
    }
}

/// `b` when it may be the boost of `of`: a negative one turns the bounds that skip blocks around (hits would be lost),
/// and NaN or infinity makes scores no order holds for.
pub(crate) fn valid_boost(b: f32, of: impl std::fmt::Display) -> EsResult<f32> {
    if b.is_nan() || b == f32::INFINITY {
        let b = if b.is_nan() { "NaN" } else { "Infinity" };
        return Err(unmade(format!("boost must be a positive float, got {b}")));
    }
    if b.is_sign_negative() {
        return Err(EsError::illegal(format!(
            "negative [boost] are not allowed in [{of}], use a value between 0 and 1 to deboost"
        )));
    }
    Ok(b)
}

/// `{field: value}` or `{field: {value/query: .., ...}}` → (field, parameters)
pub(crate) fn single_field<'a>(name: &str, v: &'a J) -> EsResult<(String, &'a J)> {
    let o = v
        .as_object()
        .ok_or_else(|| EsError::parsing(format!("[{name}] query malformed, no start_object after query name")))?;
    let mut it = o.iter();
    let (f, p) = it
        .next()
        .ok_or_else(|| EsError::illegal(format!("[{name}] query doesn't support multiple fields, found none")))?;
    // (`boost` and `_name` belong into the object of the field: beside it they are read as fields)
    if let Some((g, _)) = it.next() {
        let why = format!("[{name}] query doesn't support multiple fields, found [{f}] and [{g}]");
        return Err(EsError::parsing(why).at_beside(&[name, f, g]));
    }
    Ok((f.clone(), p))
}

/// The error about a plain value in the body of a query whose fields have objects or lists.
fn not_a_field(name: &str, body: &J, allowed: &[&str]) -> Option<EsError> {
    let o = body.as_object()?;
    let plain =
        |(k, v): (&String, &J)| !v.is_object() && !v.is_array() && !v.is_null() && !allowed.contains(&k.as_str());
    let at = o.iter().position(plain)?;
    let k = o.keys().nth(at)?;
    let e = EsError::parsing(format!("[{name}] query does not support [{k}]"));
    Some(match at.checked_sub(1).and_then(|i| o.keys().nth(i)) {
        Some(before) => e.at_beside(&[name, before, k]),
        None => e.at_beside(&[name, k]),
    })
}

/// The field of a `terms` query, beside which its `boost` and `_name` stand.
fn terms_field(v: &J) -> EsResult<(String, &J)> {
    let o = v
        .as_object()
        .ok_or_else(|| EsError::parsing("[terms] query malformed, no start_object after query name"))?;
    let mut it = o
        .iter()
        .filter(|(k, v)| v.is_array() || v.is_object() || !matches!(k.as_str(), "boost" | "_name"));
    let (f, p) = it.next().ok_or_else(|| {
        let why = "[terms] query requires a field name, followed by array of terms or a document lookup specification";
        EsError::parsing(why).at_end(&["terms"])
    })?;
    if let Some(e) = not_a_field("terms", v, &["boost", "_name"]) {
        return Err(e);
    }
    match it.next() {
        Some((g, J::Array(_))) => {
            Err(EsError::parsing("[terms] query does not support multiple fields").at_beside(&["terms", f, g]))
        }
        Some((g, _)) => {
            let why =
                format!("[terms] query does not support more than one field. Already got: [{f}] but also found [{g}]");
            Err(EsError::parsing(why).at_beside(&["terms", f, g]))
        }
        None => Ok((f.clone(), p)),
    }
}

/// `fuzziness`: `AUTO` (optionally `AUTO:low,high`) or an edit distance 0..=2 given as a number or a string.
/// Anything above 2 is rejected like in ES (`Fuzziness.fromEdits`), not silently clamped.
pub(crate) fn parse_fuzz(v: Option<&J>) -> EsResult<Fuzz> {
    let edits = |x: f64, shown: &dyn std::fmt::Display| -> EsResult<Fuzz> {
        // ES truncates the float form ("1.5" → 1)
        let n = x.trunc();
        if !(0.0..=limits::MAX_FUZZY_EDITS as f64).contains(&n) {
            return Err(EsError::illegal(format!(
                "Valid edit distances are [0, 1, 2] but was [{shown}]"
            )));
        }
        Ok(Fuzz::Fixed(n as u32))
    };
    match v {
        None => Ok(Fuzz::None),
        Some(J::String(s)) if s.eq_ignore_ascii_case("AUTO") => Ok(Fuzz::AUTO),
        Some(J::String(s)) if s.get(..5).is_some_and(|p| p.eq_ignore_ascii_case("AUTO:")) => auto_fuzz(s),
        Some(J::String(s)) => {
            let x: f64 = s
                .trim()
                .parse()
                .map_err(|_| EsError::illegal(format!("fuzziness cannot be [{s}].")))?;
            if x.fract() != 0.0 {
                let why = format!("fuzziness needs to be one of 0.0, 1.0 or 2.0 but was {x}");
                return Err(EsError::illegal(why));
            }
            edits(x, s)
        }
        Some(J::Number(n)) => {
            let x = n.as_f64().unwrap_or(f64::NAN);
            // (the number that was cut is shown)
            match x.abs() < i32::MAX as f64 {
                true => edits(x, &(x as i32)),
                false => edits(x, n),
            }
        }
        Some(other) => Err(EsError::illegal(format!(
            "Can't parse fuzziness on token: [{}]",
            token_name(other)
        ))),
    }
}

/// The analyzer a text searched in a field goes through.
fn analyzer_name(f: &FieldDef) -> &str {
    f.search_analyzer().unwrap_or("keyword")
}

/// The kind of a value as the parser of Elasticsearch names it.
pub(crate) fn token_name(v: &J) -> &'static str {
    match v {
        J::Number(_) => "VALUE_NUMBER",
        J::String(_) => "VALUE_STRING",
        J::Bool(_) => "VALUE_BOOLEAN",
        J::Null => "VALUE_NULL",
        J::Array(_) => "START_ARRAY",
        J::Object(_) => "START_OBJECT",
    }
}

/// What its reader calls a value that cannot be one of another kind.
pub(crate) fn lexed(v: &J) -> &'static str {
    match v {
        J::Bool(true) => "VALUE_TRUE",
        J::Bool(false) => "VALUE_FALSE",
        J::Number(n) if !n.is_f64() => "VALUE_NUMBER_INT",
        J::Number(_) => "VALUE_NUMBER_FLOAT",
        v => token_name(v),
    }
}

/// An integer option of the query `name`, `or` when it is not given.
pub(crate) fn int_option(name: &str, body: &J, key: &str, or: i32) -> EsResult<i32> {
    match body.get(key) {
        None => Ok(or),
        Some(J::Number(n)) => n
            .as_f64()
            .map(f64::trunc)
            .filter(|x| (i32::MIN as f64..=i32::MAX as f64).contains(x))
            .map(|x| x as i32)
            .ok_or_else(|| {
                let why = format!("Numeric value ({n}) out of range of int (-2147483648 - 2147483647)");
                EsError::x_content(why).at_value(key)
            }),
        // (the text of any number, whose fraction is cut)
        Some(J::String(s)) => match crate::util_fmt::parse_java_double(s) {
            // (what is no number is 0, as where Java casts one)
            Some(x) if x.is_nan() || (i32::MIN as f64..=i32::MAX as f64).contains(&x.trunc()) => Ok(x as i32),
            Some(_) => {
                let why = format!("Value [{s}] is out of range for an integer");
                Err(EsError::illegal(why).at_value(key))
            }
            None => Err(EsError::new(400, "number_format_exception", no_number(s)).at_value(key)),
        },
        Some(v @ J::Bool(_)) => Err(no_such_kind(
            name,
            key,
            v,
            "numeric, can not use numeric value accessors",
        )),
        Some(v) => {
            let why = format!("[{name}] unknown token [{}] after [{key}]", token_name(v));
            Err(EsError::parsing(why).at_value(key))
        }
    }
}

/// Refuses a way of making queries of many terms that there is not. Whether the one there is scores them all alike is all
/// that is used of it (see docs/compatibility.md, "Queries").
pub(crate) fn rewrite_method(v: Option<&J>) -> EsResult<bool> {
    let Some(name) = v.filter(|v| !v.is_null()).map(json_text) else {
        return Ok(false);
    };
    let top = ["top_terms_", "top_terms_boost_", "top_terms_blended_freqs_"];
    let known = matches!(
        name.as_str(),
        "constant_score" | "constant_score_blended" | "constant_score_boolean" | "scoring_boolean"
    ) || (top.iter().filter_map(|t| name.strip_prefix(t))).any(|n| n.parse::<i32>().is_ok());
    if known {
        return Ok(name.starts_with("constant_score"));
    }
    Err(unmade(format!("Failed to parse rewrite_method [{name}]")))
}

/// What the fields of a query that are not the best of them add, as Lucene takes it. (No number is none of them.)
fn tie_of(tie: f32) -> EsResult<()> {
    match (0.0..=1.0).contains(&tie) {
        true => Ok(()),
        false => Err(unmade("tieBreakerMultiplier must be in [0, 1]".into())),
    }
}

/// What a shard cannot make a query of.
/// Refuses a text that `combined_fields` cannot search.
fn combinable(f: &FieldDef) -> EsResult<()> {
    if f.extra.get("similarity").and_then(J::as_str) == Some("boolean") {
        return Err(EsError::illegal(
            "[combined_fields] queries cannot be used with per-field similarities",
        ));
    }
    if matches!(f.ty, FType::SearchAsYouType { .. } | FType::GeoPoint | FType::GeoShape) {
        return Err(unmade(format!(
            "Field [{}] of type [{}] does not support [combined_fields] queries",
            f.path,
            f.type_name()
        )));
    }
    Ok(())
}

/// Refuses a text whose words have no places, for spans and intervals.
fn with_positions(f: &FieldDef, intervals: bool) -> EsResult<()> {
    let why = match intervals {
        true if matches!(f.ty, FType::SearchAsYouType { .. }) => format!(
            "Can only use interval queries on text fields - not on [{}] which is of type [search_as_you_type]",
            f.path
        ),
        true if !has_positions(f) => format!(
            "Cannot create intervals over field [{}] with no positions indexed",
            f.path
        ),
        false if !has_positions(f) || f.type_name() == "match_only_text" => format!(
            "Span term query requires position data, but field {} was indexed without position data",
            f.path
        ),
        _ => return Ok(()),
    };
    Err(EsError::illegal(why))
}

/// The words of the longest field of shingles of a `search_as_you_type`.
fn most_words(f: &FieldDef) -> usize {
    let given = f.extra.get("max_shingle_size").and_then(J::as_u64);
    given.map_or(3, |n| n.clamp(2, 4) as usize)
}

/// Whether the places of the words of a text are known to searches.
pub(crate) fn has_positions(f: &FieldDef) -> bool {
    let options = f.extra.get("index_options").and_then(J::as_str);
    !crate::ip::disabled(f, "index") && !matches!(options, Some("docs" | "freqs"))
}

pub(crate) fn unmade(why: String) -> EsError {
    let mut e = EsError::new(400, "query_shard_exception", format!("failed to create query: {why}"));
    e.extra
        .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
    e
}

/// Refuses a query by a value on a field of places.
fn geometry(f: &FieldDef, q: &Q) -> EsResult<()> {
    let kind = match q {
        Q::Terms { values, .. } if values.is_empty() => return Ok(()),
        Q::Term { .. } | Q::Terms { .. } | Q::TermsSet { .. } => {
            return Err(unmade(format!(
                "Geometry fields do not support exact searching, use dedicated geometry queries instead: [{}]",
                f.path
            )))
        }
        Q::Range { .. } => return Err(no_ranges(&f.path, f.type_name())),
        Q::Match { .. } | Q::MultiMatch { .. } => "match",
        Q::MatchPhrase { .. } => "match_phrase",
        Q::MatchPhrasePrefix { .. } => "match_phrase_prefix",
        Q::BoolPrefix { .. } => "match_bool_prefix",
        Q::Prefix { .. } => return Err(wrong_type("prefix", "keyword, text and wildcard", f)),
        Q::MultiTerm { matcher, .. } => {
            return Err(match matcher.source().regexp_len() {
                Some(_) => wrong_type("regexp", "keyword and text", f),
                None => wrong_type("wildcard", "keyword, text and wildcard", f),
            })
        }
        Q::Fuzzy { .. } => return Err(unmade(wrong_type("fuzzy", "keyword and text", f).reason)),
        _ => return Ok(()),
    };
    Err(unmade(format!(
        "Field [{}] of type [{}] does not support {kind} queries",
        f.path,
        f.type_name()
    )))
}

fn wrong_type(query: &str, on: &str, f: &FieldDef) -> EsError {
    EsError::new(
        400,
        "query_shard_exception",
        format!(
            "Can only use {query} queries on {on} fields - not on [{}] which is of type [{}]",
            f.path,
            f.type_name()
        ),
    )
}

pub(crate) fn no_ranges(field: &str, typ: &str) -> EsError {
    unmade(format!(
        "Field [{field}] of type [{typ}] does not support range queries"
    ))
}

/// `max_expansions` and `prefix_length` of a query that may be fuzzy. (Lucene keeps as many terms of a fuzzy one as a
/// query may have clauses.)
pub(crate) fn fuzzy_options(name: &str, body: &J) -> EsResult<(usize, usize)> {
    let (most, prefix) = (
        int_option(name, body, "max_expansions", 50)?,
        int_option(name, body, "prefix_length", 0)?,
    );
    if most <= 0 {
        return Err(EsError::illegal(format!(
            "[{name}] requires maxExpansions to be positive."
        )));
    }
    if prefix < 0 {
        return Err(EsError::illegal(format!(
            "[{name}] requires prefix length to be non-negative."
        )));
    }
    Ok((most as usize, prefix as usize))
}

/// `slop`.
fn slop_of(name: &str, body: &J) -> EsResult<u32> {
    let slop = int_option(name, body, "slop", 0)?;
    u32::try_from(slop).map_err(|_| EsError::illegal("No negative slop allowed."))
}

/// The fields of a `multi_match` or a `query_string`: one named twice has the boost given last.
pub(crate) fn each_once(fields: Vec<(String, f32)>) -> Vec<(String, f32)> {
    let mut at: std::collections::HashMap<String, usize> = Default::default();
    let mut out: Vec<(String, f32)> = Vec::with_capacity(fields.len());
    for (f, b) in fields {
        match at.get(&f) {
            Some(&i) => out[i].1 = b,
            None => {
                at.insert(f.clone(), out.len());
                out.push((f, b));
            }
        }
    }
    out
}

fn auto_fuzz(s: &str) -> EsResult<Fuzz> {
    let bad = |why: String| EsError::new(400, "parse_exception", why);
    let limits = s[5..].trim_end_matches(',');
    let Some((low, high)) = limits.split_once(',').filter(|(_, high)| !high.contains(',')) else {
        return Err(bad("failed to find low and high distance values".into()));
    };
    let (Ok(low), Ok(high)) = (low.parse::<i32>(), high.parse::<i32>()) else {
        return Err(bad(format!("failed to parse [{s}] as a \"auto:int,int\"")));
    };
    if low < 0 || high < 0 || low > high {
        return Err(EsError::illegal(
            "fuzziness wrongly configured, must be: lowDistance > 0, highDistance > 0 and lowDistance <= highDistance",
        ));
    }
    Ok(Fuzz::Auto(low as u32, high as u32))
}

/// Parse a query and validate it against the request limits (clause count, nesting depth, terms count).
pub fn parse(v: &J) -> EsResult<Q> {
    let q = OneQuery::of(|| parse_q(v))?;
    let mut clauses = 0usize;
    check_limits(&q, 0, &mut clauses)?;
    Ok(q)
}

/// Limits over the parsed tree. Depth counts compound queries (bool, dis_max, constant_score); the JSON
/// itself cannot nest deeper than serde_json's recursion limit, so the walk is bounded.
pub(crate) fn check_limits(q: &Q, depth: usize, clauses: &mut usize) -> EsResult<()> {
    let nested = |list: &[&[Q]], clauses: &mut usize| -> EsResult<()> {
        if depth + 1 > limits::MAX_NESTED_DEPTH {
            return Err(EsError::illegal(format!(
                "The nested depth of the query exceeds the maximum nested depth for bool queries set in [indices.query.bool.max_nested_depth] which is [{}]",
                limits::MAX_NESTED_DEPTH
            )));
        }
        for qs in list {
            for q in *qs {
                check_limits(q, depth + 1, clauses)?;
            }
        }
        Ok(())
    };
    match q {
        Q::Bool {
            must,
            filter,
            should,
            must_not,
            ..
        } => nested(&[must, filter, should, must_not], clauses),
        Q::DisMax { queries, .. } => nested(&[queries], clauses),
        Q::ConstantScore { filter, .. } => nested(&[std::slice::from_ref(&**filter)], clauses),
        Q::Named { query, .. } | Q::Tolerant { query, .. } => check_limits(query, depth, clauses),
        Q::Boosting { .. } | Q::FunctionScore(_) | Q::ScriptScore { .. } | Q::Pinned { .. } | Q::Nested(_) => {
            if depth + 1 > limits::MAX_NESTED_DEPTH {
                return Err(EsError::illegal(format!(
                    "The nested depth of the query exceeds the maximum nested depth for bool queries set in [indices.query.bool.max_nested_depth] which is [{}]",
                    limits::MAX_NESTED_DEPTH
                )));
            }
            for c in q.children() {
                check_limits(c, depth + 1, clauses)?;
            }
            Ok(())
        }
        leaf => {
            let n = match leaf {
                Q::TermsSet { terms, .. } => terms.len(),
                Q::Listed(l) => l.ids.len(),
                Q::Runtime { pred, .. } => pred.terms(),
                _ => 0,
            };
            if n > limits::MAX_TERMS_COUNT {
                return Err(EsError::illegal(format!(
                    "The number of terms [{n}] used in the Terms Query request has exceeded the allowed maximum of [{}]. This maximum can be set by changing the [index.max_terms_count] index level setting.",
                    limits::MAX_TERMS_COUNT
                )));
            }
            *clauses += match leaf {
                Q::Positional(p, _) => p.query.leaves(),
                _ => 1,
            };
            limits::check_clauses(*clauses)?;
            // (the filters of a `knn` clause and the like)
            let inner = leaf.children();
            if !inner.is_empty() && depth + 1 > limits::MAX_NESTED_DEPTH {
                return Err(EsError::illegal(format!(
                    "The nested depth of the query exceeds the maximum nested depth for bool queries set in [indices.query.bool.max_nested_depth] which is [{}]",
                    limits::MAX_NESTED_DEPTH
                )));
            }
            for c in inner {
                check_limits(c, depth + 1, clauses)?;
            }
            Ok(())
        }
    }
}

/// Parses a query nested in another one (the limits are checked once, on the whole tree).
pub(crate) fn parse_inner(v: &J) -> EsResult<Q> {
    parse_q(v)
}

/// `_name` of a query: at the top of its body, or inside the object of its single field.
fn query_name(body: &J) -> Option<String> {
    let text = |n: &J| (!n.is_null()).then(|| json_text(n));
    let o = body.as_object()?;
    if let Some(n) = o.get("_name") {
        return text(n);
    }
    let mut fields = o.values().filter(|v| v.is_object());
    match (fields.next(), fields.next()) {
        (Some(f), None) if o.len() <= 2 => f.get("_name").and_then(text),
        _ => None,
    }
}

/// Options a query accepts; anything else is an error, as in Elasticsearch.
pub(crate) fn only(name: &str, o: &serde_json::Map<String, J>, allowed: &[&str]) -> EsResult<()> {
    match o.keys().find(|k| !allowed.contains(&k.as_str())) {
        Some(k) => Err(EsError::parsing(format!("[{name}] query does not support [{k}]")).at_value(k)),
        None => Ok(()),
    }
}

/// The options of a `match` query.
const MATCH_KEYS: &[&str] = &[
    "query",
    "analyzer",
    "operator",
    "fuzziness",
    "prefix_length",
    "max_expansions",
    "minimum_should_match",
    "fuzzy_transpositions",
    "fuzzy_rewrite",
    "lenient",
    "zero_terms_query",
    "auto_generate_synonyms_phrase_query",
    "boost",
    "_name",
];

/// The queries Elasticsearch 9.5.7 knows by name: the candidates of its "did you mean".
const QUERY_NAMES: &[&str] = &[
    "bool",
    "boosting",
    "combined_fields",
    "constant_score",
    "dis_max",
    "distance_feature",
    "exists",
    "field_masking_span",
    "function_score",
    "fuzzy",
    "geo_bounding_box",
    "geo_distance",
    "geo_grid",
    "geo_polygon",
    "geo_shape",
    "has_child",
    "has_parent",
    "ids",
    "intervals",
    "knn",
    "kql",
    "match",
    "match_all",
    "match_bool_prefix",
    "match_none",
    "match_phrase",
    "match_phrase_prefix",
    "more_like_this",
    "multi_match",
    "nested",
    "parent_id",
    "percolate",
    "pinned",
    "prefix",
    "query_string",
    "range",
    "rank_feature",
    "regexp",
    "rule",
    "rule_query",
    "script",
    "script_score",
    "semantic",
    "shape",
    "simple_query_string",
    "span_containing",
    "span_field_masking",
    "span_first",
    "span_gap",
    "span_multi",
    "span_near",
    "span_not",
    "span_or",
    "span_term",
    "span_within",
    "sparse_vector",
    "term",
    "terms",
    "terms_set",
    "text_expansion",
    "weighted_tokens",
    "wildcard",
    "wrapper",
];

/// Where a query that only the server makes has [`own_word`].
pub(crate) const OWN: &str = "own";

/// Random bits of this process: what has them was made here, and is not of a client.
pub(crate) fn own_word() -> &'static str {
    static WORD: rdb_common::sync::LazyLock<String> = rdb_common::sync::LazyLock::new(|| {
        use std::hash::{BuildHasher, Hasher};
        let word = || std::collections::hash_map::RandomState::new().build_hasher().finish();
        format!("{:016x}{:016x}", word(), word())
    });
    &WORD
}

/// Refuses the queries and keys the server writes for itself in what a client sent.
pub(crate) fn not_own(key: &str, v: &J) -> EsResult<()> {
    let made = match key {
        LISTED | crate::eql::FILTER => v.get("ids").or_else(|| v.get("steps")).is_some(),
        "__runtime" => v.get("def").is_some(),
        _ => false,
    };
    match made && v.get(OWN).and_then(J::as_str) != Some(own_word()) {
        true => Err(unknown_query(key)),
        false => Ok(()),
    }
}

/// The key of [`Listed`] in a request of the server to itself.
pub(crate) const LISTED: &str = "_listed";

/// The documents of one index a join or percolate query has found: a list, where a `bool` with a clause for each would go
/// past the limit of clauses.
///
/// Only the server makes one ([`own_word`]).
#[derive(Debug)]
pub struct Listed {
    pub index: Option<String>,
    /// the keyword field that has the ids (`None`: the documents of these ids)
    pub field: Option<String>,
    pub ids: Vec<(String, f32)>,
}

impl Listed {
    fn parse(body: &J) -> EsResult<Listed> {
        let ids = (body["ids"].as_array()).ok_or_else(|| unknown_query(LISTED))?.iter();
        let ids: Option<Vec<(String, f32)>> = ids
            .map(|x| Some((x[0].as_str()?.to_string(), x[1].as_f64()? as f32)))
            .collect();
        let of = |k: &str| body[k].as_str().map(String::from);
        Ok(Listed {
            index: of("index"),
            field: of("field"),
            ids: ids.ok_or_else(|| EsError::parsing("[_listed] requires ids with scores"))?,
        })
    }

    /// The request: documents of `index` with these ids, or with one of them in `field`.
    pub fn json(index: Option<&str>, field: Option<&str>, ids: &[(String, f64)]) -> J {
        let ids: Vec<J> = ids.iter().map(|(id, s)| serde_json::json!([id, s])).collect();
        serde_json::json!({LISTED: {"index": index, "field": field, "ids": ids, OWN: own_word()}})
    }
}

/// "unknown query [x] did you mean [y]?", as Elasticsearch words it: the known names whose Levenshtein
/// similarity (Lucene's: 1 − distance / longer length) is above 0.5, the closest first, then by name.
pub(crate) fn unknown_query(name: &str) -> EsError {
    let mut e = EsError::parsing(format!("unknown query [{name}]{}", did_you_mean(name, QUERY_NAMES)));
    let mut cause = serde_json::Map::new();
    cause.insert("type".into(), J::String("named_object_not_found_exception".into()));
    cause.insert("reason".into(), J::String(format!("[{{pos}}] unknown field [{name}]")));
    e.extra.push(("caused_by".into(), J::Object(cause)));
    e.at_value(name)
}

pub(crate) fn did_you_mean(name: &str, candidates: &[&str]) -> String {
    did_you_mean_above(name, candidates, 0.5)
}

/// `did_you_mean` with the least similarity a candidate needs (Elasticsearch's settings use 0.7).
pub(crate) fn did_you_mean_above(name: &str, candidates: &[&str], least: f32) -> String {
    let lev = |a: &str, b: &str| -> usize {
        let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
        let mut prev: Vec<usize> = (0..=b.len()).collect();
        for i in 1..=a.len() {
            let mut cur = vec![i; b.len() + 1];
            for j in 1..=b.len() {
                let cost = usize::from(a[i - 1] != b[j - 1]);
                cur[j] = (prev[j] + 1).min(cur[j - 1] + 1).min(prev[j - 1] + cost);
            }
            prev = cur;
        }
        prev[b.len()]
    };
    let length = name.chars().count();
    let mut close: Vec<(f32, &str)> = candidates
        .iter()
        .filter_map(|c| {
            let of = c.chars().count();
            let longer = length.max(of).max(1);
            let like = |edits: usize| 1.0 - edits as f32 / longer as f32;
            // (as many edits as the lengths differ by, at the least: a long name is like none of them)
            (like(length.abs_diff(of)) > least).then(|| (like(lev(name, c)), *c))
        })
        .filter(|(d, _)| *d > least)
        .collect();
    close.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(b.1)));
    match close.len() {
        0 => String::new(),
        1 => format!(" did you mean [{}]?", close[0].1),
        _ => format!(
            " did you mean any of [{}]?",
            close.iter().map(|(_, c)| *c).collect::<Vec<_>>().join(", ")
        ),
    }
}

/// `fuzzy_transpositions`
fn transpositions(name: &str, opts: &J) -> EsResult<bool> {
    Ok(bool_option(name, opts, "fuzzy_transpositions")?.unwrap_or(true))
}

fn tolerant(name: &str, q: Q, lenient: bool, opts: &J) -> EsResult<Q> {
    let q = index_name_query(q);
    let given = match OBJECTS.iter().any(|o| o.0 == name) {
        true => opts.get("zero_terms_query").map(json_text),
        false => text_option(name, opts, "zero_terms_query")?,
    };
    let zero_terms_all = match given {
        Some(z) if z.eq_ignore_ascii_case("all") => true,
        Some(z) if !z.eq_ignore_ascii_case("none") => {
            let why = format!("Unsupported zero_terms_query value [{z}]");
            return Err(bad_option(name, "zero_terms_query", EsError::parsing(why)));
        }
        _ => false,
    };
    Ok(match lenient || zero_terms_all {
        true => Q::Tolerant {
            query: Box::new(q),
            lenient,
            zero_terms_all,
        },
        false => q,
    })
}

/// Queries in queries while they are parsed (the limit of Elasticsearch, on some kinds, comes after that).
const MAX_PARSE_DEPTH: usize = 150;

fn parse_q(v: &J) -> EsResult<Q> {
    thread_local!(static DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) });
    struct Level;
    impl Drop for Level {
        fn drop(&mut self) {
            DEPTH.with(|d| d.set(d.get() - 1));
        }
    }
    // (JSON in the base64 of a `wrapper` starts to count its levels anew, this does not)
    let depth = DEPTH.with(|d| {
        d.set(d.get() + 1);
        d.get()
    });
    let _level = Level;
    if depth > MAX_PARSE_DEPTH {
        return Err(EsError::illegal(format!(
            "The nested depth of the query exceeds the maximum nested depth for bool queries set in [indices.query.bool.max_nested_depth] which is [{}]",
            limits::MAX_NESTED_DEPTH
        )));
    }
    let q = index_name_query(parse_plain(v)?);
    let one = v.as_object().and_then(|o| o.iter().next());
    // (as text elsewhere)
    if let Some((name, n)) = one.and_then(|(k, b)| Some((k, b.get("_name")?))) {
        if !n.is_string() && OBJECTS.iter().any(|o| o.0 == name) {
            return Err(no_such_kind(name, "_name", n, "a text"));
        }
    }
    // (a query on a runtime field stands inside another one)
    let named = one.and_then(|(k, b)| query_name(if k == "__runtime" { &b["query"] } else { b }));
    Ok(match named {
        Some(name) => Q::Named {
            name,
            query: Box::new(q),
        },
        None => q,
    })
}

/// The function of a `rank_feature` query.
#[derive(Clone, Copy, Debug)]
pub enum RankFn {
    /// `pivot`, or the approximate mean of the feature over the shard when absent
    Saturation(Option<f32>),
    Log(f32),
    Sigmoid(f32, f32),
    Linear,
}

fn parse_rank_feature(body: &J) -> EsResult<Q> {
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing("[rank_feature] query malformed"))?;
    // (what Elasticsearch calls the object of the query and those in it)
    const OPTIONS: [&str; 7] = ["field", "saturation", "log", "sigmoid", "linear", "boost", "_name"];
    let known = |of: &str, o: &serde_json::Map<String, J>, allowed: &[&str]| match o
        .keys()
        .find(|k| !allowed.contains(&k.as_str()))
    {
        Some(k) => {
            let why = format!("[{of}] unknown field [{k}]{}", did_you_mean(k, allowed));
            Err(EsError::x_content(why).at_value(k))
        }
        None => Ok(()),
    };
    known("feature", o, &OPTIONS)?;
    let field = o
        .get("field")
        .and_then(|x| x.as_str())
        .ok_or_else(|| EsError::parsing("[rank_feature] requires [field]"))?
        .to_string();
    let given: Vec<&str> = ["log", "saturation", "sigmoid", "linear"]
        .into_iter()
        .filter(|k| o.contains_key(*k))
        .collect();
    if given.len() > 1 {
        let mut e = EsError::new(
            400,
            "x_content_parse_exception",
            "Failed to build [feature] after last required field arrived",
        );
        let mut c = serde_json::Map::new();
        c.insert("type".into(), "illegal_argument_exception".into());
        c.insert(
            "reason".into(),
            "Can only specify one of [log], [saturation], [sigmoid] and [linear]".into(),
        );
        e.extra.push(("caused_by".into(), J::Object(c)));
        return Err(e);
    }
    let num = |of: &str, k: &str| -> EsResult<f32> {
        float_option(of, &o[of], k)?.ok_or_else(|| {
            let mut e = EsError::x_content(format!("[feature] failed to parse field [{of}]"));
            let why = format!("Required [{k}]");
            e.extra.push((
                "caused_by".into(),
                serde_json::json!({"type": "illegal_argument_exception", "reason": why}),
            ));
            e.at_value(of)
        })
    };
    let of = given.first().copied();
    if let Some(of) = of {
        let Some(own) = o[of].as_object() else {
            let why = format!("[feature] {of} doesn't support values of type: {}", token_name(&o[of]));
            return Err(EsError::x_content(why).at_value(of));
        };
        known(
            of,
            own,
            match of {
                "log" => &["scaling_factor"],
                "sigmoid" => &["pivot", "exponent"],
                "saturation" => &["pivot"],
                _ => &[],
            },
        )?;
    }
    let func = match of {
        Some("log") => RankFn::Log(num("log", "scaling_factor")?),
        Some("sigmoid") => RankFn::Sigmoid(num("sigmoid", "pivot")?, num("sigmoid", "exponent")?),
        Some("linear") => RankFn::Linear,
        Some(_) => RankFn::Saturation(float_option("saturation", &o["saturation"], "pivot")?),
        None => RankFn::Saturation(None),
    };
    let check = |ok: bool, what: &str, x: f32| match ok && x.is_finite() {
        true => Ok(()),
        false => Err(EsError::new(
            400,
            "query_shard_exception",
            format!(
                "failed to create query: {what}, got: {}",
                match x.is_infinite() {
                    true => "Infinity".into(),
                    false => format!("{x:?}"),
                }
            ),
        )),
    };
    match func {
        RankFn::Saturation(Some(p)) => check(p > 0.0, "pivot must be > 0", p)?,
        RankFn::Log(sf) => check(sf >= 1.0, "scalingFactor must be >= 1", sf)?,
        RankFn::Sigmoid(p, a) => {
            check(p > 0.0, "pivot must be > 0", p)?;
            check(a > 0.0, "exp must be > 0", a)?;
        }
        RankFn::Saturation(None) | RankFn::Linear => {}
    }
    Ok(Q::RankFeature {
        field,
        func,
        boost: boost_of("rank_feature", body)?,
    })
}

/// A feature value as Lucene's `FeatureField` keeps it: the top 16 bits of the float.
pub fn feature_value(x: f32) -> f32 {
    f32::from_bits((x.to_bits() >> 15) << 15)
}

/// `_index` is not a stored field: its queries test the name of the index a shard belongs to.
fn index_name_query(q: Q) -> Q {
    match q {
        Q::Term { field, value, boost } if field == "_index" => Q::IndexName {
            names: IndexNames::new(std::iter::once(value_text(&value))),
            pattern: None,
            boost,
        },
        Q::Match {
            field, query, boost, ..
        } if field == "_index" => Q::IndexName {
            names: IndexNames::new(std::iter::once(query)),
            pattern: None,
            boost,
        },
        Q::Terms { field, values, boost } if field == "_index" => Q::IndexName {
            names: IndexNames::new(values.iter().map(value_text)),
            pattern: None,
            boost,
        },
        Q::Prefix { field, value, boost } if field == "_index" => Q::IndexName {
            names: Arc::default(),
            pattern: Some(Arc::new(crate::multiterm::TermMatcher::prefix(&value, false))),
            boost,
        },
        Q::MultiTerm {
            field, matcher, boost, ..
        } if field == "_index" => Q::IndexName {
            names: Arc::default(),
            pattern: Some(matcher),
            boost,
        },
        q => q,
    }
}

/// The names a query on `_index` gives. Those the server writes itself, for an alias with a filter, are as many as the
/// indices behind it, so what has no wildcard is looked up and costs a request nothing.
#[derive(Debug, Default)]
pub struct IndexNames {
    exact: std::collections::HashSet<String>,
    patterns: Vec<String>,
}

impl IndexNames {
    fn new(names: impl Iterator<Item = String>) -> Arc<IndexNames> {
        let (patterns, exact): (Vec<String>, Vec<String>) = names.partition(|n| n.contains('*'));
        Arc::new(IndexNames {
            exact: exact.into_iter().collect(),
            patterns,
        })
    }

    fn mean(&self, index: &crate::index::Index) -> bool {
        let names = index.names();
        let mut all = std::iter::once(&index.name).chain(names.iter());
        if !self.exact.is_empty() && all.any(|n| self.exact.contains(n)) {
            return true;
        }
        self.patterns.iter().any(|p| {
            crate::util::in_time();
            index.goes_by(p)
        })
    }
}

/// What is found once for a shard, by the address of what in the query asked for it, which is kept with it: the same
/// address is the same thing as long as this lives.
type Once<K, A, T> = rdb_common::sync::Mutex<HashMap<K, (A, T)>>;
type IndexPattern = Option<Arc<crate::multiterm::TermMatcher>>;
type Fields = Arc<Vec<(String, f32)>>;

/// The field of a query that names none: it stands for those of `index.query.default_field`.
pub(crate) const OWN_FIELDS: &str = "\u{0}";

/// What is asked of the fields a query names.
#[derive(PartialEq, Eq, Hash)]
enum Asked {
    /// the text fields among them
    Texts,
    /// those that are searched, whatever the text of the query is; None: that depends on it
    Any,
    /// those that are searched for this text
    For(String),
}

/// See [`ShardCtx::index_named`], [`ShardCtx::multi_match_resolve`] and [`ShardCtx::query_string`]. One for all contexts of
/// a shard that serve a request one after another, a context for each hit: the comparisons of names count for the
/// request, and they are the same for each of those.
#[derive(Default)]
pub struct Named {
    index: Once<(usize, usize), (Arc<IndexNames>, IndexPattern), bool>,
    fields: Once<(usize, Asked), Fields, Option<Fields>>,
    /// The fields of the mapping that a `multi_match` names, a bit for each: there may be thousands of both.
    named: Once<usize, Fields, Arc<Meant>>,
    /// The bit of each field.
    bits: std::sync::OnceLock<HashMap<String, usize>>,
    /// Query strings expanded against this index's mapping, by the address of the parsed syntax tree.
    expanded: Once<usize, Option<Arc<crate::querystring::Node>>, Kept>,
    /// Whether a text has no words for any of the text fields a `multi_match` names.
    wordless: Once<(usize, String), Fields, bool>,
    /// The clauses of the query strings of one query, by the query ([`OneQuery`]) and the address of each of them.
    clauses: rdb_common::sync::Mutex<HashMap<u64, HashMap<usize, usize>>>,
    /// The terms that a pattern matches in a segment, by the segment, the nested path it is a table of, the field and the
    /// pattern: for the highlights of its hits.
    matching: rdb_common::sync::Mutex<HashMap<(u64, String, u32, String), Arc<Vec<u32>>>>,
    /// The fields `index.query.default_field` names.
    own: std::sync::OnceLock<Fields>,
    /// What the queries in `expanded` and the terms in `matching` take, of all indices of the request.
    kept: Arc<std::sync::atomic::AtomicUsize>,
}

impl Named {
    /// Counts the clauses a query string stands for: all of one query together are not to be more than the limit, as
    /// those of a query that is written out.
    fn count_clauses(&self, of: OneQuery, key: usize, clauses: usize) -> EsResult<()> {
        let mut all = self.clauses.lock().unwrap_or_else(|p| p.into_inner());
        let of = all.entry(of.0).or_default();
        of.insert(key, clauses);
        limits::check_clauses(of.values().sum())
    }

    /// The numbers of the terms of a segment that a pattern matches.
    pub(crate) fn matching(
        &self,
        seg: &crate::index::Seg,
        col: u32,
        m: &crate::multiterm::TermMatcher,
        find: impl FnOnce() -> EsResult<Vec<u32>>,
    ) -> EsResult<Arc<Vec<u32>>> {
        let path = seg.child.as_ref().map(|c| c.path.clone()).unwrap_or_default();
        let key = (seg.id, path, col, format!("{m:?}"));
        if let Some(l) = self.matching.lock().unwrap_or_else(|p| p.into_inner()).get(&key) {
            return Ok(l.clone());
        }
        let list = Arc::new(find()?);
        let takes = 200 + key.3.len() + list.len() * 4;
        let relaxed = std::sync::atomic::Ordering::Relaxed;
        if self.kept.fetch_add(takes, relaxed).saturating_add(takes) <= MOST_KEPT {
            let mut all = self.matching.lock().unwrap_or_else(|p| p.into_inner());
            all.insert(key, list.clone());
        } else {
            self.kept.fetch_sub(takes, relaxed);
        }
        Ok(list)
    }
}

/// Which query a query string is a part of: a number for each that was parsed.
#[derive(Clone, Copy)]
pub struct OneQuery(u64);

impl OneQuery {
    thread_local!(static NOW: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) });

    fn next() -> u64 {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    /// The query that is parsed.
    pub(crate) fn now() -> OneQuery {
        OneQuery(Self::NOW.get().unwrap_or_else(Self::next))
    }

    /// Runs `f`, in which a query is parsed.
    fn of<R>(f: impl FnOnce() -> R) -> R {
        struct Back(Option<u64>);
        impl Drop for Back {
            fn drop(&mut self) {
                OneQuery::NOW.set(self.0);
            }
        }
        let before = Self::NOW.get();
        let _back = Back(before);
        Self::NOW.set(Some(before.unwrap_or_else(Self::next)));
        f()
    }
}

/// (Equal queries look the same.)
impl std::fmt::Debug for OneQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OneQuery")
    }
}

/// An expanded query string: one that takes little is kept for the request, of others only while a shard uses it.
enum Kept {
    For(Arc<Q>),
    While(std::sync::Weak<Q>),
}

/// The most bytes of expanded query strings that a request keeps.
const MOST_KEPT: usize = 16 << 20;

/// What a `multi_match` names.
struct Meant {
    /// the fields of the mapping, a bit for each
    set: Vec<u64>,
    /// the fields that the names without a wildcard are of: an alias is another name of its target
    reals: std::collections::HashSet<String>,
    /// as they stand there, and those with a wildcard: for a field that came to the mapping since
    exact: std::collections::HashSet<String>,
    patterns: Vec<String>,
}

/// The [`Named`] of each index a request searches, for all its shards and the searches it makes itself (the groups of
/// `collapse`): what a pattern means there is the same for each of them.
#[derive(Default)]
pub struct Names(
    rdb_common::sync::Mutex<HashMap<usize, (Arc<Mapping>, String, Arc<Named>)>>,
    Arc<std::sync::atomic::AtomicUsize>,
);

impl Names {
    pub(crate) fn of(&self, index: &Index, mapping: &Arc<Mapping>) -> Arc<Named> {
        let key = Arc::as_ptr(mapping) as usize;
        let mut m = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let new = || (mapping.clone(), index.uuid.clone(), self.apart());
        let (_, uuid, named) = m.entry(key).or_insert_with(new);
        match *uuid == index.uuid {
            true => named.clone(),
            // (two indices of one mapping have two names)
            false => self.apart(),
        }
    }

    fn apart(&self) -> Arc<Named> {
        Arc::new(Named {
            kept: self.1.clone(),
            ..Named::default()
        })
    }
}

impl std::fmt::Debug for Names {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Names")
    }
}

/// Queries that stand for others on a shard (`ShardCtx::expand_once`), by the address of their definitions.
pub(crate) type Expanded = Arc<rdb_common::sync::Mutex<HashMap<usize, Arc<Q>>>>;

impl crate::querystring::Words for ShardCtx<'_> {
    fn graph(&self, f: &FieldDef, text: &str, analyzer: Option<&str>) -> EsResult<Vec<Vec<Vec<String>>>> {
        Ok(self.query_graph(f.shingle, &*self.search_analyzer(f, analyzer)?, text))
    }

    fn analyzer<'x>(&self, f: &'x FieldDef) -> std::borrow::Cow<'x, str> {
        analyzer_name(f).into()
    }

    fn knows(&self, analyzer: &str) -> bool {
        self.index.analyzers.get(analyzer).is_ok()
    }

    fn own_fields(&self) -> Vec<(String, f32)> {
        self.own_fields().to_vec()
    }
}

/// The rows that are in `min` of the sets or more.
fn at_least(sets: &[RoaringBitmap], min: i64, rows: u32) -> EsResult<RoaringBitmap> {
    if min > sets.len() as i64 {
        return Ok(RoaringBitmap::new());
    }
    if min <= 1 {
        return Ok(sets.iter().fold(RoaringBitmap::new(), |mut all, s| {
            all |= s;
            all
        }));
    }
    if min == sets.len() as i64 {
        let mut all = sets[0].clone();
        sets[1..].iter().for_each(|s| all &= s);
        return Ok(all);
    }
    crate::memgov::try_made(rows as usize * 4, "bool")?;
    let mut counts = vec![0u32; rows as usize];
    for s in sets {
        crate::util::paced(1 + s.len() as usize / 16);
        for d in s {
            counts[d as usize] += 1;
        }
    }
    let enough = counts.iter().enumerate().filter(|(_, c)| i64::from(**c) >= min);
    Ok(RoaringBitmap::from_sorted_iter(enough.map(|(d, _)| d as u32)).unwrap_or_default())
}

impl ShardCtx<'_> {
    /// Whether a query of several is known to find nothing in this index before any of them is made: nothing else of it
    /// matters here then, nor whether the fields of this index can do it.
    pub(crate) fn elsewhere(&self, q: &Q) -> bool {
        matches!(q, Q::Bool { .. } | Q::Boosting { .. }) && self.finds_nothing(q)
    }

    /// Whether Elasticsearch makes a `match_none` of a query when it looks at the names in it: those of indices, and of
    /// fields that this index does not have. (A `match` or a `regexp` is not looked at, whatever its field.)
    fn finds_nothing(&self, q: &Q) -> bool {
        let none = |q: &Q| self.finds_nothing(q);
        let unknown = |f: &str| !f.starts_with('_') && self.field(f).is_none();
        match q {
            Q::MatchNone => true,
            Q::IndexName { names, pattern, .. } => !self.index_named(names, pattern),
            Q::Ids(ids, _) => ids.is_empty(),
            Q::Terms { field, values, .. } => values.is_empty() || unknown(field),
            Q::Term { field, .. } | Q::Range { field, .. } | Q::Prefix { field, .. } | Q::Fuzzy { field, .. } => {
                unknown(field)
            }
            Q::MultiTerm { field, name, .. } => *name != "regexp" && unknown(field),
            Q::Exists { field, .. } => unknown(field) && self.exists_fields(field).is_empty(),
            Q::ConstantScore { filter: q, .. } | Q::Named { query: q, .. } | Q::Boosting { positive: q, .. } => none(q),
            Q::FunctionScore(fs) => none(&fs.query),
            Q::Bool {
                must,
                filter,
                should,
                must_not,
                ..
            } => {
                must.iter().chain(filter).any(none)
                    || must_not.iter().any(|q| matches!(q, Q::MatchAll(_)))
                    || (must.is_empty() && filter.is_empty() && !should.is_empty() && should.iter().all(none))
            }
            _ => false,
        }
    }

    /// Whether a query on `_index` takes the documents of the index of this shard: the same for each segment, so found
    /// once. (Compared for each, the names would be counted for each.)
    pub(crate) fn index_named(&self, names: &Arc<IndexNames>, pattern: &IndexPattern) -> bool {
        let key = (
            Arc::as_ptr(names) as usize,
            pattern.as_ref().map_or(0, |p| Arc::as_ptr(p) as usize),
        );
        let known = |m: &HashMap<_, (_, bool)>| m.get(&key).map(|x| x.1);
        if let Some(is) = known(&self.named.index.lock().unwrap_or_else(|p| p.into_inner())) {
            return is;
        }
        let index = self.index;
        let is = crate::util::names_of_all(|| names.mean(index))
            || pattern
                .as_ref()
                .is_some_and(|p| p.is_match(&index.name) || index.names().iter().any(|n| p.is_match(n)));
        let mut m = self.named.index.lock().unwrap_or_else(|p| p.into_inner());
        m.insert(key, ((names.clone(), pattern.clone()), is));
        is
    }

    /// `build` of the fields a query names, once for the shard, its comparisons of names counted for the request.
    fn fields_once(
        &self,
        fields: &Fields,
        asked: Asked,
        build: impl FnOnce() -> Option<Vec<(String, f32)>>,
    ) -> Option<Fields> {
        let key = (Arc::as_ptr(fields) as usize, asked);
        if let Some((_, f)) = self.named.fields.lock().unwrap_or_else(|p| p.into_inner()).get(&key) {
            return f.clone();
        }
        let found = crate::util::names_of_all(build).map(Arc::new);
        let mut m = self.named.fields.lock().unwrap_or_else(|p| p.into_inner());
        m.insert(key, (fields.clone(), found.clone()));
        found
    }

    /// The text fields a `multi_match` names, in their order.
    pub(crate) fn multi_match_texts(&self, fields: &Fields) -> Fields {
        let texts = || {
            let mut seen = std::collections::HashSet::new();
            let mut out = Vec::new();
            for (p, _) in self.named_fields(fields).iter() {
                crate::util::in_time();
                for f in self.mapping.matching(p) {
                    if f.ty.is_text() && seen.insert(f.path.as_str()) {
                        out.push((f.path.clone(), 1.0));
                    }
                }
            }
            Some(out)
        };
        self.fields_once(fields, Asked::Texts, texts).unwrap_or_default()
    }

    /// The fields a query without any searches in this index.
    pub(crate) fn own_fields(&self) -> &Fields {
        self.named.own.get_or_init(|| Arc::new(self.index.default_fields()))
    }

    fn named_fields<'f>(&'f self, fields: &'f Fields) -> &'f Fields {
        match fields.first() {
            Some((f, _)) if f == OWN_FIELDS => self.own_fields(),
            _ => fields,
        }
    }

    /// Whether two names are of one field: one of them may be an alias of it.
    pub(crate) fn same_field(&self, a: &str, b: &str) -> bool {
        let real = |f| self.mapping.get(f).and_then(|f| f.alias_of.as_deref());
        a == b || real(a).unwrap_or(a) == real(b).unwrap_or(b)
    }

    /// [`ShardCtx::multi_match_names`], also by another name of the field.
    pub(crate) fn multi_match_means(&self, fields: &Fields, field: &str) -> bool {
        self.multi_match_names(fields, field) || {
            let real = self.mapping.get(field).and_then(|f| f.alias_of.as_deref());
            let meant = self.meant(self.named_fields(fields));
            meant.reals.contains(real.unwrap_or(field))
        }
    }

    pub(crate) fn multi_match_names(&self, fields: &Fields, field: &str) -> bool {
        crate::util::in_time();
        let m = self.meant(self.named_fields(fields));
        match self.bits().get(field) {
            Some(bit) => m.set[bit / 64] >> (bit % 64) & 1 == 1,
            // (the mapping may grow while the request runs: a field that has no bit is compared)
            None => {
                m.exact.contains(field)
                    || crate::util::names_of_all(|| m.patterns.iter().any(|p| crate::util::named(p, field)))
            }
        }
    }

    fn bits(&self) -> &HashMap<String, usize> {
        let names = || self.mapping.fields.keys().cloned().zip(0..).collect();
        self.named.bits.get_or_init(names)
    }

    /// What the names of a clause mean. (This is asked for each hit and each of its fields: they are gone through once.)
    fn meant(&self, fields: &Fields) -> Arc<Meant> {
        let bits = self.bits();
        let key = Arc::as_ptr(fields) as usize;
        let known = {
            let m = self.named.named.lock().unwrap_or_else(|p| p.into_inner());
            m.get(&key).map(|x| x.1.clone())
        };
        if let Some(m) = known {
            return m;
        }
        let all = fields.iter().map(|(p, _)| p.clone());
        let (patterns, exact): (Vec<_>, Vec<_>) = all.partition(|p| p.contains('*'));
        let mut set = vec![0u64; bits.len().div_ceil(64)];
        for i in exact.iter().filter_map(|f| bits.get(f)) {
            set[i / 64] |= 1 << (i % 64);
        }
        if !patterns.is_empty() {
            crate::util::names_of_all(|| {
                for (f, i) in bits {
                    if patterns.iter().any(|p| crate::util::named(p, f)) {
                        set[i / 64] |= 1 << (i % 64);
                    }
                }
            });
        }
        let real = |f: &String| Some(self.mapping.get(f)?.alias_of.as_ref().unwrap_or(f).clone());
        let meant = Arc::new(Meant {
            set,
            reals: exact.iter().filter_map(real).collect(),
            exact: exact.into_iter().collect(),
            patterns,
        });
        let mut m = self.named.named.lock().unwrap_or_else(|p| p.into_inner());
        m.insert(key, (fields.clone(), meant.clone()));
        meant
    }
}

/// `validation_method` of a geo query.
fn validation_of(body: &J) -> EsResult<Validation> {
    Validation::parse(body.get("validation_method")).map_err(|e| EsError::illegal(e).at_value("validation_method"))
}

/// The error of a query whose coordinates (what, value, the end of their range) there are not on the globe.
fn coordinates(name: &str, lats: &[(&str, f64, f64)], lons: &[(&str, f64, f64)]) -> EsResult<()> {
    let bad = lats.iter().chain(lons).filter(|(_, x, end)| !(-end..=*end).contains(x));
    let why: String = bad
        .enumerate()
        .map(|(i, (what, x, _))| {
            let x = crate::util_fmt::java_double_string(*x);
            format!("{}: [{name}] {what} is invalid: {x};", i + 1)
        })
        .collect();
    if why.is_empty() {
        return Ok(());
    }
    let mut e = EsError::new(
        400,
        "query_shard_exception",
        "couldn't validate latitude/ longitude values",
    );
    e.extra = vec![(
        "caused_by".into(),
        serde_json::json!({"type": "query_validation_exception", "reason": format!("Validation Failed: {why}")}),
    )];
    Err(e)
}

/// The error of a query Lucene does not make on `field`.
fn on_field(field: &str, why: String) -> EsError {
    let mut e = EsError::new(
        400,
        "query_shard_exception",
        format!("Exception creating query on Field [{field}] {why}"),
    );
    e.extra = vec![(
        "caused_by".into(),
        serde_json::json!({"type": "illegal_argument_exception", "reason": why}),
    )];
    e
}

/// Lucene takes no point beyond the range, whatever `validation_method` says.
fn taken_by_lucene(field: &str, lat: f64, lon: f64) -> EsResult<()> {
    match crate::geo::invalid_point(lat, lon) {
        Some(why) => Err(on_field(field, why)),
        None => Ok(()),
    }
}

/// What a `geo_shape` query scores in Elasticsearch: the boost, and nothing when there is none.
fn shape_score(boost: f32) -> f32 {
    if boost == 1.0 {
        0.0
    } else {
        boost
    }
}

fn parse_plain(v: &J) -> EsResult<Q> {
    let o = v
        .as_object()
        .ok_or_else(|| EsError::parsing("query malformed, must start with start_object"))?;
    let mut all = o.iter();
    let (name, body) = all.next().ok_or_else(|| EsError::empty_clause("query"))?;
    if !body.is_object() {
        return Err(
            EsError::parsing(format!("[{name}] query malformed, no start_object after query name")).at_value(name),
        );
    }
    if let Some((more, _)) = all.next() {
        let why = format!("[{name}] malformed query, expected [END_OBJECT] but found [FIELD_NAME]");
        return Err(EsError::parsing(why).at_beside(&[name, more]));
    }
    let list = |x: Option<&J>| -> EsResult<Vec<Q>> {
        match x {
            None => Ok(vec![]),
            Some(J::Array(a)) => a.iter().map(parse_q).collect(),
            Some(q) => Ok(vec![parse_q(q)?]),
        }
    };
    // the options the body of the query has, and no others
    let options = |allowed: &[&str]| body.as_object().map_or(Ok(()), |o| only(name, o, allowed));
    // those beside the text of a field
    let field_options = |p: &J, allowed: &[&str]| p.as_object().map_or(Ok(()), |o| only(name, o, allowed));
    Ok(match name.as_str() {
        "match_all" => {
            options(&["boost", "_name"])?;
            Q::MatchAll(boost_of(name, body)?)
        }
        "match_none" => {
            options(&["boost", "_name"])?;
            boost_of(name, body)?;
            Q::MatchNone
        }
        "rank_feature" => parse_rank_feature(body)?,
        "sparse_vector" => crate::sparse::parse(body)?,
        "weighted_tokens" => crate::sparse::parse_weighted(body)?,
        "__runtime" if body.get("def").is_some() => {
            let field = body["field"].as_str().unwrap_or("");
            let kind = body["kind"].as_str().unwrap_or("");
            let rf = crate::runtime::RuntimeField::parse(field, &body["def"])?;
            let (pred, boost) = crate::runtime::Pred::parse(kind, &body["query"], &rf)?;
            Q::Runtime {
                field: Arc::new(rf),
                pred: Arc::new(pred),
                boost,
            }
        }
        "term" => {
            let (field, p) = single_field(name, body)?;
            match p {
                J::Object(m) => {
                    only(name, m, &["value", "boost", "case_insensitive", "_name"])?;
                    let value = m
                        .get("value")
                        .cloned()
                        .ok_or_else(|| EsError::parsing("[term] query does not support value missing"))?;
                    wanted(name, &value)?;
                    if bool_option(name, p, "case_insensitive")? == Some(true) {
                        // the value as a pattern that matches only itself, in any letter case
                        let mut pattern = String::new();
                        for c in value_text(&value).chars() {
                            if matches!(c, '*' | '?' | '\\') {
                                pattern.push('\\');
                            }
                            pattern.push(c);
                        }
                        Q::MultiTerm {
                            field,
                            matcher: Arc::new(crate::multiterm::TermMatcher::wildcard(&pattern, true)),
                            name: "term",
                            boost: boost_of(name, p)?,
                        }
                    } else {
                        Q::Term {
                            field,
                            value,
                            boost: boost_of(name, p)?,
                        }
                    }
                }
                v => Q::Term {
                    field,
                    value: wanted(name, v).map(|_| v.clone())?,
                    boost: 1.0,
                },
            }
        }
        "terms" => {
            let bo = boost_of(name, body)?;
            let (field, p) = terms_field(body)?;
            // a lookup (`{index, id, path}`) has been replaced by its values on the coordinator (see `rewrite`)
            let values = p.as_array().cloned().ok_or_else(|| {
                EsError::parsing(
                    "[terms] query requires an array of values or a terms lookup with [index], [id] and [path]",
                )
            })?;
            Q::Terms {
                field,
                values: Arc::new(values),
                boost: bo,
            }
        }
        "range" => {
            // (beside the field nothing but another field is read)
            if let Some(e) = not_a_field(name, body, &[]) {
                return Err(e);
            }
            let (field, p) = single_field(name, body)?;
            if !p.is_object() {
                return Err(EsError::parsing(format!(
                    "[{name}] query malformed: [{field}] has no bounds"
                )));
            }
            if let J::Object(m) = p {
                only(
                    name,
                    m,
                    &[
                        "gt",
                        "gte",
                        "lt",
                        "lte",
                        "from",
                        "to",
                        "include_lower",
                        "include_upper",
                        "format",
                        "time_zone",
                        "relation",
                        "boost",
                        "_name",
                    ],
                )?;
            }
            let mut date = crate::datemath::DateOpts::new(
                text_option(name, p, "format")?.as_deref(),
                text_option(name, p, "time_zone")?.as_deref(),
            )
            .map_err(EsError::illegal)?;
            // (the format of the field is for texts only)
            date.texts = date.format.is_some();
            let date = Arc::new(date);
            // (of two bounds of one side the last one holds, as they are written)
            let (mut lo, mut hi) = ((None, true), (None, true));
            for (k, v) in p.as_object().into_iter().flatten() {
                let v = Some(v).filter(|v| !v.is_null()).cloned();
                match k.as_str() {
                    "gte" | "gt" => lo = (v, k == "gte"),
                    "lte" | "lt" => hi = (v, k == "lte"),
                    "from" => lo.0 = v,
                    "to" => hi.0 = v,
                    "include_lower" => lo.1 = bool_option(name, p, k)?.unwrap_or(true),
                    "include_upper" => hi.1 = bool_option(name, p, k)?.unwrap_or(true),
                    _ => {}
                }
            }
            let of = |(v, inclusive): (Option<J>, bool)| if inclusive { (v, None) } else { (None, v) };
            let ((gte, gt), (lte, lt)) = (of(lo), of(hi));
            let relation = match text_option(name, p, "relation")? {
                Some(relation) => crate::ranges::Relation::parse(&relation)?,
                None => Default::default(),
            };
            Q::Range {
                field,
                gt,
                gte,
                lt,
                lte,
                boost: boost_of(name, p)?,
                date,
                relation,
            }
        }
        "exists" => Q::Exists {
            field: match body
                .as_object()
                .and_then(|o| o.keys().find(|k| !matches!(k.as_str(), "field" | "boost" | "_name")))
            {
                Some(k) => return Err(EsError::parsing(format!("[exists] query does not support [{k}]")).at_value(k)),
                None => body,
            }
            .get("field")
            .map_or(Ok(None), |_| text_option(name, body, "field"))?
            .ok_or_else(|| EsError::parsing("[exists] must be provided with a [field]"))?,
            boost: boost_of(name, body)?,
        },
        "ids" => {
            let o = body
                .as_object()
                .ok_or_else(|| EsError::parsing("[ids] query malformed"))?;
            only(name, o, &["values", "boost", "_name"])?;
            let id = |v: &J| match v {
                J::String(_) | J::Number(_) | J::Bool(_) => Ok(json_text(v)),
                _ => {
                    Err(EsError::illegal(format!("[ids] expected text in [values] but found [{v}]")).at_value("values"))
                }
            };
            let ids = match body.get("values") {
                Some(J::Array(a)) => a.iter().map(id).collect::<EsResult<_>>()?,
                Some(v @ J::String(_)) => vec![id(v)?],
                Some(v) => {
                    let why = format!("[ids] values doesn't support values of type: {}", token_name(v));
                    return Err(EsError::x_content(why).at_value("values"));
                }
                None => vec![],
            };
            Q::Ids(ids, boost_of(name, body)?)
        }
        "prefix" => {
            let (field, p) = single_field(name, body)?;
            if let J::Object(m) = p {
                only(name, m, &["value", "boost", "case_insensitive", "rewrite", "_name"])?;
                if let Some(v @ (J::Array(_) | J::Object(_))) = m.get("rewrite") {
                    let why = format!("Expected text but found {}", token_name(v));
                    return Err(EsError::illegal(why).at_value("rewrite"));
                }
                rewrite_method(m.get("rewrite"))?;
            }
            let value = match p {
                J::Object(m) => match m.get("value") {
                    Some(J::String(s)) => s.clone(),
                    Some(x @ (J::Number(_) | J::Bool(_))) => x.to_string(),
                    _ => return Err(EsError::illegal("value cannot be null")),
                },
                J::String(s) => s.clone(),
                x @ (J::Number(_) | J::Bool(_)) => x.to_string(),
                _ => return Err(EsError::parsing("[prefix] malformed")),
            };
            if bool_option(name, p, "case_insensitive")? == Some(true) {
                Q::MultiTerm {
                    field,
                    matcher: Arc::new(crate::multiterm::TermMatcher::prefix(&value, true)),
                    name: "prefix",
                    boost: boost_of(name, p)?,
                }
            } else {
                Q::Prefix {
                    field,
                    value,
                    boost: boost_of(name, p)?,
                }
            }
        }
        "wildcard" | "regexp" => {
            let (field, p) = single_field(name, body)?;
            rewrite_method(p.get("rewrite"))?;
            if let J::Object(m) = p {
                if name == "wildcard" {
                    only(
                        name,
                        m,
                        &["value", "wildcard", "boost", "case_insensitive", "rewrite", "_name"],
                    )?;
                } else {
                    only(
                        name,
                        m,
                        &[
                            "value",
                            "flags",
                            "flags_value",
                            "max_determinized_states",
                            "case_insensitive",
                            "rewrite",
                            "boost",
                            "_name",
                        ],
                    )?;
                    // other operator sets of Lucene's regular expressions are not implemented
                    let flags = text_option(name, p, "flags")?.unwrap_or_else(|| "ALL".into());
                    const FLAGS: [&str; 8] = [
                        "ALL",
                        "ANYSTRING",
                        "COMPLEMENT",
                        "EMPTY",
                        "INTERSECTION",
                        "INTERVAL",
                        "AUTOMATON",
                        "NONE",
                    ];
                    let unknown = |f: &&str| !f.is_empty() && !FLAGS.contains(&f.to_ascii_uppercase().as_str());
                    if let Some(f) = flags.split('|').find(unknown) {
                        return Err(EsError::illegal(format!("Unknown regexp flag [{f}]")).at_value("flags"));
                    }
                    if let Some(v) = m.get("flags_value").filter(|v| !v.is_number() && !v.is_string()) {
                        return Err(no_such_kind(
                            name,
                            "flags_value",
                            v,
                            "numeric, can not use numeric value accessors",
                        ));
                    }
                    if flags != "ALL"
                        || m.get("flags_value")
                            .is_some_and(|v| v.as_i64() != Some(65535) && v.as_i64() != Some(-1))
                    {
                        return Err(EsError::unsupported("[regexp] flags other than ALL"));
                    }
                }
            }
            let value = match p {
                J::Object(m) => m
                    .get("value")
                    .or_else(|| m.get(name.as_str()))
                    .map(|v| wanted(name, v))
                    .ok_or_else(|| EsError::parsing(format!("[{name}] query requires a string [value]")))??,
                v => wanted(name, v)?,
            };
            let ci = bool_option(name, p, "case_insensitive")? == Some(true);
            let (matcher, name) = if name == "wildcard" {
                (crate::multiterm::TermMatcher::wildcard(&value, ci), "wildcard")
            } else {
                let effort = match p.get("max_determinized_states") {
                    None => crate::multiterm::EFFORT,
                    Some(v) => crate::multiterm::effort_of(v)?,
                };
                (
                    crate::multiterm::TermMatcher::regexp_within(&value, ci, effort).map_err(|e| {
                        // (in the words of Lucene, which reads it on the shard)
                        let why = e.reason.strip_prefix(&format!("failed to parse regexp [{value}]: "));
                        match why.and_then(|w| w.rsplit_once(" at position ")) {
                            Some((why, _)) => unmade(why.to_string()),
                            None => e,
                        }
                    })?,
                    "regexp",
                )
            };
            Q::MultiTerm {
                field,
                matcher: Arc::new(matcher),
                name,
                boost: boost_of(name, p)?,
            }
        }
        "fuzzy" => {
            let (field, p) = single_field(name, body)?;
            field_options(
                p,
                &[
                    "value",
                    "fuzziness",
                    "prefix_length",
                    "max_expansions",
                    "transpositions",
                    "rewrite",
                    "boost",
                    "_name",
                ],
            )?;
            let value = match p {
                J::Object(m) => m
                    .get("value")
                    .map(|v| wanted(name, v))
                    .ok_or_else(|| EsError::illegal("query value cannot be null"))??,
                v => wanted(name, v)?,
            };
            let alike = rewrite_method(p.get("rewrite"))?;
            // a fuzzy query without `fuzziness` means AUTO (unlike `match`, where it means exact)
            let fuzz = match p.get("fuzziness") {
                None => Fuzz::AUTO,
                Some(J::Null) => {
                    let why = "[fuzzy] unexpected token [VALUE_NULL] after [fuzziness]";
                    return Err(EsError::parsing(why).at_value("fuzziness"));
                }
                f => parse_fuzz(f)?,
            };
            let (max_expansions, prefix_length) = fuzzy_options(name, p)?;
            let boost = boost_of(name, p)?;
            let q = Q::Fuzzy {
                field,
                value,
                fuzz,
                prefix_length,
                max_expansions,
                transpositions: bool_option(name, p, "transpositions")?.unwrap_or(true),
                boost: if alike { 1.0 } else { boost },
            };
            match alike {
                true => Q::ConstantScore {
                    filter: Box::new(q),
                    boost,
                },
                false => q,
            }
        }
        "bool" => {
            for k in body.as_object().into_iter().flatten().map(|(k, _)| k) {
                if !matches!(
                    k.as_str(),
                    "must"
                        | "filter"
                        | "should"
                        | "must_not"
                        | "minimum_should_match"
                        | "boost"
                        | "_name"
                        | "adjust_pure_negative"
                ) {
                    return Err(EsError::parsing(format!("[bool] query does not support [{k}]")));
                }
            }
            let pure_negative = bool_option(name, body, "adjust_pure_negative")?.unwrap_or(true);
            // a clause that fails to parse is reported as the field of `bool` it is in
            let clause = |k: &str| {
                list(body.get(k).filter(|x| !x.is_null()))
                    .map_err(|e| EsError::wrapped(e, &format!("[bool] failed to parse field [{k}]")))
            };
            let (must, filter, should, must_not) = (
                clause("must")?,
                clause("filter")?,
                clause("should")?,
                clause("must_not")?,
            );
            if must.is_empty() && filter.is_empty() && should.is_empty() && must_not.is_empty() {
                // (Elasticsearch's `BoolQueryBuilder`: no clauses is every document, scored 1)
                return Ok(Q::MatchAll(boost_of(name, body)?));
            }
            if !pure_negative && must.is_empty() && filter.is_empty() && should.is_empty() {
                // (exclusions have nothing to take from)
                return Ok(Q::MatchNone);
            }
            Q::Bool {
                // (a null is not read, as in Elasticsearch)
                // (nor is it by a query of exclusions alone)
                msm: body
                    .get("minimum_should_match")
                    .filter(|x| !x.is_null() && !(must.is_empty() && filter.is_empty() && should.is_empty()))
                    .cloned(),
                boost: boost_of(name, body)?,
                must,
                filter,
                should,
                must_not,
            }
        }
        "nested" => crate::nested::parse_query(body)?,
        "constant_score" => {
            options(&["filter", "boost", "_name"])?;
            Q::ConstantScore {
                filter: Box::new(parse_q(
                    body.get("filter")
                        .ok_or_else(|| EsError::parsing("[constant_score] requires a 'filter' element"))?,
                )?),
                boost: boost_of(name, body)?,
            }
        }
        "dis_max" => {
            options(&["queries", "tie_breaker", "boost", "_name"])?;
            let queries = body.get("queries").ok_or_else(|| {
                EsError::parsing("[dis_max] requires 'queries' field with at least one clause").at_end(&["dis_max"])
            })?;
            if queries.as_array().is_some_and(|q| q.is_empty()) {
                let why = "[_na] query malformed, must start with start_object";
                return Err(EsError::parsing(why).at_value("queries"));
            }
            Q::DisMax {
                queries: list(Some(queries))?,
                tie: float_option(name, body, "tie_breaker")?.unwrap_or(0.0),
                boost: boost_of(name, body)?,
            }
        }
        "match" => {
            let (field, p) = single_field(name, body)?;
            if let J::Object(m) = p {
                if let Some(k) = m.keys().find(|k| !MATCH_KEYS.contains(&k.as_str())) {
                    return Err(EsError::parsing(format!("[match] query does not support [{k}]")).at_value(k));
                }
            }
            let (max_expansions, prefix_length) = fuzzy_options(name, p)?;
            plain_options(name, p, &["fuzzy_rewrite", "fuzziness", "minimum_should_match"])?;
            rewrite_method(p.get("fuzzy_rewrite"))?;
            match p {
                J::Object(m) => tolerant(
                    name,
                    Q::Match {
                        field,
                        query: searched_text(name, p)?,
                        and: and_option(name, p, "operator")?,
                        fuzz: parse_fuzz(m.get("fuzziness"))?,
                        prefix_length,
                        max_expansions,
                        transpositions: transpositions(name, p)?,
                        msm: m.get("minimum_should_match").cloned(),
                        boost: boost_of(name, p)?,
                        analyzer: analyzer_option(name, p)?,
                        split_synonyms: split_synonyms(name, p)?,
                    },
                    bool_option(name, p, "lenient")?.unwrap_or(false),
                    p,
                )?,
                v => Q::Match {
                    field,
                    query: wanted(name, v)?,
                    and: false,
                    fuzz: Fuzz::None,
                    prefix_length: 0,
                    max_expansions: 50,
                    transpositions: true,
                    msm: None,
                    boost: 1.0,
                    analyzer: None,
                    split_synonyms: false,
                },
            }
        }
        "match_phrase" => {
            let (field, p) = single_field(name, body)?;
            field_options(p, &["query", "analyzer", "slop", "zero_terms_query", "boost", "_name"])?;
            match p {
                J::Object(_) => tolerant(
                    name,
                    Q::MatchPhrase {
                        field,
                        query: searched_text(name, p)?,
                        slop: slop_of(name, p)?,
                        boost: boost_of(name, p)?,
                        analyzer: analyzer_option(name, p)?,
                    },
                    false,
                    p,
                )?,
                v => Q::MatchPhrase {
                    field,
                    query: wanted(name, v)?,
                    slop: 0,
                    boost: 1.0,
                    analyzer: None,
                },
            }
        }
        "match_phrase_prefix" => {
            let (field, p) = single_field(name, body)?;
            field_options(
                p,
                &[
                    "query",
                    "analyzer",
                    "slop",
                    "max_expansions",
                    "zero_terms_query",
                    "boost",
                    "_name",
                ],
            )?;
            let query = match p {
                J::Object(_) => searched_text(name, p)?,
                v => wanted(name, v)?,
            };
            let most = int_option(name, p, "max_expansions", 50)?;
            if most < 0 {
                return Err(EsError::illegal("No negative maxExpansions allowed."));
            }
            let q = Q::MatchPhrasePrefix {
                field,
                query,
                slop: slop_of(name, p)?,
                max_expansions: most.max(1) as usize,
                boost: boost_of(name, p)?,
                analyzer: analyzer_option(name, p)?,
            };
            tolerant(name, q, false, p)?
        }
        "match_bool_prefix" => {
            let (field, p) = single_field(name, body)?;
            field_options(
                p,
                &[
                    "query",
                    "analyzer",
                    "operator",
                    "minimum_should_match",
                    "fuzziness",
                    "prefix_length",
                    "max_expansions",
                    "fuzzy_transpositions",
                    "fuzzy_rewrite",
                    "boost",
                    "_name",
                ],
            )?;
            let (max_expansions, prefix_length) = fuzzy_options(name, p)?;
            Q::BoolPrefix {
                field,
                query: match p {
                    J::Object(_) => searched_text(name, p)?,
                    v => wanted(name, v)?,
                },
                boost: boost_of(name, p)?,
                more: Arc::new(crate::scoreform::PrefixMore {
                    analyzer: analyzer_option(name, p)?,
                    and: and_option(name, p, "operator")?,
                    msm: p.get("minimum_should_match").cloned(),
                    fuzz: parse_fuzz(p.get("fuzziness"))?,
                    prefix_length,
                    max_expansions,
                    transpositions: transpositions(name, p)?,
                }),
            }
        }
        "multi_match" | "combined_fields" => {
            let o = body
                .as_object()
                .ok_or_else(|| EsError::parsing(format!("[{name}] query malformed")))?;
            const COMBINED: [&str; 8] = [
                "query",
                "fields",
                "operator",
                "minimum_should_match",
                "zero_terms_query",
                "auto_generate_synonyms_phrase_query",
                "boost",
                "_name",
            ];
            let other = (o.keys()).find(|k| name == "combined_fields" && !COMBINED.contains(&k.as_str()));
            if let Some(k) = other {
                let near = did_you_mean(k, &COMBINED);
                return Err(
                    EsError::x_content(format!("[{{pos}}] [combined_fields] unknown field [{k}]{near}")).at_key(k),
                );
            }
            only(
                name,
                o,
                &[
                    "query",
                    "fields",
                    "type",
                    "operator",
                    "minimum_should_match",
                    "fuzziness",
                    "prefix_length",
                    "max_expansions",
                    "fuzzy_transpositions",
                    "fuzzy_rewrite",
                    "tie_breaker",
                    "slop",
                    "analyzer",
                    "lenient",
                    "zero_terms_query",
                    "auto_generate_synonyms_phrase_query",
                    "boost",
                    "_name",
                ],
            )?;
            let query = body
                .get("query")
                .map(|q| wanted(name, q))
                .ok_or_else(|| EsError::parsing(format!("[{name}] requires query")))??;
            let fields = match body.get("fields") {
                Some(J::Array(a)) => a.iter().map(field_spec).collect::<EsResult<Vec<_>>>()?,
                Some(J::Null | J::Object(_)) => {
                    let why = format!("[{name}] query does not support [fields]");
                    return Err(EsError::parsing(why).at_value("fields"));
                }
                Some(v) => vec![field_spec(v)?],
                None => vec![],
            };
            let fields = match fields.is_empty() {
                true => vec![(OWN_FIELDS.to_string(), 1.0)],
                false => fields,
            };
            let fields = each_once(fields);
            let typ = if name == "combined_fields" {
                "combined_fields".to_string()
            } else {
                text_option(name, body, "type")?.unwrap_or_else(|| "best_fields".into())
            };
            if !matches!(
                typ.as_str(),
                "best_fields" | "most_fields" | "bool_prefix" | "phrase" | "phrase_prefix" | "cross_fields"
            ) && name != "combined_fields"
            {
                return Err(EsError::new(
                    400,
                    "parse_exception",
                    format!("failed to parse [multi_match] query type [{typ}]. unknown type."),
                ));
            }
            plain_options(name, body, &["fuzzy_rewrite", "fuzziness", "minimum_should_match"])?;
            rewrite_method(body.get("fuzzy_rewrite"))?;
            let fuzz = parse_fuzz(body.get("fuzziness"))?;
            if !matches!(fuzz, Fuzz::None) && matches!(typ.as_str(), "cross_fields" | "phrase" | "phrase_prefix") {
                return Err(EsError::illegal(format!("Fuzziness not allowed for type [{typ}]")));
            }
            let sums = matches!(typ.as_str(), "most_fields" | "bool_prefix");
            let max_expansions = int_option(name, body, "max_expansions", 50)?;
            if max_expansions <= 0 {
                return Err(EsError::illegal("Max expansions must be strictly great than zero."));
            }
            let prefix_length = int_option(name, body, "prefix_length", 0)?;
            if prefix_length < 0 {
                return Err(EsError::illegal("No negative prefix length allowed."));
            }
            // (with all fields, a value is searched where it may be one)
            let all = fields.iter().any(|(f, _)| f == "*" || f == OWN_FIELDS);
            let q = Q::MultiMatch {
                fields: Arc::new(fields),
                query,
                typ,
                and: and_option(name, body, "operator")?,
                fuzz,
                prefix_length: prefix_length as usize,
                tie: match float_option(name, body, "tie_breaker")? {
                    Some(t) => t,
                    // (`most_fields` and `bool_prefix` add up the fields)
                    None if sums => 1.0,
                    None => 0.0,
                },
                boost: boost_of(name, body)?,
                more: Arc::new(MultiMatchMore {
                    msm: body.get("minimum_should_match").cloned(),
                    slop: slop_of(name, body)?,
                    max_expansions: max_expansions as usize,
                    transpositions: transpositions(name, body)?,
                    lenient: bool_option(name, body, "lenient")?.unwrap_or(all),
                    split_synonyms: split_synonyms(name, body)?,
                    analyzer: analyzer_option(name, body)?,
                }),
            };
            // (`lenient` is said of each field)
            tolerant(name, q, false, body)?
        }
        "geo_bounding_box" => {
            let (field, p) = geo_field(name, body, &["validation_method", "ignore_unmapped"])?;
            let bad = |what: &str| EsError::parsing(format!("failed to parse [geo_bounding_box] query. {what}"));
            const CORNERS: [&str; 13] = [
                "top_left",
                "topLeft",
                "bottom_right",
                "bottomRight",
                "top_right",
                "topRight",
                "bottom_left",
                "bottomLeft",
                "top",
                "left",
                "bottom",
                "right",
                "wkt",
            ];
            if let Some(k) = p
                .as_object()
                .and_then(|o| o.keys().find(|k| !CORNERS.contains(&k.as_str())))
            {
                let why = format!(
                    "failed to parse [geo_bounding_box] query. [failed to parse bounding box. unexpected field [{k}]]"
                );
                return Err(EsError::new(400, "parse_exception", why));
            }
            let [top, left, bottom, right] = crate::geo::parse_box(p).map_err(|e| bad(&e))?;
            if top < bottom {
                let shown = crate::util_fmt::java_double_string;
                return Err(EsError::illegal(format!(
                    "top is below bottom corner: {} vs. {}",
                    shown(top),
                    shown(bottom)
                )));
            }
            let method = validation_of(body)?;
            if method == Validation::Strict {
                coordinates(
                    name,
                    &[("top latitude", top, 90.0), ("bottom latitude", bottom, 90.0)],
                    &[("left longitude", left, 180.0), ("right longitude", right, 180.0)],
                )?;
            }
            let (mut top, mut left, mut bottom, mut right) = (top, left, bottom, right);
            if method == Validation::Coerce {
                // (once around the globe: every longitude, not none)
                let all = (right - left) % 360.0 == 0.0 && right > left;
                (top, left) = crate::geo::normalize_point(top, left, !all);
                (bottom, right) = crate::geo::normalize_point(bottom, right, !all);
                if all {
                    (left, right) = (-180.0, 180.0);
                }
            }
            for (lat, lon) in [(top, left), (bottom, right)] {
                taken_by_lucene(&field, lat, lon)?;
            }
            Q::GeoBox {
                field,
                top,
                left,
                bottom,
                right,
                ignore_unmapped: bool_option(name, body, "ignore_unmapped")?.unwrap_or(false),
                boost: boost_of(name, body)?,
            }
        }
        "geo_distance" => {
            let (field, p) = geo_field(
                name,
                body,
                &[
                    "distance",
                    "unit",
                    "distance_type",
                    "validation_method",
                    "ignore_unmapped",
                ],
            )?;
            // (the members of the object are read one by one: each has to be a coordinate)
            if p.as_object()
                .is_some_and(|o| o.contains_key("lat") && o.keys().any(|k| k != "lat" && k != "lon"))
            {
                let why = format!("[geo_distance] query does not support [{field}]");
                return Err(EsError::parsing(why).at_value(&field));
            }
            let (lat, lon) = crate::geo::read_point(p)
                .map_err(|why| EsError::parsing(format!("failed to parse [geo_distance] query. {why}")))?;
            let distance = match body.get("distance") {
                None | Some(J::Null) => {
                    return Err(EsError::parsing("geo_distance requires 'distance' to be specified"))
                }
                Some(v @ J::Bool(_)) => {
                    let why = "numeric, can not use numeric value accessors";
                    return Err(no_such_kind(name, "distance", v, why));
                }
                Some(d) => json_text(d),
            };
            let unit = match body.get("unit") {
                None | Some(J::Null) => 1.0,
                Some(u) => {
                    let u = json_text(u);
                    crate::geo::unit_meters(&u)
                        .ok_or_else(|| EsError::illegal(format!("No distance unit match [{u}]")))?
                }
            };
            let (number, own) = crate::geo::split_distance(&distance);
            let meters = crate::util_fmt::parse_java_double(number).ok_or_else(|| {
                let why = match number.trim().is_empty() {
                    true => "empty String".to_string(),
                    false => format!("For input string: \"{number}\""),
                };
                EsError::new(400, "number_format_exception", why)
            })? * own.unwrap_or(unit);
            if meters <= 0.0 {
                return Err(EsError::illegal("distance must be greater than zero"));
            }
            if !meters.is_finite() {
                let why = format!(
                    "radiusMeters: '{}' is invalid",
                    crate::util_fmt::java_double_string(meters)
                );
                return Err(on_field(&field, why));
            }
            let (lat, lon) = match validation_of(body)? {
                Validation::Strict => {
                    coordinates(
                        name,
                        &[("center point latitude", lat, 90.0)],
                        &[("center point longitude", lon, 180.0)],
                    )?;
                    (lat, lon)
                }
                _ => crate::geo::normalize_point(lat, lon, true),
            };
            taken_by_lucene(&field, lat, lon)?;
            let plane = match text_option(name, body, "distance_type")?.as_deref() {
                None | Some("arc") => false,
                Some("plane") => true,
                Some(other) => return Err(EsError::illegal(format!("No geo distance for [{other}]"))),
            };
            Q::GeoDistance {
                field,
                lat,
                lon,
                meters,
                plane,
                ignore_unmapped: bool_option(name, body, "ignore_unmapped")?.unwrap_or(false),
                boost: boost_of(name, body)?,
            }
        }
        "geo_shape" => {
            let (field, p) = geo_field(name, body, &["ignore_unmapped"])?;
            if let Some(o) = p.as_object() {
                if let Some(k) = o
                    .keys()
                    .find(|k| !matches!(k.as_str(), "shape" | "relation" | "indexed_shape"))
                {
                    return Err(EsError::parsing(format!("query does not support [{k}]")).at_value(k));
                }
            }
            // a reference to a stored shape has been replaced by the shape on the coordinator (see `rewrite`)
            let shape = p
                .get("shape")
                .ok_or_else(|| EsError::parsing("[geo_shape] requires [shape] or [indexed_shape]"))?;
            // a shape in WKT: as GeoJSON (several points or shapes are read below, from the text)
            let wkt = shape.as_str().and_then(|s| crate::esql::wkt_geojson(s, true));
            let shape = wkt.as_ref().unwrap_or(shape);
            let given = text_option(name, p, "relation")?.unwrap_or_else(|| "intersects".into());
            let relation = given.to_ascii_lowercase();
            if !matches!(relation.as_str(), "intersects" | "disjoint" | "within" | "contains") {
                return Err(EsError::parsing(format!("Unknown shape operation [{given} ]")).at_value("relation"));
            }
            let kind = shape.get("type").and_then(|t| t.as_str()).unwrap_or("");
            // (the centre of a circle and a point are brought into the range, as in what is indexed)
            let around = |(lat, lon): (f64, f64)| crate::geo::normalize_point(lat, lon, true);
            if kind.eq_ignore_ascii_case("circle") {
                let (lat, lon) = shape
                    .get("coordinates")
                    .and_then(crate::geo::parse_point)
                    .map(around)
                    .ok_or_else(|| EsError::parsing("failed to parse geo_shape shape"))?;
                taken_by_lucene(&field, lat, lon)?;
                let meters = match shape.get("radius") {
                    None => {
                        let mut e = geojson_error("parse_exception", "radius is not specified".into());
                        e.inner = Some(Box::new(EsError::new(
                            400,
                            "parse_exception",
                            "radius is not specified",
                        )));
                        return Err(e);
                    }
                    Some(J::String(r)) => match crate::geo::parse_distance(&J::String(r.clone())) {
                        Some(m) if m == f64::INFINITY => {
                            return Err(on_field(&field, "radiusMeters: 'Infinity' is invalid".into()))
                        }
                        Some(m) if m >= 0.0 => m,
                        Some(m) => {
                            return Err(geojson_error(
                                "illegal_argument_exception",
                                format!("Circle radius [{m:?}] cannot be negative"),
                            ))
                        }
                        None => {
                            let mut e = EsError::x_content("[geojson] failed to parse field [radius]");
                            e.extra = vec![(
                                "caused_by".into(),
                                serde_json::json!({"type": "number_format_exception", "reason": format!("For input string: \"{r}\"")}),
                            )];
                            return Err(e);
                        }
                    },
                    Some(other) => {
                        let token = match other {
                            J::Number(_) => "VALUE_NUMBER",
                            J::Bool(_) => "VALUE_BOOLEAN",
                            J::Null => "VALUE_NULL",
                            J::Array(_) => "START_ARRAY",
                            _ => "START_OBJECT",
                        };
                        return Err(EsError::x_content(format!(
                            "[geojson] radius doesn't support values of type: {token}"
                        )));
                    }
                };
                return Ok(Q::GeoCircle {
                    field,
                    lat,
                    lon,
                    meters,
                    relation,
                    ignore_unmapped: bool_option(name, body, "ignore_unmapped")?.unwrap_or(false),
                    boost: shape_score(boost_of(name, body)?),
                });
            }
            let mut rings = crate::index::parse_shape(shape, true, false)
                .ok_or_else(|| EsError::parsing("failed to parse geo_shape shape"))?;
            for part in rings.iter_mut().flatten().filter(|r| r.len() == 1) {
                let (lat, lon) = around((part[0].1, part[0].0));
                part[0] = (lon, lat);
            }
            Q::GeoShape {
                field,
                rings: match kind.eq_ignore_ascii_case("envelope") {
                    true => crate::geo::QueryShape::envelope(rings),
                    false => crate::geo::QueryShape::new(rings),
                },
                relation,
                ignore_unmapped: bool_option(name, body, "ignore_unmapped")?.unwrap_or(false),
                boost: shape_score(boost_of(name, body)?),
            }
        }
        "geo_grid" => {
            let (field, p) = geo_field(name, body, &["ignore_unmapped"])?;
            let bad = |why: String| {
                EsError::new(
                    400,
                    "parse_exception",
                    format!("failed to parse [geo_grid] query. {why}"),
                )
            };
            let mut grids = p.as_object().into_iter().flatten();
            let (grid, id) = grids.next().ok_or_else(|| bad("grid name not provided".into()))?;
            if let Some((other, _)) = grids.next() {
                return Err(EsError::parsing(format!(
                    "failed to parse [geo_grid] query. unexpected field [{other}]"
                )));
            }
            let id = id.as_str().unwrap_or("");
            let cell = match grid.as_str() {
                "geohash" => {
                    let (cell, len) = crate::geo::geohash_parse(id).map_err(EsError::illegal)?;
                    crate::geo::GridCell::Hash(cell, len)
                }
                "geotile" => crate::geo::GridCell::tile(id).map_err(EsError::illegal)?,
                "geohex" => crate::geo::GridCell::hex(id)?,
                other => return Err(bad(format!("Invalid grid name [{other}]"))),
            };
            Q::GeoGrid {
                field,
                cell,
                ignore_unmapped: bool_option(name, body, "ignore_unmapped")?.unwrap_or(false),
                boost: boost_of(name, body)?,
            }
        }
        "geo_polygon" => {
            // deprecated in Elasticsearch in favour of geo_shape, which is what it runs as
            let (field, p) = geo_field(name, body, &["validation_method", "ignore_unmapped"])?;
            if let Some((k, v)) = p.as_object().and_then(|o| o.iter().find(|(k, _)| *k != "points")) {
                let token = token_name(v);
                let why = format!("[geo_polygon] query does not support token type [{token}] under [{k}]");
                return Err(EsError::parsing(why).at_value(k));
            }
            let mut ring: Vec<(f64, f64)> = p
                .get("points")
                .and_then(|x| x.as_array())
                .ok_or_else(|| EsError::parsing("[geo_polygon] requires [points]"))?
                .iter()
                .map(|pt| crate::geo::read_point(pt).map(|(lat, lon)| (lon, lat)))
                .collect::<Result<_, _>>()
                .map_err(|why| EsError::parsing(format!("[geo_polygon] malformed point: {why}")))?;
            let method = validation_of(body)?;
            for (lon, lat) in ring.iter_mut() {
                match method {
                    Validation::Strict => {
                        let bad = [
                            ("latitude", *lat, crate::geo::valid_lat(*lat)),
                            ("longitude", *lon, crate::geo::valid_lon(*lon)),
                        ];
                        if let Some((what, x, _)) = bad.into_iter().find(|b| !b.2) {
                            let x = crate::util_fmt::java_double_string(x);
                            let why = format!("illegal {what} value [{x}] for [geo_polygon]");
                            return Err(EsError::new(400, "query_shard_exception", why));
                        }
                    }
                    Validation::Coerce => (*lat, *lon) = crate::geo::normalize_point(*lat, *lon, true),
                    Validation::IgnoreMalformed => {}
                }
                taken_by_lucene(&field, *lat, *lon)?;
            }
            if ring.len() < 3 {
                return Err(EsError::parsing("too few points defined for geo_polygon query"));
            }
            if ring.first() != ring.last() {
                ring.push(ring[0]);
            }
            Q::GeoShape {
                field,
                rings: crate::geo::QueryShape::new(vec![vec![ring]]),
                relation: "intersects".into(),
                ignore_unmapped: bool_option(name, body, "ignore_unmapped")?.unwrap_or(false),
                boost: boost_of(name, body)?,
            }
        }
        // ES queries that the server knows but does not execute
        "query_string" => crate::querystring::parse_query_string(body)?,
        "simple_query_string" => crate::querystring::parse_simple_query_string(body)?,
        "kql" => crate::kql::parse(body)?,
        "boosting" => {
            let o = body
                .as_object()
                .ok_or_else(|| EsError::parsing("[boosting] query malformed"))?;
            only(name, o, &["positive", "negative", "negative_boost", "boost", "_name"])?;
            let part = |k: &str| -> EsResult<Box<Q>> {
                o.get(k)
                    .map(parse_q)
                    .transpose()?
                    .map(Box::new)
                    .ok_or_else(|| EsError::parsing(format!("[boosting] query requires '{k}' query to be set")))
            };
            let negative_boost = float_option(name, body, "negative_boost")?
                // (a score times what is no finite number has no place among others)
                .filter(|b| b.is_finite() && *b >= 0.0)
                .ok_or_else(|| {
                    let why = "[boosting] query requires 'negative_boost' to be set to be a positive value'";
                    EsError::parsing(why).at_end(&["boosting"])
                })?;
            Q::Boosting {
                positive: part("positive")?,
                negative: part("negative")?,
                negative_boost,
                boost: boost_of(name, body)?,
            }
        }
        "terms_set" => {
            // (its parser takes one field object and nothing else beside it)
            if let Some(o) = body.as_object() {
                let mut it = o.iter();
                match it.next() {
                    Some((k, v)) if !v.is_object() => {
                        let why = format!("[terms_set] unknown token [{}]", token_name(v));
                        return Err(EsError::parsing(why).at_value(&format!("terms_set\0{k}")));
                    }
                    _ => {}
                }
                if let Some((k, _)) = it.next() {
                    return Err(
                        EsError::parsing("[terms_set] unknown token [FIELD_NAME]").at_key(&format!("terms_set\0{k}"))
                    );
                }
            }
            let (field, p) = single_field(name, body)?;
            let m = p
                .as_object()
                .ok_or_else(|| EsError::parsing("[terms_set] query malformed"))?;
            only(
                name,
                m,
                &[
                    "terms",
                    "minimum_should_match_field",
                    "minimum_should_match_script",
                    "minimum_should_match",
                    "boost",
                    "_name",
                ],
            )?;
            let terms = m
                .get("terms")
                .and_then(|x| x.as_array())
                .cloned()
                .ok_or_else(|| EsError::parsing("[terms_set] query requires [terms]"))?;
            let required = match (
                m.get("minimum_should_match_field").and_then(|x| x.as_str()),
                m.get("minimum_should_match_script"),
                m.get("minimum_should_match"),
            ) {
                (Some(f), None, None) => crate::scorefn::Required::Field(f.to_string()),
                (None, Some(s), None) => crate::scorefn::Required::Script(crate::rowscript::RowScript::of_query(
                    s,
                    &crate::painless::context::TERMS_SET,
                )?),
                (None, None, Some(v)) => crate::scorefn::Required::Fixed(v.clone()),
                (None, None, None) => {
                    return Err(EsError::parsing(
                        "No minimum should match has been specified: one of [minimum_should_match], [minimum_should_match_field], [minimum_should_match_script] is required",
                    ))
                }
                _ => {
                    return Err(EsError::parsing(
                        "[terms_set] query accepts only one of [minimum_should_match], [minimum_should_match_field], [minimum_should_match_script]",
                    ))
                }
            };
            Q::TermsSet {
                field,
                terms,
                required: Arc::new(required),
                boost: boost_of(name, p)?,
            }
        }
        "function_score" => Q::FunctionScore(Arc::new(crate::scorefn::FunctionScore::parse(body)?)),
        "script_score" => {
            let o = body
                .as_object()
                .ok_or_else(|| EsError::parsing("[script_score] query malformed"))?;
            only(name, o, &["query", "script", "min_score", "boost", "_name"])?;
            Q::ScriptScore {
                query: Box::new(parse_q(o.get("query").ok_or_else(|| {
                    EsError::illegal("[script_score] requires [query]: script_score: query must not be null")
                })?)?),
                script: crate::rowscript::RowScript::of_query(
                    match o.get("script") {
                        Some(s @ J::Object(_)) => s,
                        // (not its bare text, which other places take)
                        Some(s) => return Err(no_such_kind(name, "script", s, "")),
                        None => return Err(EsError::illegal("script_score: script must not be null")),
                    },
                    &crate::painless::context::SCORES,
                )
                .map_err(|e| EsError::wrapped(e, "[script_score] failed to parse field [script]"))?,
                min_score: float_option(name, body, "min_score")?,
                boost: boost_of(name, body)?,
            }
        }
        "script" => {
            let o = body
                .as_object()
                .ok_or_else(|| EsError::parsing("[script] query malformed"))?;
            only(name, o, &["script", "boost", "_name"])?;
            Q::Script {
                script: crate::rowscript::RowScript::of_query(
                    o.get("script")
                        .ok_or_else(|| EsError::illegal("script cannot be null"))?,
                    &crate::painless::context::FILTER,
                )?,
                boost: boost_of(name, body)?,
            }
        }
        // (a name like any other when it comes from a client)
        crate::eql::FILTER if crate::eql::is_own() => Q::Eql(Arc::new(crate::eql::filter(body)?)),
        "distance_feature" => {
            let o = body
                .as_object()
                .ok_or_else(|| EsError::parsing("[distance_feature] query malformed"))?;
            only(name, o, &["field", "origin", "pivot", "boost", "_name"])?;
            let need = |k: &str| {
                o.get(k)
                    .cloned()
                    .ok_or_else(|| EsError::parsing(format!("[distance_feature] query requires [{k}]")))
            };
            Q::DistanceFeature {
                field: need("field")?
                    .as_str()
                    .ok_or_else(|| EsError::parsing("[distance_feature] [field] must be a string"))?
                    .to_string(),
                origin: need("origin")?,
                pivot: need("pivot")?,
                boost: boost_of(name, body)?,
            }
        }
        "pinned" => {
            let o = body
                .as_object()
                .ok_or_else(|| EsError::parsing("[pinned] query malformed"))?;
            only(name, o, &["ids", "docs", "organic", "boost", "_name"])?;
            let bad = |key: &str| EsError::parsing(format!("[pinned] failed to parse field [{key}]")).at_value(key);
            let id = |v: &J| match v {
                J::String(_) | J::Number(_) | J::Bool(_) => Ok((json_text(v), None)),
                _ => Err(bad("ids")),
            };
            let doc = |v: &J| {
                let o = v.as_object().ok_or_else(|| bad("docs"))?;
                let known = o.keys().all(|k| matches!(k.as_str(), "_id" | "_index"));
                match (o.get("_id"), o.get("_index")) {
                    (Some(J::String(id)), None) if known => Ok((id.clone(), None)),
                    (Some(J::String(id)), Some(J::String(index))) if known => Ok((id.clone(), Some(index.clone()))),
                    _ => Err(bad("docs")),
                }
            };
            let wrong = |key: &str, v: &J| {
                let why = format!("[pinned] {key} doesn't support values of type: {}", token_name(v));
                EsError::parsing(why).at_value(key)
            };
            let ids: Vec<(String, Option<String>)> = match (o.get("ids"), o.get("docs")) {
                (Some(J::Array(a)), None) => a.iter().map(id).collect::<EsResult<_>>()?,
                (Some(v @ J::String(_)), None) => vec![id(v)?],
                (Some(v), None) => return Err(wrong("ids", v)),
                (None, Some(J::Array(a))) => a.iter().map(doc).collect::<EsResult<_>>()?,
                (None, Some(v @ J::Object(_))) => vec![doc(v)?],
                (None, Some(v)) => return Err(wrong("docs", v)),
                (None, None) => {
                    let why = "Failed to build [pinned] after last required field arrived";
                    return Err(EsError::parsing(why).at_end(&["pinned"]));
                }
                (Some(_), Some(_)) => return Err(bad("organic")),
            };
            if ids.iter().any(|(id, _)| id.is_empty()) {
                return Err(unmade("Ids can't be empty".into()));
            }
            if ids.len() > 100 {
                return Err(EsError::illegal("[pinned] Max of 100 ids exceeded"));
            }
            Q::Pinned {
                ids,
                organic: Box::new(parse_q(
                    o.get("organic")
                        .ok_or_else(|| EsError::parsing("[pinned] query requires [organic]"))?,
                )?),
                boost: boost_in(name, body)?,
            }
        }
        LISTED => Q::Listed(Arc::new(Listed::parse(body)?)),
        "more_like_this" => Q::MoreLikeThis(Arc::new(crate::mlt::Mlt::parse(body)?)),
        "wrapper" => {
            options(&["query"])?;
            let encoded = body
                .get("query")
                .and_then(|x| x.as_str())
                .ok_or_else(|| EsError::parsing("[wrapper] query requires [query] as a base64 string"))?;
            let bytes = crate::auth::base64_decode(encoded.trim())
                .ok_or_else(|| EsError::parsing("[wrapper] [query] is not valid base64"))?;
            let inner: J = crate::jsonin::from_slice(&bytes)
                .map_err(|e| EsError::parsing(format!("[wrapper] the wrapped query is not valid JSON: {e}")))?;
            parse_q(&inner)?
        }
        "intervals" => Q::Positional(Arc::new(crate::spans::parse_intervals(body)?), {
            // the boost is given next to the rule
            body.as_object()
                .and_then(|o| o.values().find(|v| v.is_object()))
                .map_or(Ok(1.0), |b| boost_of(name, b))?
        }),
        span @ ("span_term" | "span_near" | "span_or" | "span_not" | "span_first" | "span_multi"
        | "span_containing" | "span_within" | "field_masking_span") => {
            let (field, query) = crate::spans::parse_span(span, body)?;
            let boost = match span {
                // the boost of a span_term is given inside its field object
                "span_term" => body
                    .as_object()
                    .and_then(|o| o.values().find(|v| v.is_object()))
                    .map_or(Ok(1.0), |b| boost_of(name, b))?,
                _ => boost_of(name, body)?,
            };
            Q::Positional(
                Arc::new(crate::spans::Positional {
                    field,
                    query,
                    interval_scoring: false,
                }),
                boost,
            )
        }
        "semantic" => crate::semantic::parse(body)?,
        "knn" => Q::Knn(Arc::new(crate::vectors::parse_knn(body, false)?.0)),
        other @ ("has_child" | "has_parent" | "parent_id" | "percolate" | "text_expansion" | "shape") => {
            return Err(EsError::unsupported(format!("query [{other}]")))
        }
        other => return Err(unknown_query(other)),
    })
}

pub(crate) fn json_text(v: &J) -> String {
    match v {
        J::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Result on a segment: rows and (if needed) per-row scores.
pub struct Res {
    pub docs: RoaringBitmap,
    pub scores: Option<Vec<f32>>,
}

/// Shard context: snapshot, mapping, statistics cache for BM25.
/// Term statistics of a search over all shards, for a DFS phase between nodes: what each shard's scoring looked
/// up, summed by the coordinator and handed to every shard. By field path, then term.
#[derive(serde::Serialize, serde::Deserialize, Default, Clone, Debug)]
pub struct DfsStats {
    /// (documents with the field, sum of term frequencies)
    pub fields: HashMap<String, (u64, u64)>,
    pub terms: HashMap<String, HashMap<String, u64>>,
    /// keyword terms: (doc frequency, documents with the field, values of the field)
    pub keywords: HashMap<String, HashMap<String, (u64, u64, u64)>>,
}

impl DfsStats {
    /// Adds the statistics of another shard.
    pub fn add(&mut self, o: &DfsStats) {
        for (f, (a, b)) in &o.fields {
            let e = self.fields.entry(f.clone()).or_default();
            e.0 += a;
            e.1 += b;
        }
        for (f, m) in &o.terms {
            let t = self.terms.entry(f.clone()).or_default();
            for (k, v) in m {
                *t.entry(k.clone()).or_default() += v;
            }
        }
        for (f, m) in &o.keywords {
            let t = self.keywords.entry(f.clone()).or_default();
            for (k, (a, b, c)) in m {
                let e = t.entry(k.clone()).or_default();
                e.0 += a;
                e.1 += b;
                e.2 += c;
            }
        }
    }
}

/// Converted `range` predicates of a request: field column, bounds (`gt`, `gte`, `lt`, `lte`), date options, and
/// the predicate.
pub(crate) type RangePreds = Vec<(u32, [Option<J>; 4], crate::datemath::DateOpts, Option<Arc<Pred>>)>;

/// Tokens with their weights.
type SparseTokens = Arc<Vec<(String, f32)>>;

pub(crate) type AggFilters = HashMap<(usize, u64), Arc<RoaringBitmap>>;

/// A column built for an aggregation, its further values, and the rows a script failed on.
pub(crate) type AggColumn = (
    Arc<crate::index::Dv>,
    Option<Arc<crate::index::MultiCol>>,
    Option<RoaringBitmap>,
);
pub(crate) type AggColumns = HashMap<(usize, u64, u8), AggColumn>;

/// What aggregations keep for the whole shard, one for all levels of nested objects.
#[derive(Default)]
pub(crate) struct AggKept {
    /// the documents of the filters, by the address of the query and the segment: kept while aggregations are
    /// collected for one bucket after another (`aggs::ext::replay`), `None` otherwise
    pub(crate) filters: rdb_common::sync::Mutex<Option<AggFilters>>,
    /// the columns built for an aggregation, by the address of what asks for them, the segment and which of its columns it
    /// is: kept as long as the filters are
    pub(crate) columns: rdb_common::sync::Mutex<AggColumns>,
    /// the smallest term of a field in the dictionaries of the shard, by the level of nested objects and the field
    pub(crate) least: rdb_common::sync::Mutex<HashMap<(String, String), Option<Arc<str>>>>,
}

pub struct ShardCtx<'a> {
    pub index: &'a Index,
    pub snap: &'a ShardSnapshot,
    pub mapping: &'a Mapping,
    pub scores: bool,
    /// (column, value) → (doc frequency, docs with the field, values of the field) of a keyword term over
    /// the whole shard: computed once per request, not once per segment
    kw_stats: rdb_common::sync::Mutex<HashMap<(u32, Box<str>), (u64, u64, u64)>>,
    /// (segment file id, column) → the segment's text index of the field, as the structure cache gave it:
    /// the BM25 statistics and the scorers of one request ask for it several times per segment, and the
    /// structure cache is shared by every thread of the server
    text_fields: rdb_common::sync::Mutex<HashMap<(u64, u32), Arc<TextField>>>,
    /// Expansions of fuzzy and prefix terms over the shard dictionary, by a key describing the expansion:
    /// (term, weight) list and the blended document frequency. Built once per request — every segment of the
    /// shard reuses it.
    expansions: rdb_common::sync::Mutex<HashMap<String, Arc<Expansion>>>,
    /// patterns as the normalizers of the fields make them
    patterns: rdb_common::sync::Mutex<HashMap<(String, crate::multiterm::Source), Arc<crate::multiterm::TermMatcher>>>,
    /// The queries this one stands for ([`ShardCtx::stands_for`]), by the address of its definition.
    expanded: Expanded,
    named: Arc<Named>,
    /// When the work this search is a part of ends (see [`crate::search::until`]): what it found then is of no use, so it
    /// is left at the next segment.
    pub(crate) until: Option<std::time::Instant>,
    /// What `spans` found of the patterns of the request in the dictionaries of all segments.
    pub(crate) span_terms: crate::spans::PatternTerms,
    /// The tokens left of a pruned `sparse_vector` query, by the address of the query: statistics of all segments.
    sparse_kept: rdb_common::sync::Mutex<HashMap<String, SparseTokens>>,
    /// `knn` queries: the default `k` and the clauses already evaluated on this shard
    pub knn: crate::vectors::KnnCtx,
    /// The segments term statistics are taken over when not those of the shard: all shards of the index
    /// (set for a search that scores with index-wide statistics, see `SearchReq::dfs`).
    pub stat_segs: Option<Arc<Vec<SegState>>>,
    /// statistics of all shards from a DFS phase between nodes (they win over `stat_segs`)
    pub dfs_stats: Option<Arc<DfsStats>>,
    /// the DFS phase itself: the statistics this shard looks up are recorded here
    pub dfs_collect: Option<Arc<rdb_common::sync::Mutex<DfsStats>>>,
    /// set when the segments of the context are the tables of a nested path (see `nested`)
    pub(crate) scope: Option<crate::nested::Scope<'a>>,
    /// the contexts of the nested paths evaluated from this one
    pub(crate) kids: rdb_common::sync::Mutex<Vec<(String, Arc<ShardCtx<'a>>)>>,
    /// runtime fields of the request read by aggregations and sorting
    pub runtime: Vec<Arc<crate::runtime::RuntimeField>>,
    /// queries and filters run on the clause executor (`exec`), not on `eval`: fixed when the context is made
    /// (`exec::legacy_enabled`)
    pub new_exec: bool,
    /// core predicates of long `terms` lists, converted (and sorted) once per request instead of once per
    /// segment and shard (see `exec::clause::terms_pred_cached`): the search shares the request's own
    pub(crate) term_lists: Arc<TermLists>,
    /// core predicates of `range` queries (bounds and date options as the key), converted once per request
    /// instead of once per segment (see `exec::clause::range_pred_cached`)
    pub(crate) range_preds: rdb_common::sync::Mutex<RangePreds>,
    pub(crate) agg_kept: Arc<AggKept>,
    /// the context of the documents, which a `reverse_nested` aggregation goes back to from this one
    pub(crate) up: rdb_common::sync::Mutex<Option<Arc<ShardCtx<'a>>>>,
    /// The number of the shard (a snapshot does not know whose it is).
    pub(crate) shard: u32,
    /// what this shard's part of the request holds in the query memory pool (`qmem`): given back when the
    /// context is dropped
    pub(crate) mem: crate::qmem::QueryMem,
}

/// A term expanded over the dictionaries of all segments of the shard.
#[derive(Default)]
pub(crate) struct Expansion {
    /// (term, score weight relative to an exact match)
    pub(crate) terms: Vec<(String, f32)>,
    /// largest document frequency among the terms (blended-frequency scoring)
    df: u64,
    /// sum of the terms' idf (phrase scoring)
    pub(crate) sum_idf: f64,
    /// documents that have the field (for keyword fields; text fields take it from the field statistics)
    doc_count: u64,
    /// values of those documents
    values: u64,
    /// for a fuzzy term of a text field: by segment file, the numbers in `terms` (ascending) of the terms its
    /// dictionary has, with their entries. A segment left out has none of them.
    pub(crate) entries: HashMap<u64, Vec<(u32, crate::textfmt::TermInfo)>>,
}

/// A term within the edits of a fuzzy term: the term, its weight, and where it was found (the number of the
/// dictionary and the number of the term in it).
type NearTerm = (String, f32, Vec<(u32, u32)>);

/// The number ES expects in a field: f64 for numeric fields.
pub(crate) fn num_value(v: &J) -> Option<f64> {
    match v {
        J::Number(n) => n.as_f64(),
        J::String(s) => crate::esql::java_f64(s),
        J::Bool(b) => Some(*b as i64 as f64),
        _ => None,
    }
}

/// Whether a text is a number for the field: a `long` is not read as a double is, with spaces around it and its type after
/// it.
pub(crate) fn is_number(f: &FieldDef, s: &str) -> bool {
    let plain = !s.contains(char::is_whitespace) && !s.ends_with(['d', 'D', 'f', 'F']);
    (plain || !matches!(f.ty, FType::Long)) && crate::esql::java_f64(s).is_some()
}

/// Query value → core value for the field's column.
fn core_value(f: &FieldDef, v: &J) -> EsResult<Option<Value>> {
    Ok(match &f.ty {
        FType::Keyword { .. } => Some(Value::Str(match v {
            J::String(s) => f.normalize(s).into_owned().into_bytes(),
            J::Bool(b) => b.to_string().into_bytes(),
            J::Number(n) => n.to_string().into_bytes(),
            _ => {
                return Err(EsError::parsing(format!(
                    "[term] query does not support [{v}] for field [{}]",
                    f.path
                )))
            }
        })),
        FType::Ip => Some(Value::Str(crate::ip::query_key(v)?.into_bytes())),
        FType::Version => Some(Value::Str(crate::version::key(&value_text(v)).into_bytes())),
        FType::Date { format } => crate::index::parse_date_as(v, format)
            .or_else(|| parse_date(v))
            .map(Value::I64),
        FType::Boolean => match v {
            J::Bool(b) => Some(Value::I64(*b as i64)),
            J::String(s) if s == "true" => Some(Value::I64(1)),
            J::String(s) if s == "false" => Some(Value::I64(0)),
            _ => {
                return Err(EsError::illegal(format!(
                    "Can't parse boolean value [{v}], expected [true] or [false]"
                )))
            }
        },
        t if t.is_integer() => match whole(v, matches!(f.ty, FType::Long))? {
            // (a fraction, or a number no such field can have: no matches)
            Whole::Int(x, true) => i64::try_from(x).ok().map(Value::I64),
            // (no number, and a `long` cannot be asked for it)
            _ => None,
        },
        t if t.is_float() => Some(Value::F64(match t {
            FType::Float => float_value(v)? as f32 as f64,
            FType::HalfFloat => half(float_value(v)?),
            _ => float_value(v)?,
        })),
        _ => None,
    })
}

/// A number given for an integer field.
enum Whole {
    /// the greatest integer that is not above it, and whether that is the number itself
    Int(i128, bool),
    /// beyond every integer type: the one or the other way
    Beyond(bool),
    NotOne,
}

/// The number `v` is, exactly: through a float it would be another one past 2^53.
fn whole(v: &J, long: bool) -> EsResult<Whole> {
    let of_float = |x: f64| match x.floor() {
        f if f.abs() < 1e38 => Whole::Int(f as i128, f == x),
        f => Whole::Beyond(f > 0.0),
    };
    let text = match v {
        J::Number(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => return Ok(Whole::Int(i as i128, true)),
            (_, Some(u)) => return Ok(Whole::Int(u as i128, true)),
            _ => return Ok(of_float(n.as_f64().unwrap_or(f64::NAN))),
        },
        J::String(s) => s.as_str(),
        J::Bool(b) => return Ok(Whole::Int(*b as i128, true)),
        _ => return Err(not_a_number(v)),
    };
    let plain = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    let (int, fraction) = digits.split_once('.').unwrap_or((digits, "0"));
    if plain(int) && plain(fraction) && int.len() <= 38 {
        let n: i128 = int.parse().map_err(|_| not_a_number(v))?;
        // (what a double does not tell from a whole number is one)
        let exact = fraction.bytes().all(|b| b == b'0') || text.parse::<f64>().is_ok_and(|x| x.fract() == 0.0);
        return Ok(match text.starts_with('-') {
            true if exact => Whole::Int(-n, true),
            true => Whole::Int(-n - 1, false),
            false => Whole::Int(n, exact),
        });
    }
    // (a `long` is not read as a double is, with spaces around it and its type after it)
    let plain = !text.contains(char::is_whitespace) && !text.ends_with(['d', 'D', 'f', 'F']);
    match crate::esql::java_f64(text).filter(|_| plain || !long) {
        Some(x) if x.is_nan() => Ok(Whole::NotOne),
        Some(x) => Ok(of_float(x)),
        None => Err(not_a_number(v)),
    }
}

fn not_a_number(v: &J) -> EsError {
    EsError::new(400, "number_format_exception", no_number(&json_text(v)))
}

const NO_FUZZY: &str = "Can only use fuzzy queries on keyword and text fields";
/// A part of the error of a regular expression that is too long.
const IN_REGEXP_QUERY: &str = "used in the Regexp Query request has";
const NO_PHRASE_PREFIX: &str = "failed to create query: Can only use phrase prefix queries on text fields";

/// A query over the terms of a field that has none.
fn no_text_query(f: &FieldDef, field: &str, why: &str) -> EsError {
    let why = format!("{why} - not on [{field}] which is of type [{}]", f.ty.name());
    EsError::new(400, "query_shard_exception", why)
}

/// Whether the values of a query over the field are read by its type: numbers, dates, addresses, booleans.
fn takes_values(f: &FieldDef) -> bool {
    f.ty.is_numeric() || matches!(f.ty, FType::Date { .. } | FType::Boolean | FType::Ip)
}

fn float_value(v: &J) -> EsResult<f64> {
    num_value(v).ok_or_else(|| not_a_number(v))
}

/// The distance of `half_float` numbers at `x`.
fn half_step(x: f64) -> f64 {
    let exp = match x.abs() {
        a if a < 2f64.powi(-14) => -14,
        a => a.log2().floor() as i32,
    };
    2f64.powi(exp - 10)
}

/// `x` as a `half_float` field holds it: the nearest number of 16 bits.
pub(crate) fn half(x: f64) -> f64 {
    let x = x as f32 as f64;
    if !x.is_finite() {
        return x;
    }
    let step = half_step(x);
    let near = (x / step).round_ties_even() * step;
    if near.abs() > 65504.0 {
        return f64::INFINITY.copysign(x);
    }
    near
}

/// The numbers a `half_float` field takes for `h`, between these two. (Segments of older versions hold them as given.)
fn half_around(h: f64) -> (Value, bool, Value, bool) {
    let step = half_step(h);
    if h == 0.0 {
        // (what is rounded to a zero keeps its sign)
        return match h.is_sign_negative() {
            true => (Value::F64(-step / 2.0), false, Value::F64(-0.0), true),
            false => (Value::F64(0.0), true, Value::F64(step / 2.0), false),
        };
    }
    // (below a power of two they lie closer)
    let inner = match h.abs() {
        a if a > 2f64.powi(-14) && a == 2f64.powi(a.log2().floor() as i32) => step / 2.0,
        _ => step,
    };
    let (down, up) = if h < 0.0 { (step, inner) } else { (inner, step) };
    (Value::F64(h - down / 2.0), false, Value::F64(h + up / 2.0), false)
}

/// What a value given in a `term` stands for: a day is all of its milliseconds, a `half_float` all numbers it is made of.
enum Meaning {
    Nothing,
    One(Value),
    Span(Value, bool, Value, bool),
}

fn meaning(f: &FieldDef, v: &J, date: &crate::datemath::DateOpts) -> EsResult<Meaning> {
    if matches!(f.ty, FType::Date { .. }) {
        let (from, to) = (date_value(f, v, false, date)?, date_value(f, v, true, date)?);
        return Ok(match from == to {
            true => Meaning::One(Value::I64(from)),
            false => Meaning::Span(Value::I64(from), true, Value::I64(to), true),
        });
    }
    Ok(match core_value(f, v)? {
        // (its values are whole numbers of a part, which have one zero)
        // (and is looked for as it was written)
        Some(Value::F64(x)) if f.scaling.is_some() => {
            let factor = f.scaling.unwrap_or(1.0);
            let kept = crate::present::java_round(x * factor) / factor;
            Meaning::One(Value::F64(if kept.is_finite() { kept } else { x } + 0.0))
        }
        Some(Value::F64(h)) if matches!(f.ty, FType::HalfFloat) && h.is_finite() => {
            let (lo, a, hi, b) = half_around(h);
            Meaning::Span(lo, a, hi, b)
        }
        Some(v) => Meaning::One(v),
        None => Meaning::Nothing,
    })
}

/// A date of a query as the field reads it, unless the query has a `format` of its own; `up`: the end of what it names.
pub(crate) fn date_value(f: &FieldDef, v: &J, up: bool, date: &crate::datemath::DateOpts) -> EsResult<i64> {
    let own;
    let opts = match &f.ty {
        FType::Date { format } if date.format.is_none() && format != "strict_date_optional_time||epoch_millis" => {
            own = crate::datemath::DateOpts {
                format: Some(format.clone()),
                zone: date.zone.clone(),
                now: date.now,
                texts: false,
            };
            &own
        }
        _ => date,
    };
    crate::datemath::resolve(v, up, opts).map_err(crate::datemath::no_date)
}

/// Whether a zero of a double column is a value or a bound of the predicate.
fn of_zero(p: &Pred) -> bool {
    let zero = |v: &Value| matches!(v, Value::F64(x) if *x == 0.0);
    match p {
        Pred::Eq(_, v) => zero(v),
        Pred::In(_, l) => l.iter().any(zero),
        Pred::Range { lo, hi, .. } => [lo, hi].into_iter().flatten().any(|b| zero(&b.value)),
        _ => false,
    }
}

/// One predicate for values and spans of one column: the spans that touch are one, and those left are apart.
fn any_of(col: u32, one: Vec<Value>, mut spans: Vec<(Value, bool, Value, bool)>) -> Pred {
    fn order(a: &Value, b: &Value) -> std::cmp::Ordering {
        match (a, b) {
            (Value::I64(a), Value::I64(b)) => a.cmp(b),
            (Value::Str(a), Value::Str(b)) => a.cmp(b),
            _ => (a.as_f64().unwrap_or(0.0)).total_cmp(&b.as_f64().unwrap_or(0.0)),
        }
    }
    if spans.is_empty() {
        return Pred::In(col, one);
    }
    spans.sort_by(|a, b| order(&a.0, &b.0));
    let mut any: Vec<(Value, bool, Value, bool)> = Vec::with_capacity(spans.len());
    for s in spans {
        match any.last_mut() {
            Some(last) if order(&s.0, &last.2).is_lt() || (order(&s.0, &last.2).is_eq() && (s.1 || last.3)) => {
                match order(&s.2, &last.2) {
                    std::cmp::Ordering::Greater => (last.2, last.3) = (s.2, s.3),
                    std::cmp::Ordering::Equal => last.3 |= s.3,
                    std::cmp::Ordering::Less => {}
                }
            }
            _ => any.push(s),
        }
    }
    let mut any: Vec<Pred> = any
        .into_iter()
        .map(|(lo, a, hi, b)| Pred::range(col, Some((lo, a)), Some((hi, b))))
        .collect();
    if !one.is_empty() {
        any.push(Pred::In(col, one));
    }
    match any.len() {
        1 => any.remove(0),
        _ => Pred::Or(any),
    }
}

/// A term of an `ip` field: one address, or every address of a block in CIDR notation.
#[cold]
#[inline(never)]
fn ip_term_pred(f: &FieldDef, v: &J) -> EsResult<Pred> {
    crate::ip::check_searchable(f)?;
    let text = crate::ip::value_text(v);
    if !text.contains('/') {
        return Ok(Pred::Eq(f.col, Value::Str(crate::ip::query_key(v)?.into_bytes())));
    }
    let (lo, hi) = crate::ip::cidr(&text).map_err(crate::ip::query_error)?;
    let bound = |a: &crate::ip::Addr| Some((Value::Str(crate::ip::key(a).into_bytes()), true));
    Ok(Pred::range(f.col, bound(&lo), bound(&hi)))
}

/// A bound of a range over an `ip` field.
#[cold]
#[inline(never)]
fn ip_bound(f: &FieldDef, v: &J) -> EsResult<Option<Value>> {
    crate::ip::check_searchable(f)?;
    Ok(Some(Value::Str(crate::ip::query_key(v)?.into_bytes())))
}

/// The terms of an `ip` field: the plain addresses as one set, every CIDR block as a range.
#[cold]
#[inline(never)]
fn ip_terms_pred(f: &FieldDef, values: &[J]) -> EsResult<Pred> {
    let (mut keys, mut blocks) = (Vec::new(), Vec::new());
    for v in values {
        match &mut ip_term_pred(f, v)? {
            Pred::Range { lo, hi, .. } => {
                if let (Some(lo), Some(hi)) = (lo.take(), hi.take()) {
                    blocks.push((lo.value, lo.inclusive, hi.value, hi.inclusive));
                }
            }
            Pred::Eq(_, key) => keys.push(std::mem::replace(key, Value::Null)),
            _ => {}
        }
    }
    Ok(any_of(f.col, keys, blocks))
}

/// The core predicate of a `term` query over a field that is neither text nor a range field (`None`: the value
/// cannot match anything of the field). Shared by the legacy evaluator and the executor (`exec`).
pub(crate) fn term_pred(f: &FieldDef, value: &J) -> EsResult<Option<Pred>> {
    match f.ty {
        FType::Ip => ip_term_pred(f, value).map(Some),
        FType::Version if crate::version::old_key(&value_text(value)).is_some() => {
            terms_pred(f, std::slice::from_ref(value))
        }
        _ => Ok(match meaning(f, value, &query_dates()?)? {
            Meaning::Nothing => None,
            Meaning::One(v) => Some(Pred::Eq(f.col, v)),
            Meaning::Span(lo, a, hi, b) => Some(Pred::range(f.col, Some((lo, a)), Some((hi, b)))),
        }),
    }
}

/// Whether a `term` over the field scores by how rare the value is (BM25 without norms).
pub(crate) fn scores_as_term(f: &FieldDef) -> bool {
    match f.ty {
        // (what is found by its doc value has no statistics)
        FType::Keyword { .. } | FType::Version => !crate::ip::disabled(f, "index"),
        FType::Boolean => f.index,
        _ => false,
    }
}

/// The core predicate of a `terms` query (see [`term_pred`]).
pub(crate) fn terms_pred(f: &FieldDef, values: &[J]) -> EsResult<Option<Pred>> {
    if matches!(f.ty, FType::Ip) {
        return ip_terms_pred(f, values).map(Some);
    }
    let date = query_dates()?;
    let (mut one, mut spans) = (Vec::new(), Vec::new());
    for v in values {
        crate::util::paced(1);
        if matches!(f.ty, FType::Version) {
            one.extend(crate::version::old_key(&value_text(v)).map(|k| Value::Str(k.into_bytes())));
        }
        match meaning(f, v, &date)? {
            Meaning::Nothing => {}
            Meaning::One(v) => one.push(v),
            Meaning::Span(lo, a, hi, b) => spans.push((lo, a, hi, b)),
        }
    }
    Ok(Some(any_of(f.col, one, spans)))
}

fn query_dates() -> EsResult<crate::datemath::DateOpts> {
    crate::datemath::DateOpts::new(None, None).map_err(EsError::illegal)
}

/// The core predicate of a `range` query over a field that is not a range field (see [`term_pred`]): bounds
/// converted per field type (date math, formats, time zones, rounding; integer bounds by ES rules).
pub(crate) fn range_pred(
    f: &FieldDef,
    gt: &Option<J>,
    gte: &Option<J>,
    lt: &Option<J>,
    lte: &Option<J>,
    date: &crate::datemath::DateOpts,
) -> EsResult<Option<Pred>> {
    if matches!(f.ty, FType::Long | FType::Integer | FType::Short | FType::Byte) {
        return integer_range(f, gt, gte, lt, lte);
    }
    // `up` — the bound rounds up (gt, lte): date math and incomplete dates
    let conv = |x: &Option<J>, up: bool| -> EsResult<Option<Value>> {
        match x {
            None => Ok(None),
            Some(v) => match &f.ty {
                FType::Keyword { .. } => Ok(Some(Value::Str(f.normalize(&value_text(v)).into_owned().into_bytes()))),
                FType::Ip => ip_bound(f, v),
                FType::Version => Ok(Some(Value::Str(crate::version::key(&value_text(v)).into_bytes()))),
                FType::Date { .. } => date_value(f, v, up, date).map(|t| Some(Value::I64(t))),
                FType::Boolean => match v {
                    J::Bool(b) => Ok(Some(Value::I64(i64::from(*b)))),
                    J::String(s) if s == "true" || s == "false" => Ok(Some(Value::I64(i64::from(s == "true")))),
                    _ => Err(EsError::illegal(format!(
                        "Can't parse boolean value [{}], expected [true] or [false]",
                        json_text(v)
                    ))),
                },
                FType::Float => Ok(Some(Value::F64(float_value(v)? as f32 as f64))),
                // (see `meaning`)
                t if t.is_numeric() && f.scaling.is_some() => float_value(v).map(|x| Some(Value::F64(x + 0.0))),
                t if t.is_numeric() => float_value(v).map(|x| Some(Value::F64(x))),
                _ => Ok(None),
            },
        }
    };
    if matches!(f.ty, FType::HalfFloat) {
        // (a bound has the precision of the values, and segments of older versions hold them as given)
        let around = |x: &Option<J>| -> EsResult<Option<(Value, bool, Value, bool)>> {
            let Some(v) = x else { return Ok(None) };
            let h = half(float_value(v)?);
            Ok(Some(match h.is_finite() {
                true => half_around(h),
                false => (Value::F64(h), true, Value::F64(h), true),
            }))
        };
        let lo = match (around(gte)?, around(gt)?) {
            (Some((from, with, ..)), _) => Some((from, with)),
            (None, Some((_, _, to, with))) => Some((to, !with)),
            _ => None,
        };
        let hi = match (around(lte)?, around(lt)?) {
            (Some((_, _, to, with)), _) => Some((to, with)),
            (None, Some((from, with, ..))) => Some((from, !with)),
            _ => None,
        };
        let nan = |b: &Option<(Value, bool)>| matches!(b, Some((Value::F64(x), _)) if x.is_nan());
        if nan(&lo) {
            return Ok(None);
        }
        let hi = hi.filter(|b| !nan(&Some(b.clone())));
        return Ok(Some(Pred::range(f.col, lo, hi)));
    }
    let lo = match (conv(gte, false)?, conv(gt, true)?) {
        (Some(a), _) => Some((a, true)),
        (None, Some(b)) => Some((b, false)),
        _ => None,
    };
    let hi = match (conv(lte, true)?, conv(lt, false)?) {
        (Some(a), _) => Some((a, true)),
        (None, Some(b)) => Some((b, false)),
        _ => None,
    };
    // (not a number is above all of them)
    let nan = |b: &Option<(Value, bool)>| matches!(b, Some((Value::F64(x), _)) if x.is_nan());
    if nan(&lo) {
        return Ok(None);
    }
    let hi = hi.filter(|b| !nan(&Some(b.clone())));
    Ok(Some(Pred::range(f.col, lo, hi)))
}

/// The bounds of a `range` over an integer field, by the rules of Elasticsearch: exact, and refused when the type has no
/// such number. (`unsigned_long` takes them all: it has none above 2^63 here.)
fn integer_range(
    f: &FieldDef,
    gt: &Option<J>,
    gte: &Option<J>,
    lt: &Option<J>,
    lte: &Option<J>,
) -> EsResult<Option<Pred>> {
    let unsigned = f.declared.as_deref() == Some("unsigned_long");
    let long = matches!(f.ty, FType::Long);
    let (min, max) = match long {
        true => (i64::MIN as i128, i64::MAX as i128),
        false => (i32::MIN as i128, i32::MAX as i128),
    };
    // (the integer below or at the bound, and whether it is the bound)
    let bound = |v: &J| -> EsResult<(i128, bool)> {
        let out = || {
            let kind = if long { "a long" } else { "an integer" };
            EsError::illegal(format!("Value [{}] is out of range for {kind}", json_text(v)))
        };
        match whole(v, matches!(f.ty, FType::Long))? {
            Whole::Int(x, exact) if unsigned || (x >= min && x + i128::from(!exact) <= max) => Ok((x, exact)),
            // (as Java makes an int of it; there is no such `long`)
            Whole::NotOne if !long => Ok((0, true)),
            Whole::NotOne => Err(not_a_number(v)),
            Whole::Beyond(up) if unsigned => Ok((if up { i128::MAX / 2 } else { i128::MIN / 2 }, true)),
            _ => Err(out()),
        }
    };
    let lo = match (gte, gt) {
        (Some(v), _) => bound(v).map(|(x, exact)| if exact { x } else { x + 1 })?,
        (None, Some(v)) => bound(v)?.0 + 1,
        _ => i64::MIN as i128,
    };
    let hi = match (lte, lt) {
        (Some(v), _) => bound(v)?.0,
        (None, Some(v)) => bound(v).map(|(x, exact)| if exact { x - 1 } else { x })?,
        _ => i64::MAX as i128,
    };
    let (lo, hi) = (lo.max(i64::MIN as i128), hi.min(i64::MAX as i128));
    if lo > hi {
        return Ok(None);
    }
    let some = |x: i128, end: i64| (x != end as i128).then_some((Value::I64(x as i64), true));
    Ok(Some(match (some(lo, i64::MIN), some(hi, i64::MAX)) {
        (None, None) => Pred::Exists(f.col),
        (lo, hi) => Pred::range(f.col, lo, hi),
    }))
}

fn all_rows(st: &SegState) -> RoaringBitmap {
    let mut b = RoaringBitmap::new();
    b.insert_range(0..st.seg.rows);
    if let Some(d) = &st.deletes {
        b -= &**d;
    }
    b
}

pub(crate) fn const_scores(docs: &RoaringBitmap, rows: u32, v: f32) -> Vec<f32> {
    // (every row matches: a query over all rows, as `match_all` is, needs no walk over the rows)
    if docs.len() == rows as u64 {
        return vec![v; rows as usize];
    }
    let mut s = vec![0f32; rows as usize];
    for d in docs {
        s[d as usize] = v;
    }
    s
}

/// Long `terms` lists of one request converted to core predicates, for all its shards and segments
/// (`exec::clause::terms_pred_cached`). A list is known by its allocation (`Q::Terms` holds it in an `Arc`,
/// shared by clones of the query), by the index and by the column; the entry keeps the list alive, so the
/// address cannot be reused by another list while the entry exists. Each entry is converted once: a shard that
/// asks while another converts it waits for that result.
#[derive(Default)]
pub struct TermLists(rdb_common::sync::Mutex<HashMap<(usize, String, u32), Arc<TermList>>>);

pub(crate) type TermList = (Arc<Vec<J>>, rdb_common::sync::Mutex<Option<crate::exec::TermsPred>>);

impl TermLists {
    /// The entry of `values` in `index` over column `col` (made empty when new).
    pub(crate) fn entry(&self, values: &Arc<Vec<J>>, index: &str, col: u32) -> Arc<TermList> {
        let key = (Arc::as_ptr(values) as usize, index.to_string(), col);
        let mut m = self.0.lock().unwrap_or_else(|e| e.into_inner());
        m.entry(key)
            .or_insert_with(|| Arc::new((values.clone(), rdb_common::sync::Mutex::new(None))))
            .clone()
    }
}

impl std::fmt::Debug for TermLists {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TermLists")
    }
}

impl<'a> ShardCtx<'a> {
    pub fn new(index: &'a Index, snap: &'a ShardSnapshot, mapping: &'a Mapping, scores: bool) -> Self {
        ShardCtx {
            index,
            snap,
            mapping,
            scores,
            kw_stats: rdb_common::sync::Mutex::new(HashMap::new()),
            text_fields: rdb_common::sync::Mutex::new(HashMap::new()),
            expansions: rdb_common::sync::Mutex::new(HashMap::new()),
            patterns: rdb_common::sync::Mutex::new(HashMap::new()),
            expanded: Default::default(),
            named: Default::default(),
            until: None,
            span_terms: Default::default(),
            sparse_kept: Default::default(),
            knn: Default::default(),
            stat_segs: None,
            dfs_stats: None,
            dfs_collect: None,
            scope: None,
            kids: rdb_common::sync::Mutex::new(Vec::new()),
            runtime: Vec::new(),
            new_exec: !crate::exec::legacy_enabled(),
            term_lists: Arc::default(),
            range_preds: rdb_common::sync::Mutex::new(Vec::new()),
            agg_kept: Default::default(),
            up: Default::default(),
            shard: 0,
            mem: crate::qmem::QueryMem::new(index.query_budget()),
        }
    }

    pub(crate) fn names(&self) -> &Arc<Named> {
        &self.named
    }

    /// With what was found of names by another context of this shard for the same request.
    pub(crate) fn with_names(mut self, named: &Arc<Named>) -> Self {
        self.named = named.clone();
        self
    }

    /// The runtime fields of the request, which its scripts may read wherever they run.
    pub(crate) fn with_runtime(mut self, fields: &[Arc<crate::runtime::RuntimeField>]) -> Self {
        self.runtime = fields.to_vec();
        self
    }

    /// With the nearest vectors found by other contexts of this shard.
    pub(crate) fn with_knn(mut self, of: &crate::vectors::KnnCtx) -> Self {
        self.knn = of.shared();
        self
    }

    /// With what queries were found to stand for by another context of this shard.
    pub(crate) fn with_expanded(mut self, e: &Expanded) -> Self {
        self.expanded = e.clone();
        self
    }

    /// Before a segment is looked at, whichever way that is done. (The time the client gave is another thing: what was
    /// found until then is the answer.)
    #[inline]
    pub(crate) fn next_segment(&self) {
        if self.until.is_some_and(|t| std::time::Instant::now() >= t) {
            crate::util::in_time();
        }
    }

    /// A BM25 scorer as this index scores. The temporary index of a `percolate` query scores as Lucene's
    /// memory index does, without the `k1 + 1` multiplier Elasticsearch's own similarity adds.
    pub fn bm25(&self, f: &FieldDef, boost: f32, idf: f32, doc_count: u64, sum_ttf: u64) -> Bm25 {
        let sim = if crate::percolate::is_live(&self.index.name) {
            Bm25::plain(boost, idf, doc_count, sum_ttf)
        } else {
            Bm25::new(boost, idf, doc_count, sum_ttf)
        };
        sim.ruled(crate::text::Rule::of(f), boost)
    }

    /// The runtime field of the request of this name (a mapped field of the same name is shadowed).
    pub fn runtime_field(&self, name: &str) -> Option<&Arc<crate::runtime::RuntimeField>> {
        self.runtime.iter().find(|f| f.name == name)
    }

    /// The segments BM25 statistics are computed over.
    #[inline]
    fn stat_segments(&self) -> &[SegState] {
        match &self.stat_segs {
            Some(all) => all,
            None => &self.snap.segs,
        }
    }

    /// The same for a field: one that nested objects copy to an enclosing level has its values at several.
    #[inline]
    pub(crate) fn stat_segments_of(&self, f: &FieldDef) -> std::borrow::Cow<'_, [SegState]> {
        if f.also.is_empty() {
            std::borrow::Cow::Borrowed(self.stat_segments())
        } else {
            std::borrow::Cow::Owned(crate::nested::stat_segments(self, f))
        }
    }

    fn field(&self, name: &str) -> Option<&'a FieldDef> {
        self.mapping.get(name)
    }

    /// The fields an `exists` over `field` looks at: it and those below it. What is neither indexed nor has doc values has
    /// left no trace of itself in Elasticsearch, unless it is stored.
    pub(crate) fn exists_fields(&self, field: &str) -> Vec<&'a FieldDef> {
        let mapping: &'a Mapping = self.mapping;
        let traced = |f: &&FieldDef| {
            // (a key of a flattened object is found by its terms)
            if let Some(root) = f.hidden.then(|| mapping.get(&f.source_path)).flatten() {
                return !crate::ip::disabled(root, "index");
            }
            let stored = f.extra.get("store") == Some(&J::Bool(true)) && !f.ty.is_text();
            stored || !crate::fielddata::unsearchable(f)
        };
        // (a field is there or not whatever the fields within it have; an object is there with any of its fields)
        let one = mapping.fields.contains_key(field) || mapping.is_binary(field);
        let below = mapping.matching(&format!("{field}.*"));
        let below = below.into_iter().filter(|s| !one || s.hidden || s.source_path != field);
        mapping
            .matching(field)
            .into_iter()
            .chain(below)
            .filter(traced)
            .collect()
    }

    /// Evaluate the query on a segment. `scored` — whether _score is needed (query context, not filter).
    pub fn eval(&self, q: &Q, st: &SegState, scored: bool) -> EsResult<Res> {
        let need = scored && self.scores;
        let rows = st.seg.rows;
        // (each clause may go over all of them)
        crate::util::paced(rows as usize);
        let filt = |docs: RoaringBitmap, boost: f32| -> Res {
            let scores = need.then(|| const_scores(&docs, rows, boost));
            Res { docs, scores }
        };
        if let Some(g) = self.graph_query(q)? {
            return self.eval(&g, st, scored);
        }
        if need {
            if let Some(form) = self.score_form(q)? {
                return self.eval(&form, st, scored);
            }
        }
        if let Some(f) = q.searched_field().and_then(|f| self.field(f)) {
            self.searchable(f, q)?;
            if let Some(e) = crate::sparse::refused(f, q).or_else(|| crate::aggmetric::refused(f, q)) {
                return Err(e);
            }
            if f.declared.as_deref() == Some("histogram") {
                let why = format!(
                    "[histogram] field do not support searching, use dedicated aggregations instead: [{}]",
                    f.path
                );
                let mut e = EsError::new(400, "query_shard_exception", format!("failed to create query: {why}"));
                e.extra
                    .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
                return Err(e);
            }
        }
        if let Some((docs, boost)) = self.id_query(q, st)? {
            if self.scope.is_some() {
                return Ok(filt(self.nested_ids(q, st)?, boost));
            }
            return Ok(filt(docs, boost));
        }
        if let Some(r) = self.ignored_query(q, st, need)? {
            return Ok(r);
        }
        Ok(match q {
            Q::Nested(n) => return self.eval_nested(n, st, need),
            Q::MatchAll(b) => filt(all_rows(st), *b),
            Q::IndexName { names, pattern, boost } if self.index_named(names, pattern) => filt(all_rows(st), *boost),
            Q::Sparse(s) => crate::sparse::eval(self, st, s, need)?,
            // (it was made into another query above)
            Q::Semantic(_) => return self.eval(&Q::MatchNone, st, scored),
            Q::RankFeature { field, func, boost } => self.eval_rank_feature(st, field, *func, *boost, need)?,
            Q::Runtime { field, pred, boost } => {
                let mut docs = RoaringBitmap::new();
                let mut run = field.rows(self, st)?;
                let live = (0..st.seg.rows).filter(|r| st.live(*r)).collect();
                for (n, row) in crate::scorefn::only_among(st, live).iter().enumerate() {
                    if n % 64 == 0 {
                        crate::util::in_time();
                    }
                    if pred.test(field, &run.of(row)?) {
                        docs.insert(row);
                    }
                }
                filt(docs, *boost)
            }
            Q::IndexName { .. } | Q::MatchNone => Res {
                docs: RoaringBitmap::new(),
                scores: need.then(|| vec![0.0; rows as usize]),
            },
            Q::Term { field, value, boost } => {
                let Some(f) = self.field(field) else {
                    return Ok(filt(RoaringBitmap::new(), *boost));
                };
                if f.ty.is_text() {
                    return self.text_terms(st, f, &[vec![value_text(value)]], false, *boost, need);
                }
                match &f.ty {
                    FType::Range(kind) => {
                        let docs = crate::ranges::terms_docs(st, f, kind, &[value]).map_err(|e| self.range_error(e))?;
                        return Ok(filt(docs, *boost));
                    }
                    FType::DenseVector(_) => return Err(crate::vectors::no_query(f, "term")),
                    _ => {}
                }
                let docs = self.pred(st, f, |f| term_pred(f, value))?;
                if need && scores_as_term(f) {
                    // term over keyword in query context: BM25 without norms (freq = 1, length = 1)
                    // (a version is looked up by its key)
                    let key;
                    let value = if matches!(f.ty, FType::Version) {
                        key = J::String(crate::version::key(&value_text(value)));
                        &key
                    } else {
                        value
                    };
                    let s = self.keyword_term_score(field, value, *boost)?;
                    let scores = Some(const_scores(&docs, rows, s));
                    return Ok(Res { docs, scores });
                }
                filt(docs, *boost)
            }
            Q::Terms { field, values, boost } => {
                let Some(f) = self.field(field) else {
                    return Ok(filt(RoaringBitmap::new(), *boost));
                };
                match &f.ty {
                    FType::Range(kind) => {
                        let values: Vec<&J> = values.iter().collect();
                        let docs = crate::ranges::terms_docs(st, f, kind, &values).map_err(|e| self.range_error(e))?;
                        return Ok(filt(docs, *boost));
                    }
                    FType::DenseVector(_) => return Err(crate::vectors::no_query(f, "term")),
                    _ if f.ty.is_text() => {
                        // (any of the terms, with a constant score: Lucene's `TermInSetQuery`, no clause for each)
                        let tf = st.seg.text_field(f, &self.index.analyzers)?;
                        let mut docs = RoaringBitmap::new();
                        for v in values.iter() {
                            crate::util::in_time();
                            if let Some(p) = tf.term(&value_text(v)) {
                                docs.extend(p.docs.iter().filter(|d| st.live(**d)));
                            }
                        }
                        return Ok(filt(docs, *boost));
                    }
                    _ => {}
                }
                let docs = self.pred(st, f, |f| terms_pred(f, values))?;
                filt(docs, *boost)
            }
            Q::Range {
                field,
                gt,
                gte,
                lt,
                lte,
                boost,
                date,
                relation,
            } => {
                let Some(f) = self.field(field) else {
                    return Ok(filt(RoaringBitmap::new(), *boost));
                };
                match &f.ty {
                    FType::Range(kind) => {
                        let lo = gte.as_ref().map(|v| (v, true)).or(gt.as_ref().map(|v| (v, false)));
                        let hi = lte.as_ref().map(|v| (v, true)).or(lt.as_ref().map(|v| (v, false)));
                        let docs = crate::ranges::range_docs(st, f, kind, lo, hi, *relation, date)
                            .map_err(|e| self.range_error(e))?;
                        return Ok(filt(docs, *boost));
                    }
                    FType::DenseVector(_) => return Err(crate::vectors::no_query(f, "range")),
                    // (documents with a word between the bounds, which are not analyzed)
                    t if t.is_text() => {
                        let word = |b: &Option<J>| b.as_ref().map(value_text);
                        let lo = word(gte).map(|w| (w, true)).or(word(gt).map(|w| (w, false)));
                        let hi = word(lte).map(|w| (w, true)).or(word(lt).map(|w| (w, false)));
                        if lo.is_none() && hi.is_none() {
                            let field = field.clone();
                            return self.eval(&Q::Exists { field, boost: *boost }, st, scored);
                        }
                        let tf = st.seg.text_field(f, &self.index.analyzers)?;
                        let ids = tf.terms()?.between(lo.as_ref(), hi.as_ref());
                        let mut docs = tf.docs_of(ids, rows)?;
                        if let Some(d) = &st.deletes {
                            docs -= &**d;
                        }
                        return Ok(filt(docs, *boost));
                    }
                    _ => {}
                }
                let docs = self.pred(st, f, |f| range_pred(f, gt, gte, lt, lte, date))?;
                filt(docs, *boost)
            }
            Q::Exists { field, .. } if field == crate::doccount::FIELD && crate::doccount::is_used(self.mapping) => {
                return Err(crate::doccount::refused(q).unwrap_or_else(crate::doccount::no_values))
            }
            Q::Exists { field, boost } => {
                let mut docs = RoaringBitmap::new();
                for f in self.exists_fields(field) {
                    crate::util::in_time();
                    if f.ty.is_text() {
                        let tf = st.seg.text_field(f, &self.index.analyzers)?;
                        tf.reads(crate::usage::NORMS);
                        for r in tf.present.iter() {
                            crate::util::paced(1);
                            if r < rows && st.live(r) {
                                docs.insert(r);
                            }
                        }
                    } else {
                        st.seg.reads(f.col, crate::usage::DOC_VALUES);
                        docs |= st.view().filter(&Pred::Exists(f.col)).map_err(EsError::from)?;
                    }
                }
                filt(docs, *boost)
            }
            Q::Ids(ids, boost) => {
                if self.scope.is_some() {
                    return Ok(filt(self.nested_ids(q, st)?, *boost));
                }
                let mut docs = RoaringBitmap::new();
                for id in ids {
                    crate::util::paced(16);
                    if let Some(r) = st.seg.idt.row_of(id.as_str()) {
                        if st.live(r) {
                            docs.insert(r);
                        }
                    }
                }
                let usage = &st.seg.usage;
                usage.read(crate::usage::ID, crate::usage::TERMS | crate::usage::POSTINGS);
                filt(docs, *boost)
            }
            Q::Prefix { field, value, boost } => {
                let m = crate::multiterm::TermMatcher::prefix(value, false);
                filt(self.multi_term(st, field, &m, "prefix")?, *boost)
            }
            Q::MultiTerm {
                field,
                matcher,
                name,
                boost,
            } => filt(self.multi_term(st, field, matcher, name)?, *boost),
            Q::QueryString { ast, opts } => {
                let q = self.query_string(ast, opts)?;
                return self.eval(&q, st, scored);
            }
            Q::Fuzzy {
                field,
                value,
                fuzz,
                prefix_length,
                max_expansions,
                transpositions,
                boost,
            } => self.eval_fuzzy(
                st,
                field,
                value,
                fuzz,
                *prefix_length,
                *max_expansions,
                *transpositions,
                *boost,
                need,
            )?,
            Q::Bool {
                must,
                filter,
                should,
                must_not,
                msm,
                boost,
            } => self.eval_bool(st, must, filter, should, must_not, msm.as_ref(), *boost, need)?,
            Q::ConstantScore { filter, boost } => {
                let r = self.eval(filter, st, false)?;
                filt(r.docs, *boost)
            }
            Q::DisMax { queries, tie, boost } => {
                let mut docs = RoaringBitmap::new();
                // running maximum and sum of the others per row: one clause's scores are alive at a time
                // (the arithmetic of `scoreform::best`)
                let mut acc = need.then(|| (vec![0f32; rows as usize], vec![0f64; rows as usize]));
                for q in queries {
                    let p = self.eval(q, st, true)?;
                    if let (Some((max, others)), Some(ps)) = (acc.as_mut(), p.scores.as_ref()) {
                        for d in &p.docs {
                            let d = d as usize;
                            let v = ps[d];
                            if v >= max[d] {
                                others[d] += max[d] as f64;
                                max[d] = v;
                            } else {
                                others[d] += v as f64;
                            }
                        }
                    }
                    docs |= p.docs;
                }
                let scores = acc.map(|(mut max, others)| {
                    for d in &docs {
                        let (m, s) = (max[d as usize], others[d as usize]);
                        max[d as usize] = (m as f64 + s * *tie as f64) as f32 * boost;
                    }
                    max
                });
                Res { docs, scores }
            }
            Q::Match {
                field,
                query,
                and,
                fuzz,
                prefix_length,
                max_expansions,
                transpositions,
                msm,
                boost,
                analyzer,
                ..
            } => self.eval_match(
                st,
                field,
                query,
                *and,
                fuzz,
                *prefix_length,
                *max_expansions,
                *transpositions,
                msm.as_ref(),
                *boost,
                analyzer.as_deref(),
                need,
            )?,
            Q::Synonyms { field, terms, boost } => self.eval_synonyms(st, field, terms, *boost, need)?,
            Q::MultiPhrase {
                field,
                positions,
                slop,
                boost,
            } => self.eval_multi_phrase(st, field, positions, *slop, *boost, need)?,
            Q::MatchPhrase {
                field,
                query,
                slop,
                boost,
                analyzer,
            } => self.eval_phrase(st, field, query, *slop, *boost, analyzer.as_deref(), need)?,
            Q::MatchPhrasePrefix {
                field,
                query,
                slop,
                max_expansions,
                boost,
                analyzer,
            } => self.eval_phrase_prefix(
                st,
                field,
                query,
                *slop,
                *max_expansions,
                *boost,
                analyzer.as_deref(),
                need,
            )?,
            Q::BoolPrefix {
                field,
                query,
                boost,
                more,
            } => self.eval_bool_prefix(st, field, query, *boost, more, need)?,
            Q::Tolerant {
                query,
                lenient,
                zero_terms_all,
            } => {
                if *zero_terms_all && self.analyzes_to_nothing(query)? {
                    return Ok(filt(all_rows(st), self.wordless_boost(query)));
                }
                match self.eval(query, st, scored) {
                    // a value the field cannot hold: the clause matches nothing instead of failing the request
                    Err(e)
                        if *lenient
                            && (matches!(
                                e.typ.as_str(),
                                "number_format_exception" | "parse_exception" | "illegal_argument_exception"
                            ) || (e.typ == "query_shard_exception"
                                && e.reason.starts_with("failed to create query: "))) =>
                    {
                        Res {
                            docs: RoaringBitmap::new(),
                            scores: need.then(|| vec![0.0; rows as usize]),
                        }
                    }
                    other => other?,
                }
            }
            Q::MultiMatch {
                fields,
                query,
                typ,
                and,
                fuzz,
                prefix_length,
                tie,
                boost,
                more,
            } => {
                let mut resolved = self.multi_match_resolve(fields, query);
                let unindexed = |f: &str| {
                    self.field(f)
                        .is_some_and(|f| f.ty.is_text() && crate::ip::disabled(f, "index"))
                };
                if typ == "combined_fields" && resolved.iter().any(|(f, _)| unindexed(f)) {
                    resolved = resolved
                        .iter()
                        .filter(|(f, _)| !unindexed(f))
                        .cloned()
                        .collect::<Vec<_>>()
                        .into();
                }
                if resolved.is_empty() {
                    return Ok(Res {
                        docs: RoaringBitmap::new(),
                        scores: need.then(|| vec![0.0; rows as usize]),
                    });
                }
                if let Some(q) = self.cross_groups(q)? {
                    return self.eval(&q, st, scored);
                }
                if typ == "cross_fields" || typ == "combined_fields" {
                    // term-centric: every term may be found in any of the fields
                    let first = resolved
                        .iter()
                        .filter_map(|(f, _)| self.field(f))
                        .find(|f| f.ty.is_text());
                    let terms: Vec<String> = match first {
                        Some(f) => self.search_analyzer(f, more.analyzer.as_deref())?.terms(query),
                        None => vec![query.clone()],
                    };
                    // (a text without words, "the" or "!!!", is found nowhere: a `bool` without clauses would be found everywhere)
                    if terms.is_empty() {
                        return Ok(filt(RoaringBitmap::new(), 0.0));
                    }
                    // (a clause for every word in every field)
                    limits::check_clauses(terms.len().saturating_mul(resolved.len()))?;
                    if words_least(more.msm.as_ref(), *and, terms.len())? > terms.len() as i64 {
                        return Ok(filt(RoaringBitmap::new(), 0.0));
                    }
                    if typ == "cross_fields" && need {
                        if let Some(r) = self.cross_fields_blended(st, &resolved, &terms, *tie, *boost, *and, more)? {
                            return Ok(r);
                        }
                    }
                    let size = std::mem::size_of::<Q>() + 64;
                    let clauses = terms.len().saturating_mul(resolved.len());
                    crate::memgov::take(clauses.saturating_mul(size), "multi_match");
                    let per_term: Vec<Q> = terms
                        .iter()
                        .map(|t| Q::DisMax {
                            queries: resolved
                                .iter()
                                .map(|(f, b)| Q::Term {
                                    field: f.clone(),
                                    value: J::String(t.clone()),
                                    boost: *b,
                                })
                                .collect(),
                            // combined_fields adds up the fields; cross_fields takes the best one
                            tie: if typ == "combined_fields" { 1.0 } else { *tie },
                            boost: 1.0,
                        })
                        .collect();
                    let q = if *and {
                        Q::Bool {
                            must: per_term,
                            filter: vec![],
                            should: vec![],
                            must_not: vec![],
                            msm: None,
                            boost: *boost,
                        }
                    } else {
                        Q::Bool {
                            must: vec![],
                            filter: vec![],
                            should: per_term,
                            must_not: vec![],
                            msm: more.msm.clone(),
                            boost: *boost,
                        }
                    };
                    return self.eval(&q, st, scored);
                }
                let q = self.multi_match_fields(&resolved, query, typ, *and, fuzz, *prefix_length, *tie, *boost, more);
                self.eval(&q, st, scored)?
            }
            Q::GeoBox {
                field,
                top,
                left,
                bottom,
                right,
                ignore_unmapped,
                boost,
            } => {
                let f = self.geo_field(field, *ignore_unmapped)?;
                let mut docs = RoaringBitmap::new();
                if let Some(f) = f {
                    match f.ty {
                        FType::GeoPoint => {
                            let pts = crate::index::GeoPts::open(&st.seg, f.col)?;
                            for r in 0..rows {
                                if r % 1024 == 0 {
                                    crate::util::paced(1024);
                                }
                                if st.live(r)
                                    && pts.any(r, |lat, lon| {
                                        crate::geo::point_in_box(lat, lon, *top, *left, *bottom, *right)
                                    })
                                {
                                    docs.insert(r);
                                }
                            }
                        }
                        FType::GeoShape => {
                            let shapes = st.seg.shapes.get(&f.path).cloned();
                            if let Some(sh) = shapes {
                                for r in 0..rows {
                                    if r % 1024 == 0 {
                                        crate::util::paced(1024);
                                    }
                                    if st.live(r) {
                                        if let Some(Some(rings)) = sh.get(r as usize) {
                                            if crate::geo::shape_intersects_box(rings, *top, *left, *bottom, *right) {
                                                docs.insert(r);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        _ => {
                            return Err(EsError::new(
                                400,
                                "query_shard_exception",
                                format!(
                                    "Field [{field}] is of unsupported type [{}] for [geo_bounding_box] query",
                                    f.ty.name()
                                ),
                            ))
                        }
                    }
                }
                filt(docs, *boost)
            }
            Q::Named { query, .. } => return self.eval(query, st, scored),
            Q::Knn(knn) => crate::vectors::eval_knn(self, knn, st, need)?,
            Q::KnnDocs(docs) => crate::vectors::eval_docs(docs, st, need),
            Q::Boosting {
                positive,
                negative,
                negative_boost,
                boost,
            } => crate::scorefn::eval_boosting(self, positive, negative, *negative_boost, *boost, st, need)?,
            Q::TermsSet {
                field,
                terms,
                required,
                boost,
            } => crate::scorefn::eval_terms_set(self, field, terms, required, *boost, st, need)?,
            Q::FunctionScore(fs) => crate::scorefn::eval_function_score(self, fs, st, need)?,
            Q::ScriptScore {
                query,
                script,
                min_score,
                boost,
            } => crate::scorefn::eval_script_score(self, query, script, *min_score, *boost, st, need)?,
            Q::Eql(f) => filt(f.eval(self, st)?, 1.0),
            Q::Script { script, boost } => filt(crate::scorefn::eval_script_filter(self, script, st)?, *boost),
            Q::DistanceFeature {
                field,
                origin,
                pivot,
                boost,
            } => crate::scorefn::eval_distance_feature(self, field, origin, pivot, *boost, st, need)?,
            Q::Listed(l) => crate::scorefn::eval_listed(self, l, st, need)?,
            Q::Pinned { ids, organic, boost } => crate::scorefn::eval_pinned(self, ids, organic, *boost, st, need)?,
            Q::MoreLikeThis(m) => {
                let q = self.expand_once(Arc::as_ptr(m) as usize, || m.expand(self))?;
                return self.eval(&q, st, scored);
            }
            Q::Positional(p, boost) => crate::spans::eval(self, p, *boost, st, need)?,
            Q::GeoDistance {
                field,
                lat,
                lon,
                meters,
                plane,
                ignore_unmapped,
                boost,
            } => {
                let mut docs = RoaringBitmap::new();
                match self.geo_field(field, *ignore_unmapped)? {
                    None => {}
                    Some(f) if matches!(f.ty, FType::GeoPoint) => {
                        let pts = crate::index::GeoPts::open(&st.seg, f.col)?;
                        // points outside the latitude band of the circle are rejected without trigonometry
                        let band = crate::geo::circle_band(*meters);
                        let near = |y: f64, x: f64| {
                            if (y - lat).abs() > band {
                                return false;
                            }
                            match *plane {
                                true => crate::geo::plane_m(*lat, *lon, y, x) <= *meters,
                                false => crate::geo::in_circle(*lat, *lon, *meters, y, x),
                            }
                        };
                        for r in 0..rows {
                            if r % 1024 == 0 {
                                crate::util::paced(1024);
                            }
                            if st.live(r) && pts.any(r, near) {
                                docs.insert(r);
                            }
                        }
                    }
                    Some(f) => {
                        return Err(EsError::new(
                            400,
                            "query_shard_exception",
                            format!(
                                "Field [{field}] is of unsupported type [{}] for [geo_distance] query",
                                f.ty.name()
                            ),
                        ))
                    }
                }
                filt(docs, *boost)
            }
            Q::GeoGrid {
                field,
                cell,
                ignore_unmapped,
                boost,
            } => {
                let shard_error = |why: String| EsError::new(400, "query_shard_exception", why);
                let mut docs = RoaringBitmap::new();
                match self.geo_field(field, *ignore_unmapped)? {
                    None => {}
                    Some(f) if matches!(f.ty, FType::GeoPoint) => {
                        let rect = cell.encoded().map_err(|why| {
                            let mut e = shard_error(format!("failed to create query: {why}"));
                            e.extra = vec![(
                                "caused_by".into(),
                                serde_json::json!({"type": "illegal_argument_exception", "reason": why}),
                            )];
                            e
                        })?;
                        let pts = crate::index::GeoPts::open(&st.seg, f.col)?;
                        if let crate::geo::GridCell::Hex(h) = cell {
                            docs = crate::geo::hex_docs(*h, &pts, rows, |r| st.live(r));
                        } else {
                            for r in 0..rows {
                                if r % 1024 == 0 {
                                    crate::util::paced(1024);
                                }
                                if st.live(r) && pts.any(r, |lat, lon| crate::geo::GridCell::holds(&rect, lat, lon)) {
                                    docs.insert(r);
                                }
                            }
                        }
                    }
                    Some(f) if matches!(f.ty, FType::GeoShape) => {
                        // a shape is in every cell it intersects
                        let cell_rings = cell.rings().map_err(|why| {
                            let mut e = shard_error(format!("failed to create query: {why}"));
                            e.extra = vec![(
                                "caused_by".into(),
                                serde_json::json!({"type": "illegal_argument_exception", "reason": why}),
                            )];
                            e
                        })?;
                        let qb = crate::geo::bbox(&cell_rings);
                        if let Some(sh) = st.seg.shapes.get(&f.path) {
                            for r in 0..rows {
                                if r % 1024 == 0 {
                                    crate::util::paced(1024);
                                }
                                if let (true, Some(Some(x))) = (st.live(r), sh.get(r as usize)) {
                                    if crate::geo::shapes_intersect(x, &cell_rings, qb) {
                                        docs.insert(r);
                                    }
                                }
                            }
                        }
                    }
                    Some(f) => {
                        return Err(shard_error(format!(
                            "Field [{field}] is of unsupported type [{}] for [geo_grid] query",
                            f.ty.name()
                        )))
                    }
                }
                filt(docs, *boost)
            }
            Q::GeoCircle {
                field,
                lat,
                lon,
                meters,
                relation,
                ignore_unmapped,
                boost,
            } => {
                let mut docs = RoaringBitmap::new();
                match self.mapped_for(field, *ignore_unmapped, "shape")? {
                    None => {}
                    Some(f) if matches!(f.ty, FType::GeoPoint) => {
                        // a point in the circle intersects it and is within it; no point contains a circle
                        let pts = crate::index::GeoPts::open(&st.seg, f.col)?;
                        let band = crate::geo::circle_band(*meters);
                        let inside = |y: f64, x: f64| {
                            (y - lat).abs() <= band && crate::geo::in_circle(*lat, *lon, *meters, y, x)
                        };
                        for r in 0..rows {
                            if r % 1024 == 0 {
                                crate::util::paced(1024);
                            }
                            if !st.live(r) || pts.first(r).is_none() {
                                continue;
                            }
                            // (several points: all lie within the circle, or some intersect it, or none does)
                            let hit = match relation.as_str() {
                                "contains" => false,
                                "disjoint" => !pts.any(r, inside),
                                "within" => pts.all(r, inside),
                                _ => pts.any(r, inside),
                            };
                            if hit {
                                docs.insert(r);
                            }
                        }
                    }
                    Some(f) => {
                        return Err(EsError::new(
                            400,
                            "query_shard_exception",
                            format!(
                                "a [circle] in a [geo_shape] query is supported on geo_point fields only by this \
                                 server; [{field}] is of type [{}]",
                                f.ty.name()
                            ),
                        ))
                    }
                }
                filt(docs, *boost)
            }
            Q::GeoShape {
                field,
                rings,
                relation,
                ignore_unmapped,
                boost,
            } => {
                let mut docs = RoaringBitmap::new();
                let Some(f) = self.shape_field(field, *ignore_unmapped, rings, relation)? else {
                    return Ok(filt(docs, *boost));
                };
                let bounds: Vec<_> = rings
                    .iter()
                    .map(|p| crate::geo::bbox(std::slice::from_ref(p)))
                    .collect();
                // per document: does its geometry relate to the query shape (before `disjoint` inverts it)
                let disjoint = relation == "disjoint";
                let outline = rings.outline();
                match f.ty {
                    FType::GeoPoint => {
                        // a point intersects a shape when it lies in it, and is then within it too; a point
                        // contains only the query that is this very point
                        // (several points: within when all are in the shape, intersecting when some is)
                        let pts = crate::index::GeoPts::open(&st.seg, f.col)?;
                        let query_point = rings.point();
                        let in_shape = |lat: f64, lon: f64| {
                            let (lat, lon) = crate::geo::quantize(lat, lon);
                            outline.holds(lat, lon)
                        };
                        for r in 0..rows {
                            if r % 1024 == 0 {
                                crate::util::paced(1024);
                            }
                            if !st.live(r) || pts.first(r).is_none() {
                                continue;
                            }
                            let hit = match relation.as_str() {
                                "contains" => pts.any(r, |lat, lon| {
                                    query_point.is_some_and(|p| p == crate::geo::quantize(lat, lon))
                                }),
                                "within" => pts.all(r, in_shape),
                                _ => pts.any(r, in_shape),
                            };
                            if hit != disjoint {
                                docs.insert(r);
                            }
                        }
                    }
                    FType::GeoShape => {
                        if let Some(sh) = st.seg.shapes.get(&f.path) {
                            for r in 0..rows {
                                if r % 1024 == 0 {
                                    crate::util::paced(1024);
                                }
                                if !st.live(r) {
                                    continue;
                                }
                                crate::util::paced(16);
                                if let Some(Some(x)) = sh.get(r as usize) {
                                    let hit = match relation.as_str() {
                                        "within" => crate::geo::shape_within_of(x, rings, Some(outline), true),
                                        "contains" => crate::geo::shape_within(rings, x, false),
                                        _ => crate::geo::shapes_intersect_of(x, rings, &bounds, outline),
                                    };
                                    if hit != disjoint {
                                        docs.insert(r);
                                    }
                                }
                            }
                        }
                    }
                    _ => {
                        return Err(EsError::new(
                            400,
                            "query_shard_exception",
                            format!(
                                "Field [{field}] is of unsupported type [{}] for [geo_shape] query",
                                f.ty.name()
                            ),
                        ))
                    }
                }
                filt(docs, *boost)
            }
        })
    }

    /// Whether a range field found by the field pattern `pattern` of a `multi_match` is searched: always
    /// when it is named, and by a pattern when the query text is a value of its type.
    #[cold]
    #[inline(never)]
    fn range_in_fields(&self, f: &FieldDef, pattern: &str, text: &str) -> bool {
        let FType::Range(kind) = &f.ty else { return false };
        !pattern.contains('*')
            || crate::datemath::DateOpts::new(None, None).is_ok_and(|date| crate::ranges::fits(f, kind, text, &date))
    }

    /// A date that cannot be read fails the shard, as in Elasticsearch.
    #[cold]
    fn range_error(&self, e: EsError) -> EsError {
        if e.typ == "parse_exception" {
            EsError::shard_failure(e, &self.index.name)
        } else {
            e
        }
    }

    /// Rows of a segment in which the field has a value the predicate built by `mk` accepts.
    fn pred(
        &self,
        st: &SegState,
        f: &FieldDef,
        mk: impl Fn(&FieldDef) -> EsResult<Option<Pred>>,
    ) -> EsResult<RoaringBitmap> {
        match mk(f)? {
            Some(p) => {
                // (the scan of the core takes both zeros for one value)
                if matches!(p, Pred::Or(_)) || of_zero(&p) {
                    let all = 0..st.seg.rows;
                    if let Some(leaf) = crate::exec::ColLeaf::new(st, Some(Arc::new(p.clone())), None, "terms")? {
                        let mut docs = leaf.window(all)?;
                        if let Some(d) = &st.deletes {
                            docs -= &**d;
                        }
                        return Ok(docs);
                    }
                }
                st.seg.reads(f.col, crate::usage::DOC_VALUES);
                let mut docs = st.view().filter(&p).map_err(EsError::from)?;
                // a multi-valued field matches when any of its values does: the column holds one value per
                // row, the rest are checked here (only for segments that have such rows)
                if let Some(m) = st.seg.multi.get(&f.col) {
                    let dv = st.seg.dv(f.col)?;
                    let dict: &[Arc<str>] = match &*dv {
                        crate::index::Dv::K { dict, .. } => dict,
                        _ => &[],
                    };
                    let mut extra = m.matching(&p, dict);
                    if let Some(d) = &st.deletes {
                        extra -= &**d;
                    }
                    docs |= extra;
                }
                Ok(docs)
            }
            None => Ok(RoaringBitmap::new()),
        }
    }

    /// Queries over the `_ignored` metafield, answered from the segment's map of the fields each document
    /// had ignored. `term` / `match` score as Lucene does on that field: BM25 without norms (the length of
    /// a document is 1, the average length the number of entries per document that has any), statistics
    /// over the shard; `terms`, `exists` and `prefix` score their boost. `None` — not about `_ignored`.
    #[cold]
    fn ignored_query(&self, q: &Q, st: &SegState, need: bool) -> EsResult<Option<Res>> {
        const IGNORED: &str = "_ignored";
        let rows = st.seg.rows;
        let select = |keep: &dyn Fn(&str) -> bool| {
            let mut docs = RoaringBitmap::new();
            for (row, fields) in st.seg.ignored.iter() {
                if st.live(*row) && fields.iter().any(|f| keep(f)) {
                    docs.insert(*row);
                }
            }
            docs
        };
        let constant = |docs: RoaringBitmap, boost: f32| Res {
            scores: need.then(|| const_scores(&docs, rows, boost)),
            docs,
        };
        let scored = |term: String, boost: f32| -> EsResult<Res> {
            let docs = select(&|f| f == term);
            let score = || -> EsResult<Vec<f32>> {
                // (over the shard: counted once, not in each segment)
                let count = || {
                    let mut all = Expansion::default();
                    for s in self.stat_segments().iter() {
                        crate::util::paced(s.seg.ignored.len());
                        for fields in s.seg.ignored.values() {
                            all.doc_count += 1;
                            all.values += fields.len() as u64;
                            all.df += u64::from(fields.iter().any(|f| **f == *term));
                        }
                    }
                    Ok(all)
                };
                let all = self.expansion(format!("ignored\u{1}{term}"), count)?;
                let (n_docs, df, entries) = (all.doc_count, all.df, all.values);
                let idf = (1.0 + (n_docs as f64 - df as f64 + 0.5) / (df as f64 + 0.5)).ln() as f32;
                let avgdl = (entries as f32 / n_docs.max(1) as f32).max(f32::MIN_POSITIVE);
                let tf = 1.0 / (1.0 + 1.2 * (1.0 - 0.75 + 0.75 / avgdl));
                Ok(const_scores(&docs, rows, boost * 2.2 * idf * tf))
            };
            let scores = need.then(score).transpose()?;
            Ok(Res { docs, scores })
        };
        Ok(Some(match q {
            Q::Term { field, value, boost } if field == IGNORED => scored(value_text(value), *boost)?,
            Q::Match {
                field, query, boost, ..
            } if field == IGNORED => scored(query.clone(), *boost)?,
            Q::Terms { field, values, boost } if field == IGNORED => {
                let wanted: std::collections::HashSet<String> = values.iter().map(value_text).collect();
                constant(select(&|f| wanted.contains(f)), *boost)
            }
            Q::Exists { field, boost } if field == IGNORED => constant(select(&|_| true), *boost),
            Q::MultiTerm {
                field, matcher, boost, ..
            } if field == IGNORED => constant(select(&|f| matcher.is_match(f)), *boost),
            Q::Range {
                field,
                gt,
                gte,
                lt,
                lte,
                boost,
                ..
            } if field == IGNORED => {
                let [gt, gte, lt, lte] = [gt, gte, lt, lte].map(|b| b.as_ref().map(value_text));
                let within = |f: &str| {
                    gt.as_ref().is_none_or(|b| f > b.as_str())
                        && gte.as_ref().is_none_or(|b| f >= b.as_str())
                        && lt.as_ref().is_none_or(|b| f < b.as_str())
                        && lte.as_ref().is_none_or(|b| f <= b.as_str())
                };
                constant(select(&within), *boost)
            }
            Q::Prefix { field, value, boost } if field == IGNORED => {
                constant(select(&|f| f.starts_with(value.as_str())), *boost)
            }
            _ => return Ok(None),
        }))
    }

    /// Queries over the `_id` metafield, answered from the segment's id map (no column is involved).
    /// As in ES: term/terms/match are exact lookups, exists matches everything, prefix walks the ids,
    /// and range is rejected. Returns `None` for queries that do not address `_id`.
    fn id_query(&self, q: &Q, st: &SegState) -> EsResult<Option<(RoaringBitmap, f32)>> {
        const ID: &str = "_id";
        let lookup = |ids: &mut dyn Iterator<Item = String>| {
            let mut docs = RoaringBitmap::new();
            for id in ids {
                if let Some(r) = st.seg.idt.row_of(id.as_str()) {
                    if st.live(r) {
                        docs.insert(r);
                    }
                }
            }
            docs
        };
        Ok(match q {
            Q::Term { field, value, boost } if field == ID => {
                Some((lookup(&mut std::iter::once(value_text(value))), *boost))
            }
            Q::Terms { field, values, boost } if field == ID => {
                Some((lookup(&mut values.iter().map(value_text)), *boost))
            }
            Q::Match {
                field, query, boost, ..
            }
            | Q::MatchPhrase {
                field, query, boost, ..
            } if field == ID => Some((lookup(&mut std::iter::once(query.clone())), *boost)),
            Q::Exists { field, boost } if field == ID => Some((all_rows(st), *boost)),
            Q::Prefix { field, value, boost } if field == ID => {
                let docs = RoaringBitmap::from_sorted_iter(
                    st.seg
                        .idt
                        .all_ids()?
                        .iter()
                        .enumerate()
                        .filter(|(r, id)| id.starts_with(value.as_str()) && st.live(*r as u32))
                        .map(|(r, _)| r as u32),
                )
                .unwrap_or_default();
                Some((docs, *boost))
            }
            Q::Range { field, .. } if field == ID => {
                return Err(EsError::illegal(
                    "Field [_id] of type [_id] does not support range queries",
                ))
            }
            _ => None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_bool(
        &self,
        st: &SegState,
        must: &[Q],
        filter: &[Q],
        should: &[Q],
        must_not: &[Q],
        msm: Option<&J>,
        boost: f32,
        need: bool,
    ) -> EsResult<Res> {
        let rows = st.seg.rows;
        let mut docs: Option<RoaringBitmap> = None;
        let sums = |any: bool| -> Option<Vec<f64>> { (need && any).then(|| vec![0f64; rows as usize]) };
        // (required and optional clauses are added up apart: `scoreform::both`)
        let mut scores = sums(!must.is_empty() || should.is_empty());
        let mut optional = sums(!should.is_empty());
        let and = |docs: &mut Option<RoaringBitmap>, b: &RoaringBitmap| match docs {
            Some(d) => *d &= b,
            None => *docs = Some(b.clone()),
        };
        // selective filters first, then range over fractional fields — only over the already selected rows
        // (from the cached column, without unpacking all blocks)
        let is_frange =
            |q: &Q| matches!(q, Q::Range { field, .. } if self.field(field).is_some_and(|f| f.ty.is_float()));
        // (scripts run last, on what the others left)
        let scripted = |q: &&Q| q.has_script();
        for q in filter.iter().filter(|q| !is_frange(q) && !scripted(q)) {
            let r = self.eval(q, st, false)?;
            and(&mut docs, &r.docs);
        }
        for q in filter.iter().filter(|q| is_frange(q)) {
            if let (
                Some(d),
                Q::Range {
                    field,
                    gt,
                    gte,
                    lt,
                    lte,
                    ..
                },
            ) = (docs.as_ref(), q)
            {
                if d.len() * 4 < rows as u64 {
                    // (a multi-valued column takes the general path: any of the row's values may match)
                    if let Some(f) = self.field(field).filter(|f| !st.seg.multi.contains_key(&f.col)) {
                        let date = query_dates()?;
                        let pred = range_pred(f, gt, gte, lt, lte, &date)?;
                        let side = |b: &Option<rdb_engine::scan::Bound>| {
                            b.as_ref().and_then(|b| Some((b.value.as_f64()?, b.inclusive)))
                        };
                        let Some(Pred::Range { lo, hi, .. }) = &pred else {
                            docs = Some(RoaringBitmap::new());
                            continue;
                        };
                        let key = rdb_engine::segbuild::f64_key;
                        let (lo, hi) = (side(lo), side(hi));
                        let (lo, hi) = (lo.map(|(b, at)| (key(b), at)), hi.map(|(b, at)| (key(b), at)));
                        let dv = st.seg.dv(f.col)?;
                        let keep =
                            RoaringBitmap::from_sorted_iter(d.iter().filter(|&r| match dv.f64(r as usize).map(key) {
                                Some(x) => {
                                    lo.is_none_or(|(b, at)| x > b || (at && x == b))
                                        && hi.is_none_or(|(b, at)| x < b || (at && x == b))
                                }
                                None => false,
                            }))
                            .unwrap_or_default();
                        docs = Some(keep);
                        continue;
                    }
                }
            }
            let r = self.eval(q, st, false)?;
            and(&mut docs, &r.docs);
        }
        // clause scores go straight into the accumulator (must first, then should, in request order);
        // only the row sets of the optional clauses are kept, never one score vector per clause
        let add = |scores: &mut Option<Vec<f64>>, r: &Res| {
            if let (Some(s), Some(rs)) = (scores.as_mut(), r.scores.as_ref()) {
                for d in &r.docs {
                    s[d as usize] += rs[d as usize] as f64;
                }
            }
        };
        let left = |docs: &Option<RoaringBitmap>, q: &Q, scored: bool| match docs {
            Some(d) if scripted(&q) => crate::scorefn::among(st, d, || self.eval(q, st, scored)),
            _ => self.eval(q, st, scored),
        };
        for q in must.iter().filter(|q| !scripted(q)) {
            let r = self.eval(q, st, need)?;
            and(&mut docs, &r.docs);
            add(&mut scores, &r);
        }
        for q in filter.iter().filter(scripted) {
            let r = left(&docs, q, false)?;
            and(&mut docs, &r.docs);
        }
        for q in must.iter().filter(scripted) {
            let r = left(&docs, q, need)?;
            and(&mut docs, &r.docs);
            add(&mut scores, &r);
        }
        let required = !must.is_empty() || !filter.is_empty();
        let mut should_res: Vec<RoaringBitmap> = Vec::with_capacity(should.len());
        for q in should {
            let r = left(&docs, q, need)?;
            add(&mut optional, &r);
            should_res.push(r.docs);
        }
        let min_should = crate::scoreform::least(msm, should.len(), required)?;
        if !should_res.is_empty() && min_should > 0 {
            let ok = at_least(&should_res, min_should, rows)?;
            and(&mut docs, &ok);
        } else if min_should > 0 {
            docs = Some(RoaringBitmap::new());
        }
        let mut docs = docs.unwrap_or_else(|| all_rows(st));
        for q in must_not.iter().filter(|q| !scripted(q)) {
            docs -= &self.eval(q, st, false)?.docs;
        }
        for q in must_not.iter().filter(scripted) {
            let r = crate::scorefn::among(st, &docs, || self.eval(q, st, false))?;
            docs -= &r.docs;
        }
        if let Some(d) = &st.deletes {
            docs -= &**d;
        }
        let scores = match (scores, optional) {
            (Some(m), Some(s)) => Some(
                m.into_iter()
                    .zip(s)
                    .map(|(m, s)| crate::scoreform::both(m, s) * boost)
                    .collect(),
            ),
            (m, s) => m.or(s).map(|s| s.into_iter().map(|x| (x as f32) * boost).collect()),
        };
        Ok(Res { docs, scores })
    }

    /// BM25 of a keyword term (freq = 1, no norms). Statistics cover the whole shard, deleted rows included
    /// (as in Lucene until a merge), and are cached per request: with the dictionary code of the value known,
    /// one segment costs a pass over its u32 codes instead of a string comparison per row.
    /// The score every document a query matches gets, when it is one and the same for all of them (before
    /// the boost of an index): what `eval` puts in every row of its scores.
    pub fn uniform_score(&self, q: &Q) -> EsResult<Option<f32>> {
        Ok(match q {
            Q::MatchAll(b) => Some(*b),
            Q::ConstantScore { boost, .. } => Some(*boost),
            // a term over a keyword scores as BM25 without norms: the same for every document
            Q::Term { field, value, boost } if self.scope.is_none() && !field.starts_with('_') => {
                match self.field(field) {
                    Some(f) if scores_as_term(f) && !matches!(f.ty, FType::Version) && !f.is_opaque() => {
                        Some(self.keyword_term_score(field, value, *boost)?)
                    }
                    _ => None,
                }
            }
            _ => None,
        })
    }

    fn keyword_term_score(&self, field: &str, value: &J, boost: f32) -> EsResult<f32> {
        self.keyword_term_score_with(field, value, boost, &|f, v| self.local_keyword_term_stats(f, v))
    }

    /// [`ShardCtx::keyword_term_score`] with the shard-local statistics computed by `local` (which must give
    /// exactly what `local_keyword_term_stats` gives; the executor reads them from value indexes).
    pub(crate) fn keyword_term_score_with(
        &self,
        field: &str,
        value: &J,
        boost: f32,
        local: &dyn Fn(&FieldDef, &str) -> EsResult<(u64, u64, u64)>,
    ) -> EsResult<f32> {
        let Some(f) = self.field(field) else { return Ok(0.0) };
        // (a key of a flattened object is as the object)
        let root = f.hidden.then(|| self.field(&f.source_path)).flatten();
        if crate::text::Rule::of(root.unwrap_or(f)).flat {
            return Ok(boost);
        }
        // (the terms of the field went through its normalizer)
        let v = f.normalize(&value_text(value)).into_owned();
        let key = (f.col, Box::<str>::from(v.as_str()));
        let cached = self.kw_stats.lock().ok().and_then(|m| m.get(&key).copied());
        let (df, dc, values) = match cached {
            Some(s) => s,
            None => {
                let s = self.keyword_term_stats(f, &v, local)?;
                if let Ok(mut m) = self.kw_stats.lock() {
                    m.insert(key, s);
                }
                s
            }
        };
        // a keyword has no norms (every document counts as one term long), but the average length is that
        // of the field: its values per document
        let plain = crate::percolate::is_live(&self.index.name);
        Ok(Bm25::score_once(boost, idf(df, dc), dc, values, plain, 1.0, 1))
    }

    fn keyword_term_stats(
        &self,
        f: &FieldDef,
        v: &str,
        local: &dyn Fn(&FieldDef, &str) -> EsResult<(u64, u64, u64)>,
    ) -> EsResult<(u64, u64, u64)> {
        if let Some(x) = self.dfs_stats.as_ref().and_then(|d| d.keywords.get(&f.path)?.get(v)) {
            return Ok(*x);
        }
        let mut x = local(f, v)?;
        // the keys of a flattened object are one field, whose values are the keys with their values
        let root = f.hidden.then(|| self.field(&f.source_path)).flatten();
        if let Some(root) = root.filter(|r| r.declared.as_deref() == Some("flattened")) {
            (x.1, x.2) = self.flattened_stats(root)?;
        }
        if let Some(c) = &self.dfs_collect {
            if let Ok(mut c) = c.lock() {
                c.keywords.entry(f.path.clone()).or_default().insert(v.to_string(), x);
            }
        }
        Ok(x)
    }

    /// The documents that have the flattened object, and how many values its keys have in all of them.
    fn flattened_stats(&self, root: &FieldDef) -> EsResult<(u64, u64)> {
        let (mut docs, mut values) = (0, 0);
        let below = format!("{}.", root.path);
        for st in self.stat_segments_of(root).iter() {
            let of = |col: u32| -> EsResult<u64> {
                let n = st.seg.view(&None).filter(&Pred::Exists(col)).map_err(EsError::from)?;
                Ok(n.len())
            };
            let made = crate::index::STRUCTS.get_or_build((st.seg.reader.file_id(), 24, root.col), || {
                let mut n = (of(root.col)?, 0u64);
                let keys = self.mapping.fields.range(below.clone()..);
                for (_, k) in keys.take_while(|(k, _)| k.starts_with(&below)) {
                    if k.hidden && k.source_path == root.path {
                        n.1 += of(k.col)?;
                        if let Some(m) = st.seg.multi.get(&k.col) {
                            n.1 += m.iter().map(|(_, r)| r.len() as u64).sum::<u64>();
                        }
                    }
                }
                Ok((n, 32))
            })?;
            docs += made.0;
            values += made.1;
        }
        Ok((docs, values))
    }

    pub(crate) fn local_keyword_term_stats(&self, f: &FieldDef, v: &str) -> EsResult<(u64, u64, u64)> {
        use crate::index::Dv;
        let (mut df, mut dc, mut more) = (0u64, 0u64, 0u64);
        for st in self.stat_segments_of(f).iter() {
            if matches!(f.ty, FType::Boolean) {
                let all = st.seg.view(&None);
                let has = Pred::Eq(f.col, Value::I64(i64::from(v == "true")));
                let mut with = all.filter(&has).map_err(EsError::from)?;
                if let Some(m) = st.seg.multi.get(&f.col) {
                    with |= m.matching(&has, &[]);
                    more += m.iter().map(|(_, r)| r.len() as u64).sum::<u64>();
                }
                df += with.len();
                dc += all.filter(&Pred::Exists(f.col)).map_err(EsError::from)?.len();
                continue;
            }
            let dv = st.seg.dv(f.col)?;
            let Dv::K { dict, .. } = &*dv else { continue };
            // the dictionary is sorted: a binary search, not a scan
            let code = dict
                .binary_search_by(|s| s.as_bytes().cmp(v.as_bytes()))
                .ok()
                .map(|c| c as u32);
            // documents holding the term among their further values count too
            if let Some(m) = st.seg.multi.get(&f.col) {
                if let crate::index::MvVals::K(mv) = m.vals() {
                    more += mv.len() as u64;
                    if let Some(code) = code {
                        df += m.iter().filter(|(_, r)| mv.slice(r.clone()).any(|c| c == code)).count() as u64;
                    }
                }
            }
            if let Some(counts) = st.seg.code_counts(f.col)? {
                dc += counts.1;
                if let Some(code) = code {
                    df += counts.0.get(code as usize).copied().unwrap_or(0) as u64;
                }
            }
        }
        Ok((df, dc, dc + more))
    }

    /// Search analyzer for a field.
    pub(crate) fn search_analyzer(
        &self,
        f: &FieldDef,
        explicit: Option<&str>,
    ) -> EsResult<Arc<crate::analysis::Analyzer>> {
        if let Some(a) = explicit {
            return self.index.analyzers.get(a);
        }
        self.index.analyzers.get(analyzer_name(f))
    }

    /// The analyzer of a phrase: that for quoted texts, if the field has one.
    pub(crate) fn phrase_analyzer(
        &self,
        f: &FieldDef,
        explicit: Option<&str>,
    ) -> EsResult<Arc<crate::analysis::Analyzer>> {
        let quoted = f.extra.get("search_quote_analyzer").and_then(J::as_str);
        self.search_analyzer(f, explicit.or(quoted))
    }

    /// The words of a phrase and the field they are looked for in: `index_phrases` keeps the pairs of words of a text in
    /// a field of its own, where a phrase without gaps is searched.
    pub(crate) fn phrase_words<'f>(
        &'f self,
        f: &'f FieldDef,
        an: &crate::analysis::Analyzer,
        query: &str,
        slop: u32,
    ) -> (&'f FieldDef, Vec<crate::analysis::Token>) {
        let toks = an.analyze(query);
        if f.shingle != 0 && f.shingle != 255 {
            return (f, crate::text::shingle_for(f.shingle, toks));
        }
        let whole = slop == 0 && toks.len() > 1 && toks.windows(2).all(|w| w[1].pos == w[0].pos + 1);
        if whole && matches!(f.ty, FType::SearchAsYouType { .. }) {
            let size = most_words(f).min(toks.len());
            if let Some(p) = self.mapping.get(&format!("{}._{size}gram", f.path)) {
                return (p, crate::text::shingle_for(size as u8, toks));
            }
        }
        let pairs = (whole && f.extra.get("index_phrases") == Some(&J::Bool(true)))
            .then(|| self.mapping.get(&format!("{}{}", f.path, crate::mapping::PAIRS)))
            .flatten();
        match pairs {
            Some(p) => (p, crate::text::shingle_for(2, toks)),
            None => (f, toks),
        }
    }

    /// The beginning of a phrase in a `search_as_you_type`: a term of its field of prefixes, if it is short enough.
    pub(crate) fn phrase_start<'f>(
        &'f self,
        f: &FieldDef,
        toks: &[crate::analysis::Token],
        slop: u32,
    ) -> Option<(&'f FieldDef, String)> {
        let whole = slop == 0 && toks.len() > 1 && toks.windows(2).all(|w| w[1].pos == w[0].pos + 1);
        if !whole || !matches!(f.ty, FType::SearchAsYouType { .. }) || toks.len() > most_words(f).min(3) {
            // (the field of prefixes has those of three words)
            return None;
        }
        let words: Vec<&str> = toks.iter().map(|t| t.term.as_str()).collect();
        let start = words.join(" ");
        let of = self.mapping.get(&format!("{}._index_prefix", f.path))?;
        (start.chars().count() <= 20).then_some((of, start))
    }

    /// Field statistics per shard: (doc_count, sum_ttf).
    /// BM25 term scorer from shard statistics (as in term_res).
    pub(crate) fn term_sim(&self, f: &FieldDef, term: &str, boost: f32) -> EsResult<Bm25> {
        let (dc, ttf) = self.field_stats(f)?;
        Ok(self.bm25(f, boost, idf(self.doc_freq(f, term)?, dc), dc, ttf))
    }

    pub(crate) fn field_stats(&self, f: &FieldDef) -> EsResult<(u64, u64)> {
        if let Some(v) = self.dfs_stats.as_ref().and_then(|d| d.fields.get(&f.path)) {
            return Ok(*v);
        }
        let v = self.local_field_stats(f)?;
        if let Some(c) = &self.dfs_collect {
            if let Ok(mut c) = c.lock() {
                c.fields.insert(f.path.clone(), v);
            }
        }
        Ok(v)
    }

    /// `st.seg.text_field(f, ..)`, kept for the rest of the request.
    pub(crate) fn seg_text_field(&self, st: &SegState, f: &FieldDef) -> EsResult<Arc<TextField>> {
        let key = (st.seg.reader.file_id(), f.col);
        if let Some(tf) = self.text_fields.lock().ok().and_then(|m| m.get(&key).cloned()) {
            return Ok(tf);
        }
        let tf = st.seg.text_field(f, &self.index.analyzers)?;
        if let Ok(mut m) = self.text_fields.lock() {
            m.insert(key, tf.clone());
        }
        Ok(tf)
    }

    fn local_field_stats(&self, f: &FieldDef) -> EsResult<(u64, u64)> {
        let (mut dc, mut ttf) = (0, 0);
        let freqs = crate::text::Rule::of(f).freqs;
        for st in self.stat_segments_of(f).iter() {
            let tf = self.seg_text_field(st, f)?;
            dc += tf.doc_count;
            // (where frequencies are left out each term of a document counts once)
            ttf += match freqs {
                true => tf.sum_ttf,
                false => tf.sum_df()?,
            };
        }
        Ok((dc, ttf))
    }

    pub(crate) fn doc_freq(&self, f: &FieldDef, term: &str) -> EsResult<u64> {
        self.doc_freq_keep(f, term, None)
    }

    /// [`ShardCtx::doc_freq`]; when the frequency is counted from the segments here, `keep` receives each
    /// statistics segment's dictionary entry of the term by the segment's file id (the scorers bind to the same
    /// entries instead of looking the term up again).
    pub(crate) fn doc_freq_keep(
        &self,
        f: &FieldDef,
        term: &str,
        keep: Option<&mut Vec<(u64, Option<crate::textfmt::TermInfo>)>>,
    ) -> EsResult<u64> {
        if let Some(v) = self.dfs_stats.as_ref().and_then(|d| d.terms.get(&f.path)?.get(term)) {
            return Ok(*v);
        }
        let v = self.local_doc_freq(f, term, keep)?;
        if let Some(c) = &self.dfs_collect {
            if let Ok(mut c) = c.lock() {
                c.terms.entry(f.path.clone()).or_default().insert(term.to_string(), v);
            }
        }
        Ok(v)
    }

    fn local_doc_freq(
        &self,
        f: &FieldDef,
        term: &str,
        mut keep: Option<&mut Vec<(u64, Option<crate::textfmt::TermInfo>)>>,
    ) -> EsResult<u64> {
        let mut df = 0;
        for st in self.stat_segments_of(f).iter() {
            let tf = self.seg_text_field(st, f)?;
            let ti = tf.term_info(term)?;
            df += ti.map_or(0, |x| x.df as u64);
            if let Some(k) = keep.as_deref_mut() {
                k.push((st.seg.reader.file_id(), ti));
            }
        }
        Ok(df)
    }

    /// Disjunction/conjunction of query "segments". Each segment is a set of alternatives (term sequences):
    /// one alternative of a single term — TermQuery, several single-word ones — SynonymQuery,
    /// multi-word ones — phrases (like Lucene's QueryBuilder for a synonym graph).
    fn text_terms(
        &self,
        st: &SegState,
        f: &FieldDef,
        segments: &[Vec<String>],
        and: bool,
        boost: f32,
        need: bool,
    ) -> EsResult<Res> {
        let alts: Vec<Vec<Vec<String>>> = segments
            .iter()
            .map(|s| s.iter().map(|t| vec![t.clone()]).collect())
            .collect();
        self.text_graph(st, f, &alts, and, None, boost, need)
    }

    #[allow(clippy::too_many_arguments)]
    fn text_graph(
        &self,
        st: &SegState,
        f: &FieldDef,
        segs: &[Vec<Vec<String>>],
        and: bool,
        msm: Option<&J>,
        boost: f32,
        need: bool,
    ) -> EsResult<Res> {
        let rows = st.seg.rows;
        // every alternative of every position is a clause (TermQuery / SynonymQuery member / phrase)
        limits::check_clauses(segs.iter().map(|alts| alts.len()).sum())?;
        let tf = st.seg.text_field(f, &self.index.analyzers)?;
        let (dc, ttf) = if need { self.field_stats(f)? } else { (0, 0) };
        let mut parts = Combiner::new(rows, need);
        for alts in segs {
            let res = if alts.len() == 1 && alts[0].len() == 1 {
                self.term_res(st, &tf, f, &alts[0][0], boost, dc, ttf, need)?
            } else if alts.iter().all(|a| a.len() == 1) {
                self.synonym_res(st, &tf, f, alts, boost, dc, ttf, need)?
            } else {
                let mut docs = RoaringBitmap::new();
                let mut sc = need.then(|| vec![0f64; rows as usize]);
                for a in alts {
                    crate::util::paced(rows as usize);
                    let r = if a.len() == 1 {
                        self.term_res(st, &tf, f, &a[0], boost, dc, ttf, need)?
                    } else {
                        self.phrase_res(
                            st,
                            &tf,
                            f,
                            a,
                            &(0..a.len() as u32).collect::<Vec<_>>(),
                            0,
                            boost,
                            dc,
                            ttf,
                            need,
                        )?
                    };
                    docs |= &r.docs;
                    if let (Some(s), Some(rs)) = (sc.as_mut(), r.scores.as_ref()) {
                        for d in &r.docs {
                            s[d as usize] += rs[d as usize] as f64;
                        }
                    }
                }
                Res {
                    docs,
                    scores: sc.map(|s| s.into_iter().map(|x| x as f32).collect()),
                }
            };
            parts.push(res);
        }
        parts.finish(and, msm)
    }

    #[allow(clippy::too_many_arguments)]
    fn term_res(
        &self,
        st: &SegState,
        tf: &TextField,
        f: &FieldDef,
        term: &str,
        boost: f32,
        dc: u64,
        ttf: u64,
        need: bool,
    ) -> EsResult<Res> {
        let rows = st.seg.rows;
        let mut docs = RoaringBitmap::new();
        let mut scores = need.then(|| vec![0f32; rows as usize]);
        if let Some(p) = tf.term(term) {
            let sim = if need {
                Some(self.bm25(f, boost, idf(self.doc_freq(f, term)?, dc), dc, ttf))
            } else {
                None
            };
            // postings are sorted: the map is built in a single pass
            docs = postings_bitmap(&p.docs, rows);
            if let Some(dead) = st.deletes.as_deref() {
                docs -= dead;
            }
            if let (Some(s), Some(sim)) = (scores.as_mut(), sim.as_ref()) {
                tf.reads(crate::usage::NORMS);
                for (i, &d) in p.docs.iter().enumerate() {
                    s[d as usize] = sim.score(p.freqs[i] as f32, tf.norms[d as usize]);
                }
            }
        }
        Ok(Res { docs, scores })
    }

    /// SynonymQuery: one pseudo-term — frequencies are summed, df = maximum, ttf = sum.
    #[allow(clippy::too_many_arguments)]
    fn synonym_res(
        &self,
        st: &SegState,
        tf: &TextField,
        f: &FieldDef,
        alts: &[Vec<String>],
        boost: f32,
        dc: u64,
        ttf: u64,
        need: bool,
    ) -> EsResult<Res> {
        let rows = st.seg.rows;
        let mut freq: HashMap<u32, u32> = HashMap::new();
        let mut df = 0u64;
        for a in alts {
            if need {
                df = df.max(self.doc_freq(f, &a[0])?);
            }
            if let Some(p) = tf.term(&a[0]) {
                for (i, &d) in p.docs.iter().enumerate() {
                    if st.live(d) {
                        *freq.entry(d).or_default() += p.freqs[i];
                    }
                }
            }
        }
        let docs: RoaringBitmap = freq.keys().copied().collect();
        let scores = need.then(|| {
            tf.reads(crate::usage::NORMS);
            let sim = self.bm25(f, boost, idf(df, dc), dc, ttf);
            let mut s = vec![0f32; rows as usize];
            for (d, fr) in &freq {
                s[*d as usize] = sim.score(*fr as f32, tf.norms[*d as usize]);
            }
            s
        });
        Ok(Res { docs, scores })
    }

    /// Phrase: terms with positions (offsets within the phrase), slop.
    #[allow(clippy::too_many_arguments)]
    fn phrase_res(
        &self,
        st: &SegState,
        tf: &TextField,
        f: &FieldDef,
        terms: &[String],
        offs: &[u32],
        slop: u32,
        boost: f32,
        dc: u64,
        ttf: u64,
        need: bool,
    ) -> EsResult<Res> {
        let rows = st.seg.rows;
        let mut lists = Vec::new();
        for t in terms {
            match tf.term(t) {
                Some(p) => lists.push(p),
                None => {
                    return Ok(Res {
                        docs: RoaringBitmap::new(),
                        scores: need.then(|| vec![0.0; rows as usize]),
                    })
                }
            }
        }
        let words: Vec<&[String]> = terms.iter().map(std::slice::from_ref).collect();
        self.phrase_lists(st, tf, f, &lists, offs, &words, slop, boost, dc, ttf, need, || {
            let mut sum_idf = 0f64;
            for t in terms {
                sum_idf += idf(self.doc_freq(f, t)?, dc) as f64;
            }
            Ok(sum_idf)
        })
    }

    /// Phrase matching over postings lists, one per position (`offs` — the positions relative to the first).
    /// `words` — the terms at each position.
    /// `sum_idf` — the idf of the phrase: the sum over its terms, computed only when scores are needed.
    #[allow(clippy::too_many_arguments)]
    fn phrase_lists<T: Eq + std::hash::Hash>(
        &self,
        st: &SegState,
        tf: &TextField,
        f: &FieldDef,
        lists: &[&crate::text::Postings],
        offs: &[u32],
        words: &[&[T]],
        slop: u32,
        boost: f32,
        dc: u64,
        ttf: u64,
        need: bool,
        sum_idf: impl FnOnce() -> EsResult<f64>,
    ) -> EsResult<Res> {
        let rows = st.seg.rows;
        let repeats = if slop > 0 {
            Repeats::of(words)
        } else {
            Repeats::default()
        };
        // (each list once, however often its word is in the phrase, with the tokens the phrase needs of it at least)
        let mut known: HashMap<&[T], usize> = HashMap::new();
        let list_of: Vec<usize> = words
            .iter()
            .map(|w| {
                let next = known.len();
                *known.entry(w).or_insert(next)
            })
            .collect();
        let mut places: Vec<(usize, u32)> = list_of.iter().copied().zip(offs.iter().copied()).collect();
        places.sort_unstable();
        places.dedup();
        let mut distinct: Vec<(&crate::text::Postings, usize)> = Vec::with_capacity(known.len());
        for (k, l) in list_of.iter().enumerate() {
            if *l == distinct.len() {
                distinct.push((lists[k], 0));
            }
        }
        places.iter().for_each(|(l, _)| distinct[*l].1 += 1);
        let lists = distinct;
        let mut pace = crate::util::Pace::default();
        // intersection of documents
        let mut idx = vec![0usize; lists.len()];
        let mut docs = RoaringBitmap::new();
        let mut freqs: Vec<(u32, f32)> = Vec::new();
        tf.reads(crate::usage::POSITIONS | crate::usage::PROXIMITY);
        'outer: loop {
            pace.step(lists.len());
            let mut target = 0u32;
            for (k, (l, _)) in lists.iter().enumerate() {
                if idx[k] >= l.docs.len() {
                    break 'outer;
                }
                target = target.max(l.docs[idx[k]]);
            }
            let mut all = true;
            for (k, (l, _)) in lists.iter().enumerate() {
                while idx[k] < l.docs.len() && l.docs[idx[k]] < target {
                    idx[k] += 1;
                }
                if idx[k] >= l.docs.len() {
                    break 'outer;
                }
                if l.docs[idx[k]] != target {
                    all = false;
                }
            }
            if !all {
                continue;
            }
            let enough = |(k, (l, n)): (usize, &(&crate::text::Postings, usize))| l.positions_of(idx[k]).len() >= *n;
            if st.live(target) && lists.iter().enumerate().all(enough) {
                pace.step(list_of.len());
                let pos: Vec<&[u32]> = list_of.iter().map(|l| lists[*l].0.positions_of(idx[*l])).collect();
                let fr = phrase_freq(&pos, offs, slop, &repeats);
                if fr > 0.0 {
                    docs.insert(target);
                    freqs.push((target, fr));
                }
            }
            for i in idx.iter_mut() {
                *i += 1;
            }
        }
        let scores = if need {
            tf.reads(crate::usage::NORMS);
            let sim = self.bm25(f, boost, sum_idf()? as f32, dc, ttf);
            let mut s = vec![0f32; rows as usize];
            for (d, fr) in &freqs {
                s[*d as usize] = sim.score(*fr, tf.norms[*d as usize]);
            }
            Some(s)
        } else {
            None
        };
        Ok(Res { docs, scores })
    }

    /// Query graph: text analysis with synonym extraction (if the analyzer has a synonym filter).
    pub(crate) fn query_graph(&self, shingle: u8, an: &crate::analysis::Analyzer, text: &str) -> Vec<Vec<Vec<String>>> {
        if shingle != 0 && shingle != 255 {
            let made = crate::text::shingle_for(shingle, an.analyze(text));
            return made.into_iter().map(|t| vec![vec![t.term]]).collect();
        }
        use crate::analysis::Filter;
        if let Some(Filter::Synonyms(syn)) = an.filters.last() {
            let mut base = an.clone();
            base.filters.pop();
            let terms = base.terms(text);
            let mut out = Vec::new();
            let mut i = 0;
            while i < terms.len() {
                match syn.at_start(&terms[i..]) {
                    Some((len, g)) => {
                        out.push(syn.groups[g].clone());
                        i += len;
                    }
                    None => {
                        out.push(vec![vec![terms[i].clone()]]);
                        i += 1;
                    }
                }
            }
            return out;
        }
        an.terms(text).into_iter().map(|t| vec![vec![t]]).collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_match(
        &self,
        st: &SegState,
        field: &str,
        query: &str,
        and: bool,
        fuzz: &Fuzz,
        prefix_length: usize,
        max_exp: usize,
        transpositions: bool,
        msm: Option<&J>,
        boost: f32,
        analyzer: Option<&str>,
        need: bool,
    ) -> EsResult<Res> {
        let rows = st.seg.rows;
        let none = || Res {
            docs: RoaringBitmap::new(),
            scores: need.then(|| vec![0.0; rows as usize]),
        };
        let Some(f) = self.field(field) else { return Ok(none()) };
        if !f.ty.is_text() {
            // match over keyword/number — a term query
            if matches!(f.ty, FType::Keyword { .. }) && !matches!(fuzz, Fuzz::None | Fuzz::Fixed(0)) {
                let value = f.normalize(query);
                return self.eval_fuzzy(
                    st,
                    field,
                    &value,
                    fuzz,
                    prefix_length,
                    max_exp,
                    transpositions,
                    boost,
                    need,
                );
            }
            if !matches!(fuzz, Fuzz::None | Fuzz::Fixed(0)) {
                return Err(no_text_query(
                    f,
                    field,
                    "failed to create query: Can only use fuzzy queries on keyword and text fields",
                ));
            }
            if f.ty.is_keyword_column()
                || f.ty.is_numeric()
                || matches!(f.ty, FType::Date { .. } | FType::Boolean | FType::Range(_))
            {
                return self.eval(
                    &Q::Term {
                        field: field.into(),
                        value: J::String(query.into()),
                        boost,
                    },
                    st,
                    need,
                );
            }
            if matches!(f.ty, FType::DenseVector(_)) {
                return Err(crate::vectors::no_query(f, "match"));
            }
            return Ok(none());
        }
        let an = self.search_analyzer(f, analyzer)?;
        if matches!(fuzz, Fuzz::None | Fuzz::Fixed(0)) {
            let graph = self.query_graph(f.shingle, &an, query);
            if graph.is_empty() {
                return Ok(none());
            }
            return self.text_graph(st, f, &graph, and, msm, boost, need);
        }
        // fuzzy search: each single term → FuzzyQuery (TopTermsBlendedFreqScoringRewrite);
        // graph positions with synonyms are built as without fuzziness (multi-word synonyms — phrases, as in ES)
        let graph = self.query_graph(f.shingle, &an, query);
        if graph.is_empty() {
            return Ok(none());
        }
        limits::check_clauses(graph.iter().map(|alts| alts.len()).sum())?;
        let tf = st.seg.text_field(f, &self.index.analyzers)?;
        let (dc, ttf) = if need { self.field_stats(f)? } else { (0, 0) };
        let mut parts = Combiner::new(rows, need);
        for seg in &graph {
            if !(seg.len() == 1 && seg[0].len() == 1) {
                parts.push(self.text_graph(st, f, std::slice::from_ref(seg), false, None, boost, need)?);
                continue;
            }
            let t = &seg[0][0];
            let exp = self.fuzzy_expansion(f, t, fuzz_edits(fuzz, t), prefix_length, max_exp, transpositions, need)?;
            parts.push(self.blended_res(st, &tf, f, &exp, boost, dc, ttf, need));
        }
        parts.finish(and, msm)
    }

    /// The last word of a `match_phrase_prefix` expanded: the first `max_exp` distinct terms of the field with the
    /// prefix, in dictionary order across the segments (with the sum of their idf when `need`).
    pub(crate) fn prefix_expansion(
        &self,
        f: &FieldDef,
        prefix: &str,
        max_exp: usize,
        need: bool,
        dc: u64,
    ) -> EsResult<Arc<Expansion>> {
        let key = format!("pp\u{1}{}\u{1}{}\u{1}{max_exp}\u{1}{need}", f.col, prefix);
        self.expansion(key, || {
            let mut tfs = Vec::with_capacity(self.snap.segs.len());
            for s in &self.snap.segs {
                tfs.push(s.seg.text_field(f, &self.index.analyzers)?);
            }
            let mut terms: Vec<String> = Vec::new();
            for t in &tfs {
                let paced = t.prefix(prefix).take(max_exp).inspect(|_| crate::util::paced(1));
                terms.extend(paced.map(|(_, s)| s));
            }
            terms.sort_unstable();
            terms.dedup();
            terms.truncate(max_exp);
            let mut sum_idf = 0f64;
            if need {
                for t in &terms {
                    // (from the dictionaries: the postings are not read)
                    sum_idf += idf(self.doc_freq(f, t)?, dc) as f64;
                }
            }
            Ok(Expansion {
                terms: terms.into_iter().map(|t| (t, 1.0)).collect(),
                df: 0,
                sum_idf,
                doc_count: 0,
                values: 0,
                entries: HashMap::new(),
            })
        })
    }

    /// A `cross_fields` `multi_match` over text fields of one analyzer, scored as Elasticsearch's blended term
    /// query: each word is a `dis_max` over the fields, its document frequency in each field raised towards the
    /// largest one (the field where it is most frequent keeps that, each less frequent one gets one more than the
    /// one before, at most the documents with the field). `None` for other fields.
    #[allow(clippy::too_many_arguments)]
    fn cross_fields_blended(
        &self,
        st: &SegState,
        resolved: &[(String, f32)],
        terms: &[String],
        tie: f32,
        boost: f32,
        and: bool,
        more: &MultiMatchMore,
    ) -> EsResult<Option<Res>> {
        let fields: Vec<(&FieldDef, f32)> = resolved
            .iter()
            .filter_map(|(f, b)| self.field(f).map(|f| (f, *b)))
            .collect();
        if fields.len() != resolved.len() || fields.len() < 2 || fields.iter().any(|(f, _)| !f.ty.is_text()) {
            return Ok(None);
        }
        let rows = st.seg.rows;
        let stats: Vec<(u64, u64)> = fields
            .iter()
            .map(|(f, _)| self.field_stats(f))
            .collect::<EsResult<_>>()?;
        let tfs: Vec<Arc<TextField>> = fields
            .iter()
            .map(|(f, _)| self.seg_text_field(st, f))
            .collect::<EsResult<_>>()?;
        let mut parts = Combiner::new(rows, true);
        for t in terms {
            crate::util::in_time();
            let dfs: Vec<u64> = fields
                .iter()
                .map(|(f, _)| self.doc_freq(f, t))
                .collect::<EsResult<_>>()?;
            let blended = blend_dfs(&dfs, &stats);
            let mut docs = RoaringBitmap::new();
            let mut per_field: Vec<Vec<f32>> = Vec::with_capacity(fields.len());
            for (i, (f, b)) in fields.iter().enumerate() {
                crate::memgov::check_room(rows as usize * 12, "<scores>")?;
                let (dc, ttf) = stats[i];
                let exp = Expansion {
                    terms: vec![(t.clone(), 1.0)],
                    df: blended[i],
                    sum_idf: 0.0,
                    doc_count: 0,
                    values: 0,
                    entries: HashMap::new(),
                };
                let r = self.blended_res(st, &tfs[i], f, &exp, boost * b, dc, ttf, true);
                docs |= &r.docs;
                per_field.push(r.scores.unwrap_or_else(|| vec![0.0; rows as usize]));
            }
            let mut scores = vec![0f32; rows as usize];
            for d in &docs {
                let d = d as usize;
                scores[d] = crate::scoreform::best(per_field.iter().map(|s| s[d]), tie);
            }
            parts.push(Res {
                docs,
                scores: Some(scores),
            });
        }
        Ok(Some(parts.finish(and, more.msm.as_ref())?))
    }

    /// The words of a `cross_fields` query are looked up across the fields that make the same words of a text: those of
    /// each analyzer are a query of their own, and so are the fields of values, which take the whole text. None: there is
    /// one such group of text fields.
    pub(crate) fn cross_groups(&self, q: &Q) -> EsResult<Option<Arc<Q>>> {
        let Q::MultiMatch {
            fields,
            query,
            typ,
            and,
            fuzz,
            prefix_length,
            tie,
            boost,
            more,
        } = q
        else {
            return Ok(None);
        };
        if typ != "cross_fields" {
            return Ok(None);
        }
        let resolved = self.multi_match_resolve(fields, query);
        let mut texts: Vec<(String, Vec<(String, f32)>)> = Vec::new();
        let mut values: Vec<Q> = Vec::new();
        for (path, b) in resolved.iter() {
            crate::util::in_time();
            let Some(f) = self.field(path) else { continue };
            let analyzer = match (&more.analyzer, &f.ty) {
                (_, t) if !t.is_text() => {
                    let term = Q::Match {
                        field: path.clone(),
                        query: query.clone(),
                        and: false,
                        fuzz: Fuzz::None,
                        prefix_length: 0,
                        max_expansions: 50,
                        transpositions: true,
                        msm: None,
                        boost: *b,
                        analyzer: None,
                        split_synonyms: false,
                    };
                    values.push(match more.lenient {
                        true => Q::Tolerant {
                            query: Box::new(term),
                            lenient: true,
                            zero_terms_all: false,
                        },
                        false => term,
                    });
                    continue;
                }
                (Some(a), _) => a.clone(),
                _ => analyzer_name(f).to_string(),
            };
            match texts.iter_mut().find(|t| t.0 == analyzer) {
                Some(t) => t.1.push((path.clone(), *b)),
                None => texts.push((analyzer, vec![(path.clone(), *b)])),
            }
        }
        if texts.len() + usize::from(!values.is_empty()) < 2 && values.is_empty() {
            return Ok(None);
        }
        // (kept with the boost 1: one clause may be asked for with several, by itself and in a `bool` with a boost)
        let one = self.expand_once(Arc::as_ptr(more) as usize, || {
            let mut queries: Vec<Q> = texts
                .into_iter()
                .map(|(_, fields)| Q::MultiMatch {
                    fields: Arc::new(fields),
                    query: query.clone(),
                    typ: typ.clone(),
                    and: *and,
                    fuzz: fuzz.clone(),
                    prefix_length: *prefix_length,
                    tie: *tie,
                    boost: 1.0,
                    more: Arc::new((**more).clone()),
                })
                .collect();
            if !values.is_empty() {
                queries.push(Q::DisMax {
                    queries: values,
                    tie: *tie,
                    boost: 1.0,
                });
            }
            Ok(Q::DisMax {
                queries,
                tie: *tie,
                boost: 1.0,
            })
        })?;
        Ok(Some(match &*one {
            Q::DisMax { queries, tie, .. } if *boost != 1.0 => Arc::new(Q::DisMax {
                queries: queries.clone(),
                tie: *tie,
                boost: *boost,
            }),
            _ => one,
        }))
    }

    /// The fields a `multi_match` searches, with their boosts: the patterns resolved in the mapping.
    fn multi_match_resolve(&self, fields: &Fields, query: &str) -> Fields {
        let fields = self.named_fields(fields);
        self.fields_once(fields, Asked::Any, || self.multi_match_find(fields, None))
            .or_else(|| {
                let of = || self.multi_match_find(fields, Some(query));
                self.fields_once(fields, Asked::For(query.into()), of)
            })
            .unwrap_or_default()
    }

    /// None: without the text of the query it cannot be told.
    fn multi_match_find(&self, fields: &[(String, f32)], query: Option<&str>) -> Option<Vec<(String, f32)>> {
        let mut resolved: Vec<(String, f32)> = Vec::new();
        let mut known: std::collections::HashMap<String, usize> = Default::default();
        // (named by several patterns: once, with the boosts multiplied)
        let mut add = |path: &str, boost: f32| match known.get(path) {
            Some(&i) => {
                resolved[i].1 *= boost;
                if let Err(e) = valid_boost(resolved[i].1, path) {
                    crate::memgov::raise(e);
                }
            }
            None => {
                known.insert(path.to_string(), resolved.len());
                resolved.push((path.to_string(), boost));
            }
        };
        for (f, b) in fields {
            crate::util::in_time();
            for d in self.mapping.matching(f) {
                let in_range = match d.ty {
                    FType::Range(_) if d.shingle == 0 => self.range_in_fields(d, f, query?),
                    _ => false,
                };
                let hidden = d.ty.is_text() && crate::ip::disabled(d, "index");
                if (hidden || crate::semantic::is_semantic(d)) && f.contains('*') {
                    continue;
                }
                if d.shingle == 0
                    && (d.ty.is_text()
                        || d.ty.is_keyword_column()
                        || d.ty.is_numeric()
                        || matches!(d.ty, FType::Date { .. } | FType::Boolean)
                        || in_range
                        // (a vector field that is named is searched, and refuses)
                        || (matches!(d.ty, FType::DenseVector(_)) && !f.contains('*')))
                {
                    add(&d.path, *b);
                } else if d.shingle != 0 && !f.contains('*') {
                    // an internal subfield is searched only when it is named
                    add(&d.path, *b);
                }
            }
        }
        // (every field has a clause with the text of the query)
        if resolved.len() > limits::MAX_CLAUSE_COUNT {
            crate::memgov::raise(EsError::illegal(format!(
                "field expansion matches too many fields, limit: {}, got: {}",
                limits::MAX_CLAUSE_COUNT,
                resolved.len()
            )));
        }
        Some(resolved)
    }

    /// A field-centric `multi_match` (every type but `cross_fields` and `combined_fields`) over the fields it
    /// resolves to: a `bool` of `should` clauses (`most_fields`, `bool_prefix`) or a `dis_max` of them, one clause
    /// per field. `None`: another type, or no field (nothing matches).
    pub(crate) fn multi_match_expand(&self, q: &Q) -> Option<Q> {
        let Q::MultiMatch {
            fields,
            query,
            typ,
            and,
            fuzz,
            prefix_length,
            tie,
            boost,
            more,
        } = q
        else {
            return None;
        };
        if typ == "cross_fields" || typ == "combined_fields" {
            return None;
        }
        let resolved = self.multi_match_resolve(fields, query);
        if resolved.is_empty() {
            return None;
        }
        Some(self.multi_match_fields(&resolved, query, typ, *and, fuzz, *prefix_length, *tie, *boost, more))
    }

    /// [`ShardCtx::multi_match_expand`] over resolved fields.
    #[allow(clippy::too_many_arguments)]
    fn multi_match_fields(
        &self,
        resolved: &[(String, f32)],
        query: &str,
        typ: &str,
        and: bool,
        fuzz: &Fuzz,
        prefix_length: usize,
        tie: f32,
        boost: f32,
        more: &MultiMatchMore,
    ) -> Q {
        crate::memgov::take(resolved.len().saturating_mul(query.len()), "multi_match");
        let clause = |f: String, b: f32| match typ {
            "bool_prefix" => Q::BoolPrefix {
                field: f,
                query: query.to_string(),
                boost: b,
                more: Arc::new(crate::scoreform::PrefixMore {
                    analyzer: more.analyzer.clone(),
                    and,
                    msm: more.msm.clone(),
                    fuzz: fuzz.clone(),
                    prefix_length,
                    max_expansions: more.max_expansions,
                    transpositions: more.transpositions,
                }),
            },
            "phrase" => Q::MatchPhrase {
                field: f,
                query: query.to_string(),
                slop: more.slop,
                boost: b,
                analyzer: more.analyzer.clone(),
            },
            "phrase_prefix" => Q::MatchPhrasePrefix {
                field: f,
                query: query.to_string(),
                slop: more.slop,
                max_expansions: more.max_expansions,
                boost: b,
                analyzer: more.analyzer.clone(),
            },
            _ => Q::Match {
                field: f,
                query: query.to_string(),
                and,
                fuzz: fuzz.clone(),
                prefix_length,
                max_expansions: more.max_expansions,
                transpositions: more.transpositions,
                msm: more.msm.clone(),
                boost: b,
                analyzer: more.analyzer.clone(),
                split_synonyms: more.split_synonyms,
            },
        };
        let parts: Vec<Q> = resolved
            .iter()
            .map(|(f, b)| {
                let fails = |f: &FieldDef| !f.ty.is_text() || crate::ip::disabled(f, "index");
                let values = more.lenient && self.field(f).is_some_and(fails);
                (f.clone(), *b, values)
            })
            .map(|(f, b, values)| {
                let q = clause(f, b);
                match values {
                    true => Q::Tolerant {
                        query: Box::new(q),
                        lenient: true,
                        zero_terms_all: false,
                    },
                    false => q,
                }
            })
            .collect();
        if tie == 1.0 && matches!(typ, "most_fields" | "bool_prefix") {
            Q::Bool {
                must: vec![],
                filter: vec![],
                should: parts,
                must_not: vec![],
                msm: None,
                boost,
            }
        } else {
            Q::DisMax {
                queries: parts,
                tie,
                boost,
            }
        }
    }

    /// Whether the text of a full-text query has no terms after analysis (only stop words, punctuation).
    /// The score of every document where a query has no words and `zero_terms_query` is `all`.
    pub(crate) fn wordless_boost(&self, q: &Q) -> f32 {
        match q {
            Q::Match { boost, .. } | Q::MatchPhrase { boost, .. } | Q::MatchPhrasePrefix { boost, .. } => *boost,
            Q::MultiMatch {
                fields,
                query,
                typ,
                tie,
                boost,
                ..
            } if typ != "combined_fields" => {
                // (each text field finds every document with its own boost)
                let resolved = self.multi_match_resolve(fields, query);
                let own = resolved
                    .iter()
                    .filter(|(f, _)| self.field(f).is_some_and(|f| f.ty.is_text()));
                let (sum, most) = own.fold((0f32, 0f32), |(sum, most), (_, b)| (sum + b, most.max(*b)));
                boost * (most + tie * (sum - most))
            }
            Q::MultiMatch { boost, .. } => *boost,
            Q::Named { query, .. } => self.wordless_boost(query),
            _ => 1.0,
        }
    }

    pub(crate) fn analyzes_to_nothing(&self, q: &Q) -> EsResult<bool> {
        let empty = |field: &str, text: &str, analyzer: Option<&str>| -> EsResult<bool> {
            match self.field(field).filter(|f| f.ty.is_text()) {
                Some(f) => Ok(self.search_analyzer(f, analyzer)?.terms(text).is_empty()),
                None => Ok(false),
            }
        };
        match q {
            Q::Match {
                field, query, analyzer, ..
            }
            | Q::MatchPhrase {
                field, query, analyzer, ..
            }
            | Q::MatchPhrasePrefix {
                field, query, analyzer, ..
            } => empty(field, query, analyzer.as_deref()),
            Q::MultiMatch {
                fields, query, more, ..
            } => {
                let key = (Arc::as_ptr(fields) as usize, query.clone());
                let known = |m: &HashMap<_, (_, bool)>| m.get(&key).map(|x| x.1);
                if let Some(is) = known(&self.named.wordless.lock().unwrap_or_else(|p| p.into_inner())) {
                    return Ok(is);
                }
                let texts = self.multi_match_texts(fields);
                // (fields of one analyzer make the same words)
                let mut asked = std::collections::HashSet::new();
                let mut is = !texts.is_empty();
                for (f, _) in texts.iter() {
                    crate::util::in_time();
                    let name = match &more.analyzer {
                        Some(a) => a.clone(),
                        None => self.field(f).map(|f| analyzer_name(f).to_string()).unwrap_or_default(),
                    };
                    if asked.insert(name) && !empty(f, query, more.analyzer.as_deref())? {
                        is = false;
                        break;
                    }
                }
                let mut m = self.named.wordless.lock().unwrap_or_else(|p| p.into_inner());
                m.insert(key, (fields.clone(), is));
                Ok(is)
            }
            Q::Named { query, .. } => self.analyzes_to_nothing(query),
            _ => Ok(false),
        }
    }

    /// A query that stands for other queries on this shard (by the address of its definition): expanded
    /// once per request, evaluated on every segment.
    pub(crate) fn expand_once(&self, key: usize, build: impl FnOnce() -> EsResult<Q>) -> EsResult<Arc<Q>> {
        if let Some(q) = self.expanded.lock().ok().and_then(|m| m.get(&key).cloned()) {
            return Ok(q);
        }
        let q = build()?;
        let mut clauses = 0usize;
        check_limits(&q, 0, &mut clauses)?;
        let q = Arc::new(q);
        if let Ok(mut m) = self.expanded.lock() {
            m.insert(key, q.clone());
        }
        Ok(q)
    }

    /// Documents of the shard that hold a keyword value.
    pub(crate) fn keyword_doc_freq(&self, f: &FieldDef, value: &str) -> EsResult<u64> {
        Ok(self
            .keyword_term_stats(f, value, &|f, v| self.local_keyword_term_stats(f, v))?
            .0)
    }
    /// Refuses a query that no index of the field can answer.
    fn searchable(&self, f: &FieldDef, q: &Q) -> EsResult<()> {
        if f.path == crate::doccount::FIELD {
            return crate::doccount::refused(q).map_or(Ok(()), Err);
        }
        if let Some(e) = crate::semantic::refused(f, q) {
            return Err(e);
        }
        let phrase = match q {
            Q::MatchPhrase { query, analyzer, .. } | Q::MatchPhrasePrefix { query, analyzer, .. } => {
                Some((query, analyzer))
            }
            Q::MultiMatch { query, typ, more, .. } if typ.starts_with("phrase") => Some((query, &more.analyzer)),
            _ => None,
        };
        if let Some((query, analyzer)) = phrase.filter(|_| f.ty.is_text() && !has_positions(f)) {
            let analyzer = analyzer.as_deref().filter(|a| self.index.analyzers.get(a).is_ok());
            if self
                .phrase_words(f, &*self.phrase_analyzer(f, analyzer)?, query, 1)
                .1
                .len()
                > 1
            {
                return Err(EsError::illegal(format!(
                    "field:[{}] was indexed without position data; cannot run PhraseQuery",
                    f.path
                )));
            }
        }
        match q {
            q if matches!(f.ty, FType::GeoPoint | FType::GeoShape) && geometry(f, q).is_err() => geometry(f, q),
            q if f.ty.is_text() && crate::ip::disabled(f, "index") => {
                let more = match q {
                    Q::Fuzzy { .. } | Q::Range { .. } => "",
                    Q::Match { fuzz, .. } if !matches!(fuzz, Fuzz::None | Fuzz::Fixed(0)) => "",
                    // (a single word: what no term of the field begins with)
                    Q::MatchPhrasePrefix { .. } => return Ok(()),
                    _ => " nor has doc values",
                };
                Err(unmade(format!(
                    "Cannot search on field [{}] since it is not indexed{more}.",
                    f.path
                )))
            }
            // (a range field says so where it is searched, and nothing is asked of a field by no terms)
            q if crate::fielddata::unsearchable(f)
                && !f.ty.is_text()
                && !matches!(f.ty, FType::Range(_))
                && !matches!(q, Q::Terms { values, .. } if values.is_empty()) =>
            {
                Err(unmade(format!(
                    "Cannot search on field [{}] since it is not indexed nor has doc values.",
                    f.path
                )))
            }
            _ if !f.hidden && self.mapping.flattened.contains(&f.path) && crate::ip::disabled(f, "index") => Err(
                unmade(format!("Cannot search on field [{}] since it is not indexed.", f.path)),
            ),
            _ => Ok(()),
        }
    }

    /// Refuses more values of a `terms` query than `index.max_terms_count` says, and regular expressions longer than
    /// `index.max_regex_length`.
    fn check_size(&self, q: &Q) -> EsResult<()> {
        if let Q::Terms { field, values, .. } = q {
            let (n, most) = (values.len(), crate::nested::most_terms(&self.index.settings));
            if n as u64 > most && (field == "_id" || self.field(field).is_some()) {
                return Err(EsError::illegal(format!(
                    "The number of terms [{n}] used in the Terms Query request has exceeded the allowed maximum of [{most}]. This maximum can be set by changing the [index.max_terms_count] index level setting."
                )));
            }
        }
        let (len, what) = match q {
            Q::MultiTerm { matcher, .. } => (matcher.source().regexp_len(), IN_REGEXP_QUERY),
            Q::Positional(p, _) if p.interval_scoring => (
                p.query.longest_regexp(),
                "used in the [regexp] rule of the Intervals Query request has",
            ),
            Q::Positional(p, _) => (p.query.longest_regexp(), IN_REGEXP_QUERY),
            _ => return Ok(()),
        };
        let Some(len) = len else { return Ok(()) };
        let most = crate::nested::regex_length(&self.index.settings);
        if len as u64 <= most {
            return Ok(());
        }
        let of = if what == IN_REGEXP_QUERY { "regex " } else { "" };
        Err(EsError::illegal(
            format!("The length of {of}[{len}] {what} exceeded the allowed maximum of [{most}]. This maximum can be set by changing the [index.max_regex_length] index level setting."),
        ))
    }

    /// [`ShardCtx::check_size`] of a filter beside the query, of an aggregation say, and of all in it.
    pub(crate) fn check_sizes(&self, q: &Q) -> EsResult<()> {
        crate::util::paced(1);
        self.check_size(q)?;
        q.children().into_iter().try_for_each(|c| self.check_sizes(c))
    }

    /// Refuses what is wrong with the queries themselves in this index, whatever its documents are. `forgiven`: they are
    /// within a lenient one, which forgives what a field cannot do, but nothing else.
    pub(crate) fn own_check(&self, q: &Q, forgiven: bool) -> EsResult<()> {
        crate::util::paced(1);
        if self.elsewhere(q) {
            return Ok(());
        }
        let forgiven = forgiven || matches!(q, Q::Tolerant { lenient: true, .. });
        if matches!(q, Q::Semantic(_)) {
            crate::semantic::form(self, q)?;
        }
        if !forgiven {
            if let Some(f) = q.searched_field().and_then(|f| self.field(f)) {
                self.searchable(f, q)?;
            }
            if let Q::Range { field, .. } = q {
                if matches!(field.as_str(), "_id" | "_index") {
                    return Err(no_ranges(field, field));
                }
            }
            if matches!(q, Q::Prefix { field, .. } if field == "_id") {
                return Err(no_id_prefix());
            }
        }
        if let Q::Match {
            msm: Some(least),
            query,
            ..
        } = q
        {
            if query.split_whitespace().nth(1).is_some() {
                parse_msm(least, 2)?;
            }
        }
        self.check_size(q).map_err(|e| unmade(e.reason))?;
        match q {
            Q::DisMax { queries, tie, .. } if queries.len() > 1 => tie_of(*tie)?,
            Q::MultiMatch {
                fields,
                query,
                typ,
                tie,
                ..
            } if typ != "combined_fields"
                && tie_of(*tie).is_err()
                && self.multi_match_resolve(fields, query).len() > 1 =>
            {
                tie_of(*tie)?
            }
            _ => {}
        }
        let read: Vec<&str> = match q {
            Q::FunctionScore(fs) => fs.functions.iter().filter_map(|f| f.kind.field()).collect(),
            Q::DistanceFeature { field, .. } => vec![field],
            _ => vec![],
        };
        for f in read
            .into_iter()
            .filter_map(|f| self.field(f))
            .filter(|f| !f.ty.is_text())
        {
            crate::fielddata::check_doc_values(self.mapping, f)?;
        }
        if let Q::FunctionScore(fs) = q {
            // (one that finds nothing is not made)
            if !matches!(fs.query, Q::MatchNone) && !self.elsewhere(&fs.query) {
                fs.check(self)?;
            }
        }
        let analyzer = match q {
            Q::Match { analyzer, .. } => Some(("match", analyzer)),
            Q::MatchPhrase { analyzer, .. } => Some(("match_phrase", analyzer)),
            Q::MatchPhrasePrefix { analyzer, .. } => Some(("match_phrase_prefix", analyzer)),
            Q::BoolPrefix { more, .. } => Some(("match_bool_prefix", &more.analyzer)),
            Q::MultiMatch { more, .. } => Some(("multi_match", &more.analyzer)),
            _ => None,
        };
        if let Some((name, Some(a))) = analyzer {
            if self.index.analyzers.get(a).is_err() {
                let why = format!("[{name}] analyzer [{a}] not found");
                return Err(EsError::new(400, "query_shard_exception", why));
            }
        }
        if let (Q::MultiMatch { fields, more, typ, .. }, false) = (q, forgiven) {
            let named = fields.iter().filter_map(|(f, _)| self.field(f));
            for f in named.filter(|_| !more.lenient) {
                match typ == "combined_fields" {
                    true => combinable(f)?,
                    false => self.searchable(f, q)?,
                }
            }
        }
        if let Q::Positional(p, _) = q {
            if let Some(f) = self.field(&p.field).filter(|f| f.ty.is_text()) {
                with_positions(f, p.interval_scoring)?;
            }
        }
        if let Q::QueryString { ast, opts } = q {
            let made = self.query_string(ast, opts)?;
            return self.own_check(&made, forgiven || opts.lenient).map_err(|mut e| {
                e.reason = e.reason.replace(IN_REGEXP_QUERY, "used in the [query_string] has");
                e
            });
        }
        let inner = match q {
            Q::Tolerant { query, .. } => vec![&**query],
            q => q.children(),
        };
        inner.into_iter().try_for_each(|c| self.own_check(c, forgiven))
    }

    /// Builds what a shard builds before it reads any row: the expansion of `query_string` queries, whose
    /// errors (a value a field cannot hold) fail a shard even when it has no documents, as in Elasticsearch.
    pub fn build_check(&self, q: &Q) -> EsResult<()> {
        if self.elsewhere(q) {
            return Ok(());
        }
        self.own_check(q, false)?;
        self.built(q)
    }

    /// [`ShardCtx::build_check`] of a query whose parts have gone through [`ShardCtx::own_check`].
    fn built(&self, q: &Q) -> EsResult<()> {
        if self.elsewhere(q) {
            return Ok(());
        }
        match q {
            Q::MultiMatch { .. } => {
                // (what it stands for is made here, and was not looked at yet)
                if let Some(q) = self.cross_groups(q)? {
                    return self.build_check(&q);
                }
                if let Some(q) = self.multi_match_expand(q) {
                    return self.build_check(&q);
                }
            }
            Q::QueryString { ast, opts } => {
                self.query_string(ast, opts)?;
            }
            Q::MoreLikeThis(m) => {
                m.fields(self)?;
            }
            Q::Tolerant { lenient: true, .. } => return Ok(()),
            Q::GeoBox {
                field, ignore_unmapped, ..
            }
            | Q::GeoGrid {
                field, ignore_unmapped, ..
            }
            | Q::GeoDistance {
                field, ignore_unmapped, ..
            } => {
                self.geo_field(field, *ignore_unmapped)?;
            }
            Q::GeoShape {
                field,
                ignore_unmapped,
                rings,
                relation,
                ..
            } => {
                self.shape_field(field, *ignore_unmapped, rings, relation)?;
            }
            Q::GeoCircle {
                field, ignore_unmapped, ..
            } => {
                self.mapped_for(field, *ignore_unmapped, "shape")?;
            }
            Q::Term { field, value, .. } => self.value_check(field, value, "term")?,
            Q::Terms { field, values, .. } => {
                if let Some(f) = self.field(field).filter(|f| takes_values(f)) {
                    terms_pred(f, values)?;
                }
            }
            Q::Range {
                field,
                gt,
                gte,
                lt,
                lte,
                date,
                ..
            } => match self.field(field) {
                Some(f) if matches!(f.ty, FType::DenseVector(_)) => return Err(crate::vectors::no_query(f, "range")),
                // (a shard without a date in the field answers before the bounds are read)
                Some(f) if takes_values(f) && !matches!(f.ty, FType::Date { .. }) => {
                    range_pred(f, gt, gte, lt, lte, date)?;
                }
                _ => {}
            },
            Q::Match { field, query, fuzz, .. } => match self.field(field) {
                Some(f) if !f.ty.is_text() && !matches!(fuzz, Fuzz::None | Fuzz::Fixed(0)) => {
                    if !matches!(f.ty, FType::Keyword { .. }) {
                        return Err(no_text_query(
                            f,
                            field,
                            "failed to create query: Can only use fuzzy queries on keyword and text fields",
                        ));
                    }
                }
                _ => self.value_check(field, &J::String(query.clone()), "match")?,
            },
            Q::MatchPhrase { field, query, .. } => {
                self.value_check(field, &J::String(query.clone()), "match_phrase")?
            }
            Q::MatchPhrasePrefix { field, .. } => {
                if let Some(f) = self.field(field).filter(|f| !f.ty.is_text()) {
                    return Err(no_text_query(f, field, NO_PHRASE_PREFIX));
                }
            }
            Q::Fuzzy { field, .. } => {
                let bad = |f: &&FieldDef| !f.ty.is_text() && !matches!(f.ty, FType::Keyword { .. });
                if let Some(f) = self.field(field).filter(bad) {
                    return Err(no_text_query(f, field, NO_FUZZY));
                }
            }
            _ => {}
        }
        q.children().into_iter().try_for_each(|c| self.built(c))
    }

    /// Reads a value as the field does, for its errors only.
    /// The field of a `geo_shape` query. Nothing is within a line.
    fn shape_field(
        &self,
        field: &str,
        ignore_unmapped: bool,
        shape: &crate::geo::QueryShape,
        relation: &str,
    ) -> EsResult<Option<&FieldDef>> {
        let f = self.mapped_for(field, ignore_unmapped, "shape")?;
        match f.and(shape.refused(relation)) {
            Some(why) => Err(on_field(field, why.into())),
            None => Ok(f),
        }
    }

    fn value_check(&self, field: &str, value: &J, query: &str) -> EsResult<()> {
        match self.field(field) {
            Some(f) if matches!(f.ty, FType::DenseVector(_)) => Err(crate::vectors::no_query(f, query)),
            Some(f) if takes_values(f) => term_pred(f, value).map(|_| ()),
            _ => Ok(()),
        }
    }

    /// The ordinary queries a query string stands for in this index.
    pub(crate) fn query_string(
        &self,
        ast: &Arc<crate::querystring::Node>,
        opts: &crate::querystring::Opts,
    ) -> EsResult<Arc<Q>> {
        let key = Arc::as_ptr(ast) as usize;
        // (by the contexts of this shard as long as one of them is there. What is in this map by the address of the text is
        // in the other one, too, which keeps the text)
        if let Some(q) = self.expanded.lock().unwrap_or_else(|p| p.into_inner()).get(&key) {
            return Ok(q.clone());
        }
        let known = {
            let m = self.named.expanded.lock().unwrap_or_else(|p| p.into_inner());
            m.get(&key).and_then(|(_, k)| match k {
                Kept::For(q) => Some(q.clone()),
                Kept::While(q) => q.upgrade(),
            })
        };
        let hold = |q: &Arc<Q>| {
            let mut m = self.expanded.lock().unwrap_or_else(|p| p.into_inner());
            m.insert(key, q.clone());
        };
        if let Some(q) = known {
            hold(&q);
            return Ok(q);
        }
        let q = crate::util::names_of_all(|| crate::querystring::expand(ast, opts, self.mapping, self))?;
        // the limits of hand-written queries apply to what the string expands to
        let mut clauses = 0usize;
        check_limits(&q, 0, &mut clauses)?;
        self.named.count_clauses(opts.whole, key, clauses)?;
        let q = Arc::new(q);
        // (each clause has a part of the text, or all of it)
        let takes = clauses.saturating_mul(400 + ast.bytes());
        let before = self.named.kept.fetch_add(takes, std::sync::atomic::Ordering::Relaxed);
        let kept = match before.saturating_add(takes) <= MOST_KEPT {
            true => Kept::For(q.clone()),
            false => {
                self.named.kept.fetch_sub(takes, std::sync::atomic::Ordering::Relaxed);
                Kept::While(Arc::downgrade(&q))
            }
        };
        let old = {
            let mut m = self.named.expanded.lock().unwrap_or_else(|p| p.into_inner());
            m.insert(key, (Some(ast.clone()), kept))
        };
        drop(old);
        hold(&q);
        Ok(q)
    }

    /// The request-wide cache of term expansions (see `ShardCtx::expansions`).
    fn expansion(&self, key: String, build: impl FnOnce() -> EsResult<Expansion>) -> EsResult<Arc<Expansion>> {
        if let Some(e) = self.expansions.lock().ok().and_then(|m| m.get(&key).cloned()) {
            return Ok(e);
        }
        let e = Arc::new(build()?);
        if let Ok(mut m) = self.expansions.lock() {
            m.insert(key, e.clone());
        }
        Ok(e)
    }

    /// Terms of the field within `edits` of `term`, best first, at most `max` (Lucene's top-terms rewrite).
    /// `dicts` yields the sorted dictionary of every segment.
    fn fuzzy_terms<'d, D: crate::multiterm::SortedTerms + ?Sized + 'd>(
        dicts: impl Iterator<Item = &'d D>,
        term: &str,
        edits: u32,
        prefix: usize,
        max: usize,
        transpositions: bool,
    ) -> Vec<NearTerm> {
        let q: Vec<char> = term.chars().collect();
        let max = max.min(limits::MAX_CLAUSE_COUNT);
        let pre: String = q.iter().take(prefix).collect();
        if q.len() < 64 && edits <= BitWalk::MAX {
            Self::fuzzy_walk(dicts, BitWalk::new(&q, edits, transpositions), term, edits, &pre, max)
        } else {
            Self::fuzzy_walk(dicts, EditWalk::new(&q, edits, transpositions), term, edits, &pre, max)
        }
    }

    /// [`ShardCtx::fuzzy_terms`] with the given walk over the dictionaries.
    fn fuzzy_walk<'d, D: crate::multiterm::SortedTerms + ?Sized + 'd, W: TermWalk>(
        dicts: impl Iterator<Item = &'d D>,
        mut walk: W,
        term: &str,
        edits: u32,
        pre: &str,
        max: usize,
    ) -> Vec<NearTerm> {
        use crate::multiterm::run_by;
        let pre = pre.as_bytes();
        let len = term.chars().count();
        let mut found: HashMap<String, (f32, Vec<(u32, u32)>)> = HashMap::new();
        let mut add = |t: &str, ed: u32, chars: usize, at: (usize, usize)| {
            let at = (at.0 as u32, at.1 as u32);
            if let Some(x) = found.get_mut(t) {
                x.1.push(at);
                return;
            }
            let b = if ed == 0 {
                1.0
            } else {
                // (a term as short as the edits are many is found, and says nothing)
                (1.0 - ed as f32 / chars.min(len).max(1) as f32).max(0.0)
            };
            found.insert(t.to_string(), (b, vec![at]));
        };
        let mut seek: Vec<u8> = Vec::new();
        for (di, dict) in dicts.enumerate() {
            let n = dict.len();
            let get = |i: usize| dict.get(i).as_bytes();
            let from = partition(0, n, |i| get(i) < pre);
            let to = partition(from, n, |i| get(i).starts_with(pre));
            walk.reset();
            let by_letters = dict.near(from..to, term, edits, &mut |i, t| {
                if let Step::Match(ed, chars) = walk.feed(t) {
                    add(t, ed, chars, (di, i));
                }
            });
            if by_letters {
                continue;
            }
            let mut i = from;
            while i < to {
                let t = dict.get(i);
                i += 1;
                match walk.feed(t) {
                    Step::Match(ed, chars) => add(t, ed, chars, (di, i - 1)),
                    Step::Miss => {}
                    // no term starting with these bytes is within the budget: skip them all, and with them the
                    // terms whose next character after the live part is no better
                    Step::Dead(end) => {
                        let tb = t.as_bytes();
                        i += match walk.after_dead() {
                            AfterDead::Run => run_by(to - i, |k| get(i + k).starts_with(&tb[..end])),
                            AfterDead::Past(p) => run_by(to - i, |k| get(i + k).starts_with(&tb[..p])),
                            AfterDead::To(p, c) => {
                                seek.clear();
                                seek.extend_from_slice(&tb[..p]);
                                seek.extend_from_slice(c.encode_utf8(&mut [0u8; 4]).as_bytes());
                                run_by(to - i, |k| get(i + k) < seek.as_slice())
                            }
                        };
                    }
                }
            }
        }
        let mut v: Vec<NearTerm> = found.into_iter().map(|(t, (b, at))| (t, b, at)).collect();
        v.sort_by(|a, b| {
            b.1.partial_cmp(&a.1)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then(a.0.as_bytes().cmp(b.0.as_bytes()))
        });
        v.truncate(max);
        v
    }

    /// Fuzzy expansion of a term of a text field over the whole shard, with the blended document frequency.
    #[allow(clippy::too_many_arguments)]
    fn fuzzy_expansion(
        &self,
        f: &FieldDef,
        term: &str,
        edits: u32,
        prefix: usize,
        max: usize,
        transpositions: bool,
        need: bool,
    ) -> EsResult<Arc<Expansion>> {
        let key = format!(
            "fz\u{1}{}\u{1}{term}\u{1}{edits}\u{1}{prefix}\u{1}{max}\u{1}{transpositions}\u{1}{need}",
            f.col
        );
        self.expansion(key, || {
            let mut tfs = Vec::with_capacity(self.snap.segs.len());
            for st in &self.snap.segs {
                tfs.push(st.seg.text_field(f, &self.index.analyzers)?);
            }
            let dicts = tfs.iter().map(|tf| tf.terms()).collect::<EsResult<Vec<_>>>()?;
            let mut lettered = Vec::with_capacity(dicts.len());
            for (tf, d) in tfs.iter().zip(&dicts) {
                lettered.push(crate::multiterm::Lettered {
                    terms: &**d,
                    sets: tf.letters(d)?,
                });
            }
            let near = Self::fuzzy_terms(lettered.iter(), term, edits, prefix, max, transpositions);
            // the entries of the selected terms, only in the segments that have them (most terms near a word are
            // rare: looking every one up in every segment costs more than finding them); blended frequency:
            // df = maximum over the terms
            let constant = crate::text::Rule::of(f).constant;
            // (the frequencies are those of all shards, where the request collects them)
            let shared = need && (self.stat_segs.is_some() || self.dfs_stats.is_some() || self.dfs_collect.is_some());
            let mut df = 0u64;
            let mut terms = Vec::with_capacity(near.len());
            let mut entries: HashMap<u64, Vec<(u32, crate::textfmt::TermInfo)>> = HashMap::new();
            for (n, (t, b, at)) in near.into_iter().enumerate() {
                let mut d = 0u64;
                for (si, ord) in at {
                    let si = si as usize;
                    let ti = tfs[si].entry(ord)?;
                    d += ti.df as u64;
                    let file = self.snap.segs[si].seg.reader.file_id();
                    entries.entry(file).or_default().push((n as u32, ti));
                }
                if shared {
                    d = self.doc_freq(f, &t)?;
                }
                df = df.max(d);
                terms.push((t, if constant { 1.0 } else { b }));
            }
            Ok(Expansion {
                terms,
                df: if need { df } else { 0 },
                sum_idf: 0.0,
                doc_count: 0,
                values: 0,
                entries,
            })
        })
    }

    /// The expanded terms of a fuzzy term of a text field (`fuzzy_expansion`) in their order, each with the BM25
    /// that [`ShardCtx::blended_res`] scores it with (the blended frequency, the term's own weight times `boost`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn blended_sims(
        &self,
        f: &FieldDef,
        term: &str,
        edits: u32,
        prefix: usize,
        max: usize,
        transpositions: bool,
        boost: f32,
        need: bool,
    ) -> EsResult<(Vec<Bm25>, Arc<Expansion>)> {
        let (dc, ttf) = if need { self.field_stats(f)? } else { (0, 0) };
        let exp = self.fuzzy_expansion(f, term, edits, prefix, max, transpositions, need)?;
        let sims = exp
            .terms
            .iter()
            .map(|(_, b)| self.bm25(f, boost * b, idf(exp.df, dc), dc, ttf))
            .collect();
        Ok((sims, exp))
    }

    /// Documents containing any of the expanded terms; each term scores as BM25 with the blended frequency
    /// and its own weight (`TopTermsBlendedFreqScoringRewrite`).
    #[allow(clippy::too_many_arguments)]
    fn blended_res(
        &self,
        st: &SegState,
        tf: &TextField,
        f: &FieldDef,
        exp: &Expansion,
        boost: f32,
        dc: u64,
        ttf: u64,
        need: bool,
    ) -> Res {
        let rows = st.seg.rows;
        let mut docs = RoaringBitmap::new();
        let mut sc = need.then(|| vec![0f64; rows as usize]);
        for (term, b) in &exp.terms {
            if let Some(p) = tf.term(term) {
                crate::util::paced(p.docs.len() + 1);
                let sim = self.bm25(f, boost * b, idf(exp.df, dc), dc, ttf);
                if need {
                    tf.reads(crate::usage::NORMS);
                }
                for (i, &d) in p.docs.iter().enumerate() {
                    if st.live(d) {
                        docs.insert(d);
                        if let Some(s) = sc.as_mut() {
                            s[d as usize] += sim.score(p.freqs[i] as f32, tf.norms[d as usize]) as f64;
                        }
                    }
                }
            }
        }
        Res {
            docs,
            scores: sc.map(|s| s.into_iter().map(|x| x as f32).collect()),
        }
    }

    /// [`ShardCtx::keyword_rows`] of the given codes (ascending).
    /// (Deleted ones too.)
    pub(crate) fn keyword_rows_of(&self, st: &SegState, f: &FieldDef, codes: Vec<u32>) -> EsResult<RoaringBitmap> {
        self.all_keyword_rows(st, f, |_| codes)
    }

    /// [`ShardCtx::all_keyword_rows`] without the deleted ones.
    fn keyword_rows(
        &self,
        st: &SegState,
        f: &FieldDef,
        pick: impl FnOnce(&[Arc<str>]) -> Vec<u32>,
    ) -> EsResult<RoaringBitmap> {
        let mut docs = self.all_keyword_rows(st, f, pick)?;
        if let Some(d) = &st.deletes {
            docs -= &**d;
        }
        Ok(docs)
    }

    /// Rows of a keyword column one of whose values has one of the dictionary codes chosen by `pick`
    /// (ascending). The scan compares integers; a handful of codes is answered from the inverted index of the
    /// column when it has one.
    fn all_keyword_rows(
        &self,
        st: &SegState,
        f: &FieldDef,
        pick: impl FnOnce(&[Arc<str>]) -> Vec<u32>,
    ) -> EsResult<RoaringBitmap> {
        use crate::index::{Dv, MvVals};
        let dv = st.seg.dv(f.col)?;
        let Dv::K { codes, valid, dict } = &*dv else {
            return Ok(RoaringBitmap::new());
        };
        let want = pick(dict);
        let (Some(&lo), Some(&hi)) = (want.first(), want.last()) else {
            return Ok(RoaringBitmap::new());
        };
        // one test per value: a range check when the codes are consecutive, a bitmap over the range otherwise
        let dense = (hi - lo) as usize + 1 == want.len();
        let mut bits = Vec::new();
        if !dense {
            bits = vec![0u64; ((hi - lo) as usize >> 6) + 1];
            for c in &want {
                bits[(c - lo) as usize >> 6] |= 1 << ((c - lo) & 63);
            }
        }
        let hit = |c: u32| c >= lo && c <= hi && (dense || bits[(c - lo) as usize >> 6] >> ((c - lo) & 63) & 1 == 1);
        let mut docs = RoaringBitmap::new();
        let mut from_postings = false;
        if want.len() <= 16 {
            if let Some(meta) = st.seg.reader.column(f.col)? {
                let mut lists = Vec::with_capacity(want.len());
                for c in &want {
                    st.seg.reads(f.col, crate::usage::TERMS | crate::usage::POSTINGS);
                    match st.seg.reader.postings(&meta, *c)? {
                        Some(p) => lists.push(p),
                        None => break,
                    }
                }
                if lists.len() == want.len() {
                    for p in lists {
                        docs |= &*p;
                    }
                    from_postings = true;
                }
            }
        }
        if !from_postings {
            match valid {
                None => docs.extend(
                    codes
                        .iter()
                        .enumerate()
                        .filter(|(_, c)| hit(**c))
                        .map(|(r, _)| r as u32),
                ),
                Some(v) => docs.extend(
                    codes
                        .iter()
                        .enumerate()
                        .filter(|(r, c)| hit(**c) && v.get(*r))
                        .map(|(r, _)| r as u32),
                ),
            }
        }
        if let Some(m) = st.seg.multi.get(&f.col) {
            if let MvVals::K(mv) = m.vals() {
                for (r, range) in m.iter() {
                    if mv.slice(range).any(&hit) {
                        docs.insert(r);
                    }
                }
            }
        }
        Ok(docs)
    }

    /// The field of a geo query. An index that does not map it refuses the query, unless it says otherwise.
    pub(crate) fn geo_field(&self, field: &str, ignore_unmapped: bool) -> EsResult<Option<&FieldDef>> {
        self.mapped_for(field, ignore_unmapped, "geo")
    }

    fn mapped_for(&self, field: &str, ignore_unmapped: bool, kind: &str) -> EsResult<Option<&FieldDef>> {
        match self.field(field) {
            None if !ignore_unmapped => Err(EsError::new(
                400,
                "query_shard_exception",
                match kind {
                    "shape" => format!("failed to find type for field [{field}]"),
                    _ => format!("failed to find geo field [{field}]"),
                },
            )),
            f => Ok(f),
        }
    }

    /// A pattern as the normalizer of a keyword field makes it: the terms of the field went through it. `None` —
    /// the field has none.
    pub(crate) fn normalized(
        &self,
        f: &FieldDef,
        m: &crate::multiterm::TermMatcher,
    ) -> EsResult<Option<Arc<crate::multiterm::TermMatcher>>> {
        if f.norm_ops.is_empty() || !matches!(f.ty, FType::Keyword { .. }) {
            return Ok(None);
        }
        let key = (f.path.clone(), m.source().clone());
        if let Some(known) = self.patterns.lock().unwrap_or_else(|p| p.into_inner()).get(&key) {
            return Ok(Some(known.clone()));
        }
        let made = Arc::new(m.source().normalized(f).matcher()?);
        let mut all = self.patterns.lock().unwrap_or_else(|p| p.into_inner());
        all.insert(key, made.clone());
        Ok(Some(made))
    }

    /// `prefix`, `wildcard`, `regexp`: documents with a term matching the pattern. Constant score, as the
    /// default rewrite of these queries in Elasticsearch.
    fn multi_term(
        &self,
        st: &SegState,
        field: &str,
        m: &crate::multiterm::TermMatcher,
        name: &str,
    ) -> EsResult<RoaringBitmap> {
        let Some(f) = self.field(field) else {
            return Ok(RoaringBitmap::new());
        };
        if f.ty.is_text() {
            let tf = st.seg.text_field(f, &self.index.analyzers)?;
            let terms = tf.terms()?;
            let ids = terms.matching(m);
            let mut docs = tf.docs_of(ids.iter().map(|&ti| ti as usize), st.seg.rows)?;
            if let Some(d) = &st.deletes {
                docs -= &**d;
            }
            return Ok(docs);
        }
        if matches!(f.ty, FType::Keyword { .. }) {
            let own = self.normalized(f, m)?;
            let m = own.as_deref().unwrap_or(m);
            return self.keyword_rows(st, f, |dict| m.matches(dict).map(|c| c as u32).collect());
        }
        if matches!(f.ty, FType::Version) {
            // the dictionary holds keys: the pattern runs over the versions they stand for
            return self.keyword_rows(st, f, |dict| {
                dict.iter()
                    .enumerate()
                    .inspect(|(_, k)| crate::util::paced(1 + k.len()))
                    .filter(|(_, k)| m.is_match(&crate::version::text(k.as_ref())))
                    .map(|(i, _)| i as u32)
                    .collect()
            });
        }
        Err(EsError::new(
            400,
            "query_shard_exception",
            format!(
                "Can only use {name} queries on keyword, text and wildcard fields - not on [{field}] which is of type [{}]",
                f.ty.name()
            ),
        ))
    }

    /// The stored feature of a row: the value, inverted for a feature with a negative impact, as Lucene keeps it.
    fn feature_of(dv: &crate::index::Dv, row: u32, positive: bool) -> Option<f32> {
        let x = dv.f64(row as usize)? as f32;
        Some(feature_value(if positive { x } else { 1.0 / x }))
    }

    /// The `rank_feature` query.
    fn eval_rank_feature(&self, st: &SegState, field: &str, func: RankFn, boost: f32, need: bool) -> EsResult<Res> {
        let rows = st.seg.rows;
        let f = match self.field(field) {
            Some(f) if f.declared.as_deref() == Some("rank_feature") => f,
            Some(f) => {
                let mut e = EsError::new(
                    400,
                    "query_shard_exception",
                    format!(
                        "failed to create query: [rank_feature] query only works on [rank_feature] fields and features of [rank_features] fields, not [{}]",
                        f.type_name()
                    ),
                );
                let mut c = serde_json::Map::new();
                c.insert("type".into(), "illegal_argument_exception".into());
                c.insert(
                    "reason".into(),
                    format!(
                        "[rank_feature] query only works on [rank_feature] fields and features of [rank_features] fields, not [{}]",
                        f.type_name()
                    )
                    .into(),
                );
                e.extra.push(("caused_by".into(), J::Object(c)));
                return Err(e);
            }
            None => {
                return Ok(Res {
                    docs: RoaringBitmap::new(),
                    scores: need.then(|| vec![0.0; rows as usize]),
                })
            }
        };
        let positive = f.extra.get("positive_score_impact") != Some(&J::Bool(false));
        let func = match func {
            // the pivot by default: the mean of the stored frequencies over the shard, decoded
            RankFn::Saturation(None) if need => {
                // (counted once, not in each segment)
                let mean = self.expansion(format!("feature\u{1}{}", f.col), || {
                    let (mut sum, mut n) = (0f64, 0u64);
                    for s in self.snap.segs.iter() {
                        let dv = s.seg.dv(f.col)?;
                        for r in 0..s.seg.rows {
                            if r % 1024 == 0 {
                                crate::util::paced(1024);
                            }
                            if let Some(x) = Self::feature_of(&dv, r, positive) {
                                sum += (x.to_bits() >> 15) as f64;
                                n += 1;
                            }
                        }
                    }
                    Ok(Expansion {
                        doc_count: n,
                        sum_idf: if n == 0 { 0.0 } else { sum / n as f64 },
                        ..Expansion::default()
                    })
                })?;
                RankFn::Saturation(Some(f32::from_bits((mean.sum_idf as f32 as u32) << 15)))
            }
            other => other,
        };
        let dv = st.seg.dv(f.col)?;
        let mut docs = RoaringBitmap::new();
        let mut scores = need.then(|| vec![0f32; rows as usize]);
        for r in 0..rows {
            if r % 1024 == 0 {
                crate::util::paced(1024);
            }
            if !st.live(r) {
                continue;
            }
            let Some(x) = Self::feature_of(&dv, r, positive) else {
                continue;
            };
            docs.insert(r);
            if let Some(sc) = scores.as_mut() {
                sc[r as usize] = match func {
                    RankFn::Saturation(p) => {
                        let p = p.unwrap_or(1.0);
                        // (as Lucene computes it)
                        boost * (1.0 - p / (x + p))
                    }
                    RankFn::Log(sf) => (boost as f64 * ((sf + x) as f64).ln()) as f32,
                    RankFn::Sigmoid(p, a) => {
                        let xa = (x as f64).powf(a as f64);
                        let pa = (p as f64).powf(a as f64);
                        (boost as f64 * (1.0 - pa / (xa + pa))) as f32
                    }
                    RankFn::Linear => boost * x,
                };
            }
        }
        Ok(Res { docs, scores })
    }

    /// The `fuzzy` query: the value is not analyzed. Text fields score like a fuzzy `match` of one term;
    /// keyword fields the same way with frequency 1 and no length norm.
    #[allow(clippy::too_many_arguments)]
    fn eval_fuzzy(
        &self,
        st: &SegState,
        field: &str,
        value: &str,
        fuzz: &Fuzz,
        prefix_length: usize,
        max_exp: usize,
        transpositions: bool,
        boost: f32,
        need: bool,
    ) -> EsResult<Res> {
        let rows = st.seg.rows;
        let none = || Res {
            docs: RoaringBitmap::new(),
            scores: need.then(|| vec![0.0; rows as usize]),
        };
        let Some(f) = self.field(field) else { return Ok(none()) };
        let edits = fuzz_edits(fuzz, value);
        if f.ty.is_text() {
            let tf = st.seg.text_field(f, &self.index.analyzers)?;
            let (dc, ttf) = if need { self.field_stats(f)? } else { (0, 0) };
            let exp = self.fuzzy_expansion(f, value, edits, prefix_length, max_exp, transpositions, need)?;
            return Ok(self.blended_res(st, &tf, f, &exp, boost, dc, ttf, need));
        }
        if !matches!(f.ty, FType::Keyword { .. }) {
            return Err(no_text_query(f, field, NO_FUZZY));
        }
        let Some((docs, table)) =
            self.keyword_fuzzy(st, f, value, fuzz, prefix_length, max_exp, transpositions, boost, need)?
        else {
            return Ok(none());
        };
        let dv = st.seg.dv(f.col)?;
        let scores = need.then(|| {
            let mut s = vec![0f32; rows as usize];
            let score = |c: u32| table.binary_search_by_key(&c, |w| w.0).ok().map_or(0.0, |i| table[i].1);
            let multi = st.seg.multi.get(&f.col);
            for d in &docs {
                let mut v = dv.code(d as usize).map_or(0.0, score);
                if let Some(crate::index::MvVals::K(mv)) = multi.map(|m| m.vals()) {
                    v += mv.slice(multi.map_or(0..0, |m| m.range(d))).map(&score).sum::<f32>();
                }
                s[d as usize] = v;
            }
            s
        });
        Ok(Res { docs, scores })
    }

    /// A `fuzzy` query over a keyword field in one segment: the matching rows, and the score of a match by each
    /// expanded term present in the segment (by dictionary code, ascending; 0 when `need` is false). The expansion
    /// and its blended statistics are built once per request and shard. `None`: the column holds no keywords.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn keyword_fuzzy(
        &self,
        st: &SegState,
        f: &FieldDef,
        value: &str,
        fuzz: &Fuzz,
        prefix_length: usize,
        max_exp: usize,
        transpositions: bool,
        boost: f32,
        need: bool,
    ) -> EsResult<Option<(RoaringBitmap, Vec<(u32, f32)>)>> {
        use crate::index::Dv;
        // (the terms of the field went through its normalizer)
        let value = &*f.normalize(value);
        let edits = fuzz_edits(fuzz, value);
        let key = format!(
            "fk\u{1}{}\u{1}{value}\u{1}{edits}\u{1}{prefix_length}\u{1}{max_exp}\u{1}{transpositions}\u{1}{need}",
            f.col
        );
        let exp = self.expansion(key, || {
            let mut dvs = Vec::with_capacity(self.snap.segs.len());
            for s in &self.snap.segs {
                dvs.push(s.seg.dv(f.col)?);
            }
            let mut dicts = Vec::with_capacity(dvs.len());
            for (s, d) in self.snap.segs.iter().zip(&dvs) {
                if let Dv::K { dict, .. } = &**d {
                    dicts.push(crate::multiterm::Lettered {
                        terms: dict.as_slice(),
                        sets: s.seg.dict_letters(f.col, dict)?,
                    });
                }
            }
            let constant = crate::text::Rule::of(f).constant;
            let terms: Vec<(String, f32)> =
                Self::fuzzy_terms(dicts.iter(), value, edits, prefix_length, max_exp, transpositions)
                    .into_iter()
                    .map(|x| (x.0, if constant { 1.0 } else { x.1 }))
                    .collect();
            let (mut df, mut doc_count, mut values) = (0u64, 0u64, 0u64);
            if need {
                for (t, _) in &terms {
                    let (d, dc, of) = self.keyword_term_stats(f, t, &|f, v| self.local_keyword_term_stats(f, v))?;
                    df = df.max(d);
                    (doc_count, values) = (dc, of);
                }
            }
            Ok(Expansion {
                terms,
                df,
                sum_idf: 0.0,
                doc_count,
                values,
                entries: HashMap::new(),
            })
        })?;
        // code → weight of the expanded terms present in this segment
        let dv = st.seg.dv(f.col)?;
        let Dv::K { dict, .. } = &*dv else { return Ok(None) };
        let mut weights: Vec<(u32, f32)> = exp
            .terms
            .iter()
            .filter_map(|(t, b)| {
                dict.binary_search_by(|d| d.as_bytes().cmp(t.as_bytes()))
                    .ok()
                    .map(|c| (c as u32, *b))
            })
            .collect();
        weights.sort_unstable_by_key(|w| w.0);
        let docs = self.keyword_rows(st, f, |_| weights.iter().map(|w| w.0).collect())?;
        if need {
            let idf = idf(exp.df, exp.doc_count);
            for w in weights.iter_mut() {
                w.1 = self.bm25(f, boost * w.1, idf, exp.doc_count, exp.values).score(1.0, 1);
            }
        } else {
            weights.iter_mut().for_each(|w| w.1 = 0.0);
        }
        Ok(Some((docs, weights)))
    }

    /// `match_phrase_prefix`: the analyzed terms form a phrase whose last term is a prefix, expanded to the
    /// first `max_expansions` terms of the shard dictionary (Lucene's `MultiPhrasePrefixQuery`).
    #[allow(clippy::too_many_arguments)]
    fn eval_phrase_prefix(
        &self,
        st: &SegState,
        field: &str,
        query: &str,
        slop: u32,
        max_exp: usize,
        boost: f32,
        analyzer: Option<&str>,
        need: bool,
    ) -> EsResult<Res> {
        let rows = st.seg.rows;
        let none = || Res {
            docs: RoaringBitmap::new(),
            scores: need.then(|| vec![0.0; rows as usize]),
        };
        let Some(f) = self.field(field) else { return Ok(none()) };
        if !f.ty.is_text() {
            return Err(no_text_query(f, field, NO_PHRASE_PREFIX));
        }
        let an = self.phrase_analyzer(f, analyzer)?;
        let toks = an.analyze(query);
        let Some(last) = toks.last() else { return Ok(none()) };
        if crate::ip::disabled(f, "index") {
            return Ok(none());
        }
        if let Some((f, start)) = self.phrase_start(f, &toks, slop) {
            let tf = st.seg.text_field(f, &self.index.analyzers)?;
            let (dc, ttf) = if need { self.field_stats(f)? } else { (0, 0) };
            return self.term_res(st, &tf, f, &start, boost, dc, ttf, need);
        }
        let tf = st.seg.text_field(f, &self.index.analyzers)?;
        let (dc, ttf) = if need { self.field_stats(f)? } else { (0, 0) };
        let exp = self.prefix_expansion(f, &last.term, max_exp, need, dc)?;
        if toks.len() == 1 {
            // a single position: a disjunction of the expanded terms, each scored on its own
            // (there may be as many as the field has terms: into one row of scores)
            let mut docs = RoaringBitmap::new();
            let mut sum = need.then(|| vec![0f64; rows as usize]);
            for (t, _) in &exp.terms {
                let Some(p) = tf.term(t) else { continue };
                crate::util::paced(p.docs.len() + 1);
                docs |= postings_bitmap(&p.docs, rows);
                if let Some(s) = sum.as_mut() {
                    tf.reads(crate::usage::NORMS);
                    let sim = self.bm25(f, boost, idf(self.doc_freq(f, t)?, dc), dc, ttf);
                    for (i, &d) in p.docs.iter().enumerate() {
                        s[d as usize] += sim.score(p.freqs[i] as f32, tf.norms[d as usize]) as f64;
                    }
                }
            }
            if let Some(dead) = st.deletes.as_deref() {
                docs -= dead;
            }
            let scores = sum.map(|s| s.into_iter().map(|x| x as f32).collect());
            return Ok(Res { docs, scores });
        }
        // the last position is the union of the postings of the expanded terms present in this segment
        let union = union_postings(&tf, exp.terms.iter().map(|(t, _)| t.as_str()));
        let mut lists: Vec<&crate::text::Postings> = Vec::with_capacity(toks.len());
        for t in &toks[..toks.len() - 1] {
            match tf.term(&t.term) {
                Some(p) => lists.push(p),
                None => return Ok(none()),
            }
        }
        lists.push(&union);
        let base = toks[0].pos;
        let offs: Vec<u32> = toks.iter().map(|t| t.pos - base).collect();
        let lead = &toks[..toks.len() - 1];
        let last: Vec<&str> = exp.terms.iter().map(|(t, _)| t.as_str()).collect();
        let words: Vec<[&str; 1]> = lead.iter().map(|t| [t.term.as_str()]).collect();
        let words: Vec<&[&str]> = words.iter().map(|w| &w[..]).chain([&last[..]]).collect();
        self.phrase_lists(st, &tf, f, &lists, &offs, &words, slop, boost, dc, ttf, need, || {
            let mut sum = exp.sum_idf;
            for t in lead {
                sum += idf(self.doc_freq(f, &t.term)?, dc) as f64;
            }
            Ok(sum)
        })
    }

    /// The first `max` terms of the shard that start with one of the prefixes, in the order of the prefixes and
    /// of the dictionary.
    pub(crate) fn prefixed_terms(&self, f: &FieldDef, prefixes: &[String], max: usize) -> EsResult<Vec<String>> {
        let mut out: Vec<String> = Vec::new();
        let mut seen: std::collections::HashSet<String> = Default::default();
        for prefix in prefixes {
            let key = format!("pt\u{1}{}\u{1}{prefix}\u{1}{max}", f.col);
            let exp = self.expansion(key, || {
                let mut terms: Vec<String> = Vec::new();
                for s in &self.snap.segs {
                    let tf = s.seg.text_field(f, &self.index.analyzers)?;
                    let paced = tf.prefix(prefix).take(max).inspect(|_| crate::util::paced(1));
                    terms.extend(paced.map(|(_, s)| s));
                }
                terms.sort_unstable();
                terms.dedup();
                terms.truncate(max);
                Ok(Expansion {
                    terms: terms.into_iter().map(|t| (t, 1.0)).collect(),
                    df: 0,
                    sum_idf: 0.0,
                    doc_count: 0,
                    values: 0,
                    entries: HashMap::new(),
                })
            })?;
            for (t, _) in &exp.terms {
                crate::util::paced(1);
                // (the terms of one prefix are distinct)
                if out.len() < max && (prefixes.len() == 1 || seen.insert(t.clone())) {
                    out.push(t.clone());
                }
            }
        }
        Ok(out)
    }

    fn eval_synonyms(&self, st: &SegState, field: &str, terms: &[String], boost: f32, need: bool) -> EsResult<Res> {
        let Some(f) = self.field(field).filter(|f| f.ty.is_text()) else {
            return Ok(no_rows(st.seg.rows, need));
        };
        let tf = st.seg.text_field(f, &self.index.analyzers)?;
        let (dc, ttf) = if need { self.field_stats(f)? } else { (0, 0) };
        let alts: Vec<Vec<String>> = terms.iter().map(|t| vec![t.clone()]).collect();
        self.synonym_res(st, &tf, f, &alts, boost, dc, ttf, need)
    }

    fn eval_multi_phrase(
        &self,
        st: &SegState,
        field: &str,
        positions: &[(Vec<String>, u32)],
        slop: u32,
        boost: f32,
        need: bool,
    ) -> EsResult<Res> {
        let none = || no_rows(st.seg.rows, need);
        let Some(f) = self.field(field).filter(|f| f.ty.is_text()) else {
            return Ok(none());
        };
        let tf = st.seg.text_field(f, &self.index.analyzers)?;
        let (dc, ttf) = if need { self.field_stats(f)? } else { (0, 0) };
        // (one term: its postings; several: their union)
        let unions: Vec<Option<crate::text::Postings>> = positions
            .iter()
            .map(|(terms, _)| (terms.len() != 1).then(|| union_postings(&tf, terms.iter().map(String::as_str))))
            .collect();
        let mut lists = Vec::with_capacity(positions.len());
        for ((terms, _), union) in positions.iter().zip(&unions) {
            match union.as_ref().or_else(|| tf.term(&terms[0])) {
                Some(u) if !u.docs.is_empty() => lists.push(u),
                _ => return Ok(none()),
            }
        }
        let offs: Vec<u32> = positions.iter().map(|p| p.1).collect();
        let words: Vec<&[String]> = positions.iter().map(|p| &p.0[..]).collect();
        self.phrase_lists(st, &tf, f, &lists, &offs, &words, slop, boost, dc, ttf, need, || {
            let mut sum = 0f64;
            for t in positions.iter().flat_map(|p| &p.0) {
                // (a term no document holds weighs nothing: another one of its position matched)
                let df = self.doc_freq(f, t)?;
                if df > 0 {
                    sum += idf(df, dc) as f64;
                }
            }
            Ok(sum)
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_phrase(
        &self,
        st: &SegState,
        field: &str,
        query: &str,
        slop: u32,
        boost: f32,
        analyzer: Option<&str>,
        need: bool,
    ) -> EsResult<Res> {
        let rows = st.seg.rows;
        let none = || Res {
            docs: RoaringBitmap::new(),
            scores: need.then(|| vec![0.0; rows as usize]),
        };
        let Some(f) = self.field(field) else { return Ok(none()) };
        if !f.ty.is_text() {
            return self.eval(
                &Q::Term {
                    field: field.into(),
                    value: J::String(query.into()),
                    boost,
                },
                st,
                need,
            );
        }
        let an = self.phrase_analyzer(f, analyzer)?;
        let (f, toks) = self.phrase_words(f, &an, query, slop);
        if toks.is_empty() {
            return Ok(none());
        }
        let tf = st.seg.text_field(f, &self.index.analyzers)?;
        let (dc, ttf) = if need { self.field_stats(f)? } else { (0, 0) };
        if toks.len() == 1 {
            return self.term_res(st, &tf, f, &toks[0].term, boost, dc, ttf, need);
        }
        let base = toks[0].pos;
        let terms: Vec<String> = toks.iter().map(|t| t.term.clone()).collect();
        let offs: Vec<u32> = toks.iter().map(|t| t.pos - base).collect();
        self.phrase_res(st, &tf, f, &terms, &offs, slop, boost, dc, ttf, need)
    }

    /// The tokens `make` leaves of `q`, made once per request and shard.
    pub(crate) fn sparse_kept(
        &self,
        q: &crate::sparse::SparseQ,
        make: impl FnOnce() -> EsResult<Vec<(String, f32)>>,
    ) -> EsResult<SparseTokens> {
        // (as written: nothing is dropped)
        if matches!(q.prune, crate::sparse::Prune::Off) {
            return Ok(Arc::new(make()?));
        }
        // (by what it says: a query made for one clause is gone before the next, which may get its address)
        let key = format!("{q:?}");
        let mut known = self.sparse_kept.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(k) = known.get(&key) {
            return Ok(k.clone());
        }
        let k = Arc::new(make()?);
        known.insert(key, k.clone());
        Ok(k)
    }

    fn eval_bool_prefix(
        &self,
        st: &SegState,
        field: &str,
        query: &str,
        boost: f32,
        more: &crate::scoreform::PrefixMore,
        need: bool,
    ) -> EsResult<Res> {
        let rows = st.seg.rows;
        let none = || Res {
            docs: RoaringBitmap::new(),
            scores: need.then(|| vec![0.0; rows as usize]),
        };
        let Some(f) = self.field(field) else { return Ok(none()) };
        if !f.ty.is_text() {
            if matches!(
                f.ty,
                FType::Ip | FType::Range(_) | FType::Date { .. } | FType::Boolean | FType::Version
            ) || f.ty.is_numeric()
            {
                // an address is one term, and so is a number, a date or a point of a range field
                let value = J::String(query.into());
                return self.eval(
                    &Q::Term {
                        field: field.into(),
                        value,
                        boost,
                    },
                    st,
                    need,
                );
            }
            if matches!(f.ty, FType::Keyword { .. }) {
                // the keyword analyzer (with the field's normalizer) gives one token, the last one: a prefix
                // query on the normalized value (ES `MatchQueryParser` boolean-prefix with a single term)
                let value = f.normalize(query).into_owned();
                return self.eval(
                    &Q::Prefix {
                        field: field.into(),
                        value,
                        boost,
                    },
                    st,
                    need,
                );
            }
            return Ok(none());
        }
        let an = self.search_analyzer(f, more.analyzer.as_deref())?;
        let mut terms = crate::text::shingle_for(if f.shingle == 255 { 0 } else { f.shingle }, an.analyze(query));
        if terms.is_empty() {
            return Ok(none());
        }
        limits::check_clauses(terms.len())?;
        let last = terms.pop().map(|t| t.term).unwrap_or_default();
        let tf = st.seg.text_field(f, &self.index.analyzers)?;
        let (dc, ttf) = if need { self.field_stats(f)? } else { (0, 0) };
        let mut parts = Combiner::new(rows, need);
        for t in &terms {
            parts.push(self.term_res(st, &tf, f, &t.term, boost, dc, ttf, need)?);
        }
        // the last term is a prefix: on a search_as_you_type field it is a term of the ._index_prefix field
        let prefix_field = self
            .mapping
            .get(&format!("{}._index_prefix", f.source_path))
            .filter(|_| matches!(f.ty, FType::SearchAsYouType { .. }));
        let last_res = match prefix_field {
            Some(pf) => {
                // ES: ConstantScore(<field>._index_prefix:<prefix>) — the score equals boost
                let ptf = st.seg.text_field(pf, &self.index.analyzers)?;
                let mut docs = RoaringBitmap::new();
                if let Some(p) = ptf.term(&last) {
                    for d in &p.docs {
                        if st.live(*d) {
                            docs.insert(*d);
                        }
                    }
                }
                let scores = need.then(|| const_scores(&docs, rows, boost));
                Res { docs, scores }
            }
            None => {
                let mut docs = tf.docs_of(tf.prefix(&last).map(|t| t.0), rows)?;
                if let Some(d) = &st.deletes {
                    docs -= &**d;
                }
                let scores = need.then(|| const_scores(&docs, rows, boost));
                Res { docs, scores }
            }
        };
        parts.push(last_res);
        parts.finish(more.and, more.msm.as_ref())
    }
}

/// Nothing matched.
fn no_rows(rows: u32, need: bool) -> Res {
    Res {
        docs: RoaringBitmap::new(),
        scores: need.then(|| vec![0.0; rows as usize]),
    }
}

/// The postings of several terms as those of one: the positions of each document in order.
fn union_postings<'t>(tf: &TextField, terms: impl Iterator<Item = &'t str>) -> crate::text::Postings {
    let mut merged: Vec<(u32, &[u32])> = Vec::new();
    for t in terms {
        if let Some(p) = tf.term(t) {
            merged.extend(p.docs.iter().enumerate().map(|(i, d)| (*d, p.positions_of(i))));
        }
    }
    merged.sort_unstable_by_key(|m| m.0);
    let mut union = crate::text::Postings::default();
    for (d, pos) in merged {
        if union.docs.last() != Some(&d) {
            union.docs.push(d);
            union.pos_start.push(union.positions.len() as u32);
        }
        union.positions.extend_from_slice(pos);
    }
    union.pos_start.push(union.positions.len() as u32);
    for i in 0..union.docs.len() {
        let (a, b) = (union.pos_start[i] as usize, union.pos_start[i + 1] as usize);
        union.positions[a..b].sort_unstable();
    }
    union
}

pub(crate) fn value_text(v: &J) -> String {
    json_text(v)
}

/// minimum_should_match: integer, negative, percentage.
pub(crate) fn parse_msm(v: &J, n: i64) -> EsResult<i64> {
    let s = match v {
        J::Number(x) => x.to_string(),
        J::String(s) => s.trim().to_string(),
        _ => return Err(EsError::parsing("minimum_should_match malformed")),
    };
    if !s.contains('<') {
        return msm_count(&s, n);
    }
    let rules = s.split('<').map(str::trim).collect::<Vec<_>>().join("<");
    let mut count = n;
    for rule in rules.split_whitespace() {
        let invalid = || EsError::parsing(format!("invalid minimum_should_match [{s}]"));
        let (bound, spec) = rule.split_once('<').ok_or_else(invalid)?;
        if n <= bound.parse::<i64>().map_err(|_| invalid())? {
            break;
        }
        count = msm_count(spec, n)?;
    }
    Ok(count)
}

fn msm_count(s: &str, n: i64) -> EsResult<i64> {
    let whole = |s: &str| {
        s.parse::<i32>().map(i64::from).map_err(|_| {
            let why = format!("For input string: \"{s}\"");
            EsError::new(400, "number_format_exception", why)
        })
    };
    let r = if let Some(p) = s.strip_suffix('%') {
        let p = whole(p)?;
        let x = n * p / 100;
        if p < 0 {
            n + x
        } else {
            x
        }
    } else {
        let x = whole(s)?;
        if x < 0 {
            n + x
        } else {
            x
        }
    };
    Ok(r.max(0))
}

/// How many of the `n` words of a full-text query must match; more than there are: nothing does. (A query of one word is
/// that word, and with `and` there is nothing to choose from.)
pub(crate) fn words_least(msm: Option<&J>, and: bool, n: usize) -> EsResult<i64> {
    let given = |of: i64| Ok::<_, EsError>(msm.map(|v| parse_msm(v, of)).transpose()?.unwrap_or(0));
    let n = n as i64;
    Ok(match and {
        // (nothing to choose from: what is given is not even read)
        _ if n <= 1 => n,
        true if given(0)? > 0 => n + 1,
        true => n,
        false => given(n)?.max(1),
    })
}

/// Combines the parts of a full-text query (OR with minimum_should_match, or AND); scores are summed
/// in the order the parts arrive (f64). Scores are folded into one accumulator as each part is pushed,
/// so the number of rows-sized buffers alive does not grow with the number of terms.
struct Combiner {
    rows: u32,
    need: bool,
    /// the only part so far, kept whole: a single-part query returns it untouched
    first: Option<Res>,
    docs: Vec<RoaringBitmap>,
    acc: Option<Vec<f64>>,
}

impl Combiner {
    fn new(rows: u32, need: bool) -> Self {
        Combiner {
            rows,
            need,
            first: None,
            docs: Vec::new(),
            acc: None,
        }
    }

    fn absorb(&mut self, r: Res) {
        if self.need {
            if let Some(rs) = &r.scores {
                let acc = self.acc.get_or_insert_with(|| vec![0f64; self.rows as usize]);
                for d in &r.docs {
                    acc[d as usize] += rs[d as usize] as f64;
                }
            }
        }
        self.docs.push(r.docs);
    }

    fn push(&mut self, r: Res) {
        if self.first.is_none() && self.docs.is_empty() {
            self.first = Some(r);
            return;
        }
        if let Some(f) = self.first.take() {
            self.absorb(f);
        }
        self.absorb(r);
    }

    fn finish(mut self, and: bool, msm: Option<&J>) -> EsResult<Res> {
        let n = (self.docs.len() + self.first.is_some() as usize) as i64;
        let min = words_least(msm, and, n as usize)?;
        if min > n {
            return Ok(no_rows(self.rows, self.need));
        }
        if let Some(f) = self.first.take() {
            if min <= 1 {
                // a single part: the result without recomputation
                return Ok(f);
            }
            self.absorb(f);
        }
        // documents: bitmap operations (the parts are already without deleted rows)
        let docs = if min <= 1 {
            let mut u = RoaringBitmap::new();
            for p in &self.docs {
                u |= p;
            }
            u
        } else if min >= n {
            let mut it = self.docs.iter();
            let mut x = it.next().cloned().unwrap_or_default();
            for p in it {
                x &= p;
            }
            x
        } else {
            let mut counts = vec![0u16; self.rows as usize];
            for p in &self.docs {
                for d in p {
                    counts[d as usize] += 1;
                }
            }
            RoaringBitmap::from_sorted_iter(
                counts
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| **c as i64 >= min)
                    .map(|(d, _)| d as u32),
            )
            .unwrap_or_default()
        };
        let rows = self.rows as usize;
        let scores = self.need.then(|| match self.acc {
            Some(s) => s.into_iter().map(|x| x as f32).collect(),
            None => vec![0f32; rows],
        });
        Ok(Res { docs, scores })
    }
}

/// Phrase frequency: exact (slop = 0) — number of occurrences; with slop — sum of 1/(1+distance) (SloppyPhraseMatcher).
/// More pairs of a place of the first word and a word of the phrase than this: the places go as bits.
const MANY_PAIRS: usize = if cfg!(test) { 64 } else { 1 << 16 };

/// The positions of the first word where the whole phrase is, ascending.
pub(crate) fn phrase_starts(pos: &[&[u32]], offs: &[u32], mut f: impl FnMut(u32)) {
    let (first, off) = (pos[0], offs[0] as i64);
    let span = match (first.first(), first.last()) {
        (Some(a), Some(b)) => (b - a) as usize + 1,
        _ => return,
    };
    let few = first.len().saturating_mul(pos.len()) <= MANY_PAIRS;
    if few || span / 64 >= first.len() {
        'p: for &p0 in first {
            let start = p0 as i64 - off;
            if !few {
                crate::util::paced(1);
            }
            for k in 1..pos.len() {
                if k % 64 == 0 {
                    crate::util::paced(64);
                }
                if pos[k].binary_search(&((start + offs[k] as i64) as u32)).is_err() {
                    continue 'p;
                }
            }
            f(p0);
        }
        return;
    }
    // bit `i` stands for a phrase that starts at `base + i`
    let base = first[0] as i64;
    let mut on = vec![0u64; span.div_ceil(64)];
    first.iter().for_each(|p| {
        let i = (*p as i64 - base) as usize;
        on[i / 64] |= 1 << (i % 64);
    });
    // (the bits of the list looked at last: one word may be the whole phrase)
    let mut last: Option<(*const u32, usize, Vec<u64>, i64)> = None;
    for (n, (l, o)) in pos.iter().zip(offs).enumerate().skip(1) {
        if n.is_multiple_of(1024) {
            crate::util::in_time();
        }
        if l.is_empty() {
            return;
        }
        let of = match last.take() {
            Some(x) if x.0 == l.as_ptr() && x.1 == l.len() => x,
            _ => {
                let from = l[0] as i64;
                let mut bits = vec![0u64; ((l[l.len() - 1] - l[0]) as usize + 1).div_ceil(64)];
                l.iter().for_each(|p| {
                    let i = (*p as i64 - from) as usize;
                    bits[i / 64] |= 1 << (i % 64);
                });
                (l.as_ptr(), l.len(), bits, from)
            }
        };
        // the word belongs to the start `i` when it is at `i + shift` of its bits
        let shift = base - off + *o as i64 - of.3;
        let bits = &of.2;
        let word = |w: i64| {
            if w < 0 {
                0
            } else {
                bits.get(w as usize).copied().unwrap_or(0)
            }
        };
        let (whole, part) = (shift.div_euclid(64), shift.rem_euclid(64) as u32);
        let mut any = 0;
        for (i, x) in on.iter_mut().enumerate() {
            let w = i as i64 + whole;
            let there = match part {
                0 => word(w),
                _ => word(w) >> part | word(w + 1) << (64 - part),
            };
            *x &= there;
            any |= *x;
        }
        if any == 0 {
            return;
        }
        last = Some(of);
    }
    let there = |i: usize| on[i / 64] >> (i % 64) & 1 == 1;
    for p in first.iter().filter(|p| there((**p as i64 - base) as usize)) {
        f(*p); // (a place that has the first word twice counts twice)
    }
}

pub(crate) fn phrase_freq(pos: &[&[u32]], offs: &[u32], slop: u32, repeats: &Repeats) -> f32 {
    if slop == 0 {
        let mut n = 0;
        phrase_starts(pos, offs, |_| n += 1);
        return n as f32;
    }
    // Lucene SloppyPhraseMatcher (`Sloppy`; here without repeated terms and what they need):
    // queue of positions by (position, offset, order), minimizing match length, weight 1/(1+length)
    let n = pos.len();
    if pos.iter().any(|p| p.is_empty()) {
        return 0.0;
    }
    // (and not of so many words that a queue made anew at every step takes long)
    if !repeats.is_empty() || n > 16 {
        return Sloppy::new(pos, offs, slop, repeats).freq();
    }
    let mut idx = vec![0usize; n];
    let mut cur: Vec<i64> = (0..n).map(|k| pos[k][0] as i64 - offs[k] as i64).collect();
    let mut end = cur.iter().copied().max().unwrap_or(0);
    let mut inq = vec![true; n];
    let key = |cur: &[i64], k: usize| (cur[k], offs[k], k);
    let pop = |cur: &[i64], inq: &mut [bool]| -> Option<usize> {
        let k = (0..n).filter(|k| inq[*k]).min_by_key(|k| key(cur, *k))?;
        inq[k] = false;
        Some(k)
    };
    let top = |cur: &[i64], inq: &[bool]| -> Option<i64> {
        (0..n).filter(|k| inq[*k]).min_by_key(|k| key(cur, *k)).map(|k| cur[k])
    };
    let mut freq = 0f32;
    let slop = slop as i64;
    let mut positioned = true;
    while positioned {
        let Some(mut pp) = pop(&cur, &mut inq) else { break };
        let mut match_len = end - cur[pp];
        let mut next = top(&cur, &inq).unwrap_or(i64::MAX);
        let mut found = false;
        loop {
            // advancePP
            idx[pp] += 1;
            let Some(&p) = pos[pp].get(idx[pp]) else {
                positioned = false;
                break;
            };
            cur[pp] = p as i64 - offs[pp] as i64;
            if cur[pp] > end {
                end = cur[pp];
            }
            if cur[pp] > next {
                inq[pp] = true;
                if match_len <= slop {
                    found = true;
                    break;
                }
                let Some(q) = pop(&cur, &mut inq) else { break };
                pp = q;
                next = top(&cur, &inq).unwrap_or(i64::MAX);
                match_len = end - cur[pp];
            } else {
                match_len = match_len.min(end - cur[pp]);
            }
        }
        if found || (!positioned && match_len <= slop) {
            freq += 1.0 / (1.0 + match_len as f32);
        }
    }
    freq
}

/// Damerau–Levenshtein distance (optimal string alignment), with cutoff by `max`.
/// Edits a fuzzy term is allowed: the explicit number or AUTO by the length of the term.
pub(crate) fn fuzz_edits(fuzz: &Fuzz, term: &str) -> u32 {
    let (low, high) = match fuzz {
        Fuzz::Fixed(n) => return *n,
        Fuzz::None => return 0,
        Fuzz::Auto(low, high) => (*low as usize, *high as usize),
    };
    let length = term.chars().count();
    u32::from(length >= low) + u32::from(length >= high)
}

/// What [`EditWalk::feed`] learned about a term.
#[derive(Debug, PartialEq)]
enum Step {
    /// within the budget: (the distance, the number of characters of the term)
    Match(u32, usize),
    /// over the budget
    Miss,
    /// over the budget, and so is every term that starts with the first `n` bytes of this one
    Dead(usize),
}

/// Where the next term that may still be within the budget starts, after [`EditWalk::feed`] gave `Dead`.
#[derive(Debug, PartialEq)]
enum AfterDead {
    /// at the first term that does not start with the dead bytes
    Run,
    /// at the first term that does not start with the first `n` bytes (the live part before the dead character):
    /// no character after them that sorts above the dead one keeps a term within the budget
    Past(usize),
    /// at the first term `>=` the first `n` bytes followed by this character: every character between the dead one
    /// and it rules out the terms it continues the live part with
    To(usize, char),
}

/// The first index in `lo..hi` for which `pred` does not hold, when it holds for a run from `lo` on.
fn partition(lo: usize, hi: usize, pred: impl Fn(usize) -> bool) -> usize {
    let (mut a, mut b) = (lo, hi);
    while a < b {
        let m = a + (b - a) / 2;
        if pred(m) {
            a = m + 1;
        } else {
            b = m;
        }
    }
    a
}

/// A walk over the sorted terms of a dictionary that tells which are within an edit budget of a query, keeping
/// what it learned about the characters a term shares with the one before.
trait TermWalk {
    /// Forgets the previous term (a new dictionary starts).
    fn reset(&mut self);
    fn feed(&mut self, t: &str) -> Step;
    /// After `feed` gave `Dead`: where the next term that may still be within the budget starts.
    fn after_dead(&self) -> AfterDead;
}

/// The edit distances of a query of at most 63 characters to the prefixes of a term, as bits (the recurrence of
/// [`EditWalk`]'s rows): bit `i` of `r[d]` says that the first `i` characters of the query are within `d` edits
/// of the prefix read. A character then takes a few operations per distance instead of one per query character,
/// and the characters that may follow a live prefix are known exactly (the step of each character of the query;
/// any other character gives a subset of the dead one's step).
struct BitWalk {
    /// the query's length
    m: u32,
    max: usize,
    transpositions: bool,
    /// the query's distinct characters in code point order, each with the bits of its positions (bit `i` for
    /// the `i`-th character, 1-based)
    chars: Vec<(char, u64)>,
    /// positions of ASCII characters, by code
    ascii: [u64; 128],
    /// per character read: the rows after it, the character's position bits, its byte end in the term
    states: Vec<([u64; BitWalk::ROWS], u64, usize)>,
    /// the bytes of the term read last (up to the dead character)
    bytes: Vec<u8>,
}

impl BitWalk {
    /// The largest budget kept in bits.
    const MAX: u32 = 3;
    const ROWS: usize = BitWalk::MAX as usize + 1;

    fn new(q: &[char], max: u32, transpositions: bool) -> BitWalk {
        debug_assert!(q.len() < 64 && max <= Self::MAX);
        let mut chars: Vec<(char, u64)> = Vec::new();
        let mut ascii = [0u64; 128];
        for (i, &c) in q.iter().enumerate() {
            let bit = 1u64 << (i + 1);
            match chars.iter_mut().find(|x| x.0 == c) {
                Some(x) => x.1 |= bit,
                None => chars.push((c, bit)),
            }
            if c.is_ascii() {
                ascii[c as usize] |= bit;
            }
        }
        chars.sort_unstable_by_key(|x| x.0);
        BitWalk {
            m: q.len() as u32,
            max: max as usize,
            transpositions,
            chars,
            ascii,
            states: Vec::new(),
            bytes: Vec::new(),
        }
    }

    /// The bits of the query's positions that hold `c`.
    #[inline]
    fn positions(&self, c: char) -> u64 {
        match self.ascii.get(c as usize) {
            Some(&b) => b,
            None => self.chars.iter().find(|x| x.0 == c).map_or(0, |x| x.1),
        }
    }

    /// The rows before any character: the first `d` characters of the query are `d` edits from nothing.
    #[inline]
    fn start(&self) -> [u64; BitWalk::ROWS] {
        let mut r = [0u64; BitWalk::ROWS];
        for (d, x) in r.iter_mut().enumerate().take(self.max + 1) {
            *x = self.mask((1u64 << (d + 1)) - 1);
        }
        r
    }

    #[inline]
    fn mask(&self, x: u64) -> u64 {
        x & (u64::MAX >> (63 - self.m))
    }

    /// The rows after the character with the positions `pm`, from the rows before it (`prev`) and, for a
    /// transposition, those before the previous character with its positions (`before`).
    #[inline]
    fn step(
        &self,
        prev: &[u64; BitWalk::ROWS],
        pm: u64,
        before: Option<(&[u64; BitWalk::ROWS], u64)>,
    ) -> [u64; BitWalk::ROWS] {
        let mut r = [0u64; BitWalk::ROWS];
        // (a match keeps the distance; a substitution, an insertion, a deletion or the swap of two neighbours
        // adds one)
        r[0] = (prev[0] << 1) & pm;
        for d in 1..=self.max {
            let mut x = ((prev[d] << 1) & pm) | (prev[d - 1] << 1) | prev[d - 1] | (r[d - 1] << 1);
            if let Some((b, bm)) = before {
                x |= (b[d - 1] << 2) & bm & (pm << 1);
            }
            r[d] = x;
        }
        for x in r.iter_mut().take(self.max + 1) {
            *x = self.mask(*x);
        }
        r
    }

    /// The rows before the `k`-th character read (0-based), and those before the one before it with its
    /// positions, for [`BitWalk::step`].
    #[inline]
    fn before(&self, k: usize) -> ([u64; BitWalk::ROWS], Option<([u64; BitWalk::ROWS], u64)>) {
        let prev = if k == 0 { self.start() } else { self.states[k - 1].0 };
        let b = (self.transpositions && k > 0).then(|| {
            let b = if k == 1 { self.start() } else { self.states[k - 2].0 };
            (b, self.states[k - 1].1)
        });
        (prev, b)
    }
}

impl TermWalk for BitWalk {
    fn reset(&mut self) {
        self.states.clear();
        self.bytes.clear();
    }

    fn feed(&mut self, t: &str) -> Step {
        let tb = t.as_bytes();
        let shared = self.bytes.iter().zip(tb).take_while(|(a, b)| a == b).count();
        // the characters the previous term shares, whole ones only
        while self.states.last().is_some_and(|s| s.2 > shared) {
            self.states.pop();
        }
        let mut at = self.states.last().map_or(0, |s| s.2);
        self.bytes.truncate(at);
        if let Some(s) = self.states.last() {
            if s.0[self.max] == 0 {
                return Step::Dead(at);
            }
        }
        for c in t[at..].chars() {
            let k = self.states.len();
            let (prev, before) = self.before(k);
            let pm = self.positions(c);
            let r = self.step(&prev, pm, before.as_ref().map(|(b, m)| (b, *m)));
            let end = at + c.len_utf8();
            self.bytes.extend_from_slice(&tb[at..end]);
            at = end;
            self.states.push((r, pm, end));
            if r[self.max] == 0 {
                return Step::Dead(end);
            }
        }
        let last = self.states.last().map_or_else(|| self.start(), |s| s.0);
        match (0..=self.max).find(|&d| last[d] >> self.m & 1 == 1) {
            Some(d) => Step::Match(d as u32, self.states.len()),
            None => Step::Miss,
        }
    }

    fn after_dead(&self) -> AfterDead {
        let Some(k) = self.states.len().checked_sub(1) else {
            return AfterDead::Run;
        };
        let p = if k == 0 { 0 } else { self.states[k - 1].2 };
        let dead = std::str::from_utf8(&self.bytes[p..])
            .ok()
            .and_then(|s| s.chars().next());
        let Some(dead) = dead else { return AfterDead::Run };
        let (prev, before) = self.before(k);
        let before = before.as_ref().map(|(b, m)| (b, *m));
        let next = self
            .chars
            .iter()
            .filter(|x| x.0 > dead)
            .find(|x| self.step(&prev, x.1, before)[self.max] != 0);
        match next {
            Some(x) => AfterDead::To(p, x.0),
            None => AfterDead::Past(p),
        }
    }
}

impl TermWalk for EditWalk<'_> {
    fn reset(&mut self) {
        EditWalk::reset(self)
    }
    fn feed(&mut self, t: &str) -> Step {
        EditWalk::feed(self, t)
    }
    fn after_dead(&self) -> AfterDead {
        EditWalk::after_dead(self)
    }
}

/// Edit distances from one query term to the terms of a sorted dictionary, fed in order. The dynamic
/// programming matrix runs over the characters of the dictionary term (one row per character), so the rows of
/// the prefix a term shares with the previous one are kept, and a prefix whose row is already over the budget
/// rules out every term that starts with it (the minimum of a row never decreases further down). The
/// distance is optimal string alignment, like [`EditRows::distance`], which is the same matrix transposed:
/// the distance is exact whenever it is within the budget.
struct EditWalk<'q> {
    q: &'q [char],
    max: u32,
    transpositions: bool,
    /// row `i` holds the distances of the first `i` characters of `chars` from the first `i - max` to `i + max` of `q`
    /// (from all others it is more than `max`)
    rows: Vec<u32>,
    /// the minimum of each row
    mins: Vec<u32>,
    /// characters of the previous term the rows were computed for
    chars: Vec<char>,
    /// byte end of each of `chars` in that term
    ends: Vec<usize>,
}

impl<'q> EditWalk<'q> {
    fn new(q: &'q [char], max: u32, transpositions: bool) -> EditWalk<'q> {
        let mut w = EditWalk {
            q,
            max,
            transpositions,
            rows: Vec::new(),
            mins: Vec::new(),
            chars: Vec::new(),
            ends: Vec::new(),
        };
        w.reset();
        w
    }

    /// The cells of a row.
    fn band(&self) -> usize {
        2 * self.max as usize + 1
    }

    /// The distance of the first `i` characters of the term from the first `j` of the query; one that is over the budget is
    /// some number that is.
    #[inline]
    fn cell(&self, i: usize, j: usize) -> u32 {
        let max = self.max as usize;
        match (j + max).checked_sub(i) {
            Some(at) if at <= 2 * max && j <= self.q.len() => self.rows[i * self.band() + at],
            _ => self.max + 1,
        }
    }

    /// Forgets the previous term (a new dictionary starts).
    fn reset(&mut self) {
        self.rows.clear();
        let max = self.max as usize;
        self.rows.extend((0..self.band()).map(|at| match at.checked_sub(max) {
            Some(j) if j <= self.q.len() => j as u32,
            _ => self.max + 1,
        }));
        self.mins.clear();
        self.mins.push(0);
        self.chars.clear();
        self.ends.clear();
    }

    fn feed(&mut self, t: &str) -> Step {
        let w = self.band();
        crate::util::paced(1 + t.len() / 16);
        let mut it = t.char_indices().peekable();
        // the rows of the prefix shared with the previous term stay
        let mut k = 0;
        while k < self.chars.len() {
            match it.peek() {
                Some(&(_, c)) if c == self.chars[k] => {
                    it.next();
                    k += 1;
                }
                _ => break,
            }
        }
        self.chars.truncate(k);
        self.ends.truncate(k);
        self.rows.truncate((k + 1) * w);
        self.mins.truncate(k + 1);
        if self.mins[k] > self.max {
            return Step::Dead(if k == 0 { 0 } else { self.ends[k - 1] });
        }
        for (b, c) in it {
            let i = self.chars.len() + 1;
            self.chars.push(c);
            self.ends.push(b + c.len_utf8());
            let over = self.max + 1;
            self.rows.resize((i + 1) * w, over);
            let max = self.max as usize;
            let mut min = over;
            for j in i.saturating_sub(max)..=(i + max).min(self.q.len()) {
                let v = if j == 0 {
                    i as u32
                } else {
                    let cost = (c != self.q[j - 1]) as u32;
                    let mut v = self.cell(i - 1, j) + 1;
                    v = v.min(self.cell(i, j - 1) + 1).min(self.cell(i - 1, j - 1) + cost);
                    if self.transpositions && i > 1 && j > 1 && c == self.q[j - 2] && self.chars[i - 2] == self.q[j - 1]
                    {
                        v = v.min(self.cell(i - 2, j - 2) + 1);
                    }
                    v
                };
                self.rows[i * w + j + max - i] = v;
                min = min.min(v);
            }
            self.mins.push(min);
            if min > self.max {
                return Step::Dead(b + c.len_utf8());
            }
        }
        let ed = self.cell(self.chars.len(), self.q.len());
        if ed <= self.max {
            Step::Match(ed, self.chars.len())
        } else {
            Step::Miss
        }
    }

    /// After `feed` gave `Dead`: the first `d` characters of the term are over the budget, the first `d - 1` (the
    /// live part `P`) are not. A row's minimum is never below the previous row's, so `P`'s row is at the budget;
    /// then a cell of the next row stays within it only by a free substitution from a cell of `P`'s row at the
    /// budget (the character is `q[j - 1]` where `row[j - 1] <= max`) or by a transposition (the character is
    /// `q[j - 2]` where `P` ends with `q[j - 1]` and the row before `P`'s has `row[j - 2] < max`); deletions and
    /// insertions add 1 to cells already at the budget. So the characters that may follow `P` are known, and the
    /// terms that continue `P` with another character (sorting between the dead one and the next allowed one)
    /// are all dead.
    fn after_dead(&self) -> AfterDead {
        let d = self.chars.len();
        // (the cells that may be within the budget)
        let near = |i: usize| i.saturating_sub(self.max as usize)..=(i + self.max as usize).min(self.q.len());
        if d == 0 || self.mins.len() != d + 1 || self.mins[d - 1] != self.max {
            return AfterDead::Run;
        }
        let dead = self.chars[d - 1];
        let mut next: Option<char> = None;
        let mut allow = |c: char| {
            if c > dead && next.is_none_or(|n| c < n) {
                next = Some(c);
            }
        };
        for j in near(d - 1).filter(|j| *j < self.q.len()) {
            if self.cell(d - 1, j) <= self.max {
                allow(self.q[j]);
            }
        }
        if self.transpositions && d >= 2 {
            let last = self.chars[d - 2];
            for j in near(d - 2).filter(|j| j + 1 < self.q.len()) {
                if last == self.q[j + 1] && self.cell(d - 2, j) < self.max {
                    allow(self.q[j]);
                }
            }
        }
        let p = if d >= 2 { self.ends[d - 2] } else { 0 };
        match next {
            Some(c) => AfterDead::To(p, c),
            None => AfterDead::Past(p),
        }
    }
}

/// The words a `fuzzy` query stands for, tested one by one (a highlighter has the words of one text).
pub(crate) struct Near {
    start: Vec<char>,
    rest: Vec<char>,
    max: u32,
    transpositions: bool,
    rows: std::cell::RefCell<EditRows>,
}

impl Near {
    pub(crate) fn of(value: &str, fuzz: &Fuzz, prefix_length: usize, transpositions: bool) -> Near {
        let mut start: Vec<char> = value.chars().collect();
        let rest = start.split_off(prefix_length.min(start.len()));
        Near {
            start,
            rest,
            max: fuzz_edits(fuzz, value),
            transpositions,
            rows: Default::default(),
        }
    }

    pub(crate) fn is(&self, term: &str) -> bool {
        let mut rest = term.chars();
        if !self.start.iter().all(|c| rest.next() == Some(*c)) {
            return false;
        }
        let rest: Vec<char> = rest.take(self.rest.len() + self.max as usize + 1).collect();
        self.rest.len().abs_diff(rest.len()) <= self.max as usize
            && self
                .rows
                .borrow_mut()
                .distance(&rest, &self.rest, self.max, self.transpositions)
                <= self.max
    }
}

/// Edit distance with a budget, over three rolling rows kept between calls: the reference the dictionary walk
/// ([`EditWalk`]) is tested against.
#[derive(Default)]
struct EditRows {
    prev2: Vec<u32>,
    prev: Vec<u32>,
    cur: Vec<u32>,
}

impl EditRows {
    /// Levenshtein distance between `a` and `b`, with adjacent transpositions as one edit when
    /// `transpositions` (optimal string alignment — Lucene's fuzzy automaton). Returns `max + 1` as soon as
    /// the distance is known to exceed `max`.
    fn distance(&mut self, a: &[char], b: &[char], max: u32, transpositions: bool) -> u32 {
        let m = b.len();
        self.prev.clear();
        self.prev.extend(0..=m as u32);
        self.prev2.clear();
        self.prev2.resize(m + 1, 0);
        self.cur.clear();
        self.cur.resize(m + 1, 0);
        for i in 1..=a.len() {
            self.cur[0] = i as u32;
            let mut row_min = self.cur[0];
            for j in 1..=m {
                let cost = (a[i - 1] != b[j - 1]) as u32;
                let mut v = (self.prev[j] + 1).min(self.cur[j - 1] + 1).min(self.prev[j - 1] + cost);
                if transpositions && i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                    v = v.min(self.prev2[j - 2] + 1);
                }
                self.cur[j] = v;
                row_min = row_min.min(v);
            }
            if row_min > max {
                return max + 1;
            }
            std::mem::swap(&mut self.prev2, &mut self.prev);
            std::mem::swap(&mut self.prev, &mut self.cur);
        }
        self.prev[m]
    }
}

/// For highlighting: all query terms for a field (with fuzzy and prefix expansion).
/// Separator of phrase terms in the highlight term list.
pub const PHRASE_SEP: &str = "\u{1}";
/// Before a phrase whose words are marked one by one (a phrase that is evaluated as spans).
pub const WORDS: char = '\u{2}';
/// Before a word of [`highlight_terms`]: any term that starts so.
pub const STARTS: char = '\u{3}';

/// The terms to highlight of a query whose text gives a token graph; `false` when it does not.
fn graph_terms(q: &Q, ctx: &ShardCtx, out: &mut Vec<String>) -> EsResult<bool> {
    // (a phrase with a slop is one phrase for every way through the graph, and those are what is looked for;
    // Elasticsearch marks such a phrase as a whole, and the words of one without a slop, its spans, one by one)
    let sloppy = match q.clone() {
        Q::MatchPhrase {
            field,
            query,
            slop: 0,
            boost,
            analyzer,
        } => Q::MatchPhrase {
            field,
            query,
            slop: 1,
            boost,
            analyzer,
        },
        Q::MatchPhrasePrefix {
            field,
            query,
            slop: 0,
            max_expansions,
            boost,
            analyzer,
        } => Q::MatchPhrasePrefix {
            field,
            query,
            slop: 1,
            max_expansions,
            boost,
            analyzer,
        },
        q => q,
    };
    let (Some(g), Some(field)) = (ctx.graph_query(&sloppy)?, q.searched_field()) else {
        return Ok(false);
    };
    let from = out.len();
    highlight_terms(&g, field, ctx, out)?;
    if let Some(Q::Positional(..)) = ctx.graph_query(q)? {
        for phrase in out[from..].iter_mut().filter(|t| t.contains(PHRASE_SEP)) {
            phrase.insert(0, WORDS);
        }
    }
    Ok(true)
}

/// The words of a `match` or `match_bool_prefix` on the field whose text is no graph, each as the patterns that find
/// it, and the prefix that is searched in another field (of a `search_as_you_type` field).
pub(crate) fn match_words(q: &Q, field: &str, ctx: &ShardCtx<'_>) -> EsResult<(Vec<Vec<String>>, Option<String>)> {
    let mut out = Vec::new();
    let Some(fd) = ctx.mapping.get(field) else {
        return Ok((out, None));
    };
    match q {
        // (one word, as it is indexed)
        Q::Match {
            query, analyzer: None, ..
        }
        | Q::BoolPrefix { query, .. }
            if !fd.norm_ops.is_empty() =>
        {
            let word = fd.normalize(query).into_owned();
            match q {
                Q::Match { .. } => out.push(vec![word]),
                _ => out.push(vec![format!("{STARTS}{word}")]),
            }
        }
        Q::Match {
            query,
            fuzz,
            prefix_length,
            max_expansions,
            transpositions,
            analyzer,
            ..
        } => {
            let an = ctx.search_analyzer(fd, analyzer.as_deref())?;
            let exact = matches!(fuzz, Fuzz::None | Fuzz::Fixed(0));
            for seg in ctx.query_graph(fd.shingle, &an, query) {
                if exact || !(seg.len() == 1 && seg[0].len() == 1) {
                    // (a multi-word synonym is a phrase, highlighted as a whole)
                    out.push(seg.into_iter().map(|alt| alt.join(PHRASE_SEP)).collect());
                    continue;
                }
                let t = &seg[0][0];
                let edits = fuzz_edits(fuzz, t);
                let exp = ctx.fuzzy_expansion(fd, t, edits, *prefix_length, *max_expansions, *transpositions, false)?;
                out.push(exp.terms.iter().map(|x| x.0.clone()).collect());
            }
        }
        Q::BoolPrefix { query, more, .. } => {
            let mut ts = ctx.search_analyzer(fd, more.analyzer.as_deref())?.terms(query);
            let last = ts.pop();
            out.extend(ts.into_iter().map(|t| vec![t]));
            if crate::marks::prefix_apart(fd) {
                return Ok((out, last));
            }
            out.extend(last.map(|t| vec![format!("{STARTS}{t}")]));
        }
        _ => {}
    }
    Ok((out, None))
}

/// How many of the `n` words of a `match` or `match_bool_prefix` must match.
pub(crate) fn words_min(q: &Q, n: usize) -> EsResult<i64> {
    match q {
        Q::Match { msm, and, .. } => words_least(msm.as_ref(), *and, n),
        Q::BoolPrefix { more, .. } => more.min(n),
        _ => Ok(1),
    }
}

pub fn highlight_terms(q: &Q, field: &str, ctx: &ShardCtx<'_>, out: &mut Vec<String>) -> EsResult<()> {
    match q {
        Q::Bool {
            must, should, filter, ..
        } => {
            for x in must.iter().chain(should).chain(filter) {
                highlight_terms(x, field, ctx, out)?;
            }
        }
        Q::DisMax { queries, .. } => {
            for x in queries {
                highlight_terms(x, field, ctx, out)?;
            }
        }
        Q::ConstantScore { filter, .. } => highlight_terms(filter, field, ctx, out)?,
        Q::Nested(n) => highlight_terms(&n.query, field, ctx, out)?,
        Q::Term { field: f, value, .. } if ctx.same_field(f, field) => {
            let text = value_text(value);
            out.push(match ctx.mapping.get(field) {
                Some(f) => f.normalize(&text).into_owned(),
                None => text,
            })
        }
        Q::Match { field: f, .. }
        | Q::MatchPhrase { field: f, .. }
        | Q::MatchPhrasePrefix { field: f, .. }
        | Q::BoolPrefix { field: f, .. }
            if ctx.same_field(f, field) && graph_terms(q, ctx, out)? => {}
        Q::Synonyms { field: f, terms, .. } if ctx.same_field(f, field) => out.extend(terms.iter().cloned()),
        Q::MultiPhrase {
            field: f, positions, ..
        } if ctx.same_field(f, field) => {
            // every phrase it stands for, as long as they are few
            let mut phrases: Vec<String> = vec![String::new()];
            for (i, (terms, _)) in positions.iter().enumerate() {
                let room = 1024 / phrases.len();
                let sep = if i == 0 { "" } else { PHRASE_SEP };
                crate::util::paced(phrases.len());
                crate::memgov::made(phrases.len() * terms.first().map_or(0, |t| t.len() + 1), "highlight");
                if let ([one], _) | ([one, ..], 0 | 1) = (&terms[..], room) {
                    for p in &mut phrases {
                        p.push_str(sep);
                        p.push_str(one);
                    }
                    continue;
                }
                phrases = phrases
                    .iter()
                    .flat_map(|p| terms.iter().take(room.max(1)).map(move |t| format!("{p}{sep}{t}")))
                    .collect();
            }
            out.extend(phrases);
        }
        Q::Match { field: f, .. } if ctx.same_field(f, field) => {
            out.extend(match_words(q, field, ctx)?.0.into_iter().flatten());
        }
        Q::MatchPhrase {
            field: f,
            query,
            analyzer,
            ..
        } if ctx.same_field(f, field) => {
            if let Some(fd) = ctx.mapping.get(f) {
                // a phrase is highlighted as a single fragment (weight matches mode in ES); phrase terms are separated by \u{1}
                let ts = ctx.phrase_analyzer(fd, analyzer.as_deref())?.terms(query);
                if !ts.is_empty() {
                    out.push(ts.join(PHRASE_SEP));
                }
            }
        }
        Q::MultiMatch {
            fields,
            query,
            typ,
            fuzz,
            prefix_length,
            more,
            ..
        } if ctx.multi_match_means(fields, field) => {
            // (a field that several patterns name has its terms once)
            let sub = if typ == "bool_prefix" {
                Q::BoolPrefix {
                    field: field.into(),
                    query: query.clone(),
                    boost: 1.0,
                    more: crate::scoreform::PrefixMore::none(),
                }
            } else {
                Q::Match {
                    field: field.into(),
                    query: query.clone(),
                    and: false,
                    fuzz: fuzz.clone(),
                    prefix_length: *prefix_length,
                    max_expansions: more.max_expansions,
                    transpositions: more.transpositions,
                    msm: None,
                    boost: 1.0,
                    analyzer: more.analyzer.clone(),
                    split_synonyms: false,
                }
            };
            highlight_terms(&sub, field, ctx, out)?;
        }
        Q::BoolPrefix { field: f, .. } if ctx.same_field(f, field) => {
            out.extend(match_words(q, field, ctx)?.0.into_iter().flatten());
        }
        Q::Prefix { field: f, value, .. } if ctx.same_field(f, field) => out.push(match ctx.mapping.get(field) {
            Some(f) => format!("{STARTS}{}", f.normalize(value)),
            None => format!("{STARTS}{value}"),
        }),
        Q::QueryString { ast, opts } => highlight_terms(&*ctx.query_string(ast, opts)?, field, ctx, out)?,
        Q::Named { query, .. } | Q::ScriptScore { query, .. } | Q::Tolerant { query, .. } => {
            highlight_terms(query, field, ctx, out)?
        }
        Q::Boosting { positive, .. } => highlight_terms(positive, field, ctx, out)?,
        Q::Pinned { organic, .. } => highlight_terms(organic, field, ctx, out)?,
        Q::FunctionScore(fs) => highlight_terms(&fs.query, field, ctx, out)?,
        Q::MoreLikeThis(m) => {
            let q = ctx.expand_once(Arc::as_ptr(m) as usize, || m.expand(ctx))?;
            highlight_terms(&q, field, ctx, out)?
        }
        Q::MatchPhrasePrefix {
            field: f,
            query,
            analyzer,
            ..
        } if ctx.same_field(f, field) => {
            if let Some(fd) = ctx.mapping.get(field).filter(|fd| fd.ty.is_text()) {
                let an = ctx.phrase_analyzer(fd, analyzer.as_deref())?;
                let mut terms: Vec<String> = an.analyze(query).into_iter().map(|t| t.term).collect();
                if let Some(last) = terms.last_mut() {
                    last.insert(0, STARTS);
                }
                out.extend(terms);
            }
        }
        Q::MultiTerm { field: f, matcher, .. } if ctx.same_field(f, field) => {
            // the terms the pattern matches in this shard (bounded: highlighting needs a list, not a set of docs)
            if let Some(fd) = ctx.mapping.get(field).filter(|fd| fd.ty.is_text()) {
                for st in &ctx.snap.segs {
                    let tf = st.seg.text_field(fd, &ctx.index.analyzers)?;
                    let terms = tf.terms()?;
                    let ids = terms.matching(matcher).into_iter().take(1024);
                    out.extend(ids.map(|i| terms.get(i as usize).to_string()));
                }
            }
        }
        Q::Fuzzy {
            field: f,
            value,
            fuzz,
            prefix_length,
            max_expansions,
            transpositions,
            ..
        } if ctx.same_field(f, field) => {
            if let Some(fd) = ctx.mapping.get(field).filter(|fd| fd.ty.is_text()) {
                let exp = ctx.fuzzy_expansion(
                    fd,
                    value,
                    fuzz_edits(fuzz, value),
                    *prefix_length,
                    *max_expansions,
                    *transpositions,
                    false,
                )?;
                out.extend(exp.terms.iter().map(|(t, _)| t.clone()));
            }
        }
        _ => {}
    }
    Ok(())
}

/// The bitmap of a sorted postings list. A dense list (a common term) is laid out as bits first and converted
/// container by container: inserting millions of rows one by one cost most of a `match` on such a term.
fn postings_bitmap(docs: &[u32], rows: u32) -> RoaringBitmap {
    if (docs.len() as u64) * 64 < rows as u64 {
        return RoaringBitmap::from_sorted_iter(docs.iter().copied()).unwrap_or_default();
    }
    let mut bytes = vec![0u8; (rows as usize).div_ceil(8)];
    for &d in docs {
        bytes[d as usize / 8] |= 1 << (d % 8);
    }
    RoaringBitmap::from_lsb0_bytes(0, &bytes)
}

#[cfg(test)]
mod postings_bitmap_tests {
    use super::postings_bitmap;

    #[test]
    fn dense_and_sparse_lists_give_the_same_rows() {
        for rows in [1u32, 63, 64, 1000, 70_000, 200_003] {
            for step in [1u32, 2, 7, 100, 5000] {
                let docs: Vec<u32> = (0..rows).step_by(step as usize).collect();
                let got: Vec<u32> = postings_bitmap(&docs, rows).iter().collect();
                assert_eq!(got, docs, "rows {rows} step {step}");
            }
        }
    }
}

#[cfg(test)]
mod limit_tests {
    use super::*;
    use serde_json::json;

    fn err(v: J) -> EsError {
        match parse(&v) {
            Ok(_) => panic!("must be rejected: {v}"),
            Err(e) => e,
        }
    }

    /// Queries whose own keys stand beside the field keep taking them there; the queries of one field refuse
    /// them (as Elasticsearch 9.5.7 does).
    #[test]
    fn keys_beside_the_field() {
        for q in [
            json!({"terms": {"t": ["a"], "boost": 2, "_name": "x"}}),
            json!({"terms": {"boost": 2, "t": ["a"]}}),
            json!({"ids": {"values": ["1"], "boost": 2, "_name": "x"}}),
            json!({"geo_distance": {"p": [1, 2], "distance": "1km", "boost": 2, "_name": "x"}}),
            json!({"geo_bounding_box": {"p": {"top_left": [0, 1], "bottom_right": [1, 0]}, "boost": 2, "_name": "x"}}),
            json!({"more_like_this": {"fields": ["t"], "like": "a b", "boost": 2, "_name": "x"}}),
            json!({"exists": {"field": "t", "boost": 2, "_name": "x"}}),
            json!({"term": {"t": {"value": "a", "boost": 2, "_name": "x"}}}),
        ] {
            if let Err(e) = parse(&q) {
                panic!("{q}: {}", e.reason);
            }
        }
        for (q, why) in [
            (
                json!({"term": {"t": {"value": "a"}, "boost": 2}}),
                "[term] query doesn't support multiple fields, found [t] and [boost]",
            ),
            (
                json!({"prefix": {"t": "a", "_name": "x"}}),
                "[prefix] query doesn't support multiple fields, found [t] and [_name]",
            ),
            (
                json!({"match": {"t": "a", "u": "b"}}),
                "[match] query doesn't support multiple fields, found [t] and [u]",
            ),
            (
                json!({"range": {"n": {"gte": 1}, "boost": 1}}),
                "[range] query does not support [boost]",
            ),
            (
                json!({"terms_set": {"t": {"terms": ["a"], "minimum_should_match_field": "n"}, "boost": 2}}),
                "[terms_set] unknown token [FIELD_NAME]",
            ),
            (
                json!({"terms_set": {"boost": 2, "t": {"terms": ["a"]}}}),
                "[terms_set] unknown token [VALUE_NUMBER]",
            ),
        ] {
            assert_eq!(err(q.clone()).reason, why, "{q}");
        }
        assert!(matches!(parse(&json!({"bool": {}})), Ok(Q::MatchAll(b)) if b == 1.0));
    }

    #[test]
    fn fuzziness_is_auto_or_at_most_two_edits() {
        let fuzz = |v: J| parse_fuzz(Some(&v));
        assert_eq!(fuzz(json!("AUTO")).unwrap(), Fuzz::Auto(3, 6));
        let auto = fuzz(json!("auto:5,9")).unwrap();
        assert_eq!(
            ["мпз1", "abcde", "abcdefgh", "abcdefghi"].map(|term| fuzz_edits(&auto, term)),
            [0, 1, 1, 2]
        );
        for (bad, typ) in [
            ("AUTO:5", "parse_exception"),
            ("AUTO:5,", "parse_exception"),
            ("AUTO:a,9", "parse_exception"),
            ("AUTO:9,5", "illegal_argument_exception"),
            ("AUTO5", "illegal_argument_exception"),
        ] {
            let e = fuzz(json!(bad)).unwrap_err();
            assert_eq!((e.status, e.typ.as_str()), (400, typ), "{bad}");
        }
        assert!(matches!(fuzz(json!(0)), Ok(Fuzz::Fixed(0))));
        assert!(matches!(fuzz(json!(2)), Ok(Fuzz::Fixed(2))));
        assert!(matches!(fuzz(json!("2")), Ok(Fuzz::Fixed(2))));
        assert!(matches!(fuzz(json!("1.0")), Ok(Fuzz::Fixed(1))));
        assert!(matches!(fuzz(json!(1.5)), Ok(Fuzz::Fixed(1))));
        assert!(matches!(parse_fuzz(None), Ok(Fuzz::None)));
        for bad in [
            json!(3),
            json!("3"),
            json!("4000000000"),
            json!(-1),
            json!("x"),
            json!(true),
            json!(1e300),
        ] {
            let e = fuzz(bad.clone()).unwrap_err();
            assert_eq!((e.status, e.typ.as_str()), (400, "illegal_argument_exception"), "{bad}");
        }
        assert!(fuzz(json!(3))
            .unwrap_err()
            .reason
            .contains("Valid edit distances are [0, 1, 2]"));
        let e = err(json!({"match": {"t": {"query": "abc", "fuzziness": "50"}}}));
        assert_eq!(e.status, 400);
    }

    fn base64(b: &[u8]) -> String {
        const ABC: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for c in b.chunks(3) {
            let n = c.iter().fold(0u32, |n, x| n << 8 | *x as u32) << (8 * (3 - c.len()));
            for i in 0..4 {
                out.push(if i > c.len() {
                    '='
                } else {
                    ABC[(n >> (18 - 6 * i) & 63) as usize] as char
                });
            }
        }
        out
    }

    #[test]
    fn clause_count_is_limited_over_the_whole_tree() {
        let terms = |n: usize| -> Vec<J> { (0..n).map(|i| json!({"term": {"k": i}})).collect() };
        assert!(parse(&json!({"bool": {"should": terms(limits::MAX_CLAUSE_COUNT)}})).is_ok());
        // a `wrapper` in a `wrapper`: each is read as JSON of its own
        let mut q = json!({"match_all": {}});
        for n in 0..12 {
            for _ in 0..40 {
                q = json!({"constant_score": {"filter": q}});
            }
            q = json!({"wrapper": {"query": base64(q.to_string().as_bytes())}});
            if n == 0 {
                assert!(parse_q(&q).is_ok());
            }
        }
        assert!(parse_q(&q).unwrap_err().reason.contains("nested depth"));
        let e = err(json!({"bool": {"should": terms(limits::MAX_CLAUSE_COUNT + 1)}}));
        assert_eq!((e.status, e.typ.as_str()), (400, "too_many_nested_clauses"));
        // spread over nested bools and dis_max: still counted together
        let half = limits::MAX_CLAUSE_COUNT / 2 + 1;
        let e =
            err(json!({"bool": {"must": [{"bool": {"filter": terms(half)}}, {"dis_max": {"queries": terms(half)}}]}}));
        assert_eq!(e.typ, "too_many_nested_clauses");
    }

    #[test]
    fn nesting_depth_is_limited() {
        let nest = |depth: usize| {
            let mut q = json!({"match_all": {}});
            for _ in 0..depth {
                q = json!({"bool": {"must": [q]}});
            }
            q
        };
        assert!(parse(&nest(limits::MAX_NESTED_DEPTH)).is_ok());
        let e = err(nest(limits::MAX_NESTED_DEPTH + 1));
        assert_eq!((e.status, e.typ.as_str()), (400, "illegal_argument_exception"));
        assert!(e.reason.contains("[indices.query.bool.max_nested_depth]"));
    }

    fn res(rows: &[u32], scores: Option<Vec<f32>>) -> Res {
        Res {
            docs: rows.iter().copied().collect(),
            scores,
        }
    }

    #[test]
    fn combiner_matches_the_reference_semantics() {
        let rows = 4;
        let parts = || {
            vec![
                res(&[0, 1], Some(vec![1.0, 2.0, 0.0, 0.0])),
                res(&[1, 2], Some(vec![0.0, 0.5, 0.25, 0.0])),
                res(&[1, 3], Some(vec![0.0, 4.0, 0.0, 8.0])),
            ]
        };
        let run = |and: bool, msm: Option<J>| {
            let mut c = Combiner::new(rows, true);
            for p in parts() {
                c.push(p);
            }
            c.finish(and, msm.as_ref()).unwrap()
        };
        let or = run(false, None);
        assert_eq!(or.docs.iter().collect::<Vec<_>>(), vec![0, 1, 2, 3]);
        assert_eq!(or.scores.unwrap(), vec![1.0, 6.5, 0.25, 8.0]);
        let and = run(true, None);
        assert_eq!(and.docs.iter().collect::<Vec<_>>(), vec![1]);
        assert_eq!(and.scores.unwrap()[1], 6.5);
        let two = run(false, Some(json!(2)));
        assert_eq!(two.docs.iter().collect::<Vec<_>>(), vec![1]);

        // a single part is returned untouched; no parts — an empty result with a zero score vector
        let mut c = Combiner::new(rows, true);
        c.push(res(&[2], Some(vec![0.0, 0.0, 3.0, 0.0])));
        let one = c.finish(false, None).unwrap();
        assert_eq!(one.docs.iter().collect::<Vec<_>>(), vec![2]);
        assert_eq!(one.scores.unwrap(), vec![0.0, 0.0, 3.0, 0.0]);
        let none = Combiner::new(rows, true).finish(false, None).unwrap();
        assert!(none.docs.is_empty());
        assert_eq!(none.scores.unwrap(), vec![0.0; 4]);
        // filter context: no score buffers at all
        let mut c = Combiner::new(rows, false);
        c.push(res(&[0], None));
        c.push(res(&[1], None));
        let f = c.finish(false, None).unwrap();
        assert_eq!(f.docs.len(), 2);
        assert!(f.scores.is_none());
    }
}

#[cfg(test)]
mod msm_tests {
    use super::*;

    #[test]
    fn conditional_specs() {
        let min = |spec: &str, n: i64| parse_msm(&serde_json::json!(spec), n).ok();
        for (spec, counts) in [
            ("2<50%", [1, 2, 1, 2, 5]),
            ("2 < -25%", [1, 2, 3, 3, 8]),
            ("2<-1 5<80%", [1, 2, 2, 3, 8]),
        ] {
            for (n, count) in [1, 2, 3, 4, 10].into_iter().zip(counts) {
                assert_eq!(min(spec, n), Some(count), "{spec} of {n}");
            }
        }
        assert_eq!(min("2<", 3), None);
        assert_eq!(min("2<1 3", 3), None);
    }
}

#[cfg(test)]
mod fuzzy_walk_tests {
    use super::*;
    use crate::multiterm::run_len;

    /// `ShardCtx::fuzzy_terms` without the places, which are checked: each names the term in its dictionary, and
    /// every dictionary that has the term is named.
    fn near<'d, D: crate::multiterm::SortedTerms + ?Sized + 'd>(
        dicts: impl Iterator<Item = &'d D> + Clone,
        term: &str,
        edits: u32,
        prefix: usize,
        max: usize,
        trans: bool,
    ) -> Vec<(String, f32)> {
        let all: Vec<&D> = dicts.clone().collect();
        ShardCtx::fuzzy_terms(dicts, term, edits, prefix, max, trans)
            .into_iter()
            .map(|(t, b, at)| {
                let want: Vec<(u32, u32)> = (0..all.len())
                    .filter_map(|d| Some((d as u32, (0..all[d].len()).find(|&i| all[d].get(i) == t)? as u32)))
                    .collect();
                assert_eq!(at, want, "{t:?} near {term:?}");
                (t, b)
            })
            .collect()
    }

    fn lettered(d: &crate::text::PackedTerms) -> crate::multiterm::Lettered<'_, crate::text::PackedTerms> {
        crate::multiterm::Lettered {
            terms: d,
            sets: Arc::new(crate::multiterm::LetterSets::of(d.iter(), 0)),
        }
    }

    /// The expansion as it was computed before the dictionary walk: every term on its own.
    fn reference(dicts: &[Vec<String>], term: &str, edits: u32, prefix: usize, trans: bool) -> Vec<(String, f32)> {
        let q: Vec<char> = term.chars().collect();
        let pre: String = q.iter().take(prefix).collect();
        let mut found: HashMap<String, f32> = HashMap::new();
        let mut rows = EditRows::default();
        for dict in dicts {
            for t in dict.iter().filter(|t| t.starts_with(pre.as_str())) {
                let c: Vec<char> = t.chars().collect();
                let ed = rows.distance(&q, &c, edits, trans);
                if ed <= edits {
                    let b = if ed == 0 {
                        1.0
                    } else {
                        (1.0 - ed as f32 / c.len().min(q.len()).max(1) as f32).max(0.0)
                    };
                    found.insert(t.clone(), b);
                }
            }
        }
        let mut v: Vec<(String, f32)> = found.into_iter().collect();
        v.sort_by(|a, b| {
            b.1.partial_cmp(&a.1)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then(a.0.as_bytes().cmp(b.0.as_bytes()))
        });
        v
    }

    #[test]
    fn walk_finds_what_every_term_on_its_own_finds() {
        // a small alphabet with multi-byte characters, so that terms share prefixes and are near each other
        let alphabet = ['a', 'b', 'c', 'é', 'ж', '😀'];
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut next = move |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        let word = |next: &mut dyn FnMut(usize) -> usize| -> String {
            let len = next(8);
            (0..len).map(|_| alphabet[next(alphabet.len())]).collect()
        };
        for round in 0..300 {
            let dicts: Vec<Vec<String>> = (0..1 + round % 3)
                .map(|_| {
                    let mut d: Vec<String> = (0..next(400)).map(|_| word(&mut next)).collect();
                    d.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
                    d.dedup();
                    d
                })
                .collect();
            let term = word(&mut next);
            for edits in 0..=3 {
                for prefix in [0, 1, 2] {
                    for trans in [true, false] {
                        let got = near(
                            dicts.iter().map(|d| d.as_slice()),
                            &term,
                            edits,
                            prefix,
                            usize::MAX,
                            trans,
                        );
                        let packed: Vec<_> = dicts.iter().map(|d| crate::text::PackedTerms::of(d)).collect();
                        let packed: Vec<_> = packed.iter().map(lettered).collect();
                        let by_letters = near(packed.iter(), &term, edits, prefix, usize::MAX, trans);
                        assert_eq!(got, by_letters, "{term:?} edits {edits} prefix {prefix} trans {trans}");
                        let want = reference(&dicts, &term, edits, prefix, trans);
                        assert_eq!(
                            got.len(),
                            want.len(),
                            "{term:?} edits {edits} prefix {prefix} trans {trans}"
                        );
                        for (g, w) in got.iter().zip(&want) {
                            assert_eq!(g.0, w.0);
                            assert_eq!(g.1.to_bits(), w.1.to_bits());
                        }
                    }
                }
            }
        }
    }

    /// The same over a larger alphabet and longer dictionaries, where most terms die at their second or third
    /// character and the walk seeks past the characters that cannot follow a live prefix.
    #[test]
    fn walk_with_seeks_finds_what_every_term_on_its_own_finds() {
        let alphabet: Vec<char> = "abcdefghijklmnopqrsé😀".chars().collect();
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        for _ in 0..60 {
            let mut word = |n: usize| -> String { (0..n).map(|_| alphabet[next(alphabet.len())]).collect() };
            let mut d: Vec<String> = (0..3000).map(|i| word(1 + i % 9)).collect();
            let term = word(3 + d.len() % 6);
            // near misses of the term
            for k in 0..40 {
                let mut c: Vec<char> = term.chars().collect();
                let at = k % c.len();
                c[at] = alphabet[k % alphabet.len()];
                if k % 3 == 0 {
                    c.remove((at + 1) % c.len());
                }
                d.push(c.into_iter().collect());
            }
            d.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
            d.dedup();
            let dicts = vec![d];
            for edits in 0..=2 {
                for trans in [true, false] {
                    let got = near(dicts.iter().map(|d| d.as_slice()), &term, edits, 0, usize::MAX, trans);
                    let want = reference(&dicts, &term, edits, 0, trans);
                    assert_eq!(got, want, "{term:?} edits {edits} trans {trans}");
                    let packed = crate::text::PackedTerms::of(&dicts[0]);
                    let packed = [lettered(&packed)];
                    let by_letters = near(packed.iter(), &term, edits, 0, usize::MAX, trans);
                    assert_eq!(by_letters, want, "{term:?} edits {edits} trans {trans}");
                }
            }
        }
    }

    /// The characters that may follow a live prefix at the budget.
    #[test]
    fn after_dead_names_the_next_allowed_character() {
        let q: Vec<char> = "abc".chars().collect();
        let mut w = EditWalk::new(&q, 1, true);
        // "x" is at the budget (its row [1, 1, 2, 3]: cells within it at j - 1 = 0, 1, so only 'a' or 'b' may
        // follow), "xz" is dead, and no allowed character sorts above 'z'
        assert_eq!(w.feed("xz"), Step::Dead(2));
        assert_eq!(w.after_dead(), AfterDead::Past(1));
        assert_eq!(w.feed("xa"), Step::Miss);
        assert_eq!(w.feed("xab"), Step::Miss);
        assert_eq!(w.feed("xac"), Step::Dead(3));
        let mut w = EditWalk::new(&q, 1, true);
        assert_eq!(w.feed("x0"), Step::Dead(2));
        assert_eq!(w.after_dead(), AfterDead::To(1, 'a'));
        // exact search: the first character must be the query's
        let mut w = EditWalk::new(&q, 0, false);
        assert_eq!(w.feed("0"), Step::Dead(1));
        assert_eq!(w.after_dead(), AfterDead::To(0, 'a'));
        // a transposition: after "b" (cost 1) the next character may be 'a' ("ba" -> "ab")
        let mut w = EditWalk::new(&q, 1, true);
        assert_eq!(w.feed("b0"), Step::Dead(2));
        assert_eq!(w.after_dead(), AfterDead::To(1, 'a'));
    }

    #[test]
    fn run_len_counts_the_leading_run() {
        let d = ["a", "ab", "abc", "abd", "b", "ba"];
        assert_eq!(run_len(&d, b"a"), 4);
        assert_eq!(run_len(&d[1..], b"ab"), 3);
        assert_eq!(run_len(&d, b"b"), 0);
        assert_eq!(run_len(&d[4..], b"b"), 2);
        assert_eq!(run_len(&d[..0], b"a"), 0);
    }
}

/// The document frequencies of one word in the fields of a blended query (Elasticsearch's `BlendedTermQuery`):
/// fields where the word is from the most frequent down, the first at the largest frequency, each less frequent
/// one at one more than the one before, never above the documents with the field nor the smallest sum of term
/// frequencies; a field without the word keeps none.
pub(crate) fn blend_dfs(dfs: &[u64], stats: &[(u64, u64)]) -> Vec<u64> {
    let mut out = dfs.to_vec();
    let max = dfs.iter().copied().max().unwrap_or(0);
    if dfs.len() < 2 || max == 0 {
        return out;
    }
    let min_ttf = dfs
        .iter()
        .zip(stats)
        .filter(|(d, _)| **d > 0)
        .map(|(_, s)| s.1)
        .min()
        .unwrap_or(u64::MAX);
    let mut order: Vec<usize> = (0..dfs.len()).collect();
    order.sort_by(|a, b| dfs[*b].cmp(&dfs[*a]));
    let mut prev = dfs[order[0]];
    let mut actual = max.min(min_ttf);
    for i in order {
        if dfs[i] == 0 {
            break;
        }
        if prev > dfs[i] {
            actual += 1;
        }
        out[i] = actual.min(stats[i].0).min(min_ttf);
        prev = dfs[i];
    }
    out
}

#[cfg(test)]
mod phrase_starts_tests {
    use super::phrase_starts;

    #[test]
    fn bits_give_what_the_lists_give() {
        let mut s = 11u64;
        let mut next = |n: u64| {
            s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (s >> 33) % n
        };
        let (mut found, mut none) = (0, 0);
        for round in 0..400 {
            let words = 1 + next(12) as usize;
            let density = 2 + next(8);
            let from = next(200) as u32;
            let distinct: Vec<Vec<u32>> = (0..1 + next(3))
                .map(|_| (from..from + 700).filter(|_| next(10) < density).collect())
                .collect();
            let pos: Vec<&[u32]> = (0..words)
                .map(|_| &distinct[next(distinct.len() as u64) as usize][..])
                .collect();
            let mut offs = vec![next(3) as u32];
            for _ in 1..words {
                let o = offs[offs.len() - 1] + next(if round % 5 == 0 { 90 } else { 3 }) as u32;
                offs.push(o);
            }
            let mut got = Vec::new();
            phrase_starts(&pos, &offs, |p| got.push(p));
            let there = |p: u32| (pos.iter().zip(&offs)).all(|(l, o)| l.contains(&(p + o - offs[0])));
            let want: Vec<u32> = pos[0].iter().copied().filter(|p| there(*p)).collect();
            assert_eq!(got, want, "{round}");
            if want.is_empty() {
                none += 1;
            } else {
                found += 1;
            }
        }
        assert!(found > 50 && none > 5, "{found} {none}");
    }
}
