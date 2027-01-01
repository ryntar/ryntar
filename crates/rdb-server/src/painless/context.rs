//! Where a script runs: the variables it is given, what it returns, and the functions it has there.

/// A function of a context.
#[derive(Debug)]
pub struct HostFn {
    pub name: &'static str,
    pub params: &'static [&'static str],
    pub ret: &'static str,
}

#[derive(Debug)]
pub struct Context {
    /// as in the list of what is allowed (see [`super::types`])
    pub name: &'static str,
    /// the variables and their types
    pub vars: &'static [(&'static str, &'static str)],
    pub ret: &'static str,
    hosts: &'static [&'static [HostFn]],
}

const fn f(name: &'static str, params: &'static [&'static str], ret: &'static str) -> HostFn {
    HostFn { name, params, ret }
}

const D: &str = "double";
const S: &str = "java.lang.String";
const O: &str = "java.lang.Object";
const WRITE: &str = "org.elasticsearch.script.field.WriteField";

/// Of the contexts with documents.
const DOCS: &[HostFn] = &[f("field", &[S], "def"), f("$", &[S, "def"], "def")];

const SCORE: &[HostFn] = &[
    f("saturation", &[D, D], D),
    f("sigmoid", &[D, D, D], D),
    f("randomScore", &["int"], D),
    f("randomScore", &["int", S], D),
    f("cosineSimilarity", &[O, S], D),
    f("dotProduct", &[O, S], D),
    f("l1norm", &[O, S], D),
    f("l2norm", &[O, S], D),
    f("hamming", &[O, S], D),
    f("maxSimDotProduct", &[O, S], D),
    f("maxSimInvHamming", &[O, S], D),
    f("decayNumericLinear", &[D, D, D, D, D], D),
    f("decayNumericExp", &[D, D, D, D, D], D),
    f("decayNumericGauss", &[D, D, D, D, D], D),
    f(
        "decayGeoLinear",
        &[S, S, S, D, "org.elasticsearch.common.geo.GeoPoint"],
        D,
    ),
    f("decayGeoExp", &[S, S, S, D, "org.elasticsearch.common.geo.GeoPoint"], D),
    f(
        "decayGeoGauss",
        &[S, S, S, D, "org.elasticsearch.common.geo.GeoPoint"],
        D,
    ),
    f("decayDateLinear", &[S, S, S, D, "java.time.ZonedDateTime"], D),
    f("decayDateExp", &[S, S, S, D, "java.time.ZonedDateTime"], D),
    f("decayDateGauss", &[S, S, S, D, "java.time.ZonedDateTime"], D),
];

/// Of the runtime fields.
const PATTERNS: &[HostFn] = &[
    f("grok", &[S], "org.elasticsearch.runtimefields.NamedGroupExtractor"),
    f("dissect", &[S], "org.elasticsearch.runtimefields.NamedGroupExtractor"),
    f(
        "dissect",
        &[S, S],
        "org.elasticsearch.runtimefields.NamedGroupExtractor",
    ),
];

const META: &[HostFn] = &[
    f("field", &[S], WRITE),
    f("$", &[S, "def"], "def"),
    f("metadata", &[], "org.elasticsearch.script.Metadata"),
];
const SOURCE: &[HostFn] = &[
    f("field", &[S], "org.elasticsearch.script.field.SourceMapField"),
    f("$", &[S, "def"], "def"),
];

const EMIT_WORD: &[HostFn] = &[f("emit", &[S], "void")];
const EMIT_LONG: &[HostFn] = &[f("emit", &["long"], "void")];
const EMIT_DOUBLE: &[HostFn] = &[f("emit", &[D], "void")];
const EMIT_BOOL: &[HostFn] = &[f("emit", &["boolean"], "void")];
const EMIT_DATE: &[HostFn] = &[f("emit", &["long"], "void"), f("parse", &["def"], "long")];
const EMIT_POINT: &[HostFn] = &[f("emit", &[D, D], "void")];
const EMIT_SHAPE: &[HostFn] = &[f("emit", &[O], "void")];
const EMIT_MANY: &[HostFn] = &[f("emit", &["java.util.Map"], "void"), f("emit", &[S, O], "void")];

const MAP: &str = "java.util.Map";
const PARAMS: (&str, &str) = ("params", MAP);
const DOC: (&str, &str) = ("doc", MAP);
const STATS: (&str, &str) = ("_termStats", "org.elasticsearch.script.ScriptTermStats");

/// (nothing, but where the score is explained)
const EXPLANATION: (&str, &str) = ("explanation", "org.elasticsearch.script.ScoreScript.ExplanationHolder");

const fn context(
    name: &'static str,
    vars: &'static [(&'static str, &'static str)],
    ret: &'static str,
    hosts: &'static [&'static [HostFn]],
) -> Context {
    Context { name, vars, ret, hosts }
}

const CTX: (&str, &str) = ("ctx", MAP);
const NUMBER: &str = "java.lang.Number";
const EMITS: &[(&str, &str)] = &[PARAMS, DOC];

pub static FILTER: Context = context("filter", &[PARAMS, DOC], "boolean", &[DOCS]);
pub static SCORES: Context = context(
    "score",
    &[PARAMS, DOC, ("_score", D), STATS, EXPLANATION],
    D,
    &[DOCS, SCORE],
);
pub static NUMBER_SORT: Context = context("number_sort", &[PARAMS, DOC, ("_score", D)], D, &[DOCS]);
pub static STRING_SORT: Context = context("string_sort", &[PARAMS, DOC, ("_score", D)], S, &[DOCS]);
pub static VERSION_SORT: Context = context("bytesref_sort", &[PARAMS, DOC, ("_score", D)], "def", &[DOCS]);
pub static SCRIPT_FIELD: Context = context("field", &[PARAMS, DOC], "def", &[DOCS]);
pub static AGGS: Context = context(
    "aggs",
    &[PARAMS, DOC, ("_score", NUMBER), ("_value", "def")],
    "def",
    &[DOCS],
);
pub static AGGS_INIT: Context = context("aggs_init", &[PARAMS, ("state", MAP)], "void", &[]);
pub static AGGS_MAP: Context = context(
    "aggs_map",
    &[PARAMS, DOC, ("_score", D), ("state", MAP)],
    "void",
    &[DOCS],
);
pub static AGGS_COMBINE: Context = context("aggs_combine", &[PARAMS, ("state", MAP)], "def", &[]);
pub static AGGS_REDUCE: Context = context("aggs_reduce", &[PARAMS, ("states", "java.util.List")], "def", &[]);
pub static BUCKET_SCRIPT: Context = context("bucket_aggregation", &[PARAMS], NUMBER, &[]);
pub static BUCKET_SELECTOR: Context = context("aggregation_selector", &[PARAMS], "boolean", &[]);
pub static MOVING_FN: Context = context("moving-function", &[PARAMS, ("values", "double[]")], D, &[]);
pub static TERMS_SET: Context = context("terms_set", &[PARAMS, DOC], NUMBER, &[DOCS]);
pub static INTERVAL: Context = context(
    "interval",
    &[(
        "interval",
        "org.elasticsearch.index.query.IntervalFilterScript.Interval",
    )],
    "boolean",
    &[],
);
pub static UPDATE: Context = context("update", &[PARAMS, CTX], "void", &[META]);
pub static UPDATE_BY_QUERY: Context = context("update_by_query", &[PARAMS, CTX], "void", &[META]);
pub static REINDEX: Context = context("reindex", &[PARAMS, CTX], "void", &[META]);
pub static INGEST: Context = context("ingest", &[PARAMS, CTX], "void", &[META]);
pub static CONDITION: Context = context("processor_conditional", &[PARAMS, CTX], "boolean", &[SOURCE]);
pub static TEST: Context = context("painless_test", &[PARAMS], O, &[SCORE]);

/// For tests: whatever variable they need.
#[cfg(test)]
pub static ANY: Context = context("painless_test", &[PARAMS, CTX, ("state", MAP)], O, &[SCORE]);

/// The context of a name of Elasticsearch.
pub fn named(name: &str) -> Option<&'static Context> {
    static ALL: [&Context; 22] = [
        &FILTER,
        &SCORES,
        &NUMBER_SORT,
        &STRING_SORT,
        &VERSION_SORT,
        &SCRIPT_FIELD,
        &AGGS,
        &AGGS_INIT,
        &AGGS_MAP,
        &AGGS_COMBINE,
        &AGGS_REDUCE,
        &BUCKET_SCRIPT,
        &BUCKET_SELECTOR,
        &MOVING_FN,
        &TERMS_SET,
        &INTERVAL,
        &UPDATE,
        &UPDATE_BY_QUERY,
        &REINDEX,
        &INGEST,
        &CONDITION,
        &TEST,
    ];
    let known = ALL.into_iter().find(|c| c.name == name);
    known.or_else(|| Some(emits(name.strip_suffix("_field")?)).filter(|c| c.name == name))
}

/// The contexts with their methods, as Elasticsearch shows them; of its own ones those that are here.
const SHOWN: &str = include_str!("contexts.json");
/// The contexts of the language `expression`.
const OF_EXPRESSION: [&str; 8] = [
    "aggregation_selector",
    "aggs",
    "bucket_aggregation",
    "field",
    "filter",
    "number_sort",
    "score",
    "terms_set",
];

fn shown() -> serde_json::Value {
    crate::jsonin::from_str(SHOWN).unwrap_or_default()
}

/// `GET /_script_context`.
pub fn listed() -> serde_json::Value {
    serde_json::json!({"contexts": shown()})
}

/// `GET /_script_language`.
pub fn languages() -> serde_json::Value {
    let all = shown();
    let names = all.as_array().into_iter().flatten().filter_map(|c| c["name"].as_str());
    let (texts, painless): (Vec<&str>, Vec<&str>) = names.partition(|n| n.ends_with("template"));
    serde_json::json!({"types_allowed": ["inline", "stored"], "language_contexts": [
        {"language": "expression", "contexts": OF_EXPRESSION},
        {"language": "mustache", "contexts": texts},
        {"language": "painless", "contexts": painless},
    ]})
}

/// `emit` of a runtime field of a type.
pub fn emits(typ: &str) -> &'static Context {
    static ALL: [Context; 9] = [
        context(
            "keyword_field",
            &[PARAMS, DOC, ("values", "java.util.List")],
            "void",
            &[DOCS, EMIT_WORD, PATTERNS],
        ),
        context("long_field", EMITS, "void", &[DOCS, EMIT_LONG, PATTERNS]),
        context("double_field", EMITS, "void", &[DOCS, EMIT_DOUBLE, PATTERNS]),
        context("boolean_field", EMITS, "void", &[DOCS, EMIT_BOOL, PATTERNS]),
        context("date_field", EMITS, "void", &[DOCS, EMIT_DATE, PATTERNS]),
        context("ip_field", EMITS, "void", &[DOCS, EMIT_WORD, PATTERNS]),
        context("geo_point_field", EMITS, "void", &[DOCS, EMIT_POINT, PATTERNS]),
        context("geometry_field", EMITS, "void", &[DOCS, EMIT_SHAPE, PATTERNS]),
        context(
            "composite_field",
            &[PARAMS, DOC, ("values", "java.util.List")],
            "void",
            &[DOCS, EMIT_MANY, PATTERNS],
        ),
    ];
    let of = ALL.iter().find(|c| c.name.strip_suffix("_field") == Some(typ));
    of.unwrap_or(&ALL[0])
}

impl Context {
    /// The bit of what is allowed there.
    pub fn mask(&self) -> u64 {
        super::types::table().context(self.name)
    }

    pub fn host(&self, name: &str, args: usize) -> Option<&'static HostFn> {
        let all = self.hosts.iter().flat_map(|l| l.iter());
        all.into_iter().find(|f| f.name == name && f.params.len() == args)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::painless::types::{table, Ty};

    #[test]
    fn the_types_are_known() {
        let all = [
            &SCORES,
            &AGGS,
            &AGGS_REDUCE,
            &MOVING_FN,
            &INTERVAL,
            &INGEST,
            &CONDITION,
            &TEST,
        ];
        for c in all.into_iter().chain([emits("date"), emits("composite")]) {
            assert_ne!(c.mask(), 1 << 63, "{}", c.name);
            let types = c.vars.iter().map(|v| v.1).chain([c.ret]);
            let hosts = c.hosts.iter().flat_map(|l| l.iter());
            for t in types.chain(hosts.flat_map(|f| f.params.iter().copied().chain([f.ret]))) {
                assert!(table().named(t, u64::MAX).is_some_and(|t| t != Ty::OTHER), "{t}");
            }
        }
    }
}
