//! The methods that Elasticsearch takes a path with, and its answer to another one.
use crate::http::{Request, Response};
use serde_json::json;

/// The paths (`*`: a name) by their methods, as its header `Allow` tells them. `_query` and `_cache/clear` are also taken
/// with `GET` here.
const METHODS: &[(&str, &[&str])] = &[
    (
        "GET",
        &[
            "*/_ilm/explain",
            "_eql/search/status/*",
            "_query/queries",
            "_reindex/*",
            "_query/queries/*",
            "*/_lifecycle/explain",
            "*/_mapping/field/*",
            "*/_recovery",
            "*/_segments",
            "*/_settings/*",
            "*/_stats",
            "*/_stats/*",
            "_application/search_application",
            "_async_search/status/*",
            "_capabilities",
            "_cat",
            "_cat/aliases",
            "_cat/aliases/*",
            "_cat/allocation",
            "_cat/allocation/*",
            "_cat/circuit_breaker",
            "_cat/circuit_breaker/*",
            "_cat/component_templates",
            "_cat/component_templates/*",
            "_cat/fielddata",
            "_cat/health",
            "_cat/indices",
            "_cat/indices/*",
            "_cat/master",
            "_cat/nodeattrs",
            "_cat/nodes",
            "_cat/pending_tasks",
            "_cat/plugins",
            "_cat/recovery",
            "_cat/recovery/*",
            "_cat/repositories",
            "_cat/segments",
            "_cat/segments/*",
            "_cat/shards",
            "_cat/shards/*",
            "_cat/snapshots",
            "_cat/snapshots/*",
            "_cat/tasks",
            "_cat/templates",
            "_cat/templates/*",
            "_cat/thread_pool",
            "_cat/thread_pool/*",
            "_cat/transforms",
            "_cat/transforms/*",
            "_cluster/health",
            "_cluster/health/*",
            "_cluster/pending_tasks",
            "_cluster/state",
            "_cluster/state/*",
            "_cluster/stats",
            "_component_template",
            "_data_stream",
            "_data_stream/*/_stats",
            "_data_stream/_stats",
            "_enrich/_stats",
            "_enrich/policy",
            "_features",
            "_health_report",
            "_health_report/*",
            "_ilm/policy",
            "_ilm/status",
            "_index_template",
            "_inference",
            "_ingest/geoip/database",
            "_ingest/geoip/stats",
            "_ingest/pipeline",
            "_ingest/processor/grok",
            "_mapping",
            "_mapping/field/*",
            "_nodes",
            "_nodes/*",
            "_nodes/*/stats",
            "_nodes/hot_threads",
            "_nodes/stats",
            "_nodes/usage",
            "_query/view",
            "_query_rules",
            "_recovery",
            "_remote/info",
            "_script_context",
            "_script_language",
            "_segments",
            "_settings/*",
            "_shard_stores",
            "_slm/policy",
            "_slm/stats",
            "_slm/status",
            "_snapshot",
            "_snapshot/*/*/_status",
            "_snapshot/*/_status",
            "_snapshot/_status",
            "_ssl/certificates",
            "_stats",
            "_stats/*",
            "_sql/async/*",
            "_sql/async/status/*",
            "_synonyms",
            "_tasks",
            "_tasks/*",
            "_template",
            "_transform",
            "_transform/*/_stats",
        ],
    ),
    ("GET,DELETE", &["_async_search/*", "_query/async/*", "_eql/search/*"]),
    ("DELETE", &["_sql/async/delete/*"]),
    ("GET,HEAD", &["*/_source/*", "_xpack"]),
    (
        "GET,POST",
        &[
            "*/_analyze",
            "*/_cache/clear",
            "*/_count",
            "*/_eql/search",
            "*/_explain/*",
            "*/_field_caps",
            "*/_flush",
            "*/_mget",
            "*/_msearch",
            "*/_msearch/template",
            "*/_mtermvectors",
            "*/_mvt/*/*/*/*",
            "*/_rank_eval",
            "*/_refresh",
            "*/_reload_search_analyzers",
            "*/_search",
            "*/_search/template",
            "*/_search_shards",
            "*/_terms_enum",
            "*/_termvectors",
            "*/_termvectors/*",
            "*/_validate/query",
            "_aliases",
            "_analyze",
            "_application/search_application/*/_search",
            "_cache/clear",
            "_cat/count",
            "_cat/count/*",
            "_cluster/allocation/explain",
            "_count",
            "_field_caps",
            "_flush",
            "_ingest/pipeline/*/_simulate",
            "_ingest/pipeline/_simulate",
            "_mget",
            "_msearch",
            "_msearch/template",
            "_mtermvectors",
            "_query",
            "_rank_eval",
            "_refresh",
            "_reindex",
            "_render/template",
            "_render/template/*",
            "_resolve/index/*",
            "_scripts/painless/_execute",
            "_search",
            "_search/template",
            "_search_shards",
            "_sql",
            "_sql/translate",
            "_transform/*/_preview",
            "_transform/_preview",
            "_validate/query",
        ],
    ),
    ("GET,POST,DELETE", &["_search/scroll", "_search/scroll/*"]),
    ("GET,POST,PUT", &["*/_mapping"]),
    (
        "GET,POST,PUT,DELETE",
        &[
            "_inference/*",
            "_inference/*/*",
            "_license",
            "_scripts/*",
            "_snapshot/*",
            "_snapshot/*/*",
        ],
    ),
    (
        "GET,POST,PUT,DELETE,HEAD",
        &[
            "*/_alias/*",
            "*/_doc/*",
            "_component_template/*",
            "_index_template/*",
            "_template/*",
        ],
    ),
    ("GET,POST,PUT,HEAD", &["_alias/*"]),
    (
        "GET,PUT",
        &[
            "*/_settings",
            "_alias",
            "_cluster/settings",
            "_data_stream/*/_mappings",
            "_data_stream/*/_settings",
            "_settings",
        ],
    ),
    (
        "GET,PUT,DELETE",
        &[
            "_application/search_application/*",
            "_data_stream/*",
            "_data_stream/*/_lifecycle",
            "_data_stream/*/_options",
            "_enrich/policy/*",
            "_ilm/policy/*",
            "_ingest/geoip/database/*",
            "_ingest/ip_location/database/*",
            "_ingest/pipeline/*",
            "_query/view/*",
            "_query_rules/*",
            "_query_rules/*/_rule/*",
            "_slm/policy/*",
            "_synonyms/*",
            "_synonyms/*/*",
            "_transform/*",
        ],
    ),
    ("GET,PUT,DELETE,HEAD", &["*", "_geoip_database"]),
    ("GET,PUT,HEAD", &["*/_alias"]),
    (
        "POST",
        &[
            "*/_async_search",
            "*/_close",
            "*/_delete_by_query",
            "*/_doc",
            "*/_downsample/*",
            "*/_forcemerge",
            "*/_ilm/remove",
            "*/_ilm/retry",
            "*/_open",
            "*/_pit",
            "*/_rollover",
            "*/_rollover/*",
            "*/_update/*",
            "*/_update_by_query",
            "_application/search_application/*/_render_query",
            "_async_search",
            "_close",
            "_cluster/reroute",
            "_data_stream/_migrate/*",
            "_data_stream/_modify",
            "_data_stream/_promote/*",
            "_delete_by_query/*/_rethrottle",
            "_forcemerge",
            "_ilm/move/*",
            "_ilm/start",
            "_ilm/stop",
            "_index_template/_simulate",
            "_index_template/_simulate/*",
            "_index_template/_simulate_index/*",
            "_open",
            "_query/async",
            "_query/async/*/stop",
            "_query_rules/*/_test",
            "_reindex/*/_cancel",
            "_reindex/*/_rethrottle",
            "_slm/_execute_retention",
            "_slm/start",
            "_slm/stop",
            "_snapshot/*/*/_mount",
            "_snapshot/*/*/_restore",
            "_snapshot/*/_cleanup",
            "_snapshot/*/_verify",
            "_sql/close",
            "_tasks/*/_cancel",
            "_tasks/_cancel",
            "_transform/*/_reset",
            "_transform/*/_schedule_now",
            "_transform/*/_start",
            "_transform/*/_stop",
            "_transform/*/_update",
            "_transform/_upgrade",
            "_transform/set_upgrade_mode",
        ],
    ),
    ("POST,DELETE", &["_pit"]),
    (
        "POST,PUT",
        &[
            "*/_bulk",
            "*/_clone/*",
            "*/_create/*",
            "*/_shrink/*",
            "*/_split/*",
            "_bulk",
            "_enrich/policy/*/_execute",
            "_scripts/*/*",
            "_slm/policy/*/_execute",
        ],
    ),
    ("POST,PUT,DELETE", &["*/_aliases/*"]),
    ("PUT", &["*/_aliases", "_snapshot/*/*/_clone/*"]),
    ("PUT,DELETE", &["*/_block/*"]),
];

/// Of the patterns of a path the one that says most of it: `_snapshot/_status` is no repository.
fn allowed(parts: &[&str]) -> Option<&'static str> {
    let fits = |pattern: &str| {
        let mut literal = 0;
        let mut left = parts.iter();
        for (at, p) in pattern.split('/').enumerate() {
            let part = left.next()?;
            // (an index is no endpoint)
            if p != "*" && p != *part || p == "*" && at == 0 && part.starts_with('_') && *part != "_all" {
                return None;
            }
            literal += (p != "*") as usize;
        }
        left.next().is_none().then_some(literal)
    };
    let all = METHODS
        .iter()
        .flat_map(|(m, paths)| paths.iter().map(move |p| (*m, *p)));
    let best = all.filter_map(|(m, p)| Some((fits(p)?, m))).max_by_key(|(n, _)| *n);
    best.map(|(_, m)| m)
}

/// The answer to a path that is there for other methods only.
pub(crate) fn wrong(req: &Request, parts: &[&str]) -> Option<Response> {
    let methods = allowed(parts)?;
    let m = req.method.as_str();
    if methods.split(',').any(|a| a == m) {
        return None;
    }
    let shown = methods.replace(',', ", ");
    let why = format!(
        "Incorrect HTTP method for uri [{}] and method [{m}], allowed: [{shown}]",
        req.path
    );
    let body = json!({"error": why, "status": 405});
    let mut r = Response::json(405, crate::util_fmt::to_vec(&body));
    r.headers.push(("Allow".into(), methods.into()));
    Some(r)
}

/// The answer to a path that there is no route for.
pub(crate) fn no_handler(req: &Request) -> Response {
    let segments = req.segments();
    let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
    wrong(req, &parts).unwrap_or_else(|| {
        let why = format!("no handler found for uri [{}] and method [{}]", req.path, req.method);
        Response::json(400, crate::util_fmt::to_vec(&json!({ "error": why })))
    })
}
