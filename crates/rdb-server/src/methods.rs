//! The methods that Elasticsearch takes a path with, and its answer to another one.
use crate::http::{Request, Response};
use rdb_common::sync::LazyLock;
use serde_json::json;
use std::collections::HashMap;

/// The paths (`*`: a name) by their methods, as its header `Allow` tells them. `_query` and `_cache/clear` are also taken
/// with `GET` here.
const METHODS: &[(&str, &[&str])] = &[
    (
        "GET",
        &[
            "*/_field_usage_stats",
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
            "*/_shard_stores",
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
            "_lifecycle/stats",
            "_index_template",
            "_inference",
            "_info/*",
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
            "_security/_authenticate",
            "_security/privilege/*",
            "_security/privilege/_builtin",
            "_security/profile/*",
            "_security/role_mapping",
            "_security/service",
            "_security/service/*",
            "_security/service/*/*",
            "_security/service/*/*/credential",
            "_security/user",
            "_security/user/_privileges",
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
    (
        "GET,DELETE",
        &[
            "_async_search/*",
            "_eql/search/*",
            "_query/async/*",
            "_security/privilege/*/*",
        ],
    ),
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
            "_security/_query/role",
            "_security/_query/user",
            "_security/profile/_has_privileges",
            "_security/profile/_suggest",
            "_security/user/_has_privileges",
            "_sql",
            "_sql/translate",
            "_transform/*/_preview",
            "_transform/_preview",
            "_validate/query",
        ],
    ),
    (
        "GET,POST,DELETE",
        &["_search/scroll", "_search/scroll/*", "_security/role"],
    ),
    ("GET,POST,PUT", &["*/_mapping", "_security/privilege"]),
    (
        "GET,POST,PUT,DELETE",
        &[
            "_inference/*",
            "_inference/*/*",
            "_license",
            "_scripts/*",
            "_security/role/*",
            "_security/role_mapping/*",
            "_security/user/*",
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
            "*/_disk_usage",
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
            "_security/privilege/*/_clear_cache",
            "_security/profile/_activate",
            "_security/realm/*/_clear_cache",
            "_security/role/*/_clear_cache",
            "_security/service/*/*/credential/token",
            "_security/service/*/*/credential/token/*/_clear_cache",
            "_slm/_execute_retention",
            "_slm/start",
            "_slm/stop",
            "_snapshot/*/*/_mount",
            "_snapshot/*/*/_restore",
            "_snapshot/*/_analyze",
            "_snapshot/*/_cleanup",
            "_snapshot/*/_verify",
            "_snapshot/*/_verify_integrity",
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
    ("POST,DELETE", &["_cluster/voting_config_exclusions", "_pit"]),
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
            "_security/profile/*/_data",
            "_security/profile/*/_disable",
            "_security/profile/*/_enable",
            "_security/user/*/_disable",
            "_security/user/*/_enable",
            "_security/user/*/_password",
            "_security/user/_password",
            "_slm/policy/*/_execute",
        ],
    ),
    (
        "POST,PUT,DELETE",
        &["*/_aliases/*", "_security/service/*/*/credential/token/*"],
    ),
    ("PUT", &["*/_aliases", "_snapshot/*/*/_clone/*"]),
    ("PUT,DELETE", &["*/_block/*"]),
];

/// The patterns of [`METHODS`] by their parts: every request is looked up in them.
#[derive(Default)]
struct Step {
    next: HashMap<&'static str, Step>,
    any: Option<Box<Step>>,
    /// the methods of the pattern that ends here
    methods: Option<&'static str>,
}

impl Step {
    fn of_all() -> Step {
        let mut root = Step::default();
        for (methods, paths) in METHODS {
            for path in *paths {
                let end = path.split('/').fold(&mut root, |at, part| match part {
                    "*" => &mut **at.any.get_or_insert_default(),
                    _ => at.next.entry(part).or_default(),
                });
                debug_assert!(end.methods.is_none(), "{path} is there twice");
                end.methods = Some(methods);
            }
        }
        root
    }

    fn of_all_once() -> &'static Step {
        static ALL: LazyLock<Step> = LazyLock::new(Step::of_all);
        &ALL
    }

    /// The best pattern from here on: how many of its parts are no `*`, and its methods.
    fn find(&self, parts: &[&str], first: bool) -> Option<(usize, &'static str)> {
        let Some((part, rest)) = parts.split_first() else {
            return self.methods.map(|m| (0, m));
        };
        let literal = self.next.get(part).and_then(|s| s.find(rest, false));
        let literal = literal.map(|(n, m)| (n + 1, m));
        // (an index is no endpoint)
        let any = match first && part.starts_with('_') && *part != "_all" {
            true => None,
            false => self.any.as_ref().and_then(|s| s.find(rest, false)),
        };
        literal.into_iter().chain(any).max_by_key(|(n, _)| *n)
    }
}

/// Of the patterns of a path the one that says most of it: `_snapshot/_status` is no repository.
fn allowed(parts: &[&str]) -> Option<&'static str> {
    Step::of_all_once().find(parts, true).map(|(_, m)| m)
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The pattern that says most of a path, looked for one after the other.
    fn slowly(parts: &[&str]) -> Option<(usize, crate::btree::BTreeSet<&'static str>)> {
        let fits = |p: &str| {
            let of: Vec<&str> = p.split('/').collect();
            let index = !parts.first()?.starts_with('_') || parts[0] == "_all";
            let mut both = of.iter().zip(parts).enumerate();
            (of.len() == parts.len() && both.all(|(i, (a, b))| a == b || *a == "*" && (i > 0 || index)))
                .then(|| of.iter().filter(|a| **a != "*").count())
        };
        let all = METHODS
            .iter()
            .flat_map(|(m, paths)| paths.iter().map(move |p| (*m, *p)));
        let found: Vec<_> = all.filter_map(|(m, p)| Some((fits(p)?, m))).collect();
        let most = found.iter().map(|f| f.0).max()?;
        Some((most, found.iter().filter(|f| f.0 == most).map(|f| f.1).collect()))
    }

    #[test]
    fn the_pattern_that_says_most_is_found() {
        let (mut paths, mut words) = (Vec::new(), vec!["x", "_all", "_none"]);
        for p in METHODS.iter().flat_map(|(_, p)| *p) {
            for with in ["x", "_all", "_status", "_search"] {
                paths.push(p.replace('*', with));
            }
            words.extend(p.split('/').filter(|w| *w != "*"));
        }
        words.sort_unstable();
        words.dedup();
        for a in &words {
            paths.push(a.to_string());
            paths.extend(words.iter().map(|b| format!("{a}/{b}")));
        }
        for p in paths {
            let parts: Vec<&str> = p.split('/').collect();
            let found = Step::of_all_once().find(&parts, true);
            let slow = slowly(&parts);
            assert_eq!(found.map(|f| f.0), slow.as_ref().map(|s| s.0), "{p}");
            assert!(found.is_none_or(|f| slow.unwrap().1.contains(f.1)), "{p}");
        }
    }
}
