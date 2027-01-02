//! Permissions by index: what a credential that does not have its role everywhere may reach.
//!
//! Such a credential ([`Credential::limited`]) has a role outside of indices (`none` or `monitor`, or a role that
//! holds everywhere) and roles on names that match its patterns. Everything rests on one place, [`gate`]: every
//! request passes it on its way to the router, those the server makes to itself (the searches of by-query
//! operations, the documents of `_mget`, a `terms` lookup) included. It
//!
//! * finds the endpoint in [`place`]; what is not in the table is refused, so a new endpoint is closed until it is
//!   classified (a test compares the table with the router);
//! * checks the names in the path as they are written: an alias is permitted by its own name, not by the names of its
//!   indices, and the backing indices of a data stream by the name of the stream;
//! * replaces wildcards, `_all` and a missing index by the permitted names they match, as Elasticsearch does, so what
//!   runs afterwards never sees a name the client may not use.
//!
//! Names in bodies that do not become a request of their own (the headers of `_msearch`, the items of `_bulk`, `FROM`
//! of ES|QL and SQL) are checked where they are read, with [`narrow`] and [`check`].
//!
//! The caller is kept per thread for the time of the request. Work handed to another thread has no caller there, so
//! names are checked before it is handed over.
use crate::api::Server;
#[cfg(test)]
use crate::auth::Credential;
use crate::auth::{required_role, Caller, Role};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::{Catalog, Index};
use crate::util;
use rdb_common::sync::Arc;
use serde_json::Value as J;
use std::borrow::Cow;
use std::cell::RefCell;

thread_local! {
    static CALLER: RefCell<Option<Arc<Caller>>> = const { RefCell::new(None) };
    /// names the server itself uses on behalf of the caller (see [`with_names`])
    static OWN: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// Puts the previous caller back when the request is done.
pub(crate) struct Entered(Option<Arc<Caller>>);

impl Drop for Entered {
    fn drop(&mut self) {
        CALLER.with(|c| c.replace(self.0.take()));
    }
}

/// The requests of this thread are those of `caller` until the guard is dropped.
pub(crate) fn enter(caller: Option<Arc<Caller>>) -> Entered {
    Entered(CALLER.with(|c| c.replace(caller)))
}

/// What scroll and point-in-time contexts are bound to: `None` without authentication.
pub(crate) fn owner() -> Option<Arc<str>> {
    CALLER.with(|c| c.borrow().as_ref().map(|c| c.owner().clone()))
}

/// The caller, for a thread that works on.
pub(crate) fn current() -> Option<Arc<Caller>> {
    CALLER.with(|c| c.borrow().clone())
}

/// A scroll or point-in-time id of a cluster, which holds the context itself: marked as given to the caller.
pub(crate) fn seal(id: String) -> String {
    match owner() {
        Some(owner) => format!("{id}.{}", crate::auth::seal(&owner, &id)),
        None => id,
    }
}

/// An id made by [`seal`] without its mark; `None` if it was given to another client, or is not marked and the caller
/// may not reach every index (it could be made up).
pub(crate) fn unseal(id: &str) -> Option<&str> {
    let Some(cred) = current() else {
        return Some(id.split_once('.').map_or(id, |(i, _)| i));
    };
    match id.split_once('.') {
        Some((i, mark)) => crate::auth::sealed(cred.owner(), i, mark).then_some(i),
        // (opened before the upgrade that brought the marks)
        None => (cred.role >= Role::Read).then_some(id),
    }
}

/// The caller, when it has not the same role everywhere.
fn limited() -> Option<Arc<Caller>> {
    CALLER.with(|c| c.borrow().as_ref().filter(|c| c.limited()).cloned())
}

/// Who the request of this thread comes from.
pub(crate) fn caller() -> Option<Arc<Caller>> {
    CALLER.with(|c| c.borrow().clone())
}

pub(crate) fn is_limited() -> bool {
    CALLER.with(|c| c.borrow().as_ref().is_some_and(|c| c.limited()))
}

/// Runs `work` with `names` permitted besides those of the caller: indices an expression that was checked leads to,
/// which the server then addresses by their own names.
pub(crate) fn with_names<T>(names: impl IntoIterator<Item = String>, work: impl FnOnce() -> T) -> T {
    struct Back(usize);
    impl Drop for Back {
        fn drop(&mut self) {
            OWN.with(|o| o.borrow_mut().truncate(self.0));
        }
    }
    if !is_limited() {
        return work();
    }
    let _back = OWN.with(|o| {
        let mut o = o.borrow_mut();
        let len = o.len();
        o.extend(names);
        Back(len)
    });
    work()
}

/// What an index expression of a request may name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Names {
    /// Indices, aliases and data streams, with wildcards.
    Any,
    /// The same, for an endpoint that matches the names itself instead of resolving the expression.
    Listed,
    /// Exactly one name: a wildcard in it is not expanded.
    One,
    /// Indices only (their deletion).
    Indices,
    /// Indices and data streams by their own names (their aliases are changed).
    Own,
    Aliases,
    Streams,
}

/// Where the names of an endpoint are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Place {
    /// Nothing that belongs to an index or to the cluster's state.
    Open,
    /// Not about single indices: needs this role everywhere.
    Cluster(Role),
    /// Names in these segments of the path.
    Path(&'static [(usize, Names)]),
    /// None in the path, which means all indices: they go in as this segment.
    Insert(usize, Names),
    /// In the body, or in a context the client opened: checked by the handler.
    Handler,
    /// The actions of `POST /_aliases`.
    AliasActions,
    /// The actions of `POST /_data_stream/_modify`.
    StreamActions,
    /// The creation of an index, whose body may name aliases.
    Create,
    /// A rollover, or the copy of an index: names in these segments of the path, and aliases of the new index in the body.
    Rollover(&'static [(usize, Names)]),
    /// Aliases are listed: the handler leaves out those the caller may not see.
    AliasList,
}

/// The classification of every endpoint of the router. `None`: not known, refused.
pub(crate) fn place(method: &str, parts: &[&str]) -> Option<Place> {
    use Names::*;
    use Place::*;
    const FIRST: Place = Path(&[(0, Any)]);
    const FIRST_ONE: Place = Path(&[(0, One)]);
    let monitor = Cluster(if matches!(method, "GET" | "HEAD") {
        Role::Monitor
    } else {
        Role::Admin
    });
    // the role the whole cluster needs for it; a limited credential rarely has it
    let cluster = Cluster(required_role(method, parts));
    Some(match parts {
        [] => Open,
        // ---- the cluster
        ["_cluster", "health", ..] => Cluster(Role::Monitor),
        ["_cluster", "state", ..] => cluster,
        ["_cluster", "settings" | "stats" | "pending_tasks" | "allocation" | "reroute" | "voting_config_exclusions", ..] => {
            monitor
        }
        ["_info", _] => monitor,
        ["_health_report"] | ["_health_report", _] => monitor,
        ["_nodes", ..] | ["_license"] | ["_xpack"] | ["_dashboard", ..] => monitor,
        ["_tasks", .., "_cancel"] => cluster,
        ["_reindex" | "_update_by_query" | "_delete_by_query", _, "_rethrottle"] => cluster,
        ["_reindex", _, "_cancel"] => cluster,
        ["_reindex"] | ["_reindex", _] if method == "GET" => monitor,
        ["_tasks", ..] | ["_index_template" | "_component_template" | "_template", ..] => monitor,
        ["_script_context" | "_script_language"] => cluster,
        ["_ssl", "certificates"] => monitor,
        ["_scripts", ..] | ["_ingest", ..] | ["_snapshot" | "_slm", ..] => cluster,
        ["_ilm", "policy" | "status" | "start" | "stop", ..] => cluster,
        ["_analyze"] => Cluster(Role::Monitor),
        // ---- lists
        ["_cat", "indices" | "count" | "shards" | "segments" | "recovery"] => Insert(2, Any),
        ["_cat", "indices" | "count" | "shards" | "segments" | "recovery", _] => Path(&[(2, Any)]),
        ["_cat", "aliases", ..] => AliasList,
        ["_cat", "snapshots" | "repositories" | "transforms", ..] => cluster,
        ["_cat", ..] => monitor,
        ["_resolve", "index" | "cluster", _] => Path(&[(2, Listed)]),
        ["_resolve", "cluster"] | ["_remote", "info"] | ["_streams", "status"] | ["_xpack", "usage"] => monitor,
        ["_enrich", ..] | ["_inference", ..] | ["_transform", ..] | ["_monitoring", "bulk"] => cluster,
        [_, "_ccr", "info"] | [_, "_rollup", "data"] => FIRST,
        ["_alias" | "_aliases"] if method == "GET" => AliasList,
        ["_alias", _] if matches!(method, "GET" | "HEAD") => AliasList,
        ["_aliases"] => AliasActions,
        ["_data_stream"] => Insert(1, Streams),
        ["_data_stream", "_modify"] => StreamActions,
        ["_data_stream", "_migrate" | "_promote", _] => Path(&[(2, One)]),
        ["_lifecycle", "stats"] => Cluster(Role::Monitor),
        ["_data_stream", _] if method == "PUT" => Path(&[(1, One)]),
        ["_data_stream", "_stats"] => Insert(1, Streams),
        ["_data_stream", _] => Path(&[(1, Streams)]),
        ["_data_stream", _, "_stats" | "_settings" | "_mappings" | "_options" | "_lifecycle"] => Path(&[(1, Streams)]),
        [_, "_lifecycle", "explain"] => FIRST,
        ["_ilm", "move", _] => Path(&[(2, One)]),
        // ---- names in the body or in a context
        ["_msearch", "template"] | ["_mtermvectors"] => Handler,
        ["_rank_eval"] => Insert(0, Any),
        ["_bulk" | "_msearch" | "_mget" | "_reindex" | "_query" | "_sql" | "_pit"] | ["_sql", _] => Handler,
        ["_sql", "async", _] | ["_sql", "async", "status" | "delete", _] => Handler,
        ["_search", "scroll"] | ["_search", "scroll", _] => Handler,
        // (the search of an application is a request of its own, on the indices the application names)
        ["_application", "search_application", _, "_search"] => Handler,
        ["_application", ..] | ["_query_rules", ..] | ["_synonyms", ..] => cluster,
        ["_security", "_authenticate"] if matches!(method, "GET" | "HEAD") => Open,
        ["_security", "user", "_has_privileges"] if matches!(method, "GET" | "POST") => Open,
        ["_security", "user", "_privileges"] if method == "GET" => Open,
        ["_security", "user", "_password"] if matches!(method, "PUT" | "POST") => Open,
        ["_security", ..] if crate::apikeys::is_path(parts) => Open,
        ["_security", ..] => Cluster(Role::Admin),
        ["_render", "template"] | ["_render", "template", _] => cluster,
        ["_search", "template"] => Insert(0, Any),
        ["_async_search"] => Insert(0, Any),
        [_, "_async_search"] => FIRST,
        ["_async_search", _] | ["_async_search", "status", _] => Handler,
        ["_query", "async"] | ["_query", "async", _] | ["_query", "async", _, "stop"] => Handler,
        ["_eql", "search", _] | ["_eql", "search", "status", _] => Handler,
        ["_query", "queries"] | ["_query", "queries", _] => cluster,
        ["_query", "view"] | ["_query", "view", _] => cluster,
        // ---- all indices
        ["_search" | "_count" | "_refresh" | "_flush" | "_forcemerge" | "_field_caps" | "_search_shards"] => {
            Insert(0, Any)
        }
        // (they take no request without names)
        ["_close" | "_open"] => cluster,
        ["_stats" | "_segments" | "_recovery" | "_mapping" | "_settings" | "_shard_stores"] => Insert(0, Any),
        ["_stats" | "_settings", _] | ["_cache", "clear"] => Insert(0, Any),
        ["_validate", "query"] | ["_mapping", "field", _] => Insert(0, Any),
        // ---- one expression in front (a name does not start with `_`)
        [first, ..] if first.starts_with('_') && *first != "_all" => return None,
        [_] => match method {
            "PUT" => Create,
            "DELETE" => Path(&[(0, Indices)]),
            "GET" | "HEAD" => FIRST,
            _ => return None,
        },
        // (the index in the path is the one of lines without their own)
        [_, "_bulk" | "_msearch" | "_mget" | "_mtermvectors"] | [_, "_msearch", "template"] => Handler,
        [_, "_rank_eval"] | [_, "_mvt", _, _, _, _] => FIRST,
        [_, "_search" | "_count" | "_refresh" | "_flush" | "_forcemerge" | "_field_caps" | "_search_shards"] => FIRST,
        [_, "_stats" | "_segments" | "_recovery" | "_mapping" | "_settings" | "_pit" | "_analyze"] => FIRST,
        [_, "_stats" | "_settings", _] | [_, "_cache", "clear"] => FIRST,
        [_, "_validate", "query"] | [_, "_mapping", "field", _] => FIRST,
        [_, "_reload_search_analyzers" | "_disk_usage" | "_field_usage_stats" | "_shard_stores"] => FIRST,
        [_, "_search", "template"] => FIRST,
        [_, "_terms_enum"] | [_, "_eql", "search"] | [_, "_ilm", "explain" | "retry" | "remove"] => FIRST,
        [_, "_delete_by_query" | "_update_by_query"] | [_, "_block", _] | [_, "_close" | "_open"] => FIRST,
        [_, "_ryntar", "termstats"] => FIRST,
        [_, "_doc"] | [_, "_doc" | "_create" | "_update" | "_source" | "_explain", _] => FIRST_ONE,
        [_, "_doc", _, "_update"] | [_, "_termvectors"] | [_, "_termvectors", _] => FIRST_ONE,
        [_, "_rollover"] => Rollover(&[(0, One)]),
        [_, "_rollover", _] => Rollover(&[(0, One), (2, One)]),
        [_, "_clone" | "_shrink" | "_split" | "_downsample", _] => Rollover(&[(0, One), (2, One)]),
        [_, "_alias"] | [_, "_alias", _] if matches!(method, "GET" | "HEAD") => FIRST,
        [_, "_alias" | "_aliases", _] if method == "DELETE" => Path(&[(0, Own), (2, Aliases)]),
        [_, "_alias" | "_aliases", _] => Path(&[(0, Own), (2, One)]),
        _ => return None,
    })
}

/// Whether `cred` has `need` on the index, alias or data stream `name`.
fn permitted(cat: &Catalog, cred: &Caller, need: Role, name: &str) -> bool {
    if cred.role_on(name) >= need || OWN.with(|o| o.borrow().iter().any(|n| n == name)) {
        return true;
    }
    // a backing index follows its data stream (one of the names it goes by: the aliases of it are no reason)
    let streams = cat.meta.get("data_streams");
    let of_stream = |n: &String| cred.role_on(n) >= need && streams.is_some_and(|s| s.contains_key(n));
    streams.is_some() && cat.indices.get(name).is_some_and(|i| i.names().iter().any(of_stream))
}

/// The request of `cred` is refused: the text of Elasticsearch.
pub(crate) fn denied(cred: &Caller, action: (&str, &str), names: &[&str]) -> EsError {
    let (action, privileges) = action;
    let mut reason = format!("action [{action}] is unauthorized for {}", cred.described());
    if names.is_empty() {
        let kind = if action.starts_with("cluster:") || action.contains("_template") {
            "cluster"
        } else {
            "index"
        };
        reason.push_str(&format!(
            ", this action is granted by the {kind} privileges [{privileges}]"
        ));
    } else {
        reason.push_str(&format!(
            " on indices [{}], this action is granted by the index privileges [{privileges}]",
            names.join(",")
        ));
    }
    EsError::new(403, "security_exception", reason)
}

const STATE: (&str, &str) = (
    "cluster:monitor/state",
    "cross_cluster_replication,read_ccr,transport_client,manage_ccr,monitor,manage,all",
);

/// The action Elasticsearch knows the endpoint by, and the privileges that grant it.
fn action(method: &str, parts: &[&str]) -> (&'static str, &'static str) {
    const READ: &str = "read,all";
    const VIEW: &str = "view_index_metadata,manage,all";
    const MONITOR: &str = "monitor,manage,all";
    const MANAGE: &str = "manage,all";
    const STATS: &str = "monitor,cross_cluster_replication,manage,all";
    const SNAPSHOTS: &str = "monitor_snapshot,create_snapshot,manage,all";
    const TEMPLATES: (&str, &str) = (
        "indices:admin/index_template/get",
        "manage_index_templates,monitor,manage,all",
    );
    const MAINTAIN: &str = "maintenance,manage,all";
    const WRITE: (&str, &str) = ("indices:data/write/bulk[s]", "create_doc,create,delete,index,write,all");
    const PIPELINES: &str = "manage_ingest_pipelines,manage_pipeline,manage,all";
    const ENRICH: &str = "manage_enrich,manage,all";
    let endpoint = parts.iter().copied().find(|p| p.starts_with('_') && *p != "_all");
    let get = matches!(method, "GET" | "HEAD");
    match endpoint {
        None if parts.is_empty() => ("cluster:monitor/main", MONITOR),
        None => match method {
            "PUT" => ("indices:admin/create", "create_index,manage,all"),
            "DELETE" => ("indices:admin/delete", "delete_index,manage,all"),
            _ => ("indices:admin/get", VIEW),
        },
        Some("_cat") => match parts.get(1).copied().unwrap_or("") {
            "count" => ("indices:data/read/search", READ),
            "indices" => ("indices:monitor/settings/get", "monitor,view_index_metadata,manage,all"),
            "aliases" => ("indices:admin/aliases/get", VIEW),
            "segments" => ("indices:monitor/segments", MONITOR),
            "recovery" => ("indices:monitor/recovery", MONITOR),
            "shards" => ("indices:monitor/stats", STATS),
            "nodes" => ("cluster:monitor/nodes/info", MONITOR),
            "health" => ("cluster:monitor/health", MONITOR),
            "tasks" => ("cluster:monitor/tasks/lists", MONITOR),
            "templates" | "component_templates" => TEMPLATES,
            "repositories" => ("cluster:admin/repository/get", SNAPSHOTS),
            "snapshots" => ("cluster:admin/snapshot/get", SNAPSHOTS),
            _ => STATE,
        },
        Some(e) => match e {
            "_search" | "_async_search" | "_count" | "_msearch" | "_eql" | "_sql" => ("indices:data/read/search", READ),
            "_query" if parts.get(1) == Some(&"queries") => ("cluster:monitor/xpack/esql/list_queries", "monitor_esql,monitor,manage,all"),
            "_query" => ("indices:data/read/esql/search_shards", READ),
            "_pit" => ("indices:data/read/open_point_in_time", READ),
            "_mget" | "_source" => ("indices:data/read/get", READ),
            "_doc" | "_create" if get => ("indices:data/read/get", READ),
            "_doc" if method == "DELETE" => ("indices:data/write/delete", "delete,write,all"),
            "_doc" | "_create" => ("indices:data/write/index", "create_doc,create,index,write,all"),
            "_update" => ("indices:data/write/update", "index,write,all"),
            "_reindex" | "_update_by_query" | "_delete_by_query" if parts.last() == Some(&"_rethrottle") => {
                ("cluster:admin/reindex/rethrottle", MANAGE)
            }
            "_reindex" if parts.last() == Some(&"_cancel") => ("cluster:admin/reindex/cancel", "cancel_task,manage,all"),
            "_reindex" if get => ("cluster:monitor/reindex/get", MONITOR),
            "_bulk" | "_reindex" => WRITE,
            "_delete_by_query" => ("indices:data/write/delete/byquery", "delete,write,all"),
            "_update_by_query" => ("indices:data/write/update/byquery", "index,write,all"),
            "_explain" => ("indices:data/read/explain", READ),
            "_termvectors" => ("indices:data/read/tv", READ),
            "_mtermvectors" => ("indices:data/read/mtv", READ),
            "_mvt" => ("indices:data/read/xpack/vectortile", READ),
            "_rank_eval" => ("indices:data/read/rank_eval", READ),
            "_field_caps" => ("indices:data/read/field_caps", "view_index_metadata,manage,read,all"),
            "_terms_enum" => ("indices:data/read/xpack/termsenum/list", READ),
            "_validate" => ("indices:admin/validate/query", VIEW),
            "_search_shards" => ("indices:admin/search/search_shards", VIEW),
            "_refresh" => ("indices:admin/refresh", MAINTAIN),
            "_flush" => ("indices:admin/flush", MAINTAIN),
            "_forcemerge" => ("indices:admin/forcemerge", MAINTAIN),
            "_cache" => ("indices:admin/cache/clear", MANAGE),
            "_reload_search_analyzers" => ("indices:admin/reload_analyzers", MANAGE),
            "_mapping" if get => ("indices:admin/mappings/get", VIEW),
            "_mapping" => ("indices:admin/mapping/put", MANAGE),
            "_settings" if get => ("indices:monitor/settings/get", "monitor,view_index_metadata,manage,all"),
            "_settings" => ("indices:admin/settings/update", MANAGE),
            "_alias" | "_aliases" if get => ("indices:admin/aliases/get", VIEW),
            "_alias" | "_aliases" => ("indices:admin/aliases", MANAGE),
            "_analyze" => ("indices:admin/analyze", MANAGE),
            "_block" => ("indices:admin/block/add", MANAGE),
            "_close" => ("indices:admin/close", MANAGE),
            "_open" => ("indices:admin/open", MANAGE),
            "_clone" | "_shrink" | "_split" => ("indices:admin/resize", MANAGE),
            "_downsample" => ("indices:admin/xpack/downsample", MANAGE),
            "_rollover" => ("indices:admin/rollover", "manage_follow_index,manage,all"),
            "_resolve" => ("indices:admin/resolve/index", "view_index_metadata,manage,read,all"),
            "_data_stream" if get => ("indices:admin/data_stream/get", VIEW),
            "_data_stream" if parts.contains(&"_modify") => ("indices:admin/data_stream/modify", MANAGE),
            "_data_stream" if parts.contains(&"_migrate") => ("indices:admin/data_stream/migrate", MANAGE),
            "_data_stream" if parts.contains(&"_promote") => ("indices:admin/data_stream/promote", MANAGE),
            "_data_stream" if parts.len() == 3 => match (parts[2], method) {
                ("_settings", _) => ("indices:admin/data_stream/settings/update", MANAGE),
                ("_mappings", _) => ("indices:admin/data_stream/mappings/update", MANAGE),
                ("_options", "DELETE") => ("indices:admin/data_stream/options/delete", MANAGE),
                ("_options", _) => ("indices:admin/data_stream/options/put", MANAGE),
                (_, "DELETE") => (
                    "indices:admin/data_stream/lifecycle/delete",
                    "manage_data_stream_lifecycle,manage,all",
                ),
                _ => (
                    "indices:admin/data_stream/lifecycle/put",
                    "manage_data_stream_lifecycle,manage,all",
                ),
            },
            "_lifecycle" if parts[0] == "_lifecycle" => ("cluster:monitor/data_stream/lifecycle/stats", MONITOR),
            "_data_stream" if method == "DELETE" => ("indices:admin/data_stream/delete", "delete_index,manage,all"),
            "_data_stream" => ("indices:admin/data_stream/create", "create_index,manage,all"),
            "_segments" => ("indices:monitor/segments", MONITOR),
            "_recovery" => ("indices:monitor/recovery", MONITOR),
            "_field_usage_stats" => ("indices:monitor/field_usage_stats", MONITOR),
            "_shard_stores" => ("indices:monitor/shard_stores", MONITOR),
            "_disk_usage" => ("indices:admin/analyze_disk_usage", MANAGE),
            "_stats" => ("indices:monitor/stats", STATS),
            "_ilm" if get => ("indices:admin/ilm/explain", "manage_ilm,view_index_metadata,manage,all"),
            "_ilm" => ("indices:admin/ilm/manage", MANAGE),
            "_cluster" if parts.get(1) == Some(&"health") => ("cluster:monitor/health", MONITOR),
            "_cluster" if parts.get(1) == Some(&"state") => STATE,
            "_cluster" if parts.get(1) == Some(&"stats") => (
                "cluster:monitor/stats",
                "cross_cluster_search,monitor_stats,monitor,manage,all",
            ),
            "_cluster" if parts.get(1) == Some(&"reroute") => ("cluster:admin/reroute", MANAGE),
            "_cluster" if parts.get(1) == Some(&"voting_config_exclusions") => match method {
                "DELETE" => ("cluster:admin/voting_config/clear_exclusions", MANAGE),
                _ => ("cluster:admin/voting_config/add_exclusions", MANAGE),
            },
            "_info" => ("cluster:monitor/nodes/stats", MONITOR),
            "_cluster" if get => ("cluster:monitor/settings", MONITOR),
            "_health_report" => ("cluster:monitor/health_api", MONITOR),
            "_nodes" => ("cluster:monitor/nodes/info", MONITOR),
            "_tasks" if parts.last() == Some(&"_cancel") => ("cluster:admin/tasks/cancel", "cancel_task,manage,all"),
            "_tasks" => ("cluster:monitor/tasks/lists", MONITOR),
            "_snapshot" if parts.len() < 3 && get => ("cluster:admin/repository/get", SNAPSHOTS),
            "_snapshot" if parts.len() < 3 => ("cluster:admin/repository/put", MANAGE),
            "_snapshot" if get => ("cluster:admin/snapshot/get", SNAPSHOTS),
            "_snapshot" if parts.get(3) == Some(&"_clone") => ("cluster:admin/snapshot/clone", MANAGE),
            "_snapshot" if parts.get(2) == Some(&"_analyze") => ("cluster:admin/repository/analyze", MANAGE),
            "_snapshot" if parts.get(2) == Some(&"_verify_integrity") => {
                ("cluster:admin/repository/verify_integrity", MANAGE)
            }
            "_snapshot" => ("cluster:admin/snapshot", "create_snapshot,manage,all"),
            "_slm" if get => ("cluster:admin/slm/get", "read_slm,manage_slm,manage,all"),
            "_slm" if parts.last() == Some(&"_execute") => ("cluster:admin/slm/execute", "manage_slm,manage,all"),
            "_slm" if method == "DELETE" => ("cluster:admin/slm/delete", "manage_slm,manage,all"),
            "_slm" => ("cluster:admin/slm/put", "manage_slm,manage,all"),
            "_ingest" if parts.get(1) == Some(&"processor") => ("cluster:admin/ingest/processor/grok/get", PIPELINES),
            "_ingest" if get => (
                "cluster:admin/ingest/pipeline/get",
                "read_pipeline,manage_ingest_pipelines,manage_pipeline,manage,all",
            ),
            "_ingest" if method == "DELETE" => ("cluster:admin/ingest/pipeline/delete", PIPELINES),
            "_ingest" => ("cluster:admin/ingest/pipeline/put", PIPELINES),
            "_enrich" => match parts {
                [_, "_stats"] => ("cluster:monitor/xpack/enrich/stats", ENRICH),
                [.., "_execute"] => ("cluster:admin/xpack/enrich/execute", ENRICH),
                _ if get => ("cluster:admin/xpack/enrich/get", ENRICH),
                _ if method == "DELETE" => ("cluster:admin/xpack/enrich/delete", ENRICH),
                _ => ("cluster:admin/xpack/enrich/put", ENRICH),
            },
            "_transform" if get => (
                "cluster:monitor/transform/get",
                "monitor_data_frame_transforms,monitor_transform,manage_data_frame_transforms,manage_transform,monitor,\
                 manage,all",
            ),
            "_transform" => (
                "cluster:admin/transform",
                "manage_data_frame_transforms,manage_transform,manage,all",
            ),
            "_inference" if get || method == "POST" => (
                "cluster:monitor/xpack/inference",
                "monitor_inference,manage_inference,monitor,manage,all",
            ),
            "_inference" => ("cluster:admin/xpack/inference/put", "manage_inference,manage,all"),
            "_script_context" => ("cluster:admin/script_context/get", MANAGE),
            "_script_language" => ("cluster:admin/script_language/get", MANAGE),
            "_ssl" => ("cluster:monitor/xpack/ssl/certificates/get", MONITOR),
            "_scripts" if get => ("cluster:admin/script/get", MANAGE),
            "_scripts" if method == "DELETE" => ("cluster:admin/script/delete", MANAGE),
            "_scripts" => ("cluster:admin/script/put", MANAGE),
            "_synonyms" => {
                let action = match (method, parts.len() > 2, parts.len() > 1) {
                    ("PUT", true, _) => "cluster:admin/synonym_rules/put",
                    ("DELETE", true, _) => "cluster:admin/synonym_rules/delete",
                    (_, true, _) => "cluster:admin/synonym_rules/get",
                    ("PUT", ..) => "cluster:admin/synonyms/put",
                    ("DELETE", ..) => "cluster:admin/synonyms/delete",
                    (.., true) => "cluster:admin/synonyms/get",
                    _ => "cluster:admin/synonyms_sets/get",
                };
                (action, "manage_search_synonyms,manage,all")
            }
            "_license" => ("cluster:monitor/xpack/license/get", MONITOR),
            "_index_template" | "_component_template" | "_template" if get => TEMPLATES,
            "_index_template" | "_component_template" | "_template" => {
                ("indices:admin/index_template/put", "manage_index_templates,manage,all")
            }
            "_security" => crate::service::security_action(method, parts)
                .unwrap_or(("cluster:admin/xpack/security", "manage_security,all")),
            _ if get => ("cluster:monitor", MONITOR),
            _ => ("cluster:admin", "manage,all"),
        },
    }
}

/// An expression that finds nothing and is not an error: for one that is resolved, and for one the endpoint matches
/// against names itself (no name starts with `-`).
fn nothing(names: Names) -> &'static str {
    match names {
        Names::Listed | Names::Aliases | Names::Streams => "-*",
        _ => "*,-*",
    }
}

/// `expr` with its wildcards replaced by the permitted names; a name without permission is an error, or left out
/// with `ignore_unavailable`.
fn expand(
    cat: &Catalog,
    cred: &Caller,
    need: Role,
    act: (&str, &str),
    expr: &str,
    names: Names,
    lenient: bool,
) -> EsResult<String> {
    let ok = |n: &str| permitted(cat, cred, need, n);
    if names == Names::One {
        // (what looks like a list or a wildcard would match a pattern as text and then be read as several names)
        return if ok(expr) && !expr.contains([',', '*', '?']) && !expr.starts_with('-') && expr != "_all" {
            Ok(expr.to_string())
        } else if act.0 == "indices:data/read/get" && expr.contains('*') {
            Err(EsError::illegal(format!(
                "the action {} does not support wildcards; the provided index expression(s) [{expr}] are not allowed",
                act.0
            )))
        } else if act.0 == "indices:data/read/get" && expr.contains(',') {
            Err(EsError::index_not_found(expr))
        } else if act.0 == "indices:admin/aliases" {
            // (the name of a new alias is not called an index)
            Err(denied(cred, act, &[]))
        } else {
            Err(denied(cred, act, &[expr]))
        };
    }
    let mut out: Vec<String> = Vec::new();
    let mut refused: Vec<&str> = Vec::new();
    // (of `out`, and the parts looked at since the last that took names away)
    let there = std::cell::RefCell::new(std::collections::HashSet::<String>::new());
    let mut seen: std::collections::HashSet<&str> = Default::default();
    // (taken away since the last that added names)
    let mut gone: std::collections::HashSet<&str> = Default::default();
    let add = |n: &str, out: &mut Vec<String>| {
        if there.borrow_mut().insert(n.to_string()) {
            out.push(n.to_string());
        }
    };
    let expr = if expr.trim().is_empty() { "*" } else { expr };
    let o = crate::ixopts::now();
    // (each is matched with every name there is)
    if expr.matches(',').count() > MAX_EXPR_PARTS {
        return Err(EsError::illegal(format!(
            "the index expression has more than [{MAX_EXPR_PARTS}] names"
        )));
    }
    for part in expr.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        if let Some(not) = part.strip_prefix('-') {
            // it takes away names found so far, as in Elasticsearch: an index that is also reached through a
            // permitted alias stays. Left to the resolver it would hide that one too
            if !gone.insert(not) {
                continue;
            }
            out.retain(|n| n != not && !util::named(not, n));
            *there.borrow_mut() = out.iter().cloned().collect();
            seen.clear();
            continue;
        }
        if !seen.insert(part) {
            continue;
        }
        gone.clear();
        let part = if part == "_all" { "*" } else { part };
        if !part.contains(['*', '?']) {
            if ok(part) {
                add(part, &mut out);
            } else if !lenient {
                refused.push(part);
            }
            continue;
        }
        if matches!(names, Names::Any | Names::Listed | Names::Indices | Names::Own) {
            for n in cat.indices_like(part, &o).filter(|n| ok(n)) {
                add(n, &mut out);
            }
        }
        if matches!(names, Names::Any | Names::Listed | Names::Aliases) {
            for (n, _) in cat.aliases_like(part, &o).filter(|(n, _)| ok(n)) {
                add(n, &mut out);
            }
        }
        if matches!(names, Names::Any | Names::Listed | Names::Streams | Names::Own) {
            for (n, _) in cat.streams_like(part, &o).filter(|(n, _)| ok(n)) {
                add(n, &mut out);
            }
        }
    }
    if !refused.is_empty() {
        if names == Names::Aliases {
            refused.clear();
        }
        return Err(denied(cred, act, &refused));
    }
    if out.is_empty() && !cred.grants(need) && OWN.with(|o| o.borrow().is_empty()) {
        // (nothing anywhere it could be meant for)
        return Err(denied(cred, act, &[]));
    }
    Ok(if out.is_empty() {
        nothing(names).into()
    } else {
        out.join(",")
    })
}

/// The names and wildcards of one index expression.
const MAX_EXPR_PARTS: usize = 10_000;

/// Whether the caller may not read `name`, which is not a wildcard.
pub(crate) fn denies(srv: &Server, name: &str) -> bool {
    !name.contains(['*', '?']) && limited().is_some_and(|c| !permitted(&srv.cat(), &c, Role::Read, name))
}

/// Whether the caller may still read the indices a context was opened over, by their names or by an alias of them; as if
/// the context was not there, if not.
pub(crate) fn still_read<'a>(srv: &Server, names: impl IntoIterator<Item = &'a str>) -> EsResult<()> {
    let Some(cred) = limited().filter(|c| c.role < Role::Read) else {
        return Ok(());
    };
    let cat = srv.cat();
    for name in names {
        let by_alias = || {
            let mut of = cat.aliases.iter().filter(|(_, m)| m.contains_key(name));
            of.any(|(a, _)| permitted(&cat, &cred, Role::Read, a))
        };
        if !permitted(&cat, &cred, Role::Read, name) && !by_alias() {
            return Err(denied(&cred, action("POST", &["_search"]), &[name]));
        }
    }
    Ok(())
}

/// Whether an index expression made by [`narrow`] leaves nothing to read.
pub(crate) fn is_nothing(expr: &str) -> bool {
    expr == nothing(Names::Any)
}

/// The index expression `expr` (`None`: all indices) as the caller may read it.
pub(crate) fn narrow<'a>(
    srv: &Server,
    method: &str,
    endpoint: &str,
    expr: Option<&'a str>,
) -> EsResult<Option<Cow<'a, str>>> {
    let Some(cred) = limited().filter(|c| c.role < Role::Read) else {
        return Ok(expr.map(Cow::Borrowed));
    };
    let act = action(method, &[endpoint]);
    let e = expand(
        &srv.cat(),
        &cred,
        Role::Read,
        act,
        expr.unwrap_or("_all"),
        Names::Any,
        crate::ixopts::now().ignore_unavailable,
    )?;
    Ok(Some(Cow::Owned(e)))
}

/// A write of a document to `name`, where it goes to after the pipelines.
pub(crate) fn check_write(srv: &Server, name: &str) -> EsResult<()> {
    match limited() {
        Some(c) if !permitted(&srv.cat(), &c, Role::Write, name) => {
            let cat = srv.cat();
            let there = cat.indices.contains_key(name)
                || cat.aliases.contains_key(name)
                || cat.meta.get("data_streams").is_some_and(|d| d.contains_key(name));
            let act = if there {
                action("POST", &["_bulk"])
            } else {
                // (the write would create it)
                ("indices:admin/auto_create", "auto_configure,create_index,manage,all")
            };
            Err(denied(&c, act, &[name]))
        }
        _ => Ok(()),
    }
}

/// The indices on which the caller has `need` only through the filter of the alias `name`.
fn hidden_behind(srv: &Server, cred: &Caller, need: Role, name: &str) -> Vec<String> {
    let cat = srv.cat();
    if !cat.aliases.contains_key(name) {
        return Vec::new();
    }
    let hides = |i: &str| !permitted(&cat, cred, need, i);
    let filtered = cat.alias_filters(name).into_iter().filter(|(_, f)| f.is_some());
    filtered.map(|(i, _)| i).filter(|i| hides(i)).collect()
}

/// Refuses the suggesters that read the dictionaries of whole indices to a caller who reaches an index only through the
/// filter of an alias: they would show the words of the documents it hides. `filtered`: the filter of a point in time.
/// (The completion suggester finds documents and obeys the filter.)
pub(crate) fn check_suggest(srv: &Server, target: &str, suggest: &J, filtered: bool) -> EsResult<()> {
    match limited() {
        Some(_) if crate::suggest::split_by_shard(suggest).0.is_some() => behind_a_filter(srv, target, filtered),
        _ => Ok(()),
    }
}

/// The same for the aggregations that show or count the terms of documents which the search does not find: `terms` with
/// buckets of no document, and `significant_terms` with its background.
pub(crate) fn check_aggs(srv: &Server, target: &str, body: &J, filtered: bool) -> EsResult<()> {
    fn looks_past(aggs: &J, depth: usize) -> bool {
        // (one that is deeper is refused where it is read)
        let Some(named) = aggs.as_object().filter(|_| depth < 200) else {
            return false;
        };
        named
            .values()
            .filter_map(J::as_object)
            .flatten()
            .any(|(kind, x)| match kind.as_str() {
                "aggs" | "aggregations" => looks_past(x, depth + 1),
                "significant_terms" | "significant_text" => true,
                "terms" | "multi_terms" => x.get("min_doc_count").is_some_and(|n| match n {
                    J::String(n) => n.trim().parse::<f64>().is_ok_and(|n| n < 1.0),
                    n => n.as_f64().is_some_and(|n| n < 1.0),
                }),
                _ => false,
            })
    }
    if limited().is_none() || !["aggs", "aggregations"].iter().any(|k| looks_past(&body[*k], 0)) {
        return Ok(());
    }
    behind_a_filter(srv, target, filtered)
}

/// The answer of a search as the caller may see it: its explanations do not count what the filter of an alias hides.
/// `target`: what was searched; `None`: a context that was opened before.
pub(crate) fn explained(srv: &Server, target: Option<&str>, mut r: Response) -> EsResult<Response> {
    const EXPLAINED: &[u8] = b"\"_explanation\"";
    if !is_limited() || target.is_some_and(|t| behind_a_filter(srv, t, false).is_ok()) {
        return Ok(r);
    }
    if r.body.windows(EXPLAINED.len()).any(|w| w == EXPLAINED) {
        let mut v = r.tree()?;
        crate::hitfields::hide_counts(&mut v);
        r.body = crate::util_fmt::to_vec(&v);
    }
    Ok(r)
}

/// Refuses a caller who reaches an index of `target` only through a filter.
fn behind_a_filter(srv: &Server, target: &str, filtered: bool) -> EsResult<()> {
    let Some(cred) = limited() else { return Ok(()) };
    let asked: Vec<&str> = target.split(',').collect();
    let named = |a: &str| asked.iter().any(|p| matches!(*p, "" | "_all") || util::named(p, a));
    let aliases: Vec<String> = srv.cat().aliases.keys().filter(|a| named(a)).cloned().collect();
    match aliases
        .iter()
        .find(|a| !hidden_behind(srv, &cred, Role::Read, a).is_empty())
    {
        Some(a) => Err(denied(&cred, action("GET", &["_search"]), &[a])),
        None if filtered => Err(denied(&cred, action("GET", &["_search"]), &["_pit"])),
        None => Ok(()),
    }
}

/// Refuses a caller who reaches the document `id` only through an alias whose filter hides it. The index behind the
/// alias is not theirs, so the filter holds for reads and writes by id as well as for searches. (Elasticsearch
/// ignores the filter here; it has document level security instead.) A document that does not exist is no secret.
///
/// `need`: what the request does with it. Who may read the whole index, and write through the alias, writes only what the
/// filter shows.
///
/// `last`: what is behind the name of the call before, for the many documents of one request.
pub(crate) fn check_doc(
    srv: &Server,
    need: Role,
    name: &str,
    id: &str,
    routing: Option<&str>,
    last: &mut Option<(String, Vec<String>)>,
) -> EsResult<()> {
    let Some(cred) = limited() else { return Ok(()) };
    if last.as_ref().is_none_or(|(n, _)| n != name) {
        *last = Some((name.to_string(), hidden_behind(srv, &cred, need, name)));
    }
    let behind = last.as_ref().map_or(&[][..], |(_, b)| b);
    if behind.is_empty() {
        return Ok(());
    }
    let routing = srv
        .write_routing(name, routing)
        .unwrap_or_else(|_| routing.map(String::from));
    for index in behind {
        let own = util::url_encode(index);
        let through = shown_through(srv, name, index);
        // none: the searches do not see the document as it is now
        let look = || {
            let mut query = vec![("_source".to_string(), "false".to_string())];
            query.extend(routing.iter().map(|r| ("routing".to_string(), r.clone())));
            let path = format!("/{own}/_doc/{}", util::url_encode(id));
            let (status, doc) = srv.call("GET", &path, query, &J::Null);
            if status == 404 {
                return Some(true);
            }
            // (one search tells both: another could be answered by a copy that is behind)
            let find = serde_json::json!({
                "size": 1, "_source": false, "seq_no_primary_term": true,
                "query": {"bool": {"filter": [{"ids": {"values": [id]}}], "should": [through.filter]}},
            });
            // (on the shard of this document only: others may have one of the same id)
            let shard = routing.clone().unwrap_or_else(|| id.to_string());
            let on = vec![("routing".to_string(), shard)];
            let (_, found) = srv.call("POST", &format!("/{own}/_search"), on, &find);
            let hit = &found["hits"]["hits"][0];
            let now = hit["_seq_no"].is_u64() && hit["_seq_no"] == doc["_seq_no"];
            let named = || {
                hit["matched_queries"]
                    .as_array()
                    .is_some_and(|q| q.iter().any(|q| *q == **SHOWN))
            };
            let shown = || named() && through.routes(id, hit["_routing"].as_str());
            now.then(shown)
        };
        let shown = with_names([index.clone()], || {
            // (a document that is hidden, and that the searches know, costs no refresh however often it is asked for)
            look().or_else(|| {
                srv.call("POST", &format!("/{own}/_refresh"), vec![], &J::Null);
                look()
            })
        });
        if shown != Some(true) {
            return Err(denied(&cred, action("GET", &["_doc"]), &[name]));
        }
    }
    Ok(())
}

/// The name of the filter of an alias in the search of [`check_doc`]. Nobody can know it: a part of the filter may have a
/// name as well, and is not the whole.
static SHOWN: rdb_common::sync::LazyLock<String> = rdb_common::sync::LazyLock::new(crate::util::uuid);

/// What of an index an alias shows.
struct Through {
    filter: J,
    index: Option<Arc<Index>>,
    /// the shards it searches; none: all
    routings: Option<Vec<String>>,
}

fn shown_through(srv: &Server, alias: &str, index: &str) -> Through {
    let cat = srv.cat();
    let filters = cat.alias_filters(alias).remove(index).flatten().unwrap_or_default();
    Through {
        filter: serde_json::json!({"bool": {"should": filters, "minimum_should_match": 1, "_name": *SHOWN}}),
        index: cat.indices.get(index).cloned(),
        routings: cat.alias_routings(alias).remove(index).flatten(),
    }
}

impl Through {
    /// Whether the search routing of the alias leads to the shard of the document.
    fn routes(&self, id: &str, routing: Option<&str>) -> bool {
        let (Some(of), Some(index)) = (&self.routings, &self.index) else {
            return true;
        };
        let at = index.shard_of(id, routing);
        of.iter()
            .flat_map(|r| r.split(','))
            .any(|r| util::shard_for_id(r.trim(), index.shard_count()) == at)
    }
}

/// Whether the caller may know of the index, alias or data stream `name`.
pub(crate) fn visible(cat: &Catalog, name: &str) -> bool {
    limited().is_none_or(|c| permitted(cat, &c, Role::Read, name))
}

/// Whether the index `name` is in a list of everything: the backing indices of data streams are not.
pub(crate) fn listed(cat: &Catalog, name: &str) -> bool {
    let of_stream = || {
        let (streams, i) = (cat.meta.get("data_streams"), cat.indices.get(name));
        streams.is_some_and(|s| i.is_some_and(|i| i.names().iter().any(|n| s.contains_key(n))))
    };
    !is_limited() || (!name.starts_with(".ds-") && !of_stream() && visible(cat, name))
}

/// Checks a request of a limited caller and returns it with the names it may use; `None`: it may run as it is.
#[inline]
pub(crate) fn gate(srv: &Server, req: &Request) -> EsResult<Option<Request>> {
    match limited() {
        None => Ok(None),
        Some(cred) => gate_of(srv, &cred, req),
    }
}

fn gate_of(srv: &Server, cred: &Caller, req: &Request) -> EsResult<Option<Request>> {
    let segments = req.segments();
    let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
    let method = req.method.as_str();
    let need = required_role(method, &parts);
    let mut act = action(method, &parts);
    if matches!(act.0, "indices:data/write/index" | "indices:data/write/delete") && cred.grants(Role::Write) {
        // (with a right to write somewhere Elasticsearch refuses the bulk request it makes of a single write)
        act = action("POST", &["_bulk"]);
    }
    if parts.first() == Some(&"_internal") {
        return Err(denied(cred, ("internal:transport", "none"), &[]));
    }
    if cred.role >= need {
        return Ok(None);
    }
    // (the cluster as a whole, as far as a service account has a privilege for it)
    if crate::service::opens(srv, cred, req, &parts)? {
        return Ok(None);
    }
    let Some(place) = place(method, &parts) else {
        return Err(denied(cred, act, &[]));
    };
    let lenient = crate::ixopts::now().ignore_unavailable;
    let rebuilt = |segments: &[String]| {
        let mut r = req.clone();
        r.path = segments
            .iter()
            .fold(String::new(), |p, s| p + "/" + &util::url_encode(s));
        r
    };
    if parts.last() == Some(&"_bulk") && !cred.grants(Role::Write) {
        return Err(denied(cred, ("indices:data/write/bulk", act.1), &[]));
    }
    // (before it reads anything, another cluster above all)
    if method == "POST" && parts.as_slice() == ["_reindex"] && !cred.grants(Role::Write) {
        return Err(denied(cred, act, &[]));
    }
    // (whatever it names, and also when that is nothing)
    if method == "POST" && matches!(parts.as_slice(), ["_query"] | ["_query", "async"]) && !cred.grants(Role::Read) {
        let act = ("indices:data/read/esql", "read_cross_cluster,read,all");
        return Err(denied(cred, act, &[]));
    }
    // an alias asked for by its name
    if let (true, Some(at)) = (
        act.0 == "indices:admin/aliases/get",
        parts.iter().position(|p| *p == "_alias"),
    ) {
        let cat = srv.cat();
        for a in parts.get(at + 1).into_iter().flat_map(|n| n.split(',')) {
            if !a.contains(['*', '?']) && !a.starts_with('-') && a != "_all" && !permitted(&cat, cred, need, a) {
                return Err(denied(cred, act, &[]));
            }
        }
    }
    let none_allowed = crate::ixopts::now().allow_no_indices;
    let found = |given: &str, e: String| {
        if none_allowed || lenient || e != nothing(Names::Any) {
            return Ok(e);
        }
        // (named as the client wrote it, not as it was narrowed)
        let mut e = EsError::index_not_found(given);
        e.extra.retain(|(k, _)| !k.starts_with("resource."));
        Err(e)
    };
    // these tables read the state of the cluster besides the indices
    let state =
        matches!(parts.as_slice(), ["_cat", "indices" | "shards" | "segments", ..]) && cred.role < Role::Monitor;
    match place {
        Place::Open if parts.is_empty() && cred.role < Role::Monitor => Err(denied(cred, act, &[])),
        Place::Open | Place::Handler | Place::AliasList => Ok(None),
        Place::Cluster(role) if cred.role >= role => Ok(None),
        Place::Cluster(_) => Err(denied(cred, act, &[])),
        Place::Insert(..) if matches!(parts.as_slice(), ["_search"] | ["_async_search"]) && searches_pit(req) => {
            Ok(None)
        }
        Place::Insert(at, names) => {
            let e = expand(&srv.cat(), cred, need, act, "_all", names, lenient);
            if state {
                return Err(denied(cred, STATE, &[]));
            }
            let e = found("_all", e?)?;
            let mut s = segments.clone();
            s.insert(at.min(s.len()), e);
            Ok(Some(rebuilt(&s)))
        }
        Place::Path(list) | Place::Rollover(list) => {
            if matches!(place, Place::Rollover(_)) {
                let body: J = crate::util::read_deep(&req.body).unwrap_or(J::Null);
                let aliases = body.get("aliases").and_then(|a| a.as_object());
                for n in aliases.into_iter().flat_map(|a| a.keys()) {
                    let act = action("PUT", &["_alias"]);
                    expand(&srv.cat(), cred, need, act, n, Names::One, false)?;
                }
            }
            let mut s = segments.clone();
            for &(at, names) in list {
                if names == Names::Indices {
                    // the names put in would hide the wildcard from this check
                    util::check_destructive(&segments[at])?;
                }
                let e = expand(&srv.cat(), cred, need, act, &segments[at], names, lenient)?;
                s[at] = if names == Names::Any {
                    found(&segments[at], e)?
                } else {
                    e
                };
            }
            if state {
                return Err(denied(cred, STATE, &[]));
            }
            if let [name, "_doc" | "_source" | "_create" | "_update" | "_termvectors", id, ..] = parts.as_slice() {
                check_doc(srv, need, name, id, req.param("routing"), &mut None)?;
            }
            if let (Place::Path([(i, _), (a, Names::Aliases)]), true) = (place, act.0 == "indices:admin/aliases") {
                // a wildcard among aliases means those of the indices
                let cat = srv.cat();
                let of = cat.resolve(&s[*i], true)?;
                let has = |n: &&str| {
                    cat.aliases
                        .get(*n)
                        .is_some_and(|m| of.iter().any(|i| m.contains_key(&i.name)))
                };
                let l: Vec<&str> = s[*a].split(',').filter(has).collect();
                if l.is_empty() {
                    let given = &segments[*a];
                    let mut e = EsError::new(404, "aliases_not_found_exception", format!("aliases [{given}] missing"));
                    e.extra = vec![
                        ("resource.type".into(), J::from("aliases")),
                        ("resource.id".into(), J::from(given.as_str())),
                    ];
                    return Err(e);
                }
                s[*a] = l.join(",");
            }
            Ok(Some(rebuilt(&s)))
        }
        Place::Create => {
            let body: J = crate::util::read_deep(&req.body).unwrap_or(J::Null);
            let aliases = body.get("aliases").and_then(|a| a.as_object());
            let cat = srv.cat();
            expand(&cat, cred, need, act, parts[0], Names::One, false)?;
            for n in aliases.into_iter().flat_map(|a| a.keys()) {
                expand(&cat, cred, need, action("PUT", &["_alias"]), n, Names::One, false)?;
            }
            Ok(None)
        }
        Place::StreamActions => {
            // (an index whose documents the stream shows from then on, and the other way round)
            let body = crate::api::body_json(req)?;
            if !cred.grants(need) {
                return Err(denied(cred, act, &[]));
            }
            for name in crate::dschange::named_in(&body) {
                expand(&srv.cat(), cred, need, act, &name, Names::One, false)?;
            }
            Ok(None)
        }
        Place::AliasActions => {
            let mut body = crate::api::body_json(req)?;
            // (one action may stand without its array: `Server::update_aliases` takes it, so it is checked as well)
            if let Some(a) = body.get_mut("actions").filter(|a| a.is_object()) {
                *a = J::Array(vec![a.take()]);
            }
            if !cred.grants(need) {
                return Err(denied(cred, act, &[]));
            }
            for a in body
                .get_mut("actions")
                .and_then(|a| a.as_array_mut())
                .into_iter()
                .flatten()
            {
                for (kind, p) in a.as_object_mut().into_iter().flatten() {
                    let adds = kind == "add";
                    // the indices of the action, for a wildcard among its aliases
                    let mut of: Vec<String> = Vec::new();
                    for e in ["index", "indices"].iter().filter_map(|k| p.get(*k)).flat_map(strings) {
                        let cat = srv.cat();
                        let e = expand(&cat, cred, need, act, &e, Names::Own, false)?;
                        of.extend(cat.resolve(&e, true).into_iter().flatten().map(|i| i.name.clone()));
                    }
                    for (k, v) in p.as_object_mut().into_iter().flatten() {
                        let names = match k.as_str() {
                            "index" | "indices" if kind == "remove_index" => Names::Indices,
                            "index" | "indices" => Names::Own,
                            "alias" | "aliases" if adds => Names::One,
                            "alias" | "aliases" => Names::Aliases,
                            _ => continue,
                        };
                        let given = strings(v);
                        let mut out = Vec::new();
                        for g in &given {
                            if names == Names::Indices {
                                util::check_destructive(g)?;
                            }
                            let e = expand(&srv.cat(), cred, need, act, g, names, false)?;
                            if names == Names::Aliases {
                                // (one alias an entry, and each must be there: those of other indices are left out)
                                let cat = srv.cat();
                                let there = |a: &str| {
                                    !g.contains(['*', '?'])
                                        || cat.aliases.get(a).is_some_and(|m| of.iter().any(|i| m.contains_key(i)))
                                };
                                let l: Vec<J> = e.split(',').filter(|a| there(a)).map(J::from).collect();
                                out.extend(if l.is_empty() { vec![J::from(nothing(names))] } else { l });
                            } else {
                                out.push(J::String(e));
                            }
                        }
                        *v = J::Array(out);
                    }
                }
            }
            let mut r = req.clone();
            r.body = util::to_json_bytes(&body);
            Ok(Some(r))
        }
    }
}

/// A name or a list of names.
fn strings(v: &J) -> Vec<String> {
    match v {
        J::String(s) => vec![s.clone()],
        J::Array(l) => l.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
        _ => vec![],
    }
}

/// Whether the body of a search names a point in time, whose indices were checked when it was opened.
fn searches_pit(req: &Request) -> bool {
    crate::jsonin::from_slice::<J>(&req.body).is_ok_and(|b| b.get("pit").is_some_and(|p| p.is_object()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn cred(c: Credential) -> Option<&'static Credential> {
        Some(Box::leak(Box::new(c)))
    }

    fn text(s: &Server, who: Option<&'static Credential>, line: &str, body: &str) -> (u16, String) {
        let _scope = enter(who.map(|c| Arc::new(Caller::user(c.clone()))));
        let (method, target) = line.split_once(' ').unwrap();
        let (path, query) = crate::http::parse_target(target);
        let r = s.handle(&Request {
            method: method.into(),
            path,
            query,
            headers: vec![],
            body: body.as_bytes().to_vec(),
        });
        (r.status, String::from_utf8_lossy(&r.body).into_owned())
    }

    fn call(s: &Server, who: Option<&'static Credential>, line: &str, body: &str) -> (u16, J) {
        let (st, t) = text(s, who, line, body);
        (st, crate::jsonin::from_str(&t).unwrap_or(J::Null))
    }

    fn good(s: &Server, who: Option<&'static Credential>, line: &str, body: &str) -> J {
        let (st, v) = call(s, who, line, body);
        assert!(st < 300, "{line}: {st} {v}");
        v
    }

    fn refused(s: &Server, who: Option<&'static Credential>, line: &str, body: &str) {
        let (st, v) = call(s, who, line, body);
        assert_eq!(
            (st, &v["error"]["type"]),
            (403, &json!("security_exception")),
            "{line}: {v}"
        );
    }

    /// A view shows nobody what they may not read themselves: a query over one fails and names what is behind it, also when
    /// a pattern found the view (asked of Elasticsearch 9.5.7).
    #[test]
    fn views_over_what_one_may_not_read() {
        let s = seeded();
        for (name, query) in [
            ("openview", "FROM open1 | KEEP k"),
            ("openbehind", "FROM secret | KEEP k"),
            ("openmixed", "FROM open1, secret | KEEP k"),
            ("opennested", "FROM secretview | KEEP k"),
            ("secretview", "FROM secret | KEEP k"),
            ("secretopen", "FROM openview"),
        ] {
            let body = json!({ "query": query }).to_string();
            good(&s, None, &format!("PUT /_query/view/{name}"), &body);
        }
        let ask = |who, from: &str| {
            let q = json!({"query": format!("FROM {from} | KEEP k | SORT k")});
            let (status, v) = call(&s, who, "POST /_query", &q.to_string());
            match status {
                200 => (200, v["values"].to_string()),
                _ => (status, v["error"]["reason"].as_str().unwrap_or("").to_string()),
            }
        };
        let r = cred(Credential::new("r", "x", Role::None).on(Role::Read, ["open*"]));
        let unknown = |name: &str| (400, format!("Unknown index [{name}]"));
        for (from, want) in [
            ("openview", (200, r#"[["a"]]"#.to_string())),
            ("openbehind", unknown("secret")),
            ("opennested", unknown("secretview")),
            ("secretview", unknown("secretview")),
            ("secretopen", unknown("secretopen")),
            ("open1,openbehind", unknown("secret")),
        ] {
            assert_eq!(ask(r, from), want, "{from}");
        }
        for from in ["openmixed", "openm*", "open1,secretview"] {
            let (status, why) = ask(r, from);
            let named = if from == "open1,secretview" {
                "[secretview]"
            } else {
                "[secret]"
            };
            assert!(status == 403 && why.contains(named), "{from}: {status} {why}");
        }
        let (status, why) = ask(r, "open*");
        assert!(status == 400 && why.contains("[secret"), "{status} {why}");
        // one that may read what is behind a view, but not the view
        let b = cred(Credential::new("b", "x", Role::None).on(Role::Read, ["secret"]));
        assert_eq!(ask(b, "secretview"), unknown("secretview"));
        // one with no right to read anything is refused whatever is asked
        let n = cred(Credential::new("n", "x", Role::None));
        for from in ["open1", "openview", "open*", "nothere"] {
            let (status, why) = ask(n, from);
            assert!(
                status == 403 && why.contains("[indices:data/read/esql]"),
                "{from}: {status} {why}"
            );
        }
        refused(&s, n, "POST /_query", r#"{"query":"ROW x = 1"}"#);
        refused(&s, n, "POST /_query/async", r#"{"query":"ROW x = 1"}"#);
        for line in [
            "GET /_query/view",
            "GET /_query/view/openview",
            "DELETE /_query/view/openview",
        ] {
            refused(&s, r, line, "");
        }
    }

    /// `open1`, `open2` (with the percolator field `q`), `secret` with a document the readers of `open*` must not
    /// see; the aliases `openalias` (a filter on `secret`) and `hiddenalias` (on `open1`); the data stream `secretds`.
    fn seeded() -> Server {
        let s = crate::oracle::server();
        let m = r#"{"settings":{"number_of_shards":1},"mappings":{"properties":{"k":{"type":"keyword"},"t":{"type":"text"},"q":{"type":"percolator"},"n":{"type":"long"}}}}"#;
        for i in ["open1", "open2", "secret"] {
            good(&s, None, &format!("PUT /{i}"), m);
        }
        let docs = concat!(
            "{\"index\":{\"_index\":\"open1\",\"_id\":\"1\"}}\n{\"k\":\"a\",\"t\":\"plain words\",\"n\":1}\n",
            "{\"index\":{\"_index\":\"open2\",\"_id\":\"1\"}}\n{\"k\":\"b\",\"t\":\"plain words\",\"n\":2,\"q\":{\"match\":{\"t\":\"words\"}}}\n",
            "{\"index\":{\"_index\":\"secret\",\"_id\":\"1\"}}\n{\"k\":\"TOPSECRET\",\"t\":\"TOPSECRET words\",\"n\":77001}\n",
            "{\"index\":{\"_index\":\"secret\",\"_id\":\"2\"}}\n{\"k\":\"shared\",\"t\":\"plain words\",\"n\":3}\n",
        );
        assert_eq!(good(&s, None, "POST /_bulk?refresh=true", docs)["errors"], json!(false));
        let a = r#"{"actions":[{"add":{"index":"secret","alias":"openalias","filter":{"term":{"k":"shared"}}}},{"add":{"index":"open1","alias":"hiddenalias"}}]}"#;
        good(&s, None, "POST /_aliases", a);
        good(
            &s,
            None,
            "PUT /_index_template/t",
            r#"{"index_patterns":["secretds*","opends*"],"data_stream":{}}"#,
        );
        for d in ["secretds", "opends"] {
            good(&s, None, &format!("PUT /_data_stream/{d}"), "");
        }
        s
    }

    fn reader() -> Option<&'static Credential> {
        cred(Credential::new("r", "x", Role::None).on(Role::Read, ["open*"]))
    }

    fn names(v: &J) -> Vec<String> {
        let mut n: Vec<String> = v["hits"]["hits"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|h| format!("{}/{}", h["_index"].as_str().unwrap(), h["_id"].as_str().unwrap()))
            .collect();
        n.sort();
        n
    }

    /// An index whose documents a stream is to show, and a stream that is to lose one: both have to be of the caller.
    #[test]
    fn streams_are_changed_by_who_may_change_their_indices() {
        let s = seeded();
        let timed = r#"{"mappings":{"properties":{"@timestamp":{"type":"date"}}}}"#;
        good(&s, None, "PUT /secrettimes", timed);
        good(&s, None, "PUT /opentimes", timed);
        let of = |role: Role| cred(Credential::new("o", "x", Role::None).on(role, ["open*"]));
        let (admin, writer) = (of(Role::Admin), of(Role::Write));
        let modify = "POST /_data_stream/_modify";
        let add = |stream: &str, index: &str| {
            json!({"actions": [{"add_backing_index": {"data_stream": stream, "index": index}}]}).to_string()
        };
        refused(&s, admin, modify, &add("opends", "secrettimes"));
        refused(&s, admin, modify, &add("secretds", "opentimes"));
        refused(&s, writer, modify, &add("opends", "opentimes"));
        // (one action that stands without a list, and names that are given twice)
        let one = r#"{"actions":{"add_backing_index":{"data_stream":"opends","index":"secrettimes"}}}"#;
        refused(&s, admin, modify, one);
        good(&s, admin, modify, &add("opends", "opentimes"));
        // an index of a stream follows its stream, whatever its name is
        good(&s, None, modify, &add("secretds", "secrettimes"));
        let limited = cred(Credential::new("l", "x", Role::None).on(Role::Read, ["secretds"]));
        good(&s, limited, "GET /secrettimes/_search", "");
        refused(&s, reader(), "GET /secrettimes/_search", "");
        let (_, t) = text(&s, limited, "GET /_resolve/index/*?expand_wildcards=all", "");
        assert!(!t.contains("opentimes"), "{t}");
        for (line, body) in [
            (
                "PUT /_data_stream/opends/_settings",
                r#"{"index.refresh_interval":"5s"}"#,
            ),
            (
                "PUT /_data_stream/opends/_mappings",
                r#"{"properties":{"n":{"type":"long"}}}"#,
            ),
            (
                "PUT /_data_stream/opends/_options",
                r#"{"failure_store":{"enabled":false}}"#,
            ),
            ("DELETE /_data_stream/opends/_options", ""),
            ("POST /_data_stream/_promote/opends", ""),
        ] {
            refused(&s, writer, line, body);
            refused(&s, admin, &line.replace("opends", "secretds"), body);
            good(&s, admin, line, body);
        }
        // (a pattern means what one may change)
        let r = good(
            &s,
            admin,
            "PUT /_data_stream/*/_settings",
            r#"{"index.refresh_interval":"6s"}"#,
        );
        assert_eq!(r["data_streams"].as_array().map(Vec::len), Some(1), "{r}");
        good(&s, None, "PUT /secretm", r#"{"aliases":{"secretds2":{}}}"#);
        refused(&s, admin, "POST /_data_stream/_migrate/secretds2", "");
        refused(&s, admin, "GET /_lifecycle/stats", "");
        let monitor = cred(Credential::new("m", "x", Role::Monitor));
        good(&s, monitor, "GET /_lifecycle/stats", "");
    }

    /// The explanation of a hit counts documents, also those that the filter of an alias hides.
    #[test]
    fn an_explanation_does_not_count_what_is_hidden() {
        let s = seeded();
        let body = r#"{"explain": true, "query": {"match": {"t": "words"}}}"#;
        let counts = |t: &str| ["n, number of", "N, total number", "avgdl, "].map(|w| t.contains(w));
        let of = |who, line: &str| {
            let v = good(&s, who, line, body);
            assert!(v.to_string().contains("idf"), "{line}: {v}");
            counts(&v.to_string())
        };
        assert_eq!(of(None, "POST /openalias/_search"), [true; 3]);
        assert_eq!(of(reader(), "POST /openalias/_search"), [false; 3]);
        let whole = cred(Credential::new("w", "x", Role::None).on(Role::Read, ["open*", "secret"]));
        assert_eq!(of(whole, "POST /openalias/_search"), [true; 3]);
        let one = r#"{"query": {"match": {"t": "words"}}}"#;
        let v = good(&s, reader(), "POST /openalias/_explain/2", one).to_string();
        assert!(v.contains("idf") && counts(&v) == [false; 3], "{v}");
        // (a page that comes later is as the first)
        let v = good(&s, reader(), "POST /openalias/_search?scroll=1m&size=1", body);
        let next = json!({"scroll_id": v["_scroll_id"]}).to_string();
        let v2 = good(&s, reader(), "POST /_search/scroll", &next).to_string();
        assert!(counts(&v.to_string()) == [false; 3] && counts(&v2) == [false; 3]);
    }

    /// Searches that are rated, those of templates, vectors of terms and tiles are of what the caller may read, through
    /// the filter of an alias as well.
    #[test]
    fn what_reads_by_other_ways_hides_the_same() {
        let (s, r) = (seeded(), reader());
        let rated = |index: &str| {
            let rating = |i: &str| json!({"_index": "secret", "_id": i, "rating": 1});
            let request =
                json!({"id": "q", "request": {"query": {"match_all": {}}}, "ratings": [rating("1"), rating("2")]});
            let body = json!({"requests": [request], "metric": {"recall": {}}}).to_string();
            (format!("POST /{index}/_rank_eval"), body)
        };
        let (line, body) = rated("openalias");
        let v = good(&s, r, &line, &body);
        assert_eq!((&v["metric_score"], &v["failures"]), (&json!(0.5), &json!({})), "{v}");
        assert!(!v.to_string().contains("TOPSECRET"));
        let (line, body) = rated("secret");
        refused(&s, r, &line, &body);
        let v = good(&s, r, "POST /_rank_eval", &body).to_string();
        assert!(!v.contains("\"_index\":\"secret\",\"_id\":\"1\",\"_score\""), "{v}");

        let search = r#"{"source":{"query":{"match":{"t":"{{w}}"}}},"params":{"w":"words"}}"#;
        let body =
            format!("{{}}\n{search}\n{{\"index\":\"secret\"}}\n{search}\n{{\"index\":\"openalias\"}}\n{search}\n");
        let v = good(&s, r, "POST /_msearch/template", &body);
        assert_eq!(names(&v["responses"][0]), ["open1/1", "open2/1", "secret/2"], "{v}");
        assert_eq!(v["responses"][1]["status"], 403, "{v}");
        assert_eq!(names(&v["responses"][2]), ["secret/2"], "{v}");

        let body = r#"{"docs":[{"_index":"secret","_id":"1"},{"_index":"openalias","_id":"1"},{"_index":"openalias","_id":"2"},{"_index":"open1","_id":"1"}]}"#;
        let v = good(&s, r, "POST /_mtermvectors", body);
        assert!(!v.to_string().contains("topsecret"), "{v}");
        let found: Vec<bool> = [1, 2, 3].map(|i| v["docs"][i]["found"] == true).into();
        assert!(
            v["docs"][0].get("error").is_some() && found == [false, true, true],
            "{v}"
        );

        good(
            &s,
            None,
            "PUT /secret/_mapping",
            r#"{"properties":{"p":{"type":"geo_point"}}}"#,
        );
        for (i, k) in [("1", "TOPSECRET"), ("2", "shared")] {
            let d = json!({"k": k, "p": "10,10"}).to_string();
            good(&s, None, &format!("PUT /secret/_doc/{i}?refresh=true"), &d);
        }
        let tile = |who, index: &str| text(&s, who, &format!("POST /{index}/_mvt/p/0/0/0"), r#"{"fields":["k"]}"#);
        assert!(tile(None, "secret").1.contains("TOPSECRET"));
        let (status, t) = tile(r, "openalias");
        assert!(
            status == 200 && t.contains("shared") && !t.contains("TOPSECRET"),
            "{status} {t}"
        );
        refused(&s, r, "POST /secret/_mvt/p/0/0/0", "");
        refused(&s, r, "GET /_synonyms", "");
        refused(&s, r, "PUT /_synonyms/a", r#"{"synonyms_set":[]}"#);
    }

    /// A policy of enrichment is for administrators; what it holds goes to who may write through a pipeline, and to
    /// nobody by a search.
    #[test]
    fn a_policy_is_made_by_administrators_and_used_by_writers() {
        let s = seeded();
        let of =
            |index: &str| json!({"match": {"indices": index, "match_field": "k", "enrich_fields": ["n"]}}).to_string();
        let r = reader();
        for line in [
            "PUT /_enrich/policy/p",
            "DELETE /_enrich/policy/p",
            "POST /_enrich/policy/p/_execute",
        ] {
            refused(&s, r, line, &of("open1"));
        }
        good(&s, None, "PUT /_enrich/policy/p", &of("open1"));
        good(&s, None, "POST /_enrich/policy/p/_execute", "");
        // (the index of the policy is not among what the writer may read, the lookup is)
        let w = cred(Credential::new("w", "x", Role::None).on(Role::Write, ["open*"]));
        let p = r#"{"processors":[{"enrich":{"policy_name":"p","field":"k","target_field":"u"}}]}"#;
        good(&s, None, "PUT /_ingest/pipeline/e", p);
        refused(&s, w, "GET /.enrich-p/_search", "");
        let key = good(&s, None, "GET /open1/_doc/1", "")["_source"]["k"].clone();
        good(&s, w, "PUT /open2/_doc/e?pipeline=e", &json!({ "k": key }).to_string());
        let doc = good(&s, None, "GET /open2/_doc/e", "");
        assert_eq!(doc["_source"]["u"]["k"], key, "{doc}");
    }

    /// Who may manage an index by the name of an alias closes and opens it by that name, too (as Elasticsearch 9.5.7).
    #[test]
    fn an_alias_is_enough_to_close_an_index() {
        let s = seeded();
        let a = cred(Credential::new("a", "x", Role::None).on(Role::Admin, ["hidden*"]));
        for what in ["_block/write", "_close", "_open"] {
            let method = if what.starts_with("_block") { "PUT" } else { "POST" };
            refused(&s, a, &format!("{method} /open1/{what}"), "");
            good(&s, a, &format!("{method} /hiddenalias/{what}"), "");
        }
    }

    #[test]
    fn wildcards_give_the_permitted_names() {
        let (s, r) = (seeded(), reader());
        let all = vec!["open1/1", "open2/1", "secret/2"];
        for p in [
            "/_search",
            "/_all/_search",
            "/*/_search",
            "/*,-x*/_search",
            "/open*/_search",
            "/open1,op*/_search",
        ] {
            assert_eq!(names(&good(&s, r, &format!("GET {p}"), "")), all, "{p}");
        }
        // (the exclusion takes the index away, not the alias that leads to it)
        assert_eq!(names(&good(&s, r, "GET /*,-secret/_search", "")), all);
        assert_eq!(names(&good(&s, r, "GET /*,-open2,-openalias/_search", "")), ["open1/1"]);
        assert_eq!(names(&good(&s, r, "GET /secret*/_search", "")), [""; 0]);
        assert_eq!(good(&s, r, "GET /_count", "")["count"], json!(3));
        let (st, v) = call(&s, r, "GET /secret*/_search?allow_no_indices=false", "");
        assert_eq!((st, &v["error"]["reason"]), (404, &json!("no such index [secret*]")));
        // tables about the cluster need `monitor` as well
        refused(&s, r, "GET /_cat/indices", "");
        let both = cred(Credential::new("b", "x", Role::Monitor).on(Role::Read, ["open*"]));
        let t = text(&s, both, "GET /_cat/indices?h=index&s=index", "").1;
        assert!(t.contains("open1") && !t.contains("secretds"), "{t}");
        refused(&s, r, "GET /", "");
        good(&s, both, "GET /", "");
        // an alias by its name, several documents' index
        refused(&s, r, "GET /_alias/hiddenalias", "");
        assert_eq!(call(&s, r, "GET /open1,secret/_doc/1", "").0, 404);
        assert_eq!(call(&s, r, "GET /open*/_doc/1", "").0, 400);
        // for a query language it is an index that does not exist
        for (line, q) in [
            ("POST /_query", "FROM secret | LIMIT 1"),
            ("POST /_sql?format=json", "SELECT k FROM secret"),
        ] {
            let (st, v) = call(&s, r, line, &json!({"query": q}).to_string());
            assert_eq!(
                (st, &v["error"]["type"]),
                (400, &json!("verification_exception")),
                "{v}"
            );
        }
        refused(&s, r, "POST /_query", r#"{"query":"FROM open1,secret | LIMIT 1"}"#);
        let e = good(&s, r, "POST /_query", r#"{"query":"FROM secre* | LIMIT 1"}"#);
        assert_eq!(
            (&e["columns"], &e["values"]),
            (&json!([{"name": "<no-fields>", "type": "null"}]), &json!([]))
        );
        // a name without permission is an error, or left out
        refused(&s, r, "GET /secret/_search", "");
        refused(&s, r, "GET /open1,secret/_search", "");
        refused(&s, r, "GET /nothere/_search", "");
        assert_eq!(call(&s, r, "GET /opennothere/_search", "").0, 404);
        let l = good(&s, r, "GET /open1,secret/_search?ignore_unavailable=true", "");
        assert_eq!(names(&l), ["open1/1"]);
        // the text of the error
        let (_, v) = call(&s, r, "GET /open1,secret,x/_search", "");
        assert_eq!(
            v["error"]["reason"],
            json!("action [indices:data/read/search] is unauthorized for user [r] with effective roles [read=open*] on indices [secret,x], this action is granted by the index privileges [read,all]")
        );
        let i = good(&s, r, "GET /_mapping", "");
        assert_eq!(
            i.as_object().unwrap().keys().filter(|k| !k.starts_with(".ds-")).count(),
            3,
            "{i}"
        );
    }

    /// What an alias hides is reached neither by another alias over it nor by the terms of the index behind it.
    #[test]
    fn a_filtered_alias_is_no_way_to_what_it_hides() {
        let s = seeded();
        let m = cred(Credential::new("m", "x", Role::None).on(Role::Admin, ["open*"]));
        let act = r#"{"actions":[{"add":{"index":"openalias","alias":"openall"}}]}"#;
        for (line, body) in [
            ("PUT /openalias/_alias/openall", ""),
            ("DELETE /openalias/_alias/openalias", ""),
            ("POST /_aliases", act),
        ] {
            assert_eq!(call(&s, m, line, body).0, 400, "{line}");
        }
        let r = reader();
        for a in [
            r#"{"terms":{"field":"k","min_doc_count":0}}"#,
            r#"{"terms":{"field":"k","min_doc_count":"0"}}"#,
            r#"{"significant_terms":{"field":"k"}}"#,
        ] {
            refused(&s, r, "POST /openalias/_search", &format!(r#"{{"aggs":{{"a":{a}}}}}"#));
            let below = format!(r#"{{"aggs":{{"f":{{"filter":{{"match_all":{{}}}},"aggs":{{"a":{a}}}}}}}}}"#);
            refused(&s, r, "POST /openalias/_search", &below);
            good(&s, r, "POST /open1/_search", &format!(r#"{{"aggs":{{"a":{a}}}}}"#));
        }
        let terms = r#"{"aggs":{"a":{"terms":{"field":"k"}}}}"#;
        good(&s, r, "POST /openalias/_search", terms);
    }

    /// A script that ends with an error at what the alias hides tells whether it ran there.
    #[test]
    fn scripts_on_nested_objects_see_only_what_an_alias_shows() {
        let (s, r) = (seeded(), reader());
        let m = r#"{"settings":{"number_of_shards":1},"mappings":{"properties":{"k":{"type":"keyword"},"o":{"type":"nested","properties":{"v":{"type":"long"}}}}}}"#;
        good(&s, None, "PUT /objs", m);
        for (i, k, v) in [(1, "hidden", 77), (2, "shown", 1), (3, "gone", 77)] {
            let doc = format!(r#"{{"k":"{k}","o":[{{"v":{v}}},{{"v":2}}]}}"#);
            good(&s, None, &format!("PUT /objs/_doc/{i}?refresh=true"), &doc);
        }
        good(&s, None, "DELETE /objs/_doc/3?refresh=true", "");
        let a = r#"{"actions":[{"add":{"index":"objs","alias":"openobjs","filter":{"term":{"k":"shown"}}}}]}"#;
        good(&s, None, "POST /_aliases", a);
        let q = r#"{"script":{"script":"if (doc['o.v'].value == 77) { throw new Exception('seen') } return true"}}"#;
        let sort = format!(r#""sort":[{{"o.v":{{"nested":{{"path":"o","filter":{q}}}}}}}]"#);
        let below = format!(r#""n":{{"nested":{{"path":"o"}},"aggs":{{"f":{{"filter":{q}}}}}}}"#);
        for body in [
            format!(r#"{{"query":{{"nested":{{"path":"o","query":{q}}}}}}}"#),
            format!(r#"{{"query":{{"nested":{{"path":"o","query":{q},"inner_hits":{{}}}}}}}}"#),
            format!("{{{sort}}}"),
            format!(r#"{{{sort},"track_scores":true,"collapse":{{"field":"k"}}}}"#),
            format!(r#"{{"aggs":{{{below}}}}}"#),
            format!(r#"{{"aggs":{{{below},"g":{{"global":{{}}}}}}}}"#),
            format!(r#"{{"aggs":{{"g":{{"global":{{}},"aggs":{{{below}}}}}}}}}"#),
        ] {
            let (st, v) = call(&s, r, "POST /openobjs/_search", &body);
            assert_eq!(st, 200, "{body}");
            assert_eq!(v["hits"]["total"]["value"], 1, "{body}");
            for n in ["/aggregations/n/f/doc_count", "/aggregations/g/n/f/doc_count"] {
                assert!(v.pointer(n).is_none_or(|n| *n == 2), "{body}: {v}");
            }
        }
        let found = format!(r#"{{"query":{{"nested":{{"path":"o","query":{q}}}}}}}"#);
        assert_eq!(call(&s, None, "POST /objs/_search", &found).0, 400);
    }

    /// Nothing of `secret` that the alias does not show is in any answer to a reader of `open*`, whatever way it asks.
    #[test]
    fn no_request_shows_what_is_not_permitted() {
        let (s, r) = (seeded(), reader());
        let terms = r#"{"query":{"terms":{"k":{"index":"secret","id":"1","path":"k"}}}}"#;
        let mlt = r#"{"query":{"more_like_this":{"fields":["t"],"like":[{"_index":"secret","_id":"1"}],"min_term_freq":1,"min_doc_freq":1}}}"#;
        let perc = r#"{"query":{"percolate":{"field":"q","index":"secret","id":"1"}}}"#;
        let exists = r#"{"index_filter":{"term":{"k":"TOPSECRET"}}}"#;
        let source = r#"{"source":{"index":"secret"},"dest":{"index":"open3"}}"#;
        for (line, body) in [
            ("GET /secret/_search", ""),
            ("GET /_search?q=TOPSECRET", ""),
            ("POST /open1/_search", terms),
            ("POST /open1/_count", r#"{"query":{"terms":{"k":{"index":"secret","id":"1","path":"k"}}}}"#),
            ("POST /open1/_search", mlt),
            ("POST /open2/_search", perc),
            ("POST /_msearch", "{\"index\":\"secret\"}\n{}\n{\"index\":[\"secret\",\"open1\"]}\n{}\n{}\n{}\n{\"index\":\"secre*\"}\n{}\n{\"index\":\"\"}\n{}\n"),
            ("POST /secret/_msearch", "{}\n{}\n"),
            ("POST /_mget", r#"{"docs":[{"_index":"secret","_id":"1"},{"_index":"secret/_doc/1?x=","_id":"1"},{"_index":"open1,secret","_id":"1"}]}"#),
            ("POST /secret/_mget", r#"{"ids":["1"]}"#),
            ("GET /secret/_doc/1", ""),
            ("GET /open1,secret/_doc/1", ""),
            ("GET /open*,secret/_source/1", ""),
            ("GET /secret/_source/1", ""),
            ("GET /openalias/_doc/1", ""),
            ("GET /openalias/_source/1", ""),
            ("GET /openalias/_termvectors/1?fields=t", ""),
            ("POST /openalias/_mget", r#"{"ids":["1"]}"#),
            ("POST /openalias/_search", r#"{"suggest":{"s":{"text":"TOPSECRE","term":{"field":"t"}}}}"#),
            ("POST /open*/_search", r#"{"suggest":{"s":{"text":"TOPSECRE","term":{"field":"t"}}}}"#),
            ("POST /_search", r#"{"suggest":{"s":{"text":"TOPSECRE","phrase":{"field":"t"}}}}"#),
            ("GET /secret/_explain/1", r#"{"query":{"match_all":{}}}"#),
            ("GET /open1,secret/_termvectors/1?fields=t", ""),
            ("POST /secret/_terms_enum", r#"{"field":"k","string":"T"}"#),
            ("POST /*/_terms_enum", r#"{"field":"k","string":"T"}"#),
            ("POST /secret/_validate/query", r#"{"query":{"match_all":{}}}"#),
            ("POST /_field_caps?fields=*", exists),
            ("POST /openalias/_field_caps?fields=*", exists),
            ("POST /_query", r#"{"query":"FROM secret | LIMIT 10"}"#),
            ("POST /_query", r#"{"query":"FROM secre* | LIMIT 10"}"#),
            ("POST /_sql?format=json", r#"{"query":"SELECT k FROM secret"}"#),
            ("POST /_sql?format=json", r#"{"query":"SELECT k FROM \"secre*\""}"#),
            ("POST /secret/_eql/search", r#"{"query":"any where true"}"#),
            ("POST /_reindex", source),
            ("GET /_cluster/state", ""),
            ("GET /_cluster/stats", ""),
            ("GET /_snapshot", ""),
            ("GET /_tasks", ""),
            ("GET /_nodes/stats", ""),
            ("GET /_cat/indices", ""),
            ("GET /_cat/shards", ""),
            ("GET /_cat/segments", ""),
            ("GET /_cat/aliases", ""),
            ("GET /_cat/count/secret", ""),
            ("GET /_stats", ""),
            ("GET /_segments", ""),
            ("GET /_recovery", ""),
            ("GET /_shard_stores?status=all", ""),
            ("POST /secret/_disk_usage?run_expensive_tasks=true", ""),
            ("GET /secret/_field_usage_stats", ""),
            ("GET /_search_shards", ""),
            ("GET /secret/_settings", ""),
            ("GET /_data_stream", ""),
            ("GET /_data_stream/*", ""),
            ("GET /_data_stream/secretds", ""),
            ("GET /_resolve/index/hidden*", ""),
            ("GET /_resolve/index/secret*", ""),
            ("GET /open1", ""),
            ("GET /_alias/hidden*", ""),
            ("GET /open1/_alias", ""),
            ("GET /secret/_ryntar/termstats?field=t&term=words", ""),
            ("GET /_internal/state", ""),
        ] {
            let (st, t) = text(&s, r, line, body);
            let secret = ["TOPSECRET", "77001", "hiddenalias", "\"secretds\"", ".ds-secretds"];
            for w in secret {
                // (a refused name is repeated in the refusal)
                assert!(st == 403 || !t.contains(w), "{line} {body}: {st} {t}");
            }
        }
        // the same requests find it with the permission
        assert!(text(
            &s,
            None,
            "POST /_sql?format=json",
            r#"{"query":"SELECT k FROM secret"}"#
        )
        .1
        .contains("TOPSECRET"));
        // words of dictionaries: only where no filter hides documents
        let suggest = r#"{"suggest":{"s":{"text":"wordz","term":{"field":"t"}}}}"#;
        refused(&s, r, "POST /openalias/_search", suggest);
        let pit = good(&s, r, "POST /openalias/_pit?keep_alive=1m", "")["id"].clone();
        let mut on_pit: J = crate::jsonin::from_str(suggest).unwrap();
        on_pit["pit"] = json!({"id": pit});
        refused(&s, r, "POST /_search", &on_pit.to_string());
        let own = good(&s, r, "POST /open1/_search", suggest);
        assert_eq!(own["suggest"]["s"][0]["options"][0]["text"], "words");
        good(&s, None, "POST /openalias/_search", suggest);
        assert_eq!(names(&good(&s, r, "POST /open1/_search", mlt)), [""; 0]);
        refused(&s, r, "POST /open1/_search", terms);
        good(&s, None, "POST /open1/_search", terms);
        refused(&s, r, "POST /open2/_search", perc);
        assert_eq!(names(&good(&s, None, "POST /open2/_search", perc)), ["open2/1"]);
        let own = r#"{"query":{"percolate":{"field":"q","document":{"t":"words"}}}}"#;
        assert_eq!(names(&good(&s, r, "POST /open2/_search", own)), ["open2/1"]);
        let m = good(
            &s,
            r,
            "POST /_msearch",
            "{\"index\":\"secret\"}\n{}\n{\"index\":\"open1\"}\n{}\n{}\n{}\n",
        );
        let st: Vec<&J> = m["responses"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| &x["status"])
            .collect();
        assert_eq!(st, [403, 200, 200]);
        assert_eq!(names(&m["responses"][2]), ["open1/1", "open2/1", "secret/2"]);
        let g = good(
            &s,
            r,
            "POST /_mget",
            r#"{"docs":[{"_index":"open1","_id":"1"},{"_index":"secret","_id":"1"}]}"#,
        );
        assert_eq!(
            (&g["docs"][0]["found"], &g["docs"][1]["error"]["type"]),
            (&json!(true), &json!("security_exception"))
        );
        // through an alias with a filter: the documents it shows, by id too
        good(&s, r, "GET /openalias/_doc/2", "");
        refused(&s, r, "GET /openalias/_doc/1", "");
        assert_eq!(text(&s, r, "GET /openalias/_doc/none", "").0, 404);
        let w = cred(Credential::new("w", "x", Role::None).on(Role::Write, ["open*"]));
        refused(&s, w, "PUT /openalias/_doc/1", r#"{"k":"x"}"#);
        refused(&s, w, "DELETE /openalias/_doc/1", "");
        // nor by an id that a pipeline makes
        let p = r#"{"processors":[{"set":{"field":"_id","value":"{{id}}"}}]}"#;
        good(&s, None, "PUT /_ingest/pipeline/ids", p);
        refused(&s, w, "POST /openalias/_doc?pipeline=ids", r#"{"k":"shared","id":"1"}"#);
        good(&s, w, "POST /openalias/_doc?pipeline=ids", r#"{"k":"shared","id":"2"}"#);
        refused(&s, w, "POST /openalias/_update/1", r#"{"doc":{"k":"shared"}}"#);
        let b = good(
            &s,
            w,
            "POST /openalias/_bulk",
            "{\"delete\":{\"_id\":\"1\"}}\n{\"index\":{\"_id\":\"3\"}}\n{\"k\":\"shared\"}\n{\"update\":{\"_id\":\"2\"}}\n{\"doc\":{\"n\":4}}\n",
        );
        let st: Vec<J> = b["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i.as_object().unwrap().values().next().unwrap()["status"].clone())
            .collect();
        assert_eq!(st, [403, 201, 200], "{b}");
        // (a document written a moment ago is judged as it is now)
        good(&s, w, "PUT /openalias/_doc/3", r#"{"k":"other"}"#);
        refused(&s, w, "GET /openalias/_doc/3", "");
        // (one that is hidden is refused without a refresh of the index, as long as the searches know it)
        let refreshes = || {
            let v = good(&s, None, "GET /secret/_stats/refresh", "");
            v["_all"]["primaries"]["refresh"]["total"].as_u64().unwrap()
        };
        let before = refreshes();
        good(&s, None, "PUT /secret/_doc/7", r#"{"k":"waits"}"#);
        for _ in 0..5 {
            refused(&s, r, "GET /openalias/_doc/1", "");
            good(&s, r, "GET /openalias/_doc/2", "");
        }
        assert_eq!(refreshes(), before);
        // with a search routing the alias shows one shard
        good(&s, None, "PUT /parts", r#"{"settings":{"number_of_shards":4}}"#);
        good(&s, None, "PUT /parts/_doc/a?routing=x", r#"{"k":"shared"}"#);
        let of = r#"{"filter":{"match_all":{}},"search_routing":"x,x"}"#;
        good(&s, None, "PUT /parts/_alias/openpart", of);
        good(&s, r, "GET /openpart/_doc/a?routing=x", "");
        let other = (0..50).map(|i| format!("y{i}"));
        let at = |r: &str| crate::util::shard_for_id(r, 4);
        let other = other.into_iter().find(|r| at(r) != at("x")).unwrap();
        good(&s, None, &format!("PUT /parts/_doc/b?routing={other}"), "{}");
        refused(&s, r, &format!("GET /openpart/_doc/b?routing={other}"), "");
        good(&s, r, "POST /_query", r#"{"query":"FROM open1 | LIMIT 10"}"#);
        assert_eq!(
            good(&s, r, "GET /_data_stream", "")["data_streams"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        // a backing index follows its stream
        let d = good(&s, None, "GET /_data_stream/opends", "")["data_streams"][0]["indices"][0]["index_name"].clone();
        good(&s, r, &format!("GET /{}/_search", d.as_str().unwrap()), "");
        let d = good(&s, None, "GET /_data_stream/secretds", "")["data_streams"][0]["indices"][0]["index_name"].clone();
        refused(&s, r, &format!("GET /{}/_search", d.as_str().unwrap()), "");
        // nothing above was written
        refused(&s, r, "PUT /open1/_doc/9", "{}");
        refused(&s, r, "POST /open1/_refresh", "");
    }

    #[test]
    fn writes_and_management() {
        let s = seeded();
        let w = cred(
            Credential::new("w", "x", Role::None)
                .on(Role::Write, ["open*"])
                .on(Role::Read, ["secret"]),
        );
        // who may read the index itself writes through the alias only what its filter shows
        good(&s, w, "GET /openalias/_doc/1", "");
        refused(&s, w, "PUT /openalias/_doc/1", r#"{"k":"x"}"#);
        refused(&s, w, "DELETE /openalias/_doc/1", "");
        refused(&s, w, "POST /openalias/_update/1", r#"{"doc":{"k":"x"}}"#);
        let b = good(
            &s,
            w,
            "POST /_bulk",
            "{\"delete\":{\"_index\":\"openalias\",\"_id\":\"1\"}}\n",
        );
        assert_eq!(b["items"][0]["delete"]["status"], 403, "{b}");
        good(&s, w, "POST /openalias/_update/2", r#"{"doc":{"n":3}}"#);
        // one item refused, the others done; the same after a pipeline sent the document elsewhere
        good(
            &s,
            None,
            "PUT /_ingest/pipeline/p",
            r#"{"processors":[{"set":{"field":"_index","value":"secret"}}]}"#,
        );
        let b = good(
            &s,
            w,
            "POST /_bulk?refresh=true",
            concat!(
                "{\"index\":{\"_index\":\"open1\",\"_id\":\"5\"}}\n{\"k\":\"x\"}\n{\"delete\":{\"_index\":\"secret\",\"_id\":\"1\"}}\n",
                "{\"index\":{\"_index\":\"new\",\"_id\":\"1\"}}\n{}\n{\"index\":{\"_index\":\"open1\",\"_id\":\"6\",\"pipeline\":\"p\"}}\n{}\n",
            ),
        );
        let st: Vec<u64> = b["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| {
                i.as_object().unwrap().values().next().unwrap()["status"]
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(st, [201, 403, 403, 403], "{b}");
        refused(&s, w, "PUT /open1/_doc/6?pipeline=p", "{}");
        refused(&s, w, "PUT /secret/_doc/1", "{}");
        refused(&s, w, "POST /secret/_update/1", r#"{"doc":{"k":"x"}}"#);
        refused(&s, w, "POST /secret/_delete_by_query", r#"{"query":{"match_all":{}}}"#);
        assert_eq!(call(&s, None, "GET /new", "").0, 404);
        // reading one and writing the other
        assert_eq!(
            good(
                &s,
                w,
                "POST /_reindex?refresh=true",
                r#"{"source":{"index":"secret"},"dest":{"index":"open3"}}"#
            )["created"],
            json!(2)
        );
        let (st, v) = call(
            &s,
            w,
            "POST /_reindex",
            r#"{"source":{"index":"open1"},"dest":{"index":"secret"}}"#,
        );
        assert_eq!(
            (st, &v["created"], &v["failures"][0]["cause"]["type"]),
            (403, &json!(0), &json!("security_exception")),
            "{v}"
        );
        // without any right to write the whole request is refused
        refused(&s, reader(), "POST /_bulk", "{\"index\":{\"_index\":\"open1\"}}\n{}\n");
        // by query through an alias: what its filter shows, in an index not permitted by its name
        let only = cred(Credential::new("a", "x", Role::None).on(Role::Write, ["openalias"]));
        assert_eq!(
            good(&s, only, "POST /openalias/_update_by_query?refresh=true", "")["updated"],
            json!(1)
        );
        refused(
            &s,
            only,
            "POST /openalias/_search",
            r#"{"query":{"terms":{"k":{"index":"secret","id":"1","path":"k"}}}}"#,
        );
        refused(&s, only, "POST /_delete_by_query", "{}");
    }

    #[test]
    fn administration_of_some_indices() {
        let s = seeded();
        let a = cred(Credential::new("a", "x", Role::None).on(Role::Admin, ["open*"]));
        good(&s, a, "PUT /open9", r#"{"aliases":{"openx":{}}}"#);
        refused(&s, a, "PUT /open8", r#"{"aliases":{"stolen":{}}}"#);
        refused(&s, a, "PUT /other", "");
        refused(&s, a, "PUT /open9/_alias/stolen", "");
        refused(&s, a, "PUT /secret/_alias/openy", "");
        good(&s, a, "PUT /open9/_alias/openy", "");
        for act in [
            r#"{"add":{"index":"secret","alias":"openz"}}"#,
            r#"{"add":{"index":"open1","alias":"stolen"}}"#,
            r#"{"add":{"indices":["open1","secret"],"alias":"openz"}}"#,
            r#"{"remove":{"index":"open1","alias":"hiddenalias"}}"#,
            r#"{"remove_index":{"index":"secret"}}"#,
        ] {
            refused(&s, a, "POST /_aliases", &format!("{{\"actions\":[{act}]}}"));
        }
        // a wildcard takes the permitted ones
        good(
            &s,
            a,
            "POST /_aliases",
            r#"{"actions":[{"remove":{"index":"open9","alias":"*"}},{"add":{"index":"open9","alias":"openq"}}]}"#,
        );
        assert_eq!(
            good(&s, None, "GET /open9/_alias", "")["open9"]["aliases"],
            json!({"openq": {}})
        );
        assert_eq!(call(&s, a, "DELETE /open1/_alias/*", "").0, 404);
        good(&s, None, "GET /_alias/hiddenalias", "");
        good(&s, a, "PUT /*/_settings", r#"{"index":{"refresh_interval":"7s"}}"#);
        assert!(good(&s, None, "GET /open1/_settings", "").to_string().contains("7s"));
        good(&s, a, "DELETE /open9", "");
        refused(&s, a, "DELETE /secret", "");
        // the rule against wildcards in deletions is applied to what the client wrote
        assert_eq!(call(&s, a, "DELETE /open*", "").0, 400);
        assert_eq!(call(&s, a, "DELETE /_all", "").0, 400);
        for line in [
            "PUT /_cluster/settings",
            "PUT /_index_template/x",
            "PUT /_snapshot/r",
            "GET /_cluster/health",
            "GET /_nothing",
            "POST /_search/_bulk",
            "PUT /open1/_future",
        ] {
            refused(&s, a, line, "{}");
        }
        let m = cred(Credential::new("m", "x", Role::Monitor));
        good(&s, m, "GET /_cluster/health", "");
        good(&s, m, "GET /_nodes", "");
        refused(&s, m, "PUT /_cluster/settings", "{}");
        refused(&s, m, "GET /_cluster/state", "");
        refused(&s, m, "GET /open1/_search", "");
        good(&s, m, "GET /_tasks", "");
        refused(&s, m, "GET /_search", "");
        refused(&s, m, "GET /_cat/indices", "");
    }

    #[test]
    fn a_limited_caller_may_name_all_it_may_read() {
        let s = seeded();
        let names: Vec<String> = (0..300).map(|i| format!("open-many-{i:04}")).collect();
        for n in &names {
            good(
                &s,
                None,
                &format!("PUT /{n}"),
                &format!(r#"{{"aliases":{{"al-{n}":{{}}}}}}"#),
            );
        }
        let a = cred(Credential::new("a", "x", Role::None).on(Role::Write, ["open*", "al-*"]));
        // (what the client names is all there is)
        let ix = json!({ "index": names }).to_string();
        let start = std::time::Instant::now();
        let r = good(&s, a, "POST /_msearch", &format!("{ix}\n{{\"size\":0}}\n").repeat(20));
        for one in r["responses"].as_array().unwrap() {
            assert_eq!(one["status"], 200, "{one}");
        }
        eprintln!("20 searches of 300 indices: {:?}", start.elapsed());
        let ops: String = (0..3000)
            .map(|i| format!("{{\"index\":{{\"_index\":\"al-{}\"}}}}\n{{\"n\":1}}\n", names[i % 300]))
            .collect();
        assert_eq!(good(&s, a, "POST /_bulk", &ops)["errors"], false);
    }

    #[test]
    fn one_alias_action_without_its_array_is_checked_too() {
        let s = seeded();
        let a = cred(Credential::new("a", "x", Role::None).on(Role::Admin, ["open*"]));
        for who in [a, reader()] {
            for act in [
                r#"{"remove_index":{"index":"secret"}}"#,
                r#"{"add":{"index":"secret","alias":"openz"}}"#,
            ] {
                refused(&s, who, "POST /_aliases", &format!(r#"{{"actions":{act}}}"#));
                refused(&s, who, "POST /_aliases", &format!(r#"{{"actions":[{act}]}}"#));
            }
        }
        refused(&s, reader(), "POST /_aliases", r#"{"actions":[]}"#);
        assert_eq!(call(&s, None, "HEAD /secret", "").0, 200);
        good(
            &s,
            a,
            "POST /_aliases",
            r#"{"actions":{"add":{"index":"open1","alias":"openw"}}}"#,
        );
        assert_eq!(call(&s, a, "POST /_aliases", r#"{"actions":7}"#).0, 400);
    }

    #[test]
    fn a_rollover_makes_only_aliases_the_caller_may_make() {
        let s = seeded();
        let a = cred(Credential::new("a", "x", Role::None).on(Role::Admin, ["open*"]));
        for line in ["POST /opends/_rollover", "POST /opends/_rollover/opennew"] {
            refused(&s, a, line, r#"{"aliases":{"secretalias":{}}}"#);
        }
        good(&s, a, "POST /opends/_rollover", "{}");
        // an alias of others is as if it was not there
        assert_eq!(call(&s, None, "HEAD /_alias/openalias", "").0, 200);
        let o = cred(Credential::new("o", "x", Role::None).on(Role::Read, ["other*"]));
        assert_ne!(call(&s, o, "HEAD /_alias/openalias", "").0, 200);
    }

    /// Both names are checked, and an alias with a filter is no way to an index.
    #[test]
    fn a_copy_of_an_index_needs_the_rights_to_both() {
        let s = seeded();
        for i in ["open1", "secret"] {
            good(
                &s,
                None,
                &format!("PUT /{i}/_settings"),
                r#"{"index.blocks.write":true}"#,
            );
        }
        let a = cred(Credential::new("a", "x", Role::None).on(Role::Admin, ["open*"]));
        let w = cred(Credential::new("w", "x", Role::None).on(Role::Write, ["open*"]));
        for how in ["_clone", "_split", "_shrink", "_downsample"] {
            refused(&s, a, &format!("POST /secret/{how}/openc"), "");
            refused(&s, a, &format!("POST /open1/{how}/stolen"), "");
            refused(&s, w, &format!("POST /open1/{how}/openc"), "");
            refused(&s, reader(), &format!("POST /open1/{how}/openc"), "");
            let split = r#"{"settings":{"index.number_of_shards":1}}"#;
            assert_eq!(
                call(&s, a, &format!("POST /openalias/{how}/openc"), split).0,
                if how == "_downsample" { 400 } else { 404 }
            );
        }
        refused(&s, a, "PUT /open1/_clone/openc", r#"{"aliases":{"stolen":{}}}"#);
        assert_eq!(call(&s, None, "HEAD /openc", "").0, 404);
        good(&s, a, "PUT /open1/_clone/openc", r#"{"aliases":{"openx":{}}}"#);
    }

    #[test]
    fn a_date_math_name_stays_a_name() {
        let s = seeded();
        for line in [
            "PUT /%3C_security%3E/user/_search",
            "GET /%3C_security%3E/user",
            "GET /%3C_internal%3E/state",
            "GET /%3C%3E/_internal/state",
        ] {
            let (st, v) = call(&s, None, line, r#"{"password":"abcdef","roles":["superuser"]}"#);
            assert_eq!(
                (st, &v["error"]["type"]),
                (400, &json!("invalid_index_name_exception")),
                "{line}: {v}"
            );
        }
        // an escaped slash is a part of the name, not the start of the next segment
        assert!(call(&s, None, "PUT /%3Copen1%2F_doc%3E/_search", r#"{"k":"x"}"#).0 >= 400);
        assert_eq!(call(&s, None, "GET /open1/_doc/_search", "").0, 404);
        good(
            &s,
            None,
            "PUT /%3Copen-%7Bnow%2Fd%7Byyyy%7D%7D%3E/_doc/1?refresh=true",
            r#"{"k":"x"}"#,
        );
        assert_eq!(good(&s, None, "GET /open-2*/_count", "")["count"], 1);
    }

    #[test]
    fn a_template_that_renders_to_itself_is_rendered_once() {
        let s = seeded();
        let own = json!({"source": "{{s}}", "params": {"s": "{{s}}"}});
        let body = json!({"source": own, "params": {"s": own}}).to_string();
        for p in [
            "/_search/template//",
            "/open1//_search/template///",
            "/_search/template",
        ] {
            assert_eq!(call(&s, None, &format!("POST {p}"), &body).0, 400, "{p}");
        }
        let q = r#"{"source":{"query":{"term":{"k":"{{k}}"}}},"params":{"k":"a"}}"#;
        assert_eq!(names(&good(&s, None, "POST /open1/_search/template//", q)), ["open1/1"]);
    }

    #[test]
    fn analyze_is_bounded() {
        let s = seeded();
        let grow = json!({"type": "mapping", "mappings": ["a=>aaaaaaaaaa"]});
        let many = json!({"type": "synonym", "synonyms": ["a => a a a a a a a a a a"]});
        for body in [
            json!({"tokenizer": "keyword", "text": "a", "char_filter": vec![grow; 12]}),
            json!({"tokenizer": "whitespace", "text": "a", "filter": vec![many; 12]}),
            json!({"tokenizer": {"type": "edge_ngram", "min_gram": 1, "max_gram": 1_000_000}, "text": "x".repeat(1 << 20)}),
        ] {
            let (st, v) = call(&s, None, "POST /_analyze", &body.to_string());
            assert_eq!(
                (st, &v["error"]["type"]),
                (400, &json!("illegal_argument_exception")),
                "{v}"
            );
        }
        let words = |n: usize| json!({"analyzer": "whitespace", "text": "w ".repeat(n)}).to_string();
        assert_eq!(
            good(&s, None, "POST /_analyze", &words(10_000))["tokens"]
                .as_array()
                .unwrap()
                .len(),
            10_000
        );
        assert_eq!(call(&s, None, "POST /_analyze", &words(10_001)).0, 400);
        good(
            &s,
            None,
            "PUT /open1/_settings",
            r#"{"index.analyze.max_token_count":3}"#,
        );
        assert_eq!(call(&s, None, "POST /open1/_analyze", &words(4)).0, 400);
        good(&s, None, "POST /open1/_analyze", &words(3));
    }

    /// A search that goes on without its client sees what that client may see, and is told, and deleted, to it alone.
    #[test]
    fn async_searches_belong_to_who_sent_them() {
        let s = Arc::new(seeded());
        let _ = s.me.set(Arc::downgrade(&s));
        // (one that reads everything, and one that reads the same names)
        let (r, all, same) = (reader(), cred(Credential::new("o", "x", Role::Read)), {
            let mut c = reader().unwrap().clone();
            c.name = "same".into();
            cred(c)
        });
        let wait = "wait_for_completion_timeout=10s&keep_on_completion=true";
        let v = good(&s, r, &format!("POST /_async_search?{wait}"), "");
        let of = |v: &J| v["response"]["hits"].clone();
        let seen = of(&v);
        // (of `secret` what the alias shows, no more)
        assert_eq!(names(&v["response"]), ["open1/1", "open2/1", "secret/2"]);
        assert_eq!(seen, good(&s, r, "POST /_search", "")["hits"]);
        refused(&s, r, &format!("POST /secret/_async_search?{wait}"), "");
        let id = v["id"].as_str().unwrap();
        for who in [all, same, None] {
            for line in [
                "GET /_async_search/",
                "GET /_async_search/status/",
                "DELETE /_async_search/",
            ] {
                assert_eq!(call(&s, who, &format!("{line}{id}"), "").0, 404, "{line}");
            }
        }
        assert_eq!(of(&good(&s, r, &format!("GET /_async_search/{id}"), "")), seen);
        good(&s, r, &format!("DELETE /_async_search/{id}"), "");
        assert_eq!(call(&s, r, &format!("GET /_async_search/{id}"), "").0, 404);
    }

    #[test]
    fn contexts_belong_to_who_opened_them() {
        let s = seeded();
        let (r, other) = (reader(), cred(Credential::new("o", "x", Role::Read)));
        let id = good(&s, r, "POST /open*/_search?scroll=1m&size=1", "")["_scroll_id"].clone();
        let body = json!({"scroll_id": id, "scroll": "1m"}).to_string();
        let clear = json!({"scroll_id": id}).to_string();
        for who in [other, None] {
            assert_eq!(call(&s, who, "POST /_search/scroll", &body).0, 404);
            assert_eq!(call(&s, who, "DELETE /_search/scroll", &clear).0, 404);
        }
        assert_eq!(
            call(&s, other, "DELETE /_search/scroll/_all", "").1["num_freed"],
            json!(0)
        );
        good(&s, r, "POST /_search/scroll", &body);
        good(&s, r, "DELETE /_search/scroll", &clear);
        let id = good(&s, r, "POST /*/_pit?keep_alive=1m", "")["id"].clone();
        let body = json!({"pit": {"id": id}}).to_string();
        assert_eq!(call(&s, other, "POST /_search", &body).0, 404);
        assert_eq!(
            names(&good(&s, r, "POST /_search", &body)),
            ["open1/1", "open2/1", "secret/2"]
        );
        let close = json!({"id": id}).to_string();
        assert_eq!(call(&s, other, "DELETE /_pit", &close).0, 404);
        good(&s, r, "DELETE /_pit", &close);
    }

    /// The pages of `_sql`, those read with a cursor and those kept for later.
    #[test]
    fn pages_of_sql_belong_to_who_asked() {
        let s = Arc::new(seeded());
        let _ = s.me.set(Arc::downgrade(&s));
        let (r, other) = (reader(), cred(Credential::new("o", "x", Role::Read)));
        // (what is ordered by an aggregate keeps its rows, not a point in time)
        for q in [
            "SELECT k FROM \"open*\"",
            "SELECT k, COUNT(*) c FROM \"open*\" GROUP BY k ORDER BY c",
        ] {
            let v = good(&s, r, "POST /_sql", &json!({"query": q, "fetch_size": 1}).to_string());
            let c = v["cursor"].as_str().unwrap();
            let next = json!({ "cursor": c }).to_string();
            for who in [other, None] {
                assert_eq!(call(&s, who, "POST /_sql", &next).0, 404, "{q}");
                let (st, v) = call(&s, who, "POST /_sql/close", &next);
                assert!(st == 404 || v["succeeded"] == false, "{q}: {st} {v}");
            }
            good(&s, r, "POST /_sql", &next);
        }
        let body = json!({"query": "SELECT k FROM \"open*\"", "fetch_size": 1, "keep_on_completion": true,
            "wait_for_completion_timeout": "10s"});
        let v = good(&s, r, "POST /_sql", &body.to_string());
        let id = v["id"].as_str().unwrap();
        for who in [other, None] {
            for line in [
                format!("GET /_sql/async/{id}?format=json"),
                format!("GET /_sql/async/status/{id}"),
                format!("DELETE /_sql/async/delete/{id}"),
            ] {
                assert_eq!(call(&s, who, &line, "").0, 404, "{line}");
            }
        }
        good(&s, r, &format!("DELETE /_sql/async/delete/{id}"), "");
        // (what one may not read is not there)
        let q = r#"{"query":"SELECT k FROM secret"}"#;
        for line in ["POST /_sql", "POST /_sql/translate"] {
            let (st, v) = call(&s, r, line, q);
            let why = v["error"]["reason"].as_str().unwrap();
            assert!(st == 400 && why.ends_with("Unknown index [secret]"), "{line}: {v}");
        }
    }

    /// The routes that need another role than `read` to look (`GET`, `HEAD`) and `admin` for all else.
    const ODD_ROLES: &str = "Read DELETE /_async_search/x
        Read DELETE /_eql/search/x
        Write DELETE /_kv/_command
        Write DELETE /_kv/x
        Read DELETE /_pit
        Read DELETE /_query/async/x
        Read DELETE /_search/scroll
        Read DELETE /_search/scroll/x
        Read DELETE /_sql/async/delete/x
        Read POST /_sql/close
        Read POST /_sql/translate
        Write DELETE /x/_doc/x
        Write GET /_flush
        Admin GET /_cache/clear
        Admin GET /x/_cache/clear
        Read POST /_cluster/allocation/explain
        Read POST /_msearch/template
        Read POST /_mtermvectors
        Read POST /_rank_eval
        Read POST /x/_msearch/template
        Read POST /x/_mtermvectors
        Read POST /x/_mvt/x/x/x/x
        Read POST /x/_rank_eval
        Read POST /x/_lifecycle/explain
        Admin GET /_ingest/pipeline/_simulate
        Admin GET /_ingest/pipeline/x/_simulate
        Admin GET /_scripts/painless/_execute
        Admin GET /_transform/_preview
        Admin GET /_transform/x/_preview
        Write GET /_refresh
        Admin GET /_security
        Admin GET /_security/_query/role
        Admin GET /_security/_query/user
        None GET /_security/api_key
        Admin GET /_security/cross_cluster/api_key
        Admin GET /_security/privilege
        Admin GET /_security/privilege/_builtin
        Admin GET /_security/profile/_has_privileges
        Admin GET /_security/profile/_suggest
        Admin GET /_security/profile/x
        Admin GET /_security/role
        Admin GET /_security/role_mapping
        Admin GET /_security/role_mapping/x
        Admin GET /_security/service
        Admin GET /_security/service/x
        Admin GET /_security/service/x/x
        Admin GET /_security/service/x/x/credential
        Admin GET /_security/user
        None GET /_security/user/_has_privileges
        None GET /_security/user/_privileges
        Write GET /x/_flush
        Write GET /x/_refresh
        Admin GET /x/_reload_search_analyzers
        Admin HEAD /_security
        Admin HEAD /_security/cross_cluster/api_key
        None DELETE /_security/api_key
        Read POST /_async_search
        Read POST /_analyze
        Read POST /_application/search_application/x/_render_query
        Read POST /_application/search_application/x/_search
        Write POST /_bulk
        Read POST /_count
        Read POST /_field_caps
        Write POST /_flush
        Read POST /_kv/_command
        Write POST /_kv/x
        Read POST /_mget
        Read POST /_msearch
        Read POST /_query
        Read POST /_query/async
        Read POST /_query/async/x/stop
        Write POST /_queue/x
        Write POST /_queue/x/_pop
        Write POST /_refresh
        Write POST /_reindex
        Read POST /_render/template
        Read POST /_render/template/x
        Read POST /_search
        Read POST /_search/scroll
        Read POST /_search/scroll/x
        Read POST /_search/template
        Read POST /_search_shards
        Read POST /_security/_query/api_key
        None POST /_security/api_key
        None POST /_security/api_key/_bulk_update
        None POST /_security/api_key/clone
        None POST /_security/api_key/grant
        None POST /_security/api_key/x/_clear_cache
        None POST /_security/user/_has_privileges
        None POST /_security/user/_password
        Read POST /_sql
        Read POST /_sql/x
        Read POST /_validate/query
        Read POST /x/_async_search
        Read POST /x/_analyze
        Write POST /x/_bulk
        Read POST /x/_count
        Write POST /x/_create/x
        Write POST /x/_delete_by_query
        Write POST /x/_doc
        Write POST /x/_doc/x
        Write POST /x/_doc/x/_update
        Read POST /x/_eql/search
        Read POST /x/_explain/x
        Read POST /x/_field_caps
        Write POST /x/_flush
        Read POST /x/_mget
        Read POST /x/_msearch
        Read POST /x/_pit
        Write POST /x/_refresh
        Read POST /x/_search
        Read POST /x/_search/template
        Read POST /x/_search_shards
        Read POST /x/_terms_enum
        Read POST /x/_termvectors
        Read POST /x/_termvectors/x
        Write POST /x/_update/x
        Write POST /x/_update_by_query
        Read POST /x/_validate/query
        Write PUT /_bulk
        Read PUT /_field_caps
        Write PUT /_kv/_command
        Write PUT /_kv/x
        Read PUT /_mget
        Write PUT /_queue/x
        None PUT /_security/api_key
        None PUT /_security/api_key/grant
        None PUT /_security/api_key/x
        None PUT /_security/user/_password
        Read PUT /_sql/x
        Read PUT /_validate/query
        Write PUT /x/_bulk
        Write PUT /x/_create/x
        Write PUT /x/_doc/x
        Read PUT /x/_explain/x
        Read PUT /x/_field_caps
        Read PUT /x/_mget
        Read PUT /x/_terms_enum
        Read PUT /x/_termvectors
        Read PUT /x/_termvectors/x
        Read PUT /x/_validate/query";

    /// The routes of the server by its sources, as method and path; a name in a path is `x`.
    fn routes() -> crate::btree::BTreeSet<(String, Vec<String>)> {
        // arms of `match (method, parts)`: the method pattern, then the segments
        let arm =
            regex::Regex::new(r#"\(\s*(_|"[A-Z]+"(?:\s*\|\s*"[A-Z]+")*)\s*,\s*((?:\[[^\]]*\]\s*\|?\s*)+)\)"#).unwrap();
        let list = regex::Regex::new(r"\[([^\]]*)\]").unwrap();
        let word = regex::Regex::new(r#""([^"]+)""#).unwrap();
        let mut all = crate::btree::BTreeSet::new();
        // (the arms of a part of the API begin after what leads to it)
        let routers = [
            (&[][..], "api.rs"),
            (&[], "cluster.rs"),
            (&[], "snapshot.rs"),
            (&[], "kvglue.rs"),
            (&[], "absent.rs"),
            (&["_ingest", "pipeline"], "ingest.rs"),
            (&["_enrich"], "enrich.rs"),
            (&["_inference"], "inference.rs"),
            (&["_transform"], "transform.rs"),
            (&["_slm"], "slm.rs"),
            (&["_query_rules"], "qrules.rs"),
            (&["_synonyms"], "synsets.rs"),
            (&["_application", "search_application"], "searchapp.rs"),
            (&["_security"], "rights.rs"),
            (&["_security"], "apikeys.rs"),
        ];
        // (these look at the path of a request, and do not answer it)
        let others = ["auth.rs", "ixopts.rs", "service.rs"];
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let text = |name: &str| std::fs::read_to_string(dir.join(name)).unwrap();
        for file in std::fs::read_dir(&dir).unwrap() {
            let name = file.unwrap().file_name().into_string().unwrap();
            if !name.ends_with(".rs") || others.contains(&name.as_str()) || routers.iter().any(|(_, f)| *f == name) {
                continue;
            }
            let source = text(&name);
            let source = source.split("\nmod tests {").next().unwrap();
            let routes = arm.captures_iter(source).any(|c| c[2].contains('"'));
            assert!(!routes, "{name} answers requests: say here under which path");
        }
        for (front, file) in routers {
            let source = text(file);
            let source = source.split("\nmod tests {").next().unwrap();
            let mut found = 0;
            for c in arm.captures_iter(source) {
                found += 1;
                let methods: Vec<&str> = match &c[1] {
                    "_" => vec!["GET", "HEAD", "POST", "PUT", "DELETE"],
                    some => word.captures_iter(some).map(|m| m.get(1).unwrap().as_str()).collect(),
                };
                // (`[p, ..]` answers for what no other arm took)
                for l in list
                    .captures_iter(&c[2])
                    .filter(|l| !l[1].ends_with("..") || l[1].contains('"'))
                {
                    let mut variants: Vec<Vec<String>> = vec![front.iter().map(|f| f.to_string()).collect()];
                    for seg in l[1]
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty() && !s.ends_with(".."))
                    {
                        let mut alts: Vec<&str> = word.captures_iter(seg).map(|m| m.get(1).unwrap().as_str()).collect();
                        if alts.is_empty() {
                            alts.push("x");
                        }
                        let longer = |v: &Vec<String>, a: &str| v.iter().cloned().chain([a.to_string()]).collect();
                        variants = variants
                            .iter()
                            .flat_map(|v| alts.iter().map(move |a| longer(v, a)))
                            .collect();
                    }
                    for (m, v) in methods.iter().flat_map(|m| variants.iter().map(move |v| (m, v))) {
                        all.insert((m.to_string(), v.clone()));
                    }
                }
            }
            assert!(found > 5, "the pattern does not find the routes of {file}");
        }
        all
    }

    /// Every path of the router has a place in the table, so that a new endpoint is classified when it is added; and the
    /// role that it needs is the one that is written down here.
    #[test]
    fn every_endpoint_is_classified() {
        let mut odd = String::new();
        let routes = routes();
        assert!(
            routes.len() > 300,
            "{}: the pattern does not find the router",
            routes.len()
        );
        for (method, path) in &routes {
            let parts: Vec<&str> = path.iter().map(String::as_str).collect();
            let line = format!("{method} /{}", path.join("/"));
            let role = match parts[..] {
                ["_internal", ..] => {
                    // (no role opens it: it takes the secret of the cluster)
                    let r = Request {
                        method: method.clone(),
                        path: format!("/{}", path.join("/")),
                        query: vec![],
                        headers: vec![],
                        body: vec![],
                    };
                    let r = crate::auth::check_internal(&r, "admin", Role::Admin, false);
                    assert_eq!(r.expect("refused").status, 403, "{line}");
                    continue;
                }
                ["_kv" | "_queue", ..] => crate::kvglue::required_role(method, &parts),
                _ => {
                    assert!(
                        place(method, &parts).is_some(),
                        "{line}: say in `scope::place` which names it uses and test it"
                    );
                    required_role(method, &parts)
                }
            };
            let usual = if matches!(method.as_str(), "GET" | "HEAD") {
                Role::Read
            } else {
                Role::Admin
            };
            if role != usual {
                odd.push_str(&format!("{role:?} {line}\n"));
            }
        }
        // whoever adds a route here says that a reader may send it, or a writer
        let want: String = ODD_ROLES.lines().map(|l| format!("{}\n", l.trim())).collect();
        let differs = |a: &str, b: &str| -> Vec<String> {
            a.lines()
                .filter(|l| !b.lines().any(|x| x == *l))
                .map(String::from)
                .collect()
        };
        let (new, gone) = (differs(&odd, &want), differs(&want, &odd));
        assert!(
            new.is_empty() && gone.is_empty(),
            "not in the table: {new:#?}, not so: {gone:#?}"
        );
        assert_eq!(place("GET", &["_new"]), None);
        assert_eq!(place("GET", &["i", "_new"]), None);
        assert_eq!(place("POST", &["_search", "_bulk"]), None);
    }

    #[test]
    fn marks_of_ids() {
        let before = enter(None);
        assert_eq!(unseal("cdbP00"), Some("cdbP00"));
        drop(before);
        let _r = enter(reader().map(|c| Arc::new(Caller::user(c.clone()))));
        assert_eq!(unseal("cdbP00"), None);
        assert_eq!(unseal("cdbP00.ff"), None);
        assert_eq!(current().map(|c| c.name.clone()).as_deref(), Some("r"));
    }
}
