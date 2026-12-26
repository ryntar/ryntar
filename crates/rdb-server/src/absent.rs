//! Features of Elasticsearch that this server does not have, for a client that asks what there is of them: nothing.
//! Only questions are answered; a request that would make something of theirs is refused as any unknown one.
use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::http::Response;
use serde_json::{json, Value as J};

/// The answer to a request about such a feature; `None`: it is about something else.
pub fn answer(srv: &Server, method: &str, parts: &[&str]) -> Option<EsResult<Response>> {
    let v = match (method, parts) {
        // (the monitoring data of another product, when its collection is off)
        ("POST" | "PUT", ["_monitoring", "bulk"]) => json!({"took": 0, "ignored": true, "errors": false}),
        ("GET", ["_enrich", "policy"]) => json!({"policies": []}),
        ("GET", ["_remote", "info"]) => json!({}),
        ("GET", ["_inference"] | ["_inference", "_all"]) => json!({"endpoints": []}),
        ("GET", ["_streams", "status"]) => {
            let off = json!({"enabled": false});
            json!({"logs": off, "logs.ecs": off, "logs.otel": off})
        }
        ("GET", ["_transform"] | ["_transform", "_stats"]) => json!({"count": 0, "transforms": []}),
        ("GET", ["_transform", id] | ["_transform", id, "_stats"]) => match id.contains('*') || *id == "_all" {
            true => json!({"count": 0, "transforms": []}),
            false => return Some(Err(no_transform(id))),
        },
        ("GET", ["_xpack", "usage"]) => {
            let given = features();
            let one = |(k, v): (&String, &J)| (k.clone(), v.clone());
            J::Object(given.as_object().into_iter().flatten().map(one).collect())
        }
        ("GET", [idx, "_ccr", "info"]) => match srv.cat().resolve(idx, true) {
            Ok(_) => json!({"follower_indices": []}),
            Err(e) => return Some(Err(e)),
        },
        ("GET", [_, "_rollup", "data"]) => json!({}),
        ("GET", ["_resolve", "cluster"]) => cluster(None),
        // (there are no other clusters: whatever is asked is in this one)
        ("GET", ["_resolve", "cluster", expr]) => match srv.cat().resolve(expr, true) {
            Ok(l) => cluster(Some(Ok(!l.is_empty()))),
            Err(e) if e.typ == "index_not_found_exception" => cluster(Some(Err(e.reason))),
            Err(e) => return Some(Err(e)),
        },
        _ => return None,
    };
    Some(Ok(Response::json(200, crate::util_fmt::to_vec(&v))))
}

fn no_transform(id: &str) -> EsError {
    EsError::new(
        404,
        "resource_not_found_exception",
        format!("Transform with id [{id}] could not be found"),
    )
}

fn cluster(matching: Option<Result<bool, String>>) -> J {
    let mut c = json!({"connected": true, "skip_unavailable": false});
    match matching {
        Some(Ok(m)) => c["matching_indices"] = J::Bool(m),
        Some(Err(why)) => c["error"] = J::String(why),
        None => {}
    }
    c["version"] = json!({
        "number": crate::ES_VERSION, "build_flavor": "default",
        "minimum_wire_compatibility_version": "8.19.0", "minimum_index_compatibility_version": "8.0.0"
    });
    json!({"(local)": c})
}

/// What `_xpack` lists: the features there are, and those there are not.
pub fn features() -> J {
    let mut out = serde_json::Map::new();
    let mut add = |names: &[&str], available: bool, enabled: bool| {
        for n in names {
            out.insert(n.to_string(), json!({"available": available, "enabled": enabled}));
        }
    };
    add(
        &["data_streams", "eql", "esql", "ilm", "slm", "spatial", "sql"],
        true,
        true,
    );
    let without = [
        "aggregate_metric",
        "analytics",
        "archive",
        "ccr",
        "data_tiers",
        "enrich",
        "enterprise_search",
        "gpu_vector_indexing",
        "graph",
        "logsdb",
        "logstash",
        "ml",
        "monitoring",
        "rollup",
        "searchable_snapshots",
        "transform",
        "universal_profiling",
        "voting_only",
        "watcher",
    ];
    add(&without, false, false);
    add(&["security"], true, crate::auth::clients_enabled());
    out.sort_keys();
    J::Object(out)
}
