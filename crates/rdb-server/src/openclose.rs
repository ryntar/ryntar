//! `_close` and `_open`. A closed index keeps all it has, and no document of it is read or written. That it is closed is
//! one of its settings ([`crate::mapping::CLOSED`]), so it lasts as long as they do: over restarts, and in a cluster in
//! the state all nodes have.
use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::Index;
use rdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};

pub(crate) fn route(srv: &Server, req: &Request, names: Option<&str>, close: bool) -> EsResult<Response> {
    if !req.body.is_empty() {
        return Err(EsError::illegal(format!(
            "request [{} {}] does not support having a body",
            req.method, req.path
        )));
    }
    const KNOWN: &str = "timeout master_timeout wait_for_active_shards ignore_unavailable allow_no_indices \
        expand_wildcards pretty human error_trace filter_path format";
    if let Some((bad, _)) = (req.query.iter()).find(|(k, _)| !KNOWN.split_whitespace().any(|x| x == k)) {
        return Err(EsError::illegal(format!(
            "request [{}] contains unrecognized parameter: [{bad}]",
            req.path
        )));
    }
    let Some(names) = names else {
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: index is missing;",
        ));
    };
    if close && req.param("wait_for_active_shards") == Some("index-setting") {
        return Err(EsError::illegal("The 'index-setting' value for parameter 'wait_for_active_shards' is the default behaviour and this configuration value is not supported anymore. Please remove 'wait_for_active_shards=index-setting'."));
    }
    crate::util::check_destructive(names)?;
    let list = these(srv, names)?;
    let list: Vec<Arc<Index>> = list.into_iter().filter(|i| i.is_closed() != close).collect();
    if !list.is_empty() {
        if let Some(n) = srv.node.get().filter(|_| close) {
            let old = n.without_closing();
            if !old.is_empty() || !n.masters_know(4) {
                return Err(EsError::unsupported(format!(
                    "closing an index while nodes that are of an older version, or masters that are away and may be, belong to the cluster {old:?}"
                )));
            }
        }
        if close {
            // (whatever the journal is allowed to have in memory only)
            for i in &list {
                // (who may close it by the name of an alias need not have a right on its own name)
                let (status, r) = crate::scope::with_names([i.name.clone()], || {
                    srv.call("POST", &format!("/{}/_flush", i.name), vec![], &J::Null)
                });
                if status >= 300 {
                    return Err(EsError::new(
                        500,
                        "exception",
                        format!("index [{}] was not flushed and stays open: {r}", i.name),
                    ));
                }
            }
        }
        let on = if close { J::Bool(true) } else { J::Null };
        srv.update_all_settings_shared(&list, &json!({ crate::mapping::CLOSED: on }))?;
        if srv.node.get().is_none() {
            srv.save_catalog()?;
        }
    }
    let answer = match close {
        true => {
            let done: Map<String, J> = list.iter().map(|i| (i.name.clone(), json!({"closed": true}))).collect();
            json!({"acknowledged": true, "shards_acknowledged": !done.is_empty(), "indices": done})
        }
        false => json!({"acknowledged": true, "shards_acknowledged": true}),
    };
    Ok(Response::json(200, crate::util_fmt::to_vec(&answer)))
}

/// The indices named: by their names, their aliases or a wildcard. A data stream is none.
fn these(srv: &Server, names: &str) -> EsResult<Vec<Arc<Index>>> {
    let cat = srv.cat();
    let stream = |n: &&str| crate::datastream::is_in(&cat.meta, n);
    if let Some(name) = names.split(',').map(str::trim).find(stream) {
        if crate::ixopts::now().ignore_unavailable {
            return Ok(Vec::new());
        }
        let mut e = EsError::index_not_found(name);
        e.extra.insert(1, ("excluded_ds".into(), json!("true")));
        return Err(e);
    }
    cat.resolve(names, true)
}
