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
    list.iter().try_for_each(|i| i.check_kept())?;
    let list: Vec<Arc<Index>> = list.into_iter().filter(|i| i.is_closed() != close).collect();
    if !list.is_empty() {
        if let Some(n) = srv.node.get().filter(|_| close) {
            n.none_older("closing an index")?;
        }
        if close {
            // (whatever the journal is allowed to have in memory only)
            for i in &list {
                // (who may close it by the name of an alias need not have a right on its own name)
                let (status, r) = crate::scope::with_names([i.name.clone()], || {
                    srv.call("POST", &format!("/{}/_flush", i.name), vec![], &J::Null)
                });
                if status >= 300 && !i.is_closed() {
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
        if !close {
            // (sets that were changed meanwhile)
            list.iter().for_each(|i| crate::synsets::settle(srv, i));
        }
    }
    if srv.node.get().is_none() {
        srv.save_catalog()?;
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

/// The indices named: by their names, their aliases or a wildcard. A data stream is none, and a wildcard that finds one
/// does not stand for its indices.
fn these(srv: &Server, names: &str) -> EsResult<Vec<Arc<Index>>> {
    let cat = srv.cat();
    let stream = |n: &&str| crate::datastream::is_in(&cat.meta, n);
    let resolve = |names: &str| -> EsResult<Vec<Arc<Index>>> {
        let mut all = cat.resolve(names, true)?;
        let parts: Vec<&str> = names.split(',').map(str::trim).collect();
        all.retain(|i| {
            let of_stream = || i.names().iter().any(|n| stream(&n.as_str()));
            let own = || {
                parts
                    .iter()
                    .any(|p| !p.starts_with('-') && crate::util::named(p, &i.name))
            };
            own() || !of_stream()
        });
        Ok(all)
    };
    if let Some(name) = names.split(',').map(str::trim).find(stream) {
        if crate::ixopts::now().ignore_unavailable {
            let rest: Vec<&str> = names.split(',').map(str::trim).filter(|n| !stream(n)).collect();
            let rest = Some(rest.join(",")).filter(|r| !r.is_empty());
            return rest.map_or(Ok(Vec::new()), |r| resolve(&r));
        }
        let mut e = EsError::index_not_found(name);
        e.extra.insert(1, ("excluded_ds".into(), json!("true")));
        return Err(e);
    }
    resolve(names)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::medium_tests::good;

    #[test]
    fn a_wildcard_leaves_the_indices_of_streams_alone() {
        let s = crate::oracle::server();
        good(
            &s,
            "PUT /_index_template/t",
            r#"{"index_patterns":["logs-s*"],"data_stream":{}}"#,
        );
        good(&s, "PUT /_data_stream/logs-s", "");
        good(&s, "PUT /logs-i", "");
        let names = |e: &str| these(&s, e).unwrap().iter().map(|i| i.name.clone()).collect::<Vec<_>>();
        assert_eq!(names("logs*"), ["logs-i"]);
        let own = s.cat().resolve("logs-s", true).unwrap()[0].name.clone();
        assert!(names(&own).iter().eq([&own]));
    }
}
