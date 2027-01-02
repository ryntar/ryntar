//! Service accounts (`_security/service`): the accounts Elasticsearch has for the programs that belong to it, Kibana and
//! the Fleet server above all. They have no password; a program signs in with a token (`Authorization: Bearer`) that an
//! administrator makes for it.
//!
//! What an account may do is fixed ([`ACCOUNTS`]) and becomes the rights of this server as a role does. Besides, an account
//! may use what its cluster privileges name one by one, as far as it is in [`opened`]: an index template takes
//! `manage_index_templates` and not the role `admin`.
use crate::api::{body_json, Server};
use crate::apikeys;
use crate::auth::{self, Caller, Role};
use crate::error::{EsError, EsResult};
use crate::http::Request;
use crate::rights::{self, changed, validation};
use rdb_common::sync::{Mutex, OnceLock};
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;
use std::sync::Arc;

/// The accounts and their roles, as `GET /_security/service` of Elasticsearch 9.5.7 tells them.
const ACCOUNTS: &str = include_str!("service_accounts.json");

/// `namespace/service/token`: the hash of the secret and its salt.
const SECTION: &str = "security_service_tokens";
/// The realm of the accounts.
pub(crate) const REALM: &str = "_service_account";
/// What the bytes of a token begin with.
const FRONT: [u8; 4] = [0, 1, 0, 1];

/// How many tokens there can be: every node has them all in memory.
const MOST: usize = 10_000;

/// The roles of the accounts by their names, in the order of Elasticsearch.
fn roles() -> &'static Map<String, J> {
    static R: OnceLock<Map<String, J>> = OnceLock::new();
    // (without them there are no accounts: nobody signs in)
    R.get_or_init(|| crate::jsonin::from_str(ACCOUNTS).unwrap_or_default())
}

/// The role of the account `name`.
pub(crate) fn role(name: &str) -> Option<&'static J> {
    roles().get(name)
}

fn caller(name: &str, token: &str) -> Option<Arc<Caller>> {
    let rights = rights::rights_of(name, [role(name)?]);
    Some(Arc::new(Caller::service(rights, token)))
}

/// The account `name`, for work that goes on without a request.
pub(crate) fn account(name: &str) -> Option<Arc<Caller>> {
    caller(name, "")
}

/// The account as a user.
pub(crate) fn user(name: &str) -> J {
    json!({
        "username": name, "roles": [], "full_name": format!("Service account - {name}"), "email": null,
        "metadata": {"_elastic_service_account": true}, "enabled": true,
    })
}

// ---- signing in

fn valid_token_name(name: &str) -> bool {
    (1..=256).contains(&name.len())
        && !name.starts_with('_')
        && name.bytes().all(|c| c.is_ascii_alphanumeric() || b"-_".contains(&c))
}

/// The account, the name and the secret of a token. `None`: it is not one.
pub(crate) fn parse(text: &str) -> Option<(String, String, Vec<u8>)> {
    let bytes = auth::base64_decode(text)?;
    let rest = bytes.strip_prefix(&FRONT)?;
    let at = rest.iter().position(|c| *c == b':')?;
    let name = std::str::from_utf8(&rest[..at]).ok()?;
    let (account, token) = name.rsplit_once('/')?;
    let (space, service) = account.split_once('/')?;
    if space.is_empty() || service.is_empty() || service.contains('/') || !valid_token_name(token) {
        return None;
    }
    Some((account.to_string(), token.to_string(), rest[at + 1..].to_vec()))
}

/// The account whose token this is. The record is read for each request: one that is deleted is of no use from then on.
pub(crate) fn sign_in(srv: &Server, account: &str, token: &str, secret: &[u8]) -> Option<Arc<Caller>> {
    let id = format!("{account}/{token}");
    let record = srv.meta_doc(SECTION, &id);
    let of = |k: &str| record.as_ref().and_then(|r| r[k].as_str()).filter(|t| !t.is_empty());
    // (a secret of 128 random bits: see `apikeys`. One that is not there takes as long)
    let given = apikeys::hash(of("salt").unwrap_or("none"), secret);
    let right = auth::ct_eq(given.as_bytes(), of("hash").unwrap_or("none").as_bytes());
    if !right || of("salt").is_none() {
        return None;
    }
    // (what was made for the name is kept: the account does not change. That the token is good is not)
    static KNOWN: OnceLock<Mutex<HashMap<String, Arc<Caller>>>> = OnceLock::new();
    let known = KNOWN.get_or_init(Default::default);
    let lock = || known.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(c) = lock().get(&id) {
        return Some(c.clone());
    }
    let made = caller(account, token)?;
    let mut known = lock();
    if known.len() >= MOST {
        known.clear();
    }
    known.insert(id, made.clone());
    Some(made)
}

// ---- what an account may do beyond the roles of this server

/// The action of a request to the cluster that a privilege of its own opens to an account. What is not here needs the role
/// of [`crate::scope::place`]: transforms, for one, whose owner may read and write by roles only.
fn opened(method: &str, parts: &[&str]) -> Option<&'static str> {
    let get = matches!(method, "GET" | "HEAD");
    let change = |put: &'static str, delete: &'static str| match method {
        "PUT" | "POST" => Some(put),
        "DELETE" => Some(delete),
        _ => None,
    };
    match parts {
        ["_index_template", "_simulate" | "_simulate_index", ..] => Some("indices:admin/index_template/simulate"),
        ["_index_template", ..] if get => Some("indices:admin/index_template/get"),
        ["_index_template", _] => change(
            "indices:admin/index_template/put",
            "indices:admin/index_template/delete",
        ),
        ["_component_template", ..] if get => Some("cluster:admin/component_template/get"),
        ["_component_template", _] => change(
            "cluster:admin/component_template/put",
            "cluster:admin/component_template/delete",
        ),
        ["_template", ..] if get => Some("indices:admin/template/get"),
        ["_template", _] => change("indices:admin/template/put", "indices:admin/template/delete"),
        ["_ingest", "pipeline", "_simulate"] | ["_ingest", "pipeline", _, "_simulate"] => {
            Some("cluster:admin/ingest/pipeline/simulate")
        }
        ["_ingest", "pipeline", ..] if get => Some("cluster:admin/ingest/pipeline/get"),
        ["_ingest", "pipeline", _] => change(
            "cluster:admin/ingest/pipeline/put",
            "cluster:admin/ingest/pipeline/delete",
        ),
        ["_ilm", "policy", ..] if get => Some("cluster:admin/ilm/get"),
        ["_ilm", "policy", _] => change("cluster:admin/ilm/put", "cluster:admin/ilm/delete"),
        ["_ilm", "status"] if get => Some("cluster:admin/ilm/operation_mode/get"),
        ["_ilm", "start"] if method == "POST" => Some("cluster:admin/ilm/start"),
        ["_ilm", "stop"] if method == "POST" => Some("cluster:admin/ilm/stop"),
        ["_slm", "policy", ..] if get => Some("cluster:admin/slm/get"),
        ["_slm", "stats"] if get => Some("cluster:admin/slm/stats"),
        ["_slm", "status"] if get => Some("cluster:admin/slm/status"),
        ["_cluster", "state", ..] if get => Some("cluster:monitor/state"),
        ["_health_report"] | ["_health_report", _] if get => Some("cluster:monitor/health_api"),
        ["_transform", "_stats"] | ["_transform", _, "_stats"] if get => Some("cluster:monitor/transform/stats/get"),
        ["_transform", "_preview"] | ["_transform", _, "_preview"] => None,
        ["_transform"] | ["_transform", _] if get => Some("cluster:monitor/transform/get"),
        ["_enrich", "_stats"] if get => Some("cluster:monitor/xpack/enrich/stats"),
        ["_enrich", "policy", ..] if get => Some("cluster:admin/xpack/enrich/get"),
        ["_enrich", "policy", _] => change("cluster:admin/xpack/enrich/put", "cluster:admin/xpack/enrich/delete"),
        ["_enrich", "policy", _, "_execute"] if !get && method != "DELETE" => {
            Some("cluster:admin/xpack/enrich/execute")
        }
        ["_inference", ..] if get => Some("cluster:monitor/xpack/inference/get"),
        ["_inference", ..] if method == "POST" => Some("cluster:monitor/xpack/inference/post"),
        ["_inference", ..] => change(
            "cluster:admin/xpack/inference/put",
            "cluster:admin/xpack/inference/delete",
        ),
        ["_scripts", "painless", ..] => None,
        ["_scripts", _] if get => Some("cluster:admin/script/get"),
        ["_scripts", _] | ["_scripts", _, _] => change("cluster:admin/script/put", "cluster:admin/script/delete"),
        ["_tasks", "_cancel"] | ["_tasks", _, "_cancel"] if method == "POST" => Some("cluster:admin/tasks/cancel"),
        ["_monitoring", "bulk"] => Some("cluster:admin/xpack/monitoring/bulk"),
        ["_security", "privilege", "_builtin"]
        | ["_security", "privilege"]
        | ["_security", "privilege", _]
        | ["_security", "privilege", _, _]
        | ["_security", "profile", _]
        | ["_security", "profile", _, "_data"] => security_action(method, parts).map(|(a, _)| a),
        _ => None,
    }
}

/// The action of a request below `_security`, and the privileges that give it.
pub(crate) fn security_action(method: &str, parts: &[&str]) -> Option<(&'static str, &'static str)> {
    const ALL: &str = "manage_security,all";
    const READ: &str = "read_security,manage_security,all";
    const TOKENS: &str = "manage_service_account,manage_security,all";
    const PROFILES: &str = "manage_user_profile,manage_security,all";
    const SEE_PROFILES: &str = "manage_user_profile,read_security,manage_security,all";
    let get = matches!(method, "GET" | "HEAD");
    Some(match parts.get(1..)? {
        ["role", _, "_clear_cache"] => ("cluster:admin/xpack/security/roles/cache/clear", ALL),
        ["realm", _, "_clear_cache"] => ("cluster:admin/xpack/security/realm/cache/clear", ALL),
        [.., "_clear_cache"] => ("cluster:admin/xpack/security/cache/clear", ALL),
        ["role"] if method == "DELETE" => ("cluster:admin/xpack/security/role/bulk_delete", ALL),
        ["role"] if !get => ("cluster:admin/xpack/security/role/bulk_put", ALL),
        ["role", ..] if get => ("cluster:admin/xpack/security/role/get", READ),
        ["role", ..] if method == "DELETE" => ("cluster:admin/xpack/security/role/delete", ALL),
        ["role", ..] => ("cluster:admin/xpack/security/role/put", ALL),
        ["role_mapping", ..] if get => ("cluster:admin/xpack/security/role_mapping/get", READ),
        ["role_mapping", ..] if method == "DELETE" => ("cluster:admin/xpack/security/role_mapping/delete", ALL),
        ["role_mapping", ..] => ("cluster:admin/xpack/security/role_mapping/put", ALL),
        ["_query", "role"] => ("cluster:admin/xpack/security/role/query", READ),
        ["_query", "user"] => ("cluster:admin/xpack/security/user/query", READ),
        ["user", _, "_password"] => ("cluster:admin/xpack/security/user/change_password", ALL),
        ["user", _, "_enable" | "_disable"] => ("cluster:admin/xpack/security/user/set_enabled", ALL),
        ["user", ..] if get => ("cluster:admin/xpack/security/user/get", READ),
        ["user", ..] if method == "DELETE" => ("cluster:admin/xpack/security/user/delete", ALL),
        ["user", ..] => ("cluster:admin/xpack/security/user/put", ALL),
        ["service", _, _, "credential"] => (
            "cluster:admin/xpack/security/service_account/credential/get",
            "manage_service_account,read_security,manage_security,all",
        ),
        ["service", ..] if get => (
            "cluster:admin/xpack/security/service_account/get",
            "manage_service_account,read_security,manage_security,all",
        ),
        ["service", ..] if method == "DELETE" => ("cluster:admin/xpack/security/service_account/token/delete", TOKENS),
        ["service", ..] => ("cluster:admin/xpack/security/service_account/token/create", TOKENS),
        ["privilege", "_builtin"] if get => ("cluster:admin/xpack/security/privilege/builtin/get", READ),
        ["privilege", ..] if get => ("cluster:admin/xpack/security/privilege/get", READ),
        ["privilege", ..] if method == "DELETE" => ("cluster:admin/xpack/security/privilege/delete", ALL),
        ["privilege", ..] => ("cluster:admin/xpack/security/privilege/put", ALL),
        ["profile", "_activate"] => ("cluster:admin/xpack/security/profile/activate", PROFILES),
        ["profile", "_suggest"] => ("cluster:admin/xpack/security/profile/suggest", SEE_PROFILES),
        ["profile", "_has_privileges"] => ("cluster:admin/xpack/security/profile/has_privileges", SEE_PROFILES),
        ["profile", _, "_data"] => ("cluster:admin/xpack/security/profile/put/data", PROFILES),
        ["profile", _, _] => ("cluster:admin/xpack/security/profile/set_enabled", PROFILES),
        ["profile", ..] if get => ("cluster:admin/xpack/security/profile/get", SEE_PROFILES),
        _ => return None,
    })
}

/// Whether the account `cred` may send this request to the cluster though it has not the role for it.
pub(crate) fn opens(srv: &Server, cred: &Caller, req: &Request, parts: &[&str]) -> EsResult<bool> {
    let Some(role) = role(&cred.name).filter(|_| cred.service.is_some()) else {
        return Ok(false);
    };
    let Some(action) = opened(&req.method, parts) else {
        return Ok(false);
    };
    let roles = std::slice::from_ref(role);
    // (the table of actions has not what these two give)
    let by_name = match action {
        "cluster:admin/ilm/get" | "cluster:admin/ilm/operation_mode/get" => "read_ilm",
        "cluster:admin/slm/get" | "cluster:admin/slm/status" => "read_slm",
        _ => "all",
    };
    if !rights::cluster_gives(roles, action) && !rights::has_cluster(roles, by_name) {
        return by_application(role, req, parts);
    }
    Ok(match parts {
        // (a policy works with the rights of the server: whoever changes it must have those on the indices it is for)
        ["_ilm", "policy", name] if !matches!(req.method.as_str(), "GET" | "HEAD") => {
            let users = crate::ilmrun::users(srv, name);
            users.iter().all(|i| cred.role_on(i) >= Role::Admin)
        }
        // (and what a policy copies, those may read who read by the pipeline)
        ["_enrich", "policy", _] if matches!(req.method.as_str(), "PUT" | "POST") => {
            let body = body_json(req)?;
            let of = body.as_object().into_iter().flat_map(|o| o.values());
            let names = of
                .flat_map(|p| rights::strings(&p["indices"]))
                .flat_map(|n| n.split(','));
            let mut names = names.filter(|n| !n.starts_with('-'));
            names.all(|n| !n.contains(':') && cred.role_on_all(Role::Read, n))
        }
        _ => true,
    })
}

/// What the `global` privileges of a role give: the privileges of some applications, and their data in the profiles.
fn by_application(role: &J, req: &Request, parts: &[&str]) -> EsResult<bool> {
    let covered = |by: &J, name: &str| rights::strings(by).any(|p| rights::covers(p, name));
    let (manage, write) = (
        &role["global"]["application"]["manage"]["applications"],
        &role["global"]["profile"]["write"]["applications"],
    );
    Ok(match (req.method.as_str(), &parts[1..]) {
        ("GET", ["privilege", app] | ["privilege", app, _]) | ("DELETE", ["privilege", app, _]) => covered(manage, app),
        ("PUT" | "POST", ["privilege"]) => match (manage.is_null(), body_json(req)?) {
            (true, _) => false,
            (_, J::Object(o)) => o.keys().all(|app| covered(manage, app)),
            // (the request is refused for what it is)
            _ => true,
        },
        ("PUT" | "POST", ["profile", _, "_data"]) if !write.is_null() => {
            let body = body_json(req)?;
            let of = |k: &str| {
                body[k]
                    .as_object()
                    .into_iter()
                    .flat_map(|o| o.keys())
                    .all(|a| covered(write, a))
            };
            of("labels") && of("data")
        }
        _ => false,
    })
}

// ---- the endpoints

/// An error if the request brings a body where there is none.
pub(crate) fn no_body(req: &Request) -> EsResult<()> {
    match req.body.is_empty() {
        true => Ok(()),
        false => Err(EsError::illegal(format!(
            "request [{} {}] does not support having a body",
            req.method, req.path
        ))),
    }
}

/// `GET _security/service[/{namespace}[/{service}]]`.
pub(crate) fn get(names: &[&str]) -> J {
    let wanted = |n: &str| {
        let (space, service) = n.split_once('/').unwrap_or((n, ""));
        names.first().is_none_or(|w| *w == space) && names.get(1).is_none_or(|w| *w == service)
    };
    let all = roles().iter().filter(|(n, _)| wanted(n));
    J::Object(all.map(|(n, r)| (n.clone(), json!({"role_descriptor": r}))).collect())
}

fn bad_token_name(name: &str) -> String {
    format!("invalid service token name [{name}]. service account token name must have at least 1 character and at most 256 characters that are alphanumeric (A-Z, a-z, 0-9) or hyphen (-) or underscore (_). It must not begin with an underscore (_).")
}

fn check_token_name(name: &str) -> EsResult<()> {
    match valid_token_name(name) {
        true => Ok(()),
        false => Err(validation(&bad_token_name(name))),
    }
}

/// `POST _security/service/{namespace}/{service}/credential/token[/{name}]`. The secret is told once.
pub(crate) fn create(srv: &Server, req: &Request, account: &str, name: Option<&str>) -> EsResult<J> {
    no_body(req)?;
    let name = match name {
        Some(n) => n.to_string(),
        None => format!("token_{}", apikeys::text(&apikeys::random(15)?)),
    };
    check_token_name(&name)?;
    if role(account).is_none() {
        return Err(EsError::illegal(format!("service account [{account}] does not exist")));
    }
    srv.masters_know(6, "a token of a service account")?;
    if srv.with_meta(SECTION, |m| m.map_or(0, |m| m.len())) >= MOST {
        return Err(EsError::illegal(format!(
            "there are [{MOST}] tokens of service accounts already: delete those that are not used"
        )));
    }
    let (salt, secret) = (
        apikeys::text(&apikeys::random(16)?),
        apikeys::text(&apikeys::random(16)?),
    );
    let record = json!({
        "hash": apikeys::hash(&salt, secret.as_bytes()), "salt": salt, "creation": crate::util::now_ms() as u64,
    });
    let id = format!("{account}/{name}");
    changed(srv, SECTION, &id, |old| match old {
        // (this very record: its answer was lost, and the change was sent again)
        Some(old) if *old != record => Err(EsError::new(
            409,
            "version_conflict_engine_exception",
            format!("[service_account_token-{id}]: version conflict, document already exists (current version [1])"),
        )),
        _ => Ok(Some(record.clone())),
    })?;
    let mut value = FRONT.to_vec();
    value.extend_from_slice(format!("{id}:{secret}").as_bytes());
    let value = auth::base64_encode(&value);
    Ok(json!({"created": true, "token": {"name": name, "value": value.trim_end_matches('=')}}))
}

/// `DELETE .../credential/token/{name}`: whether there was one.
pub(crate) fn delete(srv: &Server, account: &str, name: &str) -> EsResult<bool> {
    check_token_name(name)?;
    let found = std::cell::Cell::new(false);
    changed(srv, SECTION, &format!("{account}/{name}"), |old| {
        found.set(old.is_some());
        Ok(None)
    })?;
    Ok(found.get())
}

/// `GET .../credential`: the names of the tokens. Those of files, which Elasticsearch has too, there are none of.
pub(crate) fn credentials(srv: &Server, account: &str) -> J {
    let front = format!("{account}/");
    let tokens: Map<String, J> = srv.with_meta(SECTION, |m| {
        let names = m
            .into_iter()
            .flat_map(|m| m.iter())
            .filter_map(|(k, _)| k.strip_prefix(&front));
        names.map(|n| (n.to_string(), json!({}))).collect()
    });
    json!({
        "service_account": account, "count": tokens.len(), "tokens": tokens,
        "nodes_credentials": {"_nodes": apikeys::nodes(srv)["_nodes"], "file_tokens": {}},
    })
}

/// `_clear_cache` of users, roles, privileges and tokens: a change of them is seen by the next request, so there is nothing
/// to clear. The answer names the nodes.
pub(crate) fn clear_cache(srv: &Server, req: &Request, rest: &[&str]) -> EsResult<J> {
    no_body(req)?;
    let mut out = apikeys::nodes(srv);
    match rest {
        ["realm", names, _] => {
            let names: Vec<&str> = names.split(',').filter(|n| !n.is_empty()).collect();
            let known = |n: &&&str| ["*", "_all", "default_file", "default_native"].contains(*n);
            if let Some(n) = names.iter().find(|n| !known(n)) {
                // (each node says so for itself)
                let why = json!({"type": "illegal_argument_exception", "reason": format!("could not find active realm [{n}]")});
                let ids = out["nodes"].as_object().into_iter().flat_map(|o| o.keys());
                let failures: Vec<J> = ids
                    .map(|id| json!({"type": "failed_node_exception", "reason": format!("Failed node [{id}]"), "node_id": id, "caused_by": why}))
                    .collect();
                out["_nodes"] = json!({
                    "total": out["_nodes"]["total"], "successful": 0, "failed": failures.len(), "failures": failures,
                });
                out["nodes"] = json!({});
            }
        }
        ["service", _, _, "credential", "token", names, _] => {
            let wrong = names.split(',').filter(|n| !n.is_empty() && *n != "*");
            if let Some(n) = wrong.into_iter().find(|n| !valid_token_name(n)) {
                return Err(EsError::illegal(bad_token_name(n)));
            }
        }
        _ => {}
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::Accounts;
    use crate::scope;

    type Who = Option<Arc<Caller>>;

    fn request(line: &str, body: &str) -> Request {
        let (method, path) = line.split_once(' ').unwrap();
        let (path, q) = path.split_once('?').unwrap_or((path, ""));
        let q = q.split('&').filter_map(|kv| kv.split_once('='));
        Request {
            method: method.into(),
            path: path.into(),
            query: q.map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            headers: Vec::new(),
            body: body.as_bytes().to_vec(),
        }
    }

    fn call(s: &Server, who: &Who, line: &str, body: &str) -> (u16, J) {
        let _as = scope::enter(who.clone());
        let req = request(line, body);
        let parts: Vec<&str> = req.path.split('/').skip(2).collect();
        match rights::routed(s, &req, &parts).unwrap() {
            Ok(r) => (r.status, crate::jsonin::from_slice(&r.body).unwrap()),
            Err(e) => (e.status, e.to_json()),
        }
    }

    fn token(s: &Server, account: &str, name: &str) -> String {
        let line = format!("POST /_security/service/{account}/credential/token/{name}");
        let (status, r) = call(s, &None, &line, "");
        assert_eq!(status, 200, "{r}");
        r["token"]["value"].as_str().unwrap().to_string()
    }

    fn signed(s: &Server, value: &str) -> Who {
        let (account, token, secret) = parse(value)?;
        s.service(&account, &token, &secret)
    }

    #[test]
    fn a_token_is_good_until_it_is_deleted() {
        let s = crate::oracle::server();
        let value = token(&s, "elastic/kibana", "k");
        let who = signed(&s, &value).unwrap();
        assert_eq!(
            (&*who.name, who.described().as_str()),
            ("elastic/kibana", "service account [elastic/kibana]")
        );
        // (it may come padded, and in the other alphabet)
        let bytes = auth::base64_decode(&value).unwrap();
        assert!(signed(&s, &auth::base64_encode(&bytes)).is_some());
        assert!(signed(&s, &auth::base64_encode(&bytes).replace('+', "-").replace('/', "_")).is_some());
        // (nothing of the secret is kept)
        let secret = String::from_utf8(parse(&value).unwrap().2).unwrap();
        assert_eq!(secret.len(), 22);
        let kept = s.meta_doc(SECTION, "elastic/kibana/k").unwrap().to_string();
        assert!(!kept.contains(&secret) && !kept.contains(&value), "{kept}");
        // neither another secret, nor another token or account with this one
        for (account, name, with) in [
            ("elastic/kibana", "k", "x".repeat(22)),
            ("elastic/kibana", "k", String::new()),
            ("elastic/kibana", "k", secret[..21].to_string()),
            ("elastic/kibana", "k2", secret.clone()),
            ("elastic/fleet-server", "k", secret.clone()),
            ("elastic/nope", "k", secret.clone()),
        ] {
            assert!(s.service(account, name, with.as_bytes()).is_none(), "{account} {name}");
        }
        // one of the same name is another one
        let again = call(
            &s,
            &None,
            "PUT /_security/service/elastic/kibana/credential/token/k",
            "",
        );
        assert_eq!(again.0, 409);
        let gone = "DELETE /_security/service/elastic/kibana/credential/token/k";
        assert_eq!(call(&s, &None, gone, ""), (200, json!({"found": true})));
        assert_eq!(call(&s, &None, gone, ""), (404, json!({"found": false})));
        assert!(signed(&s, &value).is_none());
        let new = token(&s, "elastic/kibana", "k");
        assert!(signed(&s, &value).is_none() && signed(&s, &new).is_some());
        // a record that is not whole lets nobody in
        s.meta_put(SECTION, "elastic/kibana/k", json!({"hash": "", "salt": ""}))
            .unwrap();
        assert!(signed(&s, &new).is_none() && s.service("elastic/kibana", "k", b"").is_none());
    }

    #[test]
    fn what_is_no_token_is_told_from_one() {
        let of = |b: &[u8]| parse(&auth::base64_encode(b));
        let with = |t: &str| of(&[&FRONT[..], t.as_bytes()].concat());
        assert!(with("elastic/kibana/k:abc").is_some_and(|t| t.2 == b"abc"));
        assert!(with("elastic/kibana/k:a:b").is_some_and(|t| t.2 == b"a:b"));
        for bad in [
            "",
            ":",
            "elastic/kibana/k",
            "elastic/kibana:abc",
            "elastic/kibana/_k:abc",
            "a/b/c/d:x",
            "//k:x",
            "elastic/kibana/:x",
        ] {
            assert!(with(bad).is_none(), "{bad}");
        }
        assert!(of(b"elastic/kibana/k:abc").is_none() && parse("%%%").is_none() && parse("").is_none());
    }

    /// A user may be called as an account is: neither has anything of the other.
    #[test]
    fn an_account_is_no_user_of_its_name() {
        let s = crate::oracle::server();
        let name = "elastic/fleet-server";
        rights::put_user(&s, name, &json!({"password": "secret1", "roles": ["superuser"]})).unwrap();
        let user = s.user(name.as_bytes(), b"secret1");
        let who = signed(&s, &token(&s, name, "t"));
        assert_ne!(user.as_ref().unwrap().owner(), who.as_ref().unwrap().owner());
        assert_eq!(call(&s, &who, "GET /_security/_authenticate", "").1["roles"], json!([]));
        let has = call(
            &s,
            &who,
            "POST /_security/user/_has_privileges",
            r#"{"cluster":["all","monitor"]}"#,
        )
        .1;
        assert_eq!(has["cluster"], json!({"all": false, "monitor": true}));
        let (status, r) = call(&s, &who, "PUT /_security/user/_password", r#"{"password":"changed"}"#);
        assert_eq!(status, 403, "{r}");
        assert!(s.user(name.as_bytes(), b"secret1").is_some());
        // (nor are the keys of one those of the other)
        let (status, made) = call(&s, &who, "POST /_security/api_key", r#"{"name":"k"}"#);
        assert_eq!(status, 200, "{made}");
        assert_eq!(
            call(&s, &user, "GET /_security/api_key?owner=true", "").1["api_keys"],
            json!([])
        );
        let own = call(&s, &who, "GET /_security/api_key?owner=true", "").1;
        assert_eq!(
            (&own["api_keys"][0]["realm"], &own["api_keys"][0]["username"]),
            (&json!(REALM), &json!(name))
        );
        let (id, secret) = auth::api_key(made["encoded"].as_str().unwrap()).unwrap();
        let key = Some(s.key(&id, &secret).unwrap());
        let has = call(
            &s,
            &key,
            "POST /_security/user/_has_privileges",
            r#"{"cluster":["all","monitor"]}"#,
        )
        .1;
        assert_eq!(has["cluster"], json!({"all": false, "monitor": true}));
    }

    /// Work that goes on without its request has the rights of the account, and not those of a user of its name.
    #[test]
    fn an_account_is_kept_as_one() {
        let s = crate::oracle::server();
        let who = signed(&s, &token(&s, "elastic/kibana", "k"));
        let kept = {
            let _as = scope::enter(who.clone());
            apikeys::keep_caller(&s)
        };
        let back = apikeys::kept_caller(&s, &kept).unwrap().unwrap();
        assert!(back.service.is_some() && back.owner() == who.unwrap().owner());
        assert_eq!(back.role_on(".kibana"), Role::Admin);
    }
}
