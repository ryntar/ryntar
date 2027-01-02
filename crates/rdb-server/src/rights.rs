//! Roles and users kept in the cluster (`_security/role`, `_security/user`) and `_has_privileges`.
//!
//! They exist only when client authentication is on (credentials in the auth file): those of the file sign in as
//! before and come first, an administrator among them creates the others. A role is stored as Elasticsearch
//! describes it, and `_has_privileges` answers by its rules. What a user may do is decided by the roles of ryntar
//! ([`crate::auth::Role`]), which are coarser, so a role of the cluster gives the greatest of them that does not go
//! beyond what it says; a privilege that has no counterpart gives nothing. Security of documents and fields is refused.
use crate::api::{body_json, Server};
use crate::auth::{self, is_restricted, Caller, Credential, IndexRole, Role};
use crate::btree::BTreeMap;
use crate::docapi::token_name;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::{appprivs, profiles, rolemap, service};
use rdb_common::sync::{Mutex, OnceLock};
use serde_json::{json, Map, Value as J};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;

const ROLES: &str = "security_roles";
const USERS: &str = "security_users";
const SUPERUSER: &str = "superuser";
/// Everything in Kibana, nothing else.
const KIBANA_ADMIN: &str = "kibana_admin";
const ITERATIONS: u32 = 10_000;

/// Which privilege includes which, computed with the classes of Elasticsearch 9.5.7: `I index_privilege: ...`,
/// `C cluster_privilege: ...`; then the actions of each (`i`, `c`), as its `_has_privileges` answers for them.
const TABLE: &str = include_str!("privileges.txt");

/// The privileges of a kind: the names and, for each, a bit for every privilege it includes.
struct Kind {
    names: Vec<&'static str>,
    includes: Vec<u128>,
    /// patterns of actions, by the privilege
    actions: HashMap<&'static str, Vec<&'static str>>,
}

/// Whether this names an action, or a pattern of them, and not a privilege.
fn is_action(name: &str) -> bool {
    ["cluster:", "indices:"].iter().any(|p| name.starts_with(p))
}

/// (An action stands for all whose names begin with its name.)
fn begun(action: &str) -> String {
    format!("{}*", action.trim_end_matches('*'))
}

impl Kind {
    fn new(tag: &str) -> Kind {
        let lines: Vec<(&str, &str)> = TABLE
            .lines()
            .filter_map(|l| l.strip_prefix(tag)?.trim_start().split_once(':'))
            .collect();
        let names: Vec<&'static str> = lines.iter().map(|(n, _)| *n).collect();
        let bit = |n: &str| names.iter().position(|x| *x == n).map_or(0, |i| 1u128 << i);
        let includes = lines
            .iter()
            .map(|(_, l)| l.split_whitespace().fold(0, |acc, n| acc | bit(n)))
            .collect();
        let tag = tag.to_lowercase();
        let actions = TABLE
            .lines()
            .filter_map(|l| l.strip_prefix(tag.as_str())?.split_once(": "))
            .map(|(n, l)| (n, l.split_whitespace().collect()))
            .collect();
        Kind {
            names,
            includes,
            actions,
        }
    }

    /// Whether an action may be named where this kind of privileges is.
    fn takes(&self, action: &str) -> bool {
        match self.position("manage_security").is_some() {
            true => ["cluster:", "indices:admin/template/", "indices:admin/index_template/"]
                .iter()
                .any(|p| action.starts_with(p)),
            false => action.starts_with("indices:"),
        }
    }

    /// Whether `action` is one of those the privileges `given` have.
    fn gives<'a>(&self, given: impl IntoIterator<Item = &'a str>, action: &str) -> bool {
        let asked = begun(action);
        given.into_iter().any(|g| match is_action(g) {
            true => covers(&begun(g), &asked),
            false => {
                let of = self.actions.get(g.to_ascii_lowercase().as_str());
                of.into_iter().flatten().any(|p| covers(p, &asked))
            }
        })
    }

    fn position(&self, name: &str) -> Option<usize> {
        self.names.iter().position(|n| n.eq_ignore_ascii_case(name))
    }

    fn bits(&self, names: &J) -> u128 {
        strings(names)
            .filter_map(|n| self.position(n))
            .fold(0, |acc, i| acc | self.includes[i])
    }

    fn bit(&self, name: &str) -> u128 {
        self.position(name).map_or(0, |i| 1 << i)
    }
}

fn index_kind() -> &'static Kind {
    static K: OnceLock<Kind> = OnceLock::new();
    K.get_or_init(|| Kind::new("I "))
}

fn cluster_kind() -> &'static Kind {
    static K: OnceLock<Kind> = OnceLock::new();
    K.get_or_init(|| Kind::new("C "))
}

pub(crate) fn strings(v: &J) -> impl Iterator<Item = &str> {
    let one = v.as_str().into_iter();
    one.chain(v.as_array().into_iter().flatten().filter_map(|x| x.as_str()))
}

/// Privileges of several groups together: what two of them give that neither does.
fn joined(bits: u128) -> u128 {
    let k = index_kind();
    let has = |n: &str| bits & k.bit(n) != 0;
    let mut out = bits;
    if has("create_index") && has("write") {
        out |= k.bit("auto_configure");
    }
    if has("manage") && has("read") {
        out |= k.bit("cross_cluster_replication");
    }
    out
}

/// Whether every name `inner` matches is matched by `outer` too (patterns with `*` and `?`). It may miss an
/// inclusion of unusual patterns, never the other way round.
pub(crate) fn covers(outer: &str, inner: &str) -> bool {
    let (o, i) = (outer.as_bytes(), inner.as_bytes());
    // (a request may have a hundred thousand of them compared with the patterns of a role)
    crate::util::paced(1 + i.len() / 16);
    let (mut a, mut b) = (0, 0);
    let mut back: Option<(usize, usize)> = None;
    while b < i.len() {
        if a < o.len() && o[a] == b'?' && i[b] != b'*' {
            a += 1;
            b = crate::util::after_char(i, b);
        } else if a < o.len() && o[a] != b'*' && i[b] != b'*' && o[a] == i[b] {
            a += 1;
            b += 1;
        } else if a < o.len() && o[a] == b'*' {
            back = Some((a, b));
            a += 1;
        } else if let Some((s, t)) = back {
            crate::util::paced(1);
            a = s + 1;
            b = crate::util::after_char(i, t);
            back = Some((s, b));
        } else {
            return false;
        }
    }
    o[a..].iter().all(|c| *c == b'*')
}

pub(crate) fn validation(why: &str) -> EsError {
    EsError::new(
        400,
        "action_request_validation_exception",
        format!("Validation Failed: 1: {why};"),
    )
}

fn unknown(kind: &Kind, what: &str, name: &str) -> String {
    let of = match what {
        "index" => "fixed indices privileges",
        _ => "cluster privilege names",
    };
    format!(
        "unknown {what} privilege [{name}]. a privilege must be either one of the predefined {of} [{}] or a pattern over one of the available {what} actions",
        kind.names.join(",")
    )
}

fn check_names(kind: &Kind, what: &str, given: &J, bad: &mut Vec<String>) {
    // (the list of those that are known is long: of many wrong ones the first tell enough)
    let wrong = strings(given).filter(|n| kind.position(n).is_none() && !kind.takes(n));
    let room = 20usize.saturating_sub(bad.len());
    bad.extend(wrong.take(room).map(|n| unknown(kind, what, n)));
}

/// [`check_names`] of a question about privileges.
fn known_names(kind: &Kind, what: &str, given: &J) -> EsResult<()> {
    let mut bad = Vec::new();
    check_names(kind, what, given, &mut bad);
    bad.into_iter().next().map_or(Ok(()), |why| Err(EsError::illegal(why)))
}

fn unreadable(why: String) -> EsError {
    EsError::new(400, "parse_exception", why)
}

/// A list of strings of the role `role`, which stands under `field`.
fn string_list(role: &str, field: &str, v: Option<&J>) -> EsResult<J> {
    let why = match v {
        None | Some(J::Null) => return Ok(json!([])),
        Some(J::Array(a)) => match a.iter().find(|x| !x.is_string()) {
            None => return Ok(J::Array(a.clone())),
            // (Elasticsearch has no name for the field here)
            Some(x) => format!(
                "could not parse [null] field. expected a string array but one of the value in the array is [{}]",
                token_name(x)
            ),
        },
        Some(x) => format!(
            "could not parse [{field}] field. expected a string array but found [{}] value instead",
            token_name(x)
        ),
    };
    let mut out = EsError::because(
        400,
        "parse_exception",
        format!("failed to parse role [{role}]"),
        unreadable(why),
    );
    out.wrap = true;
    Err(out)
}

/// The role `name` as it is stored, checked.
pub(crate) fn role_of(name: &str, body: &J) -> EsResult<J> {
    let mut bad = Vec::new();
    let role = role_read(name, body, &mut bad)?;
    match bad.is_empty() {
        true => Ok(role),
        false => Err(crate::apikeys::together(&bad)),
    }
}

/// [`role_of`]; the error: it cannot be read, `bad`: what can be read and is not taken.
pub(crate) fn role_read(name: &str, body: &J, bad: &mut Vec<String>) -> EsResult<J> {
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing("a request body is required"))?;
    for k in o.keys() {
        match k.as_str() {
            "cluster" | "indices" | "index" | "applications" | "run_as" | "metadata" | "transient_metadata"
            | "description" => {}
            "remote_indices" | "remote_cluster" | "global" | "restriction" => {
                return Err(EsError::unsupported(format!("[{k}] of a role")))
            }
            _ => {
                return Err(unreadable(format!(
                    "failed to parse role [{name}]. unexpected field [{k}]"
                )))
            }
        }
    }
    let cluster = string_list(name, "cluster", o.get("cluster"))?;
    check_names(cluster_kind(), "cluster", &cluster, bad);
    let wrong = |why: String| unreadable(format!("failed to parse indices privileges for role [{name}]. {why}"));
    if o.contains_key("indices") && o.contains_key("index") {
        return Err(wrong(
            "[index] and [indices] are the same field: only one of them may be there".into(),
        ));
    }
    let groups = match o.get("indices").or(o.get("index")) {
        None => &[][..],
        Some(J::Array(a)) => a,
        Some(v) => {
            return Err(wrong(format!(
                "expected field [indices] value to be an array, but found [{}] instead",
                token_name(v)
            )))
        }
    };
    let mut indices = Vec::new();
    for g in groups {
        let Some(fields) = g.as_object() else {
            return Err(wrong(format!(
                "expected field [null] value to be an array of objects, but found an array element of type [{}]",
                token_name(g)
            )));
        };
        for (k, v) in fields {
            match k.as_str() {
                "names" | "privileges" => {}
                "allow_restricted_indices" if v.is_boolean() => {}
                "allow_restricted_indices" => {
                    return Err(wrong(format!(
                        "expected field [{k}] value to be a boolean, but found [{}] instead",
                        token_name(v)
                    )))
                }
                // (a role that shows some documents or fields only must not be taken as one that shows them all)
                "query" | "field_security" if v.is_null() => {}
                "query" | "field_security" => return Err(EsError::unsupported(format!("[{k}] of a role"))),
                _ => return Err(wrong(format!("unexpected field [{k}]"))),
            }
        }
        let names = match g.get("names") {
            None => return Err(wrong("missing required [names] field".into())),
            Some(J::String(s)) => json!([s]),
            Some(J::Array(a)) if a.is_empty() => return Err(wrong("[names] cannot be an empty array".into())),
            Some(J::Array(a)) if a.iter().all(J::is_string) => J::Array(a.clone()),
            Some(v) => {
                return Err(wrong(format!(
                    "expected field [names] value to be a string or an array of strings, but found [{}] instead",
                    token_name(v)
                )))
            }
        };
        if g.get("privileges").is_none() {
            return Err(wrong("missing required [privileges] field".into()));
        }
        let privileges = string_list(name, "privileges", g.get("privileges"))?;
        if privileges.as_array().is_none_or(Vec::is_empty) {
            return Err(EsError::illegal(
                "indices privileges must define at least one privilege",
            ));
        }
        if let Some(n) = strings(&names).find(|n| n.starts_with('/')) {
            return Err(EsError::unsupported(format!(
                "the regular expression [{n}] as an index name of a role"
            )));
        }
        check_names(index_kind(), "index", &privileges, bad);
        indices.push(json!({
            "names": names, "privileges": privileges,
            "allow_restricted_indices": g.get("allow_restricted_indices") == Some(&J::Bool(true)),
        }));
    }
    let metadata = match o.get("metadata") {
        None => json!({}),
        // (`_reserved` marks the superuser)
        Some(m @ J::Object(o)) => {
            if o.keys().any(|k| k.starts_with('_')) {
                bad.push("role descriptor metadata keys may not start with [_]".into());
            }
            m.clone()
        }
        Some(v) => {
            return Err(unreadable(format!(
                "expected field [metadata] to be of type object, but found [{}] instead",
                token_name(v)
            )))
        }
    };
    let mut out = json!({
        "cluster": cluster, "indices": indices,
        "applications": crate::appprivs::of_role(o.get("applications"), bad)?,
        "run_as": string_list(name, "run_as", o.get("run_as"))?,
        "metadata": metadata,
        "transient_metadata": {"enabled": true},
    });
    match o.get("description") {
        None => {}
        Some(J::String(d)) if d.chars().count() > 1000 => {
            bad.push("Role description must be less than or equal to 1000 characters.".into());
        }
        Some(d @ J::String(_)) => out["description"] = d.clone(),
        Some(v) => {
            return Err(unreadable(format!(
                "failed to parse role [{name}]. expected field [description] to be a string, but found [{}] instead",
                token_name(v)
            )))
        }
    }
    Ok(out)
}

fn superuser() -> J {
    json!({
        "cluster": ["all"],
        "indices": [{"names": ["*"], "privileges": ["all"], "allow_restricted_indices": false}],
        "applications": [{"application": "*", "privileges": ["*"], "resources": ["*"]}],
        "run_as": ["*"], "metadata": {"_reserved": true}, "transient_metadata": {"enabled": true},
    })
}

/// The roles that are always there.
fn built_in(name: &str) -> Option<J> {
    match name {
        SUPERUSER => Some(superuser()),
        KIBANA_ADMIN => Some(json!({
            "cluster": [], "indices": [],
            "applications": [{"application": "kibana-.kibana", "privileges": ["all"], "resources": ["*"]}],
            "run_as": [], "metadata": {"_reserved": true}, "transient_metadata": {"enabled": true},
            "description": "Grants access to all features in Kibana.",
        })),
        _ => None,
    }
}

/// What a role gives here: the role everywhere and those on indices.
fn granted(role: &J) -> (Role, Vec<IndexRole>) {
    let (everywhere, mut on) = granted_with_writes(role);
    on.retain(|i| i.role != Role::None);
    (everywhere, on)
}

/// As [`granted`]; a group that lets write and not read is there with [`Role::None`].
fn granted_with_writes(role: &J) -> (Role, Vec<IndexRole>) {
    let monitor = cluster_kind().bits(&role["cluster"]) & cluster_kind().bit("monitor") != 0;
    let k = index_kind();
    let on = role["indices"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|g| {
            let bits = k.bits(&g["privileges"]);
            let has = |n: &str| bits & k.bit(n) != 0;
            let r = if has("all") {
                Role::Admin
            } else if !has("read") {
                if !(has("write") || (has("index") && has("delete"))) {
                    return None;
                }
                Role::None
            } else if has("write") || (has("index") && has("delete")) {
                Role::Write
            } else {
                Role::Read
            };
            Some(IndexRole {
                role: r,
                patterns: strings(&g["names"]).map(String::from).collect(),
                restricted: g["allow_restricted_indices"] == true,
            })
        })
        .collect();
    // (everything on everything, as the role `superuser`)
    let cluster_all = cluster_kind().bits(&role["cluster"]) & cluster_kind().bit("all") != 0;
    let on: Vec<IndexRole> = on;
    if cluster_all
        && on
            .iter()
            .any(|i| i.role == Role::Admin && i.patterns.iter().any(|n| n == "*"))
    {
        return (Role::Admin, on);
    }
    (if monitor { Role::Monitor } else { Role::None }, on)
}

/// What a user or a key with these roles may do here.
pub(crate) fn rights_of<'a>(name: &str, roles: impl IntoIterator<Item = &'a J>) -> Credential {
    together(name, roles.into_iter().map(granted_with_writes))
}

fn together(name: &str, roles: impl IntoIterator<Item = (Role, Vec<IndexRole>)>) -> Credential {
    let mut cred = Credential::new(name, "", Role::None);
    let mut writes = Vec::new();
    for (everywhere, on) in roles {
        cred.role = cred.role.max(everywhere);
        let (some, all): (Vec<_>, Vec<_>) = on.into_iter().partition(|i| i.role == Role::None);
        writes.extend(some);
        cred.indices.extend(all);
    }
    // (one group lets read, another write: the names that both have are written)
    let mut both = Vec::new();
    for w in &writes {
        for r in cred.indices.iter().filter(|r| r.role == Role::Read) {
            let names = |of: &[String], by: &[String]| -> Vec<String> {
                of.iter()
                    .filter(|n| by.iter().any(|b| b == *n || covers(b, n)))
                    .cloned()
                    .collect()
            };
            let mut patterns = names(&w.patterns, &r.patterns);
            patterns.extend(names(&r.patterns, &w.patterns));
            patterns.sort();
            patterns.dedup();
            if !patterns.is_empty() {
                let restricted = w.restricted && r.restricted;
                both.push(IndexRole {
                    role: Role::Write,
                    patterns,
                    restricted,
                });
            }
        }
    }
    cred.indices.extend(both);
    cred
}

/// Whether the cluster privileges of one of the roles give an action.
pub(crate) fn cluster_gives(roles: &[J], action: &str) -> bool {
    cluster_kind().gives(roles.iter().flat_map(|r| strings(&r["cluster"])), action)
}

/// Whether one of the roles has this cluster privilege, by itself or in another.
pub(crate) fn has_cluster(roles: &[J], privilege: &str) -> bool {
    let k = cluster_kind();
    roles.iter().any(|r| k.bits(&r["cluster"]) & k.bit(privilege) != 0)
}

// ---- signing in

impl auth::Accounts for Server {
    fn user(&self, name: &[u8], secret: &[u8]) -> Option<Arc<Caller>> {
        sign_in(self, name, secret)
    }

    fn key(&self, id: &str, secret: &[u8]) -> Result<Arc<Caller>, String> {
        crate::apikeys::sign_in(self, id, secret)
    }

    fn service(&self, account: &str, token: &str, secret: &[u8]) -> Option<Arc<Caller>> {
        crate::service::sign_in(self, account, token, secret)
    }
}

fn digest(parts: &[&[u8]]) -> [u8; 32] {
    let mut h = Sha256::new();
    for p in parts {
        h.update((p.len() as u64).to_le_bytes());
        h.update(p);
    }
    h.finalize().into()
}

/// Bytes nobody can guess: the keys of the standard hasher come from the system.
pub(crate) fn random() -> String {
    let a = RandomState::new().hash_one(1);
    let b = RandomState::new().hash_one(2);
    let id = crate::util::uuid();
    crate::s3::hex(&digest(&[&a.to_le_bytes(), &b.to_le_bytes(), id.as_bytes()])[..16])
}

/// One of the derivations that run at once: half of the processors, so that wrong passwords do not take them all.
struct Turn;

static TURNS: (Mutex<usize>, rdb_common::sync::Condvar) = (Mutex::new(0), rdb_common::sync::Condvar::new());

impl Turn {
    fn take() -> Turn {
        let most = std::thread::available_parallelism().map_or(1, |n| n.get() / 2).max(1);
        let mut n = TURNS.0.lock().unwrap_or_else(|e| e.into_inner());
        while *n >= most {
            n = TURNS.1.wait(n).unwrap_or_else(|e| e.into_inner());
        }
        *n += 1;
        Turn
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        *TURNS.0.lock().unwrap_or_else(|e| e.into_inner()) -= 1;
        TURNS.1.notify_one();
    }
}

/// PBKDF2 with HMAC-SHA256, one block.
fn derive(password: &[u8], salt: &str) -> String {
    // (HMAC takes the digest of a key longer than its block, here once and not on each of the passes)
    match password.len() > 64 {
        true => derive_short(&Sha256::digest(password), salt),
        false => derive_short(password, salt),
    }
}

/// [`derive`] for a password over 64 bytes as 1.3.0 and 1.3.1 stored it.
fn derive_as_1_3(password: &[u8], salt: &str) -> Option<String> {
    (password.len() > 64).then(|| derive_short(&digest(&[password]), salt))
}

fn derive_short(password: &[u8], salt: &str) -> String {
    let _turn = Turn::take();
    let mut first = salt.as_bytes().to_vec();
    first.extend(1u32.to_be_bytes());
    let mut u = crate::s3::hmac(password, &first);
    let mut out = u;
    for _ in 1..ITERATIONS {
        u = crate::s3::hmac(password, &u);
        for (o, x) in out.iter_mut().zip(u) {
            *o ^= x;
        }
    }
    crate::s3::hex(&out)
}

/// Passwords that were right, so that each request does not derive the key again: the digest of the password with a
/// key of this process, by the stored record.
fn known() -> &'static (String, Mutex<HashMap<String, [u8; 32]>>) {
    static K: OnceLock<(String, Mutex<HashMap<String, [u8; 32]>>)> = OnceLock::new();
    K.get_or_init(|| (random(), Mutex::new(HashMap::new())))
}

/// Whether the password was right before, and what [`known`] keeps of it.
fn known_password(user: &J, secret: &[u8]) -> (bool, [u8; 32]) {
    let (salt, hash) = (user["salt"].as_str().unwrap_or(""), user["hash"].as_str().unwrap_or(""));
    let (key, known) = known();
    let mine = digest(&[key.as_bytes(), salt.as_bytes(), secret]);
    let known = known.lock().unwrap_or_else(|e| e.into_inner());
    (known.get(hash).is_some_and(|d| auth::ct_eq(d, &mine)), mine)
}

/// Whether [`sign_in`] has to derive a key to answer: every time but for a password that was right before.
pub fn takes_long(srv: &Server, name: &[u8], secret: &[u8]) -> bool {
    let (any, user) = srv.with_meta(USERS, |m| {
        let user = std::str::from_utf8(name).ok().and_then(|n| m?.get(n)).cloned();
        (m.is_some_and(|m| !m.is_empty()), user)
    });
    any && !user.is_some_and(|u| known_password(&u, secret).0)
}

fn right_password(user: &J, secret: &[u8]) -> bool {
    let (salt, hash) = (user["salt"].as_str().unwrap_or(""), user["hash"].as_str().unwrap_or(""));
    let (is_known, mine) = known_password(user, secret);
    if is_known {
        return true;
    }
    let is = |d: String| auth::ct_eq(d.as_bytes(), hash.as_bytes());
    if hash.is_empty() || !is(derive(secret, salt)) && !derive_as_1_3(secret, salt).is_some_and(is) {
        return false;
    }
    let mut known = known().1.lock().unwrap_or_else(|e| e.into_inner());
    if known.len() >= 10_000 {
        known.clear();
    }
    known.insert(hash.to_string(), mine);
    true
}

/// The user of the cluster with this name and password.
fn sign_in(srv: &Server, name: &[u8], secret: &[u8]) -> Option<Arc<Caller>> {
    let name = std::str::from_utf8(name).ok()?;
    let (any, user) = srv.with_meta(USERS, |m| {
        (m.is_some_and(|m| !m.is_empty()), m.and_then(|m| m.get(name)).cloned())
    });
    if !any {
        // (no user was ever made: there is no name to hide)
        return None;
    }
    let Some(user) = user else {
        // (as long as for a user that exists)
        std::hint::black_box((derive(secret, "none"), derive_as_1_3(secret, "none")));
        return None;
    };
    if !right_password(&user, secret) || user["enabled"] == J::Bool(false) {
        return None;
    }
    // what the credential was made of: the stamps of the roles
    let mut made_of = format!("{name}\0{}", user["stamp"]);
    srv.with_meta(ROLES, |m| {
        for r in roles_of(&user) {
            let stamp = m.and_then(|m| m.get(r)).map_or(&J::Null, |r| &r["stamp"]);
            made_of.push_str(&format!("\0{r}\0{stamp}"));
        }
    });
    // (a new one is made only after the user or a role of the user changed)
    static MADE: OnceLock<Mutex<HashMap<String, (String, Arc<Caller>)>>> = OnceLock::new();
    let made = MADE.get_or_init(Default::default);
    let known = |made: &HashMap<String, (String, Arc<Caller>)>| {
        made.get(name).filter(|(of, _)| *of == made_of).map(|(_, c)| c.clone())
    };
    if let Some(c) = known(&made.lock().unwrap_or_else(|e| e.into_inner())) {
        return Some(c);
    }
    // (made outside of the lock, of the roles where they are)
    let roles = srv.with_meta(ROLES, |m| {
        let of = |r: &str| match r == SUPERUSER {
            true => Some((Role::Admin, Vec::new())),
            // (stored before the name was reserved: nobody loses the rights it gave)
            false => m.and_then(|m| m.get(r)).map(|r| granted_with_writes(&r["role"])),
        };
        roles_of(&user).into_iter().filter_map(of).collect::<Vec<_>>()
    });
    static OLD: std::sync::Once = std::sync::Once::new();
    if strings(&user["roles"]).any(|r| r == KIBANA_ADMIN) && srv.meta_doc(ROLES, KIBANA_ADMIN).is_some() {
        OLD.call_once(|| {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "the role [kibana_admin] is reserved now. The role stored under that name before gives its rights as well: make one with another name of it, then delete it")
        });
    }
    let (there, gone): (Vec<&str>, Vec<&str>) = srv.with_meta(ROLES, |m| {
        let known = |r: &&str| built_in(r).is_some() || m.is_some_and(|m| m.contains_key(*r));
        roles_of(&user).into_iter().partition(known)
    });
    let mut shown = format!("[{}]", there.join(","));
    if !gone.is_empty() {
        shown.push_str(&format!(" (assigned roles [{}] were not found)", gone.join(",")));
    }
    let cred = Arc::new(Caller::user(together(name, roles)).with_roles(shown));
    let mut made = made.lock().unwrap_or_else(|e| e.into_inner());
    // (another request of the user was faster)
    if let Some(c) = known(&made) {
        return Some(c);
    }
    if made.len() >= 10_000 {
        made.clear();
    }
    made.insert(name.to_string(), (made_of, cred.clone()));
    Some(cred)
}

/// The names of the roles of a user, each once however often the user has it.
fn roles_of(user: &J) -> crate::btree::BTreeSet<&str> {
    strings(&user["roles"]).collect()
}

/// The roles of a user that exist, with their names (a user may name others: they give nothing).
fn descriptors(srv: &Server, user: &J) -> Vec<(String, J)> {
    srv.with_meta(ROLES, |m| {
        roles_of(user)
            .into_iter()
            .flat_map(|r| {
                let reserved = built_in(r);
                let stored = m.and_then(|m| m.get(r)).filter(|_| r != SUPERUSER);
                let stored = stored.map(|r| {
                    let mut role = r["role"].clone();
                    // (stored before such a name was refused)
                    if let Some(m) = role["metadata"].as_object_mut() {
                        m.remove("_reserved");
                    }
                    role
                });
                reserved.into_iter().chain(stored).map(|role| (r.to_string(), role))
            })
            .collect()
    })
}

/// The roles of the caller as Elasticsearch would describe them. A caller with an API key may have two lists: it may do
/// what both of them give.
pub(crate) fn sides_of_caller(srv: &Server) -> Vec<Vec<J>> {
    let Some(c) = crate::scope::current() else {
        return vec![vec![superuser()]];
    };
    match &c.key {
        Some(k) => crate::apikeys::roles(srv, &k.id),
        None if c.service.is_some() => vec![crate::service::role(&c.name).cloned().into_iter().collect()],
        None => vec![roles_of_name(srv, &c.name)],
    }
}

/// The roles of a user by their names, written out.
pub(crate) fn named_roles(srv: &Server, name: &str) -> Map<String, J> {
    if let Some(c) = auth::of_file(name) {
        let known = if c.role == Role::Admin {
            SUPERUSER.to_string()
        } else {
            c.roles_text()
        };
        let whole = |r: J| role_of(&known, &r).unwrap_or(r);
        return roles_of_name(srv, name)
            .into_iter()
            .map(|r| (known.clone(), if c.role == Role::Admin { r } else { whole(r) }))
            .collect();
    }
    let mut out = Map::new();
    for (n, role) in srv
        .meta_doc(USERS, name)
        .map(|u| descriptors(srv, &u))
        .unwrap_or_default()
    {
        // (the reserved role comes before one that an older version stored under its name)
        let n = if out.contains_key(&n) {
            format!("{n} (stored)")
        } else {
            n
        };
        out.insert(n, role);
    }
    out
}

/// The roles of a user by name.
pub(crate) fn roles_of_name(srv: &Server, name: &str) -> Vec<J> {
    let Some(c) = auth::of_file(name) else {
        return srv
            .meta_doc(USERS, name)
            .map(|u| descriptors(srv, &u).into_iter().map(|(_, r)| r).collect())
            .unwrap_or_default();
    };
    if c.role == Role::Admin {
        return vec![superuser()];
    }
    let privileges = |r: Role| match r {
        Role::Admin => json!(["all"]),
        Role::Write => json!(["read", "view_index_metadata", "monitor", "write", "maintenance"]),
        Role::Read => json!(["read", "view_index_metadata", "monitor"]),
        _ => json!([]),
    };
    let mut indices = Vec::new();
    // (who has nothing on all indices has no group of them)
    if c.role >= Role::Read {
        indices.push(json!({"names": ["*"], "privileges": privileges(c.role), "allow_restricted_indices": false}));
    }
    for i in &c.indices {
        indices.push(json!({"names": i.patterns, "privileges": privileges(i.role), "allow_restricted_indices": false}));
    }
    let cluster = if c.role >= Role::Monitor {
        json!(["monitor"])
    } else {
        json!([])
    };
    vec![json!({"cluster": cluster, "indices": indices})]
}

/// Which of many things each pattern stands for: a name is compared with every pattern once, however many have it.
#[derive(Default)]
pub(crate) struct Matcher<'a> {
    by: HashMap<Cow<'a, str>, Vec<usize>>,
    /// those with `*` or `?`
    wild: Vec<Cow<'a, str>>,
}

impl<'a> Matcher<'a> {
    pub(crate) fn add(&mut self, pattern: impl Into<Cow<'a, str>>, i: usize) {
        let pattern = pattern.into();
        if pattern.contains(['*', '?']) && !self.by.contains_key(&pattern) {
            self.wild.push(pattern.clone());
        }
        let of = self.by.entry(pattern).or_default();
        if of.last() != Some(&i) {
            of.push(i);
        }
    }

    /// The things of all patterns that cover `name`, in order.
    pub(crate) fn of(&self, name: &str) -> Vec<usize> {
        let mut out = self.by.get(name).cloned().unwrap_or_default();
        for p in self.wild.iter().filter(|p| **p != name && covers(p, name)) {
            out.extend(&self.by[p]);
        }
        out.sort_unstable();
        out.dedup();
        out
    }
}

/// The groups of rights on indices of some roles.
struct Groups<'a> {
    names: Matcher<'a>,
    actions: Matcher<'a>,
    bits: Vec<u128>,
    /// those that hold on the names of [`is_restricted`] too
    restricted: Vec<bool>,
}

impl<'a> Groups<'a> {
    fn of(roles: &'a [J]) -> Groups<'a> {
        let k = index_kind();
        let (mut names, mut actions, mut bits) = (Matcher::default(), Matcher::default(), Vec::new());
        let mut restricted = Vec::new();
        for (i, g) in roles
            .iter()
            .filter_map(|r| r["indices"].as_array())
            .flatten()
            .enumerate()
        {
            crate::util::paced(1);
            strings(&g["names"]).for_each(|n| names.add(n, i));
            for p in strings(&g["privileges"]) {
                match is_action(p) {
                    true => actions.add(begun(p), i),
                    false => {
                        let of = k.actions.get(p.to_ascii_lowercase().as_str());
                        of.into_iter().flatten().for_each(|a| actions.add(a.to_string(), i));
                    }
                }
            }
            bits.push(k.bits(&g["privileges"]));
            restricted.push(g["allow_restricted_indices"] == true);
        }
        Groups {
            names,
            actions,
            bits,
            restricted,
        }
    }
}

/// The most pairs of a name and a privilege one `_has_privileges` answers.
const MAX_ASKED: usize = 100_000;

/// What of `body` a user with these roles has.
pub(crate) fn answer_privileges(srv: &Server, name: &str, roles: &[J], body: &J) -> EsResult<J> {
    let (ck, ik) = (cluster_kind(), index_kind());
    let cluster = roles.iter().fold(0, |acc, r| acc | ck.bits(&r["cluster"]));
    let groups = Groups::of(roles);
    let everything = roles.iter().any(|r| granted(r).0 == Role::Admin);
    let none = J::Null;
    let asked = |k: &str| body.get(k).unwrap_or(&none);
    let count = |k: &str| asked(k).as_array().map_or(0, |a| a.len());
    if count("cluster") + count("index") + count("application") == 0 {
        return Err(validation("must specify at least one privilege"));
    }
    // (names times privileges: a small body can ask for an answer of any size, and everybody may ask)
    let len = |v: &J| v.as_array().map_or(1, Vec::len);
    let pairs = |k: &str, of: &str| -> usize {
        let groups = asked(k).as_array().into_iter().flatten();
        groups
            .map(|g| len(&g[of]).saturating_mul(len(&g["privileges"])))
            .fold(0, usize::saturating_add)
    };
    let n = pairs("index", "names").saturating_add(pairs("application", "resources"));
    let n = n.saturating_add(count("cluster"));
    if n > MAX_ASKED {
        return Err(EsError::illegal(format!(
            "too many privileges to check: [{n}], the limit is [{MAX_ASKED}]"
        )));
    }
    let mut every = true;
    let mut out_cluster = Map::new();
    known_names(ck, "cluster", asked("cluster"))?;
    for p in strings(asked("cluster")) {
        let yes = match is_action(p) {
            true => ck.gives(roles.iter().flat_map(|r| strings(&r["cluster"])), p),
            false => cluster & ck.bit(p) != 0,
        };
        every &= yes;
        out_cluster.insert(p.into(), yes.into());
    }
    let mut out_index: BTreeMap<&str, Map<String, J>> = BTreeMap::new();
    // which groups give each action asked for (they and the names are looked up once: the pairs are only put together)
    let mut gives: HashMap<&str, Vec<usize>> = HashMap::new();
    for g in asked("index").as_array().into_iter().flatten() {
        let (names, privileges) = (&g["names"], &g["privileges"]);
        if strings(names).next().is_none() || strings(privileges).next().is_none() {
            return Err(EsError::parsing(
                "failed to parse indices privileges. missing required [names] or [privileges] field",
            ));
        }
        known_names(ik, "index", privileges)?;
        for p in strings(privileges).filter(|p| is_action(p)) {
            gives.entry(p).or_insert_with(|| groups.actions.of(&begun(p)));
        }
        for n in strings(names) {
            crate::memgov::check_search("<has_privileges>")?;
            let mut here = groups.names.of(n);
            if is_restricted(n) && !everything {
                here.retain(|&i| groups.restricted[i]);
            }
            let bits = joined(here.iter().fold(0, |acc, &i| acc | groups.bits[i]));
            let to = out_index.entry(n).or_default();
            for p in strings(privileges) {
                crate::util::paced(1 + here.len() / 8);
                let yes = match gives.get(p) {
                    Some(of) => here.iter().any(|i| of.binary_search(i).is_ok()),
                    None => bits & ik.bit(p) != 0,
                };
                every &= yes;
                to.insert(p.into(), yes.into());
            }
        }
    }
    let mut knowns: BTreeMap<&str, Option<Arc<J>>> = BTreeMap::new();
    let applications = asked("application").as_array().into_iter().flatten();
    let applications = applications.map(appprivs::group).collect::<EsResult<Vec<_>>>()?;
    for (app, ..) in &applications {
        appprivs::check_application(app, false)?;
        if !knowns.contains_key(app) {
            knowns.insert(app, appprivs::stored(srv, app)?);
        }
    }
    let mut judges = BTreeMap::new();
    let mut out_app = Map::new();
    for (app, privileges, resources) in applications {
        let known = knowns.get(app).and_then(|k| k.as_deref());
        let (judge, gives) = judges
            .entry(app)
            .or_insert_with(|| (appprivs::Judge::new(app, known, roles), HashMap::new()));
        for p in &privileges {
            gives.entry(*p).or_insert_with(|| judge.gives(p));
        }
        let to = out_app.entry(app).or_insert_with(|| json!({}));
        for r in resources {
            crate::memgov::check_search("<has_privileges>")?;
            let here = judge.on(r);
            for p in &privileges {
                crate::util::paced(1 + here.len() / 8);
                let of = &gives[p];
                let yes = here.iter().any(|&i| of[i]);
                every &= yes;
                to[r][*p] = yes.into();
            }
        }
    }
    Ok(json!({
        "username": name, "has_all_requested": every, "cluster": out_cluster, "index": out_index,
        "application": out_app,
    }))
}

// ---- the endpoints

/// The realm a user is of.
pub(crate) fn realm(name: &str) -> &'static str {
    match auth::in_file(name) {
        true => "default_file",
        false => "default_native",
    }
}

pub(crate) fn realm_type(name: &str) -> &'static str {
    match auth::in_file(name) {
        true => "file",
        false => "native",
    }
}

/// `_security/_authenticate`.
fn who(srv: &Server) -> EsResult<J> {
    let c = crate::scope::current().ok_or_else(|| EsError::illegal("no user"))?;
    if let Some(t) = &c.service {
        let mut out = crate::service::user(&c.name);
        let realm = json!({"name": crate::service::REALM, "type": crate::service::REALM});
        out["token"] = json!({"name": t.token, "managed_by": "elasticsearch", "type": "_service_account_index"});
        out["authentication_realm"] = realm.clone();
        out["lookup_realm"] = realm;
        out["authentication_type"] = "token".into();
        return Ok(out);
    }
    let mut out = user_of(srv, &c.name);
    let mut realm = json!({"name": realm(&c.name), "type": realm_type(&c.name)});
    out["authentication_type"] = "realm".into();
    if let Some(k) = &c.key {
        // (the user as it was: it may be gone)
        for (f, v) in crate::apikeys::creator(srv, &k.id).as_object().into_iter().flatten() {
            out[f] = v.clone();
        }
        out["roles"] = json!([]);
        out["enabled"] = true.into();
        out["api_key"] = json!({"id": k.id, "name": k.name, "managed_by": "elasticsearch"});
        out["authentication_type"] = "api_key".into();
        realm = json!({"name": "_es_api_key", "type": "_es_api_key"});
    }
    out["authentication_realm"] = realm.clone();
    out["lookup_realm"] = realm;
    Ok(out)
}

/// What of `body` the caller has: with an API key, what the key and its owner both have.
fn caller_has(srv: &Server, body: &J) -> EsResult<J> {
    fn both(a: &mut J, b: &J) {
        match (a, b) {
            (J::Bool(a), J::Bool(b)) => *a &= b,
            (J::Object(a), J::Object(b)) => a.iter_mut().for_each(|(k, a)| both(a, &b[k])),
            _ => {}
        }
    }
    let name = crate::scope::current().map_or_else(|| "_anonymous".to_string(), |c| c.name.clone());
    let mut out: Option<J> = None;
    for roles in sides_of_caller(srv) {
        let has = answer_privileges(srv, &name, &roles, body)?;
        match &mut out {
            None => out = Some(has),
            Some(out) => both(out, &has),
        }
    }
    let mut out = out.unwrap_or_default();
    // (each side may have all that is asked, or neither: what both have decides)
    fn every(v: &J) -> bool {
        match v {
            J::Bool(b) => *b,
            J::Object(o) => o.values().all(every),
            _ => true,
        }
    }
    let all = ["cluster", "index", "application"].iter().all(|k| every(&out[*k]));
    out["has_all_requested"] = all.into();
    Ok(out)
}

/// A user as `_authenticate` shows it.
pub(crate) fn user_of(srv: &Server, name: &str) -> J {
    match auth::of_file(name) {
        Some(c) => shown_user(
            name,
            &json!({"roles": [c.roles_text()], "metadata": {}, "enabled": true}),
        ),
        None => shown_user(name, srv.meta_doc(USERS, name).as_deref().unwrap_or(&J::Null)),
    }
}

/// `_security/user/_privileges`: what the roles of the caller say, together.
fn own_privileges(srv: &Server) -> EsResult<J> {
    let mut sides = sides_of_caller(srv);
    if sides.len() > 1 {
        let why = "cannot retrieve cluster permission on limited role";
        let mut e = EsError::because(
            400,
            "illegal_argument_exception",
            "Cannot retrieve privileges for API keys with assigned role descriptors. Please use the Get API key information API https://ela.st/es-api-get-api-key".into(),
            EsError::new(400, "unsupported_operation_exception", why),
        );
        // (it is not told as the root)
        e.inner = None;
        return Err(e);
    }
    let roles = sides.pop().unwrap_or_default();
    let all = |k: &str| -> Vec<J> {
        let mut out: Vec<J> = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for v in roles.iter().filter_map(|r| r[k].as_array()).flatten() {
            crate::util::paced(1);
            if seen.insert(v) {
                out.push(v.clone());
            }
        }
        out
    };
    let mut global = Vec::new();
    for o in roles.iter().filter_map(|r| r["global"].as_object()) {
        // (some have parts with nothing in them)
        let some = o.iter().filter(|(_, v)| v.as_object().is_some_and(|v| !v.is_empty()));
        global.extend(some.map(|(k, v)| json!({k: v})));
    }
    let mut out = json!({
        "cluster": all("cluster"), "global": global, "indices": all("indices"), "applications": all("applications"),
        "run_as": all("run_as"),
    });
    // (a service account has them: they are told, and there is nothing here that they are for)
    for k in ["remote_indices", "remote_cluster"] {
        let of = all(k);
        if !of.is_empty() {
            out[k] = of.into();
        }
    }
    Ok(out)
}

fn all_roles(srv: &Server) -> Vec<(String, J)> {
    roles_named(srv, None)
}

/// The documents of a section that are in a list of names, or all of them.
fn docs_named(srv: &Server, section: &str, names: Option<&&str>) -> Vec<(String, Arc<J>)> {
    match names {
        None => srv.meta(section).into_iter().collect(),
        Some(l) => {
            let asked: crate::btree::BTreeSet<&str> = l.split(',').collect();
            let doc = |n: &str| Some((n.to_string(), srv.meta_doc(section, n)?));
            asked.into_iter().filter_map(doc).collect()
        }
    }
}

fn roles_named(srv: &Server, names: Option<&&str>) -> Vec<(String, J)> {
    let stored = docs_named(srv, ROLES, names);
    let mut out: Vec<(String, J)> = stored.into_iter().map(|(n, r)| (n, r["role"].clone())).collect();
    for n in [SUPERUSER, KIBANA_ADMIN] {
        out.retain(|(o, _)| o != n);
        if names.is_none_or(|l| l.split(',').any(|x| x == n)) {
            out.extend(built_in(n).map(|r| (n.to_string(), r)));
        }
    }
    out
}

fn shown_user(name: &str, u: &J) -> J {
    json!({
        "username": name, "roles": u["roles"], "full_name": u["full_name"], "email": u["email"],
        "metadata": u["metadata"], "enabled": u["enabled"],
    })
}

fn valid_name(name: &str, what: &str) -> EsResult<()> {
    let ok = !name.is_empty()
        && name.len() <= 507
        && name.chars().all(|c| (' '..='~').contains(&c))
        && name.trim() == name
        && !(what == "User" && name.contains(':'));
    if !ok {
        return Err(validation(&format!(
            "{what} names must be at least 1 and no more than 507 characters. They can contain alphanumeric characters (a-z, A-Z, 0-9), spaces, punctuation, and printable symbols in the Basic Latin (ASCII) block. Leading or trailing whitespace is not allowed."
        )));
    }
    Ok(())
}

/// What is kept of a password.
struct Key {
    salt: String,
    hash: String,
}

fn new_key(password: &str) -> EsResult<Key> {
    if password.chars().count() < 6 {
        return Err(validation("passwords must be at least [6] characters long"));
    }
    let salt = random();
    let hash = derive(password.as_bytes(), &salt);
    Ok(Key { salt, hash })
}

impl Key {
    fn put(&self, user: &mut J) {
        user["hash"] = self.hash.as_str().into();
        user["salt"] = self.salt.as_str().into();
    }
}

fn set_password(srv: &Server, name: &str, body: &J) -> EsResult<J> {
    let p = body.get("password").and_then(|p| p.as_str());
    let key = new_key(p.ok_or_else(|| validation("password cannot be null"))?)?;
    change(srv, name, |u| key.put(u))
}

pub(crate) fn put_user(srv: &Server, name: &str, body: &J) -> EsResult<J> {
    valid_name(name, "User")?;
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing("a request body is required"))?;
    if auth::in_file(name) {
        return Err(EsError::illegal(format!(
            "[{name}] is a user of the auth file: it is changed there"
        )));
    }
    if !o.contains_key("roles") {
        return Err(validation("roles are missing"));
    }
    if let Some(k) = o.keys().find(|k| {
        !matches!(
            k.as_str(),
            "password" | "roles" | "full_name" | "email" | "metadata" | "enabled" | "username"
        )
    }) {
        return Err(EsError::unsupported(format!("[{k}] of a user")));
    }
    let wrong = |k: &str, want: &str| EsError::parsing(format!("failed to parse user: field [{k}] must be {want}"));
    for (k, v) in o {
        match (k.as_str(), v) {
            ("password" | "full_name" | "email" | "username", J::String(_))
            | ("full_name" | "email", J::Null)
            | ("roles", J::String(_))
            | ("metadata", J::Object(_) | J::Null)
            | ("enabled", J::Bool(_)) => {}
            ("roles", J::Array(a)) if a.iter().all(J::is_string) => {}
            ("enabled", _) => return Err(wrong(k, "a boolean")),
            ("roles", _) => return Err(wrong(k, "an array of strings")),
            ("metadata", _) => return Err(wrong(k, "an object")),
            _ => return Err(wrong(k, "a string")),
        }
    }
    // (the key is made once and before the record is read: it takes long)
    let key = match o.get("password").and_then(|p| p.as_str()) {
        Some(p) => Some(new_key(p)?),
        None => None,
    };
    let user = json!({
        "roles": o.get("roles").map(|r| strings(r).collect::<Vec<_>>()).unwrap_or_default(),
        "full_name": o.get("full_name").cloned(), "email": o.get("email").cloned(),
        "metadata": o.get("metadata").cloned().unwrap_or_else(|| json!({})),
        "enabled": o.get("enabled") != Some(&J::Bool(false)), "stamp": crate::util::uuid(),
    });
    let created = std::cell::Cell::new(false);
    replaced(srv, name, |old| {
        created.set(old.is_none());
        let mut user = user.clone();
        match (&key, old) {
            (Some(k), _) => k.put(&mut user),
            (None, Some(old)) => {
                user["salt"] = old["salt"].clone();
                user["hash"] = old["hash"].clone();
            }
            (None, None) => {
                return Err(validation(
                    "password must be specified unless you are updating an existing user",
                ))
            }
        }
        Ok(user)
    })?;
    Ok(json!({ "created": created.get() }))
}

/// Puts what `f` makes of the record `name` of a section, or removes it. Another request that changes it meanwhile is
/// not undone: the record is made again, of what that one left.
pub(crate) fn changed(
    srv: &Server,
    section: &str,
    name: &str,
    mut f: impl FnMut(Option<&J>) -> EsResult<Option<J>>,
) -> EsResult<()> {
    for _ in 0..50 {
        let old = srv.meta_doc(section, name);
        // (a request that changes many records may have changed one already: each of them is made while it can still end)
        let new = crate::api::guarded_reading(|| f(old.as_deref()))?;
        if new.as_ref() == old.as_deref() || srv.meta_replace(section, name, old.as_deref(), new)? {
            return Ok(());
        }
    }
    Err(EsError::new(
        503,
        "process_cluster_event_timeout_exception",
        format!("the record [{name}] is changed all the time"),
    ))
}

/// [`changed`] for a user.
fn replaced(srv: &Server, name: &str, f: impl Fn(Option<&J>) -> EsResult<J>) -> EsResult<()> {
    changed(srv, USERS, name, |old| {
        let mut user = f(old)?;
        user["stamp"] = crate::util::uuid().into();
        Ok(Some(user))
    })
}

/// The user record `name`, changed by `f`.
fn change(srv: &Server, name: &str, f: impl Fn(&mut J)) -> EsResult<J> {
    replaced(srv, name, |old| {
        let mut user = old
            .cloned()
            .ok_or_else(|| validation("user must exist in order to change password"))?;
        f(&mut user);
        Ok(user)
    })?;
    Ok(json!({}))
}

fn answer(status: u16, v: &J) -> EsResult<Response> {
    Ok(Response::json(status, crate::util_fmt::to_vec(v)))
}

/// The answer with those that were asked for by name (a list), or with all of them.
fn picked(all: impl IntoIterator<Item = (String, J)>, names: Option<&&str>) -> EsResult<Response> {
    let found: Map<String, J> = all.into_iter().collect();
    answer(
        if found.is_empty() && names.is_some() { 404 } else { 200 },
        &J::Object(found),
    )
}

fn reserved(role: &str) -> String {
    format!("Role [{role}] is reserved and may not be used.")
}

/// Whether there was a role `name`. One that is always there cannot be deleted; what an older version stored under its
/// name can.
fn delete_role(srv: &Server, name: &str) -> EsResult<bool> {
    match srv.meta_delete(ROLES, name)? {
        false if built_in(name).is_some() => Err(EsError::illegal(format!(
            "role [{name}] is reserved and cannot be deleted"
        ))),
        found => Ok(found),
    }
}

/// How many roles are put by one change of the cluster.
const AT_ONCE: usize = 500;

/// The one field of the body of a request for many roles.
fn field_of<'a>(body: &'a J, what: &str, name: &str) -> EsResult<&'a J> {
    let o = match body {
        J::Object(o) => o,
        J::Null => return Err(unreadable("request body is required".into())),
        v => {
            return Err(EsError::x_content(format!(
                "[{what}] Expected START_OBJECT but was: {}",
                token_name(v)
            )))
        }
    };
    if let Some(k) = o.keys().find(|k| *k != name) {
        let near = crate::query::did_you_mean(k, &[name]);
        return Err(EsError::x_content(format!("[{what}] unknown field [{k}]{near}")));
    }
    o.get(name)
        .ok_or_else(|| EsError::illegal(format!("Required [{name}]")))
}

fn put_errors(out: &mut J, errors: Map<String, J>) {
    if !errors.is_empty() {
        out["errors"] = json!({"count": errors.len(), "details": errors});
    }
}

/// `POST _security/role`: each role is taken or refused for itself, if all of them can be read.
fn put_roles(srv: &Server, body: &J) -> EsResult<J> {
    use crate::apikeys::{because, together};
    const WHAT: &str = "bulk_update_roles_request_payload";
    const TYPE: &str = "x_content_parse_exception";
    let roles = match field_of(body, WHAT, "roles")? {
        J::Object(o) => o,
        J::Array(_) => {
            let e = EsError::illegal("[roles] doesn't support arrays. Use a single object with multiple fields.");
            let why = format!("[{WHAT}] failed to parse field [roles]");
            return Err(because(400, TYPE, why, e, false));
        }
        v => {
            return Err(EsError::x_content(format!(
                "[{WHAT}] roles doesn't support values of type: {}",
                token_name(v)
            )))
        }
    };
    if roles.is_empty() {
        return Err(validation("roles cannot be empty"));
    }
    let (mut good, mut errors): (Vec<(&str, J)>, _) = (Vec::new(), Map::new());
    for (name, given) in roles {
        crate::search::check_time("roles are read")?;
        let mut bad = Vec::new();
        let read = match given.is_object() {
            true => role_read(name, given, &mut bad),
            false => Err(unreadable(format!(
                "failed to parse role [{name}]. expected an object but found [{}] instead",
                token_name(given)
            ))),
        };
        let why = match read {
            // (as Elasticsearch does with what its licence does not have)
            Err(e) if e.reason.starts_with("not supported") => Some(e),
            Err(e) => {
                let root = e.typ == "parse_exception";
                let e = because(400, TYPE, format!("[roles] failed to parse field [{name}]"), e, root);
                let why = format!("[{WHAT}] failed to parse field [roles]");
                return Err(because(400, TYPE, why, e, true));
            }
            Ok(role) => {
                if built_in(name).is_some() {
                    bad.push(reserved(name));
                }
                match valid_name(name, "Role") {
                    Err(e) => Some(e),
                    Ok(()) if !bad.is_empty() => Some(together(&bad)),
                    Ok(()) => {
                        good.push((name, role));
                        None
                    }
                }
            }
        };
        if let Some(e) = why {
            errors.insert(name.clone(), json!({"type": e.typ, "reason": e.reason}));
        }
    }
    let (mut created, mut updated, mut noop) = (Vec::new(), Vec::new(), Vec::new());
    let count = good.len();
    for (at, part) in good.chunks(AT_ONCE).enumerate() {
        crate::search::check_time(&format!("[{}] of [{count}] roles were put", at * AT_ONCE))?;
        let names: Vec<&str> = part.iter().map(|(n, _)| *n).collect();
        // (whether there was one, and whether it was the same)
        let was: Vec<_> = part.iter().map(|_| std::cell::Cell::new((false, false))).collect();
        srv.meta_change_all(ROLES, &names, |i, old| {
            let role = &part[i].1;
            let same = old.filter(|o| o["role"] == *role);
            was[i].set((old.is_some(), same.is_some()));
            let new = || json!({"role": role, "stamp": crate::util::uuid()});
            Ok(same.cloned().unwrap_or_else(new))
        })?;
        for (name, was) in names.into_iter().zip(was) {
            match was.get() {
                (false, _) => created.push(name),
                (true, false) => updated.push(name),
                (true, true) => noop.push(name),
            }
        }
    }
    let mut out = json!({});
    for (k, names) in [("created", created), ("updated", updated), ("noop", noop)] {
        if !names.is_empty() {
            out[k] = names.into();
        }
    }
    put_errors(&mut out, errors);
    Ok(out)
}

/// `DELETE _security/role`.
fn delete_roles(srv: &Server, body: &J) -> EsResult<J> {
    const WHAT: &str = "bulk_delete_roles_request";
    let names = field_of(body, WHAT, "names")?;
    let names = rolemap::texts(names)
        .ok_or_else(|| {
            EsError::x_content(format!(
                "[{WHAT}] names doesn't support values of type: {}",
                token_name(names)
            ))
        })?
        .map_err(|e| {
            let why = format!("[{WHAT}] failed to parse field [names]");
            crate::apikeys::because(400, "x_content_parse_exception", why, e, false)
        })?;
    let (mut deleted, mut missing, mut errors) = (Vec::new(), Vec::new(), Map::new());
    for name in &names {
        crate::search::check_time(&format!("[{}] roles were deleted", deleted.len()))?;
        match delete_role(srv, name) {
            Ok(true) => deleted.push(name),
            Ok(false) => missing.push(name),
            Err(e) if e.status == 400 => {
                errors.insert(name.clone(), json!({"type": e.typ, "reason": e.reason}));
            }
            Err(e) => return Err(e),
        }
    }
    let mut out = json!({});
    for (k, names) in [("deleted", deleted), ("not_found", missing)] {
        if !names.is_empty() {
            out[k] = json!(names);
        }
    }
    put_errors(&mut out, errors);
    Ok(out)
}

/// `None`: no such endpoint, or client authentication is off.
pub fn route(srv: &Server, req: &Request, rest: &[&str]) -> Option<EsResult<Response>> {
    auth::clients_enabled().then_some(())?;
    let parts: Vec<&str> = ["_security"].into_iter().chain(rest.iter().copied()).collect();
    routed(srv, req, rest).or_else(|| crate::methods::wrong(req, &parts).map(Ok))
}

/// [`route`] of a server with users.
pub(crate) fn routed(srv: &Server, req: &Request, rest: &[&str]) -> Option<EsResult<Response>> {
    let run = |f: &dyn Fn() -> EsResult<J>| f().and_then(|v| answer(200, &v));
    let mappings = |names: Option<&str>| {
        let (status, found) = rolemap::get(srv, names);
        answer(status, &found)
    };
    let found = |found: bool| answer(if found { 200 } else { 404 }, &json!({ "found": found }));
    Some(match (req.method.as_str(), rest) {
        ("GET", ["_authenticate"]) => run(&|| who(srv)),
        ("GET" | "POST", ["user", "_has_privileges"]) => run(&|| caller_has(srv, &body_json(req)?)),
        ("GET", ["user", "_privileges"]) => run(&|| own_privileges(srv)),
        // ---- privileges of applications
        ("GET", ["privilege", "_builtin"]) => run(&|| {
            // (those of projects are not told: they are of the serverless Elasticsearch)
            let sorted = |k: &Kind| {
                let names = k.names.iter().copied().filter(|n| !n.ends_with("_project_routing"));
                names.collect::<crate::btree::BTreeSet<_>>()
            };
            Ok(json!({
                "cluster": sorted(cluster_kind()), "index": sorted(index_kind()),
                "remote_cluster": ["monitor_enrich", "monitor_stats"],
            }))
        }),
        ("GET", ["privilege", of @ ..]) if of.len() < 3 && of.get(1) != Some(&"_clear_cache") => {
            appprivs::get(srv, of.first().copied(), of.get(1).copied())
                .and_then(|(status, found)| answer(status, &found))
        }
        ("PUT" | "POST", ["privilege"]) => run(&|| appprivs::put(srv, &body_json(req)?)),
        ("DELETE", ["privilege", app, names]) => {
            appprivs::delete(srv, app, names).and_then(|(status, found)| answer(status, &found))
        }
        // ---- profiles
        ("PUT" | "POST", ["profile", "_activate"]) => run(&|| profiles::activate(srv, req)),
        ("GET" | "POST", ["profile", "_suggest"]) => run(&|| profiles::suggest(srv, req)),
        ("GET" | "POST", ["profile", "_has_privileges"]) => run(&|| profiles::has_privileges(srv, req)),
        ("GET", ["profile", uids]) => run(&|| profiles::get(srv, uids, req.param("data"))),
        ("PUT" | "POST", ["profile", uid, "_data"]) => run(&|| profiles::update(srv, req, uid)),
        ("PUT" | "POST", ["profile", uid, what @ ("_enable" | "_disable")]) => {
            run(&|| profiles::enable(srv, uid, *what == "_enable"))
        }
        // ---- queries
        ("GET" | "POST", ["_query", "role"]) => run(&|| {
            let docs = all_roles(srv).into_iter().map(|(n, mut r)| {
                r["name"] = n.into();
                r
            });
            crate::secquery::run(srv, req, false, docs.collect())
        }),
        ("GET" | "POST", ["_query", "user"]) => run(&|| {
            let users = srv.meta(USERS);
            crate::secquery::run(srv, req, true, users.iter().map(|(n, u)| shown_user(n, u)).collect())
        }),
        // ---- role mappings
        ("GET", ["role_mapping"]) => mappings(None),
        ("GET", ["role_mapping", names]) => mappings(Some(names)),
        ("PUT" | "POST", ["role_mapping", name]) => run(&|| rolemap::put(srv, req, name)),
        ("DELETE", ["role_mapping", name]) => rolemap::delete(srv, name).and_then(found),
        // ---- service accounts
        ("GET", ["service"]) => answer(200, &service::get(&[])),
        ("GET", ["service", space]) => answer(200, &service::get(&[space])),
        ("GET", ["service", space, name]) => answer(200, &service::get(&[space, name])),
        ("GET", ["service", space, name, "credential"]) => {
            answer(200, &service::credentials(srv, &format!("{space}/{name}")))
        }
        ("POST", ["service", space, name, "credential", "token"]) => {
            run(&|| service::create(srv, req, &format!("{space}/{name}"), None))
        }
        ("PUT" | "POST", ["service", space, name, "credential", "token", token]) => {
            run(&|| service::create(srv, req, &format!("{space}/{name}"), Some(token)))
        }
        ("DELETE", ["service", space, name, "credential", "token", token]) => {
            service::delete(srv, &format!("{space}/{name}"), token).and_then(found)
        }
        // ---- what is kept of users, roles and privileges
        (
            "POST",
            ["realm" | "role" | "privilege", _, "_clear_cache"]
            | ["service", _, _, "credential", "token", _, "_clear_cache"],
        ) => run(&|| service::clear_cache(srv, req, rest)),
        // ---- many roles at once
        ("POST", ["role"]) => run(&|| put_roles(srv, &body_json(req)?)),
        ("DELETE", ["role"]) => run(&|| delete_roles(srv, &body_json(req)?)),
        // ---- what is turned off
        ("POST" | "DELETE", ["oauth2", "token"]) => Err(appprivs::turned_off("oauth2")),
        ("PUT" | "POST", ["role", name]) => run(&|| {
            valid_name(name, "Role")?;
            if built_in(name).is_some() {
                return Err(validation(&reserved(name)));
            }
            let role = role_of(name, &body_json(req)?)?;
            let created = std::cell::Cell::new(false);
            changed(srv, ROLES, name, |old| {
                created.set(old.is_none());
                Ok(Some(json!({"role": role, "stamp": crate::util::uuid()})))
            })?;
            Ok(json!({"role": {"created": created.get()}}))
        }),
        ("GET", ["role", names @ ..]) if names.len() < 2 => picked(roles_named(srv, names.first()), names.first()),
        ("GET", ["user", names @ ..]) if names.len() < 2 => {
            let users = docs_named(srv, USERS, names.first()).into_iter().map(|(n, u)| {
                let mut shown = shown_user(&n, &u);
                if req.param("with_profile_uid").is_some_and(|v| v != "false") {
                    if let Some(uid) = profiles::uid_of_user(srv, &n) {
                        shown["profile_uid"] = uid.into();
                    }
                }
                (n, shown)
            });
            picked(users, names.first())
        }
        ("DELETE", ["role", name]) => delete_role(srv, name).and_then(found),
        ("DELETE", ["user", name]) => srv.meta_delete(USERS, name).and_then(found),
        // (of the caller)
        ("PUT" | "POST", ["user", "_password"]) => run(&|| {
            let c = crate::scope::current().ok_or_else(|| EsError::illegal("no user"))?;
            // (a key changes the password of its owner only if it may change any. A service account has none, and is not the
            // user of its name)
            const ACTION: &str = "cluster:admin/xpack/security/user/change_password";
            if (c.key.is_some() || c.service.is_some())
                && !sides_of_caller(srv).iter().all(|r| cluster_gives(r, ACTION))
            {
                return Err(crate::scope::denied(&c, (ACTION, "manage_security,all"), &[]));
            }
            if auth::in_file(&c.name) {
                return Err(EsError::illegal(format!(
                    "[{}] is a user of the auth file: it is changed there",
                    c.name
                )));
            }
            set_password(srv, &c.name, &body_json(req)?)
        }),
        ("PUT" | "POST", ["user", name]) => run(&|| put_user(srv, name, &body_json(req)?)),
        ("PUT" | "POST", ["user", name, "_password"]) => run(&|| set_password(srv, name, &body_json(req)?)),
        ("PUT" | "POST", ["user", name, what @ ("_enable" | "_disable")]) => run(&|| {
            if srv.meta_doc(USERS, name).is_none() {
                return Err(validation(&format!("only existing users can be {}d", &what[1..])));
            }
            change(srv, name, |u| {
                u["enabled"] = (*what == "_enable").into();
            })
        }),
        _ => return crate::apikeys::route(srv, req, rest),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two changes of a user at the same time are both made: a disabled user stays so when the password changes.
    #[test]
    fn changes_of_a_user_do_not_undo_one_another() {
        let s = crate::oracle::server();
        let body = json!({"password": "secret1", "roles": ["r"]});
        put_user(&s, "u", &body).unwrap();
        let other = std::cell::Cell::new(true);
        let key = new_key("secret2").unwrap();
        change(&s, "u", |u| {
            if other.replace(false) {
                change(&s, "u", |u| u["enabled"] = false.into()).unwrap();
            }
            key.put(u);
        })
        .unwrap();
        let u = s.meta_doc(USERS, "u").unwrap();
        assert_eq!((&u["enabled"], &u["hash"]), (&json!(false), &json!(key.hash)));
        // (without a password it is the one there is by then)
        put_user(&s, "u", &json!({"roles": ["q"]})).unwrap();
        let u = s.meta_doc(USERS, "u").unwrap();
        assert_eq!((&u["roles"], &u["hash"]), (&json!(["q"]), &json!(key.hash)));
        assert!(change(&s, "nobody", |_| ()).is_err());
    }

    /// A hundred thousand pairs are answered as each alone, and at once: the names and the actions are looked up once.
    #[test]
    fn many_privileges_are_checked_at_once() {
        let s = crate::oracle::server();
        let groups: Vec<J> = (0..300)
            .map(|i| {
                let p = ["read", "indices:data/write/*", "monitor", "indices:admin/get"][i % 4];
                json!({"names": [format!("logs-{i}-*"), format!("i{i}"), "*x*y*z*"], "privileges": [p]})
            })
            .collect();
        let apps: Vec<J> = (0..300)
            .map(|i| json!({"application": "app", "privileges": [format!("data:{i}/*")], "resources": [format!("r{i}"), "s*"]}))
            .collect();
        let roles = [json!({"cluster": [], "indices": groups, "applications": apps})];
        let names: Vec<String> = (0..400).map(|i| format!("logs-{i}-a")).collect();
        let actions: Vec<String> = (0..250)
            .map(|i| match i % 3 {
                0 => format!("indices:data/write/{i}"),
                1 => format!("indices:data/read/{i}"),
                _ => ["read", "write", "monitor", "all"][i % 4].to_string(),
            })
            .collect();
        let begun = std::time::Instant::now();
        let all = json!({"index": [{"names": names, "privileges": actions}]});
        let r = answer_privileges(&s, "u", &roles, &all).unwrap();
        // (each a group of its own)
        let each: Vec<J> = (0..100_000)
            .map(|i| json!({"application": "app", "privileges": [format!("data:{}/x{i}", i % 400)], "resources": [format!("r{}", i % 300)]}))
            .collect();
        let app = answer_privileges(&s, "u", &roles, &json!({"application": each})).unwrap();
        assert!(begun.elapsed().as_secs() < 60, "{:?}", begun.elapsed());
        assert_eq!(app["application"]["app"]["r7"]["data:7/x7"], true);
        assert_eq!(app["application"]["app"]["r0"]["data:300/x300"], false);
        for (n, a) in (0..400)
            .step_by(37)
            .flat_map(|n| (0..250).step_by(11).map(move |a| (n, a)))
        {
            let one = json!({"index": [{"names": [names[n]], "privileges": [actions[a]]}]});
            let one = answer_privileges(&s, "u", &roles, &one).unwrap();
            let of = |r: &J| r["index"][&names[n]][&actions[a]].clone();
            assert_eq!(of(&one), of(&r), "{} on {}", actions[a], names[n]);
            let given = |g: &J| {
                strings(&g["names"]).any(|p| covers(p, &names[n]))
                    && match is_action(&actions[a]) {
                        true => index_kind().gives(strings(&g["privileges"]), &actions[a]),
                        false => index_kind().bits(&g["privileges"]) & index_kind().bit(&actions[a]) != 0,
                    }
            };
            let want = groups.iter().any(given);
            assert_eq!(of(&r), want, "{} on {}", actions[a], names[n]);
        }
        // (the work ends with its request)
        let over = crate::util::finished_by(std::time::Instant::now(), || answer_privileges(&s, "u", &roles, &all));
        assert!(over.is_none());
    }

    /// A role that 1.3.2 stored under the name `kibana_admin` keeps its rights beside those of the reserved role.
    #[test]
    fn an_older_role_named_kibana_admin_keeps_its_rights() {
        let s = crate::oracle::server();
        put_user(&s, "u", &json!({"password": "secret1", "roles": [KIBANA_ADMIN]})).unwrap();
        let has = |s: &Server| {
            let asked = json!({"index": [{"names": ["mine"], "privileges": ["read"]}],
                "application": [{"application": "kibana-.kibana", "privileges": ["all"], "resources": ["*"]}]});
            let r = answer_privileges(s, "u", &roles_of_name(s, "u"), &asked).unwrap();
            (
                r["index"]["mine"]["read"] == true,
                r["application"]["kibana-.kibana"]["*"]["all"] == true,
            )
        };
        assert_eq!(has(&s), (false, true));
        let role = json!({"cluster": [], "indices": [{"names": ["mine"], "privileges": ["read"]}]});
        s.meta_put(ROLES, KIBANA_ADMIN, json!({"role": role, "stamp": "old"}))
            .unwrap();
        assert_eq!(has(&s), (true, true));
        s.meta_delete(ROLES, KIBANA_ADMIN).unwrap();
        assert_eq!(has(&s), (false, true));
    }

    /// A password longer than a block of SHA-256 is one of PBKDF2 like any other, and as 1.3.0 stored it.
    #[test]
    fn long_passwords_are_those_of_pbkdf2() {
        let (at, over) = ([b'p'; 64], [b'p'; 65]);
        assert_eq!(
            derive(&at, "salt"),
            "4b1323e453e520305338ae9df55b23f5fc76dafda267619e83f715a996d5010a"
        );
        assert_eq!(
            derive(&over, "salt"),
            "b988716e542b1c5a1ec69b0ee40f72b34a386fc39f4a065e07d6bbad323b4707"
        );
        let user = |hash: String| json!({"salt": "salt", "hash": hash});
        assert!(right_password(&user(derive(&over, "salt")), &over));
        let old = user(derive_as_1_3(&over, "salt").unwrap());
        assert!(right_password(&old, &over));
        assert!(!right_password(&old, &[b'p'; 66]) && !right_password(&old, &at));
    }

    #[test]
    fn a_role_is_read_whole_and_made_once() {
        let s = crate::oracle::server();
        for (bad, why) in [
            (json!({"description": {"a": 1}}), "[description] to be a string"),
            (json!({"description": "x".repeat(1001)}), "less than or equal to 1000"),
            (
                json!({"indices": [], "index": [{"names": ["a"], "privileges": ["read"]}]}),
                "the same field",
            ),
        ] {
            let e = role_of("r", &bad).unwrap_err();
            assert!(e.status == 400 && e.reason.contains(why), "{}", e.reason);
        }
        let ask = |method: &str, path: &str, body: &str| {
            let req = Request {
                method: method.into(),
                path: format!("/_security/{path}"),
                query: vec![],
                headers: vec![],
                body: body.as_bytes().to_vec(),
            };
            let parts: Vec<&str> = path.split('/').collect();
            let r = routed(&s, &req, &parts).unwrap().unwrap();
            (r.status, crate::jsonin::from_slice::<J>(&r.body).unwrap())
        };
        let made = rdb_common::thread::side_by_side((0..8).collect::<Vec<u32>>(), |_| {
            ask("PUT", "role/r", r#"{"description":"d"}"#).1["role"]["created"] == true
        });
        assert_eq!(made.into_iter().filter(|m| matches!(m, Ok(true))).count(), 1);
        let names = |path: &str| {
            let (status, r) = ask("GET", path, "");
            (status, r.as_object().unwrap().keys().cloned().collect::<Vec<_>>())
        };
        assert_eq!(
            names("role/r,superuser,none"),
            (200, vec!["r".to_string(), "superuser".into()])
        );
        assert_eq!(names("role/none"), (404, vec![]));
        assert_eq!(names("role").1.len(), 3);
    }

    /// (as Elasticsearch 9.5.7 answers)
    #[test]
    fn actions_are_asked_by_name() {
        let s = crate::oracle::server();
        let has = |cluster: &str, asked: &str| {
            let roles = [json!({"cluster": [cluster], "indices": [{"names": ["b*"], "privileges": ["read"]}]})];
            let r = answer_privileges(&s, "u", &roles, &json!({"cluster": [asked]})).unwrap();
            r["cluster"][asked] == J::Bool(true)
        };
        assert!(has("all", "cluster:admin/snapshot") && has("manage", "cluster:admin/repository"));
        assert!(has("monitor", "cluster:monitor/nodes/info") && !has("monitor", "cluster:admin/snapshot"));
        assert!(has("manage_security", "cluster:admin/xpack/security/user/put"));
        assert!(!has("manage_security", "cluster:admin/xpack/security/*"));
        let own = "cluster:admin/xpack/security/profile/*";
        assert!(has(own, "cluster:admin/xpack/security/profile/activate") && !has(own, "cluster:monitor/main"));
        let roles = [json!({"cluster": [], "indices": [{"names": ["b*"], "privileges": ["read"]}]})];
        let index = |name: &str, action: &str| {
            let asked = json!({"index": [{"names": [name], "privileges": [action]}]});
            answer_privileges(&s, "u", &roles, &asked).unwrap()["index"][name][action] == J::Bool(true)
        };
        assert!(index("b1", "indices:data/read/search") && !index("a", "indices:data/read/search"));
        assert!(!index("b1", "indices:data/write/index"));
        for bad in [
            json!({"cluster": ["a:b"]}),
            json!({"index": [{"names": ["a"], "privileges": ["cluster:monitor/x"]}]}),
        ] {
            assert_eq!(answer_privileges(&s, "u", &roles, &bad).unwrap_err().status, 400);
        }
    }

    #[test]
    fn a_stored_role_is_not_the_superuser() {
        let role = |k: &str| json!({"indices": [{"names": ["a*"], "privileges": ["read"]}], "metadata": {k: true}});
        assert_eq!(role_of("r", &role("_reserved")).unwrap_err().status, 400);
        assert!(role_of("r", &role("reserved")).is_ok());
    }

    #[test]
    fn all_of_everything_is_an_administrator() {
        let g = |names: &str| {
            let role = json!({"cluster": ["all"], "indices": [{"names": [names], "privileges": ["all"]}]});
            granted(&role_of("r", &role).unwrap()).0
        };
        assert_eq!((g("*"), g("a*")), (Role::Admin, Role::Monitor));
    }

    #[test]
    fn patterns_cover_patterns() {
        for (outer, inner, want) in [
            ("*", "*", true),
            ("logs-*", "logs-1", true),
            ("logs-*", "logs-*", true),
            ("logs-*", "log*", false),
            ("*a*", "*xay*", true),
            ("*xay*", "*a*", false),
            ("a?c", "abc", true),
            ("a?c", "a*c", false),
            ("a?c", "a?c", true),
            ("abc", "a?c", false),
            ("*b*d", "a*b*c*d", true),
            ("a", "a*", false),
            ("a**", "a*", true),
            ("", "a", false),
        ] {
            assert_eq!(covers(outer, inner), want, "{outer} {inner}");
        }
    }

    #[test]
    fn restricted_indices_need_their_own_word() {
        let of = |all: bool| {
            let i = json!({"names": ["*"], "privileges": ["read"], "allow_restricted_indices": all});
            role_of("r", &json!({ "indices": [i] })).unwrap()
        };
        for (all, want) in [(false, Role::None), (true, Role::Read)] {
            let cred = rights_of("u", [&of(all)]);
            assert_eq!(cred.role_on("logs"), Role::Read);
            assert_eq!(cred.role_on(".mine"), Role::Read);
            for n in [".kibana_1", ".security-7", ".enrich-p"] {
                assert_eq!(cred.role_on(n), want, "{n}");
            }
            let s = crate::oracle::server();
            let ask = json!({"index": [{"names": ["logs", ".kibana_1"], "privileges": ["read"]}]});
            let v = answer_privileges(&s, "u", &[of(all)], &ask).unwrap();
            assert_eq!(v["index"]["logs"]["read"], true);
            assert_eq!(v["index"][".kibana_1"]["read"], all);
        }
        // (the superuser, and a role of the auth file, have everything)
        assert_eq!(rights_of("u", [&superuser()]).role_on(".security-7"), Role::Admin);
    }

    #[test]
    fn a_role_never_gives_more_than_it_says() {
        let g = |cluster: J, privileges: J| {
            granted(
                &role_of(
                    "r",
                    &json!({"cluster": cluster, "indices": [{"names": "a*", "privileges": privileges}]}),
                )
                .unwrap(),
            )
        };
        assert_eq!(
            g(json!([]), json!(["read"])),
            (
                Role::None,
                vec![IndexRole {
                    role: Role::Read,
                    patterns: vec!["a*".into()],
                    restricted: false
                }]
            )
        );
        // (the cluster privileges say nothing about documents)
        assert_eq!(g(json!(["all"]), json!(["write"])), (Role::Monitor, vec![]));
        assert_eq!(g(json!(["manage_ml"]), json!(["read", "write"])).1[0].role, Role::Write);
        assert_eq!(g(json!([]), json!(["read", "index", "delete"])).1[0].role, Role::Write);
        assert_eq!(g(json!([]), json!(["read", "manage"])).1[0].role, Role::Read);
        assert_eq!(g(json!([]), json!(["read", "create"])).1[0].role, Role::Read);
        assert_eq!(g(json!([]), json!(["all"])).1[0].role, Role::Admin);
        for bad in [
            json!({"indices": [{"names": ["a"], "privileges": ["read"], "query": "{}"}]}),
            json!({"indices": [{"names": ["a"], "privileges": ["read"], "field_security": {"grant": ["x"]}}]}),
            json!({"indices": [{"names": ["/a.*/"], "privileges": ["read"]}]}),
            json!({"indices": [{"names": ["a"], "privileges": ["reed"]}]}),
            json!({"cluster": ["x"]}),
            json!({"remote_indices": []}),
        ] {
            assert!(role_of("r", &bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_key_of_a_password_is_pbkdf2() {
        // (checked with python: hashlib.pbkdf2_hmac("sha256", b"password", b"salt", 10000))
        assert_eq!(derive(b"password", "salt"), PBKDF2);
        assert!(!right_password(&json!({"salt": "salt", "hash": ""}), b""));
        let user = json!({"salt": "salt", "hash": PBKDF2});
        for _ in 0..2 {
            assert!(right_password(&user, b"password") && !right_password(&user, b"passwore"));
        }
    }
    const PBKDF2: &str = "5ec02b91a4b59c6f59dd5fbe4ca649ece4fa8568cdb8ba36cf41426e8805522b";
}
