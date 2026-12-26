//! Roles and users kept in the cluster (`_security/role`, `_security/user`) and `_has_privileges`.
//!
//! They exist only when client authentication is on (credentials in the auth file): those of the file sign in as
//! before and come first, an administrator among them creates the others. A role is stored as Elasticsearch
//! describes it, and `_has_privileges` answers by its rules. What a user may do is decided by the roles of ryntar
//! ([`crate::auth::Role`]), which are coarser, so a role of the cluster gives the greatest of them that does not go
//! beyond what it says; a privilege that has no counterpart gives nothing. Security of documents and fields is refused.
use crate::api::{body_json, Server};
use crate::auth::{self, Credential, Role};
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use rdb_common::sync::{Mutex, OnceLock};
use serde_json::{json, Map, Value as J};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};

const ROLES: &str = "security_roles";
const USERS: &str = "security_users";
const SUPERUSER: &str = "superuser";
const ITERATIONS: u32 = 10_000;

/// Which privilege includes which, computed with the classes of Elasticsearch 9.5.7: `I index_privilege: ...`,
/// `C cluster_privilege: ...`.
const TABLE: &str = include_str!("privileges.txt");

/// The privileges of a kind: the names and, for each, a bit for every privilege it includes.
struct Kind {
    names: Vec<&'static str>,
    includes: Vec<u128>,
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
        Kind { names, includes }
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

fn strings(v: &J) -> impl Iterator<Item = &str> {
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
fn covers(outer: &str, inner: &str) -> bool {
    let (o, i) = (outer.as_bytes(), inner.as_bytes());
    let (mut a, mut b) = (0, 0);
    let mut back: Option<(usize, usize)> = None;
    while b < i.len() {
        let ok = a < o.len() && o[a] != b'*' && i[b] != b'*' && (o[a] == b'?' || o[a] == i[b]);
        if ok {
            a += 1;
            b += 1;
        } else if a < o.len() && o[a] == b'*' {
            back = Some((a, b));
            a += 1;
        } else if let Some((s, t)) = back {
            a = s + 1;
            b = t + 1;
            back = Some((s, t + 1));
        } else {
            return false;
        }
    }
    o[a..].iter().all(|c| *c == b'*')
}

fn validation(why: &str) -> EsError {
    EsError::new(
        400,
        "action_request_validation_exception",
        format!("Validation Failed: 1: {why};"),
    )
}

fn unknown(kind: &Kind, what: &str, name: &str) -> EsError {
    EsError::illegal(format!(
        "unknown {what} privilege [{name}]. a privilege must be one of the predefined {what} privileges [{}]",
        kind.names.join(",")
    ))
}

fn check_names(kind: &Kind, what: &str, given: &J) -> EsResult<()> {
    match strings(given).find(|n| kind.position(n).is_none()) {
        Some(n) => Err(unknown(kind, what, n)),
        None => Ok(()),
    }
}

/// A role as it is stored, checked.
fn role_of(body: &J) -> EsResult<J> {
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing("a request body is required"))?;
    let list = |v: Option<&J>| -> J { v.map_or_else(|| json!([]), |v| strings(v).collect::<Vec<_>>().into()) };
    if let Some(k) = o.keys().find(|k| {
        !matches!(
            k.as_str(),
            "cluster"
                | "indices"
                | "index"
                | "applications"
                | "run_as"
                | "metadata"
                | "transient_metadata"
                | "description"
        )
    }) {
        return Err(EsError::unsupported(format!("[{k}] of a role")));
    }
    check_names(cluster_kind(), "cluster", o.get("cluster").unwrap_or(&J::Null))?;
    let mut indices = Vec::new();
    for g in o
        .get("indices")
        .or(o.get("index"))
        .and_then(|l| l.as_array())
        .into_iter()
        .flatten()
    {
        for k in ["query", "field_security"] {
            // (a role that shows some documents or fields only must not be taken as one that shows them all)
            if g.get(k).is_some_and(|v| !v.is_null()) {
                return Err(EsError::unsupported(format!("[{k}] of a role")));
            }
        }
        let names = list(g.get("names"));
        let privileges = list(g.get("privileges"));
        if names.as_array().is_none_or(|l| l.is_empty()) || privileges.as_array().is_none_or(|l| l.is_empty()) {
            return Err(EsError::parsing(
                "failed to parse indices privileges. missing required [names] or [privileges] field",
            ));
        }
        if let Some(n) = strings(&names).find(|n| n.starts_with('/')) {
            return Err(EsError::unsupported(format!(
                "the regular expression [{n}] as an index name of a role"
            )));
        }
        check_names(index_kind(), "index", &privileges)?;
        indices.push(json!({
            "names": names, "privileges": privileges,
            "allow_restricted_indices": g.get("allow_restricted_indices") == Some(&J::Bool(true)),
        }));
    }
    // (`_reserved` marks the superuser)
    if o.get("metadata")
        .and_then(|m| m.as_object())
        .is_some_and(|m| m.keys().any(|k| k.starts_with('_')))
    {
        return Err(validation("role descriptor metadata keys may not start with [_]"));
    }
    let mut out = json!({
        "cluster": list(o.get("cluster")), "indices": indices,
        "applications": o.get("applications").cloned().unwrap_or_else(|| json!([])),
        "run_as": list(o.get("run_as")),
        "metadata": o.get("metadata").cloned().unwrap_or_else(|| json!({})),
        "transient_metadata": {"enabled": true},
    });
    if let Some(d) = o.get("description") {
        out["description"] = d.clone();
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

/// What a role gives here: the role everywhere and those on indices.
fn granted(role: &J) -> (Role, Vec<(Role, Vec<String>)>) {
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
                return None;
            } else if has("write") || (has("index") && has("delete")) {
                Role::Write
            } else {
                Role::Read
            };
            Some((r, strings(&g["names"]).map(String::from).collect()))
        })
        .collect();
    // (everything on everything, as the role `superuser`)
    let cluster_all = cluster_kind().bits(&role["cluster"]) & cluster_kind().bit("all") != 0;
    let on: Vec<(Role, Vec<String>)> = on;
    if cluster_all && on.iter().any(|(r, n)| *r == Role::Admin && n.iter().any(|n| n == "*")) {
        return (Role::Admin, on);
    }
    (if monitor { Role::Monitor } else { Role::None }, on)
}

// ---- signing in

fn digest(parts: &[&[u8]]) -> [u8; 32] {
    let mut h = Sha256::new();
    for p in parts {
        h.update((p.len() as u64).to_le_bytes());
        h.update(p);
    }
    h.finalize().into()
}

/// Bytes nobody can guess: the keys of the standard hasher come from the system.
fn random() -> String {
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
pub fn sign_in(srv: &Server, name: &[u8], secret: &[u8]) -> Option<&'static Credential> {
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
        std::hint::black_box(derive(secret, "none"));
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
    // A credential lives as long as the process: requests hold references to it. A new one is made only after the
    // user or a role of the user changed.
    static MADE: OnceLock<Mutex<HashMap<String, (String, &'static Credential)>>> = OnceLock::new();
    let made = MADE.get_or_init(Default::default);
    let known = |made: &HashMap<String, (String, &'static Credential)>| {
        made.get(name).filter(|(of, _)| *of == made_of).map(|(_, c)| *c)
    };
    if let Some(c) = known(&made.lock().unwrap_or_else(|e| e.into_inner())) {
        return Some(c);
    }
    // (made outside of the lock, of the roles where they are)
    let roles = srv.with_meta(ROLES, |m| {
        let of = |r: &str| match r == SUPERUSER {
            true => Some((Role::Admin, Vec::new())),
            false => m.and_then(|m| m.get(r)).map(|r| granted(&r["role"])),
        };
        roles_of(&user).into_iter().filter_map(of).collect::<Vec<_>>()
    });
    let mut cred = Credential::new(name, "", Role::None);
    for (everywhere, on) in roles {
        cred.role = cred.role.max(everywhere);
        for (role, names) in on {
            cred = cred.on(role, names);
        }
    }
    let mut made = made.lock().unwrap_or_else(|e| e.into_inner());
    // (another request of the user was faster)
    if let Some(c) = known(&made) {
        return Some(c);
    }
    let cred: &'static Credential = Box::leak(Box::new(cred));
    made.insert(name.to_string(), (made_of, cred));
    Some(cred)
}

/// The names of the roles of a user, each once however often the user has it.
fn roles_of(user: &J) -> crate::btree::BTreeSet<&str> {
    strings(&user["roles"]).collect()
}

/// The roles of a user that exist (a user may name others: they give nothing).
fn descriptors(srv: &Server, user: &J) -> Vec<J> {
    srv.with_meta(ROLES, |m| {
        roles_of(user)
            .into_iter()
            .filter_map(|r| {
                if r == SUPERUSER {
                    return Some(superuser());
                }
                m.and_then(|m| m.get(r)).map(|r| {
                    let mut role = r["role"].clone();
                    // (stored before such a name was refused)
                    if let Some(m) = role["metadata"].as_object_mut() {
                        m.remove("_reserved");
                    }
                    role
                })
            })
            .collect()
    })
}

/// The roles of the caller as Elasticsearch would describe them.
fn of_caller(srv: &Server) -> Vec<J> {
    let Some(c) = crate::scope::current() else {
        return vec![superuser()];
    };
    if !auth::in_file(&c.name) {
        let user = srv.with_meta(USERS, |m| m.and_then(|m| m.get(&c.name)).cloned());
        return user.map(|u| descriptors(srv, &u)).unwrap_or_default();
    }
    if c.role == Role::Admin {
        return vec![superuser()];
    }
    let privileges = |r: Role| match r {
        Role::Admin => json!(["all"]),
        Role::Write => json!(["read", "view_index_metadata", "monitor", "write", "maintenance"]),
        Role::Read => json!(["read", "view_index_metadata", "monitor"]),
        _ => json!([]),
    };
    let mut indices = vec![json!({"names": ["*"], "privileges": privileges(c.role)})];
    for i in &c.indices {
        indices.push(json!({"names": i.patterns, "privileges": privileges(i.role)}));
    }
    let cluster = if c.role >= Role::Monitor {
        json!(["monitor"])
    } else {
        json!([])
    };
    vec![json!({"cluster": cluster, "indices": indices})]
}

/// The most pairs of a name and a privilege one `_has_privileges` answers.
const MAX_ASKED: usize = 100_000;

fn has_privileges(srv: &Server, body: &J) -> EsResult<J> {
    let (ck, ik) = (cluster_kind(), index_kind());
    let roles = of_caller(srv);
    let all = roles.iter().any(|r| r["metadata"]["_reserved"] == J::Bool(true));
    let cluster = roles.iter().fold(0, |acc, r| acc | ck.bits(&r["cluster"]));
    let mut groups: Vec<(&str, u128)> = Vec::new();
    for g in roles.iter().filter_map(|r| r["indices"].as_array()).flatten() {
        let bits = ik.bits(&g["privileges"]);
        groups.extend(strings(&g["names"]).map(|n| (n, bits)));
    }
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
    if n > MAX_ASKED {
        return Err(EsError::illegal(format!(
            "too many privileges to check: [{n}], the limit is [{MAX_ASKED}]"
        )));
    }
    let mut every = true;
    let mut out_cluster = Map::new();
    check_names(ck, "cluster", asked("cluster"))?;
    for p in strings(asked("cluster")) {
        let yes = cluster & ck.bit(p) != 0;
        every &= yes;
        out_cluster.insert(p.into(), yes.into());
    }
    let mut out_index: BTreeMap<&str, Map<String, J>> = BTreeMap::new();
    for g in asked("index").as_array().into_iter().flatten() {
        let (names, privileges) = (&g["names"], &g["privileges"]);
        if strings(names).next().is_none() || strings(privileges).next().is_none() {
            return Err(EsError::parsing(
                "failed to parse indices privileges. missing required [names] or [privileges] field",
            ));
        }
        check_names(ik, "index", privileges)?;
        for n in strings(names) {
            let bits = groups
                .iter()
                .filter(|(p, _)| covers(p, n))
                .fold(0, |acc, (_, b)| acc | b);
            let bits = joined(bits);
            let to = out_index.entry(n).or_default();
            for p in strings(privileges) {
                let yes = bits & ik.bit(p) != 0;
                every &= yes;
                to.insert(p.into(), yes.into());
            }
        }
    }
    let mut out_app = Map::new();
    for a in asked("application").as_array().into_iter().flatten() {
        let app = a["application"].as_str().ok_or_else(|| {
            EsError::parsing("failed to parse application privileges. missing required [application] field")
        })?;
        let to = out_app.entry(app).or_insert_with(|| json!({}));
        for r in strings(&a["resources"]) {
            for p in strings(&a["privileges"]) {
                // (privileges of applications are kept with a role and not interpreted: only superuser has them)
                every &= all;
                to[r][p] = all.into();
            }
        }
    }
    let name = crate::scope::caller().unwrap_or("_anonymous");
    Ok(json!({
        "username": name, "has_all_requested": every, "cluster": out_cluster, "index": out_index,
        "application": out_app,
    }))
}

// ---- the endpoints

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

fn put_user(srv: &Server, name: &str, body: &J) -> EsResult<J> {
    valid_name(name, "User")?;
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing("a request body is required"))?;
    if auth::in_file(name) {
        return Err(EsError::illegal(format!(
            "[{name}] is a user of the auth file: it is changed there"
        )));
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

/// Puts what `f` makes of the record of the user `name`. Another request that changes it meanwhile is not undone: the
/// record is made again, of what that one left.
fn replaced(srv: &Server, name: &str, f: impl Fn(Option<&J>) -> EsResult<J>) -> EsResult<()> {
    for _ in 0..50 {
        let old = srv.meta_doc(USERS, name);
        let mut user = f(old.as_deref())?;
        user["stamp"] = crate::util::uuid().into();
        if srv.meta_replace(USERS, name, old.as_deref(), Some(user))? {
            return Ok(());
        }
    }
    Err(EsError::new(
        503,
        "process_cluster_event_timeout_exception",
        format!("the user [{name}] is changed all the time"),
    ))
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

/// Those of `all` that were asked for by name (a list), or all of them.
fn picked(all: impl Iterator<Item = (String, J)>, names: Option<&&str>) -> EsResult<Response> {
    let found: Map<String, J> = all
        .filter(|(n, _)| names.is_none_or(|l| l.split(',').any(|x| x == n)))
        .collect();
    answer(
        if found.is_empty() && names.is_some() { 404 } else { 200 },
        &J::Object(found),
    )
}

/// `None`: no such endpoint, or client authentication is off.
pub fn route(srv: &Server, req: &Request, rest: &[&str]) -> Option<EsResult<Response>> {
    auth::clients_enabled().then_some(())?;
    let run = |f: &dyn Fn() -> EsResult<J>| f().and_then(|v| answer(200, &v));
    Some(match (req.method.as_str(), rest) {
        ("GET", ["_authenticate"]) => run(&|| {
            let c = crate::scope::current().ok_or_else(|| EsError::illegal("no user"))?;
            let native = !auth::in_file(&c.name);
            let user = srv.with_meta(USERS, |m| m.and_then(|m| m.get(&c.name)).cloned());
            let mut out = match user.filter(|_| native) {
                Some(u) => shown_user(&c.name, &u),
                None => shown_user(
                    &c.name,
                    &json!({"roles": [c.roles_text()], "metadata": {}, "enabled": true}),
                ),
            };
            let realm = if native {
                json!({"name": "default_native", "type": "native"})
            } else {
                json!({"name": "default_file", "type": "file"})
            };
            out["authentication_realm"] = realm.clone();
            out["lookup_realm"] = realm;
            out["authentication_type"] = "realm".into();
            Ok(out)
        }),
        ("GET" | "POST", ["user", "_has_privileges"]) => run(&|| has_privileges(srv, &body_json(req)?)),
        ("PUT" | "POST", ["role", name]) => run(&|| {
            valid_name(name, "Role")?;
            if *name == SUPERUSER {
                return Err(validation(&format!("Role [{name}] is reserved and may not be used.")));
            }
            let role = role_of(&body_json(req)?)?;
            let created = !srv.with_meta(ROLES, |m| m.is_some_and(|m| m.contains_key(*name)));
            srv.meta_put(ROLES, name, json!({"role": role, "stamp": crate::util::uuid()}))?;
            Ok(json!({"role": {"created": created}}))
        }),
        ("GET", ["role", names @ ..]) if names.len() < 2 => {
            let mut all = srv.meta(ROLES);
            all.insert(SUPERUSER.into(), json!({ "role": superuser() }).into());
            picked(all.into_iter().map(|(n, r)| (n, r["role"].clone())), names.first())
        }
        ("GET", ["user", names @ ..]) if names.len() < 2 => picked(
            srv.meta(USERS).into_iter().map(|(n, u)| {
                let shown = shown_user(&n, &u);
                (n, shown)
            }),
            names.first(),
        ),
        ("DELETE", [what @ ("role" | "user"), name]) => srv
            .meta_delete(if *what == "role" { ROLES } else { USERS }, name)
            .and_then(|found| answer(if found { 200 } else { 404 }, &json!({ "found": found }))),
        // (of the caller)
        ("PUT" | "POST", ["user", "_password"]) => run(&|| {
            let c = crate::scope::current().ok_or_else(|| EsError::illegal("no user"))?;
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
            change(srv, name, |u| {
                u["enabled"] = (*what == "_enable").into();
            })
        }),
        _ => return None,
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
    fn a_stored_role_is_not_the_superuser() {
        let role = |k: &str| json!({"indices": [{"names": ["a*"], "privileges": ["read"]}], "metadata": {k: true}});
        assert_eq!(role_of(&role("_reserved")).unwrap_err().status, 400);
        assert!(role_of(&role("reserved")).is_ok());
    }

    #[test]
    fn all_of_everything_is_an_administrator() {
        let g = |names: &str| {
            let role = json!({"cluster": ["all"], "indices": [{"names": [names], "privileges": ["all"]}]});
            granted(&role_of(&role).unwrap()).0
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
    fn a_role_never_gives_more_than_it_says() {
        let g = |cluster: J, privileges: J| {
            granted(
                &role_of(&json!({"cluster": cluster, "indices": [{"names": "a*", "privileges": privileges}]})).unwrap(),
            )
        };
        assert_eq!(
            g(json!([]), json!(["read"])),
            (Role::None, vec![(Role::Read, vec!["a*".into()])])
        );
        // (the cluster privileges say nothing about documents)
        assert_eq!(g(json!(["all"]), json!(["write"])), (Role::Monitor, vec![]));
        assert_eq!(g(json!(["manage_ml"]), json!(["read", "write"])).1[0].0, Role::Write);
        assert_eq!(g(json!([]), json!(["read", "index", "delete"])).1[0].0, Role::Write);
        assert_eq!(g(json!([]), json!(["read", "manage"])).1[0].0, Role::Read);
        assert_eq!(g(json!([]), json!(["read", "create"])).1[0].0, Role::Read);
        assert_eq!(g(json!([]), json!(["all"])).1[0].0, Role::Admin);
        for bad in [
            json!({"indices": [{"names": ["a"], "privileges": ["read"], "query": "{}"}]}),
            json!({"indices": [{"names": ["a"], "privileges": ["read"], "field_security": {"grant": ["x"]}}]}),
            json!({"indices": [{"names": ["/a.*/"], "privileges": ["read"]}]}),
            json!({"indices": [{"names": ["a"], "privileges": ["reed"]}]}),
            json!({"cluster": ["x"]}),
            json!({"remote_indices": []}),
        ] {
            assert!(role_of(&bad).is_err(), "{bad}");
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
