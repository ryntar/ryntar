//! Which nodes there are and where the copies of the shards are: from the catalog of a single node or from the state of
//! the cluster. What answers for the whole cluster (`_cat/health`, `_cat/nodes`, `_cat/master`, `_cat/allocation`,
//! `_cat/shards`, `_recovery`, `_search_shards`, `_nodes`, `_cluster/allocation/explain`) is made from it, on both the
//! same way.

use serde_json::{json, Map, Value as J};

use crate::admin::{list_some, table, IndexNumbers, MAX_LISTED, STARTED};
use crate::api::{ok, Server};
use crate::cat::{size, Cell};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};

#[derive(Clone)]
pub(crate) struct Member {
    pub(crate) id: String,
    pub(crate) name: String,
    /// `host:port`
    pub(crate) addr: String,
    pub(crate) zone: String,
    pub(crate) master: bool,
    pub(crate) data: bool,
    pub(crate) draining: bool,
}

impl Member {
    fn host(&self) -> &str {
        self.addr.rsplit_once(':').map_or(self.addr.as_str(), |x| x.0)
    }

    pub(crate) fn roles(&self) -> Vec<&'static str> {
        let all = [
            ("data", self.data),
            ("ingest", true),
            ("master", self.master),
            // (whichever of these leads the cluster runs them)
            ("transform", self.master),
        ];
        all.into_iter().filter(|r| r.1).map(|r| r.0).collect()
    }

    /// The letters of the roles, by the alphabet.
    fn letters(&self) -> String {
        self.roles().iter().filter_map(|r| r.chars().next()).collect()
    }

    /// As `_search_shards` and `_shard_stores` tell of a node.
    pub(crate) fn described(&self, srv: &Server) -> J {
        json!({
            "name": self.name, "ephemeral_id": self.id, "transport_address": self.addr, "external_id": self.name,
            "attributes": self.attributes(), "roles": self.roles(), "version": srv.conf.version
        })
    }

    /// As the messages of Elasticsearch name a node: name, identifiers, address, roles, version, attributes.
    pub(crate) fn sentence(&self, version: &str) -> String {
        let (id, name, host) = (&self.id, &self.name, self.host());
        let mut roles: Vec<&str> = self.roles().iter().filter_map(|r| r.get(..1)).collect();
        roles.sort_unstable();
        let mut out = format!(
            "{{{name}}}{{{id}}}{{{id}}}{{{name}}}{{{host}}}{{{}}}{{{}}}{{{version}}}",
            self.addr,
            roles.concat()
        );
        if !self.zone.is_empty() {
            out.push_str(&format!("{{zone={}}}", self.zone));
        }
        out
    }

    fn attributes(&self) -> J {
        match self.zone.is_empty() {
            true => json!({}),
            false => json!({"zone": self.zone}),
        }
    }
}

pub(crate) struct CopyOf {
    pub(crate) node: String,
    pub(crate) primary: bool,
    pub(crate) started: bool,
    pub(crate) id: String,
}

pub(crate) struct ShardOf {
    /// the primary first
    pub(crate) copies: Vec<CopyOf>,
    /// the replicas that no node has
    pub(crate) missing: usize,
    pub(crate) numbers: Option<IndexNumbers>,
}

impl ShardOf {
    fn primary(&self) -> Option<&CopyOf> {
        self.copies.iter().find(|c| c.primary)
    }
}

pub(crate) struct IndexOf {
    pub(crate) name: String,
    pub(crate) shards: Vec<ShardOf>,
}

pub(crate) struct Layout {
    /// (those that are alive)
    pub(crate) nodes: Vec<Member>,
    pub(crate) indices: Vec<IndexOf>,
}

/// The nodes of the cluster; a single node is one of its own.
pub(crate) fn members(srv: &Server) -> Vec<Member> {
    if let Some(n) = srv.node.get() {
        return crate::cluster::members(n);
    }
    vec![Member {
        id: crate::obs::node_id().into(),
        name: srv.conf.node_name.clone(),
        addr: "127.0.0.1:9300".into(),
        zone: String::new(),
        master: true,
        data: true,
        draining: false,
    }]
}

/// The elected master.
pub(crate) fn elected(srv: &Server) -> Option<String> {
    match srv.node.get() {
        Some(n) => crate::cluster::leader_of(n),
        None => Some(crate::obs::node_id().into()),
    }
}

impl Layout {
    /// The nodes, and the shards of the indices of `expr`; with documents and sizes, which other nodes have to be asked
    /// for, when they are `measured`.
    pub(crate) fn of(srv: &Server, expr: Option<&str>, measured: bool) -> EsResult<Layout> {
        // (without names all there are: hidden and closed ones have shards too)
        let list = match expr {
            Some(e) => srv.cat().resolve(e, true)?,
            None => srv.cat().resolve_with("*", crate::ixopts::IndicesOptions::ALL)?,
        };
        let nodes = members(srv);
        if let Some(n) = srv.node.get() {
            let indices = crate::cluster::shards_of(n, &list, measured);
            return Ok(Layout { nodes, indices });
        }
        let node = crate::obs::node_id();
        let indices = list.iter().map(|i| {
            let mut numbers = match measured {
                true => crate::admin::shard_numbers(i),
                false => vec![],
            }
            .into_iter();
            let shards = i.shards.iter().map(|s| ShardOf {
                // (an index that cannot be opened has none)
                copies: match i.broken() {
                    Some(_) => vec![],
                    None => vec![CopyOf {
                        node: node.into(),
                        primary: true,
                        started: true,
                        id: format!("{}-{}", i.uuid, s.id),
                    }],
                },
                missing: crate::admin::replicas(i) as usize,
                numbers: numbers.next(),
            });
            IndexOf {
                name: i.name.clone(),
                shards: shards.collect(),
            }
        });
        Ok(Layout {
            indices: indices.collect(),
            nodes,
        })
    }

    fn node(&self, id: &str) -> Option<&Member> {
        self.nodes.iter().find(|n| n.id == id)
    }

    fn shards(&self) -> impl Iterator<Item = (&IndexOf, usize, &ShardOf)> {
        let all = self.indices.iter();
        all.flat_map(|i| i.shards.iter().enumerate().map(move |(n, s)| (i, n, s)))
    }

    /// Every copy that a node has.
    fn copies(&self) -> impl Iterator<Item = (&IndexOf, usize, &ShardOf, &CopyOf)> {
        self.shards()
            .flat_map(|(i, n, s)| s.copies.iter().map(move |c| (i, n, s, c)))
    }
}

fn percent(part: usize, of: usize) -> String {
    match of {
        0 => "100.0%".into(),
        // (a half goes up, as in Java)
        _ => format!("{:.1}%", (part as f64 * 1000.0 / of as f64).round() / 10.0),
    }
}

pub(crate) fn cat_health(srv: &Server, req: &Request) -> EsResult<Response> {
    let l = Layout::of(srv, None, false)?;
    let now = (crate::util::now_ms() / 1000) as u64;
    let started = l.copies().filter(|c| c.3.started).count();
    let primaries = l.copies().filter(|c| c.3.started && c.3.primary).count();
    let initializing = l.copies().count() - started;
    let lost = l.shards().filter(|s| s.2.primary().is_none()).count();
    let missing: usize = l.shards().map(|s| s.2.missing).sum::<usize>() + lost;
    let status = match (primaries < l.shards().count(), missing + initializing > 0) {
        (true, _) => "red",
        (_, true) => "yellow",
        _ => "green",
    };
    let row: Vec<String> = vec![
        now.to_string(),
        crate::admin::hms(now),
        srv.conf.cluster_name.clone(),
        status.into(),
        l.nodes.len().to_string(),
        l.nodes.iter().filter(|n| n.data).count().to_string(),
        started.to_string(),
        primaries.to_string(),
        "0".into(),
        initializing.to_string(),
        missing.to_string(),
        lost.to_string(),
        "0".into(),
        "-".into(),
        percent(started, started + initializing + missing),
    ];
    let cols = [
        "epoch",
        "timestamp",
        "cluster",
        "status",
        "node.total",
        "node.data",
        "shards",
        "pri",
        "relo",
        "init",
        "unassign",
        "unassign.pri",
        "pending_tasks",
        "max_task_wait_time",
        "active_shards_percent",
    ];
    // (`ts=false`: without the two columns of the time)
    let from = if req.param("ts") == Some("false") { 2 } else { 0 };
    table(req, &cols[from..], vec![row[from..].to_vec()])
}

pub(crate) fn cat_master(srv: &Server, req: &Request) -> EsResult<Response> {
    let master = elected(srv);
    let all = members(srv);
    let row = match all.iter().find(|n| Some(&n.id) == master.as_ref()) {
        Some(n) => vec![n.id.as_str(), n.host(), n.host(), &n.name],
        None => vec!["-"; 4],
    };
    table(req, &["id", "host", "ip", "node"], vec![row])
}

pub(crate) fn cat_nodes(srv: &Server, req: &Request) -> EsResult<Response> {
    let master = elected(srv);
    let all = members(srv);
    let stats = ask(srv, &all, Ask::Stats);
    let mut rows = Vec::new();
    for (n, s) in all.iter().zip(stats) {
        let heap = s.ok().and_then(|s| s["jvm"]["mem"]["heap_used_percent"].as_u64());
        rows.push(vec![
            n.id.clone(),
            n.host().to_string(),
            heap.map_or(String::new(), |h| h.to_string()),
            "0".into(),
            "0".into(),
            "0.00".into(),
            "0.00".into(),
            "0.00".into(),
            n.letters(),
            if Some(&n.id) == master.as_ref() { "*" } else { "-" }.into(),
            n.name.clone(),
        ]);
    }
    let mut cols = vec![
        "id",
        "ip",
        "heap.percent",
        "ram.percent",
        "cpu",
        "load_1m",
        "load_5m",
        "load_15m",
        "node.role",
        "master",
        "name",
    ];
    // (the identifier is shown when it is asked for)
    if req.param("h").is_none() && !req.flag("help") {
        cols.remove(0);
        rows.iter_mut().for_each(|r| drop(r.remove(0)));
    }
    table(req, &cols, rows)
}

/// The limits on memory of every node that answers: there is one for all requests together.
pub(crate) fn cat_breakers(srv: &Server, req: &Request, names: Option<&str>) -> EsResult<Response> {
    let all = members(srv);
    let stats = ask(srv, &all, Ask::Stats);
    let asked = |name: &str| names.is_none_or(|n| n.split(',').any(|p| crate::util::named(p, name)));
    let mut rows: Vec<Vec<Cell>> = Vec::new();
    for (n, s) in all.iter().zip(stats) {
        let Ok(s) = s else { continue };
        for (name, b) in s["breakers"].as_object().into_iter().flatten().filter(|b| asked(b.0)) {
            let bytes = |k: &str| b[k].as_u64().unwrap_or(0);
            let (limit, used) = (bytes("limit_size_in_bytes"), bytes("estimated_size_in_bytes"));
            rows.push(vec![
                n.id.clone().into(),
                n.name.clone().into(),
                name.clone().into(),
                size(limit),
                limit.to_string().into(),
                size(used),
                used.to_string().into(),
                b["tripped"].to_string().into(),
                b["overhead"].to_string().into(),
            ]);
        }
    }
    let mut cols = vec![
        "node_id",
        "node_name",
        "breaker",
        "limit",
        "limit_bytes",
        "estimated",
        "estimated_bytes",
        "tripped",
        "overhead",
    ];
    // (these are shown when they are asked for)
    if req.param("h").is_none() && !req.flag("help") {
        for c in [8, 6, 4, 1] {
            cols.remove(c);
            rows.iter_mut().for_each(|r| drop(r.remove(c)));
        }
    }
    table(req, &cols, rows)
}

pub(crate) fn cat_allocation(srv: &Server, req: &Request, nodes: Option<&str>) -> EsResult<Response> {
    let l = Layout::of(srv, None, true)?;
    let picked = pick(srv, &l.nodes, nodes);
    let described = ask(srv, picked.iter().copied(), Ask::Stats);
    let mut rows: Vec<Vec<Cell>> = Vec::new();
    for (n, stats) in picked.iter().zip(described) {
        let here = || l.copies().filter(|c| c.3.node == n.id);
        let bytes: u64 = here().filter_map(|c| c.2.numbers.as_ref()).map(|x| x.bytes).sum();
        let disk = stats.ok().and_then(|s| s[DISK].as_u64());
        rows.push(vec![
            here().count().to_string().into(),
            "0".into(),
            size(bytes),
            size(bytes),
            disk.map_or("".into(), size),
            "".into(),
            "".into(),
            "".into(),
            n.host().into(),
            n.host().into(),
            n.name.as_str().into(),
            n.letters().into(),
        ]);
    }
    let of = |s: &ShardOf| s.missing + usize::from(s.primary().is_none());
    let unassigned: usize = l.shards().map(|s| of(s.2)).sum();
    if unassigned > 0 && nodes.is_none() {
        let mut r = vec![Cell::from(""); 12];
        r[0] = unassigned.to_string().into();
        r[10] = "UNASSIGNED".into();
        rows.push(r);
    }
    let cols = [
        "shards",
        "shards.undesired",
        "disk.indices.forecast",
        "disk.indices",
        "disk.used",
        "disk.avail",
        "disk.total",
        "disk.percent",
        "host",
        "ip",
        "node",
        "node.role",
    ];
    table(req, &cols, rows)
}

pub(crate) fn cat_shards(srv: &Server, req: &Request, expr: Option<&str>) -> EsResult<Response> {
    let l = Layout::of(srv, expr, true)?;
    let mut rows: Vec<Vec<Cell>> = Vec::new();
    // (an index of an older version may ask for 2^31 replicas)
    let mut left = MAX_LISTED;
    for (i, sh, s) in l.shards() {
        let row = |kind: &str, state: &str, numbers: Option<&IndexNumbers>, node: Option<&Member>| -> Vec<Cell> {
            crate::memgov::made(512 + i.name.len(), "_cat/shards");
            vec![
                i.name.as_str().into(),
                sh.to_string().into(),
                kind.into(),
                state.into(),
                numbers.map_or("".into(), |x| x.docs.to_string().into()),
                numbers.map_or("".into(), |x| size(x.bytes)),
                numbers.map_or("".into(), |x| size(x.bytes)),
                node.map_or("".into(), |n| n.host().into()),
                node.map_or("".into(), |n| n.name.as_str().into()),
            ]
        };
        for c in &s.copies {
            let state = if c.started { "STARTED" } else { "INITIALIZING" };
            let numbers = s.numbers.as_ref().filter(|_| c.started);
            rows.push(row(if c.primary { "p" } else { "r" }, state, numbers, l.node(&c.node)));
        }
        if s.primary().is_none() {
            rows.push(row("p", "UNASSIGNED", None, None));
        }
        for _ in 0..list_some(&mut left, s.missing) {
            rows.push(row("r", "UNASSIGNED", None, None));
        }
    }
    let cols = [
        "index", "shard", "prirep", "state", "docs", "store", "dataset", "ip", "node",
    ];
    table(req, &cols, rows)
}

pub(crate) fn cat_recovery(srv: &Server, req: &Request, expr: Option<&str>) -> EsResult<Response> {
    let l = Layout::of(srv, expr, true)?;
    let mut rows: Vec<Vec<Cell>> = Vec::new();
    for (i, sh, s, c) in l.copies() {
        if c.started && req.flag("active_only") {
            continue;
        }
        let from = s.primary().filter(|_| !c.primary).and_then(|p| l.node(&p.node));
        let to = l.node(&c.node);
        let (bytes, files) = s.numbers.as_ref().map_or((0, 0), |n| (n.bytes, n.segments));
        rows.push(vec![
            i.name.as_str().into(),
            sh.to_string().into(),
            "0s".into(),
            if c.primary { "existing_store" } else { "peer" }.into(),
            if c.started { "done" } else { "index" }.into(),
            from.map_or("n/a".into(), |n| n.host().into()),
            from.map_or("n/a".into(), |n| n.name.as_str().into()),
            to.map_or("n/a".into(), |n| n.host().into()),
            to.map_or("n/a".into(), |n| n.name.as_str().into()),
            files.to_string().into(),
            size(bytes),
        ]);
    }
    let cols = [
        "index",
        "shard",
        "time",
        "type",
        "stage",
        "source_host",
        "source_node",
        "target_host",
        "target_node",
        "files_total",
        "bytes_total",
    ];
    table(req, &cols, rows)
}

/// `GET /_recovery`, `/{index}/_recovery`: a primary is opened from its store, a replica filled from the primary.
pub(crate) fn recovery(srv: &Server, req: &Request, expr: Option<&str>) -> EsResult<Response> {
    let l = Layout::of(srv, expr, true)?;
    let node = |id: &str| match l.node(id) {
        Some(n) => {
            json!({"id": n.id, "host": n.host(), "transport_address": n.addr, "ip": n.host(), "name": n.name})
        }
        None => json!({"id": id}),
    };
    let mut out = Map::new();
    for i in &l.indices {
        let mut shards = Vec::new();
        for (sh, s) in i.shards.iter().enumerate() {
            let (bytes, files) = s.numbers.as_ref().map_or((0, 0), |n| (n.bytes, n.segments));
            for c in &s.copies {
                if c.started && req.flag("active_only") {
                    continue;
                }
                let from = s.primary().filter(|_| !c.primary);
                crate::memgov::made(4 << 10, "_recovery");
                shards.push(json!({
                    "id": sh,
                    "type": if c.primary { "EXISTING_STORE" } else { "PEER" },
                    "stage": if c.started { "DONE" } else { "INDEX" },
                    "primary": c.primary,
                    "start_time_in_millis": STARTED.1 as u64, "stop_time_in_millis": STARTED.1 as u64,
                    "total_time_in_millis": 0,
                    "source": from.map_or_else(|| json!({"bootstrap_new_history_uuid": false}), |p| node(&p.node)),
                    "target": node(&c.node),
                    "index": {
                        "size": {"total_in_bytes": bytes, "reused_in_bytes": bytes, "recovered_in_bytes": 0, "percent": "100.0%"},
                        "files": {"total": files, "reused": files, "recovered": 0, "percent": "100.0%"},
                        "total_time_in_millis": 0, "source_throttle_time_in_millis": 0, "target_throttle_time_in_millis": 0
                    },
                    "translog": {"recovered": 0, "total": 0, "percent": "100.0%", "total_on_start": 0, "total_time_in_millis": 0},
                    "verify_index": {"check_index_time_in_millis": 0, "total_time_in_millis": 0}
                }));
            }
        }
        if !shards.is_empty() {
            out.insert(i.name.clone(), json!({ "shards": shards }));
        }
    }
    ok(J::Object(out))
}

/// `GET|POST /{index}/_search_shards`.
pub(crate) fn search_shards(srv: &Server, req: &Request, expr: Option<&str>) -> EsResult<Response> {
    let l = Layout::of(srv, expr, false)?;
    let routes = Server::search_routes(&srv.catalog(), expr.unwrap_or("_all"), req)?;
    let mut chosen: std::collections::HashMap<&str, Vec<u32>> = Default::default();
    for i in &l.indices {
        let index = srv.cat().indices.get(&i.name).cloned();
        if let Some(only) = index.map(|x| routes.shards(&x)).transpose()?.flatten() {
            chosen.insert(&i.name, only);
        }
    }
    let mut nodes = Map::new();
    let mut shards = Vec::new();
    for (i, sh, s) in l.shards() {
        if chosen.get(i.name.as_str()).is_some_and(|c| !c.contains(&(sh as u32))) {
            continue;
        }
        crate::memgov::made((1 + s.copies.len()) << 10, "_search_shards");
        let copies = s.copies.iter().map(|c| {
            if let Some(n) = l.node(&c.node).filter(|_| !nodes.contains_key(&c.node)) {
                nodes.insert(n.id.clone(), n.described(srv));
            }
            json!({
                "state": if c.started { "STARTED" } else { "INITIALIZING" }, "primary": c.primary, "node": c.node,
                "relocating_node": null, "shard": sh, "index": i.name, "allocation_id": {"id": c.id}
            })
        });
        shards.push(J::Array(copies.collect()));
    }
    let indices: Map<String, J> = l.indices.iter().map(|i| (i.name.clone(), json!({}))).collect();
    ok(json!({"nodes": nodes, "indices": indices, "shards": shards}))
}

/// `GET|POST /_cluster/allocation/explain`: the copy that the body names, or the first that no node has.
pub(crate) fn allocation_explain(srv: &Server, req: &Request) -> EsResult<Response> {
    let body = crate::api::body_json(req)?;
    let o = body.as_object().cloned().unwrap_or_default();
    for k in o.keys() {
        if !["index", "shard", "primary", "current_node"].contains(&k.as_str()) {
            return Err(EsError::new(
                400,
                "x_content_parse_exception",
                format!("[cluster/allocation/explain] unknown field [{k}]"),
            ));
        }
    }
    let refused = |what: &str| EsError::parsing(format!("[cluster/allocation/explain] failed to parse field [{what}]"));
    let number = |v: &J| v.as_u64().or_else(|| v.as_str()?.parse().ok());
    let index = o
        .get("index")
        .map(|v| v.as_str().ok_or_else(|| refused("index")))
        .transpose()?;
    let shard = o
        .get("shard")
        .map(|v| number(v).ok_or_else(|| refused("shard")))
        .transpose()?;
    let primary = o
        .get("primary")
        .map(|v| crate::sparse::boolean(v).ok_or_else(|| refused("primary")));
    let primary = primary.transpose()?;
    let node = |v: &'_ J| v.as_str().map(String::from).ok_or_else(|| refused("current_node"));
    let current = o.get("current_node").map(node).transpose()?;
    let current = current.as_deref();
    let l = Layout::of(srv, None, false)?;
    let found = if o.is_empty() {
        let first = |primary: bool| {
            let mut all = l.shards();
            all.find(|s| match primary {
                true => s.2.primary().is_none(),
                false => s.2.missing > 0,
            })
            .map(|s| (s, primary))
        };
        first(true).or_else(|| first(false)).ok_or_else(|| {
            EsError::illegal(
                "There are no unassigned shards in this cluster. Specify an assigned shard in the request body to explain its allocation.",
            )
        })?
    } else {
        let missing = [
            ("index", index.is_none()),
            ("shard", shard.is_none()),
            ("primary", primary.is_none()),
        ];
        let missing: Vec<&str> = missing.iter().filter(|m| m.1).map(|m| m.0).collect();
        let (Some(index), Some(shard), Some(primary)) = (index, shard, primary) else {
            let list = missing.iter().enumerate();
            let list: String = list
                .map(|(n, m)| format!("{}: {m} must be specified;", n + 1))
                .collect();
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                format!("Validation Failed: {list}"),
            ));
        };
        let i = l.indices.iter().find(|i| i.name == index);
        let i = i.ok_or_else(|| EsError::index_not_found(index))?;
        let s = i.shards.get(shard as usize);
        let s = s.ok_or_else(|| EsError::new(404, "shard_not_found_exception", "no such shard"))?;
        ((i, shard as usize, s), primary)
    };
    let ((i, sh, s), primary) = found;
    let brief = |n: &Member| json!({"id": n.id, "name": n.name, "transport_address": n.addr, "attributes": n.attributes(), "roles": n.roles()});
    let there = match current {
        Some(node) => {
            let n = l.nodes.iter().find(|n| n.id == node || n.name == node);
            let n = n.ok_or_else(|| EsError::illegal(format!("failed to resolve [{node}], no matching nodes")))?;
            s.copies.iter().find(|c| c.primary == primary && c.node == n.id)
        }
        // (one that no node has comes first)
        None if !primary && s.missing > 0 => None,
        None => s.copies.iter().find(|c| c.primary == primary),
    };
    if let Some((c, n)) = there.and_then(|c| Some((c, l.node(&c.node)?))) {
        return ok(json!({
            "index": i.name, "shard": sh, "primary": primary,
            "current_state": if c.started { "started" } else { "initializing" },
            "current_node": brief(n),
            "can_remain_on_current_node": "yes", "can_rebalance_cluster": "yes", "can_rebalance_to_other_node": "no",
            "rebalance_explanation": "This shard is in a well-balanced location and satisfies all allocation rules so it will remain on this node. Elasticsearch cannot improve the cluster balance by moving it to another node. If you expect this shard to be rebalanced to another node, find the other node in the node-by-node explanation and address the reasons which prevent Elasticsearch from rebalancing this shard there."
        }));
    }
    if current.is_some() || (!primary && s.missing == 0) {
        return Err(EsError::illegal(format!(
            "unable to find any shards to explain [ClusterAllocationExplainRequest[index={},shard={sh},primary?={primary}{},include_yes_decisions?=false,include_disk_info?=false] in the routing table",
            i.name,
            current.map_or(String::new(), |n| format!(",currentNode={n}")),
        )));
    }
    let mut free = false;
    let decisions = l.nodes.iter().filter(|n| n.data).map(|n| {
        let holds = s.copies.iter().find(|c| c.node == n.id);
        let decider = match holds {
            Some(c) => Some(("same_shard", format!(
                "a copy of this shard is already allocated to this node [[{}][{sh}], node[{}], [{}], s[{}], a[id={}]]",
                i.name, n.id, if c.primary { "P" } else { "R" }, if c.started { "STARTED" } else { "INITIALIZING" }, c.id
            ))),
            None if n.draining => Some(("node_shutdown", format!("node [{}] is preparing to be removed from the cluster", n.id))),
            None => None,
        };
        free |= decider.is_none();
        let mut d = json!({
            "node_id": n.id, "node_name": n.name, "transport_address": n.addr, "node_attributes": n.attributes(),
            "roles": n.roles(), "node_decision": if decider.is_some() { "no" } else { "yes" },
        });
        if let Some((name, why)) = decider {
            d["deciders"] = json!([{"decider": name, "decision": "NO", "explanation": why}]);
        }
        d
    });
    let decisions: Vec<J> = decisions.collect();
    // (a copy that is gone went while this node ran at the latest; one that never was is missing since the index is there)
    let at = match primary {
        true => crate::admin::started_ms(),
        false => {
            let cat = srv.cat();
            let made = cat
                .indices
                .get(&i.name)
                .and_then(|i| i.settings.read().ok()?.creation.parse().ok());
            made.unwrap_or_else(crate::admin::started_ms)
        }
    };
    let at = crate::util_fmt::date_string(at);
    let (can, why) = match (primary, free) {
        (true, _) => ("no_valid_shard_copy", "Elasticsearch can't allocate this shard because all the copies of its data in the cluster are stale or corrupt. Elasticsearch will allocate this shard when a node containing a good copy of its data joins the cluster. If no such node is available, restore this index from a recent snapshot."),
        (_, true) => ("yes", "Elasticsearch can allocate the shard."),
        _ => ("no", "Elasticsearch isn't allowed to allocate this shard to any of the nodes in the cluster. Choose a node to which you expect this shard to be allocated, find this node in the node-by-node explanation, and address the reasons which prevent Elasticsearch from allocating this shard there."),
    };
    ok(json!({
        "index": i.name, "shard": sh, "primary": primary, "current_state": "unassigned",
        "unassigned_info": {"reason": if primary { "NODE_LEFT" } else { "INDEX_CREATED" }, "at": at, "last_allocation_status": "no_attempt"},
        "can_allocate": can, "allocate_explanation": why,
        "node_allocation_decisions": decisions
    }))
}

// ---------------------------------------------------------------------------------------------------------
// _nodes

/// What a node tells about itself.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Ask {
    Info,
    Stats,
    Health,
}

/// (between the nodes only: the bytes of the data directory, for `_cat/allocation`)
const DISK: &str = "_disk";

/// The answer of this node to another one.
pub(crate) fn tell(srv: &Server, what: Ask) -> J {
    match what {
        Ask::Info => crate::admin::node_info(srv),
        Ask::Health => crate::health::tell(srv),
        Ask::Stats => {
            let mut s = crate::admin::node_stats(srv);
            s[DISK] = json!(crate::obs::disk_used());
            s
        }
    }
}

/// What all nodes tell of themselves; one that does not answer is left out.
pub(crate) fn stats_of_all(srv: &Server) -> Vec<J> {
    let all = members(srv);
    ask(srv, &all, Ask::Stats).into_iter().flatten().collect()
}

/// Asks these nodes, all at once.
pub(crate) fn ask<'a>(srv: &Server, nodes: impl IntoIterator<Item = &'a Member>, what: Ask) -> Vec<EsResult<J>> {
    let Some(n) = srv.node.get() else {
        return nodes.into_iter().map(|_| Ok(tell(srv, what))).collect();
    };
    let path = match what {
        Ask::Info => "/_internal/node/info",
        Ask::Stats => "/_internal/node/stats",
        Ask::Health => "/_internal/node/health",
    };
    rdb_common::thread::scope(|sc| {
        let hs: Vec<_> = nodes
            .into_iter()
            .map(|m| {
                sc.spawn(crate::memgov::along(move || match m.id == n.conf.id {
                    true => Ok(tell(srv, what)),
                    false => crate::cluster::ask_node(n, &m.addr, path),
                }))
            })
            .collect();
        let lost = || EsError::new(503, "failed_node_exception", "the node was not asked");
        hs.into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|p| Err(crate::memgov::raised(p).unwrap_or_else(|_| lost())))
            })
            .collect()
    })
}

/// The nodes a list of names stands for: `_all`, `_local`, `_master`, `role:true`, `role:false`, identifiers, and patterns
/// of names, addresses and `attribute:value`.
pub(crate) fn pick<'a>(srv: &Server, all: &'a [Member], expr: Option<&str>) -> Vec<&'a Member> {
    let Some(expr) = expr else { return all.iter().collect() };
    let mut master = None;
    // (`None`: no role of that name)
    let role = |n: &Member, role: &str| match role {
        "coordinating_only" => Some(n.roles().is_empty()),
        "master" | "data" | "ingest" | "transform" | "remote_cluster_client" | "ml" | "voting_only" => {
            Some(n.roles().contains(&role))
        }
        _ => None,
    };
    let mut is = |n: &Member, x: &str| match x {
        "_all" => true,
        "_local" => n.id == crate::obs::node_id(),
        "_master" => *master.get_or_insert_with(|| elected(srv)) == Some(n.id.clone()),
        _ => match x.split_once(':') {
            Some(("zone", v)) => crate::util::named(v, &n.zone),
            _ => n.id == x || [&n.name, n.host(), &n.addr].iter().any(|v| crate::util::named(x, v)),
        },
    };
    // (one part after another: a role that is `false` takes away from those before it)
    let mut picked = vec![false; all.len()];
    for x in expr.split(',') {
        for (n, picked) in all.iter().zip(&mut picked) {
            let of_role = x
                .split_once(':')
                .and_then(|(r, v)| Some((role(n, r)?, v.parse::<bool>().ok()?)));
            match of_role {
                Some((has, wanted)) if has => *picked = wanted,
                Some(_) => {}
                None => *picked |= is(n, x),
            }
        }
    }
    all.iter().zip(picked).filter(|(_, p)| *p).map(|(n, _)| n).collect()
}

/// The parts of an answer by the names of metrics; the others are told always.
const INFO: [&str; 12] = [
    "remote_cluster_server",
    "settings",
    "os",
    "process",
    "jvm",
    "thread_pool",
    "transport",
    "http",
    "plugins",
    "ingest",
    "aggregations",
    "indices",
];
const STATS: [&str; 17] = [
    "repositories",
    "allocations",
    "indices",
    "os",
    "process",
    "jvm",
    "thread_pool",
    "fs",
    "transport",
    "http",
    "breaker",
    "script",
    "discovery",
    "ingest",
    "adaptive_selection",
    "script_cache",
    "indexing_pressure",
];

/// `GET /_nodes[/{nodes}][/{metrics}]`, `/_nodes[/{nodes}]/stats[/{metrics}[/...]]`.
pub(crate) fn nodes(srv: &Server, req: &Request, parts: &[&str]) -> EsResult<Response> {
    if let [x @ ("hot_threads" | "usage")] | [_, x @ ("hot_threads" | "usage"), ..] = parts {
        return Err(EsError::unsupported(format!("[_nodes/{x}]")));
    }
    let metrics_only = |x: &str| x.split(',').all(|m| m == "_all" || INFO.contains(&m));
    let (what, nodes, metrics) = match parts {
        ["stats", rest @ ..] => (Ask::Stats, None, rest.first().copied()),
        [nodes, "stats", rest @ ..] => (Ask::Stats, Some(*nodes), rest.first().copied()),
        [] => (Ask::Info, None, None),
        [m] if *m != "_all" && metrics_only(m) => (Ask::Info, None, Some(*m)),
        [nodes, rest @ ..] => (Ask::Info, Some(*nodes), rest.first().copied()),
    };
    let known: &[&str] = if what == Ask::Info { &INFO } else { &STATS };
    let metrics: Option<Vec<&str>> = metrics
        .map(|m| m.split(',').collect::<Vec<_>>())
        .filter(|m| !m.contains(&"_all"));
    if let (Ask::Stats, Some(m)) = (what, &metrics) {
        if let Some(bad) = m.iter().find(|m| !known.contains(m)) {
            return Err(EsError::illegal(format!(
                "request [{}] contains unrecognized metric: [{bad}]",
                req.path
            )));
        }
    }
    let all = members(srv);
    let picked = pick(srv, &all, nodes);
    let (mut out, mut failures) = (Map::new(), Vec::new());
    for (n, told) in picked.iter().zip(ask(srv, picked.iter().copied(), what)) {
        let mut told = match told {
            Ok(J::Object(o)) => o,
            Ok(_) => continue,
            Err(e) => {
                failures.push(json!({
                    "type": "failed_node_exception", "reason": format!("Failed node [{}]", n.id), "node_id": n.id,
                    "caused_by": {"type": e.typ, "reason": e.reason}
                }));
                continue;
            }
        };
        told.remove(DISK);
        if let Some(m) = &metrics {
            told.retain(|k, _| {
                let name = match k.as_str() {
                    "breakers" => "breaker",
                    "modules" => "plugins",
                    k => k,
                };
                !known.contains(&name) || m.contains(&name)
            });
        }
        told.insert("name".into(), json!(n.name));
        told.insert("transport_address".into(), json!(n.addr));
        told.insert("host".into(), json!(n.host()));
        let ip = if what == Ask::Info { n.host() } else { &n.addr };
        told.insert("ip".into(), json!(ip));
        told.insert("roles".into(), json!(n.roles()));
        told.insert("attributes".into(), n.attributes());
        if let Some(s) = told.get_mut("settings").filter(|_| !req.flag("flat_settings")) {
            *s = crate::admin::nest(s);
        }
        out.insert(n.id.clone(), J::Object(told));
    }
    let mut head = json!({"total": picked.len(), "successful": out.len(), "failed": failures.len()});
    if !failures.is_empty() {
        head["failures"] = J::Array(failures);
    }
    ok(json!({"_nodes": head, "cluster_name": srv.conf.cluster_name, "nodes": out}))
}
