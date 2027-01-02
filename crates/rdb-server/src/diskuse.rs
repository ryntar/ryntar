//! Where the bytes of an index are and what is read of it: `POST /{index}/_disk_usage`, `GET /{index}/_field_usage_stats`
//! and `GET /_shard_stores`.
//!
//! The parts of `_disk_usage` are those of the files of this storage format, under the names Elasticsearch has for what
//! they do: the blocks and the dictionary of a column are doc values; its postings, the index of its values where these are
//! strings and the terms of a text field are an inverted index; the index of its values where these are numbers, and that
//! of points, are points. Every byte on the disk is told of: what is of no single field (headers, directories, the room
//! between the members of a pack, the manifest) is with the stored fields of `_source`. So the fields come to the size of
//! the index, and that is the one `_stats` has.
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::{Index, Seg};
use crate::layout::{CopyOf, Layout};
use crate::usage::Counts;
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;

/// The parts of a field on the disk, in the order Elasticsearch gives them.
const PARTS: [&str; 8] = [
    "inverted_index",
    "stored_fields",
    "doc_values",
    "points",
    "norms",
    "term_vectors",
    "knn_vectors",
    "bloom_filter",
];
const INVERTED: usize = 0;
const STORED: usize = 1;
const DOC_VALUES: usize = 2;
const POINTS: usize = 3;
const NORMS: usize = 4;
const VECTORS: usize = 6;
const BLOOM: usize = 7;

type Sizes = [u64; PARTS.len()];

/// The fields of the columns of a mapping.
struct Owners {
    of: HashMap<u32, (String, bool)>,
}

impl Owners {
    fn new(m: &crate::mapping::Mapping) -> Owners {
        let mut of = HashMap::new();
        // (an alias has the column of its target)
        for f in m.fields.values().filter(|f| f.alias_of.is_none()) {
            crate::util::paced(1);
            let name = match f.hidden {
                true => Self::shown(m, &f.path),
                false => f.path.clone(),
            };
            for c in 0..crate::mapping::Mapping::cols_for(&f.ty) {
                of.insert(f.col + c, (name.clone(), f.hidden));
            }
        }
        Owners { of }
    }

    /// The field of the mapping that an internal one belongs to: of a flattened field it is where its keys are.
    fn shown(m: &crate::mapping::Mapping, path: &str) -> String {
        let ends = path.rmatch_indices(['.', '#']).map(|(at, _)| &path[..at]);
        let mut known = ends.filter_map(|p| m.fields.get(p)).filter(|f| !f.hidden);
        match known.next() {
            Some(f) if f.declared.as_deref() == Some("flattened") => format!("{}._keyed", f.path),
            Some(f) => f.path.clone(),
            None => path.to_string(),
        }
    }

    fn name(&self, col: u32) -> Option<&str> {
        self.of.get(&col).map(|o| o.0.as_str())
    }
}

/// The sizes of the fields of one shard.
struct Found<'a> {
    owners: &'a Owners,
    fields: BTreeMap<String, Sizes>,
}

impl Found<'_> {
    fn add(&mut self, field: &str, part: usize, bytes: u64) {
        if bytes == 0 {
            return;
        }
        match self.fields.get_mut(field) {
            Some(s) => s[part] += bytes,
            None => {
                let mut s = Sizes::default();
                s[part] = bytes;
                self.fields.insert(field.into(), s);
            }
        }
    }

    fn column(&mut self, col: u32, part: usize, bytes: u64) {
        let owners = self.owners;
        // (a column of no field is told of with what is left)
        if let Some(name) = owners.name(col) {
            self.add(name, part, bytes);
        }
    }

    fn all(&self) -> u64 {
        self.fields.values().flatten().sum()
    }

    /// The files of a segment, or of one of its tables of nested objects.
    fn segment(&mut self, seg: &Seg) -> EsResult<()> {
        crate::util::in_time();
        for col in seg.reader.column_ids() {
            crate::util::paced(64);
            let Some(s) = seg.reader.column_sizes(col)? else {
                continue;
            };
            self.column(col, DOC_VALUES, s.values);
            self.column(col, INVERTED, s.inverted);
            self.column(col, BLOOM, s.bloom);
        }
        for suffix in seg.own_suffixes()? {
            crate::util::paced(64);
            let size = || {
                seg.storage()
                    .size(&format!("{}.{suffix}", seg.base))
                    .map_err(EsError::from)
            };
            let own = suffix.strip_prefix(seg.suffix("").as_str()).unwrap_or(&suffix);
            let col = |lead: &str, tail: &str| own.strip_prefix(lead)?.strip_suffix(tail)?.parse::<u32>().ok();
            match own {
                "src" => self.add("_source", STORED, size()?),
                "meta" => {
                    for (field, bytes) in seg.shapes_bytes() {
                        self.add(&field, DOC_VALUES, bytes);
                    }
                    self.add(
                        "_routing",
                        STORED,
                        seg.routing.values().map(|r| r.len() as u64 + 12).sum(),
                    );
                }
                "ids" => {
                    if let Some([ids, lookup, versions, numbers]) = seg.idt.sizes()? {
                        self.add("_id", STORED, ids);
                        self.add("_id", INVERTED, lookup);
                        self.add("_version", DOC_VALUES, versions);
                        self.add("_seq_no", DOC_VALUES, numbers);
                    }
                }
                "vgr" => {
                    for (c, bytes) in crate::vectors::graph_sizes(&**seg.storage(), &seg.vec_base())? {
                        self.column(c, VECTORS, bytes);
                    }
                }
                _ => {
                    if let Some(c) = col("tx", "c") {
                        let path = format!("{}.{suffix}", seg.base);
                        if let Some(t) = crate::textfmt::TextFile::open(&**seg.storage(), &path)? {
                            let (terms, norms) = t.sizes();
                            self.column(c, INVERTED, terms);
                            self.column(c, NORMS, norms);
                        }
                    } else if let Some(c) = col("vx", "") {
                        let strings = seg.reader.column_type(c) == Some(rdb_format::ColType::Keyword);
                        self.column(c, if strings { INVERTED } else { POINTS }, size()?);
                    } else if let Some(c) = col("gx", "") {
                        self.column(c, POINTS, size()?);
                    } else if let Some(c) = col("mv", "") {
                        self.column(c, DOC_VALUES, size()?);
                    }
                }
            }
        }
        for d in &seg.vectors {
            self.column(d.col, VECTORS, d.len);
        }
        for t in &seg.nested {
            // (where the objects belong, in the meta file)
            self.add("_nested_path", INVERTED, t.dir.bytes());
            self.segment(&t.seg)?;
        }
        Ok(())
    }
}

/// The bytes of a shard on this node: `{"store", "fields": {name: [..]}}`.
fn sizes_here(i: &Index, shard: u32) -> EsResult<J> {
    let snap = i.shards[shard as usize].snapshot();
    let owners = Owners::new(&i.mapping());
    let mut f = Found {
        owners: &owners,
        fields: BTreeMap::new(),
    };
    for st in &snap.segs {
        f.segment(&st.seg)?;
    }
    let store = i.shard_store_bytes(shard, &snap);
    let rest = store.saturating_sub(f.all());
    f.add("_source", STORED, rest);
    Ok(json!({"store": store, "fields": f.fields}))
}

/// What was read of a shard on this node: `{"since", "fields": {name: counts}}`.
fn reads_here(i: &Index, shard: u32) -> EsResult<J> {
    let (since, all) = i.shards[shard as usize].usage.counts();
    let owners = Owners::new(&i.mapping());
    let mut fields: BTreeMap<String, Counts> = BTreeMap::new();
    for (col, n) in all {
        let (name, several) = match col {
            crate::usage::ID => ("_id", false),
            crate::usage::SOURCE => ("_source", false),
            crate::usage::ROUTING => ("_routing", false),
            _ => match owners.of.get(&col) {
                Some((name, hidden)) => (name.as_str(), *hidden),
                None => continue,
            },
        };
        match fields.get_mut(name) {
            // (the columns of one field are read together, the keys of a flattened one by searches of their own)
            Some(s) if several => s.add(&n),
            Some(s) => s.or(&n),
            None => {
                fields.insert(name.into(), n);
            }
        }
    }
    Ok(json!({"since": since, "fields": fields}))
}

/// What a node is asked about a copy it has.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum About {
    Sizes,
    Reads,
}

impl About {
    pub(crate) fn name(self) -> &'static str {
        match self {
            About::Sizes => "sizes",
            About::Reads => "reads",
        }
    }

    pub(crate) fn named(name: &str) -> EsResult<About> {
        let all = [About::Sizes, About::Reads].into_iter();
        let unknown = || EsError::illegal(format!("nothing is known of [{name}]"));
        all.into_iter().find(|a| a.name() == name).ok_or_else(unknown)
    }

    /// The answer of this node about a shard that it has.
    pub(crate) fn here(self, i: &Index, shard: u32) -> EsResult<J> {
        if shard as usize >= i.shards.len() {
            let what = format!("[{}][{shard}]", i.name);
            return Err(EsError::new(404, "shard_not_found_exception", what));
        }
        match self {
            About::Sizes => sizes_here(i, shard),
            About::Reads => reads_here(i, shard),
        }
    }
}

/// A copy, and what its node told.
type Told<'a> = (&'a crate::layout::IndexOf, usize, &'a CopyOf, Result<J, J>);

/// Asks the nodes of these copies, each once.
fn ask<'a>(
    srv: &crate::api::Server,
    about: About,
    copies: Vec<(&'a crate::layout::IndexOf, usize, &'a CopyOf)>,
) -> Vec<Told<'a>> {
    let uuid = |name: &str| srv.cat().indices.get(name).cloned();
    let told = match srv.node.get() {
        Some(n) => {
            let asked = copies.iter().map(|(i, sh, c)| {
                let uuid = uuid(&i.name).map_or(String::new(), |x| x.uuid.clone());
                (c.node.clone(), uuid, *sh as u32)
            });
            crate::cluster::about_copies(n, about, &asked.collect::<Vec<_>>())
        }
        None => {
            let one = |(i, sh, _): &(&crate::layout::IndexOf, usize, &CopyOf)| {
                let gone = || EsError::new(404, "index_not_found_exception", format!("no such index [{}]", i.name));
                let x = uuid(&i.name).ok_or_else(gone).and_then(|x| about.here(&x, *sh as u32));
                x.map_err(|e| J::Object(e.cause()))
            };
            copies.iter().map(one).collect()
        }
    };
    let all = copies.into_iter().zip(told);
    all.map(|((i, sh, c), t)| (i, sh, c, t)).collect()
}

/// The `_shards` of an answer that `lost` shards have no part in.
fn header(total: usize, failed: Vec<J>) -> J {
    let mut out = json!({"total": total, "successful": total - failed.len().min(total), "failed": 0});
    crate::admin::add_failures(&mut out, failed);
    out
}

fn failure(index: &str, shard: usize, node: &str, why: J) -> J {
    json!({"shard": shard, "index": index, "node": node, "status": "INTERNAL_SERVER_ERROR", "reason": why})
}

fn sizes_json(s: &Sizes) -> J {
    let mut out = Map::new();
    let mut put = |name: &str, n: u64| {
        let shown = crate::snapshot::human_bytes(n);
        // (the bytes of `inverted_index` are inside it)
        if name == PARTS[INVERTED] {
            out.insert(name.into(), json!({"total": shown, "total_in_bytes": n}));
        } else {
            out.insert(name.into(), shown.into());
            out.insert(format!("{name}_in_bytes"), n.into());
        }
    };
    put("total", s.iter().sum());
    PARTS.iter().zip(s).for_each(|(name, n)| put(name, *n));
    J::Object(out)
}

/// `POST /{index}/_disk_usage`: the sizes of one copy of each shard.
pub(crate) fn disk_usage(srv: &crate::api::Server, req: &Request, expr: &str) -> EsResult<Response> {
    let asked = req.param("run_expensive_tasks") != Some("");
    if !asked || !crate::snapshot::param_bool(req, "run_expensive_tasks", false)? {
        return Err(EsError::illegal(
            "analyzing the disk usage of an index is expensive and resource-intensive, the parameter \
             [run_expensive_tasks] must be set to [true] in order for the task to be performed.",
        ));
    }
    let flush = crate::snapshot::param_bool(req, "flush", true)?;
    known(req, &["run_expensive_tasks", "flush"])?;
    // (an index that is away and may be ignored is none, too)
    if srv.cat().resolve(expr, true)?.is_empty() && !crate::ixopts::now().allow_no_indices {
        return Err(EsError::index_not_found(expr));
    }
    if flush {
        srv.publish_all(expr)?;
    }
    let l = Layout::of(srv, Some(expr), false)?;
    let mut copies = Vec::new();
    let (mut total, mut failed) = (0, Vec::new());
    for i in &l.indices {
        for (sh, s) in i.shards.iter().enumerate() {
            total += 1;
            let started = s.copies.iter().filter(|c| c.started);
            match started.max_by_key(|c| c.primary) {
                Some(c) => copies.push((i, sh, c)),
                None => {
                    let why = json!({"type": "no_shard_available_action_exception", "reason": null,
                        "index": i.name, "shard": sh.to_string()});
                    failed.push(failure(&i.name, sh, "", why));
                }
            }
        }
    }
    let mut of: BTreeMap<String, (u64, BTreeMap<String, Sizes>)> = BTreeMap::new();
    for (i, sh, c, told) in ask(srv, About::Sizes, copies) {
        let told = match told {
            Ok(t) => t,
            Err(why) => {
                failed.push(failure(&i.name, sh, &c.node, why));
                continue;
            }
        };
        if !of.contains_key(&i.name) {
            of.insert(i.name.clone(), Default::default());
        }
        let Some((store, fields)) = of.get_mut(&i.name) else {
            continue;
        };
        *store += told["store"].as_u64().unwrap_or(0);
        for (name, s) in told["fields"].as_object().into_iter().flatten() {
            crate::util::paced(1);
            let s: Sizes = serde_json::from_value(s.clone()).unwrap_or_default();
            match fields.get_mut(name) {
                Some(all) => all.iter_mut().zip(s).for_each(|(a, b)| *a += b),
                None => {
                    crate::memgov::made(1 << 10, "_disk_usage");
                    fields.insert(name.clone(), s);
                }
            }
        }
    }
    let mut out = Map::new();
    out.insert("_shards".into(), header(total, failed));
    for (name, (store, fields)) in &of {
        let mut all = Sizes::default();
        let each = |s: &Sizes| all.iter_mut().zip(s).for_each(|(a, b)| *a += b);
        fields.values().for_each(each);
        let fields: Map<String, J> = fields.iter().map(|(f, s)| (f.clone(), sizes_json(s))).collect();
        out.insert(
            name.clone(),
            json!({
                "store_size": crate::snapshot::human_bytes(*store), "store_size_in_bytes": store,
                "all_fields": sizes_json(&all), "fields": fields
            }),
        );
    }
    crate::api::ok(J::Object(out))
}

/// `GET /{index}/_field_usage_stats`: of every copy.
pub(crate) fn field_usage(srv: &crate::api::Server, req: &Request, expr: &str) -> EsResult<Response> {
    known(req, &["fields"])?;
    let wanted: Vec<&str> = match req.param("fields") {
        None | Some("") => vec!["*"],
        Some(f) => f.split(',').map(str::trim).collect(),
    };
    let wanted = |name: &str| wanted.iter().any(|p| crate::util::wildcard(p, name));
    let l = Layout::of(srv, Some(expr), false)?;
    let mut copies = Vec::new();
    for i in &l.indices {
        for (sh, s) in i.shards.iter().enumerate() {
            copies.extend(s.copies.iter().filter(|c| c.started).map(|c| (i, sh, c)));
        }
    }
    let total = copies.len();
    let (mut failed, mut out) = (Vec::new(), Map::new());
    out.insert("_shards".into(), J::Null);
    let told = ask(srv, About::Reads, copies);
    let mut told = told.into_iter().peekable();
    while let Some((i, ..)) = told.peek() {
        let i = *i;
        let mut shards = Vec::new();
        while let Some((_, sh, c, t)) = told.next_if(|t| std::ptr::eq(t.0, i)) {
            let t = match t {
                Ok(t) => t,
                Err(why) => {
                    failed.push(failure(&i.name, sh, &c.node, why));
                    continue;
                }
            };
            let (mut all, mut fields) = (Counts::default(), Map::new());
            for (name, n) in t["fields"].as_object().into_iter().flatten().filter(|f| wanted(f.0)) {
                let n: Counts = serde_json::from_value(n.clone()).unwrap_or_default();
                crate::memgov::made(1 << 10, "_field_usage_stats");
                all.add(&n);
                fields.insert(name.clone(), n.json());
            }
            shards.push(json!({
                "tracking_id": c.id, "tracking_started_at_millis": t["since"],
                "routing": {"state": "STARTED", "primary": c.primary, "node": c.node, "relocating_node": null},
                "stats": {"all_fields": all.json(), "fields": fields}
            }));
        }
        out.insert(i.name.clone(), json!({ "shards": shards }));
    }
    out.insert("_shards".into(), header(total, failed));
    crate::api::ok(J::Object(out))
}

/// `GET /_shard_stores`, `/{index}/_shard_stores`: the nodes that have a copy of the shards in these states.
pub(crate) fn shard_stores(srv: &crate::api::Server, req: &Request, expr: Option<&str>) -> EsResult<Response> {
    known(req, &["status"])?;
    let (mut green, mut yellow, mut red) = (false, false, false);
    let given = req.param("status").filter(|s| !s.is_empty()).unwrap_or("yellow,red");
    for s in given.split(',') {
        match s.trim().to_lowercase().as_str() {
            "green" => green = true,
            "yellow" => yellow = true,
            "red" => red = true,
            // (what comes after it is not looked at)
            "all" => {
                (green, yellow, red) = (true, true, true);
                break;
            }
            _ => {
                return Err(EsError::illegal(format!("unknown cluster health status [{s}]")));
            }
        }
    }
    let l = Layout::of(srv, Some(expr.unwrap_or("_all")), false)?;
    let mut indices = Map::new();
    for i in &l.indices {
        let mut shards = Map::new();
        for (sh, s) in i.shards.iter().enumerate() {
            let primary = s.copies.iter().any(|c| c.primary && c.started);
            let whole = s.missing == 0 && s.copies.iter().all(|c| c.started);
            let asked = match (primary, whole) {
                (false, _) => red,
                (_, false) => yellow,
                _ => green,
            };
            if !asked {
                continue;
            }
            // (a copy that is not filled yet has nothing that could be used)
            let stores = s.copies.iter().filter(|c| c.started).filter_map(|c| {
                crate::memgov::made(1 << 10, "_shard_stores");
                let n = l.nodes.iter().find(|n| n.id == c.node)?;
                let mut store = Map::new();
                store.insert(n.id.clone(), n.described(srv));
                store.insert("allocation_id".into(), c.id.as_str().into());
                store.insert(
                    "allocation".into(),
                    if c.primary { "primary" } else { "replica" }.into(),
                );
                Some(J::Object(store))
            });
            shards.insert(sh.to_string(), json!({"stores": stores.collect::<Vec<_>>()}));
        }
        if !shards.is_empty() {
            indices.insert(i.name.clone(), json!({ "shards": shards }));
        }
    }
    crate::api::ok(json!({ "indices": indices }))
}

/// Refuses a parameter that is neither one of these nor one that every request with names of indices takes.
pub(crate) fn known(req: &Request, own: &[&str]) -> EsResult<()> {
    const ALWAYS: [&str; 5] = [
        "ignore_unavailable",
        "allow_no_indices",
        "expand_wildcards",
        "master_timeout",
        "timeout",
    ];
    let common = crate::params::COMMON;
    crate::params::only(req, |k| own.contains(&k) || ALWAYS.contains(&k) || common.contains(&k))
}

impl crate::api::Server {
    /// Writes out what the indices have not in segments yet, as `_flush` does.
    pub(crate) fn publish_all(&self, expr: &str) -> EsResult<()> {
        match self.node.get() {
            Some(n) => crate::cluster::refresh(n, expr).map(|_| ()),
            None => self.refresh(Some(&expr)).map(|_| ()),
        }
    }
}
