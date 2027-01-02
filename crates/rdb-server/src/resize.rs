//! `_clone`, `_shrink` and `_split`: a new index of the segments another one has.
//!
//! The files are copied, never shared: nothing that happens to one of the two indices can reach the other. A copy goes
//! the way of a restore ([`crate::snaprestore`]): under the uuid of an index that nobody sees, every file with its size
//! and CRC-32 compared, and the index is there in one step once all of it is. What a process that died left is removed
//! as what it left of a restore.
//!
//! A document lives on shard `hash % shards`. So shard `t` of a split has the documents of source shard `t % source`
//! that belong there (the others are deleted rows of its copy), and shard `t` of a shrink has the segments of the source
//! shards `t`, `t + target`, `t + 2 * target`, ... as they are.
use crate::api::{body_json, ok, Server};
use crate::btree::BTreeMap;
use crate::cluster::{settings_for, IndexMeta, Node, Routing};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::{AliasMeta, Index, SegFile};
use crate::mapping::{flatten_settings, Mapping, Settings};
use crate::snaprepo::validate_seg_file;
use crate::snaprestore::{self as restore, Job, Origin, Plan, Reserved, RestoreIndex};
use crate::snapshot::{has_primary, in_background, open_local, Pins};
use crate::util;
use rdb_common::sync::Arc;
use roaring::RoaringBitmap;
use serde_json::{json, Map, Value as J};
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Kind {
    Clone,
    Shrink,
    Split,
}

const SHARDS: &str = "index.number_of_shards";
const ROUTING_SHARDS: &str = "index.number_of_routing_shards";
const REPLICAS: &str = "index.number_of_replicas";
/// Most documents of a shard, as in Lucene.
const MAX_DOCS: u64 = i32::MAX as u64 - 128;
/// Where a node of a cluster keeps the ids of the segments it splits, as long as it reads them.
const SCRATCH: &str = "resizing";

fn invalid(why: &str) -> EsError {
    EsError::new(
        400,
        "action_request_validation_exception",
        format!("Validation Failed: 1: {why};"),
    )
}

fn state(why: String) -> EsError {
    EsError::new(500, "illegal_state_exception", why)
}

/// What the body of a request asks for.
pub(crate) struct Asked {
    /// by their full names; null: what the source has is not taken over
    settings: BTreeMap<String, J>,
    aliases: Vec<(String, AliasMeta)>,
    /// `max_primary_shard_size` in bytes
    largest: Option<u64>,
}

impl Asked {
    /// As a request would ask for it.
    pub(crate) fn of_settings(settings: BTreeMap<String, J>) -> Asked {
        Asked {
            settings,
            aliases: Vec::new(),
            largest: None,
        }
    }

    fn read(req: &Request) -> EsResult<Asked> {
        let body = body_json(req)?;
        // (the column of a field, or of its value)
        let text = String::from_utf8_lossy(&req.body);
        let key = |k: &str| text.find(&format!("\"{k}\"")).unwrap_or(0);
        let value = |k: &str| {
            let from = key(k) + k.len() + 2;
            let rest = &text.as_bytes()[from.min(text.len())..];
            from + rest
                .iter()
                .take_while(|b| **b == b':' || b.is_ascii_whitespace())
                .count()
        };
        let bad = |at: usize, why: String| Err(EsError::x_content(format!("[1:{}] [resize_request] {why}", at + 1)));
        let token = |v: &J| match v {
            J::Null => "VALUE_NULL",
            J::Bool(_) => "VALUE_BOOLEAN",
            J::Number(_) => "VALUE_NUMBER",
            J::String(_) => "VALUE_STRING",
            J::Array(_) => "START_ARRAY",
            J::Object(_) => "START_OBJECT",
        };
        let empty = Map::new();
        let o = match &body {
            J::Null => &empty,
            J::Object(o) => o,
            v => return bad(0, format!("Expected START_OBJECT but was: {}", token(v))),
        };
        let (mut aliases, mut largest) = (Vec::new(), None);
        for (k, v) in o {
            match (k.as_str(), v) {
                ("settings", J::Object(_)) => {}
                ("aliases", J::Object(all)) => {
                    for (a, def) in all {
                        aliases.push((
                            a.clone(),
                            read_alias(a, def).map_err(|e| {
                                let mut out = EsError::x_content(format!(
                                    "[1:{}] [resize_request] failed to parse field [aliases]",
                                    value(k) + 1
                                ));
                                out.extra.push(("caused_by".into(), J::Object(e.cause())));
                                out
                            })?,
                        ));
                    }
                }
                ("max_primary_shard_size", J::String(s)) => {
                    largest = Some(crate::datastream::byte_size(s).ok_or_else(|| {
                        let e = EsError::new(400, "parse_exception", format!("failed to parse setting [max_primary_shard_size] with value [{s}] as a size in bytes: unit is missing or unrecognized"));
                        let mut out = EsError::x_content(format!(
                            "[1:{}] [resize_request] failed to parse field [max_primary_shard_size]",
                            value(k) + 1
                        ));
                        out.extra.push(("caused_by".into(), J::Object(e.cause())));
                        out
                    })?);
                }
                ("settings" | "aliases" | "max_primary_shard_size", v) => {
                    return bad(value(k), format!("{k} doesn't support values of type: {}", token(v)))
                }
                _ => return bad(key(k), format!("unknown field [{k}]")),
            }
        }
        let mut settings = BTreeMap::new();
        flatten_settings("", body.get("settings").unwrap_or(&J::Null), &mut settings);
        Ok(Asked {
            settings,
            aliases,
            largest,
        })
    }

    fn number(&self, name: &str) -> EsResult<Option<u32>> {
        let Some(v) = self.settings.get(name).filter(|v| !v.is_null()) else {
            return Ok(None);
        };
        let text = crate::mapping::json_word(v);
        let n: i64 = text
            .trim()
            .parse()
            .map_err(|_| EsError::illegal(format!("Failed to parse value [{text}] for setting [{name}]")))?;
        match n {
            n if n < 1 => Err(EsError::illegal(format!(
                "Failed to parse value [{text}] for setting [{name}] must be >= 1"
            ))),
            n if name == SHARDS && n > 1024 => Err(EsError::illegal(format!(
                "Failed to parse value [{text}] for setting [{name}] must be <= 1024"
            ))),
            n => Ok(Some(n.min(i32::MAX as i64) as u32)),
        }
    }
}

fn read_alias(name: &str, def: &J) -> EsResult<AliasMeta> {
    const KNOWN: [&str; 6] = [
        "filter",
        "routing",
        "index_routing",
        "search_routing",
        "is_write_index",
        "is_hidden",
    ];
    let o = def
        .as_object()
        .ok_or_else(|| EsError::illegal(format!("alias [{name}] must be an object")))?;
    if let Some(k) = o.keys().find(|k| !KNOWN.contains(&k.as_str())) {
        return Err(EsError::illegal(format!("Unknown field [{k}] in alias [{name}]")));
    }
    Ok(AliasMeta::from_def(def))
}

/// The number the hash of a document is spread over first, if the settings do not say it: how far the index can be split.
fn routing_shards(shards: u32) -> u32 {
    let log2 = 32 - shards.saturating_sub(1).leading_zeros();
    shards.saturating_mul(1 << 10u32.saturating_sub(log2).max(1))
}

fn routing_shards_of(s: &Settings) -> u32 {
    let given = s.raw.get(ROUTING_SHARDS).map(crate::mapping::json_word);
    given
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| routing_shards(s.shards))
}

/// How many shards the new index gets.
fn target_shards(
    srv: &Server,
    kind: Kind,
    source: &Settings,
    asked: &Asked,
    size: &dyn Fn(&Server) -> EsResult<u64>,
) -> EsResult<u32> {
    let (from, given) = (source.shards, asked.number(SHARDS)?);
    let no = |why: String| Err(EsError::illegal(why));
    let parts = |more: u32, less: u32| more.is_multiple_of(less);
    match kind {
        Kind::Clone => {
            let to = given.unwrap_or(from);
            if to != from {
                return no(format!(
                    "the number of target shards ({to}) must be the same as the number of  source shards ( {from})"
                ));
            }
            Ok(to)
        }
        Kind::Shrink => {
            let to = match (given, asked.largest) {
                (Some(_), Some(_)) => {
                    return no(
                        "Cannot set both index.number_of_shards and max_primary_shard_size for the target index".into(),
                    )
                }
                (None, Some(most)) => {
                    let least = size(srv)?.div_ceil(most).max(1);
                    (1..=from)
                        .find(|n| parts(from, *n) && *n as u64 >= least)
                        .unwrap_or(from)
                }
                (n, None) => n.unwrap_or(1),
            };
            if from == 1 {
                return no("can't shrink an index with only one shard".into());
            }
            if from < to {
                return no(format!(
                    "the number of target shards [{to}] must be less that the number of source shards [{from}]"
                ));
            }
            if !parts(from, to) {
                return no(format!(
                    "the number of source shards [{from}] must be a multiple of [{to}]"
                ));
            }
            Ok(to)
        }
        Kind::Split => {
            let to = given.ok_or_else(|| invalid("index.number_of_shards is required for split operations"))?;
            if from > to {
                return no(format!(
                    "the number of source shards [{from}] must be less that the number of target shards [{to}]"
                ));
            }
            if !parts(to, from) {
                return no(format!(
                    "the number of source shards [{from}] must be a factor of [{to}]"
                ));
            }
            Ok(to)
        }
    }
}

/// `analysis` of the source with what the request says of it.
fn merged(into: &mut J, more: &J) {
    match (into, more) {
        (J::Object(a), J::Object(b)) => {
            for (k, v) in b {
                merged(a.entry(k.clone()).or_insert(J::Null), v);
            }
        }
        (a, b) => *a = b.clone(),
    }
}

/// The definition of the new index.
pub(crate) fn define(
    srv: &Server,
    kind: Kind,
    source: &Settings,
    mapping: Mapping,
    asked: &Asked,
    to: u32,
) -> EsResult<IndexMeta> {
    let mut flat: BTreeMap<String, J> = Default::default();
    for (k, v) in source.raw.as_object().into_iter().flatten() {
        flat.insert(k.clone(), v.clone());
    }
    // (what belongs to the source alone; the copy of a closed index is open)
    for k in [
        SHARDS,
        REPLICAS,
        ROUTING_SHARDS,
        "index.provided_name",
        "index.creation_date",
        "index.uuid",
        crate::mapping::CLOSED,
    ] {
        flat.remove(k);
    }
    for (k, v) in &asked.settings {
        match k.as_str() {
            "index.analysis" => merged(flat.entry(k.clone()).or_insert(J::Null), v),
            _ if v.is_null() => drop(flat.remove(k)),
            _ => drop(flat.insert(k.clone(), v.clone())),
        }
    }
    flat.insert(SHARDS.into(), to.into());
    // (how far the copy can be split is what it was of the source)
    let room = match asked.number(ROUTING_SHARDS)? {
        Some(n) => n,
        None if kind == Kind::Split && source.shards == 1 => routing_shards(to),
        None => routing_shards_of(source),
    };
    if kind == Kind::Split && !room.is_multiple_of(to) {
        return Err(state(format!(
            "the number of routing shards [{room}] must be a multiple of the target shards [{to}]"
        )));
    }
    if room != routing_shards(to) {
        flat.insert(ROUTING_SHARDS.into(), room.into());
    }
    let body = json!({ "settings": flat });
    crate::api::check_read_block(&body["settings"])?;
    let mut meta = IndexMeta {
        uuid: util::uuid(),
        created: util::now_ms() as u64,
        body,
        settings_updates: vec![],
        mapping,
        shards: to,
        replicas: 0,
        routing: vec![Routing::default(); to as usize],
        routed: source.routed,
        analysis_version: source.analysis_version,
        analysis_files: source.analysis_files.clone(),
    };
    let parsed = Settings::parse(&meta.body["settings"], meta.uuid.clone(), meta.created as u128)?;
    if asked.settings.contains_key("index.analysis") {
        if !crate::analysis_files::sets_of(&parsed.analysis).is_empty() {
            srv.masters_know(6, "[synonyms_set] of a synonym filter")?;
        }
        let sets = |name: &str| crate::synsets::text(srv, name);
        meta.analysis_files = crate::analysis_files::collect(&parsed.analysis, &sets)?;
    }
    meta.replicas = crate::expandrep::wanted(&parsed, srv.data_nodes().max(1)).unwrap_or(parsed.replicas);
    meta.body["settings"][REPLICAS] = meta.replicas.into();
    // (the nodes make the index after the masters have taken it: what they would refuse is refused here)
    let s = settings_for(&meta)?;
    let analyzers = crate::analysis::Registry::new(&s.analysis, s.analysis_version, &s.analysis_files)?;
    crate::index::check_analyzers(&meta.mapping, &analyzers)?;
    crate::index::check_templates(meta.mapping.dynamic_templates.iter(), &analyzers, &s)?;
    meta.mapping.clone().resolve(&s)?;
    Ok(meta)
}

/// Settings a request may not give, beside those that are none.
fn check_settings(kind: Kind, source: &Settings, asked: &Asked) -> EsResult<()> {
    let has = |k: &str| asked.settings.contains_key(k);
    if has("index.routing_partition_size") {
        return Err(EsError::illegal(
            "cannot provide a routing partition size value when resizing an index",
        ));
    }
    if has(ROUTING_SHARDS) && !(kind == Kind::Split && source.shards == 1) {
        return Err(EsError::illegal(match kind {
            Kind::Split => {
                "index.number_of_routing_shards can only be provided on split of an index with a single shard"
            }
            _ => "cannot provide index.number_of_routing_shards on resize",
        }));
    }
    if asked
        .settings
        .get("index.soft_deletes.enabled")
        .map(crate::mapping::json_word)
        .as_deref()
        == Some("false")
    {
        return Err(EsError::illegal(
            "Can't disable [index.soft_deletes.enabled] setting on resize",
        ));
    }
    for k in [
        "index.mode",
        "index.mapping.source.mode",
        "index.recovery.use_synthetic_source",
        "index.sort.mode",
        "index.sort.missing",
    ] {
        if has(k) {
            return Err(EsError::illegal(format!("can't change setting [{k}] during resize")));
        }
    }
    let mut given: Map<String, J> = asked.settings.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    given.retain(|_, v| !v.is_null());
    crate::ixsettings::of_index(json!({ "settings": given })).map(drop)
}

/// The index that is copied, as the cluster has it now.
pub(crate) struct Source {
    pub index: Arc<Index>,
    pub settings: Settings,
    pub mapping: Mapping,
    /// of the state of the cluster these are from
    version: Option<u64>,
}

pub(crate) fn source(srv: &Server, name: &str) -> EsResult<Source> {
    let missing = || EsError::index_not_found(name);
    if let Some(n) = srv.node.get() {
        // (the block that another node has just put must be seen)
        n.hears_of_it();
        let s = n.sm.get();
        let im = s.indices.get(name).ok_or_else(missing)?;
        return Ok(Source {
            index: n.index_by_uuid(&im.uuid).map_err(|_| missing())?,
            settings: settings_for(im)?,
            mapping: im.mapping.clone(),
            version: Some(s.version),
        });
    }
    let index = srv.cat().indices.get(name).cloned().ok_or_else(missing)?;
    let settings = index
        .settings
        .read()
        .map_err(|_| EsError::new(500, "exception", "settings lock"))?
        .clone();
    Ok(Source {
        settings: Settings::clone(&settings),
        mapping: Mapping::clone(&index.mapping()),
        index,
        version: None,
    })
}

/// No document of the source can change.
pub(crate) fn check_blocked(s: &Settings, name: &str) -> EsResult<()> {
    let on = |b: &str| {
        let v = s.raw.get(format!("index.blocks.{b}"));
        v.is_some_and(|v| crate::mapping::json_word(v) == "true")
    };
    if s.is_closed() || ["write", "read_only", "read_only_allow_delete"].into_iter().any(on) {
        return Ok(());
    }
    Err(state(format!(
        "index {name} must be read-only to resize index. use \"index.blocks.write=true\""
    )))
}

/// The segments of the source, and what keeps their files where they are.
pub(crate) struct Held {
    pub shards: Vec<(u64, Vec<SegFile>)>,
    /// (a segment whose files nobody uses any more loses them)
    local: Vec<Vec<crate::index::SegState>>,
    pins: Option<Pins>,
}

/// The segments with everything that was written into the source.
pub(crate) fn hold(srv: &Server, of: &Source, id: &str) -> EsResult<Held> {
    let mut out = Held {
        shards: Vec::new(),
        local: Vec::new(),
        pins: None,
    };
    let Some(n) = srv.node.get() else {
        of.index.check_whole()?;
        for sh in 0..of.index.shard_count() {
            let (segs, seq) = of.index.capture_shard(sh)?;
            out.shards
                .push((seq, crate::snapshot::local_segments(&of.index, &segs)?));
            out.local.push(segs);
        }
        return Ok(out);
    };
    let pins = Pins::new(n.store.clone())?;
    out.shards = pinned(n, of, &pins, id)?;
    out.pins = Some(pins);
    Ok(out)
}

/// Has the primaries publish what they have and pins it.
fn pinned(n: &Node, of: &Source, pins: &Pins, id: &str) -> EsResult<Vec<(u64, Vec<SegFile>)>> {
    let name = &of.index.name;
    let sent = crate::memgov::apart(|| crate::cluster::publish_shards(n, &of.index, of.version));
    let mut out = Vec::with_capacity(sent.len());
    for (sh, sent) in sent.into_iter().enumerate() {
        let sh = sh as u32;
        let down = |why: String| {
            EsError::new(
                503,
                "no_shard_available_action_exception",
                format!("[{name}][{sh}] {why}"),
            )
        };
        if !has_primary(n, name, sh) {
            return Err(down("primary shard is not allocated".into()));
        }
        let since = sent.map_err(down)?;
        let (seq, segs) = pins.pin(&of.index.uuid, sh, id, since.as_deref())?;
        for f in &segs {
            f.files
                .iter()
                .try_for_each(|(ext, ..)| validate_seg_file(&f.base, ext))?;
        }
        out.push((seq, segs));
    }
    Ok(out)
}

/// The rows of a segment of the source that do not belong to each of these shards of the new index, and how many it has.
/// Those of `deleted` belong to none.
fn elsewhere(
    srv: &Server,
    of: &Source,
    held: &Held,
    sh: usize,
    at: usize,
    to: &[u32],
    deleted: &RoaringBitmap,
) -> EsResult<(Vec<RoaringBitmap>, Option<u64>)> {
    let shards = to.len() as u32 * of.settings.shards;
    let routed = of.settings.routed;
    let sort = |ids: &crate::idtable::IdTable, routing: &HashMap<u32, Arc<str>>, rows: u32| {
        let mut out = vec![RoaringBitmap::new(); to.len()];
        let mut cur = ids.cursor();
        for row in 0..rows {
            if row % 4096 == 0 {
                crate::memgov::settle();
                if crate::snapshot::closing(srv) {
                    return Err(EsError::new(503, "exception", "the server is being shut down"));
                }
            }
            let (id, ..) = cur.read(row)?;
            // (an index that was split has rows of its other parts, all of them deleted)
            if deleted.contains(row) {
                continue;
            }
            let own = match routing.get(&row).filter(|_| routed) {
                Some(r) => util::shard_for_id(r, shards),
                None => {
                    let id = std::str::from_utf8(id);
                    util::shard_for_id(id.map_err(|_| state("an _id that is no text".into()))?, shards)
                }
            };
            // (a document that is in the wrong shard would be lost with its row)
            if !to.contains(&own) {
                return Err(state(format!(
                    "a document of shard [{sh}] belongs to shard [{own}] of [{shards}]"
                )));
            }
            for (t, out) in to.iter().zip(&mut out) {
                if *t != own {
                    out.insert(row);
                }
            }
        }
        Ok((out, Some(rows as u64)))
    };
    let Some(n) = srv.node.get() else {
        let seg = &held.local[sh][at].seg;
        return sort(&seg.idt, &seg.routing, seg.rows);
    };
    // (the files with the ids are fetched for it)
    struct Scratch<'a>(&'a Server, String);
    impl Drop for Scratch<'_> {
        fn drop(&mut self) {
            let st = &self.0.storage;
            for f in st.list(&self.1).unwrap_or_default() {
                let _ = st.delete(&f);
            }
            st.remove_empty(&self.1);
        }
    }
    let f = &held.shards[sh].1[at];
    let dir = Scratch(srv, scratch());
    let base = format!("{}/seg", dir.1);
    let limiter = crate::snapshot::limiter(srv, "restore/".into(), None);
    let stop = || crate::snapshot::closing(srv);
    let pace = crate::snapshot::Pace {
        limiter: &limiter,
        stop: &stop,
    };
    for (ext, size, crc) in &f.files {
        if !matches!(ext.as_str(), "ids" | "meta" | rdb_format::pack::EXT) {
            continue;
        }
        let from = format!("{}.{ext}", f.base);
        let got = crate::snapshot::copy(
            &|| open_shared(n, &from),
            &restore::LocalStore(&*srv.storage),
            &format!("{base}.{ext}"),
            &pace,
        );
        match got {
            Ok(got) if got == (*size, *crc) => {}
            Ok(_) => {
                return Err(EsError::new(
                    500,
                    "corrupt_index_exception",
                    format!("checksum mismatch for [{from}]"),
                ))
            }
            Err(crate::snapshot::CopyFail::Source(e) | crate::snapshot::CopyFail::Dest(e)) => return Err(e),
        }
    }
    let (ids, routing, rows) = crate::index::ids_of(&srv.storage, &base)?;
    sort(&ids, &routing, rows)
}

fn open_shared(n: &Node, path: &str) -> EsResult<(u64, Box<dyn std::io::Read + Send>)> {
    n.store
        .open(&format!("idx/{path}"))?
        .map(|(l, r)| (l, r as Box<dyn std::io::Read + Send>))
        .ok_or_else(|| EsError::new(500, "storage_exception", format!("segment file missing: {path}")))
}

/// The segments of every shard of the new index, and the files they are copied from.
fn lay_out(
    srv: &Server,
    kind: Kind,
    of: &Source,
    held: &Held,
    meta: &IndexMeta,
) -> EsResult<(Vec<(u64, Vec<SegFile>)>, Vec<Job>)> {
    let (from, to) = (of.settings.shards, meta.shards);
    let mut shards: Vec<(u64, Vec<SegFile>)> = vec![Default::default(); to as usize];
    let mut jobs = Vec::new();
    let mut taken: Vec<HashSet<u64>> = vec![HashSet::new(); to as usize];
    let mut docs = vec![0u64; to as usize];
    for (sh, (seq, segs)) in held.shards.iter().enumerate() {
        let into: Vec<u32> = match kind {
            Kind::Split => (0..to / from).map(|n| sh as u32 + n * from).collect(),
            _ => vec![sh as u32 % to],
        };
        for t in &into {
            let s = &mut shards[*t as usize];
            // (the next operation of the shard has a number above all it has)
            s.0 = s.0.max(*seq);
        }
        for (at, f) in segs.iter().enumerate() {
            let deleted = match &f.deletes {
                Some(b) => RoaringBitmap::deserialize_from(&b[..]).map_err(|e| {
                    EsError::new(
                        500,
                        "corrupt_index_exception",
                        format!("deleted rows of [{}]: {e}", f.base),
                    )
                })?,
                None => RoaringBitmap::new(),
            };
            let (gone, rows) = match into.len() {
                1 => (
                    vec![RoaringBitmap::new()],
                    held.local.get(sh).map(|l| l[at].seg.rows as u64),
                ),
                _ => elsewhere(srv, of, held, sh, at, &into, &deleted)?,
            };
            for (t, mut gone) in into.iter().zip(gone) {
                let t = *t as usize;
                gone |= &deleted;
                // (nothing of it lives there)
                if rows.is_some_and(|r| gone.len() >= r) {
                    continue;
                }
                docs[t] += rows.unwrap_or(0);
                if docs[t] > MAX_DOCS {
                    return Err(state(format!(
                        "Can't merge index with more than [{MAX_DOCS}] docs - too many documents in shards"
                    )));
                }
                let mut id = f.id;
                while !taken[t].insert(id) {
                    id += 1;
                }
                let base = format!("{}/{t}/seg-{id:08}", meta.uuid);
                for (ext, size, crc) in &f.files {
                    validate_seg_file(&base, ext)?;
                    jobs.push(Job {
                        blob: format!("{}.{ext}", f.base),
                        path: format!("{base}.{ext}"),
                        // (a file of this process without a noted sum has 0 for it)
                        sum: (srv.node.get().is_some() || *crc != 0).then_some((*size, *crc)),
                    });
                }
                let deletes = match gone.is_empty() {
                    true => None,
                    false => {
                        let mut b = Vec::new();
                        gone.serialize_into(&mut b)
                            .map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                        Some(b)
                    }
                };
                shards[t].1.push(SegFile {
                    id,
                    base,
                    files: f.files.clone(),
                    deletes,
                });
            }
        }
    }
    // (later ones have higher numbers, as in a shard that wrote them itself)
    for s in &mut shards {
        s.1.sort_by_key(|f| f.id);
    }
    Ok((shards, jobs))
}

/// The source is what it was when its segments were taken: nothing was written since.
pub(crate) fn check_same(srv: &Server, name: &str, uuid: &str, was: &[u64], held: &Held, id: &str) -> EsResult<()> {
    let changed = || state(format!("index {name} was changed while it was copied"));
    let of = source(srv, name).map_err(|_| changed())?;
    if of.index.uuid != uuid {
        return Err(changed());
    }
    check_blocked(&of.settings, name)?;
    let now: Vec<u64> = match (srv.node.get(), &held.pins) {
        (Some(n), Some(pins)) => {
            let now = pinned(n, &of, pins, id)?;
            pins.check()?;
            now.iter().map(|s| s.0).collect()
        }
        _ => (0..of.index.shard_count())
            .map(|sh| of.index.capture_shard(sh).map(|x| x.1))
            .collect::<EsResult<_>>()?,
    };
    match now == was {
        true => Ok(()),
        false => Err(changed()),
    }
}

/// Copies the source into the new index. Nothing of it can be seen unless all of it is there.
fn make(
    srv: &Server,
    kind: Kind,
    of: Source,
    meta: IndexMeta,
    target: &str,
    aliases: Vec<(String, AliasMeta)>,
) -> EsResult<()> {
    let id = util::uuid();
    let mut plan = Plan::of_copy(
        format!("[{}] -> [{target}]", of.index.name),
        RestoreIndex {
            target: target.to_string(),
            meta,
            shards: Vec::new(),
            aliases,
            sources: HashMap::new(),
            failed: 0,
            instead: None,
            keeps: false,
        },
    );
    // (first the note: a file without one is never removed)
    let claim = crate::memgov::apart(|| restore::note(srv, &plan))?;
    let held = hold(srv, &of, &id)?;
    let (shards, jobs) = lay_out(srv, kind, &of, &held, &plan.indices[0].meta)?;
    plan.indices[0].shards = shards;
    let was: Vec<u64> = held.shards.iter().map(|s| s.0).collect();
    let (name, uuid) = (of.index.name.clone(), of.index.uuid.clone());
    plan.last = Some(Box::new(move |srv| check_same(srv, &name, &uuid, &was, &held, &id)));
    let local = of.index.clone();
    let from: Box<Origin> = match srv.node.get() {
        Some(n) => Box::new(|path| open_shared(n, path)),
        None => Box::new(|path| open_local(&local, path)),
    };
    match (srv.node.get(), claim) {
        (Some(n), Some(claim)) => restore::run_cluster(srv, n, &*from, &J::Null, &plan, &jobs, claim).map(drop)?,
        _ => restore::run_local(srv, &*from, &J::Null, &mut plan, &jobs, None)?,
    }
    restore::settle(srv, &plan);
    Ok(())
}

/// Runs [`make`], and tells what came of it in the words of a request that makes an index.
fn run(
    srv: &Server,
    kind: Kind,
    of: Source,
    meta: IndexMeta,
    target: &str,
    aliases: Vec<(String, AliasMeta)>,
) -> EsResult<()> {
    let uuid = meta.uuid.clone();
    make(srv, kind, of, meta, target, aliases).map_err(|mut e| {
        if let Some(i) = srv.cat().indices.get(target).filter(|i| i.uuid != uuid) {
            return EsError::exists(target, &i.uuid);
        }
        if e.typ == "snapshot_restore_exception" {
            e.typ = "index_shard_recovery_exception".into();
        }
        e
    })
}

/// The name is free, and the aliases can be given.
pub(crate) fn check_names(srv: &Server, target: &str, aliases: &[(String, AliasMeta)]) -> EsResult<()> {
    restore::check_name(target)?;
    let cat = srv.cat();
    if let Some(i) = cat.indices.get(target) {
        return Err(EsError::exists(target, &i.uuid));
    }
    if cat.aliases.contains_key(target) {
        return Err(restore::invalid_name(target, "already exists as alias"));
    }
    if crate::esql::view::is_in(&cat.meta, target) {
        return Err(EsError::illegal(format!(
            "cannot resize to [{target}], as an ESQL view already exists with that name"
        )));
    }
    if crate::datastream::is_in(&cat.meta, target) {
        return Err(crate::datastream::name_taken(&format!(
            "data stream [{target}] conflicts with index"
        )));
    }
    crate::api::check_own_aliases(target, aliases.iter().map(|a| &a.0))?;
    for (a, m) in aliases {
        crate::api::check_alias_name(&cat, a)?;
        if let Some(f) = &m.filter {
            crate::api::check_alias_filter(a, f)?;
        }
    }
    Ok(())
}

pub(crate) fn route(srv: &Server, req: &Request, name: &str, kind: Kind, target: &str) -> EsResult<Response> {
    const KNOWN: &str = "timeout master_timeout wait_for_active_shards pretty human error_trace filter_path format";
    if let Some((bad, _)) = (req.query.iter()).find(|(k, _)| !KNOWN.split_whitespace().any(|x| x == k)) {
        return Err(EsError::illegal(format!(
            "request [{}] contains unrecognized parameter: [{bad}]",
            req.path
        )));
    }
    let wait = crate::params::timeout(req, Duration::from_secs(30), Duration::from_secs(24 * 3600))?;
    let copies = crate::params::Copies::of(req)?;
    let asked = Asked::read(req)?;
    if asked
        .settings
        .keys()
        .any(|k| k == "index.sort.field" || k == "index.sort.order")
    {
        return Err(invalid("can't override index sort when resizing an index"));
    }
    if kind == Kind::Split && asked.settings.get(SHARDS).is_none_or(J::is_null) {
        return Err(invalid("index.number_of_shards is required for split operations"));
    }
    if asked.largest == Some(0) {
        return Err(invalid("max_primary_shard_size must be greater than 0"));
    }
    create(srv, kind, name, target, asked, wait, copies)
}

/// Keeps the name for the index `meta`, and has `work` make it in the background: what comes of it is told.
pub(crate) fn reserved(
    srv: &Server,
    target: &str,
    meta: IndexMeta,
    aliases: &[(String, AliasMeta)],
    work: impl FnOnce(&Server, IndexMeta) -> EsResult<()> + Send + 'static,
) -> EsResult<std::sync::mpsc::Receiver<EsResult<()>>> {
    let plan = Plan::of_copy(
        format!("[{target}]"),
        RestoreIndex {
            target: target.to_string(),
            meta: meta.clone(),
            shards: Vec::new(),
            aliases: aliases.to_vec(),
            sources: HashMap::new(),
            failed: 0,
            instead: None,
            keeps: false,
        },
    );
    restore::check_conflicts(srv, &plan, &srv.cat())?;
    let mut reserved = Reserved::new(srv, "", "", &plan).map_err(|_| EsError::exists(target, "_na_"))?;
    drop(plan);
    crate::memgov::commit();
    reserved.moved = true;
    let id = reserved.id;
    drop(reserved);
    let (tell, told) = std::sync::mpsc::channel();
    let job = move |srv: &Server| {
        let _reserved = Reserved { srv, id, moved: false };
        let r = crate::memgov::job(|| work(srv, meta));
        if let Err(e) = &r {
            crate::snapshot::warn("a copy of an index failed", e);
        }
        // (who asked may have stopped waiting)
        let _ = tell.send(r);
    };
    if let Err(e) = in_background(srv, job) {
        drop(Reserved { srv, id, moved: false });
        return Err(e);
    }
    Ok(told)
}

fn create(
    srv: &Server,
    kind: Kind,
    name: &str,
    target: &str,
    asked: Asked,
    wait: Duration,
    copies: crate::params::Copies,
) -> EsResult<Response> {
    let end = Instant::now() + wait;
    let of = source(srv, name)?;
    if let Some((stream, _, true)) = crate::datastream::stream_of(srv, name) {
        return Err(EsError::illegal(format!(
            "cannot resize the write index [{name}] for data stream [{stream}]"
        )));
    }
    let size = |srv: &Server| srv.rollover_measure(&of.index).map(|m| m.1 .0);
    let to = target_shards(srv, kind, &of.settings, &asked, &size)?;
    check_settings(kind, &of.settings, &asked)?;
    check_names(srv, target, &asked.aliases)?;
    let meta = define(srv, kind, &of.settings, of.mapping.clone(), &asked, to)?;
    let needed = copies.of_new(meta.replicas)?;
    check_blocked(&of.settings, name)?;
    let (made, aliases) = (target.to_string(), asked.aliases.clone());
    let told = reserved(srv, target, meta, &asked.aliases, move |srv, meta| {
        run(srv, kind, of, meta, &made, aliases)
    })?;
    let answer =
        |known: bool, whole: bool| ok(json!({"acknowledged": known, "shards_acknowledged": whole, "index": target}));
    match told.recv_timeout(end.saturating_duration_since(Instant::now())) {
        Ok(r) => r?,
        // (the copy goes on, and the index comes when it is whole)
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => return answer(false, false),
        Err(_) => return Err(EsError::new(500, "exception", "the copy ended without an answer")),
    }
    let whole = match srv.node.get() {
        Some(n) => crate::cluster::wait_copies(n, target, copies, end.saturating_duration_since(Instant::now())),
        None => needed <= 1,
    };
    answer(true, whole)
}

/// What this process writes beside the indices is under a name of its own.
static RUN: std::sync::LazyLock<String> = std::sync::LazyLock::new(util::new_id);

/// A place in the local storage for an index that nobody sees.
pub(crate) fn scratch() -> String {
    format!("{SCRATCH}/{}/{}", *RUN, util::new_id())
}

/// Copies the files of `made`, an index of this process, to where those of the index `meta` are; it is there when all
/// of them are. `last`: asked right before that.
pub(crate) fn put_in_place(
    srv: &Server,
    made: &Arc<Index>,
    meta: IndexMeta,
    target: &str,
    last: impl Fn(&Server) -> EsResult<()> + Send + Sync + 'static,
) -> EsResult<()> {
    let uuid = meta.uuid.clone();
    let mut plan = Plan::of_copy(
        format!("[{target}]"),
        RestoreIndex {
            target: target.to_string(),
            meta,
            shards: Vec::new(),
            aliases: Vec::new(),
            sources: HashMap::new(),
            failed: 0,
            instead: None,
            keeps: false,
        },
    );
    let claim = crate::memgov::apart(|| restore::note(srv, &plan))?;
    // (a segment whose files nobody uses any more loses them)
    let (mut held, mut jobs) = (Vec::new(), Vec::new());
    for sh in 0..made.shard_count() {
        let (segs, seq) = made.capture_shard(sh)?;
        let mut files = crate::snapshot::local_segments(made, &segs)?;
        for f in &mut files {
            let base = format!("{uuid}/{sh}/seg-{:08}", f.id);
            for (ext, size, crc) in &f.files {
                validate_seg_file(&base, ext)?;
                jobs.push(Job {
                    blob: format!("{}.{ext}", f.base),
                    path: format!("{base}.{ext}"),
                    sum: (*crc != 0).then_some((*size, *crc)),
                });
            }
            f.base = base;
        }
        plan.indices[0].shards.push((seq, files));
        held.push(segs);
    }
    plan.last = Some(Box::new(last));
    let from: Box<Origin> = Box::new(|path| open_local(made, path));
    match (srv.node.get(), claim) {
        (Some(n), Some(claim)) => restore::run_cluster(srv, n, &*from, &J::Null, &plan, &jobs, claim).map(drop)?,
        _ => restore::run_local(srv, &*from, &J::Null, &mut plan, &jobs, None)?,
    }
    restore::settle(srv, &plan);
    Ok(())
}

/// Removes what an earlier run of this node had written there.
pub(crate) fn sweep(srv: &Server) {
    let own = format!("{SCRATCH}/{}/", *RUN);
    for f in srv.storage.list(SCRATCH).unwrap_or_default() {
        if !f.starts_with(&own) {
            let _ = srv.storage.delete(&f);
        }
    }
}
