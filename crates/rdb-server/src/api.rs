//! REST API in the Elasticsearch style: routing and handlers.
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::{AliasMeta, Catalog, Forced, Index, OpResult};
use crate::mapping::{Mapping, Settings};
use crate::search::{self, SearchReq, Target};
use crate::typedkeys::Typed;
use crate::util;
use rdb_common::sync::{Arc, Mutex, RwLock};
use rdb_format::storage::Storage;
use rdb_format::BlockCache;
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;
use std::time::Instant;

/// alias → its indices, with what it means for each
pub(crate) type Aliases = crate::btree::BTreeMap<String, crate::btree::BTreeMap<String, AliasMeta>>;

pub struct ServerConf {
    pub version: String,
    pub cluster_name: String,
    pub node_name: String,
}

struct Pit {
    targets: Vec<Target>,
    /// the credential that opened it; another one does not find it
    owner: Option<Arc<str>>,
    /// the alias filters of the opening expression, applied to every search through this PIT
    alias_filter: Option<J>,
    /// how long it stays after each use
    keep: std::time::Duration,
    expires: Instant,
}

/// The items of the answer to a bulk, as they are written: comma-separated, after a place for the head of the answer.
/// Operations are done while they are made, so nothing of them is refused. Each has its place from the beginning, in which
/// it can say what became of its operation; the text of an error that takes more gets it as long as there is room.
struct BulkItems {
    buf: Vec<u8>,
    /// the places of the operations that have no item yet
    owed: usize,
}

impl BulkItems {
    const HEAD: usize = 64;
    /// What follows the items.
    const TAIL: usize = 64;
    /// What an item takes besides the action and the names.
    const ITEM: usize = 224;

    fn new(owed: usize) -> BulkItems {
        let mut buf = Vec::with_capacity(Self::HEAD + owed + Self::TAIL);
        buf.resize(Self::HEAD, b' ');
        BulkItems { buf, owed }
    }

    /// An item that keeps to its `place`.
    fn write(&mut self, place: usize, f: impl FnOnce(&mut Vec<u8>)) {
        self.owed = self.owed.saturating_sub(place);
        if self.buf.len() > Self::HEAD {
            self.buf.push(b',');
        }
        f(&mut self.buf);
    }

    fn push(&mut self, item: &J, place: usize) {
        let takes = 1 + util::json_text(item);
        let need = self.buf.len() + takes + self.owed.saturating_sub(place) + Self::TAIL;
        if need > self.buf.capacity() {
            // (what grows is copied)
            let want = need.max(self.buf.capacity() + self.buf.capacity() / 2);
            if !crate::memgov::fits(want) {
                return self.write(place, |out| {
                    out.extend_from_slice(&util::to_json_bytes(&Self::short(item)))
                });
            }
            crate::memgov::granted(want);
            self.buf.reserve_exact(want - self.buf.len());
        }
        self.write(place, |out| out.extend_from_slice(&util::to_json_bytes(item)));
    }

    /// The item of an error without its text.
    fn short(item: &J) -> J {
        let Some((action, it)) = item.as_object().and_then(|o| o.iter().next()) else {
            return J::Null;
        };
        let typ = match it["error"]["type"].as_str() {
            Some(t) if t.len() <= 64 => t,
            _ => "exception",
        };
        json!({ action.as_str(): {
            "_index": it["_index"], "_id": it["_id"], "status": it["status"],
            "error": {"type": typ, "reason": "no memory for the reason"},
        }})
    }
}

/// See [`Scroll::fills`].
struct Fills {
    slots: crate::percolate::Slots,
    inner: Vec<crate::join::InnerSpec>,
    /// where the inner hits are looked for
    within: String,
}

struct Scroll {
    targets: Vec<Target>,
    owner: Option<Arc<str>>,
    req: Arc<SearchReq>,
    /// the last hit returned so far; `None` until a page has returned a hit
    cursor: Option<search::Cursor>,
    /// what the hits of each page are given beside what the shards know of them
    fills: Option<Arc<Fills>>,
    /// all that was found, as the first page told it
    total: J,
    /// about what the request takes
    held: usize,
    /// how long it stays after each use
    keep: std::time::Duration,
    expires: Instant,
}

/// The catalog as it was when it was last written.
#[derive(Default)]
struct Saved {
    digest: Option<(u64, u64)>,
    /// the number of its last change, and the settings and the number of the mapping of every index
    of: Option<(u64, Vec<(Arc<Settings>, u64)>)>,
}

/// Which shards a search goes to, see [`Server::search_routes`].
pub(crate) struct SearchRoutes {
    /// the `routing` parameter
    asked: Option<Vec<String>>,
    /// the `search_routing` of the aliases each index is reached through
    of: crate::btree::BTreeMap<String, Option<Vec<String>>>,
}

impl SearchRoutes {
    pub(crate) fn shards(&self, index: &Index) -> EsResult<Option<Vec<u32>>> {
        let mut values: Vec<String> = match self.of.get(&index.name) {
            Some(Some(of)) => {
                let split = of.iter().flat_map(|r| r.split(',')).map(|x| x.trim().to_string());
                // (of both what they have in common; nothing in common is no routing, as in Elasticsearch)
                split
                    .filter(|r| self.asked.as_ref().is_none_or(|a| a.contains(r)))
                    .collect()
            }
            _ => self.asked.clone().unwrap_or_default(),
        };
        let n = index.shard_count();
        if n == 1 || values.is_empty() {
            return Ok(None);
        }
        if !index.settings.read().is_ok_and(|s| s.routed) {
            return Err(EsError::unsupported(
                "search routing over an index of several shards made by an older version of this server",
            ));
        }
        values.sort_unstable();
        values.dedup();
        let mut shards: Vec<u32> = values.iter().map(|r| index.shard_of("", Some(r))).collect();
        shards.sort_unstable();
        shards.dedup();
        Ok(Some(shards))
    }
}

pub struct Server {
    pub conf: ServerConf,
    pub catalog: RwLock<Arc<Catalog>>,
    /// the changes of the catalog, one after another (see [`crate::index::CatalogWrite`])
    changing: rdb_common::sync::Turn,
    pub storage: Arc<dyn Storage>,
    pub cache: Arc<BlockCache>,
    pub pool: Arc<rayon::ThreadPool>,
    pub budget: Arc<rdb_common::mem::MemoryBudget>,
    pits: Mutex<HashMap<String, Pit>>,
    scrolls: Mutex<HashMap<String, Scroll>>,
    /// cluster node (cluster mode)
    pub node: rdb_common::sync::OnceLock<Arc<crate::cluster::Node>>,
    /// of this process
    pub run_uuid: String,
    /// snapshots and restores under way
    pub snaps: crate::snapshot::State,
    /// the kv module, when it is on: snapshots with the global state include its keys
    pub kv: rdb_common::sync::OnceLock<Arc<rdb_kv::Kv>>,
    /// hash and length of the catalog as it was last written to the disk
    saved: Mutex<Saved>,
    /// `Catalog::changes` of that one
    saved_changes: std::sync::atomic::AtomicU64,
    /// Rollovers of aliases of a single node, one after another: the new index and the move of the alias are two steps.
    pub(crate) rollovers: rdb_common::sync::Turn,
    /// the last round of the lifecycle of data streams, on the server that runs it
    pub(crate) lifecycle: crate::dslife::State,
    /// entries of the catalog that this version cannot read: the names that lead to them, and their text. They are
    /// written back as they were, so that the version that wrote them has them again.
    unread: rdb_common::sync::Mutex<Vec<(Vec<String>, RawJson)>>,
    /// the indices have journals: set before the first one is there, on a single node
    pub journaled: std::sync::atomic::AtomicBool,
    pub(crate) dashboard: crate::dashboard::State,
    /// the transforms this node works on
    pub(crate) transforms: crate::transform::Runs,
    /// this server, for work that goes on when the request is answered
    pub(crate) me: rdb_common::sync::OnceLock<rdb_common::sync::Weak<Server>>,
}

/// However a server ends, by [`Server::close_data`] or by an error after its data was opened: what the catalog has stays on
/// the disk. (A dropped segment takes its files with it, as one that was merged away.)
impl Drop for Server {
    fn drop(&mut self) {
        let cat = self.catalog.get_mut().unwrap_or_else(|p| p.into_inner());
        cat.indices.values().for_each(|i| i.keep_files());
    }
}

/// Consecutive parts of a bulk request of about `max` bytes of documents and `most` operations each (one at least): the documents of a
/// part are parsed and applied before the next one is parsed. Parsed documents take several times the memory of
/// their JSON; with normal memory the request is one part.
fn bulk_windows(sizes: impl Iterator<Item = usize>, max: usize, most: usize) -> Vec<std::ops::Range<usize>> {
    let (mut out, mut start, mut held, mut n) = (Vec::new(), 0, 0usize, 0);
    for s in sizes {
        if n > start && (held.saturating_add(s) > max || n - start >= most) {
            out.push(start..n);
            (start, held) = (n, 0);
        }
        held += s;
        n += 1;
    }
    if n > start {
        out.push(start..n);
    }
    out
}

/// Tells one text from another: its hash and length.
#[derive(Default)]
struct Digest {
    hash: std::collections::hash_map::DefaultHasher,
    len: u64,
}

impl Digest {
    fn end(&self) -> (u64, u64) {
        use std::hash::Hasher;
        (self.hash.finish(), self.len)
    }
}

impl std::io::Write for Digest {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        use std::hash::Hasher;
        self.hash.write(b);
        self.len += b.len() as u64;
        Ok(b.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The catalog on its way to the disk.
struct CatalogFile {
    file: Box<dyn rdb_format::storage::StorageWrite>,
    digest: Digest,
}

impl std::io::Write for CatalogFile {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.file.write_all(b).map_err(std::io::Error::other)?;
        self.digest.write(b)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) fn ok(v: J) -> EsResult<Response> {
    let trace = crate::obs::current();
    let c = crate::obs::clock(&trace);
    let body = util::to_json_bytes(&v);
    crate::obs::stage(&trace, 0, "serialize", c, || json!({"bytes": body.len()}));
    Ok(Response::json(200, body))
}

/// The keys of a create index request, looked at in the order of Elasticsearch, which reads the body into a
/// `HashMap` (16 buckets of the Java string hash; keys of one bucket in the order given).
pub(crate) fn check_create_body(body: &J) -> EsResult<()> {
    let Some(o) = body.as_object() else { return Ok(()) };
    let bucket = |k: &str| {
        let h = k
            .encode_utf16()
            .fold(0u32, |h, c| h.wrapping_mul(31).wrapping_add(c as u32));
        (h ^ (h >> 16)) & 15
    };
    let mut keys: Vec<&String> = o.keys().collect();
    keys.sort_by_key(|k| bucket(k));
    for k in keys {
        let bad = |r: String| Err(EsError::new(400, "parse_exception", r));
        match k.as_str() {
            "settings" | "mappings" | "aliases" => {
                if !o[k.as_str()].is_object() {
                    return bad(format!("key [{k}] must be an object"));
                }
            }
            _ => return bad(format!("unknown key [{k}] for create index")),
        }
    }
    crate::mapcheck::settings(&body["settings"])?;
    crate::mapcheck::check(&body["mappings"])
}

/// Whether an index can be made of `body`, with everything that comes from its templates; the error, and whether it is
/// one of the mapping. `own`: the part of it that the request brings. Only that may hold nothing that is not carried out:
/// templates that were stored before that was refused must not stand in the way of a change of another one.
pub(crate) fn check_index_body(body: &J, own: &J) -> Result<(), (bool, Box<EsError>)> {
    let other = |e: EsError| (false, Box::new(e));
    let of_mapping = |e: EsError| (true, Box::new(e));
    check_read_block(&body["settings"]).map_err(other)?;
    crate::mapcheck::settings(&own["settings"]).map_err(other)?;
    let settings = Settings::parse(&body["settings"], util::uuid(), util::now_ms()).map_err(other)?;
    let files = crate::analysis_files::collect(&settings.analysis, &|_| Some(String::new())).map_err(other)?;
    let analyzers =
        crate::analysis::Registry::new(&settings.analysis, settings.analysis_version, &files).map_err(other)?;
    crate::mapcheck::check(&own["mappings"]).map_err(of_mapping)?;
    let mapping = Mapping::from_json(&body["mappings"]).map_err(of_mapping)?;
    crate::nested::check_fields_limit(&mapping, &settings).map_err(of_mapping)?;
    mapping.clone().resolve(&settings).map_err(of_mapping)?;
    crate::index::check_analyzers(&mapping, &analyzers).map_err(of_mapping)?;
    let given = own["mappings"]["dynamic_templates"].as_array();
    let given = |name: &str| given.is_some_and(|g| g.iter().any(|t| t.get(name).is_some()));
    let templates = mapping.dynamic_templates.iter().filter(|t| given(&t.0));
    crate::index::check_templates(templates, &analyzers, &settings).map_err(of_mapping)?;
    crate::index::check_similarities(&mapping, None, &settings).map_err(of_mapping)?;
    for (alias, def) in body["aliases"].as_object().into_iter().flatten() {
        if let Some(f) = def.get("filter") {
            check_alias_filter(alias, f).map_err(other)?;
        }
    }
    Ok(())
}

/// What the parameters of a request for a document ask for of its source.
fn asked_source(req: &Request) -> EsResult<search::SourceFilter> {
    search::parse_source(source_of_url(req).as_ref())
}

/// [`asked_source`] of `GET /{index}/_source/{id}`, which has nothing else to answer with.
pub(crate) fn source_filter(req: &Request) -> EsResult<search::SourceFilter> {
    match asked_source(req)? {
        search::SourceFilter::None => Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: fetching source can not be disabled;",
        )),
        f => Ok(f),
    }
}

/// The answer of `GET /{index}/_source/{id}` for a document.
pub(crate) fn found_source(
    req: &Request,
    index: &Index,
    id: &str,
    src: &[u8],
    filter: &search::SourceFilter,
) -> EsResult<Response> {
    let mapping = index.mapping();
    if !mapping.source.is_there() {
        let why = format!("Source not found [{}]/[{id}]", index.name);
        return Err(EsError::new(404, "resource_not_found_exception", why));
    }
    let src: &[u8] = &mapping.source.of(src, None)?;
    if index.has_vectors.load(std::sync::atomic::Ordering::Relaxed) {
        let exclude = req.param("_source_exclude_vectors").map(|x| x != "false");
        if let Some(s) = crate::vectors::hit_source(index, src, filter, exclude)? {
            return ok(s);
        }
    }
    if matches!(filter, search::SourceFilter::All) {
        return Ok(Response::json(200, src.to_vec()));
    }
    let source: J = util::read_back(src, "the source of a document")?;
    ok(search::filter_source(&source, filter).unwrap_or_else(|| json!({})))
}

pub(crate) fn no_source(idx: &str, id: &str) -> EsError {
    EsError::new(
        404,
        "resource_not_found_exception",
        format!("Document not found [{idx}]/[{id}]"),
    )
}

/// The answer of `GET /{index}/_doc/{id}` for a document: (source, sequence number, version, routing).
pub(crate) fn found_doc(
    req: &Request,
    index: &Index,
    id: &str,
    (src, seq, ver, routing): (&[u8], u64, u64, Option<&str>),
) -> EsResult<Response> {
    if let Some(v) = req.param("version") {
        let v: u64 = v
            .parse()
            .map_err(|_| EsError::illegal(format!("Failed to parse long parameter [version] with value [{v}]")))?;
        let other = match req.param("version_type") {
            None | Some("internal" | "external" | "external_gt" | "external_gte") => ver != v,
            Some(other) => return Err(EsError::illegal(format!("No version type match [{other}]"))),
        };
        if other {
            let why =
                format!("[{id}]: version conflict, current version [{ver}] is different than the one provided [{v}]");
            return Err(EsError::new(409, "version_conflict_engine_exception", why));
        }
    }
    let kept = index.mapping();
    // (what `store: true` keeps does not depend on what the mapping leaves out of the source)
    let all = src;
    let src: &[u8] = &kept.source.of(src, None)?;
    let list = |s: &str| s.split(',').map(String::from).collect::<Vec<_>>();
    // the fields the mapping stores (`store: true`); `_source` then goes out only when it is asked for
    let stored = req.param("stored_fields").map(|names| {
        let whole: J = util::read_back(all, "the source of a document")?;
        let mapping = index.mapping();
        let reader = crate::present::Reader {
            mapping: &mapping,
            analyzers: &index.analyzers,
            index: &index.name,
            whole: None,
        };
        let mut out = serde_json::Map::new();
        // (a name that is there many times is read once)
        for name in list(names).into_iter().collect::<indexmap::IndexSet<_>>() {
            let field = mapping.get(&name).filter(|f| f.is_stored());
            let vals = field.map(|f| crate::present::values(&reader, f, &whole, None, false));
            if let Some(vals) = vals.filter(|v| !v.is_empty()) {
                out.insert(name, J::Array(vals));
            }
        }
        EsResult::Ok(out)
    });
    let stored = stored.transpose()?;
    let unasked = stored.is_some()
        && ["_source", "_source_includes", "_source_excludes", SOURCE_GIVEN]
            .iter()
            .all(|k| req.param(k).is_none())
        && !req
            .param("stored_fields")
            .is_some_and(|s| s.split(',').any(|n| n == "_source"));
    let filter = match unasked {
        true => search::SourceFilter::None,
        // (what is asked is read, and its errors told, also where there is none)
        false => match (asked_source(req)?, kept.source.is_there()) {
            (_, false) => search::SourceFilter::None,
            (f, true) => f,
        },
    };
    let mut b = json!({"_index": index.name, "_id": id, "_version": ver, "_seq_no": seq, "_primary_term": 1});
    // (without `_source` Elasticsearch loads no stored metadata fields)
    let routing = match filter {
        search::SourceFilter::None if stored.is_none() => None,
        _ => routing,
    };
    if let Some(r) = routing {
        b["_routing"] = J::String(r.to_string());
    }
    b["found"] = J::Bool(true);
    // an index with vector fields returns `_source` without them, or with them read back
    let vectors = if index.has_vectors.load(std::sync::atomic::Ordering::Relaxed) {
        let exclude = req.param("_source_exclude_vectors").map(|x| x != "false");
        crate::vectors::hit_source(index, src, &filter, exclude)?
    } else {
        None
    };
    // (the whole `_source` goes out as it was sent in)
    let shown = match (vectors, &filter, std::str::from_utf8(src)) {
        (Some(s), ..) => Some(s),
        (None, search::SourceFilter::None, _) => None,
        (None, search::SourceFilter::All, Ok(t)) => Some(util::raw_json(t.trim())),
        _ => search::filter_source(&util::read_back(src, "the source of a document")?, &filter),
    };
    if let Some(s) = shown {
        b["_source"] = s;
    }
    if let Some(fields) = stored.filter(|f| !f.is_empty()) {
        b["fields"] = J::Object(fields);
    }
    ok(b)
}

/// Reads the body of `_update` before anything is done; the text to carry out, with the `_source` that the URL asks for
/// if the body itself asks for none.
pub(crate) fn update_text(req: &Request, cas: Option<(u64, u64)>, retries: u32) -> EsResult<Vec<u8>> {
    use crate::updates;
    if req.body.is_empty() {
        updates::invalid(&updates::Asked::default().lacks(true, cas, retries))?;
    }
    let asked = crate::memgov::stoppable(|| updates::look(&req.body))?;
    updates::invalid(&asked.lacks(true, cas, retries))?;
    let source = source_of_url(req).filter(|_| !asked.source);
    Ok(updates::text(&req.body, asked, source)?.unwrap_or_else(|| req.body.clone()))
}

/// Looks through the updates of a bulk request: one that is no update refuses all of it, before anything is done.
pub(crate) fn check_updates(req: &Request, default_index: bool) -> EsResult<()> {
    use crate::updates;
    let has = |what: &[u8]| memchr::memmem::find(&req.body, what).is_some();
    if !has(b"\"update\"") && !has(b"\"delete\"") {
        return Ok(());
    }
    let mut lines = crate::bulkline::lines(&req.body);
    let mut lacks = Vec::new();
    while let Some((n, line)) = lines.next() {
        if let Some((_, index, _)) = simple_action_line(line) {
            if index.is_none() && !default_index {
                lacks.push("index is missing".to_string());
            }
            lines.next();
            continue;
        }
        // (a line that is no action is refused where the actions are read: what is before it was looked through)
        let Ok((action, m)) = crate::bulkline::action(n, line) else {
            break;
        };
        if m.get("_index").and_then(J::as_str).is_none() && !default_index {
            lacks.push("index is missing".to_string());
        }
        let id = m.get("_id").filter(|x| !x.is_null()).map(|x| x.to_string());
        match action {
            "index" | "create" => {
                lines.next();
            }
            "delete" if id.is_none() => lacks.push("id is missing".to_string()),
            "delete" => {}
            "update" => {
                let cas = Server::cas_meta(&m, action, id.as_deref())?;
                let retries = util::retries(m.get("retry_on_conflict"))?;
                source_of_line(req, &m, n)?;
                let Some((_, body)) = lines.next() else { break };
                let asked = crate::memgov::stoppable(|| updates::look(body))?;
                lacks.extend(asked.lacks(id.is_some(), cas, retries));
            }
            _ => break,
        }
    }
    updates::invalid(&lacks)
}

/// The `_source` an update of a bulk request answers with, if its line or the URL asks for one: it goes before that of
/// its body. `n`: the number of the line.
pub(crate) fn source_of_line(req: &Request, line: &J, n: usize) -> EsResult<Option<J>> {
    match line.get("_source") {
        None | Some(J::Null) => Ok(source_of_url(req)),
        Some(J::Array(_)) => Err(EsError::illegal(format!(
            "Malformed action/metadata line [{n}], expected a simple value for field [_source] but found [START_ARRAY]"
        ))),
        Some(s) => match search::parse_source(Some(s)) {
            Err(e) if e.typ == "parsing_exception" => Err(EsError::because(
                400,
                "parse_exception",
                "could not parse bulk request body".into(),
                e,
            )),
            r => r.map(|_| Some(s.clone())),
        },
    }
}

fn too_many_tokens(limit: usize) -> EsError {
    EsError::new(
        400,
        "status_exception",
        format!(
            "The number of tokens produced by calling _analyze has exceeded the allowed maximum of [{limit}]. This limit \
             can be set by changing the [index.analyze.max_token_count] index level setting."
        ),
    )
}

fn aliases_missing(names: &[String]) -> EsError {
    let why = format!("aliases [{}] missing", names.join(", "));
    let mut e = EsError::new(404, "aliases_not_found_exception", why);
    let id = match names {
        [one] => json!(one),
        all => json!(all),
    };
    e.extra.push(("resource.type".into(), "aliases".into()));
    e.extra.push(("resource.id".into(), id));
    e
}

/// The aliases of each of the indices `list` that the caller may see and that are `wanted`, as the API shows them. An alias
/// is looked at once, however many indices there are.
fn aliases_of(cat: &Catalog, list: &[Arc<Index>], wanted: impl Fn(&str) -> bool) -> HashMap<String, Map<String, J>> {
    let asked: std::collections::HashSet<&str> = list.iter().map(|i| i.name.as_str()).collect();
    let mut out: HashMap<String, Map<String, J>> = HashMap::new();
    for (a, members) in &cat.aliases {
        if !wanted(a) || !crate::scope::visible(cat, a) {
            continue;
        }
        for (i, meta) in members.iter().filter(|(i, _)| asked.contains(i.as_str())) {
            out.entry(i.clone()).or_default().insert(a.clone(), meta.shown());
        }
    }
    out
}

/// The replicas that the settings of a new index ask for.
pub(crate) fn replicas_in(settings: &J) -> u32 {
    let mut flat = Default::default();
    crate::mapping::flatten_settings("", settings, &mut flat);
    let given = flat.get("index.number_of_replicas");
    let n = given.and_then(|x| x.as_u64().or_else(|| x.as_str()?.parse().ok()));
    n.map_or(1, |n| n.min(u32::MAX as u64) as u32)
}

/// The body of a mapping request, which has to have one.
pub(crate) fn mapping_body(req: &Request) -> EsResult<J> {
    if req.body.is_empty() {
        return Err(EsError::new(400, "parse_exception", "request body is required"));
    }
    let body = body_json(req)?;
    crate::mapcheck::check(&body)?;
    Ok(body)
}

/// Takes the contexts out that `which` is true of. Who gets them lets them go without the lock of the table: the last one
/// to hold a segment removes its files.
fn take_out<T>(m: &mut HashMap<String, T>, which: impl Fn(&T) -> bool) -> Vec<T> {
    m.extract_if(|_, v| which(v)).map(|(_, v)| v).collect()
}

fn expired<T: HasExpiry>(m: &mut HashMap<String, T>) -> Vec<T> {
    let now = Instant::now();
    take_out(m, |v| v.expires() <= now)
}

/// What Elasticsearch requires of the body of `_bulk` before it reads a line: there is one, and it ends with a newline.
pub(crate) fn check_bulk_body(req: &Request) -> EsResult<()> {
    if req.body.is_empty() {
        return Err(EsError::new(400, "parse_exception", "request body is required"));
    }
    if req.body.last() != Some(&b'\n') {
        return Err(EsError::illegal(
            "The bulk request must be terminated by a newline [\\n]",
        ));
    }
    if req.body.iter().all(|b| b.is_ascii_whitespace()) {
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: no requests added;",
        ));
    }
    Ok(())
}

/// The settings of a request to update them; Elasticsearch refuses one without any.
pub(crate) fn settings_to_update(body: &J) -> EsResult<&J> {
    let s = body.get("settings").unwrap_or(body);
    let mut flat = crate::btree::BTreeMap::new();
    crate::mapping::flatten_settings("", s, &mut flat);
    if flat.is_empty() && s.as_object().is_none_or(|o| o.is_empty()) {
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: no settings to update;",
        ));
    }
    Ok(s)
}

/// The body of a request that takes an object, or `null` without a body: a body that holds something else
/// fails as in Elasticsearch, which reads it with the parser of a search source.
pub(crate) fn object_body(req: &Request) -> EsResult<J> {
    if req.body.is_empty() {
        return Ok(J::Null);
    }
    let Some(at) = req.body.iter().position(|b| !b.is_ascii_whitespace()) else {
        let mut e = EsError::parsing("Expected [START_OBJECT] but found [null]");
        e.extra.push(("line".into(), json!(1)));
        e.extra.push(("col".into(), json!(0)));
        return Err(e);
    };
    let v = body_json(req)?;
    if v.is_object() {
        return Ok(v);
    }
    let before = &req.body[..at];
    let line = 1 + before.iter().filter(|b| **b == b'\n').count();
    let col = 1 + at - before.iter().rposition(|b| *b == b'\n').map_or(0, |p| p + 1);
    let mut e = EsError::parsing(format!(
        "Expected [START_OBJECT] but found [{}]",
        crate::vectors::token_name(&v)
    ));
    e.extra.push(("line".into(), json!(line)));
    e.extra.push(("col".into(), json!(col)));
    Err(e)
}

/// Refuses a parameter that the endpoint does not know.
pub(crate) fn only_parameters(req: &Request, known: &[&str]) -> EsResult<()> {
    let all = ["pretty", "human", "error_trace", "filter_path", "format"];
    let named = |k: &str| known.contains(&k) || all.contains(&k);
    match req.query.iter().find(|(k, _)| !named(k)) {
        None => Ok(()),
        Some((k, _)) => {
            let why = format!("request [{}] contains unrecognized parameter: [{k}]", req.path);
            Err(EsError::illegal(why))
        }
    }
}

/// A parameter that is `true` or `false`, and nothing else.
pub(crate) fn strict_flag(req: &Request, name: &str, unless: bool) -> EsResult<bool> {
    match req.param(name) {
        None => Ok(unless),
        Some("" | "true") => Ok(true),
        Some("false") => Ok(false),
        Some(v) => Err(EsError::illegal(format!(
            "Failed to parse value [{v}] as only [true] or [false] are allowed."
        ))),
    }
}

pub(crate) fn body_json(req: &Request) -> EsResult<J> {
    if req.body.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(J::Null);
    }
    crate::memgov::stoppable(|| crate::jsonin::from_slice(&req.body))
        .map_err(|e| EsError::x_content(format!("[1:{}] Failed to parse request body: {e}", e.column())))
}

type RawJson = Box<serde_json::value::RawValue>;

/// Reads a catalog as [`Server::write_catalog`] writes it: `each` gets the names that lead to an entry (an index, an
/// alias, a template, a document) and its text, one after another. A tree or a text of everything beside the catalog may
/// be more than the memory has, and then the server would never start again.
fn read_catalog(
    file: impl std::io::Read,
    each: &mut dyn FnMut(&[String], &str) -> serde_json::Result<()>,
) -> serde_json::Result<()> {
    use serde::de::{DeserializeSeed, Deserializer, Error, MapAccess, Visitor};
    /// Maps in one another; the entries are those of the `below`th map from here.
    struct Level<'f> {
        path: &'f mut Vec<String>,
        below: Option<usize>,
        each: &'f mut dyn FnMut(&[String], &str) -> serde_json::Result<()>,
    }
    impl<'de> DeserializeSeed<'de> for Level<'_> {
        type Value = ();
        fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            if self.below == Some(0) {
                let text: RawJson = serde::Deserialize::deserialize(d)?;
                return (self.each)(self.path, text.get()).map_err(D::Error::custom);
            }
            d.deserialize_map(self)
        }
    }
    impl<'de> Visitor<'de> for Level<'_> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a catalog")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<(), A::Error> {
            while let Some(k) = m.next_key::<String>()? {
                let below = match (self.below, k.as_str()) {
                    (Some(n), _) => n - 1,
                    (None, "indices") => 1,
                    (None, "aliases" | "templates" | "meta") => 2,
                    (None, _) => 0,
                };
                self.path.push(k);
                m.next_value_seed(Level {
                    path: self.path,
                    below: Some(below),
                    each: self.each,
                })?;
                self.path.pop();
            }
            Ok(())
        }
    }
    let mut d = serde_json::Deserializer::from_reader(file);
    let top = Level {
        path: &mut Vec::new(),
        below: None,
        each,
    };
    top.deserialize(&mut d)?;
    d.end()
}

/// Puts an entry of the catalog that [`read_catalog`] found (all but indices) into `cat`.
fn read_entry(cat: &mut Catalog, path: &[String], text: &str) -> serde_json::Result<()> {
    // (who made it may come back: it is kept for them)
    let unknown = || {
        let why = "it was written by a version that knows more of it";
        Err(<serde_json::Error as serde::de::Error>::custom(why))
    };
    match path {
        // (index by index: the text has the filter of an alias for each of them, the memory has it once)
        [what, a, i] if what == "aliases" => {
            let mut m: AliasMeta = util::read_deep(text.as_bytes())?;
            let members = cat.aliases.entry(a.clone()).or_default();
            if let Some(last) = members.values().next_back() {
                m.share_with(last);
            }
            members.insert(i.clone(), m);
        }
        [what, kind, n] if what == "templates" => {
            let Some(of) = cat.templates.of(kind) else {
                return unknown();
            };
            of.insert(n.clone(), util::read_deep(text.as_bytes())?);
        }
        [what, section, n] if what == "meta" => {
            let d = util::read_deep(text.as_bytes())?;
            cat.meta.entry(section.clone()).or_default().insert(n.clone(), d);
        }
        _ => return unknown(),
    }
    Ok(())
}

/// Whether the catalog has an entry at `path`, as [`read_entry`] puts it there.
fn is_there(cat: &Catalog, path: &[String]) -> bool {
    match path {
        [what, a, i] if what == "aliases" => cat.aliases.get(a).is_some_and(|m| m.contains_key(i)),
        [what, kind, n] if what == "templates" => cat.templates.has(kind, n),
        [what, section, n] if what == "meta" => cat.meta.get(section).is_some_and(|m| m.contains_key(n)),
        _ => false,
    }
}

/// Whether a request may be ended at any allocation until it changes something (see `memgov::request`): all but those of
/// the other nodes that change something, which are parts of a write that has begun.
pub(crate) fn may_end(req: &Request) -> bool {
    let segments = req.segments();
    let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
    match parts.as_slice() {
        ["_internal", "shard", what] => matches!(
            *what,
            "query" | "dfs" | "fetch" | "rows" | "suggest" | "numbers" | "segments" | "textstats" | "get" | "about"
        ),
        ["_internal", ..] => false,
        _ => true,
    }
}

/// For tests: a request that only reads, and yet began to change something on the way ([`crate::memgov::commit`]), could
/// not be refused from there on. What such a request changes it does [`crate::memgov::apart`]. (The next page of a
/// scroll is a change, the last thing its request does.)
#[cold]
fn told_of_change(req: &Request) {
    let segments = req.segments();
    let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
    let reads = crate::auth::required_role(&req.method, &parts) == crate::auth::Role::Read;
    if reads && !parts.contains(&"scroll") {
        eprintln!(
            "{} {} {} only reads and has changed something",
            crate::memgov::UNSTOPPABLE,
            req.method,
            crate::util::shortened(&req.path)
        );
    }
}

/// Before the first of `n` indices is given a copy of `v` to keep: all of them get it, or none.
pub(crate) fn check_copies(v: &J, n: usize) -> EsResult<()> {
    // (twice: in the index, and beside what it replaces)
    let bytes = util::json_heap(v).saturating_mul(2 * n);
    if bytes < 1 << 20 {
        return Ok(());
    }
    crate::memgov::check_room(bytes, "<metadata>")?;
    crate::memgov::granted(bytes);
    Ok(())
}

/// Whether a request is a search, which Elasticsearch, too, cancels when its client is gone. (An async search has none; it
/// runs as the search it stands for, for the one who may delete it.)
fn ends_with_its_client(req: &Request) -> bool {
    let segments = req.segments();
    let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
    let parts = match &parts[..] {
        [first, rest @ ..] if crate::util::names_indices(first) => rest,
        all => all,
    };
    match parts {
        ["_search" | "_msearch"] | ["_search" | "_msearch", "template"] | ["_search", "scroll", ..] => {
            // (closing one is no search)
            req.method != "DELETE"
        }
        ["_count" | "_query" | "_sql" | "_knn_search" | "_terms_enum" | "_field_caps"] | ["_sql", "translate"] => true,
        // (these change nothing either, and may take long)
        ["_mget" | "_mtermvectors" | "_rank_eval"] => true,
        [name, ..] if matches!(*name, "_mvt" | "_termvectors" | "_explain" | "_validate") => true,
        [.., "_eql", "search"] => true,
        // (a part of a search of another node)
        ["_internal", "shard", "query" | "fetch" | "rows" | "dfs" | "suggest"] => true,
        _ => false,
    }
}

/// Whether what a request reads counts for the fields of the indices ([`crate::usage`]).
fn reads_documents(req: &Request) -> bool {
    let segments = req.segments();
    let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
    match &parts[..] {
        ["_internal", "shard", "get" | "mget"] => true,
        [_, "_doc" | "_source", _] => matches!(req.method.as_str(), "GET" | "HEAD"),
        _ => ends_with_its_client(req),
    }
}

/// Runs a part of a request that changes nothing: it may end at any allocation, with an error.
pub(crate) fn guarded_reading<T>(f: impl FnOnce() -> EsResult<T>) -> EsResult<T> {
    crate::memgov::guarded(|| crate::memgov::stoppable(f))
}

/// Whether an operation was refused only for now, for want of memory: its client sends it again.
pub(crate) fn short_of_memory(e: &EsError) -> bool {
    e.status == 429
        && matches!(
            e.typ.as_str(),
            "circuit_breaking_exception" | "es_rejected_execution_exception"
        )
}

use crate::util::parse_keep_alive;

/// `index.max_result_window` of the strictest target (Elasticsearch checks it per index).
pub(crate) fn check_result_window(targets: &[Target], req: &SearchReq, scroll: bool) -> EsResult<()> {
    let mut max = usize::MAX;
    let mut last: Option<&Arc<Index>> = None;
    for t in targets {
        // shards of one index are adjacent: its settings are read once
        if last.is_some_and(|i| Arc::ptr_eq(i, &t.index)) {
            continue;
        }
        last = Some(&t.index);
        max = max.min(t.index.settings.read().map(|s| s.max_result_window).unwrap_or(10_000));
    }
    enforce_result_window(if max == usize::MAX { 10_000 } else { max }, req, scroll)
}

/// Elasticsearch raises the window limits on the shards, so a client sees them as a failed query phase
/// (`search_phase_execution_exception` with the `illegal_argument_exception` as the cause); request validation
/// errors stay as they are.
pub(crate) fn window_error(e: EsError, index: &str) -> EsError {
    if e.typ == "illegal_argument_exception" {
        EsError::shard_failure(e, index)
    } else {
        e
    }
}

/// An alias filter must be a valid query.
pub(crate) fn check_alias_filter(alias: &str, f: &J) -> EsResult<()> {
    crate::painless::from_client(f)?;
    SearchReq::parse(&json!({ "query": f }), &[])
        .map(|_| ())
        .map_err(|mut e| {
            // (the place is counted in the filter alone, as Elasticsearch prints it)
            e.place(&serde_json::to_vec(f).unwrap_or_default());
            let mut out = EsError::illegal(format!("failed to parse filter for alias [{alias}]"));
            out.extra.push(("caused_by".into(), J::Object(e.cause())));
            out
        })
}

/// Elasticsearch parses some queries (`query_string`) and compiles scripts on the shards: their errors fail the shards.
fn shard_parse_error(e: EsError, targets: &[Target]) -> EsError {
    match made_on_shards(&e) {
        true => shard_error(e, targets),
        false => e,
    }
}

/// Whether Elasticsearch finds the error of a request only when a shard makes the query or the sort.
pub(crate) fn made_on_shards(e: &EsError) -> bool {
    match e.typ.as_str() {
        "query_shard_exception" => true,
        "script_exception" => e.reason == "compile error",
        "illegal_argument_exception" => e.reason.starts_with("script_lang not supported"),
        "parse_exception" => e.reason.contains("[GeoDistanceSort]"),
        _ => false,
    }
}

/// The error of a shard as one of its index: a query names it in its errors.
pub(crate) fn in_index(e: EsError, index: &str, uuid: &str) -> EsError {
    let mut e = if e.typ == "number_format_exception" {
        let mut q = EsError::new(
            400,
            "query_shard_exception",
            format!("failed to create query: {}", e.reason),
        );
        let mut cause = serde_json::Map::new();
        cause.insert("type".into(), J::String(e.typ.clone()));
        cause.insert("reason".into(), J::String(e.reason));
        q.extra.push(("caused_by".into(), J::Object(cause)));
        q
    } else {
        e
    };
    if e.typ == "query_shard_exception" && !e.extra.iter().any(|(k, _)| k == "index") {
        // (before its cause, as Elasticsearch prints them)
        let at = e
            .extra
            .iter()
            .position(|(k, _)| k == "caused_by")
            .unwrap_or(e.extra.len());
        e.extra.insert(at, ("index".into(), J::String(index.into())));
        e.extra.insert(at, ("index_uuid".into(), J::String(uuid.into())));
    }
    e
}

pub(crate) fn shard_error(e: EsError, targets: &[Target]) -> EsError {
    shard_error_in(
        e,
        targets.first().map(|t| (t.index.name.as_str(), t.index.uuid.as_str())),
    )
}

/// The error of a search all shards of which failed. `first`: the name and the uuid of the first index searched.
pub(crate) fn shard_error_in(e: EsError, first: Option<(&str, &str)>) -> EsError {
    if e.at_request {
        return e;
    }
    let e = match first {
        Some((index, uuid)) => in_index(e, index, uuid),
        None => e,
    };
    if !matches!(
        e.typ.as_str(),
        "illegal_argument_exception"
            | "script_exception"
            | "query_shard_exception"
            | "null_pointer_exception"
            | "unsupported_operation_exception"
    ) && !made_on_shards(&e)
    {
        return e;
    }
    // (the error of a shard names its index: the first one of the request may be another)
    let index = e
        .extra
        .iter()
        .find(|(k, _)| k == "index")
        .and_then(|(_, i)| i.as_str())
        .map(String::from);
    if let Some(index) = index.filter(|_| e.typ == "query_shard_exception") {
        return EsError::shard_failure(e, &index);
    }
    EsError::shard_failure(e, first.map_or("", |f| f.0))
}

/// The parameter with which `_mget` asks for the `_source` of one of its documents, as JSON.
pub(crate) const SOURCE_GIVEN: &str = "_source(given)";

/// What the parameters of a request say of `_source`, as a body would say it. Everything that takes these parameters
/// reads them here.
fn source_of_url(req: &Request) -> Option<J> {
    if let Some(given) = req.param(SOURCE_GIVEN) {
        return crate::jsonin::from_str(given).ok();
    }
    // (as Java splits: there are no empty names at the end)
    let list = |s: &str| -> Vec<J> {
        match s.trim_end_matches(',') {
            "" => Vec::new(),
            s => s.split(',').map(J::from).collect(),
        }
    };
    let (all, shown, hidden) = (
        req.param("_source"),
        req.param("_source_includes"),
        req.param("_source_excludes"),
    );
    if all.is_none() && shown.is_none() && hidden.is_none() {
        return None;
    }
    if all == Some("false") {
        return Some(J::Bool(false));
    }
    let shown = shown.or(all.filter(|a| *a != "true")).map(list).unwrap_or_default();
    let hidden = hidden.map(list).unwrap_or_default();
    Some(match shown.is_empty() && hidden.is_empty() {
        true => J::Bool(true),
        false => json!({"includes": shown, "excludes": hidden}),
    })
}

/// What a scroll cannot be made of.
pub(crate) fn check_scroll(search: &SearchReq, body: &J, req: &Request) -> EsResult<()> {
    let counted = match req.param("track_total_hits") {
        Some(t) => matches!(t, "" | "true"),
        None => matches!(&body["track_total_hits"], J::Null | J::Bool(true)) || body["track_total_hits"] == "true",
    };
    let wrong = [
        (
            !counted,
            "disabling [track_total_hits] is not allowed in a scroll context",
        ),
        (search.from > 0, "using [from] is not allowed in a scroll context"),
        (search.size == 0, "[size] cannot be [0] in a scroll context"),
        (
            !search.rescore.is_empty(),
            "using [rescore] is not allowed in a scroll context",
        ),
        (
            body.get("search_after").is_some_and(|a| !a.is_null()),
            "[search_after] cannot be used in a scroll context",
        ),
        (search.collapse.is_some(), "cannot use `collapse` in a scroll context"),
        (
            matches!(req.param("request_cache"), Some("" | "true")),
            "[request_cache] cannot be used in a scroll context",
        ),
        (
            search.from > 0 && body.get("search_after").is_some_and(|a| !a.is_null()),
            "[from] parameter must be set to 0 when [search_after] is used",
        ),
    ];
    let all: String = (wrong.iter().filter(|(is, _)| *is).enumerate())
        .map(|(i, (_, why))| format!("{}: {why};", i + 1))
        .collect();
    match all.is_empty() {
        true => Ok(()),
        false => Err(EsError::new(
            400,
            "action_request_validation_exception",
            format!("Validation Failed: {all}"),
        )),
    }
}

/// Puts the number of all hits into an answer: the pages of a scroll tell what was counted for the first one.
pub(crate) fn with_total(out: &mut J, total: &J) {
    if let Some(hits) = out.get_mut("hits").and_then(J::as_object_mut) {
        let rest = std::mem::take(hits);
        hits.insert("total".into(), total.clone());
        hits.extend(rest.into_iter().filter(|(k, _)| k != "total"));
    }
}

/// What `_count` searches for, and whether it may end early.
pub(crate) fn count_body(req: &Request) -> EsResult<(J, bool)> {
    let body = object_body(req)?;
    if let Some(k) = body.as_object().and_then(|o| o.keys().find(|k| *k != "query")) {
        return Err(EsError::parsing(format!("request does not support [{k}]")).at_key(k));
    }
    let q = crate::querystring::from_url(&req.query)
        .or_else(|| body.get("query").cloned())
        .unwrap_or(json!({"match_all": {}}));
    let mut out = json!({"query": q, "size": 0, "track_total_hits": true, "sort": ["_doc"]});
    if let Some(s) = req.param("min_score") {
        let n: f32 = s
            .parse()
            .map_err(|_| EsError::illegal(format!("Failed to parse float parameter [min_score] with value [{s}]")))?;
        out["min_score"] = json!(n);
        // (without the scores nothing would be cut)
        out["sort"] = json!(["_score"]);
    }
    let Some(t) = req.param("terminate_after") else {
        return Ok((out, false));
    };
    let n: i32 = t.parse().map_err(|_| {
        EsError::illegal(format!(
            "Failed to parse int parameter [terminate_after] with value [{t}]"
        ))
    })?;
    if n < 0 {
        return Err(EsError::illegal("terminateAfter must be > 0"));
    }
    out["terminate_after"] = json!(n);
    Ok((out, n > 0))
}

/// The answer of `_count`; `ends`: as [`count_body`] tells.
pub(crate) fn counted(out: &J, shards: J, ends: bool) -> EsResult<Response> {
    let n = out["hits"]["total"]["value"].as_u64().unwrap_or(0);
    let mut answer = Map::new();
    if ends {
        answer.insert("terminated_early".into(), json!(out["terminated_early"] == true));
    }
    answer.insert("count".into(), n.into());
    answer.insert("_shards".into(), shards);
    ok(J::Object(answer))
}

/// The searches of a body of `_msearch`: the lines of their headers and bodies. An empty line in the place of a header is
/// one that says nothing; a header without a body is left out.
fn msearch_pairs(req: &Request, template: bool) -> EsResult<Vec<(&[u8], &[u8])>> {
    if req.body.is_empty() {
        let why = "request body or source parameter is required";
        return Err(EsError::new(400, "parse_exception", why));
    }
    let Some(whole) = req.body.strip_suffix(b"\n") else {
        return Err(EsError::illegal(
            "The msearch request must be terminated by a newline [\n]",
        ));
    };
    if let Some(n) = req.param("max_concurrent_searches") {
        let n: i32 = n.parse().map_err(|_| {
            EsError::illegal(format!(
                "Failed to parse int parameter [max_concurrent_searches] with value [{n}]"
            ))
        })?;
        if n < 1 {
            return Err(EsError::illegal("maxConcurrentSearchRequests must be positive"));
        }
    }
    let mut lines = whole.split(|b| *b == b'\n').map(|l| l.trim_ascii());
    let mut out = Vec::new();
    while let (Some(header), Some(body)) = (lines.next(), lines.next()) {
        if body.is_empty() && !template {
            return Err(EsError::parsing("Expected [START_OBJECT] but found [null]"));
        }
        out.push((header, body));
    }
    match out.is_empty() {
        true => Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: no requests added;",
        )),
        false => Ok(out),
    }
}

/// The window rule: `from + size` for a plain or `search_after` request, the batch size for a scroll
/// (a scroll does not page with `from`).
pub(crate) fn enforce_result_window(max: usize, req: &SearchReq, scroll: bool) -> EsResult<()> {
    // (what a request needs to be answered has limits of its own)
    let max = max.max(crate::join::own_window());
    if scroll {
        if req.from > 0 {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: using [from] is not allowed in a scroll context;",
            ));
        }
        if req.size > max {
            return Err(EsError::illegal(format!("Batch size is too large, size must be less than or equal to: [{max}] but was [{}]. Scroll batch sizes cost as much memory as result windows so they are controlled by the [index.max_result_window] index level setting.", req.size)));
        }
    } else if req.from.saturating_add(req.size) > max {
        return Err(EsError::illegal(format!("Result window is too large, from + size must be less than or equal to: [{max}] but was [{}]. See the scroll api for a more efficient way to request large data sets. This limit can be set by changing the [index.max_result_window] index level setting.", req.from.saturating_add(req.size))));
    }
    Ok(())
}

/// Shards a single node may hold (ES `cluster.max_shards_per_node`).
pub(crate) const MAX_SHARDS: u64 = 1000;

/// The indices whose aliases a request changes: by their own names, and those of data streams. Through an alias it would
/// reach what the filter of that alias hides.
fn own_indices(cat: &Catalog, expr: &str) -> EsResult<Vec<Arc<Index>>> {
    let list = cat.resolve_own(expr, false)?;
    match list.is_empty() {
        true => Err(EsError::index_not_found(expr)),
        false => Ok(list),
    }
}

pub(crate) fn alias_name_taken(name: &str) -> EsError {
    EsError::new(
        400,
        "invalid_alias_name_exception",
        format!("Invalid alias name [{name}]: an index, data stream, ESQL view, or ESQL dataset exists with the same name as the alias"),
    )
}

/// An alias has the name of no index, no data stream and no view: the index would hide it.
pub(crate) fn check_alias_name(cat: &Catalog, name: &str) -> EsResult<()> {
    let taken = |is_in: fn(&crate::index::MetaDocs, &str) -> bool| is_in(&cat.meta, name);
    if cat.indices.contains_key(name) || taken(crate::datastream::is_in) || taken(crate::esql::view::is_in) {
        return Err(alias_name_taken(name));
    }
    valid_alias_name(name)?;
    if name.len() > 255 {
        let short = util::shortened(name);
        return Err(EsError::new(
            400,
            "invalid_alias_name_exception",
            format!(
                "Invalid alias name [{short}]: index name is too long, ({} > 255)",
                name.len()
            ),
        ));
    }
    Ok(())
}

/// The parameters of one search of `_msearch`: those of its header, and those of the URL that it does not have.
fn msearch_params(req: &Request, header: &J) -> EsResult<Vec<(String, String)>> {
    let mut out: Vec<(String, String)> = Vec::new();
    let empty = serde_json::Map::new();
    for (k, v) in header.as_object().unwrap_or(&empty) {
        let name = match k.as_str() {
            "index" | "indices" => continue,
            "search_type" | "routing" | "preference" | "ignore_unavailable" | "allow_no_indices" => k.as_str(),
            "request_cache" | "requestCache" => "request_cache",
            "allow_partial_search_results" => "allow_partial_search_results",
            "ignoreUnavailable" => "ignore_unavailable",
            "allowNoIndices" => "allow_no_indices",
            "expand_wildcards" | "expandWildcards" => "expand_wildcards",
            // (these have no meaning for this server)
            "ignore_throttled" | "ignoreThrottled" | "ccs_minimize_roundtrips" | "project_routing" => continue,
            _ => {
                return Err(EsError::illegal(format!(
                    "key [{k}] is not supported in the metadata section"
                )))
            }
        };
        let text = match v {
            J::Null => continue,
            J::String(s) => s.clone(),
            J::Array(l) if name == "expand_wildcards" => l.iter().filter_map(J::as_str).collect::<Vec<_>>().join(","),
            other => other.to_string(),
        };
        if name == "search_type" && !matches!(text.as_str(), "query_then_fetch" | "dfs_query_then_fetch") {
            return Err(EsError::illegal(format!("No search type for [{text}]")));
        }
        out.push((name.to_string(), text));
    }
    for k in [
        "search_type",
        "ignore_unavailable",
        "allow_no_indices",
        "expand_wildcards",
        "routing",
        "typed_keys",
        "rest_total_hits_as_int",
    ] {
        if let (Some(v), false) = (req.param(k), out.iter().any(|(n, _)| n == k)) {
            out.push((k.to_string(), v.to_string()));
        }
    }
    Ok(out)
}

/// The name a part of a list leaves out: `-name` after a wildcard.
fn strip_not(part: &str, wild: bool) -> Option<&str> {
    part.strip_prefix('-').filter(|_| wild)
}

/// Blocks are for indices that are named one by one.
pub(crate) fn check_block_names(expr: &str) -> EsResult<()> {
    if expr.split(',').any(|p| p.contains('*') || p == "_all") {
        return Err(EsError::illegal("Wildcard expressions or all indices are not allowed"));
    }
    Ok(())
}

/// Whether none of what a context reads was closed since.
fn all_open(targets: &[Target]) -> bool {
    !targets.iter().any(|t| t.index.is_closed())
}

/// The indices a block is set for or taken from, and what is told of each: a closed one keeps the blocks it has.
pub(crate) fn blocked_each(mut list: Vec<Arc<Index>>, on: bool) -> (Vec<Arc<Index>>, Vec<J>) {
    let told = |i: &Arc<Index>| match on {
        true => json!({"name": i.name, "blocked": true}),
        false if i.is_closed() => {
            let mut e = EsError::index_closed(&i.name, &i.uuid).to_json();
            if let Some(o) = e.as_object_mut() {
                o.remove("status");
            }
            json!({"name": i.name, "exception": e})
        }
        false => json!({"name": i.name, "unblocked": true}),
    };
    let out = list.iter().map(told).collect();
    list.retain(|i| on || !i.is_closed());
    (list, out)
}

/// The answer to a block of no index at all.
pub(crate) fn no_blocks(on: bool) -> EsResult<Response> {
    match on {
        true => ok(json!({"acknowledged": true, "shards_acknowledged": false, "indices": []})),
        false => ok(json!({"acknowledged": true, "indices": []})),
    }
}

/// The index template in the body of a request, if it has one.
fn template_of(req: &Request) -> EsResult<Option<J>> {
    if req.body.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    let mut b = crate::templates::read(crate::templates::Kind::Index, body_json(req)?)?;
    if let Some(s) = b.get_mut("template").and_then(|t| t.get_mut("settings")) {
        crate::ixsettings::new(s)?;
    }
    Ok(Some(b))
}

/// The health of the indices that `_cat/indices` is asked for.
pub(crate) fn health_asked(req: &Request) -> EsResult<Option<&'static str>> {
    let Some(h) = req.param("health") else { return Ok(None) };
    let known = ["green", "yellow", "red"]
        .into_iter()
        .find(|k| k.eq_ignore_ascii_case(h));
    known
        .map(Some)
        .ok_or_else(|| EsError::illegal(format!("unknown cluster health status [{h}]")))
}

/// The better a status is the lower.
pub(crate) fn health_rank(status: &str) -> u8 {
    ["green", "yellow"].iter().take_while(|s| **s != status).count() as u8
}

/// The status that `_cluster/health` waits for, by its rank. What it is asked to tell is checked with it.
pub(crate) fn health_awaited(req: &Request) -> EsResult<Option<u8>> {
    if let Some(l) = req.param("level") {
        if !["cluster", "indices", "shards"].contains(&l.to_ascii_lowercase().as_str()) {
            return Err(EsError::illegal(format!(
                "level parameter must be one of [cluster] or [indices] or [shards] but was [{l}]"
            )));
        }
    }
    let Some(s) = req.param("wait_for_status") else {
        return Ok(None);
    };
    let s = s.to_ascii_lowercase();
    match s.as_str() {
        "green" | "yellow" | "red" => Ok(Some(health_rank(&s))),
        _ => Err(EsError::illegal(format!(
            "No enum constant org.elasticsearch.cluster.health.ClusterHealthStatus.{}",
            s.to_uppercase()
        ))),
    }
}

/// The longest time that a request waits for the cluster, whatever it asks for.
pub(crate) const LONGEST_WAIT: std::time::Duration = std::time::Duration::from_secs(3600);

/// How long `_cluster/health` waits for what it was asked to wait for.
pub(crate) fn health_timeout(req: &Request) -> EsResult<std::time::Duration> {
    let secs = std::time::Duration::from_secs;
    crate::params::timeout(req, secs(30), LONGEST_WAIT)
}

/// Refuses keys and values of an action of `_aliases` that would do nothing.
fn check_action(action: &J) -> EsResult<()> {
    let names = ["index", "indices", "alias", "aliases"];
    for (kind, p) in action.as_object().into_iter().flatten() {
        let more: &[&str] = match kind.as_str() {
            "add" => &[
                "filter",
                "routing",
                "index_routing",
                "search_routing",
                "is_write_index",
                "is_hidden",
                "must_exist",
            ],
            "remove" | "remove_index" => &["must_exist"],
            _ => continue,
        };
        for (k, v) in p.as_object().into_iter().flatten() {
            let plain = v.is_string() || v.is_number();
            let fits = match k.as_str() {
                "index" | "alias" => plain || v.as_array().is_some_and(|l| l.iter().all(J::is_string)),
                "indices" | "aliases" => v.is_string() || v.as_array().is_some_and(|l| l.iter().all(J::is_string)),
                k if !more.contains(&k) => {
                    let all: Vec<&str> = names.iter().chain(more).copied().collect();
                    let hint = crate::query::did_you_mean(k, &all);
                    return Err(EsError::x_content(format!("[{kind}] unknown field [{k}]{hint}")));
                }
                "is_write_index" | "is_hidden" | "must_exist" => v.is_null() || crate::sparse::boolean(v).is_some(),
                "filter" => v.is_null() || v.is_object(),
                _ => v.is_null() || plain,
            };
            if !fits {
                return Err(EsError::x_content(format!("[{kind}] failed to parse field [{k}]")));
            }
        }
    }
    Ok(())
}

/// What else than a status `_cluster/health` waits for. (No shard ever moves here, and no task is pending.)
pub(crate) struct HealthWaits {
    nodes: Option<(&'static str, u64)>,
    /// `u64::MAX`: all of them
    active: u64,
    no_initializing: bool,
}

impl HealthWaits {
    pub(crate) fn of(req: &Request) -> EsResult<HealthWaits> {
        let number = |s: &str| {
            let n = s.trim().parse::<u64>().ok().filter(|n| *n <= i32::MAX as u64);
            n.ok_or_else(|| EsError::new(400, "number_format_exception", format!("For input string: \"{s}\"")))
        };
        let nodes = match req.param("wait_for_nodes") {
            None | Some("") => None,
            Some(s) => {
                let named = [("ge(", ">="), ("le(", "<="), ("gt(", ">"), ("lt(", "<")];
                let named = named
                    .iter()
                    .find_map(|(w, op)| Some((*op, s.strip_prefix(w)?.strip_suffix(')')?)));
                let signs = [">=", "<=", ">", "<"];
                let signs = || signs.iter().find_map(|op| Some((*op, s.strip_prefix(op)?)));
                let (op, n) = named.or_else(signs).unwrap_or(("=", s));
                Some((op, number(n)?))
            }
        };
        let active = match req.param("wait_for_active_shards") {
            None | Some("") => 0,
            Some("all") => u64::MAX,
            Some(s) => number(s)?,
        };
        crate::snapshot::param_bool(req, "wait_for_no_relocating_shards", false)?;
        if let Some(e) = req.param("wait_for_events") {
            let known = ["immediate", "urgent", "high", "normal", "low", "languid"];
            if !known.contains(&e.to_ascii_lowercase().as_str()) {
                return Err(EsError::illegal(format!(
                    "No enum constant org.elasticsearch.common.Priority.{}",
                    e.to_uppercase()
                )));
            }
        }
        Ok(HealthWaits {
            nodes,
            active,
            no_initializing: crate::snapshot::param_bool(req, "wait_for_no_initializing_shards", false)?,
        })
    }

    /// Whether there is all of it: `total` shards, of which `active` are started and `initializing` are not yet.
    pub(crate) fn met(&self, nodes: u64, active: u64, total: u64, initializing: u64) -> bool {
        let enough = self.nodes.is_none_or(|(op, n)| match op {
            ">=" => nodes >= n,
            "<=" => nodes <= n,
            ">" => nodes > n,
            "<" => nodes < n,
            _ => nodes == n,
        });
        enough && active >= self.active.min(total) && !(self.no_initializing && initializing > 0)
    }
}

/// The shards of a point in time were chosen when it was opened.
pub(crate) fn check_pit_params(req: &Request) -> EsResult<()> {
    for k in ["routing", "preference"] {
        if req.param(k).is_some() {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                format!("Validation Failed: 1: [{k}] cannot be used with point in time;"),
            ));
        }
    }
    Ok(())
}

/// What Elasticsearch asks of the name of an alias.
pub(crate) fn valid_alias_name(name: &str) -> EsResult<()> {
    let why = if name.is_empty() {
        "must not be empty"
    } else if name.contains([' ', '"', '*', ',', '/', '<', '>', '?', '\\', '|']) {
        "must not contain the following characters [' ','\"','*',',','/','<','>','?','\\','|']"
    } else if name.contains('#') {
        "must not contain '#'"
    } else if name.contains(':') {
        "must not contain ':'"
    } else if name.starts_with(['_', '-', '+']) {
        "must not start with '_', '-', or '+'"
    } else if matches!(name, "." | "..") {
        "must not be '.' or '..'"
    } else {
        return Ok(());
    };
    let short = util::shortened(name);
    Err(EsError::new(
        400,
        "invalid_alias_name_exception",
        format!("Invalid alias name [{short}]: {why}"),
    ))
}

/// The aliases an index is made with: none has its own name.
pub(crate) fn check_own_aliases<'a>(name: &str, mut aliases: impl Iterator<Item = &'a String>) -> EsResult<()> {
    if aliases.any(|a| a == name) {
        return Err(EsError::illegal(format!(
            "alias name [{name}] self-conflicts with index name"
        )));
    }
    Ok(())
}

/// `index.max_shingle_diff` of settings by their names.
fn shingle_diff(flat: &crate::btree::BTreeMap<String, J>) -> Option<usize> {
    let v = flat.get("index.max_shingle_diff")?;
    let n = v.as_u64().or_else(|| v.as_str()?.trim().parse().ok())?;
    Some(n as usize)
}

/// Refuses settings that ask for the read block, which this server does not have: an index that seems to be blocked would
/// be read.
pub(crate) fn check_read_block(settings: &J) -> EsResult<()> {
    let mut flat = crate::btree::BTreeMap::new();
    crate::mapping::flatten_settings("", settings, &mut flat);
    if flat
        .iter()
        .any(|(k, v)| k.ends_with("blocks.read") && !v.is_null() && v != &json!(false) && v != &json!("false"))
    {
        return Err(EsError::unsupported("the index read block (index.blocks.read)"));
    }
    let shingles = shingle_diff(&flat);
    flat.get("index.analysis")
        .map_or(Ok(()), |a| crate::analysis::check_new(a, shingles))
}

pub fn valid_index_name(n: &str) -> EsResult<()> {
    let bad = n.is_empty()
        || n.starts_with(['-', '_', '+'])
        || n == "."
        || n == ".."
        || n.chars().any(|c| c.is_uppercase() || "\\/*?\"<>| ,#:".contains(c))
        || n.len() > 255;
    if bad {
        return Err(EsError::new(400, "invalid_index_name_exception", format!("Invalid index name [{n}], must be lowercase and must not contain the following characters [ , \", *, \\, <, |, ,, >, /, ?]")));
    }
    Ok(())
}

impl Server {
    pub fn new(
        conf: ServerConf,
        storage: Arc<dyn Storage>,
        cache: Arc<BlockCache>,
        pool: Arc<rayon::ThreadPool>,
        budget: Arc<rdb_common::mem::MemoryBudget>,
    ) -> Self {
        Server {
            conf,
            catalog: RwLock::default(),
            changing: Default::default(),
            storage,
            cache,
            pool,
            budget,
            pits: Mutex::new(HashMap::new()),
            scrolls: Mutex::new(HashMap::new()),
            node: rdb_common::sync::OnceLock::new(),
            kv: rdb_common::sync::OnceLock::new(),
            run_uuid: util::uuid(),
            snaps: Default::default(),
            saved: Mutex::default(),
            saved_changes: Default::default(),
            rollovers: Default::default(),
            lifecycle: Default::default(),
            unread: Default::default(),
            dashboard: Default::default(),
            me: Default::default(),
            journaled: Default::default(),
            transforms: Default::default(),
        }
        .started()
    }

    fn started(self) -> Self {
        crate::admin::mark_started();
        self
    }

    pub(crate) fn cat(&self) -> rdb_common::sync::RwLockReadGuard<'_, Arc<Catalog>> {
        match self.catalog.read() {
            Ok(c) => c,
            Err(p) => p.into_inner(),
        }
    }
    /// The catalog as it is now, for who looks at it more than once, or for long: it is not locked.
    pub(crate) fn catalog(&self) -> Arc<Catalog> {
        Arc::clone(&self.cat())
    }
    /// All indices at this moment.
    pub fn indices(&self) -> Vec<Arc<Index>> {
        self.cat().indices.values().cloned().collect()
    }
    pub(crate) fn cat_mut(&self) -> crate::index::CatalogWrite<'_> {
        crate::index::CatalogWrite::new(&self.catalog, &self.changing)
    }

    pub fn handle(&self, req: &Request) -> Response {
        let t = Instant::now();
        let mut changed = !may_end(req);
        let r = crate::memgov::guarded(|| match may_end(req) {
            true => crate::memgov::request(|| {
                let r = self.route(req);
                changed = crate::memgov::has_changed();
                if changed && crate::memgov::is_watched() {
                    told_of_change(req);
                }
                r
            }),
            false => self.route(req),
        });
        let short = r.as_ref().is_err_and(|e| e.typ == "circuit_breaking_exception");
        if short {
            crate::admin::TRIPPED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let mut resp = match r {
            Ok(r) => r,
            Err(mut e) => {
                e.place(&req.body);
                // `_count` reports a body that failed to parse as a parsing error of its own, at the same place
                if e.typ == "x_content_parse_exception" && e.wrap && req.path.ends_with("/_count") {
                    let pos = e.pos().unwrap_or_else(|| "1:1".into());
                    let (l, c) = pos.split_once(':').unwrap_or(("1", "1"));
                    let mut p = EsError::parsing("Failed to parse");
                    p.extra.push(("line".into(), json!(l.parse::<u64>().unwrap_or(1))));
                    p.extra.push(("col".into(), json!(c.parse::<u64>().unwrap_or(1))));
                    p.extra.push(("caused_by".into(), J::Object(e.cause())));
                    e = p;
                }
                crate::obs::count(
                    "errors_total",
                    &[("type", e.typ.as_str()), ("status", &e.status.to_string())],
                    1,
                );
                crate::http::refusal(&e)
            }
        };
        // (an error is whole, as in Elasticsearch)
        let refused = resp.status >= 400 && resp.body.starts_with(b"{\"error\"");
        if let Some(fp) = req.param("filter_path").filter(|f| !f.is_empty() && !refused) {
            let trace = crate::obs::current();
            let _t = crate::obs::timer(&trace, 0, "filter_path", || J::Null);
            let filtered = guarded_reading(|| {
                // (the answer as a tree, with the text it is read from beside it)
                crate::memgov::made(resp.body.len().saturating_mul(2), "<http_response>");
                Ok(match util::read_deep::<J>(&resp.body) {
                    // (a text of _cat may read as a number)
                    _ if !resp.content_type.starts_with("application/json") => None,
                    Ok(v) => Some(util::to_json_bytes(&filter_path(v, fp))),
                    Err(_) => None,
                })
            });
            match filtered {
                Ok(Some(body)) => resp.body = body,
                Ok(None) => {}
                // (what was done was done: the whole answer says so, too)
                Err(_) if changed => {}
                Err(e) => resp = crate::http::refusal(&e),
            }
        }
        if req.flag("pretty") && !resp.body.is_empty() && resp.content_type.starts_with("application/json") {
            // (with no room for it the answer stays as it is: the layout says nothing)
            if let Ok(body) = crate::pretty::pretty(&resp.body) {
                resp.body = body;
            }
        }
        if crate::obs::is_query(&req.method, &req.path) {
            use rdb_common::metrics::METRICS;
            METRICS.queries_total.inc();
            METRICS.query_seconds.observe(t.elapsed());
            if resp.status >= 400 {
                METRICS.queries_failed_total.inc();
            }
            if short {
                METRICS.queries_rejected_memory_total.inc();
            }
        }
        resp
    }

    /// Instantaneous values for /_prometheus/metrics: memory, caches, write pressure, indices, cluster.
    pub fn metric_gauges(&self) -> Vec<(&'static str, Vec<(&'static str, String)>, f64)> {
        let mut g: Vec<(&'static str, Vec<(&'static str, String)>, f64)> = Vec::new();
        g.push(("memory_tracked_bytes", vec![], self.budget.used() as f64));
        if let Some(rss) = crate::obs::process_rss() {
            g.push(("process_resident_bytes", vec![], rss as f64));
        }
        if let Some(fds) = crate::obs::open_fds() {
            g.push(("process_open_fds", vec![], fds as f64));
        }
        let (n, b, h, m, e) = crate::index::STRUCTS.stats();
        for (k, v) in [
            ("entries", n as f64),
            ("bytes", b as f64),
            ("hits", h as f64),
            ("misses", m as f64),
            ("evictions", e as f64),
        ] {
            g.push(("cache_stat", vec![("cache", "struct".into()), ("stat", k.into())], v));
        }
        if let Ok(c) = crate::search::REQ_CACHE.lock() {
            let (n, b, h, m, e) = c.stats();
            for (k, v) in [
                ("entries", n as f64),
                ("bytes", b as f64),
                ("hits", h as f64),
                ("misses", m as f64),
                ("evictions", e as f64),
            ] {
                g.push(("cache_stat", vec![("cache", "request".into()), ("stat", k.into())], v));
            }
        }
        g.push((
            "storage_healthy",
            vec![],
            if crate::objstore::STATS
                .healthy
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                1.0
            } else {
                0.0
            },
        ));
        g.push((
            "indexing_buffer_bytes",
            vec![],
            crate::index::PENDING_TOTAL.load(std::sync::atomic::Ordering::Relaxed) as f64,
        ));
        g.push((
            "indexing_buffer_budget_bytes",
            vec![],
            crate::index::PENDING_BUDGET
                .load(std::sync::atomic::Ordering::Relaxed)
                .min(1 << 50) as f64,
        ));
        g.extend(crate::memgov::gauges());
        let p = &*crate::util::PRESSURE;
        g.push(("indexing_pressure_bytes", vec![], p.used() as f64));
        g.push((
            "indexing_pressure_limit_bytes",
            vec![],
            p.limit.load(std::sync::atomic::Ordering::Relaxed) as f64,
        ));
        g.push((
            "indexing_pressure_rejections",
            vec![],
            p.rejected.load(std::sync::atomic::Ordering::Relaxed) as f64,
        ));
        // (whoever changes the catalog does not wait for what a write holds)
        let cat = Arc::clone(&self.cat());
        let state = self.node.get().map(|n| (n.sm.get(), &n.conf.id));
        for (name, i) in &cat.indices {
            if name.starts_with('.') {
                continue;
            }
            // (the copies apart: a sum over the nodes would count each document as often as it is kept)
            let routing = state
                .as_ref()
                .and_then(|(s, me)| Some((&s.indices.get(name)?.routing, *me)));
            let mut of = [(0usize, 0u64, 0u64); 2];
            let mut held = [false; 2];
            for sh in 0..i.shards.len() {
                let role = match (&state, routing) {
                    (None, _) => 0,
                    (_, Some((r, me))) => match r.get(sh) {
                        Some(r) if r.primary.as_ref() == Some(me) => 0,
                        Some(r) if r.replicas.contains(me) => 1,
                        _ => continue,
                    },
                    _ => continue,
                };
                held[role] = true;
                let (segs, docs, pending) = &mut of[role];
                let snap = i.shards[sh].snapshot();
                *segs += snap.segs.len();
                *docs += snap
                    .segs
                    .iter()
                    .map(|s| s.seg.idt.len() as u64 - s.deletes.as_ref().map_or(0, |d| d.len()))
                    .sum::<u64>();
                *pending += i.pending_docs(sh as u32) as u64;
            }
            for (role, (segs, docs, pending)) in of.into_iter().enumerate().filter(|(r, _)| held[*r]) {
                let labels = || {
                    let role = ["primary", "replica"][role];
                    vec![("index", name.clone()), ("role", role.to_string())]
                };
                g.push(("index_segments", labels(), segs as f64));
                g.push(("index_docs", labels(), docs as f64));
                g.push(("index_pending_docs", labels(), pending as f64));
            }
        }
        drop(cat);
        if let Some(b) = crate::obs::disk_used() {
            g.push(("disk_used_bytes", vec![], b as f64));
        }
        if let Some((all, free)) = crate::obs::disk_space() {
            g.push(("disk_size_bytes", vec![], all as f64));
            g.push(("disk_free_bytes", vec![], free as f64));
        }
        if let Some(at) = crate::tls::expires() {
            g.push(("tls_certificate_expires_seconds", vec![], at as f64));
        }
        if let Some(n) = self.node.get() {
            g.extend(n.metric_gauges());
        }
        crate::kvglue::gauges(self.node.get().map(|n| &**n), self.kv.get().map(|k| &**k), &mut g);
        g
    }

    /// A request the server makes to itself (the by-query APIs are built from search and bulk). It goes
    /// through the same routing as a client request, so in a cluster it reaches the right nodes.
    pub(crate) fn dispatch(&self, method: &str, path: &str, query: Vec<(String, String)>, body: &J) -> EsResult<J> {
        self.dispatch_raw(&Request {
            method: method.into(),
            path: path.into(),
            query,
            headers: vec![],
            body: if body.is_null() {
                Vec::new()
            } else {
                serde_json::to_vec(body).unwrap_or_default()
            },
        })
    }

    pub(crate) fn dispatch_raw(&self, req: &Request) -> EsResult<J> {
        self.answer_of(self.route_own(req)?)
    }

    /// The answer to a request of the server to itself.
    pub(crate) fn answer_of(&self, resp: Response) -> EsResult<J> {
        let v = guarded_reading(|| resp.tree())?;
        Self::unless_error(resp.status, v)
    }

    fn unless_error(status: u16, v: J) -> EsResult<J> {
        if status >= 400 {
            let e = &v["error"];
            let mut out = EsError::new(
                status,
                e["type"].as_str().unwrap_or("exception"),
                e["reason"].as_str().unwrap_or("internal request failed").to_string(),
            );
            // (what it comes from, and the shards it is of)
            let more = e.as_object().into_iter().flatten();
            let more = more.filter(|(k, _)| !matches!(k.as_str(), "type" | "reason" | "root_cause"));
            out.extra.extend(more.map(|(k, v)| (k.clone(), v.clone())));
            return Err(out);
        }
        Ok(v)
    }

    /// Whether a mapped file could not be read since there were `before` such pages, or since anybody looked: threads of
    /// the server's own read too, and whoever comes after them finds zeros. The indices of the files are closed, also of
    /// those that were found damaged as they were opened: who did that has an error already, and others have read nothing.
    pub(crate) fn has_unread(&self, before: u64) -> bool {
        use std::sync::atomic::{
            AtomicU64,
            Ordering::{AcqRel, Acquire},
        };
        static SEEN: AtomicU64 = AtomicU64::new(0);
        static NOTES: AtomicU64 = AtomicU64::new(0);
        let (now, notes) = (rdb_format::faults::count(), rdb_format::faults::notes());
        let unread = now != before || now != SEEN.load(Acquire);
        if !unread && notes == NOTES.load(Acquire) {
            return false;
        }
        let list: Vec<Arc<Index>> = self.cat().indices.values().cloned().collect();
        for f in &rdb_format::faults::files() {
            let of = |i: &&Arc<Index>| f.components().any(|c| c.as_os_str() == i.uuid.as_str());
            if let Some(i) = list.iter().find(of) {
                i.damaged(&f.to_string_lossy());
            }
        }
        SEEN.fetch_max(now, AcqRel);
        NOTES.fetch_max(notes, AcqRel);
        unread
    }

    /// A request of the server to itself: one that only reads may end alone, whatever the request it belongs to has
    /// changed already.
    pub(crate) fn route_own(&self, req: &Request) -> EsResult<Response> {
        let segments = req.segments();
        let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
        let unread = rdb_format::faults::count();
        let r = match crate::auth::required_role(&req.method, &parts) {
            crate::auth::Role::Read => guarded_reading(|| self.route(req)),
            _ => crate::memgov::guarded(|| self.route(req)),
        };
        match self.has_unread(unread) {
            true => Err(crate::index::unreadable()),
            false => r,
        }
    }

    /// What a request writes is on the disk before its answer goes out (see [`crate::journal`]).
    pub(crate) fn route(&self, req: &Request) -> EsResult<Response> {
        crate::journal::held(|| self.route_now(req))
    }

    fn route_now(&self, req: &Request) -> EsResult<Response> {
        // dynamic cluster settings may have changed on another node (cluster state) or by a request
        crate::admin::sync_cluster_settings(self);
        // date math index names (`<logs-{now/d}>`) in the first segment
        let first = req.path.trim_start_matches('/').split('/').next().unwrap_or_default();
        if first.contains('<') && !first.starts_with('_') {
            let resolved = crate::dmname::resolve_list(&first.replace("%2F", "/").replace("%25", "%"))?;
            // (the role was checked for the path as it was sent, where this segment is a name: it must stay one and
            // not become an endpoint, nothing, or two segments)
            if resolved.is_empty() || resolved.starts_with('_') {
                return Err(EsError::new(
                    400,
                    "invalid_index_name_exception",
                    format!("Invalid index name [{resolved}], must not be empty or start with '_'"),
                ));
            }
            let mut r = req.clone();
            let rest = &req.path.trim_start_matches('/')[first.len()..];
            r.path = format!("/{}{rest}", util::url_encode(&resolved));
            return self.route_resolved(&r);
        }
        self.route_resolved(req)
    }

    fn route_resolved(&self, req: &Request) -> EsResult<Response> {
        self.refuse_deep(req)?;
        let r = self.route_permitted(req)?;
        if !matches!(req.method.as_str(), "GET" | "HEAD") && r.status < 300 {
            let segments = req.segments();
            let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
            // (a write changes it too, when it makes an index or a data stream)
            let saved = self.saved_changes.load(std::sync::atomic::Ordering::SeqCst);
            if crate::auth::required_role(&req.method, &parts) >= crate::auth::Role::Admin
                || (self.node.get().is_none() && self.cat().changes != saved)
            {
                self.keep_catalog().map_err(|e| {
                    let why = format!("the change is made but not kept, a restart may undo it: {}", e.reason);
                    EsError::new(500, "exception", why)
                })?;
            }
        }
        Ok(r)
    }

    /// Refuses a deep body of a request that changes what the catalog or the masters keep, and one whose dotted names
    /// (`a.b.c`, as settings are kept and as fields are found) would be many times the body.
    fn refuse_deep(&self, req: &Request) -> EsResult<()> {
        if req.body.len() < 2 * util::MAX_KEPT_DEPTH || matches!(req.method.as_str(), "GET" | "HEAD") {
            return Ok(());
        }
        let segments = req.segments();
        let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
        // (the keys of a user are kept there too, whoever makes them)
        let kept = crate::auth::required_role(&req.method, &parts) >= crate::auth::Role::Admin
            || crate::apikeys::is_path(&parts);
        if parts.first() != Some(&"_internal") && kept {
            if util::deeper_than(&req.body, util::MAX_KEPT_DEPTH) {
                return Err(EsError::x_content(format!(
                    "[1:1] the request body is nested deeper than [{}] levels",
                    util::MAX_KEPT_DEPTH
                )));
            }
            // (what the catalog and the masters keep is copied while it is changed, and most of that cannot be refused)
            let most = match crate::memgov::GOV.ceiling() {
                0 => usize::MAX,
                c => (c / 16).max(16 << 20),
            };
            if util::tree_bytes(&req.body) > most {
                return Err(EsError::new(
                    429,
                    "circuit_breaking_exception",
                    format!("[<metadata>] the request body would take more than [{most}] bytes"),
                ));
            }
            let most = crate::mapping::most_path_bytes() + 2 * req.body.len();
            if util::names_bytes(&req.body) > most {
                return Err(EsError::x_content(format!(
                    "[1:1] the full names of the fields of the request body take more than [{most}] bytes"
                )));
            }
        }
        Ok(())
    }

    fn route_permitted(&self, req: &Request) -> EsResult<Response> {
        let limit = req.param("master_timeout").and_then(util::parse_duration);
        let routed = || self.route_of_client(req);
        let _usage = reads_documents(req).then(crate::usage::request);
        util::for_client(ends_with_its_client(req), || crate::raft::patient(limit, routed))
    }

    fn route_of_client(&self, req: &Request) -> EsResult<Response> {
        let segments = req.segments();
        let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
        if let Some(r) = crate::methods::wrong(req, &parts) {
            return Ok(r);
        }
        crate::params::check(req, &parts)?;
        let _options = crate::ixopts::enter_request(req)?;
        let permitted = crate::scope::gate(self, req)?;
        let req = permitted.as_ref().unwrap_or(req);
        let Some(n) = self.node.get() else {
            return self.route_local(req);
        };
        let segments = req.segments();
        let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
        crate::cluster::acknowledging(|| crate::cluster::route(n, req, &parts).unwrap_or_else(|| self.route_local(req)))
    }

    /// The catalog (indices: uuid, settings, mapping; aliases) as it is saved to disk, written as it is read: a tree or
    /// a text of all mappings beside the mappings themselves may be more than the memory has left.
    fn write_catalog(&self, w: &mut impl std::io::Write) -> std::io::Result<()> {
        #[derive(serde::Serialize)]
        struct One<'a> {
            settings: &'a Settings,
            mapping: &'a Mapping,
            generation: u64,
        }
        // (the lock is not held while the disk is written, and nothing is copied: this comes after the change)
        let cat = Arc::clone(&self.cat());
        w.write_all(b"{\"indices\":{")?;
        for (i, (name, index)) in cat.indices.iter().enumerate() {
            if i > 0 {
                w.write_all(b",")?;
            }
            serde_json::to_writer(&mut *w, name)?;
            w.write_all(b":")?;
            let settings = Arc::clone(&index.settings.read().unwrap_or_else(|p| p.into_inner()));
            let (generation, mapping) = index.mapping.stamped();
            serde_json::to_writer(
                &mut *w,
                &One {
                    settings: &settings,
                    mapping: &mapping,
                    generation,
                },
            )?;
        }
        w.write_all(b"},\"aliases\":")?;
        serde_json::to_writer(&mut *w, &cat.aliases)?;
        w.write_all(b",\"templates\":")?;
        serde_json::to_writer(&mut *w, &cat.templates)?;
        w.write_all(b",\"meta\":")?;
        serde_json::to_writer(&mut *w, &cat.meta)?;
        let mut unread = self.unread.lock().unwrap_or_else(|p| p.into_inner());
        // (one that was made anew holds, and an alias goes with its index)
        let gone = |path: &[String]| match path {
            [what, _, i] => what == "aliases" && !cat.indices.contains_key(i),
            _ => false,
        };
        unread.retain(|(path, _)| !is_there(&cat, path) && !gone(path));
        if !unread.is_empty() {
            w.write_all(b",\"unread\":")?;
            serde_json::to_writer(&mut *w, &*unread)?;
        }
        w.write_all(b"}")
    }

    /// Write the catalog (atomically: temp file + rename) if it changed since the last write.
    pub fn save_catalog(&self) -> EsResult<()> {
        // (one writer at a time, from reading the state to the rename: an older state never replaces a newer one)
        let mut last = self.saved.lock().unwrap_or_else(|p| p.into_inner());
        let failed = |e: std::io::Error| EsError::new(500, "exception", format!("catalog.json: {e}"));
        // (looked at before anything is written: who is asked twice a second does not write a text each time to see
        // that it is the same)
        let of = {
            let cat = self.cat();
            let settings = |i: &Index| Arc::clone(&i.settings.read().unwrap_or_else(|p| p.into_inner()));
            let all = cat.indices.values();
            (
                cat.changes,
                all.map(|i| (settings(i), i.mapping.generation())).collect::<Vec<_>>(),
            )
        };
        let same = |was: &(u64, Vec<(Arc<Settings>, u64)>)| {
            let mut both = was.1.iter().zip(&of.1);
            was.0 == of.0 && was.1.len() == of.1.len() && both.all(|(a, b)| Arc::ptr_eq(&a.0, &b.0) && a.1 == b.1)
        };
        if last.of.as_ref().is_some_and(same) {
            return Ok(());
        }
        // (printed once, on its way to the file; with the pieces of a buffer of one size each time, which are hashed)
        const PIECE: usize = 64 << 10;
        let file = CatalogFile {
            file: self.storage.create("catalog.json.tmp")?,
            digest: Digest::default(),
        };
        let mut w = std::io::BufWriter::with_capacity(PIECE, file);
        self.write_catalog(&mut w).map_err(failed)?;
        let done = w.into_inner().map_err(|e| failed(e.into_error()))?;
        // (what was changed and changed back is on the disk as it is)
        if last.digest == Some(done.digest.end()) {
            drop(done);
            let _ = self.storage.delete("catalog.json.tmp");
            self.saved_changes.store(of.0, std::sync::atomic::Ordering::SeqCst);
            last.of = Some(of);
            return Ok(());
        }
        done.file.finish()?;
        // (a rename that fails may have taken place: what is on disk is not known then, and the next save writes)
        *last = Saved::default();
        self.storage.rename("catalog.json.tmp", "catalog.json")?;
        // (of what was written: it may have changed since it was looked at)
        self.saved_changes.store(of.0, std::sync::atomic::Ordering::SeqCst);
        *last = Saved {
            digest: Some(done.digest.end()),
            of: Some(of),
        };
        Ok(())
    }

    /// Lets go of the indices and the pinned search contexts with the data left on disk: the server has stopped,
    /// nothing runs on it any more, and what was buffered is written out.
    pub fn close_data(&self) {
        let mut cat = self.cat_mut();
        for i in cat.indices.values() {
            i.keep_files();
        }
        *cat = Catalog::default();
        cat.put();
        if let Ok(mut m) = self.pits.lock() {
            m.clear();
        }
        if let Ok(mut m) = self.scrolls.lock() {
            m.clear();
        }
    }

    /// Open indices and their segments after a restart (single-node mode).
    pub fn load_catalog(&self) -> EsResult<usize> {
        // (all of it was accepted: no shortage of memory may leave any out)
        crate::memgov::acknowledged(|| self.read_catalog())
    }

    fn read_catalog(&self) -> EsResult<usize> {
        // (one that cannot be looked at is there all the same: the server must not begin anew over it)
        match self.storage.size("catalog.json") {
            Ok(_) => {}
            Err(rdb_common::Error::NotFound(_)) => return Ok(0),
            Err(e) => return Err(EsError::new(500, "exception", format!("catalog.json: {e}"))),
        }
        let bad = |e: serde_json::Error| EsError::new(500, "corrupt_state_exception", e.to_string());
        let file = crate::index::StoredFile::open(&*self.storage, "catalog.json")?;
        let mut cat = self.cat_mut();
        let mut failed = None;
        let entry = |cat: &mut Catalog, path: &[String], text: RawJson| {
            if let Err(e) = read_entry(cat, path, text.get()) {
                let (what, error) = (path.join("/"), e.to_string());
                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Error, "an entry of the catalog cannot be read: it is kept as it is, and does nothing"; entry = what.as_str(), error = error.as_str());
                let mut unread = self.unread.lock().unwrap_or_else(|p| p.into_inner());
                unread.push((path.to_vec(), text));
            }
        };
        let read = read_catalog(file, &mut |path, text| {
            match path {
                [what, n] if what == "indices" => {
                    if let Err(e) = self.load_index(&mut cat, n.clone(), text) {
                        failed = Some(e);
                        return Err(serde::de::Error::custom("an index cannot be opened"));
                    }
                    return Ok(());
                }
                // (they come last: what has the name by now holds)
                [what] if what == "unread" => {
                    for (path, text) in util::read_deep::<Vec<(Vec<String>, RawJson)>>(text.as_bytes())? {
                        if !is_there(&cat, &path) {
                            entry(&mut cat, &path, text);
                        }
                    }
                    return Ok(());
                }
                _ => entry(
                    &mut cat,
                    path,
                    serde_json::value::RawValue::from_string(text.to_owned())?,
                ),
            }
            Ok(())
        });
        if let Some(e) = failed {
            return Err(e);
        }
        read.map_err(bad)?;
        let n = cat.indices.len();
        let all: Vec<_> = cat.indices.values().cloned().collect();
        cat.put();
        all.iter().for_each(|i| i.opened());
        Ok(n)
    }

    /// Opens what is on the disk of an index, and what its journal has.
    pub(crate) fn open_index(&self, i: &Index) -> EsResult<()> {
        match self.journaled.load(std::sync::atomic::Ordering::SeqCst) {
            true => i.open_journaled(),
            false => i.load_local(),
        }
    }

    /// Opens the index `n` as the catalog has it.
    fn load_index(&self, cat: &mut Catalog, n: String, text: &str) -> EsResult<()> {
        // (not by way of a tree of values: that of a mapping is some ten times as large)
        #[derive(serde::Deserialize)]
        struct One {
            settings: Settings,
            mapping: Mapping,
            #[serde(default)]
            generation: u64,
        }
        let One {
            settings,
            mapping,
            generation,
        } = util::read_deep(text.as_bytes())
            .map_err(|e| EsError::new(500, "corrupt_state_exception", e.to_string()))?;
        let known = (generation, mapping);
        let (generation, mapping) = Index::later_mapping(&*self.storage, &settings.uuid, known)?;
        // (an older version let it have what it refuses now)
        let open = || Index::new(&n, settings, mapping, self.storage.clone(), self.cache.clone());
        let idx = crate::memgov::acknowledged(open)?
            .with_generation(generation)
            .into_shared();
        // (an index that cannot be opened answers so itself, and the others are there)
        if let Err(e) = self.open_index(&idx) {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Error, "an index cannot be opened: it is not available until its files are back, or it is deleted and restored"; index = n.as_str(), uuid = idx.uuid.as_str(), error = e.reason.as_str());
        }
        idx.listed();
        cat.indices.insert(n, idx);
        Ok(())
    }

    /// Handling without the cluster layer (single node; in a cluster — checks against the local catalog).
    pub(crate) fn route_local(&self, req: &Request) -> EsResult<Response> {
        let segments = req.segments();
        let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
        let m = req.method.as_str();
        if let Some(r) = crate::absent::answer(self, m, &parts) {
            return r;
        }
        match (m, parts.as_slice()) {
            ("GET" | "HEAD", []) => self.info(),
            (_, ["_cluster", "health"]) => self.health(req, None),
            (_, ["_cluster", "health", idx]) => self.health(req, Some(idx)),
            ("GET", ["_cat", "indices"]) => self.cat_indices(req, None),
            ("GET", ["_cat", "indices", idx]) => self.cat_indices(req, Some(idx)),
            ("GET", ["_cat", "aliases"]) => self.cat_aliases(req, None),
            ("GET", ["_cat", "aliases", name]) => self.cat_aliases(req, Some(name)),
            ("GET", ["_cat", rest @ ..]) => crate::admin::cat(self, req, rest),
            ("GET", ["_cluster", "settings"]) => crate::admin::cluster_settings_get(self, req),
            ("PUT", ["_cluster", "settings"]) => crate::admin::cluster_settings_put(self, req),
            ("GET", ["_cluster", "state"]) => crate::admin::cluster_state(self, req, None, None),
            ("GET", ["_cluster", "state", metrics]) => crate::admin::cluster_state(self, req, Some(metrics), None),
            ("GET", ["_cluster", "state", metrics, idx]) => {
                crate::admin::cluster_state(self, req, Some(metrics), Some(idx))
            }
            ("GET", ["_cluster", "stats"] | ["_cluster", "stats", "nodes", _]) => crate::admin::cluster_stats(self),
            ("GET", ["_cluster", "pending_tasks"]) => crate::admin::pending_tasks(),
            ("GET", ["_health_report"]) => crate::health::route(self, req, None),
            ("GET", ["_health_report", one]) => crate::health::route(self, req, Some(one)),
            ("POST", ["_cluster", "reroute"]) => crate::reroute::reroute(self, req),
            ("POST", ["_cluster", "voting_config_exclusions"]) => crate::voting::exclude(self, req),
            ("DELETE", ["_cluster", "voting_config_exclusions"]) => crate::voting::clear(self, req),
            ("GET", ["_info", targets]) => crate::voting::info(self, req, targets),
            ("GET", ["_tasks"]) => crate::tasks::list(self, req),
            ("GET", ["_tasks", id]) => crate::tasks::get(self, id, req),
            ("POST", ["_tasks", "_cancel"]) => crate::tasks::cancel(self, None, req),
            ("POST", ["_tasks", id, "_cancel"]) => crate::tasks::cancel(self, Some(id), req),
            ("GET", ["_reindex"]) => crate::tasks::reindexes(self, req),
            ("GET", ["_reindex", id]) => crate::tasks::reindex(self, id, req),
            ("POST", ["_reindex", id, "_cancel"]) => crate::tasks::cancel_reindex(self, id, req),
            ("POST", ["_reindex" | "_update_by_query" | "_delete_by_query", id, "_rethrottle"]) => {
                crate::tasks::rethrottle(self, id, req)
            }
            ("POST", ["_async_search"]) => crate::asyncs::search(self, req, None),
            ("POST", [idx, "_async_search"]) => crate::asyncs::search(self, req, Some(idx)),
            ("GET", ["_async_search", "status", id]) => {
                crate::asyncs::act(self, req, crate::asyncs::Kind::Search, crate::asyncs::Op::Status, id)
            }
            ("GET", ["_async_search", id]) => {
                crate::asyncs::act(self, req, crate::asyncs::Kind::Search, crate::asyncs::Op::Get, id)
            }
            ("DELETE", ["_async_search", id]) => {
                crate::asyncs::act(self, req, crate::asyncs::Kind::Search, crate::asyncs::Op::Delete, id)
            }
            ("POST", ["_query", "async"]) => crate::asyncs::esql(self, req),
            ("POST", ["_query", "async", id, "stop"]) => {
                if !req.body.is_empty() {
                    return Err(EsError::illegal(format!(
                        "request [POST {}] does not support having a body",
                        req.path
                    )));
                }
                crate::asyncs::act(self, req, crate::asyncs::Kind::Esql, crate::asyncs::Op::Stop, id)
            }
            ("GET", ["_query", "queries"]) => crate::asyncs::esql_queries(self, req, None),
            ("GET", ["_query", "queries", id]) => crate::asyncs::esql_queries(self, req, Some(id)),
            ("GET", ["_eql", "search", "status", id]) => {
                crate::api::only_parameters(req, &[])?;
                crate::asyncs::act(self, req, crate::asyncs::Kind::Eql, crate::asyncs::Op::Status, id)
            }
            ("GET", ["_eql", "search", id]) => {
                crate::api::only_parameters(req, &["wait_for_completion_timeout", "keep_alive"])?;
                crate::asyncs::act(self, req, crate::asyncs::Kind::Eql, crate::asyncs::Op::Get, id)
            }
            ("DELETE", ["_eql", "search", id]) => {
                crate::api::only_parameters(req, &[])?;
                crate::asyncs::act(self, req, crate::asyncs::Kind::Eql, crate::asyncs::Op::Delete, id)
            }
            ("GET", ["_query", "async", id]) => {
                crate::asyncs::act(self, req, crate::asyncs::Kind::Esql, crate::asyncs::Op::Get, id)
            }
            ("DELETE", ["_query", "async", id]) => {
                crate::asyncs::act(self, req, crate::asyncs::Kind::Esql, crate::asyncs::Op::Delete, id)
            }
            ("GET" | "POST", ["_cluster", "allocation", "explain"]) => crate::layout::allocation_explain(self, req),
            ("GET", ["_license"]) => crate::admin::license(self),
            ("GET", ["_xpack"]) => crate::admin::xpack(self),
            ("GET", ["_resolve", "index", expr]) => crate::admin::resolve_index(self, expr, req),
            (_, ["_inference", rest @ ..]) => crate::inference::route(self, req, rest),
            (_, ["_enrich", rest @ ..]) => crate::enrich::route(self, req, rest),
            (_, ["_transform", rest @ ..]) => crate::transform::route(self, req, rest),
            ("GET", ["_stats"]) => crate::admin::stats(self, req, None, None),
            ("GET", ["_stats", metric]) => crate::admin::stats(self, req, None, Some(metric)),
            ("GET", ["_data_stream", "_stats"]) => ok(crate::datastream::stats(self, None, req)?),
            ("GET", [idx, "_stats"]) => crate::admin::stats(self, req, Some(idx), None),
            ("GET", [idx, "_stats", metric]) => crate::admin::stats(self, req, Some(idx), Some(metric)),
            ("GET", ["_segments"]) => crate::admin::segments(self, None),
            ("GET", [idx, "_segments"]) => crate::admin::segments(self, Some(idx)),
            ("POST", [idx, "_disk_usage"]) => crate::diskuse::disk_usage(self, req, idx),
            ("GET", [idx, "_field_usage_stats"]) => crate::diskuse::field_usage(self, req, idx),
            ("GET", ["_shard_stores"]) => crate::diskuse::shard_stores(self, req, None),
            ("GET", [idx, "_shard_stores"]) => crate::diskuse::shard_stores(self, req, Some(idx)),
            ("GET", ["_recovery"]) => crate::layout::recovery(self, req, None),
            ("GET", [idx, "_recovery"]) => crate::layout::recovery(self, req, Some(idx)),
            ("GET" | "POST", ["_search_shards"]) => crate::layout::search_shards(self, req, None),
            ("GET" | "POST", [idx, "_search_shards"]) => crate::layout::search_shards(self, req, Some(idx)),
            (_, ["_snapshot" | "_slm", ..]) => crate::snapshot::route(self, req, &parts)
                .unwrap_or_else(|| Err(EsError::unsupported(format!("[{m} {}]", req.path)))),
            ("GET" | "POST", ["_flush"]) => {
                self.refresh(None)?;
                crate::admin::acknowledge_shards(self, None)
            }
            ("GET" | "POST", [idx, "_flush"]) => {
                self.refresh(Some(idx))?;
                crate::admin::acknowledge_shards(self, Some(idx))
            }
            ("GET" | "POST", ["_cache", "clear"]) => crate::admin::acknowledge_shards(self, None),
            ("GET" | "POST", [idx, "_cache", "clear"]) => crate::admin::acknowledge_shards(self, Some(idx)),
            (_, ["_mget"]) => crate::docapi::mget(self, req, None),
            (_, [idx, "_mget"]) => crate::docapi::mget(self, req, Some(idx)),
            (_, [idx, "_explain", id]) => crate::docapi::explain(self, req, idx, id),
            (_, ["_validate", "query"]) => crate::docapi::validate(self, req, None),
            (_, [idx, "_validate", "query"]) => crate::docapi::validate(self, req, Some(idx)),
            (_, ["_field_caps"]) => crate::docapi::field_caps(self, req, None),
            (_, [idx, "_field_caps"]) => crate::docapi::field_caps(self, req, Some(idx)),
            (_, [idx, "_terms_enum"]) => crate::docapi::terms_enum(self, req, idx),
            ("POST" | "GET", ["_mtermvectors"]) => crate::docapi::mtermvectors(self, req, None),
            ("POST" | "GET", [idx, "_mtermvectors"]) => crate::docapi::mtermvectors(self, req, Some(idx)),
            ("POST" | "GET", [idx, "_mvt", field, z, x, y]) => crate::mvt::route(self, req, idx, field, [z, x, y]),
            ("POST" | "GET", ["_rank_eval"]) => crate::rank_eval::route(self, req, None),
            ("POST" | "GET", [idx, "_rank_eval"]) => crate::rank_eval::route(self, req, Some(idx)),
            (_, [idx, "_termvectors"]) => crate::docapi::termvectors(self, req, idx, None),
            (_, [idx, "_termvectors", id]) => crate::docapi::termvectors(self, req, idx, Some(id)),
            ("GET", ["_alias"]) | ("GET", ["_aliases"]) => self.get_aliases(None, None),
            ("GET", ["_alias", name]) => self.get_aliases(None, Some(name)),
            ("GET", [idx, "_alias"]) => self.get_aliases(Some(idx), None),
            ("GET", [idx, "_alias", name]) => self.get_aliases(Some(idx), Some(name)),
            ("HEAD", ["_alias", name]) => self.head_alias(name),
            ("HEAD", [idx, "_alias"]) => self.get_aliases(Some(idx), None),
            ("HEAD", [idx, "_alias", name]) => self.get_aliases(Some(idx), Some(name)),
            ("POST", ["_aliases"]) => self.update_aliases(req),
            ("PUT" | "POST", [idx, "_alias" | "_aliases", name]) => self.put_alias(idx, name, req),
            ("DELETE", [idx, "_alias" | "_aliases", name]) => self.delete_alias(idx, name),
            ("POST" | "PUT", ["_bulk"]) => self.bulk(req, None),
            ("POST" | "PUT", [idx, "_bulk"]) => self.bulk(req, Some(idx)),
            ("POST" | "GET", ["_refresh"]) => self.refresh(None),
            ("POST" | "GET", [idx, "_refresh"]) => self.refresh(Some(idx)),
            ("POST", ["_forcemerge"]) => self.forcemerge(None, req),
            ("POST", [idx, "_forcemerge"]) => self.forcemerge(Some(idx), req),
            ("POST" | "GET", ["_search"]) => self.search(req, None),
            ("POST" | "GET", [idx, "_search"]) => self.search(req, Some(idx)),
            ("POST" | "GET", ["_count"]) => self.count(req, None),
            ("POST" | "GET", [idx, "_count"]) => self.count(req, Some(idx)),
            ("POST" | "GET", ["_msearch"]) => self.msearch(req, None, false),
            ("POST" | "GET", [idx, "_msearch"]) => self.msearch(req, Some(idx), false),
            ("POST" | "GET", ["_msearch", "template"]) => self.msearch(req, None, true),
            ("POST" | "GET", [idx, "_msearch", "template"]) => self.msearch(req, Some(idx), true),
            ("POST" | "GET", ["_search", "scroll"]) => crate::scope::explained(self, None, self.scroll(req, None)?),
            ("POST" | "GET", ["_search", "scroll", id]) => {
                crate::scope::explained(self, None, self.scroll(req, Some(id))?)
            }
            ("DELETE", ["_search", "scroll"]) => self.clear_scroll(req, None),
            ("POST" | "GET", ["_search", "template"] | [_, "_search", "template"]) => {
                self.route(&crate::mustache::search_request(self, req)?)
            }
            ("POST" | "GET", ["_render", "template"]) => ok(crate::mustache::render_api(self, req, None)?),
            ("POST" | "GET", ["_render", "template", id]) => ok(crate::mustache::render_api(self, req, Some(id))?),
            (_, ["_security", rest @ ..]) => crate::rights::route(self, req, rest).unwrap_or_else(|| {
                let why = format!("no handler found for uri [{}] and method [{}]", req.path, req.method);
                Ok(Response::json(400, crate::util_fmt::to_vec(&json!({ "error": why }))))
            }),
            (_, ["_synonyms", rest @ ..]) => crate::synsets::route(self, req, rest),
            (_, ["_query_rules", rest @ ..]) => crate::qrules::route(self, req, rest),
            (_, ["_application", "search_application", rest @ ..]) => crate::searchapp::route(self, req, rest),
            ("DELETE", ["_search", "scroll", id]) => self.clear_scroll(req, Some(id)),
            ("POST", [idx, "_pit"]) => self.open_pit(req, idx),
            ("DELETE", ["_pit"]) => self.close_pit(req),
            ("GET" | "POST", ["_analyze"]) => self.analyze(req, None),
            ("GET" | "POST", [idx, "_analyze"]) => self.analyze(req, Some(idx)),
            ("GET", [idx, "_mapping", "field", fields]) => crate::docapi::field_mapping(self, req, idx, fields),
            ("GET", ["_mapping", "field", fields]) => crate::docapi::field_mapping(self, req, "_all", fields),
            ("GET", [idx, "_mapping"]) => self.get_mapping(idx),
            ("GET", ["_mapping"]) => self.get_mapping("_all"),
            ("PUT" | "POST", [idx, "_mapping"]) => self.put_mapping(idx, req),
            ("GET", [idx, "_settings"]) => self.get_settings(req, idx),
            ("GET", ["_settings"]) => self.get_settings(req, "_all"),
            ("GET", [idx, "_settings", _]) => self.get_settings(req, idx),
            ("GET", ["_settings", _]) => self.get_settings(req, "_all"),
            ("PUT", [idx, "_settings"]) => self.put_settings(idx, req),
            ("PUT", ["_settings"]) => self.put_settings("_all", req),
            ("POST" | "GET", [idx, "_reload_search_analyzers"]) => crate::synsets::reload_request(self, req, idx),
            ("POST", ["_close"]) => crate::openclose::route(self, req, None, true),
            ("POST", ["_open"]) => crate::openclose::route(self, req, None, false),
            ("POST", [idx, "_close"]) => crate::openclose::route(self, req, Some(idx), true),
            ("POST", [idx, "_open"]) => crate::openclose::route(self, req, Some(idx), false),
            ("PUT", [idx, "_block", block]) => self.set_block(idx, block, true),
            ("DELETE", [idx, "_block", block]) => self.set_block(idx, block, false),
            ("PUT" | "POST", [idx, "_doc", id]) => self.index_one(req, idx, Some(id), false),
            ("POST", [idx, "_doc"]) => self.index_one(req, idx, None, false),
            ("PUT" | "POST", [idx, "_create", id]) => self.index_one(req, idx, Some(id), true),
            ("GET" | "HEAD", [idx, "_doc", id]) => self.get_doc(req, idx, id),
            ("GET" | "HEAD", [idx, "_source", id]) => self.get_source(req, idx, id),
            ("DELETE", [idx, "_doc", id]) => self.delete_one(req, idx, id),
            ("POST", [idx, "_update", id]) | ("POST", [idx, "_doc", id, "_update"]) => self.update_one(req, idx, id),
            ("POST", [idx, "_delete_by_query"]) => {
                let what = || Ok(format!("delete-by-query [{idx}]"));
                self.as_by_query(req, "indices:data/write/delete/byquery", what, || {
                    crate::byquery::delete_by_query(self, req, idx)
                })
            }
            ("POST", [idx, "_update_by_query"]) => {
                let what = || Ok(format!("update-by-query [{idx}]"));
                self.as_by_query(req, "indices:data/write/update/byquery", what, || {
                    crate::byquery::update_by_query(self, req, idx)
                })
            }
            ("POST", ["_reindex"]) => {
                let what = || {
                    let b = body_json(req)?;
                    let name = |v: &J| v["index"].as_str().map_or_else(|| v["index"].to_string(), String::from);
                    let from = match crate::remote::of(&b["source"])? {
                        Some(r) => format!("[{}]", r.shown()),
                        None => String::new(),
                    };
                    Ok(format!(
                        "reindex from {from}[{}] to [{}]",
                        name(&b["source"]),
                        name(&b["dest"])
                    ))
                };
                self.as_by_query(req, "indices:data/write/reindex", what, || {
                    crate::byquery::reindex(self, req)
                })
            }
            ("GET" | "POST", ["_scripts", "painless", "_execute"]) => {
                crate::painless::execute::run(self, &body_json(req)?)
            }
            (_, ["_scripts", id]) => self.stored_script(req, id, req.param("context")),
            (_, ["_scripts", id, context]) => self.stored_script(req, id, Some(context)),
            (_, ["_ingest", "pipeline", rest @ ..]) => crate::ingest::route(self, req, rest),
            ("GET", ["_ingest", "processor", "grok"]) => ok(crate::grok::patterns(req)?),
            ("GET", ["_script_context"]) => ok(crate::painless::context::listed()),
            ("GET", ["_script_language"]) => ok(crate::painless::context::languages()),
            ("GET", ["_ssl", "certificates"]) => ok(crate::tls::listed()),
            (_, ["_ingest", kind @ ("geoip" | "ip_location"), rest @ ..]) => crate::iploc::route(req, kind, rest),
            ("POST", ["_index_template", "_simulate_index", name]) => {
                let stream = crate::datastream::get(self, name);
                ok(self
                    .templates()
                    .simulate_index(name, template_of(req)?, stream.as_deref())?)
            }
            ("POST", ["_index_template", "_simulate"]) => self.simulate_template(req, None),
            ("POST", ["_index_template", "_simulate", name]) => self.simulate_template(req, Some(name)),
            ("POST" | "GET", [target, "_eql", "search"]) => crate::asyncs::eql(self, req, target),
            (_, ["_query", "view"]) => crate::esql::view::route(self, req, None),
            (_, ["_query", "view", name]) => crate::esql::view::route(self, req, Some(name)),
            ("POST" | "GET", ["_query"]) => crate::esql::handle(self, req).map_err(EsError::closed_is_a_block),
            ("POST" | "GET", ["_sql"]) => crate::sql::handle(self, req),
            ("POST" | "GET", ["_sql", "translate"]) => crate::sql::translated(self, req),
            ("POST", ["_sql", "close"]) => crate::sql::close(self, req),
            ("GET", ["_sql", "async", "status", id]) => {
                crate::asyncs::act(self, req, crate::asyncs::Kind::Sql, crate::asyncs::Op::Status, id)
            }
            ("GET", ["_sql", "async", id]) => crate::sql::async_page(self, req, id),
            ("DELETE", ["_sql", "async", "delete", id]) => {
                crate::asyncs::act(self, req, crate::asyncs::Kind::Sql, crate::asyncs::Op::Delete, id)
            }
            (_, ["_sql", _, ..]) => Ok(crate::methods::no_handler(req)),
            ("PUT", ["_ilm", "policy", name]) => ok(crate::ilm::put(self, name, &req.body)?),
            ("GET", ["_ilm", "policy"]) => ok(crate::ilm::get(self, None)?),
            ("GET", ["_ilm", "policy", names]) => ok(crate::ilm::get(self, Some(names))?),
            ("DELETE", ["_ilm", "policy", name]) => ok(crate::ilm::delete(self, name)?),
            ("GET", ["_ilm", "status"]) => ok(json!({"operation_mode": crate::ilmrun::mode(self)})),
            ("POST", ["_ilm", "start"]) => ok(crate::ilmrun::set_mode(self, true)?),
            ("POST", ["_ilm", "stop"]) => ok(crate::ilmrun::set_mode(self, false)?),
            ("GET", [target, "_ilm", "explain"]) => ok(crate::ilmrun::explain(
                self,
                target,
                req.flag("only_managed"),
                req.flag("only_errors"),
            )?),
            ("POST", [target, "_ilm", "retry"]) => ok(crate::ilmrun::retry(self, target)?),
            ("POST", [target, "_ilm", "remove"]) => ok(crate::ilmrun::remove(self, target)?),
            ("POST", ["_ilm", "move", index]) => ok(crate::ilmrun::move_to(self, index, &body_json(req)?, &req.body)?),
            ("POST", ["_data_stream", "_modify"]) => ok(crate::dschange::modify(self, req)?),
            ("POST", ["_data_stream", "_migrate", name]) => ok(crate::dschange::migrate(self, name, req)?),
            ("POST", ["_data_stream", "_promote", name]) => ok(crate::dschange::promote(self, name)?),
            ("PUT", ["_data_stream", expr, "_settings"]) => ok(crate::dschange::put_settings(self, expr, req)?),
            ("PUT", ["_data_stream", expr, "_mappings"]) => ok(crate::dschange::put_mappings(self, expr, req)?),
            ("PUT", ["_data_stream", expr, "_options"]) => ok(crate::dschange::put_options(self, expr, req)?),
            ("DELETE", ["_data_stream", expr, "_options"]) => ok(crate::dschange::delete_options(self, expr)?),
            ("GET", ["_lifecycle", "stats"]) => ok(crate::dslife::stats(self, req)?),
            ("PUT", ["_data_stream", name]) => {
                crate::datastream::create(self, name)?;
                ok(json!({"acknowledged": true}))
            }
            ("GET", ["_data_stream"]) => ok(crate::datastream::describe(self, None, req)?),
            ("GET", ["_data_stream", expr]) => ok(crate::datastream::describe(self, Some(expr), req)?),
            ("GET", ["_data_stream", expr, "_stats"]) => ok(crate::datastream::stats(self, Some(expr), req)?),
            ("GET", ["_data_stream", expr, "_settings" | "_mappings" | "_options"]) => {
                let what = parts[2];
                ok(crate::dschange::parts_of(self, expr, what)?)
            }
            ("GET", ["_data_stream", expr, "_lifecycle"]) => ok(crate::dslife::get(self, expr, req)?),
            ("PUT", ["_data_stream", expr, "_lifecycle"]) => ok(crate::dslife::put(self, expr, &body_json(req)?)?),
            ("DELETE", ["_data_stream", expr, "_lifecycle"]) => ok(crate::dslife::delete(self, expr)?),
            ("GET" | "POST", [expr, "_lifecycle", "explain"]) => ok(crate::dslife::explain(self, expr, req)?),
            ("DELETE", ["_data_stream", expr]) => ok(crate::datastream::delete(self, expr)?),
            ("PUT" | "POST", [idx, how @ ("_clone" | "_shrink" | "_split"), new]) => {
                let kind = match *how {
                    "_clone" => crate::resize::Kind::Clone,
                    "_shrink" => crate::resize::Kind::Shrink,
                    _ => crate::resize::Kind::Split,
                };
                crate::resize::route(self, req, idx, kind, new)
            }
            ("POST", [idx, "_downsample", new]) => crate::downsample::route(self, req, idx, new),
            ("POST", [target, "_rollover"]) => self.rollover(req, target, None),
            ("POST", [target, "_rollover", new]) => self.rollover(req, target, Some(new)),
            (_, ["_index_template"]) => self.template_api(req, crate::templates::Kind::Index, None),
            (_, ["_index_template", name]) => self.template_api(req, crate::templates::Kind::Index, Some(name)),
            (_, ["_component_template"]) => self.template_api(req, crate::templates::Kind::Component, None),
            (_, ["_component_template", name]) => self.template_api(req, crate::templates::Kind::Component, Some(name)),
            (_, ["_template"]) => self.template_api(req, crate::templates::Kind::Legacy, None),
            (_, ["_template", name]) => self.template_api(req, crate::templates::Kind::Legacy, Some(name)),
            ("GET", ["_nodes", rest @ ..]) => crate::layout::nodes(self, req, rest),
            ("GET", ["_dashboard", rest @ ..]) => crate::dashboard::route(self, req, rest),
            ("GET", [idx, "_ryntar", "termstats"]) => self.term_stats(req, idx),
            ("PUT", [idx]) => self.create_index(req, idx),
            ("DELETE", [idx]) => match crate::datastream::deletable(self, idx)? {
                Some(list) => self.delete_index(&list),
                None => ok(json!({"acknowledged": true})),
            },
            ("HEAD", [idx]) => self.exists_index(idx),
            ("GET", [idx]) => self.get_index(req, idx),
            (_, [p, ..]) if p.starts_with('_') => Err(EsError::new(
                400,
                "illegal_argument_exception",
                format!(
                    "request [{}] contains unrecognized parameter or endpoint: not supported by this server",
                    req.path
                ),
            )),
            _ => Ok(crate::methods::no_handler(req)),
        }
    }

    /// The same on every node and after every start; `_na_` until the cluster has one, as in Elasticsearch.
    pub(crate) fn cluster_uuid(&self) -> String {
        crate::slmrun::owner(self).unwrap_or_else(|| "_na_".into())
    }

    fn info(&self) -> EsResult<Response> {
        ok(json!({
            "name": self.conf.node_name,
            "cluster_name": self.conf.cluster_name,
            "cluster_uuid": self.cluster_uuid(),
            "version": {
                "number": self.conf.version,
                "build_flavor": "default",
                "build_type": "ryntar",
                "build_hash": BUILD_HASH,
                "build_date": BUILD_DATE,
                "build_snapshot": false,
                "lucene_version": "10.5.2",
                "minimum_wire_compatibility_version": "8.19.0",
                "minimum_index_compatibility_version": "8.0.0"
            },
            "tagline": "You Know, for Search"
        }))
    }

    fn health(&self, req: &Request, idx: Option<&&str>) -> EsResult<Response> {
        // (as in Elasticsearch; and there may be many that wait here, each with what it sent)
        if !req.body.is_empty() {
            return Err(EsError::illegal(format!(
                "request [{} {}] does not support having a body",
                req.method, req.path
            )));
        }
        let wait = health_awaited(req)?;
        let waits = HealthWaits::of(req)?;
        let end = Instant::now() + health_timeout(req)?;
        loop {
            // (the catalog is not held while this waits)
            let (list, missing) = {
                let cat = self.cat();
                let expr = idx.copied().unwrap_or("_all");
                (cat.resolve(expr, true)?, cat.missing_in(expr).is_some())
            };
            let status = if missing { "red" } else { Index::health_of_all(&list) };
            // (the shards of an index that cannot be opened are nowhere)
            let of = |i: &Index| {
                let shards = i.shard_count() as u64;
                let replicas = shards * i.settings.read().map_or(0, |s| s.replicas as u64);
                let lost = if i.broken().is_some() { shards } else { 0 };
                (shards - lost, replicas + lost, lost)
            };
            let sum = |a: (u64, u64, u64), b: (u64, u64, u64)| (a.0 + b.0, a.1 + b.1, a.2 + b.2);
            let (primaries, unassigned, lost) = list.iter().map(|i| of(i)).fold((0, 0, 0), sum);
            let timed_out = missing
                || wait.is_some_and(|w| w < health_rank(status))
                || !waits.met(1, primaries, primaries + unassigned, 0);
            if timed_out && Instant::now() < end && !rdb_common::holders::is_over() {
                drop(list);
                std::thread::sleep(std::time::Duration::from_millis(50));
                continue;
            }
            let mut body = json!({
                "cluster_name": self.conf.cluster_name, "status": status, "timed_out": timed_out,
                "number_of_nodes": 1, "number_of_data_nodes": 1,
                "active_primary_shards": primaries, "active_shards": primaries,
                "relocating_shards": 0, "initializing_shards": 0, "unassigned_shards": unassigned, "unassigned_primary_shards": lost,
                "delayed_unassigned_shards": 0, "number_of_pending_tasks": 0, "number_of_in_flight_fetch": 0,
                "task_max_waiting_in_queue_millis": 0,
                "active_shards_percent_as_number": if primaries + unassigned == 0 { 100.0 } else { primaries as f64 * 100.0 / (primaries + unassigned) as f64 }
            });
            if matches!(req.param("level"), Some("indices" | "shards")) {
                let one = |i: &Arc<Index>| {
                    let (shards, replicas) = (i.shard_count(), i.settings.read().map_or(0, |s| s.replicas));
                    let (active, unassigned, lost) = of(i);
                    let v = json!({
                        "status": i.health(), "number_of_shards": shards, "number_of_replicas": replicas,
                        "active_primary_shards": active, "active_shards": active, "relocating_shards": 0,
                        "initializing_shards": 0, "unassigned_shards": unassigned,
                        "unassigned_primary_shards": lost
                    });
                    (i.name.clone(), v)
                };
                body["indices"] = J::Object(list.iter().map(one).collect());
            }
            return Ok(Response::json(
                if timed_out { 408 } else { 200 },
                serde_json::to_vec(&body).unwrap_or_default(),
            ));
        }
    }

    fn cat_indices(&self, req: &Request, idx: Option<&&str>) -> EsResult<Response> {
        let cat = Arc::clone(&self.cat());
        let list = match idx {
            Some(i) => cat.resolve(i, true)?,
            None => cat.resolve("_all", true)?,
        };
        let only = health_asked(req)?;
        let mut rows = Vec::new();
        for i in list.into_iter().filter(|i| only.is_none_or(|h| h == i.health())) {
            let reps = i.settings.read().map(|s| s.replicas).unwrap_or(0);
            let numbers = crate::admin::shard_numbers(&i);
            let bytes: u64 = numbers.iter().map(|n| n.bytes).sum();
            let deleted: u64 = numbers.iter().map(|n| n.deleted).sum();
            let size = crate::cat::size(bytes);
            // (of a closed one nothing is told but that it is there)
            let open = !i.is_closed();
            let told = |c: crate::cat::Cell| -> crate::cat::Cell { open.then_some(c).into() };
            rows.push(vec![
                i.health().into(),
                i.state().into(),
                i.name.clone().into(),
                i.uuid.clone().into(),
                i.shard_count().to_string().into(),
                reps.to_string().into(),
                told(i.doc_count().to_string().into()),
                told(deleted.to_string().into()),
                told(size.clone()),
                told(size.clone()),
                told(size),
            ]);
        }
        rows.sort_by(|a, b| a[2].cmp(&b[2]));
        crate::admin::table(
            req,
            &[
                "health",
                "status",
                "index",
                "uuid",
                "pri",
                "rep",
                "docs.count",
                "docs.deleted",
                "store.size",
                "pri.store.size",
                "dataset.size",
            ],
            rows,
        )
    }

    fn cat_aliases(&self, req: &Request, name: Option<&&str>) -> EsResult<Response> {
        let cat = self.cat();
        let mut rows = Vec::new();
        for (a, m) in &cat.aliases {
            if name.is_some_and(|n| !n.split(',').any(|p| util::named(p, a))) || !crate::scope::visible(&cat, a) {
                continue;
            }
            for (i, meta) in m {
                rows.push(vec![
                    a.clone(),
                    i.clone(),
                    if meta.filter.is_some() { "*".into() } else { "-".into() },
                    meta.index_routing.as_deref().unwrap_or("-").to_string(),
                    meta.search_routing.as_deref().unwrap_or("-").to_string(),
                    meta.is_write.map_or("-".into(), |w| w.to_string()),
                ]);
            }
        }
        crate::admin::table(
            req,
            &[
                "alias",
                "index",
                "filter",
                "routing.index",
                "routing.search",
                "is_write_index",
            ],
            rows,
        )
    }

    fn get_aliases(&self, idx: Option<&&str>, name: Option<&&str>) -> EsResult<Response> {
        let cat = self.catalog();
        let indices: Vec<Arc<Index>> = match idx {
            Some(i) => cat.resolve(i, true)?,
            None => cat.indices.values().cloned().collect(),
        };
        let mut out = Map::new();
        // (a list may leave out some of what its wildcards before found)
        let wanted: Vec<(bool, &str)> = match name {
            Some(n) => {
                let mut wild = false;
                let parts = n.split(',').filter(|p| !p.is_empty());
                let one = |p| match strip_not(p, wild) {
                    Some(p) => (false, p),
                    None => {
                        wild |= p.contains('*');
                        (true, if p == "_all" { "*" } else { p })
                    }
                };
                parts.map(one).collect()
            }
            None => vec![(true, "*")],
        };
        let is_wanted = |a: &str| {
            let last = wanted.iter().rev().find(|(_, p)| util::named(p, a));
            last.is_some_and(|(yes, _)| *yes)
        };
        let mut of = aliases_of(&cat, &indices, is_wanted);
        let found: std::collections::HashSet<String> = of.values().flat_map(|m| m.keys().cloned()).collect();
        for i in indices.iter().map(|i| &i.name) {
            let am = of.remove(i).unwrap_or_default();
            if (name.is_none() && (idx.is_some() || crate::scope::listed(&cat, i))) || !am.is_empty() {
                out.insert(i.clone(), json!({ "aliases": J::Object(am) }));
            }
        }
        let named = wanted
            .iter()
            .filter(|(yes, p)| name.is_some() && *yes && !p.contains('*'));
        let mut missing: Vec<&str> = named.map(|w| w.1).filter(|p| !found.contains(*p)).collect();
        missing.sort_unstable();
        missing.dedup();
        if missing.is_empty() {
            return ok(J::Object(out));
        }
        // (the error is a text here, and what was found is told beside it)
        let what = if missing.len() == 1 { "alias" } else { "aliases" };
        let mut all = Map::new();
        all.insert("error".into(), format!("{what} [{}] missing", missing.join(",")).into());
        all.insert("status".into(), 404.into());
        all.extend(out);
        Ok(Response::json(404, crate::util_fmt::to_vec(&J::Object(all))))
    }

    /// The index templates in force: from the cluster state in a cluster, from the catalog on a single node.
    pub(crate) fn templates(&self) -> crate::templates::Templates {
        self.with_templates(Clone::clone)
    }

    /// Reads the index templates in place, without the copy [`Server::templates`] makes. On a single node the
    /// catalog is locked meanwhile: `f` must not go back to the server.
    pub(crate) fn with_templates<T>(&self, f: impl FnOnce(&crate::templates::Templates) -> T) -> T {
        match self.node.get() {
            Some(n) => f(&n.sm.get().templates),
            None => f(&self.cat().templates),
        }
    }

    /// Cluster-wide named documents of one section (cluster settings, stored scripts, ...).
    pub(crate) fn meta(&self, section: &str) -> crate::index::Docs {
        match self.node.get() {
            Some(n) => n.sm.get().meta.get(section).cloned().unwrap_or_default(),
            None => self.cat().meta.get(section).cloned().unwrap_or_default(),
        }
    }

    /// One cluster-wide document.
    pub(crate) fn meta_doc(&self, section: &str, name: &str) -> Option<Arc<J>> {
        self.with_meta(section, |m| m?.get(name).cloned())
    }

    /// Reads one section in place, without the copy [`Server::meta`] makes. On a single node the catalog is locked
    /// meanwhile: `f` must not go back to the server.
    pub(crate) fn with_meta<T>(&self, section: &str, f: impl FnOnce(Option<&crate::index::Docs>) -> T) -> T {
        match self.node.get() {
            Some(n) => f(n.sm.get().meta.get(section)),
            None => f(self.cat().meta.get(section)),
        }
    }

    /// Stores a cluster-wide document; in a cluster it goes through the cluster state.
    pub(crate) fn meta_put(&self, section: &str, name: &str, body: J) -> EsResult<()> {
        match self.node.get() {
            Some(n) => {
                // (written from the document, without a copy of it)
                #[derive(serde::Serialize)]
                struct Put<'a> {
                    op: &'static str,
                    section: &'a str,
                    name: &'a str,
                    body: J,
                }
                n.propose_sync(Put {
                    op: "meta_put",
                    section,
                    name,
                    body,
                })?;
            }
            None => {
                let mut cat = self.cat_mut();
                let of = cat.meta.entry(section.to_string()).or_default();
                of.insert(name.to_string(), Arc::new(body));
                cat.put();
            }
        }
        Ok(())
    }

    /// Refuses `what` while a master may be there that does not know of it (see [`crate::cluster::Node::masters_know`]).
    pub(crate) fn masters_know(&self, form: u64, what: &str) -> EsResult<()> {
        match self.node.get().is_none_or(|n| n.masters_will_know(form)) {
            true => Ok(()),
            false => Err(EsError::unsupported(format!(
                "{what} while masters of an older version, or that are away and may be, belong to the cluster"
            ))),
        }
    }

    /// Refuses `what` of a data stream itself while a node may be there that would make its next index without them.
    pub(crate) fn all_know_overrides(&self, what: &str) -> EsResult<()> {
        match self.node.get() {
            Some(n) => n.none_below(6, &format!("{what} of a data stream")),
            None => Ok(()),
        }
    }

    /// Puts a document and tells whether there was one, by the write itself: of two that come at once one is the first.
    pub(crate) fn meta_put_over(&self, section: &str, name: &str, body: J) -> EsResult<bool> {
        for _ in 0..50 {
            let old = self.meta_doc(section, name);
            if self.meta_replace(section, name, old.as_deref(), Some(body.clone()))? {
                return Ok(old.is_some());
            }
        }
        // (somebody writes it all the time)
        self.meta_put(section, name, body)?;
        Ok(true)
    }

    /// Puts `body` (None: removes the document) where `seen` is what there is. `false`: there is something else.
    pub(crate) fn meta_replace(&self, section: &str, name: &str, seen: Option<&J>, body: Option<J>) -> EsResult<bool> {
        crate::memgov::if_unchanged(|| self.replace_meta(section, name, seen, body))
    }

    fn replace_meta(&self, section: &str, name: &str, seen: Option<&J>, body: Option<J>) -> EsResult<bool> {
        if let Some(n) = self.node.get() {
            // (written from the documents, without copies of them)
            #[derive(serde::Serialize)]
            struct Change<'a> {
                op: &'static str,
                section: &'a str,
                name: &'a str,
                body: Option<&'a J>,
                /// (`null`: over none)
                #[serde(skip_serializing_if = "Option::is_none")]
                expect: Option<Option<&'a J>>,
            }
            let r = n.propose_sync(Change {
                op: if body.is_some() { "meta_put" } else { "meta_delete" },
                section,
                name,
                body: body.as_ref(),
                // (every master has to compare, or their states would part)
                expect: n.masters_know(1).then_some(seen),
            })?;
            // (or this very change was there already: its answer was lost, and it was sent again)
            return Ok(r == true || self.meta_doc(section, name).as_deref() == body.as_ref());
        }
        let mut cat = self.cat_mut();
        let of = cat.meta.entry(section.to_string()).or_default();
        if of.get(name).map(|d| &**d) != seen {
            return Ok(false);
        }
        match body {
            Some(b) => of.insert(name.to_string(), Arc::new(b)),
            None => of.remove(name),
        };
        cat.put();
        Ok(true)
    }

    /// Puts what `change` makes of the document there is, however many others change it at the same time.
    pub(crate) fn meta_change(
        &self,
        section: &str,
        name: &str,
        change: impl Fn(Option<&J>) -> EsResult<J>,
    ) -> EsResult<()> {
        for _ in 0..50 {
            let seen = self.meta_doc(section, name);
            // (a request may have changed something before: what it still makes may end it all the same)
            let new = guarded_reading(|| change(seen.as_deref()))?;
            if self.meta_replace(section, name, seen.as_deref(), Some(new))? {
                return Ok(());
            }
        }
        Err(EsError::new(
            503,
            "process_cluster_event_timeout_exception",
            format!("[{name}] is being changed by others all the time"),
        ))
    }

    /// [`Server::meta_change`] of several documents of a section: all of them, or none. `change` is told which one it is
    /// by its place in `names`.
    pub(crate) fn meta_change_all(
        &self,
        section: &str,
        names: &[&str],
        change: impl Fn(usize, Option<&J>) -> EsResult<J>,
    ) -> EsResult<()> {
        // (masters of an older version look at each document alone)
        let node = self.node.get();
        if names.len() < 2 || node.is_some_and(|n| !n.masters_know(6)) {
            let mut all = names.iter().enumerate();
            return all.try_for_each(|(at, name)| self.meta_change(section, name, |d| change(at, d)));
        }
        for _ in 0..50 {
            let seen: Vec<Option<Arc<J>>> = names.iter().map(|n| self.meta_doc(section, n)).collect();
            let of = |(at, d): (usize, &Option<Arc<J>>)| change(at, d.as_deref());
            let new: Vec<J> = guarded_reading(|| seen.iter().enumerate().map(of).collect())?;
            let done = match node {
                Some(n) => {
                    let puts = names.iter().zip(&seen).zip(&new);
                    let puts: Vec<J> = puts
                        .map(|((name, seen), new)| {
                            json!({"op": "meta_put", "section": section, "name": name, "body": new, "expect": seen.as_deref()})
                        })
                        .collect();
                    let r = n.propose_sync(json!({"op": "many", "whole": true, "cmds": puts}))?;
                    // (or this very change was there already: its answer was lost, and it was sent again)
                    let there = |(name, new): (&&str, &J)| self.meta_doc(section, name).as_deref() == Some(new);
                    r == true || names.iter().zip(&new).all(there)
                }
                None => {
                    let mut cat = self.cat_mut();
                    let of = cat.meta.entry(section.to_string()).or_default();
                    let same = names
                        .iter()
                        .zip(&seen)
                        .all(|(n, d)| of.get(*n).map(|d| &**d) == d.as_deref());
                    if same {
                        for (name, new) in names.iter().zip(new) {
                            of.insert(name.to_string(), Arc::new(new));
                        }
                        cat.put();
                    }
                    same
                }
            };
            if done {
                return Ok(());
            }
        }
        Err(EsError::new(
            503,
            "process_cluster_event_timeout_exception",
            format!("[{section}] is being changed by others all the time"),
        ))
    }

    /// A request the server makes to itself, answered with the status and the parsed body whatever the
    /// status is (see `dispatch` for the variant that turns error responses into errors).
    pub(crate) fn call(&self, method: &str, path: &str, query: Vec<(String, String)>, body: &J) -> (u16, J) {
        let (status, _, v) = self.call_text(method, path, query, body);
        (status, v)
    }

    /// [`Server::call`] with the bytes of the response too (none of an error).
    pub(crate) fn call_text(
        &self,
        method: &str,
        path: &str,
        query: Vec<(String, String)>,
        body: &J,
    ) -> (u16, Vec<u8>, J) {
        let req = Request {
            method: method.into(),
            path: path.into(),
            query,
            headers: vec![],
            body: if body.is_null() {
                Vec::new()
            } else {
                serde_json::to_vec(body).unwrap_or_default()
            },
        };
        match self.route_own(&req) {
            Ok(r) => match guarded_reading(|| r.tree()) {
                Ok(v) => (r.status, r.body, v),
                Err(e) => (e.status, Vec::new(), e.to_json()),
            },
            Err(e) => (e.status, Vec::new(), e.to_json()),
        }
    }

    /// Changes the templates; in a cluster the new set goes through the cluster state.
    pub(crate) fn templates_update(
        &self,
        // (is told of the data streams there are at the same moment)
        change: impl Fn(&mut crate::templates::Templates, &[String]) -> EsResult<()>,
    ) -> EsResult<Response> {
        let streams = |meta: &crate::index::MetaDocs| -> Vec<String> {
            let all = meta.get("data_streams").into_iter().flat_map(|d| d.keys().cloned());
            all.collect()
        };
        #[derive(serde::Serialize)]
        struct Set<'a> {
            op: &'static str,
            name: &'static str,
            body: &'a crate::templates::Templates,
            #[serde(skip_serializing_if = "Option::is_none")]
            expect: Option<String>,
        }
        match self.node.get() {
            Some(n) => {
                // (all of them are written: only over those the change was made from, or that of another would be lost)
                let known = n.masters_know(2);
                // (those of this node one after another; what is left are changes through other nodes)
                let turn = n.templates_turn()?;
                let end = crate::raft::master_by(std::time::Duration::from_secs(30));
                for left in (0..50).rev() {
                    crate::util::in_time();
                    let state = n.sm.get();
                    let before = &state.templates;
                    let t = guarded_reading(|| {
                        let mut t = before.clone();
                        change(&mut t, &streams(&state.meta))?;
                        Ok(t)
                    })?;
                    let done = crate::memgov::if_unchanged(|| {
                        let r = n.propose(Set {
                            op: "templates_set",
                            name: "",
                            body: &t,
                            expect: known.then(|| before.digest()),
                        })?;
                        n.hears_of_it();
                        // (or this very change was there already: its answer was lost, and it was sent again)
                        Ok(r != false || n.sm.get().templates == t)
                    })?;
                    if done {
                        break;
                    }
                    if left == 0 || std::time::Instant::now() >= end {
                        return Err(crate::cluster::too_late());
                    }
                }
                // (the next one need not wait until all nodes know of this one)
                drop(turn);
                n.catch_up();
            }
            None => {
                let mut cat = self.cat_mut();
                let streams = streams(&cat.meta);
                change(&mut cat.templates, &streams)?;
                cat.put();
            }
        }
        ok(json!({"acknowledged": true}))
    }

    /// `_index_template`, `_component_template`, `_template`.
    fn template_api(&self, req: &Request, kind: crate::templates::Kind, name: Option<&str>) -> EsResult<Response> {
        let missing_name = || EsError::illegal("a template name is required");
        match req.method.as_str() {
            "GET" => match self.templates().get(kind, name) {
                Ok(v) if req.flag("flat_settings") => ok(crate::templates::flat(kind, v)),
                Ok(v) => ok(v),
                // the legacy API answers a missing template with 404 and an empty object
                Err(e) if kind == crate::templates::Kind::Legacy && e.status == 404 => {
                    Ok(Response::json(404, b"{}".to_vec()))
                }
                Err(e) => Err(e),
            },
            "HEAD" => {
                let found = self.templates().exists(kind, name.ok_or_else(missing_name)?);
                Ok(Response::json(if found { 200 } else { 404 }, Vec::new()))
            }
            "PUT" | "POST" => {
                let name = name.ok_or_else(missing_name)?;
                let body = crate::templates::read(kind, body_json(req)?)?;
                let body = Arc::new(crate::ixsettings::of_template(kind, name, body)?);
                let create = req.flag("create");
                // (made outside of the lock of the catalog: the analysis of a template may take long)
                let seen = self.templates();
                let left_out = |left: &str| {
                    format!("composable template [{name}] would cause data streams [{left}] to no longer match a data stream template")
                };
                let streams: Vec<String> = crate::datastream::all(self).into_keys().collect();
                guarded_reading(|| {
                    let mut new = seen.clone();
                    new.put(kind, name, body.clone(), create)?;
                    seen.check(kind, name, &body)?;
                    new.check_streams(&seen, &streams, left_out)
                })?;
                self.templates_update(|t, streams_now| {
                    // (one it is composed with, or a data stream, may have changed meanwhile)
                    let same = t.component == seen.component && t.index == seen.index;
                    if !same {
                        t.check(kind, name, &body)?;
                    }
                    if same && *streams_now == *streams {
                        return t.put(kind, name, body.clone(), create);
                    }
                    let before = t.clone();
                    t.put(kind, name, body.clone(), create)?;
                    t.check_streams(&before, streams_now, left_out)
                })
            }
            "DELETE" => {
                let name = name.ok_or_else(missing_name)?;
                self.templates_update(|t, streams| {
                    let before = t.clone();
                    t.delete(kind, name)?;
                    t.check_streams(&before, streams, |left| {
                        format!("unable to remove composable templates [{name}] as they are in use by a data streams [{left}]")
                    })
                })
            }
            _ => Ok(crate::methods::no_handler(req)),
        }
    }

    fn head_alias(&self, name: &str) -> EsResult<Response> {
        let cat = self.cat();
        let exists = cat
            .aliases
            .keys()
            .any(|a| util::named(name, a) && crate::scope::visible(&cat, a));
        Ok(Response::json(if exists { 200 } else { 404 }, b"{}".to_vec()))
    }

    fn update_aliases(&self, req: &Request) -> EsResult<Response> {
        let body = body_json(req)?;
        // (one action may stand without its array)
        let one;
        let actions = match body.get("actions") {
            Some(J::Array(a)) => a,
            Some(o @ J::Object(_)) => {
                one = vec![o.clone()];
                &one
            }
            _ => {
                return Err(EsError::new(
                    400,
                    "action_request_validation_exception",
                    "Validation Failed: 1: no actions specified;",
                ))
            }
        };
        if actions.is_empty() {
            return Err(EsError::illegal("No action specified"));
        }
        actions.iter().try_for_each(check_action)?;
        // (made and checked before the catalog is locked; the indices and aliases of an action share it)
        let mut added = Vec::with_capacity(actions.len());
        for a in actions {
            let Some(p) = a.get("add") else {
                added.push(AliasMeta::default());
                continue;
            };
            let meta = AliasMeta::from_def(p);
            if let Some(f) = &meta.filter {
                let name = [p.get("alias"), p.pointer("/aliases/0"), p.get("aliases")];
                let name = name.into_iter().flatten().find_map(|n| n.as_str()).unwrap_or_default();
                check_alias_filter(name, f)?;
            }
            added.push(meta);
        }
        // atomic: checked and applied to a copy, then swapped in
        let mut results = Vec::new();
        self.change_aliases(|cat| Self::apply_actions(cat, actions, &added, &mut results))?;
        let mut out = json!({"acknowledged": true, "errors": false});
        if results.iter().any(|r| r["status"] != 200) {
            out["errors"] = true.into();
            out["action_results"] = results.into();
        }
        ok(out)
    }

    /// The aliases after `actions`, and the indices these remove; `added`: what each action that adds gives its aliases.
    /// An action that removes aliases which are not there holds the others back only if it says so (`must_exist`), or if
    /// there is nothing else to do; `results` tells of each.
    fn apply_actions(
        cat: &Catalog,
        actions: &[J],
        added: &[AliasMeta],
        results: &mut Vec<J>,
    ) -> EsResult<(Aliases, Vec<Arc<Index>>)> {
        let mut aliases = cat.aliases.clone();
        let mut missing: Option<EsError> = None;
        let mut removed_indices: Vec<String> = Vec::new();
        // (the indices go first, whatever the order: an alias may take the name of one)
        let mut going: std::collections::HashSet<String> = Default::default();
        for p in actions.iter().filter_map(|a| a.get("remove_index")) {
            // (the names the action below takes)
            for k in ["index", "indices"].into_iter().filter(|k| p.get(*k).is_some()).take(1) {
                let names = match p.get(k) {
                    Some(J::Array(l)) => l.iter().filter_map(|x| x.as_str()).collect(),
                    Some(J::String(s)) => vec![s.as_str()],
                    _ => vec![],
                };
                for e in names {
                    util::try_name_steps(8)?;
                    going.extend(cat.resolve_own(e, false)?.iter().map(|i| i.name.clone()));
                }
            }
        }
        for (a, meta) in actions.iter().zip(added) {
            let o = a
                .as_object()
                .ok_or_else(|| EsError::parsing("[aliases] action malformed"))?;
            if o.len() > 1 {
                return Err(EsError::illegal("Too many operations declared on operation entry"));
            }
            let (kind, p) = o
                .iter()
                .next()
                .ok_or_else(|| EsError::parsing("[aliases] empty action"))?;
            let list = |k1: &str, k2: &str| -> Vec<String> {
                match p.get(k1).or(p.get(k2)) {
                    Some(J::String(s)) => vec![s.clone()],
                    Some(J::Array(x)) => x.iter().filter_map(|v| v.as_str().map(String::from)).collect(),
                    _ => vec![],
                }
            };
            let idx_exprs = list("index", "indices");
            for (there, a, b) in [
                (!idx_exprs.is_empty(), "index", "indices"),
                (
                    kind == "remove_index" || !list("alias", "aliases").is_empty(),
                    "alias",
                    "aliases",
                ),
            ] {
                if !there && matches!(kind.as_str(), "add" | "remove" | "remove_index") {
                    return Err(EsError::x_content(format!(
                        "[aliases] failed to parse field [actions]: One of [{a}] or [{b}] is required"
                    )));
                }
            }
            let mut targets = Vec::new();
            if kind == "remove_index" {
                // same guards as DELETE /<index>: destructive wildcards and delete blocks
                for e in &idx_exprs {
                    util::check_destructive(e)?;
                }
            }
            for e in &idx_exprs {
                let list = match kind.as_str() {
                    "remove_index" => cat.resolve_own(e, false)?,
                    _ => own_indices(cat, e)?,
                };
                util::try_name_steps(8 + list.len())?;
                for i in list {
                    if kind != "remove_index" {
                        i.check_kept()?;
                    }
                    targets.push(i.name.clone());
                }
            }
            targets.sort_unstable();
            targets.dedup();
            let names = list("alias", "aliases");
            let result = |status: u16| {
                // (each name once more, for each action: as many as a name step tells of)
                util::try_name_steps(1 + targets.len())?;
                let of: &[String] = if kind == "remove_index" { &[] } else { &names };
                let action = json!({"type": kind, "indices": targets, "aliases": of});
                EsResult::Ok(json!({"action": action, "status": status}))
            };
            match kind.as_str() {
                "add" => {
                    for n in &names {
                        if !going.contains(n) {
                            check_alias_name(cat, n)?;
                        }
                        util::try_name_steps(8 * (1 + targets.len()))?;
                        for t in &targets {
                            aliases.entry(n.clone()).or_default().insert(t.clone(), meta.clone());
                        }
                    }
                }
                "remove" => {
                    let mut any = false;
                    for n in &names {
                        let mut take = |m: &mut crate::btree::BTreeMap<String, AliasMeta>| -> EsResult<()> {
                            // (by the shorter of the two)
                            util::try_name_steps(1 + 8 * targets.len().min(m.len()))?;
                            let before = m.len();
                            if targets.len() <= m.len() {
                                for t in &targets {
                                    m.remove(t);
                                }
                            } else {
                                m.retain(|i, _| targets.binary_search(i).is_err());
                            }
                            any |= m.len() < before;
                            Ok(())
                        };
                        if n.contains('*') {
                            for (a, m) in aliases.iter_mut() {
                                if util::named(n, a) {
                                    take(m)?;
                                }
                            }
                        } else if let Some(m) = aliases.get_mut(n) {
                            take(m)?;
                        }
                    }
                    aliases.retain(|_, m| !m.is_empty());
                    if !any {
                        let e = aliases_missing(&names);
                        if p.get("must_exist").and_then(crate::sparse::boolean) == Some(true) {
                            return Err(e);
                        }
                        let mut r = result(404)?;
                        r["error"] = J::Object(e.cause());
                        results.push(r);
                        missing.get_or_insert(e);
                        continue;
                    }
                }
                "remove_index" => {
                    for t in &targets {
                        if let Some(i) = cat.indices.get(t) {
                            i.check_delete_block()?;
                        }
                    }
                    removed_indices.extend(targets.iter().cloned())
                }
                other => return Err(EsError::parsing(format!("[aliases] unknown action [{other}]"))),
            }
            results.push(result(200)?);
        }
        if let Some(e) = missing.filter(|_| results.iter().all(|r| r["status"] != 200)) {
            return Err(e);
        }
        let gone: std::collections::HashSet<&String> = removed_indices.iter().collect();
        for m in aliases.values_mut().filter(|_| !gone.is_empty()) {
            m.retain(|i, _| !gone.contains(i));
        }
        aliases.retain(|_, m| !m.is_empty());
        let gone = removed_indices
            .iter()
            .filter_map(|i| cat.indices.get(i).cloned())
            .collect();
        Ok((aliases, gone))
    }

    /// Changes aliases, and removes the indices given with them, in one step: `f` makes the new ones of the
    /// catalog. In cluster mode the differences go through the cluster state, so that changes of other aliases made
    /// at the same time, on this node or another, stay.
    pub(crate) fn change_aliases(
        &self,
        f: impl FnOnce(&Catalog) -> EsResult<(Aliases, Vec<Arc<Index>>)>,
    ) -> EsResult<()> {
        let Some(n) = self.node.get() else {
            let mut cat = self.cat_mut();
            let (aliases, gone) = f(&cat)?;
            cat.check_aliases(&aliases)?;
            crate::datastream::check_no_write_index(&cat, &gone)?;
            crate::snapshot::check_not_in_snapshot(self, &gone)?;
            cat.aliases = aliases;
            for i in &gone {
                cat.indices.remove(&i.name);
            }
            crate::datastream::forget(&mut cat.meta, gone.iter().map(|i| i.name.as_str()));
            cat.put();
            if !gone.is_empty() {
                self.without(gone);
            }
            return Ok(());
        };
        let (before, after, gone) = {
            let cat = self.cat();
            let (after, gone) = f(&cat)?;
            cat.check_aliases(&after)?;
            crate::datastream::check_no_write_index(&cat, &gone)?;
            (cat.aliases.clone(), after, gone)
        };
        crate::snapshot::check_not_in_snapshot(self, &gone)?;
        crate::cluster::change_aliases(n, &before, &after, &gone)
    }

    fn put_alias(&self, idx: &str, name: &str, req: &Request) -> EsResult<Response> {
        let body = body_json(req)?;
        for (k, v) in body.as_object().into_iter().flatten() {
            let fits = match k.as_str() {
                "is_write_index" if v.is_string() && crate::sparse::boolean(v).is_none() => {
                    let v = v.as_str().unwrap_or_default();
                    return Err(EsError::illegal(format!(
                        "Failed to parse value [{v}] as only [true] or [false] are allowed."
                    )));
                }
                "is_write_index" => v.is_null() || v.is_boolean() || v.is_string(),
                "routing" | "index_routing" | "search_routing" | "index" | "alias" => !v.is_array() && !v.is_object(),
                "filter" => v.is_null() || v.is_object(),
                _ => false,
            };
            if !fits {
                return Err(EsError::illegal(format!("Unsupported field [{k}]")));
            }
        }
        let meta = AliasMeta::from_def(&body);
        if let Some(f) = &meta.filter {
            check_alias_filter(name, f)?;
        }
        self.change_aliases(|cat| {
            let mut aliases = cat.aliases.clone();
            let members = own_indices(cat, idx)?;
            check_alias_name(cat, name)?;
            for i in members {
                i.check_kept()?;
                aliases
                    .entry(name.to_string())
                    .or_default()
                    .insert(i.name.clone(), meta.clone());
            }
            Ok((aliases, Vec::new()))
        })?;
        ok(json!({"acknowledged": true, "errors": false}))
    }

    fn delete_alias(&self, idx: &str, name: &str) -> EsResult<Response> {
        self.change_aliases(|cat| {
            let targets = own_indices(cat, idx)?;
            targets.iter().try_for_each(|i| i.check_kept())?;
            let mut aliases = cat.aliases.clone();
            let mut any = false;
            for (a, m) in aliases.iter_mut() {
                if name.split(',').any(|n| util::named(n, a)) {
                    for t in &targets {
                        any |= m.remove(&t.name).is_some();
                    }
                }
            }
            aliases.retain(|_, m| !m.is_empty());
            if !any {
                return Err(aliases_missing(&name.split(',').map(String::from).collect::<Vec<_>>()));
            }
            Ok((aliases, Vec::new()))
        })?;
        ok(json!({"acknowledged": true, "errors": false}))
    }

    pub fn create_index_inner(&self, name: &str, body: &J) -> EsResult<Arc<Index>> {
        self.keep_index(name, body, false)
    }

    /// Creates an index that the catalog on disk has when this returns; `composed` as in
    /// [`Server::create_index_like`].
    pub(crate) fn keep_index(&self, name: &str, body: &J, composed: bool) -> EsResult<Arc<Index>> {
        self.keep_index_with(name, body, composed, &|_| Ok(()), &|_| {})
    }

    /// [`Server::keep_index`] with another change of the catalog in the same step; `back` undoes it, should the catalog not
    /// reach the disk.
    pub(crate) fn keep_index_with(
        &self,
        name: &str,
        body: &J,
        composed: bool,
        also: &dyn Fn(&mut Catalog) -> EsResult<()>,
        back: &dyn Fn(&mut Catalog),
    ) -> EsResult<Arc<Index>> {
        let i = self.make_index(name, body, None, composed, also)?;
        // (before the first segment of it: the files of an index the catalog does not know are lost)
        if let Err(e) = self.keep_catalog() {
            let mut cat = self.cat_mut();
            back(&mut cat);
            Self::take_out(&mut cat, std::slice::from_ref(&i));
            cat.put();
            i.give_up();
            return Err(e);
        }
        Ok(i)
    }

    /// Takes indices out of a catalog, with what names them.
    fn take_out(cat: &mut Catalog, list: &[Arc<Index>]) {
        for i in list {
            cat.indices.remove(&i.name);
            for m in cat.aliases.values_mut() {
                m.remove(&i.name);
            }
        }
        crate::datastream::forget(&mut cat.meta, list.iter().map(|i| i.name.as_str()));
        cat.aliases.retain(|_, m| !m.is_empty());
    }

    /// Writes the catalog now, not at the next look for changes: what is acknowledged outlives a crash. (A server
    /// that cannot write it goes on with what it has in memory, and tries again.)
    fn keep_catalog(&self) -> EsResult<()> {
        if self.node.get().is_none() {
            if let Err(e) = self.save_catalog() {
                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "catalog save failed"; error = e.reason.as_str());
                return Err(e);
            }
        }
        Ok(())
    }

    /// Writes the catalog without the indices `gone`, then lets their files go, with the last user of them. A disk that is
    /// too full for that has the room once they are gone: it is written again then, or a start would find the names of
    /// indices with nothing in them.
    fn without(&self, gone: Vec<Arc<Index>>) {
        // (a start that finds them without their index removes the files: the process may end before their last user does)
        let uuids: Vec<String> = match self.node.get() {
            None => gone.iter().map(|i| i.uuid.clone()).collect(),
            Some(_) => Vec::new(),
        };
        crate::snaprestore::note_going(self, &uuids);
        let kept = self.keep_catalog().is_ok();
        gone.iter().for_each(|i| i.give_up());
        drop(gone);
        crate::snaprestore::forget_gone(self, &uuids);
        if !kept {
            // (who asked for it looks at it once more, and tells)
            let _ = self.keep_catalog();
        }
    }

    /// Creates an index; `analysis_of`: its analysis settings are read as those of another index are (the version
    /// and the files of that one); `composed`: the body is whole, and the templates that match the name add nothing.
    pub fn create_index_like(
        &self,
        name: &str,
        body: &J,
        analysis_of: Option<(u32, crate::analysis_files::Files)>,
        composed: bool,
    ) -> EsResult<Arc<Index>> {
        self.make_index(name, body, analysis_of, composed, &|_| Ok(()))
    }

    fn make_index(
        &self,
        name: &str,
        body: &J,
        analysis_of: Option<(u32, crate::analysis_files::Files)>,
        composed: bool,
        also: &dyn Fn(&mut Catalog) -> EsResult<()>,
    ) -> EsResult<Arc<Index>> {
        valid_index_name(name)?;
        // index templates contribute settings, mappings and aliases; the request goes on top
        let body = &guarded_reading(|| {
            Ok(match composed {
                true => body.clone(),
                false => self.templates().apply(name, body),
            })
        })?;
        let aliases = body.get("aliases").and_then(|x| x.as_object());
        check_read_block(&body["settings"])?;
        // (as many as the settings mean, however they are spelled)
        let add = body
            .get("settings")
            .and_then(|s| {
                let mut flat = Default::default();
                crate::mapping::flatten_settings("", s, &mut flat);
                flat.get("index.number_of_shards")
                    .and_then(|x| x.as_u64().or_else(|| x.as_str().and_then(|s| s.parse().ok())))
            })
            .unwrap_or(1);
        let free = |cat: &Catalog| {
            if let Some(i) = cat.indices.get(name) {
                return Err(EsError::exists(name, &i.uuid));
            }
            if cat.aliases.contains_key(name) {
                return Err(EsError::new(
                    400,
                    "invalid_index_name_exception",
                    format!("Invalid index name [{name}], already exists as alias"),
                ));
            }
            crate::esql::view::name_taken(&cat.meta, name)?;
            if crate::datastream::is_in(&cat.meta, name) {
                return Err(crate::datastream::name_taken(&format!(
                    "data stream [{name}] conflicts with index"
                )));
            }
            check_own_aliases(name, aliases.into_iter().flatten().map(|a| a.0))?;
            for a in aliases.into_iter().flatten() {
                check_alias_name(cat, a.0)?;
            }
            // the Elasticsearch shard limit (cluster.max_shards_per_node): it bounds index auto-creation by writes
            let open: u64 = cat.indices.values().map(|i| i.shard_count() as u64).sum();
            if open.saturating_add(add) > MAX_SHARDS {
                return Err(EsError::new(
                    400,
                    "validation_exception",
                    format!("Validation Failed: 1: this action would add [{add}] shards, but this cluster currently has [{open}]/[{MAX_SHARDS}] maximum normal shards open;"),
                ));
            }
            Ok(())
        };
        free(&self.cat())?;
        // (made without the lock of the catalog: it may take long, and much memory)
        // (a copy of an index has what that one has)
        let of_another = analysis_of.is_some();
        let (idx, metas) = guarded_reading(|| {
            let mut settings = Settings::parse(body.get("settings").unwrap_or(&J::Null), util::uuid(), util::now_ms())?;
            settings.replicas = crate::expandrep::wanted(&settings, self.data_nodes()).unwrap_or(settings.replicas);
            match analysis_of {
                Some(other) => (settings.analysis_version, settings.analysis_files) = other,
                None => {
                    let sets = |name: &str| crate::synsets::text(self, name);
                    settings.analysis_files = crate::analysis_files::collect(&settings.analysis, &sets)?
                }
            }
            let mut mapping = match body.get("mappings") {
                Some(m) => Mapping::from_json(m)?,
                None => Mapping::new(),
            };
            mapping.source.off = crate::keptsource::is_off(&settings);
            mapping.check_index_sort(&settings)?;
            crate::nested::check_fields_limit(&mapping, &settings)?;
            if !of_another {
                crate::index::check_similarities(&mapping, None, &settings)?;
            }
            let idx = Index::new(name, settings, mapping, self.storage.clone(), self.cache.clone())?.into_shared();
            crate::index::check_analyzers(&idx.mapping(), &idx.analyzers)?;
            if !of_another {
                let settings = idx.settings.read().map_err(|_| EsError::illegal("settings"))?.clone();
                crate::index::check_templates(idx.mapping().dynamic_templates.iter(), &idx.analyzers, &settings)?;
            }
            self.open_index(&idx)?;
            // (there was nothing of it before)
            idx.opened();
            for (an, f) in aliases
                .into_iter()
                .flatten()
                .filter_map(|(an, ad)| Some((an, ad.get("filter")?)))
            {
                check_alias_filter(an, f)?;
            }
            let metas: Vec<AliasMeta> = aliases
                .into_iter()
                .flatten()
                .map(|(_, ad)| AliasMeta::from_def(ad))
                .collect();
            Ok((idx, metas))
        })?;
        let mut made = metas.into_iter();
        let mut cat = self.cat_mut();
        // (another request may have been faster)
        free(&cat)?;
        for (an, _) in aliases.into_iter().flatten() {
            cat.aliases
                .entry(an.clone())
                .or_default()
                .insert(name.to_string(), made.next().unwrap_or_default());
            if let Some(members) = cat.aliases.get_mut(an) {
                AliasMeta::share(members);
            }
        }
        if aliases.is_some_and(|a| !a.is_empty()) {
            self.cat().check_aliases(&cat.aliases)?;
        }
        idx.listed();
        cat.indices.insert(name.to_string(), idx.clone());
        also(&mut cat)?;
        cat.put();
        // (a set may have been changed while the index was made)
        crate::synsets::settle(self, &idx);
        Ok(idx)
    }

    /// Refuses an index of a name that a template keeps for data streams.
    pub(crate) fn check_no_stream(&self, name: &str) -> EsResult<()> {
        if let Some(t) = self.with_templates(|t| t.data_stream_template(name)) {
            return Err(EsError::illegal(format!(
                "cannot create index with name [{name}], because it matches with template [{t}] that creates data streams only, use create data stream api instead"
            )));
        }
        Ok(())
    }

    fn create_index(&self, req: &Request, name: &str) -> EsResult<Response> {
        let body = body_json(req)?;
        check_create_body(&body)?;
        let body = crate::ixsettings::of_index(body)?;
        self.check_no_stream(name)?;
        crate::semantic::check_endpoints(self, &body["mappings"]["properties"])?;
        let whole = match crate::params::Copies::of(req)? {
            crate::params::Copies::These(0 | 1) => true,
            copies => {
                let all = guarded_reading(|| Ok(self.templates().apply(name, &body)))?;
                copies.of_new(replicas_in(&all["settings"]))? <= 1
            }
        };
        self.create_index_inner(name, &body)?;
        ok(json!({"acknowledged": true, "shards_acknowledged": whole, "index": name}))
    }

    /// `POST <target>/_rollover[/<new_index>]` of a data stream or an alias.
    fn rollover(&self, req: &Request, target: &str, new: Option<&str>) -> EsResult<Response> {
        let body = crate::ixsettings::of_index(body_json(req)?)?;
        let conditions = crate::datastream::parse_conditions(&body)?;
        let dry_run = crate::snapshot::param_bool(req, "dry_run", false)?;
        if crate::datastream::get(self, target).is_some() {
            if new.is_some() {
                return Err(EsError::illegal(
                    "new index name is not supported for data stream rollover",
                ));
            }
            crate::datastream::check_rollover(&body)?;
            if crate::datastream::lazy(req, true, &conditions)? {
                return ok(crate::datastream::rollover_later(self, target, dry_run)?);
            }
            return ok(crate::datastream::rollover(self, target, dry_run, &conditions)?);
        }
        let cat = self.cat();
        if cat.aliases.contains_key(target) {
            drop(cat);
            crate::datastream::lazy(req, false, &conditions)?;
            return ok(crate::datastream::rollover_alias(
                self,
                target,
                new,
                &body,
                dry_run,
                &conditions,
            )?);
        }
        if cat.indices.contains_key(target) {
            return Err(EsError::illegal(
                "rollover target is a [concrete index] but one of [alias,data_stream] was expected",
            ));
        }
        Err(EsError::new(
            404,
            "resource_not_found_exception",
            format!("rollover target [{target}] does not exist"),
        ))
    }

    /// Changes settings of an index for a feature of the server (index lifecycle): in cluster mode through
    /// the cluster state, so that every node holds them.
    pub(crate) fn update_settings_shared(&self, i: &Arc<Index>, v: &J) -> EsResult<()> {
        self.update_all_settings_shared(std::slice::from_ref(i), v)
    }

    /// [`Server::update_settings_shared`] of several indices: all of them, or none.
    pub(crate) fn update_all_settings_shared(&self, list: &[Arc<Index>], v: &J) -> EsResult<()> {
        match self.node.get() {
            Some(n) => crate::cluster::update_settings(n, list, v),
            None => Index::change_settings(list, v, None),
        }
    }

    /// [`Server::update_all_settings_shared`] of those of the indices that have the setting `only.0` with the value
    /// `only.1` when they are changed.
    pub(crate) fn update_settings_where(&self, list: &[Arc<Index>], v: &J, only: (&str, &str)) -> EsResult<()> {
        match self.node.get() {
            Some(n) => crate::cluster::update_settings_where(n, list, v, Some(only)),
            None => Index::change_settings(list, v, Some(only)),
        }
    }

    /// The document count and rollover numbers of an index (in cluster mode, from the nodes of its primaries).
    pub(crate) fn rollover_measure(&self, i: &Index) -> EsResult<(u64, (u64, u64, u64))> {
        match self.node.get() {
            Some(n) => crate::cluster::rollover_measure(n, i),
            None => Ok((i.doc_count(), crate::admin::rollover_numbers(self, i))),
        }
    }

    /// Whether this server runs background work that the cluster does once (on the leader).
    pub(crate) fn runs_cluster_work(&self) -> bool {
        self.node
            .get()
            .is_none_or(|n| n.raft.as_ref().is_some_and(|r| r.leads_now()))
    }

    /// This server for a thread that works on.
    pub(crate) fn shared(&self) -> Option<Arc<Server>> {
        self.me.get().and_then(|w| w.upgrade())
    }

    /// The name of this node in the ids of what it keeps.
    pub(crate) fn node_name_of_ids(&self) -> &str {
        self.node.get().map_or(crate::obs::node_id(), |n| n.id())
    }

    /// Answers `req` as a task that nobody waits for (`wait_for_completion=false`).
    pub(crate) fn as_task(&self, req: &Request, action: &'static str, description: String) -> EsResult<Response> {
        let Some(me) = self.shared() else {
            return Err(EsError::new(500, "exception", "the server has not started"));
        };
        let mut own = req.clone();
        own.query.retain(|(k, _)| k != "wait_for_completion");
        let work = move || {
            let r = me.route_own(&own)?;
            let v = guarded_reading(|| r.tree())?;
            // (what was done, and what failed of it, is no error of the whole)
            match v["error"].is_null() && v.is_object() {
                true => Ok(v),
                false => Self::unless_error(r.status, v),
            }
        };
        ok(json!({ "task": crate::tasks::spawn(self, action, description, work)? }))
    }

    /// A request that goes through the documents of a query: a task, whether its client waits for it or not.
    fn as_by_query(
        &self,
        req: &Request,
        action: &'static str,
        what: impl FnOnce() -> EsResult<String>,
        run: impl FnOnce() -> EsResult<Response>,
    ) -> EsResult<Response> {
        match req.param("wait_for_completion") {
            Some("false") => self.as_task(req, action, what()?),
            _ => crate::tasks::during(self, action, what, run),
        }
    }

    /// The data nodes that are there.
    pub(crate) fn data_nodes(&self) -> u32 {
        self.node.get().map_or(1, |n| n.data_nodes().max(1))
    }

    /// The health of these indices together.
    pub(crate) fn health_of(&self, names: &[String]) -> &'static str {
        match self.node.get() {
            Some(n) => n.sm.get().health(Some(names)).0,
            None => Index::health_of_all(
                names
                    .iter()
                    .filter_map(|i| self.cat().indices.get(i).cloned())
                    .collect::<Vec<_>>()
                    .iter(),
            ),
        }
    }

    /// The value of a setting of the cluster that is set.
    pub(crate) fn cluster_setting(&self, name: &str) -> Option<J> {
        let cs = self.meta("cluster_settings");
        ["transient", "persistent"]
            .iter()
            .find_map(|s| cs.get(*s)?.get(name).cloned())
    }

    fn simulate_template(&self, req: &Request, name: Option<&str>) -> EsResult<Response> {
        let body = template_of(req)?;
        if body.is_none() && name.is_none() {
            return Err(EsError::new(400, "parse_exception", "request body is required"));
        }
        ok(self.templates().simulate(name, body)?)
    }

    /// Before a round of that work; `None`: this server does not run it. See [`crate::raft::Led`].
    pub(crate) fn lead(&self) -> Option<crate::raft::Led> {
        match self.node.get() {
            Some(n) => {
                let led = n.raft.as_ref()?.lead()?;
                // (the work reads the catalog, which follows the state)
                n.is_up_to_date().then_some(led)
            }
            None => Some(crate::raft::Led::alone()),
        }
    }

    /// Deletes indices that a feature of the server owns: in cluster mode through the cluster state.
    pub(crate) fn delete_index_shared(&self, expr: &str) -> EsResult<()> {
        match self.node.get() {
            Some(n) => crate::cluster::delete_index(n, expr).map(|_| ()),
            None => self.delete_index(expr).map(|_| ()),
        }
    }

    /// Deletes this very index: not one that was made with its name since.
    pub(crate) fn delete_this_index(&self, i: &Index) -> EsResult<()> {
        match self.node.get() {
            Some(n) => crate::cluster::delete_this_index(n, i),
            None => self.delete_if(&i.name, Some(&i.uuid)).map(|_| ()),
        }
    }

    pub(crate) fn delete_index(&self, expr: &str) -> EsResult<Response> {
        self.delete_if(expr, None)
    }

    fn delete_if(&self, expr: &str, uuid: Option<&str>) -> EsResult<Response> {
        util::check_destructive(expr)?;
        let mut cat = self.cat_mut();
        let mut list = cat.resolve_own(expr, true)?;
        list.retain(|i| uuid.is_none_or(|u| i.uuid == u));
        if list.is_empty() && !util::may_name_nothing(expr) {
            return Err(EsError::index_not_found(expr));
        }
        for i in &list {
            i.check_delete_block()?;
        }
        crate::snapshot::check_not_in_snapshot(self, &list)?;
        Self::take_out(&mut cat, &list);
        cat.put();
        self.without(list);
        ok(json!({"acknowledged": true}))
    }

    fn exists_index(&self, expr: &str) -> EsResult<Response> {
        // (a wildcard may stand for nothing)
        let found = self.cat().resolve(expr, false).is_ok();
        Ok(Response::json(if found { 200 } else { 404 }, Vec::new()))
    }

    fn get_index(&self, req: &Request, expr: &str) -> EsResult<Response> {
        let flat = req.flag("flat_settings");
        let cat = self.catalog();
        let list = cat.resolve(expr, false)?;
        let mut of = aliases_of(&cat, &list, |_| true);
        let mut out = Map::new();
        for i in list {
            i.check_metadata_read_block()?;
            let am = of.remove(&i.name).unwrap_or_default();
            let settings = i.settings.read().map(|s| s.shown(&i.name, flat)).unwrap_or(J::Null);
            out.insert(
                i.name.clone(),
                json!({"aliases": am, "mappings": i.mapping().to_json(), "settings": settings}),
            );
        }
        ok(J::Object(out))
    }

    fn get_mapping(&self, expr: &str) -> EsResult<Response> {
        // (the catalog is not locked while they are printed)
        let list = self.cat().resolve(expr, true)?;
        let mut out = Map::new();
        for i in list {
            i.check_metadata_read_block()?;
            out.insert(i.name.clone(), json!({"mappings": i.mapping().to_json()}));
        }
        ok(J::Object(out))
    }

    fn put_mapping(&self, expr: &str, req: &Request) -> EsResult<Response> {
        let body = mapping_body(req)?;
        let list = self.cat().resolve(expr, false)?;
        for i in &list {
            i.check_mapping_block()?;
        }
        check_copies(&body, list.len())?;
        list.iter()
            .try_for_each(|i| crate::semantic::check_change(self, i, &body))?;
        Index::put_mappings(&list, &body)?;
        ok(json!({"acknowledged": true}))
    }

    fn get_settings(&self, req: &Request, expr: &str) -> EsResult<Response> {
        let flat = req.flag("flat_settings");
        // (`_settings/<names>`)
        let segments = req.segments();
        let at = segments.iter().position(|s| s == "_settings");
        let names = at.and_then(|at| segments.get(at + 1)).map(String::as_str);
        let names = names.filter(|n| *n != "_all" && *n != "*");
        let list = self.cat().resolve(expr, true)?;
        let mut out = Map::new();
        for i in list {
            i.check_metadata_read_block()?;
            let shown = |flat| i.settings.read().map(|s| s.shown(&i.name, flat)).unwrap_or(J::Null);
            let Some(names) = names else {
                out.insert(i.name.clone(), json!({ "settings": shown(flat) }));
                continue;
            };
            let mut all = shown(true);
            if let J::Object(all) = &mut all {
                all.retain(|k, _| names.split(',').any(|n| util::named(n, k)));
                if all.is_empty() {
                    continue;
                }
            }
            let all = match &all {
                J::Object(some) if !flat => crate::mapping::nest_settings(some),
                _ => all,
            };
            out.insert(i.name.clone(), json!({ "settings": all }));
        }
        ok(J::Object(out))
    }

    fn put_settings(&self, expr: &str, req: &Request) -> EsResult<Response> {
        let body = body_json(req)?;
        let s = settings_to_update(&body)?;
        let list = self.cat().resolve(expr, false)?;
        crate::ixsettings::change(s, req.flag("reopen"), &list)?;
        check_settings_change(&list, s)?;
        check_copies(s, list.len())?;
        for (s, list) in crate::ixsettings::to_change(req, s, &list)? {
            Index::change_settings(&list, &s, None)?;
        }
        crate::expandrep::adjust(self, &list)?;
        ok(json!({"acknowledged": true}))
    }

    /// `PUT/DELETE <index>/_block/<block>`.
    fn set_block(&self, expr: &str, block: &str, on: bool) -> EsResult<Response> {
        if !matches!(
            block,
            "write" | "read_only" | "read_only_allow_delete" | "metadata" | "read"
        ) {
            return Err(EsError::illegal(format!("No block found with name {block}")));
        }
        if block == "read" && on {
            return Err(EsError::unsupported("the index read block (index.blocks.read)"));
        }
        check_block_names(expr)?;
        let list = self.cat().resolve(expr, false)?;
        if list.is_empty() {
            return no_blocks(on);
        }
        let (list, out) = blocked_each(list, on);
        let answer = match on {
            true => ok(json!({"acknowledged": true, "shards_acknowledged": true, "indices": out}))?,
            false => ok(json!({"acknowledged": true, "indices": out}))?,
        };
        let v = if on { json!(true) } else { J::Null };
        Index::change_settings(&list, &json!({ format!("index.blocks.{block}"): v }), None)?;
        Ok(answer)
    }

    pub(crate) fn refresh(&self, expr: Option<&&str>) -> EsResult<Response> {
        let list = self.cat().resolve(expr.copied().unwrap_or("_all"), true)?;
        // (in threads of their own, not in the search pool: refreshes there, with bulks beside them, could take
        // up every thread of the pool and wait for good; tests/embedded.rs `bulks_and_refreshes_side_by_side`)
        let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
        let each = (cores / list.len().max(1)).max(1);
        let results = rdb_common::thread::at_most(cores, list.iter().collect(), |i| i.refresh_on(each))
            .into_iter()
            .map(|r| r.unwrap_or_else(|_| Err(EsError::new(500, "exception", "refresh panicked"))));
        for r in results {
            r?;
        }
        ok(json!({ "_shards": crate::admin::shards_header(&list) }))
    }

    fn forcemerge(&self, expr: Option<&&str>, req: &Request) -> EsResult<Response> {
        let how = Forced::of(req)?;
        let list = self.cat().resolve(expr.copied().unwrap_or("_all"), true)?;
        let merge = move || -> EsResult<J> {
            // one index at a time: a merge materializes the whole shard, parallelism would multiply peak memory
            for i in &list {
                crate::search::check_time("the indices from here on were not merged")?;
                i.forcemerge(how)?;
            }
            Ok(json!({ "_shards": crate::admin::shards_header(&list) }))
        };
        match req.param("wait_for_completion") {
            None | Some("true") | Some("") => ok(merge()?),
            Some("false") => {
                let names = expr.copied().unwrap_or("_all");
                let description = format!(
                    "Force-merge indices [{names}], maxSegments[{}], onlyExpungeDeletes[{}], flush[true]",
                    match how {
                        Forced::To(m) => m as i64,
                        _ => -1,
                    },
                    how == Forced::Expunge
                );
                ok(json!({"task": crate::tasks::spawn(self, "indices:admin/forcemerge", description, merge)?}))
            }
            Some(other) => Err(EsError::illegal(format!(
                "Failed to parse value [{other}] as only [true] or [false] are allowed."
            ))),
        }
    }

    /// Index for writing (created automatically, as with action.auto_create_index = true).
    fn write_target(&self, name: &str) -> EsResult<Arc<Index>> {
        self.write_target_op(name, false, None)
    }

    /// The shards a search of `expr` goes to: for an index, those that the values of the `routing` parameter or of an
    /// alias's `search_routing` lead to (`None`: all). An index that is reached by a way without a routing, by its own name
    /// or through another alias, is searched whole. Indices made before documents were placed by routing keep it only
    /// where it changes nothing: with one shard.
    pub(crate) fn search_routes(cat: &Catalog, expr: &str, req: &Request) -> EsResult<SearchRoutes> {
        let values = |r: &str| r.split(',').map(|x| x.trim().to_string()).collect::<Vec<_>>();
        let any = cat
            .aliases
            .values()
            .any(|m| m.values().any(|x| x.search_routing.is_some()));
        Ok(SearchRoutes {
            asked: req.param("routing").map(values),
            of: if any {
                cat.alias_routings(expr)
            } else {
                Default::default()
            },
        })
    }

    /// The shards that a search of `expr` looks at: an alias may stand for some of an index only.
    /// `cat` is the catalog that the filters of the aliases come from: by another one an alias might stand for indices that
    /// these filters are not of.
    pub(crate) fn routed_targets(&self, cat: &Catalog, expr: &str, req: &Request) -> EsResult<Vec<Target>> {
        Self::route_targets(cat, expr, req, self.targets_in(cat, expr, req)?)
    }

    fn route_targets(cat: &Catalog, expr: &str, req: &Request, targets: Vec<Target>) -> EsResult<Vec<Target>> {
        let routes = Self::search_routes(cat, expr, req)?;
        if routes.asked.is_none() && routes.of.is_empty() {
            return Ok(targets);
        }
        let mut keep: HashMap<String, Option<Vec<u32>>> = HashMap::new();
        let mut out = Vec::with_capacity(targets.len());
        for t in targets {
            if !keep.contains_key(&t.index.name) {
                keep.insert(t.index.name.clone(), routes.shards(&t.index)?);
            }
            if keep[&t.index.name].as_ref().is_none_or(|k| k.contains(&t.shard)) {
                out.push(t);
            }
        }
        Ok(out)
    }

    /// The routing of a write through `name`: an alias's `index_routing`, which a different `routing`
    /// parameter contradicts, or the parameter itself.
    pub(crate) fn write_routing(&self, name: &str, given: Option<&str>) -> EsResult<Option<String>> {
        let cat = self.cat();
        let Some(members) = cat.aliases.get(name) else {
            return Ok(given.map(String::from));
        };
        // (that of the index which is written to; an alias of several without one is refused where it is written)
        let to = members.values().find(|m| m.is_write == Some(true));
        let r = match to {
            Some(m) => m.index_routing.as_deref(),
            None => members.values().find_map(|m| m.index_routing.as_deref()),
        };
        let Some(r) = r else {
            return Ok(given.map(String::from));
        };
        if r.contains(',') {
            return Err(EsError::illegal(format!(
                "index/indexing allowed only with a single routing value, alias [{name}] has several routing values associated with it [{r}]"
            )));
        }
        match given {
            Some(g) if g != r => Err(EsError::illegal(format!(
                "Alias [{name}] has index routing associated with it [{r}], and was provided with routing value [{g}], rejecting operation"
            ))),
            _ => Ok(Some(r.to_string())),
        }
    }

    /// The index a write goes to; `create` — the write creates a document (a data stream takes no other),
    /// `source` — the document, checked for what a data stream requires.
    fn write_target_op(&self, name: &str, create: bool, source: Option<&[u8]>) -> EsResult<Arc<Index>> {
        crate::scope::check_write(self, name)?;
        // (an index that is made for them stays, whatever becomes of the documents)
        let i = crate::memgov::apart(|| self.write_target_unchecked(name, create, source))?;
        i.check_write_block()?;
        Ok(i)
    }

    fn write_target_unchecked(&self, name: &str, create: bool, source: Option<&[u8]>) -> EsResult<Arc<Index>> {
        if let Some(i) = crate::datastream::write_index(self, name, create, source)? {
            return Ok(i);
        }
        if let Some(i) = self.cat().write_index(name)? {
            return Ok(i);
        }
        self.with_templates(|t| t.check_auto_create(name))?;
        match self.create_index_inner(name, &J::Null) {
            Ok(i) => Ok(i),
            Err(e) if e.typ == "resource_already_exists_exception" => self
                .cat()
                .write_index(name)?
                .ok_or_else(|| EsError::index_not_found(name)),
            Err(e) => Err(e),
        }
    }

    pub(crate) fn item_ok(
        index: &Index,
        id: &str,
        o: &crate::index::OpOutcome,
        status: u16,
        forced_refresh: bool,
    ) -> J {
        let reps = index.settings.read().map(|s| s.replicas).unwrap_or(0);
        let mut v = json!({
            "_index": index.name, "_id": id, "_version": o.version, "result": o.result.name()
        });
        if forced_refresh {
            v["forced_refresh"] = J::Bool(true);
        }
        // (what changes nothing goes to no shard)
        v["_shards"] = match o.result {
            crate::index::OpResult::Noop => json!({"total": 0, "successful": 0, "failed": 0}),
            _ => json!({"total": 1 + reps, "successful": 1, "failed": 0}),
        };
        v["_seq_no"] = json!(o.seq_no);
        v["_primary_term"] = json!(crate::index::PRIMARY_TERM);
        v["status"] = json!(status);
        v
    }

    /// `{"<action>": item_ok(..)}` of a bulk item, written out as `item_ok` serializes (one per document of a bulk
    /// request: no JSON value is built).
    #[allow(clippy::too_many_arguments)]
    fn write_item_ok(
        out: &mut Vec<u8>,
        action: &str,
        index: &Index,
        id: &str,
        o: &crate::index::OpOutcome,
        status: u16,
        forced_refresh: bool,
    ) {
        use std::io::Write;
        let reps = index.settings.read().map(|s| s.replicas).unwrap_or(0);
        let s = |out: &mut Vec<u8>, x: &str| {
            let _ = crate::util_fmt::to_writer(&mut *out, x);
        };
        out.push(b'{');
        s(out, action);
        out.extend_from_slice(b":{\"_index\":");
        s(out, &index.name);
        out.extend_from_slice(b",\"_id\":");
        s(out, id);
        let _ = write!(out, ",\"_version\":{},\"result\":", o.version);
        s(out, o.result.name());
        if forced_refresh {
            out.extend_from_slice(b",\"forced_refresh\":true");
        }
        let noop = matches!(o.result, crate::index::OpResult::Noop);
        let _ = write!(
            out,
            ",\"_shards\":{{\"total\":{},\"successful\":{},\"failed\":0}},\"_seq_no\":{},\"_primary_term\":{},\"status\":{status}}}}}",
            if noop { 0 } else { 1 + reps },
            !noop as u8,
            o.seq_no,
            crate::index::PRIMARY_TERM
        );
    }

    /// What a single-document write says of the version it is for: see [`Self::write_condition`].
    pub(crate) fn cas_param(req: &Request, action: &str, id: Option<&str>) -> EsResult<Option<(u64, u64)>> {
        let num = |k: &str| -> EsResult<Option<i64>> {
            req.param(k)
                .map(|v| {
                    v.parse::<i64>()
                        .map_err(|_| EsError::illegal(format!("Failed to parse long parameter [{k}] with value [{v}]")))
                })
                .transpose()
        };
        Self::write_condition(
            action,
            id,
            [num("if_seq_no")?, num("if_primary_term")?, num("version")?],
            req.param("version_type"),
        )
    }

    /// The same of a bulk action line.
    pub(crate) fn cas_meta(m: &J, action: &str, id: Option<&str>) -> EsResult<Option<(u64, u64)>> {
        let num = |k: &str| match m.get(k) {
            None | Some(J::Null) => Ok(None),
            Some(v) => v
                .as_i64()
                .or_else(|| v.as_str()?.parse().ok())
                .map(Some)
                .ok_or_else(|| EsError::illegal(format!("Failed to parse long parameter [{k}] with value [{v}]"))),
        };
        let version = num("version")?;
        let kind = m.get("version_type").and_then(|x| x.as_str());
        if action == "update" && (version.is_some() || kind.is_some_and(|k| !k.eq_ignore_ascii_case("internal"))) {
            return Err(EsError::illegal(
                "Update requests do not support versioning. Please use `if_seq_no` and `if_primary_term` instead",
            ));
        }
        Self::write_condition(action, id, [num("if_seq_no")?, num("if_primary_term")?, version], kind)
    }

    /// `if_seq_no` with `if_primary_term`, or `version` with a `version_type` other than `internal`.
    fn write_condition(
        action: &str,
        id: Option<&str>,
        [seq, term, version]: [Option<i64>; 3],
        kind: Option<&str>,
    ) -> EsResult<Option<(u64, u64)>> {
        let invalid = |why: String| {
            Err(EsError::new(
                400,
                "action_request_validation_exception",
                format!("Validation Failed: 1: {why};"),
            ))
        };
        let (kind, name) = match kind.unwrap_or("internal") {
            "internal" => (None, ""),
            "external" | "external_gt" => (Some(crate::index::EXTERNAL), "EXTERNAL"),
            "external_gte" => (Some(crate::index::EXTERNAL_GTE), "EXTERNAL_GTE"),
            other => return Err(EsError::illegal(format!("No version type match [{other}]"))),
        };
        let cas = || {
            let positive = |n: Option<i64>, what: &str| match n {
                Some(n) if n < 0 => Err(EsError::illegal(format!("{what} must be non negative. got [{n}]"))),
                n => Ok(n.map(|n| n as u64)),
            };
            let all = crate::index::cas_of(positive(seq, "sequence numbers")?, positive(term, "primary term")?)?;
            match all {
                Some(_) if action == "create" => {
                    invalid("create operations do not support compare and set. use index instead".into())
                }
                all => Ok(all),
            }
        };
        let Some(kind) = kind else {
            return match version {
                // (the versions this server counts itself)
                Some(v) if v != -3 => invalid(
                    "internal versioning can not be used for optimistic concurrency control. Please use `if_seq_no` and `if_primary_term` instead".into(),
                ),
                _ => cas(),
            };
        };
        if action == "create" || id.is_none() && action == "index" && version.is_none() {
            return invalid("create operations only support internal versioning. use index instead".into());
        }
        if id.is_none() {
            return invalid("an id must be provided if version type or value are set".into());
        }
        let Some(v) = version.filter(|v| *v >= 0) else {
            let v = version.unwrap_or(-3);
            return invalid(format!("illegal version value [{v}] for version type [{name}]"));
        };
        if seq.is_some() || term.is_some() {
            return invalid("compare and write operations can not use versioning".into());
        }
        Ok(Some((v as u64, kind)))
    }

    /// An `_id` as Elasticsearch takes one: a longer one fails the request, whatever else is in it.
    pub(crate) fn check_id(id: Option<&str>) -> EsResult<()> {
        match id {
            Some(id) if id.len() > 512 => Err(EsError::new(
                400,
                "action_request_validation_exception",
                format!(
                    "Validation Failed: 1: id [{}] is too long, must be no longer than 512 bytes but was: {};",
                    util::shortened(id),
                    id.len()
                ),
            )),
            _ => Ok(()),
        }
    }

    /// `require_alias` and `require_data_stream` of a request or of an action (`asked`) for the target `name`.
    pub(crate) fn check_required(&self, name: &str, asked: impl Fn(&str) -> bool) -> EsResult<()> {
        if asked("require_alias") && !self.cat().aliases.contains_key(name) {
            let mut e = EsError::index_not_found(name);
            e.extra.retain(|(k, _)| !k.starts_with("resource"));
            e.reason = format!(
                "no such index [{name}] and [require_alias] request flag is [true] and [{name}] is not an alias"
            );
            return Err(e);
        }
        if asked("require_data_stream")
            && crate::datastream::get(self, name).is_none()
            && self.with_templates(|t| t.data_stream_template(name).is_none())
        {
            return Err(EsError::new(
                404,
                "resource_not_found_exception",
                format!("[require_data_stream] request flag is [true] and [{name}] is not a data stream"),
            ));
        }
        Ok(())
    }

    /// The flags of [`Self::check_required`] in a request and in the line of an action.
    pub(crate) fn required<'r>(req: &'r Request, line: &'r J) -> impl Fn(&str) -> bool + 'r {
        move |k| match line.get(k) {
            None | Some(J::Null) => matches!(req.param(k), Some("" | "true")),
            Some(v) => v == &J::Bool(true) || v == "true",
        }
    }

    pub(crate) fn forced(req: &Request) -> bool {
        matches!(req.param("refresh"), Some("" | "true"))
    }

    pub(crate) fn item_err(index: &str, id: &str, e: &EsError) -> J {
        let mut err = e.to_json()["error"].clone();
        if let Some(o) = err.as_object_mut() {
            o.remove("root_cause");
        }
        json!({"_index": index, "_id": id, "status": e.status, "error": err})
    }

    pub(crate) fn do_index(
        &self,
        index: &Index,
        id: Option<String>,
        src: &[u8],
        create: bool,
        if_seq: Option<(u64, u64)>,
        routing: Option<&str>,
    ) -> EsResult<(String, crate::index::OpOutcome)> {
        let id = match id {
            None if index.mapping().routing_required => Some(util::new_id()),
            id => id,
        };
        index.check_routing(id.as_deref().unwrap_or(""), routing)?;
        // (up to the change of the index the document may turn out to be too much)
        let (id, src, doc) = guarded_reading(|| {
            let parsed: J = crate::jsonin::from_slice(src)
                .map_err(|e| EsError::document_parsing(format!("[1:{}] failed to parse: {e}", e.column())))?;
            if !parsed.is_object() {
                return Err(EsError::document_parsing(
                    "[1:1] failed to parse: root must be an object",
                ));
            }
            crate::join::routing_check(index, &parsed, routing.is_some()).map_err(|mut e| {
                e.fill_doc(Some(src), id.as_deref().unwrap_or(""));
                e
            })?;
            let id = id.unwrap_or_else(util::new_id);
            let mut doc = index.parse_doc(&parsed).map_err(|mut e| {
                e.fill_doc(Some(src), &id);
                e
            })?;
            doc.set_routing(routing.map(String::from))?;
            Self::check_id(Some(&id))?;
            Ok((id, Arc::from(src), doc))
        })?;
        let o = index.index_doc(id.clone(), src, doc, create, if_seq)?;
        Ok((id, o))
    }

    /// A script definition with a stored script (`{"id": ...}`) replaced by its source.
    pub(crate) fn script_def(&self, def: &J) -> EsResult<J> {
        crate::painless::shape(def)?;
        let Some(id) = def.get("id").or(def.get("stored")).and_then(|x| x.as_str()) else {
            return Ok(def.clone());
        };
        let stored = self.meta_doc("scripts", id).ok_or_else(|| {
            EsError::new(
                404,
                "resource_not_found_exception",
                format!("unable to find script [{id}] in cluster state"),
            )
        })?;
        // (it may have been given with more than it takes)
        let mut out = json!({"lang": stored["lang"], "source": stored["source"]});
        out[crate::painless::STORED] = J::Bool(true);
        if let Some(p) = def.get("params") {
            out["params"] = p.clone();
        }
        Ok(out)
    }

    fn script_of_update(&self, def: &J) -> EsResult<J> {
        crate::painless::shape(def)
            .map_err(|e| EsError::wrapped(e, "[UpdateRequest] failed to parse field [script]"))?;
        self.script_def(def)
    }

    /// `_update` with a script: the script changes `ctx._source` and may turn the update into a deletion or
    /// into nothing (`ctx.op`). Like a partial update, the write is conditional on the version it read.
    fn scripted_update(
        &self,
        index: &Index,
        id: &str,
        routing: Option<&str>,
        body: &J,
        script: &J,
    ) -> EsResult<Update> {
        let failed = |e: EsError| {
            let mut out = EsError::illegal("failed to execute script");
            out.extra.push(("caused_by".into(), J::Object(e.cause())));
            out
        };
        let current = index.doc_to_update(id, routing)?;
        let shard = index.shard_of(id, routing);
        let (source, based_on, op, version) = match &current {
            Some((src, seq, ver)) => (
                crate::jsonin::from_slice::<J>(src).map_err(|e| EsError::new(500, "exception", e.to_string()))?,
                Some((*seq, crate::index::PRIMARY_TERM)),
                "index",
                *ver,
            ),
            None => match body.get("upsert") {
                // the upsert document is indexed as it is, unless the script is asked to shape it
                Some(up) if body.get("scripted_upsert").and_then(|x| x.as_bool()).unwrap_or(false) => {
                    (up.clone(), None, "create", 0)
                }
                Some(up) => {
                    let mut up = std::borrow::Cow::Borrowed(up);
                    if !index.mapping().semantic.is_empty() {
                        crate::semantic::update(self, index, up.to_mut(), None, None)?;
                    }
                    let up = &*up;
                    let bytes = serde_json::to_vec(up).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                    let mut parsed = index.parse_doc(up).map_err(|mut e| {
                        e.fill_doc(Some(&bytes), id);
                        e
                    })?;
                    parsed.set_routing(routing.map(String::from))?;
                    return Ok(Update::Write {
                        source: bytes.into(),
                        doc: Box::new(parsed),
                        based_on: None,
                    });
                }
                None => {
                    let mut e = EsError::new(404, "document_missing_exception", format!("[{id}]: document missing"));
                    e.extra = vec![
                        ("index_uuid".into(), J::String(index.uuid.clone())),
                        ("shard".into(), J::String(shard.to_string())),
                        ("index".into(), J::String(index.name.clone())),
                    ];
                    return Err(e);
                }
            },
        };
        // (a script sees no vectors)
        let mut source = source;
        let semantic = !index.mapping().semantic.is_empty();
        let old = (semantic && current.is_some()).then(|| source.clone());
        if semantic {
            crate::semantic::show(&mut source, false);
        }
        let known = current.is_some();
        let kept = if known { index.get_routing(id, routing) } else { None };
        let mut meta = vec![
            ("_index", J::String(index.name.clone())),
            ("_id", J::String(id.to_string())),
        ];
        if known {
            meta.push(("_routing", kept.map_or(J::Null, |r| J::String(r.to_string()))));
            meta.push(("_type", json!("_doc")));
            meta.push(("_version", json!(version)));
        }
        let def = self.script_of_update(script).map_err(|e| match e.typ.as_str() {
            "resource_not_found_exception" => failed(e),
            _ => e,
        })?;
        let (outcome, _) = crate::painless::run_update(&def, &crate::painless::context::UPDATE, source, &meta, op)
            .map_err(
                |e| match e.typ == "script_exception" || e.reason.starts_with("script_lang not supported") {
                    true => failed(e),
                    false => e,
                },
            )?;
        match outcome {
            crate::painless::Outcome::Index(mut src) => {
                if semantic {
                    crate::semantic::update(self, index, &mut src, old.as_ref(), None)?;
                }
                let bytes = serde_json::to_vec(&src).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                let mut parsed = index.parse_doc(&src).map_err(|mut e| {
                    e.fill_doc(Some(&bytes), id);
                    e
                })?;
                // (an update keeps the routing of the document)
                match index.get_routing(id, routing) {
                    Some(r) => parsed.routing = Some(r.to_string()),
                    None => parsed.set_routing(routing.map(String::from))?,
                }
                Ok(Update::Write {
                    source: bytes.into(),
                    doc: Box::new(parsed),
                    based_on,
                })
            }
            crate::painless::Outcome::Delete => Ok(match based_on {
                Some(cas) => Update::Delete(cas),
                None => Update::Done(crate::index::OpOutcome {
                    result: OpResult::Noop,
                    version: 0,
                    seq_no: 0,
                }),
            }),
            crate::painless::Outcome::Noop => Ok(Update::Done(crate::index::OpOutcome {
                result: OpResult::Noop,
                version,
                seq_no: current.as_ref().map_or(0, |c| c.1),
            })),
        }
    }

    /// `PUT|POST|GET|DELETE /_scripts/{id}`: stored scripts.
    fn stored_script(&self, req: &Request, id: &str, context: Option<&str>) -> EsResult<Response> {
        match req.method.as_str() {
            "PUT" | "POST" => {
                let body = body_json(req)?;
                let script = body.get("script").filter(|s| s.is_object()).ok_or_else(|| {
                    EsError::parsing("[script] is required: {\"script\": {\"lang\": ..., \"source\": ...}}")
                })?;
                let lang = script.get("lang").and_then(|x| x.as_str());
                let lang = lang.ok_or_else(|| EsError::illegal("must specify lang for stored script"))?;
                if let Some(o) = script.get("options").filter(|_| lang != "mustache") {
                    let mut of = json!({"source": ""});
                    of["options"] = o.clone();
                    crate::painless::shape(&of)?;
                }
                // (a search template may be given as the body itself)
                let as_text = match script.get("source") {
                    Some(o @ J::Object(_)) if lang == "mustache" => Some(o.to_string()),
                    _ => None,
                };
                let source = as_text
                    .as_deref()
                    .or_else(|| script.get("source").and_then(|x| x.as_str()))
                    .ok_or_else(|| EsError::illegal("must specify source for stored script"))?;
                let most = crate::query::limits::MAX_SCRIPT_SIZE;
                if source.len() > most {
                    return Err(EsError::illegal(format!(
                        "exceeded max allowed stored script size in bytes [{most}] with size [{}] for script [{}]",
                        source.len(),
                        util::shortened(id)
                    )));
                }
                match lang {
                    // (only one that is said to be for a context is compiled)
                    "painless" => {
                        if let Some(name) = context {
                            let Some(context) = crate::painless::context::named(name) else {
                                let why = EsError::illegal(format!("Unknown context [{name}]"));
                                let mut e = EsError::illegal(format!("failed to parse/compile stored script [{id}]"));
                                e.extra.push(("caused_by".into(), J::Object(why.cause())));
                                return Err(e);
                            };
                            crate::painless::compile(source, context)?;
                        }
                    }
                    "mustache" => crate::mustache::check(source)?,
                    other => return Err(EsError::illegal(format!("script_lang not supported [{other}]"))),
                }
                let mut stored = json!({"lang": lang, "source": source});
                if let Some(o) = script.get("options") {
                    stored["options"] = o.clone();
                } else if as_text.is_some() {
                    stored["options"] = json!({"content_type": "application/json;charset=utf-8"});
                }
                self.meta_put("scripts", id, stored)?;
                ok(json!({"acknowledged": true}))
            }
            "GET" => match self.meta_doc("scripts", id) {
                Some(s) => ok(json!({"_id": id, "found": true, "script": s})),
                None => Ok(Response::json(
                    404,
                    crate::util_fmt::to_vec(&json!({"_id": id, "found": false})),
                )),
            },
            "DELETE" => {
                if self.meta_delete("scripts", id)? {
                    ok(json!({"acknowledged": true}))
                } else {
                    Err(EsError::new(
                        404,
                        "resource_not_found_exception",
                        format!("stored script [{id}] does not exist and cannot be deleted"),
                    ))
                }
            }
            _ => Ok(crate::methods::no_handler(req)),
        }
    }

    /// Removes a cluster-wide document; `false` when there was none.
    pub(crate) fn meta_delete(&self, section: &str, name: &str) -> EsResult<bool> {
        if self.meta_doc(section, name).is_none() {
            return Ok(false);
        }
        // (another request may have removed it meanwhile: one of them has done it)
        match self.node.get() {
            Some(n) => Ok(n.propose_sync(json!({"op": "meta_delete", "section": section, "name": name}))? == true),
            None => {
                let mut cat = self.cat_mut();
                let there = cat.meta.get_mut(section).is_some_and(|m| m.remove(name).is_some());
                cat.put();
                Ok(there)
            }
        }
    }

    /// Partial update. Read–merge–write is made atomic by compare-and-set on the sequence number the merge was
    /// based on (a concurrent creation is caught by `create`), exactly like Elasticsearch: a concurrent change
    /// yields 409 version_conflict_engine_exception, retried up to `retry_on_conflict` times.
    /// An update, and what `get` of its answer is: the document as it is now, if its body asks for the `_source`.
    pub(crate) fn do_update(
        &self,
        index: &Index,
        id: &str,
        routing: Option<&str>,
        body: &J,
        retry_on_conflict: u32,
        cas: Option<(u64, u64)>,
    ) -> EsResult<(crate::index::OpOutcome, Option<J>)> {
        index.check_routing(id, routing)?;
        let filter = match body.get("_source") {
            None | Some(J::Bool(false)) => None,
            Some(s) => Some(search::parse_source_of_update(s)?),
        };
        let cas = crate::updates::condition(body, cas)?;
        let mut attempt = 0;
        loop {
            // (until the write it changes nothing, and it holds the document several times)
            let planned = guarded_reading(|| self.plan_update(index, id, routing, body))?;
            if let Some((seq, term)) = cas {
                let read = match &planned {
                    Update::Write { based_on, .. } => based_on.unwrap_or_default(),
                    Update::Delete(on) => *on,
                    Update::Done(o) => (o.seq_no, crate::index::PRIMARY_TERM),
                };
                if read != (seq, term) {
                    let (now, of) = read;
                    let mut e = EsError::new(
                        409,
                        "version_conflict_engine_exception",
                        format!("[{id}]: version conflict, required seqNo [{seq}], primary term [{term}]. current document has seqNo [{now}] and primary term [{of}]"),
                    );
                    e.extra = index.of_shard(index.shard_of(id, routing));
                    return Err(e);
                }
            }
            if let Update::Write { source, .. } = &planned {
                // (a short script makes a long document: the copies of it, for the index and for the replicas, go on when
                // it was written)
                let copies = 5 * source.len();
                crate::memgov::check_room(copies, "<bulk>")?;
                crate::memgov::granted(copies);
            }
            // (what the answer shows of the document is made before the write, while it can be refused)
            let shown = match &filter {
                None => None,
                Some(filter) => guarded_reading(|| {
                    let read = |b: &[u8]| util::read_back::<J>(b, "the source of a document");
                    let new = match &planned {
                        Update::Write { source, .. } => Some(read(source)?),
                        Update::Done(_) => index.doc_to_update(id, routing)?.map(|d| read(&d.0)).transpose()?,
                        Update::Delete(_) => None,
                    };
                    Ok(new.map(|mut new| {
                        if !index.mapping().semantic.is_empty() {
                            crate::semantic::show(&mut new, false);
                        }
                        search::filter_source(&new, filter)
                    }))
                })?,
            };
            let o = match planned.run(index, id, routing) {
                Err(e) if e.status == 409 && attempt < retry_on_conflict => {
                    attempt += 1;
                    continue;
                }
                r => r?,
            };
            let got = shown.map(|source| {
                let mut g = json!({"_seq_no": o.seq_no, "_primary_term": crate::index::PRIMARY_TERM, "found": true});
                if let Some(s) = source {
                    g["_source"] = s;
                }
                g
            });
            return Ok((o, got));
        }
    }

    /// The documents an update may index, as far as its body says: their fields can be agreed before it runs.
    pub(crate) fn update_docs(body: &J) -> impl Iterator<Item = &J> {
        ["doc", "upsert"]
            .into_iter()
            .filter_map(|k| body.get(k))
            .filter(|d| d.is_object())
    }

    /// The document a scripted update would index now; `None`: it would index none.
    pub(crate) fn scripted_doc(&self, index: &Index, id: &str, routing: Option<&str>, body: &J) -> EsResult<Option<J>> {
        let Some(script) = body.get("script") else {
            return Ok(None);
        };
        let (source, op, version) = match index.doc_to_update(id, routing)? {
            Some((src, _, ver)) => {
                let v = crate::jsonin::from_slice(&src).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                (v, "index", ver)
            }
            None if body.get("scripted_upsert").and_then(J::as_bool) != Some(true) => {
                return Ok(body.get("upsert").cloned())
            }
            None => (body.get("upsert").cloned().unwrap_or_else(|| json!({})), "create", 0),
        };
        let known = op == "index";
        let kept = if known { index.get_routing(id, routing) } else { None };
        let mut meta = vec![
            ("_index", J::String(index.name.clone())),
            ("_id", J::String(id.to_string())),
        ];
        if known {
            meta.push(("_routing", kept.map_or(J::Null, |r| J::String(r.to_string()))));
            meta.push(("_type", json!("_doc")));
            meta.push(("_version", json!(version)));
        }
        match crate::painless::run_update(
            &self.script_of_update(script)?,
            &crate::painless::context::UPDATE,
            source,
            &meta,
            op,
        )?
        .0
        {
            crate::painless::Outcome::Index(doc) => Ok(Some(doc)),
            _ => Ok(None),
        }
    }

    /// What an update is to write, by what the index has now.
    fn plan_update(&self, index: &Index, id: &str, routing: Option<&str>, body: &J) -> EsResult<Update> {
        if let Some(script) = body.get("script") {
            return self.scripted_update(index, id, routing, body, script);
        }
        let doc = body.get("doc");
        let upsert = body.get("upsert");
        let doc_as_upsert = body.get("doc_as_upsert").and_then(|x| x.as_bool()).unwrap_or(false);
        let current = index.doc_to_update(id, routing)?;
        // what the write must still find in the index: the version that was merged, or no document at all
        let based_on = current.as_ref().map(|(_, seq, _)| (*seq, crate::index::PRIMARY_TERM));
        // (the vectors are no part of what is compared and merged)
        let semantic = !index.mapping().semantic.is_empty();
        let (mut old, mut given, bare) = (None, None, doc.filter(|_| semantic).cloned());
        let doc = match bare {
            Some(mut d) => {
                given = d.as_object_mut().and_then(|d| d.shift_remove(crate::semantic::KEY));
                Some(std::borrow::Cow::Owned(d))
            }
            None => doc.map(std::borrow::Cow::Borrowed),
        };
        let mut merged = match (current, doc.as_deref()) {
            (Some((src, seq, ver)), Some(d)) => {
                let mut cur: J =
                    crate::jsonin::from_slice(&src).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                if semantic {
                    old = Some(cur.clone());
                }
                let changed = merge_json(&mut cur, d);
                if !changed && body.get("detect_noop").and_then(|x| x.as_bool()).unwrap_or(true) {
                    return Ok(Update::Done(crate::index::OpOutcome {
                        result: OpResult::Noop,
                        version: ver,
                        seq_no: seq,
                    }));
                }
                cur
            }
            (None, Some(d)) if doc_as_upsert => d.clone(),
            (None, _) if upsert.is_some() => {
                // (the vectors that came with `doc` are not those of this document)
                given = None;
                upsert.cloned().unwrap_or(J::Null)
            }
            (None, _) => {
                let mut e = EsError::new(404, "document_missing_exception", format!("[{id}]: document missing"));
                let sh = index.shard_of(id, routing);
                e.extra = vec![
                    ("index_uuid".into(), J::String(index.uuid.clone())),
                    ("shard".into(), J::String(sh.to_string())),
                    ("index".into(), J::String(index.name.clone())),
                ];
                return Err(e);
            }
            (Some(_), None) => {
                return Err(EsError::new(
                    400,
                    "action_request_validation_exception",
                    "Validation Failed: 1: script or doc is missing;",
                ))
            }
        };
        if semantic {
            crate::semantic::update(self, index, &mut merged, old.as_ref(), given)?;
        }
        let bytes = serde_json::to_vec(&merged).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
        let mut parsed = index.parse_doc(&merged).map_err(|mut e| {
            e.fill_doc(Some(&bytes), id);
            e
        })?;
        // (an update keeps the routing of the document)
        match index.get_routing(id, routing) {
            Some(r) => parsed.routing = Some(r.to_string()),
            None => parsed.set_routing(routing.map(String::from))?,
        }
        Ok(Update::Write {
            source: bytes.into(),
            doc: Box::new(parsed),
            based_on,
        })
    }

    fn after_write(&self, req: &Request, touched: &[Arc<Index>]) -> EsResult<()> {
        if crate::params::refresh(req.param("refresh"))? {
            for i in touched {
                i.refresh()?;
            }
        }
        Ok(())
    }

    fn bulk(&self, req: &Request, default_index: Option<&&str>) -> EsResult<Response> {
        let t0 = Instant::now();
        check_bulk_body(req)?;
        check_updates(req, default_index.is_some())?;
        let mut press = util::PRESSURE.acquire(req.body.len() * 3)?;
        crate::memgov::admit_write(req.body.len())?;
        let copies = crate::params::Copies::of(req)?;
        let mut lines = crate::bulkline::lines(&req.body);
        let mut errors = false;
        let mut kept = crate::error::KeptErrors::new();
        let mut touched: HashMap<*const Index, Arc<Index>> = HashMap::new();
        // parse lines: (action, index, id, source)
        // (action, index, id, source, retry_on_conflict, if_seq_no + if_primary_term)
        type Op<'b> = (
            String,
            String,
            Option<String>,
            Option<&'b [u8]>,
            u32,
            Option<(u64, u64)>,
        );
        let mut ops: Vec<Op> = Vec::new();
        let mut last_alias: Option<(String, bool)> = None;
        let mut routings: Vec<Option<String>> = Vec::new();
        // (position of an action on an alias, the routing it gives itself)
        let mut own_routings: Vec<(usize, String)> = Vec::new();
        // (position of the action, its `pipeline`)
        let mut op_pipelines: Vec<(usize, String)> = Vec::new();
        // (position of an update, the `_source` it answers with)
        let mut op_sources: Vec<(usize, J)> = Vec::new();
        // (position of an action that cannot be done, why)
        let mut wrong: Vec<(usize, EsError)> = Vec::new();
        // documents rewritten by a pipeline: (index, id, source); the actions borrow the sources from here
        let mut replaced: Vec<Option<(String, Option<String>, Vec<u8>)>> = Vec::new();
        while let Some((number, line)) = lines.next() {
            // the common line `{"index": {"_index": "name", "_id": "id"}}` is read without building a JSON tree;
            // any other line goes through the full parse (both give the same fields)
            let simple = simple_action_line(line);
            let (action, m, simple_index, simple_id) = match simple {
                Some((action, index, id)) => (action, J::Null, index, id),
                None => {
                    let (action, m) = crate::bulkline::action(number, line)?;
                    (action, m, None, None)
                }
            };
            let m = &m;
            let idx = simple_index
                .or_else(|| m.get("_index").and_then(|x| x.as_str()))
                .map(String::from)
                .or(default_index.map(|s| s.to_string()))
                .ok_or_else(|| {
                    EsError::new(
                        400,
                        "action_request_validation_exception",
                        "Validation Failed: 1: index is missing;",
                    )
                })?;
            // (what is wrong with one action is the answer to that one)
            let mut early = None;
            let idx = crate::dmname::resolve(&idx).unwrap_or_else(|e| {
                early = Some(e);
                idx
            });
            let id = match simple_id {
                Some(id) => Some(id.to_string()),
                None => m
                    .get("_id")
                    .filter(|x| !x.is_null())
                    .map(|x| x.as_str().map(String::from).unwrap_or_else(|| x.to_string())),
            };
            let src = match action {
                "delete" => None,
                _ => {
                    let doc = lines.next().map(|(_, doc)| doc);
                    Some(doc.ok_or_else(|| EsError::illegal("The bulk request must be terminated by a newline [\\n]"))?)
                }
            };
            Self::check_id(id.as_deref())?;
            if id.as_deref() == Some("") {
                early.get_or_insert_with(|| EsError::illegal("if _id is specified it must not be empty"));
            }
            // (before anything is told of the alias or index)
            if early.is_none() {
                early = crate::scope::check_write(self, &idx).err();
            }
            if early.is_none() {
                early = self.check_required(&idx, Self::required(req, m)).err();
            }
            let retry = util::retries(m.get("retry_on_conflict"))?;
            if let Some(p) = m.get("pipeline").and_then(|x| x.as_str()) {
                op_pipelines.push((ops.len(), p.to_string()));
            }
            if action == "update" {
                op_sources.extend(source_of_line(req, m, number)?.map(|s| (ops.len(), s)));
            }
            let given = m.get("routing").and_then(J::as_str).or(req.param("routing"));
            let given = given.map(String::from);
            // (the routing of an alias comes from the catalog; other targets take the given one)
            if last_alias.as_ref().is_some_and(|(n, alias)| n == &idx && !alias) {
                routings.push(given);
            } else {
                let alias = self.cat().aliases.contains_key(&idx);
                if let Some(r) = given.as_ref().filter(|_| alias) {
                    own_routings.push((ops.len(), r.clone()));
                }
                routings.push(self.write_routing(&idx, given.as_deref()).unwrap_or_else(|e| {
                    early.get_or_insert(e);
                    None
                }));
                last_alias = Some((idx.clone(), alias));
            }
            if let Some(e) = early {
                wrong.push((ops.len(), kept.keep(e)));
            }
            let cas = Self::cas_meta(m, action, id.as_deref())?;
            ops.push((action.to_string(), idx, id, src, retry, cas));
        }
        // ingest pipelines: named in the request, in an action, or set on an index. Most requests have none,
        // and then nothing below runs.
        let mut dropped: Vec<bool> = Vec::new();
        let mut ingest_errors: Vec<Option<EsError>> = Vec::new();
        let mut ingest_took: Option<u64> = None;
        // (from which operation on all are refused, and why: once one was, for want of memory, all after it are. A later
        // operation on a document must not overtake an earlier one that the client sends again)
        let mut refused: Option<(usize, EsError)> = None;
        if !wrong.is_empty() {
            ingest_errors.resize_with(ops.len(), || None);
            for (i, e) in wrong {
                ingest_errors[i] = Some(e);
            }
        }
        if req.param("pipeline").is_some() || !op_pipelines.is_empty() || {
            let mut seen = std::collections::HashSet::new();
            let mut names = ops.iter().map(|op| op.1.as_str());
            names.any(|idx| seen.insert(idx) && crate::ingest::has_pipeline(self, idx))
        } {
            let ingest_t0 = Instant::now();
            let mut ran = false;
            dropped = vec![false; ops.len()];
            ingest_errors.resize_with(ops.len(), || None);
            replaced.resize_with(ops.len(), || None);
            let named = |i: usize| {
                let at = op_pipelines.binary_search_by_key(&i, |(at, _)| *at).ok();
                at.map(|at| op_pipelines[at].1.as_str()).or(req.param("pipeline"))
            };
            // (documents whose pipelines took too long)
            let mut slow = 0;
            for (i, (action, idx, id, src, _, _)) in ops.iter().enumerate() {
                if i % crate::enrich::AHEAD == 0 {
                    let next = ops.iter().enumerate().skip(i).take(crate::enrich::AHEAD);
                    let made = next.filter(|(_, o)| matches!(o.0.as_str(), "index" | "create"));
                    crate::enrich::ahead(
                        self,
                        made.filter_map(|(i, o)| Some((named(i), &*o.1, &**o.3.as_ref()?))),
                    );
                }
                let Some(source) = src.filter(|_| ingest_errors[i].is_none()) else {
                    continue;
                };
                let requested = named(i);
                // (the routing of the request, not that of an alias)
                let own = own_routings.binary_search_by_key(&i, |(at, _)| *at).ok();
                let given = match self.cat().aliases.contains_key(idx) {
                    true => own.map(|at| own_routings[at].1.clone()),
                    false => routings[i].clone(),
                };
                let of = given.as_deref();
                if action == "update" {
                    let (new, id) = (&mut slow, id.as_deref());
                    let done = crate::bulkline::update_through_pipelines(new, self, requested, idx, id, of, source);
                    let done = done.and_then(|new| {
                        new.map(|new| press.longer(source.len(), new.len()).map(|()| new))
                            .transpose()
                    });
                    match done {
                        Ok(None) => {}
                        Ok(Some(new)) => {
                            ran = true;
                            replaced[i] = Some((idx.clone(), ops[i].2.clone(), new));
                        }
                        Err(e) => {
                            let e = kept.keep(e);
                            let full = short_of_memory(&e).then(|| e.clone());
                            ingest_errors[i] = Some(e);
                            if let Some(e) = full {
                                refused = Some((i + 1, e));
                                break;
                            }
                        }
                    }
                    continue;
                }
                let done = crate::ingest::apply_within(&mut slow, self, requested, idx, id.as_deref(), of, source);
                ran |= !matches!(done, Ok(crate::ingest::Ingested::Unchanged));
                let error = match done {
                    Ok(crate::ingest::Ingested::Unchanged) => None,
                    Ok(crate::ingest::Ingested::Doc {
                        index,
                        id: new,
                        source: s,
                    }) => match press.longer(source.len(), s.len()).and_then(|()| {
                        // (the routing is that of the index or alias it goes to in the end)
                        if &index != idx {
                            routings[i] = self.write_routing(&index, given.as_deref())?;
                        }
                        Ok(index)
                    }) {
                        Ok(index) => {
                            replaced[i] = Some((index, new, s));
                            None
                        }
                        Err(e) => Some(e),
                    },
                    Ok(crate::ingest::Ingested::Dropped) => {
                        dropped[i] = true;
                        None
                    }
                    Err(e) => Some(e),
                };
                let Some(e) = error.map(|e| kept.keep(e)) else {
                    continue;
                };
                let full = short_of_memory(&e).then(|| e.clone());
                ingest_errors[i] = Some(e);
                if let Some(e) = full {
                    refused = Some((i + 1, e));
                    break;
                }
            }
            ingest_took = ran.then(|| ingest_t0.elapsed().as_millis() as u64);
        }
        if crate::inference::any(self) {
            replaced.resize_with(ops.len(), || None);
            ingest_errors.resize_with(ops.len(), || None);
            dropped.resize(ops.len(), false);
            let mut targets = crate::semantic::Targets::default();
            let mut found = Vec::new();
            for (i, (action, idx, _, src, ..)) in ops.iter().enumerate() {
                let new = replaced[i].as_ref();
                let (idx, src) = new.map_or((idx, *src), |(idx, _, s)| (idx, Some(s.as_slice())));
                let Some(text) = src.filter(|_| action != "delete" && !dropped[i] && ingest_errors[i].is_none()) else {
                    continue;
                };
                let index = targets.of(idx, || {
                    crate::scope::check_write(self, idx)?;
                    self.write_target_op(idx, action == "create", Some(text))
                });
                if let Some(index) = index {
                    found.push((i, crate::semantic::Op { index, action, text }));
                }
            }
            let (places, found): (Vec<usize>, Vec<_>) = found.into_iter().unzip();
            let made = crate::semantic::prepare(self, &found, false, &mut |from, to| press.longer(from, to));
            drop(found);
            for (i, made) in places.into_iter().zip(made) {
                match made {
                    Ok(None) => {}
                    Ok(Some(text)) => {
                        let (idx, id) = match replaced[i].take() {
                            Some((idx, id, _)) => (idx, id),
                            None => (ops[i].1.clone(), ops[i].2.clone()),
                        };
                        replaced[i] = Some((idx, id, text));
                    }
                    Err(e) => ingest_errors[i] = Some(kept.keep(e)),
                }
            }
        }
        if crate::scope::is_limited() {
            ingest_errors.resize_with(ops.len(), || None);
            let mut last = None;
            for (i, (_, idx, id, ..)) in ops.iter().enumerate() {
                let new = replaced.get(i).and_then(|r| r.as_ref());
                let (idx, id) = new.map_or((idx, id), |(idx, id, _)| (idx, id));
                if let (None, Some(id)) = (&ingest_errors[i], id) {
                    let r = crate::scope::check_doc(
                        self,
                        crate::auth::Role::Write,
                        idx,
                        id,
                        routings[i].as_deref(),
                        &mut last,
                    );
                    ingest_errors[i] = r.err();
                }
            }
        }
        let ops: Vec<Op> = ops
            .into_iter()
            .enumerate()
            .map(
                |(i, (action, idx, id, src, retry, cas))| match replaced.get(i).and_then(|r| r.as_ref()) {
                    Some((index, new_id, source)) => (
                        action,
                        index.clone(),
                        new_id.clone(),
                        Some(source.as_slice()),
                        retry,
                        cas,
                    ),
                    None => (action, idx, id, src, retry, cas),
                },
            )
            .collect();
        let skip: Vec<bool> = (0..ops.len())
            .map(|i| dropped.get(i) == Some(&true) || ingest_errors.get(i).is_some_and(|e| e.is_some()))
            .collect();
        let skipped = |i: usize| skip[i];
        // the operations of each name, once a stream may have to be made
        let mut by_name = None;
        // a delete makes no index, unless its version has to be kept
        let is_plain_delete = |action: &str, idx: &str, cas: &Option<(u64, u64)>| {
            action == "delete"
                && !matches!(cas, Some((_, crate::index::EXTERNAL | crate::index::EXTERNAL_GTE)))
                && crate::datastream::get(self, idx).is_none()
        };
        // the write targets that are an index or an alias of the catalog (not a data stream, which looks at each
        // document) are resolved once per request, with their blocks and whether their mapping has a join field
        let mut targets: HashMap<&str, Option<EsResult<(Arc<Index>, bool)>>> = HashMap::new();
        let mut failed = crate::datastream::Failed::default();
        for (i, (action, idx, ..)) in ops.iter().enumerate() {
            // (nothing is made for what is not written)
            if targets.contains_key(idx.as_str()) || skipped(i) || is_plain_delete(action, idx, &ops[i].5) {
                continue;
            }
            let plain = crate::datastream::get(self, idx).is_none() && {
                let c = self.cat();
                c.indices.contains_key(idx.as_str()) || c.aliases.contains_key(idx.as_str())
            };
            let resolve = || {
                self.write_target_op(idx, false, None).map(|i| {
                    let join = i
                        .mapping()
                        .fields
                        .values()
                        .any(|f| f.declared.as_deref() == Some("join"));
                    (i, join)
                })
            };
            // (the permission is checked here for every target: the threads below do not know the caller)
            let target = match crate::scope::check_write(self, idx) {
                Ok(()) => plain.then(resolve),
                Err(e) => Some(Err(e)),
            };
            // (streams are created here: it may have to wait, which the threads below must not)
            if target.is_none() {
                crate::util::in_time();
                let of = by_name.get_or_insert_with(|| {
                    let mut all: HashMap<&str, Vec<usize>> = HashMap::new();
                    for (i, op) in ops.iter().enumerate() {
                        all.entry(op.1.as_str()).or_default().push(i);
                    }
                    all
                });
                let docs = of.get(idx.as_str()).into_iter().flatten().map(|i| &ops[*i]);
                failed.create(self, idx, docs.map(|op| (op.0 == "create", op.3)));
            }
            targets.insert(idx.as_str(), target);
        }
        for (i, op) in ops.iter().enumerate() {
            if !targets.contains_key(op.1.as_str()) && !skipped(i) {
                let there = crate::scope::check_write(self, &op.1).and_then(|()| self.delete_target(&op.1));
                targets.insert(op.1.as_str(), Some(there.map(|i| (i, false))));
            }
        }
        // parse documents in parallel; apply in order
        // (with the text of the document: a copy that can still be refused)
        type Prepared = EsResult<(Arc<Index>, Option<(crate::index::ParsedDoc, Arc<[u8]>)>)>;
        let windows = bulk_windows(
            // (an operation without a document takes memory, too)
            ops.iter().map(|op| 256 + op.3.map_or(0, |s| s.len())),
            crate::memgov::sizes().bulk_window,
            // (what each takes on its way to the shards is asked for at once)
            match crate::memgov::GOV.ceiling() {
                0 => usize::MAX,
                c => (c / 10 / crate::index::NewDoc::HANDED_ON).max(1000),
            },
        );
        // the items, serialized as they come (comma-separated), after a place for the head of the answer. They have their
        // place before the first operation is done: from there on nothing is refused but single operations.
        const HEAD: usize = BulkItems::HEAD;
        // (as they are written: a name that is wrong may be all control characters. One that is right tells the index
        // behind it, whose name is no longer than 255 bytes)
        let names: HashMap<&str, usize> = targets
            .iter()
            .map(|(name, t)| {
                let index = match t {
                    Some(Ok((i, _))) => i.name.len(),
                    Some(Err(_)) => 0,
                    None => 255,
                };
                (*name, util::escaped(name).max(index))
            })
            .collect();
        let place = |op: &Op| {
            let id = op.2.as_deref().map_or(20, util::escaped);
            BulkItems::ITEM + op.0.len() + id + names.get(op.1.as_str()).copied().unwrap_or(255)
        };
        let owed = ops.iter().map(place).sum::<usize>();
        crate::memgov::take(2 * (HEAD + owed), "<http_response>");
        let mut items = BulkItems::new(owed);
        crate::memgov::commit();
        // (a `drop` processor: the item is acknowledged and nothing is written)
        let noop = |(action, idx, id, ..): &Op| {
            json!({ action.as_str(): {
                "_index": idx, "_id": id.as_deref().unwrap_or("auto-generated"), "_version": -3, "result": "noop",
                "_shards": {"total": 0, "successful": 0, "failed": 0}, "status": 200
            }})
        };
        for window in windows {
            if window.start > 0 && refused.is_none() {
                let e = crate::memgov::settled(req.body.len(), std::time::Duration::from_secs(5)).err();
                refused = e.map(|e| (window.start, e));
            }
            // (those up to there are still done)
            if let Some((_, full)) = refused.as_ref().filter(|(from, _)| *from <= window.start) {
                for (i, op) in window.clone().zip(&ops[window]) {
                    if dropped.get(i) == Some(&true) {
                        items.push(&noop(op), place(op));
                        continue;
                    }
                    errors = true;
                    let own = ingest_errors.get(i).and_then(Option::as_ref);
                    let it = Self::item_err(&op.1, op.2.as_deref().unwrap_or(""), own.unwrap_or(full));
                    items.push(&json!({ op.0.as_str(): it }), place(op));
                }
                continue;
            }
            // (the operations of one window; those of the windows before are in the buffers, which have a limit)
            crate::memgov::next_part();
            let end = refused.as_ref().map_or(window.end, |r| r.0.min(window.end));
            // (the ids made for documents that fail: their errors name them)
            let made_ids = std::sync::Mutex::new(crate::btree::BTreeMap::<usize, String>::new());
            let id_of_failed = |i: usize| -> String {
                ops[i].2.clone().unwrap_or_else(|| {
                    let mut made = made_ids.lock().unwrap_or_else(|p| p.into_inner());
                    made.entry(i).or_insert_with(util::new_id).clone()
                })
            };
            let prepare = || -> Vec<Prepared> {
                use rayon::prelude::*;
                // (a thread that waits for the parts of a search does some of these meanwhile: the end of that search is
                // not theirs)
                let mode = crate::exec::Mode::current();
                ops[window.start..end]
                    .par_iter()
                    .enumerate()
                    .map(|(k, (action, idx, id, src, _, _))| {
                        mode.run(|| {
                            crate::memgov::guarded(|| {
                                let i = window.start + k;
                                if skipped(i) {
                                    return Err(EsError::new(500, "exception", "bulk item without a target"));
                                }
                                let (index, join) = match targets.get(idx.as_str()) {
                                    Some(Some(r)) => r.clone()?,
                                    _ => {
                                        failed.check(idx, action == "create", src.as_deref())?;
                                        // (may create the index: that ends nowhere half way, see `write_target_op`)
                                        (self.write_target_op(idx, action == "create", src.as_deref())?, true)
                                    }
                                };
                                self.copies_there(&index, id.as_deref(), routings[i].as_deref(), copies, req)?;
                                let parsed = match (action.as_str(), src) {
                                    // dropped or failed in a pipeline: nothing to parse
                                    _ if skipped(i) => None,
                                    ("index" | "create", Some(s)) => {
                                        let v: J = crate::jsonin::from_slice(s).map_err(|e| {
                                            EsError::document_parsing(format!(
                                                "[1:{}] failed to parse: {e}",
                                                e.column()
                                            ))
                                        })?;
                                        if !v.is_object() {
                                            return Err(EsError::document_parsing(
                                                "[1:1] failed to parse: root must be an object",
                                            ));
                                        }
                                        if index.mapping().routing_required
                                            && routings[i].as_deref().is_none_or(str::is_empty)
                                        {
                                            index.check_routing(&id_of_failed(i), None)?;
                                        }
                                        if join {
                                            crate::join::routing_check(&index, &v, routings[i].is_some()).map_err(
                                                |mut e| {
                                                    e.fill_doc(Some(s), &id_of_failed(i));
                                                    e
                                                },
                                            )?;
                                        }
                                        let mut d = index.parse_doc(&v).map_err(|mut e| {
                                            e.fill_doc(Some(s), &id_of_failed(i));
                                            e
                                        })?;
                                        d.set_routing(routings[i].clone())?;
                                        drop(v);
                                        Some((d, Arc::from(*s)))
                                    }
                                    _ => None,
                                };
                                Ok((index, parsed))
                            })
                        })
                    })
                    .collect()
            };
            // (there is one error for all that are refused, however many: nothing could refuse a copy for each)
            let mut prepared = match crate::memgov::guarded(|| Ok(self.pool.install(prepare))) {
                Ok(p) => p,
                Err(e) => {
                    refused = Some((window.start, e));
                    Vec::new()
                }
            };
            if let Some(k) = prepared.iter().position(|p| p.as_ref().is_err_and(short_of_memory)) {
                prepared.truncate(k + 1);
                if let Some(Err(e)) = prepared.pop() {
                    refused = Some((window.start + k, e));
                }
            }
            // (what the operations take beside their documents, from here to their place in the buffers of the shards)
            let ids = ops[window.start..window.start + prepared.len()]
                .iter()
                .map(|op| op.2.as_deref().map_or(24, str::len));
            let more = ids.map(|n| crate::index::NewDoc::HANDED_ON + 4 * n).sum::<usize>();
            match crate::memgov::check_room(more, "<bulk_operations>") {
                Ok(()) => crate::memgov::granted(more),
                Err(e) => {
                    prepared.clear();
                    refused = Some((window.start, e));
                }
            }
            // the index/create operations up to the next delete or update take each shard's lock once (see
            // `Index::index_docs`); deletes and updates stay one by one, in order
            type Applied = EsResult<(Arc<Index>, String, crate::index::OpOutcome, u16)>;
            let mut applied: Vec<Option<Applied>> = prepared.iter().map(|_| None).collect();
            let mut prepared: Vec<Option<Prepared>> = prepared.into_iter().map(Some).collect();
            type Group = (Arc<Index>, Vec<usize>, Vec<crate::index::NewDoc>);
            let run = |from: usize, prepared: &mut [Option<Prepared>], applied: &mut [Option<Applied>]| {
                let mut groups: Vec<Group> = Vec::new();
                let mut places: HashMap<*const Index, usize> = HashMap::new();
                let all = ops[window.start..].iter().enumerate().take(prepared.len());
                for (k, (action, _, id, _, _, cas)) in all.skip(from) {
                    if !matches!(action.as_str(), "index" | "create") {
                        break;
                    }
                    if skipped(window.start + k) || !matches!(prepared[k], Some(Ok(_))) {
                        continue;
                    }
                    let Some(Ok((index, parsed))) = prepared[k].take() else {
                        continue;
                    };
                    let (doc, source) = parsed.unwrap_or_else(|| (Default::default(), Arc::from(&[][..])));
                    let doc = crate::index::NewDoc {
                        id: id.clone().unwrap_or_else(util::new_id),
                        source,
                        doc,
                        create: action == "create",
                        if_seq: *cas,
                        auto_id: id.is_none(),
                    };
                    let at = *places.entry(Arc::as_ptr(&index)).or_insert_with(|| {
                        groups.push((index, Vec::new(), Vec::new()));
                        groups.len() - 1
                    });
                    groups[at].1.push(k);
                    groups[at].2.push(doc);
                }
                for (index, at, docs) in groups {
                    let ids: Vec<String> = docs.iter().map(|d| d.id.clone()).collect();
                    for ((i, id), r) in at.into_iter().zip(ids).zip(index.index_docs(docs)) {
                        applied[i] = Some(r.map(|o| {
                            let st = if matches!(o.result, OpResult::Created) {
                                201
                            } else {
                                200
                            };
                            (index.clone(), id, o, st)
                        }));
                    }
                }
            };
            for (k, op) in ops[window.clone()].iter().enumerate() {
                let i = window.start + k;
                // (the first of those that go together)
                if matches!(op.0.as_str(), "index" | "create")
                    && matches!(prepared.get(k), Some(Some(Ok(_))))
                    && !skipped(i)
                {
                    run(k, &mut prepared, &mut applied);
                }
                let prep = prepared.get_mut(k).and_then(Option::take);
                if dropped.get(i) == Some(&true) {
                    items.push(&noop(op), place(op));
                    continue;
                }
                let (action, idx, id, src, retry, cas) = op;
                let mut got = None;
                let res: Applied = (|| {
                    if let Some(r) = applied.get_mut(k).and_then(Option::take) {
                        return r;
                    }
                    if let Some(e) = ingest_errors.get_mut(i).and_then(|e| e.take()) {
                        return Err(e);
                    }
                    if let Some((_, e)) = refused.as_ref().filter(|(from, _)| *from <= i) {
                        return Err(e.clone());
                    }
                    let (index, parsed) =
                        prep.ok_or_else(|| EsError::new(500, "exception", "bulk item applied twice"))??;
                    drop(parsed);
                    match action.as_str() {
                        "delete" => {
                            let id = id.clone().ok_or_else(|| {
                                EsError::new(
                                    400,
                                    "action_request_validation_exception",
                                    "Validation Failed: 1: id is missing;",
                                )
                            })?;
                            let o = index.delete_doc_cas(&id, routings[i].as_deref(), *cas)?;
                            let st = if matches!(o.result, OpResult::NotFound) {
                                404
                            } else {
                                200
                            };
                            Ok((index, id, o, st))
                        }
                        _ => {
                            let id = id.clone().ok_or_else(|| {
                                EsError::new(
                                    400,
                                    "action_request_validation_exception",
                                    "Validation Failed: 1: id is missing;",
                                )
                            })?;
                            let mut body = guarded_reading(|| crate::updates::read(src.unwrap_or(b"{}")))?;
                            if let (Ok(at), J::Object(b)) =
                                (op_sources.binary_search_by_key(&i, |(at, _)| *at), &mut body)
                            {
                                b.insert("_source".into(), op_sources[at].1.clone());
                            }
                            let (o, g) = self.do_update(&index, &id, routings[i].as_deref(), &body, *retry, *cas)?;
                            got = g;
                            let st = if matches!(o.result, OpResult::Created) {
                                201
                            } else {
                                200
                            };
                            Ok((index, id, o, st))
                        }
                    }
                })();
                match res {
                    Ok((index, id, o, st)) => {
                        let forced = Self::forced(req);
                        items.write(place(op), |out| match got {
                            None => Self::write_item_ok(out, action.as_str(), &index, &id, &o, st, forced),
                            Some(g) => {
                                let mut item = Self::item_ok(&index, &id, &o, st, forced);
                                item["get"] = g;
                                out.extend(crate::util_fmt::to_vec(&json!({ action.as_str(): item })));
                            }
                        });
                        touched.entry(Arc::as_ptr(&index)).or_insert(index);
                    }
                    Err(e) => {
                        errors = true;
                        if short_of_memory(&e) && refused.as_ref().is_none_or(|(from, _)| *from > i) {
                            refused = Some((i + 1, e.clone()));
                        }
                        let e = kept.keep(e);
                        let auto = made_ids.lock().unwrap_or_else(|p| p.into_inner()).remove(&i);
                        let it = Self::item_err(idx, id.as_deref().or(auto.as_deref()).unwrap_or(""), &e);
                        items.push(&json!({ action.as_str(): it }), place(op));
                    }
                }
            }
        }
        // (the operations are done, and their answer tells of each: a refresh that fails takes none of them back)
        for i in touched.values() {
            if let Err(e) = self.after_write(req, std::slice::from_ref(i)) {
                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "a refresh after a bulk failed"; index = i.name.as_str(), error = e.reason.as_str());
            }
        }
        let mut items = items.buf;
        items.push(b']');
        if let Some(t) = ingest_took {
            items.extend_from_slice(format!(",\"ingest_took\":{t}").as_bytes());
        }
        items.push(b'}');
        let took = t0.elapsed().as_millis() as u64;
        let head = format!("{{\"errors\":{errors},\"took\":{took},\"items\":[");
        let start = HEAD - head.len();
        items[start..HEAD].copy_from_slice(head.as_bytes());
        items.drain(..start);
        Ok(Response::json(200, items))
    }

    /// Refuses a write that asks for more copies of its shard than there are. (There is one of each here, and no other
    /// will come: nobody waits.)
    fn copies_there(
        &self,
        index: &Index,
        id: Option<&str>,
        routing: Option<&str>,
        copies: crate::params::Copies,
        req: &Request,
    ) -> EsResult<()> {
        if matches!(copies, crate::params::Copies::These(0 | 1)) {
            return Ok(());
        }
        let needed = copies.needed(index.settings.read().map_or(0, |s| s.replicas));
        if needed <= 1 {
            return Ok(());
        }
        let shard = index.shard_of(id.unwrap_or(""), routing);
        Err(crate::params::too_few_copies(&index.name, shard, 1, needed, req))
    }

    fn index_one(&self, req: &Request, idx: &str, id: Option<&&str>, create: bool) -> EsResult<Response> {
        crate::memgov::admit_write(req.body.len())?;
        let create = create || req.param("op_type") == Some("create");
        let id = id.copied();
        Self::check_id(id)?;
        let cas = Self::cas_param(req, if create || id.is_none() { "create" } else { "index" }, id)?;
        self.check_required(idx, Self::required(req, &J::Null))?;
        // an ingest pipeline may rewrite the document, send it elsewhere or drop it
        let mut target = (idx.to_string(), id.map(String::from));
        let mut rewritten: Option<Vec<u8>> = None;
        if req.param("pipeline").is_some() || crate::ingest::has_pipeline(self, idx) {
            let routing = req.param("routing");
            match crate::ingest::apply(self, req.param("pipeline"), idx, id, routing, &req.body)? {
                crate::ingest::Ingested::Unchanged => {}
                crate::ingest::Ingested::Doc { index, id, source } => {
                    target = (index, id);
                    rewritten = Some(source);
                }
                crate::ingest::Ingested::Dropped => {
                    return ok(json!({
                        "_index": idx, "_id": target.1.as_deref().unwrap_or("auto-generated"), "_version": -3,
                        "result": "noop", "_shards": {"total": 0, "successful": 0, "failed": 0}
                    }));
                }
            }
        }
        // (the pipelines may have chosen a document that is not there for the one who asks)
        if let (true, Some(id)) = (rewritten.is_some(), &target.1) {
            crate::scope::check_doc(
                self,
                crate::auth::Role::Write,
                &target.0,
                id,
                req.param("routing"),
                &mut None,
            )?;
        }
        // (of the index or alias it goes to in the end)
        let routing = self.write_routing(&target.0, req.param("routing"))?;
        let index = self.write_target_op(
            &target.0,
            create || target.1.is_none() && req.param("op_type") != Some("index"),
            Some(rewritten.as_deref().unwrap_or(&req.body)),
        )?;
        let copies = crate::params::Copies::of(req)?;
        self.copies_there(&index, target.1.as_deref(), routing.as_deref(), copies, req)?;
        let text = rewritten.as_deref().unwrap_or(&req.body);
        if let Some(text) = crate::semantic::prepare_one(self, &index, "index", text)? {
            rewritten = Some(text);
        }
        let (id, o) = self.do_index(
            &index,
            target.1,
            rewritten.as_deref().unwrap_or(&req.body),
            create,
            cas,
            routing.as_deref(),
        )?;
        self.after_write(req, std::slice::from_ref(&index))?;
        let mut b = Self::item_ok(&index, &id, &o, 0, Self::forced(req));
        if let Some(x) = b.as_object_mut() {
            x.remove("status");
        }
        let st = if matches!(o.result, OpResult::Created) {
            201
        } else {
            200
        };
        Ok(Response::json(st, crate::util_fmt::to_vec(&b)))
    }

    /// The index a delete goes to: none is made for it.
    fn delete_target(&self, name: &str) -> EsResult<Arc<Index>> {
        let index = self.cat().write_index(name)?;
        let index = index.ok_or_else(|| EsError::index_not_found(name))?;
        index.check_write_block()?;
        Ok(index)
    }

    fn delete_one(&self, req: &Request, idx: &str, id: &str) -> EsResult<Response> {
        Self::check_id(Some(id))?;
        let cas = Self::cas_param(req, "delete", Some(id))?;
        let index = match cas {
            // (the version of a document that is not there is kept, too)
            Some((_, crate::index::EXTERNAL | crate::index::EXTERNAL_GTE)) => self.write_target(idx)?,
            _ => self.delete_target(idx)?,
        };
        let routing = self.write_routing(idx, req.param("routing"))?;
        let copies = crate::params::Copies::of(req)?;
        self.copies_there(&index, Some(id), routing.as_deref(), copies, req)?;
        let o = index.delete_doc_cas(id, routing.as_deref(), cas)?;
        self.after_write(req, std::slice::from_ref(&index))?;
        let mut b = Self::item_ok(&index, id, &o, 0, Self::forced(req));
        if let Some(x) = b.as_object_mut() {
            x.remove("status");
        }
        Ok(Response::json(
            if matches!(o.result, OpResult::NotFound) {
                404
            } else {
                200
            },
            crate::util_fmt::to_vec(&b),
        ))
    }

    fn update_one(&self, req: &Request, idx: &str, id: &str) -> EsResult<Response> {
        crate::memgov::admit_write(req.body.len())?;
        Self::check_id(Some(id))?;
        let cas = Self::cas_param(req, "update", Some(id))?;
        let retry = util::retries(req.param("retry_on_conflict").map(J::from).as_ref())?;
        let mut text = update_text(req, cas, retry)?;
        self.check_required(idx, Self::required(req, &J::Null))?;
        if crate::ingest::has_pipeline(self, idx) {
            let new = crate::bulkline::update_through_pipelines(
                &mut 0,
                self,
                None,
                idx,
                Some(id),
                req.param("routing"),
                &text,
            )?;
            text = new.unwrap_or(text);
        }
        let mut body = guarded_reading(|| crate::updates::read(&text))?;
        let index = self.write_target(idx).map_err(EsError::closed_is_a_block)?;
        let copies = crate::params::Copies::of(req)?;
        self.copies_there(&index, Some(id), req.param("routing"), copies, req)?;
        if let Some(text) = crate::semantic::prepare_one(self, &index, "update", &text)? {
            body = guarded_reading(|| crate::updates::read(&text))?;
        }
        let routing = self.write_routing(idx, req.param("routing"))?;
        let (o, got) = self.do_update(&index, id, routing.as_deref(), &body, retry, cas)?;
        self.after_write(req, std::slice::from_ref(&index))?;
        let mut b = Self::item_ok(&index, id, &o, 0, Self::forced(req));
        if let Some(x) = b.as_object_mut() {
            x.remove("status");
            x.extend(got.map(|g| ("get".to_string(), g)));
        }
        Ok(Response::json(
            if matches!(o.result, OpResult::Created) {
                201
            } else {
                200
            },
            crate::util_fmt::to_vec(&b),
        ))
    }

    /// The one index that `name` stands for in a request for one document.
    pub(crate) fn one_index(&self, name: &str) -> EsResult<Arc<Index>> {
        let mut list = self.cat().resolve(name, false)?;
        if list.len() > 1 {
            let all: Vec<&str> = list.iter().map(|i| i.name.as_str()).collect();
            return Err(EsError::illegal(format!(
                "alias [{name}] has more than one index associated with it [{}], can't execute a single index op",
                all.join(", ")
            )));
        }
        list.pop().ok_or_else(|| EsError::index_not_found(name))
    }

    fn get_doc(&self, req: &Request, idx: &str, id: &str) -> EsResult<Response> {
        let index = self.one_index(idx)?;
        let realtime = req.param("realtime") != Some("false");
        let given = self.write_routing(idx, req.param("routing"))?;
        index.check_routing(id, given.as_deref())?;
        if let Some((src, seq, ver)) = index.get_doc(id, given.as_deref(), realtime)? {
            let routing = index.get_routing(id, given.as_deref());
            return found_doc(req, &index, id, (&src, seq, ver, routing.as_deref()));
        }
        Ok(Response::json(
            404,
            crate::util_fmt::to_vec(&json!({"_index": index.name, "_id": id, "found": false})),
        ))
    }

    fn get_source(&self, req: &Request, idx: &str, id: &str) -> EsResult<Response> {
        let filter = source_filter(req)?;
        let realtime = req.param("realtime") != Some("false");
        let given = self.write_routing(idx, req.param("routing"))?;
        let index = self.one_index(idx)?;
        index.check_routing(id, given.as_deref())?;
        match index.get_doc(id, given.as_deref(), realtime)? {
            Some((src, _, _)) => found_source(req, &index, id, &src, &filter),
            None => Err(no_source(idx, id)),
        }
    }

    /// Search targets: all shards of the indices (in order of index name and shard number, as in ES).
    pub(crate) fn targets(&self, expr: &str, req: &Request) -> EsResult<Vec<Target>> {
        self.targets_in(&self.catalog(), expr, req)
    }

    fn targets_in(&self, cat: &Catalog, expr: &str, req: &Request) -> EsResult<Vec<Target>> {
        let named = crate::scope::narrow(self, "POST", "_search", Some(expr))?;
        let expr = named.as_deref().unwrap_or(expr);
        let list = cat.resolve(expr, true)?;
        // preference=_shards:0,2 — only the given shards
        let only = crate::params::shards_of_preference(req)?;
        let mut out = Vec::new();
        for i in list {
            i.check_whole()?;
            i.note_search();
            for s in &i.shards {
                if only.as_ref().is_some_and(|o| !o.contains(&s.id)) {
                    continue;
                }
                out.push(Target {
                    index: i.clone(),
                    shard: s.id,
                    snap: s.snapshot(),
                });
            }
        }
        Ok(out)
    }

    /// Whether the caller may still read what a context was opened over: the rights may have been taken since.
    fn still_read(&self, targets: &[Target]) -> EsResult<()> {
        let names: crate::btree::BTreeSet<&str> = targets.iter().map(|t| t.index.name.as_str()).collect();
        crate::scope::still_read(self, names)
    }

    pub(crate) fn search_body(&self, req: &Request) -> EsResult<J> {
        let mut body = object_body(req)?;
        if let Some(source) = source_of_url(req) {
            if body.is_null() {
                body = json!({});
            }
            // (what the body says is read all the same)
            search::parse_source(body.get("_source"))?;
            body["_source"] = source;
        }
        // URL parameters that duplicate the body
        for (k, v) in &req.query {
            match k.as_str() {
                // the query string of the URL replaces the query of the body, as in Elasticsearch
                "q" => {
                    if body.is_null() {
                        body = json!({});
                    }
                    body["query"] = crate::querystring::from_url(&req.query).unwrap_or(J::Null);
                }
                "track_total_hits" => {
                    let val = match v.as_str() {
                        "true" | "" => J::Bool(true),
                        "false" => J::Bool(false),
                        n => json!(n.parse::<u64>().map_err(|_| EsError::illegal(format!(
                            "Failed to parse int parameter [track_total_hits] with value [{n}]"
                        )))?),
                    };
                    if body.is_null() {
                        body = json!({});
                    }
                    body["track_total_hits"] = val;
                }
                "sort" => {
                    if body.is_null() {
                        body = json!({});
                    }
                    let sorts = v.split(',').map(|s| match s.split_once(':') {
                        Some((f, o)) => json!({ f: o }),
                        None => J::String(s.into()),
                    });
                    // (after those of the body)
                    let mut all = match body["sort"].take() {
                        J::Null => vec![],
                        J::Array(a) => a,
                        one => vec![one],
                    };
                    all.extend(sorts);
                    body["sort"] = J::Array(all);
                }
                // (what the body does not say is read where the parameters are)
                "from"
                | "size"
                | "terminate_after"
                | "version"
                | "seq_no_primary_term"
                | "explain"
                | "track_scores"
                | "timeout"
                | "stored_fields"
                    if body.get(k).is_some_and(|b| !b.is_object())
                        && (k != "timeout"
                            || crate::util::parse_duration(&crate::query::json_text(&body[k.as_str()])).is_some()) =>
                {
                    body[k.as_str()] = match k.as_str() {
                        "stored_fields" if v != "_none_" => v.split(',').map(J::from).collect(),
                        _ => J::from(v.as_str()),
                    };
                }
                "docvalue_fields" => {
                    if let Some(J::Array(a)) = body.get_mut("docvalue_fields") {
                        a.extend(v.split(',').filter(|f| !f.is_empty()).map(J::from));
                    }
                }
                _ => {}
            }
        }
        Ok(body)
    }

    fn search(&self, req: &Request, idx: Option<&&str>) -> EsResult<Response> {
        let r = self.search_all(req, idx)?;
        crate::scope::explained(self, idx.copied(), r)
    }

    fn search_all(&self, req: &Request, idx: Option<&&str>) -> EsResult<Response> {
        let t0 = Instant::now();
        // stages of the request (obs): parse — the body into JSON and into the request; plan — rewrites, targets,
        // cache keys; the query, merge and fetch stages are those of `search::search_with`; post — what is filled
        // into the hits after the search; serialize — `ok`
        let trace = crate::obs::current();
        let c = crate::obs::clock(&trace);
        let mut body = self.search_body(req)?;
        crate::obs::stage(
            &trace,
            0,
            "parse",
            c,
            || json!({"part": "json", "bytes": req.body.len()}),
        );
        let c = crate::obs::clock(&trace);
        // (where the searches inside this one look)
        let within = crate::join::target_of(idx.copied(), &body);
        let _runtime = crate::join::runtime_of(&body);
        let typed = Typed::of(&req.query, &body);
        let (rewritten, inner) =
            crate::join::with_inner(|| crate::rewrite::rewrite(self, &mut body, Some(within.as_str())));
        // (a query the rewrite refuses fails on the shards, as in Elasticsearch: reported once they are known)
        let rewritten = match rewritten {
            Ok(r) => r,
            Err(e) if e.typ == "query_shard_exception" => {
                let targets = self.targets(idx.copied().unwrap_or("_all"), req)?;
                return Err(shard_error(e, &targets));
            }
            Err(e) => return Err(e),
        };
        let joins = crate::joinagg::rewrite(self, &mut body, &within)?;
        let runtime = match crate::runtime::rewrite(&mut body) {
            Ok(r) => r,
            // a definition is read on the shards in Elasticsearch: its errors are shard failures
            Err(e) if e.typ == "mapper_parsing_exception" => {
                let targets = self.targets(idx.copied().unwrap_or("_all"), req)?;
                let name = targets.first().map(|t| t.index.name.as_str()).unwrap_or("");
                return Err(EsError::shard_failure(e, name));
            }
            Err(e) => return Err(e),
        };
        let suggest = body.as_object_mut().and_then(|o| o.remove("suggest"));
        // a request with suggestions and no query finds no hits (Elasticsearch runs only the suggesters)
        if suggest.is_some() && body.get("query").is_none() {
            if let Some(o) = body.as_object_mut() {
                o.insert("query".into(), json!({"match_none": {}}));
            }
        }
        let cat = self.catalog();
        let mut narrowed = false;
        if let Some(i) = idx {
            if let Some(sg) = &suggest {
                crate::scope::check_suggest(self, i, sg, false)?;
            }
            crate::scope::check_aggs(self, i, &body, false)?;
            narrowed = cat.apply_alias_filters(i, &mut body);
        } else if let Some(pid) = body.get("pit").and_then(|p| p.get("id")).and_then(|x| x.as_str()) {
            let filter = self
                .pits
                .lock()
                .ok()
                .and_then(|m| m.get(pid).and_then(|p| p.alias_filter.clone()));
            if let Some(sg) = &suggest {
                crate::scope::check_suggest(self, crate::join::PIT, sg, filter.is_some())?;
            }
            crate::scope::check_aggs(self, crate::join::PIT, &body, filter.is_some())?;
            if let Some(f) = filter {
                crate::index::filter_search(&mut body, &f);
                narrowed = true;
            }
        }
        let pit = body.get("pit").cloned();
        if let Some(o) = body.as_object_mut() {
            o.remove("pit");
        }
        if pit.is_some() {
            crate::search::break_ties(&mut body);
        }
        crate::obs::stage(&trace, 0, "plan", c, || json!({"part": "rewrite"}));
        let c = crate::obs::clock(&trace);
        let sreq = SearchReq::parse(&body, &req.query).map_err(|e| crate::vectors::request_error(e, idx.copied()));
        let sreq = sreq.and_then(|r| crate::join::check_names(&inner, &r.inner).map(|()| r));
        let sreq = sreq.map(|r| SearchReq { narrowed, ..r });
        crate::obs::stage(&trace, 0, "parse", c, || json!({"part": "request"}));
        let c = crate::obs::clock(&trace);
        let targets = match &pit {
            Some(p) => {
                if idx.is_some() {
                    return Err(EsError::new(
                        400,
                        "action_request_validation_exception",
                        "Validation Failed: 1: [indices] cannot be used with point in time;",
                    ));
                }
                check_pit_params(req)?;
                let id = p
                    .get("id")
                    .and_then(|x| x.as_str())
                    .ok_or_else(|| EsError::parsing("[pit] requires id"))?;
                let _gone;
                let mut pits = self
                    .pits
                    .lock()
                    .map_err(|_| EsError::new(500, "exception", "pit lock"))?;
                _gone = expired(&mut pits);
                let own = |p: &&mut Pit| p.owner == crate::scope::owner() && all_open(&p.targets);
                let entry = pits.get_mut(id).filter(own).ok_or_else(|| {
                    EsError::new(
                        404,
                        "search_context_missing_exception",
                        format!("No search context found for id [{id}]"),
                    )
                })?;
                if let Some(ka) = p.get("keep_alive").and_then(|x| x.as_str()) {
                    entry.keep = entry.keep.max(parse_keep_alive(ka)?);
                }
                entry.expires = entry.expires.max(Instant::now() + entry.keep);
                let targets = entry.targets.clone();
                drop(pits);
                self.still_read(&targets)?;
                targets
            }
            // (one in time was opened with the shards its routing leads to)
            None => self.routed_targets(&cat, idx.copied().unwrap_or("_all"), req)?,
        };
        drop(cat);
        let mut sreq = sreq.map_err(|e| shard_parse_error(e, &targets))?;
        if let Some(r) = &mut sreq.rank {
            Arc::make_mut(r).resolve(&|id| crate::inference::Endpoint::get(self, id));
        }
        match req.param("search_type") {
            None | Some("query_then_fetch") => {}
            // scores with the term statistics of all shards
            Some("dfs_query_then_fetch") => {
                use crate::search::ShardExec;
                sreq.dfs = search::Local(&targets, None).all_segments().map(Arc::new);
            }
            Some(other) => return Err(EsError::illegal(format!("No search type for [{other}]"))),
        }
        let scroll = req.param("scroll").map(parse_keep_alive).transpose()?;
        if scroll.is_some() {
            check_scroll(&sreq, &body, req)?;
            // (a page tells how many there are in all)
            sreq.track_total = Some(u64::MAX);
        }
        check_result_window(&targets, &sreq, scroll.is_some())
            .map_err(|e| window_error(e, targets.first().map_or("", |t| t.index.name.as_str())))?;
        // results cache: request_cache=true|false; by default — only size 0 (as in ES) and if enabled on the index
        let cache_on = match req.param("request_cache") {
            Some("true") => true,
            Some("false") => false,
            _ => {
                sreq.size == 0
                    && targets
                        .iter()
                        .all(|t| t.index.settings.read().map(|s| s.request_cache).unwrap_or(true))
            }
        } && scroll.is_none()
            && pit.is_none()
            // (a `knn` section runs two shard phases under one request text)
            && sreq.knn.is_none()
            && sreq.rank.is_none()
            // (the scores of a shard depend on the documents of the others)
            && sreq.dfs.is_none()
            // (`children` and `parent` left the request: `joins` has what they ask)
            && joins.is_empty();
        let cache_key = cache_on.then(|| {
            let mut params: Vec<&(String, String)> = req.query.iter().filter(|(k, _)| k != "request_cache").collect();
            params.sort();
            // (the executor is part of the key: tests run one request through both and compare)
            let exec = if crate::exec::legacy_enabled() { "#legacy" } else { "" };
            // (and so are the analyzers, once they were reloaded)
            let reloads: u64 = targets.iter().map(|t| t.index.analyzers.generation()).sum();
            let reloaded = if reloads > 0 {
                format!("#{reloads}")
            } else {
                String::new()
            };
            // (a changed mapping gives other answers over the same segments)
            // (the shards of an index stand together)
            let first = |i: usize| i == 0 || !rdb_common::sync::Arc::ptr_eq(&targets[i].index, &targets[i - 1].index);
            let mapped: String = (0..targets.len())
                .filter(|i| first(*i))
                .map(|i| format!("~{}", targets[i].index.mapping.generation()))
                .collect();
            // (and other names, to a query that asks for `_index`)
            let named = if body.to_string().contains("_index") {
                let all = targets.iter().map(|t| t.index.names().join(","));
                all.collect::<Vec<_>>().join("/")
            } else {
                String::new()
            };
            format!("{}?{:?}{exec}{reloaded}{mapped}{named}", body, params)
        });
        // a request relative to `now` gives a different answer every millisecond: its text is not a cache key
        let cache_key = cache_key.filter(|k| !crate::datemath::mentions_now(k) && !runtime && suggest.is_none());
        // (nor is one that asks for chance, whatever `request_cache` says)
        let cache_key = cache_key.filter(|k| !crate::datemath::leaves_to_chance(k));
        let cache_key = cache_key.map(search::short_key);
        // cache of the finished response: key — snapshot versions of all shards of the request + the request; a hit is served without reduction
        // (what `inner_hits` ask and the slots of a `percolate` left the request: the shards do not need them)
        let whole = inner.is_empty() && rewritten.slots.is_empty();
        let resp_key = cache_key.as_ref().filter(|_| whole).map(|k| {
            let mut s = String::with_capacity(k.len() + targets.len() * 40 + 2);
            s.push_str(if typed.is_some() { "T/" } else { "R/" });
            for t in &targets {
                s.push_str(&format!("{}:{}:{}/", t.index.uuid, t.shard, t.snap.version));
            }
            s.push_str(k);
            s
        });
        let cached = |rk: &String| search::REQ_CACHE.lock().ok().and_then(|mut c| c.get(rk));
        // (held to the end of the request)
        let mut _made = None;
        if let Some(rk) = &resp_key {
            let mut hit = cached(rk);
            // the same request may come many times at once, as from a dashboard after a refresh: one is worked at, the
            // others take its answer. (Not where the time is limited: an answer that ran out of it is not kept)
            if hit.is_none() && sreq.deadline.is_none() {
                _made = search::MAKING.begin(rk);
                // (the one before may have ended just now)
                hit = cached(rk);
            }
            if let Some(b) = hit {
                let mut body = format!("{{\"took\":{},", t0.elapsed().as_millis()).into_bytes();
                body.extend_from_slice(&b[1..]);
                crate::obs::stage(
                    &trace,
                    0,
                    "plan",
                    c,
                    || json!({"part": "targets", "response_cache": "hit"}),
                );
                return Ok(Response::json(200, body));
            }
        }
        crate::obs::stage(
            &trace,
            0,
            "plan",
            c,
            || json!({"part": "targets", "shards": targets.len()}),
        );
        // (nothing below looks into the hits unless it fills them: they may come back serialized)
        let fills_hits = !rewritten.slots.is_empty() || !inner.is_empty();
        let allow_partial = req.param("allow_partial_search_results") != Some("false")
            && body.get("allow_partial_search_results") != Some(&J::Bool(false));
        let run = || search::search_cached(&targets, &sreq, &self.pool, cache_key, allow_partial);
        let (mut out, page) = if fills_hits {
            run()
        } else {
            search::with_serialized_hits(run)
        }
        .map_err(|e| shard_error(e, &targets))?;
        let c = crate::obs::clock(&trace);
        crate::percolate::fill_hits(&mut out, &rewritten.slots);
        crate::joinagg::fill(self, &within, &mut out, &joins)?;
        crate::join::fill_inner_hits(self, &within, &mut out, &inner)?;
        if let Some(sg) = &suggest {
            // (suggesters run beside the query: ES does not count with its early-stopping collector then)
            if let Some(o) = out.as_object_mut() {
                o.shift_remove("terminated_early");
            }
            out["suggest"] = crate::suggest::run(self, &within, sg, body.get("_source"), &req.query, &targets)?;
        }
        let found = scroll.map_or(J::Null, |_| out["hits"]["total"].clone());
        let scroll_id = scroll.map(|_| util::new_id());
        if let Some(id) = &scroll_id {
            out["_scroll_id"] = J::String(scroll_id_encode(id));
        }
        if let Some(p) = pit {
            out["pit_id"] = p.get("id").cloned().unwrap_or(J::Null);
        }
        let whole = out
            .get("_shards")
            .and_then(|s| s.get("failed"))
            .and_then(|x| x.as_u64())
            == Some(0)
            && out["timed_out"] != json!(true);
        if let Some(t) = &typed {
            t.put(targets.iter().map(|t| &t.index), &mut out);
        }
        crate::obs::stage(&trace, 0, "post", c, || J::Null);
        let answer = ok(with_took_first(out, t0))?;
        if let Some(rk) = resp_key.filter(|_| whole) {
            // (without the time it took, which comes first)
            let took = answer.body.iter().position(|b| *b == b',');
            let largest = search::REQ_CACHE.lock().map_or(0, |c| c.largest());
            if let Some(at) = took.filter(|_| answer.body.starts_with(b"{\"took\":") && answer.body.len() <= largest) {
                let mut b = answer.body[at..].to_vec();
                b[0] = b'{';
                if let Ok(mut c) = search::REQ_CACHE.lock() {
                    c.put(rk, b);
                }
            }
        }
        // (last: nobody would give back the context of an answer that was not made)
        if let (Some(ka), Some(id)) = (scroll, scroll_id) {
            let _gone;
            let mut scrolls = self
                .scrolls
                .lock()
                .map_err(|_| EsError::new(500, "exception", "scroll lock"))?;
            _gone = expired(&mut scrolls);
            if scrolls.len() >= util::MAX_OPEN_SCROLLS {
                return Err(util::too_many_contexts("scroll", util::MAX_OPEN_SCROLLS));
            }
            // (they are kept for up to a day: long requests would leave no memory for any other)
            let held = (8 * req.body.len()).max(2 * util::json_heap(&body)) + rewritten.slots.held();
            let most = match crate::memgov::GOV.ceiling() {
                0 => usize::MAX,
                c => c / 10,
            };
            let all: usize = scrolls.values().map(|s| s.held).sum();
            if held > 64 << 10 && all + held > most {
                return Err(EsError::new(
                    429,
                    "circuit_breaking_exception",
                    format!("the requests of the open scroll contexts take [{all}] bytes, with this one more than [{most}]: close contexts that are no longer needed, or send a shorter request"),
                ));
            }
            scrolls.insert(
                id,
                Scroll {
                    targets: targets.clone(),
                    owner: crate::scope::owner(),
                    // (what was found of names is not kept with it)
                    req: Arc::new(SearchReq {
                        names: Default::default(),
                        ..sreq
                    }),
                    cursor: page.last().map(search::Cursor::of),
                    fills: fills_hits.then(|| {
                        Arc::new(Fills {
                            slots: rewritten.slots,
                            inner,
                            within: within.to_string(),
                        })
                    }),
                    total: found,
                    held,
                    keep: ka,
                    expires: Instant::now() + ka,
                },
            );
        }
        Ok(answer)
    }

    /// Drops expired scroll and point-in-time contexts, releasing the segments they pin. Called periodically,
    /// so an abandoned context does not live until the next request happens to touch the table.
    pub fn expire_contexts(&self) {
        let pits = self.pits.lock().map(|mut m| expired(&mut m));
        let scrolls = self.scrolls.lock().map(|mut m| expired(&mut m));
        // (here, with the tables free again: the last one to hold a segment removes its files)
        drop((pits, scrolls));
    }

    fn scroll(&self, req: &Request, path_id: Option<&&str>) -> EsResult<Response> {
        let t0 = Instant::now();
        let trace = crate::obs::current();
        let c = crate::obs::clock(&trace);
        let (body_ids, body_keep) = scroll_body(req, false)?;
        crate::obs::stage(
            &trace,
            0,
            "parse",
            c,
            || json!({"part": "json", "bytes": req.body.len()}),
        );
        let c = crate::obs::clock(&trace);
        let raw_id = body_ids
            .into_iter()
            .next()
            .or(path_id.map(|s| s.to_string()))
            .or(req.param("scroll_id").map(String::from))
            .ok_or_else(|| {
                EsError::new(
                    400,
                    "action_request_validation_exception",
                    "Validation Failed: 1: scrollId is missing;",
                )
            })?;
        if !raw_id.starts_with(SCROLL_PREFIX) {
            if let Some(e) = scroll_id_unreadable(&raw_id) {
                return Err(e);
            }
        }
        let id = scroll_id_decode(&raw_id);
        let ka = body_keep.or(req.param("scroll").map(String::from));
        let (targets, sreq, cursor, fills, total) = {
            let _gone;
            let mut sc = self
                .scrolls
                .lock()
                .map_err(|_| EsError::new(500, "exception", "scroll lock"))?;
            _gone = expired(&mut sc);
            let own = |s: &&mut Scroll| s.owner == crate::scope::owner() && all_open(&s.targets);
            let s = sc.get_mut(&id).filter(own).ok_or_else(|| {
                EsError::new(
                    404,
                    "search_context_missing_exception",
                    format!("No search context found for id [{id}]"),
                )
            })?;
            if let Some(k) = &ka {
                s.keep = s.keep.max(parse_keep_alive(k)?);
            }
            s.expires = s.expires.max(Instant::now() + s.keep);
            (
                s.targets.clone(),
                s.req.clone(),
                s.cursor.clone(),
                s.fills.clone(),
                s.total.clone(),
            )
        };
        let mut sreq = SearchReq::clone(&sreq);
        sreq.names = Default::default();
        sreq.cursor = cursor;
        sreq.aggs = None;
        // (they were counted for the first page)
        sreq.track_total = None;
        crate::obs::stage(&trace, 0, "plan", c, || json!({"part": "scroll context"}));
        let run = || search::search(&targets, &sreq, &self.pool);
        let (mut out, page) = match &fills {
            Some(_) => run()?,
            None => search::with_serialized_hits(run)?,
        };
        if let Some(f) = &fills {
            crate::percolate::fill_hits(&mut out, &f.slots);
            crate::join::fill_inner_hits(self, &f.within, &mut out, &f.inner)?;
        }
        with_total(&mut out, &total);
        out["_scroll_id"] = J::String(raw_id);
        let answer = ok(with_took_first(out, t0))?;
        // (last: the hits of an answer that was not made come again)
        if let Some(last) = page.last() {
            crate::memgov::commit();
            // a scroll is consumed by one client at a time; if the context expired meanwhile, there is nothing to advance
            if let Some(s) = self.scrolls.lock().ok().as_mut().and_then(|sc| sc.get_mut(&id)) {
                s.cursor = Some(search::Cursor::of(last));
            }
        }
        Ok(answer)
    }

    fn clear_scroll(&self, req: &Request, path_id: Option<&&str>) -> EsResult<Response> {
        let ids = clear_scroll_ids(req, path_id.copied())?;
        for i in ids.iter().filter(|i| *i != "_all" && !i.starts_with(SCROLL_PREFIX)) {
            if let Some(e) = scroll_id_unreadable(i) {
                return Err(e);
            }
        }
        let mut sc = self
            .scrolls
            .lock()
            .map_err(|_| EsError::new(500, "exception", "scroll lock"))?;
        let own = |s: &Scroll| s.owner == crate::scope::owner();
        let gone: Vec<Scroll> = if ids.iter().any(|i| i == "_all") {
            take_out(&mut sc, own)
        } else {
            let named = ids.iter().map(|i| scroll_id_decode(i));
            named
                .filter_map(|id| sc.get(&id).is_some_and(own).then(|| sc.remove(&id)).flatten())
                .collect()
        };
        // (before the files of what only they held are removed)
        drop(sc);
        let n = gone.len();
        drop(gone);
        let st = if n == 0 && !ids.is_empty() { 404 } else { 200 };
        Ok(Response::json(
            st,
            serde_json::to_vec(&json!({"succeeded": true, "num_freed": n})).unwrap_or_default(),
        ))
    }

    fn open_pit(&self, req: &Request, idx: &str) -> EsResult<Response> {
        let ka = req.param("keep_alive").ok_or_else(|| {
            EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: [keep_alive] is not specified;",
            )
        })?;
        let keep_alive = parse_keep_alive(ka)?;
        let cat = self.catalog();
        let targets = self.routed_targets(&cat, idx, req)?;
        let alias_filter = cat.alias_filter(idx);
        drop(cat);
        let id = util::new_id();
        let pit_id = scroll_id_encode(&id);
        let n = targets.len();
        let answer = ok(json!({"id": pit_id, "_shards": {"total": n, "successful": n, "skipped": 0, "failed": 0}}))?;
        let mut pits = self
            .pits
            .lock()
            .map_err(|_| EsError::new(500, "exception", "pit lock"))?;
        let gone = expired(&mut pits);
        if pits.len() >= util::MAX_OPEN_PITS {
            return Err(util::too_many_contexts("point in time", util::MAX_OPEN_PITS));
        }
        pits.insert(
            pit_id.clone(),
            Pit {
                targets,
                owner: crate::scope::owner(),
                alias_filter,
                keep: keep_alive,
                expires: Instant::now() + keep_alive,
            },
        );
        drop(pits);
        drop(gone);
        Ok(answer)
    }

    /// The indices a point in time was opened over.
    pub(crate) fn pit_indices(&self, id: &str) -> EsResult<Vec<Arc<Index>>> {
        if self.node.get().is_some() {
            let names = crate::cluster::pit_indices(id)?;
            let cat = self.cat();
            return Ok(names.iter().filter_map(|n| cat.indices.get(n).cloned()).collect());
        }
        let pits = self
            .pits
            .lock()
            .map_err(|_| EsError::new(500, "exception", "pit lock"))?;
        let own = pits.get(id).filter(|p| p.owner == crate::scope::owner());
        let mut all: Vec<Arc<Index>> = own
            .into_iter()
            .flat_map(|p| p.targets.iter().map(|t| t.index.clone()))
            .collect();
        all.dedup_by(|a, b| Arc::ptr_eq(a, b));
        Ok(all)
    }

    /// Closes a point in time of the caller that nobody needs any more. (What ends a request may do this, too.)
    pub(crate) fn drop_pit(&self, id: &str) {
        if let Some(n) = self.node.get() {
            return crate::cluster::drop_pit(n, id);
        }
        let _gone = {
            let mut pits = self.pits.lock().unwrap_or_else(|p| p.into_inner());
            let own = pits.get(id).is_some_and(|p| p.owner == crate::scope::owner());
            own.then(|| pits.remove(id)).flatten()
        };
    }

    #[cfg(test)]
    pub(crate) fn open_pits(&self) -> usize {
        self.pits.lock().unwrap().len()
    }

    fn close_pit(&self, req: &Request) -> EsResult<Response> {
        let body = body_json(req)?;
        let id = body.get("id").and_then(|x| x.as_str()).ok_or_else(|| {
            EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: no pit ids specified;",
            )
        })?;
        let removed = {
            let mut pits = self
                .pits
                .lock()
                .map_err(|_| EsError::new(500, "exception", "pit lock"))?;
            let own = pits.get(id).is_some_and(|p| p.owner == crate::scope::owner());
            own.then(|| pits.remove(id)).flatten()
        };
        // (one over no index holds nothing)
        let freed = removed.as_ref().is_some_and(|p| !p.targets.is_empty());
        let removed = removed.is_some();
        Ok(Response::json(
            if removed { 200 } else { 404 },
            serde_json::to_vec(&json!({"succeeded": removed, "num_freed": freed as u32})).unwrap_or_default(),
        ))
    }

    fn count(&self, req: &Request, idx: Option<&&str>) -> EsResult<Response> {
        let (mut count_body, ends) = count_body(req)?;
        // (what inner hits ask is taken away: a count has no hits)
        let within = idx.map(|i| crate::join::target_of(Some(i), &J::Null));
        let (rewritten, _) =
            crate::join::with_inner(|| crate::rewrite::rewrite(self, &mut count_body, within.as_deref()));
        if let Err(e) = rewritten {
            if e.typ != "query_shard_exception" {
                return Err(e);
            }
            let targets = self.targets(idx.copied().unwrap_or("_all"), req)?;
            return Err(shard_error(e, &targets));
        }
        crate::runtime::rewrite(&mut count_body)?;
        let cat = self.catalog();
        let narrowed = idx.is_some_and(|i| cat.apply_alias_filters(i, &mut count_body));
        let sreq = SearchReq::parse(&count_body, &[]).map(|r| SearchReq { narrowed, ..r });
        let targets = self.routed_targets(&cat, idx.copied().unwrap_or("_all"), req)?;
        drop(cat);
        let sreq = sreq.map_err(|e| shard_parse_error(e, &targets))?;
        let (out, _) = search::search(&targets, &sreq, &self.pool).map_err(|e| shard_error(e, &targets))?;
        let shards = out["_shards"].clone();
        counted(&out, shards, ends)
    }

    /// `sub` as a search of its own inside another request, in the indices `index`.
    pub(crate) fn search_within(&self, sub: &Request, index: Option<&str>) -> EsResult<Response> {
        // (each search is as much as a request)
        crate::util::names_anew(|| match self.node.get() {
            // (in a cluster the shards of a search may be on any node)
            Some(n) => guarded_reading(|| crate::cluster::search(n, sub, index.as_ref())),
            None => guarded_reading(|| self.search(sub, index.as_ref())),
        })
    }

    /// `_msearch`, and with `template` `_msearch/template`.
    fn msearch(&self, req: &Request, idx: Option<&&str>, template: bool) -> EsResult<Response> {
        let t0 = Instant::now();
        let mut responses = Vec::new();
        let pairs = msearch_pairs(req, template)?;
        if template {
            // (all are read before the first one runs)
            for (h, body) in &pairs {
                crate::util::in_time();
                let header: J = match *h {
                    b"" => J::Null,
                    h => crate::jsonin::from_slice(h).map_err(|e| EsError::x_content(e.to_string()))?,
                };
                if !header.is_object() && !header.is_null() {
                    return Err(EsError::x_content("[1:2] Unexpected token after end of object"));
                }
                msearch_params(req, &header)?;
                guarded_reading(|| crate::mustache::check_request(body))?;
            }
            const PARAMS: [&str; 11] = [
                "allow_no_indices",
                "ccs_minimize_roundtrips",
                "expand_wildcards",
                "ignore_unavailable",
                "index",
                "max_concurrent_searches",
                "project_routing",
                "routing",
                "rest_total_hits_as_int",
                "search_type",
                "typed_keys",
            ];
            crate::synsets::known_params(req, &PARAMS)?;
        }
        for (h, body) in pairs {
            // (the answers are kept until the last one)
            crate::memgov::check_search("<msearch>")?;
            let header: J = match h {
                b"" => J::Null,
                h => crate::jsonin::from_slice(h).map_err(|e| EsError::x_content(e.to_string()))?,
            };
            let word = |x: &J| match x {
                J::String(_) | J::Number(_) | J::Bool(_) => Ok(crate::mapping::json_word(x)),
                _ => Err(EsError::illegal(
                    "the [index] of a search of _msearch is a name or a list of names",
                )),
            };
            let index = ["index", "indices"]
                .iter()
                .find_map(|k| header.get(*k).filter(|x| !x.is_null()));
            let index = index
                .map(|x| match x {
                    J::Array(a) => Ok(a.iter().map(word).collect::<EsResult<Vec<_>>>()?.join(",")),
                    one => word(one),
                })
                .transpose()?;
            let sub = Request {
                method: "POST".into(),
                path: String::new(),
                query: msearch_params(req, &header)?,
                headers: vec![],
                body: body.to_vec(),
            };
            let (sub, unrendered) = match template {
                false => (sub, None),
                true => match guarded_reading(|| crate::mustache::search_text(self, body)) {
                    Ok(body) => (Request { body, ..sub }, None),
                    Err(e) => (sub, Some(e)),
                },
            };
            let body = &sub.body[..];
            let target = index.or(idx.map(|s| s.to_string()));
            let pit = crate::scope::is_limited()
                && crate::jsonin::from_slice::<J>(body).is_ok_and(|b| b.get("pit").is_some_and(|p| p.is_object()));
            // (a point in time goes without an index: its owner is checked)
            // (the names are looked up with the options of this search)
            let _options = crate::ixopts::enter_search(&sub)?;
            let target = if pit && target.is_none() {
                Ok(None)
            } else {
                // (what is refused of one search does not take the answers of the others)
                guarded_reading(|| crate::scope::narrow(self, "POST", "_search", target.as_deref()))
            };
            let r = match unrendered {
                Some(e) => Err(e),
                None => target.and_then(|t| self.search_within(&sub, t.as_deref())),
            };
            match r {
                // (the response goes in as it is: a whole `_source` is the stored text)
                Ok(resp) => {
                    let text = std::str::from_utf8(&resp.body).unwrap_or_default().trim_end();
                    responses.push(match text.strip_suffix('}') {
                        Some(open) => util::raw_json(&format!("{open},\"status\":200}}")),
                        None => J::Null,
                    });
                }
                Err(mut e) => {
                    e.place(&sub.body);
                    let mut v = e.to_json();
                    v["status"] = json!(e.status);
                    responses.push(v);
                }
            }
        }
        ok(util::object([
            ("took", json!(t0.elapsed().as_millis() as u64)),
            ("responses", responses.into()),
        ]))
    }

    /// Debug: text field statistics per shard (doc_count, sum_ttf, term df).
    fn term_stats(&self, req: &Request, idx: &str) -> EsResult<Response> {
        let field = req.param("field").unwrap_or("");
        let term = req.param("term").unwrap_or("");
        let is_text = |i: &Arc<Index>| i.mapping().get(field).is_none_or(|f| f.ty.is_text());
        if !self.cat().resolve(idx, false)?.iter().all(is_text) {
            return Err(EsError::illegal(format!("field [{field}] is not a field of text")));
        }
        let mut out = Vec::new();
        // (the numbers are those of whole segments)
        if self.cat().alias_filters(idx).values().any(Option::is_some) {
            return Err(EsError::illegal(format!(
                "[{idx}] has a filter: term statistics are of a whole index"
            )));
        }
        for i in self.cat().resolve(idx, false)? {
            let fd = i
                .mapping()
                .get(field)
                .cloned()
                .ok_or_else(|| EsError::illegal(format!("no field [{field}]")))?;
            for sh in &i.shards {
                let (mut dc, mut ttf, mut df) = (0u64, 0u64, 0u64);
                for st in &sh.snapshot().segs {
                    let tf = st.seg.text_field(&fd, &i.analyzers)?;
                    dc += tf.doc_count;
                    ttf += tf.sum_ttf;
                    df += tf.term(term).map_or(0, |p| p.docs.len() as u64);
                }
                out.push(json!({"index": i.name, "shard": sh.id, "doc_count": dc, "sum_ttf": ttf, "df": df}));
            }
        }
        ok(J::Array(out))
    }

    /// The analyzer an `_analyze` request defines itself (`tokenizer`, `filter`, `char_filter`), if it does. Names
    /// are those of the index, when there is one.
    fn adhoc_analyzer(
        &self,
        body: &J,
        idx: Option<&&str>,
    ) -> EsResult<Option<rdb_common::sync::Arc<crate::analysis::Analyzer>>> {
        let part = |name: &str| body.get(name).filter(|v| !v.is_null() && v.as_array() != Some(&vec![]));
        let tokenizer = match (part("tokenizer"), part("filter"), part("char_filter")) {
            (Some(t), ..) => t.clone(),
            (None, None, None) => return Ok(None),
            // the filters of a normalizer: the text is one token
            (None, filter, _) => {
                // (one filter needs no list)
                let filters = filter.map(|f| f.as_array().map_or(std::slice::from_ref(f), |a| &a[..]));
                for f in filters.into_iter().flatten() {
                    let name = f.as_str().or_else(|| f["type"].as_str()).unwrap_or("");
                    // (a filter of the index: its type)
                    let of_index = match (f.as_str(), idx) {
                        (Some(name), Some(i)) => {
                            let index = self.cat().resolve(i, false)?.into_iter().next();
                            let settings = index.as_ref().and_then(|i| i.settings.read().ok());
                            settings.and_then(|s| s.analysis["filter"][name]["type"].as_str().map(String::from))
                        }
                        _ => None,
                    };
                    if !crate::analysis::normalizes(of_index.as_deref().unwrap_or(name)) {
                        return Err(EsError::illegal(format!(
                            "Custom normalizer may not use filter [{name}]"
                        )));
                    }
                }
                json!("keyword")
            }
        };
        let list = |v: Option<&J>| match v {
            Some(J::Array(a)) => J::Array(a.clone()),
            Some(v) => json!([v]),
            None => json!([]),
        };
        let own = json!({
            "type": "custom",
            "tokenizer": tokenizer,
            "filter": list(part("filter")),
            "char_filter": list(part("char_filter")),
        });
        let mut shingles = None;
        let mut files = crate::analysis_files::collect(&own, &|name| crate::synsets::text(self, name))?;
        let mut def = json!({});
        let unknown = |e: EsError| crate::analysis::unknown_global(&e).unwrap_or(e);
        if let Some(i) = idx {
            let index = self.cat().resolve(i, false)?.into_iter().next();
            let settings = index.as_ref().and_then(|i| i.settings.read().ok());
            if let Some(s) = &settings {
                for kind in ["tokenizer", "filter", "char_filter"] {
                    def[kind] = s.analysis.get(kind).cloned().unwrap_or(json!({}));
                }
                files = s.analysis_files.with(&files);
                let mut flat = crate::btree::BTreeMap::new();
                crate::mapping::flatten_settings("", &s.raw, &mut flat);
                shingles = shingle_diff(&flat);
            }
        }
        for kind in ["tokenizer", "filter", "char_filter"] {
            let defs = own[kind]
                .as_array()
                .map_or(std::slice::from_ref(&own[kind]), |a| &a[..]);
            for d in defs.iter().filter(|d| d.is_object()) {
                crate::analysis::check_flags(d)?;
            }
        }
        let inline = own["filter"].as_array().into_iter().flatten();
        for d in inline.filter(|d| d.get("type").is_some_and(|t| t == "shingle")) {
            crate::analysis::check_shingles(d, shingles.unwrap_or(crate::analysis::MAX_SHINGLE_DIFF))?;
        }
        def["analyzer"] = json!({"_adhoc": own});
        let registry = crate::analysis::Registry::new(&def, crate::analysis::VERSION, &files);
        Ok(Some(registry.map_err(unknown)?.get("_adhoc").map_err(unknown)?))
    }

    fn analyze(&self, req: &Request, idx: Option<&&str>) -> EsResult<Response> {
        const BYTES: usize = 64 << 20;
        crate::analysis::within(BYTES, || self.analyze_within(req, idx)).unwrap_or_else(|| {
            Err(EsError::illegal(format!(
                "The analysis was stopped: its char filters, tokenizer and token filters make more than [{BYTES}] bytes or \
                 take too many steps"
            )))
        })
    }

    /// `_analyze` with a normalizer, by name or as the one of a keyword field: every text is one token.
    fn analyze_normalized(
        &self,
        body: &J,
        idx: Option<&&str>,
        texts: &[String],
        limit: usize,
    ) -> EsResult<Option<Response>> {
        let (Some(i), named, field) = (idx, body["normalizer"].as_str(), body["field"].as_str()) else {
            return Ok(None);
        };
        let given = |name: &str| !body[name].is_null();
        if named.is_none() && (field.is_none() || given("tokenizer") || given("filter") || given("char_filter")) {
            return Ok(None);
        }
        let index = self.cat().resolve(i, false)?.into_iter().next();
        let index = index.ok_or_else(|| EsError::index_not_found(i))?;
        let def = match (named, field) {
            (Some(name), _) => {
                let settings = index.settings.read().map_err(|_| EsError::illegal("settings"))?;
                if name != "lowercase" && settings.analysis["normalizer"].get(name).is_none() {
                    return Err(EsError::illegal(format!("failed to find normalizer under [{name}]")));
                }
                let mut one = crate::mapping::Mapping::from_json(
                    &json!({"properties": {"k": {"type": "keyword", "normalizer": name}}}),
                )?;
                one.resolve(&settings)?;
                one.get("k").cloned()
            }
            (None, Some(f)) => index.mapping().get(f).filter(|d| !d.norm_ops.is_empty()).cloned(),
            _ => None,
        };
        let Some(def) = def else { return Ok(None) };
        // (each text is a token)
        if texts.len() > limit {
            return Err(too_many_tokens(limit));
        }
        let mut from = 0;
        let tokens = texts.iter().enumerate().map(|(i, t)| {
            crate::analysis::charge(t.len() * 2);
            let start = from;
            let end = start + t.encode_utf16().count();
            from = end + 1;
            json!({"token": def.normalize(t), "start_offset": start, "end_offset": end, "type": "word", "position": i})
        });
        let tokens: Vec<J> = tokens.collect();
        ok(util::object([("tokens", tokens.into())])).map(Some)
    }

    fn analyze_within(&self, req: &Request, idx: Option<&&str>) -> EsResult<Response> {
        let body = body_json(req)?;
        check_analyze(&body, idx.is_some())?;
        let limit = match idx {
            None => None,
            Some(i) => {
                let index = self.cat().resolve(i, false)?.into_iter().next();
                index
                    .and_then(|i| crate::mapping::num(i.settings.read().ok()?.raw.get("index.analyze.max_token_count")))
            }
        }
        .unwrap_or(10_000) as usize;
        let texts: Vec<String> = match body.get("text") {
            Some(J::String(s)) => vec![s.clone()],
            Some(J::Array(a)) if !a.is_empty() => a.iter().map(crate::mapping::json_word).collect(),
            _ => {
                return Err(EsError::new(
                    400,
                    "action_request_validation_exception",
                    "Validation Failed: 1: text is missing;",
                ))
            }
        };
        if let Some(answer) = self.analyze_normalized(&body, idx, &texts, limit)? {
            return Ok(answer);
        }
        let adhoc = self.adhoc_analyzer(&body, idx)?;
        let an = match (
            idx,
            body.get("analyzer").and_then(|x| x.as_str()),
            body.get("field").and_then(|x| x.as_str()),
        ) {
            _ if adhoc.is_some() => (adhoc.ok_or_else(|| EsError::illegal("analyzer"))?, 0),
            (Some(i), _, Some(f)) => {
                let index = self
                    .cat()
                    .resolve(i, false)?
                    .into_iter()
                    .next()
                    .ok_or_else(|| EsError::index_not_found(i))?;
                let mapping = index.mapping();
                use crate::mapping::FType;
                match mapping.get(f) {
                    // (a field that is not there: the analyzer a new text field would have)
                    None => (
                        index
                            .analyzers
                            .get("default")
                            .or_else(|_| index.analyzers.get("standard"))?,
                        0,
                    ),
                    Some(fd) => match &fd.ty {
                        FType::Text { analyzer, .. } | FType::SearchAsYouType { analyzer } => {
                            (index.analyzers.get(analyzer)?, fd.shingle)
                        }
                        FType::Keyword { .. } => (index.analyzers.get("keyword")?, 0),
                        _ => {
                            return Err(EsError::illegal(format!(
                                "Can't process field [{f}], Analysis requests are only supported on tokenized fields"
                            )))
                        }
                    },
                }
            }
            (Some(i), Some(a), _) => {
                let index = self
                    .cat()
                    .resolve(i, false)?
                    .into_iter()
                    .next()
                    .ok_or_else(|| EsError::index_not_found(i))?;
                (index.analyzers.get(a)?, 0)
            }
            (None, a, _) => {
                let name = a.unwrap_or("standard");
                let found = crate::analysis::shared(name);
                let a = found.ok_or_else(|| EsError::illegal(format!("failed to find global analyzer [{name}]")))?;
                (a, 0)
            }
            (Some(i), None, None) => {
                let index = self.cat().resolve(i, false)?.into_iter().next();
                let index = index.ok_or_else(|| EsError::index_not_found(i))?;
                let of = |name: &str| index.analyzers.get(name);
                (of("default").or_else(|_| of("standard"))?, 0)
            }
        };
        let mut tokens = Vec::new();
        // several values are analyzed as one field of several values: positions go on after a gap (100, none for
        // the analyzers of the plugins), offsets after one unit
        let gap: i64 = if matches!(an.0.name.as_str(), "kuromoji" | "nori" | "smartcn" | "icu_analyzer") {
            0
        } else {
            100
        };
        let mut last_pos: i64 = -1;
        let mut base_offset = 0usize;
        for (i, t) in texts.iter().enumerate() {
            if i > 0 {
                last_pos += gap;
            }
            // offsets are in UTF-16 units: one pass over the text gives the unit offset of every byte offset
            crate::analysis::charge(t.len() * 8);
            let mut units = vec![0usize; t.len() + 1];
            let mut n = 0;
            for (b, c) in t.char_indices() {
                units[b] = n;
                n += c.len_utf16();
            }
            units[t.len()] = n;
            let toks = crate::text::shingle_for(an.1, an.0.analyze_typed(t));
            if tokens.len() + toks.len() > limit {
                return Err(too_many_tokens(limit));
            }
            // the last position counts tokens a filter removed, as Lucene's final position increment does
            let mut end_pos = toks.iter().map(|t| t.pos as i64).max().unwrap_or(-1);
            // (a bigram filter ends on its last bigram, not on the last character)
            if texts.len() > 1
                && !an
                    .0
                    .filters
                    .iter()
                    .any(|f| matches!(f, crate::analysis::Filter::CjkBigram))
            {
                let raw = an.0.tokens(t);
                end_pos = end_pos.max(raw.iter().map(|t| t.pos as i64).max().unwrap_or(-1));
            }
            for tok in toks {
                let mut v = json!({"token": tok.term, "start_offset": base_offset + units[tok.start as usize], "end_offset": base_offset + units[tok.end as usize], "type": tok.kind.name(), "position": last_pos + 1 + tok.pos as i64});
                if tok.len != 1 {
                    v["positionLength"] = json!(tok.len);
                }
                tokens.push(v);
            }
            last_pos += 1 + end_pos;
            base_offset += n + 1;
        }
        ok(util::object([("tokens", tokens.into())]))
    }
}

/// The keys of an `_analyze` request, and which go together.
fn check_analyze(body: &J, index: bool) -> EsResult<()> {
    let kinds: [(&str, fn(&J) -> bool); 9] = [
        ("text", |v| {
            let one = |t: &J| t.is_string() || t.is_number() || t.is_boolean();
            v.is_string() || v.as_array().is_some_and(|a| a.iter().all(one))
        }),
        ("analyzer", J::is_string),
        ("normalizer", J::is_string),
        ("field", J::is_string),
        ("tokenizer", |v| v.is_string() || v.is_object()),
        ("filter", |v| v.is_array() || v.is_object()),
        ("char_filter", |v| v.is_array() || v.is_object()),
        ("explain", |v| {
            v.is_boolean() || matches!(v.as_str(), Some("true" | "false"))
        }),
        ("attributes", |v| v.is_string() || v.is_array()),
    ];
    let malformed = |why: String| EsError::new(400, "x_content_parse_exception", format!("[analyze_request] {why}"));
    for (key, v) in body.as_object().into_iter().flatten() {
        match kinds.iter().find(|k| k.0 == key) {
            None => return Err(malformed(format!("unknown field [{key}]"))),
            Some((_, fits)) if !fits(v) => {
                return Err(malformed(format!(
                    "{key} doesn't support values of type: {}",
                    crate::docapi::token_name(v)
                )))
            }
            Some(_) => {}
        }
    }
    let given = |name: &str| body.get(name).is_some_and(|v| !v.is_null());
    if given("normalizer") {
        let mut wrong = Vec::new();
        if !index {
            wrong.push("index is required if normalizer is specified");
        }
        if given("tokenizer") || given("analyzer") {
            wrong.push("tokenizer/analyze should be null if normalizer is specified");
        }
        let some = |name: &str| body[name].as_array().is_some_and(|a| !a.is_empty());
        if given("tokenizer") || some("filter") || some("char_filter") {
            wrong.push("cannot define extra components on a named normalizer");
        }
        if !wrong.is_empty() {
            let all: String = wrong
                .iter()
                .enumerate()
                .map(|(i, w)| format!("{}: {w};", i + 1))
                .collect();
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                format!("Validation Failed: {all}"),
            ));
        }
    }
    if matches!(&body["explain"], J::Bool(true)) || body["explain"] == "true" || given("attributes") {
        return Err(EsError::unsupported("[explain] and [attributes] of _analyze"));
    }
    Ok(())
}

trait HasExpiry {
    fn expires(&self) -> Instant;
}
impl HasExpiry for Pit {
    fn expires(&self) -> Instant {
        self.expires
    }
}
impl HasExpiry for Scroll {
    fn expires(&self) -> Instant {
        self.expires
    }
}

/// Order of search response fields as in ES: `_scroll_id`/`pit_id`, then `took`, then the rest.
pub fn with_took_first(out: J, t0: Instant) -> J {
    let mut m = Map::new();
    let J::Object(o) = out else { return out };
    let (ids, rest): (Vec<_>, Vec<_>) = o
        .into_iter()
        .filter(|(k, _)| k != "took")
        .partition(|(k, _)| k == "_scroll_id" || k == "pit_id");
    m.extend(ids);
    m.insert("took".into(), json!(t0.elapsed().as_millis() as u64));
    m.extend(rest);
    J::Object(m)
}

/// The scroll ids and keep-alive of the body of `_search/scroll` (`clear` false) or of a request to clear scrolls,
/// read as Elasticsearch's `SearchScrollRequest` and `ClearScrollRequest` read them.
pub(crate) fn scroll_body(req: &Request, clear: bool) -> EsResult<(Vec<String>, Option<String>)> {
    let (mut ids, mut keep) = (Vec::new(), None);
    if req.body.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok((ids, keep));
    }
    let body = body_json(req)?;
    let o = body
        .as_object()
        .ok_or_else(|| EsError::illegal("Malformed content, must start with an object"))?;
    let text = |v: &J| match v {
        J::String(s) => Some(s.clone()),
        J::Number(n) => Some(n.to_string()),
        J::Bool(b) => Some(b.to_string()),
        _ => None,
    };
    for (k, v) in o {
        match (k.as_str(), v) {
            ("scroll_id", J::Array(a)) if clear => {
                for x in a {
                    ids.push(
                        text(x)
                            .ok_or_else(|| EsError::illegal("scroll_id array element should only contain scroll_id"))?,
                    );
                }
            }
            ("scroll_id", v) if clear => {
                ids.push(text(v).ok_or_else(|| EsError::illegal("scroll_id element should only contain scroll_id"))?)
            }
            ("scroll_id", J::String(s)) if !clear => ids.push(s.clone()),
            ("scroll", J::String(s)) if !clear => keep = Some(s.clone()),
            _ => {
                return Err(EsError::illegal(format!(
                    "Unknown parameter [{k}] in request body or parameter is of the wrong type[{}] ",
                    crate::vectors::token_name(v)
                )))
            }
        }
    }
    Ok((ids, keep))
}

/// The error of Elasticsearch for a scroll id it cannot read, as far as it can be told: the id is base64 of a
/// string with its length first. `None` when that much reads.
pub(crate) fn scroll_id_unreadable(id: &str) -> Option<EsError> {
    use base64::Engine;
    let engine = base64::engine::GeneralPurpose::new(
        &base64::alphabet::URL_SAFE,
        base64::engine::GeneralPurposeConfig::new()
            .with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent)
            .with_decode_allow_trailing_bits(true),
    );
    let cause = match engine.decode(id) {
        Err(e) => json!({"type": "illegal_argument_exception", "reason": e.to_string()}),
        Ok(bytes) => {
            // a variable-length int, then that many bytes
            let (mut n, mut shift, mut used) = (0u64, 0, None);
            for (i, b) in bytes.iter().take(5).enumerate() {
                n |= ((b & 0x7f) as u64) << shift;
                shift += 7;
                if b & 0x80 == 0 {
                    used = Some(i + 1);
                    break;
                }
            }
            match used {
                None => json!({"type": "e_o_f_exception", "reason": null,
                    "caused_by": {"type": "buffer_underflow_exception", "reason": null}}),
                Some(u) if n as usize > bytes.len() - u => json!({"type": "e_o_f_exception",
                    "reason": format!("tried to read: {n} bytes but only {} remaining", bytes.len() - u)}),
                Some(_) => return None,
            }
        }
    };
    let mut e = EsError::illegal("Cannot parse scroll id");
    e.extra.push(("caused_by".into(), cause));
    Some(e)
}

/// The ids of a request to clear scrolls: of the path, then of the body; at least one, each readable.
pub(crate) fn clear_scroll_ids(req: &Request, path_id: Option<&str>) -> EsResult<Vec<String>> {
    let mut ids: Vec<String> = path_id
        .map(|s| s.split(',').filter(|x| !x.is_empty()).map(String::from).collect())
        .unwrap_or_default();
    ids.extend(scroll_body(req, true)?.0);
    if ids.is_empty() {
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: no scroll ids specified;",
        ));
    }
    Ok(ids)
}

/// `\x14include_context_uuid` in base64: how the ids of Elasticsearch start, and those of a single node here.
const BUILD_HASH: &str = "ryntar";
const BUILD_DATE: &str = "2026-12-01T00:00:00.000Z";

/// What `SHOW INFO` tells of the server.
pub(crate) fn build_facts(srv: &Server) -> [(&'static str, String); 3] {
    [
        ("version", srv.conf.version.clone()),
        ("date", BUILD_DATE.into()),
        ("hash", BUILD_HASH.into()),
    ]
}

const SCROLL_PREFIX: &str = "FGluY2x1ZGVfY29udGV4dF91dWlk";

fn scroll_id_encode(id: &str) -> String {
    format!("{SCROLL_PREFIX}{id}")
}
fn scroll_id_decode(s: &str) -> String {
    s.strip_prefix(SCROLL_PREFIX).unwrap_or(s).to_string()
}

/// Puts `b` over `a`; whether that changed anything.
fn merge_json(a: &mut J, b: &J) -> bool {
    match (a, b) {
        (J::Object(x), J::Object(y)) => {
            let mut changed = false;
            for (k, v) in y {
                match x.get_mut(k) {
                    Some(cur) => changed |= merge_json(cur, v),
                    None => {
                        x.insert(k.clone(), v.clone());
                        changed = true;
                    }
                }
            }
            changed
        }
        (a, b) if a == b => false,
        (a, b) => {
            *a = b.clone();
            true
        }
    }
}

/// What an update does to its document (see `Server::plan_update`).
enum Update {
    Write {
        source: Arc<[u8]>,
        doc: Box<crate::index::ParsedDoc>,
        /// the version it was made from
        based_on: Option<(u64, u64)>,
    },
    Delete((u64, u64)),
    Done(crate::index::OpOutcome),
}

impl Update {
    fn run(self, index: &Index, id: &str, routing: Option<&str>) -> EsResult<crate::index::OpOutcome> {
        match self {
            Update::Write { source, doc, based_on } => {
                index.index_doc(id.to_string(), source, *doc, based_on.is_none(), based_on)
            }
            Update::Delete(cas) => index.delete_doc_cas(id, routing, Some(cas)),
            Update::Done(o) => Ok(o),
        }
    }
}

pub(crate) use crate::cat::shown_bytes as format_bytes;

/// Filtering the response by `filter_path` (as XContent filtering in ES): dot-separated paths, `*` — any key at a level,
/// `**` — any number of levels, `-path` — exclusion; arrays are transparent; empty objects are not emitted.
pub fn filter_path(v: J, spec: &str) -> J {
    let (mut inc, mut exc): (Vec<Vec<String>>, Vec<Vec<String>>) = (Vec::new(), Vec::new());
    let split = |p: &str| {
        // (`\.` is a dot of a name)
        let p = p.replace("\\.", "\0");
        let mut parts: Vec<String> = p.split('.').map(|s| s.replace('\0', ".")).collect();
        // (`**.**` takes what `**` does)
        parts.dedup_by(|a, b| a == "**" && b == "**");
        parts
    };
    for p in spec.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        match p.strip_prefix('-') {
            Some(x) => exc.push(split(x)),
            None => inc.push(split(p)),
        }
    }
    let mut out = if inc.is_empty() {
        v
    } else {
        fp_include(&v, &inc, &fp_start(&inc)).unwrap_or_else(|| J::Object(Map::new()))
    };
    if !exc.is_empty() {
        fp_exclude(&mut out, &exc, &fp_start(&exc));
    }
    out
}

/// A path and how many of its parts were taken.
type FpAt = (usize, usize);

fn fp_start(paths: &[Vec<String>]) -> Vec<FpAt> {
    (0..paths.len()).map(|p| (p, 0)).collect()
}

/// Step of the paths by key: (full match, where they go on).
fn fp_step(paths: &[Vec<String>], at: &[FpAt], key: &str) -> (bool, Vec<FpAt>) {
    let mut full = false;
    let mut rest = Vec::new();
    crate::util::paced(1 + at.len());
    for &(p, i) in at {
        let path = &paths[p];
        let mut i = i;
        while i < path.len() {
            let last = i + 1 == path.len();
            if path[i] == "**" {
                rest.push((p, i)); // ** keeps absorbing levels
                full |= last;
                i += 1;
                continue;
            }
            if util::stars(&path[i], key) {
                if last {
                    full = true;
                } else {
                    rest.push((p, i + 1));
                }
            }
            break;
        }
    }
    // the same suffix reached through different `**` choices is one state: without this, repeated `**` grow
    // the set exponentially with depth
    rest.sort_unstable();
    rest.dedup();
    (full, rest)
}

fn fp_include(v: &J, paths: &[Vec<String>], at: &[FpAt]) -> Option<J> {
    match v {
        J::Object(o) => {
            let mut m = Map::new();
            for (k, x) in o {
                let (full, rest) = fp_step(paths, at, k);
                if full {
                    m.insert(k.clone(), x.clone());
                } else if !rest.is_empty() {
                    if let Some(y) = fp_include(x, paths, &rest) {
                        m.insert(k.clone(), y);
                    }
                }
            }
            (!m.is_empty()).then_some(J::Object(m))
        }
        J::Array(a) => {
            let items: Vec<J> = a.iter().filter_map(|x| fp_include(x, paths, at)).collect();
            (!items.is_empty()).then_some(J::Array(items))
        }
        _ => None,
    }
}

fn fp_exclude(v: &mut J, paths: &[Vec<String>], at: &[FpAt]) {
    match v {
        J::Object(o) => {
            let keys: Vec<String> = o.keys().cloned().collect();
            for k in keys {
                let (full, rest) = fp_step(paths, at, &k);
                if full {
                    o.shift_remove(&k);
                } else if !rest.is_empty() {
                    if let Some(x) = o.get_mut(&k) {
                        fp_exclude(x, paths, &rest);
                    }
                }
            }
        }
        J::Array(a) => a.iter_mut().for_each(|x| fp_exclude(x, paths, at)),
        _ => {}
    }
}

/// A bulk action line of the form `{"index"|"create": {"_index": "...", "_id": "..."}}` (either key optional,
/// each at most once, strings without escapes or control characters, JSON whitespace anywhere):
/// (action, index, id). `None` — any other line, read by the full JSON parser.
fn simple_action_line(line: &[u8]) -> Option<(&'static str, Option<&str>, Option<&str>)> {
    let mut p = 0usize;
    let ws = |p: &mut usize| {
        while line.get(*p).is_some_and(|b| matches!(b, b' ' | b'\t' | b'\n' | b'\r')) {
            *p += 1;
        }
    };
    let byte = |p: &mut usize, want: u8| -> Option<()> {
        ws(p);
        (line.get(*p) == Some(&want)).then(|| *p += 1)
    };
    let string = |p: &mut usize| -> Option<&str> {
        ws(p);
        if line.get(*p) != Some(&b'"') {
            return None;
        }
        let start = *p + 1;
        let len = line[start..]
            .iter()
            .position(|&b| b == b'"' || b == b'\\' || b < 0x20)?;
        if line[start + len] != b'"' {
            return None;
        }
        *p = start + len + 1;
        std::str::from_utf8(&line[start..start + len]).ok()
    };
    byte(&mut p, b'{')?;
    let action = match string(&mut p)? {
        "index" => "index",
        "create" => "create",
        _ => return None,
    };
    byte(&mut p, b':')?;
    byte(&mut p, b'{')?;
    let (mut index, mut id) = (None, None);
    ws(&mut p);
    if line.get(p) == Some(&b'}') {
        p += 1;
    } else {
        loop {
            let key = string(&mut p)?;
            byte(&mut p, b':')?;
            let value = string(&mut p)?;
            let slot = match key {
                "_index" => &mut index,
                "_id" => &mut id,
                _ => return None,
            };
            if slot.replace(value).is_some() {
                return None;
            }
            ws(&mut p);
            match line.get(p) {
                Some(b',') => p += 1,
                Some(b'}') => {
                    p += 1;
                    break;
                }
                _ => return None,
            }
        }
    }
    byte(&mut p, b'}')?;
    ws(&mut p);
    (p == line.len()).then_some((action, index, id))
}

#[cfg(test)]
mod fp_tests {
    use super::filter_path;
    use serde_json::json;
    #[test]
    fn filter_path_rules() {
        let v = json!({"took": 3, "hits": {"total": {"value": 5}, "hits": [{"_id": "a", "_source": {"x": 1}}, {"_id": "b"}]}, "aggregations": {"t": {"buckets": [{"key": "k", "doc_count": 1}]}}});
        assert_eq!(
            filter_path(v.clone(), "hits.hits._id"),
            json!({"hits": {"hits": [{"_id": "a"}, {"_id": "b"}]}})
        );
        assert_eq!(
            filter_path(v.clone(), "aggregations.**.key"),
            json!({"aggregations": {"t": {"buckets": [{"key": "k"}]}}})
        );
        assert_eq!(filter_path(v.clone(), "-hits,-aggregations"), json!({"took": 3}));
        assert_eq!(
            filter_path(v.clone(), "hits.*.value"),
            json!({"hits": {"total": {"value": 5}}})
        );
        assert_eq!(filter_path(v, "nope"), json!({}));
    }
}

#[cfg(test)]
mod server_tests {
    use super::*;

    #[test]
    fn a_bulk_request_is_cut_into_parts_of_bounded_size() {
        let cut = |sizes: &[usize], max| super::bulk_windows(sizes.iter().copied(), max, usize::MAX);
        assert!(cut(&[], 10).is_empty());
        assert_eq!(cut(&[4, 4, 4], usize::MAX), vec![0..3]);
        assert_eq!(cut(&[4, 4, 4, 0, 0], 8), vec![0..2, 2..5]);
        // a document larger than a part is one by itself
        assert_eq!(cut(&[50, 4, 50, 50], 10), vec![0..1, 1..2, 2..3, 3..4]);
    }

    fn server() -> (Server, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("rdbs-test-{}", util::new_id()));
        let storage: Arc<dyn Storage> = Arc::new(rdb_format::storage::LocalFs::new(&dir).expect("fs"));
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = BlockCache::new(64 << 20, budget.clone());
        let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().expect("pool"));
        let conf = ServerConf {
            version: "9.5.7".into(),
            cluster_name: "t".into(),
            node_name: "n".into(),
        };
        (Server::new(conf, storage, cache, pool, budget), dir)
    }

    /// A kNN search waits for its segments in the search pool, and its thread takes other tasks of the pool
    /// meanwhile: here the parse of documents which add fields to the mapping. A search that holds the lock of the
    /// mapping over that wait never ends, and neither does the bulk.
    #[test]
    fn a_knn_search_and_a_bulk_that_extends_the_mapping_do_not_wait_for_each_other() {
        let (s, dir) = server();
        let s = Arc::new(s);
        let create = json!({"mappings": {"properties": {
            "v": {"type": "dense_vector", "dims": 32, "similarity": "l2_norm"}}}});
        assert_eq!(call(&s, "PUT", "/lk", &create.to_string()).0, 200);
        let bulk = |s: &Server, tag: &str, docs: usize| {
            let mut body = String::new();
            for d in 0..docs {
                let v: Vec<f32> = (0..32).map(|i| ((d * 31 + i * 7) % 97) as f32).collect();
                let field = format!("f_{tag}_{}", d % 8);
                body.push_str(&format!("{}\n{}\n", json!({"index": {}}), json!({"v": v, field: d})));
            }
            let (st, r) = call(s, "POST", "/lk/_bulk", &body);
            assert_eq!((st, &r["errors"]), (200, &json!(false)), "{r}");
        };
        for k in 0..6 {
            bulk(&s, &format!("s{k}"), 300);
            assert_eq!(call(&s, "POST", "/lk/_refresh", "").0, 200);
        }
        let (done, finished) = rdb_common::sync::mpsc::channel();
        let q: Vec<f32> = (0..32).map(|i| i as f32).collect();
        let query = json!({"knn": {"field": "v", "query_vector": q, "k": 10, "num_candidates": 500}}).to_string();
        for t in 0..4 {
            let (s, done, query) = (s.clone(), done.clone(), query.clone());
            rdb_common::thread::spawn(move || {
                for round in 0..12 {
                    if t < 2 {
                        for _ in 0..8 {
                            let (st, r) = call(&s, "POST", "/lk/_search?request_cache=false", &query);
                            assert_eq!(st, 200, "{r}");
                        }
                    } else {
                        bulk(&s, &format!("t{t}r{round}"), 64);
                    }
                }
                let _ = done.send(());
            });
        }
        for _ in 0..4 {
            finished
                .recv_timeout(std::time::Duration::from_secs(60))
                .expect("the searches and the bulks end");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The hits of a search: ids in order, with their scores.
    fn found(s: &Server, index: &str, query: J) -> Vec<(String, f64)> {
        let body = json!({"size": 50, "sort": ["_score", {"id": "asc"}], "query": query}).to_string();
        let (st, r) = call(s, "POST", &format!("/{index}/_search"), &body);
        assert_eq!(st, 200, "{body}: {r}");
        let hits = r["hits"]["hits"].as_array().expect("hits");
        hits.iter()
            .map(|h| {
                (
                    h["_id"].as_str().unwrap_or("").to_string(),
                    h["_score"].as_f64().unwrap_or(0.0),
                )
            })
            .collect()
    }

    fn found_ids(s: &Server, index: &str, query: J) -> Vec<String> {
        let mut ids: Vec<String> = found(s, index, query).into_iter().map(|h| h.0).collect();
        ids.sort();
        ids
    }

    fn fill(s: &Server, index: &str, field: &str, docs: &[&str]) {
        let mut b = String::new();
        for (i, d) in docs.iter().enumerate() {
            let id = i + 1;
            b.push_str(&format!(
                "{}\n",
                json!({"index": {"_index": index, "_id": id.to_string()}})
            ));
            b.push_str(&format!("{}\n", json!({"id": id, field: d})));
        }
        let (st, r) = call(s, "POST", "/_bulk?refresh=true", &b);
        assert_eq!((st, r["errors"].clone()), (200, json!(false)), "{r}");
    }

    /// Queries whose text gives a token graph: synonyms of several words are phrases or adjacent spans.
    #[test]
    fn queries_follow_the_token_graph() {
        let (s, dir) = server();
        let create = json!({
            "settings": {"number_of_shards": 1, "analysis": {
                "filter": {"syn": {"type": "synonym_graph", "synonyms": ["dns, domain name system", "tv, telly"]}},
                "analyzer": {"syn": {"tokenizer": "standard", "filter": ["lowercase", "syn"]}}
            }},
            "mappings": {"properties": {"t": {"type": "text", "analyzer": "standard", "search_analyzer": "syn"}}}
        });
        let (st, r) = call(&s, "PUT", "/g", &create.to_string());
        assert_eq!(st, 200, "{r}");
        fill(
            &s,
            "g",
            "t",
            &[
                "the dns is down",
                "the domain name system is down",
                "a system whose domain has a name",
                "telly tv telly",
                "a tv",
                "dns server is down",
            ],
        );
        let ids = |q: J| found_ids(&s, "g", q);
        assert_eq!(ids(json!({"match": {"t": "dns"}})), vec!["1", "2", "6"]);
        assert_eq!(ids(json!({"match": {"t": "domain name system"}})), vec!["1", "2", "6"]);
        let words = json!({"match": {"t": {"query": "dns", "auto_generate_synonyms_phrase_query": false}}});
        assert_eq!(ids(words), vec!["1", "2", "3", "6"]);
        assert_eq!(
            ids(json!({"match": {"t": {"query": "dns down", "operator": "and"}}})),
            vec!["1", "2", "6"]
        );
        assert_eq!(ids(json!({"match_phrase": {"t": "the dns is"}})), vec!["1", "2"]);
        assert_eq!(
            ids(json!({"match_phrase": {"t": "domain name system is down"}})),
            vec!["1", "2"]
        );
        assert_eq!(
            ids(json!({"match_phrase": {"t": {"query": "dns is down", "slop": 1}}})),
            vec!["1", "2", "6"]
        );
        assert_eq!(
            ids(json!({"match_phrase_prefix": {"t": "the dns is do"}})),
            vec!["1", "2"]
        );
        assert_eq!(
            ids(json!({"match_bool_prefix": {"t": "dns serv"}})),
            vec!["1", "2", "6"]
        );
        assert_eq!(ids(json!({"query_string": {"query": "t:\"dns is\""}})), vec!["1", "2"]);
        assert_eq!(
            ids(json!({"multi_match": {"query": "dns is", "fields": ["t"], "type": "phrase"}})),
            vec!["1", "2"]
        );
        assert_eq!(
            ids(json!({"intervals": {"t": {"match": {"query": "dns is", "max_gaps": 0, "ordered": true}}}})),
            vec!["1", "2"]
        );
        assert_eq!(
            ids(json!({"bool": {"filter": [{"match_phrase": {"t": "dns is"}}]}})),
            vec!["1", "2"]
        );
        // single words at one position count as one term: the document with more of them is ahead
        let tv = found(&s, "g", json!({"match": {"t": "tv"}}));
        assert_eq!(tv.iter().map(|h| h.0.as_str()).collect::<Vec<_>>(), vec!["4", "5"]);
        assert_eq!(tv, found(&s, "g", json!({"match": {"t": "telly"}})));
        assert_eq!(ids(json!({"match_phrase": {"t": "a tv"}})), vec!["5"]);
        // a whole phrase is highlighted
        let q = json!({"query": {"match": {"t": "dns"}}, "highlight": {"fields": {"t": {"number_of_fragments": 0}}}});
        let (_, r) = call(&s, "POST", "/g/_search", &q.to_string());
        let marked: Vec<&str> = r["hits"]["hits"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|h| h["highlight"]["t"][0].as_str())
            .collect();
        assert!(
            marked.contains(&"the <em>domain name system</em> is down")
                || marked.contains(&"the <em>domain</em> <em>name</em> <em>system</em> is down"),
            "{marked:?}"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn analyze_shows_graphs_types_and_ends() {
        let (s, dir) = server();
        let tokens = |b: J| {
            let (st, r) = call(&s, "POST", "/_analyze", &b.to_string());
            assert_eq!(st, 200, "{b}: {r}");
            r["tokens"].as_array().cloned().unwrap_or_default()
        };
        let t = tokens(
            json!({"tokenizer": "standard", "filter": [{"type": "synonym_graph", "synonyms": ["dns, domain name"]}], "text": "dns 1"}),
        );
        assert_eq!(
            t,
            vec![
                json!({"token": "domain", "start_offset": 0, "end_offset": 3, "type": "SYNONYM", "position": 0}),
                json!({"token": "dns", "start_offset": 0, "end_offset": 3, "type": "<ALPHANUM>", "position": 0, "positionLength": 2}),
                json!({"token": "name", "start_offset": 0, "end_offset": 3, "type": "SYNONYM", "position": 1}),
                json!({"token": "1", "start_offset": 4, "end_offset": 5, "type": "<NUM>", "position": 2}),
            ]
        );
        let t = tokens(
            json!({"tokenizer": "whitespace", "char_filter": [{"type": "mapping", "mappings": ["& => and"]}], "text": "a & b"}),
        );
        assert_eq!(
            (t[1]["token"].clone(), t[1]["type"].clone()),
            (json!("and"), json!("word"))
        );
        assert_eq!(
            (t[2]["start_offset"].clone(), t[2]["end_offset"].clone()),
            (json!(4), json!(5))
        );
        let t = tokens(json!({"filter": ["lowercase"], "text": "A B"}));
        assert_eq!((t.len(), t[0]["token"].clone()), (1, json!("a b")));
        let (st, _) = call(&s, "POST", "/_analyze", r#"{"filter":["stop"],"text":"a"}"#);
        assert_eq!(st, 400);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// How a text is searched may change: of multi-fields and of `search_as_you_type` too, and through an alias.
    #[test]
    fn a_changed_search_analyzer_is_shown_and_used() {
        let (s, _dir) = server();
        let mapping = |of: &str| {
            json!({"properties": {
                "t": {"type": "text", "fields": {"en": {"type": "text", "analyzer": "simple", "search_analyzer": of},
                    }},
                "o": {"type": "keyword", "fields": {"d": {"type": "date", "format": "yyyy"}}},
                "s": {"type": "search_as_you_type", "search_analyzer": of}
            }})
        };
        let (st, r) = call(&s, "PUT", "/w", &json!({"mappings": mapping("simple")}).to_string());
        assert_eq!(st, 200, "{r}");
        let alias = r#"{"properties":{"a":{"type":"alias","path":"t.en"}}}"#;
        assert_eq!(call(&s, "PUT", "/w/_mapping", alias).0, 200);
        assert_eq!(
            call(
                &s,
                "PUT",
                "/w/_doc/1?refresh=true",
                r#"{"t":"Quick Fox","s":"Quick Fox"}"#
            )
            .0,
            201
        );
        let found = |field: &str| {
            let q = json!({"query": {"match": {field: "Quick"}}}).to_string();
            call(&s, "POST", "/w/_search", &q).1["hits"]["total"]["value"].as_u64()
        };
        for (of, n) in [("simple", 1), ("whitespace", 0)] {
            let (st, r) = call(&s, "PUT", "/w/_mapping", &mapping(of).to_string());
            assert_eq!(st, 200, "{r}");
            let shown = &call(&s, "GET", "/w/_mapping", "").1["w"]["mappings"]["properties"];
            assert_eq!(shown["t"]["fields"]["en"]["search_analyzer"], json!(of));
            assert_eq!(shown["o"]["fields"]["d"]["format"], json!("yyyy"));
            assert_eq!(shown["s"]["search_analyzer"], json!(of));
            for field in ["t.en", "a", "s"] {
                assert_eq!(found(field), Some(n), "{field} by {of}");
            }
        }
        let bad = r#"{"mappings":{"properties":{"s":{"type":"search_as_you_type","search_analyzer":"nope"}}}}"#;
        assert_eq!(call(&s, "PUT", "/x", bad).0, 400);
        // what the values were read by stays
        let range = |f: &str| json!({"properties": {"r": {"type": "date_range", "format": f}}}).to_string();
        assert_eq!(call(&s, "PUT", "/w/_mapping", &range("yyyy")).0, 200);
        assert_eq!(call(&s, "PUT", "/w/_mapping", &range("yyyy-MM")).0, 400);
        // a setting of null is back at its default
        let replicas = || call(&s, "GET", "/w/_settings", "").1["w"]["settings"]["index"]["number_of_replicas"].clone();
        for (body, n) in [("0", "0"), ("null", "1")] {
            let body = format!(r#"{{"index":{{"number_of_replicas":{body}}}}}"#);
            assert_eq!(call(&s, "PUT", "/w/_settings", &body).0, 200);
            assert_eq!(replicas(), json!(n));
        }
        let _ = std::fs::remove_dir_all(_dir);
    }

    /// Words of files are taken when an index is made; afterwards only `_reload_search_analyzers` reads them.
    #[test]
    fn analysis_files_are_kept_with_the_index() {
        let _alone = crate::analysis_files::ALONE.lock().unwrap_or_else(|p| p.into_inner());
        let (s, dir) = server();
        let conf = dir.join("conf");
        std::fs::create_dir_all(conf.join("analysis")).unwrap();
        std::fs::write(conf.join("analysis/syn.txt"), "quick, fast\n").unwrap();
        std::fs::write(conf.join("stop.txt"), "the\n").unwrap();
        std::fs::write(dir.join("secret.txt"), "top-secret\n").unwrap();
        crate::analysis_files::configure(Some(&conf)).unwrap();
        let create = |updateable: bool, analyzer: &str, path: &str| {
            json!({
                "settings": {"number_of_shards": 1, "analysis": {
                    "filter": {
                        "syn": {"type": "synonym_graph", "synonyms_path": path, "updateable": updateable},
                        "stops": {"type": "stop", "stopwords_path": "stop.txt"}
                    },
                    "analyzer": {
                        "plain": {"tokenizer": "standard", "filter": ["stops"]},
                        "syn": {"tokenizer": "standard", "filter": ["syn"]}
                    }
                }},
                "mappings": {"properties": {"t": {"type": "text", "analyzer": analyzer, "search_analyzer": "syn"}}}
            })
            .to_string()
        };
        // paths stay in the directory, and nothing of another file is shown
        for path in [
            "../secret.txt",
            "/etc/hosts",
            "none.txt",
            "analysis",
            "a/../../secret.txt",
        ] {
            let (st, r) = call(&s, "PUT", "/bad", &create(true, "plain", path));
            assert_eq!(st, 400, "{path}: {r}");
            assert!(!r.to_string().contains("top-secret"), "{r}");
            assert_eq!(call(&s, "GET", "/bad", "").0, 404);
        }
        // a filter that may change is for searches only
        let (st, r) = call(&s, "PUT", "/bad", &create(true, "syn", "analysis/syn.txt"));
        assert_eq!(st, 400, "{r}");
        assert!(
            r["error"]["reason"]
                .as_str()
                .unwrap()
                .contains("not allowed to run in index time mode"),
            "{r}"
        );
        assert_eq!(call(&s, "GET", "/bad", "").0, 404);

        let (st, r) = call(&s, "PUT", "/w", &create(true, "plain", "analysis/syn.txt"));
        assert_eq!(st, 200, "{r}");
        fill(&s, "w", "t", &["a fast car", "a rapid car", "the car"]);
        let ids = |s: &Server, q: &str| found_ids(s, "w", json!({"match": {"t": q}}));
        assert_eq!(ids(&s, "quick"), vec!["1"]);
        assert!(ids(&s, "the").is_empty());
        // the file changes: nothing happens until it is reloaded
        std::fs::write(conf.join("analysis/syn.txt"), "quick, fast, rapid\n").unwrap();
        std::fs::write(conf.join("stop.txt"), "car\n").unwrap();
        assert_eq!(ids(&s, "quick"), vec!["1"]);
        let (st, r) = call(&s, "POST", "/w/_reload_search_analyzers", "");
        assert_eq!(st, 200, "{r}");
        assert_eq!(r["reload_details"][0]["index"], "w");
        assert_eq!(r["reload_details"][0]["reloaded_analyzers"], json!(["syn"]));
        assert_eq!(ids(&s, "quick"), vec!["1", "2"]);
        // (the stop words are not updateable)
        let (_, r) = call(&s, "POST", "/w/_analyze", r#"{"analyzer":"plain","text":"the car"}"#);
        assert_eq!(r["tokens"][0]["token"], "car");
        // (nor is another filter of the same file, which documents are indexed with)
        let one = json!({"settings": {"analysis": {
            "filter": {
                "old": {"type": "synonym", "synonyms_path": "analysis/syn.txt"},
                "new": {"type": "synonym", "synonyms_path": "analysis/syn.txt", "updateable": true}
            },
            "analyzer": {
                "old": {"tokenizer": "standard", "filter": ["old"]},
                "new": {"tokenizer": "standard", "filter": ["new"]}
            }
        }}});
        assert_eq!(call(&s, "PUT", "/both", &one.to_string()).0, 200);
        std::fs::write(conf.join("analysis/syn.txt"), "quick, fast, rapid, swift\n").unwrap();
        let (_, r) = call(&s, "POST", "/both/_reload_search_analyzers", "");
        assert_eq!(r["reload_details"][0]["reloaded_analyzers"], json!(["new"]));
        let words = |s: &Server, analyzer: &str| {
            let body = json!({"analyzer": analyzer, "text": "quick"}).to_string();
            call(s, "POST", "/both/_analyze", &body).1["tokens"]
                .as_array()
                .map(Vec::len)
        };
        assert_eq!((words(&s, "old"), words(&s, "new")), (Some(3), Some(4)));
        // a file that cannot be read any more changes nothing
        std::fs::remove_file(conf.join("analysis/syn.txt")).unwrap();
        assert_eq!(call(&s, "POST", "/w/_reload_search_analyzers", "").0, 400);
        assert_eq!(ids(&s, "quick"), vec!["1", "2"]);
        // the words are in the catalog, not in what the API shows
        let shown = call(&s, "GET", "/w", "").1.to_string();
        assert!(!shown.contains("rapid") && !shown.contains("analysis_files"), "{shown}");
        call(&s, "POST", "/w/_flush", "");
        s.save_catalog().unwrap();
        let (s2, dir2) = server();
        std::fs::copy(dir.join("catalog.json"), dir2.join("catalog.json")).unwrap();
        assert_eq!(s2.load_catalog().unwrap(), 2);
        let (st, r) = call(&s2, "POST", "/w/_analyze", r#"{"analyzer":"syn","text":"quick"}"#);
        assert_eq!((st, r["tokens"].as_array().map(Vec::len)), (200, Some(3)), "{r}");
        assert_eq!((words(&s2, "old"), words(&s2, "new")), (Some(3), Some(4)));
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(dir2);
    }

    /// A default pipeline applies however the write names its index: directly, through an alias, or as a new
    /// index whose template sets the pipeline.
    #[test]
    fn default_pipeline_through_alias_and_template() {
        let (s, dir) = server();
        let p = r#"{"processors":[{"set":{"field":"tagged","value":true}}]}"#;
        assert_eq!(call(&s, "PUT", "/_ingest/pipeline/tag", p).0, 200);
        let t = r#"{"index_patterns":["tpl-*"],"template":{"settings":{"index.default_pipeline":"tag"}}}"#;
        assert_eq!(call(&s, "PUT", "/_index_template/t", t).0, 200);
        assert_eq!(call(&s, "PUT", "/tpl-1/_doc/a?refresh=true", r#"{"n":1}"#).0, 201);
        assert_eq!(call(&s, "GET", "/tpl-1/_doc/a", "").1["_source"]["tagged"], json!(true));
        let body = r#"{"settings":{"index.default_pipeline":"tag"},"aliases":{"w":{"is_write_index":true}}}"#;
        assert_eq!(call(&s, "PUT", "/real", body).0, 200);
        assert_eq!(call(&s, "PUT", "/w/_doc/b?refresh=true", r#"{"n":2}"#).0, 201);
        assert_eq!(call(&s, "GET", "/real/_doc/b", "").1["_source"]["tagged"], json!(true));
        // an alias without a write index takes the pipelines of the templates matching its name, as in
        // Elasticsearch (IngestService.resolvePipelines); the write itself is still refused
        for i in ["m1", "m2"] {
            assert_eq!(
                call(&s, "PUT", &format!("/{i}"), r#"{"aliases":{"tpl-alias":{}}}"#).0,
                200
            );
        }
        let got = crate::ingest::apply(&s, None, "tpl-alias", None, None, br#"{"n":3}"#).unwrap();
        assert!(!matches!(got, crate::ingest::Ingested::Unchanged));
        assert_eq!(call(&s, "POST", "/tpl-alias/_doc", r#"{"n":3}"#).0, 400);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The response text of a request (`call` parses it: number formats do not show there).
    fn call_text(s: &Server, method: &str, path_q: &str, body: &str) -> (u16, String) {
        let (path, q) = path_q.split_once('?').unwrap_or((path_q, ""));
        let query = q
            .split('&')
            .filter(|x| !x.is_empty())
            .map(|kv| match kv.split_once('=') {
                Some((k, v)) => (k.to_string(), v.to_string()),
                None => (kv.to_string(), String::new()),
            })
            .collect();
        let req = Request {
            method: method.into(),
            path: path.into(),
            query,
            headers: vec![],
            body: body.as_bytes().to_vec(),
        };
        let r = s.handle(&req);
        (r.status, String::from_utf8(r.body).unwrap())
    }

    /// Doubles in a response are printed as Java's `Double.toString` prints them, the way Elasticsearch writes
    /// them (ES 9.5.7 on geonames: `"sum":1.314331886E9`, `"max":1.9274244E7`): in aggregations, in the sort
    /// values of serialized hits and after `filter_path`. A stored `_source` keeps its own text.
    #[test]
    fn doubles_printed_as_java() {
        let (s, dir) = server();
        let m = r#"{"settings":{"number_of_shards":1},"mappings":{"properties":{"p":{"type":"double"}}}}"#;
        assert_eq!(call(&s, "PUT", "/dbl", m).0, 200);
        for (id, doc) in [
            ("a", r#"{"p":19274244}"#),
            ("b", r#"{"p":0.0005}"#),
            ("c", r#"{"p":12.5}"#),
        ] {
            assert_eq!(call(&s, "PUT", &format!("/dbl/_doc/{id}"), doc).0, 201);
        }
        assert_eq!(call(&s, "POST", "/dbl/_refresh", "").0, 200);
        let q = r#"{"size":2,"sort":[{"p":"desc"}],"aggs":{"st":{"stats":{"field":"p"}}}}"#;
        let (st, text) = call_text(&s, "POST", "/dbl/_search", q);
        assert_eq!(st, 200, "{text}");
        assert!(
            text.contains(r#""aggregations":{"st":{"count":3,"min":5.0E-4,"max":1.9274244E7,"avg":6424752.166833334,"sum":1.92742565005E7}}"#),
            "{text}"
        );
        assert!(
            text.contains(r#""_source":{"p":19274244},"sort":[1.9274244E7]"#),
            "{text}"
        );
        assert!(text.contains(r#""sort":[12.5]"#), "{text}");
        let (_, text) = call_text(&s, "POST", "/dbl/_search?filter_path=aggregations.st.max", q);
        assert_eq!(text, r#"{"aggregations":{"st":{"max":1.9274244E7}}}"#);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A double turned into text in an aggregation is `Double.toString` too (`String.valueOf(double)` in ES):
    /// the generated key of a range bucket, the key of a keyed histogram bucket, a keyed percentile.
    #[test]
    fn double_keys_printed_as_java() {
        let (s, dir) = server();
        let m = r#"{"settings":{"number_of_shards":1},"mappings":{"properties":{"p":{"type":"double"}}}}"#;
        assert_eq!(call(&s, "PUT", "/dk", m).0, 200);
        for (id, doc) in [("a", r#"{"p":19274244}"#), ("b", r#"{"p":12.5}"#)] {
            assert_eq!(call(&s, "PUT", &format!("/dk/_doc/{id}"), doc).0, 201);
        }
        assert_eq!(call(&s, "POST", "/dk/_refresh", "").0, 200);
        let q = r#"{"size":0,"aggs":{
            "r":{"range":{"field":"p","ranges":[{"to":0.0005},{"from":0.0005,"to":1e7},{"from":1e7}]}},
            "h":{"histogram":{"field":"p","interval":1e7,"keyed":true}},
            "q":{"percentiles":{"field":"p","percents":[0.0001,50,99.9]}}}}"#;
        let (st, r) = call(&s, "POST", "/dk/_search", q);
        assert_eq!(st, 200, "{r}");
        let a = &r["aggregations"];
        let keys: Vec<&str> = a["r"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b["key"].as_str().unwrap())
            .collect();
        assert_eq!(keys, ["*-5.0E-4", "5.0E-4-1.0E7", "1.0E7-*"]);
        let keys: Vec<&String> = a["h"]["buckets"].as_object().unwrap().keys().collect();
        assert_eq!(keys, ["0.0", "1.0E7"]);
        let keys: Vec<&String> = a["q"]["values"].as_object().unwrap().keys().collect();
        assert_eq!(keys, ["1.0E-4", "50.0", "99.9"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Sub-aggregations come in the order Elasticsearch's reduce leaves them (`aggs::suborder`): that of a
    /// Java `HashMap` of their names, which the top level and a terms bucket go through only when two or more
    /// shards had them, every other bucket on a single shard too. Pipelines come last.
    #[test]
    fn sub_aggregation_order_as_reduced() {
        let (s, dir) = server();
        for (index, shards) in [("so1", 1), ("so2", 2)] {
            let m = format!(r#"{{"settings":{{"number_of_shards":{shards}}}}}"#);
            assert_eq!(call(&s, "PUT", &format!("/{index}"), &m).0, 200);
            let mut bulk = String::new();
            for i in 0..20 {
                bulk.push_str(&format!(
                    "{{\"index\":{{\"_id\":\"d{i}\"}}}}\n{{\"k\":\"x\",\"p\":{i},\"q\":{}}}\n",
                    i * 2
                ));
            }
            bulk.push_str("{\"index\":{\"_id\":\"one\"}}\n{\"k\":\"only\",\"p\":5,\"q\":1}\n");
            assert_eq!(call(&s, "POST", &format!("/{index}/_bulk?refresh=true"), &bulk).0, 200);
        }
        let keys = |v: &J| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
        let se = r#""s":{"sum":{"field":"p"}},"e":{"avg":{"field":"q"}}"#;
        let q = format!(
            r#"{{"size":0,"aggs":{{{se},"t":{{"terms":{{"field":"k.keyword"}},"aggs":{{{se}}}}},
            "h":{{"histogram":{{"field":"p","interval":100}},"aggs":{{{se}}}}},
            "f":{{"filter":{{"match_all":{{}}}},"aggs":{{{se},"hh":{{"histogram":{{"field":"p","interval":100}}}},
                "mb":{{"max_bucket":{{"buckets_path":"hh>_count"}}}}}}}}}}}}"#
        );
        // one shard: the request order at the top level and in terms buckets; in the others that of a map whose two
        // slots did not grow (`s`, `e` share one: last first)
        let (st, r) = call(&s, "POST", "/so1/_search", &q);
        assert_eq!(st, 200, "{r}");
        let a = &r["aggregations"];
        assert_eq!(keys(a), ["s", "e", "t", "h", "f"]);
        for b in a["t"]["buckets"].as_array().unwrap() {
            assert_eq!(keys(b), ["key", "doc_count", "s", "e"], "{b}");
        }
        assert_eq!(keys(&a["h"]["buckets"][0]), ["key", "doc_count", "e", "s"]);
        assert_eq!(keys(&a["f"]), ["doc_count", "hh", "e", "s", "mb"]);
        // two shards: the top level is reordered, a terms bucket too unless one shard alone had it
        let (st, r) = call(&s, "POST", "/so2/_search", &q);
        assert_eq!(st, 200, "{r}");
        let a = &r["aggregations"];
        assert_eq!(keys(a), ["h", "s", "t", "e", "f"]);
        let t = a["t"]["buckets"].as_array().unwrap();
        assert_eq!(t[0]["key"], json!("x"));
        assert_eq!(keys(&t[0]), ["key", "doc_count", "e", "s"]);
        assert_eq!(t[1]["key"], json!("only"));
        assert_eq!(keys(&t[1]), ["key", "doc_count", "s", "e"]);
        assert_eq!(keys(&a["h"]["buckets"][0]), ["key", "doc_count", "e", "s"]);
        assert_eq!(keys(&a["f"]), ["doc_count", "hh", "e", "s", "mb"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A date histogram over a number field prints its keys by the field's format, as ES 9.5.7 does (the
    /// reference run on geonames and read-only queries on it, `date_histogram` of the long `geonameid`): a long
    /// key, no `key_as_string` unless a `format` gives a `DecimalFormat`, and no time zone. `key_as_string` of a
    /// histogram comes before the key, of a terms bucket after it.
    #[test]
    fn date_histogram_over_a_number() {
        let (s, dir) = server();
        let m = r#"{"settings":{"number_of_shards":1},"mappings":{"properties":{"g":{"type":"long"}}}}"#;
        assert_eq!(call(&s, "PUT", "/dhn", m).0, 200);
        for (id, g) in [("a", 5), ("b", 3_600_001), ("c", 3_600_002)] {
            assert_eq!(
                call(&s, "PUT", &format!("/dhn/_doc/{id}"), &format!(r#"{{"g":{g}}}"#)).0,
                201
            );
        }
        assert_eq!(call(&s, "POST", "/dhn/_refresh", "").0, 200);
        let q = r#"{"size":0,"aggs":{"a":{"date_histogram":{"field":"g","fixed_interval":"1h"}},
            "k":{"date_histogram":{"field":"g","fixed_interval":"1h","keyed":true}},
            "f":{"date_histogram":{"field":"g","fixed_interval":"1h","format":"0.0"}},
            "h":{"histogram":{"field":"g","interval":10000000,"format":"0.0"}},
            "t":{"terms":{"field":"g","size":1,"format":"0.0"}}}}"#;
        let (st, text) = call_text(&s, "POST", "/dhn/_search", q);
        assert_eq!(st, 200, "{text}");
        for want in [
            r#""a":{"buckets":[{"key":0,"doc_count":1},{"key":3600000,"doc_count":2}]}"#,
            r#""k":{"buckets":{"0":{"key":0,"doc_count":1},"3600000":{"key":3600000,"doc_count":2}}}"#,
            r#""f":{"buckets":[{"key_as_string":"0.0","key":0,"doc_count":1},{"key_as_string":"3600000.0","key":3600000,"doc_count":2}]}"#,
            r#""h":{"buckets":[{"key_as_string":"0.0","key":0.0,"doc_count":3}]}"#,
            r#""buckets":[{"key":5,"key_as_string":"5.0","doc_count":1}]"#,
        ] {
            assert!(text.contains(want), "{want} in {text}");
        }
        for zone in ["+01:00", "UTC"] {
            let q = format!(
                r#"{{"size":0,"aggs":{{"a":{{"date_histogram":{{"field":"g","fixed_interval":"1h","time_zone":"{zone}"}}}}}}}}"#
            );
            let (st, r) = call(&s, "POST", "/dhn/_search", &q);
            assert_eq!(st, 400, "{r}");
            assert!(
                r.to_string()
                    .contains("Field [g] of type [long] does not support custom time zones"),
                "{r}"
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The sections of index and node stats and their counters, in ES 9.5.7's order (its `_stats` and
    /// `_nodes/stats` on geonames).
    #[test]
    fn stats_sections_as_es() {
        let (s, dir) = server();
        assert_eq!(call(&s, "PUT", "/ss/_doc/a?refresh=true", r#"{"n":1}"#).0, 201);
        let keys = |v: &J| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
        let (st, r) = call(&s, "GET", "/_all/_stats/_all", "");
        assert_eq!(st, 200, "{r}");
        let p = &r["_all"]["primaries"];
        let common = [
            "docs",
            "shard_stats",
            "store",
            "indexing",
            "get",
            "search",
            "merges",
            "refresh",
            "flush",
            "warmer",
            "query_cache",
            "fielddata",
            "completion",
            "segments",
            "translog",
            "request_cache",
            "recovery",
            "bulk",
        ];
        let mut want: Vec<&str> = common.to_vec();
        want.extend(["dense_vector", "sparse_vector"]);
        assert_eq!(keys(p), want);
        assert_eq!(
            keys(&p["indexing"]),
            [
                "index_total",
                "index_time_in_millis",
                "index_current",
                "index_failed",
                "index_failed_due_to_version_conflict",
                "delete_total",
                "delete_time_in_millis",
                "delete_current",
                "noop_update_total",
                "is_throttled",
                "throttle_time_in_millis",
                "write_load",
                "recent_write_load",
                "peak_write_load"
            ]
        );
        assert_eq!(
            keys(&p["recovery"]),
            [
                "current_as_source",
                "current_as_source_queued",
                "current_as_target",
                "current_as_target_queued",
                "current_from_store",
                "current_from_store_queued",
                "throttle_time_in_millis"
            ]
        );
        assert_eq!(call(&s, "GET", "/_stats/bulk,dense_vector", "").0, 200);
        let r = call(&s, "GET", "/_nodes/stats", "").1;
        let node = r["nodes"].as_object().unwrap().values().next().unwrap().clone();
        let mut want: Vec<&str> = common.to_vec();
        want.extend(["mappings", "dense_vector", "sparse_vector"]);
        assert_eq!(keys(&node["indices"]), want);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn filter_path_repeated_double_star_stays_small() {
        let paths = vec![vec!["**".to_string(); 30]];
        let mut cur = fp_start(&paths);
        for _ in 0..30 {
            cur = fp_step(&paths, &cur, "k").1;
            assert!(cur.len() <= 31);
        }
        // one request line of them
        let v = json!({"a": {"b": {"c": {"x": 1, "y": 2}}}});
        let spec = format!("{}x", "**.".repeat(5_000));
        assert_eq!(filter_path(v.clone(), &spec), json!({"a": {"b": {"c": {"x": 1}}}}));
        let spec = format!("{}x", "**.*.".repeat(3_000));
        assert_eq!(filter_path(v, &spec), json!({}));
    }

    /// The shard keeps no record of written-out documents: versions, conflicts and realtime GETs come from the
    /// segments, across flushes, refreshes, merges and a restart.
    #[test]
    fn versions_come_from_segments() {
        let (s, dir) = server();
        assert_eq!(call(&s, "PUT", "/vv", r#"{"settings":{"number_of_shards":1}}"#).0, 200);
        let ver = |s: &Server| call(s, "GET", "/vv/_doc/x", "").1["_version"].clone();
        assert_eq!(call(&s, "PUT", "/vv/_doc/x", r#"{"n":1}"#).1["_version"], json!(1));
        assert_eq!(call(&s, "POST", "/vv/_refresh", "").0, 200);
        assert_eq!(
            call(&s, "PUT", "/vv/_doc/x", r#"{"n":2}"#).1["result"],
            json!("updated")
        );
        assert_eq!(call(&s, "POST", "/vv/_refresh", "").0, 200);
        assert_eq!(call(&s, "PUT", "/vv/_doc/x", r#"{"n":3}"#).1["_version"], json!(3));
        assert_eq!(call(&s, "POST", "/vv/_forcemerge?max_num_segments=1", "").0, 200);
        assert_eq!(ver(&s), json!(3));
        assert_eq!(call(&s, "GET", "/vv/_doc/x", "").1["_source"]["n"], json!(3));
        assert_eq!(call(&s, "PUT", "/vv/_create/x", r#"{"n":4}"#).0, 409);
        // the old rows do not come back after their deletes were applied
        assert_eq!(call(&s, "GET", "/vv/_count", "").1["count"], json!(1));
        let seq = call(&s, "GET", "/vv/_doc/x", "").1["_seq_no"].as_u64().unwrap();
        let stale = format!("/vv/_doc/x?if_seq_no={}&if_primary_term=1", seq + 1);
        assert_eq!(call(&s, "PUT", &stale, r#"{"n":5}"#).0, 409);
        assert_eq!(call(&s, "DELETE", "/vv/_doc/x", "").1["_version"], json!(4));
        assert_eq!(call(&s, "GET", "/vv/_doc/x", "").0, 404);
        assert_eq!(call(&s, "PUT", "/vv/_doc/x", r#"{"n":6}"#).1["_version"], json!(5));
        // auto-generated ids are not looked up, but are found by id
        let (_, r) = call(&s, "POST", "/vv/_doc", r#"{"n":7}"#);
        let auto = r["_id"].as_str().unwrap().to_string();
        assert_eq!(call(&s, "POST", "/vv/_refresh", "").0, 200);
        assert_eq!(
            call(&s, "GET", &format!("/vv/_doc/{auto}"), "").1["_source"]["n"],
            json!(7)
        );
        let r = call(&s, "POST", "/vv/_search", r#"{"query":{"ids":{"values":["x"]}}}"#).1;
        assert_eq!(r["hits"]["total"]["value"], json!(1), "{r}");
        let r = call(&s, "POST", "/vv/_search", r#"{"query":{"term":{"_id":"x"}}}"#).1;
        assert_eq!(r["hits"]["total"]["value"], json!(1), "{r}");
        // the same data directory opened again: versions come from the id files of the segments (the first
        // server stays alive: a segment that is dropped takes its files with it)
        s.save_catalog().unwrap();
        let first = s;
        let storage: Arc<dyn Storage> = Arc::new(rdb_format::storage::LocalFs::new(&dir).expect("fs"));
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = BlockCache::new(64 << 20, budget.clone());
        let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().expect("pool"));
        let conf = ServerConf {
            version: "9.5.7".into(),
            cluster_name: "t".into(),
            node_name: "n".into(),
        };
        let s = Server::new(conf, storage, cache, pool, budget);
        s.load_catalog().expect("load");
        assert_eq!(ver(&s), json!(5));
        assert_eq!(call(&s, "PUT", "/vv/_doc/x", r#"{"n":8}"#).1["_version"], json!(6));
        assert_eq!(
            call(&s, "GET", &format!("/vv/_doc/{auto}"), "").1["_source"]["n"],
            json!(7)
        );
        drop(first);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn replica_ops_keep_routing() {
        let (s, dir) = server();
        assert_eq!(call(&s, "PUT", "/rr", "").0, 200);
        let index = s.cat().write_index("rr").expect("resolve").expect("index");
        let shard = util::shard_for_id("1", index.shard_count());
        index
            .apply_replica_op(
                shard,
                &crate::index::ReplicaOp::IndexRouted {
                    id: "1".into(),
                    source: br#"{"n":1}"#.to_vec(),
                    seq_no: 0,
                    version: 1,
                    routing: "abc".into(),
                },
            )
            .expect("apply");
        assert_eq!(index.get_routing("1", Some("abc")).as_deref(), Some("abc"));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Requests reserve what they materialize in the query memory pool and give it back; over the quota a
    /// search fails with 429 `circuit_breaking_exception` as a failed shard (plan task 13.3).
    #[test]
    fn requests_over_the_query_memory_get_429() {
        use rdb_common::mem::Pool;
        let dir = std::env::temp_dir().join(format!("rdbs-test-{}", util::new_id()));
        let storage: Arc<dyn Storage> = Arc::new(rdb_format::storage::LocalFs::new(&dir).expect("fs"));
        // query quota: 128 KiB
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 128 << 10, 256 << 20);
        let cache = BlockCache::new(64 << 20, budget.clone());
        let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().expect("pool"));
        let conf = ServerConf {
            version: "9.5.7".into(),
            cluster_name: "t".into(),
            node_name: "n".into(),
        };
        let s = Server::new(conf, storage, cache, pool, budget.clone());
        assert_eq!(call(&s, "PUT", "/cb", r#"{"settings":{"number_of_shards":1}}"#).0, 200);
        let mut body = String::new();
        for i in 0..50_000 {
            body.push_str(&format!("{{\"index\":{{}}}}\n{{\"n\":{i},\"k\":\"v{}\"}}\n", i % 7));
        }
        assert_eq!(call(&s, "POST", "/cb/_bulk", &body).0, 200);
        assert_eq!(call(&s, "POST", "/cb/_refresh", "").0, 200);
        let used = || budget.pool_used(Pool::Query);
        let base = used();
        // within the quota: hits by a sort, an aggregation over a filter, a count
        for q in [
            r#"{"size":10,"sort":[{"n":"desc"}]}"#,
            r#"{"size":0,"query":{"term":{"k":"v3"}},"aggs":{"m":{"max":{"field":"n"}}}}"#,
            r#"{"size":3,"query":{"range":{"n":{"lt":100}}},"post_filter":{"term":{"k":"v1"}}}"#,
        ] {
            let (st, r) = call(&s, "POST", "/cb/_search", q);
            assert_eq!(st, 200, "{q}: {r}");
            assert_eq!(used(), base, "{q}: the reservation is given back");
        }
        // the candidates of a deep page do not fit
        let (st, r) = call(&s, "POST", "/cb/_search", r#"{"size":10000,"sort":[{"n":"desc"}]}"#);
        assert_eq!(st, 429, "{r}");
        let e = &r["error"];
        assert_eq!(e["type"], json!("search_phase_execution_exception"), "{r}");
        assert_eq!(e["root_cause"][0]["type"], json!("circuit_breaking_exception"), "{r}");
        assert_eq!(e["root_cause"][0]["bytes_limit"], json!(128 << 10), "{r}");
        assert_eq!(e["root_cause"][0]["durability"], json!("TRANSIENT"), "{r}");
        assert!(e["root_cause"][0]["bytes_wanted"].as_u64().unwrap() > 128 << 10, "{r}");
        let reason = e["root_cause"][0]["reason"].as_str().unwrap();
        assert!(
            reason.starts_with("[request] Data too large, data for [<top_k>] would be ["),
            "{reason}"
        );
        assert!(
            reason.ends_with("which is larger than the limit of [131072/128kb]"),
            "{reason}"
        );
        assert_eq!(e["caused_by"]["type"], json!("circuit_breaking_exception"), "{r}");
        assert_eq!(
            e["failed_shards"][0]["reason"]["type"],
            json!("circuit_breaking_exception"),
            "{r}"
        );
        assert_eq!(used(), base, "a failed request holds nothing");
        // per-row scores of the legacy evaluation (4 bytes a row) do not fit either
        let q = r#"{"size":1,"query":{"script_score":{"query":{"match_all":{}},"script":{"source":"1.0"}}},
            "aggs":{"m":{"max":{"field":"n"}}}}"#;
        let (st, r) = call(&s, "POST", "/cb/_search", q);
        assert_eq!(st, 429, "{r}");
        assert_eq!(
            r["error"]["root_cause"][0]["type"],
            json!("circuit_breaking_exception"),
            "{r}"
        );
        assert_eq!(used(), base);
        // and the server goes on answering
        let (st, r) = call(&s, "POST", "/cb/_search", r#"{"size":1,"query":{"term":{"k":"v2"}}}"#);
        assert_eq!((st, &r["hits"]["total"]["value"]), (200, &json!(7143)), "{r}");
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn call(s: &Server, method: &str, path_q: &str, body: &str) -> (u16, J) {
        let (path, q) = path_q.split_once('?').unwrap_or((path_q, ""));
        let query = q
            .split('&')
            .filter(|x| !x.is_empty())
            .map(|kv| match kv.split_once('=') {
                Some((k, v)) => (k.to_string(), v.to_string()),
                None => (kv.to_string(), String::new()),
            })
            .collect();
        let req = Request {
            method: method.into(),
            path: path.into(),
            query,
            headers: vec![],
            body: body.as_bytes().to_vec(),
        };
        let r = s.handle(&req);
        (r.status, crate::jsonin::from_slice(&r.body).unwrap_or(J::Null))
    }

    fn bulk_body(index: &str, n: usize) -> String {
        let mut b = String::new();
        for i in 0..n {
            b.push_str(&format!("{{\"index\":{{\"_index\":\"{index}\",\"_id\":\"d{i}\"}}}}\n"));
            b.push_str(&format!(
                "{{\"k\":\"g{}\",\"v\":{}.25,\"t\":\"word{} common\"}}\n",
                i % 7,
                i,
                i % 3
            ));
        }
        b
    }

    #[test]
    fn data_streams_lose_deleted_indices_but_not_their_write_index() {
        let (s, dir) = server();
        let t = r#"{"index_patterns":["logs-a*"],"data_stream":{}}"#;
        assert_eq!(call(&s, "PUT", "/_index_template/t", t).0, 200);
        let doc = r#"{"@timestamp":"2026-01-01"}"#;
        for _ in 0..2 {
            let (st, r) = call(&s, "POST", "/logs-a/_doc?op_type=create&refresh=true", doc);
            assert_eq!(st, 201, "{r}");
            assert_eq!(call(&s, "POST", "/logs-a/_rollover", "").0, 200);
        }
        let list = |s: &Server| {
            let (_, d) = call(s, "GET", "/_data_stream/logs-a", "");
            let l = d["data_streams"][0]["indices"].as_array().cloned().unwrap_or_default();
            l.iter()
                .map(|i| i["index_name"].as_str().unwrap_or("").to_string())
                .collect::<Vec<_>>()
        };
        let l = list(&s);
        assert_eq!(l.len(), 3);
        let (st, r) = call(&s, "DELETE", &format!("/{}", l[2]), "");
        assert_eq!(st, 400, "{r}");
        assert!(
            r["error"]["reason"]
                .as_str()
                .is_some_and(|m| m.contains("is the write index")),
            "{r}"
        );
        let remove = format!(r#"{{"actions":[{{"remove_index":{{"index":"{}"}}}}]}}"#, l[2]);
        assert_eq!(call(&s, "POST", "/_aliases", &remove).0, 400);
        // (a wildcard leaves streams alone)
        call(&s, "PUT", "/logs-plain", "");
        let names = |e: &str| crate::datastream::names_to_delete(&s, e).unwrap();
        assert_eq!(names("logs*").as_deref(), Some("logs-plain"));
        assert_eq!(names("logs-a*"), None);
        assert_eq!(list(&s), l);
        assert_eq!(call(&s, "DELETE", &format!("/{}", l[0]), "").0, 200);
        assert_eq!(list(&s), l[1..]);
        assert_eq!(call(&s, "DELETE", "/_data_stream/logs-a", "").0, 200);
        assert!(s.cat().indices.keys().all(|n| !n.contains("logs-a")));
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn filters_that_copy_long_terms_are_stopped() {
        let (s, dir) = server();
        let analyze = |filter: J, text: String| {
            let split = json!({"type": "whitespace", "max_token_length": 100_000});
            let b = json!({"tokenizer": split, "filter": filter, "text": text});
            let t = std::time::Instant::now();
            let (st, r) = call(&s, "POST", "/_analyze", &b.to_string());
            assert!(t.elapsed().as_secs() < 30, "{:?}", t.elapsed());
            (st, r["error"]["reason"].as_str().unwrap_or("").to_string())
        };
        let stopped = |f: J, text: String| {
            let (st, why) = analyze(f, text);
            assert!(st == 400 && why.contains("The analysis was stopped"), "{st} {why}");
        };
        let long = "b".repeat(1 << 20);
        let rule = json!([{"type": "stemmer_override", "rules": [format!("a => {long}")]}]);
        stopped(rule, "a ".repeat(10_000));
        let word = "w".repeat(10_000);
        let parts = json!({"type": "dictionary_decompounder", "word_list": [word], "max_subword_size": 10_000,
                           "min_subword_size": 10_000, "min_word_size": 1});
        stopped(json!(vec![parts; 20]), word);
        let many = json!([{"type": "synonym", "synonyms": [format!("a => {}", "x ".repeat(300_000))]}]);
        stopped(many, "a ".repeat(1_260));
        // (a long phrase is no reason to stop: its beginnings take little)
        let phrase = json!([{"type": "synonym", "synonyms": [format!("{} => b", "a ".repeat(50_000))]}]);
        let (st, why) = analyze(phrase, "a a a".into());
        assert_eq!(st, 200, "{why}");
        // (syllables with two spellings each, over and over)
        let kana = json!([{"type": "kuromoji_completion"}]);
        let b = json!({"tokenizer": "keyword", "filter": kana, "text": "シ".repeat(20_000)});
        let t = std::time::Instant::now();
        assert!(call(&s, "POST", "/_analyze", &b.to_string()).0 < 500);
        assert!(t.elapsed().as_secs() < 30, "{:?}", t.elapsed());
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_map_script_keeps_the_state_it_was_given() {
        let (s, dir) = server();
        assert_eq!(call(&s, "POST", "/w/_bulk?refresh=true", &bulk_body("w", 300)).0, 200);
        let grow =
            "String x = 'xxxxxxxxxxxxxxxx'; for (int i = 0; i < 10; i++) { x = x + x } state.l.add(x); state = [:]";
        let search = |map: &str| {
            let b = json!({"size": 0, "aggs": {"m": {"scripted_metric": {
                "init_script": "state.l = []", "map_script": map,
                "combine_script": "return state.l.size()", "reduce_script": "def n = 0; for (x in states) { n += x } return n"}}}});
            call(&s, "POST", "/w/_search", &b.to_string())
        };
        // (what it puts into the variable is gone after the row, as in Elasticsearch)
        let (st, r) = search(grow);
        assert_eq!((st, &r["aggregations"]["m"]["value"]), (200, &json!(300)), "{r}");
        let (st, r) = search("state.l.add(1)");
        assert_eq!((st, &r["aggregations"]["m"]["value"]), (200, &json!(300)), "{r}");
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_age_of_an_index_counts_from_a_rollover_by_hand() {
        let (s, dir) = server();
        crate::ilmrun::RUNNER.store(true, std::sync::atomic::Ordering::Relaxed);
        let p = r#"{"policy":{"phases":{"hot":{"actions":{"rollover":{"max_age":"90d"}}},"delete":{"min_age":"30d","actions":{"delete":{}}}}}}"#;
        assert_eq!(call(&s, "PUT", "/_ilm/policy/p", p).0, 200);
        let t =
            r#"{"index_patterns":["logs-a*"],"data_stream":{},"template":{"settings":{"index.lifecycle.name":"p"}}}"#;
        assert_eq!(call(&s, "PUT", "/_index_template/t", t).0, 200);
        let doc = r#"{"@timestamp":"2026-01-01"}"#;
        let (st, r) = call(&s, "POST", "/logs-a/_doc?op_type=create", doc);
        assert_eq!(st, 201, "{r}");
        let a = r#"{"settings":{"index.lifecycle.name":"p","index.lifecycle.rollover_alias":"al"},"aliases":{"al":{"is_write_index":true}}}"#;
        assert_eq!(call(&s, "PUT", "/al-000001", a).0, 200);
        let old: Vec<_> = s.cat().indices.values().cloned().collect();
        assert_eq!(old.len(), 2);
        for i in &old {
            // (made 60 days ago)
            let sixty = crate::util::now_ms() as u64 - 60 * 86_400_000;
            Arc::make_mut(&mut i.settings.write().unwrap()).creation = sixty.to_string();
            crate::ilmrun::advance(&s, i).unwrap();
        }
        for target in ["logs-a", "al"] {
            assert_eq!(call(&s, "POST", &format!("/{target}/_rollover"), "").0, 200);
        }
        for i in &old {
            for _ in 0..5 {
                crate::ilmrun::advance(&s, i).unwrap();
            }
            let st = crate::ilmrun::load(&s, i, "p");
            let date = st["lifecycle_date"].as_u64().unwrap();
            assert!(crate::util::now_ms() as u64 - date < 60_000, "{}: {st:?}", i.name);
            assert!(s.cat().indices.contains_key(&i.name), "{}", i.name);
        }
        drop(old);
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_step_of_a_policy_that_failed_is_done_again_at_every_look() {
        let (s, dir) = server();
        crate::ilmrun::RUNNER.store(true, std::sync::atomic::Ordering::Relaxed);
        let p = r#"{"policy":{"phases":{"hot":{"actions":{"rollover":{"max_docs":1}}}}}}"#;
        assert_eq!(call(&s, "PUT", "/_ilm/policy/p", p).0, 200);
        let a = r#"{"settings":{"index.lifecycle.name":"p","index.lifecycle.rollover_alias":"al"}}"#;
        assert_eq!(call(&s, "PUT", "/al-000001", a).0, 200);
        assert_eq!(call(&s, "PUT", "/al-000001/_doc/1?refresh=true", "{}").0, 201);
        let i = s.cat().indices["al-000001"].clone();
        let look = || {
            crate::ilmrun::advance(&s, &i).unwrap();
            let e = call(&s, "GET", "/al-000001/_ilm/explain", "").1["indices"]["al-000001"].clone();
            let of = |k: &str| e[k].clone();
            (
                of("step"),
                of("failed_step"),
                of("is_auto_retryable_error"),
                of("failed_step_retry_count"),
            )
        };
        let failed = |n: J| (json!("ERROR"), json!("check-rollover-ready"), json!(true), n);
        assert_eq!(look(), failed(J::Null));
        assert_eq!(look(), failed(json!(1)));
        assert_eq!(look(), failed(json!(2)));
        let alias = r#"{"actions":[{"add":{"index":"al-000001","alias":"al","is_write_index":true}}]}"#;
        assert_eq!(call(&s, "POST", "/_aliases", alias).0, 200);
        assert_eq!(look(), (json!("complete"), J::Null, J::Null, J::Null));
        assert!(s.cat().indices.contains_key("al-000002"));
        drop(i);
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_index_keeps_its_rollover_date_under_another_policy() {
        let (s, dir) = server();
        call(&s, "PUT", "/i", "");
        let i = s.cat().indices["i"].clone();
        let mut st = crate::ilmrun::load(&s, &i, "p1");
        assert!(!st.contains_key("lifecycle_date"));
        st.insert("lifecycle_date".into(), json!(42));
        s.meta_put("ilm_state", "i", J::Object(st)).unwrap();
        let st = crate::ilmrun::load(&s, &i, "p2");
        assert_eq!((&st["lifecycle_date"], &st["phase"]), (&json!(42), &json!("new")));
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn answers_of_different_children_aggregations_are_not_mixed_up() {
        let (s, dir) = server();
        call(
            &s,
            "PUT",
            "/j",
            r#"{"mappings":{"properties":{"r":{"type":"join","relations":{"q":"a"}},"n":{"type":"long"}}}}"#,
        );
        call(&s, "PUT", "/j/_doc/1", r#"{"r":"q"}"#);
        call(
            &s,
            "PUT",
            "/j/_doc/2?routing=1&refresh=true",
            r#"{"r":{"name":"a","parent":"1"},"n":7}"#,
        );
        let ask = |f: &str| {
            let b = format!(
                r#"{{"size":0,"aggs":{{"c":{{"children":{{"type":"a"}},"aggs":{{"{f}":{{"{f}":{{"field":"n"}}}}}}}}}}}}"#
            );
            call(&s, "POST", "/j/_search", &b).1["aggregations"]["c"].clone()
        };
        assert_eq!(ask("max")["max"]["value"], json!(7.0));
        assert_eq!(ask("value_count")["value_count"]["value"], json!(1));
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn pipelines_in_a_random_sampler_see_the_scaled_counts() {
        let (s, dir) = server();
        call(&s, "PUT", "/rs", r#"{"settings":{"number_of_shards":1}}"#);
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("rs", 3000));
        let q = r#"{"size":0,"aggs":{"s":{"random_sampler":{"probability":0.1,"seed":7},"aggs":{
            "h":{"histogram":{"field":"v","interval":1000},"aggs":{
                "c":{"cumulative_sum":{"buckets_path":"_count"}},
                "big":{"bucket_selector":{"buckets_path":{"n":"_count"},"script":"params.n > 300"}}}},
            "all":{"sum_bucket":{"buckets_path":"h>_count"}}}}}}"#;
        let (st, r) = call(&s, "POST", "/rs/_search", q);
        assert_eq!(st, 200, "{r}");
        let a = &r["aggregations"]["s"];
        let b = a["h"]["buckets"].as_array().unwrap();
        assert_eq!(b.len(), 3, "{r}");
        let mut sum = 0.0;
        for b in b {
            sum += b["doc_count"].as_f64().unwrap();
            assert_eq!(b["c"]["value"].as_f64(), Some(sum), "{r}");
        }
        assert!(sum > 2000.0, "{r}");
        assert_eq!(a["all"]["value"].as_f64(), Some(sum), "{r}");
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_reindex_keeps_the_routing_of_documents() {
        let (s, dir) = server();
        call(&s, "PUT", "/from", r#"{"settings":{"number_of_shards":4}}"#);
        for i in 0..8 {
            call(&s, "PUT", &format!("/from/_doc/{i}?routing=r{i}"), r#"{"n":1}"#);
        }
        call(&s, "POST", "/from/_refresh", "");
        for (to, extra, want) in [
            ("a", "", Some("r3")),
            ("b", r#","routing":"discard""#, None),
            ("c", r#","routing":"=x""#, Some("x")),
        ] {
            call(&s, "PUT", &format!("/{to}"), r#"{"settings":{"number_of_shards":4}}"#);
            let b = format!(r#"{{"source":{{"index":"from"}},"dest":{{"index":"{to}"{extra}}}}}"#);
            let (st, r) = call(&s, "POST", "/_reindex?refresh=true", &b);
            assert_eq!((st, &r["created"]), (200, &json!(8)), "{r}");
            let q = want.map_or(String::new(), |w| format!("?routing={w}"));
            let (st, d) = call(&s, "GET", &format!("/{to}/_doc/3{q}"), "");
            assert_eq!((st, d["_routing"].as_str()), (200, want), "{d}");
        }
        let b = r#"{"source":{"index":"from"},"dest":{"index":"d"},"script":{"source":"ctx._routing = 'z'"}}"#;
        assert_eq!(call(&s, "POST", "/_reindex?refresh=true", b).0, 200);
        assert_eq!(call(&s, "GET", "/d/_doc/3?routing=z", "").1["_routing"], json!("z"));
        let b = r#"{"source":{"index":"from"},"dest":{"index":"e","routing":"x"}}"#;
        assert_eq!(call(&s, "POST", "/_reindex", b).0, 400);
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A traced search records its stages (level 0 one after the other, shards and segments below) and answers
    /// byte for byte what an untraced one answers.
    #[test]
    fn traced_search_stages_and_same_response() {
        let (s, dir) = server();
        call(&s, "PUT", "/tr", r#"{"settings":{"number_of_shards":2}}"#);
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("tr", 120));
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("tr", 60));
        let raw = |path: &str, body: &str, trace: Option<Arc<crate::obs::Trace>>| -> Vec<u8> {
            let (path, q) = path.split_once('?').unwrap_or((path, ""));
            let req = Request {
                method: "POST".into(),
                path: path.into(),
                query: q
                    .split('&')
                    .filter(|x| !x.is_empty())
                    .map(|kv| {
                        let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
                        (k.to_string(), v.to_string())
                    })
                    .collect(),
                headers: vec![],
                body: body.as_bytes().to_vec(),
            };
            crate::obs::set_current(trace);
            let r = s.handle(&req);
            crate::obs::set_current(None);
            assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
            assert!(r.on_sent.is_none());
            // (`took` is the one field allowed to differ)
            r.body
                .split(|b| *b == b',')
                .filter(|p| !p.starts_with(b"{\"took\":"))
                .flat_map(|p| p.iter().copied().chain(*b","))
                .collect()
        };
        let cases: [(&str, &str, &[&str]); 6] = [
            (
                "/tr/_search",
                r#"{"query":{"match_all":{}},"size":3}"#,
                &[
                    "parse",
                    "plan",
                    "query",
                    "merge",
                    "fetch",
                    "response",
                    "serialize",
                    "shard.query",
                    "fetch.source",
                ],
            ),
            (
                "/tr/_search",
                r#"{"query":{"match":{"t":"word1"}},"size":3}"#,
                &["query", "seg.wand"],
            ),
            (
                "/tr/_search",
                r#"{"query":{"match_all":{}},"sort":[{"v":"desc"}],"size":4}"#,
                &["query", "seg.sorted"],
            ),
            (
                "/tr/_search?request_cache=false",
                r#"{"size":0,"aggs":{"k":{"terms":{"field":"k.keyword"},"aggs":{"s":{"sum":{"field":"v"}}}}}}"#,
                &["query", "aggs.reduce"],
            ),
            (
                "/tr/_search",
                r#"{"query":{"match":{"t":"common"}},"highlight":{"fields":{"t":{}}},"size":2}"#,
                &["fetch", "fetch.highlight"],
            ),
            (
                "/tr/_search?filter_path=hits.hits._id",
                r#"{"query":{"term":{"k.keyword":"g1"}}}"#,
                &["filter_path", "serialize"],
            ),
        ];
        for (path, body, want) in cases {
            let plain = raw(path, body, None);
            let t = crate::obs::Trace::begin(
                Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"),
                false,
                true,
            )
            .unwrap();
            let traced = raw(path, body, Some(t.clone()));
            assert_eq!(
                String::from_utf8_lossy(&plain),
                String::from_utf8_lossy(&traced),
                "{body}"
            );
            let spans = t.spans.lock().unwrap();
            let names: Vec<(&str, u8)> = spans.iter().map(|x| (x.name.as_str(), x.level)).collect();
            for w in want {
                assert!(names.iter().any(|(n, _)| n == w), "{body}: no span {w} in {names:?}");
            }
            // the stages of level 0 follow each other
            let mut top: Vec<&crate::obs::Span> = spans.iter().filter(|x| x.level == 0).collect();
            top.sort_by_key(|x| x.start_ns);
            for w in top.windows(2) {
                assert!(
                    w[1].start_ns + 1000 >= w[0].end_ns,
                    "{body}: {} overlaps {}",
                    w[0].name,
                    w[1].name
                );
            }
            assert!(names.iter().filter(|(n, _)| *n == "shard.query").all(|(_, l)| *l == 1));
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn bulk_items_written_out_are_the_items_of_item_ok() {
        let (s, dir) = server();
        call(
            &s,
            "PUT",
            "/bi",
            r#"{"settings":{"number_of_shards":2,"number_of_replicas":1}}"#,
        );
        let body = "{\"index\":{\"_index\":\"bi\",\"_id\":\"a\\\"1\"}}\n{\"k\":1}\n\
                    {\"create\":{\"_index\":\"bi\",\"_id\":\"a\\\"1\"}}\n{\"k\":2}\n\
                    {\"index\":{\"_index\":\"bi\"}}\n{\"k\":3}\n\
                    {\"delete\":{\"_index\":\"bi\",\"_id\":\"nope\"}}\n\
                    {\"update\":{\"_index\":\"bi\",\"_id\":\"a\\\"1\"}}\n{\"doc\":{\"k\":4}}\n";
        let (st, r) = call(&s, "POST", "/_bulk?refresh=true", body);
        assert_eq!(st, 200);
        let index = s.cat().indices.get("bi").cloned().unwrap();
        let items = r["items"].as_array().unwrap();
        assert_eq!(items.len(), 5);
        assert_eq!(r["errors"], json!(true));
        for (i, item) in items.iter().enumerate() {
            let (action, v) = item.as_object().unwrap().iter().next().unwrap();
            if v.get("error").is_some() {
                continue;
            }
            let o = crate::index::OpOutcome {
                result: match v["result"].as_str().unwrap() {
                    "created" => OpResult::Created,
                    "updated" => OpResult::Updated,
                    "deleted" => OpResult::Deleted,
                    "not_found" => OpResult::NotFound,
                    x => panic!("{x}"),
                },
                version: v["_version"].as_u64().unwrap(),
                seq_no: v["_seq_no"].as_u64().unwrap(),
            };
            let id = v["_id"].as_str().unwrap();
            let st = v["status"].as_u64().unwrap() as u16;
            let mut out = Vec::new();
            Server::write_item_ok(&mut out, action, &index, id, &o, st, true);
            let want = crate::util_fmt::to_vec(&json!({ action.as_str(): Server::item_ok(&index, id, &o, st, true) }));
            assert_eq!(
                String::from_utf8(out).unwrap(),
                String::from_utf8(want).unwrap(),
                "item {i}"
            );
        }
        assert_eq!(items[1]["create"]["status"], json!(409));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_background_merge_keeps_writes_made_while_it_ran() {
        let (s, dir) = server();
        call(&s, "PUT", "/bm", r#"{"settings":{"number_of_shards":1}}"#);
        // twelve segments of five documents
        for seg in 0..12 {
            for n in 0..5 {
                let id = seg * 5 + n;
                call(&s, "PUT", &format!("/bm/_doc/{id}"), &format!(r#"{{"n":{id},"v":0}}"#));
            }
            call(&s, "POST", "/bm/_refresh", "");
        }
        let index = s.cat().indices.get("bm").cloned().unwrap();
        assert_eq!(index.shard_segments(0).len(), 12);
        let versions = |ids: &[u32]| -> Vec<J> {
            ids.iter()
                .map(|id| {
                    let body = format!(r#"{{"query":{{"term":{{"n":{id}}}}}}}"#);
                    let hits = call(&s, "POST", "/bm/_search", &body).1["hits"]["hits"].clone();
                    json!(hits
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|h| h["_source"]["v"].clone())
                        .collect::<Vec<J>>())
                })
                .collect()
        };
        let count = || call(&s, "POST", "/bm/_count", "").1["count"].clone();
        // the first ten segments are merged; while that runs, documents of theirs are rewritten and deleted
        let picked: Vec<usize> = (0..10).collect();
        let published = index
            .merge_with_writes_between(0, &picked, || {
                // published before the merge is: an overwrite and a delete
                call(&s, "PUT", "/bm/_doc/1", r#"{"n":1,"v":1}"#);
                call(&s, "DELETE", "/bm/_doc/2", "");
                call(&s, "POST", "/bm/_refresh", "");
                // still waiting for a refresh: an overwrite, a delete, and a document of a segment left alone
                call(&s, "PUT", "/bm/_doc/3", r#"{"n":3,"v":1}"#);
                call(&s, "DELETE", "/bm/_doc/4", "");
                call(&s, "PUT", "/bm/_doc/58", r#"{"n":58,"v":1}"#);
            })
            .unwrap();
        assert!(published);
        // ten segments became one; the two left alone and the one of the refresh in between stay
        assert_eq!(index.shard_segments(0).len(), 4);
        // searches see what they saw before the merge: the unrefreshed writes are not visible yet
        assert_eq!(count(), json!(59));
        assert_eq!(
            versions(&[0, 1, 2, 3, 4, 58]),
            vec![json!([0]), json!([1]), json!([]), json!([0]), json!([0]), json!([0])]
        );
        // a realtime get reads the newest version from wherever it is now
        assert_eq!(call(&s, "GET", "/bm/_doc/7", "").1["_source"]["v"], json!(0));
        assert_eq!(call(&s, "GET", "/bm/_doc/3", "").1["_source"]["v"], json!(1));
        assert_eq!(call(&s, "GET", "/bm/_doc/4", "").0, 404);
        call(&s, "POST", "/bm/_refresh", "");
        assert_eq!(count(), json!(58));
        assert_eq!(
            versions(&[0, 1, 2, 3, 4, 58]),
            vec![json!([0]), json!([1]), json!([]), json!([1]), json!([]), json!([1])]
        );
        // documents of the merged segment can be written again, and the shard survives a full merge
        call(&s, "PUT", "/bm/_doc/7?refresh=true", r#"{"n":7,"v":2}"#);
        assert_eq!(versions(&[7]), vec![json!([2])]);
        assert_eq!(call(&s, "POST", "/bm/_forcemerge?max_num_segments=1", "").0, 200);
        assert_eq!((count(), index.shard_segments(0).len()), (json!(58), 1));
        assert_eq!(
            versions(&[1, 3, 7, 58]),
            vec![json!([1]), json!([1]), json!([2]), json!([1])]
        );
        // a merge whose sources another merge replaced is dropped
        call(&s, "PUT", "/bm/_doc/100?refresh=true", r#"{"n":100,"v":0}"#);
        let stale = index
            .merge_with_writes_between(0, &[0, 1], || {
                call(&s, "POST", "/bm/_forcemerge?max_num_segments=1", "");
            })
            .unwrap();
        assert!(!stale);
        assert_eq!((count(), index.shard_segments(0).len()), (json!(59), 1));
        // the policy itself: over the budget of segments a merge is made, within it none
        for n in 200..230 {
            call(
                &s,
                "PUT",
                &format!("/bm/_doc/{n}?refresh=true"),
                &format!(r#"{{"n":{n},"v":0}}"#),
            );
        }
        assert_eq!(index.shard_segments(0).len(), 31);
        while index.merge_once(0, &|| true).unwrap() {}
        assert!(index.shard_segments(0).len() <= crate::merge_policy::SEGS_PER_TIER);
        assert_eq!(count(), json!(89));
        // `_forcemerge` without max_num_segments returns only once the policy asks for nothing more, also
        // when a background merge takes its sources away meanwhile
        for round in 0..3 {
            for n in 0..30 {
                let id = 1000 + round * 100 + n;
                call(
                    &s,
                    "PUT",
                    &format!("/bm/_doc/{id}?refresh=true"),
                    &format!(r#"{{"n":{id},"v":0}}"#),
                );
            }
            let bg = {
                let index = index.clone();
                rdb_common::thread::spawn(move || while index.merge_once(0, &|| true).unwrap() {})
            };
            assert_eq!(call(&s, "POST", "/bm/_forcemerge", "").0, 200);
            assert!(!index.merge_wanted(0, false));
            bg.join().unwrap();
        }
        assert_eq!(count(), json!(179));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn refresh_controls_visibility_and_get_is_realtime() {
        let (s, dir) = server();
        assert_eq!(
            call(
                &s,
                "PUT",
                "/a",
                r#"{"settings":{"number_of_shards":2,"refresh_interval":"-1"}}"#
            )
            .0,
            200
        );
        let (st, r) = call(&s, "POST", "/_bulk", &bulk_body("a", 50));
        assert_eq!((st, r["errors"].clone()), (200, J::Bool(false)), "{r}");
        assert_eq!(
            call(&s, "POST", "/a/_count", "").1["count"],
            json!(0),
            "documents are not visible to search until refresh"
        );
        assert_eq!(
            call(&s, "GET", "/a/_doc/d7", "").1["found"],
            json!(true),
            "GET by _id sees the buffer"
        );
        call(&s, "POST", "/a/_refresh", "");
        assert_eq!(call(&s, "POST", "/a/_count", "").1["count"], json!(50));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn pit_keeps_alias_filter() {
        let (s, dir) = server();
        call(&s, "PUT", "/pa/_doc/1?refresh=true", r#"{"k":"x"}"#);
        call(&s, "PUT", "/pa/_doc/2?refresh=true", r#"{"k":"y"}"#);
        call(&s, "PUT", "/pa/_alias/fa", r#"{"filter":{"term":{"k":"x"}}}"#);
        let pit = call(&s, "POST", "/fa/_pit?keep_alive=1m", "").1["id"].clone();
        let body = json!({"size": 0, "track_total_hits": true, "pit": {"id": pit}}).to_string();
        assert_eq!(
            call(&s, "POST", "/_search", &body).1["hits"]["total"]["value"],
            json!(1)
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The filter of an alias holds for a search without a body, for `knn` sections and for `global` aggregations,
    /// and does not hide a data stream searched next to the alias.
    #[test]
    fn alias_filter_holds_for_every_part_of_a_search() {
        let (s, dir) = server();
        let m = r#"{"mappings":{"properties":{"k":{"type":"keyword"},"v":{"type":"dense_vector","dims":2,"similarity":"l2_norm"}}}}"#;
        assert_eq!(call(&s, "PUT", "/af", m).0, 200);
        for (id, k) in [("1", "x"), ("2", "y"), ("3", "x")] {
            let d = format!(r#"{{"k":"{k}","v":[{id},0]}}"#);
            assert_eq!(call(&s, "PUT", &format!("/af/_doc/{id}?refresh=true"), &d).0, 201);
        }
        call(&s, "PUT", "/af/_alias/fx", r#"{"filter":{"term":{"k":"x"}}}"#);
        let t = r#"{"index_patterns":["dsx*"],"data_stream":{}}"#;
        assert_eq!(call(&s, "PUT", "/_index_template/dsx", t).0, 200);
        assert_eq!(
            call(&s, "POST", "/dsx/_doc?refresh=true", r#"{"@timestamp":"2026-12-01"}"#).0,
            201
        );
        assert_eq!(
            call(&s, "GET", "/_cat/count/fx?format=json", "").1[0]["count"],
            json!("2")
        );
        let pit = call(&s, "POST", "/fx/_pit?keep_alive=1m", "").1["id"].clone();
        let ids = |r: &J| -> Vec<String> {
            let l = r["hits"]["hits"].as_array().expect("hits");
            l.iter().map(|h| h["_id"].as_str().unwrap().to_string()).collect()
        };
        assert_eq!(ids(&call(&s, "GET", "/fx/_search", "").1), ["1", "3"]);
        assert_eq!(
            call(&s, "GET", "/fx,dsx/_search", "").1["hits"]["total"]["value"],
            json!(3)
        );
        for filter in [
            J::Null,
            json!({"exists": {"field": "k"}}),
            json!([{"exists": {"field": "k"}}]),
        ] {
            let mut knn = json!({"field": "v", "query_vector": [2, 0], "k": 2, "num_candidates": 10});
            if !filter.is_null() {
                knn["filter"] = filter;
            }
            for knn in [knn.clone(), json!([knn])] {
                let (st, r) = call(&s, "POST", "/fx/_search", &json!({"knn": knn}).to_string());
                let mut got = ids(&r);
                got.sort();
                assert_eq!((st, got), (200, vec!["1".to_string(), "3".into()]), "{r}");
                let r = call(
                    &s,
                    "POST",
                    "/_search",
                    &json!({"knn": knn, "pit": {"id": pit}}).to_string(),
                )
                .1;
                assert_eq!(ids(&r).len(), 2, "{r}");
                assert!(!ids(&r).contains(&"2".to_string()), "{r}");
            }
        }
        let knn = json!({"field": "v", "query_vector": [2, 0], "k": 2, "num_candidates": 10});
        for r in [
            json!({"standard": {}}),
            json!({"standard": {"query": {"match_all": {}}, "filter": {"exists": {"field": "k"}}}}),
            json!({"knn": knn}),
        ] {
            for b in [json!({"retriever": r}), json!({"retriever": r, "pit": {"id": pit}})] {
                let path = if b["pit"].is_null() { "/fx/_search" } else { "/_search" };
                let (st, r) = call(&s, "POST", path, &b.to_string());
                assert_eq!(st, 200, "{r}");
                let mut got = ids(&r);
                got.sort();
                assert_eq!(got, ["1", "3"], "{b}");
            }
        }
        // the key the filter travels under gives a client nothing
        let own = json!({"size": 0, "aggs": {"g": {"global": {crate::aggs::SEEN_THROUGH: {"match_all": {}}}}}});
        let r = call(&s, "POST", "/fx/_search", &own.to_string()).1;
        assert_eq!(r["aggregations"]["g"]["doc_count"], json!(2), "{r}");
        for sub in [json!({"t": {"terms": {"field": "k"}}}), json!({"t": {"top_hits": {}}})] {
            let body = |pit: &J| {
                let mut b =
                    json!({"size": 0, "query": {"term": {"k": "none"}}, "aggs": {"g": {"global": {}, "aggs": sub}}});
                if !pit.is_null() {
                    b["pit"] = json!({"id": pit});
                }
                b.to_string()
            };
            for (path, p) in [("/fx/_search", &J::Null), ("/_search", &pit)] {
                let (_, r) = call(&s, "POST", path, &body(p));
                assert_eq!(r["aggregations"]["g"]["doc_count"], json!(2), "{r}");
                assert!(!r.to_string().contains("\"y\""), "{r}");
            }
            let (_, r) = call(&s, "POST", "/af/_search", &body(&J::Null));
            assert_eq!(r["aggregations"]["g"]["doc_count"], json!(3), "{r}");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn pit_is_isolated_from_later_writes() {
        let (s, dir) = server();
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("p", 20));
        let pit = call(&s, "POST", "/p/_pit?keep_alive=1m", "").1["id"].clone();
        call(&s, "DELETE", "/p/_doc/d1?refresh=true", "");
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("p", 30));
        let body = json!({"size": 0, "track_total_hits": true, "pit": {"id": pit}}).to_string();
        assert_eq!(
            call(&s, "POST", "/_search", &body).1["hits"]["total"]["value"],
            json!(20)
        );
        assert_eq!(call(&s, "POST", "/p/_count", "").1["count"], json!(30));
        assert_eq!(call(&s, "DELETE", "/_pit", &json!({"id": pit}).to_string()).0, 200);
        assert_eq!(call(&s, "POST", "/_search", &body).0, 404);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn aliases_switch_atomically() {
        let (s, dir) = server();
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("v1", 5));
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("v2", 9));
        call(
            &s,
            "POST",
            "/_aliases",
            r#"{"actions":[{"add":{"index":"v1","alias":"cur"}}]}"#,
        );
        assert_eq!(call(&s, "POST", "/cur/_count", "").1["count"], json!(5));
        let (st, _) = call(
            &s,
            "POST",
            "/_aliases",
            r#"{"actions":[{"remove":{"index":"v1","alias":"cur"}},{"add":{"index":"v2","alias":"cur"}}]}"#,
        );
        assert_eq!(st, 200);
        assert_eq!(call(&s, "POST", "/cur/_count", "").1["count"], json!(9));
        // an error in any action — nothing changes
        let (st, _) = call(
            &s,
            "POST",
            "/_aliases",
            r#"{"actions":[{"add":{"index":"v1","alias":"cur"}},{"remove":{"index":"v2","alias":"nope","must_exist":true}}]}"#,
        );
        assert_eq!(st, 404);
        assert_eq!(call(&s, "POST", "/cur/_count", "").1["count"], json!(9));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn exact_results_do_not_depend_on_shard_count() {
        let (s, dir) = server();
        for (name, shards) in [("s1", 1), ("s5", 5)] {
            call(
                &s,
                "PUT",
                &format!("/{name}"),
                &format!(r#"{{"settings":{{"number_of_shards":{shards}}}}}"#),
            );
            call(&s, "POST", "/_bulk?refresh=true", &bulk_body(name, 200));
        }
        let q = r#"{"size":5,"sort":[{"v":"desc"}],"query":{"range":{"v":{"gte":10}}},
                   "aggs":{"g":{"terms":{"field":"k.keyword","size":10,"order":{"_key":"asc"}},"aggs":{"m":{"max":{"field":"v"}}}},"c":{"value_count":{"field":"v"}}}}"#;
        let search = |path: &str| {
            let (status, v) = call(&s, "POST", path, q);
            assert_eq!(status, 200, "{v}");
            v
        };
        let (a, b) = (search("/s1/_search"), search("/s5/_search"));
        let ids = |r: &J| {
            let hits = r["hits"]["hits"].as_array().unwrap();
            hits.iter().map(|x| x["_id"].clone()).collect::<Vec<_>>()
        };
        assert_eq!(ids(&a).len(), 5);
        assert_eq!(ids(&a), ids(&b));
        assert!(!a["aggregations"]["g"]["buckets"].as_array().unwrap().is_empty());
        assert_eq!(a["aggregations"], b["aggregations"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn reset_shard_restarts_sequence_numbers() {
        let (s, _dir) = server();
        call(&s, "PUT", "/rs", r#"{"settings":{"number_of_shards":1}}"#);
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("rs", 5));
        let idx = s.cat().indices["rs"].clone();
        idx.reset_shard(0).unwrap();
        assert_eq!(idx.doc_count(), 0);
        let (st, r) = call(&s, "PUT", "/rs/_doc/x", r#"{"v":1}"#);
        assert!(st == 201 || st == 200, "{r}");
        // a removed copy restarts numbering from zero (it used to continue at u64::MAX and wrap)
        assert_eq!(r["_seq_no"], json!(0), "{r}");
        let _ = std::fs::remove_dir_all(_dir);
    }

    #[test]
    fn aliases_before_targets_and_wkt_shapes() {
        let (s, dir) = server();
        let map = r#"{"mappings":{"properties":{"a":{"properties":{"p":{"type":"alias","path":"z.name"}}},"z":{"properties":{"name":{"type":"keyword"}}},"g":{"type":"geo_shape"}}}}"#;
        assert_eq!(call(&s, "PUT", "/m", map).0, 200);
        let (status, v) = call(
            &s,
            "PUT",
            "/m/_doc/1?refresh=true",
            r#"{"z":{"name":"x"},"g":"POINT (2.35 48.86)"}"#,
        );
        assert_eq!(status, 201, "{v}");
        let (_, v) = call(&s, "POST", "/m/_search", r#"{"query":{"term":{"a.p":"x"}}}"#);
        assert_eq!(v["hits"]["total"]["value"], 1);
        let (_, v) = call(
            &s,
            "POST",
            "/m/_search",
            r#"{"query":{"geo_grid":{"g":{"geohash":"u09"}}}}"#,
        );
        assert_eq!(v["hits"]["total"]["value"], 1);
        let (_, v) = call(
            &s,
            "POST",
            "/m/_search",
            r#"{"size":0,"aggs":{"h":{"geohash_grid":{"field":"g","precision":3}}}}"#,
        );
        assert_eq!(v["aggregations"]["h"]["buckets"][0]["key"], "u09");
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn eql_functions_object_dynamic_and_lines() {
        let (s, dir) = server();
        let map = r#"{"mappings":{"properties":{"@timestamp":{"type":"date"},"event":{"properties":{"category":{"type":"keyword"}}},"process":{"properties":{"name":{"type":"keyword"},"pid":{"type":"long"}}},"x":{"type":"object","dynamic":false},"g":{"type":"geo_shape"}}}}"#;
        assert_eq!(call(&s, "PUT", "/e", map).0, 200);
        for (i, (n, pid)) in [("sshd", 1), ("bash", 2), ("ssh-agent", 3)].iter().enumerate() {
            let doc = json!({"@timestamp": format!("2020-01-01T00:00:0{i}Z"), "event": {"category": "process"},
                "process": {"name": n, "pid": pid}, "x": {"big": 9223372036854775808u64},
                "g": "LINESTRING (0 0, 2 2)"});
            let (status, v) = call(&s, "PUT", &format!("/e/_doc/{i}?refresh=true"), &doc.to_string());
            assert_eq!(status, 201, "{v}");
        }
        let eql = |q: &str| call(&s, "POST", "/e/_eql/search", &json!({"query": q}).to_string()).1;
        let v = eql(r#"process where startsWith(concat(process.name, " ", process.pid), "ssh") and process.pid != 3"#);
        assert_eq!(v["hits"]["total"]["value"], 1, "{v}");
        let v = eql(r#"process where startsWith~(process.name, "SSH") == false"#);
        assert_eq!(v["hits"]["events"][0]["_source"]["process"]["name"], "bash", "{v}");
        let v = eql(r#"sequence by ?nope [process where true] [process where true]"#);
        assert_eq!(v["hits"]["sequences"][0]["join_keys"], json!([null]), "{v}");
        let (_, v) = call(&s, "GET", "/e/_mapping/field/x.big", "");
        assert_eq!(v["e"]["mappings"], json!({}));
        let (_, v) = call(
            &s,
            "POST",
            "/e/_search",
            r#"{"size":0,"aggs":{"c":{"geo_centroid":{"field":"g"}},"b":{"geo_bounds":{"field":"g"}}}}"#,
        );
        assert_eq!(
            v["aggregations"]["c"]["location"],
            json!({"lat": 0.9999999823048714, "lon": 0.9999999823048714}),
            "{v}"
        );
        assert_eq!(
            v["aggregations"]["b"]["bounds"]["top_left"]["lat"]
                .as_f64()
                .map(|x| x.round()),
            Some(2.0)
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn request_cache_never_serves_stale_results() {
        let (s, dir) = server();
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("rc", 30));
        let q = r#"{"size":0,"aggs":{"g":{"terms":{"field":"k.keyword"}},"s":{"sum":{"field":"v"}}}}"#;
        let mut a = call(&s, "POST", "/rc/_search", q).1;
        let mut again = call(&s, "POST", "/rc/_search", q).1;
        (a["took"], again["took"]) = (J::Null, J::Null);
        assert_eq!(a, again, "repeat from cache matches");
        let uuid = s.cat().indices["rc"].uuid.clone();
        let kept = || search::REQ_CACHE.lock().unwrap().of(&uuid);
        let before = kept();
        assert!(before > 0, "the answer is kept");
        // new data → publication → new result
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("rc", 60));
        let b = call(&s, "POST", "/rc/_search", q).1;
        assert_eq!(b["hits"]["total"]["value"], json!(60));
        assert_ne!(a["aggregations"], b["aggregations"]);
        // deletion → publication
        call(&s, "DELETE", "/rc/_doc/d0?refresh=true", "");
        let c = call(&s, "POST", "/rc/_search", q).1;
        assert_eq!(c["hits"]["total"]["value"], json!(59));
        // without cache — the same response as with cache
        let d = call(&s, "POST", "/rc/_search?request_cache=false", q).1;
        assert_eq!(c["aggregations"], d["aggregations"]);
        // disabling in index settings
        call(
            &s,
            "PUT",
            "/rc/_settings",
            r#"{"index":{"requests.cache.enable":false}}"#,
        );
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("rc", 61));
        let before = kept();
        // d0..d60: the deleted d0 comes back — 61 documents
        assert_eq!(
            call(&s, "POST", "/rc/_search", q).1["hits"]["total"]["value"],
            json!(61)
        );
        assert_eq!(kept(), before, "an index without the cache adds nothing to it");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn errors_have_es_shape() {
        let (s, dir) = server();
        let (st, e) = call(&s, "POST", "/missing/_search", "{}");
        assert_eq!(
            (st, e["error"]["type"].as_str()),
            (404, Some("index_not_found_exception"))
        );
        assert_eq!(e["error"]["root_cause"][0]["type"], json!("index_not_found_exception"));
        call(&s, "PUT", "/x", "{}");
        assert_eq!(
            call(&s, "PUT", "/x", "{}").1["error"]["type"],
            json!("resource_already_exists_exception")
        );
        call(&s, "PUT", "/x/_doc/1", r#"{"a":1}"#);
        assert_eq!(call(&s, "PUT", "/x/_create/1", r#"{"a":1}"#).0, 409);
        let (st, e) = call(
            &s,
            "POST",
            "/x/_search",
            r#"{"query":{"nested":{"path":"a","query":{"match_all":{}}}}}"#,
        );
        // (the index has no nested field at that path)
        assert_eq!(st, 400);
        assert!(e["error"]["root_cause"][0]["reason"]
            .as_str()
            .unwrap_or("")
            .starts_with("[nested] failed to find nested object under path [a]"));
        assert_eq!(
            call(&s, "POST", "/x/_search", "{bad").1["error"]["type"],
            json!("x_content_parse_exception")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn partial_updates_are_not_lost_under_concurrency() {
        let (s, dir) = server();
        call(&s, "PUT", "/u/_doc/1", r#"{"n0":0}"#);
        let s = Arc::new(s);
        let threads = 8;
        let per = 25;
        rdb_common::thread::scope(|sc| {
            for t in 0..threads {
                let s = s.clone();
                sc.spawn(move || {
                    for i in 0..per {
                        let body = format!(r#"{{"doc":{{"f{t}_{i}":1}}}}"#);
                        // each update adds its own field: a lost update is a missing field
                        let (st, v) = call(&s, "POST", "/u/_update/1?retry_on_conflict=1000", &body);
                        assert_eq!(st, 200, "{v}");
                    }
                });
            }
        });
        let (_, v) = call(&s, "GET", "/u/_doc/1", "");
        assert_eq!(v["_source"].as_object().map(|o| o.len()), Some(threads * per + 1));
        assert_eq!(v["_version"], json!(threads * per + 1));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn update_conflict_without_retries_is_reported() {
        let (s, dir) = server();
        let index = s.create_index_inner("c", &J::Null).unwrap();
        call(&s, "PUT", "/c/_doc/1", r#"{"a":1}"#);
        // the document changes between the read and the write of an update based on the old version
        let (_, seq, _) = index.get_doc("1", None, true).unwrap().unwrap();
        call(&s, "PUT", "/c/_doc/1", r#"{"a":2}"#);
        let stale = index.index_doc(
            "1".into(),
            Arc::from(&b"{\"a\":3}"[..]),
            index.parse_doc(&json!({"a": 3})).unwrap(),
            false,
            Some((seq, crate::index::PRIMARY_TERM)),
        );
        assert_eq!(stale.err().map(|e| e.status), Some(409));
        let (st, _) = call(&s, "POST", "/c/_update/1", r#"{"doc":{"b":1}}"#);
        assert_eq!(st, 200);
        assert_eq!(call(&s, "GET", "/c/_doc/1", "").1["_source"], json!({"a": 2, "b": 1}));
        // an upsert racing with a creation is a conflict too, not a silent overwrite: what was acknowledged is there
        for round in 0..20 {
            let gate = std::sync::Barrier::new(4);
            let upsert = |t: usize| {
                gate.wait();
                let body = format!(r#"{{"doc":{{"f{t}":1}},"doc_as_upsert":true}}"#);
                call(&s, "POST", &format!("/c/_update/new{round}"), &body).0
            };
            let upsert = &upsert;
            let done: Vec<u16> = rdb_common::thread::scope(|sc| {
                let all: Vec<_> = (0..4).map(|t| sc.spawn(move || upsert(t))).collect();
                all.into_iter().map(|h| h.join().unwrap()).collect()
            });
            assert!(done.iter().all(|s| matches!(s, 200 | 201 | 409)), "{done:?}");
            let doc = call(&s, "GET", &format!("/c/_doc/new{round}"), "").1;
            for (t, status) in done.iter().enumerate() {
                assert_eq!(doc["_source"][format!("f{t}")] == 1, *status != 409, "{done:?} {doc}");
            }
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn destructive_wildcards_and_window_limits() {
        let (s, dir) = server();
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("w1", 30));
        call(&s, "PUT", "/w2", r#"{"settings":{"index":{"max_result_window":20}}}"#);
        for expr in ["/*", "/_all", "/w*", "/w1,-w2"] {
            let (st, v) = call(&s, "DELETE", expr, "");
            assert_eq!(
                (st, &v["error"]["type"]),
                (400, &json!("illegal_argument_exception")),
                "{expr}"
            );
        }
        assert_eq!(call(&s, "HEAD", "/w1", "").0, 200);
        // the window of the strictest index applies, also below the default of 10000
        assert_eq!(call(&s, "POST", "/w1,w2/_search", r#"{"from":15,"size":10}"#).0, 400);
        assert_eq!(call(&s, "POST", "/w1/_search", r#"{"from":15,"size":10}"#).0, 200);
        // a scroll batch is bounded by the same setting and does not take `from`
        let (st, v) = call(&s, "POST", "/w1/_search?scroll=1m", r#"{"size":20000}"#);
        assert_eq!(st, 400);
        // the Elasticsearch shape: a failed query phase caused by an illegal argument
        assert_eq!(v["error"]["type"], json!("search_phase_execution_exception"));
        let cause = &v["error"]["root_cause"][0];
        assert_eq!(cause["type"], json!("illegal_argument_exception"));
        assert!(cause["reason"].as_str().unwrap().starts_with("Batch size is too large"));
        assert_eq!(
            call(&s, "POST", "/w1/_search?scroll=1m", r#"{"from":5,"size":5}"#).0,
            400
        );
        assert_eq!(call(&s, "DELETE", "/w1", "").0, 200);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn search_contexts_are_bounded() {
        let (s, dir) = server();
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("sc", 10));
        // keep-alive: must parse and stay under search.max_keep_alive
        for bad in ["2d", "25h", "soon", "0s"] {
            assert_eq!(
                call(&s, "POST", &format!("/sc/_search?scroll={bad}"), "").0,
                400,
                "{bad}"
            );
            assert_eq!(
                call(&s, "POST", &format!("/sc/_pit?keep_alive={bad}"), "").0,
                400,
                "{bad}"
            );
        }
        for _ in 0..util::MAX_OPEN_SCROLLS {
            assert_eq!(call(&s, "POST", "/sc/_search?scroll=1m", r#"{"size":1}"#).0, 200);
        }
        let (st, v) = call(&s, "POST", "/sc/_search?scroll=1m", r#"{"size":1}"#);
        assert_eq!(
            (st, &v["error"]["type"]),
            (429, &json!("too_many_scroll_contexts_exception"))
        );
        assert_eq!(call(&s, "DELETE", "/_search/scroll/_all", "").0, 200);
        assert_eq!(call(&s, "POST", "/sc/_search?scroll=1m", r#"{"size":1}"#).0, 200);
        // expired contexts are reaped without anyone touching them
        let (_, v) = call(&s, "POST", "/sc/_search?scroll=1ms", r#"{"size":1}"#);
        std::thread::sleep(std::time::Duration::from_millis(5));
        s.expire_contexts();
        let id = v["_scroll_id"].as_str().unwrap();
        assert_eq!(
            call(&s, "POST", "/_search/scroll", &json!({"scroll_id": id}).to_string()).0,
            404
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn count_and_search_take_the_url_query_string() {
        let (s, dir) = server();
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("cq", 5));
        // bulk_body: k = g{i % 7}, t = "word{i % 3} common"
        assert_eq!(call(&s, "GET", "/cq/_count?q=k:g1", "").1["count"], json!(1));
        assert_eq!(
            call(&s, "GET", "/cq/_search?q=k:g1", "").1["hits"]["total"]["value"],
            json!(1)
        );
        assert_eq!(call(&s, "GET", "/cq/_count?q=t:word0", "").1["count"], json!(2));
        assert_eq!(call(&s, "GET", "/cq/_count", "").1["count"], json!(5));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn stored_documents_cannot_inject_raw_json() {
        let (s, dir) = server();
        // a string that imitates the raw-source marker (its fixed, visible part) under a nested `_source` key
        let evil = r#"\u0001\u0002RAW\u0003}],\"evil\":1,\"a\":[{"#;
        let doc = format!(r#"{{"x":{{"_source":"{evil}"}}}}"#);
        assert_eq!(call(&s, "PUT", "/inj/_doc/1?refresh=true", &doc).0, 201);
        for (m, p, b) in [
            ("GET", "/inj/_doc/1", ""),
            ("POST", "/inj/_search", r#"{"_source":["x"]}"#),
        ] {
            let (st, v) = call(&s, m, p, b);
            assert_eq!(st, 200);
            let text = v.to_string();
            assert!(!v.to_string().contains("\"evil\":1"), "{text}");
            assert!(v.pointer("/evil").is_none() && v.pointer("/hits/evil").is_none());
        }
        let (_, v) = call(&s, "GET", "/inj/_doc/1", "");
        assert!(v["_source"]["x"]["_source"].as_str().unwrap().contains("evil"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn shard_limit_bounds_index_creation() {
        let (s, dir) = server();
        assert_eq!(
            call(&s, "PUT", "/big", r#"{"settings":{"number_of_shards":1001}}"#).0,
            400
        );
        assert_eq!(call(&s, "PUT", "/ok", r#"{"settings":{"number_of_shards":2}}"#).0, 200);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn scroll_pages_by_cursor_and_returns_every_hit_once() {
        let (s, dir) = server();
        // several segments, heavy ties on the sort key (7 distinct values over 500 documents)
        for part in 0..5 {
            let mut b = String::new();
            for i in part * 100..(part + 1) * 100 {
                b.push_str(&format!("{{\"index\":{{\"_index\":\"sc\",\"_id\":\"d{i}\"}}}}\n"));
                b.push_str(&format!(
                    "{{\"k\":\"g{}\",\"v\":{i},\"t\":\"common word{}\"}}\n",
                    i % 7,
                    i % 3
                ));
            }
            assert_eq!(call(&s, "POST", "/_bulk?refresh=true", &b).0, 200);
        }
        for body in [
            json!({"size": 37, "sort": [{"k.keyword": "asc"}]}),
            json!({"size": 37, "sort": [{"k.keyword": "desc"}, {"v": "asc"}]}),
            json!({"size": 37, "query": {"match": {"t": "common"}}}),
            json!({"size": 37, "sort": ["_doc"]}),
        ] {
            // the reference order: one request for everything
            let mut all = body.clone();
            all["size"] = json!(500);
            let (st, full) = call(&s, "POST", "/sc/_search", &all.to_string());
            assert_eq!(st, 200, "{full}");
            let want: Vec<String> = full["hits"]["hits"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| h["_id"].as_str().unwrap().to_string())
                .collect();
            assert_eq!(want.len(), 500);
            let (st, mut page) = call(&s, "POST", "/sc/_search?scroll=1m", &body.to_string());
            assert_eq!(st, 200, "{page}");
            let mut got: Vec<String> = Vec::new();
            loop {
                let hits = page["hits"]["hits"].as_array().unwrap();
                if hits.is_empty() {
                    break;
                }
                got.extend(hits.iter().map(|h| h["_id"].as_str().unwrap().to_string()));
                let id = page["_scroll_id"].as_str().unwrap().to_string();
                page = call(
                    &s,
                    "POST",
                    "/_search/scroll",
                    &json!({"scroll": "1m", "scroll_id": id}).to_string(),
                )
                .1;
            }
            assert_eq!(got, want, "{body}");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Arrays of values: every value is searchable, sorting takes the smallest (asc) or largest (desc) value,
    /// metrics see all values, bucket aggregations count a document once per bucket — as Elasticsearch does.
    #[test]
    fn multi_valued_fields_follow_elasticsearch_semantics() {
        let (s, dir) = server();
        let map =
            r#"{"mappings":{"properties":{"tags":{"type":"keyword"},"n":{"type":"long"},"f":{"type":"double"}}}}"#;
        assert_eq!(call(&s, "PUT", "/mv", map).0, 200);
        // two refreshes: two segments, each with multi-valued rows
        let first = concat!(
            r#"{"index":{"_index":"mv","_id":"1"}}"#,
            "\n",
            r#"{"tags":["b","a","b"],"n":[3,1,3],"f":[2.5,1.5]}"#,
            "\n",
            r#"{"index":{"_index":"mv","_id":"2"}}"#,
            "\n",
            r#"{"tags":["c"],"n":2,"f":0.5}"#,
            "\n",
        );
        let second = concat!(
            r#"{"index":{"_index":"mv","_id":"3"}}"#,
            "\n",
            r#"{"tags":["a","c","d"],"n":[10,5]}"#,
            "\n",
            r#"{"index":{"_index":"mv","_id":"4"}}"#,
            "\n",
            r#"{"tags":[],"n":[null]}"#,
            "\n",
        );
        for b in [first, second] {
            let (st, v) = call(&s, "POST", "/_bulk?refresh=true", b);
            assert_eq!((st, &v["errors"]), (200, &json!(false)), "{v}");
        }
        let ids = |body: J| -> Vec<String> {
            let (st, v) = call(&s, "POST", "/mv/_search", &body.to_string());
            assert_eq!(st, 200, "{v}");
            v["hits"]["hits"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| h["_id"].as_str().unwrap().to_string())
                .collect()
        };
        let set = |body: J| {
            let mut v = ids(body);
            v.sort();
            v.join(",")
        };
        let check = |stage: &str| {
            // queries: a document matches when any of its values does
            assert_eq!(set(json!({"query": {"term": {"tags": "a"}}})), "1,3", "{stage}");
            assert_eq!(set(json!({"query": {"term": {"tags": "b"}}})), "1", "{stage}");
            assert_eq!(set(json!({"query": {"terms": {"tags": ["d", "b"]}}})), "1,3", "{stage}");
            assert_eq!(set(json!({"query": {"prefix": {"tags": "c"}}})), "2,3", "{stage}");
            assert_eq!(set(json!({"query": {"range": {"tags": {"gte": "d"}}}})), "3", "{stage}");
            assert_eq!(set(json!({"query": {"term": {"n": 3}}})), "1", "{stage}");
            assert_eq!(set(json!({"query": {"terms": {"n": [5, 2]}}})), "2,3", "{stage}");
            assert_eq!(set(json!({"query": {"range": {"n": {"gte": 9}}}})), "3", "{stage}");
            assert_eq!(
                set(json!({"query": {"range": {"n": {"gte": 3, "lte": 4}}}})),
                "1",
                "{stage}"
            );
            assert_eq!(set(json!({"query": {"range": {"f": {"gt": 2.0}}}})), "1", "{stage}");
            assert_eq!(set(json!({"query": {"exists": {"field": "tags"}}})), "1,2,3", "{stage}");
            assert_eq!(
                set(json!({"query": {"bool": {"must_not": {"term": {"tags": "a"}}}}})),
                "2,4",
                "{stage}"
            );
            // a selective filter first, then a range over a double field (the path that reads the column directly)
            let q = json!({"query": {"bool": {"filter": [{"term": {"tags": "b"}}, {"range": {"f": {"gte": 2.0}}}]}}});
            assert_eq!(set(q), "1", "{stage}");
            // sort: ascending by the smallest value, descending by the largest; missing last
            assert_eq!(ids(json!({"sort": [{"n": "asc"}]})).join(","), "1,2,3,4", "{stage}");
            assert_eq!(ids(json!({"sort": [{"n": "desc"}]})).join(","), "3,1,2,4", "{stage}");
            assert_eq!(
                ids(json!({"sort": [{"tags": "asc"}, {"n": "asc"}]})).join(","),
                "1,3,2,4",
                "{stage}"
            );
            assert_eq!(
                ids(json!({"sort": [{"tags": "desc"}, {"n": "asc"}]})).join(","),
                "3,2,1,4",
                "{stage}"
            );
            assert_eq!(ids(json!({"sort": [{"f": "desc"}]})).join(","), "1,2,3,4", "{stage}");
            // search_after continues inside the order by the largest value
            let after = json!({"size": 2, "sort": [{"n": "desc"}], "search_after": [3]});
            assert_eq!(ids(after).join(","), "2,4", "{stage}");
            // aggregations
            let aggs = json!({"size": 0, "aggs": {
                "tags": {"terms": {"field": "tags", "order": {"_key": "asc"}}},
                "by_n": {"terms": {"field": "n", "order": {"_key": "asc"}}},
                "sum": {"sum": {"field": "n"}}, "cnt": {"value_count": {"field": "n"}},
                "min": {"min": {"field": "n"}}, "max": {"max": {"field": "n"}}, "avg": {"avg": {"field": "n"}},
                "tag_cnt": {"value_count": {"field": "tags"}},
                "card_n": {"cardinality": {"field": "n"}}, "card_tags": {"cardinality": {"field": "tags"}},
                "hist": {"histogram": {"field": "n", "interval": 5}},
                "ranges": {"range": {"field": "n", "ranges": [{"to": 3}, {"from": 3}]}},
                "none": {"missing": {"field": "tags"}},
                "per_tag": {"terms": {"field": "tags", "order": {"_key": "asc"}}, "aggs": {"s": {"sum": {"field": "n"}}}}
            }});
            let (st, v) = call(&s, "POST", "/mv/_search", &aggs.to_string());
            assert_eq!(st, 200, "{stage}: {v}");
            let a = &v["aggregations"];
            let buckets = |name: &str| -> Vec<(String, u64)> {
                a[name]["buckets"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|b| {
                        (
                            b["key"].to_string().trim_matches('"').to_string(),
                            b["doc_count"].as_u64().unwrap(),
                        )
                    })
                    .collect()
            };
            let pairs = |v: &[(&str, u64)]| v.iter().map(|(k, c)| (k.to_string(), *c)).collect::<Vec<_>>();
            assert_eq!(
                buckets("tags"),
                pairs(&[("a", 2), ("b", 1), ("c", 2), ("d", 1)]),
                "{stage}"
            );
            // a number repeated inside one document counts the document once
            assert_eq!(
                buckets("by_n"),
                pairs(&[("1", 1), ("2", 1), ("3", 1), ("5", 1), ("10", 1)]),
                "{stage}"
            );
            assert_eq!(a["sum"]["value"], json!(24.0), "{stage}");
            assert_eq!(a["cnt"]["value"], json!(6), "{stage}");
            assert_eq!(
                (&a["min"]["value"], &a["max"]["value"]),
                (&json!(1.0), &json!(10.0)),
                "{stage}"
            );
            assert_eq!(a["avg"]["value"], json!(4.0), "{stage}");
            assert_eq!(a["tag_cnt"]["value"], json!(6), "{stage}");
            assert_eq!(
                (&a["card_n"]["value"], &a["card_tags"]["value"]),
                (&json!(5), &json!(4)),
                "{stage}"
            );
            assert_eq!(
                buckets("hist"),
                pairs(&[("0.0", 2), ("5.0", 1), ("10.0", 1)]),
                "{stage}"
            );
            assert_eq!(buckets("ranges"), pairs(&[("*-3.0", 2), ("3.0-*", 2)]), "{stage}");
            assert_eq!(a["none"]["doc_count"], json!(1), "{stage}");
            // a sub-aggregation sees the whole document under each of its buckets
            let per: Vec<f64> = a["per_tag"]["buckets"]
                .as_array()
                .unwrap()
                .iter()
                .map(|b| b["s"]["value"].as_f64().unwrap())
                .collect();
            assert_eq!(per, vec![22.0, 7.0, 17.0, 15.0], "{stage}");
        };
        check("two segments");
        assert_eq!(call(&s, "POST", "/mv/_forcemerge?max_num_segments=1", "").0, 200);
        check("after merge");
        // replacing and deleting documents with arrays
        assert_eq!(
            call(&s, "PUT", "/mv/_doc/1?refresh=true", r#"{"tags":"z","n":7}"#).0,
            200
        );
        assert_eq!(set(json!({"query": {"term": {"tags": "a"}}})), "3");
        assert_eq!(set(json!({"query": {"term": {"n": 3}}})), "");
        assert_eq!(call(&s, "DELETE", "/mv/_doc/3?refresh=true", "").0, 200);
        assert_eq!(set(json!({"query": {"terms": {"tags": ["a", "c", "d"]}}})), "2");
        assert_eq!(call(&s, "POST", "/mv/_forcemerge?max_num_segments=1", "").0, 200);
        assert_eq!(set(json!({"query": {"match_all": {}}})), "1,2,4");
        // arrays of objects are flattened: each leaf field holds the values of all the objects;
        // arrays of strings in a text field are all searchable
        let doc = r#"{"items":[{"sku":"x1","qty":2},{"sku":"y2","qty":5},{"sku":"x1","qty":2}],"notes":["red apple","green pear"]}"#;
        assert_eq!(call(&s, "PUT", "/ord/_doc/1?refresh=true", doc).0, 201);
        assert_eq!(
            call(
                &s,
                "PUT",
                "/ord/_doc/2?refresh=true",
                r#"{"items":{"sku":"z3","qty":1},"notes":"plum"}"#
            )
            .0,
            201
        );
        let hits = |body: J| call(&s, "POST", "/ord/_search", &body.to_string()).1["hits"]["total"]["value"].clone();
        assert_eq!(hits(json!({"query": {"term": {"items.sku.keyword": "y2"}}})), json!(1));
        assert_eq!(hits(json!({"query": {"term": {"items.qty": 5}}})), json!(1));
        assert_eq!(
            hits(json!({"query": {"range": {"items.qty": {"gte": 1, "lte": 2}}}})),
            json!(2)
        );
        assert_eq!(hits(json!({"query": {"match": {"notes": "pear"}}})), json!(1));
        assert_eq!(hits(json!({"query": {"match": {"notes": "apple"}}})), json!(1));
        let (_, v) = call(
            &s,
            "POST",
            "/ord/_search",
            r#"{"size":0,"aggs":{"q":{"sum":{"field":"items.qty"}},"k":{"cardinality":{"field":"items.sku.keyword"}}}}"#,
        );
        // numbers keep repeats (2 + 5 + 2 + 1), keywords are a set
        assert_eq!(
            (&v["aggregations"]["q"]["value"], &v["aggregations"]["k"]["value"]),
            (&json!(10.0), &json!(3))
        );
        assert_eq!(
            call(&s, "GET", "/ord/_doc/1", "").1["_source"]["items"][1]["sku"],
            json!("y2")
        );
        // a document may hold several points
        call(
            &s,
            "PUT",
            "/geo",
            r#"{"mappings":{"properties":{"p":{"type":"geo_point"}}}}"#,
        );
        assert_eq!(
            call(
                &s,
                "PUT",
                "/geo/_doc/1",
                r#"{"p":[{"lat":1,"lon":2},{"lat":3,"lon":4}]}"#
            )
            .0,
            201
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn pattern_queries_and_date_math() {
        let (s, dir) = server();
        let map = r#"{"mappings":{"properties":{"title":{"type":"text"},"code":{"type":"keyword"},"n":{"type":"long"},"d":{"type":"date"}}}}"#;
        assert_eq!(call(&s, "PUT", "/pq", map).0, 200);
        let docs = [
            (
                1,
                r#"{"title":"quick brown fox","code":["AB-100","zz-9"],"n":1,"d":"2026-02-10T12:00:00Z"}"#,
            ),
            (
                2,
                r#"{"title":"quick brown foxes jump","code":"AB-200","n":2,"d":"2026-02-10T23:30:00Z"}"#,
            ),
            (
                3,
                r#"{"title":"the quickest brown dog","code":"ab-300","n":3,"d":"2026-02-11T00:00:00Z"}"#,
            ),
            (
                4,
                r#"{"title":"slow green turtle","code":"CD-100","n":4,"d":"2026-03-01T08:00:00Z"}"#,
            ),
        ];
        // two segments
        for half in docs.chunks(2) {
            let mut b = String::new();
            for (id, src) in half {
                b.push_str(&format!(
                    "{{\"index\":{{\"_index\":\"pq\",\"_id\":\"{id}\"}}}}\n{src}\n"
                ));
            }
            assert_eq!(call(&s, "POST", "/_bulk?refresh=true", &b).1["errors"], json!(false));
        }
        let ids = |q: J| -> String {
            let (st, v) = call(
                &s,
                "POST",
                "/pq/_search",
                &json!({"query": q, "sort": ["n"]}).to_string(),
            );
            assert_eq!(st, 200, "{v}");
            let ids: Vec<&str> = v["hits"]["hits"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| h["_id"].as_str().unwrap())
                .collect();
            ids.join(",")
        };
        let status = |q: J| call(&s, "POST", "/pq/_search", &json!({"query": q}).to_string()).0;
        // wildcard: keyword values (any value of an array), text terms
        assert_eq!(ids(json!({"wildcard": {"code": "AB-*"}})), "1,2");
        assert_eq!(
            ids(json!({"wildcard": {"code": {"value": "ab-?00", "case_insensitive": true}}})),
            "1,2,3"
        );
        assert_eq!(ids(json!({"wildcard": {"code": "*-100"}})), "1,4");
        assert_eq!(ids(json!({"wildcard": {"code": "zz*"}})), "1");
        assert_eq!(ids(json!({"wildcard": {"title": "qu*k"}})), "1,2");
        assert_eq!(ids(json!({"wildcard": {"title": {"wildcard": "f?x"}}})), "1");
        assert_eq!(ids(json!({"wildcard": {"missing_field": "*"}})), "");
        // regexp: Lucene syntax, anchored
        assert_eq!(ids(json!({"regexp": {"code": "AB-[12]00"}})), "1,2");
        assert_eq!(
            ids(json!({"regexp": {"code": {"value": "ab-.*", "case_insensitive": true}}})),
            "1,2,3"
        );
        assert_eq!(ids(json!({"regexp": {"code": "[A-Z]{2}-100"}})), "1,4");
        assert_eq!(ids(json!({"regexp": {"title": "quick(est)?"}})), "1,2,3");
        assert_eq!(ids(json!({"regexp": {"title": "fox"}})), "1");
        assert_eq!(status(json!({"regexp": {"code": "AB-("}})), 400);
        assert_eq!(status(json!({"regexp": {"code": "~AB"}})), 400);
        // patterns apply to text and keyword fields only
        assert_eq!(status(json!({"wildcard": {"n": "1*"}})), 400);
        // prefix, also ignoring case
        assert_eq!(ids(json!({"prefix": {"code": "AB"}})), "1,2");
        assert_eq!(
            ids(json!({"prefix": {"code": {"value": "ab", "case_insensitive": true}}})),
            "1,2,3"
        );
        assert_eq!(ids(json!({"prefix": {"title": "quick"}})), "1,2,3");
        // fuzzy: not analyzed; AUTO by default
        assert_eq!(ids(json!({"fuzzy": {"title": "quikc"}})), "1,2");
        assert_eq!(
            ids(json!({"fuzzy": {"title": {"value": "quikc", "transpositions": false}}})),
            ""
        );
        assert_eq!(ids(json!({"fuzzy": {"title": {"value": "fax", "fuzziness": 1}}})), "1");
        assert_eq!(ids(json!({"fuzzy": {"title": {"value": "fax", "fuzziness": 0}}})), "");
        assert_eq!(
            ids(json!({"fuzzy": {"code": {"value": "AB-101", "fuzziness": 1}}})),
            "1"
        );
        assert_eq!(
            ids(json!({"fuzzy": {"code": {"value": "AB-10", "fuzziness": 2, "prefix_length": 3}}})),
            "1,2"
        );
        assert_eq!(status(json!({"fuzzy": {"n": 1}})), 400);
        assert_eq!(
            status(json!({"fuzzy": {"title": {"value": "fox", "fuzziness": 3}}})),
            400
        );
        // an exact term outranks its fuzzy neighbours
        let (_, v) = call(
            &s,
            "POST",
            "/pq/_search",
            r#"{"query":{"fuzzy":{"title":{"value":"fox","fuzziness":2}}}}"#,
        );
        assert_eq!(v["hits"]["hits"][0]["_id"], json!("1"), "{v}");
        // match_phrase_prefix: a phrase whose last term is a prefix
        assert_eq!(ids(json!({"match_phrase_prefix": {"title": "quick brown f"}})), "1,2");
        assert_eq!(ids(json!({"match_phrase_prefix": {"title": "brown fo"}})), "1,2");
        assert_eq!(ids(json!({"match_phrase_prefix": {"title": "brown foxe"}})), "2");
        assert_eq!(ids(json!({"match_phrase_prefix": {"title": "qui"}})), "1,2,3");
        assert_eq!(ids(json!({"match_phrase_prefix": {"title": "brown quick"}})), "");
        assert_eq!(
            ids(json!({"match_phrase_prefix": {"title": {"query": "quick fo", "slop": 1}}})),
            "1,2"
        );
        assert_eq!(
            ids(json!({"match_phrase_prefix": {"title": {"query": "brown f", "max_expansions": 1}}})),
            "1"
        );
        let hl =
            json!({"query": {"match_phrase_prefix": {"title": "brown fo"}}, "highlight": {"fields": {"title": {}}}});
        let (_, v) = call(&s, "POST", "/pq/_search", &hl.to_string());
        assert!(
            v["hits"]["hits"][0]["highlight"]["title"][0]
                .as_str()
                .unwrap()
                .contains("<em>"),
            "{v}"
        );
        // dates: incomplete dates round by what is missing, down for gte/lt and up for gt/lte
        assert_eq!(
            ids(json!({"range": {"d": {"gte": "2026-02-10", "lte": "2026-02-10"}}})),
            "1,2"
        );
        assert_eq!(ids(json!({"range": {"d": {"gt": "2026-02-10"}}})), "3,4");
        assert_eq!(ids(json!({"range": {"d": {"lt": "2026-02-11"}}})), "1,2");
        assert_eq!(
            ids(json!({"range": {"d": {"gte": "2026-02", "lte": "2026-02||/M"}}})),
            "1,2,3"
        );
        // date math on an explicit anchor
        assert_eq!(
            ids(json!({"range": {"d": {"gte": "2026-02-10||+1d/d", "lt": "2026-02-10||+1M/M"}}})),
            "3"
        );
        assert_eq!(ids(json!({"range": {"d": {"lte": "2026-03-01||-1d/M"}}})), "1,2,3");
        // a time zone moves the day: 23:30Z on the 10th is already the 11th at +03:00
        assert_eq!(
            ids(json!({"range": {"d": {"gte": "2026-02-11", "lte": "2026-02-11", "time_zone": "+03:00"}}})),
            "2,3"
        );
        // named zones: Berlin is UTC+1 in February, so 23:30Z on the 10th is 00:30 local on the 11th
        assert_eq!(
            ids(json!({"range": {"d": {"gte": "2026-02-11", "lte": "2026-02-11", "time_zone": "Europe/Berlin"}}})),
            "2,3"
        );
        assert_eq!(
            status(json!({"range": {"d": {"gte": "2026-02-11", "time_zone": "Mars/Olympus"}}})),
            400
        );
        // formats
        assert_eq!(
            ids(json!({"range": {"d": {"gte": "11/02/2026", "format": "dd/MM/yyyy"}}})),
            "3,4"
        );
        assert_eq!(
            ids(json!({"range": {"d": {"gte": 1770768000, "format": "epoch_second"}}})),
            "3,4"
        );
        assert_eq!(status(json!({"range": {"d": {"gte": "11/02/2026"}}})), 400);
        // now: everything indexed lies in the past of a far future and in the future of a far past
        assert_eq!(ids(json!({"range": {"d": {"lte": "now+100y"}}})), "1,2,3,4");
        assert_eq!(
            ids(json!({"range": {"d": {"gte": "now-1000y/y", "lt": "now-500y"}}})),
            ""
        );
        assert_eq!(status(json!({"range": {"d": {"gte": "now-1q"}}})), 400);
        // a request relative to now is never answered from the request cache
        let q = r#"{"size":0,"query":{"range":{"d":{"lte":"now"}}}}"#;
        // (the tests beside this one have the same cache)
        let uuid = s.cat().indices["pq"].uuid.clone();
        let entries = || search::REQ_CACHE.lock().unwrap().of(&uuid);
        let before = entries();
        call(&s, "POST", "/pq/_search?request_cache=true", q);
        assert_eq!(entries(), before, "entries were added to the request cache");
        call(
            &s,
            "POST",
            "/pq/_search?request_cache=true",
            &q.replace("now", "2100-01-01"),
        );
        assert!(entries() > before, "one of a fixed date is kept");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn query_string_and_simple_query_string() {
        let (s, dir) = server();
        let map = r#"{"mappings":{"properties":{"title":{"type":"text"},"body":{"type":"text"},"tag":{"type":"keyword"},"n":{"type":"long"},"d":{"type":"date"},"ok":{"type":"boolean"}}}}"#;
        assert_eq!(call(&s, "PUT", "/qs", map).0, 200);
        let docs = [
            (
                1,
                r#"{"title":"quick brown fox","body":"jumps over the lazy dog","tag":"News-1","n":5,"d":"2026-02-10","ok":true}"#,
            ),
            (
                2,
                r#"{"title":"quick red fox","body":"sleeps all day","tag":"blog","n":10,"d":"2026-03-01","ok":false}"#,
            ),
            (
                3,
                r#"{"title":"slow brown bear","body":"quick to anger","tag":"News-2","n":20,"d":"2026-03-15"}"#,
            ),
            (
                4,
                r#"{"title":"lazy turtle","body":"nothing here","tag":"misc","n":42}"#,
            ),
        ];
        for half in docs.chunks(2) {
            let mut b = String::new();
            for (id, src) in half {
                b.push_str(&format!(
                    "{{\"index\":{{\"_index\":\"qs\",\"_id\":\"{id}\"}}}}\n{src}\n"
                ));
            }
            assert_eq!(call(&s, "POST", "/_bulk?refresh=true", &b).1["errors"], json!(false));
        }
        let run = |q: J| -> (u16, String) {
            let (st, v) = call(
                &s,
                "POST",
                "/qs/_search",
                &json!({"query": q, "sort": ["n"]}).to_string(),
            );
            let ids: Vec<&str> = v["hits"]["hits"]
                .as_array()
                .map(|a| a.iter().map(|h| h["_id"].as_str().unwrap()).collect())
                .unwrap_or_default();
            (st, ids.join(","))
        };
        let qs = |query: &str| -> String {
            let (st, ids) = run(json!({"query_string": {"query": query}}));
            assert_eq!(st, 200, "{query}");
            ids
        };
        let qsp = |p: J| -> String {
            let (st, ids) = run(json!({ "query_string": p }));
            assert_eq!(st, 200, "{p}");
            ids
        };
        // words over all fields; operators
        assert_eq!(qs("quick"), "1,2,3");
        assert_eq!(qs("quick brown"), "1,2,3");
        assert_eq!(qs("quick AND brown"), "1,3");
        assert_eq!(qs("title:quick AND title:brown"), "1");
        assert_eq!(qs("title:(quick OR bear)"), "1,2,3");
        assert_eq!(qs("title:quick -title:red"), "1");
        assert_eq!(qs("title:quick NOT title:red"), "1");
        assert_eq!(qs("NOT title:quick"), "3,4");
        assert_eq!(qs("+title:fox +body:sleeps"), "2");
        assert_eq!(qs("(title:bear OR title:turtle) AND n:>=42"), "4");
        assert_eq!(qsp(json!({"query": "quick brown", "default_operator": "AND"})), "1");
        assert_eq!(
            qsp(json!({"query": "quick brown", "default_field": "title", "default_operator": "and"})),
            "1"
        );
        assert_eq!(qsp(json!({"query": "quick", "fields": ["body"]})), "3");
        assert_eq!(qsp(json!({"query": "quick", "fields": ["tit*", "body^2"]})), "1,2,3");
        // phrases, slop
        assert_eq!(qs(r#""quick brown""#), "1");
        assert_eq!(qs(r#"title:"quick fox""#), "");
        assert_eq!(qs(r#"title:"quick fox"~1"#), "1,2");
        assert_eq!(
            qsp(json!({"query": "quick fox", "default_field": "title", "type": "phrase", "phrase_slop": 1})),
            "1,2"
        );
        // keywords are exact, text patterns are lower-cased like the indexed terms
        assert_eq!(qs("tag:News-1"), "1");
        assert_eq!(qs("tag:news-1"), "");
        assert_eq!(qs("tag:News*"), "1,3");
        assert_eq!(qs("title:QUI*"), "1,2");
        assert_eq!(qs("title:qu?ck"), "1,2");
        assert_eq!(qs("tag:/News-[12]/"), "1,3");
        assert_eq!(qs("title:quikc~"), "1,2");
        assert_eq!(qs("title:quikc~0"), "");
        // numbers, dates, booleans; ranges
        assert_eq!(qs("n:10"), "2");
        assert_eq!(qs("n:[5 TO 10]"), "1,2");
        assert_eq!(qs("n:{5 TO 20}"), "2");
        assert_eq!(qs("n:[20 TO *]"), "3,4");
        assert_eq!(qs("n:<10"), "1");
        assert_eq!(qs("d:[2026-03-01 TO 2026-03-31]"), "2,3");
        assert_eq!(qs("d:>2026-02-10"), "2,3");
        assert_eq!(qs("ok:true"), "1");
        assert_eq!(qs("tag:[blog TO misc]"), "2,4");
        // existence, match all
        assert_eq!(qs("_exists_:d"), "1,2,3");
        assert_eq!(qs("ok:*"), "1,2");
        assert_eq!(qs("*"), "1,2,3,4");
        assert_eq!(qs("*:*"), "1,2,3,4");
        assert_eq!(qs("NOT _exists_:d"), "4");
        // a word over all fields skips the fields it cannot be a value of; a number also matches numbers
        assert_eq!(qs("42"), "4");
        assert_eq!(qs("unknown_field:x"), "");
        // lenient defaults to true when the default field is `*`; an explicit default field is strict
        assert_eq!(qs("n:abc"), "");
        assert_eq!(
            run(json!({"query_string": {"query": "n:abc", "default_field": "title"}})).0,
            400
        );
        assert_eq!(qsp(json!({"query": "n:abc OR title:bear", "lenient": true})), "3");
        // boosts change the order, not the set
        let (_, v) = call(
            &s,
            "POST",
            "/qs/_search",
            r#"{"query":{"query_string":{"query":"title:bear^5 OR title:quick"}}}"#,
        );
        assert_eq!(v["hits"]["hits"][0]["_id"], json!("3"), "{v}");
        let (_, v) = call(
            &s,
            "POST",
            "/qs/_search",
            r#"{"query":{"query_string":{"query":"quick","fields":["title","body^10"]}}}"#,
        );
        assert_eq!(v["hits"]["hits"][0]["_id"], json!("3"), "{v}");
        // minimum_should_match on the top level
        assert_eq!(
            qsp(json!({"query": "title:quick title:brown title:fox", "minimum_should_match": 3})),
            "1"
        );
        // syntax errors are 400 with the Elasticsearch shape
        for bad in ["title:(quick", "\"open", "n:[1 TO", "AND", "title:quick^x"] {
            let (st, v) = call(
                &s,
                "POST",
                "/qs/_search",
                &json!({"query": {"query_string": {"query": bad}}}).to_string(),
            );
            assert_eq!(st, 400, "{bad}");
            assert!(v.to_string().contains("Failed to parse query"), "{bad}: {v}");
        }
        assert_eq!(
            run(json!({"query_string": {"query": "a", "fields": ["title"], "default_field": "body"}})).0,
            400
        );
        assert_eq!(
            run(json!({"query_string": {"query": "*ick", "allow_leading_wildcard": false}})).0,
            400
        );
        assert_eq!(run(json!({"query_string": {}})).0, 400);
        // highlighting sees through the query string
        let hl = json!({"query": {"query_string": {"query": "title:fox"}}, "highlight": {"fields": {"title": {}}}});
        let (_, v) = call(&s, "POST", "/qs/_search", &hl.to_string());
        assert!(
            v["hits"]["hits"][0]["highlight"]["title"][0]
                .as_str()
                .unwrap()
                .contains("<em>fox</em>"),
            "{v}"
        );
        // URL form
        assert_eq!(
            call(&s, "GET", "/qs/_search?q=title:bear", "").1["hits"]["total"]["value"],
            json!(1)
        );
        assert_eq!(
            call(&s, "GET", "/qs/_count?q=quick brown&default_operator=AND", "").1["count"],
            json!(1)
        );
        assert_eq!(call(&s, "GET", "/qs/_count?q=brown&df=title", "").1["count"], json!(2));
        assert_eq!(call(&s, "GET", "/qs/_search?q=title:(", "").0, 400);

        // simple_query_string: same leaves, its own operators, never a syntax error
        let sq = |query: &str, extra: J| -> String {
            let mut p = json!({"query": query});
            for (k, v) in extra.as_object().into_iter().flatten() {
                p[k] = v.clone();
            }
            let (st, ids) = run(json!({ "simple_query_string": p }));
            assert_eq!(st, 200, "{query}");
            ids
        };
        let title = json!({"fields": ["title"]});
        assert_eq!(sq("quick brown", title.clone()), "1,2,3");
        assert_eq!(sq("quick + brown", title.clone()), "1");
        assert_eq!(
            sq("quick brown", json!({"fields": ["title"], "default_operator": "and"})),
            "1"
        );
        assert_eq!(sq("bear | turtle", title.clone()), "3,4");
        assert_eq!(
            sq("quick -red", json!({"fields": ["title"], "default_operator": "and"})),
            "1"
        );
        assert_eq!(sq("\"quick fox\"~1", title.clone()), "1,2");
        assert_eq!(sq("\"quick brown\"", title.clone()), "1");
        assert_eq!(sq("qui*", title.clone()), "1,2");
        assert_eq!(sq("quikc~1", title.clone()), "1,2");
        assert_eq!(sq("(bear | turtle) + lazy", title.clone()), "4");
        assert_eq!(sq("quick", json!({})), "1,2,3");
        assert_eq!(sq("\"open (", title.clone()), "");
        assert_eq!(sq("fox (", title), "1,2");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn optimistic_concurrency_and_versions_in_hits() {
        let (s, dir) = server();
        let (_, v) = call(&s, "PUT", "/occ/_doc/1?refresh=true", r#"{"a":1}"#);
        let (seq, term) = (v["_seq_no"].as_u64().unwrap(), v["_primary_term"].as_u64().unwrap());
        // the hit carries what a conditional write needs
        let (_, h) = call(
            &s,
            "POST",
            "/occ/_search",
            r#"{"seq_no_primary_term":true,"version":true}"#,
        );
        let hit = &h["hits"]["hits"][0];
        assert_eq!(
            (&hit["_seq_no"], &hit["_primary_term"], &hit["_version"]),
            (&json!(seq), &json!(term), &json!(1))
        );
        assert!(call(&s, "POST", "/occ/_search", "").1["hits"]["hits"][0]
            .get("_seq_no")
            .is_none());
        // a write conditioned on the current sequence number goes through once
        let cond = format!("if_seq_no={seq}&if_primary_term={term}");
        assert_eq!(call(&s, "PUT", &format!("/occ/_doc/1?{cond}"), r#"{"a":2}"#).0, 200);
        let (st, e) = call(&s, "PUT", &format!("/occ/_doc/1?{cond}"), r#"{"a":3}"#);
        assert_eq!(
            (st, &e["error"]["type"]),
            (409, &json!("version_conflict_engine_exception"))
        );
        assert_eq!(call(&s, "DELETE", &format!("/occ/_doc/1?{cond}"), "").0, 409);
        assert_eq!(call(&s, "GET", "/occ/_doc/1", "").1["_source"], json!({"a": 2}));
        // both parameters or neither
        assert_eq!(call(&s, "PUT", "/occ/_doc/1?if_seq_no=1", r#"{"a":3}"#).0, 400);
        // the same in bulk, per item
        let cur = call(&s, "GET", "/occ/_doc/1", "").1["_seq_no"].as_u64().unwrap();
        let bulk = format!(
            "{{\"index\":{{\"_index\":\"occ\",\"_id\":\"1\",\"if_seq_no\":{seq},\"if_primary_term\":1}}}}\n{{\"a\":9}}\n{{\"delete\":{{\"_index\":\"occ\",\"_id\":\"1\",\"if_seq_no\":{cur},\"if_primary_term\":1}}}}\n"
        );
        let (_, v) = call(&s, "POST", "/_bulk", &bulk);
        assert_eq!(
            (&v["items"][0]["index"]["status"], &v["items"][1]["delete"]["status"]),
            (&json!(409), &json!(200))
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn by_query_operations() {
        let (s, dir) = server();
        call(&s, "POST", "/_bulk?refresh=true", &bulk_body("src", 50));
        let count = |index: &str, q: &str| call(&s, "GET", &format!("/{index}/_count?q={q}"), "").1["count"].clone();
        // bulk_body: k = g{i % 7}, v = i + 0.25, t = "word{i % 3} common"
        assert_eq!(count("src", "k:g1"), json!(7));

        // delete by query, in small batches
        let (st, v) = call(
            &s,
            "POST",
            "/src/_delete_by_query?refresh=true&scroll_size=3",
            r#"{"query":{"term":{"k.keyword":"g1"}}}"#,
        );
        assert_eq!(st, 200, "{v}");
        assert_eq!(
            (&v["total"], &v["deleted"], &v["batches"], &v["version_conflicts"]),
            (&json!(7), &json!(7), &json!(3), &json!(0))
        );
        assert_eq!(v["failures"], json!([]));
        assert_eq!((count("src", "k:g1"), count("src", "*")), (json!(0), json!(43)));
        // max_docs, and the URL query form
        let (_, v) = call(&s, "POST", "/src/_delete_by_query?refresh=true&max_docs=2&q=k:g2", "");
        assert_eq!((&v["total"], &v["deleted"]), (&json!(2), &json!(2)));
        assert_eq!(count("src", "k:g2"), json!(5));
        assert_eq!(call(&s, "POST", "/src/_delete_by_query", "{}").0, 400);
        assert_eq!(
            call(
                &s,
                "POST",
                "/src/_delete_by_query?conflicts=maybe",
                r#"{"query":{"match_all":{}}}"#
            )
            .0,
            400
        );
        assert_eq!(
            call(&s, "POST", "/nope/_delete_by_query", r#"{"query":{"match_all":{}}}"#).0,
            404
        );

        // reindex: a filtered copy with a subset of fields
        let body = r#"{"source":{"index":"src","query":{"term":{"k.keyword":"g3"}},"_source":["k","v"],"size":4},"dest":{"index":"dst"}}"#;
        let (st, v) = call(&s, "POST", "/_reindex?refresh=true", body);
        assert_eq!(st, 200, "{v}");
        assert_eq!(
            (&v["total"], &v["created"], &v["updated"], &v["batches"]),
            (&json!(7), &json!(7), &json!(0), &json!(2))
        );
        assert_eq!(count("dst", "*"), json!(7));
        let (_, d) = call(&s, "GET", "/dst/_doc/d3", "");
        assert_eq!(d["_source"], json!({"k": "g3", "v": 3.25}));
        // again: the documents exist — updated by default, conflicts with op_type create
        let (_, v) = call(&s, "POST", "/_reindex?refresh=true", body);
        assert_eq!((&v["created"], &v["updated"]), (&json!(0), &json!(7)));
        let create = r#"{"source":{"index":"src","query":{"term":{"k.keyword":"g3"}}},"dest":{"index":"dst","op_type":"create"}}"#;
        let (st, v) = call(&s, "POST", "/_reindex", create);
        assert_eq!(st, 409, "{v}");
        assert!(v["version_conflicts"].as_u64().unwrap() >= 1 && !v["failures"].as_array().unwrap().is_empty());
        let proceed = r#"{"conflicts":"proceed","source":{"index":"src","query":{"terms":{"k.keyword":["g3","g4"]}}},"dest":{"index":"dst","op_type":"create"}}"#;
        let (st, v) = call(&s, "POST", "/_reindex?refresh=true", proceed);
        assert_eq!(
            (st, &v["version_conflicts"], &v["created"]),
            (200, &json!(7), &json!(7))
        );
        assert_eq!(count("dst", "*"), json!(14));
        for bad in [
            r#"{"source":{"index":"src"},"dest":{"index":"src"}}"#,
            r#"{"source":{"index":"src"}}"#,
            r#"{"source":{"index":"src","remote":{"host":"http://x"}},"dest":{"index":"y"}}"#,
            r#"{"source":{"index":"src"},"dest":{"index":"y"},"script":{"source":"ctx._source.a ="}}"#,
        ] {
            assert_eq!(call(&s, "POST", "/_reindex", bad).0, 400, "{bad}");
        }

        // update by query re-indexes documents in place: a field added to the mapping becomes searchable
        call(
            &s,
            "PUT",
            "/dst/_mapping",
            r#"{"properties":{"k":{"type":"text","fields":{"raw":{"type":"keyword"}}}}}"#,
        );
        let (st, v) = call(
            &s,
            "POST",
            "/dst/_update_by_query?refresh=true",
            r#"{"query":{"match":{"k":"g3"}}}"#,
        );
        assert_eq!(st, 200, "{v}");
        assert_eq!(
            (&v["total"], &v["updated"], &v["version_conflicts"]),
            (&json!(7), &json!(7), &json!(0))
        );
        assert_eq!(call(&s, "GET", "/dst/_doc/d3", "").1["_version"], json!(3));
        let found = call(&s, "POST", "/dst/_count", r#"{"query":{"term":{"k.raw":"g3"}}}"#).1;
        assert_eq!(found["count"], 7, "{found}");
        assert_eq!(
            call(
                &s,
                "POST",
                "/dst/_update_by_query",
                r#"{"script":{"source":"ctx._source.a++"}}"#
            )
            .0,
            400
        );

        // a document changed after the snapshot was taken is a version conflict
        let index = s.cat().indices.get("dst").cloned().unwrap();
        let before = index.get_doc("d4", None, true).unwrap().unwrap().1;
        call(&s, "PUT", "/dst/_doc/d4", r#"{"k":"g4","v":0}"#);
        let stale = format!(
            "{{\"delete\":{{\"_index\":\"dst\",\"_id\":\"d4\",\"if_seq_no\":{before},\"if_primary_term\":1}}}}\n"
        );
        assert_eq!(
            call(&s, "POST", "/_bulk", &stale).1["items"][0]["delete"]["status"],
            json!(409)
        );
        // (the search still sees the document as it was: nobody has refreshed)
        call(&s, "PUT", "/dst/_settings", r#"{"index":{"refresh_interval":"-1"}}"#);
        call(&s, "POST", "/dst/_refresh", "");
        call(&s, "PUT", "/dst/_doc/d4", r#"{"k":"g4","v":1}"#);
        for what in ["_update_by_query", "_delete_by_query"] {
            let (st, v) = call(
                &s,
                "POST",
                &format!("/dst/{what}"),
                r#"{"query":{"ids":{"values":["d4"]}}}"#,
            );
            assert_eq!((st, &v["version_conflicts"]), (409, &json!(1)), "{what}: {v}");
        }
        assert_eq!(call(&s, "GET", "/dst/_doc/d4", "").1["_source"]["v"], 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn index_templates_shape_new_indices() {
        let (s, dir) = server();
        let put = |path: &str, body: J| call(&s, "PUT", path, &body.to_string());
        assert_eq!(put("/_component_template/base", json!({"template": {"settings": {"number_of_shards": 2}, "mappings": {"properties": {"ts": {"type": "date"}}}}})).0, 200);
        let tpl = json!({"index_patterns": ["logs-*"], "priority": 5, "composed_of": ["base"],
                         "template": {"mappings": {"properties": {"level": {"type": "keyword"}}}, "aliases": {"logs": {}}}});
        assert_eq!(put("/_index_template/logs", tpl).0, 200);
        assert_eq!(call(&s, "HEAD", "/_index_template/logs", "").0, 200);
        assert_eq!(call(&s, "HEAD", "/_index_template/nope", "").0, 404);
        assert_eq!(
            call(&s, "GET", "/_index_template/logs", "").1["index_templates"][0]["index_template"]["priority"],
            json!(5)
        );
        assert_eq!(
            call(&s, "GET", "/_component_template", "").1["component_templates"][0]["name"],
            json!("base")
        );
        assert_eq!(call(&s, "GET", "/_index_template/nope", "").0, 404);
        // an explicit create: the request overrides and extends the template
        assert_eq!(
            put(
                "/logs-2026",
                json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {"msg": {"type": "text"}}}})
            )
            .0,
            200
        );
        let (_, m) = call(&s, "GET", "/logs-2026/_mapping", "");
        let props = &m["logs-2026"]["mappings"]["properties"];
        assert_eq!(
            (&props["ts"]["type"], &props["level"]["type"], &props["msg"]["type"]),
            (&json!("date"), &json!("keyword"), &json!("text"))
        );
        let (_, st) = call(&s, "GET", "/logs-2026/_settings", "");
        assert_eq!(st["logs-2026"]["settings"]["index"]["number_of_shards"], json!("1"));
        // a write to a missing index creates it from the template
        assert_eq!(
            call(
                &s,
                "PUT",
                "/logs-auto/_doc/1?refresh=true",
                r#"{"level":"warn","ts":"2026-01-01"}"#
            )
            .0,
            201
        );
        let (_, st) = call(&s, "GET", "/logs-auto/_settings", "");
        assert_eq!(st["logs-auto"]["settings"]["index"]["number_of_shards"], json!("2"));
        // `level` is a keyword by the template, not text + keyword by dynamic mapping
        assert_eq!(
            call(&s, "GET", "/logs-auto/_count?q=level:warn", "").1["count"],
            json!(1)
        );
        let (_, m) = call(&s, "GET", "/logs-auto/_mapping", "");
        assert_eq!(
            m["logs-auto"]["mappings"]["properties"]["level"]["type"],
            json!("keyword")
        );
        // the alias of the template covers both indices
        assert_eq!(call(&s, "GET", "/logs/_count", "").1["count"], json!(1));
        assert!(call(&s, "GET", "/_alias/logs", "").1.get("logs-2026").is_some());
        // an index no template matches is untouched
        assert_eq!(put("/other", json!({})).0, 200);
        assert_eq!(
            call(&s, "GET", "/other/_settings", "").1["other"]["settings"]["index"]["number_of_shards"],
            json!("1")
        );
        // simulate, conflicts, removal
        let (_, sim) = call(&s, "POST", "/_index_template/_simulate_index/logs-x", "");
        assert_eq!(sim["template"]["settings"]["index"]["number_of_shards"], json!("2"));
        assert_eq!(
            put(
                "/_index_template/clash",
                json!({"index_patterns": ["logs-2*"], "priority": 5})
            )
            .0,
            400
        );
        assert_eq!(call(&s, "DELETE", "/_component_template/base", "").0, 400);
        assert_eq!(
            call(
                &s,
                "PUT",
                "/_index_template/logs?create",
                r#"{"index_patterns":["z*"]}"#
            )
            .0,
            400
        );
        assert_eq!(call(&s, "DELETE", "/_index_template/logs", "").0, 200);
        assert_eq!(call(&s, "DELETE", "/_index_template/logs", "").0, 404);
        assert_eq!(call(&s, "DELETE", "/_component_template/base", "").0, 200);
        // legacy templates
        assert_eq!(
            put(
                "/_template/old",
                json!({"index_patterns": ["m-*"], "settings": {"number_of_shards": 3}})
            )
            .0,
            200
        );
        assert_eq!(
            call(&s, "GET", "/_template/old", "").1["old"]["index_patterns"],
            json!(["m-*"])
        );
        assert_eq!(call(&s, "GET", "/_template/none", "").0, 404);
        put("/m-1", json!({}));
        assert_eq!(
            call(&s, "GET", "/m-1/_settings", "").1["m-1"]["settings"]["index"]["number_of_shards"],
            json!("3")
        );
        // templates survive a restart
        s.save_catalog().unwrap();
        assert!(s
            .storage
            .read_all("catalog.json")
            .unwrap()
            .windows(5)
            .any(|w| w == b"\"old\""));
        let again = crate::oracle::server_on(s.storage.clone());
        again.load_catalog().unwrap();
        let of = |s: &Server, path: &str| call(s, "GET", path, "").1;
        assert!(of(&again, "/_template")["old"].is_object());
        for path in ["/_template", "/_index_template", "/_component_template"] {
            assert_eq!(of(&again, path), of(&s, path), "{path}");
        }
        drop(again);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn aggregation_gaps_follow_elasticsearch() {
        let (s, dir) = server();
        let map = r#"{"settings":{"number_of_shards":1},"mappings":{"properties":{"k":{"type":"keyword"},
            "tags":{"type":"keyword"},"n":{"type":"integer"},"ns":{"type":"integer"},
            "d":{"type":"date","format":"yyyy/MM/dd"}}}}"#;
        assert_eq!(call(&s, "PUT", "/g", map).0, 200);
        let docs = [
            r#"{"k":"a","tags":["x","y"],"n":1,"ns":[1,7],"d":"2023/01/10"}"#,
            r#"{"k":"a","tags":"x","n":6,"ns":[12],"d":"2023/02/10"}"#,
            r#"{"k":"b","tags":["y","z"],"n":11,"d":"2023/02/20"}"#,
            r#"{"tags":"z","n":12,"ns":[3,4],"d":"2023/04/01"}"#,
            r#"{"k":"c","n":22}"#,
        ];
        let mut body = String::new();
        for (i, d) in docs.iter().enumerate() {
            body.push_str(&format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{d}\n"));
        }
        assert_eq!(call(&s, "POST", "/g/_bulk?refresh=true", &body).0, 200);
        let agg = |spec: J| {
            let (status, v) = call(
                &s,
                "POST",
                "/g/_search",
                &json!({"size": 0, "aggs": {"x": spec}}).to_string(),
            );
            assert_eq!(status, 200, "{v}");
            v["aggregations"]["x"].clone()
        };
        let counts = |v: &J| -> Vec<(String, u64)> {
            v["buckets"]
                .as_array()
                .unwrap()
                .iter()
                .map(|b| (b["key"].to_string(), b["doc_count"].as_u64().unwrap()))
                .collect()
        };
        // a composite source over an array: a bucket per value
        let v = agg(json!({"composite": {"sources": [{"t": {"terms": {"field": "tags"}}}]}}));
        let got: Vec<u64> = v["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b["doc_count"].as_u64().unwrap())
            .collect();
        assert_eq!(got, vec![2, 2, 2]);
        // multi_terms: every combination, `missing`, and the documents of the buckets cut off
        let v = agg(json!({"multi_terms": {"size": 2, "terms": [{"field": "k", "missing": "-"}, {"field": "tags"}]}}));
        assert_eq!(v["buckets"][0]["key"], json!(["a", "x"]));
        assert_eq!(v["buckets"][0]["doc_count"], json!(2));
        assert_eq!(v["sum_other_doc_count"], json!(3));
        // min_doc_count 0: terms of the index without a document in the query
        let (_, v) = call(
            &s,
            "POST",
            "/g/_search",
            r#"{"size":0,"query":{"term":{"k":"c"}},"aggs":{"x":{"terms":{"field":"k","min_doc_count":0}}}}"#,
        );
        assert_eq!(
            counts(&v["aggregations"]["x"]),
            vec![
                ("\"c\"".to_string(), 1),
                ("\"a\"".to_string(), 0),
                ("\"b\"".to_string(), 0)
            ]
        );
        // buckets below min_doc_count are not "other" documents
        let v = agg(json!({"terms": {"field": "k", "min_doc_count": 2}}));
        assert_eq!((counts(&v).len(), &v["sum_other_doc_count"]), (1, &json!(0)));
        // cardinality counts the `missing` value; the `missing` aggregation with one is empty
        assert_eq!(
            agg(json!({"cardinality": {"field": "k", "missing": "zz"}}))["value"],
            json!(4)
        );
        assert_eq!(
            agg(json!({"cardinality": {"field": "k", "missing": "a"}}))["value"],
            json!(3)
        );
        assert_eq!(
            agg(json!({"missing": {"field": "k", "missing": "q"}}))["doc_count"],
            json!(0)
        );
        // histogram: order, and hard bounds on a plain field (by bucket)
        let v = agg(json!({"histogram": {"field": "n", "interval": 10, "order": {"_count": "desc"}}}));
        assert_eq!(
            counts(&v),
            vec![("0.0".into(), 2), ("10.0".into(), 2), ("20.0".into(), 1)]
        );
        let v = agg(json!({"histogram": {"field": "n", "interval": 10, "hard_bounds": {"min": 10, "max": 15}}}));
        assert_eq!(counts(&v), vec![("10.0".into(), 2)]);
        // dates are printed by the format of the field, or of the aggregation
        let v = agg(json!({"date_histogram": {"field": "d", "calendar_interval": "month", "min_doc_count": 1}}));
        assert_eq!(v["buckets"][0]["key_as_string"], json!("2023/01/01"));
        let v = agg(json!({"date_range": {"field": "d", "ranges": [{"from": "2023/02/01"}]}}));
        assert_eq!(v["buckets"][0]["key"], json!("2023/02/01-*"));
        assert_eq!(v["buckets"][0]["doc_count"], json!(3));
        assert_eq!(
            agg(json!({"max": {"field": "d", "format": "yyyy-MM"}}))["value_as_string"],
            json!("2023-04")
        );
        // top_hits: the best score, doc values, the largest value of an array in a descending sort
        let v =
            agg(json!({"top_hits": {"size": 1, "_source": false, "docvalue_fields": ["n"], "sort": [{"ns": "desc"}]}}));
        assert_eq!(v["hits"]["hits"][0]["_id"], json!("1"));
        assert_eq!(v["hits"]["hits"][0]["fields"]["n"], json!([6]));
        assert_eq!(v["hits"]["max_score"], J::Null);
        assert_eq!(agg(json!({"top_hits": {"size": 1}}))["hits"]["max_score"], json!(1.0));
        // refusals as Elasticsearch words them
        let fail = |spec: J| {
            call(
                &s,
                "POST",
                "/g/_search",
                &json!({"size": 0, "aggs": {"x": spec}}).to_string(),
            )
        };
        let (status, v) = fail(json!({"terms": {"field": "k", "order": {"nope": "asc"}}}));
        assert_eq!(
            (status, &v["error"]["caused_by"]["type"]),
            (400, &json!("illegal_argument_exception"))
        );
        let (status, v) = fail(json!({"geo_line": {"point": {"field": "k"}, "sort": {"field": "k"}}}));
        assert_eq!((status, &v["error"]["type"]), (403, &json!("security_exception")));
        let (status, _) =
            fail(json!({"date_histogram": {"field": "d", "calendar_interval": "month", "format": "bogus_q"}}));
        assert_eq!(status, 400);
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn statistical_date_and_composite_aggregations() {
        let (s, dir) = server();
        let map = r#"{"settings":{"number_of_shards":2},"mappings":{"properties":{"g":{"type":"keyword"},"n":{"type":"long"},"v":{"type":"double"},"d":{"type":"date"}}}}"#;
        assert_eq!(call(&s, "PUT", "/ag", map).0, 200);
        let dates = [
            "2026-01-31T23:30:00Z",
            "2026-02-01T00:30:00Z",
            "2026-02-15T10:00:00Z",
            // the day Berlin switches to summer time: 01:30 and 03:30 local, an hour apart
            "2026-03-29T00:30:00Z",
            "2026-03-29T01:30:00Z",
            "2026-04-10T00:00:00Z",
            "2026-04-11T00:00:00Z",
            "2026-04-12T00:00:00Z",
            "2026-04-13T00:00:00Z",
            "2026-04-14T00:00:00Z",
        ];
        let mut b = String::new();
        for n in 1..=10 {
            b.push_str(&format!("{{\"index\":{{\"_index\":\"ag\",\"_id\":\"{n}\"}}}}\n"));
            b.push_str(&format!(
                "{{\"g\":\"{}\",\"n\":{n},\"v\":{},\"d\":\"{}\"}}\n",
                if n <= 5 { "a" } else { "b" },
                n * 10,
                dates[n - 1]
            ));
        }
        assert_eq!(call(&s, "POST", "/_bulk?refresh=true", &b).1["errors"], json!(false));
        let aggs = |a: J| -> J {
            let (st, v) = call(&s, "POST", "/ag/_search", &json!({"size": 0, "aggs": a}).to_string());
            assert_eq!(st, 200, "{v}");
            v["aggregations"].clone()
        };
        let close = |a: &J, want: f64| (a.as_f64().unwrap_or(f64::NAN) - want).abs() < 1e-9;

        // extended_stats over 10, 20, …, 100
        let a =
            aggs(json!({"e": {"extended_stats": {"field": "v"}}, "none": {"extended_stats": {"field": "missing"}}}));
        let e = &a["e"];
        assert_eq!(
            (&e["count"], &e["min"], &e["max"], &e["avg"], &e["sum"]),
            (&json!(10), &json!(10.0), &json!(100.0), &json!(55.0), &json!(550.0))
        );
        assert_eq!(e["sum_of_squares"], json!(38500.0));
        assert!(
            close(&e["variance"], 825.0) && close(&e["variance_population"], 825.0),
            "{e}"
        );
        assert!(close(&e["variance_sampling"], 8250.0 / 9.0), "{e}");
        let std = 825f64.sqrt();
        assert!(
            close(&e["std_deviation"], std) && close(&e["std_deviation_sampling"], (8250.0f64 / 9.0).sqrt()),
            "{e}"
        );
        assert!(close(&e["std_deviation_bounds"]["upper"], 55.0 + 2.0 * std), "{e}");
        assert!(close(&e["std_deviation_bounds"]["lower"], 55.0 - 2.0 * std), "{e}");
        assert_eq!(
            (&a["none"]["count"], &a["none"]["avg"], &a["none"]["variance"]),
            (&json!(0), &J::Null, &J::Null)
        );
        assert_eq!(a["none"]["std_deviation_bounds"]["upper"], J::Null);

        // percentiles: exact on small sets (interpolated between the closest ranks), merged across shards
        let a = aggs(json!({
            "p": {"percentiles": {"field": "v"}},
            "some": {"percentiles": {"field": "v", "percents": [50, 99.9], "keyed": false}},
            "r": {"percentile_ranks": {"field": "v", "values": [55, 10, 1000]}},
            "dates": {"percentiles": {"field": "d", "percents": [0]}},
            "none": {"percentiles": {"field": "missing", "percents": [50]}}
        }));
        let p = &a["p"]["values"];
        for (key, want) in [
            ("1.0", 10.9),
            ("5.0", 14.5),
            ("25.0", 32.5),
            ("50.0", 55.0),
            ("75.0", 77.5),
            ("95.0", 95.5),
            ("99.0", 99.1),
        ] {
            assert!(close(&p[key], want), "{key}: {p}");
        }
        assert_eq!(a["some"]["values"][0], json!({"key": 50.0, "value": 55.0}));
        assert!(close(&a["some"]["values"][1]["value"], 99.91), "{a}");
        assert_eq!(a["r"]["values"], json!({"55.0": 50.0, "10.0": 5.0, "1000.0": 100.0}));
        assert_eq!(a["dates"]["values"]["0.0_as_string"], json!("2026-01-31T23:30:00.000Z"));
        assert_eq!(a["none"]["values"]["50.0"], J::Null);
        // a bucket can be ordered by a percentile of its documents (medians: a = 30, b = 80)
        let a = aggs(
            json!({"g": {"terms": {"field": "g", "order": {"p[50]": "desc"}}, "aggs": {"p": {"percentiles": {"field": "v", "percents": [50]}}}}}),
        );
        assert_eq!(
            (
                &a["g"]["buckets"][0]["key"],
                &a["g"]["buckets"][0]["p"]["values"]["50.0"]
            ),
            (&json!("b"), &json!(80.0))
        );

        // date_histogram by calendar month: in UTC, and on the wall clock of a zone with daylight saving
        let a = aggs(json!({
            "utc": {"date_histogram": {"field": "d", "calendar_interval": "month"}},
            "berlin": {"date_histogram": {"field": "d", "calendar_interval": "month", "time_zone": "Europe/Berlin"}},
            "fixed": {"date_histogram": {"field": "d", "calendar_interval": "month", "time_zone": "+01:00", "format": "yyyy-MM", "keyed": true}},
            "hours": {"date_histogram": {"field": "d", "fixed_interval": "1h", "time_zone": "Europe/Berlin", "min_doc_count": 1}}
        }));
        let rows = |name: &str| -> Vec<(String, u64)> {
            a[name]["buckets"]
                .as_array()
                .unwrap()
                .iter()
                .map(|b| {
                    (
                        b["key_as_string"].as_str().unwrap().to_string(),
                        b["doc_count"].as_u64().unwrap(),
                    )
                })
                .collect()
        };
        let pairs = |v: &[(&str, u64)]| v.iter().map(|(k, c)| (k.to_string(), *c)).collect::<Vec<_>>();
        assert_eq!(
            rows("utc"),
            pairs(&[
                ("2026-01-01T00:00:00.000Z", 1),
                ("2026-02-01T00:00:00.000Z", 2),
                ("2026-03-01T00:00:00.000Z", 2),
                ("2026-04-01T00:00:00.000Z", 5)
            ])
        );
        // 23:30Z on January 31 is already February in Berlin; April starts at +02:00
        assert_eq!(
            rows("berlin"),
            pairs(&[
                ("2026-02-01T00:00:00.000+01:00", 3),
                ("2026-03-01T00:00:00.000+01:00", 2),
                ("2026-04-01T00:00:00.000+02:00", 5)
            ])
        );
        // the key is the instant the bucket starts at
        assert_eq!(a["berlin"]["buckets"][0]["key"], json!(1769900400000i64));
        assert_eq!(a["berlin"]["buckets"][2]["key"], json!(1774994400000i64));
        assert_eq!(a["fixed"]["buckets"]["2026-02"]["doc_count"], json!(3));
        assert_eq!(a["fixed"]["buckets"]["2026-04"]["doc_count"], json!(5));
        // an hour apart in time, two hours apart on the clock across the switch
        let hours = rows("hours");
        assert!(
            hours.contains(&("2026-03-29T01:00:00.000+01:00".to_string(), 1)),
            "{hours:?}"
        );
        assert!(
            hours.contains(&("2026-03-29T03:00:00.000+02:00".to_string(), 1)),
            "{hours:?}"
        );
        // extended_bounds generate empty buckets beyond the data
        let (_, v) = call(
            &s,
            "POST",
            "/ag/_search",
            r#"{"size":0,"query":{"range":{"n":{"lte":2}}},"aggs":{"days":{"date_histogram":{"field":"d","fixed_interval":"1d","format":"yyyy-MM-dd","min_doc_count":0,"extended_bounds":{"min":"2026-01-30","max":"2026-02-02"}}}}}"#,
        );
        let days: Vec<(String, u64)> = v["aggregations"]["days"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| {
                (
                    b["key_as_string"].as_str().unwrap().to_string(),
                    b["doc_count"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            days,
            pairs(&[
                ("2026-01-30", 0),
                ("2026-01-31", 1),
                ("2026-02-01", 1),
                ("2026-02-02", 0)
            ])
        );
        assert_eq!(call(&s, "POST", "/ag/_search", r#"{"size":0,"aggs":{"x":{"date_histogram":{"field":"d","calendar_interval":"day","time_zone":"Mars/Olympus"}}}}"#).0, 400);

        // date_range: both ends round down; keys are the formatted bounds
        let a = aggs(json!({
            "r": {"date_range": {"field": "d", "ranges": [{"to": "2026-02-01"}, {"from": "2026-02-01", "to": "2026-03-01"}, {"from": "2026-03-01||/M", "key": "spring"}]}},
            "f": {"date_range": {"field": "d", "format": "yyyy-MM", "time_zone": "+01:00", "keyed": true, "ranges": [{"to": "2026-02"}, {"from": "2026-02"}]}}
        }));
        let r = a["r"]["buckets"].as_array().unwrap();
        assert_eq!(
            (&r[0]["key"], &r[0]["doc_count"]),
            (&json!("*-2026-02-01T00:00:00.000Z"), &json!(1))
        );
        assert_eq!(r[0]["to_as_string"], json!("2026-02-01T00:00:00.000Z"));
        assert_eq!(
            (&r[1]["key"], &r[1]["doc_count"]),
            (&json!("2026-02-01T00:00:00.000Z-2026-03-01T00:00:00.000Z"), &json!(2))
        );
        assert_eq!(
            (&r[1]["from"], &r[1]["from_as_string"]),
            (&json!(1769904000000.0), &json!("2026-02-01T00:00:00.000Z"))
        );
        assert_eq!((&r[2]["key"], &r[2]["doc_count"]), (&json!("spring"), &json!(7)));
        // at +01:00 the first document (23:30Z on January 31) belongs to February
        assert_eq!(
            (
                &a["f"]["buckets"]["*-2026-02"]["doc_count"],
                &a["f"]["buckets"]["2026-02-*"]["doc_count"]
            ),
            (&json!(0), &json!(10))
        );

        // composite: every combination of the sources, page by page
        let sources = json!([{"g": {"terms": {"field": "g"}}}, {"h": {"histogram": {"field": "n", "interval": 5}}}]);
        let page = |after: Option<J>| -> J {
            let mut c = json!({"size": 2, "sources": sources});
            if let Some(a) = after {
                c["after"] = a;
            }
            aggs(json!({"c": {"composite": c, "aggs": {"s": {"sum": {"field": "v"}}}}}))["c"].clone()
        };
        let keys = |p: &J| -> Vec<(String, f64, u64, f64)> {
            p["buckets"]
                .as_array()
                .unwrap()
                .iter()
                .map(|b| {
                    (
                        b["key"]["g"].as_str().unwrap().to_string(),
                        b["key"]["h"].as_f64().unwrap(),
                        b["doc_count"].as_u64().unwrap(),
                        b["s"]["value"].as_f64().unwrap(),
                    )
                })
                .collect()
        };
        let p1 = page(None);
        assert_eq!(keys(&p1), vec![("a".into(), 0.0, 4, 100.0), ("a".into(), 5.0, 1, 50.0)]);
        assert_eq!(p1["after_key"], json!({"g": "a", "h": 5.0}));
        let p2 = page(Some(p1["after_key"].clone()));
        assert_eq!(
            keys(&p2),
            vec![("b".into(), 5.0, 4, 300.0), ("b".into(), 10.0, 1, 100.0)]
        );
        let p3 = page(Some(p2["after_key"].clone()));
        assert_eq!((keys(&p3).len(), p3.get("after_key")), (0, None));
        // descending source, a date source, a missing bucket
        let a = aggs(json!({"c": {"composite": {"size": 3, "sources": [
            {"g": {"terms": {"field": "g", "order": "desc"}}},
            {"m": {"date_histogram": {"field": "d", "calendar_interval": "month", "time_zone": "Europe/Berlin", "format": "yyyy-MM"}}}
        ]}}}));
        let got: Vec<(String, String, u64)> = a["c"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| {
                (
                    b["key"]["g"].as_str().unwrap().into(),
                    b["key"]["m"].as_str().unwrap().into(),
                    b["doc_count"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![
                ("b".into(), "2026-04".into(), 5),
                ("a".into(), "2026-02".into(), 3),
                ("a".into(), "2026-03".into(), 2)
            ]
        );
        // the formatted key works as the cursor
        let after = a["c"]["after_key"].clone();
        assert_eq!(after, json!({"g": "a", "m": "2026-03"}));
        call(&s, "PUT", "/ag/_doc/11?refresh=true", r#"{"n":11}"#);
        let a =
            aggs(json!({"c": {"composite": {"sources": [{"g": {"terms": {"field": "g", "missing_bucket": true}}}]}}}));
        assert_eq!(a["c"]["buckets"][0], json!({"key": {"g": null}, "doc_count": 1}));
        assert_eq!(a["c"]["buckets"].as_array().unwrap().len(), 3);
        let a = aggs(json!({"c": {"composite": {"sources": [{"g": {"terms": {"field": "g"}}}]}}}));
        assert_eq!(a["c"]["buckets"].as_array().unwrap().len(), 2);
        for bad in [
            json!({"c": {"composite": {"sources": []}}}),
            json!({"c": {"composite": {"sources": [{"g": {"terms": {"field": "g"}}}], "after": {"x": 1}}}}),
            json!({"c": {"composite": {"sources": [{"g": {"geotile_grid": {"field": "g"}}}]}}}),
            json!({"p": {"percentiles": {"field": "v", "percents": [101]}}}),
            json!({"p": {"percentile_ranks": {"field": "v"}}}),
            json!({"e": {"extended_stats": {"field": "v", "sigma": -1}}}),
        ] {
            assert_eq!(
                call(&s, "POST", "/ag/_search", &json!({"size": 0, "aggs": bad}).to_string()).0,
                400,
                "{bad}"
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Six documents: text `t` (fox repeated 1..3 times), keyword `k` (k0/k1), `n` (document 2 has two
    /// values), a date, a point going north one degree per document, a boolean.
    fn seeded_options(s: &Server) {
        let (st, _) = call(
            s,
            "PUT",
            "/q",
            r#"{"settings":{"number_of_replicas":0},"mappings":{"properties":{"t":{"type":"text"},"k":{"type":"keyword"},"n":{"type":"long"},"d":{"type":"date"},"loc":{"type":"geo_point"},"b":{"type":"boolean"}}}}"#,
        );
        assert_eq!(st, 200);
        let mut bulk = String::new();
        for i in 1..=6 {
            let n = if i == 2 { "[2,20]".to_string() } else { i.to_string() };
            bulk.push_str(&format!("{{\"index\":{{\"_index\":\"q\",\"_id\":\"{i}\"}}}}\n"));
            bulk.push_str(&format!(
                "{{\"t\":\"quick brown fox {}\",\"k\":\"k{}\",\"n\":{n},\"d\":\"2026-01-0{i}\",\"loc\":{{\"lat\":{},\"lon\":-70}},\"b\":{}}}\n",
                "fox ".repeat(i % 3),
                i % 2,
                40 + i,
                i % 2 == 0
            ));
        }
        assert_eq!(call(s, "POST", "/_bulk?refresh=true", &bulk).1["errors"], json!(false));
    }

    fn hit_ids(r: &J) -> Vec<String> {
        r["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["_id"].as_str().unwrap_or("-").to_string())
            .collect()
    }

    #[test]
    fn search_options_shape_hits_and_totals() {
        let (s, dir) = server();
        seeded_options(&s);
        let search = |body: J| call(&s, "POST", "/q/_search", &body.to_string());
        // min_score drops low scorers from hits, the total and aggregations alike
        let (_, all) = search(json!({"query": {"match": {"t": "fox"}}}));
        let scores: Vec<f64> = all["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["_score"].as_f64().unwrap())
            .collect();
        let cut = (scores[1] + scores[2]) / 2.0;
        let (_, r) = search(json!({"min_score": cut, "query": {"match": {"t": "fox"}},
            "aggs": {"c": {"value_count": {"field": "k"}}}}));
        assert_eq!(r["hits"]["total"]["value"], json!(2));
        assert_eq!(r["aggregations"]["c"]["value"], json!(2));
        assert!(r["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .all(|h| h["_score"].as_f64().unwrap() >= cut));
        // terminate_after stops the shard and says so
        let (_, r) = search(json!({"terminate_after": 2}));
        assert_eq!(
            (&r["terminated_early"], &r["hits"]["total"]["value"]),
            (&json!(true), &json!(2))
        );
        let (_, r) = search(json!({"terminate_after": 100}));
        assert_eq!(
            (&r["terminated_early"], &r["hits"]["total"]["value"]),
            (&json!(false), &json!(6))
        );
        assert!(search(json!({})).1.get("terminated_early").is_none());
        // an exact count with no hits and no aggregations: ES says it did not stop early
        for body in [
            json!({"size": 0, "track_total_hits": true}),
            json!({"size": 0, "track_total_hits": 2147483647}),
        ] {
            assert_eq!(search(body).1["terminated_early"], json!(false));
        }
        for body in [
            json!({"size": 0}),
            json!({"size": 0, "track_total_hits": 100}),
            json!({"size": 1, "track_total_hits": true}),
            json!({"size": 0, "track_total_hits": true, "aggs": {}}),
        ] {
            assert!(search(body.clone()).1.get("terminated_early").is_none(), "{body}");
        }
        // explain: the term weight in Lucene's wording, value equal to the score
        let (_, r) = search(json!({"explain": true, "size": 1, "query": {"match": {"t": "fox"}}}));
        let h = &r["hits"]["hits"][0];
        assert_eq!(h["_explanation"]["value"], h["_score"]);
        assert!(h["_explanation"]["description"]
            .as_str()
            .unwrap()
            .starts_with("weight(t:fox in "));
        assert_eq!(
            h["_explanation"]["details"][0]["details"][1]["details"][0]["value"],
            json!(6)
        );
        assert_eq!(h["_shard"], json!("[q][0]"));
        // fields and docvalue_fields: typed values in arrays, formats, patterns
        let (_, r) = search(
            json!({"fields": ["k", "n", {"field": "d", "format": "yyyy/MM/dd"}, "loc", "b"],
            "_source": false, "sort": ["_doc"], "size": 2}),
        );
        assert_eq!(
            r["hits"]["hits"][1]["fields"],
            json!({"k": ["k0"], "n": [2, 20], "d": ["2026/01/02"], "b": [true],
                   "loc": [{"type": "Point", "coordinates": [-70.0, 42.0]}]})
        );
        assert!(r["hits"]["hits"][1].get("_source").is_none());
        let (_, r) = search(
            json!({"docvalue_fields": ["n", {"field": "d", "format": "epoch_millis"}], "size": 1, "sort": ["_doc"]}),
        );
        assert_eq!(
            r["hits"]["hits"][0]["fields"],
            json!({"n": [1], "d": ["1767225600000"]})
        );
        assert_eq!(search(json!({"docvalue_fields": ["t"]})).0, 400);
        // stored_fields: _none_ leaves only the index and the score
        let (_, r) = search(json!({"stored_fields": "_none_", "size": 1}));
        assert_eq!(r["hits"]["hits"][0], json!({"_index": "q", "_score": 1.0}));
        assert!(search(json!({"stored_fields": ["x"], "size": 1})).1["hits"]["hits"][0]
            .get("_source")
            .is_none());
        // script_fields
        let (_, r) = search(json!({"script_fields": {
            "twice": {"script": {"source": "doc['n'].value * params.m", "params": {"m": 2}}},
            "tag": {"script": "doc['k'].value + '!'"}}, "sort": ["_doc"], "size": 2}));
        assert_eq!(r["hits"]["hits"][1]["fields"], json!({"twice": [4], "tag": ["k0!"]}));
        // collapse: the best hit per group, the total still counts documents
        let (_, r) = search(json!({"collapse": {"field": "k"}, "sort": [{"n": "desc"}]}));
        assert_eq!(hit_ids(&r), vec!["2", "5"]);
        assert_eq!(r["hits"]["total"]["value"], json!(6));
        assert_eq!(r["hits"]["hits"][0]["fields"], json!({"k": ["k0"]}));
        assert_eq!(r["hits"]["hits"][0]["sort"], json!([20]));
        let (_, r) = search(
            json!({"collapse": {"field": "k", "inner_hits": {"name": "rest", "size": 2,
            "sort": [{"n": "asc"}], "_source": false}}, "sort": [{"n": "desc"}]}),
        );
        let inner = &r["hits"]["hits"][1]["inner_hits"]["rest"]["hits"];
        assert_eq!(inner["total"]["value"], json!(3));
        assert_eq!(
            inner["hits"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| h["_id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec!["1", "3"]
        );
        assert_eq!(search(json!({"collapse": {"field": "t"}})).0, 400);
        assert_eq!(search(json!({"collapse": {"field": "zz"}})).0, 400);
        assert_eq!(
            call(&s, "POST", "/q/_search?scroll=1m", r#"{"collapse":{"field":"k"}}"#).0,
            400
        );
        // rescore: documents matching the second query move to the top within the window
        let (_, r) = search(json!({"query": {"match": {"t": "fox"}}, "rescore": {"window_size": 10,
            "query": {"rescore_query": {"term": {"k": "k0"}}, "query_weight": 0.5, "rescore_query_weight": 3}}}));
        let ids = hit_ids(&r);
        assert_eq!(
            ids[..3]
                .iter()
                .map(|i| i.parse::<u32>().unwrap() % 2)
                .collect::<Vec<_>>(),
            vec![0, 0, 0]
        );
        assert_eq!(r["hits"]["max_score"], r["hits"]["hits"][0]["_score"]);
        assert_eq!(
            search(json!({"sort": ["n"], "rescore": {"query": {"rescore_query": {"match_all": {}}}}})).0,
            400
        );
        // indices_boost multiplies the scores of the index
        let (_, plain) = search(json!({"query": {"match": {"t": "quick"}}, "size": 1}));
        let (_, boosted) = search(json!({"indices_boost": [{"q*": 2}], "query": {"match": {"t": "quick"}}, "size": 1}));
        let ratio = boosted["hits"]["max_score"].as_f64().unwrap() / plain["hits"]["max_score"].as_f64().unwrap();
        assert!((ratio - 2.0).abs() < 1e-6, "{ratio}");
        // profile and timeout
        let (_, r) = search(json!({"profile": true, "size": 0, "timeout": "5s"}));
        assert_eq!(
            r["profile"]["shards"][0]["searches"][0]["query"][0]["type"],
            json!("MatchAllDocsQuery")
        );
        assert_eq!(r["timed_out"], json!(false));
        assert_eq!(search(json!({"timeout": "soon"})).0, 400);
        // (a zero needs no unit)
        assert_eq!(search(json!({"timeout": 0})).0, 200);
        // small things that were taken for something else
        assert_eq!(search(json!({"sort": [{"n": {"mode": "MAX"}}]})).0, 200);
        assert_eq!(search(json!({"query": {"regexp": {"k": "k0|"}}})).0, 400);
        assert_eq!(
            search(json!({"query": {"span_not": {"include": {"span_term": {"t": "fox"}},
            "exclude": {"span_term": {"t": "dog"}}, "dist": 1, "pre": 1}}}))
            .0,
            400
        );
        let bang = |q: &str| {
            search(json!({"query": {"query_string": {"query": q, "default_field": "t"}}})).1["hits"]["total"].clone()
        };
        assert_eq!(bang("fox!quick"), bang("fox NOT quick"));
        assert_eq!(call(&s, "POST", "/q/_field_caps", r#"{"fields":[]}"#).0, 400);
        assert_eq!(call(&s, "PUT", "/_scripts/x", r#"{"script":{"source":"1"}}"#).0, 400);
        // unknown options are still refused
        assert_eq!(search(json!({"no_such_option": 1})).0, 400);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn sort_by_distance_script_and_value_modes() {
        let (s, dir) = server();
        seeded_options(&s);
        let search = |body: J| call(&s, "POST", "/q/_search", &body.to_string());
        // distance from a point one degree south of document 1, in kilometres
        let (_, r) =
            search(json!({"sort": [{"_geo_distance": {"loc": [-70, 40], "order": "asc", "unit": "km"}}], "size": 2}));
        assert_eq!(hit_ids(&r), vec!["1", "2"]);
        let km = r["hits"]["hits"][0]["sort"][0].as_f64().unwrap();
        assert!((km - 111.195).abs() < 0.01, "{km}");
        let (_, r) =
            search(json!({"sort": [{"_geo_distance": {"loc": {"lat": 40, "lon": -70}, "order": "desc"}}], "size": 1}));
        assert_eq!(hit_ids(&r), vec!["6"]);
        // several points: the nearest one counts ascending
        let (_, r) =
            search(json!({"sort": [{"_geo_distance": {"loc": [[-70, 40], [-70, 46.2]], "order": "asc"}}], "size": 1}));
        assert_eq!(hit_ids(&r), vec!["6"]);
        assert_eq!(search(json!({"sort": [{"_geo_distance": {"k": [0, 0]}}]})).0, 400);
        assert_eq!(search(json!({"sort": [{"_geo_distance": {"nope": [0, 0]}}]})).0, 400);
        assert_eq!(
            search(json!({"sort": [{"_geo_distance": {"nope": [0, 0], "ignore_unmapped": true}}]})).0,
            200
        );
        // geo_distance: documents 1 and 2 lie within 250 km of the point; the point takes any accepted form
        for point in [
            json!({"lat": 40, "lon": -70}),
            json!([-70, 40]),
            json!("40,-70"),
            json!("POINT (-70 40)"),
        ] {
            let (_, r) =
                search(json!({"query": {"geo_distance": {"distance": "250km", "loc": point}}, "sort": ["_doc"]}));
            assert_eq!(hit_ids(&r), vec!["1", "2"]);
        }
        let (_, r) =
            search(json!({"query": {"geo_distance": {"distance": 100, "loc": [-70, 41], "distance_type": "plane"}}}));
        assert_eq!(hit_ids(&r), vec!["1"]);
        assert_eq!(search(json!({"query": {"geo_distance": {"loc": [-70, 41]}}})).0, 400);
        assert_eq!(
            search(json!({"query": {"geo_distance": {"distance": "1km", "k": [0, 0]}}})).0,
            400
        );
        // geo_bounding_box corners in every spelling
        for bbox in [
            json!({"top_left": {"lat": 42.5, "lon": -71}, "bottom_right": {"lat": 40.5, "lon": -69}}),
            json!({"top_right": [-69, 42.5], "bottom_left": [-71, 40.5]}),
            json!({"top": 42.5, "left": -71, "bottom": 40.5, "right": -69}),
            json!({"wkt": "BBOX (-71, -69, 42.5, 40.5)"}),
        ] {
            let (st, r) = search(json!({"query": {"geo_bounding_box": {"loc": bbox}}, "sort": ["_doc"]}));
            assert_eq!((st, hit_ids(&r)), (200, vec!["1".to_string(), "2".to_string()]));
        }
        // script sort, with an ordinary tie-breaker after it
        let (_, r) = search(
            json!({"sort": [{"_script": {"type": "number", "script": "doc['n'].value % 3", "order": "desc"}}, {"n": "asc"}]}),
        );
        assert_eq!(hit_ids(&r), vec!["2", "5", "1", "4", "3", "6"]);
        assert_eq!(r["hits"]["hits"][0]["sort"], json!([2.0, 2]));
        let (_, r) = search(
            json!({"sort": [{"_script": {"type": "string", "script": "doc['k'].value + doc['n'].value", "order": "desc"}}], "size": 1}),
        );
        assert_eq!(r["hits"]["hits"][0]["sort"], json!(["k15"]));
        let (st, e) = search(json!({"sort": [{"_script": {"type": "number", "script": "doc['zz'].value"}}]}));
        assert_eq!(
            (st, &e["error"]["root_cause"][0]["type"]),
            (400, &json!("script_exception"))
        );
        // modes over the two values of document 2: [2, 20]
        let first = |mode: &str, order: &str| {
            let (_, r) = search(json!({"sort": [{"n": {"order": order, "mode": mode}}], "size": 6}));
            let pos = hit_ids(&r).iter().position(|i| i == "2").unwrap();
            (pos, r["hits"]["hits"][pos]["sort"][0].clone())
        };
        assert_eq!(first("min", "asc"), (1, json!(2)));
        assert_eq!(first("max", "asc"), (5, json!(20)));
        assert_eq!(first("min", "desc"), (4, json!(2)));
        assert_eq!(first("sum", "desc"), (0, json!(22)));
        assert_eq!(first("avg", "asc"), (5, json!(11)));
        assert_eq!(first("median", "asc"), (5, json!(11)));
        assert_eq!(search(json!({"sort": [{"k": {"mode": "sum"}}]})).0, 400);
        assert_eq!(search(json!({"sort": [{"n": {"mode": "bogus"}}]})).0, 400);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn document_utility_apis() {
        let (s, dir) = server();
        seeded_options(&s);
        // _mget: per-document source filtering, missing documents and indices reported in place
        let (st, r) = call(
            &s,
            "POST",
            "/_mget",
            r#"{"docs":[{"_index":"q","_id":"1","_source":["k"]},{"_index":"q","_id":"99"},{"_index":"nope","_id":"1"}]}"#,
        );
        assert_eq!(st, 200);
        assert_eq!(r["docs"][0]["_source"], json!({"k": "k1"}));
        assert_eq!(r["docs"][1], json!({"_index": "q", "_id": "99", "found": false}));
        assert_eq!(r["docs"][2]["error"]["type"], json!("index_not_found_exception"));
        let (_, r) = call(&s, "GET", "/q/_mget?_source=false", r#"{"ids":["2","3"]}"#);
        assert_eq!(r["docs"].as_array().unwrap().len(), 2);
        assert!(r["docs"][0].get("_source").is_none() && r["docs"][0]["found"] == json!(true));
        assert_eq!(call(&s, "POST", "/_mget", r#"{"docs":[{"_id":"1"}]}"#).0, 400);
        assert_eq!(call(&s, "POST", "/_mget", "{}").0, 400);
        // an id with a slash travels through every path-based API
        assert_eq!(
            call(&s, "PUT", "/q/_doc/a%2Fb?refresh=true", r#"{"k":"slash"}"#).1["_id"],
            json!("a/b")
        );
        assert_eq!(call(&s, "GET", "/q/_doc/a%2Fb", "").1["found"], json!(true));
        assert_eq!(
            call(&s, "POST", "/q/_mget", r#"{"ids":["a/b"]}"#).1["docs"][0]["found"],
            json!(true)
        );
        assert_eq!(
            call(&s, "DELETE", "/q/_doc/a%2Fb?refresh=true", "").1["result"],
            json!("deleted")
        );
        // _explain
        let (st, r) = call(&s, "GET", "/q/_explain/1", r#"{"query":{"match":{"t":"fox"}}}"#);
        assert_eq!((st, &r["matched"]), (200, &json!(true)));
        assert!(r["explanation"]["value"].as_f64().unwrap() > 0.0);
        let (st, r) = call(&s, "POST", "/q/_explain/1", r#"{"query":{"term":{"k":"zz"}}}"#);
        assert_eq!((st, &r["matched"]), (200, &json!(false)));
        let (st, r) = call(&s, "GET", "/q/_explain/77", r#"{"query":{"match_all":{}}}"#);
        assert_eq!((st, &r["matched"]), (404, &json!(false)));
        assert_eq!(call(&s, "GET", "/q/_explain/1", "{}").0, 400);
        // _validate/query: syntax and values are checked, the answer is always 200
        let (st, r) = call(
            &s,
            "GET",
            "/q/_validate/query?explain=true",
            r#"{"query":{"match":{"t":"fox"}}}"#,
        );
        assert_eq!((st, &r["valid"]), (200, &json!(true)));
        assert_eq!(
            r["explanations"][0],
            json!({"index": "q", "valid": true, "explanation": "t:fox"})
        );
        let (st, r) = call(
            &s,
            "POST",
            "/q/_validate/query",
            r#"{"query":{"range":{"n":{"gte":"abc"}}}}"#,
        );
        assert_eq!((st, &r["valid"]), (200, &json!(false)));
        let (_, r) = call(&s, "GET", "/_validate/query?explain=true", r#"{"query":{"foo":{}}}"#);
        assert_eq!(r["valid"], json!(false));
        assert!(r["error"].as_str().unwrap().contains("foo"));
        assert_eq!(call(&s, "GET", "/q/_validate/query?q=k:k1", "").1["valid"], json!(true));
        assert_eq!(call(&s, "GET", "/nope/_validate/query", "").0, 404);
        // _field_caps: types by family, conflicts list their indices
        call(
            &s,
            "PUT",
            "/q2",
            r#"{"mappings":{"properties":{"k":{"type":"long"},"only":{"type":"keyword"}}}}"#,
        );
        let (_, r) = call(&s, "GET", "/q*/_field_caps?fields=k,t,o*,_id", "");
        assert_eq!(r["indices"], json!(["q", "q2"]));
        assert_eq!(r["fields"]["k"]["keyword"]["indices"], json!(["q"]));
        assert_eq!(r["fields"]["k"]["long"]["indices"], json!(["q2"]));
        // (a field of one type is not told where it is)
        assert!(r["fields"]["only"]["keyword"].is_object());
        assert!(r["fields"]["only"]["keyword"].get("indices").is_none());
        assert_eq!(
            r["fields"]["t"],
            json!({"text": {"type": "text", "metadata_field": false, "searchable": true, "aggregatable": false,
                            "inference": false}})
        );
        assert_eq!(r["fields"]["_id"]["_id"]["metadata_field"], json!(true));
        // filters, _mapping/field
        let (_, r) = call(&s, "GET", "/q*/_field_caps?fields=*&filters=-metadata", "");
        assert!(r["fields"].get("_id").is_none() && r["fields"].get("k").is_some());
        assert_eq!(call(&s, "GET", "/q/_field_caps?fields=*&filters=bad", "").0, 400);
        let (_, r) = call(&s, "GET", "/q2/_mapping/field/k,nope", "");
        assert_eq!(
            r,
            json!({"q2": {"mappings": {"k": {"full_name": "k", "mapping": {"k": {"type": "long"}}}}}})
        );
        let (_, r) = call(
            &s,
            "POST",
            "/q*/_field_caps?fields=*",
            r#"{"index_filter":{"term":{"k":"k1"}}}"#,
        );
        // (a value the long cannot hold keeps its index)
        assert_eq!(r["indices"], json!(["q", "q2"]));
        assert_eq!(call(&s, "GET", "/q/_field_caps", "").0, 400);
        // _terms_enum
        let (_, r) = call(
            &s,
            "POST",
            "/q/_terms_enum",
            r#"{"field":"k","string":"K","case_insensitive":true}"#,
        );
        assert_eq!((&r["terms"], &r["complete"]), (&json!(["k0", "k1"]), &json!(true)));
        let (_, r) = call(&s, "POST", "/q/_terms_enum", r#"{"field":"k","string":"k","size":1}"#);
        assert_eq!((&r["terms"], &r["complete"]), (&json!(["k0"]), &json!(true)));
        let (_, r) = call(&s, "POST", "/q/_terms_enum", r#"{"field":"k","search_after":"k0"}"#);
        assert_eq!(r["terms"], json!(["k1"]));
        assert_eq!(
            call(&s, "POST", "/q/_terms_enum", r#"{"field":"k","string":"x"}"#).1["terms"],
            json!([])
        );
        // the dictionary path and the aggregation give the same answers
        for body in [
            r#"{"field":"k","string":"k"}"#,
            r#"{"field":"k","string":"k","size":1}"#,
            r#"{"field":"k","string":"k1"}"#,
            r#"{"field":"k","string":"k","search_after":"k0"}"#,
            r#"{"field":"k","string":"k","search_after":"k1"}"#,
            r#"{"field":"k","string":"zz"}"#,
            r#"{"field":"nope","string":"k"}"#,
        ] {
            let fast = call(&s, "POST", "/q/_terms_enum", body);
            let slow = crate::docapi::with_terms_enum_dict(false, || call(&s, "POST", "/q/_terms_enum", body));
            assert_eq!(fast, slow, "{body}");
            assert_eq!(fast.0, 200, "{body}");
        }
        // _termvectors: positions and offsets of the analyzed text, statistics on request
        let (_, r) = call(&s, "GET", "/q/_termvectors/1?term_statistics=true", "");
        let fox = &r["term_vectors"]["t"]["terms"]["fox"];
        assert_eq!(fox["term_freq"], json!(2));
        assert_eq!(
            fox["tokens"][0],
            json!({"position": 2, "start_offset": 12, "end_offset": 15})
        );
        assert_eq!((&fox["doc_freq"], &fox["ttf"]), (&json!(6), &json!(12)));
        assert_eq!(r["term_vectors"]["t"]["field_statistics"]["doc_count"], json!(6));
        let (_, r) = call(
            &s,
            "POST",
            "/q/_termvectors",
            r#"{"doc":{"t":"Fox fox"},"offsets":false}"#,
        );
        assert_eq!(
            r["term_vectors"]["t"]["terms"]["fox"]["tokens"],
            json!([{"position": 0}, {"position": 1}])
        );
        assert_eq!(call(&s, "GET", "/q/_termvectors/404", "").1["found"], json!(false));
        // the pre-7 update path
        assert_eq!(
            call(&s, "POST", "/q/_doc/1/_update", r#"{"doc":{"n":100}}"#).1["result"],
            json!("updated")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// `store.size_in_bytes` and the store columns of `_cat` are the bytes on disk of all files of the index's
    /// shards (columns, `_source`, ids, text, value and geo indexes, vectors, nested tables, manifests), also
    /// after files are added to published segments and after a merge replaces segments.
    #[test]
    fn store_size_is_bytes_on_disk_of_the_shards() {
        let (s, dir) = server();
        let body = r#"{"settings":{"number_of_shards":2},"mappings":{"properties":{
            "t":{"type":"text"},"k":{"type":"keyword"},"n":{"type":"long"},"g":{"type":"geo_point"},
            "v":{"type":"dense_vector","dims":3,"similarity":"l2_norm"},
            "o":{"type":"nested","properties":{"a":{"type":"keyword"},"b":{"type":"text"}}}}}}"#;
        assert_eq!(call(&s, "PUT", "/st", body).0, 200);
        let mut bulk = String::new();
        for i in 0..300 {
            bulk.push_str(&format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n"));
            bulk.push_str(&format!(
                "{{\"t\":\"word{} other text {i}\",\"k\":\"k{}\",\"n\":{i},\"g\":{{\"lat\":{},\"lon\":{}}},\"v\":[{i},1,2],\"o\":[{{\"a\":\"x{i}\",\"b\":\"nested words {i}\"}}]}}\n",
                i % 7, i % 5, (i % 80) as f64, (i % 170) as f64
            ));
            if i % 100 == 99 {
                assert_eq!(
                    call(&s, "POST", "/st/_bulk?refresh=true", &bulk).1["errors"],
                    json!(false)
                );
                bulk.clear();
            }
        }
        let uuid = s.cat().resolve("st", true).unwrap()[0].uuid.clone();
        let on_disk = || -> u64 {
            fn walk(p: &std::path::Path) -> u64 {
                std::fs::read_dir(p)
                    .map(|rd| {
                        rd.flatten()
                            .map(|e| {
                                let m = e.metadata().unwrap();
                                if m.is_dir() {
                                    walk(&e.path())
                                } else {
                                    m.len()
                                }
                            })
                            .sum()
                    })
                    .unwrap_or(0)
            }
            (0..2).map(|sh| walk(&dir.join(&uuid).join(sh.to_string()))).sum()
        };
        let api = |s: &Server| -> u64 {
            call(s, "GET", "/st/_stats/store", "").1["_all"]["primaries"]["store"]["size_in_bytes"]
                .as_u64()
                .unwrap()
        };
        let check = |s: &Server| {
            let want = on_disk();
            assert!(want > 0);
            assert_eq!(api(s), want);
            let r = call(s, "GET", "/_nodes/stats", "").1;
            let node = r["nodes"].as_object().unwrap().values().next().unwrap().clone();
            assert_eq!(node["indices"]["store"]["size_in_bytes"].as_u64(), Some(want));
            let req = Request {
                method: "GET".into(),
                path: "/_cat/indices/st".into(),
                query: vec![("h".into(), "store.size".into())],
                headers: vec![],
                body: vec![],
            };
            assert_eq!(
                String::from_utf8(s.handle(&req).body).unwrap().trim(),
                format_bytes(want)
            );
        };
        check(&s);
        // a text index built on first use is a file added to a published segment
        assert_eq!(
            call(&s, "GET", "/st/_search", r#"{"query":{"match":{"t":"word3"}}}"#).0,
            200
        );
        assert_eq!(
            call(
                &s,
                "GET",
                "/st/_search",
                r#"{"query":{"nested":{"path":"o","query":{"match":{"o.b":"words"}}}}}"#
            )
            .0,
            200
        );
        check(&s);
        // deletes (kept in the shard manifests) and a merge that replaces the segments
        assert_eq!(
            call(
                &s,
                "POST",
                "/st/_delete_by_query?refresh=true",
                r#"{"query":{"range":{"n":{"lt":50}}}}"#
            )
            .0,
            200
        );
        check(&s);
        assert_eq!(call(&s, "POST", "/st/_forcemerge?max_num_segments=1", "").0, 200);
        check(&s);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn administration_apis_have_elasticsearch_shapes() {
        let (s, dir) = server();
        seeded_options(&s);
        call(
            &s,
            "PUT",
            "/r",
            r#"{"settings":{"index":{"number_of_replicas":1,"refresh_interval":"5s","sort.field":"x"},"analysis":{"analyzer":{"a":{"type":"standard"}}}},"mappings":{"properties":{"x":{"type":"long"}}}}"#,
        );
        // index settings print nested, without stray keys
        let (_, r) = call(&s, "GET", "/r/_settings", "");
        let idx = &r["r"]["settings"]["index"];
        assert_eq!(
            (&idx["refresh_interval"], &idx["sort"]["field"]),
            (&json!("5s"), &json!("x"))
        );
        assert!(idx.get("").is_none() && idx.get("sort.field").is_none());
        assert!(call(&s, "GET", "/q/_settings", "").1["q"]["settings"]["index"]
            .get("")
            .is_none());
        // _stats: totals, per index, metric selection
        let (_, r) = call(&s, "GET", "/_stats", "");
        assert_eq!(r["_all"]["primaries"]["docs"]["count"], json!(6));
        assert_eq!(r["indices"]["q"]["primaries"]["segments"]["count"], json!(1));
        assert_eq!(r["indices"]["r"]["health"], json!("yellow"));
        assert_eq!(r["_shards"], json!({"total": 3, "successful": 2, "failed": 0}));
        assert!(r["_all"]["total"]["store"]["size_in_bytes"].as_u64().unwrap() > 0);
        let (_, r) = call(&s, "GET", "/q/_stats/docs,store", "");
        assert_eq!(
            r["indices"]["q"]["total"]
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>(),
            vec!["docs", "store"]
        );
        assert_eq!(call(&s, "GET", "/q/_stats/bogus", "").0, 400);
        assert_eq!(call(&s, "GET", "/nope/_stats", "").0, 404);
        // segments, flush, cache clear, shards
        let (_, r) = call(&s, "GET", "/q/_segments", "");
        assert_eq!(
            r["indices"]["q"]["shards"]["0"][0]["segments"]["_0"]["num_docs"],
            json!(6)
        );
        assert_eq!(call(&s, "POST", "/q/_flush", "").1["_shards"]["failed"], json!(0));
        assert_eq!(call(&s, "POST", "/_cache/clear", "").0, 200);
        assert_eq!(
            call(&s, "GET", "/q/_search_shards", "").1["shards"][0][0]["state"],
            json!("STARTED")
        );
        assert_eq!(
            call(&s, "GET", "/q/_recovery", "").1["q"]["shards"][0]["stage"],
            json!("DONE")
        );
        // cluster settings: stored flat, printed nested, null resets
        let (_, r) = call(
            &s,
            "PUT",
            "/_cluster/settings",
            r#"{"persistent":{"search.max_buckets":20000,"cluster":{"routing":{"allocation":{"enable":"all"}}}}}"#,
        );
        assert_eq!(r["persistent"]["search"]["max_buckets"], json!("20000"));
        let (_, r) = call(&s, "GET", "/_cluster/settings?flat_settings=true", "");
        assert_eq!(
            r["persistent"],
            json!({"cluster.routing.allocation.enable": "all", "search.max_buckets": "20000"})
        );
        call(
            &s,
            "PUT",
            "/_cluster/settings",
            r#"{"persistent":{"search.max_buckets":null}}"#,
        );
        let (_, r) = call(&s, "GET", "/_cluster/settings?include_defaults=true", "");
        assert_eq!(
            r["persistent"],
            json!({"cluster": {"routing": {"allocation": {"enable": "all"}}}})
        );
        assert_eq!(r["transient"], json!({}));
        assert!(r["defaults"]["search"]["max_buckets"].is_string());
        // search.default_search_timeout: -1 (none) or a time value; a long one here, since the value in
        // effect is one per process and other tests search meanwhile
        for (v, status) in [("\"-1\"", 200), ("\"1h\"", 200), ("\"soon\"", 400), ("null", 200)] {
            let body = format!(r#"{{"transient":{{"search.default_search_timeout":{v}}}}}"#);
            let want = (v == "\"1h\"").then(|| std::time::Duration::from_secs(3600));
            // (the settings in force are applied when the next request is routed; the server of another test may do
            // the same with its own at that moment)
            let set = || {
                assert_eq!(call(&s, "PUT", "/_cluster/settings", &body).0, status, "{v}");
                call(&s, "GET", "/_cluster/settings", "");
                crate::query::limits::default_search_timeout() == want
            };
            assert!((0..20).any(|_| set() || status != 200), "{v}");
        }
        let (_, r) = call(&s, "GET", "/_cluster/settings?include_defaults=true", "");
        assert_eq!(r["defaults"]["search"]["default_search_timeout"], json!("-1"));
        assert_eq!(call(&s, "PUT", "/_cluster/settings", r#"{"bogus":{}}"#).0, 400);
        assert_eq!(call(&s, "PUT", "/_cluster/settings", "{}").0, 400);
        // the settings survive in the catalog
        assert_eq!(
            {
                let mut b = Vec::new();
                s.write_catalog(&mut b).unwrap();
                crate::jsonin::from_slice::<J>(&b).unwrap()
            }["meta"]["cluster_settings"]["persistent"],
            json!({"cluster.routing.allocation.enable": "all"})
        );
        // cluster state, stats, nodes
        let (_, r) = call(&s, "GET", "/_cluster/state", "");
        assert_eq!(r["metadata"]["indices"]["q"]["state"], json!("open"));
        assert_eq!(
            r["routing_table"]["indices"]["q"]["shards"]["0"][0]["state"],
            json!("STARTED")
        );
        assert_eq!(r["routing_nodes"]["unassigned"].as_array().unwrap().len(), 1);
        let (_, r) = call(&s, "GET", "/_cluster/state/metadata/q", "");
        assert!(r.get("routing_table").is_none() && r["metadata"]["indices"].get("r").is_none());
        let (_, r) = call(&s, "GET", "/_cluster/stats", "");
        assert_eq!(
            (&r["indices"]["count"], &r["indices"]["docs"]["count"], &r["status"]),
            (&json!(2), &json!(6), &json!("yellow"))
        );
        let (_, r) = call(&s, "GET", "/_nodes/stats", "");
        let node = r["nodes"].as_object().unwrap().values().next().unwrap();
        assert_eq!(node["indices"]["docs"]["count"], json!(6));
        let (_, r) = call(&s, "GET", "/_nodes", "");
        assert_eq!(r["_nodes"]["total"], json!(1));
        assert_eq!(call(&s, "GET", "/_cluster/pending_tasks", "").1, json!({"tasks": []}));
        assert_eq!(
            call(&s, "GET", "/_cluster/allocation/explain", "").1["current_state"],
            json!("unassigned")
        );
        assert_eq!(call(&s, "GET", "/_license", "").1["license"]["status"], json!("active"));
        assert_eq!(call(&s, "GET", "/_xpack", "").0, 200);
        // _resolve/index
        call(
            &s,
            "POST",
            "/_aliases",
            r#"{"actions":[{"add":{"index":"q","alias":"qa"}}]}"#,
        );
        let (_, r) = call(&s, "GET", "/_resolve/index/q*", "");
        assert_eq!(
            r["indices"],
            json!([{"name": "q", "aliases": ["qa"], "attributes": ["open"], "mode": "standard"}])
        );
        assert_eq!(r["aliases"], json!([{"name": "qa", "indices": ["q"]}]));
        assert_eq!(call(&s, "GET", "/_resolve/index/nope", "").0, 404);
        // _cat tables
        let text = |path: &str| -> String {
            let req = Request {
                method: "GET".into(),
                path: path.split('?').next().unwrap().into(),
                query: path
                    .split_once('?')
                    .map(|(_, q)| {
                        q.split('&')
                            .map(|kv| match kv.split_once('=') {
                                Some((k, v)) => (k.to_string(), v.to_string()),
                                None => (kv.to_string(), String::new()),
                            })
                            .collect()
                    })
                    .unwrap_or_default(),
                headers: vec![],
                body: vec![],
            };
            String::from_utf8(s.handle(&req).body).unwrap()
        };
        let shards = text("/_cat/shards?v");
        let mut lines = shards.lines();
        assert_eq!(
            lines.next().unwrap().split_whitespace().collect::<Vec<_>>(),
            vec!["index", "shard", "prirep", "state", "docs", "store", "dataset", "ip", "node"]
        );
        assert!(shards
            .lines()
            .any(|l| l.starts_with("q ") && l.contains(" p ") && l.contains("STARTED")));
        assert!(shards
            .lines()
            .any(|l| l.starts_with("r ") && l.contains(" r ") && l.contains("UNASSIGNED")));
        assert_eq!(text("/_cat/shards/q?h=index,docs").trim(), "q 6");
        assert!(text("/_cat/health?v").lines().nth(1).unwrap().contains(" yellow "));
        assert!(text("/_cat/count/q").trim().ends_with(" 6"));
        assert!(text("/_cat/nodes?h=name,master").contains('*'));
        assert!(text("/_cat/segments/q").starts_with("q 0 p "));
        assert!(text("/_cat").starts_with("=^.^="));
        assert!(text("/_cat/master?format=json").starts_with("[{\"id\""));
        call(
            &s,
            "PUT",
            "/_index_template/tpl",
            r#"{"index_patterns":["x-*"],"priority":5}"#,
        );
        assert!(text("/_cat/templates").starts_with("tpl [x-*] 5"));
        assert_eq!(call(&s, "GET", "/_cat/bogus", "").0, 400);
        let _ = std::fs::remove_dir_all(dir);
    }

    fn scores_by_id(r: &J) -> std::collections::HashMap<String, f64> {
        r["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| {
                (
                    h["_id"].as_str().unwrap().to_string(),
                    h["_score"].as_f64().unwrap_or(f64::NAN),
                )
            })
            .collect()
    }

    #[test]
    fn scoring_and_compound_queries() {
        let (s, dir) = server();
        seeded_options(&s);
        let search = |body: J| call(&s, "POST", "/q/_search", &body.to_string());
        let sorted_ids = |body: J| {
            let (st, r) = search(body);
            assert_eq!(st, 200, "{r}");
            let mut ids = hit_ids(&r);
            ids.sort();
            ids
        };
        // boosting demotes what the negative query matches
        let (_, r) = search(json!({"query": {"boosting": {"positive": {"match": {"t": "fox"}},
            "negative": {"term": {"k": "k0"}}, "negative_boost": 0.01}}}));
        assert_eq!(r["hits"]["total"]["value"], json!(6));
        assert!(hit_ids(&r)[..3].iter().all(|i| i.parse::<u32>().unwrap() % 2 == 1));
        assert_eq!(
            search(json!({"query": {"boosting": {"positive": {"match_all": {}}}}})).0,
            400
        );
        // terms_set: the number of terms a document needs comes from a field, a script or a constant
        let ts = |need: J| {
            let mut q = json!({"terms": ["k0", "k1"]});
            q.as_object_mut().unwrap().extend(need.as_object().unwrap().clone());
            sorted_ids(json!({"query": {"terms_set": {"k": q}}}))
        };
        assert_eq!(ts(json!({"minimum_should_match_field": "n"})), vec!["1"]);
        assert_eq!(ts(json!({"minimum_should_match": 1})).len(), 6);
        assert!(ts(json!({"minimum_should_match_script": {"source": "params.num_terms"}})).is_empty());
        assert_eq!(
            ts(json!({"minimum_should_match_script": {"source": "params.num_terms - 1"}})).len(),
            6
        );
        assert_eq!(search(json!({"query": {"terms_set": {"k": {"terms": ["k0"]}}}})).0, 400);
        // function_score: a field value replaces the score
        let (_, r) = search(
            json!({"query": {"function_score": {"field_value_factor": {"field": "n"}, "boost_mode": "replace"}}}),
        );
        assert_eq!(hit_ids(&r), vec!["6", "5", "4", "3", "2", "1"]);
        assert_eq!(r["hits"]["max_score"], json!(6.0));
        // filtered weights, summed; documents no function applies to keep factor 1
        let fs = json!({"functions": [{"filter": {"term": {"k": "k0"}}, "weight": 10},
            {"filter": {"range": {"n": {"gte": 6}}}, "weight": 5}], "score_mode": "sum", "boost_mode": "replace"});
        let sc = scores_by_id(&search(json!({"query": {"function_score": fs.clone()}})).1);
        // (document 2 holds the values 2 and 20, so both functions apply to it)
        assert_eq!((sc["6"], sc["2"], sc["4"], sc["1"]), (15.0, 15.0, 10.0, 1.0));
        let mut limited = fs.clone();
        limited["max_boost"] = json!(12);
        limited["min_score"] = json!(5);
        let (_, r) = search(json!({"query": {"function_score": limited}, "size": 0, "track_total_hits": true}));
        assert_eq!(r["hits"]["total"]["value"], json!(3));
        // decay: full score at the origin, `decay` at one scale away
        let sc = scores_by_id(&search(json!({"query": {"function_score": {"gauss": {"n": {"origin": 6, "scale": 2}}, "boost_mode": "replace"}}})).1);
        assert!((sc["6"] - 1.0).abs() < 1e-6 && (sc["4"] - 0.5).abs() < 1e-6 && sc["5"] > sc["4"]);
        let sc = scores_by_id(&search(json!({"query": {"function_score": {"linear": {"d": {"origin": "2026-01-06", "scale": "2d", "offset": "1d"}}, "boost_mode": "replace"}}})).1);
        assert!((sc["6"] - 1.0).abs() < 1e-6 && (sc["5"] - 1.0).abs() < 1e-6 && (sc["3"] - 0.5).abs() < 1e-6);
        let sc = scores_by_id(&search(json!({"query": {"function_score": {"exp": {"loc": {"origin": [-70, 41], "scale": "111.195km"}}, "boost_mode": "replace"}}})).1);
        assert!((sc["1"] - 1.0).abs() < 1e-6 && (sc["2"] - 0.5).abs() < 1e-3);
        // random_score is repeatable for a seed and stays in [0, 1)
        let rnd = |seed: u32| {
            scores_by_id(
                &search(
                    json!({"query": {"function_score": {"random_score": {"seed": seed}, "boost_mode": "replace"}}}),
                )
                .1,
            )
        };
        assert_eq!(rnd(7), rnd(7));
        assert_ne!(rnd(7), rnd(8));
        assert!(rnd(7).values().all(|v| (0.0..1.0).contains(v)));
        // a script function sees the query score
        let sc = scores_by_id(&search(json!({"query": {"function_score": {"query": {"constant_score": {"filter": {"match_all": {}}, "boost": 3}},
            "script_score": {"script": "_score + doc['n'].value"}, "boost_mode": "replace"}}})).1);
        assert_eq!(sc["6"], 9.0);
        assert_eq!(
            search(json!({"query": {"function_score": {"field_value_factor": {"field": "zz"}}}})).0,
            400
        );
        assert_eq!(search(json!({"query": {"function_score": {"field_value_factor": {"field": "zz", "missing": 2}, "boost_mode": "replace"}}, "size": 1})).1["hits"]["max_score"], json!(2.0));
        // script_score and the script filter
        let (_, r) = search(
            json!({"query": {"script_score": {"query": {"match_all": {}}, "script": {"source": "doc['n'].value * params.f", "params": {"f": 2}}, "min_score": 9}}}),
        );
        assert_eq!(
            (hit_ids(&r), &r["hits"]["max_score"]),
            (vec!["6".to_string(), "5".to_string()], &json!(12.0))
        );
        assert_eq!(
            search(json!({"query": {"script_score": {"query": {"match_all": {}}, "script": {"source": "0 - doc['n'].value"}}}})).0,
            400
        );
        assert_eq!(
            sorted_ids(json!({"query": {"script": {"script": "doc['n'].value > 4 && doc['k'].value == 'k0'"}}})),
            vec!["6"]
        );
        assert_eq!(
            sorted_ids(
                json!({"query": {"bool": {"filter": {"script": {"script": {"source": "doc['n'].size() > 1"}}}}}})
            ),
            vec!["2"]
        );
        // distance_feature over a date and a point
        let sc = scores_by_id(&search(json!({"query": {"distance_feature": {"field": "d", "origin": "2026-01-06T00:00:00.000Z", "pivot": "1d", "boost": 2}}})).1);
        assert!((sc["6"] - 2.0).abs() < 1e-6 && (sc["5"] - 1.0).abs() < 1e-6);
        let sc = scores_by_id(
            &search(
                json!({"query": {"distance_feature": {"field": "loc", "origin": [-70, 41], "pivot": "111.195km"}}}),
            )
            .1,
        );
        assert!((sc["1"] - 1.0).abs() < 1e-6 && (sc["2"] - 0.5).abs() < 1e-3);
        assert_eq!(
            search(json!({"query": {"distance_feature": {"field": "k", "origin": 1, "pivot": "1d"}}})).0,
            400
        );
        // pinned documents lead in the given order
        let (_, r) =
            search(json!({"query": {"pinned": {"ids": ["3", "1", "nope"], "organic": {"term": {"k": "k0"}}}}}));
        assert_eq!(hit_ids(&r)[..2], ["3".to_string(), "1".to_string()]);
        assert_eq!(r["hits"]["total"]["value"], json!(5));
        // wrapper: base64 of {"term":{"k":"k1"}}
        assert_eq!(
            sorted_ids(json!({"query": {"wrapper": {"query": "eyJ0ZXJtIjp7ImsiOiJrMSJ9fQ=="}}})),
            vec!["1", "3", "5"]
        );
        assert_eq!(search(json!({"query": {"wrapper": {"query": "!!"}}})).0, 400);
        // term: case_insensitive, and unknown options are refused
        assert_eq!(
            sorted_ids(json!({"query": {"term": {"k": {"value": "K1", "case_insensitive": true}}}})),
            vec!["1", "3", "5"]
        );
        assert!(sorted_ids(json!({"query": {"term": {"k": {"value": "K1"}}}})).is_empty());
        assert_eq!(
            search(json!({"query": {"term": {"k": {"value": "k1", "fuzziness": 1}}}})).0,
            400
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn lookups_similar_documents_and_named_queries() {
        let (s, dir) = server();
        seeded_options(&s);
        let search = |body: J| call(&s, "POST", "/q/_search", &body.to_string());
        call(
            &s,
            "PUT",
            "/look/_doc/1?refresh=true",
            r#"{"vals":["k1"],"o":[{"ks":"k0"},{"ks":"zz"}]}"#,
        );
        // terms lookup: the values come from another document
        let (_, r) = search(json!({"query": {"terms": {"k": {"index": "look", "id": "1", "path": "vals"}}}}));
        assert_eq!(r["hits"]["total"]["value"], json!(3));
        let (_, r) = search(
            json!({"query": {"bool": {"filter": [{"terms": {"k": {"index": "look", "id": "1", "path": "o.ks"}}}]}}}),
        );
        assert_eq!(r["hits"]["total"]["value"], json!(3));
        assert_eq!(
            search(json!({"query": {"terms": {"k": {"index": "look", "id": "404", "path": "vals"}}}})).1["hits"]
                ["total"]["value"],
            json!(0)
        );
        assert_eq!(
            search(json!({"query": {"terms": {"k": {"index": "look", "id": "1"}}}})).0,
            400
        );
        assert_eq!(
            call(
                &s,
                "POST",
                "/q/_count",
                r#"{"query":{"terms":{"k":{"index":"look","id":"1","path":"vals"}}}}"#
            )
            .1["count"],
            json!(3)
        );
        // more_like_this from a text, and from a stored document (which is left out unless asked for)
        let mlt = |like: J, extra: J| {
            let mut q = json!({"fields": ["t"], "like": like, "min_term_freq": 1, "min_doc_freq": 1});
            q.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            search(json!({"query": {"more_like_this": q}, "size": 20}))
        };
        assert_eq!(mlt(json!("a fox"), json!({})).1["hits"]["total"]["value"], json!(6));
        assert_eq!(mlt(json!("zebra"), json!({})).1["hits"]["total"]["value"], json!(0));
        let (_, r) = mlt(json!([{"_index": "q", "_id": "1"}]), json!({}));
        assert!(r["hits"]["total"]["value"] == json!(5) && !hit_ids(&r).contains(&"1".to_string()));
        assert_eq!(
            mlt(json!([{"_id": "1"}]), json!({"include": true})).1["hits"]["total"]["value"],
            json!(6)
        );
        assert_eq!(
            mlt(json!({"doc": {"t": "brown"}}), json!({})).1["hits"]["total"]["value"],
            json!(6)
        );
        // terms of the unlike text are not used; a high document-frequency floor leaves nothing
        assert_eq!(
            mlt(json!("fox"), json!({"unlike": "fox"})).1["hits"]["total"]["value"],
            json!(0)
        );
        assert_eq!(
            mlt(json!("fox"), json!({"min_doc_freq": 7})).1["hits"]["total"]["value"],
            json!(0)
        );
        assert_eq!(
            mlt(json!([{"_index": "q", "_id": "404"}]), json!({})).1["hits"]["total"]["value"],
            json!(0)
        );
        assert_eq!(search(json!({"query": {"more_like_this": {"fields": ["t"]}}})).0, 400);
        // matched_queries: the names of the queries a hit matches
        let (_, r) = search(json!({"query": {"bool": {"should": [
            {"term": {"k": {"value": "k0", "_name": "is_k0"}}},
            {"range": {"n": {"gte": 5, "_name": "big"}}},
            {"match": {"t": {"query": "zebra", "_name": "never"}}}]}}, "sort": [{"n": "desc"}]}));
        let matched = |id: &str| {
            r["hits"]["hits"]
                .as_array()
                .unwrap()
                .iter()
                .find(|h| h["_id"] == json!(id))
                .map(|h| h["matched_queries"].clone())
        };
        assert_eq!(matched("6"), Some(json!(["is_k0", "big"])));
        assert_eq!(matched("5"), Some(json!(["big"])));
        assert_eq!(matched("4"), Some(json!(["is_k0"])));
        assert_eq!(matched("1"), None);
        let (_, r) = search(json!({"query": {"bool": {"must": {"match_all": {}}, "_name": "whole"}}, "size": 1}));
        assert_eq!(r["hits"]["hits"][0]["matched_queries"], json!(["whole"]));
        assert!(search(json!({"size": 1})).1["hits"]["hits"][0]
            .get("matched_queries")
            .is_none());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn positional_queries() {
        let (s, dir) = server();
        seeded_options(&s);
        // every document reads "quick brown fox" followed by 0..2 more "fox": documents 3 and 6 have one fox
        let count = |q: J| {
            let (st, r) = call(
                &s,
                "POST",
                "/q/_search",
                &json!({"query": q, "size": 0, "track_total_hits": true}).to_string(),
            );
            assert_eq!(st, 200, "{r}");
            r["hits"]["total"]["value"].as_u64().unwrap()
        };
        let term = |w: &str| json!({"span_term": {"t": w}});
        let near = |a: &str, b: &str, slop: u32, in_order: bool| json!({"span_near": {"clauses": [term(a), term(b)], "slop": slop, "in_order": in_order}});
        assert_eq!(count(term("fox")), 6);
        assert_eq!(count(term("Fox")), 0);
        assert_eq!(count(near("quick", "fox", 1, true)), 6);
        assert_eq!(count(near("quick", "fox", 0, true)), 0);
        assert_eq!(count(near("fox", "quick", 1, true)), 0);
        assert_eq!(count(near("fox", "quick", 1, false)), 6);
        assert_eq!(count(near("fox", "fox", 0, true)), 4);
        assert_eq!(count(json!({"span_first": {"match": term("fox"), "end": 3}})), 6);
        assert_eq!(count(json!({"span_first": {"match": term("fox"), "end": 2}})), 0);
        assert_eq!(
            count(json!({"span_or": {"clauses": [term("zebra"), term("brown")]}})),
            6
        );
        // a fox not directly preceded by brown: only the later foxes
        assert_eq!(
            count(json!({"span_not": {"include": term("fox"), "exclude": term("brown"), "pre": 1}})),
            4
        );
        assert_eq!(
            count(json!({"span_not": {"include": term("fox"), "exclude": term("zebra")}})),
            6
        );
        assert_eq!(
            count(
                json!({"span_near": {"clauses": [{"span_multi": {"match": {"prefix": {"t": "qui"}}}}, term("brown")], "slop": 0}})
            ),
            6
        );
        assert_eq!(
            count(json!({"span_containing": {"big": near("quick", "fox", 1, true), "little": term("brown")}})),
            6
        );
        assert_eq!(
            count(json!({"span_within": {"big": near("quick", "brown", 0, true), "little": term("fox")}})),
            0
        );
        // a closer match scores higher, in texts of one length
        call(&s, "PUT", "/close", r#"{"settings":{"number_of_shards":1}}"#);
        call(&s, "PUT", "/close/_doc/far", r#"{"t":"brown a b fox"}"#);
        call(&s, "PUT", "/close/_doc/near?refresh=true", r#"{"t":"brown fox a b"}"#);
        let q = json!({"query": near("brown", "fox", 3, true)}).to_string();
        let (_, r) = call(&s, "POST", "/close/_search", &q);
        let hits = &r["hits"]["hits"];
        assert_eq!(
            (&hits[0]["_id"], &hits[1]["_id"]),
            (&json!("near"), &json!("far")),
            "{r}"
        );
        assert!(hits[0]["_score"].as_f64().unwrap() > hits[1]["_score"].as_f64().unwrap());
        let bad = |q: J| call(&s, "POST", "/q/_search", &json!({"query": q}).to_string()).0;
        assert_eq!(
            bad(json!({"span_near": {"clauses": [term("a"), {"span_term": {"k": "b"}}]}})),
            400
        );
        assert_eq!(bad(json!({"span_term": {"k": "k0"}})), 400);
        // intervals
        let iv = |rule: J| json!({"intervals": {"t": rule}});
        assert_eq!(count(iv(json!({"match": {"query": "quick fox"}}))), 6);
        assert_eq!(
            count(iv(
                json!({"match": {"query": "Quick Fox", "max_gaps": 1, "ordered": true}})
            )),
            6
        );
        assert_eq!(count(iv(json!({"match": {"query": "quick fox", "max_gaps": 0}}))), 0);
        assert_eq!(count(iv(json!({"match": {"query": "fox quick", "ordered": true}}))), 0);
        assert_eq!(
            count(iv(json!({"all_of": {"ordered": true, "max_gaps": 0, "intervals": [
            {"match": {"query": "quick"}}, {"any_of": {"intervals": [{"match": {"query": "zebra"}}, {"prefix": {"prefix": "bro"}}]}}]}}))),
            6
        );
        assert_eq!(
            count(iv(
                json!({"match": {"query": "quick fox", "max_gaps": 1, "filter": {"not_containing": {"match": {"query": "brown"}}}}})
            )),
            0
        );
        assert_eq!(
            count(iv(
                json!({"match": {"query": "fox", "filter": {"after": {"match": {"query": "fox"}}}}})
            )),
            4
        );
        assert_eq!(count(iv(json!({"wildcard": {"pattern": "f?x"}}))), 6);
        assert_eq!(bad(iv(json!({"bogus": {}}))), 400);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn full_text_variants_and_geo_relations() {
        let (s, dir) = server();
        seeded_options(&s);
        let (st, _) = call(
            &s,
            "PUT",
            "/people",
            r#"{"mappings":{"properties":{"first":{"type":"text"},"last":{"type":"text"},"bio":{"type":"text","analyzer":"stop"},"age":{"type":"long"},"area":{"type":"geo_shape"}}}}"#,
        );
        assert_eq!(st, 200);
        let docs = [
            r#"{"first":"Will","last":"Smith","bio":"an actor of note","age":50,"area":{"type":"envelope","coordinates":[[0,10],[10,0]]}}"#,
            r#"{"first":"Smith","last":"Jones","bio":"the smith","age":40,"area":{"type":"envelope","coordinates":[[2,4],[4,2]]}}"#,
            r#"{"first":"Will","last":"Jones","bio":"will power","age":30,"area":{"type":"envelope","coordinates":[[20,30],[30,20]]}}"#,
        ];
        for (i, d) in docs.iter().enumerate() {
            assert_eq!(
                call(&s, "PUT", &format!("/people/_doc/{}?refresh=true", i + 1), d).0,
                201
            );
        }
        let ids = |index: &str, q: J| {
            let (st, r) = call(
                &s,
                "POST",
                &format!("/{index}/_search"),
                &json!({"query": q, "sort": ["_doc"]}).to_string(),
            );
            assert_eq!(st, 200, "{r}");
            hit_ids(&r)
        };
        let people = |q: J| ids("people", q);
        // cross_fields: every term somewhere — "will" and "smith" may sit in different fields
        let mm = |typ: &str, extra: J| {
            let mut q = json!({"query": "will smith", "fields": ["first", "last"], "type": typ});
            q.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            people(json!({"multi_match": q}))
        };
        assert_eq!(mm("cross_fields", json!({"operator": "and"})), vec!["1"]);
        assert_eq!(mm("best_fields", json!({"operator": "and"})), Vec::<String>::new());
        assert_eq!(mm("cross_fields", json!({})).len(), 3);
        assert_eq!(mm("cross_fields", json!({"minimum_should_match": 2})), vec!["1"]);
        assert_eq!(
            mm("best_fields", json!({"minimum_should_match": 2})),
            Vec::<String>::new()
        );
        assert_eq!(
            people(json!({"combined_fields": {"query": "will smith", "fields": ["first", "last"], "operator": "and"}})),
            vec!["1"]
        );
        assert_eq!(
            people(json!({"multi_match": {"query": "the smi", "fields": ["bio", "last"], "type": "phrase_prefix"}})),
            vec!["2"]
        );
        assert_eq!(
            call(
                &s,
                "POST",
                "/people/_search",
                r#"{"query":{"multi_match":{"query":"x","type":"bogus"}}}"#
            )
            .0,
            400
        );
        assert_eq!(
            call(
                &s,
                "POST",
                "/people/_search",
                r#"{"query":{"multi_match":{"query":"x","nope":1}}}"#
            )
            .0,
            400
        );
        assert_eq!(
            call(
                &s,
                "POST",
                "/people/_search",
                r#"{"query":{"multi_match":{"query":"x","type":"cross_fields","fuzziness":1}}}"#
            )
            .0,
            400
        );
        // lenient: a value the field cannot hold matches nothing instead of failing
        assert_eq!(
            call(
                &s,
                "POST",
                "/people/_search",
                r#"{"query":{"match":{"age":{"query":"old"}}}}"#
            )
            .0,
            400
        );
        assert!(people(json!({"match": {"age": {"query": "old", "lenient": true}}})).is_empty());
        assert_eq!(
            people(json!({"match": {"age": {"query": "40", "lenient": true}}})),
            vec!["2"]
        );
        assert_eq!(
            people(json!({"multi_match": {"query": "smith", "fields": ["last", "age"], "lenient": true}})),
            vec!["1"]
        );
        // zero_terms_query: text that is only stop words matches nothing, or everything on request
        assert!(people(json!({"match": {"bio": {"query": "the of"}}})).is_empty());
        assert_eq!(
            people(json!({"match": {"bio": {"query": "the of", "zero_terms_query": "all"}}})).len(),
            3
        );
        assert_eq!(
            people(json!({"match": {"bio": {"query": "the actor", "zero_terms_query": "all"}}})),
            vec!["1"]
        );
        // geo_shape relations over shapes
        let shape = |relation: &str| {
            people(json!({"geo_shape": {"area": {"relation": relation,
                "shape": {"type": "envelope", "coordinates": [[1, 9], [9, 1]]}}}}))
        };
        assert_eq!(shape("intersects"), vec!["1", "2"]);
        assert_eq!(shape("disjoint"), vec!["3"]);
        assert_eq!(shape("within"), vec!["2"]);
        assert_eq!(shape("contains"), vec!["1"]);
        assert_eq!(
            call(
                &s,
                "POST",
                "/people/_search",
                r#"{"query":{"geo_shape":{"area":{"relation":"near","shape":{"type":"point","coordinates":[1,1]}}}}}"#
            )
            .0,
            400
        );
        // geo_shape and geo_polygon over points: documents 1..3 of `q` lie at latitudes 41..43 on longitude -70
        let around = json!({"type": "polygon", "coordinates": [[[-71, 40.5], [-69, 40.5], [-69, 43.5], [-71, 43.5], [-71, 40.5]]]});
        assert_eq!(
            ids("q", json!({"geo_shape": {"loc": {"shape": around.clone()}}})),
            vec!["1", "2", "3"]
        );
        assert_eq!(
            ids(
                "q",
                json!({"geo_shape": {"loc": {"shape": around, "relation": "disjoint"}}})
            ),
            vec!["4", "5", "6"]
        );
        assert_eq!(
            ids(
                "q",
                json!({"geo_polygon": {"loc": {"points": [[-71, 40.5], [-69, 40.5], [-70, 42.5]]}}})
            ),
            vec!["1", "2"]
        );
        // a shape stored in another document
        call(
            &s,
            "PUT",
            "/shapes/_doc/box?refresh=true",
            r#"{"shape":{"type":"envelope","coordinates":[[-71,42.5],[-69,40.5]]}}"#,
        );
        assert_eq!(
            ids(
                "q",
                json!({"geo_shape": {"loc": {"indexed_shape": {"index": "shapes", "id": "box"}}}})
            ),
            vec!["1", "2"]
        );
        assert_eq!(
            call(
                &s,
                "POST",
                "/q/_search",
                r#"{"query":{"geo_shape":{"loc":{"indexed_shape":{"index":"shapes","id":"nope"}}}}}"#
            )
            .0,
            400
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn pipeline_global_and_further_metric_aggregations() {
        let (s, dir) = server();
        seeded_options(&s);
        let aggs = |query: J, aggs: J| {
            let (st, r) = call(
                &s,
                "POST",
                "/q/_search",
                &json!({"size": 0, "query": query, "aggs": aggs}).to_string(),
            );
            assert_eq!(st, 200, "{r}");
            r["aggregations"].clone()
        };
        let all = json!({"match_all": {}});
        // by k: k0 holds documents 2, 4, 6 (n = 2 and 20, 4, 6), k1 holds 1, 3, 5
        let by = |subs: J| {
            let mut a = json!({"s": {"sum": {"field": "n"}}});
            a.as_object_mut().unwrap().extend(subs.as_object().unwrap().clone());
            json!({"terms": {"field": "k", "order": {"_key": "asc"}}, "aggs": a})
        };
        let r = aggs(
            all.clone(),
            json!({"by": by(json!({"share": {"normalize": {"buckets_path": "s", "method": "percent_of_sum"}}})),
            "h": {"histogram": {"field": "n", "interval": 20}, "aggs": {
                "s": {"sum": {"field": "n"}},
                "run": {"cumulative_sum": {"buckets_path": "s"}},
                "step": {"derivative": {"buckets_path": "s"}}}}}),
        );
        let b = &r["by"]["buckets"];
        assert_eq!((&b[0]["s"]["value"], &b[1]["s"]["value"]), (&json!(32.0), &json!(9.0)));
        assert_eq!(b[0]["share"]["value"], json!(32.0 / 41.0));
        // (all six documents have a value below 20, one of them 20 too)
        let h = &r["h"]["buckets"];
        assert_eq!(
            (&h[0]["run"]["value"], &h[1]["run"]["value"]),
            (&json!(41.0), &json!(63.0))
        );
        assert!(h[0].get("step").is_none());
        assert_eq!(h[1]["step"]["value"], json!(-19.0));
        // bucket_selector drops buckets; sibling pipelines summarize the rest of the level
        let r = aggs(
            all.clone(),
            json!({
            "by": by(json!({"big": {"bucket_selector": {"buckets_path": {"x": "s"}, "script": "params.x > 10"}}})),
            "plain": by(json!({})),
            "avg": {"avg_bucket": {"buckets_path": "plain>s"}},
            "top": {"max_bucket": {"buckets_path": "plain>s"}},
            "low": {"min_bucket": {"buckets_path": "plain>_count"}},
            "total": {"sum_bucket": {"buckets_path": "plain>s"}},
            "st": {"stats_bucket": {"buckets_path": "plain>s"}},
            "pct": {"percentiles_bucket": {"buckets_path": "plain>s", "percents": [50.0]}}}),
        );
        assert_eq!(r["by"]["buckets"].as_array().unwrap().len(), 1);
        assert_eq!(r["by"]["buckets"][0]["key"], json!("k0"));
        assert_eq!(r["avg"], json!({"value": 20.5}));
        assert_eq!(r["top"], json!({"value": 32.0, "keys": ["k0"]}));
        assert_eq!(r["low"], json!({"value": 3.0, "keys": ["k0", "k1"]}));
        assert_eq!(r["total"], json!({"value": 41.0}));
        assert_eq!(
            r["st"],
            json!({"count": 2, "min": 9.0, "max": 32.0, "avg": 20.5, "sum": 41.0})
        );
        assert_eq!(r["pct"]["values"]["50.0"], json!(32.0));
        let bad = |a: J| call(&s, "POST", "/q/_search", &json!({"size": 0, "aggs": a}).to_string()).0;
        assert_eq!(bad(json!({"x": {"cumulative_sum": {"buckets_path": "s"}}})), 400);
        assert_eq!(bad(json!({"x": {"avg_bucket": {"buckets_path": "nope>s"}}})), 400);
        // global ignores the query
        let r = aggs(
            json!({"term": {"k": "k1"}}),
            json!({
            "mine": {"value_count": {"field": "k"}},
            "everything": {"global": {}, "aggs": {"c": {"value_count": {"field": "k"}}, "by": {"terms": {"field": "k"}}}}}),
        );
        assert_eq!(r["mine"]["value"], json!(3));
        assert_eq!(
            (&r["everything"]["doc_count"], &r["everything"]["c"]["value"]),
            (&json!(6), &json!(6))
        );
        assert_eq!(r["everything"]["by"]["buckets"].as_array().unwrap().len(), 2);
        assert_eq!(
            bad(json!({"t": {"terms": {"field": "k"}, "aggs": {"g": {"global": {}}}}})),
            400
        );
        // the values of n are 1, 2, 20, 3, 4, 5, 6: median 4, absolute deviations 0 1 1 2 2 3 16
        let r = aggs(
            all.clone(),
            json!({
            "mad": {"median_absolute_deviation": {"field": "n"}},
            "box": {"boxplot": {"field": "n"}},
            "none": {"boxplot": {"field": "missing_field"}},
            "wavg": {"weighted_avg": {"value": {"script": "doc.n.value"}, "weight": {"script": "doc.n.value"}}},
            "wnone": {"weighted_avg": {"value": {"field": "n"}, "weight": {"field": "nope"}}},
            "wmiss": {"weighted_avg": {"value": {"field": "n"}, "weight": {"field": "nope", "missing": 2}}},
            "bounds": {"geo_bounds": {"field": "loc"}},
            "center": {"geo_centroid": {"field": "loc"}},
            "nowhere": {"geo_bounds": {"field": "elsewhere"}}}),
        );
        assert_eq!(r["mad"], json!({"value": 2.0}));
        assert_eq!(
            (&r["box"]["min"], &r["box"]["max"], &r["box"]["q2"]),
            (&json!(1.0), &json!(20.0), &json!(4.0))
        );
        assert_eq!(r["box"]["lower"], json!(1.0));
        assert!(r["box"]["upper"].as_f64().unwrap() <= 20.0 && r["box"]["q1"].as_f64().unwrap() < 4.0);
        assert_eq!(r["none"]["min"], json!("Infinity"));
        // the first value of each document is both value and weight: 91 / 21
        assert_eq!(r["wavg"]["value"], json!(91.0 / 21.0));
        assert_eq!(r["wnone"]["value"], J::Null);
        // (2 and 20 of one document, both with its weight)
        assert_eq!(r["wmiss"]["value"], json!(41.0 / 7.0));
        assert_eq!(
            r["bounds"],
            // (the coordinates of the doc values, as Elasticsearch aggregates them)
            {
                let (top, left) = crate::geo::quantize(46.0, -70.0);
                let (bottom, right) = crate::geo::quantize(41.0, -70.0);
                json!({"bounds": {"top_left": {"lat": top, "lon": left}, "bottom_right": {"lat": bottom, "lon": right}}})
            }
        );
        assert_eq!(
            r["center"],
            // the coordinates as doc values hold them (quantized), as Elasticsearch reports them
            json!({"location": {"lat": 43.49999998463318, "lon": -70.00000001862645}, "count": 6})
        );
        assert_eq!(r["nowhere"], json!({}));
        assert_eq!(bad(json!({"x": {"geo_bounds": {"field": "k"}}})), 400);
        // multi_terms: one bucket per combination of values
        let r = aggs(
            all,
            json!({"m": {"multi_terms": {"terms": [{"field": "k"}, {"field": "b"}], "order": {"_key": "desc"}},
            "aggs": {"mx": {"max": {"field": "n"}}}}}),
        );
        let b = &r["m"]["buckets"];
        assert_eq!(b.as_array().unwrap().len(), 2);
        assert_eq!(
            (&b[0]["key"], &b[0]["key_as_string"], &b[0]["doc_count"]),
            (&json!(["k1", false]), &json!("k1|false"), &json!(3))
        );
        assert_eq!(
            (&b[1]["key"], &b[1]["mx"]["value"]),
            (&json!(["k0", true]), &json!(20.0))
        );
        assert_eq!(r["m"]["sum_other_doc_count"], json!(0));
        assert_eq!(bad(json!({"m": {"multi_terms": {"terms": [{"field": "k"}]}}})), 400);
        assert_eq!(
            bad(json!({"m": {"weighted_avg": {"value": {"field": "n"}, "weight": {"field": "n"}}}})),
            400
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn mapping_options_and_declared_types() {
        let (s, dir) = server();
        let props = json!({
            "sf": {"type": "scaled_float", "scaling_factor": 100},
            "dn": {"type": "date_nanos"},
            "w": {"type": "wildcard"},
            "ck": {"type": "constant_keyword", "value": "prod"},
            "ul": {"type": "unsigned_long"},
            "mot": {"type": "match_only_text"},
            "kn": {"type": "keyword", "null_value": "NULL"},
            "nn": {"type": "long", "null_value": -1},
            "src": {"type": "text", "copy_to": ["all", "allk"], "fields": {"len": {"type": "token_count", "analyzer": "standard"}}},
            "all": {"type": "text"},
            "allk": {"type": "keyword"},
            "im": {"type": "long", "ignore_malformed": true},
            "df": {"type": "date", "format": "yyyy/MM/dd HH:mm:ss||epoch_millis"},
            "ni": {"type": "keyword", "index": false, "doc_values": false},
            "o": {"type": "object", "enabled": false},
            "kl": {"type": "keyword", "normalizer": "lc"},
            "bin": {"type": "binary"},
            "fl": {"type": "flattened"},
            "kna": {"type": "alias", "path": "kn"},
            "nest": {"type": "nested", "properties": {"x": {"type": "long"}}}
        });
        let (st, r) = call(
            &s,
            "PUT",
            "/m",
            &json!({"settings": {"analysis": {"normalizer": {"lc": {"type": "custom", "filter": ["lowercase", "asciifolding"]}}}},
                "mappings": {"dynamic": "strict", "_meta": {"v": 1}, "properties": props}})
            .to_string(),
        );
        assert_eq!(st, 200, "{r}");
        // the mapping prints what was declared
        let (_, r) = call(&s, "GET", "/m/_mapping", "");
        let m = &r["m"]["mappings"];
        assert_eq!((&m["_meta"], &m["dynamic"]), (&json!({"v": 1}), &json!("strict")));
        let p = &m["properties"];
        assert_eq!(p["sf"], json!({"type": "scaled_float", "scaling_factor": 100.0}));
        for (field, ty) in [
            ("dn", "date_nanos"),
            ("w", "wildcard"),
            ("ul", "unsigned_long"),
            ("mot", "match_only_text"),
            ("fl", "flattened"),
            ("bin", "binary"),
        ] {
            assert_eq!(p[field]["type"], json!(ty), "{field}");
        }
        assert_eq!(p["ck"], json!({"type": "constant_keyword", "value": "prod"}));
        assert_eq!(p["kn"], json!({"type": "keyword", "null_value": "NULL"}));
        assert_eq!(p["src"]["copy_to"], json!(["all", "allk"]));
        assert_eq!(
            p["src"]["fields"]["len"],
            json!({"type": "token_count", "analyzer": "standard"})
        );
        assert_eq!(p["im"]["ignore_malformed"], json!(true));
        assert_eq!(p["ni"], json!({"type": "keyword", "doc_values": false, "index": false}));
        assert_eq!(p["o"], json!({"type": "object", "enabled": false}));
        assert_eq!(p["kl"]["normalizer"], json!("lc"));
        assert_eq!(p["kna"], json!({"type": "alias", "path": "kn"}));
        assert_eq!(p["nest"]["type"], json!("nested"));
        assert_eq!(p["nest"]["properties"]["x"]["type"], json!("long"));
        let doc = json!({
            "sf": 1.239, "dn": "2026-01-01T00:00:00.123456789Z", "w": "hello world", "ul": 123, "mot": "some text",
            "kn": null, "nn": [null, 5], "src": "copied words here", "im": "oops", "df": "2026/01/02 03:04:05",
            "ni": "a", "o": {"x": {"y": 1}}, "kl": "MiXéD", "bin": "aGVsbG8=",
            "fl": {"a": {"b": "deep", "n": 7}, "tags": ["t1", "t2"]}, "nest": [{"x": 1}, {"x": 2}]
        });
        let (st, r) = call(&s, "PUT", "/m/_doc/1?refresh=true", &doc.to_string());
        assert_eq!(st, 201, "{r}");
        let count = |q: J| {
            let (st, r) = call(&s, "POST", "/m/_search", &json!({"query": q}).to_string());
            assert_eq!(st, 200, "{r}");
            r["hits"]["total"]["value"].as_u64().unwrap()
        };
        // null_value: an explicit null is searchable as the substitute, and through the alias too
        assert_eq!(count(json!({"term": {"kn": "NULL"}})), 1);
        assert_eq!(count(json!({"term": {"kna": "NULL"}})), 1);
        assert_eq!(count(json!({"terms": {"nn": [-1]}})), 1);
        assert_eq!(count(json!({"term": {"nn": 5}})), 1);
        // copy_to: into a text field and a keyword field
        assert_eq!(count(json!({"match": {"all": "copied"}})), 1);
        assert_eq!(count(json!({"term": {"allk": "copied words here"}})), 1);
        assert_eq!(count(json!({"range": {"src.len": {"gte": 3, "lte": 3}}})), 1);
        // the date is read by the format of the field, and nothing else is accepted
        assert_eq!(
            count(json!({"range": {"df": {"gte": "2026/01/02 00:00:00", "lt": "2026/01/03 00:00:00"}}})),
            1
        );
        assert_eq!(call(&s, "PUT", "/m/_doc/x", r#"{"df":"2026-01-02"}"#).0, 400);
        assert_eq!(
            call(&s, "PUT", "/m/_doc/x?refresh=true", r#"{"df":1767312000000}"#).0,
            201
        );
        // normalizer: the stored and the searched value are both normalized
        assert_eq!(count(json!({"term": {"kl": "MIXED"}})), 1);
        let (_, r) = call(
            &s,
            "POST",
            "/m/_search",
            r#"{"size":0,"aggs":{"k":{"terms":{"field":"kl"}}}}"#,
        );
        assert_eq!(r["aggregations"]["k"]["buckets"][0]["key"], json!("mixed"));
        // scaled_float keeps two decimals with factor 100
        assert_eq!(count(json!({"range": {"sf": {"gte": 1.24, "lte": 1.24}}})), 1);
        // the malformed value is left out and reported; the constant belongs to every document
        let (_, r) = call(&s, "POST", "/m/_search", r#"{"query":{"ids":{"values":["1"]}}}"#);
        assert_eq!(r["hits"]["hits"][0]["_ignored"], json!(["im"]));
        assert_eq!(count(json!({"exists": {"field": "im"}})), 0);
        assert_eq!(count(json!({"term": {"ck": "prod"}})), 2);
        assert_eq!(call(&s, "PUT", "/m/_doc/y", r#"{"ck":"dev"}"#).0, 400);
        assert_eq!(call(&s, "PUT", "/m/_doc/y", r#"{"ck":"prod"}"#).0, 201);
        // a disabled object and a binary field stay in _source only; an alias cannot be written
        assert_eq!(count(json!({"exists": {"field": "o.x.y"}})), 0);
        assert_eq!(
            call(&s, "GET", "/m/_doc/1", "").1["_source"]["o"],
            json!({"x": {"y": 1}})
        );
        assert_eq!(call(&s, "PUT", "/m/_doc/z", r#"{"kna":"v"}"#).0, 400);
        assert_eq!(call(&s, "PUT", "/m/_doc/z", r#"{"unknown":1}"#).0, 400);
        // flattened: every leaf is a keyword of the field and of its key
        assert_eq!(count(json!({"term": {"fl.a.b": "deep"}})), 1);
        assert_eq!(count(json!({"term": {"fl.a.n": "7"}})), 1);
        assert_eq!(count(json!({"term": {"fl": "t2"}})), 1);
        assert_eq!(count(json!({"terms": {"fl.tags": ["t1", "zz"]}})), 1);
        assert_eq!(count(json!({"term": {"fl.a.b": "t1"}})), 0);
        assert_eq!(count(json!({"exists": {"field": "fl"}})), 1);
        assert_eq!(count(json!({"exists": {"field": "fl.a"}})), 0);
        let (_, r) = call(&s, "GET", "/m/_mapping", "");
        assert_eq!(r["m"]["mappings"]["properties"]["fl"], json!({"type": "flattened"}));
        // field capabilities report declared types and leave the internals out
        let (_, r) = call(&s, "GET", "/m/_field_caps?fields=*", "");
        assert!(r["fields"]["sf"].get("scaled_float").is_some());
        assert!(r["fields"]["fl"].get("flattened").is_some());
        assert!(r["fields"].get("fl.a.b").is_none());
        assert!(r["fields"]["kna"].get("keyword").is_some());
        // a normalizer must exist
        let (st, _) = call(
            &s,
            "PUT",
            "/bad",
            r#"{"mappings":{"properties":{"k":{"type":"keyword","normalizer":"nope"}}}}"#,
        );
        assert_eq!(st, 400);
        assert_eq!(
            call(
                &s,
                "PUT",
                "/bad2",
                r#"{"mappings":{"properties":{"a":{"type":"alias","path":"zz"}}}}"#
            )
            .0,
            400
        );
        assert_eq!(
            call(
                &s,
                "PUT",
                "/bad3",
                r#"{"mappings":{"properties":{"a":{"type":"scaled_float"}}}}"#
            )
            .0,
            400
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn scripted_updates_and_stored_scripts() {
        let (s, dir) = server();
        call(&s, "PUT", "/su/_doc/1?refresh=true", r#"{"n":1,"tags":["a"],"k":"a"}"#);
        let update = |id: &str, body: J| call(&s, "POST", &format!("/su/_update/{id}?refresh=true"), &body.to_string());
        let source = |id: &str| call(&s, "GET", &format!("/su/_doc/{id}"), "").1["_source"].clone();
        // the script changes the document; parameters come with it
        let (st, r) = update(
            "1",
            json!({"script": {"source": "ctx._source.n += params.by; ctx._source.tags.add('b')", "params": {"by": 2}}}),
        );
        assert_eq!((st, &r["result"], &r["_version"]), (200, &json!("updated"), &json!(2)));
        assert_eq!(source("1"), json!({"n": 3, "tags": ["a", "b"], "k": "a"}));
        // ctx.op: nothing happens, or the document goes
        assert_eq!(
            update("1", json!({"script": "ctx.op = 'noop'"})).1["result"],
            json!("noop")
        );
        assert_eq!(
            update("1", json!({"script": "ctx.op = 'none'; ctx._source.n = 99"})).1["result"],
            json!("noop")
        );
        assert_eq!(source("1")["n"], json!(3));
        assert_eq!(
            update("1", json!({"script": "if (ctx._source.n > 2) { ctx.op = 'delete' }"})).1["result"],
            json!("deleted")
        );
        assert_eq!(call(&s, "GET", "/su/_doc/1", "").0, 404);
        // upsert: the document is created as given; the script runs on the next update
        let up = json!({"script": "ctx._source.n += 1", "upsert": {"n": 10}});
        assert_eq!(update("2", up.clone()).1["result"], json!("created"));
        assert_eq!(source("2"), json!({"n": 10}));
        assert_eq!(update("2", up).1["result"], json!("updated"));
        assert_eq!(source("2"), json!({"n": 11}));
        // scripted_upsert: the script shapes the new document too
        let (_, r) = update(
            "3",
            json!({"scripted_upsert": true, "upsert": {},
            "script": "ctx._source.n = (ctx._source.n ?: 0) + 5; ctx._source.made = ctx.op"}),
        );
        assert_eq!(r["result"], json!("created"));
        assert_eq!(source("3"), json!({"n": 5, "made": "create"}));
        // errors
        assert_eq!(update("404", json!({"script": "ctx._source.n = 1"})).0, 404);
        let (st, e) = update("2", json!({"script": "ctx._source.n +="}));
        assert_eq!((st, &e["error"]["type"]), (400, &json!("illegal_argument_exception")));
        assert_eq!(e["error"]["caused_by"]["reason"], json!("compile error"));
        let (st, e) = update("2", json!({"script": "ctx._source.nope.deep = 1"}));
        assert_eq!((st, &e["error"]["type"]), (400, &json!("illegal_argument_exception")));
        assert_eq!(e["error"]["reason"], json!("failed to execute script"));
        assert_eq!(e["error"]["caused_by"]["type"], json!("script_exception"));
        // (an `op` an update does not know leaves the document as it is)
        assert_eq!(
            update("2", json!({"script": "ctx.op = 'explode'"})).1["result"],
            json!("noop")
        );
        assert_eq!(source("2"), json!({"n": 11}));
        // stored scripts
        let put = call(
            &s,
            "PUT",
            "/_scripts/inc",
            r#"{"script":{"lang":"painless","source":"ctx._source.n += params.by"}}"#,
        );
        assert_eq!(put.1, json!({"acknowledged": true}));
        assert_eq!(
            call(&s, "GET", "/_scripts/inc", "").1,
            json!({"_id": "inc", "found": true, "script": {"lang": "painless", "source": "ctx._source.n += params.by"}})
        );
        assert_eq!(
            update("2", json!({"script": {"id": "inc", "params": {"by": 9}}})).1["result"],
            json!("updated")
        );
        assert_eq!(source("2"), json!({"n": 20}));
        // (it is compiled where it is said what for, as in Elasticsearch)
        let bad = r#"{"script":{"lang":"painless","source":"1 +"}}"#;
        assert_eq!(call(&s, "PUT", "/_scripts/bad/update", bad).0, 400);
        assert_eq!(call(&s, "PUT", "/_scripts/bad", bad).0, 200);
        assert_eq!(call(&s, "DELETE", "/_scripts/inc", "").0, 200);
        assert_eq!(call(&s, "GET", "/_scripts/inc", "").0, 404);
        assert_eq!(call(&s, "DELETE", "/_scripts/inc", "").0, 404);
        let r = update("2", json!({"script": {"id": "inc"}}));
        assert_eq!(
            (r.0, &r.1["error"]["reason"]),
            (400, &json!("failed to execute script"))
        );
        // in a bulk request, per item
        let bulk = "{\"update\":{\"_index\":\"su\",\"_id\":\"2\"}}\n{\"script\":{\"source\":\"ctx._source.n = 1\"}}\n{\"update\":{\"_index\":\"su\",\"_id\":\"3\"}}\n{\"script\":\"ctx.op = 'delete'\"}\n";
        let (_, r) = call(&s, "POST", "/_bulk?refresh=true", bulk);
        assert_eq!(
            (&r["items"][0]["update"]["result"], &r["items"][1]["update"]["result"]),
            (&json!("updated"), &json!("deleted"))
        );
        assert_eq!(source("2"), json!({"n": 1}));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn by_query_operations_with_scripts() {
        let (s, dir) = server();
        let mut bulk = String::new();
        for (i, k) in ["a", "b", "c", "a"].iter().enumerate() {
            bulk.push_str(&format!(
                "{{\"index\":{{\"_index\":\"bq\",\"_id\":\"{i}\"}}}}\n{{\"k\":\"{k}\",\"n\":{i}}}\n"
            ));
        }
        call(&s, "POST", "/_bulk?refresh=true", &bulk);
        // one script: change some documents, delete others, leave the rest
        let script = "if (ctx._source.k == 'a') { ctx._source.n += 100 } else if (ctx._source.k == 'b') { ctx.op = 'delete' } else { ctx.op = 'noop' }";
        let (st, r) = call(
            &s,
            "POST",
            "/bq/_update_by_query?refresh=true",
            &json!({"script": {"source": script}}).to_string(),
        );
        assert_eq!(st, 200, "{r}");
        assert_eq!(
            (&r["total"], &r["updated"], &r["deleted"], &r["noops"]),
            (&json!(4), &json!(2), &json!(1), &json!(1))
        );
        assert_eq!(
            call(&s, "GET", "/bq/_doc/0", "").1["_source"],
            json!({"k": "a", "n": 100})
        );
        assert_eq!(call(&s, "GET", "/bq/_doc/1", "").0, 404);
        assert_eq!(
            call(&s, "GET", "/bq/_doc/2", "").1["_source"],
            json!({"k": "c", "n": 2})
        );
        assert_eq!(
            call(&s, "POST", "/bq/_update_by_query", r#"{"script":"ctx._source.n +="}"#).0,
            400
        );
        // reindex: the script may change the document, its id, or drop it
        let script = "if (ctx._source.k == 'c') { ctx.op = 'noop' } else { ctx._source.copied = true; ctx._id = 'x-' + ctx._id }";
        let (st, r) = call(
            &s,
            "POST",
            "/_reindex?refresh=true",
            &json!({"source": {"index": "bq"}, "dest": {"index": "bq2"}, "script": {"source": script}}).to_string(),
        );
        assert_eq!(st, 200, "{r}");
        assert_eq!(
            (&r["total"], &r["created"], &r["noops"]),
            (&json!(3), &json!(2), &json!(1))
        );
        assert_eq!(
            call(&s, "GET", "/bq2/_doc/x-0", "").1["_source"],
            json!({"k": "a", "n": 100, "copied": true})
        );
        assert_eq!(call(&s, "GET", "/bq2/_doc/0", "").0, 404);
        assert_eq!(call(&s, "GET", "/bq2/_count", "").1["count"], json!(2));
        // a stored script works here too
        call(
            &s,
            "PUT",
            "/_scripts/mark",
            r#"{"script":{"lang":"painless","source":"ctx._source.mark = params.m"}}"#,
        );
        let (_, r) = call(
            &s,
            "POST",
            "/bq2/_update_by_query?refresh=true",
            r#"{"script":{"id":"mark","params":{"m":7}}}"#,
        );
        assert_eq!(r["updated"], json!(2));
        assert_eq!(call(&s, "GET", "/bq2/_doc/x-3", "").1["_source"]["mark"], json!(7));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn ip_fields() {
        let (s, dir) = server();
        let put = |path: &str, body: J| call(&s, "PUT", path, &body.to_string());
        // parameters: unknown ones and a null_value that is not an address are refused, defaults are not printed
        let bad = |def: J| put("/bad", json!({"mappings": {"properties": {"ip": def}}})).0;
        assert_eq!(bad(json!({"type": "ip", "null_value": "nope"})), 400);
        assert_eq!(bad(json!({"type": "ip", "normalizer": "lowercase"})), 400);
        let (st, r) = put(
            "/ips",
            json!({"settings": {"number_of_shards": 2}, "mappings": {"properties": {
                "ip": {"type": "ip", "doc_values": true, "index": "true"},
                "ipn": {"type": "ip", "null_value": "0.0.0.0"},
                "ipm": {"type": "ip", "ignore_malformed": true},
                "n": {"type": "long"},
                "k": {"type": "keyword"}
            }}}),
        );
        assert_eq!(st, 200, "{r}");
        let p = &call(&s, "GET", "/ips/_mapping", "").1["ips"]["mappings"]["properties"];
        assert_eq!(p["ip"], json!({"type": "ip"}));
        assert_eq!(p["ipn"], json!({"type": "ip", "null_value": "0.0.0.0"}));
        assert_eq!(p["ipm"], json!({"type": "ip", "ignore_malformed": true}));
        assert_eq!(
            put("/ips/_mapping", json!({"properties": {"ip": {"type": "keyword"}}})).0,
            400
        );

        let docs = [
            json!({"ip": "1.2.3.4", "n": 1, "k": "a"}),
            json!({"ip": ["2001:DB8::1", "10.0.0.1", "10.0.0.1"], "n": 2, "k": "b"}),
            json!({"ip": "::ffff:1.2.3.5", "n": 3, "k": "a"}),
            json!({"ipn": null, "ipm": "bad", "n": 4, "k": "b"}),
            json!({"ip": "10.0.0.1", "ipm": ["9.9.9.9", "x", "::1"], "n": 5, "k": "c"}),
            json!({"ip": "fe80::1%eth0", "n": 6, "k": "c"}),
            json!({"ip": "::", "ipn": "8.8.8.8", "n": 7}),
        ];
        for (i, d) in docs.iter().enumerate() {
            // two segments per shard: the first half is refreshed on its own
            let refresh = if i == 3 || i == docs.len() - 1 {
                "?refresh=true"
            } else {
                ""
            };
            let (st, r) = put(&format!("/ips/_doc/{}{refresh}", i + 1), d.clone());
            assert_eq!(st, 201, "{r}");
        }
        // a value that is not an address fails the document, `_source` is kept as written
        for v in [json!("010.1.1.1"), json!("1.2.3.4/24"), json!(12), json!({"a": 1})] {
            let (st, r) = put("/ips/_doc/x", json!({"ip": v}));
            assert_eq!(
                (st, &r["error"]["type"]),
                (400, &json!("document_parsing_exception")),
                "{r}"
            );
        }
        assert_eq!(
            call(&s, "GET", "/ips/_doc/2", "").1["_source"]["ip"],
            json!(["2001:DB8::1", "10.0.0.1", "10.0.0.1"])
        );

        let search = |body: J| {
            let (st, r) = call(&s, "POST", "/ips/_search", &body.to_string());
            assert_eq!(st, 200, "{body} -> {r}");
            r
        };
        let ids = |query: J| -> Vec<String> {
            let r = search(json!({"query": query, "sort": ["n"], "_source": false, "size": 20}));
            let hits = r["hits"]["hits"].as_array().unwrap();
            hits.iter().map(|h| h["_id"].as_str().unwrap().to_string()).collect()
        };
        let status = |body: J| call(&s, "POST", "/ips/_search", &body.to_string()).0;
        // term: an address in any spelling, or a CIDR block; a constant score
        assert_eq!(ids(json!({"term": {"ip": "1.2.3.4"}})), ["1"]);
        assert_eq!(ids(json!({"term": {"ip": "::ffff:1.2.3.4"}})), ["1"]);
        assert_eq!(ids(json!({"term": {"ip": "1.2.3.77/24"}})), ["1", "3"]);
        assert_eq!(ids(json!({"term": {"ip": "2001:db8::/32"}})), ["2"]);
        assert_eq!(ids(json!({"term": {"ip": "0.0.0.0/0"}})), ["1", "2", "3", "5"]);
        assert_eq!(ids(json!({"term": {"ip": "::/0"}})), ["1", "2", "3", "5", "6", "7"]);
        assert_eq!(ids(json!({"term": {"ipn": "0.0.0.0"}})), ["4"]);
        assert_eq!(ids(json!({"term": {"ipm": "::1"}})), ["5"]);
        assert_eq!(ids(json!({"match": {"ip": "FE80:0:0::1"}})), ["6"]);
        let r = search(json!({"query": {"term": {"ip": {"value": "1.2.3.4", "boost": 3}}}}));
        assert_eq!(r["hits"]["max_score"], json!(3.0));
        assert_eq!(
            ids(json!({"terms": {"ip": ["1.2.3.4", "10.0.0.0/8", "fe80::1"]}})),
            ["1", "2", "5", "6"]
        );
        // range: addresses compare as numbers, IPv4 inside the IPv6 space
        assert_eq!(
            ids(json!({"range": {"ip": {"gte": "1.2.3.4", "lt": "10.0.0.1"}}})),
            ["1", "3"]
        );
        assert_eq!(ids(json!({"range": {"ip": {"gt": "10.0.0.1"}}})), ["2", "6"]);
        assert_eq!(ids(json!({"range": {"ip": {"lte": "::"}}})), ["7"]);
        assert_eq!(ids(json!({"exists": {"field": "ip"}})), ["1", "2", "3", "5", "6", "7"]);
        assert_eq!(
            ids(json!({"query_string": {"query": "ip:\"1.2.3.0/24\" OR ip:[fe80\\:\\: TO *]"}})),
            ["1", "3", "6"]
        );
        // what is not an address, and the queries that need terms, fail the request
        for q in [
            json!({"term": {"ip": "nope"}}),
            json!({"term": {"ip": "1.2.3.4/33"}}),
            json!({"term": {"ip": "::ffff:1.2.3.0/120"}}),
            json!({"range": {"ip": {"gte": "10.0.0.0/8"}}}),
            json!({"prefix": {"ip": "1.2"}}),
            json!({"wildcard": {"ip": "1.2*"}}),
            json!({"fuzzy": {"ip": "1.2.3.4"}}),
        ] {
            assert_eq!(status(json!({"query": q})), 400, "{q}");
        }
        assert!(ids(json!({"match": {"ip": {"query": "nope", "lenient": true}}})).is_empty());

        // sorting by address; sort values, `fields` and doc values print the canonical form
        let sorted = |sort: J, extra: J| -> Vec<(String, J)> {
            let mut body = json!({"sort": [sort, {"n": "asc"}], "_source": false, "size": 20});
            for (k, v) in extra.as_object().unwrap() {
                body[k] = v.clone();
            }
            let r = search(body);
            let hits = r["hits"]["hits"].as_array().unwrap();
            hits.iter()
                .map(|h| (h["_id"].as_str().unwrap().to_string(), h["sort"][0].clone()))
                .collect()
        };
        let pairs =
            |list: &[(&str, J)]| -> Vec<(String, J)> { list.iter().map(|(i, v)| (i.to_string(), v.clone())).collect() };
        assert_eq!(
            sorted(json!({"ip": "asc"}), json!({})),
            pairs(&[
                ("7", json!("::")),
                ("1", json!("1.2.3.4")),
                ("3", json!("1.2.3.5")),
                ("2", json!("10.0.0.1")),
                ("5", json!("10.0.0.1")),
                ("6", json!("fe80::1")),
                ("4", J::Null)
            ])
        );
        assert_eq!(
            sorted(json!({"ip": {"order": "desc", "missing": "_first"}}), json!({}))[..3],
            pairs(&[("4", J::Null), ("6", json!("fe80::1")), ("2", json!("2001:db8::1"))])[..]
        );
        assert_eq!(
            sorted(json!({"ip": "asc"}), json!({"search_after": ["::FFFF:1.2.3.5", 3]})),
            pairs(&[
                ("2", json!("10.0.0.1")),
                ("5", json!("10.0.0.1")),
                ("6", json!("fe80::1")),
                ("4", J::Null)
            ])
        );
        assert_eq!(status(json!({"sort": [{"ip": "asc"}], "search_after": ["nope"]})), 400);
        assert_eq!(
            status(json!({"sort": [{"ip": {"order": "asc", "missing": "5.5.5.5"}}]})),
            400
        );
        let r = search(
            json!({"query": {"ids": {"values": ["2", "4", "5"]}}, "sort": ["n"], "_source": false,
            "fields": ["ip", "ipn"], "docvalue_fields": ["ipm"]}),
        );
        let fields: Vec<&J> = r["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| &h["fields"])
            .collect();
        assert_eq!(fields[0], &json!({"ip": ["2001:db8::1", "10.0.0.1", "10.0.0.1"]}));
        assert_eq!(fields[1], &json!({"ipn": ["0.0.0.0"]}));
        assert_eq!(fields[2], &json!({"ip": ["10.0.0.1"], "ipm": ["::1", "9.9.9.9"]}));
        assert_eq!(r["hits"]["hits"][1]["_ignored"], json!(["ipm"]));
        assert_eq!(
            status(json!({"docvalue_fields": [{"field": "ip", "format": "x"}]})),
            400
        );

        // aggregations: the same before and after the segments of a shard are merged
        let aggs = || {
            search(json!({"size": 0, "aggs": {
                "t": {"terms": {"field": "ip", "missing": "7.7.7.7", "exclude": ["::"]}},
                "c": {"cardinality": {"field": "ip"}},
                "v": {"value_count": {"field": "ip"}},
                "m": {"missing": {"field": "ip"}},
                "r": {"ip_range": {"field": "ip", "ranges": [{"from": "11.0.0.0"}, {"mask": "10.1.2.3/8"}, {"to": "10.0.0.0"}]},
                    "aggs": {"k": {"terms": {"field": "k"}}}},
                "rk": {"ip_range": {"field": "ip", "keyed": true, "ranges": [{"mask": "::/0"}, {"key": "low", "to": "2.0.0.0"}]}},
                "p4": {"ip_prefix": {"field": "ip", "prefix_length": 8}},
                "p6": {"ip_prefix": {"field": "ip", "prefix_length": 16, "is_ipv6": true, "append_prefix_length": true, "keyed": true}},
                "comp": {"composite": {"sources": [{"i": {"terms": {"field": "ipn"}}}], "after": {"i": "0.0.0.0"}}}
            }}))["aggregations"]
                .clone()
        };
        let a = aggs();
        let keys: Vec<(&J, &J)> = a["t"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| (&b["key"], &b["doc_count"]))
            .collect();
        assert_eq!(
            keys,
            [
                (&json!("10.0.0.1"), &json!(2)),
                (&json!("1.2.3.4"), &json!(1)),
                (&json!("1.2.3.5"), &json!(1)),
                (&json!("7.7.7.7"), &json!(1)),
                (&json!("2001:db8::1"), &json!(1)),
                (&json!("fe80::1"), &json!(1))
            ]
        );
        assert_eq!(
            (&a["c"]["value"], &a["v"]["value"], &a["m"]["doc_count"]),
            (&json!(6), &json!(7), &json!(1))
        );
        // ranges come back ordered by their bounds; a document counts once per range
        let r = a["r"]["buckets"].as_array().unwrap();
        assert_eq!(
            r[0],
            json!({"key": "*-10.0.0.0", "to": "10.0.0.0", "doc_count": 3,
            "k": {"doc_count_error_upper_bound": 0, "sum_other_doc_count": 0, "buckets": [{"key": "a", "doc_count": 2}]}})
        );
        assert_eq!(
            (&r[1]["key"], &r[1]["from"], &r[1]["to"], &r[1]["doc_count"]),
            (&json!("10.1.2.3/8"), &json!("10.0.0.0"), &json!("11.0.0.0"), &json!(2))
        );
        assert_eq!(
            (&r[2]["key"], &r[2]["from"], &r[2]["doc_count"]),
            (&json!("11.0.0.0-*"), &json!("11.0.0.0"), &json!(2))
        );
        assert_eq!(
            a["rk"]["buckets"],
            json!({"::/0": {"doc_count": 6}, "low": {"to": "2.0.0.0", "doc_count": 3}})
        );
        // IPv4 networks are cut from the last four bytes of every address
        assert_eq!(
            a["p4"]["buckets"],
            json!([
                {"key": "0.0.0.0", "netmask": "255.0.0.0", "doc_count": 3, "is_ipv6": false, "prefix_length": 8},
                {"key": "1.0.0.0", "netmask": "255.0.0.0", "doc_count": 2, "is_ipv6": false, "prefix_length": 8},
                {"key": "10.0.0.0", "netmask": "255.0.0.0", "doc_count": 2, "is_ipv6": false, "prefix_length": 8}
            ])
        );
        assert_eq!(
            a["p6"]["buckets"],
            json!({
                "::/16": {"doc_count": 5, "is_ipv6": true, "prefix_length": 16},
                "2001::/16": {"doc_count": 1, "is_ipv6": true, "prefix_length": 16},
                "fe80::/16": {"doc_count": 1, "is_ipv6": true, "prefix_length": 16}
            })
        );
        assert_eq!(
            a["comp"],
            json!({"after_key": {"i": "8.8.8.8"}, "buckets": [{"key": {"i": "8.8.8.8"}, "doc_count": 1}]})
        );
        assert_eq!(call(&s, "POST", "/ips/_forcemerge?max_num_segments=1", "").0, 200);
        call(&s, "POST", "/ips/_refresh", "");
        assert_eq!(aggs(), a);
        assert_eq!(ids(json!({"term": {"ip": "10.0.0.0/8"}})), ["2", "5"]);
        // aggregations over numbers refuse the field; ip aggregations refuse other fields and bad arguments
        for agg in [
            json!({"min": {"field": "ip"}}),
            json!({"histogram": {"field": "ip", "interval": 1}}),
            json!({"terms": {"field": "ip", "include": "10.*"}}),
            json!({"terms": {"field": "ip", "missing": "nope"}}),
            json!({"ip_range": {"field": "k", "ranges": [{"to": "::1"}]}}),
            json!({"ip_range": {"field": "ip", "ranges": [{"from": "nope"}]}}),
            json!({"ip_range": {"field": "ip", "ranges": []}}),
            json!({"ip_prefix": {"field": "ip", "prefix_length": 33}}),
            json!({"ip_prefix": {"field": "n", "prefix_length": 8}}),
        ] {
            assert_eq!(status(json!({"size": 0, "aggs": {"x": agg}})), 400, "{agg}");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn range_fields() {
        let (s, dir) = server();
        let put = |path: &str, body: J| call(&s, "PUT", path, &body.to_string());
        // parameters: unknown ones are refused, defaults are not printed, `coerce` is printed when given
        let bad = |def: J| put("/bad", json!({"mappings": {"properties": {"r": def}}})).0;
        assert_eq!(bad(json!({"type": "integer_range", "null_value": 1})), 400);
        assert_eq!(bad(json!({"type": "ip_range", "format": "yyyy"})), 400);
        assert_eq!(bad(json!({"type": "long_range", "coerce": "maybe"})), 400);
        let sorted =
            json!({"settings": {"index.sort.field": "r"}, "mappings": {"properties": {"r": {"type": "long_range"}}}});
        assert_eq!(put("/bad", sorted).0, 400);
        let (st, r) = put(
            "/rg",
            json!({"settings": {"number_of_shards": 2}, "mappings": {"properties": {
                "ir": {"type": "integer_range", "index": true, "store": "false"},
                "lr": {"type": "long_range", "coerce": true},
                "fr": {"type": "float_range"},
                "dt": {"type": "date_range", "format": "strict_date_optional_time||epoch_millis"},
                "ipr": {"type": "ip_range"},
                "ni": {"type": "double_range", "index": false},
                "n": {"type": "long"}
            }}}),
        );
        assert_eq!(st, 200, "{r}");
        let p = &call(&s, "GET", "/rg/_mapping", "").1["rg"]["mappings"]["properties"];
        assert_eq!(p["ir"], json!({"type": "integer_range"}));
        assert_eq!(p["lr"], json!({"type": "long_range", "coerce": true}));
        assert_eq!(p["dt"], json!({"type": "date_range"}));
        assert_eq!(p["ni"], json!({"type": "double_range", "index": false}));

        let docs = [
            json!({"n": 1, "ir": {"gte": 1, "lte": 10}, "lr": {"gt": 5, "lt": 10}, "fr": {"gte": 1.5, "lt": 2.5},
                   "dt": {"gte": "2020-01-01", "lte": "2020-12-31"}, "ipr": "10.0.0.0/8"}),
            json!({"n": 2, "ir": {"gte": "5", "lte": "20"}, "ipr": {"gte": "192.168.0.1", "lte": "192.168.0.200"}}),
            json!({"n": 3, "ir": [{"gte": 1, "lte": 2}, {"gte": 100, "lte": 200}],
                   "ipr": ["::1/128", {"gt": "10.0.0.1", "lt": "10.0.0.9"}]}),
            json!({"n": 4, "ir": {}, "lr": {"gte": null, "lte": 5}, "ipr": null, "dt": {"gt": "2020-06-01"}}),
            json!({"n": 5, "fr": {"gte": -1, "lt": 0}, "ni": {"gte": 1, "lte": 2}}),
        ];
        for (i, d) in docs.iter().enumerate() {
            // two segments per shard: the first documents are refreshed on their own
            let refresh = if i == 2 || i == docs.len() - 1 {
                "?refresh=true"
            } else {
                ""
            };
            let (st, r) = put(&format!("/rg/_doc/{}{refresh}", i + 1), d.clone());
            assert_eq!(st, 201, "{r}");
        }
        // a value that is not a range fails the document
        for d in [
            json!({"ir": {"gte": 10, "lte": 5}}),
            json!({"ir": {"gt": 5, "lt": 6}}),
            json!({"ir": 5}),
            json!({"ir": {"from": 1}}),
            json!({"dt": {"gte": "now-1d"}}),
            json!({"ipr": "10.0.0.1"}),
            json!({"ipr": {"gt": "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"}}),
        ] {
            let (st, r) = put("/rg/_doc/x", d);
            assert_eq!(
                (st, &r["error"]["type"]),
                (400, &json!("document_parsing_exception")),
                "{r}"
            );
        }
        assert_eq!(
            call(&s, "GET", "/rg/_doc/2", "").1["_source"]["ir"],
            json!({"gte": "5", "lte": "20"})
        );

        let search = |body: J| {
            let (st, r) = call(&s, "POST", "/rg/_search", &body.to_string());
            assert_eq!(st, 200, "{body} -> {r}");
            r
        };
        let ids = |query: J| -> Vec<String> {
            let r = search(json!({"query": query, "sort": ["n"], "_source": false, "size": 20}));
            let hits = r["hits"]["hits"].as_array().unwrap();
            hits.iter().map(|h| h["_id"].as_str().unwrap().to_string()).collect()
        };
        let status = |body: J| call(&s, "POST", "/rg/_search", &body.to_string()).0;
        let none: [&str; 0] = [];
        let checks = |merged: bool| {
            // term: a point inside one of the ranges of the document
            assert_eq!(ids(json!({"term": {"ir": 1}})), ["1", "3", "4"], "merged: {merged}");
            assert_eq!(ids(json!({"term": {"ir": "150"}})), ["3", "4"]);
            assert_eq!(ids(json!({"terms": {"ir": [20, 150]}})), ["2", "3", "4"]);
            assert_eq!(ids(json!({"term": {"lr": 6}})), ["1"]);
            assert_eq!(ids(json!({"term": {"lr": 5}})), ["4"]);
            assert_eq!(ids(json!({"term": {"lr": 10}})), none);
            // `lt 0` of a float range ends below both zeros
            assert_eq!(ids(json!({"term": {"fr": 0}})), none);
            assert_eq!(ids(json!({"term": {"fr": -0.5}})), ["5"]);
            assert_eq!(ids(json!({"term": {"fr": 2.4999998}})), ["1"]);
            // dates round by the side of the bound: `lte` to the end of the day, `gt` past it
            assert_eq!(ids(json!({"term": {"dt": "2020-12-31T23:59:59.999Z"}})), ["1", "4"]);
            assert_eq!(ids(json!({"term": {"dt": "2020-06-01T23:59:59.999Z"}})), ["1"]);
            assert_eq!(ids(json!({"term": {"dt": "2020-06-02"}})), ["1", "4"]);
            assert_eq!(ids(json!({"term": {"ipr": "10.0.0.2"}})), ["1", "3"]);
            assert_eq!(ids(json!({"term": {"ipr": "10.0.0.1"}})), ["1"]);
            assert_eq!(ids(json!({"match": {"ipr": "0:0::1"}})), ["3"]);
            assert_eq!(ids(json!({"exists": {"field": "ipr"}})), ["1", "2", "3"]);
            // range: by relation; a multi-valued document matches by any one of its ranges
            assert_eq!(ids(json!({"range": {"ir": {"gte": 3, "lte": 4}}})), ["1", "4"]);
            assert_eq!(
                ids(json!({"range": {"ir": {"gte": 3, "lte": 4, "relation": "within"}}})),
                none
            );
            assert_eq!(
                ids(json!({"range": {"ir": {"gte": 0, "lte": 15, "relation": "WITHIN"}}})),
                ["1", "3"]
            );
            assert_eq!(
                ids(json!({"range": {"ir": {"gte": 0, "lte": 250, "relation": "within"}}})),
                ["1", "2", "3"]
            );
            assert_eq!(
                ids(json!({"range": {"ir": {"gte": 3, "lte": 4, "relation": "contains"}}})),
                ["1", "4"]
            );
            assert_eq!(
                ids(json!({"range": {"ir": {"gte": 1, "lte": 150, "relation": "contains"}}})),
                ["4"]
            );
            assert_eq!(ids(json!({"range": {"ir": {"gt": 10, "lt": 11}}})), none);
            assert_eq!(ids(json!({"range": {"ir": {"gt": 2147483647}}})), ["1", "2", "3", "4"]);
            assert_eq!(
                ids(json!({"range": {"ir": {"relation": "contains"}}})),
                ["1", "2", "3", "4"]
            );
            assert_eq!(
                ids(json!({"range": {"dt": {"gte": "01/07/2020", "lte": "01/07/2020", "format": "dd/MM/yyyy"}}})),
                ["1", "4"]
            );
            assert_eq!(
                ids(json!({"range": {"ipr": {"gte": "10.0.0.3", "lte": "10.0.0.4", "relation": "contains"}}})),
                ["1", "3"]
            );
            assert_eq!(
                ids(json!({"query_string": {"query": "ir:[11 TO 30] AND ipr:\"192.168.0.7\""}})),
                ["2"]
            );
        };
        checks(false);
        // what is refused
        for q in [
            json!({"term": {"ir": 3.7}}),
            json!({"term": {"ir": "abc"}}),
            json!({"term": {"ipr": "10.0.0.0/30"}}),
            json!({"term": {"ni": 1}}),
            json!({"range": {"ir": {"gte": 11, "lte": 10}}}),
            json!({"range": {"ir": {"gte": 1, "relation": "disjoint"}}}),
            json!({"range": {"ir": {"gte": 1, "relation": "nearby"}}}),
            json!({"range": {"dt": {"gte": "yesterday"}}}),
            json!({"prefix": {"ir": "1"}}),
            json!({"match": {"ir": {"query": 3, "fuzziness": 1}}}),
        ] {
            assert_eq!(status(json!({"query": q})), 400, "{q}");
        }
        assert_eq!(status(json!({"sort": ["ir"]})), 400);
        assert_eq!(status(json!({"collapse": {"field": "ir"}})), 400);
        assert_eq!(status(json!({"docvalue_fields": ["ir"]})), 400);
        assert_eq!(status(json!({"fields": [{"field": "ir", "format": "0"}]})), 500);

        // fields: every bound parsed and printed by the type; a range with a null bound is reported as ignored
        let r = search(json!({"fields": ["ir", "lr", "fr", "dt", "ipr"], "sort": ["n"], "_source": false}));
        let hit = |i: usize| &r["hits"]["hits"][i];
        assert_eq!(
            hit(0)["fields"],
            json!({
                "ir": [{"gte": 1, "lte": 10}],
                "lr": [{"lt": 10, "gt": 5}],
                "fr": [{"lt": 2.5, "gte": 1.5}],
                "dt": [{"gte": "2020-01-01T00:00:00.000Z", "lte": "2020-12-31T00:00:00.000Z"}],
                "ipr": ["10.0.0.0/8"]
            })
        );
        assert_eq!(hit(1)["fields"]["ir"], json!([{"gte": 5, "lte": 20}]));
        assert_eq!(
            hit(2)["fields"]["ipr"],
            json!(["::1/128", {"lt": "10.0.0.9", "gt": "10.0.0.1"}])
        );
        assert_eq!(
            hit(3)["fields"],
            json!({"ir": [{}], "dt": [{"gt": "2020-06-01T00:00:00.000Z"}]})
        );
        assert_eq!(hit(3)["ignored_field_values"], json!({"lr": [{"gte": null, "lte": 5}]}));

        // aggregations: the ranges of a document are one value; a histogram counts it in every bucket it covers
        let aggs = |a: J| search(json!({"size": 0, "aggs": a}))["aggregations"].clone();
        let a = aggs(json!({
            "v": {"value_count": {"field": "ir"}},
            "c": {"cardinality": {"field": "ir"}},
            "m": {"missing": {"field": "ir"}},
            "h": {"histogram": {"field": "ir", "interval": 5, "hard_bounds": {"min": 0, "max": 20}}},
            "d": {"date_histogram": {"field": "dt", "calendar_interval": "month",
                                     "hard_bounds": {"min": "2020-11-01", "max": "2020-12-31"}}}
        }));
        assert_eq!(a["v"]["value"], 4);
        assert_eq!(a["c"]["value"], 4);
        assert_eq!(a["m"]["doc_count"], 1);
        let counts = |name: &str| -> Vec<(J, u64)> {
            let buckets = a[name]["buckets"].as_array().unwrap();
            buckets
                .iter()
                .map(|b| (b["key"].clone(), b["doc_count"].as_u64().unwrap()))
                .collect()
        };
        assert_eq!(
            counts("h"),
            [
                (json!(0.0), 3),
                (json!(5.0), 3),
                (json!(10.0), 3),
                (json!(15.0), 2),
                (json!(20.0), 2)
            ]
        );
        assert_eq!(
            counts("d"),
            [(json!(1604188800000i64), 2), (json!(1606780800000i64), 2)]
        );
        assert_eq!(a["d"]["buckets"][0]["key_as_string"], "2020-11-01T00:00:00.000Z");
        for agg in [
            json!({"terms": {"field": "ir"}}),
            json!({"sum": {"field": "lr"}}),
            json!({"histogram": {"field": "ipr", "interval": 5}}),
            json!({"date_histogram": {"field": "ir", "fixed_interval": "1d"}}),
            json!({"value_count": {"field": "ir", "missing": 1}}),
            // an open range without hard bounds has no end of buckets
            json!({"histogram": {"field": "ir", "interval": 5}}),
        ] {
            assert_eq!(status(json!({"size": 0, "aggs": {"x": agg}})), 400, "{agg}");
        }

        // the two columns and the further ranges of a document survive a merge
        assert_eq!(call(&s, "POST", "/rg/_forcemerge?max_num_segments=1", "").0, 200);
        checks(true);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// `dense_vector`: mapping, indexing, the `knn` section and query, scripts, what `_source` shows; the
    /// same after a merge and after reopening the data directory. Scores are those of Elasticsearch 9.5.7.
    #[test]
    fn dense_vectors() {
        let (s, dir) = server();
        let put = |s: &Server, path: &str, body: J| call(s, "PUT", path, &body.to_string());
        let bad = |def: J| put(&s, "/bad", json!({"mappings": {"properties": {"v": def}}})).0;
        assert_eq!(bad(json!({"type": "dense_vector", "dims": 0})), 400);
        assert_eq!(
            bad(json!({"type": "dense_vector", "element_type": "bit", "dims": 12})),
            400
        );
        assert_eq!(
            bad(json!({"type": "dense_vector", "index": false, "similarity": "cosine"})),
            400
        );
        assert_eq!(
            bad(json!({"type": "dense_vector", "dims": 3, "index_options": {"type": "int4_hnsw"}})),
            400
        );
        assert_eq!(
            bad(json!({"type": "keyword", "fields": {"v": {"type": "dense_vector"}}})),
            400
        );
        let (st, r) = put(
            &s,
            "/vec",
            json!({"settings": {"number_of_shards": 2}, "mappings": {"properties": {
                "l": {"type": "dense_vector", "dims": 2, "similarity": "l2_norm", "index_options": {"type": "hnsw"}},
                "c": {"type": "dense_vector"},
                "b": {"type": "dense_vector", "dims": 2, "element_type": "byte", "similarity": "dot_product"},
                "raw": {"type": "dense_vector", "dims": 2, "index": false},
                "k": {"type": "keyword"}, "t": {"type": "text"}, "n": {"type": "integer"}
            }}}),
        );
        assert_eq!(st, 200, "{r}");
        let mapping = |s: &Server| call(s, "GET", "/vec/_mapping", "").1["vec"]["mappings"]["properties"].clone();
        assert_eq!(
            mapping(&s)["c"],
            json!({"type": "dense_vector", "index": true, "similarity": "cosine"})
        );
        assert_eq!(
            mapping(&s)["l"],
            json!({"type": "dense_vector", "dims": 2, "index": true, "similarity": "l2_norm",
                   "index_options": {"type": "hnsw", "m": 16, "ef_construction": 100}})
        );
        assert_eq!(
            mapping(&s)["raw"],
            json!({"type": "dense_vector", "dims": 2, "index": false})
        );
        // a vector field does not change
        let update = put(
            &s,
            "/vec/_mapping",
            json!({"properties": {"l": {"type": "dense_vector", "dims": 3}}}),
        );
        assert_eq!(update.0, 400, "{}", update.1);

        // documents: (id, l, k, t); a refresh after each half: segments of several vectors
        let docs = [
            (1, [0.0, 0.0], "a", "red fox"),
            (2, [1.0, 0.0], "b", "blue fish"),
            (3, [0.0, 2.0], "a", "blue fish"),
            (4, [3.0, 3.0], "b", "red fox"),
            (5, [-1.0, -1.0], "a", "blue fish"),
            (6, [10.0, 0.0], "b", "blue fish"),
        ];
        for half in docs.chunks(3) {
            for (i, (id, l, k, t)) in half.iter().enumerate() {
                let refresh = if i == 2 { "?refresh" } else { "" };
                let c = [l[0] + 0.5, l[1] + 1.0, 2.0];
                let doc = json!({"n": id, "l": l, "c": c, "b": [*id, 10 - *id], "raw": [*id, 0.5], "k": k, "t": t});
                assert_eq!(put(&s, &format!("/vec/_doc/{id}{refresh}"), doc).0, 201);
            }
        }
        assert_eq!(
            put(
                &s,
                "/vec/_doc/7?refresh",
                json!({"n": 7, "k": "a", "t": "no vector", "l": null})
            )
            .0,
            201
        );
        let parts = call(&s, "GET", "/vec/_segments", "").1;
        let of = |v: &J| -> Vec<u64> {
            let shards = v["indices"]["vec"]["shards"].as_object().unwrap().values();
            let segments = shards.flat_map(|s| s[0]["segments"].as_object().unwrap().values());
            segments.map(|s| s["num_docs"].as_u64().unwrap()).collect()
        };
        assert!(of(&parts).len() > 1 && of(&parts).iter().any(|n| *n > 1), "{parts}");
        // the first vector gave `c` its dimensions, and with them the default index options
        assert_eq!(
            mapping(&s)["c"],
            json!({"type": "dense_vector", "dims": 3, "index": true, "similarity": "cosine",
                   "index_options": {"type": "int8_hnsw", "m": 16, "ef_construction": 100}})
        );
        for wrong in [
            json!({"l": [1, 2, 3]}),
            json!({"l": [1, "x"]}),
            json!({"l": [1e39, 0]}),
            json!({"c": [0, 0, 0]}),
            json!({"c": [1, 2]}),
            json!({"b": [1.5, 2]}),
            json!({"b": [300, 2]}),
            json!({"l": 5}),
        ] {
            assert_eq!(put(&s, "/vec/_doc/x", wrong.clone()).0, 400, "{wrong}");
        }

        let checks = |s: &Server, stage: &str| {
            let search = |body: J| call(s, "POST", "/vec/_search", &body.to_string());
            let hits = |body: J| -> Vec<(String, f64)> {
                let (st, r) = search(body);
                assert_eq!(st, 200, "{stage}: {r}");
                r["hits"]["hits"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|h| {
                        (
                            h["_id"].as_str().unwrap().to_string(),
                            h["_score"].as_f64().unwrap_or(f64::NAN),
                        )
                    })
                    .collect()
            };
            let ids = |body: J| hits(body).into_iter().map(|h| h.0).collect::<Vec<_>>();
            let near = |a: f64, b: f64| (a - b).abs() <= 1e-6 * b.abs();
            // the knn section: the nearest k of all shards; l2_norm scores 1 / (1 + d²)
            let knn = json!({"field": "l", "query_vector": [1, 1], "k": 3, "num_candidates": 10});
            let got = hits(json!({"knn": knn}));
            assert_eq!(
                got.iter().map(|h| h.0.as_str()).collect::<Vec<_>>(),
                ["2", "3", "1"],
                "{stage}"
            );
            assert!(near(got[0].1, 0.5) && near(got[2].1, 1.0 / 3.0), "{stage}: {got:?}");
            let (_, r) = search(json!({"knn": knn, "size": 1, "aggs": {"k": {"terms": {"field": "k"}}}}));
            assert_eq!(r["hits"]["total"]["value"], 3, "{stage}");
            assert_eq!(
                r["aggregations"]["k"]["buckets"][0],
                json!({"key": "a", "doc_count": 2}),
                "{stage}"
            );
            // a filter is applied before the nearest are chosen; a similarity is a distance limit here
            let filtered = json!({"field": "l", "query_vector": [1, 1], "k": 2, "filter": {"term": {"k": "b"}}});
            assert_eq!(ids(json!({"knn": filtered})), ["2", "4"], "{stage}");
            let within = json!({"field": "l", "query_vector": [1, 1], "k": 5, "similarity": 1.2});
            assert_eq!(ids(json!({"knn": within})), ["2"], "{stage}");
            // cosine: (1 + cos) / 2 over normalised vectors; a byte dot product: 0.5 + dot / (32768 · dims)
            let cos = hits(json!({"knn": {"field": "c", "query_vector": [0.5, 1, 2], "k": 1}}));
            assert!(cos[0].0 == "1" && near(cos[0].1, 1.0), "{stage}: {cos:?}");
            let dot = hits(json!({"knn": {"field": "b", "query_vector": [10, 0], "k": 2}}));
            assert!(
                dot[0].0 == "6" && near(dot[0].1, 0.5 + 60.0 / 65536.0),
                "{stage}: {dot:?}"
            );
            // with a query the scores add up, and every document of either part is a hit
            let both = hits(
                json!({"knn": {"field": "l", "query_vector": [0, 0], "k": 1, "boost": 2},
                                   "query": {"match": {"t": "fox"}}}),
            );
            assert_eq!(
                both.iter().map(|h| h.0.as_str()).collect::<Vec<_>>(),
                ["1", "4"],
                "{stage}"
            );
            assert!(both[0].1 > 2.0 && both[1].1 < 2.0, "{stage}: {both:?}");
            // the knn query: the nearest k of each shard, among other clauses
            let q = json!({"knn": {"field": "l", "query_vector": [1, 1], "k": 6}});
            assert_eq!(hits(json!({"query": q, "size": 10})).len(), 6, "{stage}");
            let must = json!({"bool": {"must": [q], "filter": [{"term": {"k": "a"}}]}});
            assert_eq!(ids(json!({"query": must})), ["3", "1", "5"], "{stage}");
            assert_eq!(
                call(s, "POST", "/vec/_count", &json!({"query": q}).to_string()).1["count"],
                6
            );
            // vector functions in a score script
            let script = |source: &str, q: J| {
                json!({"query": {"script_score": {"query": {"exists": {"field": "l"}},
                       "script": {"source": source, "params": {"q": q}}}}, "size": 1})
            };
            let top = hits(script("1 / (1 + l2norm(params.q, 'l'))", json!([10, 0])));
            assert!(top[0].0 == "6" && near(top[0].1, 1.0), "{stage}: {top:?}");
            let top = hits(script(
                "dotProduct(params.q, 'l') + doc['l'].magnitude + 10",
                json!([1, 1]),
            ));
            assert!(top[0].0 == "6" && near(top[0].1, 30.0), "{stage}: {top:?}");
            // (cos of (10.5, 1, 2) and (0.5, 1, 2) is 10.25 / sqrt(5.25 · 115.25))
            let top = hits(script(
                "cosineSimilarity(params.q, 'c') + l1norm(params.q, 'c')",
                json!([0.5, 1, 2]),
            ));
            assert!(
                top[0].0 == "6" && near(top[0].1, 10.0 + 10.25 / (5.25f64 * 115.25).sqrt()),
                "{stage}: {top:?}"
            );
            assert_eq!(
                search(script("dotProduct(params.q, 'l')", json!([1, 1, 1]))).0,
                400,
                "{stage}"
            );
            let unscored = json!({"sort": [{"_script": {"type": "number", "script": {
                "source": "dotProduct(params.q, 'l')", "params": {"q": [1, 1]}}}}]});
            assert_eq!(search(unscored).0, 400, "{stage}");
            // `exists`, and what a vector field refuses
            assert_eq!(
                search(json!({"query": {"exists": {"field": "l"}}})).1["hits"]["total"]["value"],
                6
            );
            for refused in [
                json!({"query": {"term": {"l": 1}}}),
                json!({"query": {"range": {"l": {"gte": 1}}}}),
                json!({"query": {"match": {"l": "1"}}}),
                json!({"sort": ["l"]}),
                json!({"aggs": {"a": {"terms": {"field": "l"}}}}),
                json!({"aggs": {"a": {"avg": {"field": "l"}}}}),
                json!({"knn": {"field": "l", "query_vector": [1, 2, 3], "k": 1}}),
                json!({"knn": {"field": "raw", "query_vector": [1, 2], "k": 1}}),
                json!({"knn": {"field": "n", "query_vector": [1, 2], "k": 1}}),
                json!({"knn": {"field": "l", "query_vector": [1, 2], "k": 3, "num_candidates": 2}}),
                json!({"knn": {"field": "c", "query_vector": [0, 0, 0], "k": 1}}),
            ] {
                assert_eq!(search(refused.clone()).0, 400, "{stage}: {refused}");
            }
            assert!(ids(json!({"knn": {"field": "nope", "query_vector": [1], "k": 1}})).is_empty());
            // `_source` leaves vectors out unless asked; indexed vectors read back in single precision (a
            // cosine vector through its normalised form), a vector that is not indexed as it was written
            let doc2 = json!({"query": {"ids": {"values": ["2"]}}});
            let source = |extra: J| {
                let mut body = doc2.clone();
                body.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
                search(body).1["hits"]["hits"][0].clone()
            };
            assert_eq!(
                source(json!({}))["_source"],
                json!({"n": 2, "k": "b", "t": "blue fish"}),
                "{stage}"
            );
            assert_eq!(
                source(json!({"_source": {"exclude_vectors": false}}))["_source"],
                // (1.5 / |c| · |c| in single precision is not 1.5: the reference prints the same)
                json!({"n": 2, "l": [1.0, 0.0], "c": [1.5000001, 1.0, 2.0], "b": [2, 8], "raw": [2, 0.5], "k": "b",
                       "t": "blue fish"}),
                "{stage}"
            );
            assert_eq!(
                source(json!({"_source": ["l", "n"]}))["_source"],
                json!({"n": 2, "l": [1.0, 0.0]})
            );
            assert_eq!(
                source(json!({"_source": false, "fields": ["l", "b", "raw"], "docvalue_fields": ["c"]}))["fields"],
                json!({"l": [1.0, 0.0], "b": [2, 8], "raw": [2, 0.5], "c": [[1.5000001, 1.0, 2.0]]}),
                "{stage}"
            );
            assert_eq!(
                call(s, "GET", "/vec/_doc/2", "").1["_source"],
                json!({"n": 2, "k": "b", "t": "blue fish"})
            );
            assert_eq!(
                call(s, "GET", "/vec/_doc/2?_source_exclude_vectors=false", "").1["_source"]["l"],
                json!([1.0, 0.0])
            );
            assert_eq!(
                call(s, "GET", "/vec/_source/7", "").1,
                json!({"n": 7, "k": "a", "t": "no vector"})
            );
        };
        checks(&s, "two segments");
        assert_eq!(call(&s, "POST", "/vec/_forcemerge?max_num_segments=1", "").0, 200);
        checks(&s, "merged");

        // the same data directory opened again: vectors come from the segment files (the first server stays
        // alive: a segment that is dropped takes its files with it)
        s.save_catalog().unwrap();
        let first = s;
        let storage: Arc<dyn Storage> = Arc::new(rdb_format::storage::LocalFs::new(&dir).expect("fs"));
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = BlockCache::new(64 << 20, budget.clone());
        let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().expect("pool"));
        let conf = ServerConf {
            version: "9.5.7".into(),
            cluster_name: "t".into(),
            node_name: "n".into(),
        };
        let s = Server::new(conf, storage, cache, pool, budget);
        assert_eq!(s.load_catalog().unwrap(), 1);
        checks(&s, "reopened");
        drop(first);

        // an update replaces the vector, a delete removes it from the nearest
        assert_eq!(
            put(
                &s,
                "/vec/_doc/2?refresh",
                json!({"n": 2, "l": [9, 9], "k": "b", "t": "moved"})
            )
            .0,
            200
        );
        assert_eq!(call(&s, "DELETE", "/vec/_doc/3?refresh", "").0, 200);
        let knn = json!({"knn": {"field": "l", "query_vector": [1, 1], "k": 3}, "_source": false});
        let r = call(&s, "POST", "/vec/_search", &knn.to_string()).1;
        let ids: Vec<&str> = r["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["1", "4", "5"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn nested_objects() {
        let (s, dir) = server();
        let post = |s: &Server, path: &str, body: J| call(s, "POST", path, &body.to_string());
        let mapping = json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {
            "t": {"type": "keyword"},
            "a": {"type": "nested", "properties": {
                "k": {"type": "keyword"}, "n": {"type": "integer"}, "x": {"type": "text"},
                "c": {"type": "nested", "properties": {"z": {"type": "keyword"}, "m": {"type": "long"}}}}},
            "p": {"type": "nested", "include_in_parent": true, "properties": {"k": {"type": "keyword"}}},
            "o": {"properties": {"k": {"type": "keyword"}, "n": {"type": "integer"}}}}}});
        assert_eq!(call(&s, "PUT", "/n", &mapping.to_string()).0, 200);
        let m = call(&s, "GET", "/n/_mapping", "").1;
        let props = &m["n"]["mappings"]["properties"];
        assert_eq!(props["a"]["type"], json!("nested"));
        assert_eq!(props["a"]["properties"]["c"]["type"], json!("nested"));
        assert_eq!(props["p"]["include_in_parent"], json!(true));
        // a nested object stays one, an object stays one
        for (body, status) in [
            (json!({"properties": {"o": {"type": "nested"}}}), 400),
            (
                json!({"properties": {"a": {"properties": {"q": {"type": "keyword"}}}}}),
                400,
            ),
            (
                json!({"properties": {"a": {"type": "nested", "include_in_root": true}}}),
                500,
            ),
            (
                json!({"properties": {"a": {"type": "nested", "properties": {"q": {"type": "keyword"}}}}}),
                200,
            ),
        ] {
            assert_eq!(call(&s, "PUT", "/n/_mapping", &body.to_string()).0, status, "{body}");
        }
        let docs = [
            json!({"t": "one", "a": [{"k": "x", "n": 1, "x": "quick brown fox", "c": [{"z": "p", "m": 1}, {"z": "q", "m": 2}]},
                                     {"k": "y", "n": 2, "x": "lazy dog", "c": [{"z": "r", "m": 3}]}],
                   "p": [{"k": "a"}, {"k": "b"}], "o": [{"k": "x", "n": 1}, {"k": "y", "n": 2}]}),
            json!({"t": "two", "a": {"k": "x", "n": 5, "x": "quick fox"}, "p": null}),
            json!({"t": "three", "a": [{"k": "y", "n": 7, "c": {"z": "p", "m": 9}}, null]}),
            json!({"t": "four"}),
        ];
        for (i, d) in docs.iter().enumerate() {
            // two segments: documents 1-2 and 3-4
            let refresh = if i % 2 == 1 { "?refresh" } else { "" };
            let (st, r) = call(&s, "PUT", &format!("/n/_doc/{}{refresh}", i + 1), &d.to_string());
            assert_eq!(st, 201, "{r}");
        }
        let ids = |r: &J| -> Vec<String> {
            let mut v: Vec<String> = r["hits"]["hits"]
                .as_array()
                .map(|a| a.iter().map(|h| h["_id"].as_str().unwrap_or("").to_string()).collect())
                .unwrap_or_default();
            v.sort();
            v
        };
        let nested = |path: &str, q: J| json!({"nested": {"path": path, "query": q}});
        let both = |a: J, b: J| json!({"bool": {"must": [a, b]}});
        let checks = |s: &Server, stage: &str| {
            let find = |q: J| {
                let (st, r) = post(s, "/n/_search", json!({"query": q, "_source": false}));
                assert_eq!(st, 200, "{stage}: {r}");
                ids(&r)
            };
            // the two conditions hold for one object of document 1, and for no object of document 3
            let same = both(json!({"term": {"a.k": "x"}}), json!({"term": {"a.n": 1}}));
            assert_eq!(find(nested("a", same)), ["1"], "{stage}");
            let cross = both(json!({"term": {"a.k": "y"}}), json!({"term": {"a.n": 1}}));
            assert!(find(nested("a", cross)).is_empty(), "{stage}");
            // an array of plain objects is flattened: the same conditions match across objects
            assert_eq!(
                find(both(json!({"term": {"o.k": "y"}}), json!({"term": {"o.n": 1}}))),
                ["1"],
                "{stage}"
            );
            // the documents themselves hold no value of a nested field, unless it is included in the parent
            assert!(find(json!({"term": {"a.k": "x"}})).is_empty(), "{stage}");
            assert!(find(json!({"exists": {"field": "a"}})).is_empty(), "{stage}");
            assert!(find(json!({"match": {"a.x": "quick"}})).is_empty(), "{stage}");
            assert_eq!(find(json!({"term": {"p.k": "b"}})), ["1"], "{stage}");
            // `must_not` inside (an object that is not x) and outside (no object is x)
            let not_x = json!({"bool": {"must_not": [{"term": {"a.k": "x"}}]}});
            assert_eq!(find(nested("a", not_x)), ["1", "3"], "{stage}");
            assert_eq!(
                find(json!({"bool": {"must_not": [nested("a", json!({"term": {"a.k": "x"}}))]}})),
                ["3", "4"],
                "{stage}"
            );
            // the second level, directly and through the first
            assert_eq!(
                find(nested("a.c", json!({"term": {"a.c.z": "p"}}))),
                ["1", "3"],
                "{stage}"
            );
            let deep = both(
                json!({"term": {"a.k": "y"}}),
                nested("a.c", json!({"term": {"a.c.z": "p"}})),
            );
            assert_eq!(find(nested("a", deep)), ["3"], "{stage}");
            assert_eq!(
                post(
                    s,
                    "/n/_search",
                    json!({"query": nested("zz", json!({"match_all": {}}))})
                )
                .0,
                400
            );
            // scores of the objects: one object each, BM25 over the three objects that have the field
            let (_, r) = post(
                s,
                "/n/_search",
                json!({"query": {"nested": {"path": "a", "query": {"match": {"a.x": "quick"}}, "score_mode": "max",
                       "inner_hits": {"_source": ["a.n"]}}}, "_source": false}),
            );
            let hits = r["hits"]["hits"].as_array().unwrap();
            assert_eq!(hits.len(), 2, "{stage}: {r}");
            assert_eq!(hits[0]["_id"], json!("2"), "{stage}");
            assert!(
                (hits[0]["_score"].as_f64().unwrap() - 0.49917626).abs() < 1e-6,
                "{stage}: {r}"
            );
            assert!(
                (hits[1]["_score"].as_f64().unwrap() - 0.42081726).abs() < 1e-6,
                "{stage}: {r}"
            );
            let inner = &hits[1]["inner_hits"]["a"]["hits"];
            assert_eq!(inner["total"]["value"], json!(1), "{stage}");
            assert_eq!(inner["hits"][0]["_id"], json!("1"), "{stage}");
            assert_eq!(
                inner["hits"][0]["_nested"],
                json!({"field": "a", "offset": 0}),
                "{stage}"
            );
            assert_eq!(inner["hits"][0]["_source"], json!({"n": 1}), "{stage}");
            // inner hits of the second level carry both positions
            let (_, r) = post(
                s,
                "/n/_search",
                json!({"query": {"nested": {"path": "a.c", "query": {"range": {"a.c.m": {"gte": 2}}},
                       "inner_hits": {"sort": [{"a.c.m": "desc"}], "size": 1}}}, "sort": [{"t": "asc"}]}),
            );
            let hits = r["hits"]["hits"].as_array().unwrap();
            assert_eq!(ids(&r), ["1", "3"], "{stage}");
            let top = &hits[0]["inner_hits"]["a.c"]["hits"];
            assert_eq!(top["total"]["value"], json!(2), "{stage}");
            assert_eq!(
                top["hits"][0]["_nested"],
                json!({"field": "a", "offset": 1, "_nested": {"field": "c", "offset": 0}}),
                "{stage}"
            );
            assert_eq!(top["hits"][0]["_source"], json!({"z": "r", "m": 3}), "{stage}");
            // aggregations over the objects, and back to the documents
            let (st, r) = post(
                s,
                "/n/_search",
                json!({"size": 0, "aggs": {
                    "root": {"terms": {"field": "a.k"}},
                    "n": {"nested": {"path": "a"}, "aggs": {
                        "k": {"terms": {"field": "a.k", "order": {"_key": "asc"}}, "aggs": {
                            "mx": {"max": {"field": "a.n"}}, "docs": {"reverse_nested": {}}}},
                        "c": {"nested": {"path": "a.c"}, "aggs": {
                            "sum": {"sum": {"field": "a.c.m"}},
                            "up": {"reverse_nested": {"path": "a"}}}},
                        "top": {"top_hits": {"size": 1, "sort": [{"a.n": "desc"}]}}}}}}),
            );
            assert_eq!(st, 200, "{stage}: {r}");
            let a = &r["aggregations"];
            assert_eq!(a["root"]["buckets"], json!([]), "{stage}");
            assert_eq!(a["n"]["doc_count"], json!(4), "{stage}");
            let k = a["n"]["k"]["buckets"].as_array().unwrap();
            assert_eq!(
                (
                    &k[0]["key"],
                    &k[0]["doc_count"],
                    &k[0]["mx"]["value"],
                    &k[0]["docs"]["doc_count"]
                ),
                (&json!("x"), &json!(2), &json!(5.0), &json!(2)),
                "{stage}"
            );
            assert_eq!((&k[1]["key"], &k[1]["doc_count"]), (&json!("y"), &json!(2)), "{stage}");
            assert_eq!(a["n"]["c"]["doc_count"], json!(4), "{stage}");
            assert_eq!(a["n"]["c"]["sum"]["value"], json!(15.0), "{stage}");
            assert_eq!(a["n"]["c"]["up"]["doc_count"], json!(3), "{stage}");
            let top = &a["n"]["top"]["hits"];
            assert_eq!(top["total"]["value"], json!(4), "{stage}");
            assert_eq!(top["hits"][0]["_id"], json!("3"), "{stage}");
            assert_eq!(top["hits"][0]["_nested"], json!({"field": "a", "offset": 0}), "{stage}");
            // sorting by a field of the objects
            let (_, r) = post(
                s,
                "/n/_search",
                json!({"_source": false, "sort": [{"a.n": {"order": "desc", "mode": "sum",
                       "nested": {"path": "a", "filter": {"term": {"a.k": "y"}}}}}]}),
            );
            let order: Vec<(String, J)> = r["hits"]["hits"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| (h["_id"].as_str().unwrap().to_string(), h["sort"][0].clone()))
                .collect();
            assert_eq!(
                order[..2],
                [("3".to_string(), json!(7)), ("1".to_string(), json!(2))],
                "{stage}"
            );
            assert_eq!(order[2].1, json!(i32::MIN), "{stage}");
            assert_eq!(
                post(s, "/n/_search", json!({"sort": [{"a.n": "asc"}]})).0,
                400,
                "{stage}"
            );
            // `fields` are grouped by object
            let (_, r) = post(
                s,
                "/n/_search",
                json!({"query": {"term": {"t": "three"}}, "_source": false, "fields": ["a.k", "a.c.*"]}),
            );
            assert_eq!(
                r["hits"]["hits"][0]["fields"],
                json!({"a": [{"k": ["y"], "c": [{"z": ["p"], "m": [9]}]}]}),
                "{stage}"
            );
        };
        checks(&s, "two segments");
        assert_eq!(call(&s, "POST", "/n/_forcemerge?max_num_segments=1", "").0, 200);
        checks(&s, "merged");

        // the same data directory opened again (the first server stays alive: a segment that is dropped
        // takes its files with it)
        s.save_catalog().unwrap();
        let first = s;
        let storage: Arc<dyn Storage> = Arc::new(rdb_format::storage::LocalFs::new(&dir).expect("fs"));
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = BlockCache::new(64 << 20, budget.clone());
        let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().expect("pool"));
        let conf = ServerConf {
            version: "9.5.7".into(),
            cluster_name: "t".into(),
            node_name: "n".into(),
        };
        let s = Server::new(conf, storage, cache, pool, budget);
        assert_eq!(s.load_catalog().unwrap(), 1);
        checks(&s, "reopened");
        drop(first);

        // an update replaces the objects of a document, a delete removes them
        let (st, _) = call(
            &s,
            "PUT",
            "/n/_doc/2?refresh",
            &json!({"t": "two", "a": [{"k": "w", "n": 50}, {"k": "y", "n": 60}]}).to_string(),
        );
        assert_eq!(st, 200);
        assert_eq!(call(&s, "DELETE", "/n/_doc/3?refresh", "").0, 200);
        let find = |q: J| ids(&post(&s, "/n/_search", json!({"query": q, "_source": false})).1);
        assert_eq!(find(nested("a", json!({"term": {"a.k": "x"}}))), ["1"]);
        assert_eq!(find(nested("a", json!({"term": {"a.k": "y"}}))), ["1", "2"]);
        assert_eq!(find(nested("a", json!({"range": {"a.n": {"gte": 50}}}))), ["2"]);
        let (_, r) = post(
            &s,
            "/n/_search",
            json!({"size": 0, "aggs": {"n": {"nested": {"path": "a"}, "aggs": {"s": {"sum": {"field": "a.n"}}}}}}),
        );
        assert_eq!(r["aggregations"]["n"]["doc_count"], json!(4));
        assert_eq!(r["aggregations"]["n"]["s"]["value"], json!(113.0));
        assert_eq!(call(&s, "POST", "/n/_forcemerge?max_num_segments=1", "").0, 200);
        assert_eq!(find(nested("a", json!({"term": {"a.k": "y"}}))), ["1", "2"]);
        assert_eq!(find(nested("a.c", json!({"exists": {"field": "a.c.z"}}))), ["1"]);
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[cfg(test)]
mod action_line_tests {
    use super::simple_action_line;

    /// what the full parse reads from the same line: (action, _index, _id)
    fn full(line: &str) -> Option<(String, Option<String>, Option<String>)> {
        let v: serde_json::Value = crate::jsonin::from_str(line).ok()?;
        let (a, m) = v.as_object()?.iter().next()?;
        let s = |k: &str| m.get(k).and_then(|x| x.as_str()).map(String::from);
        Some((a.clone(), s("_index"), s("_id")))
    }

    #[test]
    fn simple_lines_read_as_the_parser_reads_them() {
        for line in [
            r#"{"index":{}}"#,
            r#"{"index": {"_index": "geonames"}}"#,
            r#" { "create" : { "_id" : "7", "_index" : "x" } } "#,
            "{\"index\":{\"_index\":\"a\u{e9}b\"}}\r",
            r#"{"index":{"_index":"g","_id":"1"}}"#,
        ] {
            let got = simple_action_line(line.as_bytes()).expect(line);
            let got = (got.0.to_string(), got.1.map(String::from), got.2.map(String::from));
            assert_eq!(Some(got), full(line), "{line}");
        }
    }

    #[test]
    fn other_lines_go_to_the_parser() {
        for line in [
            r#"{"delete":{"_index":"x","_id":"1"}}"#,
            r#"{"update":{"_id":"1"}}"#,
            r#"{"index":{"_id":1}}"#,
            r#"{"index":{"_id":null}}"#,
            r#"{"index":{"_index":"a\"b"}}"#,
            r#"{"index":{"_index":"a","_index":"b"}}"#,
            r#"{"index":{"routing":"r"}}"#,
            r#"{"index":{"_index":"a"},"create":{}}"#,
            r#"{"index":{"_index":"a"}} x"#,
            r#"{"index":{"_index":"a",}}"#,
            r#"{"index":{"_index":"a"}"#,
            "{\"index\":{\"_index\":\"a\tb\"}}",
            r#"["index"]"#,
            "",
        ] {
            assert!(simple_action_line(line.as_bytes()).is_none(), "{line}");
        }
    }
}

/// Whether the blocks of these indices allow a change of their settings `s`.
pub(crate) fn check_settings_change(list: &[Arc<Index>], s: &J) -> EsResult<()> {
    let mut flat = crate::btree::BTreeMap::new();
    crate::mapping::flatten_settings("", s, &mut flat);
    let has = |b: &str| {
        flat.keys()
            .any(|k| k.strip_prefix("index.").unwrap_or(k) == format!("blocks.{b}"))
    };
    // (what Elasticsearch lets through, or an index could not be unblocked)
    let unblocks = flat.len() == 1 && has("metadata") || has("read_only") || has("read_only_allow_delete");
    if !unblocks {
        for i in list {
            i.check_metadata_block()?;
        }
    }
    check_read_block(s)
}
