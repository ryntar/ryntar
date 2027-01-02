//! `_delete_by_query`, `_update_by_query`, `_reindex`.
//!
//! All three are the same loop, as in Elasticsearch: scroll over a snapshot of the matching documents, send
//! each batch as a bulk request, count the outcomes. The loop is built from the server's own search and bulk
//! handlers, so it behaves identically on a single node and in a cluster (where the bulk goes to the primaries
//! and is replicated like any other write).
//!
//! The scroll reads the index as it was when the request started. A document changed after that is detected
//! by its sequence number (`if_seq_no` on the bulk action): it counts as a version conflict, which aborts the
//! request unless `conflicts=proceed`.
use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use serde_json::{json, Value as J};
use std::cell::Cell;
use std::time::Instant;

/// Documents per scroll page and bulk request (`scroll_size`, `source.size`).
const DEFAULT_BATCH: usize = 1000;
/// How many seconds the scroll context lives between batches; every batch renews it.
const SCROLL_KEEP_ALIVE: u64 = 300;

#[derive(Default)]
struct Stats {
    total: u64,
    created: u64,
    updated: u64,
    deleted: u64,
    noops: u64,
    batches: u64,
    version_conflicts: u64,
    retries: u64,
    /// of requests to the source of a `_reindex` from another cluster
    search_retries: u64,
    /// the documents that source has found
    found: u64,
    failures: Vec<J>,
    /// how long it waited for the sake of `requests_per_second`
    throttled: std::time::Duration,
    /// a batch was done
    written: bool,
    /// the indices where something was changed
    changed: crate::btree::BTreeSet<String>,
    /// the answer to the last batch could not be read
    unread: bool,
}

impl Stats {
    /// The documents that were changed.
    fn changes(&self) -> u64 {
        self.created + self.updated + self.deleted
    }
}

struct Options {
    batch: usize,
    max_docs: Option<u64>,
    /// `conflicts=proceed`: count version conflicts and go on
    proceed: bool,
    refresh: bool,
    /// ingest pipeline the written documents go through
    pipeline: Option<String>,
    /// the part of the documents that is asked for: which one, of how many
    slice: Option<(u32, u32)>,
    /// `_reindex`: a delete of a document the destination does not have is done, no conflict
    absent_is_deleted: bool,
    pace: Pace,
}

/// `requests_per_second`: the documents that are written in a second at most, and since when. Another number may be asked
/// for meanwhile ([`crate::tasks::rate`]): a larger one is taken at once, a smaller one with the next page.
struct Pace {
    /// (as many as there are: infinity)
    most: Cell<f64>,
    since: Cell<Instant>,
    /// what was done then, and what is done by now
    before: Cell<u64>,
    done: Cell<u64>,
}

impl Pace {
    fn of(most: f64) -> Pace {
        Pace {
            most: Cell::new(most),
            since: Cell::new(Instant::now()),
            before: Cell::new(0),
            done: Cell::new(0),
        }
    }

    /// From here on it is so many.
    fn set(&self, most: f64) {
        self.most.set(most);
        self.since.set(Instant::now());
        self.before.set(self.done.get());
    }

    /// As the answers say it.
    fn shown(&self) -> f64 {
        Some(self.most.get()).filter(|m| m.is_finite()).unwrap_or(-1.0)
    }
}

/// The value of `requests_per_second`.
pub(crate) fn rate_of(s: &str) -> EsResult<f64> {
    let wrong = "[requests_per_second] must be a float greater than 0. Use -1 to disable throttling.";
    match s.parse::<f64>() {
        Ok(-1.0) => Ok(f64::INFINITY),
        Ok(x) if x.is_finite() && x > 0.0 => Ok(x),
        Ok(_) => Err(EsError::illegal(wrong)),
        Err(_) => {
            let mut e = EsError::illegal(wrong);
            let why = json!({"type": "number_format_exception", "reason": format!("For input string: \"{s}\"")});
            e.extra.push(("caused_by".into(), why));
            Err(e)
        }
    }
}

/// The whole number an option of the request is given as. One that cannot be read is refused: without a limit the
/// request would change every document.
fn count_of(name: &str, v: &J) -> EsResult<i64> {
    let n = match v {
        J::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|x| x.trunc() as i64)),
        J::String(s) => s.parse().ok(),
        _ => None,
    };
    n.filter(|n| i32::try_from(*n).is_ok()).ok_or_else(|| {
        let text = crate::query::value_text(v);
        EsError::illegal(format!("Failed to parse int parameter [{name}] with value [{text}]"))
    })
}

/// Refuses what a by-query request would not do.
fn only(of: &str, body: &J, keys: &[&str]) -> EsResult<()> {
    let named = |k: &&String| !keys.contains(&k.as_str());
    match body.as_object().and_then(|o| o.keys().find(named)) {
        Some(k) => Err(EsError::parsing(format!("unknown or unsupported key [{k}] in {of}"))),
        None => Ok(()),
    }
}

/// `slice`: the documents are divided by their ids.
fn slice_of(body: &J) -> EsResult<Option<(u32, u32)>> {
    let Some(s) = body.get("slice") else { return Ok(None) };
    only("[slice]", s, &["id", "max", "field"])?;
    if s.get("field").is_some_and(|f| f != "_id") {
        return Err(EsError::unsupported("a [slice] by a field other than [_id]"));
    }
    let number = |k: &str| {
        let v = s
            .get(k)
            .ok_or_else(|| EsError::illegal(format!("Required [{k}] in [slice]")))?;
        count_of(k, v)
    };
    let (id, max) = (number("id")?, number("max")?);
    if id < 0 {
        return Err(EsError::illegal("id must be greater than or equal to 0"));
    }
    if max <= 1 {
        return Err(EsError::illegal("max must be greater than 1"));
    }
    if id >= max {
        return Err(EsError::illegal("max must be greater than id"));
    }
    Ok(Some((id as u32, max as u32)))
}

impl Options {
    /// How many documents a page has. (A part of the documents may have none in a page of that many.)
    fn page(&self) -> usize {
        let most = self.max_docs.filter(|_| self.slice.is_none());
        most.map_or(self.batch, |m| self.batch.min(m as usize))
    }

    /// Whether more may be changed: what was left alone does not count for `max_docs`.
    fn more(&self, s: &Stats) -> bool {
        self.max_docs.is_none_or(|m| s.changes() < m) && !crate::tasks::cancelled()
    }

    /// Whether the hit is of the part that is asked for.
    fn takes(&self, hit: &J) -> bool {
        self.slice.is_none_or(|(id, max)| {
            let of = hit["_id"].as_str().unwrap_or("").as_bytes();
            (crate::util::murmur3_x86_32(of, 7919) as u32) % max == id
        })
    }

    fn parse(req: &Request, body: &J, batch: Option<i64>) -> EsResult<Options> {
        let conflicts = req
            .param("conflicts")
            .or_else(|| body.get("conflicts").and_then(|x| x.as_str()))
            .unwrap_or("abort");
        let proceed = match conflicts {
            "proceed" => true,
            "abort" => false,
            other => {
                return Err(EsError::illegal(format!(
                    "conflicts may only be \"proceed\" or \"abort\" but was [{other}]"
                )))
            }
        };
        let max_docs = match req.param("max_docs") {
            Some(n) => Some(count_of("max_docs", &json!(n))?),
            None => body.get("max_docs").map(|n| count_of("max_docs", n)).transpose()?,
        };
        if max_docs.is_some_and(|n| n <= 0) {
            return Err(EsError::illegal(format!(
                "[max_docs] parameter cannot be negative or zero, found [{}]",
                max_docs.unwrap_or(0)
            )));
        }
        let batch = match req.param("scroll_size") {
            Some(n) => count_of("scroll_size", &json!(n))?,
            None => batch.unwrap_or(DEFAULT_BATCH as i64),
        };
        if batch <= 0 {
            return Err(EsError::illegal("[scroll_size] must be positive"));
        }
        let pace = match req.param("requests_per_second") {
            None | Some("unlimited") => f64::INFINITY,
            Some(s) => rate_of(s)?,
        };
        let o = Options {
            pace: Pace::of(crate::tasks::paced(pace)),
            batch: batch as usize,
            max_docs: max_docs.map(|n| n as u64),
            slice: None,
            proceed,
            refresh: matches!(req.param("refresh"), Some("" | "true")),
            pipeline: req.param("pipeline").map(String::from),
            absent_is_deleted: false,
        };
        FOUND.set(0);
        crate::tasks::progress(|| progress(&Stats::default(), &o));
        Ok(o)
    }

    /// How long the scroll has to live between two pages: with what [`Options::wait`] may take after one.
    fn keep(&self) -> String {
        if let Some(most) = crate::tasks::rate().filter(|r| *r != self.pace.most.get()) {
            self.pace.set(most);
        }
        let waits = (self.batch as f64 / self.pace.most.get()).ceil();
        let most = crate::util::MAX_KEEP_ALIVE.as_secs();
        format!("{}s", (waits as u64).saturating_add(SCROLL_KEEP_ALIVE).min(most))
    }

    /// Waits until as many documents as were written may be.
    fn wait(&self, s: &mut Stats) -> EsResult<()> {
        use std::time::Duration;
        const AGES: Duration = Duration::from_secs(1 << 30);
        let p = &self.pace;
        p.done.set(s.created + s.updated + s.deleted + s.version_conflicts);
        let (from, mut most) = (p.since.get(), p.most.get());
        let n = p.done.get().saturating_sub(p.before.get()) as f64;
        let all = Duration::try_from_secs_f64(n / most).map_or(AGES, |d| d.min(AGES));
        let (mut left, mut faster) = (all.saturating_sub(from.elapsed()), false);
        let _shown = crate::tasks::Waiting;
        loop {
            if let Some(now) = crate::tasks::rate().filter(|now| *now > most) {
                left = left.mul_f64(most / now);
                (most, faster) = (now, true);
            }
            if left.is_zero() || crate::tasks::cancelled() {
                break;
            }
            crate::memgov::check_search("<by_query>")?;
            crate::search::check_time("the documents from here on were not looked at")?;
            crate::tasks::waits(left);
            let begun = Instant::now();
            std::thread::sleep(left.min(Duration::from_millis(100)));
            s.throttled += begun.elapsed().min(left);
            left = left.saturating_sub(begun.elapsed());
        }
        if faster {
            p.set(most);
        }
        Ok(())
    }
}

/// The counts of the request; `action` names the ones Elasticsearch prints (`delete_by_query` only
/// `deleted`, `update_by_query` no `created`).
fn response(t0: Instant, s: Stats, o: &Options, action: &str) -> EsResult<Response> {
    // the strongest failure: 409 when the request stopped on a conflict, with the counts so far
    let failed = s.failures.iter().filter_map(|f| f["status"].as_u64()).max();
    let cancelled = crate::tasks::cancelled();
    let mut body = json!({
        "took": t0.elapsed().as_millis() as u64,
        "timed_out": false,
        "total": total(&s, o),
        "updated": s.updated,
        "created": s.created,
        "deleted": s.deleted,
        "batches": s.batches,
        "version_conflicts": s.version_conflicts,
        "noops": s.noops,
        "retries": {"bulk": s.retries, "search": s.search_retries},
        "throttled_millis": s.throttled.as_millis() as u64,
        "requests_per_second": if cancelled { -1.0 } else { o.pace.shown() },
        "canceled": "by user request",
        "throttled_until_millis": 0,
        "failures": s.failures,
    });
    if let Some(o) = body.as_object_mut() {
        if !cancelled {
            o.shift_remove("canceled");
        }
        match action {
            // (`shift_remove` keeps the order of the keys; `remove` would move `failures` up)
            "delete" => {
                o.shift_remove("updated");
                o.shift_remove("created");
            }
            "update" => {
                o.shift_remove("created");
            }
            _ => {}
        }
    }
    let status = failed.map_or(200, |f| f.max(200) as u16);
    Ok(Response::json(status, crate::util_fmt::to_vec(&body)))
}

/// Parameters of `_delete_by_query` and `_update_by_query` the search of their documents takes.
const WHICH: &[&str] = &[
    "routing",
    "preference",
    "terminate_after",
    "ignore_unavailable",
    "allow_no_indices",
    "expand_wildcards",
];

fn which(req: &Request) -> Vec<(String, String)> {
    let named = |k: &str| WHICH.contains(&k);
    req.query.iter().filter(|(k, _)| named(k)).cloned().collect()
}

/// A page of a search that not every shard answered: the documents of the others would be left out without a word.
fn check_whole(page: &J) -> EsResult<()> {
    let failed = page["_shards"]["failed"].as_u64().unwrap_or(0);
    if failed == 0 && page["timed_out"] != true {
        return Ok(());
    }
    let first = &page["_shards"]["failures"][0]["reason"]["reason"];
    let why = first.as_str().unwrap_or("the search timed out");
    Err(EsError::new(
        503,
        "search_phase_execution_exception",
        format!("the documents of [{failed}] shards could not be read: {why}"),
    ))
}

/// The answer to a search, with the texts of the documents in place of their values.
fn page_as_written(srv: &Server, method: &str, path: &str, query: Vec<(String, String)>, body: &J) -> EsResult<J> {
    #[derive(serde::Deserialize)]
    struct Page {
        hits: Hits,
    }
    #[derive(serde::Deserialize)]
    struct Hits {
        hits: Vec<Hit>,
    }
    #[derive(serde::Deserialize)]
    struct Hit {
        _source: Option<Box<serde_json::value::RawValue>>,
    }
    let r = srv.route_own(&Request {
        method: method.into(),
        path: path.into(),
        query,
        headers: vec![],
        body: serde_json::to_vec(body).unwrap_or_default(),
    })?;
    // (an answer that is no page of hits has no documents)
    let texts: Option<Page> = crate::api::guarded_reading(|| Ok(crate::jsonin::from_slice(&r.body).ok()))?;
    let mut page = srv.answer_of(r)?;
    let hits = page["hits"]["hits"].as_array_mut().into_iter().flatten();
    for (hit, text) in hits.zip(texts.into_iter().flat_map(|p| p.hits.hits)) {
        if let Some(text) = text._source {
            crate::memgov::try_made(text.get().len(), "<by_query>")?;
            // (a line break between two values: in a string it is escaped. A bulk has a document in a line)
            let text = text.get();
            hit["_source"] = match text.contains(['\n', '\r']) {
                true => crate::util::raw_json(&text.replace(['\n', '\r'], " ")),
                false => crate::util::raw_json(text),
            };
        }
    }
    Ok(page)
}

/// The `_source` of a search whose documents are written again: with their vectors, which a search leaves out unless it
/// is asked for them. `asked`: what the request says, which goes before.
fn whole_source(asked: Option<&J>) -> J {
    let mut filter = match asked {
        None | Some(J::Bool(true)) => serde_json::Map::new(),
        Some(J::Object(o)) => o.clone(),
        Some(names @ (J::String(_) | J::Array(_))) => {
            serde_json::Map::from_iter([("includes".to_string(), names.clone())])
        }
        // (nothing of the source, or what the search refuses)
        Some(other) => return other.clone(),
    };
    filter.entry("exclude_vectors").or_insert(J::Bool(false));
    J::Object(filter)
}

/// Scrolls over the documents matching `search` in `index` and hands every page of hits to `batch`, which
/// returns `false` to stop early. The scroll context is released on every exit path. `as_written`: a `_source` is the
/// text it was sent as (see [`crate::util::raw_json`]). `search` has the `size` of a page.
#[allow(clippy::too_many_arguments)]
pub(crate) fn scan(
    srv: &Server,
    index: &str,
    which: &[(String, String)],
    keep: Option<&dyn Fn() -> String>,
    mut search: J,
    as_written: bool,
    takes: impl Fn(&J) -> bool,
    mut batch: impl FnMut(&[J]) -> EsResult<bool>,
) -> EsResult<()> {
    let size = search["size"].as_u64().unwrap_or(0) as usize;
    let keep = || keep.map_or_else(|| format!("{SCROLL_KEEP_ALIVE}s"), |k| k());
    search["sort"] = json!(["_doc"]);
    let wants = search.get("_source") != Some(&J::Bool(false));
    // (the vectors of a semantic text come with the others. They are made anew where it is written: a script may have
    // changed the text, another index may have another model)
    let of_texts = crate::semantic::KEY;
    let bare =
        search["_source"]["exclude_vectors"] == json!(false) && !search["_source"].to_string().contains(of_texts);
    search["seq_no_primary_term"] = json!(true);
    search["version"] = json!(true);
    search["track_total_hits"] = json!(true);
    // (nobody else knows this scroll: that it goes on changes nothing for the request)
    let ask = |method: &str, path: &str, query: Vec<(String, String)>, body: &J| {
        crate::memgov::apart(|| {
            crate::util::names_anew(|| match as_written {
                true => page_as_written(srv, method, path, query, body),
                false => srv.dispatch(method, path, query, body),
            })
        })
    };
    // (a search that takes long ends with the task it is for)
    let find =
        |path: &str, query: Vec<(String, String)>, body: &J| crate::tasks::stoppable(|| ask("POST", path, query, body));
    let first = find(
        &format!("/{}/_search", crate::util::url_encode(index)),
        [
            ("scroll".to_string(), keep()),
            ("allow_partial_search_results".to_string(), "false".to_string()),
        ]
        .into_iter()
        .chain(which.iter().cloned())
        .collect(),
        &search,
    )?;
    let mut scroll_id = first["_scroll_id"].as_str().map(String::from);
    // (how much there is, for who follows the task)
    FOUND.set(first["hits"]["total"]["value"].as_u64().unwrap_or(0));
    let mut page = first;
    // (whatever ends the loop, the scroll is given back below)
    let result = crate::memgov::guarded(|| loop {
        crate::tasks::go_on()?;
        check_whole(&page)?;
        crate::memgov::check_search("<by_query>")?;
        crate::search::check_time("the documents from here on were not looked at")?;
        let mut hits = match page["hits"]["hits"].take() {
            J::Array(hits) => hits,
            _ => {
                return Err(EsError::new(
                    500,
                    "illegal_state_exception",
                    "the answer of the search has no hits",
                ))
            }
        };
        let whole = hits.len();
        hits.retain(&takes);
        if bare && as_written {
            // (only a source that has some of them is taken apart)
            for h in &mut hits {
                let has = |t: &str| t.contains(of_texts);
                if let Some(v) = crate::util::raw_text(&h["_source"])
                    .filter(|t| has(t))
                    .map(str::to_owned)
                {
                    h["_source"] = crate::api::guarded_reading(|| {
                        crate::util::read_back::<J>(v.as_bytes(), "the source of a document")
                    })?;
                }
            }
        }
        if bare {
            let sources = hits.iter_mut().filter_map(|h| h.get_mut("_source")?.as_object_mut());
            sources.for_each(|o| {
                o.shift_remove(of_texts);
            });
        }
        if let Some(h) = hits.iter().find(|h| wants && h.get("_source").is_none()) {
            let name = |k: &str| h[k].as_str().unwrap_or("");
            let why = format!("[{}][{}] didn't store _source", name("_index"), name("_id"));
            return Err(EsError::illegal(why));
        }
        if whole == 0 || (!hits.is_empty() && !batch(&hits)?) || whole < size {
            return Ok(());
        }
        let Some(id) = &scroll_id else { return Ok(()) };
        page = find("/_search/scroll", vec![], &json!({"scroll": keep(), "scroll_id": id}))?;
        if let Some(next) = page["_scroll_id"].as_str() {
            scroll_id = Some(next.to_string());
        }
    });
    if let Some(id) = scroll_id {
        let _ = ask("DELETE", "/_search/scroll", vec![], &json!({"scroll_id": id}));
    }
    result
}

thread_local! {
    /// The number of documents the scan of this thread goes over.
    static FOUND: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The documents the request is about: those that were found, or as many as it may change.
fn total(s: &Stats, o: &Options) -> u64 {
    // (of a slice only its own documents are known, those it has seen)
    let found = if o.slice.is_some() { 0 } else { s.found.max(FOUND.get()) };
    let all = s.total.max(found);
    o.max_docs.map_or(all, |m| all.min(m))
}

/// How far the request is, as its task shows it.
fn progress(s: &Stats, o: &Options) -> J {
    json!({
        "total": total(s, o), "updated": s.updated, "created": s.created, "deleted": s.deleted,
        "batches": s.batches, "version_conflicts": s.version_conflicts, "noops": s.noops,
        "retries": {"bulk": s.retries, "search": s.search_retries},
        "throttled_millis": s.throttled.as_millis() as u64,
        "requests_per_second": o.pace.shown(), "throttled_until_millis": 0
    })
}

/// [`progress`] of a request that is to begin.
pub(crate) fn not_begun() -> J {
    json!({
        "total": 0, "updated": 0, "created": 0, "deleted": 0, "batches": 0, "version_conflicts": 0, "noops": 0,
        "retries": {"bulk": 0, "search": 0}, "throttled_millis": 0, "requests_per_second": -1.0,
        "throttled_until_millis": 0
    })
}

/// Sends one bulk request and folds its items into the statistics. Returns `false` when the request must
/// stop: a failure, or a version conflict without `conflicts=proceed`. The operations that found no memory are sent
/// again for a while, as Elasticsearch does.
fn bulk(srv: &Server, lines: String, s: &mut Stats, o: &Options) -> EsResult<bool> {
    let mut lines = lines.into_bytes();
    s.batches += 1;
    for wait in [500, 1000, 2000, 4000, 8000, 8000, 8000, 8000] {
        let (go_on, full, sent) = bulk_once(srv, lines, s, o)?;
        if full.is_empty() {
            if go_on && o.more(s) {
                o.wait(s)?;
            }
            return Ok(go_on);
        }
        if !go_on {
            s.failures.extend(full.into_iter().map(|(_, f)| f));
            return Ok(false);
        }
        lines = operations(&sent, full.iter().map(|(i, _)| *i));
        drop((sent, full));
        s.retries += 1;
        std::thread::sleep(std::time::Duration::from_millis(wait));
        if crate::tasks::cancelled() {
            return Ok(false);
        }
        crate::memgov::check_search("<by_query>")?;
        crate::search::check_time("the rest of a batch found no memory and was not sent again")?;
    }
    let (go_on, full, _) = bulk_once(srv, lines, s, o)?;
    let whole = full.is_empty();
    s.failures.extend(full.into_iter().map(|(_, f)| f));
    Ok(go_on && whole)
}

/// Those operations of a bulk, which are in their order.
fn operations(body: &[u8], which: impl Iterator<Item = usize>) -> Vec<u8> {
    let mut lines = body.split_inclusive(|b| *b == b'\n');
    let (mut at, mut out) = (0, Vec::new());
    for i in which {
        while let Some(action) = lines.next() {
            let source = match action.starts_with(b"{\"delete\"") {
                true => &[][..],
                false => lines.next().unwrap_or_default(),
            };
            at += 1;
            if at > i {
                out.extend_from_slice(action);
                out.extend_from_slice(source);
                break;
            }
        }
    }
    out
}

/// The operations of a bulk that found no memory, by their places in it, with what is said of them.
type Full = Vec<(usize, J)>;

fn bulk_once(srv: &Server, lines: Vec<u8>, s: &mut Stats, o: &Options) -> EsResult<(bool, Full, Vec<u8>)> {
    let req = Request {
        method: "POST".into(),
        path: "/_bulk".into(),
        query: o.pipeline.iter().map(|p| ("pipeline".to_string(), p.clone())).collect(),
        headers: vec![],
        body: lines,
    };
    // (the batches after it can be refused again: the request then ends with what was done, as with a failure)
    let v = crate::memgov::apart(|| {
        let resp = crate::util::names_anew(|| srv.route_own(&req))?;
        // (done, whether its answer can be read or not)
        if resp.status < 400 {
            s.written = true;
            s.unread = true;
        }
        srv.answer_of(resp)
    });
    crate::memgov::note_change();
    let v = v?;
    s.unread = false;
    let (mut go_on, mut full) = (true, Vec::new());
    for (i, item) in v["items"].as_array().into_iter().flatten().enumerate() {
        let Some((_, it)) = item.as_object().and_then(|o| o.iter().next()) else {
            continue;
        };
        if matches!(it["result"].as_str(), Some("created" | "updated" | "deleted")) {
            let index = it["_index"].as_str().unwrap_or("");
            if !s.changed.contains(index) {
                s.changed.insert(index.to_string());
            }
        }
        match (it["status"].as_u64().unwrap_or(500), it["result"].as_str()) {
            (_, Some("created")) => s.created += 1,
            (_, Some("updated")) => s.updated += 1,
            (_, Some("deleted")) => s.deleted += 1,
            (_, Some("noop")) => s.noops += 1,
            (404, Some("not_found")) if o.absent_is_deleted && it["error"].is_null() => s.deleted += 1,
            // (a destination that is not there is no conflict)
            (st @ (409 | 404), _)
                if st == 409 || it["error"].is_null() || it["error"]["type"] == "document_missing_exception" =>
            {
                // changed or removed since the snapshot was taken
                s.version_conflicts += 1;
                if !o.proceed {
                    s.failures.push(failure(it, 409));
                    go_on = false;
                }
            }
            (429, _) => full.push((i, failure(it, 429))),
            (status, _) => {
                s.failures.push(failure(it, status));
                go_on = false;
            }
        }
    }
    crate::memgov::unstoppable(|| crate::tasks::progress(|| progress(s, o)));
    Ok((go_on, full, req.body))
}

/// [`bulk`] of changes to `hits`: they are addressed by the index they are in, where the request may have named an
/// alias.
fn bulk_of(srv: &Server, hits: &[J], lines: String, s: &mut Stats, o: &Options) -> EsResult<bool> {
    if !crate::scope::is_limited() {
        return bulk(srv, lines, s, o);
    }
    let names: crate::btree::BTreeSet<String> = hits
        .iter()
        .filter_map(|h| h["_index"].as_str().map(String::from))
        .collect();
    crate::scope::with_names(names, || bulk(srv, lines, s, o))
}

/// A request that ends for want of memory or time after its first batches, or as a shard of its search has gone, is
/// answered with what they did, and why it ended; `any`: also one that ends for another reason (its source, another
/// cluster, has gone).
fn tell(ended: EsResult<()>, s: &mut Stats, any: bool) -> EsResult<()> {
    let of_shards = |e: &EsError| e.status >= 500 || e.typ == "search_context_missing_exception";
    match ended {
        // (it has done what it has done)
        Err(e) if e.typ == crate::memgov::CANCELLED && crate::tasks::cancelled() => Ok(()),
        Err(e) if (any || e.status == 429 || e.typ == "timeout_exception" || of_shards(&e)) && s.written => {
            s.failures.push(crate::memgov::unstoppable(|| {
                let unread = if s.unread {
                    "; the last batch was written, but its documents are not counted here"
                } else {
                    ""
                };
                json!({"reason": {"type": e.typ, "reason": format!("{}{unread}", e.reason)}, "status": e.status})
            }));
            Ok(())
        }
        r => r,
    }
}

fn failure(item: &J, status: u64) -> J {
    json!({
        "index": item["_index"],
        "id": item["_id"],
        "cause": item.get("error").cloned().unwrap_or_else(|| json!({
            "type": "version_conflict_engine_exception",
            "reason": format!("[{}]: version conflict, the document was changed or deleted", item["_id"].as_str().unwrap_or("")),
        })),
        "status": status,
    })
}

/// The `if_seq_no` condition of a bulk action for a hit of the snapshot, with the hit's custom routing:
/// without it a routed document is looked up on the shard of its id.
fn condition(hit: &J) -> String {
    let routing = match hit.get("_routing") {
        Some(r @ J::String(_)) => format!(",\"routing\":{r}"),
        _ => String::new(),
    };
    format!(
        "\"if_seq_no\":{},\"if_primary_term\":{}{routing}",
        hit["_seq_no"].as_u64().unwrap_or(0),
        hit["_primary_term"].as_u64().unwrap_or(crate::index::PRIMARY_TERM)
    )
}

fn meta_line(action: &str, index: &J, id: &J, extra: &str) -> String {
    let sep = if extra.is_empty() { "" } else { "," };
    format!("{{\"{action}\":{{\"_index\":{index},\"_id\":{id}{sep}{extra}}}}}\n")
}

/// How many of the hits fit under `max_docs`, with those that are changed already.
fn take(hits: &[J], o: &Options, s: &Stats) -> usize {
    match o.max_docs {
        Some(max) => hits.len().min(max.saturating_sub(s.changes()) as usize),
        None => hits.len(),
    }
}

/// The script of a by-query request, with a stored script resolved.
fn script_of(
    srv: &Server,
    body: &J,
    context: &'static crate::painless::Context,
    of: Option<&str>,
) -> EsResult<Option<crate::painless::Updates>> {
    match body.get("script") {
        None | Some(J::Null) => Ok(None),
        Some(def) => {
            match of {
                Some(of) => crate::painless::shape(def)
                    .map_err(|e| EsError::wrapped(e, &format!("[{of}] failed to parse field [script]")))?,
                None => crate::painless::shape_in_map(def, true)?,
            }
            crate::painless::Updates::new(&srv.script_def(def)?, context).map(Some)
        }
    }
}

/// Refreshes the indices that were written, which are others than the request names: behind an alias, hidden ones, those
/// a script has chosen.
fn refresh(srv: &Server, o: &Options, s: &Stats) {
    // (as in Elasticsearch: only where something was changed)
    if o.refresh && !s.changed.is_empty() && !crate::tasks::cancelled() {
        // (one that was deleted meanwhile must not keep the others from being refreshed)
        let lenient = vec![
            ("ignore_unavailable".to_string(), "true".to_string()),
            ("expand_wildcards".to_string(), "all".to_string()),
        ];
        let names: Vec<&str> = s.changed.iter().map(String::as_str).collect();
        let path = format!("/{}/_refresh", crate::util::url_encode(&names.join(",")));
        let ask = || srv.dispatch("POST", &path, lenient, &J::Null);
        let _ = crate::memgov::unstoppable(|| crate::scope::with_names(s.changed.iter().cloned(), ask));
    }
}

pub fn delete_by_query(srv: &Server, req: &Request, index: &str) -> EsResult<Response> {
    let t0 = Instant::now();
    let body = crate::api::body_json(req)?;
    let query = crate::querystring::from_url(&req.query)
        .or_else(|| body.get("query").cloned())
        .ok_or_else(|| {
            EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: query is missing;",
            )
        })?;
    only("a delete by query", &body, &["query", "conflicts", "max_docs", "slice"])?;
    let mut o = Options::parse(req, &body, None)?;
    o.slice = slice_of(&body)?;
    let mut s = Stats::default();
    let ended = scan(
        srv,
        index,
        &which(req),
        Some(&|| o.keep()),
        json!({"query": query, "_source": false, "size": o.page()}),
        false,
        |h| o.takes(h),
        |hits| {
            let n = take(hits, &o, &s);
            s.total += n as u64;
            // (what is made of a page changes nothing yet)
            let lines = crate::api::guarded_reading(|| {
                let mut lines = String::with_capacity(n * 96);
                for h in &hits[..n] {
                    lines.push_str(&meta_line("delete", &h["_index"], &h["_id"], &condition(h)));
                }
                Ok(lines)
            })?;
            let go_on = n == 0 || bulk_of(srv, &hits[..n], lines, &mut s, &o)?;
            Ok(go_on && o.more(&s))
        },
    );
    tell(ended, &mut s, false)?;
    refresh(srv, &o, &s);
    crate::memgov::unstoppable(|| response(t0, s, &o, "delete"))
}

pub fn update_by_query(srv: &Server, req: &Request, index: &str) -> EsResult<Response> {
    let t0 = Instant::now();
    let body = crate::api::body_json(req)?;
    let script = script_of(srv, &body, &crate::painless::context::UPDATE_BY_QUERY, None)?;
    let query = crate::querystring::from_url(&req.query)
        .or_else(|| body.get("query").cloned())
        .unwrap_or_else(|| json!({"match_all": {}}));
    let keys = ["query", "conflicts", "max_docs", "slice", "script"];
    only("an update by query", &body, &keys)?;
    let mut o = Options::parse(req, &body, None)?;
    o.slice = slice_of(&body)?;
    let mut s = Stats::default();
    let takes = |h: &J| o.takes(h);
    // without a script every document is indexed again as it is: it picks up mapping changes
    let ended = scan(
        srv,
        index,
        &which(req),
        Some(&|| o.keep()),
        json!({"query": query, "_source": whole_source(None), "size": o.page()}),
        script.is_none(),
        takes,
        |hits| {
            let n = take(hits, &o, &s);
            s.total += n as u64;
            let lines = crate::api::guarded_reading(|| {
                let mut lines = String::new();
                for h in &hits[..n] {
                    let source = match &script {
                        None => Some(h["_source"].clone()),
                        Some(update) => {
                            let meta = [
                                ("_index", h["_index"].clone()),
                                ("_id", h["_id"].clone()),
                                ("_routing", h.get("_routing").cloned().unwrap_or(J::Null)),
                                ("_version", json!(-1)),
                            ];
                            match update.run(h["_source"].clone(), &meta, "index")?.0 {
                                crate::painless::Outcome::Index(src) => Some(src),
                                crate::painless::Outcome::Delete => {
                                    lines.push_str(&meta_line("delete", &h["_index"], &h["_id"], &condition(h)));
                                    None
                                }
                                crate::painless::Outcome::Noop => {
                                    s.noops += 1;
                                    None
                                }
                            }
                        }
                    };
                    if let Some(source) = source {
                        lines.push_str(&meta_line("index", &h["_index"], &h["_id"], &condition(h)));
                        match crate::util::raw_text(&source) {
                            Some(text) => lines.push_str(text),
                            None => lines.push_str(&source.to_string()),
                        }
                        lines.push('\n');
                    }
                }
                Ok(lines)
            })?;
            if lines.is_empty() {
                s.batches += (n > 0) as u64;
                return Ok(o.more(&s));
            }
            let go_on = n == 0 || bulk_of(srv, &hits[..n], lines, &mut s, &o)?;
            Ok(go_on && o.more(&s))
        },
    );
    tell(ended, &mut s, false)?;
    refresh(srv, &o, &s);
    crate::memgov::unstoppable(|| response(t0, s, &o, "update"))
}

/// The index that writes to `name` go to, if there is one already.
fn concrete_target(srv: &Server, name: &str) -> EsResult<Option<rdb_common::sync::Arc<crate::index::Index>>> {
    match crate::datastream::current(srv, name) {
        Some(i) => Ok(Some(i)),
        None => srv.cat().write_index(name),
    }
}

pub fn reindex(srv: &Server, req: &Request) -> EsResult<Response> {
    let t0 = Instant::now();
    let body = crate::api::body_json(req)?;
    let script = script_of(srv, &body, &crate::painless::context::REINDEX, Some("reindex"))?;
    let missing = |what: &str| {
        EsError::new(
            400,
            "action_request_validation_exception",
            format!("Validation Failed: 1: {what} is missing;"),
        )
    };
    let source = body.get("source").ok_or_else(|| missing("source"))?;
    let dest = body.get("dest").ok_or_else(|| missing("dest"))?;
    let remote = crate::remote::of(source)?;
    only(
        "a reindex",
        &body,
        &["source", "dest", "conflicts", "max_docs", "script"],
    )?;
    let keys = ["index", "query", "size", "_source", "slice", "remote"];
    only("the [source] of a reindex", source, &keys)?;
    let keys = ["index", "op_type", "version_type", "routing", "pipeline"];
    only("the [dest] of a reindex", dest, &keys)?;
    let pipeline = dest.get("pipeline").and_then(|x| x.as_str()).map(String::from);
    let from = match source.get("index") {
        Some(J::String(s)) => s.clone(),
        Some(J::Array(a)) => {
            let names: Option<Vec<&str>> = a.iter().map(J::as_str).collect();
            names
                .ok_or_else(|| EsError::illegal("[index] of [source] must be a name or a list of names"))?
                .join(",")
        }
        _ => return Err(missing("index")),
    };
    if from.split(',').all(|n| n.trim().is_empty()) {
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: use _all if you really want to copy from all existing indexes;",
        ));
    }
    let to = dest
        .get("index")
        .and_then(|x| x.as_str())
        .ok_or_else(|| missing("index"))?;
    // (by the indices the names stand for: a batch is written with no regard to what another client did meanwhile)
    let into = concrete_target(srv, to).or_else(|e| match crate::scope::visible(&srv.cat(), to) {
        true => Err(e),
        // (who may not see the name is not told what it is: the write is refused)
        false => Ok(None),
    })?;
    if let Some(into) = into.filter(|_| remote.is_none()) {
        let read = crate::join::indices_of(srv, &from).unwrap_or_default();
        if read.iter().any(|i| i.name == into.name) {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                format!(
                    "Validation Failed: 1: reindex cannot write into an index its reading from [{}];",
                    into.name
                ),
            ));
        }
    }
    let action = match dest.get("op_type").and_then(|x| x.as_str()).unwrap_or("index") {
        "index" => "index",
        "create" => "create",
        other => {
            return Err(EsError::illegal(format!(
                "opType must be 'create' or 'index', found: [{other}]"
            )))
        }
    };
    if !matches!(
        dest.get("version_type").and_then(|x| x.as_str()),
        None | Some("internal")
    ) {
        return Err(EsError::unsupported("reindex with an external version_type"));
    }
    // the routing of a document in the destination: its own, none, or one for all
    let to_routing = |h: &J| match dest.get("routing").and_then(|r| r.as_str()) {
        None | Some("keep") => h.get("_routing").cloned().unwrap_or(J::Null),
        Some("discard") => J::Null,
        Some(r) => json!(r.strip_prefix('=').unwrap_or(r)),
    };
    if let Some(r) = dest.get("routing").filter(|r| !r.is_null()) {
        if !r
            .as_str()
            .is_some_and(|r| matches!(r, "keep" | "discard") || r.starts_with('='))
        {
            return Err(EsError::illegal("Unsupported routing command"));
        }
    }
    let extra = |r: &J| match r {
        J::Null => String::new(),
        J::String(_) => format!("\"routing\":{r}"),
        r => format!("\"routing\":\"{r}\""),
    };
    let size = source.get("size").map(|n| count_of("size", n)).transpose()?;
    let mut o = Options::parse(req, &body, size)?;
    o.slice = slice_of(source)?;
    o.absent_is_deleted = true;
    if pipeline.is_some() {
        o.pipeline = pipeline;
    }
    let mut search = json!({"query": source.get("query").cloned().unwrap_or_else(|| json!({"match_all": {}}))});
    search["_source"] = whole_source(source.get("_source"));
    // (without the source there is nothing to write, wherever it is read)
    if remote.is_some() || source.get("_source") == Some(&J::Bool(false)) {
        let invalid = |why: String| {
            let why = format!("Validation Failed: 1: {why};");
            Err(EsError::new(400, "action_request_validation_exception", why))
        };
        if source.get("_source") == Some(&J::Bool(false)) {
            return invalid("_source:false is not supported in this context".into());
        }
        if source.get("slice").is_some() {
            return invalid("reindex from remote sources doesn't support source.slice".into());
        }
        if let Some(n) = req.param("slices").filter(|n| *n != "1") {
            return invalid(format!(
                "reindex from remote sources doesn't support slices > 1 but was [{n}]"
            ));
        }
        if source.get("query").is_some_and(|q| !q.is_object()) {
            return Err(EsError::illegal("Expected [query] to be an object"));
        }
    }
    let to_json = json!(to);
    FOUND.set(0);
    let mut s = Stats::default();
    let takes = |h: &J| o.takes(h);
    search["size"] = json!(o.page());
    let write = |hits: &[J]| {
        crate::tasks::go_on()?;
        if let Some(r) = &remote {
            (s.found, s.search_retries) = (r.found.get(), r.retries.get());
        }
        let n = take(hits, &o, &s);
        s.total += n as u64;
        let lines = crate::api::guarded_reading(|| {
            let mut lines = String::new();
            for h in &hits[..n] {
                let Some(update) = &script else {
                    lines.push_str(&meta_line(action, &to_json, &h["_id"], &extra(&to_routing(h))));
                    match crate::util::raw_text(&h["_source"]) {
                        Some(text) => lines.push_str(text),
                        None => lines.push_str(&h["_source"].to_string()),
                    }
                    lines.push('\n');
                    continue;
                };
                // the script sees the document as it will be written: it may change the destination and the id
                let meta = [
                    ("_index", to_json.clone()),
                    ("_id", h["_id"].clone()),
                    ("_routing", to_routing(h)),
                    ("_version", json!(-1)),
                ];
                let (outcome, mut ctx) = update.run(h["_source"].clone(), &meta, action)?;
                if !matches!(&ctx["_version"], J::Null) && ctx["_version"] != json!(-1) {
                    return Err(EsError::new(
                        400,
                        "action_request_validation_exception",
                        "Validation Failed: 1: internal versioning can not be used for optimistic concurrency control. \
                         Please use `if_seq_no` and `if_primary_term` instead;",
                    ));
                }
                for k in ["_index", "_id"] {
                    if ctx[k].is_number() || ctx[k].is_boolean() {
                        ctx[k] = J::String(ctx[k].to_string());
                    }
                }
                let (dest, id, routing) = (&ctx["_index"], &ctx["_id"], extra(&ctx["_routing"]));
                if !dest.is_string() || !(id.is_string() || id.is_null()) {
                    return Err(EsError::illegal(
                        "ctx._index must be a string and ctx._id a string or null",
                    ));
                }
                match outcome {
                    crate::painless::Outcome::Index(src) => {
                        if id.is_null() {
                            // no id: the destination assigns one
                            let sep = if routing.is_empty() { "" } else { "," };
                            lines.push_str(&format!("{{\"{action}\":{{\"_index\":{dest}{sep}{routing}}}}}\n"));
                        } else {
                            lines.push_str(&meta_line(action, dest, id, &routing));
                        }
                        lines.push_str(&src.to_string());
                        lines.push('\n');
                    }
                    crate::painless::Outcome::Delete => lines.push_str(&meta_line("delete", dest, id, &routing)),
                    crate::painless::Outcome::Noop => s.noops += 1,
                }
            }
            Ok(lines)
        })?;
        if lines.is_empty() {
            s.batches += (n > 0) as u64;
        }
        let go_on = lines.is_empty() || bulk(srv, lines, &mut s, &o)?;
        Ok(go_on && o.more(&s))
    };
    let ended = match &remote {
        None => scan(
            srv,
            &from,
            &[],
            Some(&|| o.keep()),
            search,
            script.is_none(),
            takes,
            write,
        ),
        Some(r) => {
            let want = crate::remote::Wanted {
                index: &from,
                query: source.get("query"),
                source: source.get("_source"),
                size: o.batch,
                keep: &|| o.keep(),
                max_docs: o.max_docs,
                as_written: script.is_none(),
            };
            r.scan(&want, write)
        }
    };
    s.search_retries = remote.as_ref().map_or(0, |r| r.retries.get());
    tell(ended, &mut s, remote.is_some())?;
    refresh(srv, &o, &s);
    crate::memgov::unstoppable(|| response(t0, s, &o, "reindex"))
}

/// Writes what `search` (`query`, `_source`) finds in the shard `shard` of the indices `from` into the index `to`, with
/// new ids: documents of two indices may have the same. `false`: some were refused.
pub(crate) fn copy(srv: &Server, from: &str, shard: u32, mut search: J, to: &str) -> EsResult<bool> {
    let o = Options {
        batch: DEFAULT_BATCH,
        max_docs: None,
        slice: None,
        proceed: false,
        refresh: false,
        pipeline: None,
        absent_is_deleted: false,
        pace: Pace::of(f64::INFINITY),
    };
    search["size"] = json!(o.batch);
    search["_source"] = whole_source(search.get("_source"));
    let action = format!("{}\n", json!({"create": {"_index": to}}));
    let mut s = Stats::default();
    scan(
        srv,
        from,
        &[("preference".to_string(), format!("_shards:{shard}"))],
        None,
        search,
        false,
        |_| true,
        |hits| {
            let lines = crate::api::guarded_reading(|| {
                let mut lines = String::new();
                for h in hits {
                    lines.push_str(&action);
                    // (a number is written anew, as Java does: a keyword made of it has that text)
                    lines.push_str(&String::from_utf8_lossy(&crate::util_fmt::to_vec(&h["_source"])));
                    lines.push('\n');
                }
                Ok(lines)
            })?;
            crate::scope::with_names([to.to_string()], || bulk(srv, lines, &mut s, &o))
        },
    )?;
    Ok(s.failures.is_empty())
}

#[cfg(test)]
mod again_tests {
    use super::operations;

    #[test]
    fn the_operations_that_found_no_memory_are_sent_again() {
        let (a, b) = (
            "{\"delete\":{\"_id\":\"1\"}}\n",
            "{\"index\":{\"_id\":\"2\"}}\n{\"delete\":1}\n",
        );
        let (c, d) = ("{\"create\":{}}\n{}\n", "{\"delete\":{\"_id\":\"4\"}}\n");
        let all = [a, b, c, d].concat();
        let some = |which: &[usize]| String::from_utf8(operations(all.as_bytes(), which.iter().copied())).unwrap();
        assert_eq!(some(&[0, 1, 2, 3]), all);
        assert_eq!(some(&[1, 3]), [b, d].concat());
        assert_eq!(some(&[2]), c);
        assert_eq!(some(&[]), "");
    }
}
