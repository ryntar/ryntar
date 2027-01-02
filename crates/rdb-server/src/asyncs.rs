//! Searches that a client does not wait for: `_async_search`, `_query/async`, `_eql/search` and `_sql`; and the rows of a statement
//! that the next pages are made of.
//!
//! Each runs on a thread of its own, as the request without the word `async` would. What it gave is kept in memory, on
//! the node it runs on, until `keep_alive` is over or it is deleted: it does not survive a restart (Elasticsearch keeps
//! it in an index). The id names the node, so any node of the cluster answers for it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use base64::Engine;
use rdb_common::sync::{Arc, Condvar, LazyLock, Mutex};
use serde_json::{json, Value as J};

use crate::api::{ok, Server};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};

/// So many run at once on a node: each has a thread, and nobody waits for it.
const MOST_RUNNING: usize = 256;
/// `search.max_async_search_response_size` of Elasticsearch: what is longer is not kept.
const LONGEST: usize = 10 << 20;
/// `search.async_search` of Elasticsearch: at least this long.
pub(crate) const DEFAULT_KEEP: Duration = Duration::from_secs(5 * 86_400);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Kind {
    Search,
    Esql,
    Eql,
    /// the page of a statement, which whoever asks for it writes as wanted
    Sql,
    /// rows of a statement, one in a line ([`keep_lines`])
    Rows,
}

/// The answer, or the error (a whole error body), its status and when it came.
struct Done {
    status: u16,
    /// the text of an answer; of an error the body
    text: String,
    error: Option<J>,
    at: u64,
    /// how the names in it are typed, if who asks for it wants them so
    names: Option<crate::typedkeys::Kept>,
}

impl Done {
    fn bytes(&self) -> usize {
        self.names.as_ref().map_or(0, |n| n.bytes())
            + self.text.len()
            + self.error.as_ref().map_or(0, crate::util::json_heap)
    }

    /// An error that is as long as what the client sent stays for days: its beginning is enough then.
    fn shorten(&mut self) {
        const LONG: usize = 16 << 10;
        if self.error.is_none() || self.bytes() <= LONG {
            return;
        }
        let of = |k: &str| {
            let v = self.error.as_ref().and_then(|e| e[k].as_str()).unwrap_or("exception");
            crate::util::shortened(v).into_owned()
        };
        let e = EsError::new(self.status, &of("type"), of("reason"));
        let mut v = e.to_json();
        v["status"] = json!(e.status);
        self.text = v.to_string();
        self.error = Some(J::Object(e.cause()));
    }
}

/// What these take together: each has a place of its own, too.
fn kept_by(all: &HashMap<String, Arc<Job>>) -> usize {
    all.values().map(|j| size(j)).sum()
}

fn size(j: &Job) -> usize {
    // (an answer that is on its way to the client is not kept)
    let kept = j.done().filter(|_| !j.passes.load(Ordering::Relaxed));
    1024 + kept.map_or(0, |d| d.bytes())
}

struct Job {
    kind: Kind,
    /// who sent it ([`crate::scope::caller`]): to another one it is not there
    owner: Option<String>,
    start: u64,
    expires: AtomicU64,
    done: Mutex<Option<Arc<Done>>>,
    told: Condvar,
    cancelled: AtomicBool,
    /// of a query of ES|QL: who wants no more rows than it has read, and what it has done
    watched: Option<Arc<Watched>>,
    /// the client waits for the answer, and nothing is kept after it: it counts for no limit of what is kept
    passes: AtomicBool,
    /// what of [`SHAPES`] the answer was asked for with
    shaped: Vec<&'static str>,
}

/// The parameters that give an answer another shape. It is made once: who reads it can have no other. (Only the names of
/// aggregations may be typed, or not, for each who reads it: [`Done::names`].)
const SHAPES: [&str; 1] = ["rest_total_hits_as_int"];

fn shapes(req: &Request) -> Vec<&'static str> {
    SHAPES.into_iter().filter(|k| req.flag(k)).collect()
}

static JOBS: LazyLock<Mutex<HashMap<String, Arc<Job>>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// The threads at work, also those whose search was deleted meanwhile.
static RUNNING: AtomicUsize = AtomicUsize::new(0);

/// One of [`RUNNING`], while it lives.
struct Running;

impl Running {
    fn begin() -> Option<Running> {
        let more = |n: usize| (n < MOST_RUNNING).then_some(n + 1);
        let had = RUNNING.try_update(Ordering::SeqCst, Ordering::SeqCst, more);
        had.is_ok().then_some(Running)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        RUNNING.fetch_sub(1, Ordering::SeqCst);
    }
}

/// How many are at work: a server that ends waits for them, they read its data.
pub(crate) fn running() -> usize {
    RUNNING.load(Ordering::SeqCst)
}

fn jobs() -> rdb_common::sync::MutexGuard<'static, HashMap<String, Arc<Job>>> {
    JOBS.lock().unwrap_or_else(|p| p.into_inner())
}

fn now() -> u64 {
    crate::util::now_ms() as u64
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

impl Job {
    fn new(kind: Kind, keep: Duration, passes: bool, shaped: Vec<&'static str>) -> Job {
        let start = now();
        Job {
            kind,
            owner: crate::scope::owner().map(|o| o.to_string()),
            start,
            expires: AtomicU64::new(start.saturating_add(millis(keep))),
            done: Mutex::new(None),
            told: Condvar::new(),
            cancelled: AtomicBool::new(false),
            watched: None,
            passes: AtomicBool::new(passes),
            shaped,
        }
    }

    fn done(&self) -> Option<Arc<Done>> {
        self.done.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Waits until it is done, or `most` is over.
    fn wait(&self, most: Duration) -> Option<Arc<Done>> {
        // (`-1` is without end: a clock cannot add that)
        let end = Instant::now() + most.min(Duration::from_secs(365 * 86_400));
        let mut d = self.done.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            let left = end.saturating_duration_since(Instant::now());
            if d.is_some() || left.is_zero() || rdb_common::holders::is_over() {
                return d.clone();
            }
            // (in pieces: the client may be gone)
            let piece = left.min(Duration::from_millis(500));
            d = match self.told.wait_timeout(d, piece) {
                Ok((g, _)) => g,
                Err(p) => p.into_inner().0,
            };
        }
    }

    fn finish(&self, done: Done) {
        self.finish_within(done, most_kept());
    }

    /// An answer that would make those kept here longer than `most` together is given up: nobody may ever come for it.
    fn finish_within(&self, mut done: Done, most: usize) {
        // (one at a time: each counts those before it)
        let all = jobs();
        let kept = kept_by(&all);
        done.shorten();
        let passes = self.passes.load(Ordering::Relaxed);
        // (one user does not take the room of all the others)
        let own = match &self.owner {
            Some(_) => all.values().filter(|j| j.owner == self.owner).map(|j| size(j)).sum(),
            None => 0usize,
        };
        let full = kept.saturating_add(done.text.len()) > most
            || self.owner.is_some() && own.saturating_add(done.text.len()) > most / 4 * 3;
        if done.error.is_none() && full && !passes {
            let e = EsError::new(
                429,
                "circuit_breaking_exception",
                format!(
                    "[async_search] the answers kept on this node would take [{}] bytes, more than the limit of [{most}]: \
                     delete those that are not needed, or keep them for a shorter time",
                    kept.saturating_add(done.text.len())
                ),
            );
            let mut v = e.to_json();
            v["status"] = json!(e.status);
            done.status = e.status;
            done.text = v.to_string();
            done.error = Some(J::Object(e.cause()));
        }
        *self.done.lock().unwrap_or_else(|p| p.into_inner()) = Some(Arc::new(done));
        drop(all);
        self.told.notify_all();
    }

    /// What the client gets. `id`: under which it is kept, if it is.
    /// `typed`: whether the names of aggregations and suggestions are, if that was said anew.
    fn answer(&self, id: Option<&str>, done: Option<&Done>, typed: Option<bool>) -> EsResult<Response> {
        let expires = self.expires.load(Ordering::Relaxed);
        let mut head = String::from("{");
        if let Some(id) = id {
            head.push_str(&format!("\"id\":\"{id}\","));
        }
        match self.kind {
            Kind::Esql => return Ok(self.esql_answer(id, head, done)),
            Kind::Sql => return Ok(sql_answer(head, done)),
            Kind::Eql => return Ok(self.eql_answer(head, done)),
            Kind::Search | Kind::Rows => {}
        }
        let start = self.start;
        let times = format!("\"start_time_in_millis\":{start},\"expiration_time_in_millis\":{expires}");
        let Some(d) = done else {
            let took = now().saturating_sub(start);
            head.push_str(&format!(
                "\"is_partial\":true,\"is_running\":true,{times},\"response\":{{\"took\":{took},\"timed_out\":false,\
                 \"terminated_early\":false,\"num_reduce_phases\":0,\"_shards\":{{\"total\":1,\"successful\":0,\
                 \"skipped\":0,\"failed\":0}},\"hits\":{{\"total\":{{\"value\":0,\"relation\":\"gte\"}},\
                 \"max_score\":null,\"hits\":[]}}}}}}"
            ));
            return Ok(Response::json(200, head.into_bytes()));
        };
        let at = d.at;
        match &d.error {
            None => {
                crate::memgov::check_room(d.text.len(), "<async_search>")?;
                head.push_str(&format!(
                    "\"is_partial\":false,\"is_running\":false,{times},\"completion_time_in_millis\":{at},\"response\":"
                ));
                let other = typed.zip(d.names.as_ref()).and_then(|(t, n)| n.shown(&d.text, t));
                head.push_str(other.as_ref().unwrap_or(&d.text));
                head.push('}');
            }
            Some(cause) => {
                let e =
                    json!({"type": "status_exception", "reason": "error while executing search", "caused_by": cause});
                head.push_str(&format!(
                    "\"is_partial\":true,\"is_running\":false,{times},\"error\":{e}}}"
                ));
            }
        }
        Ok(Response::json(d.status, head.into_bytes()))
    }

    fn eql_answer(&self, mut head: String, done: Option<&Done>) -> Response {
        match done {
            Some(d) if d.error.is_some() => Response::json(d.status, d.text.clone().into_bytes()),
            Some(d) => {
                crate::memgov::made(d.text.len(), "<eql>");
                head.push_str(d.text.trim_start().strip_prefix('{').unwrap_or("}"));
                Response::json(d.status, head.into_bytes())
            }
            None => {
                let took = now().saturating_sub(self.start);
                head.push_str(&format!(
                    "\"is_partial\":true,\"is_running\":true,\"took\":{took},\"timed_out\":false,\"hits\":{{}}}}"
                ));
                Response::json(200, head.into_bytes())
            }
        }
    }

    fn esql_answer(&self, id: Option<&str>, mut head: String, done: Option<&Done>) -> Response {
        let running = done.is_none();
        let mut r = match done {
            Some(d) if d.error.is_some() => Response::json(d.status, d.text.clone().into_bytes()),
            Some(d) => {
                head.push_str("\"is_running\":false,");
                let rest = d.text.trim_start().strip_prefix('{').unwrap_or("}");
                // (the statistics, with the time it is kept until, stand before the columns)
                const UNTIL: &str = "\"expiration_time_in_millis\":";
                let stats = rest.find("columns\"").unwrap_or(0);
                match rest[..stats].find(UNTIL).map(|at| at + UNTIL.len()) {
                    Some(at) => {
                        let expires = self.expires.load(Ordering::Relaxed);
                        head.push_str(&format!("{}{expires}", &rest[..at]));
                        head.push_str(rest[at..].trim_start_matches(|c: char| c.is_ascii_digit()));
                    }
                    None => head.push_str(rest),
                }
                Response::json(d.status, head.into_bytes())
            }
            None => {
                let (start, expires) = (self.start, self.expires.load(Ordering::Relaxed));
                head.push_str(&format!(
                    "\"is_running\":true,\"documents_found\":0,\"values_loaded\":0,\"start_time_in_millis\":{start},\
                     \"expiration_time_in_millis\":{expires},\"columns\":[],\"values\":[]}}"
                ));
                Response::json(200, head.into_bytes())
            }
        };
        if let Some(id) = id {
            r.headers.push(("X-Elasticsearch-Async-Id".into(), id.into()));
        }
        let flag = if running { "?1" } else { "?0" };
        r.headers.push(("X-Elasticsearch-Async-Is-Running".into(), flag.into()));
        r
    }
}

/// `{"id", "running", "page"}`, or the error.
fn sql_answer(mut head: String, done: Option<&Done>) -> Response {
    let Some(d) = done else {
        head.push_str("\"running\":true}");
        return Response::json(200, head.into_bytes());
    };
    if let Some(cause) = &d.error {
        // (told of the search, as by Elasticsearch)
        let (typ, why) = (
            cause["type"].as_str().unwrap_or("exception"),
            cause["reason"].as_str().unwrap_or_default(),
        );
        let e = EsError::new(d.status, typ, format!("{typ}: {why}"));
        let mut v = e.to_json();
        v["status"] = json!(e.status);
        return Response::json(d.status, v.to_string().into_bytes());
    }
    crate::memgov::made(d.text.len(), "<sql>");
    head.push_str("\"running\":false,\"page\":");
    head.push_str(&d.text);
    head.push('}');
    Response::json(200, head.into_bytes())
}

/// Forgets what is kept for longer than it was asked for, and stops what still runs then.
pub(crate) fn expire() {
    let t = now();
    jobs().retain(|_, j| {
        let stays = j.expires.load(Ordering::Relaxed) > t;
        if !stays {
            j.cancelled.store(true, Ordering::Relaxed);
        }
        stays
    });
}

/// Forgets all of them (a server ends in a process that may start another).
pub(crate) fn clear() {
    for (_, j) in jobs().drain() {
        j.cancelled.store(true, Ordering::Relaxed);
    }
}

fn duration(name: &str, text: &str) -> EsResult<Duration> {
    let t = crate::ixsettings::time(name, text)?;
    Ok(t.unwrap_or(Duration::MAX))
}

/// How long to wait and to keep.
struct Asked {
    wait: Duration,
    keep: Duration,
    keep_done: bool,
}

/// The least time Elasticsearch keeps an asynchronous search. (It has no such rule for ES|QL.)
const SHORTEST_KEEP: Duration = Duration::from_secs(1);

/// `POST [/<target>]/_async_search`.
pub(crate) fn search(srv: &Server, req: &Request, target: Option<&str>) -> EsResult<Response> {
    let mut asked = Asked {
        wait: Duration::from_secs(1),
        keep: DEFAULT_KEEP,
        keep_done: false,
    };
    let mut query = Vec::new();
    for (k, v) in &req.query {
        match k.as_str() {
            "wait_for_completion_timeout" => asked.wait = duration(k, v)?,
            "keep_alive" => {
                asked.keep = duration(k, v)?;
                if asked.keep < SHORTEST_KEEP || v.trim() == "-1" {
                    let v = if v.trim() == "0" { "0s" } else { v.trim() };
                    return Err(EsError::new(
                        400,
                        "action_request_validation_exception",
                        format!("Validation Failed: 1: [keep_alive] must be greater or equals than 1 second, got:{v};"),
                    ));
                }
            }
            "keep_on_completion" => asked.keep_done = crate::snapshot::boolean(v)?,
            // (how the parts of an answer are put together: it is the same answer)
            "batched_reduce_size" | "ccs_minimize_roundtrips" | "pre_filter_shard_size" => {}
            "scroll" => {
                return Err(EsError::new(
                    400,
                    "action_request_validation_exception",
                    "Validation Failed: 1: [scroll] queries are not supported;",
                ))
            }
            _ => query.push((k.clone(), v.clone())),
        }
    }
    let path = match target {
        Some(t) => format!("/{}/_search", crate::util::url_encode(t)),
        None => "/_search".into(),
    };
    start(
        srv,
        Kind::Search,
        Request {
            method: "POST".into(),
            path,
            query,
            headers: vec![],
            body: req.body.clone(),
        },
        asked,
        target.map(String::from),
    )
}

/// `POST /_query/async`.
pub(crate) fn esql(srv: &Server, req: &Request) -> EsResult<Response> {
    let mut asked = Asked {
        wait: Duration::from_secs(1),
        keep: DEFAULT_KEEP,
        keep_done: false,
    };
    let mut body = crate::api::body_json(req)?;
    if let J::Object(o) = &mut body {
        let text = |v: &J| crate::mapping::json_word(v);
        if let Some(v) = o.remove("wait_for_completion_timeout") {
            asked.wait = duration("wait_for_completion_timeout", &text(&v))?;
        }
        if let Some(v) = o.remove("keep_alive") {
            asked.keep = duration("keep_alive", &text(&v))?;
            if asked.keep.is_zero() || asked.keep == Duration::MAX {
                let v = text(&v);
                return Err(EsError::illegal(format!(
                    "[keep_alive] must be greater than 0, got:{v}"
                )));
            }
        }
        if let Some(v) = o.remove("keep_on_completion") {
            asked.keep_done = crate::snapshot::boolean(&text(&v))?;
        }
    }
    let body = serde_json::to_vec(&body).unwrap_or_default();
    let query = req.query.clone();
    start(
        srv,
        Kind::Esql,
        Request {
            method: "POST".into(),
            path: "/_query".into(),
            query,
            headers: vec![],
            body,
        },
        asked,
        None,
    )
}

/// `<target>/_eql/search`: whoever says how long the answer is waited for gets the id it is kept under.
pub(crate) fn eql(srv: &Server, req: &Request, target: &str) -> EsResult<Response> {
    const NAME: &str = "eql/search";
    const OWN: [&str; 3] = ["wait_for_completion_timeout", "keep_alive", "keep_on_completion"];
    let mut body = crate::api::body_json(req)?;
    let mut wait = None;
    let mut asked = Asked {
        wait: Duration::ZERO,
        keep: DEFAULT_KEEP,
        keep_done: false,
    };
    let mut keep_text = String::new();
    for k in OWN {
        let of_body = body.as_object_mut().and_then(|o| o.shift_remove(k));
        let read = |v: &str| -> EsResult<(Duration, bool)> {
            match k {
                "keep_on_completion" => crate::snapshot::boolean(v).map(|b| (Duration::ZERO, b)),
                _ => duration(k, v).map(|d| (d, false)),
            }
        };
        let found = match (req.param(k), &of_body) {
            (_, Some(v @ (J::Null | J::Object(_) | J::Array(_)))) => {
                return Err(crate::query::no_such_kind(NAME, k, v, "a text"))
            }
            (url, of_body) => {
                // (what the body says is looked at also where the path says something else)
                let text = of_body.as_ref().map(crate::mapping::json_word);
                let of_body = match &text {
                    Some(t) => Some((read(t).map_err(|e| crate::query::bad_option(NAME, k, e))?, t.clone())),
                    None => None,
                };
                match url {
                    Some(u) => Some((read(u)?, u.to_string())),
                    None => of_body,
                }
            }
        };
        let Some(((time, yes), text)) = found else { continue };
        match k {
            "wait_for_completion_timeout" => wait = Some(time),
            "keep_alive" => (asked.keep, keep_text) = (time, text),
            _ => asked.keep_done = yes,
        }
    }
    if asked.keep < Duration::from_secs(60) {
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            format!("Validation Failed: 1: [keep_alive] must be greater than 1 minute, got:{keep_text};"),
        ));
    }
    let Some(wait) = wait else {
        return ok(crate::eql::in_time(srv, target, &body).map_err(EsError::closed_is_a_block)?);
    };
    asked.wait = wait;
    let query = req.query.iter().filter(|(k, _)| !OWN.contains(&k.as_str()));
    let own = Request {
        method: "POST".into(),
        path: format!("/{}/_eql/search", crate::util::url_encode(target)),
        query: query.cloned().collect(),
        headers: vec![],
        body: serde_json::to_vec(&body).unwrap_or_default(),
    };
    start(srv, Kind::Eql, own, asked, None)
}

/// `POST /_sql` of a client that waits for so long, and lets the page be kept for so long. What comes is for
/// [`crate::sql`], which writes it in the form that is wanted.
pub(crate) fn sql(srv: &Server, req: &Request, wait: Duration, keep: Duration, keep_done: bool) -> EsResult<Response> {
    let asked = Asked { wait, keep, keep_done };
    start(srv, Kind::Sql, req.clone(), asked, None)
}

/// Whether the search has begun: what is wrong with the request itself is told as by `_search`.
fn while_running(e: &EsError) -> bool {
    e.status >= 429
        || matches!(
            e.typ.as_str(),
            "index_not_found_exception" | "index_closed_exception" | "search_phase_execution_exception"
        )
}

fn new_id(srv: &Server) -> String {
    let own = format!("{}:{}", crate::util::uuid(), srv.node_name_of_ids());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(own)
}

/// Gives a search its place among those that are kept, if there is one: under the id.
fn admit(job: &Arc<Job>, id: String) -> EsResult<String> {
    let mut all = jobs();
    /// The most that are kept at once, however small they are: each that ends looks at all of them.
    const MOST: usize = 20_000;
    if all.len() >= MOST {
        return Err(EsError::new(
            429,
            "circuit_breaking_exception",
            format!(
                "[async_search] {MOST} searches are kept on this node, no more may be: delete those that are not \
                 needed, or keep them for a shorter time"
            ),
        ));
    }
    let (kept, most) = (kept_by(&all), most_kept());
    if kept > most {
        return Err(EsError::new(
            429,
            "circuit_breaking_exception",
            format!(
                "[async_search] the answers kept on this node take [{kept}] bytes, more than the limit of [{most}]: \
                 delete those that are not needed, or keep them for a shorter time"
            ),
        ));
    }
    // (nor all the threads)
    let mine = |j: &&Arc<Job>| job.owner.is_some() && j.owner == job.owner && j.done().is_none();
    if all.values().filter(mine).count() >= MOST_RUNNING / 4 * 3 {
        return Err(EsError::new(
            429,
            "es_rejected_execution_exception",
            format!(
                "rejected execution of an async search: {} of this user are running",
                MOST_RUNNING / 4 * 3
            ),
        ));
    }
    all.insert(id.clone(), job.clone());
    Ok(id)
}

fn start(srv: &Server, kind: Kind, req: Request, asked: Asked, target: Option<String>) -> EsResult<Response> {
    expire();
    let Some(srv) = srv.shared() else {
        return Err(EsError::new(500, "exception", "the server has not started"));
    };
    let id = new_id(&srv);
    let mut job = Job::new(kind, asked.keep, !asked.keep_done, shapes(&req));
    job.watched = (kind == Kind::Esql).then(|| Arc::new(Watched::new(id.clone())));
    let job = Arc::new(job);
    let Some(running) = Running::begin() else {
        return Err(EsError::new(
            429,
            "es_rejected_execution_exception",
            format!("rejected execution of an async search: {MOST_RUNNING} are running"),
        ));
    };
    let id = admit(&job, id)?;
    let caller = crate::scope::current();
    let j = job.clone();
    let run = move || {
        // (dropped last: until then it holds the server)
        let _running = running;
        let srv = srv;
        let _scope = crate::scope::enter(caller);
        // (a search looks whether its client is still there: here, whether it was deleted)
        let c = j.clone();
        let holder = rdb_common::holders::Holder::of(|| {}, move || c.cancelled.load(Ordering::Relaxed));
        let _serving = holder.serve();
        // (it works all the time: it is no idle connection that may be ended for its memory)
        let _busy = rdb_common::holders::busy();
        let _watched = crate::util::lend(&WATCHED, j.watched.clone());
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // (an error quotes what was sent, more than once: where there is no room for that, the answer says so)
            let _one = crate::rewrite::OneRequest::new();
            crate::memgov::job(|| {
                let r = match kind {
                    Kind::Sql => crate::sql::page_of(&srv, &req),
                    _ => srv.route_own(&req),
                };
                let mut done = outcome(kind, &req, r);
                // (an answer that only its sender gets has the names as that one wants them)
                if kind == Kind::Search && done.error.is_none() {
                    done.names = crate::typedkeys::Kept::of(&srv, &req, target.as_deref());
                }
                Ok(done)
            })
        }))
        .unwrap_or_else(|_| Err(EsError::new(500, "exception", "the search panicked")));
        j.finish(r.unwrap_or_else(|e| outcome(kind, &req, Err(e))));
    };
    let spawned = rdb_common::thread::Builder::new()
        .name("async-search".into())
        .spawn(run);
    if let Err(e) = spawned {
        jobs().remove(&id);
        return Err(EsError::new(500, "exception", format!("cannot start a thread: {e}")));
    }
    let done = job.wait(asked.wait);
    if done.is_none() {
        job.passes.store(false, Ordering::Relaxed);
    }
    // (it may have come this moment: then it is given, whatever its length)
    let done = done.or_else(|| job.done());
    let Some(d) = done else {
        // (nobody learns its id)
        if rdb_common::holders::is_over() {
            job.cancelled.store(true, Ordering::Relaxed);
            jobs().remove(&id);
        }
        return job.answer(Some(&id), None, None);
    };
    // (a request that is wrong was never a search)
    if d.error.is_some() && (kind != Kind::Search || d.at == 0) {
        jobs().remove(&id);
        return Ok(Response::json(d.status, d.text.clone().into_bytes()));
    }
    let kept = asked.keep_done;
    if !kept {
        jobs().remove(&id);
    }
    // (Elasticsearch tells the id of a statement in any case)
    job.answer((kept || kind == Kind::Sql).then_some(id.as_str()), Some(&d), None)
}

/// What the answers kept on this node may take together (as the results cache).
pub(crate) fn most_kept() -> usize {
    crate::memgov::sizes().pending.clamp(16 << 20, 1 << 30)
}

fn outcome(kind: Kind, req: &Request, r: EsResult<Response>) -> Done {
    let too_long = |n: usize| {
        EsError::new(
            400,
            "illegal_argument_exception",
            format!(
                "Can't store an async search response larger than [{LONGEST}] bytes. This limit can be set by changing \
                 the [search.max_async_search_response_size] setting. (it has [{n}])"
            ),
        )
    };
    let r = r.and_then(|r| match r.body.len() {
        n if n > LONGEST => Err(too_long(n)),
        _ => Ok(r),
    });
    match r {
        Ok(r) if r.status < 300 => Done {
            status: r.status,
            text: String::from_utf8(r.body).unwrap_or_default(),
            error: None,
            at: now(),
            names: None,
        },
        Ok(r) => Done {
            status: r.status,
            error: crate::jsonin::from_slice::<J>(&r.body)
                .ok()
                .map(|mut v| v["error"].take()),
            text: String::from_utf8(r.body).unwrap_or_default(),
            at: now(),
            names: None,
        },
        Err(mut e) => {
            e.place(&req.body);
            let mut v = e.to_json();
            v["status"] = json!(e.status);
            let begun = kind != Kind::Search || while_running(&e);
            Done {
                status: e.status,
                text: v.to_string(),
                error: Some(J::Object(e.cause())),
                at: if begun { now() } else { 0 },
                names: None,
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Op {
    Get,
    Status,
    Delete,
    /// [`Op::Get`] of a query that reads no more rows from now on
    Stop,
    /// some of the lines
    Part,
}

/// A query of ES|QL at work, as `_query/queries` shows it.
pub(crate) struct Watched {
    id: String,
    started: Instant,
    start: u64,
    query: Mutex<Option<Arc<str>>>,
    pub(crate) documents: AtomicU64,
    pub(crate) values: AtomicU64,
    /// its client wants what there is ([`Op::Stop`])
    stop: AtomicBool,
    /// rows were left out for that
    cut: AtomicBool,
}

impl Watched {
    fn new(id: String) -> Watched {
        Watched {
            id,
            started: Instant::now(),
            start: now(),
            query: Mutex::new(None),
            documents: AtomicU64::new(0),
            values: AtomicU64::new(0),
            stop: AtomicBool::new(false),
            cut: AtomicBool::new(false),
        }
    }

    /// Whether no more rows are to be read. Whoever asks reads none then: the answer is a part of the whole one.
    pub(crate) fn stopped(&self) -> bool {
        let stop = self.stop.load(Ordering::Relaxed);
        if stop {
            self.cut.store(true, Ordering::Relaxed);
        }
        stop
    }

    pub(crate) fn is_cut(&self) -> bool {
        self.cut.load(Ordering::Relaxed)
    }

    fn told(&self, counts: bool) -> Option<J> {
        let query = self.query.lock().unwrap_or_else(|p| p.into_inner()).clone()?;
        let mut out = json!({
            "start_time_millis": self.start,
            "running_time_nanos": u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX),
        });
        if counts {
            out["documents_found"] = self.documents.load(Ordering::Relaxed).into();
            out["values_loaded"] = self.values.load(Ordering::Relaxed).into();
        }
        out["query"] = json!(&*query);
        Some(out)
    }
}

thread_local! {
    /// The query this thread works for, if a client may stop it.
    static WATCHED: std::cell::RefCell<Option<Arc<Watched>>> = const { std::cell::RefCell::new(None) };
}

/// The queries of ES|QL at work on this node.
static QUERIES: LazyLock<Mutex<HashMap<String, Arc<Watched>>>> = LazyLock::new(Default::default);

fn queries() -> rdb_common::sync::MutexGuard<'static, HashMap<String, Arc<Watched>>> {
    QUERIES.lock().unwrap_or_else(|p| p.into_inner())
}

/// A query in the list, while this lives.
pub(crate) struct Listed {
    pub(crate) query: Arc<Watched>,
    _own: crate::util::Lent<Option<Arc<Watched>>>,
}

impl Drop for Listed {
    fn drop(&mut self) {
        queries().remove(&self.query.id);
    }
}

/// Puts the query of this thread in the list.
pub(crate) fn listed(srv: &Server, text: &str) -> Listed {
    let of = WATCHED.with_borrow(Clone::clone);
    let query = of.unwrap_or_else(|| Arc::new(Watched::new(new_id(srv))));
    crate::memgov::made(text.len(), "<esql>");
    *query.query.lock().unwrap_or_else(|p| p.into_inner()) = Some(text.into());
    queries().insert(query.id.clone(), query.clone());
    Listed {
        _own: crate::util::lend(&WATCHED, Some(query.clone())),
        query,
    }
}

/// The query this thread works for.
pub(crate) fn watched() -> Option<Arc<Watched>> {
    WATCHED.with_borrow(Clone::clone)
}

/// What the queries of this node are at, by their ids; of one, with what it has read.
fn queries_here(id: Option<&str>) -> EsResult<J> {
    let all: Vec<Arc<Watched>> = queries()
        .values()
        .filter(|q| id.is_none_or(|i| q.id == i))
        .cloned()
        .collect();
    let size = |q: &Arc<Watched>| {
        q.query
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map_or(0, |t| t.len())
    };
    crate::memgov::check_room(4 * all.iter().map(size).sum::<usize>(), "<esql>")?;
    let told = all.iter().filter_map(|q| Some((q.id.clone(), q.told(id.is_some())?)));
    Ok(J::Object(told.collect()))
}

/// `GET /_query/queries[/<id>]`.
pub(crate) fn esql_queries(srv: &Server, req: &Request, id: Option<&str>) -> EsResult<Response> {
    crate::api::only_parameters(req, &[])?;
    let ask = |node: &str| -> EsResult<J> {
        if node == srv.node_name_of_ids() {
            return queries_here(id);
        }
        let Some(n) = srv.node.get() else { return Ok(json!({})) };
        // (a node of 1.6 looks for a search of this name to delete, and there is none)
        let body = json!({"op": "Queries", "id": "_queries", "of": id});
        let r = crate::cluster::async_search_of(n, node, &body, Duration::from_secs(10))?;
        let text = r.as_ref().and_then(|r| r["body"].as_str()).unwrap_or("{}");
        let found: J = crate::util::read_back(text.as_bytes(), "the answer of a node")?;
        Ok(if found.get("error").is_some() { json!({}) } else { found })
    };
    if let Some(id) = id {
        let node = node_of(id).ok_or_else(|| EsError::illegal(format!("invalid id: [{id}]")))?;
        let mut all = ask(&node)?;
        return match all.as_object_mut().and_then(|o| o.shift_remove(id)) {
            Some(q) => ok(q),
            None => {
                let why = format!("task [{id}] isn't running and hasn't stored its results");
                Err(EsError::new(404, "resource_not_found_exception", why))
            }
        };
    }
    let nodes = match srv.node.get() {
        Some(n) => crate::cluster::alive_nodes(n),
        None => vec![srv.node_name_of_ids().to_string()],
    };
    let mut all = serde_json::Map::new();
    for node in nodes {
        // (one that went away this moment works at none)
        match ask(&node) {
            Ok(J::Object(o)) => all.extend(o),
            Ok(_) => {}
            Err(e) if e.status == 429 => return Err(e),
            Err(_) => {}
        }
    }
    ok(json!({"queries": all}))
}

/// The node that an id names.
fn node_of(id: &str) -> Option<String> {
    let text = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(id).ok()?;
    let text = String::from_utf8(text).ok()?;
    text.split_once(':').map(|t| t.1.to_string())
}

/// Keeps lines for the one who asks, until nobody has wanted any of them for so long: their id.
pub(crate) fn keep_lines(srv: &Server, text: String, keep: Duration) -> EsResult<String> {
    expire();
    let job = Arc::new(Job::new(Kind::Rows, keep, false, vec![]));
    let id = admit(&job, new_id(srv))?;
    job.finish(Done {
        status: 200,
        text,
        error: None,
        at: now(),
        names: None,
    });
    match job.done().filter(|d| d.error.is_some()) {
        Some(d) => {
            jobs().remove(&id);
            let why = d.error.as_ref().and_then(|e| e["reason"].as_str()).unwrap_or_default();
            Err(EsError::new(d.status, "circuit_breaking_exception", why))
        }
        None => Ok(id),
    }
}

/// `n` of the lines kept under an id, from the byte `at` on, and where those after them begin, if there are any. They are
/// kept for so long from now on.
pub(crate) fn lines(
    srv: &Server,
    id: &str,
    (at, n): (usize, usize),
    keep: Duration,
) -> EsResult<(String, Option<usize>)> {
    let mut r = of_rows(srv, id, Op::Part, (at, n), keep)?;
    let next = r["next"].as_u64().map(|n| n as usize);
    match r["lines"].take() {
        J::String(s) => Ok((s, next)),
        _ => Err(EsError::new(404, "resource_not_found_exception", id)),
    }
}

/// Forgets lines; whether they were there.
pub(crate) fn drop_lines(srv: &Server, id: &str) -> EsResult<bool> {
    match of_rows(srv, id, Op::Delete, (0, 0), Duration::ZERO) {
        Ok(_) => Ok(true),
        Err(e) if e.status == 404 => Ok(false),
        Err(e) => Err(e),
    }
}

fn of_rows(srv: &Server, id: &str, op: Op, part: (usize, usize), keep: Duration) -> EsResult<J> {
    let missing = || EsError::new(404, "resource_not_found_exception", id);
    let node = node_of(id).ok_or_else(missing)?;
    let owner = crate::scope::owner();
    let owner = owner.as_deref();
    if node == srv.node_name_of_ids() {
        let wait = (Duration::ZERO, Some(keep));
        return act_here(Kind::Rows, op, id, (owner, false), &[], wait, false, part)?.tree();
    }
    let n = srv.node.get().ok_or_else(missing)?;
    let body = json!({
        "kind": "Rows", "op": format!("{op:?}"), "id": id, "owner": owner, "keep": millis(keep), "part": part
    });
    let r = crate::cluster::async_search_of(n, &node, &body, Duration::from_secs(30))?.ok_or_else(missing)?;
    crate::util::read_back(
        r["body"].as_str().unwrap_or_default().as_bytes(),
        "the answer of a node",
    )
}

/// `GET|DELETE /_async_search/<id>`, `GET /_async_search/status/<id>` and the same of `_query/async` and `_sql/async`.
pub(crate) fn act(srv: &Server, req: &Request, kind: Kind, op: Op, id: &str) -> EsResult<Response> {
    let time = |name: &str| req.param(name).map(|v| duration(name, v)).transpose();
    let wait = match op {
        // (what it has read is put together, however long that takes)
        Op::Stop => Duration::from_secs(600),
        _ => time("wait_for_completion_timeout")?.unwrap_or(Duration::ZERO),
    };
    // (with no time, or an endless one, it is kept as it was)
    let keep = time("keep_alive")?.filter(|k| !k.is_zero() && *k != Duration::MAX);
    let typed = crate::typedkeys::wanted(&req.query);
    let shaped = match (kind, op) {
        (Kind::Search, Op::Get) => shapes(req),
        _ => Vec::new(),
    };
    let missing = || EsError::new(404, "resource_not_found_exception", id);
    let owner = crate::scope::owner();
    let owner = owner.as_deref();
    // (who may end tasks may delete those of others, as in Elasticsearch)
    let ends = || {
        let sides = crate::rights::sides_of_caller(srv);
        sides.iter().all(|r| crate::rights::has_cluster(r, "cancel_task"))
    };
    let any = op == Op::Delete && owner.is_some() && ends();
    let Some(node) = node_of(id) else {
        return Err(EsError::illegal(format!("invalid id: [{id}]")));
    };
    if node == srv.node_name_of_ids() {
        return act_here(kind, op, id, (owner, any), &shaped, (wait, keep), typed, (0, 0));
    }
    let Some(n) = srv.node.get() else { return Err(missing()) };
    let wait = wait.min(Duration::from_secs(3600));
    let body = json!({
        // (a node of 1.6 knows the two kinds by `esql`)
        // (and takes an operation it does not know for one that deletes: it waits for the whole answer)
        "esql": kind == Kind::Esql, "kind": format!("{kind:?}"), "stop": op == Op::Stop,
        "op": format!("{:?}", if op == Op::Stop { Op::Get } else { op }), "id": id, "owner": owner, "wait": millis(wait),
        "keep": keep.map(millis), "any": any, "shaped": shaped, "typed": typed
    });
    let r = crate::cluster::async_search_of(n, &node, &body, wait + Duration::from_secs(30))?.ok_or_else(missing)?;
    let mut out = Response::json(
        r["status"].as_u64().unwrap_or(500) as u16,
        r["body"].as_str().unwrap_or_default().as_bytes().to_vec(),
    );
    for h in r["headers"].as_array().into_iter().flatten() {
        if let (Some(k), Some(v)) = (h[0].as_str(), h[1].as_str()) {
            out.headers.push((k.into(), v.into()));
        }
    }
    Ok(out)
}

/// What another node asks of this one ([`act`]).
pub(crate) fn act_for(b: &J) -> EsResult<Response> {
    let kind = match b["kind"].as_str() {
        Some("Sql") => Kind::Sql,
        Some("Eql") => Kind::Eql,
        Some("Rows") => Kind::Rows,
        _ if b["esql"] == true => Kind::Esql,
        _ => Kind::Search,
    };
    let part = |i: usize| b["part"][i].as_u64().unwrap_or(0) as usize;
    if b["op"] == "Queries" {
        let body = queries_here(b["of"].as_str())?.to_string();
        return ok(json!({"status": 200, "body": body, "headers": []}));
    }
    let op = match b["op"].as_str() {
        Some("Get") if b["stop"] == true => Op::Stop,
        Some("Part") => Op::Part,
        Some("Get") => Op::Get,
        Some("Status") => Op::Status,
        _ => Op::Delete,
    };
    let wait = Duration::from_millis(b["wait"].as_u64().unwrap_or(0));
    let r = act_here(
        kind,
        op,
        b["id"].as_str().unwrap_or(""),
        (b["owner"].as_str(), b["any"] == true),
        &b["shaped"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(J::as_str)
            .collect::<Vec<_>>(),
        (wait, b["keep"].as_u64().map(Duration::from_millis)),
        // (a node of 1.6 does not say)
        b["typed"] == true,
        (part(0), part(1)),
    )?;
    let body = String::from_utf8(r.body).unwrap_or_default();
    ok(json!({"status": r.status, "body": body, "headers": r.headers}))
}

#[allow(clippy::too_many_arguments)]
fn act_here(
    kind: Kind,
    op: Op,
    id: &str,
    (owner, any): (Option<&str>, bool),
    shaped: &[&str],
    (wait, keep): (Duration, Option<Duration>),
    typed: bool,
    (at, n): (usize, usize),
) -> EsResult<Response> {
    expire();
    let missing = || EsError::new(404, "resource_not_found_exception", id);
    let job = jobs()
        .get(id)
        .filter(|j| j.kind == kind && (any || j.owner.as_deref() == owner))
        .cloned()
        .ok_or_else(missing)?;
    if let Some(k) = shaped.iter().find(|k| !job.shaped.contains(k)) {
        return Err(EsError::illegal(format!(
            "[{k}] has to be a parameter of the request that submits the search: its answer is made once"
        )));
    }
    if let Some(k) = keep.filter(|_| op != Op::Delete) {
        job.expires.store(now().saturating_add(millis(k)), Ordering::Relaxed);
    }
    match op {
        Op::Delete => {
            job.cancelled.store(true, Ordering::Relaxed);
            jobs().remove(id);
            ok(json!({"acknowledged": true}))
        }
        Op::Part => {
            let d = job.done().ok_or_else(missing)?;
            let text = d.text.get(at..).ok_or_else(missing)?;
            let ends = memchr::memchr_iter(b'\n', text.as_bytes());
            let end = ends.take(n).last().map_or(0, |e| e + 1);
            crate::memgov::made(2 * end, "<sql>");
            ok(json!({"lines": text[..end], "next": (end < text.len()).then_some(at + end)}))
        }
        Op::Status if matches!(kind, Kind::Sql | Kind::Eql) => {
            let d = job.done();
            let partial = kind == Kind::Eql && d.is_none();
            let mut out = json!({
                "id": id, "is_running": d.is_none(), "is_partial": partial, "start_time_in_millis": job.start,
                "expiration_time_in_millis": job.expires.load(Ordering::Relaxed)
            });
            if let Some(d) = d {
                out.as_object_mut().map(|o| o.shift_remove("start_time_in_millis"));
                out["completion_status"] = d.status.into();
            }
            ok(out)
        }
        Op::Status => {
            let d = job.done();
            let partial = d.as_ref().is_none_or(|d| d.error.is_some());
            let mut out = json!({
                "id": id, "is_running": d.is_none(), "is_partial": partial, "start_time_in_millis": job.start,
                "expiration_time_in_millis": job.expires.load(Ordering::Relaxed)
            });
            if kind == Kind::Search {
                let found = d.as_ref().and_then(|d| shards_of(&d.text));
                out["_shards"] =
                    found.unwrap_or_else(|| json!({"total": 1, "successful": 0, "skipped": 0, "failed": 0}));
            }
            if let Some(d) = d {
                out["completion_time_in_millis"] = d.at.into();
                out["completion_status"] = d.status.into();
            }
            ok(out)
        }
        Op::Get | Op::Stop => {
            if let Some(w) = job.watched.as_ref().filter(|_| op == Op::Stop) {
                w.stop.store(true, Ordering::Relaxed);
            }
            let d = job.wait(wait);
            job.answer(Some(id), d.as_deref(), Some(typed))
        }
    }
}

/// `_shards` of an answer, without a tree of the rest.
fn shards_of(text: &str) -> Option<J> {
    #[derive(serde::Deserialize)]
    struct Only {
        #[serde(rename = "_shards")]
        shards: J,
    }
    crate::jsonin::from_str::<Only>(text).ok().map(|o| o.shards)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(id: &str) -> Arc<Job> {
        let j = Arc::new(Job {
            kind: Kind::Search,
            shaped: vec![],
            owner: None,
            start: now(),
            expires: AtomicU64::new(u64::MAX),
            done: Mutex::new(None),
            told: Condvar::new(),
            cancelled: AtomicBool::new(false),
            watched: None,
            passes: AtomicBool::new(false),
        });
        jobs().insert(id.into(), j.clone());
        j
    }

    fn done(n: usize) -> Done {
        Done {
            status: 200,
            text: "x".repeat(n),
            error: None,
            at: 1,
            names: None,
        }
    }

    /// Searches that end after their client was told to come again count as those it waited for.
    #[test]
    fn answers_nobody_comes_for_do_not_pile_up() {
        // (more than all that other tests of the process keep meanwhile)
        const BIG: usize = 50 << 20;
        let most = 2 * BIG + BIG / 2;
        let ended: Vec<u16> = (0..4)
            .map(|i| {
                let j = job(&format!("pile-{i}"));
                j.finish_within(done(BIG), most);
                j.done().unwrap().status
            })
            .collect();
        assert_eq!(ended, [200, 200, 429, 429]);
        jobs().remove("pile-0");
        let j = job("pile-4");
        j.finish_within(done(BIG), most);
        assert_eq!(j.done().unwrap().status, 200);
        jobs().retain(|id, _| !id.starts_with("pile-"));
    }

    /// An error may be as long as the request.
    #[test]
    fn long_errors_are_kept_short() {
        let j = job("long-error");
        let e = EsError::illegal("x".repeat(1 << 20));
        let req = Request {
            method: "POST".into(),
            path: "/_search".into(),
            query: Default::default(),
            headers: vec![],
            body: vec![],
        };
        j.finish_within(outcome(Kind::Search, &req, Err(e)), usize::MAX);
        let d = j.done().unwrap();
        assert!(d.status == 400 && d.bytes() < 4096, "{}", d.bytes());
        jobs().remove("long-error");
    }

    #[test]
    fn a_wait_without_end_is_one() {
        let j = job("wait-1");
        let k = j.clone();
        let t = rdb_common::thread::spawn(move || k.wait(Duration::MAX).is_some());
        std::thread::sleep(Duration::from_millis(30));
        j.finish_within(done(1), usize::MAX);
        assert!(t.join().unwrap());
        jobs().remove("wait-1");
    }
}
