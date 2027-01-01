//! Running transforms. The node that leads the cluster looks a few times a second which of them are due and does each on
//! a thread of its own, in pages: a search for some groups, and a bulk of their documents.
//!
//! A pass over the source is a checkpoint. That of a continuous transform covers the documents whose time is before a
//! bound; the next one takes what lies between that bound and the next, looks which groups these documents belong to, and
//! computes these groups anew. How far a pass is, is written down from time to time, and whoever goes on with it does what
//! followed again: a document of a group is always written whole, under the same id.
use super::shape::{self, Doc, Group};
use super::{meanwhile, now, paused, SECTION, STATE};
use crate::api::Server;
use crate::btree::{BTreeMap, BTreeSet};
use crate::embed::{nap, unpanicked};
use crate::error::{EsError, EsResult};
use crate::http::Request;
use crate::util::parse_duration;
use rdb_common::log::{Level, Module};
use rdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// How many are worked on at the same time.
const AT_ONCE: usize = 4;
/// The threads there may be, with those that only wait.
const MOST: usize = 64;
/// How often a pass that goes on writes down how far it is.
const KEEP: Duration = Duration::from_secs(10);
/// The smallest page that is tried when a larger one is too much.
const SMALLEST: usize = 10;
const RETRIES: i64 = 10;
/// About how much one bulk writes.
const BULK: usize = 4 << 20;

/// What this node knows of a transform beyond its state.
#[derive(Clone, Default)]
pub(super) struct Live {
    /// a thread is at it
    running: bool,
    /// that thread only waits, for `docs_per_second`
    resting: bool,
    /// how often it was looked at since the last checkpoint
    pub triggers: u64,
    /// when it searched last
    pub searched: Option<i64>,
    last: Option<Instant>,
    /// not before this, after a failure
    wait: Option<Instant>,
    /// the last `_schedule_now` that was followed
    asked: Option<String>,
    /// the start of it that all this is about
    run: String,
}

#[derive(Default)]
pub(crate) struct Runs(Mutex<HashMap<String, Live>>);

impl Runs {
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Live>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }
}

pub(super) fn live(srv: &Server, id: &str) -> Option<Live> {
    srv.transforms.lock().get(id).cloned()
}

/// Runs the transforms until the server stops.
pub(crate) fn runner(srv: Arc<Server>, stop: Arc<AtomicBool>) {
    let mut threads: Vec<std::thread::JoinHandle<()>> = Vec::new();
    while !nap(Duration::from_millis(250), &stop) {
        for t in threads.extract_if(.., |t| t.is_finished()) {
            let _ = t.join();
        }
        let Some(_led) = srv.lead() else {
            srv.transforms.lock().retain(|_, l| l.running);
            continue;
        };
        if srv.with_meta(STATE, |m| m.is_none_or(|m| m.is_empty())) {
            continue;
        }
        let ids = unpanicked(|| due(&srv)).unwrap_or_default();
        // (those that only wait take nobody's place, but there is an end of threads)
        let resting = srv.transforms.lock().values().filter(|l| l.resting).count();
        let busy = threads.len().saturating_sub(resting);
        let free = AT_ONCE.saturating_sub(busy).min(MOST.saturating_sub(threads.len()));
        for id in ids.into_iter().take(free) {
            let (server, end, name) = (srv.clone(), stop.clone(), id.clone());
            srv.transforms.lock().entry(id.clone()).or_default().running = true;
            let thread = rdb_common::thread::Builder::new()
                .name("transform".into())
                .spawn(move || one(&server, &name, &end));
            match thread {
                Ok(t) => threads.push(t),
                Err(e) => {
                    rested(&srv, &id);
                    rdb_common::log!(Module::Core, Level::Warn, "no thread for a transform"; id = id.as_str(), error = e.to_string().as_str());
                }
            }
        }
    }
    for t in threads {
        let _ = t.join();
    }
}

/// Works on a transform; however this ends, nothing is at it any more.
fn one(srv: &Server, id: &str, stop: &AtomicBool) {
    struct Rest<'a>(&'a Server, &'a str);
    impl Drop for Rest<'_> {
        fn drop(&mut self) {
            rested(self.0, self.1);
        }
    }
    let _rest = Rest(srv, id);
    work(srv, id, stop);
}

fn rested(srv: &Server, id: &str) {
    if let Some(l) = srv.transforms.lock().get_mut(id) {
        l.running = false;
        l.resting = false;
        l.last = Some(Instant::now());
    }
}

/// Does what is due now, on this thread.
#[cfg(test)]
pub(super) fn once(srv: &Server) {
    for id in due(srv).unwrap() {
        srv.transforms.lock().entry(id.clone()).or_default().running = true;
        one(srv, &id, &AtomicBool::new(false));
    }
}

/// The next look is a new one: nothing is waited for.
#[cfg(test)]
pub(super) fn again(srv: &Server) {
    srv.transforms.lock().clear();
    once(srv);
}

fn frequency(doc: &J) -> Duration {
    let given = doc["frequency"].as_str().and_then(parse_duration);
    given.unwrap_or(super::FREQUENCY)
}

/// The transforms that have something to do, those that wait longest first.
fn due(srv: &Server) -> EsResult<Vec<String>> {
    let states = srv.meta(STATE);
    let stopped = paused(srv);
    let mut out = Vec::new();
    let mut runs = srv.transforms.lock();
    runs.retain(|id, l| l.running || states.contains_key(id));
    for (id, s) in states.iter() {
        let l = runs.entry(id.clone()).or_default();
        if l.running {
            continue;
        }
        let run = s["run"].as_str().unwrap_or_default();
        if l.run != run {
            *l = Live {
                run: run.into(),
                ..Default::default()
            };
        }
        let busy = s["busy"] == true;
        if stopped || s["started"] != true || s["reason"].is_string() {
            // (one that was to stop when its node went)
            if busy {
                out.push((None, id.clone()));
            }
            continue;
        }
        if l.wait.is_some_and(|w| Instant::now() < w) {
            continue;
        }
        let Some(doc) = srv.meta_doc(SECTION, id) else { continue };
        let first = s["checkpoint"].as_u64().unwrap_or(0) == 0;
        let continuous = doc.get("sync").is_some();
        let asked = s["asked"].as_str().map(String::from);
        // (one that began at a given time and found nothing yet waits as after a checkpoint)
        let first = first && (l.last.is_none() || !continuous);
        let is_due = if s["next"].is_object() || first || s["again"] == true {
            true
        } else if !continuous {
            false
        } else {
            asked != l.asked || l.last.is_none_or(|t| t.elapsed() >= frequency(&doc))
        };
        if is_due {
            out.push((l.last, id.clone()));
        }
    }
    out.sort();
    Ok(out.into_iter().map(|(_, id)| id).collect())
}

/// Why a pass does not go on.
enum End {
    /// it was stopped, deleted, or another node leads now
    Stopped,
    Failed(EsError, During),
}

#[derive(Clone, Copy, PartialEq)]
enum During {
    Search,
    Index,
    Other,
}

type Step<T> = Result<T, End>;

fn during<T>(what: During, r: EsResult<T>) -> Step<T> {
    r.map_err(|e| End::Failed(e, what))
}

/// A pass that goes on.
struct Pass<'a> {
    srv: &'a Server,
    id: &'a str,
    stop: &'a AtomicBool,
    doc: Doc,
    /// the start it belongs to
    run: String,
    stats: Map<String, J>,
    /// how far it is, as the state keeps it
    next: Map<String, J>,
    kept: Instant,
    size: usize,
    /// there are failures of before, and nothing was done since
    failed: bool,
}

fn work(srv: &Server, id: &str, stop: &AtomicBool) {
    let Some(doc) = srv.meta_doc(SECTION, id) else { return };
    let Some(state) = srv.meta_doc(STATE, id) else { return };
    if let Some(l) = srv.transforms.lock().get_mut(id) {
        l.triggers += 1;
        l.asked = state["asked"].as_str().map(String::from);
    }
    let size = shape::page_size(&doc);
    let mut pass = Pass {
        srv,
        id,
        stop,
        run: state["run"].as_str().unwrap_or_default().to_string(),
        stats: state["stats"].as_object().cloned().unwrap_or_default(),
        next: state["next"].as_object().cloned().unwrap_or_default(),
        doc,
        kept: Instant::now(),
        size,
        failed: state["failures"].is_u64(),
    };
    // (a part of it that panics is a failure as another: it is told, and tried again later)
    let r = unpanicked(|| {
        let caller = crate::apikeys::kept_caller(srv, &pass.doc["as"]);
        Ok(during(During::Other, caller).and_then(|caller| {
            let _as = crate::scope::enter(caller);
            pass.go(&state)
        }))
    });
    let r = r.unwrap_or_else(|e| Err(End::Failed(e, During::Other)));
    let ended = match r {
        Ok(()) => Ok(()),
        Err(End::Stopped) => pass.leave(),
        Err(End::Failed(e, what)) => pass.fail(e, what),
    };
    if let Err(e) = ended {
        // (it is found as it was, and done again)
        rdb_common::log!(Module::Core, Level::Warn, "the state of a transform was not kept"; id = id, error = e.reason.as_str());
    }
}

impl Pass<'_> {
    fn add(&mut self, counter: &str, n: u64) {
        let old = self.stats.get(counter).and_then(J::as_u64).unwrap_or(0);
        self.stats.insert(counter.into(), (old + n).into());
    }

    fn time<T>(&mut self, counter: &str, f: impl FnOnce(&mut Self) -> T) -> T {
        let t = Instant::now();
        let r = f(self);
        self.add(counter, t.elapsed().as_millis() as u64);
        r
    }

    /// Whether the pass is still wanted here: nobody has stopped it, and this node leads.
    fn wanted(&self) -> Step<()> {
        let mine = |s: Arc<J>| s["started"] == true && s["run"] == self.run.as_str();
        let goes_on = !self.stop.load(Ordering::Relaxed)
            && !paused(self.srv)
            && self.srv.runs_cluster_work()
            && self.srv.meta_doc(STATE, self.id).is_some_and(mine)
            // (a definition that was changed meanwhile: the next pass goes on by it)
            && self.srv.meta_doc(SECTION, self.id).is_some_and(|d| d.get("stamp") == self.doc.get("stamp"));
        goes_on.then_some(()).ok_or(End::Stopped)
    }

    /// Runs a part that may be ended for want of memory. Only the node that leads does one.
    fn part<T>(&self, f: impl FnOnce() -> EsResult<T>) -> EsResult<T> {
        unpanicked(f)
    }

    /// Changes the state, if it is still that of this start.
    fn change(&self, how: impl Fn(&mut Map<String, J>)) -> EsResult<()> {
        let Some(_led) = self.srv.lead() else { return Ok(()) };
        unpanicked(|| {
            if self.srv.meta_doc(STATE, self.id).is_none() {
                return Ok(());
            }
            super::change(self.srv, self.id, |s| {
                if s.get("run").and_then(J::as_str) == Some(self.run.as_str()) {
                    how(s);
                }
                Ok(())
            })
        })
    }

    fn keep(&mut self, busy: bool) -> EsResult<()> {
        self.kept = Instant::now();
        self.change(|s| {
            s.insert("busy".into(), busy.into());
            s.insert("stats".into(), J::Object(self.stats.clone()));
            if !self.next.is_empty() {
                s.insert("next".into(), J::Object(self.next.clone()));
            }
        })
    }

    /// The pass has come further, and will not do this part again: the failures of before are not in a row with others.
    fn progress(&mut self) -> Step<()> {
        let heals = std::mem::take(&mut self.failed);
        if heals || self.kept.elapsed() > KEEP {
            during(During::Other, self.keep(true))?;
        }
        if heals {
            during(During::Other, self.change(healed))?;
        }
        meanwhile("page", self.srv);
        Ok(())
    }

    /// The pass ends before its end.
    fn leave(&mut self) -> EsResult<()> {
        // (when the server stops, another node or the next start goes on)
        self.keep(false)
    }

    fn fail(&mut self, e: EsError, what: During) -> EsResult<()> {
        let unattended = self.doc["settings"]["unattended"] == true;
        let permanent = (400..500).contains(&e.status) && !matches!(e.status, 404 | 408 | 429) || e.status == 501;
        match what {
            During::Search => self.add("search_failures", 1),
            During::Index => self.add("index_failures", 1),
            During::Other => {}
        }
        let retries = self.doc["settings"]["num_failure_retries"].as_i64().unwrap_or(RETRIES);
        let state = self.srv.meta_doc(STATE, self.id);
        let failures = state.and_then(|s| s["failures"].as_u64()).unwrap_or(0) + 1;
        let forever = unattended || retries < 0;
        let told = told(&e);
        let why = if permanent && !unattended {
            Some(match what {
                During::Index => {
                    format!("Failed to index documents into destination index due to permanent error: [{told}]")
                }
                _ => format!("task encountered irrecoverable failure: {told}"),
            })
        } else if !forever && failures > retries as u64 {
            Some(format!(
                "task encountered more than {retries} failures; latest failure: {told}"
            ))
        } else {
            None
        };
        // (1 s, 2 s, 4 s and so on up to a minute)
        let wait = Duration::from_secs(1 << failures.saturating_sub(1).min(6)).min(Duration::from_secs(60));
        if let Some(l) = self.srv.transforms.lock().get_mut(self.id) {
            l.wait = Some(Instant::now() + wait);
        }
        rdb_common::log!(Module::Core, Level::Warn, "a transform failed"; id = self.id, error = told.as_str(), failures = failures);
        self.keep(false)?;
        self.change(|s| match &why {
            Some(why) => {
                s.insert("reason".into(), why.clone().into());
                s.insert("failed_at".into(), now().into());
                s.insert("searched_at".into(), now().into());
            }
            None => {
                s.insert("failures".into(), failures.into());
                s.insert("error".into(), told.clone().into());
                s.entry("error_at").or_insert_with(|| now().into());
            }
        })
    }

    fn sync(&self) -> Option<(&str, i64)> {
        let t = &self.doc.get("sync")?["time"];
        let delay = t["delay"].as_str().and_then(parse_duration).unwrap_or_default();
        Some((t["field"].as_str()?, delay.as_millis().min(i64::MAX as u128) as i64))
    }

    /// What a new checkpoint of a continuous transform takes: documents before this. With whole buckets of the
    /// histogram over the same time only, unless this is not wanted.
    fn bound(&self, field: &str, delay: i64) -> EsResult<i64> {
        let mut bound = now() - delay;
        if self.doc["settings"]["align_checkpoints"] != false {
            for g in shape::groups(&self.doc) {
                if g.kind == "date_histogram" && g.field == field {
                    bound = bound.min(crate::aggs::date_bucket(&g.body, now() - delay)?.0);
                }
            }
        }
        Ok(bound)
    }

    fn go(&mut self, state: &J) -> Step<()> {
        let last = state["bound"].as_i64();
        self.wanted()?;
        if self.next.is_empty() && !self.begin(last)? {
            if state["busy"] == true {
                during(During::Other, self.keep(false))?;
            }
            return Ok(());
        }
        // (of a definition that has changed since, the places are not the same)
        if self.next.get("stamp") != self.doc.get("stamp") {
            self.next.insert("stamp".into(), self.doc["stamp"].clone());
            for k in ["after", "changes_after"] {
                self.next.remove(k);
            }
        }
        during(During::Other, self.keep(true))?;
        // (until then nobody who stops or deletes it knows that it writes)
        self.wanted()?;
        let made = self.part(|| shape::make_dest(self.srv, &self.doc));
        during(During::Other, made)?;
        let types = during(During::Search, self.part(|| shape::types(self.srv, &self.doc)))?;
        let field = self.sync().map(|(f, _)| f.to_string());
        let bound = self.next.get("bound").and_then(J::as_i64);
        let before = |from: Option<i64>| -> Vec<J> {
            let (Some(f), Some(b)) = (&field, bound) else {
                return vec![];
            };
            let mut r = json!({"lt": b, "format": "epoch_millis"});
            if let Some(from) = from {
                r["gte"] = from.into();
            }
            vec![json!({"range": {f: r}})]
        };
        let doc = self.doc.clone();
        let groups = shape::groups(&doc);
        match last.filter(|_| field.is_some()) {
            None => self.pages(&groups, &types, before(None), &[])?,
            // (the newest document of a group that has new ones is one of these)
            Some(from) if field.as_deref() == doc["latest"]["sort"].as_str() => {
                self.pages(&groups, &types, before(Some(from)), &[])?
            }
            Some(from) => self.changed(&groups, &types, before(Some(from)), before(None))?,
        }
        self.finish()
    }

    /// Begins a checkpoint; `false`: there is nothing new.
    fn begin(&mut self, last: Option<i64>) -> Step<bool> {
        let at = now();
        let mut window = Vec::new();
        let sync = self.sync().map(|(f, d)| (f.to_string(), d));
        if let Some((field, delay)) = &sync {
            let bound = during(During::Other, self.bound(field, *delay))?;
            let mut r = json!({"lt": bound, "format": "epoch_millis"});
            if let Some(last) = last {
                if bound <= last {
                    return Ok(false);
                }
                r["gte"] = last.into();
            }
            window.push(json!({"range": {field: r}}));
            self.next.insert("bound".into(), bound.into());
        }
        // (before the search: what comes meanwhile is told as not seen)
        let operations = self.part(|| Ok(shape::operations(self.srv, &self.doc)));
        let body = json!({"size": 0, "track_total_hits": true});
        let found = self.part(|| shape::search(self.srv, &self.doc, &window, body));
        if let Some(l) = self.srv.transforms.lock().get_mut(self.id) {
            l.searched = Some(at);
        }
        meanwhile("begin", self.srv);
        let total = match found {
            Ok(v) => v["hits"]["total"]["value"].as_u64().unwrap_or(0),
            Err(e) => {
                self.next.clear();
                return Err(End::Failed(e, During::Search));
            }
        };
        if last.is_some() && total == 0 {
            self.next.clear();
            // (a failure of before is over)
            let failed = |s: Arc<J>| s["failures"].is_u64();
            if self.srv.meta_doc(STATE, self.id).is_some_and(failed) {
                during(During::Other, self.change(healed))?;
            }
            return Ok(false);
        }
        self.next.insert("time".into(), at.into());
        self.next.insert("total".into(), total.into());
        self.next.insert("processed".into(), 0.into());
        self.next.insert("indexed".into(), 0.into());
        self.next.insert("stamp".into(), self.doc["stamp"].clone());
        if let Ok(Some(o)) = operations {
            let o = o.into_iter().map(|(k, n)| (k, n.into())).collect();
            self.next.insert("source".into(), J::Object(o));
        }
        Ok(true)
    }

    /// A search for a page, a smaller one when it is too much.
    fn page(&mut self, filters: &[J], body: impl Fn(usize) -> J) -> Step<J> {
        loop {
            self.wanted()?;
            let ask = body(self.size);
            let r = self.time("search_time_in_ms", |p| {
                p.part(|| shape::search(p.srv, &p.doc, filters, ask))
            });
            self.add("search_total", 1);
            if let Some(l) = self.srv.transforms.lock().get_mut(self.id) {
                l.searched = Some(now());
            }
            match r {
                Err(e) if self.size > SMALLEST && (e.status == 429 || too_many(&e)) => {
                    self.size = (self.size / 2).max(SMALLEST);
                }
                r => return during(During::Search, r),
            }
        }
    }

    /// Writes the documents of all groups that `filters` leave; `limits`: only those of these keys, since of others not
    /// all documents are among them.
    fn pages(&mut self, groups: &[Group<'_>], types: &shape::Types, filters: Vec<J>, limits: &[Limit<'_>]) -> Step<()> {
        let by: Vec<&Group<'_>> = groups.iter().collect();
        let names: BTreeMap<&str, &Group<'_>> = groups.iter().map(|g| (g.name, g)).collect();
        let doc = self.doc.clone();
        // (only a pass without limits goes on in the middle: with them this is one of many small ones)
        let mut after = match limits.is_empty() {
            true => self.next.get("after").cloned().unwrap_or(J::Null),
            false => J::Null,
        };
        loop {
            let mut found = self.page(&filters, |size| {
                json!({"aggs": {"_transform": {"composite": shape::composite(&by, size, &after), "aggs": shape::below(&doc)}}})
            })?;
            let mut page = found["aggregations"]["_transform"].take();
            drop(found);
            let mut buckets = match page["buckets"].take() {
                J::Array(b) => b.into_iter().peekable(),
                _ => Vec::new().into_iter().peekable(),
            };
            let (mut docs, mut seen) = (0u64, 0u64);
            // (a bulk of its own for each few megabytes: a larger one may be refused however often it is sent)
            while buckets.peek().is_some() {
                let began = Instant::now();
                let made = self.part(|| {
                    let dest = doc["dest"]["index"].as_str().unwrap_or_default();
                    let mut lines = Vec::new();
                    while let Some(b) = buckets.next_if(|_| lines.len() < BULK) {
                        seen += b["doc_count"].as_u64().unwrap_or(0);
                        if !limits.iter().all(|l| l.has(&b["key"])) {
                            continue;
                        }
                        let id = shape::id_of(&names, &b["key"]);
                        let d = shape::document(&doc, groups, &b, types);
                        let line = json!({"index": {"_index": dest, "_id": id}});
                        crate::memgov::take(crate::util::json_heap(&d), "<transform>");
                        lines.extend(format!("{line}\n{d}\n").into_bytes());
                        docs += 1;
                    }
                    Ok(lines)
                });
                let lines = during(During::Other, made)?;
                self.add("processing_time_in_ms", began.elapsed().as_millis() as u64);
                self.wanted()?;
                if !lines.is_empty() {
                    let r = self.time("index_time_in_ms", |p| p.write(lines));
                    self.add("index_total", 1);
                    r?;
                }
            }
            self.add("processing_total", 1);
            self.add("pages_processed", 1);
            self.add("documents_processed", seen);
            self.add("documents_indexed", docs);
            for (k, n) in [("processed", seen), ("indexed", docs)] {
                let old = self.next.get(k).and_then(J::as_u64).unwrap_or(0);
                self.next.insert(k.into(), (old + n).into());
            }
            after = page["after_key"].take();
            if !after.is_object() {
                return Ok(());
            }
            if limits.is_empty() {
                self.next.insert("after".into(), after.clone());
                self.progress()?;
            } else if self.kept.elapsed() > KEEP {
                during(During::Other, self.keep(true))?;
            }
            self.throttle(seen)?;
        }
    }

    /// `docs_per_second`.
    fn throttle(&self, seen: u64) -> Step<()> {
        let Some(rate) = self.doc["settings"]["docs_per_second"].as_f64().filter(|r| *r > 0.0) else {
            return Ok(());
        };
        let end = Instant::now() + Duration::from_secs_f64((seen as f64 / rate).min(3600.0));
        let rest = |on: bool| {
            if let Some(l) = self.srv.transforms.lock().get_mut(self.id) {
                l.resting = on;
            }
        };
        rest(true);
        let mut r = Ok(());
        while r.is_ok() && Instant::now() < end {
            r = self.wanted();
            std::thread::sleep(Duration::from_millis(100).min(end.saturating_duration_since(Instant::now())));
        }
        rest(false);
        r
    }

    /// Writes documents; those there was no memory for once more after a while.
    fn write(&mut self, mut lines: Vec<u8>) -> Step<()> {
        let pipeline = self.doc["dest"]["pipeline"].as_str();
        let query: Vec<(String, String)> = pipeline
            .iter()
            .map(|p| ("pipeline".to_string(), p.to_string()))
            .collect();
        for wait in [500, 1000, 2000, 4000, 8000, 0] {
            let req = Request {
                method: "POST".into(),
                path: "/_bulk".into(),
                query: query.clone(),
                headers: vec![],
                body: lines,
            };
            let Some(_led) = self.srv.lead() else {
                return Err(End::Stopped);
            };
            let r = self.part(|| {
                let v = crate::memgov::apart(|| {
                    let r = crate::util::names_anew(|| self.srv.route_own(&req))?;
                    self.srv.answer_of(r)
                })?;
                let mut full = Vec::new();
                for (i, item) in v["items"].as_array().into_iter().flatten().enumerate() {
                    let it = &item["index"];
                    match it["status"].as_u64().unwrap_or(500) {
                        0..=299 => {}
                        429 => full.push(i),
                        status => {
                            let why = &it["error"];
                            let reason = why["reason"].as_str().unwrap_or("no reason given");
                            let cause = why["caused_by"]["reason"].as_str().map(|c| format!(": {c}"));
                            let kind = why["type"].as_str().unwrap_or("exception");
                            return Err(EsError::new(
                                status as u16,
                                "bulk_item_failure",
                                format!("{kind}: {reason}{}", cause.unwrap_or_default()),
                            ));
                        }
                    }
                }
                Ok(full)
            });
            let full = during(During::Index, r)?;
            if full.is_empty() {
                return Ok(());
            }
            let all: Vec<&[u8]> = req.body.split_inclusive(|b| *b == b'\n').collect();
            let left = full.iter().flat_map(|i| all.iter().skip(i * 2).take(2));
            lines = left.flat_map(|l| l.iter().copied()).collect();
            let end = Instant::now() + Duration::from_millis(wait);
            while Instant::now() < end {
                self.wanted()?;
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        let why = "no memory for the documents of a page";
        Err(End::Failed(
            EsError::new(429, "circuit_breaking_exception", why),
            During::Index,
        ))
    }

    /// Computes the groups anew that the documents of `window` belong to, from all documents (`all`).
    fn changed(&mut self, groups: &[Group<'_>], types: &shape::Types, window: Vec<J>, all: Vec<J>) -> Step<()> {
        let is = |g: &Group<'_>, t: &str| types.get(g.field).is_some_and(|x| x.starts_with(t));
        // (dates may be in a format of their own)
        let terms: Vec<&Group<'_>> = groups.iter().filter(|g| g.kind == "terms" && !is(g, "date")).collect();
        let spans: Vec<&Group<'_>> = groups
            .iter()
            .filter(|g| matches!(g.kind, "date_histogram" | "histogram") && !g.missing)
            .collect();
        if terms.is_empty() && spans.is_empty() {
            return self.pages(groups, types, all, &[]);
        }
        let mut ends = Map::new();
        for (i, g) in spans.iter().enumerate() {
            ends.insert(format!("min{i}"), json!({"min": {"field": g.field}}));
            ends.insert(format!("max{i}"), json!({"max": {"field": g.field}}));
        }
        let mut after = self.next.get("changes_after").cloned().unwrap_or(J::Null);
        loop {
            let found = self.page(&window, |size| match terms.is_empty() {
                true => json!({ "aggs": ends }),
                false => {
                    let mut c = json!({"composite": shape::composite(&terms, size, &after)});
                    if !ends.is_empty() {
                        c["aggs"] = J::Object(ends.clone());
                    }
                    json!({"aggs": {"_transform": c}})
                }
            })?;
            let page = &found["aggregations"];
            let one = [page];
            let buckets: Vec<&J> = match terms.is_empty() {
                true => one.to_vec(),
                false => page["_transform"]["buckets"].as_array().into_iter().flatten().collect(),
            };
            let limits = during(During::Other, self.part(|| limits(&terms, &spans, &buckets)))?;
            if let Some(limits) = limits.filter(|_| !buckets.is_empty()) {
                let mut filters = all.clone();
                filters.extend(limits.iter().map(Limit::query));
                self.pages(groups, types, filters, &limits)?;
            }
            after = page["_transform"]["after_key"].clone();
            if !after.is_object() {
                return Ok(());
            }
            self.next.insert("changes_after".into(), after.clone());
            self.progress()?;
        }
    }

    /// The end of a checkpoint.
    fn finish(&mut self) -> Step<()> {
        self.wanted()?;
        let dest = self.doc["dest"]["index"].as_str().unwrap_or_default();
        let path = crate::util::url_encode(dest);
        let refreshed = self.part(|| {
            crate::memgov::apart(|| {
                self.srv
                    .dispatch("POST", &format!("/{path}/_refresh"), vec![], &J::Null)
            })
        });
        during(During::Index, refreshed)?;
        let at = self.next.get("time").and_then(J::as_i64).unwrap_or_else(now);
        if let Some(r) = self.doc.get("retention_policy").map(|r| &r["time"]) {
            let age = r["max_age"].as_str().and_then(parse_duration).unwrap_or_default();
            let of = self.next.get("bound").and_then(J::as_i64).unwrap_or(at);
            let lt = of.saturating_sub(i64::try_from(age.as_millis()).unwrap_or(i64::MAX));
            let field = r["field"].as_str().unwrap_or_default();
            let body = json!({"query": {"range": {field: {"lt": lt, "format": "epoch_millis"}}}});
            let query = vec![("conflicts".to_string(), "proceed".to_string())];
            let gone = self.time("delete_time_in_ms", |p| {
                p.part(|| {
                    p.srv
                        .dispatch("POST", &format!("/{path}/_delete_by_query"), query, &body)
                })
            });
            let gone = during(During::Index, gone)?;
            if let Some(why) = gone["failures"][0]["reason"]["reason"]
                .as_str()
                .or(gone["failures"][0]["cause"]["reason"].as_str())
            {
                return Err(End::Failed(EsError::new(503, "exception", why), During::Index));
            }
            self.add("documents_deleted", gone["deleted"].as_u64().unwrap_or(0));
        }
        let triggers = match self.srv.transforms.lock().get_mut(self.id) {
            Some(l) => std::mem::take(&mut l.triggers),
            None => 0,
        };
        self.add("trigger_count", triggers);
        let first = !self.stats.contains_key(super::AVERAGES[0]);
        let of = |k: &str| self.next.get(k).and_then(J::as_u64).unwrap_or(0) as f64;
        // (from its start, not from that of the last part of it)
        let new = [(now() - at).max(0) as f64, of("indexed"), of("processed")];
        for (k, x) in super::AVERAGES.into_iter().zip(new) {
            let old = self.stats.get(k).and_then(J::as_f64).unwrap_or(0.0);
            let avg = if first { x } else { old + (x - old) * 2.0 / 11.0 };
            self.stats.insert(k.into(), avg.into());
        }
        let batch = self.doc.get("sync").is_none();
        let searched = super::run::live(self.srv, self.id).and_then(|l| l.searched);
        let kept = self.change(|s| {
            let n = s.get("checkpoint").and_then(J::as_u64).unwrap_or(0);
            s.insert("checkpoint".into(), (n + 1).into());
            s.remove("again");
            for k in ["time", "bound", "source"] {
                match self.next.get(k) {
                    Some(v) => s.insert(k.into(), v.clone()),
                    None => s.remove(k),
                };
            }
            s.insert("changes_at".into(), at.into());
            s.insert("searched_at".into(), searched.unwrap_or(at).into());
            s.insert("stats".into(), J::Object(self.stats.clone()));
            s.insert("busy".into(), false.into());
            s.remove("next");
            healed(s);
            if s.remove("to_checkpoint").is_some() || batch {
                s.insert("started".into(), false.into());
            }
        });
        self.next.clear();
        during(During::Other, kept)
    }
}

/// The failures of before are over.
fn healed(s: &mut Map<String, J>) {
    for k in ["failures", "error", "error_at"] {
        s.remove(k);
    }
}

/// The type and reason of an error, and of those it comes from, the innermost last.
fn causes(e: &EsError) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut next = Some(e);
    while let Some(e) = next {
        let mut all = J::Object(e.cause());
        // (a failed search says in its shards what it was, if nowhere else)
        while let J::Object(o) = all {
            let text = |k: &str| o.get(k).and_then(J::as_str).unwrap_or_default().to_string();
            out.push((text("type"), text("reason")));
            let of_shard = || o.get("failed_shards").map(|s| &s[0]["reason"]);
            all = (o.get("caused_by").or_else(of_shard)).cloned().unwrap_or(J::Null);
        }
        next = e.inner.as_deref();
    }
    out
}

/// What is told of an error: its reason, and the one it comes from in the end.
fn told(e: &EsError) -> String {
    match causes(e)
        .pop()
        .filter(|(_, last)| !last.is_empty() && !e.reason.contains(last))
    {
        Some((typ, last)) => format!("{}: {typ}: {last}", e.reason),
        None => e.reason.clone(),
    }
}

/// Whether a search was refused because its page makes too much.
fn too_many(e: &EsError) -> bool {
    let is = |t: &str| matches!(t, "too_many_buckets_exception" | "circuit_breaking_exception");
    causes(e).iter().any(|(t, _)| is(t))
}

/// The keys of a group that has changed.
enum Limit<'a> {
    Keys {
        group: &'a Group<'a>,
        keys: Vec<J>,
        /// the same as text, to look them up
        known: BTreeSet<String>,
        null: bool,
    },
    /// from the first bucket to the end of the last
    Span { group: &'a Group<'a>, from: f64, to: f64 },
}

impl Limit<'_> {
    fn has(&self, key: &J) -> bool {
        match self {
            Limit::Keys { group, known, null, .. } => match &key[group.name] {
                J::Null => *null,
                v => known.contains(&v.to_string()),
            },
            Limit::Span { group, from, to } => key[group.name].as_f64().is_some_and(|k| k >= *from && k < *to),
        }
    }

    fn query(&self) -> J {
        match self {
            Limit::Keys { group, keys, null, .. } => {
                let mut any = Vec::new();
                if !keys.is_empty() {
                    any.push(json!({"terms": {group.field: keys}}));
                }
                if *null {
                    any.push(json!({"bool": {"must_not": [{"exists": {"field": group.field}}]}}));
                }
                json!({"bool": {"should": any}})
            }
            Limit::Span { group, from, to } => match group.kind {
                // (wider than the buckets that are taken: the key of one may be above its smallest value)
                "histogram" => {
                    let step = group.body["interval"].as_f64().unwrap_or(1.0);
                    json!({"range": {group.field: {"gte": from - step, "lt": to + step}}})
                }
                _ => json!({"range": {group.field: {"gte": *from as i64, "lt": *to as i64, "format": "epoch_millis"}}}),
            },
        }
    }
}

/// What the changed buckets have in common; `None`: no group is among them.
fn limits<'a>(terms: &[&'a Group<'a>], spans: &[&'a Group<'a>], buckets: &[&J]) -> EsResult<Option<Vec<Limit<'a>>>> {
    let mut out = Vec::new();
    for g in terms {
        let (mut keys, mut known, mut null) = (Vec::new(), BTreeSet::new(), false);
        for b in buckets {
            match &b["key"][g.name] {
                J::Null => null = true,
                v => {
                    if known.insert(v.to_string()) {
                        keys.push(v.clone());
                    }
                }
            }
        }
        out.push(Limit::Keys {
            group: g,
            keys,
            known,
            null,
        });
    }
    for (i, g) in spans.iter().enumerate() {
        let all = |k: &str| {
            let k = format!("{k}{i}");
            let all = buckets.iter().filter_map(|b| b[&k]["value"].as_f64());
            all.collect::<Vec<f64>>()
        };
        let (Some(lo), Some(hi)) = (
            all("min").into_iter().reduce(f64::min),
            all("max").into_iter().reduce(f64::max),
        ) else {
            return Ok(None);
        };
        let (from, to) = match g.kind {
            "histogram" => {
                // (one bucket more on both sides than the division says: it may round)
                let step = g.body["interval"].as_f64().unwrap_or(1.0);
                (((lo / step).floor() - 1.0) * step, ((hi / step).floor() + 2.0) * step)
            }
            _ => {
                let (from, _) = crate::aggs::date_bucket(&g.body, lo as i64)?;
                let (_, to) = crate::aggs::date_bucket(&g.body, hi as i64)?;
                (from as f64, to as f64)
            }
        };
        out.push(Limit::Span { group: g, from, to });
    }
    Ok(Some(out))
}
