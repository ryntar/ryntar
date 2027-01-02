//! The tasks API: `GET /_tasks`, `GET /_tasks/{id}`, `_cancel`, `_rethrottle`, for the operations this server runs in the
//! background (`_forcemerge?wait_for_completion=false`) and those that go through the documents of a query. A task belongs to the node that started it; the results of
//! finished tasks are kept in memory (the last [`KEPT`], and no more than fit into the room of kept answers) and do not survive a restart.
use crate::api::{ok, Server};
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use rdb_common::sync::{Arc, LazyLock, Mutex};
use serde_json::{json, Map, Value as J};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Finished tasks whose results are kept.
const KEPT: usize = 1000;

enum State {
    /// with what it has done so far, if it tells ([`progress`])
    Running(Option<J>),
    /// the response or the error of the operation, and how long it ran
    Done(Result<J, J>, u64),
}

/// What others may ask of a task that runs.
struct Control {
    cancelled: AtomicBool,
    /// `requests_per_second` as the bits of a number: none as long as nobody has said it, infinity for as many as there are
    rate: AtomicU64,
    /// until when it waits for its sake, in milliseconds; 0: it does not
    until: AtomicU64,
}

impl Control {
    fn new() -> Arc<Control> {
        Arc::new(Control {
            cancelled: AtomicBool::new(false),
            rate: AtomicU64::new(f64::NAN.to_bits()),
            until: AtomicU64::new(0),
        })
    }

    fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }

    fn rate(&self) -> Option<f64> {
        Some(f64::from_bits(self.rate.load(Ordering::Relaxed))).filter(|r| !r.is_nan())
    }
}

/// Whether the action goes through the documents of a query, a batch after the other.
fn is_by_query(action: &str) -> bool {
    action == "indices:data/write/reindex" || action.ends_with("/byquery")
}

fn is_cancellable(action: &str) -> bool {
    is_by_query(action) || action == crate::enrich::ACTION || crate::snapshot::is_cancellable(action)
}

struct Task {
    /// the server it is of: a process may have several
    server: String,
    /// its client waits for the answer, so nothing is kept of it
    awaited: bool,
    control: Arc<Control>,
    action: &'static str,
    description: String,
    /// who asked for it
    owner: Option<String>,
    start_ms: u64,
    started: Instant,
    state: State,
}

thread_local! {
    /// the task this thread works for
    static MINE: std::cell::RefCell<Option<Mine>> = const { std::cell::RefCell::new(None) };
}

struct Mine {
    id: u64,
    control: Arc<Control>,
    awaited: bool,
}

/// What the task of this thread says.
fn mine<T>(f: impl FnOnce(&Mine) -> T) -> Option<T> {
    MINE.with_borrow(|m| m.as_ref().map(f))
}

/// Whether the task of this thread was cancelled.
pub(crate) fn cancelled() -> bool {
    mine(|m| m.control.cancelled()).unwrap_or(false)
}

/// An error if the task of this thread was cancelled.
pub(crate) fn go_on() -> EsResult<()> {
    match cancelled() {
        true => Err(EsError::new(400, crate::memgov::CANCELLED, CANCELLED)),
        false => Ok(()),
    }
}

const CANCELLED: &str = "task cancelled [by user request]";

/// A part that only reads: it ends with [`go_on`]'s error as soon as the task of this thread is cancelled.
pub(crate) fn stoppable<T>(f: impl FnOnce() -> EsResult<T>) -> EsResult<T> {
    // (where a client waits, the thread looks after its connection)
    let Some(control) = mine(|m| (!m.awaited).then(|| m.control.clone())).flatten() else {
        return f();
    };
    let holder = rdb_common::holders::Holder::of(|| {}, move || control.cancelled());
    let _serving = holder.serve();
    let _busy = rdb_common::holders::busy();
    crate::memgov::cancellable(f)
}

/// The `requests_per_second` of the task of this thread, `asked` by who started it, unless somebody has said another.
pub(crate) fn paced(asked: f64) -> f64 {
    mine(|m| {
        let (unsaid, asked) = (f64::NAN.to_bits(), asked.to_bits());
        let set = m
            .control
            .rate
            .compare_exchange(unsaid, asked, Ordering::Relaxed, Ordering::Relaxed);
        f64::from_bits(set.map_or_else(|there| there, |_| asked))
    })
    .unwrap_or(asked)
}

/// The `requests_per_second` somebody wants of the task of this thread by now.
pub(crate) fn rate() -> Option<f64> {
    mine(|m| m.control.rate()).flatten()
}

/// The task of this thread does nothing for so long.
pub(crate) fn waits(left: Duration) {
    let until = (crate::util::now_ms() as u64).saturating_add(left.as_millis() as u64);
    mine(|m| m.control.until.store(until, Ordering::Relaxed));
}

/// Ends what [`waits`] has said.
pub(crate) struct Waiting;

impl Drop for Waiting {
    fn drop(&mut self) {
        mine(|m| m.control.until.store(0, Ordering::Relaxed));
    }
}

static NEXT: AtomicU64 = AtomicU64::new(1);
static TASKS: LazyLock<Mutex<BTreeMap<u64, Task>>> = LazyLock::new(|| Mutex::new(BTreeMap::new()));

fn lock() -> EsResult<rdb_common::sync::MutexGuard<'static, BTreeMap<u64, Task>>> {
    TASKS.lock().map_err(|_| EsError::new(500, "exception", "tasks lock"))
}

/// Writes a task down; returns its number.
fn enter(srv: &Server, action: &'static str, description: String, awaited: bool) -> EsResult<(u64, Arc<Control>)> {
    // (kept with the task, and names of indices come from the request)
    let description = crate::util::shortened_to(&description, 4096).into_owned();
    let (id, control) = (NEXT.fetch_add(1, Ordering::Relaxed), Control::new());
    crate::memgov::commit();
    let task = Task {
        server: srv.run_uuid.clone(),
        awaited,
        control: control.clone(),
        action,
        description,
        owner: crate::scope::owner().map(|o| o.to_string()),
        start_ms: crate::util::now_ms() as u64,
        started: Instant::now(),
        state: State::Running(None),
    };
    lock()?.insert(id, task);
    Ok((id, control))
}

/// Runs `work` here and now, for a client that waits for it, as a task that others can see and cancel. (Within a task
/// it is a part of that.)
pub(crate) fn during(
    srv: &Server,
    action: &'static str,
    description: impl FnOnce() -> EsResult<String>,
    work: impl FnOnce() -> EsResult<Response>,
) -> EsResult<Response> {
    struct Gone(u64);
    impl Drop for Gone {
        fn drop(&mut self) {
            MINE.set(None);
            if let Ok(mut t) = TASKS.lock() {
                t.remove(&self.0);
            }
        }
    }
    if mine(|_| ()).is_some() {
        return work();
    }
    // (what is wrong with the request `work` says)
    let (id, control) = enter(srv, action, description().unwrap_or_default(), true)?;
    let _gone = Gone(id);
    MINE.set(Some(Mine {
        id,
        control,
        awaited: true,
    }));
    work()
}

/// Runs `work` on a thread of its own as a task; returns the task id (`node:number`).
pub fn spawn(
    srv: &Server,
    action: &'static str,
    description: String,
    work: impl FnOnce() -> EsResult<J> + Send + 'static,
) -> EsResult<String> {
    // (each has a thread, and who started it does not wait)
    const MOST: usize = 256;
    if running() >= MOST {
        return Err(EsError::new(
            429,
            "es_rejected_execution_exception",
            format!("rejected execution of [{action}]: {MOST} tasks are running"),
        ));
    }
    let (id, control) = enter(srv, action, description, false)?;
    // the task has the permissions of who started it
    let caller = crate::scope::current();
    let run = move || {
        let _scope = crate::scope::enter(caller);
        MINE.set(Some(Mine {
            id,
            control,
            awaited: false,
        }));
        let _one = crate::rewrite::OneRequest::new();
        // a panic of the operation must not leave the task running forever
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| crate::memgov::job(work)))
            .unwrap_or_else(|_| Err(EsError::new(500, "exception", "the operation panicked")))
            .map_err(|e| J::Object(e.cause()));
        if let Ok(mut tasks) = TASKS.lock() {
            if let Some(t) = tasks.get_mut(&id) {
                t.state = State::Done(result, t.started.elapsed().as_nanos() as u64);
            }
            forget_old(&mut tasks, KEPT, crate::asyncs::most_kept());
        }
    };
    if let Err(e) = rdb_common::thread::Builder::new().name(format!("task-{id}")).spawn(run) {
        lock()?.remove(&id);
        return Err(EsError::new(
            500,
            "exception",
            format!("cannot start a task thread: {e}"),
        ));
    }
    Ok(format!("{}:{id}", srv.node_name_of_ids()))
}

/// Keeps the newest finished tasks: `count` of them at most, with `bytes` of answers; the last one stays in any case.
fn forget_old(tasks: &mut BTreeMap<u64, Task>, count: usize, bytes: usize) {
    let (mut n, mut size, mut old) = (0, 0usize, Vec::new());
    for (id, t) in tasks.iter().rev() {
        if let State::Done(Ok(v) | Err(v), _) = &t.state {
            n += 1;
            size = size.saturating_add(t.description.len() + crate::util::json_heap(v));
            if n > 1 && (n > count || size > bytes) {
                old.push(*id);
            }
        }
    }
    for id in old {
        tasks.remove(&id);
    }
}

/// Tells who asks for the task of this thread how far it is; nothing where the client waits for the answer.
pub(crate) fn progress(status: impl FnOnce() -> J) {
    let Some(id) = mine(|m| m.id) else { return };
    let status = status();
    if let Some(Task {
        state: State::Running(at),
        ..
    }) = TASKS.lock().ok().as_mut().and_then(|t| t.get_mut(&id))
    {
        *at = Some(status);
    }
}

/// Tasks still running that nobody waits for.
pub fn running() -> usize {
    lock().map_or(0, |t| {
        t.values()
            .filter(|t| !t.awaited && matches!(t.state, State::Running(_)))
            .count()
    })
}

/// Forgets the finished tasks (a server ends in a process that may start another).
pub fn clear() {
    if let Ok(mut t) = lock() {
        t.retain(|_, t| matches!(t.state, State::Running(_)));
    }
}

/// `whole`: with its status and its description.
fn describe(name: &str, id: u64, t: &Task, whole: bool) -> J {
    let nanos = match &t.state {
        State::Running(_) => t.started.elapsed().as_nanos() as u64,
        State::Done(_, nanos) => *nanos,
    };
    let mut out = json!({
        "node": name.rsplit_once(':').map_or("", |n| n.0), "id": id, "type": "transport", "action": t.action
    });
    if let Some(status) = status(t).filter(|_| whole) {
        out["status"] = status;
    }
    if whole {
        out["description"] = json!(t.description);
    }
    out["start_time_in_millis"] = json!(t.start_ms);
    out["running_time_in_nanos"] = json!(nanos);
    out["cancellable"] = json!(is_cancellable(t.action));
    if is_cancellable(t.action) {
        out["cancelled"] = json!(t.control.cancelled() && matches!(t.state, State::Running(_)));
    }
    out["headers"] = json!({});
    out
}

/// What the task has done, as far as it tells.
fn status(t: &Task) -> Option<J> {
    match &t.state {
        State::Done(Err(_), _) => None,
        State::Running(status) => {
            let mut s = match status {
                Some(s) => s.clone(),
                // (its thread has not read the request yet: it may be asked for, and told another rate, all the same)
                None if is_by_query(t.action) => crate::byquery::not_begun(),
                None => return None,
            };
            if let Some(rate) = t.control.rate().filter(|_| is_by_query(t.action)) {
                s["requests_per_second"] = json!(if rate.is_finite() { rate } else { -1.0 });
                let until = t.control.until.load(Ordering::Relaxed);
                s["throttled_until_millis"] = json!(until.saturating_sub(crate::util::now_ms() as u64));
            }
            Some(s)
        }
        // (the answer, and the counts that are not in the one of every action)
        State::Done(Ok(response), _) => {
            response.get("batches")?;
            let mut s = Map::new();
            for k in ["total", "updated", "created", "deleted"] {
                s.insert(k.into(), response.get(k).cloned().unwrap_or(json!(0)));
            }
            for (k, v) in response.as_object()? {
                if !["took", "timed_out", "failures"].contains(&k.as_str()) {
                    s.insert(k.clone(), v.clone());
                }
            }
            Some(J::Object(s))
        }
    }
}

/// What runs now and for how many seconds (without the descriptions, which may name what a query looks for).
pub(crate) fn running_now() -> Vec<J> {
    let Ok(tasks) = lock() else { return Vec::new() };
    let of = tasks.values().filter(|t| matches!(t.state, State::Running(_)));
    of.map(|t| json!({"action": t.action, "seconds": t.started.elapsed().as_secs()}))
        .collect()
}

/// The node and the number of a task.
fn id_of(id: &str) -> EsResult<(&str, i64)> {
    let malformed = || EsError::illegal(format!("malformed task id {id}"));
    let (node, number) = id.split_once(':').ok_or_else(malformed)?;
    let number = number.parse::<i64>().map_err(|_| {
        let mut e = malformed();
        let why = format!("For input string: \"{number}\"");
        e.extra.push((
            "caused_by".into(),
            json!({"type": "number_format_exception", "reason": why}),
        ));
        e
    })?;
    Ok((node, number))
}

/// `GET /_tasks/{id}`; `wait_for_completion=true`: once it is done, at most for `timeout`.
pub fn get(srv: &Server, id: &str, req: &Request) -> EsResult<Response> {
    let (node, _) = id_of(id)?;
    let wait = match req.flag("wait_for_completion") {
        true => crate::api::health_timeout(req)?,
        false => Duration::ZERO,
    };
    let there = match srv.node.get().filter(|n| n.id() != node) {
        Some(n) => crate::cluster::task_of(n, node, id, wait)?.map(ok).transpose()?,
        None if node == srv.node_name_of_ids() => Some(get_here(id, wait)?),
        None => None,
    };
    let there = there.ok_or_else(|| missing(id))?;
    let mut v = there.tree()?;
    let of = v.as_object_mut().and_then(|o| o.remove(OWNER));
    // (the documents that failed, and their values, are for whoever may read them)
    let mine = of
        .as_ref()
        .is_none_or(|o| o.as_str() == crate::scope::owner().as_deref());
    let list = v.pointer_mut("/response/failures").and_then(J::as_array_mut);
    if let Some(list) = list.filter(|_| !mine) {
        for f in list {
            *f = json!({"index": f["index"], "status": f["status"], "cause": {"type": f["cause"]["type"]}});
        }
    }
    ok(v)
}

/// In the answer of a node to another: who asked for the task.
const OWNER: &str = "ryntar_owner";

fn missing(id: &str) -> EsError {
    EsError::new(
        404,
        "resource_not_found_exception",
        format!("task [{id}] isn't running and hasn't stored its results"),
    )
}

/// The task `id` of this node, after at most `wait` for its end.
pub(crate) fn get_here(id: &str, wait: Duration) -> EsResult<Response> {
    let end = Instant::now() + wait;
    let number = id.rsplit_once(':').and_then(|(_, n)| n.parse().ok());
    let number: u64 = number.ok_or_else(|| missing(id))?;
    loop {
        {
            let tasks = lock()?;
            let task = tasks.get(&number).ok_or_else(|| missing(id))?;
            let done = matches!(task.state, State::Done(..));
            if done || wait.is_zero() {
                let mut out = json!({"completed": done, "task": describe(id, number, task, true), OWNER: task.owner});
                match &task.state {
                    State::Running(_) => {}
                    State::Done(Ok(response), _) => out["response"] = response.clone(),
                    State::Done(Err(error), _) => out["error"] = error.clone(),
                }
                return ok(out);
            }
        }
        if Instant::now() >= end || rdb_common::holders::is_over() {
            return Err(EsError::new(
                429,
                "timeout_exception",
                format!("Timed out waiting for completion of [{id}]"),
            ));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Whether an action matches one of the patterns of `actions` (`*` stands for any characters).
fn action_matches(patterns: &str, action: &str) -> bool {
    // linear greedy matcher: the pattern comes from the query string
    patterns.split(',').any(|p| crate::util::named(p.trim(), action))
}

/// The tasks of a node: its id, its name, its address, they.
type OfNode = (String, String, String, Map<String, J>);

fn group_by(req: &Request) -> EsResult<&str> {
    let group_by = req.param("group_by").unwrap_or("nodes");
    match ["nodes", "parents", "none"].contains(&group_by) {
        true => Ok(group_by),
        false => Err(EsError::illegal(format!(
            "[group_by] must be one of [nodes], [parents] or [none] but was [{group_by}]"
        ))),
    }
}

/// Whether `nodes` of a request names the only node there is.
fn is_this(srv: &Server, nodes: Option<&str>) -> bool {
    let (node, name) = (srv.node_name_of_ids(), srv.conf.node_name.as_str());
    nodes.is_none_or(|n| n.split(',').any(|x| ["_all", "_local", "*", node, name].contains(&x)))
}

/// `GET /_tasks`: the running tasks (`actions`, `nodes`, `parent_task_id`, `group_by` = `nodes` | `parents` | `none`).
pub fn list(srv: &Server, req: &Request) -> EsResult<Response> {
    let group_by = group_by(req)?;
    // (none has a parent)
    let of_parent = req.param("parent_task_id").map(id_of).transpose()?.is_some();
    let (actions, detailed) = (req.param("actions"), req.flag("detailed"));
    let nodes: Vec<OfNode> = match srv.node.get() {
        _ if of_parent => vec![],
        Some(n) => crate::cluster::tasks_of_nodes(n, req.param("nodes"), actions, detailed)?
            .into_iter()
            .map(|(id, addr, tasks)| (id.clone(), id, addr, tasks))
            .collect(),
        None if is_this(srv, req.param("nodes")) => vec![alone(srv, here(srv, actions, detailed)?)],
        None => vec![],
    };
    ok(J::Object(listed(nodes, group_by)))
}

/// The tasks of the only node.
fn alone(srv: &Server, tasks: Map<String, J>) -> OfNode {
    let (node, name) = (srv.node_name_of_ids().to_string(), srv.conf.node_name.clone());
    (node, name, "127.0.0.1:9300".into(), tasks)
}

fn listed(nodes: Vec<OfNode>, group_by: &str) -> Map<String, J> {
    let mut out = Map::new();
    if group_by != "nodes" {
        let all = nodes.into_iter().flat_map(|n| n.3);
        let all = match group_by {
            "none" => J::Array(all.map(|(_, t)| t).collect()),
            _ => J::Object(all.collect()),
        };
        out.insert("tasks".into(), all);
        return out;
    }
    let shown = nodes
        .into_iter()
        .filter(|n| !n.3.is_empty())
        .map(|(id, name, addr, tasks)| {
            let host = addr.rsplit_once(':').map_or(addr.as_str(), |a| a.0).to_string();
            let node = json!({
                "name": name, "transport_address": addr, "host": host, "ip": addr,
                "roles": ["data", "ingest", "master", "transform"], "attributes": {}, "tasks": tasks
            });
            (id, node)
        });
    out.insert("nodes".into(), J::Object(shown.collect()));
    out
}

/// `POST /_tasks/_cancel` (`actions`, `nodes`, `parent_task_id`) and `/_tasks/{id}/_cancel`; `wait_for_completion=true`:
/// answers when they have ended.
pub fn cancel(srv: &Server, id: Option<&str>, req: &Request) -> EsResult<Response> {
    let known = ["actions", "nodes", "parent_task_id", "wait_for_completion", "group_by"];
    crate::api::only_parameters(req, &known)?;
    let wait = crate::api::strict_flag(req, "wait_for_completion", false)?;
    let group_by = group_by(req)?;
    let parent = req.param("parent_task_id").map(id_of).transpose()?.is_some();
    let id = id.map(id_of).transpose()?;
    if id.is_some() && req.param("nodes").is_some_and(|n| !n.is_empty()) {
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: task id cannot be used together with node ids;",
        ));
    }
    let what = json!({"do": "cancel", "id": id.map(|i| i.1), "actions": req.param("actions"), "of_parent": parent});
    let (nodes, failures) = act(srv, id, req.param("nodes"), &what)?;
    if wait {
        for id in nodes.iter().flat_map(|n| n.3.keys()) {
            until_done(srv, id)?;
        }
    }
    answer(nodes, failures, group_by)
}

/// `POST /_reindex/{id}/_rethrottle` and its like: another `requests_per_second` for a task that runs.
pub fn rethrottle(srv: &Server, id: &str, req: &Request) -> EsResult<Response> {
    crate::api::only_parameters(req, &["requests_per_second", "group_by"])?;
    let id = id_of(id)?;
    let Some(rate) = req.param("requests_per_second") else {
        return Err(EsError::illegal("requests_per_second is a required parameter"));
    };
    let rate = crate::byquery::rate_of(rate)?;
    let group_by = group_by(req)?;
    let rate = if rate.is_finite() { rate } else { -1.0 };
    let what = json!({"do": "rethrottle", "id": id.1, "rate": rate});
    let (nodes, failures) = act(srv, Some(id), None, &what)?;
    answer(nodes, failures, group_by)
}

const REINDEX: &str = "indices:data/write/reindex";

/// A task of `_reindex` as its own paths show it.
fn as_reindex(id: &str, mut task: J) -> Map<String, J> {
    let mut out = Map::new();
    out.insert("id".into(), id.into());
    for k in [
        "description",
        "start_time_in_millis",
        "running_time_in_nanos",
        "cancelled",
        "status",
    ] {
        if let Some(v) = task.as_object_mut().and_then(|t| t.remove(k)) {
            out.insert(k.into(), v);
        }
    }
    out
}

/// `GET /_reindex`: the requests that run.
pub(crate) fn reindexes(srv: &Server, req: &Request) -> EsResult<Response> {
    crate::api::only_parameters(req, &["detailed"])?;
    let detailed = crate::api::strict_flag(req, "detailed", false)?;
    let tasks: Vec<(String, J)> = match srv.node.get() {
        Some(n) => crate::cluster::tasks_of_nodes(n, None, Some(REINDEX), detailed)?
            .into_iter()
            .flat_map(|(_, _, tasks)| tasks)
            .collect(),
        None => here(srv, Some(REINDEX), detailed)?.into_iter().collect(),
    };
    let all: Vec<J> = tasks.into_iter().map(|(id, t)| J::Object(as_reindex(&id, t))).collect();
    ok(json!({ "reindex": all }))
}

/// `GET /_reindex/{id}`: also one that has ended.
pub(crate) fn reindex(srv: &Server, id: &str, req: &Request) -> EsResult<Response> {
    crate::api::only_parameters(req, &["wait_for_completion", "timeout"])?;
    crate::api::strict_flag(req, "wait_for_completion", false)?;
    reindex_of(srv, id, req).map(J::Object).and_then(ok)
}

fn reindex_of(srv: &Server, id: &str, req: &Request) -> EsResult<Map<String, J>> {
    let gone = || {
        let why = format!("Reindex operation [{id}] not found");
        EsError::new(404, "resource_not_found_exception", why)
    };
    let mut v = get(srv, id, req)
        .map_err(|e| if e.status == 404 { gone() } else { e })?
        .tree()?;
    if v["task"]["action"] != REINDEX {
        return Err(gone());
    }
    let mut out = Map::new();
    out.insert("completed".into(), v["completed"].take());
    out.append(&mut as_reindex(id, v["task"].take()));
    for k in ["response", "error"] {
        if let Some(said) = v.as_object_mut().and_then(|v| v.remove(k)) {
            out.insert(k.into(), said);
        }
    }
    Ok(out)
}

/// `POST /_reindex/{id}/_cancel`: what it did until then, unless nobody waits for its end.
pub(crate) fn cancel_reindex(srv: &Server, id: &str, req: &Request) -> EsResult<Response> {
    crate::api::only_parameters(req, &["wait_for_completion"])?;
    let wait = crate::api::strict_flag(req, "wait_for_completion", true)?;
    let named = id_of(id)?;
    let what = json!({"do": "cancel", "id": named.1, "actions": REINDEX, "of_parent": false});
    let (_, failures) = act(srv, Some(named), None, &what)?;
    if let Some(f) = failures.first() {
        // (the node said that there is none; another failure is none of the request)
        let why = &f["caused_by"];
        return Err(match why["type"].as_str() {
            Some("resource_not_found_exception" | "illegal_argument_exception" | "no_such_node_exception") => {
                let why = format!("reindex task [{id}] either not found or completed");
                EsError::new(404, "resource_not_found_exception", why)
            }
            kind => EsError::new(
                500,
                kind.unwrap_or("exception"),
                why["reason"].as_str().unwrap_or("the node did not answer"),
            ),
        });
    }
    if !wait {
        return ok(json!({"acknowledged": true}));
    }
    until_done(srv, id)?;
    let bare = Request {
        method: "GET".into(),
        path: req.path.clone(),
        query: vec![],
        headers: vec![],
        body: vec![],
    };
    let mut out = reindex_of(srv, id, &bare)?;
    out.insert("cancelled".into(), true.into());
    ok(J::Object(out))
}

/// The tasks something was done to, and the nodes it could not be done on.
fn answer(nodes: Vec<OfNode>, failures: Vec<J>, group_by: &str) -> EsResult<Response> {
    let mut out = Map::new();
    if !failures.is_empty() {
        out.insert("node_failures".into(), J::Array(failures));
    }
    out.append(&mut listed(nodes, group_by));
    ok(J::Object(out))
}

/// Has [`act_here`] done on the node of the task `id`, or on `nodes`.
fn act(srv: &Server, id: Option<(&str, i64)>, nodes: Option<&str>, what: &J) -> EsResult<(Vec<OfNode>, Vec<J>)> {
    let failed = |node: &str, why: J| {
        json!({
            "type": "failed_node_exception", "reason": format!("Failed node [{node}]"), "node_id": node,
            "caused_by": why
        })
    };
    let said = match (srv.node.get(), id) {
        // (a name is no pattern here)
        (Some(n), Some((node, _))) if n.node_addr(node).is_none() => vec![],
        (Some(n), _) => crate::cluster::act_on_tasks(n, id.map(|i| i.0).or(nodes), what)?
            .into_iter()
            .map(|(id, addr, said)| ((id.clone(), id, addr, Map::new()), said))
            .collect(),
        (None, Some((node, _))) if node != srv.node_name_of_ids() => vec![],
        (None, None) if !is_this(srv, nodes) => vec![],
        (None, _) => vec![(alone(srv, Map::new()), act_here(srv, what))],
    };
    if let (true, Some((node, number))) = (said.is_empty(), id) {
        let why = match what["do"] == "cancel" {
            true => json!({
                "type": "resource_not_found_exception", "reason": format!("task [{node}:{number}] is not found")
            }),
            false => json!({
                "type": "no_such_node_exception", "reason": format!("No such node [{node}]"), "node_id": node
            }),
        };
        return Ok((vec![], vec![failed(node, why)]));
    }
    let (mut of, mut failures) = (Vec::new(), Vec::new());
    for (mut node, said) in said {
        match said.map_err(|e| J::Object(e.cause())) {
            Ok(mut v) if v["failed"].is_null() => {
                node.3 = v["tasks"].as_object_mut().map(std::mem::take).unwrap_or_default();
                of.push(node);
            }
            Ok(mut v) => failures.push(failed(&node.0, v["failed"].take())),
            // (one that is not there, or of a version that cannot do it)
            Err(why) => failures.push(failed(&node.0, why)),
        }
    }
    Ok((of, failures))
}

/// What a node does to its tasks for [`cancel`] and [`rethrottle`]: `{"tasks": …}`, or `{"failed": …}` with the reason.
pub(crate) fn act_here(srv: &Server, what: &J) -> EsResult<J> {
    let node = srv.node_name_of_ids();
    let cancel = what["do"] == "cancel";
    let failed = |kind: &str, why: String| Ok(json!({"failed": {"type": kind, "reason": why}}));
    let mut tasks = lock()?;
    let fits = |t: &Task| {
        let named = what["actions"].as_str().is_none_or(|a| action_matches(a, t.action));
        named && what["of_parent"] != true
    };
    let runs = |t: &Task| t.server == srv.run_uuid && matches!(t.state, State::Running(_));
    let chosen: Vec<u64> = match what["id"].as_i64() {
        None => tasks
            .iter()
            .filter(|(_, t)| runs(t) && is_cancellable(t.action) && fits(t))
            .map(|(id, _)| *id)
            .collect(),
        Some(n) => {
            let id = u64::try_from(n).unwrap_or(0);
            match tasks.get(&id).filter(|t| runs(t)) {
                None => {
                    let gone = if cancel { "not found" } else { "missing" };
                    return failed("resource_not_found_exception", format!("task [{node}:{n}] is {gone}"));
                }
                Some(t) if cancel && !is_cancellable(t.action) => {
                    let why = format!("task [{node}:{n}] doesn't support cancellation");
                    return failed("illegal_argument_exception", why);
                }
                Some(t) if !fits(t) || (!cancel && !is_by_query(t.action)) => {
                    let why = format!("task [{node}:{n}] doesn't support this operation");
                    return failed("illegal_argument_exception", why);
                }
                Some(_) => vec![id],
            }
        }
    };
    let mut out = Map::new();
    for id in chosen {
        let Some(t) = tasks.get_mut(&id) else { continue };
        match cancel {
            true => t.control.cancelled.store(true, Ordering::Relaxed),
            false => {
                let rate = what["rate"].as_f64().filter(|r| *r > 0.0).unwrap_or(f64::INFINITY);
                t.control.rate.store(rate.to_bits(), Ordering::Relaxed);
            }
        }
        let name = format!("{node}:{id}");
        out.insert(name.clone(), describe(&name, id, t, !cancel));
    }
    Ok(json!({"tasks": out}))
}

/// Waits until the task `id` has ended, or nobody waits for that any more.
fn until_done(srv: &Server, id: &str) -> EsResult<()> {
    const A_WHILE: Duration = Duration::from_secs(20);
    let (node, _) = id_of(id)?;
    loop {
        let said = match srv.node.get().filter(|n| n.id() != node) {
            Some(n) => crate::cluster::task_of(n, node, id, A_WHILE).map(|_| ()),
            None => get_here(id, A_WHILE).map(|_| ()),
        };
        match said {
            Err(e) if e.status == 429 && !rdb_common::holders::is_over() => {}
            // (it has ended, and may be forgotten; or its node has gone, and it with that)
            _ => return Ok(()),
        }
    }
}

/// The tasks that run on this node.
pub(crate) fn here(srv: &Server, actions: Option<&str>, detailed: bool) -> EsResult<Map<String, J>> {
    let node = srv.node_name_of_ids();
    let mut running = Map::new();
    for (id, t) in lock()?.iter() {
        let named = actions.is_none_or(|a| action_matches(a, t.action));
        if named && t.server == srv.run_uuid && matches!(t.state, State::Running(_)) {
            let name = format!("{node}:{id}");
            let shown = describe(&name, *id, t, detailed);
            running.insert(name, shown);
        }
    }
    Ok(running)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_answers_go_when_they_take_too_much_room() {
        let task = |state| Task {
            server: String::new(),
            awaited: false,
            control: Control::new(),
            action: "a",
            description: String::new(),
            owner: None,
            start_ms: 0,
            started: Instant::now(),
            state,
        };
        let done = || task(State::Done(Ok(json!("x".repeat(1000))), 1));
        let mut t = BTreeMap::new();
        t.insert(0, task(State::Running(None)));
        (1..=5).for_each(|i| drop(t.insert(i, done())));
        let left = |t: &BTreeMap<u64, Task>| t.keys().copied().collect::<Vec<_>>();
        forget_old(&mut t, 4, usize::MAX);
        assert_eq!(left(&t), [0, 2, 3, 4, 5]);
        forget_old(&mut t, 4, 2500);
        assert_eq!(left(&t), [0, 4, 5]);
        forget_old(&mut t, 4, 10);
        assert_eq!(left(&t), [0, 5]);
    }

    #[test]
    fn a_task_runs_and_keeps_its_result() {
        let srv = crate::oracle::server();
        let bare = Request {
            method: "GET".into(),
            path: String::new(),
            query: vec![],
            headers: vec![],
            body: vec![],
        };
        let (release, wait) = rdb_common::sync::mpsc::channel::<()>();
        let id = spawn(&srv, "indices:admin/forcemerge", "test".into(), move || {
            let _ = wait.recv();
            Ok(json!({"done": true}))
        })
        .unwrap();
        let body = |r: Response| -> J { crate::jsonin::from_slice(&r.body).unwrap() };
        assert_eq!(body(get(&srv, &id, &bare).unwrap())["completed"], json!(false));
        release.send(()).unwrap();
        let finished = loop {
            let b = body(get(&srv, &id, &bare).unwrap());
            if b["completed"] == json!(true) {
                break b;
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        assert_eq!(finished["response"], json!({"done": true}));
        assert_eq!(finished["task"]["action"], json!("indices:admin/forcemerge"));
        // a failed operation is a completed task with an error
        let failed = spawn(&srv, "indices:admin/forcemerge", "test".into(), || {
            let mut e = EsError::illegal("no");
            e.extra
                .push(("caused_by".into(), json!({"type": "x", "reason": "why"})));
            Err(e)
        })
        .unwrap();
        let error = loop {
            let b = body(get(&srv, &failed, &bare).unwrap());
            if b["completed"] == json!(true) {
                break b;
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        assert_eq!(
            error["error"],
            json!({"type": "illegal_argument_exception", "reason": "no", "caused_by": {"type": "x", "reason": "why"}})
        );
        assert_eq!(get(&srv, "abc", &bare).err().map(|e| e.status), Some(400));
        assert_eq!(get(&srv, "other:1", &bare).err().map(|e| e.status), Some(404));
        assert!(action_matches("indices:admin/*,x", "indices:admin/forcemerge"));
        assert!(!action_matches("cluster:*", "indices:admin/forcemerge"));
    }

    use crate::snaptests::{bad, call};

    /// A server with `n` documents in the index `a`.
    fn filled(tag: &str, n: usize) -> (crate::snaptests::Dir, Arc<Server>) {
        let dir = crate::snaptests::Dir::new(tag);
        let s = crate::snaptests::server(&dir.0);
        let _ = s.me.set(Arc::downgrade(&s));
        let lines: String = (0..n)
            .map(|i| format!("{{\"index\":{{\"_index\":\"a\",\"_id\":\"{i}\"}}}}\n{{\"k\":{i}}}\n"))
            .collect();
        assert_eq!(call(&s, "POST", "/_bulk?refresh=true", J::String(lines)).0, 200);
        (dir, s)
    }

    fn good(s: &Server, method: &str, path: &str, body: J) -> J {
        let (status, v) = call(s, method, path, body);
        assert!(status < 300, "{method} {path}: {status} {v}");
        v
    }

    /// The task `id` once it has ended.
    fn ended(s: &Server, id: &str) -> J {
        good(
            s,
            "GET",
            &format!("/_tasks/{id}?wait_for_completion=true&timeout=20s"),
            J::Null,
        )
    }

    fn to_b() -> J {
        json!({"source": {"index": "a", "size": 10}, "dest": {"index": "b"}})
    }

    #[test]
    fn cancelled_by_query_requests_say_what_they_did() {
        let (_dir1, s) = filled("tasks-1", 100);
        let slow = "wait_for_completion=false&requests_per_second=5";
        let of = [
            ("/_reindex", "", to_b(), "indices:data/write/reindex", "created"),
            (
                "/a/_update_by_query",
                "&scroll_size=10",
                J::Null,
                "indices:data/write/update/byquery",
                "updated",
            ),
            (
                "/a/_delete_by_query",
                "&scroll_size=10",
                json!({"query": {"match_all": {}}}),
                "indices:data/write/delete/byquery",
                "deleted",
            ),
        ];
        for (path, more, body, action, counted) in of {
            // (a cancelled request does not refresh, and what it wrote would be a conflict of versions for the next)
            good(&s, "POST", "/_refresh", J::Null);
            let id = good(&s, "POST", &format!("{path}?{slow}{more}"), body)["task"].clone();
            let id = id.as_str().unwrap();
            let status = loop {
                let whole = good(&s, "GET", &format!("/_tasks/{id}"), J::Null);
                assert_eq!(whole["completed"], false, "{path}: {whole}");
                let t = whole["task"].clone();
                assert_eq!((&t["cancellable"], &t["cancelled"]), (&json!(true), &json!(false)));
                assert_eq!(t["action"], action);
                if t["status"]["batches"] == 1 && t["status"]["throttled_until_millis"] != 0 {
                    break t["status"].clone();
                }
                std::thread::sleep(Duration::from_millis(5));
            };
            assert_eq!(
                (&status["requests_per_second"], &status["total"]),
                (&json!(5.0), &json!(100))
            );
            let (node, number) = id.split_once(':').unwrap();
            let v = good(
                &s,
                "POST",
                &format!("/_tasks/{id}/_cancel?wait_for_completion=true"),
                J::Null,
            );
            let t = &v["nodes"][node]["tasks"][id];
            assert_eq!(t["id"].to_string(), number);
            assert_eq!(
                (&t["cancellable"], &t["cancelled"]),
                (&json!(true), &json!(true)),
                "{v}"
            );
            assert!(t["status"].is_null() && t["description"].is_null());
            let t = good(&s, "GET", &format!("/_tasks/{id}"), J::Null);
            assert_eq!(
                (&t["completed"], &t["task"]["cancelled"]),
                (&json!(true), &json!(false))
            );
            for r in [&t["response"], &t["task"]["status"]] {
                assert_eq!(r["canceled"], "by user request");
                assert_eq!(r["requests_per_second"], json!(-1.0));
                assert_eq!(
                    (&r[counted], &r["batches"], &r["total"]),
                    (&json!(10), &json!(1), &json!(100)),
                    "{r}"
                );
            }
            assert_eq!(t["response"]["failures"], json!([]));
            // it is over: nothing to cancel any more
            let v = good(&s, "POST", &format!("/_tasks/{id}/_cancel"), J::Null);
            let why = json!({"type": "resource_not_found_exception", "reason": format!("task [{id}] is not found")});
            assert_eq!(v["node_failures"][0]["caused_by"], why);
            assert_eq!(v["nodes"], json!({}));
            let v = good(
                &s,
                "POST",
                &format!("/_reindex/{id}/_rethrottle?requests_per_second=1"),
                J::Null,
            );
            assert_eq!(
                v["node_failures"][0]["caused_by"]["reason"],
                format!("task [{id}] is missing")
            );
        }
        good(&s, "POST", "/_refresh", J::Null);
        assert_eq!(good(&s, "GET", "/a/_count", J::Null)["count"], 90);
        assert_eq!(good(&s, "GET", "/b/_count", J::Null)["count"], 10);
    }

    #[test]
    fn a_client_that_waits_gets_the_answer_of_the_cancelled_request() {
        let (_dir2, s) = filled("tasks-2", 100);
        let (_dir3, other) = filled("tasks-3", 1);
        rdb_common::thread::scope(|t| {
            let asked = t.spawn(|| call(&s, "POST", "/_reindex?requests_per_second=2", to_b()));
            let listed = loop {
                let v = good(
                    &s,
                    "GET",
                    "/_tasks?actions=*reindex&detailed=true&group_by=none",
                    J::Null,
                );
                if v["tasks"][0]["status"]["batches"] == 1 {
                    break v;
                }
                std::thread::sleep(Duration::from_millis(5));
            };
            assert_eq!(listed["tasks"][0]["description"], "reindex from [a] to [b]");
            assert_eq!(listed["tasks"].as_array().unwrap().len(), 1);
            // (of the server that is asked, and of those the filters leave)
            let none = json!({"nodes": {}});
            assert_eq!(good(&other, "POST", "/_tasks/_cancel?actions=*reindex", J::Null), none);
            for p in ["actions=*forcemerge", "nodes=nope", "parent_task_id=x:5"] {
                assert_eq!(good(&s, "POST", &format!("/_tasks/_cancel?{p}"), J::Null), none, "{p}");
            }
            let v = good(&s, "POST", "/_tasks/_cancel?actions=*reindex&group_by=none", J::Null);
            assert_eq!(v["tasks"][0]["cancelled"], true);
            let (status, r) = asked.join().unwrap();
            assert_eq!((status, &r["canceled"]), (200, &json!("by user request")), "{r}");
            assert_eq!((&r["created"], &r["failures"]), (&json!(10), &json!([])));
        });
        // nothing of it stays
        assert_eq!(good(&s, "GET", "/_tasks", J::Null), json!({"nodes": {}}));
        let all = good(&s, "POST", "/_reindex", to_b());
        assert!(all["canceled"].is_null());
        assert_eq!(all["total"], 100);
    }

    #[test]
    fn another_pace_is_taken_at_once_if_it_is_faster() {
        let (_dir4, s) = filled("tasks-4", 60);
        let path = "/_reindex?wait_for_completion=false&requests_per_second=0.01";
        let id = good(&s, "POST", path, to_b())["task"].clone();
        let id = id.as_str().unwrap();
        let of = |rate: &str| {
            good(
                &s,
                "POST",
                &format!("/_update_by_query/{id}/_rethrottle?requests_per_second={rate}"),
                J::Null,
            )
        };
        let node = id.split_once(':').unwrap().0;
        loop {
            let t = good(&s, "GET", &format!("/_tasks/{id}"), J::Null);
            if t["task"]["status"]["throttled_until_millis"].as_u64() > Some(900_000) {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        // a slower one leaves the wait as it is
        let t = of("0.005")["nodes"][node]["tasks"][id].clone();
        assert_eq!(t["status"]["requests_per_second"], json!(0.005));
        assert_eq!(t["description"], "reindex from [a] to [b]");
        let left =
            good(&s, "GET", &format!("/_tasks/{id}"), J::Null)["task"]["status"]["throttled_until_millis"].clone();
        assert!(left.as_u64() <= Some(1_000_000), "{left}");
        let begun = Instant::now();
        // (10 documents are a tenth of a second)
        of("100");
        let r = ended(&s, id);
        let took = begun.elapsed();
        assert_eq!(r["response"]["created"], 60, "{r}");
        assert_eq!(r["response"]["requests_per_second"], json!(100.0));
        assert!(
            took >= Duration::from_millis(400) && took < Duration::from_secs(15),
            "{took:?}"
        );
        // without any
        let id = good(&s, "POST", path, to_b())["task"].clone();
        good(
            &s,
            "POST",
            &format!("/_reindex/{}/_rethrottle?requests_per_second=-1", id.as_str().unwrap()),
            J::Null,
        );
        let r = ended(&s, id.as_str().unwrap());
        assert_eq!(
            (&r["response"]["updated"], &r["response"]["requests_per_second"]),
            (&json!(60), &json!(-1.0))
        );
    }

    #[test]
    fn what_cannot_be_cancelled_is_said_as_elasticsearch_does() {
        let (_dir5, s) = filled("tasks-5", 1);
        let (release, wait) = rdb_common::sync::mpsc::channel::<()>();
        let id = spawn(&s, "indices:admin/forcemerge", "test".into(), move || {
            let _ = wait.recv();
            Ok(json!({}))
        })
        .unwrap();
        let node = id.split_once(':').unwrap().0.to_string();
        let why = |path: &str| good(&s, "POST", path, J::Null)["node_failures"][0].clone();
        let v = why(&format!("/_tasks/{id}/_cancel"));
        let text = format!("task [{id}] doesn't support cancellation");
        assert_eq!(
            v,
            json!({"type": "failed_node_exception", "reason": format!("Failed node [{node}]"), "node_id": node,
                "caused_by": {"type": "illegal_argument_exception", "reason": text}})
        );
        let t = good(&s, "GET", &format!("/_tasks/{id}"), J::Null);
        assert_eq!(t["task"]["cancellable"], false);
        assert!(t["task"].get("cancelled").is_none());
        assert_eq!(good(&s, "POST", "/_tasks/_cancel", J::Null), json!({"nodes": {}}));
        release.send(()).unwrap();
        ended(&s, &id);
        let v = why("/_tasks/foo:1/_cancel?actions=x");
        assert_eq!(v["caused_by"]["reason"], "task [foo:1] is not found");
        let v = why("/_reindex/foo:1/_rethrottle?requests_per_second=5");
        assert_eq!(
            v["caused_by"],
            json!({"type": "no_such_node_exception", "reason": "No such node [foo]", "node_id": "foo"})
        );
        let wrong = "[requests_per_second] must be a float greater than 0. Use -1 to disable throttling.";
        for (path, kind, text) in [
            (
                "/_tasks/foo/_cancel",
                "illegal_argument_exception",
                "malformed task id foo",
            ),
            (
                "/_tasks/a:b:5/_cancel",
                "illegal_argument_exception",
                "malformed task id a:b:5",
            ),
            (
                "/_tasks/_cancel?parent_task_id=x",
                "illegal_argument_exception",
                "malformed task id x",
            ),
            (
                "/_tasks/_cancel?foo=1",
                "illegal_argument_exception",
                "request [/_tasks/_cancel] contains unrecognized parameter: [foo]",
            ),
            (
                "/_tasks/_cancel?group_by=zz",
                "illegal_argument_exception",
                "[group_by] must be one of [nodes], [parents] or [none] but was [zz]",
            ),
            (
                "/_tasks/_cancel?wait_for_completion=zz",
                "illegal_argument_exception",
                "Failed to parse value [zz] as only [true] or [false] are allowed.",
            ),
            (
                "/_tasks/a:1/_cancel?nodes=b",
                "action_request_validation_exception",
                "Validation Failed: 1: task id cannot be used together with node ids;",
            ),
            (
                "/_reindex/foo/_rethrottle?requests_per_second=5",
                "illegal_argument_exception",
                "malformed task id foo",
            ),
            (
                "/_reindex/a:1/_rethrottle",
                "illegal_argument_exception",
                "requests_per_second is a required parameter",
            ),
            (
                "/_reindex/a:1/_rethrottle?requests_per_second=0",
                "illegal_argument_exception",
                wrong,
            ),
            (
                "/_reindex/a:1/_rethrottle?requests_per_second=-2",
                "illegal_argument_exception",
                wrong,
            ),
            (
                "/_delete_by_query/a:1/_rethrottle?requests_per_second=x",
                "illegal_argument_exception",
                wrong,
            ),
        ] {
            let got = bad(&s, "POST", path, J::Null);
            assert_eq!((got.0, got.1.as_str(), got.2.as_str()), (400, kind, text), "{path}");
        }
    }

    #[test]
    fn a_cancelled_enrich_policy_leaves_no_index() {
        let (_dir6, s) = filled("tasks-6", 5000);
        let policy = json!({"match": {"indices": "a", "match_field": "k", "enrich_fields": ["k"]}});
        good(&s, "PUT", "/_enrich/policy/p", policy);
        let id = good(
            &s,
            "POST",
            "/_enrich/policy/p/_execute?wait_for_completion=false",
            J::Null,
        )["task"]
            .clone();
        let id = id.as_str().unwrap();
        let v = good(&s, "POST", &format!("/_tasks/{id}/_cancel"), J::Null);
        let r = ended(&s, id);
        // (it may have been faster)
        if v["node_failures"].is_null() && !r["error"].is_null() {
            assert_eq!(r["error"]["type"], "task_cancelled_exception", "{r}");
            assert!(s.cat().indices.keys().all(|i| !i.starts_with(".enrich")));
        }
    }
}
