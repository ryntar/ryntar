//! The tasks API: `GET /_tasks`, `GET /_tasks/{id}`, for the operations this server runs in the background
//! (`_forcemerge?wait_for_completion=false`). A task belongs to the node that started it; the results of
//! finished tasks are kept in memory (the last [`KEPT`], and no more than fit into the room of kept answers) and do not survive a restart.
use crate::api::{ok, Server};
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use rdb_common::sync::{LazyLock, Mutex};
use serde_json::{json, Map, Value as J};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// Finished tasks whose results are kept.
const KEPT: usize = 1000;

enum State {
    /// with what it has done so far, if it tells ([`progress`])
    Running(Option<J>),
    /// the response or the error of the operation, and how long it ran
    Done(Result<J, J>, u64),
}

struct Task {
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
    static MINE: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

static NEXT: AtomicU64 = AtomicU64::new(1);
static TASKS: LazyLock<Mutex<BTreeMap<u64, Task>>> = LazyLock::new(|| Mutex::new(BTreeMap::new()));

fn lock() -> EsResult<rdb_common::sync::MutexGuard<'static, BTreeMap<u64, Task>>> {
    TASKS.lock().map_err(|_| EsError::new(500, "exception", "tasks lock"))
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
    // (kept with the task, and names of indices come from the request)
    let description = crate::util::shortened_to(&description, 4096).into_owned();
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    crate::memgov::commit();
    lock()?.insert(
        id,
        Task {
            action,
            description,
            owner: crate::scope::owner().map(|o| o.to_string()),
            start_ms: crate::util::now_ms() as u64,
            started: Instant::now(),
            state: State::Running(None),
        },
    );
    // the task has the permissions of who started it
    let caller = crate::scope::current();
    let run = move || {
        let _scope = crate::scope::enter(caller);
        MINE.set(Some(id));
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
    let Some(id) = MINE.get() else { return };
    let status = status();
    if let Some(Task {
        state: State::Running(at),
        ..
    }) = TASKS.lock().ok().as_mut().and_then(|t| t.get_mut(&id))
    {
        *at = Some(status);
    }
}

/// Tasks still running.
pub fn running() -> usize {
    lock().map_or(0, |t| {
        t.values().filter(|t| matches!(t.state, State::Running(_))).count()
    })
}

/// Forgets the finished tasks (a server ends in a process that may start another).
pub fn clear() {
    if let Ok(mut t) = lock() {
        t.retain(|_, t| matches!(t.state, State::Running(_)));
    }
}

fn describe(name: &str, id: u64, t: &Task) -> J {
    let nanos = match &t.state {
        State::Running(_) => t.started.elapsed().as_nanos() as u64,
        State::Done(_, nanos) => *nanos,
    };
    json!({
        "node": name.rsplit_once(':').map_or("", |n| n.0), "id": id, "type": "transport", "action": t.action,
        "description": t.description, "start_time_in_millis": t.start_ms, "running_time_in_nanos": nanos,
        "cancellable": false, "headers": {}
    })
}

/// What runs now and for how many seconds (without the descriptions, which may name what a query looks for).
pub(crate) fn running_now() -> Vec<J> {
    let Ok(tasks) = lock() else { return Vec::new() };
    let of = tasks.values().filter(|t| matches!(t.state, State::Running(_)));
    of.map(|t| json!({"action": t.action, "seconds": t.started.elapsed().as_secs()}))
        .collect()
}

/// `GET /_tasks/{id}`; `wait_for_completion=true`: once it is done, at most for `timeout`.
pub fn get(srv: &Server, id: &str, req: &Request) -> EsResult<Response> {
    let malformed = || EsError::illegal(format!("malformed task id {id}"));
    let (node, number) = id.split_once(':').ok_or_else(malformed)?;
    number.parse::<u64>().map_err(|_| malformed())?;
    let wait = match req.flag("wait_for_completion") {
        true => crate::api::health_timeout(req)?,
        false => std::time::Duration::ZERO,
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
pub(crate) fn get_here(id: &str, wait: std::time::Duration) -> EsResult<Response> {
    let end = Instant::now() + wait;
    let number = id.rsplit_once(':').and_then(|(_, n)| n.parse().ok());
    let number: u64 = number.ok_or_else(|| missing(id))?;
    loop {
        {
            let tasks = lock()?;
            let task = tasks.get(&number).ok_or_else(|| missing(id))?;
            let done = matches!(task.state, State::Done(..));
            if done || wait.is_zero() {
                let mut out = json!({"completed": done, "task": describe(id, number, task), OWNER: task.owner});
                match &task.state {
                    State::Running(None) => {}
                    State::Running(Some(status)) => out["task"]["status"] = status.clone(),
                    State::Done(Ok(response), _) => {
                        // (what it did, as far as Elasticsearch shows it beside the answer)
                        if response.get("batches").is_some() {
                            let mut s = response.clone();
                            for k in ["took", "timed_out", "failures"] {
                                s.as_object_mut().map(|o| o.remove(k));
                            }
                            out["task"]["status"] = s;
                        }
                        out["response"] = response.clone()
                    }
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
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// Whether an action matches one of the patterns of `actions` (`*` stands for any characters).
fn action_matches(patterns: &str, action: &str) -> bool {
    // linear greedy matcher: the pattern comes from the query string
    patterns.split(',').any(|p| crate::util::named(p.trim(), action))
}

/// `GET /_tasks`: the running tasks (`actions`, `nodes`, `group_by` = `nodes` | `parents` | `none`).
pub fn list(srv: &Server, req: &Request) -> EsResult<Response> {
    let group_by = req.param("group_by").unwrap_or("nodes");
    if !["nodes", "parents", "none"].contains(&group_by) {
        return Err(EsError::illegal(format!(
            "[group_by] must be one of [nodes], [parents] or [none], got [{group_by}]"
        )));
    }
    let (actions, detailed) = (req.param("actions"), req.flag("detailed"));
    // (its id, its name, its address, its tasks)
    let nodes: Vec<(String, String, String, Map<String, J>)> = match srv.node.get() {
        Some(n) => crate::cluster::tasks_of_nodes(n, req.param("nodes"), actions, detailed)?
            .into_iter()
            .map(|(id, addr, tasks)| (id.clone(), id, addr, tasks))
            .collect(),
        None => {
            let (node, name) = (srv.node_name_of_ids().to_string(), srv.conf.node_name.clone());
            let this_node = req.param("nodes").is_none_or(|n| {
                n.split(',')
                    .any(|x| ["_all", "_local", "*", node.as_str(), name.as_str()].contains(&x))
            });
            match this_node {
                true => vec![(node, name, "127.0.0.1:9300".into(), here(srv, actions, detailed)?)],
                false => vec![],
            }
        }
    };
    if group_by != "nodes" {
        let all = nodes.into_iter().flat_map(|n| n.3);
        return ok(match group_by {
            "none" => json!({"tasks": all.map(|(_, t)| t).collect::<Vec<J>>()}),
            _ => json!({"tasks": all.collect::<Map<String, J>>()}),
        });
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
    ok(json!({"nodes": shown.collect::<Map<String, J>>()}))
}

/// The tasks that run on this node.
pub(crate) fn here(srv: &Server, actions: Option<&str>, detailed: bool) -> EsResult<Map<String, J>> {
    let node = srv.node_name_of_ids();
    let mut running = Map::new();
    for (id, t) in lock()?.iter() {
        if matches!(t.state, State::Running(_)) && actions.is_none_or(|a| action_matches(a, t.action)) {
            let name = format!("{node}:{id}");
            let mut shown = describe(&name, *id, t);
            if let (State::Running(Some(status)), true) = (&t.state, detailed) {
                shown["status"] = status.clone();
            }
            if let Some(o) = shown.as_object_mut().filter(|_| !detailed) {
                o.shift_remove("description");
            }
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
            std::thread::sleep(std::time::Duration::from_millis(5));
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
            std::thread::sleep(std::time::Duration::from_millis(5));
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
}
