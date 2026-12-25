//! The tasks API: `GET /_tasks`, `GET /_tasks/{id}`, for the operations this server runs in the background
//! (`_forcemerge?wait_for_completion=false`). A task belongs to the node that started it; the results of
//! finished tasks are kept in memory (the last [`KEPT`]) and do not survive a restart.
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
    Running,
    /// the response or the error of the operation, and how long it ran
    Done(Result<J, J>, u64),
}

struct Task {
    action: &'static str,
    description: String,
    start_ms: u64,
    started: Instant,
    state: State,
}

static NEXT: AtomicU64 = AtomicU64::new(1);
static TASKS: LazyLock<Mutex<BTreeMap<u64, Task>>> = LazyLock::new(|| Mutex::new(BTreeMap::new()));

fn lock() -> EsResult<rdb_common::sync::MutexGuard<'static, BTreeMap<u64, Task>>> {
    TASKS.lock().map_err(|_| EsError::new(500, "exception", "tasks lock"))
}

/// Runs `work` on a thread of its own as a task; returns the task id (`node:number`).
pub fn spawn(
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
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    crate::memgov::commit();
    lock()?.insert(
        id,
        Task {
            action,
            description,
            start_ms: crate::util::now_ms() as u64,
            started: Instant::now(),
            state: State::Running,
        },
    );
    // the task has the permissions of who started it
    let caller = crate::scope::current();
    let run = move || {
        let _scope = crate::scope::enter(caller);
        // a panic of the operation must not leave the task running forever
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| crate::memgov::job(work)))
            .unwrap_or_else(|_| Err(EsError::new(500, "exception", "the operation panicked")))
            .map_err(|e| json!({"type": e.typ, "reason": e.reason}));
        if let Ok(mut tasks) = TASKS.lock() {
            if let Some(t) = tasks.get_mut(&id) {
                t.state = State::Done(result, t.started.elapsed().as_nanos() as u64);
            }
            let finished: Vec<u64> = tasks
                .iter()
                .filter(|(_, t)| matches!(t.state, State::Done(..)))
                .map(|(id, _)| *id)
                .collect();
            for old in finished.iter().take(finished.len().saturating_sub(KEPT)) {
                tasks.remove(old);
            }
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
    Ok(format!("{}:{id}", crate::obs::node_id()))
}

/// Tasks still running.
pub fn running() -> usize {
    lock().map_or(0, |t| t.values().filter(|t| matches!(t.state, State::Running)).count())
}

/// Forgets the finished tasks (a server ends in a process that may start another).
pub fn clear() {
    if let Ok(mut t) = lock() {
        t.retain(|_, t| matches!(t.state, State::Running));
    }
}

fn describe(id: u64, t: &Task) -> J {
    let nanos = match &t.state {
        State::Running => t.started.elapsed().as_nanos() as u64,
        State::Done(_, nanos) => *nanos,
    };
    json!({
        "node": crate::obs::node_id(), "id": id, "type": "transport", "action": t.action,
        "description": t.description, "start_time_in_millis": t.start_ms, "running_time_in_nanos": nanos,
        "cancellable": false, "headers": {}
    })
}

/// `GET /_tasks/{id}`.
pub fn get(id: &str) -> EsResult<Response> {
    let malformed = || EsError::illegal(format!("malformed task id {id}"));
    let (node, number) = id.split_once(':').ok_or_else(malformed)?;
    let number: u64 = number.parse().map_err(|_| malformed())?;
    let tasks = lock()?;
    let task = tasks
        .get(&number)
        .filter(|_| node == crate::obs::node_id())
        .ok_or_else(|| {
            EsError::new(
                404,
                "resource_not_found_exception",
                format!("task [{id}] isn't running and hasn't stored its results"),
            )
        })?;
    let mut out = json!({"completed": matches!(task.state, State::Done(..)), "task": describe(number, task)});
    match &task.state {
        State::Running => {}
        State::Done(Ok(response), _) => out["response"] = response.clone(),
        State::Done(Err(error), _) => out["error"] = error.clone(),
    }
    ok(out)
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
    let node = crate::obs::node_id().to_string();
    let this_node = req.param("nodes").is_none_or(|n| {
        n.split(',')
            .any(|x| ["_all", "_local", "*", node.as_str(), srv.conf.node_name.as_str()].contains(&x))
    });
    let mut running = Map::new();
    if this_node {
        for (id, t) in lock()?.iter() {
            if matches!(t.state, State::Running) && req.param("actions").is_none_or(|a| action_matches(a, t.action)) {
                running.insert(format!("{node}:{id}"), describe(*id, t));
            }
        }
    }
    ok(match group_by {
        "none" => json!({"tasks": running.into_iter().map(|(_, t)| t).collect::<Vec<J>>()}),
        "parents" => json!({"tasks": running}),
        _ if running.is_empty() => json!({"nodes": {}}),
        _ => json!({"nodes": {node: {
            "name": srv.conf.node_name, "transport_address": "127.0.0.1:9300", "host": "127.0.0.1",
            "ip": "127.0.0.1:9300", "roles": ["data", "ingest", "master"], "attributes": {}, "tasks": running
        }}}),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_task_runs_and_keeps_its_result() {
        let (release, wait) = rdb_common::sync::mpsc::channel::<()>();
        let id = spawn("indices:admin/forcemerge", "test".into(), move || {
            let _ = wait.recv();
            Ok(json!({"done": true}))
        })
        .unwrap();
        let body = |r: Response| -> J { serde_json::from_slice(&r.body).unwrap() };
        assert_eq!(body(get(&id).unwrap())["completed"], json!(false));
        release.send(()).unwrap();
        let finished = loop {
            let b = body(get(&id).unwrap());
            if b["completed"] == json!(true) {
                break b;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        };
        assert_eq!(finished["response"], json!({"done": true}));
        assert_eq!(finished["task"]["action"], json!("indices:admin/forcemerge"));
        // a failed operation is a completed task with an error
        let failed = spawn("indices:admin/forcemerge", "test".into(), || {
            Err(EsError::illegal("no"))
        })
        .unwrap();
        let error = loop {
            let b = body(get(&failed).unwrap());
            if b["completed"] == json!(true) {
                break b;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        };
        assert_eq!(error["error"]["reason"], json!("no"));
        assert_eq!(get("abc").err().map(|e| e.status), Some(400));
        assert_eq!(get("other:1").err().map(|e| e.status), Some(404));
        assert!(action_matches("indices:admin/*,x", "indices:admin/forcemerge"));
        assert!(!action_matches("cluster:*", "indices:admin/forcemerge"));
    }
}
