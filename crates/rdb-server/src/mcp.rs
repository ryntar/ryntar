//! The MCP endpoint `/_mcp` (Model Context Protocol, streamable HTTP transport, JSON responses), in the style of
//! "code mode": its main tool `run` takes a short JavaScript program and runs it inside the server, in a QuickJS
//! sandbox. One call may make several operations (searches and other requests of the Elasticsearch API, Redis
//! commands, document writes) and work on their results; only what the program returns goes back to the client.
//!
//! Off by default (`--mcp`). At most four programs run at once. Each call has a wall-time limit (an interrupt handler of the interpreter, and a
//! check before each operation), a memory limit of the interpreter and a limit of operations. The program has no
//! file, network or process access of its own: only the functions below, and they run with the caller's
//! permissions (`routes::Database`; Redis commands with the caller's role, as `/_kv/_command`). Requests that do
//! not go to `/_mcp` only pay a comparison of their path.
//!
//! In the program:
//! - `es(method, path, body?)`: a request of the Elasticsearch API; returns the parsed response, throws on a
//!   status from 400 on (the error carries `status` and `body`);
//! - `search(index, body)`: `es("POST", "/" + index + "/_search", body)`;
//! - `redis(cmd, ...args)`: a Redis command; returns its reply as `/_kv/_command` gives it;
//! - `index(index, doc, id?)`: writes a document, `refresh` stays the server's;
//! - `console.log(...)`: lines returned next to the result (at most 100).
//!   The program is the body of a function: `return` gives the result (a JSON value).
use crate::auth::{Caller, Role};
use crate::embed::Core;
use crate::http::{Request, Response};
use crate::routes::Database;
use crate::settings::McpConfig;
use crate::util::{object, shortened};
use rdb_common::sync::{Arc, Mutex};
use serde_json::{json, value::RawValue, Value as J};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

/// The protocol version answered when the client names none it shares with us.
const PROTOCOL: &str = "2025-06-18";
const VERSIONS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];
const MAX_LOG_LINES: usize = 100;
const MAX_RESULT: usize = 4 << 20;
/// The longest text of an error.
const MAX_ERROR: usize = 64 << 10;
const MAX_BATCH: usize = 100;
/// Bytes of a program.
/// The compiler of the interpreter looks at no clock, and some of its passes go over all names for each use of one: what is
/// this long is compiled within a moment, whatever is in it.
const MAX_CODE: usize = 64 << 10;
/// Bytes of the id of a message: each answer has a copy of it.
const MAX_ID: usize = 1024;
/// The bytes of all log lines together; what is past them is cut.
const MAX_LOG: usize = 64 << 10;
/// Calls of `run` at once: each may hold its interpreter's memory limit.
const MAX_RUNNING: usize = 4;
static RUNNING: AtomicUsize = AtomicUsize::new(0);
/// What the programs that run may take, all of them: the next one finds room beside that.
static PROMISED: AtomicUsize = AtomicUsize::new(0);

/// The memory for one more program: `most`, or half of what there is room for (what grows is there twice while it is
/// copied). None: too little to run anything.
///
/// `least`: so much is needed before it runs.
fn memory_for(most: usize, least: usize) -> Option<usize> {
    const LEAST: usize = 4 << 20;
    let mut there = PROMISED.load(Ordering::Acquire);
    loop {
        let left = crate::memgov::left().saturating_sub(there);
        let limit = (left / 2).min(most);
        if limit < LEAST.min(most) || left < least {
            return None;
        }
        let takes = (2 * limit).max(least / 2 * 2);
        match PROMISED.compare_exchange(there, there + takes, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Some(limit),
            Err(now) => there = now,
        }
    }
}

pub fn is_mcp_path(path: &str) -> bool {
    let p = path.trim_end_matches('/');
    p == "/_mcp"
}

fn rpc_error(id: &J, code: i64, msg: impl Into<String>) -> J {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": msg.into()}})
}

fn out(status: u16, body: &J) -> Response {
    Response::json(status, serde_json::to_vec(body).unwrap_or_default())
}

/// `/_mcp`: one JSON-RPC message or a batch per POST.
pub fn http(core: &Arc<Core>, req: &Request, caller: Option<Arc<Caller>>) -> Response {
    let Some(cfg) = core.mcp.as_ref() else {
        return out(
            400,
            &json!({"error": {"type": "illegal_argument_exception",
                "reason": "the MCP endpoint is off: start the server with --mcp"}, "status": 400}),
        );
    };
    if req.method != "POST" {
        // (no server-sent event stream: every answer is the response to its POST)
        return Response::json(405, b"{\"error\":\"POST JSON-RPC messages to /_mcp\"}".to_vec());
    }
    if !VERSIONS.contains(&req.header("mcp-protocol-version").unwrap_or(PROTOCOL)) {
        return out(400, &rpc_error(&J::Null, -32600, "unsupported MCP-Protocol-Version"));
    }
    let msg = match crate::api::guarded_reading(|| Ok(crate::jsonin::from_slice::<J>(&req.body))) {
        Ok(Ok(m)) => m,
        Ok(Err(_)) => return out(400, &rpc_error(&J::Null, -32700, "parse error")),
        Err(e) => return out(e.status, &rpc_error(&J::Null, -32000, e.reason)),
    };
    let role = caller.as_ref().map_or(Role::Admin, |c| c.role);
    let db = Database::new(core.clone(), caller, role);
    // (the messages of a batch share the limits of one call)
    let limits = Arc::new(Limits {
        deadline: Instant::now() + cfg.timeout,
        ops: AtomicUsize::new(0),
        max_ops: cfg.max_ops,
    });
    let one = |m: &J| message(core, cfg, &db, role, &limits, m);
    match msg {
        J::Array(batch) if batch.len() > MAX_BATCH => out(
            400,
            &rpc_error(&J::Null, -32600, format!("more than {MAX_BATCH} messages in a batch")),
        ),
        J::Array(batch) if batch.is_empty() => out(200, &rpc_error(&J::Null, -32600, "an empty batch")),
        J::Array(batch) => {
            // (and one result: the answers are together in memory until the last is there)
            let mut left = MAX_RESULT;
            let mut answers: Vec<J> = Vec::new();
            for m in &batch {
                let answer = match left {
                    0 => m.get("id").map(|id| {
                        rpc_error(
                            valid_id(id).unwrap_or(&J::Null),
                            -32000,
                            format!("the results of the batch are more than {MAX_RESULT} bytes: return less"),
                        )
                    }),
                    _ => one(m),
                };
                if let Some(a) = answer {
                    let text = a["result"]["content"][0]["text"].as_str().map_or(0, str::len);
                    left = left.saturating_sub(text);
                    answers.push(a);
                }
            }
            if answers.is_empty() {
                Response::json(202, Vec::new())
            } else {
                out(200, &J::Array(answers))
            }
        }
        m => match one(&m) {
            Some(a) => out(200, &a),
            None => Response::json(202, Vec::new()),
        },
    }
}

/// The id of a message, which its answer repeats.
fn valid_id(id: &J) -> Option<&J> {
    match id {
        J::String(s) if s.len() > MAX_ID => None,
        J::String(_) | J::Number(_) | J::Null => Some(id),
        _ => None,
    }
}

/// The answer to one message; None for a notification or a response.
fn message(core: &Arc<Core>, cfg: &McpConfig, db: &Database, role: Role, limits: &Arc<Limits>, m: &J) -> Option<J> {
    let has = |k: &str| m.get(k).is_some();
    if !m["method"].is_string() {
        // (a response of the client: nothing to answer)
        if !has("method") && (has("result") || has("error")) {
            return None;
        }
        let id = m.get("id").and_then(valid_id).unwrap_or(&J::Null);
        return Some(rpc_error(
            id,
            -32600,
            "a message is an object whose [method] is a string",
        ));
    }
    let id = match valid_id(m.get("id")?) {
        Some(id) => id.clone(),
        None => {
            let why = format!("[id] must be a number or a string of at most {MAX_ID} bytes");
            return Some(rpc_error(&J::Null, -32600, why));
        }
    };
    let method = m["method"].as_str()?;
    let p = &m["params"];
    let result = match method {
        "initialize" => {
            let asked = p["protocolVersion"].as_str().unwrap_or(PROTOCOL);
            let v = if VERSIONS.contains(&asked) { asked } else { PROTOCOL };
            json!({
                "protocolVersion": v,
                "capabilities": {"tools": {"listChanged": false}},
                "serverInfo": {"name": "ryntar", "version": env!("CARGO_PKG_VERSION")},
                "instructions": INSTRUCTIONS,
            })
        }
        "ping" => json!({}),
        "tools/list" => json!({"tools": tools(cfg)}),
        "tools/call" => match p["name"].as_str() {
            Some("run") => {
                let Some(code) = p["arguments"]["code"].as_str() else {
                    return Some(rpc_error(&id, -32602, "[code] must be a string"));
                };
                if code.len() > MAX_CODE {
                    let why = format!("[code] is {} bytes, more than {MAX_CODE}", code.len());
                    return Some(rpc_error(&id, -32602, why));
                }
                // (nothing is thrown through the interpreter; what the program asks for may end)
                let run =
                    crate::memgov::unstoppable(|| crate::memgov::inner(|| run(core, cfg, db, role, limits, code)));
                let (ok, text) = match run {
                    Ok(r) => (true, r),
                    Err(e) => (false, e),
                };
                json!({"content": [{"type": "text", "text": text}], "isError": !ok})
            }
            Some(other) => return Some(rpc_error(&id, -32602, format!("unknown tool [{}]", shortened(other)))),
            None => return Some(rpc_error(&id, -32602, "[name] is required")),
        },
        other => {
            return Some(rpc_error(
                &id,
                -32601,
                format!("method [{}] not found", shortened(other)),
            ))
        }
    };
    Some(json!({"jsonrpc": "2.0", "id": id, "result": result}))
}

const INSTRUCTIONS: &str = "ryntar is a database with the Elasticsearch API and the Redis protocol. Use the tool \
`run` to execute JavaScript inside the database: combine several searches, Redis commands and writes in one \
call and return only the result you need.";

fn tools(cfg: &McpConfig) -> J {
    json!([{
        "name": "run",
        "description": format!(
    "Runs a JavaScript program (the body of a function: `return` gives the result, a JSON value) inside the \
    database, in a sandbox with no file, network or process access (`Date` tells the time). Functions:\n\
    - es(method, path, body?) -> parsed response of the Elasticsearch API (throws on status >= 400; the error has \
    status and body)\n\
    - search(index, body) -> es('POST', '/' + index + '/_search', body)\n\
    - index(index, doc, id?) -> writes a document\n\
    - redis(cmd, ...args) -> reply of a Redis command\n\
    - console.log(...) -> lines returned with the result\n\
    Numbers are doubles: whole ones beyond 2^53 lose their last digits, so keep such ids as strings. Programs are at \
    most 64 KB long.\n\
    Limits per call: {} ms, {} MB of interpreter memory, {} operations. The caller's permissions apply to every \
    operation. Example: const r = search('logs', {{size: 0, aggs: {{t: {{terms: {{field: 'status'}}}}}}}}); \
    redis('SET', 'last', JSON.stringify(r.aggregations)); return r.aggregations.t.buckets;",
            cfg.timeout.as_millis(), cfg.memory >> 20, cfg.max_ops),
        "inputSchema": {
            "type": "object",
            "properties": {"code": {"type": "string", "description": "JavaScript: the body of a function"}},
            "required": ["code"],
        },
    }])
}

/// The JavaScript around the host functions (`__es`, `__redis`, `__log` take and give JSON text). A program does not get at
/// those themselves: nothing is refused while one takes a text out of the interpreter, so whatever leaves it, the result
/// and the errors too, goes through `text`, `cut` or `held` here first, which use nothing that a program can replace.
const PRELUDE: &str = r#"
(function (g) {
  const { __es: es0, __redis: redis0, __log: log0, __room: room } = g;
  delete g.__es; delete g.__redis; delete g.__log; delete g.__room;
  // (nothing is compiled while a program runs: the compiler does not expect that there is no memory)
  for (const f of [() => 0, async () => 0, function* () {}, async function* () {}]) {
    delete Object.getPrototypeOf(f).constructor;
  }
  delete g.eval; delete g.Function;
  const { parse, stringify } = JSON, S = String, E = Error, R = RangeError;
  const call = Reflect.apply, slice = String.prototype.slice;
  const unit = String.prototype.charCodeAt;
  const cut = (s, n) => {
    if (s.length <= n) return s;
    const last = call(unit, s, [n - 1]);
    return call(slice, s, [0, last >= 0xD800 && last < 0xDC00 ? n - 1 : n]);
  };
  const text = (x, n, what) => {
    const s = S(x);
    if (s.length > n) throw new R(what + " is " + s.length + " characters, more than " + n);
    return s;
  };
  const held = (x) => {
    const s = S(x);
    if (!room(s.length)) throw new E("the server has no memory for " + s.length + " characters now");
    return s;
  };
  const host = (r) => {
    const o = parse(r);
    if (o.ok) return o.v;
    const e = new E(o.e);
    if (o.status !== undefined) { e.status = o.status; e.body = o.body; }
    throw e;
  };
  g.es = (method, path, body) =>
    host(es0(text(method, 16, "the method"), text(path, 16384, "the path"), body === undefined ? "" :
      held(typeof body === "string" ? body : stringify(body))));
  g.search = (index, body) => g.es("POST", "/" + encodeURIComponent(index) + "/_search", body || {});
  g.index = (index, doc, id) => id === undefined
    ? g.es("POST", "/" + encodeURIComponent(index) + "/_doc", doc)
    : g.es("PUT", "/" + encodeURIComponent(index) + "/_doc/" + encodeURIComponent(id), doc);
  g.redis = (...args) => host(redis0(held(stringify(args.map((x) => S(x))))));
  g.console = { log: (...a) => log0(cut(S(a.map((x) => typeof x === "string" ? x : stringify(x)).join(" ")), 65536)) };
  return {
    result: (v) => {
      const s = stringify(v);
      if (s === undefined) return "null";
      if (s.length > 4194304) throw new R("the result is " + s.length + " bytes, more than 4194304: return less");
      return s;
    },
    error: (e) => {
      try {
        if (typeof e === "string") return cut(e, 65536);
        if (e instanceof E) {
          const m = cut(S(e.message), 65536), at = e.stack;
          return at ? m + "\n" + cut(S(at), 65536) : m;
        }
      } catch (_) { /* it throws when it is looked at */ }
      return "the program threw";
    },
  };
})(globalThis);
"#;

struct Limits {
    deadline: Instant,
    ops: AtomicUsize,
    max_ops: usize,
}

struct Call {
    limits: Arc<Limits>,
    log: Mutex<Vec<String>>,
}

impl Call {
    /// Counts an operation: Err when over a limit.
    fn admit(&self) -> Result<(), String> {
        let l = &self.limits;
        if Instant::now() >= l.deadline {
            return Err("the call ran out of time".into());
        }
        if l.ops.fetch_add(1, Ordering::Relaxed) >= l.max_ops {
            return Err(format!("the call may make at most {} operations", l.max_ops));
        }
        Ok(())
    }
}

fn fail(e: impl Into<String>) -> String {
    json!({"ok": false, "e": e.into()}).to_string()
}

/// The text of what `make` makes of an answer; the operation is done, and only its answer may be too much. (The error
/// is one of the program: nothing goes up through the interpreter.)
fn told(make: impl FnOnce() -> J) -> String {
    crate::api::guarded_reading(|| Ok(make().to_string())).unwrap_or_else(|e| fail(e.reason))
}

/// The answer to a program with the JSON text of a value.
fn told_raw(value: impl FnOnce() -> String) -> String {
    crate::api::guarded_reading(|| Ok(format!("{{\"ok\":true,\"v\":{}}}", value()))).unwrap_or_else(|e| fail(e.reason))
}

/// Text that is JSON, however deep, as parts of it.
fn as_raw<'a, T: serde::Deserialize<'a>>(text: &'a [u8]) -> Option<T> {
    crate::jsonin::borrowed(text).ok()
}

fn es_op(db: &Database, call: &Call, method: &str, path: &str, body: String, max: usize) -> String {
    if let Err(e) = call.admit() {
        return fail(e);
    }
    if !path.starts_with('/') {
        return fail("the path must start with /");
    }
    let r = crate::search::until(call.limits.deadline, || db.request(method, path, body.into_bytes()));
    let status = r.status();
    // (the program could not hold it, and here it would be three copies)
    if r.body().len() > max {
        return fail(format!(
            "the response is {} bytes, more than a program can hold: ask for less",
            r.body().len()
        ));
    }
    // (the text goes on as it is: as a tree it would take many times the memory)
    if status < 400 {
        // (a text may look like a number: an index named 1e5 in an answer of `_cat`)
        let json = r.content_type().contains("json");
        return told_raw(|| match as_raw::<&RawValue>(r.body()).filter(|_| json) {
            Some(v) => v.get().to_string(),
            None => J::String(String::from_utf8_lossy(r.body()).into_owned()).to_string(),
        });
    }
    told(|| {
        let v: J = crate::jsonin::from_slice(r.body())
            .unwrap_or_else(|_| J::String(String::from_utf8_lossy(r.body()).into_owned()));
        let reason = v["error"]["reason"].as_str().or(v["error"].as_str());
        let e = J::String(format!("{status}: {}", reason.unwrap_or("request failed")));
        object([("ok", J::Bool(false)), ("e", e), ("status", json!(status)), ("body", v)])
    })
}

fn redis_op(core: &Arc<Core>, role: Role, call: &Call, args: String, max: usize) -> String {
    if let Err(e) = call.admit() {
        return fail(e);
    }
    let req = Request {
        method: "POST".into(),
        path: "/_kv/_command".into(),
        query: Vec::new(),
        headers: Vec::new(),
        body: args.into_bytes(),
    };
    // (a script or a WAIT ends with the call)
    // (the module says itself what of a command may be refused)
    let done =
        crate::memgov::unstoppable(|| rdb_kv::until(call.limits.deadline, || crate::kvglue::http(core, &req, role)));
    let Some(r) = done else {
        return fail("the kv module is off");
    };
    if r.body.len() > max {
        return fail(format!(
            "the reply is {} bytes, more than a program can hold: ask for less",
            r.body.len()
        ));
    }
    if r.status < 400 {
        #[derive(serde::Deserialize)]
        struct Reply<'a> {
            #[serde(borrow)]
            result: Option<&'a RawValue>,
        }
        let result = as_raw::<Reply>(&r.body).and_then(|r| r.result);
        return told_raw(|| result.map_or("null", RawValue::get).to_string());
    }
    told(|| {
        let v: J = crate::util::read_deep(&r.body).unwrap_or(J::Null);
        let e = J::String(v["error"]["reason"].as_str().unwrap_or("command failed").to_string());
        object([
            ("ok", J::Bool(false)),
            ("e", e),
            ("status", json!(r.status)),
            ("body", v),
        ])
    })
}

/// Runs what the program left for later (what stands behind an `await`), and gives what a promise it returned came to.
fn settled<'js>(
    ctx: &rquickjs::Ctx<'js>,
    v: rquickjs::Value<'js>,
    deadline: Instant,
) -> rquickjs::Result<rquickjs::Value<'js>> {
    // (each of them may leave another)
    loop {
        if Instant::now() >= deadline {
            return Err(rquickjs::Error::WouldBlock);
        }
        if !crate::jsheap::next_job(ctx)? {
            break;
        }
    }
    match v.as_promise() {
        Some(p) => p.result().unwrap_or(Err(rquickjs::Error::WouldBlock)),
        None => Ok(v),
    }
}

/// Runs one program: the text of its result (JSON, with the log lines when there are any), or of its error.
fn run(
    core: &Arc<Core>,
    cfg: &McpConfig,
    db: &Database,
    role: Role,
    limits: &Arc<Limits>,
    code: &str,
) -> Result<String, String> {
    struct Slot(usize);
    impl Drop for Slot {
        fn drop(&mut self) {
            RUNNING.fetch_sub(1, Ordering::AcqRel);
            PROMISED.fetch_sub(2 * self.0, Ordering::AcqRel);
        }
    }
    if RUNNING.fetch_add(1, Ordering::AcqRel) >= MAX_RUNNING {
        RUNNING.fetch_sub(1, Ordering::AcqRel);
        return Err(format!("{MAX_RUNNING} programs are running: try again later"));
    }
    let mut slot = Slot(0);
    let least = room_to_compile(code.len() + PRELUDE.len());
    let Some(memory) = memory_for(cfg.memory, least) else {
        return Err("there is no memory for a program now: try again later".into());
    };
    slot.0 = memory.max(least / 2);
    use crate::jsheap::{compile, room_to_compile, Heap};
    use rquickjs::{Context, Function, Runtime};
    let call = Arc::new(Call {
        limits: limits.clone(),
        log: Mutex::new(Vec::new()),
    });
    let (heap, limit) = Heap::new(code.len() + PRELUDE.len());
    let rt = Runtime::new_with_alloc(heap).map_err(|e| format!("interpreter: {e}"))?;
    rt.set_max_stack_size(512 << 10);
    let deadline = limits.deadline;
    rt.set_interrupt_handler(Some(Box::new(move || Instant::now() >= deadline)));
    let ctx = Context::full(&rt).map_err(|e| format!("interpreter: {e}"))?;
    let result = ctx.with(|ctx| -> Result<String, String> {
        let g = ctx.globals();
        let js = |e: rquickjs::Error| e.to_string();
        let (c, d, max, l) = (call.clone(), db.clone(), memory, limit.clone());
        g.set(
            "__es",
            Function::new(ctx.clone(), move |m: String, p: String, b: String| {
                l.told();
                es_op(&d, &c, &m, &p, b, max)
            })
            .map_err(js)?,
        )
        .map_err(js)?;
        let (c, k, l) = (call.clone(), core.clone(), limit.clone());
        g.set(
            "__redis",
            Function::new(ctx.clone(), move |a: String| {
                l.told();
                redis_op(&k, role, &c, a, max)
            })
            .map_err(js)?,
        )
        .map_err(js)?;
        let c = call.clone();
        g.set(
            "__log",
            Function::new(ctx.clone(), move |mut line: String| {
                let mut l = c.log.lock().unwrap_or_else(|p| p.into_inner());
                let left = MAX_LOG.saturating_sub(l.iter().map(String::len).sum());
                if l.len() < MAX_LOG_LINES && left > 0 {
                    if line.len() > left {
                        line.truncate(line.floor_char_boundary(left));
                        line.shrink_to_fit();
                    }
                    l.push(line);
                }
            })
            .map_err(js)?,
        )
        .map_err(js)?;
        // (a character of the interpreter is up to three bytes here)
        let l = limit.clone();
        let room = move |n: f64| {
            let n = (n as usize).saturating_mul(3);
            let fits = n < 196_608 || crate::memgov::fits(n);
            if fits {
                l.tells(n + 1024);
            }
            fits
        };
        g.set("__room", Function::new(ctx.clone(), room).map_err(js)?)
            .map_err(js)?;
        let out: rquickjs::Object = ctx.eval(PRELUDE).map_err(js)?;
        let result: Function = out.get("result").map_err(js)?;
        let error: Function = out.get("error").map_err(js)?;
        let wrapped = format!("(function () {{\n{code}\n}})()");
        let program = compile(&ctx, &wrapped);
        limit.run(memory);
        let done = program
            .and_then(|p| p.run())
            .and_then(|v| settled(&ctx, v, deadline))
            .and_then(|v| result.call::<_, String>((v,)));
        match done {
            Ok(text) => Ok(text),
            Err(rquickjs::Error::Exception) => {
                let ex = ctx.catch();
                let msg = error
                    .call::<_, String>((ex,))
                    .unwrap_or_else(|_| "the program threw".into());
                if Instant::now() >= deadline {
                    Err(format!("the call ran out of time ({} ms)", cfg.timeout.as_millis()))
                } else {
                    Err(msg)
                }
            }
            Err(rquickjs::Error::WouldBlock) if Instant::now() < deadline => {
                Err("the program waits for a promise that nothing settles".into())
            }
            Err(rquickjs::Error::WouldBlock) => {
                Err(format!("the call ran out of time ({} ms)", cfg.timeout.as_millis()))
            }
            Err(e) => Err(e.to_string()),
        }
    });
    // (the program chose its text)
    let result = result.map_err(|mut e: String| {
        if e.len() > MAX_ERROR {
            e.truncate(e.floor_char_boundary(MAX_ERROR));
            e.push_str("... (cut)");
        }
        e
    });
    let log = std::mem::take(&mut *call.log.lock().unwrap_or_else(|p| p.into_inner()));
    let text = match result {
        Ok(r) if log.is_empty() => r,
        Ok(r) => format!("{r}\n--- log\n{}", log.join("\n")),
        Err(e) if log.is_empty() => return Err(e),
        Err(e) => return Err(format!("{e}\n--- log\n{}", log.join("\n"))),
    };
    if text.len() > MAX_RESULT {
        return Err(format!(
            "the result is {} bytes, more than {MAX_RESULT}: return less",
            text.len()
        ));
    }
    Ok(text)
}
