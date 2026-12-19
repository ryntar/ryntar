//! A client connection: authentication, protocol version, transactions, subscriptions, blocking commands; and the
//! commands about the server rather than the keys (`INFO`, `CONFIG`, `COMMAND`, `PUBLISH`, ...).
use crate::cmd::{self, eq};
use crate::ctx::note;
use crate::pubsub::Conn;
use crate::resp::{self, Parsed, Reply};
use crate::types::Bytes;
use crate::{arity_ok, now_ms, unknown_command, ClientInfo, Kv, Opts, Policy, REDIS_VERSION};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{ErrorKind, Read};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub fn accept(kv: Arc<Kv>, l: TcpListener) {
    let open = Arc::new(AtomicUsize::new(0));
    while !kv.stop.load(Ordering::Relaxed) {
        match l.accept() {
            Ok((s, addr)) => {
                let _ = s.set_nonblocking(false);
                let _ = s.set_nodelay(true);
                kv.stats.connections.fetch_add(1, Ordering::Relaxed);
                if open.load(Ordering::Relaxed) >= kv.cfg.maxclients {
                    let mut s = s;
                    let _ = std::io::Write::write_all(&mut s, b"-ERR max number of clients reached\r\n");
                    continue;
                }
                open.fetch_add(1, Ordering::Relaxed);
                let (k, o) = (kv.clone(), open.clone());
                let spawned = std::thread::Builder::new()
                    .name("kv-conn".into())
                    .stack_size(1 << 20)
                    .spawn(move || {
                        if let Ok(mut sess) = Session::new(k, s, addr.to_string()) {
                            sess.run();
                            sess.close();
                        }
                        o.fetch_sub(1, Ordering::Relaxed);
                    });
                if spawned.is_err() {
                    open.fetch_sub(1, Ordering::Relaxed);
                }
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => std::thread::sleep(Duration::from_millis(5)),
            Err(_) => std::thread::sleep(Duration::from_millis(20)),
        }
    }
}

enum Flow {
    Go,
    Close,
}

struct Session {
    /// The name of the last command, shown by `CLIENT LIST`.
    last_cmd: Arc<std::sync::Mutex<String>>,
    /// `CLIENT REPLY OFF`: replies are not sent (pushes are).
    reply_off: std::cell::Cell<bool>,
    /// Replies still to drop (`CLIENT REPLY SKIP`: its own and the next one).
    reply_skip: std::cell::Cell<u8>,
    kv: Arc<Kv>,
    id: u64,
    sock: TcpStream,
    conn: Arc<Conn>,
    v3: bool,
    authed: bool,
    read_only: bool,
    multi: Option<Vec<Vec<Bytes>>>,
    multi_err: bool,
    watch: Vec<(Bytes, u64)>,
    subs: BTreeSet<Bytes>,
    psubs: BTreeSet<Bytes>,
    seq: u64,
    /// `SELECT`.
    db: u32,
}

impl Session {
    fn new(kv: Arc<Kv>, sock: TcpStream, addr: String) -> std::io::Result<Session> {
        let id = kv.next_client_id();
        let w = sock.try_clone()?;
        let _ = w.set_write_timeout(Some(Duration::from_secs(10)));
        let conn = Arc::new(Conn::new(id, Some(w)));
        let last_cmd: Arc<std::sync::Mutex<String>> = Default::default();
        kv.clients.lock().unwrap_or_else(|p| p.into_inner()).insert(
            id,
            ClientInfo {
                addr,
                created: crate::aof::now_secs(),
                proto: 2,
                last_cmd: last_cmd.clone(),
                ..Default::default()
            },
        );
        let authed = kv.cfg.auth.is_none();
        Ok(Session {
            last_cmd,
            reply_off: Default::default(),
            reply_skip: Default::default(),
            kv,
            id,
            sock,
            conn,
            v3: false,
            authed,
            read_only: false,
            multi: None,
            multi_err: false,
            watch: Vec::new(),
            subs: BTreeSet::new(),
            psubs: BTreeSet::new(),
            seq: 0,
            db: 0,
        })
    }

    fn close(&mut self) {
        for c in std::mem::take(&mut self.subs) {
            self.kv.ps.unsubscribe(&c, self.id);
        }
        for p in std::mem::take(&mut self.psubs) {
            self.kv.ps.punsubscribe(&p, self.id);
        }
        self.kv
            .clients
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.id);
        self.conn.kill();
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> bool {
        if self.seq > 0 {
            self.kv.wait_durable(self.seq);
            self.seq = 0;
            // (writes wait for replicas too, as many as asked of those there are)
            let want = self.kv.cfg.min_replicas.min(self.kv.repl.replicas().len());
            if want > 0 {
                self.kv
                    .repl
                    .wait(self.kv.repl.end(), want, Some(self.kv.cfg.replica_timeout));
            }
        }
        let ok = self.conn.send(out);
        out.clear();
        ok
    }

    fn run(&mut self) {
        let mut buf: Vec<u8> = Vec::with_capacity(16 << 10);
        let mut tmp = vec![0u8; 64 << 10];
        let _ = self.sock.set_read_timeout(Some(Duration::from_millis(250)));
        let mut out = Vec::new();
        loop {
            let mut at = 0;
            loop {
                match resp::parse(&buf[at..]) {
                    Parsed::Cmd(argv, n) => {
                        at += n;
                        if let Flow::Close = self.handle(argv, &mut out) {
                            self.flush(&mut out);
                            return;
                        }
                    }
                    Parsed::Skip(n) => at += n,
                    Parsed::Incomplete => break,
                    Parsed::Error(e) => {
                        resp::write(&mut out, &Reply::err(e), self.v3);
                        self.flush(&mut out);
                        return;
                    }
                }
            }
            buf.drain(..at);
            if !out.is_empty() && !self.flush(&mut out) {
                return;
            }
            if self.conn.is_dead() {
                return;
            }
            match self.sock.read(&mut tmp) {
                Ok(0) => return,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                    ) =>
                {
                    if self.kv.stop.load(Ordering::Relaxed) {
                        return;
                    }
                }
                Err(_) => return,
            }
        }
    }

    fn reply(&self, out: &mut Vec<u8>, r: &Reply) {
        if let Reply::Err(e) = r {
            count_error(e);
        }
        if self.reply_skip.get() > 0 {
            self.reply_skip.set(self.reply_skip.get() - 1);
            return;
        }
        if self.reply_off.get() {
            return;
        }
        resp::write(out, r, self.v3);
    }

    fn opts(&self, may_block: bool) -> Opts {
        Opts {
            client: self.id,
            v3: self.v3,
            may_block,
            loading: false,
            read_only: self.read_only,
            db: self.db,
        }
    }

    fn handle(&mut self, argv: Vec<Bytes>, out: &mut Vec<u8>) -> Flow {
        let name = String::from_utf8_lossy(&argv[0]).to_ascii_lowercase();
        // (the client's own slot: the registry of all clients is not locked for every command)
        name.clone_into(&mut self.last_cmd.lock().unwrap_or_else(|p| p.into_inner()));
        if !self.authed && !matches!(name.as_str(), "auth" | "hello" | "quit" | "reset") {
            self.reply(out, &Reply::err("NOAUTH Authentication required."));
            return Flow::Go;
        }
        if let Some(busy) = self.kv.script_too_long(busy_threshold()) {
            let sub = argv
                .get(1)
                .map(|x| String::from_utf8_lossy(x).to_ascii_lowercase())
                .unwrap_or_default();
            let allowed = match name.as_str() {
                "script" | "function" => matches!(sub.as_str(), "kill" | "stats"),
                "shutdown" | "auth" | "hello" | "quit" | "reset" | "multi" | "discard" | "watch" | "unwatch" => true,
                _ => false,
            };
            if !allowed {
                if self.multi.is_some() {
                    self.multi_err = true;
                }
                self.reply(out, &busy);
                return Flow::Go;
            }
        }
        if self.multi.is_some() && matches!(name.as_str(), "save" | "shutdown" | "sync" | "psync") {
            self.multi_err = true;
            self.reply(out, &Reply::err("ERR Command not allowed inside a transaction"));
            return Flow::Go;
        }
        if self.multi.is_some() && !matches!(name.as_str(), "exec" | "discard" | "multi" | "watch" | "quit" | "reset") {
            return self.queue(argv, out);
        }
        let subscribed = !self.subs.is_empty() || !self.psubs.is_empty();
        if subscribed
            && !self.v3
            && !matches!(
                name.as_str(),
                "subscribe"
                    | "psubscribe"
                    | "unsubscribe"
                    | "punsubscribe"
                    | "ping"
                    | "quit"
                    | "reset"
                    | "ssubscribe"
                    | "sunsubscribe"
            )
        {
            self.reply(
                out,
                &Reply::err(format!(
                    "ERR Can't execute '{name}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
                )),
            );
            return Flow::Go;
        }
        match name.as_str() {
            "quit" => {
                self.reply(out, &Reply::Ok);
                return Flow::Close;
            }
            // a replica takes this connection over
            "ryntar.sync" if argv.len() == 3 => {
                if self.read_only {
                    self.reply(out, &Reply::err("NOPERM this user cannot replicate"));
                    return Flow::Go;
                }
                if !self.flush(out) {
                    return Flow::Close;
                }
                let addr = self.sock.peer_addr().map(|a| a.to_string()).unwrap_or_default();
                crate::replica::serve(&self.kv, &self.sock, self.id, addr, &argv[1], &argv[2]);
                return Flow::Close;
            }
            "subscribe" | "psubscribe" | "unsubscribe" | "punsubscribe" => {
                self.pubsub(&name, &argv, out);
                return Flow::Go;
            }
            "ping" if subscribed && !self.v3 => {
                let msg = argv.get(1).cloned().unwrap_or_default();
                self.reply(out, &Reply::Array(vec![Reply::str("pong"), Reply::Bulk(msg)]));
                return Flow::Go;
            }
            _ => {}
        }
        if let Some(r) = self.session_cmd(&name, &argv, out) {
            self.reply(out, &r);
            return Flow::Go;
        }
        let argv = if self.db != 0 && name == "memory" && argv.len() >= 3 {
            let mut v = argv;
            v[2] = crate::dbs::key(self.db, &v[2]);
            v
        } else {
            argv
        };
        if let Some(r) = admin(&self.kv, &argv, true) {
            self.reply(out, &r);
            return Flow::Go;
        }
        let Some(spec) = cmd::lookup(&argv[0]).filter(|s| s.flags & cmd::INTERNAL == 0) else {
            self.reply(out, &unknown_command(&argv));
            return Flow::Go;
        };
        let argv = if arity_ok(spec, argv.len()) {
            crate::dbs::map(self.db, spec, argv)
        } else {
            argv
        };
        if spec.flags & cmd::BLOCKING != 0 && arity_ok(spec, argv.len()) {
            if let Some(t) = block_timeout(&name, &argv) {
                // replies before this one go out first: the client may wait long
                if !self.flush(out) {
                    return Flow::Close;
                }
                let t0 = Instant::now();
                return match self.block(spec, argv, t, &name).map(|r| crate::dbs::unmap(&name, r)) {
                    Some(r) => {
                        count_spec(spec, &r, t0.elapsed().as_micros() as u64);
                        self.reply(out, &r);
                        Flow::Go
                    }
                    None => Flow::Close,
                };
            }
        }
        if spec.flags & cmd::WRITE != 0 && self.kv.repl.replica.load(Ordering::Relaxed) {
            self.reply(
                out,
                &Reply::err("READONLY You can't write against a read only replica."),
            );
            return Flow::Go;
        }
        let t0 = Instant::now();
        let o = self.kv.run(&argv, &self.opts(false));
        count_spec(spec, &o.reply, t0.elapsed().as_micros() as u64);
        self.seq = self.seq.max(o.seq);
        if spec.flags & cmd::WRITE != 0 {
            self.kv.blk.settle();
        }
        let r = crate::dbs::unmap(&name, o.reply);
        self.reply(out, &r);
        Flow::Go
    }

    /// A blocking command: tries, waits for a write, tries again, until it gets something or `t` ms pass
    /// (0: forever). None when the client went away meanwhile.
    fn block(&mut self, spec: &cmd::Spec, mut argv: Vec<Bytes>, t: u64, _name: &str) -> Option<Reply> {
        let deadline = (t > 0).then(|| Instant::now() + Duration::from_millis(t));
        let keys: Vec<Bytes> = spec.keys(&argv).into_iter().map(|i| argv[i].clone()).collect();
        let mut registered = false;
        let timeout_reply = Reply::NilArray;
        let nokey = _name == "xreadgroup";
        let done = |s: &mut Session, reg: bool| {
            if reg {
                if nokey {
                    s.kv.blk.add_nokey(&keys, -1);
                }
                s.kv.blk.unregister(&keys, s.id);
            }
        };
        loop {
            let gen = self.kv.blk.generation();
            let o = self.kv.run(&argv, &self.opts(true));
            if registered {
                self.kv.blk.tried(self.id, gen);
            }
            // (a key that changed type while the client waited does not wake it: Redis serves only the
            // keys of the type it waits for)
            let wrong = registered && o.reply.is_wrongtype() && self.source_changed_type(&keys, _name);
            if !o.would_block && !wrong {
                done(self, registered);
                self.seq = self.seq.max(o.seq);
                return Some(o.reply);
            }
            if let Some(r) = o.retry_as {
                argv = r;
            }
            if !registered {
                self.kv.blk.register(&keys, self.id);
                if nokey {
                    self.kv.blk.add_nokey(&keys, 1);
                }
                self.kv.blk.tried(self.id, gen);
                registered = true;
            }
            let left = match deadline {
                Some(d) => {
                    let now = Instant::now();
                    if now >= d {
                        done(self, registered);
                        return Some(timeout_reply);
                    }
                    d - now
                }
                None => Duration::from_millis(100),
            };
            if let Some(err) = self.kv.blk.take_unblock(self.id) {
                done(self, registered);
                return Some(if err {
                    Reply::err("UNBLOCKED client unblocked via CLIENT UNBLOCK")
                } else {
                    timeout_reply
                });
            }
            if self.kv.stop.load(Ordering::Relaxed) || self.gone() {
                done(self, registered);
                return if self.kv.stop.load(Ordering::Relaxed) {
                    Some(timeout_reply)
                } else {
                    None
                };
            }
            self.kv.blk.wait(gen, left.min(Duration::from_millis(100)));
        }
    }

    /// Whether a key a blocked client takes from holds another type now (not the destination of BLMOVE).
    fn source_changed_type(&self, keys: &[Bytes], name: &str) -> bool {
        let (src, want): (&[Bytes], &[u8]) = match name {
            "blmove" | "brpoplpush" => (&keys[..1.min(keys.len())], b"list"),
            "blpop" | "brpop" | "blmpop" => (keys, b"list"),
            "bzpopmin" | "bzpopmax" | "bzmpop" => (keys, b"zset"),
            // (XREADGROUP gets the error: its group is gone with the stream)
            "xread" => (keys, b"stream"),
            _ => return false,
        };
        src.iter()
            .any(|k| match self.kv.call(vec![b"TYPE".to_vec(), k.clone()]) {
                Reply::Simple(t) => t.as_bytes() != want && t != "none",
                _ => false,
            })
    }

    /// The client closed the connection (checked while it waits).
    fn gone(&self) -> bool {
        if self.conn.is_dead() {
            return true;
        }
        if self.sock.set_nonblocking(true).is_err() {
            return true;
        }
        let mut b = [0u8; 1];
        let r = self.sock.peek(&mut b);
        let _ = self.sock.set_nonblocking(false);
        match r {
            Ok(0) => true,
            Ok(_) => false,
            Err(e) => e.kind() != ErrorKind::WouldBlock,
        }
    }

    fn queue(&mut self, argv: Vec<Bytes>, out: &mut Vec<u8>) -> Flow {
        let known = cmd::lookup(&argv[0]).filter(|s| s.flags & cmd::INTERNAL == 0);
        let err = match known {
            Some(spec) if !arity_ok(spec, argv.len()) => Some(cmd::wrong_args(spec.name)),
            Some(_) => None,
            None if is_other_command(&argv[0]) => None,
            None => Some(unknown_command(&argv)),
        };
        match err {
            Some(e) => {
                self.multi_err = true;
                self.reply(out, &e);
            }
            None => {
                if let Some(q) = self.multi.as_mut() {
                    q.push(argv);
                }
                self.reply(out, &Reply::Simple("QUEUED".into()));
            }
        }
        Flow::Go
    }

    fn exec(&mut self, out: &mut Vec<u8>) -> Reply {
        let Some(q) = self.multi.take() else {
            return Reply::err("ERR EXEC without MULTI");
        };
        let watch = std::mem::take(&mut self.watch);
        if std::mem::take(&mut self.multi_err) {
            return Reply::err("EXECABORT Transaction discarded because of previous errors.");
        }
        let mut replies = Vec::with_capacity(q.len());
        let mut i = 0;
        let mut first = true;
        while i < q.len() {
            // a run of data commands goes under every lock at once
            let j = (i..q.len())
                .find(|&j| cmd::lookup(&q[j][0]).is_none())
                .unwrap_or(q.len());
            if j > i || first {
                let (w, e): (&[(Bytes, u64)], Option<u64>) = if first { (&watch, None) } else { (&[], None) };
                let run: Vec<Vec<Bytes>> = q[i..j]
                    .iter()
                    .map(|a| match cmd::lookup(&a[0]).filter(|s| arity_ok(s, a.len())) {
                        Some(s) => crate::dbs::map(self.db, s, a.clone()),
                        None => a.clone(),
                    })
                    .collect();
                let (r, seq) = self.kv.run_multi(&run, w, e, &self.opts(false));
                self.seq = self.seq.max(seq);
                match r {
                    Some(r) => replies.extend(
                        r.into_iter()
                            .zip(&q[i..j])
                            .map(|(r, a)| crate::dbs::unmap(&String::from_utf8_lossy(&a[0]).to_ascii_lowercase(), r)),
                    ),
                    None => return Reply::NilArray,
                }
                first = false;
            }
            if j < q.len() {
                let argv = q[j].clone();
                let name = String::from_utf8_lossy(&argv[0]).to_ascii_lowercase();
                let r = match self.session_cmd(&name, &argv, out) {
                    Some(r) => r,
                    None => admin(&self.kv, &argv, true).unwrap_or_else(|| unknown_command(&argv)),
                };
                replies.push(r);
            }
            i = j + 1;
        }
        Reply::Array(replies)
    }

    fn pubsub(&mut self, name: &str, argv: &[Bytes], out: &mut Vec<u8>) {
        let pattern = name.starts_with('p');
        let unsub = name.contains("unsub");
        let kind = name.to_string();
        let mut targets: Vec<Bytes> = argv[1..].to_vec();
        if !unsub && targets.is_empty() {
            self.reply(out, &cmd::wrong_args(name));
            return;
        }
        if unsub && targets.is_empty() {
            targets = if pattern {
                self.psubs.iter().cloned().collect()
            } else {
                self.subs.iter().cloned().collect()
            };
            if targets.is_empty() {
                let n = (self.subs.len() + self.psubs.len()) as i64;
                self.push(out, vec![Reply::str(&kind), Reply::Nil, Reply::Int(n)]);
                return;
            }
        }
        for t in targets {
            if unsub {
                if pattern {
                    self.psubs.remove(&t);
                    self.kv.ps.punsubscribe(&t, self.id);
                } else {
                    self.subs.remove(&t);
                    self.kv.ps.unsubscribe(&t, self.id);
                }
            } else if pattern {
                self.psubs.insert(t.clone());
            } else {
                self.subs.insert(t.clone());
            }
            let n = (self.subs.len() + self.psubs.len()) as i64;
            self.push(out, vec![Reply::str(&kind), Reply::Bulk(t.clone()), Reply::Int(n)]);
            if !unsub {
                // the confirmation goes out before any message of the channel can
                self.flush(out);
                if pattern {
                    self.kv.ps.psubscribe(&t, &self.conn);
                } else {
                    self.kv.ps.subscribe(&t, &self.conn);
                }
            }
        }
    }

    fn push(&self, out: &mut Vec<u8>, items: Vec<Reply>) {
        resp::write(out, &Reply::Push(items), self.v3);
    }

    fn try_auth(&mut self, user: &str, pass: &str) -> bool {
        let Some(f) = self.kv.cfg.auth.clone() else { return true };
        let r = if user == "default" {
            f("default", pass).or_else(|| f("elastic", pass))
        } else {
            f(user, pass)
        };
        match r {
            Some(can_write) => {
                self.authed = true;
                self.read_only = !can_write;
                true
            }
            None => false,
        }
    }

    /// Commands about this connection; None when `name` is not one of them.
    fn session_cmd(&mut self, name: &str, a: &[Bytes], out: &mut Vec<u8>) -> Option<Reply> {
        let s = |x: &[u8]| String::from_utf8_lossy(x).to_string();
        Some(match name {
            "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "fcall" | "fcall_ro" => {
                let r = self.kv.script(a, &self.opts(false));
                self.seq = self.seq.max(r.seq);
                r.reply
            }
            "script" => self.kv.script_cmd(a),
            "function" => {
                let sub = a.get(1).map(|x| s(x).to_ascii_lowercase()).unwrap_or_default();
                if self.read_only && matches!(sub.as_str(), "load" | "delete" | "flush" | "restore") {
                    Reply::err("NOPERM User has no permissions to run the 'function' command")
                } else {
                    let (r, seq) = self.kv.function_cmd(a);
                    self.seq = self.seq.max(seq);
                    r
                }
            }
            "auth" => match a.len() {
                2 | 3 => {
                    if self.kv.cfg.auth.is_none() {
                        Reply::err("ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?")
                    } else {
                        let (u, p) = if a.len() == 2 {
                            ("default".to_string(), s(&a[1]))
                        } else {
                            (s(&a[1]), s(&a[2]))
                        };
                        if self.try_auth(&u, &p) {
                            Reply::Ok
                        } else {
                            Reply::err("WRONGPASS invalid username-password pair or user is disabled.")
                        }
                    }
                }
                _ => cmd::syntax(),
            },
            "hello" => return Some(self.hello(a)),
            "select" => match a.len() {
                2 => match crate::dbs::index(&a[1]) {
                    Ok(n) => {
                        self.db = n;
                        if n != 0 {
                            crate::dbs::mark_used();
                        }
                        if let Some(c) = self
                            .kv
                            .clients
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .get_mut(&self.id)
                        {
                            c.db = n;
                        }
                        Reply::Ok
                    }
                    Err(e) => e,
                },
                _ => cmd::wrong_args("select"),
            },
            "reset" => {
                self.multi = None;
                self.multi_err = false;
                self.watch.clear();
                for c in std::mem::take(&mut self.subs) {
                    self.kv.ps.unsubscribe(&c, self.id);
                }
                for p in std::mem::take(&mut self.psubs) {
                    self.kv.ps.punsubscribe(&p, self.id);
                }
                self.v3 = false;
                self.conn.v3.store(false, Ordering::Relaxed);
                self.authed = self.kv.cfg.auth.is_none();
                self.db = 0;
                if let Some(c) = self
                    .kv
                    .clients
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get_mut(&self.id)
                {
                    c.db = 0;
                }
                Reply::Simple("RESET".into())
            }
            "multi" => {
                if self.multi.is_some() {
                    Reply::err("ERR MULTI calls can not be nested")
                } else {
                    self.multi = Some(Vec::new());
                    Reply::Ok
                }
            }
            "exec" => {
                let r = self.exec(out);
                self.kv.blk.settle();
                r
            }
            "discard" => {
                if self.multi.take().is_none() {
                    Reply::err("ERR DISCARD without MULTI")
                } else {
                    self.multi_err = false;
                    self.watch.clear();
                    Reply::Ok
                }
            }
            "watch" => {
                if self.multi.is_some() {
                    Reply::err("ERR WATCH inside MULTI is not allowed")
                } else if a.len() < 2 {
                    cmd::wrong_args("watch")
                } else {
                    for k in &a[1..] {
                        let k = &crate::dbs::key(self.db, k);
                        if !self.watch.iter().any(|(w, _)| w == k) {
                            let v = self.kv.version(k);
                            self.watch.push((k.clone(), v));
                        }
                    }
                    // (a FLUSHALL touches only the watched keys it removes, as in Redis 7: the versions show it)
                    Reply::Ok
                }
            }
            "unwatch" => {
                self.watch.clear();
                Reply::Ok
            }
            "client" => self.client(a),
            "monitor" | "sync" | "psync" | "replicaof" | "slaveof" => {
                Reply::err(format!("ERR '{name}' is not supported by this server"))
            }
            _ => return None,
        })
    }

    fn hello(&mut self, a: &[Bytes]) -> Reply {
        let mut proto = if self.v3 { 3 } else { 2 };
        let mut i = 1;
        if a.len() > 1 {
            match crate::num::parse_i64(&a[1]) {
                Some(p) if p == 2 || p == 3 => proto = p,
                Some(_) => return Reply::err("NOPROTO unsupported protocol version"),
                None => return Reply::err("ERR Protocol version is not an integer or out of range"),
            }
            i = 2;
        }
        let mut setname = None;
        while i < a.len() {
            if eq(&a[i], "auth") && i + 2 < a.len() {
                let (u, p) = (
                    String::from_utf8_lossy(&a[i + 1]).to_string(),
                    String::from_utf8_lossy(&a[i + 2]).to_string(),
                );
                if self.kv.cfg.auth.is_some() && !self.try_auth(&u, &p) {
                    return Reply::err("WRONGPASS invalid username-password pair or user is disabled.");
                }
                i += 3;
            } else if eq(&a[i], "setname") && i + 1 < a.len() {
                setname = Some(String::from_utf8_lossy(&a[i + 1]).to_string());
                i += 2;
            } else {
                return Reply::err(format!(
                    "ERR Syntax error in HELLO option '{}'",
                    String::from_utf8_lossy(&a[i])
                ));
            }
        }
        if !self.authed {
            return Reply::err("NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time");
        }
        self.v3 = proto == 3;
        self.conn.v3.store(self.v3, Ordering::Relaxed);
        if let Some(info) = self
            .kv
            .clients
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&self.id)
        {
            info.proto = proto as u8;
            if let Some(n) = setname {
                info.name = n;
            }
        }
        let s = |x: &str| Reply::str(x);
        Reply::Map(vec![
            (s("server"), s("redis")),
            (s("version"), s(REDIS_VERSION)),
            (s("proto"), Reply::Int(proto)),
            (s("id"), Reply::Int(self.id as i64)),
            (s("mode"), s("standalone")),
            (
                s("role"),
                s(if self.kv.repl.replica.load(Ordering::Relaxed) {
                    "replica"
                } else {
                    "master"
                }),
            ),
            (s("modules"), Reply::Array(vec![])),
        ])
    }

    fn client(&mut self, a: &[Bytes]) -> Reply {
        if a.len() < 2 {
            return cmd::wrong_args("client");
        }
        let sub = String::from_utf8_lossy(&a[1]).to_ascii_lowercase();
        let mut clients = self.kv.clients.lock().unwrap_or_else(|p| p.into_inner());
        let me = self.id;
        let line = |id: u64, c: &ClientInfo| {
            format!(
                "id={id} addr={} laddr=- fd=0 name={} age={} idle=0 flags=N db={} sub=0 psub=0 ssub=0 multi=-1 watch=0 qbuf=0 qbuf-free=0 argv-mem=0 multi-mem=0 rbs=0 rbp=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd={} user=default redir=-1 resp={} lib-name={} lib-ver={}",
                c.addr,
                c.name,
                crate::aof::now_secs().saturating_sub(c.created),
                c.db,
                c.last_cmd.lock().unwrap_or_else(|p| p.into_inner()),
                c.proto,
                c.lib_name,
                c.lib_ver
            )
        };
        match sub.as_str() {
            "id" => Reply::Int(me as i64),
            "setname" if a.len() == 3 => {
                let n = String::from_utf8_lossy(&a[2]).to_string();
                if n.bytes().any(|c| c <= b' ' || c > b'~') {
                    return Reply::err("ERR Client names cannot contain spaces, newlines or special characters.");
                }
                if let Some(c) = clients.get_mut(&me) {
                    c.name = n;
                }
                Reply::Ok
            }
            "getname" => match clients.get(&me).map(|c| c.name.clone()) {
                Some(n) if !n.is_empty() => Reply::Bulk(n.into_bytes()),
                _ => Reply::Nil,
            },
            "setinfo" if a.len() == 4 => {
                let v = String::from_utf8_lossy(&a[3]).to_string();
                let Some(c) = clients.get_mut(&me) else {
                    return Reply::Ok;
                };
                if eq(&a[2], "lib-name") {
                    c.lib_name = v;
                } else if eq(&a[2], "lib-ver") {
                    c.lib_ver = v;
                } else {
                    return Reply::err(format!("ERR Unrecognized option '{}'", String::from_utf8_lossy(&a[2])));
                }
                Reply::Ok
            }
            "list" => {
                let mut s = String::new();
                for (id, c) in clients.iter() {
                    s.push_str(&line(*id, c));
                    s.push('\n');
                }
                Reply::Verbatim(s)
            }
            "info" => Reply::Verbatim(clients.get(&me).map(|c| line(me, c) + "\n").unwrap_or_default()),
            "no-evict" | "no-touch" if a.len() == 3 => Reply::Ok,
            "help" => Reply::Array(
                [
                    "CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                    "GETNAME",
                    "ID",
                    "INFO",
                    "LIST",
                    "SETNAME <name>",
                    "SETINFO <option> <value>",
                    "HELP",
                ]
                .iter()
                .map(|s| Reply::Simple(s.to_string()))
                .collect(),
            ),
            "unblock" if a.len() == 3 || a.len() == 4 => {
                let mode = a.get(3).map(|m| String::from_utf8_lossy(m).to_ascii_lowercase());
                let error = match mode.as_deref() {
                    None | Some("timeout") => false,
                    Some("error") => true,
                    Some(_) => return Reply::err("ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR"),
                };
                match crate::num::parse_i64(&a[2]) {
                    Some(id) if id >= 0 => Reply::Int(self.kv.blk.unblock(id as u64, error) as i64),
                    _ => Reply::err("ERR value is not an integer or out of range"),
                }
            }
            "reply" if a.len() == 3 => match String::from_utf8_lossy(&a[2]).to_ascii_lowercase().as_str() {
                "on" => {
                    self.reply_off.set(false);
                    self.reply_skip.set(0);
                    Reply::Ok
                }
                "off" => {
                    self.reply_off.set(true);
                    Reply::Ok
                }
                "skip" => {
                    // (this reply and the next one)
                    if !self.reply_off.get() {
                        self.reply_skip.set(2);
                    }
                    Reply::Ok
                }
                _ => cmd::syntax(),
            },
            "kill" | "pause" | "unpause" | "tracking" | "caching" | "trackinginfo" | "getredir" => Reply::err(format!(
                "ERR CLIENT {} is not supported by this server",
                sub.to_ascii_uppercase()
            )),
            _ => Reply::err(format!(
                "ERR unknown subcommand or wrong number of arguments for '{}'. Try CLIENT HELP.",
                String::from_utf8_lossy(&a[1])
            )),
        }
    }
}

/// The wait of a blocking command in ms (0: forever); None when it will not block (XREAD without BLOCK) or its
/// timeout is wrong (the command itself then answers with the error).
fn block_timeout(name: &str, a: &[Bytes]) -> Option<u64> {
    let secs = |b: &[u8]| crate::cmd::list::timeout(b).ok().map(|t| (t * 1000.0) as u64);
    match name {
        "blpop" | "brpop" => secs(&a[a.len() - 1]),
        "blmove" => secs(&a[5]),
        "brpoplpush" => secs(&a[3]),
        "bzpopmin" | "bzpopmax" => secs(&a[a.len() - 1]),
        "bzmpop" | "blmpop" => secs(&a[1]),
        "xread" | "xreadgroup" => {
            let p = a.iter().position(|x| eq(x, "streams")).unwrap_or(a.len());
            let b = a[..p].iter().position(|x| eq(x, "block"))?;
            let ms = crate::num::parse_i64(a.get(b + 1)?)?;
            (ms >= 0).then_some(ms as u64)
        }
        _ => None,
    }
}

/// Whether `name` is a command handled outside the command table (queued in `MULTI` as it is).
fn is_other_command(name: &[u8]) -> bool {
    let n = String::from_utf8_lossy(name).to_ascii_lowercase();
    matches!(
        n.as_str(),
        "ping"
            | "echo"
            | "info"
            | "config"
            | "command"
            | "time"
            | "publish"
            | "pubsub"
            | "lastsave"
            | "save"
            | "bgsave"
            | "bgrewriteaof"
            | "wait"
            | "client"
            | "select"
            | "eval"
            | "evalsha"
            | "eval_ro"
            | "evalsha_ro"
            | "fcall"
            | "fcall_ro"
            | "script"
            | "function"
            | "slowlog"
            | "memory"
            | "lolwut"
            | "dbsize_"
    )
}

fn human(b: usize) -> String {
    let (v, u) = if b >= 1 << 30 {
        (b as f64 / (1u64 << 30) as f64, "G")
    } else if b >= 1 << 20 {
        (b as f64 / (1u64 << 20) as f64, "M")
    } else if b >= 1 << 10 {
        (b as f64 / 1024.0, "K")
    } else {
        return format!("{b}B");
    };
    format!("{v:.2}{u}")
}

/// A size in `CONFIG SET` form: `100mb`, `1gb`, `512`.
fn parse_size(s: &str) -> Option<usize> {
    let l = s.to_ascii_lowercase();
    let (n, m) = if let Some(x) = l.strip_suffix("gb") {
        (x, 1usize << 30)
    } else if let Some(x) = l.strip_suffix("mb") {
        (x, 1 << 20)
    } else if let Some(x) = l.strip_suffix("kb") {
        (x, 1 << 10)
    } else if let Some(x) = l.strip_suffix('g') {
        (x, 1_000_000_000)
    } else if let Some(x) = l.strip_suffix('m') {
        (x, 1_000_000)
    } else if let Some(x) = l.strip_suffix('k') {
        (x, 1000)
    } else if let Some(x) = l.strip_suffix('b') {
        (x, 1)
    } else {
        (l.as_str(), 1)
    };
    n.parse::<usize>().ok()?.checked_mul(m)
}

/// Error replies by their code (`INFO errorstats`).
static ERRORS: std::sync::Mutex<BTreeMap<String, u64>> = std::sync::Mutex::new(BTreeMap::new());

fn count_spec(spec: &cmd::Spec, r: &Reply, us: u64) {
    let c = &spec.counts;
    c.calls.fetch_add(1, Ordering::Relaxed);
    c.usec.fetch_add(us, Ordering::Relaxed);
    if matches!(r, Reply::Err(_)) {
        c.failed.fetch_add(1, Ordering::Relaxed);
    }
}

fn count_error(e: &str) {
    let code = e.split(' ').next().unwrap_or("ERR");
    let code: String = code.chars().take(128).collect();
    *ERRORS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .entry(code)
        .or_default() += 1;
}

/// Seconds of CPU of this process and of its children, user and system (`/proc/self/stat`; 0 elsewhere).
fn cpu() -> [f64; 4] {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    // (fields after the name in parentheses: utime stime cutime cstime are the 12th to the 15th of them)
    let rest = stat.rsplit_once(')').map(|(_, r)| r).unwrap_or("");
    let f: Vec<f64> = rest.split_whitespace().map(|x| x.parse().unwrap_or(0.0)).collect();
    let t = |i: usize| f.get(i).copied().unwrap_or(0.0) / 100.0;
    [t(11), t(12), t(13), t(14)]
}

/// `INFO [section ...]`: none or `default` for the usual sections, `all`/`everything` for every one.
fn info(kv: &Kv, want: &[String]) -> String {
    let lua = if want.is_empty()
        || want
            .iter()
            .any(|w| matches!(w.as_str(), "memory" | "all" | "everything" | "default"))
    {
        kv.lua_stats()
    } else {
        (0, 0, 0, 0, 0)
    };
    let replica = kv.repl.replica.load(Ordering::Relaxed);
    let replicas = kv.repl.replicas();
    let primary = kv.repl.primary.lock().unwrap_or_else(|p| p.into_inner()).clone();
    let up = kv.start.elapsed().as_secs();
    let used = kv.db.used.load(Ordering::Relaxed);
    let st = &kv.stats;
    let ld = |a: &std::sync::atomic::AtomicU64| a.load(Ordering::Relaxed);
    let clients = kv.clients.lock().map(|c| c.len()).unwrap_or(0);
    let (keys, expires) = (kv.db.len(), kv.db.volatile());
    let aof = kv.aof.as_ref();
    // (copied first: a guard taken inside the vec! below would live to its end)
    let errors: Vec<(String, u64)> = ERRORS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .map(|(k, n)| (k.clone(), *n))
        .collect();
    let mut commands: BTreeMap<String, [u64; 4]> = BTreeMap::new();
    for s in cmd::all() {
        let c = &s.counts;
        let n = c.calls.load(Ordering::Relaxed);
        if n > 0 {
            let e = commands.entry(s.name.to_string()).or_default();
            e[0] += n;
            e[1] += c.usec.load(Ordering::Relaxed);
            e[3] += c.failed.load(Ordering::Relaxed);
        }
    }
    let sections: Vec<(&str, Vec<(String, String)>)> = vec![
        (
            "Server",
            vec![
                ("redis_version".into(), REDIS_VERSION.into()),
                ("ryntar_version".into(), env!("CARGO_PKG_VERSION").into()),
                ("redis_mode".into(), "standalone".into()),
                (
                    "os".into(),
                    format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
                ),
                ("arch_bits".into(), "64".into()),
                ("process_id".into(), std::process::id().to_string()),
                ("tcp_port".into(), kv.port.load(Ordering::Relaxed).to_string()),
                ("uptime_in_seconds".into(), up.to_string()),
                ("uptime_in_days".into(), (up / 86400).to_string()),
            ],
        ),
        (
            "Clients",
            vec![
                ("connected_clients".into(), clients.to_string()),
                ("maxclients".into(), kv.cfg.maxclients.to_string()),
                (
                    "blocked_clients".into(),
                    kv.blk.count.load(Ordering::Relaxed).to_string(),
                ),
                ("total_blocking_keys".into(), kv.blk.key_counts().0.to_string()),
                ("total_blocking_keys_on_nokey".into(), kv.blk.key_counts().1.to_string()),
            ],
        ),
        (
            "Memory",
            vec![
                ("used_memory".into(), used.to_string()),
                ("used_memory_human".into(), human(used)),
                ("maxmemory".into(), kv.maxmemory().to_string()),
                ("maxmemory_human".into(), human(kv.maxmemory())),
                ("maxmemory_policy".into(), kv.policy().name().into()),
                ("used_memory_lua".into(), lua.0.to_string()),
                ("used_memory_vm_eval".into(), lua.0.to_string()),
                ("used_memory_scripts_eval".into(), lua.1.to_string()),
                ("number_of_cached_scripts".into(), lua.2.to_string()),
                ("number_of_functions".into(), lua.3.to_string()),
                ("number_of_libraries".into(), lua.4.to_string()),
                ("used_memory_vm_functions".into(), lua.0.to_string()),
            ],
        ),
        (
            "Persistence",
            vec![
                ("loading".into(), "0".into()),
                ("rdb_changes_since_last_save".into(), ld(&st.dirty).to_string()),
                ("rdb_bgsave_in_progress".into(), "0".into()),
                (
                    "rdb_last_save_time".into(),
                    aof.map(|a| a.last_save.load(Ordering::Relaxed))
                        .unwrap_or(0)
                        .to_string(),
                ),
                ("aof_enabled".into(), (aof.is_some() as u8).to_string()),
                (
                    "aof_rewrite_in_progress".into(),
                    aof.map(|a| a.rewriting.load(Ordering::Relaxed) as u8)
                        .unwrap_or(0)
                        .to_string(),
                ),
                (
                    "aof_last_write_status".into(),
                    if aof.is_some_and(|a| a.failed.load(Ordering::Relaxed)) {
                        "err".into()
                    } else {
                        "ok".into()
                    },
                ),
                (
                    "aof_current_size".into(),
                    aof.map(|a| a.journal_size()).unwrap_or(0).to_string(),
                ),
            ],
        ),
        (
            "Stats",
            vec![
                ("total_connections_received".into(), ld(&st.connections).to_string()),
                ("total_commands_processed".into(), ld(&st.commands).to_string()),
                (
                    "total_error_replies".into(),
                    errors.iter().map(|(_, n)| n).sum::<u64>().to_string(),
                ),
                ("rejected_connections".into(), "0".into()),
                ("expired_keys".into(), ld(&st.expired).to_string()),
                ("evicted_keys".into(), ld(&st.evicted).to_string()),
                ("keyspace_hits".into(), ld(&st.hits).to_string()),
                ("keyspace_misses".into(), ld(&st.misses).to_string()),
                ("pubsub_channels".into(), kv.ps.channel_count().to_string()),
                ("pubsub_patterns".into(), kv.ps.numpat().to_string()),
            ],
        ),
        (
            "Replication",
            vec![
                ("role".into(), if replica { "slave" } else { "master" }.into()),
                ("connected_slaves".into(), replicas.len().to_string()),
                ("master_replid".into(), kv.repl.id()),
                ("master_repl_offset".into(), kv.repl.end().to_string()),
            ]
            .into_iter()
            .chain(primary.iter().flat_map(|p| {
                let (h, port) = p.rsplit_once(':').unwrap_or((p.as_str(), ""));
                [
                    ("master_host".to_string(), h.to_string()),
                    ("master_port".to_string(), port.to_string()),
                    (
                        "master_link_status".to_string(),
                        if kv.repl.linked.load(Ordering::Relaxed) {
                            "up"
                        } else {
                            "down"
                        }
                        .to_string(),
                    ),
                ]
            }))
            .chain(replicas.iter().enumerate().map(|(i, (a, o))| {
                let (h, port) = a.rsplit_once(':').unwrap_or((a.as_str(), ""));
                (
                    format!("slave{i}"),
                    format!("ip={h},port={port},state=online,offset={o},lag=0"),
                )
            }))
            .collect(),
        ),
        ("CPU", {
            let [u, s, cu, cs] = cpu();
            vec![
                ("used_cpu_sys".into(), format!("{s:.6}")),
                ("used_cpu_user".into(), format!("{u:.6}")),
                ("used_cpu_sys_children".into(), format!("{cs:.6}")),
                ("used_cpu_user_children".into(), format!("{cu:.6}")),
            ]
        }),
        (
            "Commandstats",
            commands
                .iter()
                .map(|(k, [n, us, rej, fail])| {
                    let per = if *n > 0 { *us as f64 / *n as f64 } else { 0.0 };
                    (
                        format!("cmdstat_{k}"),
                        format!("calls={n},usec={us},usec_per_call={per:.2},rejected_calls={rej},failed_calls={fail}"),
                    )
                })
                .collect(),
        ),
        (
            "Errorstats",
            errors
                .iter()
                .map(|(k, n)| (format!("errorstat_{k}"), format!("count={n}")))
                .collect(),
        ),
        ("Keyspace", {
            let _ = (keys, expires);
            crate::dbs::counts(kv)
                .into_iter()
                .map(|(d, k, e)| (format!("db{d}"), format!("keys={k},expires={e},avg_ttl=0")))
                .collect()
        }),
    ];
    let default = want.is_empty() || want.iter().any(|w| w == "default");
    let all = want.iter().any(|w| w == "all" || w == "everything");
    let mut s = String::new();
    for (name, kvs) in sections {
        let lname = name.to_ascii_lowercase();
        let extra = name == "Errorstats" || name == "Commandstats";
        if !(all || (default && !extra) || want.contains(&lname)) {
            continue;
        }
        if !s.is_empty() {
            s.push_str("\r\n");
        }
        s.push_str(&format!("# {name}\r\n"));
        for (k, v) in kvs {
            s.push_str(&format!("{k}:{v}\r\n"));
        }
    }
    s
}

const CONFIGS: [&str; 10] = [
    "maxmemory",
    "maxmemory-policy",
    "notify-keyspace-events",
    "appendonly",
    "appendfsync",
    "save",
    "databases",
    "maxclients",
    "timeout",
    "maxmemory-samples",
];

/// `busy-reply-threshold`: how long a script runs before other clients get BUSY (milliseconds).
fn busy_threshold() -> i64 {
    KEPT.lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .find(|(k, _)| *k == "busy-reply-threshold")
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(5000)
}

/// Settings accepted and kept, without effect here (the Redis test suite and client libraries set them).
static KEPT: std::sync::Mutex<Vec<(&'static str, String)>> = std::sync::Mutex::new(Vec::new());
const KEPT_DEFAULTS: [(&str, &str); 15] = [
    ("hll-sparse-max-bytes", "3000"),
    ("min-replicas-to-write", "0"),
    ("min-replicas-max-lag", "10"),
    ("list-compress-depth", "0"),
    ("proto-max-bulk-len", "536870912"),
    ("client-query-buffer-limit", "1073741824"),
    ("sanitize-dump-payload", "no"),
    ("lazyfree-lazy-server-del", "no"),
    ("lazyfree-lazy-user-del", "no"),
    ("lazyfree-lazy-expire", "no"),
    ("lazyfree-lazy-eviction", "no"),
    ("rdb-key-save-delay", "0"),
    ("propagation-error-behavior", "ignore"),
    ("hz", "10"),
    ("busy-reply-threshold", "5000"),
];
/// Old names of settings, and the names they stand for.
const ALIASES: [(&str, &str); 6] = [
    ("hash-max-ziplist-entries", "hash-max-listpack-entries"),
    ("hash-max-ziplist-value", "hash-max-listpack-value"),
    ("zset-max-ziplist-entries", "zset-max-listpack-entries"),
    ("zset-max-ziplist-value", "zset-max-listpack-value"),
    ("list-max-ziplist-size", "list-max-listpack-size"),
    ("lua-time-limit", "busy-reply-threshold"),
];

fn kept(name: &str) -> Option<String> {
    let k = KEPT.lock().unwrap_or_else(|p| p.into_inner());
    k.iter().find(|(n, _)| *n == name).map(|(_, v)| v.clone()).or_else(|| {
        KEPT_DEFAULTS
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v.to_string())
    })
}

fn keep(name: &str, v: &str) -> bool {
    let Some((n, _)) = KEPT_DEFAULTS.iter().find(|(n, _)| *n == name) else {
        return false;
    };
    if *n == "hll-sparse-max-bytes" {
        match v.parse::<usize>() {
            Ok(m) => crate::cmd::hll::SPARSE_MAX.store(m, Ordering::Relaxed),
            Err(_) => return false,
        }
    }
    if *n == "min-replicas-to-write" {
        match v.parse::<usize>() {
            Ok(m) => crate::MIN_TO_WRITE.store(m, Ordering::Relaxed),
            Err(_) => return false,
        }
    }
    let mut k = KEPT.lock().unwrap_or_else(|p| p.into_inner());
    k.retain(|(x, _)| x != n);
    k.push((n, v.to_string()));
    true
}

/// Every name `CONFIG GET` knows.
fn config_names() -> Vec<&'static str> {
    let mut v: Vec<&'static str> = CONFIGS.to_vec();
    v.extend(crate::types::limits::NAMES);
    v.extend([
        "list-max-listpack-size",
        "stream-node-max-entries",
        "stream-node-max-bytes",
    ]);
    v.extend(KEPT_DEFAULTS.iter().map(|(n, _)| *n));
    v.extend(ALIASES.iter().map(|(a, _)| *a));
    v
}

fn config_get(kv: &Kv, p: &str) -> String {
    let p = ALIASES.iter().find(|(a, _)| *a == p).map_or(p, |(_, n)| n);
    if let Some(v) = kept(p) {
        return v;
    }
    match p {
        "maxmemory" => kv.maxmemory().to_string(),
        "maxmemory-policy" => kv.policy().name().into(),
        "notify-keyspace-events" => note::format(kv.notify_flags()),
        "appendonly" => if kv.aof.is_some() { "yes" } else { "no" }.into(),
        "appendfsync" => kv.aof.as_ref().map(|a| a.fsync().name()).unwrap_or("everysec").into(),
        "save" => String::new(),
        "databases" => crate::dbs::COUNT.to_string(),
        "maxclients" => kv.cfg.maxclients.to_string(),
        "timeout" => "0".into(),
        "maxmemory-samples" => "5".into(),
        "list-max-listpack-size" => crate::types::limits::LIST_SIZE.load(Ordering::Relaxed).to_string(),
        "stream-node-max-entries" => crate::stream::NODE_MAX_ENTRIES.load(Ordering::Relaxed).to_string(),
        "stream-node-max-bytes" => crate::stream::NODE_MAX_BYTES.load(Ordering::Relaxed).to_string(),
        k => crate::types::limits::by_name(k)
            .map(|a| a.load(Ordering::Relaxed).to_string())
            .unwrap_or_default(),
    }
}

fn command_entry(s: &cmd::Spec) -> Reply {
    let mut flags = Vec::new();
    if s.write() {
        flags.push(Reply::Simple("write".into()));
    }
    if s.flags & cmd::READONLY != 0 {
        flags.push(Reply::Simple("readonly".into()));
    }
    if s.flags & cmd::DENYOOM != 0 {
        flags.push(Reply::Simple("denyoom".into()));
    }
    if s.flags & cmd::BLOCKING != 0 {
        flags.push(Reply::Simple("blocking".into()));
    }
    Reply::Array(vec![
        Reply::str(s.name),
        Reply::Int(s.arity as i64),
        Reply::Set(flags),
        Reply::Int(s.first as i64),
        Reply::Int(s.last as i64),
        Reply::Int(s.step as i64),
        Reply::Set(vec![]),
        Reply::Set(vec![]),
        Reply::Array(vec![]),
        Reply::Array(vec![]),
    ])
}

/// Commands about the server; None when `argv` is not one of them.
pub fn admin(kv: &Arc<Kv>, a: &[Bytes], _client: bool) -> Option<Reply> {
    let name = String::from_utf8_lossy(&a[0]).to_ascii_lowercase();
    let s = |x: &[u8]| String::from_utf8_lossy(x).to_string();
    Some(match name.as_str() {
        "ping" => match a.len() {
            1 => Reply::Simple("PONG".into()),
            2 => Reply::Bulk(a[1].clone()),
            _ => cmd::wrong_args("ping"),
        },
        "echo" => match a.len() {
            2 => Reply::Bulk(a[1].clone()),
            _ => cmd::wrong_args("echo"),
        },
        "time" => {
            let us = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_micros())
                .unwrap_or(0);
            Reply::Array(vec![
                Reply::str(&(us / 1_000_000).to_string()),
                Reply::str(&(us % 1_000_000).to_string()),
            ])
        }
        "info" => {
            let want: Vec<String> = a[1..]
                .iter()
                .map(|x| String::from_utf8_lossy(x).to_ascii_lowercase())
                .collect();
            Reply::Verbatim(info(kv, &want))
        }
        "publish" => match a.len() {
            3 => Reply::Int(kv.ps.publish(&a[1], &a[2])),
            _ => cmd::wrong_args("publish"),
        },
        "pubsub" => {
            let sub = a.get(1).map(|x| s(x).to_ascii_lowercase()).unwrap_or_default();
            match sub.as_str() {
                "channels" => Reply::bulks(kv.ps.channels(a.get(2).map(|x| x.as_slice()))),
                "numsub" => Reply::Map(
                    a[2..]
                        .iter()
                        .map(|c| (Reply::Bulk(c.clone()), Reply::Int(kv.ps.numsub(c))))
                        .collect(),
                ),
                "numpat" => Reply::Int(kv.ps.numpat()),
                _ => Reply::err(format!("ERR unknown subcommand '{}'. Try PUBSUB HELP.", sub)),
            }
        }
        "config" => {
            let sub = a.get(1).map(|x| s(x).to_ascii_lowercase()).unwrap_or_default();
            match sub.as_str() {
                "get" if a.len() >= 3 => {
                    let mut m = Vec::new();
                    for p in &a[2..] {
                        let p = s(p).to_ascii_lowercase();
                        for c in config_names() {
                            if crate::glob::matches(p.as_bytes(), c.as_bytes())
                                && !m.iter().any(|(k, _): &(Reply, Reply)| *k == Reply::str(c))
                            {
                                m.push((Reply::str(c), Reply::str(&config_get(kv, c))));
                            }
                        }
                    }
                    Reply::Map(m)
                }
                "set" if a.len() >= 4 && a.len().is_multiple_of(2) => {
                    for p in a[2..].chunks(2) {
                        let (k, v) = (s(&p[0]).to_ascii_lowercase(), s(&p[1]));
                        let k = ALIASES
                            .iter()
                            .find(|(x, _)| *x == k)
                            .map_or(k.clone(), |(_, n)| n.to_string());
                        let bad = || {
                            Reply::err(format!("ERR CONFIG SET failed (possibly related to argument '{k}') - argument couldn't be parsed into an integer"))
                        };
                        match k.as_str() {
                            "maxmemory" => match parse_size(&v) {
                                Some(m) => kv.set_maxmemory(m),
                                None => return Some(bad()),
                            },
                            "maxmemory-policy" => match Policy::parse(&v) {
                                Some(p) => kv.set_policy(p),
                                None => return Some(Reply::err(format!("ERR CONFIG SET failed (possibly related to argument '{k}') - argument(s) must be one of the following: volatile-lru, allkeys-lru, volatile-lfu, allkeys-lfu, volatile-random, allkeys-random, volatile-ttl, noeviction"))),
                            },
                            "notify-keyspace-events" => match note::parse(&v) {
                                Some(f) => kv.set_notify(f),
                                None => return Some(Reply::err(format!("ERR CONFIG SET failed (possibly related to argument '{k}') - Invalid event class character. Use 'Ag$lshzxeKEtmdn'."))),
                            },
                            "appendfsync" => match (crate::aof::Fsync::parse(&v), &kv.aof) {
                                (Some(f), Some(a)) => a.set_fsync(f),
                                (Some(_), None) => {}
                                (None, _) => return Some(Reply::err(format!("ERR CONFIG SET failed (possibly related to argument '{k}') - argument(s) must be one of the following: always, everysec, no"))),
                            },
                            "save" | "timeout" | "maxmemory-samples" | "appendonly" => {}
                            "stream-node-max-entries" | "stream-node-max-bytes" => match parse_size(&v) {
                                Some(n) if k == "stream-node-max-entries" => crate::stream::NODE_MAX_ENTRIES.store(n, Ordering::Relaxed),
                                Some(n) => crate::stream::NODE_MAX_BYTES.store(n, Ordering::Relaxed),
                                None => return Some(bad()),
                            },
                            k2 if keep(k2, &v) => {}
                            "list-max-listpack-size" => match v.parse::<i64>() {
                                Ok(n) => crate::types::limits::LIST_SIZE.store(n, Ordering::Relaxed),
                                _ => return Some(bad()),
                            },
                            k2 if crate::types::limits::by_name(k2).is_some() => match v.parse::<usize>() {
                                Ok(n) => crate::types::limits::by_name(k2).unwrap().store(n, Ordering::Relaxed),
                                Err(_) => return Some(bad()),
                            },
                            _ => return Some(Reply::err(format!("ERR Unknown option or number of arguments for CONFIG SET - '{k}'"))),
                        }
                    }
                    Reply::Ok
                }
                "resetstat" => {
                    ERRORS.lock().unwrap_or_else(|p| p.into_inner()).clear();
                    for s in cmd::all() {
                        s.counts.calls.store(0, Ordering::Relaxed);
                        s.counts.usec.store(0, Ordering::Relaxed);
                        s.counts.failed.store(0, Ordering::Relaxed);
                    }
                    for c in [
                        &kv.stats.commands,
                        &kv.stats.expired,
                        &kv.stats.evicted,
                        &kv.stats.hits,
                        &kv.stats.misses,
                    ] {
                        c.store(0, Ordering::Relaxed);
                    }
                    Reply::Ok
                }
                "rewrite" => Reply::err("ERR The server is running without a config file"),
                _ => Reply::err(format!(
                    "ERR unknown subcommand or wrong number of arguments for '{}'. Try CONFIG HELP.",
                    a.get(1).map(|x| s(x)).unwrap_or_default()
                )),
            }
        }
        "command" => {
            let sub = a.get(1).map(|x| s(x).to_ascii_lowercase()).unwrap_or_default();
            let specs: Vec<&cmd::Spec> = cmd::all()
                .into_iter()
                .filter(|s| s.flags & cmd::INTERNAL == 0)
                .collect();
            match sub.as_str() {
                "" => Reply::Array(specs.iter().map(|s| command_entry(s)).collect()),
                "count" => Reply::Int(specs.len() as i64),
                "list" => Reply::Array(specs.iter().map(|s| Reply::str(s.name)).collect()),
                "info" => Reply::Array(
                    a[2..]
                        .iter()
                        .map(|n| {
                            cmd::lookup(n)
                                .filter(|s| s.flags & cmd::INTERNAL == 0)
                                .map(command_entry)
                                .unwrap_or(Reply::Nil)
                        })
                        .collect(),
                ),
                "docs" => Reply::Map(vec![]),
                "getkeys" if a.len() >= 3 => match cmd::lookup(&a[2]) {
                    Some(sp) => {
                        let mut ks: Vec<Reply> = sp
                            .keys(&a[2..])
                            .into_iter()
                            .map(|i| Reply::Bulk(a[2 + i].clone()))
                            .collect();
                        // (the STORE key of SORT is an option)
                        if sp.name == "sort" {
                            if let Some(i) = (4..a.len().saturating_sub(1)).rev().find(|&i| cmd::eq(&a[i], "store")) {
                                ks.push(Reply::Bulk(a[i + 1].clone()));
                            }
                        }
                        Reply::Array(ks)
                    }
                    // (scripts: the keys follow their number)
                    None if matches!(
                        String::from_utf8_lossy(&a[2]).to_ascii_lowercase().as_str(),
                        "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "fcall" | "fcall_ro"
                    ) && a.len() >= 5 =>
                    {
                        match crate::num::parse_i64(&a[4]) {
                            Some(n) if n >= 0 && (n as usize) <= a.len() - 5 => {
                                Reply::bulks(a[5..5 + n as usize].to_vec())
                            }
                            _ => Reply::err("ERR Invalid arguments specified for command"),
                        }
                    }
                    None => Reply::err("ERR Invalid command specified"),
                },
                _ => Reply::err(format!("ERR unknown subcommand '{sub}'. Try COMMAND HELP.")),
            }
        }
        "lastsave" => Reply::Int(
            kv.aof
                .as_ref()
                .map(|a| a.last_save.load(Ordering::Relaxed))
                .unwrap_or(0) as i64,
        ),
        "bgrewriteaof" | "bgsave" => match kv.rewrite(false) {
            Ok(()) => Reply::Simple(if name == "bgsave" {
                "Background saving started".into()
            } else {
                "Background append only file rewriting started".into()
            }),
            Err(e) => Reply::err(e),
        },
        "save" => match kv.rewrite(true) {
            Ok(()) => Reply::Ok,
            Err(e) => Reply::err(e),
        },
        "wait" => {
            let num = |i: usize| a.get(i).and_then(|x| std::str::from_utf8(x).ok()?.parse::<i64>().ok());
            match (a.len(), num(1), num(2)) {
                (3, Some(n), Some(t)) if n >= 0 && t >= 0 => {
                    let t = (t > 0).then(|| Duration::from_millis(t as u64));
                    Reply::Int(kv.repl.wait(kv.repl.end(), n as usize, t) as i64)
                }
                (3, _, _) => Reply::err("ERR value is out of range, must be positive"),
                _ => Reply::err("ERR wrong number of arguments for 'wait' command"),
            }
        }
        "waitaof" => Reply::Array(vec![Reply::Int(kv.aof.is_some() as i64), Reply::Int(0)]),
        "slowlog" => {
            let sub = a.get(1).map(|x| s(x).to_ascii_lowercase()).unwrap_or_default();
            match sub.as_str() {
                "get" => Reply::Array(vec![]),
                "len" => Reply::Int(0),
                "reset" => Reply::Ok,
                _ => Reply::err("ERR unknown subcommand. Try SLOWLOG HELP."),
            }
        }
        "memory" => {
            let sub = a.get(1).map(|x| s(x).to_ascii_lowercase()).unwrap_or_default();
            match sub.as_str() {
                "usage" if a.len() >= 3 => {
                    let h = kv.db.hash(&a[2]);
                    let sh = kv.db.shard(crate::db::Db::shard_of(h));
                    match sh.get(h, &a[2]).filter(|e| !e.expired(now_ms())) {
                        Some(e) => Reply::Int(e.mem as i64),
                        None => Reply::Nil,
                    }
                }
                _ => Reply::err(format!("ERR unknown subcommand '{sub}'. Try MEMORY HELP.")),
            }
        }
        // (the HTTP API and stream sinks: scripts run as for a client)
        "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "fcall" | "fcall_ro" if !_client => {
            let r = kv.script(a, &Opts::default());
            kv.wait_durable(r.seq);
            r.reply
        }
        "script" if !_client => kv.script_cmd(a),
        "function" if !_client => {
            let (r, seq) = kv.function_cmd(a);
            kv.wait_durable(seq);
            r
        }
        "shutdown" | "debug" | "module" | "acl" | "cluster" | "readonly" | "readwrite" | "failover" | "migrate" => {
            Reply::err(format!("ERR '{name}' is not supported by this server"))
        }
        _ => return None,
    })
}
