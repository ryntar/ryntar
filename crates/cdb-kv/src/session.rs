//! A client connection: authentication, protocol version, transactions, subscriptions, blocking commands; and the
//! commands about the server rather than the keys (`INFO`, `CONFIG`, `COMMAND`, `PUBLISH`, ...).
use crate::cmd::{self, eq};
use crate::ctx::note;
use crate::pubsub::Conn;
use crate::resp::{self, Parsed, Reply};
use crate::types::Bytes;
use crate::{arity_ok, now_ms, unknown_command, ClientInfo, Kv, Opts, Policy, REDIS_VERSION};
use std::collections::BTreeSet;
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
    watch_epoch: Option<u64>,
    subs: BTreeSet<Bytes>,
    psubs: BTreeSet<Bytes>,
    seq: u64,
}

impl Session {
    fn new(kv: Arc<Kv>, sock: TcpStream, addr: String) -> std::io::Result<Session> {
        let id = kv.next_client_id();
        let w = sock.try_clone()?;
        let _ = w.set_write_timeout(Some(Duration::from_secs(10)));
        let conn = Arc::new(Conn::new(id, Some(w)));
        kv.clients.lock().unwrap_or_else(|p| p.into_inner()).insert(
            id,
            ClientInfo {
                addr,
                created: crate::aof::now_secs(),
                proto: 2,
                ..Default::default()
            },
        );
        let authed = kv.cfg.auth.is_none();
        Ok(Session {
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
            watch_epoch: None,
            subs: BTreeSet::new(),
            psubs: BTreeSet::new(),
            seq: 0,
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
        resp::write(out, r, self.v3);
    }

    fn opts(&self, may_block: bool) -> Opts {
        Opts {
            client: self.id,
            v3: self.v3,
            may_block,
            loading: false,
            read_only: self.read_only,
        }
    }

    fn handle(&mut self, argv: Vec<Bytes>, out: &mut Vec<u8>) -> Flow {
        let name = String::from_utf8_lossy(&argv[0]).to_ascii_lowercase();
        if let Some(info) = self
            .kv
            .clients
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&self.id)
        {
            info.last_cmd = name.clone();
        }
        if !self.authed && !matches!(name.as_str(), "auth" | "hello" | "quit" | "reset") {
            self.reply(out, &Reply::err("NOAUTH Authentication required."));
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
        if let Some(r) = admin(&self.kv, &argv, true) {
            self.reply(out, &r);
            return Flow::Go;
        }
        let Some(spec) = cmd::lookup(&argv[0]).filter(|s| s.flags & cmd::INTERNAL == 0) else {
            self.reply(out, &unknown_command(&argv));
            return Flow::Go;
        };
        if spec.flags & cmd::BLOCKING != 0 && arity_ok(spec, argv.len()) {
            if let Some(t) = block_timeout(&name, &argv) {
                // replies before this one go out first: the client may wait long
                if !self.flush(out) {
                    return Flow::Close;
                }
                return match self.block(spec, argv, t, &name) {
                    Some(r) => {
                        self.reply(out, &r);
                        Flow::Go
                    }
                    None => Flow::Close,
                };
            }
        }
        let o = self.kv.run(&argv, &self.opts(false));
        self.seq = self.seq.max(o.seq);
        self.reply(out, &o.reply);
        Flow::Go
    }

    /// A blocking command: tries, waits for a write, tries again, until it gets something or `t` ms pass
    /// (0: forever). None when the client went away meanwhile.
    fn block(&mut self, spec: &cmd::Spec, mut argv: Vec<Bytes>, t: u64, _name: &str) -> Option<Reply> {
        let deadline = (t > 0).then(|| Instant::now() + Duration::from_millis(t));
        let keys: Vec<Bytes> = spec.keys(&argv).into_iter().map(|i| argv[i].clone()).collect();
        let mut registered = false;
        let timeout_reply = Reply::NilArray;
        let done = |s: &mut Session, reg: bool| {
            if reg {
                s.kv.blk.unregister(&keys, s.id);
            }
        };
        loop {
            let gen = self.kv.blk.generation();
            let o = self.kv.run(&argv, &self.opts(true));
            if !o.would_block {
                done(self, registered);
                self.seq = self.seq.max(o.seq);
                return Some(o.reply);
            }
            if let Some(r) = o.retry_as {
                argv = r;
            }
            if !registered {
                self.kv.blk.register(&keys, self.id);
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
        let epoch = self.watch_epoch.take();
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
                let (w, e): (&[(Bytes, u64)], Option<u64>) = if first { (&watch, epoch) } else { (&[], None) };
                let (r, seq) = self.kv.run_multi(&q[i..j], w, e, &self.opts(false));
                self.seq = self.seq.max(seq);
                match r {
                    Some(r) => replies.extend(r),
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
                2 => match crate::num::parse_i64(&a[1]) {
                    Some(0) => Reply::Ok,
                    Some(_) => Reply::err("ERR DB index is out of range"),
                    None => cmd::not_int(),
                },
                _ => cmd::wrong_args("select"),
            },
            "reset" => {
                self.multi = None;
                self.multi_err = false;
                self.watch.clear();
                self.watch_epoch = None;
                for c in std::mem::take(&mut self.subs) {
                    self.kv.ps.unsubscribe(&c, self.id);
                }
                for p in std::mem::take(&mut self.psubs) {
                    self.kv.ps.punsubscribe(&p, self.id);
                }
                self.v3 = false;
                self.conn.v3.store(false, Ordering::Relaxed);
                self.authed = self.kv.cfg.auth.is_none();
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
            "exec" => self.exec(out),
            "discard" => {
                if self.multi.take().is_none() {
                    Reply::err("ERR DISCARD without MULTI")
                } else {
                    self.multi_err = false;
                    self.watch.clear();
                    self.watch_epoch = None;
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
                        if !self.watch.iter().any(|(w, _)| w == k) {
                            let v = self.kv.version(k);
                            self.watch.push((k.clone(), v));
                        }
                    }
                    if self.watch_epoch.is_none() {
                        self.watch_epoch = Some(self.kv.db.epoch.load(Ordering::Relaxed));
                    }
                    Reply::Ok
                }
            }
            "unwatch" => {
                self.watch.clear();
                self.watch_epoch = None;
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
            (s("role"), s("master")),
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
                "id={id} addr={} laddr=- fd=0 name={} age={} idle=0 flags=N db=0 sub=0 psub=0 ssub=0 multi=-1 watch=0 qbuf=0 qbuf-free=0 argv-mem=0 multi-mem=0 rbs=0 rbp=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd={} user=default redir=-1 resp={} lib-name={} lib-ver={}",
                c.addr,
                c.name,
                crate::aof::now_secs().saturating_sub(c.created),
                c.last_cmd,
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
            "kill" | "pause" | "unpause" | "tracking" | "caching" | "reply" | "unblock" | "trackinginfo"
            | "getredir" => Reply::err(format!(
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
            | "slowlog"
            | "memory"
            | "object"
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

fn info(kv: &Kv, section: Option<&str>) -> String {
    let up = kv.start.elapsed().as_secs();
    let used = kv.db.used.load(Ordering::Relaxed);
    let st = &kv.stats;
    let ld = |a: &std::sync::atomic::AtomicU64| a.load(Ordering::Relaxed);
    let clients = kv.clients.lock().map(|c| c.len()).unwrap_or(0);
    let (keys, expires) = (kv.db.len(), kv.db.volatile());
    let aof = kv.aof.as_ref();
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
                ("role".into(), "master".into()),
                ("connected_slaves".into(), "0".into()),
            ],
        ),
        (
            "Keyspace",
            if keys > 0 {
                vec![("db0".into(), format!("keys={keys},expires={expires},avg_ttl=0"))]
            } else {
                vec![]
            },
        ),
    ];
    let want = section.map(|s| s.to_ascii_lowercase());
    let mut s = String::new();
    for (name, kvs) in sections {
        if let Some(w) = &want {
            if w != "all" && w != "everything" && w != "default" && *w != name.to_ascii_lowercase() {
                continue;
            }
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

fn config_get(kv: &Kv, p: &str) -> String {
    match p {
        "maxmemory" => kv.maxmemory().to_string(),
        "maxmemory-policy" => kv.policy().name().into(),
        "notify-keyspace-events" => note::format(kv.notify_flags()),
        "appendonly" => if kv.aof.is_some() { "yes" } else { "no" }.into(),
        "appendfsync" => kv.aof.as_ref().map(|a| a.fsync().name()).unwrap_or("everysec").into(),
        "save" => String::new(),
        "databases" => "1".into(),
        "maxclients" => kv.cfg.maxclients.to_string(),
        "timeout" => "0".into(),
        "maxmemory-samples" => "5".into(),
        _ => String::new(),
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
        "info" => Reply::Verbatim(info(
            kv,
            a.get(1).map(|x| String::from_utf8_lossy(x).to_string()).as_deref(),
        )),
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
                        for c in CONFIGS {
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
                            _ => return Some(Reply::err(format!("ERR Unknown option or number of arguments for CONFIG SET - '{k}'"))),
                        }
                    }
                    Reply::Ok
                }
                "resetstat" => {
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
                    Some(sp) => Reply::Array(
                        sp.keys(&a[2..])
                            .into_iter()
                            .map(|i| Reply::Bulk(a[2 + i].clone()))
                            .collect(),
                    ),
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
        "wait" => Reply::Int(0),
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
        "swapdb" | "move" => Reply::err("ERR DB index is out of range"),
        "shutdown" | "debug" | "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "script" | "function" | "fcall"
        | "fcall_ro" | "module" | "acl" | "cluster" | "readonly" | "readwrite" | "failover" | "migrate" | "restore"
        | "dump" | "object" | "sort" | "sort_ro" => Reply::err(format!("ERR '{name}' is not supported by this server")),
        _ => return None,
    })
}
