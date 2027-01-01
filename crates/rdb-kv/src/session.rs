//! A client connection: authentication, protocol version, transactions, subscriptions, blocking commands; and the
//! commands about the server rather than the keys (`INFO`, `CONFIG`, `COMMAND`, `PUBLISH`, ...).
use crate::block::Line;
use crate::cmd::{self, eq};
use crate::ctx::note;
use crate::pubsub::Conn;
use crate::resp::{self, Parsed, Reply};
use crate::types::Bytes;
use crate::{arity_ok, now_ms, unknown_command, ClientInfo, Kv, Opts, Policy, REDIS_VERSION};
use rdb_common::btree::{BTreeMap, BTreeSet};

use std::io::{ErrorKind, Read};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub fn accept(kv: Arc<Kv>, l: TcpListener) {
    crate::cpufit::start(kv.clone());
    let mut gen = 0;
    let open = Arc::new(AtomicUsize::new(0));
    let mut new = rdb_common::holders::Newcomers::default();
    while !kv.stop.load(Ordering::Relaxed) {
        match l.accept() {
            Ok((s, addr)) => {
                let _ = s.set_nonblocking(false);
                let _ = s.set_nodelay(true);
                // (a client that subscribed is written to for as long as it takes)
                crate::proxy::keep_alive(&s);
                kv.stats.connections.fetch_add(1, Ordering::Relaxed);
                let n = open.load(Ordering::Relaxed);
                let refuse = |why: &[u8]| {
                    let _ = std::io::Write::write_all(&mut &s, why);
                };
                if n >= kv.cfg.maxclients {
                    kv.stats.turned_away.fetch_add(1, Ordering::Relaxed);
                    refuse(b"-ERR max number of clients reached\r\n");
                    continue;
                }
                let Ok(conn) = Conn::to(kv.next_client_id(), &s) else {
                    continue;
                };
                let conn = Arc::new(conn);
                let c = conn.clone();
                let holder = rdb_common::holders::Holder::new(move || c.end());
                if !new.let_in(&holder, n, || crate::refuse::short(0)) {
                    refuse(b"-OOM no memory for another client\r\n");
                    continue;
                }
                open.fetch_add(1, Ordering::Relaxed);
                let (k, o) = (kv.clone(), open.clone());
                let spawned = rdb_common::thread::Builder::new()
                    .name("kv-conn".into())
                    .stack_size(crate::STACK)
                    .spawn(move || {
                        // (a panic ends this connection only, and gives back its place)
                        let _holds = holder.serve();
                        let mut sess = Session::new(k, s, conn, addr.to_string());
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sess.run()));
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sess.close()));
                        o.fetch_sub(1, Ordering::Relaxed);
                    });
                if spawned.is_err() {
                    open.fetch_sub(1, Ordering::Relaxed);
                }
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                // (new connection threads inherit the CPUs of this one)
                crate::cpufit::follow(&mut gen);
                rdb_common::thread::wait_to_accept(&l, 20)
            }
            Err(_) => std::thread::sleep(Duration::from_millis(20)),
        }
    }
}

enum Flow {
    Go,
    Close,
}

/// A reply of another shard as a client is to see it: without the mark of an error that a script made.
pub(crate) fn unmarked(r: Reply) -> Reply {
    match r {
        Reply::Err(e) => match e.strip_prefix(crate::OF_SCRIPT) {
            Some(own) => Reply::Err(own.to_string()),
            None => Reply::Err(e),
        },
        r => r,
    }
}

/// What a client of a proxy watches: on one shard, which the connection to it knows.
struct Watched {
    slot: u16,
    addr: String,
    /// None: the connection of an earlier `WATCH` is gone.
    conn: Option<u64>,
}

struct Session {
    /// Authenticated as the cluster's own user (`Kv::cluster_auth`): may run the internal commands of resharding.
    cluster_peer: bool,
    /// The connection of a slot copy (`RYNTAR.IMPORTING [id]`): its keys are taken though another shard has the slots,
    /// while it is the last copy of them that began.
    importing: Option<Bytes>,
    /// Connections to the primaries, on a node that holds no keys (`proxy.rs`).
    ups: crate::proxy::Upstreams,
    watched: Option<Watched>,
    /// A proxy: the primaries that took writes of this client. `WAIT` asks them.
    wrote: BTreeSet<String>,
    /// The other end is a proxy of the cluster (`RYNTAR.PROXY`).
    from_proxy: bool,
    /// READONLY of a cluster client: a replica serves its reads.
    cluster_ro: bool,
    /// The state of the slots the command was routed in (`Opts::slots`).
    slots: u64,
    /// The slot of the keys of the transaction so far (cluster).
    multi_slot: Option<u16>,
    /// The CPU set of this thread as of `cpufit` generation.
    cpus: u64,
    /// The name of the last command, shown by `CLIENT LIST`.
    last_cmd: Arc<std::sync::Mutex<String>>,
    live: Arc<crate::Live>,
    /// Wrong passwords since it connected, or since the last right one.
    wrong: u32,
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
    /// The bytes of the commands queued.
    multi_bytes: usize,
    watch: std::collections::HashMap<Bytes, u64>,
    /// The bytes of `watch`, if it is not empty.
    watch_bytes: usize,
    subs: BTreeSet<Bytes>,
    psubs: BTreeSet<Bytes>,
    /// Subscriptions of a transaction, which begin after its reply: whether to a pattern, and the name.
    queued_subs: rdb_common::btree::BTreeSet<(bool, Bytes)>,
    /// The bytes of `subs` and `psubs`.
    sub_bytes: usize,
    /// What it is about to be told of the keys it read.
    told: usize,
    /// The bytes of its names, as other clients see them, and of the prefixes it tracks.
    names: usize,
    prefixes: usize,
    /// What the buffer of its replies has.
    outs: usize,
    /// What the work under way holds, see [`Session::holds`].
    held: std::rc::Rc<std::cell::Cell<usize>>,
    seq: u64,
    /// `SELECT`.
    db: u32,
    /// `CLIENT KILL` named this client: it closes after its reply.
    close_after: bool,
    /// `CLIENT TRACKING` is on.
    tracks: bool,
    /// What its buffers have beyond what every connection has.
    buffers: usize,
    /// Its commands may have used much of the stack of the thread.
    deep: std::cell::Cell<bool>,
}

/// What a connection has to read into and to write from while it waits for its client. There may be ten thousand of
/// them, and what a buffer took once for many commands would stay with each.
const BUFFER: usize = 16 << 10;
/// As much is read and written at once where many commands come together.
const MANY: usize = 64 << 10;

/// What a name takes in the tables beside its bytes.
const NAME: usize = 200;

/// Writes a wrong password to the log: one line a second, with how many there were since the last.
fn note_wrong(addr: &str, user: &str) {
    static LAST: std::sync::Mutex<(i64, u64)> = std::sync::Mutex::new((0, 0));
    let now = now_ms();
    let mut g = LAST.lock().unwrap_or_else(|p| p.into_inner());
    if now - g.0 < 1000 {
        g.1 += 1;
        return;
    }
    let more = match std::mem::replace(&mut *g, (now, 0)).1 {
        0 => String::new(),
        n => format!(" ({n} more since the last line)"),
    };
    drop(g);
    let user: String = user.chars().take(64).collect();
    crate::rdb_log(&format!("kv: wrong user or password for {user:?} from {addr}{more}"));
}

/// See [`Session::holds`].
struct Holds(std::rc::Rc<std::cell::Cell<usize>>, usize);

impl Drop for Holds {
    fn drop(&mut self) {
        self.0.set(self.0.get().saturating_sub(self.1));
    }
}

/// About the memory `argv` takes.
fn heap(argv: &[Bytes]) -> usize {
    argv.iter().map(|a| a.capacity() + 40).sum()
}

/// Whether the other side has closed `s`, though something it sent is still to be read.
fn has_ended(s: &TcpStream) -> bool {
    use std::os::fd::AsRawFd;
    #[cfg(target_os = "linux")]
    const ENDED: libc::c_short = libc::POLLRDHUP;
    // (elsewhere POLLHUP tells it, with what may be read)
    #[cfg(not(target_os = "linux"))]
    const ENDED: libc::c_short = libc::POLLIN;
    let mut p = libc::pollfd {
        fd: s.as_raw_fd(),
        events: ENDED,
        revents: 0,
    };
    // SAFETY: one descriptor, open as long as `s`; it does not wait.
    let n = unsafe { libc::poll(&mut p, 1, 0) };
    n > 0 && p.revents & (ENDED & !libc::POLLIN | libc::POLLHUP | libc::POLLERR) != 0
}

/// Looks at what `s` has to read, without waiting and without changing `s`: another thread may write to it. Ok(0): it has
/// ended.
fn peek(s: &TcpStream) -> std::io::Result<usize> {
    use std::os::fd::AsRawFd;
    let mut b = 0u8;
    // SAFETY: an open descriptor, and room for the one byte asked for.
    let n = unsafe {
        libc::recv(
            s.as_raw_fd(),
            (&raw mut b).cast(),
            1,
            libc::MSG_PEEK | libc::MSG_DONTWAIT,
        )
    };
    usize::try_from(n).map_err(|_| std::io::Error::last_os_error())
}

/// Commands to one shard at once, one for each slot of a command with many keys.
const TOGETHER_SLOTS: usize = 64;

/// Commands over all keys: a transaction runs on one shard, which has a part of them.
fn is_of_all_keys(name: &str) -> bool {
    matches!(name, "dbsize" | "keys" | "flushall" | "flushdb" | "scan" | "randomkey") || name.starts_with("ft.")
}

/// Commands that change the scripts or the functions of every shard.
fn is_of_all_scripts(a: &[Bytes]) -> bool {
    let sub = a.get(1).map(|x| cmd::word(x)).unwrap_or_default();
    match cmd::word(&a[0]).as_str() {
        "script" => matches!(sub.as_str(), "load" | "flush"),
        "function" => matches!(sub.as_str(), "load" | "delete" | "flush" | "restore"),
        _ => false,
    }
}

fn runs_scripts(name: &str) -> bool {
    matches!(
        name,
        "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "fcall" | "fcall_ro"
    )
}

/// Before the client is waited for: gives back what `v` took beyond a [`BUFFER`], if it may be a while or memory is short.
fn slim(v: &mut Vec<u8>, idle: bool) {
    let cap = v.capacity();
    if cap > BUFFER && cap > 2 * v.len() && (idle || cap > 4 * MANY || crate::refuse::short(0)) {
        v.shrink_to(BUFFER);
    }
}

impl Session {
    fn new(kv: Arc<Kv>, sock: TcpStream, conn: Arc<Conn>, addr: String) -> Session {
        let id = conn.id;
        let last_cmd: Arc<std::sync::Mutex<String>> = Default::default();
        let live: Arc<crate::Live> = Default::default();
        live.seen.store(now_ms(), Ordering::Relaxed);
        kv.clients.lock().unwrap_or_else(|p| p.into_inner()).insert(
            id,
            ClientInfo {
                addr,
                created: crate::aof::now_secs(),
                proto: 2,
                last_cmd: last_cmd.clone(),
                live: live.clone(),
                user: "default".into(),
                laddr: sock.local_addr().map(|a| a.to_string()).unwrap_or_default(),
                ..Default::default()
            },
        );
        let authed = kv.cfg.auth.is_none();
        kv.ctl.add_conn(conn.clone());
        Session {
            cluster_peer: false,
            importing: None,
            ups: Default::default(),
            watched: None,
            wrote: BTreeSet::new(),
            from_proxy: false,
            cluster_ro: false,
            slots: 0,
            multi_slot: None,
            cpus: 0,
            last_cmd,
            live,
            wrong: 0,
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
            multi_bytes: 0,
            watch: std::collections::HashMap::new(),
            watch_bytes: 0,
            subs: BTreeSet::new(),
            psubs: BTreeSet::new(),
            queued_subs: Default::default(),
            sub_bytes: 0,
            told: 0,
            names: 0,
            prefixes: 0,
            outs: 0,
            held: Default::default(),
            seq: 0,
            db: 0,
            close_after: false,
            tracks: false,
            buffers: 0,
            deep: Default::default(),
        }
    }

    /// The work under way has `n` bytes while this lives: a command, a reply. Said where they are taken, so that whatever
    /// waits further down knows of them.
    fn holds(&self, n: usize) -> Holds {
        self.held.set(self.held.get() + n);
        Holds(self.held.clone(), n)
    }

    /// What the client has now: what stays with it from one command to the next, its buffers, and what is held.
    fn stays(&self) -> usize {
        let queued = self.multi.as_ref().is_some_and(|q| !q.is_empty());
        let queued = if queued { self.multi_bytes } else { 0 };
        let watched = if self.watch.is_empty() { 0 } else { self.watch_bytes };
        let buffers = (self.buffers + self.outs).saturating_sub(3 * BUFFER);
        let known = self.sub_bytes + self.told + self.names + self.prefixes;
        buffers + queued + watched + known + self.held.get()
    }

    /// Whether the client may hold `n` bytes beside [`Session::stays`], however long.
    fn may_hold(&self, n: usize) -> bool {
        let n = self.stays() + n;
        rdb_common::holders::is(n);
        crate::refuse::may_hold(n)
    }

    /// The one way for a session to wait: for its client to send or to read, for a key, for a replica, for the end of a
    /// pause. It has `n` bytes meanwhile beside [`Session::stays`], and may be ended for them.
    fn waits(&self, n: usize) -> rdb_common::holders::Waits {
        // (the pages of a stack stay with the thread, counted nowhere. While memory is short none keeps what is beyond
        // the usual, else those that ran something deep)
        let short = crate::refuse::short(0);
        if short || self.deep.take() {
            rdb_common::thread::shed_stack(if short { 16 << 10 } else { 64 << 10 });
        }
        rdb_common::holders::waits(self.stays() + n)
    }

    fn close(&mut self) {
        self.kv.ctl.remove_conn(self.id);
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
        // (without a journal there is nothing to wait for on disk, but the replicas have to take the writes all the same)
        let fed = crate::repl::Repl::take_fed();
        if self.seq > 0 || fed > 0 {
            // (what was done is done: ended here, the client would not know)
            let _busy = rdb_common::holders::busy();
            let safe = self.seq == 0 || self.kv.wait_durable(self.seq);
            self.seq = 0;
            // (writes wait for replicas too, as many as asked of those there are)
            let taken = fed == 0 || self.kv.taken(fed);
            if !safe || !taken {
                // (what the replies say did not happen: the client gets an error and has to look again)
                let e = if safe {
                    Reply::err("NOREPLICAS the write reached no replica in time: it may be lost")
                } else {
                    Reply::err("MISCONF Errors writing to the AOF file: the write is not on disk")
                };
                out.clear();
                resp::write(out, &e, self.v3);
                self.conn.send(out);
                self.conn.kill();
                out.clear();
                return false;
            }
        }
        self.outs = out.capacity();
        let _waits = self.waits(0);
        let ok = self.conn.send(out);
        out.clear();
        ok
    }

    fn run(&mut self) {
        let mut buf: Vec<u8> = Vec::with_capacity(BUFFER);
        let mut tmp = vec![0u8; BUFFER];
        let mut idle = false;
        let _ = self.sock.set_read_timeout(Some(Duration::from_millis(250)));
        let mut out = Vec::new();
        let mut reader = resp::Reader::default();
        let began = Instant::now();
        loop {
            let mut at = 0;
            loop {
                // (a command that does not fit in the memory there is, or a client that broke the protocol)
                reader.large = self.importing.is_some();
                let read = match reader.becomes_much(&buf[at..]) {
                    false => Ok(reader.next(&buf[at..], self.authed)),
                    true => crate::refuse::run(|| reader.next(&buf[at..], self.authed)),
                };
                let (parsed, used) = match read {
                    Ok(r) => r,
                    Err(e) => {
                        drop(std::mem::take(&mut reader));
                        resp::write(&mut out, &e, self.v3);
                        self.flush(&mut out);
                        return;
                    }
                };
                at += used;
                match parsed {
                    Parsed::Cmd(argv, _) => {
                        // (whatever it waits for, it has all of this meanwhile. A short one is not worth the look: what
                        // came in is looked at when it is read)
                        let bytes = heap(&argv);
                        let _busy = rdb_common::holders::busy();
                        let _held = self.holds(bytes);
                        self.outs = out.capacity();
                        // (CLIENT CACHING is for the next command, or for all of the next transaction)
                        let caches = self.tracks && argv[0].eq_ignore_ascii_case(b"client");
                        let flow = if bytes > 4 << 10 && !self.may_hold(0) {
                            self.multi_err |= self.multi.is_some();
                            self.reply(&mut out, &Reply::err("OOM too much is held for clients that wait"));
                            Flow::Go
                        } else {
                            self.handle(argv, &mut out)
                        };
                        if self.tracks && !caches && self.multi.is_none() {
                            self.kv.ctl.command_done(self.id);
                        }
                        self.note_state();
                        if self.tracks && !self.tell(false, &mut out) {
                            return;
                        }
                        if matches!(flow, Flow::Close) || self.close_after {
                            self.flush(&mut out);
                            return;
                        }
                        // (the replies of a long pipeline go out as they come)
                        let much = out.len() > MANY || out.len() > BUFFER / 2 && crate::refuse::short(0);
                        if much && !self.flush(&mut out) {
                            return;
                        }
                    }
                    Parsed::Skip(_) => {}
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
            if self.tracks && !(self.tell(true, &mut out) && self.flush(&mut out)) {
                return;
            }
            if self.conn.is_dead() {
                return;
            }
            crate::cpufit::follow(&mut self.cpus);
            slim(&mut buf, idle);
            slim(&mut out, idle);
            if tmp.len() > BUFFER && (idle || crate::refuse::short(0)) {
                tmp = vec![0; BUFFER];
            }
            (self.buffers, self.outs) = (buf.capacity() + tmp.len(), out.capacity());
            if self.too_long_unknown(began) {
                return;
            }
            let got = {
                let _waits = self.waits(reader.held());
                self.sock.read(&mut tmp)
            };
            idle = got.is_err();
            if !idle {
                self.live.seen.store(now_ms(), Ordering::Relaxed);
            }
            match got {
                Ok(0) => return,
                Ok(n) if buf.len() <= LONG => {
                    buf.extend_from_slice(&tmp[..n]);
                    if n == BUFFER && n == tmp.len() && !crate::refuse::short(0) {
                        tmp = vec![0; MANY];
                    }
                }
                Ok(n) => {
                    if let Err(e) = crate::refuse::run(|| buf.extend_from_slice(&tmp[..n])) {
                        drop(std::mem::take(&mut buf));
                        resp::write(&mut out, &e, self.v3);
                        self.flush(&mut out);
                        return;
                    }
                }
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
            if !idle {
                self.buffers = buf.capacity() + tmp.len();
                if !self.may_hold(reader.held()) {
                    let e = Reply::err("OOM too many commands are not sent whole");
                    resp::write(&mut out, &e, self.v3);
                    self.flush(&mut out);
                    return;
                }
            }
        }
    }

    /// Whether the client wants no reply to this command (`CLIENT REPLY`). Asked once for each.
    fn is_silent(&self) -> bool {
        if self.reply_skip.get() > 0 {
            self.reply_skip.set(self.reply_skip.get() - 1);
            return true;
        }
        self.reply_off.get()
    }

    fn reply(&mut self, out: &mut Vec<u8>, r: &Reply) {
        if let Reply::Err(e) = r {
            count_error(e);
        }
        if self.is_silent() {
            return;
        }
        // (a long one as text beside the reply it is made of would take the memory twice)
        if r.is_below(LONG) {
            resp::write(out, r, self.v3);
            return;
        }
        // (what it says has been done, so it cannot be refused any more: it goes out as it is written)
        let _held = self.holds(r.mem());
        if self.flush(out) {
            let v3 = self.v3;
            let _waits = self.waits(0);
            self.conn.send_pieces(|put| resp::write_long(r, v3, put));
        }
    }

    fn opts(&self, may_block: bool) -> Opts {
        Opts {
            over_limit: false,
            client: self.id,
            v3: self.v3,
            may_block,
            loading: false,
            read_only: self.read_only,
            db: self.db,
            slots: (self.kv.cluster_on.load(Ordering::Relaxed)).then_some(self.slots),
            marks: false,
            leaves: false,
        }
    }

    /// After a command: what the client is to be told of the keys it read and wrote comes after its reply.
    /// `over`: all replies are sent. False: the client is gone.
    fn tell(&mut self, over: bool, out: &mut Vec<u8>) -> bool {
        let mut later = self.kv.ctl.told(self.id, over);
        let mut ok = true;
        while let Some(note) = later.take() {
            let text = &note[usize::from(self.v3)];
            // (all who are told share it: a long one goes out from where it is, for a copy of each could not be refused)
            if out.len() + text.len() > MANY {
                self.told = later.bytes() + text.len();
                // (the replies in it may wait for the disk or a replica)
                ok = self.flush(out);
                if ok && text.len() > MANY / 2 {
                    let _waits = self.waits(0);
                    ok = self.conn.send(text);
                    if ok {
                        continue;
                    }
                }
                if !ok {
                    break;
                }
            }
            out.extend_from_slice(text);
        }
        self.told = 0;
        ok
    }

    /// Whether a command may write or be replicated (`CLIENT PAUSE WRITE` holds it).
    fn may_write(&self, name: &str, argv: &[Bytes]) -> bool {
        match name {
            "exec" => self.multi.as_ref().is_some_and(|q| {
                q.iter().any(|a| {
                    let n = cmd::word(&a[0]);
                    n != "exec" && self.may_write(&n, a)
                })
            }),
            "publish" | "spublish" | "pfcount" => true,
            "eval" | "evalsha" | "fcall" => self.kv.script_may_write(argv),
            "function" => argv
                .get(1)
                .is_some_and(|s| matches!(cmd::word(s).as_str(), "load" | "delete" | "flush" | "restore")),
            _ => cmd::lookup(&argv[0]).is_some_and(|s| s.flags & cmd::WRITE != 0),
        }
    }

    /// Waits while clients are paused for this command; false when the client went away meanwhile.
    fn wait_pause(&self, name: &str, argv: &[Bytes]) -> bool {
        // (commands that end a pause, or are needed to see it, go through: as in Redis, which exempts none,
        // a client may still get stuck behind CLIENT PAUSE ALL that it gave itself)
        let w = self.may_write(name, argv);
        let _waits = self.waits(0);
        self.kv.ctl.paused.fetch_add(1, Ordering::Relaxed);
        let mut ok = true;
        while self.kv.ctl.paused_for(w) {
            if self.kv.stop.load(Ordering::Relaxed) || self.gone() {
                ok = false;
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        self.kv.ctl.paused.fetch_sub(1, Ordering::Relaxed);
        ok
    }

    /// Runs what gets its reply from the shards: a proxy has as little memory for that as for a command of its own, and what
    /// they answer to one command may be many times what one of them would answer. True: `out` has the reply. None: the
    /// client is gone.
    fn of_shards(
        &mut self,
        argv: &[Bytes],
        out: &mut Vec<u8>,
        f: impl FnOnce(&mut Session, &mut Vec<Vec<u8>>) -> bool,
    ) -> Option<bool> {
        let r = crate::refuse::run(|| {
            let mut raw = Vec::new();
            f(self, &mut raw).then_some(raw)
        });
        let raw = match r {
            Ok(None) => return Some(false),
            Ok(Some(raw)) => raw,
            Err(e) => {
                // (the connections it was read from went with it. What was watched on them may have changed)
                if let Some(w) = &mut self.watched {
                    w.conn = None;
                }
                let writes = cmd::lookup(&argv[0]).is_none_or(|s| s.write());
                let e = match e {
                    Reply::Err(e) if writes => Reply::Err(format!(
                        "{e} (the command was sent to its shard and may have been run: only its reply is lost)"
                    )),
                    e => e,
                };
                self.reply(out, &e);
                return Some(true);
            }
        };
        if let Some(e) = raw.first().and_then(|r| r.strip_prefix(b"-")) {
            count_error(text(e).trim_end());
        }
        if self.is_silent() {
            return Some(true);
        }
        if raw.iter().map(Vec::len).sum::<usize>() < LONG {
            raw.iter().for_each(|r| out.extend_from_slice(r));
            return Some(true);
        }
        // (not once more beside itself)
        let _held = self.holds(raw.iter().map(Vec::capacity).sum());
        let sent = self.flush(out) && {
            let _waits = self.waits(0);
            self.conn.send_pieces(|put| raw.iter().all(|r| put(r)))
        };
        sent.then_some(true)
    }

    /// A command of the table on a proxy: sent to the shard of its keys, or to all of them; false: here.
    fn proxied(&mut self, spec: &cmd::Spec, name: &str, argv: &[Bytes], out: &mut Vec<Vec<u8>>) -> bool {
        use crate::cluster::Route;
        let Some(v) = self.kv.cluster() else { return false };
        if spec.write() && self.read_only {
            out.push(crate::proxy::err(format!(
                "NOPERM User has no permissions to run the '{}' command",
                spec.name
            )));
            return true;
        }
        let slots = spec.keys(argv).filter_map(|i| argv.get(i));
        let slots: Vec<u16> = slots.map(|k| crate::cluster::slot(k)).collect();
        // (the replies there are, while another shard is waited for)
        let mut held = Vec::new();
        let raw = if !slots.is_empty() {
            match v.route(&slots, spec.write(), false) {
                Route::Here => return false,
                Route::Moved(_, a) => self.forward(&a, argv),
                Route::Cross if matches!(name, "mget" | "mset" | "del" | "unlink" | "exists" | "touch") => {
                    match self.split(&v, name, argv) {
                        Ok(raw) => {
                            out.extend(raw);
                            return true;
                        }
                        Err(e) => e,
                    }
                }
                Route::Cross => crate::proxy::err("CROSSSLOT Keys in request don't hash to the same slot"),
                Route::Down => crate::proxy::err("CLUSTERDOWN Hash slot not served"),
            }
        } else {
            let all = crate::proxy::primaries(&v);
            match name {
                "flushall" | "flushdb" | "dbsize" | "keys" if !crate::proxy::whole(&v) => {
                    crate::proxy::err(crate::proxy::NOT_WHOLE)
                }
                "flushall" | "flushdb" => self.broadcast(&all, argv),
                "dbsize" => {
                    let mut n = 0i64;
                    let mut bad = None;
                    for a in &all {
                        let r = self.forward(a, argv);
                        match std::str::from_utf8(&r)
                            .ok()
                            .and_then(|t| t.trim().strip_prefix(':')?.parse::<i64>().ok())
                        {
                            Some(x) => n += x,
                            None => bad = Some(r),
                        }
                    }
                    bad.unwrap_or_else(|| format!(":{n}\r\n").into_bytes())
                }
                "keys" => {
                    let (mut n, mut parts, mut bad) = (0usize, vec![Vec::new()], None);
                    for a in &all {
                        let mut r = self.forward(a, argv);
                        let head = r.iter().position(|&c| c == b'\n').map_or(0, |p| p + 1);
                        match (
                            r.first(),
                            std::str::from_utf8(&r[..head])
                                .ok()
                                .and_then(|h| h[1..].trim().parse::<usize>().ok()),
                        ) {
                            (Some(b'*'), Some(k)) => {
                                n += k;
                                r.drain(..head);
                                held.push(self.holds(r.capacity()));
                                parts.push(r);
                            }
                            _ => bad = Some(r),
                        }
                    }
                    match bad {
                        Some(r) => r,
                        None => {
                            parts[0] = format!("*{n}\r\n").into_bytes();
                            out.extend(parts);
                            return true;
                        }
                    }
                }
                n if n == "scan" || n == "randomkey" || n.starts_with("ft.") => crate::proxy::err(format!(
                    "ERR '{n}' is not served by the kv proxy: use a Redis Cluster client, or a node of a shard"
                )),
                _ => return false,
            }
        };
        out.push(raw);
        true
    }

    /// MGET, MSET, DEL, UNLINK, EXISTS, TOUCH with keys in several shards: a command to each, the replies put
    /// together (not atomic, as with other proxies of Redis).
    fn split(&mut self, v: &crate::cluster::View, name: &str, argv: &[Bytes]) -> Result<Vec<Vec<u8>>, Vec<u8>> {
        let per = if name == "mset" { 2 } else { 1 };
        if !(argv.len() - 1).is_multiple_of(per) {
            return Err(crate::proxy::err(format!(
                "ERR wrong number of arguments for '{name}' command"
            )));
        }
        // (a group a slot: the primary of its shard, and the places of its keys in the command)
        let mut groups: BTreeMap<u16, (String, Vec<usize>)> = BTreeMap::new();
        for (i, k) in argv[1..].chunks(per).enumerate() {
            let sl = crate::cluster::slot(&k[0]);
            let Some(p) = v.owner(sl).and_then(|o| o.primary.as_ref()) else {
                return Err(crate::proxy::err("CLUSTERDOWN Hash slot not served"));
            };
            groups.entry(sl).or_insert_with(|| (p.addr(), Vec::new())).1.push(i);
        }
        let n = (argv.len() - 1) / per;
        // (one reply to all of them has the limit of one)
        let mut room = cmd::max_reply();
        // (of each value, the group it came with and its place there)
        let mut vals: Vec<(u32, std::ops::Range<usize>)> = vec![(0, 0..0); if name == "mget" { n } else { 0 }];
        let mut from: Vec<Vec<u8>> = Vec::new();
        // (what there is while the next shard is waited for)
        let mut held = Vec::new();
        let mut sum = 0i64;
        let mut groups: Vec<(String, Vec<usize>)> = groups.into_values().collect();
        groups.sort_by(|x, y| x.0.cmp(&y.0));
        let mut there: std::collections::VecDeque<Vec<u8>> = Default::default();
        for (g, (a, idx)) in groups.iter().enumerate() {
            let command = |idx: &[usize]| {
                let mut c = vec![argv[0].clone()];
                for &i in idx {
                    c.extend_from_slice(&argv[1 + i * per..1 + (i + 1) * per]);
                }
                c
            };
            // (those of one shard go together, not a round trip for each slot)
            if there.is_empty() {
                let (mut cmds, mut bytes) = (Vec::new(), 0);
                for (_, idx) in groups[g..].iter().take_while(|x| x.0 == *a).take(TOGETHER_SLOTS) {
                    let c = command(idx);
                    bytes += heap(&c);
                    cmds.push(c);
                    if bytes > LONG {
                        break;
                    }
                }
                let _held = self.holds(bytes);
                match self.upstream(a, &cmds) {
                    Ok(r) => there = r.into(),
                    Err(e) => {
                        return Err(crate::proxy::err(format!(
                            "CLUSTERDOWN the primary {a} cannot be reached: {e}"
                        )))
                    }
                }
            }
            let r = match there.pop_front().unwrap_or_default() {
                // (a slot that moves: asked for by itself)
                r if r.starts_with(b"-MOVED ") || r.starts_with(b"-TRYAGAIN") => {
                    let c = command(idx);
                    let _held = self.holds(heap(&c));
                    self.forward(a, &c)
                }
                r => r,
            };
            if r.first() == Some(&b'-') {
                return Err(r);
            }
            match name {
                "mget" => {
                    room = match room.checked_sub(r.len()) {
                        Some(l) => l,
                        None => return Err(crate::proxy::err("ERR the reply takes too much memory")),
                    };
                    // (the elements of the array, in the order of the keys sent)
                    let head = r.iter().position(|&c| c == b'\n').map_or(r.len(), |p| p + 1);
                    let mut at = head;
                    for &i in idx {
                        let Some(l) = crate::proxy::value_len(&r[at..]) else {
                            return Err(crate::proxy::err("ERR a shard gave a reply that is cut short"));
                        };
                        vals[i] = (from.len() as u32, at..at + l);
                        at += l;
                    }
                    held.push(self.holds(r.capacity()));
                    from.push(r);
                }
                "mset" => {}
                _ => {
                    sum += std::str::from_utf8(&r)
                        .ok()
                        .and_then(|t| t.trim().strip_prefix(':')?.parse::<i64>().ok())
                        .unwrap_or(0)
                }
            }
        }
        Ok(vec![match name {
            "mget" => {
                let mut o = Vec::with_capacity(16 + from.iter().map(Vec::len).sum::<usize>());
                o.extend_from_slice(format!("*{n}\r\n").as_bytes());
                for (g, at) in vals {
                    o.extend_from_slice(&from[g as usize][at]);
                }
                o
            }
            "mset" => b"+OK\r\n".to_vec(),
            _ => format!(":{sum}\r\n").into_bytes(),
        }])
    }

    /// The replies of `addr` to `cmds`, as long as the client is there.
    fn upstream(&mut self, addr: &str, cmds: &[Vec<Bytes>]) -> std::io::Result<Vec<Vec<u8>>> {
        let mut ups = std::mem::take(&mut self.ups);
        // (it may wait there for a key as it would here, or for a shard that does not answer: any command may)
        let _waits = self.waits(cmds.iter().map(|a| heap(a)).sum());
        let r = ups.call_for(&self.kv, addr, self.v3, cmds, &|| self.gone());
        self.ups = ups;
        if !self.wrote.contains(addr) && cmds.iter().any(|a| self.may_write(&cmd::word(&a[0]), a)) {
            self.wrote.insert(addr.to_string());
        }
        r
    }

    /// `WAIT` of a proxy: the replicas that have what this client wrote, on the shard where the fewest have it.
    fn wait_upstream(&mut self, v: &crate::cluster::View, argv: &[Bytes]) -> Vec<u8> {
        let num = |i: usize| argv.get(i).and_then(|x| crate::num::parse_i64(x));
        let (Some(_), Some(ms), 3) = (num(1), num(2), argv.len()) else {
            // (the error is that of any node)
            let r = wait(&self.kv, argv, Some(Duration::ZERO), &|| false);
            return self.raw(&r);
        };
        let mut to: Vec<String> = self.wrote.iter().cloned().collect();
        if to.is_empty() {
            to = crate::proxy::primaries(v);
        }
        let t0 = Instant::now();
        let mut least = None;
        for a in to {
            // (they wait at the same time: what one of them took is not there for the next. 0 is for ever)
            let mut argv = argv.to_vec();
            if ms > 0 {
                let left = (ms as u64).saturating_sub(t0.elapsed().as_millis() as u64).max(1);
                argv[2] = left.to_string().into_bytes();
            }
            let r = self.forward(&a, &argv);
            let n = std::str::from_utf8(&r).ok();
            let Some(n) = n.and_then(|t| t.trim().strip_prefix(':')?.parse::<i64>().ok()) else {
                // (it is gone, and its writes with it if nobody has them: said once)
                self.wrote.remove(&a);
                return r;
            };
            least = Some(least.map_or(n, |l: i64| l.min(n)));
        }
        self.raw(&Reply::Int(least.unwrap_or(0)))
    }

    /// The reply of `addr` to `argv`, as it came; an error reply when it cannot be reached.
    fn forward(&mut self, addr: &str, argv: &[Bytes]) -> Vec<u8> {
        self.forward_to(addr, argv).0
    }

    /// [`Session::forward`], with the address that answered.
    fn forward_to(&mut self, addr: &str, argv: &[Bytes]) -> (Vec<u8>, String) {
        // (a slot that moves to another shard answers TRYAGAIN for a moment, and MOVED after it: clients of a proxy know
        // neither)
        let (mut addr, mut hops) = (addr.to_string(), 0);
        for _ in 0..100 {
            let r = match self.upstream(&addr, &[argv.to_vec()]) {
                Ok(mut r) => r.pop().unwrap_or_default(),
                Err(e) => {
                    let e = crate::proxy::err(format!("CLUSTERDOWN the primary {addr} cannot be reached: {e}"));
                    return (e, addr);
                }
            };
            // (a script chose these words: it ran, and may name any address)
            if let Some(own) = r
                .strip_prefix(b"-")
                .and_then(|r| r.strip_prefix(crate::OF_SCRIPT.as_bytes()))
            {
                return ([b"-", own].concat(), addr);
            }
            // (the shard knows of a move before this node does)
            if let Some(a) = r.strip_prefix(b"-MOVED ").and_then(moved_to) {
                // (only nodes of the cluster: they are told its secret)
                if hops < 5 && self.kv.cluster().is_some_and(|v| v.knows(&a)) {
                    hops += 1;
                    addr = a;
                    continue;
                }
                std::thread::sleep(std::time::Duration::from_millis(30));
            } else if r.starts_with(b"-TRYAGAIN") {
                std::thread::sleep(std::time::Duration::from_millis(30));
            } else {
                return (r, addr);
            }
            // (the slot may belong to another shard by now)
            if let Some(v) = self.kv.cluster() {
                if let Some(p) = key_places(argv)
                    .first()
                    .and_then(|&k| v.owner(crate::cluster::slot(&argv[k])))
                    .and_then(|o| o.primary.clone())
                {
                    addr = p.addr();
                }
            }
        }
        let e = crate::proxy::err("TRYAGAIN the slot is moving to another shard, try again");
        (e, addr)
    }

    /// Sent to every primary: the first error, or the first reply.
    fn broadcast(&mut self, all: &[String], argv: &[Bytes]) -> Vec<u8> {
        if all.is_empty() {
            return crate::proxy::err("CLUSTERDOWN no shard has a primary");
        }
        // (one of them is told: the first, or the first error)
        let mut told = self.forward(&all[0], argv);
        for a in &all[1..] {
            let _held = self.holds(told.capacity());
            let r = self.forward(a, argv);
            if r.first() == Some(&b'-') && told.first() != Some(&b'-') {
                told = r;
            }
        }
        told
    }

    /// `SCRIPT KILL` and `FUNCTION KILL`: any shard may be the one that runs the script.
    fn kill_everywhere(&mut self, all: &[String], argv: &[Bytes]) -> Vec<u8> {
        let rs: Vec<Vec<u8>> = all.iter().map(|a| self.forward(a, argv)).collect();
        rs.iter()
            .find(|r| r.first() != Some(&b'-'))
            .or_else(|| rs.iter().find(|r| !r.starts_with(b"-NOTBUSY")))
            .or(rs.first())
            .cloned()
            .unwrap_or_else(|| crate::proxy::err("CLUSTERDOWN no shard has a primary"))
    }

    /// Scripts and functions through a proxy: a script goes to the shard of its keys, what loads or deletes them to
    /// every shard. A user who may only read runs them read-only there (the shards know the proxy, not the user).
    fn proxied_script(&mut self, v: &crate::cluster::View, name: &str, argv: &[Bytes]) -> Option<Vec<u8>> {
        use crate::cluster::Route;
        let all = crate::proxy::primaries(v);
        let any = |s: &mut Session| match all.first() {
            Some(a) => s.forward(a, argv),
            None => crate::proxy::err("CLUSTERDOWN no shard has a primary"),
        };
        if let Some(keys) = script_keys(name, argv) {
            let mut argv = argv.to_vec();
            if self.read_only && !name.ends_with("_ro") {
                argv[0].extend_from_slice(b"_ro");
            }
            let slots: Vec<u16> = keys.iter().map(|&i| crate::cluster::slot(&argv[i])).collect();
            let to = match v.route(&slots, true, false) {
                Route::Moved(_, a) => a,
                Route::Cross => {
                    return Some(crate::proxy::err(
                        "CROSSSLOT Keys in request don't hash to the same slot",
                    ))
                }
                Route::Down => return Some(crate::proxy::err("CLUSTERDOWN Hash slot not served")),
                // (no keys: any shard)
                Route::Here => match all.first() {
                    Some(a) => a.clone(),
                    None => return Some(crate::proxy::err("CLUSTERDOWN no shard has a primary")),
                },
            };
            let _held = self.holds(heap(&argv));
            return Some(self.forward(&to, &argv));
        }
        let sub = argv.get(1).map(|x| cmd::word(x)).unwrap_or_default();
        match (name, sub.as_str()) {
            ("function", "load" | "delete" | "flush" | "restore") | ("script", "load" | "flush") => {
                Some(self.broadcast(&all, argv))
            }
            ("function" | "script", "kill") => Some(self.kill_everywhere(&all, argv)),
            ("function" | "script", _) => Some(any(self)),
            _ => None,
        }
    }

    fn unwatch_upstream(&mut self) {
        self.watched = None;
        // (a shard may not answer: a wait as any other)
        let mut ups = std::mem::take(&mut self.ups);
        let waits = self.waits(0);
        ups.unwatch(&self.kv, &|| self.gone());
        drop(waits);
        self.ups = ups;
    }

    /// Ends a transaction of a proxy that is not run.
    fn drop_multi(&mut self) {
        (self.multi, self.multi_slot) = (None, None);
        self.watch = Default::default();
        self.unwatch_upstream();
    }

    fn raw(&self, r: &Reply) -> Vec<u8> {
        let mut out = Vec::new();
        resp::write(&mut out, r, self.v3);
        out
    }

    /// `WATCH`, `UNWATCH` and `EXEC` on a proxy; false: as anywhere.
    fn proxy_session(&mut self, name: &str, argv: &[Bytes], out: &mut Vec<Vec<u8>>) -> bool {
        let Some(v) = self.kv.cluster() else { return false };
        if let Some(raw) = self.proxied_script(&v, name, argv) {
            out.push(raw);
            return true;
        }
        match name {
            "watch" if argv.len() >= 2 && self.multi.is_none() => {
                let slots: Vec<u16> = argv[1..].iter().map(|k| crate::cluster::slot(k)).collect();
                let raw = match v.route(&slots, false, false) {
                    // (one shard runs the transaction)
                    crate::cluster::Route::Moved(s, _) if self.watched.as_ref().is_some_and(|w| w.slot != s) => {
                        crate::proxy::err("CROSSSLOT Keys in request don't hash to the same slot")
                    }
                    crate::cluster::Route::Moved(slot, a) => {
                        let (r, addr) = self.forward_to(&a, argv);
                        if r.first() != Some(&b'-') {
                            let conn = self.ups.conn_id(&addr, self.v3);
                            let same = self.watched.as_ref().is_none_or(|w| w.conn == conn);
                            // (what was watched on a connection that is gone may have changed)
                            let conn = conn.filter(|_| same);
                            self.watched = Some(Watched { slot, addr, conn });
                        }
                        r
                    }
                    crate::cluster::Route::Cross => {
                        crate::proxy::err("CROSSSLOT Keys in request don't hash to the same slot")
                    }
                    _ => crate::proxy::err("CLUSTERDOWN Hash slot not served"),
                };
                out.push(raw);
                true
            }
            "wait" => {
                let raw = self.wait_upstream(&v, argv);
                out.push(raw);
                true
            }
            "memory" if argv.len() >= 3 && eq(&argv[1], "usage") => {
                let raw = match v.route(&[crate::cluster::slot(&argv[2])], false, false) {
                    crate::cluster::Route::Moved(_, a) => self.forward(&a, argv),
                    crate::cluster::Route::Here => return false,
                    _ => crate::proxy::err("CLUSTERDOWN Hash slot not served"),
                };
                out.push(raw);
                true
            }
            "unwatch" if self.multi.is_none() => {
                self.unwatch_upstream();
                false
            }
            "reset" => {
                self.unwatch_upstream();
                false
            }
            "discard" if self.multi.is_some() => {
                // (the commands go before the wait)
                self.multi = Some(Default::default());
                self.unwatch_upstream();
                false
            }
            "exec" if self.multi.is_some() && self.multi_err => {
                self.multi = Some(Default::default());
                self.unwatch_upstream();
                false
            }
            "exec" if self.multi.is_some() => {
                let watched = self.watched.take();
                let addr = match (&watched, self.multi_slot) {
                    (Some(w), Some(s)) if w.slot != s => {
                        self.drop_multi();
                        out.push(crate::proxy::err(
                            "CROSSSLOT The watched keys and those of the transaction don't hash to the same slot",
                        ));
                        return true;
                    }
                    (w, slot) => match slot.or(w.as_ref().map(|w| w.slot)) {
                        // (no keys: it runs here, but where the scripts are)
                        None => match self.multi.iter().flatten().any(|c| runs_scripts(&cmd::word(&c[0]))) {
                            false => return false,
                            true => crate::proxy::primaries(&v).into_iter().next(),
                        },
                        Some(s) => v.owner(s).and_then(|o| o.primary.as_ref()).map(|p| p.addr()),
                    },
                };
                if let Some(w) = watched {
                    // (another node, or a new connection, does not know what was watched)
                    if addr.as_ref() != Some(&w.addr)
                        || w.conn.is_none()
                        || self.ups.conn_id(&w.addr, self.v3) != w.conn
                    {
                        self.drop_multi();
                        out.push(self.raw(&Reply::NilArray));
                        return true;
                    }
                    self.ups.same = true;
                }
                let Some(addr) = addr else {
                    self.drop_multi();
                    out.push(crate::proxy::err("CLUSTERDOWN Hash slot not served"));
                    return true;
                };
                let mut queued = self.multi.take().unwrap_or_default();
                // (the shard knows the proxy, not the user: see proxied_script)
                if self.read_only {
                    if let Some(no) = queued.iter().find_map(|c| self.refused(c)) {
                        self.drop_multi();
                        out.push(self.raw(&no));
                        return true;
                    }
                    for c in &mut queued {
                        let name = cmd::word(&c[0]);
                        if script_keys(&name, c).is_some() && !name.ends_with("_ro") {
                            c[0].extend_from_slice(b"_ro");
                        }
                    }
                }
                let mut cmds = vec![vec![b"MULTI".to_vec()]];
                // (what is about this connection, or this node, is not for that of the shard: it is done here, once the
                // transaction ran there)
                let mut own = Vec::new();
                for (i, c) in queued.into_iter().enumerate() {
                    match is_for_shard(&c) {
                        true => cmds.push(c),
                        false => own.push((i, c)),
                    }
                }
                cmds.push(vec![b"EXEC".to_vec()]);
                self.multi_slot = None;
                self.watch = Default::default();
                let raw = match self.upstream(&addr, &cmds) {
                    Ok(mut r) => r.pop().unwrap_or_default(),
                    Err(e) => crate::proxy::err(format!("CLUSTERDOWN the primary {addr} cannot be reached: {e}")),
                };
                let ran = raw.first() == Some(&b'*') && !raw.starts_with(b"*-");
                if own.is_empty() || !ran {
                    out.push(raw);
                    return true;
                }
                let own: Vec<(usize, Vec<u8>)> = own
                    .into_iter()
                    .map(|(i, c)| {
                        let r = self.own_of_exec(c);
                        (i, self.raw(&r))
                    })
                    .collect();
                let raw = crate::proxy::with_own(&raw, own.into_iter());
                out.push(raw.unwrap_or_else(|| crate::proxy::err("ERR a shard gave a reply that is cut short")));
                true
            }
            _ => false,
        }
    }

    /// A command of a transaction that a proxy runs itself, though a shard runs the rest.
    fn own_of_exec(&mut self, a: Vec<Bytes>) -> Reply {
        let name = cmd::word(&a[0]);
        if name.ends_with("subscribe") {
            return self.pubsub_queued(&name, a);
        }
        match self.session_cmd(&name, &a, &mut Vec::new()) {
            Some(r) => r,
            None => admin(&self.kv, &a, true).unwrap_or_else(|| unknown_command(&a)),
        }
    }

    /// The answer of a cluster node to a command whose keys are not its own (MOVED, CROSSSLOT); None: here.
    fn cluster_route(&mut self, v: &crate::cluster::View, name: &str, argv: &[Bytes]) -> Option<Reply> {
        use crate::cluster::Route;
        let slot = |i: usize| argv.get(i).map(|k| crate::cluster::slot(k));
        let (mut slots, write): (Vec<u16>, bool) = match script_keys(name, argv) {
            Some(k) => (k.into_iter().filter_map(slot).collect(), !name.ends_with("_ro")),
            // (commands of the session: a proxy runs them itself)
            None if name == "watch" && !self.kv.proxy.load(Ordering::Relaxed) => {
                ((1..argv.len()).filter_map(slot).collect(), false)
            }
            None if name == "memory" && argv.get(1).is_some_and(|s| cmd::eq(s, "usage")) => {
                (slot(2).into_iter().collect(), false)
            }
            None => {
                let spec = cmd::lookup(&argv[0])?;
                (spec.keys(argv).filter_map(slot).collect(), spec.write())
            }
        };
        if let Some(id) = self.importing.as_ref().filter(|_| !slots.is_empty()) {
            return self.kv.not_imported(id, &slots);
        }
        if slots.is_empty() || matches!(name, "exec" | "discard" | "multi") {
            return None;
        }
        if let Some(o) = slots.first().and_then(|&s| sort_elsewhere(name, argv, s)) {
            return Some(Reply::err(format!(
                "ERR {o} option of SORT denied in cluster mode when keys formed by the pattern may be in different slots."
            )));
        }
        if self.multi.is_some() {
            slots.extend(self.multi_slot);
        }
        match v.route(&slots, write, self.cluster_ro) {
            // (once the slot has its new owner, the answer is MOVED)
            Route::Here if write && slots.iter().any(|&s| self.kv.slot_moving(s)) => {
                Some(Reply::err("TRYAGAIN the slot is moving to another shard, try again"))
            }
            Route::Here => {
                if self.multi.is_some() {
                    self.multi_slot = slots.first().copied();
                }
                None
            }
            // (a proxy sends it on when it runs it)
            Route::Moved(s, _) if self.kv.proxy.load(Ordering::Relaxed) => {
                if self.multi.is_some() {
                    self.multi_slot = Some(s);
                }
                None
            }
            Route::Moved(s, a) => Some(Reply::err(format!("MOVED {s} {a}"))),
            // (a proxy splits these over the shards)
            Route::Cross
                if self.multi.is_none()
                    && self.kv.proxy.load(Ordering::Relaxed)
                    && matches!(name, "mget" | "mset" | "del" | "unlink" | "exists" | "touch") =>
            {
                None
            }
            Route::Cross => Some(Reply::err("CROSSSLOT Keys in request don't hash to the same slot")),
            Route::Down => Some(Reply::err("CLUSTERDOWN Hash slot not served")),
        }
    }

    fn handle(&mut self, argv: Vec<Bytes>, out: &mut Vec<u8>) -> Flow {
        crate::refuse::begin();
        if self.tracks {
            self.kv.ctl.begin(self.id);
        }
        let name = cmd::word(&argv[0]);
        // (the client's own slot: the registry of all clients is not locked for every command)
        {
            let mut l = self.last_cmd.lock().unwrap_or_else(|p| p.into_inner());
            // (one word of one line of CLIENT LIST, whatever a client that is not signed in sends)
            let shown = |w: &str| w.len() <= 64 && w.bytes().all(|b| b.is_ascii_graphic());
            match shown(&name) {
                true => name.clone_into(&mut l),
                false => "unknown".clone_into(&mut l),
            }
            // (container commands show their subcommand: client|list)
            if matches!(
                name.as_str(),
                "client"
                    | "config"
                    | "object"
                    | "memory"
                    | "script"
                    | "function"
                    | "command"
                    | "xinfo"
                    | "xgroup"
                    | "pubsub"
                    | "cluster"
                    | "acl"
                    | "latency"
                    | "slowlog"
                    | "module"
            ) {
                if let Some(sub) = argv.get(1).map(|x| cmd::word(x)).filter(|s| shown(s)) {
                    l.push('|');
                    l.push_str(&sub);
                }
            }
        }
        if !self.authed && !matches!(name.as_str(), "auth" | "hello" | "quit" | "reset") {
            self.reply(out, &Reply::err("NOAUTH Authentication required."));
            return Flow::Go;
        }
        let own = crate::others::of(&name);
        if let Some(o) = own.filter(|o| !o.takes(argv.len())) {
            o.counts.rejected.fetch_add(1, Ordering::Relaxed);
            if name == "exec" && self.multi.is_some() {
                // (the transaction ends with it, as it does in Redis)
                self.drop_multi();
                self.multi_err = false;
                let why = "EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command";
                self.reply(out, &Reply::err(why));
                return Flow::Go;
            }
            self.multi_err |= self.multi.is_some();
            self.reply(out, &cmd::wrong_args(o.name));
            return Flow::Go;
        }
        let running = self.kv.script_busy.load(Ordering::Relaxed);
        let most = if running { busy_threshold() } else { 0 };
        if let Some(busy) = (most > 0).then(|| self.kv.script_too_long(most)).flatten() {
            let sub = argv.get(1).map(|x| cmd::word(x)).unwrap_or_default();
            let allowed = match name.as_str() {
                "script" | "function" => matches!(sub.as_str(), "kill" | "stats"),
                "shutdown" | "auth" | "hello" | "quit" | "reset" | "multi" | "discard" | "watch" | "unwatch" => true,
                _ => false,
            };
            if !allowed {
                if name == "exec" && self.multi.is_some() {
                    // (the transaction ends with it, as it does in Redis)
                    self.drop_multi();
                    self.multi_err = false;
                    let why = "EXECABORT Transaction discarded because of: BUSY Redis is busy running a script.";
                    self.reply(out, &Reply::err(why));
                    return Flow::Go;
                }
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
        self.slots = self.kv.slots_gen.load(Ordering::Acquire);
        if let Some(v) = self.kv.cluster() {
            if let Some(r) = self.cluster_route(&v, &name, &argv) {
                if self.multi.is_some() {
                    self.multi_err = true;
                }
                self.reply(out, &r);
                return Flow::Go;
            }
        }
        let paused = self.kv.ctl.pause_on() && self.kv.ctl.paused_for(self.may_write(&name, &argv));
        if paused && !(self.flush(out) && self.wait_pause(&name, &argv)) {
            return Flow::Close;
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
            // (resharding: from the cluster's own user only)
            "ryntar.migrate" | "ryntar.dropslots" | "ryntar.clearslots" | "ryntar.unblock" | "ryntar.importing"
            | "ryntar.settle" | "ryntar.reindex"
                if self.cluster_peer || self.kv.cfg.auth.is_none() && self.kv.cluster().is_some() =>
            {
                let r = match name.as_str() {
                    "ryntar.importing" => {
                        self.importing = Some(argv.get(1).cloned().unwrap_or_default());
                        Reply::Ok
                    }
                    "ryntar.migrate" => crate::migrate::migrate(&self.kv, &argv),
                    "ryntar.settle" => crate::migrate::settle(&self.kv),
                    "ryntar.reindex" => crate::migrate::reindex(&self.kv, &argv),
                    "ryntar.dropslots" => crate::migrate::drop_slots(&self.kv, &argv),
                    "ryntar.clearslots" => crate::migrate::clear_slots(&self.kv, &argv),
                    _ => crate::migrate::unblock(&self.kv, &argv),
                };
                self.reply(out, &r);
                return Flow::Go;
            }
            // (a message published on another node of the cluster)
            "ryntar.publish" | "ryntar.sync" if argv.len() == 3 && !self.cluster_peer && self.kv.cfg.auth.is_some() => {
                self.reply(out, &Reply::err("NOPERM this command is for the nodes of the cluster"));
                return Flow::Go;
            }
            // (what its scripts answer is marked: [`crate::OF_SCRIPT`])
            "ryntar.proxy" if argv.len() == 1 => {
                self.from_proxy = true;
                self.reply(out, &Reply::Ok);
                return Flow::Go;
            }
            "ryntar.publish" if argv.len() == 3 => {
                let r = self.kv.not_of_sentinel(&argv[1]);
                let r = r.and_then(|_| self.kv.ps.publish(&argv[1], &argv[2]));
                self.reply(out, &r.map_or_else(|e| e, Reply::Int));
                return Flow::Go;
            }
            // (a node that restarted, or was chosen and has not taken over yet, may have less than its replicas: with
            // its keys they would lose theirs)
            "ryntar.sync"
                if argv.len() == 3 && self.kv.repl.replica.load(Ordering::Relaxed) && !self.kv.has_records(&argv) =>
            {
                self.reply(out, &Reply::err("NOTPRIMARY this node is not the primary"));
                return Flow::Go;
            }
            // a replica takes this connection over
            "ryntar.sync" if argv.len() == 3 => {
                if !self.flush(out) {
                    return Flow::Close;
                }
                let addr = self.sock.peer_addr().map(|a| a.to_string()).unwrap_or_default();
                if let Some(c) = self
                    .kv
                    .clients
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get_mut(&self.id)
                {
                    c.replica = true;
                }
                crate::replica::serve(&self.kv, &self.sock, self.id, addr, &argv[1], &argv[2]);
                return Flow::Close;
            }
            "subscribe" | "psubscribe" | "unsubscribe" | "punsubscribe" => {
                self.pubsub(&name, argv, out);
                // (CLIENT REPLY SKIP was for this command)
                self.is_silent();
                self.note_pubsub();
                return Flow::Go;
            }
            "ping" if subscribed && !self.v3 => {
                let msg = argv.get(1).cloned().unwrap_or_default();
                self.reply(out, &Reply::Array(vec![Reply::str("pong"), Reply::Bulk(msg)]));
                return Flow::Go;
            }
            _ => {}
        }
        if let Some(e) = self.refused(&argv) {
            count_rejected(&argv[0]);
            self.reply(out, &e);
            return Flow::Go;
        }
        if self.kv.proxy.load(Ordering::Relaxed) {
            // (the shard may take long: the replies before this one do not wait for it)
            if name == "wait" && !self.flush(out) {
                return Flow::Close;
            }
            match self.of_shards(&argv, out, |s, out| s.proxy_session(&name, &argv, out)) {
                Some(true) => return self.subscribe_queued(out),
                Some(false) => {}
                None => return Flow::Close,
            }
        }
        // (a data command is looked up first: it runs as a request of its own)
        let data = cmd::lookup(&argv[0]).is_some_and(|s| s.flags & cmd::INTERNAL == 0);
        let t0 = Instant::now();
        if let Some(r) = (!data).then(|| self.session_cmd(&name, &argv, out)).flatten() {
            if let Some(o) = own {
                o.counts.ran(&r, t0.elapsed());
                self.note_slow(&argv, t0.elapsed().as_micros() as u64);
            }
            self.reply(out, &r);
            return self.subscribe_queued(out);
        }
        let argv = if self.db != 0 && name == "memory" && argv.len() >= 3 {
            let mut v = argv;
            v[2] = crate::dbs::key(self.db, &v[2]);
            v
        } else {
            argv
        };
        if let Some(r) = (!data).then(|| admin(&self.kv, &argv, true)).flatten() {
            // (WAIT takes as long as it was told to)
            if let Some(o) = own {
                o.counts.ran(&r, t0.elapsed());
                if !name.starts_with("wait") {
                    self.note_slow(&argv, t0.elapsed().as_micros() as u64);
                }
            }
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
        if self.kv.proxy.load(Ordering::Relaxed) && arity_ok(spec, argv.len()) {
            // (the shard may take long: the replies before this one do not wait for it)
            if spec.flags & cmd::BLOCKING != 0 && block_timeout(&name, &argv).is_some() && !self.flush(out) {
                return Flow::Close;
            }
            match self.of_shards(&argv, out, |s, out| s.proxied(spec, &name, &argv, out)) {
                Some(true) => return Flow::Go,
                Some(false) => {}
                None => return Flow::Close,
            }
        }
        if spec.flags & cmd::BLOCKING != 0 && arity_ok(spec, argv.len()) {
            if let Some(t) = block_timeout(&name, &argv) {
                // replies before this one go out first: the client may wait long
                if !self.flush(out) {
                    return Flow::Close;
                }
                // (nothing of what it is told waits meanwhile)
                if self.tracks && !(self.tell(true, out) && self.flush(out)) {
                    return Flow::Close;
                }
                let t0 = Instant::now();
                self.live.blocked.store(true, Ordering::Relaxed);
                let r = self.block(spec, argv, t, &name);
                self.live.blocked.store(false, Ordering::Relaxed);
                return match r.map(|r| crate::dbs::unmap(&name, r)) {
                    Some(r) => {
                        spec.counts.ran(&r, t0.elapsed());
                        self.reply(out, &r);
                        Flow::Go
                    }
                    None => Flow::Close,
                };
            }
        }
        if spec.flags & cmd::WRITE != 0 && self.kv.repl.replica.load(Ordering::Relaxed) {
            count_rejected(&argv[0]);
            self.reply(
                out,
                &Reply::err("READONLY You can't write against a read only replica."),
            );
            return Flow::Go;
        }
        // (before it runs: a change that comes between the two would never be told)
        if self.tracks && spec.flags & cmd::WRITE == 0 && arity_ok(spec, argv.len()) {
            self.kv.ctl.read(self.id, spec.keys(&argv).map(|i| &argv[i]));
        }
        let t0 = Instant::now();
        if spec.name.contains('.') {
            self.deep.set(true);
        }
        let o = self.kv.run(&argv, &self.opts(false));
        let took = t0.elapsed();
        spec.counts.ran(&o.reply, took);
        self.note_slow(&argv, took.as_micros() as u64);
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
    fn block(&mut self, spec: &cmd::Spec, mut argv: Vec<Bytes>, t: u64, name: &str) -> Option<Reply> {
        /// The place in the queues, given back however the wait ends.
        struct Waiting {
            kv: Arc<Kv>,
            keys: Vec<Bytes>,
            id: u64,
            nokey: bool,
        }
        impl Drop for Waiting {
            fn drop(&mut self) {
                self.kv.blk.unregister(&self.keys, self.id, self.nokey);
            }
        }
        let deadline = (t > 0).then(|| Instant::now() + Duration::from_millis(t));
        // (the command, its keys, and those in the queues)
        let bytes = 4 * heap(&argv);
        if bytes > 4 << 10 && !self.may_hold(bytes) {
            return Some(Reply::err("OOM too much is held for clients that wait"));
        }
        let timeout_reply = Reply::NilArray;
        let kv = self.kv.clone();
        // (what an answer depends on beside the keys)
        let place = || {
            let on = |b: &std::sync::atomic::AtomicBool| b.load(Ordering::Relaxed);
            (
                kv.slots_gen.load(Ordering::Acquire),
                on(&kv.cluster_on),
                on(&kv.proxy),
                on(&kv.repl.replica),
                kv.no_writes().is_some(),
            )
        };
        let mut waiting: Option<Waiting> = None;
        // The places of the keys in the command, in the order of the keys.
        let mut sorted: Vec<u32> = Vec::new();
        // (the next try is with every key, not only with those that were written)
        let mut whole = true;
        // (some of those it just tried, to be tried without the others)
        let mut only: Vec<Arc<[u8]>> = Vec::new();
        loop {
            // (the server ended it: an element taken now would go nowhere)
            if waiting.is_some() && (self.conn.is_dead() || rdb_common::holders::is_ended()) {
                return None;
            }
            let ((seen, woken), here) = (kv.blk.asked(self.id), place());
            // (there was nothing at the others, and there still is: a write costs what its keys do, however many more this
            // client waits for)
            let woken = woken.map(|k| [k, std::mem::take(&mut only)].concat());
            let woken = woken.filter(|k| !whole && !k.is_empty());
            let part = woken.as_ref().and_then(|k| of_keys(name, &argv, &sorted, k));
            let tries = part.as_ref().unwrap_or(&argv);
            whole = waiting.is_none();
            // (the slot may have gone to another shard, or begun to, meanwhile: also while the replies before this
            // command waited for the disk or a replica)
            self.slots = kv.slots_gen.load(Ordering::Acquire);
            let elsewhere = match kv.cluster() {
                Some(v) if !kv.proxy.load(Ordering::Relaxed) => self.cluster_route(&v, name, tries),
                _ => None,
            };
            // (what is said of slots that move changes with no write to the keys: it is asked again and again)
            let mut again = false;
            if let Some(r) = elsewhere {
                again = matches!(&r, Reply::Err(e) if e.starts_with("TRYAGAIN"));
                if !again {
                    return Some(r);
                }
            }
            if !again {
                let o = kv.run(tries, &self.opts(true));
                // (a key that changed type while the client waited does not wake it: Redis serves only the
                // keys of the type it waits for)
                let of_type = waiting
                    .as_ref()
                    .filter(|_| o.reply.is_wrongtype())
                    .and_then(|w| match (&part, &woken) {
                        (Some(_), Some(k)) => self.of_its_type(k, &argv, name),
                        _ => self.of_its_type(&w.keys, &argv, name),
                    });
                let wrong = of_type.is_some();
                let moved = waiting.is_some() && matches!(&o.reply, Reply::Err(e) if e.starts_with("TRYAGAIN"));
                if !o.would_block && !wrong && !moved {
                    self.seq = self.seq.max(o.seq);
                    return Some(o.reply);
                }
                again = moved;
                if let Some(r) = o.retry_as.filter(|_| part.is_none()) {
                    argv = r;
                }
                only = of_type.unwrap_or_default();
            }
            whole |= again;
            kv.blk.tried(self.id, seen);
            if waiting.is_none() {
                let long = |i: usize| size_of::<Bytes>() + argv[i].len();
                if let Err(e) = crate::refuse::fits(spec.keys(&argv).map(long).sum()) {
                    return Some(Reply::Err(e));
                }
                // (it waits for the list it takes from, and stands in nobody's way at the one it puts to)
                let all = match name {
                    "blmove" | "brpoplpush" => 1,
                    _ => usize::MAX,
                };
                // (a key that is there twice is waited for once: each stands in a line of its own)
                let mut known = std::collections::HashSet::new();
                let keys = spec.keys(&argv).take(all).filter(|i| known.insert(argv[*i].as_slice()));
                let keys: Vec<Bytes> = keys.map(|i| argv[i].clone()).collect();
                sorted = spec.keys(&argv).map(|i| i as u32).collect();
                sorted.sort_unstable_by(|a, b| argv[*a as usize].cmp(&argv[*b as usize]));
                let nokey = name == "xreadgroup";
                let line = match name {
                    "xread" => Line::READERS,
                    // (`GROUP name consumer` may stand anywhere before the keys)
                    "xreadgroup" => Line::group(cmd::stream::group_of(&argv)),
                    n if n.starts_with("bz") => Line::ZSETS,
                    _ => Line::LISTS,
                };
                if let Err(e) = kv.blk.register(&keys, self.id, line, nokey) {
                    return Some(Reply::Err(e));
                }
                waiting = Some(Waiting {
                    kv: kv.clone(),
                    keys,
                    id: self.id,
                    nokey,
                });
                // (once more: a write just before did not know of this client)
                continue;
            }
            if !only.is_empty() {
                continue;
            }
            // (the command runs again after a write to its keys, or when the keys are elsewhere: not before. The rest is
            // looked at from time to time)
            loop {
                let left = match deadline {
                    Some(d) => {
                        let now = Instant::now();
                        if now >= d {
                            return Some(timeout_reply);
                        }
                        d - now
                    }
                    None => Duration::from_millis(100),
                };
                if let Some(err) = kv.blk.take_unblock(self.id) {
                    return Some(if err {
                        Reply::err("UNBLOCKED client unblocked via CLIENT UNBLOCK")
                    } else {
                        timeout_reply
                    });
                }
                if kv.stop.load(Ordering::Relaxed) {
                    return Some(timeout_reply);
                }
                if self.gone() {
                    return None;
                }
                let _waits = self.waits(bytes);
                let woken = kv.blk.wait(self.id, left.min(Duration::from_millis(100)));
                let moved = place() != here;
                whole |= moved;
                if woken || again || moved {
                    break;
                }
            }
        }
    }

    /// The keys of the type that a blocked client waits for, after one of `keys` had another: that one may be gone again
    /// by now, which is why nothing is concluded from what the keys are at this moment: with none left the client waits on.
    /// None: the error is for the client, as it is about something else.
    fn of_its_type<K: AsRef<[u8]>>(&self, keys: &[K], argv: &[Bytes], name: &str) -> Option<Vec<Arc<[u8]>>> {
        let want = match name {
            "blmove" | "brpoplpush" | "blpop" | "brpop" | "blmpop" => "list",
            "bzpopmin" | "bzpopmax" | "bzmpop" => "zset",
            "xread" => "stream",
            // (XREADGROUP gets the error: its group is gone with the stream)
            _ => return None,
        };
        let type_of = |k: &[u8]| match self.kv.call(vec![b"TYPE".to_vec(), k.to_vec()]) {
            Reply::Simple(t) => t,
            _ => String::new(),
        };
        let good: Vec<Arc<[u8]>> = keys
            .iter()
            .map(AsRef::as_ref)
            .filter(|k| type_of(k) == want)
            .map(Into::into)
            .collect();
        // (there is something to take, and where it goes to is no list. The source may have been the one of another type a
        // moment ago: then it is tried again)
        if matches!(name, "blmove" | "brpoplpush") && !good.is_empty() {
            let to = type_of(&argv[2]);
            if to != want && to != "none" {
                return None;
            }
        }
        Some(good)
    }

    /// The client closed the connection (checked while it waits).
    fn gone(&self) -> bool {
        if self.conn.is_dead() || rdb_common::holders::is_ended() {
            return true;
        }
        match peek(&self.sock) {
            Ok(0) => true,
            // (what it sent before it went stands before the end)
            Ok(_) => has_ended(&self.sock),
            Err(e) => !matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted),
        }
    }

    /// What `CLIENT LIST` shows of this connection.
    fn note_state(&self) {
        let queued = self.multi.as_ref().map_or(0, |q| q.len() + 1);
        self.live.multi.store(queued, Ordering::Relaxed);
        self.live.watch.store(self.watch.len(), Ordering::Relaxed);
    }

    /// Notes a command that took long.
    fn note_slow(&self, argv: &[Bytes], us: u64) {
        if crate::slowlog::is_slow(us) {
            let clients = self.kv.clients.lock().unwrap_or_else(|p| p.into_inner());
            let who = clients
                .get(&self.id)
                .map(|c| (c.addr.clone(), c.name.clone()))
                .unwrap_or_default();
            drop(clients);
            self.kv.slow.note(argv, us, who);
        }
    }

    /// Whether the client has had its time to say who it is: places are few, and those who need none could take them all.
    fn too_long_unknown(&self, since: Instant) -> bool {
        let since = since.elapsed();
        if self.authed || since < Duration::from_secs(3) {
            return false;
        }
        let open = self.kv.clients.lock().unwrap_or_else(|p| p.into_inner()).len();
        since > Duration::from_secs(30) || open >= self.kv.cfg.maxclients.div_ceil(4) * 3
    }

    /// Why a user who may only read cannot run a command: it writes, or changes the server or other clients.
    fn refused(&self, argv: &[Bytes]) -> Option<Reply> {
        if !self.read_only || !needs_writer(argv) {
            return None;
        }
        let mut name = cmd::word(&argv[0]);
        let of = ["config", "client", "script", "function", "slowlog", "latency"];
        if of.contains(&name.as_str()) {
            name = format!("{name}|{}", argv.get(1).map(|x| cmd::word(x)).unwrap_or_default());
        }
        Some(Reply::err(format!(
            "NOPERM User has no permissions to run the '{name}' command"
        )))
    }

    fn queue(&mut self, argv: Vec<Bytes>, out: &mut Vec<u8>) -> Flow {
        let known = cmd::lookup(&argv[0]).filter(|s| s.flags & cmd::INTERNAL == 0);
        let err = match known {
            _ if self.read_only && self.refused(&argv).is_some() => self.refused(&argv),
            Some(spec) if !arity_ok(spec, argv.len()) => Some(cmd::wrong_args(spec.name)),
            // (a proxy holds no keys itself: the shard runs the transaction)
            Some(spec)
                if spec.write()
                    && self.kv.repl.replica.load(Ordering::Relaxed)
                    && !self.kv.proxy.load(Ordering::Relaxed) =>
            {
                Some(Reply::err("READONLY You can't write against a read only replica."))
            }
            Some(spec) if self.kv.proxy.load(Ordering::Relaxed) && is_of_all_keys(spec.name) => Some(Reply::err(
                format!("ERR '{}' is not served by the kv proxy inside a transaction", spec.name),
            )),
            Some(_) => None,
            // (each shard has its own: one of them would get it)
            None if self.kv.proxy.load(Ordering::Relaxed) && is_of_all_scripts(&argv) => Some(Reply::err(format!(
                "ERR '{}|{}' is not served by the kv proxy inside a transaction",
                cmd::word(&argv[0]),
                cmd::word(&argv[1])
            ))),
            None if is_other_command(&argv[0]) => None,
            None => Some(unknown_command(&argv)),
        };
        // (as much as one client may have the server hold)
        // (with its place in the tables of EXEC, and a short reply)
        let size = 200 + argv.iter().map(|x| 32 + x.len()).sum::<usize>();
        let queued = self
            .multi
            .as_ref()
            .filter(|q| !q.is_empty())
            .map_or(0, |_| self.multi_bytes)
            + size;
        let err = err.or_else(|| {
            (queued > cmd::max_reply().saturating_mul(2)).then(|| {
                if let Some(q) = self.multi.as_mut() {
                    *q = Vec::new();
                }
                Reply::err("ERR the commands of the transaction take too much memory")
            })
        });
        let err = err.or_else(|| crate::refuse::kept(size).err());
        // (the queue grows by doubling: the one of twice the size is there beside it)
        let grows = self.multi.as_ref().filter(|q| q.len() == q.capacity());
        let grows = grows.map_or(0, |q| 2 * q.len() * std::mem::size_of::<Vec<Bytes>>());
        let err = err.or_else(|| crate::refuse::fits(grows).map_err(Reply::Err).err());
        match err {
            Some(e) => {
                self.multi_err = true;
                self.reply(out, &e);
            }
            None => {
                self.multi_bytes = queued;
                if let Some(q) = self.multi.as_mut() {
                    q.push(argv);
                }
                self.reply(out, &Reply::Simple("QUEUED".into()));
            }
        }
        Flow::Go
    }

    fn exec(&mut self, out: &mut Vec<u8>) -> Reply {
        let Some(mut q) = self.multi.take() else {
            return Reply::err("ERR EXEC without MULTI");
        };
        let watch: Vec<(Bytes, u64)> = std::mem::take(&mut self.watch).into_iter().collect();
        if std::mem::take(&mut self.multi_err) {
            return Reply::err("EXECABORT Transaction discarded because of previous errors.");
        }
        let writes = q.iter().any(|c| self.may_write(&cmd::word(&c[0]), c));
        // (the slot of the transaction moved, or began to, after its commands were queued)
        if let (Some(sl), Some(v)) = (self.multi_slot.take(), self.kv.cluster()) {
            match v.route(&[sl], writes, self.cluster_ro) {
                crate::cluster::Route::Here if writes && self.kv.slot_moving(sl) => {
                    return Reply::err("TRYAGAIN the slot is moving to another shard, try again");
                }
                crate::cluster::Route::Moved(s, a) => return Reply::err(format!("MOVED {s} {a}")),
                crate::cluster::Route::Down => return Reply::err("CLUSTERDOWN Hash slot not served"),
                _ => {}
            }
        }
        // (there may be millions of them, and once the first has run none of this can be refused)
        let tables = crate::refuse::run(|| {
            crate::refuse::room(q.len().saturating_mul(100));
            let names: Vec<String> = q.iter().map(|c| cmd::word(&c[0])).collect();
            (names, Vec::<Reply>::with_capacity(q.len()))
        });
        let (names, mut replies) = match tables {
            Ok(t) => t,
            Err(e) => return e,
        };
        let kv = self.kv.clone();
        // (the replies are held together: past the limit of one, the commands run and their replies are errors)
        let mut room = cmd::Room::new();
        let grows = q
            .iter()
            .any(|a| cmd::lookup(&a[0]).is_some_and(|s| s.flags & cmd::DENYOOM != 0) || is_script_cmd(a));
        let o = self.opts(false);
        let n = q.len();
        // (a snapshot has all of the transaction, or nothing: it begins after it)
        let mut snapshot = None;
        // (all of it runs under one lock of every key and is one record of the journal: nobody sees a part of it, and the
        // watched keys are looked at once)
        let mut step = |n: usize| {
            // (each runs once; the queue goes as it does)
            let mut a = std::mem::take(&mut q[n]);
            let name = names[n].as_str();
            // (AUTH before it may have made the client another user)
            if let Some(no) = self.refused(&a) {
                count_rejected(&a[0]);
                return crate::Step::Done(no);
            }
            if let Some(s) = cmd::lookup(&a[0]) {
                let a = if arity_ok(s, a.len()) {
                    crate::dbs::map(self.db, s, a)
                } else {
                    a
                };
                return crate::Step::Data(a, self.db);
            }
            if let Some(o) = crate::others::of(name) {
                o.counts.calls.fetch_add(1, Ordering::Relaxed);
            }
            crate::Step::Done(match name {
                n if is_script(n) => return crate::Step::Script(a, self.db, self.read_only),
                "info" | "function" | "cluster" => return crate::Step::Held(a),
                "memory" => {
                    if self.db != 0 && a.len() >= 3 {
                        a[2] = crate::dbs::key(self.db, &a[2]);
                    }
                    return crate::Step::Held(a);
                }
                // (in a transaction it says how many there are and does not wait)
                "wait" => wait(&self.kv, &a, Some(Duration::ZERO), &|| false),
                "waitaof" => waitaof(&self.kv, &a, &|| true),
                "subscribe" | "psubscribe" | "unsubscribe" | "punsubscribe" => self.pubsub_queued(name, a),
                "bgsave" | "bgrewriteaof" if self.kv.aof.is_some() => {
                    snapshot = Some(a);
                    Reply::Simple(
                        match name {
                            "bgsave" => "Background saving scheduled",
                            _ => "Background append only file rewriting scheduled",
                        }
                        .into(),
                    )
                }
                _ => match self.session_cmd(name, &a, out) {
                    Some(r) => r,
                    None => admin(&self.kv, &a, true).unwrap_or_else(|| unknown_command(&a)),
                },
            })
        };
        let (ran, seq) = kv.run_multi((n, &mut replies), &mut step, (grows, writes), &watch, &mut room, &o);
        self.seq = self.seq.max(seq);
        if !ran {
            return Reply::NilArray;
        }
        for (r, n) in replies.iter_mut().zip(&names) {
            *r = crate::dbs::unmap(n, std::mem::replace(r, Reply::Nil));
        }
        if let Some(Reply::Err(e)) = snapshot.and_then(|a| admin(&kv, &a, true)) {
            crate::rdb_log(&format!("kv: the snapshot a transaction asked for: {e}"));
        }
        Reply::Array(replies)
    }

    /// The tables of the subscriptions have to fit before the first is made, however many there are.
    fn pubsub(&mut self, name: &str, argv: Vec<Bytes>, out: &mut Vec<u8>) {
        let pattern = name.starts_with('p');
        let unsub = name.contains("unsub");
        if argv.len() == 1 {
            if !unsub {
                self.reply(out, &cmd::wrong_args(name));
                return;
            }
            // (all there are)
            let mut any = false;
            while let Some(t) = match pattern {
                true => self.psubs.pop_first(),
                false => self.subs.pop_first(),
            } {
                any = true;
                self.sub_bytes = self.sub_bytes.saturating_sub(NAME + t.len());
                self.unsubscribe(name, t, pattern, out);
            }
            if !any {
                let n = (self.subs.len() + self.psubs.len()) as i64;
                self.push(out, vec![Reply::str(name), Reply::Nil, Reply::Int(n)]);
            }
            return;
        }
        if !unsub {
            let ps = &self.kv.ps;
            let bytes = argv.iter().map(Vec::len).sum();
            if let Err(e) = crate::refuse::kept(ps.room(argv.len(), bytes)) {
                self.reply(out, &e);
                return;
            }
        }
        for t in argv.into_iter().skip(1) {
            if unsub {
                let was = match pattern {
                    true => self.psubs.remove(&t),
                    false => self.subs.remove(&t),
                };
                if was {
                    self.sub_bytes = self.sub_bytes.saturating_sub(NAME + t.len());
                }
                self.unsubscribe(name, t, pattern, out);
                continue;
            }
            let new = match pattern {
                true => self.psubs.insert(t.clone()),
                false => self.subs.insert(t.clone()),
            };
            if new {
                self.sub_bytes += NAME + t.len();
            }
            let n = (self.subs.len() + self.psubs.len()) as i64;
            self.push(out, vec![Reply::str(name), Reply::Bulk(t.clone()), Reply::Int(n)]);
            // (who has the confirmation gets every message from then on, and none before it)
            let told = std::mem::take(out);
            if !self.flush(out) {
                return;
            }
            let _waits = self.waits(told.len());
            self.conn.send_then(&told, || match pattern {
                true => self.kv.ps.psubscribe(&t, &self.conn),
                false => self.kv.ps.subscribe(&t, &self.conn),
            });
        }
    }

    /// [`Session::pubsub`] in a transaction: the subscriptions begin when the reply of EXEC is there
    /// ([`Session::subscribe_queued`]).
    fn pubsub_queued(&mut self, name: &str, argv: Vec<Bytes>) -> Reply {
        let pattern = name.starts_with('p');
        let unsub = name.contains("unsub");
        if argv.len() == 1 && !unsub {
            return cmd::wrong_args(name);
        }
        if !unsub {
            let bytes = argv.iter().map(Vec::len).sum();
            if let Err(e) = crate::refuse::kept(self.kv.ps.room(argv.len(), bytes)) {
                return e;
            }
        }
        let all = argv.len() == 1;
        let names: Vec<Bytes> = match (all, pattern) {
            (false, _) => argv.into_iter().skip(1).collect(),
            (true, true) => self.psubs.iter().cloned().collect(),
            (true, false) => self.subs.iter().cloned().collect(),
        };
        let mut told = Vec::with_capacity(names.len().max(1));
        for mut t in names {
            let mine = if pattern { &mut self.psubs } else { &mut self.subs };
            let size = NAME + t.len();
            if !unsub {
                if mine.insert(t.clone()) {
                    self.sub_bytes += size;
                    self.queued_subs.insert((pattern, t.clone()));
                }
            } else if mine.remove(&t) {
                self.sub_bytes = self.sub_bytes.saturating_sub(size);
                let queued = (pattern, t);
                self.queued_subs.remove(&queued);
                t = queued.1;
                match pattern {
                    true => self.kv.ps.punsubscribe(&t, self.id),
                    false => self.kv.ps.unsubscribe(&t, self.id),
                }
            }
            let n = (self.subs.len() + self.psubs.len()) as i64;
            told.push(Reply::Push(vec![Reply::str(name), Reply::Bulk(t), Reply::Int(n)]));
        }
        if told.is_empty() {
            let n = (self.subs.len() + self.psubs.len()) as i64;
            told.push(Reply::Push(vec![Reply::str(name), Reply::Nil, Reply::Int(n)]));
        }
        self.note_pubsub();
        Reply::Several(told)
    }

    /// After the reply of EXEC, which is at the end of `out`: what the transaction subscribed to.
    fn subscribe_queued(&mut self, out: &mut Vec<u8>) -> Flow {
        let subs = std::mem::take(&mut self.queued_subs);
        if subs.is_empty() {
            return Flow::Go;
        }
        let told = std::mem::take(out);
        if !self.flush(out) {
            return Flow::Close;
        }
        let _waits = self.waits(told.len());
        let sent = self.conn.send_then(&told, || {
            for (pattern, t) in &subs {
                match pattern {
                    true => self.kv.ps.psubscribe(t, &self.conn),
                    false => self.kv.ps.subscribe(t, &self.conn),
                }
            }
        });
        match sent {
            true => Flow::Go,
            false => Flow::Close,
        }
    }

    /// Whether this client has subscriptions, as others see it.
    fn note_pubsub(&self) {
        let any = !self.subs.is_empty() || !self.psubs.is_empty();
        self.conn.subscribed.store(any, Ordering::Relaxed);
        self.live.subs.store(self.subs.len(), Ordering::Relaxed);
        self.live.psubs.store(self.psubs.len(), Ordering::Relaxed);
        let mut clients = self.kv.clients.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(c) = clients.get_mut(&self.id) {
            c.pubsub = any;
        }
    }

    fn unsubscribe(&mut self, name: &str, t: Bytes, pattern: bool, out: &mut Vec<u8>) {
        if pattern {
            self.kv.ps.punsubscribe(&t, self.id);
        } else {
            self.kv.ps.unsubscribe(&t, self.id);
        }
        let n = (self.subs.len() + self.psubs.len()) as i64;
        self.push(out, vec![Reply::str(name), Reply::Bulk(t), Reply::Int(n)]);
        if out.len() > LONG {
            self.flush(out);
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
                self.wrong = 0;
                self.authed = true;
                self.read_only = !can_write;
                self.cluster_peer = can_write
                    && self
                        .kv
                        .cluster_auth
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .as_ref()
                        .is_some_and(|(u, _)| u == user);
                if let Some(c) = self
                    .kv
                    .clients
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get_mut(&self.id)
                {
                    c.user = user.to_string();
                }
                true
            }
            None => {
                self.wrong += 1;
                // (a password is guessed by many tries: each group of them costs a connection)
                self.close_after |= self.wrong >= 10;
                let who = self.sock.peer_addr().map(|a| a.to_string()).unwrap_or_default();
                note_wrong(&who, user);
                false
            }
        }
    }

    /// Commands about this connection, run as [`served`] does; None when `name` is not one of them.
    fn session_cmd(&mut self, name: &str, a: &[Bytes], out: &mut Vec<u8>) -> Option<Reply> {
        match name {
            // (these are made of commands, or go through the interpreter, and see to it themselves)
            "exec" | "script" | "function" => return self.session_cmd_in(name, a, out),
            n if is_script(n) => return self.session_cmd_in(name, a, out),
            _ => {}
        }
        let changes = match name {
            "client" => a.get(1).is_some_and(|x| {
                [
                    "setname", "setinfo", "kill", "pause", "unpause", "unblock", "tracking", "caching", "reply",
                    "no-evict", "no-touch",
                ]
                .iter()
                .any(|w| eq(x, w))
            }),
            n => matches!(
                n,
                "auth" | "hello" | "select" | "reset" | "multi" | "discard" | "unwatch"
            ),
        };
        // (what stays with the client: its names and prefixes, the keys it watches)
        let stays = match name {
            "watch" | "hello" => true,
            "client" => a
                .get(1)
                .is_some_and(|x| ["tracking", "setname", "setinfo"].iter().any(|w| eq(x, w))),
            _ => false,
        };
        if stays {
            let bytes = a.iter().map(|x| 3 * x.len() + 300).sum();
            if let Err(e) = crate::refuse::kept(bytes) {
                return Some(e);
            }
        }
        let r = served(a, changes, || self.session_cmd_in(name, a, out));
        if stays || name == "reset" {
            let clients = self.kv.clients.lock().unwrap_or_else(|p| p.into_inner());
            self.names = clients
                .get(&self.id)
                .map_or(0, |c| c.name.capacity() + c.lib_name.capacity() + c.lib_ver.capacity());
        }
        r
    }

    fn session_cmd_in(&mut self, name: &str, a: &[Bytes], out: &mut Vec<u8>) -> Option<Reply> {
        let s = text;
        Some(match name {
            "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "fcall" | "fcall_ro" => {
                self.deep.set(true);
                let o = Opts {
                    marks: self.from_proxy,
                    ..self.opts(false)
                };
                // (who may only read cannot end a script either, and one that runs holds up all others)
                const READERS: Duration = Duration::from_secs(5);
                let r = match self.read_only {
                    true => {
                        let end = Instant::now() + READERS;
                        let end = crate::call_end().map_or(end, |e| e.min(end));
                        crate::until(end, || self.kv.script(a, &o))
                    }
                    false => self.kv.script(a, &o),
                };
                self.seq = self.seq.max(r.seq);
                r.reply
            }
            "wait" => {
                // (the replies before it go out first: the client may wait long)
                if !self.flush(out) {
                    return Some(Reply::Int(0));
                }
                let _waits = self.waits(0);
                wait(&self.kv, a, None, &|| self.gone())
            }
            "script" => self.kv.script_cmd(a),
            "function" => {
                let sub = a.get(1).map(|x| cmd::word(x)).unwrap_or_default();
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
            "cluster" => crate::cluster::command(&self.kv, a, None),
            "sentinel" => crate::sentinel::command(&self.kv, a),
            "readonly" | "readwrite" | "asking" => {
                if a.len() != 1 {
                    cmd::wrong_args(name)
                } else if self.kv.cluster().is_none() {
                    Reply::err("ERR This instance has cluster support disabled")
                } else {
                    match name {
                        "readonly" => self.cluster_ro = true,
                        "readwrite" => self.cluster_ro = false,
                        _ => {}
                    }
                    Reply::Ok
                }
            }
            "select" if self.kv.cluster().is_some() && a.len() == 2 && a[1] != b"0" => {
                Reply::err("ERR SELECT is not allowed in cluster mode")
            }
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
                self.watch = Default::default();
                for c in std::mem::take(&mut self.subs) {
                    self.kv.ps.unsubscribe(&c, self.id);
                }
                for p in std::mem::take(&mut self.psubs) {
                    self.kv.ps.punsubscribe(&p, self.id);
                }
                self.sub_bytes = 0;
                self.v3 = false;
                self.conn.v3.store(false, Ordering::Relaxed);
                self.authed = self.kv.cfg.auth.is_none();
                self.read_only = false;
                self.cluster_peer = false;
                self.cluster_ro = false;
                self.reply_off.set(false);
                self.reply_skip.set(0);
                self.kv.ctl.untrack(self.id);
                (self.tracks, self.prefixes) = (false, 0);
                self.db = 0;
                if let Some(c) = self
                    .kv
                    .clients
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get_mut(&self.id)
                {
                    c.db = 0;
                    c.name.clear();
                    c.proto = 2;
                    c.user = "default".into();
                    c.pubsub = false;
                }
                Reply::Simple("RESET".into())
            }
            "multi" => {
                if self.multi.is_some() {
                    Reply::err("ERR MULTI calls can not be nested")
                } else {
                    self.multi = Some(Vec::new());
                    self.multi_slot = None;
                    Reply::Ok
                }
            }
            "exec" => {
                self.deep.set(true);
                let r = self.exec(out);
                self.kv.blk.settle();
                r
            }
            "discard" => {
                if self.multi.take().is_none() {
                    Reply::err("ERR DISCARD without MULTI")
                } else {
                    self.multi_err = false;
                    self.watch = Default::default();
                    Reply::Ok
                }
            }
            "watch" => {
                if self.multi.is_some() {
                    Reply::err("ERR WATCH inside MULTI is not allowed")
                } else if a.len() < 2 {
                    cmd::wrong_args("watch")
                } else {
                    if self.watch.is_empty() {
                        self.watch_bytes = 0;
                    }
                    for k in &a[1..] {
                        let k = crate::dbs::key(self.db, k);
                        if !self.watch.contains_key(&k) {
                            let v = self.kv.version(&k);
                            self.watch_bytes += NAME + k.len();
                            self.watch.insert(k, v);
                        }
                    }
                    // (a FLUSHALL touches only the watched keys it removes, as in Redis 7: the versions show it)
                    Reply::Ok
                }
            }
            "unwatch" => {
                self.watch = Default::default();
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
                let (u, p) = (text(&a[i + 1]), text(&a[i + 2]));
                if self.kv.cfg.auth.is_some() && !self.try_auth(&u, &p) {
                    return Reply::err("WRONGPASS invalid username-password pair or user is disabled.");
                }
                i += 3;
            } else if eq(&a[i], "setname") && i + 1 < a.len() {
                let n = text(&a[i + 1]);
                if n.bytes().any(|c| c <= b' ' || c > b'~') {
                    return Reply::err("ERR Client names cannot contain spaces, newlines or special characters.");
                }
                setname = Some(n);
                i += 2;
            } else {
                return Reply::err(format!("ERR Syntax error in HELLO option '{}'", text(&a[i])));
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
            (
                s("mode"),
                // (the clients of a proxy need not know the shards)
                s(
                    match self.kv.cluster().is_some() && !self.kv.proxy.load(Ordering::Relaxed) {
                        true => "cluster",
                        false => "standalone",
                    },
                ),
            ),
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

    /// CLIENT KILL addr, or CLIENT KILL with filters (ID, TYPE, USER, ADDR, LADDR, SKIPME, MAXAGE).
    fn client_kill(&mut self, a: &[Bytes]) -> Reply {
        let st = text;
        let old = a.len() == 3;
        let (mut id, mut kind, mut user, mut addr, mut laddr) = (None, None, None, None, None);
        let (mut skipme, mut maxage) = (true, None::<u64>);
        if old {
            addr = Some(st(&a[2]));
        } else {
            let mut i = 2;
            while i < a.len() {
                if i + 1 >= a.len() {
                    return cmd::syntax();
                }
                let v = &a[i + 1];
                match cmd::word(&a[i]).as_str() {
                    "id" => match crate::num::parse_i64(v) {
                        Some(n) if n > 0 => id = Some(n as u64),
                        _ => return Reply::err("ERR client-id should be greater than 0"),
                    },
                    "type" => match client_type(v) {
                        Ok(k) => kind = Some(k),
                        Err(e) => return e,
                    },
                    "user" => {
                        let u = st(v);
                        let known = u == "default"
                            || self
                                .kv
                                .clients
                                .lock()
                                .unwrap_or_else(|p| p.into_inner())
                                .values()
                                .any(|c| c.user == u);
                        if !known {
                            return Reply::err(format!("ERR No such user '{u}'"));
                        }
                        user = Some(u);
                    }
                    "addr" => addr = Some(st(v)),
                    "laddr" => laddr = Some(st(v)),
                    "skipme" => match cmd::word(v).as_str() {
                        "yes" => skipme = true,
                        "no" => skipme = false,
                        _ => return cmd::syntax(),
                    },
                    "maxage" => match crate::num::parse_i64(v) {
                        Some(n) if n >= 0 => maxage = Some(n as u64),
                        Some(_) => return Reply::err("ERR maxage should be greater than 0"),
                        None => return Reply::err("ERR value is not an integer or out of range"),
                    },
                    _ => return cmd::syntax(),
                }
                i += 2;
            }
        }
        let now = crate::aof::now_secs();
        let victims: Vec<u64> = {
            let clients = self.kv.clients.lock().unwrap_or_else(|p| p.into_inner());
            clients
                .iter()
                .filter(|(cid, c)| {
                    (!skipme || **cid != self.id || old)
                        && id.is_none_or(|x| x == **cid)
                        && kind.is_none_or(|x| x == c.kind())
                        && user.as_deref().is_none_or(|x| x == c.user)
                        && addr.as_deref().is_none_or(|x| x == c.addr)
                        && laddr.as_deref().is_none_or(|x| x == c.laddr)
                        && maxage.is_none_or(|m| now.saturating_sub(c.created) >= m)
                })
                .map(|(cid, _)| *cid)
                .collect()
        };
        for v in &victims {
            if *v == self.id {
                self.close_after = true;
                continue;
            }
            if let Some(c) = self.kv.ctl.conn(*v) {
                c.kill();
            }
            self.kv.clients.lock().unwrap_or_else(|p| p.into_inner()).remove(v);
        }
        if old {
            if victims.is_empty() {
                Reply::err("ERR No such client")
            } else {
                Reply::Ok
            }
        } else {
            Reply::Int(victims.len() as i64)
        }
    }

    fn client_tracking(&mut self, a: &[Bytes]) -> Reply {
        let mut t = crate::clients::Track::default();
        let mut prefixes: Vec<&[u8]> = Vec::new();
        let mut i = 3;
        while i < a.len() {
            let more = i + 1 < a.len();
            match cmd::word(&a[i]).as_str() {
                "redirect" if more => {
                    i += 1;
                    if t.redirect != 0 {
                        return Reply::err("ERR A client can only redirect to a single other client");
                    }
                    let Some(r) = crate::num::parse_i64(&a[i]) else {
                        return cmd::not_int();
                    };
                    if r as u64 != self.id && self.kv.ctl.conn(r as u64).is_none() {
                        return Reply::err("ERR The client ID you want redirect to does not exist");
                    }
                    t.redirect = r as u64;
                }
                "bcast" => t.bcast = true,
                "optin" => t.optin = true,
                "optout" => t.optout = true,
                "noloop" => t.noloop = true,
                "prefix" if more => {
                    i += 1;
                    prefixes.push(&a[i]);
                }
                _ => return cmd::syntax(),
            }
            i += 1;
        }
        match cmd::word(&a[2]).as_str() {
            // (the shards change the keys, and tell nobody here)
            "on" if self.kv.proxy.load(Ordering::Relaxed) => {
                Reply::err("ERR CLIENT TRACKING is not served by the kv proxy: use a node of a shard")
            }
            "on" => {
                if !t.bcast && !prefixes.is_empty() {
                    return Reply::err("ERR PREFIX option requires BCAST mode to be enabled");
                }
                match self.kv.ctl.track(self.id, t, &prefixes) {
                    Ok(new) => self.prefixes += new,
                    Err(e) => return Reply::err(e),
                }
                self.tracks = true;
                Reply::Ok
            }
            "off" => {
                self.kv.ctl.untrack(self.id);
                (self.tracks, self.prefixes) = (false, 0);
                Reply::Ok
            }
            _ => cmd::syntax(),
        }
    }

    fn client(&mut self, a: &[Bytes]) -> Reply {
        if a.len() < 2 {
            return cmd::wrong_args("client");
        }
        let sub = cmd::word(&a[1]);
        let mut clients = self.kv.clients.lock().unwrap_or_else(|p| p.into_inner());
        let me = self.id;
        // (the query buffer of this client holds the command it runs now)
        let qbuf: usize = format!("*{}\r\n", a.len()).len()
            + a.iter()
                .map(|x| format!("${}\r\n", x.len()).len() + x.len() + 2)
                .sum::<usize>();
        let now = now_ms();
        let line = |id: u64, c: &ClientInfo| {
            let n = |a: &AtomicUsize| a.load(Ordering::Relaxed);
            let (live, track) = (&c.live, self.kv.ctl.tracking_of(id));
            let mut flags = String::new();
            for (is, f) in [
                (c.replica, 'S'),
                (c.pubsub, 'P'),
                (n(&live.multi) > 0, 'x'),
                (live.blocked.load(Ordering::Relaxed), 'b'),
                (track.is_some(), 't'),
                (track.as_ref().is_some_and(|t| t.bcast), 'B'),
            ] {
                if is {
                    flags.push(f);
                }
            }
            if flags.is_empty() {
                flags.push('N');
            }
            format!(
                "id={id} addr={} laddr={} fd=0 name={} age={} idle={} flags={flags} db={} sub={} psub={} ssub=0 multi={} watch={} qbuf={} qbuf-free=0 argv-mem=0 multi-mem=0 rbs=0 rbp=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd={} user={} redir={} resp={} lib-name={} lib-ver={}",
                c.addr,
                c.laddr,
                c.name,
                crate::aof::now_secs().saturating_sub(c.created),
                (now - live.seen.load(Ordering::Relaxed)).max(0) / 1000,
                c.db,
                n(&live.subs),
                n(&live.psubs),
                n(&live.multi) as i64 - 1,
                n(&live.watch),
                if id == me { qbuf } else { 0 },
                c.last_cmd.lock().unwrap_or_else(|p| p.into_inner()),
                c.user,
                track.map_or(-1, |t| t.redirect as i64),
                c.proto,
                c.lib_name,
                c.lib_ver
            )
        };
        match sub.as_str() {
            "id" => Reply::Int(me as i64),
            "setname" if a.len() == 3 => {
                let n = text(&a[2]);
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
                let v = text(&a[3]);
                if v.bytes().any(|c| !(b'!'..=b'~').contains(&c)) {
                    return Reply::err(format!(
                        "ERR {} cannot contain spaces, newlines or special characters.",
                        cmd::word(&a[2])
                    ));
                }
                let Some(c) = clients.get_mut(&me) else {
                    return Reply::Ok;
                };
                if eq(&a[2], "lib-name") {
                    c.lib_name = v;
                } else if eq(&a[2], "lib-ver") {
                    c.lib_ver = v;
                } else {
                    return Reply::err(format!("ERR Unrecognized option '{}'", text(&a[2])));
                }
                Reply::Ok
            }
            "list" => {
                let (mut s, most, mut fits) = (String::new(), cmd::max_reply(), true);
                let mut tell = |id: u64, c: &ClientInfo| {
                    fits &= s.len() <= most;
                    if fits {
                        s.push_str(&line(id, c));
                        s.push('\n');
                    }
                };
                match a.get(2).map(|x| cmd::word(x)).as_deref() {
                    None => clients.iter().for_each(|(id, c)| tell(*id, c)),
                    Some("type") if a.len() == 4 => {
                        let kind = match client_type(&a[3]) {
                            Ok(k) => k,
                            Err(e) => return e,
                        };
                        let all = clients.iter().filter(|(_, c)| c.kind() == kind);
                        all.for_each(|(id, c)| tell(*id, c));
                    }
                    // (in the order asked for; those that are gone are left out)
                    Some("id") if a.len() > 3 => {
                        for x in &a[3..] {
                            let Some(id) = crate::num::parse_i64(x) else {
                                return Reply::err("ERR Invalid client ID");
                            };
                            if let Some(c) = clients.get(&(id as u64)) {
                                tell(id as u64, c);
                            }
                        }
                    }
                    _ => return cmd::syntax(),
                }
                if !fits {
                    return cmd::too_large();
                }
                Reply::Verbatim(s)
            }
            "info" => Reply::Verbatim(clients.get(&me).map(|c| line(me, c) + "\n").unwrap_or_default()),
            "no-evict" | "no-touch" if a.len() == 3 => match cmd::word(&a[2]).as_str() {
                "on" | "off" => Reply::Ok,
                _ => cmd::syntax(),
            },
            "help" => Reply::Array(
                [
                    "CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                    "CACHING (YES|NO)",
                    "GETNAME",
                    "GETREDIR",
                    "ID",
                    "INFO",
                    "KILL (<ip:port>|<option> <value> [<option> <value> ...])",
                    "LIST [TYPE (NORMAL|MASTER|REPLICA|PUBSUB)] [ID <id> [<id> ...]]",
                    "NO-EVICT (ON|OFF)",
                    "NO-TOUCH (ON|OFF)",
                    "PAUSE <timeout> [WRITE|ALL]",
                    "REPLY (ON|OFF|SKIP)",
                    "SETINFO <option> <value>",
                    "SETNAME <name>",
                    "TRACKING (ON|OFF) [REDIRECT <id>] [BCAST] [PREFIX <prefix> ...] [OPTIN] [OPTOUT] [NOLOOP]",
                    "TRACKINGINFO",
                    "UNBLOCK <clientid> [TIMEOUT|ERROR]",
                    "UNPAUSE",
                    "HELP",
                ]
                .iter()
                .map(|s| Reply::Simple(s.to_string()))
                .collect(),
            ),
            "unblock" if a.len() == 3 || a.len() == 4 => {
                let mode = a.get(3).map(|m| cmd::word(m));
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
            "reply" if a.len() == 3 => match cmd::word(&a[2]).as_str() {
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
            "kill" if a.len() >= 3 => {
                drop(clients);
                self.client_kill(a)
            }
            "pause" if a.len() == 3 || a.len() == 4 => {
                let Some(t) = crate::num::parse_i64(&a[2]) else {
                    return Reply::err("ERR timeout is not an integer or out of range");
                };
                if t < 0 {
                    return Reply::err("ERR timeout is negative");
                }
                let all = match a.get(3).map(|m| cmd::word(m)) {
                    None => true,
                    Some(m) if m == "all" => true,
                    Some(m) if m == "write" => false,
                    Some(_) => return cmd::syntax(),
                };
                self.kv.ctl.pause(crate::now_ms().saturating_add(t), all);
                Reply::Ok
            }
            "unpause" if a.len() == 2 => {
                self.kv.ctl.unpause();
                Reply::Ok
            }
            "tracking" if a.len() >= 3 => {
                drop(clients);
                self.client_tracking(a)
            }
            "caching" if a.len() == 3 => {
                let Some(t) = self.kv.ctl.tracking_of(me) else {
                    return Reply::err("ERR CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT mode enabled");
                };
                match cmd::word(&a[2]).as_str() {
                    "yes" if t.optin => self.kv.ctl.set_caching(me, Some(true)),
                    "yes" => {
                        return Reply::err(
                            "ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.",
                        )
                    }
                    "no" if t.optout => self.kv.ctl.set_caching(me, Some(false)),
                    "no" => {
                        return Reply::err(
                            "ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.",
                        )
                    }
                    _ => return cmd::syntax(),
                }
                Reply::Ok
            }
            "getredir" if a.len() == 2 => match self.kv.ctl.tracking_of(me) {
                Some(t) => Reply::Int(t.redirect as i64),
                None => Reply::Int(-1),
            },
            "trackinginfo" if a.len() == 2 => {
                let t = self.kv.ctl.tracking_of(me);
                let mut flags = Vec::new();
                match &t {
                    None => flags.push("off"),
                    Some(t) => {
                        flags.push("on");
                        if t.bcast {
                            flags.push("bcast");
                        }
                        if t.optin {
                            flags.push("optin");
                            if t.caching == Some(true) {
                                flags.push("caching-yes");
                            }
                        }
                        if t.optout {
                            flags.push("optout");
                            if t.caching == Some(false) {
                                flags.push("caching-no");
                            }
                        }
                        if t.noloop {
                            flags.push("noloop");
                        }
                        if t.broken {
                            flags.push("broken_redirect");
                        }
                    }
                }
                Reply::Map(vec![
                    (
                        Reply::str("flags"),
                        Reply::Set(flags.into_iter().map(Reply::str).collect()),
                    ),
                    (
                        Reply::str("redirect"),
                        Reply::Int(t.as_ref().map(|t| t.redirect as i64).unwrap_or(-1)),
                    ),
                    (
                        Reply::str("prefixes"),
                        Reply::Array(
                            t.map(|t| t.prefixes.iter().map(|p| Reply::Bulk(p.to_vec())).collect())
                                .unwrap_or_default(),
                        ),
                    ),
                ])
            }
            "kill" | "tracking" | "caching" | "pause" | "unpause" | "getredir" | "trackinginfo" | "setname"
            | "setinfo" | "unblock" | "reply" | "no-evict" | "no-touch" => {
                Reply::err(format!("ERR wrong number of arguments for 'client|{sub}' command"))
            }
            _ => Reply::err(format!("ERR unknown subcommand '{}'. Try CLIENT HELP.", text(&a[1]))),
        }
    }
}

/// The blocking command `argv` with `keys` only, of all it names; None: it has nothing to leave out. `sorted`: the places
/// of its keys in the order of the keys.
fn of_keys(name: &str, argv: &[Bytes], sorted: &[u32], keys: &[Arc<[u8]>]) -> Option<Vec<Bytes>> {
    let mut at = Vec::new();
    for k in keys {
        let from = sorted.partition_point(|i| *argv[*i as usize] < **k);
        let same = sorted[from..].iter().map(|i| *i as usize);
        at.extend(same.take_while(|i| *argv[*i] == **k));
    }
    if at.is_empty() || at.len() == sorted.len() {
        return None;
    }
    at.sort_unstable();
    let n = sorted.len();
    let mut out = Vec::new();
    let mut add = |v: &[Bytes]| out.extend_from_slice(v);
    match name {
        "xread" | "xreadgroup" => {
            add(&argv[..=cmd::streams_at(argv)?]);
            at.iter().for_each(|i| add(&argv[*i..=*i]));
            // (each key has its id, in the same order)
            at.iter().for_each(|i| add(&argv[*i + n..=*i + n]));
        }
        "blpop" | "brpop" | "bzpopmin" | "bzpopmax" => {
            add(&argv[..1]);
            at.iter().for_each(|i| add(&argv[*i..=*i]));
            add(&argv[n + 1..]);
        }
        "blmpop" | "bzmpop" => {
            add(&argv[..2]);
            add(&[at.len().to_string().into_bytes()]);
            at.iter().for_each(|i| add(&argv[*i..=*i]));
            add(&argv[n + 3..]);
        }
        _ => return None,
    }
    Some(out)
}

/// The wait of a blocking command in ms (0: forever); None when it will not block (XREAD without BLOCK) or its
/// timeout is wrong (the command itself then answers with the error).
fn block_timeout(name: &str, a: &[Bytes]) -> Option<u64> {
    let secs = |b: &[u8]| crate::cmd::list::timeout(b).ok().map(|t| (t * 1000.0).ceil() as u64);
    match name {
        "blpop" | "brpop" => secs(&a[a.len() - 1]),
        "blmove" => secs(&a[5]),
        "brpoplpush" => secs(&a[3]),
        "bzpopmin" | "bzpopmax" => secs(&a[a.len() - 1]),
        "bzmpop" | "blmpop" => secs(&a[1]),
        "xread" | "xreadgroup" => {
            let p = cmd::streams_at(a).unwrap_or(a.len());
            // (word by word: a group or a consumer may be named `block`)
            let mut i = 1;
            while i < p {
                i += match &a[i] {
                    x if eq(x, "block") => {
                        let ms = crate::num::parse_i64(a.get(i + 1)?)?;
                        return (ms >= 0).then_some(ms as u64);
                    }
                    x if eq(x, "group") => 3,
                    x if eq(x, "count") || eq(x, "claim") => 2,
                    _ => 1,
                };
            }
            None
        }
        _ => None,
    }
}

/// The address in the rest of a `-MOVED slot host:port` line.
fn moved_to(r: &[u8]) -> Option<String> {
    let mut w = std::str::from_utf8(r).ok()?.split_ascii_whitespace();
    w.next()?.parse::<u16>().ok()?;
    let a = w.next()?;
    a.rsplit_once(':')?.1.parse::<u16>().ok()?;
    Some(a.to_string())
}

/// Whether `name` is a command handled outside the command table (queued in `MULTI` as it is).
/// The places of the keys a script names (`EVAL script numkeys key ...`); None: not such a command.
pub(crate) fn script_keys(name: &str, argv: &[Bytes]) -> Option<Vec<usize>> {
    if !matches!(
        name,
        "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "fcall" | "fcall_ro"
    ) {
        return None;
    }
    let n = argv
        .get(2)
        .and_then(|n| std::str::from_utf8(n).ok()?.parse::<usize>().ok())
        .unwrap_or(0);
    // (a wrong number is an error where it runs)
    Some(if n > argv.len().saturating_sub(3) {
        Vec::new()
    } else {
        (3..3 + n).collect()
    })
}

/// Where a command names its keys.
pub(crate) fn key_places(argv: &[Bytes]) -> Vec<usize> {
    let name = cmd::word(&argv[0]);
    if name == "memory" {
        return (argv.len() >= 3 && eq(&argv[1], "usage"))
            .then_some(2)
            .into_iter()
            .collect();
    }
    script_keys(&name, argv)
        .or_else(|| cmd::lookup(&argv[0]).map(|sp| sp.keys(argv).collect()))
        .unwrap_or_default()
}

/// Whether a command of a transaction goes to the shard that runs it: it is about the keys or the scripts there.
fn is_for_shard(a: &[Bytes]) -> bool {
    let name = cmd::word(&a[0]);
    cmd::lookup(&a[0]).is_some()
        || runs_scripts(&name)
        || matches!(
            name.as_str(),
            "script" | "function" | "publish" | "spublish" | "wait" | "ping" | "echo" | "time"
        )
        || name == "memory" && a.get(1).is_some_and(|s| eq(s, "usage"))
}

/// A name or a value of a command of the session, as text. A client may send one of any length, and what is not text takes
/// three times as much: none that means anything has as many bytes as are left of it.
fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(&b[..b.len().min(64 << 10)]).into_owned()
}

/// Whether a command is refused to who may only read.
pub(crate) fn needs_writer(argv: &[Bytes]) -> bool {
    let low = |i: usize| argv.get(i).map(|x| cmd::word(x)).unwrap_or_default();
    let (name, sub) = (low(0), low(1));
    match name.as_str() {
        "config" => sub != "get" && sub != "help",
        "save" | "bgsave" | "bgrewriteaof" | "publish" | "spublish" => true,
        "client" => matches!(sub.as_str(), "kill" | "pause" | "unpause" | "unblock"),
        "script" => matches!(sub.as_str(), "flush" | "kill"),
        "function" => matches!(sub.as_str(), "load" | "delete" | "flush" | "restore" | "kill"),
        "slowlog" | "latency" => sub == "reset",
        _ => cmd::lookup(&argv[0]).is_some_and(|s| s.write()),
    }
}

pub(crate) fn is_other_command(name: &[u8]) -> bool {
    crate::others::of(&cmd::word(name)).is_some_and(|o| o.queued())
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

/// One that is refused before it runs.
fn count_rejected(name: &[u8]) {
    let counts = match cmd::lookup(name) {
        Some(s) => Some(&s.counts),
        None => crate::others::of(&cmd::word(name)).map(|o| &o.counts),
    };
    if let Some(c) = counts {
        c.rejected.fetch_add(1, Ordering::Relaxed);
    }
}

/// A command or a reply above this many bytes may be refused for want of memory.
const LONG: usize = 64 << 10;

/// All error replies, of more kinds than are told one by one.
static ALL_ERRORS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn count_error(e: &str) {
    ALL_ERRORS.fetch_add(1, Ordering::Relaxed);
    let code = e.split(' ').next().unwrap_or("ERR");
    let code: String = code.chars().take(128).collect();
    // (as Redis writes them: they stand in lines of INFO)
    let code = code.replace(['#', ':', '\r', '\n'], "_");
    let mut all = ERRORS.lock().unwrap_or_else(|p| p.into_inner());
    // (a script makes as many kinds as it likes: Redis does not count more of them either)
    const KINDS: usize = 128;
    if all.len() < KINDS || all.contains_key(&code) {
        *all.entry(code).or_default() += 1;
    }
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
fn info(kv: &Kv, want: &[String], held: Option<&mut crate::db::Locked>) -> String {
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
    let used = kv.used_memory();
    let st = &kv.stats;
    let ld = |a: &std::sync::atomic::AtomicU64| a.load(Ordering::Relaxed);
    // (what takes long to count is counted for who asked for it only)
    let asks = |sections: &[&str]| {
        want.is_empty()
            || want
                .iter()
                .any(|w| matches!(w.as_str(), "all" | "everything" | "default") || sections.contains(&w.as_str()))
    };
    let tracking = match asks(&["clients", "stats"]) {
        true => kv.ctl.stats(),
        false => (0, 0, 0, 0),
    };
    let (clients, subscribed) = {
        let all = kv.clients.lock().unwrap_or_else(|p| p.into_inner());
        let asked = asks(&["clients"]);
        (all.len(), all.values().filter(|c| asked && c.pubsub).count())
    };
    let keyspace = match asks(&["keyspace"]) {
        true => crate::dbs::counts(kv, held),
        false => Vec::new(),
    };
    let aof = kv.aof.as_ref();
    // (copied first: a guard taken inside the vec! below would live to its end)
    let errors: Vec<(String, u64)> = ERRORS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .map(|(k, n)| (k.clone(), *n))
        .collect();
    let mut commands: BTreeMap<String, [u64; 4]> = BTreeMap::new();
    let counted = cmd::all().into_iter().map(|s| (s.name, &s.counts));
    for (name, c) in counted.chain(crate::others::ALL.iter().map(|o| (o.name, &o.counts))) {
        let (n, rejected) = (c.calls.load(Ordering::Relaxed), c.rejected.load(Ordering::Relaxed));
        if n + rejected > 0 {
            let e = commands.entry(name.to_string()).or_default();
            e[0] += n;
            e[1] += c.usec.load(Ordering::Relaxed);
            e[2] += rejected;
            e[3] += c.failed.load(Ordering::Relaxed);
        }
    }
    let cluster = kv.cluster().is_some() && !kv.proxy.load(Ordering::Relaxed);
    let sections: Vec<(&str, Vec<(String, String)>)> = vec![
        (
            "Server",
            vec![
                ("redis_version".into(), REDIS_VERSION.into()),
                ("ryntar_version".into(), env!("CARGO_PKG_VERSION").into()),
                (
                    "redis_mode".into(),
                    if cluster { "cluster" } else { "standalone" }.into(),
                ),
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
                    (kv.blk.count.load(Ordering::Relaxed) + kv.ctl.paused.load(Ordering::Relaxed)).to_string(),
                ),
                ("tracking_clients".into(), tracking.3.to_string()),
                ("pubsub_clients".into(), subscribed.to_string()),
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
                ("loading".into(), (kv.loading().is_some() as u8).to_string()),
                ("rdb_changes_since_last_save".into(), ld(&st.dirty).to_string()),
                (
                    "rdb_bgsave_in_progress".into(),
                    (aof.is_some_and(|a| a.rewriting.load(Ordering::Relaxed)) as u8).to_string(),
                ),
                (
                    "rdb_last_save_time".into(),
                    aof.map(|a| a.last_save.load(Ordering::Relaxed))
                        .unwrap_or(0)
                        .to_string(),
                ),
                (
                    "rdb_last_bgsave_status".into(),
                    match aof.is_some_and(|a| a.last_failed.load(Ordering::Relaxed)) {
                        true => "err",
                        false => "ok",
                    }
                    .into(),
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
                    ALL_ERRORS.load(Ordering::Relaxed).to_string(),
                ),
                ("rejected_connections".into(), ld(&st.turned_away).to_string()),
                ("expired_keys".into(), ld(&st.expired).to_string()),
                ("evicted_keys".into(), ld(&st.evicted).to_string()),
                ("tracking_total_keys".into(), tracking.0.to_string()),
                ("tracking_total_items".into(), tracking.1.to_string()),
                ("tracking_total_prefixes".into(), tracking.2.to_string()),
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
                ("master_replid2".into(), kv.repl.id2()),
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
        (
            "Cluster",
            vec![("cluster_enabled".into(), u8::from(cluster).to_string())],
        ),
        (
            "Keyspace",
            keyspace
                .into_iter()
                .map(|(d, k, e)| (format!("db{d}"), format!("keys={k},expires={e},avg_ttl=0")))
                .collect(),
        ),
    ];
    let default = want.is_empty() || want.iter().any(|w| w == "default");
    let all = want.iter().any(|w| w == "all" || w == "everything");
    let mut s = String::new();
    for (name, kvs) in sections {
        let lname = name.to_ascii_lowercase();
        let extra = name == "Commandstats";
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
const KEPT_DEFAULTS: [(&str, &str); 18] = [
    ("slowlog-log-slower-than", "10000"),
    ("slowlog-max-len", "128"),
    ("tracking-table-max-keys", "1000000"),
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

/// What makes a setting what `CONFIG SET` asked for.
type Change<'a> = Box<dyn FnOnce() + 'a>;

/// The change of setting `name` to `v`, which is not made yet; else why it cannot be made (empty: it is not one that can be
/// changed).
fn change<'a>(kv: &'a Kv, name: &'static str, v: &str) -> Result<Change<'a>, &'static str> {
    const NO_NUMBER: &str = "argument couldn't be parsed into an integer";
    let count = || v.parse::<usize>().map_err(|_| NO_NUMBER);
    let size = || parse_size(v).ok_or(NO_NUMBER);
    fn put(to: &'static AtomicUsize, n: usize) -> Change<'static> {
        Box::new(move || to.store(n, Ordering::Relaxed))
    }
    Ok(match name {
        "maxmemory" => {
            let n = size()?;
            Box::new(move || kv.set_maxmemory(n))
        }
        "maxmemory-policy" => {
            let p = Policy::parse(v).ok_or("argument(s) must be one of the following: volatile-lru, allkeys-lru, volatile-lfu, allkeys-lfu, volatile-random, allkeys-random, volatile-ttl, noeviction")?;
            Box::new(move || kv.set_policy(p))
        }
        "notify-keyspace-events" => {
            let f = note::parse(v).ok_or("Invalid event class character. Use 'Ag$lshzxeKEtmdn'.")?;
            Box::new(move || kv.set_notify(f))
        }
        "appendfsync" => {
            let f =
                crate::aof::Fsync::parse(v).ok_or("argument(s) must be one of the following: always, everysec, no")?;
            if kv.aof.is_none() && v.to_ascii_lowercase() != config_get(kv, name) {
                return Err("there is no journal on this server");
            }
            Box::new(move || {
                if let Some(a) = &kv.aof {
                    a.set_fsync(f);
                }
            })
        }
        // (what is so already may be set: clients do that when they connect)
        "save" | "timeout" | "maxmemory-samples" | "appendonly" => {
            let v = v.to_ascii_lowercase();
            match name {
                "appendonly" if v != "yes" && v != "no" => return Err("argument must be 'yes' or 'no'"),
                "timeout" | "maxmemory-samples" => drop(count()?),
                _ => {}
            }
            if v != config_get(kv, name) {
                return Err("it cannot be changed on this server");
            }
            Box::new(|| {})
        }
        "stream-node-max-entries" => put(&crate::stream::NODE_MAX_ENTRIES, size()?),
        "stream-node-max-bytes" => put(&crate::stream::NODE_MAX_BYTES, size()?),
        "list-max-listpack-size" => {
            let n = v.parse::<i64>().map_err(|_| NO_NUMBER)?;
            Box::new(move || crate::types::limits::LIST_SIZE.store(n, Ordering::Relaxed))
        }
        _ if KEPT_DEFAULTS.iter().any(|(n, _)| *n == name) => {
            let own = KEPT_DEFAULTS.iter().find(|(n, _)| *n == name).map_or("", |(_, d)| *d);
            match own {
                "yes" | "no" if !matches!(v.to_ascii_lowercase().as_str(), "yes" | "no") => {
                    return Err("argument must be 'yes' or 'no'");
                }
                d if d.parse::<i64>().is_ok() && v.parse::<i64>().is_err() && parse_size(v).is_none() => {
                    return Err(NO_NUMBER);
                }
                _ => {}
            }
            let also = match name {
                "busy-reply-threshold" => {
                    v.parse::<i64>().map_err(|_| NO_NUMBER)?;
                    None
                }
                "slowlog-max-len" => Some(put(&crate::slowlog::MOST, count()?)),
                "slowlog-log-slower-than" => {
                    let n = v.parse::<i64>().map_err(|_| NO_NUMBER)?;
                    Some(Box::new(move || crate::slowlog::SLOWER.store(n, Ordering::Relaxed)) as Change)
                }
                "hll-sparse-max-bytes" => Some(put(&crate::cmd::hll::SPARSE_MAX, count()?)),
                "min-replicas-to-write" => Some(put(&crate::MIN_TO_WRITE, count()?)),
                "min-replicas-max-lag" => Some(put(&crate::MAX_LAG, count()?)),
                _ => None,
            };
            let v = v.to_string();
            Box::new(move || {
                if let Some(also) = also {
                    also();
                }
                let mut k = KEPT.lock().unwrap_or_else(|p| p.into_inner());
                k.retain(|(x, _)| *x != name);
                k.push((name, v));
            })
        }
        _ => match crate::types::limits::by_name(name) {
            Some(to) => put(to, count()?),
            None => return Err(""),
        },
    })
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
pub fn admin(kv: &Arc<Kv>, a: &[Bytes], client: bool) -> Option<Reply> {
    let name = cmd::word(&a[0]);
    if let Some(o) = crate::others::of(&name).filter(|o| !o.takes(a.len())) {
        return Some(cmd::wrong_args(o.name));
    }
    // (`PUBLISH` says itself when it begins to send)
    let changes = match name.as_str() {
        "config" => !a.get(1).is_some_and(|x| eq(x, "get")),
        n => matches!(n, "bgrewriteaof" | "bgsave" | "save"),
    };
    served(a, changes, || admin_in(kv, a, client))
}

/// The commands of a transaction that look at the keys, or change what else the store has, though they are not in the
/// table: it has every lock, and none may be taken again.
pub(crate) fn held(c: &mut crate::ctx::Ctx, a: &[Bytes]) -> Reply {
    let kv = c.kv;
    let r = match cmd::word(&a[0]).as_str() {
        "function" => return kv.function_with(a, Some(c)).0,
        "info" => served(a, false, || Some(info_reply(kv, a, Some(&mut c.lk)))),
        "memory" => served(a, false, || Some(memory(kv, a, Some(&mut c.lk)))),
        "cluster" => served(a, false, || Some(crate::cluster::command(kv, a, Some(&mut c.lk)))),
        _ => None,
    };
    r.unwrap_or_else(|| unknown_command(a))
}

fn info_reply(kv: &Kv, a: &[Bytes], held: Option<&mut crate::db::Locked>) -> Reply {
    let want: Vec<String> = a[1..].iter().map(|x| cmd::word(x)).collect();
    Reply::Verbatim(info(kv, &want, held))
}

/// `held`: every shard is locked already.
fn memory(kv: &Kv, a: &[Bytes], held: Option<&mut crate::db::Locked>) -> Reply {
    let sub = a.get(1).map(|x| cmd::word(x)).unwrap_or_default();
    if sub == "help" {
        return crate::help(&[
            "MEMORY <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "USAGE <key> [SAMPLES <count>]",
            "HELP",
        ]);
    }
    if sub != "usage" || a.len() < 3 {
        return Reply::err(format!("ERR unknown subcommand '{sub}'. Try MEMORY HELP."));
    }
    let h = kv.db.hash(&a[2]);
    let of = |sh: &crate::db::Shard| match sh.get(h, &a[2]).filter(|e| !e.expired(now_ms())) {
        Some(e) => Reply::Int(e.mem as i64),
        None => Reply::Nil,
    };
    match held {
        Some(lk) => of(lk.shard(h)),
        None => of(&kv.db.shard(crate::db::Db::shard_of(h))),
    }
}

/// Runs a command that is none of the data commands: as those it may be ended for want of memory, whatever its reply
/// takes. One that `changes` something is not from its start on; what it copies of its arguments has to fit then.
fn served(a: &[Bytes], changes: bool, f: impl FnOnce() -> Option<Reply>) -> Option<Reply> {
    crate::refuse::run(|| {
        if changes {
            crate::refuse::copies(a.len(), a.iter().map(Vec::len).sum());
            crate::refuse::commit();
        }
        f()
    })
    .unwrap_or_else(Some)
}

fn admin_in(kv: &Arc<Kv>, a: &[Bytes], _client: bool) -> Option<Reply> {
    let name = cmd::word(&a[0]);
    let s = text;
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
        "info" => info_reply(kv, a, None),
        "publish" => match a.len() {
            3 => kv.publish(&a[1], &a[2]).map_or_else(|e| e, Reply::Int),
            _ => cmd::wrong_args("publish"),
        },
        "pubsub" => {
            let sub = a.get(1).map(|x| cmd::word(x)).unwrap_or_default();
            match sub.as_str() {
                "channels" => kv
                    .ps
                    .channels(a.get(2).map(|x| x.as_slice()))
                    .map_or_else(|e| e, Reply::bulks),
                "numsub" => Reply::Map(
                    a[2..]
                        .iter()
                        .map(|c| (Reply::Bulk(c.clone()), Reply::Int(kv.ps.numsub(c))))
                        .collect(),
                ),
                "numpat" => Reply::Int(kv.ps.numpat()),
                "help" => crate::help(&[
                    "PUBSUB <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                    "CHANNELS [<pattern>]",
                    "NUMPAT",
                    "NUMSUB [<channel> ...]",
                    "HELP",
                ]),
                _ => Reply::err(format!("ERR unknown subcommand '{}'. Try PUBSUB HELP.", sub)),
            }
        }
        "config" => {
            let sub = a.get(1).map(|x| cmd::word(x)).unwrap_or_default();
            match sub.as_str() {
                "get" if a.len() >= 3 => {
                    // (each is told once: what no pattern has asked for yet, which is soon nothing if there are many)
                    let mut left = config_names();
                    let mut m = Vec::new();
                    for p in &a[2..] {
                        if left.is_empty() {
                            break;
                        }
                        let p = cmd::word(p);
                        left.retain(|c| {
                            let asked = crate::glob::matches(p.as_bytes(), c.as_bytes());
                            if asked {
                                m.push((Reply::str(c), Reply::str(&config_get(kv, c))));
                            }
                            !asked
                        });
                    }
                    Reply::Map(m)
                }
                "set" if a.len() >= 4 && a.len().is_multiple_of(2) => {
                    // (all of them, or none)
                    let mut set: Vec<(&'static str, Change)> = Vec::new();
                    for p in a[2..].chunks(2) {
                        let (k, v) = (cmd::word(&p[0]), s(&p[1]));
                        let k = ALIASES.iter().find(|(x, _)| *x == k).map_or(k.as_str(), |(_, n)| n);
                        let Some(name) = config_names().into_iter().find(|n| *n == k) else {
                            return Some(Reply::err(format!(
                                "ERR Unknown option or number of arguments for CONFIG SET - '{k}'"
                            )));
                        };
                        let change = match change(kv, name, &v) {
                            Ok(_) if set.iter().any(|(n, _)| *n == name) => Err("duplicate parameter"),
                            r => r,
                        };
                        match change {
                            Ok(c) => set.push((name, c)),
                            Err("") => {
                                return Some(Reply::err(format!(
                                    "ERR Unknown option or number of arguments for CONFIG SET - '{k}'"
                                )))
                            }
                            Err(why) => {
                                return Some(Reply::err(format!(
                                    "ERR CONFIG SET failed (possibly related to argument '{k}') - {why}"
                                )))
                            }
                        }
                    }
                    set.into_iter().for_each(|(_, change)| change());
                    Reply::Ok
                }
                "resetstat" => {
                    ERRORS.lock().unwrap_or_else(|p| p.into_inner()).clear();
                    cmd::all().into_iter().for_each(|s| s.counts.reset());
                    crate::others::ALL.iter().for_each(|o| o.counts.reset());
                    for c in [
                        &ALL_ERRORS,
                        &kv.stats.connections,
                        &kv.stats.turned_away,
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
                "help" => crate::help(&[
                    "CONFIG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                    "GET <pattern> [<pattern> ...]",
                    "SET <directive> <value> [<directive> <value> ...]",
                    "RESETSTAT",
                    "HELP",
                ]),
                "get" | "set" => cmd::wrong_args(&format!("config|{sub}")),
                _ => Reply::err(format!(
                    "ERR unknown subcommand '{}'. Try CONFIG HELP.",
                    a.get(1).map(|x| s(x)).unwrap_or_default()
                )),
            }
        }
        "command" => {
            let sub = a.get(1).map(|x| cmd::word(x)).unwrap_or_default();
            let specs: Vec<&cmd::Spec> = cmd::all()
                .into_iter()
                .filter(|s| s.flags & cmd::INTERNAL == 0)
                .collect();
            let others = &crate::others::ALL;
            let names = || specs.iter().map(|s| s.name).chain(others.iter().map(|o| o.name));
            let every = || {
                let rest = others.iter().map(crate::others::Other::entry);
                Reply::Array(specs.iter().map(|s| command_entry(s)).chain(rest).collect())
            };
            match sub.as_str() {
                "" => every(),
                "count" => Reply::Int((specs.len() + others.len()) as i64),
                "list" if a.len() == 2 => Reply::Array(names().map(Reply::str).collect()),
                "list" if a.len() == 5 && eq(&a[2], "filterby") => {
                    let p = s(&a[4]).to_ascii_lowercase();
                    match cmd::word(&a[3]).as_str() {
                        "pattern" => {
                            let fits = |n: &&str| crate::glob::matches(p.as_bytes(), n.as_bytes());
                            Reply::Array(names().filter(fits).map(Reply::str).collect())
                        }
                        // (there are no modules)
                        "module" => Reply::Array(vec![]),
                        "aclcat" => Reply::err("ERR COMMAND LIST FILTERBY ACLCAT is not supported by this server"),
                        _ => Reply::err("ERR syntax error"),
                    }
                }
                "list" => Reply::err("ERR syntax error"),
                "info" if a.len() == 2 => every(),
                "info" => Reply::Array(
                    a[2..]
                        .iter()
                        .map(|n| {
                            cmd::lookup(n)
                                .filter(|s| s.flags & cmd::INTERNAL == 0)
                                .map(command_entry)
                                .or_else(|| crate::others::of(&cmd::word(n)).map(|o| o.entry()))
                                .unwrap_or(Reply::Nil)
                        })
                        .collect(),
                ),
                "docs" => Reply::Map(vec![]),
                "help" => crate::help(&[
                    "COMMAND <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                    "(no subcommand)",
                    "COUNT",
                    "GETKEYS <full-command>",
                    "INFO [<command-name> ...]",
                    "LIST [FILTERBY (MODULE <module-name>|PATTERN <pattern>)]",
                    "HELP",
                ]),
                "getkeys" if a.len() >= 3 => match cmd::lookup(&a[2]) {
                    Some(sp) if !crate::arity_ok(sp, a.len() - 2) => {
                        Reply::err("ERR Invalid number of arguments specified for command")
                    }
                    Some(sp) => {
                        let ks: Vec<Reply> = sp.keys(&a[2..]).map(|i| Reply::Bulk(a[2 + i].clone())).collect();
                        Reply::Array(ks)
                    }
                    // (scripts: the keys follow their number)
                    None if matches!(
                        cmd::word(&a[2]).as_str(),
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
        // (over HTTP nobody can go away: a minute at most)
        "wait" => wait(kv, a, Some(Duration::from_secs(60)), &crate::time_is_up),
        "waitaof" => waitaof(kv, a, &crate::time_is_up),
        "slowlog" => kv.slow.command(a),
        "memory" => memory(kv, a, None),
        // (the HTTP API; its scripts: `Kv::call`)
        "script" if !_client => kv.script_cmd(a),
        "function" if !_client => {
            let (r, seq) = kv.function_cmd(a);
            kv.durable(seq, r)
        }
        "shutdown" | "debug" | "module" | "acl" | "cluster" | "readonly" | "readwrite" | "failover" | "migrate" => {
            Reply::err(format!("ERR '{name}' is not supported by this server"))
        }
        _ => return None,
    })
}

/// The type in `CLIENT KILL TYPE` and `CLIENT LIST TYPE`.
fn client_type(t: &[u8]) -> Result<&'static str, Reply> {
    Ok(match cmd::word(t).as_str() {
        "normal" => "normal",
        "master" => "master",
        "replica" | "slave" => "replica",
        "pubsub" => "pubsub",
        _ => return Err(Reply::err(format!("ERR Unknown client type '{}'", text(t)))),
    })
}

fn is_script(name: &str) -> bool {
    matches!(
        name,
        "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "fcall" | "fcall_ro"
    )
}

pub(crate) fn is_script_cmd(a: &[Bytes]) -> bool {
    is_script(&cmd::word(&a[0]))
}

/// `WAIT numreplicas timeout`: at most `cap`, and only while the client is there.
/// `WAITAOF numlocal numreplicas timeout`. What replicas have on their disks is not known: none is counted, nor waited for.
fn waitaof(kv: &Kv, a: &[Bytes], gone: &dyn Fn() -> bool) -> Reply {
    let num = |i: usize| a.get(i).and_then(|x| std::str::from_utf8(x).ok()?.parse::<i64>().ok());
    if a.len() != 4 {
        return Reply::err("ERR wrong number of arguments for 'waitaof' command");
    }
    let local = match (num(1), num(2), num(3)) {
        (Some(l), _, _) if !(0..=1).contains(&l) => {
            return Reply::err("ERR value is out of range, must be between 0 and 1")
        }
        (Some(l), Some(r), Some(t)) if r >= 0 && t >= 0 => (l, t as u64),
        (_, _, Some(t)) if t < 0 => return Reply::err("ERR timeout is negative"),
        _ => return Reply::err("ERR value is out of range, must be positive"),
    };
    let on_disk = match (&kv.aof, local) {
        (None, (1, _)) => {
            return Reply::err("ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.")
        }
        (None, _) => false,
        // (only asked how it is)
        (Some(aof), (0, _)) => aof.on_disk(Some(Instant::now()), gone),
        (Some(aof), (_, t)) => {
            // (over HTTP nobody can go away: a minute at most)
            let most = Duration::from_millis(if t == 0 { 60_000 } else { t.min(60_000) });
            aof.on_disk(Some(Instant::now() + most), &|| {
                gone() || kv.stop.load(Ordering::Relaxed)
            })
        }
    };
    Reply::Array(vec![Reply::Int(on_disk as i64), Reply::Int(0)])
}

fn wait(kv: &Kv, a: &[Bytes], cap: Option<Duration>, gone: &dyn Fn() -> bool) -> Reply {
    let num = |i: usize| a.get(i).and_then(|x| std::str::from_utf8(x).ok()?.parse::<i64>().ok());
    let (n, t) = match (a.len(), num(1), num(2)) {
        (3, Some(n), Some(t)) if n >= 0 && t >= 0 => (n as usize, t as u64),
        (3, _, _) => return Reply::err("ERR value is out of range, must be positive"),
        _ => return Reply::err("ERR wrong number of arguments for 'wait' command"),
    };
    let asked = (t > 0).then(|| Duration::from_millis(t));
    let max = match (asked, cap) {
        (Some(a), Some(c)) => Some(a.min(c)),
        (a, c) => a.or(c),
    };
    let (t0, off) = (Instant::now(), kv.repl.end());
    loop {
        if kv.repl.replica.load(Ordering::Relaxed) {
            return Reply::err("ERR WAIT cannot be used with replica instances. Please also note that since Redis 4.0 if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.");
        }
        let left = max.map(|m| m.saturating_sub(t0.elapsed()));
        let slice = left.unwrap_or(Duration::MAX).min(Duration::from_millis(100));
        let have = kv.repl.wait(off, n, Some(slice));
        if have >= n || left.is_some_and(|l| l.is_zero()) || kv.stop.load(Ordering::Relaxed) || gone() {
            return Reply::Int(have as i64);
        }
    }
}

/// The option of a `SORT` whose pattern may name keys of other slots than `slot` (as Redis finds it out).
fn sort_elsewhere(name: &str, a: &[Bytes], slot: u16) -> Option<&'static str> {
    if !matches!(name, "sort" | "sort_ro") {
        return None;
    }
    let other = |p: &[u8]| {
        let tag = p.iter().position(|&c| c == b'{').and_then(|i| {
            let j = i + p[i..].iter().position(|&c| c == b'}')?;
            (j > i + 1 && !p[..j].iter().any(|c| b"*?[\\".contains(c))).then(|| crate::cluster::slot(p))
        });
        p.contains(&b'*') && tag != Some(slot)
    };
    let mut i = 2;
    while i + 1 < a.len() {
        let o = [(b"by".as_slice(), "BY"), (b"get".as_slice(), "GET")]
            .into_iter()
            .find(|(w, _)| a[i].eq_ignore_ascii_case(w));
        match o {
            Some((_, o)) if other(&a[i + 1]) => return Some(o),
            Some(_) => i += 2,
            None => i += 1,
        }
    }
    None
}
