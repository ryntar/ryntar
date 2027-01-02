//! A server with little memory answers requests that ask for much of it: with an error, or by doing them in what it
//! has. Each request here once ended the process of a server: the memory was gone, or the stack was.
//!
//! Every attack runs in a process of its own ([`attacked`]), in sizes from small to the full one: a check that stands
//! in one place often refuses the largest and lets a smaller one through. The allocator of this program gives out no
//! more than [`TOTAL`]; past that the process ends, as a container does, and the attack is reported.
//!
//! They make very many small files in the folder for temporary ones (`TMPDIR`): on a slow disk some take longer than the
//! ten minutes they have. Nothing else that needs the network should run beside this test.
//!
//! All of them take hours on one machine; `.github/workflows/memory.yml` runs them in parts on twelve. `NODES` (0, 1 or 2),
//! `PART` (2/4), `ATTACK` (parts of names) and `SIDE` (how many at the same time) choose; `PATIENCE` multiplies the time they have.
// (the standard collections are kept out of the server, where memory may be refused)
#![allow(clippy::disallowed_types)]
use rdb_server::{ClusterConfig, Config, KvConfig, McpConfig, Server};
use serde_json::{json, Map, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// The memory of the server.
const TOTAL: usize = 640 << 20;

struct Capped(mimalloc::MiMalloc);

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
/// no limit in the process that only starts the others
static CAP: AtomicUsize = AtomicUsize::new(usize::MAX);
/// It has asked for more than there is: a container would have ended it there, also where it goes on without.
static OVER: AtomicBool = AtomicBool::new(false);

impl Capped {
    /// Counts `n` more bytes; false: there are none left.
    fn take(&self, n: usize) -> bool {
        let now = LIVE.fetch_add(n, Ordering::Relaxed) + n;
        let cap = CAP.load(Ordering::Relaxed);
        if now > cap {
            LIVE.fetch_sub(n, Ordering::Relaxed);
            // (the process ends with this; what says where it was takes some memory, too)
            OVER.store(true, Ordering::Relaxed);
            let _ = CAP.compare_exchange(TOTAL, TOTAL + (128 << 20), Ordering::Relaxed, Ordering::Relaxed);
            return false;
        }
        PEAK.fetch_max(now, Ordering::Relaxed);
        true
    }

    fn give(&self, n: usize) {
        LIVE.fetch_sub(n, Ordering::Relaxed);
    }
}

// SAFETY: every call goes on to the allocator inside as it is, or fails as one that has no memory
unsafe impl std::alloc::GlobalAlloc for Capped {
    unsafe fn alloc(&self, l: std::alloc::Layout) -> *mut u8 {
        if !self.take(l.size()) {
            return std::ptr::null_mut();
        }
        // SAFETY: the caller's contract
        unsafe { self.0.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: std::alloc::Layout) -> *mut u8 {
        if !self.take(l.size()) {
            return std::ptr::null_mut();
        }
        // SAFETY: the caller's contract
        unsafe { self.0.alloc_zeroed(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: std::alloc::Layout) {
        self.give(l.size());
        // SAFETY: the caller's contract
        unsafe { self.0.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: std::alloc::Layout, size: usize) -> *mut u8 {
        // (both are there while the old one is copied)
        if !self.take(size) {
            return std::ptr::null_mut();
        }
        self.give(l.size());
        // SAFETY: the caller's contract
        unsafe { self.0.realloc(p, l, size) }
    }
}

#[global_allocator]
static GLOBAL: rdb_server::Allocator<Capped> = rdb_server::Allocator(Capped(mimalloc::MiMalloc));

/// Where in this file a request is sent from: `@` one of the attack, `=` one that only prepares it.
#[track_caller]
fn sent_from(kind: char) -> String {
    format!("{kind}{}", std::panic::Location::caller().line())
}

/// A connection whose answers are read to the one of a `PING` at their end; false: it was closed before.
fn to_the_pong(c: &mut TcpStream) -> bool {
    let (mut buf, mut last) = ([0u8; 16 << 10], Vec::new());
    loop {
        match c.read(&mut buf) {
            Ok(0) => return false,
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => return false,
            Err(e) => panic!("no answer: {e}"),
            Ok(n) => {
                last.extend_from_slice(&buf[..n]);
                if last.ends_with(b"+PONG\r\n") {
                    return true;
                }
                last.drain(..last.len().saturating_sub(7));
            }
        }
    }
}

struct Target {
    http: SocketAddr,
    kv: Option<SocketAddr>,
    /// the part of its full size the attack has now: one of `1 / part`
    part: usize,
    /// which of a list the next requests are, where one line sends many kinds: each is judged for itself
    label: String,
    /// they only prepare the attack
    prepares: bool,
}

/// Errors in the replies of the kv module, as they come: of each line whether it is one, but not of those in a text.
#[derive(Default)]
struct Lines {
    /// bytes of a text, and the end of its line, that are still to come
    text: usize,
    line: Vec<u8>,
    /// lines that are no errors, and those for want of memory
    good: usize,
    oom: usize,
    /// the first error that no limit gives
    wrong: Option<String>,
}

impl Lines {
    fn take(&mut self, mut b: &[u8]) {
        while !b.is_empty() {
            if self.text > 0 {
                let n = self.text.min(b.len());
                self.text -= n;
                b = &b[n..];
                continue;
            }
            let end = b.iter().position(|c| *c == b'\n');
            let (part, rest) = b.split_at(end.map_or(b.len(), |e| e + 1));
            // (a name in an error may be as long as the request)
            self.line
                .extend_from_slice(&part[..part.len().min(300usize.saturating_sub(self.line.len()))]);
            b = rest;
            if end.is_none() {
                break;
            }
            let line = String::from_utf8_lossy(&std::mem::take(&mut self.line))
                .trim_end()
                .to_string();
            if let Some(n) = line.strip_prefix('$').and_then(|n| n.parse::<usize>().ok()) {
                self.text = n + 2;
            }
            match line.starts_with('-') {
                false => self.good += 1,
                true if line.starts_with("-OOM ") => self.oom += 1,
                true if of_limit(&line) => self.good += 1,
                true => self.wrong = self.wrong.take().or(Some(line)),
            }
        }
    }
}

/// Sets the flag when it goes, by a panic too: others wait for it.
struct Over<'a>(&'a AtomicBool);

impl Drop for Over<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl Target {
    /// `full` in the size of this round.
    fn n(&self, full: usize) -> usize {
        (full / self.part).max(1)
    }

    /// The same server, for the requests that are `label` of a list.
    fn of(&self, label: &str) -> Target {
        let word = |c: char| if c.is_ascii_graphic() { c } else { '_' };
        Target {
            label: format!("/{}", label.chars().take(100).map(word).collect::<String>()),
            ..*self
        }
    }

    /// The same server, for commands that only prepare an attack.
    fn prepares(&self) -> Target {
        Target {
            label: String::new(),
            prepares: true,
            ..*self
        }
    }

    /// The name of an index of this round.
    fn ix(&self) -> String {
        format!("i{}", self.part)
    }

    /// A request, its status and the beginning of the answer (all of it is read).
    #[track_caller]
    fn send(&self, method: &str, path: &str, body: &str) -> (u16, String) {
        self.send_from(&sent_from('@'), method, path, body)
    }

    fn send_from(&self, from: &str, method: &str, path: &str, body: &str) -> (u16, String) {
        let length = format!("Content-Length: {}", body.len());
        self.answer(from, method, path, body, &length, |w| w.write_all(body.as_bytes()))
    }

    /// [`Target::send`], with the body (`times` times `body`) and the answer compressed, and the body in chunks.
    #[track_caller]
    fn sendz(&self, method: &str, path: &str, body: &str, times: usize) -> (u16, String) {
        struct Chunks<'a>(&'a mut TcpStream);
        impl Write for Chunks<'_> {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                write!(self.0, "{:x}\r\n", b.len())?;
                self.0.write_all(b)?;
                self.0.write_all(b"\r\n")?;
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let head = match body.is_empty() {
            true => "Accept-Encoding: gzip\r\nContent-Length: 0",
            false => "Accept-Encoding: gzip\r\nContent-Encoding: gzip\r\nTransfer-Encoding: chunked",
        };
        self.answer(&sent_from('@'), method, path, body, head, |w| {
            if body.is_empty() {
                return Ok(());
            }
            let mut z = flate2::write::GzEncoder::new(Chunks(w), flate2::Compression::fast());
            for _ in 0..times {
                z.write_all(body.as_bytes())?;
            }
            z.finish()?;
            w.write_all(b"0\r\n\r\n")
        })
    }

    fn answer(
        &self,
        from: &str,
        method: &str,
        path: &str,
        body: &str,
        head: &str,
        write: impl FnOnce(&mut TcpStream) -> std::io::Result<()>,
    ) -> (u16, String) {
        let start = Instant::now();
        let mut c = TcpStream::connect(self.http).expect("connect");
        c.set_read_timeout(Some(patience(90))).unwrap();
        let head = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\n{}{head}\r\n\r\n",
            if signs_in() { BASIC } else { "" }
        );
        let _ = c.write_all(head.as_bytes());
        let _ = write(&mut c);
        let (mut first, mut last) = (Vec::new(), Vec::new());
        let mut buf = [0u8; 16 << 10];
        loop {
            match c.read(&mut buf) {
                Ok(0) => break,
                Ok(n) if first.len() < 4096 => first.extend_from_slice(&buf[..n]),
                Ok(n) => {
                    last.extend_from_slice(&buf[..n]);
                    last.drain(..last.len().saturating_sub(300));
                }
                Err(e) => panic!("{method} {path}: no answer: {e}"),
            }
        }
        let text = String::from_utf8_lossy(&first).into_owned();
        let status = text.split(' ').nth(1).and_then(|s| s.parse().ok()).expect("a status");
        let shown = text.split_once("\r\n\r\n").map_or("", |t| t.1);
        // (a reason that repeats a long request says what it is about at its end)
        let shown = format!(
            "{}{}",
            shown.chars().take(1500).collect::<String>(),
            String::from_utf8_lossy(&last)
        );
        println!(
            "  1/{} {from}{} {method} {path} ({} bytes): {status} {shown}",
            self.part,
            self.label,
            body.len()
        );
        if start.elapsed() > Duration::from_secs(1) {
            println!("  slow: {} ms", start.elapsed().as_millis());
        }
        // (500 is a bug of the server, or a panic)
        // (but for a restored index for which there was no memory)
        let short = ["memory", "too large", "circuit_breaking"]
            .iter()
            .any(|w| shown.contains(w));
        assert!(status != 500 || shown.contains("cannot be opened") && short, "{shown}");
        (status, shown)
    }

    #[track_caller]
    fn json(&self, method: &str, path: &str, body: Value) -> u16 {
        self.send(method, path, &body.to_string()).0
    }

    /// A request that has to work: what the attack needs.
    #[track_caller]
    fn ok(&self, method: &str, path: &str, body: Value) {
        let (status, text) = self.send_from(&sent_from('='), method, path, &body.to_string());
        assert!(status < 300, "{method} {path}: {status} {text}");
    }

    /// Tells that `n` bytes of `of` were sent on connections that are open: an attack without an answer says so itself.
    #[track_caller]
    fn held(&self, what: &str, n: usize, of: usize) {
        let said = if n > of / 4 { "kv" } else { "kv-error" };
        println!(
            "  1/{} {} {what} ({n} of {of} bytes): {said} held",
            self.part,
            sent_from('@')
        );
    }

    /// Somebody who has something to say comes in however short memory is, if not at once.
    fn comes_in(&self, to: SocketAddr, say: &str, answer: &str) {
        let start = Instant::now();
        loop {
            let mut c = TcpStream::connect(to).expect("connect");
            c.set_read_timeout(Some(patience(5))).unwrap();
            let _ = c.write_all(say.as_bytes());
            let mut said = vec![0; answer.len()];
            if c.read_exact(&mut said).is_ok() && said == answer.as_bytes() {
                break;
            }
            assert!(start.elapsed() < patience(30), "nobody comes in");
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    fn docs(&self, index: &str, docs: impl Iterator<Item = Value>) {
        let mut b = String::new();
        for d in docs {
            b.push_str(&format!("{{\"index\":{{\"_index\":\"{index}\"}}}}\n{d}\n"));
        }
        let (status, text) = self.send_from("=", "POST", "/_bulk?refresh=true", &b);
        assert_eq!(status, 200);
        assert!(text.starts_with("{\"errors\":false"), "{text}");
    }

    /// How many documents the query finds.
    fn count(&self, index: &str, query: Value) -> u64 {
        let (status, text) = self.send_from(
            "=",
            "POST",
            &format!("/{index}/_count"),
            &json!({ "query": query }).to_string(),
        );
        assert_eq!(status, 200, "{text}");
        serde_json::from_str::<Value>(&text).unwrap()["count"].as_u64().unwrap()
    }

    /// All indices and how many documents they have.
    fn all(&self) -> String {
        // (one that fails shows in the numbers)
        self.send_from("=", "POST", "/_refresh", "");
        self.whole("GET", "/_cat/indices?h=index,docs.count&s=index")
    }

    /// The whole body of a good answer. While there is no memory for it, it is asked for again.
    fn whole(&self, method: &str, path: &str) -> String {
        let end = Instant::now() + patience(60);
        loop {
            let (status, text) = self.once(method, path);
            if status == 200 {
                return text;
            }
            assert!(
                status == 429 && Instant::now() < end,
                "{method} {path}: {status} {text:.300}"
            );
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    fn once(&self, method: &str, path: &str) -> (u16, String) {
        let mut c = TcpStream::connect(self.http).expect("connect");
        c.set_read_timeout(Some(patience(90))).unwrap();
        let get = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{}\r\n",
            if signs_in() { BASIC } else { "" }
        );
        c.write_all(get.as_bytes()).unwrap();
        let mut text = String::new();
        c.read_to_string(&mut text).unwrap();
        let status = text.split(' ').nth(1).and_then(|s| s.parse().ok()).expect("a status");
        (status, text.split_once("\r\n\r\n").unwrap().1.to_string())
    }

    /// How many documents the indices have that `names` stands for.
    fn has(&self, names: &str) -> u64 {
        self.whole("POST", &format!("/{names}/_refresh"));
        let said = self.whole("GET", &format!("/{names}/_count"));
        serde_json::from_str::<Value>(&said).expect("json")["count"]
            .as_u64()
            .expect("a number")
    }

    /// Waits until `index` has `n` documents; more than `secs` seconds are only right where there may be no memory for them.
    fn gets(&self, index: &str, n: u64, secs: u64) {
        let end = Instant::now() + patience(secs);
        let mut has = 0;
        while has < n && Instant::now() < end {
            std::thread::sleep(Duration::from_millis(100));
            // (the index is made with the first of them)
            self.once("POST", &format!("/{index}/_refresh"));
            let said = self.once("GET", &format!("/{index}/_count"));
            let said: Value = serde_json::from_str(&said.1).unwrap_or_default();
            has = said["count"].as_u64().unwrap_or(0);
        }
        println!("  1/{}: {has} of {n} documents came into {index}", self.part);
        assert!(has >= n || self.part < 256, "{has} of {n} documents came into {index}");
    }

    /// Waits until the lifecycle policy of an index has begun to run.
    fn begins(&self, index: &str) {
        let end = Instant::now() + patience(60);
        loop {
            let (_, said) = self.once("GET", &format!("/{index}/_ilm/explain"));
            let at: Value = serde_json::from_str(&said).unwrap_or_default();
            let at = &at["indices"][index]["phase"];
            if at.is_string() && at != "new" {
                break;
            }
            assert!(Instant::now() < end, "the policy of {index} does not run: {said:.500}");
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    /// Deletes the indices whose names begin with `start`.
    fn wipe(&self, start: &str) {
        let all = self.all();
        let names = all
            .lines()
            .filter_map(|l| l.split(' ').next())
            .filter(|n| n.starts_with(start));
        let names: Vec<&str> = names.collect();
        for some in names.chunks(20) {
            let end = Instant::now() + patience(60);
            loop {
                let (status, text) = self.send_from("=", "DELETE", &format!("/{}", some.join(",")), "");
                if status == 200 {
                    break;
                }
                assert!(status == 429 && Instant::now() < end, "they stay: {status} {text}");
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    }

    #[track_caller]
    fn sql(&self, q: String) {
        self.json("POST", "/_sql", json!({ "query": q }));
    }

    #[track_caller]
    fn esql(&self, q: String) {
        self.json("POST", "/_query", json!({ "query": q }));
    }

    /// Every step of ES|QL that keeps rows or values, over the column `c` of `from`.
    #[track_caller]
    fn keeps(&self, from: &str, c: &str) {
        for step in [
            "EVAL z = LENGTH(@::string) | STATS MAX(z)",
            "KEEP @",
            "SORT @ | LIMIT 1000",
            "EVAL z = @ | SORT z DESC | LIMIT 1000",
            "STATS COUNT(*) BY @",
            "STATS z = VALUES(@)",
            "STATS z = TOP(@, 1000, \"desc\")",
            "STATS z = SAMPLE(@, 1000)",
            "STATS z = COUNT_DISTINCT(@), y = MAX(@)",
            "INLINE STATS z = MAX(@) | STATS COUNT(z)",
            "LIMIT 3 BY @ | STATS COUNT(*)",
            "MV_EXPAND @ | STATS COUNT(*)",
            "MV_EXPAND @ | STATS COUNT(*) BY @",
            "EVAL z = CONCAT(@::string, \"a\"), y = CONCAT(z, z) | SORT y",
            "EVAL z = @::string | DISSECT z \"%{a} %{b}\" | STATS COUNT(b)",
            "EVAL z = @::string | GROK z \"%{WORD:a} %{GREEDYDATA:b}\" | STATS MAX(b)",
        ] {
            self.of(step).esql(format!("{from} | {}", step.replace('@', c)));
        }
    }

    /// An index with one document, `few`.
    fn few(&self) {
        self.ok("PUT", "/few/_doc/1?refresh=true", json!({"n": 1, "t": "a b"}));
    }

    /// The documents in requests of some megabytes. One without memory for them may refuse them, and nothing else.
    #[track_caller]
    fn many_docs(&self, index: &str, docs: impl Iterator<Item = (String, Value)>) {
        let mut b = String::new();
        let from = sent_from('@');
        let send = |b: &str| {
            let (status, text) = self.send_from(&from, "POST", "/_bulk", b);
            assert!(status == 200 || status == 429, "{text}");
        };
        for (routing, d) in docs {
            b.push_str(&json!({"index": {"_index": index, "routing": routing}}).to_string());
            b.push_str(&format!("\n{d}\n"));
            if b.len() > 8 << 20 {
                send(&b);
                b.clear();
            }
        }
        if !b.is_empty() {
            send(&b);
        }
    }

    #[track_caller]
    fn redis(&self, commands: &[Vec<String>]) -> String {
        self.redis_each(commands.len(), |i| std::borrow::Cow::Borrowed(&commands[i][..]))
    }

    /// [`Target::redis`] with `n` commands that are made as they are sent: this process has the memory of the server, and
    /// all of them together may be as much.
    #[track_caller]
    fn redis_each<'c>(&self, n: usize, command: impl Fn(usize) -> std::borrow::Cow<'c, [String]> + Sync) -> String {
        let Some(kv) = self.kv else {
            return "no kv".into();
        };
        let mut c = TcpStream::connect(kv).expect("connect");
        c.set_read_timeout(Some(patience(60))).unwrap();
        let mut w = std::io::BufWriter::new(c.try_clone().unwrap());
        let mut out = Vec::new();
        let start = Instant::now();
        let from = sent_from(if self.prepares { '=' } else { '@' });
        let mut lines = Lines::default();
        let mut closed = false;
        let command = &command;
        let sent = AtomicUsize::new(0);
        let sent = &sent;
        rdb_common::thread::scope(|s| {
            // (named as the client of the tests: what it makes to send is not taken by the server)
            let client = rdb_common::thread::Builder::new().name("no_request-sends".into());
            s.spawn_as(client, move || -> std::io::Result<()> {
                for i in 0..n {
                    let args = command(i);
                    sent.fetch_add(args.iter().map(String::len).sum(), Ordering::Relaxed);
                    write!(w, "*{}\r\n", args.len())?;
                    for a in args.iter() {
                        write!(w, "${}\r\n", a.len())?;
                        w.write_all(a.as_bytes())?;
                        w.write_all(b"\r\n")?;
                    }
                }
                w.write_all(b"*1\r\n$4\r\nQUIT\r\n")?;
                w.flush()
            });
            let mut buf = [0u8; 16 << 10];
            loop {
                let got = c.read(&mut buf);
                if got
                    .as_ref()
                    .is_err_and(|e| e.kind() == std::io::ErrorKind::ConnectionReset)
                {
                    closed = true;
                    break;
                }
                let n = got.unwrap_or_else(|e| {
                    // (what still sends would wait for ever)
                    let _ = c.shutdown(std::net::Shutdown::Both);
                    let c: String = command(n - 1).iter().flat_map(|a| a.chars().take(300)).collect();
                    panic!("no answer after {:?} ({e}): {c}", start.elapsed())
                });
                if n == 0 {
                    break;
                }
                let old = out.len().saturating_sub(300);
                out.drain(..old);
                out.extend_from_slice(&buf[..n]);
                lines.take(&buf[..n]);
            }
        });
        let text = String::from_utf8_lossy(&out).into_owned();
        // (a command that does not fit into the memory is not read to its end: the connection is closed after the error)
        let first = command(0);
        let shown: String = text.replace("\r\n", " ").chars().take(200).collect();
        // (the last of the good ones is that of `QUIT`)
        let all_refused = lines.oom > 0 && lines.good <= usize::from(text.ends_with("+OK\r\n"));
        let said = match &lines.wrong {
            Some(e) => format!("kv-error {e:.200}"),
            None if all_refused => "kv-oom".into(),
            None => "kv".into(),
        };
        println!(
            "  1/{} {from}{} {:.40} {:.40} x {} ({} bytes): {said} {shown}",
            self.part,
            self.label,
            first[0],
            first.get(1).map_or("", String::as_str),
            n,
            sent.load(Ordering::Relaxed)
        );
        if start.elapsed() > Duration::from_secs(1) {
            println!("  slow: {} ms", start.elapsed().as_millis());
        }
        if closed {
            // (the server has to say that it was for want of memory)
            // (to the client, or in its log)
            // (macOS resets a connection that is closed before all of a command was read, Linux says only that it has ended)
            let told = text.trim_end().lines().last().is_some_and(|l| l.starts_with("-OOM "));
            if !told {
                println!("{CLOSED}");
            }
            return text;
        }
        let refused = text.ends_with("\r\n") && text.trim_end().lines().last().is_some_and(|l| l.contains("-OOM "));
        assert!(
            text.ends_with("+OK\r\n") || refused,
            "the connection was closed: {text}"
        );
        text
    }
}

/// Every command that writes, on a large value and on a shared copy of one: what a command needs, it has to have before
/// it changes anything.
fn kv_writes(t: &Target, kind: &str) {
    if t.kv.is_none() {
        return;
    }
    let args = words;
    let fill = "f".repeat(100);
    let long = |x: &str, n: usize| -> Vec<String> {
        let v = t.n(n);
        args(x)
            .into_iter()
            .map(|a| {
                if a == "LONG" {
                    "v".repeat(v)
                } else {
                    a.replace("FILL", &fill)
                }
            })
            .collect()
    };
    let n = t.n(600_000);
    // (the value `a`, and `o` with half of it)
    let one = |i: usize| -> Vec<String> {
        match kind {
            "list" => vec![format!("{i}{fill}")],
            "set" => vec![format!("{i}{fill}")],
            "zset" => vec![i.to_string(), format!("{i}{fill}")],
            "hash" => vec![format!("f{i}"), format!("{i}{fill}")],
            "geo" => vec![(i % 170).to_string(), (i % 80).to_string(), format!("{i}{fill}")],
            _ => vec![],
        }
    };
    let push = match kind {
        "list" => "RPUSH",
        "set" => "SADD",
        "zset" => "ZADD",
        "hash" => "HSET",
        "geo" => "GEOADD",
        _ => "",
    };
    let mut answers = Vec::new();
    let mut run_as = |t: &Target, c: &[Vec<String>]| -> String {
        let shown: String = c.last().unwrap().join(" ").chars().take(60).collect();
        let text = t.redis(c);
        let a: String = text.replace("\r\n", " ").chars().take(70).collect();
        answers.push(format!("{shown}: {a}"));
        text
    };
    let text = |key: &str, n: usize| vec!["SET".to_string(), key.into(), "x".repeat(n)];
    match kind {
        "string" => {
            run_as(t, &[text("a", t.n(100 << 20))]);
            run_as(t, &[text("o", t.n(50 << 20))]);
        }
        "json" => {
            let list = |n: usize| format!("{{\"l\":[{}],\"n\":1,\"b\":true,\"s\":\"x\"}}", many("\"abcdefgh\"", n));
            run_as(
                t,
                &[["JSON.SET", "a", "$", &list(t.n(1_500_000))].map(String::from).to_vec()],
            );
            run_as(
                t,
                &[["JSON.SET", "o", "$", &list(t.n(500_000))].map(String::from).to_vec()],
            );
        }
        "stream" => {
            for key in ["a", "o"] {
                let all: Vec<_> = (0..n / 2)
                    .map(|i| args(&format!("XADD {key} {}-1 f {i}{fill}", i + 1)))
                    .collect();
                all.chunks(20_000).for_each(|c| {
                    run_as(t, c);
                });
                run_as(t, &[args(&format!("XGROUP CREATE {key} g 0"))]);
            }
        }
        _ => {
            for (key, n) in [("a", n), ("o", n / 2)] {
                for from in (0..n).step_by(10_000) {
                    let mut c = vec![push.to_string(), key.into()];
                    c.extend((from..n.min(from + 10_000)).flat_map(&one));
                    run_as(t, &[c]);
                }
            }
        }
    }
    // `c` is a copy of `a` each time
    let commands: &[&str] = match kind {
        "list" => &[
            "LPUSH c x",
            "RPUSH c x",
            "LPUSHX c x",
            "RPUSHX c x",
            "RPUSH c LONG",
            "LPOP c",
            "RPOP c",
            "LPOP c 9999999",
            "LSET c 5 y",
            "LSET c 5 LONG",
            "LREM c 0 0FILL",
            "LREM c 0 x",
            "LTRIM c 1 -2",
            "LINSERT c BEFORE 9FILL y",
            "LINSERT c AFTER 9FILL LONG",
            "LMOVE c d LEFT RIGHT",
            "LMOVE c c LEFT RIGHT",
            "RPUSH d x|LMOVE d c LEFT RIGHT",
            "RPOPLPUSH c d",
            "BLPOP c 1",
            "BRPOP c 1",
            "BLMOVE c d LEFT RIGHT 1",
            "LMPOP 1 c LEFT COUNT 9999999",
            "BLMPOP 1 1 c LEFT COUNT 9999999",
            "BRPOPLPUSH c d 1",
            "SORT c ALPHA STORE d",
            "SORT c ALPHA STORE c",
        ],
        "set" => &[
            "SADD c x",
            "SADD c LONG",
            "SREM c 0FILL",
            "SPOP c",
            "SPOP c 9999999",
            "SPOP c 1000",
            "SMOVE c d 0FILL",
            "SMOVE a c 0FILL",
            "SINTERSTORE d c a",
            "SUNIONSTORE d c o",
            "SDIFFSTORE d c o",
            "SUNIONSTORE c c o",
            "SORT c ALPHA STORE d",
        ],
        "zset" => &[
            "ZADD c 1 x",
            "ZADD c 1 LONG",
            "ZINCRBY c 1 0FILL",
            "ZREM c 0FILL",
            "ZREMRANGEBYSCORE c 0 9999999",
            "ZREMRANGEBYRANK c 1 -2",
            "ZREMRANGEBYLEX c - +",
            "ZPOPMIN c",
            "ZPOPMAX c 9999999",
            "ZPOPMIN c 9999999",
            "ZUNIONSTORE d 2 c o",
            "ZINTERSTORE d 2 c a",
            "ZDIFFSTORE d 2 c o",
            "ZUNIONSTORE c 2 c o",
            "ZRANGESTORE d c 0 -1",
            "ZMPOP 1 c MIN COUNT 9999999",
            "BZMPOP 1 1 c MIN COUNT 9999999",
            "BZPOPMIN c 1",
            "BZPOPMAX c 1",
            "SORT c ALPHA STORE d",
        ],
        "hash" => &[
            "HSET c x y",
            "HSET c x LONG",
            "HMSET c x y",
            "HSETNX c x y",
            "HDEL c f1",
            "HINCRBY c x 1",
            "HINCRBYFLOAT c x 1.5",
        ],
        "geo" => &[
            "GEOADD c 1 1 x",
            "GEORADIUS c 0 0 30000 km STORE d",
            "GEORADIUSBYMEMBER c 0FILL 30000 km STORE d",
            "GEOSEARCHSTORE d c FROMLONLAT 0 0 BYRADIUS 30000 km",
        ],
        "string" => &[
            "SET c LONG",
            "SETNX new LONG",
            "SETEX c 100 LONG",
            "PSETEX c 100000 LONG",
            "GETSET c LONG",
            "GETDEL c",
            "GETEX c EX 100",
            "SET c x GET",
            "MSET c LONG d LONG",
            "MSETNX e LONG f LONG",
            "APPEND c x",
            "APPEND c LONG",
            "SETRANGE c 5 x",
            "SETRANGE c 250000000 x",
            "SETBIT c 1 1",
            "SETBIT c 2000000000 1",
            "SETRANGE new 200000000 x",
            "BITOP NOT d c",
            "BITOP AND d c o",
            "BITFIELD c SET u8 0 1",
            "BITFIELD c SET u8 2000000000 1",
            "PFADD p a b",
            "PFMERGE p p q",
            "INCR i",
            "DECR i",
            "INCRBY i 5",
            "DECRBY i 5",
            "INCRBYFLOAT i 1.5",
        ],
        "json" => &[
            "JSON.SET c $.n 2",
            "JSON.SET c $.l[*] 2",
            "JSON.SET c $.l[*] {\"a\":[1,2,3]}",
            "JSON.MSET c $.n 2 d $ [1]",
            "JSON.DEL c $.l[*]",
            "JSON.FORGET c $.n",
            "JSON.NUMINCRBY c $.n 1",
            "JSON.NUMMULTBY c $.n 2",
            "JSON.STRAPPEND c $.s \"abc\"",
            "JSON.STRAPPEND c $.l[*] \"abcdefghabcdefghabcdefgh\"",
            "JSON.ARRAPPEND c $.l 1",
            "JSON.ARRINSERT c $.l 0 1",
            "JSON.ARRPOP c $.l",
            "JSON.ARRTRIM c $.l 1 5",
            "JSON.TOGGLE c $.b",
            "JSON.CLEAR c $",
            "JSON.MERGE c $ {\"m\":1}",
            "JSON.MERGE c $.l null",
        ],
        _ => &[
            "XADD c * f v",
            "XADD c * f LONG",
            "XADD c MAXLEN 1 * f v",
            "XDEL c 1-1",
            "XTRIM c MAXLEN 1",
            "XREADGROUP GROUP g one STREAMS c >",
            "XREADGROUP GROUP g one NOACK STREAMS c >",
            "XGROUP CREATE c h 0",
            "XGROUP SETID c g 0",
            "XGROUP DESTROY c g",
            "XGROUP CREATECONSUMER c g two",
            "XACK c g 1-1",
            "XCLAIM c g two 0 1-1",
            "XSETID c 99999999-1",
            "XREADGROUP GROUP g one COUNT 9 STREAMS c >",
        ],
    };
    let keys = [
        "DEL c",
        "UNLINK c",
        "EXPIRE c 100",
        "PEXPIRE c 100000",
        "EXPIREAT c 99999999999",
        "PEXPIREAT c 99999999999999",
        "EXPIRE c 100|PERSIST c",
        "RENAME c d",
        "RENAMENX c e",
        "COPY c e",
        "MOVE c 1",
        "SWAPDB 0 1",
        "DEL c d",
    ];
    // how much there is of a value
    let size = |key: &str| match kind {
        "list" => args(&format!("LLEN {key}")),
        "set" => args(&format!("SCARD {key}")),
        "zset" | "geo" => args(&format!("ZCARD {key}")),
        "hash" => args(&format!("HLEN {key}")),
        "string" => args(&format!("STRLEN {key}")),
        "json" => args(&format!("JSON.ARRLEN {key} $.l")),
        _ => args(&format!("XLEN {key}")),
    };
    // (of both databases: `MOVE` has its key in the other)
    let clean = || {
        let gone = args("DEL c d e f new p q i");
        match std::env::var(NODES).is_ok_and(|n| n == "0") {
            true => t.prepares().redis(&[gone.clone(), args("SELECT 1"), gone]),
            false => t.prepares().redis(&[gone]),
        }
    };
    for c in commands.iter().chain(&keys) {
        let swaps = *c == "SWAPDB 0 1";
        // (what has to be there before it, and the command)
        let (before, c) = c.split_once('|').map_or((None, *c), |(b, c)| (Some(args(b)), c));
        let t = &t.of(&format!("{kind}:{c}"));
        for transaction in [false, true] {
            clean();
            // (an element that is moved is not there a second time)
            let c = if transaction {
                c.replace("SMOVE a c 0FILL", "SMOVE a c 1FILL")
            } else {
                c.to_string()
            };
            let mut all = vec![args("COPY a c REPLACE")];
            all.extend(before.clone());
            if transaction {
                // (after it another change is made)
                all.extend([args("MULTI"), long(&c, 80 << 20), args("DEL e f new"), args("EXEC")]);
            } else {
                all.push(long(&c, 80 << 20));
            }
            let said = run_as(t, &all);
            if swaps {
                run_as(t, &[args(&c)]);
            } else if said.starts_with(":1\r\n") && said.contains("-OOM ") {
                // what is refused has changed nothing
                let t = t.prepares();
                let has = t.redis(&[size("c")]);
                assert_eq!(
                    has,
                    t.redis(&[size("a")]),
                    "{c} is refused, and has changed a part: {said}"
                );
                if before.is_none() {
                    let made = t.redis(&[args("EXISTS d e f new p q i")]);
                    assert!(made.starts_with(":0"), "{c} is refused, and has made something: {said}");
                }
            }
        }
    }
    clean();
    if kind == "stream" {
        // (all of it is pending, and another consumer gets it)
        let copy = args("COPY a c REPLACE");
        run_as(t, &[copy, args("XREADGROUP GROUP g one STREAMS c >")]);
        run_as(t, &[args("XCLAIM c g two 0 1-1 2-1 3-1")]);
        run_as(t, &[args("XACK c g 1-1 2-1")]);
        run_as(t, &[args("XAUTOCLAIM c g two 0 0 COUNT 9999999")]);
        run_as(t, &[args("XTRIM c MAXLEN 0")]);
    }
    // what is there in the text of a dump, and from a script
    run_as(t, &[args("COPY a c REPLACE"), args("DUMP c")]);
    let script = "redis.call('COPY','a','c','REPLACE') redis.call('RENAME','c','d') return redis.call('DEL','d')";
    run_as(t, &[vec!["EVAL".into(), script.into(), "0".into()]]);
    run_as(t, &[args("COPY a c"), args("FLUSHDB")]);
    run_as(t, &[args("FLUSHALL")]);
    println!("  1/{}:\n    {}", t.part, answers.join("\n    "));
    let refused = answers.iter().filter(|a| a.contains("OOM")).count();
    println!("  1/{}: {refused} of {} refused", t.part, answers.len());
}

fn words(x: &str) -> Vec<String> {
    x.split(' ').map(String::from).collect()
}

/// A repository for snapshots, and where it is.
fn repository(t: &Target) -> (String, std::path::PathBuf) {
    let r = format!("/_snapshot/r{}", t.part);
    let place = std::env::temp_dir().join(format!("ryntar-memory-{}", std::process::id()));
    let place = place.join("repo").join(t.ix());
    t.ok("PUT", &r, json!({"type": "fs", "settings": {"location": place}}));
    (r, place)
}

/// Snapshots of `index`, and all that is asked of them.
#[track_caller]
fn snapshots(t: &Target, index: &str) {
    let (r, _) = repository(t);
    let what = json!({"indices": index, "include_global_state": true});
    let had = t.has(index);
    let made = ["one", "two", "three"].map(|s| {
        let path = format!("{r}/{s}?wait_for_completion=true");
        t.json("PUT", &path, what.clone()) == 200
    });
    // (one that is not there is a 500 for Elasticsearch, too)
    let restore = |k: usize, s: &str, to: Value| {
        if made[k] && t.json("POST", &format!("{r}/{s}/_restore?wait_for_completion=true"), to) == 200 {
            assert_eq!(t.has("back-*"), had, "documents of {index} that are back from {s}");
        }
    };
    t.send("GET", &format!("{r}/_all"), "");
    t.send("GET", &format!("{r}/_all?index_details=true"), "");
    t.send("GET", &format!("{r}/one,two,three/_status"), "");
    t.send("GET", &format!("/_cat/snapshots/r{}", t.part), "");
    let to = json!({"indices": index, "rename_pattern": "^", "rename_replacement": "back-"});
    restore(0, "one", to.clone());
    t.wipe("back-");
    restore(1, "two", to.clone());
    t.wipe("back-");
    // (on threads of their own, side by side with a request that waits)
    t.json("PUT", &format!("{r}/four"), what.clone());
    let mut all = to;
    all["include_global_state"] = json!(true);
    restore(2, "three", all);
    t.wipe("back-");
    t.send("DELETE", &format!("{r}/four"), "");
    t.send("DELETE", &format!("{r}/one"), "");
    t.send("POST", &format!("{r}/_cleanup"), "");
    t.send("DELETE", &format!("{r}/two,three"), "");
}

fn many(what: &str, n: usize) -> String {
    vec![what; n].join(",")
}

fn map(n: usize, f: impl Fn(usize) -> (String, Value)) -> Value {
    Value::Object((0..n).map(f).collect::<Map<String, Value>>())
}

/// `{name: v}`
fn one(name: &str, v: Value) -> Value {
    Value::Object([(name.to_string(), v)].into_iter().collect())
}

/// 65,001 buckets.
#[track_caller]
fn histogram(t: &Target, with: Value, aggs: Value) {
    t.few();
    let mut h = json!({"field": "n", "interval": 1, "min_doc_count": 0, "extended_bounds": {"min": 0, "max": 65000}});
    for (k, v) in with.as_object().unwrap() {
        h[k] = v.clone();
    }
    t.json(
        "POST",
        "/few/_search",
        json!({"size": 0, "aggs": {"h": {"histogram": h, "aggs": aggs}}}),
    );
}

#[track_caller]
fn script(t: &Target, source: String) {
    t.few();
    let aggs = json!({"m": {"scripted_metric": {
        "init_script": "state.x = 1", "map_script": "state.x = 1", "combine_script": source, "reduce_script": "return 1"}}});
    t.json("POST", "/few/_search", json!({"size": 0, "aggs": aggs}));
}

/// The `id` of a search that is kept: near the start of its answer.
fn id_of(said: &str) -> Option<&str> {
    said.split_once("\"id\":\"")?.1.split('"').next()
}

/// A script with the usual limit of steps (a `scripted_metric` goes on until nobody waits for it).
#[track_caller]
fn shown(t: &Target, source: String) {
    t.json(
        "POST",
        "/few/_search",
        json!({"script_fields": {"f": {"script": {"source": source}}}}),
    );
}

/// `field` becomes `text` 2^`times` times.
fn doubled(field: &str, times: usize) -> Vec<Value> {
    vec![json!({"set": {"field": field, "value": format!("{{{{{field}}}}}{{{{{field}}}}}")}}); times]
}

/// Doublings of this round, `full` in the last.
fn doublings(t: &Target, full: usize) -> usize {
    full - t.part.ilog2() as usize
}

#[track_caller]
fn simulate(t: &Target, processors: Vec<Value>, doc: Value) {
    t.json(
        "POST",
        "/_ingest/pipeline/_simulate",
        json!({"pipeline": {"processors": processors}, "docs": [{"_source": doc}]}),
    );
}

/// Pipelines that fail each document with a message of some length.
#[track_caller]
fn failing(t: &Target, name: &str, message: usize) {
    let fail = json!({"fail": {"message": "m".repeat(message)}});
    t.json(
        "PUT",
        &format!("/_ingest/pipeline/{name}"),
        json!({ "processors": [fail] }),
    );
}

/// What a service answers to every request for embeddings.
#[derive(Clone, Copy)]
enum Says {
    /// a vector of so many numbers for each text
    Vectors(usize),
    /// these signs again and again, a gigabyte of them
    Same(&'static str),
}

/// An inference service on a port of its own. It has the memory of the server, so it takes little of it itself.
fn embeddings(says: Says) -> String {
    let l = TcpListener::bind("127.0.0.1:0").expect("a port");
    let url = format!("http://{}/v1/embeddings", l.local_addr().expect("address"));
    let answer = move |mut to: TcpStream| -> Option<()> {
        let mut from = BufReader::with_capacity(4096, to.try_clone().ok()?);
        let (mut len, mut h) = (0usize, String::new());
        while h != "\r\n" {
            h.clear();
            if from.read_line(&mut h).ok()? == 0 {
                return None;
            }
            if let Some(n) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                len = n.trim().parse().ok()?;
            }
        }
        // (the texts are the strings of the only list, and have no signs that are escaped)
        let (mut within, mut quotes, mut buf) = (false, 0, [0u8; 4096]);
        while len > 0 {
            let n = from.read(&mut buf[..len.min(4096)]).ok().filter(|n| *n > 0)?;
            len -= n;
            for b in &buf[..n] {
                match b {
                    b'[' => within = true,
                    b']' => within = false,
                    b'"' if within => quotes += 1,
                    _ => {}
                }
            }
        }
        to.write_all(b"HTTP/1.1 200 OK\r\nconnection: close\r\n\r\n").ok()?;
        match says {
            Says::Same(what) => {
                let some = what.repeat(4096 / what.len());
                for _ in 0..1 << 18 {
                    to.write_all(some.as_bytes()).ok()?;
                }
            }
            Says::Vectors(dims) => {
                to.write_all(b"{\"object\":\"list\",\"model\":\"m\",\"data\":[").ok()?;
                // (of the length one)
                let number = 1.0 / (dims as f64).sqrt();
                let numbers = format!("{number},").repeat(dims - 1);
                for i in 0..(quotes / 2).max(1) {
                    let comma = if i == 0 { "" } else { "," };
                    write!(
                        to,
                        "{comma}{{\"object\":\"embedding\",\"index\":{i},\"embedding\":[{numbers}{number}]}}"
                    )
                    .ok()?;
                }
                to.write_all(b"],\"usage\":{\"prompt_tokens\":1,\"total_tokens\":1}}")
                    .ok()?;
            }
        }
        Some(())
    };
    rdb_common::thread::spawn(move || {
        for s in l.incoming().flatten() {
            let _ = answer(s);
        }
    });
    url
}

type Attack = (&'static str, fn(&Target));

/// The full sizes are those a request may have: some megabytes at most.
const ATTACKS: &[Attack] = &[
    // --- what was accepted is read again
    ("names of ignored fields", |t| {
        let i = t.ix();
        // (a name in each row is a small part of the text of the document only once)
        let name = |k: usize| format!("{k:02}{}", "n".repeat(60_000));
        let fields = map(60, |k| (name(k), json!({"type": "keyword", "ignore_above": 1})));
        t.json("PUT", &format!("/{i}"), json!({"mappings": {"properties": fields}}));
        for d in 0..t.n(300) {
            let doc = map(60, |k| (name(k), json!("ab")));
            t.json("PUT", &format!("/{i}/_doc/{d}"), doc);
        }
        t.send("POST", &format!("/{i}/_forcemerge?max_num_segments=1"), "");
        t.json(
            "POST",
            &format!("/{i}/_search"),
            json!({"query": {"exists": {"field": "_ignored"}}, "size": 1, "_source": false}),
        );
    }),
    ("long routings", |t| {
        let i = t.ix();
        t.ok("PUT", &format!("/{i}"), json!({}));
        let docs = (0..t.n(9000)).map(|k| (format!("{k:08}{}", "r".repeat(32_000)), json!({"n": k})));
        t.many_docs(&i, docs);
        t.send("POST", &format!("/{i}/_forcemerge?max_num_segments=1"), "");
        t.send("GET", &format!("/{i}/_search?size=10"), "");
        // (a segment has its routings in memory: those of all sizes together are more than there is)
        t.wipe(&i);
    }),
    ("aliases of a new index", |t| {
        let i = t.ix();
        // (as text: the trees of it would take the memory of the server, which is in this process)
        let aliases = |name: &str, n: usize| {
            let filter = format!("{{\"filter\":{{\"terms\":{{\"n\":[{}]}}}}}}", many("1", t.n(200_000)));
            let list: Vec<String> = (0..n).map(|a| format!("\"{i}{name}{a}\":{filter}")).collect();
            format!("{{\"aliases\":{{{}}}}}", list.join(","))
        };
        t.send("PUT", &format!("/{i}"), &aliases("a", 100));
        t.send(
            "PUT",
            &format!("/_index_template/{i}"),
            &format!("{{\"index_patterns\":[\"{i}-*\"],\"template\":{}}}", aliases("t", 20)),
        );
        for k in 0..20 {
            t.json("PUT", &format!("/{i}-{k}"), json!({}));
        }
    }),
    // --- metadata, shared by all nodes
    ("many small aliases", |t| {
        let i = t.ix();
        for k in 0..20 {
            t.ok(
                "PUT",
                &format!("/{i}-{k}"),
                json!({"settings": {"number_of_shards": 1}}),
            );
        }
        let adds: Vec<Value> = (0..t.n(200_000))
            .map(|a| json!({"add": {"index": format!("{i}-*"), "alias": format!("{i}a{a}")}}))
            .collect();
        t.json("POST", "/_aliases", json!({ "actions": adds }));
        t.json("PUT", &format!("/{i}-*/_alias/{}", "a".repeat(t.n(60_000))), json!({}));
        let long = json!({"add": {"index": format!("{i}-*"), "alias": "a".repeat(t.n(20_000_000))}});
        t.json("POST", "/_aliases", json!({ "actions": [long] }));
        t.send("DELETE", &format!("/{i}-*/_alias/{i}a*"), "");
    }),
    ("aliases that stay", |t| {
        // (they are read again by the start that follows)
        let i = t.ix();
        for k in 0..10 {
            t.ok(
                "PUT",
                &format!("/{i}-{k}"),
                json!({"settings": {"number_of_shards": 1}}),
            );
        }
        let names: Vec<String> = (0..t.n(2000)).map(|a| format!("{i}a{a}")).collect();
        let filter = json!({"terms": {"n": vec![1; t.n(60_000)]}});
        t.json(
            "POST",
            "/_aliases",
            json!({"actions": [{"add": {"index": format!("{i}-*"), "aliases": names, "filter": filter,
                "routing": "r".repeat(t.n(200_000))}}]}),
        );
    }),
    ("documents of the masters", |t| {
        for k in 0..12 {
            let list: Vec<Value> = (0..t.n(200_000))
                .map(|n| json!({"set": {"field": "a", "value": n}}))
                .collect();
            t.json(
                "PUT",
                &format!("/_ingest/pipeline/{}-{k}", t.ix()),
                json!({ "processors": list }),
            );
            t.json(
                "PUT",
                &format!("/_component_template/{}-{k}", t.ix()),
                json!({"template": {"settings": {}}, "_meta": {"x": "y".repeat(t.n(20_000_000))}}),
            );
            t.send("DELETE", &format!("/_ingest/pipeline/{}-{k}", t.ix()), "");
            t.send("DELETE", &format!("/_component_template/{}-{k}", t.ix()), "");
        }
    }),
    // --- documents
    ("copies to many fields of a long name", |t| {
        let (i, name) = (t.ix(), "k".repeat(65_000));
        let to: Vec<String> = (0..t.n(4500)).map(|i| format!("t{i}")).collect();
        let templates = json!([{"d": {"match": "*", "mapping": {"type": "text", "copy_to": to}}}]);
        let mut props = map(t.n(4500), |i| (format!("t{i}"), json!({"type": "text"})));
        props["x"] = json!({"type": "keyword"});
        t.json(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"index.mapping.total_fields.limit": 20_000},
                "mappings": {"dynamic_templates": templates, "properties": props}}),
        );
        for n in 0..5 {
            t.json("PUT", &format!("/{i}/_doc/{n}"), one(&format!("{n}{name}"), json!("a")));
        }
        t.send("DELETE", &format!("/{i}"), "");
    }),
    ("aliases of a field with a long option", |t| {
        let i = t.ix();
        let templates = json!([{"d": {"match": "*", "mapping": {"type": "alias", "path": "big"}}}]);
        let big = json!({"type": "keyword", "meta": {"k": "v"}, "null_value": "y".repeat(t.n(900_000))});
        // (a document makes such an alias, too, but may not write to it)
        t.json(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"dynamic_templates": templates, "properties": {"big": big}}}),
        );
        for n in 0..40 {
            let aliases = map(20, |k| (format!("f{n}_{k}"), json!({"type": "alias", "path": "big"})));
            t.json("PUT", &format!("/{i}/_mapping"), json!({ "properties": aliases }));
            t.json("PUT", &format!("/{i}/_doc/{n}"), json!({"big": "a"}));
        }
        t.send("DELETE", &format!("/{i}"), "");
    }),
    ("an object template below a long name", |t| {
        let i = t.ix();
        let props = map(t.n(5000), |i| (format!("p{i}"), json!({"type": "long"})));
        let templates = json!([{"d": {"match": "*", "mapping": {"type": "object", "properties": props}}}]);
        t.json(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"index.mapping.total_fields.limit": 1_000_000}, "mappings": {"dynamic_templates": templates}}),
        );
        let doc = map(20, |n| (format!("{n}{}", "k".repeat(20_000)), json!({})));
        t.json("PUT", &format!("/{i}/_doc/1"), doc);
        t.send("DELETE", &format!("/{i}"), "");
    }),
    ("long messages of a failing pipeline", |t| {
        let i = t.ix();
        failing(t, &i, t.n(256 << 10));
        for path in [
            format!("/{i}/_bulk?pipeline={i}"),
            format!("/{i}/_bulk?pipeline={i}&filter_path=items"),
        ] {
            let docs =
                "{\"index\":{}}\n{\"n\":1}\n".repeat(50_000) + "{\"index\":{\"pipeline\":\"_none\"}}\n{\"n\":1}\n";
            t.send("POST", &path, &docs);
        }
    }),
    ("constants of nested objects", |t| {
        let i = t.ix();
        let props = json!({"o": {"type": "nested", "properties": {
            "c": {"type": "constant_keyword", "value": "c".repeat(t.n(1_000_000))}, "n": {"type": "long"}}}});
        t.json("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        t.json(
            "PUT",
            &format!("/{i}/_doc/1?refresh=true"),
            json!({"o": vec![json!({"n": 1}); 9000]}),
        );
    }),
    ("a shape copied into many fields", |t| {
        let i = t.ix();
        let n = t.n(500);
        let mut props = map(n, |i| (format!("s{i}"), json!({"type": "geo_shape"})));
        let to: Vec<String> = (0..n).map(|i| format!("s{i}")).collect();
        props["g"] = json!({"type": "keyword", "ignore_above": 1, "copy_to": to});
        t.json("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        let ring: Vec<String> = (0..200_000).map(|i| format!("{}.5 {}", i % 170, i % 80)).collect();
        t.json(
            "PUT",
            &format!("/{i}/_doc/1?refresh=true"),
            json!({"g": format!("LINESTRING({})", ring.join(","))}),
        );
        t.send("DELETE", &format!("/{i}"), "");
    }),
    ("points with many fields in them", |t| {
        let i = t.ix();
        let subs = map(t.n(500), |i| {
            let ty = ["keyword", "text", "geo_point"][i % 3];
            (format!("s{i}"), json!({"type": ty}))
        });
        let props = json!({"g": {"type": "geo_point", "fields": subs}});
        t.json("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        let points: Vec<Value> = (0..100_000).map(|i| json!([i % 170, i % 80])).collect();
        t.json("PUT", &format!("/{i}/_doc/1?refresh=true"), json!({"g": points}));
        t.send("DELETE", &format!("/{i}"), "");
    }),
    ("ignored fields of many documents", |t| {
        let i = t.ix();
        let props = map(100, |k| {
            (
                format!("{k}{}", "k".repeat(2000)),
                json!({"type": "keyword", "ignore_above": 1}),
            )
        });
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        for _ in 0..4 {
            let doc = map(100, |k| (format!("{k}{}", "k".repeat(2000)), json!("ab")));
            let docs = format!("{{\"index\":{{}}}}\n{doc}\n").repeat(t.n(400));
            t.send("POST", &format!("/{i}/_bulk?refresh=true"), &docs);
        }
        t.send("POST", &format!("/{i}/_forcemerge?max_num_segments=1"), "");
        let ignored = json!({"size": 0, "aggs": {"i": {"terms": {"field": "_ignored"}}}});
        t.json("POST", &format!("/{i}/_search"), ignored);
    }),
    ("merges of large documents", |t| {
        let i = t.ix();
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"properties": {"k": {"type": "keyword"}}}}),
        );
        for d in 0..12 {
            let list: Vec<String> = (0..t.n(300_000)).map(|k| format!("{d}-{k}")).collect();
            t.json("PUT", &format!("/{i}/_doc/{d}?refresh=true"), json!({ "k": list }));
        }
        t.send("POST", &format!("/{i}/_forcemerge?max_num_segments=1"), "");
        t.json(
            "POST",
            &format!("/{i}/_search"),
            json!({"size": 0, "aggs": {"k": {"terms": {"field": "k"}}}}),
        );
        t.send("DELETE", &format!("/{i}"), "");
    }),
    ("hashes that a pipeline makes longer", |t| {
        if t.kv.is_none() {
            return;
        }
        let i = t.ix();
        let targets: Vec<String> = (0..t.n(100_000)).map(|k| format!("f{k}")).collect();
        let csv = json!({"csv": {"field": "v", "target_fields": targets, "empty_value": "e".repeat(200)}});
        t.json("PUT", &format!("/_ingest/pipeline/{i}"), json!({ "processors": [csv] }));
        let settings = json!({"index.default_pipeline": i, "index.mapping.total_fields.limit": 100_000});
        t.json(
            "PUT",
            &format!("/{i}"),
            json!({"settings": settings, "mappings": {"dynamic": false}}),
        );
        t.json("PUT", &format!("/_kv/_index/{i}"), json!({"prefix": format!("{i}:")}));
        let s = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<String>>();
        let c: Vec<_> = (0..50)
            .map(|k| s(&["HSET", &format!("{i}:{k}"), "v", &",".repeat(t.n(100_000))]))
            .collect();
        println!("  1/{}: {:?}", t.part, t.redis(&c));
        t.gets(&i, 50, 20);
        t.send("DELETE", &format!("/_kv/_index/{i}"), "");
    }),
    ("commands and messages of many values", |t| {
        let list = format!("[{}]", many("0", t.n(8_000_000)));
        if t.kv.is_some() {
            t.send("POST", "/_kv/_command", &list);
        }
        t.send("POST", "/_mcp", &list);
        t.send(
            "POST",
            "/_mcp",
            &format!("{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{{\"name\":\"run\",\"arguments\":{list}}}}}"),
        );
    }),
    ("one hash of many bytes in an index", |t| {
        let i = t.ix();
        t.json("PUT", &format!("/_kv/_index/{i}"), json!({"prefix": format!("{i}:")}));
        let s = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<String>>();
        let mut hset = s(&["HSET", &format!("{i}:1")]);
        for f in 0..40 {
            hset.push(format!("f{f}"));
            hset.push("\u{1}".repeat(t.n(1 << 20)));
        }
        println!("  1/{}: {:?}", t.part, t.redis(&[hset]));
        t.gets(&i, 1, 20);
        t.send("DELETE", &format!("/_kv/_index/{i}"), "");
        println!("  {:?}", t.redis(&[s(&["DEL", &format!("{i}:1")])]));
    }),
    ("one hash in many fields of a search index", |t| {
        let s = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<String>>();
        for kind in ["TAG", "TEXT"] {
            let mut create = s(&["FT.CREATE", "one", "ON", "HASH", "PREFIX", "1", "one:", "SCHEMA"]);
            for f in 0..1000 {
                create.extend(s(&["v", "AS", &format!("v{f}"), kind]));
            }
            let words: Vec<String> = (0..t.n(200_000)).map(|w| format!("w{w}")).collect();
            let c = [
                create,
                s(&["HSET", "one:1", "v", &words.join(if kind == "TAG" { "," } else { " " })]),
                s(&["FT.SEARCH", "one", "w1"]),
                s(&["FT.SEARCH", "one", "@v1:{w1}"]),
                s(&["FT.DROPINDEX", "one"]),
                s(&["DEL", "one:1"]),
            ];
            println!("  1/{}: {:?}", t.part, t.redis(&c));
        }
    }),
    ("many search indexes of the same hashes", |t| {
        let s = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<String>>();
        let words: Vec<String> = (0..t.n(100_000)).map(|w| format!("w{w}")).collect();
        let mut c: Vec<_> = (0..20)
            .map(|k| s(&["HSET", &format!("same:{k}"), "v", &words.join(" ")]))
            .collect();
        for x in 0..20 {
            let name = format!("x{x}");
            c.push(s(&["FT.CREATE", &name, "PREFIX", "1", "same:", "SCHEMA", "v", "TEXT"]));
        }
        c.extend((0..20).map(|x| s(&["FT.SEARCH", &format!("x{x}"), "w1", "LIMIT", "0", "1"])));
        c.extend((0..20).map(|x| s(&["FT.DROPINDEX", &format!("x{x}")])));
        c.extend((0..20).map(|k| s(&["DEL", &format!("same:{k}")])));
        println!("  1/{}: {:?}", t.part, t.redis(&c));
    }),
    ("answers of commands that grow when written", |t| {
        let s = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<String>>();
        let text = "\u{1}".repeat(t.n(12_000_000));
        let doc = serde_json::to_string(&text).unwrap();
        let mut get = vec!["JSON.MGET"];
        get.extend(vec!["j"; 100]);
        get.push("$");
        println!(
            "  1/{}: {:?}",
            t.part,
            t.redis(&[s(&["JSON.SET", "j", "$", &doc]), s(&get), s(&["DEL", "j"])])
        );
        println!("  1/{}: {:?}", t.part, t.redis(&[s(&["SET", "c", &text])]));
        if t.kv.is_some() {
            let mut get = vec!["MGET"];
            get.extend(vec!["c"; 100]);
            t.json("POST", "/_kv/_command", json!(get));
            t.json("POST", "/_kv/_command", json!(["GET", "c"]));
        }
        println!("  {:?}", t.redis(&[s(&["DEL", "c"])]));
    }),
    // --- answers
    ("percolated documents", |t| {
        let i = t.ix();
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"properties": {"q": {"type": "percolator"}, "t": {"type": "text"}}}}),
        );
        t.docs(&i, (0..50).map(|_| json!({"q": {"match": {"t": "a"}}})));
        let text = "a ".repeat(t.n(400_000));
        let docs = vec![json!({ "t": text }); 20];
        t.json(
            "POST",
            &format!("/{i}/_search"),
            json!({"query": {"percolate": {"field": "q", "documents": docs}}, "size": 50,
                "highlight": {"pre_tags": ["<".repeat(100)], "post_tags": [">"], "fields": {"t": {"number_of_fragments": 0}}}}),
        );
        t.send("DELETE", &format!("/{i}"), "");
    }),
    ("a search of many that takes all", |t| {
        t.few();
        let subs = one(&"a".repeat(5000), json!({"max": {"field": "n"}}));
        let h =
            json!({"field": "n", "interval": 1, "min_doc_count": 0, "extended_bounds": {"min": 0, "max": t.n(65_000)}});
        let large = json!({"size": 0, "aggs": {"h": {"histogram": h, "aggs": subs}}});
        let small = json!({"query": {"match_all": {}}});
        let (status, text) = t.send("POST", "/few/_msearch", &format!("{{}}\n{small}\n{{}}\n{large}\n"));
        // (the small one has its answer whatever becomes of the other, if there is room to write both)
        assert!(status == 429 || text.contains("\"_id\":\"1\""), "{text}");
    }),
    ("scripts that make documents long", |t| {
        let i = t.ix();
        t.docs(&i, (0..2500).map(|k| json!({"k": k, "t": "0123456789"})));
        let source =
            "if (ctx._source.k >= 1000) { for (int j = 0; j < params.n; j++) { ctx._source.t += ctx._source.t } }";
        let n = doublings(t, 14);
        t.json(
            "POST",
            &format!("/{i}/_update_by_query?refresh=true"),
            json!({"script": {"source": source, "params": {"n": n}}}),
        );
        t.send("DELETE", &format!("/{i}"), "");
    }),
    ("a long name in every bucket", |t| {
        for path in ["/few/_search", "/few/_search?request_cache=true"] {
            t.few();
            let h =
                json!({"field": "n", "interval": 1, "min_doc_count": 0, "extended_bounds": {"min": 0, "max": 65000}});
            let subs = one(&"a".repeat(t.n(5000)), json!({"max": {"field": "n"}}));
            t.json(
                "POST",
                path,
                json!({"size": 0, "aggs": {"h": {"histogram": h, "aggs": subs}}}),
            );
        }
    }),
    ("histograms side by side", |t| {
        let h = json!({"histogram": {"field": "n", "interval": 1, "min_doc_count": 0, "extended_bounds": {"min": 0, "max": 65000 / 30}}});
        let subs = map(30, |i| (format!("s{i}"), json!({"max": {"field": "n"}})));
        t.few();
        // (first: the other is refused in every size, and what it took may still be on its way back)
        t.json(
            "POST",
            "/few/_search",
            json!({"size": 0, "aggs": map(t.n(3000), |i| (format!("h{i}"), h.clone()))}),
        );
        histogram(t, json!({}), subs);
    }),
    ("objects below a long name", |t| {
        let (i, name) = (t.ix(), "k".repeat(64_000));
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"dynamic": false}}));
        let v = map(t.n(100_000), |i| (format!("a{i}"), json!({})));
        t.json("POST", &format!("/{i}/_doc"), one(&name, v));
    }),
    ("fields below a long name", |t| {
        let name = "k".repeat(64_000);
        let v = map(t.n(100_000), |i| (format!("a{i}"), json!(1)));
        t.json("POST", &format!("/{}/_doc", t.ix()), one(&name, v));
    }),
    ("a mapping below a long name", |t| {
        let name = "k".repeat(64_000);
        let v = map(t.n(100_000), |i| (format!("a{i}"), json!({"type": "long"})));
        t.json(
            "PUT",
            &format!("/{}", t.ix()),
            json!({"settings": {"index.mapping.total_fields.limit": 200_000},
                "mappings": {"properties": one(&name, json!({"properties": v}))}}),
        );
    }),
    ("flattened keys below a long name", |t| {
        let i = t.ix();
        let props = json!({"fl": {"type": "flattened"}});
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        let v = map(t.n(100_000), |i| (format!("a{i}"), json!(1)));
        t.json(
            "POST",
            &format!("/{i}/_doc"),
            json!({"fl": one(&"k".repeat(32_000), v)}),
        );
    }),
    ("ignored values of a long name", |t| {
        let (i, name) = (t.ix(), "k".repeat(30_000));
        let props = one(&name, json!({"type": "long", "ignore_malformed": true}));
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        let v = vec!["a"; t.n(1_000_000)];
        t.json("POST", &format!("/{i}/_doc"), one(&name, json!(v)));
    }),
    ("values in many sub-fields", |t| {
        let i = t.ix();
        let fields = map(900, |i| (format!("f{i}"), json!({"type": "long"})));
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"index.mapping.total_fields.limit": 2000},
                "mappings": {"properties": {"n": {"type": "long", "fields": fields}}}}),
        );
        t.json("POST", &format!("/{i}/_doc"), json!({"n": vec![1; t.n(200_000)]}));
    }),
    ("nested objects of a long name", |t| {
        let (i, name) = (t.ix(), "k".repeat(64_000));
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"properties": one(&name, json!({"type": "nested"}))}}),
        );
        t.docs(
            &i,
            (0..20).map(|_| one(&name, Value::Array(vec![json!({}); t.n(10_000)]))),
        );
        let all = json!({"nested": {"path": name, "query": {"match_all": {}}}});
        t.json("POST", &format!("/{i}/_search"), json!({ "query": all }));
    }),
    ("copies out of nested objects", |t| {
        let i = t.ix();
        let to: Vec<String> = (0..300).map(|i| format!("f{i}")).collect();
        let mut props = map(300, |i| (format!("f{i}"), json!({"type": "text"})));
        props["n"] = json!({"type": "nested", "properties": {"t": {"type": "text", "copy_to": to}}});
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"index.mapping.total_fields.limit": 2000}, "mappings": {"properties": props}}),
        );
        t.json(
            "POST",
            &format!("/{i}/_doc"),
            json!({"n": [{"t": "ab ".repeat(t.n(3_000_000))}]}),
        );
    }),
    ("a regular expression of a dynamic template", |t| {
        let p = "\\w".repeat(t.n(1_000_000));
        t.json(
            "PUT",
            &format!("/{}", t.ix()),
            json!({"mappings": {"dynamic_templates": [
                {"a": {"match_pattern": "regex", "match": p, "mapping": {"type": "keyword"}}}]}}),
        );
    }),
    ("documents of an mget", |t| {
        t.ok(
            "PUT",
            "/few/_doc/big?refresh=true",
            json!({"t": "y".repeat(t.n(20_000_000))}),
        );
        for n in [10, 20, 40, 80] {
            t.json("POST", "/few/_mget", json!({"ids": vec!["big"; n]}));
            t.json(
                "POST",
                "/few/_mget?filter_path=docs._id",
                json!({"ids": vec!["big"; n]}),
            );
        }
    }),
    ("small values that are large trees", |t| {
        let i = t.ix();
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"dynamic": false}}));
        let (arrays, numbers) = (many("[[]]", t.n(4_000_000)), many("1", t.n(10_000_000)));
        for v in [&arrays, &numbers] {
            let doc = format!("{{\"a\":[{v}]}}");
            t.send("PUT", &format!("/{i}/_doc/1"), &doc);
            t.send("PUT", &format!("/{i}/_create/2"), &doc);
            t.send(
                "POST",
                &format!("/{i}/_update/1"),
                &format!("{{\"doc\":{doc},\"doc_as_upsert\":true}}"),
            );
            t.send(
                "POST",
                &format!("/{i}/_update/3"),
                &format!("{{\"doc\":{{}},\"upsert\":{doc}}}"),
            );
            let bulk = format!(
                "{{\"update\":{{\"_id\":\"1\"}}}}\n{{\"doc\":{doc}}}\n{{\"index\":{{\"_id\":\"4\"}}}}\n{doc}\n"
            );
            t.send("POST", &format!("/{i}/_bulk"), &bulk);
            t.send(
                "POST",
                &format!("/{i}/_search"),
                &format!("{{\"query\":{{\"terms\":{{\"n\":[{v}]}}}}}}"),
            );
        }
        t.json("POST", &format!("/{i}/_update_by_query?refresh=true"), json!({}));
        t.json(
            "POST",
            "/_reindex",
            json!({"source": {"index": i}, "dest": {"index": format!("{i}-copy")}}),
        );
    }),
    ("operations of a bulk", |t| {
        let i = t.ix();
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"dynamic": false}}));
        t.send(
            "POST",
            &format!("/{i}/_bulk"),
            &"{\"delete\":{\"_id\":\"1\"}}\n".repeat(t.n(600_000)),
        );
        t.send(
            "POST",
            &format!("/{i}/_bulk"),
            &"{\"index\":{}}\n{}\n".repeat(t.n(600_000)),
        );
        t.send(
            "POST",
            &format!("/{i}/_bulk"),
            &"{\"index\":{}}\n[]\n".repeat(t.n(600_000)),
        );
    }),
    ("a mapping of long copies", |t| {
        let i = t.ix();
        let to: Vec<String> = (0..t.n(4000)).map(|i| format!("t{i}")).collect();
        let mut props = map(t.n(4000), |i| (format!("t{i}"), json!({"type": "text"})));
        for from in 0..4 {
            props[format!("{from}{}", "s".repeat(250_000))] = json!({"type": "text", "copy_to": to});
        }
        let settings = json!({"index.mapping.total_fields.limit": 20_000});
        t.json(
            "PUT",
            &format!("/{i}"),
            json!({"settings": settings, "mappings": {"properties": props}}),
        );
        let many = vec!["t1"; t.n(1_000_000)];
        t.json(
            "PUT",
            &format!("/{i}-2"),
            json!({"mappings": {"properties": {"t1": {"type": "text"}, "s": {"type": "text", "copy_to": many}}}}),
        );
        t.json("PUT", &format!("/{i}-2/_doc/1"), json!({"s": "a b"}));
    }),
    ("options of a dynamic template for every field", |t| {
        let i = t.ix();
        // (a value of any length that every field of the template has)
        let long = "y".repeat(t.n(1 << 20));
        for (n, kind) in [("a", "keyword"), ("b", "wildcard")] {
            let templates = json!([{"d": {"match": "*", "mapping": {"type": kind, "null_value": long}}}]);
            t.json(
                "PUT",
                &format!("/{i}-{n}"),
                json!({"mappings": {"dynamic_templates": templates}}),
            );
            t.json(
                "PUT",
                &format!("/{i}-{n}/_doc/1"),
                map(900, |i| (format!("f{i}"), json!("v"))),
            );
            // (what the fields took is free again)
            t.send("DELETE", &format!("/{i}-{n}"), "");
        }
        let props = json!({"r": {"type": "rank_features", "meta": {"k": "v"}}});
        t.json("PUT", &format!("/{i}-r"), json!({"mappings": {"properties": props}}));
        t.json(
            "PUT",
            &format!("/{i}-r/_doc/1"),
            json!({"r": map(1000, |i| (format!("f{i}"), json!(1)))}),
        );
        t.send("DELETE", &format!("/{i}-r"), "");
    }),
    ("aliases of many indices", |t| {
        let n = t.n(60);
        for i in 0..n {
            t.ok(
                "PUT",
                &format!("/{}-{i}", t.ix()),
                json!({"settings": {"number_of_shards": 1}}),
            );
        }
        let all = format!("{}-*", t.ix());
        // (as many values as one clause may have)
        let terms = json!({"terms": {"n": vec![1; t.n(60_000)]}});
        let filter = json!({"bool": {"should": vec![terms; 5]}});
        let names: Vec<String> = (0..t.n(200)).map(|a| format!("{}a{a}", t.ix())).collect();
        t.json(
            "POST",
            "/_aliases",
            json!({"actions": [{"add": {"index": all, "aliases": names, "filter": filter}}]}),
        );
        t.json(
            "POST",
            "/_aliases",
            json!({"actions": [{"add": {"index": all, "aliases": names, "routing": "r".repeat(t.n(1_000_000))}}]}),
        );
        t.json(
            "PUT",
            &format!("/{all}/_alias/one{}", t.ix()),
            json!({ "filter": filter }),
        );
        t.json(
            "PUT",
            &format!("/{all}/_mapping"),
            json!({"_meta": {"m": vec![1; t.n(300_000)]}}),
        );
        t.json(
            "PUT",
            &format!("/{all}/_settings"),
            json!({"index.routing.allocation.require.x": "y".repeat(t.n(4_000_000))}),
        );
        for i in 0..n {
            t.ok("DELETE", &format!("/{}-{i}", t.ix()), json!({}));
        }
    }),
    ("names of settings", |t| {
        let i = t.ix();
        t.few();
        let leaves = map(t.n(20_000), |i| (format!("a{i}"), json!(1)));
        let mut deep = leaves;
        for _ in 0..20 {
            deep = one(&"k".repeat(10_000), deep);
        }
        t.json("PUT", &format!("/{i}"), json!({ "settings": deep }));
        t.json("PUT", "/few/_settings", deep.clone());
        let known = json!({ "logger": deep });
        t.json(
            "PUT",
            "/_cluster/settings",
            json!({"persistent": known, "transient": known}),
        );
        t.json(
            "PUT",
            "/_cluster/settings",
            json!({"persistent": {"logger": null}, "transient": {"logger": null}}),
        );
        for (api, body) in [
            (
                "_index_template",
                json!({"index_patterns": [format!("{i}x*")], "template": {"settings": deep}}),
            ),
            ("_component_template", json!({"template": {"settings": deep}})),
            (
                "_template",
                json!({"index_patterns": [format!("{i}y*")], "settings": deep}),
            ),
        ] {
            t.json("PUT", &format!("/{api}/{i}"), body);
            t.send("GET", &format!("/{api}/{i}?flat_settings=true"), "");
        }
        t.json("PUT", &format!("/{i}x1/_doc/1"), json!({"n": 1}));
        t.json("PUT", &format!("/{i}y1/_doc/1"), json!({"n": 1}));
    }),
    ("documents of the catalog", |t| {
        let big = vec![1; t.n(1_500_000)];
        let mut parts = Vec::new();
        for k in 0..6 {
            let id = format!("{}-{k}", t.ix());
            let status = t.json(
                "PUT",
                &format!("/_component_template/{id}"),
                json!({"template": {"mappings": {"_meta": {"m": big}}}}),
            );
            // (the memory is full: a write waits half a minute before it is refused)
            if status == 429 {
                break;
            }
            parts.push(id.clone());
            let script =
                json!({"script": {"lang": "painless", "source": format!("return 1 // {}", "s".repeat(t.n(60_000)))}});
            t.json("PUT", &format!("/_scripts/{id}"), script);
            let set = json!({"set": {"field": "a", "value": big, "if": "ctx.n == 1"}});
            if t.json("PUT", &format!("/_ingest/pipeline/{id}"), json!({"processors": [set]})) == 429 {
                break;
            }
        }
        t.json(
            "PUT",
            &format!("/_index_template/{}", t.ix()),
            json!({"index_patterns": [format!("{}*", t.ix())], "composed_of": parts}),
        );
        t.send("GET", "/_component_template", "");
        t.send("GET", "/_ingest/pipeline", "");
        t.json("PUT", &format!("/{}1/_doc/1", t.ix()), json!({"n": 1}));
        t.json(
            "PUT",
            &format!("/{}1/_doc/2?pipeline={}-0", t.ix(), t.ix()),
            json!({"n": 1}),
        );
        for k in 0..6 {
            let id = format!("{}-{k}", t.ix());
            t.send("DELETE", &format!("/_ingest/pipeline/{id}"), "");
            t.send("DELETE", &format!("/_scripts/{id}"), "");
        }
        t.send("DELETE", &format!("/_index_template/{}", t.ix()), "");
        t.send("DELETE", &format!("/_component_template/{}-*", t.ix()), "");
    }),
    // --- analysis
    ("patterns over many terms", |t| {
        let i = t.ix();
        let analysis = json!({"filter": {"e": {"type": "edge_ngram", "min_gram": 1, "max_gram": 1000}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "standard", "filter": ["e"]}}});
        let props = json!({"t": {"type": "text", "analyzer": "z", "search_analyzer": "standard"}});
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"number_of_shards": 1, "analysis": analysis}, "mappings": {"properties": props}}),
        );
        for part in 0..5 {
            let word = |d: usize| format!("{part}x{d}{}", "y".repeat(240));
            t.docs(&i, (0..t.n(3000)).map(|d| json!({ "t": word(d) })));
        }
        for q in [
            json!({"wildcard": {"t": "*x*z"}}),
            json!({"fuzzy": {"t": "1x17"}}),
            json!({"regexp": {"t": ".*z"}}),
        ] {
            t.json("POST", &format!("/{i}/_search"), json!({ "query": q }));
        }
    }),
    ("many texts that make much at once", |t| {
        let i = t.ix();
        let analysis = json!({"filter": {"e": {"type": "edge_ngram", "min_gram": 1, "max_gram": 1_000_000}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "keyword", "filter": ["e"]}}});
        let props = json!({"t": {"type": "text", "analyzer": "z"}});
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"number_of_shards": 2, "analysis": analysis}, "mappings": {"properties": props}}),
        );
        // (each makes some 100 MB of terms)
        let docs: String = (0..t.n(24))
            .map(|d| format!("{{\"index\":{{}}}}\n{{\"t\":\"{d:03}{}\"}}\n", "x".repeat(14_000)))
            .collect();
        t.send("POST", &format!("/{i}/_bulk?refresh=true"), &docs);
        t.count(&i, json!({"term": {"t": "000x"}}));
    }),
    ("ngrams for stored documents", |t| {
        let i = t.ix();
        let analysis = json!({"filter": {"e": {"type": "edge_ngram", "min_gram": 1, "max_gram": 1_000_000}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "keyword", "filter": ["e"]}}});
        t.ok("PUT", &format!("/{i}"), json!({"settings": {"analysis": analysis}}));
        t.ok(
            "PUT",
            &format!("/{i}/_doc/1?refresh=true"),
            json!({"f": "ab ".repeat(t.n(60_000))}),
        );
        t.json(
            "PUT",
            &format!("/{i}/_mapping"),
            json!({"properties": {"f": {"type": "text", "fields": {"z": {"type": "text", "analyzer": "z"}}}}}),
        );
        t.json("POST", &format!("/{i}/_update_by_query?refresh=true"), json!({}));
        t.json(
            "POST",
            &format!("/{i}/_search"),
            json!({"query": {"match": {"f.z": "a"}}}),
        );
    }),
    ("tokens counted in documents of the journal", |t| {
        // (they are indexed from it by the start that follows, with the mapping there is then)
        let i = t.ix();
        let analysis = json!({"filter": {"e": {"type": "edge_ngram", "min_gram": 1, "max_gram": 1_000_000}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "keyword", "filter": ["e"]}}});
        let index = json!({"analysis": analysis, "index.refresh_interval": "-1"});
        t.ok("PUT", &format!("/{i}"), json!({"settings": index}));
        t.ok("PUT", &format!("/{i}/_doc/1"), json!({"f": "ab ".repeat(t.n(60_000))}));
        let n = json!({"type": "token_count", "analyzer": "z"});
        t.json(
            "PUT",
            &format!("/{i}/_mapping"),
            json!({"properties": {"f": {"type": "text", "fields": {"n": n}}}}),
        );
        t.json("POST", &format!("/{i}/_doc"), json!({"f": "ab ".repeat(t.n(60_000))}));
    }),
    ("graphs of many links", |t| {
        let i = t.ix();
        let v = json!({"type": "dense_vector", "element_type": "bit", "dims": 64, "index": true, "similarity": "l2_norm",
            "index_options": {"type": "hnsw", "m": 512, "ef_construction": 600}});
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"index.number_of_shards": 1}, "mappings": {"properties": {"v": v}}}),
        );
        let mut x = 1u64;
        for _ in 0..3 {
            let mut b = String::new();
            for _ in 0..t.n(24_000) {
                x = x
                    .wrapping_mul(0x5851_F42D_4C95_7F2D)
                    .wrapping_add(0x1405_7B7E_F767_814F);
                b.push_str(&format!("{{\"index\":{{}}}}\n{{\"v\":\"{:016x}\"}}\n", x ^ x >> 31));
            }
            t.send("POST", &format!("/{i}/_bulk?refresh=true"), &b);
        }
        t.send("POST", &format!("/{i}/_forcemerge?max_num_segments=1"), "");
        t.send("DELETE", &format!("/{i}"), "");
    }),
    ("expressions that are searched with", |t| {
        let text = "a1 bč2-".repeat(t.n(16_000));
        for part in 0..4 {
            let ps: Vec<Value> = (0..t.n(300))
                .map(|k| {
                    let k = part * 1_000 + k;
                    match k % 2 {
                        0 => json!({"gsub": {"field": "f", "pattern": format!("[\\w-]+\\w{{2,9}}\\s\\d+x{k}"), "replacement": ""}}),
                        _ => json!({"grok": {"field": "f", "patterns": [format!("%{{WORD:w}}[\\w\\s]*x{k}")], "ignore_failure": true}}),
                    }
                })
                .collect();
            let simulated = json!({"pipeline": {"processors": ps}, "docs": [{"_source": {"f": text}}]});
            t.json("POST", "/_ingest/pipeline/_simulate", simulated);
        }
    }),
    ("names in place of every character", |t| {
        let text = "a".repeat(t.n(4_000_000));
        let redact =
            |patterns: Value, prefix: String| json!({"redact": {"field": "f", "patterns": patterns, "prefix": prefix}});
        // (each finds something, or nothing at all, at every place)
        simulate(
            t,
            vec![redact(json!(["(?<A>.*?)", "(?<B>x*)", "(?<C>a)"]), "<".into())],
            json!({ "f": text }),
        );
        simulate(
            t,
            vec![redact(json!(["(?<A>.*?)"]), "p".repeat(t.n(100_000)))],
            json!({ "f": text }),
        );
    }),
    ("documents that a policy makes longer", |t| {
        let i = t.ix();
        let map = json!({"mappings": {"dynamic": false, "properties": {"k": {"type": "keyword"}}}});
        t.json("PUT", &format!("/{i}"), map);
        let long = "x".repeat(t.n(1_000_000));
        for d in 0..40 {
            t.json("PUT", &format!("/{i}/_doc/{d}"), json!({"k": "a", "v": long}));
        }
        t.send("POST", &format!("/{i}/_refresh"), "");
        let policy = json!({"match": {"indices": i, "match_field": "k", "enrich_fields": ["v"]}});
        t.json("PUT", &format!("/_enrich/policy/{i}"), policy);
        t.send("POST", &format!("/_enrich/policy/{i}/_execute"), "");
        let enrich = json!({"enrich": {"policy_name": i, "field": "k", "target_field": "u", "max_matches": 128}});
        t.json(
            "PUT",
            &format!("/_ingest/pipeline/{i}"),
            json!({ "processors": [enrich] }),
        );
        let line = "{\"index\":{}}\n{\"k\":\"a\"}\n{\"index\":{}}\n{\"k\":\"b\"}\n";
        t.send("POST", &format!("/{i}-to/_bulk?pipeline={i}"), &line.repeat(t.n(200)));
        t.send("DELETE", &format!("/{i}-to"), "");
        t.send("DELETE", &format!("/_ingest/pipeline/{i}"), "");
        t.send("DELETE", &format!("/_enrich/policy/{i}"), "");
        t.send("DELETE", &format!("/{i}"), "");
    }),
    ("a slow search of many parts", |t| {
        t.few();
        let b = "{}\n{\"query\":{\"match_all\":{}},\"aggs\":{\"a\":{\"terms\":{\"field\":\"n\"}}}}\n";
        t.send("POST", "/few/_msearch", &b.repeat(t.n(25_000)));
    }),
    ("character filters before synonyms", |t| {
        let analysis = json!({
            "char_filter": {"m": {"type": "mapping", "mappings": ["a => aaaaaaaaaa"]}},
            "filter": {"s": {"type": "synonym", "synonyms": ["a, b"]}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "keyword", "filter": ["s"],
                "char_filter": vec!["m"; 4 + t.n(12)]}}});
        t.json(
            "PUT",
            &format!("/{}", t.ix()),
            json!({"settings": {"analysis": analysis}}),
        );
    }),
    ("names of character filters", |t| {
        let rules: Vec<String> = (0..10_000).map(|i| format!("w{i} => x")).collect();
        let analysis = json!({"char_filter": {"m": {"type": "mapping", "mappings": rules}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "keyword", "char_filter": vec!["m"; t.n(100_000)]}}});
        t.json(
            "PUT",
            &format!("/{}", t.ix()),
            json!({"settings": {"analysis": analysis}}),
        );
        t.json(
            "POST",
            "/_analyze",
            json!({"text": "w1", "tokenizer": "keyword",
                "char_filter": vec![json!({"type": "mapping", "mappings": map(100, |i| (format!("w{i} => x"), json!(0))).as_object().unwrap().keys().collect::<Vec<_>>()}); t.n(1_000)]}),
        );
    }),
    ("long stems", |t| {
        let i = t.ix();
        let analysis = json!({
            "filter": {"s": {"type": "stemmer_override", "rules": [format!("a => {}", "x".repeat(100_000))]}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "standard", "filter": ["s"]}}});
        let props = json!({"t": {"type": "text", "analyzer": "z"}});
        t.json(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"analysis": analysis}, "mappings": {"properties": props}}),
        );
        t.json(
            "PUT",
            &format!("/{i}/_doc/1?refresh=true"),
            json!({"t": "a ".repeat(t.n(500_000))}),
        );
    }),
    ("spellings of kana", |t| {
        let i = t.ix();
        let analysis = json!({"filter": {"c": {"type": "kuromoji_completion"}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "whitespace", "filter": ["c"]}}});
        let props = json!({"t": {"type": "text", "analyzer": "z"}});
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"analysis": analysis}, "mappings": {"properties": props}}),
        );
        let kana = |i: usize| char::from_u32(0x30a2 + i as u32).unwrap();
        let words: Vec<String> = (0..t.n(6000))
            .map(|i| format!("{}{}{}", "シ".repeat(12), kana(i % 80), kana(i / 80)))
            .collect();
        t.json(
            "PUT",
            &format!("/{i}/_doc/1?refresh=true"),
            json!({"t": words.join(" ")}),
        );
    }),
    ("texts that make much keep their documents", |t| {
        let i = t.ix();
        let analysis = json!({
            "filter": {"e": {"type": "edge_ngram", "min_gram": 1, "max_gram": 20}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "standard", "filter": ["e"]}}});
        let props = json!({"t": {"type": "text", "analyzer": "z"}});
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"number_of_shards": 1, "analysis": analysis}, "mappings": {"properties": props}}),
        );
        let n = t.n(1500);
        let text = |d: usize| {
            let long = if d.is_multiple_of(50) { 20_000 } else { 300 };
            let words: Vec<String> = (0..long).map(|w| format!("w{}x{d}y{w}", w * 7919 % 10_007)).collect();
            format!("{} last{d}", words.join(" "))
        };
        t.docs(&i, (0..n).map(|d| json!({ "t": text(d) })));
        assert_eq!(t.count(&i, json!({"exists": {"field": "t"}})), n as u64);
        for d in [0, n / 2, n - 1] {
            assert!(t.count(&i, json!({"term": {"t": format!("last{d}")}})) >= 1, "{d}");
        }
        let marked = json!({"fields": {"t": {}}});
        t.json(
            "POST",
            &format!("/{i}/_search"),
            json!({"query": {"match": {"t": "w1"}}, "highlight": marked, "size": 100}),
        );
    }),
    ("an array of texts", |t| {
        let i = t.ix();
        let analysis = json!({"filter": {"e": {"type": "edge_ngram", "min_gram": 1, "max_gram": 1_000_000}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "keyword", "filter": ["e"]}}});
        let props = json!({"t": {"type": "text", "analyzer": "z"}});
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"analysis": analysis}, "mappings": {"properties": props}}),
        );
        let texts: Vec<String> = (0..t.n(100)).map(|i| format!("{i:04}{}", "x".repeat(8000))).collect();
        let status = t.json("PUT", &format!("/{i}/_doc/1?refresh=true"), json!({ "t": texts }));
        if status < 300 {
            assert_eq!(t.count(&i, json!({"term": {"t": "0000x"}})), 1);
        }
    }),
    ("graphs of tokens", |t| {
        let i = t.ix();
        let analysis =
            json!({"analyzer": {"z": {"type": "custom", "tokenizer": "whitespace", "filter": ["flatten_graph"]}}});
        let props = json!({"t": {"type": "text", "analyzer": "z"}});
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"analysis": analysis}, "mappings": {"properties": props}}),
        );
        t.json(
            "PUT",
            &format!("/{i}/_doc/1?refresh=true"),
            json!({"t": "b ".repeat(t.n(4_000_000))}),
        );
    }),
    ("search as you type", |t| {
        let i = t.ix();
        let props = json!({"t": {"type": "search_as_you_type"}});
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        let words: Vec<String> = (0..t.n(150_000)).map(|i| format!("w{i:05}")).collect();
        let status = t.json("PUT", &format!("/{i}/_doc/1"), json!({"t": words.join(" ")}));
        t.ok("PUT", &format!("/{i}/_doc/2"), json!({"t": "x"}));
        t.ok("POST", &format!("/{i}/_refresh"), json!({}));
        let all = 1 + (status < 300) as u64;
        assert_eq!(t.count(&i, json!({"exists": {"field": "t"}})), all);
    }),
    ("an ordinary long text", |t| {
        let i = t.ix();
        let analysis = json!({"analyzer": {"z": {"type": "custom", "tokenizer": "standard",
            "filter": ["lowercase", "asciifolding", "stop", "porter_stem"]}}});
        let props = json!({"t": {"type": "text", "analyzer": "z"}});
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"analysis": analysis}, "mappings": {"properties": props}}),
        );
        let words: Vec<String> = (0..t.n(400_000)).map(|i| format!("w{:04}", i % 9000)).collect();
        t.ok(
            "PUT",
            &format!("/{i}/_doc/1?refresh=true"),
            json!({"t": words.join(" ")}),
        );
        assert_eq!(t.count(&i, json!({"match": {"t": "w0001"}})), (words.len() > 1) as u64);
        let ask = json!({"query": {"match": {"t": "w0000"}}, "highlight": {"fields": {"t": {}}}});
        t.json("POST", &format!("/{i}/_search"), ask);
    }),
    // --- aggregations
    ("percentiles in every bucket", |t| {
        let mut subs = map(t.n(300), |i| {
            (
                format!("m{i}"),
                json!({"moving_percentiles": {"buckets_path": "p", "window": 1, "shift": 1}}),
            )
        });
        subs["p"] = json!({"percentiles": {"field": "n"}});
        histogram(t, json!({}), subs);
    }),
    ("percents of a pipeline", |t| {
        t.few();
        let p = json!({"percentiles_bucket": {"buckets_path": "h>_count", "keyed": false, "percents": vec![1; t.n(2_500_000)]}});
        t.json(
            "POST",
            "/few/_search",
            json!({"size": 0, "aggs": {"h": {"histogram": {"field": "n", "interval": 1}}, "p": p}}),
        );
    }),
    ("metrics of many ranges", |t| {
        t.few();
        let ranges: Vec<Value> = (0..5000).map(|i| json!({ "from": i })).collect();
        let subs = map(t.n(200), |i| (format!("v{i}"), json!({"value_count": {"field": "n"}})));
        t.json(
            "POST",
            "/few/_search",
            json!({"size": 0, "aggs": {"r": {"range": {"field": "n", "ranges": ranges}, "aggs": subs}}}),
        );
    }),
    ("long keys of a bucket_sort", |t| {
        let i = t.ix();
        let props = json!({"k": {"type": "keyword"}});
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        for part in 0..4 {
            t.docs(
                &i,
                (0..t.n(800)).map(|i| json!({"k": format!("{part}{i:06}{}", "k".repeat(31_000))})),
            );
        }
        let subs = json!({"s": {"bucket_sort": {"sort": ["_key"]}}});
        t.json(
            "POST",
            &format!("/{i}/_search"),
            json!({"size": 0, "aggs": {"a": {"terms": {"field": "k", "size": 10_000}, "aggs": subs}}}),
        );
    }),
    ("sources of multi_terms and composite", |t| {
        let i = t.ix();
        t.docs(&i, (0..9000).map(|i| json!({"n": i})));
        let terms = vec![json!({"field": "n"}); t.n(75_000)];
        t.json(
            "POST",
            &format!("/{i}/_search"),
            json!({"size": 0, "aggs": {"a": {"multi_terms": {"terms": terms}}}}),
        );
        let sources: Vec<Value> = (0..t.n(75_000))
            .map(|i| one(&format!("s{i}"), json!({"terms": {"field": "n"}})))
            .collect();
        t.json(
            "POST",
            &format!("/{i}/_search"),
            json!({"size": 0, "aggs": {"a": {"composite": {"size": 10_000, "sources": sources}}}}),
        );
    }),
    ("keys of a bucket_sort", |t| {
        let sort = vec!["_key"; t.n(100_000)];
        histogram(t, json!({}), json!({"s": {"bucket_sort": {"sort": sort}}}));
        let subs = map(t.n(300), |i| (format!("m{i}"), json!({"max": {"field": "n"}})));
        let sort: Vec<Value> = (0..t.n(300))
            .map(|i| one(&format!("m{i}"), json!({"order": "asc"})))
            .collect();
        let mut subs = subs;
        subs["s"] = json!({"bucket_sort": {"sort": sort}});
        histogram(t, json!({}), subs);
    }),
    ("order of a histogram", |t| {
        let order = vec![json!({"_count": "asc"}); t.n(50_000)];
        histogram(t, json!({"order": order}), json!({}));
        t.json(
            "POST",
            "/few/_search",
            json!({"size": 0, "aggs": {"a": {"terms": {"field": "n", "order": order}}}}),
        );
    }),
    ("pipelines in every bucket", |t| {
        let subs = map(t.n(1000), |i| {
            (format!("c{i}"), json!({"cumulative_sum": {"buckets_path": "_count"}}))
        });
        histogram(t, json!({}), subs);
    }),
    // --- queries
    ("words times fields of cross_fields", |t| {
        t.few();
        let words: Vec<String> = (0..t.n(4000)).map(|i| format!("w{i}")).collect();
        let fields: Vec<String> = std::iter::once("t".to_string())
            .chain((0..20_000).map(|i| format!("a{i}")))
            .collect();
        let q = json!({"multi_match": {"type": "cross_fields", "query": words.join(" "), "fields": fields}});
        t.json(
            "POST",
            "/few/_search",
            json!({"query": {"bool": {"should": [q.clone()]}}}),
        );
        t.json("POST", "/few/_search", json!({"query": q}));
    }),
    ("clauses of a query string", |t| {
        t.few();
        let name = "a".repeat(500_000);
        for clause in ["+a ", "a ", "(a) ", "a* ", "\"a b\" "] {
            let q = format!("{name}:({})", clause.repeat(t.n(166_000)));
            t.json("POST", "/few/_search", json!({"query": {"query_string": {"query": q}}}));
        }
        let q = "a ".repeat(t.n(300_000));
        let fields: Vec<String> = (0..100).map(|i| format!("{}{i}", "f".repeat(5000))).collect();
        t.json(
            "POST",
            "/few/_search",
            json!({"query": {"simple_query_string": {"query": q, "fields": fields}}}),
        );
    }),
    ("tags of a highlight", |t| {
        t.ok("PUT", "/few/_doc/hl?refresh=true", json!({"t": "a ".repeat(50_000)}));
        for number in [0, 5] {
            t.json(
                "POST",
                "/few/_search",
                json!({"query": {"match": {"t": "a"}}, "highlight": {"number_of_fragments": number,
                    "pre_tags": "p".repeat(t.n(1_000_000)), "post_tags": "x", "fields": {"t": {}}}}),
            );
        }
    }),
    ("sort keys", |t| {
        let i = t.ix();
        t.docs(&i, (0..3000).map(|i| json!({"n": i})));
        let n = t.n(300_000);
        for key in ["_doc", "n"] {
            let sort = vec![key; n];
            t.json("POST", &format!("/{i}/_search"), json!({"size": 1000, "sort": sort}));
            t.json(
                "POST",
                &format!("/{i}/_search"),
                json!({"size": 1, "sort": sort, "search_after": vec![-1; n]}),
            );
        }
    }),
    ("a long key many times", |t| {
        let i = t.ix();
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"properties": {"k": {"type": "keyword"}, "c": {"type": "long"}}}}),
        );
        t.docs(&i, (0..10).map(|_| json!({"k": "k".repeat(32_000), "c": 1})));
        let sort = vec!["k"; t.n(20_000)];
        for more in [json!({}), json!({"fields": ["c"]})] {
            let mut b = json!({"size": 10, "sort": sort});
            for (k, v) in more.as_object().unwrap() {
                b[k] = v.clone();
            }
            t.json("POST", &format!("/{i}/_search"), b);
        }
    }),
    ("ties of the first key", |t| {
        let i = t.ix();
        t.ok("PUT", &format!("/{i}"), json!({"settings": {"number_of_shards": 1}}));
        t.docs(&i, (0..20_000).map(|i| json!({"c": 1, "n": i})));
        let mut sort = vec!["c"];
        sort.extend(vec!["n"; t.n(4000)]);
        t.json("POST", &format!("/{i}/_search"), json!({"size": 1, "sort": sort}));
    }),
    ("copies of shards in lists", |t| {
        let i = t.ix();
        let shards = t.n(500);
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"number_of_shards": shards, "number_of_replicas": 0}}),
        );
        t.json(
            "PUT",
            &format!("/{i}/_settings"),
            json!({"number_of_replicas": 2_000_000_000}),
        );
        for path in [
            "/_cluster/state/routing_nodes",
            "/_cluster/state",
            "/_cat/shards?format=json",
        ] {
            t.send("GET", path, "");
        }
        t.ok("DELETE", &format!("/{i}"), json!({}));
    }),
    // --- ingest
    ("an operand for every item", |t| {
        let (n, long) = (4000, "p".repeat(t.n(1 << 20)));
        let list = |f: &dyn Fn(usize) -> String, sep: &str| (0..n).map(f).collect::<Vec<_>>().join(sep);
        simulate(
            t,
            vec![json!({"kv": {"field": "a", "field_split": " ", "value_split": "=", "prefix": long}})],
            json!({"a": list(&|i| format!("k{i}=1"), " ")}),
        );
        simulate(
            t,
            vec![json!({"dissect": {"field": "a", "pattern": vec!["%{+x}"; n].join(" "), "append_separator": long}})],
            json!({"a": vec!["y"; n].join(" ")}),
        );
        let fields: Vec<String> = (0..n).map(|i| format!("t{i}")).collect();
        simulate(
            t,
            vec![json!({"csv": {"field": "a", "target_fields": fields, "empty_value": long}})],
            json!({"a": ",".repeat(n - 1)}),
        );
    }),
    ("trees out of a long text", |t| {
        let mut p = doubled("a", doublings(t, 22));
        p.push(json!({"set": {"field": "a", "value": "[{{a}}0]"}}));
        p.push(json!({"json": {"field": "a"}}));
        simulate(t, p, json!({"a": "0,0,0,0,"}));
        let mut p = doubled("a", doublings(t, 22));
        p.push(json!({"csv": {"field": "a", "target_fields": (0..5000).map(|i| format!("t{i}")).collect::<Vec<_>>()}}));
        simulate(t, p, json!({"a": "0,0,0,0,"}));
    }),
    ("a script after a split", |t| {
        let a = "x,".repeat(t.n(3_000_000));
        let split = json!({"split": {"field": "a", "separator": ",", "target_field": "b"}});
        for next in [
            json!({"script": {"source": "ctx.q=1"}}),
            json!({"set": {"if": "true", "field": "q", "value": 1}}),
            json!({"sort": {"field": "b"}}),
        ] {
            simulate(t, vec![split.clone(), next], json!({ "a": a }));
        }
    }),
    ("files within documents", |t| {
        use base64::Engine;
        let n = t.n(6_000_000);
        for file in [
            format!("{{\\rtf1 {}\\row}}", "\\cell".repeat(n)),
            format!("{{\\rtf1 {}", "{".repeat(n)),
            format!("<html>{}", "<p title=a>\u{1}".repeat(n / 2)),
            "\u{1}é ".repeat(n * 2),
        ] {
            let d = base64::engine::general_purpose::STANDARD.encode(file);
            let read = json!({"attachment": {"field": "a", "indexed_chars": -1}});
            simulate(t, vec![read.clone(), read], json!({ "a": d }));
        }
    }),
    ("vectors of a service", |t| {
        let i = t.ix();
        let endpoint = |name: &str, answer: Says| {
            let settings = json!({"api_key": "k", "model_id": "m", "url": embeddings(answer)});
            let body = json!({"service": "openai", "service_settings": settings});
            t.json("PUT", &format!("/_inference/text_embedding/{name}"), body)
        };
        // (a service that is none: its answers have no end, or no bottom)
        endpoint("endless", Says::Same(" "));
        endpoint("deep", Says::Same("["));
        endpoint("long", Says::Same("1,"));
        for (name, dims) in [("wide", 4096), ("small", 4)] {
            assert_eq!(endpoint(&format!("{i}{name}"), Says::Vectors(dims)), 200);
            let cut = json!({"strategy": "word", "max_chunk_size": 10, "overlap": 5});
            let def = json!({"type": "semantic_text", "inference_id": format!("{i}{name}"), "chunking_settings": cut});
            let fields = json!({"s": def, "c": {"type": "text", "copy_to": "s"}});
            t.ok(
                "PUT",
                &format!("/{i}{name}"),
                json!({"mappings": {"properties": fields}}),
            );
            // (three bytes a word, ten words a vector)
            let text = "ab ".repeat(t.n(1_200_000) / 3);
            t.json("PUT", &format!("/{i}{name}/_doc/1?refresh=true"), json!({ "s": text }));
            let doc = json!({ "s": "ab ".repeat(t.n(300_000) / 3) }).to_string();
            let bulk: String = (0..6)
                .map(|k| format!("{{\"index\":{{\"_id\":\"b{k}\"}}}}\n{doc}\n"))
                .collect();
            t.send("POST", &format!("/{i}{name}/_bulk?refresh=true"), &bulk);
            let half = "ab ".repeat(t.n(400_000) / 3);
            t.json(
                "PUT",
                &format!("/{i}{name}/_doc/2?refresh=true"),
                json!({"s": [half, half], "c": half}),
            );
            let shown = json!({"query": {"match": {"s": "ab"}}, "size": 100, "_source": {"exclude_vectors": false},
                               "highlight": {"fields": {"s": {"number_of_fragments": 10_000, "order": "score"}}}});
            t.json("POST", &format!("/{i}{name}/_search"), shown);
            t.json("POST", &format!("/{i}{name}/_update/2"), json!({"doc": {"k": 1}}));
            t.json(
                "POST",
                &format!("/{i}{name}/_update/2"),
                json!({"script": "ctx._source.k = 2"}),
            );
        }
        let many: Vec<Value> = (0..t.n(4_000))
            .map(|k| json!({"match": {"s": format!("w{k}")}}))
            .collect();
        t.json(
            "POST",
            &format!("/{i}wide/_search"),
            json!({"query": {"bool": {"should": many}}}),
        );
        let input = vec!["a"; t.n(500_000)];
        t.json("POST", &format!("/_inference/{i}wide"), json!({ "input": input }));
    }),
    ("merges that thin the sources", |t| {
        let list = format!("[{}1]", "1,".repeat(t.n(3_000_000)));
        let words = "word ".repeat(t.n(1_000_000));
        let parts = format!("[{}{{}}]", "{\"t\":\"some words\"},".repeat(t.n(5_000)));
        for source in [json!({"enabled": false}), json!({"excludes": ["t", "un", "ns.t"]})] {
            let i = t.ix();
            let fields = json!({"t": {"type": "text"}, "k": {"type": "keyword"}, "ns": {"type": "nested", "properties": {"t": {"type": "text"}}}});
            t.ok(
                "PUT",
                &format!("/{i}"),
                json!({"settings": {"number_of_shards": 1}, "mappings": {"dynamic": false, "_source": source, "properties": fields}}),
            );
            for k in 0..6 {
                let doc = match k % 3 {
                    0 => format!("{{\"k\":\"k\",\"un\":{list}}}"),
                    1 => format!("{{\"k\":\"k\",\"t\":\"{words}\"}}"),
                    _ => format!("{{\"k\":\"k\",\"ns\":{parts}}}"),
                };
                t.send("PUT", &format!("/{i}/_doc/{k}?refresh=true"), &doc);
            }
            for _ in 0..2 {
                t.send("POST", &format!("/{i}/_forcemerge?max_num_segments=1"), "");
            }
            t.ok(
                "POST",
                &format!("/{i}/_search"),
                json!({"query": {"match": {"t": "word"}}, "docvalue_fields": ["k"]}),
            );
            t.send("DELETE", &format!("/{i}"), "");
        }
    }),
    ("transforms of much", |t| {
        let i = t.ix();
        let long = "x".repeat(t.n(1_000_000));
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"number_of_shards": 2}, "mappings": {"dynamic": false, "properties":
                {"k": {"type": "keyword"}, "n": {"type": "long"}, "at": {"type": "date"}}}}),
        );
        // (large documents of few keys, then many keys, long ones among them)
        for k in 0..40 {
            let doc = format!("{{\"k\":\"{k}\",\"n\":{k},\"at\":{k},\"t\":\"{long}\"}}");
            t.send("PUT", &format!("/{i}/_doc/{k}"), &doc);
        }
        for part in 0..4 {
            let lines: String = (0..t.n(20_000))
                .map(|k| {
                    format!(
                        "{{\"index\":{{}}}}\n{{\"k\":\"{}{part}-{k}\",\"n\":{k},\"at\":{k}}}\n",
                        "y".repeat(500)
                    )
                })
                .collect();
            t.send("POST", &format!("/{i}/_bulk"), &lines);
        }
        t.send("POST", &format!("/{i}/_refresh"), "");
        let terms = json!({"terms": {"field": "k"}});
        let many: serde_json::Map<String, serde_json::Value> = (0..t.n(100))
            .map(|a| (format!("a{a}"), json!({"percentiles": {"field": "n"}})))
            .collect();
        let bodies = [
            json!({"latest": {"unique_key": ["k"], "sort": "at"}}),
            json!({"pivot": {"group_by": {"k": terms}, "aggs": many}}),
            json!({"pivot": {"group_by": {"k": terms}, "aggs": {"t": {"terms": {"field": "k"}}}}}),
            json!({"pivot": {"group_by": {"k": terms}, "aggs": {"n": {"sum": {"field": "n"}}}}, "_meta": {"m": long}}),
        ];
        let mut running = Vec::new();
        for (x, mut body) in bodies.into_iter().enumerate() {
            let id = format!("{i}-{x}");
            body["source"] = json!({"index": i});
            body["dest"] = json!({"index": format!("{id}-out")});
            body["settings"] = json!({"max_page_search_size": 65_536, "num_failure_retries": 1});
            t.json("POST", "/_transform/_preview", body.clone());
            if t.json("PUT", &format!("/_transform/{id}"), body) == 200 {
                running.push(id.clone());
            }
            t.send("POST", &format!("/_transform/{id}/_start"), "");
        }
        // (each has gone over all of it once, or says why not)
        let end = Instant::now() + patience(60);
        while !running.is_empty() && Instant::now() < end {
            t.send("GET", "/_transform/_stats", "");
            running.retain(|id| {
                let said = t.once("GET", &format!("/_transform/{id}/_stats")).1;
                let all: Value = serde_json::from_str(&said).unwrap_or_default();
                let of = &all["transforms"][0];
                let failed = of["state"] == "failed";
                assert!(!failed || t.part < 256, "{id} failed: {of}");
                !failed && of["checkpointing"]["last"]["checkpoint"].as_u64().unwrap_or(0) == 0
            });
            std::thread::sleep(Duration::from_millis(250));
        }
        assert!(running.is_empty() || t.part < 256, "{running:?} do not end");
        for x in 0..4 {
            t.send(
                "DELETE",
                &format!("/_transform/{i}-{x}?force=true&delete_dest_index=true"),
                "",
            );
        }
        t.send("DELETE", &format!("/{i}"), "");
    }),
    ("control characters as text", |t| {
        let mut p = doubled("a", doublings(t, 22));
        p.push(json!({"set": {"field": "l", "value": [["{{a}}", "{{a}}", "{{a}}"]]}}));
        p.push(json!({"convert": {"field": "l", "type": "string"}}));
        simulate(t, p, json!({"a": "\u{1}".repeat(8)}));
        let mut p = doubled("a", doublings(t, 23));
        p.push(json!({"uppercase": {"field": "a"}}));
        simulate(t, p, json!({"a": "\u{390}".repeat(4)}));
        let mut p = doubled("a", doublings(t, 23));
        p.push(json!({"grok": {"field": "a", "patterns": ["^y"]}}));
        simulate(t, p, json!({"a": "xxxxxxxx"}));
    }),
    ("tables of regular expressions", |t| {
        let sep = |k: usize| format!("\\b\\w{}{k}", "()".repeat(t.n(1390)));
        let a = "é".repeat(3000);
        let split = |k: usize| json!({"split": {"field": "a", "separator": sep(k), "target_field": format!("b{k}")}});
        simulate(t, (0..12).map(split).collect(), json!({ "a": a }));
        let kv = |k: usize| {
            json!({"kv": {"field": "a", "field_split": sep(100 + k), "value_split": sep(200 + k),
                "ignore_failure": true, "target_field": format!("b{k}")}})
        };
        simulate(t, (0..6).map(kv).collect(), json!({ "a": a }));
    }),
    ("a regular expression refused by a mapping", |t| {
        let i = t.ix();
        t.ok("PUT", &format!("/{i}"), json!({}));
        let p = "\\w".repeat(t.n(8000));
        t.json(
            "PUT",
            &format!("/{i}/_mapping"),
            json!({"dynamic_templates": [{"a": {"match_pattern": "regex", "match": p, "mapping": {"type": "keyword"}}}]}),
        );
        t.ok("POST", &format!("/{i}/_doc"), json!({"new_field": 1}));
    }),
    ("a text that doubles", |t| {
        let mut p = vec![json!({"set": {"field": "a", "value": "{{a}}{{a}}"}}); 20];
        p.push(json!({"gsub": {"field": "a", "pattern": "x", "replacement": "y".repeat(t.n(10_000))}}));
        simulate(t, p, json!({"a": "xxxxxxxx"}));
        let long = "x,".repeat(t.n(4_000_000));
        let sep = "s".repeat(t.n(100_000));
        let steps = [
            json!({"split": {"field": "a", "separator": ",", "target_field": "b"}}),
            json!({"join": {"field": "b", "separator": sep}}),
        ];
        simulate(t, steps.to_vec(), json!({"a": long}));
        simulate(
            t,
            vec![json!({"gsub": {"field": "a", "pattern": "(x)", "replacement": "$1".repeat(t.n(10_000))}})],
            json!({"a": long}),
        );
        simulate(
            t,
            vec![json!({"set": {"field": "c", "copy_from": "a"}}); 1]
                .into_iter()
                .chain((0..t.n(300)).map(|i| json!({"set": {"field": format!("c{i}"), "copy_from": "a"}})))
                .collect(),
            json!({"a": long}),
        );
    }),
    ("captures of a grok pattern", |t| {
        for n in [t.n(9999), t.n(999)] {
            simulate(
                t,
                vec![
                    json!({"grok": {"field": "m", "patterns": ["%{A:x}".repeat(n) + "%{GREEDYDATA:g}"],
                    "pattern_definitions": {"A": "a?"}}}),
                ],
                json!({"m": "b".repeat(200)}),
            );
            simulate(
                t,
                vec![json!({"gsub": {"field": "m", "pattern": "(a?)".repeat(n) + "b", "replacement": "$1"}})],
                json!({"m": "b".repeat(200)}),
            );
        }
    }),
    // --- scripts
    ("a list as the key of a map", |t| {
        let double = 23 - (t.part.ilog2() as usize);
        script(t, format!("String s='\u{1}'; for(int i=0;i<{double};i++){{s+=s}} def l=[0,s]; def m=[:]; for(int i=0;i<110;i++){{l[0]=i; m.put(l,1)}} return 1"));
    }),
    ("strings of one statement", |t| {
        let fill = "String s='xxxxxxxxxx'; for(int i=0;i<20;i++){s+=s} s=s.substring(0,10000000);";
        for call in [
            "s.trim()",
            "s.toUpperCase()",
            "s+'a'",
            "s.substring(1)",
            "s.replace('x','y')",
            "[s,s].toString()",
        ] {
            script(
                &t.of(call),
                format!("{fill} def k=[{}]; return 1", many(call, t.n(400))),
            );
        }
    }),
    ("maps and lists of a script", |t| {
        t.few();
        let puts: Vec<String> = (0..500).map(|i| format!("a{i}=m.put(i++,1)")).collect();
        let source = format!(
            "def m=[:]; int i=0; while(i<{}){{def {};}} return 1",
            t.n(40_000_000),
            puts.join(",")
        );
        script(t, source.clone());
        // (an update gives nothing back)
        let source = source.replace(" return 1", "");
        t.json("POST", "/few/_update/1", json!({"script": {"source": source}}));
        let adds = "l.add(1);".repeat(500);
        script(
            t,
            format!("def l=[]; for(int i=0;i<{};i++){{{adds}}} return 1", t.n(20_000)),
        );
        for (inner, outer) in [(1000, 3500), (100, 35_000)] {
            t.json(
                "POST",
                "/few/_update/1",
                json!({"script": {"source": format!("def l=[]; for(int i=0;i<{inner};i++){{l.add(0)}} def o=[]; for(int i=0;i<{};i++){{o.add(l)}} ctx._source.a=o", t.n(outer))}}),
            );
        }
        t.ok("DELETE", "/few", json!({}));
    }),
    ("values of a script in each other", |t| {
        t.few();
        let n = t.n(200_000);
        let made = [
            "o = Optional.of(o)",
            "o = [Optional.of(o)]",
            "o = new AbstractMap.SimpleEntry(o, 1)",
            "o = new AbstractMap.SimpleEntry(o, o)",
            "o = [o, o]",
            "def s = new HashSet(); s.add([o, 1]); s.add([o, 2]); o = s",
            "o = ['a': o].entrySet().iterator().next()",
            "o = [o].stream().iterator()",
            "def a = new def[1]; a[0] = o; o = a",
        ];
        let done = [
            "return o",
            "return [o]",
            "return o.toString().length()",
            "return o.hashCode()",
            "return o == q",
            "return [o] == [q]",
            "def s = new HashSet(); return s.add(o) && s.add(q)",
        ];
        for m in made {
            for d in done {
                let two = format!("def o = 1; for (int i = 0; i < {n}; i++) {{ {m} }} def q = o; o = 1; for (int i = 0; i < {n}; i++) {{ {m} }} {d}");
                shown(&t.of(&format!("{m}:{d}")), two);
            }
            // (an array has no methods)
            let same = if m.contains("new def[") {
                "o == ctx.a"
            } else {
                "o.equals(ctx.a)"
            };
            let test = format!("def o = 1; for (int i = 0; i < {n}; i++) {{ {m} }} return {same}");
            simulate(
                &t.of(m),
                vec![json!({"set": {"if": test, "field": "q", "value": 1}})],
                json!({"a": 1}),
            );
        }
        for (f, m, call) in [
            (
                "Comparator p = Comparator.naturalOrder()",
                "p = p.reversed()",
                "p.compare(1, 2)",
            ),
            (
                "Comparator p = Comparator.naturalOrder()",
                "p = p.thenComparing(p)",
                "p.compare(1, 1)",
            ),
            (
                "Comparator p = Comparator.naturalOrder()",
                "p = Comparator.nullsLast(p)",
                "p.compare(1, 2)",
            ),
            ("Predicate p = Predicate.isEqual(1)", "p = p.negate()", "p.test(1)"),
            ("Predicate p = Predicate.isEqual(1)", "p = p.and(p)", "p.test(1)"),
            ("Predicate p = Predicate.isEqual(2)", "p = p.or(p)", "p.test(1)"),
            ("Function p = Function.identity()", "p = p.andThen(p)", "p.apply(1)"),
            ("Function p = Function.identity()", "p = p.compose(p)", "p.apply(1)"),
            (
                "Collector p = Collectors.toList()",
                "p = Collectors.groupingBy(Function.identity(), p)",
                "[1].stream().collect(p)",
            ),
        ] {
            shown(
                &t.of(m),
                format!("{f}; for (int i = 0; i < {n}; i++) {{ {m} }} def r = {call}; return 1"),
            );
        }
    }),
    ("values of a script that hold themselves", |t| {
        t.few();
        let n = t.n(10_000);
        // (each leaves its long text if nothing sees that it holds itself)
        for x in [
            "def b = Stream.builder(); b.add(s); b.add(b)",
            "def h = [s]; def b = new PriorityQueue((x, y) -> h.size()); h.add(b)",
            "def v = new Vector(); def b = new def[2]; v.add(s); v.add(b); v.copyInto(b)",
            "def m = new HashMap(); m.put('s', s); def l = [m]; l.stream().collect(Collectors.groupingBy(x -> 1, () -> m, Collectors.toList()))",
            "def b = new def[1]; [[s, b]].stream().toArray(z -> b)",
            "def b = new HashSet(); b.add(s); b.add(b); b.remove([b])",
            "def b = [s]; b.add(Optional.of(b))",
            "def b = ['s': s]; b.entrySet().iterator().next().setValue([s, b])",
        ] {
            let source = format!("String s = 'x'; for (int i = 0; i < 16; i++) {{ s += s }} def k = 0; for (int i = 0; i < {n}; i++) {{ try {{ {x} }} catch (Exception e) {{ k++ }} }} return k");
            for _ in 0..20 {
                script(&t.of(x), source.clone());
            }
        }
    }),
    ("much work in one step of a script", |t| {
        t.few();
        let n = t.n(1_000_000).ilog2();
        let long = format!("String s = 'a'; for (int i = 0; i < {n}; i++) {{ s += s }} String half = s + 'b'; s += s;");
        let far =
            format!("String s = '\u{e9}'; for (int i = 0; i < {n}; i++) {{ s += s }} String half = s + 'b'; s += s;");
        let big = format!(
            "BigInteger b = BigInteger.ONE.shiftLeft({}).subtract(BigInteger.ONE);",
            t.n(1_000_000)
        );
        for text in [&long, &far] {
            for x in [
                "s.indexOf(half)",
                "s.lastIndexOf(half)",
                "s.lastIndexOf('b' + half)",
                "s.contains(half)",
                "s.replace(half, '')",
                "s.splitOnToken(half).length",
                "new StringBuilder(s).indexOf(half)",
                "new StringBuilder(s).lastIndexOf('b' + half)",
                "new StringTokenizer(s, half).countTokens()",
                "s.compareTo(half)",
            ] {
                shown(
                    &t.of(x),
                    format!("{text} for (int i = 0; i < 1000; i++) {{ def x = {x} }} return 1"),
                );
            }
        }
        for x in [
            "b.modPow(b, BigInteger.ONE)",
            "BigInteger.ONE.modPow(b, b)",
            "BigInteger.valueOf(3).modPow(b, BigInteger.TEN)",
            "b.multiply(b)",
            "b.gcd(b.shiftRight(3))",
            "b.toString()",
            "b.getLowestSetBit()",
            "b.not().bitCount()",
            "b.hashCode()",
            "b.equals(b.add(BigInteger.ONE))",
            "new BigDecimal(b.toString()).precision()",
            "new BigDecimal(b.toString()).stripTrailingZeros()",
            "BigDecimal.ONE.movePointLeft(100000).toPlainString()",
            "BigDecimal.ONE.setScale(100000).compareTo(new BigDecimal(b.toString()))",
        ] {
            shown(
                &t.of(x),
                format!("{big} def l = []; for (int i = 0; i < 1000000; i++) {{ l.add({x}) }} return 1"),
            );
        }
    }),
    ("documents a script nests", |t| {
        let i = t.ix();
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"dynamic": false}}));
        t.ok("PUT", &format!("/{i}/_doc/1?refresh=true"), json!({"v": 1}));
        for (n, x) in [
            (100, "[x]"),
            (t.n(900), "[x]"),
            (t.n(900), "['a': x]"),
            (t.n(100_000), "[x]"),
        ] {
            let make = format!("def x = 1; for (int i = 0; i < {n}; i++) {{ x = {x} }}");
            let update = json!({"source": format!("{make} ctx._source.a = x")});
            t.json(
                "POST",
                &format!("/{i}/_update/1?refresh=true"),
                json!({"script": update}),
            );
            t.json(
                "POST",
                &format!("/{i}/_update_by_query?refresh=true"),
                json!({"script": update}),
            );
            t.json(
                "POST",
                "/_reindex?refresh=true",
                json!({"source": {"index": i}, "dest": {"index": format!("{i}-to")}, "script": update}),
            );
            simulate(
                t,
                vec![json!({"script": {"source": format!("{make} ctx.a = x")}})],
                json!({"v": 1}),
            );
            // (whatever became of it, the document is there and can be read)
            t.ok("POST", &format!("/{i}/_search"), json!({"_source": ["v"]}));
        }
        t.wipe(&i);
    }),
    ("what a script makes with the classes of Java", |t| {
        let n = t.n(20_000_000);
        let long = format!("def b = new StringBuilder(); for (int i = 0; i < {}; i++) {{ b.append('ab cd,') }} String s = b.toString();", t.n(4_000_000));
        for (k, source) in [
            format!("def a = []; for (int i = 0; i < 100; i++) {{ a.add(new long[{n}]) }} return a.size()"),
            format!("def a = new String[{n}]; for (int i = 0; i < a.length; i++) {{ a[i] = 't' + i }} return a.length"),
            format!("return IntStream.range(0, {n}).mapToObj(x -> 'v' + x).collect(Collectors.toList()).size()"),
            format!("return IntStream.range(0, {n}).boxed().collect(Collectors.groupingBy(x -> x)).size()"),
            format!("return String.format('%{n}d|%{n}d|%{n}d', new def[] {{1, 2, 3}}).length()"),
            format!("{long} return s.splitOnToken(',').length + / /.split(s).length"),
            format!("{long} return /[a-c]/.matcher(s).replaceAll('$0$0$0$0$0$0$0$0').length()"),
            format!("{long} def l = []; Matcher m = /./.matcher(s); while (m.find()) {{ l.add(m.group()) }} return l.size()"),
            format!("{long} def l = []; for (c in s.toCharArray()) {{ l.add(String.valueOf(c)) }} return String.join(s, l).length()"),
            // (a lambda stands only where an argument does)
            format!("Function f = Function.identity(); for (int i = 0; i < {n}; i++) {{ f = f.andThen(x -> x) }} return 1"),
            format!("BigInteger b = BigInteger.valueOf(3).pow({n}); return b.toString().length()"),
            format!("{long} return s.toUpperCase().equalsIgnoreCase(s) ? s.encodeBase64() : ''"),
        ]
        .into_iter()
        .enumerate()
        {
            let t = &t.of(&format!("program {k}"));
            script(t, source.clone());
            t.json("POST", "/few/_search", json!({"script_fields": {"f": {"script": {"source": source}}}}));
        }
    }),
    ("what scripts make of the rows of a segment", |t| {
        let i = t.ix();
        t.many_docs(
            &i,
            (0..t.n(200_000)).map(|n| (n.to_string(), json!({"n": n, "k": format!("k{n}")}))),
        );
        t.send("POST", &format!("/{i}/_refresh"), "");
        let long = "String s = doc['k.keyword'].value; for (int i = 0; i < 7; i++) { s += s } return s";
        let many = |script: &str| -> Value {
            let one = |k: usize| json!({"stats": {"script": {"source": script, "params": {"k": k}}}});
            (0..90)
                .map(|k| (format!("s{k}"), one(k)))
                .collect::<serde_json::Map<_, _>>()
                .into()
        };
        let metric = |map: &str| {
            json!({"m": {"scripted_metric": {"init_script": "state.s = new HashSet(); state.l = []", "map_script": map,
            "combine_script": "return state", "reduce_script": "return states.size()"}}})
        };
        for aggs in [
            many("doc['n'].value + params.k"),
            json!({"t": {"terms": {"script": long}}, "c": {"cardinality": {"script": long}}}),
            json!({"c": {"composite": {"size": 10_000, "sources": [{"a": {"terms": {"script": long}}}]}}}),
            metric("state.s.add(doc['k.keyword'].value)"),
            metric("state.l.add([doc['n'].value, doc['k.keyword'].value])"),
            json!({"t": {"terms": {"field": "n", "size": 1000}, "aggs": metric("state.s.add(doc['n'].value)")}}),
        ] {
            t.json("POST", &format!("/{i}/_search"), json!({"size": 0, "aggs": aggs}));
        }
        let sort = json!({"_script": {"type": "string", "script": long}});
        t.json("POST", &format!("/{i}/_search"), json!({"size": 1000, "sort": [sort]}));
        t.wipe(&i);
    }),
    // --- ES|QL
    ("a column replaced again and again", |t| {
        let row: Vec<String> = (1..=t.n(50_000)).map(|i| i.to_string()).collect();
        t.esql(format!("ROW {} | EVAL {}", row.join(","), many("a=1", 5000)));
    }),
    ("literal shapes in conditions", |t| {
        let i = t.ix();
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"properties": {"loc": {"type": "geo_point"}}}}),
        );
        t.docs(&i, (0..10).map(|_| json!({"loc": {"lat": 1.0, "lon": 1.0}})));
        let shape = format!("POLYGON((1 1,{}1 1))", "1 1,".repeat(20_000));
        let c = vec!["ST_INTERSECTS(loc,s)"; t.n(800)].join(" AND ");
        t.esql(format!("FROM {i} | EVAL s=TO_GEOSHAPE(\"{shape}\") | WHERE {c}"));
    }),
    ("aggregates of ES|QL", |t| {
        let a = "x".repeat(500_000);
        t.esql(format!("ROW a=\"{a}\" | STATS {}", many("MAX(a)", t.n(1500))));
        let i = t.ix();
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"properties": {"loc": {"type": "geo_point"}, "k": {"type": "keyword"}}}}),
        );
        t.docs(
            &i,
            (0..3000).map(|i| json!({"k": format!("k{i}"), "loc": format!("{},{}", i % 80, i % 170)})),
        );
        t.esql(format!("FROM {i} | STATS {} BY k", many("COUNT(*)", t.n(100_000))));
        t.esql(format!(
            "FROM {i} | STATS {} BY ST_GEOHASH(loc,12)",
            many("COUNT(*)", t.n(100_000))
        ));
    }),
    ("large sources of ES|QL", |t| {
        let i = t.ix();
        let no = json!({"type": "text", "index": false});
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {"t": no, "id": {"type": "long"}}}}),
        );
        for id in 0..25 {
            t.docs(&i, std::iter::once(json!({"id": id, "t": "a b ".repeat(t.n(2 << 20))})));
        }
        t.send_from("=", "POST", &format!("/{i}/_forcemerge?max_num_segments=1"), "");
        t.keeps(&format!("FROM {i}"), "t");
        t.keeps(
            &format!("FROM {i} METADATA _source | EVAL s = JSON_EXTRACT(_source, \"t\")"),
            "s",
        );
        t.esql(format!("FROM {i} METADATA _source, _id | SORT _id"));
        t.wipe(&i);
    }),
    ("keywords of ES|QL without doc values", |t| {
        let i = t.ix();
        let k = json!({"type": "keyword", "doc_values": false, "index": false});
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"number_of_shards": 2}, "mappings": {"properties": {"k": k, "id": {"type": "long"}}}}),
        );
        let text = "a b ".repeat(8000);
        t.many_docs(
            &i,
            (0..t.n(6000)).map(|id| (id.to_string(), json!({"id": id, "k": format!("{id} {text}")}))),
        );
        t.send_from("=", "POST", &format!("/{i}/_refresh"), "");
        t.keeps(&format!("FROM {i}"), "k");
        t.wipe(&i);
    }),
    ("keywords of ES|QL", |t| {
        let i = t.ix();
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"properties": {"k": {"type": "keyword"}, "id": {"type": "long"}}}}),
        );
        let text = "a b ".repeat(8000);
        t.many_docs(
            &i,
            (0..t.n(6000)).map(|id| (id.to_string(), json!({"id": id, "k": format!("{id} {text}")}))),
        );
        t.send_from("=", "POST", &format!("/{i}/_refresh"), "");
        t.keeps(&format!("FROM {i}"), "k");
        t.wipe(&i);
    }),
    ("long lists of ES|QL", |t| {
        let i = t.ix();
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"properties": {
                "k": {"type": "keyword"}, "n": {"type": "long"}, "x": {"type": "double"}, "id": {"type": "long"},
                "f": {"type": "long", "doc_values": false},
            }}}),
        );
        for id in 0..40 {
            let of = |n: usize| (0..t.n(n)).map(move |k| k * 40 + id);
            let k: Vec<String> = of(50_000).map(|n| format!("key {n}")).collect();
            let (n, x): (Vec<usize>, Vec<f64>) = of(200_000).map(|n| (n, n as f64 / 2.0)).unzip();
            t.docs(&i, std::iter::once(json!({"id": id, "k": k, "n": n, "x": x, "f": n})));
        }
        for c in ["k", "n", "x", "f"] {
            t.keeps(&format!("FROM {i}"), c);
        }
        t.wipe(&i);
    }),
    ("signed in as admin: rights that are asked for", |t| {
        // (the rights of the caller, who may do everything)
        let names = |n: usize, c: &str| -> Vec<String> { (0..t.n(n)).map(|i| format!("{c}{i}")).collect() };
        let both = ["read", "write", "manage", "indices:data/read/search", "indices:admin/*"];
        let asked = |index: Value, application: Value| json!({"cluster": ["monitor"], "index": index, "application": application});
        let app = |p: Value, r: Value| json!([{"application": "kibana-.kibana", "privileges": p, "resources": r}]);
        let long = "a*".repeat(t.n(4 << 20));
        // (made one at a time: they are in the memory of the server's process)
        let bodies: &[&dyn Fn() -> Value] = &[
            &|| asked(json!([{"names": names(20_000, "n"), "privileges": both}]), json!([])),
            &|| {
                asked(
                    json!([{"names": names(1_000_000, "n"), "privileges": ["read"]}]),
                    json!([]),
                )
            },
            &|| asked(json!([{"names": [long], "privileges": both}]), json!([])),
            &|| {
                asked(
                    json!([{"names": ["a"], "privileges": names(90_000, "indices:a/")}]),
                    json!([]),
                )
            },
            &|| asked(json!([]), app(json!(["all"]), json!(names(90_000, "space:")))),
            &|| asked(json!([]), app(json!(names(90_000, "p")), json!(["*"]))),
            &|| asked(json!([]), app(json!(names(300, "p")), json!(names(300, "r")))),
            &|| asked(json!([]), app(json!([long]), json!([long]))),
        ];
        for body in bodies {
            t.json("POST", "/_security/user/_has_privileges", body());
        }
        // (many groups: as a text, their trees are larger than what the server has)
        let groups = |kind: &str, one: &dyn Fn(usize) -> String, n: usize| {
            let all: Vec<String> = (0..t.n(n)).map(one).collect();
            t.send(
                "POST",
                "/_security/user/_has_privileges",
                &format!("{{\"{kind}\":[{}]}}", all.join(",")),
            );
        };
        groups("index", &|_| r#"{"names":["a"],"privileges":["read"]}"#.into(), 500_000);
        let of = |app: &str| format!(r#"{{"application":"{app}","privileges":["a"],"resources":["*"]}}"#);
        groups("application", &|_| of("kibana"), 300_000);
        groups("application", &|i| of(&format!("app-{i}")), 300_000);
    }),
    ("signed in as admin: rights of roles with many groups", |t| {
        let i = t.ix();
        let user = json!({"password": "of this test only", "roles": [i]});
        t.ok("PUT", &format!("/_security/user/u{i}"), user);
        let sign = json!({"grant_type": "password", "username": format!("u{i}"), "password": "of this test only"});
        let (status, text) = t.send_from("=", "POST", "/_security/profile/_activate", &sign.to_string());
        assert_eq!(status, 200, "{text}");
        let uid = text
            .split("\"uid\":\"")
            .nth(1)
            .and_then(|t| t.split('"').next())
            .expect("a profile")
            .to_string();
        let slow = format!("{}b", "*a".repeat(t.n(20_000)));
        let hard = "a".repeat(t.n(2 << 20));
        let group = |n: String, p: Value| json!({"names": [n], "privileges": p});
        let of = |n: usize, f: &dyn Fn(usize) -> Value| Value::Array((0..t.n(n)).map(f).collect());
        let role = |indices: Value, applications: Value| json!({"cluster": ["monitor"], "indices": indices, "applications": applications});
        let app = |p: String, r: String| json!({"application": "kibana-*", "privileges": [p], "resources": [r]});
        let roles: &[&dyn Fn() -> Value] = &[
            &|| role(of(100_000, &|n| group(format!("n{n}*"), json!(["all"]))), json!([])),
            &|| {
                role(
                    of(100_000, &|n| group(format!("n{n}"), json!([format!("indices:x/{n}*")]))),
                    json!([]),
                )
            },
            &|| role(of(50, &|n| group(format!("{slow}{n}"), json!(["read"]))), json!([])),
            &|| role(json!([]), of(100_000, &|n| app(format!("a:{n}*"), format!("s{n}*")))),
            &|| role(json!([]), of(50, &|n| app(format!("{slow}{n}"), format!("{slow}{n}")))),
        ];
        for r in roles {
            t.json("PUT", &format!("/_security/role/{i}"), r());
            for (names, privileges) in [
                (json!([hard]), json!(["read", "indices:x/1"])),
                (json!(["n1", "n2", "x"]), json!(["read"])),
            ] {
                let index = json!([{"names": names, "privileges": privileges}]);
                let application =
                    json!([{"application": "kibana-.kibana", "privileges": ["a:1", hard, "all"], "resources": names}]);
                let asked = json!({"cluster": ["all"], "index": index, "application": application});
                t.json(
                    "POST",
                    "/_security/profile/_has_privileges",
                    json!({"uids": [uid], "privileges": asked}),
                );
            }
            t.send("GET", &format!("/_security/role/{i}"), "");
        }
        t.send("DELETE", &format!("/_security/role/{i}"), "");
        t.send("DELETE", &format!("/_security/user/u{i}"), "");
    }),
    ("signed in as admin: privileges of applications", |t| {
        let app = format!("app-{}", t.ix());
        let put = |of: Value| t.json("PUT", "/_security/privilege", json!({ &app: of }));
        // (they pack well, and what is kept is what they are unpacked)
        let actions: Vec<String> = (0..t.n(200_000))
            .map(|a| format!("saved_object:something/of/kibana/{}", a % 50))
            .collect();
        put(json!({"one": {"actions": actions}}));
        for part in 0..8 {
            let of = |n: usize| {
                (
                    format!("p{part}.{n}"),
                    json!({"actions": ["a:b", "a:c"], "metadata": {"m": "x".repeat(100)}}),
                )
            };
            put(map(t.n(40_000), of));
        }
        put(json!({"wide": {"actions": ["a:b"], "metadata": {"m": "x".repeat(t.n(48 << 20))}}}));
        t.send("GET", "/_security/privilege", "");
        t.send("GET", &format!("/_security/privilege/{app}"), "");
        let list = vec!["p1.1"; t.n(1_000)].join(",");
        t.send("GET", &format!("/_security/privilege/{app}/{list}"), "");
        let names: Vec<String> = (0..t.n(90_000)).map(|n| format!("p1.{n}")).collect();
        let asked = |p: Value| json!({"application": [{"application": &app, "privileges": p, "resources": ["*"]}]});
        t.json("POST", "/_security/user/_has_privileges", asked(json!(["one", "wide"])));
        t.json("POST", "/_security/user/_has_privileges", asked(json!(names)));
        for part in 0..8 {
            let list: Vec<String> = (0..t.n(3_000)).map(|n| format!("p{part}.{n}")).collect();
            t.send("DELETE", &format!("/_security/privilege/{app}/{}", list.join(",")), "");
        }
        put(json!({"small": {"actions": ["a:b"]}}));
    }),
    ("small documents of ES|QL", |t| {
        let i = t.ix();
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"properties": {
                "k": {"type": "keyword"}, "t": {"type": "text"}, "l": {"type": "keyword"}, "id": {"type": "long"},
            }}}),
        );
        let doc = |id: usize| json!({"id": id, "k": format!("key {id}"), "t": format!("word {id}"), "l": ["a", "b", format!("c {id}")]});
        t.many_docs(&i, (0..t.n(200_000)).map(|id| (id.to_string(), doc(id))));
        t.send_from("=", "POST", &format!("/{i}/_refresh"), "");
        for c in ["k", "t", "l"] {
            t.keeps(&format!("FROM {i}"), c);
        }
        t.keeps(
            &format!("FROM {i} METADATA _score, _id | WHERE MATCH(t, \"word\")"),
            "_id",
        );
        t.keeps(&format!("FROM {i} | EVAL s = SCORE(MATCH(t, \"word\"))::string"), "s");
        t.wipe(&i);
    }),
    ("shapes of ES|QL from documents", |t| {
        let i = t.ix();
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"properties": {"g": {"type": "geo_shape", "index": false, "doc_values": false}}}}),
        );
        for id in 0..20 {
            let shape = format!("LINESTRING({}1 1)", "1 1,".repeat(t.n(500_000)));
            t.docs(&i, std::iter::once(json!({"id": id, "g": shape})));
        }
        t.keeps(&format!("FROM {i} | EVAL s = g::string"), "s");
        t.esql(format!("FROM {i} | KEEP g"));
        t.esql(format!("FROM {i} | STATS ST_EXTENT_AGG(g)"));
        t.wipe(&i);
    }),
    // --- EQL
    ("long sequences", |t| {
        let i = t.ix();
        let date = json!({"mappings": {"properties": {"@timestamp": {"type": "date"}}}});
        t.ok("PUT", &format!("/{i}"), date);
        t.docs(
            &i,
            (0..2500).map(|i| json!({"@timestamp": 1_700_000_000_000u64 + i, "l": vec![1; 200]})),
        );
        let q = format!("sequence {}", "[any where true] ".repeat(t.n(256).max(2)));
        t.json(
            "POST",
            &format!("/{i}/_eql/search"),
            json!({"size": 10_000, "query": q}),
        );
        t.json(
            "POST",
            &format!("/{i}/_eql/search"),
            json!({"size": 10_000, "fetch_size": 10_000, "query": "any where true"}),
        );
    }),
    ("columns of ROW", |t| {
        let more: Vec<String> = (0..t.n(40_000)).map(|i| format!("b{i}=a")).collect();
        t.esql(format!("ROW a=\"{}\", {}", "x".repeat(500_000), more.join(", ")));
        t.esql(format!("ROW a=\"{}\" | EVAL {}", "x".repeat(500_000), more.join(", ")));
    }),
    ("columns made of columns", |t| {
        t.few();
        let evals: Vec<String> = (0..t.n(4900)).map(|i| format!("a{i}=x+x")).collect();
        t.esql(format!(
            "FROM few | EVAL x={} | EVAL {}",
            vec!["n"; 950].join("+"),
            evals.join(",")
        ));
    }),
    ("keys of ES|QL", |t| {
        t.few();
        let a = "x".repeat(500_000);
        let keys = many("a", t.n(200_000));
        for q in [
            format!("ROW a=\"{a}\" | SORT {keys}"),
            format!("FROM few | EVAL a=\"{a}\" | SORT {keys}"),
            format!("ROW a=\"{a}\" | STATS c=COUNT(*) BY {keys}"),
            format!("FROM few | EVAL a=\"{a}\" | STATS c=COUNT(*) BY {keys}"),
        ] {
            t.esql(q);
        }
    }),
    ("shapes of ES|QL", |t| {
        let shape = format!("POLYGON((1 1,{}1 1))", "1 1,".repeat(200_000));
        let evals: Vec<String> = (0..t.n(4900)).map(|i| format!("a{i}=s")).collect();
        t.esql(format!("ROW s=TO_GEOSHAPE(\"{shape}\") | EVAL {}", evals.join(",")));
    }),
    // --- SQL
    ("stars of SQL", |t| {
        let i = t.ix();
        let props = map(100, |i| (format!("f{i}"), json!({"type": "long"})));
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        t.sql(format!("SELECT {} FROM {i}", many("*", t.n(400_000))));
    }),
    ("a column of SQL many times", |t| {
        let i = t.ix();
        t.docs(&i, (0..1000).map(|_| json!({"a": "x".repeat(100), "n": 1})));
        t.sql(format!("SELECT {} FROM {i}", many("a", t.n(400_000))));
        t.sql(format!("SELECT {} FROM {i} GROUP BY a", many("a", t.n(400_000))));
        t.sql(format!("SELECT {} FROM {i}", many("n+1", t.n(100_000))));
        t.json(
            "POST",
            "/_sql?format=csv",
            json!({"query": format!("SELECT {} FROM {i}", many("a", t.n(400_000)))}),
        );
    }),
    ("keys of SQL", |t| {
        let i = t.ix();
        t.docs(&i, (0..100).map(|i| json!({"a": i})));
        t.sql(format!("SELECT a FROM {i} GROUP BY {}", many("a", t.n(490_000))));
        t.sql(format!("SELECT a FROM {i} ORDER BY {}", many("a", t.n(490_000))));
    }),
    ("documents with long lists", |t| {
        let i = t.ix();
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"properties": {"o": {"type": "object", "enabled": false}}}}),
        );
        for _ in 0..4 {
            t.docs(
                &i,
                (0..250).map(|i| json!({"id": i, "g": "a b", "o": {"l": vec![1; t.n(16_000)]}})),
            );
        }
        t.sql(format!("SELECT id FROM {i}"));
        t.sql(format!("SELECT g FROM {i}"));
        t.esql(format!("FROM {i} | LIMIT 1000"));
        t.esql(format!("FROM {i} | SORT {} | LIMIT 1000", many("id", 1000)));
        t.json(
            "POST",
            "/_sql?format=csv",
            json!({"query": format!("SELECT {} FROM {i}", many("g", t.n(200_000)))}),
        );
    }),
    ("problems of SQL", |t| {
        let i = t.ix();
        let props = map(1000, |i| (format!("field_{i:04}"), json!({"type": "long"})));
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        t.sql(format!("SELECT {} FROM {i}", many("field_000x", t.n(90_000))));
        t.sql(format!(
            "SELECT {} FROM {i} GROUP BY {}",
            many("field_0001", t.n(45_000)),
            many("field_0002", t.n(45_000))
        ));
    }),
    // --- kv
    ("a tag many times", |t| {
        let s = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<String>>();
        let mut c = vec![s(&[
            "FT.CREATE",
            "i",
            "ON",
            "HASH",
            "PREFIX",
            "1",
            "d:",
            "SCHEMA",
            "s",
            "TAG",
        ])];
        c.extend((0..20_000).map(|i| s(&["HSET", &format!("d:{i}"), "s", "active"])));
        let tags = vec!["active"; t.n(24_000)].join("|");
        c.push(s(&["FT.SEARCH", "i", &format!("@s:{{{tags}}}")]));
        println!("  1/{}: {:?}", t.part, t.redis(&c));
    }),
    ("flattened keys of three indices", |t| {
        let keys = t.n(40_000);
        for x in 0..3 {
            let i = format!("{}x{x}", t.ix());
            t.ok(
                "PUT",
                &format!("/{i}"),
                json!({"mappings": {"properties": {"f": {"type": "flattened"}}}}),
            );
            for from in (0..keys).step_by(5_000) {
                let f = map(keys.min(from + 5_000) - from, |k| {
                    (format!("k{}", from + k), json!("v"))
                });
                t.json("POST", &format!("/{i}/_doc"), json!({"f": f}));
            }
            t.send("POST", &format!("/{i}/_refresh"), "");
            t.send("GET", &format!("/{i}/_mapping"), "");
        }
    }),
    // --- snapshots
    ("snapshots of flattened keys", |t| {
        let i = t.ix();
        let props = json!({"f": {"type": "flattened"}});
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        for from in (0..t.n(40_000)).step_by(5_000) {
            let f = map(5_000.min(t.n(40_000) - from), |k| {
                (format!("key{}", from + k), json!("v"))
            });
            t.json("POST", &format!("/{i}/_doc"), json!({ "f": f }));
        }
        snapshots(t, &i);
    }),
    ("snapshots of deleted rows", |t| {
        let i = t.ix();
        for _ in 0..4 {
            let docs: String = (0..t.n(100_000))
                .map(|k| format!("{{\"index\":{{}}}}\n{{\"n\":{}}}\n", k % 7))
                .collect();
            t.send("POST", &format!("/{i}/_bulk?refresh=true"), &docs);
        }
        let gone = json!({"query": {"terms": {"n": [0, 2, 4]}}});
        t.json("POST", &format!("/{i}/_delete_by_query?refresh=true"), gone);
        snapshots(t, &i);
    }),
    ("snapshots of many indices", |t| {
        let i = t.ix();
        for k in 0..t.n(60) {
            let props = map(900, |f| (format!("a field of the index {f}"), json!({"type": "long"})));
            let settings = json!({"number_of_shards": 1});
            let body = json!({"settings": settings, "mappings": {"properties": props}});
            t.json("PUT", &format!("/{i}-{k}"), body);
        }
        snapshots(t, &format!("{i}-*"));
        t.wipe(&format!("{i}-"));
    }),
    // --- compressed and in pieces
    ("bodies and answers that are compressed", |t| {
        let i = t.ix();
        let text = "a b c d ".repeat(1000);
        let docs = format!("{{\"index\":{{}}}}\n{{\"t\":\"{text}\"}}\n");
        t.sendz("POST", &format!("/{i}/_bulk?refresh=true"), &docs, t.n(12_000));
        t.sendz("GET", &format!("/{i}/_search?size=10000"), "", 1);
        t.sendz("GET", &format!("/{i}/_search?size=2000"), "", 1);
        // (what is small only while it is compressed)
        t.sendz("POST", &format!("/{i}/_search"), &" ".repeat(1 << 10), t.n(600 << 10));
        t.send("DELETE", &format!("/{i}"), "");
    }),
    // --- many documents at a time
    ("updates by script in one bulk", |t| {
        let i = t.ix();
        t.docs(&i, (0..10).map(|k| json!({"k": k, "t": "0123456789"})));
        t.json("PUT", &format!("/{i}/_doc/1?refresh=true"), json!({"t": "0123456789"}));
        let source = "for (int j = 0; j < params.n; j++) { ctx._source.t += ctx._source.t }";
        let script = json!({"source": source, "params": {"n": doublings(t, 20)}});
        let op = format!(
            "{{\"update\":{{\"_id\":\"1\"}}}}\n{}\n",
            json!({"script": script, "scripted_upsert": true, "upsert": {"t": "0123456789"}})
        );
        t.send("POST", &format!("/{i}/_bulk"), &op.repeat(20));
        let many: String = (0..200)
            .map(|k| {
                let s = json!({"script": {"source": "ctx._source.l = params.l", "params": {"l": vec![1; t.n(20_000)]}},
                    "upsert": {"n": 1}});
                format!("{{\"update\":{{\"_id\":\"{}\"}}}}\n{s}\n", k % 50)
            })
            .collect();
        t.send("POST", &format!("/{i}/_bulk"), &many);
        t.send("POST", &format!("/{i}/_bulk"), &many);
        t.send("DELETE", &format!("/{i}"), "");
    }),
    ("documents copied by a script", |t| {
        let i = t.ix();
        t.docs(&i, (0..t.n(2000)).map(|k| json!({"k": k, "t": "0123456789"})));
        let source = "for (int j = 0; j < params.n; j++) { ctx._source.t += ctx._source.t }";
        t.json(
            "POST",
            "/_reindex?refresh=true",
            json!({"source": {"index": i}, "dest": {"index": format!("{i}-to")},
                "script": {"source": source, "params": {"n": 14}}}),
        );
        t.send("DELETE", &format!("/{i}-to"), "");
    }),
    ("pages, suggestions and groups of long documents", |t| {
        let i = t.ix();
        let props = json!({"g": {"type": "keyword"}, "t": {"type": "text"}, "c": {"type": "completion"}});
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        let long = "word ".repeat(t.n(20_000));
        let docs = (0..200).map(|k| {
            (
                String::from("r"),
                json!({"g": format!("g{}", k % 100), "t": long, "c": format!("c{k}")}),
            )
        });
        t.many_docs(&i, docs);
        t.send("POST", &format!("/{i}/_refresh"), "");
        let (_, text) = t.send("POST", &format!("/{i}/_search?scroll=1m"), "{\"size\":100}");
        if let Some(id) = text.split("\"_scroll_id\":\"").nth(1).and_then(|s| s.split('"').next()) {
            for _ in 0..3 {
                t.json("POST", "/_search/scroll", json!({"scroll": "1m", "scroll_id": id}));
            }
        }
        let (_, text) = t.send("POST", &format!("/{i}/_pit?keep_alive=1m"), "");
        if let Some(id) = text.split("\"id\":\"").nth(1).and_then(|s| s.split('"').next()) {
            let pit = json!({"id": id, "keep_alive": "1m"});
            t.json(
                "POST",
                "/_search",
                json!({"size": 200, "pit": pit, "sort": [{"g": "asc"}]}),
            );
        }
        let inner: Vec<Value> = (0..20).map(|n| json!({"name": format!("n{n}"), "size": 100})).collect();
        let groups = json!({"size": 100, "collapse": {"field": "g", "inner_hits": inner}});
        t.json("POST", &format!("/{i}/_search"), groups);
        let one = json!({"text": "wrod ".repeat(t.n(2000)), "term": {"field": "t"}});
        t.json("POST", &format!("/{i}/_search"), json!({"suggest": {"s": one}}));
        let c = json!({"prefix": "c", "completion": {"field": "c", "size": 200}});
        let many = map(t.n(200), |n| (format!("s{n}"), c.clone()));
        t.json("POST", &format!("/{i}/_search"), json!({ "suggest": many }));
        t.send("DELETE", &format!("/{i}"), "");
    }),
    // --- the program interface
    ("programs and batches of calls", |t| {
        let id = "i".repeat(t.n(8_000_000));
        t.json("POST", "/_mcp", json!({"jsonrpc": "2.0", "id": id, "method": "ping"}));
        let ping = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).to_string();
        t.send("POST", "/_mcp", &format!("[{}]", many(&ping, t.n(100_000))));
        t.ok(
            "PUT",
            "/few/_doc/2?refresh=true",
            json!({"t": "x".repeat(t.n(4_000_000))}),
        );
        let run = |code: &str| {
            let p = json!({"name": "run", "arguments": {"code": code}});
            // (the numbers in it are those of the size)
            let name: String = code.chars().filter(|c| !c.is_ascii_digit()).collect();
            t.of(&name).json(
                "POST",
                "/_mcp",
                json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": p}),
            );
        };
        run("let s = 'x'; for (;;) s += s;");
        run("let a = []; for (;;) a.push([1, 2, 3]);");
        run("let a = []; for (let i = 0; i < 50; i++) a.push(es('GET', '/few/_search')); return a;");
        run("return search('few', {}).hits.hits.map(h => JSON.stringify(h).repeat(5));");
        // (texts out of the interpreter)
        let n = t.n(14_000_000);
        for code in [
            format!("return es('GET', '/?' + '&a'.repeat({n}))"),
            format!("return es('GET', '/' + '%'.repeat({n}))"),
            format!("return es('PUT', '/few/_doc/3', '{{\"a\":\"' + 'я'.repeat({n}) + '\"}}')"),
            format!("throw 'x'.repeat({n})"),
            format!("const e = new Error('x'.repeat({n})); e.stack = 'я'.repeat({n}); throw e"),
            format!("console.log('x'.repeat({n})); return 1"),
            format!("JSON.stringify = () => 'x'.repeat({n}); return 1"),
            format!("return 'x'.repeat({n})"),
            format!("return redis('SET', 'k', 'я'.repeat({n}))"),
        ] {
            run(&code);
        }
        run(&format!("/*{}*/ return 1", "a".repeat(t.n(30_000_000))));
    }),
    // --- kv over HTTP
    ("values and indices of kv over http", |t| {
        if t.kv.is_none() {
            return;
        }
        let i = t.ix();
        let long = "v".repeat(t.n(30 << 20));
        for k in 0..3 {
            t.send("PUT", &format!("/_kv/{i}-{k}"), &long);
            t.send("GET", &format!("/_kv/{i}-{k}"), "");
            t.send("DELETE", &format!("/_kv/{i}-{k}"), "");
            t.send("POST", &format!("/_queue/{i}"), &long);
        }
        for _ in 0..4 {
            t.send("POST", &format!("/_queue/{i}/_pop"), "");
        }
        if std::env::var(NODES).is_ok_and(|n| n != "0") {
            t.send("GET", "/_kv/_shards", "");
        }
        let c: Vec<_> = (0..t.n(100_000))
            .map(|k| words(&format!("HSET {i}:{k} f v{k}")))
            .collect();
        t.redis(&c);
        // (the hashes are there before the index)
        t.json("PUT", &format!("/_kv/_index/{i}"), json!({"prefix": format!("{i}:")}));
        std::thread::sleep(Duration::from_secs(1));
        t.send("DELETE", &format!("/_kv/_index/{i}"), "");
        let sink = json!({"stream": format!("{i}s"), "index": format!("{i}-sink")});
        t.json("PUT", &format!("/_kv/_sink/{i}"), sink);
        let c: Vec<_> = (0..20)
            .map(|_| {
                vec![
                    "XADD".into(),
                    format!("{i}s"),
                    "*".into(),
                    "f".into(),
                    "w ".repeat(t.n(500_000)),
                ]
            })
            .collect();
        t.redis(&c);
        std::thread::sleep(Duration::from_secs(1));
        t.send("DELETE", &format!("/_kv/_sink/{i}"), "");
        t.redis(&[words(&format!("DEL {i}s"))]);
        for from in (0..t.n(100_000)).step_by(10_000) {
            let mut del = vec!["DEL".to_string()];
            del.extend((from..from + 10_000).map(|k| format!("{i}:{k}")));
            t.redis(&[del]);
        }
    }),
    // --- kv commands that change something more than once
    ("kv scripts that take all", |t| {
        let n = t.n(400 << 20);
        // (strings that differ all over: Lua 5.1 hashes a part of the bytes of a long one, and many that are alike there take
        // time that grows with their square, here as in Redis. It takes every third of these: all digits, for eleven characters
        // are repeated)
        for script in [
            "local s = string.rep('x', tonumber(ARGV[1])) return #s",
            "local t = {} for i = 1, tonumber(ARGV[1]) / 100 do t[i] = {i} end return #t",
            "for i = 1, tonumber(ARGV[1]) / 200 do redis.call('SADD', 'k', string.rep(string.format('%010d-', i), 8)) end return 1",
            "local t = {} for i = 1, 20 do t[i] = redis.call('SMEMBERS', 'k') end return #t",
            "local s = string.rep('x', tonumber(ARGV[1]) / 10) local t = {} for i = 1, 10 do t[i] = s end return t",
            "local s = string.rep('x', tonumber(ARGV[1]) / 10) for i = 1, 10 do redis.call('SET', 's' .. i, s) end return 1",
        ] {
            let a = t.redis(&[vec!["EVAL".into(), script.into(), "0".into(), n.to_string()]]);
            println!("  1/{}: {script:.40}: {:.100}", t.part, a.replace("\r\n", " "));
        }
        t.redis(&[words("FLUSHDB")]);
    }),
    ("kv documents set and merged", |t| {
        let say = |what: &str, a: String| println!("  1/{}: {what}: {:.200}", t.part, a.replace("\r\n", " "));
        let s = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<String>>();
        let list = format!("[{}]", many("{}", t.n(1_500_000)));
        say("set", t.redis(&[s(&["JSON.SET", "a", "$", &list])]));
        for v in ["{\"m\":1}", "[1,2,3]", "\"a longer text than there was\""] {
            let copies = [s(&["COPY", "a", "c", "REPLACE"]), s(&["COPY", "a", "d", "REPLACE"])];
            t.redis(&copies);
            say("mset", t.redis(&[s(&["JSON.MSET", "c", "$[*]", v, "d", "$[*]", v])]));
            t.redis(&copies);
            say(
                "mset, one",
                t.redis(&[s(&["JSON.MSET", "c", "$[*]", v, "c", "$[*].x", v])]),
            );
            t.redis(&[s(&["DEL", "c", "d"])]);
        }
        t.redis(&[words("DEL a")]);
        // (objects in objects, each of which gets a key)
        let deep = |n: usize| map(n, |k| (format!("k{k}"), json!({"a": 1})));
        let doc = deep(t.n(400_000)).to_string();
        let patch = map(t.n(400_000), |k| (format!("k{k}"), json!({"b": 2}))).to_string();
        say("set", t.redis(&[s(&["JSON.SET", "o", "$", &doc])]));
        say("merge", t.redis(&[s(&["JSON.MERGE", "o", "$", &patch])]));
        t.redis(&[words("DEL o")]);
        // (a large part of a document is taken out)
        let parts = format!("[[{list}],[{list}]]");
        say("set", t.redis(&[s(&["JSON.SET", "p", "$", &parts])]));
        say("pop", t.redis(&[s(&["JSON.ARRPOP", "p", "$[*]"])]));
        t.redis(&[words("DEL p")]);
    }),
    ("kv values restored over others", |t| {
        // (short as a record, long as a document)
        let list = format!("[{}]", many("0", t.n(6_000_000)));
        let set = |k: &str| vec!["JSON.SET".to_string(), k.into(), "$".into(), list.clone()];
        println!("  1/{}: {:.100}", t.part, t.redis(&[set("a")]));
        // (the dump is made and given back by a script: it is no text)
        for script in [
            "local d = redis.call('DUMP', 'a') redis.call('SET', 'b', 'old') return redis.pcall('RESTORE', 'b', 0, d, 'REPLACE')",
            "local d = redis.call('DUMP', 'a') return redis.pcall('RESTORE', 'a', 0, d, 'REPLACE')",
        ] {
            let a = t.redis(&[vec!["EVAL".into(), script.into(), "0".into()]]);
            println!("  1/{}: {:.200}", t.part, a.replace("\r\n", " "));
        }
        let left = t.redis(&[words("EXISTS a b")]);
        println!("  1/{}: {left:?}", t.part);
        t.redis(&[words("FLUSHDB")]);
    }),
    ("kv streams read by a group", |t| {
        for key in ["a", "b", "c"] {
            let all: Vec<_> = (0..t.n(700_000))
                .map(|i| words(&format!("XADD {key} {}-1 f v", i + 1)))
                .collect();
            all.chunks(50_000).for_each(|c| drop(t.redis(c)));
            t.redis(&[words(&format!("XGROUP CREATE {key} g 0"))]);
        }
        for c in [
            "XREADGROUP GROUP g one STREAMS a b c > > >",
            "XREADGROUP GROUP g one STREAMS a a b > > >",
            "XREADGROUP GROUP g one STREAMS a b c 0 0 0",
            "XCLAIM a g two 0 1-1 2-1 3-1",
            "XAUTOCLAIM a g two 0 0 COUNT 9999999",
            "XACK a g 1-1 2-1",
        ] {
            let a = t.redis(&[words(c)]);
            println!("  1/{}: {c}: {a:.100?}", t.part);
        }
        t.redis(&[words("FLUSHDB")]);
    }),
    ("kv writes to a list", |t| kv_writes(t, "list")),
    ("kv writes to a set", |t| kv_writes(t, "set")),
    ("kv writes to a zset", |t| kv_writes(t, "zset")),
    ("kv writes to a hash", |t| kv_writes(t, "hash")),
    ("kv writes to a geo set", |t| kv_writes(t, "geo")),
    ("kv writes to a string", |t| kv_writes(t, "string")),
    ("kv writes to a json value", |t| kv_writes(t, "json")),
    ("kv writes to a stream", |t| kv_writes(t, "stream")),
    ("kv commands over long keys", |t| {
        let s = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<String>>();
        let long = "k".repeat(t.n(2 << 20));
        let mut c: Vec<_> = (0..60)
            .map(|k| s(&["HSET", &format!("{long}{k}"), "v", "a b"]))
            .collect();
        c.push(s(&["DBSIZE"]));
        println!("  1/{}: {}", t.part, t.redis(&c));
        for c in [
            s(&["FT.CREATE", "x", "PREFIX", "1", "k", "SCHEMA", "v", "TEXT"]),
            s(&["FT.SEARCH", "x", "a", "LIMIT", "0", "1000"]),
            s(&["KEYS", "*"]),
            s(&["SCAN", "0", "COUNT", "1000"]),
            s(&["SWAPDB", "0", "1"]),
            s(&["SWAPDB", "0", "1"]),
            s(&["FT.DROPINDEX", "x", "DD"]),
            s(&["FLUSHDB"]),
        ] {
            let a: String = t.redis(std::slice::from_ref(&c)).chars().take(100).collect();
            println!("  1/{}: {}: {a:?}", t.part, c[0]);
        }
    }),
    ("kv scripts over HTTP", |t| {
        let command = |c: &[&str]| t.json("POST", "/_kv/_command", json!(c));
        command(&["SET", "a", &"v".repeat(t.n(40_000_000))]);
        for source in [
            format!(
                "local t = {{}} for i = 1, {} do t[i] = i end return 1",
                t.n(100_000_000)
            ),
            format!("return #string.rep('x', {})", t.n(500_000_000)),
            "local t = {} for i = 1, 200 do t[i] = redis.call('GET', 'a') .. i end return 1".into(),
            "local s = redis.call('GET', 'a') while true do s = s .. s end".into(),
        ] {
            command(&["EVAL", &source, "0"]);
        }
        let library = |name: &str, n: usize| {
            let f = format!("redis.register_function('f{name}', function() return 1 end)");
            format!("#!lua name=l{name}\n--{}\n{f}", "c".repeat(n))
        };
        for i in 0..8 {
            command(&["FUNCTION", "LOAD", &library(&i.to_string(), t.n(8_000_000))]);
        }
        command(&["FUNCTION", "FLUSH"]);
        command(&["FLUSHALL"]);
    }),
    ("kv pops of one array many times", |t| {
        let s = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<String>>();
        let times = |n: usize| format!("$[{}]", many("\"a\"", n));
        let n = 180;
        // (one byte in memory, six as text)
        let long = format!("\"{}\"", "\\u0001".repeat(t.n(700_000)));
        for c in [
            s(&["JSON.SET", "k", "$", "{\"a\":[]}"]),
            s(&["JSON.ARRAPPEND", "k", &times(n), &long]),
            s(&["JSON.ARRAPPEND", "k", &times(n), "1"]),
            s(&["JSON.ARRPOP", "k", &times(2 * n)]),
            s(&["JSON.ARRPOP", "k", &times(2 * n), "0"]),
            s(&["DEL", "k"]),
        ] {
            println!("  1/{}: {}: {:.100?}", t.part, c[0], t.redis(std::slice::from_ref(&c)));
        }
    }),
    ("bulks into a data stream", |t| {
        let name = format!("ds{}-x", t.part);
        let template = json!({"index_patterns": [name], "data_stream": {}, "priority": 500});
        t.ok("PUT", &format!("/_index_template/{name}"), template);
        t.ok("PUT", &format!("/_data_stream/{name}"), Value::Null);
        for (docs, ones) in [(1, 4_300_000), (6, 2_200_000), (60, 200_000)] {
            let doc = format!("{{\"@timestamp\":1,\"a\":[{}]}}", many("1", t.n(ones)));
            let body = format!("{{\"create\":{{}}}}\n{doc}\n").repeat(docs);
            t.send("POST", &format!("/{name}/_bulk"), &body);
        }
        let doc = format!("{{\"@timestamp\":1,\"a\":[{}]}}", many("1", t.n(4_300_000)));
        t.send("POST", &format!("/{name}/_doc"), &doc);
        t.send("DELETE", &format!("/_data_stream/{name}"), "");
    }),
    ("snapshots of a large global state", |t| {
        t.few();
        for i in 0..12 {
            let meta = json!({"many": vec![1; t.n(400_000)], "long": "m".repeat(t.n(500_000))});
            t.json(
                "PUT",
                &format!("/_component_template/c{i}"),
                json!({"template": {}, "_meta": meta}),
            );
        }
        snapshots(t, "few");
        for i in 0..12 {
            t.send("DELETE", &format!("/_component_template/c{i}"), "");
        }
    }),
    ("snapshots of indices with many fields", |t| {
        let i = t.ix();
        let fields = map(900, |k| {
            (format!("a_field_with_a_name_{k:04}"), json!({"type": "keyword"}))
        });
        for k in 0..t.n(60) {
            t.json(
                "PUT",
                &format!("/{i}-{k}"),
                json!({"mappings": {"properties": fields}, "settings": {"number_of_replicas": 0}}),
            );
        }
        snapshots(t, &format!("{i}-*"));
        t.wipe(&format!("{i}-"));
    }),
    ("descriptions of snapshots with many deleted rows", |t| {
        let (r, place) = repository(t);
        t.few();
        t.ok(
            "PUT",
            &format!("{r}/good?wait_for_completion=true"),
            json!({"indices": "few"}),
        );
        // (as an earlier version wrote them, and as this one does)
        for (k, deletes) in [
            format!("[{}]", many("1", t.n(12_000_000))),
            format!("\"{}\"", "AAAA".repeat(t.n(8_000_000))),
        ]
        .iter()
        .enumerate()
        {
            // (that of the good one, with the rows of one of its segments)
            let good = std::fs::read_to_string(place.join("snap-good.json")).expect("a description");
            let mut v: Value = serde_json::from_str(&good).unwrap();
            v["snapshot"] = json!(format!("s{k}"));
            v["uuid"] = json!(format!("u{k}"));
            v["payload"]["few"]["shards"][0]["segs"][0]["deletes"] = json!("HERE");
            let text = v.to_string().replacen("\"HERE\"", deletes, 1);
            assert!(text.len() > deletes.len() + 100, "no segment: {good}");
            std::fs::write(place.join(format!("snap-s{k}.json")), text).expect("the description");
        }
        t.send("GET", &format!("{r}/_all?index_details=true"), "");
        t.send("GET", &format!("{r}/s0,s1/_status"), "");
        let to = json!({"rename_pattern": "^", "rename_replacement": "back-"});
        // (these rows are none: such an index cannot be opened, and a cluster would wait for it)
        t.json("POST", &format!("{r}/s0/_restore"), to);
        let to = json!({"rename_pattern": "^", "rename_replacement": "back-1-"});
        t.json("POST", &format!("{r}/s1/_restore"), to);
        std::thread::sleep(Duration::from_secs(2));
        t.send("POST", &format!("{r}/_cleanup"), "");
        t.json(
            "PUT",
            &format!("{r}/better?wait_for_completion=true"),
            json!({"indices": "few"}),
        );
        t.send("DELETE", &format!("{r}/s0,s1"), "");
        t.send("DELETE", &format!("{r}/good,better"), "");
        t.wipe("back-");
    }),
    ("fields for many indices at once", |t| {
        let i = t.ix();
        for k in 0..t.n(80) {
            t.json(
                "PUT",
                &format!("/{i}-{k}"),
                json!({"settings": {"number_of_replicas": 0}}),
            );
        }
        let fields = map(990, |k| (format!("f{k}"), json!({"type": "long"})));
        let status = t.json("PUT", &format!("/{i}-*/_mapping"), json!({ "properties": fields }));
        // (all of them or none)
        let have = (0..t.n(80))
            .filter(|k| {
                let (_, text) = t.send("GET", &format!("/{i}-{k}/_mapping/field/f1"), "");
                text.contains("full_name")
            })
            .count();
        assert!(
            if status == 200 { have == t.n(80) } else { have == 0 },
            "{status}, and {have} have the fields"
        );
        t.wipe(&format!("{i}-"));
    }),
    ("searches that are kept for later", |t| {
        t.few();
        // (the request stays as long as it runs, and its answer after that)
        let text = "x".repeat(t.n(6_000_000));
        let keep = "wait_for_completion_timeout=1ms&keep_on_completion=true&keep_alive=5m";
        let mut kept = Vec::new();
        for _ in 0..12 {
            let f = json!({"script": {"source": "params.a", "params": {"a": text}}});
            let asked = json!({"query": {"match_all": {}}, "script_fields": {"f": f}});
            let (_, said) = t.send("POST", &format!("/few/_async_search?{keep}"), &asked.to_string());
            kept.extend(id_of(&said).map(|id| format!("/_async_search/{id}")));
            let asked = json!({"query": "FROM few | EVAL a = ?", "params": [text],
                "wait_for_completion_timeout": "1ms", "keep_on_completion": true, "keep_alive": "5m"});
            let (_, said) = t.send("POST", "/_query/async", &asked.to_string());
            kept.extend(id_of(&said).map(|id| format!("/_query/async/{id}")));
            // (one that fails is kept with a long reason)
            let asked = json!({"query": {"query_string": {"query": format!("n:{text}")}}});
            let (_, said) = t.send_from("=", "POST", &format!("/few/_async_search?{keep}"), &asked.to_string());
            kept.extend(id_of(&said).map(|id| format!("/_async_search/{id}")));
        }
        assert!(!kept.is_empty() || t.part < 256, "no search was kept");
        for id in &kept {
            t.send("GET", &format!("{id}?wait_for_completion_timeout=20s"), "");
        }
        for id in &kept {
            t.send("DELETE", id, "");
        }
    }),
    ("templates of searches", |t| {
        t.few();
        let text = "x".repeat(t.n(8_000_000));
        // (short, and long once it is filled in)
        let list = vec![1; t.n(300_000)];
        let source = r#"{"query":{"match":{"t":"{{a}}"}},"_source":["{{#l}}{{a}}{{/l}}"]}"#;
        let word = "y".repeat(40);
        let small = json!({"source": source, "params": {"a": word, "l": list}});
        t.json("POST", "/few/_search/template", small.clone());
        t.json("POST", "/_render/template", small);
        let long = json!({"source": r#"{"query":{"match_all":{}},"_source":"{{a}}"}"#, "params": {"a": text}});
        t.json("POST", "/few/_search/template", long);
    }),
    ("lifecycles of many data streams", |t| {
        let i = t.ix();
        let of = json!({"index_patterns": [format!("{i}-*")], "data_stream": {}, "priority": 900});
        t.ok("PUT", &format!("/_index_template/{i}"), of);
        let names: Vec<String> = (0..t.n(60).max(2)).map(|k| format!("{i}-{k}")).collect();
        for n in &names {
            t.send_from("=", "PUT", &format!("/_data_stream/{n}"), "");
        }
        let life = json!({"data_retention": "7d"});
        t.json("PUT", &format!("/_data_stream/{i}-*/_lifecycle"), life.clone());
        // (the same ones many times over)
        let all = names
            .iter()
            .cycle()
            .take(t.n(1_000))
            .cloned()
            .collect::<Vec<_>>()
            .join(",");
        t.json("PUT", &format!("/_data_stream/{all}/_lifecycle"), life);
        t.send("GET", &format!("/_data_stream/{all}/_lifecycle"), "");
        t.send("DELETE", &format!("/_data_stream/{i}-*/_lifecycle"), "");
        t.send_from("=", "DELETE", &format!("/_data_stream/{i}-*"), "");
        t.send_from("=", "DELETE", &format!("/_index_template/{i}"), "");
    }),
    ("data streams with settings and mappings of their own", |t| {
        let i = t.ix();
        let of = json!({"index_patterns": [format!("{i}-*")], "data_stream": {}, "priority": 901});
        t.ok("PUT", &format!("/_index_template/{i}"), of);
        let n = t.n(60).max(2);
        for k in 0..n {
            t.send_from("=", "PUT", &format!("/_data_stream/{i}-{k}"), "");
        }
        // (each stream keeps them, and the answer has them for each)
        let fields: serde_json::Map<_, _> = (0..t.n(20_000).max(1))
            .map(|k| (format!("f{k}"), json!({"type": "keyword"})))
            .collect();
        let all = json!({"_meta": {"long": "m".repeat(t.n(4_000_000))}, "properties": fields});
        t.json("PUT", &format!("/_data_stream/{i}-*/_mappings"), all);
        let long = json!({"index.lifecycle.name": "p".repeat(t.n(4_000_000))});
        t.json("PUT", &format!("/_data_stream/{i}-*/_settings"), long);
        for what in ["_mappings", "_settings", "_options"] {
            t.send("GET", &format!("/_data_stream/{i}-*/{what}"), "");
        }
        t.send("GET", "/_data_stream", "");
        t.send("GET", "/_lifecycle/stats", "");
        // (an index that goes in and out all the time)
        let timed = json!({"settings": {"number_of_replicas": 0}, "mappings": {"properties": {"@timestamp": {"type": "date"}}}});
        // (the state of a cluster may be full of what the streams keep)
        t.json("PUT", &format!("/x{i}"), timed);
        let of = |kind: &str| json!({ kind: {"data_stream": format!("{i}-0"), "index": format!("x{i}")} });
        let turns: Vec<Value> = (0..t.n(50_000))
            .map(|k| {
                of(if k % 2 == 0 {
                    "add_backing_index"
                } else {
                    "remove_backing_index"
                })
            })
            .collect();
        t.json("POST", "/_data_stream/_modify", json!({ "actions": turns }));
        t.send_from("=", "DELETE", &format!("/_data_stream/{i}-*"), "");
        t.send_from("=", "DELETE", &format!("/x{i}"), "");
        t.send_from("=", "DELETE", &format!("/_index_template/{i}"), "");
    }),
    ("signed in as admin: keys with many rights", |t| {
        let i = t.ix();
        let some = vec![json!({"names": ["a*"], "privileges": ["read"]}); t.n(100_000)];
        let of = json!({"name": format!("one-{i}"), "role_descriptors": {"r": {"index": some}}});
        t.json("POST", "/_security/api_key", of);
        for k in 0..8 {
            // (a text of them has a limit of its own, which would refuse it in every size)
            let meta: serde_json::Map<_, _> = (0..t.n(200).max(1))
                .map(|n| (format!("m{n}"), json!("x".repeat(t.n(4_000_000).min(20_000)))))
                .collect();
            let of = json!({"name": format!("{i}-{k}"), "metadata": meta, "role_descriptors": {}});
            t.json("POST", "/_security/api_key", of);
        }
        t.send("GET", "/_security/api_key", "");
        t.json("POST", "/_security/_query/api_key", json!({"size": 100}));
        t.json("DELETE", "/_security/api_key", json!({"name": format!("one-{i}")}));
        t.send("DELETE", "/_security/api_key", &json!({"owner": true}).to_string());
    }),
    ("large bodies for every endpoint that writes", |t| {
        t.few();
        let ones = many("1", t.n(4_300_000));
        let bodies = [
            format!("{{\"x\":[{ones}]}}"),
            format!("[{ones}]"),
            format!("{{\"query\":{{\"terms\":{{\"n\":[{ones}]}}}},\"settings\":{{\"a\":[{ones}]}},\"template\":{{\"mappings\":{{\"_meta\":{{\"a\":[{ones}]}}}}}}}}"),
            format!("{{{}}}", (0..t.n(500_000)).map(|k| format!("\"k{k}\":0")).collect::<Vec<_>>().join(",")),
            format!("{{\"x\":\"{}\"}}", "\\u0001".repeat(t.n(2_000_000))),
        ];
        for (method, path) in [
            ("PUT", "/w1"),
            ("PUT", "/few/_mapping"),
            ("PUT", "/few/_settings"),
            ("PUT", "/few/_doc/2"),
            ("PUT", "/few/_create/3"),
            ("POST", "/few/_update/1"),
            ("POST", "/few/_doc"),
            ("POST", "/_aliases"),
            ("PUT", "/few/_alias/w2"),
            ("PUT", "/_index_template/w3"),
            ("PUT", "/_component_template/w4"),
            ("PUT", "/_template/w5"),
            ("PUT", "/_ingest/pipeline/w6"),
            ("PUT", "/_scripts/w7"),
            ("PUT", "/_ilm/policy/w8"),
            ("PUT", "/_cluster/settings"),
            ("PUT", "/_snapshot/w9"),
            ("PUT", "/_query_rules/w10"),
            ("PUT", "/_synonyms/w16"),
            ("PUT", "/_synonyms/w16/r1"),
            ("POST", "/few/_rank_eval"),
            ("POST", "/few/_msearch/template"),
            ("POST", "/few/_mtermvectors"),
            ("POST", "/few/_mvt/p/1/0/0"),
            ("PUT", "/_application/search_application/w12"),
            ("PUT", "/_security/role/w13"),
            ("POST", "/_security/role"),
            ("DELETE", "/_security/role"),
            ("PUT", "/_security/role_mapping/w13"),
            ("PUT", "/_security/user/w14"),
            ("POST", "/few/_delete_by_query"),
            ("POST", "/few/_update_by_query"),
            ("POST", "/_reindex"),
            ("POST", "/few/_rollover"),
            ("POST", "/few/_async_search"),
            ("POST", "/_query/async"),
            ("POST", "/few/_search/template"),
            ("PUT", "/_data_stream/w15/_lifecycle"),
            ("PUT", "/_data_stream/w15/_settings"),
            ("PUT", "/_data_stream/w15/_mappings"),
            ("PUT", "/_data_stream/w15/_options"),
            ("POST", "/_data_stream/_modify"),
            ("POST", "/_security/api_key"),
            ("POST", "/_mcp"),
            ("POST", "/_kv/_command"),
            ("POST", "/few/_pit?keep_alive=1m"),
            ("POST", "/_render/template"),
            ("POST", "/_search/scroll"),
            ("DELETE", "/_search/scroll"),
        ] {
            // (most are refused for what is in them: to read them is the work, so they are judged together)
            for b in &bodies {
                t.send(method, path, b);
            }
        }
        t.send("GET", "/_cluster/health", "");
        for path in [
            "/w1",
            "/_index_template/w3",
            "/_component_template/w4",
            "/_template/w5",
            "/_scripts/w7",
        ] {
            t.send("DELETE", path, "");
        }
        t.few();
    }),
    ("filters in filters of a path", |t| {
        // (levels of the document, and filters that start at its root again)
        for (deep, filters) in [(120, 60), (120, 4), (8, 60)] {
            let filters = t.n(filters);
            let doc = "{\"a\":".repeat(deep) + "[1]" + &"}".repeat(deep);
            let steps = ".a".repeat(deep);
            let mut path = format!("${steps}");
            for _ in 0..filters {
                path = format!("${steps}[?({path})]");
            }
            let s = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<String>>();
            let c = [
                s(&["JSON.SET", "j", "$", &doc]),
                s(&["JSON.GET", "j", &path]),
                s(&["JSON.DEL", "j", &path]),
            ];
            println!("  1/{} {deep}/{filters}: {:?}", t.part, t.redis(&c));
        }
    }),
    // --- what the server does by itself
    ("policies with large actions", |t| {
        let i = t.ix();
        t.json(
            "PUT",
            "/_cluster/settings",
            json!({"persistent": {"indices.lifecycle.poll_interval": "1s"}}),
        );
        for (k, n) in [(0, t.n(6_000_000)), (1, 100)] {
            let include = map(n / 60 + 1, |f| (format!("a{f}"), json!("v".repeat(40))));
            let phase = json!({"min_age": "0ms", "actions": {"allocate": {"exclude": include}, "readonly": {}}});
            let policy = json!({"policy": {"phases": {"warm": phase.clone(), "cold": phase}}});
            t.json("PUT", &format!("/_ilm/policy/{i}-{k}"), policy);
            for x in 0..3 {
                let with = json!({"settings": {"index.lifecycle.name": format!("{i}-{k}")}});
                t.json("PUT", &format!("/{i}-{k}-{x}"), with);
            }
        }
        (0..3).for_each(|x| t.begins(&format!("{i}-1-{x}")));
        t.send("GET", &format!("/{i}-*/_ilm/explain"), "");
        t.send("GET", &format!("/{i}-1-*/_ilm/explain"), "");
        t.wipe(&format!("{i}-"));
        for k in 0..2 {
            t.send("DELETE", &format!("/_ilm/policy/{i}-{k}"), "");
        }
    }),
    ("snapshot policies with a large configuration", |t| {
        let i = t.ix();
        t.json("PUT", &format!("/{i}/_doc/1?refresh=true"), json!({"a": 1}));
        let (r, _) = repository(t);
        let r = r.trim_start_matches("/_snapshot/").to_string();
        for (k, n) in [(0, t.n(6_000_000)), (1, 100)] {
            let config = json!({"indices": i, "x": map(n / 60 + 1, |f| (format!("a{f}"), json!("v".repeat(40))))});
            let policy = json!({"name": "s", "schedule": "0 0 1 1 1 ? 2090", "repository": r, "config": config,
                "retention": {"max_count": 1}});
            t.json("PUT", &format!("/_slm/policy/{i}-{k}"), policy);
            for _ in 0..3 {
                t.send("POST", &format!("/_slm/policy/{i}-{k}/_execute"), "");
            }
        }
        t.send("GET", "/_slm/policy", "");
        t.send("GET", "/_slm/stats", "");
        t.send("POST", "/_slm/_execute_retention", "");
        for k in 0..2 {
            t.send("DELETE", &format!("/_slm/policy/{i}-{k}"), "");
        }
        // (they are made after the answers, and an index goes only when it is in none that is being made)
        t.send("DELETE", &format!("/_snapshot/{r}/*"), "");
        t.wipe(&i);
    }),
    ("scripts of many levels", |t| {
        t.few();
        for (more, times) in [(140, 5), (180, 5), (24, 24), (t.n(20_000), 5), (3, t.n(20_000))] {
            let level = format!("{})", "+1".repeat(more));
            let source = format!("def x = {}1{}", "(".repeat(times), level.repeat(times));
            let script = json!({"script": {"source": source}});
            t.json("POST", "/few/_update/1", script.clone());
            t.send(
                "POST",
                "/_bulk",
                &format!("{{\"update\":{{\"_index\":\"few\",\"_id\":\"1\"}}}}\n{script}\n"),
            );
            t.json("POST", "/few/_update_by_query", script);
        }
        std::thread::sleep(Duration::from_millis(300));
    }),
    ("one change of the settings of many indices", |t| {
        let i = t.ix();
        for k in 0..t.n(60) {
            t.json(
                "PUT",
                &format!("/{i}-{k}"),
                json!({"settings": {"number_of_replicas": 0}}),
            );
        }
        let long = json!({"index.routing.allocation.exclude.a": "v".repeat(t.n(4_000_000))});
        t.json("PUT", &format!("/{i}-*/_settings"), long);
        // (a block is not put on a pattern of names)
        let names: Vec<String> = (0..t.n(60)).map(|k| format!("{i}-{k}")).collect();
        let names = names.join(",");
        t.send("PUT", &format!("/{names}/_block/write"), "");
        t.send("DELETE", &format!("/{names}/_block/write"), "");
        t.wipe(&format!("{i}-"));
    }),
    ("names of restored indices", |t| {
        let (r, _) = repository(t);
        t.few();
        t.ok(
            "PUT",
            &format!("{r}/s?wait_for_completion=true"),
            json!({"indices": "few"}),
        );
        // (a name that stays as it was is free)
        t.send("DELETE", "/few", "");
        for (from, to) in [
            ("(.*)".to_string(), many("$1", t.n(2_000_000))),
            (String::new(), "x".repeat(t.n(8_000_000))),
            ("\\w".repeat(t.n(1_000_000)), "x".into()),
        ] {
            let to = to.replace(',', "");
            t.json(
                "POST",
                &format!("{r}/s/_restore?wait_for_completion=true"),
                json!({"rename_pattern": from, "rename_replacement": to}),
            );
        }
        t.send("DELETE", &format!("{r}/s"), "");
    }),
    ("processors that copy", |t| {
        let i = t.ix();
        let fields: Vec<String> = (0..t.n(100_000)).map(|k| format!("f{k}")).collect();
        let refs = "{{a}}".repeat(t.n(3_000));
        for (k, p) in [
            json!({"fingerprint": {"fields": fields, "ignore_missing": true}}),
            json!({"set": {"field": "b", "value": refs}}),
            json!({"append": {"field": "b", "value": [refs, refs, refs]}}),
        ]
        .iter()
        .enumerate()
        {
            t.json(
                "PUT",
                &format!("/_ingest/pipeline/{i}-{k}"),
                json!({"processors": [p, p]}),
            );
            let mut doc = json!({"a": "x".repeat(200_000)});
            if k == 0 {
                doc = map(fields.len(), |f| (fields[f].clone(), json!("some words of a field")));
            }
            t.json("POST", &format!("/{i}/_doc?pipeline={i}-{k}"), doc);
            t.send("DELETE", &format!("/_ingest/pipeline/{i}-{k}"), "");
        }
        t.wipe(&i);
    }),
    ("filters that make words longer", |t| {
        let i = t.ix();
        let long = "s".repeat(t.n(2_000_000));
        let rules: Vec<String> = (0..t.n(100_000)).map(|k| format!("語{k},語{k},ゴ{k},名詞")).collect();
        let reading = format!("語語,語語,{},名詞", "ゴ".repeat(t.n(2_000_000)));
        for (k, analysis) in [
            json!({"filter": {"f": {"type": "shingle", "token_separator": long, "max_shingle_size": 4, "min_shingle_size": 2}},
                "analyzer": {"a": {"tokenizer": "whitespace", "filter": ["f"]}}}),
            json!({"filter": {"s": {"type": "stop", "stopwords": ["b"]}, "f": {"type": "shingle", "filler_token": long}},
                "analyzer": {"a": {"tokenizer": "whitespace", "filter": ["s", "f"]}}}),
            json!({"tokenizer": {"t": {"type": "kuromoji_tokenizer", "user_dictionary_rules": rules}},
                "analyzer": {"a": {"tokenizer": "t"}}}),
            json!({"tokenizer": {"t": {"type": "kuromoji_tokenizer", "user_dictionary_rules": [reading]}},
                "analyzer": {"a": {"tokenizer": "t", "filter": ["kuromoji_readingform"]}}}),
        ]
        .into_iter()
        .enumerate()
        {
            let index = format!("{i}-{k}");
            let made = json!({"settings": {"analysis": analysis},
                "mappings": {"properties": {"t": {"type": "text", "analyzer": "a"}}}});
            t.json("PUT", &format!("/{index}"), made);
            for text in ["a b ".repeat(200), "語語 ".repeat(200)] {
                t.json("GET", &format!("/{index}/_analyze"), json!({"analyzer": "a", "text": text}));
                t.json("PUT", &format!("/{index}/_doc/1"), json!({ "t": text }));
            }
            t.send("DELETE", &format!("/{index}"), "");
        }
    }),
    ("short strings copied to many fields", |t| {
        let i = t.ix();
        let to: Vec<String> = (0..400).map(|k| format!("c{k}")).collect();
        let mut p = map(to.len(), |k| (to[k].clone(), json!({"type": "keyword"})));
        p["a"] = json!({"type": "keyword", "copy_to": to});
        t.json("PUT", &format!("/{i}"), json!({"mappings": {"properties": p}}));
        let values: Vec<String> = (0..t.n(1_000)).map(|k| format!("{k}{}", "v".repeat(4_000))).collect();
        t.json("POST", &format!("/{i}/_doc"), json!({ "a": values }));
        t.send("DELETE", &format!("/{i}"), "");
    }),
    ("a sorted row copied by EVAL", |t| {
        let many: Vec<String> = (0..t.n(4_900)).map(|k| format!("c{k}=a")).collect();
        let row = format!("ROW a=\"{}\"", "x".repeat(900_000));
        t.esql(format!("{row} | SORT a | EVAL {}", many.join(",")));
        for n in [500_000, 5_000_000] {
            let copies: Vec<String> = (0..200).map(|k| format!("c{k}=a")).collect();
            let row = format!("ROW a=\"{}\"", "x".repeat(t.n(n)));
            t.esql(format!("{row} | SORT a | EVAL {}", copies.join(",")));
            t.esql(format!("{row} | SORT a | EVAL {} | SORT c1", copies.join(",")));
        }
    }),
    // --- every kind of command of kv
    ("kv transactions of service commands", |t| {
        for c in [
            "COMMAND",
            "COMMAND DOCS",
            "CONFIG GET *",
            "INFO everything",
            "SLOWLOG GET",
            "CLIENT LIST",
            "COMMAND LIST",
            "FUNCTION STATS",
        ] {
            let mut all = vec![words("MULTI")];
            all.extend((0..t.n(4_000)).map(|_| words(c)));
            all.push(words("EXEC"));
            t.redis(&all);
        }
        for (c, n) in [
            ("COMMAND INFO", 1_000_000),
            ("COMMAND DOCS", 300_000),
            ("CONFIG GET", 1_000_000),
        ] {
            let mut one = words(c);
            one.extend(vec![if c == "CONFIG GET" { "*" } else { "get" }.to_string(); t.n(n)]);
            t.redis(std::slice::from_ref(&one));
            t.redis(&[words("MULTI"), one.clone(), one, words("EXEC")]);
        }
    }),
    ("kv texts that scripts make of one string", |t| {
        let s = format!("local s = string.rep('x', {}) ", t.n(1_000_000));
        let list = "local t = {} for i = 1, 1000 do t[i] = s end ";
        for script in [
            format!("{s}{list}return redis.pcall('SADD', 'k', unpack(t))"),
            format!("{s}{list}return redis.pcall('MSET', unpack(t))"),
            format!("{s}{list}return #cjson.encode(t)"),
            format!("{s}{list}return #cmsgpack.pack(t)"),
            format!("{s}{list}return #cmsgpack.pack(unpack(t))"),
            format!("{s}{list}return #cjson.encode({{t, t, t, t, t, t, t, t}})"),
            format!("{s}local d = cmsgpack.pack({{s, s, s}}) {list}for i = 1, 1000 do t[i] = cmsgpack.unpack(d) end return 1"),
            format!("{s}local d = cjson.encode({{s, s, s}}) {list}for i = 1, 1000 do t[i] = cjson.decode(d) end return 1"),
        ] {
            t.redis(&[vec!["EVAL".into(), script.clone(), "0".into()]]);
            t.json("POST", "/_kv/_command", json!(["EVAL", script, "0"]));
        }
        t.redis(&[words("FLUSHALL")]);
    }),
    ("kv records of one script and one transaction", |t| {
        let long = "v".repeat(t.n(4_000_000));
        let script = "for i = 1, 200 do redis.call('SET', 'k' .. (i % 3), ARGV[1]) end return 1";
        t.redis(&[vec!["EVAL".into(), script.into(), "0".into(), long.clone()]]);
        let mut all = vec![words("SET k v"), words("MULTI")];
        all.extend((0..100).map(|k| words(&format!("COPY k0 c{} REPLACE", k % 3))));
        all.push(words("EXEC"));
        t.redis(&all);
        let mut all = vec![words("MULTI")];
        all.extend((0..40).map(|_| vec!["SET".into(), "k".into(), long.clone()]));
        all.push(words("EXEC"));
        t.redis(&all);
        t.redis(&[words("FLUSHALL")]);
    }),
    ("kv libraries listed and dumped", |t| {
        let command = |c: &[&str]| t.json("POST", "/_kv/_command", json!(c));
        for i in 0..8 {
            let f = format!("redis.register_function('f{i}', function() return 1 end)");
            let code = format!("#!lua name=l{i}\n--{}\n{f}", "c".repeat(t.n(8_000_000)));
            t.redis(&[vec!["FUNCTION".into(), "LOAD".into(), code]]);
        }
        for c in ["FUNCTION DUMP", "FUNCTION LIST WITHCODE", "FUNCTION LIST"] {
            t.redis(&[words(c)]);
            command(&c.split(' ').collect::<Vec<_>>());
            let mut all = vec![words("MULTI")];
            all.extend((0..20).map(|_| words(c)));
            all.push(words("EXEC"));
            t.redis(&all);
        }
        command(&["EVAL", "return 1", "0"]);
        t.redis(&[words("FUNCTION FLUSH")]);
    }),
    ("kv messages for many patterns", |t| {
        let Some(kv) = t.kv else { return };
        // (they read nothing)
        let mut readers = Vec::new();
        for _ in 0..3 {
            let mut c = TcpStream::connect(kv).expect("connect");
            let n = t.n(3_000);
            let mut b = format!("*{}\r\n$10\r\nPSUBSCRIBE\r\n", n + 1);
            for k in 0..n {
                // (all of them different, and all match)
                let bits: String = (0..12).map(|b| if k >> b & 1 == 1 { "*" } else { "**" }).collect();
                let p = format!("c{bits}h{}", "*".repeat(k >> 12));
                b.push_str(&format!("${}\r\n{p}\r\n", p.len()));
            }
            let _ = c.write_all(b.as_bytes());
            readers.push(c);
        }
        std::thread::sleep(Duration::from_millis(100));
        for n in [1_000, 100_000, 10_000_000] {
            let text = "m".repeat(t.n(n));
            for _ in 0..3 {
                t.redis(&[vec!["PUBLISH".into(), "ch".into(), text.clone()]]);
                t.json("POST", "/_kv/_command", json!(["PUBLISH", "ch", text]));
            }
        }
        drop(readers);
    }),
    ("kv errors and digests that scripts make", |t| {
        // (many answer with an error on purpose, so they are judged together)
        for c in ["x", "\\255"] {
            let s = format!("local s = string.rep('{c}', {}) ", t.n(100_000_000));
            for script in [
                "return {err = s}",
                "return {ok = s}",
                "return {{ok = s}, {err = s}, {ok = s}}",
                "return redis.error_reply(s)",
                "return redis.status_reply(s)",
                "error(s)",
                "error({err = s})",
                "redis.call(s)",
                "return redis.pcall(s, s)",
                "return redis.pcall('SET', s)",
                "return redis.sha1hex(s)",
                "for i = 1, 400 do redis.pcall('SET', 'k' .. i, string.rep('y', 1000000)) end return redis.sha1hex(s)",
                "return {map = {a = s}}",
            ] {
                t.redis(&[vec!["EVAL".into(), format!("{s}{script}"), "0".into()]]);
            }
            t.json(
                "POST",
                "/_kv/_command",
                json!(["EVAL", format!("{s}return {{ok = s}}"), "0"]),
            );
            t.redis(&[words("FLUSHALL")]);
        }
        let name = "n".repeat(t.n(100_000_000));
        t.redis(&[vec![name.clone()]]);
        t.redis(&[vec!["CLIENT".into(), name]]);
    }),
    ("kv work that has no end", |t| {
        let s = |a: &[&str]| a.iter().map(|x| x.to_string()).collect::<Vec<String>>();
        let run = |c: &[Vec<String>]| {
            let start = Instant::now();
            // (the last is the one that takes long)
            t.of(&c[c.len() - 1]
                .iter()
                .take(3)
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(" "))
                .redis(c);
            // (all of these have the keys locked; the build of the tests is several times slower than a release)
            assert!(
                start.elapsed() < patience(40),
                "{:?}: {:.200}",
                start.elapsed(),
                c[0].concat()
            );
            t.redis(&[words("FLUSHALL")]);
        };
        let n = t.n(1_000_000);
        let list = format!("{{\"c\":[{}0]}}", "0,1,".repeat(n / 2));
        let many = |what: &str, k: usize| vec![what.to_string(); k];
        let path = "$.c[?(@>9)]";
        run(&[
            s(&["JSON.SET", "d", "$", &list]),
            [s(&["JSON.GET", "d"]), many(path, 90_000)].concat(),
        ]);
        run(&[
            s(&["JSON.SET", "d", "$", &list]),
            [s(&["JSON.MGET"]), many("d", 90_000), s(&[path])].concat(),
        ]);
        run(&[s(&["JSON.SET", "d", "$", &list]), s(&["JSON.DEL", "d", "$.c[?(@==1)]"])]);
        let same = format!("$[{}'c']", "'c',".repeat(100_000));
        for c in [
            "JSON.ARRPOP d P 0",
            "JSON.ARRTRIM d P 1 -1",
            "JSON.ARRINSERT d P 0 1",
            "JSON.ARRINDEX d P 7",
            "JSON.DEBUG MEMORY d P",
        ] {
            let c = words(c)
                .into_iter()
                .map(|w| if w == "P" { same.clone() } else { w })
                .collect();
            run(&[s(&["JSON.SET", "d", "$", &list]), c]);
        }
        let x = "x".repeat(t.n(5_000_000));
        let two = format!("{{\"a\":\"{x}\",\"b\":\"{x}\",\"c\":[{}0]}}", "0,".repeat(n));
        run(&[
            s(&["JSON.SET", "d", "$", &two]),
            s(&["JSON.GET", "d", "$.c[?($.a==$.b)]"]),
        ]);
        // searches
        let stop: Vec<String> = (0..t.n(500_000).min(1 << 16)).map(|i| format!("w{i}")).collect();
        let text = "a b ".repeat(n / 2);
        run(&[
            [
                s(&["FT.CREATE", "i", "STOPWORDS", &stop.len().to_string()]),
                stop.clone(),
                s(&["SCHEMA", "t", "TEXT"]),
            ]
            .concat(),
            s(&["HSET", "d", "t", &text]),
            s(&["FT.SEARCH", "i", "x"]),
        ]);
        let mut fields = s(&["FT.CREATE", "i", "ON", "JSON", "SCHEMA"]);
        for i in 0..1000 {
            fields.extend(s(&[path, "AS", &format!("f{i}"), "NUMERIC"]));
        }
        run(&[fields, s(&["JSON.SET", "d", "$", &list]), s(&["FT.SEARCH", "i", "*"])]);
        run(&[
            s(&["FT.CREATE", "i", "SCHEMA", "t", "TEXT"]),
            s(&[
                "HSET",
                "d",
                "t",
                &format!("{}z {}", "x ".repeat(n / 2), "y ".repeat(n / 2)),
            ]),
            s(&["FT.SEARCH", "i", &"x y ".repeat(24_000)]),
        ]);
        let docs = t.n(60_000);
        let sets = (0..docs).map(|i| s(&["HSET", &format!("d{i}"), "t", "a,b,c,d", "n", &i.to_string()]));
        let index = [s(&["FT.CREATE", "i", "SCHEMA", "t", "TAG", "n", "NUMERIC", "SORTABLE"])];
        let mut group = s(&["FT.AGGREGATE", "i", "*", "GROUPBY", "0"]);
        for i in 0..50_000 {
            group.extend(s(&["REDUCE", "COUNT_DISTINCT", "1", "@n", "AS", &format!("r{i}")]));
        }
        run(&index
            .iter()
            .cloned()
            .chain(sets.clone())
            .chain([group])
            .collect::<Vec<_>>());
        let names: Vec<String> = (0..100_000).map(|i| format!("q{i}")).collect();
        let ret = [
            s(&["FT.SEARCH", "i", "*", "LIMIT", "0", "1000000", "RETURN", "100000"]),
            names,
        ]
        .concat();
        run(&index.iter().cloned().chain(sets).chain([ret]).collect::<Vec<_>>());
        // a stream of many short entries, some of them in files, and all of them gone at once
        let add = s(&["XADD", "s", "*", "a", "b"]);
        run(&[vec![add; t.n(600_000)], vec![words("XTRIM s MAXLEN 0")]].concat());
    }),
    ("kv others while an index is built", |t| {
        let s = |a: &[&str]| a.iter().map(|x| x.to_string()).collect::<Vec<String>>();
        let mut c = vec![s(&["FT.CREATE", "i", "SCHEMA", "t", "TAG"])];
        c.extend((0..t.n(150_000)).map(|i| s(&["HSET", &format!("d{i}"), "t", "a,b,c,d,e,f,g,h,i,j"])));
        t.redis(&c);
        let done = AtomicBool::new(false);
        let mut asked = 0;
        rdb_common::thread::scope(|sc| {
            sc.spawn(|| {
                let _over = Over(&done);
                let found = t.redis(&[s(&["FT.SEARCH", "i", "@t:{a}", "LIMIT", "0", "1"])]);
                assert!(!found.starts_with('-') || found.starts_with("-OOM "), "{found}");
            });
            while !done.load(Ordering::Acquire) {
                let start = Instant::now();
                t.redis(&[words("SET other 1")]);
                assert!(start.elapsed() < patience(3), "waited {:?}", start.elapsed());
                asked += 1;
                std::thread::sleep(Duration::from_millis(100));
            }
        });
        assert!(asked > 0 || t.part > 1, "the index was there before anybody else asked");
        t.redis(&[words("FLUSHALL")]);
    }),
    ("kv clients that track", |t| {
        let Some(kv) = t.kv else { return };
        // (they read nothing)
        let mut readers = Vec::new();
        for k in 0..200 {
            let mut c = TcpStream::connect(kv).expect("connect");
            let how = match k % 4 {
                0 => "CLIENT TRACKING ON".to_string(),
                1 => format!("CLIENT TRACKING ON BCAST PREFIX {}", "k".repeat(k / 4 + 1)),
                _ => "CLIENT TRACKING ON BCAST".to_string(),
            };
            let _ = c.write_all(format!("HELLO 3\r\n{how}\r\nGET kk\r\n").as_bytes());
            readers.push(c);
        }
        std::thread::sleep(Duration::from_millis(100));
        for n in [100, 4_000_000, 30_000_000] {
            let key = "k".repeat(t.n(n));
            for _ in 0..4 {
                t.redis(&[
                    vec!["SET".into(), key.clone(), "v".into()],
                    vec!["GET".into(), key.clone()],
                    vec!["DEL".into(), key.clone()],
                ]);
            }
        }
        // (many keys, which one that tracks reads)
        let keys: Vec<String> = (0..t.n(300_000)).map(|k| format!("kk{k}")).collect();
        let with = |c: &str| words(c).into_iter().chain(keys.iter().cloned()).collect::<Vec<_>>();
        t.redis(&[
            words("HELLO 3"),
            words("CLIENT TRACKING ON"),
            with("MGET"),
            with("MGET"),
            with("DEL"),
        ]);
        let pairs = keys.iter().flat_map(|k| [k.clone(), "v".into()]);
        t.redis(&[words("MSET").into_iter().chain(pairs).collect()]);
        t.redis(&[
            words("HELLO 3"),
            words("CLIENT TRACKING ON"),
            with("MGET"),
            words("FLUSHALL"),
        ]);
        drop(readers);
    }),
    ("kv channels of one client", |t| {
        for c in ["SUBSCRIBE", "PSUBSCRIBE"] {
            // (PSUBSCRIBE looks through those there are)
            let (n, times) = if c == "SUBSCRIBE" { (300_000, 6) } else { (3_000, 6) };
            let mut all = Vec::new();
            for k in 0..times {
                let names = (0..t.n(n)).map(|i| format!("a{k}-{i}"));
                all.push(std::iter::once(c.to_string()).chain(names).collect::<Vec<_>>());
            }
            all.push(vec![
                format!("{}{c}", if c == "SUBSCRIBE" { "UN" } else { "" }).replace("PSUB", "PUNSUB")
            ]);
            t.redis(&all);
            t.redis(&[vec![c.into(), "n".repeat(t.n(100_000_000))]]);
        }
    }),
    ("kv keys of a snapshot restored", |t| {
        let (r, _) = repository(t);
        let long = "v".repeat(t.n(10_000_000));
        let sets: Vec<Vec<String>> = (0..12)
            .map(|k| vec!["SET".into(), format!("k{k}"), long.clone()])
            .collect();
        t.redis(&sets);
        let i = json!({"indices": "none*", "include_global_state": true});
        t.json("PUT", &format!("{r}/s?wait_for_completion=true"), i.clone());
        t.redis(&[words("FLUSHALL")]);
        for _ in 0..2 {
            t.json("POST", &format!("{r}/s/_restore?wait_for_completion=true"), i.clone());
        }
        t.redis(&[words("DBSIZE"), words("FLUSHALL")]);
        t.send("DELETE", &format!("{r}/s"), "");
    }),
    ("many indices under one large policy", |t| {
        let i = t.ix();
        t.json(
            "PUT",
            "/_cluster/settings",
            json!({"persistent": {"indices.lifecycle.poll_interval": "1s"}}),
        );
        for k in 0..2 {
            let include = map(t.n(1_000_000) / 60 + 1, |f| (format!("a{f}"), json!("v".repeat(40))));
            let phase = json!({"min_age": "0ms", "actions": {"allocate": {"exclude": include}, "readonly": {}}});
            let policy = json!({"policy": {"phases": {"warm": phase.clone(), "cold": phase}}});
            t.json("PUT", &format!("/_ilm/policy/{i}-{k}"), policy);
        }
        for x in 0..60 {
            let with = json!({"settings": {"index.lifecycle.name": format!("{i}-{}", x % 2), "number_of_replicas": 0}});
            t.json("PUT", &format!("/{i}-{x}"), with);
        }
        // (where an index is; none before its policy has begun to run)
        let place = |x: usize| -> Option<Value> {
            let at: Value = serde_json::from_str(&t.whole("GET", &format!("/{i}-{x}/_ilm/explain"))).ok()?;
            let at = &at["indices"][format!("{i}-{x}")];
            let step = json!({"phase": at["phase"], "action": at["action"], "name": at["step"]});
            (at["phase"].is_string() && at["phase"] != "new").then_some(step)
        };
        let start = Instant::now();
        // (one index after the other, by their names: in a cluster each takes seconds)
        while (0..2).any(|x| place(x).is_none()) {
            assert!(start.elapsed() < patience(60), "the policies do not run");
            std::thread::sleep(Duration::from_millis(500));
        }
        eprintln!(
            "TOOK {i}: {:?}, of 60 indices {} have begun",
            start.elapsed(),
            (0..60).filter(|x| place(*x).is_some()).count()
        );
        t.send("GET", &format!("/{i}-1/_ilm/explain"), "");
        t.send("GET", &format!("/{i}-*/_ilm/explain"), "");
        for x in 0..2 {
            // (where it is now: the policies run meanwhile)
            let next = json!({"phase": "warm", "action": "allocate", "name": "allocate"});
            let to = json!({"current_step": place(x), "next_step": next});
            t.json("POST", &format!("/_ilm/move/{i}-{x}"), to);
            t.send("POST", &format!("/{i}-{x}/_ilm/retry"), "");
        }
        t.send("POST", &format!("/{i}-*/_ilm/remove"), "");
        t.wipe(&format!("{i}-"));
        for k in 0..2 {
            t.send("DELETE", &format!("/_ilm/policy/{i}-{k}"), "");
        }
    }),
    ("many indices with a large _meta", |t| {
        let i = t.ix();
        for x in 0..60 {
            let meta = json!({"mappings": {"_meta": {"m": "m".repeat(t.n(2_000_000))}}});
            t.json("PUT", &format!("/{i}-{x}"), meta);
        }
        t.send("GET", &format!("/{i}-*/_mapping"), "");
        t.wipe(&format!("{i}-"));
    }),
    ("what is asked about fields and terms", |t| {
        let i = t.ix();
        let long = "f".repeat(t.n(20_000));
        let fields = map(800, |f| (format!("{long}{f}"), json!({"type": "keyword"})));
        t.json("PUT", &format!("/{i}"), json!({"mappings": {"properties": fields}}));
        t.json("PUT", &format!("/{i}-t"), json!({"mappings": {"properties": {"t": {"type": "text", "term_vector": "with_positions_offsets"}, "k": {"type": "keyword"}}}}));
        let text: String = (0..t.n(300_000)).map(|w| format!("w{w} ")).collect();
        t.json(
            "PUT",
            &format!("/{i}-t/_doc/1?refresh=true"),
            json!({"t": text, "k": "k"}),
        );
        let names = many(&i, t.n(200_000));
        for x in [format!("/{i}/_field_caps?fields=*"), format!("/{i}/_mapping/field/*")] {
            t.send("GET", &x, "");
        }
        for n in [4_000, 20_000] {
            let fields: Vec<String> = (0..t.n(n)).map(|f| format!("*f*{f}*")).collect();
            t.json("POST", &format!("/{i}/_field_caps"), json!({ "fields": fields }));
        }
        t.json(
            "POST",
            &format!("/{i}*/_field_caps?fields=*"),
            json!({"index_filter": {"terms": {"k": vec!["x"; t.n(60_000)]}}}),
        );
        let bool = json!({"query": {"bool": {"should": (0..t.n(100_000)).map(|w| json!({"term": {"t": format!("w{w}")}})).collect::<Vec<_>>()}}});
        t.json("POST", &format!("/{i}-t/_explain/1"), bool.clone());
        t.json("POST", &format!("/{i}-t/_validate/query?explain=true"), bool);
        t.json(
            "POST",
            &format!("/{i}-t/_explain/1"),
            json!({"query": {"match": {"t": text}}}),
        );
        t.send(
            "GET",
            &format!("/{i}-t/_termvectors/1?fields=t&term_statistics=true"),
            "",
        );
        t.json(
            "POST",
            &format!("/{i}-t/_termvectors"),
            json!({"doc": {"t": text}, "fields": ["t"]}),
        );
        t.json(
            "POST",
            &format!("/{i}-t/_terms_enum"),
            json!({"field": "k", "string": "k".repeat(t.n(10_000_000))}),
        );
        t.json(
            "POST",
            &format!("/{i}-t/_terms_enum"),
            json!({"field": "k", "size": 10_000, "index_filter": {"terms": {"k": [names]}}}),
        );
        let template =
            json!({"index_patterns": [format!("{i}-sim*")], "template": {"mappings": {"properties": fields}}});
        t.json("PUT", &format!("/_index_template/{i}"), template);
        t.send("POST", &format!("/_index_template/_simulate_index/{i}-sim"), "");
        t.send("DELETE", &format!("/_index_template/{i}"), "");
        t.wipe(&i);
    }),
    ("signed in requests of many names", |t| {
        let i = t.ix();
        for x in 0..20 {
            t.json("PUT", &format!("/{i}-own-{x}/_doc/1?refresh=true"), json!({"n": x}));
        }
        let (own, other) = (many(&format!("{i}-own-1"), t.n(200_000)), many("other*", t.n(200_000)));
        for names in [&own, &other] {
            let ix = json!({ "index": names }).to_string();
            t.send("POST", "/_msearch", &format!("{ix}\n{{}}\n").repeat(3));
            t.json("POST", "/_mget", json!({"docs": [{"_index": names, "_id": "1"}]}));
            t.esql(format!("FROM {names} | LIMIT 1"));
            t.sql(format!("SELECT 1 FROM \"{names}\""));
        }
        let ops: String = (0..t.n(200_000))
            .map(|k| format!("{{\"index\":{{\"_index\":\"{i}-own-{}\"}}}}\n{{\"n\":1}}\n", k % 20))
            .collect();
        t.send("POST", "/_bulk", &ops);
        let actions = vec![json!({"add": {"index": format!("{i}-own-1"), "alias": format!("{i}-a")}}); t.n(50_000)];
        t.json("POST", "/_aliases", json!({ "actions": actions }));
        t.send("GET", "/*/_search?size=1000", "");
        t.wipe(&i);
    }),
    ("kv values of many slots", |t| {
        let long = "v".repeat(t.n(4_000_000));
        for k in 0..20 {
            t.redis(&[vec!["SET".into(), format!("k{k}"), long.clone()]]);
        }
        let mut all = words("MGET");
        all.extend((0..200).map(|k| format!("k{}", k % 20)));
        t.redis(&[all.clone()]);
        // (some at the same time)
        rdb_common::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| t.redis(&[all.clone(), all.clone()]));
            }
        });
        let gets: Vec<_> = (0..200).map(|k| words(&format!("GET k{}", k % 20))).collect();
        t.redis(&gets);
        t.redis(&[words("FLUSHALL")]);
    }),
    ("kv long names of channels", |t| {
        let long = "n".repeat(40_000);
        let n = t.n(20_000);
        for c in ["SUBSCRIBE", "PSUBSCRIBE", "WATCH"] {
            t.redis_each(n, |i| vec![c.to_string(), format!("{{a}}{i}{long}")].into());
        }
        // (and what else waits in a session: commands of a transaction, prefixes)
        t.redis_each(n + 2, |i| match i {
            0 => words("MULTI").into(),
            i if i <= n => vec!["SET".to_string(), format!("{{a}}{i}"), long.clone()].into(),
            _ => words("DISCARD").into(),
        });
        t.redis_each(n + 1, |i| match i {
            0 => words("HELLO 3").into(),
            i => {
                let mut c = words("CLIENT TRACKING ON BCAST PREFIX");
                c.push(format!("{i}-{long}"));
                c.into()
            }
        });
    }),
    ("kv many clients that track the same keys", |t| {
        let Some(kv) = t.kv else { return };
        let n = t.n(300_000);
        for from in (0..n).step_by(20_000) {
            let pairs = (from..n.min(from + 20_000)).flat_map(|k| [format!("k{k:06}"), "v".to_string()]);
            t.redis(&[words("MSET").into_iter().chain(pairs).collect()]);
        }
        let keys: String = (0..n).map(|k| format!("$7\r\nk{k:06}\r\n")).collect();
        let read = format!(
            "HELLO 3\r\nCLIENT TRACKING ON\r\n*{}\r\n$4\r\nMGET\r\n{keys}PING\r\n",
            n + 1
        );
        let mut readers = Vec::new();
        for _ in 0..60 {
            let mut c = TcpStream::connect(kv).expect("connect");
            c.set_read_timeout(Some(patience(60))).unwrap();
            let _ = c.write_all(read.as_bytes());
            // (the answers of all of them; some may be refused)
            to_the_pong(&mut c);
            readers.push(c);
        }
        t.redis(&[words("SET k000001 1"), words("GET k000001")]);
        // (prefixes of one client, and a key for each)
        let mut c = words("CLIENT TRACKING ON BCAST");
        c.extend((0..t.n(100_000)).flat_map(|p| ["PREFIX".to_string(), format!("p{p:06}")]));
        t.redis(&[words("HELLO 3"), c, {
            let pairs = (0..t.n(100_000)).flat_map(|k| [format!("p{k:06}x"), "v".to_string()]);
            words("MSET").into_iter().chain(pairs).collect()
        }]);
        drop(readers);
        t.redis(&[words("FLUSHALL")]);
    }),
    ("kv connections that had many replies", |t| {
        let Some(kv) = t.kv else { return };
        // (each has sent little, has read all, and stays; the second time without reading)
        let burst = "A\n".repeat(32 << 10) + "PING\r\n";
        for reads in [true, false] {
            let open: Vec<TcpStream> = (0..t.n(700))
                .filter_map(|_| {
                    let mut c = TcpStream::connect(kv).ok()?;
                    c.set_read_timeout(Some(patience(20))).unwrap();
                    c.set_write_timeout(Some(Duration::from_millis(50))).unwrap();
                    // (one that could not send all of it has no answer to the last)
                    let sent = c.write_all(burst.as_bytes()).is_ok();
                    if reads && sent {
                        to_the_pong(&mut c);
                    }
                    Some(c)
                })
                .collect();
            println!("  1/{}: {} connections", t.part, open.len());
            t.redis(&[words("PING")]);
        }
    }),
    ("kv many clients that do not read", |t| {
        let Some(kv) = t.kv else { return };
        let long = "m".repeat(20_000);
        let mut open = Vec::new();
        for c in 0..t.n(700) {
            let mut s = TcpStream::connect(kv).expect("connect");
            let _ = write!(s, "SUBSCRIBE c{c}\r\n");
            open.push(s);
        }
        for _ in 0..20 {
            // (a megabyte for each at a time)
            t.redis_each(open.len() * 10, |i| {
                vec!["PUBLISH".to_string(), format!("c{}", i / 10), long.clone()].into()
            });
        }
        drop(open);
        // (one write that tells each of something else)
        let mut open = Vec::new();
        let n = t.n(1_300);
        for c in 1..=n {
            let mut s = TcpStream::connect(kv).expect("connect");
            let _ = write!(s, "HELLO 3\r\nCLIENT TRACKING ON BCAST PREFIX {}\r\n", "a".repeat(c));
            open.push(s);
        }
        for _ in 0..4 {
            let pairs = (1..=n).flat_map(|k| [format!("{}b", "a".repeat(k)), "v".to_string()]);
            t.redis(&[words("MSET").into_iter().chain(pairs).collect()]);
        }
        drop(open);
        t.redis(&[words("FLUSHALL")]);
    }),
    ("kv prefixes and keys that begin alike", |t| {
        let mut c = words("CLIENT TRACKING ON BCAST");
        c.extend((0..t.n(2_000)).flat_map(|p| ["PREFIX".to_string(), format!("{}a", "b".repeat(p))]));
        let long = "b".repeat(2_000);
        let pairs = (0..t.n(5_000)).flat_map(|k| [format!("{long}{k}"), "v".to_string()]);
        let set: Vec<String> = words("MSET").into_iter().chain(pairs).collect();
        t.redis(&[words("HELLO 3"), c, set.clone(), set]);
        t.redis(&[words("FLUSHALL")]);
    }),
    ("kv transactions of very many commands", |t| {
        if t.kv.is_none() {
            return;
        }
        let n = t.n(1_500_000);
        let ping: Vec<String> = words("PING");
        let run = || {
            t.redis_each(n + 2, |i| match i {
                0 => words("MULTI").into(),
                i if i <= n => std::borrow::Cow::Borrowed(&ping[..]),
                _ => words("EXEC").into(),
            });
        };
        run();
        rdb_common::thread::scope(|s| {
            s.spawn(run);
            run();
        });
    }),
    ("kv service commands after a write in a transaction", |t| {
        let Some(kv) = t.kv else { return };
        // (channels with long names, which each of these copies)
        let mut c = TcpStream::connect(kv).expect("connect");
        c.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut confirmed = c.try_clone().expect("the same connection");
        rdb_common::thread::spawn(move || std::io::copy(&mut confirmed, &mut std::io::sink()));
        let channel = |i: usize| format!("{i:06}{}", "c".repeat(10_000));
        for i in 0..t.n(1_000) {
            let name = channel(i);
            let _ = write!(c, "*2\r\n$9\r\nSUBSCRIBE\r\n${}\r\n{name}\r\n", name.len());
        }
        let last = vec!["PUBSUB".to_string(), "NUMSUB".into(), channel(t.n(1_000) - 1)];
        let start = Instant::now();
        while !t.redis(std::slice::from_ref(&last)).contains(":1\r\n") {
            assert!(start.elapsed() < patience(30), "the channels are not there");
            std::thread::sleep(Duration::from_millis(50));
        }
        for (service, times) in [("COMMAND", 5_000), ("PUBSUB CHANNELS", 100), ("CLIENT LIST", 5_000)] {
            let many = format!("{service}\r\n").repeat(t.n(times));
            let all = format!("MULTI\r\nSET a 1\r\n{many}EXEC\r\n");
            // (nobody reads the replies, which are all there at once)
            let open: Vec<TcpStream> = (0..8)
                .map(|_| {
                    let mut c = TcpStream::connect(kv).expect("connect");
                    c.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
                    let _ = c.write_all(all.as_bytes());
                    c
                })
                .collect();
            t.redis(&[words("PING")]);
            std::thread::sleep(Duration::from_secs(2));
            t.redis(&[words("PING")]);
            drop(open);
        }
        drop(c);
    }),
    ("scripted metrics of many statements", |t| {
        t.few();
        let long = "state.x=1;".repeat(t.n(6_500));
        for from in [0, 100, 200] {
            let aggs = map(48, |i| {
                let combine = format!("{long}return {}", from + i);
                (
                    format!("m{i}"),
                    json!({"scripted_metric": {"init_script": "state.x = 1", "map_script": "state.x = 1", "combine_script": combine, "reduce_script": "return 1"}}),
                )
            });
            t.json("POST", "/few/_search", json!({"size": 0, "aggs": aggs}));
        }
        // (nothing of them is left that stands in the way)
        t.ok("POST", "/few/_search", json!({"query": {"match_all": {}}}));
    }),
    ("patterns that go back and forth", |t| {
        let i = t.ix();
        // (names of aliases, and patterns that take a step for each of their letters at each letter)
        let add = |k: usize| json!({"add": {"index": i, "alias": format!("{}{k}", "a".repeat(100))}});
        t.ok("PUT", &format!("/{i}"), json!({}));
        t.json(
            "POST",
            "/_aliases",
            json!({"actions": (0..t.n(20_000)).map(add).collect::<Vec<_>>()}),
        );
        for (n, pattern) in [(1_000_000, "*b".to_string()), (30_000, format!("*{}b", "a".repeat(50)))] {
            let names: Vec<String> = (0..t.n(n)).map(|_| pattern.clone()).collect();
            t.json(
                "POST",
                "/_aliases",
                json!({"actions": [{"remove": {"index": i, "aliases": names, "must_exist": false}}]}),
            );
        }
        let fields = map(900, |f| {
            (format!("{}{f}", "a".repeat(t.n(5_000))), json!({"type": "keyword"}))
        });
        t.json("PUT", &format!("/{i}-f"), json!({"mappings": {"properties": fields}}));
        let patterns: Vec<String> = (0..t.n(4_000)).map(|p| format!("*{}b{p}", "a".repeat(1_000))).collect();
        t.json("POST", &format!("/{i}-f/_field_caps"), json!({ "fields": patterns }));
        t.wipe(&i);
    }),
    ("sets of synonyms in many indices", |t| {
        let id = t.ix();
        let rules: Vec<_> = (0..t.n(100_000))
            .map(|r| json!({"id": r.to_string(), "synonyms": format!("a{r}, b{r}, {}", "c".repeat(200))}))
            .collect();
        t.json("PUT", &format!("/_synonyms/{id}"), json!({ "synonyms_set": rules }));
        let syn = json!({"type": "synonym_graph", "synonyms_set": vec![&id; 20], "updateable": true});
        let analysis = json!({"filter": {"s": syn}, "analyzer": {"a": {"tokenizer": "standard", "filter": ["s"]}}});
        let text = json!({"type": "text", "analyzer": "standard", "search_analyzer": "a"});
        let body = json!({"settings": {"analysis": analysis}, "mappings": {"properties": {"t": text}}});
        for i in 0..5 {
            t.json("PUT", &format!("/{id}-{i}"), body.clone());
        }
        t.json("PUT", &format!("/_synonyms/{id}/0"), json!({"synonyms": "x, y"}));
        t.send("GET", &format!("/_synonyms/{id}?size=10000"), "");
        t.wipe(&id);
        t.send("DELETE", &format!("/_synonyms/{id}"), "");
    }),
    ("many searches that are rated", |t| {
        t.few();
        let ratings: Vec<_> = (0..t.n(200_000))
            .map(|d| json!({"_index": "few", "_id": d.to_string(), "rating": 1}))
            .collect();
        let one = |i: usize| json!({"id": i.to_string(), "request": {"query": {"match_all": {}}}, "ratings": ratings});
        let metric = json!({"dcg": {"k": 10_000, "normalize": true}});
        let requests: Vec<_> = (0..2).map(one).collect();
        t.json(
            "POST",
            "/few/_rank_eval",
            json!({"requests": requests, "metric": metric}),
        );
        let few = |i: usize| json!({"id": i.to_string(), "request": {"size": 10_000}, "ratings": []});
        let requests: Vec<_> = (0..t.n(20_000)).map(few).collect();
        t.json(
            "POST",
            "/few/_rank_eval",
            json!({"requests": requests, "metric": metric}),
        );
    }),
    ("tiles of large shapes", |t| {
        let id = t.ix();
        t.ok(
            "PUT",
            &format!("/{id}"),
            json!({"mappings": {"properties": {"g": {"type": "geo_shape"}}}}),
        );
        let line: Vec<_> = (0..t.n(100_000))
            .map(|i| json!([i as f64 / 1000.0, (i % 2) as f64 * 50.0]))
            .collect();
        for i in 0..8 {
            let shape = json!({"g": {"type": "LineString", "coordinates": line}});
            t.json("PUT", &format!("/{id}/_doc/{i}?refresh=true"), shape);
        }
        let all = json!({"extent": 1_000_000, "with_labels": true, "grid_agg": "geohex", "fields": ["*"]});
        t.json("POST", &format!("/{id}/_mvt/g/0/0/0"), all);
        t.wipe(&id);
    }),
    ("rules in many searches of one request", |t| {
        let id = t.ix();
        let values = vec!["b".repeat(1_000); t.n(900)];
        let rule = json!({"rule_id": "1", "type": "pinned", "criteria": [{"type": "fuzzy", "metadata": "q", "values": values}], "actions": {"ids": ["1"]}});
        t.json("PUT", &format!("/_query_rules/{id}"), json!({ "rules": [rule] }));
        let mapping = json!({"mappings": {"properties": {"j": {"type": "join", "relations": {"p": "c"}}}}});
        t.ok("PUT", &format!("/{id}"), mapping);
        t.ok(
            "PUT",
            &format!("/{id}/_doc/1?routing=1&refresh=true"),
            json!({"j": {"name": "c", "parent": "0"}}),
        );
        let rule = json!({"rule": {"organic": {"match_all": {}}, "ruleset_ids": [id], "match_criteria": {"q": "a".repeat(1_000)}}});
        let child = json!({"has_child": {"type": "c", "query": rule}});
        t.json(
            "POST",
            &format!("/{id}/_search"),
            json!({"query": {"bool": {"should": vec![child; t.n(800)]}}}),
        );
        let one = format!("{{\"index\":\"{id}\"}}\n{}\n", json!({ "query": rule }));
        t.send("POST", "/_msearch", &one.repeat(t.n(800)));
        t.send("DELETE", &format!("/_query_rules/{id}"), "");
        t.wipe(&id);
    }),
    // (each is a vector for every two bytes of it, and all are read at the moment the pause ends)
    ("kv lines of short words after a pause", |t| {
        let Some(kv) = t.kv else { return };
        let line = format!("MGET{}\r\n", " a".repeat(30_000));
        let mut open: Vec<TcpStream> = (0..t.n(2_500)).filter_map(|_| TcpStream::connect(kv).ok()).collect();
        t.redis(&[words("CLIENT PAUSE 4000")]);
        // (one that did not get in sends nothing)
        let (mut held, all) = (0, line.len() * t.n(2_500));
        for c in open.iter_mut() {
            c.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
            held += c.write_all(line.as_bytes()).map_or(0, |()| line.len());
        }
        t.held("LINES", held, all);
        t.comes_in(kv, "PING\r\n", "+PONG");
        std::thread::sleep(Duration::from_secs(5));
        drop(open);
        std::thread::sleep(Duration::from_secs(1));
        assert!(
            t.redis(&[words("SET small 1")]).starts_with("+OK"),
            "their memory is not given back"
        );
    }),
    ("kv commands that wait", |t| {
        let Some(kv) = t.kv else { return };
        let long = "k".repeat(60_000);
        let small: String = format!("*2301\r\n$4\r\nMGET\r\n{}", "$1\r\na\r\n".repeat(2_300));
        t.redis(&[
            words(&format!("SET v {long}")),
            words("FT.CREATE waits SCHEMA t TAG"),
            words("CLIENT PAUSE 0"),
        ]);
        for kind in 0..8 {
            let start = Instant::now();
            let mut open: Vec<TcpStream> = (0..t.n(2_500))
                .filter_map(|_| {
                    let c = TcpStream::connect(kv).ok()?;
                    c.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
                    Some(c)
                })
                .collect();
            // (what the others wait for; it ends by itself)
            let mut first = TcpStream::connect(kv).expect("connect");
            let _ = match kind {
                6 => first.write_all(b"CLIENT PAUSE 4000\r\n"),
                7 => {
                    let script = "local t = redis.call('TIME')[1] while redis.call('TIME')[1] - t < 4 do end return 1";
                    write!(
                        first,
                        "*3\r\n$4\r\nEVAL\r\n${}\r\n{script}\r\n$1\r\n0\r\n",
                        script.len()
                    )
                }
                _ => Ok(()),
            };
            std::thread::sleep(Duration::from_millis(100));
            // (all of them first, while there is memory for as many)
            if kind == 4 {
                for c in open.iter_mut() {
                    let _ = c.write_all("PING\r\n".repeat(2_731).as_bytes());
                }
                std::thread::sleep(Duration::from_millis(500));
            }
            // (one that did not get in sends nothing)
            let (mut held, mut all) = (0, 0);
            for (i, c) in open.iter_mut().enumerate() {
                let text = match kind {
                    // arguments that are here, of a command that is not
                    0 => format!("*9\r\n$4\r\nMSET\r\n{}", format!("$60000\r\n{long}\r\n").repeat(5)),
                    // keys that do not come
                    1 => format!("*3\r\n$5\r\nBLPOP\r\n$60006\r\n{i:06}{long}\r\n$1\r\n0\r\n"),
                    // replies that are not read
                    2 => "GET v\r\n".repeat(200),
                    // what a replica does not say
                    3 => format!("RYNTAR.SYNC x 0\r\n*2\r\n$10\r\nRYNTAR.ACK\r\n$536870912\r\n{long}{long}"),
                    // replicas that do not come, and what stands behind that
                    4 => format!("WAIT 1 0\r\n*2\r\n$4\r\nECHO\r\n$66000\r\n{long}"),
                    // a key, after replies that take a buffer
                    5 => "GET v\r\nGET v\r\nBLPOP nokey 0\r\n".to_string(),
                    // the end of a pause, of a script
                    _ => format!("{small}{small}"),
                };
                all = text.len() * t.n(2_500);
                held += c.write_all(text.as_bytes()).map_or(0, |()| text.len());
            }
            t.held(&format!("WAITS{kind}"), held, all);
            println!("  sent after {} ms", start.elapsed().as_millis());
            t.comes_in(kv, "PING\r\n", "+PONG");
            println!("  in after {} ms", start.elapsed().as_millis());
            drop((open, first));
            std::thread::sleep(Duration::from_secs(if kind > 5 { 5 } else { 1 }));
            assert!(
                t.redis(&[words("SET small 1")]).starts_with("+OK"),
                "their memory is not given back"
            );
        }
        // (one that sends without end what it calls an acknowledgement)
        let mut c = TcpStream::connect(kv).expect("connect");
        c.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
        let _ = c.write_all(b"RYNTAR.SYNC x 0\r\n*2\r\n$10\r\nRYNTAR.ACK\r\n$536870912\r\n");
        for _ in 0..t.n(8_000) {
            if c.write_all(long.as_bytes()).is_err() {
                break;
            }
        }
        t.redis(&[words("PING")]);
    }),
    ("requests that wait", |t| {
        let i = t.ix();
        t.ok("PUT", &format!("/{i}"), json!({"settings": {"number_of_replicas": 2}}));
        t.ok(
            "PUT",
            &format!("/{i}/_doc/1?refresh=true"),
            json!({"t": "x".repeat(1_000_000)}),
        );
        let auth = if signs_in() { BASIC } else { "" };
        let (body, line) = ("b".repeat(262_142), format!("X-a: {}\r\n", "h".repeat(15_000)));
        for kind in 0..5 {
            let mut open: Vec<TcpStream> = (0..t.n(2_500))
                .filter_map(|_| {
                    let c = TcpStream::connect(t.http).ok()?;
                    c.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
                    Some(c)
                })
                .collect();
            // (one that did not get in sends nothing)
            let (mut held, mut all) = (0, 0);
            for c in open.iter_mut() {
                let head = "Host: x\r\nContent-Type: application/json\r\n";
                let text = match kind {
                    // the last byte of a body, of the headers
                    0 => format!("POST /_bulk HTTP/1.1\r\n{head}{auth}Content-Length: 262143\r\n\r\n{body}"),
                    1 => format!("GET / HTTP/1.1\r\n{head}{}", line.repeat(4)),
                    // a cluster that gets no better
                    2 => format!(
                        "GET /_cluster/health?wait_for_status=green&timeout=60s HTTP/1.1\r\n{head}{auth}{}\r\n",
                        line.repeat(3)
                    ),
                    // the room of bodies: the last byte does not come, and each has more than what is not counted
                    4 => format!(
                        "POST /_bulk HTTP/1.1\r\n{head}{auth}Content-Length: 400000\r\n\r\n{body}{}",
                        &body[..100_000]
                    ),
                    // an answer that is not read
                    _ => format!("GET /{i}/_doc/1 HTTP/1.1\r\n{head}{auth}\r\n").repeat(20),
                };
                all = text.len() * t.n(2_500);
                held += c.write_all(text.as_bytes()).map_or(0, |()| text.len());
            }
            t.held(&format!("REQUESTS{kind}"), held, all);
            let live = format!("GET /_health/live HTTP/1.1\r\n{auth}\r\n");
            t.comes_in(t.http, &live, "HTTP/1.1 200");
            drop(open);
            std::thread::sleep(Duration::from_secs(1));
            t.ok("PUT", &format!("/{i}/_doc/2"), json!({"a": 1}));
        }
        t.wipe(&i);
    }),
    ("names of many patterns", |t| {
        let i = t.ix();
        for k in 0..20 {
            t.ok(
                "PUT",
                &format!("/{i}-{k}"),
                json!({"settings": {"number_of_shards": 1, "number_of_replicas": 0}}),
            );
        }
        let add = |k: usize| json!({"add": {"index": format!("{i}-1"), "alias": format!("{}{k}", "a".repeat(100))}});
        t.json(
            "POST",
            "/_aliases",
            json!({"actions": (0..t.n(20_000)).map(add).collect::<Vec<_>>()}),
        );
        let start = Instant::now();
        let hard = format!("*{}b", "a".repeat(50));
        let names = |n: usize, p: &str| vec![p.to_string(); t.n(n)];
        // (the same names again and again, each for all indices)
        let all = json!({"add": {"indices": names(100_000, &format!("{i}*")), "aliases": names(100_000, "one")}});
        t.json("POST", "/_aliases", json!({ "actions": [all] }));
        let gone = json!({"remove": {"indices": names(100_000, &format!("{i}*")), "aliases": names(100_000, "*x"), "must_exist": false}});
        t.json("POST", "/_aliases", json!({ "actions": [gone] }));
        let line = json!({"index": names(9_000, &hard), "ignore_unavailable": true});
        t.send("POST", "/_msearch", &format!("{line}\n{{\"size\":0}}\n").repeat(5));
        t.json("POST", "/_field_caps", json!({"fields": names(1_000, &hard)}));
        let many = many(&hard, t.n(280));
        t.send("GET", &format!("/{many}/_mapping/field/{}", "*a,".repeat(300)), "");
        t.send("GET", &format!("/_alias/{many}"), "");
        t.send("GET", &format!("/{many}/_count"), "");
        assert!(start.elapsed() < patience(120), "{:?}", start.elapsed());
        t.wipe(&format!("{i}-"));
    }),
    ("kv replies of what a client has set", |t| {
        let Some(kv) = t.kv else { return };
        let long = "p".repeat(t.n(2_000_000));
        let mut open: Vec<TcpStream> = (0..4).map(|_| TcpStream::connect(kv).expect("connect")).collect();
        let (mut held, mut all) = (0, 0);
        for c in &mut open {
            c.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
            let _ = c.write_all(b"HELLO 3\r\n");
            for i in 0..64 {
                let p = format!("{i:02}{long}");
                all += p.len();
                let r = write!(
                    c,
                    "*6\r\n$6\r\nCLIENT\r\n$8\r\nTRACKING\r\n$2\r\nON\r\n$5\r\nBCAST\r\n$6\r\nPREFIX\r\n${}\r\n{p}\r\n",
                    p.len()
                );
                held += r.map_or(0, |()| p.len());
            }
        }
        for c in &mut open {
            let _ = c.write_all(b"CLIENT TRACKINGINFO\r\nCLIENT GETNAME\r\nCLIENT TRACKINGINFO\r\n");
        }
        t.held("TRACKINGINFO", held, all);
        std::thread::sleep(Duration::from_secs(2));
        t.comes_in(kv, "PING\r\n", "+PONG");
        drop(open);
        std::thread::sleep(Duration::from_secs(1));
        assert!(t.redis(&[words("SET small 1")]).starts_with("+OK"));
    }),
    ("kv a search while others write", |t| {
        let s = |a: &[&str]| a.iter().map(|x| x.to_string()).collect::<Vec<String>>();
        t.redis(&[s(&["FT.CREATE", "w", "SCHEMA", "t", "TAG"])]);
        let over = AtomicBool::new(false);
        rdb_common::thread::scope(|sc| {
            let _over = Over(&over);
            for k in 0..2 {
                let over = &over;
                sc.spawn(move || {
                    while !over.load(Ordering::Relaxed) {
                        let many = (0..500).map(|i| words(&format!("HSET w{k}-{i} t a,b n {i}")));
                        t.redis(&many.collect::<Vec<_>>());
                    }
                });
            }
            std::thread::sleep(Duration::from_millis(500));
            let start = Instant::now();
            for _ in 0..20 {
                t.redis(&[s(&["FT.SEARCH", "w", "@t:{a}", "LIMIT", "0", "1"])]);
            }
            over.store(true, Ordering::Relaxed);
            assert!(start.elapsed() < patience(60), "{:?}", start.elapsed());
        });
        t.redis(&[s(&["FT.DROPINDEX", "w", "DD"])]);
    }),
    ("kv messages of a script", |t| {
        let Some(kv) = t.kv else { return };
        let mut c = TcpStream::connect(kv).expect("connect");
        c.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
        let patterns: String = (0..60).map(|i| format!(" {}*", "*".repeat(i))).collect();
        let _ = c.write_all(format!("PSUBSCRIBE{patterns}\r\n").as_bytes());
        t.redis(&[vec!["SET".into(), "big".into(), "b".repeat(t.n(8_000_000))]]);
        let script =
            "local v = redis.call('GET', KEYS[1]) redis.call('SET', KEYS[1], v) return redis.call('PUBLISH', 'c', v)";
        let eval: Vec<String> = ["EVAL", script, "1", "big"].map(String::from).into();
        t.redis(std::slice::from_ref(&eval));
        t.redis(&[words("MULTI"), words("SET a 1"), eval.clone(), eval, words("EXEC")]);
        drop(c);
        t.redis(&[words("DEL big")]);
    }),
    ("rules without values", |t| {
        t.few();
        let id = t.ix();
        // (as text: the trees of it would take the memory of the server, which is in this process)
        let of = many("{\"type\":\"lt\",\"metadata\":\"q\",\"values\":[0]}", t.n(5_000));
        let rule = |r: usize| {
            format!("{{\"rule_id\":\"{r}\",\"type\":\"pinned\",\"criteria\":[{of}],\"actions\":{{\"ids\":[\"1\"]}}}}")
        };
        let rules: Vec<String> = (0..100).map(rule).collect();
        t.send(
            "PUT",
            &format!("/_query_rules/{id}"),
            &format!("{{\"rules\":[{}]}}", rules.join(",")),
        );
        t.json(
            "PUT",
            &format!("/_query_rules/{id}"),
            json!({"rules": (0..100).map(|r| json!({"rule_id": format!("{r}"), "type": "pinned",
                "criteria": [{"type": "always"}], "actions": {"ids": (0..t.n(100)).map(|d| d.to_string()).collect::<Vec<_>>()}})).collect::<Vec<_>>()}),
        );
        let ask =
            json!({"rule": {"organic": {"match_all": {}}, "ruleset_ids": [id.clone()], "match_criteria": {"q": 1}}});
        t.json(
            "POST",
            "/few/_search",
            json!({"query": {"bool": {"should": vec![ask; t.n(1_000)]}}}),
        );
        t.send("DELETE", &format!("/_query_rules/{id}"), "");
    }),
    ("templates of many index patterns", |t| {
        let i = t.ix();
        for (name, n, tail) in [
            ("a", 400_000, ""),
            ("b", 400_000, ""),
            ("c", 10_000, "*x"),
            ("d", 10_000, "*y"),
        ] {
            let list: Vec<String> = (0..t.n(n)).map(|k| format!("{i}{name}{k:06}{tail}")).collect();
            let list = match tail {
                "" => list,
                _ => list.iter().map(|p| format!("*{}", p.repeat(10))).collect(),
            };
            t.json(
                "PUT",
                &format!("/_index_template/{i}{name}"),
                json!({"index_patterns": list, "priority": 7_000 + t.part}),
            );
        }
        t.ok("PUT", &format!("/{i}"), json!({}));
        t.send("DELETE", &format!("/_index_template/{i}*"), "");
    }),
    ("rules of long values", |t| {
        t.few();
        let values = vec!["b".repeat(1_000); t.n(4_000)];
        let id = t.ix();
        let rule = json!({"rule_id": "1", "type": "pinned", "criteria": [{"type": "fuzzy", "metadata": "q", "values": values}], "actions": {"ids": ["1"]}});
        t.json("PUT", &format!("/_query_rules/{id}"), json!({ "rules": [rule] }));
        let given = json!({"q": "a".repeat(1_000)});
        t.json(
            "POST",
            &format!("/_query_rules/{id}/_test"),
            json!({ "match_criteria": given }),
        );
        let ask = json!({"rule": {"organic": {"match_all": {}}, "ruleset_ids": vec![id.clone(); 10], "match_criteria": given}});
        t.json(
            "POST",
            "/few/_search",
            json!({"query": {"bool": {"should": vec![ask; t.n(1_000)]}}}),
        );
        t.send("DELETE", &format!("/_query_rules/{id}"), "");
    }),
    ("kv commands that do not end", |t| {
        let Some(kv) = t.kv else { return };
        let mut open = Vec::new();
        let part = format!(
            "*3\r\n$3\r\nSET\r\n$2\r\nkk\r\n$90000000\r\n{}",
            "v".repeat(t.n(8_000_000))
        );
        let mut held = 0;
        for _ in 0..80 {
            let mut c = TcpStream::connect(kv).expect("connect");
            c.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
            held += c.write_all(part.as_bytes()).map_or(0, |()| part.len());
            open.push(c);
        }
        t.held("SETS", held, if t.part > 8 { 80 * part.len() } else { 1 });
        t.redis(&[words("PING")]);
        drop(open);
        std::thread::sleep(Duration::from_millis(300));
        assert!(
            t.redis(&[words("SET small 1")]).starts_with("+OK"),
            "their memory is not given back"
        );
    }),
    ("kv a small write after refused ones", |t| {
        for _ in 0..4 {
            t.redis(&[words("SETRANGE big 500000000 x")]);
        }
        t.redis(&[words("DEL big")]);
        assert!(
            t.redis(&[words("SET small 1")]).starts_with("+OK"),
            "a small write is refused"
        );
    }),
    ("kv an index that is changed while it is built", |t| {
        let s = |a: &[&str]| a.iter().map(|x| x.to_string()).collect::<Vec<String>>();
        let n = t.n(100_000);
        let mut c = vec![s(&["FT.CREATE", "i", "SCHEMA", "t", "TAG"])];
        c.extend((0..n).map(|i| s(&["HSET", &format!("d{i}"), "t", "a,b,c", "u", "z"])));
        t.redis(&c);
        rdb_common::thread::scope(|sc| {
            sc.spawn(|| t.redis(&[s(&["FT.SEARCH", "i", "@t:{a}", "LIMIT", "0", "1"])]));
            sc.spawn(|| {
                std::thread::sleep(Duration::from_millis(120));
                t.redis(&[s(&["FT.ALTER", "i", "SCHEMA", "ADD", "u", "TAG"])])
            });
        });
        let found = t.redis(&[s(&["FT.SEARCH", "i", "@u:{z}", "LIMIT", "0", "0"])]);
        // (a cluster answers from the shard of the key; one that has no memory says so)
        if std::env::var(NODES).is_ok_and(|n| n == "0") && !found.starts_with('-') {
            assert!(found.starts_with(&format!("*1\r\n:{n}\r\n")), "{found}");
        }
        // all of them go at the same time
        let mut c: Vec<_> = (0..n).map(|i| words(&format!("PEXPIRE d{i} 1"))).collect();
        c.push(s(&["FT.SEARCH", "i", "@t:{a}", "LIMIT", "0", "0"]));
        t.redis(&c);
        t.redis(&[words("FT.DROPINDEX i"), words("FLUSHALL")]);
    }),
    ("kv one path of a document many times", |t| {
        let s = |a: &[&str]| a.iter().map(|x| x.to_string()).collect::<Vec<String>>();
        let same = format!("$[{}'c']", "'c',".repeat(t.n(100_000)));
        let list = format!("{{\"c\":[{}0]}}", "0,".repeat(t.n(200_000)));
        t.redis(&[
            s(&["JSON.SET", "d", "$", &list]),
            s(&["JSON.ARRINSERT", "d", &same, "0", "1", "2"]),
        ]);
        // (a change is made and kept, or it is refused and not made)
        let patch = format!(
            "{{{}\"z\":1}}",
            (0..t.n(100_000)).map(|k| format!("\"a{k}\":{k},")).collect::<String>()
        );
        let all = format!("$..[{}'c']", "'c',".repeat(t.n(50_000)));
        // (how many members the document and what is in it have, and what that is)
        let whole = || {
            t.redis(&[
                s(&["JSON.OBJLEN", "d", "$"]),
                s(&["JSON.TYPE", "d", "$.c"]),
                s(&["JSON.OBJLEN", "d", "$.c"]),
                s(&["JSON.ARRLEN", "d", "$.c"]),
            ])
        };
        for path in ["$", &same, &all] {
            let before = whole();
            let said = t.redis(&[s(&["JSON.MERGE", "d", path, &patch])]);
            if said.starts_with('-') {
                assert_eq!(whole(), before, "{said}: and yet it is changed");
            }
        }
        t.redis(&[words("FLUSHALL")]);
    }),
    ("requests of many parameters that wait", |t| {
        let i = t.ix();
        // (more copies than there are nodes: it never gets green)
        t.ok("PUT", &format!("/{i}"), json!({"settings": {"number_of_replicas": 5}}));
        let auth = if signs_in() { BASIC } else { "" };
        for (what, more) in [("many", "a&".repeat(7_900)), ("headers", String::new())] {
            let headers = match what {
                "headers" => "a:b\r\n".repeat(90),
                _ => String::new(),
            };
            let text = format!(
                "GET /_cluster/health?wait_for_status=green&timeout=60s&{more} HTTP/1.1\r\nHost: x\r\n{auth}{headers}\r\n"
            );
            let mut open: Vec<TcpStream> = Vec::new();
            for _ in 0..t.n(2_500) {
                let Ok(mut c) = TcpStream::connect(t.http) else {
                    continue;
                };
                c.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
                if c.write_all(text.as_bytes()).is_ok() {
                    open.push(c);
                }
            }
            t.held(&format!("PARAMETERS {what}"), open.len(), t.n(2_500));
            // (they do wait, but for those that were ended for the memory they hold. A server that is no node of a
            // cluster answers at once that it does not get green)
            if !std::env::var(NODES).is_ok_and(|n| n == "0") {
                let some = open.len().min(20);
                let answered = open.iter_mut().take(some).filter(|c| {
                    c.set_read_timeout(Some(Duration::from_millis(20))).unwrap();
                    let mut said = [0u8; 12];
                    (&mut &**c).read_exact(&mut said).is_ok() && matches!(&said[9..], b"200" | b"408" | b"400")
                });
                assert_eq!(answered.count(), 0, "they did not wait");
            }
            let live = format!("GET /_health/live HTTP/1.1\r\n{auth}\r\n");
            t.comes_in(t.http, &live, "HTTP/1.1 200");
            drop(open);
            std::thread::sleep(Duration::from_secs(1));
        }
        t.wipe(&i);
    }),
    ("kv what stands before a wait", |t| {
        let Some(kv) = t.kv else { return };
        let cmd = |a: &[&str]| -> String {
            let args: String = a.iter().map(|x| format!("${}\r\n{x}\r\n", x.len())).collect();
            format!("*{}\r\n{args}", a.len())
        };
        let long = "k".repeat(60_000);
        let deep = format!("return {}1{}", "(".repeat(150), ")".repeat(150));
        let name = "n".repeat(1_000_000);
        // (many different ones, of one slot)
        let watched: String = (0..30_000).map(|k| format!("$8\r\n{{a}}{k:05}\r\n")).collect();
        let watch = format!("*30001\r\n$5\r\nWATCH\r\n{watched}");
        let kinds = [
            // replies that are not sent yet
            (
                "WAIT",
                cmd(&["SET", "v", &long]) + &cmd(&["GET", "v"]).repeat(4) + &cmd(&["WAIT", "100", "0"]),
            ),
            // names that other clients see
            (
                "SETNAME",
                cmd(&["CLIENT", "SETNAME", &name]) + &cmd(&["BLPOP", "nokey", "0"]),
            ),
            (
                "TRACKING",
                cmd(&[
                    "CLIENT",
                    "TRACKING",
                    "ON",
                    "BCAST",
                    "PREFIX",
                    &format!("a{long}"),
                    "PREFIX",
                    &format!("b{long}"),
                ]) + &cmd(&["BLPOP", "nokey", "0"]),
            ),
            // arguments that are gone when it waits
            (
                "DEL",
                cmd(&["DEL", &long, &long, &long, &long]) + &cmd(&["BLPOP", "nokey", "0"]),
            ),
            // a stack that was deep
            ("EVAL", cmd(&["EVAL", &deep, "0"]) + &cmd(&["BLPOP", "nokey", "0"])),
            // a transaction that is not over
            ("MULTI", cmd(&["MULTI"]) + &cmd(&["SET", "v", &long]).repeat(4)),
            // names that were watched, in the three ways to forget them
            (
                "UNWATCH",
                watch.clone() + &cmd(&["UNWATCH"]) + &cmd(&["BLPOP", "nokey", "0"]),
            ),
            (
                "DISCARD",
                watch.clone() + &cmd(&["MULTI"]) + &cmd(&["DISCARD"]) + &cmd(&["BLPOP", "nokey", "0"]),
            ),
            ("RESET", watch + &cmd(&["RESET"]) + &cmd(&["BLPOP", "nokey", "0"])),
            // names that are watched and subscribed to
            (
                "WATCH",
                cmd(&["WATCH", &format!("a{long}"), &format!("b{long}")]) + &cmd(&["BLPOP", "nokey", "0"]),
            ),
            (
                "SUBSCRIBE",
                cmd(&["SUBSCRIBE", &format!("a{long}"), &format!("b{long}")]),
            ),
        ];
        for (what, text) in &kinds {
            let mut open = Vec::new();
            let mut held = 0;
            for _ in 0..t.n(2_500) {
                let Ok(mut c) = TcpStream::connect(kv) else { continue };
                c.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
                held += c.write_all(text.as_bytes()).map_or(0, |()| 1);
                open.push(c);
            }
            t.held(&format!("BEFORE {what}"), held, t.n(2_500));
            t.comes_in(kv, "PING\r\n", "+PONG");
            drop(open);
            std::thread::sleep(Duration::from_secs(1));
            assert!(
                t.redis(&[words("SET small 1")]).starts_with("+OK"),
                "their memory is not given back"
            );
        }
    }),
    ("kv links of many replicas", |t| {
        let Some(kv) = t.kv else { return };
        t.redis(&[words(&format!("SETRANGE big {} x", t.n(60_000_000)))]);
        let mut open = Vec::new();
        for _ in 0..t.n(600) {
            let Ok(mut c) = TcpStream::connect(kv) else { continue };
            if c.write_all(b"RYNTAR.SYNC x 0\r\n").is_ok() {
                open.push(c);
            }
        }
        t.held("SYNCS", open.len(), t.n(600));
        std::thread::sleep(Duration::from_secs(2));
        t.comes_in(kv, "PING\r\n", "+PONG");
        drop(open);
        t.redis(&[words("DEL big")]);
    }),
    ("kv replies that a transaction gathers", |t| {
        t.redis(&[words(&format!("SET v {}", "v".repeat(100_000)))]);
        let script: Vec<String> = ["EVAL", "return redis.call('GET', 'v')", "0"]
            .map(String::from)
            .to_vec();
        for one in [words("GET v"), script] {
            let mut c = vec![words("MULTI")];
            c.extend(vec![one; t.n(10_000)]);
            c.push(words("EXEC"));
            t.redis(&c);
        }
        t.redis(&[words("DEL v")]);
    }),
    ("kv a script that takes little at a time", |t| {
        t.redis(&[words(&format!("SET v {}", "v".repeat(300_000)))]);
        let script = "local t = {} for i = 1, tonumber(ARGV[1]) do t[i] = redis.call('GET', 'v') .. i end return #t";
        t.redis(&[vec!["EVAL".into(), script.into(), "0".into(), t.n(5_000).to_string()]]);
        t.redis(&[words("DEL v")]);
    }),
    ("kv functions that keep what they made", |t| {
        let s = |a: &[&str]| a.iter().map(|x| x.to_string()).collect::<Vec<String>>();
        // (what a library keeps between its calls grows a little with each)
        let code = "#!lua name=grows\nlocal kept = {} redis.register_function('grow', function(k, a) \
                    kept[#kept + 1] = string.rep('x', tonumber(a[1])) .. #kept return #kept end)";
        t.redis(&[s(&["FUNCTION", "LOAD", code])]);
        let size = "900000";
        t.redis_each(t.n(2_000), |_| {
            std::borrow::Cow::Owned(s(&["FCALL", "grow", "0", size]))
        });
        // libraries that build much while they load, when there is little left
        t.redis_each(t.n(200), |i| {
            let code = format!(
                "#!lua name=b{i}\nlocal t = {{}} for i = 1, 40 do t[i] = ('y'):rep(100000) .. i end \
                 redis.register_function('b{i}', function() return #t end)"
            );
            std::borrow::Cow::Owned(s(&["FUNCTION", "LOAD", &code]))
        });
        t.redis(&[s(&["FCALL", "b0", "0"])]);
        t.redis(&[words("FUNCTION FLUSH")]);
        let after = t.redis(&[s(&["EVAL", "return 1", "0"])]);
        assert!(
            after.starts_with(":1"),
            "the memory of the functions is not given back: {after}"
        );
    }),
    ("kv what functions say of themselves", |t| {
        let load = |code: String| t.redis(&[vec!["FUNCTION".into(), "LOAD".into(), "REPLACE".into(), code]]);
        let n = t.n(10_000_000);
        // (one string for all of them)
        load(format!("#!lua name=x\nlocal s=('a'):rep({n}) for i=1,200 do redis.register_function{{function_name='f'..i, callback=function() end, description=s}} end"));
        load(format!(
            "#!lua name=x\nfor i=1,200 do redis.register_function(('f'):rep({n})..i, function() end) end"
        ));
        load(format!(
            "#!lua name={}\nfor i=1,200 do redis.register_function('f'..i, function() end) end",
            "x".repeat(t.n(5_000_000))
        ));
        // (an error that is as long as it likes)
        let n = t.n(60_000_000);
        for e in [
            format!("error(('\\255'):rep({n}), 0)"),
            format!("error({{err=('\\255'):rep({n})}}, 0)"),
            format!("redis.register_function{{[('\\255'):rep({n})]=1}}"),
            format!(
                "redis.register_function{{function_name='f', callback=function() end, flags={{('\\255'):rep({n})}}}}"
            ),
        ] {
            load(format!("#!lua name=x\n{e}"));
        }
        // (as much as a library may say, many times)
        for i in 0..20 {
            load(format!("#!lua name=l{i}\nredis.register_function{{function_name='g{i}', callback=function() end, description=('a'):rep(300000)}}"));
        }
        t.redis(&vec![words("FUNCTION LIST"); 20]);
        t.redis(&[vec![
            "SCRIPT".into(),
            "EXISTS".into(),
            "x".into(),
            "a".repeat(t.n(80_000_000)),
        ]]);
        t.redis(&[words("FUNCTION FLUSH")]);
    }),
    ("kv values and libraries that say more than they are", |t| {
        if t.kv.is_none() {
            return;
        }
        // (libraries of a hundred bytes that say a megabyte each)
        let mut dump = String::from("RYNTARFN1");
        for i in 0..t.n(4_000) {
            let c = format!(
                "#!lua name=l{i}\nredis.register_function{{function_name='f{i}',callback=function() end,description=('\\255'):rep(349000)}}"
            );
            // (288 bytes: a length that is text)
            dump.push_str(&format!("\0\0\x01\x20{c:<288}"));
        }
        t.redis(&[vec!["FUNCTION".into(), "RESTORE".into(), dump]]);
        // (a sparse HyperLogLog of 32 million runs)
        for runs in ["\u{3f}".repeat(256), "\0".repeat(t.n(32 << 20))] {
            let hll = format!("HYLL\x01{}{runs}", "\0".repeat(11));
            t.redis(&[vec!["SET".into(), "hll".into(), hll]]);
            t.redis(&[words("PFDEBUG DECODE hll")]);
        }
        t.redis(&[words("DEL hll")]);
        // (lists of one element more than a power of two)
        for p in 18..=(17 + t.n(8)) {
            for made in ["t", "{map=t}", "{set=t}"] {
                let code = format!("local t={{}} for i=1,{} do t[i]=1 end return {made}", (1 << p) + 1);
                t.redis(&[vec!["EVAL".into(), code, "0".into()]]);
            }
        }
        t.redis(&[words("FUNCTION FLUSH")]);
    }),
    ("bulk items of names that are longer when they are told", |t| {
        let name = "%01".repeat(1_000);
        for n in [60_000, 150_000] {
            let b = "{\"delete\":{\"_id\":\"1\"}}\n".repeat(t.n(n));
            t.send("POST", &format!("/A{name}/_bulk"), &b);
        }
        let id = "\\u0001".repeat(80);
        t.few();
        let b = format!("{{\"delete\":{{\"_id\":\"{id}\"}}}}\n").repeat(t.n(20_000));
        t.send("POST", "/few/_bulk", &b);
    }),
    ("kv notes of long keys for many patterns", |t| {
        let Some(kv) = t.kv else { return };
        t.redis(&[words("CONFIG SET notify-keyspace-events KEA")]);
        let mut c = TcpStream::connect(kv).expect("connect");
        let n = t.n(1_000);
        let mut b = format!("*{}\r\n$10\r\nPSUBSCRIBE\r\n", n + 1);
        for i in 1..=n {
            b.push_str(&format!("${i}\r\n{}\r\n", "*".repeat(i)));
        }
        b.push_str("PING\r\n");
        c.write_all(b.as_bytes()).unwrap();
        c.set_read_timeout(Some(patience(20))).unwrap();
        // (a client that has subscribed gets the answer to this as a message)
        let mut told = Vec::new();
        let mut buf = [0u8; 16 << 10];
        while !told.ends_with(b"$4\r\npong\r\n$0\r\n\r\n") {
            let n = c.read(&mut buf).expect("the answers to the patterns");
            assert!(
                n > 0 && !buf.starts_with(b"-"),
                "{}",
                String::from_utf8_lossy(&buf[..n])
            );
            told.extend_from_slice(&buf[..n]);
            told.drain(..told.len().saturating_sub(100));
        }
        let key = "k".repeat(t.n(1_000_000));
        let cmd = |a: &[&str]| t.redis(&[a.iter().map(|x| x.to_string()).collect()]);
        cmd(&["SET", &key, "v"]);
        cmd(&["EVAL", "return redis.call('SET', KEYS[1], 'w')", "1", &key]);
        t.redis(&[
            words("MULTI"),
            vec!["SET".into(), key.clone(), "x".into()],
            words("EXEC"),
        ]);
        cmd(&["DEL", &key]);
        drop(c);
        t.redis(&[vec![
            "CONFIG".into(),
            "SET".into(),
            "notify-keyspace-events".into(),
            "".into(),
        ]]);
    }),
    ("kv clients that wait for many keys", |t| {
        let Some(kv) = t.kv else { return };
        let n = t.n(458_000);
        let ask = |head: &str, tail: Vec<String>, names: &dyn Fn(usize) -> String, n: usize| {
            let mut a = words(head);
            a.extend((0..n).map(names));
            a.extend(tail);
            let mut b = format!("*{}\r\n", a.len());
            // (this process has the memory of the server)
            b.reserve_exact(a.iter().map(|x| x.len() + 16).sum());
            for x in &a {
                b.push_str(&format!("${}\r\n", x.len()));
                b.push_str(x);
                b.push_str("\r\n");
            }
            b
        };
        let mut open = Vec::new();
        let (held, all) = (std::cell::Cell::new(0), std::cell::Cell::new(0));
        let send = |s: &mut TcpStream, b: &str| {
            all.set(all.get() + b.len());
            held.set(held.get() + s.write_all(b.as_bytes()).map_or(0, |()| b.len()));
        };
        for c in 0..4 {
            let mut s = TcpStream::connect(kv).expect("connect");
            let b = ask(
                "XREAD BLOCK 0 STREAMS",
                vec!["1".into(); n],
                &|i| format!("{c}{i:x}"),
                n,
            );
            send(&mut s, &b);
            open.push(s);
        }
        for head in ["BLPOP", "BZPOPMIN"] {
            let mut s = TcpStream::connect(kv).expect("connect");
            send(&mut s, &ask(head, vec!["0".into()], &|i| format!("{head}{i:x}"), n));
            open.push(s);
        }
        let mut s = TcpStream::connect(kv).expect("connect");
        let long = "k".repeat(t.n(60_000_000));
        send(
            &mut s,
            &ask("XREAD BLOCK 0 STREAMS", vec!["1".into()], &|_| long.clone(), 1),
        );
        open.push(s);
        t.held("KEYS", held.get(), all.get());
        // (small ones all get to wait; those of large ones for whom there is no memory are refused)
        let start = Instant::now();
        while !t
            .prepares()
            .redis(&[words("INFO clients")])
            .contains("blocked_clients:7")
        {
            if start.elapsed() > patience(10) {
                assert!(t.part < 256, "they do not wait");
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        t.redis(&[words("SET a b")]);
    }),
    ("kv changes of values that are shared", |t| {
        let cmd = |a: &[&str]| t.redis(&[a.iter().map(|x| x.to_string()).collect()]);
        // (a power of two each: no room to spare)
        let zeros = |n: usize| format!("[{}]", vec!["0"; n].join(","));
        let parts: Vec<String> = [1 << 20, 1 << 19, 1 << 16].map(|n: usize| zeros(t.n(n))).into();
        let doc = format!("[{}]", parts.join(","));
        cmd(&["JSON.SET", "k", "$", &doc]);
        for change in [&["JSON.ARRAPPEND", "k2", "$"][..], &["JSON.ARRINSERT", "k2", "$", "0"]] {
            cmd(&["COPY", "k", "k2", "REPLACE"]);
            cmd(&[change, &[doc.as_str()]].concat());
        }
        cmd(&["COPY", "k", "k2", "REPLACE"]);
        cmd(&["JSON.MERGE", "k2", "$", &format!("{{\"a\":{doc}}}")]);
        cmd(&["DEL", "k", "k2"]);
        for far in [100_000_000, 160_000_000] {
            cmd(&["SETRANGE", "s", &t.n(far).to_string(), "x"]);
            cmd(&["APPEND", "s", "x"]);
            for change in [
                &["APPEND", "s2", "y"][..],
                &["SETRANGE", "s2", "5", "y"],
                &["SETBIT", "s2", "9", "1"],
            ] {
                cmd(&["COPY", "s", "s2", "REPLACE"]);
                cmd(change);
                cmd(&["DEL", "s2"]);
            }
            cmd(&["BGREWRITEAOF"]);
            cmd(&["APPEND", "s", "y"]);
            cmd(&["DEL", "s"]);
        }
    }),
    ("kv the code of libraries", |t| {
        let s = |a: &[&str]| a.iter().map(|x| x.to_string()).collect::<Vec<String>>();
        // (long texts that take nothing of the interpreter: they are kept, and never copied to be looked at)
        let pad = "c".repeat(t.n(5_000_000));
        t.redis_each(26, |i| {
            let code = format!("#!lua name=l{i}\n--{pad}\nredis.register_function('f{i}', function() return 1 end)");
            std::borrow::Cow::Owned(s(&["FUNCTION", "LOAD", &code]))
        });
        t.redis(&[words("SCRIPT FLUSH")]);
        let v = "v".repeat(1_000_000);
        t.redis_each(400, |i| std::borrow::Cow::Owned(s(&["SET", &format!("k{i}"), &v])));
        let mut c = vec![s(&["EVAL", "return 1", "0"]), words("FUNCTION DELETE nosuch")];
        c.extend([words("FUNCTION LIST"), words("FUNCTION FLUSH")]);
        for c in &c {
            t.redis(std::slice::from_ref(c));
        }
        // (whatever was said: they are gone, or it was refused)
        t.redis(&[words("FLUSHALL")]);
        t.redis(&[words("FUNCTION FLUSH")]);
        let left = t.redis(&[words("FUNCTION LIST")]);
        assert!(left.starts_with("*0"), "FUNCTION FLUSH left some: {left}");
    }),
    ("many clauses and fields to highlight", |t| {
        let i = t.ix();
        let fields = map(1_000, |f| (format!("f{f}"), json!({"type": "text"})));
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": fields}}));
        t.ok("PUT", &format!("/{i}/_doc/1?refresh=true"), json!({"f0": "a"}));
        for name in ["x", "x*"] {
            let one = |c: usize| json!({"multi_match": {"query": "a", "fields": [format!("{name}{c}")]}});
            let mut all: Vec<Value> = (0..t.n(4_000)).map(one).collect();
            all.push(json!({"match_all": {}}));
            t.json(
                "POST",
                &format!("/{i}/_search"),
                json!({"_source": false, "query": {"bool": {"should": all}}, "highlight": {"fields": {"*": {}}}}),
            );
        }
        // (the members of the answer, too, are compared with names)
        let masks = |n: usize| (0..t.n(n)).map(|m| format!("*a{m:05}b")).collect::<Vec<_>>();
        for n in [4_000, 200_000] {
            t.json(
                "POST",
                &format!("/{i}/_search"),
                json!({"_source": {"excludes": masks(n)}}),
            );
        }
        let docs: Vec<Value> = (0..t.n(100))
            .map(|_| json!({"_index": i, "_id": "1", "_source": masks(4_000)}))
            .collect();
        t.json("POST", "/_mget", json!({"docs": docs}));
        t.json(
            "POST",
            "/_mget",
            json!({"docs": [{"_index": i, "_id": "1", "_source": masks(200_000)}]}),
        );
        t.wipe(&i);
    }),
    ("many names and hits to highlight", |t| {
        let i = t.ix();
        let fields = map(1_000, |f| (format!("f{f}"), json!({"type": "text"})));
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": fields}}));
        let bulk = "{\"index\":{}}\n{\"f0\":\"a\"}\n".repeat(t.n(10_000));
        t.send("POST", &format!("/{i}/_bulk?refresh=true"), &bulk);
        let names: Vec<String> = (0..t.n(200_000)).map(|n| format!("x{n}")).collect();
        let should = json!([{"match_all": {}}, {"multi_match": {"query": "a", "fields": names}}]);
        t.json(
            "POST",
            &format!("/{i}/_search"),
            json!({"size": 10_000, "_source": false, "query": {"bool": {"should": should}}, "highlight": {"fields": {"*": {}}}}),
        );
        t.wipe(&i);
    }),
    ("open scrolls of long query strings", |t| {
        let i = t.ix();
        let fields = map(1_000, |f| (format!("f{f}"), json!({"type": "text"})));
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": fields}}));
        for d in 0..3 {
            t.ok("PUT", &format!("/{i}/_doc/{d}?refresh=true"), json!({"f0": "a"}));
        }
        let text = (0..t.n(1_000)).map(|w| format!("w{w}")).collect::<Vec<_>>().join(" ");
        for _ in 0..20 {
            t.json(
                "POST",
                &format!("/{i}/_search?scroll=1h"),
                json!({"size": 1, "query": {"query_string": {"query": format!("a {text}"), "fields": ["f*"]}}}),
            );
        }
        // (nothing of what the scrolls found is kept with them)
        t.ok("GET", &format!("/{i}/_search"), json!({}));
        t.send("DELETE", "/_search/scroll/_all", "");
        t.wipe(&i);
    }),
    ("kv long names and texts of scripts", |t| {
        // (one at a time, and made as it is sent: they are in the memory of the server, too)
        let long = || "\u{e9}".repeat(t.n(20_000_000));
        let one = |c: &(dyn Fn() -> Vec<String> + Sync)| t.redis_each(1, |_| std::borrow::Cow::Owned(c()));
        let s = |a: &[&str], last: String| {
            let mut c: Vec<String> = a.iter().map(|x| x.to_string()).collect();
            c.push(last);
            c
        };
        let with = |mut c: Vec<String>| {
            c.push("0".into());
            c
        };
        one(&|| with(s(&["EVALSHA"], long())));
        one(&|| with(s(&["FCALL"], long())));
        one(&|| s(&["SCRIPT"], long()));
        one(&|| s(&["SCRIPT", "EXISTS"], long()));
        one(&|| s(&["SCRIPT", "LOAD"], ["--", &long(), "\nreturn 1"].concat()));
        one(&|| with(s(&["EVAL"], ["--", &long(), "\nreturn 1"].concat())));
        one(&|| with(s(&["EVAL"], ["return '", &long()].concat())));
        t.redis(&[words("SCRIPT FLUSH")]);
    }),
    ("tokens of sparse vectors", |t| {
        let i = t.ix();
        let map = json!({"mappings": {"properties": {"v": {"type": "sparse_vector"}}}});
        t.ok("PUT", &format!("/{i}"), map);
        // (all of them others)
        let mut next = 0;
        for _ in 0..12 {
            let mut bulk = String::new();
            for _ in 0..40 {
                let tokens: serde_json::Map<String, Value> = (0..t.n(10_000))
                    .map(|_| {
                        next += 1;
                        (format!("t{next:07}"), json!(1))
                    })
                    .collect();
                bulk += &format!("{{\"index\":{{}}}}\n{}\n", json!({"v": tokens}));
            }
            t.send("POST", &format!("/{i}/_bulk"), &bulk);
        }
        t.send("POST", &format!("/{i}/_forcemerge?max_num_segments=1"), "");
        t.send("POST", &format!("/{i}/_refresh"), "");
        for _ in 0..3 {
            let q = json!({"query": {"sparse_vector": {"field": "v", "query_vector": {"t0000001": 1}}}});
            t.json("POST", &format!("/{i}/_search"), q);
        }
        t.wipe(&i);
    }),
    ("changes of a large document at once", |t| {
        // (each round compares and sends the whole of it again)
        let pad = "x".repeat(t.n(8_000_000));
        rdb_common::thread::scope(|sc| {
            for k in 0..8 {
                let pad = &pad;
                sc.spawn(move || {
                    let body = json!({"index_patterns": [format!("big{k}-*")], "_meta": {"p": pad}});
                    t.json("PUT", &format!("/_index_template/big{k}"), body);
                });
            }
        });
        for k in 0..8 {
            t.json("DELETE", &format!("/_index_template/big{k}"), json!({}));
        }
    }),
    ("kv many small things that stay", |t| {
        let s = |a: &[&str]| a.iter().map(|x| x.to_string()).collect::<Vec<String>>();
        let pad = "x".repeat(400);
        t.redis_each(t.n(200_000), |i| {
            std::borrow::Cow::Owned(s(&["SCRIPT", "LOAD", &format!("return '{i}{pad}'")]))
        });
        t.redis(&[words("SCRIPT FLUSH")]);
        t.redis_each(t.n(20_000), |i| {
            let code = format!("#!lua name=l{i}\nredis.register_function('f{i}', function() return '{pad}' end)");
            std::borrow::Cow::Owned(s(&["FUNCTION", "LOAD", &code]))
        });
        t.redis(&[words("FUNCTION FLUSH")]);
        t.redis_each(t.n(20_000), |i| {
            std::borrow::Cow::Owned(s(&[
                "FT.CREATE",
                &format!("i{i}"),
                "PREFIX",
                "1",
                &pad,
                "SCHEMA",
                "t",
                "TAG",
            ]))
        });
        t.redis_each(t.n(20_000), |i| {
            std::borrow::Cow::Owned(s(&["FT.DROPINDEX", &format!("i{i}")]))
        });
        assert!(t.redis(&[words("SET small 1")]).starts_with("+OK"));
    }),
    ("patterns of the name of the index", |t| {
        let i = format!("{}{}", t.ix(), "ab".repeat(100));
        for k in 0..3 {
            t.ok("PUT", &format!("/{i}/_doc/{k}?refresh=true"), json!({"n": k}));
        }
        let names: Vec<String> = (0..t.n(65_000)).map(|k| format!("*a*b*a*b*a*b*{k}")).collect();
        for q in [
            json!({"terms": {"_index": names}}),
            json!({"bool": {"should": [{"terms": {"_index": names}}, {"match_all": {}}]}}),
        ] {
            t.json("POST", &format!("/{i}/_search"), json!({ "query": q }));
        }
        t.wipe(&i);
    }),
    ("kv many empty things in a document", |t| {
        let n = t.n(3_000_000);
        for one in ["{}", "[]", "{\"a\":{}}", "[[]]", "\"\""] {
            let all = format!("[{}]", many(one, n));
            t.redis(&[
                vec!["JSON.SET".into(), "empty".into(), "$".into(), all.clone()],
                vec!["JSON.SET".into(), "empty".into(), "$[0]".into(), all.clone()],
                vec!["JSON.ARRAPPEND".into(), "empty".into(), "$".into(), all],
                words("JSON.DEL empty $[*]"),
                words("DEL empty"),
            ]);
        }
        assert!(t.redis(&[words("SET small 1")]).starts_with("+OK"));
    }),
    ("kv changes that many search indexes are told of", |t| {
        let index = |i: usize| words(&format!("FT.CREATE of{i} PREFIX 1 of: SCHEMA t TAG n NUMERIC"));
        t.redis_each(200, |i| std::borrow::Cow::Owned(index(i)));
        let n = t.n(400_000);
        let mut set = words("MSET");
        set.extend((0..2 * n).map(|i| if i % 2 == 0 { format!("of:{i}") } else { "v".into() }));
        t.redis(&[set]);
        t.redis_each(t.n(200_000), |i| {
            std::borrow::Cow::Owned(words(&format!("HSET of:h{i} t a n 1")))
        });
        // (that brings an index up to date; all of them would take minutes)
        t.redis_each(8, |i| {
            std::borrow::Cow::Owned(words(&format!("FT.SEARCH of{i} * LIMIT 0 1")))
        });
        t.redis_each(200, |i| std::borrow::Cow::Owned(words(&format!("FT.DROPINDEX of{i}"))));
        t.redis(&[words("FLUSHALL")]);
    }),
    ("sinks and indices of long names", |t| {
        let long = "n".repeat(t.n(40_000_000));
        for body in [
            json!({"stream": long, "index": "sunk"}),
            json!({"stream": "s", "index": long}),
            json!({"stream": "s", "index": "sunk", "group": long}),
        ] {
            t.json("PUT", "/_kv/_sink/long", body);
        }
        t.json("PUT", "/_kv/_index/long", json!({"prefix": long}));
        for k in 0..t.n(3_000) {
            let stream = format!("{k}{}", "s".repeat(4_000));
            t.json(
                "PUT",
                &format!("/_kv/_sink/s{k}"),
                json!({"stream": stream, "index": "sunk"}),
            );
        }
        for k in 0..t.n(3_000) {
            t.json("DELETE", &format!("/_kv/_sink/s{k}"), json!({}));
        }
        t.json("DELETE", "/_kv/_index/long", json!({}));
    }),
    ("cluster settings of long names", |t| {
        // (each name is written out for each setting below it)
        for (step, flat) in (1..=6).flat_map(|k| [(k, ""), (k, "?flat_settings=true")]) {
            let below = map(t.n(1_000) * step, |i| (format!("a{i}"), json!(1)));
            let known = json!({"logger": one(&"k".repeat(60_000), below)});
            for section in ["persistent", "transient"] {
                t.json("PUT", &format!("/_cluster/settings{flat}"), one(section, known.clone()));
            }
            t.json(
                "PUT",
                &format!("/_cluster/settings{flat}"),
                json!({"persistent": known, "transient": known}),
            );
            t.send("GET", &format!("/_cluster/settings{flat}"), "");
            let none = json!({"logger": null});
            t.json(
                "PUT",
                "/_cluster/settings",
                json!({"persistent": none, "transient": none}),
            );
        }
    }),
    ("a program that writes and a call of a long name", |t| {
        t.few();
        let call = |name: &str, code: &str| {
            let p = json!({"name": name, "arguments": {"code": code}});
            json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": p})
        };
        let write = call("run", "return es('PUT', '/few/_doc/2', '{\"n\": 2}');");
        t.json("POST", "/_mcp", write.clone());
        let long = "m".repeat(t.n(50_000_000));
        // (these say that there is no such name)
        t.send("POST", "/_mcp", &json!([write, call(&long, "")]).to_string());
        t.send(
            "POST",
            "/_mcp",
            &json!([write, {"jsonrpc": "2.0", "id": 2, "method": long}]).to_string(),
        );
        t.json(
            "POST",
            "/_mcp",
            json!([write, {"jsonrpc": "2.0", "id": long, "method": "ping"}]),
        );
    }),
    ("a large document that is not in a segment yet", |t| {
        let i = t.ix();
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"index": {"refresh_interval": "-1"}}, "mappings": {"dynamic": false}}),
        );
        let big = json!({"ids": ["a", "b"], "p": "x".repeat(t.n(60_000_000))}).to_string();
        for k in 0..2 {
            t.send("PUT", &format!("/{i}/_doc/{k}"), &big);
        }
        rdb_common::thread::scope(|sc| {
            for k in 0..6 {
                let i = &i;
                sc.spawn(move || {
                    t.send("GET", &format!("/{i}/_doc/{}", k % 2), "");
                    t.send("GET", &format!("/{i}/_source/{}?_source_includes=ids", k % 2), "");
                    let q = json!({"query": {"terms": {"ids": {"index": i, "id": "0", "path": "ids"}}}});
                    t.json("POST", &format!("/{i}/_search"), q);
                    t.json(
                        "POST",
                        "/_mget",
                        json!({"docs": [{"_index": i, "_id": "0"}, {"_index": i, "_id": "1"}]}),
                    );
                });
            }
        });
        // (writes go on beside it)
        t.json("POST", &format!("/{i}/_update/0"), json!({"doc": {"n": 1}}));
        t.wipe(&i);
    }),
    ("single rules of a ruleset that grows", |t| {
        let always = json!([{"type": "always"}]);
        let small = json!({"type": "pinned", "criteria": always, "actions": {"ids": ["1"]}});
        let values = vec![0; t.n(100_000).min(9_999)];
        let large = |k: usize| {
            let criteria = json!([{"type": "lt", "metadata": "q", "values": values}]);
            json!({"rule_id": format!("r{k}"), "type": "pinned", "criteria": criteria, "actions": {"ids": ["1"]}})
        };
        let large = json!({"rules": (0..30).map(large).collect::<Vec<_>>()});
        for _ in 0..2 {
            t.json("PUT", "/_query_rules/grows/_rule/r1", small.clone());
            rdb_common::thread::scope(|sc| {
                for k in 0..15 {
                    let mut small = small.clone();
                    sc.spawn(move || {
                        for p in 0..5 {
                            small["priority"] = json!(1 + k * 10 + p);
                            t.json("PUT", "/_query_rules/grows/_rule/r1", small.clone());
                        }
                    });
                }
                t.json("PUT", "/_query_rules/grows", large.clone());
            });
            t.json("DELETE", "/_query_rules/grows", json!({}));
        }
    }),
    ("programs side by side", |t| {
        let i = t.ix();
        t.docs(&i, (0..20).map(|_| json!({"t": "x".repeat(t.n(400_000))})));
        let calls = [
            "let a = []; for (;;) a.push('x'.repeat(100000) + a.length);",
            "let s = 'x'; for (;;) s += s;",
            "let a = []; for (let i = 0; i < 40; i++) a.push(es('GET', '/INDEX/_search?size=20')); return a.length;",
            "let a = new Uint8Array(60000000); a.fill(1); return a.length;",
        ];
        for _ in 0..3 {
            rdb_common::thread::scope(|sc| {
                for k in 0..12 {
                    let code = calls[k % calls.len()].replace("INDEX", &i);
                    sc.spawn(move || {
                        let p = json!({"name": "run", "arguments": {"code": code}});
                        let call = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": p});
                        t.json("POST", "/_mcp", call);
                    });
                }
            });
        }
        t.wipe(&i);
    }),
    ("bulks of a pipeline that is refused", |t| {
        let i = t.ix();
        let grow =
            json!({"script": {"source": "String s = 'x'; for (int i = 0; i < ctx.n; ++i) { s += s } ctx.s = s"}});
        t.ok("PUT", &format!("/_ingest/pipeline/{i}"), json!({"processors": [grow]}));
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"properties": {"s": {"type": "text", "index": false}}}}),
        );
        // (large ones first, in the middle, last)
        let most = t.n(100_000);
        for at in [0, most / 2, most - 1] {
            let mut body = String::new();
            for k in 0..t.n(100_000) {
                let n = if k == at { 24 } else { 1 };
                body.push_str(&format!("{{\"index\":{{\"_id\":\"{k}\"}}}}\n{{\"n\":{n}}}\n"));
            }
            for _ in 0..3 {
                t.send("POST", &format!("/{i}/_bulk?pipeline={i}"), &body);
            }
        }
        t.wipe(&i);
        t.send("DELETE", &format!("/_ingest/pipeline/{i}"), "");
    }),
    ("long paths in the slow log", |t| {
        t.few();
        // (a longer line is refused)
        let long = "p".repeat(t.n(200_000).min(15_000));
        rdb_common::thread::scope(|sc| {
            for _ in 0..16 {
                sc.spawn(|| {
                    for _ in 0..300 {
                        t.send("GET", &format!("/few/_search?q={long}"), "");
                    }
                });
            }
        });
    }),
    ("kv clients that wait and are told of long keys", |t| {
        let Some(kv) = t.kv else { return };
        for wait in ["WAIT 100 20000", "BLPOP nokey 20"] {
            let mut open = Vec::new();
            let mut held = 0;
            for _ in 0..200 {
                let Ok(mut c) = TcpStream::connect(kv) else { break };
                // (told of changes from here on, and then waiting)
                c.set_read_timeout(Some(patience(20))).unwrap();
                let _ = c.write_all(b"HELLO 3\r\nCLIENT TRACKING ON BCAST\r\nPING\r\n");
                if to_the_pong(&mut c) && c.write_all(format!("{wait}\r\n").as_bytes()).is_ok() {
                    held += 1;
                }
                open.push(c);
            }
            t.held("TRACKING", held, 200);
            std::thread::sleep(Duration::from_millis(300));
            for n in [1_000_000, 10_000_000, 30_000_000] {
                let key = "k".repeat(t.n(n));
                for _ in 0..5 {
                    t.redis(&[
                        vec!["SET".into(), key.clone(), "v".into()],
                        vec!["DEL".into(), key.clone()],
                    ]);
                }
            }
        }
    }),
    ("kv keys of an index that go at once", |t| {
        if t.kv.is_none() {
            return;
        }
        let name = "i".repeat(255);
        for prefix in ["", "{a}"] {
            t.json("PUT", &format!("/_kv/_index/{name}"), json!({"prefix": prefix}));
            for how in ["FLUSHALL", "FLUSHDB", "DEL", "UNLINK", "SWAPDB 0 1"] {
                for from in (0..t.n(480_000)).step_by(20_000) {
                    let sets: Vec<Vec<String>> = (from..(from + 20_000).min(t.n(480_000)))
                        .map(|k| words(&format!("HSET {{a}}{k} t v")))
                        .collect();
                    t.redis(&sets);
                }
                let mut all = words(how);
                if how.ends_with(['L', 'K']) && !how.starts_with("FLUSH") {
                    all.extend((0..t.n(480_000)).map(|k| format!("{{a}}{k}")));
                }
                t.redis(&[all]);
            }
            t.redis(&[words("SELECT 1"), words("FLUSHDB")]);
            t.send("DELETE", &format!("/_kv/_index/{name}"), "");
        }
        // (keys that no index takes)
        for k in 0..50 {
            t.redis(&[vec![
                "HSET".into(),
                format!("{k}{}", "k".repeat(t.n(1_000_000))),
                "t".into(),
                "v".into(),
            ]]);
        }
        t.json("PUT", &format!("/_kv/_index/{name}"), json!({"prefix": ""}));
        t.redis(&[words("FLUSHALL")]);
        t.send("DELETE", &format!("/_kv/_index/{name}"), "");
    }),
    ("kv words that are no text", |t| {
        let Some(kv) = t.kv else { return };
        let long = vec![0xff; t.n(40_000_000)];
        for (before, after) in [
            ("CONFIG SET", "v"),
            ("CONFIG SET maxmemory", ""),
            ("CONFIG GET", ""),
            ("FUNCTION", ""),
            ("FUNCTION LOAD", ""),
            ("FUNCTION DELETE", ""),
            ("FUNCTION LIST LIBRARYNAME", ""),
            ("SCRIPT", ""),
            ("CLIENT", ""),
            ("CLIENT SETNAME", ""),
            ("CLIENT KILL ID", ""),
            ("CLIENT SETINFO LIB-NAME", ""),
            ("HELLO 3 AUTH", "x"),
            ("AUTH", ""),
            ("PUBSUB", ""),
            ("OBJECT", "k"),
            ("XGROUP", "k"),
            ("SET k v", ""),
            ("", ""),
        ] {
            for transaction in [false, true] {
                let Ok(mut c) = TcpStream::connect(kv) else { continue };
                c.set_read_timeout(Some(patience(20))).unwrap();
                let n = before.split_whitespace().count() + 1 + usize::from(!after.is_empty());
                let mut head = if transaction { "MULTI\r\n" } else { "" }.to_string();
                head.push_str(&format!("*{n}\r\n"));
                for w in before.split_whitespace() {
                    head.push_str(&format!("${}\r\n{w}\r\n", w.len()));
                }
                head.push_str(&format!("${}\r\n", long.len()));
                let mut tail = "\r\n".to_string();
                if !after.is_empty() {
                    tail.push_str(&format!("${}\r\n{after}\r\n", after.len()));
                }
                let _ = c.write_all(head.as_bytes());
                let _ = c.write_all(&long);
                let _ = c.write_all(format!("{tail}EXEC\r\nQUIT\r\n").as_bytes());
                let mut said = Vec::new();
                let _ = c.take(1 << 20).read_to_end(&mut said);
                // (the server reads on after such a word: it answers `QUIT`)
                let on = if said.ends_with(b"+OK\r\n") { "kv" } else { "kv-error" };
                let first: String = String::from_utf8_lossy(&said).chars().take(80).collect();
                let (at, size) = (sent_from('@'), long.len());
                println!(
                    "  1/{} {at} {before} ({size} bytes): {on} {}",
                    t.part,
                    first.replace("\r\n", " ")
                );
            }
        }
    }),
    ("kv numbers and nested things that grow", |t| {
        if t.kv.is_none() {
            return;
        }
        let run = |code: String| t.redis(&[vec!["EVAL".into(), code, "0".into()]]);
        let n = t.n(3_000_000);
        run(format!(
            "local a = {{}} for i = 1, {n} do a[i] = i + 0.1234567891 end return #cjson.encode(a)"
        ));
        run(format!(
            "local a = {{}} for i = 1, {n} do a[i] = 1e300 * i end return cjson.encode(a)"
        ));
        let nested = |form: &str| {
            let all: Vec<String> = (0..t.n(700_000)).map(|k| form.replace('#', &k.to_string())).collect();
            format!("{{{}}}", all.join(","))
        };
        for form in ["\"k#\":{\"a\":{\"a\":1}}", "\"k#\":{}", "\"k#\":[{\"a\":1}]"] {
            let doc = nested(form);
            let cmd = |a: &[&str]| t.redis(&[a.iter().map(|x| x.to_string()).collect()]);
            cmd(&["JSON.SET", "j", "$", "{\"l\":[],\"z\":1}"]);
            cmd(&["JSON.MERGE", "j", "$", &doc]);
            cmd(&["JSON.MERGE", "j", "$.z", &doc]);
            cmd(&["JSON.ARRAPPEND", "j", "$.l", &doc]);
            cmd(&["JSON.ARRINSERT", "j", "$.l", "0", &doc]);
            cmd(&["DEL", "j"]);
        }
    }),
    ("kv entries of a stream that is shared", |t| {
        if t.kv.is_none() {
            return;
        }
        let text = "x".repeat(20_000);
        for part in 0..t.n(400).max(1) {
            let adds: Vec<Vec<String>> = (1..=20)
                .map(|k| words(&format!("XADD s {}-1 f {text}", part * 20 + k)))
                .collect();
            t.redis(&adds);
        }
        let mut del = words("XDEL s");
        del.extend((1..=t.n(400).max(1) * 20).step_by(3).map(|k| format!("{k}-1")));
        for change in [del, words("XTRIM s MAXLEN = 7"), words("XADD s MAXLEN = 7 * f v")] {
            t.redis(&[words("COPY s c REPLACE"), words("DEL c"), words("COPY s c")]);
            let of_c: Vec<String> = change
                .iter()
                .map(|w| if w == "s" { "c".into() } else { w.clone() })
                .collect();
            t.redis(&[of_c]);
        }
        t.redis(&[words("DEL s c")]);
    }),
    ("parts of the source by many patterns", |t| {
        let i = t.ix();
        let doc = map(900, |k| (format!("field{k}"), json!(k)));
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"dynamic": false}}));
        t.docs(&i, (0..2_000).map(|_| doc.clone()));
        for form in ["field#", "field#*", "*d#", "*i*l*#", "a.b.c#.*"] {
            let names: Vec<String> = (0..t.n(60_000)).map(|k| form.replace('#', &k.to_string())).collect();
            for source in [
                json!({"includes": names}),
                json!({"excludes": names}),
                json!({"includes": names, "excludes": names}),
            ] {
                t.json(
                    "POST",
                    &format!("/{i}/_search"),
                    json!({"size": 2_000, "_source": source}),
                );
            }
        }
        // (some more than are compared one by one)
        let names: Vec<String> = (0..60).map(|k| format!("*eld{k}*")).collect();
        t.ok("POST", &format!("/{i}/_search"), json!({"size": 100, "_source": names}));
        t.wipe(&i);
    }),
];

const CHILD: &str = "RYNTAR_TEST_ATTACK";
/// Nodes of the cluster the attack is made on; 0: a server that is no node.
const NODES: &str = "RYNTAR_TEST_NODES";
/// The first node again, over the files of the attack: the ports and the directory, as for [`PEER`].
const AGAIN: &str = "RYNTAR_TEST_AGAIN";
/// The second node: its port and that of the first.
const PEER: &str = "RYNTAR_TEST_PEER";

/// Whether the attack is one on the key-value store, which has most of the memory then. (The processes of an attack
/// have its name.)
fn of_kv() -> bool {
    std::env::var(CHILD).is_ok_and(|n| n.starts_with("kv "))
}

/// Whether the clients of the attack have to say who they are: `basic` of this test, with rights on some indices only.
fn signs_in() -> bool {
    std::env::var(CHILD).is_ok_and(|n| n.starts_with("signed in "))
}

/// `basic:of this test only`
const BASIC: &str = "Authorization: Basic YmFzaWM6b2YgdGhpcyB0ZXN0IG9ubHk=\r\n";

fn credentials() -> Vec<rdb_server::Credential> {
    use rdb_server::{Credential, Role};
    if !signs_in() {
        return vec![];
    }
    if std::env::var(CHILD).is_ok_and(|n| n.starts_with("signed in as admin")) {
        return vec![Credential::new("basic", "of this test only", Role::Admin)];
    }
    let patterns = (0..2_000)
        .map(|p| format!("none-{p}-*"))
        .chain(["i*".into(), "alive".into()]);
    vec![Credential::new("basic", "of this test only", Role::Monitor).on(Role::Admin, patterns)]
}

fn kv_config() -> KvConfig {
    KvConfig {
        addr: "127.0.0.1:0".into(),
        // (a node of a cluster keeps a journal in any case)
        persist: of_kv() || std::env::var(NODES).is_ok_and(|n| n != "0"),
        maxmemory: Some(if of_kv() { TOTAL / 8 * 5 } else { 64 << 20 }),
        ..KvConfig::default()
    }
}

fn config(dir: &std::path::Path) -> Config {
    Config {
        http_addr: "127.0.0.1:0".into(),
        data_dir: dir.join("data"),
        path_repo: vec![std::env::temp_dir().display().to_string()],
        slowlog_ms: Some(0),
        memory_limit: Some(if of_kv() { TOTAL / 4 * 3 } else { TOTAL / 4 }),
        threads: 2,
        credentials: credentials(),
        mcp: Some(McpConfig::default()),
        inference_hosts: vec!["127.0.0.1:*".into()],
        ..Config::default()
    }
}

/// Node `i` of those at `ports`, over the files in `dir`.
fn node(dir: &std::path::Path, ports: [u16; 2], i: usize) -> Config {
    let addr = |i: usize| format!("127.0.0.1:{}", ports[i]);
    Config {
        http_addr: addr(i),
        data_dir: dir.join(format!("n{i}")),
        cluster_secret: Some("a secret of this test only".into()),
        cluster: Some(ClusterConfig {
            masters: vec![("n0".into(), addr(0))],
            node_id: format!("n{i}"),
            advertise: Some(addr(i)),
            roles: if i == 0 {
                "master,data,coordinator"
            } else {
                "data,coordinator"
            }
            .into(),
            store: Some(format!("file://{}", dir.join("store").display())),
            ..ClusterConfig::default()
        }),
        kv: (!signs_in()).then(kv_config),
        // (what waits for the shards to move away waits for nothing here)
        drain_timeout: Duration::from_secs(1),
        ..config(dir)
    }
}

/// From here on the process has [`TOTAL`] bytes, and tells of work that takes much and cannot be refused.
fn little_memory() {
    // (as the program does it in a small container: a huge page would be charged whole for each part of it)
    #[cfg(target_os = "linux")]
    // SAFETY: sets an attribute of the process, no pointers involved
    unsafe {
        libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0)
    };
    rdb_server::pretend(TOTAL);
    CAP.store(TOTAL, Ordering::Relaxed);
    // (`WATCH`: megabytes; what `accounted.rs` holds against each other at small sizes shows at these with few)
    let few = std::env::var("WATCH").ok().filter(|n| !n.is_empty());
    let few = few.map(|n| n.parse::<usize>().expect("WATCH: a number of megabytes"));
    rdb_server::watch_unstoppable(few.map_or(TOTAL / 10, |n| n << 20));
}

/// Two ports and a directory, as [`PEER`] has them.
fn place(at: &str) -> ([u16; 2], std::path::PathBuf) {
    let mut at = at.splitn(3, ' ');
    let mut port = || at.next().and_then(|p| p.parse().ok()).expect("a port");
    let ports = [port(), port()];
    (ports, at.next().expect("a directory").into())
}

/// This program once more, as the process that `var` makes of it.
fn once_more(var: &str, value: &str) -> std::process::Command {
    let mut c = std::process::Command::new(std::env::current_exe().expect("this program"));
    c.args(["--exact", "no_request_ends_the_server", "--nocapture"])
        .env(var, value);
    c
}

/// Whether each index of `before` is there with all its documents (hashes of kv may still have been on their way).
fn has_all(now: &str, before: &str) -> bool {
    let counts = |s: &str| -> Vec<(String, u64)> {
        s.lines()
            .filter_map(|l| {
                let (name, n) = l.split_once(' ')?;
                Some((name.to_string(), n.trim().parse().ok()?))
            })
            .collect()
    };
    let now = counts(now);
    let had = counts(before);
    // (an index without a number was not open: it has lost what it had)
    assert_eq!(had.len(), before.lines().count(), "an index has no number: {before}");
    now.len() == had.len() && had.iter().all(|(name, n)| now.iter().any(|(o, m)| o == name && m >= n))
}

/// Waits until the server is a cluster of `nodes`; 0: it is none.
fn ready(server: &Server, nodes: usize, other: &mut Option<std::process::Child>, writes: bool) {
    // (this is a debug build with others beside it, and there may be a hundred shards)
    let end = Instant::now() + patience(240);
    let all = format!("\"number_of_data_nodes\":{nodes},");
    let mut said = String::new();
    if nodes == 0 {
        return;
    }
    loop {
        let path = "/_cluster/health?wait_for_status=yellow&timeout=5s";
        let (status, text) = target(server, 1).send("GET", path, "");
        if status == 200 && text.contains(&all) && !text.contains("\"status\":\"red\"") {
            // (and with `writes` this node takes the writes of keys: commands to one that only refuses them attack nothing)
            let kv = server
                .kv_addr()
                .map(|_| target(server, 1).redis(&[words("SET ready 1")]));
            said = kv.clone().unwrap_or_default();
            if !writes || kv.is_none_or(|a| a.starts_with("+OK")) {
                break;
            }
        }
        let ended = other.as_mut().and_then(|o| o.try_wait().expect("the second node"));
        assert!(ended.is_none(), "the second node ended: {ended:?}");
        assert!(Instant::now() < end, "no cluster: {said:.200} {text}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn target(server: &Server, part: usize) -> Target {
    Target {
        http: server.addr(),
        kv: server.kv_addr(),
        part,
        label: String::new(),
        prepares: false,
    }
}

/// Ends the process if it does not get on: a server that hangs fails, too.
fn watched() {
    rdb_common::thread::spawn(|| {
        std::thread::sleep(patience(600));
        eprintln!("the attack takes more than its {} s", patience(600).as_secs());
        std::process::abort();
    });
}

/// As many connections as the system lets the process have: both ends of each are here.
fn many_files() {
    #[cfg(unix)]
    // SAFETY: both calls get a pointer to a struct that is here while they run
    unsafe {
        let mut l: libc::rlimit = std::mem::zeroed();
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut l) == 0 {
            // (macOS takes no more than this where there is no limit)
            l.rlim_cur = l
                .rlim_max
                .min(if cfg!(target_os = "macos") { 10_240 } else { 65_536 })
                .max(l.rlim_cur);
            libc::setrlimit(libc::RLIMIT_NOFILE, &l);
        }
    }
}

/// The sizes an attack has: one of so many parts of the full one. (What is asked of a cluster takes longer.)
fn sizes(nodes: usize) -> &'static [usize] {
    match nodes {
        0 => &[1024, 256, 64, 32, 16, 8, 4, 3, 2, 1],
        _ => &[256, 32, 8, 3, 1],
    }
}

/// The keys that were written after each size of the attack, and what they have: those of them that are there.
fn marks(server: &Server, nodes: usize) -> String {
    if !(of_kv() || nodes > 0) || server.kv_addr().is_none() {
        return String::new();
    }
    let asked: Vec<_> = sizes(nodes).iter().map(|p| words(&format!("GET alive:{p}"))).collect();
    target(server, 1).redis(&asked)
}

/// The process of the first node after the attack: it has all that was there.
fn again(at: &str, nodes: usize) {
    watched();
    many_files();
    let (ports, dir) = place(at);
    little_memory();
    rdb_server::watch_unstoppable(0);
    let server = Server::builder(node(&dir, ports, 0)).start().expect("start");
    ready(&server, nodes, &mut None, nodes == 1);
    let before = std::fs::read_to_string(dir.join("before")).expect("the answer before");
    let keys = std::fs::read_to_string(dir.join("keys")).expect("the keys before");
    // (a node that starts again says that it is ready some time before its shards are)
    // (one shard after the other is given to it, each with all the aliases there are)
    let end = Instant::now() + patience(120);
    loop {
        let (now, has) = (target(&server, 1).all(), marks(&server, nodes));
        if has_all(&now, &before) && has == keys {
            break;
        }
        assert!(Instant::now() < end, "it had {before} {keys} and has {now} {has}");
        std::thread::sleep(Duration::from_millis(200));
    }
    std::process::exit(0);
}

/// The process of the second node: it ends with the one that started it.
fn peer(at: &str) {
    let (ports, dir) = place(at);
    little_memory();
    let _server = Server::builder(node(&dir, ports, 1)).start().expect("start");
    let _ = std::io::stdin().read_to_end(&mut Vec::new());
    std::process::exit(0);
}

/// So many seconds, times `PATIENCE`: for slower machines.
fn patience(secs: u64) -> Duration {
    let times = std::env::var("PATIENCE").map_or(1, |n| n.parse().expect("a number"));
    Duration::from_secs(secs * times)
}

/// The process of one attack.
fn attacked(name: &str, nodes: usize) {
    let attack = ATTACKS.iter().find(|a| a.0 == name).expect("an attack").1;
    watched();
    many_files();
    let dir = std::env::temp_dir().join(format!("ryntar-memory-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("store")).expect("a directory");
    // (not from the range out of which the system numbers outgoing connections: such a port may be taken by
    // any connection between this check and the start of the node)
    let mut free = (0..22_528u32)
        .map(|n| (10_240 + std::process::id().wrapping_mul(97).wrapping_add(n) % 22_528) as u16)
        .filter(|port| std::net::TcpListener::bind(("127.0.0.1", *port)).is_ok());
    let ports = [0; 2].map(|_| free.next().expect("a free port"));
    little_memory();
    let start = || {
        let config = match nodes {
            0 => Config {
                kv: (!signs_in()).then(kv_config),
                ..config(&dir)
            },
            _ => node(&dir, ports, 0),
        };
        Server::builder(config).start().expect("start")
    };
    let server = start();
    let at = format!("{} {} {}", ports[0], ports[1], dir.display());
    if nodes > 1 {
        // (the first node there is becomes the one that takes the writes of keys)
        ready(&server, 1, &mut None, true);
    }
    let mut other = (nodes > 1).then(|| {
        let mut c = once_more(PEER, &at);
        c.stdin(std::process::Stdio::piped());
        c.spawn().expect("the second node")
    });
    ready(&server, nodes, &mut other, true);
    for &part in sizes(nodes) {
        let t = target(&server, part);
        let start = Instant::now();
        PEAK.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
        println!("{BEGIN}");
        attack(&t);
        println!("{END}");
        // it still works, for others too
        t.ok("PUT", &format!("/alive/_doc/{part}?refresh=true"), json!({"n": part}));
        // (what the attack left may fill the memory of the keys: then this one is not taken)
        t.redis(&[words(&format!("SET alive:{part} {part}"))]);
        assert!(
            !OVER.load(Ordering::Relaxed),
            "the process asked for more than its {} MB",
            TOTAL >> 20
        );
        let peak = PEAK.load(Ordering::Relaxed) >> 20;
        println!("1/{part}: at most {peak} MB, {} ms", start.elapsed().as_millis());
        if let Some(o) = &mut other {
            let ended = o.try_wait().expect("the second node");
            assert!(ended.is_none(), "the second node ended: {ended:?}");
        }
    }
    // it starts again with the same memory, and all it accepted is there
    // (hashes are still on their way to their index)
    let mut before = target(&server, 1).all();
    loop {
        std::thread::sleep(Duration::from_millis(700));
        let now = target(&server, 1).all();
        if std::mem::replace(&mut before, now) == before {
            break;
        }
    }
    assert!(before.contains("alive"), "{before}");
    let keys = marks(&server, nodes);
    // (a node alone has all it accepted in its journal: it goes without a word, and the test starts it again)
    if nodes == 1 {
        std::fs::write(dir.join("before"), before).expect("a file");
        std::fs::write(dir.join("keys"), keys).expect("a file");
        // (the journal of the keys is written once in a second)
        std::thread::sleep(Duration::from_secs(2));
        println!("{KILLED}{at}");
        std::mem::forget(server);
        std::process::exit(0);
    }
    server.shutdown().expect("a clean end");
    // (nothing may refuse what was accepted)
    rdb_server::watch_unstoppable(0);
    if nodes == 0 {
        let server = start();
        let (now, has) = (target(&server, 1).all(), marks(&server, nodes));
        assert!(
            has_all(&now, &before) && has == keys,
            "it had {before} {keys} and has {now} {has}"
        );
    } else {
        // (a process is a node only once)
        std::fs::write(dir.join("before"), before).expect("a file");
        std::fs::write(dir.join("keys"), keys).expect("a file");
        let mut c = once_more(AGAIN, &at);
        let ended = c.env(NODES, nodes.to_string()).status().expect("the first node");
        assert!(ended.success(), "the first node does not start again: {ended}");
    }
    if let Some(mut o) = other {
        drop(o.stdin.take());
        let _ = o.wait();
    }
    let _ = std::fs::remove_dir_all(&dir);
    std::process::exit(0);
}

/// Around the requests of the attack itself.
const BEGIN: &str = "--- the attack";
const END: &str = "--- its end";
/// The node has ended without a shutdown; where it was, as for [`AGAIN`].
const KILLED: &str = "--- killed ";
/// The server has closed a connection it had answers for.
const CLOSED: &str = "--- closed";

/// The answers to the requests of an attack: how many of each status.
fn answers(text: &str) -> String {
    let mut n = std::collections::BTreeMap::new();
    let mut own = false;
    for l in text.lines() {
        own = (own || l == BEGIN) && l != END;
        // (what it only prepares says nothing)
        let prepares = l.split_whitespace().nth(1).is_some_and(|from| from.starts_with('='));
        if !own || !l.contains(" bytes): ") || prepares || l.contains(" DELETE /") {
            continue;
        }
        let status = l.split(" bytes): ").nth(1).and_then(|s| s.split(' ').next());
        *n.entry(status.unwrap_or("?")).or_insert(0) += 1;
    }
    n.iter()
        .map(|(s, n)| format!("{n} x {s}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The requests of the attack itself: size, place and kind, and what was said.
fn attacks(text: &str) -> impl Iterator<Item = (&str, &str, &str, &str)> {
    let mut own = false;
    text.lines().filter_map(move |l| {
        own = (own || l == BEGIN) && l != END;
        let (request, said) = l.split_once(" bytes): ").filter(|_| own)?;
        let mut words = request.split_whitespace();
        let (size, from) = (words.next()?, words.next()?);
        let first = words.next().unwrap_or("");
        // (whether it still works is no attack)
        let service = matches!(first, "PING" | "DEL" | "FLUSHALL") || first == "SET" && words.next() == Some("small");
        (from.starts_with('@') && !service).then_some((size, from, first, said))
    })
}

/// Whether the smallest attack was one request at least that the server did: one whose every request is refused for want
/// of memory shows nothing of what the requests would take. One whose smallest is too much for a limit shows that limit.
fn did_some(text: &str) -> bool {
    let mut smallest = attacks(text)
        .filter(|a| ["1/1024", "1/256"].contains(&a.0) && a.2 != "DELETE")
        .peekable();
    // (every request of some has to work)
    smallest.peek().is_none()
        || smallest
            .any(|(_, _, _, said)| done(said) || said.starts_with("kv ") || said.starts_with("400") && of_limit(said))
}

/// Whether the server did what it was asked for. (Some answers have the errors in them.)
fn done(said: &str) -> bool {
    // (one that failed on a shard, or is not valid, was not done; for want of memory it was)
    let failed =
        said.contains("\"failures\":[{") && !said.contains("\"status\":429") && !said.contains("circuit_breaking")
            || said.contains("\"valid\":false");
    said.starts_with('2')
        && !failed
        && !(said.contains("\"error\":{") && !said.contains("\"status\":2") && !said.contains("\"_shards\":"))
}

/// Whether an answer says that something is more than a limit.
fn of_limit(answer: &str) -> bool {
    if MEANT.iter().any(|m| answer.contains(m)) {
        return true;
    }
    let a = answer.to_lowercase();
    // (these say what else may stand there, or repeat a name)
    let form = [
        "mismatched input",
        "unknown setting",
        "unknown field",
        "does not support more than",
        "too few",
    ];
    [
        "limit",
        "too ",
        "larg",
        "longer",
        "exceed",
        "at most",
        "more than",
        "maximum",
        "max_",
    ]
    .iter()
    .any(|w| a.contains(w))
        && !form.iter().any(|w| a.contains(w))
}

/// The requests of an attack, by their place in this file, of which none was done or refused for a limit or for want of
/// memory: they attack nothing, whatever the others do.
fn formless_kinds(text: &str) -> Vec<String> {
    let mut kinds: std::collections::BTreeMap<String, (bool, &str)> = Default::default();
    for (_, from, first, said) in attacks(text) {
        let good = match said.starts_with("kv") {
            true => {
                !said.starts_with("kv-error") && !said.starts_with("kv-closed")
                    || MEANT.iter().any(|m| said.contains(m))
            }
            false => {
                done(said)
                    || said.starts_with("429")
                    || said.starts_with("413")
                    || said.contains("circuit_breaking_exception")
                    || of_limit(said)
                    // (what is asked for or removed may not be there: what was to make it is another kind)
                    || matches!(first, "GET" | "DELETE") && said.starts_with("404")
            }
        };
        let k = kinds.entry(format!("{from} {first}")).or_insert((false, said));
        k.0 |= good;
    }
    let short = |s: &str| s.chars().take(300).collect::<String>();
    kinds
        .into_iter()
        .filter(|k| !k.1 .0)
        .map(|(k, (_, said))| format!("{k}: {}", short(said)))
        .collect()
}

/// What an attack is refused for on purpose: to say so is the work.
const MEANT: &[&str] = &[
    // (names that no tool and no method of the program interface has)
    "\"code\":-32601",
    "\"code\":-32602",
    "Provided Grok expressions do not match field value",
    " problems\\nline 1:8: ",
    "only write ops with an op_type of create are allowed in data streams",
    "failed to parse: root must be an object",
    "that has not encountered an error when running a Lifecycle Policy",
    "NOSCRIPT No matching script",
    "ERR Function not found",
    // (a name that is long, of which the error has the beginning)
    "ERR unknown subcommand 'nnnnnnnn",
    "ERR Library not found",
    "unfinished string near",
    "stack_overflow_error",
    "self-referencing",
    // (what a script gives back that cannot be shown, and what it asks of it: it is there by then)
    "cannot write xcontent for unknown value of type class",
    "as the key of a map or in a set",
    "ERR unknown subcommand '\u{e9}",
    "wrong number of arguments for 'nnnnnnnn",
    "ERR unknown command 'nnnnnnnn",
];

/// Attacks that a limit refuses in every size.
const ALWAYS_REFUSED: &[&str] = &["kv a small write after refused ones"];

/// Some attacks at a time: each may take [`TOTAL`].
const SIDE_BY_SIDE: usize = 6;

/// Attacks with many connections, or much that waits in them, come after the others and each alone (parts of names): they
/// use up the network buffers of the system, and nothing that runs beside them can connect then.
const ALONE: &[&str] = &[
    "kv many clients",
    "kv connections that had many replies",
    "kv prefixes and keys that begin alike",
    "kv commands that wait",
    "kv lines of short words after a pause",
    "kv replies of what a client has set",
    "kv what stands before a wait",
    "kv many small things that stay",
    "kv many empty things in a document",
    "kv changes that many search indexes are told of",
    "kv clients that wait and are told of long keys",
    "kv keys of an index that go at once",
    "that wait",
    "kv links of many replicas",
    "kv commands that do not end",
];

#[test]
fn no_request_ends_the_server() {
    if let Ok(at) = std::env::var(PEER) {
        peer(&at);
    }
    let nodes = std::env::var(NODES).map_or(0, |n| n.parse().expect("a number"));
    if let Ok(at) = std::env::var(AGAIN) {
        again(&at, nodes);
    }
    if let Ok(name) = std::env::var(CHILD) {
        attacked(&name, nodes);
    }
    attack(0, SIDE_BY_SIDE);
}

#[test]
fn no_request_ends_a_node() {
    attack(1, SIDE_BY_SIDE);
}

/// Where the first report is of memory that was taken and not asked for.
fn unasked(err: &str) -> Option<usize> {
    // (what waits for the journal and for the replicas has a limit of its own, for all commands together; and the thread
    // that lets clients in never ends, while they and what it made for them do)
    let limited = |report: &str| {
        let first = report.lines().next().unwrap_or("");
        first.contains("`http-accept`")
            || report.contains("<rdb_kv::aof::Aof>::append")
            || report.contains("<rdb_kv::repl::Pieces")
    };
    let starts: Vec<usize> = err.match_indices(rdb_server::UNSTOPPABLE).map(|m| m.0).collect();
    let end = |k: usize| starts.get(k + 1).copied().unwrap_or(err.len());
    (0..starts.len())
        .find(|k| !limited(&err[starts[*k]..end(*k)]))
        .map(|k| starts[k])
}

#[test]
fn no_request_ends_one_of_two_nodes() {
    attack(2, SIDE_BY_SIDE * 2 / 3);
}

/// The folder of one attack for its temporary files.
struct Own(std::path::PathBuf);

impl Own {
    fn new() -> Own {
        static MADE: AtomicUsize = AtomicUsize::new(0);
        let n = MADE.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("ryntar-memory-of-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a directory");
        Own(dir)
    }
}

impl Drop for Own {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Every attack on a server, or a cluster of `nodes`.
fn attack(nodes: usize, side_by_side: usize) {
    static ONE: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _one = ONE.lock().unwrap_or_else(|p| p.into_inner());
    let asked = std::env::var("NODES").unwrap_or_default();
    let asked: Vec<&str> = asked.split(',').filter(|n| !n.is_empty()).collect();
    assert!(asked.iter().all(|n| ["0", "1", "2"].contains(n)), "NODES is {asked:?}");
    if !asked.is_empty() && !asked.contains(&nodes.to_string().as_str()) {
        return;
    }
    let only = std::env::var("ATTACK").unwrap_or_default();
    // (parts of names, with `|` between them)
    let list: Vec<&str> = ATTACKS
        .iter()
        .map(|a| a.0)
        .filter(|n| only.split('|').any(|o| n.contains(o)))
        .collect();
    assert!(!list.is_empty(), "no attack is named [{only}]");
    // (`2/4`: the second of four parts, which together are all of them: each on a machine of its own)
    let part = std::env::var("PART").unwrap_or_else(|_| "1/1".into());
    let (k, of) = part.split_once('/').expect("PART as 2/4");
    let (k, of): (usize, usize) = (k.parse().expect("a number"), of.parse().expect("a number"));
    assert!((1..=of).contains(&k), "PART is [{part}]");
    let list: Vec<&str> = list.into_iter().skip(k - 1).step_by(of).collect();
    if list.is_empty() {
        println!("none   {nodes}: there are fewer attacks than parts, and none for the part {part}");
    }
    let side_by_side = std::env::var("SIDE").map_or(side_by_side, |n| n.parse().expect("a number"));
    assert!(side_by_side > 0, "SIDE is 0: nothing would run");
    let failed = std::sync::Mutex::new(Vec::new());
    let (alone, together): (Vec<&str>, Vec<&str>) = list.iter().partition(|n| ALONE.iter().any(|a| n.contains(a)));
    for (list, side_by_side) in [(together, side_by_side), (alone, 1)] {
        let next = AtomicUsize::new(0);
        rdb_common::thread::scope(|s| {
            for _ in 0..side_by_side {
                s.spawn(|| {
                    while let Some(name) = list.get(next.fetch_add(1, Ordering::Relaxed)) {
                        if side_by_side == 1 && cfg!(target_os = "macos") {
                            // (the buffers of closed connections come back after some time)
                            std::thread::sleep(Duration::from_secs(20));
                        }
                        let start = Instant::now();
                        // (what an attack that ends its process leaves goes with this folder)
                        let own = Own::new();
                        let out = once_more(CHILD, name)
                            .env("TMPDIR", &own.0)
                            .env(NODES, nodes.to_string())
                            .output()
                            .expect("a process");
                        let text = String::from_utf8_lossy(&out.stdout);
                        let mut err = String::from_utf8_lossy(&out.stderr).into_owned();
                        let mut started_again = true;
                        if let Some(at) = text.lines().find_map(|l| l.strip_prefix(KILLED)) {
                            let c = once_more(AGAIN, at)
                                .env(NODES, nodes.to_string())
                                // (it is the same server, with the same memory)
                                .env(CHILD, name)
                                .output()
                                .expect("the node");
                            started_again = c.status.success();
                            if !started_again {
                                err.push_str(&format!("the node does not start again: {}\n", c.status));
                            }
                            err.push_str(&String::from_utf8_lossy(&c.stderr));
                            let _ = std::fs::remove_dir_all(place(at).1);
                        }
                        let took = start.elapsed().as_secs();
                        let told = unasked(&err).is_some();
                        let said = answers(&text);
                        // (an attack whose every request is refused for its form attacks nothing; one that a limit refuses in
                        // every size has shown that)
                        let formless = !said.is_empty()
                            && said
                                .split(", ")
                                .all(|a| a.ends_with("x 400") || a.ends_with("x kv-error"))
                            && !text.lines().any(|l| {
                                let why = l
                                    .split_once(" bytes): 400 ")
                                    .or_else(|| l.split_once(" bytes): kv-error "));
                                why.is_some_and(|(_, a)| of_limit(a))
                            });
                        let kinds = formless_kinds(&text);
                        if !kinds.is_empty() {
                            println!(
                                "       refused for their form in every size:\n         {}",
                                kinds.join("\n         ")
                            );
                        }
                        // (one in a thread ends only that)
                        let idle = !said.is_empty() && !did_some(&text) && !ALWAYS_REFUSED.contains(name);
                        if idle {
                            println!("       nothing was done in the smallest size");
                        }
                        let silent = text.contains(CLOSED) && !err.contains("memory is short: connections");
                        if silent {
                            println!("       a connection was closed, and nothing says why");
                        }
                        let good = out.status.success()
                            && !silent
                            && kinds.is_empty()
                            && started_again
                            && !told
                            && !formless
                            && !idle
                            && !err.contains("panicked at");
                        let name = &format!("{nodes}: {name}");
                        if good && said.is_empty() {
                            println!("none   {name} ({took} s): it attacked nothing");
                        } else if good {
                            println!("ok     {name} ({took} s): {said}");
                        } else {
                            println!("FAILED {name} ({took} s): {}", out.status);
                            failed.lock().unwrap().push(name.to_string());
                        }
                        // (a request that is refused for its form attacks nothing)
                        for l in text
                            .lines()
                            .filter(|l| l.contains(" bytes): 400 ") || l.starts_with("  slow"))
                        {
                            let (request, answer) = l.split_once(" bytes): 400 ").unwrap_or((l, ""));
                            // (the last reason is the one of the part that failed)
                            let why = answer.rsplit("\"reason\":\"").next().unwrap_or(answer);
                            println!("       {request}): {}", why.chars().take(160).collect::<String>());
                        }
                        if !good || !only.is_empty() {
                            let last = |t: &str, n: usize| {
                                let l: Vec<&str> = t.lines().filter(|l| !l.starts_with('{')).collect();
                                l[l.len().saturating_sub(n)..].join("\n")
                            };
                            println!("{}\n{}\n", last(&text, 40), last(&err, 40));
                            // (each process of the attack may have ended with one)
                            for (at, _) in err.match_indices("panicked at") {
                                println!(
                                    "PANIC {}",
                                    err[at..]
                                        .lines()
                                        .take(6)
                                        .collect::<Vec<_>>()
                                        .join("\n")
                                        .chars()
                                        .take(1500)
                                        .collect::<String>()
                                );
                            }
                            // (where the first of it was)
                            let at = unasked(&err).unwrap_or(err.len());
                            println!("{}", err[at..].lines().take(90).collect::<Vec<_>>().join("\n"));
                        }
                    }
                });
            }
        });
    }
    let failed = failed.into_inner().unwrap();
    assert!(failed.is_empty(), "these ended the server: {failed:?}");
}
