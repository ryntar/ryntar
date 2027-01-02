//! `SLOWLOG`: the commands that took long, the latest of them.
use crate::resp::Reply;
use crate::types::Bytes;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering::Relaxed};
use std::sync::Mutex;

/// `slowlog-log-slower-than`: microseconds; below 0 none is noted.
pub static SLOWER: AtomicI64 = AtomicI64::new(10_000);
/// `slowlog-max-len`.
pub static MOST: AtomicUsize = AtomicUsize::new(128);
/// As many are kept whatever is set: each has a part of its arguments.
const LIMIT: usize = 10_000;

struct Entry {
    id: i64,
    at: i64,
    us: u64,
    argv: Vec<Bytes>,
    addr: String,
    name: String,
}

#[derive(Default)]
pub struct Slowlog(Mutex<(i64, VecDeque<Entry>)>);

/// Whether a command that took `us` microseconds is noted.
pub fn is_slow(us: u64) -> bool {
    let most = SLOWER.load(Relaxed);
    most >= 0 && us >= most as u64
}

impl Slowlog {
    /// `who`: the address and the name of the client.
    pub fn note(&self, argv: &[Bytes], us: u64, who: (String, String)) {
        let argv = crate::script::shown(argv);
        let mut g = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let id = g.0;
        g.0 += 1;
        g.1.push_front(Entry {
            id,
            at: crate::now_ms() / 1000,
            us,
            argv,
            addr: who.0,
            name: who.1,
        });
        g.1.truncate(MOST.load(Relaxed).min(LIMIT));
    }

    pub fn command(&self, a: &[Bytes]) -> Reply {
        let sub = a.get(1).map(|x| crate::cmd::word(x)).unwrap_or_default();
        let mut g = self.0.lock().unwrap_or_else(|p| p.into_inner());
        match sub.as_str() {
            "get" if a.len() <= 3 => {
                let n = match a.get(2).map(|n| crate::num::parse_i64(n)) {
                    None => 10,
                    Some(Some(-1)) => usize::MAX,
                    Some(Some(n)) if n >= 0 => n as usize,
                    _ => return Reply::err("ERR count should be greater than or equal to -1"),
                };
                let one = |e: &Entry| {
                    Reply::Array(vec![
                        Reply::Int(e.id),
                        Reply::Int(e.at),
                        Reply::Int(e.us as i64),
                        Reply::bulks(e.argv.iter().cloned()),
                        Reply::str(&e.addr),
                        Reply::str(&e.name),
                    ])
                };
                Reply::Array(g.1.iter().take(n).map(one).collect())
            }
            "len" if a.len() == 2 => Reply::Int(g.1.len() as i64),
            "reset" if a.len() == 2 => {
                g.1.clear();
                Reply::Ok
            }
            "help" => crate::help(&[
                "SLOWLOG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "GET [<count>]",
                "LEN",
                "RESET",
                "HELP",
            ]),
            "get" | "len" | "reset" => crate::cmd::wrong_args(&format!("slowlog|{sub}")),
            _ => Reply::err(format!("ERR unknown subcommand '{sub}'. Try SLOWLOG HELP.")),
        }
    }
}
