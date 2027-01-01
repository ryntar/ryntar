//! The commands that are not in the table of [`crate::cmd`]: about the connection, the server and the scripts.
use crate::cmd::Counts;
use crate::resp::Reply;

pub struct Other {
    pub name: &'static str,
    /// As in [`crate::cmd::Spec`].
    pub arity: i32,
    /// Its first and last key and the step between them.
    keys: [i64; 3],
    flags: &'static [&'static str],
    pub counts: Counts,
}

const fn one(name: &'static str, arity: i32, flags: &'static [&'static str]) -> Other {
    Other {
        name,
        arity,
        keys: [0; 3],
        flags,
        counts: Counts::new(),
    }
}

const FAST: &[&str] = &["loading", "stale", "fast"];
const ADMIN: &[&str] = &["admin", "noscript", "loading", "stale"];
const PUBSUB: &[&str] = &["pubsub", "noscript", "loading", "stale"];
const SCRIPT: &[&str] = &["noscript", "stale", "movablekeys"];
/// Of the connection itself: it runs at once within `MULTI`, too.
const MULTI: &[&str] = &["noscript", "loading", "stale", "fast", "allow_busy"];

pub static ALL: [Other; 44] = [
    one("asking", 1, FAST),
    one("auth", -2, &["noscript", "loading", "stale", "fast", "no_auth"]),
    one("bgrewriteaof", 1, ADMIN),
    one("bgsave", -1, ADMIN),
    one("client", -2, ADMIN),
    one("cluster", -2, FAST),
    one("command", -1, FAST),
    one("config", -2, ADMIN),
    one("discard", 1, MULTI),
    one("echo", 2, FAST),
    one("eval", -3, SCRIPT),
    one("eval_ro", -3, SCRIPT),
    one("evalsha", -3, SCRIPT),
    one("evalsha_ro", -3, SCRIPT),
    one("exec", 1, MULTI),
    one("fcall", -3, SCRIPT),
    one("fcall_ro", -3, SCRIPT),
    one("function", -2, &["noscript"]),
    one("hello", -1, &["noscript", "loading", "stale", "fast", "no_auth"]),
    one("info", -1, &["loading", "stale"]),
    one("lastsave", 1, FAST),
    one("memory", -2, &["readonly"]),
    one("multi", 1, MULTI),
    one("ping", -1, &["fast"]),
    one("psubscribe", -2, PUBSUB),
    one("publish", 3, &["pubsub", "loading", "stale", "fast"]),
    one("pubsub", -2, PUBSUB),
    one("punsubscribe", -1, PUBSUB),
    one("quit", -1, MULTI),
    one("readonly", 1, FAST),
    one("readwrite", 1, FAST),
    one("reset", 1, MULTI),
    one("save", 1, ADMIN),
    one("script", -2, &["noscript"]),
    one("select", 2, FAST),
    one("sentinel", -2, ADMIN),
    one("slowlog", -2, ADMIN),
    one("subscribe", -2, PUBSUB),
    one("time", 1, FAST),
    one("unsubscribe", -1, PUBSUB),
    one("unwatch", 1, MULTI),
    one("wait", 3, &["blocking"]),
    one("waitaof", 4, &["blocking"]),
    Other {
        keys: [1, -1, 1],
        ..one("watch", -2, MULTI)
    },
];

pub fn of(name: &str) -> Option<&'static Other> {
    ALL.iter().find(|o| o.name == name)
}

impl Other {
    /// Whether it may have `n` arguments, its name among them.
    pub fn takes(&self, n: usize) -> bool {
        match self.arity {
            a if a >= 0 => n == a as usize,
            a => n >= a.unsigned_abs() as usize,
        }
    }

    /// Whether it may stand in a transaction.
    pub fn queued(&self) -> bool {
        !matches!(self.name, "discard" | "exec" | "multi" | "quit" | "reset" | "watch")
    }

    /// As `COMMAND INFO` tells it.
    pub fn entry(&self) -> Reply {
        let flags = self.flags.iter().map(|f| Reply::Simple(f.to_string())).collect();
        let mut all = vec![Reply::str(self.name), Reply::Int(self.arity as i64), Reply::Set(flags)];
        all.extend(self.keys.map(Reply::Int));
        all.extend([Reply::Set(vec![]), Reply::Set(vec![])]);
        all.extend([Reply::Array(vec![]), Reply::Array(vec![])]);
        Reply::Array(all)
    }
}
