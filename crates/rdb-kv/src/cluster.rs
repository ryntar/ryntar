//! Keys spread over shards by hash slot, as in Redis Cluster: 16384 slots, a key's slot is the CRC16 of the
//! key (or of its `{hash tag}`) modulo 16384. Each shard has a primary and replicas and owns ranges of slots.
//! A node answers a command whose keys are in a slot of another shard with `-MOVED slot host:port`, and one
//! whose keys are in several slots with `-CROSSSLOT`, so Redis Cluster clients find the node of each key.
//! The view (shards, their slots and nodes) is set by whoever runs the nodes: the cluster of ryntar, or
//! `KV_CLUSTER` for the kv-server example.
use crate::resp::Reply;
use std::sync::atomic::Ordering;

pub const SLOTS: u16 = 16384;

/// CRC16-CCITT (XModem), the one of Redis Cluster.
fn crc16(b: &[u8]) -> u16 {
    const TABLE: [u16; 256] = {
        let mut t = [0u16; 256];
        let mut i = 0;
        while i < 256 {
            let mut crc = (i as u16) << 8;
            let mut k = 0;
            while k < 8 {
                crc = if crc & 0x8000 != 0 {
                    (crc << 1) ^ 0x1021
                } else {
                    crc << 1
                };
                k += 1;
            }
            t[i] = crc;
            i += 1;
        }
        t
    };
    b.iter()
        .fold(0, |crc, &x| (crc << 8) ^ TABLE[((crc >> 8) as u8 ^ x) as usize])
}

/// The slot of a key: of the part between the first `{` and the next `}` when that part is not empty.
pub fn slot(key: &[u8]) -> u16 {
    let k = match key.iter().position(|&c| c == b'{') {
        Some(s) => match key[s + 1..].iter().position(|&c| c == b'}') {
            Some(e) if e > 0 => &key[s + 1..s + 1 + e],
            _ => key,
        },
        None => key,
    };
    crc16(k) % SLOTS
}

#[derive(Clone, Debug, PartialEq)]
pub struct Node {
    /// 40 characters, as Redis's node ids.
    pub id: String,
    pub host: String,
    pub port: u16,
    /// Replication offset as last known (CLUSTER SHARDS).
    pub offset: u64,
}

impl Node {
    /// To connect to: an address of IPv6 stands in brackets there.
    pub fn addr(&self) -> String {
        match self.host.contains(':') {
            true => format!("[{}]:{}", self.host, self.port),
            false => format!("{}:{}", self.host, self.port),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Shard {
    /// Inclusive ranges.
    pub slots: Vec<(u16, u16)>,
    /// The primary first; None when the shard has none now (being chosen).
    pub primary: Option<Node>,
    pub replicas: Vec<Node>,
}

impl Shard {
    pub fn owns(&self, s: u16) -> bool {
        self.slots.iter().any(|&(a, b)| a <= s && s <= b)
    }
    pub(crate) fn nodes(&self) -> impl Iterator<Item = (&Node, bool)> {
        self.primary
            .iter()
            .map(|n| (n, true))
            .chain(self.replicas.iter().map(|n| (n, false)))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct View {
    pub shards: Vec<Shard>,
    /// This node's id.
    pub me: String,
    pub epoch: u64,
    /// Nodes in no shard (proxies): they get published messages too.
    pub extra: Vec<Node>,
}

/// Where a command goes.
pub enum Route {
    Here,
    Moved(u16, String),
    Cross,
    Down,
}

impl View {
    /// Whether `addr` is that of a node of the cluster.
    pub fn knows(&self, addr: &str) -> bool {
        let of_shards = self.shards.iter().flat_map(|s| s.nodes()).map(|(n, _)| n);
        of_shards.chain(&self.extra).any(|n| n.addr() == addr)
    }
    pub fn owner(&self, s: u16) -> Option<&Shard> {
        self.shards.iter().find(|sh| sh.owns(s))
    }
    pub fn mine(&self) -> Option<&Shard> {
        self.shards.iter().find(|sh| sh.nodes().any(|(n, _)| n.id == self.me))
    }
    fn me_node(&self) -> Option<(&Node, bool)> {
        self.shards
            .iter()
            .flat_map(|sh| sh.nodes())
            .find(|(n, _)| n.id == self.me)
    }
    pub fn am_primary(&self) -> bool {
        self.me_node().is_some_and(|(_, p)| p)
    }

    /// Where a command with keys in `slots` goes: here, or the primary of the shard of the slot; a replica
    /// keeps reads when the client asked READONLY.
    pub fn route(&self, slots: &[u16], write: bool, readonly: bool) -> Route {
        let Some(&s) = slots.first() else { return Route::Here };
        if slots.iter().any(|&x| x != s) {
            return Route::Cross;
        }
        let Some(owner) = self.owner(s) else { return Route::Down };
        let here = owner.nodes().find(|(n, _)| n.id == self.me);
        match here {
            Some((_, true)) => Route::Here,
            Some((_, false)) if readonly && !write => Route::Here,
            _ => match &owner.primary {
                Some(p) => Route::Moved(s, p.addr()),
                None => Route::Down,
            },
        }
    }

    /// From JSON: `{"me": id, "epoch": n, "shards": [{"slots": [[0, 8191]], "nodes": [{"id", "host",
    /// "port", "primary": bool}]}]}`.
    pub fn from_json(v: &serde_json::Value) -> Option<View> {
        let node = |n: &serde_json::Value| {
            Some(Node {
                id: n["id"].as_str()?.to_string(),
                host: n["host"].as_str()?.to_string(),
                port: u16::try_from(n["port"].as_u64()?).ok()?,
                offset: n["offset"].as_u64().unwrap_or(0),
            })
        };
        let me = v["me"].as_str()?.to_string();
        let epoch = v["epoch"].as_u64().unwrap_or(1);
        let mut shards = Vec::new();
        for s in v["shards"].as_array()? {
            let slots = s["slots"]
                .as_array()?
                .iter()
                .map(|r| {
                    let of = |i: usize| u16::try_from(r[i].as_u64()?).ok().filter(|x| *x < SLOTS);
                    let (from, to) = (of(0)?, of(1)?);
                    (from <= to).then_some((from, to))
                })
                .collect::<Option<_>>()?;
            let (mut primary, mut replicas) = (None, Vec::new());
            for n in s["nodes"].as_array()? {
                let node = node(n)?;
                if n["primary"].as_bool().unwrap_or(false) && primary.is_none() {
                    primary = Some(node);
                } else {
                    replicas.push(node);
                }
            }
            shards.push(Shard {
                slots,
                primary,
                replicas,
            });
        }
        let extra = match v["extra"].as_array() {
            Some(a) => a.iter().map(node).collect::<Option<_>>()?,
            None => Vec::new(),
        };
        Some(View {
            shards,
            me,
            epoch,
            extra,
        })
    }
}

/// A node id of 40 hexadecimal characters from any name (stable: the same name gives the same id).
pub fn node_id(name: &str) -> String {
    let mut out = String::with_capacity(40);
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut i = 0u64;
    while out.len() < 40 {
        for b in name.bytes().chain(i.to_le_bytes()) {
            h ^= b as u64;
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        out.push_str(&format!("{h:016x}"));
        i += 1;
    }
    out.truncate(40);
    out
}

impl crate::Kv {
    /// The cluster view, when keys are spread over shards.
    pub fn cluster(&self) -> Option<std::sync::Arc<View>> {
        if !self.cluster_on.load(Ordering::Acquire) {
            return None;
        }
        self.cluster_view.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Sets the view (None: no shards, all keys here).
    pub fn set_cluster(self: &std::sync::Arc<Self>, v: Option<View>) {
        if v.is_some() && !self.pub_fwd.swap(true, Ordering::AcqRel) {
            let k = self.clone();
            let thread = rdb_common::thread::Builder::new().name("kv-pubfwd".into());
            if let Err(e) = thread.spawn(move || fanout::run(k)) {
                // (the view comes again and again: the next one tries it again)
                self.pub_fwd.store(false, Ordering::Release);
                crate::rdb_log(&format!("kv: messages do not go to the other nodes: no thread: {e}"));
            }
        }
        let mut g = self.cluster_view.write().unwrap_or_else(|p| p.into_inner());
        if g.as_deref() == v.as_ref() {
            return;
        }
        self.cluster_on.store(v.is_some(), Ordering::Release);
        // (a write that was routed by the old view and still waits for its locks is routed again)
        let owners = |v: Option<&View>| {
            v.map(|v| {
                let id = |s: &Shard| s.primary.as_ref().map(|n| n.id.clone());
                v.shards.iter().map(|s| (s.slots.clone(), id(s))).collect::<Vec<_>>()
            })
        };
        let changed = owners(g.as_deref()) != owners(v.as_ref());
        *g = v.map(std::sync::Arc::new);
        if changed {
            self.slots_gen.fetch_add(1, Ordering::AcqRel);
        }
    }
}

fn b(s: impl Into<Vec<u8>>) -> Reply {
    Reply::Bulk(s.into())
}

fn node_reply(n: &Node) -> Reply {
    Reply::Array(vec![
        b(n.host.clone()),
        Reply::Int(n.port as i64),
        b(n.id.clone()),
        Reply::Array(vec![]),
    ])
}

const HELP: [&str; 27] = [
    "CLUSTER <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "COUNTKEYSINSLOT <slot>",
    "    Return the number of keys in <slot>.",
    "GETKEYSINSLOT <slot> <count>",
    "    Return key names stored by current node in a slot.",
    "INFO",
    "    Return information about the cluster.",
    "KEYSLOT <key>",
    "    Return the hash slot for <key>.",
    "MYID",
    "    Return the node id.",
    "MYSHARDID",
    "    Return the node's shard id.",
    "NODES",
    "    Return cluster configuration seen by node. Output format:",
    "    <id> <ip:port@bus-port> <flags> <master> <pings> <pongs> <epoch> <link> <slot> ...",
    "SLOTS",
    "    Return information about slots range mappings. Each range is made of:",
    "    start, end, master and replicas IP addresses, ports and ids",
    "SHARDS",
    "    Return information about slot range mappings and the nodes associated with them.",
    "LINKS",
    "    Return information about all network links between this node and its peers.",
    "COUNT-FAILURE-REPORTS <node-id>",
    "    Return number of failure reports for <node-id>.",
    "HELP",
    "    Print this help.",
];

/// `CLUSTER ...` and the replies of a node without shards.
/// `held`: in a transaction, which has every shard locked.
pub(crate) fn command(kv: &crate::Kv, a: &[Vec<u8>], held: Option<&mut crate::db::Locked>) -> Reply {
    let sub = a
        .get(1)
        .map(|x| String::from_utf8_lossy(x).to_ascii_lowercase())
        .unwrap_or_default();
    if sub == "keyslot" {
        return match a.len() {
            3 => Reply::Int(slot(&a[2]) as i64),
            _ => crate::cmd::wrong_args("cluster|keyslot"),
        };
    }
    let Some(v) = kv.cluster() else {
        return Reply::err("ERR This instance has cluster support disabled");
    };
    match sub.as_str() {
        "info" => {
            let count = |s: &Shard| s.slots.iter().map(|&(x, y)| (y - x) as usize + 1).sum::<usize>();
            let assigned: usize = v.shards.iter().map(count).sum();
            // (those that some node answers for)
            let served: usize = v.shards.iter().filter(|s| s.primary.is_some()).map(count).sum();
            let size = v.shards.iter().filter(|s| !s.slots.is_empty()).count();
            let ok = served == SLOTS as usize;
            let known: usize = v.shards.iter().map(|s| s.nodes().count()).sum();
            let lines = [
                format!("cluster_state:{}", if ok { "ok" } else { "fail" }),
                format!("cluster_slots_assigned:{assigned}"),
                format!("cluster_slots_ok:{served}"),
                "cluster_slots_pfail:0".into(),
                format!("cluster_slots_fail:{}", assigned - served),
                format!("cluster_known_nodes:{known}"),
                format!("cluster_size:{size}"),
                format!("cluster_current_epoch:{}", v.epoch),
                format!("cluster_my_epoch:{}", v.epoch),
                "cluster_stats_messages_sent:0".into(),
                "cluster_stats_messages_received:0".into(),
                "total_cluster_links_buffer_limit_exceeded:0".into(),
            ];
            Reply::Verbatim(lines.join("\r\n") + "\r\n")
        }
        "myid" => b(v.me.clone()),
        "myshardid" => match v.mine() {
            // (its place among the shards: that stays, while slots come and go)
            Some(s) => {
                let i = v.shards.iter().position(|x| std::ptr::eq(x, s)).unwrap_or(0);
                b(node_id(&format!("shard-{i}")))
            }
            None => Reply::err("ERR this node is in no shard"),
        },
        "slots" => {
            let mut out = Vec::new();
            for s in &v.shards {
                let Some(p) = &s.primary else { continue };
                for &(x, y) in &s.slots {
                    let mut e = vec![Reply::Int(x as i64), Reply::Int(y as i64), node_reply(p)];
                    e.extend(s.replicas.iter().map(node_reply));
                    out.push(Reply::Array(e));
                }
            }
            Reply::Array(out)
        }
        "shards" => Reply::Array({
            // (what the others have is known to them alone)
            let offset = |n: &Node| if n.id == v.me { kv.repl.end() } else { n.offset };
            v.shards
                .iter()
                .map(|s| {
                    let slots = s
                        .slots
                        .iter()
                        .flat_map(|&(x, y)| [Reply::Int(x as i64), Reply::Int(y as i64)])
                        .collect();
                    let nodes = s
                        .nodes()
                        .map(|(n, p)| {
                            Reply::Map(vec![
                                (b("id"), b(n.id.clone())),
                                (b("port"), Reply::Int(n.port as i64)),
                                (b("ip"), b(n.host.clone())),
                                (b("endpoint"), b(n.host.clone())),
                                (b("role"), b(if p { "master" } else { "replica" })),
                                (b("replication-offset"), Reply::Int(offset(n) as i64)),
                                (b("health"), b("online")),
                            ])
                        })
                        .collect();
                    Reply::Map(vec![
                        (b("slots"), Reply::Array(slots)),
                        (b("nodes"), Reply::Array(nodes)),
                    ])
                })
                .collect()
        }),
        "nodes" => {
            let mut lines = Vec::new();
            for s in &v.shards {
                let pid = s.primary.as_ref().map_or("-".to_string(), |p| p.id.clone());
                for (n, p) in s.nodes() {
                    let mut flags = String::new();
                    if n.id == v.me {
                        flags.push_str("myself,");
                    }
                    flags.push_str(if p { "master" } else { "slave" });
                    let slots: Vec<String> = if p {
                        s.slots
                            .iter()
                            .map(|&(x, y)| if x == y { x.to_string() } else { format!("{x}-{y}") })
                            .collect()
                    } else {
                        vec![]
                    };
                    lines.push(format!(
                        "{} {}:{}@{} {} {} 0 0 {} connected{}{}",
                        n.id,
                        n.host,
                        n.port,
                        n.port as u32 + 10000,
                        flags,
                        if p { "-" } else { pid.as_str() },
                        v.epoch,
                        if slots.is_empty() { "" } else { " " },
                        slots.join(" ")
                    ));
                }
            }
            Reply::Verbatim(lines.join("\n") + "\n")
        }
        "countkeysinslot" => match a.get(2).and_then(|x| crate::num::parse_i64(x)) {
            Some(s) if a.len() == 3 && (0..SLOTS as i64).contains(&s) => Reply::Int(match held {
                Some(lk) => kv.db.count_in_slot_held(s as u16, lk),
                None => kv.count_in_slot(s as u16),
            } as i64),
            _ => Reply::err("ERR Invalid slot"),
        },
        "getkeysinslot" => {
            let s = a.get(2).and_then(|x| crate::num::parse_i64(x));
            let n = a.get(3).and_then(|x| crate::num::parse_i64(x));
            match (s, n) {
                (Some(s), Some(n)) if a.len() == 4 && (0..SLOTS as i64).contains(&s) && n >= 0 => {
                    Reply::bulks(kv.keys_in_slot(s as u16, n as usize, held))
                }
                (Some(_), Some(_)) if a.len() == 4 => Reply::err("ERR Invalid slot or number of keys"),
                _ => crate::cmd::wrong_args("cluster|getkeysinslot"),
            }
        }
        "help" => Reply::Array(HELP.iter().map(|l| Reply::Simple(l.to_string())).collect()),
        "countfailurereports" | "count-failure-reports" => Reply::Int(0),
        "links" => Reply::Array(vec![]),
        _ => Reply::err(format!(
            "ERR unknown subcommand '{}'. Try CLUSTER HELP.",
            String::from_utf8_lossy(a.get(1).map_or(&[][..], |x| x))
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slots_are_those_of_redis_cluster() {
        // (values from CLUSTER KEYSLOT of Redis 7.4)
        assert_eq!(slot(b"foo"), 12182);
        assert_eq!(slot(b"bar"), 5061);
        assert_eq!(slot(b"{user1000}.following"), slot(b"user1000"));
        assert_eq!(slot(b"foo{}{bar}"), 8363);
        assert_eq!(slot(b"foo{}{bar}"), crc16(b"foo{}{bar}") % SLOTS);
        assert_eq!(slot(b"foo{{bar}}zap"), crc16(b"{bar") % SLOTS);
        assert_eq!(slot(b"foo{bar}{zap}"), slot(b"bar"));
        assert_eq!(crc16(b"123456789"), 0x31c3);
    }

    #[test]
    fn a_view_with_wrong_numbers_is_none() {
        let of = |slots: &str, port: u32| {
            let node = format!(r#"{{"id":"a","host":"h","port":{port},"primary":true}}"#);
            let v = format!(r#"{{"me":"a","shards":[{{"slots":{slots},"nodes":[{node}]}}]}}"#);
            View::from_json(&serde_json::from_str(&v).unwrap())
        };
        assert!(of("[[0,16383]]", 65535).is_some());
        assert!(of("[]", 1).is_some());
        assert!(of("[[0,16383]]", 70000).is_none());
        for slots in ["[[8191,0]]", "[[0,16384]]", "[[0]]", "[[0,1],[3,\"x\"]]"] {
            assert!(of(slots, 1).is_none(), "{slots}");
        }
    }

    #[test]
    fn only_shards_with_slots_and_a_primary_count() {
        let kv = crate::Kv::open(crate::Config::default()).unwrap();
        let v = serde_json::json!({"me": "a", "epoch": 7, "shards": [
            {"slots": [[0, 99]], "nodes": [{"id": "a", "host": "h", "port": 1, "primary": true}]},
            {"slots": [[100, 16383]], "nodes": [{"id": "b", "host": "h", "port": 2}]},
            {"slots": [], "nodes": [{"id": "c", "host": "h", "port": 3, "primary": true}]}]});
        kv.set_cluster(View::from_json(&v));
        let ask = |x: &str| command(&kv, &[b"CLUSTER".to_vec(), x.as_bytes().to_vec()], None);
        let Reply::Verbatim(info) = ask("info") else { panic!() };
        for line in [
            "cluster_state:fail",
            "cluster_slots_assigned:16384",
            "cluster_slots_ok:100",
            "cluster_slots_fail:16284",
            "cluster_size:2",
            "cluster_known_nodes:3",
            "cluster_my_epoch:7",
        ] {
            assert!(info.lines().any(|l| l == line), "{line} in {info}");
        }
        assert!(matches!(ask("HELP"), Reply::Array(l) if l.len() > 10));
        kv.stop.store(true, Ordering::Relaxed);
    }

    #[test]
    fn routes_follow_the_owner_of_the_slot() {
        let n = |id: &str, port| Node {
            id: id.into(),
            host: "h".into(),
            port,
            offset: 0,
        };
        let v = View {
            shards: vec![
                Shard {
                    slots: vec![(0, 8191)],
                    primary: Some(n("a", 1)),
                    replicas: vec![n("b", 2)],
                },
                Shard {
                    slots: vec![(8192, 16383)],
                    primary: Some(n("c", 3)),
                    replicas: vec![],
                },
            ],
            me: "b".into(),
            epoch: 1,
            extra: vec![],
        };
        assert!(matches!(v.route(&[], true, false), Route::Here));
        assert!(matches!(v.route(&[5, 6], false, false), Route::Cross));
        assert!(matches!(v.route(&[5], false, true), Route::Here));
        assert!(matches!(v.route(&[5], false, false), Route::Moved(5, ref a) if a == "h:1"));
        assert!(matches!(v.route(&[5], true, true), Route::Moved(5, _)));
        assert!(matches!(v.route(&[9000], false, true), Route::Moved(9000, ref a) if a == "h:3"));
        assert_eq!(node_id("x").len(), 40);
        assert_eq!(node_id("x"), node_id("x"));
        assert_ne!(node_id("x"), node_id("y"));
    }
}

/// Messages published on this node go to every other node of the view (each delivers them to its own
/// subscribers with `RYNTAR.PUBLISH`, which goes no further), as the cluster bus of Redis does.
pub mod fanout {
    use crate::pubsub::Message;
    use crate::queue::Queue;
    use std::collections::HashMap;
    use std::io::{BufWriter, Read, Write};
    use std::net::TcpStream;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::{Duration, Instant};

    /// The most messages waiting for a node, and the most bytes of them; past it the oldest are dropped (pub/sub
    /// delivers at most once). A node that is stuck loses messages, and the others get theirs.
    const MAX: usize = 100_000;
    const MAX_BYTES: usize = 32 << 20;

    /// Messages on their way, as they are sent: one text for all the nodes.
    #[derive(Default)]
    pub struct Line {
        q: Mutex<(Queue<Message>, usize)>,
        more: Condvar,
        /// nothing comes any more
        over: AtomicBool,
    }

    impl Line {
        fn push(&self, m: Message) {
            let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
            q.1 += m.len();
            q.0.push(m);
            // (a message that is larger than all that may wait goes alone)
            while q.0.len() > MAX || (q.1 > MAX_BYTES && q.0.len() > 1) {
                let Some(old) = q.0.pop() else { break };
                q.1 -= old.len();
            }
            drop(q);
            self.more.notify_one();
        }

        /// The next message; None when none came for `wait`.
        fn next(&self, wait: Duration) -> Option<Message> {
            let q = self.q.lock().unwrap_or_else(|p| p.into_inner());
            let none = |q: &mut (Queue<Message>, usize)| q.0.is_empty() && !self.over.load(Ordering::Relaxed);
            let (mut q, _) = self
                .more
                .wait_timeout_while(q, wait, none)
                .unwrap_or_else(|p| p.into_inner());
            let m = q.0.pop()?;
            q.1 -= m.len();
            Some(m)
        }
    }

    /// The line to a node, whose thread ends with it.
    struct To(Arc<Line>);

    impl Drop for To {
        fn drop(&mut self) {
            self.0.over.store(true, Ordering::Relaxed);
            self.0.more.notify_all();
        }
    }

    /// A message for the other nodes, which may be refused until it is there.
    pub fn message(ch: &[u8], msg: &[u8]) -> Message {
        let mut b = Vec::with_capacity(ch.len() + msg.len() + 64);
        crate::resp::encode_cmd(&mut b, &[b"RYNTAR.PUBLISH".as_slice(), ch, msg]);
        Arc::new(b)
    }

    pub fn push(kv: &crate::Kv, m: Message) {
        kv.pub_out.push(m);
    }

    /// A connection to a node.
    struct Conn {
        w: BufWriter<TcpStream>,
        /// The other side has ended it: a write may well succeed still, and nobody gets it.
        dead: Arc<AtomicBool>,
    }

    /// Why there is none. What the node says to it is for the log; that it cannot be reached everybody sees.
    enum NoConn {
        Away,
        Refused(String),
    }

    impl From<std::io::Error> for NoConn {
        fn from(_: std::io::Error) -> NoConn {
            NoConn::Away
        }
    }

    /// The first line of what the node answers.
    fn answer(r: &mut TcpStream) -> std::io::Result<String> {
        r.set_read_timeout(Some(Duration::from_secs(1)))?;
        let (mut line, mut b) = (Vec::new(), [0u8; 1]);
        while line.len() < 512 && !line.ends_with(b"\r\n") {
            r.read_exact(&mut b)?;
            line.push(b[0]);
        }
        r.set_read_timeout(None)?;
        Ok(String::from_utf8_lossy(line.trim_ascii_end()).into_owned())
    }

    /// Errors among the replies, which are numbers otherwise.
    #[derive(Default)]
    struct Errors {
        line: Vec<u8>,
        amid: bool,
    }

    impl Errors {
        /// The first line of an error that ends in `b`, the replies that came next.
        fn read(&mut self, b: &[u8]) -> Option<String> {
            let mut found = None;
            for &c in b {
                if c == b'\n' {
                    if self.line.first() == Some(&b'-') && found.is_none() {
                        found = Some(String::from_utf8_lossy(self.line[1..].trim_ascii_end()).into_owned());
                    }
                    self.line.clear();
                    self.amid = false;
                } else if !self.amid || self.line.first() == Some(&b'-') && self.line.len() < 512 {
                    self.line.push(c);
                    self.amid = true;
                }
            }
            found
        }
    }

    fn connect(addr: &str, auth: Option<&(String, String)>) -> Result<Conn, NoConn> {
        let sa = std::net::ToSocketAddrs::to_socket_addrs(addr)?
            .next()
            .ok_or(NoConn::Away)?;
        let s = TcpStream::connect_timeout(&sa, Duration::from_secs(1))?;
        let _ = s.set_nodelay(true);
        // (a node that takes nothing must not hold up the others)
        s.set_write_timeout(Some(Duration::from_secs(1)))?;
        let (mut w, mut r) = (s.try_clone()?, s.try_clone()?);
        if let Some((u, p)) = auth {
            let mut b = Vec::new();
            crate::resp::encode_cmd(
                &mut b,
                &[b"AUTH".to_vec(), u.as_bytes().to_vec(), p.as_bytes().to_vec()],
            );
            w.write_all(&b)?;
            if let Some(e) = answer(&mut r)?.strip_prefix('-') {
                return Err(NoConn::Refused(e.to_string()));
            }
        }
        // (replies are read and dropped by a thread of the connection)
        let dead = Arc::new(AtomicBool::new(false));
        let (ended, a) = (dead.clone(), addr.to_string());
        rdb_common::thread::Builder::new()
            .name("kv-pubfwd-r".into())
            .spawn(move || {
                let (mut b, mut errors, mut told) = ([0u8; 4096], Errors::default(), false);
                while let Some(n) = r.read(&mut b).ok().filter(|n| *n > 0) {
                    if let Some(e) = errors.read(&b[..n]).filter(|_| !told) {
                        told = true;
                        crate::rdb_log(&format!("kv: {a} refuses the messages of this node: {e}"));
                    }
                }
                ended.store(true, Ordering::Release);
            })?;
        Ok(Conn {
            w: BufWriter::with_capacity(64 << 10, s),
            dead,
        })
    }

    /// The time between two tries to reach a node, at first and at most.
    const PAUSE: Duration = Duration::from_millis(100);
    const MAX_PAUSE: Duration = Duration::from_secs(1);

    /// Sends what comes to the node `a`, until the line ends. `dial` connects to it.
    fn sender(a: &str, line: &Line, dial: &dyn Fn() -> Result<Conn, NoConn>) {
        let mut conn: Option<Conn> = None;
        // (when the next try is due, the pause after it, and whether a refusal was told)
        let (mut next, mut pause, mut told) = (None::<Instant>, PAUSE, false);
        while !line.over.load(Ordering::Relaxed) {
            let Some(m) = line.next(Duration::ZERO).or_else(|| {
                // (nothing waits: what is collected goes)
                if conn.as_mut().is_some_and(|s| s.w.flush().is_err()) {
                    close(&mut conn);
                }
                line.next(Duration::from_millis(500))
            }) else {
                continue;
            };
            if conn.as_ref().is_some_and(|s| s.dead.load(Ordering::Acquire)) {
                close(&mut conn);
            }
            // (between the tries messages are dropped, as all are while the node is away)
            if conn.is_none() && next.is_none_or(|t| Instant::now() >= t) {
                match dial() {
                    Ok(c) => {
                        conn = Some(c);
                        (next, pause, told) = (None, PAUSE, false);
                    }
                    Err(why) => {
                        next = Some(Instant::now() + pause);
                        pause = (pause * 2).min(MAX_PAUSE);
                        if let NoConn::Refused(e) = why {
                            if !std::mem::replace(&mut told, true) {
                                crate::rdb_log(&format!("kv: {a} lets this node hand on no messages: {e}"));
                            }
                        }
                    }
                }
            }
            if conn.as_mut().is_some_and(|s| s.w.write_all(&m).is_err()) {
                close(&mut conn);
            }
        }
        close(&mut conn);
    }

    /// Ends a connection for its thread that reads, too.
    fn close(conn: &mut Option<Conn>) {
        if let Some(c) = conn.take() {
            let _ = c.w.get_ref().shutdown(std::net::Shutdown::Both);
        }
    }

    /// Runs until the store stops.
    pub fn run(kv: Arc<crate::Kv>) {
        let mut conns: HashMap<String, To> = HashMap::new();
        let mut told = false;
        while !kv.stop.load(Ordering::Relaxed) {
            let first = kv.pub_out.next(Duration::from_millis(500));
            let Some(v) = kv.cluster() else {
                conns.clear();
                continue;
            };
            let Some(first) = first else { continue };
            let others: Vec<String> = v
                .shards
                .iter()
                .flat_map(|s| s.primary.iter().chain(s.replicas.iter()))
                .chain(v.extra.iter())
                .filter(|n| n.id != v.me)
                .map(|n| n.addr())
                .collect();
            conns.retain(|a, _| others.contains(a));
            for a in others {
                if conns.contains_key(&a) {
                    continue;
                }
                let line = Arc::new(Line::default());
                let (kv, node, l) = (kv.clone(), a.clone(), line.clone());
                let thread = rdb_common::thread::Builder::new().name("kv-pubfwd-w".into());
                let started = thread.spawn(move || {
                    sender(&node, &l, &|| {
                        let auth = kv.cluster_auth.lock().unwrap_or_else(|p| p.into_inner()).clone();
                        connect(&node, auth.as_ref())
                    })
                });
                match started {
                    Ok(_) => drop(conns.insert(a, To(line))),
                    // (the next message tries it again)
                    Err(e) if !told => {
                        told = true;
                        crate::rdb_log(&format!("kv: messages do not go to {a}: no thread: {e}"));
                    }
                    Err(_) => {}
                }
            }
            // (with those that came meanwhile: the nodes are looked up once for all of them)
            let mut m = Some(first);
            while let Some(x) = m {
                conns.values().for_each(|c| c.0.push(x.clone()));
                m = kv.pub_out.next(Duration::ZERO);
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn listener() -> (std::net::TcpListener, String) {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let a = l.local_addr().unwrap().to_string();
            (l, a)
        }

        #[test]
        fn a_node_that_is_away_is_not_asked_for_each_message() {
            let (line, tries) = (Arc::new(Line::default()), Arc::new(AtomicBool::new(false)));
            let asked = Arc::new(Mutex::new(0));
            let (l, n) = (line.clone(), asked.clone());
            let t = rdb_common::thread::spawn(move || {
                sender("x", &l, &|| {
                    *n.lock().unwrap() += 1;
                    Err(NoConn::Away)
                })
            });
            (0..5000).for_each(|_| line.push(Arc::new(vec![1])));
            while !line.q.lock().unwrap().0.is_empty() {
                std::thread::yield_now();
            }
            drop(To(line));
            t.join().unwrap();
            assert!((1..100).contains(&*asked.lock().unwrap()));
            assert!(!tries.load(Ordering::Relaxed));
        }

        #[test]
        fn a_connection_that_was_ended_is_made_anew() {
            let (l, a) = listener();
            let (line, node) = (Arc::new(Line::default()), a.clone());
            let of = line.clone();
            let (gone, said) = std::sync::mpsc::channel();
            let t = rdb_common::thread::spawn(move || {
                sender(&node, &of, &|| {
                    let c = connect(&node, None)?;
                    let _ = gone.send(c.dead.clone());
                    Ok(c)
                })
            });
            let read = |l: &std::net::TcpListener| {
                let (mut s, _) = l.accept().unwrap();
                let mut b = [0u8; 1];
                s.read_exact(&mut b).unwrap();
                b[0]
            };
            line.push(Arc::new(vec![b'1']));
            assert_eq!(read(&l), b'1');
            // (the other side is gone by now)
            let dead = said.recv().unwrap();
            while !dead.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            line.push(Arc::new(vec![b'2']));
            assert_eq!(read(&l), b'2');
            drop(To(line));
            t.join().unwrap();
        }

        #[test]
        fn a_refusal_is_seen() {
            let (l, a) = listener();
            let t = rdb_common::thread::spawn(move || {
                let (mut s, _) = l.accept().unwrap();
                s.write_all(b"-WRONGPASS no\r\n").unwrap();
                let _ = s.read(&mut [0u8; 100]);
            });
            let r = connect(&a, Some(&("u".into(), "p".into())));
            assert!(matches!(r, Err(NoConn::Refused(e)) if e == "WRONGPASS no"));
            t.join().unwrap();
            let mut e = Errors::default();
            assert_eq!(e.read(b":0\r\n:12\r\n-NO"), None);
            assert_eq!(e.read(b"PERM this\r\n:0\r\n"), Some("NOPERM this".into()));
            assert_eq!(e.read(b":1-\r\n"), None);
        }

        #[test]
        fn what_waits_for_a_node_is_bounded() {
            let line = Line::default();
            let long = |b: u8| Arc::new(vec![b; MAX_BYTES / 2]);
            for b in 0..5 {
                line.push(long(b));
            }
            let mut got = Vec::new();
            while let Some(m) = line.next(Duration::ZERO) {
                got.push(m[0]);
            }
            assert_eq!(got, [3, 4]);
            line.push(Arc::new(vec![9; 2 * MAX_BYTES]));
            assert_eq!(line.next(Duration::ZERO).map(|m| m.len()), Some(2 * MAX_BYTES));
            for _ in 0..MAX + 5 {
                line.push(Arc::new(vec![1]));
            }
            assert_eq!(line.q.lock().unwrap().0.len(), MAX);
        }
    }
}
