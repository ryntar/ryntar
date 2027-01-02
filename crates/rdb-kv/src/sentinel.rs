//! The Sentinel protocol, for clients that find the primary through Sentinels (redis-py `Sentinel`, Jedis
//! `JedisSentinelPool`, Lettuce `RedisURI.sentinel`): every node answers `SENTINEL ...` about the primary the
//! cluster chose and its replicas, on its own port, and says `+switch-master` when the primary changes.
use crate::resp::Reply;
use std::sync::atomic::Ordering;

#[derive(Clone, Debug, PartialEq)]
pub struct Addr {
    pub id: String,
    pub host: String,
    pub port: u16,
}

#[derive(Clone, Debug, PartialEq)]
pub struct View {
    /// The name clients ask for (`--kv-sentinel-name`).
    pub name: String,
    pub primary: Option<Addr>,
    pub replicas: Vec<Addr>,
    /// All nodes, this one too: each answers as a Sentinel.
    pub sentinels: Vec<Addr>,
    /// This node's id.
    pub me: String,
    pub epoch: u64,
}

impl View {
    /// From JSON: `{"name", "me", "epoch", "primary": {"id", "host", "port"}, "replicas": [..], "sentinels": [..]}`.
    pub fn from_json(v: &serde_json::Value) -> Option<View> {
        let addr = |n: &serde_json::Value| -> Option<Addr> {
            Some(Addr {
                id: n["id"].as_str()?.to_string(),
                host: n["host"].as_str()?.to_string(),
                port: n["port"].as_u64()? as u16,
            })
        };
        let list = |k: &str| -> Vec<Addr> {
            v[k].as_array()
                .map(|a| a.iter().filter_map(addr).collect())
                .unwrap_or_default()
        };
        Some(View {
            name: v["name"].as_str()?.to_string(),
            me: v["me"].as_str()?.to_string(),
            epoch: v["epoch"].as_u64().unwrap_or(1),
            primary: addr(&v["primary"]),
            replicas: list("replicas"),
            sentinels: list("sentinels"),
        })
    }
}

impl crate::Kv {
    pub fn sentinel(&self) -> Option<View> {
        self.sentinel_view.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Sets what the node answers as a Sentinel; a new primary is told on `+switch-master`.
    pub fn set_sentinel(&self, v: Option<View>) {
        let mut g = self.sentinel_view.write().unwrap_or_else(|p| p.into_inner());
        if *g == v {
            return;
        }
        // (between two primaries there is a time without one: the last there was counts)
        let mut last = self.last_primary.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(p) = g.as_ref().and_then(|v| v.primary.clone()) {
            *last = Some(p);
        }
        let moved = match (&*last, v.as_ref().and_then(|new| Some((new, new.primary.as_ref()?)))) {
            (Some(a), Some((new, b))) if a != b => {
                Some(format!("{} {} {} {} {}", new.name, a.host, a.port, b.host, b.port))
            }
            _ => None,
        };
        drop(last);
        *g = v;
        self.sentinel_on.store(g.is_some(), Ordering::Release);
        drop(g);
        if let Some(msg) = moved {
            self.ps.announce(b"+switch-master", msg.as_bytes());
        }
    }
}

fn b(s: impl Into<Vec<u8>>) -> Reply {
    Reply::Bulk(s.into())
}

/// Field and value pairs, a flat array in RESP2 as Sentinel answers them, a map in RESP3.
fn fields(v: Vec<(&str, String)>) -> Reply {
    Reply::Map(v.into_iter().map(|(k, x)| (b(k), b(x))).collect())
}

fn master(v: &View, p: &Addr) -> Reply {
    fields(vec![
        ("name", v.name.clone()),
        ("ip", p.host.clone()),
        ("port", p.port.to_string()),
        ("runid", p.id.clone()),
        ("flags", "master".into()),
        ("link-pending-commands", "0".into()),
        ("link-refcount", "1".into()),
        ("last-ping-sent", "0".into()),
        ("last-ok-ping-reply", "0".into()),
        ("last-ping-reply", "0".into()),
        ("down-after-milliseconds", "5000".into()),
        ("info-refresh", "0".into()),
        ("role-reported", "master".into()),
        ("role-reported-time", "0".into()),
        ("config-epoch", v.epoch.to_string()),
        ("num-slaves", v.replicas.len().to_string()),
        ("num-other-sentinels", v.sentinels.len().saturating_sub(1).to_string()),
        ("quorum", (v.sentinels.len() / 2 + 1).to_string()),
        ("failover-timeout", "60000".into()),
        ("parallel-syncs", "1".into()),
    ])
}

fn replica(v: &View, r: &Addr) -> Reply {
    let (mh, mp) = v
        .primary
        .as_ref()
        .map_or((String::new(), 0), |p| (p.host.clone(), p.port));
    fields(vec![
        ("name", format!("{}:{}", r.host, r.port)),
        ("ip", r.host.clone()),
        ("port", r.port.to_string()),
        ("runid", r.id.clone()),
        ("flags", "slave".into()),
        ("link-pending-commands", "0".into()),
        ("link-refcount", "1".into()),
        ("last-ping-sent", "0".into()),
        ("last-ok-ping-reply", "0".into()),
        ("last-ping-reply", "0".into()),
        ("down-after-milliseconds", "5000".into()),
        ("info-refresh", "0".into()),
        ("role-reported", "slave".into()),
        ("role-reported-time", "0".into()),
        ("master-link-down-time", "0".into()),
        ("master-link-status", "ok".into()),
        ("master-host", mh),
        ("master-port", mp.to_string()),
        ("slave-priority", "100".into()),
        ("slave-repl-offset", "0".into()),
        ("replica-announced", "1".into()),
    ])
}

/// `SENTINEL ...`.
pub fn command(kv: &crate::Kv, a: &[Vec<u8>]) -> Reply {
    let Some(v) = kv.sentinel() else {
        return Reply::err("ERR unknown command 'SENTINEL': this node is no Sentinel (kv not in a cluster)");
    };
    let sub = a
        .get(1)
        .map(|x| String::from_utf8_lossy(x).to_ascii_lowercase())
        .unwrap_or_default();
    let named = |i: usize| a.get(i).is_some_and(|n| n.as_slice() == v.name.as_bytes());
    let no_master = || Reply::err("ERR No such master with that name");
    match sub.as_str() {
        "get-master-addr-by-name" if a.len() == 3 => match (&v.primary, named(2)) {
            (Some(p), true) => Reply::Array(vec![b(p.host.clone()), b(p.port.to_string())]),
            _ => Reply::NilArray,
        },
        "masters" if a.len() == 2 => Reply::Array(v.primary.iter().map(|p| master(&v, p)).collect()),
        "master" if a.len() == 3 => match (&v.primary, named(2)) {
            (Some(p), true) => master(&v, p),
            _ => no_master(),
        },
        "replicas" | "slaves" if a.len() == 3 => {
            if !named(2) {
                return no_master();
            }
            Reply::Array(v.replicas.iter().map(|r| replica(&v, r)).collect())
        }
        "sentinels" if a.len() == 3 => {
            if !named(2) {
                return no_master();
            }
            Reply::Array(
                v.sentinels
                    .iter()
                    .filter(|s| s.id != v.me)
                    .map(|s| {
                        fields(vec![
                            ("name", s.id.clone()),
                            ("ip", s.host.clone()),
                            ("port", s.port.to_string()),
                            ("runid", s.id.clone()),
                            ("flags", "sentinel".into()),
                        ])
                    })
                    .collect(),
            )
        }
        "myid" if a.len() == 2 => b(v.me.clone()),
        "ckquorum" if a.len() == 3 => {
            if !named(2) {
                return no_master();
            }
            let n = v.sentinels.len();
            if !kv.majority.load(Ordering::Relaxed) {
                return Reply::Err(format!(
                    "NOQUORUM {n} usable Sentinels. Not enough available Sentinels to reach the majority and authorize a failover"
                ));
            }
            Reply::Simple(format!(
                "OK {n} usable Sentinels. Quorum and failover authorization can be reached"
            ))
        }
        "get-primary-addr-by-name" if a.len() == 3 => {
            command(kv, &[a[0].clone(), b"get-master-addr-by-name".to_vec(), a[2].clone()])
        }
        "primaries" | "primary" if a.len() == if sub == "primary" { 3 } else { 2 } => {
            let mut a2 = a.to_vec();
            a2[1] = if sub == "primaries" {
                b"masters".to_vec()
            } else {
                b"master".to_vec()
            };
            command(kv, &a2)
        }
        "" => crate::cmd::wrong_args("sentinel"),
        "help" => crate::help(&[
            "SENTINEL <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "CKQUORUM <master-name>",
            "GET-MASTER-ADDR-BY-NAME <master-name>",
            "GET-PRIMARY-ADDR-BY-NAME <primary-name>",
            "MASTER <master-name>",
            "MASTERS",
            "MYID",
            "PRIMARIES",
            "PRIMARY <primary-name>",
            "REPLICAS <master-name>",
            "SENTINELS <master-name>",
            "HELP",
        ]),
        "get-master-addr-by-name"
        | "get-primary-addr-by-name"
        | "master"
        | "masters"
        | "primary"
        | "primaries"
        | "replicas"
        | "slaves"
        | "sentinels"
        | "myid"
        | "ckquorum" => crate::cmd::wrong_args(&format!("sentinel|{sub}")),
        _ => Reply::err(format!(
            "ERR unknown subcommand '{}'. Try SENTINEL HELP.",
            String::from_utf8_lossy(&a[1])
        )),
    }
}
