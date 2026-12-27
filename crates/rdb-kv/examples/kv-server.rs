//! The kv module alone, for comparisons with Redis: `kv-server [ADDR] [DIR] [always|everysec|no]`
//! (`KV_MAXCLIENTS` sets the most connections, 10000 by default; `KV_STREAM_MEMORY` the bytes of entries a
//! stream keeps in memory with a DIR, 64 MiB by default; `KV_CLUSTER` the shards as JSON, see
//! `rdb_kv::cluster::View::from_json`, and `KV_PROXY` makes it a proxy to them;
//! `KV_SENTINEL` what it answers as a Sentinel, see `rdb_kv::sentinel::View::from_json`). It has the allocator of ryntar-server.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn wrong(what: &str, value: &str) -> ! {
    eprintln!("kv-server: {what} cannot be `{value}`");
    std::process::exit(2)
}

fn main() {
    let mut args = std::env::args().skip(1);
    let addr = args.next().unwrap_or_else(|| "127.0.0.1:6379".into());
    let dir = args.next().map(std::path::PathBuf::from);
    let fsync = match args.next() {
        Some(f) => rdb_kv::aof::Fsync::parse(&f).unwrap_or_else(|| wrong("the fsync mode", &f)),
        None => rdb_kv::aof::Fsync::EverySec,
    };
    let mut cfg = rdb_kv::Config {
        addr,
        dir,
        fsync,
        ..Default::default()
    };
    if let Ok(v) = std::env::var("KV_MAXCLIENTS") {
        cfg.maxclients = v.parse().unwrap_or_else(|_| wrong("KV_MAXCLIENTS", &v));
    }
    if let Ok(v) = std::env::var("KV_STREAM_MEMORY") {
        cfg.stream_memory = v.parse().unwrap_or_else(|_| wrong("KV_STREAM_MEMORY", &v));
    }
    let s = rdb_kv::Server::start(cfg).expect("start");
    eprintln!("kv listening on {}", s.addr);
    if let Ok(j) = std::env::var("KV_SENTINEL") {
        match serde_json::from_str(&j)
            .ok()
            .and_then(|v| rdb_kv::sentinel::View::from_json(&v))
        {
            Some(v) => s.kv.set_sentinel(Some(v)),
            None => wrong("KV_SENTINEL", &j),
        }
    }
    if let Ok(j) = std::env::var("KV_CLUSTER") {
        let v = serde_json::from_str(&j)
            .ok()
            .and_then(|v| rdb_kv::cluster::View::from_json(&v));
        match v {
            Some(v) => {
                // (KV_PROXY: this node holds no keys and sends commands on to the shards)
                if std::env::var_os("KV_PROXY").is_some() {
                    s.kv.proxy.store(true, std::sync::atomic::Ordering::Relaxed);
                }
                s.kv.set_cluster(Some(v))
            }
            None => wrong("KV_CLUSTER", &j),
        }
    }
    loop {
        std::thread::park();
    }
}
