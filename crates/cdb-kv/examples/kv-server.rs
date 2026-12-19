//! The kv module alone, for comparisons with Redis: `kv-server [ADDR] [DIR] [always|everysec|no]`
//! (`KV_MAXCLIENTS` sets the most connections, 10000 by default; `KV_STREAM_MEMORY` the bytes of entries a
//! stream keeps in memory with a DIR, 64 MiB by default). It has the allocator of ryntar-server.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() {
    let mut args = std::env::args().skip(1);
    let addr = args.next().unwrap_or_else(|| "127.0.0.1:6379".into());
    let dir = args.next().map(std::path::PathBuf::from);
    let fsync = args
        .next()
        .and_then(|f| cdb_kv::aof::Fsync::parse(&f))
        .unwrap_or(cdb_kv::aof::Fsync::EverySec);
    let mut cfg = cdb_kv::Config {
        addr,
        dir,
        fsync,
        ..Default::default()
    };
    if let Some(n) = std::env::var("KV_MAXCLIENTS").ok().and_then(|v| v.parse().ok()) {
        cfg.maxclients = n;
    }
    if let Some(n) = std::env::var("KV_STREAM_MEMORY").ok().and_then(|v| v.parse().ok()) {
        cfg.stream_memory = n;
    }
    let s = cdb_kv::Server::start(cfg).expect("start");
    eprintln!("kv listening on {}", s.addr);
    loop {
        std::thread::park();
    }
}
