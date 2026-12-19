//! The kv module alone, for comparisons with Redis: `kv-server [ADDR] [DIR] [always|everysec|no]`.
fn main() {
    let mut args = std::env::args().skip(1);
    let addr = args.next().unwrap_or_else(|| "127.0.0.1:6379".into());
    let dir = args.next().map(std::path::PathBuf::from);
    let fsync = args
        .next()
        .and_then(|f| cdb_kv::aof::Fsync::parse(&f))
        .unwrap_or(cdb_kv::aof::Fsync::EverySec);
    let cfg = cdb_kv::Config {
        addr,
        dir,
        fsync,
        ..Default::default()
    };
    let s = cdb_kv::Server::start(cfg).expect("start");
    eprintln!("kv listening on {}", s.addr);
    loop {
        std::thread::park();
    }
}
