//! ryntar-server: an HTTP server compatible with the Elasticsearch REST API (a subset), on top of the ryntar core.
// Complex server types (tuples of buckets and passages) read more easily in place than through aliases.
#![allow(clippy::type_complexity)]

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod admin;
#[cfg(test)]
mod agg_shape_tests;
mod aggmath;
mod aggs;
mod analysis;
mod api;
mod auth;
mod brstem;
mod byquery;
mod cluster;
mod col;
mod datastream;
mod datemath;
mod decfmt;
mod dictseg;
mod dmname;
mod docapi;
mod docpos;
mod eql;
mod error;
mod esql;
mod exec;
mod fielddata;
mod geo;
mod gix;
mod greekstem;
mod grok;
mod hitfields;
mod hll;
mod hll_tables;
mod hnsw;
mod http;
mod idtable;
mod ilm;
mod ilmrun;
mod index;
mod ingest;
mod ip;
mod jmap;
mod join;
mod joinagg;
mod kuromoji;
mod langstem;
mod lattice;
mod mapping;
mod merge_policy;
mod mlt;
mod multiterm;
mod multival;
mod nested;
mod nori;
mod objstore;
mod obs;
#[cfg(test)]
mod oracle;
mod painless;
mod percolate;
mod phrase;
mod pipeline;
mod qmem;
mod qsyntax;
mod query;
mod querystring;
mod raft;
mod ranges;
mod rewrite;
mod runtime;
mod scorefn;
mod script;
mod search;
mod segparts;
#[cfg(test)]
mod shape_tests;
mod sloppy;
mod smartcn;
mod snapshot;
mod snowball;
mod spans;
mod sql;
mod stem;
mod suggest;
mod tasks;
mod templates;
mod text;
mod textfmt;
mod thai;
mod tz;
mod uax29;
mod uax29_tables;
mod util;
mod util_fmt;
mod vectors;
mod version;
mod vix;
mod vixpart;

use cdb_common::config::{parse_cli, Config};
use cdb_common::log::{Level, Module};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The Elasticsearch version the server pretends to be (the test bench reference).
pub const ES_VERSION: &str = "9.5.7";
/// Internal index version identifier (index.version.created).
pub const VERSION_ID: &str = "9039000";

fn flag(rest: &[String], name: &str, env: &str, default: &str) -> String {
    let mut i = 0;
    while i < rest.len() {
        if let Some(v) = rest[i].strip_prefix(&format!("--{name}=")) {
            return v.to_string();
        }
        if rest[i] == format!("--{name}") {
            if let Some(v) = rest.get(i + 1) {
                return v.clone();
            }
        }
        i += 1;
    }
    std::env::var(env).unwrap_or_else(|_| default.to_string())
}

/// Reads a secret from `--<name>-file` / `<ENV>_FILE` (preferred: a mounted secret) or from `<ENV>`.
/// Secrets are deliberately not accepted as plain command-line values: those are visible in the process list.
fn secret(rest: &[String], name: &str, env: &str) -> Result<Option<String>, String> {
    let file = flag(rest, &format!("{name}-file"), &format!("{env}_FILE"), "");
    let value = if file.is_empty() {
        std::env::var(env).unwrap_or_default()
    } else {
        std::fs::read_to_string(&file).map_err(|e| format!("{name} file {file}: {e}"))?
    };
    let value = value.trim().to_string();
    Ok((!value.is_empty()).then_some(value))
}

/// Cluster secret (mandatory in cluster mode) and optional client credentials.
fn init_auth(rest: &[String], cluster: bool, addr: &str) -> Result<(), String> {
    let cluster_secret = secret(rest, "cluster-secret", "RYNTAR_CLUSTER_SECRET")?;
    match &cluster_secret {
        Some(s) if s.len() < auth::MIN_CLUSTER_SECRET => {
            return Err(format!(
                "the cluster secret must be at least {} characters",
                auth::MIN_CLUSTER_SECRET
            ));
        }
        None if cluster => {
            return Err(
                "cluster mode requires a cluster secret shared by all nodes: set RYNTAR_CLUSTER_SECRET_FILE \
                        (or --cluster-secret-file, or RYNTAR_CLUSTER_SECRET); node-to-node endpoints are \
                        authenticated with it"
                    .into(),
            );
        }
        _ => {}
    }
    let mut credentials = Vec::new();
    let file = flag(rest, "auth-file", "RYNTAR_AUTH_FILE", "");
    if !file.is_empty() {
        let text = std::fs::read_to_string(&file).map_err(|e| format!("auth file {file}: {e}"))?;
        credentials = auth::parse_credentials(&text).map_err(|e| format!("auth file {file}: {e}"))?;
    }
    // the same convention as the Elasticsearch image: a password for the built-in superuser
    if let Some(password) = secret(rest, "password", "RYNTAR_PASSWORD")? {
        if credentials.iter().any(|c| c.name == "elastic") {
            return Err("user [elastic] is defined both in the auth file and by RYNTAR_PASSWORD".into());
        }
        credentials.push(auth::Credential {
            name: "elastic".into(),
            secret: password,
            role: auth::Role::Admin,
        });
    }
    let open = credentials.is_empty();
    auth::init(auth::Auth {
        cluster_secret,
        credentials,
    });
    let loopback = addr
        .rsplit_once(':')
        .map(|(h, _)| h.trim_matches(['[', ']']))
        .is_some_and(|h| h == "localhost" || h.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback()));
    if open && !loopback {
        cdb_common::log!(Module::Core, Level::Warn,
            "client API is open without authentication on a non-loopback address: restrict network access or configure credentials (RYNTAR_AUTH_FILE / RYNTAR_PASSWORD)";
            addr = addr);
    }
    Ok(())
}

/// Keeps freed memory for a second before returning it to the system (mimalloc's default is 10 ms). A
/// request every half second otherwise faulted in its score columns afresh each time: the 90th percentile of a
/// phrase query went from 3 to 7 ms. `MIMALLOC_PURGE_DELAY` still overrides it.
fn tune_allocator() {
    unsafe extern "C" {
        fn mi_option_set(option: i32, value: std::ffi::c_long);
    }
    // `mi_option_purge_delay` in mimalloc.h (v2 and v3)
    const PURGE_DELAY: i32 = 15;
    if std::env::var_os("MIMALLOC_PURGE_DELAY").is_none() {
        // SAFETY: sets a numeric option; mimalloc reads it on its next purge
        unsafe { mi_option_set(PURGE_DELAY, 1000) };
    }
}

/// Raises the soft limit of open files to the hard limit (on macOS also capped by `kern.maxfilesperproc`),
/// as search engines need: every open segment holds file descriptors, and a shell or tmux on macOS starts
/// processes with a soft limit of 256. Returns the limit in force.
#[cfg(unix)]
fn raise_open_files_limit() -> u64 {
    let mut rl = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes into the struct passed by pointer
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) } != 0 {
        return 0;
    }
    let want = rl.rlim_max;
    #[cfg(target_os = "macos")]
    let want = {
        let mut per_proc: libc::c_int = 0;
        let mut len = std::mem::size_of::<libc::c_int>();
        // SAFETY: reads one int sysctl into a buffer of its size
        let ok = unsafe {
            libc::sysctlbyname(
                c"kern.maxfilesperproc".as_ptr(),
                (&mut per_proc as *mut libc::c_int).cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        } == 0;
        if ok && per_proc > 0 {
            want.min(per_proc as libc::rlim_t)
        } else {
            want
        }
    };
    if want > rl.rlim_cur {
        let new = libc::rlimit {
            rlim_cur: want,
            rlim_max: rl.rlim_max,
        };
        // SAFETY: setrlimit reads the struct passed by pointer; raising the soft limit up to the hard one is allowed
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &new) } == 0 {
            return want;
        }
    }
    rl.rlim_cur
}

#[cfg(not(unix))]
fn raise_open_files_limit() -> u64 {
    0
}

fn main() {
    tune_allocator();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let env: Vec<(String, String)> = std::env::vars().collect();
    let cli = match parse_cli(&args) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
    };
    let cfg = match Config::load(&cli, &env) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
    };
    cfg.apply_logging();
    let open_files = raise_open_files_limit();
    if open_files != 0 && open_files < 32_768 {
        // (Elasticsearch asks for 65535 in production mode; macOS caps a process at kern.maxfilesperproc,
        // 61440 by default, so only a limit well below that is worth a warning)
        cdb_common::log!(Module::Core, Level::Warn,
            "the open files limit is low: segments may fail to open under load; raise it (ulimit -n 65535)";
            limit = open_files.to_string().as_str());
    }
    // the server's own flags are read from the raw arguments (parse_cli does not know about them)
    let rest = args.clone();
    // like Elasticsearch, the default is loopback only: listening on other interfaces is an explicit decision
    let addr = flag(&rest, "http-addr", "RYNTAR_HTTP_ADDR", "127.0.0.1:9200");
    let num = |n: &str, e: &str, d: &str| flag(&rest, n, e, d);
    let limits = http::Limits {
        max_body: cdb_common::config::parse_size(&num("http-max-body", "RYNTAR_HTTP_MAX_BODY", "100MB"))
            .unwrap_or(100 << 20) as usize,
        max_inflight: num("http-max-inflight", "RYNTAR_HTTP_MAX_INFLIGHT", "64")
            .parse()
            .unwrap_or(64),
        max_queue: num("http-queue", "RYNTAR_HTTP_QUEUE", "1000").parse().unwrap_or(1000),
        queue_timeout: Duration::from_millis(
            num("http-queue-timeout-ms", "RYNTAR_HTTP_QUEUE_TIMEOUT_MS", "30000")
                .parse()
                .unwrap_or(30000),
        ),
        idle_timeout: Duration::from_secs(
            num("http-idle-timeout-s", "RYNTAR_HTTP_IDLE_TIMEOUT_S", "300")
                .parse()
                .unwrap_or(300),
        ),
        max_connections: num("http-max-connections", "RYNTAR_HTTP_MAX_CONNECTIONS", "4096")
            .parse()
            .unwrap_or(4096),
        header_timeout: Duration::from_secs(
            num("http-header-timeout-s", "RYNTAR_HTTP_HEADER_TIMEOUT_S", "30")
                .parse()
                .unwrap_or(30),
        ),
        body_timeout: Duration::from_secs(
            num("http-body-timeout-s", "RYNTAR_HTTP_BODY_TIMEOUT_S", "30")
                .parse()
                .unwrap_or(30),
        ),
        min_body_rate: cdb_common::config::parse_size(&num("http-min-body-rate", "RYNTAR_HTTP_MIN_BODY_RATE", "16KB"))
            .unwrap_or(16 << 10) as usize,
        write_timeout: Duration::from_secs(
            num("http-write-timeout-s", "RYNTAR_HTTP_WRITE_TIMEOUT_S", "60")
                .parse()
                .unwrap_or(60),
        ),
    };
    let masters = flag(&rest, "masters", "RYNTAR_MASTERS", "");
    if let Err(e) = init_auth(&rest, !masters.is_empty(), &addr) {
        eprintln!("error: {e}");
        std::process::exit(2);
    }
    // where snapshot repositories may live (ES `path.repo`) and which storage endpoints besides Google's are
    // trusted with repository traffic; both are comma-separated lists, empty by default
    let list = |name: &str, env: &str| -> Vec<String> {
        flag(&rest, name, env, "")
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    };
    if let Err(e) = objstore::configure_repo_policy(
        &list("path-repo", "RYNTAR_PATH_REPO"),
        &list("gcs-endpoints", "RYNTAR_GCS_ENDPOINTS"),
    ) {
        eprintln!("error: repository policy: {}", e.reason);
        std::process::exit(2);
    }

    // the cache pool holds the block cache and the structure cache (index::STRUCTS, capped below)
    let block_cache = cfg.block_cache_size.min(cfg.memory_limit * 15 / 100);
    let budget = cdb_common::mem::MemoryBudget::new(
        cfg.memory_limit,
        block_cache + cfg.memory_limit * 45 / 100,
        cfg.query_memory,
        cfg.ingest_memory,
    );
    cdb_common::metrics::METRICS
        .memory_limit_bytes
        .set(cfg.memory_limit as i64);
    let data = cfg.data_dir.join("server");
    obs::set_data_dir(cfg.data_dir.clone());
    // slow log: threshold in ms (RYNTAR_SLOWLOG_MS / --slowlog-ms); traces: OTLP/HTTP (RYNTAR_OTLP_ENDPOINT), sampling fraction RYNTAR_TRACE_SAMPLE
    if let Ok(ms) = flag(&rest, "slowlog-ms", "RYNTAR_SLOWLOG_MS", "").parse::<u64>() {
        obs::set_slowlog_ms(ms);
    }
    // the standard OpenTelemetry variables are accepted too (OTEL_EXPORTER_OTLP_ENDPOINT — the base, + /v1/traces)
    let otel_base = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .ok()
        .filter(|s| !s.is_empty())
        .map(|b| format!("{}/v1/traces", b.trim_end_matches('/')));
    let otel_ratio = std::env::var("OTEL_TRACES_SAMPLER_ARG").unwrap_or_else(|_| "0".into());
    obs::init_tracing(
        Some(flag(
            &rest,
            "otlp-endpoint",
            "RYNTAR_OTLP_ENDPOINT",
            &otel_base.unwrap_or_default(),
        )),
        flag(&rest, "trace-sample", "RYNTAR_TRACE_SAMPLE", &otel_ratio)
            .parse()
            .unwrap_or(0.0),
        flag(&rest, "service-name", "RYNTAR_SERVICE_NAME", "ryntar"),
    );
    // data persists across restarts: catalog + shard manifests (ADR-0027)
    let storage: Arc<dyn cdb_format::storage::Storage> = match cdb_format::storage::LocalFs::new(&data) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            eprintln!("error: data dir: {e}");
            std::process::exit(2);
        }
    };
    // server memory quotas (ADR-0030): the structure cache (columns, text indices) gets 45% of the limit,
    // the raw block cache at most 15% (it is needed mainly for _source and one-off decoding)
    index::STRUCTS
        .cap
        .store(cfg.memory_limit * 45 / 100, std::sync::atomic::Ordering::Relaxed);
    index::STRUCTS.set_budget(budget.clone());
    // indexing buffers of all shards: 10% of the memory limit (each shard still flushes at 48 MiB)
    index::PENDING_BUDGET.store((cfg.memory_limit / 10) as usize, std::sync::atomic::Ordering::Relaxed);
    let cache = cdb_format::BlockCache::new(block_cache, budget.clone());
    let threads = if cfg.threads == 0 {
        std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4)
    } else {
        cfg.threads
    };
    let pool = Arc::new(
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .thread_name(|i| format!("search-{i}"))
            .build()
            .expect("thread pool"),
    );
    let conf = api::ServerConf {
        version: ES_VERSION.into(),
        cluster_name: flag(&rest, "cluster-name", "RYNTAR_CLUSTER_NAME", "ryntar"),
        node_name: flag(&rest, "node-name", "RYNTAR_NODE_NAME", "ryntar-0"),
    };
    util::PRESSURE
        .limit
        .store(cfg.memory_limit * 15 / 100, std::sync::atomic::Ordering::Relaxed);
    if let Ok(mut c) = search::REQ_CACHE.lock() {
        // results cache: 2% of the memory limit, at least 16 MB
        c.cap = (cfg.memory_limit / 50).max(16 << 20);
    }
    // large responses are compressed in parallel parts on the search pool
    let _ = http::GZIP_POOL.set(pool.clone());
    let server = Arc::new(api::Server::new(conf, storage, cache, pool, budget));
    if masters.is_empty() {
        let t0 = Instant::now();
        match server.load_catalog() {
            Ok(n) => {
                cdb_common::log!(Module::Core, Level::Info, "catalog loaded"; indices = n as u64, ms = t0.elapsed().as_millis() as u64)
            }
            Err(e) => {
                eprintln!("error: load catalog: {}", e.reason);
                std::process::exit(2);
            }
        }
        let s3 = server.clone();
        std::thread::Builder::new()
            .name("catalog-saver".into())
            .spawn(move || {
                let mut last = String::new();
                loop {
                    std::thread::sleep(Duration::from_millis(500));
                    if let Err(e) = s3.save_catalog(&mut last) {
                        cdb_common::log!(Module::Core, Level::Warn, "catalog save failed"; error = e.reason.as_str());
                    }
                }
            })
            .expect("catalog saver");
    }

    // SIGTERM/SIGINT raise `term`; the server stops (`stop`) only after the node has left the cluster
    let stop = Arc::new(AtomicBool::new(false));
    let term = Arc::new(AtomicBool::new(false));
    for sig in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
        let _ = signal_hook::flag::register(sig, term.clone());
    }
    let cluster_node = if masters.is_empty() {
        None
    } else {
        // cluster mode: replication buffers and recoveries need headroom — the structure cache gets 30% of the limit
        index::STRUCTS
            .cap
            .store(cfg.memory_limit * 30 / 100, std::sync::atomic::Ordering::Relaxed);
        // cluster mode: --masters id=host:port,...; the node — --node-id, --advertise, --zone, --roles, --store
        let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "node-0".into());
        let id = flag(&rest, "node-id", "RYNTAR_NODE_ID", &host);
        let port = addr.rsplit(':').next().unwrap_or("9200").to_string();
        let advertise = flag(&rest, "advertise", "RYNTAR_ADVERTISE", &format!("{host}:{port}"));
        let roles = flag(&rest, "roles", "RYNTAR_ROLES", "master,data,coordinator");
        obs::set_node_id(id.clone());
        let conf = cluster::NodeConf {
            id: id.clone(),
            addr: advertise,
            zone: flag(&rest, "zone", "RYNTAR_ZONE", "default"),
            master: roles.contains("master"),
            data: roles.contains("data"),
            masters: masters
                .split(',')
                .filter_map(|m| m.split_once('='))
                .map(|(a, b)| (a.trim().to_string(), b.trim().to_string()))
                .collect(),
            store_url: flag(
                &rest,
                "store",
                "RYNTAR_STORE",
                &format!("file://{}/objects", cfg.data_dir.display()),
            ),
            // store (default): every acknowledged shard bulk is journaled in the object store; off: replicas only
            wal: flag(&rest, "wal", "RYNTAR_WAL", "store") != "off",
        };
        match cluster::Node::start(conf, server.clone(), cfg.data_dir.join("cluster"), stop.clone()) {
            Ok(n) => {
                let _ = server.node.set(n.clone());
                cdb_common::log!(Module::Core, Level::Info, "cluster node started"; id = id.as_str(), roles = roles.as_str());
                Some(n)
            }
            Err(e) => {
                eprintln!("error: cluster: {}", e.reason);
                std::process::exit(2);
            }
        }
    };
    {
        let stop = stop.clone();
        let term = term.clone();
        let node = cluster_node.clone();
        let srv = server.clone();
        let grace = Duration::from_secs(
            flag(&rest, "drain-timeout-s", "RYNTAR_DRAIN_TIMEOUT_S", "120")
                .parse()
                .unwrap_or(120),
        );
        std::thread::spawn(move || {
            while !term.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(100));
            }
            if let Some(n) = node {
                cdb_common::log!(Module::Core, Level::Info, "SIGTERM: draining node before exit");
                n.drain(grace);
            } else {
                // single-node mode: flush buffers into segments and save the catalog
                let list: Vec<_> = srv
                    .catalog
                    .read()
                    .map(|c| c.indices.values().cloned().collect())
                    .unwrap_or_default();
                for i in list {
                    let _ = i.refresh();
                }
                let _ = srv.save_catalog(&mut String::new());
            }
            stop.store(true, Ordering::Relaxed);
        });
    }

    // background refresh by index.refresh_interval (in a cluster, the node has its own loop with publishing)
    if cluster_node.is_none() {
        let server = server.clone();
        let stop = stop.clone();
        std::thread::Builder::new()
            .name("refresher".into())
            .spawn(move || {
                let mut last: HashMap<String, Instant> = HashMap::new();
                while !stop.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(100));
                    // expired scrolls and points in time release the segments they pin
                    server.expire_contexts();
                    let list: Vec<_> = server.catalog.read().map(|c| c.indices.values().cloned().collect()).unwrap_or_default();
                    for i in list {
                        let Some(iv) = i.settings.read().ok().map(|s| s.refresh_interval.clone().unwrap_or_else(|| "1s".into())).and_then(|x| util::parse_duration(&x)) else { continue };
                        let t = last.entry(i.name.clone()).or_insert_with(Instant::now);
                        if t.elapsed() >= iv {
                            *t = Instant::now();
                            if let Err(e) = i.refresh_scheduled() {
                                cdb_common::log!(Module::Ingest, Level::Warn, "background refresh failed"; index = i.name.as_str(), error = e.reason.as_str());
                            }
                        }
                    }
                }
            })
            .expect("refresher");
    }

    // index lifecycle policies run on a single node
    if cluster_node.is_none() {
        let server = server.clone();
        let stop = stop.clone();
        ilmrun::RUNNER.store(true, Ordering::Relaxed);
        std::thread::Builder::new()
            .name("ilm".into())
            .spawn(move || ilmrun::runner(server, stop))
            .expect("ilm");
    }

    // background merges by the merge policy (in a cluster, the node merges its primary copies)
    if cluster_node.is_none() && merge_policy::enabled() {
        let server = server.clone();
        let stop = stop.clone();
        std::thread::Builder::new()
            .name("merger".into())
            .spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let list: Vec<_> = server.catalog.read().map(|c| c.indices.values().cloned().collect()).unwrap_or_default();
                    // the shards over their budget now: two of them are merged side by side (two merges each);
                    // a single one runs four merges. (One shard at a time fell behind a bulk load: its merges
                    // were left to the force-merge at the end.)
                    let due: Vec<(Arc<index::Index>, u32)> = list
                        .iter()
                        .flat_map(|i| (0..i.shard_count()).filter(|s| i.merge_wanted(*s)).map(|s| (i.clone(), s)))
                        .collect();
                    let alone = due.len() == 1;
                    let next = std::sync::atomic::AtomicUsize::new(0);
                    let merged = std::sync::atomic::AtomicBool::new(false);
                    let work = || {
                        while let Some((i, shard)) = due.get(next.fetch_add(1, Ordering::SeqCst)) {
                            // a merge of an index deleted meanwhile is dropped, not published
                            let exists = || server.catalog.read().is_ok_and(|c| c.indices.get(&i.name).is_some_and(|x| Arc::ptr_eq(x, i)));
                            if stop.load(Ordering::Relaxed) {
                                break;
                            }
                            if !exists() {
                                continue;
                            }
                            match i.merge_background(*shard, &exists, alone) {
                                Ok(m) => {
                                    merged.fetch_or(m, Ordering::Relaxed);
                                }
                                Err(e) => cdb_common::log!(Module::Ingest, Level::Warn, "background merge failed"; index = i.name.as_str(), error = e.reason.as_str()),
                            }
                        }
                    };
                    if due.len() > 1 {
                        std::thread::scope(|sc| {
                            sc.spawn(work);
                            work();
                        });
                    } else {
                        work();
                    }
                    // the next round starts at once while shards are over their budget
                    if !merged.load(Ordering::Relaxed) {
                        std::thread::sleep(merge_policy::IDLE);
                    }
                }
            })
            .expect("merger");
    }

    let s2 = server.clone();
    let probe_node = cluster_node.clone();
    let handler: http::Handler = Arc::new(move |req: &http::Request| {
        // orchestrator probes: open to everyone, carry no data
        match req.path.as_str() {
            "/_health/live" => return http::Response::json(200, b"{\"live\":true}".to_vec()),
            "/_health/ready" => {
                let ready = probe_node.as_ref().is_none_or(|n| n.probe_ready());
                return http::Response::json(
                    if ready { 200 } else { 503 },
                    format!("{{\"ready\":{ready}}}").into_bytes(),
                );
            }
            _ => {}
        }
        if let Some(denied) = auth::check(req) {
            obs::count(
                "http_requests_total",
                &[("endpoint", "denied"), ("status", &denied.status.to_string())],
                1,
            );
            return denied;
        }
        if req.path == "/_prometheus/metrics" {
            let mut out = String::new();
            cdb_common::metrics::METRICS
                .memory_used_bytes
                .set(s2.budget.used() as i64);
            cdb_common::metrics::METRICS.render_prometheus(&mut out);
            obs::render(&mut out, &s2.metric_gauges());
            return http::Response::text(200, out);
        }
        // request metrics by kind and status, trace (OpenTelemetry), slow log
        let t0 = std::time::Instant::now();
        let ep = obs::endpoint(&req.method, &req.path);
        let trace = obs::Trace::start(req.header("traceparent"));
        // (the read of the request: from its first byte to here, the admission queue included)
        let read_start = trace.as_ref().and_then(|_| http::read_start());
        if let (Some(t), Some(r)) = (&trace, read_start) {
            t.span_at(0, "http.read", r, t0, serde_json::json!({"bytes": req.body.len()}));
        }
        obs::set_current(trace.clone());
        let mut resp = s2.handle(req);
        obs::set_current(None);
        let took = t0.elapsed();
        obs::count(
            "http_requests_total",
            &[("endpoint", ep), ("status", &resp.status.to_string())],
            1,
        );
        obs::observe("http_request_seconds", &[("endpoint", ep)], took);
        if let Some(t) = trace {
            // the slow log line and the trace are finished once the response is written (or its write failed:
            // `http.write` then has `ok` false): compression and the socket write are stages too, and the total
            // runs to the last byte
            let (method, path, status) = (req.method.clone(), req.path.clone(), resp.status);
            let body = req.body[..req.body.len().min(4096)].to_vec();
            let first = read_start.unwrap_or(t0);
            resp.on_sent = Some(Box::new(move |sent: http::Sent| {
                t.span_at(
                    0,
                    "http.encode",
                    sent.start,
                    sent.encoded,
                    serde_json::json!({"gzip": sent.gzip}),
                );
                t.span_at(
                    0,
                    "http.write",
                    sent.encoded,
                    sent.done,
                    serde_json::json!({"bytes": sent.bytes, "ok": sent.ok}),
                );
                let total = sent.done.saturating_duration_since(first);
                if !ep.starts_with("internal") {
                    obs::slowlog(ep, &path, &body, took, Some(total), status, Some(&t));
                }
                let name = if ep.starts_with("internal") {
                    format!("internal {path}")
                } else {
                    format!("{method} {ep}")
                };
                t.finish(&name, t0, serde_json::json!({"http.method": method, "http.target": path, "http.status_code": status, "ryntar.endpoint": ep}));
            }));
        } else if !ep.starts_with("internal") {
            obs::slowlog(ep, &req.path, &req.body, took, None, resp.status, None);
        }
        resp
    });
    cdb_common::log!(Module::Core, Level::Info, "ryntar-server listening"; addr = addr.as_str(), version = ES_VERSION);
    if let Err(e) = http::serve(&addr, handler, limits, stop) {
        eprintln!("error: listen {addr}: {e}");
        std::process::exit(1);
    }
    // orderly shutdown (SIGTERM/SIGINT): the slow log lines still queued to its writer thread are written before
    // the process exits; a stuck stderr delays the exit by at most the timeout
    obs::flush_slowlog(Duration::from_secs(2));
}
