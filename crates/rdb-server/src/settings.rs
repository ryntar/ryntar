//! The settings of a server: a struct for embedding programs, and its values from the command line and the
//! environment for `ryntar-server`.
use crate::auth::{self, Credential, Role};
use crate::http::Limits;
use crate::inference::OPENAI;
use rdb_common::config::{parse_cli, parse_size};
use rdb_common::sync::Arc;
use std::path::PathBuf;
use std::time::Duration;

/// Why a server could not be configured, started or shut down.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// A setting is wrong.
    Config(String),
    /// A route cannot be registered: its pattern is malformed or its path belongs to the Elasticsearch API.
    Route(String),
    /// The data could not be opened or the node not started.
    Start(String),
    /// The address could not be listened on.
    Listen(String),
    /// A server runs in this process already, or one that cannot be followed by another has run.
    AlreadyRunning(String),
    /// The shutdown is not clean: data was not written out, or work was still running at the end of the timeout.
    Shutdown(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Config(m)
            | Error::Route(m)
            | Error::Start(m)
            | Error::Listen(m)
            | Error::AlreadyRunning(m)
            | Error::Shutdown(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for Error {}

/// The PEM files of TLS. They are read again within ten seconds after a change; files that cannot be used then are
/// reported in the log and the old ones stay in use.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TlsConfig {
    /// The certificate of the server, followed by the intermediate ones.
    pub cert: PathBuf,
    /// Its private key, without a passphrase.
    pub key: PathBuf,
    /// If set, clients must present a certificate signed by one of these authorities (in a cluster the other nodes
    /// too: they present their `cert`). It opens the connection; who the client is, [`Config::credentials`] decide.
    pub client_ca: Option<PathBuf>,
    /// In cluster mode: the authorities that sign the certificates of the nodes. A node connects to others only if
    /// their certificates name the host of their address.
    pub ca: Option<PathBuf>,
}

/// The settings of a server. The defaults are those of `ryntar-server` started without flags and variables.
#[derive(Clone)]
pub struct Config {
    /// Address to listen on, `host:port`; port 0 takes a free one ([`crate::Server::addr`] tells which).
    /// Default `127.0.0.1:9200`.
    pub http_addr: String,
    /// TLS on `http_addr`, for clients and for the other nodes of a cluster. Default: none, plain HTTP.
    pub tls: Option<TlsConfig>,
    /// Data directory. Default `./data`.
    pub data_dir: PathBuf,
    /// Memory limit in bytes for caches, searches and indexing buffers. Default: 75% of the memory of the machine
    /// or the container; a program with memory needs of its own should set it.
    pub memory_limit: Option<usize>,
    /// Returns memory that is free, but kept by the allocator of the program, to the system (`mi_collect(true)` of
    /// mimalloc, `malloc_trim(0)` of glibc). Called from a thread of the server, up to 100 times a second, while the
    /// process is close to the memory of the machine or the container. Default: none.
    pub release_memory: Option<fn()>,
    /// The program that reads the files of the ingest processor `attachment`: `ryntar-server`, or one that calls
    /// [`crate::read_file`] when its first argument is [`crate::READ_FILE`]. Each file is then read by a process of its
    /// own, with a limit of memory and time. Default: none, files are read in this process, where only the reading of a
    /// PDF has the limit of time.
    pub read_files_with: Option<PathBuf>,
    /// The start waits up to five minutes for a data directory that another process still has; once this is true, it ends
    /// with an error instead. Default: none.
    pub stop_waiting: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Block cache in bytes; at most 15% of the memory limit is used. Default: 40% of the memory limit.
    pub block_cache_size: Option<usize>,
    /// Memory for what running searches hold, in bytes. Default: 40% of the memory limit.
    pub query_memory: Option<usize>,
    /// Memory for indexing, in bytes. Default: 30% of the memory limit.
    pub ingest_memory: Option<usize>,
    /// Threads of the search pool; 0 (default): one per core.
    pub threads: usize,
    /// Limits of the HTTP layer.
    pub http: Limits,
    pub cluster_name: String,
    pub node_name: String,
    /// Clients that may use the server. Empty (default): authentication is off and every request is allowed.
    pub credentials: Vec<Credential>,
    /// Secret shared by the nodes of a cluster, at least 16 characters; required in cluster mode.
    pub cluster_secret: Option<String>,
    /// Directories under which snapshot repositories of the type `fs` may live. Default: none.
    pub path_repo: Vec<String>,
    /// Storage endpoints besides Google's that snapshot repositories may name. Default: none.
    pub gcs_endpoints: Vec<String>,
    /// Endpoints of S3-compatible services that snapshot repositories of the type `s3` may name, besides those of
    /// Amazon. Default: none. (Credentials come from the environment: `RYNTAR_S3_CLIENT_*`.)
    pub s3_endpoints: Vec<String>,
    /// The clusters a `_reindex` may read from (`source.remote`), each as `host:port`; `*` stands for any characters.
    /// Default: none.
    pub reindex_remote_whitelist: Vec<String>,
    /// PEM file with the authorities that sign the certificates of those clusters. Default: the built-in list of public
    /// ones.
    pub reindex_ssl_ca: Option<PathBuf>,
    /// The services inference endpoints may call, each as `host:port`; `*` stands for any characters. Default:
    /// `api.openai.com:443`; empty: none.
    pub inference_hosts: Vec<String>,
    /// Directory of the word lists, synonyms and user dictionaries analysis settings name (`config/` of
    /// Elasticsearch): a path in the settings cannot lead out of it. Default: none, such settings are refused.
    pub path_conf: Option<PathBuf>,
    /// Directory of the databases (`.mmdb` files) the processors `geoip` and `ip_location` look addresses up in; a file
    /// that is changed there is noticed at once. Default: `ingest-geoip` in the directory above.
    pub geoip_dir: Option<PathBuf>,
    /// Requests that take at least this many milliseconds are written to the slow log (JSON lines on stderr).
    /// Default: off.
    pub slowlog_ms: Option<u64>,
    /// OTLP/HTTP endpoint for traces, e.g. `http://collector:4318/v1/traces`. Default: none.
    pub otlp_endpoint: Option<String>,
    /// Fraction of requests traced, 0 to 1. Default 0.
    pub trace_sample: f64,
    /// Service name in the traces.
    pub service_name: String,
    /// How long a shutdown waits for running work (in a cluster: for the shards to move to other nodes).
    /// Default 120 s.
    pub drain_timeout: Duration,
    /// Cluster mode. Default: a single node.
    pub cluster: Option<ClusterConfig>,
    /// The kv module (the Redis protocol). Default: off.
    pub kv: Option<KvConfig>,
    /// The MCP endpoint `/_mcp` (scripts in a sandbox, `mcp.rs`). Default: off.
    pub mcp: Option<McpConfig>,
    /// Origins (`https://app.example`) whose pages may call `/_mcp`, `/_kv` and `/_queue` from a browser
    /// (`--allowed-origins`). Default: only pages of the server itself.
    pub allowed_origins: Vec<String>,
}

/// The MCP endpoint: limits of one script call.
#[derive(Clone, Debug, PartialEq)]
pub struct McpConfig {
    /// wall time of a call (`--mcp-timeout-ms`, default 5000)
    pub timeout: Duration,
    /// memory of the script's interpreter (`--mcp-memory`, default 64mb)
    pub memory: usize,
    /// database operations a call may make (`--mcp-max-ops`, default 100)
    pub max_ops: usize,
}

impl Default for McpConfig {
    fn default() -> Self {
        McpConfig {
            timeout: Duration::from_millis(5000),
            memory: 64 << 20,
            max_ops: 100,
        }
    }
}

/// The kv module: keys in memory, pub/sub and queues over the Redis protocol, on a port of its own.
#[derive(Clone, Debug)]
pub struct KvConfig {
    /// `host:port` of the Redis protocol (`--kv-addr`, `RYNTAR_KV_ADDR`).
    pub addr: String,
    /// Memory for keys in bytes; it comes off `memory_limit`. Default: the keys share
    /// `memory_limit` with the search (docs/kv.md).
    pub maxmemory: Option<usize>,
    /// `noeviction` (default), `allkeys-lru`, `volatile-lru`, `allkeys-lfu`, `volatile-lfu`, `allkeys-random`,
    /// `volatile-random`, `volatile-ttl`.
    pub policy: String,
    /// `always`, `everysec` (default) or `no`.
    pub appendfsync: String,
    /// A journal and snapshots in `<data dir>/kv` (default); false: memory only.
    pub persist: bool,
    pub maxclients: usize,
    /// Shards of the keys in a cluster (`--kv-shards`): each data node holds the slots of one shard; 1
    /// (default): every node holds all keys, one of them takes writes.
    pub shards: usize,
    /// The name of the primary for Sentinel clients (`--kv-sentinel-name`), with one shard.
    pub sentinel_name: String,
}

impl Default for KvConfig {
    fn default() -> Self {
        KvConfig {
            addr: "127.0.0.1:6379".into(),
            maxmemory: None,
            policy: "noeviction".into(),
            appendfsync: "everysec".into(),
            persist: true,
            maxclients: 10_000,
            shards: 1,
            sentinel_name: "ryntar".into(),
        }
    }
}

/// (The cluster secret and the secrets of the credentials stay out of debug output.)
impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("http_addr", &self.http_addr)
            .field("tls", &self.tls)
            .field("data_dir", &self.data_dir)
            .field("memory_limit", &self.memory_limit)
            .field("http", &self.http)
            .field("credentials", &self.credentials)
            .field("cluster", &self.cluster)
            .finish_non_exhaustive()
    }
}

impl Default for Config {
    fn default() -> Self {
        Config {
            http_addr: "127.0.0.1:9200".into(),
            tls: None,
            data_dir: "./data".into(),
            memory_limit: None,
            release_memory: None,
            read_files_with: None,
            stop_waiting: None,
            block_cache_size: None,
            query_memory: None,
            ingest_memory: None,
            threads: 0,
            http: Limits::default(),
            cluster_name: "ryntar".into(),
            node_name: "ryntar-0".into(),
            credentials: Vec::new(),
            cluster_secret: None,
            path_repo: Vec::new(),
            gcs_endpoints: Vec::new(),
            s3_endpoints: Vec::new(),
            reindex_remote_whitelist: Vec::new(),
            inference_hosts: vec![OPENAI.into()],
            reindex_ssl_ca: None,
            path_conf: None,
            geoip_dir: None,
            slowlog_ms: None,
            otlp_endpoint: None,
            trace_sample: 0.0,
            service_name: "ryntar".into(),
            drain_timeout: Duration::from_secs(120),
            cluster: None,
            kv: None,
            mcp: None,
            allowed_origins: Vec::new(),
        }
    }
}

/// A node of a cluster.
#[derive(Clone, Debug)]
pub struct ClusterConfig {
    /// The master-eligible nodes: (node id, `host:port`).
    pub masters: Vec<(String, String)>,
    /// Default: the variable `HOSTNAME`, or `node-0`.
    pub node_id: String,
    /// Address other nodes reach this one at. Default: `HOSTNAME` with the port of `http_addr`.
    pub advertise: Option<String>,
    pub zone: String,
    /// Comma-separated: `master`, `data`, `coordinator`.
    pub roles: String,
    /// Object store of the cluster. Default: `objects` in the data directory.
    pub store: Option<String>,
    /// Acknowledged writes are journaled in the object store.
    pub wal: bool,
}

/// The host name a node takes its default id and address from.
pub(crate) fn hostname() -> String {
    std::env::var("HOSTNAME").unwrap_or_else(|_| "node-0".into())
}

impl Default for ClusterConfig {
    fn default() -> Self {
        ClusterConfig {
            masters: Vec::new(),
            node_id: hostname(),
            advertise: None,
            zone: "default".into(),
            roles: "master,data,coordinator".into(),
            store: None,
            wal: true,
        }
    }
}

/// The options of the server besides those of `rdb_common` (`--name`, `RYNTAR_NAME`): name, what it is.
const FLAGS: &[(&str, &str)] = &[
    ("http-addr", "address of the HTTP API, 127.0.0.1:9200"),
    ("http-max-body", "largest request body, 100MB"),
    ("http-max-inflight", "requests that run at once, 64"),
    ("http-queue", "requests that wait for a place, 1000"),
    ("http-queue-timeout-ms", "how long they wait, 30000"),
    ("http-idle-timeout-s", "how long a connection may be idle, 3600"),
    ("http-max-connections", "open connections, 4096"),
    ("http-header-timeout-s", "time for the headers of a request, 30"),
    ("http-body-timeout-s", "time for a body beside its size, 30"),
    ("http-min-body-rate", "slowest upload, bytes a second"),
    ("http-write-timeout-s", "time a client may take to read, 60"),
    ("tls-cert", "certificate (PEM): the server speaks HTTPS"),
    ("tls-key", "its key (PEM)"),
    ("tls-client-ca", "only clients with a certificate of this CA"),
    ("tls-ca", "CA of the other nodes"),
    ("password-file", "file with the password of the user [elastic]"),
    ("auth-file", "file with users: name:role:password"),
    ("allowed-origins", "sites whose pages may call /_kv, /_queue and /_mcp"),
    ("cluster-name", "name of the cluster"),
    ("node-name", "name of the node"),
    (
        "masters",
        "cluster mode: id=host:port of the master nodes, comma-separated",
    ),
    ("node-id", "id of this node"),
    ("advertise", "address other nodes reach this one at"),
    ("zone", "availability zone of the node"),
    ("roles", "master,data,coordinator"),
    ("store", "object store of the cluster"),
    (
        "wal",
        "store | off: acknowledged writes are journaled in the object store",
    ),
    ("cluster-secret-file", "file with the secret the nodes share"),
    ("path-repo", "directories fs repositories may be in, comma-separated"),
    ("path-conf", "directory of analysis files"),
    ("geoip-dir", "directory of the .mmdb files for the geoip processor"),
    ("gcs-endpoints", "endpoints a gcs repository may name"),
    ("s3-endpoints", "endpoints an s3 repository may name"),
    (
        "reindex-remote-whitelist",
        "clusters _reindex may read from, host:port, comma-separated",
    ),
    (
        "reindex-ssl-ca",
        "authorities of the certificates of those clusters (PEM)",
    ),
    (
        "inference-hosts",
        "services inference endpoints may call, host:port, comma-separated; none: no service",
    ),
    ("slowlog-ms", "requests slower than this are logged"),
    ("otlp-endpoint", "where traces go (OTLP over HTTP)"),
    ("trace-sample", "share of the requests traced, 0 to 1"),
    ("service-name", "name of the service in traces"),
    ("drain-timeout-s", "how long a stop waits for running requests, 120"),
    ("mcp", "true: the MCP endpoint /_mcp"),
    ("mcp-timeout-ms", "time of an MCP program, 5000"),
    ("mcp-memory", "memory of an MCP program"),
    ("mcp-max-ops", "calls an MCP program may make, 100"),
    ("kv-addr", "address of the Redis protocol; without it kv is off"),
    (
        "kv-maxmemory",
        "memory of kv; without it kv shares the memory of the caches",
    ),
    ("kv-maxmemory-policy", "what is evicted, as in Redis"),
    ("kv-appendfsync", "always | everysec | no"),
    ("kv-persist", "false: keys are in memory only"),
    ("kv-maxclients", "connections of kv"),
    ("kv-shards", "shards of kv in a cluster, 1"),
    ("kv-sentinel-name", "name of the primary for Sentinel clients"),
];

/// The text of `--help`.
pub fn help() -> String {
    let mut out = String::from(
        "ryntar-server [--option value | --option=value ...]\n\nEvery option is also read from the environment: --http-addr is RYNTAR_HTTP_ADDR.\n\n",
    );
    let mut line = |name: &str, what: &str| out.push_str(&format!("  --{name:<26}{what}\n"));
    line("config", "configuration file (TOML)");
    for (name, default, what) in rdb_common::config::OPTIONS.iter().filter(|o| is_common(o.0)) {
        let default = if default.is_empty() {
            String::new()
        } else {
            format!(" (default {default})")
        };
        line(&name.replace('_', "-"), &format!("{what}{default}"));
    }
    for (name, what) in FLAGS {
        line(name, what);
    }
    out
}

/// The options of `rdb_common::config` that this program follows (the others are for the engine alone).
fn is_common(name: &str) -> bool {
    const OF_SERVER: [&str; 9] = [
        "data_dir",
        "memory_limit",
        "threads",
        "block_cache_size",
        "query_memory",
        "ingest_memory",
        "log_level",
        "log_format",
        "log_modules",
    ];
    OF_SERVER.contains(&name)
}

/// Refuses what is no option: the server would start without the limit or the users it was meant to have.
fn check_names(args: &[String]) -> Result<(), String> {
    let mut i = 0;
    while i < args.len() {
        let Some(a) = args[i].strip_prefix("--") else {
            return Err(format!("unexpected argument [{}] (see --help)", args[i]));
        };
        let (name, value) = a.split_once('=').map_or((a, None), |(n, v)| (n, Some(v)));
        let common = name.replace('-', "_");
        let known = common == "config" || FLAGS.iter().any(|f| f.0 == name) || is_common(&common);
        if common == "slow_query_ms" {
            return Err(format!(
                "unknown option --{name}: the log of slow searches is --slowlog-ms"
            ));
        }
        if !known {
            return Err(format!("unknown option --{name} (see --help)"));
        }
        i += 1;
        if value.is_none() {
            match args.get(i) {
                // (`--mcp` alone turns it on)
                next if name == "mcp" && next.is_none_or(|v| v.starts_with("--")) => {}
                // (the next option is none: a server would start with a directory or a password of its name)
                next if next.is_none_or(|v| v.starts_with("--")) => {
                    return Err(format!("option --{name} requires a value"));
                }
                _ => i += 1,
            }
        }
    }
    Ok(())
}

fn flag(rest: &[String], name: &str, env: &str, default: &str) -> String {
    debug_assert!(FLAGS.iter().any(|f| f.0 == name), "{name} is not in FLAGS");
    let mut i = rest.len();
    while i > 0 {
        i -= 1;
        if let Some(v) = rest[i].strip_prefix(&format!("--{name}=")) {
            return v.to_string();
        }
        if rest[i] == format!("--{name}") {
            if let Some(v) = rest.get(i + 1) {
                return v.clone();
            }
        }
    }
    std::env::var(env).unwrap_or_else(|_| default.to_string())
}

/// The roles of a node of a cluster, by their names.
pub(crate) fn has_role(roles: &str, role: &str) -> bool {
    roles.split(',').any(|r| r.trim() == role)
}

/// Refuses roles there are not: a node without the one that was meant would do nothing, and say nothing.
pub(crate) fn check_roles(roles: &str) -> Result<(), Error> {
    const ALL: [&str; 3] = ["master", "data", "coordinator"];
    match roles.split(',').map(str::trim).find(|r| !ALL.contains(r)) {
        None => Ok(()),
        Some(r) => Err(Error::Config(format!(
            "--roles / RYNTAR_ROLES: [{r}] is no role; there are {}",
            ALL.join(", ")
        ))),
    }
}

/// Refuses a variable that is there but says nothing (`RYNTAR_PASSWORD=${DB_PASSWORD}` with the other one not set): the
/// server was meant to be closed, and must not start open.
fn not_blank(env: &str) -> Result<(), String> {
    match std::env::var(env) {
        Ok(v) if v.trim().is_empty() => Err(format!("{env} is set but empty: give it a value or do not set it")),
        Err(std::env::VarError::NotUnicode(_)) => Err(format!("{env} is not valid UTF-8")),
        _ => Ok(()),
    }
}

/// The file with secrets that `--<name>` or `env` gives; empty: neither is there.
fn path_flag(rest: &[String], name: &str, env: &str) -> Result<String, String> {
    const NONE: &str = "\0";
    if matches!(std::env::var(env), Err(std::env::VarError::NotUnicode(_))) {
        return Err(format!("{env} is not valid UTF-8"));
    }
    let v = flag(rest, name, env, NONE);
    if v == NONE {
        return Ok(String::new());
    }
    if v.trim().is_empty() {
        return Err(format!("--{name} / {env} is given but empty"));
    }
    Ok(v)
}

/// Reads a secret from `--<name>-file` / `<ENV>_FILE` (preferred: a mounted secret) or from `<ENV>`.
/// Secrets are deliberately not accepted as plain command-line values: those are visible in the process list.
fn secret(rest: &[String], name: &str, env: &str) -> Result<Option<String>, String> {
    let file = path_flag(rest, &format!("{name}-file"), &format!("{env}_FILE"))?;
    let value = if file.is_empty() {
        not_blank(env)?;
        std::env::var(env).unwrap_or_default()
    } else {
        let text = std::fs::read_to_string(&file).map_err(|e| format!("{name} file {file}: {e}"))?;
        // (a server meant to be closed must not start open)
        if text.trim().is_empty() {
            return Err(format!("{name} file {file} is empty"));
        }
        text
    };
    let value = value.trim().to_string();
    Ok((!value.is_empty()).then_some(value))
}

pub(crate) fn check_cluster_secret(secret: Option<&str>, cluster: bool) -> Result<(), Error> {
    match secret {
        Some(s) if s.len() < auth::MIN_CLUSTER_SECRET => Err(Error::Config(format!(
            "the cluster secret must be at least {} characters",
            auth::MIN_CLUSTER_SECRET
        ))),
        // (it goes into a header; with a line break in it no node would hear another, and none would say why)
        Some(s) if s.contains(|c: char| c.is_control() && c != '\t') => {
            Err(Error::Config("the cluster secret must be a single line".into()))
        }
        None if cluster => Err(Error::Config(
            "cluster mode requires a cluster secret shared by all nodes: set RYNTAR_CLUSTER_SECRET_FILE \
             (or --cluster-secret-file, or RYNTAR_CLUSTER_SECRET); node-to-node endpoints are \
             authenticated with it"
                .into(),
        )),
        _ => Ok(()),
    }
}

/// The credentials of the auth file and the password of the built-in superuser.
fn credentials(rest: &[String]) -> Result<Vec<Credential>, String> {
    let mut credentials = Vec::new();
    let file = path_flag(rest, "auth-file", "RYNTAR_AUTH_FILE")?;
    if !file.is_empty() {
        let text = std::fs::read_to_string(&file).map_err(|e| format!("auth file {file}: {e}"))?;
        credentials = auth::parse_credentials(&text).map_err(|e| format!("auth file {file}: {e}"))?;
        if credentials.is_empty() {
            return Err(format!("auth file {file} names no user"));
        }
    }
    // the same convention as the Elasticsearch image: a password for the built-in superuser
    if let Some(password) = secret(rest, "password", "RYNTAR_PASSWORD")? {
        if credentials.iter().any(|c| c.name == "elastic") {
            return Err("user [elastic] is defined both in the auth file and by RYNTAR_PASSWORD".into());
        }
        credentials.push(Credential::new("elastic", password, Role::Admin));
    }
    Ok(credentials)
}

fn tls_config(rest: &[String]) -> Result<Option<TlsConfig>, Error> {
    // (given but empty: the server was meant to speak TLS, and must not start without)
    let path = |name: &str, env: &str| match path_flag(rest, name, env) {
        Ok(v) => Ok(Some(v).filter(|v| !v.is_empty()).map(PathBuf::from)),
        Err(e) => Err(Error::Config(e)),
    };
    let (cert, key) = (path("tls-cert", "RYNTAR_TLS_CERT")?, path("tls-key", "RYNTAR_TLS_KEY")?);
    let client_ca = path("tls-client-ca", "RYNTAR_TLS_CLIENT_CA")?;
    let ca = path("tls-ca", "RYNTAR_TLS_CA")?;
    match (cert, key) {
        (Some(cert), Some(key)) => Ok(Some(TlsConfig {
            cert,
            key,
            client_ca,
            ca,
        })),
        (None, None) if client_ca.is_none() && ca.is_none() => Ok(None),
        _ => Err(Error::Config(
            "TLS needs both a certificate and its key: --tls-cert and --tls-key (RYNTAR_TLS_CERT, RYNTAR_TLS_KEY)"
                .into(),
        )),
    }
}

fn core_config(args: &[String]) -> Result<rdb_common::config::Config, Error> {
    let env: Vec<(String, String)> = std::env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        .collect();
    parse_cli(args)
        .and_then(|cli| rdb_common::config::Config::load(&cli, &env))
        .map_err(|e| Error::Config(e.to_string()))
}

/// Applies the log settings of the command line `args` (without the program name), the `RYNTAR_*` variables and
/// the configuration file (`log_level`, `log_format`, `log_modules`) to the log of the process, written to stderr.
/// The library never calls it.
pub fn init_logging(args: &[String]) -> Result<(), Error> {
    core_config(args)?.apply_logging();
    let names = std::env::vars_os().filter_map(|(k, _)| k.into_string().ok());
    for name in names.filter(|n| is_unknown_variable(n)) {
        rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "a variable the server does not know has no effect: see --help"; variable = name.as_str());
    }
    Ok(())
}

/// Variables that are no options (all others are, by their names in capitals).
const VARIABLES: [&str; 8] = [
    "CONFIG",
    "PASSWORD",
    "CLUSTER_SECRET",
    "DESTRUCTIVE_REQUIRES_NAME",
    "BACKGROUND_MERGE",
    "BUILD_THREADS",
    "BUILD_SLOTS",
    "STORE_FSYNC",
];

/// Whether a `RYNTAR_*` variable is none of the server: a server with a typo in `RYNTAR_AUTH_FILE` is open. (Told, not
/// refused: Kubernetes gives a pod variables of its own for each service, such as `RYNTAR_SERVICE_HOST` of `ryntar`.)
fn is_unknown_variable(name: &str) -> bool {
    let Some(name) = name.strip_prefix("RYNTAR_") else {
        return false;
    };
    let option = name.to_ascii_lowercase();
    let known = VARIABLES.contains(&name)
        || name.starts_with("S3_CLIENT_")
        || FLAGS.iter().any(|f| f.0 == option.replace('_', "-"))
        || is_common(&option);
    let of_kubernetes = name.ends_with("SERVICE_HOST")
        || name.contains("SERVICE_PORT")
        || name == "PORT"
        || name.ends_with("_PORT")
        || name.contains("PORT_") && (name.contains("_TCP") || name.contains("_UDP"));
    !known && !of_kubernetes
}

impl Config {
    /// The settings `ryntar-server` would take from the command line `args` (without the program name), the
    /// `RYNTAR_*` variables and the configuration file they name. Unknown options are errors, as there. The log
    /// settings are not part of them: see [`init_logging`].
    pub fn from_args(args: &[String]) -> Result<Config, Error> {
        check_names(args).map_err(Error::Config)?;
        let core = core_config(args)?;
        let get = |name: &str, env: &str, default: &str| flag(args, name, env, default);
        // (the first value that cannot be read: a limit with a typo in it must not become the default)
        let unread = std::cell::RefCell::new(None);
        let read = |name: &str, env: &str, what: &str, parse: &dyn Fn(&str) -> Option<u64>| -> Option<usize> {
            let v = get(name, env, "");
            let v = v.trim();
            if v.is_empty() {
                return None;
            }
            let n = parse(v).and_then(|n| usize::try_from(n).ok());
            if n.is_none() {
                unread
                    .borrow_mut()
                    .get_or_insert(format!("--{name} / {env}: expected {what}, got '{v}'"));
            }
            n
        };
        let num = |name: &str, env: &str, default: u64| {
            read(name, env, "an integer ≥ 0", &|v| v.parse().ok()).unwrap_or(default as usize)
        };
        const MOST: u64 = 10 * 365 * 86_400;
        // (none of these works with nothing, and a time without an end is one that no clock can show)
        let some = |name: &str, env: &str, default: u64| {
            let what = "an integer from 1 to 315360000";
            let n = read(name, env, what, &|v| v.parse().ok().filter(|n| (1..=MOST).contains(n)));
            n.unwrap_or(default as usize)
        };
        let size_of = |name: &str, env: &str| read(name, env, "a size such as 512MB", &|v| parse_size(v));
        let size = |name: &str, env: &str, default: usize| size_of(name, env).unwrap_or(default);
        let on = |name: &str, env: &str, default: bool| {
            let n = read(name, env, "true or false", &|v| match v.to_ascii_lowercase().as_str() {
                "true" | "1" | "on" | "yes" => Some(1),
                "false" | "0" | "off" | "no" => Some(0),
                _ => None,
            });
            n.map_or(default, |n| n == 1)
        };
        let share = |v: &str| v.trim().parse::<f64>().ok().filter(|s| (0.0..=1.0).contains(s));
        let list = |name: &str, env: &str| -> Vec<String> {
            get(name, env, "")
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        };
        let d = Config::default();
        let http = Limits {
            max_body: size("http-max-body", "RYNTAR_HTTP_MAX_BODY", d.http.max_body),
            max_inflight: some("http-max-inflight", "RYNTAR_HTTP_MAX_INFLIGHT", 64),
            max_queue: num("http-queue", "RYNTAR_HTTP_QUEUE", 1000),
            queue_timeout: Duration::from_millis(
                (num("http-queue-timeout-ms", "RYNTAR_HTTP_QUEUE_TIMEOUT_MS", 30_000) as u64).min(MOST * 1000),
            ),
            idle_timeout: Duration::from_secs(some("http-idle-timeout-s", "RYNTAR_HTTP_IDLE_TIMEOUT_S", 3600) as u64),
            max_connections: some("http-max-connections", "RYNTAR_HTTP_MAX_CONNECTIONS", 4096),
            header_timeout: Duration::from_secs(
                some("http-header-timeout-s", "RYNTAR_HTTP_HEADER_TIMEOUT_S", 30) as u64
            ),
            body_timeout: Duration::from_secs(some("http-body-timeout-s", "RYNTAR_HTTP_BODY_TIMEOUT_S", 30) as u64),
            min_body_rate: size("http-min-body-rate", "RYNTAR_HTTP_MIN_BODY_RATE", d.http.min_body_rate),
            write_timeout: Duration::from_secs(some("http-write-timeout-s", "RYNTAR_HTTP_WRITE_TIMEOUT_S", 60) as u64),
        };
        let masters = get("masters", "RYNTAR_MASTERS", "\0");
        // (a server of a cluster that is not told its masters must not start as one of its own)
        if masters.split(',').all(|m| m.trim().is_empty()) {
            return Err(Error::Config(
                "--masters / RYNTAR_MASTERS is given but names no node: name=host:port, or do not set it".into(),
            ));
        }
        let masters = masters.trim_matches('\0');
        let cluster_secret = secret(args, "cluster-secret", "RYNTAR_CLUSTER_SECRET").map_err(Error::Config)?;
        check_cluster_secret(cluster_secret.as_deref(), !masters.is_empty())?;
        let cluster = if masters.is_empty() {
            None
        } else {
            let c = ClusterConfig::default();
            check_roles(&get("roles", "RYNTAR_ROLES", &c.roles))?;
            let given = |name: &str, env: &str| {
                let unset = "\0";
                Some(get(name, env, unset)).filter(|v| v != unset)
            };
            Some(ClusterConfig {
                masters: masters
                    .split(',')
                    .filter(|m| !m.trim().is_empty())
                    .map(|m| match m.split_once('=') {
                        Some((a, b)) => Ok((a.trim().to_string(), b.trim().to_string())),
                        None => Err(Error::Config(format!(
                            "--masters / RYNTAR_MASTERS: [{m}] is not of the form name=host:port"
                        ))),
                    })
                    .collect::<Result<_, _>>()?,
                node_id: get("node-id", "RYNTAR_NODE_ID", &c.node_id),
                advertise: given("advertise", "RYNTAR_ADVERTISE"),
                zone: get("zone", "RYNTAR_ZONE", &c.zone),
                roles: get("roles", "RYNTAR_ROLES", &c.roles),
                store: given("store", "RYNTAR_STORE"),
                // store (default): every acknowledged shard bulk is journaled in the object store; off: replicas only
                wal: read("wal", "RYNTAR_WAL", "store or off", &|v| match v {
                    "store" => Some(1),
                    "off" => Some(0),
                    _ => None,
                }) != Some(0),
            })
        };
        // the standard OpenTelemetry variables are accepted too (OTEL_EXPORTER_OTLP_ENDPOINT — the base,
        // + /v1/traces)
        let otel_base = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
            .ok()
            .filter(|s| !s.is_empty())
            .map(|b| format!("{}/v1/traces", b.trim_end_matches('/')));
        let otel_ratio = std::env::var("OTEL_TRACES_SAMPLER_ARG").unwrap_or_else(|_| "0".into());
        let config = Config {
            http_addr: get("http-addr", "RYNTAR_HTTP_ADDR", &d.http_addr),
            tls: tls_config(args)?,
            data_dir: core.data_dir,
            memory_limit: Some(core.memory_limit),
            release_memory: None,
            read_files_with: None,
            stop_waiting: None,
            block_cache_size: Some(core.block_cache_size),
            query_memory: Some(core.query_memory),
            ingest_memory: Some(core.ingest_memory),
            threads: core.threads,
            http,
            cluster_name: get("cluster-name", "RYNTAR_CLUSTER_NAME", &d.cluster_name),
            node_name: get("node-name", "RYNTAR_NODE_NAME", &d.node_name),
            credentials: credentials(args).map_err(Error::Config)?,
            cluster_secret,
            path_repo: list("path-repo", "RYNTAR_PATH_REPO"),
            gcs_endpoints: list("gcs-endpoints", "RYNTAR_GCS_ENDPOINTS"),
            s3_endpoints: list("s3-endpoints", "RYNTAR_S3_ENDPOINTS"),
            reindex_remote_whitelist: list("reindex-remote-whitelist", "RYNTAR_REINDEX_REMOTE_WHITELIST"),
            reindex_ssl_ca: Some(get("reindex-ssl-ca", "RYNTAR_REINDEX_SSL_CA", "").trim())
                .filter(|p| !p.is_empty())
                .map(PathBuf::from),
            inference_hosts: match list("inference-hosts", "RYNTAR_INFERENCE_HOSTS") {
                _ if get("inference-hosts", "RYNTAR_INFERENCE_HOSTS", "\0") == "\0" => d.inference_hosts.clone(),
                l if l.is_empty() => {
                    return Err(Error::Config(
                        "--inference-hosts / RYNTAR_INFERENCE_HOSTS is given but empty: name hosts, or [none]".into(),
                    ))
                }
                l if l == ["none"] => Vec::new(),
                l => l,
            },
            path_conf: Some(get("path-conf", "RYNTAR_PATH_CONF", "").trim())
                .filter(|p| !p.is_empty())
                .map(PathBuf::from),
            geoip_dir: Some(get("geoip-dir", "RYNTAR_GEOIP_DIR", "").trim())
                .filter(|p| !p.is_empty())
                .map(PathBuf::from),
            slowlog_ms: read("slowlog-ms", "RYNTAR_SLOWLOG_MS", "an integer ≥ 0", &|v| {
                v.parse().ok()
            })
            .map(|v| v as u64),
            otlp_endpoint: Some(get(
                "otlp-endpoint",
                "RYNTAR_OTLP_ENDPOINT",
                &otel_base.unwrap_or_default(),
            )),
            trace_sample: {
                read("trace-sample", "RYNTAR_TRACE_SAMPLE", "a share from 0 to 1", &|v| {
                    share(v).map(|_| 0)
                });
                // (the variable of OpenTelemetry may be the argument of a sampler that takes no share)
                share(&get("trace-sample", "RYNTAR_TRACE_SAMPLE", &otel_ratio)).unwrap_or(0.0)
            },
            service_name: get("service-name", "RYNTAR_SERVICE_NAME", &d.service_name),
            drain_timeout: Duration::from_secs(
                (num("drain-timeout-s", "RYNTAR_DRAIN_TIMEOUT_S", 120) as u64).min(MOST),
            ),
            cluster,
            allowed_origins: get("allowed-origins", "RYNTAR_ALLOWED_ORIGINS", "")
                .split(',')
                .map(|o| o.trim().trim_end_matches('/').to_string())
                .filter(|o| !o.is_empty())
                .collect(),
            mcp: {
                // (`--mcp` alone turns it on; `--mcp false` does not)
                let alone = args
                    .iter()
                    .position(|a| a == "--mcp")
                    .is_some_and(|i| args.get(i + 1).is_none_or(|v| v.starts_with("--")));
                (alone || on("mcp", "RYNTAR_MCP", false)).then(|| McpConfig {
                    timeout: Duration::from_millis(num("mcp-timeout-ms", "RYNTAR_MCP_TIMEOUT_MS", 5000) as u64),
                    memory: size("mcp-memory", "RYNTAR_MCP_MEMORY", McpConfig::default().memory),
                    max_ops: num("mcp-max-ops", "RYNTAR_MCP_MAX_OPS", 100),
                })
            },
            kv: {
                let addr = get("kv-addr", "RYNTAR_KV_ADDR", "");
                let k = KvConfig::default();
                (!addr.trim().is_empty()).then(|| KvConfig {
                    addr: addr.trim().to_string(),
                    maxmemory: size_of("kv-maxmemory", "RYNTAR_KV_MAXMEMORY"),
                    policy: get("kv-maxmemory-policy", "RYNTAR_KV_MAXMEMORY_POLICY", &k.policy),
                    appendfsync: get("kv-appendfsync", "RYNTAR_KV_APPENDFSYNC", &k.appendfsync),
                    persist: on("kv-persist", "RYNTAR_KV_PERSIST", true),
                    maxclients: num("kv-maxclients", "RYNTAR_KV_MAXCLIENTS", k.maxclients as u64),
                    shards: read("kv-shards", "RYNTAR_KV_SHARDS", "an integer from 1 to 1024", &|v| {
                        v.parse().ok().filter(|n| (1..=1024).contains(n))
                    })
                    .unwrap_or(1),
                    sentinel_name: get("kv-sentinel-name", "RYNTAR_KV_SENTINEL_NAME", &k.sentinel_name),
                })
            },
        };
        match unread.into_inner() {
            Some(e) => Err(Error::Config(e)),
            None => Ok(config),
        }
    }
}

/// The memory settings in bytes: the limit, the block cache, the search and the indexing quota.
pub(crate) struct Memory {
    pub limit: usize,
    pub block_cache: usize,
    pub query: usize,
    pub ingest: usize,
}

impl Memory {
    pub fn of(c: &Config) -> Result<Memory, Error> {
        let total = rdb_common::sysinfo::total_memory() as usize;
        let limit = c.memory_limit.unwrap_or((total as f64 * 0.75) as usize);
        if limit < 16 << 20 {
            return Err(Error::Config(format!("memory_limit: minimum 16MB, got {limit} bytes")));
        }
        if limit > total {
            return Err(Error::Config(format!(
                "memory_limit ({limit} bytes) exceeds available memory ({total} bytes accounting for cgroup)"
            )));
        }
        let part = |name: &str, v: Option<usize>, percent: usize| match v {
            Some(v) if v > limit => Err(Error::Config(format!(
                "{name} ({v} bytes) exceeds memory_limit ({limit} bytes)"
            ))),
            Some(v) => Ok(v),
            None => Ok(limit / 100 * percent),
        };
        Ok(Memory {
            limit,
            block_cache: part("block_cache_size", c.block_cache_size, 40)?.min(limit * 15 / 100),
            query: part("query_memory", c.query_memory, 40)?,
            ingest: part("ingest_memory", c.ingest_memory, 30)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn a_cluster_secret_is_one_line() {
        let check = |s| check_cluster_secret(Some(s), true).is_ok();
        assert!(check("0123456789abcdef") && check("a pass phrase of words") && check("пароль кластера"));
        assert!(!check("0123456789abcdef\n0123456789abcdef") && !check("short"));
    }

    #[test]
    fn an_empty_auth_or_password_file_does_not_open_the_server() {
        let f = std::env::temp_dir().join(format!("ryntar-empty-auth-{}", std::process::id()));
        for (flag, text) in [
            ("auth-file", ""),
            ("auth-file", "# nobody\n\n"),
            ("password-file", " \n"),
        ] {
            std::fs::write(&f, text).unwrap();
            let args = [format!("--{flag}"), f.display().to_string()];
            assert!(credentials(&args).is_err(), "{flag} {text:?}");
        }
        std::fs::write(&f, "a:read:x\n").unwrap();
        assert_eq!(
            credentials(&["--auth-file".into(), f.display().to_string()])
                .unwrap()
                .len(),
            1
        );
        let _ = std::fs::remove_file(&f);
    }

    #[test]
    fn command_line_without_flags_gives_the_defaults() {
        let c = Config::from_args(&[]).unwrap();
        let d = Config::default();
        assert_eq!((&c.http_addr, &c.data_dir), (&d.http_addr, &d.data_dir));
        assert_eq!(format!("{:?}", c.http), format!("{:?}", d.http));
        assert_eq!(c.slowlog_ms, None);
        assert_eq!(c.drain_timeout, d.drain_timeout);
        assert!(c.cluster.is_none() && c.credentials.is_empty());
        let (a, b) = (Memory::of(&c).unwrap(), Memory::of(&d).unwrap());
        let near = |a: usize, b: usize| a.abs_diff(b) <= 100;
        assert!(near(a.limit, b.limit) && near(a.block_cache, b.block_cache));
        assert!(near(a.query, b.query) && near(a.ingest, b.ingest));
    }

    #[test]
    fn a_mistyped_variable_is_told() {
        for known in [
            "AUTH_FILE",
            "MEMORY_LIMIT",
            "PASSWORD",
            "PASSWORD_FILE",
            "CLUSTER_SECRET_FILE",
            "S3_CLIENT_A_ACCESS_KEY",
        ] {
            assert!(!is_unknown_variable(&format!("RYNTAR_{known}")), "{known}");
        }
        for service in [
            "SERVICE_HOST",
            "SERVICE_PORT_HTTP",
            "PORT",
            "PORT_9200_TCP_ADDR",
            "DATA_SERVICE_HOST",
            "DATA_PORT",
        ] {
            assert!(!is_unknown_variable(&format!("RYNTAR_{service}")), "{service}");
        }
        for wrong in ["AUTH_FLE", "MEMORY_LIMT", "AUTHFILE"] {
            assert!(is_unknown_variable(&format!("RYNTAR_{wrong}")), "{wrong}");
        }
        assert!(!is_unknown_variable("PATH"));
    }

    #[test]
    fn command_line_flags() {
        let c = Config::from_args(&args(&[
            "--http-addr",
            "127.0.0.1:0",
            "--memory-limit=64MB",
            "--http-max-body=1KB",
            "--http-queue",
            "7",
            "--slowlog-ms=0",
            "--path-repo=/a, /b,",
            "--s3-endpoints=http://minio:9000",
            "--reindex-remote-whitelist=es:9200, *.example.org:9200",
            "--reindex-ssl-ca=/etc/ca.pem",
            "--inference-hosts=ollama:11434",
            "--path-conf=/etc/ryntar",
            "--geoip-dir=/var/geoip",
        ]))
        .unwrap();
        assert_eq!(c.http_addr, "127.0.0.1:0");
        assert_eq!(c.memory_limit, Some(64 << 20));
        assert_eq!((c.http.max_body, c.http.max_queue), (1024, 7));
        assert_eq!(c.http.idle_timeout, Duration::from_secs(3600));
        assert_eq!(c.slowlog_ms, Some(0));
        assert_eq!(c.path_repo, ["/a", "/b"]);
        assert_eq!(c.s3_endpoints, ["http://minio:9000"]);
        assert_eq!(c.reindex_remote_whitelist, ["es:9200", "*.example.org:9200"]);
        assert_eq!(c.inference_hosts, ["ollama:11434"]);
        for (given, why) in [
            ("--masters=", "names no node"),
            ("--masters= , ", "names no node"),
            ("--inference-hosts=", "is given but empty"),
            ("--inference-hosts=,", "is given but empty"),
            ("--kv-shards=0", "from 1 to 1024"),
            ("--kv-shards=5000", "from 1 to 1024"),
        ] {
            match Config::from_args(&args(&["--kv-addr=x:1", given])) {
                Err(Error::Config(m)) => assert!(m.contains(why), "{given}: {m}"),
                _ => panic!("{given} is taken"),
            }
        }
        for bad in ["dta", "metadata", "", "master,,data"] {
            assert!(check_roles(bad).is_err(), "{bad}");
        }
        assert!(check_roles("master, data").is_ok());
        assert!(has_role("master, data", "data") && !has_role("metadata", "data"));
        let hosts = |a: &[&str]| Config::from_args(&args(a)).unwrap().inference_hosts;
        assert_eq!(hosts(&[]), [OPENAI]);
        assert!(hosts(&["--inference-hosts=none"]).is_empty());
        assert_eq!(c.reindex_ssl_ca.as_deref(), Some(std::path::Path::new("/etc/ca.pem")));
        assert_eq!(c.path_conf.as_deref(), Some(std::path::Path::new("/etc/ryntar")));
        assert_eq!(c.geoip_dir.as_deref(), Some(std::path::Path::new("/var/geoip")));
        assert!(matches!(
            Config::from_args(&args(&["--masters", "a=h:1"])),
            Err(Error::Config(m)) if m.starts_with("cluster mode requires")
        ));
        assert!(Config::from_args(&args(&["--memory-limit=1MB"])).is_err());
        for (value, on) in [("yes", true), ("on", true), ("false", false), ("0", false)] {
            let c = Config::from_args(&args(&["--mcp", value, "--kv-addr=x:1", "--kv-persist", value])).unwrap();
            assert_eq!((c.mcp.is_some(), c.kv.unwrap().persist), (on, on), "{value}");
        }
        assert_eq!(
            Config::from_args(&args(&["--trace-sample=0.1"])).unwrap().trace_sample,
            0.1
        );
        for (wrong, says) in [
            (&["--trace-sample=10%"][..], "a share from 0 to 1"),
            (&["--trace-sample", "0,1"], "a share from 0 to 1"),
            (&["--mcp", "maybe"], "true or false"),
            (&["--kv-addr=x:1", "--kv-persist=never"], "true or false"),
            (&["--http-idle-timeout-s=bad"][..], "expected an integer"),
            (&["--http-max-inflight=0"][..], "from 1"),
            (&["--http-body-timeout-s=0"][..], "from 1"),
            (&["--http-idle-timeout-s=99999999999"][..], "from 1"),
            (&["--http-max-body", "10 apples"], "expected a size"),
            (&["--memory-limt", "4GB"], "unknown option --memory-limt"),
            (&["--auth-fle=/x"], "unknown option --auth-fle"),
            (&["0.0.0.0:9200"], "unexpected argument"),
            (&["--node-name"], "requires a value"),
            (&["--data-dir", "--auth-file=x"], "requires a value"),
        ] {
            assert!(
                matches!(Config::from_args(&args(wrong)), Err(Error::Config(m)) if m.contains(says)),
                "{wrong:?}"
            );
        }
        assert!(Config::from_args(&args(&["--mcp", "--node-name", "a"]))
            .unwrap()
            .mcp
            .is_some());
        assert!(help().contains("--memory-limit ") && help().contains("--kv-addr "));
        let tls = Config::from_args(&args(&["--tls-cert=/c.pem", "--tls-key", "/k.pem", "--tls-ca=/ca.pem"]))
            .unwrap()
            .tls;
        assert_eq!(
            tls,
            Some(TlsConfig {
                cert: "/c.pem".into(),
                key: "/k.pem".into(),
                client_ca: None,
                ca: Some("/ca.pem".into()),
            })
        );
        for half in ["--tls-cert=/c.pem", "--tls-key=/k.pem", "--tls-client-ca=/a.pem"] {
            assert!(Config::from_args(&args(&[half])).is_err());
        }
    }

    /// A flag the server does not know stops it, and a variable it does not know does nothing.
    #[test]
    fn the_chart_and_the_images_set_what_the_server_knows() {
        let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../../deploy/");
        let mut seen = 0;
        for file in [
            "helm/ryntar/templates/_helpers.tpl",
            "helm/ryntar/templates/master.yaml",
            "helm/ryntar/templates/data.yaml",
            "helm/ryntar/values.yaml",
            "docker/Dockerfile.alpine",
            "docker/Dockerfile",
        ] {
            let text = std::fs::read_to_string(format!("{root}{file}")).unwrap();
            let word = |s: &str, more: char| -> String {
                let of = |c: &char| c.is_ascii_alphanumeric() || *c == more;
                s.chars().take_while(of).collect()
            };
            for (i, _) in text.match_indices("\"--") {
                let name = word(&text[i + 3..], '-');
                let known = FLAGS.iter().any(|f| f.0 == name) || is_common(&name.replace('-', "_"));
                // (the entry point of the image: `tini --`)
                assert!(known || name.is_empty(), "{file}: --{name}");
                seen += 1;
            }
            for (i, _) in text.match_indices("RYNTAR_") {
                let name = word(&text[i..], '_');
                // (read by the build: see build.rs)
                let of_build = name == "RYNTAR_REQUIRE_REFUSAL";
                assert!(of_build || !is_unknown_variable(&name), "{file}: {name}");
                seen += 1;
            }
        }
        assert!(seen > 50, "{seen}");
    }
}
