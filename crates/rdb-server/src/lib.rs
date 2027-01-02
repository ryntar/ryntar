//! ryntar as a library: the server behind the `ryntar-server` binary (an HTTP server compatible with a subset of
//! the Elasticsearch REST API, on top of the ryntar core), started inside another program, with HTTP routes of
//! that program next to the Elasticsearch ones.
//!
//! ```no_run
//! use rdb_server::{Config, Response, Server};
//!
//! let server = Server::builder(Config {
//!     data_dir: "./data".into(),
//!     memory_limit: Some(1 << 30),
//!     ..Config::default()
//! })
//! .route("GET", "/shop/products/{id}", |req| {
//!     // runs in this process, with the permissions of the client that called the route
//!     let id = req.path_param("id").unwrap_or_default();
//!     req.database().request("GET", &format!("/products/_doc/{}", rdb_server::encode_segment(id)), "")
//! })
//! .start()?;
//! println!("listening on {}", server.addr());
//! // ... until the program wants to end:
//! server.shutdown()?;
//! # Ok::<(), rdb_server::Error>(())
//! ```
//!
//! # Routes
//!
//! [`Builder::route`] registers a method and a path pattern; see there for the patterns and for what is refused:
//! a route never takes a request away from the Elasticsearch API. A handler is an ordinary blocking function,
//! run on the thread of the client's connection, as the handlers of the Elasticsearch API are. Its requests pass
//! the same body size limit, admission queue, authentication, request metrics, tracing and slow log. A panic in a
//! handler is answered with status 500 (unless the program is built with `panic = "abort"`).
//!
//! # One server per process
//!
//! The caches, the credentials and several limits are process-wide, so one server runs in a process at a time:
//! starting a second one fails with [`Error::AlreadyRunning`], whatever its data directory. After
//! [`Server::shutdown`] another one may be started, except after a server in cluster mode.
//!
//! # What the library leaves to the program
//!
//! It installs no global allocator, no signal handlers and no panic hook, and does not change the limit of open
//! files; the `ryntar-server` binary does these in its `main.rs`. In a small container it also turns transparent huge
//! pages off and gives [`Config::release_memory`], without which memory the program's allocator keeps after it was
//! freed counts as used. So that a request which takes more memory than there is ends with an error, and not the whole
//! program, two things are needed: the global allocator is an [`Allocator`] around the one of your choice, and the
//! program is built with `RUSTC_BOOTSTRAP=rdb_alloc` in the environment (`[env]` of its `.cargo/config.toml`), which
//! lets one small crate, `rdb-alloc`, use an interface that is not stable yet. Without them the log warns at the start.
//!
//! Two dependencies are built from sources of this repository with repairs of their own: the interpreter of kv scripts
//! (among them those of CVE-2025-49844, CVE-2025-46817 and CVE-2025-46819, and the end of a script inside a function of
//! C) and that of `mustache` and JavaScript. Cargo takes such replacements from the workspace that is built only, so the
//! program needs these lines in its own `Cargo.toml`, with the paths to a checkout of this repository; without them the
//! unrepaired versions of crates.io are used, and nothing tells:
//!
//! ```toml
//! [patch.crates-io]
//! rquickjs-sys = { path = "ryntar/vendor/rquickjs-sys" }
//! lua-src = { path = "ryntar/vendor/lua-src" }
//! ```
//!
//! The library writes its log to stderr (level `info`);
//! [`init_logging`] changes the level and format and is never called by the library. Its threads for vector graph
//! builds, segment builds, the slow log and trace export, once started, stay for the life of the process, and
//! it uses rayon's global thread pool. Some rarely used settings are read from the environment only
//! (`RYNTAR_DESTRUCTIVE_REQUIRES_NAME`, `RYNTAR_BACKGROUND_MERGE`, `RYNTAR_BUILD_THREADS`, `RYNTAR_BUILD_SLOTS`,
//! `RYNTAR_STORE_FSYNC`, and the credentials of object stores).
// Complex server types (tuples of buckets and passages) read more easily in place than through aliases.
#![allow(clippy::type_complexity)]

mod absent;
mod admin;
#[cfg(test)]
mod agg_shape_tests;
#[cfg(test)]
mod agg_tests;
mod aggmath;
mod aggmetric;
mod aggs;
mod analysis;
mod analysis_files;
#[cfg(test)]
mod anatests;
mod api;
mod apikeys;
mod appprivs;
#[cfg(test)]
mod async_tests;
mod asyncs;
mod attachment;
#[cfg(test)]
mod audit17_tests;
mod auth;
mod bodyin;
mod brstem;
mod btree;
mod bulkline;
mod byquery;
mod cat;
mod charfilter;
mod chunking;
mod cjkfilters;
#[cfg(test)]
mod client_tests;
mod cluster;
mod col;
mod cron;
mod dashboard;
mod datastream;
mod datefmt;
mod datemath;
mod decfmt;
mod dictseg;
mod diskuse;
mod dissect;
mod dmname;
mod docapi;
mod doccount;
mod docpos;
mod downsample;
#[cfg(test)]
mod downsample_tests;
mod dschange;
mod dslife;
#[cfg(test)]
mod edge_tests;
mod embed;
mod endmatch;
mod enrich;
mod eql;
mod error;
mod esql;
#[cfg(test)]
mod esql_tests;
mod exec;
mod expandrep;
mod fielddata;
mod fieldnames;
#[cfg(test)]
mod fieldnames_tests;
mod fieldscript;
#[cfg(test)]
mod fieldscript_tests;
mod folding;
mod geo;
mod geototals;
mod gix;
mod graphquery;
mod greekstem;
mod grok;
mod health;
mod highlight;
mod hitfields;
mod hll;
mod hll_tables;
mod hnsw;
#[cfg(test)]
mod hostile_tests;
mod htmlstrip;
mod http;
mod idtable;
mod ilm;
mod ilmrun;
mod index;
mod inference;
mod ingest;
mod ingestcheck;
mod intervals;
mod ip;
mod iploc;
mod ixopts;
mod ixsettings;
mod jmap;
mod join;
mod joinagg;
mod journal;
#[cfg(test)]
mod journal_tests;
mod jsheap;
mod jsonin;
mod keptsource;
#[cfg(test)]
mod keptsource_tests;
mod kql;
mod kstem;
mod kuromoji;
mod kvglue;
mod langstem;
#[cfg(test)]
mod language_tests;
mod lattice;
mod layout;
mod longest;
#[cfg(test)]
mod low_agg_tests;
#[cfg(test)]
mod low_api_tests;
#[cfg(test)]
mod low_index_tests;
#[cfg(test)]
mod low_search_tests;
mod mapcheck;
#[cfg(test)]
mod mapeffect_tests;
mod mapping;
#[cfg(test)]
mod mapscores_tests;
#[cfg(test)]
mod mapshape_tests;
mod mapvalues;
#[cfg(test)]
mod mapvalues_tests;
mod marks;
mod masks;
mod mcp;
#[cfg(test)]
mod medium_tests;
mod memgov;
mod merge_policy;
mod methods;
mod mlt;
mod mmdb;
mod multiterm;
mod multival;
mod mustache;
mod mvt;
mod nested;
#[cfg(test)]
mod new_functions_tests;
mod nori;
mod objstore;
mod obs;
mod openclose;
#[cfg(test)]
mod openclose_tests;
#[cfg(test)]
mod operate_tests;
#[cfg(test)]
mod oracle;
mod painless;
mod params;
mod patterns;
mod percolate;
mod phrase;
mod phrasematch;
mod pipeline;
mod pools;
mod present;
mod pretty;
mod profiles;
mod qmem;
mod qrules;
mod qsyntax;
mod query;
mod querystring;
mod raft;
mod ranges;
mod rank_eval;
#[cfg(test)]
mod rank_tests;
mod redact;
#[cfg(test)]
mod regress;
mod remote;
#[cfg(test)]
mod remote_tests;
mod reroute;
mod resize;
#[cfg(test)]
mod resize_tests;
mod retrievers;
mod rewrite;
mod rights;
mod rolemap;
mod routes;
mod rowscript;
mod runtime;
mod s3;
mod scope;
mod scorefn;
mod scoreform;
mod script;
mod scriptdoc;
mod search;
mod searchapp;
mod secquery;
#[cfg(test)]
mod security_tests;
mod segparts;
mod semantic;
#[cfg(test)]
mod semantic_tests;
mod service;
mod settings;
#[cfg(test)]
mod shape_tests;
mod simpledate;
mod slm;
#[cfg(test)]
mod slm_tests;
mod slmrun;
mod sloppy;
mod smartcn;
mod snaprepo;
mod snaprestore;
mod snapshot;
#[cfg(test)]
mod snaptests;
mod snowball;
mod sortform;
mod spans;
mod sparse;
mod sql;
#[cfg(test)]
mod sql_page_tests;
mod stem;
mod suggest;
mod synonyms;
mod synsets;
mod tasks;
mod templates;
mod text;
mod textfmt;
mod thai;
mod tls;
mod tokengraph;
mod transform;
mod tseries;
mod typedkeys;
mod tz;
mod uagent;
mod uax29;
mod uax29_tables;
mod updates;
mod usage;
mod util;
mod util_fmt;
mod vectors;
mod version;
mod vix;
mod vixpart;
mod voting;

pub use attachment::{main as read_file, COMMAND as READ_FILE};
pub use auth::{Credential, Role};
pub use embed::{Builder, Server, StopHandle};
pub use http::Limits as HttpLimits;
pub use memgov::{allocated, Allocator};
#[doc(hidden)]
pub use memgov::{pretend, watch_unstoppable, UNSTOPPABLE};
pub use routes::{encode_segment, Database, Request, Response};
pub use settings::{help, init_logging, ClusterConfig, Config, Error, KvConfig, McpConfig, TlsConfig};

/// The Elasticsearch version the server pretends to be (the test bench reference).
pub(crate) const ES_VERSION: &str = "9.5.7";
/// Internal index version identifier (index.version.created).
pub(crate) const VERSION_ID: &str = "9111002";
/// What the description of a snapshot calls that version (nothing reads it back).
pub(crate) const SNAPSHOT_VERSION: &str = "9.5.6-9.5.7";
#[cfg(test)]
mod served_tests;
#[cfg(test)]
mod synsets_tests;
#[cfg(test)]
mod zero_tests;
