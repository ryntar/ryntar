//! Parameters that mean the same wherever they are taken. They are read here once, before a request is given to its API:
//! a value that is none fails the request, as in Elasticsearch, and is not taken for the one that is there without it.
use std::time::Duration;

use crate::error::{EsError, EsResult};
use crate::http::Request;
use crate::snapshot::boolean;

/// `true` (also without a value) or `false`.
const FLAGS: &[&str] = &[
    "_source_exclude_vectors",
    "active_only",
    "allow_leading_wildcard",
    "allow_no_match",
    "allow_partial_search_results",
    "analyze_wildcard",
    "ccs_minimize_roundtrips",
    "create",
    "defer_validation",
    "delete_dest_index",
    "detailed",
    "dry_run",
    "exclude_generated",
    "flat_settings",
    "force",
    "help",
    "human",
    "include_defaults",
    "include_unmapped",
    "lenient",
    "local",
    "only_errors",
    "only_managed",
    "owner",
    "preserve_existing",
    "realtime",
    "reopen",
    "request_cache",
    "require_alias",
    "require_data_stream",
    "seq_no_primary_term",
    "track_scores",
    "v",
    "verbose",
    "wait_for_checkpoint",
    "wait_for_completion",
    "with_limited_by",
    "with_profile_uid",
];

/// Looks at the parameters of a request of a client.
pub(crate) fn check(req: &Request, parts: &[&str]) -> EsResult<()> {
    // (these have parameters of their own)
    if req.query.is_empty()
        || matches!(
            parts.first(),
            Some(&("_internal" | "_dashboard" | "_kv" | "_prometheus"))
        )
    {
        return Ok(());
    }
    // (what `_security` keeps are documents, too: its changes take the same)
    let writes = !matches!(req.method.as_str(), "GET" | "HEAD")
        && matches!(
            parts,
            ["_bulk" | "_security", ..] | [_, "_bulk" | "_doc" | "_create" | "_update", ..]
        );
    for (k, v) in &req.query {
        match k.as_str() {
            "refresh" if writes => {
                refresh(Some(v))?;
            }
            "refresh" => {
                boolean(v)?;
            }
            // (of a document it is a number)
            "version" | "explain" if matches!(parts, [.., "_search"]) => {
                boolean(v)?;
            }
            "timeout" | "master_timeout" => {
                crate::util::time_value(k, v)?;
            }
            "wait_for_active_shards" if v != "index-setting" => {
                Copies::read(v)?;
            }
            k if FLAGS.contains(&k) => {
                boolean(v)?;
            }
            _ => {}
        }
    }
    Ok(())
}

/// The parameters that every API has: they are about the form of its answer.
pub(crate) const COMMON: [&str; 5] = ["pretty", "human", "error_trace", "filter_path", "format"];

/// Refuses a request with a parameter that is not one of its API.
pub(crate) fn only(req: &Request, known: impl Fn(&str) -> bool) -> EsResult<()> {
    let mut bad: Vec<&str> = req.query.iter().map(|q| q.0.as_str()).filter(|k| !known(k)).collect();
    bad.sort_unstable();
    bad.dedup();
    if bad.is_empty() {
        return Ok(());
    }
    let s = if bad.len() > 1 { "s" } else { "" };
    let named: Vec<String> = bad.iter().map(|b| format!("[{b}]")).collect();
    Err(EsError::illegal(format!(
        "request [{}] contains unrecognized parameter{s}: {}",
        req.path,
        named.join(", ")
    )))
}

/// Whether a write with this `refresh` is found by the next search.
pub(crate) fn refresh(given: Option<&str>) -> EsResult<bool> {
    match given {
        Some("" | "true" | "wait_for") => Ok(true),
        None | Some("false") => Ok(false),
        Some(other) => Err(EsError::illegal(format!("Unknown value for refresh: [{other}]."))),
    }
}

/// How long a request may wait; `most` stands for no limit.
pub(crate) fn timeout(req: &Request, default: Duration, most: Duration) -> EsResult<Duration> {
    match req.param("timeout") {
        None => Ok(default),
        Some(t) => Ok(crate::util::time_value("timeout", t)?.unwrap_or(most).min(most)),
    }
}

/// The copies of a shard that `wait_for_active_shards` asks for.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Copies {
    All,
    These(u32),
}

impl Copies {
    fn read(text: &str) -> EsResult<Copies> {
        if text == "all" {
            return Ok(Copies::All);
        }
        match text.parse::<i32>() {
            Ok(n) if n < 0 => Err(EsError::illegal("shard count cannot be a negative value")),
            Ok(n) => Ok(Copies::These(n as u32)),
            Err(_) => Err(EsError::illegal(format!("cannot parse ActiveShardCount[{text}]"))),
        }
    }

    /// One, if the request does not say.
    pub fn of(req: &Request) -> EsResult<Copies> {
        let given = req.param("wait_for_active_shards").filter(|v| *v != "index-setting");
        given.map_or(Ok(Copies::These(1)), Copies::read)
    }

    /// How many that is of a shard with `replicas`.
    pub fn needed(self, replicas: u32) -> u32 {
        match self {
            Copies::All => replicas.saturating_add(1),
            Copies::These(n) => n,
        }
    }

    /// The same for an index that is made or opened, which cannot wait for more copies than it has.
    pub fn of_new(self, replicas: u32) -> EsResult<u32> {
        let needed = self.needed(replicas);
        if needed > replicas.saturating_add(1) {
            return Err(EsError::illegal(format!(
                "invalid wait_for_active_shards[{needed}]: cannot be greater than number of shard copies [{}]",
                replicas.saturating_add(1)
            )));
        }
        Ok(needed)
    }
}

/// How long a write waits for the copies it asks for when it does not say.
pub(crate) const COPIES_TIME: Duration = Duration::from_secs(60);

/// A write that waits for more copies of a shard than there are.
pub(crate) fn too_few_copies(index: &str, shard: u32, have: u32, needed: u32, req: &Request) -> EsError {
    EsError::new(
        503,
        "unavailable_shards_exception",
        format!(
            "[{index}][{shard}] Not enough active copies to meet shard count of [{needed}] (have {have}, needed \
             {needed}). Timeout: [{}]",
            req.param("timeout").unwrap_or("1m")
        ),
    )
}

/// The shards that `preference=_shards:0,2` leaves.
pub(crate) fn shards_of_preference(req: &Request) -> EsResult<Option<Vec<u32>>> {
    let Some(given) = req.param("preference") else {
        return Ok(None);
    };
    let Some(list) = given.strip_prefix("_shards:") else {
        let known = ["_local", "_only_local", "_prefer_nodes:", "_only_nodes:"];
        // (any other text says that the same copies are to answer: there is but one here, or the cluster chooses)
        if given.starts_with('_') && !known.iter().any(|k| given.starts_with(k)) {
            return Err(EsError::illegal(format!("no Preference for [{given}]")));
        }
        return Ok(None);
    };
    let list = list.split('|').next().unwrap_or("");
    let number = |n: &str| {
        let wrong = || EsError::new(400, "number_format_exception", format!("For input string: \"{n}\""));
        n.trim().parse().map_err(|_| wrong())
    };
    let all = list.split(',').filter(|n| !n.is_empty()).map(number);
    all.collect::<EsResult<_>>().map(Some)
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_refresh_may_be_waited_for_where_documents_are_written() {
        let of = |method: &str, path: &str, refresh: &str| {
            let req = crate::http::Request {
                method: method.into(),
                path: path.into(),
                query: vec![("refresh".into(), refresh.into())],
                headers: vec![],
                body: vec![],
            };
            let parts: Vec<&str> = path.split('/').skip(1).collect();
            super::check(&req, &parts).is_ok()
        };
        for (method, path) in [
            ("POST", "/_bulk"),
            ("PUT", "/x/_doc/1"),
            ("POST", "/_security/api_key"),
            ("PUT", "/_security/role/r"),
            ("DELETE", "/_security/user/u"),
            ("POST", "/_security/profile/p/_data"),
            ("PUT", "/_security/privilege"),
        ] {
            assert!(of(method, path, "wait_for") && of(method, path, ""), "{path}");
            assert!(!of(method, path, "later"), "{path}");
        }
        for (method, path) in [
            ("POST", "/x/_update_by_query"),
            ("POST", "/_reindex"),
            ("GET", "/x/_doc/1"),
        ] {
            assert!(of(method, path, "true") && !of(method, path, "wait_for"), "{path}");
        }
    }

    #[test]
    fn times_are_read_as_elasticsearch_reads_them() {
        let of = |t: &str| crate::util::time_value("timeout", t).map_err(|e| e.reason);
        for (text, ms) in [
            ("5S", 5000),
            (" 5 s ", 5000),
            ("2m", 120_000),
            ("0", 0),
            ("00", 0),
            ("1D", 86_400_000),
        ] {
            assert_eq!(of(text).unwrap().unwrap().as_millis(), ms, "{text}");
        }
        assert_eq!((of("-1"), of("-1s")), (Ok(None), Ok(None)));
        assert!(of("9999999999999d").is_ok());
        for (text, why) in [
            ("5", "unit is missing"),
            ("", "unit is missing"),
            ("5M", "unit is missing"),
            ("5sec", "unit is missing"),
            ("xs", "failed to parse [xs]"),
            ("1.5s", "fractional"),
            ("-5s", "negative"),
        ] {
            let e = of(text).unwrap_err();
            assert!(e.contains(why), "{text}: {e}");
        }
    }
}
