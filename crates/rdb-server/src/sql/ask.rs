//! What a request to `_sql` asks for.

use std::time::Duration;

use serde_json::Value as J;

use super::NAME;
use crate::error::{EsError, EsResult};

/// The body of a request.
pub(super) struct Ask {
    pub query: String,
    /// the rows of a page
    pub fetch: usize,
    /// the first of several values is the value of a field
    pub lenient: bool,
    pub filter: Option<J>,
    /// how long the next page can be asked for
    pub keep_page: String,
    pub translate: bool,
    pub cursor: Option<String>,
    pub columnar: bool,
    pub client: Client,
    pub request_timeout: Option<Duration>,
    /// of a request that is answered before its rows are there: the time the client waits
    pub wait: Option<Duration>,
    pub keep: Duration,
    pub keep_done: bool,
}

/// The program that asks (`mode`).
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Client {
    Plain,
    /// wants to know how wide the columns are
    Driver,
    Cli,
}

/// A validation error of a whole request.
pub(super) fn invalid(why: &str) -> EsError {
    EsError::new(
        400,
        "action_request_validation_exception",
        format!("Validation Failed: 1: {why};"),
    )
}

/// The text of an option.
fn word<'a>(name: &str, key: &str, v: &'a J) -> EsResult<&'a str> {
    v.as_str()
        .ok_or_else(|| crate::query::no_such_kind(name, key, v, "a text"))
}

fn flag(key: &str, v: &J) -> EsResult<bool> {
    match v {
        J::Bool(b) => Ok(*b),
        J::String(s) => crate::snapshot::boolean(s).map_err(|e| crate::query::bad_option(NAME, key, e)),
        v => Err(crate::query::no_such_kind(NAME, key, v, "of boolean type")),
    }
}

/// A time; none: `-1`.
fn time(key: &str, v: &J) -> EsResult<Option<Duration>> {
    crate::ixsettings::time(key, word(NAME, key, v)?).map_err(|e| crate::query::bad_option(NAME, key, e))
}

/// The same where any value is read as a text.
fn time_of_any(key: &str, v: &J) -> EsResult<Option<Duration>> {
    let text = match v {
        J::String(s) => s.clone(),
        J::Number(_) | J::Bool(_) => v.to_string(),
        v => {
            let why = format!("Expected text at {{pos}} but found {}", crate::query::token_name(v));
            return Err(crate::query::bad_option(NAME, key, EsError::illegal(why)));
        }
    };
    crate::ixsettings::time(key, &text).map_err(|e| crate::query::bad_option(NAME, key, e))
}

fn fetch_size(v: &J) -> EsResult<usize> {
    const KEY: &str = "fetch_size";
    let bad = |e| crate::query::bad_option(NAME, KEY, e);
    let n = match v {
        J::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        // (a text of digits is a number, too)
        J::String(s) => Some(s.trim().parse().map_err(|_| {
            let why = format!("For input string: \"{}\"", crate::util::shortened(s));
            bad(EsError::new(400, "number_format_exception", why))
        })?),
        v => return Err(crate::query::no_such_kind(NAME, KEY, v, "numeric")),
    };
    match n {
        Some(n) if n <= 0 => Err(bad(EsError::illegal("fetch_size must be more than 0."))),
        Some(n) if n <= i32::MAX as i64 => Ok(n as usize),
        _ => Err(bad(EsError::illegal(format!(
            "Value [{v}] is out of range for an integer"
        )))),
    }
}

/// The three numbers of a version.
fn version(text: &str) -> Option<[u32; 3]> {
    let mut parts = text.split('-').next()?.split('.').map(|n| n.parse().ok());
    let v = [parts.next()??, parts.next()??, parts.next()??];
    parts.next().is_none().then_some(v)
}

/// What only a request that gives rows may say.
const ROWS_ONLY: [&str; 6] = [
    "cursor",
    "columnar",
    "field_multi_value_leniency",
    "wait_for_completion_timeout",
    "keep_on_completion",
    "keep_alive",
];

impl Ask {
    /// Goes on with another statement: everything but what is said here is as it was asked for first.
    pub(super) fn of(query: String, fetch: usize, lenient: bool, filter: Option<J>, keep_page: String) -> Ask {
        Ask {
            query,
            fetch,
            lenient,
            filter,
            keep_page,
            translate: false,
            cursor: None,
            columnar: false,
            client: Client::Plain,
            request_timeout: None,
            wait: None,
            keep: Duration::ZERO,
            keep_done: false,
        }
    }

    pub(super) fn parse(body: &J, translate: bool) -> EsResult<Ask> {
        let Some(obj) = body.as_object() else {
            return Err(match body {
                J::Null => EsError::new(400, "parse_exception", "request body or source parameter is required"),
                _ => EsError::x_content(format!("[1:1] [{NAME}] Expected START_OBJECT but was another token")),
            });
        };
        let mut a = Ask::of(String::new(), 1000, false, None, "45s".into());
        a.translate = translate;
        a.keep = crate::asyncs::DEFAULT_KEEP;
        let (mut mode, mut client_version, mut binary) = (None, None, true);
        for (k, v) in obj {
            let k = k.as_str();
            let unknown = || EsError::x_content(format!("[{{pos}}] [{NAME}] unknown field [{k}]")).at_key(k);
            let unsupported = |what: &str| EsError::unsupported(format!("_sql [{k}]{what}"));
            match k {
                _ if translate && ROWS_ONLY.contains(&k) => return Err(unknown()),
                "query" => a.query = word(NAME, k, v)?.to_string(),
                "cursor" => a.cursor = Some(word(NAME, k, v)?.to_string()).filter(|c| !c.is_empty()),
                "fetch_size" => a.fetch = fetch_size(v)?,
                "columnar" => a.columnar = flag(k, v)?,
                "field_multi_value_leniency" => a.lenient = flag(k, v)?,
                "keep_on_completion" => a.keep_done = flag(k, v)?,
                "index_include_frozen" | "index_using_frozen" | "allow_partial_search_results" => {
                    if flag(k, v)? {
                        return Err(unsupported(""));
                    }
                }
                "binary_format" => binary = flag(k, v)?,
                "client_id" => {
                    word(NAME, k, v)?;
                }
                "mode" => {
                    let text = word(NAME, k, v)?.to_ascii_uppercase();
                    mode = match text.as_str() {
                        "PLAIN" => None,
                        "JDBC" | "ODBC" | "CLI" => Some(text.to_ascii_lowercase()),
                        _ => {
                            let why = format!("No enum constant org.elasticsearch.xpack.sql.proto.Mode.{text}");
                            return Err(crate::query::bad_option(NAME, k, EsError::illegal(why)));
                        }
                    }
                }
                "version" => {
                    let text = word(NAME, k, v)?;
                    let v = version(text).ok_or_else(|| {
                        let why = format!("Invalid version format [{text}]");
                        crate::query::bad_option(NAME, k, EsError::illegal(why))
                    })?;
                    client_version = Some((text, v));
                }
                "filter" => match v {
                    J::Object(_) => a.filter = Some(v.clone()),
                    v => return Err(crate::query::no_such_kind(NAME, k, v, "an object")),
                },
                "time_zone" => {
                    let zone = word(NAME, k, v)?;
                    if !matches!(zone, "Z" | "UTC") {
                        crate::datemath::DateOpts::new(None, Some(zone)).map_err(|_| {
                            let why = format!("Unknown time-zone ID: {zone}");
                            let e = EsError::new(400, "zone_rules_exception", why);
                            crate::query::bad_option(NAME, k, e)
                        })?;
                        return Err(unsupported(" other than UTC"));
                    }
                }
                "request_timeout" => a.request_timeout = Some(time(k, v)?.unwrap_or(Duration::MAX)),
                "page_timeout" => {
                    // (a time of nothing is enough for no client)
                    let t = time(k, v)?.unwrap_or_default().max(Duration::from_secs(1));
                    a.keep_page = format!("{}ms", t.as_millis());
                }
                // (`-1`: the client waits for all of it)
                "wait_for_completion_timeout" => a.wait = time_of_any(k, v)?,
                "keep_alive" => {
                    let t = time_of_any(k, v)?;
                    a.keep = t.filter(|t| *t >= Duration::from_secs(60)).ok_or_else(|| {
                        let text = v.as_str().unwrap_or_default().trim();
                        let text = if text == "0" { "0s" } else { text };
                        let why = format!("[keep_alive] must be greater than 1m, got: {text}");
                        crate::query::bad_option(NAME, k, EsError::illegal(why))
                    })?;
                }
                "params" if v.as_array().is_some_and(Vec::is_empty) => {}
                "params" | "runtime_mappings" | "catalog" | "project_routing" => return Err(unsupported("")),
                _ => return Err(unknown()),
            }
        }
        if let Some(mode) = &mode {
            a.client = if mode == "cli" { Client::Cli } else { Client::Driver };
            let Some((text, v)) = client_version else {
                return Err(invalid(&format!("[version] is required for the [{mode}] client")));
            };
            if v < [7, 7, 0] {
                return Err(invalid(&format!(
                    "The [{text}] version of the [{mode}] client is not compatible with Elasticsearch server \
                     compatibility version [8.16.0]"
                )));
            }
        }
        if a.query.is_empty() && a.cursor.is_none() {
            return Err(invalid(match translate {
                true => "query is required",
                false => "one of [query] or [cursor] is required",
            }));
        }
        if mode.is_some() && binary && !translate {
            return Err(EsError::unsupported(
                "the binary answers of _sql that clients with a [mode] get, unless [binary_format] is false",
            ));
        }
        Ok(a)
    }
}

/// The cursor of a request to `_sql/close`.
pub(super) fn cursor_to_close(body: &J) -> EsResult<&str> {
    const NAME: &str = "indices:data/read/sql/close_cursor";
    let Some(obj) = body.as_object() else {
        return Err(EsError::new(400, "parse_exception", "request body is required"));
    };
    let mut cursor = None;
    for (k, v) in obj {
        match k.as_str() {
            "cursor" => cursor = Some(word(NAME, k, v)?),
            "mode" | "client_id" | "version" => {
                word(NAME, k, v)?;
            }
            "binary_format" => {}
            _ => return Err(EsError::x_content(format!("[{{pos}}] [{NAME}] unknown field [{k}]")).at_key(k)),
        }
    }
    cursor.ok_or_else(|| EsError::illegal("Required [cursor]"))
}
