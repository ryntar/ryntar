//! Grok: named patterns that expand to regular expressions, with `%{NAME:field:type}` captures.
//!
//! The library is the legacy (non-ECS) one Elasticsearch uses by default, written for the `regex` crate:
//! look-arounds are dropped and atomic groups become plain groups, which only matters for rare inputs.
//! A pattern that is not in the library is an error, as in Elasticsearch.

use rdb_common::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::collections::HashMap;

use crate::error::{EsError, EsResult};
use serde_json::{json, Value as J};

const LIBRARY: &[(&str, &str)] = &[
    ("USERNAME", r"[a-zA-Z0-9._-]+"),
    ("USER", r"%{USERNAME}"),
    (
        "EMAILLOCALPART",
        r"[a-zA-Z0-9!#$%&'*+\-/=?^_`{|}~]{1,64}(?:\.[a-zA-Z0-9!#$%&'*+\-/=?^_`{|}~]{1,62}){0,63}",
    ),
    ("EMAILADDRESS", r"%{EMAILLOCALPART}@%{HOSTNAME}"),
    ("INT", r"(?:[+-]?(?:[0-9]+))"),
    ("BASE10NUM", r"(?:[+-]?(?:(?:[0-9]+(?:\.[0-9]+)?)|(?:\.[0-9]+)))"),
    ("NUMBER", r"(?:%{BASE10NUM})"),
    ("BASE16NUM", r"(?:[+-]?(?:0x)?(?:[0-9A-Fa-f]+))"),
    ("POSINT", r"\b(?:[1-9][0-9]*)\b"),
    ("NONNEGINT", r"\b(?:[0-9]+)\b"),
    ("WORD", r"\b\w+\b"),
    ("NOTSPACE", r"\S+"),
    ("SPACE", r"\s*"),
    ("DATA", r".*?"),
    ("GREEDYDATA", r".*"),
    (
        "QUOTEDSTRING",
        r#"(?:"(?:\\.|[^\\"]+)+"|""|(?:'(?:\\.|[^\\']+)+')|''|(?:`(?:\\.|[^\\`]+)+`)|``)"#,
    ),
    ("QS", r"%{QUOTEDSTRING}"),
    ("UUID", r"[A-Fa-f0-9]{8}-(?:[A-Fa-f0-9]{4}-){3}[A-Fa-f0-9]{12}"),
    (
        "URN",
        r"urn:[0-9A-Za-z][0-9A-Za-z-]{0,31}:(?:%[0-9a-fA-F]{2}|[0-9A-Za-z()+,.:=@;$_!*'/?#-])+",
    ),
    ("MAC", r"(?:%{CISCOMAC}|%{WINDOWSMAC}|%{COMMONMAC})"),
    ("CISCOMAC", r"(?:(?:[A-Fa-f0-9]{4}\.){2}[A-Fa-f0-9]{4})"),
    ("WINDOWSMAC", r"(?:(?:[A-Fa-f0-9]{2}-){5}[A-Fa-f0-9]{2})"),
    ("COMMONMAC", r"(?:(?:[A-Fa-f0-9]{2}:){5}[A-Fa-f0-9]{2})"),
    (
        "IPV6",
        r"(?:(?:[0-9A-Fa-f]{1,4}:){7}[0-9A-Fa-f]{1,4}|(?:[0-9A-Fa-f]{1,4}:){6}%{IPV4}|:(?::[0-9A-Fa-f]{1,4}){0,5}:%{IPV4}|:(?::[0-9A-Fa-f]{1,4}){1,7}|[0-9A-Fa-f]{1,4}:(?::[0-9A-Fa-f]{1,4}){0,4}:%{IPV4}|[0-9A-Fa-f]{1,4}:(?::[0-9A-Fa-f]{1,4}){1,6}|(?:[0-9A-Fa-f]{1,4}:){1,2}(?::[0-9A-Fa-f]{1,4}){0,3}:%{IPV4}|(?:[0-9A-Fa-f]{1,4}:){1,2}(?::[0-9A-Fa-f]{1,4}){1,5}|(?:[0-9A-Fa-f]{1,4}:){1,3}(?::[0-9A-Fa-f]{1,4}){0,2}:%{IPV4}|(?:[0-9A-Fa-f]{1,4}:){1,3}(?::[0-9A-Fa-f]{1,4}){1,4}|(?:[0-9A-Fa-f]{1,4}:){1,4}(?::[0-9A-Fa-f]{1,4}){0,1}:%{IPV4}|(?:[0-9A-Fa-f]{1,4}:){1,4}(?::[0-9A-Fa-f]{1,4}){1,3}|(?:[0-9A-Fa-f]{1,4}:){1,5}:%{IPV4}|(?:[0-9A-Fa-f]{1,4}:){1,5}(?::[0-9A-Fa-f]{1,4}){1,2}|(?:[0-9A-Fa-f]{1,4}:){1,6}:[0-9A-Fa-f]{1,4}|(?:[0-9A-Fa-f]{1,4}:){1,7}:|::)(?:%.+)?",
    ),
    (
        "IPV4",
        r"(?:(?:25[0-5]|2[0-4][0-9]|[0-1]?[0-9]{1,2})[.](?:25[0-5]|2[0-4][0-9]|[0-1]?[0-9]{1,2})[.](?:25[0-5]|2[0-4][0-9]|[0-1]?[0-9]{1,2})[.](?:25[0-5]|2[0-4][0-9]|[0-1]?[0-9]{1,2}))",
    ),
    ("IP", r"(?:%{IPV6}|%{IPV4})"),
    (
        "HOSTNAME",
        r"\b(?:[0-9A-Za-z][0-9A-Za-z-]{0,62})(?:\.(?:[0-9A-Za-z][0-9A-Za-z-]{0,62}))*(?:\.?|\b)",
    ),
    ("IPORHOST", r"(?:%{IP}|%{HOSTNAME})"),
    ("HOSTPORT", r"%{IPORHOST}:%{POSINT}"),
    ("PATH", r"(?:%{UNIXPATH}|%{WINPATH})"),
    ("UNIXPATH", r"(?:/[[:alnum:]_%!$@:.,+~-]*)+"),
    ("TTY", r"(?:/dev/(?:pts|tty(?:[pq])?)(?:\w+)?/?(?:[0-9]+))"),
    ("WINPATH", r"(?:[A-Za-z]+:|\\)(?:\\[^\\?*]*)+"),
    ("URIPROTO", r"[A-Za-z](?:[A-Za-z0-9+\-.]+)+"),
    ("URIHOST", r"%{IPORHOST}(?::%{POSINT})?"),
    ("URIPATH", r"(?:/[A-Za-z0-9$.+!*'(){},~:;=@#%&_\-]*)+"),
    ("URIQUERY", r"[A-Za-z0-9$.+!*'|(){},~@#%&/=:;_?\-\[\]<>]*"),
    ("URIPARAM", r"\?%{URIQUERY}"),
    ("URIPATHPARAM", r"%{URIPATH}(?:%{URIPARAM})?"),
    (
        "URI",
        r"%{URIPROTO}://(?:%{USER}(?::[^@]*)?@)?(?:%{URIHOST})?(?:%{URIPATHPARAM})?",
    ),
    (
        "MONTH",
        r"\b(?:[Jj]an(?:uary|uar)?|[Ff]eb(?:ruary|ruar)?|[Mm](?:a|ä)?r(?:ch|z)?|[Aa]pr(?:il)?|[Mm]a(?:y|i)?|[Jj]un(?:e|i)?|[Jj]ul(?:y|i)?|[Aa]ug(?:ust)?|[Ss]ep(?:tember)?|[Oo](?:c|k)?t(?:ober)?|[Nn]ov(?:ember)?|[Dd]e(?:c|z)(?:ember)?)\b",
    ),
    ("MONTHNUM", r"(?:0?[1-9]|1[0-2])"),
    ("MONTHNUM2", r"(?:0[1-9]|1[0-2])"),
    ("MONTHDAY", r"(?:(?:0[1-9])|(?:[12][0-9])|(?:3[01])|[1-9])"),
    (
        "DAY",
        r"(?:Mon(?:day)?|Tue(?:sday)?|Wed(?:nesday)?|Thu(?:rsday)?|Fri(?:day)?|Sat(?:urday)?|Sun(?:day)?)",
    ),
    ("YEAR", r"(?:\d\d){1,2}"),
    ("HOUR", r"(?:2[0123]|[01]?[0-9])"),
    ("MINUTE", r"(?:[0-5][0-9])"),
    ("SECOND", r"(?:(?:[0-5]?[0-9]|60)(?:[:.,][0-9]+)?)"),
    ("TIME", r"%{HOUR}:%{MINUTE}(?::%{SECOND})"),
    ("DATE_US", r"%{MONTHNUM}[/-]%{MONTHDAY}[/-]%{YEAR}"),
    ("DATE_EU", r"%{MONTHDAY}[./-]%{MONTHNUM}[./-]%{YEAR}"),
    ("ISO8601_TIMEZONE", r"(?:Z|[+-]%{HOUR}(?::?%{MINUTE}))"),
    ("ISO8601_SECOND", r"%{SECOND}"),
    (
        "TIMESTAMP_ISO8601",
        r"%{YEAR}-%{MONTHNUM}-%{MONTHDAY}[T ]%{HOUR}:?%{MINUTE}(?::?%{SECOND})?%{ISO8601_TIMEZONE}?",
    ),
    ("DATE", r"%{DATE_US}|%{DATE_EU}"),
    ("DATESTAMP", r"%{DATE}[- ]%{TIME}"),
    ("TZ", r"(?:[APMCE][SD]T|UTC)"),
    ("DATESTAMP_RFC822", r"%{DAY} %{MONTH} %{MONTHDAY} %{YEAR} %{TIME} %{TZ}"),
    (
        "DATESTAMP_RFC2822",
        r"%{DAY}, %{MONTHDAY} %{MONTH} %{YEAR} %{TIME} %{ISO8601_TIMEZONE}",
    ),
    ("DATESTAMP_OTHER", r"%{DAY} %{MONTH} %{MONTHDAY} %{TIME} %{TZ} %{YEAR}"),
    (
        "DATESTAMP_EVENTLOG",
        r"%{YEAR}%{MONTHNUM2}%{MONTHDAY}%{HOUR}%{MINUTE}%{SECOND}",
    ),
    ("HTTPDATE", r"%{MONTHDAY}/%{MONTH}/%{YEAR}:%{TIME} %{INT}"),
    ("SYSLOGTIMESTAMP", r"%{MONTH} +%{MONTHDAY} %{TIME}"),
    ("PROG", r"[\x21-\x5a\x5c\x5e-\x7e]+"),
    ("SYSLOGPROG", r"%{PROG:program}(?:\[%{POSINT:pid}\])?"),
    ("SYSLOGHOST", r"%{IPORHOST}"),
    ("SYSLOGFACILITY", r"<%{NONNEGINT:facility}.%{NONNEGINT:priority}>"),
    (
        "LOGLEVEL",
        r"(?:[Aa]lert|ALERT|[Tt]race|TRACE|[Dd]ebug|DEBUG|[Nn]otice|NOTICE|[Ii]nfo?(?:rmation)?|INFO?(?:RMATION)?|[Ww]arn?(?:ing)?|WARN?(?:ING)?|[Ee]rr?(?:or)?|ERR?(?:OR)?|[Cc]rit?(?:ical)?|CRIT?(?:ICAL)?|[Ff]atal|FATAL|[Ss]evere|SEVERE|EMERG(?:ENCY)?|[Ee]merg(?:ency)?)",
    ),
];

/// A capture of a compiled expression: its regex group, the field it sets and the type it converts to.
#[derive(Clone)]
struct Capture {
    group: String,
    field: String,
    typ: Option<String>,
}

pub struct Grok {
    re: crate::util::Groups,
    captures: Vec<Capture>,
}

/// The patterns with the names of fields of the Elastic Common Schema.
const ECS_V1: [(&str, &str); 2] = [
    ("SYSLOGPROG", r"%{PROG:process.name}(?:\[%{POSINT:process.pid:int}\])?"),
    (
        "SYSLOGFACILITY",
        r"<%{NONNEGINT:log.syslog.facility.code:int}.%{NONNEGINT:log.syslog.priority:int}>",
    ),
];

fn library() -> &'static HashMap<&'static str, &'static str> {
    static LIB: OnceLock<HashMap<&'static str, &'static str>> = OnceLock::new();
    LIB.get_or_init(|| LIBRARY.iter().copied().collect())
}

/// Bounds on the expanded regex, so nested pattern definitions cannot grow exponentially.
const MAX_EXPANDED_LEN: usize = 1 << 20;
const MAX_CAPTURES: usize = 1_000;
/// How deep patterns may stand inside one another.
const MAX_DEPTH: usize = 100;

/// The patterns that a processor defines itself.
#[derive(Default)]
pub struct Definitions<'a> {
    all: Option<&'a serde_json::Map<String, J>>,
    /// whether those of [`ECS_V1`] stand for the ones of the library
    ecs: bool,
    /// of them all: they may be megabytes, and every pattern of a processor is looked up with them
    digest: std::cell::OnceCell<Vec<u8>>,
}

#[cfg(test)]
thread_local! {
    /// how often the definitions of a processor were read as a whole
    pub static DIGESTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl<'a> Definitions<'a> {
    pub fn new(all: &'a serde_json::Map<String, J>) -> Self {
        Definitions {
            all: Some(all),
            ..Default::default()
        }
    }
    pub fn of(cfg: &'a J) -> Self {
        Definitions {
            all: cfg["pattern_definitions"].as_object(),
            ecs: cfg["ecs_compatibility"] == "v1",
            ..Default::default()
        }
    }
    fn get(&self, name: &str) -> Option<std::borrow::Cow<'a, str>> {
        let of_ecs = || Some(ECS_V1.iter().filter(|_| self.ecs).find(|e| e.0 == name)?.1.into());
        match self.all.and_then(|a| a.get(name)) {
            Some(J::String(s)) => Some(s.as_str().into()),
            Some(v) => Some(crate::ingest::text(v).into()),
            None => of_ecs(),
        }
    }
    fn digest(&self) -> &[u8] {
        self.digest.get_or_init(|| {
            use sha2::Digest;
            let Some(all) = self.all.filter(|a| !a.is_empty()) else {
                return Vec::new();
            };
            #[cfg(test)]
            DIGESTS.set(DIGESTS.get() + 1);
            let mut h = sha2::Sha256::new();
            let mut add = |s: &str| {
                h.update((s.len() as u64).to_le_bytes());
                h.update(s);
            };
            for (k, v) in all {
                add(k);
                match v {
                    J::String(s) => add(s),
                    v => add(&crate::ingest::text(v)),
                }
            }
            h.finalize().to_vec()
        })
    }
}

/// An expression of Oniguruma with the syntax of Ruby, as Elasticsearch reads the patterns, as one of the `regex` crate.
/// `^` and `$` are the ends of lines, `m` lets the dot take a line break, `\w`, `\d` and `\s` are of ASCII and a class
/// like `[:alpha:]` is not; `(?<name>...)` captures into the field of that name.
fn of_ruby(pattern: &str, captures: &mut Vec<Capture>) -> Result<String, String> {
    let name = |s: &str| {
        let end = s.find('>')?;
        let of = |c: char| c.is_ascii_alphanumeric() || "_.[]@".contains(c);
        let ok = s[..end].chars().all(of) && s.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_');
        ok.then_some(end)
    };
    let mut out = String::with_capacity(pattern.len() + 64);
    out.push_str("(?m)");
    let (mut rest, mut class, mut named) = (pattern, 0usize, 0);
    while let Some(c) = rest.chars().next() {
        rest = &rest[c.len_utf8()..];
        match c {
            '\\' => {
                let Some(e) = rest.chars().next() else {
                    out.push(c);
                    break;
                };
                rest = &rest[e.len_utf8()..];
                let of = match e.to_ascii_lowercase() {
                    'w' => "0-9A-Za-z_",
                    'd' => "0-9",
                    's' => r"\t-\r ",
                    'h' => "0-9A-Fa-f",
                    _ => "",
                };
                match e {
                    'w' | 'd' | 's' | 'h' if class > 0 => out.push_str(of),
                    'w' | 'd' | 's' | 'h' => out.extend(["[", of, "]"]),
                    // (a class in a class is one in both)
                    'W' | 'D' | 'S' | 'H' => out.extend(["[^", of, "]"]),
                    'Z' if class == 0 => out.push_str(r"(?:\n?\z)"),
                    e => out.extend([c, e]),
                }
            }
            '[' if class > 0 && rest.starts_with(':') => {
                let of = rest[1..].split_once(":]").map(|(name, after)| {
                    let (not, name) = name.strip_prefix('^').map_or(("", name), |n| ("^", n));
                    let of = match name {
                        "alpha" => r"\p{Alphabetic}",
                        "digit" => r"\p{Nd}",
                        "alnum" => r"\p{Alphabetic}\p{Nd}",
                        "upper" => r"\p{Uppercase}",
                        "lower" => r"\p{Lowercase}",
                        "space" => r"\s",
                        "word" => r"\w",
                        _ => "",
                    };
                    (not, of, after)
                });
                match of.filter(|o| !o.1.is_empty()) {
                    Some((not, of, after)) => {
                        out.extend(["[", not, of, "]"]);
                        rest = after;
                    }
                    None => match rest.find(":]") {
                        Some(end) => {
                            out.push('[');
                            out.push_str(&rest[..end + 2]);
                            rest = &rest[end + 2..];
                        }
                        None => {
                            class += 1;
                            out.push('[');
                        }
                    },
                }
            }
            '[' => {
                class += 1;
                out.push('[');
                for first in ['^', ']'] {
                    if let Some(r) = rest.strip_prefix(first) {
                        out.push_str(if first == '^' { "^" } else { r"\]" });
                        rest = r;
                    }
                }
            }
            ']' if class > 0 => {
                class -= 1;
                out.push(']');
            }
            '(' if class == 0 && rest.starts_with('?') => {
                let after = &rest[1..];
                if let Some(end) = after.strip_prefix('<').and_then(name) {
                    let group = format!("n{named}");
                    named += 1;
                    out.push_str(&format!("(?P<{group}>"));
                    captures.push(Capture {
                        group,
                        field: after[1..=end].to_string(),
                        typ: None,
                    });
                    rest = &after[end + 2..];
                    continue;
                }
                out.push('(');
                let n = after.find([':', ')']).unwrap_or(0);
                let flags = &after[..n];
                if n > 0 && flags.bytes().all(|b| b.is_ascii_alphabetic() || b == b'-') {
                    if !flags.bytes().all(|b| b"imx-".contains(&b)) {
                        return Err("undefined group option".into());
                    }
                    out.push('?');
                    out.push_str(&flags.replace('m', "s"));
                    rest = &after[n..];
                }
            }
            c => out.push(c),
        }
    }
    Ok(out)
}

/// Expands `%{...}` references into a regex; `stack` holds the patterns being expanded (to find cycles).
fn expand(
    pattern: &str,
    custom: &Definitions,
    captures: &mut Vec<Capture>,
    stack: &mut Vec<String>,
) -> Result<String, String> {
    let mut out = String::new();
    let mut rest = pattern;
    while let Some(i) = rest.find("%{") {
        out.push_str(&rest[..i]);
        let after = &rest[i + 2..];
        let Some(end) = after.find('}') else {
            out.push_str("%\\{");
            out.push_str(after);
            rest = "";
            break;
        };
        let spec = &after[..end];
        rest = &after[end + 1..];
        let (name, field) = spec.split_once(':').unwrap_or((spec, "x"));
        let of_field = |c: char| c.is_alphanumeric() || "@[]_:.-".contains(c);
        if !is_name(name) || field.is_empty() || !field.chars().all(of_field) {
            out.push_str(&format!("%\\{{{}\\}}", regex::escape(spec)));
            continue;
        }
        let mut parts = spec.splitn(3, ':');
        let name = parts.next().unwrap_or_default();
        let field = parts.next();
        let typ = parts.next();
        let body = (custom.get(name))
            .or_else(|| library().get(name).map(|b| (*b).into()))
            .ok_or_else(|| format!("Unable to find pattern [{name}] in Grok's pattern dictionary"))?;
        if stack.iter().any(|s| s == name) {
            return Err(format!("circular reference detected: {}->{name}", stack.join("->")));
        }
        if stack.len() >= MAX_DEPTH {
            return Err(too_deep());
        }
        stack.push(name.to_string());
        let inner = expand(&body, custom, captures, stack)?;
        stack.pop();
        if out.len() + inner.len() > MAX_EXPANDED_LEN || captures.len() >= MAX_CAPTURES {
            return Err(format!(
                "grok pattern expands beyond the limit of [{MAX_EXPANDED_LEN}] characters or [{MAX_CAPTURES}] captures"
            ));
        }
        match field {
            Some(f) => {
                let group = format!("g{}", captures.len());
                captures.push(Capture {
                    group: group.clone(),
                    field: f.to_string(),
                    typ: typ.map(String::from),
                });
                out.push_str(&format!("(?P<{group}>{inner})"));
            }
            None => out.push_str(&format!("(?:{inner})")),
        }
    }
    out.push_str(rest);
    // regular named groups `(?<name>...)` capture too
    Ok(out)
}

/// Whether this may be the name of a pattern: other text between `%{` and `}` stands for itself.
fn is_name(s: &str) -> bool {
    // (the class `[A-z0-9]` of Elasticsearch, with what lies between the two alphabets)
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit() || (b'A'..=b'z').contains(&b))
}

/// The names of the patterns a pattern refers to.
fn names(pattern: &str) -> impl Iterator<Item = &str> {
    let specs = pattern.split("%{").skip(1).filter_map(|p| Some(p.split_once('}')?.0));
    specs.map(|s| s.split(':').next().unwrap_or(s)).filter(|n| is_name(n))
}

/// Whether the definitions are texts, and none leads back to itself, whether it is used or not.
fn check_definitions(defs: &serde_json::Map<String, J>) -> Result<(), String> {
    if let Some(v) = defs.values().find(|v| !v.is_string()) {
        return Err(no_text(
            v,
            "Cannot invoke \"String.indexOf(String)\" because \"pattern\" is null",
        ));
    }
    let of = |n: &str| defs.get(n).and_then(|v| v.as_str());
    let mut done = std::collections::HashSet::new();
    for first in defs.keys() {
        // the way down: each name with those it refers to that were not looked at
        let mut way = vec![(first.as_str(), names(of(first).unwrap_or_default()))];
        while let Some((name, left)) = way.last_mut() {
            let name = *name;
            let Some(next) = left.find(|n| !done.contains(*n)) else {
                done.insert(name);
                way.pop();
                continue;
            };
            if way.iter().any(|w| w.0 == next) {
                let mut all: Vec<&str> = way.iter().map(|w| w.0).take(MAX_DEPTH).collect();
                all.push(next);
                return Err(format!("circular reference detected: {}", all.join("->")));
            }
            if way.len() > MAX_DEPTH {
                return Err(too_deep());
            }
            if let Some(body) = of(next) {
                way.push((next, names(body)));
            }
        }
    }
    Ok(())
}

fn too_deep() -> String {
    format!("grok patterns are nested deeper than the limit of [{MAX_DEPTH}]")
}

/// What Java says of a value where a text has to be.
fn no_text(v: &J, null: &str) -> String {
    if v.is_null() {
        return null.into();
    }
    let is = crate::ingest::type_name(v);
    format!("class {is} cannot be cast to class java.lang.String ({is} and java.lang.String are in module java.base of loader 'bootstrap')")
}

static COMPILED: LazyLock<Mutex<crate::util::Compiled<Arc<Grok>>>> = LazyLock::new(Default::default);

/// As [`crate::ingest::shrink_regexes`].
pub fn shrink(bytes: usize) -> usize {
    COMPILED.try_lock().map_or(0, |mut c| c.shrink(bytes))
}

impl Grok {
    pub fn compile(pattern: &str, custom: &Definitions) -> Result<Arc<Grok>, String> {
        let key = {
            use sha2::Digest;
            let mut h = sha2::Sha256::new();
            h.update([u8::from(custom.ecs)]);
            h.update(custom.digest());
            h.update(pattern);
            crate::s3::hex(&h.finalize())
        };
        let cache = &*COMPILED;
        if let Some(g) = cache.lock().ok().and_then(|c| c.get(&key)) {
            return Ok(g);
        }
        let mut captures = Vec::new();
        let text = expand(pattern, custom, &mut captures, &mut Vec::new())?;
        let text = of_ruby(&text, &mut captures)?;
        if captures.len() > MAX_CAPTURES {
            return Err(format!(
                "grok pattern has more than the limit of [{MAX_CAPTURES}] captures"
            ));
        }
        let re = crate::util::Groups::new(&text).map_err(|e| e.to_string())?;
        let bytes = re.bytes;
        let g = Arc::new(Grok { re, captures });
        if let Ok(mut c) = cache.lock() {
            c.insert(key, g.clone(), bytes);
        }
        Ok(g)
    }

    /// The `patterns` of a processor with its `pattern_definitions`, in their order; the error is what is wrong with them.
    pub fn list(cfg: &J) -> EsResult<Vec<Arc<Grok>>> {
        let wrong = |of: &str, why: &str| {
            let mut e = EsError::new(400, "parse_exception", format!("[{of}] {why}"));
            e.extra.push(("property_name".into(), of.into()));
            e
        };
        let list = cfg.get("patterns").and_then(|p| p.as_array()).filter(|l| !l.is_empty());
        let list = list.ok_or_else(|| wrong("patterns", "List of patterns must not be empty"))?;
        let none = serde_json::Map::new();
        let defs = match cfg.get("pattern_definitions") {
            None | Some(J::Null) => &none,
            Some(J::Object(o)) => o,
            Some(v) => {
                let is = crate::ingest::type_name(v);
                let why = format!("property isn't a map, but of type [{is}]");
                return Err(wrong("pattern_definitions", &why));
            }
        };
        let all = || {
            check_definitions(defs)?;
            let custom = Definitions::new(defs);
            let of = |p: &J| match p.as_str() {
                Some(p) => Grok::compile(p, &custom),
                None => Err(no_text(
                    p,
                    "Cannot invoke \"String.getBytes(java.nio.charset.Charset)\" because \"grokPattern\" is null",
                )),
            };
            list.iter().map(of).collect::<Result<_, _>>()
        };
        all().map_err(|why: String| {
            let shown = crate::mustache::text_of(cfg.get("patterns").unwrap_or(&J::Null));
            wrong("patterns", &format!("Invalid regex pattern found in: {shown}. {why}"))
        })
    }

    /// The fields the pattern gives, with the types it names.
    pub fn fields(&self) -> impl Iterator<Item = (&str, Option<&str>)> {
        self.captures.iter().map(|c| (c.field.as_str(), c.typ.as_deref()))
    }

    /// The field of the first group with a name.
    pub fn first_name(&self) -> Option<&str> {
        let group = self.re.first_name()?;
        self.captures
            .iter()
            .find(|c| c.group == group)
            .map(|c| c.field.as_str())
    }

    /// Calls `f` with the beginning and the end of every match, one after another as Elasticsearch looks for them: after
    /// an empty one from the next character on, and not from the end of the text.
    pub fn each(&self, text: &str, mut f: impl FnMut(usize, usize) -> EsResult<()>) -> EsResult<()> {
        let re = self.re.get();
        let mut from = 0;
        while let Some(m) = re.find_at(text, from) {
            f(m.start(), m.end())?;
            from = match m.end() > from {
                true => m.end(),
                false => from + text[from..].chars().next().map_or(1, char::len_utf8),
            };
            if from >= text.len() {
                break;
            }
        }
        Ok(())
    }

    /// The texts a match of `text` sets, each with its field and type, in capture order; `None` when it does not match.
    pub fn texts<'t>(&self, text: &'t str) -> Option<Vec<(&str, Option<&str>, &'t str)>> {
        let m = self.re.get().captures(text)?;
        let of = |c: &'_ Capture| m.name(&c.group).map(|v| v.as_str());
        let all = (self.captures.iter()).filter_map(|c| Some((c.field.as_str(), c.typ.as_deref(), of(c)?)));
        Some(all.collect())
    }

    /// The fields a match of `text` sets, in capture order; `None` when it does not match.
    /// The error: what is to be a number and is none.
    pub fn captures(&self, text: &str) -> Result<Option<Vec<(String, J)>>, String> {
        let re = self.re.get();
        let Some(m) = re.captures(text) else { return Ok(None) };
        let mut out: Vec<(String, J)> = Vec::new();
        for c in &self.captures {
            let Some(v) = m.name(&c.group) else { continue };
            let v = v.as_str();
            // (groups in groups: each has the text of those in it)
            crate::memgov::made(v.len() + c.field.len() + 64, "<ingest>");
            let bad = || match v {
                "" => "empty String".to_string(),
                v => format!("For input string: \"{v}\""),
            };
            let real = || crate::esql::java_f64(v).ok_or_else(bad);
            let value = match c.typ.as_deref() {
                Some("int") => J::from(v.parse::<i32>().map_err(|_| bad())?),
                Some("long") => J::from(v.parse::<i64>().map_err(|_| bad())?),
                Some("float") => crate::vectors::f32_json(real()? as f32),
                Some("double") => json!(real()?),
                Some("boolean") => J::Bool(v.eq_ignore_ascii_case("true")),
                _ => J::String(v.to_string()),
            };
            // (a field named twice keeps its first value)
            if !out.iter().any(|(f, _)| f == &c.field) {
                out.push((c.field.clone(), value));
            }
        }
        Ok(Some(out))
    }
}

#[cfg(test)]
mod tests {
    use super::{Definitions, Grok};

    #[test]
    fn patterns_with_large_tables_stay_compiled() {
        let none = Default::default();
        let list: Vec<String> = (0..12)
            .map(|i| format!("{i} %{{IP:a}} %{{URI:b}} %{{TIMESTAMP_ISO8601:c}} %{{IPORHOST:d}}"))
            .collect();
        let make = || {
            list.iter()
                .map(|p| Grok::compile(p, &none).unwrap())
                .collect::<Vec<_>>()
        };
        let (first, second) = (make(), make());
        for (a, b) in first.iter().zip(&second) {
            assert!(rdb_common::sync::Arc::ptr_eq(a, b));
        }
    }

    #[test]
    fn exponential_definitions_rejected() {
        let mut custom = serde_json::Map::new();
        for i in 0..40 {
            custom.insert(format!("P{i}"), format!("%{{P{n}}}%{{P{n}}}", n = i + 1).into());
        }
        custom.insert("P40".to_string(), "a".into());
        assert!(Grok::compile("%{P0}", &Definitions::new(&custom)).is_err());
    }

    #[test]
    fn a_long_chain_of_definitions_is_rejected() {
        let mut custom = serde_json::Map::new();
        for i in 0..100_000 {
            custom.insert(format!("P{i}"), format!("%{{P{}}}", i + 1).into());
        }
        custom.insert("P100000".to_string(), "a".into());
        assert!(Grok::compile("%{P0}", &Definitions::new(&custom))
            .err()
            .unwrap()
            .contains("nested deeper"));
        assert!(Grok::compile("%{P99950}", &Definitions::new(&custom)).is_ok());
    }

    #[test]
    fn library_patterns() {
        let none = Default::default();
        let g = Grok::compile("%{IP:c} %{WORD:m} %{URIPATHPARAM:r} %{NUMBER:b:int}", &none).unwrap();
        let caps = g.captures("55.3.244.1 GET /index.html?a=1 15824").unwrap().unwrap();
        assert_eq!(caps[0].1, "55.3.244.1");
        assert_eq!(caps[3].1, 15824);
        let g = Grok::compile("%{SYSLOGTIMESTAMP:t} %{SYSLOGHOST:h} %{SYSLOGPROG}:", &none).unwrap();
        let caps = g.captures("Jan  2 03:04:05 host1 sshd[123]: ok").unwrap().unwrap();
        assert_eq!(caps.len(), 4);
        assert!(Grok::compile("%{NOPE}", &none).is_err());
        for (name, _) in super::LIBRARY {
            assert!(Grok::compile(&format!("%{{{name}}}"), &none).is_ok(), "{name}");
        }
    }

    /// (as Elasticsearch 9.5.7 says it)
    #[test]
    fn patterns_and_definitions_are_checked() {
        use serde_json::json;
        let why = |patterns: super::J, defs: super::J| {
            Grok::list(&json!({"patterns": patterns, "pattern_definitions": defs}))
                .err()
                .map(|e| e.reason)
        };
        let ok = json!(["%{IP:a}"]);
        for defs in [json!(null), json!({}), json!({"A": "%{B:b} %{IP:c}", "B": "b"})] {
            assert_eq!(why(ok.clone(), defs), None);
        }
        for (defs, want) in [
            (
                json!([]),
                "[pattern_definitions] property isn't a map, but of type [java.util.ArrayList]",
            ),
            // (one that is not used counts too)
            (
                json!({"A": "%{B}", "B": "x%{A:f}"}),
                "[patterns] Invalid regex pattern found in: [%{IP:a}]. circular reference detected: A->B->A",
            ),
        ] {
            assert_eq!(why(ok.clone(), defs).as_deref(), Some(want));
        }
        assert!(why(ok, json!({"A": 1}))
            .unwrap()
            .contains("class java.lang.Integer cannot be cast"));
        assert_eq!(
            why(json!([]), json!(null)).unwrap(),
            "[patterns] List of patterns must not be empty"
        );
        // what is not a name is text
        let none = Default::default();
        for text in ["%{}", "%{:b}", "%{A B:b}"] {
            let g = Grok::compile(&format!("^{text} %{{INT:n}}$"), &none);
            let g = g.unwrap_or_else(|e| panic!("{text}: {e}"));
            assert_eq!(g.captures(&format!("{text} 5")).unwrap().unwrap()[0].1, "5", "{text}");
        }
        let g = Grok::compile("^%{INT:n} %{IP:a$", &none).unwrap();
        assert!(g.captures("5 %{IP:a").unwrap().is_some());
    }
}
