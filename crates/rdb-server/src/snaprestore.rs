//! Restore of snapshots (`_restore`), on a single node and in a cluster.
//!
//! Everything the description of the snapshot says is checked before the first byte is written: it is external
//! data, possibly damaged or forged. The files are then copied under the uuid of a *new* index, with their size
//! and CRC-32 compared, so nothing of a live index is ever touched, and the index becomes visible in one step
//! after all of it is there:
//! * single node: all restored indices and their aliases enter the catalog together, and the catalog is written
//!   (one atomic rename) before the answer. Before the first file a note `restoring/<uuid>` is written; what a
//!   restore that died left under such a uuid is removed at the next start ([`sweep_local`]);
//! * cluster: an index enters the cluster state with its segments already in the object store. A note with a
//!   heartbeat (`restoring/<id>.json`) lets any node remove what a dead one left ([`sweep_cluster`]).
use crate::api::{body_json, ok, Server};
use crate::btree::BTreeMap;
use crate::cluster::{settings_for, IndexMeta, Node, Routing};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::{AliasMeta, Index, Manifest, SegFile};
use crate::objstore::ObjectStore;
use crate::snaprepo::{self as repo, blob_name, validate_seg_file, Claim, Store};
use crate::snapshot::{
    body_bool, body_indices, check_feature_states, closing, copiers, copy, identity, in_background, limiter, open,
    param_bool, rate, valid_snapshot_name, warn, CopyFail, Pace, INVALID_FILENAME_CHARS, INVALID_FILENAME_TEXT,
};
use crate::util;
use rdb_common::sync::{Arc, Mutex};
use serde_json::{json, Map, Value as J};
use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// Sections of the cluster-wide documents that `include_global_state` covers, besides the index templates and
/// the persistent cluster settings.
pub(crate) const GLOBAL_SECTIONS: [&str; 6] = [
    "pipelines",
    "ilm_policies",
    "scripts",
    crate::enrich::SECTION,
    crate::slm::POLICIES,
    crate::synsets::SECTION,
];
/// Directory of the notes about restores under way.
const NOTES: &str = "restoring";
/// Bounds for metadata read from a repository (it is external data and may be corrupt or forged).
const MAX_SHARDS: u32 = 1024;
const MAX_REPLICAS: u32 = 64;
const MAX_SEGS_PER_SHARD: usize = 100_000;
const MAX_FILES_PER_SEG: usize = 4096;

fn restore_err(msg: impl Into<String>) -> EsError {
    EsError::new(500, "snapshot_restore_exception", msg)
}

/// `index_uuid` and `index` of an error about one index.
fn about(mut e: EsError, index: &str) -> EsError {
    e.extra = vec![("index_uuid".into(), json!("_na_")), ("index".into(), json!(index))];
    e
}

pub(crate) fn invalid_name(n: &str, why: &str) -> EsError {
    let reason = format!("Invalid index name [{n}], {why}");
    about(EsError::new(400, "invalid_index_name_exception", reason), n)
}

/// The rules of Elasticsearch for the name of a new index.
pub(crate) fn check_name(n: &str) -> EsResult<()> {
    let why = if n.is_empty() {
        "must not be empty".into()
    } else if n.contains(INVALID_FILENAME_CHARS) {
        format!("must not contain the following characters {INVALID_FILENAME_TEXT}")
    } else if n.contains('#') {
        "must not contain '#'".into()
    } else if n.contains(':') {
        "must not contain ':'".into()
    } else if n.starts_with(['_', '-', '+']) {
        "must not start with '_', '-', or '+'".into()
    } else if n.len() > 255 {
        format!("index name is too long, ({} > 255)", n.len())
    } else if n == "." || n == ".." {
        "must not be '.' or '..'".into()
    } else if n.to_lowercase() != n {
        "must be lowercase".into()
    } else {
        // (whatever is left that this server refuses)
        return crate::api::valid_index_name(n);
    };
    Err(invalid_name(n, &why))
}

// ------------------------------------------------------------------ the request

/// What `java.util.regex.Pattern` says about the common mistakes in a pattern: the description, and the index it
/// names (-1: none). `None`: no mistake of these.
fn java_mistake(p: &[char]) -> Option<(String, isize)> {
    /// From the backslash at `i` to the character after the escape.
    fn escape(p: &[char], i: usize) -> Result<usize, (String, isize)> {
        let at = i as isize + 1;
        let Some(c) = p.get(i + 1) else {
            return Err(("Unescaped trailing backslash".into(), at));
        };
        if "CEFIJKLMOTUYgijlmoqy".contains(*c) {
            return Err(("Illegal/unsupported escape sequence".into(), at));
        }
        if "pPxN".contains(*c) && p.get(i + 2) == Some(&'{') {
            let end = p[i..].iter().position(|c| *c == '}');
            return Ok(end.map_or(p.len(), |n| i + n + 1));
        }
        Ok(i + 2)
    }
    /// From the bracket at `i` to the character after the class.
    fn class(p: &[char], mut i: usize, depth: usize) -> Result<usize, (String, isize)> {
        if depth > 200 {
            return Err(("Character classes are nested too deep".into(), i as isize));
        }
        i += 1;
        if p.get(i) == Some(&'^') {
            i += 1;
        }
        let mut first = true;
        while let Some(&c) = p.get(i) {
            i = match c {
                ']' if !first => return Ok(i + 1),
                '[' => class(p, i, depth + 1)?,
                '\\' => escape(p, i)?,
                _ => match (p.get(i + 1), p.get(i + 2)) {
                    (Some('-'), Some(&to)) if !"[]\\".contains(to) => {
                        if to < c {
                            return Err(("Illegal character range".into(), i as isize + 2));
                        }
                        i + 3
                    }
                    _ => i + 1,
                },
            };
            first = false;
        }
        Err(("Unclosed character class".into(), p.len() as isize - 1))
    }
    fn scan(p: &[char]) -> Result<(), (String, isize)> {
        let digits = |mut i: usize| {
            let from = i;
            while p.get(i).is_some_and(char::is_ascii_digit) {
                i += 1;
            }
            (p[from..i].iter().collect::<String>().parse::<u64>().ok(), i)
        };
        let (mut i, mut depth) = (0, 0);
        // whether there is something a quantifier can follow
        let mut atom = false;
        while let Some(&c) = p.get(i) {
            let at = i as isize;
            match c {
                '\\' if p.get(i + 1) == Some(&'Q') => {
                    let end = p[i..].windows(2).position(|w| w == ['\\', 'E']);
                    i = end.map_or(p.len(), |n| i + n + 2);
                    atom = true;
                }
                '\\' => {
                    i = escape(p, i)?;
                    atom = true;
                }
                '[' => {
                    i = class(p, i, 0)?;
                    atom = true;
                }
                '(' => {
                    (i, atom) = (i + 1, false);
                    depth += 1;
                    if p.get(i) != Some(&'?') {
                        continue;
                    }
                    i += 1;
                    match (p.get(i), p.get(i + 1)) {
                        (Some('<'), Some('=' | '!')) => i += 2,
                        (Some('<'), _) => {
                            let end = p[i..].iter().position(|c| *c == '>');
                            i = end.map_or(p.len(), |n| i + n + 1);
                        }
                        _ => {
                            while p.get(i).is_some_and(|c| c.is_ascii_alphabetic() || *c == '-') {
                                i += 1;
                            }
                            match p.get(i) {
                                // (flags for the rest of the group)
                                Some(')') => {
                                    depth -= 1;
                                    i += 1;
                                }
                                Some(':' | '=' | '!' | '>') => i += 1,
                                _ => {}
                            }
                        }
                    }
                }
                ')' if depth == 0 => return Err(("Unmatched closing ')'".into(), at - 1)),
                ')' => {
                    depth -= 1;
                    (i, atom) = (i + 1, true);
                }
                '|' => (i, atom) = (i + 1, false),
                '*' | '+' | '?' if !atom => return Err((format!("Dangling meta character '{c}'"), at)),
                '*' | '+' | '?' => {
                    let more = matches!(p.get(i + 1), Some('?' | '+'));
                    (i, atom) = (i + 1 + more as usize, false);
                }
                '{' => {
                    if !p.get(i + 1).is_some_and(char::is_ascii_digit) {
                        return Err(("Illegal repetition".into(), at - 1));
                    }
                    let (min, mut end) = digits(i + 1);
                    let mut max = min;
                    if p.get(end) == Some(&',') {
                        (max, end) = digits(end + 1);
                    }
                    if p.get(end) != Some(&'}') {
                        return Err(("Unclosed counted closure".into(), end as isize));
                    }
                    if max.is_some_and(|max| Some(max) < min) {
                        return Err(("Illegal repetition range".into(), end as isize));
                    }
                    let more = matches!(p.get(end + 1), Some('?' | '+'));
                    (i, atom) = (end + 1 + more as usize, false);
                }
                _ => (i, atom) = (i + 1, true),
            }
        }
        if depth > 0 {
            return Err(("Unclosed group".into(), p.len() as isize));
        }
        Ok(())
    }
    scan(p).err()
}

/// The pattern compiled; what Java takes and the `regex` crate does not is refused as not supported.
fn compile(p: &str) -> EsResult<crate::util::Groups> {
    let chars: Vec<char> = p.chars().collect();
    if let Some((what, at)) = java_mistake(&chars) {
        let mut text = what;
        if at >= 0 {
            text.push_str(&format!(" near index {at}"));
        }
        text.push_str(&format!("\n{p}"));
        if at >= 0 && (at as usize) < chars.len() {
            text.push_str(&format!("\n{}^", " ".repeat(at as usize)));
        }
        return Err(EsError::new(400, "pattern_syntax_exception", text));
    }
    let refused = || {
        EsError::unsupported(format!(
            "[rename_pattern] [{p}]: not a regular expression, or one with look-around, backreferences or possessive quantifiers"
        ))
    };
    if possessive(&chars) {
        return Err(refused());
    }
    crate::util::Groups::new(&ascii(&chars)).map_err(|_| refused())
}

/// The pattern with the classes of Java, which know ASCII only; the `regex` crate takes them for those of Unicode.
fn ascii(p: &[char]) -> String {
    let mut out = String::with_capacity(p.len());
    let (mut i, mut class) = (0, 0usize);
    while i < p.len() {
        let (c, next) = (p[i], p.get(i + 1));
        i += 1;
        match (c, next) {
            ('\\', Some(n)) => {
                i += 1;
                match n {
                    'w' => out.push_str("[0-9A-Za-z_]"),
                    'W' => out.push_str("[^0-9A-Za-z_]"),
                    'd' => out.push_str("[0-9]"),
                    'D' => out.push_str("[^0-9]"),
                    's' => out.push_str(r"[\t\n\x0B\x0C\r\x20]"),
                    'S' => out.push_str(r"[^\t\n\x0B\x0C\r\x20]"),
                    'b' if class == 0 => out.push_str(r"(?-u:\b)"),
                    n => out.extend(['\\', *n]),
                }
                continue;
            }
            ('[', _) => class += 1,
            (']', _) => class = class.saturating_sub(1),
            _ => {}
        }
        out.push(c);
    }
    out
}

/// Whether a quantifier has a `+` after it, which the `regex` crate reads as one more repetition.
fn possessive(p: &[char]) -> bool {
    let (mut i, mut class, mut quantified) = (0, 0usize, false);
    while i < p.len() {
        let was = std::mem::take(&mut quantified);
        match p[i] {
            '\\' if p.get(i + 1) == Some(&'Q') => {
                while i < p.len() && !(p[i] == '\\' && p.get(i + 1) == Some(&'E')) {
                    i += 1;
                }
                i += 1;
            }
            '\\' => i += 1,
            '[' => class += 1,
            ']' => class = class.saturating_sub(1),
            _ if class > 0 => {}
            '+' if was => return true,
            '*' | '+' | '?' => quantified = !was,
            '}' => quantified = true,
            _ => {}
        }
        i += 1;
    }
    false
}

/// No name is this long; it is not made any longer.
const MAX_RENAMED: usize = 1024;

/// `rename_pattern` and `rename_replacement`, with the meaning of Java's `String.replaceAll`.
struct Rename {
    re: crate::util::Groups,
    repl: String,
}

impl Rename {
    fn parse(b: &J) -> EsResult<Option<Rename>> {
        let text = |k: &str| match &b[k] {
            J::Null => Ok(None),
            J::String(s) => Ok(Some(s.clone())),
            _ => Err(EsError::illegal(format!("malformed {k}"))),
        };
        let (Some(p), Some(repl)) = (text("rename_pattern")?, text("rename_replacement")?) else {
            return Ok(None);
        };
        // (it is gone through for each match in each name)
        const MOST: usize = 4096;
        if repl.len() > MOST {
            return Err(EsError::illegal(format!(
                "rename_replacement of [{}] characters is longer than the limit of [{MOST}]",
                repl.len()
            )));
        }
        Ok(Some(Rename { re: compile(&p)?, repl }))
    }

    /// `$1`, `${name}` and `\x` of a Java replacement. (The `regex` crate reads `$1a` as a group named `1a`.)
    fn expand(&self, c: &regex::Captures) -> EsResult<String> {
        let mut out = String::new();
        let mut it = self.repl.chars().peekable();
        while let Some(ch) = it.next() {
            // (a group may be named any number of times; the caller refuses what is this long)
            if out.len() > MAX_RENAMED {
                break;
            }
            match ch {
                '\\' => out.push(
                    it.next()
                        .ok_or_else(|| EsError::illegal("character to be escaped is missing"))?,
                ),
                '$' if it.peek() == Some(&'{') => {
                    it.next();
                    let name: String = it.by_ref().take_while(|c| *c != '}').collect();
                    if !self.re.has_group(&name) {
                        return Err(EsError::illegal(format!("No group with name {{{name}}}")));
                    }
                    out.push_str(c.name(&name).map_or("", |m| m.as_str()));
                }
                '$' => {
                    let mut n = it
                        .next()
                        .and_then(|d| d.to_digit(10))
                        .ok_or_else(|| EsError::illegal("Illegal group reference"))?
                        as usize;
                    if n >= self.re.groups() {
                        return Err(EsError::new(
                            500,
                            "index_out_of_bounds_exception",
                            format!("No group {n}"),
                        ));
                    }
                    // further digits belong to the number as long as there is such a group
                    while let Some(d) = it.peek().and_then(|d| d.to_digit(10)) {
                        let more = n * 10 + d as usize;
                        if more >= self.re.groups() {
                            break;
                        }
                        n = more;
                        it.next();
                    }
                    out.push_str(c.get(n).map_or("", |m| m.as_str()));
                }
                x => out.push(x),
            }
        }
        Ok(out)
    }

    fn apply(&self, name: &str) -> EsResult<String> {
        let mut out = String::new();
        let mut at = 0;
        let re = self.re.get();
        // (where the next match is looked for. Java takes an empty one right after another match too: `.*` matches a name
        // and then its end)
        let mut from = Some(0);
        while let Some(c) = from.and_then(|from| re.captures_at(name, from)) {
            let Some(m) = c.get(0) else { break };
            from = match name[m.end()..].chars().next() {
                _ if !m.is_empty() => Some(m.end()),
                next => next.map(|c| m.end() + c.len_utf8()),
            };
            out.push_str(&name[at..m.start()]);
            out.push_str(&self.expand(&c)?);
            at = m.end();
            // (a pattern may match before every character, and the replacement be of any length)
            if out.len() > MAX_RENAMED {
                return Err(EsError::illegal(format!(
                    "Invalid index name for [{name}], index name is too long, ({} > 255)",
                    out.len()
                )));
            }
        }
        out.push_str(&name[at..]);
        Ok(out)
    }
}

const FINAL: [&str; 5] = [
    "index.number_of_shards",
    "index.version.created",
    "index.uuid",
    "index.creation_date",
    "index.history.uuid",
];

/// The groups of index settings that Elasticsearch has and [`crate::ixsettings`] does not name: none of them can be changed
/// here.
const UNSET_GROUPS: &str = "check_on_startup creation_date frozen history mapper max_adjacency_matrix_filters \
    max_slices_per_pit plugins prefer_ilm provided_name resize uuid";

/// Elasticsearch keeps settings it does not know under `archived.` when an index is restored.
fn archive_unknown(flat: &mut BTreeMap<String, J>) {
    let known = |k: &str| {
        let group = k.strip_prefix("index.").map(|r| r.split('.').next().unwrap_or(r));
        group.is_none_or(|g| crate::ixsettings::is_group(g) || UNSET_GROUPS.split(' ').any(|x| x == g))
    };
    for k in flat.keys().filter(|k| !known(k)).cloned().collect::<Vec<_>>() {
        if let Some(v) = flat.remove(&k) {
            flat.insert(format!("archived.{k}"), v);
        }
    }
}

/// `index_settings` and `ignore_index_settings`.
struct Changes {
    set: BTreeMap<String, J>,
    ignore: Vec<String>,
}

impl Changes {
    fn parse(b: &J) -> EsResult<Changes> {
        let mut set = BTreeMap::new();
        match &b["index_settings"] {
            J::Null => {}
            v @ J::Object(_) => crate::mapping::flatten_settings("", v, &mut set),
            _ => return Err(EsError::illegal("malformed index_settings section")),
        }
        let list = |v: &J| -> EsResult<Vec<String>> {
            let bad = || EsError::illegal("malformed ignore_index_settings section, should be an array of strings");
            match v {
                J::Null => Ok(vec![]),
                J::String(s) => Ok(s.split(',').map(|x| x.trim().to_string()).collect()),
                J::Array(a) => a.iter().map(|x| x.as_str().map(String::from).ok_or_else(bad)).collect(),
                _ => Err(bad()),
            }
        };
        let ignore = list(&b["ignore_index_settings"])?
            .into_iter()
            .filter(|s| !s.is_empty())
            .map(|s| {
                if s.starts_with("index.") || s == "*" {
                    s
                } else {
                    format!("index.{s}")
                }
            })
            .collect();
        Ok(Changes { set, ignore })
    }

    /// The settings the restored index gets.
    fn apply(&self, at: &str, meta: &mut IndexMeta) -> EsResult<()> {
        // what cannot be restored here may be what `ignore_index_settings` removes: the check comes after
        let mut flat: BTreeMap<String, J> = BTreeMap::new();
        crate::mapping::flatten_settings("", meta.body.get("settings").unwrap_or(&J::Null), &mut flat);
        for u in &meta.settings_updates {
            let mut more = BTreeMap::new();
            crate::mapping::flatten_settings("", u.get("settings").unwrap_or(u), &mut more);
            flat.extend(more);
        }
        flat.retain(|_, v| !v.is_null());
        for p in &self.ignore {
            if !p.contains('*') {
                if FINAL.contains(&p.as_str())
                    || ["index.number_of_replicas", "index.auto_expand_replicas"].contains(&p.as_str())
                {
                    return Err(restore_err(format!("{at} cannot remove setting [{p}] on restore")));
                }
                if p == "index.analysis" || p.starts_with("index.analysis.") || p.starts_with("index.sort.") {
                    return Err(EsError::unsupported(format!("removing the setting [{p}] on restore")));
                }
            }
            flat.retain(|k, _| {
                !util::named(p, k)
                    || FINAL.contains(&k.as_str())
                    || k == "index.number_of_replicas"
                    || k == "index.auto_expand_replicas"
                    || k == "index.analysis"
                    || k.starts_with("index.sort.")
            });
        }
        for (k, v) in &self.set {
            if FINAL.contains(&k.as_str()) {
                return Err(restore_err(format!("{at} cannot modify setting [{k}] on restore")));
            }
            // the segments are written for the old values
            if k == "index.analysis" || k.starts_with("index.analysis.") || k.starts_with("index.sort.") {
                return Err(EsError::unsupported(format!("changing the setting [{k}] on restore")));
            }
            if v.is_null() {
                flat.remove(k);
            } else {
                flat.insert(k.clone(), v.clone());
            }
        }
        archive_unknown(&mut flat);
        flat.insert("index.number_of_shards".into(), json!(meta.shards));
        meta.body = json!({ "settings": flat });
        meta.settings_updates = vec![];
        if self.set.contains_key("index.number_of_replicas") {
            let probe = crate::mapping::Settings::parse(&meta.body["settings"], meta.uuid.clone(), 0)?;
            meta.replicas = probe.replicas;
        }
        Ok(())
    }
}

/// The names of a snapshot that the patterns of a request select: first all that is named, then without what is excluded,
/// in whatever order they stand.
pub(crate) fn select(
    have: &[&str],
    pats: Option<&[String]>,
    ignore: bool,
    allow_none: bool,
) -> EsResult<HashSet<String>> {
    let Some(pats) = pats else {
        return Ok(have.iter().map(|s| s.to_string()).collect());
    };
    // (each is held against every name)
    const MOST: usize = 65_536;
    if pats.len() > MOST {
        return Err(EsError::illegal(format!(
            "[indices] has {} entries, more than {MOST}",
            pats.len()
        )));
    }
    let names: HashSet<&str> = have.iter().copied().collect();
    let unknown = |p: &str| {
        let e = EsError::new(404, "index_not_found_exception", format!("no such index [{p}]"));
        Err(about(e, p))
    };
    let (without, with): (Vec<&str>, Vec<&str>) = pats
        .iter()
        .map(String::as_str)
        .partition(|p| p.starts_with('-') && !names.contains(p));
    let all = |p: &&str| matches!(*p, "_all" | "*");
    let mut out: HashSet<&str> = match with.is_empty() || with.iter().any(all) {
        true => names.clone(),
        false => HashSet::new(),
    };
    for p in with.into_iter().filter(|p| !all(p)) {
        if p.contains('*') {
            out.extend(have.iter().filter(|n| util::named(p, n)));
        } else if let Some(n) = names.get(p) {
            out.insert(n);
        } else if !ignore {
            return unknown(p);
        }
    }
    for p in without {
        let p = &p[1..];
        if all(&p) {
            out.clear();
        } else if p.contains('*') {
            out.retain(|n| !util::named(p, n));
        } else if !names.contains(p) && !ignore {
            return unknown(p);
        } else {
            out.remove(p);
        }
    }
    if out.is_empty() && !allow_none {
        return unknown(&pats.join(","));
    }
    Ok(out.into_iter().map(String::from).collect())
}

// ------------------------------------------------------------------ the plan

/// One index of a restore, fully validated before anything is written.
pub(crate) struct RestoreIndex {
    pub target: String,
    pub meta: IndexMeta,
    /// per shard: (sequence number, segments)
    pub shards: Vec<(u64, Vec<SegFile>)>,
    pub aliases: Vec<(String, AliasMeta)>,
    /// restored segment base (under the new index uuid) -> segment base recorded in the snapshot
    pub sources: HashMap<String, String>,
    /// shards the snapshot does not have
    pub failed: usize,
    /// the closed index it takes the place of
    pub instead: Option<String>,
    /// it has the aliases of that index, whatever they are by then
    pub keeps: bool,
}

/// Whether an index of a snapshot could be restored by what its description says.
pub(crate) fn check_index(name: &str, text: &[u8]) -> EsResult<()> {
    plan_index(name, text).map(drop)
}

/// Parses and validates one index of a snapshot payload. The payload is repository content — external,
/// possibly corrupt or forged — so every count is bounded and every name is checked here.
fn plan_index(target: &str, text: &[u8]) -> EsResult<RestoreIndex> {
    #[derive(serde::Deserialize)]
    struct Stored {
        meta: IndexMeta,
        shards: Vec<StoredShard>,
        #[serde(default)]
        aliases: Map<String, J>,
    }
    #[derive(serde::Deserialize)]
    struct StoredShard {
        seq: u64,
        #[serde(default)]
        failed: bool,
        segs: Vec<SegFile>,
    }
    let bad = |why: String| restore_err(format!("[{target}] invalid snapshot metadata: {why}"));
    // (not as a tree of values: the mapping and the deleted rows would take many times their size)
    let Stored {
        mut meta,
        shards: stored,
        aliases: named,
    } = util::read_deep(text).map_err(|e| bad(e.to_string()))?;
    // nothing is allocated from these counts before they are checked
    if meta.shards == 0 || meta.shards as u64 > MAX_SHARDS as u64 {
        return Err(bad(format!(
            "number of shards [{}] must be in 1..={MAX_SHARDS}",
            meta.shards
        )));
    }
    if stored.iter().any(|s| s.seq >= 1 << 62) {
        return Err(bad("the number of an operation is too large".into()));
    }
    // (a request may ask for fewer: what it makes of them is looked at in the plan)
    if meta.replicas as u64 > crate::api::MAX_SHARDS {
        return Err(bad(format!("number of replicas [{}]", meta.replicas)));
    }
    if stored.len() != meta.shards as usize {
        return Err(bad(format!(
            "{} shard entries for {} shards",
            stored.len(),
            meta.shards
        )));
    }
    meta.uuid = util::uuid();
    meta.routing = vec![Routing::default(); meta.shards as usize];
    if let Some(o) = meta.body.as_object_mut() {
        o.remove("aliases");
    }
    let failed = stored.iter().filter(|s| s.failed).count();
    let mut shards = Vec::with_capacity(stored.len());
    let mut sources = HashMap::new();
    for (sh, StoredShard { seq, mut segs, .. }) in stored.into_iter().enumerate() {
        if segs.len() > MAX_SEGS_PER_SHARD {
            return Err(bad(format!("shard {sh}: too many segments")));
        }
        for f in &mut segs {
            if f.files.is_empty() || f.files.len() > MAX_FILES_PER_SEG {
                return Err(bad(format!(
                    "shard {sh}: segment [{}] has {} files",
                    f.base.escape_debug(),
                    f.files.len()
                )));
            }
            for (ext, _, _) in &f.files {
                validate_seg_file(&f.base, ext).map_err(|e| bad(format!("shard {sh}: {}", e.reason)))?;
            }
            // the restored index gets its own copies of every segment file, under its new uuid: objects of a
            // live index (the snapshot's source, or any other) are never shared, overwritten or deleted
            let rest = f
                .base
                .split_once('/')
                .map(|(_, r)| r.to_string())
                .unwrap_or_else(|| f.base.clone());
            let new_base = format!("{}/{rest}", meta.uuid);
            for (ext, _, _) in &f.files {
                validate_seg_file(&new_base, ext).map_err(|e| bad(format!("shard {sh}: {}", e.reason)))?;
            }
            if sources.insert(new_base.clone(), f.base.clone()).is_some() {
                return Err(bad(format!("shard {sh}: two segments are named [{rest}]")));
            }
            f.base = new_base;
        }
        shards.push((seq, segs));
    }
    let mut aliases = Vec::new();
    for (a, m) in named {
        crate::api::valid_index_name(&a).map_err(|_| bad(format!("invalid alias name [{}]", a.escape_debug())))?;
        let m = serde_json::from_value(m).map_err(|e| bad(format!("alias [{a}]: {e}")))?;
        aliases.push((a, m));
    }
    Ok(RestoreIndex {
        target: target.to_string(),
        meta,
        shards,
        aliases,
        sources,
        failed,
        instead: None,
        keeps: false,
    })
}

/// Everything one restore does, or the copy of an index that is there ([`crate::resize`]).
#[derive(Default)]
pub(crate) struct Plan {
    /// `[default:repository:snapshot/uuid]`, for errors (`default` is the project)
    pub at: String,
    repo: String,
    repo_uuid: Option<String>,
    snap: String,
    pub indices: Vec<RestoreIndex>,
    /// data streams to register, with their new names
    streams: Vec<(String, rdb_common::sync::Arc<J>)>,
    global: Option<J>,
    failed_shards: usize,
    /// what the rest of the restore takes when the indices are there and it is too late to refuse it
    room: usize,
    /// asked once the files are copied, before the indices can be seen
    pub last: Option<Box<dyn Fn(&Server) -> EsResult<()> + Send + Sync>>,
}

impl Plan {
    /// The copy of an index that is there.
    pub(crate) fn of_copy(at: String, index: RestoreIndex) -> Plan {
        Plan {
            at,
            indices: vec![index],
            ..Plan::default()
        }
    }
}

/// `/_restore` takes only what Elasticsearch takes.
const KEYS: [&str; 14] = [
    "indices",
    "ignore_unavailable",
    "allow_no_indices",
    "expand_wildcards",
    "ignore_throttled",
    "feature_states",
    "partial",
    "include_global_state",
    "include_aliases",
    "rename_pattern",
    "rename_replacement",
    "index_settings",
    "ignore_index_settings",
    "quiet",
];

fn make_plan(srv: &Server, rname: &str, snap: &str, doc: &repo::Doc, b: &J) -> EsResult<Plan> {
    let info = &doc.head;
    let at = format!("[default:{rname}:{snap}/{}]", info["uuid"].as_str().unwrap_or("_na_"));
    let err = |why: String| restore_err(format!("{at} {why}"));
    let state = info["state"].as_str().unwrap_or("SUCCESS");
    if !matches!(state, "SUCCESS" | "PARTIAL") {
        return Err(err(format!("unsupported snapshot state [{state}]")));
    }
    let format = info["segment_format"].as_u64().unwrap_or(0);
    if format > rdb_format::segment::FORMAT_VERSION as u64 {
        return Err(err(format!(
            "the snapshot was made by a newer version of ryntar: its files have the format [{format}], and this one reads up to [{}]",
            rdb_format::segment::FORMAT_VERSION
        )));
    }
    let partial = body_bool(b, "partial", false)?;
    let ignore = body_bool(b, "ignore_unavailable", false)?;
    let include_aliases = body_bool(b, "include_aliases", true)?;
    let include_global = body_bool(b, "include_global_state", false)?;
    if include_global && info["include_global_state"] != true {
        return Err(err(
            "cannot restore global state since the snapshot was created without global state".into(),
        ));
    }
    check_feature_states(b)?;
    let changes = Changes::parse(b)?;
    let pats = body_indices(b)?;

    let payload: HashMap<&str, &[u8]> = doc.indices().collect();
    let in_streams: HashSet<String> = info["streams"]
        .as_object()
        .into_iter()
        .flat_map(|o| o.values())
        .flat_map(crate::datastream::indices_of)
        .collect();
    // data streams are named like indices; their backing indices come with them
    let stream_names: Vec<&str> = info["streams"]
        .as_object()
        .into_iter()
        .flat_map(|o| o.keys().map(String::as_str))
        .collect();
    let have: Vec<&str> = doc.indices().map(|x| x.0).chain(stream_names.iter().copied()).collect();
    let mut picked = select(&have, pats.as_deref(), ignore, body_bool(b, "allow_no_indices", true)?)?;
    let rename = Rename::parse(b)?;
    let renamed = |n: &str| rename.as_ref().map_or_else(|| Ok(n.to_string()), |r| r.apply(n));
    // (an index of a data stream stays one by its name)
    let renamed_index = |n: &str| match n.strip_prefix(".ds-").filter(|_| in_streams.contains(n)) {
        Some(rest) => renamed(rest).map(|n| format!(".ds-{n}")),
        None => renamed(n),
    };
    let mut streams = Vec::new();
    for s in &stream_names {
        if !picked.remove(*s) {
            continue;
        }
        let def = &info["streams"][*s];
        let backing = crate::datastream::indices_of(def);
        picked.extend(backing.iter().filter(|i| payload.contains_key(i.as_str())).cloned());
        let name = renamed(s)?;
        crate::api::valid_index_name(&name)?;
        if !def.is_object() {
            return Err(err(format!("the data stream [{s}] is not readable")));
        }
        let mut new = def.clone();
        new["indices"] = json!(backing
            .iter()
            .filter(|i| payload.contains_key(i.as_str()))
            .map(|i| renamed_index(i))
            .collect::<EsResult<Vec<_>>>()?);
        if crate::datastream::all(srv).contains_key(&name) {
            return Err(err(format!(
                "cannot restore data stream [{name}] because a data stream with the same name already exists"
            )));
        }
        if streams.iter().any(|(n, _): &(String, _)| *n == name) {
            return Err(err(format!(
                "data stream [{s}] and another one are renamed into the same data stream [{name}]"
            )));
        }
        streams.push((name, new.into()));
    }
    if !streams.is_empty() && srv.node.get().is_some() {
        return Err(EsError::unsupported("restoring data streams in cluster mode"));
    }

    let mut indices = Vec::new();
    let mut from: HashMap<String, &str> = HashMap::new();
    let mut failed_shards = 0;
    let mut order = crate::jmap::JavaMap::default();
    for name in doc.indices().map(|x| x.0).filter(|n| picked.contains(*n)) {
        let target = renamed_index(name)?;
        order.put(&target);
        if let Some(prev) = from.insert(target.clone(), name) {
            return Err(restore_err(format!(
                "[{rname}:{snap}] indices [{name}] and [{prev}] are renamed into the same index [{target}]"
            )));
        }
    }
    // (the order Elasticsearch restores, refuses and names them in)
    for target in order.keys() {
        let name = from[&target];
        let mut p = plan_index(&target, payload[name])?;
        if p.failed > 0 && !partial {
            return Err(err(format!("index [{name}] wasn't fully snapshotted - cannot restore")));
        }
        failed_shards += p.failed;
        if !include_aliases || in_streams.contains(name) && !streams.is_empty() {
            p.aliases.clear();
        }
        changes.apply(&at, &mut p.meta)?;
        if p.meta.replicas > MAX_REPLICAS {
            return Err(restore_err(format!(
                "{at} cannot restore index [{name}] with [{}] replicas, more than {MAX_REPLICAS}",
                p.meta.replicas
            )));
        }
        if let Some(s) = p.meta.body["settings"].as_object_mut() {
            // (what is restored is open)
            s.remove(crate::mapping::CLOSED);
            s.entry("index.provided_name").or_insert_with(|| json!(name));
        }
        {
            let cat = srv.cat();
            check_target(&at, &target, &cat)?;
            if let Some(old) = cat.indices.get(&target) {
                if old.shard_count() != p.meta.shards {
                    return Err(restore_err(format!(
                        "{at} cannot restore index [{target}] with [{}] shards from a snapshot of index [{name}] with [{}] shards",
                        old.shard_count(),
                        p.meta.shards
                    )));
                }
                p.instead = Some(old.uuid.clone());
                p.keeps = !include_aliases;
                if !include_aliases {
                    let of = cat
                        .aliases
                        .iter()
                        .filter_map(|(a, m)| Some((a.clone(), m.get(&target)?.clone())));
                    p.aliases = of.collect();
                }
            }
        }
        // (a setting this mode does not support is refused before anything is written)
        let s = settings_for(&p.meta)?;
        if s.analysis_version > crate::analysis::VERSION {
            return Err(restore_err(format!(
                "{at} index [{name}] was analysed by a newer version of ryntar"
            )));
        }
        crate::analysis::Registry::new(&s.analysis, s.analysis_version, &s.analysis_files)?;
        indices.push(p);
    }
    let global = if include_global {
        if !info["global"].is_object() {
            return Err(err(
                "cannot restore global state: the snapshot was created by a version of ryntar that did not store it"
                    .into(),
            ));
        }
        check_global(&info["global"])
            .map_err(|what| err(format!("the global state of the snapshot is damaged: {what}")))?;
        Some(info["global"].clone())
    } else {
        None
    };
    let plan = Plan {
        at,
        repo: rname.to_string(),
        repo_uuid: None,
        snap: snap.to_string(),
        indices,
        streams,
        global,
        failed_shards,
        room: 0,
        last: None,
    };
    check_conflicts(srv, &plan, &srv.cat())?;
    Ok(plan)
}

/// Whether the cluster-wide part of a description is what a server writes: it is known before anything is changed.
pub(crate) fn check_global(g: &J) -> Result<(), String> {
    use serde::Deserialize;
    for k in GLOBAL_SECTIONS.iter().chain(&["persistent_settings"]) {
        if !matches!(g[*k], J::Null | J::Object(_)) {
            return Err(format!("[{k}] is not an object"));
        }
    }
    match &g["templates"] {
        J::Null => Ok(()),
        t => crate::templates::Templates::deserialize(t)
            .map(drop)
            .map_err(|e| format!("[templates] cannot be read: {e}")),
    }
}

fn is_stream(cat: &crate::index::Catalog, name: &str) -> bool {
    cat.meta.get("data_streams").is_some_and(|m| m.contains_key(name))
}

/// Whether an index may get this name.
fn check_target(at: &str, t: &str, cat: &crate::index::Catalog) -> EsResult<()> {
    if cat.indices.get(t).is_some_and(|i| !i.is_closed()) {
        return Err(restore_err(format!("{at} cannot restore index [{t}] because an open index with same name already exists in the cluster. Either close or delete the existing index or restore the index under a different name by providing a rename pattern and replacement name")));
    }
    check_name(t)?;
    if cat.aliases.contains_key(t) {
        return Err(invalid_name(t, "already exists as alias"));
    }
    crate::esql::view::name_taken(&cat.meta, t)?;
    if is_stream(cat, t) {
        return Err(restore_err(format!(
            "{at} cannot restore index [{t}] because a data stream with the same name exists"
        )));
    }
    Ok(())
}

/// The names the restore takes must be free. Checked before the copy and again, under the lock of the catalog,
/// when the indices become visible.
pub(crate) fn check_conflicts(srv: &Server, plan: &Plan, cat: &crate::index::Catalog) -> EsResult<()> {
    let err = |why: String| Err(restore_err(format!("{} {why}", plan.at)));
    let targets: HashSet<&str> = plan.indices.iter().map(|p| p.target.as_str()).collect();
    for p in &plan.indices {
        check_target(&plan.at, &p.target, cat)?;
        // (the one that was there when the restore began, or none)
        if cat.indices.get(&p.target).map(|i| &i.uuid) != p.instead.as_ref() {
            return err(format!(
                "cannot restore index [{}] because it was made, deleted or restored meanwhile",
                p.target
            ));
        }
    }
    for a in plan.indices.iter().flat_map(|p| p.aliases.iter().map(|x| x.0.as_str())) {
        if cat.indices.contains_key(a) || targets.contains(a) {
            return err(format!(
                "cannot restore alias [{a}] because an index with the same name exists"
            ));
        }
        if crate::esql::view::is_in(&cat.meta, a) {
            return Err(crate::api::alias_name_taken(a));
        }
        if is_stream(cat, a) || plan.streams.iter().any(|(n, _)| n == a) {
            return err(format!(
                "cannot restore alias [{a}] because a data stream with the same name exists"
            ));
        }
    }
    // (an alias writes to one index: of those that are there and those that come)
    let mut writers: crate::btree::BTreeMap<&str, Vec<&str>> = Default::default();
    for p in &plan.indices {
        for (a, _) in p.aliases.iter().filter(|(_, m)| m.is_write == Some(true)) {
            let of = writers.entry(a.as_str()).or_insert_with(|| {
                let mut now = cat.aliases.get(a).map(crate::index::writers).unwrap_or_default();
                now.retain(|i| !targets.contains(i));
                now
            });
            of.push(p.target.as_str());
        }
    }
    if let Some((a, of)) = writers.iter().find(|(_, of)| of.len() > 1) {
        return Err(crate::index::two_writers(a, of));
    }
    for (n, _) in &plan.streams {
        if crate::esql::view::is_in(&cat.meta, n) {
            return Err(crate::datastream::is_a_view(n));
        }
        if cat.indices.contains_key(n) || cat.aliases.contains_key(n) || targets.contains(n.as_str()) {
            return err(format!(
                "cannot restore data stream [{n}] because an index or alias with the same name exists"
            ));
        }
    }
    // (all of the indices or none: the masters look at them one after the other)
    if let Some(n) = srv.node.get() {
        n.has_room(
            plan.indices
                .iter()
                .map(|p| (&p.meta, p.instead.as_ref().map(|_| p.target.as_str()))),
        )?;
    } else {
        let open: u64 = cat.indices.values().map(|i| i.shard_count() as u64).sum();
        let new = plan.indices.iter().filter(|p| p.instead.is_none());
        let add: u64 = new.map(|p| p.meta.shards as u64).sum();
        let max = crate::api::MAX_SHARDS;
        if open + add > max {
            return Err(EsError::new(
                400,
                "validation_exception",
                format!("Validation Failed: 1: this action would add [{add}] shards, but this cluster currently has [{open}]/[{max}] maximum normal shards open;"),
            ));
        }
    }
    Ok(())
}

// ------------------------------------------------------------------ the copy

/// A file to copy: object in the repository, path of the restored file, size and crc32 (None: nobody noted them).
pub(crate) struct Job {
    pub blob: String,
    pub path: String,
    pub sum: Option<(u64, u32)>,
}

/// Opens what a file is copied from, by its name there.
pub(crate) type Origin<'a> = dyn Fn(&str) -> EsResult<(u64, Box<dyn Read + Send>)> + Sync + 'a;

fn from_repo<'a>(st: &'a Store) -> impl Fn(&str) -> EsResult<(u64, Box<dyn Read + Send>)> + Sync + 'a {
    |blob| {
        st.open(blob)?
            .ok_or_else(|| restore_err(format!("missing blob [{blob}]")))
    }
}

/// The files of a plan. Every one must be in the repository with the recorded size.
fn jobs(st: &dyn ObjectStore, plan: &Plan) -> EsResult<Vec<Job>> {
    let mut out = Vec::new();
    for p in &plan.indices {
        for f in p.shards.iter().flat_map(|(_, segs)| segs) {
            let src = p.sources.get(&f.base).unwrap_or(&f.base);
            let mut seen = HashSet::new();
            for (ext, size, crc) in &f.files {
                if !seen.insert(ext) {
                    return Err(restore_err(format!(
                        "{} file [{ext}] of [{src}] is listed twice",
                        plan.at
                    )));
                }
                out.push(Job {
                    blob: blob_name(src, ext),
                    path: format!("{}.{ext}", f.base),
                    sum: Some((*size, *crc)),
                });
            }
        }
    }
    if out.is_empty() {
        return Ok(out);
    }
    let have: HashMap<String, u64> = st.list_sized("blobs/")?.into_iter().collect();
    for j in &out {
        let size = j.sum.map_or(0, |s| s.0);
        match have.get(&j.blob) {
            Some(n) if *n == size => {}
            Some(n) => {
                return Err(restore_err(format!(
                    "{} blob [{}] has {n} bytes, the snapshot recorded {size}",
                    plan.at, j.blob
                )))
            }
            None => return Err(restore_err(format!("{} missing blob [{}]", plan.at, j.blob))),
        }
    }
    Ok(out)
}

/// The local storage of a node as the destination of a copy.
pub(crate) struct LocalStore<'a>(pub &'a dyn rdb_format::storage::Storage);

impl ObjectStore for LocalStore<'_> {
    fn put(&self, name: &str, data: &[u8]) -> EsResult<()> {
        Ok(self.0.put_atomic(name, data)?)
    }
    fn get(&self, name: &str) -> EsResult<Option<Vec<u8>>> {
        Ok(Some(self.0.read_all(name)?))
    }
    fn list(&self, prefix: &str) -> EsResult<Vec<String>> {
        Ok(self.0.list(prefix)?)
    }
    fn delete(&self, name: &str) -> EsResult<()> {
        Ok(self.0.delete(name)?)
    }
    fn describe(&self) -> String {
        "local".into()
    }
    fn put_if_absent(&self, _: &str, _: &[u8]) -> EsResult<bool> {
        Err(EsError::new(500, "exception", "not supported by the local storage"))
    }
    fn head(&self, name: &str) -> EsResult<Option<u64>> {
        Ok(self.0.size(name).ok())
    }
    fn buffer_bytes(&self) -> usize {
        PIECE
    }
    /// Into the final name: the file is reachable only through a manifest written after it.
    fn put_stream(&self, name: &str, r: &mut dyn Read, _len: u64) -> EsResult<()> {
        // (it comes in large pieces: they need not be gathered)
        let mut w = self.0.create_small(name)?;
        let mut buf = vec![0u8; PIECE];
        loop {
            let n = r
                .read(&mut buf)
                .map_err(|e| EsError::new(503, "storage_exception", format!("[{name}]: {e}")))?;
            if n == 0 {
                break;
            }
            w.write_all(&buf[..n])?;
        }
        w.finish()?;
        Ok(())
    }
}

/// What [`LocalStore`] reads at once.
const PIECE: usize = 256 << 10;

/// Gives the sums of the files nobody had noted one of, by their paths.
fn copy_files(
    srv: &Server,
    from: &Origin,
    def: &J,
    plan: &Plan,
    jobs: &[Job],
    dst: &dyn ObjectStore,
    stop: &(dyn Fn() -> bool + Sync),
) -> EsResult<HashMap<String, (u64, u32)>> {
    let found: Mutex<HashMap<String, (u64, u32)>> = Mutex::default();
    let limit = limiter(
        srv,
        format!("restore/{}", plan.repo),
        rate(def, "max_restore_bytes_per_sec", None),
    );
    let (threads, _memory) = copiers(srv, dst)?;
    let next = AtomicUsize::new(0);
    let failed: Mutex<Option<EsError>> = Mutex::new(None);
    let lock = || failed.lock().unwrap_or_else(|p| p.into_inner());
    let quit = || stop() || lock().is_some();
    let prefix = if srv.node.get().is_some() { "idx/" } else { "" };
    let work = || {
        let pace = Pace {
            limiter: &limit,
            stop: &quit,
        };
        while let Some(j) = jobs.get(next.fetch_add(1, Ordering::Relaxed)) {
            if quit() {
                return;
            }
            crate::memgov::settle();
            let err = match copy(&|| from(&j.blob), dst, &format!("{prefix}{}", j.path), &pace) {
                Ok(got) if j.sum == Some(got) => continue,
                Ok(got) if j.sum.is_none() => {
                    let mut found = found.lock().unwrap_or_else(|p| p.into_inner());
                    found.insert(j.path.clone(), got);
                    continue;
                }
                Ok(_) => {
                    rdb_common::metrics::METRICS.checksum_failures_total.inc();
                    restore_err(format!(
                        "{} checksum mismatch for blob [{}]: the file in the repository is damaged",
                        plan.at, j.blob
                    ))
                }
                Err(CopyFail::Source(e) | CopyFail::Dest(e)) => {
                    restore_err(format!("{} failed to restore [{}]: {}", plan.at, j.blob, e.reason))
                }
            };
            lock().get_or_insert(err);
            return;
        }
    };
    rdb_common::thread::scope(|s| {
        for _ in 0..threads.min(jobs.len().max(1)) {
            s.spawn(work);
        }
    });
    let e = lock().take();
    match e {
        Some(e) => Err(e),
        None if stop() => Err(restore_err(format!("{} the restore was interrupted", plan.at))),
        None => Ok(found.into_inner().unwrap_or_else(|p| p.into_inner())),
    }
}

// ------------------------------------------------------------------ single node

/// Removes every file of an index that never became visible.
fn remove_local(srv: &Server, uuid: &str) {
    let files = srv.storage.list(uuid);
    let gone = files.and_then(|l| l.iter().try_for_each(|f| srv.storage.delete(f)));
    let _ = gone.and_then(|()| srv.storage.delete(&format!("{NOTES}/{uuid}")));
}

/// Leaves a note of indices that are about to be deleted, for [`sweep_local`]. (A disk that is too full for it gets them
/// deleted all the same.)
pub(crate) fn note_going(srv: &Server, uuids: &[String]) {
    for u in uuids {
        let _ = srv.storage.put_atomic(&format!("{NOTES}/{u}"), b"{}");
    }
}

/// Takes the notes of deleted indices away whose files are gone; the files of the others still have a user.
pub(crate) fn forget_gone(srv: &Server, uuids: &[String]) {
    for u in uuids {
        if srv.storage.list(u).is_ok_and(|l| l.is_empty()) {
            let _ = srv.storage.delete(&format!("{NOTES}/{u}"));
        }
    }
}

/// At the start, with the catalog loaded: removes the files of restores that had not finished, and of deleted indices.
pub fn sweep_local(srv: &Server) -> EsResult<()> {
    let live: HashSet<String> = srv.cat().indices.values().map(|i| i.uuid.clone()).collect();
    for note in srv.storage.list(NOTES).unwrap_or_default() {
        let Some(uuid) = note.rsplit('/').next().filter(|u| !u.is_empty() && !u.contains('.')) else {
            continue;
        };
        if live.contains(uuid) {
            srv.storage.delete(&note)?;
        } else {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "removing the files of an index that was deleted, or whose restore did not finish"; uuid = uuid);
            remove_local(srv, uuid);
        }
    }
    Ok(())
}

/// Files of indices under way; removed unless the restore gets to the end.
struct StagedLocal<'a> {
    srv: &'a Server,
    uuids: Vec<String>,
    done: bool,
}

impl Drop for StagedLocal<'_> {
    fn drop(&mut self) {
        if !self.done {
            crate::memgov::step(|| self.uuids.iter().for_each(|u| remove_local(self.srv, u)));
        }
    }
}

pub(crate) fn run_local(
    srv: &Server,
    from: &Origin,
    def: &J,
    plan: &mut Plan,
    jobs: &[Job],
    global: Option<&mut J>,
) -> EsResult<()> {
    let storage = &srv.storage;
    let mut staged = StagedLocal {
        srv,
        uuids: plan.indices.iter().map(|p| p.meta.uuid.clone()).collect(),
        done: false,
    };
    for u in &staged.uuids {
        storage.put_atomic(&format!("{NOTES}/{u}"), b"{}")?;
    }
    let found = copy_files(srv, from, def, plan, jobs, &LocalStore(&**storage), &|| closing(srv))?;
    for f in plan
        .indices
        .iter_mut()
        .flat_map(|p| &mut p.shards)
        .flat_map(|s| &mut s.1)
    {
        for (ext, size, crc) in &mut f.files {
            if let Some(sum) = found.get(&format!("{}.{ext}", f.base)) {
                (*size, *crc) = *sum;
            }
        }
    }
    plan.last.as_ref().map_or(Ok(()), |last| last(srv))?;
    let mut open = Vec::new();
    for p in &mut plan.indices {
        for (sh, (seq, segs)) in p.shards.iter().enumerate() {
            let manifest = Manifest {
                seq: *seq,
                segs: segs.clone(),
                ..Manifest::default()
            };
            crate::index::write_json(&**storage, &format!("{}/{sh}/manifest.json", p.meta.uuid), &manifest)?;
        }
        let (settings, mapping) = (settings_for(&p.meta)?, std::mem::take(&mut p.meta.mapping));
        let made = || Index::new(&p.target, settings, mapping, storage.clone(), srv.cache.clone());
        let index = crate::memgov::acknowledged(made)?.into_shared();
        srv.open_index(&index).map_err(|e| {
            restore_err(format!(
                "{} index [{}] cannot be opened: {}",
                plan.at, p.target, e.reason
            ))
        })?;
        open.push(index);
    }
    crate::memgov::reserve(plan.room);
    // (what changes the catalog may be ended until it is put in place; nothing from there on)
    crate::memgov::apart(|| register_local(srv, plan, open, &mut staged, global))
}

/// The restored indices get into the catalog, and the cluster-wide part of the snapshot with them: all of it or nothing.
fn register_local(
    srv: &Server,
    plan: &Plan,
    open: Vec<rdb_common::sync::Arc<Index>>,
    staged: &mut StagedLocal,
    global: Option<&mut J>,
) -> EsResult<()> {
    let mut undo = None;
    // (the closed indices these take the place of: their files go when nobody holds them any more)
    let (mut before, mut aliases_before) = (Vec::new(), Vec::new());
    let restored = open.clone();
    {
        let mut cat = srv.cat_mut();
        check_conflicts(srv, plan, &cat)?;
        let taken: Vec<_> = plan
            .indices
            .iter()
            .filter_map(|p| cat.indices.get(&p.target).cloned())
            .collect();
        crate::snapshot::check_not_in_snapshot(srv, &taken)?;
        let streams = cat.meta.entry("data_streams".into()).or_default();
        if let Some((name, _)) = plan.streams.iter().find(|(n, _)| streams.contains_key(n)) {
            return Err(restore_err(format!(
                "{} cannot restore data stream [{name}] because a data stream with the same name already exists",
                plan.at
            )));
        }
        streams.extend(plan.streams.iter().cloned());
        for old in taken {
            for (a, m) in cat.aliases.iter_mut() {
                if let Some(meta) = m.remove(&old.name) {
                    aliases_before.push((a.clone(), old.name.clone(), meta));
                }
            }
            before.push(old);
        }
        cat.aliases.retain(|_, m| !m.is_empty());
        for (p, i) in plan.indices.iter().zip(open) {
            // (they may have changed while the files were copied)
            for (a, _, m) in aliases_before.iter().filter(|x| p.keeps && x.1 == p.target) {
                cat.aliases
                    .entry(a.clone())
                    .or_default()
                    .insert(p.target.clone(), m.clone());
            }
            for (a, m) in p.aliases.iter().filter(|_| !p.keeps) {
                cat.aliases
                    .entry(a.clone())
                    .or_default()
                    .insert(p.target.clone(), m.clone());
            }
            i.listed();
            cat.indices.insert(p.target.clone(), i);
        }
        srv.cat().check_aliases(&cat.aliases)?;
        if let Some(g) = global {
            undo = Some(GlobalUndo::put(&mut cat, g));
        }
        cat.put();
    }
    // from here on the files belong to indices of the catalog
    staged.done = true;
    if let Err(e) = srv.save_catalog() {
        // not durable: taken back, as if it had not happened
        let mut cat = srv.cat_mut();
        if let Some(u) = undo {
            u.back(&mut cat);
        }
        for (p, u) in plan.indices.iter().zip(&staged.uuids) {
            if cat.indices.get(&p.target).is_some_and(|i| i.uuid == *u) {
                cat.indices.remove(&p.target);
                for m in cat.aliases.values_mut() {
                    m.remove(&p.target);
                }
            }
        }
        cat.aliases.retain(|_, m| !m.is_empty());
        for old in before {
            cat.indices.entry(old.name.clone()).or_insert(old);
        }
        for (a, name, meta) in aliases_before {
            cat.aliases.entry(a).or_default().insert(name, meta);
        }
        for (n, _) in &plan.streams {
            if let Some(m) = cat.meta.get_mut("data_streams") {
                m.remove(n);
            }
        }
        cat.put();
        staged.done = false;
        return Err(e);
    }
    for i in &restored {
        i.opened();
    }
    for old in &before {
        old.give_up();
    }
    for u in &staged.uuids {
        let _ = srv.storage.delete(&format!("{NOTES}/{u}"));
    }
    Ok(())
}

// ------------------------------------------------------------------ cluster

fn remove_prefix(st: &dyn ObjectStore, prefix: &str) -> EsResult<()> {
    for n in st.list(prefix)? {
        st.delete(&n)?;
    }
    Ok(())
}

/// The note of a restore in a cluster: what a dead node leaves is found by it, and no node deletes the snapshot
/// while it is there.
pub(crate) fn note(srv: &Server, plan: &Plan) -> EsResult<Option<Claim>> {
    let Some(n) = srv.node.get() else { return Ok(None) };
    let uuids: Vec<&String> = plan.indices.iter().map(|p| &p.meta.uuid).collect();
    let id = util::uuid();
    let note = json!({"state": "IN_PROGRESS", "uuid": id, "indices": uuids, "repository": plan.repo,
        "repository_uuid": plan.repo_uuid, "snapshot": plan.snap});
    Claim::acquire(&n.store, &format!("{NOTES}/{id}.json"), note, &identity(srv), false)?
        .ok_or_else(|| restore_err(format!("{} cannot write into the object store", plan.at)))
        .map(Some)
}

/// Gives `claim` back when the indices are there.
pub(crate) fn run_cluster(
    srv: &Server,
    n: &Node,
    from: &Origin,
    def: &J,
    plan: &Plan,
    jobs: &[Job],
    claim: Claim,
) -> EsResult<Claim> {
    /// The command that makes an index, written from the plan without a copy of it.
    #[derive(serde::Serialize)]
    struct Create<'a> {
        op: &'static str,
        name: &'a str,
        meta: &'a IndexMeta,
        /// (an index is there with its aliases: whatever ends the restore after it)
        aliases: J,
        /// (the names may have been taken since they were looked at)
        #[serde(skip_serializing_if = "Option::is_none")]
        unique: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        views: Option<bool>,
        /// (the closed index whose place it takes)
        #[serde(skip_serializing_if = "Option::is_none")]
        instead: Option<&'a str>,
        /// (it is closed still, or nothing happens)
        #[serde(skip_serializing_if = "Option::is_none")]
        closed: Option<bool>,
        /// (with the aliases it has then)
        #[serde(skip_serializing_if = "Option::is_none")]
        keeps: Option<bool>,
    }
    for p in &plan.indices {
        crate::cluster::check_types(n, &p.meta.mapping)?;
    }
    let whole = n.masters_know(1);
    let unique = n.masters_know(3).then_some(true);
    let views = n.masters_know(4).then_some(true);
    let fifth = n.masters_know(5).then_some(true);
    let uuids: Vec<&String> = plan.indices.iter().map(|p| &p.meta.uuid).collect();
    let mut created: Vec<&RestoreIndex> = Vec::new();
    // (the limit of all aliases together, before anything is made)
    let fits = || {
        let cat = srv.cat();
        let mut all = cat.aliases.clone();
        for p in plan.indices.iter().filter(|p| !p.keeps) {
            all.values_mut().for_each(|m| drop(m.remove(&p.target)));
            for (a, m) in &p.aliases {
                all.entry(a.clone()).or_default().insert(p.target.clone(), m.clone());
            }
        }
        all.retain(|_, m| !m.is_empty());
        cat.check_aliases(&all)
    };
    let res = crate::memgov::guarded(|| {
        fits()?;
        let found = copy_files(srv, from, def, plan, jobs, &*n.store, &|| {
            closing(srv) || claim.check().is_err()
        })?;
        plan.last.as_ref().map_or(Ok(()), |last| last(srv))?;
        for p in &plan.indices {
            for (sh, (seq, segs)) in p.shards.iter().enumerate() {
                let mut segs = segs.clone();
                // (a file whose sum nobody had noted)
                for f in &mut segs {
                    for (ext, size, crc) in f.files.iter_mut().filter(|f| f.2 == 0) {
                        if let Some(sum) = found.get(&format!("{}.{ext}", f.base)) {
                            (*size, *crc) = *sum;
                        }
                    }
                }
                let manifest = Manifest {
                    next: None,
                    term: Some(0),
                    gen: Some(0),
                    seq: *seq,
                    segs,
                    heartbeat_ms: None,
                };
                let text = serde_json::to_vec(&manifest).map_err(|e| restore_err(e.to_string()))?;
                let name = format!("idx/{}/{sh}/manifest-{:010}-{:016}.json", p.meta.uuid, 0, 0);
                n.store.put(&name, &text)?;
            }
        }
        check_conflicts(srv, plan, &srv.cat())?;
        let taken = plan.indices.iter().filter(|p| p.instead.is_some());
        let taken: Vec<_> = taken
            .filter_map(|p| srv.cat().indices.get(&p.target).cloned())
            .collect();
        crate::snapshot::check_not_in_snapshot(srv, &taken)?;
        crate::memgov::reserve(plan.room);
        for p in &plan.indices {
            claim.check()?;
            // (a proposal whose answer is lost may have been applied: the index is looked for on failure)
            created.push(p);
            let create = Create {
                op: "create_index",
                name: &p.target,
                meta: &p.meta,
                aliases: match whole {
                    true if p.keeps && fifth.is_some() => json!({}),
                    true => json!({"set": p.aliases.iter().map(|(a, m)| json!([a, p.target, m])).collect::<Vec<_>>()}),
                    false => J::Null,
                },
                unique,
                views,
                instead: p.instead.as_deref(),
                closed: fifth,
                keeps: fifth.filter(|_| p.keeps),
            };
            let r = crate::memgov::apart(|| n.propose_sync(create))?;
            if crate::cluster::is_own(&r, &p.meta.uuid) {
                // (nothing names the files of the index it took the place of)
                if let Some(old) = &p.instead {
                    crate::cluster::drop_objects(n, vec![old.clone()]);
                }
                continue;
            }
            if let Some(why) = r["error"].as_str() {
                created.pop();
                return Err(restore_err(format!(
                    "{} cannot restore index [{}]: {}",
                    plan.at,
                    p.target,
                    r["reason"].as_str().unwrap_or(why)
                )));
            }
        }
        if !whole && plan.indices.iter().any(|p| !p.aliases.is_empty()) {
            let mut all = crate::api::Aliases::new();
            for p in &plan.indices {
                for (a, m) in &p.aliases {
                    all.entry(a.clone()).or_default().insert(p.target.clone(), m.clone());
                }
            }
            crate::memgov::apart(|| crate::cluster::change_aliases(n, &Default::default(), &all, &[]))?;
        }
        Ok(())
    });
    let Err(e) = res else { return Ok(claim) };
    crate::memgov::step(|| {
        // (a proposal that failed may still be applied later. The deletion of this very index comes after it: once
        // that one is in, the files can go. Otherwise they stay, with the note, for the sweep)
        let mut sure = true;
        for p in created {
            // (the one it took the place of is gone, and this one is whole: it stays. The state is asked, which this node
            // may not have yet)
            if p.instead.is_some() {
                match unknown_of(n, &[&p.meta.uuid]) {
                    Ok(none) if none.is_empty() => continue,
                    Ok(_) => {}
                    Err(_) => {
                        sure = false;
                        continue;
                    }
                }
            }
            let op = json!({"op": "delete_index", "name": p.target, "uuid": p.meta.uuid});
            sure &= n.propose_sync(op).is_ok();
        }
        if !sure {
            claim.abandon();
            return Err(e);
        }
        if let Err(why) = remove_unused(n, &uuids) {
            // (the note stays with the files, for the sweep; the client learns why the restore failed)
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "files of a failed restore could not be removed yet"; error = &why.reason);
            claim.abandon();
        }
        Err(e)
    })
}

/// Removes the objects of those of these indices that the cluster does not have. The state machine is asked: its
/// answer comes after every change proposed before, also one whose own answer was lost, and none comes without a
/// majority of the masters.
fn remove_unused(n: &Node, uuids: &[&String]) -> EsResult<()> {
    for u in unknown_of(n, uuids)? {
        remove_prefix(&*n.store, &format!("idx/{u}/"))?;
    }
    Ok(())
}

/// Those of these indices that the cluster does not have.
fn unknown_of(n: &Node, uuids: &[&String]) -> EsResult<Vec<String>> {
    if uuids.is_empty() {
        return Ok(Vec::new());
    }
    let r = n.propose(json!({"op": "unknown_indices", "uuids": uuids}))?;
    // (masters of an older version do not know the question: the files stay for a later sweep)
    let gone = r["unknown"]
        .as_array()
        .ok_or_else(|| restore_err(format!("the masters do not say which indices there are: {r}")))?;
    Ok(gone.iter().filter_map(|u| u.as_str().map(String::from)).collect())
}

/// Removes what nodes that died in the middle of a restore left in the object store.
pub(crate) fn sweep_cluster(srv: &Server) -> EsResult<()> {
    let Some(n) = srv.node.get() else { return Ok(()) };
    if !n.ready() {
        return Ok(());
    }
    let mut seen = srv.snaps.kv_seen.lock().unwrap_or_else(|p| p.into_inner());
    sweep(&*n.store, &|uuids| remove_unused(n, uuids), &mut seen, Instant::now())
}

/// One thing that cannot be removed does not keep the others: the first error comes back at the end.
/// `seen`: since when what has no heartbeat is there.
fn sweep(
    st: &dyn ObjectStore,
    remove: &dyn Fn(&[&String]) -> EsResult<()>,
    seen: &mut HashMap<String, Instant>,
    now: Instant,
) -> EsResult<()> {
    let mut first = None;
    let mut note = |r: EsResult<()>| {
        if let Err(e) = r {
            first.get_or_insert(e);
        }
    };
    // (keys of the kv module on their way to or from a repository, and notes that cannot be read: what is there for a day
    // has nobody any more)
    let mut mute = Vec::new();
    match st.list("kv-snapshots/") {
        Ok(l) => mute.extend(l),
        Err(e) => note(Err(e)),
    }
    let mut dead = |key: &String| -> EsResult<()> {
        let Some(b) = st.get(key)? else { return Ok(()) };
        let Ok(v) = crate::jsonin::from_slice::<J>(&b) else {
            mute.push(key.clone());
            return Ok(());
        };
        if !repo::is_stale(&v) {
            return Ok(());
        }
        let uuids: Vec<String> = v["indices"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|x| x.as_str().map(String::from))
            .filter(|u| !u.is_empty() && u.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'))
            .collect();
        // first the files, then the note
        remove(&uuids.iter().collect::<Vec<_>>())?;
        repo::remove_dead(st, key, &b).map(drop)
    };
    match st.list(&format!("{NOTES}/")) {
        Ok(l) => l.iter().for_each(|key| note(dead(key))),
        Err(e) => note(Err(e)),
    }
    let old = |t: &String| -> EsResult<()> {
        let of = st.get(t)?.and_then(|b| crate::jsonin::from_slice::<J>(&b).ok());
        match of.is_none_or(|v| repo::is_stale(&v)) {
            true => st.delete(t),
            false => Ok(()),
        }
    };
    match st.list("takeover-") {
        Ok(l) => l.iter().for_each(|t| note(old(t))),
        Err(e) => note(Err(e)),
    }
    let there: HashSet<&String> = mute.iter().collect();
    seen.retain(|k, _| there.contains(k));
    for k in &mute {
        if now.duration_since(*seen.entry(k.clone()).or_insert(now)) > KV_LEFT {
            note(st.delete(k));
        }
    }
    first.map_or(Ok(()), Err)
}

const KV_LEFT: Duration = Duration::from_secs(24 * 3600);

// ------------------------------------------------------------------ global state

/// The objects with the kv keys of a snapshot: name, size, and CRC-32 (snapshots since 1.3 have it).
pub(crate) fn kv_blobs(g: &J) -> Vec<(&str, Option<u64>, Option<u32>)> {
    let g = &g["kv"];
    std::iter::once(g)
        .chain(g["shards"].as_array().into_iter().flatten())
        .filter_map(|b| {
            let crc = b["crc32"].as_u64().and_then(|c| u32::try_from(c).ok());
            Some((b["blob"].as_str()?, b["size_in_bytes"].as_u64(), crc))
        })
        .collect()
}

/// Reads the kv keys of a snapshot once: they are whole, before anything they would replace goes.
fn check_kv(srv: &Server, st: &Store, g: &J) -> EsResult<Vec<crate::snapshot::TempFile>> {
    match (srv.node.get(), srv.kv.get()) {
        (None, None) => return Ok(Vec::new()),
        // (here they are loaded from what was read now; in a cluster every primary reads its own)
        (None, Some(kv)) => return fetch_kv(st, kv, &kv_blobs(g)),
        _ => {}
    }
    for (name, size, crc) in kv_blobs(g) {
        read_kv(st, name, size, crc, || Ok(std::io::sink()))?;
    }
    Ok(Vec::new())
}

fn paths_of(files: &[crate::snapshot::TempFile]) -> Vec<std::path::PathBuf> {
    files.iter().map(|t| t.0.clone()).collect()
}

fn keys_unread(e: std::io::Error) -> EsError {
    restore_err(format!("restoring the kv keys failed: {e}"))
}

/// The keys of the kv module replace those there are, when the snapshot has them and the module is on.
fn restore_kv(srv: &Server, st: &Store, g: &J, keys: &[crate::snapshot::TempFile]) -> EsResult<()> {
    let blobs: Vec<(&str, Option<u32>)> = kv_blobs(g).into_iter().map(|b| (b.0, b.2)).collect();
    if blobs.is_empty() {
        return Ok(());
    }
    match (srv.node.get(), srv.kv.get()) {
        (Some(n), _) => crate::memgov::step(|| crate::kvglue::restore_shards(n, st, &blobs)),
        (None, Some(kv)) => crate::memgov::apart(|| kv.restore(&paths_of(keys)))
            .map(|_| ())
            .map_err(keys_unread),
        (None, None) => Ok(()),
    }
}

/// Loads the keys of these objects into a kv module, in the place of its own.
/// The CRC-32 of each, where it is known, is that of what was read here. `only_look`: nothing is loaded, only whether all
/// could be.
pub(crate) fn load_kv(
    st: &Store,
    kv: &rdb_common::sync::Arc<rdb_kv::Kv>,
    names: &[(&str, Option<u32>)],
    only_look: bool,
) -> EsResult<()> {
    let names: Vec<(&str, Option<u64>, Option<u32>)> = names.iter().map(|(n, crc)| (*n, None, *crc)).collect();
    let files = fetch_kv(st, kv, &names)?;
    if only_look {
        return crate::memgov::apart(|| kv.may_restore(&paths_of(&files))).map_err(keys_unread);
    }
    crate::memgov::apart(|| kv.restore(&paths_of(&files))).map_err(keys_unread)?;
    Ok(())
}

/// Reads an object with kv keys into what `to` makes, anew where the connection breaks on the way, and checks it.
fn read_kv<W: std::io::Write>(
    st: &Store,
    name: &str,
    size: Option<u64>,
    crc: Option<u32>,
    to: impl Fn() -> std::io::Result<W>,
) -> EsResult<()> {
    let mut tries = 0;
    loop {
        let Some((len, r)) = st.open(name)? else {
            return Err(restore_err(format!("missing blob [{name}] with the kv keys")));
        };
        let mut r = crate::objstore::CrcReader {
            inner: r,
            hasher: crc32fast::Hasher::new(),
            len: 0,
        };
        let mut w = to().map_err(keys_unread)?;
        let read = std::io::copy(&mut r, &mut w).and_then(|_| w.flush());
        // (a stream that ends too early is a broken connection, too)
        let why = match read {
            Err(e) => keys_unread(e),
            Ok(()) if r.len < len => keys_unread(std::io::ErrorKind::UnexpectedEof.into()),
            Ok(()) if size.is_some_and(|s| s != r.len) || crc.is_some_and(|c| c != r.hasher.finalize()) => {
                return Err(restore_err(format!("blob [{name}] with the kv keys is damaged")));
            }
            Ok(()) => return Ok(()),
        };
        tries += 1;
        if tries == 5 || crate::objstore::too_late() {
            return Err(why);
        }
        std::thread::sleep(Duration::from_millis(if cfg!(test) { 1 } else { 200 } << tries));
    }
}

/// Reads the objects with kv keys (each with its size and CRC-32, where they are known) into files of the module.
fn fetch_kv(
    st: &Store,
    kv: &rdb_common::sync::Arc<rdb_kv::Kv>,
    names: &[(&str, Option<u64>, Option<u32>)],
) -> EsResult<Vec<crate::snapshot::TempFile>> {
    let mut files = Vec::new();
    for (name, size, crc) in names {
        let tmp = crate::snapshot::TempFile::new(kv, "kv-restore");
        read_kv(st, name, *size, *crc, || std::fs::File::create(&tmp.0))?;
        files.push(tmp);
    }
    Ok(files)
}

/// The documents of the cluster-wide part of a snapshot: section, name, what there is from now on (`None`: nothing).
/// The persistent settings and each kind of document are replaced as a whole, as Elasticsearch does it.
/// `there`: the names a section has now.
fn global_docs(g: &mut J, there: &dyn Fn(&str) -> Vec<String>) -> Vec<(&'static str, String, Option<J>)> {
    let mut docs: Vec<(&'static str, String, Option<J>)> = Vec::new();
    for s in GLOBAL_SECTIONS {
        let J::Object(new) = g[s].take() else { continue };
        let gone = there(s).into_iter().filter(|o| !new.contains_key(o));
        docs.extend(gone.map(|o| (s, o, None)));
        docs.extend(new.into_iter().map(|(k, v)| (s, k, Some(v))));
    }
    let persistent = match g["persistent_settings"].take() {
        J::Null => json!({}),
        v => v,
    };
    if persistent != json!({}) || there("cluster_settings").iter().any(|k| k == "persistent") {
        docs.push(("cluster_settings", "persistent".into(), Some(persistent)));
    }
    docs
}

/// `new`, with the legacy templates there are besides its own.
fn templates_over(new: &crate::templates::Templates, now: &crate::templates::Templates) -> crate::templates::Templates {
    let mut all = new.clone();
    for (k, v) in &now.legacy {
        all.legacy.entry(k.clone()).or_insert_with(|| v.clone());
    }
    all
}

/// What the cluster-wide part of a snapshot has changed in the catalog of a single node.
#[derive(Default)]
struct GlobalUndo {
    /// section, name, before, after
    docs: Vec<(&'static str, String, Option<Arc<J>>, Option<Arc<J>>)>,
    /// before, after
    templates: Option<(crate::templates::Templates, crate::templates::Templates)>,
}

impl GlobalUndo {
    fn put(cat: &mut crate::index::Catalog, g: &mut J) -> GlobalUndo {
        let there = |s: &str| cat.meta.get(s).map_or_else(Vec::new, |m| m.keys().cloned().collect());
        let docs = global_docs(g, &there);
        let mut undo = GlobalUndo::default();
        for (s, k, v) in docs {
            let of = cat.meta.entry(s.into()).or_default();
            let new: Option<Arc<J>> = v.map(Into::into);
            let old = match &new {
                Some(v) => of.insert(k.clone(), v.clone()),
                None => of.remove(&k),
            };
            undo.docs.push((s, k, old, new));
        }
        if let Ok(t) = serde_json::from_value(g["templates"].take()) {
            let all = templates_over(&t, &cat.templates);
            undo.templates = Some((std::mem::replace(&mut cat.templates, all.clone()), all));
        }
        undo
    }

    /// As it was, but for what others have changed since.
    fn back(self, cat: &mut crate::index::Catalog) {
        for (s, k, old, new) in self.docs {
            let of = cat.meta.entry(s.into()).or_default();
            let same = match (of.get(&k), &new) {
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                (a, b) => a.is_none() && b.is_none(),
            };
            match old {
                _ if !same => {}
                Some(old) => drop(of.insert(k, old)),
                None => drop(of.remove(&k)),
            }
        }
        if let Some((old, new)) = self.templates {
            if cat.templates == new {
                cat.templates = old;
            }
        }
    }
}

/// Applies the cluster-wide part of a snapshot in a cluster: all of it is one change.
fn restore_global(srv: &Server, n: &Node, g: &mut J) -> EsResult<()> {
    /// A command of the state of the cluster, written from the parts without copies of them.
    #[derive(serde::Serialize)]
    #[serde(untagged)]
    enum Cmd<'a> {
        Doc {
            op: &'static str,
            section: &'a str,
            name: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            body: Option<&'a J>,
        },
        Templates {
            op: &'static str,
            name: &'static str,
            body: &'a Templates,
            expect: String,
        },
    }
    #[derive(serde::Serialize)]
    struct Many<'a> {
        op: &'static str,
        cmds: Vec<Cmd<'a>>,
    }
    use crate::templates::Templates;
    let docs = global_docs(g, &|s| srv.meta(s).into_keys().collect());
    let templates = serde_json::from_value::<Templates>(g["templates"].take()).ok();
    let over = |t: &Templates| templates.as_ref().map(|new| templates_over(new, t));
    if n.masters_know(2) {
        let state = n.sm.get();
        let all = over(&state.templates);
        let mut cmds: Vec<Cmd> = (docs.iter())
            .map(|(section, name, body)| Cmd::Doc {
                op: if body.is_some() { "meta_put" } else { "meta_delete" },
                section,
                name,
                body: body.as_ref(),
            })
            .collect();
        cmds.extend(all.as_ref().map(|body| Cmd::Templates {
            op: "templates_set",
            name: "",
            body,
            expect: state.templates.digest(),
        }));
        let r = n.propose_sync(Many { op: "many", cmds })?;
        if let Some(why) = r["error"].as_str() {
            return Err(restore_err(format!("the global state was not restored: {why}")));
        }
    } else {
        // (masters of a version before 1.3 take one after the other)
        for (s, k, v) in docs {
            match v {
                Some(v) => srv.meta_put(s, &k, v)?,
                None => drop(srv.meta_delete(s, &k)?),
            }
        }
    }
    // (over those there are by then: here when somebody else has just changed them)
    if over(&n.sm.get().templates).is_some_and(|all| all != n.sm.get().templates) {
        srv.templates_update(|t, _| {
            if let Some(all) = over(t) {
                *t = all;
            }
            Ok(())
        })?;
    }
    Ok(())
}

// ------------------------------------------------------------------ the API

/// A restore that runs on this node.
pub(crate) struct Restoring {
    id: u64,
    pub repo: String,
    /// that of the repository itself, whatever it is called here
    pub repo_uuid: Option<String>,
    pub snap: String,
    /// the indices it makes
    targets: Vec<String>,
}

#[cfg(test)]
impl Restoring {
    pub fn for_test(repo: &str, snap: &str) -> Restoring {
        Restoring {
            id: 0,
            repo: repo.into(),
            repo_uuid: None,
            snap: snap.into(),
            targets: Vec::new(),
        }
    }
}

/// The snapshots that live nodes of the cluster restore from a repository: every restore has a note in the object store.
/// Notes that cannot be read are an error: nobody knows then. `of`: whether it is that one, by its name and its uuid.
pub(crate) fn restored_elsewhere(n: &Node, of: &dyn Fn(&str, Option<&str>) -> bool) -> EsResult<HashSet<String>> {
    let mut all = HashSet::new();
    for k in n.store.list(&format!("{NOTES}/"))? {
        // (none: that restore ended meanwhile)
        let Some(note) = n.store.get(&k)? else { continue };
        let v: J = crate::util::read_back(&note, "the note of a restore")?;
        let text = |k: &str| v[k].as_str();
        if of(text("repository").unwrap_or_default(), text("repository_uuid")) && !repo::is_stale(&v) {
            all.extend(text("snapshot").map(String::from));
        }
    }
    Ok(all)
}

/// Names being restored, so that two restores do not copy into the same name, and the repository stays.
pub(crate) struct Reserved<'a> {
    pub srv: &'a Server,
    pub id: u64,
    pub moved: bool,
}

impl<'a> Reserved<'a> {
    pub(crate) fn new(srv: &'a Server, rname: &str, snap: &str, plan: &Plan) -> EsResult<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let targets: Vec<String> = plan.indices.iter().map(|p| p.target.clone()).collect();
        let mut g = srv.snaps.restores.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(t) = targets.iter().find(|t| g.iter().any(|r| r.targets.contains(t))) {
            return Err(restore_err(format!(
                "{} cannot restore index [{t}] because it is being restored already",
                plan.at
            )));
        }
        g.push(Restoring {
            id,
            repo: rname.to_string(),
            repo_uuid: plan.repo_uuid.clone(),
            snap: snap.to_string(),
            targets,
        });
        Ok(Reserved { srv, id, moved: false })
    }
}

impl Drop for Reserved<'_> {
    fn drop(&mut self) {
        if !self.moved {
            let mut g = self.srv.snaps.restores.lock().unwrap_or_else(|p| p.into_inner());
            g.retain(|r| r.id != self.id);
        }
    }
}

pub fn restore(srv: &Server, req: &Request, rname: &str, snap: &str) -> EsResult<Response> {
    let wait = param_bool(req, "wait_for_completion", false)?;
    let b = body_json(req)?;
    if let Some(o) = b.as_object() {
        if let Some(k) = o.keys().find(|k| !KEYS.contains(&k.as_str())) {
            return Err(EsError::illegal(format!("Unknown parameter {k}")));
        }
    } else if !b.is_null() {
        return Err(EsError::illegal("the request body must be an object"));
    }
    let (st, def) = open(srv, rname)?;
    let missing = || restore_err(format!("[{rname}:{snap}] snapshot does not exist"));
    valid_snapshot_name(rname, snap).map_err(|_| missing())?;
    let info = match repo::read_doc(&*st, snap)? {
        Some(Ok(v)) if repo::in_progress(&v.head) => return Err(missing()),
        Some(Ok(v)) => v,
        Some(Err(e)) => {
            return Err(EsError::new(
                500,
                "snapshot_exception",
                format!("[{rname}:{snap}] the description of the snapshot cannot be read: {e}"),
            ))
        }
        None => return Err(missing()),
    };
    let mut plan = make_plan(srv, rname, snap, &info, &b)?;
    plan.repo_uuid = repo::repo_uuid(&*st).ok().flatten();
    let uuid = info.head["uuid"].clone();
    drop(info);
    // (from here on no deletion of the snapshot begins. All of it may be ended until the indices get into the catalog: what
    // there is of them is removed)
    let mut reserved = Reserved::new(srv, rname, snap, &plan)?;
    let note = note(srv, &plan)?;
    // (one that began before did not see this restore: it ends first, and may have removed the snapshot)
    if !crate::snapshot::readonly(&def) {
        repo::wait_not_deleted(&*st, rname, snap, &identity(srv))?;
    }
    match repo::read_doc(&*st, snap)? {
        Some(Ok(v)) if v.head["uuid"] == uuid => {}
        _ => return Err(missing()),
    }
    let jobs = jobs(&*st, &plan)?;
    if let Some(g) = &plan.global {
        let missing = g["kv"]["missing"].as_array().map_or(0, Vec::len);
        if missing > 0 && !body_bool(&b, "partial", false)? && (srv.node.get().is_some() || srv.kv.get().is_some()) {
            return Err(restore_err(format!(
                "the snapshot does not have the keys of {missing} kv shards: restore it with [partial] to replace the \
                 keys there are by those it has, or without [include_global_state]"
            )));
        }
        if srv.node.get().is_some() || srv.kv.get().is_some() {
            // (that they are whole is seen when they are read: that takes long, and nobody has to wait for it here)
            for (name, size, _) in kv_blobs(g) {
                let len = st.head(name)?;
                if len.is_none() || size.is_some_and(|s| len != Some(s)) {
                    return Err(restore_err(format!("missing blob [{name}] with the kv keys")));
                }
            }
        }
    }
    if wait {
        run(srv, &st, &def, &mut plan, &jobs, note)?;
        crate::memgov::commit();
        let down = wait_started(srv, &plan);
        let names: Vec<&String> = plan.indices.iter().map(|p| &p.target).collect();
        let total: usize = plan.indices.iter().map(|p| p.shards.len()).sum();
        let failed = (plan.failed_shards + down).min(total);
        return ok(json!({"snapshot": {"snapshot": snap, "indices": names,
            "shards": {"total": total, "failed": failed, "successful": total - failed}}}));
    }
    crate::memgov::commit();
    reserved.moved = true;
    let id = reserved.id;
    drop(reserved);
    let job = move |srv: &Server| {
        let _reserved = Reserved { srv, id, moved: false };
        if let Err(e) = crate::memgov::job(|| run(srv, &st, &def, &mut plan, &jobs, note)) {
            warn("a restore failed", &e);
        }
    };
    if let Err(e) = in_background(srv, job) {
        drop(Reserved { srv, id, moved: false });
        return Err(e);
    }
    ok(json!({"accepted": true}))
}

fn run(srv: &Server, st: &Store, def: &J, plan: &mut Plan, jobs: &[Job], note: Option<Claim>) -> EsResult<()> {
    let mut global = plan.global.take();
    let keys = global.as_ref().map_or(Ok(Vec::new()), |g| check_kv(srv, st, g))?;
    plan.room = global.as_ref().map_or(0, crate::util::json_heap);
    if let (Some(kv), false) = (srv.kv.get(), keys.is_empty()) {
        plan.room += kv.restore_needs(&paths_of(&keys)).map_err(keys_unread)?;
    }
    // (whoever reads the error must not begin anew: the names are taken)
    let at = plan.at.clone();
    let half = |mut e: EsError| {
        e.reason = format!("{at} the indices are restored, but the rest is not: {}", e.reason);
        e
    };
    let _note = match (srv.node.get(), note) {
        (Some(n), Some(note)) => {
            let note = run_cluster(srv, n, &from_repo(st), def, plan, jobs, note)?;
            if let Some(g) = &mut global {
                crate::memgov::step(|| restore_global(srv, n, g)).map_err(half)?;
            }
            Some(note)
        }
        _ => {
            run_local(srv, &from_repo(st), def, plan, jobs, global.as_mut())?;
            None
        }
    };
    settle(srv, plan);
    if let Some(g) = &global {
        restore_kv(srv, st, g, &keys).map_err(half)?;
    }
    rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "snapshot restored"; snapshot = plan.at.as_str(), indices = plan.indices.len() as u64);
    Ok(())
}

/// The analyzers of the indices that came get the rules that the sets of synonyms have here and now.
pub(crate) fn settle(srv: &Server, plan: &Plan) {
    for p in &plan.indices {
        let made = srv.cat().indices.get(&p.target).cloned();
        if let Some(i) = made.filter(|i| i.uuid == p.meta.uuid) {
            crate::synsets::settle(srv, &i);
        }
    }
}

/// In a cluster: until the primary copies have started (bounded). The number of those that did not.
fn wait_started(srv: &Server, plan: &Plan) -> usize {
    let Some(n) = srv.node.get() else { return 0 };
    let end = Instant::now() + Duration::from_secs(600);
    loop {
        let (coming, gone) = not_started(&n.sm.get().indices, &plan.indices);
        if coming == 0 || Instant::now() >= end || closing(srv) {
            return coming + gone;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// How many primaries of the restored indices are still to start, and how many never will: their index was deleted.
fn not_started(there: &BTreeMap<String, Arc<IndexMeta>>, restored: &[RestoreIndex]) -> (usize, usize) {
    let (mut coming, mut gone) = (0, 0);
    for p in restored {
        match there.get(&p.target).filter(|im| im.uuid == p.meta.uuid) {
            Some(im) => {
                let up = |r: &&Routing| r.primary.as_ref().is_some_and(|x| r.is_started(x));
                coming += p.shards.len().saturating_sub(im.routing.iter().filter(up).count());
            }
            None => gone += p.shards.len(),
        }
    }
    (coming, gone)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What others have changed since stays.
    #[test]
    fn the_global_state_of_a_restore_that_fails_is_taken_back() {
        let mut cat = crate::index::Catalog::default();
        let old = |cat: &mut crate::index::Catalog, k: &str| {
            let of = cat.meta.entry("pipelines".into()).or_default();
            of.insert(k.into(), Arc::new(json!({"of": k})));
        };
        old(&mut cat, "same");
        old(&mut cat, "gone");
        let before = cat.clone();
        let section = GLOBAL_SECTIONS.iter().find(|s| **s == "pipelines");
        assert!(section.is_some());
        let mut g = json!({"pipelines": {"same": {"new": 1}, "more": {"new": 2}}, "templates": crate::templates::Templates::default(), "persistent_settings": {"a": "1"}});
        let undo = GlobalUndo::put(&mut cat, &mut g);
        assert_eq!(cat.meta["pipelines"].keys().collect::<Vec<_>>(), ["more", "same"]);
        assert_eq!(*cat.meta["cluster_settings"]["persistent"], json!({"a": "1"}));
        cat.meta
            .get_mut("pipelines")
            .unwrap()
            .insert("more".into(), Arc::new(json!({"of": "another"})));
        undo.back(&mut cat);
        assert_eq!(cat.meta["pipelines"]["same"], before.meta["pipelines"]["same"]);
        assert_eq!(cat.meta["pipelines"]["gone"], before.meta["pipelines"]["gone"]);
        assert_eq!(*cat.meta["pipelines"]["more"], json!({"of": "another"}));
        assert!(cat.meta["cluster_settings"].is_empty());
    }

    /// A connection that breaks while the keys of a snapshot are read is made again.
    #[test]
    fn kv_keys_are_read_again_after_a_broken_connection() {
        struct Shaky(AtomicUsize);
        impl ObjectStore for Shaky {
            fn put(&self, _: &str, _: &[u8]) -> EsResult<()> {
                Ok(())
            }
            fn get(&self, _: &str) -> EsResult<Option<Vec<u8>>> {
                Ok(None)
            }
            fn list(&self, _: &str) -> EsResult<Vec<String>> {
                Ok(vec![])
            }
            fn delete(&self, _: &str) -> EsResult<()> {
                Ok(())
            }
            fn describe(&self) -> String {
                "shaky".into()
            }
            fn put_if_absent(&self, _: &str, _: &[u8]) -> EsResult<bool> {
                Ok(true)
            }
            fn head(&self, _: &str) -> EsResult<Option<u64>> {
                Ok(None)
            }
            fn open(&self, n: &str) -> EsResult<Option<(u64, Box<dyn Read + Send>)>> {
                if n == "none" {
                    return Ok(None);
                }
                let left = self.0.load(Ordering::SeqCst);
                self.0.store(left.saturating_sub(1), Ordering::SeqCst);
                let text: &[u8] = if left == 0 { b"the keys" } else { b"the" };
                Ok(Some((8, Box::new(text))))
            }
        }
        let crc = Some(crc32fast::hash(b"the keys"));
        let read = |breaks: usize, crc| {
            let mut out = Vec::new();
            let to = std::cell::RefCell::new(&mut out);
            struct Into<'a, 'b>(std::cell::RefMut<'a, &'b mut Vec<u8>>);
            impl std::io::Write for Into<'_, '_> {
                fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                    self.0.extend_from_slice(b);
                    Ok(b.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }
            let st: Store = std::sync::Arc::new(Shaky(AtomicUsize::new(breaks)));
            let anew = || {
                let mut w = to.borrow_mut();
                w.clear();
                Ok(Into(w))
            };
            let done = read_kv(&st, "k", Some(8), crc, anew);
            done.map(|_| out)
        };
        assert_eq!(read(0, crc).unwrap(), b"the keys");
        assert_eq!(read(4, crc).unwrap(), b"the keys");
        assert!(read(5, crc).is_err());
        assert!(read(0, Some(1)).unwrap_err().reason.contains("damaged"));
    }

    #[test]
    fn a_rename_pattern_of_brackets_is_an_error() {
        let p: Vec<char> = "[".repeat(1_000_000).chars().collect();
        assert!(java_mistake(&p).is_some());
        assert!(java_mistake(&"[a[b[c]]]+".chars().collect::<Vec<_>>()).is_none());
    }

    fn plan_index(target: &str, v: &J) -> EsResult<RestoreIndex> {
        super::plan_index(target, v.to_string().as_bytes())
    }

    fn index_payload(shards: u64, shard_entries: usize, base: &str, ext: &str) -> J {
        let meta = IndexMeta {
            uuid: "u".into(),
            created: 0,
            body: json!({}),
            settings_updates: vec![],
            mapping: Default::default(),
            shards: 1,
            replicas: 0,
            routing: vec![],
            routed: true,
            analysis_version: crate::analysis::VERSION,
            analysis_files: Default::default(),
        };
        let mut meta = serde_json::to_value(meta).unwrap();
        meta["shards"] = json!(shards);
        let shard = json!({"seq": 5, "segs": [{"id": 1, "base": base, "files": [[ext, 3, 7]], "deletes": null}]});
        json!({"meta": meta, "shards": vec![shard; shard_entries], "aliases": {}})
    }

    #[test]
    fn primaries_that_did_not_start_are_counted() {
        let p = plan_index("restored", &index_payload(1, 1, "u/0/seg-00000001", "seg")).unwrap();
        let mut im = p.meta.clone();
        let mut r = Routing {
            primary: Some("n".into()),
            ..Default::default()
        };
        im.routing = vec![r.clone()];
        let list = [p];
        let state = |im: &IndexMeta| [("restored".to_string(), Arc::new(im.clone()))].into();
        assert_eq!(not_started(&state(&im), &list), (1, 0));
        r.started.push("n".into());
        im.routing = vec![r];
        assert_eq!(not_started(&state(&im), &list), (0, 0));
        // it was deleted, or another one has its name
        assert_eq!(not_started(&Default::default(), &list), (0, 1));
        im.uuid = "another".into();
        assert_eq!(not_started(&state(&im), &list), (0, 1));
    }

    #[test]
    fn restore_plan_gives_the_restored_index_its_own_segment_objects() {
        let p = plan_index("restored", &index_payload(1, 1, "u/0/seg-00000001", "seg")).unwrap();
        let base = &p.shards[0].1[0].base;
        assert_eq!(base, &format!("{}/0/seg-00000001", p.meta.uuid));
        assert_ne!(p.meta.uuid, "u");
        assert_eq!(p.sources.get(base).map(String::as_str), Some("u/0/seg-00000001"));
    }

    #[test]
    fn restore_plan_accepts_a_well_formed_index() {
        let mut v = index_payload(2, 2, "u/0/seg-00000001", "seg");
        // one name in two shards is refused
        assert!(plan_index("restored", &v).is_err());
        v["shards"][1]["segs"][0]["base"] = json!("u/1/seg-00000001");
        let p = plan_index("restored", &v).unwrap();
        assert_eq!(p.shards.len(), 2);
        assert_eq!(p.meta.routing.len(), 2);
        assert_ne!(p.meta.uuid, "u", "a restored index gets a fresh uuid");
    }

    #[test]
    fn restore_plan_rejects_forged_metadata_before_any_write() {
        let cases = [
            ("ok", index_payload(4_000_000_000, 1, "u/0/seg-1", "seg")),
            ("ok", index_payload(0, 0, "u/0/seg-1", "seg")),
            ("ok", index_payload(2, 1, "u/0/seg-1", "seg")),
            ("ok", index_payload(1, 1, "../../etc/cron.d/x", "seg")),
            ("ok", index_payload(1, 1, "/abs/seg-1", "seg")),
            ("ok", index_payload(1, 1, "u/0/seg-1", "se/g")),
            ("ok", index_payload(1, 1, "u/0/seg-1", "")),
        ];
        for (target, v) in cases {
            assert!(plan_index(target, &v).is_err(), "{target} {v}");
        }
        let mut v = index_payload(1, 1, "u/0/seg-1", "seg");
        v["shards"][0]["seq"] = json!("x");
        assert!(plan_index("ok", &v).is_err());
        let mut v = index_payload(1, 1, "u/0/seg-1", "seg");
        v["meta"]["replicas"] = json!(100_000);
        assert!(plan_index("ok", &v).is_err());
    }

    fn rename(p: &str, r: &str, name: &str) -> EsResult<String> {
        let b = json!({"rename_pattern": p, "rename_replacement": r});
        Rename::parse(&b)?.unwrap().apply(name)
    }

    #[test]
    fn renaming_follows_java() {
        assert_eq!(rename("(.+)", "restored_$1", "logs").unwrap(), "restored_logs");
        assert_eq!(rename("index_(.+)", "r_$1", "index_7").unwrap(), "r_7");
        // every match is replaced, and a name without a match stays
        assert_eq!(rename("a", "b", "banana").unwrap(), "bbnbnb");
        assert_eq!(rename("x(.)", "$1", "logs").unwrap(), "logs");
        // `$12` is group 1 followed by `2` when there are fewer than 12 groups
        assert_eq!(rename("(l)(o)", "$12", "logs").unwrap(), "l2gs");
        assert_eq!(rename("(?<n>log)", "${n}-x", "logs").unwrap(), "log-xs");
        assert_eq!(rename("s", "\\$", "logs").unwrap(), "log$");
        // an empty match right after another one counts
        assert_eq!(rename("(.*)", "restored_$1", "logs").unwrap(), "restored_logsrestored_");
        assert_eq!(rename("^(.*)$", "r_$1", "logs").unwrap(), "r_logs");
        assert_eq!(rename("", "-", "éa").unwrap(), "-é-a-");
        assert_eq!(rename("a*", "x", "baac").unwrap(), "xbxxcx");
        assert!(rename("(a)", "$2", "a").is_err());
        assert!(rename("(?=a)", "b", "a").is_err());
    }

    #[test]
    fn mistakes_in_a_pattern_are_described_as_by_java() {
        for (p, text) in [
            ("(", "Unclosed group near index 1\n("),
            ("a(b", "Unclosed group near index 3\na(b"),
            (")", "Unmatched closing ')'\n)"),
            ("ab)", "Unmatched closing ')' near index 1\nab)\n ^"),
            ("*", "Dangling meta character '*' near index 0\n*\n^"),
            ("a|+", "Dangling meta character '+' near index 2\na|+\n  ^"),
            ("[a", "Unclosed character class near index 1\n[a\n ^"),
            ("[z-a]", "Illegal character range near index 3\n[z-a]\n   ^"),
            ("{x}", "Illegal repetition\n{x}"),
            ("\\", "Unescaped trailing backslash near index 1\n\\"),
            ("\\j", "Illegal/unsupported escape sequence near index 1\n\\j\n ^"),
        ] {
            let e = compile(p).unwrap_err();
            assert_eq!(
                (e.status, e.typ.as_str(), e.reason.as_str()),
                (400, "pattern_syntax_exception", text)
            );
        }
        for p in [
            "(.+)",
            "a{2,3}?b*+",
            "[]a]",
            "[^\\]x]+",
            "(?i)a",
            "(?:a|b)*",
            "(?<n>x)$",
            "\\Q(\\E",
            "^a",
            "\\p{L}+",
        ] {
            let chars: Vec<char> = p.chars().collect();
            assert_eq!(java_mistake(&chars), None, "{p}");
        }
    }

    #[test]
    fn names_of_restored_indices() {
        for (n, why) in [
            ("RX_a", "must be lowercase"),
            (
                "a b",
                "must not contain the following characters [' ','\"','*',',','/','<','>','?','\\','|']",
            ),
            ("a:b", "must not contain ':'"),
            ("_a", "must not start with '_', '-', or '+'"),
            ("..", "must not be '.' or '..'"),
        ] {
            let e = check_name(n).unwrap_err();
            assert_eq!(e.reason, format!("Invalid index name [{n}], {why}"));
            assert_eq!(e.extra[1].1, n);
        }
        check_name("rx_a").unwrap();
    }

    #[test]
    fn selection_of_indices() {
        let have = ["a1", "a2", "b"];
        let sel = |p: &[&str], ignore| {
            let p: Vec<String> = p.iter().map(|s| s.to_string()).collect();
            select(&have, Some(&p), ignore, true).map(|s| {
                let mut v: Vec<String> = s.into_iter().collect();
                v.sort();
                v
            })
        };
        assert_eq!(sel(&["a*"], false).unwrap(), ["a1", "a2"]);
        assert_eq!(sel(&["*", "-a1"], false).unwrap(), ["a2", "b"]);
        assert_eq!(sel(&["b", "zz"], true).unwrap(), ["b"]);
        assert_eq!(sel(&["zz"], false).unwrap_err().typ, "index_not_found_exception");
        assert!(sel(&["z*"], false).unwrap().is_empty());
        // (the order says nothing)
        assert_eq!(sel(&["*", "-a1", "a*"], false).unwrap(), ["a2", "b"]);
        assert_eq!(sel(&["-a*", "b*"], false).unwrap(), ["b"]);
        assert_eq!(sel(&["-a*"], false).unwrap(), ["b"]);
        assert!(sel(&["_all", "-*"], false).unwrap().is_empty());
        let e = sel(&["*", "-zz"], false).unwrap_err();
        assert_eq!((e.status, e.reason.as_str()), (404, "no such index [zz]"));
        assert_eq!(sel(&["*", "-zz"], true).unwrap().len(), 3);
        let none = select(&have, Some(&["z*".to_string()]), true, false).unwrap_err();
        assert_eq!((none.status, none.reason.as_str()), (404, "no such index [z*]"));
        // (however often it is said)
        let names: Vec<String> = (0..1000).map(|i| format!("i{i}")).collect();
        let many: Vec<&str> = names.iter().map(String::as_str).collect();
        let asked = [vec!["_all".to_string(); 32_768], vec!["i999".to_string(); 32_768]].concat();
        let t = Instant::now();
        assert_eq!(select(&many, Some(&asked), false, true).unwrap().len(), 1000);
        assert!(t.elapsed() < Duration::from_secs(1), "{:?}", t.elapsed());
    }

    /// (`\w` of Java is a letter of ASCII)
    #[test]
    fn the_classes_of_a_rename_pattern_are_those_of_java() {
        let to = |p: &str, name: &str| {
            let r = Rename::parse(&json!({"rename_pattern": p, "rename_replacement": "x"})).unwrap();
            r.unwrap().apply(name).unwrap()
        };
        assert_eq!(to(r"\w+", "журнал-a1"), "журнал-x");
        assert_eq!(to(r"[\w-]+", "журнал-a1"), "журналx");
        assert_eq!((to(r"\d", "٣3"), to(r"\D+", "٣3")), ("٣x".into(), "x3".into()));
        assert_eq!(to(r"\bfoo", "fooж-жfoo"), "xж-жx");
        assert_eq!(to(r"a\\w|\.b", "a.b"), "ax");
    }

    #[test]
    fn settings_that_an_index_may_have_are_not_archived() {
        let of = |k: &str| BTreeMap::from([(k.to_string(), json!("1"))]);
        for k in [
            "index.top_metrics_max_size",
            "index.similarity.default.type",
            "index.creation_date",
            "index.blocks.write",
        ] {
            let mut flat = of(k);
            archive_unknown(&mut flat);
            assert_eq!(flat, of(k));
        }
        let mut flat = of("index.nobody.knows");
        archive_unknown(&mut flat);
        assert_eq!(flat, of("archived.index.nobody.knows"));
    }

    #[test]
    fn a_sweep_goes_on_after_what_it_cannot_remove() {
        let d = std::env::temp_dir().join(format!("sweep-{}", util::new_id()));
        let st = crate::objstore::FsStore::new(&d).unwrap();
        let note = |u: &str| json!({"indices": [u], "run": "r", "heartbeat_ms": 1}).to_string();
        for (n, text) in [
            ("restoring/a.json", note("bad")),
            ("restoring/b.json", note("good")),
            ("restoring/c.json", "x".into()),
            ("takeover-1.json", "x".into()),
            ("kv-snapshots/k", "x".into()),
        ] {
            st.put(n, text.as_bytes()).unwrap();
        }
        let asked = std::cell::RefCell::new(Vec::new());
        let remove = |l: &[&String]| {
            asked.borrow_mut().push(l[0].clone());
            match l[0].as_str() {
                "bad" => Err(restore_err("no")),
                _ => Ok(()),
            }
        };
        let (mut seen, now) = (HashMap::new(), Instant::now());
        assert!(sweep(&st, &remove, &mut seen, now).is_err());
        assert_eq!(*asked.borrow(), ["bad", "good"]);
        let left = || {
            st.list("")
                .unwrap()
                .into_iter()
                .filter(|n| !n.starts_with("takeover-"))
                .collect::<Vec<_>>()
        };
        assert_eq!(left(), ["kv-snapshots/k", "restoring/a.json", "restoring/c.json"]);
        assert!(sweep(&st, &remove, &mut seen, now + KV_LEFT * 2).is_err());
        assert_eq!(left(), ["restoring/a.json"]);
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn a_damaged_global_state_is_known_before_anything_is_done() {
        for bad in [
            json!({"templates": 5}),
            json!({"persistent_settings": [1]}),
            json!({"pipelines": "x"}),
        ] {
            assert!(check_global(&bad).is_err(), "{bad}");
        }
        check_global(&json!({"templates": crate::templates::Templates::default(), "pipelines": {}})).unwrap();
    }

    #[test]
    fn settings_changed_on_restore() {
        let meta = || {
            let mut p = plan_index("i", &index_payload(1, 1, "u/0/seg-1", "seg")).unwrap().meta;
            p.body = json!({"settings": {"index": {"refresh_interval": "5s", "number_of_replicas": 2}}});
            p.settings_updates = vec![json!({"index.max_result_window": 5})];
            p
        };
        let apply = |b: J| {
            let mut m = meta();
            Changes::parse(&b).and_then(|c| c.apply("[r:s/u]", &mut m)).map(|()| m)
        };
        let m = apply(json!({})).unwrap();
        assert_eq!(m.body["settings"]["index.refresh_interval"], "5s");
        assert_eq!(m.body["settings"]["index.max_result_window"], 5);
        let m = apply(json!({"index_settings": {"index.number_of_replicas": 0}, "ignore_index_settings": ["index.refresh_interval"]})).unwrap();
        assert_eq!(m.replicas, 0);
        assert!(m.body["settings"]["index.refresh_interval"].is_null());
        for bad in [
            json!({"index_settings": {"index.number_of_shards": 3}}),
            json!({"index_settings": {"index.sort.field": "x"}}),
            json!({"ignore_index_settings": ["index.number_of_replicas"]}),
            json!({"ignore_index_settings": [1]}),
        ] {
            assert!(apply(bad.clone()).is_err(), "{bad}");
        }
    }
}
