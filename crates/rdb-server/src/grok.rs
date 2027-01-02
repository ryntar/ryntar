//! Grok: named patterns that expand to regular expressions, with `%{NAME:field:type}` captures.
//!
//! The library is the one of Elasticsearch, without and with the fields of ECS. Patterns look ahead and behind, have groups
//! that are not gone back into and quantifiers that give nothing back. Each is two expressions: one of the `regex` crate
//! without all that, which finds at least what the pattern does, in time in proportion to the text, and the exact one,
//! whose engine tries one way after another and has a limit of steps. What the first one finds counts where the looks at
//! its places agree; else the exact one is asked.
//! A pattern that is not in the library is an error, as in Elasticsearch.

use rdb_common::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::borrow::Cow;
use std::collections::HashMap;

use crate::error::{EsError, EsResult};
use serde_json::{json, Value as J};

/// The patterns by name, a line for each: those Elasticsearch uses by default, and those whose fields are of the Elastic
/// Common Schema (`ecs_compatibility: v1`).
const LEGACY: &str = include_str!("../data/grok/legacy.txt");
const ECS_V1: &str = include_str!("../data/grok/ecs-v1.txt");

/// A capture of a compiled expression: its regex group, the field it sets and the type it converts to.
#[derive(Clone)]
struct Capture {
    group: String,
    field: String,
    typ: Option<String>,
}

pub struct Grok {
    /// finds at least what the pattern does
    quick: crate::util::Groups,
    captures: Vec<Capture>,
    /// whether two captures are of one field
    several: bool,
    looks: Vec<Look>,
    /// where the looks do not say it all
    hard: bool,
    /// the exact pattern; empty: that is the quick one
    exact: String,
    /// for texts up to the lengths of [`STEPS`]
    made: [OnceLock<Result<fancy_regex::Regex, String>>; STEPS.len()],
}

/// The lengths of texts and the steps the exact expression may take for them: each may look at all of the text.
const STEPS: [(usize, usize); 3] = [(4 << 10, 1_000_000), (40 << 10, 100_000), (400 << 10, 10_000)];
/// Memory the ways not tried yet may take.
const WAYS: usize = 24 << 20;
/// So many different looks are made at the places of a match; beyond that the exact expression is asked.
const MOST_LOOKS: usize = 24;

/// A look ahead or behind in a pattern.
struct Look {
    /// the (empty) groups of the quick expression at its places
    groups: Vec<String>,
    /// one character, looked at behind; else what follows
    behind: bool,
    not: bool,
    re: regex::Regex,
}

impl Look {
    fn holds(&self, text: &str, m: &regex::Captures) -> bool {
        self.groups.iter().filter_map(|g| m.name(g)).all(|at| {
            let part = match self.behind {
                true => {
                    let before = text[..at.start()].chars().next_back();
                    &text[at.start() - before.map_or(0, char::len_utf8)..at.start()]
                }
                false => &text[at.start()..],
            };
            let found = (!self.behind || !part.is_empty()) && crate::util::regex_matches(&self.re, part);
            found != self.not
        })
    }
}

/// What a match found: the whole, then each capture.
type Found = ((usize, usize), Vec<Option<(usize, usize)>>);

/// The patterns of a library in their order.
fn listed(ecs: bool) -> impl Iterator<Item = (&'static str, &'static str)> {
    let all = if ecs { ECS_V1 } else { LEGACY };
    all.lines().filter_map(|l| l.split_once(' '))
}

/// Before a group of the library that is never gone back into: [`of_ruby`] knows that going back finds nothing else.
const SURE: &str = "(?#sure)";
/// After one that could be shorter: the text that goes on like a number is for the exact expression.
const WHOLE: &str = "(?#whole)";

/// A pattern of the library, with what [`of_ruby`] need not find out.
fn marked(name: &str, pattern: &'static str) -> Cow<'static, str> {
    if !pattern.contains("(?>") {
        return pattern.into();
    }
    let end = if name == "BASE10NUM" { WHOLE } else { "" };
    (pattern.replace("(?>", &format!("(?>{SURE}")) + end).into()
}

fn library(ecs: bool) -> &'static HashMap<&'static str, Cow<'static, str>> {
    static LIB: [OnceLock<HashMap<&'static str, Cow<'static, str>>>; 2] = [const { OnceLock::new() }; 2];
    LIB[usize::from(ecs)].get_or_init(|| listed(ecs).map(|(k, v)| (k, marked(k, v))).collect())
}

/// `GET /_ingest/processor/grok`.
pub fn patterns(req: &crate::http::Request) -> EsResult<J> {
    let ecs = match req.param("ecs_compatibility") {
        None | Some("disabled") => false,
        Some("v1") => true,
        Some(other) => {
            let of = crate::util::shortened(other);
            return Err(EsError::illegal(format!("unsupported ECS compatibility mode [{of}]")));
        }
    };
    let sorted = req.param("s").map_or(Ok(false), crate::snapshot::boolean)?;
    let mut all: Vec<_> = listed(ecs).collect();
    if sorted {
        all.sort_unstable();
    }
    let all: serde_json::Map<String, J> = all.into_iter().map(|(k, v)| (k.into(), v.into())).collect();
    Ok(json!({"patterns": all}))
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
    /// whether the library is that of [`ECS_V1`]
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
    fn get(&self, name: &str) -> Option<Cow<'a, str>> {
        match self.all.and_then(|a| a.get(name)) {
            Some(J::String(s)) => Some(s.as_str().into()),
            Some(v) => Some(crate::ingest::text(v).into()),
            None => library(self.ecs).get(name).cloned(),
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

/// The end of the group whose inside `s` begins with.
fn group_end(s: &str) -> Option<usize> {
    let (mut open, mut class, mut escaped) = (0usize, 0usize, false);
    for (i, c) in s.char_indices() {
        match c {
            _ if std::mem::take(&mut escaped) => {}
            '\\' => escaped = true,
            '[' => class += 1,
            ']' => class = class.saturating_sub(1),
            '(' if class == 0 => open += 1,
            ')' if class == 0 && open == 0 => return Some(i),
            ')' if class == 0 => open -= 1,
            _ => {}
        }
    }
    None
}

/// An expression of Oniguruma with the syntax of Ruby, as Elasticsearch reads the patterns, for the two engines (see the
/// top). `^` and `$` are the ends of lines, `m` lets the dot take a line break, `\w`, `\d` and `\s` are of ASCII and a class
/// like `[:alpha:]` is not; `(?<name>...)` captures into the field of that name.
#[derive(Default)]
struct Ruby {
    quick: String,
    exact: String,
    captures: Vec<Capture>,
    /// behind, not, the expression, the groups at its places
    looks: Vec<(bool, bool, String, Vec<String>)>,
    places: usize,
    named: usize,
    /// whether a match of the quick one may have to be another
    hard: bool,
    /// flags were set: a look that is made alone would not have them
    flags: bool,
}

impl Ruby {
    fn push(&mut self, s: &str) {
        self.quick.push_str(s);
        self.exact.push_str(s);
    }

    fn look(&mut self, behind: bool, not: bool, re: String) {
        let at = self.looks.iter().position(|l| (l.0, l.1, &l.2) == (behind, not, &re));
        let at = at.unwrap_or_else(|| {
            self.looks.push((behind, not, re, Vec::new()));
            self.looks.len() - 1
        });
        let group = format!("c{}", self.places);
        self.places += 1;
        self.quick.push_str(&format!("(?P<{group}>)"));
        self.looks[at].3.push(group);
    }

    /// A group that only looks; `s` is what comes after the `?`.
    fn looks_at(&mut self, s: &str) -> Result<Option<usize>, String> {
        let kinds = [
            ("<=", true, false),
            ("<!", true, true),
            ("=", false, false),
            ("!", false, true),
        ];
        let Some((sign, behind, not)) = kinds.into_iter().find(|k| s.starts_with(k.0)) else {
            return Ok(None);
        };
        let body = &s[sign.len()..];
        let end = group_end(body).ok_or("end pattern with unmatched parenthesis")?;
        let mut of = Ruby {
            named: self.named,
            ..Ruby::default()
        };
        of.read(&body[..end])?;
        self.exact.push_str(&format!("(?{sign}{})", of.exact));
        // (what a look captures is in the exact one only)
        let alone = !self.flags && !of.flags && !of.hard && of.looks.is_empty() && !of.quick.contains("(?P<");
        let hir = regex_syntax::parse(&format!("(?m){}", of.quick)).ok().filter(|_| alone);
        let one = |h: &regex_syntax::hir::Hir| match h.kind() {
            regex_syntax::hir::HirKind::Class(_) => true,
            regex_syntax::hir::HirKind::Literal(l) => std::str::from_utf8(&l.0).is_ok_and(|s| s.chars().count() == 1),
            _ => false,
        };
        match hir {
            Some(h) if h.properties().look_set().is_empty() && (!behind || one(&h)) => {
                self.look(behind, not, of.quick);
            }
            _ => self.hard = true,
        }
        self.named = of.named;
        self.captures.append(&mut of.captures);
        Ok(Some(sign.len() + end + 1))
    }

    fn read(&mut self, pattern: &str) -> Result<(), String> {
        let name = |s: &str| {
            let end = s.find('>')?;
            let of = |c: char| c.is_ascii_alphanumeric() || "_.[]@".contains(c);
            let ok = s[..end].chars().all(of) && s.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_');
            ok.then_some(end)
        };
        let (mut rest, mut class) = (pattern, 0usize);
        // the places there were where each open group began, and whether a quantifier came right before
        let (mut open, mut counted) = (Vec::new(), false);
        while let Some(c) = rest.chars().next() {
            rest = &rest[c.len_utf8()..];
            let after = std::mem::replace(&mut counted, class == 0 && "*+?".contains(c));
            match c {
                '\\' => {
                    let Some(e) = rest.chars().next() else {
                        self.push("\\");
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
                        'w' | 'd' | 's' | 'h' if class > 0 => self.push(of),
                        'w' | 'd' | 's' | 'h' => self.push(&format!("[{of}]")),
                        // (a class in a class is one in both)
                        'W' | 'D' | 'S' | 'H' => self.push(&format!("[^{of}]")),
                        'Z' if class == 0 => self.push(r"(?:\n?\z)"),
                        '1'..='9' | 'k' | 'g' | 'G' | 'K' if class == 0 => {
                            return Err(format!("[\\{e}] is not supported"));
                        }
                        e => self.push(&format!("\\{e}")),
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
                            self.push(&format!("[{not}{of}]"));
                            rest = after;
                        }
                        None => match rest.find(":]") {
                            Some(end) => {
                                self.push(&format!("[{}", &rest[..end + 2]));
                                rest = &rest[end + 2..];
                            }
                            None => {
                                class += 1;
                                self.push("[");
                            }
                        },
                    }
                }
                '[' => {
                    class += 1;
                    self.push("[");
                    for first in ['^', ']'] {
                        if let Some(r) = rest.strip_prefix(first) {
                            self.push(if first == '^' { "^" } else { r"\]" });
                            rest = r;
                        }
                    }
                }
                ']' if class > 0 => {
                    class -= 1;
                    self.push("]");
                }
                _ if class > 0 => self.push(c.encode_utf8(&mut [0; 4])),
                // (only groups with a name are asked for, and each group costs a search memory)
                '(' if !rest.starts_with('?') => {
                    open.push(self.places);
                    self.push("(?:");
                }
                '(' => {
                    let after = &rest[1..];
                    if let Some(of) = after.strip_prefix('#') {
                        // a comment
                        let end = of.find(')').ok_or("end pattern in group")?;
                        if of[..end] == WHOLE[3..WHOLE.len() - 1] {
                            self.look(false, true, "[0-9.]".into());
                        }
                        rest = &of[end + 1..];
                        continue;
                    }
                    if let Some(n) = self.looks_at(after)? {
                        rest = &after[n..];
                        continue;
                    }
                    open.push(self.places);
                    if let Some(of) = after.strip_prefix('>') {
                        self.quick.push_str("(?:");
                        self.exact.push_str("(?>");
                        self.hard |= !of.starts_with(SURE);
                        rest = of;
                        continue;
                    }
                    if let Some(end) = after.strip_prefix('<').and_then(name) {
                        let group = format!("n{}", self.named);
                        self.named += 1;
                        self.push(&format!("(?P<{group}>"));
                        self.captures.push(Capture {
                            group,
                            field: after[1..=end].to_string(),
                            typ: None,
                        });
                        rest = &after[end + 2..];
                        continue;
                    }
                    self.push("(");
                    let n = after.find([':', ')']).unwrap_or(0);
                    let flags = &after[..n];
                    if n > 0 && flags.bytes().all(|b| b.is_ascii_alphabetic() || b == b'-') {
                        if !flags.bytes().all(|b| b"imx-".contains(&b)) {
                            return Err("undefined group option".into());
                        }
                        self.flags = true;
                        self.push(&format!("?{}", flags.replace('m', "s")));
                        rest = &after[n..];
                        if let Some(r) = rest.strip_prefix(')') {
                            // (no group: the flags are for what follows)
                            open.pop();
                            self.push(")");
                            rest = r;
                        }
                    }
                }
                ')' => {
                    self.push(")");
                    // (of what is repeated only the last places are known)
                    let before = open.pop().unwrap_or(self.places);
                    self.hard |= self.places > before && rest.starts_with(['*', '+', '{']);
                }
                // (one that gives nothing back)
                '+' if after => {
                    self.exact.push('+');
                    self.hard = true;
                    counted = false;
                }
                '?' if after => {
                    self.push("?");
                    counted = false;
                }
                '{' => {
                    let end = rest.find('}').unwrap_or(0);
                    let of = &rest[..end];
                    let number = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
                    let (from, to) = of.split_once(',').unwrap_or((of, ""));
                    match number(from) && number(to) && of.bytes().any(|b| b.is_ascii_digit()) {
                        true if from.is_empty() => {
                            self.push("{0");
                            rest = &rest[from.len()..];
                        }
                        true => self.push("{"),
                        false => self.push(r"\{"),
                    }
                }
                c => self.push(c.encode_utf8(&mut [0; 4])),
            }
        }
        Ok(())
    }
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
        let body = custom
            .get(name)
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
        let mut of = Ruby::default();
        of.push("(?m)");
        of.read(&text)?;
        captures.append(&mut of.captures);
        if captures.len() > MAX_CAPTURES {
            return Err(format!(
                "grok pattern has more than the limit of [{MAX_CAPTURES}] captures"
            ));
        }
        if of.looks.len() > MOST_LOOKS {
            of.hard = true;
            of.looks.clear();
        }
        let quick = crate::util::Groups::new(&of.quick).map_err(|e| e.to_string())?;
        let look = |(behind, not, re, groups): (bool, bool, String, Vec<String>)| {
            let re = match behind {
                true => format!(r"(?m)\A(?:{re})\z"),
                false => format!(r"(?m)\A(?:{re})"),
            };
            let (re, _) = crate::util::regex_and_size(&re).map_err(|e| e.to_string())?;
            Ok::<_, String>(Look {
                groups,
                behind,
                not,
                re,
            })
        };
        let looks = of.looks.into_iter().map(look).collect::<Result<Vec<_>, _>>()?;
        let plain = looks.is_empty() && !of.hard;
        // (the exact one is made of parts of the other)
        let bytes = quick.bytes * if plain { 1 } else { 3 } + looks.len() * (32 << 10);
        let mut seen = std::collections::HashSet::new();
        let several = !captures.iter().all(|c| seen.insert(c.field.clone()));
        let g = Grok {
            quick,
            several,
            captures,
            looks,
            hard: of.hard,
            exact: if plain { String::new() } else { of.exact },
            made: Default::default(),
        };
        if g.hard {
            g.exact(0)?;
        }
        let g = Arc::new(g);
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
            let mut custom = Definitions::new(defs);
            custom.ecs = cfg["ecs_compatibility"] == "v1";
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
        let all = self.quick.names();
        let of = |g: &str| self.captures.iter().find(|c| c.group == g);
        all.filter_map(of).map(|c| c.field.as_str()).next()
    }

    /// The exact expression for texts of `len` bytes.
    fn exact(&self, len: usize) -> Result<&fancy_regex::Regex, String> {
        let Some(i) = STEPS.iter().position(|s| len <= s.0) else {
            return Err(interrupted());
        };
        let make = || {
            let mut b = fancy_regex::RegexBuilder::new(&self.exact);
            b.backtrack_limit(STEPS[i].1).delegate_size_limit(10 << 20);
            b.delegate_dfa_size_limit(2 << 20).build().map_err(|e| e.to_string())
        };
        self.made[i].get_or_init(make).as_ref().map_err(String::clone)
    }

    /// The first match that begins at byte `from` or later. An error ends the request, as the clock does that Elasticsearch
    /// has for it.
    fn find(&self, text: &str, from: usize) -> Option<Found> {
        let m = self.quick.get().captures_at(text, from)?;
        let all = m.get(0)?;
        if !self.hard && self.looks.iter().all(|l| l.holds(text, &m)) {
            let of = |c: &Capture| m.name(&c.group).map(|m| (m.start(), m.end()));
            return Some(((all.start(), all.end()), self.captures.iter().map(of).collect()));
        }
        // (there is none before the one that was found)
        let from = all.start();
        drop(m);
        let re = self.exact(text.len()).unwrap_or_else(|why| give_up(why));
        crate::util::paced(text.len());
        if let Err(e) = crate::memgov::check_room(WAYS, "<ingest>") {
            crate::memgov::raise(e);
        }
        crate::memgov::granted(WAYS);
        let m = crate::util::search(|| re.captures_from_pos(text, from));
        let m = m.unwrap_or_else(|_| give_up(interrupted()))?;
        let all = m.get(0)?;
        let of = |c: &Capture| m.name(&c.group).map(|m| (m.start(), m.end()));
        Some(((all.start(), all.end()), self.captures.iter().map(of).collect()))
    }

    /// Calls `f` with the beginning and the end of every match, one after another as Elasticsearch looks for them: after
    /// an empty one from the next character on, and not from the end of the text.
    pub fn each(&self, text: &str, mut f: impl FnMut(usize, usize) -> EsResult<()>) -> EsResult<()> {
        let mut from = 0;
        while let Some(((start, end), _)) = self.find(text, from) {
            f(start, end)?;
            from = match end > from {
                true => end,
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
        let (_, found) = self.find(text, 0)?;
        let mut all: Vec<_> = (self.captures.iter().zip(found))
            .filter_map(|(c, at)| at.map(|(start, end)| (start, c.field.as_str(), c.typ.as_deref(), &text[start..end])))
            .collect();
        // (a field named more than once has its values in the order of the text)
        let twice = |f: &str| all.iter().filter(|a| a.1 == f).nth(1).is_some();
        if self.several && self.captures.iter().any(|c| twice(&c.field)) {
            all.sort_by_key(|a| a.0);
        }
        Some(all.into_iter().map(|(_, f, t, v)| (f, t, v)).collect())
    }

    /// The fields a match of `text` sets, in capture order; `None` when it does not match.
    /// The error: what is to be a number and is none.
    pub fn captures(&self, text: &str) -> Result<Option<Vec<(String, J)>>, String> {
        let Some(found) = self.texts(text) else {
            return Ok(None);
        };
        let mut out: Vec<(String, J)> = Vec::new();
        for (field, typ, v) in found {
            // (groups in groups: each has the text of those in it)
            crate::memgov::made(v.len() + field.len() + 64, "<ingest>");
            let bad = || match v {
                "" => "empty String".to_string(),
                v => format!("For input string: \"{v}\""),
            };
            let real = || crate::esql::java_f64(v).ok_or_else(bad);
            let value = match typ {
                Some("int") => J::from(v.parse::<i32>().map_err(|_| bad())?),
                Some("long") => J::from(v.parse::<i64>().map_err(|_| bad())?),
                Some("float") => crate::vectors::f32_json(real()? as f32),
                Some("double") => json!(real()?),
                Some("boolean") => J::Bool(v.eq_ignore_ascii_case("true")),
                _ => J::String(v.to_string()),
            };
            match out.iter_mut().find(|(f, _)| f == field) {
                // (a field named more than once has all its values)
                Some((_, J::Array(all))) => all.push(value),
                Some((_, one)) => *one = J::Array(vec![one.take(), value]),
                None => out.push((field.to_string(), value)),
            }
        }
        Ok(Some(out))
    }
}

fn give_up(why: String) -> ! {
    crate::memgov::raise(EsError::new(500, "runtime_exception", why))
}

fn interrupted() -> String {
    "grok pattern matching was interrupted after [1000] ms".into()
}

#[cfg(test)]
mod tests {
    use super::{Definitions, Grok};

    #[test]
    fn patterns_with_large_tables_stay_compiled() {
        let _alone = WHOLE_LIBRARY.lock();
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

    /// Held by what puts more into [`COMPILED`] than it keeps, and by who looks whether something stays there.
    static WHOLE_LIBRARY: rdb_common::sync::Mutex<()> = rdb_common::sync::Mutex::new(());

    /// Each pattern of both libraries is one the `regex` crate takes.
    #[test]
    fn the_whole_library_compiles() {
        let _alone = WHOLE_LIBRARY.lock();
        for ecs in [false, true] {
            let cfg = serde_json::json!({"ecs_compatibility": if ecs { "v1" } else { "disabled" }});
            let defs = Definitions::of(&cfg);
            let all: Vec<&str> = super::listed(ecs).map(|p| p.0).collect();
            assert_eq!(all.len(), if ecs { 363 } else { 320 });
            for name in all {
                let g = Grok::compile(&format!("%{{{name}}}"), &defs);
                assert!(g.is_ok(), "{name}: {}", g.err().unwrap_or_default());
            }
        }
    }

    /// (the answers are those of Elasticsearch 9.5.7)
    #[test]
    fn looks_ahead_and_behind_count() {
        let none = Default::default();
        let show = |p: &str, text: &str| {
            let g = Grok::compile(p, &none).unwrap_or_else(|e| panic!("{p}: {e}"));
            let found = g.captures(text).unwrap();
            found.map(|f| f.into_iter().collect::<serde_json::Map<_, _>>())
        };
        for (p, text, want) in [
            ("%{IP:a}", "1234.5.6.7", ""),
            ("%{IP:a}", "1.2.3.256 9.8.7.6x", r#"{"a":"9.8.7.6"}"#),
            ("%{GREEDYDATA:a}%{INT:b}", "x 123", r#"{"a":"x 12","b":"3"}"#),
            ("%{GREEDYDATA:a}%{NUMBER:b}", "x 12.5", r#"{"a":"x ","b":"12.5"}"#),
            ("%{NUMBER:a}%{INT:b}", "123", ""),
            ("%{TIME:a}", "12:34:567", ""),
            (
                "%{HAPROXYDATE}",
                "09/Dec/2013:12:59:46.633",
                r#"{"haproxy_monthday":"09","haproxy_month":"Dec","haproxy_year":"2013","haproxy_hour":"12","haproxy_minute":"59","haproxy_second":"46","haproxy_time":"12:59:46","haproxy_milliseconds":"633"}"#,
            ),
            ("%{WORD:a} %{WORD:a}", "x y", r#"{"a":["x","y"]}"#),
            ("%{INT:a:int} (?:%{WORD:b}|%{INT:a:int})", "5 7", r#"{"a":5,"b":"7"}"#),
            ("a(?=b)%{DATA:q}$", "abc", r#"{"q":"bc"}"#),
            ("(?<!a)b(?<q>.)", "abxbby", r#"{"q":"b"}"#),
            ("(?:(?<!a)b)+(?<q>.)", "abbc", r#"{"q":"c"}"#),
            ("(?<q>x++)x?y", "xxy", r#"{"q":"xx"}"#),
            ("(?>a|ab)(?<q>c)", "abc ac", r#"{"q":"c"}"#),
            ("(?i)(?<q>X)(?!Y)", "xy xz", r#"{"q":"x"}"#),
            (
                "%{SYSLOGPAMSESSION}",
                "Jul 14 12:17:01 h CRON[8]: pam_unix(cron:s): session closed for user root",
                r#"{"message":"pam_unix(cron:s): session closed for user root","timestamp":"Jul 14 12:17:01","logsource":"h","program":"CRON","pid":"8","pam_module":"pam_unix","pam_caller":"cron:s","pam_session_state":"closed","username":"root"}"#,
            ),
            ("a{%{DATA:q}}", "a{b}", r#"{"q":"b"}"#),
            ("a{,2}(?<q>b) # (?#no)c", "aab # c", r#"{"q":"b"}"#),
        ] {
            let want = Some(want)
                .filter(|w| !w.is_empty())
                .map(|w| crate::jsonin::from_slice(w.as_bytes()).unwrap());
            assert_eq!(show(p, text), want, "{p} of {text}");
        }
        for p in [r"(?<x>a)\k<x>", r"(a)\1", "(?=a", "(?<!a"] {
            assert!(Grok::compile(p, &none).is_err(), "{p}");
        }
    }

    /// The ways of a pattern that has to be tried one after another have a limit, and the request is told of it.
    #[test]
    fn a_pattern_with_too_many_ways_is_interrupted() {
        let g = Grok::compile("(?:a|a|a?)+(?=b)c", &Default::default()).unwrap();
        let text = format!("{}bc", "a".repeat(3_000));
        assert!(g.texts(&text).is_none(), "the quick one finds nothing");
        let g = Grok::compile("(?:a|aa)+b?(?<!b)c", &Default::default()).unwrap();
        let text = format!("{}bc", "a".repeat(3_000));
        let from = std::time::Instant::now();
        let ended = crate::memgov::guarded(|| Ok(g.texts(&text).is_some()));
        assert!(ended.is_err_and(|e| e.reason.contains("was interrupted")));
        assert!(from.elapsed().as_secs() < 20);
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
