//! The `user_agent` processor: the browser, the system and the device a `User-Agent` header tells of.
//!
//! The expressions are those of uap-core (`data/uap`, see THIRD-PARTY.md), the ones Elasticsearch 9.5.7 has, or of a file
//! in `ingest-user-agent` of the configuration directory. There are some 1,100 of them and the first that matches
//! decides, so most are ruled out without being compiled: a text has to contain certain letters for an expression to
//! match it at all, and one pass over the text finds the expressions whose letters are there.
use crate::error::{EsError, EsResult};
use crate::util::Compiled;
use rdb_common::sync::{Arc, LazyLock, Mutex};
use regex_syntax::hir::{Class, Hir, HirKind};
use serde_json::{Map, Value as J};
use std::collections::HashMap;

static BUILT_IN: &[u8] = include_bytes!("../data/uap/regexes.yaml.gz");

/// The directory of regex files below the configuration directory, as in Elasticsearch.
const DIRECTORY: &str = "ingest-user-agent";

/// What a property may be, in the order an error lists them.
const PROPERTIES: [&str; 5] = ["NAME", "OS", "DEVICE", "ORIGINAL", "VERSION"];

/// A name and its version.
#[derive(Clone, Debug, PartialEq)]
struct Named {
    name: String,
    version: Option<String>,
}

/// What a text says, each part as the first expression that knows it has it.
#[derive(Debug, Default)]
struct Agent {
    browser: Option<Named>,
    os: Option<Named>,
    device: Option<Named>,
}

struct Pattern {
    /// in the syntax of the regex crate
    regex: String,
    /// a second expression, which finds nothing right after one of these characters
    or: Option<(String, String)>,
    name: Option<String>,
    /// what stands for the second to the fifth group
    versions: [Option<String>; 4],
}

/// The expressions of one kind, in their order.
#[derive(Default)]
struct Section {
    patterns: Vec<Pattern>,
    /// those a text may match whatever is in it
    always: Vec<u32>,
    /// the first bytes of the texts (in lower case) one of which has to be there: the whole, and the expression
    starts: HashMap<[u8; START], Vec<(Box<[u8]>, u32)>>,
}

/// Texts that rule out an expression are at least this long.
const START: usize = 3;

pub struct Parser {
    sections: [Section; 3],
}

// ---------------------------------------------------------------------------------------------------------
// the file

/// The value of a line of the file: in quotes of either kind, or as it is.
fn scalar(s: &str) -> Option<String> {
    let s = s.trim();
    let after = |rest: &str| rest.trim_start().is_empty() || rest.trim_start().starts_with('#');
    if let Some(rest) = s.strip_prefix('\'') {
        let (mut out, mut chars) = (String::new(), rest.char_indices().peekable());
        while let Some((i, c)) = chars.next() {
            if c != '\'' {
                out.push(c);
            } else if chars.next_if(|n| n.1 == '\'').is_some() {
                out.push('\'');
            } else {
                return after(&rest[i + 1..]).then_some(out);
            }
        }
        return None;
    }
    if s.starts_with('"') {
        // (its escapes are those of JSON, as far as anyone writes them here)
        let mut end = None;
        let mut escaped = false;
        for (i, c) in s.char_indices().skip(1) {
            match c {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => {
                    end = Some(i);
                    break;
                }
                _ => {}
            }
        }
        let end = end?;
        let text: J = crate::jsonin::from_slice(&s.as_bytes()[..=end]).ok()?;
        return after(&s[end + 1..]).then(|| text.as_str().map(String::from))?;
    }
    // (a value that is a list, a map, a block or a reference is none of these files)
    if s.is_empty() || s.starts_with(['[', '{', '|', '>', '&', '*', '!', '%', '@', '`']) {
        return None;
    }
    let end = s.find(" #").unwrap_or(s.len());
    Some(s[..end].trim_end().to_string())
}

/// The maps in the lists of the file: `name:`, then lines `- key: value` and `key: value`. That is all of YAML such files
/// have.
fn read_file(text: &str) -> Result<HashMap<String, Vec<HashMap<String, String>>>, String> {
    let mut all: HashMap<String, Vec<HashMap<String, String>>> = HashMap::new();
    let mut list: Option<&mut Vec<HashMap<String, String>>> = None;
    for (i, line) in text.lines().enumerate() {
        let line = line.trim_end();
        let bare = line.trim_start();
        if bare.is_empty() || bare.starts_with('#') || matches!(bare, "---" | "...") {
            continue;
        }
        let wrong = || format!("line [{}] is not understood", i + 1);
        let first = bare.strip_prefix("- ").or((bare == "-").then_some(""));
        if bare.len() == line.len() && first.is_none() {
            let name = bare.split(" #").next().unwrap_or(bare).trim_end();
            let name = name.strip_suffix(':').ok_or_else(wrong)?;
            list = Some(all.entry(name.to_string()).or_default());
            continue;
        }
        let list = list.as_mut().ok_or_else(wrong)?;
        if first.is_some() {
            list.push(HashMap::new());
        }
        let entry = first.unwrap_or(bare).trim();
        if entry.is_empty() {
            continue;
        }
        let (key, value) = entry.split_once(':').ok_or_else(wrong)?;
        let value = scalar(value).ok_or_else(wrong)?;
        list.last_mut().ok_or_else(wrong)?.insert(key.trim().to_string(), value);
    }
    Ok(all)
}

/// An expression of Java in the syntax of the regex crate, with the meaning Java gives it: `\d`, `\w`, `\s`, `\b` and
/// "any case" are about ASCII, `.` is no line break of any kind, and `$` may be before the last one.
fn translated(java: &str, any_case: bool) -> Result<String, String> {
    const BREAKS: &str = r"\n\r\x{85}\x{2028}\x{2029}";
    let unknown = |what: &str| format!("[{what}] is not supported in the expression [{java}]");
    let mut out = String::with_capacity(java.len() + 16);
    let mut any_case = any_case;
    let mut rest = java;
    if let Some(r) = rest.strip_prefix("(?i)") {
        (any_case, rest) = (true, r);
    }
    /// The letters of the range `a` to `b` in the other case.
    fn other_case(a: char, b: char) -> impl Iterator<Item = (char, char)> {
        [('a', 'z', -32i32), ('A', 'Z', 32)]
            .into_iter()
            .filter_map(move |(from, to, by)| {
                let (lo, hi) = (a.max(from), b.min(to));
                let moved = |c: char| char::from((c as i32 + by) as u8);
                (lo <= hi).then(|| (moved(lo), moved(hi)))
            })
    }
    let quoted = |c: char| regex_syntax::escape(c.encode_utf8(&mut [0; 4]));
    let class_of = |c: char| {
        Some(match c {
            'd' => "0-9",
            'w' => "0-9A-Za-z_",
            's' => r"\t\n\x0B\f\r ",
            _ => return None,
        })
    };
    // (whether each group that is open is one that keeps its text)
    let mut groups: Vec<bool> = Vec::new();
    let mut chars = rest.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                let e = chars.next().ok_or_else(|| unknown("\\"))?;
                match e {
                    'd' | 'w' | 's' => out.push_str(&format!("[{}]", class_of(e).unwrap_or(""))),
                    'D' | 'W' | 'S' => out.push_str(&format!("[^{}]", class_of(e.to_ascii_lowercase()).unwrap_or(""))),
                    'b' => out.push_str(r"(?-u:\b)"),
                    't' | 'n' | 'r' | 'f' => out.extend(['\\', e]),
                    e if e.is_ascii_alphanumeric() => return Err(unknown(&format!("\\{e}"))),
                    e => out.push_str(&quoted(e)),
                }
            }
            '[' => {
                let not = chars.next_if_eq(&'^').is_some();
                out.push_str(if not { "[^" } else { "[" });
                let mut begun = false;
                loop {
                    let c = chars.next().ok_or_else(|| unknown("["))?;
                    let from = match c {
                        ']' if begun => break,
                        '[' => return Err(unknown("[ in a class")),
                        '&' if chars.peek() == Some(&'&') => return Err(unknown("&&")),
                        '\\' => match chars.next().ok_or_else(|| unknown("\\"))? {
                            e @ ('d' | 'w' | 's') => {
                                out.push_str(class_of(e).unwrap_or(""));
                                begun = true;
                                continue;
                            }
                            't' => '\t',
                            'n' => '\n',
                            'r' => '\r',
                            'f' => '\u{c}',
                            e if e.is_ascii_alphanumeric() => return Err(unknown(&format!("\\{e}"))),
                            e => e,
                        },
                        c => c,
                    };
                    begun = true;
                    let mut to = from;
                    if chars.peek() == Some(&'-') {
                        let mut ahead = chars.clone();
                        ahead.next();
                        match ahead.next() {
                            // (a hyphen before the end, or before a class, is one)
                            None | Some(']' | '\\') => {}
                            Some(end) => {
                                chars = ahead;
                                to = end;
                            }
                        }
                    }
                    if to < from {
                        return Err(unknown(&format!("{from}-{to}")));
                    }
                    let mut add = |a: char, b: char| {
                        out.push_str(&quoted(a));
                        if a != b {
                            out.push('-');
                            out.push_str(&quoted(b));
                        }
                    };
                    add(from, to);
                    if any_case {
                        other_case(from, to).for_each(|(a, b)| add(a, b));
                    }
                }
                out.push(']');
            }
            '(' => {
                let mut keeps = true;
                if chars.next_if_eq(&'?').is_some() {
                    match chars.next() {
                        Some(':') => {
                            keeps = false;
                            out.push_str("(?:");
                        }
                        other => return Err(unknown(&format!("(?{}", other.unwrap_or(' ')))),
                    }
                } else {
                    out.push('(');
                }
                groups.push(keeps);
            }
            ')' => {
                groups.pop();
                out.push(')');
            }
            '.' => out.push_str(&format!("[^{BREAKS}]")),
            '$' if groups.contains(&true) => out.push('$'),
            '$' => out.push_str(&format!(r"(?:\r\n|[{BREAKS}])?$")),
            '*' | '+' | '?' | '}' => {
                out.push(c);
                if chars.peek() == Some(&'+') {
                    return Err(unknown(&format!("{c}+")));
                }
            }
            '^' | '|' | '{' => out.push(c),
            c if any_case && c.is_ascii_alphabetic() => {
                out.push_str(&format!("[{}{}]", c.to_ascii_lowercase(), c.to_ascii_uppercase()))
            }
            c => out.push_str(&quoted(c)),
        }
    }
    Ok(out)
}

/// What is known of the texts an expression matches, in lower case.
struct Known {
    /// all there are, where they are few
    exact: Option<Vec<Vec<u8>>>,
    /// one of these is in each
    needs: Option<Vec<Vec<u8>>>,
}

/// More texts than this are not kept apart.
const FEW: usize = 64;

/// The better of two lists of texts: the one whose shortest is longer.
fn better(a: Option<Vec<Vec<u8>>>, b: Option<Vec<Vec<u8>>>) -> Option<Vec<Vec<u8>>> {
    let shortest = |l: &Vec<Vec<u8>>| l.iter().map(Vec::len).min().unwrap_or(0);
    match (a, b) {
        (Some(a), Some(b)) if shortest(&b) > shortest(&a) => Some(b),
        (Some(a), _) => Some(a),
        (None, b) => b,
    }
}

fn known(h: &Hir) -> Known {
    let exact = |l: Vec<Vec<u8>>| Known {
        needs: Some(l.clone()),
        exact: Some(l),
    };
    const NOTHING: Known = Known {
        exact: None,
        needs: None,
    };
    match h.kind() {
        HirKind::Empty | HirKind::Look(_) => exact(vec![vec![]]),
        HirKind::Literal(l) => exact(vec![l.0.to_ascii_lowercase()]),
        HirKind::Class(Class::Unicode(c)) => {
            let mut all: Vec<Vec<u8>> = Vec::new();
            for r in c.ranges() {
                if r.end() as u32 - r.start() as u32 > 4 || all.len() > 4 {
                    return NOTHING;
                }
                all.extend((r.start()..=r.end()).map(|c| c.to_ascii_lowercase().to_string().into_bytes()));
            }
            all.sort();
            all.dedup();
            exact(all)
        }
        HirKind::Class(_) => NOTHING,
        HirKind::Capture(c) => known(&c.sub),
        HirKind::Repetition(r) => {
            let of = known(&r.sub);
            match (r.min, r.max) {
                (0, Some(1)) => match of.exact {
                    Some(mut l) => {
                        l.push(vec![]);
                        exact(l)
                    }
                    None => NOTHING,
                },
                (0, _) => NOTHING,
                (1, Some(1)) => of,
                _ => Known {
                    exact: None,
                    needs: of.needs,
                },
            }
        }
        HirKind::Concat(parts) => {
            let mut needs = None;
            // the texts that end where the walk is, and whether they begin where the expression does
            let (mut run, mut whole) = (vec![vec![]], true);
            for p in parts {
                let of = known(p);
                match of.exact {
                    Some(l) if l.len() * run.len() <= FEW => {
                        let pairs = run.iter().flat_map(|a| l.iter().map(move |b| [&a[..], b].concat()));
                        run = pairs.collect();
                    }
                    exact => {
                        needs = better(needs, Some(std::mem::replace(&mut run, vec![vec![]])));
                        needs = better(needs, of.needs);
                        whole = false;
                        run = exact.filter(|l| l.len() <= FEW).unwrap_or(run);
                    }
                }
            }
            Known {
                needs: better(needs, Some(run.clone())),
                exact: whole.then_some(run),
            }
        }
        HirKind::Alternation(ways) => {
            let ways: Vec<Known> = ways.iter().map(known).collect();
            let all = |of: fn(&Known) -> &Option<Vec<Vec<u8>>>| {
                let lists: Option<Vec<_>> = ways.iter().map(|w| of(w).clone()).collect();
                lists.map(|l| l.concat())
            };
            Known {
                exact: all(|w| &w.exact).filter(|l| l.len() <= FEW),
                needs: all(|w| &w.needs),
            }
        }
    }
}

impl Section {
    /// `keys`: of the name, and of the versions, in the file.
    fn new(maps: &[HashMap<String, String>], keys: [&str; 5]) -> Result<Section, String> {
        let mut s = Section::default();
        for m in maps {
            let any_case = m.get("regex_flag").is_some_and(|f| f == "i");
            let regex = translated(m.get("regex").ok_or("an entry has no [regex]")?, any_case)?;
            let or = match m.get("or_regex") {
                Some(r) => {
                    let not_after = m.get("or_not_after").cloned().unwrap_or_default();
                    Some((translated(r, any_case)?, not_after))
                }
                None => None,
            };
            let n = s.patterns.len() as u32;
            let mut needs = Some(Vec::new());
            for r in std::iter::once(&regex).chain(or.as_ref().map(|o| &o.0)) {
                let hir = regex_syntax::parse(r).map_err(|e| e.to_string())?;
                needs = needs.zip(known(&hir).needs).map(|(a, b)| [a, b].concat());
            }
            match needs.filter(|l| l.iter().all(|t| t.len() >= START)) {
                Some(l) => {
                    for t in l {
                        let mut start = [0; START];
                        start.copy_from_slice(&t[..START]);
                        s.starts.entry(start).or_default().push((t.into(), n));
                    }
                }
                None => s.always.push(n),
            }
            let [name, versions @ ..] = keys.map(|k| m.get(k).cloned());
            s.patterns.push(Pattern {
                regex,
                or,
                name,
                versions,
            });
        }
        Ok(s)
    }

    /// The expressions `text` may match, in their order. `low`: the text in lower case.
    fn candidates(&self, low: &[u8], look: &dyn Fn() -> EsResult<()>) -> EsResult<Vec<u32>> {
        let mut there = vec![false; self.patterns.len()];
        self.always.iter().for_each(|n| there[*n as usize] = true);
        for (i, w) in low.windows(START).enumerate() {
            if i % (64 << 10) == 0 {
                look()?;
            }
            let Some(l) = <&[u8; START]>::try_from(w).ok().and_then(|w| self.starts.get(w)) else {
                continue;
            };
            for (t, n) in l {
                if !there[*n as usize] && low[i..].starts_with(t) {
                    there[*n as usize] = true;
                }
            }
        }
        Ok((0..there.len() as u32).filter(|n| there[*n as usize]).collect())
    }

    /// What the first expression that knows the text makes of it.
    fn find(&self, text: &str, low: &[u8], look: &dyn Fn() -> EsResult<()>) -> EsResult<Option<Named>> {
        for n in self.candidates(low, look)? {
            look()?;
            if let Some(found) = self.patterns[n as usize].matched(text, look)? {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }
}

impl Pattern {
    /// The groups of the first match, `None` for one that took no part.
    fn groups(&self, text: &str, look: &dyn Fn() -> EsResult<()>) -> EsResult<Option<Vec<Option<String>>>> {
        let compiled = |r: &str| crate::ingest::cached_regex(r).map_err(|e| EsError::illegal(e.to_string()));
        let re = compiled(&self.regex)?;
        let mut found = re.get().captures(text);
        let other;
        let borrowed;
        if let Some((or, not_after)) = &self.or {
            other = compiled(or)?;
            borrowed = other.get();
            let mut from = 0;
            while let Some(c) = borrowed.captures_at(text, from) {
                look()?;
                let at = c.get(0).map_or(0, |m| m.start());
                if text[..at].ends_with(|b| not_after.contains(b)) {
                    from = at + text[at..].chars().next().map_or(1, char::len_utf8);
                    if from > text.len() {
                        break;
                    }
                    continue;
                }
                let first = found.as_ref().and_then(|f| f.get(0)).map(|m| m.start());
                if first.is_none_or(|f| at < f) {
                    found = Some(c);
                }
                break;
            }
        }
        Ok(found.map(|c| c.iter().map(|g| g.map(|m| m.as_str().to_string())).collect()))
    }

    fn matched(&self, text: &str, look: &dyn Fn() -> EsResult<()>) -> EsResult<Option<Named>> {
        let Some(groups) = self.groups(text, look)? else {
            return Ok(None);
        };
        let group = |i: usize| groups.get(i).cloned().flatten();
        let name = match (&self.name, group(1)) {
            (Some(n), Some(g)) => Some(n.replacen("$1", &g, 1)),
            (Some(n), None) => Some(n.clone()),
            (None, g) => g,
        };
        let Some(name) = name else { return Ok(None) };
        // (a part that is not there ends the version)
        let parts = self.versions.iter().enumerate();
        let parts = parts.map(|(i, v)| v.clone().or_else(|| group(i + 2)).unwrap_or_default());
        let version: Vec<String> = parts.take_while(|p| !p.is_empty()).collect();
        let version = (!version.is_empty()).then(|| version.join("."));
        Ok(Some(Named { name, version }))
    }
}

impl Parser {
    fn new(text: &str) -> Result<Parser, String> {
        let file = read_file(text)?;
        let of = |name: &str| file.get(name).map_or(&[][..], Vec::as_slice);
        let parser = Parser {
            sections: [
                Section::new(
                    of("user_agent_parsers"),
                    [
                        "family_replacement",
                        "v1_replacement",
                        "v2_replacement",
                        "v3_replacement",
                        "v4_replacement",
                    ],
                )?,
                Section::new(
                    of("os_parsers"),
                    [
                        "os_replacement",
                        "os_v1_replacement",
                        "os_v2_replacement",
                        "os_v3_replacement",
                        "os_v4_replacement",
                    ],
                )?,
                // (a device has no version)
                Section::new(of("device_parsers"), ["device_replacement", "", "", "", ""])?,
            ],
        };
        if parser.sections.iter().all(|s| s.patterns.is_empty()) {
            return Err("not a valid regular expression file".into());
        }
        Ok(parser)
    }

    fn agent(&self, text: &str, look: &dyn Fn() -> EsResult<()>) -> EsResult<Agent> {
        crate::memgov::made(text.len(), "<ingest>");
        let low = text.as_bytes().to_ascii_lowercase();
        let [browser, os, device] = &self.sections;
        Ok(Agent {
            browser: browser.find(text, &low, look)?,
            os: os.find(text, &low, look)?,
            device: device.find(text, &low, look)?,
        })
    }
}

// ---------------------------------------------------------------------------------------------------------
// the kind of a device

/// Desktop, phone, tablet or robot: by the text itself, then by the names found in it.
fn device_type(text: &str, of: &Agent) -> &'static str {
    const ROBOT: &str = "Robot";
    const TABLET: &str = "Tablet";
    const PHONE: &str = "Phone";
    const DESKTOP: &str = "Desktop";
    let has = |s: &str, words: &[&str]| words.iter().any(|w| s.contains(w));
    let begins = |s: &str, words: &[&str]| words.iter().any(|w| s.starts_with(w));
    // (a letter of a model name, then a number)
    let numbered = |s: &str, words: &[&str]| {
        words.iter().any(|w| {
            s.match_indices(w)
                .any(|(i, _)| s[i + w.len()..].starts_with(|c: char| c.is_ascii_digit()))
        })
    };
    if has(
        text,
        &[
            "Synthetic",
            "Scanner",
            "Crawler",
            "Site24x7",
            "PagePeeker",
            "SpeedCurve",
            "Google Web Preview",
            "SiteChecker",
            "Parser",
        ],
    ) {
        return ROBOT;
    }
    if text.contains("Tablet") {
        return TABLET;
    }
    let robot = |s: &str| {
        has(
            s,
            &[
                "Bot",
                "bot",
                "spider",
                "Spider",
                "Crawler",
                "crawler",
                "AppEngine-Google",
            ],
        )
    };
    let tablet = |s: &str| has(s, &["Tablet", "iPad", "FireOS", "Crosswalk"]);
    let by_os = of.os.as_ref().and_then(|n| {
        let s = n.name.as_str();
        Some(match s {
            _ if robot(s) => ROBOT,
            "Windows" | "Windows NT" | "Linux" | "Fedora" | "Ubuntu" => DESKTOP,
            _ if begins(s, &["Mac OS X", "Chrome OS"]) => DESKTOP,
            "Android" | "Sailfish" => PHONE,
            _ if begins(
                s,
                &["iOS", "Windows Phone", "Firefox OS", "BlackBerry OS", "KaiOS", "Maemo"],
            ) =>
            {
                PHONE
            }
            _ if begins(
                s,
                &[
                    "Windows XP",
                    "Windows 7",
                    "Windows 10",
                    "FreeBSD",
                    "OpenBSD",
                    "Arch Linux",
                    "Solaris",
                    "NetBSD",
                    "SUSE",
                    "SunOS",
                    "BeOS/Haiku",
                ],
            ) =>
            {
                DESKTOP
            }
            _ if tablet(s) => TABLET,
            _ => return None,
        })
    });
    let by_browser = of.browser.as_ref().and_then(|n| {
        let s = n.name.as_str();
        Some(match s {
            _ if robot(s) => ROBOT,
            "Chrome" | "Chromium" | "Edge" | "Firefox" | "IE" | "Maxthon" | "Opera" | "Safari" | "SeaMonkey"
            | "Vivaldi" | "Yandex Browser" => DESKTOP,
            "Chrome Mobile" => PHONE,
            _ if begins(
                s,
                &[
                    "Chrome Mobile iOS",
                    "Firefox Mobile",
                    "Firefox iOS",
                    "Edge Mobile",
                    "Android",
                    "Facebook",
                    "Instagram",
                    "IE Mobile",
                    "BlackBerry WebKit",
                    "OktaMobile",
                    "Sailfish Browser",
                    "Amazon Silk",
                    "Pinterest",
                    "Flipboard",
                ],
            ) =>
            {
                PHONE
            }
            _ if tablet(s) => TABLET,
            _ => return None,
        })
    });
    let by_device = of.device.as_ref().and_then(|n| {
        let s = n.name.as_str();
        let is = tablet(s)
            || s.contains("Kindle")
            || s.contains("Lenovo TB")
            || numbered(s, &["SM-T", "SM-P", "GT-P", "Asus Nexus "]);
        is.then_some(TABLET)
    });
    let found = [by_os, by_browser, by_device];
    [ROBOT, TABLET, PHONE, DESKTOP]
        .into_iter()
        .find(|t| found.contains(&Some(t)))
        .unwrap_or("Other")
}

// ---------------------------------------------------------------------------------------------------------
// the processor

/// Texts are many times the same: what was made of the last ones, up to this many bytes.
const KEPT: usize = 8 << 20;

static AGENTS: LazyLock<Mutex<Compiled<Arc<Agent>, KEPT>>> = LazyLock::new(Default::default);

/// As [`crate::ingest::shrink_regexes`].
pub fn shrink(bytes: usize) -> usize {
    AGENTS.try_lock().map_or(0, |mut c| c.shrink(bytes))
}

fn built_in() -> &'static Parser {
    static IT: LazyLock<Parser> = LazyLock::new(|| {
        use std::io::Read;
        let mut text = String::new();
        // (the file is part of the program, and a test reads all of it)
        let _ = flate2::read::GzDecoder::new(BUILT_IN).read_to_string(&mut text);
        Parser::new(&text).unwrap_or(Parser {
            sections: Default::default(),
        })
    });
    static THERE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    crate::memgov::once(&IT, &THERE, 4 << 20, "<ingest>")
}

/// The parsers of files, each with the time the file was changed.
type Files = HashMap<String, (std::time::SystemTime, Arc<Parser>)>;
static FILES: LazyLock<Mutex<Files>> = LazyLock::new(Default::default);

/// What the processor needs of its definition to search with.
pub enum Of {
    BuiltIn,
    File(Arc<Parser>, String),
}

impl Of {
    fn parser(&self) -> &Parser {
        match self {
            Of::BuiltIn => built_in(),
            Of::File(p, _) => p,
        }
    }
    /// What tells its results from those of another one, and of the same file before it was changed.
    fn key(&self) -> &str {
        match self {
            Of::BuiltIn => "\n", // (the name of a file does not begin with it)
            Of::File(_, k) => k,
        }
    }
}

/// The parser of `regex_file`.
pub fn parser(regex_file: Option<&str>) -> EsResult<Of> {
    let Some(name) = regex_file.filter(|n| *n != "_default_") else {
        return Ok(Of::BuiltIn);
    };
    let missing = || {
        EsError::new(
            400,
            "parse_exception",
            format!("[regex_file] regex file [{name}] doesn't exist (has to exist at node startup)"),
        )
    };
    if !name.ends_with(".yml") || name.contains('/') {
        return Err(missing());
    }
    let path = format!("{DIRECTORY}/{name}");
    let changed = crate::analysis_files::changed(&path).ok_or_else(missing)?;
    let key = || {
        let since = changed.duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
        format!("{name}\n{}\n", since.as_nanos())
    };
    if let Some((t, p)) = FILES.lock().unwrap_or_else(|e| e.into_inner()).get(name) {
        if *t == changed {
            return Ok(Of::File(p.clone(), key()));
        }
    }
    let text = crate::analysis_files::read("regex_file", &path)?;
    let parser = Parser::new(&text).map_err(|e| {
        let why = format!("[regex_file] error parsing regular expression file [{name}]: {e}");
        EsError::new(400, "parse_exception", why)
    })?;
    let parser = Arc::new(parser);
    let mut files = FILES.lock().unwrap_or_else(|e| e.into_inner());
    files.insert(name.to_string(), (changed, parser.clone()));
    Ok(Of::File(parser, key()))
}

/// The properties in a definition: a bit for each of [`PROPERTIES`].
pub fn properties(cfg: &J) -> Result<[bool; 5], String> {
    let Some(list) = cfg.get("properties").and_then(J::as_array) else {
        return Ok([true; 5]);
    };
    let mut on = [false; 5];
    for p in list.iter().filter_map(J::as_str) {
        let i = PROPERTIES.iter().position(|n| *n == p.to_uppercase()).ok_or_else(|| {
            format!(
                "illegal property value [{p}]. valid values are [{}]",
                PROPERTIES.join(", ")
            )
        })?;
        on[i] = true;
    }
    Ok(on)
}

/// What the text says, as the document gets it. `look` is asked from time to time whether to go on.
pub fn details(of: &Of, text: &str, on: [bool; 5], with_type: bool, look: &dyn Fn() -> EsResult<()>) -> EsResult<J> {
    let key = [of.key(), text].concat();
    let kept = AGENTS.lock().ok().and_then(|c| c.get(&key));
    let agent = match kept {
        Some(a) => a,
        None => {
            let a = Arc::new(of.parser().agent(text, look)?);
            let bytes = 512 + key.len();
            // (a text of megabytes would push out all others)
            if bytes < KEPT / 64 {
                if let Ok(mut c) = AGENTS.lock() {
                    c.insert(key, a.clone(), bytes);
                }
            }
            a
        }
    };
    let string = |s: &str| J::String(s.to_string());
    let or_other = |n: &Option<Named>| string(n.as_ref().map_or("Other", |n| &n.name));
    let [name, os, device, original, version] = on;
    let mut out = Map::new();
    if name {
        out.insert("name".into(), or_other(&agent.browser));
    }
    if original {
        out.insert("original".into(), string(text));
    }
    if let Some(of) = agent.os.as_ref().filter(|_| os) {
        let mut o = Map::new();
        o.insert("name".into(), string(&of.name));
        if let Some(v) = &of.version {
            o.insert("version".into(), string(v));
            o.insert("full".into(), J::String(format!("{} {v}", of.name)));
        }
        out.insert("os".into(), J::Object(o));
    }
    if device {
        let mut o = Map::new();
        o.insert("name".into(), or_other(&agent.device));
        if with_type {
            o.insert("type".into(), string(device_type(text, &agent)));
        }
        out.insert("device".into(), J::Object(o));
    }
    if let Some(v) = agent
        .browser
        .as_ref()
        .and_then(|b| b.version.as_ref())
        .filter(|_| version)
    {
        out.insert("version".into(), string(v));
    }
    Ok(J::Object(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn told(text: &str) -> J {
        details(&Of::BuiltIn, text, [true, true, true, false, true], true, &|| Ok(())).unwrap()
    }

    #[test]
    fn agents_are_known() {
        let mac = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) \
                   Chrome/115.0.0.0 Safari/537.36";
        let expected = json!({
            "name": "Chrome", "version": "115.0.0.0",
            "os": {"name": "Mac OS X", "version": "10.15.7", "full": "Mac OS X 10.15.7"},
            "device": {"name": "Mac", "type": "Desktop"},
        });
        assert_eq!(told(mac), expected);
        // (from the cache)
        assert_eq!(told(mac), expected);
        let phone =
            "Mozilla/5.0 (iPhone; CPU iPhone OS 13_1_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) \
                     Version/13.0.1 Mobile/15E148 Safari/604.1";
        assert_eq!(told(phone)["device"], json!({"name": "iPhone", "type": "Phone"}));
        let nothing = json!({"name": "Other", "device": {"name": "Other", "type": "Other"}});
        assert_eq!(told(""), nothing);
        assert_eq!(told("foo bar"), nothing);
    }

    #[test]
    fn a_name_is_not_taken_out_of_an_address() {
        let named = |t: &str| (told(t)["name"].clone(), told(t)["version"].clone());
        assert_eq!(
            named("ChatGPT-User/1.0; +https://openai.com/bot"),
            (json!("ChatGPT-User"), json!("1.0"))
        );
        assert_eq!(named("x (+https://a.example/xxbot)"), (json!("Other"), J::Null));
        // (one further on is found, and the longer name goes before the shorter one)
        assert_eq!(named("x/xxbot,yybot/2.1").0, json!("yybot"));
        assert_eq!(named("(my big robot/3").0, json!("my big robot"));
    }

    #[test]
    fn every_expression_compiles_and_most_are_ruled_out_early() {
        let p = built_in();
        let counts = p.sections.each_ref().map(|s| (s.patterns.len(), s.always.len()));
        assert_eq!(counts.map(|c| c.0), [332, 164, 616]);
        for s in &p.sections {
            assert!(s.always.len() * 8 < s.patterns.len(), "{counts:?}");
            for p in &s.patterns {
                assert!(regex::Regex::new(&p.regex).is_ok(), "{}", p.regex);
            }
        }
    }

    #[test]
    fn expressions_mean_what_java_means() {
        let is = |java: &str, any_case: bool, text: &str| {
            regex::Regex::new(&translated(java, any_case).unwrap())
                .unwrap()
                .is_match(text)
        };
        assert!(is(r"^a\d$", false, "a1") && is(r"^a\d$", false, "a1\n") && !is(r"^a\d$", false, "a1\n\n"));
        assert!(!is(r"^\d$", false, "\u{661}") && !is(r"^\w$", false, "é") && !is("^.$", false, "\u{85}"));
        assert!(is("^sk[a-c]$", true, "SKB") && !is("^sk$", true, "\u{17f}\u{212a}"));
        assert!(is(r"^[\w \-_.]+$", false, "a b-_.") && !is("^[a.]$", false, "b"));
        for java in ["(?=a)", "a++", r"\1", "[a[b]]", "[a&&b]", "(?<!a)b", "["] {
            assert!(translated(java, false).is_err(), "{java}");
        }
    }

    #[test]
    fn files_of_expressions() {
        let text = "# own\nuser_agent_parsers:\n  - regex: '(it''s)/(\\d+)' # so\n    family_replacement: \"a \\\"$1\\\"\"\n\n\
                    device_parsers:\n- regex: plain\n  device_replacement: Plain thing # one\n";
        let p = Parser::new(text).unwrap();
        let a = p.agent("x it's/7 plain", &|| Ok(())).unwrap();
        let named = |name: &str, version: Option<&str>| {
            Some(Named {
                name: name.into(),
                version: version.map(String::from),
            })
        };
        assert_eq!(a.browser, named("a \"it's\"", Some("7")));
        assert_eq!((a.os, a.device), (None, named("Plain thing", None)));
        for wrong in [
            "",
            "x:\n",
            "user_agent_parsers:\n  - name: x\n",
            "user_agent_parsers:\n  - regex: 'x\n",
            "  - regex: x\n",
            "user_agent_parsers:\n  - regex: '('\n",
            "user_agent_parsers: [1]\n",
        ] {
            assert!(Parser::new(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn a_long_text_takes_no_long_time() {
        let started = std::time::Instant::now();
        let text = "Mozilla/xxbot .bot Android; SM-".repeat(20_000);
        let _ = told(&text);
        assert!(started.elapsed() < std::time::Duration::from_secs(60));
    }

    /// The end of a long text is not reached without a look at whether anybody waits for it.
    #[test]
    fn a_long_text_is_looked_through_in_parts() {
        let looks = |bytes: usize| {
            let n = std::cell::Cell::new(0);
            let look = || {
                n.set(n.get() + 1);
                Ok(())
            };
            let p = Parser::new("user_agent_parsers:\n  - regex: '(abcdefgh)/1'\n").unwrap();
            p.agent(&"z".repeat(bytes), &look).unwrap();
            n.get()
        };
        assert!(looks(1 << 20) >= looks(1 << 10) + 15);
    }
}
