//! What the mapping lets be seen of a document's source: `_source` with `enabled`, `includes` and `excludes`.
//!
//! A document is written whole: the text indices are built from it, a copy may have to take it apart again, and `store: true`
//! and doc values are read from it. Whoever asks for the source gets it through [`Seg::seen`], [`Seg::source`] is for the index
//! itself. A merge then leaves out what is not seen and what nothing reads any more ([`Bare`]), as Elasticsearch does with
//! its `_recovery_source`: mostly the texts, whose indices are merged without them.
//!
//! [`Seg::seen`]: crate::index::Seg::seen
//! [`Seg::source`]: crate::index::Seg::source
use crate::error::{EsError, EsResult};
use crate::mapping::FType;
use crate::search::{filter_source, SourceFilter};
use rdb_common::sync::Mutex;
use serde_json::{json, Map, Value as J};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::OnceLock;

/// `_source` of a mapping.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct KeptSource {
    pub enabled: bool,
    #[serde(default)]
    pub includes: Vec<String>,
    #[serde(default)]
    pub excludes: Vec<String>,
    /// `index.mapping.source.mode: disabled` when the index was made (one that was made before this was carried out
    /// goes on to show what it holds)
    #[serde(default)]
    pub off: bool,
    #[serde(skip)]
    made: OnceLock<EsResult<SourceFilter>>,
}

impl Default for KeptSource {
    fn default() -> Self {
        KeptSource {
            enabled: true,
            includes: Vec::new(),
            excludes: Vec::new(),
            off: false,
            made: OnceLock::new(),
        }
    }
}

/// A flag as mappings have it, `true` or `"true"`.
fn is_true(v: &J) -> bool {
    matches!(v, J::Bool(true)) || v.as_str() == Some("true")
}

impl KeptSource {
    /// `_source` of a mapping that [`crate::mapcheck`] has passed.
    pub fn read(v: &J) -> EsResult<KeptSource> {
        let names = |k: &str| -> Vec<String> {
            let one = |x: &J| x.as_str().map_or_else(|| x.to_string(), String::from);
            v[k].as_array().into_iter().flatten().map(one).collect()
        };
        let made = KeptSource {
            enabled: v.get("enabled").is_none_or(is_true),
            includes: names("includes"),
            excludes: names("excludes"),
            off: false,
            made: OnceLock::new(),
        };
        made.filter()?;
        Ok(made)
    }

    /// Whether documents have a source that is seen.
    pub fn is_there(&self) -> bool {
        self.enabled && !self.off
    }

    /// Whether the source is seen as it was written.
    pub fn is_whole(&self) -> bool {
        self.is_there() && self.includes.is_empty() && self.excludes.is_empty()
    }

    fn filter(&self) -> EsResult<&SourceFilter> {
        let made = self
            .made
            .get_or_init(|| SourceFilter::of(self.includes.clone(), self.excludes.clone()));
        made.as_ref().map_err(Clone::clone)
    }

    /// What is seen of a source, `{}` if there is none for the mapping. `within`: the path of the nested object that it is the
    /// source of.
    pub fn of<'a>(&self, raw: &'a [u8], within: Option<&str>) -> EsResult<Cow<'a, [u8]>> {
        if self.is_whole() {
            return Ok(Cow::Borrowed(raw));
        }
        if !self.is_there() {
            return Ok(Cow::Borrowed(b"{}"));
        }
        let mut v: J = crate::util::read_back(raw, "the source of a document")?;
        let names: Vec<&str> = within.into_iter().flat_map(|p| p.split('.')).collect();
        for n in names.iter().rev() {
            v = json!({ *n: v });
        }
        let mut seen = filter_source(&v, self.filter()?).unwrap_or_else(|| J::Object(Map::new()));
        for n in names {
            seen = seen[n].take();
        }
        if !seen.is_object() {
            seen = J::Object(Map::new());
        }
        Ok(Cow::Owned(crate::util_fmt::to_vec(&seen)))
    }

    /// Whether a value at `path` is not seen.
    pub fn hides(&self, path: &str) -> bool {
        let mut v = json!(0);
        for n in path.split('.').rev() {
            v = json!({ n: v });
        }
        fn has(v: &J) -> bool {
            match v {
                J::Object(o) => o.values().any(has),
                v => v.is_number(),
            }
        }
        let text = v.to_string();
        let seen = self.of(text.as_bytes(), None);
        let seen = seen.and_then(|s| crate::util::read_back(&s, "the source of a document"));
        !seen.is_ok_and(|v| has(&v))
    }

    /// An error where a request names fields of the source that the mapping says is not there.
    pub fn check_filter(&self, asked: &SourceFilter, index: &str) -> EsResult<()> {
        if self.is_there() || !matches!(asked, SourceFilter::Filter { .. }) {
            return Ok(());
        }
        Err(EsError::illegal(format!(
            "unable to fetch fields from _source field: _source is disabled in the mappings for index [{index}]"
        )))
    }

    /// The change of `_source` by an update of the mapping: only turning it off is one that can be made.
    pub fn changed(&self, mut to: KeptSource) -> EsResult<KeptSource> {
        to.off = self.off;
        let mut why = String::new();
        let list = |l: &[String]| format!("[{}]", l.join(", "));
        if !self.enabled && to.enabled {
            why.push_str("\n\tCannot update parameter [enabled] from [false] to [true]");
        }
        for (name, was, now) in [
            ("includes", &self.includes, &to.includes),
            ("excludes", &self.excludes, &to.excludes),
        ] {
            if was != now {
                why.push_str(&format!(
                    "\n\tCannot update parameter [{name}] from [{}] to [{}]",
                    list(was),
                    list(now)
                ));
            }
        }
        match why.is_empty() {
            true => Ok(to),
            false => Err(EsError::illegal(format!(
                "Mapper for [_source] conflicts with existing mapper:{why}"
            ))),
        }
    }

    /// As `_mapping` prints it; `None`: nothing differs from what a mapping without it says.
    pub fn shown(&self) -> Option<J> {
        let mut m = Map::new();
        if !self.enabled {
            m.insert("enabled".into(), J::Bool(false));
        }
        for (k, l) in [("includes", &self.includes), ("excludes", &self.excludes)] {
            if !l.is_empty() {
                m.insert(k.into(), json!(l));
            }
        }
        (!m.is_empty()).then_some(J::Object(m))
    }
}

/// What is still read of the values at a path that are not seen.
#[derive(Clone, Copy, PartialEq)]
enum Read {
    /// nothing: they are in the indexes of text fields
    Nothing,
    /// strings of so many characters, by doc values of keywords (longer ones are ignored)
    UpTo(usize),
    /// all that is there and under it
    All,
}

/// Takes out of sources what the mapping does not let be seen and nothing in the index reads.
pub struct Bare {
    kept: KeptSource,
    read: HashMap<String, Read>,
    hidden: Mutex<HashMap<String, bool>>,
}

impl Bare {
    pub fn of(mapping: &crate::mapping::Mapping) -> Bare {
        let mut read: HashMap<String, Read> = HashMap::new();
        for f in mapping.fields.values().filter(|f| f.alias_of.is_none()) {
            let plain = !f.is_stored() && f.given == crate::mapping::Given::Value;
            let by = match &f.ty {
                t if t.is_text() && plain => Read::Nothing,
                FType::Keyword { .. } if plain && f.declared.is_none() && f.normalizer.is_none() => {
                    Read::UpTo(f.longest())
                }
                _ => Read::All,
            };
            for path in std::iter::once(&f.source_path).chain(&f.copy_from) {
                let had = read.get(path).copied().unwrap_or(Read::Nothing);
                let both = match (had, by) {
                    (Read::All, _) | (_, Read::All) => Read::All,
                    (Read::UpTo(a), Read::UpTo(b)) => Read::UpTo(a.max(b)),
                    (Read::Nothing, x) | (x, Read::Nothing) => x,
                };
                read.insert(path.clone(), both);
            }
        }
        Bare {
            kept: mapping.source.clone(),
            read,
            hidden: Mutex::new(HashMap::new()),
        }
    }

    fn hides(&self, path: &str) -> bool {
        if !self.kept.is_there() {
            return true;
        }
        let mut known = self.hidden.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(h) = known.get(path) {
            return *h;
        }
        let h = self.kept.hides(path);
        // (names nobody mapped may be without end)
        if known.len() < 10_000 {
            known.insert(path.to_string(), h);
        }
        h
    }

    /// Whether a value at `path` is to go.
    fn goes(&self, v: &J, path: &str) -> bool {
        let read = match self.read.get(path) {
            None | Some(Read::Nothing) => true,
            Some(Read::UpTo(n)) => v.as_str().is_some_and(|s| s.chars().nth(*n).is_some()),
            Some(Read::All) => false,
        };
        read && self.hides(path)
    }

    /// Takes out of `v`, the value at `path`, what goes; whether nothing of it is left.
    fn thin(&self, v: &mut J, path: &str) -> bool {
        match v {
            J::Object(m) => {
                let had = !m.is_empty();
                m.retain(|k, x| {
                    let own = match path {
                        "" => k.clone(),
                        p => format!("{p}.{k}"),
                    };
                    // (a name with a dot in it is read in more than one way)
                    let whole = k.contains('.')
                        || self.read.get(&own) == Some(&Read::All)
                        || (path.is_empty() && k.as_str() == crate::semantic::KEY);
                    whole || !self.thin(x, &own)
                });
                // (an object that is seen without its fields stays)
                had && m.is_empty() && !self.kept.is_there()
            }
            J::Array(l) => {
                let had = !l.is_empty();
                l.retain_mut(|x| x.is_object() || !self.thin(x, path));
                for x in l.iter_mut().filter(|x| x.is_object()) {
                    self.thin(x, path);
                }
                had && l.is_empty()
            }
            v => self.goes(v, path),
        }
    }

    /// The source without them; `within`: the path of the nested object that it is the source of.
    pub fn strip<'a>(&self, raw: &'a [u8], within: Option<&str>) -> EsResult<Cow<'a, [u8]>> {
        let mut v: J = crate::util::read_back(raw, "the source of a document")?;
        self.thin(&mut v, within.unwrap_or(""));
        let left = crate::util_fmt::to_vec(&v);
        // (what is seen is what counts)
        if self.kept.is_there() && self.kept.of(&left, within)? != self.kept.of(raw, within)? {
            return Ok(Cow::Borrowed(raw));
        }
        Ok(Cow::Owned(left))
    }
}

/// Whether the settings of an index turn the source off.
pub fn is_off(settings: &crate::mapping::Settings) -> bool {
    let mode = settings.raw.get("index.mapping.source.mode").and_then(J::as_str);
    mode.is_some_and(|m| m.eq_ignore_ascii_case("disabled"))
}

/// `_routing.required` of a mapping, where it is given.
pub fn routing_required(m: &J) -> Option<bool> {
    m.get("_routing")?.get("required").map(is_true)
}

/// The error of a request for a document without the routing the mapping requires.
pub fn no_routing(index: &str, id: &str) -> EsError {
    let mut e = EsError::new(
        400,
        "routing_missing_exception",
        format!("routing is required for [{index}]/[{id}]"),
    );
    e.extra.push(("index".into(), J::String(index.to_string())));
    e
}
