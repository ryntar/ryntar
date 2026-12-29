//! What the mapping lets be seen of a document's source: `_source` with `enabled`, `includes` and `excludes`.
//!
//! The index keeps every document whole: the text indices are built from it, a replica gets it, and `store: true` and doc
//! values are read from it. Elasticsearch leaves the rest out of the stored `_source` and has those values elsewhere, so what
//! differs is the room on the disk and not the answers: whoever asks for the source gets it through [`Seg::seen`], [`Seg::source`] is
//! for the index itself.
//!
//! [`Seg::seen`]: crate::index::Seg::seen
//! [`Seg::source`]: crate::index::Seg::source
use crate::error::{EsError, EsResult};
use crate::search::{filter_source, SourceFilter};
use serde_json::{json, Map, Value as J};
use std::borrow::Cow;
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
        let seen = self.of(v.to_string().as_bytes(), None).map(|s| s.contains(&b'0'));
        !seen.unwrap_or(false)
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
