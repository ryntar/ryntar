//! The indices options of a request (`ignore_unavailable`, `allow_no_indices`, `expand_wildcards`): what an index
//! expression may name and what its wildcards stand for. Every index-level API has them with defaults of its own, as in
//! Elasticsearch; they are read here once, where a request comes in, and hold for all names it looks up
//! ([`crate::index::Catalog::resolve`]).

use std::cell::Cell;

use crate::error::{EsError, EsResult};
use crate::http::Request;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct IndicesOptions {
    /// a name that is not there is left out
    pub ignore_unavailable: bool,
    /// a wildcard, or the whole expression, may stand for nothing
    pub allow_no_indices: bool,
    /// wildcards stand for open, closed and hidden indices; for neither open nor closed ones: they are plain names
    pub open: bool,
    pub closed: bool,
    pub hidden: bool,
}

impl IndicesOptions {
    /// Every name must be there; a wildcard stands for the open indices that are not hidden.
    pub const STRICT: IndicesOptions = IndicesOptions {
        ignore_unavailable: false,
        allow_no_indices: true,
        open: true,
        closed: false,
        hidden: false,
    };
    /// All indices there are.
    pub const ALL: IndicesOptions = IndicesOptions {
        closed: true,
        hidden: true,
        ..IndicesOptions::STRICT
    };

    pub fn expands(&self) -> bool {
        self.open || self.closed
    }

    /// Whether a wildcard leaves out `name`, which is `hidden`: one that begins with a dot finds hidden names that do.
    pub fn leaves_out(&self, pattern: &str, name: &str, hidden: bool) -> bool {
        hidden && !self.hidden && !(pattern.starts_with('.') && name.starts_with('.'))
    }

    /// `expand_wildcards` as a list of words.
    fn expand(&mut self, words: &[&str]) -> EsResult<()> {
        (self.open, self.closed, self.hidden) = (false, false, false);
        for w in words {
            match *w {
                "open" => self.open = true,
                "closed" => self.closed = true,
                "hidden" => self.hidden = true,
                "all" => (self.open, self.closed, self.hidden) = (true, true, true),
                "none" => (self.open, self.closed, self.hidden) = (false, false, false),
                _ => return Err(EsError::illegal(format!("No valid expand wildcard value [{w}]"))),
            }
        }
        Ok(())
    }

    /// The options of the parameters `param`, the rest as they are here.
    pub fn with<'a>(mut self, param: impl Fn(&str) -> Option<&'a str>) -> EsResult<IndicesOptions> {
        if let Some(e) = param("expand_wildcards") {
            self.expand(&e.split(',').map(str::trim).collect::<Vec<_>>())?;
        }
        let flag = |name: &str, default: bool| param(name).map_or(Ok(default), crate::snapshot::boolean);
        self.ignore_unavailable = flag("ignore_unavailable", self.ignore_unavailable)?;
        self.allow_no_indices = flag("allow_no_indices", self.allow_no_indices)?;
        Ok(self)
    }
}

impl IndicesOptions {
    /// The parameters of a request that say the same.
    pub fn params(&self) -> Vec<(String, String)> {
        let words = [(self.open, "open"), (self.closed, "closed"), (self.hidden, "hidden")];
        let words: Vec<&str> = words.iter().filter(|w| w.0).map(|w| w.1).collect();
        let words = if words.is_empty() {
            "none".into()
        } else {
            words.join(",")
        };
        vec![
            ("ignore_unavailable".into(), self.ignore_unavailable.to_string()),
            ("allow_no_indices".into(), self.allow_no_indices.to_string()),
            ("expand_wildcards".into(), words),
        ]
    }
}

/// What an API does when the request does not say; `None`: it takes no such options.
fn defaults(method: &str, parts: &[&str]) -> Option<IndicesOptions> {
    const STRICT: IndicesOptions = IndicesOptions::STRICT;
    const ALL: IndicesOptions = IndicesOptions::ALL;
    let open_closed = IndicesOptions { closed: true, ..STRICT };
    let lenient = IndicesOptions {
        ignore_unavailable: true,
        ..STRICT
    };
    let some = IndicesOptions {
        allow_no_indices: false,
        ..open_closed
    };
    Some(match (method, parts) {
        // (what looks up documents, or an index to write to, takes a name)
        (_, [_, "_doc" | "_create" | "_update" | "_source" | "_explain" | "_termvectors" | "_bulk" | "_mget", ..]) => {
            return None
        }
        (_, ["_cluster", "health", ..]) => IndicesOptions {
            ignore_unavailable: true,
            ..ALL
        },
        (_, ["_cluster", "state"] | ["_cluster", "state", _]) => ALL,
        (_, ["_cluster", "state", ..]) => lenient,
        (_, [.., "_search_shards"]) => lenient,
        ("GET" | "HEAD", ["_cat", "aliases" | "shards" | "recovery", ..]) => ALL,
        ("GET" | "HEAD", ["_alias" | "_aliases", ..] | [_, "_alias" | "_aliases", ..]) => ALL,
        (_, [.., "_recovery"]) => open_closed,
        (_, ["_cat", "indices", ..]) => open_closed,
        ("PUT" | "POST", [_, "_mapping" | "_settings"] | ["_settings"]) => some,
        ("GET", [.., "_settings"] | [_, "_settings", _]) => open_closed,
        ("PUT" | "DELETE", [_, "_block", _]) => open_closed,
        ("DELETE", [i]) if !i.starts_with('_') || *i == "_all" => open_closed,
        ("PUT", [_]) => return None,
        _ => STRICT,
    })
}

thread_local! {
    static NOW: Cell<Option<IndicesOptions>> = const { Cell::new(None) };
}

/// The options of the request this thread works on, those of a search where there are none.
pub fn now() -> IndicesOptions {
    NOW.with(Cell::get).unwrap_or(IndicesOptions::STRICT)
}

/// The options of the request before, back when it is dropped.
pub struct Within(Option<IndicesOptions>);

impl Drop for Within {
    fn drop(&mut self) {
        NOW.with(|n| n.set(self.0));
    }
}

/// From here on names are looked up with `o`.
pub fn enter(o: IndicesOptions) -> Within {
    Within(NOW.with(|n| n.replace(Some(o))))
}

/// From here on names are looked up with the options of `req`.
pub fn enter_request(req: &Request) -> EsResult<Within> {
    let segments = req.segments();
    let parts: Vec<&str> = segments.iter().map(String::as_str).collect();
    let o = match defaults(&req.method, &parts) {
        Some(d) => d.with(|k| req.param(k))?,
        None => IndicesOptions::STRICT,
    };
    Ok(enter(o))
}

/// The same for one search of `_msearch`, which has a header of its own.
pub fn enter_search(sub: &Request) -> EsResult<Within> {
    Ok(enter(IndicesOptions::STRICT.with(|k| sub.param(k))?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parameters() {
        let o = |l: &[(&str, &'static str)]| {
            let l: Vec<(String, &'static str)> = l.iter().map(|(k, v)| (k.to_string(), *v)).collect();
            IndicesOptions::STRICT.with(move |k| l.iter().find(|(n, _)| n == k).map(|(_, v)| *v))
        };
        assert_eq!(o(&[]).unwrap(), IndicesOptions::STRICT);
        assert_eq!(o(&[("expand_wildcards", "all")]).unwrap(), IndicesOptions::ALL);
        let none = o(&[("expand_wildcards", "open,none")]).unwrap();
        assert!(!none.expands());
        assert!(o(&[("expand_wildcards", "hidden")]).is_ok_and(|o| !o.expands() && o.hidden));
        assert_eq!(
            o(&[("expand_wildcards", "bad")]).unwrap_err().reason,
            "No valid expand wildcard value [bad]"
        );
        assert!(o(&[("ignore_unavailable", "x")]).is_err());
        for o in [IndicesOptions::STRICT, IndicesOptions::ALL, none] {
            let l = o.params();
            let back = IndicesOptions::STRICT.with(|k| l.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str()));
            assert_eq!(back.unwrap(), o);
        }
    }
}
