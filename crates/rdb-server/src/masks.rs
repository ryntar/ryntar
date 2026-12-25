//! The names and patterns of a `_source` filter.
//!
//! Each member of each document of an answer is compared with all of them. A few are looked at one after another. Of many
//! the names are looked up, and the patterns are one automaton, made once for the request, that reads a path once
//! whatever their number is: so does Elasticsearch, and like there a filter whose automaton gets too large is refused.
use crate::error::{EsError, EsResult};
use cdb_common::sync::Mutex;
use regex_automata::hybrid::dfa::{Cache, DFA};
use regex_automata::{Anchored, Input};
use std::sync::Arc;

/// So many masks are compared one after another.
const FEW: usize = 32;
/// The most patterns of a filter, and the bytes of all of them.
const MOST: usize = 4_096;
const MOST_BYTES: usize = 256 << 10;
/// What the states of an automaton may take, for each thread. It is made as paths need it, and begun anew where it is
/// full: a few times.
const STATES: usize = 8 << 20;
const ANEW: usize = 3;

/// The includes or the excludes of a filter.
#[derive(Clone, Default)]
pub struct Masks {
    /// in order, if there are many
    all: Vec<String>,
    many: Option<Arc<Many>>,
}

struct Many {
    /// the patterns, and those of them with a `*`
    any: Patterns,
    star: Patterns,
}

#[derive(Default)]
struct Patterns {
    dfa: Option<DFA>,
    caches: Mutex<Vec<Cache>>,
}

impl std::fmt::Debug for Masks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.all.fmt(f)
    }
}

/// The includes and the excludes of a filter.
pub fn pair(includes: Vec<String>, excludes: Vec<String>) -> EsResult<(Masks, Masks)> {
    let n = includes.iter().chain(&excludes).filter(|p| p.contains('*')).count();
    if n > MOST {
        return Err(EsError::illegal(format!(
            "[_source] has [{n}] patterns, the most is [{MOST}]"
        )));
    }
    let many = includes.len() + excludes.len() > FEW;
    Ok((Masks::new(includes, many)?, Masks::new(excludes, many)?))
}

fn too_complex() -> EsError {
    EsError::new(
        400,
        "too_complex_to_determinize_exception",
        "Determinizing automaton for the patterns of [_source] would require too many states",
    )
}

impl Patterns {
    fn new<'a>(patterns: impl Iterator<Item = &'a String> + Clone) -> EsResult<Patterns> {
        let bytes: usize = patterns.clone().map(String::len).sum();
        if bytes == 0 {
            return Ok(Patterns::default());
        }
        if bytes > MOST_BYTES {
            return Err(too_complex());
        }
        let mut source = String::from("(?:");
        for (i, p) in patterns.enumerate() {
            if i > 0 {
                source.push('|');
            }
            for part in p.split_inclusive(['*', '?']) {
                let (text, end) = match part.as_bytes().last() {
                    Some(b'*') => (&part[..part.len() - 1], ".*"),
                    Some(b'?') => (&part[..part.len() - 1], "."),
                    _ => (part, ""),
                };
                source.push_str(&regex::escape(text));
                source.push_str(end);
            }
        }
        source.push_str(")\\z");
        // (of bytes, as `util::wildcard`)
        let syntax = regex_automata::util::syntax::Config::new()
            .unicode(false)
            .utf8(false)
            .dot_matches_new_line(true);
        let nfa = regex_automata::nfa::thompson::Config::new()
            .utf8(false)
            .nfa_size_limit(Some(16 << 20));
        let lazy = DFA::config()
            .cache_capacity(STATES)
            .minimum_cache_clear_count(Some(ANEW));
        let dfa = DFA::builder()
            .configure(lazy)
            .syntax(syntax)
            .thompson(nfa)
            .build(&source)
            .map_err(|_| too_complex())?;
        Ok(Patterns {
            dfa: Some(dfa),
            caches: Mutex::default(),
        })
    }

    /// Whether one of them is a pattern of `path`; None: that takes too many states.
    fn is_match(&self, path: &str) -> Option<bool> {
        let Some(dfa) = &self.dfa else { return Some(false) };
        let kept = self.caches.lock().unwrap_or_else(|p| p.into_inner()).pop();
        let mut cache = kept.unwrap_or_else(|| dfa.create_cache());
        let input = Input::new(path).anchored(Anchored::Yes);
        let found = dfa.try_search_fwd(&mut cache, &input).ok()?.is_some();
        self.caches.lock().unwrap_or_else(|p| p.into_inner()).push(cache);
        Some(found)
    }
}

impl Masks {
    fn new(mut all: Vec<String>, many: bool) -> EsResult<Masks> {
        if !many {
            return Ok(Masks { all, many: None });
        }
        all.sort_unstable();
        all.dedup();
        let many = Many {
            any: Patterns::new(all.iter().filter(|m| m.contains(['*', '?'])))?,
            star: Patterns::new(all.iter().filter(|m| m.contains('*')))?,
        };
        Ok(Masks {
            all,
            many: Some(Arc::new(many)),
        })
    }

    pub fn is_empty(&self) -> bool {
        self.all.is_empty()
    }

    fn matched(&self, patterns: &Patterns, wild: &[char], path: &str) -> bool {
        patterns.is_match(path).unwrap_or_else(|| {
            if crate::memgov::may_raise() {
                crate::memgov::raise(too_complex());
            }
            let mut all = self.all.iter().filter(|m| m.contains(wild));
            all.any(|m| crate::util::wildcard(m, path))
        })
    }

    /// Whether one of them is `path`, or a pattern of it.
    pub fn meet(&self, path: &str) -> bool {
        match &self.many {
            None => self.all.iter().any(|m| crate::util::wildcard(m, path)),
            Some(m) => self.has(path) || self.matched(&m.any, &['*', '?'], path),
        }
    }

    fn has(&self, path: &str) -> bool {
        self.all.binary_search_by(|m| m.as_str().cmp(path)).is_ok()
    }

    /// Whether `path` lies under one of them.
    pub fn above(&self, path: &str) -> bool {
        match self.many {
            None => self.all.iter().any(|m| under(path, m)),
            Some(_) => path.match_indices('.').any(|(i, _)| self.has(&path[..i])),
        }
    }

    /// Whether one of them lies under `path`.
    pub fn below(&self, path: &str) -> bool {
        if self.many.is_none() {
            return self.all.iter().any(|m| under(m, path));
        }
        // (the first that is not before `path` and a dot)
        let before = |m: &String| m.as_bytes().iter().cmp(path.as_bytes().iter().chain(b".")).is_lt();
        let at = self.all.partition_point(before);
        self.all.get(at).is_some_and(|m| under(m, path))
    }

    /// Whether one of them with a `*` is a pattern of `path`.
    pub fn wild(&self, path: &str) -> bool {
        match &self.many {
            None => self
                .all
                .iter()
                .any(|m| m.contains('*') && crate::util::wildcard(m, path)),
            Some(m) => self.matched(&m.star, &['*'], path),
        }
    }

    pub fn any_wild(&self) -> bool {
        match &self.many {
            None => self.all.iter().any(|m| m.contains('*')),
            Some(m) => m.star.dfa.is_some(),
        }
    }

    /// The same, looked up as many are.
    #[cfg(test)]
    pub fn as_many(&self) -> Masks {
        Masks::new(self.all.clone(), true).expect("few masks")
    }
}

/// Whether `path` lies under `parent` (`a.b.c` under `a.b`).
#[inline]
fn under(path: &str, parent: &str) -> bool {
    path.len() > parent.len() && path.as_bytes()[parent.len()] == b'.' && path.starts_with(parent)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn many_patterns_mean_what_each_of_them_does() {
        let names = [
            "", "a", "a.b", "ab", "я", "a\nb", "x_raw7", "x_raw77", "a.x", "[a]", "a+b",
        ];
        let masks = ["a?", "*_raw7", "a*b", "?", "??", "[a*", "a+?", "*.x", "", "a.b"];
        for m in masks {
            let few = Masks::new(vec![m.to_string()], false).unwrap();
            let many = few.as_many();
            for n in names {
                assert_eq!(few.meet(n), many.meet(n), "[{m}] of [{n}]");
                assert_eq!(few.above(n), many.above(n), "[{n}] under [{m}]");
                assert_eq!(few.below(n), many.below(n), "[{m}] under [{n}]");
                assert_eq!(few.wild(n), many.wild(n), "[{m}] of [{n}]");
            }
            assert_eq!(few.any_wild(), many.any_wild(), "[{m}]");
        }
    }

    #[test]
    fn a_page_of_ordinary_documents_is_filtered_by_a_hundred_patterns() {
        let of = |f: fn(usize) -> String, n: usize| (0..n).map(f).collect::<Vec<_>>();
        let (_, exc) = pair(vec![], of(|n| format!("*_raw{n}"), 100)).unwrap();
        for _ in 0..1_000 {
            for f in 0..50 {
                assert!(!exc.meet(&format!("customer_field_{f}")));
            }
            assert!(exc.meet("customer_field_raw99"));
        }
        assert!(pair(of(|n| format!("*{n}"), 5_000), vec![]).is_err());
    }
}
