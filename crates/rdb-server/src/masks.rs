//! The names and patterns of a `_source` filter.
//!
//! Each member of each document of an answer is compared with all of them. The names are looked up. A few patterns are
//! looked at one after another; many are one automaton, made once for the request, that reads a path once whatever
//! their number is: so does Elasticsearch, and like there a filter whose automaton gets too large is refused.
//!
//! A mask names a member and all that is below it. What a `*` stands for depends on how Elasticsearch filters, see
//! [`Reading`]; a `?` is only itself.
use crate::error::{EsError, EsResult};
use rdb_common::sync::Mutex;
use regex_automata::hybrid::dfa::{Cache, DFA};
use regex_automata::{Anchored, Input};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// So many patterns are compared one after another.
const FEW: usize = 32;
/// Those that are longer are read as an automaton, however few they are.
const LONG: usize = 256;
/// The most patterns of a filter, and the bytes of all of them.
const MOST: usize = 4_096;
const MOST_BYTES: usize = 256 << 10;
/// What the states of an automaton may take, for each thread. It is made as paths need it, and begun anew where it is
/// full: a few times.
const STATES: usize = 8 << 20;
const ANEW: usize = 3;
/// Where the states do not fit, what was said of so many paths is kept: documents have the same ones.
const SEEN: usize = 4_096;
const SEEN_BYTES: usize = 256;
/// How often all threads together may begin anew for paths that were not seen.
const MOST_ANEW: usize = 200;

/// The two ways of Elasticsearch to filter a source.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Reading {
    /// As the text is read: a `*` stays within one name of a path, `**` stands for one name or more.
    Text,
    /// Of the document as an object, which an update has, and which excludes with a `*` need: a `*` goes over dots.
    Tree,
}

/// What a filter says of a path.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Look {
    /// a mask names it, or something above it
    Named,
    /// a mask may name something below it
    Deeper,
    No,
}

/// The includes or the excludes of a filter.
#[derive(Clone, Default)]
pub struct Masks {
    /// in order
    names: Arc<Vec<String>>,
    few: Vec<Pattern>,
    many: Option<Arc<Automaton>>,
}

#[derive(Clone)]
enum Pattern {
    /// the names between the dots
    Parts(Vec<String>),
    /// the pattern with `.*` after it, and the length of its text before the first `*`
    Whole(String, usize),
}

struct Automaton {
    dfa: DFA,
    kept: Mutex<Vec<Kept>>,
    /// how often a cache was full
    full: AtomicUsize,
    /// (for paths that need too many states)
    slow: Vec<Pattern>,
}

/// What a thread takes for a path and gives back.
#[derive(Default)]
struct Kept {
    cache: Option<Cache>,
    /// only since a cache was full
    seen: Option<HashMap<Box<str>, Look>>,
}

impl std::fmt::Debug for Masks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let patterns = self.many.as_ref().map_or(&self.few, |m| &m.slow);
        write!(f, "{:?} and {} patterns", self.names, patterns.len())
    }
}

/// The includes and the excludes of a filter, and how they are read.
pub fn pair(includes: Vec<String>, excludes: Vec<String>, tree: bool) -> EsResult<(Masks, Masks, Reading)> {
    let n = includes.iter().chain(&excludes).filter(|p| p.contains('*')).count();
    if n > MOST {
        return Err(EsError::illegal(format!(
            "[_source] has [{n}] patterns, the most is [{MOST}]"
        )));
    }
    let reading = match tree || excludes.iter().any(|e| e.contains('*')) {
        true => Reading::Tree,
        false => Reading::Text,
    };
    let patterns = || includes.iter().chain(&excludes).filter(|p| p.contains('*'));
    if patterns().map(String::len).sum::<usize>() > MOST_BYTES {
        return Err(too_complex());
    }
    // (a long one is compared with every name of every document, too)
    let many = n > FEW || patterns().any(|p| p.len() > LONG);
    Ok((
        Masks::new(includes, reading, many)?,
        Masks::new(excludes, reading, many)?,
        reading,
    ))
}

fn too_complex() -> EsError {
    EsError::new(
        400,
        "too_complex_to_determinize_exception",
        "Determinizing automaton for the patterns of [_source] would require too many states",
    )
}

impl Pattern {
    fn new(mask: &str, reading: Reading) -> Pattern {
        match reading {
            Reading::Text => Pattern::Parts(mask.split('.').map(String::from).collect()),
            Reading::Tree => Pattern::Whole(format!("{mask}.*"), mask.find('*').unwrap_or(mask.len())),
        }
    }

    /// `path` ends with a dot.
    fn look(&self, path: &str) -> Look {
        match self {
            Pattern::Whole(p, _) if crate::util::stars(p, path) => Look::Named,
            Pattern::Whole(p, head) => {
                let n = path.len().min(*head);
                match p.as_bytes()[..n] == path.as_bytes()[..n] {
                    true => Look::Deeper,
                    false => Look::No,
                }
            }
            Pattern::Parts(parts) => {
                let mut names = path[..path.len() - 1].split('.');
                for p in parts {
                    match names.next() {
                        None => return Look::Deeper,
                        Some(n) if !crate::util::stars(p, n) => return Look::No,
                        Some(_) => {}
                    }
                }
                Look::Named
            }
        }
    }
}

impl Automaton {
    fn new(masks: &[String], reading: Reading) -> EsResult<Automaton> {
        if masks.iter().map(String::len).sum::<usize>() > MOST_BYTES {
            return Err(too_complex());
        }
        let mut source = String::from("(?:");
        for (i, m) in masks.iter().enumerate() {
            if i > 0 {
                source.push('|');
            }
            for (i, name) in m.split('.').enumerate() {
                if i > 0 {
                    source.push_str("\\.");
                }
                if reading == Reading::Text && name == "**" {
                    source.push_str(".+");
                    continue;
                }
                for (i, text) in name.split('*').enumerate() {
                    if i > 0 {
                        source.push_str(match reading {
                            Reading::Text => "[^.]*",
                            Reading::Tree => ".*",
                        });
                    }
                    source.push_str(&regex::escape(text));
                }
            }
        }
        // (what is below a name comes after a dot, and a path is given with one at its end)
        source.push_str(")\\.");
        // (of bytes, as `util::stars`)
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
        Ok(Automaton {
            dfa,
            kept: Mutex::default(),
            full: AtomicUsize::new(0),
            slow: masks.iter().map(|m| Pattern::new(m, reading)).collect(),
        })
    }

    fn look(&self, path: &str) -> Look {
        let list = || self.kept.lock().unwrap_or_else(|p| p.into_inner());
        let mut kept = list().pop().unwrap_or_default();
        let look = self.look_with(&mut kept, path);
        list().push(kept);
        if let Some(look) = look {
            return look;
        }
        if crate::memgov::may_raise() {
            crate::memgov::raise(too_complex());
        }
        crate::util::paced(self.slow.len());
        best(self.slow.iter().map(|p| p.look(path)))
    }

    /// None: that takes too many states, for this path or for all there were.
    fn look_with(&self, kept: &mut Kept, path: &str) -> Option<Look> {
        if let Some(look) = kept.seen.as_ref().and_then(|s| s.get(path)) {
            return Some(*look);
        }
        if self.full.load(Ordering::Relaxed) >= MOST_ANEW {
            return None;
        }
        let mut cache = kept.cache.take().unwrap_or_else(|| self.dfa.create_cache());
        let look = self.walk(&mut cache, path);
        // (how often a cache was emptied is counted over its whole life, and is to be counted for a path)
        if cache.clear_count() == 0 {
            kept.cache = Some(cache);
        } else {
            self.full.fetch_add(1, Ordering::Relaxed);
            crate::util::in_time();
            kept.seen.get_or_insert_default();
        }
        if let (Some(seen), Some(look)) = (&mut kept.seen, look) {
            if seen.len() < SEEN && path.len() <= SEEN_BYTES {
                crate::memgov::made(path.len() + 64, "_source");
                seen.insert(path.into(), look);
            }
        }
        look
    }

    /// None: that takes too many states.
    fn walk(&self, cache: &mut Cache, path: &str) -> Option<Look> {
        let start = Input::new(path).anchored(Anchored::Yes);
        let mut state = self.dfa.start_state_forward(cache, &start).ok()?;
        for b in path.bytes() {
            state = self.dfa.next_state(cache, state, b).ok()?;
            // (a state tells of a match one byte later)
            if state.is_match() {
                return Some(Look::Named);
            }
            if state.is_dead() {
                return Some(Look::No);
            }
        }
        let end = self.dfa.next_eoi_state(cache, state).ok()?;
        Some(if end.is_match() { Look::Named } else { Look::Deeper })
    }
}

fn best(looks: impl Iterator<Item = Look>) -> Look {
    let mut found = Look::No;
    for l in looks {
        match l {
            Look::Named => return l,
            Look::Deeper => found = l,
            Look::No => {}
        }
    }
    found
}

impl Masks {
    fn new(mut all: Vec<String>, reading: Reading, many: bool) -> EsResult<Masks> {
        if reading == Reading::Text {
            // (the reader of the text takes no notice of blanks around a mask)
            for m in &mut all {
                *m = m.trim_matches(|c| c <= ' ').to_string();
            }
        }
        let (patterns, mut names): (Vec<String>, Vec<String>) = all.into_iter().partition(|m| m.contains('*'));
        names.sort_unstable();
        names.dedup();
        // (`**` may stand for any number of names, which only the automaton follows)
        let runs = reading == Reading::Text && patterns.iter().any(|p| p.split('.').any(|n| n == "**"));
        let many = !patterns.is_empty() && (many || runs);
        Ok(Masks {
            names: Arc::new(names),
            few: match many {
                true => Vec::new(),
                false => patterns.iter().map(|p| Pattern::new(p, reading)).collect(),
            },
            many: match many {
                true => Some(Arc::new(Automaton::new(&patterns, reading)?)),
                false => None,
            },
        })
    }

    /// The same masks read as [`Reading::Tree`] reads them.
    pub fn of_tree(&self) -> EsResult<Masks> {
        let text = |p: &Pattern| match p {
            Pattern::Parts(parts) => parts.join("."),
            Pattern::Whole(p, _) => p[..p.len() - 2].to_string(),
        };
        let patterns: Vec<String> = match &self.many {
            Some(m) => m.slow.iter().map(text).collect(),
            None => self.few.iter().map(text).collect(),
        };
        let mut out = Masks::new(patterns, Reading::Tree, self.many.is_some())?;
        out.names = self.names.clone();
        Ok(out)
    }

    pub fn is_empty(&self) -> bool {
        self.names.is_empty() && self.few.is_empty() && self.many.is_none()
    }

    fn has(&self, path: &str) -> bool {
        self.names.binary_search_by(|m| m.as_str().cmp(path)).is_ok()
    }

    /// What the masks say of `path` (a buffer that is left as it was).
    pub fn look(&self, path: &mut String) -> Look {
        if self.is_empty() {
            return Look::No;
        }
        if !self.names.is_empty() && (self.has(path) || path.match_indices('.').any(|(i, _)| self.has(&path[..i]))) {
            return Look::Named;
        }
        path.push('.');
        // (the first name that is not before the path and its dot)
        let at = self.names.partition_point(|m| m.as_str() < path.as_str());
        let below = match self.names.get(at) {
            Some(m) if m.starts_with(path.as_str()) => Look::Deeper,
            _ => Look::No,
        };
        let patterns = match &self.many {
            Some(m) => m.look(path),
            None => best(self.few.iter().map(|p| p.look(path))),
        };
        path.pop();
        match patterns {
            Look::No => below,
            found => found,
        }
    }

    /// Whether they name `path`, or something above it.
    pub fn names(&self, path: &str) -> bool {
        !self.is_empty() && self.look(&mut path.to_string()) == Look::Named
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn many_patterns_mean_what_each_of_them_does() {
        let names = [
            "", "a", "a.b", "ab", "я", "a\nb", "x_raw7", "x_raw77", "a.x", "[a]", "a+b", "a.b.c", "a?", "a.x.b", "a..b",
        ];
        let masks = [
            "a?", "*_raw7", "a*b", "*", "a.*", "[a*", "a+*", "*.x", "", "a.b", "*.b", "a.", "a.*.c", "x*7", ".a",
            "a.b*",
        ];
        for reading in [Reading::Text, Reading::Tree] {
            for m in masks {
                let of = |many| Masks::new(vec![m.to_string()], reading, many).unwrap();
                let (few, many) = (of(false), of(true));
                for n in names {
                    let mut path = n.to_string();
                    let look = few.look(&mut path);
                    assert_eq!(look, many.look(&mut path), "[{m}] of [{n}] as {reading:?}");
                    assert_eq!(path, n);
                }
            }
        }
    }

    #[test]
    fn a_star_stays_within_a_name_of_the_text_and_goes_over_dots_of_a_tree() {
        use Look::*;
        for (mask, path, text, tree) in [
            ("*.b", "a", Deeper, Deeper),
            ("*.b", "a.b", Named, Named),
            ("*.b", "a.x.b", No, Named),
            ("*.b", "a.b.c", Named, Named),
            ("*.b", "b", Deeper, Deeper),
            ("*b", "a", No, Deeper),
            ("*b", "a.b", No, Named),
            ("a.x*", "a.b", No, No),
            ("a.x*", "a", Deeper, Deeper),
            ("**.b", "a.x.b", Named, Named),
            ("**.b", "b", Deeper, Deeper),
            ("a.**.b", "a.b", Deeper, Deeper),
            ("a?", "ab", No, No),
            ("a.b", "a.b.c", Named, Named),
            ("a.b.c", "a.b", Deeper, Deeper),
        ] {
            for (reading, is) in [(Reading::Text, text), (Reading::Tree, tree)] {
                let m = Masks::new(vec![mask.to_string()], reading, false).unwrap();
                assert_eq!(m.look(&mut path.to_string()), is, "[{mask}] of [{path}] as {reading:?}");
            }
        }
    }

    #[test]
    fn a_page_of_ordinary_documents_is_filtered_by_a_hundred_patterns() {
        let of = |f: fn(usize) -> String, n: usize| (0..n).map(f).collect::<Vec<_>>();
        let (_, exc, _) = pair(vec![], of(|n| format!("*_raw{n}"), 100), false).unwrap();
        for _ in 0..1_000 {
            for f in 0..50 {
                assert!(!exc.names(&format!("customer_field_{f}")));
            }
            assert!(exc.names("customer_field_raw99"));
        }
        assert!(pair(of(|n| format!("*{n}"), 5_000), vec![], false).is_err());
    }

    /// Patterns whose states do not fit, over documents that all have the same members.
    #[test]
    fn states_that_do_not_fit_are_not_made_for_every_document() {
        let all: Vec<String> = (0..3_750).map(|n| format!("*d{n}")).collect();
        let (inc, _, _) = pair(all, vec![], false).unwrap();
        for _ in 0..100 {
            for f in 0..900 {
                assert!(inc.names(&format!("field{f}")));
                assert!(!inc.names(&format!("other{f}")));
            }
        }
        let automaton = inc.many.as_ref().unwrap();
        let full = automaton.full.load(Ordering::Relaxed);
        assert!((1..MOST_ANEW / 2).contains(&full), "{full}");
    }
}
