//! Synonym rules of the `solr` and `wordnet` formats.
//!
//! Ported from Apache Lucene 10 (Apache License 2.0; see THIRD-PARTY.md): `SolrSynonymParser`,
//! `WordnetSynonymParser`, `SynonymMap.Parser.analyze`.
use crate::analysis::Token;
use crate::error::EsError;
use crate::tokengraph::SynonymMap;
use serde_json::{json, Value as J};

/// How the words of a rule are cut: the analysis chain before the synonym filter.
pub type Cut<'a> = &'a dyn Fn(&str) -> Vec<Token>;

/// `SynonymMap.Parser.analyze`: the words a side of a rule consists of.
fn words(text: &str, cut: Cut) -> Result<Vec<String>, String> {
    let mut last: i64 = -1;
    let mut out = Vec::new();
    for t in cut(text) {
        let inc = t.pos as i64 - last;
        last = t.pos as i64;
        if t.term.is_empty() {
            return Err(format!("term: {text} analyzed to a zero-length token"));
        }
        if inc != 1 {
            return Err(format!(
                "term: {text} analyzed to a token ({}) with position increment != 1 (got: {inc})",
                t.term
            ));
        }
        out.push(t.term);
    }
    if out.is_empty() {
        return Err(format!("term: {text} was completely eliminated by analyzer"));
    }
    Ok(out)
}

/// `SolrSynonymParser.split`: the pieces between separators, backslash escapes left in, empty pieces dropped.
pub(crate) fn split(s: &str, separator: &str) -> Vec<String> {
    crate::analysis::charge(48 * s.matches(separator).count());
    let mut out = Vec::new();
    let mut piece = String::new();
    let mut rest = s;
    while let Some(c) = rest.chars().next() {
        if let Some(after) = rest.strip_prefix(separator) {
            if !piece.is_empty() {
                out.push(std::mem::take(&mut piece));
            }
            rest = after;
            continue;
        }
        piece.push(c);
        rest = &rest[c.len_utf8()..];
        if c == '\\' {
            if let Some(next) = rest.chars().next() {
                piece.push(next);
                rest = &rest[next.len_utf8()..];
            }
        }
    }
    if !piece.is_empty() {
        out.push(piece);
    }
    out
}

fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut it = s.chars().peekable();
    while let Some(c) = it.next() {
        match (c, it.peek()) {
            ('\\', Some(next)) => {
                out.push(*next);
                it.next();
            }
            _ => out.push(c),
        }
    }
    out
}

/// `String.trim`: control characters and spaces.
pub(crate) fn trim(s: &str) -> &str {
    s.trim_matches(|c| c <= ' ')
}

/// The parser of one list of rules.
struct Parser<'a> {
    map: SynonymMap,
    expand: bool,
    /// words the chain does not accept are left out, not refused
    lenient: bool,
    cut: Cut<'a>,
}

impl Parser<'_> {
    /// The words of one side of a rule; none when they are left out.
    fn words(&self, text: &str) -> Result<Vec<String>, String> {
        match words(text, self.cut) {
            Err(_) if self.lenient => Ok(Vec::new()),
            result => result,
        }
    }

    fn add(&mut self, from: &[String], to: &[String], keep: bool) {
        if !from.is_empty() && !to.is_empty() {
            self.map.add(from, to, keep);
        }
    }

    /// Words that mean the same: each stands for all, or all for the first.
    fn equal(&mut self, all: &[Vec<String>]) {
        crate::analysis::work(all.len() * if self.expand { all.len() } else { 1 });
        for (i, a) in all.iter().enumerate() {
            if !self.expand {
                self.add(a, &all[0], false);
                continue;
            }
            for (j, b) in all.iter().enumerate() {
                if i != j {
                    self.add(a, b, true);
                }
            }
        }
    }

    fn solr_line(&mut self, line: &str) -> Result<(), String> {
        let side = |s: &str| -> Result<Vec<Vec<String>>, String> {
            split(s, ",").iter().map(|w| self.words(trim(&unescape(w)))).collect()
        };
        let sides = split(line, "=>");
        if sides.len() > 2 {
            return Err("more than one explicit mapping specified on the same line".into());
        }
        if let [from, to] = sides.as_slice() {
            let (mut from, mut to) = (side(from)?, side(to)?);
            from.retain(|w| !w.is_empty());
            to.retain(|w| !w.is_empty());
            crate::analysis::work(from.len().saturating_mul(to.len()));
            for a in &from {
                for b in &to {
                    self.add(a, b, false);
                }
            }
            return Ok(());
        }
        let all = side(line)?;
        self.equal(&all);
        Ok(())
    }
}

/// The synonyms of `rules` (the text of a file, or the rules of the settings one on a line). `origin` is how
/// the error names the rules.
pub fn parse(
    rules: &str,
    wordnet: bool,
    expand: bool,
    lenient: bool,
    cut: Cut,
    origin: &str,
) -> Result<SynonymMap, EsError> {
    let mut p = Parser {
        map: SynonymMap::default(),
        expand,
        lenient,
        cut,
    };
    let caused = |cause: J| {
        let mut e = EsError::illegal(format!("failed to build synonyms from [{origin}]"));
        e.extra.push(("caused_by".into(), cause));
        e
    };
    let invalid = |number: usize, why: String| {
        caused(json!({
            "type": "parse_exception",
            "reason": format!("Invalid synonym rule at line {number}"),
            "caused_by": {"type": "illegal_argument_exception", "reason": why},
        }))
    };
    if !wordnet {
        for (i, line) in rules.lines().enumerate() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            p.solr_line(line).map_err(|why| invalid(i + 1, why))?;
        }
        return Ok(p.map);
    }
    // `s(synset_id,w_num,'word',ss_type,sense_number,tag_count).`
    let mut set: Vec<Vec<String>> = Vec::new();
    let mut last = String::new();
    for (i, line) in rules.lines().enumerate() {
        let out_of_bounds = |from: usize, to: i64| {
            caused(json!({
                "type": "string_index_out_of_bounds_exception",
                "reason": format!("Range [{from}, {to}) out of bounds for length {}", line.encode_utf16().count()),
            }))
        };
        let id: String = line.chars().skip(2).take(9).collect();
        if id.chars().count() < 9 {
            return Err(out_of_bounds(2, 11));
        }
        if id != last {
            if set.len() > 1 {
                p.equal(&set);
            }
            set.clear();
        }
        let start = line.find('\'').map_or(0, |i| i + 1);
        let end = line.rfind('\'').filter(|e| *e >= start);
        let Some(end) = end else {
            return Err(out_of_bounds(start, line.rfind('\'').map_or(-1, |i| i as i64)));
        };
        let word = line[start..end].replace("''", "'");
        set.push(p.words(&word).map_err(|why| invalid(i + 1, why))?);
        last = id;
    }
    if set.len() > 1 {
        p.equal(&set);
    }
    Ok(p.map)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cut(s: &str) -> Vec<Token> {
        crate::analysis::builtin("standard").unwrap().analyze(s)
    }

    #[test]
    fn rules_are_split_and_unescaped_as_lucene_does() {
        assert_eq!(split(r"a\,b,c,,d", ","), vec![r"a\,b", "c", "d"]);
        assert_eq!(unescape(r"a\,b\"), r"a,b\");
        let why = |rule: &str, lenient: bool| {
            parse(rule, false, true, lenient, &cut, "x")
                .err()
                .map(|e| e.extra[0].1.clone())
        };
        let e = why("# c\na => b => c", true).unwrap();
        assert_eq!(e["reason"], "Invalid synonym rule at line 2");
        let e = why("a, !", false).unwrap();
        assert_eq!(
            e["caused_by"]["reason"],
            "term: ! was completely eliminated by analyzer"
        );
        assert!(why("a, !", true).is_none());
    }

    #[test]
    fn wordnet_sets() {
        let rules = "s(100000001,1,'woods',n,1,0).\ns(100000001,2,'wood',n,1,0).\ns(100000002,1,'king''s evil',n,1,1).\ns(100000002,2,'evil',n,1,1).";
        let map = parse(rules, true, true, false, &cut, "x").unwrap();
        let out = crate::tokengraph::synonyms_flat(&map, cut("wood evil"));
        let terms: Vec<_> = out.iter().map(|t| (t.term.as_str(), t.pos)).collect();
        assert_eq!(
            terms,
            vec![("wood", 0), ("woods", 0), ("evil", 1), ("king's", 1), ("evil", 2)]
        );
        assert!(parse("s(1", true, true, false, &cut, "x").is_err());
    }
}
