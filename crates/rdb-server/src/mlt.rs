//! `more_like_this`: the most telling terms of the given texts and documents become an ordinary disjunction
//! of term queries. Documents referenced by id are fetched by the coordinator before the query is parsed
//! (see `rewrite`), so a shard only ever sees texts and document bodies.
use crate::error::{EsError, EsResult};
use crate::mapping::{FType, FieldDef};
use crate::query::{ShardCtx, Q};
use serde_json::{json, Value as J};
use std::collections::HashSet;

/// The terms of a text beyond this many are not looked at.
const MOST_TOKENS: usize = 5000;

#[derive(Debug)]
pub struct Mlt {
    /// `None`: every text and keyword field, which only documents can be read by
    pub names: Option<Vec<String>>,
    /// whether a field that is neither text nor keyword is an error; otherwise it is left out
    pub strict: bool,
    pub like: Vec<Like>,
    pub unlike: Vec<Like>,
    pub min_term_freq: i32,
    pub max_query_terms: usize,
    pub min_doc_freq: i32,
    pub max_doc_freq: i32,
    pub min_word_length: i32,
    /// not above 0 - no limit
    pub max_word_length: i32,
    pub stop_words: HashSet<String>,
    pub analyzer: Option<String>,
    pub minimum_should_match: J,
    /// 0 — terms are not boosted by their weight
    pub boost_terms: f32,
    /// whether the documents given by id may be among the results
    pub include: bool,
    pub boost: f32,
}

#[derive(Debug)]
pub enum Like {
    Text(String),
    /// a document body, the id of the stored document it came from (if it did), and the fields the item names
    Doc {
        id: Option<String>,
        source: J,
        fields: Option<Vec<String>>,
    },
}

/// The texts of a list: a number or a boolean is one, too.
fn strings(v: &J) -> EsResult<Vec<String>> {
    let of = |x: &J| match x {
        J::String(s) => Ok(s.clone()),
        J::Number(_) | J::Bool(_) => Ok(x.to_string()),
        x => {
            let token = crate::query::token_name(x);
            Err(EsError::illegal(format!("Expected text but found {token}")))
        }
    };
    v.as_array().into_iter().flatten().map(of).collect()
}

fn likes(v: Option<&J>, what: &str) -> EsResult<Vec<Like>> {
    let one = |x: &J| -> EsResult<Option<Like>> {
        Ok(match x {
            J::String(s) => Some(Like::Text(s.clone())),
            J::Number(_) | J::Bool(_) => Some(Like::Text(x.to_string())),
            J::Object(o) => match o.get("doc") {
                Some(doc) => Some(Like::Doc {
                    id: match o.get("_id") {
                        Some(J::String(id)) => Some(id.clone()),
                        other => other.map(J::to_string),
                    },
                    source: doc.clone(),
                    fields: match o.get("fields") {
                        None => None,
                        Some(f) if f.is_array() => Some(strings(f)?),
                        Some(_) => {
                            let why = "failed to parse More Like This item. field [fields] must be an array";
                            return Err(EsError::new(400, "parse_exception", why));
                        }
                    },
                }),
                // a reference the coordinator could not resolve (no such document): nothing to take terms from
                None if o.contains_key("_id") => None,
                None => {
                    return Err(EsError::new(
                        400,
                        "parse_exception",
                        "failed to parse More Like This item. neither [id] nor [doc] is specified!",
                    ))
                }
            },
            _ => {
                return Err(EsError::illegal(format!(
                    "Content of '{what}' parameter should either be a string or an object"
                )))
            }
        })
    };
    Ok(match v {
        None | Some(J::Null) => vec![],
        Some(J::Array(a)) => a
            .iter()
            .map(one)
            .collect::<EsResult<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect(),
        Some(x) => one(x)?.into_iter().collect(),
    })
}

/// Terms with how often they are there, in the order they came: Elasticsearch has them in a `HashMap` of Java, whose order
/// decides between terms of the same weight.
type Words = indexmap::IndexMap<String, u32>;

/// A term with its weight and field, in a queue that has the least one on top: the `PriorityQueue` of Lucene, which of
/// several equal ones it has there included.
type Weighed<'a> = (f32, &'a FieldDef, String);

fn enqueue<'a>(heap: &mut Vec<Weighed<'a>>, most: usize, new: Weighed<'a>) {
    if heap.len() < most {
        heap.push(new);
        let mut i = heap.len();
        while i > 1 && heap[i - 1].0 < heap[i / 2 - 1].0 {
            heap.swap(i - 1, i / 2 - 1);
            i /= 2;
        }
        return;
    }
    if heap.first().is_none_or(|top| top.0 >= new.0) {
        return;
    }
    heap[0] = new;
    let mut i = 1;
    loop {
        let mut least = 2 * i;
        if least < heap.len() && heap[least].0 < heap[least - 1].0 {
            least += 1;
        }
        if least > heap.len() || heap[least - 1].0 >= heap[i - 1].0 {
            return;
        }
        heap.swap(least - 1, i - 1);
        i = least;
    }
}

/// The places of the words in the order of a `HashMap` of Java that they were put into one after another.
fn java_order(words: &Words) -> Vec<usize> {
    let mut room = 16u32;
    while words.len() > room as usize / 4 * 3 {
        room *= 2;
    }
    let place = |t: &String| {
        let h = crate::painless::text_hash(t) as u32;
        (h ^ (h >> 16)) & (room - 1)
    };
    let mut out: Vec<usize> = (0..words.len()).collect();
    out.sort_by_cached_key(|&i| words.get_index(i).map(|(t, _)| place(t)));
    out
}

/// Whether terms of the field can be taken from a document.
fn has_words(f: &FieldDef) -> bool {
    f.index && f.shingle == 0 && (f.ty.is_text() || matches!(f.ty, FType::Keyword { .. }))
}

impl Mlt {
    pub fn parse(body: &J) -> EsResult<Mlt> {
        const NAME: &str = "more_like_this";
        let mut body = body.clone();
        let o = body
            .as_object_mut()
            .ok_or_else(|| EsError::parsing("[more_like_this] query malformed"))?;
        for (k, v) in o.iter() {
            let known = match k.as_str() {
                "fields" | "stop_words" => v.is_array() || v.is_null(),
                "analyzer" | "boost_terms" => !v.is_array() && !v.is_object(),
                "like"
                | "unlike"
                | "min_term_freq"
                | "max_query_terms"
                | "min_doc_freq"
                | "max_doc_freq"
                | "min_word_length"
                | "max_word_length"
                | "minimum_should_match"
                | "include"
                | "boost"
                | "_name"
                | "fail_on_unsupported_field" => true,
                _ => false,
            };
            if !known {
                return Err(EsError::parsing(format!("[mlt] query does not support [{k}]")));
            }
        }
        // (`null` is as if it was not given)
        o.retain(|_, v| !v.is_null());
        let empty = |k: &str| body.get(k).is_some_and(|v| v.as_array().is_some_and(|a| a.is_empty()));
        if body.get("like").is_none() || empty("like") {
            return Err(EsError::parsing("more_like_this requires 'like' to be specified"));
        }
        if empty("fields") {
            return Err(EsError::parsing("more_like_this requires 'fields' to be non-empty"));
        }
        let int = |k: &str, or: i32| crate::query::int_option(NAME, &body, k, or);
        let most = int("max_query_terms", 25)?;
        if most <= 0 {
            return Err(EsError::illegal("requires 'maxQueryTerms' to be greater than 0"));
        }
        let boost_terms = crate::query::float_option(NAME, &body, "boost_terms")?.unwrap_or(0.0);
        crate::query::finite_boost(boost_terms)?;
        Ok(Mlt {
            names: body.get("fields").map(strings).transpose()?,
            strict: crate::query::bool_option(NAME, &body, "fail_on_unsupported_field")?.unwrap_or(true),
            like: likes(body.get("like"), "like")?,
            unlike: likes(body.get("unlike"), "unlike")?,
            min_term_freq: int("min_term_freq", 2)?,
            max_query_terms: most as usize,
            min_doc_freq: int("min_doc_freq", 5)?,
            max_doc_freq: int("max_doc_freq", i32::MAX)?,
            min_word_length: int("min_word_length", 0)?,
            max_word_length: int("max_word_length", 0)?,
            stop_words: body
                .get("stop_words")
                .map(strings)
                .transpose()?
                .unwrap_or_default()
                .into_iter()
                .collect(),
            analyzer: body.get("analyzer").map(crate::query::json_text),
            minimum_should_match: body.get("minimum_should_match").cloned().unwrap_or(json!("30%")),
            boost_terms,
            include: crate::query::bool_option(NAME, &body, "include")?.unwrap_or(false),
            boost: crate::query::boost_of(NAME, &body)?,
        })
    }

    /// The fields the query names, as the shard knows them (`None`: it does not); or why it cannot have them.
    pub(crate) fn fields<'c>(&self, ctx: &'c ShardCtx<'_>) -> EsResult<Vec<(String, Option<&'c FieldDef>)>> {
        let refused = |why: String| EsError::new(400, "query_shard_exception", why);
        let has_text = |l: &[Like]| l.iter().any(|x| matches!(x, Like::Text(_)));
        let own: Vec<String>;
        let names = match &self.names {
            Some(names) => Some(names),
            None => {
                own = ctx.own_fields().iter().map(|(f, _)| f.clone()).collect();
                Some(&own).filter(|f| !f.iter().any(|f| f.contains('*')))
            }
        };
        let Some(names) = names else {
            if has_text(&self.like) || has_text(&self.unlike) {
                return Err(refused(
                    "failed to create query: [more_like_this] query cannot infer the field to analyze the free text, you should update the [index.query.default_field] index setting to a field that exists in the mapping or set the [fields] option in the query.".into(),
                ));
            }
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for name in names.iter().filter(|n| seen.insert(n.as_str())) {
            crate::util::in_time();
            let f = ctx.mapping.fields.get(name);
            match f {
                Some(f) if f.declared.is_some() || !matches!(f.ty, FType::Text { .. } | FType::Keyword { .. }) => {
                    if self.strict {
                        return Err(crate::query::unmade(format!(
                            "more_like_this only supports text/keyword fields: [{name}]"
                        )));
                    }
                }
                f => out.push((name.clone(), f)),
            }
        }
        // (a text is read as the first field reads it)
        if let Some((name, None)) = out.first() {
            if self.own_analyzer(ctx).is_none() && (has_text(&self.like) || has_text(&self.unlike)) {
                return Err(EsError::illegal(format!("No analyzer configured for field {name}")));
            }
        }
        Ok(out)
    }

    /// The analyzer the query names; one that is not there is as none.
    fn own_analyzer(&self, ctx: &ShardCtx<'_>) -> Option<rdb_common::sync::Arc<crate::analysis::Analyzer>> {
        ctx.index.analyzers.get(self.analyzer.as_deref()?).ok()
    }

    /// Adds the terms of a text to `words`, read as the field reads it when it is indexed, or by `own`.
    fn count(
        &self,
        ctx: &ShardCtx<'_>,
        f: Option<&FieldDef>,
        own: Option<&crate::analysis::Analyzer>,
        text: &str,
        most: usize,
        words: &mut Words,
    ) -> EsResult<()> {
        crate::util::in_time();
        let mut add = |t: String| *words.entry(t).or_default() += 1;
        match (own, f) {
            (Some(an), _) => an.terms(text).into_iter().take(most).for_each(add),
            (None, Some(f)) => match f.index_analyzer() {
                Some(an) => ctx
                    .index
                    .analyzers
                    .get(an)?
                    .terms(text)
                    .into_iter()
                    .take(most)
                    .for_each(add),
                None => add(f.normalize(text).into_owned()),
            },
            (None, None) => {}
        }
        Ok(())
    }

    /// The terms of the texts among `items`, read as the first field reads them.
    fn of_texts(&self, ctx: &ShardCtx<'_>, first: Option<&FieldDef>, items: &[Like]) -> EsResult<Words> {
        let own = self.own_analyzer(ctx);
        let mut words = Words::new();
        for item in items {
            if let Like::Text(t) = item {
                self.count(ctx, first, own.as_deref(), t, MOST_TOKENS, &mut words)?;
            }
        }
        Ok(words)
    }

    /// The terms of the documents among `items`, by field. A stored document is read by the fields of the query, one that is
    /// given by all it has, as in Elasticsearch.
    fn of_docs<'c>(&self, ctx: &'c ShardCtx<'_>, items: &[Like]) -> EsResult<Vec<(&'c FieldDef, Words)>> {
        let every: Vec<&FieldDef> = ctx.mapping.fields.values().filter(|f| has_words(f)).collect();
        let mut out: indexmap::IndexMap<&str, (&FieldDef, Words)> = Default::default();
        for item in items {
            let Like::Doc { id, source, fields } = item else {
                continue;
            };
            let names = fields.as_ref().or(self.names.as_ref().filter(|_| id.is_some()));
            for f in &every {
                crate::util::in_time();
                // (an alias has no words of its own: it counts only when it is named)
                let other = |n: &Vec<String>| !n.iter().any(|n| crate::util::named(n, &f.path));
                if names.map_or(f.alias_of.is_some(), other) {
                    continue;
                }
                let path = if f.source_path.is_empty() {
                    &f.path
                } else {
                    &f.source_path
                };
                let mut vals = Vec::new();
                crate::hitfields::source_values(source, path, &mut vals);
                let mut own = Words::new();
                for v in vals {
                    let words = &mut own;
                    match v {
                        J::String(s) => self.count(ctx, Some(f), None, s, usize::MAX, words)?,
                        J::Number(_) | J::Bool(_) => {
                            self.count(ctx, Some(f), None, &v.to_string(), usize::MAX, words)?
                        }
                        _ => {}
                    }
                }
                // (term vectors have their terms in order)
                own.sort_unstable_keys();
                let words = &mut out.entry(&f.path).or_insert_with(|| (*f, Words::new())).1;
                own.into_iter().for_each(|(t, n)| *words.entry(t).or_default() += n);
            }
        }
        Ok(out.into_values().collect())
    }

    fn doc_freq(ctx: &ShardCtx<'_>, f: &FieldDef, term: &str) -> EsResult<u64> {
        match f.ty.is_text() {
            true => ctx.doc_freq(f, term),
            false => ctx.keyword_doc_freq(f, term),
        }
    }

    /// The best of the terms, each in the field that has it in the most documents (`XMoreLikeThis.createQueue`).
    fn best(&self, ctx: &ShardCtx<'_>, fields: &[&FieldDef], words: Words, skip: &Words) -> EsResult<Vec<Q>> {
        crate::memgov::check_search("more_like_this")?;
        let docs = ctx.snap.docs();
        let mut words = words;
        words.retain(|term, _| {
            let len = term.encode_utf16().count() as i64;
            (self.min_word_length <= 0 || len >= self.min_word_length as i64)
                && (self.max_word_length <= 0 || len <= self.max_word_length as i64)
                && !self.stop_words.contains(term)
                && !skip.contains_key(term)
        });
        let most = self.max_query_terms.min(words.len());
        let mut kept: Vec<Weighed<'_>> = Vec::new();
        for i in java_order(&words) {
            crate::util::paced(1);
            let Some((term, &tf)) = words.get_index(i).filter(|w| *w.1 as i64 >= self.min_term_freq as i64) else {
                continue;
            };
            let mut top: Option<(u64, &FieldDef)> = None;
            for f in fields {
                crate::util::paced(16);
                let df = Self::doc_freq(ctx, f, term)?;
                if df > top.map_or(0, |t| t.0) {
                    top = Some((df, f));
                }
            }
            let Some((df, f)) = top else { continue };
            if (df as i128) < self.min_doc_freq as i128 || df as i128 > self.max_doc_freq as i128 {
                continue;
            }
            // Lucene's MoreLikeThis: tf * idf of the classic similarity
            let idf = ((docs as f64 + 1.0) / (df as f64 + 1.0)).ln() + 1.0;
            enqueue(&mut kept, most, (tf as f32 * idf as f32, f, term.clone()));
        }
        // (the weights are relative to the least of the terms taken, which Lucene has at hand first)
        let least = kept.first().map_or(1.0, |s| s.0);
        kept.sort_by(|a, b| a.0.total_cmp(&b.0));
        let clause = |(w, f, term): Weighed<'_>| {
            Ok(Q::Term {
                field: f.path.clone(),
                value: J::String(term),
                boost: match self.boost_terms > 0.0 {
                    true => crate::query::finite_boost(self.boost_terms * w / least)?,
                    false => 1.0,
                },
            })
        };
        kept.into_iter().map(clause).collect()
    }

    /// The query this request stands for on a shard: the best terms as optional clauses, those of the documents and those
    /// of the texts apart.
    pub fn expand(&self, ctx: &ShardCtx<'_>) -> EsResult<Q> {
        let fields = self.fields(ctx)?;
        if self.names.is_some() && fields.is_empty() {
            return Ok(Q::MatchNone);
        }
        let bool_of = |should: Vec<Q>, must_not: Vec<Q>, msm: Option<J>, boost: f32| Q::Bool {
            must: vec![],
            filter: vec![],
            should,
            must_not,
            msm,
            boost,
        };
        let mut parts = Vec::new();
        let (first, known) = (
            fields.first().and_then(|f| f.1),
            fields
                .iter()
                .filter_map(|f| f.1)
                .filter(|f| has_words(f))
                .collect::<Vec<_>>(),
        );
        // (documents to be unlike count only beside documents to be like)
        let is_doc = |l: &Like| matches!(l, Like::Doc { .. });
        let unlike = match self.like.iter().any(is_doc) {
            true => self.of_docs(ctx, &self.unlike)?,
            false => Vec::new(),
        };
        let unlike_texts = self.of_texts(ctx, first, &self.unlike)?;
        // what is not to be taken from the terms of a field
        let skip = |f: Option<&FieldDef>| -> Words {
            let Some(f) = f else { return unlike_texts.clone() };
            let of_first = first.is_some_and(|x| x.path == f.path);
            let texts = unlike_texts.iter().filter(|_| of_first);
            let docs = unlike.iter().filter(|(g, _)| g.path == f.path).flat_map(|(_, w)| w);
            texts.chain(docs).map(|(t, n)| (t.clone(), *n)).collect()
        };
        let mut clauses = Vec::new();
        for (f, words) in self.of_docs(ctx, &self.like)? {
            clauses.extend(self.best(ctx, &[f], words, &skip(Some(f)))?);
        }
        parts.push(clauses);
        let words = self.of_texts(ctx, first, &self.like)?;
        if !words.is_empty() {
            parts.push(self.best(ctx, &known, words, &skip(first))?);
        }
        parts.retain(|p| !p.is_empty());
        if parts.is_empty() {
            return Ok(Q::MatchNone);
        }
        let mut must_not = Vec::new();
        if !self.include {
            let ids: Vec<String> = self
                .like
                .iter()
                .filter_map(|l| match l {
                    Like::Doc { id: Some(id), .. } => Some(id.clone()),
                    _ => None,
                })
                .collect();
            if !ids.is_empty() {
                must_not.push(Q::Ids(ids, 1.0));
            }
        }
        let msm = || Some(self.minimum_should_match.clone());
        if parts.len() == 1 {
            return Ok(bool_of(parts.remove(0), must_not, msm(), self.boost));
        }
        let parts = parts.into_iter().map(|p| bool_of(p, vec![], msm(), 1.0)).collect();
        Ok(bool_of(parts, must_not, Some(json!(1)), self.boost))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parsing_defaults_and_validation() {
        let m = Mlt::parse(
            &json!({"fields": ["t"], "like": ["some text", {"_id": "1", "doc": {"t": "x"}}, {"_id": "gone"}]}),
        )
        .unwrap();
        assert_eq!(
            (m.like.len(), m.min_term_freq, m.max_query_terms, m.min_doc_freq),
            (2, 2, 25, 5)
        );
        assert_eq!(m.minimum_should_match, json!("30%"));
        assert!(!m.include);
        assert!(Mlt::parse(&json!({"fields": ["t"]})).is_err());
        assert!(Mlt::parse(&json!({"like": "a", "fields": []})).is_err());
        assert!(Mlt::parse(&json!({"like": "a", "bogus": 1})).is_err());
        assert!(Mlt::parse(&json!({"like": [{"x": 1}]})).is_err());
        let m =
            Mlt::parse(&json!({"like": 5, "max_query_terms": "7.5", "min_doc_freq": null, "include": "true"})).unwrap();
        assert_eq!((m.max_query_terms, m.min_doc_freq, m.include), (7, 5, true));
        for (option, value, says) in [
            ("max_query_terms", json!(0), "greater than 0"),
            ("max_query_terms", json!(-1), "greater than 0"),
            ("min_term_freq", json!(4294967296i64), "out of range of int"),
            ("min_term_freq", json!("2147483648"), "out of range for an integer"),
            ("min_doc_freq", json!("x"), "For input string"),
            ("include", json!("x"), "only [true] or [false]"),
            ("fail_on_unsupported_field", json!("x"), "only [true] or [false]"),
            ("boost_terms", json!(-1), "positive float"),
            ("stop_words", json!("a"), "does not support [stop_words]"),
            ("fields", json!("t"), "does not support [fields]"),
        ] {
            let e = Mlt::parse(&json!({"like": "a", option: value})).unwrap_err();
            assert!(e.status == 400 && e.reason.contains(says), "{option}: {}", e.reason);
        }
    }
}
