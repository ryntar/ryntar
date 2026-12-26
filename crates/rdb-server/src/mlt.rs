//! `more_like_this`: the most telling terms of the given texts and documents become an ordinary disjunction
//! of term queries. Documents referenced by id are fetched by the coordinator before the query is parsed
//! (see `rewrite`), so a shard only ever sees texts and document bodies.
use crate::error::{EsError, EsResult};
use crate::mapping::{FType, FieldDef};
use crate::query::{ShardCtx, Q};
use serde_json::{json, Value as J};
use std::collections::{HashMap, HashSet};

#[derive(Debug)]
pub struct Mlt {
    /// fields to take terms from; empty — every text and keyword field
    pub fields: Vec<String>,
    pub like: Vec<Like>,
    pub unlike: Vec<Like>,
    pub min_term_freq: u32,
    pub max_query_terms: usize,
    pub min_doc_freq: u64,
    pub max_doc_freq: u64,
    pub min_word_length: usize,
    /// 0 — no limit
    pub max_word_length: usize,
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
    /// a document body, and the id of the stored document it came from (if it did)
    Doc {
        id: Option<String>,
        source: J,
    },
}

fn likes(v: Option<&J>, what: &str) -> EsResult<Vec<Like>> {
    let one = |x: &J| -> EsResult<Option<Like>> {
        Ok(match x {
            J::String(s) => Some(Like::Text(s.clone())),
            J::Object(o) => match o.get("doc") {
                Some(doc) => Some(Like::Doc {
                    id: o.get("_id").and_then(|i| i.as_str()).map(String::from),
                    source: doc.clone(),
                }),
                // a reference the coordinator could not resolve (no such document): nothing to take terms from
                None if o.contains_key("_id") => None,
                None => {
                    return Err(EsError::parsing(format!(
                    "[more_like_this] [{what}] items must be texts, documents ([doc]) or references ([_index], [_id])"
                )))
                }
            },
            _ => return Err(EsError::parsing(format!("[more_like_this] [{what}] malformed"))),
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

impl Mlt {
    pub fn parse(body: &J) -> EsResult<Mlt> {
        let o = body
            .as_object()
            .ok_or_else(|| EsError::parsing("[more_like_this] query malformed"))?;
        for k in o.keys() {
            if !matches!(
                k.as_str(),
                "fields"
                    | "like"
                    | "unlike"
                    | "min_term_freq"
                    | "max_query_terms"
                    | "min_doc_freq"
                    | "max_doc_freq"
                    | "min_word_length"
                    | "max_word_length"
                    | "stop_words"
                    | "analyzer"
                    | "minimum_should_match"
                    | "boost_terms"
                    | "include"
                    | "boost"
                    | "_name"
                    | "fail_on_unsupported_field"
            ) {
                return Err(EsError::parsing(format!(
                    "[more_like_this] query does not support [{k}]"
                )));
            }
        }
        let num = |k: &str| -> EsResult<Option<u64>> {
            let n = crate::query::int_option("more_like_this", body, k, -1)?;
            Ok(u64::try_from(n).ok())
        };
        let like = likes(o.get("like"), "like")?;
        if o.get("like")
            .is_none_or(|l| l.is_null() || l.as_array().is_some_and(|a| a.is_empty()))
        {
            return Err(EsError::parsing("more_like_this requires 'like' to be specified"));
        }
        let strings = |k: &str| -> Vec<String> {
            match o.get(k) {
                Some(J::Array(a)) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
                Some(J::String(s)) => vec![s.clone()],
                _ => vec![],
            }
        };
        if o.get("fields")
            .is_some_and(|f| f.as_array().is_some_and(|a| a.is_empty()))
        {
            return Err(EsError::parsing("more_like_this requires 'fields' to be non-empty"));
        }
        Ok(Mlt {
            fields: strings("fields"),
            like,
            unlike: likes(o.get("unlike"), "unlike")?,
            min_term_freq: num("min_term_freq")?.unwrap_or(2) as u32,
            max_query_terms: num("max_query_terms")?.unwrap_or(25) as usize,
            min_doc_freq: num("min_doc_freq")?.unwrap_or(5),
            max_doc_freq: num("max_doc_freq")?.unwrap_or(u64::MAX),
            min_word_length: num("min_word_length")?.unwrap_or(0) as usize,
            max_word_length: num("max_word_length")?.unwrap_or(0) as usize,
            stop_words: strings("stop_words").into_iter().collect(),
            analyzer: o.get("analyzer").and_then(|x| x.as_str()).map(String::from),
            minimum_should_match: o.get("minimum_should_match").cloned().unwrap_or(json!("30%")),
            boost_terms: crate::query::float_option("more_like_this", body, "boost_terms")?.unwrap_or(0.0),
            include: crate::query::bool_option("more_like_this", body, "include")?.unwrap_or(false),
            boost: crate::query::boost_of("more_like_this", body)?,
        })
    }

    /// Terms of a field in the given texts and documents, with their frequencies.
    fn field_terms(&self, ctx: &ShardCtx<'_>, f: &FieldDef, items: &[Like]) -> EsResult<HashMap<String, u32>> {
        let mut freq: HashMap<String, u32> = HashMap::new();
        let mut add = |text: &str| -> EsResult<()> {
            if f.ty.is_text() {
                let an = ctx.search_analyzer(f, self.analyzer.as_deref())?;
                for t in an.terms(text) {
                    *freq.entry(t).or_default() += 1;
                }
            } else {
                *freq.entry(f.normalize(text).into_owned()).or_default() += 1;
            }
            Ok(())
        };
        let path = if f.source_path.is_empty() {
            &f.path
        } else {
            &f.source_path
        };
        for item in items {
            match item {
                Like::Text(t) => add(t)?,
                Like::Doc { source, .. } => {
                    let mut vals = Vec::new();
                    crate::hitfields::source_values(source, path, &mut vals);
                    for v in vals {
                        match v {
                            J::String(s) => add(s)?,
                            J::Number(_) | J::Bool(_) => add(&v.to_string())?,
                            _ => {}
                        }
                    }
                }
            }
        }
        Ok(freq)
    }

    /// The query this request stands for on a shard: the best terms as optional clauses.
    pub fn expand(&self, ctx: &ShardCtx<'_>) -> EsResult<Q> {
        let fields: Vec<&FieldDef> = if self.fields.is_empty() {
            ctx.mapping
                .fields
                .values()
                .filter(|f| f.shingle == 0 && (f.ty.is_text() || matches!(f.ty, FType::Keyword { .. })))
                .collect()
        } else {
            let mut out: Vec<&FieldDef> = Vec::new();
            let mut seen = std::collections::HashSet::new();
            for name in &self.fields {
                crate::util::in_time();
                for f in crate::util::names_of_all(|| ctx.mapping.matching(name)) {
                    if (f.ty.is_text() || matches!(f.ty, FType::Keyword { .. })) && seen.insert(f.path.as_str()) {
                        out.push(f);
                    }
                }
            }
            out
        };
        // (weight, field, term)
        let mut scored: Vec<(f32, &FieldDef, String)> = Vec::new();
        for f in fields {
            crate::memgov::check_search("more_like_this")?;
            let unlike = self.field_terms(ctx, f, &self.unlike)?;
            let docs = if f.ty.is_text() {
                ctx.field_stats(f)?.0
            } else {
                ctx.snap.docs()
            };
            for (term, tf) in self.field_terms(ctx, f, &self.like)? {
                let len = term.chars().count();
                if tf < self.min_term_freq
                    || len < self.min_word_length
                    || (self.max_word_length > 0 && len > self.max_word_length)
                    || self.stop_words.contains(&term)
                    || unlike.contains_key(&term)
                {
                    continue;
                }
                let df = if f.ty.is_text() {
                    ctx.doc_freq(f, &term)?
                } else {
                    ctx.keyword_doc_freq(f, &term)?
                };
                if df < self.min_doc_freq || df > self.max_doc_freq || df == 0 {
                    continue;
                }
                // Lucene's MoreLikeThis: tf * idf of the classic similarity
                let idf = ((docs as f64 + 1.0) / (df as f64 + 1.0)).ln() + 1.0;
                scored.push((tf as f32 * idf as f32, f, term));
            }
        }
        scored.sort_by(|a, b| {
            b.0.partial_cmp(&a.0)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| (a.1.path.as_str(), a.2.as_str()).cmp(&(b.1.path.as_str(), b.2.as_str())))
        });
        scored.truncate(self.max_query_terms);
        let best = scored.first().map_or(1.0, |s| s.0);
        let should: Vec<Q> = scored
            .into_iter()
            .map(|(w, f, term)| Q::Term {
                field: f.path.clone(),
                value: J::String(term),
                boost: if self.boost_terms > 0.0 {
                    self.boost_terms * w / best
                } else {
                    1.0
                },
            })
            .collect();
        if should.is_empty() {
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
        Ok(Q::Bool {
            must: vec![],
            filter: vec![],
            should,
            must_not,
            msm: Some(self.minimum_should_match.clone()),
            boost: self.boost,
        })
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
    }
}
