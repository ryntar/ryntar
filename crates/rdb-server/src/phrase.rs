//! The `phrase` suggester, as Elasticsearch's noisy channel model: every token of the text gets candidates
//! from direct generators (terms of a field within a few edits), and the corrections — the token
//! sequences with at most `max_errors` changed tokens — are scored by a language model over the terms
//! (and shingles) of the field: `exp(Σ log10(channel · P(word | previous words)))`.
use rdb_common::sync::Arc;
use std::collections::HashMap;

use serde_json::{json, Map, Value as J};

use crate::analysis::{Analyzer, Filter};
use crate::error::{EsError, EsResult};
use crate::search::Target;

/// Most correction paths one phrase suggestion explores.
const MAX_PATHS: usize = 1_000_000;
/// The most words of a text that is corrected, whatever the `token_limit`: the search takes a level of the stack for each.
const MAX_TOKENS: usize = 1_000;

/// The terms of a field: (document frequency, total term frequency) per term.
struct Dict {
    terms: HashMap<String, (u64, u64)>,
    /// Σ total term frequency
    sum_ttf: u64,
    max_doc: u64,
}

impl Dict {
    /// [`Dict::read`], kept for the next request as long as the segments and their deletes are the same.
    fn load(field: &str, targets: &[Target]) -> EsResult<Option<(Arc<Dict>, Arc<Analyzer>)>> {
        type Kept = (String, Vec<ShardRef>, Arc<Dict>);
        /// (a snapshot is not kept alive for it)
        type ShardRef = rdb_common::sync::Weak<crate::index::ShardSnapshot>;
        static KEPT: rdb_common::sync::Mutex<Vec<Kept>> = rdb_common::sync::Mutex::new(Vec::new());
        /// Bytes of all dictionaries kept.
        const MOST: usize = 64 << 20;
        let bytes = |d: &Dict| -> usize { d.terms.keys().map(|t| t.len() + 64).sum() };
        let same = |k: &Kept| {
            k.0 == field
                && k.1.len() == targets.len()
                && k.1
                    .iter()
                    .zip(targets)
                    .all(|(w, t)| w.upgrade().is_some_and(|s| Arc::ptr_eq(&s, &t.snap)))
        };
        let lock = || KEPT.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(d) = lock().iter().find(|k| same(k)).map(|k| k.2.clone()) {
            // (the analyzer of now: its files or the mapping may have changed, which makes no new snapshot)
            return Ok(Dict::analyzer(field, targets)?.map(|a| (d, a)));
        }
        let Some((d, a)) = Dict::read(field, targets)? else {
            return Ok(None);
        };
        let d = Arc::new(d);
        let takes = bytes(&d);
        let mut kept = lock();
        kept.retain(|k| k.1.iter().all(|w| w.strong_count() > 0) && !same(k));
        while !kept.is_empty() && kept.iter().map(|k| bytes(&k.2)).sum::<usize>() + takes > MOST {
            kept.remove(0);
        }
        if takes <= MOST {
            let snaps = targets.iter().map(|t| Arc::downgrade(&t.snap)).collect();
            kept.push((field.to_string(), snaps, d.clone()));
        }
        Ok(Some((d, a)))
    }

    /// The search analyzer of the field.
    fn analyzer(field: &str, targets: &[Target]) -> EsResult<Option<Arc<Analyzer>>> {
        for tg in targets {
            if let Some(analyzer) = tg.index.mapping().get(field).and_then(|f| f.search_analyzer()) {
                return tg.index.analyzers.get(analyzer).map(Some);
            }
        }
        Ok(None)
    }

    fn read(field: &str, targets: &[Target]) -> EsResult<Option<(Dict, Arc<Analyzer>)>> {
        let mut terms: HashMap<String, (u64, u64)> = HashMap::new();
        let (mut sum_ttf, mut max_doc) = (0u64, 0u64);
        let mut analyzer = None;
        for tg in targets {
            let mapping = tg.index.mapping();
            let Some(f) = mapping.get(field) else { continue };
            let crate::mapping::FType::Text {
                analyzer: a,
                search_analyzer,
            } = &f.ty
            else {
                return Err(EsError::unsupported(format!(
                    "[phrase] suggestions on the [{}] field [{field}]",
                    f.type_name()
                )));
            };
            if analyzer.is_none() {
                analyzer = Some(tg.index.analyzers.get(search_analyzer.as_deref().unwrap_or(a))?);
            }
            for st in &tg.snap.segs {
                max_doc += (0..st.seg.rows).filter(|r| st.live(*r)).count() as u64;
                let tf = st.seg.text_field(f, &tg.index.analyzers)?;
                let dict = tf.terms()?;
                for (i, term) in dict.iter().enumerate() {
                    crate::util::paced(1);
                    if st.deletes.is_none() {
                        // (the dictionary has the numbers)
                        let ti = tf.entry(i as u32)?;
                        let e = terms.entry(term.to_string()).or_default();
                        e.0 += u64::from(ti.df);
                        e.1 += ti.ttf;
                        sum_ttf += ti.ttf;
                        continue;
                    }
                    let p = tf.try_posting(i)?;
                    let (mut df, mut ttf) = (0u64, 0u64);
                    crate::util::paced(p.docs.len() / 4);
                    for (d, fr) in p.docs.iter().zip(&p.freqs) {
                        if st.live(*d) {
                            df += 1;
                            ttf += *fr as u64;
                        }
                    }
                    if df > 0 {
                        let e = terms.entry(term.to_string()).or_default();
                        e.0 += df;
                        e.1 += ttf;
                        sum_ttf += ttf;
                    }
                }
            }
        }
        Ok(analyzer.map(|a| {
            (
                Dict {
                    terms,
                    sum_ttf,
                    max_doc,
                },
                a,
            )
        }))
    }

    fn df(&self, t: &str) -> u64 {
        self.terms.get(t).map_or(0, |x| x.0)
    }

    fn ttf(&self, t: &str) -> u64 {
        self.terms.get(t).map_or(0, |x| x.1)
    }
}

#[derive(Clone)]
struct Candidate {
    term: String,
    /// total term frequency in the generator's field
    ttf: u64,
    /// the string distance (the real word likelihood for the input's own term)
    distance: f64,
    /// `distance · (ttf + 1) / (Σttf + 1)`: the order candidates are kept in
    score: f64,
    user: bool,
}

struct Generator {
    field: String,
    size: usize,
    mode: String,
    max_edits: usize,
    prefix_len: usize,
    min_word: usize,
    accuracy: f64,
    max_tf: f64,
    min_df: f64,
}

fn generator(o: &Map<String, J>) -> EsResult<Generator> {
    const KNOWN: &[&str] = &[
        "field",
        "size",
        "suggest_mode",
        "max_edits",
        "prefix_length",
        "min_word_length",
        "accuracy",
        "max_inspections",
        "max_term_freq",
        "min_doc_freq",
        "string_distance",
        "sort",
    ];
    for k in o.keys() {
        if matches!(k.as_str(), "pre_filter" | "post_filter") {
            return Err(EsError::unsupported(format!("[{k}] of a direct generator")));
        }
        if !KNOWN.contains(&k.as_str()) {
            return Err(EsError::parsing(format!("[direct_generator] unknown field [{k}]")));
        }
    }
    if o.get("string_distance")
        .and_then(|x| x.as_str())
        .is_some_and(|d| d != "internal")
    {
        return Err(EsError::unsupported("[string_distance] other than [internal]"));
    }
    let num = |k: &str, d: f64| o.get(k).and_then(|x| x.as_f64()).unwrap_or(d);
    let max_edits = num("max_edits", 2.0) as usize;
    if !(1..=2).contains(&max_edits) {
        return Err(EsError::illegal("Illegal max_edits value: must be 1 or 2"));
    }
    let mode = o
        .get("suggest_mode")
        .and_then(|x| x.as_str())
        .unwrap_or("missing")
        .to_string();
    if !matches!(mode.as_str(), "missing" | "popular" | "always") {
        return Err(EsError::illegal(format!("Illegal suggest mode {mode}")));
    }
    Ok(Generator {
        field: o
            .get("field")
            .and_then(|x| x.as_str())
            .ok_or_else(|| EsError::illegal("[direct_generator] requires [field]"))?
            .to_string(),
        size: num("size", 5.0) as usize,
        mode,
        max_edits,
        prefix_len: num("prefix_length", 1.0) as usize,
        min_word: num("min_word_length", 4.0) as usize,
        accuracy: num("accuracy", 0.5),
        max_tf: num("max_term_freq", 0.01),
        min_df: num("min_doc_freq", 0.0),
    })
}

/// Lucene's `DirectSpellChecker.suggestSimilar`: terms within `max_edits`, scored `1 - edits / shorter
/// length`, best first.
fn similar(g: &Generator, dict: &Dict, word: &str) -> Vec<(String, f64)> {
    let w: Vec<char> = word.chars().collect();
    let own = dict.df(word);
    if w.len() < g.min_word || (g.mode == "missing" && own > 0) {
        return vec![];
    }
    let limit = if g.max_tf >= 1.0 {
        g.max_tf
    } else {
        (g.max_tf as f32 * dict.max_doc as f32).ceil() as f64
    };
    if own as f64 > limit {
        return vec![];
    }
    let min_df = if g.min_df >= 1.0 {
        g.min_df
    } else {
        g.min_df * dict.max_doc as f64
    };
    let mut out: Vec<(f32, u64, String)> = Vec::new();
    // (the prefix as bytes: most terms are passed over without being taken apart)
    let head: String = w[..g.prefix_len.min(w.len())].iter().collect();
    let mut c: Vec<char> = Vec::new();
    for (cand, (df, _)) in &dict.terms {
        crate::util::paced(1);
        if !cand.starts_with(&head)
            || cand.len() > (w.len() + g.max_edits) * 4
            || cand == word
            || (*df as f64) < min_df
            || (g.mode == "popular" && *df <= own)
        {
            continue;
        }
        c.clear();
        c.extend(cand.chars());
        if c.len().abs_diff(w.len()) > g.max_edits
            || c.len() < g.prefix_len
            || c[..g.prefix_len.min(c.len())] != w[..g.prefix_len.min(w.len())]
        {
            continue;
        }
        let ed = crate::suggest::edits(&w, &c);
        if ed == 0 || ed > g.max_edits {
            continue;
        }
        let score = 1.0 - ed as f32 / c.len().min(w.len()) as f32;
        if score as f64 >= g.accuracy {
            out.push((score, *df, cand.clone()));
        }
    }
    out.sort_by(|a, b| b.0.total_cmp(&a.0).then(b.1.cmp(&a.1)).then(a.2.cmp(&b.2)));
    out.truncate(g.size);
    out.into_iter().map(|(s, _, t)| (t, s as f64)).collect()
}

enum Smoothing {
    StupidBackoff(f64),
    Laplace(f64),
}

struct Model<'a> {
    dict: &'a Dict,
    num_terms: f64,
    sep: String,
    gram: usize,
    smoothing: Smoothing,
    real_word: f64,
}

impl Model<'_> {
    fn freq(&self, parts: &[&str]) -> f64 {
        self.dict.ttf(&parts.join(&self.sep)) as f64
    }

    fn unigram(&self, w: &Candidate) -> f64 {
        let v = self.dict.sum_ttf as f64;
        match self.smoothing {
            Smoothing::Laplace(a) => (self.freq(&[&w.term]) + a) / (v + a * self.num_terms),
            Smoothing::StupidBackoff(_) => (1.0 + self.freq(&[&w.term])) / (v + self.num_terms),
        }
    }

    fn bigram(&self, w: &Candidate, w1: &Candidate) -> f64 {
        let count = self.freq(&[&w1.term, &w.term]);
        match self.smoothing {
            Smoothing::Laplace(a) => (count + a) / (w1.ttf as f64 + a * self.num_terms),
            Smoothing::StupidBackoff(d) => {
                if count < 1.0 {
                    d * self.unigram(w)
                } else {
                    count / (w1.ttf as f64 + 0.00000000001)
                }
            }
        }
    }

    fn trigram(&self, w: &Candidate, w1: &Candidate, w2: &Candidate) -> f64 {
        let count = self.freq(&[&w2.term, &w1.term, &w.term]);
        match self.smoothing {
            Smoothing::Laplace(a) => (count + a) / (self.freq(&[&w2.term, &w1.term]) + a * self.num_terms),
            Smoothing::StupidBackoff(d) => {
                if count < 1.0 {
                    d * self.bigram(w, w1)
                } else {
                    count / (self.freq(&[&w2.term, &w1.term]) + 0.00000000001)
                }
            }
        }
    }

    fn channel(&self, c: &Candidate) -> f64 {
        if c.distance == 1.0 {
            self.real_word
        } else {
            c.distance
        }
    }

    /// `exp(Σ log10(channel · P))` of a whole path.
    fn score(&self, path: &[&Candidate]) -> f64 {
        let mut sum = 0.0;
        for at in 0..path.len() {
            let w = path[at];
            let p = if at == 0 || self.gram == 1 {
                self.unigram(w)
            } else if at == 1 || self.gram == 2 {
                self.bigram(w, path[at - 1])
            } else {
                self.trigram(w, path[at - 1], path[at - 2])
            };
            sum += (self.channel(w) * p).log10();
        }
        sum.exp()
    }
}

/// An analyzer without its trailing shingle filter (the text is read as single words), and the separator
/// of the filter.
fn unigram_analyzer(a: &Analyzer) -> (Analyzer, Option<String>) {
    let mut a = a.clone();
    let mut shingle = None;
    while let Some(Filter::Shingle(o)) = a.filters.last() {
        shingle = Some(o.sep.clone());
        a.filters.pop();
    }
    (a, shingle)
}

pub fn phrase(text: &str, p: &J, targets: &[Target]) -> EsResult<Vec<J>> {
    let o = p
        .as_object()
        .ok_or_else(|| EsError::parsing("[phrase] suggestion must be an object"))?;
    const KNOWN: &[&str] = &[
        "field",
        "analyzer",
        "size",
        "shard_size",
        "gram_size",
        "real_word_error_likelihood",
        "confidence",
        "max_errors",
        "separator",
        "token_limit",
        "highlight",
        "smoothing",
        "direct_generator",
        "force_unigrams",
        "collate",
    ];
    if let Some(k) = o.keys().find(|k| !KNOWN.contains(&k.as_str())) {
        return Err(EsError::parsing(format!("suggester[phrase] doesn't support field [{k}]")).at_value(k));
    }
    if o.contains_key("collate") {
        return Err(EsError::unsupported("[collate] of a phrase suggestion"));
    }
    let field = o
        .get("field")
        .and_then(|x| x.as_str())
        .ok_or_else(|| EsError::illegal("the required field option [field] is missing"))?;
    let num = |k: &str, d: f64| o.get(k).and_then(|x| x.as_f64()).unwrap_or(d);
    let Some((dict, analyzer)) = Dict::load(field, targets)? else {
        // (found on the shards in Elasticsearch: a shard failure)
        let e = EsError::illegal(format!("no mapping found for field [{field}]"));
        return Err(match targets.first() {
            Some(t) => EsError::shard_failure(e, &t.index.name),
            None => e,
        });
    };
    let analyzer = match o.get("analyzer").and_then(|x| x.as_str()) {
        Some(name) => match targets.first() {
            Some(t) => t.index.analyzers.get(name)?,
            None => analyzer,
        },
        None => analyzer,
    };
    let (words, shingle) = unigram_analyzer(&analyzer);
    let gram = match o.get("gram_size") {
        Some(g) => g.as_u64().unwrap_or(1).max(1) as usize,
        // (Elasticsearch 9 does not take it from the field's shingle filter: one unless given)
        None => 1,
    };
    if gram > 3 {
        return Err(EsError::unsupported("[gram_size] above 3"));
    }
    let sep = o
        .get("separator")
        .and_then(|x| x.as_str())
        .map(String::from)
        .or(shingle)
        .unwrap_or_else(|| " ".into());
    let smoothing = match o.get("smoothing") {
        None => Smoothing::StupidBackoff(0.4),
        Some(J::Object(m)) => match m.iter().next() {
            Some((k, v)) if k == "stupid_backoff" => {
                Smoothing::StupidBackoff(v.get("discount").and_then(|x| x.as_f64()).unwrap_or(0.4))
            }
            Some((k, v)) if k == "laplace" => {
                Smoothing::Laplace(v.get("alpha").and_then(|x| x.as_f64()).unwrap_or(0.5))
            }
            Some((k, _)) if k == "linear_interpolation" => {
                return Err(EsError::unsupported("[linear_interpolation] smoothing"))
            }
            Some((k, _)) => {
                return Err(EsError::parsing(format!(
                    "suggester[phrase] doesn't support object field [{k}]"
                )))
            }
            None => Smoothing::StupidBackoff(0.4),
        },
        Some(_) => return Err(EsError::parsing("[smoothing] must be an object")),
    };
    // (floats in Elasticsearch)
    let real_word = num("real_word_error_likelihood", 0.95) as f32 as f64;
    let confidence = num("confidence", 1.0) as f32 as f64;
    let max_errors = num("max_errors", 1.0) as f32 as f64;
    let size = num("size", 5.0) as usize;
    let shard_size = o
        .get("shard_size")
        .and_then(|x| x.as_f64())
        .map_or(size.max(5), |x| x as usize);
    let token_limit = num("token_limit", 10.0) as usize;
    let (pre, post) = match o.get("highlight") {
        Some(h) => (
            h.get("pre_tag").and_then(|x| x.as_str()).map(String::from),
            h.get("post_tag").and_then(|x| x.as_str()).map(String::from),
        ),
        None => (None, None),
    };
    // generators: the given ones, or one over the field itself
    let mut gens = Vec::new();
    match o.get("direct_generator") {
        Some(J::Array(a)) => {
            for g in a {
                gens.push(generator(
                    g.as_object()
                        .ok_or_else(|| EsError::parsing("[direct_generator] must be an object"))?,
                )?);
            }
        }
        Some(_) => return Err(EsError::parsing("[direct_generator] must be an array")),
        None => {}
    }
    if gens.is_empty() {
        gens.push(generator(json!({"field": field}).as_object().unwrap_or(&Map::new()))?);
    }
    // (the dictionary of the suggest field is loaded once; a generator over another field loads its own once)
    let mut other: HashMap<&str, Arc<Dict>> = HashMap::new();
    for g in &gens {
        if g.field != field && !other.contains_key(g.field.as_str()) {
            match Dict::load(&g.field, targets)? {
                Some((d, _)) => other.insert(g.field.as_str(), d),
                None => return Err(EsError::illegal(format!("no mapping found for field [{}]", g.field))),
            };
        }
    }
    let dicts: Vec<&Dict> = gens
        .iter()
        .map(|g| &**other.get(g.field.as_str()).unwrap_or(&dict))
        .collect();
    let utf16_len = text.encode_utf16().count();
    let entry = |options: Vec<J>| json!({"text": text, "offset": 0, "length": utf16_len, "options": options});
    let tokens = words.analyze(text);
    if tokens.is_empty() || tokens.len() > token_limit {
        return Ok(vec![entry(vec![])]);
    }
    if tokens.len() > MAX_TOKENS {
        return Err(EsError::illegal(format!(
            "[phrase] suggestion of a text of [{}] terms: the most is [{MAX_TOKENS}]",
            tokens.len()
        )));
    }
    // candidate sets: the input's own term and the candidates of every generator, best `shard_size` kept
    let first = dicts[0];
    let mut sets: Vec<(Candidate, Vec<Candidate>)> = Vec::new();
    for tok in &tokens {
        let ttf = first.ttf(&tok.term);
        let original = Candidate {
            term: tok.term.clone(),
            ttf,
            distance: real_word,
            score: real_word * (ttf as f64 + 1.0) / (first.sum_ttf as f64 + 1.0),
            user: true,
        };
        let mut cands: Vec<Candidate> = Vec::new();
        for (g, d) in gens.iter().zip(&dicts) {
            for (term, dist) in similar(g, d, &tok.term) {
                let ttf = d.ttf(&term);
                cands.push(Candidate {
                    term,
                    ttf,
                    distance: dist,
                    score: dist * (ttf as f64 + 1.0) / (d.sum_ttf as f64 + 1.0),
                    user: false,
                });
            }
        }
        crate::util::paced(cands.len());
        cands.sort_by(|a, b| b.score.total_cmp(&a.score).then(b.term.cmp(&a.term)));
        cands.dedup_by(|a, b| a.term == b.term);
        let mut seen = std::collections::HashSet::new();
        cands.retain(|c| seen.insert(c.term.clone()));
        cands.truncate(shard_size);
        sets.push((original, cands));
    }
    let model = Model {
        dict: &dict,
        num_terms: dict.terms.len() as f64,
        sep,
        gram,
        smoothing,
        real_word,
    };
    let cutoff = if confidence > 0.0 {
        let path: Vec<&Candidate> = sets.iter().map(|s| &s.0).collect();
        model.score(&path) * confidence
    } else {
        f64::MIN_POSITIVE
    };
    let errors = if max_errors >= 1.0 {
        max_errors as usize
    } else {
        (max_errors * sets.len() as f64 + 0.5).floor() as usize
    };
    // every path with at most `errors` changed tokens
    let mut found: Vec<(f64, Vec<&Candidate>)> = Vec::new();
    fn walk<'a>(
        sets: &'a [(Candidate, Vec<Candidate>)],
        path: &mut Vec<&'a Candidate>,
        left: usize,
        model: &Model,
        cutoff: f64,
        found: &mut Vec<(f64, Vec<&'a Candidate>)>,
        budget: &mut usize,
    ) -> bool {
        if *budget == 0 {
            return false;
        }
        *budget -= 1;
        let pos = path.len();
        // (the score looks up each word of a path)
        crate::util::paced(if pos == sets.len() { 1 + 4 * pos } else { 1 });
        if pos == sets.len() {
            let s = model.score(path);
            if s > cutoff {
                found.push((s, path.clone()));
            }
            return true;
        }
        path.push(&sets[pos].0);
        let ok = walk(sets, path, left, model, cutoff, found, budget);
        path.pop();
        if !ok {
            return false;
        }
        if left > 0 {
            for c in &sets[pos].1 {
                path.push(c);
                let ok = walk(sets, path, left - 1, model, cutoff, found, budget);
                path.pop();
                if !ok {
                    return false;
                }
            }
        }
        true
    }
    // every correction is enumerated: the work grows as (candidates + 1)^errors, so it is bounded and a request
    // over the bound fails rather than pinning a search thread
    let mut budget = MAX_PATHS;
    if !walk(&sets, &mut Vec::new(), errors, &model, cutoff, &mut found, &mut budget) {
        return Err(EsError::illegal(format!(
            "[phrase] suggestion would explore more than [{MAX_PATHS}] corrections; lower [max_errors], [shard_size] or [token_limit]"
        )));
    }
    found.sort_by(|a, b| {
        b.0.total_cmp(&a.0).then_with(|| {
            for (x, y) in a.1.iter().zip(&b.1) {
                let c = x.term.cmp(&y.term);
                if c != std::cmp::Ordering::Equal {
                    return c;
                }
            }
            std::cmp::Ordering::Equal
        })
    });
    found.truncate(size);
    let options = found
        .into_iter()
        .map(|(s, path)| {
            let text = path.iter().map(|c| c.term.as_str()).collect::<Vec<_>>().join(" ");
            let mut opt = json!({"text": text, "score": crate::search::score_json(s as f32)});
            if let (Some(pre), Some(post)) = (&pre, &post) {
                let h = path
                    .iter()
                    .map(|c| {
                        if c.user {
                            c.term.clone()
                        } else {
                            format!("{pre}{}{post}", c.term)
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(" ");
                opt["highlighted"] = json!(h);
            }
            opt
        })
        .collect();
    Ok(vec![entry(options)])
}
