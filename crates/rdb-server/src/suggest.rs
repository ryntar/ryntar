//! Suggesters of a search request (`suggest`). The `completion` suggester runs over `completion` fields:
//! their inputs are indexed, analyzed as the `simple` analyzer does, as the keyword terms of the field; a
//! prefix query finds the documents, and their `_source` gives the inputs and weights the options show.

use serde_json::{json, Map, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};

/// The analyzed form of an input or prefix: lowercase words of letters, one space between them (the
/// `simple` analyzer, separators preserved).
pub fn analyze(s: &str) -> String {
    let mut out = String::new();
    for w in s.split(|c: char| !c.is_alphabetic()).filter(|w| !w.is_empty()) {
        if !out.is_empty() {
            out.push(' ');
        }
        out.extend(w.chars().flat_map(char::to_lowercase));
    }
    out
}

/// The inputs of a completion value with their weights: a string, an array of strings, or
/// `{"input": ..., "weight": n}`.
pub fn inputs(v: &J) -> Result<Vec<(String, i64)>, String> {
    Ok(match v {
        J::String(s) => vec![(s.clone(), 1)],
        J::Array(a) => {
            let mut out = Vec::new();
            for x in a {
                out.extend(inputs(x)?);
            }
            out
        }
        J::Object(o) => {
            if let Some(k) = o.keys().find(|k| !matches!(k.as_str(), "input" | "weight")) {
                return Err(format!("unknown field name [{k}], must be one of [input, weight]"));
            }
            let weight = match o.get("weight") {
                None => 1,
                Some(J::Number(n)) => {
                    let w = n.as_i64().ok_or("weight must be an integer")?;
                    if !(0..=i32::MAX as i64).contains(&w) {
                        return Err(format!("weight must be in the interval [0..2147483647], but was [{w}]"));
                    }
                    w
                }
                Some(J::String(s)) => {
                    let w: i64 = s.parse().map_err(|_| "weight must be an integer")?;
                    if !(0..=i32::MAX as i64).contains(&w) {
                        return Err(format!("weight must be in the interval [0..2147483647], but was [{w}]"));
                    }
                    w
                }
                Some(_) => return Err("weight must be a number or a string".into()),
            };
            let mut out = Vec::new();
            match o.get("input") {
                Some(J::String(s)) => out.push((s.clone(), weight)),
                Some(J::Array(a)) => {
                    for x in a {
                        out.push((x.as_str().ok_or("input must be a string")?.to_string(), weight));
                    }
                }
                Some(J::Null) | None => {}
                Some(_) => return Err("input must be a string or an array".into()),
            }
            out
        }
        J::Null => vec![],
        other => vec![(other.to_string(), 1)],
    })
}

/// A completion field of an index: where in a document its values are.
struct Inputs {
    paths: Vec<String>,
    longest: usize,
}

/// `max_input_length` of a completion field.
pub fn longest(f: &crate::mapping::FieldDef) -> usize {
    let given = f.extra.get("max_input_length").and_then(J::as_u64);
    given.map_or(50, |n| n as usize)
}

/// What a completion field keeps of an input: its first `longest` UTF-16 units, no character cut in two.
pub fn kept(mut input: String, longest: usize) -> String {
    if input.len() > longest {
        let mut units = 0;
        let over = input.char_indices().find(|(_, c)| {
            let before = units;
            units += c.len_utf16();
            before >= longest
        });
        if let Some((at, _)) = over {
            input.truncate(at);
        }
    }
    input
}

impl Inputs {
    /// Those of `field`, which may be an alias.
    fn of(m: &crate::mapping::Mapping, field: &str) -> EsResult<Inputs> {
        let f = m
            .get(field)
            .filter(|f| !f.hidden)
            .ok_or_else(|| EsError::illegal(format!("no mapping found for field [{field}]")))?;
        let f = f.alias_of.as_deref().and_then(|t| m.get(t)).unwrap_or(f);
        if f.declared.as_deref() != Some("completion") {
            return Err(EsError::illegal(format!(
                "Field [{field}] is not a completion suggest field"
            )));
        }
        if f.nested.is_some() {
            return Err(EsError::unsupported(format!(
                "completion suggestions on [{field}], a field of nested objects"
            )));
        }
        let paths = [&f.source_path].into_iter().chain(&f.copy_from).cloned().collect();
        let longest = longest(f);
        Ok(Inputs { paths, longest })
    }

    fn read(&self, source: &J) -> Vec<(String, i64)> {
        let mut found = Vec::new();
        for p in &self.paths {
            crate::hitfields::source_values(source, p, &mut found);
        }
        let all = found.into_iter().flat_map(|v| inputs(v).unwrap_or_default());
        all.map(|(input, weight)| (kept(input, self.longest), weight)).collect()
    }
}

/// A number of an option that counts something.
fn count(o: &Map<String, J>, key: &str, default: usize) -> EsResult<usize> {
    let n = match o.get(key) {
        None => return Ok(default),
        Some(J::Number(n)) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Some(J::String(s)) => s.trim().parse().ok(),
        Some(_) => None,
    };
    match n {
        Some(n) if n > i32::MAX as i64 => Err(EsError::x_content(format!(
            "[{{pos}}] Numeric value ({n}) out of range of int (-2147483648 - 2147483647)"
        ))
        .at_value(key)),
        Some(n) if n > 0 => Ok(n as usize),
        Some(n) if key == "shard_size" => Err(EsError::illegal(format!("ShardSize must be positive but was: {n}"))),
        Some(_) => Err(EsError::illegal(format!("{key} must be positive"))),
        None => Err(EsError::parsing(format!("suggester parsing failed on [{key}]")).at_value(key)),
    }
}

/// Runs the suggesters of `suggest` over `index` and returns the `suggest` section of the response.
/// `source` is the `_source` option of the request: the options show the source as the hits would. `params`: those of
/// its URL.
pub fn run(
    srv: &Server,
    index: &str,
    suggest: &J,
    source: Option<&J>,
    params: &[(String, String)],
    targets: &[crate::search::Target],
) -> EsResult<J> {
    let o = suggest
        .as_object()
        .ok_or_else(|| EsError::parsing("[suggest] must be an object"))?;
    let global = o.get("text").and_then(|x| x.as_str());
    let mut out = Map::new();
    for (name, def) in o {
        if name == "text" {
            continue;
        }
        crate::memgov::check_search("suggest")?;
        let d = def
            .as_object()
            .ok_or_else(|| EsError::parsing(format!("suggestion [{name}] must be an object")))?;
        let text = d.get("prefix").or(d.get("text")).and_then(|x| x.as_str()).or(global);
        if d.contains_key("regex") {
            return Err(EsError::unsupported("[regex] completion suggestions"));
        }
        let entry = if let Some(c) = d.get("completion") {
            let text = text.ok_or_else(|| EsError::illegal("[prefix] is required for a completion suggestion"))?;
            completion(srv, index, text, c, source, params)?
        } else if let Some(t) = d.get("term") {
            let text = text.ok_or_else(|| EsError::illegal("[text] is required for a term suggestion"))?;
            return_entries(&mut out, name, term(text, t, targets)?);
            continue;
        } else if let Some(p) = d.get("phrase") {
            let text = text.ok_or_else(|| EsError::illegal("[text] is required for a phrase suggestion"))?;
            return_entries(&mut out, name, crate::phrase::phrase(text, p, targets)?);
            continue;
        } else {
            return Err(EsError::illegal(format!("suggestion [{name}] has no suggester")));
        };
        out.insert(name.clone(), J::Array(vec![entry]));
    }
    Ok(J::Object(out))
}

fn completion(
    srv: &Server,
    index: &str,
    text: &str,
    c: &J,
    source: Option<&J>,
    params: &[(String, String)],
) -> EsResult<J> {
    let field = c
        .get("field")
        .and_then(|x| x.as_str())
        .ok_or_else(|| EsError::illegal("[field] is required for a completion suggestion"))?;
    if let Some(k) = c.as_object().and_then(|o| {
        o.keys()
            .find(|k| !matches!(k.as_str(), "field" | "size" | "skip_duplicates"))
    }) {
        return Err(EsError::unsupported(format!("completion suggestion option [{k}]")));
    }
    let none = Map::new();
    let size = count(c.as_object().unwrap_or(&none), "size", 5)?;
    // (an index without the field has no options; it is an error when none has it)
    let mut fields: std::collections::HashMap<String, Inputs> = Default::default();
    let mut wrong = None;
    for i in crate::join::indices_of(srv, index)? {
        match Inputs::of(&i.mapping(), field) {
            Ok(f) => {
                fields.insert(i.name.clone(), f);
            }
            Err(e) => wrong = wrong.or(Some(e)),
        }
    }
    if let Some(e) = wrong.filter(|_| fields.is_empty()) {
        return Err(e);
    }
    let skip_dups = c.get("skip_duplicates").and_then(|x| x.as_bool()).unwrap_or(false);
    let prefix = analyze(text);
    // (the shards the request goes to)
    let shards: Vec<(String, String)> = params
        .iter()
        .filter(|(k, _)| k == "routing" || k == "preference")
        .cloned()
        .collect();
    let found = crate::join::search_wide_with(
        srv,
        index,
        shards,
        json!({
            "query": {"prefix": {field: prefix}}, "size": 10000, "track_total_hits": 10001,
            "_source": match source.and_then(|s| s.get("exclude_vectors")) {
                Some(x) => json!({"exclude_vectors": x}),
                None => json!(true),
            },
        }),
    )?;
    // options are ranked by weight over the hits read here: past 10000 matches the best ones could be missed
    if found["hits"]["total"]["value"].as_u64().unwrap_or(0) > 10000 {
        return Err(EsError::unsupported(format!(
            "completion suggestions on [{field}] for a prefix that matches more than 10000 documents"
        )));
    }
    // (the source that is shown is that of the document that was found, whatever was written since)
    let shown = crate::search::parse_source(source)?;
    // one option per document: its best input
    let mut options: Vec<(i64, String, J)> = Vec::new();
    for h in found["hits"]["hits"].as_array().into_iter().flatten() {
        let src = crate::util::source_of(h);
        let Some(f) = h["_index"].as_str().and_then(|i| fields.get(i)) else {
            continue;
        };
        let best = f
            .read(&src)
            .into_iter()
            .filter(|(i, _)| analyze(i).starts_with(&prefix))
            .max_by(|a, b| a.1.cmp(&b.1).then(b.0.cmp(&a.0)));
        if let Some((input, weight)) = best {
            let mut opt = Map::new();
            opt.insert("text".into(), J::String(input.clone()));
            opt.insert("_index".into(), h["_index"].clone());
            opt.insert("_id".into(), h["_id"].clone());
            opt.insert("_score".into(), json!(weight as f64));
            if let Some(x) = crate::search::filter_source(&src, &shown) {
                opt.insert("_source".into(), x);
            }
            options.push((weight, input, J::Object(opt)));
        }
    }
    options.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    if skip_dups {
        let mut seen = std::collections::HashSet::new();
        options.retain(|(_, t, _)| seen.insert(t.clone()));
    }
    options.truncate(size);
    Ok(json!({
        "text": text,
        "offset": 0,
        "length": text.encode_utf16().count(),
        "options": options.into_iter().map(|(_, _, o)| o).collect::<Vec<_>>(),
    }))
}

fn return_entries(out: &mut Map<String, J>, name: &str, entries: Vec<J>) {
    out.insert(name.to_string(), J::Array(entries));
}

/// Finds the terms of a dictionary within `max` [`edits`] of a word. The terms come in order, so a term goes on with the
/// table of the one before from where the two differ, and those that begin with what is too far already are not looked
/// at.
struct Near<'w> {
    word: &'w [char],
    max: usize,
    /// the characters the rows are of
    term: Vec<char>,
    /// The rows of the table, one after another: the first is that of no character. Of row `i` only the cells from `i -
    /// max` to `i + max` are there, as all others are too far; and what is too far is `max + 1`.
    rows: Vec<u8>,
    /// where all distances are too large
    dead: Vec<u8>,
}

impl<'w> Near<'w> {
    fn new(word: &'w [char], max: usize) -> Near<'w> {
        let first = (0..=2 * max).map(|k| {
            if k < max || k - max > word.len() {
                max + 1
            } else {
                k - max
            }
        });
        Near {
            word,
            max,
            term: Vec::new(),
            rows: first.map(|d| d as u8).collect(),
            dead: Vec::new(),
        }
    }

    /// How far `term` is, if it is another word no more than `max` away.
    fn within(&mut self, term: &str) -> Option<usize> {
        if !self.dead.is_empty() && term.as_bytes().starts_with(&self.dead) {
            return None;
        }
        self.dead.clear();
        let (w, max, wide) = (self.word, self.max, 2 * self.max + 1);
        let far = max as u8 + 1;
        let same = term.chars().zip(&self.term).take_while(|(a, b)| a == *b).count();
        self.term.truncate(same);
        self.rows.truncate((same + 1) * wide);
        for (at, c) in term.char_indices().skip(same) {
            self.term.push(c);
            let i = self.term.len();
            let (one, mut least) = ((i - 1) * wide, far);
            for k in 0..wide {
                let r = &self.rows;
                let d = match (i + k).checked_sub(max) {
                    Some(0) => (i as u8).min(far),
                    Some(j) if j <= w.len() => {
                        let mut d = r[one + k] + u8::from(c != w[j - 1]);
                        if k + 1 < wide {
                            d = d.min(r[one + k + 1] + 1);
                        }
                        if k > 0 {
                            d = d.min(r[one + wide + k - 1] + 1);
                        }
                        if i > 1 && j > 1 && c == w[j - 2] && self.term[i - 2] == w[j - 1] {
                            d = d.min(r[one - wide + k] + 1);
                        }
                        d.min(far)
                    }
                    _ => far,
                };
                self.rows.push(d);
                least = least.min(d);
            }
            // (a transposition reaches over one row)
            if least == far && self.rows[one..one + wide].iter().all(|d| usize::from(*d) >= max) {
                self.dead.extend_from_slice(&term.as_bytes()[..at + c.len_utf8()]);
                return None;
            }
        }
        let k = (w.len() + max).checked_sub(self.term.len()).filter(|k| *k < wide)?;
        let d = usize::from(self.rows[self.term.len() * wide + k]);
        (d > 0 && d <= max).then_some(d)
    }
}

/// Edit distance with transpositions (optimal string alignment), as Lucene's fuzzy automata count it.
pub fn edits(a: &[char], b: &[char]) -> usize {
    let m = b.len();
    // (the row being made and the two before it)
    let (mut far, mut last, mut row) = (vec![0usize; m + 1], (0..=m).collect::<Vec<_>>(), vec![0usize; m + 1]);
    for i in 1..=a.len() {
        crate::util::paced(1 + m / 8);
        row[0] = i;
        for j in 1..=m {
            let cost = usize::from(a[i - 1] != b[j - 1]);
            row[j] = (last[j] + 1).min(row[j - 1] + 1).min(last[j - 1] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                row[j] = row[j].min(far[j - 2] + 1);
            }
        }
        std::mem::swap(&mut far, &mut last);
        std::mem::swap(&mut last, &mut row);
    }
    last[m]
}

/// The `term` suggester: for every term of the analyzed text, the terms of the field's dictionary within a
/// few edits, scored `1 - edits / shorter length` (Lucene's `DirectSpellChecker`).
fn term(text: &str, t: &J, targets: &[crate::search::Target]) -> EsResult<Vec<J>> {
    let o = t
        .as_object()
        .ok_or_else(|| EsError::parsing("[term] suggestion must be an object"))?;
    const KNOWN: &[&str] = &[
        "field",
        "analyzer",
        "size",
        "shard_size",
        "sort",
        "suggest_mode",
        "max_edits",
        "prefix_length",
        "min_word_length",
        "min_doc_freq",
        "max_term_freq",
        "accuracy",
        "max_inspections",
        "string_distance",
        "lowercase_terms",
    ];
    if let Some(k) = o.keys().find(|k| !KNOWN.contains(&k.as_str())) {
        return Err(EsError::parsing(format!("suggester[term] doesn't support field [{k}]")).at_value(k));
    }
    match o.get("string_distance").map(crate::query::json_text).as_deref() {
        None | Some("internal") => {}
        Some("damerau_levenshtein" | "levenshtein" | "jaro_winkler" | "ngram") => {
            return Err(EsError::unsupported("[string_distance] other than [internal]"))
        }
        Some(other) => return Err(EsError::illegal(format!("Illegal distance option {other}"))),
    }
    let field = o
        .get("field")
        .and_then(|x| x.as_str())
        .ok_or_else(|| EsError::illegal("[field] is a required option for a term suggestion"))?;
    const NAME: &str = "suggester[term]";
    for (k, v) in o {
        if v.is_null() || v.is_array() || v.is_object() {
            return Err(EsError::parsing(format!("{NAME} parsing failed on [{k}]")).at_value(k));
        }
    }
    let float = |k: &str, d: f32| -> EsResult<f32> { Ok(crate::query::float_option(NAME, t, k)?.unwrap_or(d)) };
    let share = |k: &str, d: f32, why: &str| match float(k, d)? {
        x if x < 0.0 || x >= 1.0 && x.fract() != 0.0 => Err(EsError::illegal(why.to_string())),
        // (the share as it was written, which a float is not)
        _ if o.get(k).is_some_and(J::is_f64) => Ok(o[k].as_f64().unwrap_or_default()),
        x => Ok(x.to_string().parse().unwrap_or(f64::from(x))),
    };
    let least = |k: &str, d: i32, least: i32, why: &str| match crate::query::int_option(NAME, t, k, d)? {
        n if n < least => Err(EsError::illegal(why.to_string())),
        n => Ok(n as usize),
    };
    let word = |k: &str| o.get(k).map(crate::query::json_text);
    let size = count(o, "size", 5)?;
    count(o, "shard_size", size)?;
    let max_edits = least("max_edits", 2, 1, "maxEdits must be between 1 and 2")?;
    if max_edits > 2 {
        return Err(EsError::illegal("maxEdits must be between 1 and 2"));
    }
    let prefix_len = least("prefix_length", 1, 0, "prefixLength must be positive")?;
    let min_word = least("min_word_length", 4, 1, "minWordLength must be greater or equal to 1")?;
    least("max_inspections", 5, 0, "maxInspections must be positive")?;
    let accuracy = float("accuracy", 0.5)?;
    if !(0.0..=1.0).contains(&accuracy) {
        return Err(EsError::illegal("accuracy must be between 0 and 1"));
    }
    let min_df = share("min_doc_freq", 0.0, "minDocFreq must be positive")?;
    let max_tf = share("max_term_freq", 0.01, "maxTermFreq must be positive")?;
    let none_of = |kind: &str, given: &str| {
        let what = "No enum constant org.elasticsearch.search.suggest";
        EsError::illegal(format!("{what}.{kind}.{}", given.to_uppercase()))
    };
    let mode = word("suggest_mode").map_or("missing".to_string(), |m| m.to_lowercase());
    if !matches!(mode.as_str(), "missing" | "popular" | "always") {
        return Err(none_of("term.TermSuggestionBuilder.SuggestMode", &mode));
    }
    let by_freq = match word("sort").map(|s| s.to_lowercase()).as_deref() {
        None | Some("score") => false,
        Some("frequency") => true,
        Some(other) => return Err(none_of("SortBy", other)),
    };
    // the term dictionaries of the field's segments: read per token (prefix and length filtered), the whole
    // dictionary is not materialized
    let mut segs: Vec<(&crate::index::SegState, rdb_common::sync::Arc<crate::text::TextField>)> = Vec::new();
    let mut num_docs = 0u64;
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
                "[term] suggestions on the [{}] field [{field}]",
                f.type_name()
            )));
        };
        if analyzer.is_none() {
            analyzer = Some(match word("analyzer") {
                Some(name) => (tg.index.analyzers.get(&name))
                    .map_err(|_| EsError::illegal(format!("analyzer [{name}] doesn't exists")))?,
                None => tg.index.analyzers.get(search_analyzer.as_ref().unwrap_or(a))?,
            });
        }
        for st in &tg.snap.segs {
            num_docs += st.live_count();
            segs.push((st, st.seg.text_field(f, &tg.index.analyzers)?));
        }
    }
    // live documents of a term over all segments; the lists of a segment with deletions are gone over once for all tokens
    const KEPT: usize = 100_000;
    let known = std::cell::RefCell::new(rustc_hash::FxHashMap::<(usize, usize), u64>::default());
    let live_freq = |i: usize, st: &crate::index::SegState, tf: &crate::text::TextField| -> EsResult<u64> {
        let docs = &tf.try_posting(i)?.docs;
        if st.live_count() == st.seg.rows as u64 {
            return Ok(docs.len() as u64);
        }
        let key = (std::ptr::from_ref(st) as usize, i);
        if let Some(n) = known.borrow().get(&key) {
            return Ok(*n);
        }
        crate::util::paced(docs.len());
        let n = docs.iter().filter(|d| st.live(**d)).count() as u64;
        let mut known = known.borrow_mut();
        if known.len() < KEPT {
            known.insert(key, n);
        }
        Ok(n)
    };
    let threshold = |x: f64| if x < 1.0 { x * num_docs as f64 } else { x };
    let Some(analyzer) = analyzer else {
        // (found on the shards in Elasticsearch: a shard failure)
        let e = EsError::illegal(format!("no mapping found for field [{field}]"));
        return Err(match targets.first() {
            Some(t) => EsError::shard_failure(e, &t.index.name),
            None => e,
        });
    };
    // (from the place asked for last: the tokens come in order)
    let last = std::cell::Cell::new((0usize, 0usize));
    let utf16 = |b: usize| {
        let (at, units) = last.get();
        let units = if b >= at {
            units + text[at..b].encode_utf16().count()
        } else {
            units - text[b..at].encode_utf16().count()
        };
        last.set((b, units));
        units
    };
    let mut entries = Vec::new();
    for tok in analyzer.analyze(text) {
        // (the text of the request may serve any number of suggestions)
        crate::memgov::check_search("suggest")?;
        crate::util::paced(16 * (1 + segs.len()));
        let word: Vec<char> = tok.term.chars().collect();
        let mut own = 0u64;
        for (st, tf) in &segs {
            if let Some(i) = tf.find(&tok.term)? {
                own += live_freq(i, st, tf)?;
            }
        }
        let mut options: Vec<(f32, u64, String)> = Vec::new();
        let skip = word.len() < min_word
            || word.len() < prefix_len
            || (mode == "missing" && own > 0)
            || (mode != "missing" && own as f64 > threshold(max_tf).ceil());
        if !skip {
            // candidates within `max_edits` sharing the first `prefix_length` characters: term → live documents
            let prefix: String = word[..prefix_len].iter().collect();
            let mut cands: crate::btree::BTreeMap<String, (u64, usize)> = crate::btree::BTreeMap::new();
            for (st, tf) in &segs {
                let mut near = Near::new(&word, max_edits);
                tf.each_prefixed(&prefix, |i, cand| {
                    if let Some(ed) = near.within(cand) {
                        let n = live_freq(i, st, tf)?;
                        if n > 0 {
                            cands.entry(cand.to_string()).or_insert((0, ed)).0 += n;
                        }
                    }
                    Ok(())
                })?;
            }
            // (Lucene asks for more documents than a number, and for no fewer than a share)
            let least = threshold(min_df).trunc() + f64::from(min_df >= 1.0);
            for (cand, (freq, ed)) in cands {
                if (freq as f64) < least || (mode == "popular" && freq <= own) {
                    continue;
                }
                let score = 1.0 - ed as f32 / cand.chars().count().min(word.len()) as f32;
                if score >= accuracy {
                    options.push((score, freq, cand));
                }
            }
        }
        options.sort_by(|a, b| {
            let (s, f) = (b.0.total_cmp(&a.0), b.1.cmp(&a.1));
            (if by_freq { f.then(s) } else { s.then(f) }).then(a.2.cmp(&b.2))
        });
        options.truncate(size);
        entries.push(json!({
            "text": crate::util::utf8_json(&tok.term),
            "offset": utf16(tok.start as usize),
            "length": utf16(tok.end as usize) - utf16(tok.start as usize),
            "options": options.into_iter().map(|(s, f, t)| json!({"text": t, "score": crate::search::score_json(s), "freq": f})).collect::<Vec<_>>(),
        }));
    }
    Ok(entries)
}

/// The definitions of `suggest` that read the term dictionaries of the shards (term and phrase), and the
/// others (completion, answered with searches). The global `text` goes with both.
pub fn split_by_shard(suggest: &J) -> (Option<J>, Option<J>) {
    let Some(o) = suggest.as_object() else {
        return (None, Some(suggest.clone()));
    };
    let (mut shard, mut other) = (Map::new(), Map::new());
    for (k, v) in o {
        if k == "text" {
            shard.insert(k.clone(), v.clone());
            other.insert(k.clone(), v.clone());
        } else if v.get("term").is_some() || v.get("phrase").is_some() {
            shard.insert(k.clone(), v.clone());
        } else {
            other.insert(k.clone(), v.clone());
        }
    }
    let some = |m: Map<String, J>| m.keys().any(|k| k != "text").then_some(J::Object(m));
    (some(shard), some(other))
}

/// Joins the term and phrase suggestions of several shards as Elasticsearch reduces them: the options of an
/// entry with the same text are one, with the frequencies added and the best score kept, sorted again and
/// cut to the suggestion's size.
pub fn reduce(defs: &J, parts: Vec<J>) -> J {
    let mut out = Map::new();
    let Some(d) = defs.as_object() else {
        return J::Object(out);
    };
    for (name, def) in d {
        if name == "text" {
            continue;
        }
        let (kind, by_freq) = match (def.get("term"), def.get("phrase")) {
            (Some(t), _) => {
                let by = t.get("sort").and_then(|s| s.as_str());
                (t, by.is_some_and(|s| s.eq_ignore_ascii_case("frequency")))
            }
            (_, Some(p)) => (p, false),
            _ => continue,
        };
        // (as the shards read it: what they refuse does not come here)
        let size = kind.as_object().map_or(Ok(5), |o| count(o, "size", 5)).unwrap_or(5);
        let mut entries: Vec<J> = Vec::new();
        // (where the option of a text is, by entry)
        let mut places: Vec<std::collections::HashMap<&str, usize>> = Vec::new();
        for p in &parts {
            for (i, e) in p[name].as_array().into_iter().flatten().enumerate() {
                if entries.len() <= i {
                    let mut e = e.clone();
                    e["options"] = json!([]);
                    entries.push(e);
                    places.push(Default::default());
                }
                let opts = entries[i]["options"].as_array_mut().expect("options");
                for o in e["options"].as_array().into_iter().flatten() {
                    crate::util::paced(1);
                    let text = o["text"].as_str().unwrap_or_default();
                    match places[i].get(text).map(|at| &mut opts[*at]) {
                        Some(x) => {
                            if let (Some(a), Some(b)) = (x["freq"].as_u64(), o["freq"].as_u64()) {
                                x["freq"] = json!(a + b);
                            }
                            if o["score"].as_f64() > x["score"].as_f64() {
                                x["score"] = o["score"].clone();
                            }
                        }
                        None => {
                            places[i].insert(text, opts.len());
                            opts.push(o.clone());
                        }
                    }
                }
            }
        }
        for e in &mut entries {
            let opts = e["options"].as_array_mut().expect("options");
            opts.sort_by(|a, b| {
                let s = b["score"]
                    .as_f64()
                    .unwrap_or(0.0)
                    .total_cmp(&a["score"].as_f64().unwrap_or(0.0));
                let f = b["freq"].as_u64().cmp(&a["freq"].as_u64());
                let t = a["text"].as_str().cmp(&b["text"].as_str());
                (if by_freq { f.then(s) } else { s.then(f) }).then(t)
            });
            opts.truncate(size);
        }
        out.insert(name.clone(), J::Array(entries));
    }
    J::Object(out)
}

#[test]
fn near_agrees_with_the_whole_table() {
    let mut words = vec![Vec::new()];
    for n in 0..5 {
        let more: Vec<Vec<char>> = words
            .iter()
            .filter(|w| w.len() == n)
            .flat_map(|w| ['a', 'b', 'c'].map(|c| w.iter().copied().chain([c]).collect()))
            .collect();
        words.extend(more);
    }
    let mut terms: Vec<String> = words.iter().map(|w| w.iter().collect()).collect();
    terms.sort_unstable();
    for a in &words {
        for max in 1..=2 {
            let mut near = Near::new(a, max);
            for b in &terms {
                let ed = edits(a, &b.chars().collect::<Vec<_>>());
                assert_eq!(near.within(b), (ed > 0 && ed <= max).then_some(ed), "{a:?} {b:?} {max}");
            }
        }
    }
}
