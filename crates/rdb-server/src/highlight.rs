//! `highlight` of a request: its options as Elasticsearch reads them, and the fragments of a field's text (the unified
//! highlighter). Which words are marked is in [`crate::marks`].
use crate::error::{EsError, EsResult};
use crate::index::SegState;
use crate::mapping::{FType, FieldDef};
use crate::query::{did_you_mean, ShardCtx, Q};
use rdb_common::sync::Arc;
use serde_json::{Map, Value as J};

/// The most fields one request may highlight.
const MAX_HIGHLIGHTS: usize = 4096;
/// `index.highlight.max_analyzed_offset` of an index that does not set it.
const MAX_ANALYZED_OFFSET: usize = 1_000_000;
const MAX_FRAGMENTS: i64 = 10_000;

/// The fields a request highlights, by name or pattern, each with all of its options.
#[derive(Clone, Debug)]
pub struct Highlight {
    pub fields: Vec<(String, Options)>,
}

/// Where a fragment ends.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Cut {
    /// at the ends of sentences, those longer than this at the ends of words
    Bounded(usize),
    Sentences,
    Words,
    /// a value of the field is one fragment
    Values,
}

#[derive(Clone, Debug)]
pub struct Options {
    /// `type`: the pieces of a `semantic_text` nearest to the query (`Some(true)`); `None`: by the type of the field
    semantic: Option<bool>,
    pre: String,
    post: String,
    cut: Cut,
    fragments: usize,
    /// the text between the tags is written as HTML
    html: bool,
    /// how far the text is analyzed (`None`: a text longer than the index allows is an error, `Some(None)`: as far as
    /// the index allows)
    max_offset: Option<Option<usize>>,
    /// how much of the text stands for the fragments when there is none
    no_match: usize,
    by_score: bool,
    /// what other fields are searched for is marked, too
    any_field: bool,
    query: Option<Arc<Q>>,
}

/// The options as they are given: for the whole highlighter or for a field.
#[derive(Clone, Default)]
struct Given {
    pre: Option<String>,
    post: Option<String>,
    fragment_size: Option<i64>,
    fragments: Option<usize>,
    no_match: Option<i64>,
    max_offset: Option<Option<usize>>,
    html: Option<bool>,
    by_score: Option<bool>,
    require_field_match: Option<bool>,
    scanner: Option<String>,
    kind: Option<String>,
    query: Option<Arc<Q>>,
}

const OPTIONS: &[&str] = &[
    "pre_tags",
    "post_tags",
    "order",
    "highlight_filter",
    "fragment_size",
    "number_of_fragments",
    "require_field_match",
    "boundary_scanner",
    "boundary_max_scan",
    "boundary_chars",
    "boundary_scanner_locale",
    "type",
    "fragmenter",
    "no_match_size",
    "phrase_limit",
    "options",
    "highlight_query",
    "max_analyzed_offset",
    "tags_schema",
    "encoder",
];

/// The first of the `pre_tags` or `post_tags`: a string or a list.
fn tag(o: &Map<String, J>, key: &str) -> Option<String> {
    match o.get(key)? {
        J::Array(a) => a.first(),
        x => Some(x),
    }
    .map(crate::mapping::json_word)
}

/// `AbstractHighlighterBuilder.setupParser`: what it refuses once the options at `path` are read.
fn check_tags(o: &Map<String, J>, path: &[&str]) -> EsResult<()> {
    let (pre, post) = (o.get("pre_tags"), o.get("post_tags"));
    let empty = |x: Option<&J>| x.and_then(|x| x.as_array()).is_some_and(|a| a.is_empty());
    let what = match (pre, post) {
        (Some(_), None) => "pre_tags are set but post_tags are not set",
        (Some(_), Some(_)) if empty(pre) || empty(post) => "pre_tags or post_tags must not be empty",
        _ => return Ok(()),
    };
    Err(EsError::parsing(what).at_end(path))
}

/// Reads the options at `path`, those of a field when `more` names what only a field has.
fn given(o: &Map<String, J>, path: &[&str], more: &[&str]) -> EsResult<Given> {
    let parser = if path.len() == 1 {
        "highlight"
    } else {
        "highlight_field"
    };
    let place = |key: &str| {
        let mut at = path.to_vec();
        at.push(key);
        at.join("\0")
    };
    let mut names = OPTIONS.to_vec();
    names.extend(more);
    let mut g = Given::default();
    for (k, v) in o {
        if !names.contains(&k.as_str()) {
            let hint = did_you_mean(k, &names);
            return Err(
                EsError::x_content(format!("[{{pos}}] [{parser}] unknown field [{k}]{hint}")).at_key(&place(k)),
            );
        }
        let unfit = || {
            let token = crate::vectors::token_name(v);
            let why = format!("[{{pos}}] [{parser}] {k} doesn't support values of type: {token}");
            Err(EsError::x_content(why).at_value(&place(k)))
        };
        let refused = |why: String| {
            let e = EsError::illegal(why).at_value(&place(k));
            Err(EsError::wrapped(e, &format!("[{parser}] failed to parse field [{k}]")))
        };
        match k.as_str() {
            "fragment_size"
            | "number_of_fragments"
            | "no_match_size"
            | "max_analyzed_offset"
            | "boundary_max_scan"
            | "phrase_limit"
            | "fragment_offset" => {
                let n = match v {
                    J::Number(n) => n.as_f64(),
                    J::String(s) => match s.trim().parse::<f64>() {
                        Ok(x) => Some(x),
                        Err(_) => return refused(format!("For input string: \"{s}\"")),
                    },
                    _ => return unfit(),
                };
                let Some(n) = n.filter(|n| n.abs() <= i32::MAX as f64) else {
                    return refused(format!("Numeric value ({v}) out of range of int"));
                };
                let n = n as i64;
                match k.as_str() {
                    // (-1 is what an option has that is not set)
                    "fragment_size" => g.fragment_size = Some(n).filter(|n| *n != -1),
                    "no_match_size" => g.no_match = Some(n).filter(|n| *n != -1),
                    "number_of_fragments" => {
                        if !(0..=MAX_FRAGMENTS).contains(&n) {
                            return refused(format!(
                                "[number_of_fragments] must be between [0] and [{MAX_FRAGMENTS}]"
                            ));
                        }
                        g.fragments = Some(n as usize);
                    }
                    "max_analyzed_offset" => match n {
                        -1 => g.max_offset = Some(None),
                        1.. => g.max_offset = Some(Some(n as usize)),
                        _ => return refused("[max_analyzed_offset] must be a positive integer, or -1".into()),
                    },
                    _ => {}
                }
            }
            "highlight_filter" | "require_field_match" => {
                let b = match v {
                    J::Bool(b) => *b,
                    J::String(s) if s == "true" || s == "false" => s == "true",
                    J::String(s) => {
                        return refused(format!(
                            "Failed to parse value [{s}] as only [true] or [false] are allowed."
                        ))
                    }
                    _ => return unfit(),
                };
                if k == "require_field_match" {
                    g.require_field_match = Some(b);
                }
            }
            "order"
            | "encoder"
            | "type"
            | "fragmenter"
            | "boundary_scanner"
            | "boundary_chars"
            | "boundary_scanner_locale"
            | "tags_schema" => {
                let Some(s) = v.as_str() else { return unfit() };
                match k.as_str() {
                    "order" => g.by_score = Some(s.eq_ignore_ascii_case("score")),
                    "encoder" => g.html = Some(s == "html"),
                    "type" => g.kind = Some(s.to_string()),
                    "boundary_scanner" => {
                        let name = s.to_ascii_lowercase();
                        if !matches!(name.as_str(), "chars" | "word" | "sentence") {
                            return refused(format!(
                                "No enum constant org.elasticsearch.search.fetch.subphase.highlight.HighlightBuilder.BoundaryScannerType.{}",
                                s.to_uppercase()
                            ));
                        }
                        g.scanner = Some(name);
                    }
                    "tags_schema" => {
                        g.pre = Some(match s {
                            "default" => "<em>".into(),
                            "styled" => "<em class=\"hlt1\">".into(),
                            _ => return refused(format!("Unknown tag schema [{s}]")),
                        });
                        g.post = Some("</em>".into());
                    }
                    _ => {}
                }
            }
            "pre_tags" | "post_tags" => match v {
                J::String(_) => {}
                J::Array(a) => match a.iter().find(|t| t.is_null() || t.is_array() || t.is_object()) {
                    Some(J::Null) => return refused("Expected text but found VALUE_NULL".into()),
                    Some(_) => {
                        let why = format!("[{{pos}}] [{parser}] failed to parse field [{k}]");
                        return Err(EsError::x_content(why).at_value(&place(k)));
                    }
                    None => {}
                },
                _ => return unfit(),
            },
            "highlight_query" => {
                if !v.is_object() {
                    return unfit();
                }
                let q = crate::query::parse(v)
                    .map_err(|e| EsError::wrapped(e, &format!("[{parser}] failed to parse field [{k}]")))?;
                g.query = Some(Arc::new(q));
            }
            "matched_fields" => {
                let own = path.last().copied().unwrap_or("");
                let others = v.as_array().into_iter().flatten().any(|f| f.as_str() != Some(own));
                if others || !v.is_array() {
                    return Err(EsError::unsupported("[matched_fields] of a highlight"));
                }
            }
            _ => {}
        }
    }
    check_tags(o, path)?;
    g.pre = tag(o, "pre_tags").or(g.pre);
    g.post = tag(o, "post_tags").or(g.post);
    Ok(g)
}

impl Options {
    fn of(name: &str, field: Given, all: &Given) -> EsResult<Options> {
        match field.kind.as_deref().or(all.kind.as_deref()) {
            None | Some("unified" | "semantic") => {}
            Some(t @ ("plain" | "fvh")) => return Err(EsError::unsupported(format!("highlighter type [{t}]"))),
            Some(t) => {
                return Err(EsError::illegal(format!(
                    "unknown highlighter type [{t}] for the field [{name}]"
                )))
            }
        }
        let fragments = field.fragments.or(all.fragments).unwrap_or(5);
        let size = field.fragment_size.or(all.fragment_size).unwrap_or(100);
        let cut = match field.scanner.as_deref().or(all.scanner.as_deref()) {
            _ if fragments == 0 => Cut::Values,
            Some("word") => Cut::Words,
            Some("chars") => return Err(EsError::illegal("Invalid boundary scanner type: chars")),
            _ if size > 0 => Cut::Bounded(size as usize),
            _ => Cut::Sentences,
        };
        let text = |a: Option<String>, b: &Option<String>, d: &str| a.or_else(|| b.clone()).unwrap_or(d.into());
        let kind = field.kind.or_else(|| all.kind.clone());
        Ok(Options {
            semantic: kind.map(|k| k == "semantic"),
            pre: text(field.pre, &all.pre, "<em>"),
            post: text(field.post, &all.post, "</em>"),
            cut,
            fragments: if fragments == 0 { usize::MAX } else { fragments },
            html: field.html.or(all.html).unwrap_or(false),
            max_offset: field.max_offset.or(all.max_offset),
            no_match: field.no_match.or(all.no_match).unwrap_or(0).max(0) as usize,
            by_score: field.by_score.or(all.by_score).unwrap_or(false),
            any_field: !field.require_field_match.or(all.require_field_match).unwrap_or(true),
            query: field.query.or_else(|| all.query.clone()),
        })
    }
}

impl Highlight {
    pub fn parse(h: &J) -> EsResult<Highlight> {
        let none = Map::new();
        let o = h.as_object().unwrap_or(&none);
        let one = "[{pos}] [fields] can be a single object with any number of fields or an array where each entry is an object with a single field";
        let in_fields = |e: EsError| EsError::wrapped(e, "[highlight] failed to parse field [fields]");
        let mut fields: Vec<(&String, &J)> = match o.get("fields") {
            None => vec![],
            Some(J::Object(m)) => m.iter().collect(),
            Some(J::Array(a)) => {
                let mut all = Vec::with_capacity(a.len());
                for x in a {
                    match x.as_object() {
                        Some(m) if m.len() == 1 => all.extend(m),
                        _ => return Err(in_fields(EsError::x_content(one).at_value("highlight\0fields"))),
                    }
                }
                all
            }
            Some(v) => {
                let token = crate::vectors::token_name(v);
                let why = format!("[{{pos}}] [highlight] fields doesn't support values of type: {token}");
                return Err(EsError::x_content(why).at_value("highlight\0fields"));
            }
        };
        // (a field named again the same way has the same fragments, and the text is analyzed for each)
        let mut seen = std::collections::HashSet::new();
        fields.retain(|(k, v)| seen.insert((*k, v.to_string())));
        if fields.len() > MAX_HIGHLIGHTS {
            return Err(EsError::illegal(format!(
                "[highlight] has [{}] fields, the most is [{MAX_HIGHLIGHTS}]",
                fields.len()
            )));
        }
        // (the options of a field are checked as they are read, before the global ones)
        let mut each = Vec::with_capacity(fields.len());
        for (name, v) in fields {
            let path = ["highlight", "fields", name.as_str()];
            let Some(o) = v.as_object() else {
                let token = crate::vectors::token_name(v);
                let why = format!("[{{pos}}] [highlight_field] Expected START_OBJECT but was: {token}");
                return Err(in_fields(EsError::x_content(why).at_value(&path.join("\0"))));
            };
            let g = given(o, &path, &["fragment_offset", "matched_fields"])
                .map_err(|e| in_fields(EsError::wrapped(e, &format!("[fields] failed to parse field [{name}]"))))?;
            each.push((name, g));
        }
        let own: Map<String, J> = o
            .iter()
            .filter(|(k, _)| *k != "fields")
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let all = given(&own, &["highlight"], &[])?;
        let fields = each
            .into_iter()
            .map(|(name, g)| Ok((name.clone(), Options::of(name, g, &all)?)))
            .collect::<EsResult<_>>()?;
        Ok(Highlight { fields })
    }
}

/// What the index says about highlighting: how far a text may be analyzed, and whether the words that made a document
/// match are marked (or the words of the query wherever they stand).
fn of_index(ctx: &ShardCtx<'_>) -> (usize, bool) {
    let s = ctx.index.settings.read().unwrap_or_else(|p| p.into_inner());
    let word = |k: &str| s.raw.get(k).filter(|v| !v.is_null()).map(crate::mapping::json_word);
    (
        word("index.highlight.max_analyzed_offset")
            .and_then(|w| w.parse().ok())
            .unwrap_or(MAX_ANALYZED_OFFSET),
        word("index.highlight.weight_matches_mode.enabled").as_deref() != Some("false"),
    )
}

/// `n` UTF-16 units into the text: the byte there (its end when the text is shorter).
fn at_unit(text: &str, n: usize) -> usize {
    let mut units = 0;
    for (at, c) in text.char_indices() {
        if units >= n {
            return at;
        }
        units += c.len_utf16();
    }
    text.len()
}

/// The text as `SimpleHTMLEncoder` of Lucene writes it.
fn put_text(out: &mut String, text: &str, html: bool) {
    if !html {
        return out.push_str(text);
    }
    for c in text.chars() {
        match c {
            '"' => out.push_str("&quot;"),
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '\'' => out.push_str("&#x27;"),
            '/' => out.push_str("&#x2F;"),
            c => out.push(c),
        }
    }
}

/// `String.trim()` of Java: characters up to U+0020 are removed; and the separators of values.
fn trimmed(text: &str) -> Option<String> {
    let t = text.trim_matches(|c: char| c <= ' ' || c == MULTIVAL_SEP);
    (!t.is_empty()).then(|| t.to_string())
}

/// The fragments of a field for a document; `None`: it has none.
pub(crate) fn fragments(
    ctx: &ShardCtx<'_>,
    st: &SegState,
    row: u32,
    f: &FieldDef,
    query: &Q,
    opts: &Options,
    read: &mut [Option<J>; 2],
) -> EsResult<Option<Vec<String>>> {
    let semantic = crate::semantic::is_semantic(f);
    if semantic && opts.semantic != Some(false) {
        let query = opts.query.as_deref().unwrap_or(query);
        let best = crate::semantic::best_pieces(ctx, st, row, f, query, opts.fragments, opts.by_score)?;
        let shown = best.into_iter().filter_map(|t| {
            let mut out = String::new();
            put_text(&mut out, &t, opts.html);
            trimmed(&out)
        });
        return Ok(Some(shown.collect::<Vec<_>>()).filter(|s| !s.is_empty()));
    }
    if semantic || opts.semantic == Some(true) || !f.ty.is_text() && !matches!(f.ty, FType::Keyword { .. }) {
        return Ok(None);
    }
    let own = opts.query.as_deref();
    let query = own.unwrap_or(query);
    let touched = opts.any_field || crate::marks::touches(ctx, query, &f.path);
    if !touched && opts.no_match == 0 {
        return Ok(None);
    }
    // (also of the fields that are copied to it)
    let from = crate::present::paths(ctx.mapping, f);
    let Some(mut vals) = st.seg.text_values(&from, row, f.is_stored(), read)? else {
        return Ok(None);
    };
    // (what is too long for the index is no value of the field)
    if f.ty.is_keyword_column() {
        vals.retain(|v| !crate::present::too_long(f, v));
    }
    // (as the index has them)
    if !f.norm_ops.is_empty() {
        vals = vals.iter().map(|v| f.normalize(v).into_owned()).collect();
    }
    // the values joined via U+2029 (like MULTIVAL_SEP_CHAR in ES), matches in byte offsets
    crate::memgov::made(vals.iter().map(|v| v.len() + 3).sum(), "<highlight>");
    let mut content = String::new();
    let mut bounds: Vec<(usize, usize)> = Vec::new();
    for (vi, v) in vals.iter().enumerate() {
        if vi > 0 {
            content.push(MULTIVAL_SEP);
        }
        let base = content.len();
        content.push_str(v);
        bounds.push((base, content.len()));
    }
    let marks = if touched {
        let all = marked(ctx, st, row, f, query, own.is_none(), opts, &content, &bounds)?;
        // (of two matches with words of each other, one that goes over into another value is left out)
        let mut out: Vec<crate::marks::Mark> = Vec::with_capacity(all.len());
        for m in all {
            let over = || content[m.0..m.1].contains(MULTIVAL_SEP);
            if bounds.len() < 2 || out.last().is_none_or(|l| l.1 <= m.0) || !over() {
                out.push(m);
            }
        }
        out
    } else {
        limit_of(ctx, row, f, opts, &content)?;
        Vec::new()
    };
    if marks.is_empty() {
        return Ok(start_of(&content, opts).map(|t| vec![t]));
    }
    let passages = match opts.cut {
        // without fragmentation each value whole
        Cut::Values if !opts.by_score => bounds
            .iter()
            .filter_map(|&(s0, e0)| {
                let ms: Vec<(usize, usize)> = marks[marks.partition_point(|m| m.0 < s0)..]
                    .iter()
                    .take_while(|m| m.0 <= e0)
                    .map(|m| (m.0, m.1))
                    .collect();
                (!ms.is_empty()).then_some((s0, e0, ms))
            })
            .collect(),
        cut => unified_passages(&content, &marks, cut, opts.fragments, opts.by_score),
    };
    let mut out = Vec::new();
    for (ps, pe, ms) in passages {
        // (a match may go over into the next value)
        let pe = ms.last().map_or(pe, |m| m.1.max(pe));
        // (the tags come from the request, and stand around every match)
        crate::memgov::made(
            (pe - ps) + ms.len().saturating_mul(opts.pre.len() + opts.post.len()),
            "<highlight>",
        );
        let mut sn = String::new();
        let mut pos = ps;
        for (a, b) in ms {
            let (a, b) = (a.max(pos), b.min(pe));
            if a >= b {
                continue;
            }
            put_text(&mut sn, &content[pos..a], opts.html);
            sn.push_str(&opts.pre);
            put_text(&mut sn, &content[a..b], opts.html);
            sn.push_str(&opts.post);
            pos = b;
        }
        if pos < pe {
            put_text(&mut sn, &content[pos..pe], opts.html);
        }
        if bounds.len() > 1 {
            sn = sn.replace(MULTIVAL_SEP, " ");
        }
        out.extend(trimmed(&sn));
    }
    Ok((!out.is_empty()).then_some(out))
}

/// Whether the field is mapped to keep where its words are: the limit of a text that is analyzed once more does not hold
/// for it.
fn has_offsets(f: &FieldDef) -> bool {
    let is = |k: &str, what: &str| f.extra.get(k).and_then(J::as_str).is_some_and(|v| v.starts_with(what));
    is("index_options", "offsets") || is("term_vector", "with_positions_offsets")
}

/// How much of the text is looked at; an error for one that is longer than the index allows.
fn limit_of(ctx: &ShardCtx<'_>, row: u32, f: &FieldDef, opts: &Options, content: &str) -> EsResult<Option<usize>> {
    let (most, _) = of_index(ctx);
    // (the length counts UTF-16 units, of which there are no more than bytes)
    let offsets = has_offsets(f);
    let long = || content.len() > most && content.encode_utf16().count() > most;
    Ok(match opts.max_offset {
        Some(None) => Some(most),
        Some(Some(n)) if n <= most || offsets || !long() => Some(n),
        None if offsets || !long() => None,
        _ => {
            return Err(EsError::illegal(format!(
                "The length [{}] of field [{}] in doc[{row}]/index[{}] exceeds the [index.highlight.max_analyzed_offset] limit [{most}]. To avoid this error, set the query parameter [max_analyzed_offset] to a value less than index setting [{most}] and this will tolerate long field values by truncating them.",
                content.encode_utf16().count(),
                f.path,
                ctx.index.name
            )))
        }
    })
}

/// The marks of the text, one after another. `known`: the query is that of the request, which the document matches.
#[allow(clippy::too_many_arguments)]
fn marked(
    ctx: &ShardCtx<'_>,
    st: &SegState,
    row: u32,
    f: &FieldDef,
    query: &Q,
    known: bool,
    opts: &Options,
    content: &str,
    bounds: &[(usize, usize)],
) -> EsResult<Vec<crate::marks::Mark>> {
    let (_, weigh) = of_index(ctx);
    let limit = limit_of(ctx, row, f, opts, content)?;
    let an = match &f.ty {
        FType::Text { analyzer, .. } | FType::SearchAsYouType { analyzer } => ctx.index.analyzers.get(analyzer)?,
        _ => ctx.index.analyzers.get("keyword")?,
    };
    // the last byte a word may start at, and where the text it is in ends
    let last = limit.map_or(content.len(), |n| at_unit(content, n));
    const WORD: usize = 1 << 15;
    let end = match limit {
        None => content.len(),
        Some(_) => content[last..]
            .char_indices()
            .find(|(i, c)| *i > 0 && c.is_whitespace() || *i >= WORD)
            .map_or(content.len(), |(i, _)| last + i),
    };
    // (a keyword is one word, however long)
    let end = if f.ty.is_text() { end } else { content.len() };
    let mut values: Vec<crate::marks::Value> = Vec::new();
    for &(from, to) in bounds.iter().take_while(|b| b.0 <= last) {
        let text = &content[from..to.min(end)];
        let toks = an.analyze(text);
        let moves_on = an.moves_on(text, &toks);
        let mut toks = crate::text::shingle_for(f.shingle, toks);
        if limit.is_some() {
            toks.retain(|t| from + t.start as usize <= last);
        }
        values.push((from, toks, moves_on));
    }
    let how = crate::marks::How {
        known,
        any_field: opts.any_field,
        weigh: weigh && !opts.any_field,
    };
    let mut marks = crate::marks::marks(ctx, st, row, query, f, &values, how)?;
    // overlapping matches merge into one (weight matches)
    marks.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
    let mut merged: Vec<crate::marks::Mark> = Vec::new();
    for m in marks {
        match merged.last_mut() {
            Some(l) if m.0 < l.1 => l.1 = l.1.max(m.1),
            _ => merged.push(m),
        }
    }
    Ok(merged)
}

/// The start of the first value, for a field without a match (`no_match_size`).
fn start_of(content: &str, opts: &Options) -> Option<String> {
    if opts.no_match == 0 {
        return None;
    }
    let text = content.trim_start_matches(MULTIVAL_SEP);
    let text = &text[..text.find(MULTIVAL_SEP).unwrap_or(text.len())];
    let most = at_unit(text, opts.no_match);
    let end = match &text[most..] {
        "" => text.len(),
        // (the word there is whole)
        rest => {
            let from = most - text[..most].chars().next_back().map_or(0, char::len_utf8);
            let far = at_unit(rest, 1 << 15) + most;
            let u = Units::new(&text[from..far]);
            from + u.to_byte(following(&word_bounds(&u), u.to_u16(most - from), u.len()))
        }
    };
    let mut out = String::new();
    put_text(&mut out, &text[..end], opts.html);
    trimmed(&out)
}

const MULTIVAL_SEP: char = '\u{2029}';

/// Boundaries for BreakIterator: positions in UTF-16 units (as in Java), converted back to bytes.
struct Units {
    /// byte offset of each character and its class
    chars: Vec<(usize, char)>,
    /// utf16 position of the start of each character (+ the end)
    u16pos: Vec<usize>,
    len_bytes: usize,
}

impl Units {
    fn new(s: &str) -> Units {
        let chars: Vec<(usize, char)> = s.char_indices().collect();
        let mut u16pos = Vec::with_capacity(chars.len() + 1);
        let mut p = 0;
        for (_, c) in &chars {
            u16pos.push(p);
            p += c.len_utf16();
        }
        u16pos.push(p);
        Units {
            chars,
            u16pos,
            len_bytes: s.len(),
        }
    }
    fn len(&self) -> usize {
        *self.u16pos.last().unwrap_or(&0)
    }
    fn to_u16(&self, byte: usize) -> usize {
        let i = self.chars.partition_point(|(b, _)| *b < byte);
        self.u16pos[i]
    }
    fn to_byte(&self, u: usize) -> usize {
        let i = self.u16pos.partition_point(|p| *p < u);
        self.chars.get(i).map_or(self.len_bytes, |c| c.0)
    }
}

/// Sentence boundaries (approximation of java.text.BreakIterator.getSentenceInstance for ROOT):
/// after [.!?。！？] and the following spaces, and also around the value separator.
fn sentence_bounds(u: &Units) -> Vec<usize> {
    let mut b = vec![0];
    let n = u.chars.len();
    let mut i = 0;
    while i < n {
        let c = u.chars[i].1;
        if c == MULTIVAL_SEP {
            b.push(u.u16pos[i]);
            b.push(u.u16pos[i + 1]);
        } else if matches!(
            c,
            '.' | '!' | '?' | '。' | '！' | '？' | '…' | '‼' | '⁇' | '⁈' | '⁉' | '｡'
        ) {
            let mut j = i + 1;
            while j < n
                && matches!(
                    u.chars[j].1,
                    '.' | '!' | '?' | '。' | '！' | '？' | '…' | '‼' | '⁇' | '⁈' | '⁉' | '｡'
                )
            {
                j += 1;
            }
            while j < n
                && matches!(
                    u.chars[j].1,
                    '"' | '\'' | ')' | ']' | '}' | '”' | '’' | '」' | '』' | '）' | '】' | '》'
                )
            {
                j += 1;
            }
            // (a full stop ends a sentence where a space follows it, and no small letter after that: `java.text`)
            let after = (j..n).find(|k| !u.chars[*k].1.is_whitespace() || u.chars[*k].1 == MULTIVAL_SEP);
            let goes_on = after.is_some_and(|k| u.chars[k].1.is_lowercase());
            if c != '.' || j == n || u.chars[j].1.is_whitespace() && !goes_on {
                while j < n && u.chars[j].1.is_whitespace() && u.chars[j].1 != MULTIVAL_SEP {
                    j += 1;
                }
                b.push(u.u16pos[j]);
                i = j;
                continue;
            }
        }
        i += 1;
    }
    b.push(u.len());
    b.sort_unstable();
    b.dedup();
    b
}

/// Where the values of the text begin and end.
fn value_bounds(u: &Units) -> Vec<usize> {
    let seps = (0..u.chars.len()).filter(|i| u.chars[*i].1 == MULTIVAL_SEP);
    let mut b = vec![0];
    b.extend(seps.flat_map(|i| [u.u16pos[i], u.u16pos[i + 1]]));
    b.push(u.len());
    b.dedup();
    b
}

/// Word boundaries (approximation of getWordInstance): change of the class "letters/digits", "spaces", other characters — one at a time.
fn word_bounds(u: &Units) -> Vec<usize> {
    let class = |c: char| -> u8 {
        use unicode_general_category::{get_general_category as gc, GeneralCategory as G};
        if c.is_alphanumeric() || matches!(gc(c), G::NonspacingMark | G::SpacingMark | G::EnclosingMark) {
            0
        } else if c.is_whitespace() && c != MULTIVAL_SEP {
            1
        } else {
            2
        }
    };
    let mut b = vec![0];
    for i in 1..u.chars.len() {
        let (a, c) = (class(u.chars[i - 1].1), class(u.chars[i].1));
        if a != c || a == 2 {
            b.push(u.u16pos[i]);
        }
    }
    b.push(u.len());
    b.dedup();
    b
}

fn preceding(b: &[usize], off: usize) -> usize {
    let i = b.partition_point(|x| *x < off);
    if i == 0 {
        0
    } else {
        b[i - 1]
    }
}
fn following(b: &[usize], off: usize, len: usize) -> usize {
    let i = b.partition_point(|x| *x <= off);
    b.get(i).copied().unwrap_or(len)
}

/// ES BoundedBreakIteratorScanner (boundary_scanner = sentence): sentence window trimmed by words to fragment_size.
struct Bounded<'a> {
    sent: &'a [usize],
    word: &'a [usize],
    /// where the values of the text begin and end: a fragment is of one
    values: &'a [usize],
    len: usize,
    max: usize,
    win_start: usize,
    win_end: usize,
    inner_start: usize,
    inner_end: usize,
    started: bool,
}

impl Bounded<'_> {
    fn preceding(&mut self, offset: usize) -> usize {
        if self.started && offset > self.win_start && offset < self.win_end {
            self.inner_start = self.inner_end;
            self.inner_end = self.win_end;
        } else {
            self.win_start = preceding(self.sent, offset);
            self.inner_start = self.win_start;
            self.win_end = following(self.sent, offset.saturating_sub(1), self.len);
            // (the sentences after it, as many as fit)
            while self.win_end - self.win_start < self.max && self.values.binary_search(&self.win_end).is_err() {
                let end =
                    following(self.sent, self.win_end, self.len).min(following(self.values, self.win_end, self.len));
                if end - self.win_start > self.max {
                    break;
                }
                self.win_end = end;
            }
            self.inner_end = self.win_end;
            self.started = true;
        }
        if self.inner_end - self.inner_start > self.max {
            if offset > self.inner_start + self.max {
                self.inner_start = self.inner_start.max(preceding(self.word, offset - self.max));
            }
            let remaining = self.max.saturating_sub(offset - self.inner_start);
            if offset + remaining < self.win_end {
                self.inner_end = following(self.word, offset + remaining, self.len);
            }
        }
        self.inner_start
    }
    fn following(&self) -> usize {
        self.inner_end
    }
}

/// UnifiedHighlighter passages (Lucene FieldHighlighter + PassageScorer, k1 = 1.2, b = 0.75, pivot = 87):
/// best `n` by score, then by order in the text. Returns (start, end, matches) in bytes.
fn unified_passages(
    content: &str,
    matches: &[crate::marks::Mark],
    cut: Cut,
    n: usize,
    by_score: bool,
) -> Vec<(usize, usize, Vec<(usize, usize)>)> {
    // (a character takes 16 bytes here, and there are its place and the ends of words)
    crate::memgov::made(content.len().saturating_mul(32), "<highlight>");
    let u = Units::new(content);
    let len = u.len();
    let sent = match cut {
        Cut::Bounded(_) | Cut::Sentences => sentence_bounds(&u),
        Cut::Words => word_bounds(&u),
        Cut::Values => value_bounds(&u),
    };
    let (word, max_len) = match cut {
        Cut::Bounded(n) => (word_bounds(&u), n),
        _ => (Vec::new(), usize::MAX),
    };
    let values = value_bounds(&u);
    let mut sc = Bounded {
        sent: &sent,
        word: &word,
        values: &values,
        len,
        max: max_len,
        win_start: 0,
        win_end: 0,
        inner_start: 0,
        inner_end: 0,
        started: false,
    };
    let (k1, b, pivot) = (1.2f32, 0.75f32, 87f32);
    let score = |ps: usize, pe: usize, ms: &[(usize, usize, &str)]| -> f32 {
        // (in the order they stand in: the sum of the weights depends on it)
        let mut at: std::collections::HashMap<&str, usize> = Default::default();
        let mut freq: Vec<u32> = Vec::new();
        for m in ms {
            let i = *at.entry(m.2).or_insert_with(|| {
                freq.push(0);
                freq.len() - 1
            });
            freq[i] += 1;
        }
        let plen = (pe - ps) as f32;
        let num_docs = 1.0 + len as f32 / pivot;
        let mut s = 0f32;
        for f in &freq {
            let norm = k1 * ((1.0 - b) + b * (plen / pivot));
            let tf = *f as f32 / (*f as f32 + norm);
            // freq in the document = 1 (OffsetsEnum.OfMatchesIterator)
            let w = (k1 + 1.0) * ((1.0 + (num_docs as f64 + 0.5) / 1.5).ln() as f32);
            s += tf * w;
        }
        s * (1.0 + 1.0 / ((pivot + ps as f32) as f64).ln() as f32)
    };
    // (score, start, end, matches)
    let mut done: Vec<(f32, usize, usize, Vec<(usize, usize, &str)>)> = Vec::new();
    let mut cur: Option<(usize, usize, Vec<(usize, usize, &str)>)> = None;
    let mut last_end = 0usize;
    macro_rules! finish {
        () => {
            if let Some((ps, pe, ms)) = cur.take() {
                let s = score(ps, pe, &ms);
                done.push((s, ps, pe, ms));
            }
        };
    }
    for (bs, be, term) in matches {
        let (start, end) = (u.to_u16(*bs), u.to_u16(*be));
        if start < len && end > len {
            continue;
        }
        let need_new = cur.as_ref().is_none_or(|c| start >= c.1);
        if need_new {
            finish!();
            if start >= len {
                break;
            }
            let center = start + (end - start) / 2;
            let from = (start + 1).max(center);
            let (first, after) = match cut {
                Cut::Bounded(_) => (sc.preceding(from), sc.following()),
                _ => (preceding(&sent, from), following(&sent, end - 1, len)),
            };
            let ps = start.min(first.max(last_end));
            last_end = end.max(after.min(len));
            cur = Some((ps, last_end, Vec::new()));
        }
        if let Some(c) = cur.as_mut() {
            c.2.push((start, end, term));
        }
    }
    finish!();
    // Lucene queue: with an equal score the earlier passage is evicted
    done.sort_by(|a, b| {
        b.0.partial_cmp(&a.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(b.1.cmp(&a.1))
    });
    done.truncate(n);
    if by_score {
        done.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
    } else {
        done.sort_by_key(|p| p.1);
    }
    done.into_iter()
        .map(|(_, ps, pe, ms)| {
            (
                u.to_byte(ps),
                u.to_byte(pe),
                ms.into_iter().map(|(a, b, _)| (u.to_byte(a), u.to_byte(b))).collect(),
            )
        })
        .collect()
}
