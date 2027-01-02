//! Positional queries: the `span_*` family and `intervals`. Both describe where in a field terms must stand
//! relative to each other; both are evaluated here over the positions kept in the postings.
use crate::error::{EsError, EsResult};
use crate::index::SegState;
use crate::multiterm::TermMatcher;
use crate::query::{Res, ShardCtx};
use crate::text::{idf, Postings, TextField};
use rdb_common::sync::{Arc, Mutex};
use roaring::RoaringBitmap;
use serde_json::{Map, Value as J};

/// A distance that no two parts have.
pub const NEVER: u32 = u32::MAX - 1;

/// No limit on the distance between the parts (`max_gaps: -1`).
pub const UNBOUNDED: u32 = u32::MAX;

#[derive(Debug)]
pub enum SpanQ {
    /// one exact term of the field
    Term {
        term: String,
    },
    /// every term of the field a pattern matches (`span_multi`, intervals `prefix` / `wildcard` / `regexp`)
    Multi {
        matcher: Arc<TermMatcher>,
        /// of a rule of `intervals`: the pattern goes through the analyzer, that of the name or of the field
        analyzer: Option<Option<String>>,
    },
    /// text analyzed with the field's search analyzer (intervals `match`): its terms as a `Near`
    Text {
        text: String,
        analyzer: Option<String>,
        slop: u32,
        in_order: bool,
    },
    /// (a negative slop of `span_near`: only clauses that overlap by so many positions, in no order)
    Near {
        clauses: Vec<SpanQ>,
        slop: i64,
        in_order: bool,
    },
    Or(Vec<SpanQ>),
    /// clauses right after each other, each with the number of positions to leave out before it
    Adjacent(Vec<(u32, SpanQ)>),
    /// spans of `include` that no span of `exclude` overlaps, widened by `pre` / `post` positions
    Not {
        include: Box<SpanQ>,
        exclude: Box<SpanQ>,
        pre: u32,
        post: u32,
    },
    /// spans that end no later than position `end`
    First {
        inner: Box<SpanQ>,
        end: u32,
    },
    /// spans of `a` that stand in a relation to some (or, negated, to no) span of `b`
    Filter {
        a: Box<SpanQ>,
        b: Box<SpanQ>,
        rel: Rel,
        negate: bool,
    },
    /// intervals a script accepts
    Script(Box<SpanQ>, Arc<crate::rowscript::RowScript>),
}

impl SpanQ {
    /// The characters of the longest regular expression in it.
    pub fn longest_regexp(&self) -> Option<usize> {
        let all = |l: &[SpanQ]| l.iter().filter_map(SpanQ::longest_regexp).max();
        match self {
            SpanQ::Multi { matcher, .. } => matcher.source().regexp_len(),
            SpanQ::Term { .. } | SpanQ::Text { .. } => None,
            SpanQ::Near { clauses, .. } | SpanQ::Or(clauses) => all(clauses),
            SpanQ::Adjacent(clauses) => clauses.iter().filter_map(|(_, c)| c.longest_regexp()).max(),
            SpanQ::Not { include, exclude, .. } => include.longest_regexp().max(exclude.longest_regexp()),
            SpanQ::First { inner, .. } | SpanQ::Script(inner, _) => inner.longest_regexp(),
            SpanQ::Filter { a, b, .. } => a.longest_regexp().max(b.longest_regexp()),
        }
    }

    /// The clauses it has at its ends: each has spans of its own.
    pub fn leaves(&self) -> usize {
        let all = |l: &[SpanQ]| l.iter().map(SpanQ::leaves).sum::<usize>();
        match self {
            SpanQ::Term { .. } | SpanQ::Multi { .. } | SpanQ::Text { .. } => 1,
            SpanQ::Near { clauses, .. } | SpanQ::Or(clauses) => all(clauses),
            SpanQ::Adjacent(clauses) => clauses.iter().map(|(_, c)| c.leaves()).sum(),
            SpanQ::Not { include, exclude, .. } => include.leaves() + exclude.leaves(),
            SpanQ::First { inner, .. } | SpanQ::Script(inner, _) => inner.leaves(),
            SpanQ::Filter { a, b, .. } => a.leaves() + b.leaves(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Rel {
    /// `a` contains `b`
    Containing,
    /// `a` lies within `b`
    ContainedBy,
    Overlapping,
    /// `a` ends before `b` starts
    Before,
    /// `a` starts after `b` ends
    After,
}

/// A positional query on one field.
#[derive(Debug)]
pub struct Positional {
    pub field: String,
    pub query: SpanQ,
    /// `intervals` scores by saturation of the interval frequency; spans score as a sloppy phrase
    pub interval_scoring: bool,
}

fn bad(reason: impl Into<String>) -> EsError {
    EsError::parsing(reason)
}

fn obj<'a>(v: &'a J, name: &str) -> EsResult<&'a Map<String, J>> {
    v.as_object()
        .ok_or_else(|| bad(format!("[{name}] query malformed, no start_object after query name")))
}

/// Checks that the fields of all clauses agree and returns the field.
fn same_field(name: &str, fields: impl IntoIterator<Item = String>) -> EsResult<String> {
    let mut it = fields.into_iter();
    let first = it
        .next()
        .ok_or_else(|| bad(format!("[{name}] must include [clauses]")))?;
    for f in it {
        if f != first {
            return Err(EsError::illegal(format!(
                "[{name}] clauses must have same field: found [{first}] and [{f}]"
            )));
        }
    }
    Ok(first)
}

/// A `span_*` query: `(field, query)`.
pub fn parse_span(name: &str, body: &J) -> EsResult<(String, SpanQ)> {
    let one = |v: &J, what: &str| -> EsResult<(String, SpanQ)> {
        let o = obj(v, "span")?;
        let (k, b) = o
            .iter()
            .next()
            .filter(|_| o.len() == 1)
            .ok_or_else(|| bad("a span clause must hold exactly one span query"))?;
        if !k.starts_with("span_") && k != "field_masking_span" {
            return Err(bad(format!(
                "[{k}] is not a span query: span clauses must be span queries"
            )));
        }
        let inner = parse_span(k, b)?;
        // (only the outermost query scores)
        let boost = match k.as_str() {
            "span_term" => b.get(&inner.0).and_then(|x| x.get("boost")),
            _ => b.get("boost"),
        };
        match boost.map(crate::query::json_text).and_then(|x| x.parse::<f32>().ok()) {
            Some(x) if x != 1.0 => {
                let why = format!("{name} [{what}] as a nested span clause can't have non-default boost value [{x:?}]");
                // (at the end of the clause, from its boost: in `{"span_term": {"t": {"boost": ..}}}` three levels
                // around it, beside another span query two)
                Err(if what == "clauses" {
                    let levels = if k == "span_term" { 3 } else { 2 };
                    bad(why).at_close(&[name, what, "boost"], levels)
                } else {
                    bad(why).at_end(&[name, what])
                })
            }
            _ => Ok(inner),
        }
    };
    let list = |v: Option<&J>, what: &str| -> EsResult<Vec<(String, SpanQ)>> {
        v.and_then(|x| x.as_array())
            .filter(|a| !a.is_empty())
            .ok_or_else(|| bad(format!("[{name}] must include [{what}]")))?
            .iter()
            .map(|v| one(v, what))
            .collect()
    };
    let part = |key: &str| -> EsResult<(String, SpanQ)> {
        one(
            body.get(key)
                .ok_or_else(|| bad(format!("[{name}] must include [{key}]")))?,
            key,
        )
    };
    // (a distance below 0 is 0)
    let distance = |key: &str| -> EsResult<u32> {
        let n = crate::query::int_option(name, body, key, 0)?;
        Ok(n.max(0).unsigned_abs())
    };
    let options = |allowed: &[&str]| crate::query::only(name, obj(body, name)?, allowed);
    match name {
        "span_term" => {
            let (field, v) = crate::query::single_field(name, body)?;
            if let J::Object(m) = v {
                crate::query::only(name, m, &["value", "term", "boost", "_name"])?;
            }
            let term = match v {
                J::Object(m) => m.get("value").or(m.get("term")).cloned().unwrap_or(J::Null),
                other => other.clone(),
            };
            let term = match term {
                J::String(s) => s,
                J::Null => return Err(bad("[span_term] requires a value")),
                other => other.to_string(),
            };
            Ok((field, SpanQ::Term { term }))
        }
        "span_near" => {
            options(&["clauses", "slop", "in_order", "boost", "_name"])?;
            let parts = list(body.get("clauses"), "clauses")?;
            let field = same_field(name, parts.iter().map(|p| p.0.clone()))?;
            Ok((
                field,
                SpanQ::Near {
                    clauses: parts.into_iter().map(|p| p.1).collect(),
                    slop: i64::from(crate::query::int_option(name, body, "slop", 0)?),
                    in_order: crate::query::bool_option(name, body, "in_order")?.unwrap_or(true),
                },
            ))
        }
        "span_or" => {
            options(&["clauses", "boost", "_name"])?;
            let parts = list(body.get("clauses"), "clauses")?;
            let field = same_field(name, parts.iter().map(|p| p.0.clone()))?;
            Ok((field, SpanQ::Or(parts.into_iter().map(|p| p.1).collect())))
        }
        "span_not" => {
            options(&["include", "exclude", "dist", "pre", "post", "boost", "_name"])?;
            let (inc, exc) = (part("include")?, part("exclude")?);
            let field = same_field(name, [inc.0, exc.0])?;
            if !body["dist"].is_null() && !(body["pre"].is_null() && body["post"].is_null()) {
                return Err(bad("spanNot can either use [dist] or [pre] & [post] (or none)"));
            }
            let dist = match body.get("dist") {
                Some(x) if !x.is_null() => Some(distance("dist")?),
                _ => None,
            };
            Ok((
                field,
                SpanQ::Not {
                    include: Box::new(inc.1),
                    exclude: Box::new(exc.1),
                    pre: dist.unwrap_or(distance("pre")?),
                    post: dist.unwrap_or(distance("post")?),
                },
            ))
        }
        "span_first" => {
            options(&["match", "end", "boost", "_name"])?;
            let (field, inner) = part("match")?;
            if body.get("end").is_none_or(|x| x.is_null()) {
                return Err(bad("[span_first] must include [end]"));
            }
            if crate::query::int_option(name, body, "end", 0)? < 0 {
                return Err(EsError::illegal("parameter [end] needs to be positive."));
            }
            let end = distance("end")?;
            Ok((
                field,
                SpanQ::First {
                    inner: Box::new(inner),
                    end,
                },
            ))
        }
        "span_containing" | "span_within" => {
            options(&["big", "little", "boost", "_name"])?;
            let (big, little) = (part("big")?, part("little")?);
            let field = same_field(name, [big.0, little.0])?;
            let (a, b, rel) = if name == "span_containing" {
                (big.1, little.1, Rel::Containing)
            } else {
                (little.1, big.1, Rel::ContainedBy)
            };
            Ok((
                field,
                SpanQ::Filter {
                    a: Box::new(a),
                    b: Box::new(b),
                    rel,
                    negate: false,
                },
            ))
        }
        "span_multi" => {
            options(&["match", "boost", "_name"])?;
            let m = obj(
                body.get("match")
                    .ok_or_else(|| bad("[span_multi] must have [match] multi term query clause"))?,
                name,
            )?;
            let (kind, _) = m.iter().next().ok_or_else(|| bad("[span_multi] [match] is empty"))?;
            if !matches!(kind.as_str(), "prefix" | "wildcard" | "regexp") {
                return Err(match kind.as_str() {
                    "fuzzy" | "range" => EsError::unsupported(format!(
                        "[span_multi] over a [{kind}] query (prefix, wildcard and regexp are supported)"
                    )),
                    _ => bad("[span_multi] [match] must be of type multi term query"),
                });
            }
            // (read as the query itself is, with all its options)
            let parsed = match crate::query::parse_inner(&J::Object(m.clone()))? {
                crate::query::Q::Named { query, .. } => *query,
                q => q,
            };
            let (field, matcher) = match parsed {
                crate::query::Q::Prefix { field, value, .. } => (field, Arc::new(TermMatcher::prefix(&value, false))),
                crate::query::Q::MultiTerm { field, matcher, .. } => (field, matcher),
                _ => return Err(bad("[span_multi] [match] must be of type multi term query")),
            };
            Ok((
                field,
                SpanQ::Multi {
                    matcher,
                    analyzer: None,
                },
            ))
        }
        "field_masking_span" => Err(EsError::unsupported("query [field_masking_span]")),
        other => Err(bad(format!("unknown span query [{other}]"))),
    }
}

/// One `intervals` rule (`match`, `prefix`, `wildcard`, `regexp`, `all_of`, `any_of`), with its `filter`.
fn parse_rule(rule: &J) -> EsResult<SpanQ> {
    let o = obj(rule, "intervals")?;
    let (kind, p) = o.iter().next().filter(|_| o.len() == 1).ok_or_else(|| {
        bad("an intervals rule must hold exactly one of [match, prefix, wildcard, regexp, fuzzy, all_of, any_of]")
    })?;
    let known: &[&str] = match kind.as_str() {
        "match" => &["query", "max_gaps", "ordered", "analyzer", "filter", "use_field"],
        "prefix" => &["prefix", "analyzer", "use_field"],
        "wildcard" | "regexp" => &["pattern", "analyzer", "use_field"],
        "all_of" => &["intervals", "max_gaps", "ordered", "filter"],
        "any_of" => &["intervals", "filter"],
        "fuzzy" | "range" => return Err(EsError::unsupported(format!("intervals rule [{kind}]"))),
        _ => {
            let why = "expecting one of [match, any_of, all_of, prefix, wildcard, regexp, range]";
            return Err(bad(format!("Unknown interval type [{kind}], {why}")).at_value(kind));
        }
    };
    let Some(options) = p.as_object() else {
        let token = crate::query::token_name(p);
        let why = format!("[{{pos}}] [{kind}] Expected START_OBJECT but was: {token}");
        return Err(EsError::x_content(why).at_value(kind));
    };
    for (k, v) in options {
        let fits = match k.as_str() {
            k if !known.contains(&k) => {
                let hint = crate::query::did_you_mean(k, known);
                return Err(EsError::x_content(format!("[{{pos}}] [{kind}] unknown field [{k}]{hint}")).at_key(k));
            }
            "max_gaps" => v.is_number() || v.is_string(),
            "ordered" => v.is_boolean() || v.is_string(),
            "intervals" => v.is_array(),
            "filter" => v.is_object(),
            _ => v.is_string(),
        };
        if !fits {
            let token = crate::query::token_name(v);
            let why = format!("[{{pos}}] [{kind}] {k} doesn't support values of type: {token}");
            return Err(EsError::x_content(why).at_value(k));
        }
    }
    let required = |key: &str| EsError::illegal(format!("Required [{key}]")).at_end(&[kind]);
    let text = |key: &str| -> EsResult<String> {
        let t = p.get(key).and_then(|x| x.as_str());
        t.map(String::from).ok_or_else(|| required(key))
    };
    if p.get("use_field").is_some() {
        return Err(EsError::unsupported("intervals [use_field]"));
    }
    // (-1, the default, is any distance; no two parts have another one below 0 between them)
    let gaps = match crate::query::int_option("intervals", p, "max_gaps", -1)? {
        -1 => UNBOUNDED,
        n => u32::try_from(n).unwrap_or(NEVER),
    };
    let in_order = crate::query::bool_option("intervals", p, "ordered")?.unwrap_or(false);
    let base = match kind.as_str() {
        "match" => SpanQ::Text {
            text: text("query")?,
            analyzer: p.get("analyzer").and_then(|x| x.as_str()).map(String::from),
            slop: gaps,
            in_order,
        },
        "prefix" => SpanQ::Multi {
            matcher: Arc::new(TermMatcher::prefix(&text("prefix")?, false)),
            analyzer: Some(p.get("analyzer").and_then(|x| x.as_str()).map(String::from)),
        },
        "wildcard" => SpanQ::Multi {
            matcher: Arc::new(TermMatcher::wildcard(&text("pattern")?, false)),
            analyzer: Some(p.get("analyzer").and_then(|x| x.as_str()).map(String::from)),
        },
        "regexp" => SpanQ::Multi {
            matcher: Arc::new(TermMatcher::regexp(&text("pattern")?, false)?),
            analyzer: Some(p.get("analyzer").and_then(|x| x.as_str()).map(String::from)),
        },
        "all_of" | "any_of" => {
            let parts: Vec<SpanQ> = p
                .get("intervals")
                .and_then(|x| x.as_array())
                .ok_or_else(|| required("intervals"))?
                .iter()
                .map(parse_rule)
                .collect::<EsResult<_>>()?;
            if kind == "any_of" {
                SpanQ::Or(parts)
            } else {
                SpanQ::Near {
                    clauses: parts,
                    slop: i64::from(gaps),
                    in_order,
                }
            }
        }
        other => return Err(EsError::unsupported(format!("intervals rule [{other}]"))),
    };
    let Some(filter) = p.get("filter").filter(|f| !f.is_null()) else {
        return Ok(base);
    };
    let fo = obj(filter, "intervals filter")?;
    let (fk, fv) = fo
        .iter()
        .next()
        .filter(|_| fo.len() == 1)
        .ok_or_else(|| match fo.is_empty() {
            true => bad("Expected [FIELD_NAME] but got [END_OBJECT]"),
            false => bad("Expected [END_OBJECT] but got [FIELD_NAME]"),
        })?;
    if fk == "script" {
        let script = crate::rowscript::RowScript::of_query(fv, &crate::painless::context::INTERVAL)
            .map_err(|e| EsError::wrapped(e, &format!("[{kind}] failed to parse field [filter]")))?;
        return Ok(SpanQ::Script(Box::new(base), script));
    }
    let (rel, negate) = match fk.as_str() {
        "containing" => (Rel::Containing, false),
        "not_containing" => (Rel::Containing, true),
        "contained_by" => (Rel::ContainedBy, false),
        "not_contained_by" => (Rel::ContainedBy, true),
        "overlapping" => (Rel::Overlapping, false),
        "not_overlapping" => (Rel::Overlapping, true),
        "before" => (Rel::Before, false),
        "after" => (Rel::After, false),
        other => return Err(EsError::unsupported(format!("intervals filter [{other}]"))),
    };
    Ok(SpanQ::Filter {
        a: Box::new(base),
        b: Box::new(parse_rule(fv)?),
        rel,
        negate,
    })
}

/// `{"intervals": {"field": {rule}}}`.
pub fn parse_intervals(body: &J) -> EsResult<Positional> {
    let o = obj(body, "intervals")?;
    let mut it = o.iter();
    let (field, rule) = it.next().ok_or_else(|| bad("[intervals] requires a field"))?;
    let Some(rule_obj) = rule.as_object() else {
        let token = match rule {
            J::Number(_) => "VALUE_NUMBER",
            J::String(_) => "VALUE_STRING",
            J::Bool(_) => "VALUE_BOOLEAN",
            J::Array(_) => "START_ARRAY",
            _ => "VALUE_NULL",
        };
        return Err(bad(format!("Expected [START_OBJECT] but got [{token}]")).at_value(field));
    };
    // the rule object may carry its own boost next to the rule
    let mut only = Map::new();
    for (k, v) in rule_obj {
        if !matches!(k.as_str(), "boost" | "_name") {
            only.insert(k.clone(), v.clone());
        }
    }
    if only.is_empty() {
        return Err(bad("Missing intervals from interval query definition").at_end(&["intervals"]));
    }
    if let (Some(a), Some(b)) = (only.keys().next(), only.keys().nth(1)) {
        let why = format!("Only one interval rule can be specified, found [{a}] and [{b}]");
        return Err(bad(why).at_key(b));
    }
    let query = parse_rule(&J::Object(only))?;
    // (the boost belongs beside the rule, not beside the field)
    if let Some((k, _)) = it.next() {
        return Err(bad("Expected [END_OBJECT] but got [FIELD_NAME]").at_key(k));
    }
    Ok(Positional {
        field: field.clone(),
        query,
        interval_scoring: true,
    })
}

// ---------------------------------------------------------------------------------------------------------
// evaluation

/// One occurrence: positions `[start, end)` and how loose it is (Lucene's `Spans.width`): the positions between the
/// clauses of an ordered `span_near`, the length of the whole window of an unordered one, 0 for a term.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Span {
    start: u32,
    end: u32,
    width: u32,
}

/// A query bound to the postings of one segment.
enum Node<'a> {
    /// the positions of any of these terms
    Terms(Vec<&'a Postings>),
    Adjacent(Vec<(u32, Node<'a>)>),
    Near {
        clauses: Vec<Node<'a>>,
        slop: i64,
        in_order: bool,
    },
    Or(Vec<Node<'a>>),
    Not {
        include: Box<Node<'a>>,
        exclude: Box<Node<'a>>,
        pre: u32,
        post: u32,
    },
    First(Box<Node<'a>>, u32),
    /// spans of the first that contain one of the second
    Containing(Box<Node<'a>>, Box<Node<'a>>),
    /// spans of the first that lie within one of the second
    Within(Box<Node<'a>>, Box<Node<'a>>),
    /// nothing can match (a term absent from the segment)
    Empty,
}

/// The terms of the field that a pattern matches, in all segments.
type Dicts<'a> = dyn Fn(&Arc<TermMatcher>) -> EsResult<Arc<Vec<String>>> + 'a;

/// The numbers of the terms of the segment that a pattern matches.
pub(crate) type Own<'a> = dyn Fn(&TermMatcher) -> EsResult<Arc<Vec<u32>>> + 'a;

/// The terms of each field and pattern, found once per request and shard: every segment of a query with scores asks for
/// them. (Known by the address of the pattern, which is held for that.)
#[derive(Default)]
pub(crate) struct PatternTerms(Mutex<Vec<(String, Arc<TermMatcher>, Arc<Vec<String>>)>>);

impl PatternTerms {
    fn get(
        &self,
        field: &str,
        m: &Arc<TermMatcher>,
        find: impl FnOnce() -> EsResult<Vec<String>>,
    ) -> EsResult<Arc<Vec<String>>> {
        // (not locked while it looks: a segment beside this one may look, too)
        let known = |l: &Vec<(String, Arc<TermMatcher>, Arc<Vec<String>>)>| {
            let of = l.iter().find(|k| Arc::ptr_eq(&k.1, m) && k.0 == field);
            of.map(|k| k.2.clone())
        };
        let lock = || self.0.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(t) = known(&lock()) {
            return Ok(t);
        }
        let t = Arc::new(find()?);
        lock().push((field.to_string(), m.clone(), t.clone()));
        Ok(t)
    }
}

/// Binds a query to a segment. `terms` collects every term involved (for the idf of the query).
fn bind<'a>(
    q: &SpanQ,
    tf: &'a TextField,
    (of_index, own): (&Dicts<'_>, &Own<'_>),
    terms: &mut Vec<String>,
) -> EsResult<Node<'a>> {
    Ok(match q {
        SpanQ::Term { term } => {
            terms.push(term.clone());
            match tf.term(term) {
                Some(p) => Node::Terms(vec![p]),
                None => Node::Empty,
            }
        }
        SpanQ::Multi { matcher, .. } => {
            crate::memgov::check_search("span_multi")?;
            let mut lists = Vec::new();
            for &i in own(matcher)?.iter() {
                crate::query::limits::check_clauses(lists.len() + 1)?;
                lists.push(tf.try_posting(i as usize)?);
            }
            terms.extend(of_index(matcher)?.iter().cloned());
            // (the same words of many clauses once)
            if terms.len() > 4 * crate::query::limits::MAX_CLAUSE_COUNT {
                terms.sort_unstable();
                terms.dedup();
            }
            if lists.is_empty() {
                Node::Empty
            } else {
                Node::Terms(lists)
            }
        }
        SpanQ::Text { .. } => return Err(EsError::illegal("not a span query")),
        SpanQ::Near {
            clauses,
            slop,
            in_order,
        } => Node::Near {
            clauses: clauses
                .iter()
                .map(|c| bind(c, tf, (of_index, own), terms))
                .collect::<EsResult<_>>()?,
            slop: *slop,
            in_order: *in_order,
        },
        SpanQ::Adjacent(clauses) => Node::Adjacent(
            clauses
                .iter()
                .map(|(gap, c)| Ok((*gap, bind(c, tf, (of_index, own), terms)?)))
                .collect::<EsResult<_>>()?,
        ),
        SpanQ::Or(clauses) => Node::Or(
            clauses
                .iter()
                .map(|c| bind(c, tf, (of_index, own), terms))
                .collect::<EsResult<_>>()?,
        ),
        SpanQ::Not {
            include,
            exclude,
            pre,
            post,
        } => {
            // the excluded terms do not take part in scoring
            let mut unused = Vec::new();
            Node::Not {
                include: Box::new(bind(include, tf, (of_index, own), terms)?),
                exclude: Box::new(bind(exclude, tf, (of_index, own), &mut unused)?),
                pre: *pre,
                post: *post,
            }
        }
        SpanQ::First { inner, end } => Node::First(Box::new(bind(inner, tf, (of_index, own), terms)?), *end),
        SpanQ::Filter { a, b, rel, negate } => {
            let (a, b) = (
                Box::new(bind(a, tf, (of_index, own), terms)?),
                Box::new(bind(b, tf, (of_index, own), terms)?),
            );
            match (rel, negate) {
                (Rel::Containing, false) => Node::Containing(a, b),
                (Rel::ContainedBy, false) => Node::Within(a, b),
                _ => return Err(EsError::illegal("not a span query")),
            }
        }
        SpanQ::Script(..) => return Err(EsError::illegal("not a span query")),
    })
}

pub(crate) fn postings_docs(p: &Postings) -> RoaringBitmap {
    RoaringBitmap::from_sorted_iter(p.docs.iter().copied()).unwrap_or_default()
}

impl Node<'_> {
    /// Documents that can have a span (a superset: positions are checked per document).
    fn candidates(&self) -> RoaringBitmap {
        crate::util::in_time();
        match self {
            Node::Empty => RoaringBitmap::new(),
            Node::Terms(lists) => {
                let mut out = RoaringBitmap::new();
                for p in lists {
                    out |= postings_docs(p);
                }
                out
            }
            Node::Near { clauses, .. } => {
                let mut it = clauses.iter();
                let mut out = it.next().map(|c| c.candidates()).unwrap_or_default();
                for c in it {
                    if out.is_empty() {
                        break;
                    }
                    out &= c.candidates();
                }
                out
            }
            Node::Or(clauses) => {
                let mut out = RoaringBitmap::new();
                for c in clauses {
                    out |= c.candidates();
                }
                out
            }
            Node::Adjacent(clauses) => {
                let mut it = clauses.iter().map(|(_, c)| c.candidates());
                let first = it.next().unwrap_or_default();
                it.fold(first, |a, b| a & b)
            }
            Node::Not { include, .. } => include.candidates(),
            Node::First(inner, _) => inner.candidates(),
            Node::Containing(a, b) | Node::Within(a, b) => a.candidates() & b.candidates(),
        }
    }

    /// Spans of a document, in the order Lucene's iterators give them.
    fn spans(&self, doc: u32) -> Vec<Span> {
        match self {
            Node::Empty => Vec::new(),
            Node::Terms(lists) => {
                let mut out = Vec::new();
                for p in lists {
                    if let Ok(i) = p.docs.binary_search(&doc) {
                        let range = p.pos_start[i] as usize..p.pos_start[i + 1] as usize;
                        crate::util::paced(1 + range.len());
                        out.extend(p.positions[range].iter().map(|&pos| Span {
                            start: pos,
                            end: pos + 1,
                            width: 0,
                        }));
                    }
                }
                if lists.len() > 1 {
                    out.sort_unstable_by_key(|s| s.start);
                }
                out
            }
            Node::Or(clauses) => merged(clauses.iter().map(|c| c.spans(doc)).collect()),
            Node::First(inner, end) => inner.spans(doc).into_iter().filter(|s| s.end <= *end).collect(),
            Node::Not {
                include,
                exclude,
                pre,
                post,
            } => {
                let mut ex: Vec<(u32, u32)> = exclude.spans(doc).iter().map(|e| (e.start, e.end)).collect();
                ex.sort_unstable();
                // (the furthest end of the spans up to each)
                let mut far = 0;
                for e in ex.iter_mut() {
                    far = far.max(e.1);
                    e.1 = far;
                }
                include
                    .spans(doc)
                    .into_iter()
                    .filter(|s| {
                        let (lo, hi) = (s.start.saturating_sub(*pre), s.end.saturating_add(*post));
                        let before = ex.partition_point(|e| e.0 < hi);
                        before == 0 || ex[before - 1].1 <= lo
                    })
                    .collect()
            }
            Node::Containing(big, little) => {
                let little = little.spans(doc);
                if little.is_empty() {
                    return little;
                }
                let mut at = 0;
                let mut out = Vec::new();
                for b in big.spans(doc) {
                    while little.get(at).is_some_and(|l| l.start < b.start) {
                        at += 1;
                    }
                    match little.get(at) {
                        Some(l) if b.end >= l.end => out.push(b),
                        Some(_) => {}
                        None => break,
                    }
                }
                out
            }
            Node::Within(little, big) => {
                let big = big.spans(doc);
                if big.is_empty() {
                    return big;
                }
                let mut at = 0;
                let mut out = Vec::new();
                for l in little.spans(doc) {
                    while big.get(at).is_some_and(|b| b.end < l.end) {
                        at += 1;
                    }
                    match big.get(at) {
                        Some(b) if b.start <= l.start => out.push(l),
                        Some(_) => {}
                        None => break,
                    }
                }
                out
            }
            Node::Adjacent(clauses) => {
                let lists: Vec<(u32, Vec<Span>)> = clauses.iter().map(|(gap, c)| (*gap, c.spans(doc))).collect();
                ordered(&lists, 0)
            }
            Node::Near {
                clauses,
                slop,
                in_order,
            } => {
                let lists: Vec<(u32, Vec<Span>)> = clauses.iter().map(|c| (0, c.spans(doc))).collect();
                if lists.iter().any(|(_, l)| l.is_empty()) {
                    Vec::new()
                } else if *in_order {
                    ordered(&lists, *slop)
                } else {
                    near_unordered(lists, *slop)
                }
            }
        }
    }
}

/// Spans of several clauses, always the one that starts (then ends) first.
fn merged(mut lists: Vec<Vec<Span>>) -> Vec<Span> {
    lists.retain(|l| !l.is_empty());
    if lists.len() == 1 {
        return lists.remove(0);
    }
    use std::cmp::Reverse;
    let mut at = vec![0usize; lists.len()];
    let mut out = Vec::with_capacity(lists.iter().map(Vec::len).sum());
    let mut next: std::collections::BinaryHeap<_> = lists
        .iter()
        .enumerate()
        .map(|(i, l)| Reverse(((l[0].start, l[0].end), i)))
        .collect();
    while let Some(Reverse((_, i))) = next.pop() {
        crate::util::paced(1);
        out.push(lists[i][at[i]]);
        at[i] += 1;
        if let Some(s) = lists[i].get(at[i]) {
            next.push(Reverse(((s.start, s.end), i)));
        }
    }
    out
}

/// Ordered proximity with the gaps asked for before each clause, as Lucene's `NearSpansOrdered` finds it: every
/// clause only moves forward, to the first span that starts where the one before ends or later. The positions left
/// between the clauses (not those inside them) are the width, at most `slop`.
fn ordered(lists: &[(u32, Vec<Span>)], slop: i64) -> Vec<Span> {
    let mut out = Vec::new();
    let Some(((gap, first), rest)) = lists.split_first() else {
        return out;
    };
    let mut at = vec![0usize; rest.len()];
    for s in first.iter().filter(|s| s.start >= *gap) {
        crate::util::paced(1 + rest.len());
        let (mut end, mut width) = (s.end, 0u32);
        for ((gap, l), i) in rest.iter().zip(at.iter_mut()) {
            while l.get(*i).is_some_and(|n| n.start < end + gap) {
                *i += 1;
            }
            let Some(n) = l.get(*i) else { return out };
            width += n.start - end - gap;
            end = n.end;
        }
        if i64::from(width) <= slop {
            out.push(Span {
                start: s.start - gap,
                end,
                width,
            });
        }
    }
    out
}

/// Unordered proximity, as Lucene's `NearSpansUnordered` finds it: windows that hold one span of every clause, found
/// by always advancing the clause whose span comes first. A window ends where the furthest span seen so far does, and
/// its width is its whole length; the same window can come several times.
fn near_unordered(lists: Vec<(u32, Vec<Span>)>, slop: i64) -> Vec<Span> {
    let mut at = vec![0usize; lists.len()];
    let mut out = Vec::new();
    let mut end = lists.iter().map(|(_, l)| l[0].end).max().unwrap_or(0);
    let mut covered: u32 = lists.iter().map(|(_, l)| l[0].end - l[0].start).sum();
    // the clauses in Lucene's priority queue (a binary heap from 1, ties left where they are): which of two
    // clauses at the same place moves on decides the matches that follow
    let cur = |at: &[usize], i: usize| (lists[i].1[at[i]].start, lists[i].1[at[i]].end);
    let mut heap: Vec<usize> = vec![usize::MAX];
    for i in 0..lists.len() {
        heap.push(i);
        let mut k = heap.len() - 1;
        while k > 1 && cur(&at, i) < cur(&at, heap[k / 2]) {
            heap[k] = heap[k / 2];
            k /= 2;
        }
        heap[k] = i;
    }
    while heap.len() > 1 {
        crate::util::paced(1);
        let i = heap[1];
        let top = cur(&at, i);
        let width = end - top.0;
        if i64::from(width) - i64::from(covered) <= slop {
            out.push(Span {
                start: top.0,
                end,
                width,
            });
        }
        at[i] += 1;
        let Some(next) = lists[i].1.get(at[i]) else { break };
        covered = covered - (top.1 - top.0) + (next.end - next.start);
        end = end.max(next.end);
        // (`PriorityQueue.updateTop`)
        let (mut k, n) = (1, heap.len());
        loop {
            let mut j = 2 * k;
            if j >= n {
                break;
            }
            if j + 1 < n && cur(&at, heap[j + 1]) < cur(&at, heap[j]) {
                j += 1;
            }
            if cur(&at, heap[j]) >= cur(&at, i) {
                break;
            }
            heap[k] = heap[j];
            k = j;
        }
        heap[k] = i;
    }
    out
}

/// A word a positional query looks for.
pub(crate) enum Wanted {
    Is(String),
    Fits(Arc<TermMatcher>),
}

impl Wanted {
    pub(crate) fn fits(&self, term: &str) -> bool {
        match self {
            Wanted::Is(w) => w == term,
            Wanted::Fits(m) => m.is_match(term),
        }
    }
}

/// The words `q` looks for (not those it must not have), for a highlighter. `analyze`: the words of a text.
pub(crate) fn wanted(
    q: &SpanQ,
    analyze: &mut dyn FnMut(&str, Option<&str>) -> EsResult<Vec<String>>,
    out: &mut Vec<Wanted>,
) -> EsResult<()> {
    match q {
        SpanQ::Term { term } => out.push(Wanted::Is(term.clone())),
        SpanQ::Multi { matcher, analyzer } => out.push(Wanted::Fits(match analyzer {
            None => matcher.clone(),
            Some(by) => {
                let of = matcher.source().analyzed(&mut |t| analyze(t, by.as_deref()))?;
                Arc::new(of.matcher()?)
            }
        })),
        SpanQ::Text { text, analyzer, .. } => {
            out.extend(analyze(text, analyzer.as_deref())?.into_iter().map(Wanted::Is))
        }
        SpanQ::Near { clauses, .. } | SpanQ::Or(clauses) => clauses.iter().try_for_each(|c| wanted(c, analyze, out))?,
        SpanQ::Adjacent(clauses) => clauses.iter().try_for_each(|(_, c)| wanted(c, analyze, out))?,
        SpanQ::Not { include: q, .. } | SpanQ::First { inner: q, .. } | SpanQ::Script(q, _) => wanted(q, analyze, out)?,
        SpanQ::Filter { a, b, negate, .. } => {
            wanted(a, analyze, out)?;
            if !negate {
                wanted(b, analyze, out)?;
            }
        }
    }
    Ok(())
}

/// The positions of the text of a row, from and to, where the query matches.
pub(crate) fn places(ctx: &ShardCtx<'_>, q: &Positional, st: &SegState, row: u32) -> EsResult<Vec<(u32, u32)>> {
    let Some(f) = ctx.mapping.get(&q.field).filter(|f| f.ty.is_text() && own_name(f, q)) else {
        return Ok(Vec::new());
    };
    let tf = st.seg.text_field(f, &ctx.index.analyzers)?;
    // (looked for in the dictionary once, and not for every hit of the segment)
    let own = |m: &TermMatcher| {
        let find = || Ok(tf.terms()?.matching(m));
        ctx.names().matching(&st.seg, f.col, m, find)
    };
    if q.interval_scoring {
        return crate::intervals::places(&q.query, ctx, f, &tf, &own, row);
    }
    let node = bind(&q.query, &tf, (&|_| Ok(Arc::default()), &own), &mut Vec::new())?;
    Ok(node.spans(row).iter().map(|s| (s.start, s.end)).collect())
}

/// Elasticsearch looks the words of `intervals` up under the name that is given: an alias has none.
fn own_name(f: &crate::mapping::FieldDef, q: &Positional) -> bool {
    !q.interval_scoring || f.alias_of.is_none()
}

/// Evaluates a positional query on a segment.
pub fn eval(ctx: &ShardCtx<'_>, q: &Positional, boost: f32, st: &SegState, need: bool) -> EsResult<Res> {
    let rows = st.seg.rows;
    let mut docs = RoaringBitmap::new();
    let mut scores = need.then(|| vec![0f32; rows as usize]);
    let Some(f) = ctx.mapping.get(&q.field).filter(|f| own_name(f, q)) else {
        return Ok(Res { docs, scores });
    };
    if !f.ty.is_text() {
        return Err(crate::query::unmade(match q.interval_scoring {
            true => format!(
                "Can only use interval queries on text fields - not on [{}] which is of type [{}]",
                f.path,
                f.type_name()
            ),
            false => format!(
                "Span term query requires position data, but field {} was indexed without position data",
                f.path
            ),
        }));
    }
    let tf = st.seg.text_field(f, &ctx.index.analyzers)?;
    if q.interval_scoring {
        let deletes = st.deletes.as_deref();
        crate::intervals::eval(&q.query, ctx, f, &tf, deletes, |doc, score| {
            docs.insert(doc);
            if let Some(s) = scores.as_mut() {
                s[doc as usize] = boost * score;
            }
        })?;
        return Ok(Res { docs, scores });
    }
    let mut terms = Vec::new();
    let of_index = |m: &Arc<TermMatcher>| {
        ctx.span_terms.get(&q.field, m, || {
            let mut out = crate::btree::BTreeSet::new();
            for st in ctx.snap.segs.iter().filter(|_| need) {
                let tf = st.seg.text_field(f, &ctx.index.analyzers)?;
                let dict = tf.terms()?;
                for i in dict.matching(m) {
                    out.insert(dict.get(i as usize).to_string());
                    crate::query::limits::check_clauses(out.len())?;
                }
            }
            Ok(out.into_iter().collect())
        })
    };
    let own = |m: &TermMatcher| Ok(Arc::new(tf.terms()?.matching(m)));
    let node = bind(&q.query, &tf, (&of_index, &own), &mut terms)?;
    let mut candidates = node.candidates();
    if let Some(d) = &st.deletes {
        candidates -= &**d;
    }
    let sim = if need {
        let (dc, ttf) = ctx.field_stats(f)?;
        terms.sort();
        terms.dedup();
        let mut sum_idf = 0f64;
        for t in &terms {
            // (a term no document holds weighs nothing: other clauses matched)
            let df = ctx.doc_freq(f, t)?;
            if df > 0 {
                sum_idf += idf(df, dc) as f64;
            }
        }
        Some(ctx.bm25(f, boost, sum_idf as f32, dc, ttf))
    } else {
        None
    };
    for doc in candidates {
        crate::util::in_time();
        let spans = node.spans(doc);
        if spans.is_empty() {
            continue;
        }
        docs.insert(doc);
        if let (Some(s), Some(sim)) = (scores.as_mut(), &sim) {
            // every occurrence weighs 1 / (1 + width)
            let add = |f: f32, x: &Span| (f as f64 + 1.0 / (1.0 + x.width as f64)) as f32;
            let freq = spans.iter().fold(0.0, add);
            tf.reads(crate::usage::NORMS);
            s[doc as usize] = sim.score(freq, tf.norms[doc as usize]);
        }
    }
    Ok(Res { docs, scores })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sp(start: u32, end: u32) -> Span {
        near(start, end, 0)
    }

    fn near(start: u32, end: u32, width: u32) -> Span {
        Span { start, end, width }
    }

    #[test]
    fn ordered_and_unordered_proximity() {
        // "a x b a b": a at 0 and 3, b at 2 and 4
        let (a, b) = ((0, vec![sp(0, 1), sp(3, 4)]), (0, vec![sp(2, 3), sp(4, 5)]));
        let lists = [a.clone(), b.clone()];
        assert_eq!(ordered(&lists, 0), vec![near(3, 5, 0)]);
        assert_eq!(ordered(&lists, 1), vec![near(0, 3, 1), near(3, 5, 0)]);
        // b before a counts only unordered; the width of a window is its length
        let rev = [b, a];
        assert_eq!(ordered(&rev, 0), vec![near(2, 4, 0)]);
        assert_eq!(near_unordered(rev.to_vec(), 0), vec![near(2, 4, 2), near(3, 5, 2)]);
        assert_eq!(
            near_unordered(rev.to_vec(), 1),
            vec![near(0, 3, 3), near(2, 4, 2), near(3, 5, 2)]
        );
        // a window keeps the furthest end it has seen
        let long = [(0, vec![sp(0, 5), sp(1, 2)]), (0, vec![sp(0, 1), sp(3, 4)])];
        assert_eq!(
            near_unordered(long.to_vec(), 9),
            vec![near(0, 5, 5), near(0, 5, 5), near(1, 5, 4)]
        );
    }

    #[test]
    fn adjacent_spans_leave_out_only_their_gaps() {
        let l = |v: &[(u32, u32)]| v.iter().map(|&(a, b)| sp(a, b)).collect::<Vec<_>>();
        // [a | b c] d
        let first = l(&[(0, 1), (0, 2), (4, 5)]);
        assert_eq!(
            ordered(&[(0, first), (0, l(&[(2, 3), (5, 6)]))], 0),
            vec![sp(0, 3), sp(4, 6)]
        );
        assert_eq!(
            ordered(&[(0, l(&[(0, 1), (3, 4)])), (1, l(&[(2, 3), (4, 5)]))], 0),
            vec![sp(0, 3)]
        );
        assert_eq!(
            ordered(&[(1, l(&[(0, 1), (3, 4)])), (0, l(&[(4, 5)]))], 0),
            vec![sp(2, 5)]
        );
        assert!(ordered(&[(0, l(&[(0, 1)])), (0, Vec::new())], 0).is_empty());
    }

    #[test]
    fn a_span_query_counts_its_leaves() {
        let or = json!({"span_or": {"clauses": vec![json!({"span_term": {"t": "a"}}); 5]}});
        let q = json!({"include": or, "exclude": {"span_near": {"clauses": [or, or], "slop": 1}}});
        assert_eq!(parse_span("span_not", &q).unwrap().1.leaves(), 15);
    }

    #[test]
    fn span_queries_parse_and_check_fields() {
        let (f, q) = parse_span(
            "span_near",
            &json!({"clauses": [{"span_term": {"t": "a"}}, {"span_or": {"clauses": [{"span_term": {"t": {"value": "b"}}}, {"span_multi": {"match": {"prefix": {"t": "c"}}}}]}}], "slop": 2, "in_order": false}),
        )
        .unwrap();
        assert_eq!(f, "t");
        assert!(matches!(q, SpanQ::Near { slop: 2, in_order: false, ref clauses } if clauses.len() == 2));
        assert!(parse_span(
            "span_near",
            &json!({"clauses": [{"span_term": {"t": "a"}}, {"span_term": {"u": "b"}}]})
        )
        .is_err());
        assert!(parse_span("span_near", &json!({"clauses": [{"term": {"t": "a"}}]})).is_err());
        assert!(parse_span("span_near", &json!({"clauses": []})).is_err());
        assert!(parse_span("span_first", &json!({"match": {"span_term": {"t": "a"}}})).is_err());
        assert!(parse_span("span_multi", &json!({"match": {"fuzzy": {"t": "a"}}})).is_err());
        let p = parse_intervals(&json!({"t": {"all_of": {"ordered": true, "max_gaps": 1, "intervals": [
            {"match": {"query": "a b", "max_gaps": 0, "ordered": true}},
            {"any_of": {"intervals": [{"match": {"query": "c"}}, {"prefix": {"prefix": "d"}}]}}],
            "filter": {"not_containing": {"match": {"query": "x"}}}}}}))
        .unwrap();
        assert!(
            p.interval_scoring
                && matches!(
                    p.query,
                    SpanQ::Filter {
                        negate: true,
                        rel: Rel::Containing,
                        ..
                    }
                )
        );
        let gaps = |n: i32| match parse_intervals(&json!({"t": {"match": {"query": "a", "max_gaps": n}}})) {
            Ok(Positional {
                query: SpanQ::Text { slop, .. },
                ..
            }) => slop,
            _ => 0,
        };
        assert_eq!([gaps(-1), gaps(-2), gaps(3)], [UNBOUNDED, NEVER, 3]);
        assert!(parse_intervals(&json!({"t": {"bogus": {}}})).is_err());
    }
}
