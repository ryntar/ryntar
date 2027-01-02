//! What the name of a field may be, in a document and in a mapping, and what a name with dots stands for.
use crate::error::{EsError, EsResult};
use crate::mapping::Mapping;
use serde_json::{Map, Value as J};

/// The fields of the index itself: neither a document nor a mapping may bring one.
const OWN: &str = "_id _source _routing _index _ignored _field_names _seq_no _version _tier _nested_path _ignored_source _index_mode _data_stream_timestamp _feature _inference_fields";

fn is_own(name: &str) -> bool {
    name.starts_with('_') && OWN.split(' ').any(|x| x == name)
}

/// Whether there is nothing but white space, as Java has it (a space that does not break a line is none).
fn blank(s: &str) -> bool {
    s.chars().all(crate::folding::is_space)
}

fn trailing_dot(name: &str) -> EsError {
    EsError::unsupported(format!("a field name that ends with a dot: [{name}]"))
}

/// Refuses the key `k` of a document, whose value is `v`, in the object at `within`.
pub fn check(within: &str, k: &str, v: &J) -> EsResult<()> {
    // (what was accepted once is not refused later)
    if crate::memgov::is_acknowledged() {
        return Ok(());
    }
    let path = || match within {
        "" => k.to_string(),
        w => format!("{w}.{k}"),
    };
    let at_key = |mut e: EsError| {
        e.doc_at = Some(Box::new((path(), v.clone())));
        e
    };
    let failed = |why: String| {
        let mut e = EsError::document_parsing(format!("[{}] failed to parse: {why}", crate::error::DOC_KEY));
        e.extra
            .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
        at_key(e)
    };
    if k.is_empty() {
        return Err(failed("field name cannot be an empty string".into()));
    }
    if k.contains('.') {
        let named = k.trim_end_matches('.');
        if named.is_empty() {
            return Err(failed("field name cannot contain only dots".into()));
        }
        for part in named.split('.') {
            if part.is_empty() {
                return Err(failed(format!("field name cannot contain only whitespace: ['{k}']")));
            }
            if blank(part) {
                return Err(failed(format!(
                    "field name starting or ending with a [.] makes object resolution ambiguous: [{k}]"
                )));
            }
        }
        if named.len() != k.len() {
            return Err(at_key(trailing_dot(k)));
        }
    } else if blank(k) {
        return Err(at_key(EsError::document_parsing(format!(
            "[{}] Field name cannot contain only whitespace: [{}]",
            crate::error::DOC_KEY,
            path()
        ))));
    }
    let first = k.split('.').next().unwrap_or(k);
    if within.is_empty() && is_own(first) {
        let whole = below(k, first.len(), v.clone());
        let why = format!(
            "[{}] Field [{first}] is a metadata field and cannot be added inside a document. Use the index API request parameters.",
            crate::error::DOC_POS
        );
        let e = EsError::doc_field(first, first, &whole, EsError::document_parsing(why));
        return Err(at_key(e));
    }
    Ok(())
}

/// Refuses the name of a field in the `properties` `all` of a mapping of a request.
pub fn check_mapped(name: &str, within: &str, all: &Map<String, J>) -> EsResult<()> {
    let of = |why: &str| {
        let cause = EsError::illegal(why);
        let mut e = EsError::mapper_parsing(format!("Failed to parse mapping: {why}"));
        e.extra.push(("caused_by".into(), J::Object(cause.cause())));
        Err(e)
    };
    let named = name.trim_end_matches('.');
    if named.is_empty() && !name.is_empty() {
        return of("field name cannot contain only dots");
    }
    for part in named.split('.') {
        if part.is_empty() {
            return of("field name cannot be an empty string");
        }
        if blank(part) {
            return of("field name cannot contain only whitespaces");
        }
    }
    if named.len() != name.len() {
        return Err(trailing_dot(name));
    }
    let is_object = |f: &J| matches!(f["type"].as_str(), None | Some("object" | "nested" | "passthrough"));
    for (i, _) in name.match_indices('.') {
        if all.get(&name[..i]).is_some_and(|f| !is_object(f)) {
            return of(&format!(
                "can't merge a non object mapping [{within}{}] with an object mapping",
                &name[..i]
            ));
        }
    }
    let first = name.split('.').next().unwrap_or(name);
    if within.is_empty() && (is_own(first) || first == "_doc_count") {
        let how = match first.len() == name.len() && all.get(name).is_some_and(|f| !is_object(f)) {
            true => "more than once",
            false => "both as an object and a field",
        };
        return Err(EsError::mapper_parsing(format!("Field [{first}] is defined {how}")));
    }
    Ok(())
}

/// The object that the key `k` with the value `v` stands for, below the dot at `dot`: of `a.b.c`, below `a`,
/// `{"b": {"c": v}}`.
pub fn below(k: &str, dot: usize, v: J) -> J {
    let mut out = v;
    // (each name of it is a level: more than a mapping may have are left in one)
    let names = k.get(dot + 1..).into_iter();
    for name in names.flat_map(|rest| {
        let deep = rest.matches('.').count() >= crate::mapping::MAX_LEVELS;
        rest.rsplitn(if deep { 1 } else { usize::MAX }, '.')
    }) {
        let mut m = Map::new();
        m.insert(name.to_string(), out);
        out = J::Object(m);
    }
    out
}

/// The first dot of `k`, a key of the object at `within`, up to which it names an object with rules of its own: a nested
/// one, one that is not indexed, a flattened field.
pub fn special_above(m: &Mapping, within: &str, k: &str) -> Option<usize> {
    let mut dots = k.match_indices('.').map(|(i, _)| i).peekable();
    dots.peek()?;
    let mut path = match within {
        "" => String::new(),
        w => format!("{w}."),
    };
    let start = path.len();
    path.push_str(k);
    dots.find(|i| {
        let p = &path[..start + i];
        m.nested.contains_key(p) || m.disabled.contains(p) || m.flattened.contains(p)
    })
}

/// `root` with the keys that name something within such an object as that object, as they mean the same;
/// `None`: there is no such key.
pub fn spelled_out(m: &Mapping, root: &Map<String, J>) -> EsResult<Option<Map<String, J>>> {
    if m.nested.is_empty() && m.disabled.is_empty() && m.flattened.is_empty() {
        return Ok(None);
    }
    // (no name that is longer names one of them)
    let most = Longest::new();
    let mut path = String::new();
    match has_any(m, &most, &mut path, root) {
        true => spell(m, longest(m, &most), "", root.clone()).map(Some),
        false => Ok(None),
    }
}

fn objects(v: &J) -> impl Iterator<Item = &Map<String, J>> {
    let (one, many) = match v {
        J::Object(o) => (Some(o), None),
        J::Array(a) => (None, Some(a)),
        _ => (None, None),
    };
    one.into_iter()
        .chain(many.into_iter().flatten().filter_map(J::as_object))
}

type Longest = std::cell::OnceCell<usize>;

/// The length of the longest name of what has rules of its own; it is not looked for before it is needed.
fn longest(m: &Mapping, known: &Longest) -> usize {
    *known.get_or_init(|| {
        let all = m.nested.keys().chain(&m.disabled).chain(&m.flattened);
        all.map(String::len).max().unwrap_or(0)
    })
}

/// Whether a key with dots names something within one of them; `path`: that of `o`.
fn has_any(m: &Mapping, most: &Longest, path: &mut String, o: &Map<String, J>) -> bool {
    let start = path.len();
    for (k, v) in o {
        let dotted = k.contains('.');
        if !dotted && objects(v).next().is_none() {
            continue;
        }
        if start > 0 {
            path.push('.');
        }
        let from = path.len();
        path.push_str(k);
        let most_long = longest(m, most);
        let dots = k
            .match_indices('.')
            .map(|(i, _)| from + i)
            .take_while(|e| *e <= most_long);
        let special = |p: &str| m.nested.contains_key(p) || m.disabled.contains(p) || m.flattened.contains(p);
        let found = dots.into_iter().any(|e| special(&path[..e]))
            || path.len() < most_long && objects(v).any(|o| has_any(m, most, path, o));
        path.truncate(start);
        if found {
            return true;
        }
    }
    false
}

/// (It takes the object: a copy at each level would be as many as there are levels.)
fn spell(m: &Mapping, most: usize, within: &str, o: Map<String, J>) -> EsResult<Map<String, J>> {
    if within.len() >= most {
        return Ok(o);
    }
    let mut out = Map::new();
    for (k, mut v) in o {
        let k = k.as_str();
        let dot = special_above(m, within, k);
        let name = match dot {
            Some(i) => {
                check(within, k, &v)?;
                &k[..i]
            }
            None => k,
        };
        let path = match within {
            "" => name.to_string(),
            w => format!("{w}.{name}"),
        };
        if let Some(i) = dot {
            v = below(k, i, v);
        }
        if !m.disabled.contains(&path) && !m.flattened.contains(&path) {
            match &mut v {
                J::Object(o) => *o = spell(m, most, &path, std::mem::take(o))?,
                J::Array(a) => {
                    for o in a.iter_mut().filter_map(J::as_object_mut) {
                        *o = spell(m, most, &path, std::mem::take(o))?;
                    }
                }
                _ => {}
            }
        }
        // (the object may be there under its own name too: they are two of them then)
        match out.get_mut(name) {
            None => {
                out.insert(name.to_string(), v);
            }
            Some(J::Array(a)) => match v {
                J::Array(b) => a.extend(b),
                v => a.push(v),
            },
            Some(there) => {
                let first = there.take();
                *there = match v {
                    J::Array(mut b) => {
                        b.insert(0, first);
                        J::Array(b)
                    }
                    v => J::Array(vec![first, v]),
                };
            }
        }
    }
    Ok(out)
}
