//! The lines of a `_bulk` body that say what to do, read in the same way on a single node and in a cluster.
use crate::docapi::token_name;
use crate::error::{EsError, EsResult};
use serde_json::{Map, Value as J};

/// The lines of a body that hold something, with their numbers.
pub(crate) fn lines(body: &[u8]) -> impl Iterator<Item = (usize, &[u8])> + Clone {
    let all = body.split(|b| *b == b'\n').enumerate();
    let held = all.filter(|(_, l)| !l.iter().all(|b| b.is_ascii_whitespace()));
    held.map(|(at, l)| (at + 1, l))
}

fn wrong(n: usize, why: String) -> EsError {
    EsError::illegal(format!("Malformed action/metadata line [{n}], {why}"))
}

/// The action of line `n` of a body and what it says of it. A parameter that is not known fails the request: a name with
/// an error in it would take away what the line was to be guarded by.
pub(crate) fn action(n: usize, line: &[u8]) -> EsResult<(&'static str, J)> {
    let read: J = crate::api::guarded_reading(|| {
        crate::jsonin::from_slice(line).map_err(|e| wrong(n, format!("expected a JSON object: {e}")))
    })?;
    let found = |v: &J| token_name(v);
    let J::Object(whole) = read else {
        return Err(wrong(n, format!("expected START_OBJECT but found [{}]", found(&read))));
    };
    let mut all = whole.into_iter();
    let Some((name, params)) = all.next() else {
        return Err(wrong(n, "expected FIELD_NAME but found [END_OBJECT]".into()));
    };
    let Some(mut kind) = ["create", "delete", "index", "update"].into_iter().find(|k| *k == name) else {
        return Err(wrong(
            n,
            format!("expected field [create], [delete], [index] or [update] but found [{name}]"),
        ));
    };
    let J::Object(params) = params else {
        return Err(wrong(
            n,
            format!("expected START_OBJECT or END_OBJECT but found [{}]", found(&params)),
        ));
    };
    if all.next().is_some() {
        return Err(wrong(n, "expected END_OBJECT but found [FIELD_NAME]".into()));
    }
    let mut kept = Map::new();
    for (k, v) in params {
        let unknown = || {
            let why = format!("Action/metadata line [{n}] contains an unknown parameter [{k}]");
            Err(EsError::illegal(why))
        };
        let text = |v: &J| v.as_str().map_or_else(|| v.to_string(), String::from);
        let number = |v: &J| {
            let wrong = |t: &str| EsError::new(400, "number_format_exception", format!("For input string: \"{t}\""));
            let t = text(v);
            t.parse::<i64>().map(J::from).map_err(|_| wrong(&t))
        };
        let v = match (k.as_str(), v) {
            ("_source", v @ J::Object(_)) | ("dynamic_templates", v @ J::Object(_)) => v,
            ("dynamic_templates", v) if !v.is_array() => return unknown(),
            (_, v @ (J::Object(_) | J::Array(_))) => {
                let what = found(&v);
                return Err(wrong(
                    n,
                    format!("expected a simple value for field [{k}] but found [{what}]"),
                ));
            }
            (_, J::Null) => continue,
            ("_source", v) => v,
            ("_index" | "_id" | "routing" | "pipeline" | "version_type", v) => text(&v).into(),
            ("version" | "if_seq_no" | "if_primary_term" | "retry_on_conflict", v) => number(&v)?,
            ("require_alias" | "require_data_stream" | "list_executed_pipelines", v) => {
                crate::snapshot::boolean(&text(&v))?.into()
            }
            ("op_type", v) => {
                match text(&v).as_str() {
                    "create" if kind == "index" => kind = "create",
                    "create" | "index" => {}
                    t => {
                        let why = format!("opType must be 'create' or 'index', found: [{t}]");
                        return Err(EsError::illegal(why));
                    }
                }
                continue;
            }
            _ => return unknown(),
        };
        kept.insert(k, v);
    }
    Ok((kind, J::Object(kept)))
}

/// Takes the document that an update may write as a new one through the pipelines of its index: `upsert`, or `doc` with
/// `doc_as_upsert`. `None`: there is none, or nothing changed it. Where the pipelines send it is not followed: an update
/// is of one document.
pub(crate) fn update_through_pipelines(
    slow: &mut usize,
    srv: &crate::api::Server,
    requested: Option<&str>,
    index: &str,
    id: Option<&str>,
    routing: Option<&str>,
    body: &[u8],
) -> EsResult<Option<Vec<u8>>> {
    let mut all: J = crate::api::guarded_reading(|| {
        crate::jsonin::from_slice(body).map_err(|e| EsError::x_content(format!("Failed to parse request body: {e}")))
    })?;
    let whole = all["doc_as_upsert"] == true || all["doc_as_upsert"] == "true";
    let Some(doc) = all
        .get_mut(if whole { "doc" } else { "upsert" })
        .filter(|d| d.is_object())
    else {
        return Ok(None);
    };
    let text = crate::util_fmt::to_vec(doc);
    let done = crate::ingest::apply_within(slow, srv, requested, index, id, routing, &text)?;
    let crate::ingest::Ingested::Doc { source, .. } = done else {
        return Ok(None);
    };
    *doc = crate::api::guarded_reading(|| {
        crate::jsonin::from_slice(&source).map_err(|e| EsError::x_content(e.to_string()))
    })?;
    Ok(Some(crate::util_fmt::to_vec(&all)))
}
