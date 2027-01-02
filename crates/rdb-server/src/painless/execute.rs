//! `_scripts/painless/_execute`: runs one script, on one document where its context has documents.
use serde_json::json;

use super::context::{self, Context};
use super::*;
use crate::scriptdoc::{Names, Record};

/// A context by the name the request gives it.
fn context_of(name: &str) -> Option<&'static Context> {
    let known = matches!(name, "painless_test" | "filter" | "score") || name.ends_with("_field");
    context::named(name).filter(|_| known)
}

fn invalid(why: &str) -> EsError {
    EsError::new(
        400,
        "action_request_validation_exception",
        format!("Validation Failed: 1: {why};"),
    )
}

/// What the script of the field `name` emits for the document `source`, as JSON; a point is `{lat, lon}`.
pub fn emitted(program: &Program, doc: Record, params: &J, source: &J, name: &str) -> EsResult<Vec<J>> {
    let params = V::params(params);
    if program.source().contains("_source") {
        if let V::Map(m) = &params {
            m.inside()?.insert("_source", V::from_json(source));
        }
    }
    let out = V::list(Vec::new());
    host::of_field(name, None);
    program.run(vec![("doc", V::doc(doc)), ("params", params), (EMITTED, out.clone())])?;
    let all = out.items()?.unwrap_or_default();
    let one = |v: &V| match v {
        V::Map(m) => {
            let (lat, lon) = point(&m.borrow()).unwrap_or_default();
            if !(-90.0..=90.0).contains(&lat) || !(-180.0..=180.0).contains(&lon) {
                let (what, x, most) = match (-90.0..=90.0).contains(&lat) {
                    true => ("longitude", lon, "180.0"),
                    false => ("latitude", lat, "90.0"),
                };
                let x = crate::util_fmt::java_double_string(x);
                return Err(EsError::illegal(format!(
                    "invalid {what} {x}; must be between -{most} and {most}"
                )));
            }
            Ok(json!({"lat": lat, "lon": lon}))
        }
        V::Num(x) if !x.is_finite() => Err(EsError::unsupported("a value of a field that is no finite number")),
        v => Ok(v.json()),
    };
    all.iter().map(one).collect()
}

pub fn run(srv: &crate::api::Server, body: &J) -> EsResult<crate::http::Response> {
    let of = "painless_execute_request";
    for k in body.as_object().into_iter().flat_map(|o| o.keys()) {
        if !matches!(k.as_str(), "script" | "context" | "context_setup") {
            return Err(EsError::x_content(format!("[{{pos}}] [{of}] unknown field [{k}]")).at_key(k));
        }
    }
    let def = body.get("script").filter(|s| !s.is_null());
    let def = def.ok_or_else(|| EsError::illegal("Required [script]"))?;
    shape(def).map_err(|e| EsError::wrapped(e, &format!("[{of}] failed to parse field [script]")))?;
    let name = match body.get("context") {
        None => "painless_test",
        Some(J::String(s)) => s,
        Some(v) => {
            let why = format!(
                "[{{pos}}] [{of}] context doesn't support values of type: {}",
                crate::query::token_name(v)
            );
            return Err(EsError::x_content(why).at_value("context"));
        }
    };
    const SETUP: [&str; 4] = ["document", "index", "query", "xcontentType"];
    let of_setup = body.get("context_setup").and_then(J::as_object);
    if let Some(k) = of_setup.and_then(|o| o.keys().find(|k| !SETUP.contains(&k.as_str()))) {
        let near = crate::query::did_you_mean(k, &SETUP);
        let mut e = EsError::x_content(format!("[{{pos}}] [{of}] failed to parse field [context_setup]"));
        let why = format!("[{{pos}}] [execute_script_context] unknown field [{k}]{near}");
        let cause = json!({"type": "x_content_parse_exception", "reason": why});
        e.extra.push(("caused_by".into(), cause));
        return Err(e.at_key(k));
    }
    let context = context_of(name).ok_or_else(|| {
        let mut e = EsError::x_content(format!("Failed to build [{of}] after last required field arrived"));
        let cause = json!({
            "type": "unsupported_operation_exception",
            "reason": format!("unsupported script context name [{name}]"),
        });
        e.extra.push(("caused_by".into(), cause));
        e
    })?;
    if def.get("id").is_some() {
        return Err(invalid("only inline scripts are supported"));
    }
    if std::ptr::eq(context, &context::TEST) {
        let (program, params) = parse(def, context)?;
        // (the parameters of this context cannot be changed)
        let params = V::params(&params);
        if let V::Map(m) = &params {
            let _ = m.clone().of_kind(Kind::Fixed);
        }
        let text = program.run_text(vec![("params", params)])?;
        return Ok(crate::http::Response::json(
            200,
            crate::util_fmt::to_vec(&json!({"result": text})),
        ));
    }
    let setup = &body["context_setup"];
    if !setup.is_object() {
        return Err(invalid("context_setup is a required parameter for current context"));
    }
    let index = setup["index"]
        .as_str()
        .ok_or_else(|| invalid("index is a required parameter for current context"))?;
    let document = &setup["document"];
    if !document.is_object() {
        return Err(invalid("document is a required parameter for current context"));
    }
    let index = match &srv.cat().resolve(index, false)?[..] {
        [one] => one.clone(),
        _ => return Err(EsError::illegal("indices parameter must reference exactly one index")),
    };
    let mapping = index.mapping();
    let (program, params) = parse(def, context)?;
    let names = Names::of(program.doc_reads(), &[&params]);
    let params = V::params(&params);
    if let V::Map(m) = &params {
        m.inside()?.insert("_source", V::from_json(document));
    }
    let emitted = V::list(Vec::new());
    let score = match setup.get("query").filter(|q| !q.is_null()) {
        None => 0.0,
        Some(q) => match q.get("match_all") {
            Some(m) => match m.get("boost") {
                None => 1.0,
                Some(b) => {
                    let x = b
                        .as_f64()
                        .or_else(|| b.as_str().and_then(crate::util_fmt::parse_java_double));
                    let x = x.ok_or_else(|| {
                        let typ = "number_format_exception";
                        EsError::new(400, typ, format!("For input string: {b}"))
                    })?;
                    x as f32 as f64
                }
            },
            None => return Err(EsError::unsupported("[_execute] with another query than [match_all]")),
        },
    };
    host::of_field(name, None);
    let v = program.run(vec![
        (
            "doc",
            V::doc(Record::read(
                &names,
                document,
                &mapping,
                &index.analyzers,
                &index.name,
                false,
            )),
        ),
        ("params", params),
        ("_score", V::Num(score)),
        (EMITTED, emitted.clone()),
    ])?;
    let all = emitted.items()?.unwrap_or_default();
    let texts = |f: &dyn Fn(&V) -> EsResult<J>| all.iter().map(f).collect::<EsResult<Vec<J>>>().map(J::Array);
    let result = match name {
        "filter" | "score" => v.json(),
        "date_field" => texts(&|v| {
            let ms = num::int(v).unwrap_or(0);
            Ok(J::String(crate::datemath::format_date(None, ms, &crate::tz::Zone::UTC)))
        })?,
        "geo_point_field" => texts(&|v| match v {
            V::Map(m) => {
                let (lat, lon) = point(&m.borrow()).unwrap_or_default();
                Ok(json!({"coordinates": [lon, lat], "type": "Point"}))
            }
            _ => Ok(J::Null),
        })?,
        "boolean_field" => {
            let mut l: Vec<bool> = all.iter().map(|v| matches!(v, V::Bool(true))).collect();
            l.sort_unstable();
            json!(l)
        }
        "ip_field" => texts(&|v| {
            let s = v.text()?;
            let a =
                crate::ip::parse(&s).ok_or_else(|| EsError::illegal(format!("'{s}' is not an IP string literal.")))?;
            Ok(J::String(crate::ip::format(&a)))
        })?,
        "composite_field" => {
            let mut out = Map::new();
            for v in &all {
                let V::Map(m) = v else { continue };
                for (k, v) in m.borrow().iter() {
                    let l = out
                        .entry(format!("composite_field.{}", key_text(k)))
                        .or_insert_with(|| J::Array(Vec::new()));
                    if let J::Array(l) = l {
                        l.push(v.checked_json()?);
                    }
                }
            }
            J::Object(out)
        }
        _ => texts(&|v| v.checked_json())?,
    };
    Ok(crate::http::Response::json(
        200,
        crate::util_fmt::to_vec(&json!({"result": result})),
    ))
}
