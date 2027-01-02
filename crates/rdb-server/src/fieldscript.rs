//! `script` of a field: its values are made by a script when a document is written. The values are not in `_source`, so
//! `fields` of a search runs the script again, as Elasticsearch does.
use crate::error::{EsError, EsResult};
use crate::index::{Index, ParsedDoc};
use crate::mapping::{FType, FieldDef, Mapping};
use crate::present::Reader;
use crate::scriptdoc::{Names, Record};
use serde_json::{json, Map, Value as J};
use std::cell::RefCell;

/// The name `emit` goes by for a type of a field; `None`: fields of the type have no script.
fn emits_as(typ: &str) -> Option<&str> {
    match typ {
        "date_nanos" => Some("date"),
        "long" | "double" | "keyword" | "date" | "ip" | "boolean" | "geo_point" => Some(typ),
        _ => None,
    }
}

/// The script of a field.
pub fn of(f: &FieldDef) -> Option<&J> {
    if f.extra.is_empty() {
        return None;
    }
    f.extra
        .get("script")
        .filter(|s| !s.is_null() && emits_as(f.type_name()).is_some())
}

/// The definition of a script as a mapping prints it.
pub fn normal(def: &J) -> J {
    let empty = |v: &J| v.is_null() || v.as_object().is_some_and(Map::is_empty);
    let mut out = Map::new();
    out.insert("source".into(), def.get("source").unwrap_or(def).clone());
    out.insert("lang".into(), json!("painless"));
    if let Some(p) = def.get("params").filter(|p| !empty(p)) {
        out.insert("params".into(), p.clone());
    }
    J::Object(out)
}

/// A script as Java prints it, in the errors of a changed mapping.
pub fn printed(def: Option<&J>) -> String {
    let Some(def) = def.filter(|d| !d.is_null()) else {
        return "null".into();
    };
    let def = normal(def);
    let params = def
        .get("params")
        .map_or_else(|| "{}".to_string(), crate::docpos::preview);
    let source = def["source"].as_str().unwrap_or_default();
    format!("Script{{type=inline, lang='painless', idOrCode='{source}', options={{}}, params={params}}}")
}

/// What is wrong with the script of a field in a mapping of a request, or with what stands beside it.
pub fn check(name: &str, typ: &str, o: &Map<String, J>) -> EsResult<()> {
    let given = |k: &str| o.get(k).filter(|v| !v.is_null());
    let on_error = given("on_script_error");
    if let Some(v) = on_error.filter(|v| !matches!(v.as_str(), Some("fail" | "continue"))) {
        let shown = crate::docpos::preview(v);
        return Err(EsError::mapper_parsing(format!(
            "Unknown value [{shown}] for field [on_script_error] - accepted values are [fail, continue]"
        )));
    }
    let Some(def) = given("script") else {
        return match on_error {
            Some(_) => Err(EsError::illegal(
                "Field [on_script_error] requires field [script] to be configured",
            )),
            None => Ok(()),
        };
    };
    let Some(emits) = emits_as(typ) else {
        return Err(EsError::unsupported(format!(
            "[script] of the field [{name}] of type [{typ}]"
        )));
    };
    if !def.is_string() && !def.is_object() {
        return Err(EsError::illegal("Script value should be a String or a Map"));
    }
    if def.get("id").is_some() {
        return Err(EsError::illegal(format!(
            "stored scripts are not supported on field [{name}]"
        )));
    }
    crate::painless::shape_in_map(def, false)?;
    if def.is_object() && def.get("source").is_none() {
        return Err(EsError::new(
            400,
            "parse_exception",
            "Expected one of [source] or [id] fields, but found none",
        ));
    }
    if let Some(lang) = def.get("lang").filter(|l| *l != "painless") {
        return Err(EsError::unsupported(format!(
            "[script] of the field [{name}] in the language [{}]",
            crate::docpos::preview(lang)
        )));
    }
    if let Some(k) = ["null_value", "ignore_malformed", "coerce"]
        .iter()
        .find(|k| given(k).is_some())
    {
        return Err(EsError::illegal(format!(
            "Field [{k}] cannot be set in conjunction with field [script]"
        )));
    }
    let off = |k: &str| given(k).is_some_and(|v| v == &J::Bool(false) || v == "false");
    for (wrong, why) in [
        (
            given("copy_to").is_some(),
            "Cannot define copy_to parameter on a field with a script",
        ),
        (
            given("fields").is_some_and(|f| f.as_object().is_some_and(|f| !f.is_empty())),
            "Cannot define multifields on a field with a script",
        ),
        (
            off("index") && off("doc_values"),
            "Cannot define script on field with index:false and doc_values:false",
        ),
    ] {
        if wrong {
            return Err(EsError::mapper_parsing(why));
        }
    }
    crate::painless::parsed_for(def, crate::painless::context::emits(emits)).map(drop)
}

/// The field for the values its script gives: they are no texts to be read by its format.
fn plain(f: &FieldDef) -> FieldDef {
    let mut f = f.clone();
    f.extra.remove("script");
    if let FType::Date { format } = &mut f.ty {
        *format = "epoch_millis".into();
    }
    f
}

thread_local! {
    /// The fields being made, each for the script of the one before it.
    static MAKING: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    /// What the fields of the document that is being made gave, and how many scripts ran for it: fields that read one another
    /// are each made once, not once for every way that leads to them.
    static MADE: RefCell<(usize, std::collections::HashMap<String, Vec<J>>)> = RefCell::default();
}

/// The values the script `def` of the field gives for a document, in its order: milliseconds for a date, `{lat, lon}` for a
/// point. `new`: the document is being written.
pub fn run(
    f: &FieldDef,
    def: &J,
    source: &J,
    mapping: &Mapping,
    analyzers: &crate::analysis::Registry,
    index: &str,
    new: bool,
) -> EsResult<Vec<J>> {
    struct Out;
    impl Drop for Out {
        fn drop(&mut self) {
            let last = MAKING.with_borrow_mut(|m| {
                m.pop();
                m.is_empty()
            });
            if last {
                MADE.take();
            }
        }
    }
    /// The most fields that read one another.
    const MOST: usize = 20;
    /// The most scripts that one field makes run. (Those that end in an error are tried again for each that reads them.)
    const RUNS: usize = 1000;
    if let Some(made) = MADE.with_borrow(|m| m.1.get(&f.path).cloned()) {
        return Ok(made);
    }
    let runs = MADE.with_borrow_mut(|m| {
        m.0 += 1;
        m.0
    });
    if runs > RUNS {
        return Err(EsError::illegal(format!(
            "the scripts of the fields that [{}] reads lead to one another in more than {RUNS} ways",
            f.path
        )));
    }
    MAKING.with_borrow_mut(|m| {
        if m.contains(&f.path) || m.len() >= MOST {
            let why = "Loop in field resolution detected";
            return Err(EsError::illegal(format!("{why}: {}->{}", m.join("->"), f.path)));
        }
        m.push(f.path.clone());
        Ok(())
    })?;
    let _out = Out;
    let typ = f.type_name();
    let (program, params) =
        crate::painless::parsed_for(def, crate::painless::context::emits(emits_as(typ).unwrap_or(typ)))?;
    let names = Names::of_program(&program, &[&params]);
    let record = Record::read(&names, source, mapping, analyzers, index, new);
    let given = crate::painless::execute::emitted(&program, record, &params, source, &f.path)?;
    let mut out = Vec::with_capacity(given.len());
    for v in given {
        out.push(match typ {
            // (it is kept in milliseconds)
            "date_nanos" => json!(v.as_i64().unwrap_or(0).div_euclid(1_000_000)),
            _ => v,
        });
    }
    // (the last of them takes what was made with it)
    if MAKING.with_borrow(|m| m.len() > 1) {
        MADE.with_borrow_mut(|m| m.1.insert(f.path.clone(), out.clone()));
    }
    Ok(out)
}

/// The values a script made for a reader: a document has none where the script failed as it was written. That there is no
/// memory for them, or no time, ends the request.
pub fn or_none(made: EsResult<Vec<J>>) -> Vec<J> {
    match made {
        Err(e) if matches!(e.status, 429 | 504) => crate::memgov::raise(e),
        made => made.unwrap_or_default(),
    }
}

/// The values of a field with a script as `fields` (or, `doc_values`, `docvalue_fields`) shows them.
pub fn shown(r: &Reader<'_>, f: &FieldDef, def: &J, src: &J, format: Option<&str>, doc_values: bool) -> Vec<J> {
    let vals = or_none(run(
        f,
        def,
        r.whole.unwrap_or(src),
        r.mapping,
        r.analyzers,
        r.index,
        doc_values,
    ));
    if !doc_values && matches!(f.ty, FType::Keyword { .. }) {
        return vals;
    }
    let format = match &f.ty {
        FType::Date { format: mapped } if !mapped.is_empty() => format.or(Some(mapped)),
        FType::Date { .. } => format.or(Some("strict_date_optional_time")),
        _ => format,
    };
    crate::present::of_raw(r, &plain(f), vals.iter().collect(), format, doc_values)
}

/// The refusal of a value for such a field in a document.
pub fn no_value(f: &FieldDef, v: &J) -> EsResult<()> {
    // (what was accepted once is not refused later)
    if crate::memgov::is_acknowledged() {
        return Ok(());
    }
    let first = match v {
        J::Array(a) => a.first(),
        v => Some(v),
    };
    let Some(v) = first else { return Ok(()) };
    let why = "Cannot index data directly into a field with a [script] parameter";
    Err(EsError::doc_field(&f.path, f.type_name(), v, EsError::illegal(why)))
}

impl Index {
    /// Gives a parsed document (`src`) the values of the fields with scripts.
    pub(crate) fn run_scripts(&self, src: &J, out: &mut ParsedDoc) -> EsResult<()> {
        if !self.has_scripts() {
            return Ok(());
        }
        let m = self.mapping();
        for f in m.scripted.iter().filter_map(|p| m.get(p)) {
            let Some(def) = of(f) else { continue };
            let made = run(f, def, src, &m, &self.analyzers, &self.name, true).and_then(|vals| {
                let vals: Vec<&J> = vals.iter().collect();
                self.index_defs(std::iter::once(&plain(f)), &vals, out)
            });
            match made {
                Ok(()) => {}
                Err(e) if e.status == 429 => return Err(e),
                Err(_)
                    if crate::memgov::is_acknowledged()
                        || f.extra.get("on_script_error").is_some_and(|x| x == "continue") =>
                {
                    out.ignored.insert(f.path.clone());
                }
                Err(e) => {
                    let mut failed = EsError::document_parsing(format!("Error executing script on field [{}]", f.path));
                    // (of a value the field does not take, that it is not in the document: only why)
                    let why = match e.doc_at {
                        Some(_) => e.extra.iter().find(|x| x.0 == "caused_by").map(|x| x.1.clone()),
                        None => None,
                    };
                    let why = why.unwrap_or_else(|| J::Object(e.cause()));
                    failed.extra.push(("caused_by".into(), why));
                    return Err(failed);
                }
            }
        }
        Ok(())
    }
}
