//! What a request may write into a mapping: a parameter that is not known, or known and not carried out, is an error.
//!
//! Only requests are checked. The mappings of indices and templates that exist are read as they are
//! ([`crate::mapping::Mapping::from_json`]), also those an earlier version took without a word.

use crate::error::{EsError, EsResult};
use serde_json::{Map, Value as J};

/// The parameters of the types of fields in Elasticsearch 9.5.7 (asked of it type by type), besides [`COMMON`].
pub(crate) const FIELDS: &[(&str, &str)] = &[
    ("text", "analyzer doc_values eager_global_ordinals fielddata fielddata_frequency_filter index index_options index_phrases index_prefixes norms position_increment_gap search_analyzer search_quote_analyzer similarity store term_vector"),
    ("match_only_text", "doc_values index"),
    ("keyword", "doc_values eager_global_ordinals ignore_above index index_options normalizer norms null_value on_script_error script similarity split_queries_on_whitespace store time_series_dimension"),
    ("wildcard", "ignore_above null_value"),
    ("constant_keyword", "value"),
    ("long double", "coerce doc_values ignore_malformed index null_value on_script_error script store time_series_dimension time_series_metric"),
    ("integer short byte float half_float", "coerce doc_values ignore_malformed index null_value store time_series_dimension time_series_metric"),
    ("scaled_float", "coerce doc_values ignore_malformed index null_value scaling_factor store time_series_metric"),
    ("unsigned_long", "doc_values ignore_malformed index null_value store time_series_dimension time_series_metric"),
    ("date date_nanos", "doc_values format ignore_malformed index locale null_value on_script_error script store"),
    ("boolean ip", "doc_values ignore_malformed index null_value on_script_error script store time_series_dimension"),
    ("binary", "doc_values store"),
    ("flattened", "depth_limit doc_values eager_global_ordinals ignore_above index index_options null_value properties similarity split_queries_on_whitespace time_series_dimensions"),
    ("join", "eager_global_ordinals relations"),
    ("geo_point", "doc_values ignore_malformed ignore_z_value index null_value on_script_error script store time_series_dimension time_series_metric"),
    ("geo_shape", "coerce distance_error_pct doc_values ignore_malformed ignore_z_value index on_script_error orientation points_only precision script store strategy tree tree_levels"),
    ("shape", "coerce doc_values ignore_malformed ignore_z_value index orientation"),
    ("point", "doc_values ignore_malformed ignore_z_value index null_value store"),
    ("completion", "analyzer contexts max_input_length preserve_position_increments preserve_separators search_analyzer"),
    ("search_as_you_type", "analyzer doc_values index index_options max_shingle_size norms search_analyzer search_quote_analyzer similarity store term_vector"),
    ("token_count", "analyzer doc_values enable_position_increments index null_value store"),
    ("rank_feature", "null_value positive_score_impact"),
    ("rank_features", "positive_score_impact"),
    ("sparse_vector", "index_options store"),
    ("semantic_text", "chunking_settings index_options inference_id model_settings search_inference_id"),
    ("dense_vector", "dims element_type index index_options similarity"),
    ("histogram", "coerce ignore_malformed time_series_metric"),
    ("integer_range long_range float_range double_range date_range ip_range", "coerce doc_values format index locale store"),
    ("version", ""),
    ("aggregate_metric_double", "default_metric ignore_malformed metrics time_series_metric"),
    ("counted_keyword", "index"),
];
pub(crate) const COMMON: &str = "type copy_to fields meta synthetic_source_keep";
/// Those of the types that are no fields of their own.
const OBJECTS: &[(&str, &str)] = &[
    (
        "object",
        "dynamic enabled include_in_all properties subobjects synthetic_source_keep",
    ),
    (
        "nested",
        "dynamic enabled include_in_all include_in_parent include_in_root properties subobjects synthetic_source_keep",
    ),
    (
        "passthrough",
        "dynamic enabled include_in_all priority properties synthetic_source_keep time_series_dimension",
    ),
    ("alias", "path"),
    ("percolator", ""),
];
const OLD_SHAPE: [&str; 5] = ["tree", "tree_levels", "precision", "strategy", "distance_error_pct"];

fn has(list: &str, name: &str) -> bool {
    list.split(' ').any(|x| x == name)
}

fn of_type(table: &[(&str, &'static str)], ty: &str) -> Option<&'static str> {
    table.iter().find(|(types, _)| has(types, ty)).map(|(_, known)| *known)
}

/// `Failed to parse mapping: WHY`, with its cause, as Elasticsearch answers.
pub(crate) fn failed(cause: EsError) -> EsError {
    let why = format!("Failed to parse mapping: {}", cause.reason);
    // (an exception of Elasticsearch itself is the root, one of Java is not)
    if cause.typ == "parse_exception" || cause.reason.ends_with("must not have a [null] value") {
        return EsError::because(400, "mapper_parsing_exception", why, cause);
    }
    let mut e = EsError::mapper_parsing(why);
    e.extra.push(("caused_by".into(), J::Object(cause.cause())));
    if cause.typ == "mapper_parsing_exception" {
        e.inner = Some(Box::new(cause));
    }
    e
}

fn parsing(why: String) -> EsError {
    failed(EsError::mapper_parsing(why))
}

fn illegal(why: String) -> EsError {
    failed(EsError::illegal(why))
}

/// A value as Java prints it.
pub(crate) fn java(v: &J) -> String {
    match v {
        J::String(s) => s.clone(),
        J::Array(a) => format!("[{}]", a.iter().map(java).collect::<Vec<_>>().join(", ")),
        J::Object(o) => {
            let all: Vec<_> = o.iter().map(|(k, v)| format!("{k}={}", java(v))).collect();
            format!("{{{}}}", all.join(", "))
        }
        v => v.to_string(),
    }
}

fn flag(v: &J) -> EsResult<bool> {
    flag_value(v).map_err(failed)
}

/// Without the words an error of a mapping begins with.
pub(crate) fn flag_value(v: &J) -> EsResult<bool> {
    match v {
        J::Bool(b) => Ok(*b),
        J::String(s) if s == "true" || s == "false" => Ok(s == "true"),
        v => Err(EsError::illegal(format!(
            "Failed to parse value [{}] as only [true] or [false] are allowed.",
            java(v)
        ))),
    }
}

/// What is not supported here is said as it is, like everywhere else.
fn failed_or_unsupported(e: EsError) -> EsError {
    match e.reason.starts_with("not supported by this server") {
        true => e,
        false => failed(e),
    }
}

/// Refuses a mapping of a request with something in it that is none of a mapping, or that is not done.
pub(crate) fn check(m: &J) -> EsResult<()> {
    let Some(o) = m.as_object() else { return Ok(()) };
    let mut unknown = Vec::new();
    for (k, v) in o {
        match k.as_str() {
            "properties" => {
                if !v.is_object() && v.as_array().is_none_or(|a| !a.is_empty()) {
                    return Err(parsing("properties must be a map type".into()));
                }
            }
            "dynamic_templates" => {
                let Some(all) = v.as_array() else {
                    return Err(parsing(
                        "Dynamic template syntax error. An array of named objects is expected.".into(),
                    ));
                };
                for one in all {
                    crate::util::paced(1);
                    let Some(one) = one.as_object() else {
                        return Err(parsing(
                            "Dynamic template syntax error. An array of named objects is expected.".into(),
                        ));
                    };
                    match one.iter().next().filter(|_| one.len() == 1) {
                        Some((name, t)) => dynamic_template(name, t)?,
                        None => return Err(parsing("A dynamic template must be defined with a name".into())),
                    }
                }
            }
            "runtime" => {
                if v.as_object().is_none_or(|r| !r.is_empty()) {
                    return Err(EsError::unsupported(
                        "[runtime] fields of a mapping (they can be defined in a search, as [runtime_mappings])",
                    ));
                }
            }
            "_source" | "_routing" | "_field_names" | "_data_stream_timestamp" => metadata(k, v)?,
            "enabled" => {
                let on = match v {
                    J::String(s) if s != "true" && s != "false" => None,
                    v => flag(v).ok(),
                };
                match on {
                    Some(true) => {}
                    Some(false) => {
                        return Err(EsError::unsupported(
                            "[enabled: false] for a whole mapping ([dynamic: false] leaves unknown fields out of the index)",
                        ))
                    }
                    None => return Err(illegal("Could not convert [enabled.enabled] to boolean".into())),
                }
            }
            "subobjects" => match v {
                J::Null | J::Bool(true) => {}
                J::String(s) if s == "true" => {}
                J::Bool(false) => return Err(EsError::unsupported("[subobjects: false] for a whole mapping")),
                J::String(s) if s == "false" => {
                    return Err(EsError::unsupported("[subobjects: false] for a whole mapping"))
                }
                v => return Err(parsing(format!("unknown subobjects value: {}", java(v)))),
            },
            "dynamic" | "date_detection" | "numeric_detection" | "dynamic_date_formats" | "_meta" => {}
            _ => unknown.push(format!("[{k} : {}]", java(v))),
        }
    }
    if !unknown.is_empty() {
        return Err(parsing(format!(
            "Root mapping definition has unsupported parameters:  {}",
            unknown.join(" ")
        )));
    }
    fields(o.get("properties"), "", None)
}

/// The fields of a mapping that are not columns of the documents.
fn metadata(name: &str, v: &J) -> EsResult<()> {
    let Some(o) = v.as_object() else {
        return Err(illegal(format!("[{name}] config must be an object")));
    };
    for (k, v) in o {
        match (name, k.as_str()) {
            ("_source", "enabled") => {
                flag(v)?;
                if o.contains_key("mode") {
                    return Err(parsing("Cannot set both [mode] and [enabled] parameters".into()));
                }
            }
            ("_source", "includes" | "excludes") => {
                if !v.is_array() {
                    return Err(illegal(format!("[{name}.{k}] must be a list of names, got [{}]", java(v))));
                }
            }
            ("_source", "mode") => {
                let known = ["disabled", "stored", "synthetic"];
                if !v.as_str().is_some_and(|m| known.contains(&m.to_lowercase().as_str())) {
                    return Err(illegal(format!("unknown value [{}] of [_source.mode]", java(v))));
                }
            }
            ("_routing", "required") => {
                flag(v)?;
            }
            ("_field_names", "enabled") => {
                return Err(parsing(
                    "The `enabled` setting for the `_field_names` field has been deprecated and removed. Please remove it from your mappings and templates.".into(),
                ))
            }
            ("_data_stream_timestamp", "enabled") => {
                flag(v)?;
            }
            _ => return Err(parsing(format!("unknown parameter [{k}] on metadata field [{name}]"))),
        }
    }
    Ok(())
}

/// `within`: the path of the object they are of, with its dot.
/// `multi`: the field they are the multi-fields of.
fn fields(all: Option<&J>, within: &str, multi: Option<&str>) -> EsResult<()> {
    let Some(all) = all.and_then(J::as_object) else {
        return Ok(());
    };
    for (name, f) in all {
        match multi {
            None => {
                // (more than there may be are not looked at one by one)
                crate::mapping::check_levels(name, crate::mapping::MAX_LEVELS)?;
                crate::fieldnames::check_mapped(name, within, all)?
            }
            Some(of) if name.contains('.') => {
                return Err(parsing(format!(
                    "Field name [{name}] which is a multi field of [{of}] cannot contain '.'"
                )))
            }
            Some(_) => {}
        }
        let Some(o) = f.as_object() else { continue };
        let path = format!("{within}{name}");
        parameters(name, &path, o)?;
        fields(o.get("properties"), &format!("{path}."), None)?;
        for (sub, s) in o.get("fields").and_then(J::as_object).into_iter().flatten() {
            let Some(s) = s.as_object() else { continue };
            if !s.contains_key("type") {
                return Err(EsError::mapper_parsing(format!(
                    "no type specified for property [{sub}]"
                )));
            }
            if s.get("type").is_some_and(|t| t == crate::aggmetric::TYPE) {
                return Err(failed(EsError::mapper_parsing(format!(
                    "Field [{sub}] of type [{}] can't be used in multifields",
                    crate::aggmetric::TYPE
                ))));
            }
            if s.contains_key("fields") {
                return Err(illegal(format!(
                    "Encountered a multi-field [{sub}] which itself contains a multi-field. Defining chained multi-fields is not supported."
                )));
            }
            if s.contains_key("copy_to") {
                return Err(EsError::illegal(format!(
                    "[copy_to] may not be used to copy from a multi-field: [{path}.{sub}]"
                )));
            }
        }
        fields(o.get("fields"), &format!("{path}."), Some(name))?;
    }
    Ok(())
}

fn parameters(name: &str, path: &str, o: &Map<String, J>) -> EsResult<()> {
    let ty = match o.get("type") {
        Some(J::String(t)) => t.as_str(),
        Some(_) => return Ok(()), // (refused by the mapping)
        None => "object",
    };
    if let Some(known) = of_type(OBJECTS, ty) {
        let bad: Vec<_> = o
            .iter()
            .filter(|(k, _)| *k != "type" && !has(known, k))
            .map(|(k, v)| format!("[{k} : {}]", java(v)))
            .collect();
        for k in ["include_in_parent", "include_in_root", "enabled"] {
            match o.get(k) {
                Some(J::Null) if k != "enabled" => {
                    return Err(parsing(format!(
                        "Mapping definition for [{name}] has unsupported parameters:  [{k} : null]"
                    )))
                }
                Some(v) => flag_value(v).map(|_| ()).map_err(failed)?,
                None => {}
            }
        }
        return match bad.is_empty() {
            true => Ok(()),
            false => Err(parsing(format!(
                "Mapping definition for [{name}] has unsupported parameters:  {}",
                bad.join(" ")
            ))),
        };
    }
    // (a type that is not known is refused by the mapping)
    let Some(known) = of_type(FIELDS, ty) else {
        return Ok(());
    };
    for k in o.keys() {
        if k == "boost" {
            return Err(parsing(format!("Unknown parameter [boost] on mapper [{name}]")));
        }
        if matches!(k.as_str(), "script" | "on_script_error")
            && matches!(ty, "integer" | "short" | "byte" | "float" | "half_float")
        {
            return Err(illegal(format!("Unknown parameter [{k}] for mapper [{name}]")));
        }
        if !has(COMMON, k) && !has(known, k) {
            return Err(parsing(format!(
                "unknown parameter [{k}] on mapper [{name}] of type [{ty}]"
            )));
        }
        if ty == "geo_shape" && (OLD_SHAPE.contains(&k.as_str()) || k == "points_only") {
            return Err(illegal(format!(
                "using deprecated parameters [{k}] in mapper [{name}] of type [geo_shape] is no longer allowed"
            )));
        }
        if ty == "flattened" && matches!(k.as_str(), "copy_to" | "fields") {
            return Err(illegal(format!("flattened field [{path}] does not support [{k}]")));
        }
        // (a feature may have the name of such a field, which Elasticsearch leaves empty)
        if k == "fields" && ty == "rank_features" || k == "copy_to" && ty == "binary" {
            return Err(EsError::mapper_parsing(format!(
                "not supported by this server: [{k}] of the {ty} field [{path}]"
            )));
        }
    }
    if o.contains_key("script") || o.contains_key("on_script_error") {
        crate::fieldscript::check(name, ty, o).map_err(failed_or_unsupported)?;
    }
    crate::mapvalues::check(name, path, ty, o).map_err(failed_or_unsupported)
}

/// A template that can match gives a field its parameters: they have to be known, too.
fn dynamic_template(name: &str, t: &J) -> EsResult<()> {
    const KINDS: [&str; 7] = ["object", "string", "long", "double", "boolean", "date", "binary"];
    for key in ["match_mapping_type", "unmatch_mapping_type"] {
        let given = t
            .get(key)
            .map(|v| v.as_array().map_or(std::slice::from_ref(v), |l| &l[..]));
        let given = given.into_iter().flatten().filter_map(J::as_str);
        if let Some(k) = given.into_iter().find(|k| *k != "*" && !KINDS.contains(k)) {
            return Err(illegal(format!(
                "No field type matched on [{k}], possible values are [{}]",
                KINDS.join(", ")
            )));
        }
    }
    let m = match t.get("mapping") {
        Some(J::Object(m)) => m,
        // (what else is missing is refused by the mapping)
        None => return Ok(()),
        Some(_) => {
            return Err(parsing(format!(
                "dynamic template [{name}]: [mapping] must be an object"
            )))
        }
    };
    // (a field that a value makes has a value, which a field with a script refuses: no document would be taken)
    if m.contains_key("script") {
        return Err(EsError::unsupported(format!(
            "[script] in the dynamic template [{name}]"
        )));
    }
    let matches = ["match", "path_match", "match_mapping_type"];
    if !matches.iter().any(|k| t.get(k).is_some()) {
        return Ok(());
    }
    let refused = match m.get("type").and_then(J::as_str).filter(|t| !t.contains('{')) {
        Some(crate::semantic::TYPE) => Some(EsError::illegal(format!(
            "[{}] fields are not allowed in dynamic templates",
            crate::semantic::TYPE
        ))),
        Some(ty) if of_type(FIELDS, ty).is_some() || of_type(OBJECTS, ty).is_some() => parameters(name, name, m).err(),
        // (the type is that of the value: what some type knows may stand here)
        None => {
            let known = |k: &str| {
                has(COMMON, k) || FIELDS.iter().chain(OBJECTS).any(|(_, known)| has(known, k)) && k != "script"
            };
            m.keys()
                .find(|k| !known(k))
                .map(|k| parsing(format!("unknown parameter [{k}] on mapper [{name}]")))
        }
        Some(ty) => Some(parsing(format!("No mapper found for type [{ty}]"))),
    };
    // (a definition that does not depend on the field it is for is tried: the fields within it have to be right too)
    let refused = refused.or_else(|| {
        // (without a type it is that of the value)
        if !m.contains_key("type") || !fixed(&t["mapping"]) {
            return None;
        }
        let mut all = serde_json::json!({ "properties": { "x": m } });
        let tried = fields(all.get("properties"), "", None).and_then(|()| {
            no_aliases(&mut all);
            crate::mapping::Mapping::from_json(&all).map(|_| ())
        });
        tried.err()
    });
    refused.map_or(Ok(()), |cause| Err(invalid_template(name, t, cause)))
}

/// Takes the aliases out of a definition that is tried alone: the fields they are for are not in it.
fn no_aliases(of: &mut J) {
    if let Some(J::Object(all)) = of.get_mut("properties") {
        all.retain(|_, f| f["type"] != "alias" || f.get("path").is_none_or(J::is_null));
        all.iter_mut().for_each(|(_, f)| no_aliases(f));
    }
}

/// Whether a definition has no place for the name or the type of the field.
fn fixed(v: &J) -> bool {
    match v {
        J::String(s) => !s.contains('{'),
        J::Array(l) => l.iter().all(fixed),
        J::Object(o) => o.iter().all(|(k, v)| !k.contains('{') && fixed(v)),
        _ => true,
    }
}

/// The error of a dynamic template that could make no field.
pub(crate) fn invalid_template(name: &str, t: &J, cause: EsError) -> EsError {
    let mut e = EsError::mapper_parsing(format!(
        "Failed to parse mapping: dynamic template [{name}] has invalid content [{t}]"
    ));
    e.extra.push(("caused_by".into(), J::Object(cause.cause())));
    e
}

/// Settings of an index that would be taken and not carried out, or that are wrong though nothing uses them yet.
pub(crate) fn settings(raw: &J) -> EsResult<()> {
    let mut flat = Default::default();
    crate::mapping::flatten_settings("", raw, &mut flat);
    for (k, v) in &flat {
        let is = |x: &str| v.as_str().is_some_and(|v| v.eq_ignore_ascii_case(x));
        match k.strip_prefix("index.").unwrap_or(k) {
            "mode" if is("logsdb") => return Err(EsError::unsupported("[index.mode: logsdb]")),
            _ => {}
        }
    }
    flat.get("index.analysis")
        .map_or(Ok(()), crate::analysis::check_definitions)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn why(m: J) -> Option<String> {
        check(&m).err().map(|e| e.reason)
    }

    #[test]
    fn what_is_not_carried_out_is_refused() {
        for m in [
            json!({"enabled": false}),
            json!({"subobjects": false}),
            json!({"properties": {"o": {"properties": {"a": {"type": "geo_shape", "script": "emit('x')"}}}}}),
        ] {
            let e = check(&m).expect_err(&m.to_string());
            assert!(
                e.status == 400 && e.reason.starts_with("not supported by this server"),
                "{m}: {}",
                e.reason
            );
        }
        for s in [json!({"index": {"mode": "logsdb"}}), json!({"mode": "LOGSDB"})] {
            assert!(settings(&s).is_err(), "{s}");
        }
        settings(&json!({"index": {"mode": "standard", "mapping.source.mode": "synthetic"}})).unwrap();
    }

    #[test]
    fn defaults_are_taken() {
        for m in [
            json!({"_source": {"includes": [], "excludes": [], "mode": "synthetic"}}),
            json!({"_source": {"enabled": false}}),
            json!({"_source": {"enabled": "false"}}),
            json!({"_source": {"includes": ["a"]}}),
            json!({"_source": {"excludes": ["secret"]}}),
            json!({"_routing": {"required": true}}),
            json!({"_source": {}, "_routing": {"required": false}, "_field_names": {}, "enabled": "true", "subobjects": true}),
            json!({"_data_stream_timestamp": {"enabled": true}}),
            json!({"properties": {"o": {"subobjects": false, "properties": {}}, "x": {"type": "of a later version", "y": 1}}}),
            json!({"dynamic_templates": [{"t": {"match": "*", "mapping": {"type": "{dynamic_type}", "index": false, "norms": false}}}]}),
            // (one without a condition is kept as it is)
            json!({"dynamic_templates": [{"t": {"mapping": {"nonsense": 1}}}]}),
        ] {
            assert_eq!(why(m.clone()), None, "{m}");
        }
    }

    #[test]
    fn what_nobody_knows_is_refused() {
        for (m, reason) in [
            (json!({"_source": {"nonsense": 1}}), "unknown parameter [nonsense] on metadata field [_source]"),
            (json!({"_routing": 5}), "[_routing] config must be an object"),
            (
                json!({"_source": {"enabled": "maybe"}}),
                "Failed to parse value [maybe] as only [true] or [false] are allowed.",
            ),
            (
                json!({"_size": {"enabled": true}}),
                "Root mapping definition has unsupported parameters:  [_size : {enabled=true}]",
            ),
            (
                json!({"properties": {"t": {"type": "text", "fields": {"k": {"type": "keyword", "nonsense": 1}}}}}),
                "unknown parameter [nonsense] on mapper [k] of type [keyword]",
            ),
            (
                json!({"properties": {"o": {"properties": {"a": {"type": "long", "analyzer": "standard"}}}}}),
                "unknown parameter [analyzer] on mapper [a] of type [long]",
            ),
            (
                json!({"properties": {"o": {"nonsense": "v", "properties": {}}}}),
                "Mapping definition for [o] has unsupported parameters:  [nonsense : v]",
            ),
            (
                json!({"properties": {"t": {"type": "text", "fields": {"k": {"type": "keyword", "fields": {}}}}}}),
                "Encountered a multi-field [k] which itself contains a multi-field. Defining chained multi-fields is not supported.",
            ),
        ] {
            assert_eq!(why(m), Some(format!("Failed to parse mapping: {reason}")));
        }
        let t =
            json!({"dynamic_templates": [{"t": {"match": "x", "mapping": {"type": "long", "analyzer": "standard"}}}]});
        assert!(why(t).unwrap().contains("dynamic template [t] has invalid content"));
    }

    /// Every type a mapping can have is one whose parameters are known here.
    #[test]
    fn every_type_is_in_the_table() {
        let all = crate::mapping::Mapping::type_names();
        assert!(all.len() > 30 && all.contains(&"rank_feature"), "{all:?}");
        for ty in all {
            let known = of_type(FIELDS, ty).is_some() || of_type(OBJECTS, ty).is_some();
            assert!(known, "{ty}");
        }
    }
}
