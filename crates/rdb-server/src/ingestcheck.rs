//! What a processor of an ingest pipeline may have in its definition: a word that is not known, or a value of another
//! type, is refused when the pipeline is stored, not passed over with each document.
use crate::error::{EsError, EsResult};
use serde_json::Value as J;

/// Words every processor knows.
const COMMON: [&str; 5] = ["tag", "description", "if", "ignore_failure", "on_failure"];

/// The words of a processor; `None` when there is no such processor.
pub fn options(kind: &str) -> Option<&'static [&'static str]> {
    Some(match kind {
        "set" => &[
            "field",
            "value",
            "copy_from",
            "override",
            "ignore_empty_value",
            "media_type",
        ],
        "append" => &[
            "field",
            "value",
            "copy_from",
            "allow_duplicates",
            "ignore_empty_values",
            "media_type",
        ],
        "remove" => &["field", "keep", "ignore_missing"],
        "rename" => &["field", "target_field", "ignore_missing", "override"],
        "convert" => &["field", "type", "target_field", "ignore_missing"],
        "lowercase" | "uppercase" | "trim" | "urldecode" | "html_strip" | "bytes" => {
            &["field", "target_field", "ignore_missing"]
        }
        "gsub" => &["field", "pattern", "replacement", "target_field", "ignore_missing"],
        "split" => &[
            "field",
            "separator",
            "target_field",
            "ignore_missing",
            "preserve_trailing",
        ],
        "join" => &["field", "separator", "target_field"],
        "date" => &[
            "field",
            "formats",
            "target_field",
            "timezone",
            "locale",
            "output_format",
        ],
        "script" => &["source", "inline", "id", "params", "lang", "options"],
        "drop" | "terminate" => &[],
        "fail" => &["message"],
        "pipeline" => &["name", "ignore_missing_pipeline"],
        "foreach" => &["field", "processor", "ignore_missing"],
        "json" => &[
            "field",
            "target_field",
            "add_to_root",
            "add_to_root_conflict_strategy",
            "allow_duplicate_keys",
            "strict_json_parsing",
        ],
        "kv" => &[
            "field",
            "target_field",
            "field_split",
            "value_split",
            "include_keys",
            "exclude_keys",
            "ignore_missing",
            "trim_key",
            "trim_value",
            "strip_brackets",
            "prefix",
        ],
        "dissect" => &["field", "pattern", "append_separator", "ignore_missing"],
        "csv" => &[
            "field",
            "target_fields",
            "separator",
            "quote",
            "ignore_missing",
            "empty_value",
            "trim",
        ],
        "dot_expander" => &["field", "path", "override"],
        "sort" => &["field", "order", "target_field"],
        "grok" => &[
            "field",
            "patterns",
            "pattern_definitions",
            "trace_match",
            "ignore_missing",
            "ecs_compatibility",
        ],
        "redact" => &[
            "field",
            "patterns",
            "pattern_definitions",
            "prefix",
            "suffix",
            "ignore_missing",
            "skip_if_unlicensed",
            "trace_redact",
        ],
        "uri_parts" => &[
            "field",
            "target_field",
            "keep_original",
            "remove_if_successful",
            "ignore_missing",
        ],
        "fingerprint" => &["fields", "target_field", "salt", "method", "ignore_missing"],
        "registered_domain" => &["field", "target_field", "ignore_missing"],
        "date_index_name" => &[
            "field",
            "date_rounding",
            "index_name_prefix",
            "index_name_format",
            "timezone",
            "locale",
            "date_formats",
        ],
        "network_direction" => &[
            "source_ip",
            "destination_ip",
            "target_field",
            "internal_networks",
            "internal_networks_field",
            "ignore_missing",
        ],
        "community_id" => &[
            "source_ip",
            "source_port",
            "destination_ip",
            "destination_port",
            "iana_number",
            "icmp_type",
            "icmp_code",
            "transport",
            "target_field",
            "seed",
            "ignore_missing",
        ],
        "reroute" => &["destination", "type", "dataset", "namespace"],
        "enrich" => &[
            "policy_name",
            "field",
            "target_field",
            "ignore_missing",
            "override",
            "max_matches",
            "shape_relation",
            "orientation",
        ],
        "geoip" | "ip_location" => &[
            "field",
            "target_field",
            "database_file",
            "properties",
            "ignore_missing",
            "first_only",
            "download_database_on_pipeline_creation",
        ],
        "attachment" => &[
            "field",
            "target_field",
            "indexed_chars",
            "indexed_chars_field",
            "properties",
            "ignore_missing",
            "remove_binary",
            "resource_name",
        ],
        "user_agent" => &[
            "field",
            "target_field",
            "regex_file",
            "properties",
            "extract_device_type",
            "ignore_missing",
        ],
        _ => return None,
    })
}

const FLAGS: [&str; 22] = [
    "remove_binary",
    "skip_if_unlicensed",
    "trace_redact",
    "ignore_missing",
    "ignore_failure",
    "override",
    "ignore_empty_value",
    "ignore_empty_values",
    "allow_duplicates",
    "preserve_trailing",
    "ignore_missing_pipeline",
    "add_to_root",
    "allow_duplicate_keys",
    "strict_json_parsing",
    "strip_brackets",
    "trim",
    "trace_match",
    "keep_original",
    "remove_if_successful",
    "extract_device_type",
    "first_only",
    "download_database_on_pipeline_creation",
];

const LISTS: [&str; 7] = [
    "formats",
    "include_keys",
    "exclude_keys",
    "target_fields",
    "patterns",
    "date_formats",
    "properties",
];

/// Values that are texts wherever they stand (a number is taken for none of them).
const TEXTS: [&str; 46] = [
    "destination",
    "source_port",
    "destination_port",
    "iana_number",
    "icmp_type",
    "icmp_code",
    "internal_networks_field",
    "indexed_chars_field",
    "resource_name",
    "suffix",
    "field",
    "target_field",
    "copy_from",
    "media_type",
    "tag",
    "description",
    "type",
    "pattern",
    "replacement",
    "separator",
    "timezone",
    "locale",
    "output_format",
    "message",
    "name",
    "add_to_root_conflict_strategy",
    "field_split",
    "value_split",
    "trim_key",
    "trim_value",
    "prefix",
    "append_separator",
    "quote",
    "path",
    "order",
    "ecs_compatibility",
    "salt",
    "method",
    "date_rounding",
    "index_name_prefix",
    "index_name_format",
    "source_ip",
    "destination_ip",
    "transport",
    "regex_file",
    "database_file",
];

/// The media types of a template, and how each puts a value into the text.
pub fn escape_of(media_type: Option<&str>) -> Option<crate::mustache::Escape> {
    use crate::mustache::Escape;
    Some(match media_type.unwrap_or("application/json") {
        "application/json" | "application/json; charset=UTF-8" => Escape::Json,
        "text/plain" => Escape::Plain,
        "application/x-www-form-urlencoded" => Escape::Url,
        _ => return None,
    })
}

/// Whether a date format has words in it, which are of a language.
pub fn has_words(format: &str) -> bool {
    let mut quoted = false;
    // (a name is written in small letters and digits with `_` between them; a pattern may have a `_` of its own)
    let of_name = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_';
    let named =
        format.contains('_') && format.contains(|c: char| c.is_ascii_lowercase()) && format.chars().all(of_name)
            || matches!(format, "ISO8601" | "UNIX" | "UNIX_MS" | "TAI64N" | "date" | "year");
    let word = |f: &str| f.contains("MMM") || f.contains("LLL");
    !named
        && (word(format)
            || format.chars().any(|c| {
                quoted ^= c == '\'';
                !quoted && matches!(c, 'E' | 'a')
            }))
}

/// Whether the names of months and days are English in this locale.
pub fn english(locale: &str) -> bool {
    let l = locale.to_ascii_lowercase();
    let l = l.split(['-', '_']).next().unwrap_or("");
    matches!(l, "" | "en" | "eng" | "english" | "root")
}

/// Whether an error is about a property that is read before those of the processor.
pub fn is_common(e: &EsError) -> bool {
    let first = ["tag", "description", "ignore_failure"];
    let of = |(k, v): &(String, J)| k == "property_name" && v.as_str().is_some_and(|p| first.contains(&p));
    e.extra.iter().any(of)
}

fn wrong(property: &str, why: impl std::fmt::Display) -> EsError {
    let mut e = EsError::new(400, "parse_exception", format!("[{property}] {why}"));
    e.extra.push(("property_name".into(), J::String(property.into())));
    e
}

fn not_known(kind: &str, words: &[&str]) -> EsError {
    let why = format!(
        "processor [{kind}] doesn't support one or more provided configuration parameters [{}]",
        words.join(", ")
    );
    EsError::new(400, "parse_exception", why)
}

/// The error about the words a processor does not know; `also`: those it does not know in this case.
pub fn unknown(kind: &str, cfg: &J, also: impl Fn(&str) -> bool) -> Option<EsError> {
    let known = options(kind).unwrap_or_default();
    let words = cfg.as_object()?.keys().map(String::as_str);
    let not = |k: &&str| !COMMON.contains(k) && (!known.contains(k) || also(k));
    let list: Vec<&str> = words.filter(not).collect();
    (!list.is_empty()).then(|| not_known(kind, &list))
}

/// Checks the words and the values of one processor. What it needs at least is checked elsewhere, before.
pub fn check(kind: &str, cfg: &J) -> EsResult<()> {
    let Some(o) = cfg.as_object() else { return Ok(()) };
    let Some(known) = options(kind) else { return Ok(()) };
    let text = |k: &str| o.get(k).and_then(|v| v.as_str());
    for (k, v) in o {
        let k = k.as_str();
        if v.is_null() || !(COMMON.contains(&k) || known.contains(&k)) {
            continue;
        }
        let expected = match k {
            // (a list of fields, or one)
            "field" if kind == "remove" => "",
            // (a list of values, or one)
            "type" | "dataset" | "namespace" if kind == "reroute" => match v.is_string() || v.is_array() {
                true => "",
                false => "a list",
            },
            "internal_networks" if !v.is_array() => "a list",
            "fields" if kind == "fingerprint" && !v.is_array() => "a list",
            _ if FLAGS.contains(&k) && !v.is_boolean() => "a boolean",
            _ if LISTS.contains(&k) && !v.is_array() => "a list",
            _ if TEXTS.contains(&k) && !v.is_string() => "a string",
            _ => "",
        };
        if !expected.is_empty() {
            let is = crate::ingest::type_name(v);
            return Err(wrong(k, format!("property isn't {expected}, but of type [{is}]")));
        }
        if LISTS.contains(&k) && k != "patterns" && v.as_array().is_some_and(|a| a.iter().any(|x| !x.is_string())) {
            return Err(wrong(k, "property is a list of strings"));
        }
        if k == "on_failure" && v.as_array().is_some_and(|a| a.is_empty()) {
            return Err(wrong(k, "processors list cannot be empty"));
        }
    }
    let both = |a: &str, b: &str| o.get(a).is_some_and(|v| !v.is_null()) && o.get(b).is_some_and(|v| !v.is_null());
    let regex = |k: &str| match text(k).map(crate::ingest::cached_java) {
        Some(Err(e)) => Err(wrong(k, format!("Invalid regex pattern. {e}"))),
        _ => Ok(()),
    };
    match kind {
        "set" | "append" => {
            if both("value", "copy_from") {
                return Err(wrong(
                    "copy_from",
                    "cannot set both `copy_from` and `value` in the same processor",
                ));
            }
            if !["value", "copy_from"]
                .iter()
                .any(|k| o.get(*k).is_some_and(|v| !v.is_null()))
            {
                return Err(wrong("value", "required property is missing"));
            }
            let media = text("media_type");
            if escape_of(media).is_none() {
                let media = media.unwrap_or("");
                return Err(wrong(
                    "media_type",
                    format!("property does not contain a supported media type [{media}]"),
                ));
            }
        }
        "remove" => {
            if both("field", "keep") {
                return Err(wrong("keep", "and [field] cannot both be used in the same processor"));
            }
            if !o.contains_key("field") && !o.contains_key("keep") {
                return Err(wrong("keep", "or [field] must be specified"));
            }
            if ["field", "keep"].iter().all(|k| o.get(*k).is_none_or(|v| v.is_null())) {
                return Err(wrong("field", "required property is missing"));
            }
        }
        "convert" => {
            let t = text("type").unwrap_or("");
            if !matches!(
                t,
                "integer" | "long" | "float" | "double" | "boolean" | "string" | "auto" | "ip"
            ) {
                return Err(wrong(
                    "type",
                    format!("type [{t}] not supported, cannot convert field."),
                ));
            }
        }
        "attachment" => {
            for p in o.get("properties").and_then(|p| p.as_array()).into_iter().flatten() {
                crate::attachment::property(p.as_str().unwrap_or("")).map_err(|e| wrong("properties", e))?;
            }
            if let Some(n) = o.get("indexed_chars").filter(|n| !n.is_null()) {
                if crate::ingest::int_of(n).is_none() {
                    let is = crate::ingest::text(n);
                    return Err(wrong(
                        "indexed_chars",
                        format!("property cannot be converted to an int [{is}]"),
                    ));
                }
            }
        }
        "gsub" => regex("pattern")?,
        "split" => regex("separator")?,
        "kv" => {
            regex("field_split")?;
            regex("value_split")?;
            for k in ["trim_key", "trim_value"] {
                if let Some(Err(e)) = text(k).filter(|t| !t.is_empty()).map(crate::ingest::trimmer) {
                    return Err(wrong(k, e));
                }
            }
        }
        "sort" => {
            if let Some(d) = text("order").filter(|d| !matches!(*d, "asc" | "desc")) {
                return Err(wrong(
                    "order",
                    format!("Sort direction [{d}] not recognized. Valid values are: [asc, desc]"),
                ));
            }
        }
        "csv" => {
            let one = |k: &str| text(k).is_none_or(|t| t.chars().count() == 1);
            if !one("quote") {
                return Err(wrong("quote", "quote has to be single character like \" or '"));
            }
            if !one("separator") {
                return Err(wrong("separator", "separator has to be single character like , or ;"));
            }
            if o.get("target_fields")
                .and_then(|v| v.as_array())
                .is_some_and(|a| a.is_empty())
            {
                return Err(wrong("target_fields", "target fields list can't be empty"));
            }
        }
        "json" => {
            let root = o.get("add_to_root").and_then(|v| v.as_bool()) == Some(true);
            if root && both("add_to_root", "target_field") {
                return Err(wrong(
                    "target_field",
                    "Cannot set a target field while also setting `add_to_root` to true",
                ));
            }
            if let Some(s) = text("add_to_root_conflict_strategy") {
                if !root {
                    return Err(wrong(
                        "add_to_root_conflict_strategy",
                        "Cannot set `add_to_root_conflict_strategy` if `add_to_root` is false",
                    ));
                }
                if !matches!(s, "replace" | "merge") {
                    return Err(wrong(
                        "add_to_root_conflict_strategy",
                        format!("conflict strategy [{s}] not supported, cannot convert field."),
                    ));
                }
            }
        }
        "dot_expander" => {
            let f = text("field").unwrap_or("");
            if !f.contains('.') && f != "*" {
                return Err(wrong("field", "field does not contain a dot and is not a wildcard"));
            }
            if f.starts_with('.') || f.ends_with('.') {
                return Err(wrong("field", "Field can't start or end with a dot"));
            }
            if f.contains("..") {
                return Err(wrong("field", "No space between dots"));
            }
        }
        "dissect" => {
            if let Err(e) = crate::dissect::Dissect::parse(text("pattern").unwrap_or("")) {
                return Err(wrong("pattern", e));
            }
        }
        "grok" => {
            if let Some(m) = text("ecs_compatibility").filter(|m| !matches!(*m, "disabled" | "v1")) {
                return Err(wrong("ecs_compatibility", format!("unsupported mode '{m}'")));
            }
            crate::grok::Grok::list(cfg)?;
        }
        "date" | "date_index_name" => {
            let zone = text("timezone").filter(|z| !(kind == "date" && z.contains("{{")));
            if let Some(z) = zone.filter(|z| kind == "date_index_name" && crate::tz::Zone::parse(z).is_none()) {
                return Err(wrong("timezone", format!("unknown time-zone ID: {z}")));
            }
            // (the index is found before the document is looked at)
            if let Some(l) = text("locale").filter(|l| kind == "date_index_name" && l.contains("{{")) {
                return Err(wrong("locale", format!("Invalid language tag specified: {l}")));
            }
            let formats = ["formats", "date_formats"].iter().filter_map(|k| o.get(*k)?.as_array());
            let formats = formats.flatten().filter_map(|f| f.as_str());
            let written = ["output_format", "index_name_format"].iter().filter_map(|k| text(k));
            if let Some(l) = text("locale").filter(|l| !l.contains("{{") && !english(l)) {
                if formats.chain(written).any(has_words) {
                    return Err(wrong(
                        "locale",
                        format!("names of months and days are not supported in the locale [{l}], only in English"),
                    ));
                }
            }
        }
        "geoip" | "ip_location" => {
            crate::iploc::lookup(kind, cfg)?;
        }
        "redact" => {
            crate::grok::Grok::list(cfg)?;
        }
        "user_agent" => {
            crate::uagent::parser(text("regex_file")).map_err(|mut e| {
                e.extra.push(("property_name".into(), "regex_file".into()));
                e
            })?;
            crate::uagent::properties(cfg).map_err(|e| wrong("properties", e))?;
        }
        _ => {}
    }
    // the texts that are templates
    let mut templates: Vec<&J> = Vec::new();
    let of: &[&str] = match kind {
        "set" | "append" => &["field", "value"],
        "remove" => &["field", "keep"],
        "rename" | "enrich" | "kv" => &["field", "target_field"],
        "network_direction" => &["internal_networks"],
        "fail" => &["message"],
        "pipeline" => &["name"],
        "date" => &["timezone", "locale"],
        "date_index_name" => &["index_name_prefix", "index_name_format"],
        _ => &[],
    };
    templates.extend(of.iter().filter_map(|k| o.get(*k)));
    while let Some(v) = templates.pop() {
        match v {
            J::String(s) if s.contains("{{") => crate::mustache::check_inline(s)?,
            J::Array(a) => templates.extend(a),
            J::Object(o) => {
                for (k, v) in o {
                    if k.contains("{{") {
                        crate::mustache::check_inline(k)?;
                    }
                    templates.push(v);
                }
            }
            _ => {}
        }
    }
    let unknown: Vec<&str> = o
        .keys()
        .map(String::as_str)
        .filter(|k| !COMMON.contains(k) && !known.contains(k))
        .collect();
    if let ("script", [k, ..]) = (kind, &unknown[..]) {
        let why = crate::painless::shape(&serde_json::json!({ *k: 1 })).err();
        let mut why = why.unwrap_or_else(|| EsError::x_content(""));
        why.at = None;
        why.reason = why.reason.replace("{pos}", "1:2");
        let mut e = EsError::new(
            500,
            "exception",
            format!("org.elasticsearch.xcontent.XContentParseException: {}", why.reason),
        );
        e.extra.push(("caused_by".into(), J::Object(why.cause())));
        return Err(e);
    }
    if !unknown.is_empty() {
        return Err(not_known(kind, &unknown));
    }
    Ok(())
}
