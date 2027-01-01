//! What the parameters of a field may be set to. As [`crate::mapcheck`]: asked of the mappings of requests only.
use crate::error::{EsError, EsResult};
use crate::mapping::json_word;
use serde_json::{json, Map, Value as J};

const FLAGS: &[&str] = &[
    "coerce",
    "doc_values",
    "eager_global_ordinals",
    "enable_position_increments",
    "fielddata",
    "ignore_malformed",
    "ignore_z_value",
    "index",
    "index_phrases",
    "norms",
    "positive_score_impact",
    "preserve_position_increments",
    "preserve_separators",
    "split_queries_on_whitespace",
    "store",
    "time_series_dimension",
];

/// The least a whole number may be, and what Elasticsearch says of one below it.
const WHOLE: &[(&str, i64, &str)] = &[
    ("depth_limit", 0, "must be positive, got"),
    ("ignore_above", 0, "must be positive, got"),
    ("max_input_length", 1, "must be > 0 but was"),
];

fn whole(v: &J) -> EsResult<i64> {
    let text = json_word(v);
    if let Ok(n) = text.trim().parse::<i32>() {
        return Ok(n as i64);
    }
    Err(match v.as_f64() {
        Some(_) => EsError::illegal(format!("{text} is not an integer value")),
        None => no_number(&text),
    })
}

fn one_of(name: &str, v: &J, known: &[&str]) -> EsResult<()> {
    let text = json_word(v);
    if known.contains(&text.as_str()) {
        return Ok(());
    }
    Err(EsError::mapper_parsing(format!(
        "Unknown value [{text}] for field [{name}] - accepted values are [{}]",
        known.join(", ")
    )))
}

/// `name`: of the field. The error is the cause of the one that is answered.
pub(crate) fn check(name: &str, path: &str, ty: &str, o: &Map<String, J>) -> EsResult<()> {
    if ty == crate::aggmetric::TYPE {
        crate::aggmetric::check(name, path, o)?;
    }
    for (k, v) in o {
        let k = k.as_str();
        // (those of vectors are objects, and are looked at with them)
        let vector = matches!(ty, "dense_vector" | "sparse_vector");
        let words: &[&str] = match (ty, k) {
            ("text" | "search_as_you_type", "index_options") => &["positions", "docs", "freqs", "offsets"],
            ("keyword" | "flattened", "index_options") => &["docs", "freqs"],
            (_, "term_vector") => &[
                "no",
                "yes",
                "with_positions",
                "with_offsets",
                "with_positions_offsets",
                "with_positions_payloads",
                "with_positions_offsets_payloads",
            ],
            ("geo_point", "time_series_metric") => &["position"],
            ("histogram", "time_series_metric") => &["histogram"],
            (crate::aggmetric::TYPE, "time_series_metric") => &["gauge"],
            (_, "time_series_metric") => &["gauge", "counter"],
            _ => &[],
        };
        let whole_number = WHOLE.iter().find(|w| w.0 == k);
        let flag = FLAGS.contains(&k);
        if v.is_null() {
            let shaped = matches!(
                k,
                "meta" | "position_increment_gap" | "orientation" | "scaling_factor" | "format" | "max_shingle_size"
            ) || matches!((ty, k), ("constant_keyword", "value") | ("join", "relations"));
            if flag || whole_number.is_some() || shaped || !words.is_empty() && k != "time_series_metric" {
                return Err(EsError::mapper_parsing(format!(
                    "[{k}] on mapper [{name}] of type [{ty}] must not have a [null] value"
                )));
            }
            continue;
        }
        if flag {
            crate::mapcheck::flag_value(v)?;
        } else if !words.is_empty() && !vector {
            one_of(k, v, words)?;
        } else if let Some((_, least, why)) = whole_number {
            let n = whole(v)?;
            if n < *least {
                return Err(EsError::illegal(format!("[{k}] {why} [{n}]")));
            }
        }
        match k {
            "relations" if ty == "join" && !v.is_object() => {
                let class = crate::ingest::type_name(v);
                let why = format!("relations should be a map but was of type: class {class}");
                return Err(EsError::new(400, "parse_exception", why));
            }
            "max_shingle_size" => {
                let n = whole(v)?;
                if !(2..=4).contains(&n) {
                    return Err(EsError::mapper_parsing(format!(
                        "[max_shingle_size] must be at least [2] and at most [4], got [{n}]"
                    )));
                }
            }
            "orientation" => {
                let known = ["right", "counterclockwise", "ccw", "left", "clockwise", "cw"];
                let word = json_word(v);
                if !known.contains(&word.to_lowercase().as_str()) {
                    return Err(EsError::illegal(format!("Unknown orientation [{word}]")));
                }
            }
            "null_value" => null_value(ty, v, o)?,
            "position_increment_gap" => {
                let n = whole(v)?;
                if n < 0 {
                    return Err(EsError::mapper_parsing(format!("[{k}] must be positive, got [{n}]")));
                }
            }
            "scaling_factor" => {
                let n: f64 = json_word(v).parse().map_err(|_| no_number(&json_word(v)))?;
                if !n.is_finite() || n <= 0.0 {
                    let n = crate::util_fmt::java_double_string(n);
                    return Err(EsError::illegal(format!("[{k}] must be a positive number, got [{n}]")));
                }
            }
            "value" if ty == "constant_keyword" && !v.is_string() && !v.is_number() => {
                return Err(EsError::mapper_parsing(format!(
                    "Property [value] on field [{name}] must be a number or a string, but got [{}]",
                    crate::mapcheck::java(v)
                )));
            }
            "fielddata_frequency_filter" => {
                let option = k;
                let Some(given) = v.as_object() else {
                    return Err(EsError::mapper_parsing(format!(
                        "[{k}] of the field [{name}] must be an object"
                    )));
                };
                for (k, v) in given {
                    match k.as_str() {
                        "min" | "max" => json_word(v)
                            .parse::<f64>()
                            .map(|_| ())
                            .map_err(|_| no_number(&json_word(v)))?,
                        "min_segment_size" => whole(v).map(|_| ())?,
                        _ => {
                            return Err(EsError::mapper_parsing(format!(
                                "Mapping definition for [{name}] has unsupported parameters:  [{k} : {}]",
                                json_word(v)
                            )))
                        }
                    }
                }
                if !given.is_empty() {
                    return Err(EsError::unsupported(format!("[{option}] of the field [{path}]")));
                }
            }
            "index_prefixes" => {
                let Some(given) = v.as_object() else {
                    return Err(EsError::mapper_parsing(format!(
                        "[{k}] of the field [{name}] must be an object"
                    )));
                };
                if let Some((k, v)) = given
                    .iter()
                    .find(|(k, _)| !matches!(k.as_str(), "min_chars" | "max_chars"))
                {
                    return Err(EsError::mapper_parsing(format!(
                        "Mapping definition for [{name}] has unsupported parameters:  [{k} : {}]",
                        json_word(v)
                    )));
                }
                given.values().try_for_each(|v| whole(v).map(|_| ()))?;
                let (min, max) = prefixes(v);
                let why = match () {
                    _ if min > max => format!("min_chars [{min}] must be less than max_chars [{max}]"),
                    _ if min < 1 => format!("min_chars [{min}] must be greater than zero"),
                    _ if max >= 20 => format!("max_chars [{max}] must be less than 20"),
                    _ => continue,
                };
                return Err(EsError::illegal(why));
            }
            "locale" if matches!(ty, "date" | "date_nanos" | "date_range") => {
                let word = json_word(v).to_lowercase().replace('-', "_");
                let english = matches!(word.as_str(), "" | "root" | "en" | "en_us");
                if !english && o.get("format").and_then(J::as_str).is_some_and(has_words) {
                    return Err(EsError::unsupported(format!(
                        "the [locale] [{}] of the field [{path}] (the names of months and days are English)",
                        json_word(v)
                    )));
                }
            }
            "doc_values" if matches!(ty, "text" | "match_only_text") && json_word(v) == "true" => {
                return Err(EsError::unsupported(format!("[{k}] of the {ty} field [{path}]")));
            }
            "doc_values" if ty == "search_as_you_type" && json_word(v) == "true" => {
                return Err(EsError::mapper_parsing(format!(
                    "Cannot set [doc_values] on field of type [{ty}]"
                )));
            }
            "synthetic_source_keep" => one_of(k, v, &["none", "arrays", "all"])?,
            "time_series_dimension" if json_word(v) == "true" => {
                if ty == "geo_point" {
                    return Err(EsError::illegal(format!("Parameter [{k}] cannot be set to geo_point")));
                }
                if o.get("doc_values").is_some_and(|d| json_word(d) == "false") {
                    return Err(EsError::illegal(format!(
                        "Field [{k}] requires that [doc_values] is true"
                    )));
                }
                if o.get("time_series_metric").is_some_and(|m| !m.is_null()) {
                    return Err(EsError::illegal(format!(
                        "Field [{k}] cannot be set in conjunction with field [time_series_metric]"
                    )));
                }
            }
            "index_phrases" if json_word(v) == "true" && !crate::memgov::is_acknowledged() => {
                let given = |k: &str| o.get(k).map(json_word).unwrap_or_default();
                if given("index") == "false" {
                    return Err(EsError::illegal(format!(
                        "Cannot set index_phrases on unindexed field [{path}]"
                    )));
                }
                if matches!(given("index_options").as_str(), "docs" | "freqs") {
                    return Err(EsError::illegal(format!(
                        "Cannot set index_phrases on field [{path}] if positions are not enabled"
                    )));
                }
            }
            // (neither is kept for a keyword: a value written twice in a document is there once)
            "norms" if matches!(ty, "keyword" | "flattened") && json_word(v) == "true" => {
                return Err(EsError::unsupported(format!("[{k}] of the {ty} field [{path}]")));
            }
            "index_options" if matches!(ty, "keyword" | "flattened") && json_word(v) != "docs" => {
                return Err(EsError::unsupported(format!(
                    "[{k}: {}] of the {ty} field [{path}]",
                    json_word(v)
                )));
            }
            "store" | "doc_values" if ty == "binary" && json_word(v) == "true" => {
                return Err(EsError::unsupported(format!("[{k}] of the binary field [{path}]")));
            }
            "properties" | "time_series_dimensions" if ty == "flattened" => {
                return Err(EsError::unsupported(format!("[{k}] of the flattened field [{path}]")));
            }
            _ => {}
        }
    }
    Ok(())
}

fn no_number(text: &str) -> EsError {
    EsError::new(400, "number_format_exception", format!("For input string: \"{text}\""))
}

fn null_value(ty: &str, v: &J, o: &Map<String, J>) -> EsResult<()> {
    let text = json_word(v);
    match ty {
        "boolean" => crate::mapcheck::flag_value(v).map(|_| ()),
        "long" | "integer" | "short" | "byte" | "token_count" => {
            let n = text.parse::<f64>().map_err(|_| no_number(&text))?;
            if n.fract() != 0.0 && n.is_finite() {
                return Err(EsError::illegal(format!("Value [{text}] has a decimal part")));
            }
            let (bits, a) = match ty {
                "byte" => (8, "a byte"),
                "short" => (16, "a short"),
                "long" => (64, "a long"),
                _ => (32, "an integer"),
            };
            let most = 1i128 << (bits - 1);
            match crate::util_fmt::whole_part(&text) {
                Some(n) if (-most..most).contains(&n) => Ok(()),
                _ => Err(EsError::illegal(format!("Value [{text}] is out of range for {a}"))),
            }
        }
        "double" | "float" | "half_float" | "scaled_float" | "rank_feature" => {
            let n = text.parse::<f64>().map_err(|_| no_number(&text))?;
            let n = if ty == "float" { f64::from(n as f32) } else { n };
            if !n.is_finite() {
                let shown = crate::util_fmt::java_double_string(n);
                return Err(EsError::illegal(format!(
                    "[{ty}] supports only finite values, but got [{shown}]"
                )));
            }
            if ty == "rank_feature" && (n as f32) < f32::MIN_POSITIVE {
                return Err(EsError::illegal(format!(
                    "[null_value] must be a positive normal float for field of type [rank_feature], got {n:?} which is less than the minimum positive normal float: 1.1754944E-38"
                )));
            }
            Ok(())
        }
        "unsigned_long" => crate::index::unsigned_long(text.trim()).map(|_| ()),
        "date" | "date_nanos" => {
            let format = o.get("format").and_then(J::as_str).unwrap_or("");
            match crate::index::parse_date_as(&J::String(text.clone()), format) {
                Some(_) => Ok(()),
                None => Err(EsError::new(
                    400,
                    "date_time_parse_exception",
                    format!("failed to parse date field [{text}] of [null_value]"),
                )),
            }
        }
        "geo_point" if !v.is_null() => null_point(v).map(|_| ()),
        _ => Ok(()),
    }
}

/// The point a `null_value` stands for.
fn null_point(v: &J) -> EsResult<(f64, f64)> {
    if let J::Object(o) = v {
        let known = ["lon", "lat", "z", "type", "coordinates"];
        if let Some(k) = o.keys().find(|k| !known.contains(&k.as_str())) {
            let why = format!("field [{k}] not supported - must be one of: lon, lat, z, type, coordinates");
            return Err(EsError::new(400, "parse_exception", why));
        }
    }
    let Some((lat, lon)) = crate::geo::parse_point(v) else {
        let text = json_word(v);
        let letter = |c: &char| !"0123456789bcdefghjkmnpqrstuvwxyz".contains(*c);
        return Err(
            match text
                .chars()
                .find(letter)
                .filter(|_| v.is_string() && !text.contains([',', '(']))
            {
                Some(c) => EsError::illegal(format!("unsupported symbol [{c}] in geohash [{text}]")),
                None => EsError::new(400, "parse_exception", "geo_point expected"),
            },
        );
    };
    let shown = crate::util_fmt::java_double_string;
    if !(-90.0..=90.0).contains(&lat) {
        return Err(EsError::illegal(format!("illegal latitude value [{}]", shown(lat))));
    }
    if !(-180.0..=180.0).contains(&lon) {
        return Err(EsError::illegal(format!("illegal longitude value [{}]", shown(lon))));
    }
    Ok((lat, lon))
}

fn text_like(ty: &str) -> bool {
    matches!(ty, "text" | "search_as_you_type")
}

/// The value as it is kept and printed: flags and numbers may be written as strings. `None`: the default, which is
/// neither.
pub(crate) fn kept(ty: &str, name: &str, v: &J) -> Option<J> {
    if matches!(ty, "dense_vector" | "sparse_vector") {
        return Some(v.clone());
    }
    if v.is_null()
        && matches!(
            name,
            "similarity" | "time_series_metric" | "index_prefixes" | "null_value"
        )
    {
        return None;
    }
    let text = json_word(v);
    if FLAGS.contains(&name) {
        let on = match text.as_str() {
            "true" => true,
            "false" => false,
            _ => return Some(v.clone()),
        };
        let default = match name {
            // (whether they are given counts: without them the settings of the index say)
            "coerce" | "ignore_malformed" | "ignore_z_value" => return Some(J::Bool(on)),
            // (printed with their defaults)
            _ if ty == "completion" => return Some(J::Bool(on)),
            "index" | "enable_position_increments" | "positive_score_impact" => true,
            "doc_values" => !text_like(ty),
            "norms" => text_like(ty),
            _ => false,
        };
        return (on != default).then_some(J::Bool(on));
    }
    let whole = || text.trim().parse::<i32>().map_or_else(|_| v.clone(), J::from);
    let float = |v: &J| match json_word(v).trim().parse::<f64>() {
        Ok(n) => J::from(n),
        Err(_) => v.clone(),
    };
    Some(match name {
        "max_shingle_size" | "position_increment_gap" => whole(),
        n if WHOLE.iter().any(|w| w.0 == n) => whole(),
        "index_options" if text == if text_like(ty) { "positions" } else { "docs" } => return None,
        "term_vector" if text == "no" => return None,
        "scaling_factor" => float(v),
        "value" if ty == "constant_keyword" => J::String(text),
        "relations" if ty == "join" => crate::join::printed(v),
        "orientation" => match text.to_lowercase().as_str() {
            "left" | "clockwise" | "cw" => J::from("LEFT"),
            "right" | "counterclockwise" | "ccw" => J::from("RIGHT"),
            _ => v.clone(),
        },
        "locale" => match text.replace('-', "_") {
            l if l.eq_ignore_ascii_case("en") => return None,
            l if l.eq_ignore_ascii_case("root") => J::from(""),
            l => J::String(l),
        },
        "index_prefixes" if v.is_object() => {
            let (min, max) = prefixes(v);
            json!({"min_chars": min, "max_chars": max})
        }
        "fielddata_frequency_filter" => {
            let o = v.as_object().filter(|o| !o.is_empty())?;
            json!({
                "min": float(o.get("min").unwrap_or(&J::from(0.0))),
                "max": float(o.get("max").unwrap_or(&J::from(i32::MAX as f64))),
                "min_segment_size": o.get("min_segment_size").unwrap_or(&J::from(0)),
            })
        }
        "null_value" => match ty {
            "geo_point" => match null_point(v) {
                Ok((lat, lon)) => json!({"lat": lat, "lon": lon}),
                Err(_) => v.clone(),
            },
            "boolean" => match text.as_str() {
                "true" => J::Bool(true),
                "false" => J::Bool(false),
                _ => v.clone(),
            },
            "long" | "integer" | "short" | "byte" | "token_count" => match text.parse::<i64>() {
                Ok(n) => J::from(n),
                Err(_) => text.parse::<f64>().map_or_else(|_| v.clone(), |n| J::from(n as i64)),
            },
            "double" | "float" | "half_float" | "scaled_float" | "rank_feature" => float(v),
            "keyword" | "wildcard" | "flattened" | "date" | "date_nanos" | "unsigned_long" => J::String(text),
            _ => v.clone(),
        },
        _ => v.clone(),
    })
}

/// `min_chars` and `max_chars` of `index_prefixes`.
fn prefixes(v: &J) -> (i64, i64) {
    let number = |k: &str, default: i64| v.get(k).and_then(|n| json_word(n).parse().ok()).unwrap_or(default);
    (number("min_chars", 2), number("max_chars", 5))
}

/// Whether the texts of a date format are those of a language.
fn has_words(format: &str) -> bool {
    format.split("||").any(|one| {
        // (the name of a format, not a pattern)
        if one
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            && one.len() > 3
        {
            return false;
        }
        let mut bare = String::new();
        for (i, part) in one.split('\'').enumerate() {
            if i % 2 == 0 {
                bare.push_str(part);
            }
        }
        // (weeks begin on another day)
        bare.contains(['E', 'a', 'B', 'G', 'e', 'c', 'w', 'W', 'Y']) || bare.contains("MMM") || bare.contains("LLL")
    })
}
