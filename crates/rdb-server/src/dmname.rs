//! Date math index names: `<static{date_math_expr{date_format|time_zone}}static>`, resolved to a concrete
//! name when a request names them (in its path, a bulk action or an ingest `_index`).
//!
//! As in ES, a backslash escapes the next character, the format defaults to `uuuu.MM.dd` and the zone to
//! UTC, and the anchor of an expression (`2024-03-05||/M`) is parsed with the output format.

use serde_json::{json, Value as J};

use crate::error::{EsError, EsResult};

const DEFAULT_FORMAT: &str = "uuuu.MM.dd";

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn invalid(inner: &str, what: &str) -> EsError {
    EsError::new(
        400,
        "parse_exception",
        format!("invalid dynamic name expression [{inner}]. {what}"),
    )
}

/// One placeholder: the expression, its format and zone → the formatted date.
fn eval(expr: &str, format: Option<&str>, zone: Option<&str>, now: i64) -> EsResult<String> {
    let format = format.filter(|f| !f.is_empty()).unwrap_or(DEFAULT_FORMAT);
    let zone = match zone {
        None => crate::tz::Zone::parse("UTC"),
        Some(z) => crate::tz::Zone::parse(z),
    }
    .ok_or_else(|| {
        EsError::new(
            500,
            "zone_rules_exception",
            format!("Unknown time-zone ID: {}", zone.unwrap_or_default()),
        )
    })?;
    let mut o = crate::datemath::DateOpts::new(Some(format), None).map_err(EsError::illegal)?;
    o.zone = zone.clone();
    o.now = now;
    let t = crate::datemath::resolve(&J::String(expr.to_string()), false, &o).map_err(|r| {
        let mut e = EsError::new(400, "parse_exception", format!("{r}: [{r}]"));
        e.extra.push((
            "caused_by".into(),
            json!({"type": "illegal_argument_exception", "reason": r}),
        ));
        e
    })?;
    Ok(crate::datemath::format_date(Some(format), t, &zone))
}

/// Resolves one name; a name not in `<...>` is returned as it is.
pub fn resolve_at(name: &str, now: i64) -> EsResult<String> {
    if !(name.len() >= 2 && name.starts_with('<') && name.ends_with('>')) {
        return Ok(name.to_string());
    }
    let inner = &name[1..name.len() - 1];
    let mut out = String::new();
    let mut it = inner.chars().peekable();
    while let Some(c) = it.next() {
        match c {
            '\\' => match it.next() {
                Some(n) => out.push(n),
                None => return Err(invalid(inner, "missing escaped character")),
            },
            '{' => {
                // the expression, up to its format or its end
                let mut expr = String::new();
                let mut spec: Option<String> = None;
                let mut closed = false;
                while let Some(c) = it.next() {
                    match c {
                        '\\' => {
                            if let Some(n) = it.next() {
                                expr.push(n)
                            }
                        }
                        '{' => {
                            let mut s = String::new();
                            let mut done = false;
                            for c in it.by_ref() {
                                if c == '}' {
                                    done = true;
                                    break;
                                }
                                s.push(c);
                            }
                            if !done || it.next() != Some('}') {
                                return Err(invalid(&name[1..], "date math placeholder is open ended"));
                            }
                            spec = Some(s);
                            closed = true;
                            break;
                        }
                        '}' => {
                            closed = true;
                            break;
                        }
                        c => expr.push(c),
                    }
                }
                if !closed {
                    return Err(invalid(&name[1..], "date math placeholder is open ended"));
                }
                if expr.is_empty() {
                    return Err(invalid(inner, "missing date math expression"));
                }
                let (format, zone) = match spec.as_deref() {
                    None => (None, None),
                    Some("") => return Err(invalid(inner, "missing date format")),
                    Some(s) => match s.split_once('|') {
                        Some((f, z)) => (Some(f), Some(z)),
                        None => (Some(s), None),
                    },
                };
                out.push_str(&eval(&expr, format, zone, now)?);
            }
            // (as it is only after a backslash)
            '}' => return Err(invalid(&name[1..], "`{` and `}` are reserved characters")),
            c => out.push(c),
        }
    }
    Ok(out)
}

pub fn resolve(name: &str) -> EsResult<String> {
    resolve_at(name, now_ms())
}

/// Resolves every name of a comma-separated list.
pub fn resolve_list(names: &str) -> EsResult<String> {
    if !names.contains('<') {
        return Ok(names.to_string());
    }
    let now = now_ms();
    // (`-<name-{now/d}>` takes the name away)
    let one = |n: &str| match n.strip_prefix('-') {
        Some(rest) if rest.starts_with('<') => Ok(format!("-{}", resolve_at(rest, now)?)),
        _ => resolve_at(n, now),
    };
    let parts: EsResult<Vec<String>> = names.split(',').map(one).collect();
    Ok(parts?.join(","))
}

#[cfg(test)]
mod tests {
    use super::*;

    // 2024-03-05T10:11:12Z
    const T: i64 = 1_709_633_472_000;

    #[test]
    fn names() {
        assert_eq!(resolve_at("plain", T).unwrap(), "plain");
        assert_eq!(resolve_at("<a-{now/M}>", T).unwrap(), "a-2024.03.01");
        assert_eq!(resolve_at("<a-{now/d{yyyy-MM-dd|+12:00}}>", T).unwrap(), "a-2024-03-05");
        assert_eq!(resolve_at("<a-\\{x\\}-{now/y{yyyy}}>", T).unwrap(), "a-{x}-2024");
        assert_eq!(
            resolve_at("<a-{2024-01-20||/M{yyyy-MM-dd}}>", T).unwrap(),
            "a-2024-01-01"
        );
        assert!(resolve_at("<a-{now/d>", T).is_err());
        assert!(resolve_at("<a-{now{yyyy|bad}}>", T).is_err());
    }
}
