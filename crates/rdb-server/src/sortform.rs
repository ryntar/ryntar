//! The values of a sort as a hit shows them and as `search_after` gives them back. The keys the rows are compared by
//! are those of the columns: an address and a version are texts in their order, the instants of a `date_nanos` are
//! milliseconds, and a `float` is a double.

use crate::error::{EsError, EsResult};
use crate::mapping::{FType, FieldDef, Mapping};
use crate::search::{sort_key_json, ScriptKey, SortField, SortSpec, SK};
use serde_json::{json, Value as J};
use std::sync::Arc;

/// `numeric_type` of a sort: what the values of the field are taken as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumericType {
    Long,
    Double,
    Date,
    DateNanos,
}

impl NumericType {
    pub fn parse(v: &J) -> EsResult<Option<NumericType>> {
        Ok(Some(match crate::mapping::json_word(v).as_str() {
            _ if v.is_null() => return Ok(None),
            "long" => NumericType::Long,
            "double" => NumericType::Double,
            "date" => NumericType::Date,
            "date_nanos" => NumericType::DateNanos,
            other => {
                return Err(EsError::illegal(format!(
                    "invalid value for [numeric_type], must be [long, double, date, date_nanos], got {other}"
                )))
            }
        }))
    }

    /// Whether the keys of the field are of another kind than its values: `true` — floating-point keys of whole
    /// numbers, `false` — whole keys of floating-point numbers.
    pub fn cast(self, ty: &FType) -> Option<bool> {
        match (self == NumericType::Double, ty.is_float()) {
            (true, false) => Some(true),
            (false, true) => Some(false),
            _ => None,
        }
    }

    /// Refuses a field that has no numbers, or none that are instants.
    pub fn check(self, f: &FieldDef) -> EsResult<()> {
        let date = matches!(f.ty, FType::Date { .. });
        if !(date || f.ty.is_float() || f.ty.is_integer()) {
            return Err(EsError::new(
                400,
                "query_shard_exception",
                format!(
                    "[numeric_type] option cannot be set on a non-numeric field, got {}",
                    f.type_name()
                ),
            ));
        }
        if self == NumericType::DateNanos && !date {
            return Err(EsError::illegal(
                "trying to convert a known date time formatter to a nanosecond one, wrong field used?",
            ));
        }
        Ok(())
    }
}

/// How the keys of one sort are printed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeyForm {
    Plain,
    Ip,
    Version,
    /// single precision, by the digits a float prints
    Float,
    /// milliseconds shown as nanoseconds
    Nanos,
    /// the largest number stands for the largest unsigned one
    Unsigned,
}

/// Whether the keys of a field are numbers of single precision.
pub(crate) fn is_single(s: &SortSpec, ty: &FType) -> bool {
    matches!(ty, FType::Float | FType::HalfFloat) && s.numeric.is_none()
}

/// Whether a missing value sorts as the smallest instant or number there is: zero.
pub(crate) fn is_from_zero(f: &FieldDef) -> bool {
    matches!(f.declared.as_deref(), Some("date_nanos" | "unsigned_long"))
}

fn form(s: &SortSpec, mapping: &Mapping) -> KeyForm {
    let name = match &s.field {
        SortField::Field(name) => name,
        SortField::Nested(n) => &n.field,
        SortField::Script(s) if s.kind == ScriptKey::Version => return KeyForm::Version,
        _ => return KeyForm::Plain,
    };
    let Some(f) = mapping.get(name) else {
        return KeyForm::Plain;
    };
    let declared = f.declared.as_deref();
    match (&f.ty, s.numeric) {
        (FType::Ip, _) => KeyForm::Ip,
        (FType::Version, _) => KeyForm::Version,
        (ty, _) if is_single(s, ty) => KeyForm::Float,
        (FType::Date { .. }, Some(NumericType::DateNanos)) => KeyForm::Nanos,
        (FType::Date { .. }, None | Some(NumericType::Long)) if declared == Some("date_nanos") => KeyForm::Nanos,
        (_, None | Some(NumericType::Long | NumericType::Date)) if declared == Some("unsigned_long") => {
            KeyForm::Unsigned
        }
        _ => KeyForm::Plain,
    }
}

/// The forms of the keys of an index; none when all of them are printed as they are.
#[cold]
#[inline(never)]
pub(crate) fn forms(specs: &[SortSpec], mapping: &Mapping) -> Vec<KeyForm> {
    let all: Vec<KeyForm> = specs.iter().map(|s| form(s, mapping)).collect();
    match all.iter().all(|f| *f == KeyForm::Plain) && specs.iter().all(|s| s.format.is_none()) {
        true => Vec::new(),
        false => all,
    }
}

const NANOS: i64 = 1_000_000;

fn shown(k: &SK, form: KeyForm) -> J {
    match (k, form) {
        (SK::S(Some(s)), KeyForm::Ip) => J::String(crate::ip::key_text(s)),
        (SK::S(Some(s)), KeyForm::Version) => J::String(crate::version::text(s)),
        (SK::F(x), KeyForm::Float) if x.is_finite() => json!(crate::util_fmt::float_digits(*x as f32)),
        (SK::I(ms), KeyForm::Nanos) => json!(ms.saturating_mul(NANOS)),
        (SK::I(i64::MAX), KeyForm::Unsigned) => json!(u64::MAX),
        (k, _) => sort_key_json(k),
    }
}

/// The value of a sort with a `format`; a document without a value has none.
fn formatted(k: &SK, format: &str) -> Option<J> {
    match k {
        SK::I(i64::MIN | i64::MAX) => Some(J::Null),
        SK::I(ms) => Some(J::String(crate::datemath::format_date(
            Some(format),
            *ms,
            &crate::tz::Zone::UTC,
        ))),
        _ => None,
    }
}

/// The sort values of a hit whose [`forms`] are not all plain.
#[cold]
#[inline(never)]
pub(crate) fn values(keys: &[SK], specs: &[SortSpec], forms: &[KeyForm]) -> J {
    let one = |((k, s), form): ((&SK, &SortSpec), &KeyForm)| {
        let text = s.format.as_deref().and_then(|f| formatted(k, f));
        text.unwrap_or_else(|| shown(k, *form))
    };
    J::Array(keys.iter().zip(specs).zip(forms).map(one).collect())
}

/// The sort values of a hit of `top_hits`, which knows no `format`. `None`: they are printed as they are.
#[cold]
#[inline(never)]
pub(crate) fn top_values(keys: &[SK], specs: &[SortSpec], mapping: &Mapping) -> Option<J> {
    let forms = forms(specs, mapping);
    let all = keys.iter().zip(&forms).map(|(k, form)| shown(k, *form));
    (!forms.is_empty()).then(|| J::Array(all.collect()))
}

/// A `search_after` value of a sort, as a hit shows it, as the key the rows are compared by.
fn key(k: &SK, s: &SortSpec, form: KeyForm) -> EsResult<SK> {
    if let (SK::S(Some(text)), Some(f)) = (k, &s.format) {
        let opts = crate::datemath::DateOpts::new(Some(f), None).map_err(EsError::illegal)?;
        let ms = crate::datemath::resolve(&J::String(text.to_string()), false, &opts)
            .map_err(|e| EsError::new(400, "parse_exception", format!("{e}: [{e}]")))?;
        return Ok(SK::I(ms));
    }
    Ok(match (form, k) {
        (KeyForm::Plain | KeyForm::Unsigned, k) | (_, k @ SK::S(None)) => k.clone(),
        (KeyForm::Float, k) => {
            let x = match k {
                SK::F(x) => Some(*x),
                SK::I(x) => Some(*x as f64),
                SK::S(Some(t)) => t.trim().parse().ok(),
                _ => None,
            };
            // (a text that is no number is refused where the keys get their kind)
            x.map_or_else(|| k.clone(), |x| SK::F(x as f32 as f64))
        }
        (KeyForm::Nanos, SK::I(x)) if !matches!(*x, i64::MIN | i64::MAX) => {
            let (ms, rest) = (x.div_euclid(NANOS), x.rem_euclid(NANOS));
            // (descending, the millisecond an instant lies in comes after it)
            SK::I(ms + i64::from(s.desc && rest > 0))
        }
        (KeyForm::Nanos, k) => k.clone(),
        (KeyForm::Ip | KeyForm::Version, k) => {
            let text = match k {
                SK::S(Some(s)) => s.to_string(),
                SK::I(x) => x.to_string(),
                SK::F(x) => x.to_string(),
                SK::Score(x) => x.to_string(),
                SK::S(None) => return Ok(k.clone()),
            };
            if form == KeyForm::Version {
                return Ok(SK::S(Some(Arc::from(crate::version::key(&text)))));
            }
            let a = crate::ip::parse(&text).ok_or_else(|| EsError::illegal(crate::ip::not_literal(&text)))?;
            SK::S(Some(Arc::from(crate::ip::key(&a))))
        }
    })
}

/// The values of `search_after` as the keys the sorts compare. `None`: they are those keys.
#[cold]
#[inline(never)]
pub(crate) fn after(specs: &[SortSpec], after: &[SK], mapping: &Mapping) -> EsResult<Option<Vec<SK>>> {
    // (a text that is a date is one for a date only)
    for (k, s) in after.iter().zip(specs) {
        let (SK::S(Some(t)), SortField::Field(name)) = (k, &s.field) else {
            continue;
        };
        let whole = |f: &FieldDef| {
            let whole = matches!(f.ty, FType::Integer | FType::Long | FType::Short | FType::Byte);
            whole && s.format.is_none() && matches!(s.numeric, None | Some(NumericType::Long))
        };
        if mapping.get(name).is_some_and(whole) && t.trim().parse::<f64>().is_err() {
            return Err(EsError::illegal(format!(
                "Failed to parse search_after value for field [{name}]."
            )));
        }
    }
    let forms = forms(specs, mapping);
    if forms.is_empty() {
        return Ok(None);
    }
    let keys = after.iter().zip(specs).zip(forms).map(|((k, s), form)| key(k, s, form));
    keys.collect::<EsResult<_>>().map(Some)
}
