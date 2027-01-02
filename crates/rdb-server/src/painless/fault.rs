//! What goes wrong in a script: errors when it is read, and the exceptions of Java it may throw and catch.
use serde_json::{json, Value as J};

use crate::error::EsError;

/// The reason of an exception that has none.
pub const NO_REASON: &str = "\u{1}none";

/// An error of a script that is read: what is wrong, and where.
#[derive(Clone, Debug)]
pub struct Fault {
    pub at: Option<u32>,
    pub typ: &'static str,
    pub reason: String,
    pub cause: Option<(&'static str, Option<String>)>,
}

impl Fault {
    pub fn new(typ: &'static str, reason: impl Into<String>, at: u32) -> Box<Fault> {
        Box::new(Fault {
            at: Some(at),
            typ,
            reason: reason.into(),
            cause: None,
        })
    }

    pub fn illegal(reason: impl Into<String>, at: u32) -> Box<Fault> {
        Fault::new("illegal_argument_exception", reason, at)
    }

    pub fn cast(reason: impl Into<String>, at: u32) -> Box<Fault> {
        Fault::new("class_cast_exception", reason, at)
    }

    pub fn because(mut self: Box<Fault>, typ: &'static str, reason: Option<String>) -> Box<Fault> {
        self.cause = Some((typ, reason));
        self
    }

    pub fn nowhere(mut self: Box<Fault>) -> Box<Fault> {
        self.at = None;
        self
    }

    /// The error of the request.
    pub fn error(&self, src: &str) -> EsError {
        let mut cause = json!({"type": self.typ, "reason": self.reason});
        if let Some((t, r)) = &self.cause {
            cause["caused_by"] = json!({"type": t, "reason": r});
        }
        let place = self.at.map(|at| {
            let n = src.encode_utf16().count() as u32;
            Place {
                at,
                start: at.saturating_sub(25),
                end: (at + 25).min(n),
            }
        });
        let mut e = script_error("compile error", src, cause, &[], place);
        // (that there is more of the script on a side is shown here, and not where it runs)
        let (n, stack) = (
            src.encode_utf16().count() as u32,
            e.extra.iter_mut().find(|x| x.0 == "script_stack"),
        );
        if let (Some(p), Some((_, J::Array(l)))) = (place, stack) {
            let told = |v: &J| v.as_str().unwrap_or_default().to_string();
            let before = if p.start > 0 { "... " } else { "" };
            let after = if p.end < n { " ..." } else { "" };
            if let [text, mark] = &mut l[..] {
                *text = json!(format!("{before}{}{after}", told(text)));
                *mark = json!(format!("{}{}", " ".repeat(before.len()), told(mark)));
            }
        }
        e
    }
}

/// A place in a script and what is shown around it.
#[derive(Clone, Copy, Debug)]
pub struct Place {
    pub at: u32,
    pub start: u32,
    pub end: u32,
}

/// The error Elasticsearch wraps what goes wrong in a script in.
pub fn script_error(what: &str, src: &str, cause: J, frames: &[&str], place: Option<Place>) -> EsError {
    let mut stack: Vec<String> = frames.iter().map(|f| f.to_string()).collect();
    if let Some(p) = place {
        let text: Vec<u16> = src.encode_utf16().collect();
        let end = (p.end as usize).min(text.len());
        let start = (p.start as usize).min(end);
        stack.push(String::from_utf16_lossy(&text[start..end]));
        stack.push(" ".repeat((p.at.saturating_sub(p.start)) as usize) + "^---- HERE");
    }
    // (one that runs is named by its first line)
    let name = match src.split_once('\n') {
        Some((first, _)) if what == "runtime error" => format!("{first} ..."),
        _ => src.to_string(),
    };
    let mut e = EsError::new(400, "script_exception", what);
    e.extra = vec![
        ("script_stack".into(), json!(stack)),
        ("script".into(), json!(name)),
        ("lang".into(), json!("painless")),
    ];
    if let Some(p) = place {
        e.extra.push((
            "position".into(),
            json!({"offset": p.at, "start": p.start, "end": p.end}),
        ));
    }
    e.extra.push(("caused_by".into(), cause));
    e
}

/// An exception of Java: `typ` is its class as Elasticsearch writes it (`null_pointer_exception`).
pub fn thrown(typ: &str, reason: impl Into<String>) -> EsError {
    EsError::new(400, typ, reason)
}

/// Under what an error has the calls of Java that led to it.
pub const FRAMES: &str = "\u{1}frames";

/// [`thrown`] from within Java: the calls on the way there, as Elasticsearch shows them.
pub fn thrown_in(typ: &str, reason: impl Into<String>, frames: &[&str]) -> EsError {
    let mut e = thrown(typ, reason);
    e.extra.push((FRAMES.into(), json!(frames)));
    e
}

macro_rules! exceptions {
    ($($typ:literal = $class:literal,)*) => {
        const EXCEPTIONS: &[(&str, &str)] = &[$(($typ, $class),)*];
    };
}

exceptions! {
    "illegal_argument_exception" = "java.lang.IllegalArgumentException",
    "illegal_state_exception" = "java.lang.IllegalStateException",
    "null_pointer_exception" = "java.lang.NullPointerException",
    "class_cast_exception" = "java.lang.ClassCastException",
    "arithmetic_exception" = "java.lang.ArithmeticException",
    "number_format_exception" = "java.lang.NumberFormatException",
    "index_out_of_bounds_exception" = "java.lang.IndexOutOfBoundsException",
    "array_index_out_of_bounds_exception" = "java.lang.ArrayIndexOutOfBoundsException",
    "string_index_out_of_bounds_exception" = "java.lang.StringIndexOutOfBoundsException",
    "array_store_exception" = "java.lang.ArrayStoreException",
    "negative_array_size_exception" = "java.lang.NegativeArraySizeException",
    "unsupported_operation_exception" = "java.lang.UnsupportedOperationException",
    "runtime_exception" = "java.lang.RuntimeException",
    "exception" = "java.lang.Exception",
    "class_not_found_exception" = "java.lang.ClassNotFoundException",
    "clone_not_supported_exception" = "java.lang.CloneNotSupportedException",
    "enum_constant_not_present_exception" = "java.lang.EnumConstantNotPresentException",
    "illegal_access_exception" = "java.lang.IllegalAccessException",
    "illegal_monitor_state_exception" = "java.lang.IllegalMonitorStateException",
    "illegal_thread_state_exception" = "java.lang.IllegalThreadStateException",
    "instantiation_exception" = "java.lang.InstantiationException",
    "interrupted_exception" = "java.lang.InterruptedException",
    "no_such_field_exception" = "java.lang.NoSuchFieldException",
    "no_such_method_exception" = "java.lang.NoSuchMethodException",
    "reflective_operation_exception" = "java.lang.ReflectiveOperationException",
    "type_not_present_exception" = "java.lang.TypeNotPresentException",
    "concurrent_modification_exception" = "java.util.ConcurrentModificationException",
    "empty_stack_exception" = "java.util.EmptyStackException",
    "illegal_format_code_point_exception" = "java.util.IllegalFormatCodePointException",
    "input_mismatch_exception" = "java.util.InputMismatchException",
    "missing_resource_exception" = "java.util.MissingResourceException",
    "no_such_element_exception" = "java.util.NoSuchElementException",
    "too_many_listeners_exception" = "java.util.TooManyListenersException",
    "illformed_locale_exception" = "java.util.IllformedLocaleException",
    "illegal_format_exception" = "java.util.IllegalFormatException",
    "missing_format_argument_exception" = "java.util.MissingFormatArgumentException",
    "missing_format_width_exception" = "java.util.MissingFormatWidthException",
    "unknown_format_conversion_exception" = "java.util.UnknownFormatConversionException",
    "illegal_format_conversion_exception" = "java.util.IllegalFormatConversionException",
    "illegal_format_precision_exception" = "java.util.IllegalFormatPrecisionException",
    "format_flags_conversion_mismatch_exception" = "java.util.FormatFlagsConversionMismatchException",
    "illegal_format_width_exception" = "java.util.IllegalFormatWidthException",
    "illegal_format_argument_index_exception" = "java.util.IllegalFormatArgumentIndexException",
    "illegal_format_flags_exception" = "java.util.IllegalFormatFlagsException",
    "duplicate_format_flags_exception" = "java.util.DuplicateFormatFlagsException",
    "date_time_exception" = "java.time.DateTimeException",
    "date_time_parse_exception" = "java.time.format.DateTimeParseException",
    "unsupported_temporal_type_exception" = "java.time.temporal.UnsupportedTemporalTypeException",
    "zone_rules_exception" = "java.time.zone.ZoneRulesException",
    "parse_exception" = "java.text.ParseException",
    // (these have no class a script can name: they are caught as an `Exception`)
    "pattern_syntax_exception" = "java.util.regex.PatternSyntaxException",
    "wrong_method_type_exception" = "java.lang.invoke.WrongMethodTypeException",
    "invalid_argument_exception" = "org.elasticsearch.xpack.ql.InvalidArgumentException",
    "ql_illegal_argument_exception" = "org.elasticsearch.xpack.ql.QlIllegalArgumentException",
}

/// The class of an exception of a type; `None`: it is an error no script catches (a limit, a cancelled request).
pub fn class_of(typ: &str) -> Option<&'static str> {
    EXCEPTIONS.iter().find(|x| x.0 == typ).map(|x| x.1)
}

/// The type of an exception of a class.
pub fn type_of(class: &str) -> &'static str {
    EXCEPTIONS.iter().find(|x| x.1 == class).map_or("exception", |x| x.0)
}

/// Whether an exception of type `typ` is one of `class`.
pub fn is_a(typ: &str, class: super::types::Ty) -> bool {
    let Some(name) = class_of(typ) else { return false };
    let t = super::types::table();
    let of = t.full(name);
    if of == super::types::Ty::OTHER {
        let known = super::types::known();
        let runtime = t.full("java.lang.RuntimeException");
        let illegal = t.full("java.lang.IllegalArgumentException");
        return class == known.exception || class == runtime || typ == "pattern_syntax_exception" && class == illegal;
    }
    class.takes(of)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::painless::types::{table, Ty};

    #[test]
    fn exceptions_have_their_classes() {
        for (typ, class) in EXCEPTIONS {
            let named = class.rsplit('.').next().unwrap();
            let mut snake = String::new();
            for (i, c) in named.chars().enumerate() {
                if c.is_uppercase() && i > 0 {
                    snake.push('_');
                }
                snake.extend(c.to_lowercase());
            }
            assert_eq!(*typ, snake);
        }
        let of = |n: &str| table().full(n);
        assert_ne!(of("java.lang.RuntimeException"), Ty::OTHER);
        assert!(is_a(
            "number_format_exception",
            of("java.lang.IllegalArgumentException")
        ));
        assert!(!is_a("number_format_exception", of("java.lang.IllegalStateException")));
        assert!(is_a("pattern_syntax_exception", of("java.lang.Exception")));
        assert!(!is_a("circuit_breaking_exception", of("java.lang.Exception")));
    }
}
