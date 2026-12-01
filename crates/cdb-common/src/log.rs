//! Structured logger with no memory allocation on the hot path.
//!
//! * the level is stored in an atomic per module → the `enabled` check = one atomic load;
//! * the record is formatted into a reusable thread-local buffer and goes out in a single `write_all`;
//! * JSON or text format; levels change at runtime (`set_level`).
use std::cell::RefCell;
use std::fmt::Write as _;
use std::io::Write;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum Level {
    Off = 0,
    Error = 1,
    Warn = 2,
    Info = 3,
    Debug = 4,
    Trace = 5,
}

impl Level {
    pub fn parse(s: &str) -> Option<Level> {
        Some(match s.to_ascii_lowercase().as_str() {
            "off" => Level::Off,
            "error" => Level::Error,
            "warn" | "warning" => Level::Warn,
            "info" => Level::Info,
            "debug" => Level::Debug,
            "trace" => Level::Trace,
            _ => return None,
        })
    }
    pub fn as_str(self) -> &'static str {
        ["off", "error", "warn", "info", "debug", "trace"][self as usize]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Module {
    Core = 0,
    Config,
    Storage,
    Cache,
    Exec,
    Ingest,
    Merge,
    Repl,
    Slow,
}

pub const MODULES: [(&str, Module); 9] = [
    ("core", Module::Core),
    ("config", Module::Config),
    ("storage", Module::Storage),
    ("cache", Module::Cache),
    ("exec", Module::Exec),
    ("ingest", Module::Ingest),
    ("merge", Module::Merge),
    ("repl", Module::Repl),
    ("slow", Module::Slow),
];

impl Module {
    pub fn parse(s: &str) -> Option<Module> {
        MODULES.iter().find(|(n, _)| *n == s).map(|(_, m)| *m)
    }
    pub fn name(self) -> &'static str {
        MODULES[self as usize].0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Text = 0,
    Json = 1,
}

const INFO: AtomicU8 = AtomicU8::new(Level::Info as u8);
static LEVELS: [AtomicU8; MODULES.len()] = [INFO; MODULES.len()];
static FORMAT: AtomicU8 = AtomicU8::new(Format::Text as u8);
static SINK: Mutex<Option<Box<dyn Write + Send>>> = Mutex::new(None);

thread_local! {
    static BUF: RefCell<String> = RefCell::new(String::with_capacity(1024));
}

#[inline]
pub fn enabled(m: Module, l: Level) -> bool {
    l as u8 <= LEVELS[m as usize].load(Ordering::Relaxed)
}

pub fn set_level(m: Module, l: Level) {
    LEVELS[m as usize].store(l as u8, Ordering::Relaxed);
}
pub fn set_all_levels(l: Level) {
    for a in &LEVELS {
        a.store(l as u8, Ordering::Relaxed);
    }
}
pub fn level(m: Module) -> Level {
    match LEVELS[m as usize].load(Ordering::Relaxed) {
        0 => Level::Off,
        1 => Level::Error,
        2 => Level::Warn,
        3 => Level::Info,
        4 => Level::Debug,
        _ => Level::Trace,
    }
}
pub fn set_format(f: Format) {
    FORMAT.store(f as u8, Ordering::Relaxed);
}
/// Redirect output (stderr by default). Used by tests and the binary.
pub fn set_sink(w: Option<Box<dyn Write + Send>>) {
    if let Ok(mut s) = SINK.lock() {
        *s = w;
    }
}

/// Log field value. All variants are written without allocating memory.
#[derive(Clone, Copy)]
pub enum V<'a> {
    S(&'a str),
    U(u64),
    I(i64),
    F(f64),
    B(bool),
}
macro_rules! v_from {
    ($($t:ty => $v:ident as $c:ty),*) => {$(impl From<$t> for V<'_> { fn from(x: $t) -> Self { V::$v(x as $c) } })*};
}
v_from!(u64 => U as u64, u32 => U as u64, usize => U as u64, u16 => U as u64, i64 => I as i64, i32 => I as i64, f64 => F as f64);
impl From<bool> for V<'_> {
    fn from(x: bool) -> Self {
        V::B(x)
    }
}
impl<'a> From<&'a str> for V<'a> {
    fn from(x: &'a str) -> Self {
        V::S(x)
    }
}
impl<'a> From<&'a String> for V<'a> {
    fn from(x: &'a String) -> Self {
        V::S(x.as_str())
    }
}

fn json_str(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// RFC 3339 (UTC, milliseconds) without allocations.
fn write_ts(out: &mut String) {
    let d = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = d.as_secs() as i64;
    let (days, rem) = (secs.div_euclid(86400), secs.rem_euclid(86400));
    // the civil_from_days algorithm (H. Hinnant)
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let _ = write!(
        out,
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        d.subsec_millis()
    );
}

/// Write an event. Call it through the [`crate::log!`] macro, which checks the level first.
pub fn emit(m: Module, l: Level, msg: &str, fields: &[(&str, V<'_>)]) {
    BUF.with(|b| {
        let Ok(mut buf) = b.try_borrow_mut() else {
            return;
        };
        buf.clear();
        let json = FORMAT.load(Ordering::Relaxed) == Format::Json as u8;
        if json {
            buf.push_str("{\"ts\":\"");
            write_ts(&mut buf);
            let _ = write!(
                buf,
                "\",\"level\":\"{}\",\"module\":\"{}\",\"msg\":",
                l.as_str(),
                m.name()
            );
            json_str(&mut buf, msg);
            for (k, v) in fields {
                buf.push(',');
                json_str(&mut buf, k);
                buf.push(':');
                match v {
                    V::S(s) => json_str(&mut buf, s),
                    V::U(x) => {
                        let _ = write!(buf, "{x}");
                    }
                    V::I(x) => {
                        let _ = write!(buf, "{x}");
                    }
                    V::F(x) if x.is_finite() => {
                        let _ = write!(buf, "{x}");
                    }
                    V::F(_) => buf.push_str("null"),
                    V::B(x) => {
                        let _ = write!(buf, "{x}");
                    }
                }
            }
            buf.push_str("}\n");
        } else {
            write_ts(&mut buf);
            let _ = write!(
                buf,
                " {:5} [{}] {}",
                l.as_str().to_ascii_uppercase_fixed(),
                m.name(),
                msg
            );
            for (k, v) in fields {
                let _ = match v {
                    V::S(s) => write!(buf, " {k}={s:?}"),
                    V::U(x) => write!(buf, " {k}={x}"),
                    V::I(x) => write!(buf, " {k}={x}"),
                    V::F(x) => write!(buf, " {k}={x}"),
                    V::B(x) => write!(buf, " {k}={x}"),
                };
            }
            buf.push('\n');
        }
        if let Ok(mut sink) = SINK.lock() {
            let _ = match sink.as_mut() {
                Some(w) => w.write_all(buf.as_bytes()),
                None => std::io::stderr().lock().write_all(buf.as_bytes()),
            };
        }
    });
}

trait UpperFixed {
    fn to_ascii_uppercase_fixed(&self) -> &'static str;
}
impl UpperFixed for str {
    fn to_ascii_uppercase_fixed(&self) -> &'static str {
        match self {
            "error" => "ERROR",
            "warn" => "WARN",
            "info" => "INFO",
            "debug" => "DEBUG",
            "trace" => "TRACE",
            _ => "OFF",
        }
    }
}

/// `log!(Module::Exec, Level::Info, "message"; rows = n, table = name)`.
#[macro_export]
macro_rules! log {
    ($m:expr, $l:expr, $msg:expr $(; $($k:ident = $v:expr),* $(,)?)?) => {
        if $crate::log::enabled($m, $l) {
            $crate::log::emit($m, $l, $msg, &[$($((stringify!($k), $crate::log::V::from($v))),*)?]);
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex as M};

    pub struct Capture(pub Arc<M<Vec<u8>>>);
    impl Write for Capture {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn json_text_levels() {
        let buf = Arc::new(M::new(Vec::new()));
        set_sink(Some(Box::new(Capture(buf.clone()))));
        set_format(Format::Json);
        set_level(Module::Merge, Level::Warn);
        crate::log!(Module::Merge, Level::Info, "hidden");
        crate::log!(Module::Merge, Level::Warn, "при\"вет\n"; rows = 5u64, name = "a\\b", ratio = 0.5, ok = true);
        set_level(Module::Merge, Level::Debug); // change the level on the fly
        set_format(Format::Text);
        crate::log!(Module::Merge, Level::Debug, "now visible"; n = -3i64);
        set_sink(None);
        set_level(Module::Merge, Level::Info);
        let out = String::from_utf8(buf.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 2, "{out}");
        assert!(lines[0].starts_with("{\"ts\":\"20"));
        assert!(lines[0].ends_with(
            "\"level\":\"warn\",\"module\":\"merge\",\"msg\":\"при\\\"вет\\n\",\"rows\":5,\"name\":\"a\\\\b\",\"ratio\":0.5,\"ok\":true}"
        ));
        assert!(lines[1].contains("DEBUG [merge] now visible n=-3"));
        assert_eq!(Level::parse("WARN"), Some(Level::Warn));
        assert_eq!(Module::parse("exec"), Some(Module::Exec));
        assert!(Module::parse("nope").is_none());
    }
}
