//! Errors in the Elasticsearch format: `{"error": {"root_cause": [...], "type", "reason"}, "status"}`.
use serde_json::{json, Value as J};

#[derive(Debug, Clone)]
pub struct EsError {
    pub status: u16,
    pub typ: String,
    pub reason: String,
    pub extra: Vec<(String, J)>,
    /// original shard error (for search_phase_execution_exception: goes into root_cause and caused_by)
    pub inner: Option<Box<EsError>>,
    /// raised while the request was read, before any shard ran: reported as it is, not as a failed shard
    pub at_request: bool,
    /// the key of the request body the error is about, and whether Elasticsearch points at its value or at
    /// the key itself: the place becomes `line` / `col` once the body is known (`EsError::place`)
    pub at: Option<Box<(String, bool)>>,
    /// a document parsing error: the field and the value that failed, placed in the document's text once
    /// it is known (`EsError::fill_doc`)
    pub doc_at: Option<Box<(String, J)>>,
    /// `inner` is the cause of this error, which is placed where its cause is (`EsError::wrapped`)
    pub wrap: bool,
}

pub type EsResult<T> = Result<T, EsError>;

/// Marks in the reasons of a document parsing error, replaced by `EsError::fill_doc`: where the parser
/// stands, where the failed value starts, the document's id.
pub const DOC_POS: &str = "\u{1}pos";
pub const DOC_START: &str = "\u{1}start";
pub const DOC_ID: &str = "\u{1}id";
/// line and column right after the failed value, the document's text as the JSON parser quotes it
pub const DOC_AFTER_LINE: &str = "\u{1}aline";
pub const DOC_AFTER_COL: &str = "\u{1}acol";
pub const DOC_RAW: &str = "\u{1}raw";
/// line and column of where the parser stands, as numbers (`line` / `col` of a cause)
pub const DOC_LINE: &str = "\u{1}line";
/// `<mark>N;`: column N of the failed value's own text, as a column of the document (line 1)
pub const DOC_SHIFT: &str = "\u{1}shift";
pub const DOC_COL: &str = "\u{1}col";

/// `line` / `col` filled in as text become numbers.
fn numbers(extra: &mut [(String, J)]) {
    for (k, v) in extra.iter_mut() {
        if k == "line" || k == "col" {
            if let Some(n) = v.as_str().and_then(|s| s.parse::<u64>().ok()) {
                *v = json!(n);
            }
        }
    }
}

fn fill_json(v: &mut J, fill: &dyn Fn(&mut String)) {
    match v {
        J::String(s) => fill(s),
        J::Object(o) => {
            o.values_mut().for_each(|x| fill_json(x, fill));
            for k in ["line", "col"] {
                if let Some(n) = o.get(k).and_then(|x| x.as_str()).and_then(|s| s.parse::<u64>().ok()) {
                    o.insert(k.into(), json!(n));
                }
            }
        }
        J::Array(a) => a.iter_mut().for_each(|x| fill_json(x, fill)),
        _ => {}
    }
}

impl EsError {
    pub fn new(status: u16, typ: &str, reason: impl Into<String>) -> Self {
        EsError {
            status,
            typ: typ.into(),
            reason: reason.into(),
            extra: vec![],
            inner: None,
            at_request: false,
            at: None,
            doc_at: None,
            wrap: false,
        }
    }
    /// `[line:col] what` caused by a parsing error `e`, at the same place (a field of an object that failed
    /// to parse). Errors that are not about the request's text stay as they are.
    pub fn wrapped(e: EsError, what: &str) -> Self {
        if !(e.wrap || e.at.is_some() || matches!(e.typ.as_str(), "parsing_exception" | "x_content_parse_exception")) {
            return e;
        }
        let mut w = Self::x_content(format!("[{{pos}}] {what}"));
        w.extra.push(("caused_by".into(), J::Object(e.cause())));
        w.inner = Some(Box::new(e));
        w.wrap = true;
        w
    }
    /// `line:col` of where this error is placed, once it is.
    pub fn pos(&self) -> Option<String> {
        let get = |k: &str| self.extra.iter().find(|(x, _)| x == k).and_then(|(_, v)| v.as_u64());
        if let (Some(l), Some(c)) = (get("line"), get("col")) {
            return Some(format!("{l}:{c}"));
        }
        let r = self.reason.strip_prefix('[')?;
        let (p, _) = r.split_once(']')?;
        (p.contains(':') && !p.contains('{')).then(|| p.to_string())
    }
    /// The error of a document whose field `path` of type `typ` cannot take `value`, for the reason `cause`.
    pub fn doc_field(path: &str, typ: &str, value: &J, cause: EsError) -> Self {
        Self::doc_field_shown(path, typ, value, &crate::docpos::preview(value), cause)
    }
    /// As `doc_field`, the value previewed as `shown` (as the field's parser read it).
    pub fn doc_field_shown(path: &str, typ: &str, value: &J, shown: &str, cause: EsError) -> Self {
        let mut e = Self::document_parsing(format!(
            "[{DOC_POS}] failed to parse field [{path}] of type [{typ}] in document with id '{DOC_ID}'. \
             Preview of field's value: '{shown}'"
        ));
        e.extra.push(("caused_by".into(), J::Object(cause.cause())));
        e.doc_at = Some(Box::new((path.to_string(), value.clone())));
        e
    }
    /// An error of the JSON parser (Jackson) while a value was read: `[line:col] msg` with the place in the
    /// document's text, caused by the parser's own exception of type `inner`.
    pub fn jackson(inner: &str, msg: &str) -> Self {
        let tail =
            format!("{msg}\n at [Source: (byte[])\"{DOC_RAW}\"; line: {DOC_AFTER_LINE}, column: {DOC_AFTER_COL}]");
        let mut e = Self::x_content(format!("[{DOC_AFTER_LINE}:{DOC_AFTER_COL}] {tail}"));
        e.extra
            .push(("caused_by".into(), json!({"type": inner, "reason": tail})));
        e
    }
    /// Puts the place of the failed value in the document's text `raw` and the document's `id` into a
    /// document parsing error (see `doc_field`).
    pub fn fill_doc(&mut self, raw: Option<&[u8]>, id: &str) {
        let Some(at) = self.doc_at.take() else { return };
        let (end, start, after) =
            raw.and_then(|r| crate::docpos::locate3(r, &at.0, &at.1))
                .unwrap_or(((1, 1), (1, 1), (1, 1)));
        // (Jackson quotes at most 500 bytes of its source)
        let text = raw.map(|r| String::from_utf8_lossy(r).into_owned()).unwrap_or_default();
        let quoted = if text.len() > 500 {
            let mut cut = 500;
            while !text.is_char_boundary(cut) {
                cut -= 1;
            }
            format!("{}\"[truncated {} bytes]", &text[..cut], text.len() - cut)
        } else {
            text
        };
        let fill = |s: &mut String| {
            while let Some(i) = s.find(DOC_SHIFT) {
                let rest = &s[i + DOC_SHIFT.len()..];
                let Some(j) = rest.find(';') else { break };
                let n: usize = rest[..j].parse().unwrap_or(1);
                let col = start.1 + n - 1;
                *s = format!("{}{col}{}", &s[..i], &rest[j + 1..]);
            }
            if s.contains(DOC_RAW) {
                *s = s.replace(DOC_RAW, &quoted);
            }
            *s = s
                .replace(DOC_LINE, &end.0.to_string())
                .replace(DOC_COL, &end.1.to_string())
                .replace(DOC_AFTER_LINE, &after.0.to_string())
                .replace(DOC_AFTER_COL, &after.1.to_string())
                .replace(DOC_POS, &format!("{}:{}", end.0, end.1))
                .replace(DOC_START, &format!("{}:{}", start.0, start.1))
                .replace(DOC_ID, id);
        };
        fill(&mut self.reason);
        for (_, v) in self.extra.iter_mut() {
            fill_json(v, &fill);
        }
        numbers(&mut self.extra);
        if let Some(i) = self.inner.as_mut() {
            fill(&mut i.reason);
            for (_, v) in i.extra.iter_mut() {
                fill_json(v, &fill);
            }
            numbers(&mut i.extra);
        }
    }
    /// The error is about the value of `key` in the request body.
    pub fn at_value(mut self, key: &str) -> Self {
        self.at = Some(Box::new((key.to_string(), true)));
        self
    }
    /// The error is about the key itself.
    pub fn at_key(mut self, key: &str) -> Self {
        self.at = Some(Box::new((key.to_string(), false)));
        self
    }
    /// Puts `line` and `col` of the key the error is about, found in the body (the first place `"key"` is a
    /// key there); `{pos}` in the reason of a cause becomes `line:col`.
    pub fn place(&mut self, body: &[u8]) {
        // a wrapper is placed where its cause is, or at a place of its own
        if self.wrap && self.at.is_some() {
            let own = self.at.take().and_then(|b| crate::error::position(body, &b.0, b.1));
            if let Some(i) = self.inner.as_mut() {
                i.place(body);
                let pos = own
                    .map(|(l, c)| format!("{l}:{c}"))
                    .or_else(|| i.pos())
                    .unwrap_or_else(|| "1:1".into());
                self.reason = self.reason.replace("{pos}", &pos);
                let cause = i.cause();
                if let Some(c) = self.extra.iter_mut().find(|(k, _)| k == "caused_by") {
                    c.1 = J::Object(cause);
                }
            }
            return;
        }
        let Some((key, value)) = self.at.take().map(|b| *b) else {
            if let Some(i) = self.inner.as_mut() {
                i.place(body);
                if self.wrap {
                    let pos = i.pos().unwrap_or_else(|| "1:1".into());
                    self.reason = self.reason.replace("{pos}", &pos);
                    let cause = i.cause();
                    if let Some(c) = self.extra.iter_mut().find(|(k, _)| k == "caused_by") {
                        c.1 = J::Object(cause);
                    }
                }
            }
            return;
        };
        let Some((line, col)) = crate::error::position(body, &key, value) else {
            return;
        };
        let pos = format!("{line}:{col}");
        for (_, v) in self.extra.iter_mut() {
            if let Some(J::String(r)) = v.get_mut("reason") {
                *r = r.replace("{pos}", &pos);
            }
        }
        // (a parser exception carries its place in the message only)
        if self.typ == "x_content_parse_exception" {
            self.reason = self.reason.replace("{pos}", &pos);
            return;
        }
        // (before the cause, as Elasticsearch prints them)
        let at = self
            .extra
            .iter()
            .position(|(k, _)| k == "caused_by")
            .unwrap_or(self.extra.len());
        self.extra.insert(at, ("col".into(), json!(col)));
        self.extra.insert(at, ("line".into(), json!(line)));
    }
    /// An `illegal_argument_exception` Elasticsearch raises while it reads the request.
    pub fn request(reason: impl Into<String>) -> Self {
        let mut e = Self::illegal(reason);
        e.at_request = true;
        e
    }
    pub fn illegal(reason: impl Into<String>) -> Self {
        Self::new(400, "illegal_argument_exception", reason)
    }
    pub fn parsing(reason: impl Into<String>) -> Self {
        Self::new(400, "parsing_exception", reason)
    }
    pub fn x_content(reason: impl Into<String>) -> Self {
        Self::new(400, "x_content_parse_exception", reason)
    }
    pub fn mapper_parsing(reason: impl Into<String>) -> Self {
        Self::new(400, "mapper_parsing_exception", reason)
    }
    pub fn document_parsing(reason: impl Into<String>) -> Self {
        Self::new(400, "document_parsing_exception", reason)
    }
    pub fn unsupported(what: impl Into<String>) -> Self {
        Self::new(
            400,
            "illegal_argument_exception",
            format!("not supported by this server: {}", what.into()),
        )
    }
    pub fn index_not_found(index: &str) -> Self {
        let mut e = Self::new(404, "index_not_found_exception", format!("no such index [{index}]"));
        e.extra = vec![
            ("resource.type".into(), json!("index_or_alias")),
            ("resource.id".into(), json!(index)),
            ("index_uuid".into(), json!("_na_")),
            ("index".into(), json!(index)),
        ];
        e
    }
    pub fn exists(index: &str, uuid: &str) -> Self {
        let mut e = Self::new(
            400,
            "resource_already_exists_exception",
            format!("index [{index}/{uuid}] already exists"),
        );
        e.extra = vec![("index_uuid".into(), json!(uuid)), ("index".into(), json!(index))];
        e
    }
    /// Shard execution error as ES returns it: search_phase_execution_exception "all shards failed".
    pub fn shard_failure(inner: EsError, index: &str) -> EsError {
        let status = inner.status;
        let mut e = EsError::new(status, "search_phase_execution_exception", "all shards failed");
        let cause = inner.cause();
        e.extra = vec![
            ("phase".into(), J::String("query".into())),
            ("grouped".into(), J::Bool(true)),
            (
                "failed_shards".into(),
                json!([{"shard": 0, "index": index, "node": "ryntar-0", "reason": J::Object(cause.clone())}]),
            ),
        ];
        // Elasticsearch names the cause of the first failed shard, unless it is one of its own exceptions; a
        // Java exception is reported once more inside itself
        match inner.typ.as_str() {
            "query_shard_exception" | "mapper_parsing_exception" => {}
            "illegal_argument_exception" if !cause.contains_key("caused_by") => {
                let mut outer = cause.clone();
                outer.insert("caused_by".into(), J::Object(cause));
                e.extra.push(("caused_by".into(), J::Object(outer)));
            }
            _ => e.extra.push(("caused_by".into(), J::Object(cause))),
        }
        e.inner = Some(Box::new(inner));
        e
    }

    pub(crate) fn cause(&self) -> serde_json::Map<String, J> {
        let mut cause = serde_json::Map::new();
        cause.insert("type".into(), J::String(self.typ.clone()));
        cause.insert("reason".into(), J::String(self.reason.clone()));
        for (k, v) in &self.extra {
            cause.insert(k.clone(), v.clone());
        }
        cause
    }

    pub fn to_json(&self) -> J {
        if self.doc_at.is_some() {
            let mut e = self.clone();
            e.fill_doc(None, "");
            return e.to_json();
        }
        let cause = self.cause();
        // (a root cause is printed without its own cause)
        // (the root of wrapped errors is the innermost one)
        let mut deepest = self;
        while deepest.wrap {
            match &deepest.inner {
                Some(i) => deepest = i,
                None => break,
            }
        }
        let mut root = match (&self.inner, std::ptr::eq(deepest, self)) {
            (_, false) => deepest.cause(),
            (Some(i), true) => i.cause(),
            (None, true) => cause.clone(),
        };
        root.remove("caused_by");
        // (top-level-only details of a request failure)
        root.remove("failure_store");
        let mut top = serde_json::Map::new();
        top.insert("root_cause".into(), J::Array(vec![J::Object(root)]));
        top.extend(cause);
        json!({"error": J::Object(top), "status": self.status})
    }
}

impl From<cdb_common::Error> for EsError {
    fn from(e: cdb_common::Error) -> Self {
        use cdb_common::Error as E;
        match e {
            E::MemoryExceeded { .. } => EsError::new(
                429,
                "circuit_breaking_exception",
                format!("[parent] Data too large: {e}"),
            ),
            E::InvalidArgument(m) => EsError::illegal(m),
            E::Unsupported(m) => EsError::unsupported(m),
            E::NotFound(m) => EsError::new(404, "resource_not_found_exception", m),
            other => EsError::new(500, "exception", other.to_string()),
        }
    }
}

/// Line and column (from 1) of the first `"key":` of a JSON body, or of the value after it.
pub fn position(body: &[u8], key: &str, value: bool) -> Option<(usize, usize)> {
    let quoted = format!("\"{key}\"");
    let q = quoted.as_bytes();
    let mut from = 0;
    loop {
        let at = from + body[from..].windows(q.len()).position(|w| w == q)?;
        let mut end = at + q.len();
        while end < body.len() && body[end].is_ascii_whitespace() {
            end += 1;
        }
        if body.get(end) != Some(&b':') {
            from = at + 1;
            continue;
        }
        let mut target = at;
        if value {
            end += 1;
            while end < body.len() && body[end].is_ascii_whitespace() {
                end += 1;
            }
            target = end;
        }
        let before = &body[..target];
        let line = 1 + before.iter().filter(|b| **b == b'\n').count();
        let col = 1 + target - before.iter().rposition(|b| *b == b'\n').map_or(0, |p| p + 1);
        return Some((line, col));
    }
}
