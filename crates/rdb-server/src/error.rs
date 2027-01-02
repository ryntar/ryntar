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
    /// the key of the request body the error is about, and what Elasticsearch points at: the place becomes
    /// `line` / `col` once the body is known (`EsError::place`)
    pub at: Option<Box<(String, Spot)>>,
    /// a document parsing error: the field and the value that failed, placed in the document's text once
    /// it is known (`EsError::fill_doc`)
    pub doc_at: Option<Box<(String, J)>>,
    /// `inner` is the cause of this error, which is placed where its cause is (`EsError::wrapped`)
    pub wrap: bool,
}

/// The place of an error, seen from a key of the request body.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Spot {
    /// the key itself
    Key,
    /// the start of its value
    Value,
    /// the last character of its value, an object
    End,
    /// the start of its value, the key being the one right after that of a sibling
    Beside,
    /// the `n`th closing brace after its value: the end of an object around it
    Close(u8),
}

pub type EsResult<T> = Result<T, EsError>;

/// Marks in the reasons of a document parsing error, replaced by `EsError::fill_doc`: where the parser
/// stands, where the failed value starts, the document's id.
pub const DOC_POS: &str = "\u{1}pos";
/// where the name of the failed value starts
pub const DOC_KEY: &str = "\u{1}key";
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

/// The marks replaced in one text of an error; its own are a handful.
const MOST_MARKS: usize = 64;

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

/// The errors an answer consists of besides what was done (the items of a bulk). They have to have their place before
/// anything is done, and the text of one may be of any size: a script says what it wants to, and a message may name what
/// it is about. So they are whole up to a sum, and shortened beyond that.
pub struct KeptErrors(usize);

impl KeptErrors {
    pub fn new() -> KeptErrors {
        KeptErrors(match crate::memgov::GOV.ceiling() {
            0 => 16 << 20,
            c => (c / 128).clamp(1 << 20, 16 << 20),
        })
    }

    pub fn keep(&mut self, e: EsError) -> EsError {
        let n = e.heap();
        if n <= self.0 {
            self.0 -= n;
            return e;
        }
        e.shortened()
    }
}

impl EsError {
    /// About how many bytes it holds.
    fn heap(&self) -> usize {
        let more = |l: &[(String, J)]| {
            l.iter()
                .map(|(k, v)| 96 + k.len() + crate::util::json_heap(v))
                .sum::<usize>()
        };
        self.typ.len()
            + self.reason.len()
            + more(&self.extra)
            + self
                .doc_at
                .as_ref()
                .map_or(0, |d| d.0.len() + crate::util::json_heap(&d.1))
            + self.inner.as_ref().map_or(0, |i| 256 + i.heap())
    }

    /// What it says in a few hundred bytes.
    fn shortened(&self) -> EsError {
        let reason = crate::util::shortened(&self.reason).into_owned();
        EsError::new(self.status, &crate::util::shortened(&self.typ), reason)
    }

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
    /// `e` as the reason why something larger failed.
    pub(crate) fn because(status: u16, typ: &str, why: String, e: EsError) -> EsError {
        let mut out = EsError::new(status, typ, why);
        out.extra.push(("caused_by".into(), J::Object(e.cause())));
        out.inner = Some(Box::new(e));
        out
    }

    pub fn wrapped(e: EsError, what: &str) -> Self {
        if !(e.wrap || e.at.is_some() || matches!(e.typ.as_str(), "parsing_exception" | "x_content_parse_exception")) {
            return e;
        }
        let mut w = Self::x_content(format!("[{{pos}}] {what}"));
        w.extra.push(("caused_by".into(), J::Object(e.cause())));
        // (that a field is unknown is said once its value was read)
        if let Some((k, Spot::Key)) = e.at.as_deref().filter(|_| e.reason.contains("] unknown field [")) {
            w.at = Some(Box::new((k.clone(), Spot::Value)));
        }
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
        let (end, start, after, key) =
            raw.and_then(|r| crate::docpos::locate3(r, &at.0, &at.1))
                .unwrap_or(((1, 1), (1, 1), (1, 1), (1, 1)));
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
        let marks: [(&str, &str); 9] = [
            (DOC_RAW, &quoted),
            (DOC_LINE, &end.0.to_string()),
            (DOC_COL, &end.1.to_string()),
            (DOC_AFTER_LINE, &after.0.to_string()),
            (DOC_AFTER_COL, &after.1.to_string()),
            (DOC_POS, &format!("{}:{}", end.0, end.1)),
            (DOC_START, &format!("{}:{}", start.0, start.1)),
            (DOC_KEY, &format!("{}:{}", key.0, key.1)),
            (DOC_ID, id),
        ];
        let fill = |s: &mut String| {
            if !s.contains('\u{1}') {
                return;
            }
            let mut out = String::with_capacity(s.len() + quoted.len());
            let mut rest = s.as_str();
            // (the text quotes the value: what looks like a mark in it is replaced as well, but not without end)
            let mut left = MOST_MARKS;
            while let Some(i) = rest.find('\u{1}').filter(|_| left > 0) {
                out.push_str(&rest[..i]);
                rest = &rest[i..];
                left -= 1;
                if let Some((n, after)) = rest.strip_prefix(DOC_SHIFT).and_then(|r| r.split_once(';')) {
                    let n: usize = n.parse().unwrap_or(1);
                    out.push_str(&start.1.saturating_add(n).saturating_sub(1).to_string());
                    rest = after;
                } else if let Some((m, with)) = marks.iter().find(|(m, _)| rest.starts_with(m)) {
                    out.push_str(with);
                    rest = &rest[m.len()..];
                } else {
                    out.push('\u{1}');
                    rest = &rest[1..];
                }
            }
            out.push_str(rest);
            *s = out;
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
        self.at = Some(Box::new((key.to_string(), Spot::Value)));
        self
    }
    /// The error is about the object at `path` as a whole: the parser stands at its closing brace.
    pub fn at_end(mut self, path: &[&str]) -> Self {
        self.at = Some(Box::new((path.join("\0"), Spot::End)));
        self
    }
    /// The error is about the last key of `path`, which stands right after the value of the one before it.
    pub fn at_beside(mut self, path: &[&str]) -> Self {
        self.at = Some(Box::new((path.join("\0"), Spot::Beside)));
        self
    }
    /// The error with its place looked for inside the value of `outer`, when it is about `key` or something in
    /// it; otherwise the error as it is.
    pub fn at_under(mut self, key: &str, outer: &str) -> Result<Self, Self> {
        fn put(e: &mut EsError, key: &str, outer: &str) -> bool {
            let own = match &mut e.at {
                Some(at) if at.0.split('\0').next() == Some(key) => {
                    at.0 = format!("{outer}\0{}", at.0);
                    true
                }
                _ => false,
            };
            let below = e.inner.as_deref_mut().is_some_and(|i| put(i, key, outer));
            own || below
        }
        match put(&mut self, key, outer) {
            true => Ok(self),
            false => Err(self),
        }
    }
    /// The error is about the key itself.
    /// At the end of the object `n` levels around the value of the last key of `path`.
    pub fn at_close(mut self, path: &[&str], n: u8) -> Self {
        self.at = Some(Box::new((path.join("\0"), Spot::Close(n))));
        self
    }

    pub fn at_key(mut self, key: &str) -> Self {
        self.at = Some(Box::new((key.to_string(), Spot::Key)));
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
        let Some((key, spot)) = self.at.take().map(|b| *b) else {
            if let Some(i) = self.inner.as_mut() {
                let was = J::Object(i.cause());
                i.place(body);
                // (the copy of the cause that is shown has the place too)
                if let Some(c) = self.extra.iter_mut().find(|(k, v)| k == "caused_by" && *v == was) {
                    c.1 = J::Object(i.cause());
                }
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
        // (a request rewritten on its way here may not show the key)
        let (line, col) = crate::error::position(body, &key, spot).unwrap_or((1, 1));
        let pos = format!("{line}:{col}");
        for (_, v) in self.extra.iter_mut() {
            if let Some(J::String(r)) = v.get_mut("reason") {
                *r = r.replace("{pos}", &pos);
            }
        }
        // (a parser exception carries its place in the message only)
        if self.typ == "x_content_parse_exception" || self.reason.contains("{pos}") {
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
    /// An object without a query where `key` is to have one.
    pub(crate) fn empty_clause(key: &str) -> Self {
        let mut e = Self::illegal("query malformed, empty clause found at [{pos}]");
        e.at = Some(Box::new((key.to_string(), Spot::End)));
        e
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
    pub fn index_closed(index: &str, uuid: &str) -> Self {
        let mut e = Self::new(400, "index_closed_exception", "closed");
        e.extra = vec![("index_uuid".into(), json!(uuid)), ("index".into(), json!(index))];
        e
    }
    /// Some requests tell of a closed index as of a block.
    pub fn closed_is_a_block(self) -> Self {
        let name = self
            .extra
            .iter()
            .find(|(k, _)| k == "index")
            .and_then(|(_, v)| v.as_str());
        match name.filter(|_| self.typ == "index_closed_exception") {
            Some(name) => Self::new(
                403,
                "cluster_block_exception",
                format!("index [{name}] blocked by: [FORBIDDEN/4/index closed];"),
            ),
            None => self,
        }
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
                json!([{"shard": 0, "index": index, "node": crate::obs::node_id(), "reason": J::Object(cause.clone())}]),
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

    /// An error of the reduce of a search, after all shards answered.
    pub fn reduce_failure(cause: EsError) -> EsError {
        let mut e = EsError::new(cause.status, "search_phase_execution_exception", "");
        e.extra = vec![
            ("phase".into(), J::String("fetch".into())),
            ("grouped".into(), J::Bool(true)),
            ("failed_shards".into(), json!([])),
            ("caused_by".into(), J::Object(cause.cause())),
        ];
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
            // (a script that ended by an exception of Elasticsearch has that one as its root)
            (Some(i), true) if i.typ == "script_exception" => i.inner.as_ref().unwrap_or(i).cause(),
            (Some(i), true) => i.cause(),
            (None, true) => cause.clone(),
        };
        // (the failed shards of a search are grouped by index: each group is a root cause)
        let groups = match self.extra.iter().find(|(k, _)| k == "failed_shards") {
            Some((_, J::Array(a))) if a.len() > 1 => a.as_slice(),
            _ => &[],
        };
        root.remove("caused_by");
        // (top-level-only details of a request failure)
        root.remove("failure_store");
        let mut top = serde_json::Map::new();
        // (no shard failed: the reduce did)
        let no_shard = |(k, v): &(String, J)| k == "failed_shards" && v.as_array().is_some_and(|a| a.is_empty());
        let roots = match groups {
            [] if self.extra.iter().any(no_shard) => Vec::new(),
            [] => vec![J::Object(root)],
            _ => {
                let root = |g: &J| {
                    let mut r = g["reason"].clone();
                    if let Some(r) = r.as_object_mut() {
                        r.remove("caused_by");
                    }
                    r
                };
                groups.iter().map(root).collect()
            }
        };
        top.insert("root_cause".into(), J::Array(roots));
        top.extend(cause);
        json!({"error": J::Object(top), "status": self.status})
    }
}

impl From<rdb_common::Error> for EsError {
    fn from(e: rdb_common::Error) -> Self {
        use rdb_common::Error as E;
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

/// Line and column (from 1, in bytes) of the first `"key":` of a JSON body, or of the value after it. The
/// key may be written with escapes; text inside string values is not looked at. Keys that lead to it can stand
/// before it, joined with `\0`.
pub fn position(body: &[u8], key: &str, spot: Spot) -> Option<(usize, usize)> {
    let (path, last) = key.rsplit_once('\0').unwrap_or(("", key));
    if spot == Spot::Beside {
        let target = beside(body, path, last)?;
        return Some(line_col(body, target));
    }
    let mut parts = path.split('\0').filter(|k| !k.is_empty());
    let from = parts.try_fold(0, |from, k| Some(key_at(body, from, k)?.1))?;
    let (at, start) = key_at(body, from, last)?;
    let target = match spot {
        Spot::Key => at,
        Spot::Value => start,
        Spot::End => start + value_text(&body[from..], last)?.len().checked_sub(1)?,
        Spot::Beside => return None,
        Spot::Close(n) => {
            let mut i = start + value_text(&body[from..], last)?.len();
            for k in 0..n {
                i += body[i..].iter().take_while(|b| b.is_ascii_whitespace()).count();
                if body.get(i) != Some(&b'}') {
                    return None;
                }
                if k + 1 < n {
                    i += 1;
                }
            }
            i
        }
    };
    Some(line_col(body, target))
}

/// Where the value of `last` is in the first object `outer` that has the key `first` and then `last` (`path` is the
/// two joined with `\0`), or in the first one that starts with `last` (`path` is `outer` alone).
fn beside(body: &[u8], path: &str, last: &str) -> Option<usize> {
    let blanks = |i: usize| i + body[i..].iter().take_while(|b| b.is_ascii_whitespace()).count();
    let (outer, first) = path.split_once('\0').unwrap_or((path, ""));
    // the value of `last` when that key stands at `at`
    let here = |at: usize| {
        let quoted = body.get(at) == Some(&b'"');
        // (the text of one key: the search does not go on behind it)
        let end = quoted.then(|| {
            let mut i = at + 1;
            while i < body.len() && body[i] != b'"' {
                i += 1 + usize::from(body[i] == b'\\');
            }
            let i = blanks((i + 1).min(body.len()));
            blanks((i + 1).min(body.len()))
        })?;
        // (one byte of the value: `key_at` wants the colon only)
        let (found, value) = key_at(&body[..end], at, last)?;
        (found == at).then_some(value)
    };
    let mut from = 0;
    if first.is_empty() {
        loop {
            from = key_at(body, from, outer)?.1;
            match here(blanks(from + 1)) {
                Some(value) if body[from] == b'{' => return Some(value),
                _ => {}
            }
        }
    }
    // the values of each `first` behind an `outer`
    let mut starts = Vec::new();
    // the last `first` that was looked at
    let mut seen = 0;
    while let Some((_, value)) = key_at(body, from, outer) {
        from = value;
        if from < seen {
            // (the next one is that one again)
            continue;
        }
        // (none from here on: none for a later `outer` either)
        let Some((at, start)) = key_at(body, from, first) else {
            break;
        };
        seen = at + 1;
        starts.push(start);
    }
    ends(body, &starts).into_iter().find_map(|end| {
        let next = blanks(end);
        (body.get(next) == Some(&b',')).then(|| here(blanks(next + 1)))?
    })
}

pub(crate) fn line_col(body: &[u8], target: usize) -> (usize, usize) {
    let before = &body[..target];
    let line = 1 + before.iter().filter(|b| **b == b'\n').count();
    let col = 1 + target - before.iter().rposition(|b| *b == b'\n').map_or(0, |p| p + 1);
    (line, col)
}

/// Where the values end that begin at `starts` (ascending), which may lie in one another: one walk over the body.
fn ends(body: &[u8], starts: &[usize]) -> Vec<usize> {
    let mut out = vec![body.len(); starts.len()];
    let mut next = 0;
    // for each bracket that is open, which value began with it
    let mut open: Vec<Option<usize>> = Vec::new();
    let mut i = starts.first().copied().unwrap_or(body.len());
    while i < body.len() {
        let mine = (starts.get(next) == Some(&i)).then_some(next);
        next += usize::from(mine.is_some());
        let ended = match body[i] {
            b'{' | b'[' => {
                open.push(mine);
                i += 1;
                continue;
            }
            b'}' | b']' => {
                i += 1;
                open.pop().flatten()
            }
            b'"' => {
                i += 1;
                while i < body.len() && body[i] != b'"' {
                    i += 1 + usize::from(body[i] == b'\\');
                }
                i = (i + 1).min(body.len());
                mine
            }
            _ if mine.is_some() => {
                let rest = body[i..].iter();
                i += rest.take_while(|b| !b",]} \t\r\n".contains(b)).count();
                mine
            }
            _ => {
                i += 1;
                None
            }
        };
        if let Some(v) = ended {
            out[v] = i;
        }
    }
    out
}

/// The text of the value of the first `"key":` of a JSON document, as it is written there.
pub fn value_text<'a>(body: &'a [u8], key: &str) -> Option<&'a str> {
    let start = key_at(body, 0, key)?.1;
    let mut values = crate::jsonin::reader(&body[start..]).into_iter::<serde::de::IgnoredAny>();
    values.next()?.ok()?;
    std::str::from_utf8(&body[start..start + values.byte_offset()]).ok()
}

/// Where the first `"key":` after byte `from` is, and where its value is.
fn key_at(body: &[u8], from: usize, key: &str) -> Option<(usize, usize)> {
    let blanks = |mut i: usize| {
        while i < body.len() && body[i].is_ascii_whitespace() {
            i += 1;
        }
        i
    };
    let mut i = from;
    while i < body.len() {
        if body[i] != b'"' {
            i += 1;
            continue;
        }
        let at = i;
        i += 1;
        let mut escaped = false;
        while *body.get(i)? != b'"' {
            if body[i] == b'\\' {
                escaped = true;
                i += 1;
            }
            i += 1;
        }
        i += 1;
        let colon = blanks(i);
        if body.get(colon) != Some(&b':') {
            continue;
        }
        let same = match escaped {
            false => &body[at + 1..i - 1] == key.as_bytes(),
            true => crate::jsonin::from_slice::<String>(&body[at..i]).is_ok_and(|k| k == key),
        };
        if same {
            return Some((at, blanks(colon + 1)));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn places_of_keys() {
        let body = b"{\"a\": \"\\\"k\\\": 1\",\n \"\\u006b\" : {\"\\ud83d\\ude00\":1}}";
        assert_eq!(position(body, "k", Spot::Key), Some((2, 2)));
        assert_eq!(position(body, "k", Spot::Value), Some((2, 13)));
        assert_eq!(position(body, "\u{1F600}", Spot::Value), Some((2, 29)));
        assert_eq!(position(body, "x", Spot::Value), None);
        assert_eq!(position(b"{\"a", "a", Spot::Value), None);
        let body = br#"{"prefix": {"a": {"boost": 1}}, "x": {"prefix": {"a": {"boost": 1} , "boost": 2}}}"#;
        assert_eq!(position(body, "prefix\0a\0boost", Spot::Beside), Some((1, 79)));
        assert_eq!(position(body, "prefix\0b\0boost", Spot::Beside), None);
        assert_eq!(position(body, "prefix\0boost", Spot::Beside), None);
        assert_eq!(position(body, "x\0prefix", Spot::Beside), Some((1, 49)));
        assert_eq!(position(body, "x\0prefix\0a\0boost", Spot::Close(1)), Some((1, 66)));
        // (as Elasticsearch 9.5.7 placed `pre_tags are set but post_tags are not set`)
        let body = br#"{"_source": false, "query": {"match": {"t": "smile"}}, "highlight": {"pre_tags": ["<\ud83d\ude00>"], "fields": {"t": {}}}}"#;
        assert_eq!(position(body, "highlight", Spot::End), Some((1, 121)));
        assert_eq!(position(body, "highlight\0fields\0t", Spot::End), Some((1, 119)));
        // (`Unknown aggregation type [xyz]`, `Missing definition for aggregation [a]`)
        let body = br#"{"size": 0, "aggs": {"xyz": {"xyz": {}}}}"#;
        assert_eq!(position(body, "xyz\0xyz", Spot::Value), Some((1, 37)));
        assert_eq!(
            position(br#"{"size": 0, "aggs": {"a": {}}}"#, "a", Spot::End),
            Some((1, 28))
        );
    }

    /// An error about a key the body does not show (a rewritten request) is placed at its start.
    #[test]
    fn no_place_found() {
        let mut e = EsError::parsing("unknown query [x]").at_value("x");
        e.extra
            .push(("caused_by".into(), json!({"reason": "[{pos}] unknown field [x]"})));
        // (a cause of an error that is no wrapper is shown with its place too)
        let cause = EsError::x_content("[{pos}] unknown field [x]").at_value("x");
        let mut outer = EsError::because(400, "validation_exception", "no".into(), cause);
        outer.place(br#"{"x": 1}"#);
        assert_eq!(
            outer.to_json()["error"]["caused_by"]["reason"],
            "[1:7] unknown field [x]"
        );
        e.place(b"{}");
        let j = e.to_json();
        assert_eq!(j["error"]["line"], 1);
        assert_eq!(j["error"]["caused_by"]["reason"], "[1:1] unknown field [x]");
    }
}

#[test]
fn the_place_beside_a_key_is_found_in_one_pass() {
    let at = |b: &str, k: &str| position(b.as_bytes(), k, Spot::Beside);
    let b = r#"{"q":{"terms":{"a":[1]},"terms":{"zz":[1], "yy":7}}}"#;
    assert_eq!(at(b, "terms\0zz\0yy"), Some((1, 1 + b.find('7').expect("7"))));
    let b = r#"{"terms" : { "yy" : 7}}"#;
    assert_eq!(at(b, "terms\0yy"), Some((1, 1 + b.find('7').expect("7"))));
    assert_eq!(at(b, "terms\0zz\0yy"), None);
    let many = format!(
        "[{}{}]",
        r#"{"terms":{"a":[1]}},"#.repeat(200_000),
        r#"{"terms":{"zz":[1],"yy":7}}"#
    );
    let t = std::time::Instant::now();
    assert!(at(&many, "terms\0zz\0yy").is_some());
    let b = r#"{"terms":{"zz": {"terms":{"zz":"a\"}" ,"n":1}}, "yy" :7}}"#;
    assert_eq!(at(b, "terms\0zz\0yy"), Some((1, 1 + b.find('7').expect("7"))));
    assert_eq!(at(r#"{"terms":{"zz":12.5 , "yy":7}}"#, "terms\0zz\0yy"), Some((1, 28)));
    // (values in one another are not read once for each)
    let tail = "1,".repeat(2_000_000);
    let deep = format!(
        "[{}[{tail}1]{},{}]",
        r#"{"terms":{"zz":"#.repeat(50),
        "}}".repeat(50),
        r#"{"terms":{"zz":[1],"yy":7}}"#
    );
    let of = |b: &str| {
        let t = std::time::Instant::now();
        assert!(at(b, "terms\0zz\0yy").is_some());
        t.elapsed()
    };
    let flat = format!(r#"[{{"terms":{{"zz":[{tail}1]}}}},{{"terms":{{"zz":[1],"yy":7}}}}]"#);
    let (one, fifty) = (of(&flat), of(&deep));
    assert!(
        fifty < one * 10 + std::time::Duration::from_millis(50),
        "{one:?} {fifty:?}"
    );
    assert!(t.elapsed().as_secs() < 20, "{:?}", t.elapsed());
}
