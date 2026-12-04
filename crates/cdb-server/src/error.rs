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
    pub at: Option<(String, bool)>,
}

pub type EsResult<T> = Result<T, EsError>;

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
        }
    }
    /// The error is about the value of `key` in the request body.
    pub fn at_value(mut self, key: &str) -> Self {
        self.at = Some((key.to_string(), true));
        self
    }
    /// The error is about the key itself.
    pub fn at_key(mut self, key: &str) -> Self {
        self.at = Some((key.to_string(), false));
        self
    }
    /// Puts `line` and `col` of the key the error is about, found in the body (the first place `"key"` is a
    /// key there); `{pos}` in the reason of a cause becomes `line:col`.
    pub fn place(&mut self, body: &[u8]) {
        let Some((key, value)) = self.at.take() else {
            if let Some(i) = self.inner.as_mut() {
                i.place(body);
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
        let cause = self.cause();
        // (a root cause is printed without its own cause)
        let mut root = match &self.inner {
            Some(i) => i.cause(),
            None => cause.clone(),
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
