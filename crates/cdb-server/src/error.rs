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
        }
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
            "query_shard_exception" => {}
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

    fn cause(&self) -> serde_json::Map<String, J> {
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
