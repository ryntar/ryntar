//! Объектное хранилище за трейтом: локальный каталог и GCS (JSON API; локально — fake-gcs-server).
//! Сбои: таймауты, повторы с экспоненциальной паузой; ошибки — `EsError` 503 `storage_exception`.
use crate::error::{EsError, EsResult};
use std::io::Read;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub trait ObjectStore: Send + Sync {
    fn put(&self, name: &str, data: &[u8]) -> EsResult<()>;
    fn get(&self, name: &str) -> EsResult<Option<Vec<u8>>>;
    fn list(&self, prefix: &str) -> EsResult<Vec<String>>;
    fn delete(&self, name: &str) -> EsResult<()>;
    fn describe(&self) -> String;
}

/// Статистика для метрик.
#[derive(Default)]
pub struct StoreStats {
    pub puts: AtomicU64,
    pub gets: AtomicU64,
    pub bytes_up: AtomicU64,
    pub bytes_down: AtomicU64,
    pub errors: AtomicU64,
    pub retries: AtomicU64,
    pub healthy: AtomicBool,
}

pub static STATS: std::sync::LazyLock<StoreStats> = std::sync::LazyLock::new(|| {
    let s = StoreStats::default();
    s.healthy.store(true, Ordering::Relaxed);
    s
});

fn unavailable(msg: impl Into<String>) -> EsError {
    EsError::new(503, "storage_exception", msg)
}

// ------------------------------------------------------------------ локальный каталог

pub struct FsStore {
    root: PathBuf,
}

impl FsStore {
    pub fn new(root: impl Into<PathBuf>) -> EsResult<Self> {
        let root = root.into();
        std::fs::create_dir_all(&root).map_err(|e| unavailable(e.to_string()))?;
        Ok(FsStore { root })
    }
}

impl ObjectStore for FsStore {
    fn put(&self, name: &str, data: &[u8]) -> EsResult<()> {
        let p = self.root.join(name);
        if let Some(d) = p.parent() {
            std::fs::create_dir_all(d).map_err(|e| unavailable(e.to_string()))?;
        }
        // атомарно: во временный файл и rename
        let tmp = p.with_extension(format!("tmp{}", crate::util::new_id()));
        std::fs::write(&tmp, data).map_err(|e| unavailable(e.to_string()))?;
        std::fs::rename(&tmp, &p).map_err(|e| unavailable(e.to_string()))?;
        STATS.puts.fetch_add(1, Ordering::Relaxed);
        STATS.bytes_up.fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(())
    }
    fn get(&self, name: &str) -> EsResult<Option<Vec<u8>>> {
        match std::fs::read(self.root.join(name)) {
            Ok(b) => {
                STATS.gets.fetch_add(1, Ordering::Relaxed);
                STATS.bytes_down.fetch_add(b.len() as u64, Ordering::Relaxed);
                Ok(Some(b))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(unavailable(e.to_string())),
        }
    }
    fn list(&self, prefix: &str) -> EsResult<Vec<String>> {
        let mut out = Vec::new();
        let base = self.root.clone();
        let mut stack = vec![base.clone()];
        while let Some(d) = stack.pop() {
            let Ok(rd) = std::fs::read_dir(&d) else { continue };
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    stack.push(p);
                } else if let Ok(rel) = p.strip_prefix(&base) {
                    let s = rel.to_string_lossy().replace('\\', "/");
                    if s.starts_with(prefix) && !s.contains(".tmp") {
                        out.push(s);
                    }
                }
            }
        }
        out.sort();
        Ok(out)
    }
    fn delete(&self, name: &str) -> EsResult<()> {
        match std::fs::remove_file(self.root.join(name)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(unavailable(e.to_string())),
        }
    }
    fn describe(&self) -> String {
        format!("fs:{}", self.root.display())
    }
}

// ------------------------------------------------------------------ GCS (JSON API)

/// Исход попытки: повторять (сеть, 429, 5xx) или нет.
enum Fail {
    Retry(String),
    Fatal(String),
}

impl From<ureq::Error> for Fail {
    fn from(e: ureq::Error) -> Self {
        match e {
            ureq::Error::Status(code, resp) if code != 429 && code < 500 => Fail::Fatal(format!("HTTP {code}: {}", resp.into_string().unwrap_or_default())),
            other => Fail::Retry(other.to_string()),
        }
    }
}

fn json_body(r: ureq::Response) -> Result<serde_json::Value, Fail> {
    let s = r.into_string().map_err(|e| Fail::Retry(e.to_string()))?;
    serde_json::from_str(&s).map_err(|e| Fail::Retry(e.to_string()))
}

pub struct GcsStore {
    base: String,
    bucket: String,
    prefix: String,
    agent: ureq::Agent,
    token: Mutex<Option<(String, Instant)>>,
    emulator: bool,
    attempts: u32,
    bucket_ok: AtomicBool,
}

fn enc(s: &str) -> String {
    let mut o = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            o.push(b as char);
        } else {
            o.push_str(&format!("%{b:02X}"));
        }
    }
    o
}

impl GcsStore {
    /// `base` — `https://storage.googleapis.com` или адрес эмулятора (`http://fake-gcs:4443`).
    pub fn new(base: &str, bucket: &str, prefix: &str) -> EsResult<Self> {
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(2))
            .timeout_read(Duration::from_secs(30))
            .timeout_write(Duration::from_secs(30))
            .max_idle_connections_per_host(16)
            .build();
        let emulator = !base.contains("googleapis.com");
        let s = GcsStore {
            base: base.trim_end_matches('/').to_string(),
            bucket: bucket.to_string(),
            prefix: prefix.trim_matches('/').to_string(),
            agent,
            token: Mutex::new(None),
            emulator,
            attempts: 6,
            bucket_ok: AtomicBool::new(!emulator),
        };
        Ok(s)
    }

    /// Эмулятору бакет создаётся явно и лениво (эмулятор может подняться позже узлов); 409 — уже есть.
    fn ensure_bucket(&self) {
        if self.bucket_ok.load(Ordering::Relaxed) {
            return;
        }
        match self.agent.post(&format!("{}/storage/v1/b?project=local", self.base)).send_string(&format!("{{\"name\":\"{}\"}}", self.bucket)) {
            Ok(_) | Err(ureq::Error::Status(409, _)) => self.bucket_ok.store(true, Ordering::Relaxed),
            Err(_) => {}
        }
    }

    fn full(&self, name: &str) -> String {
        if self.prefix.is_empty() {
            name.to_string()
        } else {
            format!("{}/{name}", self.prefix)
        }
    }

    /// Токен: GCS_TOKEN или сервер метаданных GKE (Workload Identity). Для эмулятора не нужен.
    fn auth(&self, r: ureq::Request) -> ureq::Request {
        if self.emulator {
            return r;
        }
        let mut t = self.token.lock().unwrap_or_else(|p| p.into_inner());
        if t.as_ref().is_none_or(|(_, exp)| Instant::now() > *exp) {
            let tok = std::env::var("GCS_TOKEN").ok().or_else(|| {
                let v: serde_json::Value = self
                    .agent
                    .get("http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token")
                    .set("Metadata-Flavor", "Google")
                    .call()
                    .ok()
                    .and_then(|r| json_body(r).ok())?;
                v["access_token"].as_str().map(String::from)
            });
            *t = tok.map(|k| (k, Instant::now() + Duration::from_secs(1800)));
        }
        match t.as_ref() {
            Some((k, _)) => r.set("Authorization", &format!("Bearer {k}")),
            None => r,
        }
    }

    /// Повторы: сетевые ошибки, 429 и 5xx; пауза 100 мс × 2^n (до 3,2 с).
    fn retry<T>(&self, what: &str, mut f: impl FnMut() -> Result<T, Fail>) -> EsResult<T> {
        let mut last = String::new();
        for n in 0..self.attempts {
            self.ensure_bucket();
            match f() {
                Ok(v) => {
                    STATS.healthy.store(true, Ordering::Relaxed);
                    return Ok(v);
                }
                Err(Fail::Fatal(m)) => {
                    STATS.errors.fetch_add(1, Ordering::Relaxed);
                    return Err(unavailable(format!("{what}: {m}")));
                }
                Err(Fail::Retry(e)) => {
                    last = e;
                    STATS.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(100 << n.min(5)));
                }
            }
        }
        STATS.errors.fetch_add(1, Ordering::Relaxed);
        STATS.healthy.store(false, Ordering::Relaxed);
        Err(unavailable(format!("{what}: object storage unavailable after {} attempts: {last}", self.attempts)))
    }
}

impl ObjectStore for GcsStore {
    fn put(&self, name: &str, data: &[u8]) -> EsResult<()> {
        let url = format!("{}/upload/storage/v1/b/{}/o?uploadType=media&name={}", self.base, self.bucket, enc(&self.full(name)));
        self.retry("put", || self.auth(self.agent.post(&url)).set("Content-Type", "application/octet-stream").send_bytes(data).map_err(Fail::from))?;
        STATS.puts.fetch_add(1, Ordering::Relaxed);
        STATS.bytes_up.fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(())
    }
    fn get(&self, name: &str) -> EsResult<Option<Vec<u8>>> {
        let url = format!("{}/storage/v1/b/{}/o/{}?alt=media", self.base, self.bucket, enc(&self.full(name)));
        let r = self.retry("get", || match self.auth(self.agent.get(&url)).call() {
            Err(ureq::Error::Status(404, _)) => Ok(None),
            Ok(resp) => {
                let mut b = Vec::new();
                resp.into_reader().read_to_end(&mut b).map_err(|e| Fail::Retry(e.to_string()))?;
                Ok(Some(b))
            }
            Err(e) => Err(Fail::from(e)),
        })?;
        if let Some(b) = &r {
            STATS.gets.fetch_add(1, Ordering::Relaxed);
            STATS.bytes_down.fetch_add(b.len() as u64, Ordering::Relaxed);
        }
        Ok(r)
    }
    fn list(&self, prefix: &str) -> EsResult<Vec<String>> {
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut url = format!("{}/storage/v1/b/{}/o?prefix={}&maxResults=1000", self.base, self.bucket, enc(&self.full(prefix)));
            if let Some(t) = &token {
                url.push_str(&format!("&pageToken={}", enc(t)));
            }
            let v: serde_json::Value = self.retry("list", || json_body(self.auth(self.agent.get(&url)).call()?))?;
            for it in v["items"].as_array().into_iter().flatten() {
                if let Some(n) = it["name"].as_str() {
                    let n = if self.prefix.is_empty() { n } else { n.strip_prefix(&format!("{}/", self.prefix)).unwrap_or(n) };
                    out.push(n.to_string());
                }
            }
            token = v["nextPageToken"].as_str().map(String::from);
            if token.is_none() {
                break;
            }
        }
        out.sort();
        Ok(out)
    }
    fn delete(&self, name: &str) -> EsResult<()> {
        let url = format!("{}/storage/v1/b/{}/o/{}", self.base, self.bucket, enc(&self.full(name)));
        self.retry("delete", || match self.auth(self.agent.delete(&url)).call() {
            Ok(_) | Err(ureq::Error::Status(404, _)) => Ok(()),
            Err(e) => Err(Fail::from(e)),
        })
    }
    fn describe(&self) -> String {
        format!("gcs:{}/{}/{}", self.base, self.bucket, self.prefix)
    }
}

/// Хранилище по URL: `file:///path`, `gcs://bucket/prefix?endpoint=http://host:4443`.
pub fn open(url: &str) -> EsResult<Arc<dyn ObjectStore>> {
    if let Some(p) = url.strip_prefix("file://") {
        return Ok(Arc::new(FsStore::new(p)?));
    }
    if let Some(rest) = url.strip_prefix("gcs://") {
        let (path, q) = rest.split_once('?').unwrap_or((rest, ""));
        let (bucket, prefix) = path.split_once('/').unwrap_or((path, ""));
        let endpoint = q
            .split('&')
            .find_map(|kv| kv.strip_prefix("endpoint="))
            .map(String::from)
            .or_else(|| std::env::var("STORAGE_EMULATOR_HOST").ok().map(|h| if h.starts_with("http") { h } else { format!("http://{h}") }))
            .unwrap_or_else(|| "https://storage.googleapis.com".into());
        return Ok(Arc::new(GcsStore::new(&endpoint, bucket, prefix)?));
    }
    Err(EsError::illegal(format!("unsupported object store url [{url}]")))
}

pub fn crc(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fs_store_roundtrip() {
        let d = std::env::temp_dir().join(format!("objst-{}", crate::util::new_id()));
        let s = FsStore::new(&d).unwrap();
        s.put("a/b/c.bin", b"hello").unwrap();
        s.put("a/x.bin", b"x").unwrap();
        assert_eq!(s.get("a/b/c.bin").unwrap().unwrap(), b"hello");
        assert_eq!(s.get("nope").unwrap(), None);
        assert_eq!(s.list("a/").unwrap(), vec!["a/b/c.bin".to_string(), "a/x.bin".to_string()]);
        s.delete("a/x.bin").unwrap();
        assert_eq!(s.list("a/").unwrap().len(), 1);
        let _ = std::fs::remove_dir_all(d);
    }
}
