//! Small helpers: name patterns, murmur3 (routing as in ES), time, identifiers.

/// Pattern with `*` (and `?`), as in ES index and field names.
pub fn wildcard(pattern: &str, s: &str) -> bool {
    let (p, t) = (pattern.as_bytes(), s.as_bytes());
    let (mut pi, mut ti, mut star, mut mark) = (0usize, 0usize, usize::MAX, 0usize);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == b'?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == b'*' {
            star = pi;
            mark = ti;
            pi += 1;
        } else if star != usize::MAX {
            pi = star + 1;
            mark += 1;
            ti = mark;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

/// MurmurHash3 x86 32-bit (seed 0), like `StringHelper.murmurhash3_x86_32` in Lucene.
pub fn murmur3_x86_32(data: &[u8], seed: u32) -> i32 {
    let (c1, c2) = (0xcc9e2d51u32, 0x1b873593u32);
    let mut h = seed;
    let n = data.len() / 4;
    for i in 0..n {
        let mut k = u32::from_le_bytes([data[4 * i], data[4 * i + 1], data[4 * i + 2], data[4 * i + 3]]);
        k = k.wrapping_mul(c1).rotate_left(15).wrapping_mul(c2);
        h ^= k;
        h = h.rotate_left(13).wrapping_mul(5).wrapping_add(0xe6546b64);
    }
    let tail = &data[n * 4..];
    let mut k = 0u32;
    if tail.len() >= 3 {
        k ^= (tail[2] as u32) << 16;
    }
    if tail.len() >= 2 {
        k ^= (tail[1] as u32) << 8;
    }
    if !tail.is_empty() {
        k ^= tail[0] as u32;
        k = k.wrapping_mul(c1).rotate_left(15).wrapping_mul(c2);
        h ^= k;
    }
    h ^= data.len() as u32;
    h ^= h >> 16;
    h = h.wrapping_mul(0x85ebca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2ae35);
    h ^= h >> 16;
    h as i32
}

/// Default number of "routing shards" (like `MetadataCreateIndexService.calculateNumRoutingShards`).
pub fn routing_num_shards(shards: u32) -> u32 {
    // ES 9.5.7 (the test bench reference): index.number_of_routing_shards defaults to number_of_shards
    // (checked via _settings?include_defaults=true), not to the 2^k multiple of 7.x/8.x.
    shards.max(1)
}

/// Shard of a document by `_id`: murmur3 of the UTF-16 string (low byte first), as in ES.
pub fn shard_for_id(id: &str, shards: u32) -> u32 {
    if shards <= 1 {
        return 0;
    }
    let mut bytes = Vec::with_capacity(id.len() * 2);
    for u in id.encode_utf16() {
        bytes.push(u as u8);
        bytes.push((u >> 8) as u8);
    }
    let h = murmur3_x86_32(&bytes, 0);
    let rns = routing_num_shards(shards) as i32;
    let factor = rns / shards as i32;
    (h.rem_euclid(rns) / factor) as u32
}

pub fn now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

/// ES-style identifier (20 base64url characters).
pub fn new_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let t = now_ms() as u64;
    let h = cdb_common::hash::hash_u64(t ^ (seq << 20) ^ std::process::id() as u64);
    let mut bytes = Vec::with_capacity(15);
    bytes.extend_from_slice(&t.to_be_bytes()[2..]);
    bytes.extend_from_slice(&(seq as u32).to_be_bytes());
    bytes.extend_from_slice(&h.to_be_bytes()[..5]);
    const A: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(20);
    for c in bytes.chunks(3) {
        let v = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
        for k in 0..4 {
            out.push(A[((v >> (18 - 6 * k)) & 63) as usize] as char);
        }
    }
    out
}

pub fn uuid() -> String {
    new_id().chars().take(22).collect()
}

/// Parse an ES duration ("1s", "500ms", "1m"); "-1" and garbage → None.
pub fn parse_duration(s: &str) -> Option<std::time::Duration> {
    let s = s.trim();
    let pos = s.find(|c: char| !c.is_ascii_digit())?;
    let (n, u) = s.split_at(pos);
    let n: u64 = n.parse().ok()?;
    let ms = match u {
        "nanos" => return Some(std::time::Duration::from_nanos(n)),
        "micros" => return Some(std::time::Duration::from_micros(n)),
        "ms" => n,
        "s" => n * 1000,
        "m" => n * 60_000,
        "h" => n * 3_600_000,
        "d" => n * 86_400_000,
        _ => return None,
    };
    Some(std::time::Duration::from_millis(ms))
}

/// "Raw JSON" marker: a string under the `_source` key with this prefix is written into the response without quotes or parsing.
pub const RAW_MARK: &str = "\u{1}\u{2}RAW\u{3}";

/// Response serialization: like serde_json, but `_source` carrying the RAW_MARK marker is inserted as the original bytes.
pub fn to_json_bytes(v: &serde_json::Value) -> Vec<u8> {
    fn walk(v: &serde_json::Value, out: &mut Vec<u8>) {
        use serde_json::Value as J;
        match v {
            J::Object(m) => {
                out.push(b'{');
                for (i, (k, x)) in m.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    let _ = serde_json::to_writer(&mut *out, k);
                    out.push(b':');
                    match x {
                        J::String(s) if k == "_source" && s.starts_with(RAW_MARK) => {
                            out.extend_from_slice(&s.as_bytes()[RAW_MARK.len()..])
                        }
                        other => walk(other, out),
                    }
                }
                out.push(b'}');
            }
            J::Array(a) => {
                out.push(b'[');
                for (i, x) in a.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    walk(x, out);
                }
                out.push(b']');
            }
            other => {
                let _ = serde_json::to_writer(&mut *out, other);
            }
        }
    }
    let mut out = Vec::with_capacity(1024);
    walk(v, &mut out);
    out
}

/// Memory limit for concurrent indexing (analogous to ES indexing pressure): bytes of `_bulk` requests
/// in flight. A request over the budget waits up to 30 s for room, then — 429 es_rejected_execution_exception.
/// A single request larger than the budget is admitted if there are no others in flight.
pub struct Pressure {
    used: std::sync::Mutex<usize>,
    cv: std::sync::Condvar,
    pub limit: std::sync::atomic::AtomicUsize,
    pub rejected: std::sync::atomic::AtomicU64,
}

pub static PRESSURE: std::sync::LazyLock<Pressure> = std::sync::LazyLock::new(|| Pressure {
    used: std::sync::Mutex::new(0),
    cv: std::sync::Condvar::new(),
    limit: std::sync::atomic::AtomicUsize::new(512 << 20),
    rejected: std::sync::atomic::AtomicU64::new(0),
});

pub struct PressureGuard(usize);

impl Drop for PressureGuard {
    fn drop(&mut self) {
        let mut u = PRESSURE.used.lock().unwrap_or_else(|p| p.into_inner());
        *u = u.saturating_sub(self.0);
        PRESSURE.cv.notify_all();
    }
}

impl Pressure {
    pub fn acquire(&self, bytes: usize) -> Result<PressureGuard, crate::error::EsError> {
        let limit = self.limit.load(std::sync::atomic::Ordering::Relaxed);
        let end = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut u = self.used.lock().unwrap_or_else(|p| p.into_inner());
        while *u > 0 && *u + bytes > limit {
            let now = std::time::Instant::now();
            if now >= end {
                self.rejected.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Err(crate::error::EsError::new(
                    429,
                    "es_rejected_execution_exception",
                    format!("rejected execution of coordinating operation [coordinating_and_primary_bytes={}, max_coordinating_and_primary_bytes={limit}]", *u + bytes),
                ));
            }
            u = self
                .cv
                .wait_timeout(u, end - now)
                .map(|r| r.0)
                .unwrap_or_else(|p| p.into_inner().0);
        }
        *u += bytes;
        Ok(PressureGuard(bytes))
    }
    pub fn used(&self) -> usize {
        *self.used.lock().unwrap_or_else(|p| p.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn murmur_matches_reference() {
        // reference: Lucene StringHelper.murmurhash3_x86_32 for "hello" (seed 0) = 0x248bfa47
        assert_eq!(murmur3_x86_32(b"hello", 0) as u32, 0x248bfa47);
        assert_eq!(murmur3_x86_32(b"", 0), 0);
        // placement observed in ES 9.5.7 (preference=_shards:N) for an index with 3 shards
        for (id, shard) in [
            ("qo24-000000", 2),
            ("qo24-000001", 1),
            ("qo24-000002", 1),
            ("qo24-000004", 2),
            ("qo24-000007", 0),
            ("qo24-000013", 0),
        ] {
            assert_eq!(shard_for_id(id, 3), shard, "{id}");
        }
        assert!(wildcard("hedis_*", "hedis_scorecard_2024"));
        assert!(wildcard("*_2024", "hedis_scorecard_2024"));
        assert!(!wildcard("*_2024", "hedis_scorecard_2024_x"));
        assert!(wildcard("desc_*", "desc_en"));
        assert!(wildcard("*", ""));
    }
}
