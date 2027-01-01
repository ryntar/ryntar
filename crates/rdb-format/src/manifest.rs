//! Manifests: the list of a shard's segments and the table version. Publishing a new version is an atomic replacement
//! of the pointer file `CURRENT` (analogous to switching an alias in Elasticsearch).
//!
//! ```text
//! <table>/CURRENT                         number of the current table version
//! <table>/manifest-<V>.json               table manifest: schema (as JSON), shard manifest versions
//! <table>/shard-<S>/manifest-<v>.json     shard manifest: segments and their deletion files
//! <table>/shard-<S>/seg-<id>.seg          immutable segment
//! <table>/shard-<S>/del-<id>-<v>.del      bitmap of deleted rows of the segment (Roaring)
//! ```
use crate::storage::Storage;
use rdb_common::{Error, Result};
use serde::{Deserialize, Serialize};

pub const MANIFEST_FORMAT: u32 = 1;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DeleteFile {
    pub file: String,
    pub count: u64,
    pub crc32: u32,
    pub bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SegmentEntry {
    pub id: u64,
    pub file: String,
    pub rows: u64,
    pub bytes: u64,
    pub crc32: u32,
    #[serde(default)]
    pub deletes: Option<DeleteFile>,
}

impl SegmentEntry {
    pub fn live_rows(&self) -> u64 {
        self.rows.saturating_sub(self.deletes.as_ref().map_or(0, |d| d.count))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Default)]
pub struct ShardManifest {
    pub format: u32,
    pub shard: u32,
    pub version: u64,
    pub segments: Vec<SegmentEntry>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TableManifest {
    pub format: u32,
    pub version: u64,
    pub num_shards: u32,
    /// Manifest version of each shard.
    pub shard_versions: Vec<u64>,
    pub next_segment_id: u64,
    /// Table schema (JSON opaque to this layer).
    pub schema: serde_json::Value,
    /// Table settings (block_rows, compression, etc.).
    #[serde(default)]
    pub options: serde_json::Value,
}

pub fn shard_dir(table: &str, shard: u32) -> String {
    format!("{table}/shard-{shard:04}")
}
pub fn shard_manifest_path(table: &str, shard: u32, version: u64) -> String {
    format!("{}/manifest-{version:08}.json", shard_dir(table, shard))
}
pub fn table_manifest_path(table: &str, version: u64) -> String {
    format!("{table}/manifest-{version:08}.json")
}
pub fn current_path(table: &str) -> String {
    format!("{table}/CURRENT")
}
pub fn segment_path(table: &str, shard: u32, id: u64) -> String {
    format!("{}/seg-{id:010}.seg", shard_dir(table, shard))
}
pub fn delete_path(table: &str, shard: u32, id: u64, version: u64) -> String {
    format!("{}/del-{id:010}-{version:08}.del", shard_dir(table, shard))
}

/// The last field of a manifest: the CRC-32 of what stands before it. (Older versions leave it out, and pass it over.)
const SUM: &str = ",\"crc32\":";

fn summed<T: Serialize>(v: &T) -> Result<Vec<u8>> {
    let mut b = serde_json::to_vec(v).map_err(|e| Error::invalid(format!("serialize manifest: {e}")))?;
    if b.len() > 2 && b.pop_if(|c| *c == b'}').is_some() {
        let sum = crc32fast::hash(&b);
        b.extend_from_slice(format!("{SUM}{sum}}}").as_bytes());
    }
    Ok(b)
}

fn parse<T: for<'de> Deserialize<'de>>(bytes: &[u8], what: &str) -> Result<T> {
    // (at most ten digits stand behind it: one further away is of a segment)
    let tail = bytes.len().saturating_sub(SUM.len() + 11);
    let at = bytes[tail..].windows(SUM.len()).rposition(|w| w == SUM.as_bytes());
    if let Some(at) = at.map(|at| tail + at) {
        let said = bytes[at + SUM.len()..].strip_suffix(b"}");
        let said = said.and_then(|s| std::str::from_utf8(s).ok()?.parse().ok());
        if said != Some(crc32fast::hash(&bytes[..at])) {
            return Err(Error::corrupt(format!("{what}: checksum mismatch")));
        }
    }
    serde_json::from_slice(bytes).map_err(|e| Error::corrupt(format!("{what}: {e}")))
}

/// Current table version; `None` — there is no table (never published).
pub fn read_current(storage: &dyn Storage, table: &str) -> Result<Option<u64>> {
    let p = current_path(table);
    if !storage.exists(&p)? {
        return Ok(None);
    }
    let b = storage.read_all(&p)?;
    let s = std::str::from_utf8(&b).map_err(|_| Error::corrupt("CURRENT is not UTF-8"))?;
    s.trim()
        .parse::<u64>()
        .map(Some)
        .map_err(|_| Error::corrupt(format!("CURRENT has invalid content '{}'", s.trim())))
}

pub fn read_table_manifest(storage: &dyn Storage, table: &str, version: u64) -> Result<TableManifest> {
    let m: TableManifest = parse(
        &storage.read_all(&table_manifest_path(table, version))?,
        "table manifest",
    )?;
    if m.format != MANIFEST_FORMAT {
        return Err(Error::Unsupported(format!(
            "table manifest format {} (supported: {MANIFEST_FORMAT})",
            m.format
        )));
    }
    if m.version != version || m.shard_versions.len() != m.num_shards as usize || m.num_shards == 0 {
        return Err(Error::corrupt("table manifest is inconsistent"));
    }
    Ok(m)
}

pub fn read_shard_manifest(storage: &dyn Storage, table: &str, shard: u32, version: u64) -> Result<ShardManifest> {
    let m: ShardManifest = parse(
        &storage.read_all(&shard_manifest_path(table, shard, version))?,
        "shard manifest",
    )?;
    if m.format != MANIFEST_FORMAT {
        return Err(Error::Unsupported(format!(
            "shard manifest format {} (supported: {MANIFEST_FORMAT})",
            m.format
        )));
    }
    if m.version != version || m.shard != shard {
        return Err(Error::corrupt("shard manifest is inconsistent"));
    }
    // (files of another table would be read here, and deleted with a merge)
    let dir = format!("{}/", shard_dir(table, shard));
    for s in &m.segments {
        let of_segment = |f: &str| {
            let name = f.strip_prefix(&dir).and_then(|n| n.strip_suffix(".del"));
            name.is_some_and(|n| n.starts_with(&format!("del-{:010}-", s.id)) && !n.contains('/'))
        };
        if s.file != segment_path(table, shard, s.id) || s.deletes.as_ref().is_some_and(|d| !of_segment(&d.file)) {
            return Err(Error::corrupt(format!(
                "shard manifest: '{}' is no file of segment {}",
                s.file, s.id
            )));
        }
    }
    Ok(m)
}

pub fn write_json<T: Serialize>(storage: &dyn Storage, path: &str, v: &T) -> Result<()> {
    storage.put(path, &summed(v)?)
}

/// The last file of a version in the directory of its shard. By a rename, which makes the entries of the
/// directory durable: those of the segments and deletion maps written before it as well.
pub fn write_shard_manifest(storage: &dyn Storage, table: &str, m: &ShardManifest) -> Result<()> {
    let b = summed(m)?;
    storage.put_atomic(&shard_manifest_path(table, m.shard, m.version), &b)
}

/// Atomically switch the table to version `version` (the commit point).
pub fn publish_current(storage: &dyn Storage, table: &str, version: u64) -> Result<()> {
    storage.put_atomic(&current_path(table), format!("{version}\n").as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::MemStorage;

    #[test]
    fn roundtrip_and_validation() {
        let st = MemStorage::new();
        assert_eq!(read_current(&st, "t").unwrap(), None);
        let sm = ShardManifest {
            format: 1,
            shard: 2,
            version: 5,
            segments: vec![SegmentEntry {
                id: 9,
                file: segment_path("t", 2, 9),
                rows: 10,
                bytes: 100,
                crc32: 7,
                deletes: Some(DeleteFile {
                    file: delete_path("t", 2, 9, 5),
                    count: 3,
                    crc32: 1,
                    bytes: 20,
                }),
            }],
        };
        write_json(&st, &shard_manifest_path("t", 2, 5), &sm).unwrap();
        assert_eq!(read_shard_manifest(&st, "t", 2, 5).unwrap(), sm);
        assert_eq!(sm.segments[0].live_rows(), 7);
        assert!(read_shard_manifest(&st, "t", 2, 6).is_err());
        let tm = TableManifest {
            format: 1,
            version: 3,
            num_shards: 3,
            shard_versions: vec![1, 1, 5],
            next_segment_id: 10,
            schema: serde_json::json!({"x": 1}),
            options: serde_json::Value::Null,
        };
        write_json(&st, &table_manifest_path("t", 3), &tm).unwrap();
        publish_current(&st, "t", 3).unwrap();
        assert_eq!(read_current(&st, "t").unwrap(), Some(3));
        assert_eq!(read_table_manifest(&st, "t", 3).unwrap(), tm);
        st.put(&table_manifest_path("t", 4), b"{not json").unwrap();
        assert!(matches!(read_table_manifest(&st, "t", 4), Err(Error::Corrupt(_))));
        st.put(&current_path("t"), b"abc").unwrap();
        assert!(read_current(&st, "t").is_err());
        // (one of an older version has no sum; what else is there counts)
        let plain = |v: &ShardManifest| serde_json::to_vec(v).unwrap();
        let p = shard_manifest_path("t", 2, 5);
        st.put(&p, &plain(&sm)).unwrap();
        assert_eq!(read_shard_manifest(&st, "t", 2, 5).unwrap(), sm);
        let mut other = sm.clone();
        other.segments[0].file = segment_path("u", 2, 9);
        st.put(&p, &plain(&other)).unwrap();
        assert!(read_shard_manifest(&st, "t", 2, 5).is_err());
        other = sm.clone();
        other.segments[0].deletes.as_mut().unwrap().file = delete_path("t", 2, 8, 5);
        st.put(&p, &plain(&other)).unwrap();
        assert!(read_shard_manifest(&st, "t", 2, 5).is_err());
        write_shard_manifest(&st, "t", &sm).unwrap();
        let good = st.read_all(&p).unwrap();
        for i in 0..good.len() {
            let mut bad = good.clone();
            bad[i] = if bad[i] == b'1' { b'2' } else { b'1' };
            st.put(&p, &bad).unwrap();
            // (without the name of the sum it is one of an older version, which says the same)
            let r = read_shard_manifest(&st, "t", 2, 5);
            assert!(r.is_err() || (r.unwrap() == sm && good.len() - i < 20), "byte {i}");
        }
        let mut bad = tm.clone();
        bad.format = 99;
        write_json(&st, &table_manifest_path("t", 3), &bad).unwrap();
        assert!(matches!(read_table_manifest(&st, "t", 3), Err(Error::Unsupported(_))));
    }
}
