//! Манифесты: список сегментов шарда и версия таблицы. Публикация новой версии — атомарная замена
//! файла-указателя `CURRENT` (замена переключению алиаса в Elasticsearch).
//!
//! ```text
//! <table>/CURRENT                         номер текущей версии таблицы
//! <table>/manifest-<V>.json               манифест таблицы: схема (как JSON), версии манифестов шардов
//! <table>/shard-<S>/manifest-<v>.json     манифест шарда: сегменты и их файлы удалений
//! <table>/shard-<S>/seg-<id>.seg          неизменяемый сегмент
//! <table>/shard-<S>/del-<id>-<v>.del      битовая карта удалённых строк сегмента (Roaring)
//! ```
use crate::storage::Storage;
use cdb_common::{Error, Result};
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
        self.rows - self.deletes.as_ref().map_or(0, |d| d.count)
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
    /// Версия манифеста каждого шарда.
    pub shard_versions: Vec<u64>,
    pub next_segment_id: u64,
    /// Схема таблицы (непрозрачный для этого слоя JSON).
    pub schema: serde_json::Value,
    /// Настройки таблицы (block_rows, сжатие и т.п.).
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

fn parse<T: for<'de> Deserialize<'de>>(bytes: &[u8], what: &str) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|e| Error::corrupt(format!("{what}: {e}")))
}

/// Текущая версия таблицы; `None` — таблицы нет (ни разу не опубликована).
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
    Ok(m)
}

pub fn write_json<T: Serialize>(storage: &dyn Storage, path: &str, v: &T) -> Result<()> {
    let b = serde_json::to_vec(v).map_err(|e| Error::invalid(format!("serialize manifest: {e}")))?;
    storage.put(path, &b)
}

/// Атомарно переключить таблицу на версию `version` (точка фиксации).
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
        let mut bad = tm.clone();
        bad.format = 99;
        write_json(&st, &table_manifest_path("t", 3), &bad).unwrap();
        assert!(matches!(read_table_manifest(&st, "t", 3), Err(Error::Unsupported(_))));
    }
}
