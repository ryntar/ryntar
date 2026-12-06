//! `_id` and (version, seq_no) of the rows of a segment, kept in a file of their own (`{base}.ids`) rather than
//! in memory: a node with hundreds of millions of documents would otherwise hold ~200 bytes per document on the
//! heap (the ids, a map id → row and the versions), far past its memory limit. Only a sparse index of the id
//! hashes stays in memory (8 bytes per [`STRIDE`] rows); a lookup reads one block of the sorted hash table.
//!
//! File layout (little endian):
//! `magic u32 | rows u32 | vers: rows × (version u64, seq_no u64) | offs: (rows + 1) × u64 | id bytes |`
//! `lookup: rows × (hash u64, row u32), sorted | sparse: ceil(rows / STRIDE) × hash u64`
use crate::error::{EsError, EsResult};
use cdb_common::log::{Level, Module};
use cdb_format::storage::Storage;
use std::collections::HashMap;
use std::sync::Arc;

const MAGIC: u32 = 0x5344_4952; // "RIDS"
const STRIDE: usize = 64;
const ENTRY: usize = 12;

/// 64-bit FNV-1a: stable across versions (it is written into files).
pub fn id_hash(id: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in id.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

fn io(e: impl std::fmt::Display) -> EsError {
    EsError::new(500, "exception", format!("id table: {e}"))
}

/// Writes the id table of a segment.
pub fn write(storage: &dyn Storage, path: &str, ids: &[Box<str>], vers: &[(u64, u64)]) -> EsResult<()> {
    let rows = ids.len();
    let bytes: usize = ids.iter().map(|s| s.len()).sum();
    let mut out = Vec::with_capacity(8 + rows * (16 + 8 + ENTRY) + 8 + bytes + rows / STRIDE * 8 + 8);
    out.extend_from_slice(&MAGIC.to_le_bytes());
    out.extend_from_slice(&(rows as u32).to_le_bytes());
    for r in 0..rows {
        let (v, s) = vers.get(r).copied().unwrap_or((1, 0));
        out.extend_from_slice(&v.to_le_bytes());
        out.extend_from_slice(&s.to_le_bytes());
    }
    let mut off = 0u64;
    out.extend_from_slice(&off.to_le_bytes());
    for id in ids {
        off += id.len() as u64;
        out.extend_from_slice(&off.to_le_bytes());
    }
    for id in ids {
        out.extend_from_slice(id.as_bytes());
    }
    let mut lookup: Vec<(u64, u32)> = ids.iter().enumerate().map(|(r, id)| (id_hash(id), r as u32)).collect();
    lookup.sort_unstable();
    for (h, r) in &lookup {
        out.extend_from_slice(&h.to_le_bytes());
        out.extend_from_slice(&r.to_le_bytes());
    }
    for chunk in lookup.chunks(STRIDE) {
        out.extend_from_slice(&chunk[0].0.to_le_bytes());
    }
    let mut w = storage.create(path).map_err(io)?;
    w.write_all(&out).map_err(io)?;
    w.finish().map_err(io)?;
    Ok(())
}

pub enum IdTable {
    /// segments written before the id file existed keep the ids in their meta file
    Mem {
        ids: Vec<Box<str>>,
        vers: Vec<(u64, u64)>,
        map: HashMap<Box<str>, u32>,
    },
    File(FileIds),
}

pub struct FileIds {
    storage: Arc<dyn Storage>,
    pub path: String,
    rows: usize,
    sparse: Vec<u64>,
}

impl FileIds {
    fn vers_at(&self) -> u64 {
        8
    }
    fn offs_at(&self) -> u64 {
        8 + self.rows as u64 * 16
    }
    fn bytes_at(&self) -> u64 {
        self.offs_at() + (self.rows as u64 + 1) * 8
    }
    fn read(&self, off: u64, len: usize) -> EsResult<Vec<u8>> {
        self.storage.read_at(&self.path, off, len).map_err(io)
    }
    fn total_bytes(&self) -> EsResult<u64> {
        let b = self.read(self.offs_at() + self.rows as u64 * 8, 8)?;
        Ok(u64::from_le_bytes(b.try_into().unwrap_or_default()))
    }
    fn lookup_at(&self) -> EsResult<u64> {
        Ok(self.bytes_at() + self.total_bytes()?)
    }
}

fn u64_at(b: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(b[i..i + 8].try_into().unwrap_or_default())
}

/// Rows strictly ascending, inside the table, over a span at most a few times their number (one read of the
/// span costs less than a read per row).
fn dense_run(rows: &[u32], n: usize) -> bool {
    let (lo, hi) = (rows[0] as usize, rows[rows.len() - 1] as usize);
    hi < n && lo <= hi && hi - lo < rows.len() * 8 + 64 && rows.windows(2).all(|w| w[0] < w[1])
}

#[allow(clippy::len_without_is_empty)]
impl IdTable {
    pub fn mem(ids: Vec<Box<str>>, vers: Vec<(u64, u64)>) -> IdTable {
        let map = ids.iter().enumerate().map(|(r, s)| (s.clone(), r as u32)).collect();
        IdTable::Mem { ids, vers, map }
    }

    pub fn empty() -> IdTable {
        IdTable::mem(Vec::new(), Vec::new())
    }

    /// Opens the id file; only its header and sparse index are read.
    pub fn open(storage: Arc<dyn Storage>, path: &str) -> EsResult<IdTable> {
        let head = storage.read_at(path, 0, 8).map_err(io)?;
        if u32::from_le_bytes(head[0..4].try_into().unwrap_or_default()) != MAGIC {
            return Err(io(format!("{path}: bad magic")));
        }
        let rows = u32::from_le_bytes(head[4..8].try_into().unwrap_or_default()) as usize;
        let mut f = FileIds {
            storage,
            path: path.to_string(),
            rows,
            sparse: Vec::new(),
        };
        let n = rows.div_ceil(STRIDE);
        let at = f.lookup_at()? + (rows * ENTRY) as u64;
        let raw = f.read(at, n * 8)?;
        f.sparse = (0..n).map(|i| u64_at(&raw, i * 8)).collect();
        Ok(IdTable::File(f))
    }

    pub fn is_file(&self) -> bool {
        matches!(self, IdTable::File(_))
    }

    pub fn len(&self) -> usize {
        match self {
            IdTable::Mem { ids, .. } => ids.len(),
            IdTable::File(f) => f.rows,
        }
    }

    /// The `_id` of a row ("" if it cannot be read).
    pub fn id(&self, row: u32) -> Box<str> {
        match self {
            IdTable::Mem { ids, .. } => ids.get(row as usize).cloned().unwrap_or_default(),
            IdTable::File(f) => {
                if row as usize >= f.rows {
                    return Box::default();
                }
                let r = (|| -> EsResult<Box<str>> {
                    let o = f.read(f.offs_at() + row as u64 * 8, 16)?;
                    let (a, b) = (u64_at(&o, 0), u64_at(&o, 8));
                    let s = f.read(f.bytes_at() + a, b.saturating_sub(a) as usize)?;
                    Ok(String::from_utf8_lossy(&s).into())
                })();
                r.unwrap_or_else(|e| {
                    cdb_common::log!(Module::Core, Level::Error, "id read failed"; error = e.reason.as_str());
                    Box::default()
                })
            }
        }
    }

    /// The `_id`s of rows (as [`IdTable::id`] gives them, in the order of `rows`). Rows that ascend over a
    /// short span (a page of a `_doc` scroll, rows of one segment) are read with two reads in all instead of
    /// two per row.
    pub fn ids(&self, rows: &[u32]) -> Vec<Box<str>> {
        let IdTable::File(f) = self else {
            return rows.iter().map(|&r| self.id(r)).collect();
        };
        let (Some(&lo), Some(&hi)) = (rows.first(), rows.last()) else { return Vec::new() };
        if rows.len() < 4 || !dense_run(rows, f.rows) {
            return rows.iter().map(|&r| self.id(r)).collect();
        }
        let r = (|| -> EsResult<Vec<Box<str>>> {
            let span = (hi - lo) as usize + 1;
            let o = f.read(f.offs_at() + lo as u64 * 8, (span + 1) * 8)?;
            let off = |r: u32| u64_at(&o, (r - lo) as usize * 8);
            let base = off(lo);
            let s = f.read(f.bytes_at() + base, off(hi + 1).saturating_sub(base) as usize)?;
            Ok(rows
                .iter()
                .map(|&r| {
                    let (a, b) = ((off(r) - base) as usize, (off(r + 1) - base) as usize);
                    String::from_utf8_lossy(s.get(a..b).unwrap_or_default()).into()
                })
                .collect())
        })();
        r.unwrap_or_else(|_| rows.iter().map(|&r| self.id(r)).collect())
    }

    /// (version, seq_no) of rows, read like [`IdTable::ids`].
    pub fn vers(&self, rows: &[u32]) -> Vec<(u64, u64)> {
        let IdTable::File(f) = self else {
            return rows.iter().map(|&r| self.ver(r)).collect();
        };
        let (Some(&lo), Some(&hi)) = (rows.first(), rows.last()) else { return Vec::new() };
        if rows.len() < 4 || !dense_run(rows, f.rows) {
            return rows.iter().map(|&r| self.ver(r)).collect();
        }
        match f.read(f.vers_at() + lo as u64 * 16, (hi - lo) as usize * 16 + 16) {
            Ok(b) => rows
                .iter()
                .map(|&r| {
                    let i = (r - lo) as usize * 16;
                    (u64_at(&b, i), u64_at(&b, i + 8))
                })
                .collect(),
            Err(_) => rows.iter().map(|&r| self.ver(r)).collect(),
        }
    }

    /// (version, seq_no) of a row.
    pub fn ver(&self, row: u32) -> (u64, u64) {
        match self {
            IdTable::Mem { vers, .. } => vers.get(row as usize).copied().unwrap_or((1, 0)),
            IdTable::File(f) => {
                if row as usize >= f.rows {
                    return (1, 0);
                }
                f.read(f.vers_at() + row as u64 * 16, 16)
                    .map(|b| (u64_at(&b, 0), u64_at(&b, 8)))
                    .unwrap_or((1, 0))
            }
        }
    }

    /// The row with this `_id`.
    pub fn row_of(&self, id: &str) -> Option<u32> {
        match self {
            IdTable::Mem { map, .. } => map.get(id).copied(),
            IdTable::File(f) => {
                if f.rows == 0 {
                    return None;
                }
                let h = id_hash(id);
                // blocks whose first hash is <= h, starting from the last block that begins below h
                // (equal hashes may continue from the previous block)
                let mut b = f.sparse.partition_point(|&x| x < h).saturating_sub(1);
                let at = f.lookup_at().ok()?;
                while b < f.sparse.len() && f.sparse[b] <= h {
                    let start = b * STRIDE;
                    let n = STRIDE.min(f.rows - start);
                    let raw = f.read(at + (start * ENTRY) as u64, n * ENTRY).ok()?;
                    for i in 0..n {
                        let eh = u64_at(&raw, i * ENTRY);
                        if eh == h {
                            let row = u32::from_le_bytes(raw[i * ENTRY + 8..i * ENTRY + 12].try_into().ok()?);
                            if &*self.id(row) == id {
                                return Some(row);
                            }
                        } else if eh > h {
                            return None;
                        }
                    }
                    b += 1;
                }
                None
            }
        }
    }

    /// All ids, in row order (merges, sorting by `_id`).
    pub fn all_ids(&self) -> EsResult<Vec<Box<str>>> {
        match self {
            IdTable::Mem { ids, .. } => Ok(ids.clone()),
            IdTable::File(f) => {
                let offs = f.read(f.offs_at(), (f.rows + 1) * 8)?;
                let total = u64_at(&offs, f.rows * 8) as usize;
                let bytes = f.read(f.bytes_at(), total)?;
                Ok((0..f.rows)
                    .map(|r| {
                        let (a, b) = (u64_at(&offs, r * 8) as usize, u64_at(&offs, r * 8 + 8) as usize);
                        String::from_utf8_lossy(bytes.get(a..b).unwrap_or_default()).into()
                    })
                    .collect())
            }
        }
    }

    /// All (version, seq_no), in row order.
    pub fn all_vers(&self) -> EsResult<Vec<(u64, u64)>> {
        match self {
            IdTable::Mem { vers, .. } => Ok(vers.clone()),
            IdTable::File(f) => {
                let b = f.read(f.vers_at(), f.rows * 16)?;
                Ok((0..f.rows).map(|r| (u64_at(&b, r * 16), u64_at(&b, r * 16 + 8))).collect())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_lookup() {
        let st: Arc<dyn Storage> = Arc::new(cdb_format::storage::MemStorage::new());
        let ids: Vec<Box<str>> = (0..1000).map(|i| format!("doc-{i}").into()).collect();
        let vers: Vec<(u64, u64)> = (0..1000).map(|i| (i as u64 % 3 + 1, i as u64 * 2)).collect();
        write(&*st, "a.ids", &ids, &vers).unwrap();
        let t = IdTable::open(st.clone(), "a.ids").unwrap();
        assert_eq!(t.len(), 1000);
        for i in [0u32, 1, 63, 64, 500, 999] {
            assert_eq!(&*t.id(i), format!("doc-{i}"));
            assert_eq!(t.ver(i), (i as u64 % 3 + 1, i as u64 * 2));
            assert_eq!(t.row_of(&format!("doc-{i}")), Some(i));
        }
        assert_eq!(t.row_of("nope"), None);
        // batched reads equal the per-row ones: runs, gaps, descending and repeated rows, rows past the end
        let sets: Vec<Vec<u32>> = vec![
            (0..1000).collect(),
            (100..300).step_by(3).collect(),
            vec![5, 6, 7, 900],
            (0..10).rev().collect(),
            vec![1, 1, 2, 3, 4],
            vec![990, 995, 999, 1000, 1001],
            vec![],
        ];
        for rows in sets {
            let want: Vec<Box<str>> = rows.iter().map(|&r| t.id(r)).collect();
            assert_eq!(t.ids(&rows), want, "{rows:?}");
            let want: Vec<(u64, u64)> = rows.iter().map(|&r| t.ver(r)).collect();
            assert_eq!(t.vers(&rows), want, "{rows:?}");
        }
        assert_eq!(t.all_ids().unwrap(), ids);
        assert_eq!(t.all_vers().unwrap(), vers);
        write(&*st, "e.ids", &[], &[]).unwrap();
        let e = IdTable::open(st, "e.ids").unwrap();
        assert_eq!((e.len(), e.row_of("x")), (0, None));
    }
}
