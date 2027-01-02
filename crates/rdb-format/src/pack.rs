//! Packs: the part files of a segment (value, text and geo indexes, multi-valued columns, ids, vectors) in one
//! file `{base}.pack` instead of a file each, so that a shard of many segments and fields does not hold
//! thousands of files. A member keeps its bytes as they were, at an offset aligned to 4096 so that readers
//! that cast the bytes of a mapping see the same alignment as in a file of its own.
//!
//! Layout: `members… | directory | directory offset u64 | magic`. The directory is `count u32`, then per
//! member `suffix length u16 | suffix | offset u64 | length u64`.
//!
//! [`PackFs`] wraps a storage: a path `{base}.{suffix}` with no file of its own is read from the pack of
//! `{base}` when the pack has it. Files written after the pack (a text index built on first use) stay files
//! of their own; a member and a file of the same name do not occur together for long, and the file wins.
use crate::storage::{Append, Mapped, ReadAt, Storage, StorageWrite};
use rdb_common::sync::{Arc, RwLock};
use rdb_common::{Error, Result};
use std::collections::HashMap;

const MAGIC: &[u8; 8] = b"RPCK0001";
/// Before the CRC-32 of the directory, after its last entry.
const CRC_MARK: &[u8] = b"CRC1";
const ALIGN: u64 = 4096;
pub const EXT: &str = "pack";

/// The members of a pack: suffix → (offset, length).
type Dir = HashMap<String, (u64, u64)>;

fn split(path: &str) -> Option<(&str, &str)> {
    let slash = path.rfind('/').map_or(0, |i| i + 1);
    let dot = path[slash..].find('.')? + slash;
    Some((&path[..dot], &path[dot + 1..]))
}

fn corrupt(path: &str, what: &str) -> Error {
    Error::corrupt(format!("{path}: {what}"))
}

fn parse_dir(path: &str, b: &[u8]) -> Result<Dir> {
    if b.len() < 16 || &b[b.len() - 8..] != MAGIC {
        return Err(corrupt(path, "not a pack"));
    }
    let at = u64::from_le_bytes(b[b.len() - 16..b.len() - 8].try_into().unwrap_or_default()) as usize;
    let mut d = b
        .get(at..b.len() - 16)
        .ok_or_else(|| corrupt(path, "directory out of the file"))?;
    let mut take = |n: usize| -> Result<&[u8]> {
        if d.len() < n {
            return Err(corrupt(path, "directory cut short"));
        }
        let (a, rest) = d.split_at(n);
        d = rest;
        Ok(a)
    };
    let count = u32::from_le_bytes(take(4)?.try_into().unwrap_or_default()) as usize;
    // (an entry takes 18 bytes at least)
    if count > (b.len() - 16 - at) / 18 {
        return Err(corrupt(path, "number of members"));
    }
    let mut dir = Dir::with_capacity(count);
    for _ in 0..count {
        let n = u16::from_le_bytes(take(2)?.try_into().unwrap_or_default()) as usize;
        let name = std::str::from_utf8(take(n)?)
            .map_err(|_| corrupt(path, "member name"))?
            .to_string();
        let off = u64::from_le_bytes(take(8)?.try_into().unwrap_or_default());
        let len = u64::from_le_bytes(take(8)?.try_into().unwrap_or_default());
        if off.checked_add(len).is_none_or(|e| e > at as u64) {
            return Err(corrupt(path, "member out of the file"));
        }
        dir.insert(name, (off, len));
    }
    // (packs of versions before 1.3 end here, and those versions do not look at what follows)
    if let Some(crc) = d.strip_prefix(CRC_MARK) {
        let whole = &b[at..b.len() - 16 - d.len()];
        if crc != crc32fast::hash(whole).to_le_bytes() {
            return Err(corrupt(path, "directory checksum"));
        }
    } else if !d.is_empty() {
        // (a number of members that is too small)
        return Err(corrupt(path, "something after the last member"));
    }
    Ok(dir)
}

/// The most bytes of a member read at once.
const PIECE: u64 = 4 << 20;

/// A file written through it is summed on its way: its length and its CRC-32.
struct Summed {
    w: Box<dyn StorageWrite>,
    len: u64,
    crc: crc32fast::Hasher,
}

impl Summed {
    fn write_all(&mut self, b: &[u8]) -> Result<()> {
        self.crc.update(b);
        self.len += b.len() as u64;
        self.w.write_all(b)
    }
}

/// Writes `{base}.pack` from the files `{base}.{suffix}` of `suffixes` that exist, then deletes them; the
/// length and the CRC-32 of the pack, if there is one (one file alone stays as it is). Through a temporary file and a rename: a pack is whole or absent. The files may be written
/// without making them durable ([`Storage::create_scratch`]): a file that stays alone is written anew.
pub fn write_pack(st: &dyn Storage, base: &str, suffixes: &[String]) -> Result<Option<(u64, u32)>> {
    let mut members: Vec<(&String, u64)> = Vec::new();
    for s in suffixes {
        let p = format!("{base}.{s}");
        if st.exists(&p)? {
            members.push((s, st.size(&p)?));
        }
    }
    let summed = |p: &str| -> Result<Summed> {
        Ok(Summed {
            w: st.create(p)?,
            len: 0,
            crc: crc32fast::Hasher::new(),
        })
    };
    // (piece by piece: a member may be larger than the memory there is)
    // (opened for this alone: a storage keeps the files open it is asked to read from, and there may be thousands)
    let copy = |p: &str, len: u64, w: &mut Summed| -> Result<()> {
        let own = st.open_read(p)?;
        let mut off = 0;
        while off < len {
            let n = (len - off).min(PIECE);
            let piece = match &own {
                Some(f) => f.read_at(off, n as usize)?,
                None => st.read_at(p, off, n as usize)?,
            };
            w.write_all(&piece)?;
            off += n;
        }
        Ok(())
    };
    if let [(s, len)] = members[..] {
        let path = format!("{base}.{s}");
        let tmp = format!("{path}.tmp");
        let mut w = summed(&tmp)?;
        copy(&path, len, &mut w)?;
        w.w.finish()?;
        st.rename_unsynced(&tmp, &path)?;
    }
    if members.len() < 2 {
        return Ok(None);
    }
    let path = format!("{base}.{EXT}");
    let tmp = format!("{path}.tmp");
    let mut w = summed(&tmp)?;
    let mut at = 0u64;
    let mut dir = Vec::new();
    dir.extend_from_slice(&(members.len() as u32).to_le_bytes());
    let zeros = vec![0u8; ALIGN as usize];
    for (s, len) in &members {
        let pad = (ALIGN - at % ALIGN) % ALIGN;
        w.write_all(&zeros[..pad as usize])?;
        at += pad;
        copy(&format!("{base}.{s}"), *len, &mut w)?;
        dir.extend_from_slice(&(s.len() as u16).to_le_bytes());
        dir.extend_from_slice(s.as_bytes());
        dir.extend_from_slice(&at.to_le_bytes());
        dir.extend_from_slice(&len.to_le_bytes());
        at += len;
    }
    let crc = crc32fast::hash(&dir);
    dir.extend_from_slice(CRC_MARK);
    dir.extend_from_slice(&crc.to_le_bytes());
    w.write_all(&dir)?;
    w.write_all(&at.to_le_bytes())?;
    w.write_all(MAGIC)?;
    w.w.finish()?;
    st.rename_unsynced(&tmp, &path)?;
    for (s, _) in &members {
        st.delete(&format!("{base}.{s}"))?;
    }
    Ok(Some((w.len, w.crc.finalize())))
}

/// A member of a mapped pack.
struct Slice {
    m: Arc<dyn Mapped>,
    off: usize,
    len: usize,
}

impl Mapped for Slice {
    fn failed(&self) -> bool {
        self.m.failed()
    }
    fn bytes(&self) -> &[u8] {
        &self.m.bytes()[self.off..self.off + self.len]
    }
    fn will_need(&self, off: usize, len: usize) {
        self.m.will_need(self.off + off, len.min(self.len.saturating_sub(off)));
    }
}

struct SliceRead {
    r: Arc<dyn ReadAt>,
    off: u64,
    len: u64,
}

impl ReadAt for SliceRead {
    fn read_at(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        if offset.checked_add(len as u64).is_none_or(|end| end > self.len) {
            return Err(Error::corrupt("read past the end of a pack member"));
        }
        self.r.read_at(self.off + offset, len)
    }
}

/// A mapped pack with its directory.
type Pack = Arc<(Arc<dyn Mapped>, Dir)>;
/// A member: the mapping of its pack, its offset and its length.
type Member = (Arc<dyn Mapped>, u64, u64);

/// A storage that reads the members of packs as files of their own (see the module).
pub struct PackFs<S: Storage> {
    inner: S,
    packs: RwLock<Known>,
}

#[derive(Default)]
struct Known {
    /// base → its pack (mapped, with its directory); None: the base has no pack.
    of: HashMap<String, Option<Pack>>,
    /// Counts what was forgotten: what was read from the storage before is not kept after.
    forgotten: u64,
}

impl<S: Storage> PackFs<S> {
    pub fn new(inner: S) -> PackFs<S> {
        PackFs {
            inner,
            packs: RwLock::default(),
        }
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// Before a change of the file, so that nobody is given what goes, and after it, so that nothing stays of
    /// what a reader saw in between.
    fn forget(&self, path: &str) {
        if let Some((base, ext)) = split(path) {
            // (a segment goes with its meta file: what is known of its base goes too)
            if ext == EXT || ext == "pack.tmp" || ext == "meta" {
                crate::faults::forget(std::path::Path::new(&format!("{base}.{EXT}")));
                let mut packs = self.packs.write().unwrap_or_else(|p| p.into_inner());
                packs.of.remove(base);
                packs.forgotten += 1;
            }
        }
    }

    fn changing<R>(&self, paths: &[&str], change: impl FnOnce() -> R) -> R {
        paths.iter().for_each(|p| self.forget(p));
        let r = change();
        paths.iter().for_each(|p| self.forget(p));
        r
    }

    /// The pack member of `path`: (the pack's mapping, offset, length); None when it is no member.
    fn member(&self, path: &str) -> Result<Option<Member>> {
        let Some((base, suffix)) = split(path) else {
            return Ok(None);
        };
        if suffix == EXT || suffix.ends_with(".tmp") {
            return Ok(None);
        }
        let pack = self.pack_of(base)?;
        Ok(pack.and_then(|p| p.1.get(suffix).map(|&(o, l)| (p.0.clone(), o, l))))
    }

    /// The pack of a segment.
    fn pack_of(&self, base: &str) -> Result<Option<Pack>> {
        let (known, forgotten) = {
            let packs = self.packs.read().unwrap_or_else(|p| p.into_inner());
            (packs.of.get(base).cloned(), packs.forgotten)
        };
        let pack = match known {
            Some(p) => p,
            None => {
                let pp = format!("{base}.{EXT}");
                let p = if self.inner.exists(&pp)? {
                    let m = self.inner.map(&pp)?;
                    let dir =
                        parse_dir(&pp, m.bytes()).inspect_err(|_| crate::faults::note(std::path::Path::new(&pp)))?;
                    Some(Arc::new((m, dir)))
                } else {
                    None
                };
                // (a base without files is none, and nothing would remove it here)
                if p.is_some() || self.inner.exists(&format!("{base}.meta"))? {
                    let mut packs = self.packs.write().unwrap_or_else(|p| p.into_inner());
                    if packs.forgotten == forgotten {
                        packs.of.insert(base.to_string(), p.clone());
                    }
                }
                p
            }
        };
        Ok(pack)
    }

    /// `path` is a file of its own: it wins over a member of the same name.
    fn own(&self, path: &str) -> Result<bool> {
        self.inner.exists(path)
    }
}

impl<S: Storage> Storage for PackFs<S> {
    fn sync(&self, path: &str) -> Result<()> {
        self.inner.sync(path)
    }
    fn append(&self, path: &str) -> Result<Box<dyn Append>> {
        self.inner.append(path)
    }
    fn open_read(&self, path: &str) -> Result<Option<Arc<dyn ReadAt>>> {
        if !self.own(path)? {
            if let Some((_, off, len)) = self.member(path)? {
                let pp = format!("{}.{EXT}", split(path).map_or(path, |x| x.0));
                if let Some(r) = self.inner.open_read(&pp)? {
                    return Ok(Some(Arc::new(SliceRead { r, off, len })));
                }
            }
        }
        self.inner.open_read(path)
    }
    fn read_at(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        if !self.own(path)? {
            if let Some((m, off, l)) = self.member(path)? {
                if offset.checked_add(len as u64).is_none_or(|e| e > l) {
                    return Err(corrupt(path, "read past the end"));
                }
                let a = (off + offset) as usize;
                let out = m.bytes()[a..a + len].to_vec();
                if m.failed() {
                    return Err(corrupt(path, "a part of it cannot be read from the disk"));
                }
                return Ok(out);
            }
        }
        self.inner.read_at(path, offset, len)
    }
    /// A file of its own as the storage reads one: in one go, as another may take its place meanwhile.
    fn read_all(&self, path: &str) -> Result<Vec<u8>> {
        if !self.own(path)? {
            if let Some((_, _, len)) = self.member(path)? {
                return self.read_at(path, 0, len as usize);
            }
        }
        self.inner.read_all(path)
    }
    fn map(&self, path: &str) -> Result<Arc<dyn Mapped>> {
        if !self.own(path)? {
            if let Some((m, off, len)) = self.member(path)? {
                return Ok(Arc::new(Slice {
                    m,
                    off: off as usize,
                    len: len as usize,
                }));
            }
        }
        self.inner.map(path)
    }
    fn size(&self, path: &str) -> Result<u64> {
        if !self.own(path)? {
            if let Some((_, _, len)) = self.member(path)? {
                return Ok(len);
            }
        }
        self.inner.size(path)
    }
    fn exists(&self, path: &str) -> Result<bool> {
        Ok(self.own(path)? || self.member(path)?.is_some())
    }
    fn create(&self, path: &str) -> Result<Box<dyn StorageWrite>> {
        self.forget(path);
        self.inner.create(path)
    }
    fn create_small(&self, path: &str) -> Result<Box<dyn StorageWrite>> {
        self.forget(path);
        self.inner.create_small(path)
    }
    fn create_scratch(&self, path: &str) -> Result<Box<dyn StorageWrite>> {
        self.inner.create_scratch(path)
    }
    fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.changing(&[from, to], || self.inner.rename(from, to))
    }
    fn rename_unsynced(&self, from: &str, to: &str) -> Result<()> {
        self.changing(&[from, to], || self.inner.rename_unsynced(from, to))
    }
    /// A member is deleted with its pack: deleting it alone deletes only a file of its own.
    fn delete(&self, path: &str) -> Result<()> {
        self.changing(&[path], || {
            if !self.own(path)? && self.member(path)?.is_some() {
                return Ok(());
            }
            self.inner.delete(path)
        })
    }
    fn list(&self, dir: &str) -> Result<Vec<String>> {
        self.inner.list(dir)
    }
    fn remove_empty(&self, dir: &str) {
        self.inner.remove_empty(dir)
    }
    fn packs(&self) -> bool {
        true
    }
    fn packed(&self, base: &str) -> Result<Vec<String>> {
        Ok(self
            .pack_of(base)?
            .map_or(Vec::new(), |p| p.1.keys().cloned().collect()))
    }
    fn lock_exclusive(&self, path: &str) -> Result<Box<dyn std::any::Any + Send + Sync>> {
        self.inner.lock_exclusive(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::MemStorage;

    #[test]
    fn a_file_that_is_replaced_is_read_whole() {
        /// Another file takes its place whenever its size is asked for.
        struct Changing(MemStorage);
        impl Storage for Changing {
            fn read_at(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
                self.0.read_at(path, offset, len)
            }
            fn read_all(&self, path: &str) -> Result<Vec<u8>> {
                self.0.read_all(path)
            }
            fn size(&self, path: &str) -> Result<u64> {
                let n = self.0.size(path)?;
                self.0.put(path, &vec![1; n as usize + 10])?;
                Ok(n)
            }
            fn exists(&self, path: &str) -> Result<bool> {
                self.0.exists(path)
            }
            fn create(&self, path: &str) -> Result<Box<dyn StorageWrite>> {
                self.0.create(path)
            }
            fn rename(&self, from: &str, to: &str) -> Result<()> {
                self.0.rename(from, to)
            }
            fn delete(&self, path: &str) -> Result<()> {
                self.0.delete(path)
            }
            fn list(&self, dir: &str) -> Result<Vec<String>> {
                self.0.list(dir)
            }
        }
        let st = PackFs::new(Changing(MemStorage::default()));
        st.put("server.id", b"old").unwrap();
        assert_eq!(st.read_all("server.id").unwrap(), b"old");
    }

    #[test]
    fn members_read_as_files_and_go_with_their_pack() {
        let st = PackFs::new(MemStorage::default());
        st.put("d/seg-1.vx3", &[1u8; 5000]).unwrap();
        st.put("d/seg-1.tx2c", b"text").unwrap();
        st.put("d/seg-1.seg", b"core").unwrap();
        let sum = write_pack(&st, "d/seg-1", &["vx3".into(), "tx2c".into(), "gx1".into()]).unwrap();
        let pack = st.inner().read_all("d/seg-1.pack").unwrap();
        assert_eq!(sum, Some((pack.len() as u64, crc32fast::hash(&pack))));
        assert!(st.inner().exists("d/seg-1.pack").unwrap());
        assert!(!st.inner().exists("d/seg-1.vx3").unwrap());
        assert_eq!(st.map("d/seg-1.vx3").unwrap().bytes(), &[1u8; 5000][..]);
        assert_eq!(st.read_all("d/seg-1.tx2c").unwrap(), b"text");
        assert_eq!(st.size("d/seg-1.tx2c").unwrap(), 4);
        let mut members = st.packed("d/seg-1").unwrap();
        members.sort();
        assert_eq!(members, ["tx2c", "vx3"]);
        assert!(st.exists("d/seg-1.vx3").unwrap() && !st.exists("d/seg-1.gx1").unwrap());
        assert_eq!(st.read_all("d/seg-1.seg").unwrap(), b"core");
        // (a member starts at a multiple of 4096 in the pack)
        let m = st.member("d/seg-1.tx2c").unwrap().unwrap();
        assert_eq!(m.1 % ALIGN, 0);
        // a file written later wins over a member of the same name
        st.put("d/seg-1.tx2c", b"newer").unwrap();
        assert_eq!(st.read_all("d/seg-1.tx2c").unwrap(), b"newer");
        st.delete("d/seg-1.tx2c").unwrap();
        assert_eq!(st.read_all("d/seg-1.tx2c").unwrap(), b"text");
        // deleting a member alone leaves the pack; deleting the pack takes the members
        st.delete("d/seg-1.vx3").unwrap();
        assert!(st.exists("d/seg-1.vx3").unwrap());
        st.delete("d/seg-1.pack").unwrap();
        assert!(!st.exists("d/seg-1.vx3").unwrap());
    }

    /// Reads a member of the base while its files are deleted.
    struct Meddling {
        st: MemStorage,
        with: std::sync::OnceLock<std::sync::Weak<PackFs<Arc<Meddling>>>>,
    }
    impl Storage for Arc<Meddling> {
        fn append(&self, path: &str) -> Result<Box<dyn Append>> {
            self.st.append(path)
        }
        fn read_at(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
            self.st.read_at(path, offset, len)
        }
        fn size(&self, path: &str) -> Result<u64> {
            self.st.size(path)
        }
        fn exists(&self, path: &str) -> Result<bool> {
            self.st.exists(path)
        }
        fn create(&self, path: &str) -> Result<Box<dyn StorageWrite>> {
            self.st.create(path)
        }
        fn rename(&self, from: &str, to: &str) -> Result<()> {
            self.st.rename(from, to)
        }
        fn delete(&self, path: &str) -> Result<()> {
            if let Some(p) = self.with.get().and_then(|w| w.upgrade()) {
                p.exists("d/seg-3.vx3")?;
            }
            self.st.delete(path)
        }
        fn list(&self, dir: &str) -> Result<Vec<String>> {
            self.st.list(dir)
        }
    }

    #[test]
    fn nothing_is_kept_of_a_base_read_while_it_went() {
        let inner = Arc::new(Meddling {
            st: MemStorage::default(),
            with: Default::default(),
        });
        let st = Arc::new(PackFs::new(inner.clone()));
        for s in ["vx3", "tx2c", "meta"] {
            st.put(&format!("d/seg-3.{s}"), b"bytes").unwrap();
        }
        write_pack(&*st, "d/seg-3", &["vx3".into(), "tx2c".into()]).unwrap();
        let _ = inner.with.set(Arc::downgrade(&st));
        st.delete("d/seg-3.pack").unwrap();
        assert!(!st.exists("d/seg-3.vx3").unwrap(), "a member of a pack that is gone");
        st.delete("d/seg-3.meta").unwrap();
        assert!(!st.exists("d/seg-3.vx3").unwrap());
        assert!(st.packs.read().unwrap().of.is_empty(), "an entry nobody will remove");
    }

    #[test]
    fn a_damaged_pack_is_an_error() {
        let st = PackFs::new(MemStorage::default());
        st.put("d/seg-2.pack", b"not a pack at all").unwrap();
        assert!(st.map("d/seg-2.vx1").is_err());
    }
}

#[cfg(test)]
mod dir_tests {
    use super::*;

    fn pack(crc: bool) -> Vec<u8> {
        let mut b = vec![7u8; 10];
        let mut dir = 1u32.to_le_bytes().to_vec();
        dir.extend_from_slice(&3u16.to_le_bytes());
        dir.extend_from_slice(b"seg");
        dir.extend_from_slice(&2u64.to_le_bytes());
        dir.extend_from_slice(&5u64.to_le_bytes());
        let sum = crc32fast::hash(&dir).to_le_bytes();
        b.extend_from_slice(&dir);
        if crc {
            b.extend_from_slice(CRC_MARK);
            b.extend_from_slice(&sum);
        }
        b.extend_from_slice(&10u64.to_le_bytes());
        b.extend_from_slice(MAGIC);
        b
    }

    #[test]
    fn a_damaged_directory_is_refused() {
        for crc in [false, true] {
            assert_eq!(parse_dir("p", &pack(crc)).unwrap()["seg"], (2, 5));
        }
        let mut b = pack(true);
        b[10 + 4 + 2 + 3] = 1; // the offset, still inside the file
        assert!(parse_dir("p", &b).is_err());
        let mut b = pack(false);
        b[10..14].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(parse_dir("p", &b).is_err());
    }
}
