use rdb_codec::compress::Compression;
use rdb_codec::Bitmap;
use rdb_common::hash::hash_u64;
use rdb_common::Result;
use rdb_format::segment::{KeywordOpts, SegmentReader, SegmentWriter, SortedKeys, WriteOpts};
use rdb_format::storage::{MemStorage, Storage, StorageWrite};
use rdb_format::{BlockCache, ColType, StrVec};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

const WORDS: [&str; 12] = [
    "clinic",
    "клиника", // multilingual test data; bytes are pinned by the golden file
    "医院",
    "病院",
    "병원",
    "عيادة",
    "מרפאה",
    "क्लिनिक",
    "คลินิก",
    "Größe",
    "niño",
    "İstanbul 🏥",
];

struct Cols {
    f: Vec<f64>,
    fv: Bitmap,
    i: Vec<i64>,
    k: StrVec,
    kv: Bitmap,
    uniq: StrVec,
    sparse: Vec<f64>,
    sv: Bitmap,
}

fn make(n: usize, seed: u64) -> Cols {
    let h = |i: usize, s: u64| hash_u64(seed ^ (i as u64) ^ (s << 40));
    Cols {
        f: (0..n).map(|i| (h(i, 1) % 100_000) as f64 / 100.0 - 300.0).collect(),
        fv: Bitmap::from_fn(n, |i| i == 0 || h(i, 2) % 5 != 0),
        i: (0..n).map(|i| (h(i, 3) % 5000) as i64 - 2500).collect(),
        k: StrVec::from_iter((0..n).map(|i| WORDS[(h(i, 4) % 12) as usize].as_bytes())),
        kv: Bitmap::from_fn(n, |i| i == 0 || h(i, 5) % 10 != 0),
        uniq: {
            let mut s = StrVec::new();
            for i in 0..n {
                s.push(format!("doc-{:08}-{}", h(i, 6) % 100_000_000, i).as_bytes());
            }
            s
        },
        sparse: (0..n).map(|i| i as f64 * 0.5).collect(),
        sv: Bitmap::from_fn(n, |i| i % 997 == 5 || i + 1 == n),
    }
}

fn write(st: &dyn Storage, path: &str, c: &Cols, opts: WriteOpts) -> Result<u64> {
    let n = c.f.len();
    let mut w = SegmentWriter::create(st, path, opts)?;
    w.write_f64(0, &c.f, Some(&c.fv))?;
    w.write_i64(1, &c.i, None)?;
    w.write_keyword(2, &c.k, Some(&c.kv), KeywordOpts::default())?;
    w.write_keyword(
        3,
        &c.uniq,
        None,
        KeywordOpts {
            inverted: None,
            bloom: true,
        },
    )?;
    w.write_f64(4, &c.sparse, Some(&c.sv))?;
    w.write_f64(5, &vec![1.0; n], Some(&Bitmap::new(n, false)))?; // completely empty
    w.write_i64(9, &c.i, Some(&c.fv))?; // "hole" in ids
    Ok(w.finish()?.bytes)
}

fn verify(seg: &SegmentReader, c: &Cols) -> Result<()> {
    let n = c.f.len();
    assert_eq!(seg.num_rows() as usize, n);
    assert!(seg.column(5)?.is_none(), "an empty column is not stored");
    assert!(seg.column(7)?.is_none());
    assert_eq!(seg.column_type(2), Some(ColType::Keyword));
    let (mf, mi, mk, mu, ms, m9) = (
        seg.column(0)?.unwrap(),
        seg.column(1)?.unwrap(),
        seg.column(2)?.unwrap(),
        seg.column(3)?.unwrap(),
        seg.column(4)?.unwrap(),
        seg.column(9)?.unwrap(),
    );
    let br = seg.block_rows();
    let (mut vf, mut vi, mut vk) = (Vec::new(), Vec::new(), Vec::new());
    for b in 0..seg.num_blocks() {
        let base = b * br;
        let blk = seg.block(&mf, b)?;
        blk.decode_f64(&mut vf)?;
        let val = blk.validity();
        let st = &mf.blocks[b];
        let mut nulls = 0;
        for r in 0..blk.rows() {
            let ok = val.as_ref().is_none_or(|v| v.get(r));
            assert_eq!(ok, c.fv.get(base + r));
            if ok {
                assert_eq!(vf[r].to_bits(), c.f[base + r].to_bits());
                assert!(f64::from_bits(st.min) <= vf[r] && vf[r] <= f64::from_bits(st.max));
            } else {
                nulls += 1;
            }
        }
        assert_eq!(nulls, st.null_count);
        seg.block(&mi, b)?.decode_i64(&mut vi)?;
        assert_eq!(&vi[..], &c.i[base..base + vi.len()]);
        let kb = seg.block(&mk, b)?;
        kb.decode_i64(&mut vk)?;
        for r in (0..kb.rows()).step_by(7) {
            match kb.get_i64(r)? {
                Some(code) => {
                    assert!(c.kv.get(base + r));
                    assert_eq!(seg.dict_get(&mk, code as u32)?, c.k.get(base + r));
                }
                None => assert!(!c.kv.get(base + r)),
            }
        }
        let sb = seg.block(&ms, b)?;
        for r in 0..sb.rows() {
            assert_eq!(sb.get_f64(r)?, c.sv.get(base + r).then(|| c.sparse[base + r]));
        }
        let b9 = seg.block(&m9, b)?;
        for r in (0..b9.rows()).step_by(13) {
            assert_eq!(b9.get_i64(r)?, c.fv.get(base + r).then(|| c.i[base + r]));
        }
    }
    // dictionary: lookup, ranks, inverted index
    let kw = mk.kw.unwrap();
    let mut sorted: Vec<&[u8]> = (0..n).filter(|i| c.kv.get(*i)).map(|i| c.k.get(i)).collect();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(kw.dict_count as usize, sorted.len());
    assert!(kw.has_inverted());
    for (code, w) in sorted.iter().enumerate() {
        assert_eq!(seg.dict_lookup(&mk, w)?, Some(code as u32));
        assert_eq!(seg.dict_rank(&mk, w, false)?, code as u32);
        assert_eq!(seg.dict_rank(&mk, w, true)?, code as u32 + 1);
        let post = seg.postings(&mk, code as u32)?.unwrap();
        let expect: Vec<u32> = (0..n)
            .filter(|i| c.kv.get(*i) && c.k.get(*i) == *w)
            .map(|i| i as u32)
            .collect();
        assert_eq!(post.iter().collect::<Vec<_>>(), expect);
    }
    assert_eq!(seg.dict_lookup(&mk, b"zzz-missing")?, None);
    assert_eq!(seg.dict_rank(&mk, b"", false)?, 0);
    assert_eq!(seg.dict_rank(&mk, &[0xff; 4], true)? as usize, sorted.len());
    // unique column: a dictionary of many chunks, bloom, no inverted index
    let ku = mu.kw.unwrap();
    assert_eq!(ku.dict_count as usize, n);
    assert!(ku.has_bloom());
    assert_eq!(ku.has_inverted(), n <= 1024);
    let ub = seg.block(&mu, 0)?;
    for r in (0..ub.rows()).step_by(31) {
        let code = ub.get_i64(r)?.unwrap() as u32;
        assert_eq!(seg.dict_get(&mu, code)?, c.uniq.get(r));
        assert_eq!(seg.dict_lookup(&mu, c.uniq.get(r))?, Some(code));
        assert_eq!(seg.bloom_may_contain(&mu, c.uniq.get(r))?, Some(true));
    }
    let fp = (0..2000)
        .filter(|i| seg.bloom_may_contain(&mu, format!("absent-{i}").as_bytes()).unwrap() == Some(true))
        .count();
    assert!(fp < 100, "bloom: {fp} false positives out of 2000");
    assert!(seg.dict_get(&mu, n as u32).is_err());
    // borrowed access: the same bytes as the copy, for every code of both dictionaries
    for col in [&mu, &mk] {
        let count = col.kw.unwrap().dict_count;
        for code in 0..count {
            let want = seg.dict_get(col, code)?;
            let e = seg.dict_entry(col, code)?;
            assert_eq!(e.bytes(), &want[..]);
            assert_eq!(&*e.clone(), &want[..]);
            assert!(seg.dict_with(col, code, |b| b == &want[..])?);
        }
        assert!(seg.dict_entry(col, count).is_err());
        assert!(seg.dict_with(col, count, |_| ()).is_err());
    }
    // many keys at once, sorted, with absent ones among them: the same codes as one lookup per key
    for (col, step) in [(&mu, 1usize), (&mu, 3), (&mu, 997), (&mk, 1), (&mk, 2)] {
        let mut keys: Vec<Vec<u8>> = vec![b"".to_vec(), b"zzz-missing".to_vec(), vec![0xff; 4]];
        let count = col.kw.unwrap().dict_count as usize;
        for code in (0..count).step_by(step) {
            let k = seg.dict_get(col, code as u32)?.to_vec();
            let mut absent = k.clone();
            absent.push(0);
            keys.push(k);
            keys.push(absent);
        }
        keys.sort_unstable();
        keys.dedup();
        let refs: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();
        let mut expect = Vec::new();
        for k in &refs {
            if let Some(code) = seg.dict_lookup(col, k)? {
                expect.push(code);
            }
        }
        assert_eq!(seg.dict_lookup_sorted(col, &refs)?, expect, "step {step}");
    }
    Ok(())
}

#[test]
fn roundtrip_all_codecs_and_block_sizes() {
    for (n, block_rows, comp) in [
        (10_000, 1024, Compression::Lz4),
        (5_000, 65536, Compression::None),
        (3_333, 256, Compression::Zstd),
        (1100, 16, Compression::Lz4),
    ] {
        let st = Arc::new(MemStorage::new());
        let c = make(n, n as u64);
        write(
            &*st,
            "t/seg",
            &c,
            WriteOpts {
                block_rows,
                compression: comp,
            },
        )
        .unwrap();
        let seg = SegmentReader::open(st.clone(), "t/seg", BlockCache::unbounded(64 << 20)).unwrap();
        assert_eq!(seg.version(), 2);
        verify(&seg, &c).unwrap();
        verify(&seg, &c).unwrap(); // second pass — from the cache
                                   // without cache
        let seg = SegmentReader::open(st, "t/seg", BlockCache::unbounded(0)).unwrap();
        verify(&seg, &c).unwrap();
    }
}

#[test]
fn empty_segment_and_writer_errors() {
    let st = Arc::new(MemStorage::new());
    let w = SegmentWriter::create(&*st, "e", WriteOpts::default()).unwrap();
    assert_eq!(w.finish().unwrap().rows, 0);
    let seg = SegmentReader::open(st.clone(), "e", BlockCache::unbounded(1 << 20)).unwrap();
    assert_eq!((seg.num_rows(), seg.num_blocks()), (0, 0));
    let mut w = SegmentWriter::create(&*st, "x", WriteOpts::default()).unwrap();
    w.write_f64(0, &[1.0, 2.0], None).unwrap();
    assert!(w.write_f64(0, &[1.0, 2.0], None).is_err(), "repeated column");
    assert!(w.write_i64(1, &[1], None).is_err(), "different number of rows");
    assert!(SegmentWriter::create(
        &*st,
        "y",
        WriteOpts {
            block_rows: 1,
            compression: Compression::None
        }
    )
    .is_err());
    assert!(SegmentReader::open(st.clone(), "missing", BlockCache::unbounded(0)).is_err());
    st.put("short", b"abc").unwrap();
    assert!(SegmentReader::open(st, "short", BlockCache::unbounded(0)).is_err());
}

/// Storage that counts read operations.
struct Counting {
    inner: MemStorage,
    reads: AtomicU64,
    bytes: AtomicU64,
}
impl Storage for Counting {
    fn read_at(&self, p: &str, o: u64, l: usize) -> Result<Vec<u8>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(l as u64, Ordering::Relaxed);
        self.inner.read_at(p, o, l)
    }
    fn size(&self, p: &str) -> Result<u64> {
        self.inner.size(p)
    }
    fn exists(&self, p: &str) -> Result<bool> {
        self.inner.exists(p)
    }
    fn create(&self, p: &str) -> Result<Box<dyn StorageWrite>> {
        self.inner.create(p)
    }
    fn rename(&self, a: &str, b: &str) -> Result<()> {
        self.inner.rename(a, b)
    }
    fn delete(&self, p: &str) -> Result<()> {
        self.inner.delete(p)
    }
    fn list(&self, d: &str) -> Result<Vec<String>> {
        self.inner.list(d)
    }
}

#[test]
fn one_column_of_2000_costs_three_reads() {
    let st = Arc::new(Counting {
        inner: MemStorage::new(),
        reads: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
    });
    let n = 20_000;
    let mut w = SegmentWriter::create(&*st, "wide", WriteOpts::default()).unwrap();
    for col in 0..2000u32 {
        let v: Vec<f64> = (0..n as u64)
            .map(|i| (hash_u64(i ^ ((col as u64) << 32)) % 10_000) as f64 / 100.0)
            .collect();
        w.write_f64(col, &v, None).unwrap();
    }
    let total = w.finish().unwrap().bytes;
    st.reads.store(0, Ordering::Relaxed);
    st.bytes.store(0, Ordering::Relaxed);
    let seg = SegmentReader::open(st.clone(), "wide", BlockCache::unbounded(64 << 20)).unwrap();
    assert_eq!(
        st.reads.load(Ordering::Relaxed),
        1,
        "open = one read (footer + catalog of 2000 columns)"
    );
    let m = seg.column(1234).unwrap().unwrap();
    let blk = seg.block(&m, 0).unwrap();
    assert_eq!(
        blk.get_f64(77).unwrap(),
        Some((hash_u64(77 ^ (1234u64 << 32)) % 10_000) as f64 / 100.0)
    );
    assert_eq!(
        st.reads.load(Ordering::Relaxed),
        3,
        "column = +1 metadata read +1 block read"
    );
    let read = st.bytes.load(Ordering::Relaxed);
    assert!(read < 120_000, "read {read} bytes out of {total}");
    // again — everything from the cache
    let m = seg.column(1234).unwrap().unwrap();
    seg.block(&m, 0).unwrap();
    assert_eq!(st.reads.load(Ordering::Relaxed), 3);
}

/// The largest block of memory a thread asked for, so that a test sees a length taken from a damaged file.
struct Largest;
thread_local!(static LARGEST: std::cell::Cell<usize> = const { std::cell::Cell::new(0) });
// SAFETY: everything is passed on to the system allocator as it came.
unsafe impl std::alloc::GlobalAlloc for Largest {
    unsafe fn alloc(&self, l: std::alloc::Layout) -> *mut u8 {
        let _ = LARGEST.try_with(|m| m.set(m.get().max(l.size())));
        // SAFETY: the caller's layout.
        unsafe { std::alloc::System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: std::alloc::Layout) {
        // SAFETY: allocated by `alloc` above with this layout.
        unsafe { std::alloc::System.dealloc(p, l) }
    }
}
#[global_allocator]
static ALLOC: Largest = Largest;

/// Where the parts of a segment file stand, to change one and make the checksums above it right again: the
/// reader then decodes what a careful attacker (a snapshot repository somebody else writes to) could have made.
mod sealed {
    use rdb_common::hash::hash_u64;

    fn u32_at(b: &[u8], at: usize) -> usize {
        u32::from_le_bytes(b[at..at + 4].try_into().unwrap()) as usize
    }
    fn u64_at(b: &[u8], at: usize) -> usize {
        u64::from_le_bytes(b[at..at + 8].try_into().unwrap()) as usize
    }
    fn seal(b: &mut [u8], (off, len): (usize, usize), crc_at: usize) {
        let crc = crc32fast::hash(&b[off..off + len]);
        b[crc_at..crc_at + 4].copy_from_slice(&crc.to_le_bytes());
    }

    /// Changes one byte in part `what` (0 the directory, 1 a column's metadata, 2 a block, 3 the index of a
    /// dictionary, 4 a chunk of it, 5 postings, 6 the Bloom filter) of the good file `b`.
    pub fn change(b: &mut [u8], what: u64, seed: u64) {
        let r = |k: u64, n: usize| (hash_u64(seed * 100 + k) % n.max(1) as u64) as usize;
        let foot = b.len() - 48;
        let (cols, dir) = (u32_at(b, foot + 16), u64_at(b, foot + 24));
        // (the last columns are the keyword ones, and only those have the parts from 3 on)
        let kw: Vec<usize> = (0..cols).filter(|c| b[dir + c * 24 + 20] == 2).collect();
        let col = if what >= 3 { kw[r(1, kw.len())] } else { r(1, cols) };
        let ent = dir + col * 24;
        let meta = (u64_at(b, ent + 8), u32_at(b, ent + 4));
        let head = meta.0 + 4;
        let is_kw = b[ent + 20] == 2;
        let entries = head + if is_kw { 52 } else { 0 };
        let flip = |b: &mut [u8], (off, len): (usize, usize)| {
            let new = [0, 1, 0x7f, 0x80, 0xff, r(4, 256) as u8][r(3, 6)];
            // (the first bytes hold the lengths and the encodings: every other change goes there)
            let within = if r(5, 2) == 0 { len.min(24) } else { len };
            b[off + r(2, within)] = new;
        };
        match what {
            0 => flip(b, (dir, cols * 24)),
            1 => flip(b, meta),
            2 => {
                let e = entries + r(6, u32_at(b, meta.0)) * 53;
                let block = (u64_at(b, e), u32_at(b, e + 8));
                flip(b, block);
                seal(b, block, e + 12);
            }
            3 | 4 => {
                let index = (u64_at(b, head + 4), u32_at(b, head + 12));
                if what == 3 {
                    flip(b, index);
                } else {
                    let chunk = (u64_at(b, index.0 + 4), u32_at(b, index.0 + 12));
                    flip(b, chunk);
                    seal(b, chunk, index.0 + 16);
                }
                seal(b, index, head + 16);
            }
            5 => {
                let (inv, code) = (u64_at(b, head + 20), r(6, u32_at(b, head)));
                let at = inv + code * 8;
                if u64_at(b, head + 28) > 0 {
                    let list = (inv + u64_at(b, at), u64_at(b, at + 8) - u64_at(b, at));
                    let body = (list.0 + 4, list.1 - 4);
                    flip(b, body);
                    seal(b, body, list.0);
                }
            }
            _ => {
                let bloom = (u64_at(b, head + 36), u32_at(b, head + 44));
                if bloom.1 > 0 {
                    flip(b, bloom);
                    seal(b, bloom, head + 48);
                }
            }
        }
        if what > 0 {
            seal(b, meta, ent + 16);
        }
        seal(b, (dir, cols * 24), foot + 20);
        seal(b, (foot, 32), foot + 32);
    }
}

/// Deterministic mutation fuzz: a corrupted file gives an error (or correct data), but not a crash.
#[test]
fn fuzz_corrupted_files_never_panic() {
    let st = MemStorage::new();
    let c = make(3000, 7);
    write(
        &st,
        "seg",
        &c,
        WriteOpts {
            block_rows: 512,
            compression: Compression::Lz4,
        },
    )
    .unwrap();
    let good = st.read_all("seg").unwrap();
    let iterations: u64 = std::env::var("RDB_FUZZ_ITERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4000);
    let (mut errs, mut oks) = (0u64, 0u64);
    for it in 0..iterations {
        let mut bad = good.clone();
        let r = |k: u64| hash_u64(it * 1000 + k);
        match it % 13 {
            6.. => sealed::change(&mut bad, it % 13 - 6, it),
            0 => {
                let i = (r(1) % bad.len() as u64) as usize;
                bad[i] ^= 1 << (r(2) % 8);
            }
            1 => bad.truncate((r(1) % bad.len() as u64) as usize),
            2 => {
                // garbage in the tail (footer/catalog/metadata)
                let tail = (r(1) % 4000).min(bad.len() as u64 - 1) as usize;
                let i = bad.len() - 1 - tail;
                bad[i] = r(2) as u8;
            }
            3 => {
                let i = (r(1) % bad.len() as u64) as usize;
                let l = ((r(2) % 64) as usize).min(bad.len() - i);
                bad[i..i + l].fill(r(3) as u8);
            }
            4 => {
                // plausible corruption: change a byte in the footer and recompute its CRC,
                // to test the protection of fields, not just the checksum
                let n = bad.len();
                let i = n - 48 + (r(1) % 32) as usize;
                bad[i] = r(2) as u8;
                let crc = crc32fast::hash(&bad[n - 48..n - 16]);
                bad[n - 16..n - 12].copy_from_slice(&crc.to_le_bytes());
            }
            5 => {
                let extra = (r(1) % 100) as usize;
                bad.extend(std::iter::repeat_n(r(2) as u8, extra));
                if extra == 0 {
                    bad.clear();
                }
            }
        }
        let st2 = Arc::new(MemStorage::new());
        st2.put("seg", &bad).unwrap();
        LARGEST.with(|m| m.set(0));
        let res = std::panic::catch_unwind(|| -> Result<()> {
            let seg = SegmentReader::open(st2.clone(), "seg", BlockCache::unbounded(0))?;
            let ids: Vec<u32> = seg.column_ids().collect();
            let mut any_err = None;
            for id in ids {
                let step = || -> Result<()> {
                    let Some(m) = seg.column(id)? else { return Ok(()) };
                    let mut out = Vec::new();
                    for b in 0..m.blocks.len().min(seg.num_blocks()) {
                        let blk = seg.block(&m, b)?;
                        blk.decode_f64(&mut out)?;
                        let _ = blk.validity();
                        let _ = blk.get_f64(blk.rows() / 2)?;
                    }
                    if let Some(kw) = m.kw {
                        seg.dict_all(&m)?;
                        for code in [0, kw.dict_count / 2, kw.dict_count.saturating_sub(1), kw.dict_count] {
                            let _ = seg.dict_get(&m, code)?;
                            let _ = seg.postings(&m, code)?;
                        }
                        let _ = seg.dict_lookup(&m, b"clinic")?;
                        let _ = seg.dict_rank(&m, "клиника".as_bytes(), true)?;
                    }
                    Ok(())
                };
                if let Err(e) = step() {
                    any_err = Some(e);
                }
            }
            any_err.map_or(Ok(()), Err)
        });
        let largest = LARGEST.with(|m| m.get());
        assert!(
            largest < 64 << 20,
            "{largest} bytes at once at iteration {it} (corruption kind {})",
            it % 13
        );
        match res {
            Ok(Ok(())) => oks += 1,
            Ok(Err(_)) => errs += 1,
            Err(_) => panic!("panic at iteration {it} (corruption kind {})", it % 13),
        }
    }
    assert!(
        errs > iterations / 2,
        "corruption is detected: {errs} errors, {oks} passed"
    );
}

/// The golden file of format v2 is kept in the repository: future versions of the code must be able to read it.
/// (v1 was never released and is not supported.)
#[test]
fn reads_golden_v2_file() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/golden_v2.seg");
    let c = make(2000, 1);
    if std::env::var("RDB_REGENERATE_GOLDEN").is_ok() {
        let st = MemStorage::new();
        write(
            &st,
            "g",
            &c,
            WriteOpts {
                block_rows: 512,
                compression: Compression::Lz4,
            },
        )
        .unwrap();
        std::fs::write(&path, st.read_all("g").unwrap()).unwrap();
    }
    let bytes = std::fs::read(&path).expect("tests/data/golden_v2.seg (RDB_REGENERATE_GOLDEN=1 to create it)");
    let st = Arc::new(MemStorage::new());
    st.put("g", &bytes).unwrap();
    let seg = SegmentReader::open(st, "g", BlockCache::unbounded(1 << 20)).unwrap();
    assert_eq!(seg.version(), 2);
    verify(&seg, &c).unwrap();
}

mod prop {
    use super::*;
    use proptest::prelude::*;
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(40))]
        #[test]
        fn random_segments_roundtrip(n in 1usize..3000, seed in any::<u64>(), br in 16u32..2000, comp in 0u8..3) {
            let st = Arc::new(MemStorage::new());
            let c = make(n, seed);
            let comp = [Compression::None, Compression::Lz4, Compression::Zstd][comp as usize];
            write(&*st, "p", &c, WriteOpts { block_rows: br, compression: comp }).unwrap();
            let seg = SegmentReader::open(st, "p", BlockCache::unbounded(8 << 20)).unwrap();
            verify(&seg, &c).unwrap();
        }
    }
}

/// A keyword dictionary may hold values that no row stores (the further values of multi-valued fields).
#[test]
fn dictionary_may_be_wider_than_the_rows() {
    let st = Arc::new(MemStorage::new());
    let mut rows = StrVec::with_capacity(2, 0);
    rows.push(b"m");
    rows.push(b"b");
    let extra: Vec<&[u8]> = vec![b"z", b"a", b"m", b"k", b"c"];
    let mut w = SegmentWriter::create(&*st, "wide-dict", WriteOpts::default()).unwrap();
    w.write_keyword_with_dict(
        1,
        &rows,
        None,
        &extra,
        KeywordOpts {
            inverted: Some(true),
            bloom: true,
        },
    )
    .unwrap();
    w.finish().unwrap();
    let seg = SegmentReader::open(st.clone(), "wide-dict", BlockCache::unbounded(1 << 20)).unwrap();
    let m = seg.column(1).unwrap().unwrap();
    // six distinct values for two rows, sorted; rows keep their own codes
    let dict = seg.dict_all(&m).unwrap();
    let words: Vec<&[u8]> = (0..dict.len()).map(|i| dict.get(i)).collect();
    assert_eq!(words, vec![&b"a"[..], b"b", b"c", b"k", b"m", b"z"]);
    let mut codes = Vec::new();
    seg.block(&m, 0).unwrap().decode_u32(&mut codes).unwrap();
    assert_eq!(codes, vec![4, 1]);
    // a value present only in the dictionary: known to the bloom filter, stored by no row
    assert_eq!(seg.bloom_may_contain(&m, b"z").unwrap(), Some(true));
    assert_eq!(seg.postings(&m, 5).unwrap().map(|p| p.len()), Some(0));
    assert_eq!(
        seg.postings(&m, 4).unwrap().map(|p| p.iter().collect::<Vec<_>>()),
        Some(vec![0])
    );
}

/// The sorted lookups (`dict_lookup_sorted`, `dict_lookup_keys`) give the codes of one `dict_lookup` per key, on
/// random dictionaries of one to several chunks with short values, long shared prefixes (equal first 8 bytes),
/// zero and 0xff bytes, and key lists from sparse to denser than the dictionary, with absent keys between,
/// below and above the values.
#[test]
fn sorted_lookups_match_one_lookup_per_key() {
    let mut s = 0x9E37_79B9_7F4A_7C15u64;
    let mut rnd = move |n: u64| {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        s % n
    };
    for round in 0..60 {
        let n = [1usize, 2, 7, 300, 1023, 1024, 1025, 2500, 5000][round % 9];
        let alpha: &[u8] = [&b"ab"[..], b"\x00\x01\xfe\xff", b"abcdefghijklmnopqrstuvwxyz"][round % 3];
        let common = [&b""[..], b"Saint Ma", b"Saint Martin de "][(round / 3) % 3];
        let word = |rnd: &mut dyn FnMut(u64) -> u64| {
            let mut w = if rnd(3) == 0 { common.to_vec() } else { Vec::new() };
            for _ in 0..rnd(12) {
                w.push(alpha[rnd(alpha.len() as u64) as usize]);
            }
            w
        };
        let vals: Vec<Vec<u8>> = (0..n).map(|_| word(&mut rnd)).collect();
        let st = Arc::new(MemStorage::new());
        let col = StrVec::from_iter(vals.iter().map(|v| v.as_slice()));
        let mut w = SegmentWriter::create(&*st, "k", WriteOpts::default()).unwrap();
        w.write_keyword(0, &col, None, KeywordOpts::default()).unwrap();
        w.finish().unwrap();
        let seg = SegmentReader::open(st, "k", BlockCache::unbounded(64 << 20)).unwrap();
        let meta = seg.column(0).unwrap().unwrap();
        for density in [1u64, 5, 50, 100] {
            let mut keys: Vec<Vec<u8>> = vec![b"".to_vec(), vec![0xff; 9], vec![0]];
            for v in &vals {
                if rnd(100) < density {
                    keys.push(v.clone());
                }
            }
            for _ in 0..(n as u64 * density / 20 + 3) {
                let mut k = word(&mut rnd);
                if rnd(2) == 0 {
                    k = vals[rnd(n as u64) as usize].clone();
                    match rnd(3) {
                        0 => k.push(0),
                        1 => {
                            k.pop();
                        }
                        _ => k.push(alpha[rnd(alpha.len() as u64) as usize]),
                    }
                }
                keys.push(k);
            }
            let packed = SortedKeys::new(keys.iter().map(|k| k.as_slice()));
            keys.sort_unstable();
            keys.dedup();
            assert_eq!(packed.len(), keys.len());
            let refs: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();
            let want: Vec<u32> = refs.iter().filter_map(|k| seg.dict_lookup(&meta, k).unwrap()).collect();
            assert_eq!(
                seg.dict_lookup_sorted(&meta, &refs).unwrap(),
                want,
                "round {round} density {density}"
            );
            assert_eq!(
                seg.dict_lookup_keys(&meta, &packed).unwrap(),
                want,
                "round {round} density {density}"
            );
            for (i, k) in refs.iter().enumerate() {
                assert_eq!(packed.get(i), *k);
            }
        }
    }
}

/// `sort_dedup_by_bytes` gives what a sort by bytes and a dedup give, on random lists with long shared
/// prefixes, zero bytes and repeats; `SortedKeys::from_sorted` takes exactly the sorted distinct lists.
#[test]
fn prefix_sort_equals_byte_sort() {
    let mut s = 0x2545_F491_4F6C_DD1Du64;
    let mut rnd = move |n: u64| {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        s % n
    };
    for round in 0..200 {
        let n = rnd(300) as usize;
        let mut v: Vec<Vec<u8>> = (0..n)
            .map(|_| {
                let mut w = if rnd(2) == 0 {
                    b"Saint Martin".to_vec()
                } else {
                    Vec::new()
                };
                for _ in 0..rnd(11) {
                    w.push([0u8, 1, b'a', b'b', 0xff][rnd(5) as usize]);
                }
                w
            })
            .collect();
        if round % 7 == 0 {
            v.sort();
        }
        let mut want = v.clone();
        want.sort_unstable();
        want.dedup();
        rdb_format::segment::sort_dedup_by_bytes(&mut v, |x| x.as_slice());
        assert_eq!(v, want, "round {round}");
        let k = SortedKeys::from_sorted(want.iter().map(|x| x.as_slice())).expect("sorted");
        assert_eq!(k.len(), want.len());
        if want.len() > 1 {
            let mut bad = want.clone();
            bad.swap(0, 1);
            assert!(SortedKeys::from_sorted(bad.iter().map(|x| x.as_slice())).is_none());
            let mut dup = want.clone();
            dup.push(want[want.len() - 1].clone());
            assert!(SortedKeys::from_sorted(dup.iter().map(|x| x.as_slice())).is_none());
        }
    }
}

/// The bytes of keyword columns (dictionary with further values, rows without a value, inverted index and bloom
/// filter on and off) are pinned: the dictionary codes are ranks of the sorted distinct values.
#[test]
fn keyword_column_bytes_are_pinned() {
    let st = MemStorage::new();
    let mut w = SegmentWriter::create(&st, "k", WriteOpts::default()).unwrap();
    let n = 5000usize;
    let mut s = StrVec::with_capacity(n, 0);
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    for i in 0..n {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let v = format!("{}-{}", WORDS[(x % 12) as usize], x % (1 + i as u64 % 700));
        s.push(v.as_bytes());
    }
    let valid = Bitmap::from_fn(n, |i| i % 7 != 3);
    let extra: Vec<&[u8]> = vec![
        b"zz-extra",
        WORDS[0].as_bytes(),
        b"",
        "clinic-1".as_bytes(),
        b"zz-extra",
    ];
    let opts = |inv, bloom| KeywordOpts { inverted: inv, bloom };
    w.write_keyword(1, &s, None, opts(None, true)).unwrap();
    w.write_keyword(2, &s, Some(&valid), opts(Some(true), false)).unwrap();
    w.write_keyword_with_dict(3, &s, Some(&valid), &extra, opts(Some(false), true))
        .unwrap();
    w.write_keyword_with_dict(4, &s, None, &extra, opts(None, false))
        .unwrap();
    w.finish().unwrap();
    let b = st.read_at("k", 0, st.size("k").unwrap() as usize).unwrap();
    assert_eq!((b.len(), crc32fast::hash(&b)), (168091, 2886322316));
}

/// Columns gathered from other segments without their values in memory (`merge_dicts`,
/// `prepare_keyword_merged`, `prepare_*_with`) give the same file, byte for byte, as the gathered values.
#[test]
fn merged_columns_have_the_bytes_of_the_gathered_values() {
    use rdb_format::segment::{merge_dicts, DictInput};
    let mut seed = 11u64;
    let mut below = |n: u64| {
        seed = hash_u64(seed);
        (seed >> 16) % n
    };
    // (sources, rows of each, distinct values, rows in 1000 with a value, interleaved)
    for (srcs, rows, distinct, filled, mixed) in [
        (1usize, 50usize, 10u64, 1000u64, false),
        (3, 4000, 12, 700, false),
        (4, 3000, 100_000, 1000, false),
        (5, 2500, 3000, 900, true),
        (3, 1500, 2000, 10, false),
        (2, 300, 5, 0, false),
    ] {
        let st = Arc::new(MemStorage::new());
        let opts = WriteOpts {
            block_rows: 512,
            compression: Compression::Lz4,
        };
        let mut vals: Vec<Vec<Option<String>>> = Vec::new();
        let mut segs = Vec::new();
        for s in 0..srcs {
            let v: Vec<Option<String>> = (0..rows)
                .map(|_| {
                    let k = below(distinct);
                    (below(1000) < filled).then(|| {
                        if k == 0 {
                            String::new()
                        } else {
                            format!("{}värde{k}", k % 7)
                        }
                    })
                })
                .collect();
            let sv = StrVec::from_iter(v.iter().map(|x| x.as_deref().unwrap_or("").as_bytes()));
            let valid = Bitmap::from_fn(rows, |i| v[i].is_some());
            let mut w = SegmentWriter::create(&*st, &format!("s{s}"), opts).unwrap();
            // a value only the dictionary has, as the further values of multi-valued rows
            w.write_keyword_with_dict(1, &sv, Some(&valid), &[b"zzz extra"], KeywordOpts::default())
                .unwrap();
            w.finish().unwrap();
            segs.push(SegmentReader::open(st.clone(), &format!("s{s}"), BlockCache::unbounded(1 << 20)).unwrap());
            vals.push(v);
        }
        // the kept rows; the extra value of source 0 is used by one of them
        let mut gather: Vec<(usize, usize)> = (0..srcs)
            .flat_map(|s| (0..rows).map(move |r| (s, r)))
            .filter(|_| below(10) < 8)
            .collect();
        if mixed {
            gather.sort_by_key(|(s, r)| (r * 7919 % 101, *s, *r));
        }
        let n = gather.len();
        let at = |i: usize| vals[gather[i].0][gather[i].1].as_deref();
        let valid = Bitmap::from_fn(n, |i| at(i).is_some());
        let vref = (!valid.all()).then_some(&valid);
        let nums: Vec<i64> = (0..n).map(|i| at(i).map_or(0, |s| s.len() as i64 * 31)).collect();
        let floats: Vec<f64> = nums.iter().map(|x| *x as f64 / 3.0).collect();

        let sv = StrVec::from_iter((0..n).map(|i| at(i).unwrap_or("").as_bytes()));
        let mut w = SegmentWriter::create(&*st, "plain", opts).unwrap();
        let has_col = segs[0].column(1).unwrap().is_some();
        let extra: &[&[u8]] = if has_col { &[b"zzz extra"] } else { &[] };
        w.write_keyword_with_dict(1, &sv, vref, extra, KeywordOpts::default())
            .unwrap();
        w.write_i64(2, &nums, vref).unwrap();
        w.write_f64(3, &floats, vref).unwrap();
        w.finish().unwrap();

        let mut w = SegmentWriter::create(&*st, "merged", opts).unwrap();
        let metas: Vec<_> = segs.iter().map(|s| s.column(1).unwrap()).collect();
        if metas.iter().all(|m| m.is_some()) {
            let metas: Vec<_> = metas.into_iter().flatten().collect();
            let codes: Vec<Vec<u32>> = segs
                .iter()
                .zip(&metas)
                .map(|(s, m)| {
                    let mut out = Vec::new();
                    let mut tmp = Vec::new();
                    for b in 0..s.num_blocks() {
                        s.block(m, b).unwrap().decode_u32(&mut tmp).unwrap();
                        out.extend_from_slice(&tmp);
                    }
                    out
                })
                .collect();
            let mut used: Vec<Bitmap> = metas
                .iter()
                .map(|m| Bitmap::new(m.kw.unwrap().dict_count as usize, false))
                .collect();
            for (i, &(s, r)) in gather.iter().enumerate() {
                if valid.get(i) {
                    used[s].set(codes[s][r] as usize);
                }
            }
            let last = used[0].len() - 1;
            used[0].set(last);
            let inputs: Vec<DictInput<'_>> = (0..srcs)
                .map(|s| DictInput {
                    reader: &segs[s],
                    meta: &metas[s],
                    used: &used[s],
                })
                .collect();
            let (dict, remap) = merge_dicts(&opts, &inputs).unwrap();
            assert_eq!(remap[0][last] as usize, dict.len() - 1);
            let code = |i: usize| remap[gather[i].0][codes[gather[i].0][gather[i].1] as usize];
            let p = SegmentWriter::prepare_keyword_merged(&opts, n, vref, dict, code, KeywordOpts::default()).unwrap();
            w.write_prepared(1, p).unwrap();
        } else {
            let p = SegmentWriter::prepare_keyword(&opts, &sv, vref, &[], KeywordOpts::default()).unwrap();
            w.write_prepared(1, p).unwrap();
        }
        w.write_prepared(2, SegmentWriter::prepare_i64_with(&opts, n, vref, |i| nums[i]))
            .unwrap();
        w.write_prepared(3, SegmentWriter::prepare_f64_with(&opts, n, vref, |i| floats[i]))
            .unwrap();
        w.finish().unwrap();
        assert!(
            st.read_all("plain").unwrap() == st.read_all("merged").unwrap(),
            "{srcs} sources, {distinct} values: the files differ"
        );
    }
}
