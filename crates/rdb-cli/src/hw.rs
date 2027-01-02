//! `ryntar hwprobe` — what this machine can physically do: memory, disk, CRC and decoding throughput.
//! These numbers give the theoretical limits for the scenarios in docs/bench.md of the parent repository ryntar/main.
use rdb_common::config::Config;
use rdb_common::{Error, Result};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::time::Instant;

fn best<T>(n: usize, mut f: impl FnMut() -> T) -> f64 {
    let mut b = f64::MAX;
    for _ in 0..n {
        let t = Instant::now();
        std::hint::black_box(f());
        b = b.min(t.elapsed().as_secs_f64());
    }
    b
}

fn par(threads: usize, f: impl Fn(usize) + Sync) -> f64 {
    let t = Instant::now();
    rdb_common::thread::scope(|s| {
        for i in 0..threads {
            let f = &f;
            s.spawn(move || f(i));
        }
    });
    t.elapsed().as_secs_f64()
}

const MIB: usize = 1 << 20;
/// What is written and read on the disk.
const FILE: usize = 1 << 30;

/// The sizes of a buffer of the one thread, in MiB, and of one of each of `cpus` threads, in KiB: two of the former and
/// two of each of the latter are there at a time, and together take 5/8 of the limit at most.
fn sizes(memory_limit: usize, cpus: usize) -> (usize, usize) {
    // (the file is a whole number of them)
    let one = (memory_limit / 8 / MIB).clamp(1, 256);
    let part = memory_limit / 16 * 3 / cpus.max(1) / 1024;
    (1 << one.ilog2(), part.clamp(4, 64 << 10))
}

/// The file of the probe, which has no name any more: it goes with the process, however that ends. The second handle
/// reads past the cache of the system, where there is such a way.
fn nameless(dir: &std::path::Path) -> Result<(File, File)> {
    let io = |e| Error::io("hwprobe file", e);
    rdb_common::dirs::make(dir, false, Some(0o700)).map_err(|e| Error::io("mkdir", e))?;
    let path = dir.join("hwprobe.bin");
    let open = || {
        let mut o = std::fs::OpenOptions::new();
        o.read(true).write(true).create(true).truncate(true).open(&path)
    };
    let f = open().map_err(io)?;
    let past = open();
    std::fs::remove_file(&path).map_err(io)?;
    Ok((f, past.map_err(io)?))
}

/// Has the system keep nothing of the file, which is on the disk, in its memory. False: it does not do so here.
fn uncached(f: &File) -> bool {
    use std::os::fd::AsRawFd;
    #[cfg(target_os = "macos")]
    // SAFETY: fcntl with a valid descriptor and an integer argument; does not affect memory.
    let done = unsafe { libc::fcntl(f.as_raw_fd(), libc::F_NOCACHE, 1) } != -1;
    #[cfg(target_os = "linux")]
    // SAFETY: a valid descriptor and integers; does not affect memory.
    let done = unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) } == 0;
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let done = {
        let _ = f.as_raw_fd();
        false
    };
    done
}

/// GB/s of reading the file from its start.
fn read(f: &File) -> Result<f64> {
    let mut buf = vec![0u8; MIB];
    let t = Instant::now();
    for i in 0..FILE / MIB {
        f.read_exact_at(&mut buf, (i * MIB) as u64)
            .map_err(|e| Error::io("hwprobe file", e))?;
    }
    Ok(FILE as f64 / (1 << 30) as f64 / t.elapsed().as_secs_f64())
}

pub fn probe(cfg: &Config) -> Result<()> {
    let _alone = crate::tools::lock_of_server(cfg)?;
    let cpus = rdb_common::sysinfo::available_cpus();
    let (mb, part) = sizes(cfg.memory_limit, cpus);
    println!("Buffers of {mb} MiB, and of {part} KiB for each of the {cpus} threads.\n");
    println!("| probe | 1 thread | {cpus} threads |\n|---|---|---|");
    let n = mb * MIB;
    let src: Vec<u8> = (0..n).map(|i| (i * 31) as u8).collect();
    let mut dst = vec![0u8; n];
    let one = best(5, || std::hint::black_box(&mut dst).copy_from_slice(&src));
    let chunks: Vec<(Vec<u8>, std::sync::Mutex<Vec<u8>>)> = (0..cpus)
        .map(|_| (vec![7u8; part * 1024], std::sync::Mutex::new(vec![0u8; part * 1024])))
        .collect();
    let many = (0..3)
        .map(|_| {
            par(cpus, |i| {
                if let Ok(mut d) = chunks[i].1.lock() {
                    for _ in 0..4 {
                        d.copy_from_slice(&chunks[i].0);
                    }
                }
            })
        })
        .fold(f64::MAX, f64::min);
    println!(
        "| memcpy (read + write) | {:.1} GB/s | {:.1} GB/s |",
        mb as f64 / 1024.0 / one,
        (cpus * part * 4) as f64 / (1 << 20) as f64 / many
    );
    drop((chunks, dst));
    let fl: Vec<f64> = (0..n / 8).map(|i| i as f64 * 0.5).collect();
    let one = best(5, || rdb_codec::simd::sum_f64(&fl, None).0);
    let parts: Vec<Vec<f64>> = (0..cpus).map(|_| vec![1.5f64; part * 1024 / 8]).collect();
    let many = (0..3)
        .map(|_| {
            par(cpus, |i| {
                for _ in 0..4 {
                    std::hint::black_box(rdb_codec::simd::sum_f64(&parts[i], None));
                }
            })
        })
        .fold(f64::MAX, f64::min);
    println!(
        "| f64 sum from memory (read) | {:.1} GB/s = {:.2} G values/s | {:.1} GB/s = {:.2} G values/s |",
        mb as f64 / 1024.0 / one,
        (n / 8) as f64 / 1e9 / one,
        (cpus * part * 4) as f64 / (1 << 20) as f64 / many,
        (cpus * part * 1024 / 8 * 4) as f64 / 1e9 / many
    );
    drop((parts, fl));
    let one = best(5, || crc32fast::hash(&src));
    println!("| CRC32 | {:.1} GB/s | — |", mb as f64 / 1024.0 / one);
    // ALP decoding: a block of 8192 values with 2 decimal places
    let vals: Vec<f64> = (0..8192u64)
        .map(|i| (rdb_common::hash::hash_u64(i) % 1_000_000) as f64 / 100.0)
        .collect();
    let mut enc = Vec::new();
    rdb_codec::encode_block_f64(&vals, None, rdb_codec::compress::Compression::None, &mut enc);
    let blk = rdb_codec::EncodedBlock::parse(rdb_codec::Kind::F64, vals.len(), &enc)?;
    let mut out = Vec::new();
    // (an error ends the probe: its time is no speed)
    blk.decode_f64(&mut out)?;
    let one = best(2000, || blk.decode_f64(&mut out).map(|_| out[5]).unwrap_or(0.0));
    println!(
        "| ALP unpack (block of 8192, {:.2} bytes/value) | {:.2} G values/s = {:.1} GB/s unpacked | — |",
        enc.len() as f64 / 8192.0,
        8192.0 / 1e9 / one,
        8192.0 * 8.0 / 1e9 / one
    );
    let io = |e| Error::io("hwprobe file", e);
    let (f, past) = nameless(&cfg.data_dir)?;
    // (written past the cache too, where the handle does so: what is in it would be read from it)
    let may = uncached(&past);
    let t = Instant::now();
    for i in 0..FILE / n {
        past.write_all_at(&src, (i * n) as u64).map_err(io)?;
    }
    past.sync_all().map_err(io)?;
    let wr = t.elapsed().as_secs_f64();
    // (and on Linux what was written is dropped now that it is on the disk)
    let direct = match may && uncached(&past) {
        true => format!("{:.1} GB/s", read(&past)?),
        false => "—".into(),
    };
    read(&f)?;
    let cached = read(&f)?.max(read(&f)?);
    println!(
        "| write a 1 GiB file + fsync | {:.2} GB/s | — |",
        FILE as f64 / (1 << 30) as f64 / wr
    );
    println!("| read a file from the OS page cache | {cached:.1} GB/s | — |");
    println!("| read a file that is not in the OS page cache | {direct} | — |");
    // random 16 KB reads
    {
        let mut buf = vec![0u8; 16 << 10];
        let t = Instant::now();
        for i in 0..20_000u64 {
            let off = rdb_common::hash::hash_u64(i) % ((FILE - buf.len()) as u64);
            f.read_exact_at(&mut buf, off).map_err(io)?;
        }
        let per = t.elapsed().as_secs_f64() / 20_000.0;
        println!(
            "| random 16 KB read from the page cache (pread) | {:.2} us = {:.1} GB/s | — |",
            per * 1e6,
            16.0 / 1024.0 / 1024.0 / per
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_buffers_stay_within_the_limit() {
        for limit in [16 * MIB, 256 * MIB, 1 << 30, 64 << 30] {
            for cpus in [1, 2, 16] {
                let (one, part) = sizes(limit, cpus);
                assert!(
                    2 * one * MIB + 2 * part * 1024 * cpus <= limit / 8 * 5,
                    "{limit} {cpus}"
                );
                assert_eq!(FILE % (one * MIB), 0);
            }
        }
        assert_eq!(sizes(1 << 30, 64), (128, 3072));
        assert_eq!(sizes(64 << 30, 8), (256, 65536));
    }

    #[test]
    fn the_file_has_no_name() {
        let dir = std::env::temp_dir().join(format!("ryntar-hw-{}", std::process::id()));
        let (f, past) = nameless(&dir).unwrap();
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        past.write_all_at(b"abc", 0).unwrap();
        let mut b = [0; 3];
        f.read_exact_at(&mut b, 0).unwrap();
        assert_eq!(&b, b"abc");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
