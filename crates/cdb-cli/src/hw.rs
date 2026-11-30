//! `coredb hwprobe` — что физически может эта машина: пропускная способность памяти, диска, CRC, декодирования.
//! От этих чисел считаются теоретические пределы сценариев в docs/bench.md.
use cdb_common::Result;
use std::io::{Read, Write};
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
    std::thread::scope(|s| {
        for i in 0..threads {
            let f = &f;
            s.spawn(move || f(i));
        }
    });
    t.elapsed().as_secs_f64()
}

pub fn probe(dir: &std::path::Path) -> Result<()> {
    let cpus = cdb_common::sysinfo::available_cpus();
    println!("| проба | 1 поток | {cpus} потоков |\n|---|---|---|");
    const MB: usize = 256;
    let n = MB << 20;
    let src: Vec<u8> = (0..n).map(|i| (i * 31) as u8).collect();
    let mut dst = vec![0u8; n];
    let one = best(5, || dst.copy_from_slice(&src));
    let chunks: Vec<(Vec<u8>, std::sync::Mutex<Vec<u8>>)> = (0..cpus)
        .map(|_| (vec![7u8; 64 << 20], std::sync::Mutex::new(vec![0u8; 64 << 20])))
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
        "| memcpy (чтение + запись) | {:.1} ГБ/с | {:.1} ГБ/с |",
        MB as f64 / 1024.0 / one,
        (cpus * 64 * 4) as f64 / 1024.0 / many
    );
    drop(chunks);
    let fl: Vec<f64> = (0..n / 8).map(|i| i as f64 * 0.5).collect();
    let one = best(5, || cdb_codec::simd::sum_f64(&fl, None).0);
    let parts: Vec<Vec<f64>> = (0..cpus).map(|_| vec![1.5f64; 8 << 20]).collect();
    let many = (0..3)
        .map(|_| {
            par(cpus, |i| {
                for _ in 0..4 {
                    std::hint::black_box(cdb_codec::simd::sum_f64(&parts[i], None));
                }
            })
        })
        .fold(f64::MAX, f64::min);
    println!(
        "| сумма f64 из памяти (чтение) | {:.1} ГБ/с = {:.2} млрд знач./с | {:.1} ГБ/с = {:.2} млрд знач./с |",
        MB as f64 / 1024.0 / one,
        (n / 8) as f64 / 1e9 / one,
        (cpus * 64 * 4) as f64 / 1024.0 / many,
        (cpus * (8 << 20) * 4) as f64 / 1e9 / many
    );
    drop(parts);
    let one = best(5, || crc32fast::hash(&src));
    println!("| CRC32 | {:.1} ГБ/с | — |", MB as f64 / 1024.0 / one);
    // декодирование ALP: блок 8192 значений с 2 знаками
    let vals: Vec<f64> = (0..8192u64)
        .map(|i| (cdb_common::hash::hash_u64(i) % 1_000_000) as f64 / 100.0)
        .collect();
    let mut enc = Vec::new();
    cdb_codec::encode_block_f64(&vals, None, cdb_codec::compress::Compression::None, &mut enc);
    let blk = cdb_codec::EncodedBlock::parse(cdb_codec::Kind::F64, vals.len(), &enc)?;
    let mut out = Vec::new();
    let one = best(2000, || blk.decode_f64(&mut out).map(|_| out[5]).unwrap_or(0.0));
    println!(
        "| распаковка ALP (блок 8192, {:.2} байт/знач.) | {:.2} млрд знач./с = {:.1} ГБ/с распакованных | — |",
        enc.len() as f64 / 8192.0,
        8192.0 / 1e9 / one,
        8192.0 * 8.0 / 1e9 / one
    );
    // диск
    std::fs::create_dir_all(dir).map_err(|e| cdb_common::Error::io("mkdir", e))?;
    let path = dir.join("hwprobe.bin");
    let io = |e| cdb_common::Error::io("hwprobe file", e);
    let t = Instant::now();
    {
        let mut f = std::fs::File::create(&path).map_err(io)?;
        for _ in 0..4 {
            f.write_all(&src).map_err(io)?;
        }
        f.sync_all().map_err(io)?;
    }
    let wr = t.elapsed().as_secs_f64();
    let read = |nocache: bool| -> Result<f64> {
        let mut f = std::fs::File::open(&path).map_err(io)?;
        #[cfg(target_os = "macos")]
        if nocache {
            use std::os::fd::AsRawFd;
            // SAFETY: fcntl с валидным дескриптором и целочисленным аргументом; на память не влияет.
            unsafe { libc::fcntl(f.as_raw_fd(), libc::F_NOCACHE, 1) };
        }
        let _ = nocache;
        let mut buf = vec![0u8; 8 << 20];
        let t = Instant::now();
        let mut total = 0usize;
        loop {
            let k = f.read(&mut buf).map_err(io)?;
            if k == 0 {
                break;
            }
            total += k;
        }
        Ok(total as f64 / (1 << 30) as f64 / t.elapsed().as_secs_f64())
    };
    let cached = read(false)?.max(read(false)?);
    let direct = read(true)?;
    println!(
        "| запись файла 1 ГиБ + fsync | {:.2} ГБ/с | — |",
        4.0 * MB as f64 / 1024.0 / wr
    );
    println!("| чтение файла из страничного кэша ОС | {cached:.1} ГБ/с | — |");
    println!("| чтение файла мимо кэша (F_NOCACHE) | {direct:.1} ГБ/с | — |");
    // случайные чтения по 16 КБ
    {
        use std::os::unix::fs::FileExt;
        let f = std::fs::File::open(&path).map_err(io)?;
        let mut buf = vec![0u8; 16 << 10];
        let t = Instant::now();
        for i in 0..20_000u64 {
            let off = cdb_common::hash::hash_u64(i) % ((4 * n - buf.len()) as u64);
            f.read_exact_at(&mut buf, off).map_err(io)?;
        }
        let per = t.elapsed().as_secs_f64() / 20_000.0;
        println!(
            "| случайное чтение 16 КБ из страничного кэша (pread) | {:.2} мкс = {:.1} ГБ/с | — |",
            per * 1e6,
            16.0 / 1024.0 / 1024.0 / per
        );
    }
    let _ = std::fs::remove_file(&path);
    Ok(())
}
