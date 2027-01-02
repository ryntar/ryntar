//! Where the parts of a segment file stand, to change one and make the checksums above it right again: the
//! reader then decodes what a careful attacker (a snapshot repository somebody else writes to) could have made.
//! (The fuzzing of `fuzz/fuzz_targets/segment_read.rs` uses it too.)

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
/// `choose(k, n)`: the `k`-th choice, one of `n`.
pub fn change(b: &mut [u8], what: u64, choose: impl Fn(u64, usize) -> usize) {
    let r = |k: u64, n: usize| choose(k, n.max(1));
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
