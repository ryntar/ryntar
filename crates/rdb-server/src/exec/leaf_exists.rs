//! `exists` over fields with doc-value columns: rows with a value in any of the fields' columns (the legacy
//! `Pred::Exists` per field; a multi-valued row always has its smallest value in the column). Answered from
//! block null counts: a block without nulls is taken whole, an all-null block skipped, only mixed blocks read
//! their validity.

use super::clause::{BitSink, Clause, Est, Verifier, Within};
use super::leaf_col::by_block;
use crate::col::{Col, ColCursor};
use crate::error::EsResult;
use crate::index::SegState;
use roaring::RoaringBitmap;

pub(crate) struct ExistsLeaf {
    rows: u32,
    cols: Vec<Col>,
    est: Est,
    score: Option<f32>,
}

impl ExistsLeaf {
    pub(crate) fn new(st: &SegState, cols: &[u32], score: Option<f32>) -> EsResult<ExistsLeaf> {
        let mut ids = cols.to_vec();
        ids.sort_unstable();
        ids.dedup();
        let mut open = Vec::new();
        for c in ids {
            if let Some(col) = Col::open(&st.seg, c)? {
                open.push(col);
            }
        }
        let rows = st.seg.rows;
        let mut n = 0u64;
        for col in &open {
            for b in 0..col.blocks() {
                n += (col.rows_in_block(b) as u64).saturating_sub(col.block_meta(b).null_count as u64);
            }
        }
        let est = Est {
            rows: n.min(rows as u64),
            exact: open.len() <= 1 || n == 0,
        };
        Ok(ExistsLeaf {
            rows,
            cols: open,
            est,
            score,
        })
    }

    /// Rows with a value in `s..e`.
    fn window(&self, s: u32, e: u32) -> EsResult<RoaringBitmap> {
        let e = e.min(self.rows);
        if s >= e {
            return Ok(RoaringBitmap::new());
        }
        let mut out = RoaringBitmap::new();
        let mut valid = Vec::new();
        for col in &self.cols {
            let br = col.block_rows() as u32;
            let mut sink = BitSink::new();
            for b in (s / br) as usize..=((e - 1) / br) as usize {
                crate::util::paced(16);
                let base = b as u32 * br;
                let n = col.rows_in_block(b) as u32;
                let (ws, we) = (s.max(base), e.min(base + n));
                if ws >= we {
                    continue;
                }
                let nulls = col.block_meta(b).null_count;
                if nulls == 0 {
                    sink.put_range(ws..we);
                    continue;
                }
                if nulls >= n {
                    continue;
                }
                col.block(b)?.validity_into(&mut valid);
                let (i0, i1) = ((ws - base) as usize, (we - base) as usize);
                for k in i0 / 64..=(i1 - 1) / 64 {
                    let lo = (k * 64).max(i0) - k * 64;
                    let hi = ((k + 1) * 64).min(i1) - k * 64;
                    let mask = if hi - lo == 64 {
                        u64::MAX
                    } else {
                        ((1u64 << (hi - lo)) - 1) << lo
                    };
                    sink.put_word(base + 64 * k as u32, valid[k] & mask);
                }
            }
            let part = sink.finish();
            if self.cols.len() == 1 {
                return Ok(part);
            }
            out |= part;
        }
        Ok(out)
    }
}

struct ExistsVerifier<'a> {
    curs: Vec<ColCursor<'a>>,
}

impl Verifier for ExistsVerifier<'_> {
    fn matches(&mut self, row: u32) -> EsResult<bool> {
        for c in &mut self.curs {
            if c.is_valid(row)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn matches_of(&mut self, acc: &RoaringBitmap) -> EsResult<Option<RoaringBitmap>> {
        let [cur] = self.curs.as_slice() else { return Ok(None) };
        let col = cur.col();
        let out = by_block(acc, col, |b, base, rows, out| {
            let nulls = col.block_meta(b).null_count as usize;
            if nulls == 0 {
                out.extend(rows.iter().map(|i| base + i));
            } else if nulls < col.rows_in_block(b) {
                let blk = col.block(b)?;
                out.extend(rows.iter().filter(|&&i| blk.is_valid(i as usize)).map(|i| base + i));
            }
            Ok(())
        })?;
        Ok(Some(out))
    }
}

impl Clause for ExistsLeaf {
    fn est(&self) -> Est {
        self.est
    }

    fn bitmap(&self, within: Option<&Within>) -> EsResult<RoaringBitmap> {
        match within {
            None => self.window(0, self.rows),
            Some(Within::Rows(w)) => self.window(w.start, w.end),
            Some(Within::Set(s)) => {
                if s.len().saturating_mul(8) < self.est.rows {
                    let mut v = self.verifier().expect("exists verifies");
                    if let Some(m) = v.matches_of(s)? {
                        return Ok(m);
                    }
                    let mut out = RoaringBitmap::new();
                    for r in s.iter().take_while(|&r| r < self.rows) {
                        if v.matches(r)? {
                            out.push(r);
                        }
                    }
                    return Ok(out);
                }
                let (Some(lo), Some(hi)) = (s.min(), s.max()) else {
                    return Ok(RoaringBitmap::new());
                };
                let mut b = self.window(lo, hi.saturating_add(1))?;
                b &= *s;
                Ok(b)
            }
        }
    }

    fn verifier(&self) -> Option<Box<dyn Verifier + '_>> {
        Some(Box::new(ExistsVerifier {
            curs: self.cols.iter().map(|c| c.cursor()).collect(),
        }))
    }

    fn const_score(&self) -> Option<f32> {
        self.score
    }

    fn name(&self) -> &'static str {
        "exists"
    }
}
