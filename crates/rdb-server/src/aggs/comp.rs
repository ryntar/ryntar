//! `composite` over the columns of a segment. The key of a row is one number per source, whose order is that of the
//! source (its direction, and the place of the rows without a value, included), so a row that cannot be on the page is
//! told by one comparison, before anything is hashed and without its strings: a page of a thousand users out of
//! millions costs little more than reading the column. The sub-aggregations are collected in a second pass, of the
//! rows on the page alone.
//!
//! The values of a script are a column made for the rows at hand; its texts have a dictionary of their own.
//!
//! What it does not cover (`false` from [`run`]) is left to the row-by-row collector: several values in a row, more
//! than four sources, and fields without a column of their own.
use super::*;
use crate::col::Col;
use rdb_format::ColType;
use rustc_hash::FxHashMap;

const SIGN: u64 = 1 << 63;

/// Rows read at once where no source has the blocks of a file.
const BLOCK: u32 = 4096;

/// Where the values of a source are.
enum Values {
    Col(Col),
    /// made by a script
    Made(Arc<Dv>),
}

impl Values {
    fn ty(&self) -> ColType {
        match self {
            Values::Col(c) => c.ty(),
            Values::Made(dv) => match dv.whole() {
                Dv::K { .. } => ColType::Keyword,
                Dv::F { .. } => ColType::F64,
                _ => ColType::I64,
            },
        }
    }

    fn made(&self) -> &[Arc<str>] {
        match self {
            Values::Made(dv) => match dv.whole() {
                Dv::K { dict, .. } => dict,
                _ => &[],
            },
            Values::Col(_) => &[],
        }
    }

    /// The code of a text, if a row has it, and how many are before it.
    fn place(&self, text: &str) -> EsResult<(Option<u32>, u32)> {
        if let Values::Col(c) = self {
            return Ok((
                c.dict().lookup(text.as_bytes())?,
                c.dict().rank(text.as_bytes(), false)?,
            ));
        }
        Ok(match self.made().binary_search_by(|t| (**t).cmp(text)) {
            Ok(c) => (Some(c as u32), c as u32),
            Err(c) => (None, c as u32),
        })
    }

    fn text(&self, code: u32) -> EsResult<Arc<str>> {
        Ok(match self {
            Values::Col(c) => Arc::from(c.dict().get_str(code)?),
            Values::Made(_) => self.made()[code as usize].clone(),
        })
    }
}

/// Copies the values of the rows `rows`, counted from `first`, to their places in `out`.
fn copy<T: Copy + Default>(
    (vals, has, from): (&[T], Option<&rdb_codec::Bitmap>, u32),
    first: u32,
    rows: &[u32],
    out: &mut Vec<T>,
    valid: &mut Vec<u64>,
) {
    let n = rows.last().map_or(0, |r| *r as usize + 1);
    // (what is there of other rows is not looked at)
    if out.len() < n {
        out.resize(n, T::default());
    }
    valid.clear();
    valid.resize(n.div_ceil(64), 0);
    for &r in rows {
        let Some(at) = (first + r).checked_sub(from).map(|at| at as usize) else {
            continue;
        };
        if at < vals.len() && has.is_none_or(|h| h.get(at)) {
            out[r as usize] = vals[at];
            valid[r as usize / 64] |= 1 << (r % 64);
        }
    }
}

/// A source in one segment.
pub(super) struct Src<'a> {
    s: &'a CompSource,
    /// `None`: no row has a value
    col: Option<Values>,
    /// the number of the rows without a value; `None`: they are in no bucket
    null: Option<u64>,
    ints: Vec<i64>,
    floats: Vec<f64>,
    codes: Vec<u32>,
    valid: Vec<u64>,
    /// a value came whose place cannot be told by a number
    odd: bool,
}

/// The number of an integer key, before the direction. (Neither the least nor the greatest number: those stand for the
/// rows without a value.)
fn of_int(k: i64) -> Option<u64> {
    let e = k as u64 ^ SIGN;
    (e != 0 && e != u64::MAX).then_some(e)
}

fn of_float(v: f64) -> Option<u64> {
    match v.is_nan() {
        true => None,
        false => of_int(crate::vix::f64_key(v)),
    }
}

/// The number of a code; between those of two codes there is one more, for a text the segment does not have.
fn of_code(c: u32) -> u64 {
    c as u64 * 2 + 2
}

fn of_key(k: &TKey) -> Option<u64> {
    match k {
        TKey::I(i) => of_int(*i),
        TKey::F(bits) => of_float(f64::from_bits(*bits)),
        _ => None,
    }
}

impl<'a> Src<'a> {
    pub(super) fn new(s: &'a CompSource, col: Option<Col>) -> Src<'a> {
        Src::over(s, col.map(Values::Col))
    }

    fn over(s: &'a CompSource, col: Option<Values>) -> Src<'a> {
        let first = s.directed(false, true, || std::cmp::Ordering::Equal).is_lt();
        Src {
            s,
            col,
            null: s.missing_bucket.then_some(if first { 0 } else { u64::MAX }),
            ints: Vec::new(),
            floats: Vec::new(),
            codes: Vec::new(),
            valid: Vec::new(),
            odd: false,
        }
    }

    fn directed(&self, e: u64) -> u64 {
        match self.s.desc {
            true => !e,
            false => e,
        }
    }

    /// The number of the value of `after`; `None`: it cannot be told.
    fn after(&self, a: &J) -> EsResult<Option<u64>> {
        if a.is_null() {
            // (also where such rows are in no bucket: the values are before or after it all the same)
            let first = self.s.directed(false, true, || std::cmp::Ordering::Equal).is_lt();
            return Ok(Some(if first { 0 } else { u64::MAX }));
        }
        let Some(col) = &self.col else {
            // (rows without a value only: any value is on the same side of them)
            return Ok(Some(1));
        };
        let e = match (col.ty(), &self.s.kind) {
            (ColType::Keyword, _) => {
                let own;
                let text = match a.as_str() {
                    Some(t) => t,
                    None => {
                        own = a.to_string();
                        &own
                    }
                };
                Some(match col.place(text)? {
                    (Some(c), _) => of_code(c),
                    (None, before) => before as u64 * 2 + 1,
                })
            }
            (ColType::F64, CompKind::Terms) | (_, CompKind::Histogram { .. }) => {
                of_float(crate::util_fmt::json_double(a).unwrap_or(f64::NEG_INFINITY))
            }
            _ => of_int(self.s.after_int(a)),
        };
        Ok(e.map(|e| self.directed(e)))
    }

    /// Reads the values of the rows `rows` (ascending offsets) of block `b`, which begins at the row `first`.
    fn load(&mut self, b: usize, first: u32, rows: &[u32]) -> EsResult<()> {
        let col = match &self.col {
            None => return Ok(()),
            Some(Values::Col(col)) => col,
            Some(Values::Made(dv)) => {
                let (dv, from) = match &**dv {
                    Dv::Part { from, dv } => (&**dv, *from),
                    dv => (dv, 0),
                };
                let valid = &mut self.valid;
                match dv {
                    Dv::I { vals, valid: v } => copy((vals, v.as_ref(), from), first, rows, &mut self.ints, valid),
                    Dv::F { vals, valid: v } => copy((vals, v.as_ref(), from), first, rows, &mut self.floats, valid),
                    Dv::K { codes, valid: v, .. } => {
                        copy((codes, v.as_ref(), from), first, rows, &mut self.codes, valid)
                    }
                    _ => copy((&[], None, 0), first, rows, &mut self.ints, valid),
                }
                return Ok(());
            }
        };
        let few = rows.len() * 16 < col.rows_in_block(b);
        match (col.ty(), few) {
            (ColType::I64, true) => col.gather_i64(b, rows, &mut self.ints, &mut self.valid),
            (ColType::I64, false) => col.decode_i64(b, &mut self.ints, &mut self.valid),
            (ColType::F64, true) => col.gather_f64(b, rows, &mut self.floats, &mut self.valid),
            (ColType::F64, false) => col.decode_f64(b, &mut self.floats, &mut self.valid),
            (ColType::Keyword, true) => col.gather_codes(b, rows, &mut self.codes, &mut self.valid),
            (ColType::Keyword, false) => col.decode_codes(b, &mut self.codes, &mut self.valid),
        }
    }

    /// The numbers of the loaded rows `rows`; those in no bucket, and those `keep` does not want, leave `rows`.
    fn numbers(&mut self, rows: &mut Vec<u32>, out: &mut Vec<u64>, keep: impl Fn(u64) -> bool) {
        out.clear();
        let turn = if self.s.desc { u64::MAX } else { 0 };
        let (null, s) = (self.null, self.s);
        let Some(col) = &self.col else {
            match null.filter(|n| keep(*n)) {
                Some(n) => out.resize(rows.len(), n),
                None => rows.clear(),
            }
            return;
        };
        let valid = &self.valid;
        let mut odd = false;
        let mut each = |value: &dyn Fn(usize) -> Option<u64>| {
            rows.retain(|&r| {
                let i = r as usize;
                let e = match valid[i / 64] >> (i % 64) & 1 {
                    0 => null,
                    _ => match value(i) {
                        Some(e) => Some(e ^ turn),
                        None => {
                            odd = true;
                            None
                        }
                    },
                };
                match e {
                    Some(e) if keep(e) => {
                        out.push(e);
                        true
                    }
                    _ => false,
                }
            });
        };
        match (col.ty(), &s.kind) {
            (ColType::Keyword, _) => each(&|i| Some(of_code(self.codes[i]))),
            (ColType::I64, CompKind::Terms) => each(&|i| of_int(self.ints[i])),
            (ColType::F64, CompKind::Terms) => each(&|i| of_float(self.floats[i])),
            (ColType::I64, _) => each(&|i| of_key(&s.key_of(self.ints[i] as f64)?)),
            (ColType::F64, _) => each(&|i| of_key(&s.key_of(self.floats[i])?)),
        }
        self.odd |= odd;
    }

    /// The number of a key; `None`: no row of the segment has it.
    pub(super) fn number_of(&self, k: &TKey) -> EsResult<Option<u64>> {
        let e = match (&self.col, k) {
            (Some(col), TKey::S(s)) => col.place(s)?.0.map(of_code),
            _ => of_key(k),
        };
        Ok(e.map(|e| self.directed(e)))
    }

    /// The key of a number.
    fn key(&self, e: u64) -> EsResult<Option<TKey>> {
        let Some(col) = self.col.as_ref().filter(|_| e != 0 && e != u64::MAX) else {
            return Ok(None);
        };
        let e = self.directed(e);
        let int = (e ^ SIGN) as i64;
        Ok(Some(match (col.ty(), &self.s.kind) {
            (ColType::Keyword, _) => TKey::S(col.text((e / 2 - 1) as u32)?),
            (ColType::F64, CompKind::Terms) | (_, CompKind::Histogram { .. }) => {
                TKey::F(crate::vix::key_f64(int).to_bits())
            }
            _ => TKey::I(int),
        }))
    }
}

/// The first keys of a page and their documents.
struct Top<const N: usize> {
    map: FxHashMap<[u64; N], u64>,
    size: usize,
    /// no key after it is on the page
    last: Option<[u64; N]>,
}

impl<const N: usize> Top<N> {
    fn add(&mut self, k: [u64; N]) {
        if self.last.is_some_and(|l| k > l) {
            return;
        }
        let mut new = false;
        *self.map.entry(k).or_insert_with(|| {
            new = true;
            0
        }) += 1;
        if new {
            crate::memgov::made(N * 8 + 16, "<agg>");
            if self.map.len() >= self.size.saturating_mul(2).saturating_add(64) {
                self.cut();
            }
        }
    }

    fn cut(&mut self) {
        if self.map.len() <= self.size {
            return;
        }
        let mut keys: Vec<[u64; N]> = self.map.keys().copied().collect();
        let (_, last, _) = keys.select_nth_unstable(self.size - 1);
        let last = *last;
        self.map.retain(|k, _| *k <= last);
        self.last = Some(last);
    }
}

/// Goes through the rows `docs` in order: their keys after `after`. `f` gives the greatest number of the first source
/// that is still of use.
pub(super) fn scan<const N: usize>(
    srcs: &mut [Src<'_>],
    docs: &RoaringBitmap,
    rows: u32,
    block: u32,
    after: Option<[u64; N]>,
    mut last: u64,
    mut f: impl FnMut(u32, [u64; N]) -> EsResult<u64>,
) -> EsResult<()> {
    let mut at: Vec<u32> = Vec::new();
    let mut lead: Vec<u32> = Vec::new();
    let mut nums: Vec<Vec<u64>> = vec![Vec::new(); N];
    let from = after.map_or(0, |a| a[0]);
    let mut left = docs.iter().peekable();
    while let Some(&row) = left.peek() {
        let b = row / block;
        let (first, end) = (b * block, (b + 1).saturating_mul(block).min(rows));
        crate::memgov::check_search("<agg>")?;
        at.clear();
        while let Some(r) = left.next_if(|r| *r < end) {
            at.push(r - first);
        }
        crate::util::paced(at.len());
        // (most rows end at the first source: the others are read for what is left)
        srcs[0].load(b as usize, first, &at)?;
        srcs[0].numbers(&mut at, &mut nums[0], |e| from <= e && e <= last);
        for i in 1..N {
            if at.is_empty() {
                break;
            }
            srcs[i].load(b as usize, first, &at)?;
            lead.clone_from(&at);
            srcs[i].numbers(&mut at, &mut nums[i], |_| true);
            if at.len() < lead.len() {
                // (rows without a value of this source left: their numbers of the sources before go with them)
                for n in &mut nums[..i] {
                    let mut k = 0;
                    let mut old = lead.iter();
                    n.retain(|_| {
                        let stays = old.next() == at.get(k);
                        k += stays as usize;
                        stays
                    });
                }
            }
        }
        for (i, r) in at.iter().enumerate() {
            let k: [u64; N] = std::array::from_fn(|s| nums[s][i]);
            if after.is_none_or(|a| k > a) {
                last = f(first + r, k)?;
            }
        }
    }
    Ok(())
}

/// Collects the rows `docs` of the segment into `s`. `false`: this aggregation, or this segment, is not for it, and
/// nothing was collected.
pub(super) fn run(
    d: &AggDef,
    s: &mut St,
    ctx: &ShardCtx<'_>,
    st: &SegState,
    docs: &RoaringBitmap,
    scores: Option<&[f32]>,
) -> EsResult<bool> {
    let (Kind::Composite { sources, size, after }, St::Comp(map, cut)) = (&d.kind, s) else {
        return Ok(false);
    };
    if sources.len() > 4 {
        return Ok(false);
    }
    let mut srcs = Vec::with_capacity(sources.len());
    let mut scripts = Vec::new();
    for s in sources {
        if ctx.runtime_field(&s.field).is_some() || matches!(s.kind, CompKind::Tile(_)) {
            return Ok(false);
        }
        let Some(f) = ctx.mapping.get(&s.field) else {
            return Ok(false);
        };
        let other = f.ty.is_text()
            || matches!(f.ty, FType::DenseVector(_) | FType::Range(_))
            || crate::fielddata::enabled(f)
            || st.seg.multi.contains_key(&f.col);
        if other {
            return Ok(false);
        }
        if scripts::is_computed(f) {
            if matches!(f.ty, FType::Ip) && !matches!(s.kind, CompKind::Terms) {
                return Ok(false);
            }
            scripts.push((srcs.len(), f));
            srcs.push(Src::new(s, None));
            continue;
        }
        let col = Col::open(&st.seg, f.col)?;
        let text = matches!(f.ty, FType::Ip) || col.as_ref().is_some_and(|c| c.ty() == ColType::Keyword);
        if !matches!(s.kind, CompKind::Terms) && text {
            return Ok(false);
        }
        srcs.push(Src::new(s, col));
    }
    // (made last, when nothing else speaks against it: they are what takes the time)
    let mut made = Vec::with_capacity(scripts.len());
    for (_, f) in &scripts {
        made.push((*f, scripts::column(ctx, st, f, false, Some(docs))?));
    }
    let plain = made
        .iter()
        .all(|(_, ((dv, multi), failed))| multi.is_none() && failed.is_none() && !matches!(dv.whole(), Dv::Missing));
    // (a text in a histogram: the other collector knows what to say)
    let mut kinds = scripts.iter().map(|(i, _)| &sources[*i].kind).zip(&made);
    let wrong = kinds.any(|(k, (_, ((dv, _), _)))| matches!(dv.whole(), Dv::K { .. }) && !matches!(k, CompKind::Terms));
    if !plain || wrong {
        scripts::leave(ctx, st, made);
        return Ok(false);
    }
    for ((i, _), (_, ((dv, _), _))) in scripts.iter().zip(&made) {
        srcs[*i] = Src::over(&sources[*i], Some(Values::Made(dv.clone())));
    }
    let page = Page {
        d,
        size: *size,
        after: after.as_ref(),
        ctx,
        st,
        docs,
        scores,
    };
    let done = match srcs.len() {
        1 => page.collect::<1>(srcs, sources, map, cut),
        2 => page.collect::<2>(srcs, sources, map, cut),
        3 => page.collect::<3>(srcs, sources, map, cut),
        4 => page.collect::<4>(srcs, sources, map, cut),
        _ => Ok(false),
    }?;
    if !done {
        scripts::leave(ctx, st, made);
    }
    #[cfg(test)]
    if done {
        tests::RUNS.lock().unwrap().push(d.name.clone());
    }
    Ok(done)
}

struct Page<'a, 'c> {
    d: &'a AggDef,
    size: usize,
    after: Option<&'a Map<String, J>>,
    ctx: &'a ShardCtx<'c>,
    st: &'a SegState,
    docs: &'a RoaringBitmap,
    scores: Option<&'a [f32]>,
}

impl Page<'_, '_> {
    fn collect<const N: usize>(
        &self,
        mut srcs: Vec<Src<'_>>,
        sources: &[CompSource],
        map: &mut CompMap,
        cut: &mut Option<Box<CompCut>>,
    ) -> EsResult<bool> {
        let of_file = |s: &Src<'_>| match &s.col {
            Some(Values::Col(c)) => Some(c.block_rows() as u32),
            _ => None,
        };
        let block = match srcs.iter().find_map(of_file) {
            Some(b) => b,
            None if srcs.iter().any(|s| s.col.is_some()) => BLOCK,
            None => return Ok(false),
        };
        let after = match self.after {
            None => None,
            Some(a) => {
                let mut k = [0u64; N];
                for (k, s) in k.iter_mut().zip(&srcs) {
                    match s.after(a.get(&s.s.name).unwrap_or(&J::Null))? {
                        Some(e) => *k = e,
                        None => return Ok(false),
                    }
                }
                Some(k)
            }
        };
        let rows = self.st.seg.rows;
        let mut top = Top::<N> {
            map: FxHashMap::default(),
            size: self.size,
            last: None,
        };
        scan(&mut srcs, self.docs, rows, block, after, u64::MAX, |_, k| {
            top.add(k);
            Ok(top.last.map_or(u64::MAX, |l| l[0]))
        })?;
        if srcs.iter().any(|s| s.odd) {
            return Ok(false);
        }
        top.cut();
        let mut subs = self
            .d
            .subs
            .iter()
            .map(|s| prep(s, self.ctx, self.st))
            .collect::<EsResult<Vec<_>>>()?;
        // the buckets of the page, those the segments before began with what is in them
        let mut keys: Vec<([u64; N], u64)> = top.map.into_iter().collect();
        keys.sort_unstable();
        let last = keys.last().map_or(0, |(k, _)| k[0]);
        // (a search that runs out of time in here keeps what the segments before gave)
        struct Taken<'m, const N: usize> {
            map: &'m mut CompMap,
            page: FxHashMap<[u64; N], (Vec<Option<TKey>>, Bucket)>,
        }
        impl<const N: usize> Drop for Taken<'_, N> {
            fn drop(&mut self) {
                self.map.extend(std::mem::take(&mut self.page).into_values());
            }
        }
        let mut taken = Taken::<N> {
            map: &mut *map,
            page: FxHashMap::default(),
        };
        for (e, n) in keys {
            let key = e
                .iter()
                .zip(&srcs)
                .map(|(e, s)| s.key(*e))
                .collect::<EsResult<Vec<_>>>()?;
            let mut b = match taken.map.remove(&key) {
                Some(b) => b,
                None if !comp_admits(sources, cut, self.after, &key) => continue,
                None => {
                    crate::memgov::made(N * std::mem::size_of::<Option<TKey>>() + 128, "<agg>");
                    Bucket {
                        count: 0,
                        subs: self.d.subs.iter().map(new_state).collect(),
                    }
                }
            };
            b.count += n;
            taken.page.insert(e, (key, b));
        }
        if !subs.is_empty() && !taken.page.is_empty() {
            let page = &mut taken.page;
            scan(&mut srcs, self.docs, rows, block, after, last, |row, k| {
                if let Some((_, b)) = page.get_mut(&k) {
                    let score = self.scores.map_or(0.0, |s| s[row as usize]);
                    for (i, sd) in self.d.subs.iter().enumerate() {
                        collect_one(sd, &mut subs[i], &mut b.subs[i], row, score, self.ctx, self.st)?;
                    }
                }
                Ok(last)
            })?;
        }
        drop(taken);
        if map.len() >= comp_prune_at(self.size) {
            comp_prune(sources, map, cut, self.after, self.size);
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use crate::exec::with_legacy;
    use crate::oracle::{http, server};
    use serde_json::{json, Value as J};

    /// The aggregations [`run`](super::run) collected, by their names: one for each segment.
    pub(super) static RUNS: rdb_common::sync::Mutex<Vec<String>> = rdb_common::sync::Mutex::new(Vec::new());

    /// Pages over every kind of source, direction and place of the rows without a value, one after another by `after`
    /// and from values no document has, are those of the row-by-row collector.
    #[test]
    fn pages_are_those_of_the_row_by_row_collector() {
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let mut rnd = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        let s = server();
        let body = json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {
            "k": {"type": "keyword"}, "n": {"type": "long"}, "d": {"type": "double"}, "f": {"type": "float"},
            "b": {"type": "boolean"}, "t": {"type": "date"}, "ip": {"type": "ip"}, "v": {"type": "version"},
            "u": {"type": "long"}, "x": {"type": "long"}, "none": {"type": "keyword"}, "many": {"type": "keyword"}, "m": {"type": "long"}}}});
        let (st, r) = http(&s, "PUT", "/c", body.to_string().as_bytes());
        assert_eq!(st, 200, "{r}");
        for part in 0..3u64 {
            let mut bulk = String::new();
            for i in part * 6000..(part + 1) * 6000 {
                let mut doc = json!({"u": i * 7919 % 100_003, "m": i % 13});
                let mut put = |f: &str, there: bool, v: J| {
                    if there {
                        doc[f] = v;
                    }
                };
                put("k", rnd(9) > 0, json!(format!("k{}", rnd(700))));
                put("n", rnd(9) > 0, json!(rnd(400) as i64 - 200));
                put("d", rnd(9) > 0, json!((rnd(300) as f64 - 150.0) / 8.0));
                put("f", rnd(9) > 0, json!((rnd(90) as f64 - 40.0) / 10.0));
                put("b", rnd(9) > 0, json!(rnd(2) == 0));
                put("t", rnd(9) > 0, json!(1_600_000_000_000u64 + rnd(200) * 7_200_000));
                put(
                    "x",
                    rnd(9) > 0,
                    json!([i64::MIN, i64::MIN + 1, -1, 0, i64::MAX - 1, i64::MAX][rnd(6) as usize]),
                );
                put("ip", rnd(9) > 0, json!(format!("10.0.{}.{}", rnd(3), rnd(60))));
                put("v", rnd(9) > 0, json!(format!("1.{}.{}", rnd(12), rnd(12))));
                put(
                    "many",
                    rnd(9) > 0,
                    json!([format!("m{}", rnd(9)), format!("m{}", rnd(9))]),
                );
                bulk.push_str(&format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{doc}\n"));
            }
            let (st, r) = http(&s, "POST", "/c/_bulk?refresh=true", bulk.as_bytes());
            assert_eq!((st, &r["errors"]), (200, &json!(false)), "{r}");
        }
        let gone = json!({"query": {"range": {"u": {"gte": 40_000, "lt": 45_000}}}}).to_string();
        let (st, r) = http(&s, "POST", "/c/_delete_by_query?refresh=true", gone.as_bytes());
        assert_eq!(st, 200, "{r}");

        let mut pages = 0;
        for round in 0..150 {
            let mut sources = Vec::new();
            let mut far = serde_json::Map::new();
            for i in 0..1 + rnd(5).min(4) {
                let name = format!("s{i}");
                let made = |f: &str, of: &str, kind: &str| {
                    let source = format!("doc['{f}'].size() == 0 ? null : {of}");
                    json!({"terms": {"script": {"source": source}, "value_type": kind}})
                };
                let (mut src, other) = match rnd(20) {
                    14 => (made("n", "doc['n'].value % 50 * 3", "long"), json!(7)),
                    15 => (made("d", "doc['d'].value / 4", "double"), json!(1.3)),
                    16 => (made("k", "doc['k'].value.substring(0, 2)", "string"), json!("k35x")),
                    17 => (made("many", "doc['many']", "string"), json!("m44")),
                    18 => (
                        json!({"histogram": {"script": {"source": "doc['m'].value * 1.5"}, "interval": 4}}),
                        json!(8.0),
                    ),
                    19 => (json!({"terms": {"field": "x"}}), json!(i64::MAX - 1)),
                    0 | 1 => (json!({"terms": {"field": "k"}}), json!("k35x")),
                    2 => (json!({"terms": {"field": "n"}}), json!(-7)),
                    3 => (json!({"terms": {"field": "d"}}), json!(1.3)),
                    4 => (json!({"terms": {"field": "f"}}), json!(0.7)),
                    5 => (json!({"terms": {"field": "b"}}), json!(false)),
                    6 => (json!({"terms": {"field": "ip"}}), json!("10.0.1.200")),
                    7 => (json!({"terms": {"field": "v"}}), json!("1.5.99")),
                    8 => (json!({"terms": {"field": "u"}}), json!(50_001)),
                    9 => (json!({"terms": {"field": "none"}}), json!("a")),
                    10 => (json!({"terms": {"field": "many"}}), json!("m44")),
                    11 => (json!({"histogram": {"field": "d", "interval": 2.5}}), json!(1.0)),
                    12 => (
                        json!({"date_histogram": {"field": "t", "calendar_interval": "day",
                            "time_zone": "Europe/Berlin"}}),
                        json!(1_600_500_000_000u64),
                    ),
                    _ => (
                        json!({"date_histogram": {"field": "t", "fixed_interval": "5h", "offset": "1h",
                            "format": "yyyy-MM-dd HH"}}),
                        json!("2020-09-15 04"),
                    ),
                };
                let kind = src.as_object().unwrap().keys().next().unwrap().clone();
                let o = &mut src[&kind];
                if rnd(3) == 0 {
                    o["order"] = json!("desc");
                }
                if rnd(2) == 0 {
                    o["missing_bucket"] = json!(true);
                    if rnd(2) == 0 {
                        o["missing_order"] = json!(["first", "last", "default"][rnd(3) as usize]);
                    }
                }
                far.insert(name.clone(), other);
                sources.push(json!({ name: src }));
            }
            let size = [1, 3, 40, 1000][rnd(4) as usize];
            let mut body = json!({"size": 0, "aggs": {"paged": {"composite": {
                "size": size, "sources": sources}}}});
            if rnd(2) == 0 {
                body["aggs"]["paged"]["aggs"] = json!({"a": {"sum": {"field": "m"}},
                    "h": {"top_hits": {"size": 1, "_source": false}}, "g": {"terms": {"field": "b"}}});
            }
            match rnd(3) {
                0 => body["query"] = json!({"range": {"n": {"gte": 20}}}),
                1 => body["query"] = json!({"range": {"u": {"lt": 900}}}),
                _ => {}
            }
            if rnd(3) == 0 {
                body["aggs"]["paged"]["composite"]["after"] = J::Object(far);
            }
            for _ in 0..3 {
                let b = body.to_string();
                let path = "/c/_search?request_cache=false";
                let (st, new) = http(&s, "POST", path, b.as_bytes());
                let (_, old) = with_legacy(true, || http(&s, "POST", path, b.as_bytes()));
                assert_eq!(st, 200, "{new}");
                assert_eq!(new["aggregations"], old["aggregations"], "round {round}: {body}");
                pages += 1;
                match new["aggregations"]["paged"].get("after_key") {
                    Some(k) => body["aggs"]["paged"]["composite"]["after"] = k.clone(),
                    None => break,
                }
            }
        }
        assert!(pages > 250, "{pages}");
        // (three segments; some sources and values are left to the other collector)
        let runs = RUNS.lock().unwrap().iter().filter(|n| *n == "paged").count();
        assert!(runs > pages, "{runs} segments of {pages} pages");
    }
}
