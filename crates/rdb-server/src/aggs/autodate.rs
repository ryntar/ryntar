//! `auto_date_histogram`: the interval is chosen so that at most `buckets` buckets come out. The choices
//! are those of Elasticsearch, made in the same order: a shard coarsens its rounding while it collects, the
//! reduce brings the shards to the coarsest of their roundings, fills the gaps, and finally merges
//! neighbouring buckets by one of the multiples the rounding allows.
//!
//! Bucket keys are wall-clock time of the time zone of the request until they are printed, as in the date
//! histogram; durations are measured between the instants.
use super::*;

/// One rounding of the ladder: the unit, its length as Elasticsearch estimates bucket counts with it, and
/// the multiples of the unit neighbouring buckets may be merged by.
pub struct Rung {
    pub name: &'static str,
    pub abbreviation: &'static str,
    rough_ms: i64,
    inner: &'static [i64],
}

pub const LADDER: [Rung; 6] = [
    Rung {
        name: "second",
        abbreviation: "s",
        rough_ms: 1000,
        inner: &[1, 5, 10, 30],
    },
    Rung {
        name: "minute",
        abbreviation: "m",
        rough_ms: 60_000,
        inner: &[1, 5, 10, 30],
    },
    Rung {
        name: "hour",
        abbreviation: "h",
        rough_ms: 3_600_000,
        inner: &[1, 3, 12],
    },
    Rung {
        name: "day",
        abbreviation: "d",
        rough_ms: 86_400_000,
        inner: &[1, 7],
    },
    Rung {
        name: "month",
        abbreviation: "M",
        rough_ms: 30 * 86_400_000,
        inner: &[1, 3],
    },
    Rung {
        name: "year",
        abbreviation: "y",
        rough_ms: 365 * 86_400_000,
        inner: &[1, 5, 10, 20, 50, 100],
    },
];
const LAST: usize = LADDER.len() - 1;
/// `buckets` may not exceed `search.max_buckets` over the largest multiple of a rounding that has a coarser
/// one after it.
pub const MAX_TARGET: i64 = (limits::MAX_BUCKETS / 30) as i64;

impl Rung {
    fn max_inner(&self) -> i64 {
        self.inner[self.inner.len() - 1]
    }
    fn max_rough_ms(&self) -> i64 {
        self.max_inner() * self.rough_ms
    }
}

/// The definition of an `auto_date_histogram`.
#[derive(Debug)]
pub struct AutoDef {
    pub field: String,
    /// `buckets`
    target: i64,
    /// the finest rounding (`minimum_interval`)
    first: usize,
    zone: Option<crate::tz::Zone>,
    missing: Option<J>,
    /// the aggregation is below one with several buckets: the shard keeps one rounding per bucket of its
    /// parent and estimates where Elasticsearch does (set by [`ext::mark_many`])
    pub many: bool,
}

impl AutoDef {
    pub fn parse(name: &str, v: &J) -> EsResult<AutoDef> {
        let field_error = |key: &str, why: String| {
            let mut e = EsError::x_content(format!("[auto_date_histogram] failed to parse field [{key}]"));
            e.extra = vec![(
                "caused_by".into(),
                json!({"type": "illegal_argument_exception", "reason": why}),
            )];
            e
        };
        for k in v.as_object().into_iter().flat_map(|o| o.keys()) {
            if !["field", "buckets", "minimum_interval", "format", "time_zone", "missing"].contains(&k.as_str()) {
                return Err(EsError::x_content(format!("[auto_date_histogram] unknown field [{k}]")));
            }
        }
        let target = match v.get("buckets") {
            None => 10,
            Some(x) => match x.as_i64() {
                Some(n) if n > 0 => n,
                _ => {
                    return Err(field_error(
                        "buckets",
                        format!("buckets must be greater than 0 for [{name}]"),
                    ))
                }
            },
        };
        let first = match v.get("minimum_interval").and_then(|x| x.as_str()) {
            None => 0,
            Some(unit) => LADDER.iter().position(|r| r.name == unit).ok_or_else(|| {
                field_error(
                    "minimum_interval",
                    format!(
                        "minimum_interval must be one of [[day, year, minute, second, month, hour]], found [{unit}]"
                    ),
                )
            })?,
        };
        let zone = match v.get("time_zone").and_then(|x| x.as_str()) {
            None => None,
            Some(z) => Some(
                crate::tz::Zone::parse(z)
                    .ok_or_else(|| field_error("time_zone", format!("Unknown time-zone ID: {z}")))?,
            )
            .filter(|z| !z.is_utc()),
        };
        Ok(AutoDef {
            field: field_of(v, "auto_date_histogram")?,
            target,
            first,
            zone,
            missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
            many: false,
        })
    }

    pub fn target(&self) -> i64 {
        self.target
    }

    pub fn zone(&self) -> &crate::tz::Zone {
        self.zone.as_ref().unwrap_or(&crate::tz::Zone::UTC)
    }

    fn local(&self, instant: i64) -> i64 {
        match &self.zone {
            Some(z) => z.to_local(instant),
            None => instant,
        }
    }

    /// The zone, if it changes its clock. The keys of buckets are instants then: the clock shows an hour twice. Otherwise
    /// they are times on the clock.
    fn changing(&self) -> Option<&crate::tz::Zone> {
        self.zone.as_ref().filter(|z| z.changes())
    }

    /// What the unit of a value is found by, see [`AutoRun`].
    fn place(&self, v: i64) -> i64 {
        match self.changing() {
            Some(_) => v,
            None => self.local(v),
        }
    }

    /// The key of a value at the rounding `idx`.
    fn key(&self, idx: usize, v: i64) -> i64 {
        self.coarser(idx, self.place(v))
    }

    /// The key at the rounding `idx` of a key at a finer one.
    fn coarser(&self, idx: usize, key: i64) -> i64 {
        match self.changing() {
            // (a day begins once, also where its first hour comes twice)
            Some(z) if idx >= DAYS => z.to_utc(round(idx, z.to_local(key))).min(key),
            Some(z) => z.begin(round(idx, z.to_local(key)), key),
            None => round(idx, key),
        }
    }

    /// The key after `key`.
    fn after(&self, idx: usize, key: i64) -> i64 {
        let Some(z) = self.changing() else {
            return next(idx, key);
        };
        if idx >= DAYS {
            return z.to_utc(next(idx, z.to_local(key)));
        }
        let len = LADDER[idx].rough_ms;
        // (a unit may be longer than the others by what the clock is set back)
        (1..=48)
            .map(|n| self.coarser(idx, key.saturating_add(n * len)))
            .find(|k| *k > key)
            .unwrap_or(key)
    }

    pub fn instant(&self, key: i64) -> i64 {
        match (&self.zone, self.changing()) {
            (Some(z), None) => z.to_utc(key),
            _ => key,
        }
    }

    /// The value documents without one count as, of a field of type `ty`.
    /// `format`: that of the aggregation.
    pub fn missing_value(&self, ty: Option<&FType>, format: Option<&str>) -> EsResult<Option<i64>> {
        Ok(match (&self.missing, ty) {
            (None, _) => None,
            (Some(m), Some(FType::Boolean)) => super::missing_number(m, ty, None)?.as_i64(),
            (Some(J::Number(n)), _) => Some(match (n.as_i64(), n.as_f64()) {
                (Some(i), _) => i,
                (None, Some(f)) if f.is_finite() && f.abs() < 9.2e18 => f as i64,
                _ => return Err(EsError::illegal(format!("[missing] value [{n}] is out of range"))),
            }),
            (Some(other), ty) => {
                let n = super::missing_number(other, ty, Some((format, self.zone.as_ref())))?;
                n.as_i64().or_else(|| n.as_f64().map(|x| x as i64))
            }
        })
    }

    /// The interval of a histogram that has no bucket.
    pub fn empty_interval(&self) -> String {
        format!("1{}", LADDER[self.first].abbreviation)
    }
}

/// [`AutoSt::collect`] for documents of one value each, outside a bucket of several and without
/// sub-aggregations, fed in document order (the block collector, `block.rs`). A document whose rounded key is
/// already counted goes to a pending count of that key instead of through the map: that is all `collect`
/// does for it (its key is not new, so only the key's count grows, and the rounding only changes when a new
/// key arrives). The pending counts are settled before every document that takes the full path and at the
/// end, so the state is the one document-by-document collection gives.
pub struct AutoRun<'a> {
    st: &'a mut AutoSt,
    def: &'a AutoDef,
    /// the key of the previous document and its pending count
    key: Option<i64>,
    pending: u64,
    /// the places of that key's unit at the current rounding ([`AutoDef::place`]): `[start, end)`
    unit: (i64, i64),
    /// pending counts of other keys known to be counted already
    others: rustc_hash::FxHashMap<i64, u64>,
}

impl<'a> AutoRun<'a> {
    /// Starts the state (as `collect` does for any document, with a value or without).
    pub fn new(st: &'a mut AutoSt, def: &'a AutoDef) -> Self {
        st.start(def);
        AutoRun {
            st,
            def,
            key: None,
            pending: 0,
            unit: (0, 0),
            others: rustc_hash::FxHashMap::default(),
        }
    }

    /// Makes `k` (a key at the current rounding) the previous key, with `n` pending documents.
    #[inline]
    fn take_key(&mut self, k: i64, n: u64) {
        self.key = Some(k);
        self.pending = n;
        self.unit = (k, self.def.after(self.st.idx, k));
    }

    /// One document with the value `v`.
    #[inline]
    pub fn one(&mut self, v: i64) {
        let at = self.def.place(v);
        if self.key.is_some() && at >= self.unit.0 && at < self.unit.1 {
            self.pending += 1;
            return;
        }
        let k = self.st.key_now(self.def, v);
        if self.key == Some(k) {
            self.pending += 1;
            return;
        }
        // the previous key's count waits with the others; this key becomes the previous one
        if let Some(prev) = self.key {
            if self.pending > 0 {
                *self.others.entry(prev).or_default() += std::mem::take(&mut self.pending);
            }
        }
        if let Some(n) = self.others.remove(&k) {
            self.take_key(k, n + 1);
            return;
        }
        if self.st.counts.contains_key(&k) {
            self.take_key(k, 1);
            return;
        }
        self.settle();
        self.st.collect(self.def, &[v], None, None);
        let k = self.st.key_now(self.def, v);
        self.take_key(k, 0);
    }

    /// `n` documents whose values lie in `[lo, hi]`, when the wall clock is monotone over that range (no zone
    /// or a fixed offset). `false` (nothing done) when the two ends do not round to one key now; otherwise
    /// all of them have the key of `lo`: as the first of them takes its step (which may coarsen the
    /// rounding), the others stay together, every unit of the ladder lying inside one of the next.
    pub fn many(&mut self, lo: i64, hi: i64, n: u64) -> EsResult<bool> {
        if n == 0 {
            return Ok(true);
        }
        if self.st.key_now(self.def, lo) != self.st.key_now(self.def, hi) {
            return Ok(false);
        }
        self.one(lo);
        if self.st.key_now(self.def, lo) != self.st.key_now(self.def, hi) {
            return Err(EsError::new(
                500,
                "exception",
                "auto_date_histogram: a unit split by a coarser one",
            ));
        }
        self.pending += n - 1;
        Ok(true)
    }

    /// Every pending count into the state (whose keys are those of the current rounding).
    fn settle(&mut self) {
        if let Some(k) = self.key {
            self.st.add_existing(k, std::mem::take(&mut self.pending));
        }
        for (k, n) in self.others.drain() {
            self.st.add_existing(k, n);
        }
    }
}

impl Drop for AutoRun<'_> {
    fn drop(&mut self) {
        self.settle();
    }
}

/// The start of the unit of rounding `idx` a wall-clock time lies in.
/// The first rounding of whole days.
const DAYS: usize = 3;

fn round(idx: usize, local: i64) -> i64 {
    match idx {
        4 => crate::util_fmt::month_floor(local, 1),
        5 => crate::util_fmt::month_floor(local, 12),
        // (the start of the first unit is before the first `long`: it goes around, see `reduce`)
        _ => {
            let len = LADDER[idx].rough_ms;
            let start = |t: i64| t.div_euclid(len).wrapping_mul(len);
            match start(i64::MIN) {
                first if local == first => first,
                _ => start(local),
            }
        }
    }
}

/// The start of the unit after the one a wall-clock time lies in.
fn next(idx: usize, local: i64) -> i64 {
    let start = round(idx, local);
    match idx {
        4 => crate::util_fmt::add_months(start, 1),
        5 => crate::util_fmt::add_months(start, 12),
        _ => start.wrapping_add(LADDER[idx].rough_ms),
    }
}

/// What Elasticsearch's aggregator shares between the buckets of its parent, when there are several: how
/// many buckets its estimates have left unmerged, the threshold at which it merges them all, and how often it
/// has. Kept per aggregation of the shard being collected (see [`ext::auto_shared`]).
pub struct Shared {
    wasted: i64,
    next_rebucket_at: i64,
    rebuckets: u32,
}

impl Default for Shared {
    fn default() -> Self {
        Shared {
            wasted: 0,
            next_rebucket_at: 1000,
            rebuckets: 0,
        }
    }
}

/// The state of an `auto_date_histogram`.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default)]
pub struct AutoSt {
    /// while the shard is collected: documents per key, the keys rounded by the rounding of the time they
    /// were added
    counts: BTreeMap<i64, u64>,
    /// the rounding in use, an index into the ladder (0 before the first document: the finest one)
    idx: usize,
    started: bool,
    /// the smallest and largest key added (instants), as Elasticsearch tracks them
    min: i64,
    max: i64,
    /// the number of buckets as Elasticsearch estimates it between two exact counts
    estimate: i64,
    /// how many of the shared re-roundings this state has gone through
    rebuckets: u32,
    /// with sub-aggregations: what was added — document and key — for [`AutoSt::finish`]
    pub docs: Vec<(u32, u32, f32)>,
    keys: Vec<i64>,
    /// what the shards send: their rounding and their buckets by key
    parts: Vec<(usize, Vec<(i64, Bucket)>)>,
    /// after the reduce: the rounding, the multiple of its unit a bucket spans, and the buckets
    out: Option<(usize, i64, Vec<(i64, Bucket)>)>,
    /// the reduce stopped filling gaps at `search.max_buckets`: the response is a too_many_buckets error
    pub too_many: bool,
}

impl AutoSt {
    fn start(&mut self, def: &AutoDef) {
        if !self.started {
            self.started = true;
            self.idx = def.first;
            self.min = i64::MAX;
            self.max = i64::MIN;
        }
    }

    /// Brings every key to the current rounding.
    fn reround(&mut self, def: &AutoDef) {
        let idx = self.idx;
        let mut merged: BTreeMap<i64, u64> = BTreeMap::new();
        for (k, n) in std::mem::take(&mut self.counts) {
            *merged.entry(def.coarser(idx, k)).or_default() += n;
        }
        self.counts = merged;
    }

    /// One document with these values (instants, ascending). `shared` is `None` when the aggregation has a
    /// single state on the shard. `doc` is remembered when there are sub-aggregations to collect later.
    pub fn collect(
        &mut self,
        def: &AutoDef,
        values: &[i64],
        shared: Option<&mut Shared>,
        doc: Option<(u32, u32, f32)>,
    ) {
        self.start(def);
        let target = def.target;
        let mut shared = shared;
        if let Some(sh) = shared.as_deref() {
            // a re-rounding of all buckets of the parent that this state has not seen yet
            if self.rebuckets < sh.rebuckets {
                self.rebuckets = sh.rebuckets;
                self.reround(def);
                self.estimate = self.counts.len() as i64;
            }
        }
        let mut previous = i64::MIN;
        for v in values {
            let rounded = def.key(self.idx, *v);
            if rounded == previous {
                continue;
            }
            previous = rounded;
            let count = self.counts.entry(rounded).or_default();
            *count += 1;
            let new = *count == 1;
            if let Some(doc) = doc {
                self.docs.push(doc);
                self.keys.push(rounded);
            }
            if !new || self.idx >= LAST {
                continue;
            }
            let at = def.instant(rounded);
            self.min = self.min.min(at);
            self.max = self.max.max(at);
            let fits = |buckets: i64, idx: usize, span: i64| {
                buckets <= target.saturating_mul(LADDER[idx].max_inner())
                    && span <= target.saturating_mul(LADDER[idx].max_rough_ms())
            };
            match shared.as_deref_mut() {
                None => {
                    if fits(self.counts.len() as i64, self.idx, self.max.saturating_sub(self.min)) {
                        continue;
                    }
                    loop {
                        self.idx += 1;
                        self.reround(def);
                        if self.idx >= LAST
                            || fits(self.counts.len() as i64, self.idx, self.max.saturating_sub(self.min))
                        {
                            break;
                        }
                    }
                }
                Some(sh) => {
                    self.estimate += 1;
                    let old_estimate = self.estimate;
                    if fits(old_estimate, self.idx, self.max.saturating_sub(self.min)) {
                        continue;
                    }
                    // the buckets are not re-rounded now: their number is estimated from the lengths of
                    // the units
                    let old_rough = LADDER[self.idx].rough_ms as f64;
                    let mut new_estimate;
                    loop {
                        self.idx += 1;
                        new_estimate =
                            (old_estimate as f64 * (old_rough / LADDER[self.idx].rough_ms as f64)).ceil() as i64;
                        if self.idx >= LAST || fits(new_estimate, self.idx, self.max.saturating_sub(self.min)) {
                            break;
                        }
                    }
                    self.min = def.instant(def.key(self.idx, self.min));
                    self.max = def.instant(def.key(self.idx, self.max));
                    sh.wasted += old_estimate - new_estimate;
                    if sh.wasted > sh.next_rebucket_at {
                        sh.rebuckets += 1;
                        sh.wasted = 0;
                        sh.next_rebucket_at *= 2;
                        self.rebuckets = sh.rebuckets;
                        self.reround(def);
                        self.estimate = self.counts.len() as i64;
                    } else {
                        self.estimate = new_estimate;
                    }
                }
            }
        }
    }

    /// The rounded key a value would be counted under now (at the current rounding).
    pub fn key_now(&self, def: &AutoDef, v: i64) -> i64 {
        def.key(if self.started { self.idx } else { def.first }, v)
    }

    /// Adds `n` documents of one value each whose rounded key at the current rounding is `key`, a key that
    /// is already counted (see [`AutoRun`]).
    fn add_existing(&mut self, key: i64, n: u64) {
        if n > 0 {
            *self.counts.entry(key).or_default() += n;
        }
    }

    /// After the last segment: the buckets of the shard at its final rounding, and for every remembered
    /// document the bucket it is collected into.
    pub fn finish(&mut self, d: &AggDef, def: &AutoDef) -> (BTreeMap<i64, Bucket>, Vec<i64>) {
        self.start(def);
        self.reround(def);
        let idx = self.idx;
        let buckets: BTreeMap<i64, Bucket> = std::mem::take(&mut self.counts)
            .into_iter()
            .map(|(k, n)| {
                let subs = d.subs.iter().map(new_state).collect();
                (k, Bucket { count: n, subs })
            })
            .collect();
        let keys = std::mem::take(&mut self.keys)
            .into_iter()
            .map(|k| def.coarser(idx, k))
            .collect();
        (buckets, keys)
    }

    /// The result of the shard.
    pub fn set_part(&mut self, buckets: BTreeMap<i64, Bucket>) {
        self.parts = vec![(self.idx, buckets.into_iter().collect())];
    }

    pub fn buckets_mut(&mut self) -> impl Iterator<Item = &mut Bucket> {
        let parts = self.parts.iter_mut().flat_map(|p| p.1.iter_mut());
        let out = self.out.iter_mut().flat_map(|o| o.2.iter_mut());
        parts.chain(out).map(|(_, b)| b)
    }

    pub fn merge(&mut self, from: AutoSt) {
        // a state that was reduced already goes on as one more shard
        if let Some((idx, _, buckets)) = self.out.take() {
            self.parts.push((idx, buckets));
        }
        self.too_many |= from.too_many;
        self.parts.extend(from.parts);
        if let Some((idx, _, buckets)) = from.out {
            self.parts.push((idx, buckets));
        }
    }

    /// The reduce of Elasticsearch's `InternalAutoDateHistogram`.
    pub fn reduce(&mut self, d: &AggDef, def: &AutoDef) {
        let parts = std::mem::take(&mut self.parts);
        if parts.is_empty() && self.out.is_some() {
            return;
        }
        let target = def.target;
        // buckets that become one: the first keeps its place and takes the others in, in order
        let reduce = |group: Vec<(i64, Bucket)>, key: Option<i64>| -> (i64, Bucket) {
            let mut it = group.into_iter();
            let (first_key, mut first) = it.next().unwrap_or_default();
            for (_, b) in it {
                merge_bucket(&d.subs, &mut first, b, true);
            }
            ext::settle(&d.subs, &mut first);
            (key.unwrap_or(first_key), first)
        };
        let merge_by = |list: Vec<(i64, Bucket)>, idx: usize| -> Vec<(i64, Bucket)> {
            let mut out = Vec::new();
            let mut group: Vec<(i64, Bucket)> = Vec::new();
            let mut key = None;
            for (k, mut b) in list {
                suborder::again(&d.subs, &mut b);
                let rounded = def.coarser(idx, k);
                if key.is_some() && key != Some(rounded) {
                    out.push(reduce(std::mem::take(&mut group), key));
                }
                key = Some(rounded);
                group.push((rounded, b));
            }
            if !group.is_empty() {
                out.push(reduce(group, key));
            }
            out
        };
        let merge_if_needed = |mut list: Vec<(i64, Bucket)>, mut idx: usize| {
            while list.len() as i64 > target.saturating_mul(LADDER[idx].max_inner()) && idx < LAST {
                idx += 1;
                list = merge_by(list, idx);
            }
            (list, idx)
        };
        // the coarsest rounding of the shards; their buckets in key order, those of the same unit together
        let mut idx = parts.iter().map(|p| p.0).max().unwrap_or(def.first).max(def.first);
        let mut lists: Vec<std::iter::Peekable<std::vec::IntoIter<(i64, Bucket)>>> =
            parts.into_iter().map(|p| p.1.into_iter().peekable()).collect();
        let mut heads: Vec<(i64, usize)> = Vec::new();
        let less = |a: &(i64, usize), b: &(i64, usize)| a.0 < b.0;
        let mut queue = ext::Heap::new(less);
        for (i, l) in lists.iter_mut().enumerate() {
            if let Some((k, _)) = l.peek() {
                queue.add((*k, i));
            }
        }
        let mut list: Vec<(i64, Bucket)> = Vec::new();
        let mut group: Vec<(i64, Bucket)> = Vec::new();
        let mut key = queue.top().map(|t| def.coarser(idx, t.0));
        while let Some(&(k, i)) = queue.top() {
            if Some(def.coarser(idx, k)) != key {
                list.push(reduce(std::mem::take(&mut group), None));
                key = Some(def.coarser(idx, k));
            }
            group.extend(lists[i].next());
            match lists[i].peek() {
                Some((next_key, _)) => queue.replace_top((*next_key, i)),
                None => {
                    queue.pop();
                }
            }
        }
        if !group.is_empty() {
            list.push(reduce(group, None));
        }
        heads.clear();
        (list, idx) = merge_if_needed(list, idx);
        if let (Some(first), Some(last)) = (list.first().map(|b| b.0), list.last().map(|b| b.0)) {
            // (Elasticsearch prepares its rounding for two units more on both sides, which go around at the ends)
            let more = 2 * LADDER[idx].rough_ms;
            let (from, to) = (first.wrapping_sub(more), last.wrapping_add(more));
            if from > to {
                crate::memgov::raise(EsError::reduce_failure(EsError::illegal(format!(
                    "[{from}] must be <= [{to}]"
                ))));
            }
        }
        // the gaps are filled at the rounding the span of the data asks for
        if let (Some(first), Some(last)) = (list.first().map(|b| b.0), list.last().map(|b| b.0)) {
            idx = appropriate_rounding(def, first, last, idx);
            let merged = merge_by(list, idx);
            list = Vec::with_capacity(merged.len());
            for (k, b) in merged {
                if let Some(&(last_key, _)) = list.last() {
                    let mut gap = def.after(idx, last_key);
                    while gap < k {
                        // a wide span at a coarse rounding would otherwise fill without end
                        if list.len() >= crate::query::limits::max_buckets() {
                            self.too_many = true;
                            break;
                        }
                        let mut empty = Bucket {
                            count: 0,
                            subs: d.subs.iter().map(new_state).collect(),
                        };
                        ext::settle(&d.subs, &mut empty);
                        suborder::filled(&d.subs, &mut empty);
                        list.push((gap, empty));
                        let after = def.after(idx, gap);
                        if after == gap {
                            break;
                        }
                        gap = after;
                    }
                }
                list.push((k, b));
            }
        }
        (list, idx) = merge_if_needed(list, idx);
        // neighbours are merged by the first multiple of the unit that brings the count down to the target
        let mut inner = 1;
        if list.len() as i64 > target {
            for interval in LADDER[idx].inner {
                let n = list.len() as i64;
                if n / interval + i64::from(n % interval != 0) <= target {
                    let mut merged = Vec::new();
                    let mut group: Vec<(i64, Bucket)> = Vec::new();
                    for (i, (k, mut b)) in list.into_iter().enumerate() {
                        suborder::again(&d.subs, &mut b);
                        if i as i64 % interval == 0 && !group.is_empty() {
                            merged.push(reduce(std::mem::take(&mut group), None));
                        }
                        let key = group.first().map_or(def.coarser(idx, k), |g| g.0);
                        group.push((key, b));
                    }
                    if !group.is_empty() {
                        merged.push(reduce(group, None));
                    }
                    list = merged;
                    inner = *interval;
                    break;
                }
            }
        }
        self.out = Some((idx, inner, list));
    }

    /// The buckets after the reduce and the interval they have, as the response names it.
    pub fn take(self, def: &AutoDef) -> (Vec<(i64, Bucket)>, String) {
        match self.out {
            Some((idx, inner, list)) => (list, format!("{inner}{}", LADDER[idx].abbreviation)),
            None => (Vec::new(), def.empty_interval()),
        }
    }
}

/// The rounding at which the span from the first to the last key takes few enough buckets: an estimate from
/// the lengths of the units first, then the count of the units themselves.
fn appropriate_rounding(def: &AutoDef, first: i64, last: i64, idx: usize) -> usize {
    if idx == LAST {
        return idx;
    }
    let target = def.target;
    let mut current = idx;
    let span = def.instant(last).saturating_sub(def.instant(first));
    for i in idx + 1..LADDER.len() {
        if span / LADDER[i].rough_ms < target.saturating_mul(LADDER[i].max_inner()) {
            current = i - 1;
            break;
        }
    }
    loop {
        let most = target.saturating_mul(LADDER[current].max_inner());
        let mut required = 0i64;
        let mut key = first;
        // (more than fit are not counted: the span may be the whole of a long)
        while key < last && required <= most {
            required += 1;
            let after = def.after(current, key);
            if after <= key {
                break;
            }
            key = after;
        }
        current += 1;
        if !(required > most && current < LADDER.len()) {
            return current - 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn def(target: i64) -> AutoDef {
        AutoDef {
            field: "t".into(),
            target,
            first: 0,
            zone: None,
            missing: None,
            many: false,
        }
    }

    #[test]
    fn rounding_and_next_follow_the_calendar() {
        let t = 1_709_210_096_789; // 2024-02-29T12:34:56.789Z
        assert_eq!(round(0, t), 1_709_210_096_000);
        assert_eq!(round(2, t), 1_709_208_000_000);
        assert_eq!(round(3, t), 1_709_164_800_000);
        assert_eq!(round(4, t), 1_706_745_600_000);
        assert_eq!(round(5, t), 1_704_067_200_000);
        assert_eq!(next(4, t), 1_709_251_200_000);
        assert_eq!(next(5, t), 1_735_689_600_000);
        assert_eq!(round(3, -1), -86_400_000);
    }

    #[test]
    fn a_shard_coarsens_while_it_collects() {
        let d = def(3);
        let mut st = AutoSt::default();
        // 200 seconds apart: more than 3 * 30 buckets of a second, so minutes
        for i in 0..200 {
            st.collect(&d, &[i * 1000], None, None);
        }
        assert_eq!(st.idx, 1);
        assert_eq!(st.counts.len(), 4);
        // two values 400 days apart: 14 months are more than 3 buckets of 3 months, so years
        let mut st = AutoSt::default();
        st.collect(&d, &[0], None, None);
        st.collect(&d, &[400 * 86_400_000], None, None);
        assert_eq!(st.idx, 5);
    }

    #[test]
    fn appropriate_rounding_counts_the_units() {
        let d = def(10);
        // 40 days at the rounding of days: 40 > 10 * 7 is false, days stay
        assert_eq!(appropriate_rounding(&d, 0, 40 * 86_400_000, 3), 3);
        // 100 days: more than 70 day buckets, months
        assert_eq!(appropriate_rounding(&d, 0, 100 * 86_400_000, 3), 4);
    }
}
