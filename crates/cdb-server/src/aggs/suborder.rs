//! The order of the sub-aggregations of a bucket (and of the top level) in a response.
//!
//! A shard lists them as the request does. Elasticsearch's reduce gathers the aggregations it reduces by name in
//! a Java map (`AggregatorsReducer`) and lists them in the order of that map, so every reduce a bucket goes
//! through can reorder them ([`Pass`]). What goes through a map, also on a single shard:
//!
//! * the buckets of every aggregation but the terms-like ones, once per reduce (`BucketReducer`,
//!   `InternalSingleBucketAggregation.getLeaderReducer`); `auto_date_histogram` and `variable_width_histogram`
//!   reduce some of their buckets several times;
//! * a bucket of `terms`, `multi_terms` and `rare_terms` only when two or more shards had it, and the top level
//!   only when two or more shards answered (`InternalAggregations.reduce` of one result keeps its order);
//! * not the empty buckets a histogram fills its gaps with.
//!
//! The map is not the one of `put`: `computeIfAbsent` looks whether the table must grow *before* it inserts, and
//! puts the new entry at the *head* of its slot. So two names stay in a table of two slots unless a second result
//! comes ([`Pass::Many`]: its first look finds the table over its threshold), and names that share a slot come
//! out last first.
//!
//! Checked against ES 9.5.7: the recorded answers of one small shard (`random_sampler` buckets, `es_recorded`)
//! and of geonames on one and on five shards (terms, histogram, filter, range, top level; two and five
//! sub-aggregations). Not modelled, since it depends on the processors and segments of the node: a large shard is
//! searched in concurrent slices, whose results are reduced on the shard first, one more pass for all of it.

use super::{is_pipeline, AggDef, Bucket, Kind, NumsOp, RenderCx, St};
use crate::aggs::ext::XSt;
use std::rc::Rc;

/// One reduce of a bucket.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Pass {
    /// the sub-aggregations are handed on in their order (those below them are still reduced)
    Keep = 1,
    /// a single bucket went through the map
    One = 2,
    /// two or more did
    Many = 3,
}

/// The reduces of a bucket, the first in the lowest bits (two bits each; 32 fit, further ones are dropped).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, serde::Serialize, serde::Deserialize)]
pub struct Passes(u64);

impl Passes {
    pub(super) fn of(p: Pass) -> Passes {
        Passes(p as u64)
    }

    fn len(self) -> u32 {
        (64 - self.0.leading_zeros()).div_ceil(2)
    }

    fn push(&mut self, p: Pass) {
        if self.len() < 32 {
            self.0 |= (p as u64) << (2 * self.len());
        }
    }

    fn set_last(&mut self, p: Pass) {
        let at = 2 * (self.len().max(1) - 1);
        self.0 = self.0 & !(3 << at) | (p as u64) << at;
    }

    fn iter(self) -> impl Iterator<Item = Pass> {
        (0..self.len()).map(move |i| match self.0 >> (2 * i) & 3 {
            1 => Pass::Keep,
            2 => Pass::One,
            _ => Pass::Many,
        })
    }

    /// The same reduces with `from` read as `to`.
    fn with(self, from: Pass, to: Pass) -> Passes {
        let mut out = Passes(0);
        for p in self.iter() {
            out.push(if p == from { to } else { p });
        }
        out
    }
}

/// How the reduces of a bucket are known.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Buckets {
    /// every shard sends the bucket (filters, ranges, samplers ...): reduced as the bucket around it
    Fixed,
    /// a bucket only the shards with documents in it send
    Keyed,
    /// the same of a terms-like aggregation, where a single bucket keeps its order
    Terms,
}

/// Whether some order below a bucket with the sub-aggregations `subs`, or the last digit of a centroid
/// ([`NumsOp::alone`]), depends on its reduces.
fn matters(subs: &[AggDef]) -> bool {
    let centroid = |d: &AggDef| {
        matches!(
            d.kind,
            Kind::Nums {
                op: NumsOp::GeoCentroid,
                ..
            }
        )
    };
    subs.iter().filter(|d| !is_pipeline(&d.kind)).nth(1).is_some()
        || subs.iter().any(|d| centroid(d) || matters(&d.subs))
}

/// The reduces noted at a bucket, as one more state after those of its sub-aggregations. A bucket without the
/// note went through one reduce alone ([`Pass::One`]).
fn note<'a>(subs: &[AggDef], b: &'a mut Bucket) -> &'a mut Passes {
    if b.subs.len() == subs.len() {
        b.subs.push(St::Passes(Passes::of(Pass::One)));
    }
    match b.subs.last_mut() {
        Some(St::Passes(p)) => p,
        _ => unreachable!("the note is the last state"),
    }
}

/// Another bucket was merged into `b`.
pub(super) fn merged(subs: &[AggDef], b: &mut Bucket) {
    if matters(subs) {
        note(subs, b).set_last(Pass::Many);
    }
}

/// `b` was made by the reduce itself (a gap of a histogram).
pub(super) fn filled(subs: &[AggDef], b: &mut Bucket) {
    if matters(subs) {
        note(subs, b).set_last(Pass::Keep);
    }
}

/// `b`, reduced already, goes through one more reduce, and with it all buckets below it.
pub(super) fn again(subs: &[AggDef], b: &mut Bucket) {
    if !matters(subs) {
        return;
    }
    note(subs, b).push(Pass::One);
    for (d, s) in subs.iter().zip(b.subs.iter_mut()) {
        let each = |b: &mut Bucket| again(&d.subs, b);
        match s {
            St::Terms { buckets, .. } => buckets.values_mut().for_each(each),
            St::Hist(h, _) => h.values_mut().for_each(each),
            St::Comp(m, _) | St::MTerms(m, ..) => m.values_mut().for_each(each),
            St::One(b) | St::Rev(b, _) => each(b),
            St::Many(bs) => bs.iter_mut().for_each(each),
            St::X(x) => match &mut **x {
                XSt::Buckets(m) => m.values_mut().for_each(each),
                XSt::Sampler { bucket, .. } | XSt::Random(bucket) => each(bucket),
                XSt::Sig(s) => s.buckets_mut().for_each(each),
                XSt::Auto(a) => a.buckets_mut().for_each(each),
                XSt::Vwh(v) => v.buckets_mut().for_each(each),
                XSt::TopM { .. } | XSt::Stats(_) => {}
            },
            _ => {}
        }
    }
}

/// The order in which the reduces of a bucket leave its sub-aggregations, as positions in `subs` (without the
/// pipelines), and the reduces of the fixed buckets below it.
pub(super) fn order(
    subs: &[AggDef],
    states: &mut Vec<St>,
    kind: Buckets,
    cx: &RenderCx<'_>,
) -> (Option<Rc<[usize]>>, Passes) {
    let note = match states.len() > subs.len() {
        true => states.pop(),
        false => None,
    };
    let mut passes = match (kind, note) {
        (Buckets::Fixed, _) => cx.passes.get(),
        (_, Some(St::Passes(p))) => p,
        _ => Passes::of(Pass::One),
    };
    let below = passes.with(Pass::Keep, Pass::One);
    if kind == Buckets::Terms {
        passes = passes.with(Pass::One, Pass::Keep);
    }
    if passes.iter().any(|p| p != Pass::Keep) {
        for (d, s) in subs.iter().zip(states.iter_mut()) {
            if let (Kind::Nums { op, .. }, St::Nums(acc)) = (&d.kind, s) {
                op.alone(acc);
            }
        }
    }
    if subs.iter().filter(|d| !is_pipeline(&d.kind)).nth(1).is_none() || passes.iter().all(|p| p == Pass::Keep) {
        return (None, below);
    }
    // (the buckets of one aggregation mostly share their reduces)
    let key = (subs.as_ptr() as usize, passes);
    let known = cx.orders.borrow().get(&key).cloned();
    let order = known.unwrap_or_else(|| {
        let plain: Vec<usize> = (0..subs.len()).filter(|&i| !is_pipeline(&subs[i].kind)).collect();
        let names: Vec<&str> = plain.iter().map(|&i| subs[i].name.as_str()).collect();
        let order: Rc<[usize]> = reduced(&names, passes).into_iter().map(|i| plain[i]).collect();
        cx.orders.borrow_mut().insert(key, order.clone());
        order
    });
    (Some(order), below)
}

/// The positions of `names` in the order the reduces `passes` leave them.
pub(super) fn reduced(names: &[&str], passes: Passes) -> Vec<usize> {
    let mut order: Vec<usize> = (0..names.len()).collect();
    for p in passes.iter() {
        if p != Pass::Keep {
            order = map_order(names, &order, p == Pass::Many);
        }
    }
    order
}

/// `new HashMap<>(n)` filled by `computeIfAbsent` with the names in the order `from`, and looked at again for a
/// second result (`many`); the order of its `values()`.
fn map_order(names: &[&str], from: &[usize], many: bool) -> Vec<usize> {
    let hash = |i: usize| {
        let h = super::xstats::java_string_hash(names[i]) as u32;
        (h ^ (h >> 16)) as usize
    };
    // (each slot from its last entry to its first: a new one comes in front)
    // (twice the slots, the entries of each in the order they had)
    let grow = |slots: &mut Vec<Vec<usize>>| {
        let mut wide = vec![Vec::new(); slots.len() * 2];
        for i in slots.drain(..).flatten() {
            let at = hash(i) & (wide.len() - 1);
            wide[at].push(i);
        }
        *slots = wide;
    };
    let mut slots: Vec<Vec<usize>> = vec![Vec::new(); from.len().max(1).next_power_of_two()];
    for (size, &i) in from.iter().enumerate() {
        if size > slots.len() * 3 / 4 {
            grow(&mut slots);
        }
        let at = hash(i) & (slots.len() - 1);
        // (a slot that reaches eight entries makes a small table grow instead of becoming a tree)
        let crowded = slots[at].len() >= 7 && slots.len() < 64;
        slots[at].push(i);
        if crowded {
            grow(&mut slots);
        }
    }
    if many && from.len() > slots.len() * 3 / 4 {
        grow(&mut slots);
    }
    slots.into_iter().flat_map(|s| s.into_iter().rev()).collect()
}

/// Whether the buckets of an aggregation are fixed by the request.
pub(super) fn of_kind(d: &AggDef) -> Buckets {
    match &d.kind {
        Kind::Terms { .. } | Kind::MultiTerms { .. } => Buckets::Terms,
        Kind::Filters { adjacency: Some(_), .. } | Kind::Histogram { .. } => Buckets::Keyed,
        Kind::Composite { .. } | Kind::IpPrefix { .. } | Kind::TimeSeries { .. } => Buckets::Keyed,
        Kind::X(x) => x.bucket_order(),
        _ => Buckets::Fixed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(names: &str, passes: &[Pass]) -> String {
        let names: Vec<&str> = names.split(' ').collect();
        let mut p = Passes(0);
        passes.iter().for_each(|x| p.push(*x));
        let got: Vec<&str> = reduced(&names, p).into_iter().map(|i| names[i]).collect();
        got.join(" ")
    }

    /// What ES 9.5.7 answered, for each number of reduces the request and the shards lead to.
    #[test]
    fn orders_recorded_from_elasticsearch() {
        use Pass::{Many, One};
        for (names, passes, want) in [
            // `random_sampler` on one small shard
            ("avg c", &[One][..], "c avg"),
            ("c s mx t st", &[One], "st mx s c t"),
            // and on three shards
            ("s h", &[Many], "h s"),
            // geonames, terms over a field with many terms (no slices): one shard, five shards
            ("zz a m x1 s", &[Pass::Keep], "zz a m x1 s"),
            ("zz a m x1 s", &[Many], "zz x1 a s m"),
            ("s e", &[Many], "e s"),
            // geonames, a filter: the slices of a shard are reduced, then the shard alone or with four others
            ("s e", &[Many, One], "s e"),
            ("s e", &[Many, Many], "e s"),
            ("zz a m x1 s", &[Many, One], "zz a x1 s m"),
            ("zz a m x1 s", &[Many, Many], "zz a x1 s m"),
            // geonames, the top level of five shards, and of one (its slices alone)
            ("zz a m x1 s", &[Many, Many], "zz a x1 s m"),
            ("zz a m x1 s", &[Many], "zz x1 a s m"),
            ("b a", &[Many], "a b"),
            ("s e h", &[Many], "h e s"),
        ] {
            assert_eq!(order(names, passes), want, "{names}: {passes:?}");
        }
    }

    #[test]
    fn passes_as_bits() {
        let mut p = Passes::of(Pass::One);
        p.push(Pass::Keep);
        p.push(Pass::Many);
        p.set_last(Pass::One);
        assert_eq!(p.iter().collect::<Vec<_>>(), [Pass::One, Pass::Keep, Pass::One]);
        let w = p.with(Pass::One, Pass::Many);
        assert_eq!(w.iter().collect::<Vec<_>>(), [Pass::Many, Pass::Keep, Pass::Many]);
        for _ in 0..40 {
            p.push(Pass::Many);
        }
        assert_eq!(p.len(), 32);
    }
}
