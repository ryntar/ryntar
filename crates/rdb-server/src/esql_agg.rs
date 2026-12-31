//! The aggregates of `STATS`: what each of them takes, what it keeps of the rows and what it gives.

use super::fun::{arithmetic, finite_number, int, num, ordinal, Arg};
use super::*;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum AggKind {
    Count,
    CountStar,
    Min,
    Max,
    Sum,
    Avg,
    Centroid,
    Extent,
    /// `COUNT_DISTINCT`, with the precision of its sketch
    Distinct(u32),
    Percentile(f64),
    /// `MEDIAN_ABSOLUTE_DEVIATION`
    Mad,
    StdDev,
    Variance,
    Values,
    /// how many, the greatest first
    Top(usize, bool),
    First,
    Last,
    WeightedAvg,
    /// `WEIGHTED_AVG` with a weight that is a constant
    WeighedAlike,
    Present,
    Absent,
    Sample(usize),
}

pub(super) const AGGREGATES: [&str; 23] = [
    "count",
    "min",
    "max",
    "sum",
    "avg",
    "st_centroid_agg",
    "st_extent_agg",
    "count_distinct",
    "percentile",
    "median",
    "median_absolute_deviation",
    "std_dev",
    "variance",
    "std_var",
    "values",
    "top",
    "first",
    "last",
    "earliest",
    "latest",
    "weighted_avg",
    "present",
    "absent",
];

pub(super) fn is_aggregate(name: &str) -> bool {
    AGGREGATES.contains(&name) || name == "sample"
}

/// The compression of the digests of `PERCENTILE`.
const COMPRESSION: f64 = 1000.0;

#[derive(Clone, Debug)]
pub(super) struct Agg {
    pub kind: AggKind,
    pub args: Vec<E>,
    /// `WHERE` after it
    pub filter: Option<E>,
    /// the types of its values and of its result
    pub of: Ty,
    pub ty: Ty,
    pub at: Src,
}

/// What an aggregate keeps.
#[derive(Default)]
pub(super) struct AggState {
    n: i64,
    sum: (f64, f64),
    whole: i128,
    /// the best value so far, and what it was chosen by
    best: Option<(V, V)>,
    more: Option<Box<More>>,
}

enum More {
    Sketch(crate::hll::Sketch),
    Digest(crate::aggmath::Digest),
    /// mean, sum of the squares of the distances from it
    Spread(f64, f64),
    Values(Vec<V>, std::collections::HashSet<String>),
    /// by what they are chosen, and the values
    Pairs(Vec<(V, V)>),
    /// a sample and the state of its random numbers
    Drawn(Vec<V>, u64),
    Geo(Geo),
}

#[derive(Default)]
struct Geo {
    x: (f64, f64),
    y: (f64, f64),
    /// `ST_CENTROID_AGG` over shapes: the dimension summed and the sum of the weights
    dim: Option<u8>,
    weight: f64,
    /// `ST_EXTENT_AGG`: min x, max x, min y, max y
    ext: Option<(f64, f64, f64, f64)>,
}

/// Elasticsearch's `CompensatedSum`.
pub(super) fn kahan(s: &mut (f64, f64), v: f64) {
    if !v.is_finite() {
        s.0 += v;
        return;
    }
    let corrected = v - s.1;
    let t = s.0 + corrected;
    s.1 = (t - s.0) - corrected;
    s.0 = t;
}

fn seed() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    crate::hll::mix64(now_ms() as u64 ^ n.rotate_left(40))
}

fn hashed(v: &V, ty: Ty) -> u64 {
    match v {
        V::I(i) => crate::hll::mix64(*i as u64),
        V::D(d) => crate::hll::mix64(d.to_bits()),
        V::S(s) if ty == Ty::Ip => crate::hll::murmur3_128_h1(&crate::ip::key_addr(s).unwrap_or_default()),
        V::S(s) => crate::hll::murmur3_128_h1(s.as_bytes()),
        v => crate::hll::murmur3_128_h1(group_key(v).as_bytes()),
    }
}

impl Agg {
    pub fn add(&self, st: &mut AggState, row: &[V], w: &mut Warnings) {
        if let Some(f) = &self.filter {
            if !matches!(eval(f, row, w), V::B(true)) {
                return;
            }
        }
        let own;
        let v = match self.args.first() {
            None => {
                st.n += 1;
                return;
            }
            // (looked at where it is: a row may be wide and an aggregate keeps little of it)
            Some(E::Col(i)) => &row[*i],
            Some(e) => {
                own = eval(e, row, w);
                &own
            }
        };
        match self.kind {
            AggKind::First | AggKind::Last => return self.ordered(st, v, eval(&self.args[1], row, w)),
            AggKind::Top(..) if self.args.len() > 1 => {
                let out = eval(&self.args[1], row, w);
                return self.top(st, v, Some(&out));
            }
            AggKind::Top(..) => return self.top(st, v, None),
            AggKind::WeightedAvg => {
                let by = eval(&self.args[1], row, w);
                let more = st.more.get_or_insert_with(|| Box::new(More::Spread(0.0, 0.0)));
                let More::Spread(weights, lost) = &mut **more else {
                    return;
                };
                let mut s = (*weights, *lost);
                by.each().iter().for_each(|by| kahan(&mut s, num(by)));
                (*weights, *lost) = s;
                match arith("*", v, &by, self.of) {
                    Ok(V::Null) => {}
                    Ok(V::I(i)) => (st.whole, st.n) = (st.whole + i128::from(i), st.n + 1),
                    Ok(v) => {
                        kahan(&mut st.sum, num(&v));
                        st.n += 1;
                    }
                    Err(t) => w.failed(self.at, t),
                }
                return;
            }
            _ => {}
        }
        for v in v.each() {
            self.one(st, v);
        }
    }

    fn one(&self, st: &mut AggState, v: &V) {
        st.n += 1;
        match self.kind {
            AggKind::Sum | AggKind::Avg | AggKind::WeighedAlike => match v {
                V::I(i) => st.whole += i128::from(*i),
                v => kahan(&mut st.sum, num(v)),
            },
            AggKind::Min | AggKind::Max => {
                let wanted = match self.kind {
                    AggKind::Min => std::cmp::Ordering::Less,
                    _ => std::cmp::Ordering::Greater,
                };
                if st.best.as_ref().is_none_or(|b| cmp_v(v, &b.0) == wanted) {
                    st.best = Some((v.copy(), V::Null));
                }
            }
            AggKind::Distinct(p) => {
                let more = st
                    .more
                    .get_or_insert_with(|| Box::new(More::Sketch(crate::hll::Sketch::new(p))));
                if let More::Sketch(s) = &mut **more {
                    // (it grows with what is put in, up to its registers)
                    if st.n <= 1 << p {
                        crate::memgov::made(8, "esql");
                    }
                    s.add(hashed(v, self.of));
                }
            }
            AggKind::Percentile(_) | AggKind::Mad => {
                let more = st
                    .more
                    .get_or_insert_with(|| Box::new(More::Digest(crate::aggmath::Digest::new(COMPRESSION))));
                if let More::Digest(d) = &mut **more {
                    if st.n <= 5 * COMPRESSION as i64 {
                        crate::memgov::made(16, "esql");
                    }
                    d.add(num(v));
                }
            }
            AggKind::StdDev | AggKind::Variance => {
                let more = st.more.get_or_insert_with(|| Box::new(More::Spread(0.0, 0.0)));
                if let More::Spread(mean, m2) = &mut **more {
                    let x = num(v);
                    let apart = x - *mean;
                    *mean += apart / st.n as f64;
                    *m2 += apart * (x - *mean);
                }
            }
            AggKind::Values => {
                let more = st
                    .more
                    .get_or_insert_with(|| Box::new(More::Values(vec![], Default::default())));
                if let More::Values(all, seen) = &mut **more {
                    let key = group_key(v);
                    if !seen.contains(&key) {
                        crate::memgov::made(key.len() + 48, "esql");
                        seen.insert(key);
                        all.push(v.copy());
                    }
                }
            }
            AggKind::Sample(most) => {
                let more = st.more.get_or_insert_with(|| Box::new(More::Drawn(vec![], seed())));
                if let More::Drawn(all, random) = &mut **more {
                    if all.len() < most {
                        all.push(v.copy());
                        return;
                    }
                    *random = crate::hll::mix64(random.wrapping_add(0x9E37_79B9_7F4A_7C15));
                    let at = (*random % st.n as u64) as usize;
                    if at < most {
                        all[at] = v.copy();
                    }
                }
            }
            AggKind::Centroid | AggKind::Extent => {
                let more = st.more.get_or_insert_with(|| Box::new(More::Geo(Geo::default())));
                if let More::Geo(g) = &mut **more {
                    let counts = if self.kind == AggKind::Centroid {
                        g.centroid(v)
                    } else {
                        g.extent(v)
                    };
                    if !counts {
                        st.n -= 1;
                    }
                }
            }
            _ => {}
        }
    }

    fn ordered(&self, st: &mut AggState, v: &V, by: V) {
        let wanted = match self.kind {
            AggKind::First => std::cmp::Ordering::Less,
            _ => std::cmp::Ordering::Greater,
        };
        let mut each = by.each().iter();
        let key = each.next().map_or(V::Null, |first| {
            each.fold(first, |b, k| if cmp_v(k, b) == wanted { k } else { b })
                .clone()
        });
        st.n += 1;
        let better = match &st.best {
            None => true,
            Some((_, had)) => !key.is_null() && (had.is_null() || cmp_v(&key, had) == wanted),
        };
        if better {
            st.best = Some((v.copy(), key));
        }
    }

    fn top(&self, st: &mut AggState, v: &V, out: Option<&V>) {
        let AggKind::Top(most, greatest) = self.kind else {
            return;
        };
        let more = st.more.get_or_insert_with(|| Box::new(More::Pairs(vec![])));
        let More::Pairs(all) = &mut **more else { return };
        let outs = match out {
            None => &[V::Null][..],
            Some(o) => o.each(),
        };
        st.n += 1;
        for v in v.each() {
            crate::util::paced(outs.len());
            for o in outs {
                // (from `most` on those before are in order: the last of them is what a value has to be better than)
                if all.len() >= most {
                    let better = |(k, _): &(V, V)| {
                        let order = cmp_v(v, k);
                        order.is_ne() && order.is_gt() == greatest
                    };
                    if !most.checked_sub(1).is_some_and(|last| better(&all[last])) {
                        continue;
                    }
                }
                all.push((v.copy(), o.copy()));
                if all.len() == most || all.len() == most.saturating_add(most.max(64)) {
                    cut(all, most, greatest);
                }
            }
        }
    }

    pub fn result(&self, st: AggState, w: &mut Warnings) -> V {
        let mut told = |r: fun::R| {
            r.unwrap_or_else(|t| {
                w.failed(self.at, t);
                V::Null
            })
        };
        let n = st.n as f64;
        match self.kind {
            AggKind::Count | AggKind::CountStar => return V::I(st.n),
            AggKind::Present => return V::B(st.n > 0),
            AggKind::Absent => return V::B(st.n == 0),
            AggKind::Distinct(_) if st.n == 0 => return V::I(0),
            _ if st.n == 0 => return V::Null,
            _ => {}
        }
        match (self.kind, st.more.map(|m| *m)) {
            (AggKind::Sum, _) if self.ty == Ty::Double => told(finite_number(st.sum.0)),
            (AggKind::Sum, _) => told(
                i64::try_from(st.whole)
                    .map(V::I)
                    .map_err(|_| arithmetic("long overflow")),
            ),
            // (whole numbers are summed as they are but for the longest, which may not fit)
            (AggKind::WeighedAlike, _) if i64::try_from(st.whole).is_err() => told(Err(arithmetic("long overflow"))),
            (AggKind::Avg | AggKind::WeighedAlike, _) => told(finite_number((st.sum.0 + st.whole as f64) / n)),
            (AggKind::WeightedAvg, Some(More::Spread(weights, _))) => {
                told(match (st.sum.0 + st.whole as f64) / weights {
                    _ if i64::try_from(st.whole).is_err() => Err(arithmetic("long overflow")),
                    d if d.is_finite() => Ok(V::D(d)),
                    _ => Err(arithmetic("/ by zero")),
                })
            }
            (AggKind::Min | AggKind::Max | AggKind::First | AggKind::Last, _) => st.best.map_or(V::Null, |b| b.0),
            (AggKind::Distinct(_), Some(More::Sketch(s))) => V::I(s.estimate() as i64),
            (AggKind::Percentile(p), Some(More::Digest(mut d))) if (0.0..=100.0).contains(&p) => {
                d.quantile(p / 100.0).map_or(V::Null, V::D)
            }
            (AggKind::Mad, Some(More::Digest(mut d))) => d.mad().map_or(V::Null, V::D),
            (AggKind::Variance, Some(More::Spread(_, m2))) => told(finite_number(m2 / n)),
            (AggKind::StdDev, Some(More::Spread(_, m2))) => told(finite_number((m2 / n).sqrt())),
            (AggKind::Values, Some(More::Values(all, _))) => V::many(all),
            (AggKind::Sample(_), Some(More::Drawn(all, _))) => V::many(all),
            (AggKind::Top(most, greatest), Some(More::Pairs(mut all))) => {
                cut(&mut all, most, greatest);
                let second = self.args.len() > 1;
                V::many(all.into_iter().map(|(k, o)| if second { o } else { k }).collect())
            }
            (AggKind::Centroid, Some(More::Geo(g))) if g.weight != 0.0 => V::P(g.y.0 / g.weight, g.x.0 / g.weight),
            (AggKind::Extent, Some(More::Geo(g))) => g
                .ext
                .map_or(V::Null, |(minx, maxx, miny, maxy)| boxed(minx, maxx, miny, maxy)),
            _ => V::Null,
        }
    }
}

/// Puts pairs in order, equal ones as they came, and drops those past the first `most`.
fn cut(all: &mut Vec<(V, V)>, most: usize, greatest: bool) {
    crate::util::paced(1 + all.len() / 16);
    all.sort_by(|(a, _), (b, _)| if greatest { cmp_v(b, a) } else { cmp_v(a, b) });
    all.truncate(most);
}

impl Geo {
    /// Whether the value has a centroid.
    fn centroid(&mut self, v: &V) -> bool {
        match v {
            V::P(lat, lon) => {
                let (qlat, qlon) = quantized(*lat, *lon);
                kahan(&mut self.x, qlon);
                kahan(&mut self.y, qlat);
                self.weight += 1.0;
            }
            V::Shape(s) => {
                let Some((dim, wt, lat, lon)) = crate::geo::shape_centroid(&s.rings()) else {
                    return false;
                };
                if self.dim.is_none_or(|d| dim > d) {
                    (self.x, self.y, self.weight, self.dim) = ((0.0, 0.0), (0.0, 0.0), 0.0, Some(dim));
                }
                if self.dim == Some(dim) {
                    kahan(&mut self.x, lon);
                    kahan(&mut self.y, lat);
                    self.weight += wt;
                }
            }
            _ => return false,
        }
        true
    }

    fn extent(&mut self, v: &V) -> bool {
        let (miny, maxy, minx, maxx) = match v {
            V::P(lat, lon) => (*lat, *lat, *lon, *lon),
            V::Shape(s) => crate::geo::bbox(&s.rings()),
            _ => return false,
        };
        self.ext = Some(match self.ext {
            None => (minx, maxx, miny, maxy),
            Some((a, b, c, d)) => (a.min(minx), b.max(maxx), c.min(miny), d.max(maxy)),
        });
        true
    }
}

const NUMBERS: &str = "numeric except unsigned_long or counter types";

impl Ctx<'_> {
    /// An aggregate with arguments that have been compiled: over the columns before `STATS`.
    pub(super) fn aggregate(&self, n: &Node, name: &str, mut args: Vec<Arg>, cols: &[Col]) -> EsResult<Agg> {
        let at = Src::of(n);
        let made = |kind, args: Vec<Arg>, of: Ty, ty: Ty| Agg {
            kind,
            args: args.into_iter().map(|a| a.0).collect(),
            filter: None,
            of,
            ty,
            at,
        };
        // (its star is no argument)
        if name == "count" && args.is_empty() {
            return Ok(made(AggKind::CountStar, args, Ty::Null, Ty::Long));
        }
        let arity = match name {
            "count_distinct" => (1, 2),
            "percentile" | "first" | "last" | "weighted_avg" | "sample" => (2, 2),
            "top" => (2, 4),
            _ => (1, 1),
        };
        self.arity(n, canonical(name), args.len(), arity)?;
        let t = args[0].1;
        let spans = matches!(t, Ty::DatePeriod | Ty::TimeDuration);
        let arg = args[0].2.clone();
        let refuse = |which: &str, wanted: &str| Err(self.type_err(n, which, &arg, t, wanted));
        let numeric = t.numeric() || t == Ty::Null;
        let two = |args: &[Arg]| args.len() == 2;
        Ok(match name {
            "count" | "present" | "absent" => {
                // (a span is no value of a row)
                if spans {
                    args[0].0 = E::Lit(V::Null);
                }
                let kind = match name {
                    "count" => AggKind::Count,
                    "present" => AggKind::Present,
                    _ => AggKind::Absent,
                };
                made(kind, args, t, if name == "count" { Ty::Long } else { Ty::Boolean })
            }
            "st_centroid_agg" | "st_extent_agg" => {
                if t == Ty::Null {
                    return Ok(made(AggKind::Values, args, t, t));
                }
                if !t.spatial() {
                    return refuse("", "geo_point, cartesian_point, geo_shape or cartesian_shape");
                }
                match name {
                    "st_centroid_agg" => made(AggKind::Centroid, args, t, Ty::GeoPoint),
                    _ => made(AggKind::Extent, args, t, Ty::GeoShape),
                }
            }
            "sum" | "avg" => {
                if !numeric {
                    return refuse(
                        "",
                        "aggregate_metric_double, exponential_histogram, tdigest or numeric except unsigned_long or counter types",
                    );
                }
                match (name, t) {
                    ("avg", _) => made(AggKind::Avg, args, t, Ty::Double),
                    (_, Ty::Integer) => made(AggKind::Sum, args, t, Ty::Long),
                    _ => made(AggKind::Sum, args, t, t),
                }
            }
            "median" => {
                if !numeric {
                    return refuse("", &format!("exponential_histogram, tdigest or {NUMBERS}"));
                }
                made(AggKind::Percentile(50.0), args, t, Ty::Double)
            }
            "median_absolute_deviation" | "std_dev" | "variance" | "std_var" => {
                if !numeric {
                    return refuse("", NUMBERS);
                }
                let kind = match name {
                    "median_absolute_deviation" => AggKind::Mad,
                    "variance" | "std_var" => AggKind::Variance,
                    _ => AggKind::StdDev,
                };
                made(kind, args, t, Ty::Double)
            }
            "min" | "max" => {
                if spans
                    || matches!(
                        t,
                        Ty::GeoPoint
                            | Ty::GeoShape
                            | Ty::Geohash
                            | Ty::Geotile
                            | Ty::Geohex
                            | Ty::Source
                            | Ty::Flattened
                            | Ty::DateRange
                    )
                {
                    return refuse("", "boolean, date, ip, string, version, aggregate_metric_double, exponential_histogram, tdigest or numeric except counter types");
                }
                let kind = if name == "min" { AggKind::Min } else { AggKind::Max };
                made(kind, args, t, t.keyword())
            }
            "values" => {
                if spans || t == Ty::Source {
                    return refuse("", "any type except counter types, dense_vector, aggregate_metric_double, tdigest, histogram, or exponential_histogram");
                }
                made(AggKind::Values, args, t, t.keyword())
            }
            "count_distinct" => {
                if spans
                    || matches!(
                        t,
                        Ty::UnsignedLong
                            | Ty::Source
                            | Ty::GeoPoint
                            | Ty::GeoShape
                            | Ty::Geohash
                            | Ty::Geotile
                            | Ty::Geohex
                            | Ty::DateRange
                    )
                {
                    return refuse("", "any exact type except unsigned_long, _source, or counter types");
                }
                let mut threshold = 3000;
                if two(&args) {
                    let (e, t, a) = args.swap_remove(1);
                    if !matches!(t, Ty::Integer | Ty::Long | Ty::UnsignedLong | Ty::Null) {
                        return Err(self.type_err(n, "second ", &a, t, "integer"));
                    }
                    threshold = match e {
                        E::Lit(V::Null) if args[0].1 == Ty::Null => 0,
                        E::Lit(V::Null) => {
                            return Err(self.err(
                                n,
                                format!("second argument of [{}] cannot be null, received [null]", self.text(n)),
                            ))
                        }
                        E::Lit(v) if fun::written_constant(&a) => int(&v).max(0) as u64,
                        _ => return Err(self.not_constant(n, "second ", &a)),
                    };
                }
                let p = crate::hll::precision_from_threshold(threshold);
                made(AggKind::Distinct(p), args, t, Ty::Long)
            }
            "percentile" => {
                if !numeric {
                    return refuse(
                        "first ",
                        "exponential_histogram, tdigest or numeric except unsigned_long",
                    );
                }
                let (e, t1, a) = args.swap_remove(1);
                if !(t1.numeric() || t1 == Ty::Null) {
                    return Err(self.type_err(n, "second ", &a, t1, "numeric except unsigned_long"));
                }
                let (E::Lit(p), true) = (e, fun::written_constant(&a)) else {
                    return Err(self.not_constant(n, "second ", &a));
                };
                if p.is_null() {
                    return Err(self.no_null(n, "second "));
                }
                made(AggKind::Percentile(num(&p)), args, t, Ty::Double)
            }
            "earliest" | "latest" => {
                if spans {
                    return refuse("", FIRST);
                }
                let Some(i) = cols.iter().rposition(|c| c.name == "@timestamp") else {
                    return Err(self.err(n, format!("[{}] requires the [@timestamp] field, which was either not present in the source index, or has been dropped or renamed", self.text(n))));
                };
                args.push((E::Col(i), cols[i].ty, arg));
                let kind = if name == "earliest" {
                    AggKind::First
                } else {
                    AggKind::Last
                };
                made(kind, args, t, t.keyword())
            }
            "first" | "last" => {
                if spans || t == Ty::Source {
                    return refuse("first ", FIRST);
                }
                let (_, t1, a) = &args[1];
                if !matches!(t1, Ty::Integer | Ty::Long | Ty::Datetime | Ty::DateNanos | Ty::Null) {
                    return Err(self.type_err(n, "second ", a, *t1, "int or long or date_nanos or datetime"));
                }
                let kind = if name == "first" { AggKind::First } else { AggKind::Last };
                made(kind, args, t, t.keyword())
            }
            "weighted_avg" => {
                for (i, (_, t, a)) in args.iter().enumerate() {
                    if !(t.numeric() || *t == Ty::Null) {
                        return Err(self.type_err(n, ordinal(i), a, *t, NUMBERS));
                    }
                }
                if let (E::Lit(v), true) = (&args[1].0, fun::written_constant(&args[1].2)) {
                    if v.is_null() || v.f64() == Some(0.0) {
                        return Err(self.err(
                            n,
                            format!(
                                "SECOND argument of [{}] cannot be null or 0, received [{}]",
                                self.text(n),
                                self.text(&args[1].2)
                            ),
                        ));
                    }
                    args.truncate(1);
                    return Ok(made(AggKind::WeighedAlike, args, t, Ty::Double));
                }
                let of = if t.numeric() && args[1].1.numeric() {
                    fun::wider(t, args[1].1)
                } else {
                    Ty::Double
                };
                made(AggKind::WeightedAvg, args, of, Ty::Double)
            }
            "sample" => {
                if spans {
                    return refuse("first ", "any type except counter types, dense_vector, aggregate_metric_double, tdigest, histogram, exponential_histogram, or date_range");
                }
                if t == Ty::Null {
                    return Ok(made(AggKind::Values, args, t, t));
                }
                let most = self.most(n, &args[1])?;
                args.truncate(1);
                made(AggKind::Sample(most), args, t, t.keyword())
            }
            "top" => {
                let ordered =
                    |t: Ty| matches!(t, Ty::Boolean | Ty::Datetime | Ty::Ip | Ty::Null) || t.string() || t.numeric();
                if !ordered(t) {
                    return refuse(
                        "first ",
                        "boolean, date, ip, string or numeric except unsigned_long or counter types",
                    );
                }
                if t == Ty::Null {
                    return Ok(made(AggKind::Values, args, t, t));
                }
                let most = self.most(n, &args[1])?;
                let mut greatest = false;
                if let Some((e, t2, a)) = args.get(2) {
                    if !matches!(t2, Ty::Keyword | Ty::Null) {
                        return Err(self.type_err(n, "third ", a, *t2, "keyword"));
                    }
                    greatest = match e {
                        E::Lit(V::Null) => return Err(self.no_null(n, "third ")),
                        E::Lit(V::S(s)) if s.eq_ignore_ascii_case("asc") => false,
                        E::Lit(V::S(s)) if s.eq_ignore_ascii_case("desc") => true,
                        E::Lit(v) => {
                            return Err(self.err(
                                n,
                                format!(
                                    "Invalid order value in [{}], expected [ASC, DESC] but got [{}]",
                                    self.text(n),
                                    parse::written_plain(v)
                                ),
                            ))
                        }
                        _ => {
                            return Err(self.err(
                                a,
                                format!(
                                    "Order must be a valid string in [{}], found [{}]",
                                    self.text(n),
                                    self.text(a)
                                ),
                            ))
                        }
                    };
                }
                let mut ty = t.keyword();
                if let Some((_, t3, a)) = args.get(3) {
                    if !(matches!(t3, Ty::Integer | Ty::Long | Ty::Double | Ty::Datetime | Ty::Null) || ordered(*t3)) {
                        return Err(self.type_err(
                            n,
                            "fourth ",
                            a,
                            *t3,
                            "boolean, date, ip, string or numeric except unsigned_long or counter types",
                        ));
                    }
                    ty = t3.keyword();
                }
                args.drain(1..args.len().min(3));
                made(AggKind::Top(most, greatest), args, t, ty)
            }
            _ => return Err(function_error(self.src, n.at, name)),
        })
    }

    fn no_null(&self, n: &Node, which: &str) -> EsError {
        self.err(
            n,
            format!("{which}argument of [{}] cannot be null, received [null]", self.text(n)),
        )
    }

    /// The number of values `TOP` and `SAMPLE` give.
    fn most(&self, n: &Node, (e, t, a): &Arg) -> EsResult<usize> {
        if !matches!(t, Ty::Integer | Ty::Null) {
            return Err(self.type_err(n, "second ", a, *t, "integer"));
        }
        match e {
            E::Lit(V::Null) => Err(self.no_null(n, "second ")),
            E::Lit(V::I(i)) if *i > 0 => Ok(*i as usize),
            E::Lit(v) => Err(self.err(
                n,
                format!(
                    "Limit must be greater than 0 in [{}], found [{}]",
                    self.text(n),
                    parse::written_plain(v)
                ),
            )),
            _ => Err(self.err(
                a,
                format!(
                    "Limit must be a constant integer in [{}], found [{}]",
                    self.text(n),
                    self.text(a)
                ),
            )),
        }
    }
}

const FIRST: &str = "boolean, date, dense_vector, exponential_histogram, flattened, ip, string, tdigest or numeric except counter types";

fn canonical(name: &str) -> &str {
    match name {
        "std_var" => "variance",
        n => n,
    }
}
