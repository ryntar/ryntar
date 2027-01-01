//! Geometry for geo_bounding_box and geo_shape (intersects). Points are quantized as in Lucene (`GeoEncodingUtils`),
//! so that rectangle boundaries match Elasticsearch.
use std::collections::HashMap;

pub(crate) type Rings = Vec<Vec<(f64, f64)>>;

const LAT_DECODE: f64 = 180.0 / 4294967296.0;
const LON_DECODE: f64 = 360.0 / 4294967296.0;

/// `1 / LAT_DECODE` and `1 / LON_DECODE`, rounded (the decode steps are exact, their inverses are not).
const LAT_INV: f64 = 4294967296.0 / 180.0;
const LON_INV: f64 = 4294967296.0 / 360.0;

/// `(x / step).floor() as i64` without the division and the call of `floor` (not an instruction on x86-64
/// before SSE4.1) where that gives the same integer: `q = x · inv` is within 2⁻²⁰ of the exact quotient
/// for `|q| < 2³²` (two roundings of relative error 2⁻⁵³ each), and the rounded quotient `x / step` is
/// within 2⁻²¹ of it, so when `q` lies farther than 2⁻¹² from a whole number both have the same floor.
/// A value on the lattice (`x` is exactly `n · step`, a product without rounding for these steps and
/// `|n| ≤ 2³²`) has the quotient `n` exactly. Otherwise (about one value in 2,000 off the lattice, and NaN,
/// infinities, out-of-range values) the division decides.
#[inline(always)]
fn floor_div(x: f64, inv: f64, step: f64) -> i64 {
    const EPS: f64 = 1.0 / 4096.0;
    let q = x * inv;
    if q.abs() < 4294967296.0 {
        let t = q as i64; // (truncation toward zero)
        let f = t - ((t as f64) > q) as i64;
        let frac = q - f as f64;
        if frac > EPS && frac < 1.0 - EPS {
            return f;
        }
        let n = if frac <= EPS { f } else { f + 1 };
        if n as f64 * step == x {
            return n;
        }
    }
    (x / step).floor() as i64
}

#[inline]
pub(crate) fn enc_lat(lat: f64) -> i64 {
    if lat >= 90.0 {
        return i32::MAX as i64;
    }
    floor_div(lat, LAT_INV, LAT_DECODE)
}
#[inline]
pub(crate) fn enc_lon(lon: f64) -> i64 {
    if lon >= 180.0 {
        return i32::MAX as i64;
    }
    floor_div(lon, LON_INV, LON_DECODE)
}

/// Degrees of latitude per step of Lucene's 32-bit encoding.
pub const LAT_STEP: f64 = LAT_DECODE;
/// Degrees of longitude per step of Lucene's 32-bit encoding.
pub const LON_STEP: f64 = LON_DECODE;

/// A point in Lucene's 32-bit encoding (`GeoEncodingUtils`), the values every comparison here quantizes to:
/// (latitude, longitude).
#[inline]
pub fn encode(lat: f64, lon: f64) -> (i32, i32) {
    (enc_lat(lat) as i32, enc_lon(lon) as i32)
}

/// Point inside a rectangle (top_left, bottom_right), handling the date line crossing. Its edges are taken to the lattice
/// as the points are, so a point on an edge is inside: Elasticsearch looks for the rectangle as for any other shape.
pub fn point_in_box(lat: f64, lon: f64, top: f64, left: f64, bottom: f64, right: f64) -> bool {
    let (la, lo) = (enc_lat(lat), enc_lon(lon));
    if la < enc_lat(bottom) || la > enc_lat(top) {
        return false;
    }
    if left <= right {
        lo >= enc_lon(left) && lo <= enc_lon(right)
    } else {
        lo >= enc_lon(left) || lo <= enc_lon(right)
    }
}

/// The west and the east of points of which those with a longitude from 0 on are within `pos` and the others within
/// `neg` (infinite: there are none). `wrap`: over the date line, if they are closer together there.
pub fn narrowest(pos: (f64, f64), neg: (f64, f64), wrap: bool) -> (f64, f64) {
    if pos.0.is_infinite() {
        neg
    } else if neg.0.is_infinite() {
        pos
    } else if wrap && (pos.1 - neg.0) > (180.0 - pos.0) + (neg.1 + 180.0) {
        (pos.0, neg.1)
    } else {
        (neg.0, pos.1)
    }
}

/// The narrowest box around points.
#[derive(Clone, Copy, Debug)]
pub struct Extent {
    lat: (f64, f64),
    pos: (f64, f64),
    neg: (f64, f64),
}

impl Default for Extent {
    fn default() -> Extent {
        const NONE: (f64, f64) = (f64::INFINITY, f64::NEG_INFINITY);
        Extent {
            lat: NONE,
            pos: NONE,
            neg: NONE,
        }
    }
}

impl Extent {
    pub fn add(&mut self, lat: f64, lon: f64) {
        let wider = |of: &mut (f64, f64), x: f64| *of = (of.0.min(x), of.1.max(x));
        wider(&mut self.lat, lat);
        wider(if lon >= 0.0 { &mut self.pos } else { &mut self.neg }, lon);
    }

    /// South, north, west and east; `None`: it is around nothing.
    pub fn sides(&self) -> Option<(f64, f64, f64, f64)> {
        let (west, east) = narrowest(self.pos, self.neg, true);
        (self.lat.0 <= self.lat.1).then_some((self.lat.0, self.lat.1, west, east))
    }
}

pub fn bbox(polys: &[Rings]) -> (f64, f64, f64, f64) {
    let (mut a, mut b, mut c, mut d) = (f64::INFINITY, f64::NEG_INFINITY, f64::INFINITY, f64::NEG_INFINITY);
    for p in polys {
        for r in p {
            for (lon, lat) in r {
                a = a.min(*lat);
                b = b.max(*lat);
                c = c.min(*lon);
                d = d.max(*lon);
            }
        }
    }
    (a, b, c, d)
}

pub(crate) fn point_in_ring(x: f64, y: f64, ring: &[(f64, f64)]) -> bool {
    let mut inside = false;
    let n = ring.len();
    // (a line, a ring that does not close, has no inside)
    if n < 3 || ring.first() != ring.last() {
        return false;
    }
    let mut j = n - 1;
    for i in 0..n {
        let (xi, yi) = ring[i];
        let (xj, yj) = ring[j];
        if (yi > y) != (yj > y) && x < (xj - xi) * (y - yi) / (yj - yi) + xi {
            inside = !inside;
        }
        j = i;
    }
    inside
}

/// A line as a part of a shape: one ring that does not close, or a closed one followed by an empty marker ring.
pub fn line_part(r: Vec<(f64, f64)>) -> Rings {
    if r.len() >= 2 && r.first() == r.last() {
        vec![r, Vec::new()]
    } else {
        vec![r]
    }
}

/// The points and lines of a shape brought back to the earth: a point past the date line is on the other side of it, and
/// a line over it becomes several (polygons are cut where they are read, see [`polygon`]).
pub fn on_earth(parts: Vec<Rings>) -> Vec<Rings> {
    let outside = |r: &[(f64, f64)]| r.iter().any(|c| !valid_lon(c.0));
    let mut out = Vec::with_capacity(parts.len());
    for part in parts {
        let line = part.get(1).is_some_and(Vec::is_empty) || part.len() == 1 && part[0].first() != part[0].last();
        match part.first() {
            Some(r) if r.len() == 1 => {
                let (lat, lon) = normalize_point(r[0].1, r[0].0, true);
                out.push(vec![vec![(lon, lat)]]);
            }
            Some(r) if line && outside(r) => out.extend(cut_line(r).into_iter().map(line_part)),
            _ => out.push(part),
        }
    }
    out
}

/// The parts of a line between the meridians of 180 degrees, each within the earth.
fn cut_line(r: &[(f64, f64)]) -> Vec<Vec<(f64, f64)>> {
    let turn = |x: f64| ((x + 180.0) / 360.0).floor();
    let (least, most) = r.iter().fold((f64::MAX, f64::MIN), |m, c| (m.0.min(c.0), m.1.max(c.0)));
    // (so far out that nothing can be brought back from there)
    if !(least.abs() < 1e9 && most.abs() < 1e9 && most - least <= 3600.0) {
        return vec![r.to_vec()];
    }
    let mut out = Vec::new();
    let mut k = turn(r[0].0);
    let mut now = vec![(r[0].0 - 360.0 * k, r[0].1)];
    for w in r.windows(2) {
        let (a, b) = (w[0], w[1]);
        loop {
            let (west, east) = (360.0 * k - 180.0, 360.0 * k + 180.0);
            let end = match b.0 {
                x if x > east => east,
                x if x < west => west,
                _ => break,
            };
            let lat = a.1 + (b.1 - a.1) * (end - a.0) / (b.0 - a.0);
            now.push((end - 360.0 * k, lat));
            let on = if end == east { 1.0 } else { -1.0 };
            k += on;
            let next = vec![(-180.0 * on, lat)];
            out.push(std::mem::replace(&mut now, next));
        }
        now.push((b.0 - 360.0 * k, b.1));
    }
    out.push(now);
    // (one that only touches the meridian has a part without a length)
    out.retain(|l| l.len() > 1 && l.iter().any(|c| c != &l[0]));
    out
}

/// The corners of an envelope as parts of a shape: one that ends west of where it begins goes over the date line.
pub fn envelope(west: f64, north: f64, east: f64, south: f64) -> Vec<Rings> {
    let part = |w: f64, e: f64| vec![vec![(w, north), (e, north), (e, south), (w, south), (w, north)]];
    if west <= east {
        vec![part(west, east)]
    } else {
        vec![part(west, 180.0), part(-180.0, east)]
    }
}

/// A polygon as parts of a shape. One that is wider than half of the earth and goes round the wrong way (clockwise,
/// unless `left` says that this is the right one) is taken as the narrow one over the date line, as in Elasticsearch
/// (`GeoPolygonDecomposer`): its western and its eastern part.
pub fn polygon(mut p: Rings, left: bool) -> Vec<Rings> {
    let Some(shell) = p.first().filter(|r| r.len() >= 4 && r.first() == r.last()) else {
        return vec![p];
    };
    let west = shell.iter().fold(f64::INFINITY, |m, c| m.min(c.0));
    let east = shell.iter().fold(f64::NEG_INFINITY, |m, c| m.max(c.0));
    let twice: f64 = shell.windows(2).map(|w| w[0].0 * w[1].1 - w[1].0 * w[0].1).sum();
    if west < -180.0 || east > 180.0 {
        return around(p, west, east);
    }
    if east - west <= 180.0 || east - west == 360.0 || twice == 0.0 || (twice < 0.0) == left {
        return vec![p];
    }
    for c in p.iter_mut().flatten().filter(|c| c.0 < 0.0) {
        c.0 += 360.0;
    }
    let mut parts = beside(&p, 180.0, false);
    let mut over = beside(&p, 180.0, true);
    for c in over.iter_mut().flatten().flatten() {
        c.0 -= 360.0;
    }
    parts.append(&mut over);
    parts
}

/// The parts of a polygon that goes beyond the range of longitudes, from `west` to `east`, each brought into it.
fn around(p: Rings, west: f64, east: f64) -> Vec<Rings> {
    let turn = |x: f64| ((x + 180.0) / 360.0).floor();
    // (so far out that the turns are no whole numbers any more: nothing can be brought back from there)
    let far = |x: f64| x.abs() > 1e9 || !x.is_finite();
    if far(west) || far(east) || east - west > 360.0 {
        return vec![p];
    }
    let mut all = Vec::new();
    let mut rest = vec![p];
    let mut k = turn(west);
    while !rest.is_empty() && k <= turn(east) {
        let end = 180.0 + 360.0 * k;
        let mut here: Vec<Rings> = rest.iter().flat_map(|p| beside(p, end, false)).collect();
        rest = rest.iter().flat_map(|p| beside(p, end, true)).collect();
        for c in here.iter_mut().flatten().flatten() {
            c.0 -= 360.0 * k;
        }
        all.append(&mut here);
        k += 1.0;
    }
    all
}

/// The parts of a polygon on one side of the meridian `x` (`east` of it, or not).
pub(crate) fn beside(p: &Rings, x: f64, east: bool) -> Vec<Rings> {
    let here = |c: &(f64, f64)| (c.0 > x) == east;
    // the pieces of the rings on this side, which begin and end on the meridian, and the rings that lie on it whole
    let mut pieces: Vec<Vec<(f64, f64)>> = Vec::new();
    let (mut shells, mut holes) = (Vec::new(), Vec::new());
    for (n, ring) in p.iter().enumerate() {
        let open = &ring[..ring.len().saturating_sub(1)];
        let Some(first) = (0..open.len()).find(|i| here(&open[*i]) && !here(&open[(i + open.len() - 1) % open.len()]))
        else {
            if open.first().is_some_and(here) {
                if n == 0 { &mut shells } else { &mut holes }.push(ring.clone());
            }
            continue;
        };
        let cut = |a: (f64, f64), b: (f64, f64)| (x, a.1 + (b.1 - a.1) * (x - a.0) / (b.0 - a.0));
        let mut piece: Vec<(f64, f64)> = Vec::new();
        for i in 0..open.len() {
            let (was, now) = (
                open[(first + i + open.len() - 1) % open.len()],
                open[(first + i) % open.len()],
            );
            match (here(&was), here(&now)) {
                (false, true) => piece = vec![cut(was, now), now],
                (true, true) => piece.push(now),
                (true, false) => {
                    piece.push(cut(was, now));
                    pieces.push(std::mem::take(&mut piece));
                }
                (false, false) => {}
            }
        }
        if !piece.is_empty() {
            piece.push(cut(open[(first + open.len() - 1) % open.len()], open[first]));
            pieces.push(piece);
        }
    }
    // along the meridian the inside lies between the first and the second of the ends, the third and the fourth, ...
    let mut ends: Vec<(f64, usize, bool)> = Vec::new();
    for (i, c) in pieces.iter().enumerate() {
        ends.push((c[0].1, i, true));
        ends.push((c[c.len() - 1].1, i, false));
    }
    ends.sort_by(|a, b| a.0.total_cmp(&b.0));
    let mut other: HashMap<(usize, bool), (usize, bool)> = HashMap::new();
    for pair in ends.chunks_exact(2) {
        let (a, b) = ((pair[0].1, pair[0].2), (pair[1].1, pair[1].2));
        other.insert(a, b);
        other.insert(b, a);
    }
    let mut left = vec![true; pieces.len()];
    for begin in 0..pieces.len() {
        let mut ring: Vec<(f64, f64)> = Vec::new();
        let mut at = (begin, true);
        while std::mem::take(&mut left[at.0]) {
            let c = &pieces[at.0];
            if at.1 {
                ring.extend(c);
            } else {
                ring.extend(c.iter().rev());
            }
            match other.get(&(at.0, !at.1)) {
                Some(next) => at = *next,
                None => break,
            }
        }
        ring.dedup();
        if ring.len() >= 3 {
            ring.push(ring[0]);
            shells.push(ring);
        }
    }
    let mut parts: Vec<Rings> = shells.into_iter().map(|s| vec![s]).collect();
    let around: Vec<_> = parts.iter().map(|p| bbox(std::slice::from_ref(p))).collect();
    for h in holes {
        let of = parts.iter().zip(&around).position(|(s, (south, north, west, east))| {
            crate::util::paced(h.len());
            h.iter()
                .filter(|(x, y)| x >= west && x <= east && y >= south && y <= north)
                .any(|(x, y)| {
                    crate::util::paced(s[0].len());
                    point_in_ring(*x, *y, &s[0])
                })
        });
        if let Some(i) = of {
            parts[i].push(h);
        }
    }
    parts
}

/// Whether a part of a shape is a line.
pub fn is_line(p: &Rings) -> bool {
    match p.as_slice() {
        [r] => r.len() >= 2 && r.first() != r.last(),
        [r, m] => r.len() >= 2 && m.is_empty(),
        _ => false,
    }
}

/// Whether a point is on a line, or is the point itself.
fn on_ring(x: f64, y: f64, ring: &[(f64, f64)]) -> bool {
    let p = (x, y);
    match ring {
        [q] => p == *q,
        _ => ring.windows(2).any(|w| on_edge(w[0], w[1], p)),
    }
}

fn on_edge(a: (f64, f64), b: (f64, f64), p: (f64, f64)) -> bool {
    on_seg(a, b, p) && orient(a, b, p) == 0.0
}

/// What an edge is to a point.
#[derive(PartialEq)]
enum Beside {
    /// the point is on it
    On,
    /// it is passed on the way from the point to the east
    East,
    Not,
}

/// Most edges are told apart by their bounds alone.
#[inline]
fn passed(a: (f64, f64), b: (f64, f64), x: f64, y: f64) -> Beside {
    let (above_a, above_b) = (a.1 > y, b.1 > y);
    if above_a && above_b || a.1 < y && b.1 < y || x > a.0.max(b.0) {
        return Beside::Not;
    }
    let passes = above_a != above_b;
    if x >= a.0.min(b.0) {
        if orient(a, b, (x, y)) == 0.0 {
            return Beside::On;
        }
        // (as `point_in_ring` has it)
        if !passes || x >= (a.0 - b.0) * (y - b.1) / (a.1 - b.1) + b.0 {
            return Beside::Not;
        }
    }
    if passes {
        Beside::East
    } else {
        Beside::Not
    }
}

/// [`on_ring`] or [`point_in_ring`], in one go.
fn on_or_in_ring(x: f64, y: f64, ring: &[(f64, f64)]) -> bool {
    if let [q] = ring {
        return (x, y) == *q;
    }
    let mut inside = false;
    for w in ring.windows(2) {
        match passed(w[0], w[1], x, y) {
            Beside::On => return true,
            Beside::East => inside = !inside,
            Beside::Not => {}
        }
    }
    inside && ring.len() >= 3 && ring.first() == ring.last()
}

/// Whether a part of a shape holds a point: with its border, and without that of its holes, as in Lucene.
fn point_in_poly(x: f64, y: f64, poly: &Rings) -> bool {
    let holds = |r: &Vec<(f64, f64)>| on_or_in_ring(x, y, r);
    match poly.split_first() {
        Some((outer, _)) if is_line(poly) => on_ring(x, y, outer),
        Some((outer, holes)) => holds(outer) && !holes.iter().any(holds),
        None => false,
    }
}

fn orient(a: (f64, f64), b: (f64, f64), c: (f64, f64)) -> f64 {
    (b.0 - a.0) * (c.1 - a.1) - (b.1 - a.1) * (c.0 - a.0)
}
fn on_seg(a: (f64, f64), b: (f64, f64), p: (f64, f64)) -> bool {
    p.0 >= a.0.min(b.0) && p.0 <= a.0.max(b.0) && p.1 >= a.1.min(b.1) && p.1 <= a.1.max(b.1)
}
fn segs_intersect(p1: (f64, f64), p2: (f64, f64), q1: (f64, f64), q2: (f64, f64)) -> bool {
    let (d1, d2, d3, d4) = (
        orient(q1, q2, p1),
        orient(q1, q2, p2),
        orient(p1, p2, q1),
        orient(p1, p2, q2),
    );
    if ((d1 > 0.0 && d2 < 0.0) || (d1 < 0.0 && d2 > 0.0)) && ((d3 > 0.0 && d4 < 0.0) || (d3 < 0.0 && d4 > 0.0)) {
        return true;
    }
    (d1 == 0.0 && on_seg(q1, q2, p1))
        || (d2 == 0.0 && on_seg(q1, q2, p2))
        || (d3 == 0.0 && on_seg(p1, p2, q1))
        || (d4 == 0.0 && on_seg(p1, p2, q2))
}

/// Whether `meet` holds for an edge of `a` and one of `b`; it holds only for edges that touch. Many edges go in the
/// order of their lowest points, or of the westernmost, so that only those at one height, or at one longitude, are
/// compared.
fn any_pair(a: &[(f64, f64)], b: &[(f64, f64)], meet: impl Fn(&[(f64, f64)], &[(f64, f64)]) -> bool) -> bool {
    crate::util::paced(a.len() + b.len() + 1);
    if a.len().saturating_mul(b.len()) <= 1 << 12 {
        return a.windows(2).any(|x| b.windows(2).any(|y| meet(x, y)));
    }
    // the part of its extent that an edge takes on average, by latitude and by longitude
    let share = |at: fn(&(f64, f64)) -> f64| {
        let of = |r: &[(f64, f64)]| {
            let (lo, hi) = r
                .iter()
                .map(at)
                .fold((f64::INFINITY, f64::NEG_INFINITY), |m, x| (m.0.min(x), m.1.max(x)));
            r.windows(2).map(|e| (at(&e[0]) - at(&e[1])).abs()).sum::<f64>() / (hi - lo).max(f64::MIN_POSITIVE)
        };
        of(a) + of(b)
    };
    let at: fn(&(f64, f64)) -> f64 = if share(|p| p.1) <= share(|p| p.0) {
        |p| p.1
    } else {
        |p| p.0
    };
    let edges = |r: &[(f64, f64)]| {
        let mut v: Vec<(f64, f64, u32)> = (r.windows(2).enumerate())
            .map(|(i, e)| (at(&e[0]).min(at(&e[1])), at(&e[0]).max(at(&e[1])), i as u32))
            .collect();
        v.sort_unstable_by(|x, y| x.0.total_cmp(&y.0));
        v
    };
    let (ea, eb) = (edges(a), edges(b));
    let (mut i, mut j) = (0, 0);
    // (edges that began and may still reach the next one)
    let (mut on_a, mut on_b): (Vec<(f64, u32)>, Vec<(f64, u32)>) = Default::default();
    while i < ea.len() || j < eb.len() {
        let from_a = j >= eb.len() || (i < ea.len() && ea[i].0 <= eb[j].0);
        if from_a {
            let (lo, hi, k) = ea[i];
            i += 1;
            crate::util::paced(on_b.len() + 1);
            on_b.retain(|(top, _)| *top >= lo);
            let e = &a[k as usize..k as usize + 2];
            if on_b.iter().any(|(_, m)| meet(e, &b[*m as usize..*m as usize + 2])) {
                return true;
            }
            on_a.push((hi, k));
        } else {
            let (lo, hi, k) = eb[j];
            j += 1;
            crate::util::paced(on_a.len() + 1);
            on_a.retain(|(top, _)| *top >= lo);
            let e = &b[k as usize..k as usize + 2];
            if on_a.iter().any(|(_, m)| meet(&a[*m as usize..*m as usize + 2], e)) {
                return true;
            }
            on_b.push((hi, k));
        }
    }
    false
}

/// Whether a part lies in a hole of `of`, which it may touch: to Lucene they have nothing in common then.
fn in_hole(part: &Rings, of: &Rings) -> bool {
    if of.len() < 2 || is_line(of) {
        return false;
    }
    let part = std::slice::from_ref(part);
    let pb = bbox(part);
    of[1..].iter().any(|h| {
        let hole = [vec![h.clone()]];
        let hb = bbox(&hole);
        pb.0 >= hb.0 && pb.1 <= hb.1 && pb.2 >= hb.2 && pb.3 <= hb.3 && shape_within(part, &hole, true)
    })
}

/// Whether a shape of a document and that of a query have something in common.
fn polys_intersect(a: &[Rings], b: &[Rings]) -> bool {
    // (parts whose bounds are apart have nothing in common)
    let bounds = |l: &[Rings]| l.iter().map(|p| bbox(std::slice::from_ref(p))).collect::<Vec<_>>();
    let many = a.len().saturating_mul(b.len()) > 16;
    let (in_a, in_b) = if many {
        (bounds(a), bounds(b))
    } else {
        Default::default()
    };
    for (i, pa) in a.iter().enumerate() {
        for (j, pb) in b.iter().enumerate() {
            crate::util::paced(1);
            if let (Some(x), Some(y)) = (in_a.get(i), in_b.get(j)) {
                if x.1 < y.0 || x.0 > y.1 || x.3 < y.2 || x.2 > y.3 {
                    continue;
                }
            }
            // a vertex of one lies inside the other
            if pa
                .first()
                .and_then(|r| r.first())
                .is_some_and(|&(x, y)| point_in_poly(x, y, pb))
            {
                return true;
            }
            // (a point has no more to it: on the border of a hole of the query it is outside)
            if matches!(&pa[..], [r] if r.len() == 1) {
                continue;
            }
            if pb
                .first()
                .and_then(|r| r.first())
                .is_some_and(|&(x, y)| point_in_poly(x, y, pa))
            {
                return true;
            }
            let mut rings = pa.iter().flat_map(|ra| pb.iter().map(move |rb| (ra, rb)));
            let touch = rings.any(|(ra, rb)| {
                any_pair(ra, rb, |ea, eb| segs_intersect(ea[0], ea[1], eb[0], eb[1]))
                    // (a point on the border of a shape, that of a hole included)
                    || matches!(rb[..], [(x, y)] if on_ring(x, y, ra))
            });
            if touch && !in_hole(pa, pb) {
                return true;
            }
        }
    }
    false
}

fn rect(left: f64, bottom: f64, right: f64, top: f64) -> Rings {
    vec![vec![
        (left, bottom),
        (right, bottom),
        (right, top),
        (left, top),
        (left, bottom),
    ]]
}

pub fn shape_intersects_box(shape: &[Rings], top: f64, left: f64, bottom: f64, right: f64) -> bool {
    if left <= right {
        polys_intersect(shape, &[rect(left, bottom, right, top)])
    } else {
        polys_intersect(shape, &[rect(left, bottom, 180.0, top)])
            || polys_intersect(shape, &[rect(-180.0, bottom, right, top)])
    }
}

/// Whether a point lies in a shape or on its border.
pub fn point_in_shape(lat: f64, lon: f64, shape: &[Rings]) -> bool {
    shape.iter().any(|p| point_in_poly(lon, lat, p))
}

/// A shape that many points are looked up in: the edges by latitude, so that only those near a point are gone through.
/// It answers as [`point_in_shape`] does.
pub struct Outline {
    /// (min_lat, max_lat, min_lon, max_lon)
    pub bbox: (f64, f64, f64, f64),
    /// a shape of few edges as it is: to go through all of them is less than to look for some
    few: Option<Vec<Rings>>,
    edges: Vec<Edge>,
    /// by ring: its part, whether it is a hole, whether it has an inside
    rings: Vec<(u32, bool, bool)>,
    /// the edges of each band of latitude, by [`Outline::band`]
    bands: Vec<Vec<u32>>,
    /// edges across many bands
    tall: Vec<u32>,
    /// the edges of a shape that is one small ring
    plain: Vec<PlainEdge>,
}

/// An edge ((lon, lat), (lon, lat)) of a ring; a ring of one point is an edge of length 0.
struct Edge {
    a: (f64, f64),
    b: (f64, f64),
    ring: u32,
}

/// The shape of a query, as Lucene takes it: its vertices on the lattice. All that search with it share one, and its
/// outline, which is made when it is first asked for.
#[derive(Clone)]
pub struct QueryShape(std::sync::Arc<Shared>);

struct Shared {
    shape: Vec<Rings>,
    outline: rdb_common::sync::OnceLock<std::sync::Arc<Outline>>,
    /// why Lucene takes no such envelope: a corner beyond the range, which the lattice does not show any more
    beyond: Option<String>,
}

impl QueryShape {
    pub fn new(shape: Vec<Rings>) -> QueryShape {
        QueryShape::made(shape, None)
    }

    /// An envelope: it is not cut at the date line, as the other shapes are, but refused beyond it.
    pub fn envelope(shape: Vec<Rings>) -> QueryShape {
        let beyond = shape.iter().flatten().flatten().find_map(|&(x, y)| invalid_point(y, x));
        QueryShape::made(shape, beyond)
    }

    fn made(mut shape: Vec<Rings>, beyond: Option<String>) -> QueryShape {
        quantize_shape(&mut shape);
        QueryShape(std::sync::Arc::new(Shared {
            shape,
            outline: Default::default(),
            beyond,
        }))
    }

    /// The point (latitude, longitude) that it is, if it is no more than one.
    pub fn point(&self) -> Option<(f64, f64)> {
        let all = || {
            self.iter().map(|p| match &p[..] {
                [r] if r.len() == 1 => Some((r[0].1, r[0].0)),
                _ => None,
            })
        };
        let first = all().next()??;
        all().all(|p| p == Some(first)).then_some(first)
    }

    /// Why Lucene does not look for points in this relation to it: a line within which they are to be, or an envelope
    /// beyond the range of coordinates.
    pub fn refused(&self, relation: &str) -> Option<&str> {
        if relation == "within" && self.iter().any(is_line) {
            return Some("found an unsupported shape Line");
        }
        self.0.beyond.as_deref()
    }

    pub fn outline(&self) -> &std::sync::Arc<Outline> {
        let s = &*self.0;
        s.outline.get_or_init(|| std::sync::Arc::new(Outline::new(&s.shape)))
    }
}

impl std::ops::Deref for QueryShape {
    type Target = [Rings];
    fn deref(&self) -> &[Rings] {
        &self.0.shape
    }
}

impl std::fmt::Debug for QueryShape {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.0.shape.fmt(f)
    }
}

/// An edge with what a point is compared to.
struct PlainEdge {
    a: (f64, f64),
    /// from there to its end
    d: (f64, f64),
    /// west, east, south, north: its bounds, and [`MOVED`] around them
    around: (f64, f64, f64, f64),
    /// how much of a cross product with it a point has that is no farther than that
    near: f64,
}

/// More than [`quantize`] moves a point, in degrees.
const MOVED: f64 = 1e-6;

impl PlainEdge {
    fn new(a: (f64, f64), b: (f64, f64)) -> PlainEdge {
        let d = (b.0 - a.0, b.1 - a.1);
        PlainEdge {
            a,
            d,
            around: (
                a.0.min(b.0) - MOVED,
                a.0.max(b.0) + MOVED,
                a.1.min(b.1) - MOVED,
                a.1.max(b.1) + MOVED,
            ),
            // (and more than the error of the product)
            near: (d.0.abs() + d.1.abs()) * MOVED + 1e-10,
        }
    }
}

/// The vertices of a shape of which all edges are gone through.
const FEW: usize = 32;

impl Outline {
    pub fn new(shape: &[Rings]) -> Outline {
        let mut o = Outline {
            bbox: bbox(shape),
            few: (shape.iter().flatten().map(Vec::len).sum::<usize>() <= FEW).then(|| shape.to_vec()),
            edges: Vec::new(),
            rings: Vec::new(),
            bands: Vec::new(),
            tall: Vec::new(),
            plain: Vec::new(),
        };
        if let ([p], Some(_)) = (shape, &o.few) {
            if let ([r], false) = (&p[..], is_line(p)) {
                if r.len() > 3 && r.first() == r.last() {
                    o.plain = r.windows(2).map(|e| PlainEdge::new(e[0], e[1])).collect();
                }
            }
        }
        for (part, p) in shape.iter().enumerate() {
            let line = is_line(p);
            for (i, r) in p.iter().enumerate() {
                let ring = o.rings.len() as u32;
                o.rings
                    .push((part as u32, i > 0, !line && r.len() >= 3 && r.first() == r.last()));
                if let [p] = r[..] {
                    o.edges.push(Edge { a: p, b: p, ring });
                }
                for e in r.windows(2) {
                    o.edges.push(Edge { a: e[0], b: e[1], ring });
                }
            }
        }
        /// An edge that spans more bands is looked at for every point.
        const MANY: usize = 16;
        o.bands = vec![Vec::new(); (o.edges.len() / 4).clamp(1, 1 << 14)];
        for (i, e) in o.edges.iter().enumerate() {
            let (from, to) = (o.band(e.a.1.min(e.b.1)), o.band(e.a.1.max(e.b.1)));
            if to - from > MANY {
                o.tall.push(i as u32);
            } else {
                o.bands[from..=to].iter_mut().for_each(|b| b.push(i as u32));
            }
        }
        o
    }

    fn band(&self, lat: f64) -> usize {
        let (lo, hi, ..) = self.bbox;
        let at = (lat - lo) / (hi - lo) * self.bands.len() as f64;
        // (NaN, of a shape without a height, is 0)
        (at.max(0.0) as usize).min(self.bands.len() - 1)
    }

    /// The edges that may reach a latitude of `south..=north` (one may come several times).
    fn near(&self, south: f64, north: f64) -> impl Iterator<Item = &Edge> {
        let bands = &self.bands[self.band(south)..=self.band(north)];
        crate::util::paced(self.tall.len() + bands.iter().map(Vec::len).sum::<usize>() + 1);
        let all = self.tall.iter().chain(bands.iter().flatten());
        all.map(|i| &self.edges[*i as usize])
    }

    /// Whether `f` holds for an edge that may reach a latitude of `south..=north`.
    pub fn any_near(&self, south: f64, north: f64, f: impl Fn((f64, f64), (f64, f64)) -> bool) -> bool {
        if self.few.is_some() {
            return self.edges.iter().any(|e| f(e.a, e.b));
        }
        self.near(south, north).any(|e| f(e.a, e.b))
    }

    /// Whether the shape holds a point once that is moved to the lattice ([`quantize`]). Most are so far from every edge
    /// that this changes nothing, and are not moved.
    #[inline]
    pub fn holds_moved(&self, lat: f64, lon: f64) -> bool {
        let (a, b, c, d) = self.bbox;
        if lat < a - MOVED || lat > b + MOVED || lon < c - MOVED || lon > d + MOVED {
            return false;
        }
        self.holds_clearly(lat, lon).unwrap_or_else(|| {
            let (lat, lon) = quantize(lat, lon);
            self.holds(lat, lon)
        })
    }

    /// Whether the shape holds a point that is not close to an edge; `None`: it is, or the shape is no small ring.
    #[inline]
    fn holds_clearly(&self, lat: f64, lon: f64) -> Option<bool> {
        if self.plain.is_empty() {
            return None;
        }
        let mut inside = false;
        for e in &self.plain {
            let (west, east, south, north) = e.around;
            if lat < south || lat > north || lon > east {
                continue;
            }
            let below_a = lat < e.a.1;
            let passes = below_a != (lat < e.a.1 + e.d.1);
            if lon < west {
                inside ^= passes;
                continue;
            }
            let side = e.d.0 * (lat - e.a.1) - e.d.1 * (lon - e.a.0);
            if side.abs() <= e.near || side.is_nan() {
                return None;
            }
            inside ^= passes && (side > 0.0) == (e.d.1 > 0.0);
        }
        Some(inside)
    }

    /// [`point_in_shape`].
    pub fn holds(&self, lat: f64, lon: f64) -> bool {
        let (a, b, c, d) = self.bbox;
        if !(lat >= a && lat <= b && lon >= c && lon <= d) {
            return false;
        }
        if let Some(shape) = &self.few {
            return point_in_shape(lat, lon, shape);
        }
        // the rings the point is on, and those it is in, as `point_in_ring` finds it: an odd number of edges beside it
        let mut passes: Vec<u32> = Vec::new();
        let mut on: Vec<u32> = Vec::new();
        for e in self.near(lat, lat) {
            let side = passed(e.a, e.b, lon, lat);
            if side == Beside::On {
                on.push(e.ring);
            }
            if side == Beside::East && self.rings[e.ring as usize].2 {
                passes.push(e.ring);
            }
        }
        passes.sort_unstable();
        let odd = passes
            .chunk_by(|a, b| a == b)
            .filter(|c| c.len() % 2 == 1)
            .map(|c| &c[0]);
        let held: Vec<_> = odd.chain(&on).map(|r| self.rings[*r as usize]).collect();
        crate::util::paced(held.len());
        // (the parts with a hole there; there may be many parts, one over the other)
        let mut holed: Vec<_> = held.iter().filter(|r| r.1).map(|r| r.0).collect();
        holed.sort_unstable();
        held.iter().any(|r| !r.1 && holed.binary_search(&r.0).is_err())
    }
}

/// Whether `outer` holds all of `inner`; `border`: see [`shape_within_of`].
pub fn shape_within(inner: &[Rings], outer: &[Rings], border: bool) -> bool {
    let count = |s: &[Rings]| s.iter().flatten().map(Vec::len).sum::<usize>();
    let outline = (count(inner).saturating_mul(count(outer)) > 1 << 12).then(|| Outline::new(outer));
    shape_within_of(inner, outer, outline.as_ref(), border)
}

/// [`shape_within`] with the outline of `outer`, for one that is compared with many. `border`: whether the border of
/// `outer` belongs to it. (To Lucene it does for what is within a shape, and not for a line or a polygon that a shape is
/// to contain.)
pub fn shape_within_of(inner: &[Rings], outer: &[Rings], outline: Option<&Outline>, border: bool) -> bool {
    let (ib, ob) = (bbox(inner), outline.map_or_else(|| bbox(outer), |o| o.bbox));
    // (what reaches beyond the bounds is outside; NaN, of a shape without a point, is within nothing)
    let inside = ib.0 >= ob.0 && ib.1 <= ob.1 && ib.2 >= ob.2 && ib.3 <= ob.3;
    if !inside {
        return false;
    }
    let mut any = false;
    let holds = |(x, y): (f64, f64)| match outline {
        Some(o) => o.holds(y, x),
        None => point_in_shape(y, x, outer),
    };
    let on_border = |p: (f64, f64)| {
        let on = |a: (f64, f64), b: (f64, f64)| orient(a, b, p) == 0.0 && on_seg(a, b, p);
        match outline {
            Some(o) => o.any_near(p.1, p.1, on),
            None => outer.iter().flatten().any(|r| r.windows(2).any(|w| on(w[0], w[1]))),
        }
    };
    for pi in inner {
        let line = is_line(pi);
        for ring in pi.iter().filter(|r| !r.is_empty()) {
            let mut was: Option<(f64, f64)> = None;
            for &p in ring {
                any = true;
                let at = on_border(p);
                if at && !(border || ring.len() == 1) || !at && !holds(p) {
                    return false;
                }
                // (between two points of the border an edge may be outside; Lucene does not mind for a line)
                if let Some(q) = was.filter(|_| at && !(border && line)) {
                    // (from one of its vertices on the edge to the next)
                    let mut stops: Vec<(f64, f64)> = vec![q, p];
                    let mut add = |a: (f64, f64), _: (f64, f64)| {
                        if on_edge(q, p, a) {
                            stops.push(a);
                        }
                    };
                    match outline {
                        Some(o) => o.near(p.1.min(q.1), p.1.max(q.1)).for_each(|e| add(e.a, e.b)),
                        None => outer
                            .iter()
                            .flatten()
                            .flat_map(|r| r.windows(2))
                            .for_each(|w| add(w[0], w[1])),
                    }
                    stops.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
                    stops.dedup();
                    let outside = stops.windows(2).any(|w| {
                        let half = ((w[0].0 + w[1].0) / 2.0, (w[0].1 + w[1].1) / 2.0);
                        !on_border(half) && !holds(half)
                    });
                    if outside {
                        return false;
                    }
                }
                was = at.then_some(p);
            }
            // an edge that properly crosses the boundary of `outer` leaves it, and what is within a polygon does not
            // even touch a hole of it
            let crosses = |e: &[(f64, f64)], eo: &[(f64, f64)]| {
                let (d1, d2) = (orient(eo[0], eo[1], e[0]), orient(eo[0], eo[1], e[1]));
                let (d3, d4) = (orient(e[0], e[1], eo[0]), orient(e[0], e[1], eo[1]));
                ((d1 > 0.0 && d2 < 0.0) || (d1 < 0.0 && d2 > 0.0)) && ((d3 > 0.0 && d4 < 0.0) || (d3 < 0.0 && d4 > 0.0))
            };
            let touches = |e: &[(f64, f64)], h: &[(f64, f64)]| segs_intersect(e[0], e[1], h[0], h[1]);
            let leaves = |e: &[(f64, f64)], eo: &[(f64, f64)], hole: bool| match hole && border {
                true => touches(e, eo),
                false => crosses(e, eo),
            };
            // (a point as an edge of no length)
            let alone = [ring[0], ring[0]];
            let ring = if ring.len() == 1 { &alone[..] } else { &ring[..] };
            let out = match outline {
                Some(o) => ring.windows(2).any(|e| {
                    let mut near = o.near(e[0].1.min(e[1].1), e[0].1.max(e[1].1));
                    near.any(|x| leaves(e, &[x.a, x.b], o.rings[x.ring as usize].1))
                }),
                None => outer.iter().any(|p| {
                    let mut rings = p.iter().enumerate();
                    rings.any(|(n, r)| any_pair(ring, r, |e, eo| leaves(e, eo, n > 0)))
                }),
            };
            if out {
                return false;
            }
        }
    }
    // a hole of `outer` that lies in `inner` whole
    let mut holes = outer.iter().filter(|p| !is_line(p)).flat_map(|p| p.iter().skip(1));
    let area = inner
        .iter()
        .any(|p| !is_line(p) && p.first().is_some_and(|r| r.len() > 1));
    any && !(area
        && holes.any(|h| {
            crate::util::paced(inner.iter().flatten().map(Vec::len).sum());
            h.first().is_some_and(|&(x, y)| point_in_shape(y, x, inner))
        }))
}

/// The centroid of a shape as weighted sums: (dimension, weight, latitude × weight, longitude × weight).
/// Only the parts of the highest dimension count: polygons by area, lines by length, points one each.
pub fn shape_centroid(shape: &[Rings]) -> Option<(u8, f64, f64, f64)> {
    let dim_of = |p: &Rings| -> u8 {
        if is_line(p) {
            return 1;
        }
        match p.first() {
            Some(r) if r.len() >= 4 && r.first() == r.last() => 2,
            Some(r) if r.len() >= 2 => 1,
            _ => 0,
        }
    };
    let dim = shape.iter().map(dim_of).max()?;
    let (mut w, mut y, mut x) = (0.0, 0.0, 0.0);
    for p in shape.iter().filter(|p| dim_of(p) == dim) {
        match dim {
            2 => {
                for (i, r) in p.iter().enumerate() {
                    // shoelace: the signed area and the centroid of the ring, holes taken away
                    let (mut a, mut cx, mut cy) = (0.0, 0.0, 0.0);
                    for e in r.windows(2) {
                        let ((x0, y0), (x1, y1)) = (e[0], e[1]);
                        let c = x0 * y1 - x1 * y0;
                        a += c;
                        cx += (x0 + x1) * c;
                        cy += (y0 + y1) * c;
                    }
                    if a == 0.0 {
                        continue;
                    }
                    let (area, sign) = ((a / 2.0).abs(), if i == 0 { 1.0 } else { -1.0 });
                    x += sign * area * (cx / (3.0 * a));
                    y += sign * area * (cy / (3.0 * a));
                    w += sign * area;
                }
            }
            1 => {
                for r in p {
                    for e in r.windows(2) {
                        let ((x0, y0), (x1, y1)) = (e[0], e[1]);
                        let l = ((x1 - x0).powi(2) + (y1 - y0).powi(2)).sqrt();
                        x += l * (x0 + x1) / 2.0;
                        y += l * (y0 + y1) / 2.0;
                        w += l;
                    }
                }
            }
            _ => {
                for &(px, py) in p.iter().flatten() {
                    x += px;
                    y += py;
                    w += 1.0;
                }
            }
        }
    }
    if w <= 0.0 {
        // degenerate (no area, no length): its vertices
        let pts: Vec<(f64, f64)> = shape.iter().flatten().flatten().copied().collect();
        let n = pts.len() as f64;
        return (n > 0.0).then(|| (0, n, pts.iter().map(|p| p.1).sum(), pts.iter().map(|p| p.0).sum()));
    }
    Some((dim, w, y, x))
}

pub fn shapes_intersect(shape: &[Rings], query: &[Rings], qb: (f64, f64, f64, f64)) -> bool {
    let sb = bbox(shape);
    if sb.1 < qb.0 || sb.0 > qb.1 || sb.3 < qb.2 || sb.2 > qb.3 {
        return false;
    }
    polys_intersect(shape, query)
}

/// [`shapes_intersect`] with a shape that is compared with many: `outline` is its outline, `bounds` those of its parts.
pub fn shapes_intersect_of(
    shape: &[Rings],
    query: &[Rings],
    bounds: &[(f64, f64, f64, f64)],
    outline: &Outline,
) -> bool {
    let (sb, qb) = (bbox(shape), outline.bbox);
    if sb.1 < qb.0 || sb.0 > qb.1 || sb.3 < qb.2 || sb.2 > qb.3 {
        return false;
    }
    if outline.few.is_some() {
        return polys_intersect(shape, query);
    }
    // a part of the one begins inside the other, or their edges meet
    for p in shape {
        if p.first()
            .and_then(|r| r.first())
            .is_some_and(|&(x, y)| outline.holds(y, x))
        {
            return true;
        }
        if matches!(&p[..], [r] if r.len() == 1) {
            continue;
        }
        let pb = bbox(std::slice::from_ref(p));
        crate::util::paced(query.len());
        for (part, b) in query.iter().zip(bounds) {
            if pb.1 < b.0 || pb.0 > b.1 || pb.3 < b.2 || pb.2 > b.3 {
                continue;
            }
            crate::util::paced(p.iter().map(Vec::len).sum());
            if part
                .first()
                .and_then(|r| r.first())
                .is_some_and(|&(x, y)| point_in_poly(x, y, p))
            {
                return true;
            }
        }
        for r in p {
            let meets = |a: (f64, f64), b: (f64, f64)| {
                outline.any_near(a.1.min(b.1), a.1.max(b.1), |c, d| segs_intersect(a, b, c, d))
            };
            if r.windows(2).any(|e| meets(e[0], e[1])) || matches!(r[..], [p] if meets(p, p)) {
                // (it may lie in a hole of the one and meet another)
                match query.iter().any(|q| in_hole(p, q)) {
                    true if polys_intersect(std::slice::from_ref(p), query) => return true,
                    true => break,
                    false => return true,
                }
            }
        }
    }
    false
}

/// Mean earth radius in meters, as Lucene's `SloppyMath` / Elasticsearch use for `arc` distances.
pub(crate) const EARTH_MEAN_RADIUS_M: f64 = 6_371_008.771_4;

/// Great-circle (`arc`) distance between two points in meters.
pub fn haversine_m(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let (p1, p2) = (lat1.to_radians(), lat2.to_radians());
    let dp = (lat2 - lat1).to_radians();
    let dl = (lon2 - lon1).to_radians();
    let a = (dp / 2.0).sin().powi(2) + p1.cos() * p2.cos() * (dl / 2.0).sin().powi(2);
    2.0 * EARTH_MEAN_RADIUS_M * a.sqrt().min(1.0).asin()
}

/// Lucene's `SloppyMath.haversinMeters`: the `arc` distance Elasticsearch sorts, scores and aggregates by. Its
/// cosine and arcsine come from tables (built with fdlibm, as Java's `StrictMath`), so the results match to the bit.
pub fn sloppy_m(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let t = sloppy_tables();
    let x1 = lat1.to_radians();
    let x2 = lat2.to_radians();
    let h1 = 1.0 - t.cos(x1 - x2);
    let h2 = 1.0 - t.cos((lon1 - lon2).to_radians());
    let h = h1 + t.cos(x1) * t.cos(x2) * h2;
    let key = f64::from_bits(h.to_bits() & 0xFFFF_FFFF_FFFF_FFF8);
    1.27420175428E7 * t.asin((key * 0.5).sqrt().min(1.0))
}

/// Whether a point is at most `meters` from a center, as Elasticsearch decides it: by the point its doc values hold
/// ([`quantize`]) and [`sloppy_m`].
pub fn in_circle(lat: f64, lon: f64, meters: f64, y: f64, x: f64) -> bool {
    let (y, x) = quantize(y, x);
    sloppy_m(lat, lon, y, x) <= meters
}

/// How far in latitude (degrees) a point of a circle may be from its center at most, with a margin for what
/// [`in_circle`] rounds.
pub fn circle_band(meters: f64) -> f64 {
    meters / 111_194.9 + 1e-5
}

/// [`sloppy_m`] from one point: what depends on it alone computed once (the same operations, the same bits).
pub struct SloppyFrom {
    t: &'static Sloppy,
    lon1: f64,
    x1: f64,
    cos1: f64,
}

impl SloppyFrom {
    pub fn new(lat1: f64, lon1: f64) -> SloppyFrom {
        let t = sloppy_tables();
        let x1 = lat1.to_radians();
        SloppyFrom {
            t,
            lon1,
            x1,
            cos1: t.cos(x1),
        }
    }

    #[inline]
    pub fn m(&self, lat2: f64, lon2: f64) -> f64 {
        let t = self.t;
        let x2 = lat2.to_radians();
        let h1 = 1.0 - t.cos(self.x1 - x2);
        let h2 = 1.0 - t.cos((self.lon1 - lon2).to_radians());
        let h = h1 + self.cos1 * t.cos(x2) * h2;
        let key = f64::from_bits(h.to_bits() & 0xFFFF_FFFF_FFFF_FFF8);
        1.27420175428E7 * t.asin((key * 0.5).sqrt().min(1.0))
    }
}

struct Sloppy {
    tabs: &'static crate::sloppy::Tabs,
    asin_max: f64,
    asin_delta: f64,
    asin_indexer: f64,
    asin: [Vec<f64>; 5],
}

fn sloppy_tables() -> &'static Sloppy {
    static T: rdb_common::sync::OnceLock<Sloppy> = rdb_common::sync::OnceLock::new();
    T.get_or_init(|| {
        let asin_max = libm::sin(73.0f64.to_radians());
        let asin_delta = asin_max / 8192.0;
        let mut tabs: [Vec<f64>; 5] = std::array::from_fn(|_| vec![0.0; 8193]);
        for i in 0..8193usize {
            let x = i as f64 * asin_delta;
            tabs[0][i] = libm::asin(x);
            let inv = 1.0 / (1.0 - x * x);
            let inv05 = libm::sqrt(inv);
            let inv15 = inv05 * inv;
            let inv25 = inv15 * inv;
            let inv35 = inv25 * inv;
            tabs[1][i] = inv05;
            tabs[2][i] = x * inv15 * 0.5;
            tabs[3][i] = (1.0 + 2.0 * x * x) * inv25 * 0.16666666666666666;
            tabs[4][i] = (5.0 + 2.0 * x * (2.0 + x * (5.0 - 2.0 * x))) * inv35 * 0.041666666666666664;
        }
        Sloppy {
            tabs: crate::sloppy::tabs(),
            asin_max,
            asin_delta,
            asin_indexer: 1.0 / asin_delta,
            asin: tabs,
        }
    })
}

impl Sloppy {
    #[inline]
    fn cos(&self, a: f64) -> f64 {
        self.tabs.cos(a)
    }

    #[inline]
    fn asin(&self, v: f64) -> f64 {
        let (v, neg) = if v < 0.0 { (-v, true) } else { (v, false) };
        let r = if v <= self.asin_max {
            let i = (v * self.asin_indexer + 0.5) as i32 as usize;
            let d = v - i as f64 * self.asin_delta;
            let t = &self.asin;
            t[0][i] + d * (t[1][i] + d * (t[2][i] + d * (t[3][i] + d * t[4][i])))
        } else if v < 1.0 {
            let b = f64::from_bits;
            let t = (1.0 - v) * 0.5;
            let p = t
                * (b(4595172819793696085)
                    + t * (b(-4623835544539140227i64 as u64)
                        + t * (b(4596417465768494165)
                            + t * (b(-4637438604930937029i64 as u64)
                                + t * (b(4560439845004096136) + t * b(4540259411154564873))))));
            let q = 1.0
                + t * (b(-4610777653840302773i64 as u64)
                    + t * (b(4611733184086379208)
                        + t * (b(-4618997306433404583i64 as u64) + t * b(4590215604441354882))));
            let s = t.sqrt();
            let z = s + s * (p / q);
            b(4609753056924675352) - ((z + z) - b(4364452196894661639))
        } else if v == 1.0 {
            std::f64::consts::FRAC_PI_2
        } else {
            return f64::NAN;
        };
        if neg {
            -r
        } else {
            r
        }
    }
}

/// `plane` distance in meters: the fast flat approximation, accurate over short distances.
pub fn plane_m(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let x = (lon2 - lon1).to_radians() * ((lat1 + lat2) / 2.0).to_radians().cos();
    let y = (lat2 - lat1).to_radians();
    (x * x + y * y).sqrt() * EARTH_MEAN_RADIUS_M
}

/// Meters in one distance unit (`km`, `mi`, `nmi`, ...).
pub fn unit_meters(unit: &str) -> Option<f64> {
    Some(match unit {
        "m" | "meters" => 1.0,
        "km" | "kilometers" => 1000.0,
        "cm" | "centimeters" => 0.01,
        "mm" | "millimeters" => 0.001,
        "mi" | "miles" => 1609.344,
        "yd" | "yards" => 0.9144,
        "ft" | "feet" => 0.3048,
        "in" | "inch" => 0.0254,
        "nmi" | "NM" | "nauticalmiles" => 1852.0,
        _ => return None,
    })
}

/// The number of a distance and the meters of its unit, which is the longest one the text ends with: what comes before
/// it may have letters of its own (`1e3km`).
pub fn split_distance(s: &str) -> (&str, Option<f64>) {
    let mut ends = s.char_indices().map(|(i, _)| i).filter(|&i| i + 13 >= s.len());
    match ends.find_map(|i| Some((&s[..i], unit_meters(&s[i..])?))) {
        Some((n, unit)) => (n, Some(unit)),
        None => (s, None),
    }
}

/// A distance such as `200km`, `1.5mi` or a bare number of meters → meters.
pub fn parse_distance(v: &serde_json::Value) -> Option<f64> {
    match v {
        serde_json::Value::Number(n) => n.as_f64(),
        serde_json::Value::String(s) => {
            let (n, unit) = split_distance(s);
            Some(crate::util_fmt::parse_java_double(n)? * unit.unwrap_or(1.0))
        }
        _ => None,
    }
}

/// `validation_method`: what a query does with coordinates there are not.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Validation {
    #[default]
    Strict,
    /// they are brought into the range, around the globe
    Coerce,
    IgnoreMalformed,
}

impl Validation {
    pub fn parse(v: Option<&serde_json::Value>) -> Result<Validation, String> {
        let Some(v) = v.filter(|v| !v.is_null()) else {
            return Ok(Validation::Strict);
        };
        let name = crate::query::json_text(v);
        Ok(match name.to_ascii_uppercase().as_str() {
            "STRICT" => Validation::Strict,
            "COERCE" => Validation::Coerce,
            "IGNORE_MALFORMED" => Validation::IgnoreMalformed,
            _ => {
                return Err(format!(
                    "operator needs to be either [COERCE, IGNORE_MALFORMED, STRICT], but not [{name}]"
                ))
            }
        })
    }
}

pub fn valid_lat(lat: f64) -> bool {
    (-90.0..=90.0).contains(&lat)
}

pub fn valid_lon(lon: f64) -> bool {
    (-180.0..=180.0).contains(&lon)
}

/// Why Lucene takes no point (lat, lon).
pub fn invalid_point(lat: f64, lon: f64) -> Option<String> {
    let shown = crate::util_fmt::java_double_string;
    if !valid_lat(lat) {
        return Some(format!(
            "invalid latitude {}; must be between -90.0 and 90.0",
            shown(lat)
        ));
    }
    (!valid_lon(lon)).then(|| format!("invalid longitude {}; must be between -180.0 and 180.0", shown(lon)))
}

/// A point (lat, lon) brought into the range (Elasticsearch's `GeoUtils.normalizePoint`): over a pole it comes down on the
/// other side. `lon`: whether its longitude is changed as well.
pub fn normalize_point(mut lat: f64, mut lon: f64, turn: bool) -> (f64, f64) {
    let centered = |x: f64, of: f64| {
        let r = x % of;
        let r = if r <= 0.0 { r + of } else { r };
        if r > of / 2.0 {
            r - of
        } else {
            r
        }
    };
    let over = !valid_lat(lat) && !lat.is_nan();
    let turn = turn && !lon.is_nan() && (over || !valid_lon(lon));
    if over {
        lat = centered(lat, 360.0);
        let shifted = !valid_lat(lat);
        if lat < -90.0 {
            lat = -180.0 - lat;
        } else if lat > 90.0 {
            lat = 180.0 - lat;
        }
        if shifted {
            lon += match turn {
                true => 180.0,
                false if centered(lon, 360.0) > 0.0 => -180.0,
                false => 180.0,
            };
        }
    }
    (lat, if turn { centered(lon, 360.0) } else { lon })
}

/// [`parse_point`] for what comes with a request now: what Elasticsearch does not take is refused, with its words.
pub fn read_point(v: &serde_json::Value) -> Result<(f64, f64), String> {
    use serde_json::Value as J;
    let more = "field type does not accept > 3 dimensions";
    match v {
        J::Object(o) => {
            const KEYS: [&str; 5] = ["lon", "lat", "z", "type", "coordinates"];
            if let Some(k) = o.keys().find(|k| !KEYS.contains(&k.as_str())) {
                let known = KEYS.join(", ");
                return Err(format!("field [{k}] not supported - must be one of: {known}"));
            }
            let of_geojson = o.contains_key("type") || o.contains_key("coordinates");
            let needed = if of_geojson {
                ["type", "coordinates"]
            } else {
                ["lat", "lon"]
            };
            if let Some(k) = needed.iter().find(|k| !o.contains_key(**k)) {
                return Err(format!("Required [{k}]"));
            }
            if of_geojson && !o["type"].as_str().is_some_and(|t| t.eq_ignore_ascii_case("point")) {
                return Err("[type] for geo_point can only be 'Point'".into());
            }
            if o.get("coordinates").and_then(J::as_array).is_some_and(|c| c.len() > 3) {
                return Err(format!("[geo_point] {more}"));
            }
        }
        J::Array(a) if a.get(2).is_some_and(|z| !z.is_number()) => return Err(more.into()),
        J::Array(a) if a.len() > 3 => return Err("geo_point expected".into()),
        J::String(s) => {
            let t = s.trim();
            let coordinates = t.split(',').count();
            if coordinates > 3 {
                return Err(format!(
                    "failed to parse [{coordinates}], expected 2 or 3 coordinates but found: [{{}}]"
                ));
            }
            let point = t.get(..5).is_some_and(|p| p.eq_ignore_ascii_case("point"));
            if point && coordinates == 1 {
                let inner = t[5..].trim().trim_start_matches('(').trim_end_matches(')');
                let mut further = inner.split_whitespace().skip(2);
                if let Some(z) = further
                    .next()
                    .filter(|z| crate::util_fmt::parse_java_double(z).is_none())
                {
                    return Err(format!("invalid number found: {z}"));
                }
                if let Some(x) = further.next() {
                    return Err(format!("expected ) but found: {x}"));
                }
            } else if coordinates == 1 {
                // (a geohash has no spaces around it)
                geohash_parse(s)?;
            }
        }
        _ => {}
    }
    parse_point(v).ok_or_else(|| "latitude must be a number".to_string())
}

/// A point in any of the forms Elasticsearch accepts: `{lat, lon}`, `[lon, lat]`, `"lat,lon"`, a geohash,
/// WKT `POINT (lon lat)` or GeoJSON → (lat, lon).
pub fn parse_point(v: &serde_json::Value) -> Option<(f64, f64)> {
    use serde_json::Value as J;
    let num = |x: &J| match x {
        J::Number(n) => n.as_f64(),
        J::String(s) => crate::util_fmt::parse_java_double(s),
        _ => None,
    };
    match v {
        J::Object(o) => {
            if let (Some(lat), Some(lon)) = (o.get("lat"), o.get("lon")) {
                return Some((num(lat)?, num(lon)?));
            }
            let c = o.get("coordinates")?.as_array()?;
            Some((num(c.get(1)?)?, num(c.first()?)?))
        }
        J::Array(a) if a.len() >= 2 => Some((num(&a[1])?, num(&a[0])?)),
        J::String(s) => {
            let s = s.trim();
            if let Some((a, b)) = s.split_once(',') {
                // (a third number is the altitude, which is not kept)
                let (b, alt) = b.split_once(',').map_or((b, None), |(b, alt)| (b, Some(alt)));
                if let Some(alt) = alt {
                    alt.trim().parse::<f64>().ok()?;
                }
                return Some((
                    crate::util_fmt::parse_java_double(a)?,
                    crate::util_fmt::parse_java_double(b)?,
                ));
            }
            let upper = s.to_ascii_uppercase();
            if let Some(rest) = upper.strip_prefix("POINT") {
                let inner = rest.trim().strip_prefix('(')?.strip_suffix(')')?;
                let mut it = inner.split_whitespace();
                let lon: f64 = it.next()?.parse().ok()?;
                let lat: f64 = it.next()?.parse().ok()?;
                return Some((lat, lon));
            }
            // a geohash stands for the south-west corner of its cell (Elasticsearch's `resetFromGeoHash`)
            let (min_lat, _, min_lon, _) = geohash_bounds(s)?;
            Some((min_lat, min_lon))
        }
        _ => None,
    }
}

/// [`parse_point`] for a corner of a box: a geohash stands for that corner of its cell.
pub fn parse_corner(v: &serde_json::Value, top: bool, right: bool) -> Option<(f64, f64)> {
    let hash = v.as_str().map(str::trim).filter(|s| !s.contains(','));
    let hash = hash.filter(|s| !s.get(..5).is_some_and(|p| p.eq_ignore_ascii_case("point")));
    let Some(s) = hash else { return parse_point(v) };
    let (min_lat, max_lat, min_lon, max_lon) = geohash_bounds(s)?;
    Some((
        if top { max_lat } else { min_lat },
        if right { max_lon } else { min_lon },
    ))
}

/// The edges of a box (top, left, bottom, right), given by two opposite corners, by the edges or as a `BBOX`.
pub fn parse_box(p: &serde_json::Value) -> Result<[f64; 4], String> {
    use serde_json::Value as J;
    let corner = |names: [&str; 2]| {
        let (top, right) = (names[0].starts_with("top"), names[0].ends_with("right"));
        names
            .into_iter()
            .find_map(|k| Some((k, p.get(k)?)))
            .map(|(k, x)| parse_corner(x, top, right).ok_or_else(|| format!("could not parse [{k}]")))
    };
    let edge = |k: &str| {
        let of = |x: &J| x.as_f64().or_else(|| crate::util_fmt::parse_java_double(x.as_str()?));
        p.get(k).map(|x| of(x).ok_or_else(|| format!("[{k}] must be a number")))
    };
    if let (Some(tl), Some(br)) = (corner(["top_left", "topLeft"]), corner(["bottom_right", "bottomRight"])) {
        let ((top, left), (bottom, right)) = (tl?, br?);
        return Ok([top, left, bottom, right]);
    }
    if let (Some(tr), Some(bl)) = (corner(["top_right", "topRight"]), corner(["bottom_left", "bottomLeft"])) {
        let ((top, right), (bottom, left)) = (tr?, bl?);
        return Ok([top, left, bottom, right]);
    }
    if let (Some(t), Some(l), Some(b), Some(r)) = (edge("top"), edge("left"), edge("bottom"), edge("right")) {
        return Ok([t?, l?, b?, r?]);
    }
    let Some(text) = p.get("wkt").and_then(J::as_str) else {
        return Err("bounding box corners are missing".into());
    };
    // BBOX (left, right, top, bottom)
    let inner = text.trim().strip_prefix("BBOX").map(str::trim);
    let inner = inner.and_then(|x| x.strip_prefix('(')?.strip_suffix(')'));
    let of = |x: &str| {
        x.split(',')
            .map(|x| x.trim().parse().ok())
            .collect::<Option<Vec<f64>>>()
    };
    match inner.and_then(of).as_deref() {
        Some([_, _, top, bottom]) if top < bottom => Err("max y cannot be less than min y".into()),
        Some([left, right, top, bottom]) => Ok([*top, *left, *bottom, *right]),
        _ => Err("could not parse [wkt]".into()),
    }
}

/// The first third coordinate of a point or shape, in any of the forms they are written.
pub fn altitude(v: &serde_json::Value) -> Option<f64> {
    use serde_json::Value as J;
    match v {
        J::Array(a) if a.first().is_some_and(J::is_number) => a.get(2)?.as_f64(),
        J::Array(a) => a.iter().find_map(altitude),
        J::Object(o) => match o.get("z") {
            Some(z) => z.as_f64(),
            None => altitude(o.get("coordinates").or_else(|| o.get("geometries"))?),
        },
        J::String(s) => {
            let numbers = |t: &str| -> Option<f64> { t.split_whitespace().nth(2)?.parse().ok() };
            match s.contains('(') {
                true => s.split(['(', ')', ',']).find_map(numbers),
                false => s.split(',').nth(2)?.trim().parse().ok(),
            }
        }
        _ => None,
    }
}

const GEOHASH_ALPHABET: &[u8] = b"0123456789bcdefghjkmnpqrstuvwxyz";

/// Bounds of a geohash cell: (min_lat, max_lat, min_lon, max_lon).
pub fn geohash_bounds(hash: &str) -> Option<(f64, f64, f64, f64)> {
    if hash.is_empty() {
        return None;
    }
    let (mut lat, mut lon) = ((-90.0f64, 90.0f64), (-180.0f64, 180.0f64));
    let mut even = true;
    // (what follows the twelfth letter is not read, as in `geohash_parse`)
    for c in hash.bytes().take(12) {
        let idx = GEOHASH_ALPHABET.iter().position(|a| *a == c.to_ascii_lowercase())?;
        for bit in (0..5).rev() {
            let r = if even { &mut lon } else { &mut lat };
            let mid = (r.0 + r.1) / 2.0;
            if idx >> bit & 1 == 1 {
                r.0 = mid;
            } else {
                r.1 = mid;
            }
            even = !even;
        }
    }
    Some((lat.0, lat.1, lon.0, lon.1))
}

#[cfg(test)]
mod distance_tests {
    use super::*;

    #[test]
    fn a_point_that_is_not_moved_has_the_same_answer() {
        let mut x = 7u64;
        let mut any = || {
            x = x
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (x >> 33) as f64 / (1u64 << 31) as f64
        };
        let mut clear = 0;
        for n in 0..300 {
            // from a part of the world down to what is hardly larger than the lattice
            let size = [40.0, 1.0, 1e-3, 1e-5, 2e-7][n % 5];
            let (lon, lat) = (any() * 200.0 - 100.0, any() * 80.0 - 40.0);
            let mut r: Vec<(f64, f64)> = (0..3 + n % 9)
                .map(|_| (lon + any() * size, lat + any() * size))
                .collect();
            if n % 3 == 0 {
                // edges along a latitude and a longitude
                r[1].1 = r[0].1;
                r[2].0 = r[1].0;
            }
            r.push(r[0]);
            let shape = QueryShape::new(vec![vec![r.clone()]]);
            let o = shape.outline();
            for k in 0..400 {
                let i = k % (r.len() - 1);
                let (a, b, t) = (r[i], r[i + 1], any());
                let on = (a.0 + (b.0 - a.0) * t, a.1 + (b.1 - a.1) * t);
                let (x, y) = match k % 4 {
                    0 => (lon + any() * size, lat + any() * size),
                    1 => on,
                    2 => (on.0 + (any() - 0.5) * 1e-6, on.1 + (any() - 0.5) * 1e-6),
                    // beside a vertex, at its height
                    _ => (a.0 + (any() - 0.5) * size, a.1),
                };
                let moved = quantize(y, x);
                clear += usize::from(o.holds_clearly(y, x).is_some());
                assert_eq!(o.holds_moved(y, x), o.holds(moved.0, moved.1), "{r:?}: {x} {y}");
            }
        }
        assert!(clear > 20_000, "{clear}");
    }

    #[test]
    fn an_outline_answers_as_the_shape() {
        let mut x = 5u32;
        let mut any = |n: u32| {
            x = x.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            f64::from((x >> 16) % n)
        };
        for n in 0..40 {
            // parts with holes, lines and points, on a small grid so that much of it touches
            let mut ring = |close: bool| {
                let mut r: Vec<(f64, f64)> = (0..4 + n).map(|_| (any(30) - 15.0, any(20) - 10.0)).collect();
                if close {
                    r.push(r[0]);
                }
                r
            };
            let shape = vec![
                vec![ring(true), ring(true)],
                vec![ring(false)],
                vec![ring(true)],
                line_part(ring(true)),
                vec![vec![(3.0, 4.0)]],
            ];
            let mut o = Outline::new(&shape);
            o.few = None;
            let mut all = Outline::new(&shape);
            all.few = Some(shape.clone());
            for lat in -22..=22 {
                for lon in -32..=32 {
                    let (lat, lon) = (f64::from(lat) / 2.0, f64::from(lon) / 2.0);
                    let is = point_in_shape(lat, lon, &shape);
                    let ring = |r: &Vec<(f64, f64)>| on_ring(lon, lat, r) || point_in_ring(lon, lat, r);
                    let plain = shape.iter().any(|p| match is_line(p) {
                        true => on_ring(lon, lat, &p[0]),
                        false => ring(&p[0]) && !p[1..].iter().any(ring),
                    });
                    assert_eq!(is, plain, "{n}: {lat} {lon}");
                    assert_eq!(o.holds(lat, lon), is, "{n}: {lat} {lon}");
                    assert_eq!(all.holds(lat, lon), is, "{n}: {lat} {lon}");
                }
            }
        }
    }
    use serde_json::json;

    /// The encodings without the division give the integers of `(x / step).floor()` everywhere: random
    /// coordinates, the lattice and the values a few ulps around its points and midpoints, the bounds, and
    /// values that are not coordinates.
    #[test]
    fn encodings_match_the_division() {
        let old_lat = |x: f64| {
            if x >= 90.0 {
                i32::MAX as i64
            } else {
                (x / LAT_DECODE).floor() as i64
            }
        };
        let old_lon = |x: f64| {
            if x >= 180.0 {
                i32::MAX as i64
            } else {
                (x / LON_DECODE).floor() as i64
            }
        };
        // many at once are what each is
        let many = |all: &[f64]| {
            for lat in [true, false] {
                let mut got = all.to_vec();
                quantize_all(&mut got, lat);
                for (x, got) in all.iter().zip(got) {
                    let one = if lat { quantize(*x, 0.0).0 } else { quantize(0.0, *x).1 };
                    assert_eq!(got.to_bits(), one.to_bits(), "{lat} {x:e} ({:#x})", x.to_bits());
                }
            }
        };
        let seen = std::cell::RefCell::new(Vec::new());
        let check = |x: f64| {
            assert_eq!(enc_lat(x), old_lat(x), "lat {x:e} ({:#x})", x.to_bits());
            assert_eq!(enc_lon(x), old_lon(x), "lon {x:e} ({:#x})", x.to_bits());
            seen.borrow_mut().push(x);
            if seen.borrow().len() == 4099 {
                many(&seen.take());
            }
        };
        let around = |x: f64, check: &dyn Fn(f64)| {
            let mut a = x;
            let mut b = x;
            for _ in 0..8 {
                check(a);
                check(b);
                a = f64::from_bits(a.to_bits().wrapping_add(1));
                b = f64::from_bits(b.to_bits().wrapping_sub(1));
            }
            check(-x);
        };
        let mut s = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            s
        };
        for _ in 0..3_000_000 {
            let r = next();
            let u = (r >> 11) as f64 / (1u64 << 53) as f64;
            check(u * 360.0 - 180.0);
            check(u * 180.0 - 90.0);
            // OSM-like decimals with 7 places
            check(((r % 3_600_000_001) as f64 - 1_800_000_000.0) / 1e7);
            // lattice points, midpoints and quarter points of both encodings, and their neighbours
            let k = (r >> 32) as i32 as f64;
            for step in [LAT_DECODE, LON_DECODE] {
                for off in [0.0, 0.25, 0.5, 0.75] {
                    around((k + off) * step, &check);
                }
            }
        }
        for x in [
            0.0,
            -0.0,
            90.0,
            -90.0,
            180.0,
            -180.0,
            89.99999999,
            179.9999999,
            1e300,
            -1e300,
            1e-300,
            f64::MIN_POSITIVE,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            1e10,
            -1e10,
        ] {
            around(x, &check);
            check(x);
        }
        // the quantized coordinates map onto themselves
        for _ in 0..200_000 {
            let r = next();
            let (a, b) = quantize(
                (r >> 11) as f64 / (1u64 << 53) as f64 * 180.0 - 90.0,
                (r % 1_000_003) as f64 / 1_000_003.0 * 360.0 - 180.0,
            );
            assert_eq!(quantize(a, b), (a, b));
            check(a);
            check(b);
        }
        many(&seen.take());
    }

    #[test]
    fn containment_of_points_and_shapes() {
        let square =
            |x0: f64, y0: f64, x1: f64, y1: f64| vec![vec![vec![(x0, y0), (x1, y0), (x1, y1), (x0, y1), (x0, y0)]]];
        let big = square(0.0, 0.0, 10.0, 10.0);
        assert!(point_in_shape(5.0, 5.0, &big));
        assert!(!point_in_shape(11.0, 5.0, &big));
        assert!(shape_within(&square(2.0, 2.0, 4.0, 4.0), &big, true));
        assert!(!shape_within(&square(8.0, 8.0, 12.0, 12.0), &big, true));
        assert!(!shape_within(&big, &square(2.0, 2.0, 4.0, 4.0), true));
        assert!(!shape_within(&square(20.0, 20.0, 21.0, 21.0), &big, true));
        // (the border belongs to it, or not)
        assert!(shape_within(&big, &big, true) && !shape_within(&big, &big, false));
    }

    #[test]
    fn distances_units_points_and_geohashes() {
        // one degree of latitude is about 111.195 km on the mean sphere
        let d = haversine_m(40.0, -70.0, 41.0, -70.0);
        assert!((d - 111_195.0).abs() < 5.0, "{d}");
        assert!((plane_m(40.0, -70.0, 41.0, -70.0) - d).abs() < 1.0);
        assert_eq!(haversine_m(10.0, 20.0, 10.0, 20.0), 0.0);
        assert_eq!(parse_distance(&json!("200km")), Some(200_000.0));
        assert_eq!(parse_distance(&json!("1.5 mi")), Some(1.5 * 1609.344));
        assert_eq!(parse_distance(&json!(12)), Some(12.0));
        assert_eq!(parse_distance(&json!("5parsecs")), None);
        assert_eq!(parse_point(&json!({"lat": 41.5, "lon": -70})), Some((41.5, -70.0)));
        assert_eq!(parse_point(&json!([-70, 41.5])), Some((41.5, -70.0)));
        assert_eq!(parse_point(&json!("41.5,-70")), Some((41.5, -70.0)));
        assert_eq!(parse_point(&json!("POINT (-70 41.5)")), Some((41.5, -70.0)));
        assert_eq!(
            parse_point(&json!({"type": "Point", "coordinates": [-70, 41.5]})),
            Some((41.5, -70.0))
        );
        let (lat, lon) = parse_point(&json!("u4pruydqqvj")).unwrap();
        assert_eq!(quantize(lat, lon).0, 57.649109959602356);
        assert!((lat - 57.64911).abs() < 1e-5 && (lon - 10.40744).abs() < 1e-5);
        let (a, b, c, d) = geohash_bounds("u4").unwrap();
        assert!(a < 57.6 && 57.6 < b && c < 10.4 && 10.4 < d);
    }
}

// ------------------------------------------------------------------ grids

/// The doc value of a point in Elasticsearch: the latitude's 32-bit encoding, then the longitude's (as an
/// unsigned low half). The points of one document are ordered by it.
pub fn doc_value(lat: f64, lon: f64) -> i64 {
    (enc_lat(lat) << 32) | (enc_lon(lon) & 0xffff_ffff)
}

/// The coordinates of a point as Elasticsearch's doc values hold them: (latitude, longitude) of the lattice
/// point of Lucene's 32-bit encoding.
#[inline]
pub fn quantize(lat: f64, lon: f64) -> (f64, f64) {
    (enc_lat(lat) as f64 * LAT_DECODE, enc_lon(lon) as f64 * LON_DECODE)
}

/// [`quantize`] of the latitudes (or longitudes) of many points: the same numbers, without a branch for each.
pub fn quantize_all(v: &mut [f64], lat: bool) {
    let (inv, step) = if lat {
        (LAT_INV, LAT_DECODE)
    } else {
        (LON_INV, LON_DECODE)
    };
    const EPS: f64 = 1.0 / 4096.0;
    const ROUND: f64 = (3u64 << 51) as f64;
    for part in v.chunks_mut(16) {
        let mut out = [0f64; 16];
        let mut odd = false;
        for (o, x) in out.iter_mut().zip(part.iter()) {
            // (see `floor_div`: `q` tells the floor of the quotient, or that `x` is on the lattice)
            let q = x * inv;
            // the whole number next to it: what is added leaves no room for a fraction
            let whole = (q + ROUND) - ROUND;
            let near = whole * step;
            let on = near == *x;
            odd |= !((q.abs() < i32::MAX as f64) & (on | ((q - whole).abs() > EPS)));
            let below = if whole > q { step } else { 0.0 };
            // (`(whole - 1) * step`: a product and a difference without rounding)
            *o = if on { near } else { near - below };
        }
        if odd {
            for (o, x) in out.iter_mut().zip(part.iter()) {
                *o = if lat { quantize(*x, 0.0).0 } else { quantize(0.0, *x).1 };
            }
        }
        part.copy_from_slice(&out[..part.len()]);
    }
}

/// The vertices of a shape as Lucene indexes them ([`quantize`]).
pub fn quantize_shape(shape: &mut [Rings]) {
    for p in shape.iter_mut().flatten().flatten() {
        let (lat, lon) = quantize(p.1, p.0);
        *p = (lon, lat);
    }
}

/// The geohash cell of `len` characters a point lies in, as the number its characters spell (5 bits each).
/// The bits are those of the point's 32-bit encoding, as in Elasticsearch's `Geohash.longEncode`.
pub fn geohash_cell(lat: f64, lon: f64, len: u32) -> u64 {
    let la = (enc_lat(lat) as i32 as u32) ^ 0x8000_0000;
    let lo = (enc_lon(lon) as i32 as u32) ^ 0x8000_0000;
    // bit i of the latitude to bit 2i, of the longitude to bit 2i + 1
    let m = spread_bits(la) | spread_bits(lo) << 1;
    (m >> 4) >> (60 - 5 * len)
}

/// Bit i of `x` to bit 2i.
#[inline]
fn spread_bits(x: u32) -> u64 {
    let mut v = x as u64;
    v = (v | v << 16) & 0x0000_FFFF_0000_FFFF;
    v = (v | v << 8) & 0x00FF_00FF_00FF_00FF;
    v = (v | v << 4) & 0x0F0F_0F0F_0F0F_0F0F;
    v = (v | v << 2) & 0x3333_3333_3333_3333;
    (v | v << 1) & 0x5555_5555_5555_5555
}

/// The characters of a geohash cell.
pub fn geohash_text(cell: u64, len: u32) -> String {
    (0..len)
        .rev()
        .map(|i| GEOHASH_ALPHABET[(cell >> (5 * i) & 31) as usize] as char)
        .collect()
}

/// A geohash as its cell number and length; the error is the text Elasticsearch gives.
pub fn geohash_parse(hash: &str) -> Result<(u64, u32), String> {
    if hash.is_empty() {
        return Err("empty geohash".into());
    }
    let mut cell = 0u64;
    let mut len = 0;
    for c in hash.chars().take(12) {
        let idx = GEOHASH_ALPHABET
            .iter()
            .position(|a| *a as char == c)
            .ok_or_else(|| format!("unsupported symbol [{c}] in geohash [{hash}]"))?;
        cell = cell << 5 | idx as u64;
        len += 1;
    }
    Ok((cell, len))
}

/// What is wrong with a point written as a geohash; `None`: it is not written as one.
pub fn bad_hash(v: &serde_json::Value) -> Option<String> {
    let s = v.as_str()?.trim();
    let other = s.contains(',') || s.get(..5).is_some_and(|p| p.eq_ignore_ascii_case("point"));
    geohash_parse(s).err().filter(|_| !other)
}

/// The rectangle of a geohash cell as Elasticsearch's `Geohash.toBoundingBox` computes it:
/// (min_lat, max_lat, min_lon, max_lon).
pub fn geohash_rect(cell: u64, len: u32) -> (f64, f64, f64, f64) {
    const LAT_SCALE: f64 = 4294967296.0 / 180.0;
    const LON_SCALE: f64 = 4294967296.0 / 360.0;
    let bits = 5 * len;
    let (lon_bits, lat_bits) = (bits.div_ceil(2), bits / 2);
    let (mut lat, mut lon) = (0u64, 0u64);
    for i in 0..bits {
        // the first bit of a geohash halves the longitudes
        let bit = cell >> (bits - 1 - i) & 1;
        if i % 2 == 0 {
            lon = lon << 1 | bit;
        } else {
            lat = lat << 1 | bit;
        }
    }
    let lat_at = |k: u64| match lat_bits {
        0 => [-90.0, 90.0][k as usize],
        n if k == 1 << n => 90.0,
        n => (k << (32 - n)) as f64 / LAT_SCALE - 90.0,
    };
    let lon_at = |k: u64| match k == 1 << lon_bits {
        true => 180.0,
        false => (k << (32 - lon_bits)) as f64 / LON_SCALE - 180.0,
    };
    (lat_at(lat), lat_at(lat + 1), lon_at(lon), lon_at(lon + 1))
}

/// The highest zoom of a map tile.
pub const MAX_ZOOM: u32 = 29;
/// The latitude the map tiles end at.
pub(crate) const TILE_MAX_LAT: f64 = 85.0511287798066;

/// The column of the map tile a longitude lies in, of `tiles` columns.
pub fn tile_x(lon: f64, tiles: u32) -> u32 {
    let x = ((lon + 180.0) / 360.0 * tiles as f64).floor();
    (x.max(0.0) as u32).min(tiles - 1)
}

/// The row of the map tile a latitude lies in, of `tiles` rows.
pub fn tile_y(lat: f64, tiles: u32) -> u32 {
    let lat = lat.clamp(-TILE_MAX_LAT, TILE_MAX_LAT);
    let sin = (std::f64::consts::FRAC_PI_2 - lat.to_radians()).cos();
    let y = ((0.5 - ((1.0 + sin) / (1.0 - sin)).ln() / (4.0 * std::f64::consts::PI)) * tiles as f64).floor();
    (y.max(0.0) as u32).min(tiles - 1)
}

/// [`tile_y`] for many points of one zoom: the latitudes of the rows met so far, so that a point well inside
/// one of them takes its row without the logarithm (a point within a billionth of a degree of a row's edge
/// takes the formula).
pub struct TileRows {
    tiles: u32,
    /// (south, north, row), by south
    rows: Vec<(f64, f64, u32)>,
}

impl TileRows {
    const MAX_ROWS: usize = 1024;
    const EDGE: f64 = 1e-9;

    pub fn new(tiles: u32) -> TileRows {
        TileRows {
            tiles,
            rows: Vec::new(),
        }
    }

    /// The north edge of row `y` (its south edge is the north edge of row `y + 1`).
    fn north(&self, y: u32) -> f64 {
        let n = std::f64::consts::PI * (1.0 - 2.0 * y as f64 / self.tiles as f64);
        libm::atan(libm::sinh(n)) * (180.0 / std::f64::consts::PI)
    }

    #[inline]
    pub fn y(&mut self, lat: f64) -> u32 {
        if lat.abs() < TILE_MAX_LAT - 1e-6 {
            let i = self.rows.partition_point(|r| r.0 <= lat);
            if let Some(&(s, n, y)) = i.checked_sub(1).and_then(|i| self.rows.get(i)) {
                if lat >= s + Self::EDGE && lat <= n - Self::EDGE {
                    return y;
                }
            }
        }
        let y = tile_y(lat, self.tiles);
        if self.rows.len() < Self::MAX_ROWS && y + 1 < self.tiles && lat.abs() < TILE_MAX_LAT - 1e-6 {
            let (s, n) = (self.north(y + 1), self.north(y));
            if s < n && lat >= s && lat <= n {
                let i = self.rows.partition_point(|r| r.0 < s);
                if self.rows.get(i).is_none_or(|r| r.2 != y) {
                    self.rows.insert(i, (s, n, y));
                }
            }
        }
        y
    }
}

/// The diagonal of a rectangle on a map (Mercator), whose width of the earth is 1.
pub fn map_size(south: f64, north: f64, west: f64, east: f64) -> f64 {
    let y = |lat: f64| {
        let lat = lat.clamp(-TILE_MAX_LAT, TILE_MAX_LAT).to_radians();
        (std::f64::consts::FRAC_PI_4 + lat / 2.0).tan().ln() / (2.0 * std::f64::consts::PI)
    };
    ((east - west) / 360.0).hypot(y(north) - y(south))
}

/// The rectangle of a map tile: (north, west, south, east).
pub fn tile_rect(zoom: u32, x: u32, y: u32) -> (f64, f64, f64, f64) {
    let tiles = (1u64 << zoom) as f64;
    let lat = |y: u32| {
        let n = std::f64::consts::PI - 2.0 * std::f64::consts::PI * y as f64 / tiles;
        libm::atan(libm::sinh(n)) * (180.0 / std::f64::consts::PI)
    };
    let lon = |x: u32| x as f64 / tiles * 360.0 - 180.0;
    (lat(y), lon(x), lat(y + 1), lon(x + 1))
}

/// The cell a `geo_grid` query names.
#[derive(Clone, Debug)]
pub enum GridCell {
    /// a geohash: the number its characters spell, and their count
    Hash(u64, u32),
    /// a map tile: zoom, x, y (not validated)
    Tile(i64, i64, i64),
    /// an H3 cell
    Hex(h3o::CellIndex),
}

impl GridCell {
    /// `zoom/x/y` as a tile; the error is the text Elasticsearch gives.
    pub fn tile(text: &str) -> Result<GridCell, String> {
        let parts: Vec<Option<i64>> = text.split('/').map(|p| p.parse().ok()).collect();
        match parts[..] {
            [Some(z), Some(x), Some(y)] => Ok(GridCell::Tile(z, x, y)),
            _ => Err(format!(
                "Invalid geotile_grid hash string of {text}. Must be three integers in a form \"zoom/x/y\"."
            )),
        }
    }

    /// An H3 address; the error is Elasticsearch's.
    pub fn hex(text: &str) -> Result<GridCell, crate::error::EsError> {
        let bad = || crate::error::EsError::illegal(format!("Invalid h3 address [{text}]"));
        let v = u64::from_str_radix(text, 16).map_err(|_| {
            let mut e = bad();
            e.extra.push((
                "caused_by".into(),
                serde_json::json!({"type": "number_format_exception", "reason": format!("For input string: \"{text}\" under radix 16")}),
            ));
            e
        })?;
        h3o::CellIndex::try_from(v).map(GridCell::Hex).map_err(|_| bad())
    }

    /// The points of the cell in Lucene's 32-bit encoding, bounds included: (min_lat, max_lat, min_lon,
    /// max_lon). A cell ends one step before the next one begins, so no point is in two cells.
    pub fn encoded(&self) -> Result<(i64, i64, i64, i64), String> {
        match *self {
            GridCell::Hash(cell, len) => {
                let bits = 5 * len;
                let (lon_bits, lat_bits) = (bits.div_ceil(2).min(30), (bits / 2).min(30));
                let (mut lat, mut lon) = (0i64, 0i64);
                for i in 0..bits {
                    let bit = (cell >> (bits - 1 - i) & 1) as i64;
                    if i % 2 == 0 {
                        lon = lon << 1 | bit;
                    } else {
                        lat = lat << 1 | bit;
                    }
                }
                let range = |prefix: i64, n: u32| {
                    let low = (prefix << (32 - n)) - (1 << 31);
                    (low, low + (1i64 << (32 - n)) - 1)
                };
                let ((a, b), (c, d)) = (range(lat, lat_bits), range(lon, lon_bits));
                Ok((a, b, c, d))
            }
            GridCell::Hex(_) => Ok((i32::MIN as i64, i32::MAX as i64, i32::MIN as i64, i32::MAX as i64)),
            GridCell::Tile(z, x, y) => {
                if !(0..=MAX_ZOOM as i64).contains(&z) || x < 0 || y < 0 || x >= 1 << z || y >= 1 << z {
                    return Err(format!("Zoom/X/Y combination is not valid: {z}/{x}/{y}"));
                }
                let (north, west, south, east) = tile_rect(z as u32, x as u32, y as u32);
                // a tile ends one step before the next one begins: to the east, and to the south (its rows
                // are counted from the north)
                let before = |v: i64| if v == i32::MAX as i64 { v } else { v - 1 };
                let after = |v: i64| if v == i32::MIN as i64 { v } else { v + 1 };
                Ok((
                    after(enc_lat(south)),
                    enc_lat(north),
                    enc_lon(west),
                    before(enc_lon(east)),
                ))
            }
        }
    }

    /// The outline of the cell as a polygon of (lon, lat) rings.
    pub fn rings(&self) -> Result<Vec<Vec<Vec<(f64, f64)>>>, String> {
        let rect = |s: f64, n: f64, w: f64, e: f64| vec![vec![vec![(w, n), (e, n), (e, s), (w, s), (w, n)]]];
        match *self {
            GridCell::Hash(cell, len) => {
                let (s, n, w, e) = geohash_rect(cell, len);
                Ok(rect(s, n, w, e))
            }
            GridCell::Tile(z, x, y) => {
                self.encoded()?;
                let (n, w, s, e) = tile_rect(z as u32, x as u32, y as u32);
                Ok(rect(s, n, w, e))
            }
            GridCell::Hex(c) => Ok(hex_rings(c)),
        }
    }

    /// Whether the cell holds a point.
    #[inline]
    pub fn holds(rect: &(i64, i64, i64, i64), lat: f64, lon: f64) -> bool {
        let (y, x) = (enc_lat(lat), enc_lon(lon));
        y >= rect.0 && y <= rect.1 && x >= rect.2 && x <= rect.3
    }
}

/// The outline of an H3 cell. One over the date line has a part on each side of it, one with a pole in it reaches it.
pub fn hex_rings(cell: h3o::CellIndex) -> Vec<Vec<Vec<(f64, f64)>>> {
    let mut ring: Vec<(f64, f64)> = cell.boundary().iter().map(|p| (p.lng(), p.lat())).collect();
    ring.push(ring[0]);
    if ring.windows(2).all(|w| (w[0].0 - w[1].0).abs() <= 180.0) {
        return vec![vec![ring]];
    }
    // the longitudes as they go on from vertex to vertex
    for i in 1..ring.len() {
        let turns = ((ring[i].0 - ring[i - 1].0) / 360.0).round();
        ring[i].0 -= turns * 360.0;
    }
    let (first, last) = (ring[0], ring[ring.len() - 1]);
    if (last.0 - first.0).abs() > 180.0 {
        let pole = 90f64.copysign(first.1);
        ring.extend([(last.0, pole), (first.0, pole), first]);
    }
    let mut out = Vec::new();
    for turn in [-360.0, 0.0, 360.0] {
        let moved: Vec<(f64, f64)> = ring.iter().map(|&(x, y)| (x + turn, y)).collect();
        let part = side_of(&side_of(&moved, -180.0, true), 180.0, false);
        if part.len() > 3 {
            out.push(vec![part]);
        }
    }
    out
}

/// The part of a closed ring to the east (or west) of the meridian `at`.
fn side_of(ring: &[(f64, f64)], at: f64, east: bool) -> Vec<(f64, f64)> {
    let within = |p: &(f64, f64)| if east { p.0 >= at } else { p.0 <= at };
    let mut out: Vec<(f64, f64)> = Vec::with_capacity(ring.len() + 2);
    for w in ring.windows(2) {
        if within(&w[0]) {
            out.push(w[0]);
        }
        if within(&w[0]) != within(&w[1]) {
            let t = (at - w[0].0) / (w[1].0 - w[0].0);
            out.push((at, w[0].1 + t * (w[1].1 - w[0].1)));
        }
    }
    out.dedup();
    if let Some(&p) = out.first() {
        out.push(p);
    }
    out
}

/// The rows whose point lies in an H3 cell: the cell of its resolution the point (as doc values hold it) is in.
#[cold]
#[inline(never)]
pub fn hex_docs(
    cell: h3o::CellIndex,
    pts: &crate::index::GeoPts,
    rows: u32,
    live: impl Fn(u32) -> bool,
) -> roaring::RoaringBitmap {
    let mut docs = roaring::RoaringBitmap::new();
    let res = cell.resolution();
    for r in 0..rows {
        if live(r)
            && pts.any(r, |lat, lon| {
                let (lat, lon) = quantize(lat, lon);
                h3o::LatLng::new(lat, lon).is_ok_and(|p| p.to_cell(res) == cell)
            })
        {
            docs.insert(r);
        }
    }
    docs
}

/// The number of characters of the geohash cells that are no larger than `meters`
/// (Elasticsearch's `GeoUtils.geoHashLevelsForPrecision`).
pub fn geohash_len_for(meters: f64) -> u32 {
    const EQUATOR: f64 = 2.0 * std::f64::consts::PI * 6_378_137.0;
    const POLAR: f64 = std::f64::consts::PI * 6_356_752.314_245;
    if meters == 0.0 {
        return 24;
    }
    let ratio = 1.0 + POLAR / EQUATOR;
    let width = (meters * meters / (ratio * ratio)).sqrt();
    let part = (EQUATOR / width).ceil();
    if part == 1.0 {
        return 1;
    }
    let bits = (part.ln() / 2f64.ln()).ceil().round() as u32;
    let (full, left) = (bits / 5, bits % 5);
    full + (left > 0) as u32 + full + (left > 3) as u32
}

#[cfg(test)]
mod grid_tests {
    #[test]
    fn sloppy_from_matches_sloppy_m() {
        let mut x = 0x2545_f491_4f6c_dd1du64;
        let mut f = move |lo: f64, hi: f64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            lo + (hi - lo) * (x >> 11) as f64 / (1u64 << 53) as f64
        };
        for _ in 0..200 {
            let (la, lo) = (f(-90.0, 90.0), f(-180.0, 180.0));
            let s = super::SloppyFrom::new(la, lo);
            for _ in 0..500 {
                let (a, b) = (f(-90.0, 90.0), f(-180.0, 180.0));
                assert_eq!(s.m(a, b).to_bits(), super::sloppy_m(la, lo, a, b).to_bits());
            }
        }
    }

    use super::*;

    #[test]
    fn geohash_bits_and_tile_rows() {
        // the interleave against the bit-by-bit one; the cached tile rows against the formula
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 11) as f64 / (1u64 << 53) as f64
        };
        let mut rows: Vec<TileRows> = (0..=29).map(|z| TileRows::new(1u32 << z)).collect();
        for _ in 0..200_000 {
            let (lat, lon) = (next() * 180.0 - 90.0, next() * 360.0 - 180.0);
            let (lat, lon) = if next() < 0.3 {
                (48.8 + next() * 0.2, 2.2 + next() * 0.2)
            } else {
                (lat, lon)
            };
            let la = (enc_lat(lat) as i32 as u32) ^ 0x8000_0000;
            let lo = (enc_lon(lon) as i32 as u32) ^ 0x8000_0000;
            let mut m = 0u64;
            for i in 0..32 {
                m |= ((la >> i & 1) as u64) << (2 * i) | ((lo >> i & 1) as u64) << (2 * i + 1);
            }
            for len in 1..=12 {
                assert_eq!(geohash_cell(lat, lon, len), (m >> 4) >> (60 - 5 * len));
            }
            let z = (next() * 30.0) as usize % 30;
            assert_eq!(rows[z].y(lat), tile_y(lat, 1u32 << z), "lat {lat} zoom {z}");
        }
    }

    #[test]
    fn a_geohash_cell_is_the_prefix_of_the_points_hash() {
        // (57.64911, 10.40744) is the textbook point of the geohash u4pruydqqvj
        for len in 1..=11u32 {
            let cell = geohash_cell(57.64911, 10.40744, len);
            assert_eq!(geohash_text(cell, len), "u4pruydqqvj"[..len as usize]);
            assert_eq!(geohash_parse(&geohash_text(cell, len)), Ok((cell, len)));
            let (a, b, c, d) = geohash_rect(cell, len);
            assert!(a <= 57.64911 && 57.64911 < b && c <= 10.40744 && 10.40744 < d);
            let rect = GridCell::Hash(cell, len).encoded().unwrap();
            assert!(GridCell::holds(&rect, 57.64911, 10.40744));
            assert!(!GridCell::holds(&rect, -57.64911, 10.40744));
        }
        assert_eq!(geohash_parse(""), Err("empty geohash".into()));
        assert_eq!(
            geohash_parse("U0"),
            Err("unsupported symbol [U] in geohash [U0]".into())
        );
    }

    #[test]
    fn neighbouring_cells_share_no_point() {
        let step = 180.0 / 4294967296.0;
        // the equator belongs to the tile south of it, the prime meridian to the tile east of it
        let cell = |z, x, y| GridCell::Tile(z, x, y).encoded().unwrap();
        assert!(GridCell::holds(&cell(1, 1, 1), 0.0, 0.0));
        assert!(!GridCell::holds(&cell(1, 1, 0), 0.0, 0.0));
        assert!(!GridCell::holds(&cell(1, 0, 1), 0.0, 0.0));
        assert!(GridCell::holds(&cell(1, 1, 0), step, 0.0));
        assert_eq!((tile_x(0.0, 2), tile_y(0.0, 2)), (1, 1));
        assert_eq!((tile_x(-180.0, 8), tile_y(90.0, 8), tile_y(-90.0, 8)), (0, 0, 7));
        assert!(GridCell::Tile(4, 99, 5).encoded().is_err());
        assert!(GridCell::tile("abc").is_err());
    }

    #[test]
    fn the_size_of_a_cell_names_a_geohash_length() {
        assert_eq!(geohash_len_for(10_000.0), 5);
        assert_eq!(geohash_len_for(1.0), 11);
    }
}

#[cfg(test)]
mod pair_tests {
    use super::*;

    /// A ring of `n` points around (x, y), its radius uneven.
    fn ring(n: usize, x: f64, y: f64, r: f64, seed: u64) -> Vec<(f64, f64)> {
        let mut s = seed;
        let mut out: Vec<(f64, f64)> = (0..n)
            .map(|i| {
                s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let far = r * (0.7 + 0.3 * (s >> 40) as f64 / (1u64 << 24) as f64);
                let a = i as f64 / n as f64 * std::f64::consts::TAU;
                (x + far * a.cos(), y + far * a.sin())
            })
            .collect();
        out.push(out[0]);
        out
    }

    #[test]
    fn edges_in_order_give_what_all_pairs_give() {
        let meet = |a: &[(f64, f64)], b: &[(f64, f64)]| segs_intersect(a[0], a[1], b[0], b[1]);
        let mut seen = [0; 2];
        for i in 0..200u64 {
            let a = ring(90, 0.0, 0.0, 10.0, i);
            let b = ring(
                90,
                (i % 20) as f64 * 1.2,
                (i % 7) as f64,
                0.5 + (i % 5) as f64 * 3.0,
                i + 1000,
            );
            let all = a.windows(2).any(|x| b.windows(2).any(|y| meet(x, y)));
            assert_eq!(any_pair(&a, &b, meet), all, "{i}");
            seen[all as usize] += 1;
        }
        assert!(seen[0] > 20 && seen[1] > 20, "{seen:?}");
        // (ten thousand million pairs)
        let (a, b) = (ring(100_000, 0.0, 0.0, 10.0, 1), ring(100_000, 0.0, 0.0, 1.0, 2));
        assert!(!any_pair(&a, &b, meet));
        assert!(shape_within(&[vec![b]], &[vec![ring(1000, 0.0, 0.0, 10.0, 1)]], true));
    }
}

#[cfg(test)]
mod outline_tests {
    use super::*;

    #[test]
    fn a_shape_meets_others_the_same_way_with_its_outline() {
        let round = |x: f64, y: f64, r: f64, n: usize| -> Rings {
            let at = |i: usize| {
                let a = i as f64 / n as f64 * std::f64::consts::TAU;
                (x + r * a.cos(), y + r * a.sin())
            };
            let mut ring: Vec<_> = (0..n).map(at).collect();
            ring.push(ring[0]);
            vec![ring]
        };
        let hole = round(0.0, 0.0, 4.0, 50).remove(0);
        let mut with_hole = round(0.0, 0.0, 10.0, 200);
        with_hole.push(hole);
        let query = vec![with_hole, round(30.0, 0.0, 3.0, 60), vec![vec![(50.0, 50.0)]]];
        let bounds: Vec<_> = query.iter().map(|p| bbox(std::slice::from_ref(p))).collect();
        let outline = Outline::new(&query);
        let (mut yes, mut no) = (0, 0);
        for i in 0..60 {
            for j in 0..25 {
                let (x, y) = (i as f64 - 15.0, j as f64 - 12.0);
                for shape in [
                    vec![round(x, y, 1.5, 7)],
                    vec![vec![vec![(x, y)]]],
                    vec![vec![vec![(x, y), (x + 5.0, y + 1.0)]]],
                    vec![round(x, y, 40.0, 12), round(x, y, 0.5, 4)],
                ] {
                    let want = shapes_intersect(&shape, &query, bbox(&query));
                    assert_eq!(
                        shapes_intersect_of(&shape, &query, &bounds, &outline),
                        want,
                        "{shape:?}"
                    );
                    *(if want { &mut yes } else { &mut no }) += 1;
                }
            }
        }
        assert!(yes > 500 && no > 500, "{yes} {no}");
    }
}
